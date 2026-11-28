"""Phase 1 performance & non-blocking overview regression tests."""
import json
import os
import shutil
import sys
import tempfile
import threading
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import wb_codearts
import wb_proxy


class Phase1PerfTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="wb-phase1-perf-")
        self.orig_fetch = wb_codearts.fetch_account_info
        self.orig_ensure_token = wb_codearts._ensure_token

    def tearDown(self):
        wb_codearts.fetch_account_info = self.orig_fetch
        wb_codearts._ensure_token = self.orig_ensure_token
        wb_codearts._POOLS.pop(os.path.abspath(self.tmp), None)
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _seed_accounts(self, count, credits_remain=None):
        wb_codearts.save_config(self.tmp, {"enabled": True, "max_concurrent": 3})
        for idx in range(count):
            uid = "uid_%02d" % idx
            wb_codearts.save_auth(self.tmp, {
                "uid": uid,
                "user_id": uid,
                "user_name": "acct-%d" % idx,
                "access_token": "tok-" + uid,
                "refresh_token": "rtok-" + uid,
                "expiration": "2099-01-01T00:00:00Z",
                "dpop": {"alg": "ES256", "privateJwk": {"kty": "EC"}},
            })
        pool = wb_codearts.pool_for(self.tmp, trigger_auto=False)
        if credits_remain is not None:
            for acct in pool.accounts:
                acct.credits_cache = {
                    "remain": float(credits_remain),
                    "amount": 100.0,
                    "used": 100.0 - float(credits_remain),
                    "expiring": 0.0,
                    "package": "体验版",
                    "end_date": "2099-01-01",
                    "fetched_at": time.time() - 3600,
                }
        return pool

    def test_overview_nonblocking_with_credits_cache_fallback(self):
        pool = self._seed_accounts(5, credits_remain=42.5)
        done = threading.Event()
        calls = []

        def slow_fetch(acct, timeout=15.0):
            time.sleep(0.25)
            calls.append(acct.uid)
            acct.info = {
                "credits": {"total": {"remain": 50.0, "amount": 100.0, "used": 50.0}},
                "models": [{"id": "GLM-5.2", "name": "GLM-5.2"}],
            }
            acct.info_fetched_at = time.time()
            if len(calls) >= 5:
                done.set()
            return acct.info

        wb_codearts.fetch_account_info = slow_fetch
        cfg = wb_codearts.load_config(self.tmp)
        t0 = time.time()
        ov = wb_codearts.overview(cfg)
        elapsed = time.time() - t0

        self.assertLess(elapsed, 0.2, "overview blocked too long: %.3fs" % elapsed)
        self.assertTrue(ov.get("refreshing"))
        self.assertEqual(ov["stats"]["credits"], 212.5)
        self.assertEqual(len(ov["accounts"]), 5)
        self.assertTrue(done.wait(timeout=3.0), "background refresh did not finish")
        # Wait briefly for finally block to clear _overview_refreshing
        time.sleep(0.05)
        ov2 = wb_codearts.overview(cfg)
        self.assertFalse(ov2.get("refreshing"))
        self.assertEqual(ov2["stats"]["credits"], 250.0)
        self.assertEqual(len(calls), 5)

    def test_overview_background_refresh_deduped(self):
        self._seed_accounts(3, credits_remain=10.0)
        started = threading.Event()
        release = threading.Event()
        calls = []
        lock = threading.Lock()

        def gated_fetch(acct, timeout=15.0):
            started.set()
            release.wait(timeout=3.0)
            with lock:
                calls.append(acct.uid)
            acct.info = {"credits": {"total": {"remain": 12.0, "amount": 20.0, "used": 8.0}}, "models": []}
            acct.info_fetched_at = time.time()
            return acct.info

        wb_codearts.fetch_account_info = gated_fetch
        cfg = wb_codearts.load_config(self.tmp)
        wb_codearts.overview(cfg)
        self.assertTrue(started.wait(timeout=1.0))
        ov_second = wb_codearts.overview(cfg)
        self.assertTrue(ov_second.get("refreshing"))
        release.set()
        deadline = time.time() + 2.0
        while time.time() < deadline and wb_codearts._overview_is_refreshing(
            wb_codearts.pool_for(self.tmp, trigger_auto=False)
        ):
            time.sleep(0.02)
        self.assertEqual(len(calls), 3)

    def test_refresh_credits_parallel(self):
        self._seed_accounts(6)
        wb_codearts._ensure_token = lambda acct: acct.auth.get("access_token")

        def slow_fetch(acct, timeout=15.0):
            time.sleep(0.15)
            acct.info = {"credits": {"total": {"remain": 1.0, "amount": 2.0, "used": 1.0}}, "models": []}
            acct.info_fetched_at = time.time()
            return acct.info

        wb_codearts.fetch_account_info = slow_fetch
        cfg = wb_codearts.load_config(self.tmp)
        t0 = time.time()
        res = wb_codearts.refresh_credits(cfg)
        elapsed = time.time() - t0
        self.assertTrue(res["ok"])
        self.assertEqual(res["refreshed"], 6)
        self.assertLess(elapsed, 0.65, "refresh_credits appears serial: %.3fs" % elapsed)

    def test_recent_index_enabled_default_true(self):
        orig = os.environ.pop("WB_RECENT_INDEX", None)
        try:
            self.assertTrue(wb_proxy._recent_index_enabled())
            os.environ["WB_RECENT_INDEX"] = "0"
            self.assertFalse(wb_proxy._recent_index_enabled())
            os.environ["WB_RECENT_INDEX"] = "1"
            self.assertTrue(wb_proxy._recent_index_enabled())
        finally:
            if orig is None:
                os.environ.pop("WB_RECENT_INDEX", None)
            else:
                os.environ["WB_RECENT_INDEX"] = orig

    def test_dashboard_switch_realm_gates_analytics(self):
        with open(os.path.join(ROOT, "dashboard.html"), "r", encoding="utf-8") as fh:
            html = fh.read()
        self.assertIn("function loadRealmViewTasks(r)", html)
        self.assertIn("currentMainTab === 'analytics'", html)
        self.assertIn("loadCodeartsOverview(false)", html)

    def test_http11_close_connection_echoes_header_and_keepalive_post(self):
        import http.client
        srv = wb_proxy.GatewayServer(("127.0.0.1", 0), wb_proxy.Handler)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        port = srv.server_address[1]
        c1 = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        c2 = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        try:
            c1.request("HEAD", "/v1/models", headers={"Connection": "close"})
            r1 = c1.getresponse()
            r1.read()
            self.assertEqual(r1.status, 200)
            self.assertEqual((r1.getheader("Connection") or "").lower(), "close")

            c2.request("HEAD", "/v1/models")
            r2 = c2.getresponse()
            r2.read()
            self.assertEqual(r2.status, 200)
            self.assertNotEqual((r2.getheader("Connection") or "").lower(), "close")
            c2.request("POST", "/v1/chat/completions", body=b"{",
                       headers={"Content-Type": "application/json"})
            r3 = c2.getresponse()
            r3.read()
            self.assertIn(r3.status, (400, 401))
        finally:
            c1.close()
            c2.close()
            srv.shutdown()
            srv.server_close()


if __name__ == "__main__":
    unittest.main(verbosity=2)

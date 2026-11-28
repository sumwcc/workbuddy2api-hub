"""CodeArts 首字性能优化与并发安全测试：免前置查账、Keep-Alive 隔离、TLS 桥 fail-closed 与 SWR 护栏。"""
import io
import os
import sys
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)
sys.path.insert(0, ROOT)

from _isolated_dirs import isolated_data_dirs  # noqa: E402

_TMP = isolated_data_dirs("wb-codearts-perf-")
ACCOUNTS = os.environ["ACCOUNTS_DIR"]

import wb_codearts as C  # noqa: E402
import wb_codearts_crypto as crypto  # noqa: E402
import wb_upstream_pool as U  # noqa: E402
from _fake_codearts import start_server, stop_server  # noqa: E402


def _make_auth(state, uid, token):
    return {
        "user_id": uid,
        "user_name": uid,
        "domain_id": "d1",
        "cloud_dragon_token": token,
        "access_key_id": state.api_key,
        "secret_access_key": state.secret_key,
        "expiration": state.expiration,
        "refresh_token": state.refresh_token + "-" + uid,
        "code_verifier": "verifier",
        "client_id": C.CLIENT_ID,
        "dpop_private_key": crypto.jwk_from_keypair(*crypto.generate_keypair()),
        "updated_at": int(time.time()),
    }


def _start_keepalive_server():
    class _KeepAliveHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_GET(self):
            body = b'{"ok":true}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            length = int(self.headers.get("Content-Length") or 0)
            if length:
                self.rfile.read(length)
            body = (
                b'{"user_id":"u","domain_id":"d","refresh_token":"rt",'
                b'"credentials":{"access_key_id":"ak","secret_access_key":"sk",'
                b'"security_token":"sts","expiration":"2099-01-01T00:00:00Z"}}'
            )
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _KeepAliveHandler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


class TestCodeArtsPerfOptimizations(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.srv, cls.base, cls.state = start_server()
        cls.orig_hosts = (C.SNAP_HOST, C.SNAP_MANAGER, C.STS_HOST, C.BENEFIT_HOST, C.PORTAL_HOST)
        C.SNAP_HOST = cls.base
        C.SNAP_MANAGER = cls.base + "/snap-manager"
        C.STS_HOST = cls.base
        C.BENEFIT_HOST = cls.base
        C.PORTAL_HOST = cls.base + "/portal"
        C.save_config(ACCOUNTS, {"enabled": True, "max_concurrent": 3})
        cls.pool = C.pool_for(ACCOUNTS, trigger_auto=False)
        cls.acct1 = cls.pool.add(C.save_auth(ACCOUNTS, _make_auth(cls.state, "u1", "tok-u1")))
        cls.acct2 = cls.pool.add(C.save_auth(ACCOUNTS, _make_auth(cls.state, "u2", "tok-u2")))

    @classmethod
    def tearDownClass(cls):
        U.close_all()
        (C.SNAP_HOST, C.SNAP_MANAGER, C.STS_HOST, C.BENEFIT_HOST, C.PORTAL_HOST) = cls.orig_hosts
        stop_server(cls.srv)

    def test_baseline_reuses_settled_used_and_recalibrates_after_ttl(self):
        self.acct1._credit_settled_used = None
        self.acct1._credit_settled_at = 0.0
        self.acct1._credit_explicit_pending = 0.0
        self.acct1._credit_inflight = 0
        with mock.patch.object(C, "_sample_credit_used", side_effect=[12.0, 15.0]) as sampler:
            s1 = C.CodeArtsStream(io.BytesIO(b""), "GLM-5.2", self.acct1, self.pool)
            self.assertEqual(s1.take_credit_baseline(), 12.0)
            s1._release_credit_inflight()
            self.assertEqual(sampler.call_count, 1)

            s2 = C.CodeArtsStream(io.BytesIO(b""), "GLM-5.2", self.acct1, self.pool)
            self.assertEqual(s2.take_credit_baseline(), 12.0)
            s2._release_credit_inflight()
            self.assertEqual(sampler.call_count, 1)

            # Force TTL expiration -> re-samples baseline once.
            self.acct1._credit_settled_at = time.time() - (C.CREDIT_BASELINE_TTL + 5.0)
            s3 = C.CodeArtsStream(io.BytesIO(b""), "GLM-5.2", self.acct1, self.pool)
            self.assertEqual(s3.take_credit_baseline(), 15.0)
            s3._release_credit_inflight()
            self.assertEqual(sampler.call_count, 2)

    def test_finish_credit_sample_respects_inflight_across_early_close(self):
        self.acct1._credit_settled_used = 50.0
        self.acct1._credit_settled_at = time.time()
        self.acct1._credit_explicit_pending = 1.0
        self.acct1._credit_inflight = 0
        s1 = C.CodeArtsStream(io.BytesIO(b""), "GLM-5.2", self.acct1, self.pool)
        s2 = C.CodeArtsStream(io.BytesIO(b""), "GLM-5.2", self.acct1, self.pool)
        s1.take_credit_baseline()
        s2.take_credit_baseline()
        # Simulate non-stream close() releasing active_concurrent before finish_credit_sample().
        self.acct1.active_concurrent = 1
        with mock.patch.object(C, "fetch_account_info",
                               return_value={"credits": {"total": {"used": 0.5}}}):
            s1.finish_credit_sample({"total_tokens": 10})
            self.assertEqual(self.acct1._credit_settled_used, 50.0)
            self.acct1.active_concurrent = 0
            s2.finish_credit_sample({"total_tokens": 10})
            self.assertEqual(self.acct1._credit_settled_used, 0.5)
            self.assertEqual(self.acct1._credit_explicit_pending, 0.0)
            self.assertEqual(self.acct1._credit_inflight, 0)

    def test_keepalive_pool_reuses_per_account_and_cleans_up(self):
        ka_srv = _start_keepalive_server()
        url = "http://127.0.0.1:%d/v1/test" % ka_srv.server_address[1]
        try:
            U.close_all()
            before = U.stats()
            headers1 = C._signed_headers(self.acct1, "GET", url,
                                         {"Content-Type": "application/json"}, b"")
            headers1_next = C._signed_headers(self.acct1, "POST", url,
                                              {"Content-Type": "application/json",
                                               "x-auth-token": self.acct1.auth["cloud_dragon_token"]},
                                              b"{}")
            headers2 = C._signed_headers(self.acct2, "GET", url,
                                         {"Content-Type": "application/json"}, b"")
            headers1_next["Authorization"] = headers1["Authorization"] + "-rotated"

            C._http("GET", url, headers=headers1, timeout=10.0)
            C._http("GET", url, headers=headers1_next, timeout=10.0)
            C._http("GET", url, headers=headers2, timeout=10.0)

            after = U.stats()
            self.assertGreaterEqual(after["created"] - before["created"], 2)
            self.assertGreaterEqual(after["reused"] - before["reused"], 1)
        finally:
            U.close_all()
            ka_srv.shutdown()
            ka_srv.server_close()

    def test_refresh_token_isolates_pool_keys_by_account_and_dpop(self):
        ka_srv = _start_keepalive_server()
        orig_sts = C.STS_HOST
        C.STS_HOST = "http://127.0.0.1:%d" % ka_srv.server_address[1]
        try:
            U.close_all()
            before = U.stats()
            jwk1 = crypto.jwk_from_keypair(*crypto.generate_keypair())
            jwk2 = crypto.jwk_from_keypair(*crypto.generate_keypair())
            id1 = C._request_identity({"DPoP": crypto.dpop_proof(jwk1, C.STS_HOST + C.EP_OAUTH_TOKENS)})
            id2 = C._request_identity({"DPoP": crypto.dpop_proof(jwk2, C.STS_HOST + C.EP_OAUTH_TOKENS)})
            self.assertTrue(id1.startswith("codearts-dpop:") and id2.startswith("codearts-dpop:"))
            self.assertNotEqual(id1, id2)
            self.assertEqual(C._request_identity({}), "")

            C.request_token({"grant_type": "refresh_token", "refresh_token": "r1"}, jwk1)
            C.request_token({"grant_type": "refresh_token", "refresh_token": "r1"}, jwk1)
            C.request_token({"grant_type": "refresh_token", "refresh_token": "r2"}, jwk2)
            after = U.stats()
            self.assertEqual(after["created"] - before["created"], 2)
            self.assertEqual(after["reused"] - before["reused"], 1)
        finally:
            C.STS_HOST = orig_sts
            U.close_all()
            ka_srv.shutdown()
            ka_srv.server_close()

    def test_tls_bridge_required_fails_closed_as_unavailable(self):
        req = C.urllib.request.Request("https://example.invalid/v1/chat", method="POST")
        with mock.patch.object(U, "tls_bridge_required", return_value=True), \
             mock.patch.object(U, "enabled", return_value=False), \
             mock.patch.object(C._DIRECT_OPENER, "open") as mock_direct_open:
            with self.assertRaises(C.CodeArtsUnavailable):
                C._open_url(req, timeout=5.0)
            mock_direct_open.assert_not_called()

        with mock.patch.object(U, "tls_bridge_required", return_value=True), \
             mock.patch.object(U, "enabled", return_value=True), \
             mock.patch.object(U, "urlopen", side_effect=U.PoolBypass("socks5", "proxy_unsupported")), \
             mock.patch.object(C._DIRECT_OPENER, "open") as mock_direct_open:
            with self.assertRaises(C.CodeArtsUnavailable):
                C._open_url(req, timeout=5.0, proxy="socks5://127.0.0.1:1080")
            mock_direct_open.assert_not_called()

        with mock.patch.object(C, "_open_url", side_effect=U.TlsBridgeUnavailable("bridge_down")):
            with self.assertRaises(C.CodeArtsUnavailable):
                C._http("GET", "https://example.invalid/test")

    def test_preflight_retry_keeps_pool_slot_without_double_release(self):
        acct = self.acct1
        acct.disabled = False
        acct.cool_until = 0
        acct.active_concurrent = 1
        self.assertTrue(self.pool.acquire(acct) or acct.active_concurrent >= 1)
        acct.active_concurrent = 1
        calls = [0]

        class _FakeResp(object):
            def __init__(self, payload):
                self._buf = io.BytesIO(payload)
                self.closed = False

            def readline(self):
                return self._buf.readline()

            def close(self):
                self.closed = True

        def _fake_open(req, timeout=30.0, proxy="", identity=None):
            calls[0] += 1
            if calls[0] == 1:
                return _FakeResp(b'data: {"error_code":"TM.00001041","error_msg":"concurrent session limit"}\n')
            return _FakeResp(b'data: {"choices":[{"delta":{"content":"ok"}}]}\n\ndata: [DONE]\n\n')

        with mock.patch.object(C, "_open_url", side_effect=_fake_open), \
             mock.patch.object(C.time, "sleep"):
            acct._credit_settled_used = 10.0
            acct._credit_settled_at = time.time()
            body = C.build_chat_body({"model": "GLM-5.2", "messages": [{"role": "user", "content": "hi"}]}, "s-preflight")
            stream, used = C._client_chat(acct, body, "s-preflight")
            self.assertEqual(calls[0], 2)
            # Slot must NOT have been released prematurely during preflight retry.
            self.assertEqual(acct.active_concurrent, 1)
            stream.close()
            self.assertEqual(acct.active_concurrent, 0)
            acct._credit_inflight = 0

    def test_ensure_models_swr_nonblocking_and_deduplicated(self):
        self.acct1.models = [{"id": "cached-model", "name": "Cached", "benefit": False}]
        self.acct1.models_fetched_at = time.time() - 7200
        self.acct1._models_last_attempt_at = 0.0
        self.acct1._models_refreshing = False

        started = threading.Event()
        release = threading.Event()
        calls = []

        def _slow_fetch(acct, timeout=20.0, auto_claim=True):
            calls.append(acct.uid)
            started.set()
            release.wait(timeout=3.0)
            acct.models = [{"id": "fresh-model", "name": "Fresh", "benefit": False}]
            acct.models_fetched_at = time.time()
            return acct.models

        with mock.patch.object(C, "fetch_models", side_effect=_slow_fetch):
            t0 = time.monotonic()
            res1 = C.ensure_models(self.acct1, timeout=5.0)
            res2 = C.ensure_models(self.acct1, timeout=5.0)
            self.assertLess(time.monotonic() - t0, 0.5)
            self.assertEqual(res1[0]["id"], "cached-model")
            self.assertEqual(res2[0]["id"], "cached-model")
            self.assertTrue(started.wait(timeout=2.0))
            release.set()
            deadline = time.time() + 2.0
            while self.acct1._models_refreshing and time.time() < deadline:
                time.sleep(0.01)
            self.assertEqual(len(calls), 1)
            self.assertEqual(self.acct1.models[0]["id"], "fresh-model")

    def test_ensure_models_swr_generation_guard_and_failure_backoff(self):
        self.acct1.models = [{"id": "cached-model", "name": "Cached", "benefit": False}]
        self.acct1.models_fetched_at = time.time() - 7200
        self.acct1._models_last_attempt_at = 0.0
        self.acct1._models_refreshing = False

        started = threading.Event()
        release = threading.Event()

        def _slow_old_discovery(acct, timeout):
            started.set()
            release.wait(timeout=3.0)
            return [{"id": "stale-overwrite", "name": "Stale", "benefit": False}]

        with mock.patch.object(C, "_fetch_agent_models", side_effect=_slow_old_discovery), \
             mock.patch.object(C, "_fetch_builtin_models", return_value=[]), \
             mock.patch.object(C, "_fetch_benefit_models", return_value=[]):
            C.ensure_models(self.acct1, timeout=5.0)
            self.assertTrue(started.wait(timeout=2.0))
            C.invalidate_models()
            self.assertEqual(self.acct1.models, [])
            release.set()
            deadline = time.time() + 2.0
            while self.acct1._models_refreshing and time.time() < deadline:
                time.sleep(0.01)
            # Stale SWR thread must NOT resurrect cleared models after invalidate_models().
            self.assertEqual(self.acct1.models, [])

        # Failure backoff: second call inside CATALOG_MIN_INTERVAL must not spawn new thread.
        self.acct1.models = [{"id": "cached-model", "name": "Cached", "benefit": False}]
        self.acct1.models_fetched_at = time.time() - 7200
        self.acct1._models_last_attempt_at = time.time()
        with mock.patch.object(C.threading, "Thread") as mock_thread:
            res = C.ensure_models(self.acct1, timeout=5.0)
            self.assertEqual(res[0]["id"], "cached-model")
            mock_thread.assert_not_called()

    def test_ensure_models_force_remains_synchronous(self):
        self.acct1.models = [{"id": "stale-model", "name": "Stale", "benefit": False}]
        self.acct1.models_fetched_at = time.time()

        def _sync_fetch(acct, timeout=20.0, auto_claim=True):
            acct.models = [{"id": "forced-model", "name": "Forced", "benefit": False}]
            acct.models_fetched_at = time.time()
            return acct.models

        with mock.patch.object(C, "fetch_models", side_effect=_sync_fetch):
            res = C.ensure_models(self.acct1, force=True, timeout=5.0)
        self.assertEqual(res[0]["id"], "forced-model")


if __name__ == "__main__":
    unittest.main(verbosity=2)

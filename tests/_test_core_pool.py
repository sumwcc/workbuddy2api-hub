#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Core account pool (K=10) and sliding session lease (M=10, TTL=30m) tests.

Run: python3 tests/_test_core_pool.py
"""
import base64
import json
import os
import socket
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
_TMP = tempfile.mkdtemp(prefix="wb-core-pool-")
os.environ["ACCOUNTS_DIR"] = os.path.join(_TMP, "accounts")
os.makedirs(os.environ["ACCOUNTS_DIR"], exist_ok=True)

import wb_accounts as A
import wb_proxy
import wb_redis_state
import wb_settings


CN_ISS = "https://copilot.tencent.com/auth/realms/copilot"


def _jwt(sub="u-1"):
    def part(obj):
        raw = base64.urlsafe_b64encode(json.dumps(obj).encode("utf-8")).decode("ascii")
        return raw.rstrip("=")
    return "%s.%s.sig" % (part({"alg": "RS256", "typ": "JWT"}),
                          part({"iss": CN_ISS, "sub": sub, "exp": 4102444800}))


def _make_pool(accounts_spec):
    """Build a fresh AccountPool from [(uid, remain_credits, is_paid), ...]."""
    directory = tempfile.mkdtemp(dir=_TMP)
    for uid, remain, is_paid in accounts_spec:
        data = {
            "uid": uid,
            "domain": "copilot.tencent.com",
            "realm": "cn",
            "accessToken": _jwt(uid),
            "is_paid_user": bool(is_paid),
        }
        with open(os.path.join(directory, uid + ".json"), "w", encoding="utf-8") as fh:
            json.dump(data, fh)
    pool = A.AccountPool(directory)
    pool.load()
    by_uid = {a.uid: a for a in pool.accounts}
    now = time.time()
    for uid, remain, is_paid in accounts_spec:
        acc = by_uid[uid]
        acc.is_paid_user = bool(is_paid)
        if remain is not None:
            acc.credits = {"remain": remain, "used": 0, "size": 1000, "updated_at": now}
        acc.reserve_credits = 5
    return pool, directory


class CorePoolTests(unittest.TestCase):
    def setUp(self):
        self._old_dir = wb_proxy.ACCOUNTS_DIR
        self._old_pool = wb_proxy.POOL
        self._old_texts = wb_proxy.TEXTS
        self._old_medias = wb_proxy.MEDIAS
        self.dir = tempfile.mkdtemp(dir=_TMP)
        os.makedirs(os.path.join(self.dir, "accounts"), exist_ok=True)
        wb_proxy.ACCOUNTS_DIR = self.dir

    def tearDown(self):
        with wb_proxy._SESSION_INFLIGHT_LOCK:
            wb_proxy._SESSION_INFLIGHT.clear()
        wb_proxy.ACCOUNTS_DIR = self._old_dir
        wb_proxy.POOL = self._old_pool
        wb_proxy.TEXTS = self._old_texts
        wb_proxy.MEDIAS = self._old_medias

    def test_settings_roundtrip_bounds_and_hot_rollback(self):
        pool, d = _make_pool([("u1", 100, False), ("u2", 80, False)])
        wb_proxy.ACCOUNTS_DIR = d
        wb_proxy.POOL = pool
        self.assertEqual(wb_settings.core_pool_size(d), 0)
        self.assertEqual(wb_settings.core_max_sessions(d), 10)
        self.assertEqual(wb_settings.core_session_ttl_minutes(d), 30)

        self.assertEqual(wb_settings.set_core_pool_size(d, 10), 10)
        self.assertEqual(wb_settings.set_core_max_sessions(d, 8), 8)
        self.assertEqual(wb_settings.set_core_session_ttl_minutes(d, 45), 45)
        with self.assertRaises(ValueError):
            wb_settings.set_core_pool_size(d, 999)
        with self.assertRaises(ValueError):
            wb_settings.set_core_session_ttl_minutes(d, 0)

        wb_proxy.apply_core_pool(refresh=True)
        view = wb_proxy.runtime_settings_view()
        self.assertEqual(view["core_pool_size"], 10)
        self.assertEqual(view["core_max_sessions"], 8)
        self.assertEqual(view["core_session_ttl_minutes"], 45)
        self.assertTrue(view["core_pool"]["enabled"])
        self.assertEqual(pool.affinity.ttl, 45 * 60)

        # Hot rollback when core_pool_size=0 clears working set and restores 2h affinity TTL
        pool.pick_for_session(realm="cn", session_key="s-hot", model="deepseek-v4.1-flash")
        self.assertTrue(pool._core_slots)
        wb_settings.set_core_pool_size(d, 0)
        wb_proxy.apply_core_pool(refresh=True)
        self.assertEqual(pool._core_slots, {})
        self.assertEqual(pool.affinity.ttl, 7200)

        # Redis stdlib RESP snapshot roundtrip + restart restoration & graceful fallback
        store = {}
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.bind(("127.0.0.1", 0))
        srv.listen(8)
        port = srv.getsockname()[1]
        stop_srv = threading.Event()
        def _resp_srv():
            srv.settimeout(0.1)
            while not stop_srv.is_set():
                try:
                    conn, _ = srv.accept()
                except OSError:
                    continue
                with conn:
                    r = wb_redis_state._ConnReader(conn)
                    try:
                        while True:
                            cmd = r.read_reply()
                            if not cmd:
                                break
                            op = (cmd[0] if isinstance(cmd[0], str) else cmd[0].decode()).upper()
                            if op == "PING":
                                conn.sendall(b"+PONG\r\n")
                            elif op == "GET":
                                k = cmd[1].decode() if isinstance(cmd[1], bytes) else str(cmd[1])
                                val = store.get(k)
                                if val is None:
                                    conn.sendall(b"$-1\r\n")
                                else:
                                    conn.sendall(b"$%d\r\n%s\r\n" % (len(val), val))
                            elif op == "SET":
                                k = cmd[1].decode() if isinstance(cmd[1], bytes) else str(cmd[1])
                                store[k] = bytes(cmd[2])
                                conn.sendall(b"+OK\r\n")
                            else:
                                conn.sendall(b"+OK\r\n")
                    except Exception:
                        pass
        t_srv = threading.Thread(target=_resp_srv, daemon=True)
        t_srv.start()
        try:
            pool.apply_core_pool(size=2, max_sessions=5, ttl_minutes=30)
            p_acc = pool.pick_for_session(realm="cn", session_key="s-persist", model="deepseek-v4.1-flash")
            sync = wb_redis_state.RedisStateSync("redis://127.0.0.1:%d/0" % port, "wb:core_state:t", pool)
            self.assertTrue(sync.flush())
            self.assertFalse(sync.flush())  # clean after flush -> no duplicate write

            # Fresh pool simulating restart where only p_acc survives on disk
            pool2, _ = _make_pool([(p_acc.uid, 100, False), ("u-other", 80, False)])
            pool2.apply_core_pool(size=2, max_sessions=5, ttl_minutes=30)
            sync2 = wb_redis_state.RedisStateSync("redis://127.0.0.1:%d/0" % port, "wb:core_state:t", pool2)
            res = sync2.restore()
            self.assertEqual(res["restored_bindings"], 1)
            self.assertEqual(pool2.affinity.get("s-persist"), p_acc.uid)
            self.assertEqual(sync2.status()["restored_bindings"], 1)

            # Unreachable Redis degrades cleanly without crashing
            bad_sync = wb_redis_state.RedisStateSync("redis://127.0.0.1:1/0", "wb:core_state:bad", pool2)
            self.assertEqual(bad_sync.restore()["restored_bindings"], 0)
            self.assertFalse(bad_sync.flush(force=True))
        finally:
            stop_srv.set()
            srv.close()
            t_srv.join(timeout=1.0)

    def test_core_selects_top_credits_balances_sessions_and_slides_ttl(self):
        spec = [("u%02d" % i, float(i * 10), False) for i in range(1, 13)]
        pool, _ = _make_pool(spec)
        pool.apply_core_pool(size=10, max_sessions=10, ttl_minutes=30)

        picked_uids = []
        for idx in range(10):
            acc = pool.pick_for_session(
                realm="cn", session_key="sess-%d" % idx, model="deepseek-v4.1-flash")
            self.assertIsNotNone(acc)
            picked_uids.append(acc.uid)
        # Top-10 accounts (u03..u12, credits 30..120) each serve 1 session; u01/u02 stay standby
        self.assertEqual(len(set(picked_uids)), 10)
        self.assertNotIn("u01", set(picked_uids))
        self.assertNotIn("u02", set(picked_uids))

        # Repeated turns on sess-0 stay pinned and slide TTL
        first_uid = picked_uids[0]
        exp_before = pool.affinity.soonest_expiries([first_uid])[first_uid]
        with mock.patch("wb_accounts.time.time", return_value=time.time() + 100):
            again = pool.pick_for_session(
                realm="cn", session_key="sess-0", model="deepseek-v4.1-flash")
        self.assertEqual(again.uid, first_uid)
        exp_after = pool.affinity.soonest_expiries([first_uid])[first_uid]
        self.assertGreater(exp_after, exp_before + 90)

    def test_429_and_low_credit_swap_promotes_highest_standby_with_budget(self):
        spec = [
            ("u-high", 500.0, False),
            ("u-mid", 200.0, False),
            ("u-standby-hi", 150.0, False),
            ("u-standby-lo", 50.0, False),
        ]
        pool, _ = _make_pool(spec)
        pool.apply_core_pool(size=2, max_sessions=5, ttl_minutes=30)

        a1 = pool.pick_for_session(realm="cn", session_key="s1", model="deepseek-v4.1-flash")
        self.assertIn(a1.uid, {"u-high", "u-mid"})

        # Model-scoped 429 on u-mid for deepseek-v4.1-flash isolates that model without evicting
        # u-mid from the node-shared core base (preserving sibling model glm-5.3-flash affinity).
        pool.pick_for_session(realm="cn", session_key="s-glm-u-mid", model="glm-5.3-flash")
        pool.get("u-mid").note_error("429", cooldown=60, model="deepseek-v4.1-flash")
        a2 = pool.pick_for_session(realm="cn", session_key="s2", model="deepseek-v4.1-flash")
        self.assertEqual(a2.uid, "u-high")
        core_uids = [e["uid"] for e in pool.core_pool_status()["realms"]["cn:all"]]
        self.assertIn("u-mid", core_uids)

        # Low credits <= reserve_credits (5) swaps u-high out for highest standby (u-standby-hi)
        pool.get("u-high").credits["remain"] = 5.0
        pool.pick_for_session(realm="cn", session_key="s3", model="deepseek-v4.1-flash")
        core_uids = [e["uid"] for e in pool.core_pool_status()["realms"]["cn:all"]]
        self.assertEqual(set(core_uids), {"u-mid", "u-standby-hi"})

        # promotion_budget caps how many standby swaps occur inside one request retry loop
        pool.get("u-mid").clear_error(model="deepseek-v4.1-flash")
        pool.get("u-mid").credits["remain"] = 5.0
        pool.get("u-standby-hi").credits["remain"] = 5.0
        pool.get("u-high").credits["remain"] = 500.0
        with pool.promotion_budget(1):
            pool.pick_for_session(realm="cn", session_key="s4", model="deepseek-v4.1-flash")
        core_uids_after_budget = [
            e["uid"] for e in pool.core_pool_status()["realms"]["cn:all"]
        ]
        self.assertEqual(len(core_uids_after_budget), 1)
        self.assertEqual(core_uids_after_budget, ["u-high"])

    def test_full_capacity_evicts_soonest_expiring_non_inflight_lease(self):
        spec = [("u1", 100.0, False), ("u2", 90.0, False)]
        pool, _ = _make_pool(spec)
        pool.apply_core_pool(size=2, max_sessions=2, ttl_minutes=30)
        wb_proxy.POOL = pool
        wb_proxy._bind_pools()
        self.assertIs(pool._inflight_keys_fn, wb_proxy.session_inflight_keys)

        # Fill 2x2=4 leases with staggered timestamps so s1 expires first, s2 second
        t0 = time.time() - 500
        with mock.patch("wb_accounts.time.time", return_value=t0):
            pool.pick_for_session(realm="cn", session_key="s1", model="deepseek-v4.1-flash")
        with mock.patch("wb_accounts.time.time", return_value=t0 + 10):
            pool.pick_for_session(realm="cn", session_key="s2", model="deepseek-v4.1-flash")
        with mock.patch("wb_accounts.time.time", return_value=t0 + 20):
            pool.pick_for_session(realm="cn", session_key="s3", model="deepseek-v4.1-flash")
        with mock.patch("wb_accounts.time.time", return_value=t0 + 30):
            pool.pick_for_session(realm="cn", session_key="s4", model="deepseek-v4.1-flash")

        # Mark s1 (soonest) as active/streaming via response wrapper -> eviction skips s1 and evicts s2
        class _Resp(object):
            def __init__(self):
                self.closed = 0

            def close(self):
                self.closed += 1

        resp = _Resp()
        held = wb_proxy.session_slot_acquire("s1")
        wb_proxy.bind_session_slot_to_response(resp, held)
        try:
            self.assertIn("s1", wb_proxy.session_inflight_keys())
            acc_new = pool.pick_for_session(
                realm="cn", session_key="s5", model="deepseek-v4.1-flash")
        finally:
            resp.close()
        self.assertEqual(resp.closed, 1)
        self.assertNotIn("s1", wb_proxy.session_inflight_keys())

        self.assertIsNotNone(acc_new)
        self.assertIsNotNone(pool.affinity.get("s1"))
        self.assertIsNone(pool.affinity.get("s2"))
        self.assertIsNotNone(pool.affinity.get("s5"))
        self.assertEqual(pool.core_pool_status()["evictions"], 1)

    def test_all_leases_inflight_at_capacity_blocks_eviction(self):
        spec = [("u1", 100.0, False)]
        pool, _ = _make_pool(spec)
        pool.apply_core_pool(size=1, max_sessions=1, ttl_minutes=30)
        pool._inflight_keys_fn = lambda: ("s1",)

        first = pool.pick_for_session(realm="cn", session_key="s1", model="deepseek-v4.1-flash")
        self.assertEqual(first.uid, "u1")
        second = pool.pick_for_session(realm="cn", session_key="s2", model="deepseek-v4.1-flash")
        self.assertIsNone(second)
        self.assertEqual(pool.affinity.get("s1"), "u1")

    def test_prebind_second_turn_migrates_single_lease(self):
        spec = [("u1", 100.0, False), ("u2", 90.0, False)]
        pool, d = _make_pool(spec)
        pool.apply_core_pool(size=2, max_sessions=5, ttl_minutes=30)
        wb_proxy.ACCOUNTS_DIR = d
        wb_settings.set_affinity_stable_key_enabled(d, True)
        wb_proxy.POOL = pool

        sys_msg = {"role": "system", "content": "sys prompt"}
        u1_msg = {"role": "user", "content": "hello"}
        a1_msg = {"role": "assistant", "content": "hi there"}
        u2_msg = {"role": "user", "content": "next turn"}
        old_key = wb_proxy.affinity_prefix_key([sys_msg, u1_msg], 2)
        new_key = wb_proxy.affinity_prefix_key([sys_msg, u1_msg, a1_msg, u2_msg], 3)

        picked = pool.pick_for_session(
            realm="cn", session_key=old_key, model="deepseek-v4.1-flash")
        self.assertIsNotNone(picked)
        wb_proxy.prebind_prefix_second_turn({"messages": [sys_msg, u1_msg, a1_msg, u2_msg]})

        self.assertIsNone(pool.affinity.get(old_key))
        self.assertEqual(pool.affinity.get(new_key), picked.uid)
        counts = pool.affinity.primary_counts([picked.uid])
        self.assertEqual(counts[picked.uid], 1)

    def test_allowed_whitelist_zero_overlap_and_pro_fallback(self):
        spec = [
            ("u-free-1", 500.0, False),
            ("u-free-2", 400.0, False),
            ("u-pro-standby", 50.0, True),
        ]
        pool, _ = _make_pool(spec)
        pool.apply_core_pool(size=2, max_sessions=5, ttl_minutes=30)

        # Standalone key whitelist has zero overlap with core [u-free-1, u-free-2] -> clean bypass
        by_whitelist = pool.pick_for_session(
            realm="cn", session_key="s-wl",
            model="deepseek-v4.1-flash", allowed={"u-pro-standby"})
        self.assertIsNotNone(by_whitelist)
        self.assertEqual(by_whitelist.uid, "u-pro-standby")
        core_uids = [e["uid"] for e in pool.core_pool_status()["realms"]["cn:all"]]
        self.assertEqual(set(core_uids), {"u-free-1", "u-free-2"})

        # PRO model penetrates to standby paid account when core accounts are free-only
        with mock.patch("wb_accounts.wb_tiers.requires_pro", return_value=True):
            pro_pick = pool.pick_for_session(
                realm="cn", session_key="s-pro", model="claude-sonnet-4.5")
        self.assertIsNotNone(pro_pick)
        self.assertEqual(pro_pick.uid, "u-pro-standby")

    def test_elastic_scale_out_shrink_and_401_refresh_keeps_affinity(self):
        # 1) Scale-out absorbs standbys (u3, u4) when core (size=2, max_sessions=2) is full,
        #    evicts only when ALL accounts are full, and losslessly shrinks idle excess accounts.
        spec = [("u1", 400.0, False), ("u2", 300.0, False), ("u3", 200.0, False), ("u4", 100.0, False)]
        pool, d = _make_pool(spec)
        pool.apply_core_pool(size=2, max_sessions=2, ttl_minutes=30)

        t0 = time.time() - 100
        # First 4 sessions stay on [u1, u2]
        for i in range(1, 5):
            with mock.patch("wb_accounts.time.time", return_value=t0 + i):
                acc = pool.pick_for_session(realm="cn", session_key="e%d" % i, model="deepseek-v4.1-flash")
            self.assertIn(acc.uid, {"u1", "u2"})
        # 5th & 6th scale out to highest standby u3 without evicting e1..e4
        for i in (5, 6):
            with mock.patch("wb_accounts.time.time", return_value=t0 + i):
                acc = pool.pick_for_session(realm="cn", session_key="e%d" % i, model="deepseek-v4.1-flash")
            self.assertEqual(acc.uid, "u3")
        # 7th & 8th scale out to u4 without evicting e1..e6
        for i in (7, 8):
            with mock.patch("wb_accounts.time.time", return_value=t0 + i + 60):
                acc = pool.pick_for_session(realm="cn", session_key="e%d" % i, model="deepseek-v4.1-flash")
            self.assertEqual(acc.uid, "u4")
        self.assertEqual(pool.core_pool_status()["evictions"], 0)
        core_uids = [e["uid"] for e in pool.core_pool_status()["realms"]["cn:all"]]
        self.assertEqual(core_uids, ["u1", "u2", "u3", "u4"])

        # 9th session when all 4 accounts (4x2=8) are full -> evicts soonest e1
        with mock.patch("wb_accounts.time.time", return_value=t0 + 120):
            acc9 = pool.pick_for_session(realm="cn", session_key="e9", model="deepseek-v4.1-flash")
        self.assertIsNotNone(acc9)
        self.assertEqual(pool.core_pool_status()["evictions"], 1)

        # Idle shrink removes 0-session overflow account while keeping active ones
        pool.affinity.unbind("e7")
        pool.affinity.unbind("e8")
        pool.pick_for_session(realm="cn", session_key="e5", model="deepseek-v4.1-flash")
        core_after_shrink = [
            e["uid"] for e in pool.core_pool_status()["realms"]["cn:all"]
        ]
        self.assertNotIn("u4", core_after_shrink)
        self.assertIn("u3", core_after_shrink)

        # Concurrent scale-out + _sync_core_slots race must not evict or prematurely shrink
        c_spec = [("u%d" % i, 500.0 - i * 10, False) for i in range(1, 7)]
        cpool, _ = _make_pool(c_spec)
        cpool.apply_core_pool(size=2, max_sessions=2, ttl_minutes=30)
        errors = []
        def worker(idx):
            try:
                cpool.pick_for_session(
                    realm="cn", session_key="conc-%d" % idx, model="deepseek-v4.1-flash")
            except Exception as exc:
                errors.append(exc)
        threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
        for t in threads: t.start()
        for t in threads: t.join()
        self.assertEqual(errors, [])
        self.assertEqual(cpool.core_pool_status()["evictions"], 0)
        # Dual-model global session cap forces second model onto standby u5/u6 instead of evicting
        m2_picks = {
            cpool.pick_for_session(
                realm="cn", session_key="m2-%d" % i, model="glm-5.3-flash").uid
            for i in range(4)
        }
        all_counts = cpool.affinity.primary_counts([a.uid for a in cpool.accounts])
        self.assertEqual(sum(all_counts.values()), 12, all_counts)
        self.assertTrue(all(v <= 2 for v in all_counts.values()), all_counts)
        self.assertEqual(cpool.core_pool_status()["evictions"], 0)
        self.assertGreaterEqual(len(m2_picks), 2, m2_picks)

        # 2) HTTP 401 token refresh (normal & pinned) and local_network blip keep affinity
        wb_proxy.ACCOUNTS_DIR = d
        wb_proxy.POOL = pool
        wb_proxy._bind_pools()
        target_acc = pool.get("u1")
        target_acc.refresh = lambda: True

        class _OkResp(object):
            status = 200
            def close(self): pass

        calls = []
        def fake_urlopen(_req, timeout=30, proxy=""):
            calls.append(len(calls) + 1)
            if len(calls) in (1, 3):
                raise urllib.error.HTTPError("http://u", 401, "unauth", {}, None)
            if len(calls) == 5:
                raise OSError("Network is unreachable")
            return _OkResp()

        wb_proxy.POOL.affinity.bind("sess-401", "u1")
        with mock.patch.object(A, "urlopen", side_effect=fake_urlopen), \
             mock.patch.object(wb_proxy.time, "sleep"):
            # Normal session 401 refresh
            resp, used_acc, _ = wb_proxy.open_upstream(
                {"model": "deepseek-v4.1-flash", "messages": [{"role": "user", "content": "hi"}]},
                session_key="sess-401", target_realm="cn")
            resp.close()
            self.assertEqual(used_acc.uid, "u1")
            self.assertEqual(pool.affinity.get("sess-401"), "u1")

            # Pinned account 401 refresh still gets second attempt after refresh
            resp_p, used_p, _ = wb_proxy.open_upstream(
                {"model": "deepseek-v4.1-flash", "messages": [{"role": "user", "content": "hi"}]},
                session_key="sess-401", target_realm="cn", pin_account=target_acc)
            resp_p.close()
            self.assertEqual(used_p.uid, "u1")

            # Local network glitch retries same account in-place and preserves affinity
            resp_n, used_n, _ = wb_proxy.open_upstream(
                {"model": "deepseek-v4.1-flash", "messages": [{"role": "user", "content": "hi"}]},
                session_key="sess-401", target_realm="cn")
            resp_n.close()
            self.assertEqual(used_n.uid, "u1")
            self.assertEqual(pool.affinity.get("sess-401"), "u1")
        self.assertEqual(len(calls), 6)

    def test_free_model_low_credit_page_and_partial_whitelist(self):
        # 1) Whole pool below reserve_credits=5 stays distributed on free models
        spec = [("u1", 2.0, False), ("u2", 3.0, False), ("u3", 4.0, False)]
        pool, _ = _make_pool(spec)
        pool.apply_core_pool(size=2, max_sessions=5, ttl_minutes=30)
        for acc in pool.accounts:
            acc.model_is_free = lambda _m: True
        picks = {
            pool.pick_for_session(realm="cn", session_key="free-%d" % i, model="deepseek-v4.1-flash").uid
            for i in range(4)
        }
        self.assertEqual(len(picks), 2)

        # 2) Partial whitelist intersection falls back to allowed standby when core overlap excluded
        fallback = pool.pick_for_session(
            realm="cn", session_key="wl-partial", model="deepseek-v4.1-flash",
            exclude={"u2", "u3"}, allowed={"u3", "u1"})
        self.assertIsNotNone(fallback)
        self.assertEqual(fallback.uid, "u1")

        # 3) page request with session_key=None never writes leases; with session_key keeps core pin
        ev_before = pool.core_pool_status()["evictions"]
        paged = pool.pick_for_session(
            realm="cn", session_key=None, model="deepseek-v4.1-flash",
            page=(0, 1), exclude={"u2"})
        self.assertEqual(paged.uid, "u3")
        long_p1 = pool.pick_for_session(
            realm="cn", session_key="s-long-core", model="deepseek-v4.1-flash", page=(0, 2))
        long_p2 = pool.pick_for_session(
            realm="cn", session_key="s-long-core", model="deepseek-v4.1-flash", page=(0, 2))
        self.assertEqual(long_p1.uid, long_p2.uid)
        self.assertEqual(pool.core_pool_status()["evictions"], ev_before)

    def test_no_spurious_eviction_on_refresh_fail_concurrency_and_fallback(self):
        spec = [("u1", 100.0, False), ("u2", 90.0, False)]
        pool, d = _make_pool(spec)
        pool.apply_core_pool(size=2, max_sessions=1, ttl_minutes=30)
        pool.pick_for_session(realm="cn", session_key="s1", model="deepseek-v4.1-flash")
        pool.pick_for_session(realm="cn", session_key="s2", model="deepseek-v4.1-flash")
        u1_sess = "s1" if pool.affinity.get("s1") == "u1" else "s2"
        u2_sess = "s2" if u1_sess == "s1" else "s1"

        # Simulated refresh=True failure on u1 must NOT evict u1_sess
        orig_ready = pool.get("u1").ready
        def fail_on_refresh(model=None, refresh=True):
            return False if refresh else orig_ready(model=model, refresh=False)
        pool.get("u1").ready = fail_on_refresh
        picked = pool.pick_for_session(
            realm="cn", session_key="s-new", model="deepseek-v4.1-flash")
        self.assertEqual(picked.uid, "u2")
        self.assertEqual(pool.affinity.get(u1_sess), "u1")
        self.assertEqual(pool.core_pool_status()["evictions"], 1)

        # Fallback live[1:] promotion still obeys max_sessions=1 (u2 already holds 1 lease: s-new)
        pool.affinity.bind("s-warm", "u2")
        pool.affinity.bind("s-warm", "u1")  # live = [u1, u2] -> warm fallback is u2
        pool.pick_for_session(
            realm="cn", session_key="s-warm", model="deepseek-v4.1-flash", exclude={"u1"})
        counts = pool.affinity.primary_counts(["u2"])
        self.assertLessEqual(counts["u2"], 1)

        # 4) affinity_route keeps key & page for standard fallback while core_pool pins session_key
        wb_proxy.POOL = pool
        long_msgs = [{"role": "system", "content": "sys"}, {"role": "user", "content": "start"}]
        for i in range(420):
            long_msgs.append({"role": "assistant" if i % 2 == 0 else "user", "content": "t%d" % i})
        k_long, p_long = wb_proxy.affinity_route(long_msgs)
        self.assertIsNotNone(k_long)
        self.assertIsNotNone(p_long)
        p_a = pool.pick_for_session(
            realm="cn", session_key=k_long, model="deepseek-v4.1-flash", page=p_long)
        p_b = pool.pick_for_session(
            realm="cn", session_key=k_long, model="deepseek-v4.1-flash", page=p_long)
        self.assertEqual(p_a.uid, p_b.uid)

        # busy_account_uids tracks full account_max_concurrent accounts before acquire_core_slot
        wb_proxy.ACCOUNTS_DIR = d
        wb_settings.set_account_max_concurrent(d, 1)
        wb_proxy.account_slot_acquire(pool.get("u2"))
        try:
            self.assertIn("u2", wb_proxy.busy_account_uids())
        finally:
            wb_proxy.account_slot_release(pool.get("u2"))

    def test_v3_draining_expiring_decay_inflight_guard_and_legacy_merge(self):
        # 1) Dynamic package deduction & updated_at decay in consume_credit / soonest_expiring_days
        now = time.time()
        acc_pkg = A.Account({
            "uid": "u-pkg",
            "realm": "cn",
            "accessToken": _jwt("u-pkg"),
            "credits": {
                "remain": 100.0,
                "used": 0.0,
                "size": 100.0,
                "updated_at": now - 2 * 86400.0,
                "packages": [
                    {"name": "fast", "package_code": "p", "remain": 30.0, "days_left": 1.0, "no_expiry": False},
                    {"name": "later", "package_code": "p", "remain": 70.0, "days_left": 5.0, "no_expiry": False},
                ],
            },
        })
        acc_pkg.expiring_window_days = 7
        self.assertAlmostEqual(acc_pkg.soonest_expiring_days(now=now), 3.0, places=2)
        acc_pkg.consume_credit(40.0)
        self.assertAlmostEqual(acc_pkg.credits["remain"], 60.0, places=2)
        self.assertLessEqual(acc_pkg.credits["packages"][1]["remain"], 60.0)

        # 2) Bounded draining (max_draining), multi-turn pin kept, msgstat/no-key blocked, inflight guard, 1:1 rotate
        spec = [("c1", 2000.0, False), ("c2", 2000.0, False), ("c3", 2000.0, False), ("s1", 3000.0, False)]
        pool, _ = _make_pool(spec)
        pool.apply_core_pool(size=3, max_sessions=5, ttl_minutes=30)
        pool.get("s1").credits["remain"] = 100.0  # start behind core [c1, c2, c3]
        p_pin = pool.pick_for_session(realm="cn", session_key="conv-c1", model="deepseek-v4.1-flash")
        c_drop_uid = p_pin.uid
        msg_k = "msgstat-abc-0"
        pool.affinity.bind(msg_k, c_drop_uid)

        # Drop c_drop_uid credits and boost standby s1 past hysteresis (>=300 & >=25%)
        pool.get(c_drop_uid).credits["remain"] = 400.0
        pool.get("s1").credits["remain"] = 3000.0
        inflight_set = {c_drop_uid: 1}
        pool._account_inflight_fn = lambda: dict(inflight_set)

        # With active conv-c1 + inflight, c_drop_uid enters draining (NOT evicted!), conv-c1 stays pinned,
        # while msgstat-* migrates off draining onto an active_core member.
        self.assertEqual(pool.pick_for_session(realm="cn", session_key="conv-c1", model="deepseek-v4.1-flash").uid, c_drop_uid)
        status = pool.core_pool_status()
        self.assertIn(c_drop_uid, status["draining_uids"])
        new_msg_acc = pool.pick_for_session(realm="cn", session_key=msg_k, model="deepseek-v4.1-flash")
        self.assertNotEqual(new_msg_acc.uid, c_drop_uid)
        no_key_acc = pool.pick_for_session(realm="cn", session_key=None, model="deepseek-v4.1-flash")
        self.assertNotEqual(no_key_acc.uid, c_drop_uid)

        # Once session unbinds AND inflight clears, c_drop_uid rotates 1:1 out for standby s1
        pool.affinity.unbind("conv-c1")
        inflight_set.clear()
        pool.pick_for_session(realm="cn", session_key="next-after-drain", model="deepseek-v4.1-flash")
        core_after = {e["uid"] for e in pool.core_pool_status()["realms"]["cn:all"]}
        self.assertIn("s1", core_after)
        self.assertNotIn(c_drop_uid, core_after)

        # 3) Legacy multi-model Redis snapshot converges cleanly into shared cn:all base
        res = pool.restore_core_state({
            "version": 1,
            "core_slots": [
                [["cn", "all", "m1"], ["c1", "c2"]],
                [["cn", "all", "m2"], ["c3", "s1"]],
            ],
            "bindings": {"old-s": [["s1", time.time() + 1000]]},
        })
        self.assertIsNotNone(res)
        pool._core_slots.clear()
        res2 = pool.restore_core_state({
            "version": 1,
            "core_slots": [
                [["cn", "all", "m1"], ["c1", "c2"]],
                [["cn", "all", "m2"], ["c3", "s1"]],
            ],
            "bindings": {"old-s": [["s1", time.time() + 1000]]},
        })
        self.assertEqual(res2["restored_slots"], 1)
        self.assertEqual(len(pool._core_slots[("cn", "", "")]), 3)
        self.assertIn("s1", pool._core_slots[("cn", "", "")])

        # 4) P1/P2 invariants: min_pro_slots floor, bounded max_draining, dust <20 blocked,
        #    overflow tail draining, and standby_match refresh=True failure penetration.
        specs_map = {
            "p1": A.build_core_priority_spec("p1", remain=10.0, reserve=5.0, is_pro=True),
            "p2": A.build_core_priority_spec("p2", remain=200.0, reserve=5.0, is_pro=True),
            "b1": A.build_core_priority_spec("b1", remain=500.0, reserve=5.0, is_pro=False),
            "sb1": A.build_core_priority_spec("sb1", remain=5000.0, reserve=5.0, is_pro=False),
            "sb2": A.build_core_priority_spec("sb2", remain=4900.0, reserve=5.0, is_pro=False),
            "tail4": A.build_core_priority_spec("tail4", remain=900.0, reserve=5.0, is_pro=False),
        }
        k_pro, d_pro, _ev, _gf, rot_pro = A.reconcile_core_working_set(
            ["p1", "p2", "b1"],
            {u: True for u in ("p1", "p2", "b1", "sb1")},
            [specs_map["sb1"]],
            spec_fn=lambda u: specs_map[u],
            idle_fn=lambda u: True,
            has_lease_fn=lambda u: False,
            size=3,
            min_pro_slots=2,
        )
        # b1 may rotate out for sb1, while PRO floor=2 protects p1 and p2
        self.assertEqual(rot_pro, 1)
        self.assertIn("p1", k_pro)
        self.assertIn("p2", k_pro)
        self.assertNotIn("p1", d_pro)

        # Bounded draining when base < target size (3 < 10 -> max_draining=1)
        k_sh, d_sh, _ev2, _gf2, _r2 = A.reconcile_core_working_set(
            ["p1", "p2", "b1"],
            {u: True for u in ("p1", "p2", "b1", "sb1", "sb2")},
            [specs_map["sb1"], specs_map["sb2"]],
            spec_fn=lambda u: specs_map[u],
            idle_fn=lambda u: False,
            has_lease_fn=lambda u: True,
            size=10,
            fill_limit=0,
        )
        self.assertEqual(len(d_sh), 1)
        self.assertEqual(len(k_sh), 3)

        # Overflow borrowed tail (index >= size) with active lease auto-enters draining
        k_ov, d_ov, _ev3, _gf3, _r3 = A.reconcile_core_working_set(
            ["p2", "b1", "sb1", "tail4"],
            {u: True for u in ("p2", "b1", "sb1", "tail4")},
            [],
            spec_fn=lambda u: specs_map[u],
            idle_fn=lambda u: False,
            has_lease_fn=lambda u: True,
            size=3,
        )
        self.assertIn("tail4", k_ov)
        self.assertIn("tail4", d_ov)

        # s_tier=0 expiring dust (<20) does not cross hysteresis against s_tier=1 healthy core
        dust_exp = A.build_core_priority_spec(
            "d0", remain=5.0, reserve=5.0, in_expiring=True, expiring_days=1.0, expiring_remain=5.0)
        ok_exp = A.build_core_priority_spec(
            "d1", remain=25.0, reserve=5.0, in_expiring=True, expiring_days=1.0, expiring_remain=25.0)
        healthy_c = A.build_core_priority_spec("hc", remain=500.0, reserve=5.0)
        self.assertFalse(A.core_crosses_hysteresis(healthy_c, dust_exp))
        self.assertTrue(A.core_crosses_hysteresis(healthy_c, ok_exp))

        # standby_match refresh=True failure continues to standby_ok without infinite spin
        sp2, _ = _make_pool([
            ("m1", 100.0, False), ("m2", 90.0, False),
            ("s-fail", 80.0, False), ("s-ok", 70.0, False),
        ])
        sp2.apply_core_pool(size=2, max_sessions=2, ttl_minutes=30)
        orig_sf_ready = sp2.get("s-fail").ready
        sp2.get("s-fail").ready = lambda model=None, refresh=True: (
            False if refresh else orig_sf_ready(model=model, refresh=False)
        )
        caller_excl = {"m1", "m2"}
        picked_sb = sp2.pick_for_session(
            realm="cn", session_key="sb-refresh-skip", model="deepseek-v4.1-flash",
            exclude=caller_excl)
        self.assertIsNotNone(picked_sb)
        self.assertEqual(picked_sb.uid, "s-ok")
        self.assertEqual(caller_excl, {"m1", "m2"})


if __name__ == "__main__":
    unittest.main()

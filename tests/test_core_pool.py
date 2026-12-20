"""Focused unit tests for wb_core_pool reusable scheduler & Mistral policy integration."""

import io
import json
import os
import shutil
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import wb_accounts
import wb_core_pool
import wb_mistral


class _DummyAccount:
    """Minimal account object proving DefaultPoolPolicy works with zero subclassing."""

    def __init__(self, uid, priority=100, disabled=False, cool_until=0.0):
        self.uid = uid
        self.priority = priority
        self.disabled = disabled
        self.cool_until = cool_until
        self.in_flight = 0
        self.last_used_monotonic = 0.0
        self._lock = threading.Lock()


class _FakeHTTPResponse:
    def __init__(self, payload_bytes, status=200, headers=None):
        self.status = status
        self.headers = headers or {}
        self._buf = io.BytesIO(payload_bytes)
        self.closed = False

    def readline(self):
        return self._buf.readline()

    def read(self, n=-1):
        return self._buf.read(n)

    def close(self):
        self.closed = True


class TestCorePoolEngineAndMistralPolicy(unittest.TestCase):
    def setUp(self):
        self.adir = tempfile.mkdtemp(prefix="wb_core_pool_test_")
        wb_mistral._POOLS.clear()
        wb_mistral.invalidate_overview()

    def tearDown(self):
        wb_mistral._POOLS.clear()
        wb_mistral.invalidate_overview()
        shutil.rmtree(self.adir, ignore_errors=True)

    def test_default_policy_works_out_of_the_box(self):
        """A brand-new realm can use CorePoolScheduler + DefaultPoolPolicy without overriding any hook."""
        aff = wb_accounts.SessionAffinity(ttl=1800)
        cfg = wb_core_pool.PoolConfig(core_pool_size=1, core_max_sessions=1, max_concurrent=1)
        sched = wb_core_pool.CorePoolScheduler(aff, config=cfg)
        a1 = _DummyAccount("acc1", priority=200)
        a2 = _DummyAccount("acc2", priority=100)

        acct1, b1 = sched.acquire_or_plan([a1, a2], session_key="s1", estimated_tokens=20000)
        self.assertEqual((acct1.uid, b1), ("acc1", "default"))
        self.assertEqual(a1.in_flight, 1)

        # Core acc1 full (concurrency=1 & sessions=1) -> automatically pulls up standby acc2
        acct2, b2 = sched.acquire_or_plan([a1, a2], session_key="s2", estimated_tokens=20000)
        self.assertEqual((acct2.uid, b2), ("acc2", "default"))
        self.assertEqual(a2.in_flight, 1)

        # Both accounts now at concurrency=1 -> HTTP 520 PoolBusyError
        with self.assertRaises(wb_core_pool.PoolBusyError) as ctx:
            sched.acquire_or_plan([a1, a2], session_key="s3", estimated_tokens=500)
        self.assertEqual(ctx.exception.status, 520)
        self.assertEqual(ctx.exception.reason, "concurrency_full")

        sched.policy.release_concurrency(acct1)
        sched.policy.release_concurrency(acct2)

    def test_core_auto_replaces_exhausted_and_dual_cooled_mistral_accounts(self):
        """MistralPoolPolicy evicts dual-exhausted / dual-cooled core slots and promotes standby accounts."""
        cfg = wb_mistral.save_config(
            self.adir,
            {"enabled": True, "core_pool_size": 2, "core_max_sessions": 5, "max_concurrent": 5},
        )
        wb_mistral.import_accounts(
            cfg,
            "a1|mstrl_core_a1_111111111111111111111111\n"
            "a2|mstrl_core_a2_222222222222222222222222\n"
            "a3|mstrl_core_a3_333333333333333333333333\n"
            "a4|mstrl_core_a4_444444444444444444444444",
            refresh=False,
        )
        pool = wb_mistral.pool_for(self.adir)
        a1, a2, a3, a4 = pool.snapshot_accounts()
        a1.priority, a2.priority, a3.priority, a4.priority = 400, 300, 200, 100

        st0 = pool.core_pool_status(config=cfg)
        self.assertEqual(st0["active_uids"], [a1.uid, a2.uid])

        # Exhaust both Vibe and Studio on a1, and bucket-cool both buckets on a2 (while cool_until stays 0)
        now = time.time()
        a1.vibe_quota = {"percent": 100.0, "total": 300.0, "used": 300.0, "remaining": 0.0, "payg_enabled": False}
        a1.studio_quota = {"percent": 100.0, "total": 30.0, "used": 30.0, "remaining": 0.0, "payg_enabled": False}
        a2.vibe_cool_until = now + 120.0
        a2.api_cool_until = now + 120.0

        st1 = pool.core_pool_status(config=cfg)
        self.assertEqual(st1["active_uids"], [a3.uid, a4.uid])
        picked, bucket = pool.acquire_candidate(cfg, session_key="s-fresh", estimated_tokens=1000)
        try:
            self.assertIn(picked.uid, (a3.uid, a4.uid))
            self.assertEqual(bucket, "vibe")
        finally:
            pool.release(picked)

    def test_standby_overflow_on_session_full_and_concurrency_full(self):
        """Standby accounts outside core_pool_size are pulled up when core hits session OR concurrency cap."""
        cfg = wb_mistral.save_config(
            self.adir,
            {"enabled": True, "core_pool_size": 1, "core_max_sessions": 2, "max_concurrent": 1},
        )
        wb_mistral.import_accounts(
            cfg,
            "core1|mstrl_ov_11111111111111111111111111\n"
            "standby2|mstrl_ov_22222222222222222222222222",
            refresh=False,
        )
        pool = wb_mistral.pool_for(self.adir)
        a1, a2 = pool.snapshot_accounts()
        a1.priority, a2.priority = 200, 100

        # 1) Core concurrency saturated (1/1) -> pulls up standby a2 immediately
        p1, _ = pool.acquire_candidate(cfg, session_key="sess-1", estimated_tokens=15000)
        self.assertEqual(p1.uid, a1.uid)
        p2, _ = pool.acquire_candidate(cfg, session_key="sess-2", estimated_tokens=15000)
        self.assertEqual(p2.uid, a2.uid)
        pool.release(p1)
        pool.release(p2)

        # 2) Fill core a1's 2nd session slot -> core sessions full (2/2), concurrency 0/1 -> next session overflows to a2
        p3, _ = pool.acquire_candidate(cfg, session_key="sess-3", estimated_tokens=15000)
        self.assertEqual(p3.uid, a1.uid)
        pool.release(p3)
        p4, _ = pool.acquire_candidate(cfg, session_key="sess-4", estimated_tokens=15000)
        self.assertEqual(p4.uid, a2.uid)
        pool.release(p4)
        self.assertGreaterEqual(pool.core_pool_status(config=cfg)["overflow_picks"], 2)

    def test_evict_small_tokens_under_10k_first_and_protect_inflight(self):
        """When all accounts' sessions are full, evict smallest idle <10k session while protecting in-flight & >=10k."""
        cfg = wb_mistral.save_config(
            self.adir,
            {
                "enabled": True,
                "core_pool_size": 1,
                "core_max_sessions": 3,
                "max_concurrent": 3,
                "evict_small_tokens": 10000,
                "evict_idle_minutes": 10,
            },
        )
        wb_mistral.import_accounts(cfg, "solo|mstrl_ev_1111111111111111111111111111", refresh=False)
        pool = wb_mistral.pool_for(self.adir)
        now = time.time()

        # Bind 3 sessions: s-inflight (500 tok, in-flight!), s-small (3500 tok, idle), s-big (50000 tok, idle)
        for sk, toks in (("s-inflight", 500), ("s-small", 3500), ("s-big", 50000)):
            acct, _ = pool.acquire_candidate(cfg, session_key=sk, estimated_tokens=toks, now=now)
            pool.release(acct)

        # New session arrives while s-inflight is in-flight: must evict s-small (not s-inflight, not s-big!)
        acct, _ = pool.acquire_candidate(
            cfg,
            session_key="s-new",
            estimated_tokens=20000,
            inflight_keys=lambda: ("s-inflight",),
            now=now + 5,
        )
        pool.release(acct)
        self.assertIsNotNone(pool.affinity.peek("s-inflight", now=now + 5))
        self.assertIsNotNone(pool.affinity.peek("s-big", now=now + 5))
        self.assertIsNone(pool.affinity.peek("s-small", now=now + 5))
        self.assertEqual(pool.affinity.peek("s-new", now=now + 5), acct.uid)
        self.assertEqual(pool.core_pool_status(config=cfg)["evicted_small"], 1)
        self.assertEqual(pool.core_pool_status(config=cfg)["evicted_idle"], 0)

    def test_evict_idle_over_10min_when_no_small_tokens(self):
        """When no idle <10k session exists, evict the longest-idle session >= 10 minutes old."""
        cfg = wb_mistral.save_config(
            self.adir,
            {
                "enabled": True,
                "core_pool_size": 1,
                "core_max_sessions": 2,
                "max_concurrent": 3,
                "evict_small_tokens": 10000,
                "evict_idle_minutes": 10,
            },
        )
        wb_mistral.import_accounts(cfg, "solo|mstrl_id_1111111111111111111111111111", refresh=False)
        pool = wb_mistral.pool_for(self.adir)
        t0 = time.time()

        # Both sessions are >= 10k: s-old idle 12 min, s-recent idle 2 min
        a, _ = pool.acquire_candidate(cfg, session_key="s-old", estimated_tokens=40000, now=t0 - 720)
        pool.release(a)
        a, _ = pool.acquire_candidate(cfg, session_key="s-recent", estimated_tokens=25000, now=t0 - 120)
        pool.release(a)

        a, _ = pool.acquire_candidate(cfg, session_key="s-incoming", estimated_tokens=30000, now=t0)
        pool.release(a)
        self.assertIsNone(pool.affinity.peek("s-old", now=t0))
        self.assertIsNotNone(pool.affinity.peek("s-recent", now=t0))
        self.assertIsNotNone(pool.affinity.peek("s-incoming", now=t0))
        self.assertEqual(pool.core_pool_status(config=cfg)["evicted_small"], 0)
        self.assertEqual(pool.core_pool_status(config=cfg)["evicted_idle"], 1)

    def test_raise_520_when_saturated_and_un_evictable(self):
        """Raise MistralBusy (HTTP 520) when all sessions are >=10k & recent, OR all concurrency is full."""
        cfg = wb_mistral.save_config(
            self.adir,
            {
                "enabled": True,
                "core_pool_size": 1,
                "core_max_sessions": 2,
                "max_concurrent": 2,
                "evict_small_tokens": 10000,
                "evict_idle_minutes": 10,
            },
        )
        wb_mistral.import_accounts(cfg, "solo|mstrl_520_111111111111111111111111111", refresh=False)
        pool = wb_mistral.pool_for(self.adir)
        now = time.time()

        # Case 1: Both sessions >= 10k and active within 10 min -> HTTP 520
        a1, _ = pool.acquire_candidate(cfg, session_key="big-1", estimated_tokens=30000, now=now - 60)
        pool.release(a1)
        a2, _ = pool.acquire_candidate(cfg, session_key="big-2", estimated_tokens=20000, now=now - 30)
        pool.release(a2)

        with self.assertRaises(wb_mistral.MistralBusy) as ctx1:
            pool.acquire_candidate(cfg, session_key="new-req", estimated_tokens=500, now=now)
        self.assertEqual(ctx1.exception.status, 520)
        self.assertIn("号池满载", str(ctx1.exception))

        # Case 2: All concurrency slots actively in-flight -> HTTP 520 even if new session matches sticky or small exists
        h1, _ = pool.acquire_candidate(cfg, session_key="big-1", estimated_tokens=30000, now=now)
        h2, _ = pool.acquire_candidate(cfg, session_key="big-2", estimated_tokens=20000, now=now)
        try:
            with self.assertRaises(wb_mistral.MistralBusy) as ctx2:
                pool.acquire_candidate(cfg, session_key="third", estimated_tokens=100, now=now)
            self.assertEqual(ctx2.exception.status, 520)
        finally:
            pool.release(h1)
            pool.release(h2)
        self.assertGreaterEqual(pool.core_pool_status(config=cfg)["busy_520"], 2)

    def test_atomic_concurrency_cap_under_parallel_threads(self):
        """20 concurrent threads against 2 accounts * max_concurrent=2 must strictly allow 4 and 520 the rest."""
        cfg = wb_mistral.save_config(
            self.adir,
            {"enabled": True, "core_pool_size": 2, "core_max_sessions": 50, "max_concurrent": 2},
        )
        wb_mistral.import_accounts(
            cfg,
            "a1|mstrl_par_111111111111111111111111111\n"
            "a2|mstrl_par_222222222222222222222222222",
            refresh=False,
        )
        pool = wb_mistral.pool_for(self.adir)
        barrier = threading.Barrier(20)
        acquired = []
        busy_errors = []
        lock = threading.Lock()

        def worker(i):
            barrier.wait()
            try:
                acct, _ = pool.acquire_candidate(cfg, session_key=f"par-{i}", estimated_tokens=1000)
                with lock:
                    acquired.append(acct)
            except wb_mistral.MistralBusy as exc:
                with lock:
                    busy_errors.append(exc.status)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(20)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10)

        try:
            self.assertEqual(len(acquired), 4)
            self.assertEqual(len(busy_errors), 16)
            self.assertTrue(all(s == 520 for s in busy_errors))
            for a in pool.snapshot_accounts():
                self.assertLessEqual(a.in_flight, 2)
        finally:
            for a in acquired:
                pool.release(a)
        for a in pool.snapshot_accounts():
            self.assertEqual(a.in_flight, 0)

    def test_stream_exact_prompt_tokens_feedback_and_redis_roundtrip(self):
        """MistralStream updates exact prompt_tokens in scheduler; Redis restore protects unknown-meta sessions."""
        cfg = wb_mistral.save_config(
            self.adir,
            {
                "enabled": True,
                "core_pool_size": 1,
                "core_max_sessions": 1,
                "max_concurrent": 5,
                "evict_small_tokens": 10000,
                "evict_idle_minutes": 10,
            },
        )
        wb_mistral.import_accounts(cfg, "solo|mstrl_fb_1111111111111111111111111111", refresh=False)
        pool = wb_mistral.pool_for(self.adir)

        # Turn 1 looks small by text estimate ("hi"), but upstream reports 25,000 prompt_tokens
        sse = (
            b'data: {"id":"c1","choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}],'
            b'"usage":{"prompt_tokens":25000,"completion_tokens":5,"total_tokens":25005}}\n\n'
            b"data: [DONE]\n\n"
        )
        with mock.patch.object(wb_mistral, "_open_mistral_http", return_value=_FakeHTTPResponse(sse)):
            stream, acct, _ = wb_mistral.open_chat(
                cfg,
                {"model": "mistral-large-latest", "messages": [{"role": "user", "content": "hi"}]},
                session_key="sess-grew-big",
            )
            with stream:
                list(stream)
        self.assertEqual(acct.in_flight, 0)

        # Because upstream reported 25,000 >= 10k and recent, incoming session must get 520 instead of evicting it
        with self.assertRaises(wb_mistral.MistralBusy):
            pool.acquire_candidate(cfg, session_key="sess-intruder", estimated_tokens=500)

        # Export -> restore roundtrip preserves session_meta (25,000)
        exported = pool.export_core_state(force=True)
        self.assertIn("session_meta", exported)
        self.assertEqual(exported["session_meta"]["sess-grew-big"]["tokens"], 25000)

        # Legacy Redis payload WITHOUT session_meta must still protect restored session from <10k eviction
        legacy_payload = {
            "version": 1,
            "core_slots": exported["core_slots"],
            "bindings": exported["bindings"],
        }
        wb_mistral._POOLS.clear()
        pool2 = wb_mistral.pool_for(self.adir)
        pool2.apply_core_pool(config=cfg)
        res = pool2.restore_core_state(legacy_payload)
        self.assertEqual(res["restored_bindings"], 1)
        with self.assertRaises(wb_mistral.MistralBusy):
            pool2.acquire_candidate(cfg, session_key="sess-after-restart", estimated_tokens=500)

        # Restoring stale 2h bindings exceeding core_max_sessions must immediately clamp TTL <= 30m
        # AND trim excess sessions down to core_max_sessions (keeping big recent sessions over small/old ones)
        now = time.time()
        cfg3 = wb_mistral.save_config(
            self.adir,
            {"enabled": True, "core_pool_size": 1, "core_max_sessions": 2, "core_session_ttl_minutes": 30, "max_concurrent": 5},
        )
        wb_mistral._POOLS.clear()
        pool3 = wb_mistral.pool_for(self.adir)
        pool3.apply_core_pool(config=cfg3)
        uid = pool3.snapshot_accounts()[0].uid
        stale_payload = {
            "version": 1,
            "core_slots": [uid],
            "bindings": {
                "old-2h-small": [[uid, now + 5000]],
                "old-2h-older": [[uid, now + 4000]],
                "keep-big-1": [[uid, now + 5200]],
                "keep-big-2": [[uid, now + 5400]],
            },
            "session_meta": {
                "old-2h-small": {"tokens": 1200, "last_active": now - 10, "exact": True},
                "old-2h-older": {"tokens": 20000, "last_active": now - 900, "exact": True},
                "keep-big-1": {"tokens": 30000, "last_active": now - 60, "exact": True},
                "keep-big-2": {"tokens": 40000, "last_active": now - 30, "exact": True},
            },
        }
        r3 = pool3.restore_core_state(stale_payload)
        self.assertEqual(r3["trimmed"], 2)
        self.assertGreaterEqual(r3["clamped"], 2)
        # Only keep-big-1 and keep-big-2 survive, and both expiries are clamped to <= now + 1800s
        self.assertIsNone(pool3.affinity.peek("old-2h-small", now=now))
        self.assertIsNone(pool3.affinity.peek("old-2h-older", now=now))
        self.assertEqual(pool3.affinity.peek("keep-big-1", now=now), uid)
        self.assertEqual(pool3.affinity.peek("keep-big-2", now=now), uid)
        for entries in pool3.affinity.bindings.values():
            self.assertLessEqual(entries[0][1], now + 1805)

        # note_success must NOT bypass core_max_sessions when account is already at cap (2/2)
        pool3.note_success(pool3.get(uid), session_key="over-cap-sneak", estimated_tokens=500)
        self.assertIsNone(pool3.affinity.peek("over-cap-sneak", now=now))
        ov3 = wb_mistral.overview(cfg3, force=True)
        acct_pub = ov3["accounts"][0]
        self.assertEqual(acct_pub["active_sessions"], 2)
        self.assertEqual(acct_pub["max_sessions"], 2)
        self.assertEqual(acct_pub["max_concurrent"], 5)
        self.assertIsNotNone(acct_pub["soonest_session_expiry"])
        self.assertLessEqual(acct_pub["soonest_session_expiry"], 1805)
        self.assertEqual(acct_pub["small_sessions"], 0)
        self.assertEqual(ov3["summary"]["total_max_concurrent"], 5)
        self.assertEqual(ov3["summary"]["total_max_sessions"], 2)
        self.assertEqual(ov3["summary"]["effective_session_ttl_minutes"], 30)

        # Round-1 P1-1: legacy Redis snapshot WITHOUT session_meta must trim oldest orig_prim_exp first
        # (NOT lexical key order after clamping all to max_exp) + P2-2: NaN expiry sanitized cleanly
        wb_mistral._POOLS.clear()
        pool4 = wb_mistral.pool_for(self.adir)
        pool4.apply_core_pool(config=cfg3)
        uid4 = pool4.snapshot_accounts()[0].uid
        legacy_stale = {
            "version": 1,
            "core_slots": [uid4],
            "bindings": {
                "a-newest-by-exp": [[uid4, now + 7000]],
                "b-mid-by-exp": [[uid4, now + 6500]],
                "z-oldest-by-exp": [[uid4, now + 3500]],
                "nan-corrupt": [[uid4, float("nan")]],
            },
        }
        r4 = pool4.restore_core_state(legacy_stale)
        self.assertEqual(r4["trimmed"], 1)
        self.assertIsNone(pool4.affinity.peek("z-oldest-by-exp", now=now))
        self.assertIsNone(pool4.affinity.peek("nan-corrupt", now=now))
        self.assertEqual(pool4.affinity.peek("a-newest-by-exp", now=now), uid4)
        self.assertEqual(pool4.affinity.peek("b-mid-by-exp", now=now), uid4)

        # Round-1 P2-1: live apply_core_pool(..., inflight_keys=...) protects active in-flight sessions from trim
        cfg_shrink = wb_mistral.save_config(
            self.adir,
            {"enabled": True, "core_pool_size": 1, "core_max_sessions": 1, "core_session_ttl_minutes": 30, "max_concurrent": 5},
        )
        # Mark b-mid-by-exp (which is older than a-newest-by-exp) as in-flight -> must keep b-mid-by-exp and trim a-newest-by-exp!
        pool4.apply_core_pool(config=cfg_shrink, inflight_keys=("b-mid-by-exp",))
        self.assertEqual(pool4.affinity.peek("b-mid-by-exp", now=now), uid4)
        self.assertIsNone(pool4.affinity.peek("a-newest-by-exp", now=now))

        # Round-1 P2-2: demote_session must NOT promote a fallback account beyond core_max_sessions
        wb_mistral.import_accounts(cfg_shrink, "second|mstrl_fb_2222222222222222222222222222", refresh=False)
        uid4_b = [a.uid for a in pool4.snapshot_accounts() if a.uid != uid4][0]
        # Give uid4_b 1 active session (at cap=1), give s-multi primary=uid4, history=[uid4, uid4_b]
        pool4._scheduler.bind_session("s-cap-holder", uid4_b, now=now, tokens=20000, exact=True)
        with pool4.affinity._lock:
            pool4.affinity.bindings["s-multi"] = [(uid4, now + 1800), (uid4_b, now + 1800)]
        pool4.demote_session("s-multi", uid4)
        # Because uid4_b is already at cap (1/1), s-multi must NOT promote uid4_b to 2/1!
        self.assertIsNone(pool4.affinity.peek("s-multi", now=now))
        self.assertEqual(pool4.affinity.primary_counts([uid4_b], now=now).get(uid4_b, 0), 1)

        # Full-pool mode (core_pool_size == 0): note_success binds freely & overview reports 120m TTL
        cfg_full = wb_mistral.save_config(
            self.adir,
            {"enabled": True, "core_pool_size": 0, "core_max_sessions": 1, "core_session_ttl_minutes": 30, "max_concurrent": 5},
        )
        pool4.apply_core_pool(config=cfg_full)
        pool4.note_success(pool4.get(uid4_b), session_key="s-full-free", estimated_tokens=500)
        self.assertEqual(pool4.affinity.peek("s-full-free", now=now), uid4_b)
        ov_full = wb_mistral.overview(cfg_full, force=True)
        self.assertEqual(ov_full["summary"]["effective_session_ttl_minutes"], 120)

    def test_disable_malformed_400_no_leak_and_turn2_key_migration(self):
        """Regression for P1-1 (disable), P1-2 (400 no in_flight leak), and P2-7 (Turn-2 key migration)."""
        cfg = wb_mistral.save_config(
            self.adir,
            {"enabled": True, "core_pool_size": 1, "core_max_sessions": 2, "max_concurrent": 1},
        )
        wb_mistral.import_accounts(
            cfg,
            "a1|mstrl_reg_111111111111111111111111111\n"
            "a2|mstrl_reg_222222222222222222222222222",
            refresh=False,
        )
        pool = wb_mistral.pool_for(self.adir)
        a1, a2 = pool.snapshot_accounts()
        a1.priority, a2.priority = 200, 100

        # P1-2: malformed messages normalizing to empty must raise 400 BEFORE acquiring in_flight
        with self.assertRaises(wb_mistral.MistralBadRequest):
            wb_mistral.open_chat(
                cfg,
                {"model": "mistral-large-latest", "messages": [{"role": "assistant", "content": ""}]},
                session_key="bad-400",
            )
        self.assertEqual(a1.in_flight, 0)
        self.assertEqual(a2.in_flight, 0)
        self.assertIsNone(pool.affinity.peek("bad-400"))

        # P2-7: replace_session_key migrates binding & session_meta cleanly without doubling session count
        p1, _ = pool.acquire_candidate(cfg, session_key="turn1-key", estimated_tokens=22000)
        pool.release(p1)
        self.assertTrue(pool.replace_session_key("turn1-key", "turn2-key", p1.uid))
        self.assertIsNone(pool.affinity.peek("turn1-key"))
        self.assertEqual(pool.affinity.peek("turn2-key"), p1.uid)
        self.assertEqual(pool.affinity.primary_counts([p1.uid]).get(p1.uid), 1)
        self.assertEqual(pool._scheduler._session_meta.get("turn2-key", {}).get("tokens"), 22000)

        # P1-1: disable() must cleanly prune core slots & affinity without AttributeError
        res = wb_mistral.disable(cfg, a1.uid, reason="maintenance")
        self.assertTrue(res["ok"])
        self.assertTrue(a1.disabled)
        self.assertIsNone(pool.affinity.peek("turn2-key"))
        self.assertEqual(pool.core_pool_status(config=cfg)["active_uids"], [a2.uid])

        # Round-2 P2: set_proxy_slot() must immediately refresh acct.proxy_url even when settings.json mtime is unchanged
        import wb_settings
        wb_settings.save(self.adir, {"proxy_slots": [{"id": "slot1", "label": "HK", "url": "http://127.0.0.1:18080"}]})
        with pool._lock:
            pool._resolve_proxy_urls_locked(force=True)
        self.assertEqual(a2.proxy_url, "")
        wb_mistral.set_proxy_slot(cfg, a2.uid, "slot1")
        self.assertEqual(a2.proxy_url, "http://127.0.0.1:18080")
        wb_mistral.set_proxy_slot(cfg, a2.uid, "")
        self.assertEqual(a2.proxy_url, "")

        # Round-2 P3: PoolConfig._safe_float rejects NaN / Inf cleanly
        pc_nan = wb_core_pool.PoolConfig(evict_idle_minutes=float("nan"))
        pc_inf = wb_core_pool.PoolConfig(evict_idle_minutes=float("inf"))
        self.assertEqual(pc_nan.evict_idle_seconds, 600.0)
        self.assertEqual(pc_inf.evict_idle_seconds, 600.0)

    def test_model_tier_strict_order_stage4_narrowing_and_evict_thresholds(self):
        """Regression for P1-3 (model>bucket order), P1-4 (Stage 4 narrowing), P2-1 (idle=0), P2-2 (tools estimate)."""
        # P2-2: estimate_chat_prompt_tokens must include OpenAI tool schemas & tool_calls
        big_desc = "x" * 40000
        est = wb_core_pool.estimate_chat_prompt_tokens({
            "messages": [{"role": "assistant", "content": None, "tool_calls": [{"function": {"name": "f", "arguments": '{"a":1}'}}]}],
            "tools": [{"type": "function", "function": {"name": "search", "description": "s", "parameters": {"type": "object", "properties": {"q": {"description": big_desc}}}}}],
        })
        self.assertGreater(est, 10000)

        # P1-3 & P1-4: a1 supports target model (Studio only), a2 does NOT support target model (Vibe available)
        cfg = wb_mistral.save_config(
            self.adir,
            {"enabled": True, "core_pool_size": 2, "core_max_sessions": 1, "max_concurrent": 3, "evict_small_tokens": 10000, "evict_idle_minutes": 0},
        )
        wb_mistral.import_accounts(
            cfg,
            "a1|mstrl_ord_111111111111111111111111111\n"
            "a2|mstrl_ord_222222222222222222222222222",
            refresh=False,
        )
        pool = wb_mistral.pool_for(self.adir)
        a1, a2 = pool.snapshot_accounts()
        a1.served_models = ["mistral-large-4"]
        a2.served_models = ["deepseek-v4-1-flash-1017"]
        # a1 Vibe exhausted -> only Studio ("api") left; a2 has Vibe available but lacks mistral-large-4
        a1.vibe_quota = {"percent": 100.0, "total": 300.0, "used": 300.0, "remaining": 0.0, "payg_enabled": False}
        now = time.time()

        # Bind 1 small session on each account (a2 has smaller 100-tok session, a1 has 2000-tok session)
        pool._scheduler.bind_session("s-a1-small", a1.uid, now=now, tokens=2000, exact=True)
        pool._scheduler.bind_session("s-a2-tiny", a2.uid, now=now, tokens=100, exact=True)

        # Stage 4 for mistral-large-4 must narrow to a1 (supports model) instead of evicting innocent s-a2-tiny!
        picked, bucket = pool.acquire_candidate(cfg, session_key="s-want-large4", requested_model="mistral-large-4", estimated_tokens=30000, now=now)
        pool.release(picked)
        self.assertEqual((picked.uid, bucket), (a1.uid, "api"))
        self.assertIsNotNone(pool.affinity.peek("s-a2-tiny", now=now))
        self.assertIsNone(pool.affinity.peek("s-a1-small", now=now))

        # P2-1: evict_idle_minutes == 0 disables Level-2 idle eviction -> big session on a1 stays protected -> 520!
        with self.assertRaises(wb_mistral.MistralBusy):
            pool.acquire_candidate(cfg, session_key="s-want-large4-2", requested_model="mistral-large-4", estimated_tokens=30000, now=now + 900)

        # Timeout alignment (Attempt 1 fast-cut 14s + Attempt 2 safety 22s + Attempt 3 19s = 55s < 60s),
        # warm-cache preservation, retry log, and [DONE] EOF drain
        self.assertEqual(wb_mistral.DEFAULT_FIRST_TOKEN_TIMEOUT, 14)
        self.assertEqual(wb_mistral.OPEN_BUDGET_SECONDS, 55.0)
        cfg_to = wb_mistral.save_config(
            self.adir,
            {"enabled": True, "core_pool_size": 3, "core_max_sessions": 5, "max_concurrent": 5, "first_token_timeout_seconds": 14},
        )
        wb_mistral.import_accounts(cfg_to, "a3|mstrl_ord_333333333333333333333333333", refresh=False)
        a1, a2, a3 = pool.snapshot_accounts()
        a1.vibe_quota = {"percent": 1.0, "total": 300.0, "used": 3.0, "remaining": 297.0, "payg_enabled": False}
        for acct_i in (a1, a2, a3):
            acct_i.served_models = ["deepseek-v4-1-flash-1017"]
        pool.affinity.bindings.clear()
        pool._scheduler.bind_session("warm-sess", a1.uid, now=now, tokens=150000, exact=True)

        fake_clock = [1000.0]
        seen_timeouts = []
        logged_msgs = []
        wb_mistral.set_logger(lambda msg, **kw: logged_msgs.append(msg))
        try:
            def fake_timeout_open(acct, c, req_body, bucket="vibe", session_key=None, timeout=18.0):
                seen_timeouts.append((acct.uid, round(timeout, 1)))
                fake_clock[0] += timeout
                err = wb_mistral.MistralUnavailable("连接上游超时或断开：timed out", status=502, code="upstream_timeout")
                err._wb_pool_reused = True
                err._req_bytes = 1220000
                raise err

            with mock.patch.object(wb_mistral.time, "monotonic", side_effect=lambda: fake_clock[0]), \
                 mock.patch.object(wb_mistral, "_open_mistral_http", side_effect=fake_timeout_open):
                with self.assertRaises(wb_mistral.MistralUnavailable):
                    wb_mistral.open_chat(
                        cfg_to,
                        {"model": "deepseek-v4.1-flash", "messages": [{"role": "user", "content": "hi"}]},
                        session_key="warm-sess",
                    )
        finally:
            wb_mistral.set_logger(None)

        # 3 accounts fit cleanly inside 55s budget with tight 14s blackhole retries (4th account would get 13s)
        self.assertEqual([t for _, t in seen_timeouts], [14.0, 14.0, 14.0])
        self.assertEqual(seen_timeouts[0][0], a1.uid)
        self.assertEqual(len({u for u, _ in seen_timeouts}), 3)
        # All 3 timed out -> failed fallbacks a2/a3 demoted while warm-cache owner a1 preserved!
        self.assertEqual(pool.affinity.peek("warm-sess"), a1.uid)
        self.assertEqual(len(logged_msgs), 3)
        self.assertTrue(any("reused=1" in m and "bytes=1220000" in m for m in logged_msgs))

        # Adaptive payload-size + attempt-index timeout tiers:
        # Attempt 1 (fast failover): <2MiB=base(14s/12s), 2~4MiB=16s, >=4MiB or >=10 imgs=20s
        self.assertEqual(wb_mistral._effective_first_token_timeout(12, 500_000, attempt_idx=0), 12.0)
        self.assertEqual(wb_mistral._effective_first_token_timeout(14, 500_000, attempt_idx=0), 14.0)
        self.assertEqual(wb_mistral._effective_first_token_timeout(14, 2 * 1024 * 1024 - 1, attempt_idx=0), 14.0)
        self.assertEqual(wb_mistral._effective_first_token_timeout(14, 2 * 1024 * 1024, attempt_idx=0), 16.0)
        self.assertEqual(wb_mistral._effective_first_token_timeout(14, 4 * 1024 * 1024 - 1, attempt_idx=0), 16.0)
        self.assertEqual(wb_mistral._effective_first_token_timeout(14, 4 * 1024 * 1024, attempt_idx=0), 20.0)
        # retained_images exact threshold 9 vs 10
        self.assertEqual(wb_mistral._effective_first_token_timeout(14, 500_000, retained_images=9, attempt_idx=0), 14.0)
        self.assertEqual(wb_mistral._effective_first_token_timeout(14, 500_000, retained_images=10, attempt_idx=0), 20.0)
        self.assertEqual(wb_mistral._effective_first_token_timeout(14, 500_000, retained_images=9, attempt_idx=1), 14.0)
        self.assertEqual(wb_mistral._effective_first_token_timeout(14, 500_000, retained_images=10, attempt_idx=1), 22.0)
        # Attempt 2+ (tight blackhole retry): <2MiB=14s, 2~4MiB=18s, >=4MiB or >=10 imgs=22s
        self.assertEqual(wb_mistral._effective_first_token_timeout(14, 500_000, attempt_idx=1), 14.0)
        self.assertEqual(wb_mistral._effective_first_token_timeout(14, 2 * 1024 * 1024, attempt_idx=1), 18.0)
        self.assertEqual(wb_mistral._effective_first_token_timeout(14, 4 * 1024 * 1024, attempt_idx=1), 22.0)
        # Operator lower base_timeout (<14, e.g. 10) and higher base_timeout (>14) are both respected
        self.assertEqual(wb_mistral._effective_first_token_timeout(10, 500_000, attempt_idx=0), 10.0)
        self.assertEqual(wb_mistral._effective_first_token_timeout(10, 2 * 1024 * 1024, attempt_idx=0), 16.0)
        self.assertEqual(wb_mistral._effective_first_token_timeout(10, 500_000, attempt_idx=1), 14.0)
        self.assertEqual(wb_mistral._effective_first_token_timeout(32, 2 * 1024 * 1024, attempt_idx=0), 32.0)
        self.assertEqual(wb_mistral._effective_first_token_timeout(60, 5 * 1024 * 1024, open_budget=60.0, attempt_idx=1), 60.0)
        # Strict open_budget cap + bool/NaN/negative attempt_idx guard (P2-4 & P3-3)
        self.assertEqual(wb_mistral._effective_first_token_timeout(120, 100, open_budget=55.0), 55.0)
        self.assertEqual(wb_mistral._effective_first_token_timeout(True, 0), 14.0)
        self.assertEqual(wb_mistral._effective_first_token_timeout(14, 5 * 1024 * 1024, open_budget=True, attempt_idx=1), 22.0)
        self.assertEqual(wb_mistral._effective_first_token_timeout(float("nan"), 0, attempt_idx=True), 14.0)
        self.assertEqual(wb_mistral._effective_first_token_timeout(14, 500_000, attempt_idx=-3), 14.0)
        # _clamped_int rejects bool and inf cleanly
        self.assertEqual(wb_mistral._clamped_int(True, 14, 10, 180), 14)
        self.assertEqual(wb_mistral._clamped_int(float("inf"), 14, 10, 180), 14)
        # Multi-byte UTF-8 CJK estimation, JSON escape inflation (P2-2), and messages-first priority over huge tools (P2-3)
        cjk_est = wb_mistral._estimate_payload_bytes({"messages": [{"role": "user", "content": "中" * 800_000}]}, cap=wb_mistral.XLARGE_PAYLOAD_BYTES)
        self.assertGreaterEqual(cjk_est, wb_mistral.LARGE_PAYLOAD_BYTES)
        self.assertLess(cjk_est, wb_mistral.XLARGE_PAYLOAD_BYTES)
        self.assertEqual(wb_mistral._effective_first_token_timeout(14, cjk_est, attempt_idx=0), 16.0)
        self.assertEqual(wb_mistral._effective_first_token_timeout(14, cjk_est, attempt_idx=1), 18.0)
        esc_est = wb_mistral._estimate_payload_bytes({"messages": [{"role": "user", "content": '{"k":"v"}\n' * 160_000}]}, cap=wb_mistral.XLARGE_PAYLOAD_BYTES)
        self.assertGreaterEqual(esc_est, wb_mistral.LARGE_PAYLOAD_BYTES)
        huge_tools_est = wb_mistral._estimate_payload_bytes(
            {"messages": [{"role": "user", "content": "x" * 4_300_000}], "tools": [{"p": [i for i in range(250_000)]}]},
            cap=wb_mistral.XLARGE_PAYLOAD_BYTES,
        )
        self.assertGreaterEqual(huge_tools_est, wb_mistral.XLARGE_PAYLOAD_BYTES)
        self.assertEqual(wb_mistral._estimate_payload_bytes(None), 4)

        # P1-1: MistralStream preflight enforces attempt_deadline even under keep-alive heartbeats, and clears _deadline on success
        class _KeepAliveResp:
            def __init__(self, clock_ref):
                self._clock = clock_ref
                self.status = 200
                self.headers = {}
                self.closed = False
            def readline(self):
                self._clock[0] += 10.0
                return b": keep-alive\n"
            def close(self):
                self.closed = True
        ka_clk = [3000.0]
        with mock.patch.object(wb_mistral.time, "monotonic", side_effect=lambda: ka_clk[0]):
            st_ka = wb_mistral.MistralStream(_KeepAliveResp(ka_clk), "deepseek-v4-1-flash-1017", a1, pool=None, deadline=3045.0)
            with self.assertRaises(TimeoutError):
                st_ka.preflight()
            st_ka.close()
        self.assertGreaterEqual(ka_clk[0], 3045.0)
        # P1-1: wb_upstream_pool._exchange tightens getresponse timeout using remaining deadline (no upload+hdr double timeout)
        import wb_upstream_pool
        class _FakeConn:
            def __init__(self, clock_ref):
                self._clock = clock_ref
                self.timeout = 45.0
                self.seen_getresp_timeout = None
                self.sock = mock.Mock()
            def request(self, *a, **kw):
                self._clock[0] += 12.0  # Simulate 12s large-body upload
            def getresponse(self):
                self.seen_getresp_timeout = self.timeout
                r = mock.Mock()
                r.status = 200
                r.reason = "OK"
                return r
        ex_clk = [4000.0]
        fake_conn = _FakeConn(ex_clk)
        fake_req = wb_mistral.urllib.request.Request("https://api.mistral.ai/v1/chat/completions", data=b"x", method="POST")
        with mock.patch.object(wb_upstream_pool.time, "monotonic", side_effect=lambda: ex_clk[0]):
            wb_upstream_pool._exchange(fake_conn, fake_req, "/v1/chat/completions", "https", None, ("k",), False, deadline=4045.0)
        self.assertAlmostEqual(fake_conn.seen_getresp_timeout, 33.0, places=1)

        # Full open_chat schedule check:
        # - 900KB pure text (~250k tokens): Attempt 1 fast-cut 14s + Attempt 2 22s + Attempt 3 19s = 55s
        # - 2.6MB payload (min retry 8s): 18s + 26s + 11s = 55s
        # - 4.5MB payload (min retry 10s): clean dual-window 22s + 33s = 55s (no 5s stub!)
        # - <2MB payload (3 accts, base=14): 14 + 14 + 14 (4th acct gets 13 -> 55s)
        # - 2.6MB payload (2..4MB): 16 + 18 + 21 = 55s (3 full attempts)
        # - 4.5MB payload (>=4MB): 20 + 22 + 13 = 55s (3 full attempts)
        # - 4.5MB payload fast-timeout 1s: 20s (1s) -> 22s -> 22s (leaves 10s for 4th acct)
        for acct_i in (a1, a2, a3):
            acct_i.cool_until = 0.0
            acct_i.vibe_cool_until = 0.0
            acct_i.fails = 0
        for size_bytes, expected_sched, first_elapsed in (
            (900_000, [14.0, 14.0, 14.0], None),
            (2_600_000, [16.0, 18.0, 21.0], None),
            (4_500_000, [20.0, 22.0, 13.0], None),
            (4_500_000, [20.0, 22.0, 22.0], 1.0),
        ):
            for acct_i in (a1, a2, a3):
                acct_i.cool_until = 0.0
                acct_i.vibe_cool_until = 0.0
                acct_i.fails = 0
            clk = [2000.0]
            sched = []
            def _fake_tiered_open(acct, c, req_body, bucket="vibe", session_key=None, timeout=14.0):
                sched.append((acct.uid, round(timeout, 1)))
                step = first_elapsed if (first_elapsed is not None and len(sched) == 1) else timeout
                clk[0] += step
                raise wb_mistral.MistralUnavailable("连接上游超时或断开：timed out", status=502, code="upstream_timeout")
            with mock.patch.object(wb_mistral.time, "monotonic", side_effect=lambda: clk[0]), \
                 mock.patch.object(wb_mistral, "_open_mistral_http", side_effect=_fake_tiered_open):
                with self.assertRaises(wb_mistral.MistralUnavailable):
                    wb_mistral.open_chat(
                        cfg_to,
                        {"model": "deepseek-v4.1-flash", "messages": [{"role": "user", "content": "a" * size_bytes}]},
                        session_key="tiered-" + str(size_bytes),
                    )
            self.assertEqual([t for _, t in sched], expected_sched)
            self.assertEqual(len({u for u, _ in sched}), len(expected_sched))

        # P2-1: Non-timeout fast failure (e.g. 429 in 0.2s) keeps next real inference at 12s fast-cut;
        # only AFTER a real timeout does it upgrade to 14s retry tier!
        cfg_to12 = dict(cfg_to, first_token_timeout_seconds=12)
        for acct_i in (a1, a2, a3):
            acct_i.cool_until = 0.0
            acct_i.vibe_cool_until = 0.0
            acct_i.fails = 0
        clk_429 = [2500.0]
        sched_429 = []
        def _fake_429_then_timeout(acct, c, req_body, bucket="vibe", session_key=None, timeout=12.0):
            sched_429.append(round(timeout, 1))
            if len(sched_429) == 1:
                clk_429[0] += 0.2
                raise wb_mistral.MistralRateLimitError("rate limited", status=429, code="rate_limit")
            clk_429[0] += timeout
            raise wb_mistral.MistralUnavailable("连接上游超时或断开：timed out", status=502, code="upstream_timeout")
        with mock.patch.object(wb_mistral.time, "monotonic", side_effect=lambda: clk_429[0]), \
             mock.patch.object(wb_mistral, "_open_mistral_http", side_effect=_fake_429_then_timeout):
            with self.assertRaises(wb_mistral.MistralUnavailable):
                wb_mistral.open_chat(
                    cfg_to12,
                    {"model": "deepseek-v4.1-flash", "messages": [{"role": "user", "content": "hello"}]},
                    session_key="fast-429-keep-12",
                )
        # Attempt 1 (12s -> 429 in 0.2s) -> Attempt 2 STILL 12s (timeout) -> Attempt 3 upgrades to 14s
        self.assertEqual(sched_429, [12.0, 12.0, 14.0])

        # P2-2: Low remaining budget on idx==0 strictly caps attempt_timeout to rem_now (never 5.0s overshoot)
        # and fails fast without blaming accounts when <= 0.5s remains after preprocessing.
        for acct_i in (a1, a2, a3):
            acct_i.cool_until = 0.0
            acct_i.vibe_cool_until = 0.0
            acct_i.fails = 0
        clk_low = [3000.0]
        seen_low = []
        orig_prep = wb_mistral._prepare_mistral_base
        def _slow_prep_2s(*args, **kwargs):
            clk_low[0] += 53.0  # Leaves exact 2.0s of 55.0s budget
            return orig_prep(*args, **kwargs)
        def _fake_low_open(acct, c, req_body, bucket="vibe", session_key=None, timeout=14.0):
            seen_low.append(round(timeout, 2))
            clk_low[0] += timeout
            raise wb_mistral.MistralUnavailable("timed out", status=502, code="upstream_timeout")
        with mock.patch.object(wb_mistral.time, "monotonic", side_effect=lambda: clk_low[0]), \
             mock.patch.object(wb_mistral, "_prepare_mistral_base", side_effect=_slow_prep_2s), \
             mock.patch.object(wb_mistral, "_open_mistral_http", side_effect=_fake_low_open):
            with self.assertRaises(wb_mistral.MistralUnavailable):
                wb_mistral.open_chat(cfg_to, {"model": "deepseek-v4.1-flash", "messages": [{"role": "user", "content": "hi"}]})
        self.assertEqual(seen_low, [2.0])
        self.assertLessEqual(clk_low[0] - 3000.0, 55.0)

        clk_exhaust = [3500.0]
        calls_exhaust = []
        def _slow_prep_exhaust(*args, **kwargs):
            clk_exhaust[0] += 54.8  # Leaves 0.2s <= 0.5s guard
            return orig_prep(*args, **kwargs)
        with mock.patch.object(wb_mistral.time, "monotonic", side_effect=lambda: clk_exhaust[0]), \
             mock.patch.object(wb_mistral, "_prepare_mistral_base", side_effect=_slow_prep_exhaust), \
             mock.patch.object(wb_mistral, "_open_mistral_http", side_effect=lambda *a, **kw: calls_exhaust.append(1)):
            with self.assertRaises(wb_mistral.MistralUnavailable) as ex_ctx:
                wb_mistral.open_chat(cfg_to, {"model": "deepseek-v4.1-flash", "messages": [{"role": "user", "content": "hi"}]})
        self.assertEqual(ex_ctx.exception.code, "upstream_timeout")
        self.assertEqual(calls_exhaust, [])
        self.assertTrue(all(acct_i.in_flight == 0 for acct_i in (a1, a2, a3)))

        # P2-3: End-to-end >=10 retained images (<2 MiB wire bytes) gets clean 22+33=55s dual-window
        for acct_i in (a1, a2, a3):
            acct_i.cool_until = 0.0
            acct_i.vibe_cool_until = 0.0
            acct_i.fails = 0
        clk_imgs = [4000.0]
        sched_imgs = []
        def _fake_imgs_open(acct, c, req_body, bucket="vibe", session_key=None, timeout=14.0):
            sched_imgs.append(round(timeout, 1))
            clk_imgs[0] += timeout
            raise wb_mistral.MistralUnavailable("timed out", status=502, code="upstream_timeout")
        ten_img_content = [{"type": "text", "text": "describe"}] + [
            {"type": "image_url", "image_url": {"url": f"https://example.com/i{i}.png"}} for i in range(10)
        ]
        with mock.patch.object(wb_mistral.time, "monotonic", side_effect=lambda: clk_imgs[0]), \
             mock.patch.object(wb_mistral, "_open_mistral_http", side_effect=_fake_imgs_open):
            with self.assertRaises(wb_mistral.MistralUnavailable):
                wb_mistral.open_chat(
                    cfg_to,
                    {"model": "deepseek-v4.1-flash", "messages": [{"role": "user", "content": ten_img_content}]},
                    session_key="ten-images-dual",
                )
        self.assertEqual(sched_imgs, [20.0, 22.0, 13.0])

        # P1-1: Legacy config.json (no config_version, old default 18) auto-migrates to 14 on load;
        # legacy custom value (25) is preserved; explicit save_config(..., 18) persists v2 and stays 18!
        legacy_dir = tempfile.mkdtemp(prefix="wb_legacy_cfg_")
        try:
            os.makedirs(os.path.join(legacy_dir, wb_mistral.STORE_SUBDIR), exist_ok=True)
            cfg_file = wb_mistral._config_path(legacy_dir)
            with open(cfg_file, "w") as f:
                json.dump({"enabled": True, "first_token_timeout_seconds": 18}, f)
            loaded_legacy = wb_mistral.load_config(legacy_dir)
            self.assertEqual(loaded_legacy["first_token_timeout_seconds"], 14)
            self.assertEqual(loaded_legacy["config_version"], wb_mistral.CONFIG_SCHEMA_VERSION)
            # Legacy custom value (25) must NOT be altered
            with open(cfg_file, "w") as f:
                json.dump({"enabled": True, "first_token_timeout_seconds": 25}, f)
            self.assertEqual(wb_mistral.load_config(legacy_dir)["first_token_timeout_seconds"], 25)
            # Operator explicitly saving 18 writes config_version=2 and is honored verbatim on reload
            saved_18 = wb_mistral.save_config(legacy_dir, {"first_token_timeout_seconds": 18})
            self.assertEqual(saved_18["first_token_timeout_seconds"], 18)
            self.assertEqual(saved_18["config_version"], wb_mistral.CONFIG_SCHEMA_VERSION)
            self.assertEqual(wb_mistral.load_config(legacy_dir)["first_token_timeout_seconds"], 18)
        finally:
            shutil.rmtree(legacy_dir, ignore_errors=True)

        # MistralStream must drain trailing chunked EOF on [DONE] so wb_upstream_pool can reuse keep-alive sockets
        sse_eof = (
            b'data: {"id":"c2","choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}]}\n\n'
            b"data: [DONE]\n\n"
        )
        fake_resp = _FakeHTTPResponse(sse_eof)
        st_eof = wb_mistral.MistralStream(fake_resp, "deepseek-v4-1-flash-1017", a1, pool=None, bucket="vibe")
        chunks_eof = list(st_eof)
        self.assertEqual(len(chunks_eof), 2)
        self.assertIn(b"[DONE]", chunks_eof[-1])
        # Buffer must be completely drained to EOF (0 remaining bytes) BEFORE close()
        self.assertEqual(fake_resp._buf.read(), b"")
        st_eof.close()

        # Claude Code `/v1/messages` billing-header stripping + stable session extraction regression
        import wb_proxy
        sid = "550e8400-e29b-41d4-a716-446655440000"
        t1_raw = wb_proxy.messages_to_chat({
            "model": "deepseek-v4.1-flash",
            "stream": True,
            "metadata": {"user_id": "user_deadbeef_account__session_" + sid},
            "system": [
                {"type": "text", "text": "x-anthropic-billing-header: cc_version=2.1.80; quota_hint=A; cch=aaa11;\ncc_workload=interactive;"},
                {"type": "text", "text": "You are Claude Code, helpful assistant."},
            ],
            "messages": [{"role": "user", "content": "hello world"}],
        })
        t2_raw = wb_proxy.messages_to_chat({
            "model": "deepseek-v4.1-flash",
            "stream": True,
            "metadata": {"user_id": '{"device_id":"d1","session_id":"' + sid + '"}'},
            "system": [
                {"type": "text", "text": "x-anthropic-billing-hdr: cc_version=2.1.80; cc_entrypoint=cli; cch=bbb22;"},
                {"type": "text", "text": "You are Claude Code, helpful assistant."},
            ],
            "messages": [
                {"role": "user", "content": "hello world"},
                {"role": "assistant", "content": "hi there"},
                {"role": "user", "content": "next question"},
            ],
        })
        t1_orig_sys = t1_raw["messages"][0]["content"]
        b1 = wb_mistral.build_chat_body(t1_raw)
        b2 = wb_mistral.build_chat_body(t2_raw)
        # Copy-on-write: caller payload must not be mutated
        self.assertEqual(t1_raw["messages"][0]["content"], t1_orig_sys)
        self.assertEqual(b1["messages"][0]["content"], "You are Claude Code, helpful assistant.")
        self.assertEqual(b2["messages"][0]["content"], "You are Claude Code, helpful assistant.")
        # Prefix affinity key matches across rotating cch= values (even without session headers)
        self.assertEqual(
            wb_proxy._codearts_prefix_key(b1["messages"][:2]),
            wb_proxy._codearts_prefix_key(b2["messages"][:2]),
        )
        # Same-line concatenated prose (incl. trailing semi-pair after cch= & single-char key),
        # list-form system content, bare version, and untouched non-billing prose / user role
        concat_body = wb_mistral.build_chat_body({
            "model": "deepseek-v4.1-flash",
            "messages": [
                {"role": "system", "content": "x-anthropic-billing-header: cc_version=2.1.80; cch=ccc33; quota_hint=A; Keep this prose."},
                {"role": "developer", "content": [
                    {"type": "text", "text": "x-anthropic-billing-header: 2.1.37"},
                    {"type": "text", "text": "x-anthropic-billing-header: v=2; cch=ddd44;\nSecond block stays."},
                ]},
                {"role": "system", "content": "x-anthropic-billing-header: cc_version=2.1.80; cch=eee55; env=prod is required"},
                {"role": "system", "content": "x-anthropic-billing-header: is documented in specs"},
                {"role": "user", "content": "x-anthropic-billing-header: cc_version=2.1.80; cch=user99;\nuser text"},
            ],
        })
        self.assertEqual(concat_body["messages"][0]["content"], "Keep this prose.")
        self.assertEqual(concat_body["messages"][1]["content"], [{"type": "text", "text": "Second block stays."}])
        self.assertEqual(concat_body["messages"][2]["content"], "env=prod is required")
        self.assertEqual(concat_body["messages"][3]["content"], "x-anthropic-billing-header: is documented in specs")
        self.assertIn("cch=user99", concat_body["messages"][4]["content"])
        # Direct prepare_mistral_payload also strips even if build_chat_body was bypassed
        direct_req, _ = wb_mistral.prepare_mistral_payload(t1_raw, "deepseek-v4-1-flash-1017", cfg_to)
        self.assertEqual(direct_req["messages"][0]["content"], "You are Claude Code, helpful assistant.")

        # Explicit-only extract_session_key: never preempts WorkBuddy/CodeArts/msgstat; handles lowercase dict headers & metadata.session_id
        self.assertIsNone(wb_proxy.extract_session_key({}, t1_raw))
        self.assertIsNone(wb_proxy.extract_session_key({}, t2_raw))
        self.assertEqual(wb_proxy.extract_session_key({"x-session-id": "explicit-1"}, {}), "explicit-1")
        self.assertEqual(wb_proxy.extract_session_key({"X-Conversation-Id": "   ", "x-session-id": "explicit-2"}, {}), "explicit-2")
        self.assertEqual(wb_proxy.extract_session_key({"X-Session-Id": "   "}, {"session_id": False, "metadata": {"session_id": "meta-1"}}), "meta-1")
        self.assertIsNone(wb_proxy.extract_session_key({}, {"session_id": False, "metadata": "not-a-dict"}))
        # One-shot /v1/messages with Claude Code user_id still hits msgstat-* when WB_MSGSTAT_SHARDS > 0
        old_shards = wb_proxy.MSGSTAT_SHARDS
        try:
            wb_proxy.MSGSTAT_SHARDS = 3
            oneshot = wb_proxy.messages_to_chat({
                "model": "deepseek-v4.1-flash",
                "stream": False,
                "metadata": {"user_id": "user_deadbeef_account__session_" + sid},
                "system": "You are Claude Code, helpful assistant.",
                "messages": [{"role": "user", "content": "summarize title"}],
            })
            self.assertIsNone(wb_proxy.extract_session_key({}, oneshot))
            self.assertTrue((wb_proxy.msgstat_affinity_key("k1", oneshot) or "").startswith("msgstat-"))
        finally:
            wb_proxy.MSGSTAT_SHARDS = old_shards

        # Mistral-scoped _mistral_user_session_key: same neutral sess-<24hex> across legacy & JSON turns
        # (even after /compact or mid-conversation system reminder), isolated by subagent system/model/tenant,
        # skipped for non-stream one-shots, and rejects non-Claude usernames like prod_session_worker_01
        k_t1 = wb_proxy._mistral_user_session_key(b1, key_id="k1")
        k_t2 = wb_proxy._mistral_user_session_key(b2, key_id="k1")
        self.assertTrue((k_t1 or "").startswith("sess-") and len(k_t1) == 29)
        self.assertEqual(k_t1, k_t2)
        b2_mid_sys = dict(b2, messages=list(b2["messages"]) + [{"role": "system", "content": "mid-convo reminder"}])
        self.assertEqual(wb_proxy._mistral_user_session_key(b2_mid_sys, key_id="k1"), k_t1)
        # Mid-conversation system/developer reminders must stay IN-PLACE (not hoisted to out[0])
        # so the leading system prompt & prior turn prefix stay bit-for-bit identical for KV cache!
        req_before, _ = wb_mistral.prepare_mistral_payload(b2, "deepseek-v4-1-flash-1017", cfg_to)
        req_after, _ = wb_mistral.prepare_mistral_payload(
            dict(b2, messages=list(b2["messages"]) + [{"role": "developer", "content": "mid-convo reminder"}, {"role": "user", "content": "continue"}]),
            "deepseek-v4-1-flash-1017",
            cfg_to,
        )
        self.assertEqual(req_after["messages"][:len(req_before["messages"])], req_before["messages"])
        self.assertEqual(req_after["messages"][-2], {"role": "system", "content": "mid-convo reminder"})
        self.assertEqual(req_after["messages"][-1], {"role": "user", "content": "continue"})
        # Leading consecutive system/developer messages still merge cleanly into out[0]
        lead_merged, _ = wb_mistral.prepare_mistral_payload(
            {"messages": [{"role": "system", "content": "lead-A"}, {"role": "developer", "content": "lead-B"}, {"role": "user", "content": "hi"}]},
            "deepseek-v4-1-flash-1017",
            cfg_to,
        )
        self.assertEqual(lead_merged["messages"][0], {"role": "system", "content": "lead-A\n\nlead-B"})
        # P1-2 & P2-5: mid-conversation system between assistant(tool_calls) and tool MUST be deferred after tool group,
        # and adjacent mid-conversation systems merge cleanly with "\n\n"
        tool_mid_req, _ = wb_mistral.prepare_mistral_payload(
            {"messages": [
                {"role": "system", "content": "root-sys"},
                {"role": "user", "content": "run"},
                {"role": "assistant", "content": "", "tool_calls": [
                    {"id": "call_a", "type": "function", "function": {"name": "f1", "arguments": "{}"}},
                    {"id": "call_b", "type": "function", "function": {"name": "f2", "arguments": "{}"}},
                ]},
                {"role": "system", "content": "mid-1"},
                {"role": "tool", "tool_call_id": "call_a", "content": "res_a"},
                {"role": "developer", "content": "mid-2"},
                {"role": "tool", "tool_call_id": "call_b", "content": "res_b"},
                {"role": "system", "content": "mid-3"},
                {"role": "user", "content": "next"},
            ]},
            "deepseek-v4-1-flash-1017",
            cfg_to,
        )
        self.assertEqual([m["role"] for m in tool_mid_req["messages"]], ["system", "user", "assistant", "tool", "tool", "system", "user"])
        self.assertEqual(tool_mid_req["messages"][0]["content"], "root-sys")
        self.assertEqual(tool_mid_req["messages"][5]["content"], "mid-1\n\nmid-2\n\nmid-3")
        b_subagent = dict(b1, messages=[{"role": "system", "content": "Explore subagent prompt"}, {"role": "user", "content": "find files"}])
        self.assertNotEqual(wb_proxy._mistral_user_session_key(b_subagent, key_id="k1"), k_t1)
        self.assertNotEqual(wb_proxy._mistral_user_session_key(dict(b1, model="mistral-large-4"), key_id="k1"), k_t1)
        self.assertNotEqual(wb_proxy._mistral_user_session_key(b1, key_id="k2"), k_t1)
        self.assertIsNone(wb_proxy._mistral_user_session_key(dict(b1, stream=False), key_id="k1"))
        self.assertIsNone(wb_proxy._extract_user_session_id("prod_session_worker_01"))
        self.assertIsNone(wb_proxy._extract_user_session_id("evil\r\n_session_12345678"))
        self.assertIsNone(wb_proxy._extract_user_session_id("alice"))
        self.assertIsNone(wb_proxy._extract_user_session_id("u"))
        self.assertIsNone(wb_proxy._extract_user_session_id('{"session_id":"bad\\r\\nid"}'))

        # CorePool defense-in-depth: 500-token transient helper must not downgrade recent 100k warm session below 10k,
        # and concurrency overflow from a healthy sticky account must NOT hijack its primary binding
        cfg_def = wb_mistral.save_config(
            self.adir,
            {"enabled": True, "core_pool_size": 2, "core_max_sessions": 2, "max_concurrent": 1, "evict_small_tokens": 10000, "evict_idle_minutes": 10},
        )
        pool.affinity.bindings.clear()
        pool._scheduler._session_meta.clear()
        pool.apply_core_pool(config=cfg_def)
        p_main, _ = pool.acquire_candidate(cfg_def, session_key="warm-100k", estimated_tokens=100000, now=now)
        pool.note_session_usage("warm-100k", 100000, now=now, exact=True)
        # While p_main is in-flight at max_concurrent=1, a concurrent spillover for warm-100k picks another acct
        # WITHOUT hijacking warm-100k's primary binding away from p_main.uid (even after note_success)!
        p_spill, _ = pool.acquire_candidate(cfg_def, session_key="warm-100k", estimated_tokens=500, now=now + 1)
        self.assertNotEqual(p_spill.uid, p_main.uid)
        self.assertEqual(pool.affinity.peek("warm-100k", now=now + 1), p_main.uid)
        pool.note_success(p_spill, session_key="warm-100k", estimated_tokens=500)
        self.assertEqual(pool.affinity.peek("warm-100k", now=now + 2), p_main.uid)
        self.assertEqual(pool.affinity.primary_counts([p_spill.uid], now=now + 2).get(p_spill.uid, 0), 0)
        pool.release(p_spill)
        pool.release(p_main)
        # Transient 500-token exact report within idle window must preserve 100k protection against <10k eviction
        pool.note_session_usage("warm-100k", 500, now=now + 5, exact=True)
        self.assertEqual(pool._scheduler._session_meta["warm-100k"]["tokens"], 100000)

        # #1 Strict OpenAI SSE usage frame: single empty-delta choice instead of choices: []
        usage_payload = json.loads(wb_proxy.chat_usage_chunk(
            "deepseek-v4.1-flash",
            {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
            chunk_id="chatcmpl-test1",
        ))
        self.assertEqual(usage_payload["choices"], [{"index": 0, "delta": {}, "finish_reason": None}])
        self.assertEqual(usage_payload["usage"]["total_tokens"], 15)

        # #2 Structured block text extraction & deferred tool-result images (preserving tool-call order & valid ending role)
        self.assertEqual(
            wb_mistral._extract_structured_text([
                {"type": "output_text", "text": {"value": "line1"}},
                {"type": "summary_text", "text": "line2"},
                {"type": "text", "text": None},
                {"type": "tool_result", "content": [{"type": "text", "text": "nested"}, {"type": "image_url", "image_url": {"url": "https://img/x.png"}}]},
                {"type": "custom_json", "json": {"k": 1}},
            ]),
            'line1\nline2\nnested\n{"k": 1}',
        )
        # P1-1: image-only nested wrapper MUST NOT dump raw base64 JSON into text
        self.assertEqual(
            wb_mistral._extract_structured_text({
                "type": "tool_result",
                "content": [{"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "SECRET_B64"}}],
            }),
            "",
        )
        tool_img_req, _ = wb_mistral.prepare_mistral_payload(
            {"messages": [
                {"role": "user", "content": {"type": "tool_result", "content": [{"type": "output_text", "text": "check screen"}, {"type": "image_url", "image_url": {"url": "https://img/u.png"}}]}},
                {"role": "assistant", "content": [{"type": "output_text", "text": {"value": "running tools"}}], "tool_calls": [
                    {"id": "call_img_1", "type": "function", "function": {"name": "shot", "arguments": "{}"}},
                    {"id": "call_img_2", "type": "function", "function": {"name": "stat", "arguments": "{}"}},
                ]},
                {"role": "tool", "tool_call_id": "call_img_1", "content": {
                    "type": "tool_result",
                    "content": [{"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "AAAA_NO_LEAK"}}],
                }},
                {"role": "system", "content": "mid-after-tools"},
                {"role": "tool", "tool_call_id": "call_img_2", "content": {"type": "tool_result", "output": {"json": {"ok": True}}}},
            ]},
            "deepseek-v4-1-flash-1017",
            cfg_to,
        )
        # P1-2: deferred mid-system flushes BEFORE pending_tool_images so trailing role is user (never system)
        self.assertEqual([m["role"] for m in tool_img_req["messages"]], ["user", "assistant", "tool", "tool", "system", "user"])
        self.assertEqual(tool_img_req["messages"][0]["content"][0]["text"], "check screen")
        self.assertEqual(tool_img_req["messages"][0]["content"][1]["image_url"]["url"], "https://img/u.png")
        self.assertEqual(tool_img_req["messages"][1]["content"], "running tools")
        self.assertEqual(tool_img_req["messages"][2]["content"], "[image attached in following user message]")
        self.assertNotIn("AAAA_NO_LEAK", tool_img_req["messages"][2]["content"])
        self.assertEqual(tool_img_req["messages"][3]["content"], '{"ok": true}')
        self.assertEqual(tool_img_req["messages"][4]["content"], "mid-after-tools")
        self.assertEqual(tool_img_req["messages"][5]["content"][1]["image_url"]["url"], "data:image/png;base64,AAAA_NO_LEAK")
        # P1-2: deferred mid-system at EOF with NO tool images must emit user (never trailing system)
        eof_sys_req, _ = wb_mistral.prepare_mistral_payload(
            {"messages": [
                {"role": "user", "content": "go"},
                {"role": "assistant", "content": "", "tool_calls": [{"id": "c1", "type": "function", "function": {"name": "f", "arguments": "{}"}}]},
                {"role": "system", "content": "eof-reminder"},
                {"role": "tool", "tool_call_id": "c1", "content": "done"},
            ]},
            "deepseek-v4-1-flash-1017",
            cfg_to,
        )
        self.assertEqual([m["role"] for m in eof_sys_req["messages"]], ["user", "assistant", "tool", "user"])
        self.assertEqual(eof_sys_req["messages"][-1]["content"], "eof-reminder")
        # P2-1: tool(image) followed directly by user merges into one user message (no consecutive user -> user)
        merged_u_req, _ = wb_mistral.prepare_mistral_payload(
            {"messages": [
                {"role": "user", "content": "take shot"},
                {"role": "assistant", "content": "", "tool_calls": [{"id": "c2", "type": "function", "function": {"name": "shot", "arguments": "{}"}}]},
                {"role": "tool", "tool_call_id": "c2", "content": [{"type": "text", "text": "ok"}, {"type": "image_url", "image_url": {"url": "https://img/t.png"}}]},
                {"role": "user", "content": "describe it"},
            ]},
            "deepseek-v4-1-flash-1017",
            cfg_to,
        )
        self.assertEqual([m["role"] for m in merged_u_req["messages"]], ["user", "assistant", "tool", "user"])
        self.assertEqual(merged_u_req["messages"][-1]["content"][1]["image_url"]["url"], "https://img/t.png")
        self.assertEqual(merged_u_req["messages"][-1]["content"][2]["text"], "describe it")

        # #4 MistralStream SSE zero-parse fast path (preflight validates JSON; post-preflight fast-paths plain text & usage:null; spaced array/reasoning take slow path)
        fast_sse = (
            b'data: {broken_first_frame\n\n'
            b'data: {"id":"f1","object":"chat.completion.chunk","created":1,"model":"deepseek-v4-1-flash-1017","choices":[{"index":0,"delta":{"content":"first"},"finish_reason":null}]}\n\n'
            b'data: {"id":"f1","object":"chat.completion.chunk","created":1,"model":"deepseek-v4-1-flash-1017","choices":[{"index":0,"delta":{"content":"second"},"finish_reason":null}],"usage":null}\n\n'
            b'data: {"id":"f1","object":"chat.completion.chunk","created":1,"model":"deepseek-v4-1-flash-1017","choices":[{"index":0,"delta":{"content" : [{"type":"text","text":"arr"}]},"finish_reason":null}]}\n\n'
            b'data: [DONE]\n\n'
        )
        st_fast = wb_mistral.MistralStream(
            _FakeHTTPResponse(fast_sse), "deepseek-v4-1-flash-1017", a1, pool=None,
            requested_model="deepseek-v4-1-flash-1017", bucket="vibe",
        )
        orig_transform = st_fast._transform_event
        transform_hits = []
        st_fast._transform_event = lambda ev: (transform_hits.append(ev), orig_transform(ev))[1]
        st_fast.preflight()
        fast_out = list(st_fast)
        # Frame 1 (preflight) + Frame 3 (`"content" : [...]` array) hit _transform_event; Frame 2 (`usage:null` plain text) took zero-parse fast path!
        self.assertEqual(len(transform_hits), 2)
        self.assertEqual(len(fast_out), 4)
        self.assertIn(b'"content":"second"', fast_out[1])
        self.assertIn(b'"content": "arr"', fast_out[2])
        st_fast.close()

        # Model alias mismatch OR object usage MUST take _transform_event slow path
        alias_sse = (
            b'data: {"id":"f2","object":"chat.completion.chunk","created":1,"model":"deepseek-v4-1-flash-1017","choices":[{"index":0,"delta":{"content":"hi"},"finish_reason":null}]}\n\n'
            b'data: {"id":"f2","object":"chat.completion.chunk","created":1,"model":"deepseek-v4-1-flash-1017","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}\n\n'
            b'data: [DONE]\n\n'
        )
        st_slow = wb_mistral.MistralStream(
            _FakeHTTPResponse(alias_sse), "deepseek-v4-1-flash-1017", a1, pool=None,
            requested_model="deepseek-v4.1-flash", bucket="vibe",
        )
        slow_out = list(st_slow)
        self.assertIn(b'"model": "deepseek-v4.1-flash"', slow_out[0])
        self.assertEqual((st_slow._usage or {}).get("total_tokens"), 5)
        st_slow.close()

        # #5 Vibe silent-fallback drift detector (detect, dedup WARN, api grace, reset on budget failure, key/mode change cleanup)
        drift_acct = pool.accounts[0]
        with drift_acct._lock:
            drift_acct.studio_api_key = ""
            drift_acct.channel_mode = "vibe_then_api"
            drift_acct._drift_vibe_ok = 0
            drift_acct._drift_api_ok = 0
            drift_acct._drift_last_api_at = 0.0
            drift_acct.reset_drift_state_locked()
            # Establish baseline
            self.assertIsNone(wb_mistral._observe_vibe_drift_locked(cfg_def, drift_acct, {"used": 10.0}, {"used": 1.0}, now))
            # External Studio spend with 0 Vibe requests -> rolls baseline, NO alert
            self.assertIsNone(wb_mistral._observe_vibe_drift_locked(cfg_def, drift_acct, {"used": 10.0}, {"used": 1.5}, now + 10))
            self.assertIsNone(drift_acct._drift_alert)
            # 2 Vibe requests, 0 Studio requests, Studio rises +0.05 while Vibe flat -> ALERT!
            drift_acct._drift_vibe_ok += 2
            alert = wb_mistral._observe_vibe_drift_locked(cfg_def, drift_acct, {"used": 10.0}, {"used": 1.55}, now + 20)
            self.assertIsNotNone(alert)
            self.assertEqual(alert["vibe_reqs"], 2)
            self.assertAlmostEqual(alert["delta_api"], 0.05, places=4)
            # Repeated refresh with zero new traffic preserves detected_at and suppresses duplicate WARN (returns None)
            self.assertIsNone(wb_mistral._observe_vibe_drift_locked(cfg_def, drift_acct, {"used": 10.0}, {"used": 1.55}, now + 25))
            self.assertEqual(drift_acct._drift_alert["detected_at"], now + 20)
        ov_drift = wb_mistral.overview(cfg_def, force=True)
        self.assertTrue((ov_drift["summary"]["vibe_drift_alert"] or {}).get("detected"))
        self.assertEqual(ov_drift["summary"]["vibe_drift_alert"]["count"], 1)
        # P2-3: reset_drift=True clears alert even when budget endpoints failed (vibe_m=None, studio_m=None)
        with drift_acct._lock:
            wb_mistral._observe_vibe_drift_locked(cfg_def, drift_acct, None, None, now + 30, reset_drift=True)
            self.assertIsNone(drift_acct._drift_alert)
            self.assertIsNone(drift_acct._drift_baseline)
            # Re-establish baseline, simulate delayed Studio billing within 180s grace window -> NO false alert
            wb_mistral._observe_vibe_drift_locked(cfg_def, drift_acct, {"used": 10.0}, {"used": 1.55}, now + 31)
            drift_acct._drift_last_api_at = now + 32
            drift_acct._drift_vibe_ok += 1
            self.assertIsNone(wb_mistral._observe_vibe_drift_locked(cfg_def, drift_acct, {"used": 10.0}, {"used": 1.80}, now + 40))
            self.assertIsNone(drift_acct._drift_alert)
            # After grace expires, real drift triggers; switching channel_mode to api_only clears alert & baseline
            drift_acct._drift_vibe_ok += 1
            self.assertIsNotNone(wb_mistral._observe_vibe_drift_locked(cfg_def, drift_acct, {"used": 10.0}, {"used": 1.85}, now + 300))
        wb_mistral.set_channel_mode(cfg_def, drift_acct.uid, "api_only")
        self.assertIsNone(drift_acct._drift_alert)
        self.assertIsNone(wb_mistral.overview(cfg_def, force=True)["summary"]["vibe_drift_alert"])
        wb_mistral.set_channel_mode(cfg_def, drift_acct.uid, "vibe_then_api")


if __name__ == "__main__":
    unittest.main()

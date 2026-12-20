"""Unit tests for Stage 1+2 architecture modules (runtime, providers, resilience, sticky peek)."""

import os
import shutil
import sys
import tempfile
import threading
import time
import types
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import wb_accounts  # noqa: E402
import wb_core_pool  # noqa: E402
import wb_providers  # noqa: E402
import wb_resilience  # noqa: E402
import wb_runtime  # noqa: E402
import wb_settings  # noqa: E402


class _FakeAcct:
    def __init__(self, uid):
        self.uid = uid


class _FakeStream:
    def __init__(self):
        self.closed = False
        self._suppress_session_touch = False

    def close(self):
        self.closed = True


class TestArchModules(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.mkdtemp(prefix="wb_arch_test_")

    def tearDown(self):
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def test_runtime_prefers_main_singleton_without_import(self):
        self.assertEqual(wb_runtime.CHAT_PATH, "/v2/chat/completions")
        fake_main = types.SimpleNamespace(add_log_entry=lambda *a, **kw: None, LOG_BUFFER=[])
        with mock.patch.dict(sys.modules, {"__main__": fake_main}, clear=False):
            resolved = wb_runtime.resolve_proxy_module(fallback_import=False)
        self.assertIs(resolved, fake_main)

        bare_main = types.SimpleNamespace()
        cached_proxy = types.SimpleNamespace(add_log_entry=lambda *a, **kw: None, LOG_BUFFER=[])
        with mock.patch.dict(sys.modules, {"__main__": bare_main, "wb_proxy": cached_proxy}, clear=False):
            self.assertIs(wb_runtime.resolve_proxy_module(fallback_import=False), cached_proxy)
        with mock.patch.dict(sys.modules, {"__main__": bare_main, "wb_proxy": None}, clear=False):
            self.assertIsNone(
                wb_runtime.resolve_proxy_module(
                    required_attrs=("missing_attr",), fallback_import=False
                )
            )

    def test_providers_registry_isolation_and_settings_delegation(self):
        self.assertEqual(wb_providers.list_provider_realms(), ["codearts", "lingxi", "mistral"])
        with self.assertRaises(KeyError):
            wb_providers.get_provider_module("unknown")

        cfg = wb_settings.set_codearts_config(self.tmpdir, {"enabled": True})
        self.assertTrue(cfg.get("enabled"))
        self.assertTrue(wb_providers.provider_configured("codearts", self.tmpdir))
        self.assertTrue(wb_settings.codearts_configured(self.tmpdir))

        # Single-provider error must not crash configured_provider_realms.
        def _flaky_configured(realm, adir):
            if realm == "lingxi":
                raise RuntimeError("corrupt lingxi config")
            return realm == "codearts"

        with mock.patch.object(wb_providers, "provider_configured", side_effect=_flaky_configured):
            self.assertEqual(wb_providers.configured_provider_realms(self.tmpdir), ["codearts"])

    def test_resilience_scalars_and_classifiers(self):
        self.assertEqual(wb_resilience.clamped_float(True, 5.0, 1.0, 10.0), 5.0)
        self.assertEqual(wb_resilience.clamped_float(float("nan"), 5.0, 1.0, 10.0), 5.0)
        self.assertEqual(wb_resilience.clamped_float(10**400, 5.0, 1.0, 10.0), 5.0)
        self.assertEqual(wb_resilience.clamped_float(99.0, 5.0, 1.0, 10.0), 10.0)
        self.assertEqual(wb_resilience.clamped_float(-2.0, 5.0, 1.0, 10.0), 1.0)

        self.assertTrue(wb_resilience.is_hard_invalid_api_key_message("Invalid API key provided"))
        self.assertFalse(wb_resilience.is_hard_invalid_api_key_message("401 unauthorized"))

        reused_err = types.SimpleNamespace(_wb_pool_reused=True, code="empty_stream")
        fresh_err = types.SimpleNamespace(_wb_pool_reused=False, code="empty_stream")
        self.assertTrue(wb_resilience.is_poison_pill_reused_error(reused_err))
        self.assertFalse(wb_resilience.is_poison_pill_reused_error(fresh_err))

    def test_resilience_hedged_race_backup_wins_commits_and_releases_loser(self):
        released = []
        committed = []
        failures = []
        leg1_done = threading.Event()
        gate1 = threading.Event()
        win_stream = _FakeStream()

        def execute_leg(leg, is_aborted, register_raw, claim_win):
            if leg["num"] == 1:
                try:
                    gate1.wait(timeout=1.0)
                    return ("error", RuntimeError("slow"), None, None)
                finally:
                    leg1_done.set()
            if claim_win(win_stream):
                return ("won", None, None, win_stream)
            return ("error", RuntimeError("lost"), None, None)

        winner, consumed, reason = wb_resilience.run_hedged_race(
            leg1_acct=_FakeAcct("acct-1"),
            leg1_bucket="b1",
            started1=time.monotonic(),
            timeout1=5.0,
            deadline1=time.monotonic() + 5.0,
            overall_deadline=time.monotonic() + 5.0,
            hedge_delay=0.05,
            min_retry_window=0.2,
            execute_leg=execute_leg,
            release_account=lambda a: released.append(a.uid),
            acquire_backup=lambda _a1: (_FakeAcct("acct-2"), "b2"),
            can_hedge_backup=lambda _a1, _a2, _b2: True,
            on_backup_committed=lambda a2, b2: committed.append((a2.uid, b2)),
            on_leg_failure=lambda lg, **_kw: failures.append(lg["acct"].uid),
            on_winner=lambda winner_leg, _legs: winner_leg["stream"],
            wrap_unexpected_exc=lambda exc: exc,
            label="test",
            model="m1",
            thread_prefix="test-hedge",
        )
        gate1.set()
        self.assertTrue(leg1_done.wait(timeout=1.0))
        deadline_wait = time.monotonic() + 0.5
        while "acct-1" not in released and time.monotonic() < deadline_wait:
            time.sleep(0.01)
        self.assertIs(winner, win_stream)
        self.assertEqual(consumed, 2)
        self.assertEqual(reason, "won")
        self.assertEqual(committed, [("acct-2", "b2")])
        self.assertIn("acct-1", released)
        self.assertNotIn("acct-2", released)

    def test_resilience_backup_skipped_when_leg1_done_and_bad_leg_blocks_late_win(self):
        # 1. If leg1 completes during acquire_backup, can_hedge_backup & on_backup_committed never fire.
        released = []
        predicate_calls = []
        committed = []
        leg1_finished = threading.Event()

        def exec_fast_fail(leg, *_a):
            time.sleep(0.08)
            leg1_finished.set()
            return ("error", RuntimeError("done"), None, None)

        def slow_acquire(_a1):
            leg1_finished.wait(timeout=1.0)
            return (_FakeAcct("acct-2"), "b2")

        winner, consumed, reason = wb_resilience.run_hedged_race(
            leg1_acct=_FakeAcct("acct-1"),
            leg1_bucket="b1",
            started1=time.monotonic(),
            timeout1=5.0,
            deadline1=time.monotonic() + 5.0,
            overall_deadline=time.monotonic() + 5.0,
            hedge_delay=0.02,
            min_retry_window=0.2,
            execute_leg=exec_fast_fail,
            release_account=lambda a: released.append(a.uid),
            acquire_backup=slow_acquire,
            can_hedge_backup=lambda *_a: (predicate_calls.append(1) or True),
            on_backup_committed=lambda a2, b2: committed.append((a2.uid, b2)),
            on_leg_failure=lambda *_a, **_kw: None,
            on_winner=lambda winner_leg, _legs: winner_leg,
            wrap_unexpected_exc=lambda exc: exc,
        )
        self.assertIsNone(winner)
        self.assertEqual(consumed, 1)
        self.assertEqual(reason, "all_failed")
        self.assertEqual(predicate_calls, [])
        self.assertEqual(committed, [])
        self.assertIn("acct-2", released)

        # 2. On bad_request early exit, late leg2 claim_win is rejected and its stream closed.
        late_stream = _FakeStream()
        leg2_done = threading.Event()
        bad_err = RuntimeError("bad 400")

        def exec_bad_race(leg, is_aborted, _reg, claim_win):
            if leg["num"] == 1:
                time.sleep(0.08)
                return ("bad_request", bad_err, None, None)
            try:
                time.sleep(0.15)
                won = claim_win(late_stream)
                assert not won, "late leg2 must not win after bad_request abort"
                return ("aborted", None, None, late_stream)
            finally:
                leg2_done.set()

        with self.assertRaises(RuntimeError) as ctx:
            wb_resilience.run_hedged_race(
                leg1_acct=_FakeAcct("acct-1"),
                leg1_bucket="b1",
                started1=time.monotonic(),
                timeout1=5.0,
                deadline1=time.monotonic() + 5.0,
                overall_deadline=time.monotonic() + 5.0,
                hedge_delay=0.02,
                min_retry_window=0.2,
                execute_leg=exec_bad_race,
                release_account=lambda _a: None,
                acquire_backup=lambda _a1: (_FakeAcct("acct-2"), "b2"),
                can_hedge_backup=lambda *_a: True,
                on_leg_failure=lambda *_a, **_kw: None,
                on_winner=lambda winner_leg, _legs: winner_leg,
                wrap_unexpected_exc=lambda exc: exc,
            )
        self.assertIs(ctx.exception, bad_err)
        self.assertTrue(leg2_done.wait(timeout=1.0))
        deadline_wait = time.monotonic() + 0.5
        while not late_stream.closed and time.monotonic() < deadline_wait:
            time.sleep(0.01)
        self.assertTrue(late_stream.closed)

    def test_resilience_timeout_and_start_failure_semantics(self):
        # 1. Timeout returns stop_reason='timeout' without recording fake failure on pending leg.
        failures = []
        leg_done = threading.Event()

        def exec_hang(_leg, _aborted, _reg, _claim):
            try:
                time.sleep(0.8)
                return ("error", RuntimeError("late"), None, None)
            finally:
                leg_done.set()

        now_m = time.monotonic()
        winner, consumed, reason = wb_resilience.run_hedged_race(
            leg1_acct=_FakeAcct("acct-1"),
            leg1_bucket="b1",
            started1=now_m,
            timeout1=1.0,
            deadline1=now_m + 0.05,
            overall_deadline=now_m - 0.45,
            hedge_delay=0.05,
            min_retry_window=0.2,
            execute_leg=exec_hang,
            release_account=lambda _a: None,
            acquire_backup=lambda _a1: None,
            can_hedge_backup=lambda *_a: False,
            on_leg_failure=lambda lg, **_kw: failures.append(lg["acct"].uid),
            on_winner=lambda winner_leg, _legs: winner_leg,
            wrap_unexpected_exc=lambda exc: exc,
        )
        self.assertIsNone(winner)
        self.assertEqual(consumed, 1)
        self.assertEqual(reason, "timeout")
        self.assertEqual(failures, [])
        self.assertTrue(leg_done.wait(timeout=1.5))

        # 2. t1.start() failure releases slot and reports start_failed.
        released = []
        start_failures = []
        with mock.patch.object(threading.Thread, "start", side_effect=RuntimeError("no threads")):
            winner, consumed, reason = wb_resilience.run_hedged_race(
                leg1_acct=_FakeAcct("acct-1"),
                leg1_bucket="b1",
                started1=time.monotonic(),
                timeout1=5.0,
                deadline1=time.monotonic() + 5.0,
                overall_deadline=time.monotonic() + 5.0,
                hedge_delay=0.05,
                min_retry_window=0.2,
                execute_leg=lambda *_a: ("error", None, None, None),
                release_account=lambda a: released.append(a.uid),
                acquire_backup=lambda _a1: None,
                can_hedge_backup=lambda *_a: False,
                on_leg_failure=lambda lg, **_kw: start_failures.append(str(lg["exc"])),
                on_winner=lambda winner_leg, _legs: winner_leg,
                wrap_unexpected_exc=lambda exc: exc,
            )
        self.assertIsNone(winner)
        self.assertEqual(consumed, 1)
        self.assertEqual(reason, "start_failed")
        self.assertEqual(released, ["acct-1"])
        self.assertIn("无法启动对冲请求线程", start_failures[0])

    def test_peek_sticky_account_skips_ephemeral_draining_without_touch(self):
        aff = wb_accounts.SessionAffinity(ttl=60)
        now = time.time()
        aff.bindings["msgstat-1"] = [("u-drain", now + 10.0)]
        aff.bindings["sess-1"] = [("u-drain", now + 10.0)]
        eligible = {"u-drain": _FakeAcct("u-drain")}

        res_eph = wb_core_pool.peek_sticky_account(
            aff, eligible, {"u-drain"}, "msgstat-1",
            is_ephemeral_fn=wb_accounts.is_ephemeral_affinity_key,
            now=now,
        )
        self.assertIsNone(res_eph)
        self.assertAlmostEqual(aff.bindings["msgstat-1"][0][1], now + 10.0, places=3)

        res_sess = wb_core_pool.peek_sticky_account(
            aff, eligible, {"u-drain"}, "sess-1",
            is_ephemeral_fn=wb_accounts.is_ephemeral_affinity_key,
            now=now,
        )
        self.assertIs(res_sess, eligible["u-drain"])
        self.assertAlmostEqual(aff.bindings["sess-1"][0][1], now + 10.0, places=3)


if __name__ == "__main__":
    unittest.main()

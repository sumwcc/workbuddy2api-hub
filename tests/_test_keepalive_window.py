"""Keepalive lead time must exceed the sweep interval, else renewals arrive late.

The 22:00 sweep runs once a day. With the old fixed 7200-second lead a token was
only renewed early when it expired between 22:00 and midnight; every other
expiry time was noticed one sweep *after* it had already lapsed, leaving the
account between 0 and 24 hours in an expired state.
"""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import wb_scheduler


DAY = 86400
# A day boundary at a non-zero epoch: 0 means "expiry unknown" to the predicate,
# so a sample at 00:00 must not be built out of zeros.
DAY_START = 1699920000
SWEEP_OFFSET = 22 * 3600         # keepalive_hours defaults to [22]
# One expiry time per hour of the day, 00:00 .. 23:00.
ALL_HOURS = [DAY_START + h * 3600 for h in range(24)]


def renewed_before_expiry(expiry, lead):
    """True when the last sweep before `expiry` renews it while still valid."""
    sweep = (expiry // DAY) * DAY + SWEEP_OFFSET
    if sweep >= expiry:
        sweep -= DAY
    if expiry - sweep <= 0:
        return False
    return wb_scheduler.keepalive_due(expiry, now=sweep, lead=lead)


class KeepaliveWindowTests(unittest.TestCase):
    def test_old_two_hour_lead_misses_most_expiry_times(self):
        """Regression anchor: 7200s only covers expiries right after the sweep."""
        early = [h % DAY for h in ALL_HOURS if renewed_before_expiry(h, 7200)]
        # Only an expiry at 23:00 is left with less than two hours at 22:00.
        # An expiry at 21:00 still had 23 hours at the previous sweep, so it is
        # discovered one sweep later -- already lapsed.
        self.assertEqual(early, [23 * 3600])
        self.assertEqual(len(early), 1)          # 1 of 24 expiry hours

    def test_default_lead_renews_every_expiry_before_it_lapses(self):
        """48h > the 24h sweep interval, so every expiry is caught early."""
        lead = wb_scheduler.keepalive_lead_seconds()
        missed = [h for h in ALL_HOURS if not renewed_before_expiry(h, lead)]
        self.assertEqual(missed, [])

    def test_lead_just_above_the_sweep_interval_is_enough(self):
        """24h + 1s is the mathematical minimum; 48h leaves a retry window."""
        lead = DAY + 1
        missed = [h for h in ALL_HOURS if not renewed_before_expiry(h, lead)]
        self.assertEqual(missed, [])

    def test_lead_shorter_than_the_interval_can_miss(self):
        """Guard the property itself: 23h is below the interval and does miss."""
        missed = [h for h in ALL_HOURS if not renewed_before_expiry(h, 23 * 3600)]
        self.assertTrue(missed, "a lead below the sweep interval must be able to miss")

    def test_unknown_expiry_is_renewed(self):
        """`if exp and ...` skipped these forever; opaqueness is not an excuse."""
        for value in (0, 0.0, None, "", "not-a-number", -5):
            self.assertTrue(
                wb_scheduler.keepalive_due(value, now=1700000000, lead=7200),
                "expiry %r must be treated as due" % (value,),
            )

    def test_fresh_token_is_left_alone(self):
        now = 1700000000
        self.assertFalse(wb_scheduler.keepalive_due(now + 6 * DAY, now=now, lead=48 * 3600))
        self.assertTrue(wb_scheduler.keepalive_due(now + 3600, now=now, lead=48 * 3600))

    def test_lead_defaults_to_168_hours(self):
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("WB_KEEPALIVE_LEAD_HOURS", None)
            self.assertEqual(wb_scheduler.keepalive_lead_seconds(), 168 * 3600)

    def test_lead_reads_the_environment_variable(self):
        with mock.patch.dict(os.environ, {"WB_KEEPALIVE_LEAD_HOURS": "6"}):
            self.assertEqual(wb_scheduler.keepalive_lead_seconds(), 6 * 3600)
        with mock.patch.dict(os.environ, {"WB_KEEPALIVE_LEAD_HOURS": " 2.5 "}):
            self.assertEqual(wb_scheduler.keepalive_lead_seconds(), 9000)

    def test_invalid_lead_falls_back_to_the_default(self):
        for raw in ("", "   ", "abc", "0", "-3", "10000", "nan"):
            with mock.patch.dict(os.environ, {"WB_KEEPALIVE_LEAD_HOURS": raw}):
                self.assertEqual(
                    wb_scheduler.keepalive_lead_seconds(), 168 * 3600,
                    "WB_KEEPALIVE_LEAD_HOURS=%r must fall back" % (raw,),
                )

    def test_hourly_window_periodic_keepalive_and_token_sanitize(self):
        import time
        import tempfile
        import wb_accounts

        dirty = "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiIxIn0.sig\n\n不要复制 MachineGuid: abc"
        self.assertEqual(
            wb_accounts.sanitize_refresh_token(dirty),
            "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiIxIn0.sig",
        )
        self.assertEqual(
            wb_accounts.sanitize_refresh_token("tok123 不要复制"),
            "tok123",
        )

        class _Acc:
            def __init__(self, uid, exp):
                self.uid = uid
                self.realm = "cn"
                self.account_banned = False
                self.is_api_key = False
                self.expires_at = exp
                self.last_error = ""
                self.refreshed = 0

            def refresh(self):
                self.refreshed += 1
                self.expires_at = time.time() + 28 * DAY
                return True

        class _Pool:
            def __init__(self, directory, accounts):
                self.dir = directory
                self.accounts = accounts

        with tempfile.TemporaryDirectory(prefix="keepalive-") as d:
            now = time.time()
            due_acc = _Acc("due-11111111", now + 3 * DAY)
            fresh_acc = _Acc("ok-22222222", now + 20 * DAY)
            sched = wb_scheduler.Scheduler(_Pool(d, [due_acc, fresh_acc]))
            sched._hourly_jitter_range = (0, 0)

            t_22_15 = time.struct_time((2026, 11, 15, 22, 15, 0, 0, 0, -1))
            self.assertEqual(sched._due_hourly_slot(t_22_15), 22)
            self.assertIsNone(sched._due_hourly_slot(t_22_15))

            with mock.patch.object(wb_scheduler.time, "sleep", lambda *_: None):
                cnt = sched._run_wb_keepalive()
            self.assertEqual(cnt, 1)
            self.assertEqual(due_acc.refreshed, 1)
            self.assertEqual(fresh_acc.refreshed, 0)

    def test_hourly_slot_applies_random_minute_jitter(self):
        import time
        import tempfile

        class _Pool:
            def __init__(self, directory):
                self.dir = directory
                self.accounts = []

        with tempfile.TemporaryDirectory(prefix="keepalive-jitter-") as d:
            sched = wb_scheduler.Scheduler(_Pool(d))
            sched._hourly_jitter_range = (10, 40)
            sched._hourly_offsets.clear()
            off_m, off_s = sched._get_hourly_offset("2026-11-16", 9)
            self.assertGreaterEqual(off_m, 10)
            self.assertLessEqual(off_m, 40)
            self.assertGreaterEqual(off_s, 0)
            self.assertLessEqual(off_s, 59)
            # 同一天同一个小时保持稳定，且未到随机分秒时不触发
            self.assertEqual(sched._get_hourly_offset("2026-11-16", 9), (off_m, off_s))
            t_zero = time.struct_time((2026, 11, 16, 9, 0, 15, 0, 0, -1))
            self.assertIsNone(sched._due_hourly_slot(t_zero))
            t_due = time.struct_time((2026, 11, 16, 9, off_m, off_s, 0, 0, -1))
            self.assertEqual(sched._due_hourly_slot(t_due), 9)
            self.assertIsNone(sched._due_hourly_slot(t_due))

    def test_keepalive_batches_proactive_and_prioritizes_urgent(self):
        import time
        import tempfile

        class _Acc:
            def __init__(self, uid, exp):
                self.uid = uid
                self.realm = "cn"
                self.account_banned = False
                self.is_api_key = False
                self.expires_at = exp
                self.last_error = ""
                self.refreshed = 0

            def refresh(self):
                self.refreshed += 1
                self.expires_at = time.time() + 28 * DAY
                return True

        class _Pool:
            def __init__(self, directory, accounts):
                self.dir = directory
                self.accounts = accounts

        with tempfile.TemporaryDirectory(prefix="keepalive-batch-") as d:
            now = time.time()
            # 3 个 <=24h 紧急号 + 15 个 24h~168h 充裕号，按默认上限 10 每轮只刷 3+10=13 个
            urgents = [_Acc(f"urg-{i:04d}", now + 6 * 3600) for i in range(3)]
            proactives = [_Acc(f"pro-{i:04d}", now + 72 * 3600) for i in range(15)]
            sched = wb_scheduler.Scheduler(_Pool(d, urgents + proactives))
            with mock.patch.object(wb_scheduler, "KEEPALIVE_BATCH_LIMIT", 10), \
                    mock.patch.object(wb_scheduler, "KEEPALIVE_URGENT_HOURS", 24.0), \
                    mock.patch.object(wb_scheduler.time, "sleep", lambda *_: None):
                cnt = sched._run_wb_keepalive()
            self.assertEqual(cnt, 13)
            self.assertTrue(all(a.refreshed == 1 for a in urgents))
            self.assertEqual(sum(a.refreshed for a in proactives), 10)

    def test_cross_hour_grace_and_calc_next_fire_non_eviction(self):
        import time
        import tempfile

        class _Pool:
            def __init__(self, directory):
                self.dir = directory
                self.accounts = []

        with tempfile.TemporaryDirectory(prefix="keepalive-grace-") as d:
            sched = wb_scheduler.Scheduler(_Pool(d))
            sched._hourly_jitter_range = (50, 55)
            today_str = time.strftime("%Y-%m-%d")
            sched._hourly_offsets[(today_str, 9)] = (55, 10)
            # 即使前序任务把 09:55 拖过整点来到 10:02，宽限窗内仍命中 9
            t_cross = time.struct_time((
                time.localtime().tm_year, time.localtime().tm_mon,
                time.localtime().tm_mday, 10, 2, 0, 0, 0, -1))
            with mock.patch.object(wb_scheduler, "HOURLY_GRACE_SECONDS", 3600):
                sched._calc_next_fire(t_cross)
                self.assertIn("09:55:10", sched.next_run_time)
                self.assertEqual(sched._due_hourly_slot(t_cross), 9)
                # 当日结束后 _calc_next_fire 预计算明天，不得驱逐今天的 offset
                t_late = time.struct_time((
                    t_cross.tm_year, t_cross.tm_mon, t_cross.tm_mday,
                    23, 50, 0, 0, 0, -1))
                sched._calc_next_fire(t_late)
                self.assertIn((today_str, 9), sched._hourly_offsets)
            # all_hours 为空时安全回落“待调度”而不抛 IndexError
            sched.all_hours = []
            sched._calc_next_fire(t_cross)
            self.assertEqual(sched.next_run_time, "待调度")

    def test_bare_new_scheduler_and_stop_wakeup(self):
        import threading
        import time

        # 兼容 Scheduler.__new__ 不走 __init__ 的单测调用形式
        bare = wb_scheduler.Scheduler.__new__(wb_scheduler.Scheduler)
        bare.pool = None
        bare.checkin_hours = []
        bare.travel_hours = []
        bare.keepalive_hours = []
        bare.cat_hours = []
        bare.all_hours = []
        bare.daily_chat_times = []
        bare.logs = []
        bare._log_lock = threading.Lock()
        self.assertFalse(bare._is_stopped())
        self.assertFalse(bare._wait_interruptible(0))
        bare._run_cycle(force=True, target_hour=21)

        # 真实实例 stop() 应立即唤醒阻塞中的 _wait_interruptible
        class _Pool:
            dir = ""
            accounts = []
        sched = wb_scheduler.Scheduler(_Pool())
        sched.stop()
        t0 = time.monotonic()
        stopped = sched._wait_interruptible(5.0)
        self.assertTrue(stopped)
        self.assertLess(time.monotonic() - t0, 1.0)

    def test_compute_cycle_pacing_five_hour_span_and_midnight_guard(self):
        import datetime

        class _Acc:
            def __init__(self, uid):
                self.uid = uid
                self.realm = "cn"
                self.account_banned = False
                self.is_api_key = False
                self.expires_at = 9999999999

            def task_active(self):
                return True

            def is_enterprise(self):
                return False

            def can_checkin(self):
                return True

            def can_report_activity(self):
                return True

        class _Pool:
            dir = ""
            accounts = []

        sched = wb_scheduler.Scheduler(_Pool())
        accs = [_Acc(f"u-{i}") for i in range(113)]
        t_0915 = datetime.datetime(2026, 11, 16, 9, 15, 0).timestamp()
        lo, hi, dl, past = sched._compute_cycle_pacing(
            accs, True, True, False, False, set(), False, 9, False, False, now_ts=t_0915)
        self.assertFalse(past)
        self.assertGreater(lo, 60.0)
        self.assertLessEqual(hi, wb_scheduler.SCHEDULER_DRIP_GAP_MAX)
        self.assertAlmostEqual(dl - t_0915, 18000.0, delta=1.0)

        # 21:20 晚轮受 23:45 午夜守卫约束（~8700s < 5h），绝不跨过零点
        t_2120 = datetime.datetime(2026, 11, 16, 21, 20, 0).timestamp()
        lo2, hi2, dl2, past2 = sched._compute_cycle_pacing(
            accs, True, True, False, False, set(), False, 21, False, False, now_ts=t_2120)
        t_2345 = datetime.datetime(2026, 11, 16, 23, 45, 0).timestamp()
        self.assertFalse(past2)
        self.assertAlmostEqual(dl2, t_2345, delta=1.0)
        self.assertGreater(hi2, lo2)

        # 已越过 23:45 守卫线时标记 past_cutoff=True；同理 01 点夜猫轮 07:30 截断
        t_2350 = datetime.datetime(2026, 11, 16, 23, 50, 0).timestamp()
        _, _, dl_late, past_late = sched._compute_cycle_pacing(
            accs, True, True, False, True, {"u-0"}, False, 21, False, False, now_ts=t_2350)
        self.assertTrue(past_late)
        self.assertIsNone(dl_late)
        t_0710 = datetime.datetime(2026, 11, 16, 7, 10, 0).timestamp()
        _, _, dl_cat, past_cat = sched._compute_cycle_pacing(
            accs, False, False, True, False, set(), True, 1, False, False, now_ts=t_0710)
        self.assertFalse(past_cat)
        self.assertAlmostEqual(dl_cat - t_0710, 1200.0, delta=1.0)

        # force=True 手动触发走快速错峰且无 5 小时截止
        flo, fhi, fdl, fp = sched._compute_cycle_pacing(
            accs, True, True, False, False, set(), False, 9, True, False, now_ts=t_0915)
        self.assertIsNone(fdl)
        self.assertFalse(fp)
        self.assertLessEqual(fhi, 10.0)

    def test_keepalive_and_daily_chat_not_blocked_and_bg_exception_logged(self):
        import time

        class _Acc:
            def __init__(self, uid, exp, realm="cn"):
                self.uid = uid
                self.realm = realm
                self.account_banned = False
                self.is_api_key = False
                self.expires_at = exp
                self.last_error = ""
                self.refreshed = 0
                self.chatted = 0

            def task_active(self):
                return True

            def refresh(self):
                self.refreshed += 1
                self.expires_at = time.time() + 28 * DAY
                return True

            def can_daily_chat(self):
                return self.realm == "intl"

            def daily_chat(self, trigger="scheduler"):
                self.chatted += 1
                return {"ok": True, "msg": "ok"}

        class _Pool:
            dir = ""
            accounts = [
                _Acc("ka-11111111", time.time() + 3600, realm="cn"),
                _Acc("intl-222222", time.time() + 28 * DAY, realm="intl"),
            ]

        sched = wb_scheduler.Scheduler(_Pool())
        self.assertTrue(sched._run_lock.acquire(blocking=False))
        try:
            with mock.patch.object(wb_scheduler.time, "sleep", lambda *_: None):
                cnt = sched._run_wb_keepalive()
                # daily_chat_only=True 独立使用 _daily_chat_lock，不与 _run_lock 冲突
                sched._execute_cycle("chat-only", daily_chat_only=True)
            self.assertEqual(cnt, 1)
            self.assertEqual(sched.pool.accounts[0].refreshed, 1)
            self.assertEqual(sched.pool.accounts[1].chatted, 1)
            # 后台线程异常应落入调度日志而非静默吞没
            t = sched._spawn_background("boom-test", lambda: 1 / 0)
            t.join(timeout=2.0)
            self.assertTrue(any("boom-test" in line for line in sched.logs))
        finally:
            sched._run_lock.release()


if __name__ == "__main__":
    unittest.main()

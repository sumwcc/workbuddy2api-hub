"""wb_scheduler.py —— 后台定时调度器 (Scheduler)

负责常驻后台自动执行：
1. Token 保活 (Keepalive)：定期检查 Token 剩余寿命，低于提前量自动调用 Refresh Token
   （提前量默认 48 小时，可用 WB_KEEPALIVE_LEAD_HOURS 调整）。
2. 每日签到 (Daily Checkin)：每日定时为所有国内版账号自动签到领积分。
3. 对话活跃上报 (Activity Report)：每日定时为国内版账号上报轻量会话事件，点亮连登与热力墙。
4. 猫猫旅行与日常结算 (Cat Travel & Welfare)：自动派出猫猫旅行或领取归来奖励。
5. 状态持久化与看板展示：暴露状态、执行记录、支持手动立即触发与开关切换。
"""
import contextlib
import datetime
import math
import os
import threading
import time
import random
import wb_tasks
import wb_quota_scan
import wb_settings
import wb_time
from wb_tasks import do_cat_travel

#: 网页活跃时段到期后还能补多久（分钟）。两个时段相隔 12 小时，所以 12 小时既覆盖
#: 「巡检被占住 / 进程重启 / 漏了一次 tick」，又不会把昨天没跑的时段补到今天。
DAILY_CHAT_SLOT_GRACE_MINUTES = 720
#: 批次截止的余量（秒）：每个账号有自己的预算，批次再给一份等待/收尾的余量。
DAILY_CHAT_BATCH_SLACK = 60
#: 被放弃的工作线程最多留这么多条。它们通常几十秒内自己结束（每一轮的网络调用
#: 都有 20~30 秒超时），留上限是为了「上游一直滴数据 / DNS 卡住」这种病态情况：
#: 到了上限就不再开新的工作线程，宁可这一轮跳过账号，也不让线程无限堆。
DAILY_CHAT_ABANDONED_MAX = 8
#: 国内版签到 / 猫猫旅行的随机时段最多晚多久还能补跑（分钟）。
CN_REWARDS_GRACE_MINUTES = 180


def _slot_offset_minutes(value):
    """把 "HH:MM" 折成当天第几分钟；非法值返回 None。"""
    try:
        hour, minute = [int(part) for part in str(value or "").split(":")]
    except (TypeError, ValueError):
        return None
    if not (0 <= hour <= 23 and 0 <= minute <= 59):
        return None
    return hour * 60 + minute


def _proxy_module():
    """返回**正在运行的那一份** wb_proxy。

    网关以 `python[w] wb_proxy.py` 启动时，主模块名为 `__main__`；模块里裸写
    `import wb_proxy` 会再加载一份副本，副本的 LOG_STORE 是 None、区域暂停状态
    也是另一份。调度器写的每条日志都会掉进黑洞，巡检看到的 `hold` 恒为 0。
    """
    import sys
    main = sys.modules.get("__main__")
    if main is not None and hasattr(main, "add_log_entry") and hasattr(main, "LOG_BUFFER"):
        return main
    cached = sys.modules.get("wb_proxy")
    if cached is not None:
        return cached
    import wb_proxy as module
    return module
# Token 保活的提前量：距离到期多久就该续（默认 168 小时 = 7 天）。
#
# WorkBuddy Token 生命周期通常为 28 天；若提前量过短（如 48 小时），号池里大量
# 剩余 3~7 天的账号不会主动续期，容易在偶发刷新失败时扎堆临期。提前 7 天续期
# 并配合分级错峰保活，可将健康账号稳定维持在 21~28 天寿命区间。
KEEPALIVE_LEAD_DEFAULT_HOURS = 168.0
KEEPALIVE_LEAD_MIN_HOURS = 1.0
KEEPALIVE_LEAD_MAX_HOURS = 24.0 * 30
# WorkBuddy 周期保活兜底扫描基准间隔（秒，保留常量兼容旧引用；实际运行带随机抖动）。
WB_KEEPALIVE_INTERVAL_SECONDS = 3600

_SYS_RNG = random.SystemRandom()
_REAL_TIME_SLEEP = time.sleep


def _env_float(name, default, lo=0.0, hi=None):
    raw = os.environ.get(name)
    if raw is None or not str(raw).strip():
        return default
    try:
        val = float(str(raw).strip())
    except (TypeError, ValueError):
        return default
    if not math.isfinite(val):
        return default
    val = max(lo, val)
    if hi is not None:
        val = min(hi, val)
    return val


def _env_int(name, default, lo=0, hi=None):
    raw = os.environ.get(name)
    if raw is None or not str(raw).strip():
        return default
    try:
        val = int(str(raw).strip())
    except (TypeError, ValueError):
        return default
    val = max(lo, val)
    if hi is not None:
        val = min(hi, val)
    return val


# 整点排程小时内的随机起跑分偏移（默认 3~35 分，0 退回整点立即触发）与跨小时宽限窗口（秒）
SCHEDULE_JITTER_MIN = _env_int("WB_SCHEDULE_JITTER_MIN", 3, lo=0, hi=55)
SCHEDULE_JITTER_MAX = _env_int("WB_SCHEDULE_JITTER_MAX", 35, lo=0, hi=55)
HOURLY_GRACE_SECONDS = _env_int("WB_SCHEDULE_HOURLY_GRACE", 3600, lo=60, hi=14400)
# 账号间随机错峰与慢速滴灌配置（自动整点轮次默认在 5 小时内均匀打散，不跨午夜）
SCHEDULER_ACCOUNT_GAP_MIN = _env_float("WB_SCHEDULER_ACCOUNT_GAP_MIN", 4.0, lo=0.0, hi=120.0)
SCHEDULER_ACCOUNT_GAP_MAX = _env_float("WB_SCHEDULER_ACCOUNT_GAP_MAX", 10.0, lo=0.0, hi=120.0)
SCHEDULER_TARGET_SPAN_SECONDS = _env_float("WB_SCHEDULER_TARGET_SPAN_SECONDS", 18000.0, lo=0.0, hi=43200.0)
SCHEDULER_MIDNIGHT_GUARD_SECONDS = _env_float("WB_SCHEDULER_MIDNIGHT_GUARD_SECONDS", 900.0, lo=60.0, hi=7200.0)
# cap 取 max(gap_hi, DRIP_GAP_MAX) 保证动态区间始终满足 dyn_lo <= dyn_hi
SCHEDULER_DRIP_GAP_MAX = _env_float("WB_SCHEDULER_DRIP_GAP_MAX", 240.0, lo=5.0, hi=1800.0)
# 周期保活随机间隔（秒）与分级限流参数（KEEPALIVE_BATCH_LIMIT=0 表示不限充裕组单轮上限）
WB_KEEPALIVE_INTERVAL_MIN = _env_float("WB_KEEPALIVE_INTERVAL_MIN", 3000.0, lo=60.0, hi=86400.0)
WB_KEEPALIVE_INTERVAL_MAX = _env_float("WB_KEEPALIVE_INTERVAL_MAX", 4200.0, lo=60.0, hi=86400.0)
KEEPALIVE_URGENT_HOURS = _env_float("WB_KEEPALIVE_URGENT_HOURS", 24.0, lo=0.0, hi=720.0)
KEEPALIVE_BATCH_LIMIT = _env_int("WB_KEEPALIVE_BATCH_LIMIT", 10, lo=0, hi=1000)
KEEPALIVE_GAP_MIN = _env_float("WB_KEEPALIVE_GAP_MIN", 5.0, lo=0.0, hi=120.0)
KEEPALIVE_GAP_MAX = _env_float("WB_KEEPALIVE_GAP_MAX", 12.0, lo=0.0, hi=120.0)
# 灵犀 / CodeArts 自动签到账号间错峰抖动间隔（秒，默认 2~4 分钟）
EXT_CHECKIN_GAP_MIN = _env_float("WB_EXT_CHECKIN_GAP_MIN", 120.0, lo=0.0, hi=3600.0)
EXT_CHECKIN_GAP_MAX = _env_float("WB_EXT_CHECKIN_GAP_MAX", 240.0, lo=0.0, hi=3600.0)
STARTUP_DELAY_MIN = _env_float("WB_SCHEDULER_STARTUP_MIN", 10.0, lo=0.0, hi=300.0)
STARTUP_DELAY_MAX = _env_float("WB_SCHEDULER_STARTUP_MAX", 45.0, lo=0.0, hi=300.0)


def keepalive_lead_seconds():
    """返回 Token 保活提前量（秒）。非法或越界的 WB_KEEPALIVE_LEAD_HOURS 回落默认值。"""
    raw = os.environ.get("WB_KEEPALIVE_LEAD_HOURS")
    if raw is None or not str(raw).strip():
        return KEEPALIVE_LEAD_DEFAULT_HOURS * 3600
    try:
        hours = float(str(raw).strip())
    except (TypeError, ValueError):
        return KEEPALIVE_LEAD_DEFAULT_HOURS * 3600
    if not (KEEPALIVE_LEAD_MIN_HOURS <= hours <= KEEPALIVE_LEAD_MAX_HOURS):
        return KEEPALIVE_LEAD_DEFAULT_HOURS * 3600
    return hours * 3600


def keepalive_due(expires_at, now=None, lead=None):
    """Token 是否该续期。

    expires_at <= 0 表示拿不到到期时间（opaque token，或上游回执里没有
    expiresAt），此时无法判断剩余寿命，按「该续」处理 —— 这正是保活的意义。
    旧代码写成 `if exp and ...`，这类账号因此永远不会被续期。
    """
    if lead is None:
        lead = keepalive_lead_seconds()
    if now is None:
        now = time.time()
    try:
        exp = float(expires_at or 0)
    except (TypeError, ValueError):
        exp = 0.0
    if exp <= 0:
        return True
    return (exp - now) < lead


class Scheduler:
    def __init__(self, pool):
        self.pool = pool
        # 默认排程对齐 Sliverkiss/workbuddy2api (CST 24小时制)；实际值从
        # settings.json 的 schedule 段读取，缺省 / 非法回落这些默认值。
        self.checkin_hours = [9, 21]     # 每日 09:00、21:00 签到
        self.travel_hours = [9, 21]      # 每日 09:00 派出、21:00 领奖闭环
        self.codearts_checkin_hours = list(self.checkin_hours)
        self.cn_rewards_tasks = ()
        self.cn_rewards_state = {}
        self.keepalive_hours = [22]      # 每日 22:00 集中 Token 保活检查
        self.cat_hours = [1]             # 每日 01:00 夜猫子专属任务
        # 网页活跃（国际版每日活跃）的独立时段，HH:MM；空 = 当天随机抽两个。
        self.daily_chat_times = []
        # 生效时段是不是「今天随机抽的两个」（面板没填时段时的默认行为）。
        self.daily_chat_random_slots = True
        # 今日已触发的网页活跃时段，防 30 秒轮询重复触发；重启后清空，
        # 账号级 can_daily_chat() 仍会挡住当天已完成的账号。
        self._daily_chat_done = {}
        # 正在跑的网页活跃：uid8 -> {uid, started, budget}。面板要能看见「现在
        # 卡在哪个账号、还剩多少预算」，否则一次卡死只能是黑盒。
        self._daily_chat_live = {}
        # 被放弃的工作线程（卡在网络上、到点不再等它）。它们通常几十秒内自己结束，
        # 但「上游一直滴数据」这种病态情况会拖很久——留个上限，别让线程无限堆。
        self._daily_chat_abandoned = []
        # CodeArts / 灵犀 独立 30 分钟保活巡检：WorkBuddy 的 keepalive_hours 是每天
        # 22:00 一次，对华为/WPS Cookie 来说太稀；这里只刷新需要保活的账号。
        self._last_codearts_keepalive = 0.0
        self._last_lingxi_keepalive = 0.0
        self._last_loomy_keepalive = 0.0
        self._last_astudio_keepalive = 0.0
        self._last_trae_keepalive = 0.0
        # WorkBuddy 独立随机周期保活与当日整点随机偏移/去重表
        self._last_wb_keepalive = 0.0
        self._hourly_done = {}
        self._schedule_lock = threading.RLock()
        self._hourly_offsets = {}       # (day, hour) -> (offset_min, offset_sec)
        self._hourly_jitter_range = None
        self._wb_keepalive_interval = self._draw_keepalive_interval()
        # 启动后第一次巡检要补跑当天还没活跃的国际版账号：进程在时段内停过
        # （或调度线程被卡住）时，旧实现只能等下一个时段，最多再等 12 小时。
        self._catchup_pending = True
        # 每日活跃总开关关闭的提示每次关闭只打一条日志，避免每个时段刷屏。
        self._daily_activity_notice = False
        self.all_hours = sorted(list(set(self.checkin_hours + self.travel_hours + self.keepalive_hours + self.cat_hours)))
        self.enabled = True
        self._stop_event = threading.Event()
        self._thread = None
        self._probe_thread = None
        self._scan_thread = None
        self.last_run_time = None
        self.next_run_time = None
        self.logs = []
        # Guards against overlapping runs: trigger_now() spawns a thread per
        # click, and a manual trigger can also land on top of the hourly job.
        # _keepalive_lock 与 _daily_chat_lock 独立，确保长达数小时的慢速滴灌
        # 绝不阻塞周期 Token 保活、国际版每日活跃与窗口探针。
        self._run_lock = threading.Lock()
        self._keepalive_lock = threading.Lock()
        self._daily_chat_lock = threading.RLock()
        self._codearts_checkin_lock = threading.Lock()
        self._lingxi_checkin_lock = threading.Lock()
        self._chat_state_lock = threading.Lock()
        # The daily-activity batch can log from several workers at once.
        self._log_lock = threading.Lock()
        self._reload_schedule()
        self._calc_next_fire()
        # Surface task-level failures (dead endpoints, upstream shape changes)
        # in the same log the panel shows.
        wb_tasks.set_logger(self.log)

    def _sched_lock(self):
        lock = getattr(self, "_schedule_lock", None)
        return lock if lock is not None else contextlib.nullcontext()

    def _chat_lock(self):
        lock = getattr(self, "_chat_state_lock", None)
        return lock if lock is not None else contextlib.nullcontext()

    def _is_stopped(self, stop_event=None):
        ev = stop_event if stop_event is not None else getattr(self, "_stop_event", None)
        return bool(ev is not None and ev.is_set())

    def _snapshot_accounts(self):
        """线程安全地读取 AccountPool（或测试 Stub）账号列表快照。"""
        if not self.pool:
            return []
        lock = getattr(self.pool, "_lock", None)
        if lock is not None:
            with lock:
                return list(getattr(self.pool, "accounts", ()) or ())
        return list(getattr(self.pool, "accounts", ()) or ())

    def _account_in_pool(self, acc):
        """长睡眠后校验账号对象仍在当前池快照中（兼容 Mock 与 Stub 池）。"""
        return any(a is acc for a in self._snapshot_accounts())

    def _spawn_background(self, name, fn, *args, **kwargs):
        """在守护线程中执行后台任务并捕获异常记入调度日志。"""
        def runner():
            try:
                fn(*args, **kwargs)
            except Exception as exc:
                self.log(f"后台任务 [{name}] 异常: {exc}")

        t = threading.Thread(target=runner, name=name, daemon=True)
        t.start()
        return t

    def _draw_keepalive_interval(self):
        lo = min(WB_KEEPALIVE_INTERVAL_MIN, WB_KEEPALIVE_INTERVAL_MAX)
        hi = max(WB_KEEPALIVE_INTERVAL_MIN, WB_KEEPALIVE_INTERVAL_MAX)
        return _SYS_RNG.uniform(lo, hi)

    def _effective_jitter_range(self):
        jitter_range = getattr(self, "_hourly_jitter_range", None)
        if jitter_range is not None:
            lo, hi = jitter_range
            lo = max(0, min(55, int(lo)))
            hi = max(0, min(55, int(hi)))
            return (min(lo, hi), max(lo, hi))
        lo = max(0, min(55, int(SCHEDULE_JITTER_MIN)))
        hi = max(0, min(55, int(SCHEDULE_JITTER_MAX)))
        return (min(lo, hi), max(lo, hi))

    def _get_hourly_offset(self, day, hour):
        """获取指定 (日期, 小时) 的本机随机触发 (分, 秒)，同天同小时保持稳定。"""
        lo, hi = self._effective_jitter_range()
        if hi <= 0:
            return (0, 0)
        key = (day, int(hour))
        today_str = time.strftime("%Y-%m-%d")
        prune_before = min(today_str, day)
        with self._sched_lock():
            offsets = getattr(self, "_hourly_offsets", None)
            if offsets is None:
                offsets = {}
                self._hourly_offsets = offsets
            existing = offsets.get(key)
            if existing is not None:
                return existing
            # 只淘汰早于今天（及目标日）的过期键，避免预计算明天时误删今天缓存
            for stale in [k for k in offsets if k[0] < prune_before]:
                offsets.pop(stale, None)
            off = (_SYS_RNG.randint(lo, hi), _SYS_RNG.randint(0, 59))
            offsets[key] = off
            return off

    def _wait_interruptible(self, seconds, stop_event=None):
        """支持 stop() 立即唤醒的睡眠；兼容 __new__ 构造的无 _stop_event 测试实例。"""
        ev = stop_event if stop_event is not None else getattr(self, "_stop_event", None)
        if seconds <= 0:
            return self._is_stopped(ev)
        if ev is None or time.sleep is not _REAL_TIME_SLEEP:
            time.sleep(seconds)
            return self._is_stopped(ev)
        return ev.wait(seconds)

    def log(self, msg, tag=None):
        ts = time.strftime("%Y-%m-%d %H:%M:%S")
        entry = f"[{ts}] {msg}"
        with self._log_lock:
            self.logs.append(entry)
            if len(self.logs) > 60:
                self.logs = self.logs[-60:]
        try:
            proxy = _proxy_module()
            # 任务/打卡/旅行类条目同时进入 tasks 模块日志，方便分类查看
            effective_tag = tag
            if not effective_tag:
                lower = str(msg).lower()
                if any(k in lower for k in ("签到", "打卡", "活跃", "猫猫", "连登", "夜猫", "抽奖", "兑换")):
                    effective_tag = "tasks"
                else:
                    effective_tag = "scheduler"
            proxy.add_log_entry(f"[调度器] {msg}", tag=effective_tag)
        except Exception:
            pass

    def start(self):
        if self._thread and self._thread.is_alive() and not self._is_stopped():
            return
        # 每次 start() 使用全新 Event，避免 stop(); start() 覆盖旧线程停止信号
        stop_event = threading.Event()
        self._stop_event = stop_event
        self._thread = threading.Thread(
            target=self._run_loop, args=(stop_event,), daemon=True)
        self._thread.start()
        self.log("后台定时调度器已启动")

    def stop(self):
        ev = getattr(self, "_stop_event", None)
        if ev is not None:
            ev.set()
        t = getattr(self, "_thread", None)
        if t and t.is_alive() and t is not threading.current_thread():
            t.join(timeout=2.0)
        self.log("后台定时调度器已暂停")

    def _run_keepalive_only_cycle(self):
        """慢速滴灌占用 _run_lock 时由独立线程触发 WorkBuddy + CodeArts + 灵犀保活。"""
        self.log("整点保活：后台滴灌进行中，并发触发 Token 保活")
        self._run_wb_keepalive()
        self._run_codearts_keepalive(True)
        self._run_lingxi_keepalive(True)
        self._run_loomy_keepalive(True)
        self._run_astudio_keepalive(True)
        self._run_trae_keepalive(True)

    def _run_loop(self, stop_event=None):
        stop_event = stop_event if stop_event is not None else self._stop_event
        # 启动后带随机抖动等待主服务就绪，避免多节点同分启动撞车
        boot_lo = min(STARTUP_DELAY_MIN, STARTUP_DELAY_MAX)
        boot_hi = max(STARTUP_DELAY_MIN, STARTUP_DELAY_MAX)
        if self._wait_interruptible(_SYS_RNG.uniform(boot_lo, boot_hi), stop_event=stop_event):
            return
        try:
            startup_now = time.localtime()
            self._execute_cycle("启动初次初始化巡检", target_hour=startup_now.tm_hour)
            with self._sched_lock():
                if startup_now.tm_hour in self.all_hours:
                    self._hourly_done.setdefault(
                        time.strftime("%Y-%m-%d", startup_now), set()
                    ).add(startup_now.tm_hour)
        except Exception as exc:
            self.log(f"初次巡检异常: {exc}")
        if self.enabled and not stop_event.is_set():
            self._last_wb_keepalive = time.time()
            self._wb_keepalive_interval = self._draw_keepalive_interval()
            try:
                self._run_wb_keepalive(stop_event=stop_event)
            except Exception as exc:
                self.log(f"启动保活扫描异常: {exc}")
        # 进程停过一段时间的话，重置时刻可能已经过去：启动就补一次窗口探针，
        # 把新一轮窗口的起点尽量抢回来。
        self._run_window_probes()

        while not stop_event.is_set():
            self._reload_schedule()
            if self.enabled:
                # 先检查分钟级网页活跃与随机偏移整点排程，再异步触发周期保活，
                # 确保主循环不阻塞且长周期保活不跨越整点。
                now_chat = time.localtime()
                due_slot = self._due_daily_chat_slot(now_chat)
                if due_slot:
                    reason = f"网页活跃定时命中 ({due_slot})"
                    try:
                        self._execute_cycle(reason, daily_chat_only=True)
                    except Exception as exc:
                        self.log(f"网页活跃排程执行异常: {exc}")
                    if self._wait_interruptible(35, stop_event=stop_event):
                        break
                now_hourly = time.localtime()
                due_hour = self._due_hourly_slot(now_hourly)
                if due_hour is not None:
                    off_m, off_s = self._get_hourly_offset(
                        time.strftime("%Y-%m-%d", now_hourly), due_hour)
                    reason = f"排程窗口命中 ({due_hour:02d}:{off_m:02d}:{off_s:02d})"
                    keepalive_only = (
                        due_hour in self.keepalive_hours
                        and due_hour not in self.checkin_hours
                        and due_hour not in self.travel_hours
                        and due_hour not in self.cat_hours
                    )
                    if keepalive_only and self._run_lock.locked():
                        self._spawn_background(
                            f"sched-ka-{due_hour:02d}",
                            self._run_keepalive_only_cycle,
                        )
                    else:
                        self._spawn_background(
                            f"sched-hour-{due_hour:02d}",
                            self._execute_cycle, reason, target_hour=due_hour,
                        )
                if time.time() - self._last_codearts_keepalive >= 1800:
                    self._last_codearts_keepalive = time.time()
                    try:
                        self._run_codearts_keepalive(True)
                    except Exception as exc:
                        self.log(f"CodeArts 定时保活异常: {exc}")
                if time.time() - self._last_lingxi_keepalive >= 1800:
                    self._last_lingxi_keepalive = time.time()
                    self._spawn_background(
                        "lingxi-keepalive",
                        self._run_lingxi_keepalive, True,
                    )
                if time.time() - self._last_loomy_keepalive >= 1800:
                    self._last_loomy_keepalive = time.time()
                    self._spawn_background(
                        "loomy-keepalive",
                        self._run_loomy_keepalive, True,
                    )
                if time.time() - self._last_astudio_keepalive >= 1800:
                    self._last_astudio_keepalive = time.time()
                    self._spawn_background(
                        "astudio-keepalive",
                        self._run_astudio_keepalive, True,
                    )
                if time.time() - self._last_trae_keepalive >= 1800:
                    self._last_trae_keepalive = time.time()
                    self._spawn_background(
                        "trae-keepalive",
                        self._run_trae_keepalive, True,
                    )
                if time.time() - self._last_wb_keepalive >= self._wb_keepalive_interval:
                    self._last_wb_keepalive = time.time()
                    self._wb_keepalive_interval = self._draw_keepalive_interval()
                    self._spawn_background(
                        "wb-keepalive",
                        self._run_wb_keepalive, stop_event=stop_event,
                    )
                if not self._run_lock.locked():
                    self._spawn_background(
                        "sched-cn-rewards",
                        self._execute_cn_rewards, time.time(),
                    )
            self._calc_next_fire()
            # 模型额度窗口探针：不受 enabled 影响。窗口是按首次请求起算的，
            # 到点没人请求就不会开始新一轮，这件事跟签到/保活开关无关。
            self._run_window_probes()
            # 模型额度定时主动查询：同样不受 enabled 影响——它是「哪些配额线
            # 已经打满」的唯一主动信息源，跟签到/保活不是一回事。
            self._run_quota_scans()
            stop_event.wait(self._next_wait())

    def _run_window_probes(self):
        """在独立线程里执行到点的窗口探针。

        一次探针最长可能等上游几十秒，跑在巡检循环里会把整点排程的节奏带偏；
        wb_window_probe 自带防重入锁，重叠启动是无害的。
        """
        if self._probe_thread and self._probe_thread.is_alive():
            return
        self._probe_thread = threading.Thread(target=self._probe_worker, daemon=True)
        self._probe_thread.start()

    def _probe_worker(self):
        try:
            import wb_window_probe
            wb_window_probe.run_due(self.pool, self.log)
        except Exception as exc:
            self.log(f"窗口探针异常: {exc}")

    def _run_quota_scans(self):
        """到点的模型额度主动查询，同样跑在独立线程里。

        一次查询要等上游几十秒，塞进巡检循环会把整点排程的节奏带偏；
        wb_quota_scan 自带防重入锁，重叠启动是无害的。
        """
        if self._scan_thread and self._scan_thread.is_alive():
            return
        self._scan_thread = threading.Thread(target=self._scan_worker, daemon=True)
        self._scan_thread.start()

    def _scan_worker(self):
        try:
            import wb_quota_scan
            wb_quota_scan.run_due(self.pool, self.log)
        except Exception as exc:
            self.log(f"额度查询异常: {exc}")

    def _next_wait(self):
        """下一轮巡检的等待时间：常规 30 秒，有窗口即将到点时提前醒来。

        探针的价值在于「到点立刻发」——晚一个巡检周期，新一轮窗口的起点就
        往后推 30 秒，所以这里按最近的窗口到期时间收敛等待。
        """
        wait = 30.0
        try:
            import wb_window_probe
            accounts_dir = getattr(self.pool, "dir", "") or ""
            secs = wb_window_probe.seconds_until_due(accounts_dir)
            if secs is not None:
                wait = min(wait, max(1.0, secs))
        except Exception:
            pass
        return wait

    def _due_daily_chat_slot(self, now=None):
        """The HH:MM web-activity slot due right now, or "" when none is.

        按**到期窗口**判定，不是精确到分。巡检循环 30 秒醒一次，但一轮巡检可能
        占住好几分钟（旧实现里甚至几小时），而 `HH:MM == now` 的精确匹配会让这个
        时段当天直接漏掉 —— 日志里一个字都没有，面板上就是「今天没跑」。现在只要
        「到点了、今天这个时段还没跑过、且没超过补跑窗口」就命中，所以重启、卡顿、
        漏 tick 都能补上。

        每个时段一天只返回一次；账号级 can_daily_chat() 仍然挡住当天已完成的账号。
        """
        if not self.daily_chat_times:
            return ""
        now = time.localtime() if now is None else now
        current = now.tm_hour * 60 + now.tm_min
        day = time.strftime("%Y-%m-%d", now)
        done = self._daily_chat_done.setdefault(day, set())
        for slot in self.daily_chat_times:
            if slot in done:
                continue
            try:
                hour, minute = [int(part) for part in str(slot).split(":")]
            except (TypeError, ValueError):
                continue
            target = hour * 60 + minute
            if current < target:
                continue
            if current - target > DAILY_CHAT_SLOT_GRACE_MINUTES:
                continue
            done.add(slot)
            # The map is a same-day guard, not history.
            for other in list(self._daily_chat_done):
                if other != day:
                    self._daily_chat_done.pop(other, None)
            return slot
        return ""

    def _due_hourly_slot(self, now=None):
        """Return the configured hour (0-23) due right now, or None.

        在每个 (日期, 小时) 内先按本机 SystemRandom 抽随机偏移 (分, 秒)，到达后才
        触发并标记完成；附带 HOURLY_GRACE_SECONDS 跨小时宽限窗口，确保前序长任务
        偶发跨过整点时仍能补命中而不漏跑。
        """
        now = time.localtime() if now is None else now
        day = time.strftime("%Y-%m-%d", now)
        cur_sec = now.tm_hour * 3600 + now.tm_min * 60 + now.tm_sec
        with self._sched_lock():
            hours = list(self.all_hours)
            if not hours:
                return None
            done = self._hourly_done.setdefault(day, set())
            for other in [k for k in self._hourly_done if k != day]:
                self._hourly_done.pop(other, None)
            for h in hours:
                if h in done:
                    continue
                off_m, off_s = self._get_hourly_offset(day, h)
                off_sec = h * 3600 + off_m * 60 + off_s
                if off_sec <= cur_sec <= off_sec + HOURLY_GRACE_SECONDS:
                    done.add(h)
                    return h
        return None

    def _select_keepalive_targets(self, accounts, now=None, batch_limit=None):
        """筛选需要保活的账号并分级乱序：紧急组全量优先，充裕组按上限截断。"""
        now = time.time() if now is None else now
        urgent_secs = max(0.0, float(KEEPALIVE_URGENT_HOURS)) * 3600.0
        if batch_limit is None:
            batch_limit = int(KEEPALIVE_BATCH_LIMIT)
        hold_realms = {}
        urgent = []
        proactive = []
        for acc in accounts:
            if getattr(acc, "account_banned", False) or getattr(acc, "is_api_key", False):
                continue
            realm = getattr(acc, "realm", "") or ""
            if realm not in hold_realms:
                try:
                    hold_realms[realm] = _proxy_module().restriction_hold_remaining(realm) > 0
                except Exception:
                    hold_realms[realm] = False
            if hold_realms[realm]:
                continue
            exp = getattr(acc, "expires_at", 0) or 0
            if not keepalive_due(exp, now=now):
                continue
            try:
                exp_val = float(exp)
            except (TypeError, ValueError):
                exp_val = 0.0
            if exp_val <= 0 or (exp_val - now) <= urgent_secs:
                urgent.append(acc)
            else:
                proactive.append(acc)
        _SYS_RNG.shuffle(urgent)
        _SYS_RNG.shuffle(proactive)
        if batch_limit > 0 and len(proactive) > batch_limit:
            proactive = proactive[:batch_limit]
        return urgent + proactive

    def _run_wb_keepalive(self, stop_event=None):
        """Refresh due WorkBuddy accounts with urgent priority, shuffle, and pacing."""
        if not self.pool:
            return 0
        targets = self._select_keepalive_targets(self._snapshot_accounts())
        if not targets:
            return 0
        ka_lock = getattr(self, "_keepalive_lock", None) or self._run_lock
        if not ka_lock.acquire(blocking=False):
            return 0
        refreshed = 0
        failed = 0
        gap_lo = min(KEEPALIVE_GAP_MIN, KEEPALIVE_GAP_MAX)
        gap_hi = max(KEEPALIVE_GAP_MIN, KEEPALIVE_GAP_MAX)
        try:
            for idx, acc in enumerate(targets):
                if idx > 0 and self._wait_interruptible(_SYS_RNG.uniform(gap_lo, gap_hi), stop_event=stop_event):
                    break
                if not self._account_in_pool(acc) or getattr(acc, "account_banned", False):
                    continue
                if not keepalive_due(getattr(acc, "expires_at", 0) or 0):
                    continue
                uid8 = acc.uid[:8] if acc.uid else "?"
                try:
                    hold = _proxy_module().restriction_hold_remaining(acc.realm)
                except Exception:
                    hold = 0.0
                if hold > 0:
                    continue
                if acc.refresh():
                    refreshed += 1
                    self.log(f"✓ 账号 [{uid8}] Token 周期保活刷新成功")
                else:
                    failed += 1
                    self.log(f"! 账号 [{uid8}] Token 周期保活刷新失败: {acc.last_error}")
            if refreshed or failed:
                self.log(f"WorkBuddy 周期保活扫描完成：成功 {refreshed} 个，失败 {failed} 个")
        finally:
            ka_lock.release()
        return refreshed

    def _reload_schedule(self):
        """Re-read the configurable hours; keep the current grid on failure.

        wb_settings.load() is cached by (path, mtime, size), so calling this
        every loop tick is a stat, not a parse. A changed grid recomputes the
        next fire time immediately, which is what makes an edit take effect
        without restarting the gateway.
        """
        directory = getattr(self.pool, "dir", "") or ""
        if not directory:
            return False
        try:
            hours = wb_settings.schedule_hours(directory)
            random_tasks, random_state = wb_settings.cn_rewards_schedule(directory, time.time())
        except Exception:
            return False
        try:
            # 生效时段 = 面板填的时段；留空时是「今天随机抽的两个、相隔 12 小时」。
            # 随机值当日只抽一次并落盘（见 wb_settings.daily_chat_random_times），
            # 所以这里每 30 秒重读不会让时段漂移。
            times = wb_settings.daily_chat_effective_times(directory)
        except Exception:
            times = list(self.daily_chat_times)
        try:
            self.daily_chat_random_slots = not bool(
                wb_settings.daily_chat_times(directory))
        except Exception:
            pass
        checkin = [] if "checkin" in random_tasks else hours["checkin"]
        travel = [] if "travel" in random_tasks else hours["travel"]
        with self._sched_lock():
            changed = (checkin != self.checkin_hours
                       or travel != self.travel_hours
                       or hours["checkin"] != self.codearts_checkin_hours
                       or hours["keepalive"] != self.keepalive_hours
                       or hours["cat"] != self.cat_hours
                       or times != self.daily_chat_times
                       or random_tasks != self.cn_rewards_tasks
                       or random_state != self.cn_rewards_state)
            self.checkin_hours = checkin
            self.travel_hours = travel
            self.codearts_checkin_hours = hours["checkin"]
            self.keepalive_hours = hours["keepalive"]
            self.cat_hours = hours["cat"]
            self.daily_chat_times = times
            self.cn_rewards_tasks = random_tasks
            self.cn_rewards_state = random_state
            self.all_hours = sorted(set(checkin + travel + self.codearts_checkin_hours
                                        + self.keepalive_hours + self.cat_hours))
            if changed:
                self._calc_next_fire()
            return changed

    def _cn_rewards_slots(self, now):
        """Unfinished slots for the current Beijing day, including catch-up."""
        state = self.cn_rewards_state
        target = _slot_offset_minutes(state.get("time"))
        if target is None or state.get("date") != wb_settings.cn_rewards_date(now):
            return {}
        start = wb_settings.cn_rewards_day_start(now)
        slots = {task: start + target * 60 for task in self.cn_rewards_tasks}
        if "travel" in slots and state.get("pending"):
            slots["claim"] = start + 21 * 3600
        done = state.get("done") or ()
        return {task: slot for task, slot in slots.items()
                if task not in done
                and now - slot <= CN_REWARDS_GRACE_MINUTES * 60}

    def _execute_cn_rewards(self, now):
        with self._sched_lock():
            due = tuple(task for task, slot in self._cn_rewards_slots(now).items()
                        if slot <= now)
        if not due or not self._run_lock.acquire(blocking=False):
            return False
        try:
            with self._sched_lock():
                due = tuple(task for task, slot in self._cn_rewards_slots(now).items()
                            if slot <= now)
                if not due:
                    return False
                state = dict(self.cn_rewards_state or {})
                state_date = state.get("date")
                pending = set(state.get("pending") or ())
            if not self._run_cycle("国内版福利排程", cn_rewards=due, pending=pending):
                return False
            directory = getattr(self.pool, "dir", "") or ""
            wb_settings.complete_cn_rewards(directory, state_date, due, pending)
            with self._sched_lock():
                cur_state = dict(self.cn_rewards_state or {})
                if cur_state.get("date") == state_date:
                    self.cn_rewards_state = dict(
                        cur_state,
                        done=sorted(set(cur_state.get("done") or ()) | set(due)),
                        pending=sorted(pending),
                    )
            return True
        finally:
            self._run_lock.release()

    def _calc_next_fire(self, now=None):
        now = time.localtime() if now is None else now
        today = time.strftime("%Y-%m-%d", now)
        cur_sec = now.tm_hour * 3600 + now.tm_min * 60 + now.tm_sec
        with self._sched_lock():
            hours = list(self.all_hours)
            current = time.time()
            candidates = self._cn_rewards_slots(current)
            if not hours:
                if candidates:
                    slot = min(candidates.values())
                    beijing = time.gmtime(slot + wb_time.BEIJING_OFFSET)
                    self.next_run_time = time.strftime("%Y-%m-%d %H:%M:%S", beijing) + " (UTC+8)"
                    return
                self.next_run_time = "待调度"
                return
            done_today = set(self._hourly_done.get(today) or ())
            next_h = None
            next_off = (0, 0)
            for h in hours:
                if h in done_today:
                    continue
                off_m, off_s = self._get_hourly_offset(today, h)
                off_sec = h * 3600 + off_m * 60 + off_s
                # 与 _due_hourly_slot 使用同一宽限边界，保持展示与实际触发完全一致
                if cur_sec <= off_sec + HOURLY_GRACE_SECONDS:
                    next_h = h
                    next_off = (off_m, off_s)
                    break
            if next_h is not None:
                t_struct = time.struct_time((
                    now.tm_year, now.tm_mon, now.tm_mday,
                    next_h, next_off[0], next_off[1], 0, 0, -1))
            else:
                tom_date = datetime.date(now.tm_year, now.tm_mon, now.tm_mday) + datetime.timedelta(days=1)
                tom_str = tom_date.strftime("%Y-%m-%d")
                first_h = hours[0]
                tom_m, tom_s = self._get_hourly_offset(tom_str, first_h)
                t_struct = time.struct_time((
                    tom_date.year, tom_date.month, tom_date.day,
                    first_h, tom_m, tom_s, 0, 0, -1))
            if candidates:
                slot = min(candidates.values())
                if slot < time.mktime(t_struct):
                    beijing = time.gmtime(slot + wb_time.BEIJING_OFFSET)
                    self.next_run_time = time.strftime("%Y-%m-%d %H:%M:%S", beijing) + " (UTC+8)"
                    return
            self.next_run_time = time.strftime("%Y-%m-%d %H:%M:%S", t_struct)

    def trigger_now(self):
        """手动立即触发一次调度检查。"""
        if self._run_lock.locked():
            return {"ok": False, "msg": "已有巡检正在执行，请稍候再试"}
        self._spawn_background(
            "sched-manual", self._execute_cycle, "手动立即触发", True)
        return {"ok": True, "msg": "已触发后台调度执行"}

    def _execute_cycle(self, trigger_reason="周期巡检", force=False,
                       daily_chat_only=False, target_hour=None):
        lock = (
            getattr(self, "_daily_chat_lock", None) or self._run_lock
            if daily_chat_only else self._run_lock
        )
        if not lock.acquire(blocking=False):
            self.log(f"跳过本次巡检 ({trigger_reason})：上一轮仍在执行")
            return
        try:
            self._run_cycle(trigger_reason, force, daily_chat_only,
                            target_hour=target_hour)
        finally:
            lock.release()

    def _account_cycle_flags(self, acc, run_checkin, run_travel, run_cat,
                             run_keepalive, keepalive_keys, night_ok,
                             run_claim=False):
        """判定单个账号在本轮是否真的需要发起上游请求（跳过本地无效分支）。"""
        if getattr(acc, "account_banned", False):
            return None
        try:
            hold = _proxy_module().restriction_hold_remaining(acc.realm)
        except Exception:
            hold = 0.0
        if hold > 0:
            return ("hold", hold)
        task_active = getattr(acc, "task_active", lambda: True)()
        acc_key = getattr(acc, "uid", None) or id(acc)
        need_keepalive = (
            run_keepalive
            and acc_key in keepalive_keys
            and keepalive_due(getattr(acc, "expires_at", 0) or 0)
        )
        is_ent = getattr(acc, "is_enterprise", lambda: False)()
        cn_active = (acc.realm == "cn" and task_active)
        need_checkin = cn_active and run_checkin and acc.can_checkin()
        need_report = cn_active and run_checkin and acc.can_report_activity()
        need_travel = cn_active and run_travel and not is_ent
        need_claim = cn_active and run_claim and not is_ent
        need_cat = cn_active and run_cat and not is_ent and night_ok
        return {
            "task_active": task_active,
            "is_ent": is_ent,
            "cn_active": cn_active,
            "need_keepalive": need_keepalive,
            "need_checkin": need_checkin,
            "need_report": need_report,
            "need_travel": need_travel,
            "need_claim": need_claim,
            "need_cat": need_cat,
            "will_call": bool(
                need_keepalive or need_checkin or need_report
                or need_travel or need_claim or need_cat
            ),
        }

    def _compute_cycle_pacing(self, accounts, run_checkin, run_travel, run_cat,
                              run_keepalive, keepalive_keys, night_ok,
                              cycle_hour, force, daily_chat_only, now_ts=None,
                              run_claim=False):
        """计算本轮慢速滴灌的随机间隔范围、截止时间及是否已过当日守卫线。

        使用 `time.localtime()` 当日已过秒数计算距 `23:45` / `07:30` 的相对剩余时长，
        再叠加 `time.time()` 得到单调对齐的 `deadline_ts`，避免仅 mock `localtime`
        时与真实纪元秒发生跨天基准错位。
        """
        gap_lo = min(SCHEDULER_ACCOUNT_GAP_MIN, SCHEDULER_ACCOUNT_GAP_MAX)
        gap_hi = max(SCHEDULER_ACCOUNT_GAP_MIN, SCHEDULER_ACCOUNT_GAP_MAX)
        span = float(SCHEDULER_TARGET_SPAN_SECONDS)
        if force or daily_chat_only or span <= 0.0:
            return (gap_lo, gap_hi, None, False)
        now_ts = time.time() if now_ts is None else now_ts
        local = time.localtime(now_ts)
        sec_of_day = local.tm_hour * 3600 + local.tm_min * 60 + local.tm_sec
        rem_window = 86400.0 - sec_of_day - float(SCHEDULER_MIDNIGHT_GUARD_SECONDS)
        if run_cat and cycle_hour < 8 and not run_checkin and not run_travel:
            rem_night = 7.5 * 3600.0 - sec_of_day
            rem_window = min(rem_window, rem_night)
        if rem_window <= 0.0:
            return (gap_lo, gap_hi, None, True)
        deadline_ts = now_ts + min(span, rem_window)
        active_count = 0
        for acc in accounts:
            info = self._account_cycle_flags(
                acc, run_checkin, run_travel, run_cat,
                run_keepalive, keepalive_keys, night_ok, run_claim=run_claim)
            if isinstance(info, dict) and info["will_call"]:
                active_count += 1
        if active_count <= 1:
            return (gap_lo, gap_hi, deadline_ts, False)
        avail = max(0.0, deadline_ts - now_ts)
        est_http = active_count * 5.0
        avg_gap = max(0.0, (avail * 0.85 - est_http)) / max(1, active_count - 1)
        cap = max(gap_hi, float(SCHEDULER_DRIP_GAP_MAX))
        avg_gap = min(cap, max(gap_lo, avg_gap))
        dyn_lo = max(gap_lo, avg_gap * 0.6)
        dyn_hi = min(cap, max(dyn_lo, avg_gap * 1.4))
        return (dyn_lo, dyn_hi, deadline_ts, False)

    def _run_cycle(self, trigger_reason="周期巡检", force=False,
                   daily_chat_only=False, target_hour=None, *,
                   cn_rewards=(), pending=None):
        cycle_stop = getattr(self, "_stop_event", None)
        self.last_run_time = time.strftime("%Y-%m-%d %H:%M:%S")
        self.log(f"开始执行任务 ({trigger_reason})...")

        refreshed_count = 0
        checkin_count = 0
        report_count = 0
        travel_count = 0
        daily_chat_count = 0
        daily_chat_targets = []
        cycle_hour = (
            target_hour if target_hour is not None else time.localtime().tm_hour
        )
        regular = not daily_chat_only and not cn_rewards
        run_checkin = ("checkin" in cn_rewards
                       or (regular and (force or cycle_hour in self.checkin_hours)))
        run_travel = ("travel" in cn_rewards
                      or (regular and (force or cycle_hour in self.travel_hours)))
        run_claim = "claim" in cn_rewards
        codearts_checkin = regular and (force or cycle_hour in self.codearts_checkin_hours)
        run_keepalive = regular and (force or cycle_hour in self.keepalive_hours)
        run_cat = regular and (force or cycle_hour in self.cat_hours)
        if not self.pool:
            self.log("账号池不可用，跳过本次巡检")
            return False
        accounts = self._snapshot_accounts()
        if cn_rewards:
            accounts = [acc for acc in accounts if acc.realm == "cn"]
            if run_claim:
                accounts = [acc for acc in accounts if acc.uid in (pending or ())]
                if not accounts:
                    return True

        if not accounts and not (
                self._codearts_checkin_pending(codearts_checkin)
                or self._codearts_keepalive_pending(run_keepalive)
                or self._lingxi_checkin_pending(codearts_checkin)
                or self._lingxi_keepalive_pending(run_keepalive)
                or self._loomy_keepalive_pending(run_keepalive)
                or self._astudio_keepalive_pending(run_keepalive)
                or self._trae_keepalive_pending(run_keepalive)):
            self.log("暂无可用的活跃账号，跳过本次巡检")
            return bool(cn_rewards)
        # 时段永远存在（面板留空时是「今天随机抽的两个」），所以国际版活跃只按
        # 时段触发；启动后的第一次巡检额外补跑一次当天还没活跃的账号。
        # 总开关（settings.daily_activity，缺省开）：显式关掉时排程不再跑国际版
        # 每日活跃——时段命中、「立即巡检保活」(force) 与启动补跑都跳过；启动补跑
        # 留到开关重新打开后再消费。面板上的单账号 / 批量手动打卡是显式操作，不受影响。
        activity_on = (not cn_rewards) and self._daily_activity_on()
        catchup = self._consume_startup_catchup() if activity_on else False
        run_daily_chat = activity_on and (
            force or daily_chat_only or catchup
            or (not self.daily_chat_times and codearts_checkin))
        if not activity_on and not cn_rewards:
            if not getattr(self, "_daily_activity_notice", False):
                self._daily_activity_notice = True
                self.log("国际版每日活跃已在设置中关闭（daily_activity=false），本轮跳过")
        elif activity_on:
            self._daily_activity_notice = False

        _SYS_RNG.shuffle(accounts)
        keepalive_keys = (
            {getattr(a, "uid", None) or id(a)
             for a in self._select_keepalive_targets(accounts)}
            if run_keepalive else set()
        )
        night_ok = wb_tasks.in_night_window()
        gap_lo, gap_hi, deadline_ts, past_cutoff = self._compute_cycle_pacing(
            accounts, run_checkin, run_travel, run_cat,
            run_keepalive, keepalive_keys, night_ok,
            cycle_hour, force, daily_chat_only, run_claim=run_claim,
        )
        if past_cutoff:
            if run_checkin or run_travel or run_cat:
                self.log("已过当日安全截止时刻，本轮跳过签到/旅行/夜猫子，仅保留保活")
                run_checkin = run_travel = run_cat = False
        elif deadline_ts is not None and not daily_chat_only:
            dl_str = time.strftime("%H:%M:%S", time.localtime(deadline_ts))
            self.log(f"本轮采用慢速滴灌节奏（账号间 {gap_lo:.0f}~{gap_hi:.0f}s，收尾上限 {dl_str}）")
        prev_did_upstream = False
        for idx, acc in enumerate(accounts):
            if self._is_stopped(cycle_stop):
                break
            if not self._account_in_pool(acc):
                continue
            uid8 = acc.uid[:8] if acc.uid else "?"
            cur_night_ok = wb_tasks.in_night_window() if run_cat else night_ok
            info = self._account_cycle_flags(
                acc, run_checkin, run_travel, run_cat,
                run_keepalive, keepalive_keys, cur_night_ok, run_claim=run_claim)
            if info is None:
                self.log(f"跳过封禁账号 [{uid8}]：需在面板手动启用")
                continue
            if isinstance(info, tuple) and info[0] == "hold":
                self.log(f"跳过 [{uid8}]：{acc.realm} 区域风控暂停剩余 {int(info[1])}s")
                continue
            task_active = info["task_active"]
            is_ent = info["is_ent"]
            cn_active = info["cn_active"]
            need_keepalive = info["need_keepalive"]
            need_checkin = info["need_checkin"]
            need_report = info["need_report"]
            if info["will_call"] and deadline_ts is not None and time.time() >= deadline_ts:
                self.log(f"本轮滴灌已达时间窗口上限，剩余 {len(accounts) - idx} 个账号留待下轮")
                break
            if prev_did_upstream and info["will_call"]:
                wait_sec = _SYS_RNG.uniform(gap_lo, gap_hi)
                if deadline_ts is not None and time.time() + wait_sec >= deadline_ts:
                    self.log(f"本轮滴灌即将到达时间窗口上限，剩余 {len(accounts) - idx} 个账号留待下轮")
                    break
                if self._wait_interruptible(wait_sec, stop_event=cycle_stop):
                    break
                if not self._account_in_pool(acc) or getattr(acc, "account_banned", False):
                    continue
                cur_night_ok = wb_tasks.in_night_window() if run_cat else night_ok
                info = self._account_cycle_flags(
                    acc, run_checkin, run_travel, run_cat,
                    run_keepalive, keepalive_keys, cur_night_ok, run_claim=run_claim)
                if info is None or (isinstance(info, tuple) and info[0] == "hold"):
                    continue
                task_active = info["task_active"]
                is_ent = info["is_ent"]
                cn_active = info["cn_active"]
                need_keepalive = info["need_keepalive"]
                need_checkin = info["need_checkin"]
                need_report = info["need_report"]
            did_upstream = False

            # 1. 检查 Token 剩余寿命（仅对本次分级限流选中的账号刷新保活）
            if need_keepalive:
                exp = acc.expires_at or 0
                if exp:
                    left = int(exp - time.time())
                    detail = f"剩余 {left}s" if left > 0 else f"已过期 {-left}s"
                else:
                    detail = "到期时间未知"
                self.log(f"账号 [{uid8}] Token {detail}，执行主动保活刷新...")
                did_upstream = True
                if acc.refresh():
                    refreshed_count += 1
                    self.log(f"✓ 账号 [{uid8}] Token 自动保活刷新成功")
                else:
                    self.log(f"! 账号 [{uid8}] Token 保活刷新失败: {acc.last_error}")

            # 2. 如果是国内版账号，检查每日签到与猫猫旅行
            if cn_active and info["will_call"]:
                if run_checkin:
                    if need_checkin:
                        did_upstream = True
                        self.log(f"检测到国内版账号 [{uid8}] 今日尚未签到，执行自动签到...")
                        res = acc.checkin(trigger="scheduler")
                        if res.get("ok"):
                            checkin_count += 1
                            self.log(f"✓ 账号 [{uid8}] 自动签到成功: {res.get('msg')}")
                        else:
                            self.log(f"! 账号 [{uid8}] 自动签到未成功: {res.get('error') or res.get('msg')}")
                        if self._wait_interruptible(_SYS_RNG.uniform(0.8, 2.2), stop_event=cycle_stop):
                            break

                    if need_report:
                        did_upstream = True
                        self.log(f"检测到国内版账号 [{uid8}] 今日尚未活跃上报，执行对话活跃上报...")
                        res = acc.report_activity()
                        if res.get("ok"):
                            report_count += 1
                            self.log(f"✓ 账号 [{uid8}] {res.get('msg')}")
                        else:
                            self.log(f"! 账号 [{uid8}] 对话活跃上报失败: {res.get('error') or res.get('msg')}")
                        if self._wait_interruptible(_SYS_RNG.uniform(0.8, 2.2), stop_event=cycle_stop):
                            break

                if info["need_claim"]:
                    did_upstream = True
                    result = do_cat_travel(acc, claim_only=True)
                    action = result.get("action")
                    if pending is not None and action in ("claim", "idle", "skip"):
                        pending.discard(acc.uid)
                    if action == "claim":
                        travel_count += 1
                        self.log(f"🐱 账号 [{uid8}] {result.get('msg')}")
                    elif not result.get("ok"):
                        self.log(f"🐱 账号 [{uid8}] 猫猫旅行领奖未成功: {result.get('msg')}")
                    if self._wait_interruptible(_SYS_RNG.uniform(0.8, 2.2), stop_event=cycle_stop):
                        break

                if run_travel and not is_ent:
                    # 非企业 CN 号进入旅行/盲盒/连登必然会请求上游查询接口
                    did_upstream = True
                    tr = do_cat_travel(acc)
                    act = tr.get("action")
                    if pending is not None and "travel" in cn_rewards and act in ("depart", "traveling"):
                        pending.add(acc.uid)
                    if act == "claim":
                        travel_count += 1
                        self.log(f"🐱 账号 [{uid8}] 猫猫日常处理: {tr.get('msg')}")
                        if self._wait_interruptible(_SYS_RNG.uniform(0.8, 2.2), stop_event=cycle_stop):
                            break
                        bo = wb_tasks.do_buddy_open(acc)
                        if bo.get("action") == "open":
                            self.log(f"🎁 账号 [{uid8}] {bo.get('msg')}")
                            if self._wait_interruptible(_SYS_RNG.uniform(0.8, 2.2), stop_event=cycle_stop):
                                break
                        tr2 = do_cat_travel(acc)
                        if pending is not None and "travel" in cn_rewards and tr2.get("action") in ("depart", "traveling"):
                            pending.add(acc.uid)
                        if tr2.get("action") == "depart":
                            self.log(f"🐱 账号 [{uid8}] 猫猫日常处理: {tr2.get('msg')}")
                    elif act == "depart":
                        travel_count += 1
                        self.log(f"🐱 账号 [{uid8}] 猫猫日常处理: {tr.get('msg')}")
                    else:
                        bo = wb_tasks.do_buddy_open(acc)
                        if bo.get("action") == "open":
                            self.log(f"🎁 账号 [{uid8}] {bo.get('msg')}")
                            if self._wait_interruptible(_SYS_RNG.uniform(0.8, 2.2), stop_event=cycle_stop):
                                break
                    if self._wait_interruptible(_SYS_RNG.uniform(0.8, 2.2), stop_event=cycle_stop):
                        break

                    # 连登管家闭环（补签保连登 -> 礼包/补偿 -> 连登兑换 -> 自动抽奖）
                    bonus = wb_tasks.run_streak_bonus(acc)
                    if bonus.get("logs"):
                        for l in bonus["logs"]:
                            self.log(f"★ 账号 [{uid8}] {l}")
                        if self._wait_interruptible(_SYS_RNG.uniform(0.8, 2.2), stop_event=cycle_stop):
                            break

                if run_cat and not is_ent and cur_night_ok:
                    did_upstream = True
                    night = wb_tasks.run_night_growth(acc)
                    for line in night.get("logs", []):
                        self.log(f"🌙 {line}")
                    if self._wait_interruptible(_SYS_RNG.uniform(0.8, 2.2), stop_event=cycle_stop):
                        break

            if did_upstream:
                prev_did_upstream = True

            # 3. 如果是国际版账号，检查每日活跃对话 (送 30/50 积分福利)
            if acc.realm == "intl" and task_active and run_daily_chat:
                if acc.can_daily_chat():
                    daily_chat_targets.append(acc)

        if daily_chat_targets:
            daily_chat_count = self._run_daily_chat_batch(daily_chat_targets)

        prev_ext_async = getattr(self, "_ext_checkin_async", False)
        prev_ext_stop = getattr(self, "_ext_checkin_stop_event", None)
        self._ext_checkin_async = not force
        self._ext_checkin_stop_event = cycle_stop
        try:
            codearts_checkin_count = self._run_codearts_checkin(codearts_checkin)
            codearts_keepalive_count = self._run_codearts_keepalive(run_keepalive)
            lingxi_checkin_count = self._run_lingxi_checkin(codearts_checkin)
            lingxi_keepalive_count = self._run_lingxi_keepalive(run_keepalive)
            loomy_keepalive_count = self._run_loomy_keepalive(run_keepalive)
            astudio_keepalive_count = self._run_astudio_keepalive(run_keepalive)
            trae_keepalive_count = self._run_trae_keepalive(run_keepalive)
        finally:
            self._ext_checkin_async = prev_ext_async
            self._ext_checkin_stop_event = prev_ext_stop
        self.log(
            f"巡检完成：Token保活 {refreshed_count} 个，国内签到 {checkin_count} 个，"
            f"CodeArts 签到 {codearts_checkin_count} 个，CodeArts 保活 {codearts_keepalive_count} 个，"
            f"灵犀签到 {lingxi_checkin_count} 个，灵犀保活 {lingxi_keepalive_count} 个，"
            f"Loomy 保活 {loomy_keepalive_count} 个，AStudio 保活 {astudio_keepalive_count} 个，"
            f"Trae 保活 {trae_keepalive_count} 个，"
            f"活跃上报 {report_count} 个，猫猫日常 {travel_count} 个，国际活跃 {daily_chat_count} 个"
        )
        return True

    def _codearts_keepalive_pending(self, run_keepalive):
        """Whether any enabled CodeArts account needs a token refresh now."""
        if not run_keepalive:
            return False
        directory = getattr(self.pool, "dir", "") or ""
        if not directory:
            return False
        try:
            import wb_codearts
            cfg = wb_codearts.load_config(directory)
            if not cfg.get("enabled"):
                return False
            pool = wb_codearts.pool_for(directory, trigger_auto=False)
        except Exception:
            return False
        return any((not acct.disabled)
                   and (acct.expiring_soon() or acct.expired())
                   for acct in pool.accounts)

    def _run_codearts_keepalive(self, run_keepalive):
        """Refresh CodeArts tokens on the same sweep as WorkBuddy."""
        if not run_keepalive:
            return 0
        directory = getattr(self.pool, "dir", "") or ""
        if not directory:
            return 0
        try:
            import wb_codearts
            cfg = wb_codearts.load_config(directory)
            if not cfg.get("enabled"):
                return 0
            res = wb_codearts.keepalive(cfg)
        except Exception as exc:
            self.log(f"CodeArts 自动保活失败: {exc}")
            return 0
        refreshed = int(res.get("refreshed") or 0)
        if refreshed:
            self.log(f"✓ CodeArts 自动保活续期 {refreshed} 个账号")
        return refreshed

    def _codearts_checkin_pending(self, run_checkin):
        """Whether this cycle should even enter the CodeArts check-in path."""
        if not run_checkin:
            return False
        directory = getattr(self.pool, "dir", "") or ""
        if not directory:
            return False
        try:
            import wb_codearts
            cfg = wb_codearts.load_config(directory)
            if not cfg.get("enabled") or not cfg.get("credits_auto_claim", False):
                return False
            pool = wb_codearts.pool_for(directory, trigger_auto=False)
        except Exception:
            return False
        return any(not acct.disabled and getattr(acct, "tasks_enabled", True)
                   for acct in pool.accounts)

    def _ext_checkin_gap(self):
        lo = min(float(EXT_CHECKIN_GAP_MIN), float(EXT_CHECKIN_GAP_MAX))
        hi = max(float(EXT_CHECKIN_GAP_MIN), float(EXT_CHECKIN_GAP_MAX))
        return _SYS_RNG.uniform(lo, hi)

    def _run_staggered_ext_checkin(self, label, pool, checkin_fn, lock_attr,
                                   async_stagger=False, stop_event=None):
        """执行 CodeArts / 灵犀每日签到。

        - 自动排程（`async_stagger=True`）：先随机打乱待签列表，在独立守护线程中以
          2~4 分钟随机抖动逐号执行，持防重入锁且支持 `stop()` 秒级唤醒，绝不阻塞
          `_run_cycle` 与保活巡检。
        - 手动 `force` 或单测直调（`async_stagger=False`）：同步短间隔（0.8~1.5s）执行。
        """
        now = time.time()
        pending = []
        for acct in list(pool.accounts):
            uid8 = (acct.uid or "?")[:8]
            if acct.disabled or not getattr(acct, "tasks_enabled", True):
                continue
            if acct.cool_until > now:
                self.log(f"跳过 {label} 账号 [{uid8}]：冷却中")
                continue
            if acct.checked_in_today(now):
                continue
            pending.append(acct)
        if not pending:
            return 0

        _SYS_RNG.shuffle(pending)

        def _execute_all(staggered, lock_obj=None):
            checked = 0
            did_prev_call = False
            try:
                if staggered:
                    lo = min(float(EXT_CHECKIN_GAP_MIN), float(EXT_CHECKIN_GAP_MAX))
                    hi = max(float(EXT_CHECKIN_GAP_MIN), float(EXT_CHECKIN_GAP_MAX))
                    self.log(
                        f"开始 {label} 后台错峰自动签到：待签 {len(pending)} 个，"
                        f"单号间隔 {lo:.0f}~{hi:.0f}s"
                    )
                for acct in pending:
                    if self._is_stopped(stop_event):
                        break
                    cur_now = time.time()
                    uid8 = (acct.uid or "?")[:8]
                    if staggered and not any(a is acct for a in list(pool.accounts)):
                        continue
                    if acct.disabled or not getattr(acct, "tasks_enabled", True):
                        continue
                    if acct.cool_until > cur_now:
                        self.log(f"跳过 {label} 账号 [{uid8}]：冷却中")
                        continue
                    if acct.checked_in_today(cur_now):
                        continue
                    if did_prev_call:
                        gap = self._ext_checkin_gap() if staggered else _SYS_RNG.uniform(0.8, 1.5)
                        if self._wait_interruptible(gap, stop_event=stop_event):
                            break
                        # 睡醒后复核账号仍在池内且状态未变
                        cur_now = time.time()
                        if staggered and not any(a is acct for a in list(pool.accounts)):
                            continue
                        if acct.disabled or not getattr(acct, "tasks_enabled", True):
                            continue
                        if acct.cool_until > cur_now:
                            self.log(f"跳过 {label} 账号 [{uid8}]：冷却中")
                            continue
                        if acct.checked_in_today(cur_now):
                            continue
                    did_prev_call = True
                    try:
                        res = checkin_fn(acct)
                    except Exception as exc:
                        self.log(f"! {label} 账号 [{uid8}] 自动签到失败: {exc}")
                        continue
                    if res.get("ok"):
                        checked += 1
                        self.log(f"✓ {label} 账号 [{uid8}] 自动签到成功: "
                                 f"{res.get('message') or ''}")
                    else:
                        self.log(f"! {label} 账号 [{uid8}] 自动签到未成功: "
                                 f"{res.get('message') or ''}")
                if staggered:
                    self.log(f"✓ {label} 后台错峰自动签到完成：成功 {checked}/{len(pending)} 个")
                return checked
            finally:
                if lock_obj is not None:
                    lock_obj.release()

        if not async_stagger:
            return _execute_all(staggered=False)

        lock_obj = getattr(self, lock_attr, None)
        if lock_obj is None:
            lock_obj = threading.Lock()
            setattr(self, lock_attr, lock_obj)
        if not lock_obj.acquire(blocking=False):
            self.log(f"{label} 后台错峰自动签到仍在进行中，跳过本轮重复触发")
            return 0
        try:
            self._spawn_background(
                f"sched-{lock_attr}",
                _execute_all,
                True,
                lock_obj,
            )
        except Exception:
            lock_obj.release()
            raise
        return 0

    def _run_codearts_checkin(self, run_checkin):
        """Daily CodeArts check-in for enabled accounts.

        Follows the same check-in hours as the WorkBuddy China realm. A
        successful check-in is recorded in the account's state, so the second
        slot and a manual force-run skip it; a failed attempt stays retryable.
        Cooling accounts are skipped because a chat cooldown usually means the
        upstream is unhappy with this account.
        """
        if not run_checkin:
            return 0
        directory = getattr(self.pool, "dir", "") or ""
        if not directory:
            return 0
        try:
            import wb_codearts
            cfg = wb_codearts.load_config(directory)
        except Exception as exc:
            self.log(f"CodeArts 自动签到读取配置失败: {exc}")
            return 0
        if not cfg.get("enabled") or not cfg.get("credits_auto_claim", False):
            return 0
        try:
            pool = wb_codearts.pool_for(directory, trigger_auto=False)
        except Exception as exc:
            self.log(f"CodeArts 自动签到读取账号失败: {exc}")
            return 0

        return self._run_staggered_ext_checkin(
            "CodeArts",
            pool,
            lambda acct: wb_codearts.checkin(cfg, acct.uid),
            "_codearts_checkin_lock",
            async_stagger=bool(getattr(self, "_ext_checkin_async", False)),
            stop_event=getattr(self, "_ext_checkin_stop_event", None),
        )

    def _lingxi_keepalive_pending(self, run_keepalive):
        """Whether this cycle has enabled Lingxi accounts to refresh/check."""
        if not run_keepalive:
            return False
        directory = getattr(self.pool, "dir", "") or ""
        if not directory:
            return False
        try:
            import wb_lingxi
            cfg = wb_lingxi.load_config(directory)
            if not cfg.get("enabled"):
                return False
            pool = wb_lingxi.pool_for(directory, trigger_auto=False)
        except Exception:
            return False
        return any(not acct.disabled for acct in pool.accounts)

    def _run_lingxi_keepalive(self, run_keepalive):
        """Refresh Lingxi balances / keep sessions warm."""
        if not run_keepalive:
            return 0
        directory = getattr(self.pool, "dir", "") or ""
        if not directory:
            return 0
        try:
            import wb_lingxi
            cfg = wb_lingxi.load_config(directory)
            if not cfg.get("enabled"):
                return 0
            res = wb_lingxi.keepalive(cfg)
        except Exception as exc:
            self.log(f"灵犀自动保活失败: {exc}")
            return 0
        refreshed = int(res.get("refreshed") or 0)
        if refreshed:
            self.log(f"✓ 灵犀自动保活巡检 {refreshed} 个账号")
        return refreshed

    def _loomy_keepalive_pending(self, run_keepalive):
        """Whether this cycle has enabled Loomy accounts to refresh/check."""
        if not run_keepalive:
            return False
        directory = getattr(self.pool, "dir", "") or ""
        if not directory:
            return False
        try:
            import wb_loomy
            cfg = wb_loomy.load_config(directory)
            if not cfg.get("enabled"):
                return False
            pool = wb_loomy.pool_for(directory, trigger_auto=False)
        except Exception:
            return False
        return any(not acct.disabled for acct in pool.accounts)

    def _run_loomy_keepalive(self, run_keepalive):
        """Refresh Loomy balances and disable expired sessions."""
        if not run_keepalive:
            return 0
        directory = getattr(self.pool, "dir", "") or ""
        if not directory:
            return 0
        try:
            import wb_loomy
            cfg = wb_loomy.load_config(directory)
            if not cfg.get("enabled"):
                return 0
            res = wb_loomy.keepalive(cfg)
        except Exception as exc:
            self.log(f"Loomy 自动保活失败: {exc}")
            return 0
        refreshed = int(res.get("refreshed") or 0)
        if refreshed:
            self.log(f"✓ Loomy 自动保活巡检 {refreshed} 个账号")
        return refreshed

    def _astudio_keepalive_pending(self, run_keepalive):
        """Whether this cycle has enabled AStudio accounts to refresh/checkin."""
        if not run_keepalive:
            return False
        directory = getattr(self.pool, "dir", "") or ""
        if not directory:
            return False
        try:
            import wb_astudio
            cfg = wb_astudio.load_config(directory)
            if not cfg.get("enabled"):
                return False
            pool = wb_astudio.pool_for(directory, trigger_auto=False)
        except Exception:
            return False
        return any(not acct.disabled for acct in pool.accounts)

    def _run_astudio_keepalive(self, run_keepalive):
        """Refresh AStudio balances, auto-checkin daily, and keep JWT fresh."""
        if not run_keepalive:
            return 0
        directory = getattr(self.pool, "dir", "") or ""
        if not directory:
            return 0
        try:
            import wb_astudio
            cfg = wb_astudio.load_config(directory)
            if not cfg.get("enabled"):
                return 0
            res = wb_astudio.keepalive(cfg)
        except Exception as exc:
            self.log(f"AStudio 自动保活失败: {exc}")
            return 0
        refreshed = int(res.get("refreshed") or 0)
        if refreshed:
            self.log(f"✓ AStudio 自动保活/签到巡检 {refreshed} 个账号")
        return refreshed

    def _trae_keepalive_pending(self, run_keepalive):
        """Whether this cycle has enabled Trae accounts to refresh/checkin."""
        if not run_keepalive:
            return False
        directory = getattr(self.pool, "dir", "") or ""
        if not directory:
            return False
        try:
            import wb_trae
            cfg = wb_trae.load_config(directory)
            if not cfg.get("enabled"):
                return False
            pool = wb_trae.pool_for(directory, trigger_auto=False)
        except Exception:
            return False
        return any(not acct.disabled for acct in pool.accounts)

    def _run_trae_keepalive(self, run_keepalive):
        """Refresh Trae balances, auto-checkin daily, and keep AT fresh via DeviceProof."""
        if not run_keepalive:
            return 0
        directory = getattr(self.pool, "dir", "") or ""
        if not directory:
            return 0
        try:
            import wb_trae
            cfg = wb_trae.load_config(directory)
            if not cfg.get("enabled"):
                return 0
            res = wb_trae.keepalive(cfg)
        except Exception as exc:
            self.log(f"Trae 自动保活失败: {exc}")
            return 0
        refreshed = int(res.get("refreshed") or 0)
        if refreshed:
            self.log(f"✓ Trae 自动保活/签到巡检 {refreshed} 个账号")
        return refreshed

    def _lingxi_checkin_pending(self, run_checkin):
        """Whether this cycle should run daily Lingxi check-ins."""
        if not run_checkin:
            return False
        directory = getattr(self.pool, "dir", "") or ""
        if not directory:
            return False
        try:
            import wb_lingxi
            cfg = wb_lingxi.load_config(directory)
            if not cfg.get("enabled") or not cfg.get("credits_auto_claim", False):
                return False
            pool = wb_lingxi.pool_for(directory, trigger_auto=False)
        except Exception:
            return False
        return any(not acct.disabled and getattr(acct, "tasks_enabled", True)
                   for acct in pool.accounts)

    def _run_lingxi_checkin(self, run_checkin):
        """Daily Lingxi check-in for enabled accounts."""
        if not run_checkin:
            return 0
        directory = getattr(self.pool, "dir", "") or ""
        if not directory:
            return 0
        try:
            import wb_lingxi
            cfg = wb_lingxi.load_config(directory)
        except Exception as exc:
            self.log(f"灵犀自动签到读取配置失败: {exc}")
            return 0
        if not cfg.get("enabled") or not cfg.get("credits_auto_claim", False):
            return 0
        try:
            pool = wb_lingxi.pool_for(directory, trigger_auto=False)
        except Exception as exc:
            self.log(f"灵犀自动签到读取账号失败: {exc}")
            return 0

        return self._run_staggered_ext_checkin(
            "灵犀",
            pool,
            lambda acct: wb_lingxi.checkin(cfg, acct.uid, trigger="scheduler"),
            "_lingxi_checkin_lock",
            async_stagger=bool(getattr(self, "_ext_checkin_async", False)),
            stop_event=getattr(self, "_ext_checkin_stop_event", None),
        )

    def _daily_activity_on(self):
        """Read the daily-activity master switch; anything unreadable keeps it on."""
        directory = getattr(self.pool, "dir", "") or ""
        if not directory:
            return True
        try:
            return bool(wb_settings.daily_activity_enabled(directory))
        except Exception:
            return True

    def _daily_chat_concurrency(self):
        directory = getattr(self.pool, "dir", "") or ""
        if not directory:
            return wb_settings.DAILY_CHAT_WEB_CONCURRENCY_DEFAULT
        try:
            return wb_settings.daily_chat_web_concurrency(directory)
        except Exception:
            return wb_settings.DAILY_CHAT_WEB_CONCURRENCY_DEFAULT

    def _daily_chat_budget(self):
        """单账号预算（秒）；0 = 不限制。"""
        directory = getattr(self.pool, "dir", "") or ""
        if not directory:
            return wb_settings.DAILY_CHAT_BUDGET_DEFAULT
        try:
            return wb_settings.daily_chat_budget(directory)
        except Exception:
            return wb_settings.DAILY_CHAT_BUDGET_DEFAULT

    def _consume_startup_catchup(self):
        """启动补跑只消费一次，并尊重开关。

        进程重启后旧实现是「今天已经过了时段就算了」——10-23 那次就是这样丢掉
        5 个账号的一整天：17:01 重启，巡检跑完「国际活跃 0 个」，再没有下一次机会。
        """
        if not self._catchup_pending:
            return False
        self._catchup_pending = False
        directory = getattr(self.pool, "dir", "") or ""
        try:
            enabled = (wb_settings.daily_chat_startup_catchup(directory)
                       if directory else True)
        except Exception:
            enabled = True
        if enabled:
            self.log("启动补跑：检查当天还没完成国际版每日活跃的账号")
        return enabled

    def _run_one_daily_chat(self, acc, wait=None):
        """Run one account's daily activity; returns whether it succeeded.

        wait 是硬性挂钟上限（秒，None = 按预算算、0 = 不限制）。真正的等待跑在
        单独一条线程里，到点还没返回就不再等它——因为它可能卡在 socket 上（DNS
        不吃 socket 超时，服务端也能一点一点滴数据），而那种卡法会让「单账号预算」
        这条软限制彻底失效：预算只在代码回到 Python 时才起作用。放弃之前先让**本
        线程**替它把网页会话收尾，否则那条会话会一直占着上游的活跃名额（#623 的
        坑，只是换了个入口）。
        """
        uid8 = acc.uid[:8] if acc.uid else "?"
        budget = self._daily_chat_budget()
        if wait is None:
            wait = (budget + DAILY_CHAT_BATCH_SLACK) if budget > 0 else 0
        with self._chat_lock():
            self._prune_abandoned_workers()
            if len(self._daily_chat_abandoned) >= DAILY_CHAT_ABANDONED_MAX:
                self.log(f"! 账号 [{uid8}] 本轮跳过：还有 {len(self._daily_chat_abandoned)} 条"
                         f"上几轮的工作线程没退出（都卡在网络上），先不再开新的，"
                         f"免得线程越堆越多；这个账号留到下一个时段")
                return False
            self._daily_chat_live[uid8] = {"uid": acc.uid, "started": time.time(),
                                           "budget": budget}
        self.log(f"检测到国际版账号 [{uid8}] 今日尚未活跃，执行每日活跃打卡对话...")
        outcome = {}
        done = threading.Event()

        def work():
            try:
                outcome["res"] = acc.daily_chat(trigger="scheduler")
            except Exception as exc:      # noqa: BLE001 - 记下来交给下面统一处理
                outcome["exc"] = exc
            finally:
                done.set()

        worker = threading.Thread(target=work, name=f"daily-chat-{uid8}", daemon=True)
        worker.start()
        try:
            finished = done.wait(wait) if wait else done.wait()
            if not finished:
                reclaimed = 0
                try:
                    reclaimed = acc.web_conversation_reclaim(0)
                except Exception:
                    pass
                self.log(f"! 账号 [{uid8}] 超过 {int(wait)}s 仍未返回（线程卡在网络上），"
                         f"已代为收尾 {reclaimed} 条网页会话，本轮放弃、留到下一个时段")
                with self._chat_lock():
                    self._daily_chat_abandoned.append(worker)
                self._record_daily_chat_hang(acc, wait, reclaimed)
                return False
            exc = outcome.get("exc")
            if exc is not None:
                self.log(f"! 账号 [{uid8}] 每日活跃对话异常: {exc}")
                return False
            res = outcome.get("res") or {}
        finally:
            with self._chat_lock():
                self._daily_chat_live.pop(uid8, None)
        if res.get("ok"):
            # 成功时也把网页通道那一轮的结果带上（completed：N 段输出），
            # 光看「成功」分不清是真跑完了还是只有桌面腿过了（issue #236）。
            self.log(f"✓ 账号 [{uid8}] 每日活跃对话成功: {res.get('msg')}")
            return True
        self.log(f"! 账号 [{uid8}] 每日活跃对话失败: {res.get('error') or res.get('msg')}")
        return False

    def _prune_abandoned_workers(self):
        """把已经结束的「被放弃线程」从列表里去掉（还活着的留着继续计数）。"""
        self._daily_chat_abandoned = [t for t in self._daily_chat_abandoned
                                      if t.is_alive()]

    def _record_daily_chat_hang(self, acc, wait, reclaimed):
        """给被放弃的账号补一条活动记录，免得面板上整天看不到这个账号的结论。"""
        try:
            import wb_activity
            wb_activity.record_attempt(
                acc, wb_activity.TASK_DAILY_CHAT, "scheduler",
                {"ok": False, "phase": "hang",
                 "error": "执行超过 %ds 仍未返回（线程卡在网络上），已代为收尾 %d 条网页会话"
                          % (int(wait), reclaimed)})
        except Exception:
            pass

    def _run_daily_chat_batch(self, accounts):
        """Run today's intl daily activity, honouring the concurrency setting.

        Every account is bounded by its own budget (wb_accounts), and the batch
        has a deadline of its own on top: a worker that somehow ignores the
        budget must not be able to hold the whole cycle — and with it the cn
        check-in — hostage the way the old serial loop did.

        Concurrency 1 keeps the historical one-account-at-a-time order with the
        1.5 s gap. Above that, workers are started with a small stagger so the
        first conversations do not hit the upstream in the same millisecond.
        """
        batch_lock = getattr(self, "_daily_chat_lock", None)
        acquired = True
        if batch_lock is not None:
            acquired = batch_lock.acquire(blocking=False)
            if not acquired:
                self.log("网页活跃批处理已在执行中，跳过重复并发派发")
                return 0
        try:
            return self._run_daily_chat_batch_locked(accounts)
        finally:
            if batch_lock is not None and acquired:
                batch_lock.release()

    def _run_daily_chat_batch_locked(self, accounts):
        concurrency = self._daily_chat_concurrency()
        budget = self._daily_chat_budget()
        deadline = None
        if budget > 0:
            waves = -(-len(accounts) // max(1, concurrency))   # ceil
            deadline = time.time() + waves * (budget + DAILY_CHAT_BATCH_SLACK)
        if concurrency <= 1 or len(accounts) <= 1:
            count = 0
            for acc in accounts:
                if deadline is not None and time.time() > deadline:
                    self.log("网页活跃本轮已到批次截止时间，剩余账号留到下一个时段")
                    break
                if self._run_one_daily_chat(acc):
                    count += 1
                if self._wait_interruptible(1.5):
                    break
            return count
        from concurrent.futures import (ThreadPoolExecutor, as_completed,
                                        TimeoutError as FutureTimeout)
        count = 0
        pool = ThreadPoolExecutor(max_workers=concurrency,
                                  thread_name_prefix="daily-chat")
        try:
            futures = {}
            for index, acc in enumerate(accounts):
                delay = min(index * 0.3, 2.0)
                futures[pool.submit(self._delayed_daily_chat, acc, delay)] = acc
            timeout = None if deadline is None else max(1.0, deadline - time.time())
            try:
                for future in as_completed(futures, timeout=timeout):
                    try:
                        if future.result():
                            count += 1
                    except Exception as exc:
                        acc = futures[future]
                        uid8 = acc.uid[:8] if acc.uid else "?"
                        self.log(f"! 账号 [{uid8}] 每日活跃并发执行异常: {exc}")
            except FutureTimeout:
                pending = [acc for future, acc in futures.items() if not future.done()]
                self.log("网页活跃本轮已到批次截止时间，%d 个账号留到下一个时段"
                         % len(pending))
                # 到点还挂着的大概率是卡在网络上：替它们把网页会话收尾，别让
                # 一条卡住的线程把活跃名额带走（收尾用本线程的连接，不受影响）。
                for acc in pending:
                    try:
                        acc.web_conversation_reclaim(0)
                    except Exception:
                        pass
        finally:
            # wait=False：卡住的 worker 不能把整轮巡检一起拖住（它自己的预算
            # 会结束它；这里只是不让 shutdown 去等）。
            pool.shutdown(wait=False)
        return count

    def _delayed_daily_chat(self, acc, delay):
        if delay and self._wait_interruptible(delay):
            return False
        return self._run_one_daily_chat(acc)

    def status(self):
        # 待触发的模型额度窗口：面板上要能看见「下一次到点是什么时候」，
        # 否则自动请求是个黑盒。读不到就当作没有，不影响状态接口本身。
        windows = []
        try:
            import wb_window_probe
            accounts_dir = getattr(self.pool, "dir", "") or ""
            windows = wb_window_probe.snapshot(accounts_dir)[:10]
        except Exception:
            windows = []
        # 主动查询队列：同样要让 periodicity 可见（下一次查哪个模型、还有多久）。
        scans = []
        try:
            import wb_quota_scan
            accounts_dir = getattr(self.pool, "dir", "") or ""
            scans = wb_quota_scan.snapshot(accounts_dir, limit=6)
        except Exception:
            scans = []
        def _hhmm(hours):
            return "/".join("%02d:00" % h for h in hours)

        with self._sched_lock():
            self._reload_schedule()
            checkin = _hhmm(self.checkin_hours)
            travel = _hhmm(self.travel_hours)
            keepalive = _hhmm(self.keepalive_hours)
            cat = _hhmm(self.cat_hours)
            next_run = self.next_run_time or "待调度"
            daily_chat = self._daily_chat_status()
            slot = self.cn_rewards_state.get("time", "")
            checkin_time = f"{slot} (UTC+8)" if "checkin" in self.cn_rewards_tasks else checkin
            travel_time = (f"{slot} (UTC+8) / 21:00 (UTC+8) 补领"
                           if "travel" in self.cn_rewards_tasks else travel)
            mode = "每日随机时段" if self.cn_rewards_tasks else "整点排程"
        mode_cn = ("%s (签到 %s · 猫猫旅行 %s · 每日活跃上报 · "
                   "Token保活 %s · 夜猫 %s) + 模型额度窗口探针"
                   % (mode, checkin_time, travel_time, keepalive, cat))
        mode_intl = ("账号 Token 自动保活与凭证常驻 (每日 %s 集中巡检) "
                     "+ 模型额度窗口探针" % keepalive)
        return {
            "enabled": self.enabled,
            "mode": mode_cn,
            "mode_cn": mode_cn,
            "mode_intl": mode_intl,
            "last_run_time": self.last_run_time or "尚未运行",
            "next_run_time": next_run,
            "cn_rewards_slot": slot,
            "windows": windows,
            "quota_scans": scans,
            # 国际版每日活跃的排程与现场：面板「任务与福利」页的状态块读这几项。
            "daily_chat": daily_chat,
            "logs": self.logs[-20:],
        }

    def _daily_chat_status(self):
        """网页活跃的生效时段、下一个时段与正在跑的账号。"""
        now = time.time()
        live = []
        with self._chat_lock():
            live_items = list(self._daily_chat_live.items())
            abandoned_count = len(self._daily_chat_abandoned)
        for uid8, item in live_items:
            budget = item.get("budget") or 0
            elapsed = int(now - (item.get("started") or now))
            live.append({"uid8": uid8, "uid": item.get("uid") or "",
                         "elapsed_s": elapsed, "budget_s": budget,
                         "remaining_s": max(0, budget - elapsed) if budget else None})
        today = time.strftime("%Y-%m-%d")
        done_slots = sorted(self._daily_chat_done.get(today) or [])
        upcoming = [slot for slot in self.daily_chat_times if slot not in done_slots]
        return {
            "times": list(self.daily_chat_times),
            "random": bool(getattr(self, "daily_chat_random_slots", False)),
            "done_slots": done_slots,
            "next_slot": upcoming[0] if upcoming else "",
            "live": live,
            "budget_s": self._daily_chat_budget(),
            "abandoned": abandoned_count,
        }

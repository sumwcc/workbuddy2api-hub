# -*- coding: utf-8 -*-
"""华为云 CodeArts（盘古助手/码道）原生客户端与账号池。

这是单进程版本：wb-hub 直接完成 OAuth 登录、token 续期、账号轮转、模型发现、
聊天 SSE 与签到，不再依赖独立的 codearts2api 服务。

协议来源：codearts2api 的 Go 实现与 `docs/reverse-engineering.md`。关键点：

- 聊天：`POST https://snap-access.cn-north-4.myhuaweicloud.com/api/v2/chat/completions`
  `x-auth-token` + 华为云 AK/SK `SDK-HMAC-SHA256` 签名；`stream=true`。
- 登录：华为云 CodeArts OAuth2（PKCE + DPoP）→ `sts.cn-north-4/v1/oauth2/tokens`
  换 STS 临时 AK/SK + security_token；refresh_token 与 client_id、DPoP 公钥绑定。
- 模型：agent-center / builtin / 限时福利三路合并，福利模型聊天时加
  `maas_type: benefit`。
- 签到：`/v1/ops/delivery|claim|confirm`，`Agent-Type: PromptCenter`。

依赖：Python 3.9+ 标准库；密码学原语在 `wb_codearts_crypto.py`。
"""

import atexit
from collections import OrderedDict, deque
import contextlib
try:
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX fallback
    fcntl = None
import hashlib
import http.client
import io
import json
import math
import os
import re
import secrets
import socket
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

import wb_accounts
import wb_settings
import wb_time
import wb_upstream_pool
import wb_codearts_crypto as crypto

# ---------------------------------------------------------------------------
# 常量
# ---------------------------------------------------------------------------

SNAP_HOST = os.environ.get("WB_CODEARTS_SNAP_HOST") or \
    "https://snap-access.cn-north-4.myhuaweicloud.com"
SNAP_MANAGER = os.environ.get("WB_CODEARTS_SNAP_MANAGER") or \
    SNAP_HOST + "/snap-manager"
PORTAL_HOST = os.environ.get("WB_CODEARTS_PORTAL_HOST") or \
    "https://codearts.huaweicloud.com/portal"
STS_HOST = os.environ.get("WB_CODEARTS_STS_HOST") or \
    "https://sts.cn-north-4.myhuaweicloud.com"
BENEFIT_HOST = os.environ.get("WB_CODEARTS_BENEFIT_HOST") or \
    "https://opengw.developer.huaweicloud.com"

CLIENT_ID = "codearts-agent"
PLUGIN_NAME = "snap_AIIDE"
PLUGIN_VERSION = "5.2.0"
CODEARTS_USER_AGENT = (
    str(os.environ.get("WB_CODEARTS_USER_AGENT") or "").strip()
    or "codearts/1.0.0-1147257973136832"
)
REDIRECT_PATH = "/oauth/callback"

EP_CHAT = "/api/v2/chat/completions"
EP_OAUTH_TOKENS = "/v1/oauth2/tokens"
EP_LOGIN_TICKET = "/v1/login/ticket"
EP_MODEL_BUILTIN = "/v1/model/builtin"
EP_AGENT_LIST = "/v1/agent-center/agents/useragents"
EP_AGENT_DETAIL = "/v1/agent-center/agents/detail"
EP_BENEFIT_CONFIG = "/api/v1/gateway/config"
EP_BENEFIT_CLAIM = "/api/v1/benefit/claim"
EP_CREDIT_DELIVERY = "/v1/ops/delivery"
EP_CREDIT_CLAIM = "/v1/ops/claim"
EP_CREDIT_CONFIRM = "/v1/ops/confirm"
EP_PACKAGE_INFO = "/v1/statistics/plugin"

#: 积分活动里「签到」的判据。控制台上的「每日签到赢100积分」是一条
#: `USER_LOGIN` / `triggerEvent=user.login` 的 MANUAL_CLAIM 活动，
#: 但 campaignId 每换季都会变（2026-10 是 34），所以按类型挑，不按 id 硬编码。
#: 1 / 4 是历史 id（4 是「新用户注册送 4000 积分」），留着兼容老账号。
CHECKIN_CAMPAIGN_IDS = (1, 4)
CHECKIN_CAMPAIGN_TYPES = ("USER_LOGIN",)

HEADER_MAAS_TYPE = "maas_type"
MAAS_BENEFIT = "benefit"

#: 冷启动种子：首次发现前也能列出/路由福利模型（已移除下线的 0731/0813）。
SEED_BENEFIT_MODELS = (
    "glm-5.3-flash",
)
SEED_KNOWN_MODELS = (
    "GLM-5.2", "GLM-5.2-ArkTS-SPARK", "GLM-5.1", "GLM-4.7",
    "OpenPangu-2.0-Pro", "OpenPangu-2.0-Flash",
    "Qwen3-VL-235B", "Qwen3.5-397B-A17B-VL", "Qwen3.6-27B-VL",
)
SEED_MODELS = tuple(SEED_KNOWN_MODELS) + tuple(SEED_BENEFIT_MODELS)

#: 模型目录缓存 1 小时；失败时保留上一轮。
CATALOG_TTL = 3600.0
#: 单个账号的模型发现最短间隔（避免每次 /v1/models 都打三路上游）。
CATALOG_MIN_INTERVAL = 60.0
#: 错误阈值与冷却。
ERR_THRESHOLD = 3
ERR_COOLDOWN = 600.0
SOFT_COOLDOWN = 60.0
MODEL_ERROR_COOLDOWN = 600.0
EXPIRING_WINDOW_DAYS_DEFAULT = 7
LEARNED_BENEFIT_MAX = 64
#: 聊天接口 401/403（如华为云网关短暂 decrypt token fail）软冷却时长；
#: 只有 refresh_token 真作废才永久停用。
AUTH_RETRY_COOLDOWN = 60.0
#: 同一账号强刷最小间隔，防网关全网抖动时短时间反复消耗 refresh_token。
FORCE_REFRESH_MIN_AGE = 60.0
#: 单请求跨号换号上限，防止短暂全网 401 在几秒内扫光所有健康账号。
MAX_OPEN_ATTEMPTS = 5
#: 积分耗尽不是瞬时错误：账号需要等用户补积分或活动到账，60 秒后重试
#: 只会把同一个 400 再打一遍。给它一个更长的可恢复冷却，仍会自然解冻。
CREDIT_COOLDOWN = 600.0
#: 并发名额满时的最长等待（秒）。单账号并发上限默认 1，而客户端常常在同一
#: 瞬间发出第二个请求（DSH 的自动标题请求就与首轮请求同时到达）。旧实现只
#: 等约 100ms 就回「没有可用的 CodeArts 账号」，把一次几百毫秒的正常排队
#: 说成了账号缺失，客户端把它当成配置错误、不会重试。这里改为在名额释放
#: 前排队等待，等不到再回可重试的 429。10s 足够覆盖标题请求那 1~2s 的
#: 占用；真被长请求占着时，继续等 20s 也未必能等到，不如早点回 429 让
#: 客户端按退避重试。
BUSY_WAIT_SECONDS = 10.0
#: token 提前刷新窗口。
REFRESH_SKEW = 1800.0
#: OAuth 会话 TTL。
OAUTH_TTL = 600.0
#: 错误体读取上限。
ERROR_BODY_MAX = 256 * 1024
#: CodeArts 独立核心池默认值（与 WorkBuddy 的 10×10 隔离）。
CORE_POOL_SIZE_DEFAULT = 10
CORE_MAX_SESSIONS_DEFAULT = 3
CORE_SESSION_TTL_DEFAULT = 30
#: 积分快照持久化节流阈值（避免每次请求都在热路径全量写 state.json）。
CREDITS_CACHE_MIN_INTERVAL = 300.0
CREDITS_CACHE_MIN_DELTA = 10.0
#: 积分内存高水位的最长复用窗口（秒）；超期后重新从上游校准一次基线。
CREDIT_BASELINE_TTL = 300.0

DEFAULTS = {
    "enabled": False,
    "timeout_seconds": 30.0,
    "stream_timeout_seconds": 600.0,
    "models_ttl_seconds": 300.0,
    "max_concurrent": 1,
    "busy_wait_seconds": BUSY_WAIT_SECONDS,
    "benefit_auto_claim": True,
    "credits_auto_claim": True,
    "upstream_max_body_mb": 10,
    "core_pool_size": CORE_POOL_SIZE_DEFAULT,
    "core_max_sessions": CORE_MAX_SESSIONS_DEFAULT,
    "core_session_ttl_minutes": CORE_SESSION_TTL_DEFAULT,
    "reserve_credits": 0.0,
}

_LEARNED_BENEFIT_LOCK = threading.Lock()
_LEARNED_BENEFIT_MODELS = OrderedDict()


def _learned_benefit_has(model):
    key = str(model or "").strip().lower()
    if not key:
        return False
    with _LEARNED_BENEFIT_LOCK:
        if key in _LEARNED_BENEFIT_MODELS:
            _LEARNED_BENEFIT_MODELS.move_to_end(key)
            return True
        return False


def _mark_benefit_learned(model):
    key = str(model or "").strip().lower()
    if not key:
        return
    with _LEARNED_BENEFIT_LOCK:
        _LEARNED_BENEFIT_MODELS[key] = True
        _LEARNED_BENEFIT_MODELS.move_to_end(key)
        while len(_LEARNED_BENEFIT_MODELS) > LEARNED_BENEFIT_MAX:
            _LEARNED_BENEFIT_MODELS.popitem(last=False)


def _unmark_benefit_learned(model):
    key = str(model or "").strip().lower()
    if not key:
        return
    with _LEARNED_BENEFIT_LOCK:
        _LEARNED_BENEFIT_MODELS.pop(key, None)


def _reset_benefit_learned():
    with _LEARNED_BENEFIT_LOCK:
        _LEARNED_BENEFIT_MODELS.clear()

#: Verified with the upstream validation error: reasoning_effort must be one of
#: none/low/medium/high/xhigh/max. `minimal` is accepted but not in that list;
#: `auto` is rejected.
REASONING_EFFORTS = {
    "deepseek-v4.1-flash": ["none", "low", "medium", "high", "xhigh", "max"],
    "deepseek-v4.1-flash-1017": ["none", "low", "medium", "high",
                                 "xhigh", "max"],
    # Verified from the upstream validation message for the GLM backend.
    "glm-5.2": ["none", "minimal", "low", "medium", "high", "xhigh", "max"],
    "glm-5.2-sft-harmony": ["none", "minimal", "low", "medium", "high",
                            "xhigh", "max"],
    "glm-5.3": ["none", "minimal", "low", "medium", "high", "xhigh", "max"],
    # Always-thinking model: upstream explicitly says only low/high/max.
    "glm-5.3-flash": ["low", "high", "max"],
}

#: The upstream rejects an output-token request above the model's advertised
#: limit with "The request param is invalid" instead of clamping it. When the
#: catalogue has no limit (discovery failed), 65536 is the conservative cap
#: verified for the CodeArts chat models.
DEFAULT_MAX_OUTPUT_TOKENS = 65536


def _requested_effort(payload):
    """Resolve the client's reasoning level under every common spelling."""
    if not isinstance(payload, dict):
        return ""
    effort = payload.get("reasoning_effort")
    if effort is None:
        effort = payload.get("reasoningEffort")
    if effort is not None:
        return str(effort).strip().lower()
    thinking = payload.get("thinking")
    if isinstance(thinking, dict):
        kind = str(thinking.get("type") or "").strip().lower()
        if kind == "disabled":
            return "none"
        if kind == "enabled":
            return "high"
    if "enable_thinking" in payload:
        return "high" if payload.get("enable_thinking") else "none"
    return ""

_LOCK = threading.RLock()


# ---------------------------------------------------------------------------
# 异常
# ---------------------------------------------------------------------------

class CodeArtsError(Exception):
    def __init__(self, message, status=None, code=None):
        super(CodeArtsError, self).__init__(message)
        self.status = status
        self.code = code


class CodeArtsUnavailable(CodeArtsError):
    pass


class CodeArtsBusy(CodeArtsUnavailable):
    """池里还有健康账号，只是并发名额暂时被别的请求占满。

    与「一个账号都没有」必须分开：前者等一会儿就好，后者要用户去账号页
    添加账号。客户端对两者的处理也不同（重试 vs 报配置错误）。
    """
    pass


class CodeArtsAuthError(CodeArtsError):
    def __init__(self, message, status=None, code=None, permanent=False):
        super(CodeArtsAuthError, self).__init__(message, status=status, code=code)
        self.permanent = bool(permanent)


class CodeArtsBadRequest(CodeArtsError):
    pass


class CodeArtsPayloadTooLarge(CodeArtsBadRequest):
    """出站请求体超过上游硬上限时提前拦截，回 520 不冷却账号。"""
    pass


class CodeArtsNotFound(CodeArtsError):
    pass


class CodeArtsConflict(CodeArtsError):
    pass


class CodeArtsUpstreamError(CodeArtsError):
    """上游 HTTP 200 但 SSE 内嵌业务错误（排队/TPM/模型未注册等）。"""
    pass


class CodeArtsModelError(CodeArtsUpstreamError):
    """单账号单模型级权限/注册错误（TM.000010051 / 002002009），只隔离该模型。"""
    pass


class CodeArtsServerError(CodeArtsError):
    """上游 HTTP 5xx（如 504 Backend timeout / 502 / 503）。

    与业务错误分开：这是「上游后端临时超时/过载」，不是账号问题、也不该给账号
    打冷却；网关应把它如实透传为对应 5xx（如 504），并可做一次退避重试。
    携带 account_uid 便于用量行归因。
    """
    def __init__(self, message, status=502, code=None, account_uid=None, retryable=True):
        super(CodeArtsServerError, self).__init__(message, status=status, code=code)
        try:
            self.http_status = int(status or 502)
        except (TypeError, ValueError):
            self.http_status = 502
        self.account_uid = account_uid
        self.retryable = bool(retryable)


class CodeArtsGatewayTimeout(CodeArtsServerError):
    """网关瞬态超时（504 APIG.0203 / Backend timeout），不冷却账号。"""
    def __init__(self, message, status=504, code=None, account_uid=None, retryable=True):
        super(CodeArtsGatewayTimeout, self).__init__(
            message, status=status or 504, code=code,
            account_uid=account_uid, retryable=retryable,
        )


# ---------------------------------------------------------------------------
# 配置
# ---------------------------------------------------------------------------

def _positive_float(value, default, low, high):
    if isinstance(value, bool):
        return float(default)
    try:
        out = float(value)
    except (TypeError, ValueError):
        return float(default)
    if math.isnan(out) or math.isinf(out):
        return float(default)
    return min(max(out, float(low)), float(high))


def _positive_int(value, default, low, high):
    if isinstance(value, bool):
        return int(default)
    try:
        out = int(value)
    except (TypeError, ValueError, OverflowError):
        return int(default)
    return min(max(out, int(low)), int(high))


def _clamp_config_fields(raw):
    """收敛 CodeArts 配置字典，确保 load/save 使用完全一致的边界。"""
    return {
        "enabled": raw.get("enabled") is True,
        "timeout_seconds": _positive_float(
            raw.get("timeout_seconds"), DEFAULTS["timeout_seconds"], 1.0, 600.0),
        "stream_timeout_seconds": _positive_float(
            raw.get("stream_timeout_seconds"),
            DEFAULTS["stream_timeout_seconds"], 1.0, 3600.0),
        "models_ttl_seconds": _positive_float(
            raw.get("models_ttl_seconds"), DEFAULTS["models_ttl_seconds"],
            60.0, 86400.0),
        "max_concurrent": _positive_int(
            raw.get("max_concurrent"), DEFAULTS["max_concurrent"], 1, 20),
        "busy_wait_seconds": _positive_float(
            raw.get("busy_wait_seconds"), DEFAULTS["busy_wait_seconds"],
            0.0, 120.0),
        "benefit_auto_claim": raw.get("benefit_auto_claim", True) is not False,
        "credits_auto_claim": raw.get("credits_auto_claim", DEFAULTS["credits_auto_claim"]) is not False,
        "upstream_max_body_mb": _positive_int(
            raw.get("upstream_max_body_mb"), DEFAULTS["upstream_max_body_mb"], 1, 64),
        "core_pool_size": _positive_int(
            raw.get("core_pool_size"), DEFAULTS["core_pool_size"], 0, 50),
        "core_max_sessions": _positive_int(
            raw.get("core_max_sessions"), DEFAULTS["core_max_sessions"], 0, 100),
        "core_session_ttl_minutes": _positive_int(
            raw.get("core_session_ttl_minutes"),
            DEFAULTS["core_session_ttl_minutes"], 1, 1440),
        "reserve_credits": _positive_float(
            raw.get("reserve_credits"), DEFAULTS["reserve_credits"],
            0.0, 1000000.0),
    }


def load_config(accounts_dir):
    """读取并收敛 CodeArts 配置；非法值回落默认，不阻塞网关启动。"""
    raw = wb_settings.load(accounts_dir).get("codearts")
    if not isinstance(raw, dict):
        raw = {}
    out = _clamp_config_fields(raw)
    out["accounts_dir"] = accounts_dir
    return out


def save_config(accounts_dir, patch):
    """保存配置；返回完整配置。非法值抛 ValueError。

    整段读-改-写必须在 `_LOCK` 内完成。只靠 `wb_settings.save()` 内部那把锁
    是不够的——它只保护「写」这一步，`load_config()` 读到的旧值到
    `wb_settings.save()` 落盘之间有一个窗口。面板连续点两次保存、或者两个
    浏览器同时保存时，后一次会用「读到旧值 + 自己那一项」覆盖掉前一次刚写
    进去的另一项，且双方都拿到 200，没有任何报错。

    锁序：这里持有 `_LOCK` 时会调用 `wb_settings.load/save`，它们各自持
    `wb_settings._lock`。反向（`wb_settings` 持锁时调 `wb_codearts`）不存在，
    见 `wb_settings.set_codearts_config()` —— 它只做转发，不持锁。所以
    `_LOCK -> wb_settings._lock` 是唯一的获取顺序，不会死锁。
    """
    if not isinstance(patch, dict):
        raise ValueError("codearts settings must be an object")
    with _LOCK:
        current = load_config(accounts_dir)
        merged = dict(current)
        for key in DEFAULTS:
            if key in patch:
                merged[key] = patch[key]
        cleaned = _clamp_config_fields(merged)
        # 重新读 settings：`load_config` 只返回收敛后的 codearts 段，写回去要
        # 保留其它段（api_keys / realm / 媒体配置…），所以必须拿整份再合并。
        data = wb_settings.load(accounts_dir)
        data["codearts"] = {k: cleaned[k] for k in DEFAULTS}
        wb_settings.save(accounts_dir, data)
        result = load_config(accounts_dir)
    _sync_live_pool_config(accounts_dir, result)
    return result


def configured(accounts_dir):
    return load_config(accounts_dir)["enabled"]


def masked_config(accounts_dir):
    cfg = load_config(accounts_dir)
    pool = pool_for(accounts_dir)
    out = {k: v for k, v in cfg.items() if k != "accounts_dir"}
    out["configured"] = bool(cfg["enabled"])
    out["accounts"] = len(pool.accounts) if pool else 0
    out["healthy"] = pool.stats()["healthy"] if pool else 0
    return out


# ---------------------------------------------------------------------------
# 账号文件与状态
# ---------------------------------------------------------------------------

def accounts_path(accounts_dir):
    return os.path.join(accounts_dir, "codearts")


def _auth_filename(uid):
    safe = str(uid or "").replace(os.sep, "_").replace("/", "_")
    return "codearts-%s.json" % (safe or "unknown")


def _atomic_write(path, payload):
    folder = os.path.dirname(path) or "."
    os.makedirs(folder, exist_ok=True)
    fd, tmp = tempfile.mkstemp(
        prefix=os.path.basename(path) + ".", suffix=".tmp", dir=folder)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, indent=2)
        os.replace(tmp, path)
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def load_auths(accounts_dir):
    """读取 accounts/codearts/codearts-*.json。"""
    folder = accounts_path(accounts_dir)
    out = []
    try:
        names = sorted(os.listdir(folder))
    except OSError:
        return out
    for name in names:
        if not name.startswith("codearts-") or not name.endswith(".json"):
            continue
        path = os.path.join(folder, name)
        try:
            with open(path, encoding="utf-8") as fh:
                data = json.load(fh)
        except Exception:
            continue
        if not isinstance(data, dict):
            continue
        if not data.get("user_id") or not (data.get("cloud_dragon_token") or data.get("refresh_token")):
            continue
        data["_path"] = path
        out.append(data)
    return out


def load_auth_file(accounts_dir, uid):
    """按 uid 从磁盘读取最新一条凭证文件，用于跨进程续期防重刷。"""
    if not accounts_dir or not uid:
        return None
    path = os.path.join(accounts_path(accounts_dir), _auth_filename(uid))
    try:
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
    except Exception:
        return None
    if not isinstance(data, dict) or not data.get("user_id"):
        return None
    data["_path"] = path
    return data


@contextlib.contextmanager
def _account_file_lock(accounts_dir, uid):
    """同账号跨进程独占文件锁，防止蓝绿重叠/多进程同时消耗一次性 refresh_token。"""
    if fcntl is None or not accounts_dir or not uid:
        yield
        return
    folder = accounts_path(accounts_dir)
    os.makedirs(folder, exist_ok=True)
    safe = str(uid or "").replace(os.sep, "_").replace("/", "_") or "unknown"
    lock_path = os.path.join(folder, ".refresh-%s.lock" % safe)
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        except Exception:
            pass
        os.close(fd)


def save_auth(accounts_dir, auth):
    path = auth.get("_path") or os.path.join(
        accounts_path(accounts_dir), _auth_filename(auth.get("user_id")))
    auth = dict(auth)
    auth.pop("_path", None)
    _atomic_write(path, auth)
    auth["_path"] = path
    return auth


def delete_auth(accounts_dir, uid):
    path = os.path.join(accounts_path(accounts_dir), _auth_filename(uid))
    try:
        os.remove(path)
        return True
    except FileNotFoundError:
        return False


def _parse_expiration(value):
    text = str(value or "").strip()
    if not text:
        return 0.0
    text = text.replace("Z", "+00:00")
    try:
        import datetime
        return datetime.datetime.fromisoformat(text).timestamp()
    except Exception:
        return 0.0


def _fmt_duration(seconds):
    seconds = int(max(0, seconds))
    hours, rest = divmod(seconds, 3600)
    minutes, _ = divmod(rest, 60)
    if hours:
        return "%dh%dm" % (hours, minutes)
    return "%dm" % minutes


# ---------------------------------------------------------------------------
# 账号
# ---------------------------------------------------------------------------

class CodeArtsAccount(object):
    """一个华为云 CodeArts 账号；也是 wb-hub 回程处理器需要的账号表面。"""

    uid = ""
    realm = "codearts"
    product = "codearts"
    proxy = None
    chat_path = EP_CHAT

    def __init__(self, auth, pool):
        self.auth = dict(auth)
        self.pool = pool
        self.uid = str(auth.get("user_id") or "")
        self.name = self.uid
        self.nickname = str(auth.get("user_name") or self.uid)
        # proxy_slot is the persisted binding; proxy is the runtime URL that
        # CodeArtsPool.apply_proxy_slots() derives from the current settings.
        self.proxy_slot = str(auth.get("proxySlot") or "").strip()
        self.proxy = ""
        self.disabled = False
        self.disabled_reason = ""
        # 面板手动停用是独立于上游健康状态的操作员意图。token 刷新、
        # OAuth 重新登录和 note_error 都不能隐式把它清掉；只有 enable() 可以。
        self.manual_disabled = False
        self.cool_until = 0.0
        self.err_count = 0
        self.last_error = ""
        self.model_cooldowns = {}
        self.active_concurrent = 0
        self.max_concurrent = pool.config.get("max_concurrent", 1)
        self.last_used = 0.0
        self.models = []
        self.model_benefit = {}
        self.models_fetched_at = 0.0
        self._models_refreshing = False
        self._models_generation = 0
        self._models_last_attempt_at = 0.0
        self.checkin = None
        self.note = ""
        self.tasks_enabled = True
        self.info = None
        self.info_fetched_at = 0.0
        # 轻量积分快照缓存（独立于 info，避免冷启动伪造完整账户语义）
        self.credits_cache = None
        self._credits_persisted_remain = None
        self._credits_persisted_at = 0.0
        self._lock = threading.RLock()
        self._refresh_lock = threading.Lock()
        self._models_lock = threading.Lock()
        self._models_fetch_lock = threading.Lock()
        self._info_lock = threading.Lock()
        # Credit accounting samples the account's cumulative "used" counter
        # before and after a request. Serialize only those two short lookups,
        # never the chat stream itself. `_credit_settled_used` is the account
        # wide high-water mark: overlapping requests may observe the same
        # cumulative value, but only the first settlement may claim that delta.
        # `_credit_explicit_pending` keeps a credit value returned directly by
        # an upstream response from being counted again in the next delta.
        self._credit_sample_lock = threading.RLock()
        self._credit_state_lock = threading.Lock()
        self._credit_settled_used = None
        self._credit_settled_at = 0.0
        self._credit_explicit_pending = 0.0
        self._credit_inflight = 0
        self._credit_rollback_peak = None
        self._credit_rollback_at = 0.0
        self._credit_rollback_end_date = ""
        self._credit_last_end_date = ""

    def chat_base_url(self):
        return SNAP_HOST

    def model_disabled(self, mid, now=None):
        """Return True if ``mid`` is currently in per-account model cooldown."""
        raw = str(mid or "").strip().lower()
        if not raw:
            return False
        canon = _canonical_model_key(raw)
        if not canon:
            return False
        now = time.time() if now is None else now
        with self._lock:
            until = float(self.model_cooldowns.get(canon) or 0.0)
            if until <= now:
                self.model_cooldowns.pop(canon, None)
                return False
            return True

    def note_model_error(self, mid, cooldown=MODEL_ERROR_COOLDOWN):
        """Put a single model in cooldown on this account without cooling the whole account."""
        raw = str(mid or "").strip().lower()
        if not raw:
            return
        canon = _canonical_model_key(raw)
        if not canon:
            return
        until = time.time() + max(1.0, float(cooldown or MODEL_ERROR_COOLDOWN))
        with self._lock:
            self.model_cooldowns[canon] = until

    def clear_model_cooldown(self, mid=None):
        """Clear one model's cooldown, or all model cooldowns when ``mid`` is None."""
        with self._lock:
            if mid is None:
                if not self.model_cooldowns:
                    return False
                self.model_cooldowns.clear()
                return True
            raw = str(mid or "").strip().lower()
            canon = _canonical_model_key(raw) if raw else ""
            if canon and canon in self.model_cooldowns:
                self.model_cooldowns.pop(canon, None)
                return True
            return False

    def _snapshot_model_cooldowns(self):
        with self._lock:
            return dict(self.model_cooldowns)

    def is_cli_identity(self):
        return False

    # ---- 凭证 ----
    def credential(self):
        return {
            "access_key_id": self.auth.get("access_key_id") or "",
            "secret_access_key": self.auth.get("secret_access_key") or "",
            "security_token": self.auth.get("cloud_dragon_token") or "",
        }

    def expires_at(self):
        return _parse_expiration(self.auth.get("expiration"))

    def token_remaining(self):
        exp = self.expires_at()
        if not exp:
            return 0
        return max(0, exp - time.time())

    def _missing_sts(self):
        return not (
            self.auth.get("cloud_dragon_token")
            and self.auth.get("access_key_id")
            and self.auth.get("secret_access_key")
        )

    def expired(self):
        if self._missing_sts():
            return True
        exp = self.expires_at()
        return bool(exp and exp <= time.time())

    def expiring_soon(self, skew=REFRESH_SKEW):
        if self._missing_sts():
            return True
        exp = self.expires_at()
        return bool(exp and exp - time.time() <= skew)

    def update_auth(self, token):
        creds = token.get("credentials") or {}
        next_rt = token.get("refresh_token") or self.auth.get("refresh_token") or ""
        next_cid = (
            token.get("client_id")
            or client_id_from_refresh_token(next_rt)
            or self.auth.get("client_id")
            or CLIENT_ID
        )
        self.auth.update({
            "user_id": token.get("user_id") or self.uid,
            "user_name": token.get("user_name") or self.nickname,
            "domain_id": token.get("domain_id") or self.auth.get("domain_id") or "",
            "cloud_dragon_token": creds.get("security_token") or "",
            "access_key_id": creds.get("access_key_id") or "",
            "secret_access_key": creds.get("secret_access_key") or "",
            "expiration": creds.get("expiration") or "",
            "refresh_token": next_rt,
            "client_id": next_cid,
            "updated_at": int(time.time()),
        })
        self.auth = save_auth(self.pool.accounts_dir, self.auth)
        if not self.manual_disabled:
            self.disabled = False
            self.disabled_reason = ""
            self.last_error = ""

    def known_remain(self):
        """Return known remaining package credits, falling back to cached snapshot."""
        info_total = ((self.info or {}).get("credits") or {}).get("total")
        if isinstance(info_total, dict) and info_total.get("remain") is not None:
            try:
                return float(info_total["remain"])
            except (TypeError, ValueError):
                pass
        cached = self.credits_cache
        if isinstance(cached, dict) and cached.get("remain") is not None:
            try:
                return float(cached["remain"])
            except (TypeError, ValueError):
                pass
        return None

    def known_expiring(self):
        """Return known credits expiring soon from account info or snapshot cache."""
        info_total = ((self.info or {}).get("credits") or {}).get("total")
        if isinstance(info_total, dict) and info_total.get("expiring") is not None:
            try:
                return float(info_total["expiring"])
            except (TypeError, ValueError):
                pass
        cached = self.credits_cache
        if isinstance(cached, dict) and cached.get("expiring") is not None:
            try:
                return float(cached["expiring"])
            except (TypeError, ValueError):
                pass
        return None

    def package_end_ts(self):
        """Return package end timestamp (UTC+8 end-of-day for bare YYYY-MM-DD)."""
        raw = (
            (self.info or {}).get("end_date")
            or (self.credits_cache.get("end_date") if isinstance(self.credits_cache, dict) else "")
            or ""
        )
        text = str(raw).strip()
        if not text:
            return None
        # Bare YYYY-MM-DD must be checked BEFORE _parse_expiration(), because Python 3.11+
        # datetime.fromisoformat("YYYY-MM-DD") returns midnight 00:00:00 instead of 23:59:59+08:00.
        try:
            import datetime
            tz_bj = datetime.timezone(datetime.timedelta(hours=8))
            if len(text) == 10 and text[4] == "-" and text[7] == "-":
                day = datetime.date.fromisoformat(text)
                return datetime.datetime(
                    day.year, day.month, day.day, 23, 59, 59, tzinfo=tz_bj).timestamp()
            dt = datetime.datetime.fromisoformat(text.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=tz_bj)
            return dt.timestamp()
        except Exception:
            ts = _parse_expiration(text)
            return ts if ts else None

    # ---- 状态快照 ----
    def view(self):
        now = time.time()
        with self._lock:
            disabled = bool(self.disabled)
            disabled_reason = self.disabled_reason
            cool_until = float(self.cool_until or 0.0)
            err_count = int(self.err_count or 0)
            last_error = self.last_error
            active_concurrent = int(self.active_concurrent or 0)
            max_concurrent = int(self.max_concurrent or 0)
            proxy_slot = self.proxy_slot
            proxy = self.proxy
            note = self.note
            tasks_enabled = bool(self.tasks_enabled)
            checkin = self.checkin
            info = self.info or {}
            cached = dict(self.credits_cache) if isinstance(self.credits_cache, dict) else {}
            model_snap = dict(self.model_cooldowns)
            has_rt = bool(str(self.auth.get("refresh_token") or "").strip())
            token_exp_ts = _parse_expiration(self.auth.get("expiration"))
            token_rem_secs = self.token_remaining()
            token_is_expired = self.expired()
        cooling = (not disabled) and now < cool_until
        reason = disabled_reason or last_error
        credit_total = ((info.get("credits") or {}).get("total") or {})
        credits = None
        if credit_total:
            credits = {
                "remain": float(credit_total.get("remain") or 0),
                "amount": float(credit_total.get("amount") or 0),
                "used": float(credit_total.get("used") or 0),
                "expiring": float(credit_total.get("expiring") or 0),
                "unit": "credit",
                "package": info.get("package_name") or "",
                "end_date": info.get("end_date") or "",
            }
        elif cached and cached.get("remain") is not None:
            credits = {
                "remain": float(cached.get("remain") or 0),
                "amount": float(cached.get("amount") or 0),
                "used": float(cached.get("used") or 0),
                "expiring": float(cached.get("expiring") or 0),
                "unit": "credit",
                "package": str(cached.get("package") or ""),
                "end_date": str(cached.get("end_date") or ""),
            }
        cooldown_for = int(max(1, cool_until - now)) if cooling else 0
        cool_until_ts = cool_until if cooling else 0.0
        last_cool_until_ts = (
            cool_until
            if ((not disabled) and (not cooling) and cool_until > 0
                and cool_until <= now and err_count == 0)
            else 0.0
        )
        recovered_at = (
            wb_time.strftime("%Y-%m-%dT%H:%M:%S", wb_time.localtime(cool_until))
            if last_cool_until_ts else ""
        )
        model_cooldowns = {}
        model_cooldown_list = []
        for k, v in sorted(model_snap.items()):
            if v > now:
                rem_s = int(max(1, v - now))
                model_cooldowns[k] = rem_s
                model_cooldown_list.append({
                    "model": k,
                    "remaining": rem_s,
                    "expires_at": float(v),
                })
        end_ts = self.package_end_ts()
        if isinstance(credits, dict) and end_ts is not None:
            credits["days_left"] = round((end_ts - now) / 86400.0, 2)
        reserve_blocked = bool(
            (not disabled) and self.pool is not None
            and self.pool._reserve_blocked(self, "")
        )
        token_expired = bool(token_is_expired and not has_rt)
        return {
            "name": self.name,
            "uid": self.uid,
            "nickname": self.nickname,
            "user_name": self.nickname,
            "default_model": "",
            "credits": credits,
            "package": info.get("package_name") or str(cached.get("package") or ""),
            "checkin": checkin,
            "disabled": disabled,
            "cooling": cooling,
            "cooldown_for": cooldown_for,
            "cool_until_ts": cool_until_ts,
            "last_cool_until_ts": last_cool_until_ts,
            "recovered_at": recovered_at,
            "until": (wb_time.strftime("%Y-%m-%dT%H:%M:%S", wb_time.localtime(cool_until))
                      if cooling else ""),
            "err_count": err_count,
            "err_threshold": ERR_THRESHOLD,
            "reserve_blocked": reserve_blocked,
            "token_expired": token_expired,
            "reason": reason,
            "last_error": last_error,
            "active_concurrent": active_concurrent,
            "max_concurrent": max_concurrent,
            "token_remaining": _fmt_duration(token_rem_secs),
            "expires_at": (wb_time.strftime("%Y-%m-%dT%H:%M:%S",
                                            wb_time.localtime(token_exp_ts))
                           if token_exp_ts else ""),
            "models": len(self.models),
            "model_cooldowns": model_cooldowns,
            "model_cooldown_list": model_cooldown_list,
            "proxy_slot": proxy_slot,
            "proxy": proxy,
            "note": note,
            "tasks_enabled": tasks_enabled,
        }

    def healthy(self, now=None):
        """能否被选中。

        故意不检查 token 是否过期：过期账号仍要被选中，交给 `_ensure_token`
        刷新；把过期号直接过滤掉会让整池过期时一个号都选不到、也无法续期。
        """
        now = now or time.time()
        return (not self.disabled) and now >= self.cool_until

    def checked_in_today(self, now=None):
        """Whether this account already completed a successful check-in today.

        A failed attempt (``ok`` false) does not count, so a later slot can
        retry after an earlier failure. The timestamp is local time, matching
        the scheduler's clock.
        """
        entry = self.checkin if isinstance(self.checkin, dict) else {}
        if not entry.get("ok"):
            return False
        text = str(entry.get("checked_at") or "")
        if len(text) < 10:
            return False
        today = wb_time.day_key(time.time() if now is None else now)
        return text[:10] == today

    def has_model(self, model):
        mid = str(model or "").lower()
        if not mid:
            return True
        if not self.models:
            return True  # 目录还没发现，先给它一次机会
        return any(str(m.get("id") or "").lower() == mid for m in self.models)

    def is_benefit(self, model):
        key = str(model or "").strip().lower()
        if not key:
            return False
        return bool(self.model_benefit.get(key)) or _learned_benefit_has(key)


# ---------------------------------------------------------------------------
# 账号池
# ---------------------------------------------------------------------------

class CodeArtsPool(object):
    def __init__(self, accounts_dir, config):
        self.accounts_dir = accounts_dir
        self.folder = accounts_path(accounts_dir)
        self.state_file = os.path.join(self.folder, "state.json")
        self.config = dict(config)
        self.accounts = []
        self._lock = threading.RLock()
        # 并发名额归还时唤醒等待中的请求。用独立的 Condition（不挂在
        # `_lock` 上）避免 `release()` 在持有账号锁时再去抢池锁。
        self._release_cond = threading.Condition()
        self.affinity = wb_accounts.SessionAffinity(
            ttl=CORE_SESSION_TTL_DEFAULT * 60, max_entries=5000, history=3)
        self._core_size = int(self.config.get("core_pool_size", CORE_POOL_SIZE_DEFAULT) or 0)
        self._core_max_sessions = int(
            self.config.get("core_max_sessions", CORE_MAX_SESSIONS_DEFAULT) or 0)
        self._core_ttl_seconds = max(
            60, int(self.config.get("core_session_ttl_minutes", CORE_SESSION_TTL_DEFAULT) or 30) * 60)
        self._reserve_credits = float(self.config.get("reserve_credits", 0.0) or 0.0)
        self._core_slots = {}
        self._core_draining = {}
        self._exclusive_owners = {}
        self._core_cursor = 0
        self._core_budget = threading.local()
        self._core_promotions = 0
        self._core_evictions = 0
        self._core_drops = deque(maxlen=20)
        self._core_dirty = False
        self._core_dirty_seq = 0
        self._credits_dirty = False
        self._state_write_lock = threading.Lock()
        self.load()
        self.apply_core_pool(config=self.config)

    # ---- 持久化 ----
    def load(self):
        auths = load_auths(self.accounts_dir)
        state = self._load_state()
        accounts = []
        for auth in auths:
            acct = CodeArtsAccount(auth, self)
            entry = state.get(acct.uid) or {}
            acct.err_count = int(entry.get("err_count") or 0)
            acct.cool_until = float(entry.get("cool_until") or 0)
            acct.disabled = bool(entry.get("disabled"))
            acct.disabled_reason = str(entry.get("reason") or "")
            acct.last_error = str(entry.get("last_error") or "")
            if "manual_disabled" in entry:
                acct.manual_disabled = entry.get("manual_disabled") is True
            else:
                # 兼容旧 state.json：早期没有 manual_disabled，只能从原因推断。
                # 认证失败写的是上游错误正文，不会命中下面这些面板文案。
                reason = (acct.disabled_reason + " " + acct.last_error).lower()
                acct.manual_disabled = bool(acct.disabled) and any(
                    marker in reason for marker in
                    ("manual", "手动", "停用", "disabled by operator"))
            acct.note = str(entry.get("note") or "")[:200]
            acct.tasks_enabled = bool(entry.get("tasks_enabled", True))
            if isinstance(entry.get("checkin"), dict):
                acct.checkin = entry["checkin"]
            if isinstance(entry.get("credits_cache"), dict):
                acct.credits_cache = dict(entry["credits_cache"])
                try:
                    rem = acct.credits_cache.get("remain")
                    acct._credits_persisted_remain = None if rem is None else float(rem)
                except (TypeError, ValueError):
                    acct._credits_persisted_remain = None
                acct._credits_persisted_at = float(
                    acct.credits_cache.get("fetched_at") or 0.0)
            accounts.append(acct)
        with self._lock:
            self.accounts = accounts
        self.apply_proxy_slots()

    def _load_state(self):
        try:
            with open(self.state_file, encoding="utf-8") as fh:
                raw = json.load(fh)
        except Exception:
            return {}
        if isinstance(raw, dict) and isinstance(raw.get("accounts"), list):
            raw = raw["accounts"]
        out = {}
        if isinstance(raw, list):
            for item in raw:
                if isinstance(item, dict) and item.get("name"):
                    out[str(item["name"])] = item
        return out

    def save_state(self):
        with self._state_write_lock:
            now = time.time()
            with self._lock:
                accounts = list(self.accounts)
            items = []
            persisted = []
            for acct in accounts:
                with acct._lock:
                    row = {
                        "name": acct.uid,
                        "err_count": acct.err_count,
                        "cool_until": acct.cool_until,
                        "disabled": acct.disabled,
                        "manual_disabled": bool(acct.manual_disabled),
                        "reason": acct.disabled_reason,
                        "last_error": acct.last_error,
                        "checkin": acct.checkin,
                        "note": acct.note,
                        "tasks_enabled": bool(acct.tasks_enabled),
                    }
                    cache_copy = dict(acct.credits_cache) if isinstance(acct.credits_cache, dict) else None
                if cache_copy is not None:
                    row["credits_cache"] = cache_copy
                    rem = cache_copy.get("remain")
                    try:
                        persisted.append((acct, None if rem is None else float(rem)))
                    except (TypeError, ValueError):
                        pass
                items.append(row)
            try:
                _atomic_write(self.state_file, items)
            except Exception:
                return False
            with self._lock:
                self._credits_dirty = False
            for acct, rem in persisted:
                acct._credits_persisted_remain = rem
                acct._credits_persisted_at = now
            return True

    def maybe_persist_credits(self, acct, force=False):
        """节流落盘账号积分缓存，避免每次对话请求全量重写 state.json。"""
        rem = acct.known_remain()
        if rem is None:
            return
        with self._lock:
            self._credits_dirty = True
        now = time.time()
        last_rem = acct._credits_persisted_remain
        last_at = acct._credits_persisted_at or 0.0
        if (force or last_rem is None
                or abs(rem - last_rem) >= CREDITS_CACHE_MIN_DELTA
                or (now - last_at) >= CREDITS_CACHE_MIN_INTERVAL):
            self.save_state()

    def flush_dirty_credits(self):
        with self._lock:
            dirty = bool(self._credits_dirty)
        if dirty:
            self.save_state()

    # ---- 查询 ----
    def get(self, uid):
        with self._lock:
            for acct in self.accounts:
                if acct.uid == uid or acct.name == uid:
                    return acct
        return None

    def list(self):
        now = time.time()
        with self._lock:
            accounts = list(self.accounts)
            self._cleanup_exclusive_locked(accounts, now=now)
            core_size = int(self._core_size or 0)
            max_sessions = int(self._core_max_sessions or 0)
            core_uids = {u for uids in self._core_slots.values() for u in uids}
            draining_uids = {u for dset in self._core_draining.values() for u in dset}
            exclusive_uids = set(self._exclusive_owners.keys())
        ordered = sorted(accounts, key=lambda a: a.uid)
        uids = [a.uid for a in ordered if a.uid]
        counts = self.affinity.primary_counts(uids, now=now) if uids else {}
        rows = []
        for acct in ordered:
            row = acct.view()
            uid = acct.uid
            row["active_sessions"] = int(counts.get(uid, 0))
            row["max_sessions"] = max_sessions if core_size > 0 else 0
            row["in_core"] = bool(core_size > 0 and uid in core_uids)
            row["core_draining"] = bool(core_size > 0 and uid in draining_uids)
            row["exclusive"] = bool(uid in exclusive_uids)
            rows.append(row)
        return rows

    def apply_proxy_slots(self, slots=None):
        """Re-resolve every account's runtime `proxy` from its bound slot.

        Mirrors wb_accounts.AccountPool.apply_proxy_slots(): `proxySlot` is the
        persisted source of truth and `proxy` is derived here, so every outbound
        CodeArts call site can just use `acct.proxy`. A disabled or missing slot
        falls back to direct, while the binding stays on disk for re-enabling.
        """
        if slots is None:
            slots = wb_settings.proxy_slots(self.accounts_dir)
        by_id = {entry["id"]: entry for entry in slots if entry.get("enabled")}
        with self._lock:
            for acct in self.accounts:
                slot = by_id.get(acct.proxy_slot)
                acct.proxy = slot["url"] if slot else ""

    def stats(self):
        now = time.time()
        total = healthy = disabled = cooling = 0
        with self._lock:
            accounts = list(self.accounts)
        for acct in accounts:
            total += 1
            if acct.disabled:
                disabled += 1
            elif now < acct.cool_until:
                cooling += 1
            else:
                healthy += 1
        return {"total": total, "healthy": healthy, "disabled": disabled,
                "cooling": cooling}

    # ---- 增删启停 ----
    def add(self, auth):
        acct = CodeArtsAccount(auth, self)
        with self._lock:
            for index, existing in enumerate(self.accounts):
                if existing.uid == acct.uid:
                    # Re-login returns a fresh auth document without the
                    # panel-side binding. Keep the slot the operator chose.
                    if not acct.proxy_slot and existing.proxy_slot:
                        acct.proxy_slot = existing.proxy_slot
                    if acct.proxy_slot:
                        acct.auth["proxySlot"] = acct.proxy_slot
                    # _save_login() wrote the fresh token document before the
                    # pool saw it; persist the preserved binding here too.
                    acct.auth = save_auth(self.accounts_dir, acct.auth)
                    existing.auth = acct.auth
                    existing.proxy_slot = acct.proxy_slot
                    existing.nickname = acct.nickname
                    if not existing.manual_disabled:
                        existing.disabled = False
                        existing.disabled_reason = ""
                        existing.last_error = ""
                        existing.err_count = 0
                        existing.cool_until = 0
                    with existing._models_lock:
                        existing.models_fetched_at = 0
                        existing._models_generation += 1
                    self.accounts[index] = existing
                    self.save_state()
                    self.apply_proxy_slots()
                    return existing
            self.accounts.append(acct)
        self.save_state()
        self.apply_proxy_slots()
        return acct

    def remove(self, uid):
        acct = self.get(uid)
        if acct is None:
            return False
        with self._lock:
            self.accounts = [a for a in self.accounts if a.uid != uid]
            self._prune_core_uid_locked(uid, "removed")
        delete_auth(self.accounts_dir, uid)
        self.save_state()
        return True

    def enable(self, uid):
        acct = self.get(uid)
        if acct is None:
            return False
        with acct._lock:
            acct.disabled = False
            acct.disabled_reason = ""
            acct.manual_disabled = False
            acct.last_error = ""
            acct.err_count = 0
            acct.cool_until = 0
        acct.clear_model_cooldown()
        self.save_state()
        return True

    def disable(self, uid, reason="manual disable"):
        acct = self.get(uid)
        if acct is None:
            return False
        with acct._lock:
            acct.disabled = True
            acct.disabled_reason = reason
            acct.manual_disabled = True
            acct.last_error = reason
        with self._lock:
            self._prune_core_uid_locked(uid, "disabled")
        self.save_state()
        return True

    def clear_cooldown(self, uid):
        acct = self.get(uid)
        if acct is None:
            return False
        with acct._lock:
            acct.cool_until = 0
            acct.err_count = 0
            acct.last_error = ""
        acct.clear_model_cooldown()
        self.save_state()
        return True

    def set_note(self, uid, note):
        acct = self.get(uid)
        if acct is None:
            return False
        acct.note = str(note or "").strip()[:200]
        self.save_state()
        return True

    def set_tasks_enabled(self, uid, enabled):
        acct = self.get(uid)
        if acct is None:
            return False
        acct.tasks_enabled = bool(enabled)
        self.save_state()
        return True

    # ---- 核心池管理与调度 ----
    def apply_core_pool(self, size=None, max_sessions=None,
                        ttl_minutes=None, reserve_credits=None, config=None):
        """同步 CodeArts 独立核心池参数及滑动租约 TTL。"""
        cfg = config if isinstance(config, dict) else self.config
        if size is None:
            size = cfg.get("core_pool_size", CORE_POOL_SIZE_DEFAULT)
        if max_sessions is None:
            max_sessions = cfg.get("core_max_sessions", CORE_MAX_SESSIONS_DEFAULT)
        if ttl_minutes is None:
            ttl_minutes = cfg.get("core_session_ttl_minutes", CORE_SESSION_TTL_DEFAULT)
        if reserve_credits is None:
            reserve_credits = cfg.get("reserve_credits", 0.0)
        size = max(0, int(size or 0))
        max_sessions = max(0, int(max_sessions or 0))
        ttl_seconds = max(60, int(ttl_minutes or 30) * 60)
        reserve = max(0.0, float(reserve_credits or 0.0))
        expected_ttl = 7200 if size <= 0 else ttl_seconds
        with self._lock:
            unchanged = (
                self._core_size == size
                and self._core_max_sessions == max_sessions
                and self._core_ttl_seconds == ttl_seconds
                and self._reserve_credits == reserve
                and self.affinity.ttl == expected_ttl
                and (size > 0 or not self._core_slots)
            )
            if not unchanged:
                self._core_size = size
                self._core_max_sessions = max_sessions
                self._core_ttl_seconds = ttl_seconds
                self._reserve_credits = reserve
                if size <= 0:
                    if self._core_slots:
                        self._mark_dirty_locked()
                    self._core_slots = {}
                    self._core_draining = {}
                    self.affinity.set_ttl(7200)
                else:
                    self.affinity.set_ttl(ttl_seconds)
        return {
            "core_pool_size": size,
            "core_max_sessions": max_sessions,
            "core_session_ttl_minutes": ttl_seconds // 60,
            "reserve_credits": reserve,
        }

    @contextlib.contextmanager
    def promotion_budget(self, limit=2):
        """Limit standby-account promotions within one request retry loop."""
        prev = getattr(self._core_budget, "remaining", None)
        self._core_budget.remaining = [max(0, int(limit))] if limit is not None else None
        try:
            yield
        finally:
            self._core_budget.remaining = prev

    def _append_core_event_locked(self, kind, detail=""):
        self._core_drops.append({
            "at": int(time.time()),
            "kind": str(kind or ""),
            "detail": str(detail or "")[:120],
        })

    def _mark_dirty_locked(self):
        self._core_dirty = True
        self._core_dirty_seq += 1

    def _prune_core_uid_locked(self, uid, reason=""):
        changed = False
        for key, uids in list(self._core_slots.items()):
            if uid in uids:
                new_uids = [u for u in uids if u != uid]
                if new_uids:
                    self._core_slots[key] = new_uids
                else:
                    self._core_slots.pop(key, None)
                changed = True
                if reason:
                    self._append_core_event_locked(reason, uid[:8])
        for dset in self._core_draining.values():
            dset.discard(uid)
        if uid in self._exclusive_owners:
            self._exclusive_owners.pop(uid, None)
            changed = True
        if changed:
            self._mark_dirty_locked()

    def _cleanup_exclusive_locked(self, accounts=None, now=None):
        if not self._exclusive_owners:
            return
        now = time.time() if now is None else now
        acct_list = self.accounts if accounts is None else accounts
        valid_uids = {a.uid for a in acct_list if a.uid and not a.disabled}
        removed = False
        for uid, owner_key in list(self._exclusive_owners.items()):
            if uid not in valid_uids or not owner_key or self.affinity.peek(owner_key, now=now) != uid:
                self._exclusive_owners.pop(uid, None)
                removed = True
        if removed:
            self._mark_dirty_locked()

    def _exclusive_owner_locked(self, uid, now=None):
        owner_key = self._exclusive_owners.get(uid)
        if not owner_key:
            return None
        if self.affinity.peek(owner_key, now=now) != uid:
            self._exclusive_owners.pop(uid, None)
            self._mark_dirty_locked()
            return None
        return owner_key

    def _is_exclusive_blocked_locked(self, uid, session_key, now=None):
        owner = self._exclusive_owner_locked(uid, now=now)
        return bool(owner and owner != session_key)

    def _can_allocate_exclusive_locked(self, global_healthy_count, session_key=None,
                                       scoped_healthy_uids=None):
        already_owns_any = bool(
            session_key and any(o == session_key for o in self._exclusive_owners.values())
        )
        global_max = int(global_healthy_count or 0) // 2
        if global_max <= 0:
            return False
        effective_global = len(self._exclusive_owners) - (1 if already_owns_any else 0)
        if effective_global >= global_max:
            return False
        if scoped_healthy_uids is not None:
            scoped_set = set(scoped_healthy_uids)
            scoped_max = len(scoped_set) // 2
            if scoped_max <= 0:
                return False
            scoped_excl = sum(
                1 for u, o in self._exclusive_owners.items()
                if u in scoped_set and o != session_key
            )
            if scoped_excl >= scoped_max:
                return False
        return True

    def _mark_exclusive_locked(self, uid, session_key):
        if not uid or not session_key:
            return
        for other_uid, other_owner in list(self._exclusive_owners.items()):
            if other_owner == session_key and other_uid != uid:
                self._exclusive_owners.pop(other_uid, None)
        self._exclusive_owners[uid] = session_key
        # 专属号不占用共享核心基座名额，立刻从 _core_slots / _core_draining 剥离，
        # 让共享核心基座可立即补齐槽位；老会话续约 Step 0 查 eligible_by_uid，不影响缓存命中。
        for slot_k, uids in list(self._core_slots.items()):
            if uid in uids:
                new_uids = [u for u in uids if u != uid]
                if new_uids:
                    self._core_slots[slot_k] = new_uids
                else:
                    self._core_slots.pop(slot_k, None)
        for dset in self._core_draining.values():
            dset.discard(uid)
        self._mark_dirty_locked()

    def _try_exclusive_for_concurrent_locked(self, session_key, current_acct, eligible,
                                             healthy_count, try_acquire, now,
                                             core_uids=None, scoped_healthy_uids=None):
        """并发会话专属隔离：单会话独占时原地升专属，多会话共享时迁入 0 会话空闲号。"""
        if not session_key or current_acct is None:
            return None
        if wb_accounts.is_ephemeral_affinity_key(session_key):
            return None
        cur_owner = self._exclusive_owner_locked(current_acct.uid, now=now)
        if cur_owner == session_key:
            return None
        cur_sessions = self.affinity.primary_counts([current_acct.uid], now=now).get(current_acct.uid, 0)
        if cur_sessions <= 1:
            if cur_owner is None and self._can_allocate_exclusive_locked(
                    healthy_count, session_key=session_key,
                    scoped_healthy_uids=scoped_healthy_uids):
                self._mark_exclusive_locked(current_acct.uid, session_key)
                self._append_core_event_locked("exclusive_inplace", current_acct.uid[:8])
            return None
        if not self._can_allocate_exclusive_locked(
                healthy_count, session_key=session_key,
                scoped_healthy_uids=scoped_healthy_uids):
            return None
        other_uids = [a.uid for a in eligible if a.uid and a.uid != current_acct.uid]
        if not other_uids:
            return None
        counts = self.affinity.primary_counts(other_uids, now=now)
        zero_candidates = [
            a for a in eligible
            if a.uid != current_acct.uid
            and counts.get(a.uid, 0) == 0
            and a.active_concurrent == 0
            and self._exclusive_owner_locked(a.uid, now=now) is None
        ]
        if not zero_candidates:
            return None
        core_set = set(core_uids or ())
        zero_candidates.sort(
            key=lambda a: (1 if a.uid in core_set else 0, self._credit_sort_key(a))
        )
        for cand in zero_candidates:
            if not try_acquire(cand):
                continue
            self.affinity.bind(session_key, cand.uid)
            self._mark_exclusive_locked(cand.uid, session_key)
            self._append_core_event_locked(
                "exclusive_migrate", "%s->%s" % (current_acct.uid[:8], cand.uid[:8]))
            return cand
        return None

    def _reserve_blocked(self, acct, model):
        reserve = self._reserve_credits
        if reserve <= 0.0 or acct.is_benefit(model):
            return False
        rem = acct.known_remain()
        return rem is not None and rem <= reserve

    def _core_account_spec(self, acct, now=None):
        """Build unified core priority spec for a CodeArts account."""
        now = time.time() if now is None else float(now)
        rem = acct.known_remain()
        expiring = acct.known_expiring()
        end_ts = acct.package_end_ts()
        soon_threshold = now + EXPIRING_WINDOW_DAYS_DEFAULT * 86400.0
        has_expiring_amount = expiring is not None and expiring > 0
        not_expired = (end_ts is None or end_ts >= now)
        ending_soon = end_ts is not None and now <= end_ts <= soon_threshold
        in_expiring = bool(not_expired and (has_expiring_amount or ending_soon))
        exp_days = (max(0.0, (end_ts - now) / 86400.0)
                    if (end_ts is not None and end_ts >= now) else None)
        return wb_accounts.build_core_priority_spec(
            acct.uid,
            remain=rem,
            reserve=self._reserve_credits,
            in_expiring=in_expiring,
            expiring_days=exp_days,
            expiring_remain=expiring,
            is_pro=False,
            weight=1,
        )

    @staticmethod
    def _credit_sort_key(acct):
        """临期积分优先（即将过期/7日内到期）→ 已知正积分降序 → 未知 None → 零/负积分垫底。"""
        rem = acct.known_remain()
        now = time.time()
        expiring = acct.known_expiring()
        end_ts = acct.package_end_ts()
        soon_threshold = now + EXPIRING_WINDOW_DAYS_DEFAULT * 86400.0
        has_expiring_amount = expiring is not None and expiring > 0
        not_expired = (end_ts is None or end_ts >= now)
        ending_soon = end_ts is not None and now <= end_ts <= soon_threshold
        exp_days = (max(0.0, (end_ts - now) / 86400.0)
                    if (end_ts is not None and end_ts >= now) else None)
        spec = wb_accounts.build_core_priority_spec(
            acct.uid,
            remain=rem,
            reserve=0.0,
            in_expiring=bool(not_expired and (has_expiring_amount or ending_soon)),
            expiring_days=exp_days,
            expiring_remain=expiring,
        )
        sk = spec["sort_key"]
        return (sk[0], sk[1], sk[2], sk[3], acct.active_concurrent, acct.last_used or 0.0, acct.uid)

    def _sync_core_slots_locked(self, slot_key, global_eligible, model, now):
        """在持 `self._lock` 下原子维护节点级共享核心基座及软排空队列。"""
        by_uid = {a.uid: a for a in global_eligible if a.uid}
        size = int(self._core_size or 0)
        if size <= 0:
            return [], set()
        raw_prev_uids = list(self._core_slots.get(slot_key, ()))
        had_prev = bool(raw_prev_uids)
        prev_uids = [u for u in raw_prev_uids if self._exclusive_owner_locked(u, now=now) is None]
        prev_set = set(prev_uids)

        specs = {uid: self._core_account_spec(acct, now=now) for uid, acct in by_uid.items()}
        standby_specs = sorted(
            (specs[uid] for uid in by_uid
             if uid not in prev_set and self._exclusive_owner_locked(uid, now=now) is None),
            key=lambda s: s["sort_key"],
        )

        all_uids = list(dict.fromkeys(prev_uids + [s["uid"] for s in standby_specs]))
        counts = self.affinity.primary_counts(all_uids, now=now) if all_uids else {}
        budget = getattr(self._core_budget, "remaining", None)
        fill_limit = budget[0] if (had_prev and budget is not None) else None
        max_rotations = 0 if (budget is not None and budget[0] <= 0) else 1
        allow_rotate = wb_accounts.core_idle_rotate_enabled()
        min_diff, min_ratio = wb_accounts.core_rotate_thresholds()

        kept, draining, events, gap_filled, rotated_count = wb_accounts.reconcile_core_working_set(
            prev_uids,
            by_uid,
            standby_specs,
            spec_fn=lambda u: specs[u],
            idle_fn=lambda u: counts.get(u, 0) == 0 and by_uid[u].active_concurrent == 0,
            has_lease_fn=lambda u: counts.get(u, 0) > 0 or by_uid[u].active_concurrent > 0,
            size=size,
            fill_limit=fill_limit,
            allow_rotate=allow_rotate,
            min_pro_slots=0,
            max_rotations=max_rotations,
            min_diff=min_diff,
            min_ratio=min_ratio,
        )
        if had_prev and budget is not None and (gap_filled + rotated_count) > 0:
            budget[0] = max(0, budget[0] - gap_filled - rotated_count)

        if kept:
            self._core_slots[slot_key] = list(kept)
        else:
            self._core_slots.pop(slot_key, None)
        self._core_draining[slot_key] = set(draining)
        if kept != raw_prev_uids:
            self._mark_dirty_locked()

        for kind, detail in events:
            if kind == "drop_unhealthy":
                self._append_core_event_locked("drop_unhealthy", detail)
            else:
                if kind == "rotate_idle" or (kind == "promote_fill" and had_prev):
                    self._core_promotions += 1
                    self._mark_dirty_locked()
                self._append_core_event_locked(kind, detail)
        return kept, set(draining)

    def _plan_and_commit_core(self, candidate_accts, session_key, max_sessions,
                              inflight_keys, now, allow_evict, try_acquire,
                              release_on_mismatch):
        """先规划选号并校验并发名额，再提交 SessionAffinity，避免绑定到满并发号。"""
        local = list(candidate_accts)
        while local:
            uid, will_evict = self.affinity.plan_core_slot(
                session_key, [a.uid for a in local],
                max_sessions=max_sessions, inflight_keys=inflight_keys,
                allow_evict=allow_evict, now=now)
            if not uid:
                return None, None
            if not allow_evict and will_evict:
                return None, None
            acct = next((a for a in local if a.uid == uid), None)
            if acct is None:
                return None, None
            if not try_acquire(acct):
                local = [a for a in local if a.uid != uid]
                continue
            real_uid, evicted = self.affinity.acquire_core_slot(
                session_key, [a.uid for a in local],
                max_sessions=max_sessions, inflight_keys=inflight_keys,
                allow_evict=allow_evict, now=now)
            if real_uid == acct.uid:
                return acct, evicted
            release_on_mismatch(acct)
            if real_uid:
                real_acct = next((a for a in local if a.uid == real_uid), None)
                if real_acct is not None and try_acquire(real_acct):
                    return real_acct, evicted
                self.affinity.demote(session_key, real_uid)
                local = [a for a in local if a.uid not in (uid, real_uid)]
            else:
                local = [a for a in local if a.uid != uid]
        return None, None

    def _has_busy_candidate(self, accounts, model, exclude, allowed_accounts, now,
                            session_key=None):
        return any(
            a.uid not in exclude
            and (allowed_accounts is None or a.uid in allowed_accounts)
            and a.healthy(now)
            and not a.model_disabled(model, now=now)
            and not self._reserve_blocked(a, model)
            and not self._is_exclusive_blocked_locked(a.uid, session_key, now=now)
            and a.active_concurrent >= a.max_concurrent
            for a in accounts
        )

    def _pick_core_locked(self, accounts, model="", session_key=None, exclude=None,
                          allowed_accounts=None, inflight_keys=None, now=None,
                          acquire_slot=False, session_concurrent=False):
        now = time.time() if now is None else now
        exclude = set(exclude or ())
        self._cleanup_exclusive_locked(accounts, now=now)
        try_acquire = (self.acquire if acquire_slot
                       else lambda a: a.active_concurrent < a.max_concurrent)
        release_unused = (self.release if acquire_slot else (lambda _a: None))

        # 共享核心基座过滤：保留账号级健康号（权益/付费与单模型局部冷却在下方按请求模型投影隔离）
        global_base = [
            a for a in accounts
            if a.healthy(now)
            and (not self._reserve_blocked(a, "")
                 or a.is_benefit(model)
                 or any(a.is_benefit(m.get("id")) for m in (a.models or ())))
        ]
        if not global_base:
            return None, False

        slot_key = ("codearts", "", "")
        core_uids, draining_set = self._sync_core_slots_locked(
            slot_key, global_base, model, now)

        filtered = [a for a in global_base
                    if a.uid not in exclude
                    and not a.model_disabled(model, now=now)
                    and not self._reserve_blocked(a, model)
                    and not self._is_exclusive_blocked_locked(a.uid, session_key, now=now)
                    and (allowed_accounts is None or a.uid in allowed_accounts)]
        filtered_capable = [a for a in filtered if a.has_model(model)]
        eligible = filtered_capable or filtered
        if not eligible:
            return None, False
        eligible_by_uid = {a.uid: a for a in eligible}
        max_sessions = int(self._core_max_sessions or 0)

        # 0. 老会话续约检查：先无副作用 peek 读取，避免 msgstat-* 迁离 draining 时误延长旧绑定 TTL。
        if session_key:
            existing_uid = self.affinity.peek(session_key, now=now)
            if existing_uid and existing_uid in eligible_by_uid:
                if existing_uid not in draining_set or not wb_accounts.is_ephemeral_affinity_key(session_key):
                    acct = eligible_by_uid[existing_uid]
                    if session_concurrent:
                        scoped_healthy = (
                            [a.uid for a in global_base if a.uid in allowed_accounts]
                            if allowed_accounts is not None else None
                        )
                        migrated = self._try_exclusive_for_concurrent_locked(
                            session_key, acct, eligible, len(global_base), try_acquire, now,
                            core_uids=core_uids, scoped_healthy_uids=scoped_healthy)
                        if migrated is not None:
                            return migrated, False
                    self.affinity.get(session_key)
                    if not try_acquire(acct):
                        return None, True
                    return acct, False

        scoped_core = [u for u in core_uids if u in eligible_by_uid]
        # 1. 若 Key 白名单与全局核心基座无交集，穿透到白名单高积分 + 亲和调度
        if allowed_accounts is not None and not scoped_core:
            runnable = sorted(
                (a for a in eligible if a.active_concurrent < a.max_concurrent),
                key=self._credit_sort_key,
            )
            if not session_key:
                for cand in runnable:
                    if try_acquire(cand):
                        return cand, False
                return None, self._has_busy_candidate(
                    accounts, model, exclude, allowed_accounts, now, session_key=session_key)
            acct, evicted = self._plan_and_commit_core(
                runnable, session_key, max_sessions, inflight_keys, now,
                allow_evict=True, try_acquire=try_acquire,
                release_on_mismatch=release_unused)
            if acct is not None:
                if evicted:
                    ev_uid = evicted[1] if isinstance(evicted, (list, tuple)) and len(evicted) >= 2 else evicted
                    self._core_evictions += 1
                    self._mark_dirty_locked()
                    self._append_core_event_locked("evict", "%s" % str(ev_uid)[:8])
                return acct, False
            if runnable:
                counts = self.affinity.primary_counts([a.uid for a in runnable], now=now)
                ordered = sorted(
                    runnable,
                    key=lambda a: (counts.get(a.uid, 0), a.active_concurrent, self._credit_sort_key(a)),
                )
                for chosen in ordered:
                    if try_acquire(chosen):
                        self.affinity.bind(session_key, chosen.uid)
                        return chosen, False
            return None, self._has_busy_candidate(
                accounts, model, exclude, allowed_accounts, now, session_key=session_key)

        core_set = set(core_uids)
        runnable_core_accts = [
            eligible_by_uid[u] for u in scoped_core
            if eligible_by_uid[u].active_concurrent < eligible_by_uid[u].max_concurrent
        ]
        runnable_active_core = [a for a in runnable_core_accts if a.uid not in draining_set]
        runnable_draining_core = [a for a in runnable_core_accts if a.uid in draining_set]
        if runnable_active_core:
            c_pos = self._core_cursor % len(runnable_active_core)
            rotated_active = runnable_active_core[c_pos:] + runnable_active_core[:c_pos]
        else:
            rotated_active = []
        if runnable_draining_core:
            d_pos = self._core_cursor % len(runnable_draining_core)
            rotated_draining = runnable_draining_core[d_pos:] + runnable_draining_core[:d_pos]
        else:
            rotated_draining = []
        standbys = sorted(
            (a for a in eligible
             if a.uid not in core_set and a.active_concurrent < a.max_concurrent),
            key=self._credit_sort_key,
        )
        if not session_key:
            pool_no_key = rotated_active or rotated_draining
            rank_idx = {a.uid: idx for idx, a in enumerate(pool_no_key)}
            ordered_no_key = sorted(
                pool_no_key,
                key=lambda a: (a.active_concurrent, rank_idx.get(a.uid, 0), a.uid),
            ) + standbys
            for cand in ordered_no_key:
                if try_acquire(cand):
                    if cand.uid in rank_idx and rotated_active:
                        self._core_cursor = (self._core_cursor + 1) % max(1, len(runnable_active_core))
                    return cand, False
            return None, self._has_busy_candidate(
                accounts, model, exclude, allowed_accounts, now, session_key=session_key)

        # Level 1: 在活跃核心基座（非 draining）内按游标均摊不驱逐占槽
        if rotated_active:
            acct, _ = self._plan_and_commit_core(
                rotated_active, session_key, max_sessions, inflight_keys,
                now, allow_evict=False, try_acquire=try_acquire,
                release_on_mismatch=release_unused)
            if acct is not None:
                self._core_cursor = (self._core_cursor + 1) % max(1, len(runnable_active_core))
                return acct, False

        # Level 2: active_core 全满或不可用时，先复用 draining_core 内健康兼容号（守住单 IP）
        if rotated_draining:
            acct, _ = self._plan_and_commit_core(
                rotated_draining, session_key, max_sessions, inflight_keys,
                now, allow_evict=False, try_acquire=try_acquire,
                release_on_mismatch=release_unused)
            if acct is not None:
                return acct, False

        # 若核心基座尚有未达 max_sessions 的号只是瞬时并发满，排队等并发释放而非盲目扩容号池
        if scoped_core:
            core_counts = (
                self.affinity.primary_counts(scoped_core, now=now)
                if max_sessions > 0 else {}
            )
            if any(
                eligible_by_uid[u].active_concurrent >= eligible_by_uid[u].max_concurrent
                and (max_sessions <= 0 or core_counts.get(u, 0) < max_sessions)
                for u in scoped_core
            ):
                return None, True

        # Level 3: 核心基座均满或全被当前模型隔离：按高优顺序受控扩容 1 个兼容备用号
        budget = getattr(self._core_budget, "remaining", None)
        if budget is None or budget[0] > 0:
            for extra in standbys:
                planned_uid, will_evict = self.affinity.plan_core_slot(
                    session_key, [extra.uid], max_sessions=max_sessions,
                    inflight_keys=inflight_keys, allow_evict=False, now=now)
                if planned_uid != extra.uid or will_evict:
                    continue
                if not try_acquire(extra):
                    continue
                chosen_uid, _ = self.affinity.acquire_core_slot(
                    session_key, [extra.uid], max_sessions=max_sessions,
                    inflight_keys=inflight_keys, allow_evict=False, now=now)
                if chosen_uid != extra.uid:
                    release_unused(extra)
                    continue
                rem = extra.known_remain()
                cur = list(self._core_slots.get(slot_key, ()))
                if extra.uid not in cur:
                    cur.append(extra.uid)
                    self._core_slots[slot_key] = cur
                    self._core_promotions += 1
                    self._mark_dirty_locked()
                    self._append_core_event_locked(
                        "scale_out",
                        "%s (remain=%s)" % (extra.uid[:8], "-" if rem is None else round(rem, 2)))
                if budget is not None:
                    budget[0] = max(0, budget[0] - 1)
                return extra, False

        # Level 4a: 核心内驱逐最早到期的非在飞租约
        evict_pool = rotated_active + rotated_draining
        if evict_pool:
            acct, evicted = self._plan_and_commit_core(
                evict_pool, session_key, max_sessions, inflight_keys,
                now, allow_evict=True, try_acquire=try_acquire,
                release_on_mismatch=release_unused)
            if acct is not None:
                if evicted:
                    ev_uid = evicted[1] if isinstance(evicted, (list, tuple)) and len(evicted) >= 2 else evicted
                    self._core_evictions += 1
                    self._mark_dirty_locked()
                    self._append_core_event_locked("evict", "%s" % str(ev_uid)[:8])
                if runnable_active_core:
                    self._core_cursor = (self._core_cursor + 1) % max(1, len(runnable_active_core))
                return acct, False

        # Level 4b: 全在飞(full_inflight)兜底：只要有健康可并发号绝不返回假性不可用
        runnable_all = rotated_active + rotated_draining + standbys
        if runnable_all:
            counts = self.affinity.primary_counts([a.uid for a in runnable_all], now=now)
            ordered = sorted(
                runnable_all,
                key=lambda a: (counts.get(a.uid, 0), a.active_concurrent, self._credit_sort_key(a)),
            )
            for chosen in ordered:
                if try_acquire(chosen):
                    self.affinity.bind(session_key, chosen.uid)
                    return chosen, False
        return None, self._has_busy_candidate(
            accounts, model, exclude, allowed_accounts, now, session_key=session_key)

    def _pick_legacy_locked(self, accounts, model="", session_key=None, exclude=None,
                            allowed_accounts=None, now=None, acquire_slot=False,
                            session_concurrent=False):
        now = time.time() if now is None else now
        exclude = set(exclude or ())
        self._cleanup_exclusive_locked(accounts, now=now)
        try_acquire = (self.acquire if acquire_slot
                       else lambda a: a.active_concurrent < a.max_concurrent)
        healthy_all = [a for a in accounts if a.healthy(now)]
        eligible_legacy = [
            a for a in healthy_all
            if a.uid not in exclude
            and (allowed_accounts is None or a.uid in allowed_accounts)
            and not a.model_disabled(model, now=now)
            and not self._reserve_blocked(a, model)
            and not self._is_exclusive_blocked_locked(a.uid, session_key, now=now)
        ]
        capable_legacy = [a for a in eligible_legacy if a.has_model(model)]
        eligible_pool = capable_legacy or eligible_legacy
        if session_key:
            uid = self.affinity.peek(session_key, now=now)
            if uid and uid not in exclude and (allowed_accounts is None or uid in allowed_accounts):
                acct = next((a for a in eligible_pool if a.uid == uid), None)
                if acct and acct.has_model(model):
                    if session_concurrent:
                        scoped_healthy = (
                            [a.uid for a in healthy_all if a.uid in allowed_accounts]
                            if allowed_accounts is not None else None
                        )
                        migrated = self._try_exclusive_for_concurrent_locked(
                            session_key, acct, eligible_pool, len(healthy_all), try_acquire, now,
                            core_uids=None, scoped_healthy_uids=scoped_healthy)
                        if migrated is not None:
                            return migrated, False
                    self.affinity.get(session_key)
                    if try_acquire(acct):
                        return acct, False
                    return None, True
        candidates = [a for a in eligible_pool if a.active_concurrent < a.max_concurrent]
        pool = sorted(
            candidates,
            key=lambda a: (a.active_concurrent, self._credit_sort_key(a)),
        )
        for acct in pool:
            if try_acquire(acct):
                return acct, False
        return None, self._has_busy_candidate(
            accounts, model, exclude, allowed_accounts, now, session_key=session_key)

    def _pick_internal(self, model="", session_key=None, exclude=None,
                       allowed_accounts=None, inflight_keys=None, acquire_slot=False,
                       session_concurrent=False):
        now = time.time()
        is_concurrent = bool(session_concurrent() if callable(session_concurrent) else session_concurrent)
        with self._lock:
            accounts = list(self.accounts)
            core_size = int(self._core_size or 0)
            if core_size > 0:
                return self._pick_core_locked(
                    accounts, model=model, session_key=session_key,
                    exclude=exclude, allowed_accounts=allowed_accounts,
                    inflight_keys=inflight_keys, now=now,
                    acquire_slot=acquire_slot,
                    session_concurrent=is_concurrent)
            return self._pick_legacy_locked(
                accounts, model=model, session_key=session_key,
                exclude=exclude, allowed_accounts=allowed_accounts,
                now=now, acquire_slot=acquire_slot,
                session_concurrent=is_concurrent)

    def pick(self, model="", session_key=None, exclude=None,
             allowed_accounts=None, inflight_keys=None, session_concurrent=False):
        """按核心池(若启用)或最小并发轮询选一个可用账号。"""
        acct, _has_busy = self._pick_internal(
            model=model, session_key=session_key, exclude=exclude,
            allowed_accounts=allowed_accounts, inflight_keys=inflight_keys,
            acquire_slot=False, session_concurrent=session_concurrent)
        return acct

    def pick_and_acquire(self, model="", session_key=None, exclude=None,
                         allowed_accounts=None, inflight_keys=None,
                         session_concurrent=False):
        """原子选号并占位，同时返回 `(acct, has_busy)` 消除并发竞态与 TOCTOU。"""
        return self._pick_internal(
            model=model, session_key=session_key, exclude=exclude,
            allowed_accounts=allowed_accounts, inflight_keys=inflight_keys,
            acquire_slot=True, session_concurrent=session_concurrent)

    def bind_session(self, session_key, uid):
        if not session_key or not uid:
            return
        self.affinity.bind(session_key, uid)

    def replace_session_key(self, old_key, new_key, uid):
        """原子迁移第 1 轮前缀键到第 2 轮稳定键，并同步迁移专属号归属。"""
        if not old_key or not new_key or old_key == new_key or not uid:
            return False
        with self._lock:
            replaced = self.affinity.replace_key(old_key, new_key, uid)
            if replaced:
                moved = False
                for ex_uid, owner in list(self._exclusive_owners.items()):
                    if owner == old_key:
                        if ex_uid == uid:
                            self._exclusive_owners[ex_uid] = new_key
                        else:
                            self._exclusive_owners.pop(ex_uid, None)
                        moved = True
                if moved:
                    self._mark_dirty_locked()
            return replaced

    def demote_session(self, session_key, uid=None):
        if not session_key:
            return False
        with self._lock:
            for k, owner in list(self._exclusive_owners.items()):
                if owner == session_key and (uid is None or k == uid):
                    self._exclusive_owners.pop(k, None)
                    self._mark_dirty_locked()
        return self.affinity.demote(session_key, uid=uid)

    def core_pool_status(self):
        """返回 CodeArts 独立核心池只读观测视图。"""
        now = time.time()
        with self._lock:
            self._cleanup_exclusive_locked(now=now)
            size = int(self._core_size or 0)
            max_sessions = int(self._core_max_sessions or 0)
            ttl_min = max(1, int((self._core_ttl_seconds or 1800) // 60))
            reserve = float(self._reserve_credits or 0.0)
            slots_copy = {k: list(v) for k, v in self._core_slots.items() if v}
            draining_copy = {k: set(v) for k, v in self._core_draining.items() if v}
            exclusive_copy = dict(self._exclusive_owners)
            by_uid = {a.uid: a for a in self.accounts if a.uid}
            promotions = int(self._core_promotions or 0)
            evictions = int(self._core_evictions or 0)
            events = list(self._core_drops)
        all_uids = list(dict.fromkeys(
            [u for uids in slots_copy.values() for u in uids] + list(exclusive_copy.keys())
        ))
        counts = self.affinity.primary_counts(all_uids, now=now) if all_uids else {}
        expiries = self.affinity.soonest_expiries(all_uids) if all_uids else {}
        draining_all = sorted({u for dset in draining_copy.values() for u in dset if u in all_uids})
        models = {}
        for slot_key, uids in slots_copy.items():
            label = slot_key[2] if len(slot_key) >= 3 and slot_key[2] else "default"
            dset = draining_copy.get(slot_key, ())
            models[label] = [
                {
                    "uid": uid,
                    "remain": by_uid[uid].known_remain() if uid in by_uid else None,
                    "sessions": counts.get(uid, 0),
                    "max_sessions": max_sessions,
                    "active_concurrent": by_uid[uid].active_concurrent if uid in by_uid else 0,
                    "draining": uid in dset,
                    "exclusive": uid in exclusive_copy,
                    "soonest_ttl_sec": expiries.get(uid),
                }
                for uid in uids
            ]
        return {
            "enabled": size > 0,
            "core_pool_size": size,
            "core_max_sessions": max_sessions,
            "core_session_ttl_minutes": ttl_min,
            "reserve_credits": reserve,
            "promotions": promotions,
            "evictions": evictions,
            "draining_uids": draining_all,
            "exclusive_accounts": len(exclusive_copy),
            "exclusive_uids": sorted(exclusive_copy.keys()),
            "models": models,
            "recent_events": events,
        }

    def mark_core_state_dirty(self):
        with self._lock:
            self._mark_dirty_locked()
        self.affinity.mark_dirty()

    def export_core_state(self, force=False):
        now = time.time()
        with self._lock:
            self._cleanup_exclusive_locked(now=now)
            core_dirty = bool(self._core_dirty)
            dirty_seq = self._core_dirty_seq
            slots_list = [
                [list(key), list(uids)]
                for key, uids in self._core_slots.items() if uids
            ]
            exclusive_owners = dict(self._exclusive_owners)
            promotions = int(self._core_promotions or 0)
            evictions = int(self._core_evictions or 0)
        bindings = self.affinity.export_state(force=(force or core_dirty))
        if bindings is None and not force and not core_dirty:
            return None
        if bindings is None:
            bindings = self.affinity.export_state(force=True) or {}
        with self._lock:
            if self._core_dirty_seq == dirty_seq:
                self._core_dirty = False
        return {
            "version": 1,
            "saved_at": round(time.time(), 2),
            "core_promotions": promotions,
            "core_evictions": evictions,
            "core_slots": slots_list,
            "exclusive_owners": exclusive_owners,
            "bindings": bindings,
        }

    def restore_core_state(self, state):
        if not isinstance(state, dict):
            return {"restored_bindings": 0, "restored_slots": 0, "restored_exclusive": 0}
        now = time.time()
        with self._lock:
            valid_map = {
                a.uid: a for a in self.accounts
                if a.uid and not a.disabled
            }
            valid_uids = set(valid_map.keys())
        restored_bindings = self.affinity.import_state(
            state.get("bindings"), valid_uids=valid_uids)
        restored_slots = 0
        restored_exclusive = 0
        raw_slots = state.get("core_slots") or []
        raw_exclusive = state.get("exclusive_owners")
        with self._lock:
            size = int(self._core_size or 0)
            if size > 0 and isinstance(raw_slots, list):
                merged = wb_accounts.merge_legacy_core_slots(
                    raw_slots,
                    base_key_fn=lambda _kp: ("codearts", "", ""),
                    valid_uids=valid_uids,
                    affinity=self.affinity,
                    size=size,
                    priority_key_fn=lambda u: self._core_account_spec(valid_map[u])["sort_key"],
                )
                for slot_key, cleaned in merged.items():
                    if cleaned and slot_key not in self._core_slots:
                        self._core_slots[slot_key] = cleaned
                        restored_slots += 1
            if isinstance(raw_exclusive, dict):
                max_exclusive = len(valid_uids) // 2
                existing_owners = set(self._exclusive_owners.values())
                for uid, owner_key in raw_exclusive.items():
                    if len(self._exclusive_owners) >= max_exclusive:
                        break
                    uid_s = str(uid or "").strip()
                    key_s = str(owner_key or "").strip()
                    if (uid_s in valid_uids
                            and uid_s not in self._exclusive_owners
                            and key_s
                            and key_s not in existing_owners
                            and self.affinity.peek(key_s, now=now) == uid_s):
                        self._exclusive_owners[uid_s] = key_s
                        existing_owners.add(key_s)
                        restored_exclusive += 1
                        for slot_k, uids in list(self._core_slots.items()):
                            if uid_s in uids:
                                new_uids = [u for u in uids if u != uid_s]
                                if new_uids:
                                    self._core_slots[slot_k] = new_uids
                                else:
                                    self._core_slots.pop(slot_k, None)
            if self._core_promotions == 0 and isinstance(state.get("core_promotions"), int):
                self._core_promotions = max(0, state["core_promotions"])
            if self._core_evictions == 0 and isinstance(state.get("core_evictions"), int):
                self._core_evictions = max(0, state["core_evictions"])
        return {
            "restored_bindings": restored_bindings,
            "restored_slots": restored_slots,
            "restored_exclusive": restored_exclusive,
        }

    def acquire(self, acct):
        with acct._lock:
            if acct.active_concurrent >= acct.max_concurrent:
                return False
            acct.active_concurrent += 1
            acct.last_used = time.time()
            return True

    def release(self, acct):
        released = False
        with acct._lock:
            if acct.active_concurrent > 0:
                acct.active_concurrent -= 1
                released = True
        if released:
            # 在账号锁外唤醒排队者：被唤醒的线程会立刻 `pick()`，那里要
            # 遍历账号；持着 acct._lock 通知只会把唤醒拖到锁外，没有意义。
            with self._release_cond:
                self._release_cond.notify_all()

    def wait_for_slot(self, timeout):
        """等任一在飞请求归还名额；返回 True 表示被唤醒。

        只当提示用：调用方醒来后必须重新 `pick()`，因为名额可能被另一个
        等待者先抢走（也可能在进入 wait 前就已经归还）。
        """
        with self._release_cond:
            return self._release_cond.wait(max(0.0, float(timeout)))

    def busy_accounts(self, exclude=None, allowed_accounts=None, model=""):
        """健康、允许使用、但并发名额已满的账号。

        用来区分「账号池是空的/全在冷却」和「账号都在忙」：只有后者值得
        排队等待。不看 `has_model()`，与 `pick()` 的兜底选号口径保持一致。
        """
        exclude = set(exclude or ())
        now = time.time()
        with self._lock:
            accounts = list(self.accounts)
        return [acct for acct in accounts
                if acct.uid not in exclude
                and (allowed_accounts is None or acct.uid in allowed_accounts)
                and acct.healthy(now)
                and not (model and acct.model_disabled(model, now=now))
                and not (model and self._reserve_blocked(acct, model))
                and acct.active_concurrent >= acct.max_concurrent]

    def note_success(self, acct, model=None):
        if model:
            acct.clear_model_cooldown(model)
        changed = False
        with acct._lock:
            if acct.err_count or acct.cool_until or acct.last_error:
                acct.err_count = 0
                acct.cool_until = 0
                acct.last_error = ""
                changed = True
        if changed:
            self.save_state()

    def note_model_error(self, acct, model, message="", cooldown=MODEL_ERROR_COOLDOWN):
        """Isolate a single (account, model) failure without cooling the whole account."""
        acct.note_model_error(model, cooldown=cooldown)

    def exhaustion_summary(self, model="", exclude=None, allowed_accounts=None,
                           now=None, session_key=None):
        """Return structured breakdown explaining why no account could be picked."""
        now = time.time() if now is None else now
        exclude = set(exclude or ())
        with self._lock:
            accounts = list(self.accounts)
            self._cleanup_exclusive_locked(accounts, now=now)
            exclusive_map = dict(self._exclusive_owners)
        counts = {
            "total": 0, "healthy": 0, "disabled": 0, "cooling": 0,
            "model_blocked": 0, "reserve_blocked": 0,
            "exclusive_blocked": 0, "busy": 0, "excluded": 0,
        }
        for acct in accounts:
            if allowed_accounts is not None and acct.uid not in allowed_accounts:
                continue
            counts["total"] += 1
            owner = exclusive_map.get(acct.uid)
            if acct.disabled:
                counts["disabled"] += 1
            elif now < acct.cool_until:
                counts["cooling"] += 1
            elif model and acct.model_disabled(model, now=now):
                counts["model_blocked"] += 1
            elif model and self._reserve_blocked(acct, model):
                counts["reserve_blocked"] += 1
            elif owner and owner != session_key:
                counts["exclusive_blocked"] += 1
            elif acct.uid in exclude:
                counts["excluded"] += 1
            elif acct.active_concurrent >= acct.max_concurrent:
                counts["busy"] += 1
            else:
                counts["healthy"] += 1
        return counts

    def note_error(self, acct, message, soft=False, terminal=False,
                   cooldown=None):
        msg = str(message or "")[:200]
        with acct._lock:
            acct.last_error = msg
            if terminal:
                acct.disabled = True
                acct.disabled_reason = msg
            elif soft:
                delay = SOFT_COOLDOWN if cooldown is None else max(0.0, float(cooldown))
                acct.cool_until = time.time() + delay
            else:
                acct.err_count += 1
                if acct.err_count >= ERR_THRESHOLD:
                    acct.cool_until = time.time() + ERR_COOLDOWN
                    acct.err_count = 0
        if terminal:
            with self._lock:
                self._prune_core_uid_locked(acct.uid, "terminal_error")
        self.save_state()


_POOLS = {}
_POOLS_LOCK = threading.Lock()


def _sync_live_pool_config(accounts_dir, cfg):
    """配置写回后立刻把新参数同步到已存在的内存单例池。"""
    key = os.path.abspath(str(accounts_dir or "."))
    with _POOLS_LOCK:
        pool = _POOLS.get(key)
    if pool is None:
        return
    with pool._lock:
        pool.config = dict(cfg)
        for acct in list(pool.accounts):
            acct.max_concurrent = cfg.get("max_concurrent", 1)
        pool.apply_core_pool(config=cfg)


def _flush_all_pool_states():
    with _POOLS_LOCK:
        pools = list(_POOLS.values())
    for pool in pools:
        try:
            pool.flush_dirty_credits()
        except Exception:
            pass


atexit.register(_flush_all_pool_states)


def pool_for(accounts_dir, trigger_auto=True):
    """按 accounts_dir 取单例池；配置变化时刷新池配置。"""
    key = os.path.abspath(str(accounts_dir or "."))
    cfg = load_config(accounts_dir)
    with _POOLS_LOCK:
        pool = _POOLS.get(key)
        if pool is None:
            pool = CodeArtsPool(accounts_dir, cfg)
            _POOLS[key] = pool
        else:
            with pool._lock:
                pool.config = cfg
                for acct in list(pool.accounts):
                    acct.max_concurrent = cfg.get("max_concurrent", 1)
                pool.apply_core_pool(config=cfg)
    # 锁外触发：自动签到只做判断/记账，真正的领积分在后台线程里跑。
    if trigger_auto:
        _maybe_auto_checkin(pool)
    return pool


def invalidate_pool(accounts_dir=None):
    with _POOLS_LOCK:
        if accounts_dir is None:
            pools = list(_POOLS.values())
            _POOLS.clear()
        else:
            pool = _POOLS.pop(os.path.abspath(str(accounts_dir)), None)
            pools = [pool] if pool is not None else []
    for pool in pools:
        try:
            pool.flush_dirty_credits()
        except Exception:
            pass


# ---------------------------------------------------------------------------
# HTTP
# ---------------------------------------------------------------------------

_OPENER_CACHE = {}
_OPENER_LOCK = threading.Lock()
_DIRECT_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def _opener(proxy=""):
    """Build (and cache) an opener pinned to one proxy slot.

    Empty/blank means direct, and direct deliberately ignores the process
    environment proxies: a CodeArts account that is not bound to a slot must
    keep the pre-slot behaviour (no accidental HTTP_PROXY). One opener per
    proxy URL keeps each account's traffic on its own exit IP.
    """
    proxy = str(proxy or "").strip()
    if not proxy:
        return _DIRECT_OPENER
    with _OPENER_LOCK:
        opener = _OPENER_CACHE.get(proxy)
        if opener is None:
            opener = urllib.request.build_opener(
                urllib.request.ProxyHandler({"http": proxy, "https": proxy})
            )
            _OPENER_CACHE[proxy] = opener
        return opener


_DEFAULT_OPENER_FN = _opener


def _error_text(raw):
    try:
        parsed = json.loads(raw.decode("utf-8", "replace"))
    except Exception:
        return raw.decode("utf-8", "replace")[:500]
    if isinstance(parsed, dict):
        for key in ("error_msg", "message", "error_description", "error"):
            value = parsed.get(key)
            if isinstance(value, str) and value:
                return value[:500]
        code = parsed.get("error_code") or parsed.get("code")
        if code not in (None, "", 0, "0"):
            return "error_code=%s" % code
    return raw.decode("utf-8", "replace")[:500]


_POOL_IDENTITY_CTX = threading.local()


@contextlib.contextmanager
def _with_pool_identity(uid):
    """在当前调用线程内为 CodeArts 请求绑定稳定的账号连接池标识。"""
    ident = str(uid or "").strip()
    prev = getattr(_POOL_IDENTITY_CTX, "value", "")
    if ident:
        _POOL_IDENTITY_CTX.value = "codearts-uid:" + ident
    try:
        yield
    finally:
        _POOL_IDENTITY_CTX.value = prev


def _dpop_jwk_identity(token):
    try:
        head_b64 = str(token or "").split(".", 1)[0]
        if not head_b64:
            return ""
        raw = crypto.b64url_decode(head_b64)
        header = json.loads(raw.decode("utf-8"))
        jwk = header.get("jwk") if isinstance(header, dict) else None
        if not isinstance(jwk, dict):
            return ""
        return "codearts-dpop:" + json.dumps(
            {k: jwk.get(k) for k in ("kty", "crv", "x", "y")},
            sort_keys=True, separators=(",", ":"))
    except Exception:
        return ""


def _request_identity(headers=None, uid=""):
    """从显式账号 / 线程上下文 / CodeArts 请求头派生稳定的连接池标识。

    签名头 Authorization 每次请求都在变，若直接拿它做池键会次次 miss 并泄漏空闲槽位；
    优先使用稳定的账号 uid（token 刷新后仍复用），其次回落 STS token / DPoP 公钥，
    无任何账号凭据时返回空串走匿名池键，避免把多个有状态账号折叠成同一个键。
    """
    explicit_uid = str(uid or "").strip()
    if explicit_uid:
        return "codearts-uid:" + explicit_uid
    ctx_ident = getattr(_POOL_IDENTITY_CTX, "value", "")
    if ctx_ident:
        return ctx_ident
    pairs = headers.items() if hasattr(headers, "items") else (headers or ())
    dpop_value = ""
    for key, value in pairs:
        lowered = str(key or "").strip().lower()
        if lowered in ("x-security-token", "x-auth-token") and value:
            return "codearts-tok:" + str(value)
        if lowered == "dpop" and value and not dpop_value:
            dpop_value = value
    if dpop_value:
        dpop_id = _dpop_jwk_identity(dpop_value)
        if dpop_id:
            return dpop_id
    return ""


def _open_url(req, timeout=30.0, proxy="", identity=None):
    """优先经 wb_upstream_pool 复用 HTTP(S) 长连接；对齐 wb_accounts 的 TLS 桥 fail-closed。"""
    proxy = str(proxy or "").strip()
    if _opener is _DEFAULT_OPENER_FN:
        target_is_https = str(req.full_url).lower().startswith("https://")
        bridge_required = target_is_https and wb_upstream_pool.tls_bridge_required()
        if bridge_required and not wb_upstream_pool.enabled():
            raise CodeArtsUnavailable(
                "连不上上游服务：TLS bridge requires WB_UPSTREAM_KEEPALIVE to be enabled")
        if wb_upstream_pool.enabled():
            ident = (identity if identity is not None
                     else _request_identity(getattr(req, "headers", None)))
            try:
                return wb_upstream_pool.urlopen(
                    req, timeout=timeout, proxy=proxy, identity=ident)
            except wb_upstream_pool.PoolBypass:
                if bridge_required:
                    raise CodeArtsUnavailable(
                        "连不上上游服务：TLS bridge cannot handle this proxy or redirect")
    return _opener(proxy).open(req, timeout=timeout)


def _http(method, url, headers=None, body=None, timeout=30.0, proxy=""):
    """发一个普通 HTTP 请求，返回 (status, raw_bytes)。"""
    req_headers = dict(headers or {})
    if not any(str(k or "").strip().lower() == "user-agent" for k in req_headers):
        req_headers["User-Agent"] = CODEARTS_USER_AGENT
    req = urllib.request.Request(url, data=body, headers=req_headers,
                                 method=method)
    limit = ERROR_BODY_MAX * 4
    try:
        with _open_url(req, timeout=timeout, proxy=proxy,
                       identity=_request_identity(headers)) as resp:
            raw = resp.read(limit)
            if len(raw) >= limit:
                # 仅探知是否被截断（剩余 1 字节若存在），未读完时连接池 close 会自动丢弃
                if resp.read(1):
                    raise CodeArtsError("上游响应体超过 %d 字节上限" % limit,
                                        status=getattr(resp, "status", 502))
            return resp.status, raw
    except urllib.error.HTTPError as exc:
        try:
            raw = exc.read(ERROR_BODY_MAX)
        except Exception:
            raw = b""
        finally:
            try:
                exc.close()
            except Exception:
                pass
        return exc.code, raw
    except (urllib.error.URLError, socket.timeout, TimeoutError,
            ConnectionError, OSError, http.client.HTTPException,
            wb_upstream_pool.TlsBridgeUnavailable, ValueError, RuntimeError) as exc:
        reason = getattr(exc, "reason", None) or exc
        raise CodeArtsUnavailable(
            "连不上上游服务：%s - 请检查本机网络或代理。" % reason)


def _json_http(method, url, headers=None, body=None, timeout=30.0, proxy=""):
    status, raw = _http(method, url, headers, body, timeout, proxy)
    try:
        parsed = json.loads(raw.decode("utf-8", "replace"))
    except Exception:
        parsed = None
    if status >= 400:
        message = _error_text(raw)
        if status in (401, 403):
            raise CodeArtsAuthError(message, status=status)
        if status == 400:
            raise CodeArtsBadRequest(message, status=status)
        if status == 404:
            raise CodeArtsNotFound(message, status=status)
        raise CodeArtsError("上游返回 HTTP %s：%s" % (status, message),
                            status=status)
    if not isinstance(parsed, dict):
        raise CodeArtsError("上游返回了无法解析的响应：%s"
                            % raw[:200].decode("utf-8", "replace"))
    return parsed


def _normalize_token(payload):
    """把 oauth2/tokens 响应归一成统一结构。"""
    creds = payload.get("credentials") or {}
    legacy = payload.get("credential") or {}
    if not creds.get("security_token") and legacy.get("securitytoken"):
        creds = {
            "access_key_id": legacy.get("access") or "",
            "secret_access_key": legacy.get("secret") or "",
            "security_token": legacy.get("securitytoken") or "",
            "expiration": legacy.get("expires_at") or "",
        }
    return {
        "user_id": str(payload.get("user_id") or ""),
        "user_name": str(payload.get("user_name") or ""),
        "domain_id": str(payload.get("domain_id") or ""),
        "refresh_token": str(payload.get("refresh_token") or ""),
        "credentials": {
            "access_key_id": str(creds.get("access_key_id") or ""),
            "secret_access_key": str(creds.get("secret_access_key") or ""),
            "security_token": str(creds.get("security_token") or ""),
            "expiration": str(creds.get("expiration") or ""),
        },
    }


def request_token(form, dpop_jwk, timeout=30.0, proxy=""):
    url = STS_HOST + EP_OAUTH_TOKENS
    body = urllib.parse.urlencode(form).encode("utf-8")
    headers = {
        "Content-Type": "application/x-www-form-urlencoded",
        "DPoP": crypto.dpop_proof(dpop_jwk, url),
    }
    payload = _json_http("POST", url, headers, body, timeout, proxy)
    token = _normalize_token(payload)
    if not token["credentials"]["security_token"]:
        raise CodeArtsError("登录响应缺少 security_token：%s"
                            % json.dumps(payload, ensure_ascii=False)[:300])
    return token


def exchange_code(code, verifier, port, dpop_jwk, timeout=30.0):
    form = {
        "client_id": CLIENT_ID,
        "code": code,
        "code_verifier": verifier,
        "grant_type": "authorization_code",
        "redirect_uri": "http://127.0.0.1:%d%s" % (port, REDIRECT_PATH),
    }
    return request_token(form, dpop_jwk, timeout=timeout)


def refresh_token_for(auth, timeout=30.0, proxy=""):
    jwk = auth.get("dpop_private_key")
    if not isinstance(jwk, dict) or not jwk.get("d"):
        jwk = crypto.jwk_from_keypair(*crypto.generate_keypair())
    refresh_tok = str(auth.get("refresh_token") or "")
    resolved_cid = (
        client_id_from_refresh_token(refresh_tok)
        or str(auth.get("client_id") or "").strip()
        or CLIENT_ID
    )
    form = {
        "client_id": resolved_cid,
        "code_verifier": str(auth.get("code_verifier") or ""),
        "grant_type": "refresh_token",
        "refresh_token": refresh_tok,
    }
    with _with_pool_identity(auth.get("user_id") or ""):
        try:
            token = request_token(form, jwk, timeout, proxy)
            token["client_id"] = (
                client_id_from_refresh_token(token.get("refresh_token"))
                or resolved_cid
            )
            return token
        except CodeArtsBadRequest as exc:
            message = str(exc)
            lowered = message.lower()
            if ("invalid_grant" in lowered or "expiredrefreshtoken" in lowered
                    or "invaliddpopheader" in lowered
                    or "invalid client id" in lowered
                    or "has been used" in lowered
                    or "refresh code has expired" in lowered):
                raise CodeArtsAuthError(
                    "refresh_token 已失效或被拒，需要重新登录：%s" % message,
                    status=exc.status, permanent=True)
            raise


def poll_ticket(ticket_id, secret, timeout=30.0):
    url = SNAP_MANAGER + EP_LOGIN_TICKET + "?" + urllib.parse.urlencode(
        {"ticket_id": ticket_id, "secret": secret})
    headers = {"plugin-name": PLUGIN_NAME, "plugin-version": PLUGIN_VERSION}
    payload = _json_http("GET", url, headers, None, timeout)
    return _normalize_token(payload)


# ---------------------------------------------------------------------------
# 华为云签名请求
# ---------------------------------------------------------------------------

def _signed_headers(acct, method, url, headers, body):
    cred = acct.credential()
    return crypto.sign_request(
        method, url, headers, body,
        cred["access_key_id"], cred["secret_access_key"],
        cred["security_token"])


def signed_get(acct, url, headers=None, timeout=30.0, agent_type=""):
    base = {"Content-Type": "application/json", "X-Language": "zh-cn"}
    if agent_type:
        base["Agent-Type"] = agent_type
    base.update(headers or {})
    signed = _signed_headers(acct, "GET", url, base, b"")
    with _with_pool_identity(getattr(acct, "uid", "")):
        return _json_http("GET", url, signed, None, timeout,
                          getattr(acct, "proxy", ""))


def signed_post(acct, url, payload, headers=None, timeout=30.0, agent_type=""):
    raw = json.dumps(payload or {}, ensure_ascii=False).encode("utf-8", "replace")
    base = {"Content-Type": "application/json", "X-Language": "zh-cn"}
    if agent_type:
        base["Agent-Type"] = agent_type
    base.update(headers or {})
    signed = _signed_headers(acct, "POST", url, base, raw)
    with _with_pool_identity(getattr(acct, "uid", "")):
        return _json_http("POST", url, signed, raw, timeout,
                          getattr(acct, "proxy", ""))


# ---------------------------------------------------------------------------
# 模型目录
# ---------------------------------------------------------------------------

_STATIC_MODEL_ALIASES = {
    "snap-chat": "GLM-5.2", "glm-5.2": "GLM-5.2",
    "glm-5.1": "GLM-5.1", "glm-4.7": "GLM-4.7",
    "qwen3-vl-235b": "Qwen3-VL-235B",
    "qwen3.5-397b-a17b-vl": "Qwen3.5-397B-A17B-VL",
    "qwen3.6-27b-vl": "Qwen3.6-27B-VL",
}


def _canonical_model_key(model):
    """池级模型键规范化（合并大小写及 snap-chat -> glm-5.2 等别名）。"""
    mid = str(model or "").strip()
    if not mid:
        return "default"
    lower = mid.lower()
    for seed in SEED_KNOWN_MODELS + SEED_BENEFIT_MODELS:
        if seed.lower() == lower:
            return seed.lower()
    return _STATIC_MODEL_ALIASES.get(lower, mid).lower()


def _canonical_model(acct, model):
    mid = str(model or "").strip()
    if not mid:
        return mid
    lower = mid.lower()
    for item in acct.models or ():
        if str(item.get("id") or "").lower() == lower:
            return str(item["id"])
    for seed in SEED_KNOWN_MODELS + SEED_BENEFIT_MODELS:
        if seed.lower() == lower:
            return seed
    return _STATIC_MODEL_ALIASES.get(lower, mid)


#: CodeArts models known to read images even when a discovery source omits
#: `supports_images`. Deliberately CodeArts-specific: several overlapping ids
#: are marked as vision by other catalogues, but the CodeArts backend answers
#: "The request model is not multimodal" for them.
_KNOWN_VISION_IDS = {
    "qwen3-vl-235b", "qwen3.5-397b-a17b-vl",
    "qwen3.6-27b-vl", "kimi-k2.6-vl",
}


def _known_vision(mid):
    """Fallback vision metadata when a discovery source omits the flag."""
    return str(mid or "").strip().lower() in _KNOWN_VISION_IDS


def _wb_catalog_limits(mid):
    """Context/output limits from the WorkBuddy catalog for the same model id.

    CodeArts' builtin list often omits context_window/max_tokens. For ids that
    are the same backend model, the WorkBuddy catalogue has the spec; use it as
    a fallback rather than advertising no limit at all.
    """
    key = str(mid or "").strip().lower()
    if not key:
        return 0, 0
    try:
        import wb_catalog
        for table in (wb_catalog.STATIC_MODELS, wb_catalog.STATIC_CN_MODELS):
            for item in table:
                if str(item.get("id") or "").strip().lower() != key:
                    continue
                return (int(item.get("maxInputTokens") or 0),
                        int(item.get("maxOutputTokens") or 0))
    except Exception:
        pass
    return 0, 0


def _merge_models(sets):
    merged = {}
    for source, items in sets:
        for item in items or []:
            mid = str(item.get("id") or "").strip()
            if not mid:
                continue
            key = mid.lower()
            current = merged.get(key)
            if current is None:
                merged[key] = {
                    "id": mid,
                    "name": str(item.get("name") or mid),
                    "context_window": int(item.get("context_window") or 0),
                    "max_tokens": int(item.get("max_tokens") or 0),
                    "desc": str(item.get("desc") or ""),
                    "benefit": bool(item.get("benefit")),
                    "supports_images": (item.get("supports_images")
                                        if isinstance(item.get("supports_images"), bool)
                                        else None),
                    "model_category": str(item.get("model_category") or ""),
                    "credits": str(item.get("credits") or ""),
                }
                continue
            if not current.get("context_window") and item.get("context_window"):
                current["context_window"] = int(item.get("context_window"))
            if not current.get("max_tokens") and item.get("max_tokens"):
                current["max_tokens"] = int(item.get("max_tokens"))
            if item.get("benefit"):
                current["benefit"] = True
            if not current.get("desc") and item.get("desc"):
                current["desc"] = item["desc"]
            if item.get("supports_images") is True:
                current["supports_images"] = True
            elif (item.get("supports_images") is False
                  and current.get("supports_images") is None):
                current["supports_images"] = False
            if not current.get("model_category") and item.get("model_category"):
                current["model_category"] = item["model_category"]
            if not current.get("credits") and item.get("credits"):
                current["credits"] = item["credits"]
    return list(merged.values())


def _fetch_agent_models(acct, timeout):
    url = SNAP_HOST + EP_AGENT_LIST + "?" + urllib.parse.urlencode(
        {"offset": 0, "limit": 100, "is_primary_agent": "true"})
    listing = signed_get(acct, url, timeout=timeout, agent_type="PromptCenter")
    agents = listing.get("agents") or []
    agent_id = ""
    for item in agents:
        alias = item.get("alias") or {}
        if (item.get("agent_name") == "CodeAgent"
                and alias.get("alias_zh_cn") == "智能体"
                and item.get("show_in_ide")):
            agent_id = str(item.get("agent_id") or "")
            break
    if not agent_id:
        for item in agents:
            if item.get("is_primary_agent"):
                agent_id = str(item.get("agent_id") or "")
                break
    if not agent_id and agents:
        agent_id = str(agents[0].get("agent_id") or "")
    if not agent_id:
        return []
    detail_url = SNAP_HOST + EP_AGENT_DETAIL + "?" + urllib.parse.urlencode(
        {"agent_id": agent_id})
    detail = signed_get(acct, detail_url, timeout=timeout,
                        agent_type="PromptCenter")
    models = ((detail.get("gpts") or {}).get("models") or [])
    out = []
    for item in models:
        params = item.get("model_parameters") or {}
        mid = (item.get("model_name") or item.get("model_id")
               or item.get("model_alias") or params.get("model_id") or "")
        if not mid:
            continue
        supports = params.get("supports_images", item.get("supports_images"))
        out.append({
            "id": str(mid),
            "name": str(mid),
            "context_window": int(params.get("context_window") or 0),
            "max_tokens": int(params.get("max_tokens") or 0),
            "desc": str(params.get("model_desc") or ""),
            "benefit": False,
            "supports_images": (supports if isinstance(supports, bool) else None),
            "model_category": str(params.get("model_category")
                                  or item.get("model_category") or ""),
        })
    return out


def _credit_label(rows):
    """The multiplier a request normally pays, in the catalogue's `x0.18` form.

    `credit` holds one row per input-length tier and, on some models, one per
    time slot. An `off_peak` row is a discount (its `before_display_ratio` is
    the regular rate), so it must not be advertised as the model's price. A
    model without a usable row stays blank: no multiplier does not mean free.
    """
    for row in rows if isinstance(rows, list) else ():
        if not isinstance(row, dict):
            continue
        if row.get("time_slot_id") not in (None, "", "default"):
            continue
        text = str(row.get("ratio_display") or "").strip().lower()
        if not text.endswith("x"):
            continue
        try:
            float(text[:-1])
        except ValueError:
            continue
        return "x" + text[:-1]
    return ""


def _fetch_builtin_models(acct, timeout):
    data = signed_get(acct, SNAP_HOST + EP_MODEL_BUILTIN,
                      timeout=timeout, agent_type="PromptCenter")
    out = []
    for item in data.get("builtinModels") or []:
        mid = item.get("model_id") or item.get("model_name") or ""
        if not mid:
            continue
        out.append({
            "id": str(mid),
            "name": str(mid),
            "context_window": int(item.get("context_window") or 0),
            "max_tokens": int(item.get("max_tokens") or 0),
            "desc": str(item.get("model_desc") or ""),
            "benefit": False,
            "supports_images": (item.get("supports_images")
                                if isinstance(item.get("supports_images"), bool)
                                else None),
            "model_category": str(item.get("model_category") or ""),
            "credits": _credit_label(item.get("credit")),
        })
    return out


def _claim_benefit(acct, timeout):
    try:
        signed_post(acct, BENEFIT_HOST + EP_BENEFIT_CLAIM, {},
                    timeout=timeout)
    except CodeArtsError:
        pass


def _fetch_benefit_models(acct, timeout, auto_claim=True):
    if auto_claim:
        _claim_benefit(acct, timeout)
    data = signed_get(acct, BENEFIT_HOST + EP_BENEFIT_CONFIG,
                      timeout=timeout)
    out = []
    result = data.get("result") or {}
    for item in result.get("models") or []:
        mid = item.get("model_id") or item.get("model_name") or ""
        if not mid:
            continue
        out.append({
            "id": str(mid),
            "name": str(item.get("model_name") or mid),
            "context_window": int(item.get("context_window") or 0),
            "max_tokens": int(item.get("max_tokens") or 0),
            "desc": str(item.get("model_desc") or ""),
            "benefit": True,
            "supports_images": (item.get("supports_images")
                                if isinstance(item.get("supports_images"), bool)
                                else None),
            "model_category": str(item.get("model_category") or ""),
        })
    return out


def _fetch_models_impl(acct, timeout=20.0, auto_claim=True,
                       expected_generation=None):
    """三路发现并原子写入账号目录；单路失败不影响其他路。"""
    from concurrent.futures import ThreadPoolExecutor, as_completed
    sets = []
    errors = []
    tasks = {
        "agent": lambda: _fetch_agent_models(acct, timeout),
        "builtin": lambda: _fetch_builtin_models(acct, timeout),
        "benefit": lambda: _fetch_benefit_models(acct, timeout, auto_claim),
    }
    with ThreadPoolExecutor(max_workers=3) as executor:
        futures = {executor.submit(fn): name for name, fn in tasks.items()}
        for future in as_completed(futures):
            name = futures[future]
            try:
                items = future.result()
                if items:
                    sets.append((name, items))
            except CodeArtsError as exc:
                errors.append("%s: %s" % (name, exc))
            except Exception as exc:
                errors.append("%s: %s" % (name, exc))
    merged = _merge_models(sets)
    with acct._models_lock:
        if (expected_generation is not None
                and acct._models_generation != expected_generation):
            return list(acct.models)
        if not merged:
            # 全失败：保留旧目录；没有旧目录就用种子。
            if acct.models:
                return list(acct.models)
            merged = _merge_models([("seed", [
                {"id": mid, "name": mid,
                 "benefit": mid.lower() in {m.lower() for m in SEED_BENEFIT_MODELS},
                 "supports_images": _known_vision(mid)}
                for mid in SEED_MODELS])])
        acct.models = merged
        acct.model_benefit = {str(m["id"]).lower(): bool(m.get("benefit"))
                              for m in merged}
        acct.models_fetched_at = time.time()
        return list(acct.models)


def fetch_models(acct, timeout=20.0, auto_claim=True):
    """三路发现并写入账号目录；单路失败不影响其他路。

    三路互不依赖，并行跑：最坏等待从「3 × timeout」降到「1 × timeout」。
    """
    return _fetch_models_impl(acct, timeout=timeout, auto_claim=auto_claim)


_DEFAULT_FETCH_MODELS_FN = fetch_models


def _refresh_models_async(acct, timeout, auto_claim, expected_generation):
    """SWR 后台刷新账号模型目录，失败时保留已有缓存绝不影响线上请求。"""
    try:
        with acct._models_lock:
            if acct._models_generation != expected_generation:
                return
        try:
            _ensure_token(acct)
        except CodeArtsError:
            pass
        if fetch_models is _DEFAULT_FETCH_MODELS_FN:
            _fetch_models_impl(acct, timeout=timeout, auto_claim=auto_claim,
                               expected_generation=expected_generation)
        else:
            fetch_models(acct, timeout=timeout, auto_claim=auto_claim)
    except Exception:  # noqa: BLE001 - 后台异步刷新不能抛未捕获异常
        pass
    finally:
        with acct._models_lock:
            acct._models_refreshing = False


def ensure_models(acct, force=False, timeout=20.0):
    cfg = acct.pool.config
    ttl = float(cfg.get("models_ttl_seconds") or DEFAULTS["models_ttl_seconds"])
    auto_claim = cfg.get("benefit_auto_claim", True)
    now = time.time()
    with acct._models_lock:
        age = now - (acct.models_fetched_at or 0)
        if acct.models and not force and age < min(ttl, CATALOG_TTL):
            return list(acct.models)
        if acct.models and not force:
            since_attempt = now - (acct._models_last_attempt_at or 0)
            if (not acct._models_refreshing
                    and since_attempt >= CATALOG_MIN_INTERVAL):
                acct._models_refreshing = True
                acct._models_last_attempt_at = now
                gen = acct._models_generation
                try:
                    threading.Thread(
                        target=_refresh_models_async,
                        args=(acct, timeout, auto_claim, gen),
                        name="codearts-models-swr",
                        daemon=True,
                    ).start()
                except Exception:
                    acct._models_refreshing = False
            return list(acct.models)
    with acct._models_fetch_lock:
        with acct._models_lock:
            now2 = time.time()
            age2 = now2 - (acct.models_fetched_at or 0)
            if not force and acct.models:
                if age2 < min(ttl, CATALOG_TTL):
                    return list(acct.models)
                return list(acct.models)
            if force:
                acct._models_generation += 1
            acct._models_last_attempt_at = now2
            gen = acct._models_generation
        try:
            if fetch_models is _DEFAULT_FETCH_MODELS_FN:
                return _fetch_models_impl(acct, timeout=timeout,
                                          auto_claim=auto_claim,
                                          expected_generation=gen)
            return fetch_models(acct, timeout=timeout, auto_claim=auto_claim)
        except CodeArtsError:
            with acct._models_lock:
                if acct.models:
                    return list(acct.models)
            raise


def model_entries(config):
    """所有账号目录的并集 + 种子；给 `/v1/models` 用。"""
    pool = pool_for(config["accounts_dir"])
    sets = []
    for acct in list(pool.accounts):
        try:
            _ensure_token(acct)
        except CodeArtsError:
            pass
        try:
            ensure_models(acct, timeout=8.0)
        except CodeArtsError:
            pass
        if acct.models:
            sets.append(("account", acct.models))
    merged = _merge_models(sets)
    if not merged:
        merged = _merge_models([("seed", [
            {"id": mid, "name": mid,
             "benefit": mid.lower() in {m.lower() for m in SEED_BENEFIT_MODELS},
             "supports_images": _known_vision(mid)}
            for mid in SEED_MODELS])])
    now = int(time.time())
    out = []
    for item in merged:
        entry = {
            "id": item["id"],
            "object": "model",
            "created": now,
            "owned_by": "codearts",
            "provider": "codearts",
            "name": item.get("name") or item["id"],
        }
        ctx = int(item.get("context_window") or 0)
        out_tokens = int(item.get("max_tokens") or 0)
        if not ctx or not out_tokens:
            wb_ctx, wb_out = _wb_catalog_limits(item["id"])
            ctx = ctx or wb_ctx
            out_tokens = out_tokens or wb_out
        if ctx:
            entry["context_window"] = ctx
            entry["context_length"] = ctx
            entry["max_input_tokens"] = ctx
        if out_tokens:
            entry["max_tokens"] = out_tokens
            entry["max_output_tokens"] = out_tokens
            entry["max_completion_tokens"] = out_tokens
            entry["max_output"] = out_tokens
        if item.get("benefit"):
            entry["benefit"] = True
        if item.get("credits"):
            entry["credits"] = item["credits"]
        supports = item.get("supports_images")
        if not isinstance(supports, bool):
            supports = _known_vision(item["id"])
        vision = bool(supports)
        inputs = ["text"] + (["image"] if vision else [])
        # Same convention set WorkBuddy emits: clients read different spellings
        # for vision support, and some clients need input modalities.
        entry["capabilities"] = {"vision": vision, "tool_calls": True}
        entry["supports_vision"] = vision
        entry["supports_images"] = vision
        entry["supports_tool_calls"] = True
        entry["vision"] = vision
        entry["multimodal"] = vision
        entry["abilities"] = {"vision": vision, "functionCall": True,
                              "function_call": True}
        entry["input_modalities"] = inputs
        entry["output_modalities"] = ["text"]
        entry["modalities"] = {"input": inputs, "output": ["text"]}
        entry["architecture"] = {
            "input_modalities": inputs,
            "output_modalities": ["text"],
            "modality": "+".join(inputs) + "->text",
        }
        if item.get("desc"):
            entry["description"] = item["desc"]
        if item.get("model_category"):
            entry["category"] = item["model_category"]
        efforts = REASONING_EFFORTS.get(str(item["id"]).lower())
        if efforts:
            entry["reasoning_efforts"] = list(efforts)
            entry["supports_reasoning"] = True
            capabilities = entry.setdefault(
                "capabilities", {"vision": False, "tool_calls": True})
            capabilities["reasoning"] = True
        if str(item["id"]).lower() == "glm-5.3-flash":
            entry["reasoning_can_disable"] = False
            entry["always_reasoning"] = True
        out.append(entry)
    return out


def models_meta(config):
    pool = pool_for(config["accounts_dir"])
    stamps = [a.models_fetched_at for a in pool.accounts if a.models_fetched_at]
    return {
        "source": "codearts",
        "fetched_at": max(stamps) if stamps else None,
        "stale": False,
        "accounts": len(pool.accounts),
    }


def invalidate_models():
    with _POOLS_LOCK:
        pools = list(_POOLS.values())
    for pool in pools:
        for acct in pool.accounts:
            with acct._models_lock:
                acct.models = []
                acct.model_benefit = {}
                acct.models_fetched_at = 0
                acct._models_last_attempt_at = 0.0
                acct._models_generation += 1


def refresh_models(config):
    pool = pool_for(config["accounts_dir"])
    total = 0
    for acct in list(pool.accounts):
        try:
            ensure_models(acct, force=True, timeout=20.0)
            total += len(acct.models)
        except CodeArtsError:
            pass
    entries = model_entries(config)
    return {"ok": True, "models": len(entries),
            "catalog": models_meta(config)}


# ---------------------------------------------------------------------------
# 聊天
# ---------------------------------------------------------------------------

def _valid_chat_id(value):
    text = str(value or "").strip()
    return len(text) == 32 and all(c in "0123456789abcdefABCDEF" for c in text)


def _extract_message_text(content):
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts = []
        for piece in content:
            if isinstance(piece, str):
                parts.append(piece)
            elif isinstance(piece, dict):
                txt = piece.get("text")
                if txt is None:
                    txt = piece.get("content")
                if txt is not None:
                    parts.append(str(txt))
        return "".join(parts)
    return ""


def _derive_chat_id(session_key, messages):
    import hashlib
    if session_key:
        return hashlib.sha256(str(session_key).encode("utf-8", "backslashreplace")).hexdigest()[:32]
    for item in messages or ():
        if isinstance(item, dict) and item.get("role") == "user":
            text = _extract_message_text(item.get("content"))
            if text:
                return hashlib.sha256(("codearts:" + text).encode("utf-8", "backslashreplace")).hexdigest()[:32]
    return secrets.token_hex(16)


def _ot_session_id(acct):
    """账号级稳定的会话 id：同一账号永远同一个，重启 / 续期都不变。"""
    import hashlib
    raw = "codearts-ot-session:" + str(getattr(acct, "uid", "") or "")
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]


def _ot_session_enabled():
    """默认发送会话头；WB_CODEARTS_OT_SESSION=0 时退回旧行为（便于对照）。"""
    value = os.environ.get("WB_CODEARTS_OT_SESSION", "").strip().lower()
    return value not in ("0", "false", "no", "off")


def _flatten_content(content):
    """Normalize text/image content parts for CodeArts.

    CodeArts accepts OpenAI-style content arrays on `/api/v2/chat/completions`:
    `{"type":"text","text":...}` and
    `{"type":"image_url","image_url":{"url":"data:..." | "https://..."}}`.
    Text-only content is still flattened to a string so existing requests keep
    their exact wire shape; any image part switches the message to a structured
    array. Anthropic `image` blocks and Responses `input_image` parts are
    normalized to the same `image_url` shape.
    """
    if content is None:
        return ""
    if isinstance(content, str):
        return content
    if not isinstance(content, list):
        return str(content)
    parts = []
    for piece in content:
        if isinstance(piece, str):
            parts.append({"type": "text", "text": piece})
            continue
        if not isinstance(piece, dict):
            continue
        ptype = str(piece.get("type") or "")
        if ptype in ("text", "input_text", "output_text", "summary_text"):
            text = piece.get("text")
            if text is not None:
                parts.append({"type": "text", "text": str(text)})
            continue
        if ptype not in ("image_url", "input_image", "image") \
                and "image_url" not in piece:
            continue
        raw = piece.get("image_url") or piece.get("url")
        url = ""
        if isinstance(raw, dict):
            url = str(raw.get("url") or "")
        elif raw:
            url = str(raw)
        if not url and isinstance(piece.get("source"), dict):
            source = piece["source"]
            stype = str(source.get("type") or "")
            if stype == "base64":
                media = str(source.get("media_type") or "image/png")
                data = str(source.get("data") or "")
                if data:
                    url = "data:%s;base64,%s" % (media, data)
            elif stype == "url":
                url = str(source.get("url") or "")
        if not url and piece.get("data"):
            mime = str(piece.get("mimeType")
                       or piece.get("mime_type") or "image/png")
            url = "data:%s;base64,%s" % (mime, piece["data"])
        if url:
            image = {"url": url}
            if isinstance(raw, dict) and raw.get("detail"):
                image["detail"] = str(raw["detail"])
            parts.append({"type": "image_url", "image_url": image})
    if any(part.get("type") == "image_url" for part in parts):
        return parts
    return "".join(str(part.get("text") or "") for part in parts)


def _resolve_accounts_dir():
    """Resolve the live gateway accounts directory (respecting --accounts-dir)."""
    import sys
    proxy_mod = sys.modules.get("wb_proxy")
    if proxy_mod is not None:
        live_dir = getattr(proxy_mod, "ACCOUNTS_DIR", None)
        if live_dir:
            return live_dir
    return os.environ.get("ACCOUNTS_DIR") or None


def _normalize_bmp_images(messages):
    """Compatibility shim: shared vision image policy handles BMP and friends."""
    import wb_image_format
    try:
        return wb_image_format.normalize_payload({"messages": messages}, _resolve_accounts_dir())
    except wb_image_format.ImageConversionBusyError as exc:
        raise CodeArtsBusy("图片格式转换队列繁忙，请稍后重试：%s" % str(exc)[:120])
    except Exception as exc:
        raise CodeArtsBadRequest("图片格式转换失败：%s" % str(exc)[:120])


def build_chat_body(payload, session_key=None):
    """把客户端载荷收敛成 CodeArts `/api/v2/chat/completions` 的请求体。"""
    if not isinstance(payload, dict):
        raise CodeArtsBadRequest("request body must be a JSON object")
    from wb_proxy import (cleanup_orphan_tool_calls, merge_adjacent_tool_calls,
                          normalize_roles, normalize_tools,
                          reorder_early_tool_results, repack_tool_result_blocks,
                          strip_replay_boundaries)
    # 只发 Go 版 chatBodyV2 会发的字段；客户端多出来的采样/格式字段一律丢掉，
    # 避免华为网关对未知字段返回 400。
    allowed = {
        "model", "messages", "temperature", "top_p", "max_tokens",
        "max_completion_tokens", "reasoning_effort", "tools", "tool_choice",
        # Verified against the CodeArts upstream: it accepts these and applies
        # them, but the earlier narrow allow-list silently dropped them.
        "stop", "frequency_penalty", "presence_penalty", "seed",
        "response_format", "top_k", "parallel_tool_calls",
    }
    body = {str(k): v for k, v in payload.items() if str(k) in allowed}
    body["model"] = str(payload.get("model") or "GLM-5.2")
    effort_text = _requested_effort(payload)
    allowed_efforts = REASONING_EFFORTS.get(_canonical_model_key(body["model"]))
    if effort_text:
        if allowed_efforts and effort_text not in allowed_efforts:
            if effort_text in ("off", "disabled", "false", "0"):
                effort_text = "none" if "none" in allowed_efforts else allowed_efforts[0]
            elif effort_text == "none" and "none" not in allowed_efforts:
                # Always-thinking models cannot disable reasoning; use their
                # first accepted level instead of failing the whole request.
                effort_text = allowed_efforts[0]
            elif effort_text == "medium" and "high" in allowed_efforts:
                effort_text = "high"
            elif effort_text == "minimal" and "low" in allowed_efforts:
                effort_text = "low"
            else:
                raise CodeArtsBadRequest(
                    "reasoning_effort must be one of %s for %s"
                    % ("/".join(allowed_efforts), body["model"]))
        body["reasoning_effort"] = effort_text
    else:
        body.pop("reasoning_effort", None)
    messages = normalize_roles(payload.get("messages") or [])
    messages = [m for m in messages if isinstance(m, dict)]
    flattened = []
    for message in messages:
        if isinstance(message.get("content"), list):
            message = dict(message)
            message["content"] = _flatten_content(message.get("content"))
        flattened.append(message)
    messages = flattened
    messages, _ = merge_adjacent_tool_calls(messages)
    messages, _ = reorder_early_tool_results(messages)
    messages, _ = repack_tool_result_blocks(messages)
    messages, _ = cleanup_orphan_tool_calls(messages)
    if not messages:
        raise CodeArtsBadRequest("messages is empty")
    body["messages"] = strip_replay_boundaries(messages)
    # CodeArts builds its own chat body and therefore bypasses the generic
    # normalize_tools() pass. A client tool entry without a usable
    # ``function`` object (``{"type": "function"}``, a bare server tool such
    # as ``{"type": "web_search"}``, or a flat ``{"name": ...}`` declaration)
    # is forwarded as-is and the upstream rejects the whole request with
    # "Tool function cannot empty". Repair the common shapes and drop the
    # entries that still cannot satisfy the function schema.
    normalize_tools(body)
    # 指定函数名时 CodeArts 只认字符串 required：把工具清单收窄到该函数，
    # 再把 tool_choice 改成 required（与 Go 版 nativeTools 一致）。
    tools = body.get("tools")
    choice = body.get("tool_choice")
    if isinstance(choice, dict):
        function = choice.get("function") or {}
        name = function.get("name") if isinstance(function, dict) else ""
        if name and isinstance(tools, list):
            filtered = [tool for tool in tools
                        if isinstance(tool, dict)
                        and isinstance(tool.get("function"), dict)
                        and tool["function"].get("name") == name]
            if filtered:
                body["tools"] = filtered
                body["tool_choice"] = "required"
            else:
                body.pop("tool_choice", None)
        else:
            body.pop("tool_choice", None)
    if not body.get("tools"):
        body.pop("tool_choice", None)
    stop = body.get("stop")
    if isinstance(stop, str):
        body["stop"] = [stop]
    if body.get("max_completion_tokens") is not None and body.get("max_tokens") is None:
        body["max_tokens"] = body.pop("max_completion_tokens")
    if "top_p" in body and body["top_p"] is not None:
        raw_top_p = body["top_p"]
        if isinstance(raw_top_p, bool) or not isinstance(raw_top_p, (int, float)):
            raise CodeArtsBadRequest("top_p 必须为 (0, 1] 范围内的数值", status=400, code="invalid_top_p")
        if (isinstance(raw_top_p, float) and not math.isfinite(raw_top_p)) or raw_top_p <= 0 or raw_top_p > 1:
            raise CodeArtsBadRequest("top_p 必须在 (0, 1] 范围内（CodeArts 不接受 top_p <= 0）", status=400, code="invalid_top_p")
    chat_id = payload.get("conversation_id")
    if not _valid_chat_id(chat_id):
        chat_id = _derive_chat_id(session_key, messages)
    body["chat_id"] = chat_id
    body["prompt_cache_key"] = chat_id
    body["stream"] = True
    body["tool_stream"] = True
    # CodeArts 不接受 image/bmp / image/tiff 等格式：发出前按全局视觉图片策略转码。
    _normalize_bmp_images(body.get("messages"))
    return body


def refresh_chat_id(body, payload, session_key):
    """在派生出 session_key 后同步刷新 body.chat_id 与 prompt_cache_key。"""
    if not session_key or not isinstance(body, dict):
        return
    if _valid_chat_id((payload or {}).get("conversation_id")):
        return
    chat_id = _derive_chat_id(session_key, body.get("messages"))
    body["chat_id"] = chat_id
    body["prompt_cache_key"] = chat_id


def _chat_headers(acct, chat_id, session_id, benefit):
    headers = {
        "Content-Type": "application/json",
        "Accept": "text/event-stream",
        "x-auth-token": acct.auth.get("cloud_dragon_token") or "",
        "x-snap-traceid": secrets.token_hex(16),
        "X-Language": "zh-cn",
        "app-id": "CodeAgent3.0",
        "is_confidential": "false",
    }
    if benefit:
        headers[HEADER_MAAS_TYPE] = MAAS_BENEFIT
    return headers


class CodeArtsStream(object):
    """把华为云 SSE 包成 wb-hub 回程处理器能吃的行迭代器。

    wb-hub 的 `_chat_stream_response` / `aggregate_stream` 只认标准 OpenAI
    chunk（choices[].delta / finish_reason / usage）。这里把 CodeArts 的
    `text` 全文快照、`output` 终态和顶层 `delta` 都归一成标准 chunk。
    """

    def __init__(self, raw, model, acct, pool):
        self.raw = raw
        self.model = model
        self.acct = acct
        self.pool = pool
        self._wb_billed_model = model
        self._pending = b""
        self._pending_lines = deque()
        self._done = False
        self._finish_sent = False
        self._last_text = ""
        self._usage = None
        self._created = int(time.time())
        self._credit_baseline = None
        self._credit_baseline_ready = False
        self._credit_finalized = False
        self._credit_inflight_held = False
        self._last_credit_usage = None
        self._closed = False
        self._close_lock = threading.Lock()

    def __del__(self):
        try:
            self._release_credit_inflight()
        except Exception:
            pass

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    def abort_preflight(self):
        """Close the raw response on preflight error without releasing pool slot."""
        with self._close_lock:
            if self._closed:
                return
            self._closed = True
        try:
            self.raw.close()
        except Exception:
            pass
        self._release_credit_inflight()

    def close(self):
        with self._close_lock:
            if self._closed:
                return
            self._closed = True
        try:
            self.raw.close()
        except Exception:
            pass
        try:
            self.pool.release(self.acct)
        except Exception:
            pass

    def _acquire_credit_inflight(self):
        with self.acct._credit_state_lock:
            if not self._credit_inflight_held:
                self.acct._credit_inflight += 1
                self._credit_inflight_held = True

    def _release_credit_inflight(self):
        acct = getattr(self, "acct", None)
        if acct is None:
            return
        with acct._credit_state_lock:
            if self._credit_inflight_held:
                acct._credit_inflight = max(0, acct._credit_inflight - 1)
                self._credit_inflight_held = False

    def adopt_credit_baseline(self, source):
        """Transfer pre-sampled baseline and inflight credit token from setup."""
        self.seed_credit_baseline(source._credit_baseline)
        with self.acct._credit_state_lock:
            if source._credit_inflight_held and not self._credit_inflight_held:
                source._credit_inflight_held = False
                self._credit_inflight_held = True

    # ---- 积分结算 ----
    def seed_credit_baseline(self, used):
        """Attach the cumulative-used snapshot taken before the chat POST."""
        try:
            self._credit_baseline = None if used is None else float(used)
            self._credit_baseline_ready = used is not None
        except (TypeError, ValueError):
            self._credit_baseline = None
            self._credit_baseline_ready = False

    def take_credit_baseline(self):
        """Sample the account's cumulative used-credit counter before a POST.

        Once ``_credit_settled_used`` has been established within
        ``CREDIT_BASELINE_TTL``, reuse that in-memory high-water mark under a
        nanosecond lock instead of blocking TTFT with a synchronous GET.
        """
        self._acquire_credit_inflight()
        now = time.time()
        with self.acct._credit_state_lock:
            settled = self.acct._credit_settled_used
            settled_age = now - (self.acct._credit_settled_at or 0.0)
            if settled is not None and settled_age < CREDIT_BASELINE_TTL:
                self.seed_credit_baseline(settled)
                return settled
        with self.acct._credit_sample_lock:
            now = time.time()
            with self.acct._credit_state_lock:
                settled = self.acct._credit_settled_used
                settled_age = now - (self.acct._credit_settled_at or 0.0)
                if settled is not None and settled_age < CREDIT_BASELINE_TTL:
                    self.seed_credit_baseline(settled)
                    return settled
            current = _sample_credit_used(self.acct)
            if current is not None:
                with self.acct._credit_state_lock:
                    settled = self.acct._credit_settled_used
                    latest_end = self.acct._credit_last_end_date or self.acct._credit_rollback_end_date or ""
                    other_inflight = (
                        self.acct._credit_inflight
                        - (1 if self._credit_inflight_held else 0)
                    ) > 0
                    if settled is None or (current >= settled):
                        now_ts = time.time()
                        peak = self.acct._credit_rollback_peak
                        prev_end = self.acct._credit_rollback_end_date or ""
                        same_cycle = not latest_end or not prev_end or latest_end == prev_end
                        if (peak is not None and same_cycle and current < peak
                                and (now_ts - (self.acct._credit_rollback_at or 0.0)) <= CREDIT_ROLLBACK_GUARD_SECONDS):
                            # Keep rollback peak intact across short dips so a quick bounce-back is not double-billed.
                            pass
                        else:
                            self.acct._credit_rollback_peak = None
                            if latest_end:
                                self.acct._credit_rollback_end_date = latest_end
                        self.acct._credit_settled_used = current
                        self.acct._credit_settled_at = now_ts
                        self.acct._credit_explicit_pending = 0.0
                    elif not other_inflight:
                        _record_credit_rollback(
                            self.acct, settled, current, latest_end, time.time())
            self.seed_credit_baseline(current)
        return self._credit_baseline

    def finish_credit_sample(self, usage):
        """把累计已用积分的前后差值写入本次 usage。

        重复调用必须幂等；采样失败或计数回退（套餐切换/刷新）时，不改动
        usage。上游直接返回非零 credit 时保留该值，并在下一次累计采样中
        扣掉已声明的部分，避免重复记账。返回值是最终 usage。

        同一账号的请求可能重叠，而上游只提供累计已用积分。用账号级
        high-water mark 结算可以保证总量不重复：某个请求先结算后，其他请求
        只能从已经结算到的水位继续计算；因此并发请求中可能有一个请求记 0，
        但所有成功请求的 credit 总和与上游累计增量一致。
        """
        if self._credit_finalized:
            return self._last_credit_usage
        self._credit_finalized = True
        self._last_credit_usage = usage
        try:
            if not isinstance(usage, dict):
                return usage
            if not self._credit_baseline_ready or self._credit_baseline is None:
                return usage
            try:
                explicit_credit = float(usage.get("credit") or 0)
            except (TypeError, ValueError):
                explicit_credit = 0.0
            if explicit_credit > 0:
                # The upstream supplied the amount for this request. Keep it as
                # the row value, but remember it until a cumulative sample proves
                # the charge has landed. A snapshot taken before this request
                # settles must not be mistaken for a post-charge total.
                with self.acct._credit_sample_lock:
                    with self.acct._credit_state_lock:
                        if self.acct._credit_settled_used is not None:
                            self.acct._credit_explicit_pending += explicit_credit
                return usage
            try:
                _ensure_token(self.acct)
                with self.acct._credit_sample_lock:
                    info = fetch_account_info(
                        self.acct, timeout=5.0, update_cache=False)
                    with self.acct._credit_state_lock:
                        settled = self.acct._credit_settled_used
                        if settled is None:
                            settled = float(self._credit_baseline)
                            self.acct._credit_settled_used = settled
                            self.acct._credit_settled_at = time.time()
                        prev_end = self.acct._credit_rollback_end_date or ""
                    used, end_date = _valid_credit_total_sample(
                        self.acct, info, settled=settled, prev_end=prev_end)
                    if used is None:
                        return usage
                    _apply_valid_credits_cache(self.acct, info)
                    now_ts = time.time()
                    with self.acct._credit_state_lock:
                        if end_date:
                            self.acct._credit_last_end_date = end_date
                        settled = self.acct._credit_settled_used
                        if settled is None:
                            settled = float(self._credit_baseline)
                            self.acct._credit_settled_used = settled
                            self.acct._credit_settled_at = now_ts
                        if used < settled:
                            # The counter can go backwards after a package renewal.
                            # Check independent credit inflight count (not active_concurrent,
                            # which close() decrements before record_upstream_usage()).
                            other_inflight = (
                                self.acct._credit_inflight
                                - (1 if self._credit_inflight_held else 0)
                            ) > 0
                            if not other_inflight:
                                _record_credit_rollback(
                                    self.acct, settled, used, end_date, now_ts)
                            return usage
                        peak = self.acct._credit_rollback_peak
                        peak_end = getattr(self.acct, "_credit_rollback_end_date", "") or ""
                        floor = settled
                        if peak is not None:
                            within_guard = (now_ts - (self.acct._credit_rollback_at or 0.0)) <= CREDIT_ROLLBACK_GUARD_SECONDS
                            same_cycle = not end_date or not peak_end or end_date == peak_end
                            if within_guard and same_cycle:
                                # Keep floor at pre-rollback peak during the guard window so neither
                                # lagged intermediate values (< peak) nor full bounce-backs (>= peak) double-bill.
                                floor = max(settled, peak)
                                if used >= peak:
                                    self.acct._credit_rollback_peak = None
                                    if end_date:
                                        self.acct._credit_rollback_end_date = end_date
                                else:
                                    self.acct._credit_settled_used = max(settled, used)
                                    self.acct._credit_settled_at = now_ts
                                    return usage
                            else:
                                self.acct._credit_rollback_peak = None
                                if end_date:
                                    self.acct._credit_rollback_end_date = end_date
                        elif end_date:
                            self.acct._credit_rollback_end_date = end_date
                        unaccounted = used - floor
                        pending = self.acct._credit_explicit_pending
                        if unaccounted >= pending:
                            delta = unaccounted - pending
                            self.acct._credit_settled_used = used
                            self.acct._credit_settled_at = now_ts
                            self.acct._credit_explicit_pending = 0.0
                        else:
                            # This sample predates the explicit charge. Keep the
                            # pending amount for the next request instead of charging
                            # it to a request that has no upstream credit of its own.
                            delta = unaccounted
                            self.acct._credit_settled_used = used
                            self.acct._credit_settled_at = now_ts
                    if delta <= 0:
                        return usage
                    usage = dict(usage)
                    usage["credit"] = round(delta, 4)
                    self._last_credit_usage = usage
                    return usage
            except Exception:
                return usage
        finally:
            self._release_credit_inflight()

    @staticmethod
    def _is_role_only_frame(data):
        """Return True if SSE JSON is only an initial assistant role prelude chunk."""
        try:
            payload = json.loads(data.decode("utf-8", "replace"))
        except Exception:
            return False
        if not isinstance(payload, dict):
            return False
        if payload.get("error_code") or payload.get("code") not in (None, "", 0, "0"):
            return False
        if "text" in payload or "output" in payload or "delta" in payload:
            return False
        if isinstance(payload.get("usage"), dict) and payload.get("usage"):
            return False
        choices = payload.get("choices")
        if not isinstance(choices, list) or not choices:
            return False
        choice = choices[0] if isinstance(choices[0], dict) else {}
        if choice.get("finish_reason"):
            return False
        delta = choice.get("delta")
        if not isinstance(delta, dict):
            return False
        if (delta.get("content") or delta.get("reasoning_content")
                or delta.get("reasoning") or delta.get("tool_calls")):
            return False
        return True

    def preflight(self):
        """缓冲纯 role 首包直至拿到实质内容或内嵌业务错误，确保前置可换号或回 4xx。"""
        while True:
            line = self.raw.readline()
            if not line:
                return
            stripped = line.strip()
            if not stripped.startswith(b"data:"):
                continue
            data = stripped[5:].strip()
            if not data:
                continue
            norm = line if line.endswith(b"\n") else line + b"\n"
            self._pending_lines.append(norm)
            if data == b"[DONE]":
                return
            self._raise_embedded(data)
            if self._is_role_only_frame(data) and len(self._pending_lines) < 64:
                continue
            return

    def _raise_embedded(self, data, in_stream=False):
        text = data.decode("utf-8", "replace")
        if text == "[DONE]":
            return
        try:
            payload = json.loads(text)
        except Exception:
            return
        if not isinstance(payload, dict):
            return
        err_obj = payload.get("error") if isinstance(payload.get("error"), dict) else None
        code = (
            payload.get("error_code")
            or payload.get("code")
            or (err_obj.get("code") or err_obj.get("error_code") if err_obj else None)
        )
        msg = (
            payload.get("error_msg")
            or (err_obj.get("message") or err_obj.get("error_msg") if err_obj else None)
            or payload.get("message")
            or (payload.get("error") if isinstance(payload.get("error"), str) else None)
        )
        acct_uid = getattr(self.acct, "uid", None)
        err = None
        if code not in (None, "", 0, "0"):
            err = _classify_upstream_error(
                code, str(msg or text)[:300], status=None, account_uid=acct_uid)
        elif msg and not payload.get("choices"):
            err = _classify_upstream_error(
                "", str(msg)[:300], status=None, account_uid=acct_uid)
        if err is not None:
            if in_stream and isinstance(err, CodeArtsBadRequest):
                lowered = str(err).lower()
                err_code_low = str(getattr(err, "code", "") or "").strip().lower()
                if ("request param is invalid" in lowered
                        or "request model is not multimodal" in lowered
                        or "tool function cannot empty" in lowered
                        or err_code_low in ("invalid_param", "001001005", "001001044", "001001020")):
                    # 同一句话在两种位置含义不同：首包就被拒，说明请求确实不合法；
                    # 流已经跑起来之后才吐，是上游中途放弃（实测集中在 138~142 秒，
                    # 同样的请求重试往往就过了）。当成终态 400 会让客户端把整轮
                    # 判为不可重试并放弃，所以这里改成可重试 429 + 独立 code。
                    raise CodeArtsUpstreamError(
                        str(err), status=429, code="UPSTREAM_STREAM_REJECTED")
            raise err

    def _chunk(self, delta, finish=None):
        payload = {
            "id": "chatcmpl-codearts",
            "object": "chat.completion.chunk",
            "created": self._created,
            "model": self.model,
            "choices": [{"index": 0, "delta": delta or {},
                         "finish_reason": finish}],
        }
        return ("data: " + json.dumps(payload, ensure_ascii=False) + "\n\n").encode("utf-8")

    def _text_delta(self, text):
        if text is None:
            return b""
        text = str(text)
        if text == self._last_text:
            return b""
        if text.startswith(self._last_text):
            delta = text[len(self._last_text):]
        else:
            delta = text
        self._last_text = text
        return self._chunk({"content": delta}) if delta else b""

    def __iter__(self):
        while not self._done:
            if self._pending_lines:
                line = self._pending_lines.popleft()
            elif self._pending:
                line, self._pending = self._pending, b""
            else:
                line = self.raw.readline()
            if not line:
                break
            stripped = line.strip()
            if not stripped.startswith(b"data:"):
                continue
            data = stripped[5:].strip()
            if not data:
                continue
            text = data.decode("utf-8", "replace")
            if text == "[DONE]":
                self._done = True
                break
            self._raise_embedded(data, in_stream=True)
            try:
                payload = json.loads(text)
            except Exception:
                continue
            if not isinstance(payload, dict):
                continue
            usage = payload.get("usage")
            if isinstance(usage, dict):
                self._usage = usage
            choices = payload.get("choices")
            if isinstance(choices, list) and choices:
                choice = choices[0] if isinstance(choices[0], dict) else {}
                delta = choice.get("delta")
                if not isinstance(delta, dict):
                    message = choice.get("message")
                    if isinstance(message, dict):
                        delta = {"role": message.get("role") or "assistant",
                                 "content": message.get("content")}
                        if message.get("tool_calls"):
                            delta["tool_calls"] = message["tool_calls"]
                    else:
                        delta = {}
                out = {
                    "id": payload.get("id") or "chatcmpl-codearts",
                    "object": "chat.completion.chunk",
                    "created": int(payload.get("created") or self._created),
                    "model": payload.get("model") or self.model,
                    "choices": [{
                        "index": choice.get("index", 0),
                        "delta": delta,
                        "finish_reason": choice.get("finish_reason"),
                    }],
                }
                yield ("data: " + json.dumps(out, ensure_ascii=False) + "\n\n").encode("utf-8")
                if choice.get("finish_reason"):
                    self._finish_sent = True
                continue
            # 顶层 delta（部分 CodeArts 事件）
            delta = payload.get("delta")
            if isinstance(delta, dict):
                yield self._chunk(delta)
                continue
            # 全文快照
            if "text" in payload:
                text_value = str(payload.get("text") or "")
                if text_value.strip() == "[DONE]" or text_value.strip().lower() == "done":
                    self._done = True
                    break
                chunk = self._text_delta(text_value)
                if chunk:
                    yield chunk
                continue
            # 终态 output 数组
            output = payload.get("output")
            if isinstance(output, list):
                text_out = "".join(
                    str(item.get("text") or "") for item in output
                    if isinstance(item, dict) and item.get("type") == "output_text")
                chunk = self._text_delta(text_out)
                if chunk:
                    yield chunk
        if not self._finish_sent:
            yield self._chunk({}, "stop")
        if self._usage:
            yield ("data: " + json.dumps({
                "id": "chatcmpl-codearts",
                "object": "chat.completion.chunk",
                "created": self._created,
                "model": self.model,
                "choices": [{"index": 0, "delta": {}, "finish_reason": None}],
                "usage": self._usage,
            }, ensure_ascii=False) + "\n\n").encode("utf-8")
        yield b"data: [DONE]\n\n"


def _sync_account_auth_from_disk(acct):
    """若磁盘上已有另一进程写入的新一代登录态，热同步回内存；同代旧文件不覆盖内存过期判定。"""
    pool = getattr(acct, "pool", None)
    accounts_dir = getattr(pool, "accounts_dir", None) if pool is not None else None
    disk = load_auth_file(accounts_dir, acct.uid)
    if not isinstance(disk, dict):
        return False
    disk_rt = str(disk.get("refresh_token") or "")
    mem_rt = str(acct.auth.get("refresh_token") or "")
    disk_ct = str(disk.get("cloud_dragon_token") or "")
    mem_ct = str(acct.auth.get("cloud_dragon_token") or "")
    disk_exp = _parse_expiration(disk.get("expiration"))
    mem_exp = acct.expires_at()
    disk_upd = int(disk.get("updated_at") or 0)
    mem_upd = int(acct.auth.get("updated_at") or 0)
    newer_generation = (
        (disk_rt and disk_rt != mem_rt)
        or (disk_ct and disk_ct != mem_ct and disk_exp > mem_exp)
        or (disk_upd > mem_upd and disk_exp > mem_exp)
    )
    if newer_generation:
        merged = dict(acct.auth)
        merged.update(disk)
        acct.auth = merged
        return True
    return False


def _ensure_token(acct, force=False, min_force_age=FORCE_REFRESH_MIN_AGE):
    """保证 STS Token 可用；返回是否实际换得/同步了新一代凭证。"""
    if not force and not acct.expiring_soon() and not acct.expired():
        return False
    prior_ct = str(acct.auth.get("cloud_dragon_token") or "")
    # refresh_token 为单次旋转一次性凭据：老一代在刷新后会立即作废。
    # 先取进程内单账号锁，再取同账号跨进程文件锁并在锁内从磁盘重载最新 auth，
    # 确保蓝绿 300s 重叠期内旧进程绝不会拿已消费的旧 refresh_token 重刷。
    pool = getattr(acct, "pool", None)
    accounts_dir = getattr(pool, "accounts_dir", None) if pool is not None else None
    with acct._refresh_lock:
        if str(acct.auth.get("cloud_dragon_token") or "") != prior_ct and not acct.expired():
            return True
        with _account_file_lock(accounts_dir, acct.uid):
            _sync_account_auth_from_disk(acct)
            if str(acct.auth.get("cloud_dragon_token") or "") != prior_ct and not acct.expired():
                return True
            if not force and not acct.expiring_soon() and not acct.expired():
                return False
            if force and not acct.expired():
                try:
                    age = time.time() - float(acct.auth.get("updated_at") or 0)
                except (TypeError, ValueError):
                    age = min_force_age
                if age < float(min_force_age or 0):
                    return False
            try:
                token = refresh_token_for(acct.auth, proxy=acct.proxy)
            except CodeArtsAuthError as exc:
                exc.permanent = True
                if pool is not None:
                    pool.note_error(acct, str(exc), terminal=True)
                raise
            except CodeArtsError:
                if acct.expired() or force:
                    raise
                return False
            acct.update_auth(token)
            return True


def _is_concurrency_message(message):
    text = str(message or "").lower()
    return ("并发会话" in text or "tm.00001041" in text
            or "81111" in text
            or "concurrent session" in text or "maximum number of active"
            in text)


def _is_credit_exhausted_message(message):
    """Whether a 400 means the account's credit package is empty.

    This is a recoverable account-level condition, not a malformed client
    request. Treat it like a soft 429 so the router cools the account and
    rotates instead of retrying the same zero-credit account forever.
    """
    text = str(message or "").lower()
    return ("4291" in text
            or "积分已耗尽" in text
            or "积分不足" in text
            or "credit exhausted" in text
            or "credits exhausted" in text
            or "insufficient credit" in text
            or "insufficient credits" in text)


def _is_auth_gateway_message(code, message):
    joined = (str(code or "") + " " + str(message or "")).lower()
    return ("apig.0301" in joined or "decrypt token fail" in joined
            or "apig.0602" in joined or "security token has expired" in joined)


def _is_moderation_code_or_keyword(message):
    text = str(message or "").lower()
    return ("content_filter" in text or "moderation" in text
            or "content_blocked" in text
            or "敏感词" in text or "安全审核" in text
            or "内容审核" in text or "违规内容" in text)


def _is_refusal_phrase(message):
    text = str(message or "").lower()
    return ("抱歉，我无法提供" in text
            or "抱歉,我无法提供" in text
            or "抱歉我无法提供" in text
            or "无法提供关于您提问" in text
            or "i cannot provide advice" in text
            or "sorry, i cannot" in text
            or "cannot assist with" in text)


def _is_moderation_message(message):
    return _is_moderation_code_or_keyword(message) or _is_refusal_phrase(message)


def _is_cloudwaf_message(code, message, status=None):
    """识别华为云 CloudWAF / 安全策略拦截（非账号故障，不冷却不轮换）。"""
    if status not in (None, 403, 405, 418):
        return False
    joined = (str(code or "") + " " + str(message or "")).lower()
    if any(tok in joined for tok in (
        "cloudwaf", "hwcloudwaf", "hws_waf", "blocked by waf",
        "blocked by cloudwaf", "access denied by security policy",
    )):
        return True
    if "<html" in joined and re.search(r"\bwaf\b", joined):
        return True
    return False


def _is_rate_limit_message(message):
    text = str(message or "").lower()
    return ("too many requests" in text
            or "rate limit" in text
            or "tokens per minute" in text
            or "requests per minute" in text
            or "tpm limit" in text
            or "rpm limit" in text
            or "quota exceeded" in text)


def _classify_upstream_error(code, message, status=None, account_uid=None):
    """Map CodeArts HTTP / embedded SSE error codes into typed pool exceptions.

    Order matters: credit exhaustion (`4291`) must precede generic `429`/TPM
    checks, and model-scoped permissions (`002002009`, `4004.200`, `TM.000010051`)
    must precede generic invalid-param/4xx errors so healthy sibling models on
    the same account are never cooled.
    """
    code_str = str(code or "").strip()
    joined = (code_str + " " + str(message or "")).lower()
    if _is_credit_exhausted_message(code_str + " " + str(message or "")):
        return CodeArtsUpstreamError(message, status=429, code="CREDIT_EXHAUSTED")
    if status == 504 or "apig.0203" in joined or "backend timeout" in joined:
        return CodeArtsGatewayTimeout(
            message, status=504, code=code_str or "APIG.0203",
            account_uid=account_uid)
    if _is_cloudwaf_message(code_str, message, status=status):
        return CodeArtsBadRequest(message, status=403, code="cloudwaf_blocked")
    if _is_auth_gateway_message(code_str, message):
        return CodeArtsAuthError(message, status=401, code=code_str or "APIG.0301",
                                 permanent=False)
    if "4004.200" in joined or "benefit not found" in joined:
        return CodeArtsModelError(message, status=400, code="InferHub.4004.200")
    if "002002009" in joined or "not registered" in joined:
        return CodeArtsModelError(message, status=404, code="002002009")
    if ("tm.000010051" in joined or "无权调用该模型" in joined
            or "无权调用" in joined or "no permission" in joined):
        return CodeArtsModelError(message, status=403, code=code_str or "TM.000010051")
    if "image_url.url field is unsafe" in joined:
        hint = "图片未通过上游安全审核，请更换图片、移除会话历史中的旧图片或新开对话后重试"
        msg_text = str(message or "").strip()
        full_msg = "%s（%s）" % (hint, msg_text) if msg_text else hint
        return CodeArtsBadRequest(full_msg, status=400, code=code_str or str(status or 400))
    if (status in (None, 400, 403)
            and (_is_moderation_code_or_keyword(joined) or _is_refusal_phrase(message))):
        return CodeArtsBadRequest(message, status=400, code="content_blocked")
    if ("001001005" in joined or "001001044" in joined or "001001020" in joined
            or "request param is invalid" in joined
            or "message role cannot empty" in joined
            or "request model is not multimodal" in joined
            or "tool function cannot empty" in joined):
        return CodeArtsBadRequest(message, status=400, code=code_str or str(status or 400))
    if _is_concurrency_message(joined) or status == 429 or _is_rate_limit_message(joined):
        return CodeArtsUpstreamError(
            message, status=429,
            code=code_str or ("TM.00001041" if _is_concurrency_message(joined) else "429"))
    if status == 400:
        return CodeArtsBadRequest(message, status=400, code=code_str or "400")
    if isinstance(status, int) and status >= 500:
        # 500 / 502 / 503 等上游后端临时错误：不是账号问题，不打冷却，透传状态码。
        return CodeArtsServerError(
            "CodeArts 返回 HTTP %s：%s" % (status, message),
            status=status, code=code_str or str(status),
            account_uid=account_uid)
    return CodeArtsUpstreamError(message, status=status, code=code_str or None)


def _model_output_limit(acct, model):
    """Advertised output limit for the canonical CodeArts model."""
    key = str(model or "").strip().lower()
    for item in acct.models or ():
        if str(item.get("id") or "").strip().lower() != key:
            continue
        for field in ("max_tokens", "max_output_tokens",
                      "max_completion_tokens"):
            try:
                value = int(item.get(field) or 0)
            except (TypeError, ValueError):
                value = 0
            if value > 0:
                return value
    try:
        _ctx, value = _wb_catalog_limits(model)
        if value > 0:
            return value
    except Exception:
        pass
    return DEFAULT_MAX_OUTPUT_TOKENS


#: Context windows for CodeArts model ids that the bundled WorkBuddy tables do
#: not list. CodeArts advertises these in its own catalogue, but a freshly
#: started gateway has not fetched that yet, and requests can arrive before the
#: first discovery finishes.
_CONTEXT_FALLBACKS = {
    "deepseek-v4.1-flash-1017": 1_048_576,
}


def _model_context_limit(acct, model):
    """Advertised context window (prompt + completion) for the model.

    Lookup order: account's own catalogue -> exact/base ``_CONTEXT_FALLBACKS``
    -> exact/base bundled WorkBuddy tables. 0 means unknown (do not guess).
    """
    key = str(model or "").strip().lower()
    for item in acct.models or ():
        if not isinstance(item, dict):
            continue
        if str(item.get("id") or "").strip().lower() != key:
            continue
        for field in ("context_window", "context_length", "max_input_tokens"):
            raw_val = item.get(field)
            if isinstance(raw_val, bool):
                continue
            try:
                value = int(raw_val or 0)
            except (TypeError, ValueError):
                value = 0
            if value > 0:
                return value

    candidates = [model]
    base = re.sub(r"-\d{3,}$", "", str(model or "").strip())
    if base and base.lower() != key:
        candidates.append(base)
    for candidate in candidates:
        ctx = _CONTEXT_FALLBACKS.get(str(candidate or "").strip().lower())
        if ctx:
            return ctx
    for candidate in candidates:
        try:
            ctx, _value = _wb_catalog_limits(candidate)
            if ctx > 0:
                return ctx
        except Exception:
            pass
    return 0


#: Bytes-per-token for prompt text (calibrated on CJK/code traffic, ~3.6 B/tok).
_PROMPT_BYTES_PER_TOKEN = 3.6

#: Minimum output reservation worth keeping before rejecting with 400.
_MIN_OUTPUT_RESERVE = 1024

#: Total base64 image payload a single request may carry (9.5 MiB).
#: Measured upstream cutoff sits between 9.03 MB (200) and 10.10 MB (400).
MAX_REQUEST_IMAGE_BYTES = 9_961_472  # 9.5 MiB


def _image_payload_bytes(upstream_body):
    """Total encoded image bytes in request messages (iterative, never matches tool schemas)."""
    total = 0

    def payload_of(part):
        raw = part.get("image_url") or part.get("url") or part.get("source")
        blob = ""
        if isinstance(raw, dict):
            blob = str(raw.get("url") or raw.get("data") or "")
            if not blob and isinstance(raw.get("source"), dict):
                blob = str(raw["source"].get("data") or "")
        elif raw:
            blob = str(raw)
        if not blob and part.get("data"):
            blob = str(part["data"])
        return len(blob.encode("utf-8", "ignore"))

    stack = []
    if isinstance(upstream_body, dict) and "messages" in upstream_body:
        msgs = upstream_body.get("messages")
        if isinstance(msgs, list):
            for msg in msgs:
                if isinstance(msg, dict) and "content" in msg:
                    stack.append((msg.get("content"), True))
    else:
        stack.append((upstream_body, True))

    while stack:
        value, in_content = stack.pop()
        if isinstance(value, (list, tuple)):
            for item in value:
                stack.append((item, in_content))
            continue
        if not isinstance(value, dict):
            continue
        if in_content:
            part_type = str(value.get("type") or "")
            if part_type in ("image_url", "input_image", "image") or "image_url" in value:
                total += payload_of(value)
                continue
            if part_type == "tool_result" and "content" in value:
                stack.append((value.get("content"), True))
                continue
        for key, item in value.items():
            stack.append((item, in_content and key == "content"))
    return total


def _check_image_budget(upstream_body):
    """Refuse a request whose encoded images exceed the upstream's tolerance."""
    total = _image_payload_bytes(upstream_body)
    if total <= MAX_REQUEST_IMAGE_BYTES:
        return
    raise CodeArtsBadRequest(
        "本次请求的图片总量 %.1f MB，超过本网关的限制 %.1f MB"
        "（上游约在 9.5~10 MB 之间开始拒绝）。"
        "请减少截图数量或先压缩图片再重试（例如先裁剪到需要的区域）。"
        % (total / 1048576.0, MAX_REQUEST_IMAGE_BYTES / 1048576.0),
        status=400, code="image_payload_too_large")


def _estimate_prompt_tokens(upstream_body):
    """Rough prompt-token estimate excluding raw base64 image blobs (iterative, recursion-safe)."""
    image_count = 0
    text_bytes = 0
    stack = []
    if isinstance(upstream_body, dict) and "messages" in upstream_body:
        for k, v in upstream_body.items():
            if k == "messages" and isinstance(v, list):
                stack.append((k, False))
                for msg in v:
                    if isinstance(msg, dict):
                        for mk, mv in msg.items():
                            stack.append((mk, False))
                            stack.append((mv, mk == "content"))
                    else:
                        stack.append((msg, False))
            else:
                stack.append((k, False))
                stack.append((v, False))
    else:
        stack.append((upstream_body, False))

    while stack:
        value, in_content = stack.pop()
        if value is None:
            continue
        if isinstance(value, str):
            text_bytes += len(value.encode("utf-8", "ignore"))
            continue
        if isinstance(value, (list, tuple)):
            for item in value:
                stack.append((item, in_content))
            continue
        if isinstance(value, dict):
            if in_content:
                part_type = str(value.get("type") or "")
                if part_type in ("image_url", "input_image", "image") or "image_url" in value:
                    image_count += 1
                    for key, item in value.items():
                        if key in ("image_url", "url", "source", "data"):
                            continue
                        stack.append((key, False))
                        stack.append((item, False))
                    continue
            for key, item in value.items():
                stack.append((key, False))
                stack.append((item, in_content and key == "content"))
            continue
        text_bytes += len(str(value).encode("utf-8", "ignore"))

    return int(text_bytes / _PROMPT_BYTES_PER_TOKEN) + image_count * 1500


def _fit_context_window(acct, model, body):
    """Shrink output reservation when prompt + completion exceeds context_window."""
    context = _model_context_limit(acct, model)
    if context <= 0:
        return

    prompt_tokens = _estimate_prompt_tokens(body)
    key = "max_tokens" if body.get("max_tokens") is not None else (
        "max_completion_tokens" if body.get("max_completion_tokens") is not None
        else "")
    explicit = body.get(key) if key else None
    try:
        reserve = int(explicit) if explicit is not None else _model_output_limit(acct, model)
    except (TypeError, ValueError):
        reserve = _model_output_limit(acct, model)
    if reserve <= 0:
        return

    available = context - prompt_tokens
    if available >= reserve:
        return

    if available < _MIN_OUTPUT_RESERVE:
        raise CodeArtsBadRequest(
            "对话上下文超出模型上限：估算 prompt 约 %d tokens，"
            "模型上下文窗口 %d tokens，放不下最小输出预留 %d tokens。"
            "请压缩对话历史后重试（客户端一般有 /compact 或新建会话）。"
            % (prompt_tokens, context, _MIN_OUTPUT_RESERVE),
            status=400, code="context_window_exceeded")
    body[key or "max_tokens"] = available


def _clamp_output_tokens(acct, model, body):
    """Keep an explicit output limit within what CodeArts advertises."""
    key = "max_tokens" if body.get("max_tokens") is not None else (
        "max_completion_tokens" if body.get("max_completion_tokens") is not None
        else "")
    if not key:
        return
    raw = body.get(key)
    if isinstance(raw, bool):
        raise CodeArtsBadRequest("%s must be a positive integer" % key,
                                 status=400)
    try:
        requested = int(raw)
    except (TypeError, ValueError):
        raise CodeArtsBadRequest("%s must be a positive integer" % key,
                                 status=400)
    if requested <= 0:
        raise CodeArtsBadRequest("%s must be a positive integer" % key,
                                 status=400)
    limit = _model_output_limit(acct, model)
    if requested > limit:
        body[key] = limit


CREDIT_ROLLBACK_GUARD_SECONDS = 300.0


def _valid_credit_total_sample(acct, info, settled=None, prev_end=""):
    """Extract validated cumulative used credits from fetch_account_info().

    Rejects empty/unpopulated metric frames (amount <= 0 and used <= 0) and
    transient 0.0 drops on the same package end_date when a non-zero prior
    reading exists. Returns (used_float, end_date_str) or (None, "").
    """
    if not isinstance(info, dict):
        return None, ""
    total = ((info.get("credits") or {}).get("total") or {})
    raw_used = total.get("used")
    if raw_used is None:
        return None, ""
    try:
        used = float(raw_used)
    except (TypeError, ValueError):
        return None, ""
    raw_amount = total.get("amount")
    if raw_amount is not None:
        try:
            if float(raw_amount) <= 0.0 and used <= 0.0:
                return None, ""
        except (TypeError, ValueError):
            pass
    end_date = str(info.get("end_date") or "")
    cached = getattr(acct, "credits_cache", None)
    if used <= 0.0:
        if settled is not None and settled > 1.0:
            if not prev_end or not end_date or prev_end == end_date:
                return None, end_date
        if isinstance(cached, dict):
            try:
                cached_used = float(cached.get("used") or 0.0)
            except (TypeError, ValueError):
                cached_used = 0.0
            cached_end = str(cached.get("end_date") or "")
            if cached_used > 1.0 and (not cached_end or not end_date or cached_end == end_date):
                return None, end_date
    return used, end_date


def _apply_valid_credits_cache(acct, info):
    """Persist validated credits snapshot to acct.credits_cache without trusting 0 glitches."""
    if not isinstance(info, dict):
        return
    credits = info.get("credits") or {}
    total = credits.get("total") or {}
    if total.get("remain") is None:
        return
    try:
        remain_val = float(total.get("remain") or 0)
        amount_val = float(total.get("amount") or 0)
        used_val = float(total.get("used") or 0)
        expiring_val = float(total.get("expiring") or 0)
    except (TypeError, ValueError):
        return
    if amount_val <= 0.0 and used_val <= 0.0:
        return
    end_date = str(info.get("end_date") or "")
    cached = getattr(acct, "credits_cache", None)
    if used_val <= 0.0 and isinstance(cached, dict):
        try:
            cached_used = float(cached.get("used") or 0.0)
        except (TypeError, ValueError):
            cached_used = 0.0
        cached_end = str(cached.get("end_date") or "")
        if cached_used > 1.0 and (not cached_end or not end_date or cached_end == end_date):
            return
    acct.credits_cache = {
        "remain": remain_val,
        "amount": amount_val,
        "used": used_val,
        "expiring": expiring_val,
        "package": info.get("package_name") or "",
        "end_date": end_date,
        "fetched_at": acct.info_fetched_at or time.time(),
    }
    if getattr(acct, "pool", None) is not None:
        acct.pool.maybe_persist_credits(acct)


def _record_credit_rollback(acct, settled, used, end_date, now):
    """Remember pre-rollback peak when cumulative counter temporarily dips on the same cycle."""
    prev_end = getattr(acct, "_credit_rollback_end_date", "") or ""
    if end_date and prev_end and prev_end != end_date:
        acct._credit_rollback_peak = None
        acct._credit_rollback_at = 0.0
        acct._credit_rollback_end_date = end_date
        acct._credit_settled_used = used
        acct._credit_settled_at = now
        acct._credit_explicit_pending = 0.0
        return
    existing_peak = acct._credit_rollback_peak
    if existing_peak is not None and (now - (acct._credit_rollback_at or 0.0)) > CREDIT_ROLLBACK_GUARD_SECONDS:
        existing_peak = None
    peak = settled if existing_peak is None else max(settled, existing_peak)
    acct._credit_rollback_peak = peak
    acct._credit_rollback_at = now
    if end_date:
        acct._credit_rollback_end_date = end_date
    acct._credit_settled_used = used
    acct._credit_settled_at = now
    acct._credit_explicit_pending = 0.0


def _sample_credit_used(acct):
    """Best-effort cumulative credit snapshot; never raises into chat."""
    try:
        _ensure_token(acct)
        with acct._credit_sample_lock:
            info = fetch_account_info(acct, timeout=5.0, update_cache=False)
        with acct._credit_state_lock:
            settled = acct._credit_settled_used
            prev_end = acct._credit_rollback_end_date or ""
        used, end_date = _valid_credit_total_sample(
            acct, info, settled=settled, prev_end=prev_end)
        if used is None:
            return None
        _apply_valid_credits_cache(acct, info)
        if end_date:
            with acct._credit_state_lock:
                acct._credit_last_end_date = end_date
                if not acct._credit_rollback_end_date:
                    acct._credit_rollback_end_date = end_date
        return used
    except Exception:
        return None


def _build_signed_chat_headers(acct, raw, model, chat_id, session_id, benefit=None):
    use_benefit = acct.is_benefit(model) if benefit is None else bool(benefit)
    headers = _chat_headers(acct, chat_id, session_id, use_benefit)
    headers = _signed_headers(acct, "POST", SNAP_HOST + EP_CHAT, headers, raw)
    # 与 Go / DSH 版一致：User-Agent / Chat-Id / Session-Id 在签名之后才加，不进入 SignedHeaders。
    headers["User-Agent"] = CODEARTS_USER_AGENT
    headers["Chat-Id"] = chat_id
    headers["Session-Id"] = session_id
    if _ot_session_enabled():
        # 网关按 x-ot-session-id 统计每账号的并发会话：不发这个头时每个请求都是
        # 一个新会话，会话结束后还占位约 60 秒，3 个名额很快被自己的历史请求占满。
        # Chat-Id / Session-Id 不参与这个计数。三个头都在签名之后追加，不进 SignedHeaders。
        ot_session = _ot_session_id(acct)
        headers["x-ot-session-id"] = ot_session
        headers["user-session-id"] = ot_session
        headers["x-ot-trace-id"] = secrets.token_hex(16)
    return headers


def _upstream_body_limit_bytes(config):
    mb = _positive_int(
        (config or {}).get("upstream_max_body_mb"),
        DEFAULTS["upstream_max_body_mb"], 1, 64)
    return int(mb) << 20


def _client_chat(acct, body, session_key):
    model = _canonical_model(acct, body.get("model"))
    chat_id = body.get("chat_id") or _derive_chat_id(session_key, body.get("messages"))
    if not _valid_chat_id(chat_id):
        chat_id = _derive_chat_id(session_key, body.get("messages"))
    import hashlib
    session_id = hashlib.sha256(("codearts-session:" + chat_id).encode()).hexdigest()[:32]
    upstream_body = dict(body)
    test_timeout = upstream_body.pop("_test_timeout", None)
    upstream_body["model"] = model
    upstream_body["chat_id"] = chat_id
    upstream_body["prompt_cache_key"] = chat_id
    upstream_body["stream"] = True
    upstream_body["tool_stream"] = True
    _clamp_output_tokens(acct, model, upstream_body)
    # prompt + 输出预留超过 context_window 时，上游只回一句含糊的
    # "The request param is invalid"。把输出预留压到剩余空间，让请求能跑完。
    _fit_context_window(acct, model, upstream_body)
    # 上下文没超不代表能发：上游对单请求的图片总量还有一个约 9.5~10 MB
    # （base64）的隐性上限，超了同样只回那句话，而且要等 15~140 秒才回。
    _check_image_budget(upstream_body)
    raw = json.dumps(upstream_body, ensure_ascii=False).encode("utf-8", "replace")
    limit_bytes = _upstream_body_limit_bytes(acct.pool.config)
    if len(raw) > limit_bytes:
        limit_mb = max(1, limit_bytes >> 20)
        raise CodeArtsPayloadTooLarge(
            "请求体大小 %d 字节超过单次允许上限（%d MiB），"
            "请减少内联图片、精简历史上下文或开启新会话后重试。"
            % (len(raw), limit_mb),
            status=520, code="payload_too_large")
    use_benefit = acct.is_benefit(model)
    headers = _build_signed_chat_headers(
        acct, raw, model, chat_id, session_id, benefit=use_benefit)
    timeout = float(
        test_timeout if test_timeout is not None
        else (acct.pool.config.get("stream_timeout_seconds") or DEFAULTS["stream_timeout_seconds"])
    )
    last_error = None
    # Sample before the POST: CodeArts settles credits immediately, so a
    # post-response baseline would already include this request's cost.
    baseline_stream = CodeArtsStream(io.BytesIO(b""), model, acct, acct.pool)
    baseline_stream.take_credit_baseline()
    auth_recovered = False
    benefit_toggled = False
    learned_benefit_retry = False
    concurrency_retries = 0
    try:
        for _attempt in range(6):
            req = urllib.request.Request(SNAP_HOST + EP_CHAT, data=raw,
                                         headers=headers, method="POST")
            try:
                resp = _open_url(
                    req, timeout=timeout, proxy=acct.proxy,
                    identity=_request_identity(headers, uid=getattr(acct, "uid", "")))
            except urllib.error.HTTPError as exc:
                try:
                    err = exc.read(ERROR_BODY_MAX)
                except Exception:
                    err = b""
                finally:
                    try:
                        exc.close()
                    except Exception:
                        pass
                message = _error_text(err)
                waf_probe_text = err[:4096].decode("utf-8", "replace")
                err_code = ""
                try:
                    err_obj = json.loads(err.decode("utf-8", "replace"))
                    if isinstance(err_obj, dict):
                        err_code = str(err_obj.get("error_code") or err_obj.get("code") or "")
                except Exception:
                    pass
                is_waf = _is_cloudwaf_message(err_code, waf_probe_text, status=exc.code)
                if (not is_waf
                        and (exc.code in (401, 403) or _is_auth_gateway_message(err_code, message))):
                    if not auth_recovered:
                        auth_recovered = True
                        try:
                            if _ensure_token(acct, force=True):
                                if "0301" in (err_code + " " + message).lower():
                                    time.sleep(0.3)
                                headers = _build_signed_chat_headers(
                                    acct, raw, model, chat_id, session_id, benefit=use_benefit)
                                continue
                        except CodeArtsAuthError:
                            raise
                        except CodeArtsError:
                            pass
                    if "tm.000010051" in (err_code + " " + message).lower():
                        raise CodeArtsModelError(message, status=403, code=err_code or "TM.000010051")
                    raise CodeArtsAuthError(message, status=exc.code, permanent=False)
                if exc.code == 400 and _is_concurrency_message(err_code + " " + message):
                    last_error = CodeArtsUpstreamError(
                        message, status=429, code=err_code or "TM.00001041")
                    if concurrency_retries < 2:
                        concurrency_retries += 1
                        time.sleep(2.0 * concurrency_retries)
                        continue
                    raise last_error
                if is_waf:
                    raise CodeArtsBadRequest(message, status=403, code="cloudwaf_blocked")
                classified = _classify_upstream_error(
                    err_code, message, status=exc.code,
                    account_uid=getattr(acct, "uid", None))
                if (isinstance(classified, CodeArtsModelError)
                        and classified.code == "InferHub.4004.200"
                        and use_benefit and not benefit_toggled):
                    benefit_toggled = True
                    use_benefit = False
                    headers = _build_signed_chat_headers(
                        acct, raw, model, chat_id, session_id, benefit=False)
                    continue
                if (isinstance(classified, CodeArtsModelError)
                        and classified.code == "002002009"
                        and not use_benefit and not benefit_toggled):
                    benefit_toggled = True
                    use_benefit = True
                    learned_benefit_retry = True
                    headers = _build_signed_chat_headers(
                        acct, raw, model, chat_id, session_id, benefit=True)
                    continue
                raise classified
            except (urllib.error.URLError, socket.timeout, TimeoutError,
                    ConnectionError, OSError, http.client.HTTPException,
                    wb_upstream_pool.TlsBridgeUnavailable, ValueError, RuntimeError) as exc:
                reason = getattr(exc, "reason", None) or exc
                raise CodeArtsUnavailable("连不上上游聊天接口：%s" % reason)
            stream = CodeArtsStream(resp, model, acct, acct.pool)
            stream.adopt_credit_baseline(baseline_stream)
            try:
                stream.preflight()
            except CodeArtsAuthError as exc:
                stream.abort_preflight()
                if not auth_recovered:
                    auth_recovered = True
                    try:
                        if _ensure_token(acct, force=True):
                            baseline_stream._acquire_credit_inflight()
                            if "0301" in (str(exc.code or "") + " " + str(exc)).lower():
                                time.sleep(0.3)
                            headers = _build_signed_chat_headers(
                                acct, raw, model, chat_id, session_id, benefit=use_benefit)
                            continue
                    except CodeArtsAuthError:
                        raise
                    except CodeArtsError:
                        pass
                raise
            except CodeArtsModelError as exc:
                stream.abort_preflight()
                if exc.code == "InferHub.4004.200" and use_benefit and not benefit_toggled:
                    benefit_toggled = True
                    use_benefit = False
                    baseline_stream._acquire_credit_inflight()
                    headers = _build_signed_chat_headers(
                        acct, raw, model, chat_id, session_id, benefit=False)
                    continue
                if exc.code == "002002009" and not use_benefit and not benefit_toggled:
                    benefit_toggled = True
                    use_benefit = True
                    learned_benefit_retry = True
                    baseline_stream._acquire_credit_inflight()
                    headers = _build_signed_chat_headers(
                        acct, raw, model, chat_id, session_id, benefit=True)
                    continue
                raise
            except CodeArtsUpstreamError as exc:
                stream.abort_preflight()
                if _is_concurrency_message((str(getattr(exc, "code", "") or "") + " " + str(exc)).strip()):
                    last_error = exc
                    if concurrency_retries < 2:
                        concurrency_retries += 1
                        # The failed attempt spent no credits; keep tracking this
                        # request's inflight baseline slot and retry inside the held pool slot.
                        baseline_stream._acquire_credit_inflight()
                        time.sleep(2.0 * concurrency_retries)
                        continue
                raise
            except Exception:
                stream.abort_preflight()
                raise
            if learned_benefit_retry:
                _mark_benefit_learned(model)
            elif benefit_toggled and not use_benefit:
                _unmark_benefit_learned(model)
                acct.model_benefit[str(model or "").strip().lower()] = False
            return stream, model
        raise last_error or CodeArtsUpstreamError("CodeArts 并发会话已满")
    finally:
        baseline_stream._release_credit_inflight()


#: 上游 5xx 的一次退避重试：次数与基础退避（秒）。每次尝试可能耗满上游
#: 60s 超时，所以只重试 1 次，避免放大等待。
SERVER_RETRY_MAX = 1
SERVER_RETRY_BACKOFF = 2.0


def _busy_wait_seconds(config):
    """池内排队等待并发名额的上限（秒）。0 表示不等，立即返回 520。"""
    return _positive_float((config or {}).get("busy_wait_seconds"),
                           BUSY_WAIT_SECONDS, 0.0, 120.0)


def _busy_message(busy, waited):
    return ("当前上游服务正忙，并发会话名额已满（已等待 %.1fs），请稍后重试。" % waited)


def open_chat(config, body, session_key=None, allowed_accounts=None,
              inflight_keys=None, session_concurrent=False):
    """选账号、续期、发现模型并打开 SSE；返回 (stream, account, model)。

    并发名额占满时在这里排队等待，而不是像旧实现那样只等约 100ms 就报
    「没有可用的上游账号」。单账号并发上限默认 1（生产建议设为 3），而
    客户端可能同一瞬间并发请求；若已绑定核心号并发暂满，微竞态只重试等待，
    绝不把健康已绑定号加入 `exclude` 甩去冷号。
    """
    if not config.get("enabled"):
        raise CodeArtsBadRequest(
            "当前通道未启用，请先在后台设置启用后再试。")
    pool = pool_for(config["accounts_dir"])
    model = body.get("model") or ""
    exclude = set()
    last_error = None
    server_retries = 0
    attempts = min(max(2, len(pool.accounts) + 1), MAX_OPEN_ATTEMPTS)
    wait_started = time.time()
    wait_deadline = wait_started + _busy_wait_seconds(config)
    with pool.promotion_budget(2):
        for attempt_idx in range(attempts):
            acct = None
            while True:
                cur_inflight = inflight_keys() if callable(inflight_keys) else inflight_keys
                cur_concurrent = bool(
                    session_concurrent() if callable(session_concurrent) else session_concurrent
                )
                acct, has_busy = pool.pick_and_acquire(
                    model, session_key=session_key, exclude=exclude,
                    allowed_accounts=allowed_accounts,
                    inflight_keys=cur_inflight,
                    session_concurrent=cur_concurrent)
                if acct is not None:
                    break
                if not has_busy:
                    # 池是空的 / 账号全被停用或冷却：排队也等不到名额。
                    break
                remaining = wait_deadline - time.time()
                if remaining <= 0:
                    if isinstance(last_error, CodeArtsServerError):
                        raise last_error
                    busy = pool.busy_accounts(
                        exclude=exclude, allowed_accounts=allowed_accounts, model=model)
                    raise CodeArtsBusy(
                        _busy_message(busy or pool.accounts, time.time() - wait_started))
                # 上限 0.25s：即使 notify 丢了一次，也能很快重新检查名额。
                pool.wait_for_slot(min(remaining, 0.25))
            if acct is None:
                break
            try:
                _ensure_token(acct)
                try:
                    ensure_models(acct, timeout=8.0)
                except CodeArtsError:
                    pass
                stream, used = _client_chat(acct, body, session_key)
                pool.note_success(acct, model=model)
                if pool._core_size <= 0:
                    pool.bind_session(session_key, acct.uid)
                return stream, acct, used
            except CodeArtsBadRequest:
                pool.release(acct)
                raise
            except CodeArtsAuthError as exc:
                if getattr(exc, "permanent", False):
                    pool.note_error(acct, str(exc), terminal=True)
                else:
                    pool.note_error(acct, str(exc), soft=True,
                                    cooldown=AUTH_RETRY_COOLDOWN)
                pool.demote_session(session_key, acct.uid)
                pool.release(acct)
                exclude.add(acct.uid)
                last_error = exc
            except CodeArtsModelError as exc:
                pool.note_model_error(acct, model, str(exc))
                pool.demote_session(session_key, acct.uid)
                pool.release(acct)
                exclude.add(acct.uid)
                last_error = exc
            except CodeArtsServerError as exc:
                # 上游 5xx（如 504 Backend timeout / APIG.0203 / 502 / 503）：临时后端问题，
                # 绝不打账号冷却。只做有限次退避重试（默认 1 次），仍失败或已无剩余轮次则立即抛出。
                if getattr(exc, "account_uid", None) is None:
                    exc.account_uid = getattr(acct, "uid", None)
                pool.release(acct)
                last_error = exc
                if (getattr(exc, "retryable", True)
                        and server_retries < SERVER_RETRY_MAX
                        and (attempt_idx + 1) < attempts):
                    server_retries += 1
                    time.sleep(SERVER_RETRY_BACKOFF * server_retries)
                    continue
                raise
            except CodeArtsUpstreamError as exc:
                soft = (exc.status == 429 or "429" in str(exc.code or ""))
                cooldown = CREDIT_COOLDOWN if exc.code == "CREDIT_EXHAUSTED" else None
                pool.note_error(acct, str(exc), soft=soft, cooldown=cooldown)
                pool.demote_session(session_key, acct.uid)
                pool.release(acct)
                exclude.add(acct.uid)
                last_error = exc
            except CodeArtsUnavailable as exc:
                pool.note_error(acct, str(exc), soft=True)
                pool.demote_session(session_key, acct.uid)
                pool.release(acct)
                exclude.add(acct.uid)
                last_error = exc
            except CodeArtsError as exc:
                pool.note_error(acct, str(exc))
                pool.demote_session(session_key, acct.uid)
                pool.release(acct)
                exclude.add(acct.uid)
                last_error = exc
            except Exception:
                pool.release(acct)
                raise
    if last_error is not None:
        raise last_error
    summary = pool.exhaustion_summary(
        model=model, exclude=exclude, allowed_accounts=allowed_accounts,
        session_key=session_key)
    summary_text = (
        "total=%(total)d disabled=%(disabled)d cooling=%(cooling)d "
        "model_blocked=%(model_blocked)d reserve=%(reserve_blocked)d "
        "exclusive=%(exclusive_blocked)d busy=%(busy)d"
        % summary
    )
    reasons = []
    now = time.time()
    with pool._lock:
        accounts_snap = list(pool.accounts)
    for acct in accounts_snap:
        if allowed_accounts is not None and acct.uid not in allowed_accounts:
            continue
        if acct.disabled:
            reasons.append("%s 已停用：%s" % (acct.nickname, acct.disabled_reason or "手动停用"))
        elif acct.cool_until > now:
            reasons.append("%s 冷却中：%s" % (acct.nickname, acct.last_error or "稍后重试"))
        elif model and acct.model_disabled(model, now=now):
            reasons.append("%s 模型 %s 暂不可用" % (acct.nickname, model))
    if reasons:
        raise CodeArtsUnavailable(
            "当前暂无可用上游账号（%s），请稍后重试。" % summary_text)
    raise CodeArtsUnavailable(
        "当前暂无可用上游账号（%s），请在后台检查并启用账号后重试。" % summary_text)


# ---------------------------------------------------------------------------
# OAuth
# ---------------------------------------------------------------------------

_OAUTH_LOCK = threading.RLock()
_OAUTH_SESSIONS = {}
_OAUTH_TTL_SECONDS = OAUTH_TTL


class OAuthSession(object):
    def __init__(self, session_id, ticket_id, secret, verifier, dpop_jwk, port):
        self.id = session_id
        self.ticket_id = ticket_id
        self.secret = secret
        self.verifier = verifier
        self.dpop_jwk = dpop_jwk
        self.port = port
        self.created_at = time.time()
        self.status = "pending"
        self.message = "等待浏览器完成授权…"
        self.account = None
        self.ticket_fallback = False
        self.auth_url = ""
        self.in_exchange = False

    def public(self):
        out = {
            "ok": self.status != "error",
            "status": self.status,
            "message": self.message,
            "session_id": self.id,
            "auth_url": self.auth_url,
        }
        if self.account:
            out["account"] = self.account
        return out


def _gc_oauth(now=None):
    now = now or time.time()
    with _OAUTH_LOCK:
        for key, session in list(_OAUTH_SESSIONS.items()):
            if now - session.created_at > _OAUTH_TTL_SECONDS:
                _OAUTH_SESSIONS.pop(key, None)


def _claim_oauth_session(session):
    """Atomically claim a pending OAuth session so concurrent callbacks cannot race."""
    with _OAUTH_LOCK:
        if session.status != "pending" or session.in_exchange:
            return False
        session.in_exchange = True
        return True


def _release_oauth_session(session):
    with _OAUTH_LOCK:
        session.in_exchange = False


def oauth_start(config, port=8788):
    _gc_oauth()
    ticket_id = crypto.random_hex(16)
    secret = crypto.random_hex(16)
    verifier, challenge = crypto.pkce_pair()
    dpop_jwk = crypto.jwk_from_keypair(*crypto.generate_keypair())
    session_id = secrets.token_hex(8)
    query = {
        "theme": "2",
        "locale": "zh-cn",
        "uri_scheme": CLIENT_ID,
        "client_id": CLIENT_ID,
        "port": str(int(port)),
        "code_challenge": challenge,
        "code_challenge_method": "SHA-256",
        "ticket_id": ticket_id,
        "plugin-name": PLUGIN_NAME,
        "plugin-version": PLUGIN_VERSION,
    }
    auth_url = PORTAL_HOST + "/authorize?" + urllib.parse.urlencode(query)
    session = OAuthSession(session_id, ticket_id, secret, verifier, dpop_jwk,
                           int(port))
    session.auth_url = auth_url
    with _OAUTH_LOCK:
        _OAUTH_SESSIONS[session_id] = session
    return {
        "ok": True,
        "session_id": session_id,
        "auth_url": auth_url,
        "expires_in": int(_OAUTH_TTL_SECONDS),
        "message": "请在浏览器打开授权链接，完成后等待自动检测",
    }


def _find_session(session_id=None, ticket_id=None, secret=None):
    _gc_oauth()
    with _OAUTH_LOCK:
        if session_id:
            return _OAUTH_SESSIONS.get(session_id)
        if secret:
            for session in _OAUTH_SESSIONS.values():
                if session.secret == secret and session.status == "pending":
                    return session
            return None
        if ticket_id:
            for session in _OAUTH_SESSIONS.values():
                if session.ticket_id == ticket_id and session.status == "pending":
                    return session
            return None
        pending = [s for s in _OAUTH_SESSIONS.values() if s.status == "pending"]
        pending.sort(key=lambda s: s.created_at, reverse=True)
        return pending[0] if pending else None


class _CredentialHolder(object):
    """只带 credential() 的轻量对象，给 signed_get 查身份用。"""

    def __init__(self, access_key_id, secret_access_key, security_token):
        self._cred = {
            "access_key_id": access_key_id or "",
            "secret_access_key": secret_access_key or "",
            "security_token": security_token or "",
        }

    def credential(self):
        return dict(self._cred)


def _refresh_token_claims(refresh_token):
    parts = str(refresh_token or "").split(".")
    if len(parts) < 2:
        return {}
    try:
        payload = json.loads(crypto.b64url_decode(parts[1]).decode("utf-8"))
        return payload if isinstance(payload, dict) else {}
    except Exception:
        return {}


def client_id_from_refresh_token(refresh_token):
    """Extract authoritative client_id from a CodeArts JWT refresh_token."""
    return str(_refresh_token_claims(refresh_token).get("client_id") or "").strip()


def identity_from_refresh_token(refresh_token):
    """refresh_token 是 JWT 时取 sub；portal 回调不带身份时的兜底。"""
    return str(_refresh_token_claims(refresh_token).get("sub") or "")


def user_profile_from_refresh_token(refresh_token):
    """Extract (account_id, display_name) from CodeArts JWT ``user_profile`` claim."""
    claims = _refresh_token_claims(refresh_token)
    raw = claims.get("user_profile")
    if not isinstance(raw, str) or not raw.strip():
        return "", ""
    try:
        profile = json.loads(crypto.b64url_decode(raw.strip()).decode("utf-8"))
    except Exception:
        return "", ""
    if not isinstance(profile, dict):
        return "", ""
    account_id = str(profile.get("account_id") or "").strip()
    account_name = str(profile.get("account_name") or "").strip()
    urn = str(profile.get("principal_urn") or "").strip()
    urn_name = ""
    if ":user:" in urn:
        urn_name = urn.rsplit(":user:", 1)[-1].strip()
    is_root = profile.get("principal_is_root_user") is True
    if not urn_name:
        name = account_name
    elif not account_name or account_name == urn_name:
        name = urn_name
    elif is_root:
        name = account_name
    else:
        name = "%s@%s" % (urn_name, account_name)
    return account_id, name


def lookup_identity(creds):
    """用刚拿到的 STS 凭证查身份：caller-identity → current/user。

    caller-identity 有时只给 principal_id/account_id，不给人名；此时继续查
    current/user 把昵称补上，避免账号表里显示一串 UID。
    """
    holder = _CredentialHolder(creds.get("access_key_id"),
                               creds.get("secret_access_key"),
                               creds.get("security_token"))
    first_uid = first_name = first_domain = ""
    try:
        data = signed_get(holder, STS_HOST + "/v5/caller-identity", timeout=10)
        first_uid = str(data.get("principal_id") or data.get("account_id") or "")
        urn = str(data.get("principal_urn") or "")
        first_name = urn.rsplit("/", 1)[-1] if "/" in urn else ""
        first_domain = str(data.get("account_id") or "")
        if first_uid and first_name and first_name != first_uid:
            return first_uid, first_name, first_domain
    except CodeArtsError:
        pass
    try:
        data = signed_get(holder, SNAP_MANAGER + "/v1/current/user", timeout=10)
        uid = str(data.get("user_id") or "")
        name = str(data.get("user_name") or "")
        domain = str(data.get("domain_id") or "")
        if uid or first_uid:
            return (first_uid or uid,
                    name or first_name,
                    domain or first_domain)
    except CodeArtsError:
        pass
    return first_uid, first_name, first_domain


def _save_login(config, session, token):
    uid = str(token.get("user_id") or "")
    name = str(token.get("user_name") or "")
    domain = str(token.get("domain_id") or "")
    creds = token.get("credentials") or {}
    if not uid or not name:
        # portal 回调只回 code，token 响应通常不带身份；用 STS 凭证补查。
        looked_uid, looked_name, looked_domain = lookup_identity(creds)
        uid = uid or looked_uid
        name = name or looked_name
        domain = domain or looked_domain
    rt_str = str(token.get("refresh_token") or "")
    prof_uid, prof_name = user_profile_from_refresh_token(rt_str)
    if not uid:
        # Prefer per-user `sub` over shared tenant `account_id` so IAM sub-users don't collide.
        uid = identity_from_refresh_token(rt_str) or prof_uid
    if not uid:
        # 最后兜底：refresh_token 的稳定哈希，避免写出 codearts-unknown.json。
        import hashlib
        uid = "codearts-" + hashlib.sha256(
            rt_str.encode("utf-8")).hexdigest()[:12]
    if (not name or name == uid) and prof_name:
        name = prof_name
    if not name:
        name = uid
    auth = {
        "user_id": uid,
        "user_name": name,
        "domain_id": domain,
        "cloud_dragon_token": token["credentials"]["security_token"],
        "access_key_id": token["credentials"]["access_key_id"],
        "secret_access_key": token["credentials"]["secret_access_key"],
        "expiration": token["credentials"]["expiration"],
        "refresh_token": token.get("refresh_token") or "",
        "code_verifier": session.verifier,
        "client_id": CLIENT_ID,
        "dpop_private_key": session.dpop_jwk,
        "updated_at": int(time.time()),
    }
    auth = save_auth(config["accounts_dir"], auth)
    pool_for(config["accounts_dir"]).add(auth)
    session.status = "done"
    session.message = "登录成功：%s" % auth["user_name"]
    session.account = {"uid": uid, "nickname": auth["user_name"]}
    return auth


def _exchange_session(config, session, code, timeout=30.0):
    token = exchange_code(code, session.verifier, session.port,
                          session.dpop_jwk, timeout=timeout)
    return _save_login(config, session, token)


def oauth_poll(config, session_id):
    session = _find_session(session_id=session_id)
    if session is None:
        raise CodeArtsNotFound("会话不存在或已过期，请重新发起授权")
    if session.status in ("done", "error"):
        return session.public()
    if session.ticket_fallback:
        try:
            token = poll_ticket(session.ticket_id, session.secret)
        except CodeArtsError as exc:
            session.status = "error"
            session.message = str(exc)
            return session.public()
        if token.get("user_id") and token["credentials"]["security_token"]:
            _save_login(config, session, token)
        else:
            session.message = "等待浏览器完成登录…"
    return session.public()


def _loopback_host(host):
    return str(host or "").lower() in ("127.0.0.1", "localhost", "::1")


def _safe_oauth_redirect(url):
    try:
        target = urllib.parse.urlsplit(str(url or ""))
        portal = urllib.parse.urlsplit(PORTAL_HOST)
        return (target.scheme in ("http", "https") and target.scheme == portal.scheme
                and target.hostname == portal.hostname and target.port == portal.port
                and not target.username and not target.password)
    except ValueError:
        return False


def oauth_callback(config, session_id, callback_url):
    session = _find_session(session_id=session_id)
    if session is None:
        raise CodeArtsNotFound("会话不存在或已过期，请重新发起授权")
    parsed = urllib.parse.urlsplit(str(callback_url or "").strip())
    if (parsed.scheme != "http" or parsed.username or parsed.password
            or parsed.path != REDIRECT_PATH or not _loopback_host(parsed.hostname)):
        raise CodeArtsBadRequest("只接受华为返回的 127.0.0.1 OAuth 回调地址")
    if parsed.port and session.port and parsed.port != session.port:
        raise CodeArtsBadRequest("回调端口与当前授权会话不匹配")
    query = urllib.parse.parse_qs(parsed.query)
    code = (query.get("code") or [""])[0]
    secret = (query.get("secret") or [""])[0]
    redirect = (query.get("redirect") or [""])[0]
    if code:
        _exchange_session(config, session, code)
        return session.public()
    if secret and redirect:
        if not _safe_oauth_redirect(redirect):
            raise CodeArtsBadRequest("授权跳转地址不属于 CodeArts 门户")
        session.secret = secret
        session.ticket_fallback = True
        session.message = "回调已接收，继续等待授权结果…"
        return {
            "ok": True, "status": "continue", "next_url": redirect,
            "message": session.message,
        }
    raise CodeArtsBadRequest("回调地址缺少 code 或 secret")


_TRIAL_MAX_SESSIONS = 4
_TRIAL_TIMEOUT_SECONDS = 8.0
_TRIAL_FAIL_TTL = 30.0
_TRIAL_MAX_FAIL_CACHE = 256
_TRIAL_WINDOW_SECONDS = 10.0
_TRIAL_WINDOW_MAX = 6
_RANDOM_STATE_RE = re.compile(r"^[0-9a-fA-F]{40,128}$")
_TRIAL_FAILED_CODES = {}
_TRIAL_TIMESTAMPS = deque()


def _pending_sessions(limit=None):
    """按创建时间倒序返回当前处于 pending 且未在兑换中的 OAuth 会话列表。"""
    _gc_oauth()
    with _OAUTH_LOCK:
        pending = [
            s for s in _OAUTH_SESSIONS.values()
            if s.status == "pending" and not s.in_exchange
        ]
    pending.sort(key=lambda s: s.created_at, reverse=True)
    if limit is not None:
        return pending[:max(0, int(limit))]
    return pending


def _exchange_any_pending(config, code):
    """用各 pending 会话自带的 PKCE verifier / DPoP 密钥逐一验证并兑换授权码。

    华为云 2026-11 起回调 `state` 可能改为服务端随机 72 位 hex，不再包含
    `ticket_id`。授权码在华为侧与发起时的 `code_challenge` (S256(verifier))
    和 DPoP 公钥密码学绑定，只有真正发起该次授权的会话能通过 `/oauth/token`
    兑换；未命中的会话保持 `pending` 不被污染。

    防护约束：
    - 仅在调用方已校验 `state` 符合随机 hex 形态且 `code` 非空时进入；
    - 通过 `_claim_oauth_session` 防止并发重入，短超时 8s；
    - 仅 400/401/403（PKCE/DPoP 不匹配）继续试探下一个候选，遇超时/5xx 立即中止；
    - 带滑动窗口频控 + 近期失败 `code` 哈希去重缓存（TTL 30s）阻断无鉴权外呼放大。
    """
    code_str = str(code or "").strip()
    if not code_str:
        return None
    code_hash = hashlib.sha256(code_str.encode("utf-8", "ignore")).hexdigest()
    now = time.monotonic()
    with _OAUTH_LOCK:
        for k, ts in list(_TRIAL_FAILED_CODES.items()):
            if now - ts > _TRIAL_FAIL_TTL:
                _TRIAL_FAILED_CODES.pop(k, None)
        if code_hash in _TRIAL_FAILED_CODES:
            return None
        while _TRIAL_TIMESTAMPS and (now - _TRIAL_TIMESTAMPS[0]) > _TRIAL_WINDOW_SECONDS:
            _TRIAL_TIMESTAMPS.popleft()
        if len(_TRIAL_TIMESTAMPS) >= _TRIAL_WINDOW_MAX:
            return None
        _TRIAL_TIMESTAMPS.append(now)

    candidates = _pending_sessions(limit=_TRIAL_MAX_SESSIONS)
    if not candidates:
        return None

    tried_any = False
    aborted_transient = False
    for cand in candidates:
        if not _claim_oauth_session(cand):
            continue
        tried_any = True
        try:
            _exchange_session(config, cand, code_str, timeout=_TRIAL_TIMEOUT_SECONDS)
            return cand
        except (CodeArtsBadRequest, CodeArtsAuthError):
            continue
        except CodeArtsError:
            aborted_transient = True
            break
        finally:
            _release_oauth_session(cand)

    if tried_any and not aborted_transient:
        with _OAUTH_LOCK:
            if len(_TRIAL_FAILED_CODES) >= _TRIAL_MAX_FAIL_CACHE:
                oldest_key = min(_TRIAL_FAILED_CODES, key=_TRIAL_FAILED_CODES.get)
                _TRIAL_FAILED_CODES.pop(oldest_key, None)
            _TRIAL_FAILED_CODES[code_hash] = time.monotonic()
    return None


def oauth_callback_get(config, query):
    """浏览器 GET /oauth/callback 的处理；返回 HTML。

    华为云的授权回调形态：
    1. 传统形态：带 `ticket_id` 或 `secret`；
    2. 改名形态：把授权链接里的 `ticket_id` 改写成 `state=<hex>.pkg` 或 `<hex>`；
    3. 2026-11 随机 state 形态：回调带服务端随机 40~128 位纯 hex `state` + `code`，
       与本地 `ticket_id` 不再对应；此时只允许在带合法随机 hex `state` 与非空 `code`
       且无显式 `ticket_id`/`secret` 时，通过 PKCE verifier 密码学校验逐一尝试最近
       pending 会话（失败绝不污染无辜会话）。

    完全没有会话标识（无 `ticket_id`/`secret`/`state`）的回调仍严格拒绝。
    """
    def value(key):
        raw = query.get(key)
        if isinstance(raw, list):
            return raw[0] if raw else ""
        return raw or ""
    ticket_id, callback_secret = value("ticket_id"), value("secret")
    state = value("state")
    if not ticket_id and not callback_secret and not state:
        return 400, "<h3>回调缺少会话标识，请回到看板粘贴完整回调地址。</h3>"
    session = None
    if ticket_id or callback_secret:
        session = _find_session(ticket_id=ticket_id, secret=callback_secret)
    if session is None and state:
        for candidate in _state_candidates(state):
            session = _find_session(ticket_id=candidate)
            if session is not None:
                break
    code = value("code").strip()
    if session is None:
        if (state and not ticket_id and not callback_secret and code
                and _RANDOM_STATE_RE.fullmatch(state.strip())):
            matched = _exchange_any_pending(config, code)
            if matched is not None:
                return 200, "<h3>CodeArts 登录成功，可以关闭此页面。</h3>"
        return 400, "<h3>登录会话不存在或已过期，请回到看板重新发起。</h3>"
    secret = value("secret")
    redirect = value("redirect")
    try:
        if code:
            if not _claim_oauth_session(session):
                with _OAUTH_LOCK:
                    cur_status = session.status
                if cur_status == "done":
                    return 200, "<h3>CodeArts 登录成功，可以关闭此页面。</h3>"
                return 409, "<h3>授权正在处理中，请稍候回到看板查看结果。</h3>"
            try:
                _exchange_session(config, session, code)
                return 200, "<h3>CodeArts 登录成功，可以关闭此页面。</h3>"
            finally:
                _release_oauth_session(session)
        if secret and redirect:
            if not _safe_oauth_redirect(redirect):
                raise CodeArtsBadRequest("授权跳转地址不属于 CodeArts 门户")
            with _OAUTH_LOCK:
                session.secret = secret
                session.ticket_fallback = True
                session.message = "回调已接收，继续等待授权结果…"
            import html as html_module
            html = ('<meta http-equiv="refresh" content="0;url=%s">'
                    '<h3>正在继续华为云授权…</h3>' % html_module.escape(redirect, quote=True))
            return 200, html
    except CodeArtsError as exc:
        with _OAUTH_LOCK:
            if session.status == "pending":
                session.status = "error"
                session.message = str(exc)
        import html as html_module
        return 400, "<h3>登录失败：%s</h3>" % html_module.escape(str(exc))
    return 400, "<h3>回调地址缺少 code 或 secret。</h3>"


def _state_candidates(state):
    """把回调的 `state` 展开成若干可能的 ticket_id，按可信度排列。

    实测华为云回传的 `state` 是 `<ticket_id>.pkg` 形状（ticket_id 为 32 位
    hex），同时也见过原样回传。这里两种形状都给出来，由 `_find_session()`
    做精确匹配——一个都匹配不上就返回 None，绝不会登进错误的会话。
    """
    text = str(state or "").strip()
    if not text:
        return []
    out = []
    head = text.split(".", 1)[0]
    if head and head != text:
        out.append(head)
    out.append(text)
    # 去重但保序；ticket_id 只可能是 hex，非 hex 的候选留着也无害（匹配不上）。
    seen = set()
    return [x for x in out if x and not (x in seen or seen.add(x))]


# ---------------------------------------------------------------------------
# 管理 API（本地账号池）
# ---------------------------------------------------------------------------

def _credit_metric(metrics, name):
    for item in metrics or ():
        if isinstance(item, dict) and item.get("name") == name:
            return {
                "amount": float(item.get("package_credit_amount") or 0),
                "used": float(item.get("package_credit_used") or 0),
                "remain": float(item.get("package_credit_remain") or 0),
                "expiring": float(item.get("package_credit_expiring_amount") or 0),
            }
    return None


def fetch_account_info(acct, timeout=15.0, update_cache=True):
    """查账户/套餐/积分：`snap-manager/v1/statistics/plugin`。

    注意：`Agent-Type` / `X-Language` 必须在签名**之后**追加，不能进入
    SignedHeaders；否则华为网关会回 401 verify ak sk signature fail。
    """
    url = SNAP_MANAGER + EP_PACKAGE_INFO
    signed = _signed_headers(acct, "GET", url,
                             {"Content-Type": "application/json"}, b"")
    signed["Agent-Type"] = "PromptCenter"
    signed["X-Language"] = "zh-cn"
    with _with_pool_identity(getattr(acct, "uid", "")):
        data = _json_http("GET", url, signed, None, timeout, acct.proxy)
    package = data.get("package") or {}
    metrics = data.get("metrics") or []
    credits = {
        "total": _credit_metric(metrics, "usageTotalPackageCredit"),
        "basic": _credit_metric(metrics, "usageBasicPackageCredit"),
        "on_demand": _credit_metric(metrics, "usageOnDemandPackageCredit"),
        "bonus": _credit_metric(metrics, "usageBonusPackageCredit"),
        "unit": "credit",
    }
    models = []
    for item in data.get("model_metrics") or []:
        if not isinstance(item, dict):
            continue
        mid = str(item.get("model_id") or "")
        if not mid:
            continue
        models.append({
            "id": mid,
            "name": str(item.get("model_name") or mid),
            "description": str(item.get("model_desc") or ""),
            "type": str(item.get("model_type") or ""),
            "enabled": item.get("enable") is not False,
            "status": str(item.get("status") or ""),
            "luxury": bool(item.get("is_luxury")),
        })
    info = {
        "is_credit_package": package.get("is_credit_package") is True,
        "is_token_package": package.get("is_token_package") is True,
        "spec_code": str(package.get("spec_code") or ""),
        "package_name": str(package.get("package_name_cn")
                            or package.get("package_name_en") or ""),
        "package_status": str(package.get("status") or ""),
        "start_date": str(data.get("start_date") or ""),
        "end_date": str(data.get("end_date") or ""),
        "credits": credits,
        "models": models,
        "fetched_at": time.time(),
    }
    acct.info = info
    acct.info_fetched_at = time.time()
    if update_cache:
        _apply_valid_credits_cache(acct, info)
    return info


def ensure_account_info(acct, force=False, timeout=15.0):
    if acct.info and not force and time.time() - acct.info_fetched_at < 60.0:
        return acct.info
    with acct._info_lock:
        if acct.info and not force and time.time() - acct.info_fetched_at < 60.0:
            return acct.info
        try:
            return fetch_account_info(acct, timeout=timeout)
        except CodeArtsError:
            if acct.info:
                return acct.info
            raise


_health_cache = {"at": 0.0, "value": {}}
_overview_refresh_lock = threading.Lock()
_overview_refreshing = set()


def _refresh_accounts_info_parallel(accounts, force=False, timeout=8.0,
                                    max_workers=5, ensure_token=False):
    """Refresh CodeArts account package/credit info with bounded concurrency."""
    targets = [a for a in accounts if a is not None]
    if not targets:
        return 0, []
    from concurrent.futures import ThreadPoolExecutor, as_completed

    def _one(acct):
        if ensure_token:
            _ensure_token(acct)
        ensure_account_info(acct, force=force, timeout=timeout)

    refreshed = 0
    errors = []
    workers = max(1, min(int(max_workers or 1), len(targets)))
    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = {executor.submit(_one, acct): acct for acct in targets}
        for fut in as_completed(futures):
            acct = futures[fut]
            try:
                fut.result()
                refreshed += 1
            except CodeArtsError as exc:
                errors.append("%s: %s" % (acct.nickname, str(exc)[:160]))
            except Exception as exc:
                errors.append("%s: %s" % (acct.nickname, str(exc)[:160]))
    return refreshed, errors


def _trigger_overview_refresh(pool, accounts):
    """Start a deduplicated background info refresh for stale CodeArts accounts."""
    targets = [a for a in accounts if a is not None]
    if not targets:
        return False
    key = pool.accounts_dir
    with _overview_refresh_lock:
        if key in _overview_refreshing:
            return True
        _overview_refreshing.add(key)

    def _run():
        try:
            if not os.path.isdir(key):
                return
            _refresh_accounts_info_parallel(
                targets, force=False, timeout=8.0, max_workers=5)
        finally:
            with _overview_refresh_lock:
                _overview_refreshing.discard(key)
            invalidate_overview()

    t = threading.Thread(target=_run, name="codearts-overview-refresh", daemon=True)
    t.start()
    return True


def _overview_is_refreshing(pool):
    with _overview_refresh_lock:
        return pool.accounts_dir in _overview_refreshing


def overview(config, force=False):
    pool = pool_for(config["accounts_dir"])
    accounts_list = list(pool.accounts)
    if force:
        _refresh_accounts_info_parallel(
            accounts_list, force=True, timeout=8.0, max_workers=5)
        refreshing = False
    else:
        now = time.time()
        stale = [
            acct for acct in accounts_list
            if not acct.disabled and (
                not acct.info or (now - acct.info_fetched_at >= 60.0)
            )
        ]
        refreshing = _trigger_overview_refresh(pool, stale) if stale else _overview_is_refreshing(pool)
    stats = pool.stats()
    credit_remain = credit_total = credit_used = credit_expiring = 0.0
    for acct in accounts_list:
        total = ((acct.info or {}).get("credits") or {}).get("total")
        if isinstance(total, dict):
            credit_remain += float(total.get("remain") or 0)
            credit_total += float(total.get("amount") or 0)
            credit_used += float(total.get("used") or 0)
            credit_expiring += float(total.get("expiring") or 0)
        elif isinstance(acct.credits_cache, dict) and acct.credits_cache.get("remain") is not None:
            credit_remain += float(acct.credits_cache.get("remain") or 0)
            credit_total += float(acct.credits_cache.get("amount") or 0)
            credit_used += float(acct.credits_cache.get("used") or 0)
            credit_expiring += float(acct.credits_cache.get("expiring") or 0)
    stats["credits"] = round(credit_remain, 2)
    stats["credits_total"] = round(credit_total, 2)
    stats["credits_used"] = round(credit_used, 2)
    stats["credits_expiring"] = round(credit_expiring, 2)
    accounts = pool.list()
    core_status = pool.core_pool_status()
    stats["active_sessions"] = sum(int(a.get("active_sessions") or 0) for a in accounts)
    stats["active_concurrent"] = sum(int(a.get("active_concurrent") or 0) for a in accounts)
    stats["core_pool_size"] = int(core_status.get("core_pool_size") or 0)
    stats["core_max_sessions"] = int(core_status.get("core_max_sessions") or 0)
    stats["exclusive_accounts"] = int(core_status.get("exclusive_accounts") or 0)
    models = []
    seen = set()
    for acct in accounts_list:
        infos = (acct.info or {}).get("models") or []
        if infos:
            for item in infos:
                mid = str(item.get("id") or "")
                key = mid.lower()
                if key and key not in seen:
                    seen.add(key)
                    models.append({
                        "id": mid,
                        "name": item.get("name") or mid,
                        "description": item.get("description") or "",
                    })
        else:
            for item in acct.models or ():
                mid = str(item.get("id") or "")
                key = mid.lower()
                if key and key not in seen:
                    seen.add(key)
                    models.append({"id": mid})
    if not models:
        models = [{"id": mid} for mid in SEED_MODELS]
    return {
        "service": "codearts",
        "region": "cn",
        "online": bool(config.get("enabled")),
        "base_url": SNAP_HOST,
        "refreshing": bool(refreshing),
        "stats": stats,
        "core_pool": core_status,
        "accounts": accounts,
        "models": models,
        "schedule": {"watch": {"enabled": False}},
    }


def health(config, force=False):
    now = time.time()
    if not force and now - _health_cache["at"] < 5.0:
        return dict(_health_cache["value"])
    pool = pool_for(config["accounts_dir"])
    stats = pool.stats()
    value = {
        "ok": bool(config.get("enabled")),
        "configured": bool(config.get("enabled")),
        "accounts": stats["total"],
        "healthy": stats["healthy"],
        "base_url": SNAP_HOST,
    }
    _health_cache.update({"at": now, "value": value})
    return dict(value)


def invalidate_overview():
    _health_cache["at"] = 0.0


def configured_config(config):
    return bool(config and config.get("enabled"))


def enable(config, uid):
    if not pool_for(config["accounts_dir"]).enable(uid):
        raise CodeArtsNotFound("account not found")
    invalidate_overview()
    return {"ok": True, "message": "已启用 %s" % uid}


def disable(config, uid, reason="manual disable"):
    if not pool_for(config["accounts_dir"]).disable(uid, reason):
        raise CodeArtsNotFound("account not found")
    invalidate_overview()
    return {"ok": True, "message": "已停用 %s" % uid}


def remove(config, uid):
    if not pool_for(config["accounts_dir"]).remove(uid):
        raise CodeArtsNotFound("account not found")
    invalidate_overview()
    return {"ok": True, "deleted": True, "message": "已删除 %s" % uid}


def clear_cooldown(config, uid):
    if not pool_for(config["accounts_dir"]).clear_cooldown(uid):
        raise CodeArtsNotFound("account not found")
    invalidate_overview()
    return {"ok": True, "message": "已清冷却 %s" % uid}


def set_note(config, uid, note):
    pool = pool_for(config["accounts_dir"])
    if not pool.set_note(uid, note):
        raise CodeArtsNotFound("account not found")
    invalidate_overview()
    return {"ok": True, "uid": uid, "note": pool.get(uid).note}


def set_tasks_enabled(config, uid, enabled):
    pool = pool_for(config["accounts_dir"], trigger_auto=False)
    if not pool.set_tasks_enabled(uid, enabled):
        raise CodeArtsNotFound("account not found")
    invalidate_overview()
    return {"ok": True, "uid": uid,
            "tasks_enabled": bool(pool.get(uid).tasks_enabled)}


def refresh_credits(config):
    pool = pool_for(config["accounts_dir"])
    targets = [acct for acct in list(pool.accounts) if not acct.disabled]
    refreshed, errors = _refresh_accounts_info_parallel(
        targets, force=True, timeout=15.0, max_workers=5, ensure_token=True)
    invalidate_overview()
    return {
        "ok": not errors,
        "refreshed": refreshed,
        "errors": errors[:3],
        "message": "已刷新 %d 个账号的积分" % refreshed,
    }


def test_account(config, uid):
    pool = pool_for(config["accounts_dir"])
    acct = pool.get(uid)
    if acct is None:
        raise CodeArtsNotFound("account not found")
    started = time.time()
    deadline = started + 25.0
    try:
        _ensure_token(acct)
        mods = ensure_models(acct, force=True, timeout=15.0)
        model_ids = [str(m.get("id") or "") for m in (mods or acct.models or ()) if isinstance(m, dict) and m.get("id")]
        benefit_set = {m.lower() for m in SEED_BENEFIT_MODELS}
        test_model = (
            next((m for m in model_ids if m.lower() in benefit_set and "flash" in m.lower()), None)
            or next((m for m in model_ids if m.lower() in benefit_set), None)
            or next((m for m in model_ids if "flash" in m.lower()), None)
            or (model_ids[0] if model_ids else SEED_BENEFIT_MODELS[0])
        )
        stream, used_model = _client_chat(
            acct,
            {
                "model": test_model,
                "messages": [{"role": "user", "content": "hi"}],
                "stream": True,
                "max_tokens": 16,
                "_test_timeout": 25.0,
            },
            session_key="codearts-test:" + str(uid),
        )
        reply_parts = []
        got_chunk = False
        try:
            for raw_chunk in stream:
                if time.time() > deadline:
                    raise CodeArtsUnavailable("CodeArts 测试对话超时（>25s）")
                if not raw_chunk:
                    continue
                text = raw_chunk.decode("utf-8", "replace").strip()
                if not text.startswith("data:"):
                    continue
                data = text[5:].strip()
                if data == "[DONE]":
                    break
                try:
                    obj = json.loads(data)
                except Exception:
                    continue
                choices = obj.get("choices") or []
                if choices and isinstance(choices[0], dict):
                    delta = choices[0].get("delta") or {}
                    piece = delta.get("content") or delta.get("reasoning_content") or ""
                    if piece:
                        reply_parts.append(str(piece))
                        got_chunk = True
                    if choices[0].get("finish_reason"):
                        got_chunk = True
                        break
                if sum(len(p) for p in reply_parts) >= 32:
                    break
        finally:
            try:
                stream.raw.close()
            except Exception:
                pass
            try:
                stream.finish_credit_sample(getattr(stream, "_usage", None) or {})
            except Exception:
                pass
            # 测试未走 pool.acquire()，用 abort_preflight() 仅关流并释放 credit_inflight，避免错减并发计数
            stream.abort_preflight()
        if not got_chunk and not getattr(stream, "_started", False):
            raise CodeArtsUnavailable("CodeArts 测试对话未返回有效内容")
        elapsed_ms = int((time.time() - started) * 1000)
        pool.note_success(acct, model=used_model)
        with acct._lock:
            had_extra = bool(acct.cool_until or (acct.disabled and not acct.manual_disabled))
            acct.cool_until = 0.0
            if acct.disabled and not acct.manual_disabled:
                acct.disabled = False
                acct.disabled_reason = ""
        if had_extra:
            pool.save_state()
        cache = acct.credits_cache if isinstance(acct.credits_cache, dict) else None
        if cache and (time.time() - float(cache.get("fetched_at") or 0.0)) < 10.0:
            total = cache
        else:
            try:
                info = fetch_account_info(acct, timeout=10.0)
                total = (info.get("credits") or {}).get("total") or {}
            except Exception:
                total = cache or {}
        reply_preview = "".join(reply_parts).strip().replace("\n", " ")[:40]
        return {
            "ok": True,
            "uid": uid,
            "model": used_model,
            "models": len(acct.models),
            "credits": total.get("remain"),
            "elapsed_ms": elapsed_ms,
            "reply": reply_preview,
            "message": "对话正常（%s，%dms）" % (used_model, elapsed_ms),
        }
    except CodeArtsAuthError as exc:
        pool.note_error(acct, str(exc), terminal=bool(getattr(exc, "permanent", False)))
        status = getattr(exc, "status", 401) or 401
        return {
            "ok": False,
            "uid": uid,
            "status": status,
            "code": getattr(exc, "code", None) or str(status),
            "message": ("凭证异常（HTTP %s）：%s" % (status, str(exc)))[:300],
        }
    except CodeArtsError as exc:
        status = getattr(exc, "status", None)
        code = getattr(exc, "code", None) or ""
        prefix = ("对话失败（HTTP %s）：" % status) if status else "对话失败："
        return {
            "ok": False,
            "uid": uid,
            "status": status,
            "code": code,
            "message": (prefix + str(exc))[:300],
        }
    except Exception as exc:
        return {
            "ok": False,
            "uid": uid,
            "message": ("对话测试异常：%s" % exc)[:300],
        }


def apply_proxy_slots(accounts_dir, slots=None):
    """Re-resolve CodeArts account exits after the panel saves slots."""
    pool_for(accounts_dir).apply_proxy_slots(slots)


def set_proxy_slot(config, uid, slot_id):
    """Bind one CodeArts account to a proxy slot (empty string = direct)."""
    pool = pool_for(config["accounts_dir"])
    acct = pool.get(uid)
    if acct is None:
        raise CodeArtsNotFound("account not found")
    slot_id = str(slot_id or "").strip()
    acct.proxy_slot = slot_id
    acct.auth["proxySlot"] = slot_id
    acct.auth = save_auth(pool.accounts_dir, acct.auth)
    pool.apply_proxy_slots()
    invalidate_overview()
    return {
        "ok": True,
        "uid": acct.uid,
        "proxy_slot": acct.proxy_slot,
        "proxy": acct.proxy,
        "message": "出口已更新",
    }


def drop_missing_bindings(accounts_dir, slots):
    """Clear CodeArts bindings that point at a slot which no longer exists."""
    valid = {entry["id"] for entry in slots}
    pool = pool_for(accounts_dir)
    changed = 0
    for acct in list(pool.accounts):
        if acct.proxy_slot and acct.proxy_slot not in valid:
            acct.proxy_slot = ""
            acct.auth.pop("proxySlot", None)
            acct.auth = save_auth(accounts_dir, acct.auth)
            changed += 1
    # Always re-resolve: a surviving slot may have had its URL edited.
    pool.apply_proxy_slots(slots)
    return changed


def keepalive(config, pace_seconds=0.3):
    pool = pool_for(config["accounts_dir"])
    refreshed = 0
    accounts = [a for a in list(pool.accounts) if not a.disabled]
    for idx, acct in enumerate(accounts):
        try:
            if acct.expiring_soon() or acct.expired():
                _ensure_token(acct)
                refreshed += 1
                if pace_seconds and idx + 1 < len(accounts):
                    time.sleep(max(0.0, float(pace_seconds)))
        except CodeArtsError:
            pass
    return {"ok": True, "refreshed": refreshed,
            "message": "已检查 %d 个账号，续期 %d 个" % (len(pool.accounts), refreshed)}


def _extract_import_entries(raw):
    """兼容单对象、数组、{"accounts": [...]} / {"items": [...]} / {"data": [...]}。"""
    if isinstance(raw, list):
        out = []
        for item in raw:
            out.extend(_extract_import_entries(item))
        return out
    if isinstance(raw, dict):
        for key in ("items", "accounts", "data"):
            if key in raw and isinstance(raw[key], (list, dict)):
                return _extract_import_entries(raw[key])
        return [raw]
    return [raw]


def _normalize_import_item(item):
    """将 `codearts-only/v1` 导出包或原生 auth 结构归一化为可入池凭据 dict。

    返回 `(auth_dict, error_reason)`；合法时 `error_reason` 为 None。
    必须原样保留 `client_id`（如 `CodeArts_Tui`）与 `dpop.privateJwk`，
    否则 refresh_token 续期将被上游拒为 invalid client id / InvalidDPoPHeader。
    """
    if not isinstance(item, dict):
        return None, "不是合法的 JSON 对象"
    inner = item.get("codearts") if isinstance(item.get("codearts"), dict) else None
    src = inner if inner is not None else item

    refresh_token = str(src.get("refresh_token") or item.get("refresh_token") or "").strip()
    cloud_token = str(
        src.get("cloud_dragon_token")
        or src.get("security_token")
        or item.get("cloud_dragon_token")
        or item.get("security_token")
        or ""
    ).strip()
    ak = str(src.get("access_key_id") or item.get("access_key_id") or "").strip()
    sk = str(src.get("secret_access_key") or item.get("secret_access_key") or "").strip()
    expiration = str(src.get("expiration") or item.get("expiration") or "").strip()

    if not refresh_token and not (cloud_token and ak and sk):
        return None, "缺少 refresh_token（且 STS AK/SK/Token 不完整）"

    dpop_jwk = None
    if isinstance(src.get("dpop_private_key"), dict):
        dpop_jwk = dict(src["dpop_private_key"])
    elif isinstance(src.get("dpop"), dict) and isinstance(src["dpop"].get("privateJwk"), dict):
        dpop_jwk = dict(src["dpop"]["privateJwk"])
    elif isinstance(item.get("dpop_private_key"), dict):
        dpop_jwk = dict(item["dpop_private_key"])
    if dpop_jwk is not None and not dpop_jwk.get("d"):
        return None, "DPoP 私钥缺少参数 d"

    prof_uid, prof_name = user_profile_from_refresh_token(refresh_token) if refresh_token else ("", "")
    uid = str(
        src.get("user_id")
        or src.get("account_id")
        or item.get("user_id")
        or item.get("account_id")
        or ""
    ).strip()
    if not uid and refresh_token:
        uid = identity_from_refresh_token(refresh_token) or prof_uid
    if not uid and refresh_token:
        uid = "codearts-" + hashlib.sha256(refresh_token.encode("utf-8")).hexdigest()[:12]
    if not uid:
        return None, "缺少 account_id / user_id"

    nickname = str(
        item.get("account_name")
        or src.get("user_name")
        or item.get("user_name")
        or item.get("phone")
        or src.get("phone")
        or prof_name
        or uid
    ).strip()
    domain_id = str(src.get("domain_id") or item.get("domain_id") or "").strip()
    client_id = (
        client_id_from_refresh_token(refresh_token)
        or str(src.get("client_id") or src.get("clientId")
               or item.get("client_id") or item.get("clientId")
               or CLIENT_ID).strip()
        or CLIENT_ID
    )
    code_verifier = str(src.get("code_verifier") or item.get("code_verifier") or "").strip()

    auth = {
        "user_id": uid,
        "user_name": nickname or uid,
        "domain_id": domain_id,
        "cloud_dragon_token": cloud_token,
        "access_key_id": ak,
        "secret_access_key": sk,
        "expiration": expiration,
        "refresh_token": refresh_token,
        "client_id": client_id,
        "updated_at": int(time.time()),
    }
    if code_verifier:
        auth["code_verifier"] = code_verifier
    if dpop_jwk is not None:
        auth["dpop_private_key"] = dpop_jwk
    proxy_slot = str(item.get("proxySlot") or src.get("proxySlot") or "").strip()
    if proxy_slot:
        auth["proxySlot"] = proxy_slot
    return auth, None


def import_accounts(config, raw_entries, dry_run=False, overwrite=False):
    """批量校验并导入 CodeArts JSON 凭据（支持 dryRun 预检与同 UID 覆盖控制）。"""
    entries = _extract_import_entries(raw_entries)
    pool = pool_for(config["accounts_dir"], trigger_auto=False)
    added = []
    updated = []
    skipped = []
    invalid = []
    seen_uids = set()

    for idx, item in enumerate(entries):
        auth, err = _normalize_import_item(item)
        if err:
            raw_uid = ""
            if isinstance(item, dict):
                ca = item.get("codearts") if isinstance(item.get("codearts"), dict) else {}
                raw_uid = str(
                    item.get("phone") or item.get("user_id")
                    or ca.get("account_id") or ca.get("user_id") or ""
                )
            invalid.append({
                "index": idx,
                "uid": raw_uid or ("#%d" % (idx + 1)),
                "reason": err,
            })
            continue
        uid = auth["user_id"]
        nick = auth["user_name"]
        if uid in seen_uids:
            skipped.append({"uid": uid, "nickname": nick, "reason": "批次内重复 UID"})
            continue
        seen_uids.add(uid)
        existing = pool.get(uid)
        if existing is not None and not overwrite:
            skipped.append({"uid": uid, "nickname": nick, "reason": "已存在（未勾选覆盖）"})
            continue
        row_info = {"uid": uid, "nickname": nick, "client_id": auth.get("client_id") or CLIENT_ID}
        if not dry_run:
            with _account_file_lock(pool.accounts_dir, uid):
                if existing is not None and not auth.get("proxySlot") and existing.proxy_slot:
                    auth["proxySlot"] = existing.proxy_slot
                saved = save_auth(pool.accounts_dir, auth)
                pool.add(saved)
        if existing is not None:
            updated.append(row_info)
        else:
            added.append(row_info)

    if not dry_run and (added or updated):
        invalidate_overview()
    return {
        "ok": True,
        "dry_run": bool(dry_run),
        "total": len(entries),
        "added": added,
        "updated": updated,
        "skipped": skipped,
        "invalid": invalid,
    }


def _credit_request(acct, method, path, payload=None, timeout=30.0):
    url = SNAP_HOST + path
    if method == "GET":
        return signed_get(acct, url, timeout=timeout, agent_type="PromptCenter")
    return signed_post(acct, url, payload or {}, timeout=timeout,
                       agent_type="PromptCenter")


def _is_checkin_campaign(item):
    """这条积分活动是不是「签到类」，值得领取。

    以前按 campaignId 白名单 `(1, 4)` 过滤，每日签到换成 id=34 以后整条被
    跳过——面板点「签到」只会回「新用户注册送 4000 积分: 已领取」，看似成功
    其实一分没进。改成按活动类型/触发事件判断，换季也不怕。
    """
    if item.get("campaignId") in CHECKIN_CAMPAIGN_IDS:
        return True
    if str(item.get("type") or "").upper() in CHECKIN_CAMPAIGN_TYPES:
        return True
    return str((item.get("extra") or {}).get("triggerEvent")
               or "").lower() == "user.login"


_CHECKIN_LOCKS = {}
_CHECKIN_LOCKS_LOCK = threading.Lock()


def _checkin_lock(uid):
    """每个账号一把签到锁（进程内），面板点击与自动签到撞车时只放一个过去。"""
    with _CHECKIN_LOCKS_LOCK:
        lock = _CHECKIN_LOCKS.get(uid)
        if lock is None:
            lock = threading.Lock()
            _CHECKIN_LOCKS[uid] = lock
        return lock


def checkin_account(acct, timeout=30.0):
    """签到入口：同账号串行，避免两条路径同时 claim 同一条活动。"""
    lock = _checkin_lock(acct.uid)
    if not lock.acquire(False):
        return {"ok": False, "credits": 0.0, "campaigns": [],
                "message": "该账号签到正在进行中，稍后刷新即可"}
    try:
        return _checkin_account(acct, timeout=timeout)
    finally:
        lock.release()


def _checkin_account(acct, timeout=30.0):
    data = _credit_request(acct, "GET",
                           EP_CREDIT_DELIVERY + "?channel=IDE",
                           timeout=timeout)
    items = ((data.get("data") or {}).get("items") or [])
    results = []
    total_credits = 0.0
    for item in items:
        campaign_id = item.get("campaignId")
        if not _is_checkin_campaign(item):
            continue
        status = str(item.get("status") or "").strip()
        title = str(item.get("title") or ("积分活动 %s" % campaign_id))
        unit = item.get("benefitUnit")
        if unit and unit != "CREDIT":
            continue
        if status in ("CONFIRMED", "CONSUMED"):
            results.append({"campaign_id": campaign_id, "title": title,
                            "ok": True, "status": status, "message": "已领取"})
            continue
        if status == "ELIGIBLE":
            if not item.get("claimable"):
                results.append({"campaign_id": campaign_id, "title": title,
                                "ok": False, "status": status,
                                "message": "暂不可领取，稍后重试"})
                continue
            _credit_request(acct, "POST", EP_CREDIT_CLAIM, {
                "campaignId": campaign_id, "channel": "IDE",
                "idempotentKey": "claim_%s_%d" % (campaign_id, int(time.time() * 1000)),
            }, timeout=timeout)
            credits = float(item.get("pendingTotalAmount")
                            or item.get("benefitAmount") or 0)
            total_credits += credits
            status = "CLAIMED"
        if status in ("CLAIMED", "ELIGIBLE"):
            _credit_request(acct, "POST", EP_CREDIT_CONFIRM,
                            {"campaignId": campaign_id}, timeout=timeout)
            results.append({"campaign_id": campaign_id, "title": title,
                            "ok": True, "status": "CONFIRMED",
                            "credits": total_credits,
                            "message": "领取成功（%g 积分）" % total_credits
                            if total_credits else "已补确认"})
        elif status not in ("CONFIRMED", "CONSUMED"):
            results.append({"campaign_id": campaign_id, "title": title,
                            "ok": False, "status": status,
                            "message": "未获得活动资格"})
    message = "; ".join("%s: %s" % (r["title"], r["message"]) for r in results)
    if not message:
        message = "无可领取的签到或新手活动"
    result = {"ok": all(r.get("ok") for r in results) if results else True,
              "credits": total_credits, "message": message,
              "campaigns": results}
    acct.checkin = {"ok": result["ok"], "message": message,
                    "checked_at": wb_time.strftime("%Y-%m-%dT%H:%M:%S")}
    acct.info_fetched_at = 0.0
    acct.pool.save_state()
    return result


#: 手动签到路径（面板按钮 / API）里的抑制标记：那条路径自己就要签，不该再让
#: 后台线程去抢同一把锁（否则按钮的回复会变成「该账号签到正在进行中」）。
#: 用 thread-local，只影响当前请求线程，别的请求照常触发自动签到。
_AUTO_CHECKIN_SUPPRESS = threading.local()


def checkin(config, uid=""):
    """手动签到入口（面板按钮 / `/codearts/accounts/checkin`）。"""
    depth = getattr(_AUTO_CHECKIN_SUPPRESS, "depth", 0)
    _AUTO_CHECKIN_SUPPRESS.depth = depth + 1
    try:
        return _checkin(config, uid)
    finally:
        _AUTO_CHECKIN_SUPPRESS.depth = depth


def _checkin(config, uid=""):
    pool = pool_for(config["accounts_dir"])
    if uid:
        acct = pool.get(uid)
        if acct is None:
            raise CodeArtsNotFound("account not found")
        _ensure_token(acct)
        return checkin_account(acct)
    results = []
    for acct in list(pool.accounts):
        if acct.disabled:
            continue
        try:
            _ensure_token(acct)
            results.append({"uid": acct.uid, **checkin_account(acct)})
        except CodeArtsError as exc:
            results.append({"uid": acct.uid, "ok": False, "message": str(exc)})
    total = sum(float(r.get("credits") or 0) for r in results)
    return {"ok": all(r.get("ok") for r in results) if results else True,
            "credits": total,
            "message": "已处理 %d 个账号，共领取 %g 积分" % (len(results), total),
            "results": results}


# ---------------------------------------------------------------------------
# 每日自动签到（惰性触发）
#
# 签到的积分是 MANUAL_CLAIM 活动，没有任何定时器会来领：`wb_scheduler` 只排
# 国内版账号（`acc.realm == "cn"`），面板按钮又只能人工点。于是每天那 100
# 积分经常整天没人领，而它**次日就过期**（`expireAt` 只到第二天），等于白丢。
#
# 这里不新开定时线程池，只在池被用到时（每个 CodeArts 请求、/health、面板
# 刷新都会经过 pool_for）检查一次「今天还有谁没签」，有就起一个 daemon 线程
# 去领。节流记在进程内：每个账号每天最多 `AUTO_CHECKIN_MAX_ATTEMPTS` 次、
# 两次间隔 ≥ `AUTO_CHECKIN_RETRY_GAP`，所以上游抖动也不会被连打。
# 代价是网关整天没人请求时不会签——那种日子本来也没有消耗积分的请求。
# ---------------------------------------------------------------------------

#: 每个账号每天最多尝试几次（失败重试用）。
AUTO_CHECKIN_MAX_ATTEMPTS = 3
#: 同一账号两次尝试之间的最短间隔（秒）。
AUTO_CHECKIN_RETRY_GAP = 3600.0

_AUTO_CHECKIN_LOCK = threading.Lock()
#: {accounts_dir: {uid: [日期, 已尝试次数, 上次尝试时刻]}}
_AUTO_CHECKIN_STATE = {}
#: 正在后台错峰签到的 accounts_dir 集合，避免同一目录叠加起多个签到线程。
_AUTO_CHECKIN_ACTIVE = set()


def _auto_checkin_gap_bounds():
    def _read_env(name, default):
        raw = os.environ.get(name)
        if raw is None or not str(raw).strip():
            return default
        try:
            val = float(str(raw).strip())
        except (TypeError, ValueError):
            return default
        return max(0.0, min(3600.0, val))

    lo = _read_env("WB_EXT_CHECKIN_GAP_MIN", 120.0)
    hi = _read_env("WB_EXT_CHECKIN_GAP_MAX", 240.0)
    return (min(lo, hi), max(lo, hi))


def _checked_in_today(acct, today):
    """这个账号今天已经签到成功了吗（看落盘的 checkin 记录）。"""
    info = acct.checkin if isinstance(acct.checkin, dict) else {}
    if not info.get("ok"):
        return False
    return str(info.get("checked_at") or "").startswith(today)


def _auto_checkin_worker(accounts, dir_key=None):
    """后台线程：随机打乱并按 2~4 分钟抖动逐个领签到积分；异常吞掉，不影响会话。"""
    import random
    rng = random.SystemRandom()
    pending = list(accounts or ())
    rng.shuffle(pending)
    lo, hi = _auto_checkin_gap_bounds()
    did_prev = False
    try:
        for acct in pending:
            now = time.time()
            today = wb_time.day_key(now)
            if acct.disabled or not getattr(acct, "tasks_enabled", True):
                continue
            if acct.cool_until > now or _checked_in_today(acct, today):
                continue
            if did_prev and hi > 0:
                time.sleep(rng.uniform(lo, hi))
                now = time.time()
                today = wb_time.day_key(now)
                if acct.disabled or not getattr(acct, "tasks_enabled", True):
                    continue
                if acct.cool_until > now or _checked_in_today(acct, today):
                    continue
            did_prev = True
            try:
                _ensure_token(acct)
                checkin_account(acct)
            except CodeArtsError:
                pass
            except Exception:  # noqa: BLE001 - 后台任务，不能把异常抛给调用方
                pass
    finally:
        if dir_key is not None:
            with _AUTO_CHECKIN_LOCK:
                _AUTO_CHECKIN_ACTIVE.discard(dir_key)


def _maybe_auto_checkin(pool):
    """惰性触发每日签到；同步部分只做判断与记账，真正的请求在后台线程错峰执行。"""
    try:
        if getattr(_AUTO_CHECKIN_SUPPRESS, "depth", 0):
            return                      # 本线程正在手动签到，别抢
        if not pool.config.get("credits_auto_claim", False):
            return
        today = wb_time.day_key(time.time())
        now = time.time()
        key = os.path.abspath(str(pool.accounts_dir or "."))
        pending = []
        with _AUTO_CHECKIN_LOCK:
            if key in _AUTO_CHECKIN_ACTIVE:
                return
            state = dict(_AUTO_CHECKIN_STATE.get(key) or {})
            for acct in list(pool.accounts):
                if acct.disabled or not acct.uid or not getattr(acct, "tasks_enabled", True):
                    continue
                if _checked_in_today(acct, today):
                    continue
                entry = state.get(acct.uid) or [today, 0, 0.0]
                if entry[0] != today:
                    entry = [today, 0, 0.0]      # 跨天重置
                if entry[1] >= AUTO_CHECKIN_MAX_ATTEMPTS:
                    continue
                if entry[2] and now - entry[2] < AUTO_CHECKIN_RETRY_GAP:
                    continue
                state[acct.uid] = [today, entry[1] + 1, now]
                pending.append(acct)
            _AUTO_CHECKIN_STATE[key] = state
            if not pending:
                return
            _AUTO_CHECKIN_ACTIVE.add(key)
        try:
            threading.Thread(target=_auto_checkin_worker, args=(pending, key),
                             name="codearts-auto-checkin", daemon=True).start()
        except Exception:
            with _AUTO_CHECKIN_LOCK:
                _AUTO_CHECKIN_ACTIVE.discard(key)
            raise
    except Exception:  # noqa: BLE001 - 自动签到坏了也不能让业务请求失败
        return

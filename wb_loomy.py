"""Loomy (科大讯飞桌面 Agent) 原生出口模块。

职责：
  - 将 Loomy 会话（`session`）与账号池纳入 `workbuddy2api-hub` 统一管理（`realm = "loomy"`）；
  - 通过标准 OpenAI 协议直连 `https://loomyad.xunfei.cn/api/v1/chat/completions`（流式转发、
    非流式由 `wb_proxy` 自动聚合防 60s 504）；
  - 自动补齐上游必需请求头（`Authorization` + `token`、`traceparent`、`loomy-version`、
    `ChatId`/`MsgId`/`TurnId`、`X-Loomy-Request-Purpose` 图片自动切 `kb.vision`、
    `x-session-affinity` 命中 Prompt Cache）；
  - 清洗 2026-11 起上游拒收的空 `content` / 纯图数组；
  - 精准识别 HTTP 200 内嵌业务码（`code=100002` 按 `desc` 区分登录失效与头不匹配、
    账号停用封禁、积分耗尽、内容审核 403/400 不冷却账号）；
  - 支持 `loomy/v1` 号包 JSON、桌面端 `auth-session.json`、`loomy2api` 导出及纯文本批量导入。

依赖：Python 3.9+ 标准库与项目内 `wb_settings` / `wb_time` / `wb_upstream_pool`。
"""

from collections import OrderedDict, deque
import datetime
import hashlib
import http.client
import json
import os
import re
import socket
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed

import wb_settings
import wb_time
import wb_upstream_pool

# ---------------------------------------------------------------------------
# 常量与默认配置
# ---------------------------------------------------------------------------

BASE_HOST = (
    os.environ.get("WB_LOOMY_BASE_URL")
    or "https://loomyad.xunfei.cn/api/v1"
).rstrip("/")

DEFAULT_LOOMY_VERSION = (
    str(os.environ.get("WB_LOOMY_VERSION") or "").strip()
    or "0.9.39"
)

LOOMY_USER_AGENT = (
    str(os.environ.get("WB_LOOMY_USER_AGENT") or "").strip()
    or "Loomy|Desktop|Electron|macOS"
)

EP_CHAT = "/chat/completions"
EP_MODELS = "/models"
EP_POINTS_RECORDS = "/points/records"

CONFIG_FILE = "loomy-config.json"
SUBDIR = "loomy"
STATE_FILE = "state.json"

CHAT_TIMEOUT = 180.0
FIRST_BYTE_TIMEOUT = 25.0
OPEN_BUDGET_SECONDS = 45.0
MODELS_TIMEOUT = 30.0
POINTS_TIMEOUT = 25.0
BUSY_WAIT_SECONDS = 25.0
BUSY_POLL_INTERVAL = 0.25
MODELS_TTL = 300.0
CATALOG_MIN_INTERVAL = 60.0
OVERVIEW_CACHE_TTL = 3.0

ERR_THRESHOLD = 3
ERR_COOLDOWN = 600.0
SOFT_COOLDOWN = 60.0
CREDIT_COOLDOWN = 600.0
MODEL_ERROR_COOLDOWN = 300.0
SERVER_OVERLOAD_MODEL_COOLDOWN = 15.0
MAX_OPEN_ATTEMPTS = 2
ERROR_BODY_MAX = 256 * 1024
MODELS_BODY_MAX = 2 * 1024 * 1024
DEFAULT_MAX_OUTPUT_TOKENS = 65536
CORE_POOL_SIZE_DEFAULT = 10
CORE_MAX_SESSIONS_DEFAULT = 3
CORE_SESSION_TTL_DEFAULT = 30

DEFAULTS = {
    "enabled": False,
    "base_url": BASE_HOST,
    "loomy_version": DEFAULT_LOOMY_VERSION,
    "request_purpose": "chat.message",
    "max_concurrent": 1,
    "busy_wait_seconds": BUSY_WAIT_SECONDS,
    "reserve_points": 0.0,
    "core_pool_size": CORE_POOL_SIZE_DEFAULT,
    "core_max_sessions": CORE_MAX_SESSIONS_DEFAULT,
    "core_session_ttl_minutes": CORE_SESSION_TTL_DEFAULT,
}

SESSION_EXPIRED_MARKERS = (
    "登录已失效",
    "重新登录",
    "session 失效",
    "session失效",
    "登录状态已失效",
    "token 已失效",
    "token已失效",
    "登录过期",
    "会话已过期",
)

BANNED_MARKERS = (
    "账号已被停用",
    "账号已停用",
    "该账号已被停用",
    "账号被封禁",
    "账号已被封禁",
    "账号被禁用",
    "账号已注销",
)

CONTENT_FAULT_MARKERS = (
    "data_inspection_failed",
    "内容可能包含敏感信息",
    "content_filter",
    "sensitive",
    "unsafe",
)

QUOTA_MARKERS = (
    "insufficient_quota",
    "积分不足",
    "余额不足",
    "额度不足",
    "点数不足",
    "points not enough",
)

RATE_LIMIT_MARKERS = (
    "too many requests",
    "rate limit",
    "rate_limit",
    "频率超限",
    "请求过于频繁",
    "并发",
    "限流",
)

FALLBACK_MODELS = (
    {"id": "DeepSeek-V4.1-Flash", "name": "DeepSeek V4.1 Flash (x2.0)", "multiplier": 2.0,
     "context_length": 1048576, "modalities": ["text", "image"]},
    {"id": "deepseek-v4-flash-1017", "name": "DeepSeek V4 Flash 1017 (x2.0)", "multiplier": 2.0,
     "context_length": 1048576, "modalities": ["text", "image"]},
    {"id": "GLM-5.3-Flash", "name": "GLM 5.3 Flash (x0.8)", "multiplier": 0.8,
     "context_length": 1048576, "modalities": ["text", "image", "video"]},
    {"id": "qwen3.8-flash", "name": "Qwen 3.8 Flash (x0.8)", "multiplier": 0.8,
     "context_length": 1000000, "modalities": ["text", "image", "video"]},
    {"id": "spark-x2.6", "name": "Spark-X2.6 正式版 (x0.0)", "multiplier": 0.0,
     "context_length": 1048576, "modalities": ["text"]},
    {"id": "mimo-v2.5", "name": "MiMo V2.5 (x3.3)", "multiplier": 3.3,
     "context_length": 1048576, "modalities": ["text", "image", "audio", "video"]},
)

DEFAULT_MODEL = "DeepSeek-V4.1-Flash"
MODEL_ALIASES = {
    "deepseek-v4.1-flash-1017": "deepseek-v4-flash-1017",
}
_PREFERRED_TEST_MODELS = (
    "spark-x2.6",
    "GLM-5.3-Flash",
    "qwen3.8-flash",
    "DeepSeek-V4.1-Flash",
    "deepseek-v4-flash-1017",
)

_NON_CHAT_MODEL_RE = re.compile(
    r"(?:image|seedream|embed|rerank|whisper|tts|asr|video|sora|wanx|kling)",
    re.IGNORECASE,
)

# ---------------------------------------------------------------------------
# 异常体系（对齐 wb_codearts / wb_lingxi）
# ---------------------------------------------------------------------------


class LoomyError(Exception):
    def __init__(self, message, status=None, code=None):
        super().__init__(str(message))
        self.status = status
        self.code = code


class LoomyBadRequest(LoomyError):
    """客户端参数错误或内容审核拦截（HTTP 400，不冷却账号、不换号）。"""


class LoomyAuthError(LoomyError):
    """上游登录态失效或账号被停用（permanent=True 时停用账号并换号）。"""

    def __init__(self, message, status=401, code=None, permanent=True, banned=False):
        super().__init__(message, status=status, code=code)
        self.permanent = bool(permanent)
        self.banned = bool(banned)


class LoomyModelError(LoomyError):
    """单模型权限或可用性错误，只冷却 (uid, model) 不波及其他模型。"""


class LoomyNotFound(LoomyError):
    pass


class LoomyConflict(LoomyError):
    pass


class LoomyUnavailable(LoomyError):
    pass


class LoomyBusy(LoomyUnavailable):
    pass


class LoomyUpstreamError(LoomyError):
    """可换号重试的上游异常（429 / 积分不足 / 5xx）。"""


# ---------------------------------------------------------------------------
# 通用工具函数
# ---------------------------------------------------------------------------


def _log(msg):
    try:
        from wb_proxy import log as proxy_log
        proxy_log("loomy: %s" % msg)
    except Exception:
        pass


def _clamp_int(val, default, lo, hi):
    try:
        n = int(val)
    except (TypeError, ValueError):
        return default
    return max(lo, min(hi, n))


def _clamp_float(val, default, lo, hi):
    try:
        n = float(val)
    except (TypeError, ValueError):
        return default
    return max(lo, min(hi, n))


def _safe_uid(uid):
    raw = re.sub(r"[^A-Za-z0-9._-]+", "_", str(uid or "").strip())
    return raw.strip("._-") or ""


def _parse_expire_ts(value):
    """把 ISO-8601 字符串或秒/毫秒时间戳归一化成 Unix 秒；无效返回 0.0。"""
    if value in (None, "", 0, "0"):
        return 0.0
    if isinstance(value, (int, float)):
        v = float(value)
        if v > 1e12:
            v = v / 1000.0
        return v if v > 0 else 0.0
    s = str(value).strip()
    if not s:
        return 0.0
    try:
        v = float(s)
        if v > 1e12:
            v = v / 1000.0
        return v if v > 0 else 0.0
    except ValueError:
        pass
    try:
        iso = s[:-1] + "+00:00" if s.endswith("Z") else s
        dt = datetime.datetime.fromisoformat(iso)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=datetime.timezone.utc)
        return float(dt.timestamp())
    except Exception:
        return 0.0


def _atomic_write_json(path, data, mode=0o600):
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".loomy-", suffix=".tmp", dir=directory)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(data, fh, ensure_ascii=False, indent=2)
            fh.flush()
            os.fsync(fh.fileno())
        try:
            os.chmod(tmp, mode)
        except OSError:
            pass
        os.replace(tmp, path)
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def _requested_effort(payload):
    if not isinstance(payload, dict):
        return ""
    val = payload.get("reasoning_effort")
    if isinstance(val, str) and val.strip():
        return val.strip().lower()
    reasoning = payload.get("reasoning")
    if isinstance(reasoning, dict):
        eff = reasoning.get("effort")
        if isinstance(eff, str) and eff.strip():
            return eff.strip().lower()
    return ""


# ---------------------------------------------------------------------------
# 配置读写
# ---------------------------------------------------------------------------


def _config_path(accounts_dir):
    return os.path.join(accounts_dir, CONFIG_FILE)


def load_config(accounts_dir):
    cfg = dict(DEFAULTS)
    cfg["accounts_dir"] = accounts_dir
    path = _config_path(accounts_dir)
    if os.path.exists(path):
        try:
            with open(path, encoding="utf-8") as fh:
                raw = json.load(fh)
            if isinstance(raw, dict):
                cfg.update(raw)
        except Exception:
            pass
    cfg["accounts_dir"] = accounts_dir
    cfg["enabled"] = bool(cfg.get("enabled"))
    base = str(cfg.get("base_url") or BASE_HOST).strip().rstrip("/")
    cfg["base_url"] = base if base.startswith(("http://", "https://")) else BASE_HOST
    ver = str(cfg.get("loomy_version") or DEFAULT_LOOMY_VERSION).strip()
    cfg["loomy_version"] = ver or DEFAULT_LOOMY_VERSION
    purpose = str(cfg.get("request_purpose") or "chat.message").strip()
    cfg["request_purpose"] = purpose or "chat.message"
    cfg["max_concurrent"] = _clamp_int(cfg.get("max_concurrent"), 1, 1, 20)
    cfg["busy_wait_seconds"] = _clamp_float(cfg.get("busy_wait_seconds"), BUSY_WAIT_SECONDS, 1.0, 120.0)
    cfg["reserve_points"] = _clamp_float(cfg.get("reserve_points"), 0.0, 0.0, 1000000.0)
    cfg["core_pool_size"] = _clamp_int(cfg.get("core_pool_size"), CORE_POOL_SIZE_DEFAULT, 1, 100)
    cfg["core_max_sessions"] = _clamp_int(cfg.get("core_max_sessions"), CORE_MAX_SESSIONS_DEFAULT, 1, 50)
    cfg["core_session_ttl_minutes"] = _clamp_int(
        cfg.get("core_session_ttl_minutes"), CORE_SESSION_TTL_DEFAULT, 1, 1440
    )
    return cfg


def save_config(accounts_dir, patch):
    if not isinstance(patch, dict):
        raise LoomyBadRequest("loomy 配置必须是对象")
    cur = load_config(accounts_dir)
    allowed = set(DEFAULTS.keys())
    for k, v in patch.items():
        if k in allowed:
            cur[k] = v
    to_save = {k: cur[k] for k in DEFAULTS.keys()}
    _atomic_write_json(_config_path(accounts_dir), to_save, mode=0o600)
    invalidate_models()
    invalidate_overview()
    return load_config(accounts_dir)


def masked_config(accounts_dir):
    cfg = load_config(accounts_dir)
    return {k: cfg[k] for k in DEFAULTS.keys()}


def configured_config(cfg):
    return bool(isinstance(cfg, dict) and cfg.get("enabled"))


def configured(accounts_dir):
    return configured_config(load_config(accounts_dir))


# ---------------------------------------------------------------------------
# 账号文件存储
# ---------------------------------------------------------------------------


def loomy_dir(accounts_dir):
    return os.path.join(accounts_dir, SUBDIR)


def _auth_path(accounts_dir, uid):
    safe = _safe_uid(uid)
    if not safe:
        raise LoomyBadRequest("无效的 Loomy UID")
    return os.path.join(loomy_dir(accounts_dir), "loomy-%s.json" % safe)


def save_auth(accounts_dir, auth):
    if not isinstance(auth, dict):
        raise LoomyBadRequest("账号数据必须是对象")
    uid = _safe_uid(auth.get("user_id") or auth.get("uid") or auth.get("userid"))
    session = str(auth.get("session") or "").strip()
    if not uid or not session:
        raise LoomyBadRequest("账号缺少 user_id 或 session")
    doc = {
        "user_id": uid,
        "user_name": str(auth.get("user_name") or auth.get("nickname") or auth.get("phone") or uid).strip()[:120],
        "phone": str(auth.get("phone") or "").strip()[:32],
        "session": session,
        "expire_at": _parse_expire_ts(auth.get("expire_at")),
        "proxySlot": str(auth.get("proxySlot") or "").strip(),
        "updated_at": int(auth.get("updated_at") or time.time()),
    }
    _atomic_write_json(_auth_path(accounts_dir, uid), doc, mode=0o600)
    return doc


def load_auths(accounts_dir):
    folder = loomy_dir(accounts_dir)
    if not os.path.isdir(folder):
        return []
    out = []
    for name in sorted(os.listdir(folder)):
        if not (name.startswith("loomy-") and name.endswith(".json")):
            continue
        path = os.path.join(folder, name)
        try:
            with open(path, encoding="utf-8") as fh:
                doc = json.load(fh)
            if not isinstance(doc, dict):
                continue
            uid = _safe_uid(doc.get("user_id") or doc.get("uid") or doc.get("userid"))
            session = str(doc.get("session") or "").strip()
            if not uid or not session:
                continue
            doc["user_id"] = uid
            doc["user_name"] = str(doc.get("user_name") or doc.get("phone") or uid).strip()
            doc["phone"] = str(doc.get("phone") or "").strip()
            doc["session"] = session
            doc["expire_at"] = _parse_expire_ts(doc.get("expire_at"))
            doc["proxySlot"] = str(doc.get("proxySlot") or "").strip()
            out.append(doc)
        except Exception:
            continue
    return out


# ---------------------------------------------------------------------------
# HTTP 传输层（复用 wb_upstream_pool 与按号代理槽位）
# ---------------------------------------------------------------------------


def _default_opener(proxy=""):
    proxy = str(proxy or "").strip()
    if proxy:
        return urllib.request.build_opener(
            urllib.request.ProxyHandler({"http": proxy, "https": proxy})
        )
    return urllib.request.build_opener(urllib.request.ProxyHandler({}))


_DEFAULT_OPENER_FN = _default_opener
_opener = _DEFAULT_OPENER_FN


def _request_identity(headers):
    if not headers:
        return ""
    pairs = headers.items() if hasattr(headers, "items") else headers
    for key, value in pairs:
        if str(key or "").strip().lower() == "token" and value:
            return "loomy-ses:" + hashlib.sha256(str(value).encode("utf-8", "replace")).hexdigest()[:16]
    return ""


def _open_url(req, timeout=30.0, proxy="", identity=None):
    proxy = str(proxy or "").strip()
    if _opener is _DEFAULT_OPENER_FN:
        target_is_https = str(req.full_url).lower().startswith("https://")
        bridge_required = target_is_https and wb_upstream_pool.tls_bridge_required()
        if bridge_required and not wb_upstream_pool.enabled():
            raise LoomyUnavailable(
                "连不上 Loomy 上游：TLS bridge requires WB_UPSTREAM_KEEPALIVE to be enabled"
            )
        if wb_upstream_pool.enabled():
            ident = (
                identity if identity is not None
                else _request_identity(getattr(req, "headers", None))
            )
            try:
                return wb_upstream_pool.urlopen(req, timeout=timeout, proxy=proxy, identity=ident)
            except wb_upstream_pool.PoolBypass:
                if bridge_required:
                    raise LoomyUnavailable(
                        "连不上 Loomy 上游：TLS bridge cannot handle this proxy or redirect"
                    )
    return _opener(proxy).open(req, timeout=timeout)


def _traceparent():
    return "00-%s-%s-01" % (uuid.uuid4().hex, uuid.uuid4().hex[:16])


def _chat_id_for(session):
    h = hashlib.sha256(str(session or "").encode("utf-8", "replace")).hexdigest()
    return "chat-%s-%s-%s-%s-%s" % (h[:8], h[8:12], h[12:16], h[16:20], h[20:32])


def _has_image_part(payload):
    if not isinstance(payload, dict):
        return False
    for message in payload.get("messages") or ():
        if not isinstance(message, dict):
            continue
        content = message.get("content")
        if isinstance(content, list):
            for part in content:
                if not isinstance(part, dict):
                    continue
                if part.get("type") in ("image_url", "input_image", "image") or "image_url" in part:
                    return True
    return False


def _session_affinity_header(session, payload, session_key=None):
    seed = str(session_key or "").strip()
    if not seed and isinstance(payload, dict):
        for message in payload.get("messages") or ():
            if not isinstance(message, dict) or message.get("role") != "user":
                continue
            content = message.get("content")
            if isinstance(content, str) and content.strip():
                seed = content[:512]
                break
            if isinstance(content, list):
                texts = [
                    str(p.get("text") or "")
                    for p in content
                    if isinstance(p, dict) and p.get("type") in ("text", "input_text")
                ]
                joined = "\n".join(t for t in texts if t.strip())
                if joined:
                    seed = joined[:512]
                    break
    raw = (str(session or "") + "\x00" + seed).encode("utf-8", "backslashreplace")
    return "ses_" + hashlib.sha256(raw).hexdigest()[:32]


def _base_headers(session, cfg=None, accept="application/json"):
    ver = str((cfg or {}).get("loomy_version") or DEFAULT_LOOMY_VERSION).strip()
    headers = {
        "Accept": accept,
        "Content-Type": "application/json",
        "Authorization": "Bearer %s" % session,
        "token": session,
        "traceparent": _traceparent(),
        "User-Agent": LOOMY_USER_AGENT,
    }
    if ver:
        headers["loomy-version"] = ver
    return headers


def _chat_headers(session, cfg, payload, session_key=None):
    headers = _base_headers(session, cfg, accept="text/event-stream")
    msg_id = "msg-%s" % uuid.uuid4()
    purpose = str((cfg or {}).get("request_purpose") or "chat.message").strip() or "chat.message"
    if _has_image_part(payload):
        purpose = "kb.vision"
    headers.update({
        "ChatId": _chat_id_for(session),
        "MsgId": msg_id,
        "TurnId": msg_id,
        "InvokeOrigin": "user",
        "X-Loomy-Request-Purpose": purpose,
        "x-session-affinity": _session_affinity_header(session, payload, session_key=session_key),
    })
    return headers


# ---------------------------------------------------------------------------
# 错误分类（严格区分 100002 登录失效 vs 缺 token、封号、审核 403、积分不足）
# ---------------------------------------------------------------------------


def _extract_error_fields(raw_or_obj):
    obj = raw_or_obj
    text = ""
    if isinstance(raw_or_obj, bytes):
        text = raw_or_obj.decode("utf-8", "replace").strip()
        try:
            obj = json.loads(text)
        except Exception:
            obj = None
    elif isinstance(raw_or_obj, str):
        text = raw_or_obj.strip()
        try:
            obj = json.loads(text)
        except Exception:
            obj = None
    if isinstance(obj, dict):
        err_obj = obj.get("error") if isinstance(obj.get("error"), dict) else None
        code = str(
            obj.get("code")
            or (err_obj.get("code") if err_obj else "")
            or (err_obj.get("type") if err_obj else "")
            or ""
        ).strip()
        desc = str(
            obj.get("desc")
            or (err_obj.get("message") if err_obj else "")
            or obj.get("message")
            or obj.get("msg")
            or (obj.get("error") if isinstance(obj.get("error"), str) else "")
            or ""
        ).strip()
        err_type = str(err_obj.get("type") or "").strip() if err_obj else ""
        return code, desc or text[:300], err_type
    return "", text[:300], ""


def _classify_error(code, message, status=None, err_type=""):
    code_s = str(code or "").strip()
    msg_s = str(message or "").strip()
    type_s = str(err_type or "").strip()
    joined = (code_s + " " + type_s + " " + msg_s).lower()

    # 1. 内容审核拦截（上游常回 HTTP 403 data_inspection_failed）：绝不封号或冷却
    if any(m in joined for m in CONTENT_FAULT_MARKERS):
        return LoomyBadRequest(msg_s or "请求内容触发上游安全审核", status=400, code=code_s or "content_filter")

    # 2. 账号被上游停用/封禁（永久停用并换号）
    if any(m in msg_s for m in BANNED_MARKERS):
        return LoomyAuthError(msg_s or "账号已被停用", status=403, code=code_s or "BANNED", permanent=True, banned=True)

    # 3. 缺少 token 属于鉴权头问题，不是登录态失效，不判死号
    if "缺少 token" in msg_s or "missing token" in joined:
        return LoomyUpstreamError(msg_s or "上游鉴权头不匹配（缺少 token）", status=502, code=code_s or "100002")

    # 4. 登录态失效（HTTP 401 或 HTTP 200 code=100002 且 desc 命中失效关键词）
    if status == 401 or any(m in msg_s for m in SESSION_EXPIRED_MARKERS):
        return LoomyAuthError(msg_s or "登录已失效，请重新导入 Session", status=401, code=code_s or "100002", permanent=True)

    # 5. 积分/额度不足（402 或 insufficient_quota）
    if status == 402 or any(m in joined for m in QUOTA_MARKERS):
        return LoomyUpstreamError(msg_s or "Loomy 账号积分不足", status=429, code="CREDIT_EXHAUSTED")

    # 6. 模型不存在或无权调用
    if status == 404 or "model not found" in joined or "模型不存在" in msg_s or "无权调用" in msg_s:
        return LoomyModelError(msg_s or "上游模型不可用", status=status or 404, code=code_s or "MODEL_UNAVAILABLE")

    # 7. 限流 / 并发
    if status == 429 or any(m in joined for m in RATE_LIMIT_MARKERS):
        return LoomyUpstreamError(msg_s or "Loomy 上游限流", status=429, code=code_s or "429")

    # 8. HTTP 400 参数错
    if status == 400:
        return LoomyBadRequest(msg_s or "请求参数错误", status=400, code=code_s or "400")

    # 9. 其他 403（非审核、非封禁）：短冷却换号
    if status == 403:
        return LoomyUpstreamError(msg_s or "Loomy 上游返回 403", status=403, code=code_s or "403")

    if status is not None and status >= 500:
        return LoomyUnavailable("Loomy 上游返回 HTTP %s：%s" % (status, msg_s), status=status, code=code_s or str(status))

    return LoomyUpstreamError(msg_s or "Loomy 上游异常", status=status or 502, code=code_s or None)


def _check_business_envelope(obj, status=200):
    """检查 Loomy HTTP 200 响应里的隐藏业务错误；正常则返回 None，异常则抛对应 LoomyError。"""
    if not isinstance(obj, dict):
        return
    if obj.get("choices") or obj.get("object") in ("list", "chat.completion", "chat.completion.chunk"):
        return
    if obj.get("error"):
        code, desc, err_type = _extract_error_fields(obj)
        raise _classify_error(code, desc, status=status if status >= 400 else None, err_type=err_type)
    code = obj.get("code")
    desc = str(obj.get("desc") or obj.get("message") or "").strip()
    code_s = "" if code is None else str(code).strip()
    if code_s in ("", "000000", "0"):
        return
    if desc in ("", "成功", "success", "ok") and obj.get("data") is not None:
        return
    raise _classify_error(code_s, desc or ("code=%s" % code_s), status=status if status >= 400 else None)


def _http_raw(method, url, headers=None, body=None, timeout=30.0, proxy="", max_bytes=ERROR_BODY_MAX * 4):
    req = urllib.request.Request(url, data=body, headers=dict(headers or {}), method=method)
    try:
        with _open_url(req, timeout=timeout, proxy=proxy) as resp:
            raw = resp.read(max_bytes)
            if len(raw) >= max_bytes and resp.read(1):
                raise LoomyError("上游响应体超过上限", status=getattr(resp, "status", 502))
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
        raise LoomyUnavailable("连不上 Loomy 上游：%s" % reason, status=502)


def _json_http(method, url, headers=None, body=None, timeout=30.0, proxy="", max_bytes=ERROR_BODY_MAX * 4):
    raw_bytes = json.dumps(body, ensure_ascii=False).encode("utf-8", "replace") if body is not None else None
    status, raw = _http_raw(method, url, headers=headers, body=raw_bytes, timeout=timeout, proxy=proxy, max_bytes=max_bytes)
    try:
        parsed = json.loads(raw.decode("utf-8", "replace"))
    except Exception:
        parsed = None
    if status >= 400:
        code, desc, err_type = _extract_error_fields(parsed if isinstance(parsed, dict) else raw)
        raise _classify_error(code, desc, status=status, err_type=err_type)
    if not isinstance(parsed, dict):
        raise LoomyError("Loomy 返回了无法解析的 JSON：%s" % raw[:200].decode("utf-8", "replace"), status=502)
    _check_business_envelope(parsed, status=status)
    return parsed


# ---------------------------------------------------------------------------
# 请求体规整（复用 wb_proxy 工具/角色管线 + Loomy 空内容/图片清洗）
# ---------------------------------------------------------------------------


def _normalize_content(content):
    if content is None:
        return " "
    if isinstance(content, str):
        return content if content.strip() else " "
    if not isinstance(content, list):
        text = str(content)
        return text if text.strip() else " "

    parts = []
    for piece in content:
        if isinstance(piece, str):
            if piece.strip():
                parts.append({"type": "text", "text": piece})
            continue
        if not isinstance(piece, dict):
            continue
        ptype = str(piece.get("type") or "").strip().lower()
        if ptype in ("text", "input_text", "output_text"):
            text = piece.get("text")
            if text is not None and str(text).strip():
                parts.append({"type": "text", "text": str(text)})
            continue
        if ptype not in ("image_url", "input_image", "image") and "image_url" not in piece:
            continue
        raw = piece.get("image_url") or piece.get("url")
        url = ""
        if isinstance(raw, dict):
            url = str(raw.get("url") or "")
        elif raw:
            url = str(raw)
        if not url and isinstance(piece.get("source"), dict):
            src = piece["source"]
            stype = str(src.get("type") or "").strip().lower()
            if stype == "base64":
                media = str(src.get("media_type") or "image/png")
                data = str(src.get("data") or "")
                if data:
                    url = "data:%s;base64,%s" % (media, data)
            elif stype == "url":
                url = str(src.get("url") or "")
        if not url and piece.get("data"):
            mime = str(piece.get("mimeType") or piece.get("mime_type") or "image/png")
            url = "data:%s;base64,%s" % (mime, piece["data"])
        if url:
            img = {"url": url}
            if isinstance(raw, dict) and raw.get("detail"):
                img["detail"] = str(raw["detail"])
            parts.append({"type": "image_url", "image_url": img})

    has_image = any(p.get("type") == "image_url" for p in parts)
    if has_image:
        has_text = any(p.get("type") == "text" and str(p.get("text") or "").strip() for p in parts)
        if not has_text:
            parts.insert(0, {"type": "text", "text": "[image]"})
        return parts
    merged = "".join(str(p.get("text") or "") for p in parts)
    return merged if merged.strip() else " "


def _sanitize_messages(messages):
    out = []
    for msg in messages or ():
        if not isinstance(msg, dict):
            continue
        item = dict(msg)
        role = str(item.get("role") or "").strip()
        if role == "developer":
            item["role"] = "system"
            role = "system"
        has_tools = bool(item.get("tool_calls"))
        content = item.get("content")
        if has_tools and (content is None or (isinstance(content, str) and not content.strip())):
            item["content"] = " "
        else:
            item["content"] = _normalize_content(content)
        out.append(item)
    return out


def build_chat_body(payload, session_key=None):
    """收敛客户端载荷为 Loomy `/api/v1/chat/completions` 请求体（始终强制 stream=True 防 60s 504）。"""
    if not isinstance(payload, dict):
        raise LoomyBadRequest("request body must be a JSON object")

    try:
        from wb_proxy import (
            cleanup_orphan_tool_calls,
            merge_adjacent_tool_calls,
            normalize_roles,
            normalize_tools,
            reorder_early_tool_results,
            repack_tool_result_blocks,
            strip_replay_boundaries,
        )
    except Exception:
        cleanup_orphan_tool_calls = None
        merge_adjacent_tool_calls = None
        normalize_roles = None
        normalize_tools = None
        reorder_early_tool_results = None
        repack_tool_result_blocks = None
        strip_replay_boundaries = None

    allowed = {
        "model", "messages", "temperature", "top_p", "max_tokens",
        "max_completion_tokens", "reasoning_effort", "tools", "tool_choice",
        "stop", "frequency_penalty", "presence_penalty", "seed",
        "response_format", "top_k", "parallel_tool_calls",
        "enable_thinking", "chat_template_kwargs",
    }
    body = {str(k): v for k, v in payload.items() if str(k) in allowed}
    body["model"] = str(payload.get("model") or DEFAULT_MODEL).strip() or DEFAULT_MODEL

    messages = payload.get("messages")
    if not isinstance(messages, list) or not messages:
        raise LoomyBadRequest("messages must be a non-empty list")

    msgs = list(messages)
    if callable(normalize_roles):
        msgs = normalize_roles(msgs)
    msgs = [m for m in msgs if isinstance(m, dict)]
    if callable(merge_adjacent_tool_calls):
        msgs, _ = merge_adjacent_tool_calls(msgs)
    if callable(reorder_early_tool_results):
        msgs, _ = reorder_early_tool_results(msgs)
    if callable(repack_tool_result_blocks):
        msgs, _ = repack_tool_result_blocks(msgs)
    if callable(cleanup_orphan_tool_calls):
        msgs, _ = cleanup_orphan_tool_calls(msgs)
    if callable(strip_replay_boundaries):
        msgs = strip_replay_boundaries(msgs)
    body["messages"] = _sanitize_messages(msgs)
    if not body["messages"]:
        raise LoomyBadRequest("messages must be a non-empty list")

    if "tools" in body and callable(normalize_tools):
        normalize_tools(body)
        if not body.get("tools"):
            body.pop("tools", None)
            body.pop("tool_choice", None)

    if body.get("max_completion_tokens") and not body.get("max_tokens"):
        body["max_tokens"] = body["max_completion_tokens"]

    # 始终以流式向上游拉取，彻底避开 Loomy 非流式 ~60s 504 截断；
    # 客户端要求 stream=false 时由 wb_proxy._chat_nonstream_response 聚合回包。
    body["stream"] = True
    return body


# ---------------------------------------------------------------------------
# 账号对象与账号池
# ---------------------------------------------------------------------------


class LoomyAccount:
    def __init__(self, auth, pool):
        self.pool = pool
        self.uid = str(auth["user_id"])
        self.nickname = str(auth.get("user_name") or auth.get("phone") or self.uid)
        self.phone = str(auth.get("phone") or "")
        self.session = str(auth["session"])
        self.expire_at = float(auth.get("expire_at") or 0.0)
        self.proxy_slot = str(auth.get("proxySlot") or "")
        self.proxy_url = ""
        self.updated_at = int(auth.get("updated_at") or 0)

        self.err_count = 0
        self.cool_until = 0.0
        self.last_cool_until_ts = 0.0
        self.model_cooldowns = {}
        self.disabled = False
        self.disabled_reason = ""
        self.manual_disabled = False
        self.last_error = ""
        self.note = ""
        self.in_flight = 0
        self.requests = 0
        self.credits_cache = None  # {balance, daily_balance, available, ledger_total, fetched_at}
        self.hub_points_spent = 0.0
        self._last_request_finished_at = 0.0
        self.models = None
        self.models_at = 0.0
        self._lock = threading.Lock()

    def is_expired(self, now=None):
        now = time.time() if now is None else now
        return bool(self.expire_at and self.expire_at > 0 and now >= self.expire_at)

    def expire_days_left(self, now=None):
        now = time.time() if now is None else now
        if not self.expire_at or self.expire_at <= 0:
            return None
        return round((self.expire_at - now) / 86400.0, 1)

    def available_points(self):
        c = self.credits_cache or {}
        if c.get("available") is not None:
            try:
                return float(c["available"])
            except (TypeError, ValueError):
                pass
        bal = c.get("balance")
        daily = c.get("daily_balance")
        if bal is not None or daily is not None:
            try:
                return float(bal or 0.0) + float(daily or 0.0)
            except (TypeError, ValueError):
                pass
        return None

    def daily_points(self):
        c = self.credits_cache or {}
        if c.get("daily_balance") is not None:
            try:
                return float(c["daily_balance"])
            except (TypeError, ValueError):
                pass
        return 0.0

    def apply_points_deduction(self, points_consumed):
        try:
            pts = float(points_consumed or 0.0)
        except (TypeError, ValueError):
            return
        if pts <= 0:
            return
        with self._lock:
            self.hub_points_spent = round(self.hub_points_spent + pts, 4)
            self._last_request_finished_at = time.time()
            if isinstance(self.credits_cache, dict):
                daily = self.credits_cache.get("daily_balance")
                bal = self.credits_cache.get("balance")
                rem_pts = pts
                if daily is not None:
                    try:
                        d_val = float(daily)
                        take = min(max(0.0, d_val), rem_pts)
                        self.credits_cache["daily_balance"] = round(max(0.0, d_val - take), 2)
                        rem_pts -= take
                    except (TypeError, ValueError):
                        pass
                if rem_pts > 0 and bal is not None:
                    try:
                        b_val = float(bal)
                        self.credits_cache["balance"] = round(max(0.0, b_val - rem_pts), 2)
                    except (TypeError, ValueError):
                        pass
                if self.credits_cache.get("balance") is not None or self.credits_cache.get("daily_balance") is not None:
                    self.credits_cache["available"] = round(
                        float(self.credits_cache.get("balance") or 0.0)
                        + float(self.credits_cache.get("daily_balance") or 0.0),
                        2,
                    )

    def is_model_cooling(self, model, now=None):
        now = time.time() if now is None else now
        key = str(model or "").strip().lower()
        if not key:
            return False
        until = self.model_cooldowns.get(key, 0.0)
        if until <= now:
            self.model_cooldowns.pop(key, None)
            return False
        return True

    def cooling_remaining(self, now=None):
        now = time.time() if now is None else now
        return max(0.0, float(self.cool_until or 0.0) - now)

    def to_row(self, now=None, max_concurrent=1):
        now = time.time() if now is None else now
        with self._lock:
            cooling_s = max(0.0, float(self.cool_until or 0.0) - now)
            expired = self.is_expired(now)
            c = dict(self.credits_cache) if isinstance(self.credits_cache, dict) else {}
            bal = c.get("balance")
            daily = c.get("daily_balance")
            avail = self.available_points()
            status = "ok"
            if self.disabled:
                status = "disabled"
            elif expired:
                status = "expired"
            elif cooling_s > 0:
                status = "cooling"
            return {
                "uid": self.uid,
                "nickname": self.nickname,
                "phone": self.phone,
                "note": self.note,
                "status": status,
                "disabled": bool(self.disabled),
                "manual_disabled": bool(self.manual_disabled),
                "disabled_reason": self.disabled_reason,
                "last_error": self.last_error,
                "cooling_seconds": int(round(cooling_s)),
                "cool_until": wb_time.iso_seconds(self.cool_until) if cooling_s > 0 else None,
                "err_count": int(self.err_count),
                "expire_at": wb_time.iso_seconds(self.expire_at) if self.expire_at > 0 else None,
                "expire_days_left": self.expire_days_left(now),
                "expired": expired,
                "in_flight": int(self.in_flight),
                "max_concurrent": int(max_concurrent),
                "requests": int(self.requests),
                "proxy_slot": self.proxy_slot,
                "balance": bal,
                "daily_balance": daily,
                "available_balance": avail,
                "ledger_total": c.get("ledger_total"),
                "credits_fetched_at": wb_time.iso_seconds(c["fetched_at"]) if c.get("fetched_at") else None,
                "hub_points_spent": round(float(self.hub_points_spent or 0.0), 2),
                "updated_at": wb_time.iso_seconds(self.updated_at) if self.updated_at else None,
            }


class LoomyPool:
    def __init__(self, accounts_dir):
        self.accounts_dir = accounts_dir
        self.state_file = os.path.join(loomy_dir(accounts_dir), STATE_FILE)
        self._lock = threading.RLock()
        self.accounts = []
        self._sessions = OrderedDict()  # session_key -> (uid, last_used_ts)
        self._core_uids = []
        self._core_dirty = False
        self.load()

    def _load_state(self):
        try:
            with open(self.state_file, encoding="utf-8") as fh:
                raw = json.load(fh)
            return raw if isinstance(raw, dict) else {}
        except Exception:
            return {}

    def save_state(self):
        with self._lock:
            payload = {}
            for a in self.accounts:
                with a._lock:
                    payload[a.uid] = {
                        "err_count": int(a.err_count),
                        "cool_until": float(a.cool_until),
                        "last_cool_until_ts": float(a.last_cool_until_ts),
                        "disabled": bool(a.disabled),
                        "reason": str(a.disabled_reason or ""),
                        "manual_disabled": bool(a.manual_disabled),
                        "last_error": str(a.last_error or ""),
                        "note": str(a.note or "")[:200],
                        "credits_cache": dict(a.credits_cache) if isinstance(a.credits_cache, dict) else None,
                        "hub_points_spent": round(float(a.hub_points_spent or 0.0), 4),
                        "last_request_finished_at": float(a._last_request_finished_at or 0.0),
                    }
        try:
            _atomic_write_json(self.state_file, payload, mode=0o600)
        except Exception as exc:
            _log("save_state failed: %s" % exc)

    def load(self):
        auths = load_auths(self.accounts_dir)
        state = self._load_state()
        accounts = []
        for auth in auths:
            acct = LoomyAccount(auth, self)
            entry = state.get(acct.uid) or {}
            acct.err_count = int(entry.get("err_count") or 0)
            acct.cool_until = float(entry.get("cool_until") or 0.0)
            acct.last_cool_until_ts = float(entry.get("last_cool_until_ts") or 0.0)
            acct.disabled = bool(entry.get("disabled"))
            acct.disabled_reason = str(entry.get("reason") or "")
            acct.manual_disabled = entry.get("manual_disabled") is True
            acct.last_error = str(entry.get("last_error") or "")
            acct.note = str(entry.get("note") or "")[:200]
            if isinstance(entry.get("credits_cache"), dict):
                acct.credits_cache = dict(entry["credits_cache"])
            try:
                acct.hub_points_spent = max(0.0, float(entry.get("hub_points_spent") or 0.0))
            except (TypeError, ValueError):
                acct.hub_points_spent = 0.0
            try:
                acct._last_request_finished_at = max(0.0, float(entry.get("last_request_finished_at") or 0.0))
            except (TypeError, ValueError):
                acct._last_request_finished_at = 0.0
            accounts.append(acct)
        with self._lock:
            self.accounts = accounts
        self.apply_proxy_slots()

    def apply_proxy_slots(self, slots=None):
        if slots is None:
            try:
                slots = wb_settings.proxy_slots(self.accounts_dir)
            except Exception:
                slots = []
        slot_map = {}
        for item in slots or ():
            if isinstance(item, dict) and item.get("id"):
                slot_map[str(item["id"])] = str(item.get("url") or "").strip()
        with self._lock:
            for acct in self.accounts:
                acct.proxy_url = slot_map.get(acct.proxy_slot, "") if acct.proxy_slot else ""

    def get(self, uid):
        key = str(uid or "").strip()
        with self._lock:
            for a in self.accounts:
                if a.uid == key:
                    return a
        return None

    def add(self, auth, note=None, initial_credits=None):
        uid = str(auth["user_id"])
        with self._lock:
            existing = self.get(uid)
            if existing is not None:
                existing.nickname = str(auth.get("user_name") or existing.nickname)
                existing.phone = str(auth.get("phone") or existing.phone)
                existing.session = str(auth["session"])
                existing.expire_at = float(auth.get("expire_at") or existing.expire_at or 0.0)
                existing.updated_at = int(auth.get("updated_at") or time.time())
                if auth.get("proxySlot"):
                    existing.proxy_slot = str(auth["proxySlot"])
                # 新 session 覆盖后自动解除因过期导致的停用
                if not existing.manual_disabled:
                    existing.disabled = False
                    existing.disabled_reason = ""
                existing.last_error = ""
                existing.err_count = 0
                existing.cool_until = 0.0
                existing.model_cooldowns.clear()
                if note is not None:
                    existing.note = str(note or "").strip()[:200]
                if isinstance(initial_credits, dict):
                    existing.credits_cache = dict(initial_credits)
                acct = existing
            else:
                acct = LoomyAccount(auth, self)
                if note is not None:
                    acct.note = str(note or "").strip()[:200]
                if isinstance(initial_credits, dict):
                    acct.credits_cache = dict(initial_credits)
                self.accounts.append(acct)
        self.apply_proxy_slots()
        self.save_state()
        return acct

    def remove(self, uid, save=True):
        key = str(uid or "").strip()
        with self._lock:
            found = None
            for i, a in enumerate(self.accounts):
                if a.uid == key:
                    found = self.accounts.pop(i)
                    break
            if found is None:
                return False
            self._core_uids = [u for u in self._core_uids if u != key]
            for sk in [k for k, v in self._sessions.items() if v[0] == key]:
                self._sessions.pop(sk, None)
        path = os.path.join(loomy_dir(self.accounts_dir), "loomy-%s.json" % _safe_uid(key))
        try:
            if os.path.exists(path):
                os.unlink(path)
        except OSError:
            pass
        if save:
            self.save_state()
        return True

    def enable(self, uid, save=True):
        acct = self.get(uid)
        if acct is None:
            return False
        with acct._lock:
            acct.disabled = False
            acct.manual_disabled = False
            acct.disabled_reason = ""
            acct.last_error = ""
            acct.err_count = 0
            acct.cool_until = 0.0
            acct.model_cooldowns.clear()
        if save:
            self.save_state()
        return True

    def disable(self, uid, reason="", manual=False, save=True):
        acct = self.get(uid)
        if acct is None:
            return False
        with acct._lock:
            acct.disabled = True
            acct.disabled_reason = str(reason or "disabled")[:200]
            if manual:
                acct.manual_disabled = True
            if reason:
                acct.last_error = str(reason)[:200]
        with self._lock:
            self._core_uids = [u for u in self._core_uids if u != acct.uid]
        if save:
            self.save_state()
        return True

    def clear_cooldown(self, uid, save=True):
        acct = self.get(uid)
        if acct is None:
            return False
        with acct._lock:
            acct.cool_until = 0.0
            acct.err_count = 0
            acct.model_cooldowns.clear()
        if save:
            self.save_state()
        return True

    def note_success(self, acct):
        with acct._lock:
            acct.err_count = 0
            acct.last_error = ""
            acct.requests += 1

    def note_failure(self, acct, message, cooldown=None, model=None):
        now = time.time()
        with acct._lock:
            acct.last_error = str(message or "")[:200]
            if model:
                key = str(model).strip().lower()
                acct.model_cooldowns[key] = now + float(cooldown or MODEL_ERROR_COOLDOWN)
            else:
                acct.err_count += 1
                delay = float(cooldown) if cooldown is not None else (
                    ERR_COOLDOWN if acct.err_count >= ERR_THRESHOLD else SOFT_COOLDOWN
                )
                acct.cool_until = max(acct.cool_until, now + delay)
                acct.last_cool_until_ts = acct.cool_until
        self.save_state()

    def _prune_sessions_locked(self, ttl_seconds):
        now = time.time()
        cutoff = now - max(60.0, float(ttl_seconds or 1800.0))
        dead = [k for k, (_, ts) in self._sessions.items() if ts < cutoff]
        for k in dead:
            self._sessions.pop(k, None)
        while len(self._sessions) > 4096:
            self._sessions.popitem(last=False)

    def bind_session(self, session_key, uid):
        if not session_key or not uid:
            return
        with self._lock:
            self._sessions[str(session_key)] = (str(uid), time.time())
            self._sessions.move_to_end(str(session_key))
            self._core_dirty = True

    def _eligible(self, acct, model, now, reserve_points, max_concurrent, exclude_uids, allowed_accounts):
        if acct.uid in exclude_uids:
            return False
        if allowed_accounts is not None and acct.uid not in allowed_accounts:
            return False
        if acct.disabled:
            return False
        if acct.is_expired(now):
            return False
        if acct.cool_until > now:
            return False
        if model and acct.is_model_cooling(model, now):
            return False
        if acct.in_flight >= max_concurrent:
            return False
        avail = acct.available_points()
        if avail is not None and avail <= max(0.0, float(reserve_points or 0.0)):
            return False
        return True

    def _sort_key(self, acct):
        # 1) 先选并发负载最低
        # 2) 有今日赠额（daily_balance > 0）的优先，避免当天免费额度浪费
        # 3) 快过期的 14 天 session 优先消耗（expire_at 越小越优先）
        # 4) 剩余总积分越高越优先
        daily = acct.daily_points()
        has_daily = 0 if daily > 0 else 1
        exp = acct.expire_at if acct.expire_at > 0 else 9e18
        avail = acct.available_points()
        neg_avail = -(avail if avail is not None else 1e9)
        return (acct.in_flight, has_daily, exp, neg_avail, acct.uid)

    def acquire(self, cfg, model=None, session_key=None, exclude_uids=None, allowed_accounts=None):
        exclude_uids = set(exclude_uids or ())
        max_concurrent = int(cfg.get("max_concurrent") or 1)
        reserve_points = float(cfg.get("reserve_points") or 0.0)
        wait_limit = float(cfg.get("busy_wait_seconds") or BUSY_WAIT_SECONDS)
        ttl_s = int(cfg.get("core_session_ttl_minutes") or CORE_SESSION_TTL_DEFAULT) * 60
        deadline = time.time() + max(0.0, wait_limit)

        while True:
            now = time.time()
            expired_to_disable = []
            with self._lock:
                self._prune_sessions_locked(ttl_s)
                for a in self.accounts:
                    if not a.disabled and a.is_expired(now):
                        expired_to_disable.append(a.uid)

                # 1. 优先命中亲和账号（保持 Prompt Cache）
                if session_key and session_key in self._sessions:
                    aff_uid, _ = self._sessions[session_key]
                    aff = self.get(aff_uid)
                    if aff is not None and self._eligible(
                        aff, model, now, reserve_points, max_concurrent, exclude_uids, allowed_accounts
                    ):
                        with aff._lock:
                            aff.in_flight += 1
                        self._sessions[session_key] = (aff.uid, now)
                        self._sessions.move_to_end(session_key)
                        return aff

                # 2. 按优先级挑空闲可用号
                candidates = [
                    a for a in self.accounts
                    if self._eligible(
                        a, model, now, reserve_points, max_concurrent, exclude_uids, allowed_accounts
                    )
                ]
                if candidates:
                    candidates.sort(key=self._sort_key)
                    chosen = candidates[0]
                    with chosen._lock:
                        chosen.in_flight += 1
                    if session_key:
                        self._sessions[session_key] = (chosen.uid, now)
                        self._sessions.move_to_end(session_key)
                    return chosen

                # 检查是否全池都在忙（还是根本无健康号）
                any_busy = any(
                    (a.uid not in exclude_uids)
                    and (allowed_accounts is None or a.uid in allowed_accounts)
                    and (not a.disabled)
                    and (not a.is_expired(now))
                    and (a.cool_until <= now)
                    and (not (model and a.is_model_cooling(model, now)))
                    and (a.in_flight >= max_concurrent)
                    for a in self.accounts
                )

            for uid in expired_to_disable:
                self.disable(uid, "Session 已过期（14天到期）", manual=False, save=True)

            if not any_busy:
                if not self.accounts:
                    raise LoomyUnavailable("Loomy 账号池为空，请先导入账号", status=503)
                raise LoomyBusy("Loomy 当前没有可用账号（全部冷却、停用或积分不足）", status=520)

            if time.time() >= deadline:
                raise LoomyBusy("Loomy 账号池繁忙，等待可用并发槽位超时", status=520)
            time.sleep(BUSY_POLL_INTERVAL)

    def release(self, acct):
        if acct is None:
            return
        with acct._lock:
            if acct.in_flight > 0:
                acct.in_flight -= 1

    def core_pool_status(self):
        cfg = load_config(self.accounts_dir)
        now = time.time()
        with self._lock:
            total = len(self.accounts)
            enabled = sum(1 for a in self.accounts if not a.disabled and not a.is_expired(now))
            cooling = sum(1 for a in self.accounts if not a.disabled and a.cool_until > now)
            in_flight = sum(int(a.in_flight) for a in self.accounts)
            return {
                "enabled": bool(cfg.get("enabled")),
                "size": int(cfg.get("core_pool_size") or CORE_POOL_SIZE_DEFAULT),
                "total": total,
                "ready": max(0, enabled - cooling),
                "cooling": cooling,
                "in_flight": in_flight,
                "sessions": len(self._sessions),
            }

    def mark_core_state_dirty(self):
        with self._lock:
            self._core_dirty = True

    def export_core_state(self, force=False):
        with self._lock:
            if not force and not self._core_dirty:
                return None
            self._core_dirty = False
            bindings = {
                k: {"uid": v[0], "ts": v[1]}
                for k, v in list(self._sessions.items())[-512:]
            }
            return {
                "version": 1,
                "saved_at": round(time.time(), 2),
                "core_slots": list(self._core_uids),
                "bindings": bindings,
            }

    def restore_core_state(self, state):
        if not isinstance(state, dict):
            return {"restored_bindings": 0, "restored_slots": 0}
        raw_bindings = state.get("bindings")
        count = 0
        if isinstance(raw_bindings, dict):
            with self._lock:
                for k, v in raw_bindings.items():
                    if isinstance(v, dict) and v.get("uid") and self.get(v["uid"]) is not None:
                        self._sessions[str(k)] = (str(v["uid"]), float(v.get("ts") or time.time()))
                        count += 1
                    elif isinstance(v, (list, tuple)) and len(v) >= 2 and self.get(v[0]) is not None:
                        self._sessions[str(k)] = (str(v[0]), float(v[1]))
                        count += 1
        return {"restored_bindings": count, "restored_slots": 0}


_POOLS_LOCK = threading.Lock()
_POOLS = {}


def pool_for(accounts_dir, trigger_auto=False):
    key = os.path.abspath(accounts_dir)
    with _POOLS_LOCK:
        pool = _POOLS.get(key)
        if pool is None:
            pool = LoomyPool(accounts_dir)
            _POOLS[key] = pool
    return pool


def reset_pools():
    with _POOLS_LOCK:
        _POOLS.clear()


# ---------------------------------------------------------------------------
# 模型发现与缓存
# ---------------------------------------------------------------------------


_MODELS_LOCK = threading.Lock()
_MODELS_CACHE = {"entries": None, "fetched_at": 0.0, "source": "fallback", "error": ""}
_OVERVIEW_LOCK = threading.Lock()
_OVERVIEW_CACHE = {"data": None, "at": 0.0}


def invalidate_models():
    with _MODELS_LOCK:
        _MODELS_CACHE["entries"] = None
        _MODELS_CACHE["fetched_at"] = 0.0


def invalidate_overview():
    with _OVERVIEW_LOCK:
        _OVERVIEW_CACHE["data"] = None
        _OVERVIEW_CACHE["at"] = 0.0


def _parse_multiplier_from_name(name, default=1.0):
    text = str(name or "")
    matches = re.findall(r"[x×]\s*([0-9]+(?:\.[0-9]+)?)", text, flags=re.IGNORECASE)
    if matches:
        try:
            return float(matches[-1])
        except ValueError:
            pass
    return default


def _normalize_model_item(raw):
    if not isinstance(raw, dict):
        return None
    mid = str(raw.get("id") or raw.get("model") or "").strip()
    if not mid:
        return None
    name = str(raw.get("name") or raw.get("display_name") or mid).strip()
    mult = raw.get("multiplier")
    if mult is None:
        mult = _parse_multiplier_from_name(name, default=1.0)
    try:
        mult = float(mult)
    except (TypeError, ValueError):
        mult = 1.0
    ctx = raw.get("context_length") or raw.get("contextWindow") or raw.get("max_context_tokens") or 128000
    try:
        ctx = int(ctx)
    except (TypeError, ValueError):
        ctx = 128000
    return {
        "id": mid,
        "object": "model",
        "created": int(raw.get("created") or 0),
        "owned_by": "loomy",
        "name": name,
        "multiplier": mult,
        "context_length": ctx,
        "modalities": list(raw.get("modalities") or ["text"]),
    }


def fetch_models(acct, cfg):
    url = cfg["base_url"] + EP_MODELS
    headers = _base_headers(acct.session, cfg, accept="application/json")
    data = _json_http(
        "GET", url, headers=headers, timeout=MODELS_TIMEOUT,
        proxy=acct.proxy_url, max_bytes=MODELS_BODY_MAX,
    )
    raw_list = data.get("data")
    if not isinstance(raw_list, list):
        raw_list = data.get("models") if isinstance(data.get("models"), list) else []
    entries = []
    seen = set()
    for item in raw_list:
        norm = _normalize_model_item(item)
        if norm and norm["id"] not in seen:
            seen.add(norm["id"])
            entries.append(norm)
    if not entries:
        raise LoomyError("Loomy /models 返回空模型列表", status=502)
    acct.models = entries
    acct.models_at = time.time()
    return entries


def _fallback_model_entries():
    return [_normalize_model_item(m) for m in FALLBACK_MODELS]


def model_entries(cfg, force=False):
    now = time.time()
    with _MODELS_LOCK:
        cached = _MODELS_CACHE["entries"]
        if not force and cached and (now - _MODELS_CACHE["fetched_at"]) < MODELS_TTL:
            return [dict(m) for m in cached]

    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    candidates = [a for a in pool.accounts if not a.disabled and not a.is_expired(now)]
    last_err = ""
    for acct in candidates[:3]:
        try:
            entries = fetch_models(acct, cfg)
            with _MODELS_LOCK:
                _MODELS_CACHE.update({
                    "entries": entries,
                    "fetched_at": time.time(),
                    "source": "upstream",
                    "error": "",
                })
            return [dict(m) for m in entries]
        except LoomyAuthError as exc:
            if exc.permanent:
                pool.disable(acct.uid, str(exc), manual=False)
            last_err = str(exc)
        except Exception as exc:
            last_err = str(exc)

    fallback = _fallback_model_entries()
    with _MODELS_LOCK:
        if _MODELS_CACHE["entries"]:
            return [dict(m) for m in _MODELS_CACHE["entries"]]
        _MODELS_CACHE.update({
            "entries": fallback,
            "fetched_at": now - MODELS_TTL + CATALOG_MIN_INTERVAL,
            "source": "fallback",
            "error": last_err,
        })
    return [dict(m) for m in fallback]


def models_meta(cfg):
    with _MODELS_LOCK:
        return {
            "source": _MODELS_CACHE["source"],
            "fetched_at": wb_time.iso_seconds(_MODELS_CACHE["fetched_at"]) if _MODELS_CACHE["fetched_at"] else None,
            "count": len(_MODELS_CACHE["entries"] or ()),
            "error": _MODELS_CACHE["error"] or None,
        }


def _seconds_until_beijing_midnight(now=None):
    """返回距离下一个北京时间 00:01 的秒数（用于 402/积分耗尽冷却，次日免费日赠重置后自动解冻）。"""
    now = time.time() if now is None else float(now)
    tz_bj = datetime.timezone(datetime.timedelta(hours=8))
    dt = datetime.datetime.fromtimestamp(now, tz=tz_bj)
    next_midnight = (dt + datetime.timedelta(days=1)).replace(
        hour=0, minute=1, second=0, microsecond=0
    )
    delta = next_midnight.timestamp() - now
    return max(60.0, min(86460.0, delta))


def resolve_upstream_model(requested_model, cfg):
    req = str(requested_model or "").strip()
    if not req:
        return DEFAULT_MODEL
    mapped = MODEL_ALIASES.get(req.lower(), req)
    try:
        entries = model_entries(cfg, force=False)
    except Exception:
        entries = _fallback_model_entries()
    for m in entries:
        if m["id"] == mapped:
            return m["id"]
    low = mapped.lower()
    for m in entries:
        if m["id"].lower() == low:
            return m["id"]
    return mapped


# ---------------------------------------------------------------------------
# 积分余额与流水查询
# ---------------------------------------------------------------------------


def fetch_points(acct, cfg, page_size=1):
    url = "%s%s?record_type=all&page_no=1&page_size=%d" % (
        cfg["base_url"], EP_POINTS_RECORDS, max(1, int(page_size))
    )
    headers = _base_headers(acct.session, cfg, accept="application/json")
    payload = _json_http("GET", url, headers=headers, timeout=POINTS_TIMEOUT, proxy=acct.proxy_url)
    data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
    bal = data.get("balance")
    daily = data.get("dailyBalance")
    avail = data.get("availableBalance")
    if avail is None and (bal is not None or daily is not None):
        try:
            avail = float(bal or 0.0) + float(daily or 0.0)
        except (TypeError, ValueError):
            avail = None
    snap = {
        "balance": float(bal) if bal is not None else None,
        "daily_balance": float(daily) if daily is not None else None,
        "available": float(avail) if avail is not None else None,
        "ledger_total": data.get("total"),
        "fetched_at": time.time(),
    }
    with acct._lock:
        acct.credits_cache = snap
        acct.last_error = ""
    return snap, data


def fetch_points_ledger(cfg, uid, page_size=30):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise LoomyNotFound("找不到 Loomy 账号：%s" % uid)
    snap, data = fetch_points(acct, cfg, page_size=page_size)
    pool.save_state()
    rows = []
    for item in data.get("list") or ():
        if not isinstance(item, dict):
            continue
        rows.append({
            "ledger_id": item.get("ledgerId"),
            "model": item.get("modelName"),
            "direction": item.get("direction"),
            "description": item.get("description"),
            "points": item.get("pointsActual"),
            "source": item.get("consumeSource"),
            "balance_after": item.get("balanceAfter"),
            "created_at": item.get("createdAt"),
            "cycle_date": item.get("dailyCycleDate"),
        })
    return {
        "ok": True,
        "uid": acct.uid,
        "balance": snap.get("balance"),
        "daily_balance": snap.get("daily_balance"),
        "available_balance": snap.get("available"),
        "total": data.get("total"),
        "rows": rows,
    }


# ---------------------------------------------------------------------------
# SSE 流封装（preflight 检测 HTTP 200 隐藏业务码 + usage.points_consumed 记账）
# ---------------------------------------------------------------------------


class LoomyStream:
    """兼容 wb_proxy 流式/非流式消费接口的 Loomy SSE 适配器。"""

    def __init__(self, raw_resp, model, acct, pool, requested_model=None):
        self.raw = raw_resp
        self.model = str(model or DEFAULT_MODEL)
        self.requested_model = str(requested_model or self.model)
        self.acct = acct
        self.pool = pool
        self._pending_lines = deque()
        self._created = int(time.time())
        self._done = False
        self._closed = False
        self._released = False
        self._usage = None
        self._points_applied = False

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    def close(self):
        if not self._closed:
            self._closed = True
            try:
                self.raw.close()
            except Exception:
                pass
        if not self._released:
            self._released = True
            try:
                self.pool.release(self.acct)
            except Exception:
                pass

    def finish_credit_sample(self, usage=None):
        """将 Loomy SSE 返回的 `points_consumed` 映射为统一 `credit` 字段并回写账号缓存余额。"""
        base = dict(usage) if isinstance(usage, dict) else (dict(self._usage) if isinstance(self._usage, dict) else {})
        pts = base.get("points_consumed")
        if pts is None and isinstance(self._usage, dict):
            pts = self._usage.get("points_consumed")
        if pts is not None:
            try:
                val = float(pts)
                if val > 0:
                    base["credit"] = round(val, 4)
                    if not self._points_applied:
                        self._points_applied = True
                        self.acct.apply_points_deduction(val)
            except (TypeError, ValueError):
                pass
        return base

    @staticmethod
    def _is_role_only_frame(data):
        try:
            payload = json.loads(data.decode("utf-8", "replace"))
        except Exception:
            return False
        if not isinstance(payload, dict):
            return False
        if payload.get("error") or payload.get("code") not in (None, "", 0, "0", "000000"):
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

    def _raise_if_business_error(self, data_bytes):
        text = data_bytes.decode("utf-8", "replace").strip()
        if not text or text == "[DONE]":
            return
        try:
            obj = json.loads(text)
        except Exception:
            return
        if isinstance(obj, dict):
            _check_business_envelope(obj, status=200)

    def preflight(self):
        """读取首包：拦截 HTTP 200 隐藏 JSON 业务错误（如 100002 失效），并跳过纯 role 预热帧。"""
        while True:
            line = self.raw.readline()
            if not line:
                return
            stripped = line.strip()
            if not stripped:
                continue
            # 关键：Loomy 失效/封号常以 HTTP 200 返回纯 JSON（无 `data:` 前缀）
            if stripped.startswith(b"{"):
                rest = self.raw.read(ERROR_BODY_MAX) or b""
                full = stripped + rest
                self._raise_if_business_error(full)
                # 如果是合法非流式 completion JSON，转成单条 data 帧供后续消费
                self._pending_lines.append(b"data: " + full.strip() + b"\n")
                self._pending_lines.append(b"data: [DONE]\n")
                return
            if not stripped.startswith(b"data:"):
                continue
            data = stripped[5:].strip()
            if not data:
                continue
            norm = line if line.endswith(b"\n") else line + b"\n"
            self._pending_lines.append(norm)
            if data == b"[DONE]":
                return
            self._raise_if_business_error(data)
            if self._is_role_only_frame(data) and len(self._pending_lines) < 64:
                continue
            return

    def __iter__(self):
        while not self._done:
            if self._pending_lines:
                line = self._pending_lines.popleft()
            else:
                line = self.raw.readline()
            if not line:
                break
            stripped = line.strip()
            if not stripped:
                continue
            if stripped.startswith(b"{"):
                self._raise_if_business_error(stripped)
                continue
            if not stripped.startswith(b"data:"):
                continue
            data = stripped[5:].strip()
            if not data:
                continue
            text = data.decode("utf-8", "replace")
            if text == "[DONE]":
                self._done = True
                break
            self._raise_if_business_error(data)
            try:
                payload = json.loads(text)
            except Exception:
                continue
            if not isinstance(payload, dict):
                continue
            usage = payload.get("usage")
            if isinstance(usage, dict):
                if isinstance(self._usage, dict):
                    self._usage.update(usage)
                else:
                    self._usage = dict(usage)
                if usage.get("points_consumed") is not None and not self._points_applied:
                    try:
                        val = float(usage["points_consumed"])
                        if val > 0:
                            self._points_applied = True
                            self.acct.apply_points_deduction(val)
                            usage = dict(usage)
                            usage["credit"] = round(val, 4)
                            payload["usage"] = usage
                    except (TypeError, ValueError):
                        pass
            # 非流式回包兼容转 chunk
            choices = payload.get("choices")
            if isinstance(choices, list) and choices:
                c0 = choices[0] if isinstance(choices[0], dict) else {}
                if "delta" not in c0 and isinstance(c0.get("message"), dict):
                    msg = c0["message"]
                    delta = {"role": msg.get("role") or "assistant"}
                    if msg.get("content") is not None:
                        delta["content"] = msg["content"]
                    if msg.get("reasoning_content") is not None:
                        delta["reasoning_content"] = msg["reasoning_content"]
                    if msg.get("tool_calls"):
                        delta["tool_calls"] = msg["tool_calls"]
                    payload = {
                        "id": payload.get("id") or ("chatcmpl-loomy-%d" % self._created),
                        "object": "chat.completion.chunk",
                        "created": payload.get("created") or self._created,
                        "model": self.requested_model,
                        "choices": [{"index": 0, "delta": delta, "finish_reason": c0.get("finish_reason") or "stop"}],
                    }
                    if isinstance(self._usage, dict):
                        payload["usage"] = dict(self._usage)
                else:
                    payload["model"] = self.requested_model
            yield ("data: " + json.dumps(payload, ensure_ascii=False) + "\n\n").encode("utf-8", "replace")
        yield b"data: [DONE]\n\n"


# ---------------------------------------------------------------------------
# 核心对话打开与跨号容错重试
# ---------------------------------------------------------------------------


def _set_response_timeout(raw_resp, timeout):
    """拿到首包 SSE 后放宽底层 socket 读超时，避免误杀长流式回复。"""
    if raw_resp is None:
        return
    candidates = []
    fp = getattr(raw_resp, "fp", None)
    if fp is not None:
        raw = getattr(fp, "raw", None)
        if raw is not None:
            candidates.append(getattr(raw, "_sock", None))
        candidates.append(getattr(fp, "_sock", None))
    candidates.append(getattr(raw_resp, "_sock", None))
    candidates.append(getattr(raw_resp, "sock", None))
    for sock in candidates:
        if sock is not None and hasattr(sock, "settimeout"):
            try:
                sock.settimeout(float(timeout))
                return
            except Exception:
                continue


def _is_server_overload_error(exc):
    """判断是否为上游服务端过载/抖动（502/503/408/读超时），此类故障不应冷却整个账号。"""
    if isinstance(exc, LoomyUnavailable):
        return True
    if isinstance(exc, LoomyError) and exc.status in (408, 500, 502, 503, 504):
        return True
    text = str(exc or "").lower()
    return any(k in text for k in (
        "暂时不可用",
        "当前繁忙",
        "响应超时",
        "code 408",
        "timed out",
        "timeout",
        "bad gateway",
        "service unavailable",
        "connection reset",
    ))


def _client_chat(acct, cfg, body, session_key=None, timeout=FIRST_BYTE_TIMEOUT):
    url = cfg["base_url"] + EP_CHAT
    headers = _chat_headers(acct.session, cfg, body, session_key=session_key)
    raw_bytes = json.dumps(body, ensure_ascii=False).encode("utf-8", "replace")
    req = urllib.request.Request(url, data=raw_bytes, headers=headers, method="POST")
    try:
        resp = _open_url(req, timeout=timeout, proxy=acct.proxy_url)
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
        code, desc, err_type = _extract_error_fields(raw)
        raise _classify_error(code, desc, status=exc.code, err_type=err_type)
    except (urllib.error.URLError, socket.timeout, TimeoutError,
            ConnectionError, OSError, http.client.HTTPException,
            wb_upstream_pool.TlsBridgeUnavailable, ValueError, RuntimeError) as exc:
        reason = getattr(exc, "reason", None) or exc
        raise LoomyUnavailable("连不上 Loomy 上游：%s" % reason, status=502)
    return resp


def open_chat(cfg, body, session_key=None, allowed_accounts=None, inflight_keys=None):
    """选号并打开 Loomy 流式响应，带首包超时拆分、总预算止损与服务端过载保护。"""
    if not configured_config(cfg):
        raise LoomyBadRequest("Loomy 出口未启用：请到设置页打开「启用 Loomy 出口」。")

    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    requested_model = str(body.get("model") or DEFAULT_MODEL)
    upstream_model = resolve_upstream_model(requested_model, cfg)
    send_body = dict(body)
    send_body["model"] = upstream_model

    tried = set()
    last_exc = None
    max_attempts = min(MAX_OPEN_ATTEMPTS, max(1, len(pool.accounts)))
    deadline = time.monotonic() + float(OPEN_BUDGET_SECONDS)

    for attempt in range(max_attempts):
        remaining = deadline - time.monotonic()
        if attempt > 0 and remaining < 5.0:
            break
        attempt_timeout = min(float(FIRST_BYTE_TIMEOUT), max(5.0, remaining))
        acct = pool.acquire(
            cfg, model=upstream_model, session_key=session_key,
            exclude_uids=tried, allowed_accounts=allowed_accounts,
        )
        tried.add(acct.uid)
        stream = None
        try:
            raw_resp = _client_chat(
                acct, cfg, send_body, session_key=session_key,
                timeout=attempt_timeout,
            )
            stream = LoomyStream(
                raw_resp, upstream_model, acct, pool,
                requested_model=requested_model,
            )
            stream.preflight()
            _set_response_timeout(raw_resp, CHAT_TIMEOUT)
            pool.note_success(acct)
            return stream, acct, upstream_model
        except LoomyBadRequest:
            # 客户端参数错或内容审核：绝不冷却账号，直接返回 400
            if stream is not None:
                stream.close()
            else:
                pool.release(acct)
            raise
        except LoomyAuthError as exc:
            if stream is not None:
                stream.close()
            else:
                pool.release(acct)
            if exc.permanent:
                pool.disable(acct.uid, str(exc), manual=False)
            else:
                pool.note_failure(acct, str(exc), cooldown=SOFT_COOLDOWN)
            last_exc = exc
        except LoomyModelError as exc:
            if stream is not None:
                stream.close()
            else:
                pool.release(acct)
            pool.note_failure(acct, str(exc), cooldown=MODEL_ERROR_COOLDOWN, model=upstream_model)
            last_exc = exc
        except LoomyError as exc:
            if stream is not None:
                stream.close()
            else:
                pool.release(acct)
            if exc.code == "CREDIT_EXHAUSTED":
                pool.note_failure(acct, str(exc), cooldown=_seconds_until_beijing_midnight())
            elif _is_server_overload_error(exc):
                # 讯飞上游 502/503/408/首包超时属于服务端过载：只做 15s 模型级短退避，
                # 绝不冷却整个账号，防止单模型抖动把全池健康号一锅端。
                pool.note_failure(
                    acct, str(exc),
                    cooldown=SERVER_OVERLOAD_MODEL_COOLDOWN,
                    model=upstream_model,
                )
            else:
                pool.note_failure(acct, str(exc), cooldown=SOFT_COOLDOWN)
            last_exc = exc
        except Exception as exc:
            if stream is not None:
                stream.close()
            else:
                pool.release(acct)
            pool.note_failure(
                acct, str(exc),
                cooldown=SERVER_OVERLOAD_MODEL_COOLDOWN,
                model=upstream_model,
            )
            last_exc = LoomyUnavailable(str(exc), status=502)

    if last_exc is not None:
        raise last_exc
    raise LoomyUnavailable("Loomy 上游暂无可用账号", status=503)


# ---------------------------------------------------------------------------
# 账号自测 / 巡检保活 / 总览与健康状态
# ---------------------------------------------------------------------------


def _pick_test_model(acct, cfg):
    try:
        entries = model_entries(cfg, force=False)
    except Exception:
        entries = _fallback_model_entries()
    chat_ids = [
        m["id"] for m in entries
        if m.get("id") and not _NON_CHAT_MODEL_RE.search(m["id"])
    ]
    low_map = {m.lower(): m for m in chat_ids}
    for pref in _PREFERRED_TEST_MODELS:
        if pref.lower() in low_map:
            return low_map[pref.lower()]
    return chat_ids[0] if chat_ids else DEFAULT_MODEL


def test_account(cfg, uid):
    """对指定 Loomy 账号真实发一条最小 `hi` 对话验证可用性（25s 截止超时）。"""
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise LoomyNotFound("找不到 Loomy 账号：%s" % uid)
    if acct.is_expired():
        pool.disable(acct.uid, "Session 已过期（14天到期）", manual=False)
        return {"ok": False, "uid": acct.uid, "status": 401, "message": "Session 已过期"}

    t0 = time.time()
    test_model = _pick_test_model(acct, cfg)
    body = {
        "model": test_model,
        "messages": [{"role": "user", "content": "hi"}],
        "max_tokens": 16,
        "stream": True,
    }
    raw_resp = None
    stream = None
    try:
        raw_resp = _client_chat(acct, cfg, body, timeout=25.0)
        # 复用 LoomyStream 解析首包与回复片段，但不占 pool 槽位（传 _DummyPool 避免误减 in_flight）
        class _NoopPool:
            def release(self, _a):
                pass
        stream = LoomyStream(raw_resp, test_model, acct, _NoopPool(), requested_model=test_model)
        stream.preflight()
        chunks = []
        for frame in stream:
            if time.time() - t0 > 25.0:
                break
            if frame.startswith(b"data: "):
                raw_j = frame[6:].strip()
                if raw_j == b"[DONE]":
                    break
                try:
                    obj = json.loads(raw_j.decode("utf-8", "replace"))
                    c0 = (obj.get("choices") or [{}])[0]
                    d = c0.get("delta") or {}
                    txt = d.get("content") or d.get("reasoning_content") or ""
                    if txt:
                        chunks.append(str(txt))
                    if len("".join(chunks)) >= 32:
                        break
                except Exception:
                    pass
        try:
            fetch_points(acct, cfg, page_size=1)
        except Exception:
            pass
        pool.clear_cooldown(acct.uid, save=False)
        pool.note_success(acct)
        pool.save_state()
        invalidate_overview()
        elapsed_ms = int((time.time() - t0) * 1000)
        reply = "".join(chunks).strip()[:80]
        return {
            "ok": True,
            "uid": acct.uid,
            "model": test_model,
            "elapsed_ms": elapsed_ms,
            "reply": reply,
            "available_balance": acct.available_points(),
            "message": "对话正常（%s，%dms）" % (test_model, elapsed_ms),
        }
    except LoomyAuthError as exc:
        if exc.permanent:
            pool.disable(acct.uid, str(exc), manual=False)
        invalidate_overview()
        return {"ok": False, "uid": acct.uid, "status": exc.status or 401, "message": str(exc)}
    except LoomyError as exc:
        with acct._lock:
            acct.last_error = str(exc)[:200]
        pool.save_state()
        invalidate_overview()
        return {"ok": False, "uid": acct.uid, "status": exc.status or 502, "message": str(exc)}
    except Exception as exc:
        return {"ok": False, "uid": acct.uid, "status": 502, "message": str(exc)}
    finally:
        if stream is not None:
            stream.close()
        elif raw_resp is not None:
            try:
                raw_resp.close()
            except Exception:
                pass


def _refresh_accounts_parallel(pool, accounts, cfg, max_workers=5):
    refreshed = 0
    errors = []

    def _one(acct):
        if acct.is_expired():
            pool.disable(acct.uid, "Session 已过期（14天到期）", manual=False, save=False)
            return False, "%s: Session 已过期" % acct.uid
        try:
            fetch_points(acct, cfg, page_size=1)
            return True, None
        except LoomyAuthError as exc:
            if exc.permanent:
                pool.disable(acct.uid, str(exc), manual=False, save=False)
            return False, "%s: %s" % (acct.uid, exc)
        except Exception as exc:
            with acct._lock:
                acct.last_error = str(exc)[:200]
            return False, "%s: %s" % (acct.uid, exc)

    if not accounts:
        return 0, []
    with ThreadPoolExecutor(max_workers=min(max_workers, len(accounts))) as ex:
        futs = [ex.submit(_one, a) for a in accounts]
        for fut in as_completed(futs):
            ok, err = fut.result()
            if ok:
                refreshed += 1
            elif err:
                errors.append(err)
    pool.save_state()
    invalidate_overview()
    return refreshed, errors


def keepalive(cfg):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    targets = [a for a in pool.accounts if not a.disabled]
    refreshed, errors = _refresh_accounts_parallel(pool, targets, cfg, max_workers=5)
    return {
        "ok": not errors,
        "checked": len(targets),
        "refreshed": refreshed,
        "errors": errors[:5],
        "message": "巡检完成：刷新 %d/%d 个 Loomy 账号" % (refreshed, len(targets)),
    }


def health(cfg):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    now = time.time()
    total = len(pool.accounts)
    enabled = sum(1 for a in pool.accounts if not a.disabled and not a.is_expired(now))
    cooling = sum(1 for a in pool.accounts if not a.disabled and a.cool_until > now)
    ready = max(0, enabled - cooling)
    is_cfg = configured_config(cfg)
    return {
        "ok": bool(is_cfg and (ready > 0 or total == 0)),
        "configured": is_cfg,
        "total": total,
        "enabled": enabled,
        "ready": ready,
        "cooling": cooling,
        "disabled": total - enabled,
    }


def refresh_models(cfg):
    entries = model_entries(cfg, force=True)
    invalidate_overview()
    return {
        "ok": True,
        "count": len(entries),
        "models": entries,
        "catalog": models_meta(cfg),
    }


def refresh_credits(cfg):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    targets = [a for a in pool.accounts if not a.disabled]
    refreshed, errors = _refresh_accounts_parallel(pool, targets, cfg, max_workers=5)
    return {
        "ok": not errors,
        "refreshed": refreshed,
        "total": len(targets),
        "errors": errors[:5],
        "message": "已刷新 %d/%d 个 Loomy 账号积分" % (refreshed, len(targets)),
    }


def overview(cfg, force=False):
    now = time.time()
    if not force:
        with _OVERVIEW_LOCK:
            if _OVERVIEW_CACHE["data"] is not None and (now - _OVERVIEW_CACHE["at"]) < OVERVIEW_CACHE_TTL:
                return dict(_OVERVIEW_CACHE["data"])
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    max_c = int(cfg.get("max_concurrent") or 1)
    rows = [a.to_row(now=now, max_concurrent=max_c) for a in pool.accounts]
    total_bal = sum(float(r["balance"] or 0.0) for r in rows if r.get("balance") is not None)
    total_daily = sum(float(r["daily_balance"] or 0.0) for r in rows if r.get("daily_balance") is not None)
    total_avail = sum(float(r["available_balance"] or 0.0) for r in rows if r.get("available_balance") is not None)
    total_spent = sum(float(r["hub_points_spent"] or 0.0) for r in rows)
    h = health(cfg)
    data = {
        "ok": True,
        "configured": configured_config(cfg),
        "base_url": cfg["base_url"],
        "summary": {
            **h,
            "total_balance": round(total_bal, 2),
            "total_daily_balance": round(total_daily, 2),
            "total_available_balance": round(total_avail, 2),
            "total_hub_points_spent": round(total_spent, 2),
            "in_flight": sum(int(r["in_flight"]) for r in rows),
        },
        "core_pool": pool.core_pool_status(),
        "models": models_meta(cfg),
        "accounts": rows,
    }
    with _OVERVIEW_LOCK:
        _OVERVIEW_CACHE["data"] = data
        _OVERVIEW_CACHE["at"] = now
    return dict(data)


# ---------------------------------------------------------------------------
# 账号管理操作与导入导出（原生支持 loomy/v1 号包、JSON 数组与纯文本）
# ---------------------------------------------------------------------------


def enable(cfg, uid):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    if not pool.enable(uid):
        raise LoomyNotFound("找不到 Loomy 账号：%s" % uid)
    invalidate_overview()
    return {"ok": True, "uid": uid}


def disable(cfg, uid, reason=""):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    if not pool.disable(uid, reason or "手动停用", manual=True):
        raise LoomyNotFound("找不到 Loomy 账号：%s" % uid)
    invalidate_overview()
    return {"ok": True, "uid": uid}


def remove(cfg, uid):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    if not pool.remove(uid):
        raise LoomyNotFound("找不到 Loomy 账号：%s" % uid)
    invalidate_overview()
    return {"ok": True, "uid": uid}


def clear_cooldown(cfg, uid):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    if not pool.clear_cooldown(uid):
        raise LoomyNotFound("找不到 Loomy 账号：%s" % uid)
    invalidate_overview()
    return {"ok": True, "uid": uid}


def set_note(cfg, uid, note):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise LoomyNotFound("找不到 Loomy 账号：%s" % uid)
    with acct._lock:
        acct.note = str(note or "").strip()[:200]
    pool.save_state()
    invalidate_overview()
    return {"ok": True, "uid": uid, "note": acct.note}


def set_proxy_slot(cfg, uid, slot_id):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise LoomyNotFound("找不到 Loomy 账号：%s" % uid)
    slot = str(slot_id or "").strip()
    if slot:
        slots = wb_settings.proxy_slots(cfg["accounts_dir"])
        if not any(isinstance(s, dict) and str(s.get("id") or "") == slot for s in slots):
            raise LoomyNotFound("找不到代理槽位：%s" % slot)
    acct.proxy_slot = slot
    save_auth(cfg["accounts_dir"], {
        "user_id": acct.uid,
        "user_name": acct.nickname,
        "phone": acct.phone,
        "session": acct.session,
        "expire_at": acct.expire_at,
        "proxySlot": acct.proxy_slot,
        "updated_at": acct.updated_at,
    })
    pool.apply_proxy_slots()
    invalidate_overview()
    return {"ok": True, "uid": uid, "proxy_slot": slot}


def drop_missing_bindings(accounts_dir, slots):
    valid = {str(s.get("id")) for s in (slots or ()) if isinstance(s, dict) and s.get("id")}
    pool = pool_for(accounts_dir, trigger_auto=False)
    dropped = 0
    for acct in list(pool.accounts):
        if acct.proxy_slot and acct.proxy_slot not in valid:
            acct.proxy_slot = ""
            save_auth(accounts_dir, {
                "user_id": acct.uid,
                "user_name": acct.nickname,
                "phone": acct.phone,
                "session": acct.session,
                "expire_at": acct.expire_at,
                "proxySlot": "",
                "updated_at": acct.updated_at,
            })
            dropped += 1
    pool.apply_proxy_slots(slots)
    if dropped:
        invalidate_overview()
    return dropped


def batch_action(cfg, action, uids):
    act = str(action or "").strip().lower()
    allowed = ("enable", "disable", "clear-cooldown", "delete", "refresh-credits")
    if act not in allowed:
        raise LoomyBadRequest("不支持的批量操作：%s" % act)
    if not isinstance(uids, list):
        raise LoomyBadRequest("uids 必须是数组")
    targets = []
    seen = set()
    for raw in uids:
        u = str(raw or "").strip()
        if u and u not in seen:
            seen.add(u)
            targets.append(u)
    if not targets:
        raise LoomyBadRequest("请至少选择一个 Loomy 账号")

    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    if act == "refresh-credits":
        found = [pool.get(u) for u in targets if pool.get(u) is not None]
        missing = [u for u in targets if pool.get(u) is None]
        refreshed, errors = _refresh_accounts_parallel(pool, found, cfg, max_workers=5)
        return {
            "ok": not errors,
            "action": act,
            "affected": refreshed,
            "missing": missing,
            "errors": errors[:5],
            "message": "已刷新 %d 个 Loomy 账号积分" % refreshed,
        }

    op_map = {
        "enable": lambda u: pool.enable(u, save=False),
        "disable": lambda u: pool.disable(u, "批量停用", manual=True, save=False),
        "clear-cooldown": lambda u: pool.clear_cooldown(u, save=False),
        "delete": lambda u: pool.remove(u, save=False),
    }
    fn = op_map[act]
    affected = 0
    missing = []
    for u in targets:
        if fn(u):
            affected += 1
        else:
            missing.append(u)
    if affected > 0:
        pool.save_state()
    invalidate_overview()
    labels = {
        "enable": "启用",
        "disable": "停用",
        "clear-cooldown": "清冷却",
        "delete": "删除",
    }
    return {
        "ok": True,
        "action": act,
        "affected": affected,
        "missing": missing,
        "message": "批量%s完成：%d/%d" % (labels[act], affected, len(targets)),
    }


def _extract_import_entries(raw):
    if isinstance(raw, str):
        text = raw.strip()
        if not text:
            return []
        if text.startswith(("{", "[")):
            try:
                parsed = json.loads(text)
                return _extract_import_entries(parsed)
            except Exception:
                pass
        lines = []
        for line in text.splitlines():
            s = line.strip()
            if not s or s.startswith("#"):
                continue
            lines.append(s)
        return lines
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
    """支持 loomy/v1 号包 JSON、桌面端 auth-session.json、loomy2api JSON 及纯文本行。"""
    if isinstance(item, str):
        s = item.strip()
        if not s or s.startswith("#"):
            return None, "空行或注释行", None, None
        # 支持 `uid:session` / `phone:session` / `session`
        uid = ""
        phone = ""
        session = ""
        for sep in (":", ",", "\t", " "):
            if sep in s:
                parts = [p.strip() for p in s.split(sep) if p.strip()]
                if len(parts) == 2:
                    a, b = parts
                    # 长 24+ 字符且像 token 的那一侧是 session
                    if len(b) >= 20 and len(a) < len(b):
                        uid, session = a, b
                    elif len(a) >= 20 and len(b) < len(a):
                        session, uid = a, b
                    break
        if not session:
            session = s
        if len(session) < 16 or any(ch.isspace() for ch in session):
            return None, "不是合法的 Loomy session（长度需 >= 16 且不含空白）", None, None
        uid = _safe_uid(uid) or ("lm-" + hashlib.sha256(session.encode("utf-8")).hexdigest()[:12])
        auth = {
            "user_id": uid,
            "user_name": uid,
            "phone": phone,
            "session": session,
            "expire_at": 0.0,
            "proxySlot": "",
            "updated_at": int(time.time()),
        }
        return auth, None, None, None

    if not isinstance(item, dict):
        return None, "不是合法的 JSON 对象或 session 文本", None, None

    src = item.get("loomy") if isinstance(item.get("loomy"), dict) else item
    session = str(
        src.get("session") or item.get("session")
        or src.get("token") or item.get("token") or ""
    ).strip()
    if not session:
        return None, "缺少 session 字段", None, None

    raw_uid = (
        src.get("user_id") or src.get("userid") or src.get("uid")
        or item.get("user_id") or item.get("userid") or item.get("uid")
        or src.get("name") or item.get("name")
    )
    uid = _safe_uid(raw_uid) if raw_uid not in (None, "") else ""
    if not uid:
        uid = "lm-" + hashlib.sha256(session.encode("utf-8")).hexdigest()[:12]

    phone = str(
        src.get("phone") or src.get("loginid")
        or item.get("phone") or item.get("loginid") or ""
    ).strip()[:32]
    nickname = str(
        item.get("nickname") or item.get("user_name")
        or src.get("nickname") or src.get("user_name")
        or phone or uid
    ).strip() or uid

    expire_at = _parse_expire_ts(
        src.get("expire_at") or src.get("session_expire_at")
        or item.get("expire_at") or item.get("session_expire_at")
    )
    proxy_slot = str(item.get("proxySlot") or src.get("proxySlot") or "").strip()

    auth = {
        "user_id": uid,
        "user_name": nickname,
        "phone": phone,
        "session": session,
        "expire_at": expire_at,
        "proxySlot": proxy_slot,
        "updated_at": int(time.time()),
    }
    note = item.get("note") if "note" in item else src.get("note")
    note_val = str(note).strip()[:200] if note is not None else None

    initial_credits = None
    bal = src.get("balance") if "balance" in src else item.get("balance")
    daily = src.get("daily_balance") if "daily_balance" in src else item.get("daily_balance")
    if bal is not None or daily is not None:
        try:
            b_f = float(bal) if bal is not None else None
            d_f = float(daily) if daily is not None else None
            avail = round((b_f or 0.0) + (d_f or 0.0), 2)
            initial_credits = {
                "balance": b_f,
                "daily_balance": d_f,
                "available": avail,
                "ledger_total": None,
                "fetched_at": time.time(),
            }
        except (TypeError, ValueError):
            initial_credits = None

    return auth, None, note_val, initial_credits


def import_accounts(cfg, raw_entries, dry_run=False, overwrite=False, refresh=False):
    entries = _extract_import_entries(raw_entries)
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    added = []
    updated = []
    skipped = []
    invalid = []
    changed_accts = []
    seen_uids = set()

    for idx, item in enumerate(entries):
        auth, err, note_val, init_credits = _normalize_import_item(item)
        if err:
            raw_uid = str(item.get("userid") or item.get("uid") or "") if isinstance(item, dict) else ""
            invalid.append({"index": idx, "uid": raw_uid or ("#%d" % (idx + 1)), "reason": err})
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
        row_info = {"uid": uid, "nickname": nick}
        if not dry_run:
            if existing is not None and not auth.get("proxySlot") and existing.proxy_slot:
                auth["proxySlot"] = existing.proxy_slot
            saved = save_auth(cfg["accounts_dir"], auth)
            acct_obj = pool.add(saved, note=note_val, initial_credits=init_credits)
            changed_accts.append(acct_obj)
        if existing is not None:
            updated.append(row_info)
        else:
            added.append(row_info)

    if not dry_run and (added or updated):
        invalidate_overview()
        if refresh and changed_accts:
            threading.Thread(
                target=_refresh_accounts_parallel,
                args=(pool, list(changed_accts), dict(cfg), 5),
                daemon=True,
                name="loomy-import-refresh",
            ).start()
    return {
        "ok": True,
        "dry_run": bool(dry_run),
        "total": len(entries),
        "added": added,
        "updated": updated,
        "skipped": skipped,
        "invalid": invalid,
    }


def export_accounts(cfg, uids=None, include_secrets=True):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    wanted = set(str(u).strip() for u in (uids or ()) if str(u).strip()) if uids else None
    items = []
    for a in pool.accounts:
        if wanted is not None and a.uid not in wanted:
            continue
        c = a.credits_cache or {}
        row = {
            "format": "loomy/v1",
            "product": "loomy",
            "userid": a.uid,
            "nickname": a.nickname,
            "phone": a.phone,
            "expire_at": wb_time.iso_seconds(a.expire_at) if a.expire_at > 0 else None,
            "balance": c.get("balance"),
            "daily_balance": c.get("daily_balance"),
            "proxySlot": a.proxy_slot,
            "note": a.note,
        }
        if include_secrets:
            row["session"] = a.session
        items.append(row)
    return {
        "format": "loomy-accounts/v1",
        "exported_at": wb_time.iso_seconds(time.time()),
        "count": len(items),
        "accounts": items,
    }


def test_connection(cfg):
    if not configured_config(cfg):
        raise LoomyBadRequest("Loomy 出口未启用")
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    now = time.time()
    candidates = [a for a in pool.accounts if not a.disabled and not a.is_expired(now)]
    if not candidates:
        raise LoomyUnavailable("没有可用的 Loomy 账号可供连通性测试", status=503)
    acct = candidates[0]
    models = fetch_models(acct, cfg)
    snap, _ = fetch_points(acct, cfg, page_size=1)
    pool.save_state()
    invalidate_models()
    invalidate_overview()
    return {
        "ok": True,
        "uid": acct.uid,
        "models_count": len(models),
        "available_balance": snap.get("available"),
        "message": "连通正常：发现 %d 个模型，测试号可用积分 %s" % (len(models), snap.get("available")),
    }

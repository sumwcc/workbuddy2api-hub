"""AStudio (科大讯飞星辰 / Astron Studio) 原生出口薄层模块。

职责：
  - 将 AStudio 账号与凭据池纳入 `workbuddy2api-hub` 统一管理（`realm = "astudio"`）；
  - 复用 `wb_proxy` 的三协议入口（Chat / Responses / Anthropic）、消息与工具前置归一化、
    `wb_upstream_pool` HTTP Keep-Alive 连接池、`wb_settings.proxy_slots` 出口代理与
    `wb_redis_state` 节点态持久化；
  - 推理面直连 `https://astronstudio-api-volces-prod.xf-yun.com/model-gateway/v1/responses`
    （使用 `modelBearerToken` JWT 鉴权，缺失或临期自动通过 SSO Cookie 换票）；
  - 防护上游 `model-gateway/v1/responses` 四个实测约束：
    1) `AStudioIDVault` 按 `(uid, model)` 收割并粘性换发上游真 `call_id`（外厂 id 必 400）；
    2) `function_call` 与 `function_call_output` 成对交错排放；
    3) 历史 `function_call` 超过 9 个自动将最旧调用折叠为文本摘要；
    4) `preflight()` 前置拦截 HTTP 200 内嵌 `event: response.failed` 并转为非 200 错误；
  - 支持号商 JSON、桌面端 `astron-session.json` 及批量数组导入，支持 `init-app` 每日自动签到
    （北京时间 UTC+8 幂等）与通用/星火双积分同步。

依赖：Python 3.9+ 标准库与项目内 `wb_settings` / `wb_time` / `wb_upstream_pool`。
"""

from collections import OrderedDict, deque
from contextlib import contextmanager
import base64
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
from concurrent.futures import ThreadPoolExecutor, as_completed

import wb_accounts
import wb_settings
import wb_time
import wb_upstream_pool

# ---------------------------------------------------------------------------
# 常量与默认配置
# ---------------------------------------------------------------------------

STUDIO_BASE = (
    os.environ.get("WB_ASTUDIO_STUDIO_BASE")
    or "https://agent.xfyun.cn/xingchen-studio/"
).rstrip("/") + "/"

RESPONSES_BASE = (
    os.environ.get("WB_ASTUDIO_RESPONSES_BASE")
    or "https://astronstudio-api-volces-prod.xf-yun.com/model-gateway/v1"
).rstrip("/")

DEFAULT_STUDIO_VERSION = (
    str(os.environ.get("WB_ASTUDIO_VERSION") or "").strip()
    or "3.6.4"
)
CLIENT_TYPE_WIN = "21"

CONFIG_FILE = "astudio-config.json"
SUBDIR = "astudio"
STATE_FILE = "state.json"
IDVAULT_FILE = "idvault.json"

CHAT_TIMEOUT = 180.0
FIRST_BYTE_TIMEOUT = 25.0
OPEN_BUDGET_SECONDS = 45.0
API_TIMEOUT = 20.0
BUSY_WAIT_SECONDS = 25.0
BUSY_POLL_INTERVAL = 0.25
OVERVIEW_CACHE_TTL = 3.0

ERR_THRESHOLD = 3
COOLDOWN_AUTH = 600.0
COOLDOWN_ENTITLEMENT = 1800.0
COOLDOWN_RATE = 60.0
COOLDOWN_OVERLOAD = 15.0
COOLDOWN_CREDIT = 600.0
MAX_OPEN_ATTEMPTS = 2
MAX_TOOL_CALLS = 9
ERROR_BODY_MAX = 256 * 1024
DEFAULT_MAX_OUTPUT_TOKENS = 65536
CORE_POOL_SIZE_DEFAULT = 10
CORE_MAX_SESSIONS_DEFAULT = 3
CORE_SESSION_TTL_DEFAULT = 30
EXPIRING_WINDOW_DAYS_DEFAULT = 7.0

DEFAULT_MODEL = "deepseek-v4.1-flash"
CHECKIN_TZ = datetime.timezone(datetime.timedelta(hours=8))

DEFAULTS = {
    "enabled": False,
    "studio_base": STUDIO_BASE,
    "responses_base": RESPONSES_BASE,
    "studio_version": DEFAULT_STUDIO_VERSION,
    "max_concurrent": 5,
    "busy_wait_seconds": BUSY_WAIT_SECONDS,
    "auto_checkin": True,
    "reserve_points": 0.0,
    "core_pool_size": CORE_POOL_SIZE_DEFAULT,
    "core_max_sessions": CORE_MAX_SESSIONS_DEFAULT,
    "core_session_ttl_minutes": CORE_SESSION_TTL_DEFAULT,
}

# 经 Node 4 实测全量可用的标准对外模型清单
BUILTIN_MODELS = (
    {
        "id": "deepseek-v4.1-flash",
        "upstream": "xdeepseek-flash-in",
        "name": "DeepSeek-V4.1-Flash",
        "context_window": 1000000,
        "max_output_tokens": DEFAULT_MAX_OUTPUT_TOKENS,
        "multiplier": "x1.0",
        "asset": "general",
        "supports_reasoning": True,
        "supports_vision": True,
        "aliases": ("deepseek-v4.1-flash", "xdeepseek-flash-in", "deepseek-v4-1-flash"),
    },
    {
        "id": "deepseek-v4-pro",
        "upstream": "xopdeepseekv4pro0813",
        "name": "DeepSeek-V4-Pro",
        "context_window": 1000000,
        "max_output_tokens": DEFAULT_MAX_OUTPUT_TOKENS,
        "multiplier": "x2.0",
        "asset": "general",
        "supports_reasoning": True,
        "supports_vision": False,
        "aliases": ("deepseek-v4-pro", "xopdeepseekv4pro0813", "xopdeepseekv4pro"),
    },
    {
        "id": "deepseek-v4-flash",
        "upstream": "xopdsv4flash0731in",
        "name": "DeepSeek-V4-Flash",
        "context_window": 1000000,
        "max_output_tokens": DEFAULT_MAX_OUTPUT_TOKENS,
        "multiplier": "x1.0",
        "asset": "general",
        "supports_reasoning": True,
        "supports_vision": False,
        "aliases": ("deepseek-v4-flash", "xopdsv4flash0731in"),
    },
    {
        "id": "glm-5.2",
        "upstream": "xopglm52",
        "name": "GLM-5.2",
        "context_window": 1000000,
        "max_output_tokens": DEFAULT_MAX_OUTPUT_TOKENS,
        "multiplier": "x2.0",
        "asset": "general",
        "supports_reasoning": True,
        "supports_vision": False,
        "aliases": ("glm-5.2", "xopglm52", "glm5.2"),
    },
    {
        "id": "spark-x2.6",
        "upstream": "spark-x2.6",
        "name": "Spark-X2.6",
        "context_window": 262144,
        "max_output_tokens": DEFAULT_MAX_OUTPUT_TOKENS,
        "multiplier": "spark",
        "asset": "spark",
        "supports_reasoning": True,
        "supports_vision": False,
        "aliases": ("spark-x2.6", "sparkx2.6"),
    },
    {
        "id": "spark-x2.6-lite",
        "upstream": "spark-x2.6-4b",
        "name": "Spark-X2.6-Lite",
        "context_window": 262144,
        "max_output_tokens": DEFAULT_MAX_OUTPUT_TOKENS,
        "multiplier": "spark",
        "asset": "spark",
        "supports_reasoning": True,
        "supports_vision": False,
        "aliases": ("spark-x2.6-lite", "spark-x2.6-4b"),
    },
    {
        "id": "astudio-auto",
        "upstream": "astronclaw-auto",
        "name": "Auto",
        "context_window": 1000000,
        "max_output_tokens": DEFAULT_MAX_OUTPUT_TOKENS,
        "multiplier": "x1.0",
        "asset": "general",
        "supports_reasoning": True,
        "supports_vision": False,
        "aliases": ("astudio-auto", "astronclaw-auto"),
    },
)

# 兼容别名表（含目录可见但需特定权益的模型 slug）
_EXTRA_ALIASES = {
    "glm-5.1": "xopglm51",
    "kimi-k2.6": "xopkimik26",
    "minimax-m2.5": "xminimaxm25",
    "qwen3.6-35b-a3b": "xopqwen36v35b",
    "spark-x2-agent": "xsparkx2agent",
    "spark-x2.5": "spark-x2.5",
}


# ---------------------------------------------------------------------------
# 异常体系（与 wb_loomy / wb_proxy 对齐）
# ---------------------------------------------------------------------------


class AStudioError(Exception):
    def __init__(self, message, status=502, code=""):
        super().__init__(str(message))
        self.status = int(status or 502)
        self.code = str(code or "")


class AStudioBadRequest(AStudioError):
    def __init__(self, message, code=""):
        super().__init__(message, status=400, code=code)


class AStudioAuthError(AStudioError):
    def __init__(self, message, status=401, code=""):
        super().__init__(message, status=status, code=code)


class AStudioNotFound(AStudioError):
    def __init__(self, message, code=""):
        super().__init__(message, status=404, code=code)


class AStudioConflict(AStudioError):
    def __init__(self, message, code=""):
        super().__init__(message, status=409, code=code)


class AStudioBusy(AStudioError):
    def __init__(self, message, code="BUSY"):
        super().__init__(message, status=503, code=code)


class AStudioUnavailable(AStudioError):
    def __init__(self, message, status=502, code=""):
        super().__init__(message, status=status, code=code)


# ---------------------------------------------------------------------------
# 基础工具函数
# ---------------------------------------------------------------------------


def _checkin_day(now=None):
    dt = (
        datetime.datetime.fromtimestamp(float(now), tz=CHECKIN_TZ)
        if now is not None
        else datetime.datetime.now(CHECKIN_TZ)
    )
    return dt.strftime("%Y-%m-%d")


def _safe_uid(raw):
    text = re.sub(r"[^A-Za-z0-9_.-]+", "_", str(raw or "").strip())
    return text.strip("._-")[:80]


def _atomic_write_json(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".astudio-", suffix=".tmp", dir=os.path.dirname(path))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(data, fh, ensure_ascii=False, indent=2)
        try:
            os.chmod(tmp, 0o600)
        except OSError:
            pass
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            try:
                os.unlink(tmp)
            except OSError:
                pass


def _read_json(path, default=None):
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return default


def _parse_iso_ts(val):
    if val is None or val == "":
        return 0.0
    if isinstance(val, (int, float)):
        num = float(val)
        return num / 1000.0 if num > 1e12 else num
    text = str(val).strip()
    if not text:
        return 0.0
    if text.isdigit():
        num = float(text)
        return num / 1000.0 if num > 1e12 else num
    for fmt in (
        "%Y-%m-%dT%H:%M:%S.%fZ",
        "%Y-%m-%dT%H:%M:%SZ",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d",
    ):
        try:
            dt = datetime.datetime.strptime(text, fmt)
            if fmt.endswith("Z"):
                dt = dt.replace(tzinfo=datetime.timezone.utc)
            else:
                dt = dt.replace(tzinfo=CHECKIN_TZ)
            return dt.timestamp()
        except ValueError:
            continue
    try:
        dt = datetime.datetime.fromisoformat(text.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=CHECKIN_TZ)
        return dt.timestamp()
    except ValueError:
        return 0.0


def _jwt_expiry(token):
    parts = str(token or "").strip().split(".")
    if len(parts) != 3:
        return 0.0
    seg = parts[1]
    seg += "=" * ((4 - len(seg) % 4) % 4)
    try:
        raw = base64.urlsafe_b64decode(seg.encode("ascii"))
        obj = json.loads(raw.decode("utf-8"))
        exp = float(obj.get("exp") or 0)
        return exp if exp > 0 else 0.0
    except Exception:
        return 0.0


def _jwt_needs_refresh(token):
    if not str(token or "").strip():
        return True
    exp = _jwt_expiry(token)
    if exp <= 0:
        return True
    return (exp - time.time()) < 24 * 3600


def _mask_secret(val):
    s = str(val or "").strip()
    if not s:
        return ""
    if len(s) <= 10:
        return s[:2] + "***"
    return s[:6] + "…" + s[-4:]


def _requested_effort(payload):
    if not isinstance(payload, dict):
        return ""
    eff = payload.get("reasoning_effort")
    if isinstance(eff, str) and eff.strip():
        return eff.strip().lower()
    reasoning = payload.get("reasoning")
    if isinstance(reasoning, dict):
        e2 = reasoning.get("effort")
        if isinstance(e2, str) and e2.strip():
            return e2.strip().lower()
    if payload.get("enable_thinking") is True:
        return "high"
    if payload.get("enable_thinking") is False:
        return "none"
    return ""


def _resolve_model_entry(requested_model):
    raw = str(requested_model or "").strip() or DEFAULT_MODEL
    low = raw.lower()
    compact = re.sub(r"[\s_]+", "-", low)
    for item in BUILTIN_MODELS:
        if low == item["id"].lower() or low == item["upstream"].lower() or low == item["name"].lower():
            return item, item["upstream"]
        if compact in item["aliases"]:
            return item, item["upstream"]
    if compact in _EXTRA_ALIASES:
        return None, _EXTRA_ALIASES[compact]
    return None, raw


def _is_spark_model(upstream_model):
    low = str(upstream_model or "").lower()
    return low.startswith("spark-") or low == "spark-x"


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
    if isinstance(exc, AStudioUnavailable):
        return True
    if isinstance(exc, AStudioError) and exc.status in (408, 429, 500, 502, 503, 504):
        return True
    text = str(exc or "").lower()
    return any(k in text for k in (
        "timed out", "timeout", "bad gateway", "service unavailable",
        "connection reset", "overloaded", "rate limit", "too many requests",
        "暂时不可用", "当前繁忙", "响应超时",
    ))


def _is_entitlement_error(status, code, message):
    if status in (403, 404):
        return True
    low_code = str(code or "").lower()
    low_msg = str(message or "").lower()
    return (
        low_code in ("11200", "no_valid_authorization", "model_not_found")
        or "no valid authorization" in low_msg
        or "lacks an active order" in low_msg
        or "is not supported by any configured account" in low_msg
    )


def _is_invalid_prompt_error(status, code, message):
    if status != 400:
        return False
    low = (str(code or "") + " " + str(message or "")).lower()
    return "invalid_prompt" in low or "invalid prompt" in low or "call_id" in low


def _is_credit_exhausted_error(message, code=""):
    low = (str(code or "") + " " + str(message or "")).lower()
    return any(k in low for k in (
        "insufficient_quota", "insufficient quota", "积分不足", "余额不足",
        "credit_exhausted", "quota exceeded",
    ))


# ---------------------------------------------------------------------------
# 配置读写
# ---------------------------------------------------------------------------


def _config_path(accounts_dir):
    return os.path.join(accounts_dir, CONFIG_FILE)


def _clamped_int(val, default, lo, hi):
    if val is None or val == "":
        return default
    try:
        num = int(val)
    except (TypeError, ValueError):
        return default
    return max(lo, min(hi, num))


def load_config(accounts_dir):
    cfg = dict(DEFAULTS)
    cfg["accounts_dir"] = os.path.abspath(accounts_dir)
    raw = _read_json(_config_path(accounts_dir), {})
    if isinstance(raw, dict):
        for k in DEFAULTS:
            if k in raw and raw[k] is not None:
                cfg[k] = raw[k]
    cfg["enabled"] = bool(cfg.get("enabled"))
    cfg["studio_base"] = str(cfg.get("studio_base") or STUDIO_BASE).strip().rstrip("/") + "/"
    cfg["responses_base"] = str(cfg.get("responses_base") or RESPONSES_BASE).strip().rstrip("/")
    cfg["studio_version"] = str(cfg.get("studio_version") or DEFAULT_STUDIO_VERSION).strip() or DEFAULT_STUDIO_VERSION
    cfg["max_concurrent"] = _clamped_int(cfg.get("max_concurrent"), 5, 1, 32)
    cfg["busy_wait_seconds"] = max(1.0, min(120.0, float(cfg.get("busy_wait_seconds") or BUSY_WAIT_SECONDS)))
    cfg["auto_checkin"] = bool(cfg.get("auto_checkin", True))
    cfg["reserve_points"] = max(0.0, float(cfg.get("reserve_points") or 0.0))
    cfg["core_pool_size"] = _clamped_int(cfg.get("core_pool_size"), CORE_POOL_SIZE_DEFAULT, 0, 200)
    cfg["core_max_sessions"] = _clamped_int(cfg.get("core_max_sessions"), CORE_MAX_SESSIONS_DEFAULT, 0, 100)
    cfg["core_session_ttl_minutes"] = _clamped_int(cfg.get("core_session_ttl_minutes"), CORE_SESSION_TTL_DEFAULT, 1, 1440)
    return cfg


def save_config(accounts_dir, patch):
    if not isinstance(patch, dict):
        raise ValueError("astudio config must be a JSON object")
    cur = load_config(accounts_dir)
    out = {k: cur[k] for k in DEFAULTS}
    for k in DEFAULTS:
        if k not in patch or patch[k] is None:
            continue
        val = patch[k]
        if k in ("enabled", "auto_checkin"):
            out[k] = bool(val)
        elif k in ("studio_base", "responses_base", "studio_version"):
            s = str(val).strip()
            if s:
                out[k] = (s.rstrip("/") + "/") if k == "studio_base" else s.rstrip("/")
        elif k in ("max_concurrent", "core_pool_size", "core_max_sessions", "core_session_ttl_minutes"):
            out[k] = int(val)
        elif k in ("busy_wait_seconds", "reserve_points"):
            out[k] = float(val)
    _atomic_write_json(_config_path(accounts_dir), out)
    invalidate_overview()
    return load_config(accounts_dir)


def configured_config(cfg):
    return bool(isinstance(cfg, dict) and cfg.get("enabled"))


def configured(accounts_dir):
    return configured_config(load_config(accounts_dir))


def masked_config(accounts_dir):
    cfg = load_config(accounts_dir)
    pool = pool_for(accounts_dir, trigger_auto=False)
    now = time.time()
    total = len(pool.accounts)
    ready = sum(1 for a in pool.accounts if not a.disabled and a.cool_until <= now)
    return {
        "enabled": cfg["enabled"],
        "studio_base": cfg["studio_base"],
        "responses_base": cfg["responses_base"],
        "studio_version": cfg["studio_version"],
        "max_concurrent": cfg["max_concurrent"],
        "busy_wait_seconds": cfg["busy_wait_seconds"],
        "auto_checkin": cfg["auto_checkin"],
        "reserve_points": cfg["reserve_points"],
        "core_pool_size": cfg["core_pool_size"],
        "core_max_sessions": cfg["core_max_sessions"],
        "core_session_ttl_minutes": cfg["core_session_ttl_minutes"],
        "accounts_total": total,
        "accounts_ready": ready,
    }


# ---------------------------------------------------------------------------
# HTTP 请求工具（复用 wb_upstream_pool 连接池 + 账号代理槽）
# ---------------------------------------------------------------------------


def _studio_headers(acct, cfg):
    ver = cfg.get("studio_version") or DEFAULT_STUDIO_VERSION
    parts = []
    if acct.sso_session_id:
        parts.append("ssoSessionId=" + acct.sso_session_id)
        parts.append("sso_sessionid=" + acct.sso_session_id)
    if acct.account_id:
        parts.append("account_id=" + acct.account_id)
    if acct.token:
        parts.append("token=" + acct.token)
    return {
        "Accept": "application/json",
        "User-Agent": "AStudio/" + ver,
        "clientType": CLIENT_TYPE_WIN,
        "studioVersion": ver,
        "Cookie": "; ".join(parts),
    }


def _responses_headers(acct, cfg):
    ver = cfg.get("studio_version") or DEFAULT_STUDIO_VERSION
    return {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "User-Agent": "AStudio/" + ver,
        "Authorization": "Bearer " + acct.jwt,
        "uid": acct.uid,
    }


def _http_open(method, url, headers, body_bytes=None, timeout=API_TIMEOUT, proxy_url="", pool_key=None):
    """通过 wb_upstream_pool（若启用）或 urllib 发起请求，返回类 HTTPResponse 对象。"""
    if wb_upstream_pool.enabled():
        try:
            return wb_upstream_pool.urlopen(
                method,
                url,
                headers=headers,
                body=body_bytes,
                timeout=timeout,
                proxy=proxy_url or None,
                pool_key=pool_key,
            )
        except urllib.error.HTTPError:
            raise
        except Exception:
            # 连接池不可用或代理格式不兼容时回退标准 urllib
            pass

    req = urllib.request.Request(url, data=body_bytes, headers=headers, method=method)
    if proxy_url:
        opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({"http": proxy_url, "https": proxy_url})
        )
        return opener.open(req, timeout=timeout)
    return urllib.request.urlopen(req, timeout=timeout)


def _studio_json(method, path, acct, cfg, body=None, timeout=API_TIMEOUT):
    url = cfg["studio_base"].rstrip("/") + "/" + path.lstrip("/")
    headers = _studio_headers(acct, cfg)
    raw_bytes = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        raw_bytes = json.dumps(body, ensure_ascii=False).encode("utf-8")
    elif method.upper() == "POST":
        headers["Content-Type"] = "application/json"
        raw_bytes = b"{}"
    try:
        resp = _http_open(
            method, url, headers, body_bytes=raw_bytes, timeout=timeout,
            proxy_url=acct.proxy_url, pool_key=("astudio-ctrl", acct.uid, acct.proxy_url),
        )
        try:
            text = resp.read(ERROR_BODY_MAX).decode("utf-8", "replace")
        finally:
            try:
                resp.close()
            except Exception:
                pass
    except urllib.error.HTTPError as exc:
        err_text = ""
        try:
            err_text = exc.read(ERROR_BODY_MAX).decode("utf-8", "replace")
        except Exception:
            pass
        if exc.code in (401, 403):
            raise AStudioAuthError("AStudio 控制面鉴权失败 (HTTP %d): %s" % (exc.code, err_text[:180]), status=exc.code)
        raise AStudioUnavailable("AStudio 控制面 HTTP %d: %s" % (exc.code, err_text[:180]), status=exc.code)
    except Exception as exc:
        raise AStudioUnavailable("连接 AStudio 控制面失败：%s" % exc, status=502)

    try:
        data = json.loads(text) if text.strip() else {}
    except ValueError:
        raise AStudioUnavailable("AStudio 控制面返回非 JSON：%s" % text[:160], status=502)
    if isinstance(data, dict) and data.get("flag") is False and data.get("code") not in (0, None, "0"):
        code = str(data.get("code") or "")
        desc = str(data.get("desc") or data.get("message") or text[:160])
        if code in ("100002", "401", "403") or "登录" in desc:
            raise AStudioAuthError("AStudio 控制面会话失效 (%s): %s" % (code, desc), status=401, code=code)
        raise AStudioError("AStudio 控制面错误 (%s): %s" % (code, desc), status=502, code=code)
    return data if isinstance(data, dict) else {}


def ensure_fresh_jwt(acct, cfg, force=False):
    """JWT 缺失、剩余不足 24h 或强刷时，通过 SSO Cookie 换取新 modelBearerToken。"""
    if not force and not _jwt_needs_refresh(acct.jwt):
        return acct.jwt
    if not acct.sso_session_id and not acct.token:
        if acct.jwt:
            return acct.jwt
        raise AStudioAuthError("账号缺少 SSO Cookie 且无可用 JWT", status=401)
    res = _studio_json("POST", "auth/bearer-token", acct, cfg, body=None, timeout=API_TIMEOUT)
    data = res.get("data") if isinstance(res.get("data"), dict) else {}
    tok = str(data.get("modelBearerToken") or data.get("token") or "").strip()
    if not tok:
        if acct.jwt and not force:
            return acct.jwt
        raise AStudioAuthError("换取 modelBearerToken 失败：响应为空", status=401)
    acct.update_jwt(tok)
    save_auth(cfg["accounts_dir"], acct.to_auth_doc())
    return tok


# ---------------------------------------------------------------------------
# 工具调用真 call_id 台账（防上游查库 400 invalid_prompt）
# ---------------------------------------------------------------------------


class AStudioIDVault:
    """按 (uid, model) 分区收割并粘性映射上游真 call_id。"""

    POOL_CAP = 256
    TTL_SECONDS = 24 * 3600

    def __init__(self, path):
        self.path = path
        self._lock = threading.Lock()
        self._loaded = False
        self._pools = {}
        self._bindings = {}

    @staticmethod
    def scope(uid, model):
        return "%s|%s" % (str(uid or ""), str(model or ""))

    def _ensure_loaded(self):
        if self._loaded:
            return
        self._loaded = True
        raw = _read_json(self.path, {})
        if isinstance(raw, dict):
            pools = raw.get("pools")
            bindings = raw.get("bindings")
            if isinstance(pools, dict):
                self._pools = {str(k): list(v) for k, v in pools.items() if isinstance(v, list)}
            if isinstance(bindings, dict):
                self._bindings = {str(k): dict(v) for k, v in bindings.items() if isinstance(v, dict)}

    def _save_locked(self):
        now = time.time()
        cutoff = now - self.TTL_SECONDS
        for k in list(self._bindings.keys()):
            if float(self._bindings[k].get("at") or 0) < cutoff:
                self._bindings.pop(k, None)
        try:
            _atomic_write_json(self.path, {
                "version": 1,
                "pools": self._pools,
                "bindings": self._bindings,
            })
        except OSError:
            pass

    def harvest(self, scope, real_id):
        rid = str(real_id or "").strip()
        if not rid:
            return
        with self._lock:
            self._ensure_loaded()
            pool = self._pools.setdefault(scope, [])
            for rec in pool:
                if isinstance(rec, dict) and rec.get("id") == rid:
                    rec["at"] = int(time.time())
                    return
            pool.append({"id": rid, "at": int(time.time())})
            if len(pool) > self.POOL_CAP:
                self._pools[scope] = pool[-self.POOL_CAP:]
            self._save_locked()

    def pool_size(self, scope):
        with self._lock:
            self._ensure_loaded()
            return len(self._pools.get(scope) or ())

    def missing_count(self, scope, client_ids):
        """统计这批客户端 call_id 里还需要多少个池内未占用真 id。"""
        with self._lock:
            self._ensure_loaded()
            pool = [r.get("id") for r in (self._pools.get(scope) or ()) if isinstance(r, dict) and r.get("id")]
            pool_set = set(pool)
            used = set()
            need = 0
            for cid in client_ids:
                if not cid:
                    continue
                if cid in pool_set:
                    used.add(cid)
                    continue
                b = self._bindings.get("%s|%s" % (scope, cid))
                if isinstance(b, dict) and b.get("real") in pool_set:
                    used.add(b["real"])
                    continue
                need += 1
            free = max(0, len(pool_set - used))
            return max(0, need - free)

    def assign(self, scope, client_id):
        cid = str(client_id or "").strip()
        if not cid:
            return cid
        with self._lock:
            self._ensure_loaded()
            pool = [r.get("id") for r in (self._pools.get(scope) or ()) if isinstance(r, dict) and r.get("id")]
            if not pool:
                return cid
            pool_set = set(pool)
            if cid in pool_set:
                return cid
            bkey = "%s|%s" % (scope, cid)
            cur = self._bindings.get(bkey)
            if isinstance(cur, dict) and cur.get("real") in pool_set:
                cur["at"] = int(time.time())
                return cur["real"]
            used = {
                v.get("real")
                for k, v in self._bindings.items()
                if k.startswith(scope + "|") and isinstance(v, dict)
            }
            chosen = ""
            for rid in reversed(pool):
                if rid not in used:
                    chosen = rid
                    break
            if not chosen:
                chosen = pool[-1]
            self._bindings[bkey] = {"real": chosen, "at": int(time.time())}
            self._save_locked()
            return chosen

    def invalidate(self, scope, real_ids):
        dead = {str(x).strip() for x in (real_ids or ()) if str(x).strip()}
        if not dead:
            return
        with self._lock:
            self._ensure_loaded()
            pool = self._pools.get(scope) or []
            self._pools[scope] = [
                r for r in pool if not (isinstance(r, dict) and r.get("id") in dead)
            ]
            prefix = scope + "|"
            for k in list(self._bindings.keys()):
                if not k.startswith(prefix):
                    continue
                v = self._bindings.get(k)
                if isinstance(v, dict) and v.get("real") in dead:
                    self._bindings.pop(k, None)
            self._save_locked()

    def rebind(self, scope, client_ids, new_real_id):
        rid = str(new_real_id or "").strip()
        if not rid:
            return
        with self._lock:
            self._ensure_loaded()
            now = int(time.time())
            for cid in client_ids:
                c = str(cid or "").strip()
                if not c:
                    continue
                self._bindings["%s|%s" % (scope, c)] = {"real": rid, "at": now}
            self._save_locked()


# ---------------------------------------------------------------------------
# Chat -> Responses 薄层转换（复用 wb_proxy 前置归一化 + 4 大上游约束防护）
# ---------------------------------------------------------------------------


def _extract_content_parts(value):
    """把 Chat content 转为 Responses parts（含图片时返回 list）与纯文本。"""
    if value is None:
        return None, ""
    if isinstance(value, str):
        return None, value
    if not isinstance(value, list):
        return None, str(value)
    parts = []
    texts = []
    has_image = False
    for p in value:
        if isinstance(p, str):
            texts.append(p)
            parts.append({"type": "input_text", "text": p})
            continue
        if not isinstance(p, dict):
            continue
        ptype = str(p.get("type") or "").strip().lower()
        if ptype in ("text", "input_text", "output_text"):
            t = str(p.get("text") or "")
            texts.append(t)
            parts.append({"type": "input_text", "text": t})
        elif ptype in ("image_url", "input_image"):
            img = p.get("image_url")
            if isinstance(img, dict):
                url = str(img.get("url") or "").strip()
            else:
                url = str(img or "").strip()
            if url:
                has_image = True
                parts.append({"type": "input_image", "image_url": url})
    plain = "".join(texts)
    return (parts if has_image else None), plain


def _fold_tool_call_line(fn, output_text):
    name = str((fn or {}).get("name") or "tool")
    args = str((fn or {}).get("arguments") or "")
    if len(args) > 200:
        args = args[:200] + "…"
    out = str(output_text or "")
    if len(out) > 300:
        out = out[:300] + "…"
    return "- %s %s → %s" % (name, args, out)


def _convert_tools_to_responses(tools):
    out = []
    for item in (tools or ()):
        if not isinstance(item, dict):
            continue
        ttype = str(item.get("type") or "function").strip()
        if ttype == "function" and isinstance(item.get("function"), dict):
            fn = item["function"]
            name = str(fn.get("name") or "").strip()
            if not name:
                continue
            entry = {"type": "function", "name": name}
            if fn.get("description"):
                entry["description"] = str(fn["description"])
            if isinstance(fn.get("parameters"), dict):
                entry["parameters"] = fn["parameters"]
            out.append(entry)
        elif item.get("name"):
            entry = {"type": ttype or "function", "name": str(item["name"])}
            if item.get("description"):
                entry["description"] = str(item["description"])
            if isinstance(item.get("parameters"), dict):
                entry["parameters"] = item["parameters"]
            out.append(entry)
    return out


def build_chat_body(payload, session_key=None):
    """复用 wb_proxy 前置消息/工具归一化，收敛出干净的内部 Chat 载荷。"""
    if not isinstance(payload, dict):
        raise AStudioBadRequest("request body must be a JSON object")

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
        "max_completion_tokens", "reasoning_effort", "reasoning",
        "tools", "tool_choice", "stop", "parallel_tool_calls",
        "enable_thinking",
    }
    body = {str(k): v for k, v in payload.items() if str(k) in allowed}
    body["model"] = str(payload.get("model") or DEFAULT_MODEL).strip() or DEFAULT_MODEL

    messages = payload.get("messages")
    if not isinstance(messages, list) or not messages:
        raise AStudioBadRequest("messages must be a non-empty list")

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
    body["messages"] = msgs
    if not body["messages"]:
        raise AStudioBadRequest("messages must be a non-empty list")

    if "tools" in body and callable(normalize_tools):
        normalize_tools(body)
        if not body.get("tools"):
            body.pop("tools", None)
            body.pop("tool_choice", None)

    body["stream"] = True
    return body


def extract_history_tool_call_ids(chat_body, max_tool_calls=0):
    """提取历史 tool_call id；默认保留全部以维持前缀缓存字节不变。"""
    order = []
    for m in (chat_body.get("messages") or ()):
        if not isinstance(m, dict) or m.get("role") != "assistant":
            continue
        for tc in (m.get("tool_calls") or ()):
            if isinstance(tc, dict):
                cid = str(tc.get("id") or "").strip()
                if cid:
                    order.append(cid)
    if max_tool_calls and max_tool_calls > 0 and len(order) > max_tool_calls:
        # 固定分批边界（Epoch Folding）：每满 max_tool_calls 才整体推进一次边界，
        # 避免滑动窗口每轮改写前序文本导致前缀缓存逐轮击穿。
        n_folded = ((len(order) - 1) // max_tool_calls) * max_tool_calls
        return order[n_folded:]
    return order


def chat_to_responses_body(chat_body, upstream_model, rewrite_call_id=None, max_tool_calls=0):
    """将归一化后的 Chat 请求体转换为 AStudio `/model-gateway/v1/responses` 请求体。

    默认 max_tool_calls=0 不主动折叠历史工具调用：实测上游可稳定承载 40+ 个
    function_call，完整原样交错透传可保证前缀字节 100% 稳定、维持 90%~99% 缓存命中。
    仅在显式兜底传入 max_tool_calls > 0 时启用原地固定分批折叠（Epoch Folding）。
    """
    rw = rewrite_call_id if callable(rewrite_call_id) else (lambda x: x)
    msgs = chat_body.get("messages") or []

    # 1. 索引所有 tool 结果与图片（用于与 assistant.tool_calls 就地配对交错）
    tool_outputs = {}
    tool_images = {}
    for m in msgs:
        if not isinstance(m, dict) or m.get("role") != "tool":
            continue
        tid = str(m.get("tool_call_id") or "").strip()
        if not tid or tid in tool_outputs:
            continue
        parts, text = _extract_content_parts(m.get("content"))
        tool_outputs[tid] = text
        if parts:
            tool_images[tid] = parts

    # 2. 默认保留全部历史工具调用；仅在显式兜底时按固定分批边界折叠最旧批次
    kept_ids = set(extract_history_tool_call_ids(chat_body, max_tool_calls=max_tool_calls))
    emitted_outputs = set()
    instructions = []
    input_items = []

    for m in msgs:
        if not isinstance(m, dict):
            continue
        role = str(m.get("role") or "user").strip().lower()
        parts, text = _extract_content_parts(m.get("content"))

        if role in ("system", "developer"):
            if text.strip():
                instructions.append(text.strip())
            continue
        if role == "tool":
            # 已在 assistant 侧就地配对交错；孤儿 tool 结果丢弃防 400
            continue
        if role == "assistant":
            if parts or text:
                input_items.append({"role": "assistant", "content": parts if parts else text})
            folded_in_msg = []
            for tc in (m.get("tool_calls") or ()):
                if not isinstance(tc, dict):
                    continue
                fn = tc.get("function") if isinstance(tc.get("function"), dict) else {}
                cid = str(tc.get("id") or "").strip()
                if not cid or not fn.get("name"):
                    continue
                if cid not in kept_ids:
                    folded_in_msg.append(_fold_tool_call_line(fn, tool_outputs.get(cid, "")))
                    emitted_outputs.add(cid)
                    continue
                if folded_in_msg:
                    input_items.append({
                        "role": "user",
                        "content": "（已折叠的工具调用记录）\n" + "\n".join(folded_in_msg),
                    })
                    folded_in_msg = []
                mapped_id = rw(cid)
                input_items.append({
                    "type": "function_call",
                    "call_id": mapped_id,
                    "name": str(fn.get("name")),
                    "arguments": str(fn.get("arguments") or "{}"),
                })
                if cid in tool_outputs and cid not in emitted_outputs:
                    emitted_outputs.add(cid)
                    input_items.append({
                        "type": "function_call_output",
                        "call_id": mapped_id,
                        "output": tool_outputs[cid],
                    })
                    if cid in tool_images:
                        input_items.append({"role": "user", "content": tool_images[cid]})
            if folded_in_msg:
                input_items.append({
                    "role": "user",
                    "content": "（已折叠的工具调用记录）\n" + "\n".join(folded_in_msg),
                })
            continue

        # user / 其他角色
        if parts:
            input_items.append({"role": "user", "content": parts})
        elif text:
            input_items.append({"role": "user", "content": text})

    if not input_items:
        input_items.append({"role": "user", "content": " "})

    out = {
        "model": str(upstream_model),
        "input": input_items,
        "stream": True,
    }
    if instructions:
        out["instructions"] = "\n\n".join(instructions)

    tools = _convert_tools_to_responses(chat_body.get("tools"))
    if tools:
        out["tools"] = tools
        tc_choice = chat_body.get("tool_choice")
        if isinstance(tc_choice, str) and tc_choice in ("auto", "none"):
            out["tool_choice"] = tc_choice

    effort = _requested_effort(chat_body)
    if effort in ("none", "low", "medium", "high", "max", "minimal"):
        out["reasoning"] = {"effort": effort}

    max_tok = chat_body.get("max_completion_tokens") or chat_body.get("max_tokens")
    if isinstance(max_tok, int) and max_tok > 0:
        out["max_output_tokens"] = max_tok
    if isinstance(chat_body.get("temperature"), (int, float)):
        out["temperature"] = chat_body["temperature"]
    if isinstance(chat_body.get("top_p"), (int, float)):
        out["top_p"] = chat_body["top_p"]
    return out


# ---------------------------------------------------------------------------
# 账号对象与账号池
# ---------------------------------------------------------------------------


class AStudioAccount:
    def __init__(self, auth_doc, state=None):
        self._lock = threading.Lock()
        self.uid = str(auth_doc.get("uid") or auth_doc.get("accountId") or "").strip()
        self.account_id = str(auth_doc.get("accountId") or self.uid).strip()
        self.phone = str(auth_doc.get("phone") or auth_doc.get("mobile") or "").strip()
        self.nickname = str(auth_doc.get("nickname") or self.phone or self.uid).strip() or self.uid
        self.token = str(auth_doc.get("token") or auth_doc.get("ssoSessionId") or "").strip()
        self.sso_session_id = str(auth_doc.get("ssoSessionId") or self.token).strip()
        self.jwt = str(auth_doc.get("modelBearerToken") or auth_doc.get("jwt") or "").strip()
        self.proxy_slot = str(auth_doc.get("proxySlot") or "").strip()
        self.logged_in_at = str(auth_doc.get("loggedInAt") or "").strip()
        self.updated_at = int(auth_doc.get("updated_at") or time.time())

        st = state if isinstance(state, dict) else {}
        self.disabled = bool(st.get("disabled"))
        self.disabled_reason = str(st.get("disabled_reason") or "")
        self.note = str(st.get("note") or auth_doc.get("note") or "")
        self.cool_until = float(st.get("cool_until") or 0.0)
        self.model_cooldowns = {
            str(k): float(v)
            for k, v in (st.get("model_cooldowns") or {}).items()
            if isinstance(v, (int, float))
        }
        self.consec_errors = int(st.get("consec_errors") or 0)
        self.last_error = str(st.get("last_error") or "")
        self.last_used_at = float(st.get("last_used_at") or 0.0)
        self.last_checkin_day = str(st.get("last_checkin_day") or "")
        self.last_checkin_at = float(st.get("last_checkin_at") or 0.0)
        self.credits_cache = dict(st.get("credits_cache") or {})
        self.in_flight = 0
        self.proxy_url = ""

    @property
    def jwt_exp(self):
        return _jwt_expiry(self.jwt)

    def update_jwt(self, new_jwt):
        with self._lock:
            self.jwt = str(new_jwt or "").strip()
            self.updated_at = int(time.time())

    def to_auth_doc(self):
        return {
            "uid": self.uid,
            "accountId": self.account_id,
            "phone": self.phone,
            "nickname": self.nickname,
            "token": self.token,
            "ssoSessionId": self.sso_session_id,
            "modelBearerToken": self.jwt,
            "proxySlot": self.proxy_slot,
            "loggedInAt": self.logged_in_at,
            "updated_at": self.updated_at,
        }

    def to_state_doc(self):
        now = time.time()
        return {
            "disabled": self.disabled,
            "disabled_reason": self.disabled_reason,
            "note": self.note,
            "cool_until": self.cool_until if self.cool_until > now else 0.0,
            "model_cooldowns": {k: v for k, v in self.model_cooldowns.items() if v > now},
            "consec_errors": self.consec_errors,
            "last_error": self.last_error,
            "last_used_at": self.last_used_at,
            "last_checkin_day": self.last_checkin_day,
            "last_checkin_at": self.last_checkin_at,
            "credits_cache": self.credits_cache,
        }

    def available_points(self, spark=False):
        c = self.credits_cache or {}
        val = c.get("spark_balance") if spark else c.get("general_balance")
        if val is None:
            return None
        try:
            return float(val)
        except (TypeError, ValueError):
            return None

    def known_remain(self, spark=False):
        pts = self.available_points(spark=spark)
        if pts is None and not spark:
            pts = self.available_points(spark=True)
        return pts

    def healthy(self, now=None):
        t = time.time() if now is None else float(now)
        if self.disabled:
            return False
        if not self.jwt and not (self.sso_session_id or self.token):
            return False
        return self.cool_until <= t

    def next_expire_ts(self):
        c = self.credits_cache or {}
        return _parse_iso_ts(c.get("expire_time"))

    def is_model_cooling(self, model, now=None):
        t = time.time() if now is None else now
        if self.cool_until > t:
            return True
        if model and self.model_cooldowns.get(str(model), 0.0) > t:
            return True
        return False

    def apply_points_deduction(self, delta, spark=False):
        try:
            d = float(delta)
        except (TypeError, ValueError):
            return
        if d <= 0:
            return
        with self._lock:
            key = "spark_balance" if spark else "general_balance"
            cur = self.credits_cache.get(key)
            if isinstance(cur, (int, float)):
                self.credits_cache[key] = max(0.0, round(float(cur) - d, 2))

    def to_public_dict(self, cfg=None, active_sessions=0, max_sessions=0,
                       in_core=False, core_draining=False):
        now = time.time()
        c = self.credits_cache or {}
        max_conc = int((cfg or {}).get("max_concurrent") or 5)
        exp_ts = self.next_expire_ts()
        days_left = round((exp_ts - now) / 86400.0, 1) if exp_ts > 0 else None
        cooling_left = max(0, int(self.cool_until - now))
        active_model_cools = {
            k: max(0, int(v - now))
            for k, v in self.model_cooldowns.items()
            if v > now
        }
        status = "disabled" if self.disabled else ("cooling" if cooling_left > 0 else "ready")
        return {
            "uid": self.uid,
            "account_id": self.account_id,
            "nickname": self.nickname,
            "phone": self.phone,
            "note": self.note,
            "status": status,
            "disabled": self.disabled,
            "disabled_reason": self.disabled_reason,
            "cool_until": self.cool_until if cooling_left > 0 else 0,
            "cooling_seconds": cooling_left,
            "model_cooldowns": active_model_cools,
            "last_error": self.last_error,
            "in_flight": self.in_flight,
            "active_concurrent": self.in_flight,
            "max_concurrent": max_conc,
            "active_sessions": int(active_sessions or 0),
            "max_sessions": int(max_sessions or 0),
            "in_core": bool(in_core),
            "core_draining": bool(core_draining),
            "exclusive": False,
            "proxy_slot": self.proxy_slot,
            "general_balance": c.get("general_balance"),
            "general_total": c.get("general_total"),
            "spark_balance": c.get("spark_balance"),
            "spark_total": c.get("spark_total"),
            "expire_time": c.get("expire_time"),
            "days_left": days_left,
            "jwt_exp": wb_time.iso_seconds(self.jwt_exp) if self.jwt_exp > 0 else None,
            "has_cookie": bool(self.sso_session_id or self.token),
            "checked_in_today": self.last_checkin_day == _checkin_day(now),
            "last_checkin_day": self.last_checkin_day or None,
            "last_used_at": wb_time.iso_seconds(self.last_used_at) if self.last_used_at > 0 else None,
            "fetched_at": wb_time.iso_seconds(c["fetched_at"]) if c.get("fetched_at") else None,
        }


def _store_dir(accounts_dir):
    return os.path.join(os.path.abspath(accounts_dir), SUBDIR)


def _auth_path(accounts_dir, uid):
    return os.path.join(_store_dir(accounts_dir), _safe_uid(uid) + ".json")


def save_auth(accounts_dir, auth_doc):
    uid = _safe_uid(auth_doc.get("uid") or auth_doc.get("accountId"))
    if not uid:
        raise AStudioBadRequest("missing uid / accountId")
    doc = dict(auth_doc)
    doc["uid"] = uid
    doc["accountId"] = str(doc.get("accountId") or uid)
    _atomic_write_json(_auth_path(accounts_dir, uid), doc)
    return doc


class AStudioPool:
    def __init__(self, accounts_dir):
        self.accounts_dir = os.path.abspath(accounts_dir)
        self.store_dir = _store_dir(self.accounts_dir)
        self._lock = threading.Lock()
        self.accounts = []
        self._by_uid = {}
        cfg = load_config(self.accounts_dir)
        self._core_size = int(cfg.get("core_pool_size", CORE_POOL_SIZE_DEFAULT))
        self._core_max_sessions = int(cfg.get("core_max_sessions", CORE_MAX_SESSIONS_DEFAULT))
        self._core_ttl_seconds = max(60, int(cfg.get("core_session_ttl_minutes", CORE_SESSION_TTL_DEFAULT)) * 60)
        self._reserve_points = float(cfg.get("reserve_points", 0.0) or 0.0)
        self.affinity = wb_accounts.SessionAffinity(
            ttl=7200 if self._core_size <= 0 else self._core_ttl_seconds
        )
        self._core_slots = {}
        self._core_draining = {}
        self._core_cursor = 0
        self._core_promotions = 0
        self._core_evictions = 0
        self._core_drops = deque(maxlen=50)
        self._core_dirty = False
        self._core_budget = threading.local()
        self.vault = AStudioIDVault(os.path.join(self.store_dir, IDVAULT_FILE))
        self.reload()

    def _state_path(self):
        return os.path.join(self.store_dir, STATE_FILE)

    def _resolve_proxy_urls_locked(self):
        try:
            raw_slots = wb_settings.proxy_slots(self.accounts_dir) or []
        except Exception:
            raw_slots = []
        slot_map = {}
        if isinstance(raw_slots, dict):
            slot_map = raw_slots
        elif isinstance(raw_slots, list):
            for entry in raw_slots:
                if isinstance(entry, dict) and entry.get("id"):
                    slot_map[str(entry["id"])] = entry
        for acct in self.accounts:
            slot = slot_map.get(acct.proxy_slot) if acct.proxy_slot else None
            acct.proxy_url = str(slot.get("url") or "").strip() if isinstance(slot, dict) else ""

    def reload(self):
        os.makedirs(self.store_dir, exist_ok=True)
        state_map = _read_json(self._state_path(), {})
        if not isinstance(state_map, dict):
            state_map = {}
        loaded = []
        by_uid = {}
        for name in sorted(os.listdir(self.store_dir)):
            if not name.endswith(".json") or name in (STATE_FILE, IDVAULT_FILE) or name.startswith("."):
                continue
            doc = _read_json(os.path.join(self.store_dir, name))
            if not isinstance(doc, dict):
                continue
            uid = _safe_uid(doc.get("uid") or doc.get("accountId") or os.path.splitext(name)[0])
            if not uid or uid in by_uid:
                continue
            doc["uid"] = uid
            acct = AStudioAccount(doc, state=state_map.get(uid))
            loaded.append(acct)
            by_uid[uid] = acct
        with self._lock:
            self.accounts = loaded
            self._by_uid = by_uid
            self._resolve_proxy_urls_locked()

    def save_state(self):
        with self._lock:
            data = {a.uid: a.to_state_doc() for a in self.accounts}
        try:
            _atomic_write_json(self._state_path(), data)
        except OSError:
            pass

    def get(self, uid):
        with self._lock:
            return self._by_uid.get(str(uid or "").strip())

    def add(self, auth_doc, note=None, initial_credits=None):
        uid = _safe_uid(auth_doc.get("uid") or auth_doc.get("accountId"))
        with self._lock:
            existing = self._by_uid.get(uid)
            if existing is not None:
                existing.token = str(auth_doc.get("token") or existing.token).strip()
                existing.sso_session_id = str(auth_doc.get("ssoSessionId") or existing.sso_session_id).strip()
                if auth_doc.get("modelBearerToken"):
                    existing.jwt = str(auth_doc["modelBearerToken"]).strip()
                if auth_doc.get("phone"):
                    existing.phone = str(auth_doc["phone"]).strip()
                if auth_doc.get("nickname"):
                    existing.nickname = str(auth_doc["nickname"]).strip()
                if auth_doc.get("proxySlot"):
                    existing.proxy_slot = str(auth_doc["proxySlot"]).strip()
                if note is not None:
                    existing.note = str(note)
                if isinstance(initial_credits, dict):
                    existing.credits_cache.update(initial_credits)
                existing.disabled = False
                existing.disabled_reason = ""
                existing.cool_until = 0.0
                existing.consec_errors = 0
                existing.last_error = ""
                acct = existing
            else:
                acct = AStudioAccount(auth_doc)
                if note is not None:
                    acct.note = str(note)
                if isinstance(initial_credits, dict):
                    acct.credits_cache.update(initial_credits)
                self.accounts.append(acct)
                self._by_uid[uid] = acct
            self._resolve_proxy_urls_locked()
        self.save_state()
        return acct

    def remove(self, uid):
        uid = str(uid or "").strip()
        with self._lock:
            acct = self._by_uid.pop(uid, None)
            if acct is None:
                raise AStudioNotFound("找不到 AStudio 账号：%s" % uid)
            self.accounts = [a for a in self.accounts if a.uid != uid]
            self._prune_core_uid_locked(uid, reason="removed")
        self.affinity.drop_uid(uid)
        path = _auth_path(self.accounts_dir, uid)
        if os.path.exists(path):
            try:
                os.unlink(path)
            except OSError:
                pass
        self.save_state()
        return {"ok": True, "uid": uid}

    # ---- 核心工作集号池与单号会话上限（复用 wb_accounts 公共原语） ----

    def apply_core_pool(self, size=None, max_sessions=None,
                        ttl_minutes=None, reserve_points=None, config=None):
        cfg = config if isinstance(config, dict) else load_config(self.accounts_dir)
        if size is None:
            size = cfg.get("core_pool_size", CORE_POOL_SIZE_DEFAULT)
        if max_sessions is None:
            max_sessions = cfg.get("core_max_sessions", CORE_MAX_SESSIONS_DEFAULT)
        if ttl_minutes is None:
            ttl_minutes = cfg.get("core_session_ttl_minutes", CORE_SESSION_TTL_DEFAULT)
        if reserve_points is None:
            reserve_points = cfg.get("reserve_points", 0.0)
        size = max(0, int(size if size is not None else CORE_POOL_SIZE_DEFAULT))
        max_sessions = max(0, int(max_sessions if max_sessions is not None else CORE_MAX_SESSIONS_DEFAULT))
        ttl_seconds = max(60, int(ttl_minutes or CORE_SESSION_TTL_DEFAULT) * 60)
        reserve = max(0.0, float(reserve_points or 0.0))
        expected_ttl = 7200 if size <= 0 else ttl_seconds
        with self._lock:
            changed = (
                self._core_size != size
                or self._core_max_sessions != max_sessions
                or self._core_ttl_seconds != ttl_seconds
                or self._reserve_points != reserve
            )
            self._core_size = size
            self._core_max_sessions = max_sessions
            self._core_ttl_seconds = ttl_seconds
            self._reserve_points = reserve
            if getattr(self.affinity, "ttl", None) != expected_ttl:
                self.affinity.set_ttl(expected_ttl)
            if size <= 0:
                self._core_slots.clear()
                self._core_draining.clear()
            elif changed:
                self._core_dirty = True

    @contextmanager
    def promotion_budget(self, limit=2):
        prev = getattr(self._core_budget, "remaining", None)
        self._core_budget.remaining = [max(0, int(limit))]
        try:
            yield
        finally:
            self._core_budget.remaining = prev

    def _append_core_event_locked(self, kind, detail):
        self._core_drops.append({
            "at": wb_time.iso_seconds(time.time()),
            "kind": str(kind),
            "detail": str(detail)[:80],
        })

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
        if changed:
            self._core_dirty = True

    def _reserve_blocked(self, acct, spark=False, reserve=None):
        res = self._reserve_points if reserve is None else float(reserve or 0.0)
        if res <= 0.0:
            return False
        pts = acct.available_points(spark=spark)
        return pts is not None and pts <= res

    def _core_account_spec(self, acct, now=None, spark=False):
        now = time.time() if now is None else float(now)
        rem = acct.known_remain(spark=spark)
        exp_ts = acct.next_expire_ts()
        soon_threshold = now + EXPIRING_WINDOW_DAYS_DEFAULT * 86400.0
        not_expired = (exp_ts <= 0 or exp_ts >= now)
        ending_soon = exp_ts > 0 and now <= exp_ts <= soon_threshold
        exp_days = (max(0.0, (exp_ts - now) / 86400.0)
                    if (exp_ts > 0 and exp_ts >= now) else None)
        return wb_accounts.build_core_priority_spec(
            acct.uid,
            remain=rem,
            reserve=self._reserve_points,
            in_expiring=bool(not_expired and ending_soon),
            expiring_days=exp_days,
            expiring_remain=(rem if (not_expired and ending_soon and rem is not None and rem > 0) else None),
            is_pro=False,
            weight=1,
        )

    def _credit_sort_key(self, acct, now=None, spark=False):
        spec = self._core_account_spec(acct, now=now, spark=spark)
        sk = spec["sort_key"]
        return (sk[0], sk[1], sk[2], sk[3], acct.in_flight, acct.last_used_at or 0.0, acct.uid)

    def _sync_core_slots_locked(self, slot_key, global_eligible, now, spark=False):
        by_uid = {a.uid: a for a in global_eligible if a.uid}
        size = int(self._core_size or 0)
        if size <= 0:
            return [], set()
        prev_uids = list(self._core_slots.get(slot_key, ()))
        had_prev = bool(prev_uids)
        prev_set = set(prev_uids)

        specs = {uid: self._core_account_spec(acct, now=now, spark=spark) for uid, acct in by_uid.items()}
        standby_specs = sorted(
            (specs[uid] for uid in by_uid if uid not in prev_set),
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
            idle_fn=lambda u: counts.get(u, 0) == 0 and by_uid[u].in_flight == 0,
            has_lease_fn=lambda u: counts.get(u, 0) > 0 or by_uid[u].in_flight > 0,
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
        if kept != prev_uids:
            self._core_dirty = True

        for kind, detail in events:
            if kind == "drop_unhealthy":
                self._append_core_event_locked("drop_unhealthy", detail)
            else:
                if kind == "rotate_idle" or (kind == "promote_fill" and had_prev):
                    self._core_promotions += 1
                    self._core_dirty = True
                self._append_core_event_locked(kind, detail)
        return kept, set(draining)

    def _plan_and_commit_core(self, candidate_accts, session_key, max_sessions,
                              inflight_keys, now, allow_evict, try_acquire,
                              release_on_mismatch):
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

    def _has_busy_candidate(self, accounts, model, exclude, allowed_accounts,
                            max_conc, reserve, spark, now):
        return any(
            a.uid not in exclude
            and (allowed_accounts is None or a.uid in allowed_accounts)
            and a.healthy(now)
            and not a.is_model_cooling(model, now)
            and not self._reserve_blocked(a, spark=spark, reserve=reserve)
            and a.in_flight >= max_conc
            for a in accounts
        )

    def _pick_core_locked(self, accounts, model, max_conc, reserve, spark,
                          session_key, exclude, allowed_accounts,
                          inflight_keys, now):
        def _try_acquire(acct):
            if acct.in_flight < max_conc:
                acct.in_flight += 1
                return True
            return False

        def _release_unused(acct):
            if acct.in_flight > 0:
                acct.in_flight -= 1

        global_base = [
            a for a in accounts
            if a.healthy(now) and not self._reserve_blocked(a, spark=spark, reserve=reserve)
        ]
        if not global_base:
            return None, False

        slot_key = ("astudio", "", "")
        core_uids, draining_set = self._sync_core_slots_locked(
            slot_key, global_base, now, spark=spark)

        eligible = [
            a for a in global_base
            if a.uid not in exclude
            and not a.is_model_cooling(model, now)
            and (allowed_accounts is None or a.uid in allowed_accounts)
        ]
        if not eligible:
            return None, False
        eligible_by_uid = {a.uid: a for a in eligible}
        max_sessions = int(self._core_max_sessions or 0)
        sort_fn = lambda a: self._credit_sort_key(a, now=now, spark=spark)

        # 0. 老会话续约检查（无副作用 peek，避免临时键延长 draining TTL）
        if session_key:
            existing_uid = self.affinity.peek(session_key)
            if existing_uid and existing_uid in eligible_by_uid:
                if existing_uid not in draining_set or not wb_accounts.is_ephemeral_affinity_key(session_key):
                    self.affinity.get(session_key)
                    acct = eligible_by_uid[existing_uid]
                    if not _try_acquire(acct):
                        return None, True
                    return acct, False

        scoped_core = [u for u in core_uids if u in eligible_by_uid]
        if allowed_accounts is not None and not scoped_core:
            runnable = sorted(
                (a for a in eligible if a.in_flight < max_conc),
                key=sort_fn,
            )
            if not session_key:
                for cand in runnable:
                    if _try_acquire(cand):
                        return cand, False
                return None, self._has_busy_candidate(
                    accounts, model, exclude, allowed_accounts, max_conc, reserve, spark, now)
            acct, evicted = self._plan_and_commit_core(
                runnable, session_key, max_sessions, inflight_keys, now,
                allow_evict=True, try_acquire=_try_acquire,
                release_on_mismatch=_release_unused)
            if acct is not None:
                if evicted:
                    ev_uid = evicted[1] if isinstance(evicted, (list, tuple)) and len(evicted) >= 2 else evicted
                    self._core_evictions += 1
                    self._core_dirty = True
                    self._append_core_event_locked("evict", "%s" % str(ev_uid)[:8])
                return acct, False
            if runnable:
                counts = self.affinity.primary_counts([a.uid for a in runnable], now=now)
                ordered = sorted(
                    runnable,
                    key=lambda a: (counts.get(a.uid, 0), a.in_flight, sort_fn(a)),
                )
                for chosen in ordered:
                    if _try_acquire(chosen):
                        self.affinity.bind(session_key, chosen.uid)
                        return chosen, False
            return None, self._has_busy_candidate(
                accounts, model, exclude, allowed_accounts, max_conc, reserve, spark, now)

        core_set = set(core_uids)
        runnable_core_accts = [
            eligible_by_uid[u] for u in scoped_core
            if eligible_by_uid[u].in_flight < max_conc
        ]
        runnable_active = [a for a in runnable_core_accts if a.uid not in draining_set]
        runnable_draining = [a for a in runnable_core_accts if a.uid in draining_set]
        if runnable_active:
            c_pos = self._core_cursor % len(runnable_active)
            rotated_active = runnable_active[c_pos:] + runnable_active[:c_pos]
        else:
            rotated_active = []
        if runnable_draining:
            d_pos = self._core_cursor % len(runnable_draining)
            rotated_draining = runnable_draining[d_pos:] + runnable_draining[:d_pos]
        else:
            rotated_draining = []
        standbys = sorted(
            (a for a in eligible if a.uid not in core_set and a.in_flight < max_conc),
            key=sort_fn,
        )

        if not session_key:
            pool_no_key = rotated_active or rotated_draining
            rank_idx = {a.uid: idx for idx, a in enumerate(pool_no_key)}
            ordered_no_key = sorted(
                pool_no_key,
                key=lambda a: (a.in_flight, rank_idx.get(a.uid, 0), a.uid),
            ) + standbys
            for cand in ordered_no_key:
                if _try_acquire(cand):
                    if cand.uid in rank_idx and rotated_active:
                        self._core_cursor = (self._core_cursor + 1) % max(1, len(runnable_active))
                    return cand, False
            return None, self._has_busy_candidate(
                accounts, model, exclude, allowed_accounts, max_conc, reserve, spark, now)

        # Level 1: active_core 均摊占槽（未满 max_sessions）
        if rotated_active:
            acct, _ = self._plan_and_commit_core(
                rotated_active, session_key, max_sessions, inflight_keys,
                now, allow_evict=False, try_acquire=_try_acquire,
                release_on_mismatch=_release_unused)
            if acct is not None:
                self._core_cursor = (self._core_cursor + 1) % max(1, len(runnable_active))
                return acct, False

        # Level 2: 复用 draining_core 保护单号缓存与出口一致性
        if rotated_draining:
            acct, _ = self._plan_and_commit_core(
                rotated_draining, session_key, max_sessions, inflight_keys,
                now, allow_evict=False, try_acquire=_try_acquire,
                release_on_mismatch=_release_unused)
            if acct is not None:
                return acct, False

        # 若核心号尚有会话余量但瞬时并发满，排队等待而非盲目扩容
        if scoped_core:
            core_counts = (
                self.affinity.primary_counts(scoped_core, now=now)
                if max_sessions > 0 else {}
            )
            if any(
                eligible_by_uid[u].in_flight >= max_conc
                and (max_sessions <= 0 or core_counts.get(u, 0) < max_sessions)
                for u in scoped_core
            ):
                return None, True

        # Level 3: 受控扩容备用号（受 promotion_budget 约束）
        budget = getattr(self._core_budget, "remaining", None)
        if budget is None or budget[0] > 0:
            for extra in standbys:
                planned_uid, will_evict = self.affinity.plan_core_slot(
                    session_key, [extra.uid], max_sessions=max_sessions,
                    inflight_keys=inflight_keys, allow_evict=False, now=now)
                if planned_uid != extra.uid or will_evict:
                    continue
                if not _try_acquire(extra):
                    continue
                chosen_uid, _ = self.affinity.acquire_core_slot(
                    session_key, [extra.uid], max_sessions=max_sessions,
                    inflight_keys=inflight_keys, allow_evict=False, now=now)
                if chosen_uid != extra.uid:
                    _release_unused(extra)
                    continue
                rem = extra.known_remain(spark=spark)
                cur = list(self._core_slots.get(slot_key, ()))
                if extra.uid not in cur:
                    cur.append(extra.uid)
                    self._core_slots[slot_key] = cur
                    self._core_promotions += 1
                    self._core_dirty = True
                    self._append_core_event_locked(
                        "scale_out",
                        "%s (remain=%s)" % (extra.uid[:8], "-" if rem is None else round(rem, 2)))
                if budget is not None:
                    budget[0] = max(0, budget[0] - 1)
                return extra, False

        # Level 4a: 核心内驱逐最早到期非在飞租约
        evict_pool = rotated_active + rotated_draining
        if evict_pool:
            acct, evicted = self._plan_and_commit_core(
                evict_pool, session_key, max_sessions, inflight_keys,
                now, allow_evict=True, try_acquire=_try_acquire,
                release_on_mismatch=_release_unused)
            if acct is not None:
                if evicted:
                    ev_uid = evicted[1] if isinstance(evicted, (list, tuple)) and len(evicted) >= 2 else evicted
                    self._core_evictions += 1
                    self._core_dirty = True
                    self._append_core_event_locked("evict", "%s" % str(ev_uid)[:8])
                if runnable_active:
                    self._core_cursor = (self._core_cursor + 1) % max(1, len(runnable_active))
                return acct, False

        # Level 4b: 全在飞兜底
        runnable_all = rotated_active + rotated_draining + standbys
        if runnable_all:
            counts = self.affinity.primary_counts([a.uid for a in runnable_all], now=now)
            ordered = sorted(
                runnable_all,
                key=lambda a: (counts.get(a.uid, 0), a.in_flight, sort_fn(a)),
            )
            for chosen in ordered:
                if _try_acquire(chosen):
                    self.affinity.bind(session_key, chosen.uid)
                    return chosen, False
        return None, self._has_busy_candidate(
            accounts, model, exclude, allowed_accounts, max_conc, reserve, spark, now)

    def _pick_legacy_locked(self, accounts, model, max_conc, reserve, spark,
                            session_key, exclude, allowed_accounts, now):
        if session_key:
            uid = self.affinity.get(session_key)
            if uid and uid not in exclude and (allowed_accounts is None or uid in allowed_accounts):
                acct = self._by_uid.get(uid)
                if (acct is not None and acct.healthy(now)
                        and not acct.is_model_cooling(model, now)
                        and not self._reserve_blocked(acct, spark=spark, reserve=reserve)):
                    if acct.in_flight < max_conc:
                        acct.in_flight += 1
                        return acct, False
                    return None, True

        eligible = [
            a for a in accounts
            if a.uid not in exclude
            and (allowed_accounts is None or a.uid in allowed_accounts)
            and a.healthy(now)
            and not a.is_model_cooling(model, now)
            and not self._reserve_blocked(a, spark=spark, reserve=reserve)
            and a.in_flight < max_conc
        ]
        if eligible:
            eligible.sort(key=lambda a: (a.in_flight, self._credit_sort_key(a, now=now, spark=spark)))
            chosen = eligible[0]
            chosen.in_flight += 1
            if session_key:
                self.affinity.bind(session_key, chosen.uid)
            return chosen, False
        return None, self._has_busy_candidate(
            accounts, model, exclude, allowed_accounts, max_conc, reserve, spark, now)

    def acquire(self, cfg, model=None, session_key=None, exclude_uids=None,
                allowed_accounts=None, inflight_keys=None):
        exclude = set(exclude_uids or ())
        allowed = set(allowed_accounts) if allowed_accounts else None
        max_conc = int(cfg.get("max_concurrent") or 5)
        reserve = float(cfg.get("reserve_points") or 0.0)
        wait_limit = float(cfg.get("busy_wait_seconds") or BUSY_WAIT_SECONDS)
        spark = _is_spark_model(model)
        self.apply_core_pool(config=cfg)
        deadline = time.monotonic() + wait_limit

        while True:
            now = time.time()
            inflight_set = inflight_keys() if callable(inflight_keys) else inflight_keys
            with self._lock:
                self._resolve_proxy_urls_locked()
                accounts = list(self.accounts)
                if int(self._core_size or 0) > 0:
                    chosen, busy_exists = self._pick_core_locked(
                        accounts, model, max_conc, reserve, spark,
                        session_key, exclude, allowed, inflight_set, now)
                else:
                    chosen, busy_exists = self._pick_legacy_locked(
                        accounts, model, max_conc, reserve, spark,
                        session_key, exclude, allowed, now)
                if chosen is not None:
                    chosen.last_used_at = now
                    return chosen

            if not busy_exists or time.monotonic() >= deadline:
                if busy_exists:
                    raise AStudioBusy("AStudio 账号池当前并发已满，请稍后重试")
                raise AStudioUnavailable("AStudio 当前没有可用账号（请检查账号状态、积分或模型冷却）", status=503)
            time.sleep(BUSY_POLL_INTERVAL)

    def release(self, acct):
        if acct is None:
            return
        with self._lock:
            if acct.in_flight > 0:
                acct.in_flight -= 1

    def note_success(self, acct):
        with self._lock:
            acct.consec_errors = 0
            acct.last_error = ""

    def note_failure(self, acct, message, cooldown=COOLDOWN_OVERLOAD, model=None, disable=False):
        now = time.time()
        with self._lock:
            acct.last_error = str(message or "")[:240]
            if disable:
                acct.disabled = True
                acct.disabled_reason = acct.last_error
                self._prune_core_uid_locked(acct.uid, reason="disabled")
            elif model:
                acct.model_cooldowns[str(model)] = max(
                    acct.model_cooldowns.get(str(model), 0.0), now + float(cooldown)
                )
            else:
                acct.consec_errors += 1
                dur = float(cooldown) * (2 if acct.consec_errors >= ERR_THRESHOLD else 1)
                acct.cool_until = max(acct.cool_until, now + dur)
                self._prune_core_uid_locked(acct.uid, reason="cooling")
        self.save_state()

    def ensure_core_slots_for_view(self, now=None):
        """在概览展示前确保核心工作集已初始化，面板无需等首条请求即可看到核心标识。"""
        t = time.time() if now is None else float(now)
        with self._lock:
            if int(self._core_size or 0) <= 0:
                return
            slot_key = ("astudio", "", "")
            if self._core_slots.get(slot_key):
                return
            global_base = [
                a for a in self.accounts
                if a.healthy(t) and not self._reserve_blocked(a, spark=False)
            ]
            if global_base:
                self._sync_core_slots_locked(slot_key, global_base, t, spark=False)

    def core_pool_status(self):
        now = time.time()
        with self._lock:
            size = int(self._core_size or 0)
            max_sessions = int(self._core_max_sessions or 0)
            ttl_min = max(1, int((self._core_ttl_seconds or 1800) // 60))
            reserve = float(self._reserve_points or 0.0)
            slots_copy = {k: list(v) for k, v in self._core_slots.items() if v}
            draining_copy = {k: set(v) for k, v in self._core_draining.items() if v}
            by_uid = {a.uid: a for a in self.accounts if a.uid}
            total = len(self.accounts)
            enabled = sum(1 for a in self.accounts if not a.disabled)
            cooling = sum(1 for a in self.accounts if not a.disabled and a.cool_until > now)
            in_flight = sum(int(a.in_flight) for a in self.accounts)
            promotions = int(self._core_promotions or 0)
            evictions = int(self._core_evictions or 0)
            events = list(self._core_drops)
        all_uids = list(dict.fromkeys(u for uids in slots_copy.values() for u in uids))
        counts = self.affinity.primary_counts(all_uids, now=now) if all_uids else {}
        expiries = self.affinity.soonest_expiries(all_uids, now=now) if all_uids else {}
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
                    "active_concurrent": by_uid[uid].in_flight if uid in by_uid else 0,
                    "draining": uid in dset,
                    "soonest_ttl_sec": expiries.get(uid),
                }
                for uid in uids
            ]
        total_sessions = sum(int(v) for v in counts.values())
        return {
            "enabled": size > 0,
            "core_pool_size": size,
            "core_max_sessions": max_sessions,
            "core_session_ttl_minutes": ttl_min,
            "reserve_points": reserve,
            "promotions": promotions,
            "evictions": evictions,
            "draining_uids": draining_all,
            "models": models,
            "recent_events": events,
            # 兼容既有字段
            "size": size,
            "total": total,
            "ready": max(0, enabled - cooling),
            "cooling": cooling,
            "in_flight": in_flight,
            "sessions": total_sessions,
        }

    def mark_core_state_dirty(self):
        with self._lock:
            self._core_dirty = True
        self.affinity.mark_dirty()

    def export_core_state(self, force=False):
        with self._lock:
            core_dirty = bool(self._core_dirty)
            slots = [
                [list(k) if isinstance(k, tuple) else k, list(v)]
                for k, v in self._core_slots.items() if v
            ]
            cursor = int(self._core_cursor or 0)
            promotions = int(self._core_promotions or 0)
            evictions = int(self._core_evictions or 0)
        bindings = self.affinity.export_state(force=(force or core_dirty))
        if bindings is None and not force and not core_dirty:
            return None
        if bindings is None:
            bindings = self.affinity.export_state(force=True) or {}
        with self._lock:
            self._core_dirty = False
        return {
            "version": 1,
            "saved_at": round(time.time(), 2),
            "core_promotions": promotions,
            "core_evictions": evictions,
            "core_slots": slots,
            "core_cursor": cursor,
            "bindings": bindings,
        }

    def restore_core_state(self, snapshot):
        if not isinstance(snapshot, dict):
            return {"restored_slots": 0, "restored_bindings": 0}
        now = time.time()
        with self._lock:
            valid_map = {
                a.uid: a for a in self.accounts
                if a.uid and not a.disabled
            }
            valid_uids = set(valid_map.keys())
        raw_bindings = snapshot.get("bindings")
        restored_bindings = 0
        if isinstance(raw_bindings, dict) and raw_bindings:
            # 兼容 SessionAffinity 原生格式与早期 {"uid": ..., "ts": ...} 过渡格式
            sample = next(iter(raw_bindings.values()))
            if isinstance(sample, dict) and "uid" in sample and "uids" not in sample:
                for sk, item in raw_bindings.items():
                    if isinstance(item, dict) and item.get("uid") in valid_uids:
                        self.affinity.bind(str(sk), str(item["uid"]))
                        restored_bindings += 1
            else:
                restored_bindings = self.affinity.import_state(
                    raw_bindings, valid_uids=valid_uids)
        restored_slots = 0
        raw_slots = snapshot.get("core_slots") or []
        with self._lock:
            size = int(self._core_size or 0)
            if size > 0 and isinstance(raw_slots, list) and raw_slots:
                if isinstance(raw_slots[0], str):
                    cleaned = [u for u in raw_slots if u in valid_uids][:size]
                    if cleaned and ("astudio", "", "") not in self._core_slots:
                        self._core_slots[("astudio", "", "")] = cleaned
                        restored_slots += 1
                else:
                    merged = wb_accounts.merge_legacy_core_slots(
                        raw_slots,
                        base_key_fn=lambda _kp: ("astudio", "", ""),
                        valid_uids=valid_uids,
                        affinity=self.affinity,
                        size=size,
                        priority_key_fn=lambda u: self._core_account_spec(valid_map[u], now=now)["sort_key"],
                    )
                    for base_key, ordered in merged.items():
                        if ordered and base_key not in self._core_slots:
                            self._core_slots[base_key] = ordered
                            restored_slots += 1
            if "core_cursor" in snapshot:
                try:
                    self._core_cursor = int(snapshot["core_cursor"] or 0)
                except (TypeError, ValueError):
                    pass
            if self._core_promotions == 0 and isinstance(snapshot.get("core_promotions"), int):
                self._core_promotions = max(0, snapshot["core_promotions"])
            if self._core_evictions == 0 and isinstance(snapshot.get("core_evictions"), int):
                self._core_evictions = max(0, snapshot["core_evictions"])
        return {"restored_slots": restored_slots, "restored_bindings": restored_bindings}


_POOLS_LOCK = threading.Lock()
_POOLS = {}


def pool_for(accounts_dir, trigger_auto=False):
    key = os.path.abspath(accounts_dir)
    with _POOLS_LOCK:
        pool = _POOLS.get(key)
        if pool is None:
            pool = AStudioPool(key)
            _POOLS[key] = pool
        return pool


# ---------------------------------------------------------------------------
# SSE 流封装：Responses SSE -> 标准 OpenAI Chat SSE（无缝复用 wb_proxy 三协议）
# ---------------------------------------------------------------------------


def _responses_usage_to_chat_usage(usage):
    if not isinstance(usage, dict):
        return None
    inp = int(usage.get("input_tokens") or usage.get("prompt_tokens") or 0)
    out = int(usage.get("output_tokens") or usage.get("completion_tokens") or 0)
    tot = int(usage.get("total_tokens") or (inp + out))
    res = {
        "prompt_tokens": inp,
        "completion_tokens": out,
        "total_tokens": tot,
    }
    in_det = usage.get("input_tokens_details")
    if isinstance(in_det, dict) and in_det.get("cached_tokens") is not None:
        res["prompt_tokens_details"] = {"cached_tokens": int(in_det["cached_tokens"] or 0)}
    out_det = usage.get("output_tokens_details")
    if isinstance(out_det, dict) and out_det.get("reasoning_tokens") is not None:
        res["completion_tokens_details"] = {"reasoning_tokens": int(out_det["reasoning_tokens"] or 0)}
    return res


class AStudioStream:
    """消费 AStudio `/model-gateway/v1/responses` SSE，向上输出标准 OpenAI Chat SSE 字节流。"""

    def __init__(self, raw_resp, upstream_model, acct, pool, requested_model=None):
        self.raw = raw_resp
        self.model = str(upstream_model or DEFAULT_MODEL)
        self.requested_model = str(requested_model or self.model)
        self.acct = acct
        self.pool = pool
        self._created = int(time.time())
        self._resp_id = "chatcmpl-astudio-%d" % self._created
        self._pending_chunks = deque()
        self._current_event = ""
        self._done = False
        self._closed = False
        self._released = False
        self._usage = None
        self._saw_tool_call = False
        self._role_sent = False
        # output_item id / output_index -> {"index": tool_idx, "call_id": ..., "name": ..., "args_emitted": bool}
        self._tool_items = {}
        self._next_tool_idx = 0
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
        base = dict(usage) if isinstance(usage, dict) else (dict(self._usage) if isinstance(self._usage, dict) else {})
        if not self._points_applied and base:
            self._points_applied = True
            # 实测 AStudio 最低计费粒度 1 积分/次，先做轻量本地估算回写，后续由保活同步校准
            self.acct.apply_points_deduction(1.0, spark=_is_spark_model(self.model))
        return base

    def _chunk_bytes(self, delta, finish_reason=None, usage=None):
        payload = {
            "id": self._resp_id,
            "object": "chat.completion.chunk",
            "created": self._created,
            "model": self.requested_model,
            "choices": [{"index": 0, "delta": delta, "finish_reason": finish_reason}] if delta is not None or finish_reason is not None else [],
        }
        if usage is not None:
            payload["usage"] = usage
        return ("data: " + json.dumps(payload, ensure_ascii=False) + "\n\n").encode("utf-8", "replace")

    def _ensure_role_delta(self, delta):
        if not self._role_sent:
            self._role_sent = True
            d = {"role": "assistant"}
            d.update(delta)
            return d
        return delta

    def _raise_failed_event(self, obj):
        err = (obj.get("response") or {}).get("error") if isinstance(obj.get("response"), dict) else None
        if not isinstance(err, dict):
            err = obj.get("error") if isinstance(obj.get("error"), dict) else {}
        code = str(err.get("code") or obj.get("code") or "")
        msg = str(err.get("message") or obj.get("message") or json.dumps(obj, ensure_ascii=False)[:240])
        if _is_entitlement_error(0, code, msg):
            raise AStudioError(msg, status=403, code=code)
        if _is_credit_exhausted_error(msg, code):
            raise AStudioError(msg, status=402, code="CREDIT_EXHAUSTED")
        if _is_invalid_prompt_error(400, code, msg):
            raise AStudioBadRequest(msg, code=code or "invalid_prompt")
        raise AStudioUnavailable(msg, status=502, code=code)

    def _process_sse_obj(self, ev_name, obj):
        """解析单条 Responses SSE 事件，产出 0..N 个 OpenAI Chat SSE 帧。"""
        out = []
        if not isinstance(obj, dict):
            return out
        et = ev_name or str(obj.get("type") or "")

        if et in ("response.failed", "error") or (isinstance(obj.get("error"), dict) and obj["error"]):
            self._raise_failed_event(obj)

        if et == "response.created":
            resp_obj = obj.get("response") if isinstance(obj.get("response"), dict) else {}
            if resp_obj.get("id"):
                self._resp_id = str(resp_obj["id"])
            return out

        if et in ("response.reasoning_text.delta", "response.reasoning_summary_text.delta"):
            delta_text = obj.get("delta")
            if isinstance(delta_text, str) and delta_text:
                out.append(self._chunk_bytes(self._ensure_role_delta({"reasoning_content": delta_text})))
            return out

        if et == "response.output_text.delta":
            delta_text = obj.get("delta")
            if isinstance(delta_text, str) and delta_text:
                out.append(self._chunk_bytes(self._ensure_role_delta({"content": delta_text})))
            return out

        if et == "response.output_item.added":
            item = obj.get("item") if isinstance(obj.get("item"), dict) else {}
            if item.get("type") == "function_call":
                call_id = str(item.get("call_id") or item.get("id") or "").strip()
                item_id = str(item.get("id") or call_id or obj.get("output_index") or self._next_tool_idx)
                name = str(item.get("name") or "").strip()
                if call_id:
                    self.pool.vault.harvest(AStudioIDVault.scope(self.acct.uid, self.model), call_id)
                idx = self._next_tool_idx
                self._next_tool_idx += 1
                self._saw_tool_call = True
                self._tool_items[item_id] = {
                    "index": idx,
                    "call_id": call_id,
                    "name": name,
                    "args_emitted": False,
                }
                if call_id and call_id != item_id:
                    self._tool_items[call_id] = self._tool_items[item_id]
                args0 = str(item.get("arguments") or "")
                if args0:
                    self._tool_items[item_id]["args_emitted"] = True
                out.append(self._chunk_bytes(self._ensure_role_delta({
                    "tool_calls": [{
                        "index": idx,
                        "id": call_id,
                        "type": "function",
                        "function": {"name": name, "arguments": args0},
                    }]
                })))
            return out

        if et == "response.function_call_arguments.delta":
            item_id = str(obj.get("item_id") or obj.get("output_index") or "")
            delta_args = obj.get("delta")
            rec = self._tool_items.get(item_id)
            if rec is None and self._tool_items:
                rec = list(self._tool_items.values())[-1]
            if rec is not None and isinstance(delta_args, str) and delta_args:
                rec["args_emitted"] = True
                out.append(self._chunk_bytes(self._ensure_role_delta({
                    "tool_calls": [{
                        "index": rec["index"],
                        "function": {"arguments": delta_args},
                    }]
                })))
            return out

        if et == "response.output_item.done":
            item = obj.get("item") if isinstance(obj.get("item"), dict) else {}
            if item.get("type") == "function_call":
                call_id = str(item.get("call_id") or item.get("id") or "").strip()
                item_id = str(item.get("id") or call_id or "")
                name = str(item.get("name") or "").strip()
                args = str(item.get("arguments") or "")
                if call_id:
                    self.pool.vault.harvest(AStudioIDVault.scope(self.acct.uid, self.model), call_id)
                rec = self._tool_items.get(item_id) or self._tool_items.get(call_id)
                if rec is None:
                    idx = self._next_tool_idx
                    self._next_tool_idx += 1
                    self._saw_tool_call = True
                    rec = {"index": idx, "call_id": call_id, "name": name, "args_emitted": bool(args)}
                    self._tool_items[item_id or call_id] = rec
                    out.append(self._chunk_bytes(self._ensure_role_delta({
                        "tool_calls": [{
                            "index": idx,
                            "id": call_id,
                            "type": "function",
                            "function": {"name": name, "arguments": args},
                        }]
                    })))
                elif args and not rec["args_emitted"]:
                    rec["args_emitted"] = True
                    out.append(self._chunk_bytes(self._ensure_role_delta({
                        "tool_calls": [{
                            "index": rec["index"],
                            "function": {"arguments": args},
                        }]
                    })))
            return out

        if et == "response.completed":
            resp_obj = obj.get("response") if isinstance(obj.get("response"), dict) else {}
            usage = _responses_usage_to_chat_usage(resp_obj.get("usage"))
            if usage:
                self._usage = usage
            finish = "tool_calls" if self._saw_tool_call else "stop"
            out.append(self._chunk_bytes({}, finish_reason=finish))
            if usage:
                out.append(self._chunk_bytes(None, finish_reason=None, usage=usage))
            self._done = True
            return out

        return out

    def _read_next_event_chunks(self):
        """从底层流读取直到解析出至少一条有效 SSE 事件或 EOF。"""
        while True:
            line = self.raw.readline()
            if not line:
                self._done = True
                return []
            stripped = line.strip()
            if not stripped:
                self._current_event = ""
                continue
            if stripped.startswith(b"{"):
                rest = self.raw.read(ERROR_BODY_MAX) or b""
                try:
                    obj = json.loads((stripped + rest).decode("utf-8", "replace"))
                except Exception:
                    raise AStudioUnavailable("AStudio 上游返回异常非 SSE 响应", status=502)
                if isinstance(obj, dict):
                    self._raise_failed_event(obj)
                return []
            if stripped.startswith(b"event:"):
                self._current_event = stripped[6:].decode("utf-8", "replace").strip()
                continue
            if not stripped.startswith(b"data:"):
                continue
            data = stripped[5:].strip()
            if not data:
                continue
            if data == b"[DONE]":
                self._done = True
                return []
            try:
                obj = json.loads(data.decode("utf-8", "replace"))
            except Exception:
                continue
            ev_name = self._current_event
            self._current_event = ""
            chunks = self._process_sse_obj(ev_name, obj)
            if chunks or self._done:
                return chunks

    def preflight(self):
        """等待首包真实输出（或完成帧），在写响应头前拦截 response.failed 与空流。"""
        while not self._done:
            chunks = self._read_next_event_chunks()
            if chunks:
                for ch in chunks:
                    self._pending_chunks.append(ch)
                return

    def __iter__(self):
        while self._pending_chunks:
            yield self._pending_chunks.popleft()
        while not self._done:
            chunks = self._read_next_event_chunks()
            for ch in chunks:
                yield ch
        yield b"data: [DONE]\n\n"


# ---------------------------------------------------------------------------
# 核心对话打开与跨号容错重试
# ---------------------------------------------------------------------------


def _open_responses_http(acct, cfg, req_body, timeout=FIRST_BYTE_TIMEOUT):
    url = cfg["responses_base"].rstrip("/") + "/responses"
    headers = _responses_headers(acct, cfg)
    raw_bytes = json.dumps(req_body, ensure_ascii=False).encode("utf-8", "replace")
    try:
        return _http_open(
            "POST", url, headers, body_bytes=raw_bytes, timeout=timeout,
            proxy_url=acct.proxy_url, pool_key=("astudio-chat", acct.uid, acct.proxy_url),
        )
    except urllib.error.HTTPError as exc:
        err_body = ""
        try:
            err_body = exc.read(ERROR_BODY_MAX).decode("utf-8", "replace")
        except Exception:
            pass
        code = ""
        msg = err_body[:260]
        try:
            obj = json.loads(err_body)
            if isinstance(obj, dict):
                eobj = obj.get("error") if isinstance(obj.get("error"), dict) else obj
                code = str(eobj.get("code") or "")
                msg = str(eobj.get("message") or eobj.get("desc") or msg)
        except Exception:
            pass
        if exc.code == 401:
            raise AStudioAuthError(msg or "JWT 无效或已过期", status=401, code=code)
        if _is_entitlement_error(exc.code, code, msg):
            raise AStudioError(msg or "账号无权调用该模型", status=exc.code, code=code)
        if _is_credit_exhausted_error(msg, code):
            raise AStudioError(msg or "账号积分不足", status=402, code="CREDIT_EXHAUSTED")
        if _is_invalid_prompt_error(exc.code, code, msg):
            raise AStudioBadRequest(msg or "invalid_prompt", code=code or "invalid_prompt")
        if exc.code == 400:
            raise AStudioBadRequest(msg or "请求参数错误", code=code)
        if exc.code == 429:
            raise AStudioError(msg or "上游触发限流 (429)", status=429, code=code)
        raise AStudioUnavailable(msg or ("上游 HTTP %d" % exc.code), status=exc.code, code=code)
    except (socket.timeout, TimeoutError) as exc:
        raise AStudioUnavailable("AStudio 上游首包响应超时：%s" % exc, status=504, code="timeout")
    except Exception as exc:
        raise AStudioUnavailable("连不上 AStudio 上游：%s" % exc, status=502)


def _prime_call_ids(acct, cfg, upstream_model, vault, needed):
    """台账缺货时用最小请求向上游领取真 call_id，返回新收割数量。"""
    scope = AStudioIDVault.scope(acct.uid, upstream_model)
    gained = 0
    attempts = min(3, max(1, int(needed)))
    prime_body = {
        "model": upstream_model,
        "input": [{"role": "user", "content": "Call the ping tool once with {}."}],
        "tools": [{
            "type": "function",
            "name": "ping",
            "description": "health ping",
            "parameters": {"type": "object", "properties": {}},
        }],
        "tool_choice": "auto",
        "stream": True,
    }
    for _ in range(attempts):
        before = vault.pool_size(scope)
        try:
            raw = _open_responses_http(acct, cfg, prime_body, timeout=12.0)
            try:
                ev = ""
                for line in raw:
                    s = line.strip()
                    if s.startswith(b"event:"):
                        ev = s[6:].decode("utf-8", "replace").strip()
                    elif s.startswith(b"data:"):
                        d = s[5:].strip()
                        if d == b"[DONE]":
                            break
                        try:
                            obj = json.loads(d.decode("utf-8", "replace"))
                        except Exception:
                            continue
                        item = obj.get("item") if isinstance(obj, dict) and isinstance(obj.get("item"), dict) else {}
                        if item.get("type") == "function_call":
                            cid = str(item.get("call_id") or item.get("id") or "").strip()
                            if cid:
                                vault.harvest(scope, cid)
                                break
            finally:
                try:
                    raw.close()
                except Exception:
                    pass
        except Exception:
            break
        after = vault.pool_size(scope)
        if after <= before:
            break
        gained += (after - before)
    return gained


def open_chat(cfg, chat_body, session_key=None, allowed_accounts=None, inflight_keys=None):
    """选号并打开 AStudio Responses 流（含 JWT 自动续票、真 call_id 换发与 45s 总预算止损）。"""
    if not configured_config(cfg):
        raise AStudioBadRequest("AStudio 出口未启用：请到设置页打开「启用 AStudio 出口」。")

    requested_model = str(chat_body.get("model") or DEFAULT_MODEL).strip() or DEFAULT_MODEL
    _, upstream_model = _resolve_model_entry(requested_model)
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    history_cids = extract_history_tool_call_ids(chat_body)

    tried = set()
    last_exc = None
    max_attempts = min(MAX_OPEN_ATTEMPTS, max(1, len(pool.accounts)))
    deadline = time.monotonic() + float(OPEN_BUDGET_SECONDS)

    with pool.promotion_budget(2):
        for attempt in range(max_attempts):
            remaining = deadline - time.monotonic()
            if attempt > 0 and remaining < 5.0:
                break
            attempt_timeout = min(float(FIRST_BYTE_TIMEOUT), max(5.0, remaining))
            acct = pool.acquire(
                cfg, model=upstream_model, session_key=session_key,
                exclude_uids=tried, allowed_accounts=allowed_accounts,
                inflight_keys=inflight_keys,
            )
            tried.add(acct.uid)
            stream = None
            scope = AStudioIDVault.scope(acct.uid, upstream_model)
            used_real_ids = []
            try:
                ensure_fresh_jwt(acct, cfg, force=False)
                if history_cids:
                    missing = pool.vault.missing_count(scope, history_cids)
                    if missing > 0 and (deadline - time.monotonic()) > 15.0:
                        _prime_call_ids(acct, cfg, upstream_model, pool.vault, missing)

                def _make_req(fold_limit=0):
                    used_real_ids.clear()
                    def _rw(cid):
                        rid = pool.vault.assign(scope, cid)
                        used_real_ids.append(rid)
                        return rid
                    return chat_to_responses_body(
                        chat_body, upstream_model, rewrite_call_id=_rw, max_tool_calls=fold_limit
                    )

                def _open_and_preflight(req_payload, tout):
                    try:
                        raw_r = _open_responses_http(acct, cfg, req_payload, timeout=tout)
                    except AStudioAuthError:
                        ensure_fresh_jwt(acct, cfg, force=True)
                        raw_r = _open_responses_http(acct, cfg, req_payload, timeout=tout)
                    st = AStudioStream(raw_r, upstream_model, acct, pool, requested_model=requested_model)
                    st.preflight()
                    return st

                req_body = _make_req(fold_limit=0)
                try:
                    stream = _open_and_preflight(req_body, attempt_timeout)
                except AStudioBadRequest as bre:
                    # 仅当上游真报 invalid_prompt 且含工具历史时：先剔失效 id 领新 id；
                    # 若调用数量超 MAX_TOOL_CALLS 则顺带启用固定分批折叠兜底重试一次。
                    if history_cids and _is_invalid_prompt_error(400, bre.code, str(bre)) and (deadline - time.monotonic()) > 12.0:
                        if stream is not None:
                            try:
                                stream.raw.close()
                            except Exception:
                                pass
                            stream = None
                        pool.vault.invalidate(scope, used_real_ids)
                        primed = _prime_call_ids(acct, cfg, upstream_model, pool.vault, 1)
                        fold_fallback = MAX_TOOL_CALLS if len(history_cids) > MAX_TOOL_CALLS else 0
                        if primed > 0 or fold_fallback > 0:
                            req_body2 = _make_req(fold_limit=fold_fallback)
                            stream = _open_and_preflight(
                                req_body2,
                                min(float(FIRST_BYTE_TIMEOUT), max(5.0, deadline - time.monotonic())),
                            )
                            if used_real_ids and primed > 0:
                                pool.vault.rebind(scope, history_cids, used_real_ids[-1])
                        else:
                            raise
                    else:
                        raise

                _set_response_timeout(stream.raw, CHAT_TIMEOUT)
                pool.note_success(acct)
                return stream, acct, upstream_model

            except AStudioBadRequest as exc:
                if stream is not None:
                    stream.close()
                else:
                    pool.release(acct)
                raise
            except AStudioAuthError as exc:
                if stream is not None:
                    stream.close()
                else:
                    pool.release(acct)
                pool.note_failure(acct, str(exc), cooldown=COOLDOWN_AUTH)
                last_exc = exc
            except AStudioError as exc:
                if stream is not None:
                    stream.close()
                else:
                    pool.release(acct)
                if exc.code == "CREDIT_EXHAUSTED":
                    pool.note_failure(acct, str(exc), cooldown=COOLDOWN_CREDIT)
                elif _is_entitlement_error(exc.status, exc.code, str(exc)):
                    pool.note_failure(acct, str(exc), cooldown=COOLDOWN_ENTITLEMENT, model=upstream_model)
                elif exc.status == 429:
                    pool.note_failure(acct, str(exc), cooldown=COOLDOWN_RATE, model=upstream_model)
                elif _is_server_overload_error(exc):
                    pool.note_failure(acct, str(exc), cooldown=COOLDOWN_OVERLOAD, model=upstream_model)
                else:
                    pool.note_failure(acct, str(exc), cooldown=COOLDOWN_RATE, model=upstream_model)
                last_exc = exc
            except Exception as exc:
                if stream is not None:
                    stream.close()
                else:
                    pool.release(acct)
                pool.note_failure(acct, str(exc), cooldown=COOLDOWN_OVERLOAD, model=upstream_model)
                last_exc = AStudioUnavailable(str(exc), status=502)

    if last_exc is not None:
        raise last_exc
    raise AStudioUnavailable("AStudio 暂无可用账号", status=503)


# ---------------------------------------------------------------------------
# 积分查询、每日自动签到（init-app）与保活
# ---------------------------------------------------------------------------


def fetch_points(acct, cfg):
    res = _studio_json("GET", "points/balance", acct, cfg, timeout=API_TIMEOUT)
    d = res.get("data") if isinstance(res.get("data"), dict) else {}
    snap = {
        "general_total": d.get("totalAmount"),
        "general_balance": d.get("totalBalance"),
        "activity_balance": d.get("activityBalance"),
        "member_balance": d.get("memberBalance"),
        "buy_balance": d.get("buyBalance"),
        "spark_total": d.get("sparkTotalAmount"),
        "spark_balance": d.get("sparkTotalBalance"),
        "expire_time": d.get("activityNextExpireTime") or d.get("memberNextExpireTime") or d.get("buyNextExpireTime"),
        "fetched_at": time.time(),
    }
    with acct._lock:
        acct.credits_cache = snap
    return snap


def fetch_points_ledger(cfg, uid, page_size=30):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise AStudioNotFound("找不到 AStudio 账号：%s" % uid)
    snap = fetch_points(acct, cfg)
    res = _studio_json(
        "GET",
        "points/details?pageNum=1&pageSize=%d" % max(1, min(100, int(page_size or 30))),
        acct, cfg, timeout=API_TIMEOUT,
    )
    data = res.get("data") if isinstance(res.get("data"), dict) else {}
    items = data.get("items") or []
    rows = []
    for it in items:
        if not isinstance(it, dict):
            continue
        rows.append({
            "asset": it.get("assetCode"),
            "direction": it.get("direction"),
            "operation": it.get("operation"),
            "amount": it.get("amount"),
            "balance_after": it.get("balanceAfter"),
            "reason": it.get("reason"),
            "created_at": it.get("createTime"),
            "expire_time": it.get("expireTime"),
        })
    pool.save_state()
    return {
        "ok": True,
        "uid": acct.uid,
        "general_balance": snap.get("general_balance"),
        "spark_balance": snap.get("spark_balance"),
        "total": data.get("total"),
        "rows": rows,
    }


def checkin_account(cfg, uid, force=False):
    """对单个账号执行 init-app 每日签到（北京时间 UTC+8 按日幂等）并刷新积分。"""
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise AStudioNotFound("找不到 AStudio 账号：%s" % uid)
    today = _checkin_day()
    before = fetch_points(acct, cfg)
    already = (acct.last_checkin_day == today) and not force
    sign_res = None
    if not already:
        sign_res = _studio_json("POST", "tenant-app/v2/init-app", acct, cfg, body={}, timeout=API_TIMEOUT)
        # 顺手清理待领弹窗状态（不影响积分核心逻辑）
        try:
            pop = _studio_json("GET", "client-popups/pending", acct, cfg, timeout=API_TIMEOUT)
            for p in (pop.get("data") or []):
                if not isinstance(p, dict):
                    continue
                pid = p.get("popupId")
                ikey = p.get("instanceKey") or ""
                ctype = p.get("componentType") or ""
                if ctype == "CLIENT_DOWNLOAD_REWARD_DIALOG":
                    _studio_json("POST", "client-download-reward/claim", acct, cfg, body={}, timeout=API_TIMEOUT)
                elif isinstance(pid, int) and ikey:
                    _studio_json("POST", "client-popups/complete", acct, cfg,
                                 body={"popupId": pid, "instanceKey": ikey}, timeout=API_TIMEOUT)
        except Exception:
            pass
        with acct._lock:
            acct.last_checkin_day = today
            acct.last_checkin_at = time.time()
    after = fetch_points(acct, cfg)
    pool.save_state()
    invalidate_overview()
    gained = None
    if before.get("general_balance") is not None and after.get("general_balance") is not None:
        gained = round(float(after["general_balance"]) - float(before["general_balance"]), 2)
    return {
        "ok": True,
        "uid": acct.uid,
        "already_checked_in": already,
        "day": today,
        "gained": gained,
        "general_balance": after.get("general_balance"),
        "spark_balance": after.get("spark_balance"),
        "init_app": bool(sign_res is not None),
    }


def _refresh_one_account(acct, cfg, do_checkin=False):
    try:
        ensure_fresh_jwt(acct, cfg, force=False)
        if do_checkin and cfg.get("auto_checkin", True) and acct.last_checkin_day != _checkin_day():
            try:
                _studio_json("POST", "tenant-app/v2/init-app", acct, cfg, body={}, timeout=API_TIMEOUT)
                with acct._lock:
                    acct.last_checkin_day = _checkin_day()
                    acct.last_checkin_at = time.time()
            except AStudioAuthError:
                raise
            except Exception:
                pass
        snap = fetch_points(acct, cfg)
        return {"uid": acct.uid, "ok": True, "general_balance": snap.get("general_balance")}
    except AStudioAuthError as exc:
        pool_for(cfg["accounts_dir"], trigger_auto=False).note_failure(acct, str(exc), cooldown=COOLDOWN_AUTH)
        return {"uid": acct.uid, "ok": False, "error": str(exc)}
    except Exception as exc:
        return {"uid": acct.uid, "ok": False, "error": str(exc)}


def _refresh_accounts_parallel(pool, accts, cfg, max_workers=5, do_checkin=False):
    results = []
    if not accts:
        return results
    with ThreadPoolExecutor(max_workers=max(1, min(max_workers, len(accts)))) as ex:
        futs = [ex.submit(_refresh_one_account, a, cfg, do_checkin) for a in accts]
        for fut in as_completed(futs):
            results.append(fut.result())
    pool.save_state()
    invalidate_overview()
    return results


def refresh_credits(cfg):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    targets = [a for a in pool.accounts if not a.disabled]
    rows = _refresh_accounts_parallel(pool, targets, cfg, max_workers=5, do_checkin=False)
    ok_cnt = sum(1 for r in rows if r.get("ok"))
    return {"ok": True, "refreshed": ok_cnt, "total": len(targets), "results": rows}


def checkin_all(cfg, force=False):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    targets = [a for a in pool.accounts if not a.disabled]
    if force:
        results = []
        for a in targets:
            try:
                results.append(checkin_account(cfg, a.uid, force=True))
            except Exception as exc:
                results.append({"uid": a.uid, "ok": False, "error": str(exc)})
        ok_cnt = sum(1 for r in results if r.get("ok"))
        return {"ok": True, "checked_in": ok_cnt, "total": len(targets), "results": results}
    rows = _refresh_accounts_parallel(pool, targets, cfg, max_workers=5, do_checkin=True)
    ok_cnt = sum(1 for r in rows if r.get("ok"))
    return {"ok": True, "checked_in": ok_cnt, "total": len(targets), "results": rows}


def keepalive(cfg):
    """后台保活：刷新积分、按日幂等签到（auto_checkin）与续期临期 JWT。"""
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    targets = [a for a in pool.accounts if not a.disabled]
    rows = _refresh_accounts_parallel(
        pool, targets, cfg, max_workers=4, do_checkin=bool(cfg.get("auto_checkin", True))
    )
    ok_cnt = sum(1 for r in rows if r.get("ok"))
    return {"ok": True, "refreshed": ok_cnt, "total": len(targets), "results": rows}


# ---------------------------------------------------------------------------
# 模型目录、健康检查、总览与账号运维接口
# ---------------------------------------------------------------------------

_OVERVIEW_LOCK = threading.Lock()
_OVERVIEW_CACHE = {"at": 0.0, "dir": "", "data": None}


def invalidate_overview():
    with _OVERVIEW_LOCK:
        _OVERVIEW_CACHE["at"] = 0.0
        _OVERVIEW_CACHE["data"] = None


def model_entries(cfg):
    created = int(time.time())
    out = []
    for m in BUILTIN_MODELS:
        out.append({
            "id": m["id"],
            "object": "model",
            "created": created,
            "owned_by": "astudio",
            "upstream_id": m["upstream"],
            "name": m["name"],
            "context_window": m["context_window"],
            "max_output_tokens": m["max_output_tokens"],
            "multiplier": m["multiplier"],
            "asset": m["asset"],
            "supports_reasoning": m["supports_reasoning"],
            "supports_vision": m["supports_vision"],
        })
    return out


def models_meta(cfg):
    return {
        "source": "astudio-builtin",
        "count": len(BUILTIN_MODELS),
        "responses_base": cfg.get("responses_base") or RESPONSES_BASE,
    }


def health(cfg):
    if not configured_config(cfg):
        return {"ok": False, "configured": False, "accounts_total": 0, "accounts_ready": 0}
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    now = time.time()
    total = len(pool.accounts)
    ready = sum(1 for a in pool.accounts if not a.disabled and a.cool_until <= now)
    return {
        "ok": ready > 0,
        "configured": True,
        "accounts_total": total,
        "accounts_ready": ready,
    }


def overview(cfg, force=False):
    now = time.time()
    adir = os.path.abspath(cfg["accounts_dir"])
    with _OVERVIEW_LOCK:
        if (
            not force
            and _OVERVIEW_CACHE["data"] is not None
            and _OVERVIEW_CACHE["dir"] == adir
            and (now - _OVERVIEW_CACHE["at"]) < OVERVIEW_CACHE_TTL
        ):
            return _OVERVIEW_CACHE["data"]

    pool = pool_for(adir, trigger_auto=False)
    pool.apply_core_pool(config=cfg)
    pool.ensure_core_slots_for_view(now=now)
    with pool._lock:
        pool_accounts = list(pool.accounts)
        core_size = int(pool._core_size or 0)
        max_sessions = int(pool._core_max_sessions or 0)
        ttl_min = max(1, int((pool._core_ttl_seconds or 1800) // 60))
        core_uids = {u for uids in pool._core_slots.values() for u in uids}
        draining_uids = {u for dset in pool._core_draining.values() for u in dset}
    uids = [a.uid for a in pool_accounts if a.uid]
    counts = pool.affinity.primary_counts(uids, now=now) if uids else {}
    accounts = [
        a.to_public_dict(
            cfg,
            active_sessions=int(counts.get(a.uid, 0)),
            max_sessions=(max_sessions if core_size > 0 else 0),
            in_core=bool(core_size > 0 and a.uid in core_uids),
            core_draining=bool(core_size > 0 and a.uid in draining_uids),
        )
        for a in pool_accounts
    ]
    total = len(accounts)
    ready = sum(1 for a in accounts if a["status"] == "ready")
    cooling = sum(1 for a in accounts if a["status"] == "cooling")
    disabled = sum(1 for a in accounts if a["status"] == "disabled")
    checked_in = sum(1 for a in accounts if a["checked_in_today"] and not a["disabled"])
    total_general = round(sum(float(a["general_balance"] or 0) for a in accounts if not a["disabled"]), 2)
    total_spark = round(sum(float(a["spark_balance"] or 0) for a in accounts if not a["disabled"]), 2)
    active_sessions_total = sum(int(a["active_sessions"] or 0) for a in accounts)
    active_concurrent_total = sum(int(a["in_flight"] or 0) for a in accounts)
    core_in_use = sum(1 for a in accounts if a["in_core"])
    data = {
        "provider": "astudio",
        "accounts": accounts,
        "summary": {
            "total": total,
            "ready": ready,
            "cooling": cooling,
            "disabled": disabled,
            "checked_in_today": checked_in,
            "total_general_points": total_general,
            "total_spark_points": total_spark,
            "max_concurrent": cfg.get("max_concurrent"),
            "active_sessions": active_sessions_total,
            "active_concurrent": active_concurrent_total,
            "core_pool_size": core_size,
            "core_max_sessions": max_sessions,
            "core_session_ttl_minutes": ttl_min,
            "core_in_use": core_in_use,
        },
        "models": {
            "count": len(BUILTIN_MODELS),
            "list": [m["id"] for m in BUILTIN_MODELS],
        },
    }
    with _OVERVIEW_LOCK:
        _OVERVIEW_CACHE["at"] = now
        _OVERVIEW_CACHE["dir"] = adir
        _OVERVIEW_CACHE["data"] = data
    return data


def test_account(cfg, uid):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise AStudioNotFound("找不到 AStudio 账号：%s" % uid)
    ensure_fresh_jwt(acct, cfg, force=False)
    snap = fetch_points(acct, cfg)
    model = "xdeepseek-flash-in" if (snap.get("general_balance") or 0) > 0 else "spark-x2.6"
    req_body = chat_to_responses_body(
        {"model": model, "messages": [{"role": "user", "content": "Reply with OK only."}]},
        model,
    )
    t0 = time.monotonic()
    raw = _open_responses_http(acct, cfg, req_body, timeout=20.0)
    stream = AStudioStream(raw, model, acct, pool, requested_model=model)
    try:
        stream.preflight()
        ttft_ms = int((time.monotonic() - t0) * 1000)
        for _ in stream:
            pass
        total_ms = int((time.monotonic() - t0) * 1000)
    finally:
        # test_account 未通过 pool.acquire 占槽，避免误减 in_flight
        stream._released = True
        stream.close()
    pool.note_success(acct)
    pool.save_state()
    invalidate_overview()
    return {
        "ok": True,
        "uid": acct.uid,
        "model": model,
        "ttft_ms": ttft_ms,
        "total_ms": total_ms,
        "general_balance": snap.get("general_balance"),
        "spark_balance": snap.get("spark_balance"),
        "message": "测试通过（%s，首字 %dms，通用积分 %s / 星火 %s）"
        % (model, ttft_ms, snap.get("general_balance"), snap.get("spark_balance")),
    }


def test_connection(cfg):
    if not configured_config(cfg):
        raise AStudioBadRequest("AStudio 出口未启用")
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    candidates = [a for a in pool.accounts if not a.disabled]
    if not candidates:
        raise AStudioUnavailable("没有可用的 AStudio 账号可供连通性测试", status=503)
    return test_account(cfg, candidates[0].uid)


def enable(cfg, uid):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise AStudioNotFound("找不到 AStudio 账号：%s" % uid)
    with acct._lock:
        acct.disabled = False
        acct.disabled_reason = ""
        acct.cool_until = 0.0
        acct.consec_errors = 0
        acct.last_error = ""
    pool.save_state()
    return {"ok": True, "uid": uid}


def disable(cfg, uid, reason=""):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise AStudioNotFound("找不到 AStudio 账号：%s" % uid)
    with acct._lock:
        acct.disabled = True
        acct.disabled_reason = str(reason or "手动停用")[:200]
    with pool._lock:
        pool._prune_core_uid_locked(acct.uid, reason="disabled")
    pool.save_state()
    return {"ok": True, "uid": uid}


def remove(cfg, uid):
    return pool_for(cfg["accounts_dir"], trigger_auto=False).remove(uid)


def clear_cooldown(cfg, uid):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise AStudioNotFound("找不到 AStudio 账号：%s" % uid)
    with acct._lock:
        acct.cool_until = 0.0
        acct.model_cooldowns.clear()
        acct.consec_errors = 0
        acct.last_error = ""
    pool.save_state()
    return {"ok": True, "uid": uid}


def set_note(cfg, uid, note):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise AStudioNotFound("找不到 AStudio 账号：%s" % uid)
    with acct._lock:
        acct.note = str(note or "").strip()[:200]
    pool.save_state()
    return {"ok": True, "uid": uid, "note": acct.note}


def set_proxy_slot(cfg, uid, slot_id):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise AStudioNotFound("找不到 AStudio 账号：%s" % uid)
    slot = str(slot_id or "").strip()
    with acct._lock:
        acct.proxy_slot = slot
    save_auth(cfg["accounts_dir"], acct.to_auth_doc())
    with pool._lock:
        pool._resolve_proxy_urls_locked()
    return {"ok": True, "uid": uid, "proxy_slot": slot}


def batch_action(cfg, action, uids):
    act = str(action or "").strip().lower()
    targets = [str(u).strip() for u in (uids or ()) if str(u).strip()]
    if not targets:
        raise AStudioBadRequest("uids required")
    done = []
    failed = []
    for u in targets:
        try:
            if act == "enable":
                enable(cfg, u)
            elif act == "disable":
                disable(cfg, u, "批量停用")
            elif act in ("clear_cooldown", "clear-cooldown"):
                clear_cooldown(cfg, u)
            elif act == "checkin":
                checkin_account(cfg, u, force=False)
            elif act == "delete":
                remove(cfg, u)
            else:
                raise AStudioBadRequest("unknown batch action: %s" % act)
            done.append(u)
        except Exception as exc:
            failed.append({"uid": u, "error": str(exc)})
    invalidate_overview()
    return {"ok": True, "action": act, "done": done, "failed": failed}


# ---------------------------------------------------------------------------
# 多格式账号导入与导出（兼容号商 JSON / astron-session.json / 批量数组）
# ---------------------------------------------------------------------------


def _extract_import_entries(raw_entries):
    if isinstance(raw_entries, list):
        return raw_entries
    if isinstance(raw_entries, dict):
        for k in ("accounts", "items", "data", "list"):
            if isinstance(raw_entries.get(k), list):
                return raw_entries[k]
        return [raw_entries]
    if isinstance(raw_entries, str):
        text = raw_entries.strip()
        if not text:
            return []
        try:
            parsed = json.loads(text)
            return _extract_import_entries(parsed)
        except ValueError:
            # 支持多段 JSON 对象拼接或 NDJSON
            dec = json.JSONDecoder()
            idx = 0
            out = []
            while idx < len(text):
                while idx < len(text) and text[idx].isspace():
                    idx += 1
                if idx >= len(text):
                    break
                try:
                    obj, end = dec.raw_decode(text, idx)
                    out.append(obj)
                    idx = end
                except ValueError:
                    break
            if out:
                return out
            return [line.strip() for line in text.splitlines() if line.strip()]
    return []


def _normalize_import_item(item):
    """兼容号商 JSON（含 session 子对象）、astron-session.json 及 astudio-accounts/v1。"""
    if not isinstance(item, dict):
        return None, "条目必须是 JSON 对象", None, None

    sess = item.get("session") if isinstance(item.get("session"), dict) else {}
    src = sess if sess else item

    jwt = str(
        src.get("modelBearerToken") or src.get("jwt")
        or item.get("modelBearerToken") or item.get("jwt") or ""
    ).strip()
    sso = str(
        src.get("ssoSessionId") or src.get("sso_sessionid")
        or item.get("ssoSessionId") or item.get("sso_sessionid") or ""
    ).strip()
    tok = str(src.get("token") or item.get("token") or sso).strip()
    # 注意号商 JSON 顶层 token 可能是脱敏截断的 "5b2b92f0-29f…"，优先取 session 内完整值
    if tok.endswith("…") and sso and not sso.endswith("…"):
        tok = sso
    if not sso and tok and not tok.endswith("…"):
        sso = tok

    if not jwt and not sso and not tok:
        return None, "缺少 modelBearerToken 与 ssoSessionId/token", None, None

    raw_uid = (
        src.get("uid") or src.get("accountId") or src.get("account_id")
        or item.get("uid") or item.get("accountId") or item.get("account_id")
    )
    uid = _safe_uid(raw_uid) if raw_uid not in (None, "") else ""
    if not uid:
        seed = jwt or sso or tok
        uid = "as-" + hashlib.sha256(seed.encode("utf-8")).hexdigest()[:12]

    phone = str(
        src.get("mobile") or src.get("phone")
        or item.get("phone") or item.get("mobile") or ""
    ).strip()[:32]
    nickname = str(
        item.get("nickname") or src.get("nickname") or phone or uid
    ).strip() or uid
    proxy_slot = str(item.get("proxySlot") or src.get("proxySlot") or "").strip()
    logged_in_at = str(src.get("loggedInAt") or item.get("loggedInAt") or "").strip()

    auth = {
        "uid": uid,
        "accountId": str(src.get("accountId") or item.get("accountId") or uid).strip(),
        "phone": phone,
        "nickname": nickname,
        "token": tok,
        "ssoSessionId": sso,
        "modelBearerToken": jwt,
        "proxySlot": proxy_slot,
        "loggedInAt": logged_in_at,
        "updated_at": int(time.time()),
    }

    note = item.get("note") if "note" in item else src.get("note")
    note_val = str(note).strip()[:200] if note is not None else None

    initial_credits = None
    pts = item.get("points") if item.get("points") is not None else item.get("general_balance")
    spark_pts = item.get("spark_balance")
    if pts is not None or spark_pts is not None:
        initial_credits = {}
        try:
            if pts is not None:
                initial_credits["general_balance"] = float(pts)
            if spark_pts is not None:
                initial_credits["spark_balance"] = float(spark_pts)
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
    changed = []
    seen = set()

    for idx, item in enumerate(entries):
        auth, err, note_val, init_credits = _normalize_import_item(item)
        if err:
            raw_uid = str(item.get("uid") or item.get("accountId") or item.get("phone") or "") if isinstance(item, dict) else ""
            invalid.append({"index": idx, "uid": raw_uid or ("#%d" % (idx + 1)), "reason": err})
            continue
        uid = auth["uid"]
        nick = auth["nickname"]
        if uid in seen:
            skipped.append({"uid": uid, "nickname": nick, "reason": "批次内重复 UID"})
            continue
        seen.add(uid)
        existing = pool.get(uid)
        if existing is not None and not overwrite:
            skipped.append({"uid": uid, "nickname": nick, "reason": "已存在（未勾选覆盖）"})
            continue
        row = {"uid": uid, "nickname": nick}
        if not dry_run:
            if existing is not None and not auth.get("proxySlot") and existing.proxy_slot:
                auth["proxySlot"] = existing.proxy_slot
            saved = save_auth(cfg["accounts_dir"], auth)
            acct_obj = pool.add(saved, note=note_val, initial_credits=init_credits)
            changed.append(acct_obj)
        if existing is not None:
            updated.append(row)
        else:
            added.append(row)

    if not dry_run and (added or updated):
        invalidate_overview()
        if refresh and changed:
            threading.Thread(
                target=_refresh_accounts_parallel,
                args=(pool, list(changed), dict(cfg), 5, bool(cfg.get("auto_checkin", True))),
                daemon=True,
                name="astudio-import-refresh",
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
    wanted = {str(u).strip() for u in (uids or ()) if str(u).strip()} if uids else None
    items = []
    for a in pool.accounts:
        if wanted is not None and a.uid not in wanted:
            continue
        c = a.credits_cache or {}
        row = {
            "format": "astudio/v1",
            "uid": a.uid,
            "accountId": a.account_id,
            "nickname": a.nickname,
            "phone": a.phone,
            "general_balance": c.get("general_balance"),
            "spark_balance": c.get("spark_balance"),
            "expire_time": c.get("expire_time"),
            "proxySlot": a.proxy_slot,
            "note": a.note,
        }
        if include_secrets:
            row["ssoSessionId"] = a.sso_session_id
            row["token"] = a.token
            row["modelBearerToken"] = a.jwt
        items.append(row)
    return {
        "format": "astudio-accounts/v1",
        "exported_at": wb_time.iso_seconds(time.time()),
        "count": len(items),
        "accounts": items,
    }

# -*- coding: utf-8 -*-
"""Trae CN (字节跳动 TRAE) 原生出口薄层模块。

职责：
  - 将 Trae CN 账号池纳入 `workbuddy2api-hub` 统一管理（`realm = "trae"`）；
  - 复用 `wb_proxy` 三协议入口（Chat / Responses / Anthropic）、消息与工具前置归一化、
    `wb_upstream_pool` HTTP Keep-Alive 连接池、`wb_settings.proxy_slots` 每号独立出口代理、
    `wb_accounts` 核心工作集号池与单号会话上限、`wb_codearts_crypto` 纯标准库 P-256 签名
    以及 `wb_redis_state` 节点态无损持久化；
  - 传输层防风控：
      1) 默认强制走 `wb-tls-bridge` 的 `trae-aha`（TTNet/aha ClientHello）uTLS 指纹，
         桥接器不可用时 fail-closed 拒绝发裸 Python TLS 请求；
      2) 动态拉取官方最新版本接口（6 小时缓存，防版本漂移）；
      3) 严格复刻官方 36 项 `SOLOHeaders` 顺序、真实 `TraeCN` UA 与逻辑 `Referer`；
      4) 单号 60 秒滑动窗口 RPM 限流（默认 6 次/分）+ 遇 `4010` 立刻长冷却熔断，严防连轰伤号；
  - 协议层与自愈：
      1) 复用稳定 `session_id` 维持上游前缀缓存亲和；
      2) 自动拦截 `AdvisorTool` 防止 6.7x 隐形扣分，并将 `tools[].function.parameters` 序列化为字符串；
      3) `preflight()` 拦截流内首帧错误 + `1.5s` 首帧前 SSE 注释心跳防大上下文断流；
      4) 7 类错误分级：`4001/4011/4026` 绝不罚号，`4010` 30 分钟长冷却，`1005` 按模型 12 小时冷却；
      5) 支持 ECDSA P-256 `DeviceProof`（`\n` 分隔 + Unix 秒）自动续期与双档 `client_id` 探测；
  - 兼容号商 `AG格式/*.json`、`Cockpit格式/*.cockpit.json` 与 `trae-accounts/v1` 批量导入。
"""

from collections import deque
from contextlib import contextmanager
import datetime
import gzip
import hashlib
import json
import os
import re
import select
import socket
import struct
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import zlib
from concurrent.futures import ThreadPoolExecutor, as_completed

import wb_accounts
import wb_codearts_crypto
import wb_settings
import wb_time
import wb_upstream_pool

# ---------------------------------------------------------------------------
# 常量与默认配置
# ---------------------------------------------------------------------------

AGENT_HOST_DEFAULT = (
    os.environ.get("WB_TRAE_AGENT_HOST")
    or "https://api5-normal.mchost.guru"
).rstrip("/")

UG_HOST_DEFAULT = (
    os.environ.get("WB_TRAE_UG_HOST")
    or "https://api.trae.cn"
).rstrip("/")

OAUTH_HOST_DEFAULT = (
    os.environ.get("WB_TRAE_OAUTH_HOST")
    or "https://api.trae.com.cn"
).rstrip("/")

REFERER_BASE_CN = "https://trae-api-cn.mchost.guru"
APP_ID = "6eefa01c-1036-4c7e-9ca5-d891f63bfcd8"
CLIENT_ID_IDE = "ono9krqynydwx5"
CLIENT_ID_SOLO = "en1oxy7wnw8j9n"
IDE_VERSION_FALLBACK = "3.4.25"
IDE_VERSION_CODE = "20260924"
UA_SOLO_CN = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) TraeCN/1.107.1 Chrome/142.0.7444.235 "
    "Electron/39.2.7 Safari/537.36"
)
UA_UG_CN = "VSCode 1.107.1 (TRAE SOLO CN)"
TLS_PROFILE_TRAE = "trae-aha"

EP_VERSION = "/icube/api/v1/native/version/trae/cn/latest"
EP_CHAT = "/api/agent/v3/llm_utils_chat"
EP_SESSION_USAGE = "/api/v1/commercial/get_session_usage"
EP_MODELS = "/api/ide/v1/get_detail_param"
EP_ENT_USAGE = "/trae/api/v2/pay/ide_user_ent_usage"
EP_CHECKIN_STATUS = "/trae/api/v2/ug/checkin_credits/status"
EP_CHECKIN_CLAIM = "/trae/api/v2/ug/checkin_credits/claim"
EP_EXCHANGE_V3 = "/trae/api/v3/oauth/ExchangeToken"
EP_EXCHANGE_LEGACY = "/cloudide/api/v3/trae/oauth/ExchangeToken"

CONFIG_FILE = "trae-config.json"
SUBDIR = "trae"
STATE_FILE = "state.json"

CHAT_TIMEOUT = 180.0
FIRST_BYTE_TIMEOUT = 30.0
OPEN_BUDGET_SECONDS = 45.0
API_TIMEOUT = 20.0
BUSY_WAIT_SECONDS = 25.0
BUSY_POLL_INTERVAL = 0.25
OVERVIEW_CACHE_TTL = 3.0
VERSION_CACHE_TTL = 6 * 3600.0
MODELS_CACHE_TTL = 1800.0

ERR_THRESHOLD = 3
COOLDOWN_AUTH = 600.0
COOLDOWN_RISK_4010 = 1800.0      # 4010 access denied：立刻长冷却 30 分钟，防止连轰封号
COOLDOWN_PLAN = 43200.0          # 1005 权益不足：单模型冷却 12 小时
COOLDOWN_RATE = 60.0             # 4008 / 429：软冷却 60 秒
COOLDOWN_OVERLOAD = 15.0         # 5xx / 抖动：单模型冷却 15 秒
COOLDOWN_CHECKIN_9074_BASE = 60.0
MAX_OPEN_ATTEMPTS = 2
ERROR_BODY_MAX = 256 * 1024
DEFAULT_MAX_OUTPUT_TOKENS = 32768
CORE_POOL_SIZE_DEFAULT = 10
CORE_MAX_SESSIONS_DEFAULT = 3
CORE_SESSION_TTL_DEFAULT = 30
EXPIRING_WINDOW_DAYS_DEFAULT = 7.0
DEFAULT_MODEL = "deepseek-v4.1-flash"
CHECKIN_TZ = datetime.timezone(datetime.timedelta(hours=8))

DEFAULTS = {
    "enabled": False,
    "agent_host": AGENT_HOST_DEFAULT,
    "ug_host": UG_HOST_DEFAULT,
    "oauth_host": OAUTH_HOST_DEFAULT,
    "function": "solo_work_lite",
    "require_tls_bridge": True,
    "max_concurrent": 2,
    "max_rpm_per_account": 6,
    "busy_wait_seconds": BUSY_WAIT_SECONDS,
    "auto_checkin": True,
    "reserve_points": 0.0,
    "core_pool_size": CORE_POOL_SIZE_DEFAULT,
    "core_max_sessions": CORE_MAX_SESSIONS_DEFAULT,
    "core_session_ttl_minutes": CORE_SESSION_TTL_DEFAULT,
    "head_keepalive_seconds": 1.5,
    "cache_usage_lookup_timeout": 3.0,
}

# 2026-11-30 实测验证的 Trae CN 官方主力模型兜底表（动态拉取成功时会自动合入新模型）
BUILTIN_MODELS = (
    {"id": "deepseek-v4.1-flash", "name": "DeepSeek-V4.1-Flash", "context_window": 256000, "supports_reasoning": True},
    {"id": "DeepSeek-V4-Pro-Official", "name": "DeepSeek-V4-Pro", "context_window": 256000, "supports_reasoning": True},
    {"id": "glm-5.4", "name": "GLM-5.4", "context_window": 200000, "supports_reasoning": True},
    {"id": "glm-5.3", "name": "GLM-5.3", "context_window": 200000, "supports_reasoning": True},
    {"id": "glm-5.3-flash", "name": "GLM-5.3-Flash", "context_window": 200000, "supports_reasoning": True},
    {"id": "glm-5.3-flashx", "name": "GLM-5.3-FlashX", "context_window": 200000, "supports_reasoning": True},
    {"id": "kimi-k3.1-pro-highspeed", "name": "Kimi-K3.1-Pro-Highspeed", "context_window": 256000, "supports_reasoning": True},
    {"id": "kimi-k3.1-pro", "name": "Kimi-K3.1-Pro", "context_window": 256000, "supports_reasoning": True},
    {"id": "kimi-k3", "name": "Kimi-K3", "context_window": 256000, "supports_reasoning": True},
    {"id": "Doubao-Seed-2.1-Pro", "name": "Doubao-Seed-2.1-Pro", "context_window": 256000, "supports_reasoning": True},
    {"id": "Doubao-Seed-2.1-Turbo", "name": "Doubao-Seed-2.1-Turbo", "context_window": 256000, "supports_reasoning": True},
    {"id": "Doubao-Seed-Evolving", "name": "Doubao-Seed-Evolving", "context_window": 256000, "supports_reasoning": True},
    {"id": "minimax-m3.1-flash", "name": "MiniMax-M3.1-Flash", "context_window": 200000, "supports_reasoning": True},
    {"id": "minimax-m3", "name": "MiniMax-M3", "context_window": 200000, "supports_reasoning": True},
    {"id": "qwen4-max", "name": "Qwen4-Max", "context_window": 256000, "supports_reasoning": True},
    {"id": "qwen3.8-max", "name": "Qwen3.8-Max", "context_window": 256000, "supports_reasoning": True},
    {"id": "mimo-v2.6-pro", "name": "MiMo-V2.6-Pro", "context_window": 256000, "supports_reasoning": True},
    {"id": "mimo-v2.6-flash", "name": "MiMo-V2.6-Flash", "context_window": 256000, "supports_reasoning": True},
    {"id": "step-5-preview", "name": "Step-5-Preview", "context_window": 256000, "supports_reasoning": True},
)


# ---------------------------------------------------------------------------
# 异常体系（与 wb_astudio / wb_loomy / wb_proxy 对齐）
# ---------------------------------------------------------------------------


class TraeError(Exception):
    def __init__(self, message, status=502, code=""):
        super().__init__(str(message))
        self.status = int(status or 502)
        self.code = str(code or "")


class TraeBadRequest(TraeError):
    def __init__(self, message, code=""):
        super().__init__(message, status=400, code=code)


class TraeAuthError(TraeError):
    def __init__(self, message, status=401, code=""):
        super().__init__(message, status=status, code=code)


class TraeNotFound(TraeError):
    def __init__(self, message, code=""):
        super().__init__(message, status=404, code=code)


class TraeBusy(TraeError):
    def __init__(self, message, code="BUSY"):
        super().__init__(message, status=503, code=code)


class TraeUnavailable(TraeError):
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


def _clamped_int(val, default, lo, hi):
    if val is None or val == "":
        return default
    try:
        num = int(val)
    except (TypeError, ValueError):
        return default
    return max(lo, min(hi, num))


def _atomic_write_json(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".trae-", suffix=".tmp", dir=os.path.dirname(path))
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


def _jwt_expiry(token):
    parts = str(token or "").strip().split(".")
    if len(parts) != 3:
        return 0.0
    seg = parts[1]
    seg += "=" * ((4 - len(seg) % 4) % 4)
    try:
        import base64
        raw = base64.urlsafe_b64decode(seg.encode("ascii"))
        obj = json.loads(raw.decode("utf-8"))
        exp = float(obj.get("exp") or 0)
        return exp if exp > 0 else 0.0
    except Exception:
        return 0.0


def _normalize_ts(val):
    if val is None or val == "":
        return 0.0
    try:
        num = float(val)
    except (TypeError, ValueError):
        return 0.0
    if num <= 0:
        return 0.0
    return num / 1000.0 if num > 1e12 else num


def _decode_http_body(raw, content_encoding):
    enc = str(content_encoding or "").lower()
    if "gzip" in enc:
        try:
            return gzip.decompress(raw)
        except Exception:
            return raw
    if "deflate" in enc:
        try:
            return zlib.decompress(raw)
        except Exception:
            return raw
    return raw


def _seeded_stream(seed, salt, n):
    base = (str(salt) + ":" + str(seed)).encode("utf-8")
    out = bytearray()
    i = 0
    while len(out) < n:
        out.extend(hashlib.sha256(base + struct.pack(">I", i)).digest())
        i += 1
    return bytes(out[:n])


def derive_ug_identity(uid, seed=0):
    """按 uid + seed 确定性派生 UG（签到/积分）设备身份（trae-mate gen2 口径）。"""
    base = ("%s#%d" % (uid, int(seed))) if int(seed or 0) else str(uid)
    dv = _seeded_stream(base, "devid", 15)
    dev_id = "".join(str(b % 10) for b in dv)
    bs = bytearray(_seeded_stream(base, "market", 16))
    bs[6] = (bs[6] & 0x0F) | 0x40
    bs[8] = (bs[8] & 0x3F) | 0x80
    h = bs.hex()
    market_uid = "%s-%s-%s-%s-%s" % (h[:8], h[8:12], h[12:16], h[16:20], h[20:32])
    sess_id = _seeded_stream(base, "sess", 32).hex()[:64]
    return dev_id, market_uid, sess_id


def _stable_session_uuid(account_uid, session_key, model_id):
    if session_key:
        raw = "trae-sess:%s:%s:%s" % (account_uid or "", session_key, model_id or "")
        return str(uuid.UUID(hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]))
    return str(uuid.uuid4())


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


def _set_response_timeout(raw_resp, timeout):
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


def _wait_readable_without_poison(raw_resp, deadline):
    """等待响应流可读且绝不触发 SocketIO._timeout_occurred 永久毒化。

    Python 标准库 socket.SocketIO.readinto() 一旦捕获 socket.timeout 会永久置
    _timeout_occurred=True，导致后续即使恢复 300s 超时也永远抛出
    OSError('cannot read from timed out object')。
    因此这里使用非阻塞 peek(1) 检查 BufferedReader 已缓冲字节，再配合 select 等待。
    对单测假响应（无 fp/sock）直接返回 True，交由正常读取流程处理。
    """
    fp = getattr(raw_resp, "fp", None)
    raw_io = getattr(fp, "raw", None) if fp is not None else None
    sock = getattr(raw_io, "_sock", None) if raw_io is not None else None
    if fp is None or sock is None or not hasattr(fp, "peek") or not hasattr(sock, "setblocking"):
        return True
    try:
        if hasattr(sock, "pending") and sock.pending() > 0:
            return True
    except Exception:
        pass
    try:
        old_timeout = sock.gettimeout()
    except Exception:
        return True
    try:
        sock.setblocking(False)
        try:
            peeked = fp.peek(1)
            if peeked:
                return True
        except (BlockingIOError, InterruptedError):
            pass
    finally:
        try:
            sock.settimeout(old_timeout)
        except Exception:
            pass
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        return False
    try:
        readable, _, _ = select.select([sock], [], [], remaining)
        return bool(readable)
    except Exception:
        return True


# ---------------------------------------------------------------------------
# 配置读写
# ---------------------------------------------------------------------------


def _config_path(accounts_dir):
    return os.path.join(accounts_dir, CONFIG_FILE)


def load_config(accounts_dir):
    cfg = dict(DEFAULTS)
    cfg["accounts_dir"] = os.path.abspath(accounts_dir)
    raw = _read_json(_config_path(accounts_dir), {})
    if isinstance(raw, dict):
        for k in DEFAULTS:
            if k in raw and raw[k] is not None:
                cfg[k] = raw[k]
    cfg["enabled"] = bool(cfg.get("enabled"))
    cfg["agent_host"] = str(cfg.get("agent_host") or AGENT_HOST_DEFAULT).strip().rstrip("/")
    cfg["ug_host"] = str(cfg.get("ug_host") or UG_HOST_DEFAULT).strip().rstrip("/")
    cfg["oauth_host"] = str(cfg.get("oauth_host") or OAUTH_HOST_DEFAULT).strip().rstrip("/")
    cfg["function"] = str(cfg.get("function") or "solo_work_lite").strip() or "solo_work_lite"
    cfg["require_tls_bridge"] = bool(cfg.get("require_tls_bridge", True))
    cfg["max_concurrent"] = _clamped_int(cfg.get("max_concurrent"), 2, 1, 16)
    cfg["max_rpm_per_account"] = _clamped_int(cfg.get("max_rpm_per_account"), 6, 0, 60)
    cfg["busy_wait_seconds"] = max(1.0, min(120.0, float(cfg.get("busy_wait_seconds") or BUSY_WAIT_SECONDS)))
    cfg["auto_checkin"] = bool(cfg.get("auto_checkin", True))
    cfg["reserve_points"] = max(0.0, float(cfg.get("reserve_points") or 0.0))
    cfg["core_pool_size"] = _clamped_int(cfg.get("core_pool_size"), CORE_POOL_SIZE_DEFAULT, 0, 200)
    cfg["core_max_sessions"] = _clamped_int(cfg.get("core_max_sessions"), CORE_MAX_SESSIONS_DEFAULT, 0, 100)
    cfg["core_session_ttl_minutes"] = _clamped_int(cfg.get("core_session_ttl_minutes"), CORE_SESSION_TTL_DEFAULT, 1, 1440)
    try:
        hb = float(cfg.get("head_keepalive_seconds", 1.5))
    except (TypeError, ValueError):
        hb = 1.5
    cfg["head_keepalive_seconds"] = max(0.0, min(15.0, hb))
    try:
        ct = float(cfg.get("cache_usage_lookup_timeout", 3.0))
    except (TypeError, ValueError):
        ct = 3.0
    cfg["cache_usage_lookup_timeout"] = max(0.0, min(10.0, ct))
    return cfg


def save_config(accounts_dir, patch):
    if not isinstance(patch, dict):
        raise ValueError("trae config must be a JSON object")
    cur = load_config(accounts_dir)
    out = {k: cur[k] for k in DEFAULTS}
    for k in DEFAULTS:
        if k not in patch or patch[k] is None:
            continue
        val = patch[k]
        if k in ("enabled", "auto_checkin", "require_tls_bridge"):
            out[k] = bool(val)
        elif k in ("agent_host", "ug_host", "oauth_host", "function"):
            s = str(val).strip()
            if s:
                out[k] = s.rstrip("/") if k.endswith("_host") else s
        elif k in ("max_concurrent", "max_rpm_per_account", "core_pool_size",
                   "core_max_sessions", "core_session_ttl_minutes"):
            out[k] = int(val)
        elif k in ("busy_wait_seconds", "reserve_points", "head_keepalive_seconds",
                   "cache_usage_lookup_timeout"):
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
        "agent_host": cfg["agent_host"],
        "ug_host": cfg["ug_host"],
        "oauth_host": cfg["oauth_host"],
        "function": cfg["function"],
        "require_tls_bridge": cfg["require_tls_bridge"],
        "max_concurrent": cfg["max_concurrent"],
        "max_rpm_per_account": cfg["max_rpm_per_account"],
        "busy_wait_seconds": cfg["busy_wait_seconds"],
        "auto_checkin": cfg["auto_checkin"],
        "reserve_points": cfg["reserve_points"],
        "core_pool_size": cfg["core_pool_size"],
        "core_max_sessions": cfg["core_max_sessions"],
        "core_session_ttl_minutes": cfg["core_session_ttl_minutes"],
        "head_keepalive_seconds": cfg["head_keepalive_seconds"],
        "ide_version": _VERSION_CACHE.get("version") or IDE_VERSION_FALLBACK,
        "accounts_total": total,
        "accounts_ready": ready,
    }


# ---------------------------------------------------------------------------
# 官方版本动态拉取 + 严格顺序请求头 + 强制 TTNet uTLS 桥出站
# ---------------------------------------------------------------------------

_VERSION_LOCK = threading.Lock()
_VERSION_CACHE = {"version": IDE_VERSION_FALLBACK, "fetched_at": 0.0}


def _urlopen_trae(url, headers_pairs, body_bytes, timeout, cfg, proxy_url="", identity=""):
    """统一 Trae 出站：默认强制走 wb-tls-bridge 的 trae-aha TTNet uTLS 指纹。"""
    req = urllib.request.Request(
        url,
        data=body_bytes,
        method="POST" if body_bytes is not None else "GET",
    )
    req_bridge = bool((cfg or {}).get("require_tls_bridge", True))
    try:
        return wb_upstream_pool.urlopen(
            req,
            timeout=timeout,
            proxy=proxy_url or "",
            headers=headers_pairs,
            identity=identity or None,
            tls_profile=TLS_PROFILE_TRAE,
            require_bridge=req_bridge,
        )
    except wb_upstream_pool.TlsBridgeUnavailable as exc:
        raise TraeUnavailable(
            "Trae 强制 uTLS 指纹桥不可用（拒绝降级为裸 Python TLS 以保护账号）：%s" % exc,
            status=503,
            code="TLS_BRIDGE_REQUIRED",
        )


def _get_ide_version(cfg):
    now = time.time()
    with _VERSION_LOCK:
        if _VERSION_CACHE["fetched_at"] > 0 and (now - _VERSION_CACHE["fetched_at"]) < VERSION_CACHE_TTL:
            return _VERSION_CACHE["version"]
    ver = _VERSION_CACHE["version"]
    try:
        url = (cfg.get("ug_host") or UG_HOST_DEFAULT) + EP_VERSION
        headers = [
            ("Accept", "application/json"),
            ("User-Agent", UA_SOLO_CN),
            ("Accept-Encoding", "gzip, deflate"),
        ]
        resp = _urlopen_trae(url, headers, None, timeout=8.0, cfg=cfg, identity="trae:version")
        try:
            raw = _decode_http_body(resp.read(ERROR_BODY_MAX), resp.headers.get("Content-Encoding"))
        finally:
            try:
                resp.close()
            except Exception:
                pass
        doc = json.loads(raw.decode("utf-8", "replace"))
        v = doc["data"]["manifest"]["win32"]["versions"][0]["version"]
        if isinstance(v, str) and re.match(r"^\d+\.\d+\.\d+", v.strip()):
            ver = v.strip()
    except Exception:
        pass
    with _VERSION_LOCK:
        _VERSION_CACHE["version"] = ver
        _VERSION_CACHE["fetched_at"] = now
    return ver


def _solo_headers(acct, path, ide_ver, host="", content_length=None):
    """官方 Trae CN 抓包顺序 + 大小写 SOLOHeaders（6 项首字母大写 + 其余全小写）。

    对照 traework2api-panel/internal/upstream/order.go & wire.go 真机抓包：
      - 首字母大写仅限：Host / Connection / Content-Length / User-Agent / X-SS-DP / Referer；
      - User-Agent 必须保持首字母大写（小写 user-agent 在国内通道实测触发 4011）；
      - 其余头一律全小写，并严格按 aha/TTNet 抓包顺序排列。
    """
    trace_id = uuid.uuid4().hex
    span_id = uuid.uuid4().hex[:16]
    tt_head = uuid.uuid4().hex[:28] + "ffff"
    pairs = []
    if host:
        pairs.append(("Host", str(host)))
    pairs.append(("Connection", "keep-alive"))
    if content_length is not None:
        pairs.append(("Content-Length", str(int(content_length))))
    pairs.extend([
        ("accept-encoding", "gzip, deflate"),
        ("content-type", "application/json"),
        ("sec-fetch-dest", "empty"),
        ("sec-fetch-mode", "no-cors"),
        ("sec-fetch-site", "none"),
        ("User-Agent", UA_SOLO_CN),
        ("app-version", ide_ver),
        ("x-ahanet-timeout", "86400"),
        ("x-custom-trace-id", trace_id),
        ("authorization", "Cloud-IDE-JWT " + acct.access_token),
        ("traceparent", "00-%s-%s-01" % (trace_id, span_id)),
        ("x-agent-host-type", "0"),
        ("x-app-id", APP_ID),
        ("x-app-version", ide_ver),
        ("x-app-version-code", IDE_VERSION_CODE),
        ("x-bridge-transport", "aha"),
        ("x-device-brand", "83DG"),
        ("x-device-cpu", "Intel"),
    ])
    if acct.device_id:
        pairs.append(("x-device-id", acct.device_id))
    pairs.extend([
        ("x-device-type", "windows"),
        ("x-flow-traceparent", "04-%s-%s-01" % (trace_id, span_id)),
        ("x-harness", "1"),
        ("x-ide-token", acct.access_token),
        ("x-ide-version", ide_ver),
        ("x-ide-version-code", IDE_VERSION_CODE),
        ("x-ide-version-type", "stable"),
        ("x-lgw-req-sdk-type", "3"),
    ])
    if acct.machine_id:
        pairs.append(("x-machine-id", acct.machine_id))
    pairs.extend([
        ("x-os-version", "Windows 11 Pro"),
        ("package-type", "stable_cn"),
        ("x-request-id", "req_" + str(uuid.uuid4())),
        ("x-user-region", "CN"),
        ("x-lscbd-aid", "787976"),
        ("x-lscbd-platform", "windows"),
        ("accept", "*/*"),
        ("X-SS-DP", "787976"),
        ("x-tt-trace-id", "00-%s-%s-01" % (tt_head, tt_head[:16])),
        ("Referer", REFERER_BASE_CN + path),
    ])
    return pairs


def _ug_headers(acct, ide_ver, host="", content_length=None):
    """官方 Trae CN 签到/积分 UG 族请求头（客户端大小写与顺序对齐 + 确定性派生设备身份）。"""
    ug_dev, market_uid, sess_id = derive_ug_identity(acct.uid, acct.device_seed)
    pairs = []
    if host:
        pairs.append(("Host", str(host)))
    pairs.append(("Connection", "keep-alive"))
    if content_length is not None:
        pairs.append(("Content-Length", str(int(content_length))))
    pairs.extend([
        ("accept-encoding", "gzip, deflate"),
        ("content-type", "application/json"),
        ("sec-fetch-dest", "empty"),
        ("sec-fetch-mode", "no-cors"),
        ("sec-fetch-site", "none"),
        ("User-Agent", UA_UG_CN),
        ("app-version", ide_ver),
        ("authorization", "Cloud-IDE-JWT " + acct.access_token),
        ("x-device-id", ug_dev),
        ("x-lgw-req-sdk-type", "3"),
        ("x-market-client-id", "VSCode 1.107.1"),
        ("x-market-user-id", market_uid),
        ("vscode-sessionid", sess_id),
        ("package-type", "stable_cn"),
        ("x-request-id", str(uuid.uuid4())),
        ("x-user-region", "CN"),
        ("x-lscbd-aid", "787976"),
        ("x-lscbd-platform", "windows"),
        ("accept", "*/*"),
        ("x-tt-trace-id", "00-" + uuid.uuid4().hex[:16] + "-01"),
    ])
    return pairs


def _oauth_headers():
    return [
        ("Connection", "keep-alive"),
        ("accept-encoding", "gzip, deflate"),
        ("content-type", "application/json"),
        ("accept", "application/json"),
        ("User-Agent", UA_SOLO_CN),
    ]


def _with_wire_host_len(url, headers_pairs, body_bytes):
    """确保 Host / Connection / Content-Length 按客户端位置就位（Host → Connection → Content-Length）。"""
    host_val = None
    conn_val = None
    cl_val = None
    rest = []
    for k, v in headers_pairs:
        lk = str(k).strip().lower()
        if lk == "host":
            host_val = (k, v)
        elif lk == "connection":
            conn_val = (k, v)
        elif lk == "content-length":
            cl_val = (k, v)
        else:
            rest.append((k, v))
    prefix = []
    if host_val is not None:
        prefix.append(host_val)
    else:
        netloc = urllib.parse.urlsplit(url).netloc
        if "@" in netloc:
            netloc = netloc.rpartition("@")[2]
        if netloc:
            prefix.append(("Host", netloc))
    prefix.append(conn_val if conn_val is not None else ("Connection", "keep-alive"))
    if cl_val is not None:
        prefix.append(cl_val)
    elif body_bytes is not None:
        prefix.append(("Content-Length", str(len(body_bytes))))
    return prefix + rest


def _post_json_trae(url, headers_pairs, payload, cfg, acct=None, timeout=API_TIMEOUT):
    body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    wire_headers = _with_wire_host_len(url, headers_pairs, body)
    proxy_url = acct.proxy_url if acct is not None else ""
    identity = ("trae:%s" % acct.uid) if acct is not None else "trae:anon"
    try:
        resp = _urlopen_trae(
            url, wire_headers, body, timeout=timeout, cfg=cfg,
            proxy_url=proxy_url, identity=identity,
        )
        try:
            raw = _decode_http_body(resp.read(ERROR_BODY_MAX), resp.headers.get("Content-Encoding"))
        finally:
            try:
                resp.close()
            except Exception:
                pass
    except urllib.error.HTTPError as exc:
        err_raw = b""
        try:
            err_raw = _decode_http_body(exc.read(ERROR_BODY_MAX), exc.headers.get("Content-Encoding") if exc.headers else "")
        except Exception:
            pass
        text = err_raw.decode("utf-8", "replace")
        code, msg = _parse_error_envelope(text, exc.code)
        if exc.code == 401 or code in ("1001", "20101", "20403"):
            raise TraeAuthError(msg or ("HTTP %d" % exc.code), status=exc.code, code=code)
        raise TraeError(msg or ("HTTP %d" % exc.code), status=exc.code, code=code)
    except TraeError:
        raise
    except Exception as exc:
        raise TraeUnavailable("Trae 请求失败：%s" % exc, status=502)

    try:
        return json.loads(raw.decode("utf-8", "replace"))
    except ValueError as exc:
        raise TraeUnavailable("Trae 返回非 JSON：%s" % exc, status=502)


def _parse_error_envelope(text, status=502):
    code = ""
    msg = str(text or "").strip()[:300]
    try:
        obj = json.loads(text)
    except Exception:
        return code, msg
    if isinstance(obj, dict):
        meta_err = ((obj.get("ResponseMetadata") or {}).get("Error") or {})
        if isinstance(meta_err, dict) and (meta_err.get("Code") or meta_err.get("Message")):
            code = str(meta_err.get("Code") or "")
            data_err = ((meta_err.get("Data") or {}).get("__Message") or {}).get("error")
            msg = str(data_err or meta_err.get("Message") or msg)
            return code, msg
        if obj.get("code") is not None:
            code = str(obj.get("code"))
        if obj.get("message") or obj.get("msg"):
            msg = str(obj.get("message") or obj.get("msg"))
    return code, msg


# ---------------------------------------------------------------------------
# 7 类错误分类（4001/4011/4026 不罚号；4010 长冷却熔断）
# ---------------------------------------------------------------------------


def classify_error(code, message, status=502):
    """返回 (kind, http_status):
    kind in ('no_penalty', 'risk_4010', 'plan_limit', 'rate_limit', 'auth_dead', 'overload', 'client').
    """
    c_str = str(code or "").strip()
    try:
        c_int = int(c_str) if c_str.lstrip("-").isdigit() else 0
    except ValueError:
        c_int = 0
    low = str(message or "").lower()

    if c_int in (4001, 4011, 4026) or "model config is empty" in low or "context length" in low:
        return "no_penalty", 400
    if c_int == 4010 or ("access denied" in low and "try again later" in low):
        return "risk_4010", 429
    if c_int == 1005 or (c_int == 0 and "plan" in low and "upgrade" in low):
        return "plan_limit", 403
    if c_int in (4008, 429) or status == 429 or any(k in low for k in ("quota", "rate limit", "too many requests")):
        return "rate_limit", 429
    if c_int in (401, 1001, 20101, 20403) or status == 401:
        return "auth_dead", 401
    if status >= 500 or c_int >= 500 or any(k in low for k in ("timeout", "timed out", "overload", "bad gateway")):
        return "overload", 502
    if 400 <= status < 500:
        return "client", status
    return "overload", 502


# ---------------------------------------------------------------------------
# ECDSA P-256 DeviceProof 续期（复用 wb_codearts_crypto 纯标准库 P-256）
# ---------------------------------------------------------------------------


def build_device_proof_payload(acct, path, client_id, refresh_token, timestamp=None, nonce=None):
    """构造新版 ExchangeToken 的 DeviceInfo + DeviceProof（\n 分隔 + Unix 秒）。"""
    ts = int(timestamp) if timestamp is not None else int(time.time())
    nc = str(nonce or uuid.uuid4().hex)
    signing_input = "\n".join(["POST", path, client_id, refresh_token, str(ts), nc]).encode("utf-8")
    sig_b64 = wb_codearts_crypto.sign_es256_der_b64(acct.private_key_pem, signing_input)
    return {
        "DeviceInfo": {
            "DeviceId": acct.device_id,
            "MachineId": acct.machine_id,
            "DeviceType": "windows",
            "OsVersion": "Windows 11 Pro",
            "DeviceBrand": "83DG",
        },
        "DeviceProof": {
            "Signature": sig_b64,
            "Timestamp": ts,
            "Nonce": nc,
        },
    }


def refresh_account_token(acct, cfg):
    """使用 refresh_token (+ DeviceProof) 轮换刷新 AT，遇 10101 自动探测双档 client_id。"""
    if not acct.refresh_token:
        raise TraeAuthError("账号缺少 refresh_token，无法续期", status=401, code="no_refresh_token")

    oauth_host = (cfg.get("oauth_host") or OAUTH_HOST_DEFAULT).rstrip("/")
    use_v3 = bool(acct.private_key_pem and acct.device_id and acct.machine_id)
    path = EP_EXCHANGE_V3 if use_v3 else EP_EXCHANGE_LEGACY
    primary_cid = acct.client_id or CLIENT_ID_IDE
    alt_cid = CLIENT_ID_SOLO if primary_cid == CLIENT_ID_IDE else CLIENT_ID_IDE
    candidates = [primary_cid, alt_cid]

    last_exc = None
    for cid in candidates:
        body = {
            "ClientID": cid,
            "RefreshToken": acct.refresh_token,
            "ClientSecret": "-",
            "UserID": acct.uid,
        }
        if use_v3:
            body.update(build_device_proof_payload(acct, path, cid, acct.refresh_token))
        try:
            doc = _post_json_trae(oauth_host + path, _oauth_headers(), body, cfg, acct=acct, timeout=API_TIMEOUT)
        except TraeError as exc:
            last_exc = exc
            # 10101 表示 ClientID 档位不匹配（不会消耗 refresh_token），可安全试另一档
            if exc.code == "10101":
                continue
            raise
        res = doc.get("Result") if isinstance(doc, dict) else None
        if not isinstance(res, dict) or not res.get("Token"):
            raise TraeAuthError("ExchangeToken 响应缺少新 Token", status=401, code="empty_token")

        new_at = str(res["Token"]).strip()
        new_rt = str(res.get("RefreshToken") or acct.refresh_token).strip()
        exp = _normalize_ts(res.get("TokenExpireAt")) or _jwt_expiry(new_at)
        if exp <= 0 and res.get("TokenExpireDuration"):
            try:
                exp = time.time() + float(res["TokenExpireDuration"])
            except (TypeError, ValueError):
                pass
        with acct._lock:
            acct.access_token = new_at
            acct.refresh_token = new_rt
            acct.client_id = cid
            if exp > 0:
                acct.expires_at = exp
            acct.updated_at = int(time.time())
        save_auth(cfg["accounts_dir"], acct.to_auth_doc())
        return new_at

    if last_exc is not None:
        raise last_exc
    raise TraeAuthError("续期失败", status=401)


def ensure_fresh_token(acct, cfg, force=False, skew_seconds=3600):
    now = time.time()
    exp = acct.expires_at or _jwt_expiry(acct.access_token)
    if not force and acct.access_token and (exp <= 0 or exp - now > skew_seconds):
        return acct.access_token
    if not acct.refresh_token:
        if acct.access_token and (exp <= 0 or exp > now):
            return acct.access_token
        raise TraeAuthError("access_token 已过期且缺少 refresh_token", status=401, code="token_expired")
    with acct._refresh_lock:
        exp2 = acct.expires_at or _jwt_expiry(acct.access_token)
        if not force and acct.access_token and (exp2 <= 0 or exp2 - time.time() > skew_seconds):
            return acct.access_token
        return refresh_account_token(acct, cfg)


# ---------------------------------------------------------------------------
# Chat -> SOLO llm_utils_chat 薄层转换
# ---------------------------------------------------------------------------


def _is_advisor_tool_decl(tool_obj):
    if not isinstance(tool_obj, dict):
        return False
    ttype = str(tool_obj.get("type") or "").strip().lower()
    if ttype.startswith("advisor"):
        return True
    name = str(tool_obj.get("name") or "")
    fn = tool_obj.get("function")
    if isinstance(fn, dict) and fn.get("name"):
        name = str(fn.get("name"))
    compact = re.sub(r"[\s_-]+", "", name.strip().lower())
    return compact in ("advisortool", "advisor")


def build_chat_body(payload, session_key=None):
    """复用 wb_proxy 前置消息与工具归一化。"""
    if not isinstance(payload, dict):
        raise TraeBadRequest("request body must be a JSON object")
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
        "tools", "tool_choice", "stop", "enable_thinking",
    }
    body = {str(k): v for k, v in payload.items() if str(k) in allowed}
    body["model"] = str(payload.get("model") or DEFAULT_MODEL).strip() or DEFAULT_MODEL
    messages = payload.get("messages")
    if not isinstance(messages, list) or not messages:
        raise TraeBadRequest("messages must be a non-empty list")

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
        raise TraeBadRequest("messages must be a non-empty list")

    if "tools" in body and callable(normalize_tools):
        normalize_tools(body)
        if not body.get("tools"):
            body.pop("tools", None)
            body.pop("tool_choice", None)
    body["stream"] = True
    return body


def chat_to_solo_body(chat_body, model_id, function="solo_work_lite", session_id=None):
    """将标准 OpenAI Chat 请求体转换为 Trae `/api/agent/v3/llm_utils_chat` 载荷。"""
    out_msgs = []
    for m in (chat_body.get("messages") or ()):
        if not isinstance(m, dict):
            continue
        item = dict(m)
        role = str(item.get("role") or "user").strip().lower()
        item["role"] = role

        if role == "assistant" and isinstance(item.get("tool_calls"), list):
            kept_tcs = []
            for tc in item["tool_calls"]:
                if not isinstance(tc, dict):
                    continue
                tc_copy = dict(tc)
                if isinstance(tc_copy.get("function"), dict):
                    tc_copy["function_call"] = dict(tc_copy.pop("function"))
                fc = tc_copy.get("function_call")
                if isinstance(fc, dict) and str(fc.get("name") or "").strip():
                    kept_tcs.append(tc_copy)
            if kept_tcs:
                item["tool_calls"] = kept_tcs
            else:
                item.pop("tool_calls", None)

        if "content" in item and item["content"] is not None:
            content = item["content"]
            if isinstance(content, str):
                item["content"] = [{"type": "text", "text": content}]
            elif isinstance(content, list):
                kept_parts = []
                for p in content:
                    if isinstance(p, str):
                        kept_parts.append({"type": "text", "text": p})
                    elif isinstance(p, dict):
                        pt = str(p.get("type") or "").strip().lower()
                        if pt in ("text", "input_text", "output_text"):
                            kept_parts.append({"type": "text", "text": str(p.get("text") or "")})
                        elif pt == "image_url":
                            kept_parts.append(dict(p))
                if not kept_parts:
                    kept_parts.append({"type": "text", "text": "[非文本内容已省略]"})
                item["content"] = kept_parts
            else:
                item["content"] = [{"type": "text", "text": str(content)}]
        out_msgs.append(item)

    if not out_msgs:
        out_msgs.append({"role": "user", "content": [{"type": "text", "text": " "}]})

    body = {
        "function": str(function or "solo_work_lite"),
        "config_name": str(model_id),
        "model": str(model_id),
        "stream": True,
        "messages": out_msgs,
    }
    sid_str = str(session_id or "").strip()
    if sid_str:
        body["session_id"] = sid_str

    max_tok = chat_body.get("max_completion_tokens") or chat_body.get("max_tokens")
    if isinstance(max_tok, int) and max_tok > 0:
        body["max_tokens"] = min(max_tok, 128000)
    if isinstance(chat_body.get("temperature"), (int, float)):
        body["temperature"] = chat_body["temperature"]
    if isinstance(chat_body.get("top_p"), (int, float)):
        body["top_p"] = chat_body["top_p"]
    stop_val = chat_body.get("stop")
    if isinstance(stop_val, str) and stop_val:
        body["stop"] = [stop_val]
    elif isinstance(stop_val, list):
        stops = [str(x) for x in stop_val if isinstance(x, str) and x]
        if stops:
            body["stop"] = stops

    # tool_choice 归一化
    tc = chat_body.get("tool_choice")
    suppress_tools = False
    norm_choice = None
    if isinstance(tc, str):
        low_tc = tc.strip().lower()
        if low_tc == "none":
            suppress_tools = True
        elif low_tc in ("auto", "required"):
            norm_choice = low_tc
    elif isinstance(tc, dict):
        t = str(tc.get("type") or "").strip().lower()
        if t == "none":
            suppress_tools = True
        elif t in ("auto", "required"):
            norm_choice = t
        elif t == "function":
            fn = tc.get("function") if isinstance(tc.get("function"), dict) else {}
            nm = str(fn.get("name") or tc.get("name") or "").strip()
            norm_choice = nm or "auto"

    # tools 归一化：剔除 AdvisorTool，parameters 对象序列化为 JSON 字符串；
    # 若 tool_choice 点名了被剔除的工具，一并清除以免上游 4001。
    if not suppress_tools and isinstance(chat_body.get("tools"), list):
        norm_tools = []
        dropped_names = set()
        for t in chat_body["tools"]:
            if not isinstance(t, dict):
                continue
            if _is_advisor_tool_decl(t):
                for cand in (t.get("name"), (t.get("function") or {}).get("name") if isinstance(t.get("function"), dict) else None, t.get("type")):
                    if cand:
                        dropped_names.add(str(cand).strip().lower())
                dropped_names.add("advisortool")
                continue
            fn = t.get("function")
            if not isinstance(fn, dict) or not str(fn.get("name") or "").strip():
                for cand in (t.get("name"), t.get("type")):
                    if cand:
                        dropped_names.add(str(cand).strip().lower())
                continue
            fn_copy = dict(fn)
            params = fn_copy.get("parameters")
            if isinstance(params, dict):
                fn_copy["parameters"] = json.dumps(params, ensure_ascii=False, separators=(",", ":"))
            t_copy = dict(t)
            t_copy["function"] = fn_copy
            norm_tools.append(t_copy)
        if norm_tools:
            body["tools"] = norm_tools
            if norm_choice and norm_choice.strip().lower() not in dropped_names:
                body["tool_choice"] = norm_choice
    return body


# ---------------------------------------------------------------------------
# 账号对象与核心工作集号池（含单号 60s RPM 限流）
# ---------------------------------------------------------------------------


class TraeAccount:
    def __init__(self, auth_doc, state=None):
        self._lock = threading.Lock()
        self._refresh_lock = threading.Lock()
        self.uid = str(auth_doc.get("uid") or auth_doc.get("user_id") or "").strip()
        self.phone = str(auth_doc.get("phone") or "").strip()
        self.nickname = str(auth_doc.get("nickname") or self.phone or self.uid).strip() or self.uid
        self.domain = str(auth_doc.get("domain") or "trae.cn").strip()
        self.access_token = str(auth_doc.get("access_token") or auth_doc.get("accessToken") or "").strip()
        self.refresh_token = str(auth_doc.get("refresh_token") or auth_doc.get("refreshToken") or "").strip()
        self.expires_at = _normalize_ts(auth_doc.get("expires_at") or auth_doc.get("expires_at_ms")) or _jwt_expiry(self.access_token)
        self.device_id = str(auth_doc.get("device_id") or "").strip()
        self.machine_id = str(auth_doc.get("machine_id") or "").strip()
        kp = auth_doc.get("device_key_pair") if isinstance(auth_doc.get("device_key_pair"), dict) else {}
        self.private_key_pem = str(kp.get("private_key_pem") or auth_doc.get("device_key") or "").strip()
        self.public_key_pem = str(kp.get("public_key_pem") or "").strip()
        self.client_id = str(auth_doc.get("client_id") or "").strip()
        self.proxy_slot = str(auth_doc.get("proxySlot") or auth_doc.get("proxy_slot") or "").strip()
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
        self.checkin_cool_until = float(st.get("checkin_cool_until") or 0.0)
        self.checkin_9074_streak = int(st.get("checkin_9074_streak") or 0)
        self.device_seed = int(st.get("device_seed") or 0)
        self.credits_cache = dict(st.get("credits_cache") or {})
        self.in_flight = 0
        self.proxy_url = ""
        self._req_timestamps = deque()

    def to_auth_doc(self):
        return {
            "uid": self.uid,
            "phone": self.phone,
            "nickname": self.nickname,
            "domain": self.domain,
            "access_token": self.access_token,
            "refresh_token": self.refresh_token,
            "expires_at": int(self.expires_at) if self.expires_at > 0 else 0,
            "device_id": self.device_id,
            "machine_id": self.machine_id,
            "device_key_pair": {
                "private_key_pem": self.private_key_pem,
                "public_key_pem": self.public_key_pem,
            },
            "client_id": self.client_id,
            "proxySlot": self.proxy_slot,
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
            "checkin_cool_until": self.checkin_cool_until if self.checkin_cool_until > now else 0.0,
            "checkin_9074_streak": self.checkin_9074_streak,
            "device_seed": self.device_seed,
            "credits_cache": self.credits_cache,
        }

    def known_remain(self):
        c = self.credits_cache or {}
        val = c.get("total_balance")
        if val is None:
            return None
        try:
            return float(val)
        except (TypeError, ValueError):
            return None

    def next_expire_ts(self):
        c = self.credits_cache or {}
        return _normalize_ts(c.get("expire_time"))

    def healthy(self, now=None):
        t = time.time() if now is None else float(now)
        if self.disabled:
            return False
        if not self.access_token and not self.refresh_token:
            return False
        return self.cool_until <= t

    def is_model_cooling(self, model, now=None):
        t = time.time() if now is None else float(now)
        if self.cool_until > t:
            return True
        if model and self.model_cooldowns.get(str(model), 0.0) > t:
            return True
        return False

    def rpm_count(self, now=None):
        t = time.time() if now is None else float(now)
        cutoff = t - 60.0
        while self._req_timestamps and self._req_timestamps[0] < cutoff:
            self._req_timestamps.popleft()
        return len(self._req_timestamps)

    def rpm_available(self, max_rpm, now=None):
        lim = int(max_rpm or 0)
        if lim <= 0:
            return True
        return self.rpm_count(now) < lim

    def record_rpm_hit(self, now=None):
        t = time.time() if now is None else float(now)
        self.rpm_count(t)
        self._req_timestamps.append(t)

    def to_public_dict(self, cfg=None, active_sessions=0, max_sessions=0,
                       in_core=False, core_draining=False):
        now = time.time()
        c = self.credits_cache or {}
        max_conc = int((cfg or {}).get("max_concurrent") or 2)
        max_rpm = int((cfg or {}).get("max_rpm_per_account") or 0)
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
            "phone": self.phone,
            "nickname": self.nickname,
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
            "rpm_current": self.rpm_count(now),
            "max_rpm": max_rpm,
            "active_sessions": int(active_sessions or 0),
            "max_sessions": int(max_sessions or 0),
            "in_core": bool(in_core),
            "core_draining": bool(core_draining),
            "exclusive": False,
            "proxy_slot": self.proxy_slot,
            "total_balance": c.get("total_balance"),
            "total_amount": c.get("total_amount"),
            "consumed": c.get("consumed"),
            "packs": c.get("packs") or [],
            "expire_time": wb_time.iso_seconds(exp_ts) if exp_ts > 0 else None,
            "days_left": days_left,
            "at_exp": wb_time.iso_seconds(self.expires_at) if self.expires_at > 0 else None,
            "has_pem": bool(self.private_key_pem),
            "client_id": self.client_id or CLIENT_ID_IDE,
            "device_seed": self.device_seed,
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
    uid = _safe_uid(auth_doc.get("uid") or auth_doc.get("user_id"))
    if not uid:
        raise TraeBadRequest("missing uid / user_id")
    doc = dict(auth_doc)
    doc["uid"] = uid
    _atomic_write_json(_auth_path(accounts_dir, uid), doc)
    return doc


class TraePool:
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
            if not name.endswith(".json") or name == STATE_FILE or name.startswith("."):
                continue
            doc = _read_json(os.path.join(self.store_dir, name))
            if not isinstance(doc, dict):
                continue
            uid = _safe_uid(doc.get("uid") or doc.get("user_id") or os.path.splitext(name)[0])
            if not uid or uid in by_uid:
                continue
            doc["uid"] = uid
            acct = TraeAccount(doc, state=state_map.get(uid))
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
        uid = _safe_uid(auth_doc.get("uid") or auth_doc.get("user_id"))
        with self._lock:
            existing = self._by_uid.get(uid)
            if existing is not None:
                if auth_doc.get("access_token"):
                    existing.access_token = str(auth_doc["access_token"]).strip()
                if auth_doc.get("refresh_token"):
                    existing.refresh_token = str(auth_doc["refresh_token"]).strip()
                exp = _normalize_ts(auth_doc.get("expires_at") or auth_doc.get("expires_at_ms")) or _jwt_expiry(existing.access_token)
                if exp > 0:
                    existing.expires_at = exp
                if auth_doc.get("device_id"):
                    existing.device_id = str(auth_doc["device_id"]).strip()
                if auth_doc.get("machine_id"):
                    existing.machine_id = str(auth_doc["machine_id"]).strip()
                kp = auth_doc.get("device_key_pair") if isinstance(auth_doc.get("device_key_pair"), dict) else {}
                if kp.get("private_key_pem"):
                    existing.private_key_pem = str(kp["private_key_pem"]).strip()
                if kp.get("public_key_pem"):
                    existing.public_key_pem = str(kp["public_key_pem"]).strip()
                if auth_doc.get("client_id"):
                    existing.client_id = str(auth_doc["client_id"]).strip()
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
                acct = TraeAccount(auth_doc)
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
                raise TraeNotFound("找不到 Trae 账号：%s" % uid)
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

    def _reserve_blocked(self, acct, reserve=None):
        res = self._reserve_points if reserve is None else float(reserve or 0.0)
        pts = acct.known_remain()
        if pts is None:
            return False
        if res <= 0.0:
            return pts <= 0.0
        return pts <= res

    def _core_account_spec(self, acct, now=None):
        now = time.time() if now is None else float(now)
        rem = acct.known_remain()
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

    def _credit_sort_key(self, acct, now=None):
        spec = self._core_account_spec(acct, now=now)
        sk = spec["sort_key"]
        return (sk[0], sk[1], sk[2], sk[3], acct.in_flight, acct.last_used_at or 0.0, acct.uid)

    def _sync_core_slots_locked(self, slot_key, global_eligible, now):
        by_uid = {a.uid: a for a in global_eligible if a.uid}
        size = int(self._core_size or 0)
        if size <= 0:
            return [], set()
        prev_uids = list(self._core_slots.get(slot_key, ()))
        had_prev = bool(prev_uids)
        prev_set = set(prev_uids)

        specs = {uid: self._core_account_spec(acct, now=now) for uid, acct in by_uid.items()}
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
                            max_conc, max_rpm, reserve, now):
        return any(
            a.uid not in exclude
            and (allowed_accounts is None or a.uid in allowed_accounts)
            and a.healthy(now)
            and not a.is_model_cooling(model, now)
            and not self._reserve_blocked(a, reserve=reserve)
            and (a.in_flight >= max_conc or not a.rpm_available(max_rpm, now))
            for a in accounts
        )

    def _pick_core_locked(self, accounts, model, max_conc, max_rpm, reserve,
                          session_key, exclude, allowed_accounts,
                          inflight_keys, now):
        def _can_run(acct):
            return acct.in_flight < max_conc and acct.rpm_available(max_rpm, now)

        def _try_acquire(acct):
            if _can_run(acct):
                acct.in_flight += 1
                acct.record_rpm_hit(now)
                return True
            return False

        def _release_unused(acct):
            if acct.in_flight > 0:
                acct.in_flight -= 1
            if acct._req_timestamps:
                acct._req_timestamps.pop()

        global_base = [
            a for a in accounts
            if a.healthy(now) and not self._reserve_blocked(a, reserve=reserve)
        ]
        if not global_base:
            return None, False

        slot_key = ("trae", "", "")
        core_uids, draining_set = self._sync_core_slots_locked(slot_key, global_base, now)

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
        sort_fn = lambda a: self._credit_sort_key(a, now=now)

        # 0. 老会话续约检查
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
            runnable = sorted((a for a in eligible if _can_run(a)), key=sort_fn)
            if not session_key:
                for cand in runnable:
                    if _try_acquire(cand):
                        return cand, False
                return None, self._has_busy_candidate(
                    accounts, model, exclude, allowed_accounts, max_conc, max_rpm, reserve, now)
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
            return None, self._has_busy_candidate(
                accounts, model, exclude, allowed_accounts, max_conc, max_rpm, reserve, now)

        core_set = set(core_uids)
        runnable_core_accts = [eligible_by_uid[u] for u in scoped_core if _can_run(eligible_by_uid[u])]
        runnable_active = [a for a in runnable_core_accts if a.uid not in draining_set]
        runnable_draining = [a for a in runnable_core_accts if a.uid in draining_set]
        rotated_active = (
            runnable_active[self._core_cursor % len(runnable_active):]
            + runnable_active[:self._core_cursor % len(runnable_active)]
        ) if runnable_active else []
        rotated_draining = (
            runnable_draining[self._core_cursor % len(runnable_draining):]
            + runnable_draining[:self._core_cursor % len(runnable_draining)]
        ) if runnable_draining else []
        standbys = sorted(
            (a for a in eligible if a.uid not in core_set and _can_run(a)),
            key=sort_fn,
        )

        if not session_key:
            pool_no_key = rotated_active or rotated_draining
            rank_idx = {a.uid: idx for idx, a in enumerate(pool_no_key)}
            ordered_no_key = sorted(
                pool_no_key,
                key=lambda a: (a.in_flight, a.rpm_count(now), rank_idx.get(a.uid, 0), a.uid),
            ) + standbys
            for cand in ordered_no_key:
                if _try_acquire(cand):
                    if cand.uid in rank_idx and rotated_active:
                        self._core_cursor = (self._core_cursor + 1) % max(1, len(runnable_active))
                    return cand, False
            return None, self._has_busy_candidate(
                accounts, model, exclude, allowed_accounts, max_conc, max_rpm, reserve, now)

        # Level 1: active_core 均摊占槽
        if rotated_active:
            acct, _ = self._plan_and_commit_core(
                rotated_active, session_key, max_sessions, inflight_keys,
                now, allow_evict=False, try_acquire=_try_acquire,
                release_on_mismatch=_release_unused)
            if acct is not None:
                self._core_cursor = (self._core_cursor + 1) % max(1, len(runnable_active))
                return acct, False

        # Level 2: draining_core 复用
        if rotated_draining:
            acct, _ = self._plan_and_commit_core(
                rotated_draining, session_key, max_sessions, inflight_keys,
                now, allow_evict=False, try_acquire=_try_acquire,
                release_on_mismatch=_release_unused)
            if acct is not None:
                return acct, False

        # 核心号还有会话余量但瞬时并发/RPM 满，排队等待而非盲目扩容
        if scoped_core:
            core_counts = (
                self.affinity.primary_counts(scoped_core, now=now)
                if max_sessions > 0 else {}
            )
            if any(
                (not _can_run(eligible_by_uid[u]))
                and (max_sessions <= 0 or core_counts.get(u, 0) < max_sessions)
                for u in scoped_core
            ):
                return None, True

        # Level 3: 受控扩容备用号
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
                rem = extra.known_remain()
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
                key=lambda a: (counts.get(a.uid, 0), a.in_flight, a.rpm_count(now), sort_fn(a)),
            )
            for chosen in ordered:
                if _try_acquire(chosen):
                    self.affinity.bind(session_key, chosen.uid)
                    return chosen, False
        return None, self._has_busy_candidate(
            accounts, model, exclude, allowed_accounts, max_conc, max_rpm, reserve, now)

    def _pick_legacy_locked(self, accounts, model, max_conc, max_rpm, reserve,
                            session_key, exclude, allowed_accounts, now):
        if session_key:
            uid = self.affinity.get(session_key)
            if uid and uid not in exclude and (allowed_accounts is None or uid in allowed_accounts):
                acct = self._by_uid.get(uid)
                if (acct is not None and acct.healthy(now)
                        and not acct.is_model_cooling(model, now)
                        and not self._reserve_blocked(acct, reserve=reserve)):
                    if acct.in_flight < max_conc and acct.rpm_available(max_rpm, now):
                        acct.in_flight += 1
                        acct.record_rpm_hit(now)
                        return acct, False
                    # 瞬时并发满时短暂排队保持 KV-Cache 粘性；若单号 60s RPM 已触顶，则自动溢出至其他有余量账号
                    if acct.rpm_available(max_rpm, now):
                        return None, True

        eligible = [
            a for a in accounts
            if a.uid not in exclude
            and (allowed_accounts is None or a.uid in allowed_accounts)
            and a.healthy(now)
            and not a.is_model_cooling(model, now)
            and not self._reserve_blocked(a, reserve=reserve)
            and a.in_flight < max_conc
            and a.rpm_available(max_rpm, now)
        ]
        if eligible:
            eligible.sort(key=lambda a: (a.in_flight, a.rpm_count(now), self._credit_sort_key(a, now=now)))
            chosen = eligible[0]
            chosen.in_flight += 1
            chosen.record_rpm_hit(now)
            if session_key:
                self.affinity.bind(session_key, chosen.uid)
            return chosen, False
        return None, self._has_busy_candidate(
            accounts, model, exclude, allowed_accounts, max_conc, max_rpm, reserve, now)

    def acquire(self, cfg, model=None, session_key=None, exclude_uids=None,
                allowed_accounts=None, inflight_keys=None):
        exclude = set(exclude_uids or ())
        allowed = set(allowed_accounts) if allowed_accounts else None
        max_conc = int(cfg.get("max_concurrent") or 2)
        max_rpm = int(cfg.get("max_rpm_per_account") or 0)
        reserve = float(cfg.get("reserve_points") or 0.0)
        wait_limit = float(cfg.get("busy_wait_seconds") or BUSY_WAIT_SECONDS)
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
                        accounts, model, max_conc, max_rpm, reserve,
                        session_key, exclude, allowed, inflight_set, now)
                else:
                    chosen, busy_exists = self._pick_legacy_locked(
                        accounts, model, max_conc, max_rpm, reserve,
                        session_key, exclude, allowed, now)
                if chosen is not None:
                    chosen.last_used_at = now
                    return chosen

            if not busy_exists or time.monotonic() >= deadline:
                if busy_exists:
                    raise TraeBusy("Trae 账号池当前并发或单号频控已满，请稍后重试")
                raise TraeUnavailable("Trae 当前没有可用账号（请检查账号状态、积分或冷却）", status=503)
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
        t = time.time() if now is None else float(now)
        with self._lock:
            if int(self._core_size or 0) <= 0:
                return
            slot_key = ("trae", "", "")
            if self._core_slots.get(slot_key):
                return
            global_base = [
                a for a in self.accounts
                if a.healthy(t) and not self._reserve_blocked(a)
            ]
            if global_base:
                self._sync_core_slots_locked(slot_key, global_base, t)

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
            "size": size,
            "total": total,
            "ready": max(0, enabled - cooling),
            "cooling": cooling,
            "in_flight": in_flight,
            "sessions": sum(int(v) for v in counts.values()),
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
            valid_map = {a.uid: a for a in self.accounts if a.uid and not a.disabled}
            valid_uids = set(valid_map.keys())
        restored_bindings = self.affinity.import_state(
            snapshot.get("bindings"), valid_uids=valid_uids)
        restored_slots = 0
        raw_slots = snapshot.get("core_slots") or []
        with self._lock:
            size = int(self._core_size or 0)
            if size > 0 and isinstance(raw_slots, list) and raw_slots:
                merged = wb_accounts.merge_legacy_core_slots(
                    raw_slots,
                    base_key_fn=lambda _kp: ("trae", "", ""),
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
            pool = TraePool(key)
            _POOLS[key] = pool
        return pool


# ---------------------------------------------------------------------------
# SSE 流封装：SOLO SSE -> 标准 OpenAI Chat SSE（含 preflight + 1.5s 首帧心跳）
# ---------------------------------------------------------------------------


def _normalize_usage(raw_usage):
    if not isinstance(raw_usage, dict):
        return None
    u = dict(raw_usage)

    def _pick_int(keys):
        for k in keys:
            if k in u and u.get(k) is not None:
                try:
                    return int(u.get(k) or 0), True
                except (TypeError, ValueError):
                    return 0, True
        return 0, False

    pt, _ = _pick_int(("prompt_tokens", "input_token", "input_tokens"))
    ct, _ = _pick_int(("completion_tokens", "output_token", "output_tokens"))
    tot_v, has_tot = _pick_int(("total_tokens",))
    tot = tot_v if (has_tot and tot_v > 0) else (pt + ct)
    cached, has_cached = _pick_int((
        "cache_read_input_tokens", "cache_read_tokens",
        "cached_tokens", "prompt_cache_hit_tokens",
    ))
    if not has_cached and isinstance(u.get("prompt_tokens_details"), dict):
        ptd = u["prompt_tokens_details"]
        if "cached_tokens" in ptd and ptd.get("cached_tokens") is not None:
            try:
                cached, has_cached = int(ptd.get("cached_tokens") or 0), True
            except (TypeError, ValueError):
                cached, has_cached = 0, True
    cache_create, has_cache_create = _pick_int((
        "cache_creation_input_tokens", "cache_write_tokens",
        "prompt_cache_write_tokens",
    ))
    reasoning, has_reasoning = _pick_int(("reasoning_tokens",))
    if not has_reasoning and isinstance(u.get("completion_tokens_details"), dict):
        ctd = u["completion_tokens_details"]
        if "reasoning_tokens" in ctd and ctd.get("reasoning_tokens") is not None:
            try:
                reasoning, has_reasoning = int(ctd.get("reasoning_tokens") or 0), True
            except (TypeError, ValueError):
                reasoning, has_reasoning = 0, True
    out = {
        "prompt_tokens": pt,
        "completion_tokens": ct,
        "total_tokens": tot,
    }
    if has_cached or cached > 0:
        out["prompt_tokens_details"] = {"cached_tokens": cached}
        out["cached_tokens"] = cached
        out["prompt_cache_hit_tokens"] = cached
        out["cache_read_input_tokens"] = cached
    if has_cache_create or cache_create > 0:
        out["cache_creation_input_tokens"] = cache_create
        out["prompt_cache_write_tokens"] = cache_create
    if has_reasoning or reasoning > 0:
        out["completion_tokens_details"] = {"reasoning_tokens": reasoning}
    return out


def _parse_session_usage_bill(payload):
    """解析 /api/v1/commercial/get_session_usage 商业账单中的单轮 token 明细。

    严格避免将总计与 usage_group_details 重复相加；优先读外层 extra_info，
    缺失时才回退汇总 usage_group_details。
    """
    if not isinstance(payload, dict):
        return None
    code = payload.get("code")
    if code not in (None, 0, "0"):
        return None
    root = payload.get("data") if isinstance(payload.get("data"), dict) else payload
    group = root.get("user_usage_group_by_session")
    if not isinstance(group, dict):
        group = root if isinstance(root, dict) else {}

    def _extract_counters(obj):
        if not isinstance(obj, dict):
            return None
        src = obj.get("extra_info") if isinstance(obj.get("extra_info"), dict) else obj
        if not isinstance(src, dict):
            return None
        key_map = {
            "prompt_tokens": ("input_token", "input_tokens", "prompt_tokens", "inputToken", "promptTokens"),
            "completion_tokens": ("output_token", "output_tokens", "completion_tokens", "outputToken", "completionTokens"),
            "cached_tokens": ("cache_read_token", "cache_read_tokens", "cache_read_input_tokens", "cached_tokens", "cacheReadToken"),
            "cache_write_tokens": ("cache_write_token", "cache_write_tokens", "cache_creation_input_tokens", "cacheWriteToken"),
        }
        parsed = {}
        for dst, aliases in key_map.items():
            for alias in aliases:
                if alias in src and src.get(alias) is not None:
                    try:
                        val = int(src.get(alias))
                    except (TypeError, ValueError):
                        continue
                    if val >= 0:
                        parsed[dst] = val
                        break
        return parsed if parsed else None

    direct = _extract_counters(group)
    if direct and int(direct.get("prompt_tokens") or 0) > 0:
        return direct
    details = group.get("usage_group_details")
    if isinstance(details, list) and details:
        rows = [_extract_counters(item) for item in details]
        rows = [r for r in rows if r]
        if rows:
            common = set(rows[0].keys())
            for r in rows[1:]:
                common &= set(r.keys())
            if common:
                merged = {k: sum(int(r[k]) for r in rows) for k in common}
                if int(merged.get("prompt_tokens") or 0) > 0:
                    return merged
    return direct


def fetch_session_usage(acct, cfg, turn_id, timeout=3.0):
    """只读查询单轮商业账单（全程复用 _urlopen_trae / trae-aha uTLS 指纹桥 + Keep-Alive）。"""
    sid = str(turn_id or "").strip()
    if not sid or acct is None or not getattr(acct, "access_token", ""):
        return None
    agent_host = ((cfg or {}).get("agent_host") or AGENT_HOST_DEFAULT).rstrip("/")
    ide_ver = _get_ide_version(cfg)
    raw_bytes = json.dumps({"session_id": sid}, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    url = agent_host + EP_SESSION_USAGE
    netloc = urllib.parse.urlsplit(url).netloc
    headers = _solo_headers(acct, EP_SESSION_USAGE, ide_ver, host=netloc, content_length=len(raw_bytes))
    resp = _urlopen_trae(
        url,
        headers,
        raw_bytes,
        timeout=max(0.5, float(timeout or 3.0)),
        cfg=cfg,
        proxy_url=getattr(acct, "proxy_url", ""),
        identity="trae:%s" % getattr(acct, "uid", ""),
    )
    try:
        enc = resp.headers.get("Content-Encoding") if getattr(resp, "headers", None) else ""
        data = _decode_http_body(resp.read(ERROR_BODY_MAX), enc)
    finally:
        try:
            resp.close()
        except Exception:
            pass
    doc = json.loads(data.decode("utf-8", "replace")) if data else {}
    return _parse_session_usage_bill(doc)


def _enrich_usage_from_billing(usage, acct, cfg, turn_id):
    """SSE 缓存字段缺失或全 0 时，按单轮隔离 turn_id 补查商业账单回填真实 cached_tokens。

    守卫（对齐 Trae2api-cn v1.0.11）：
      1) 已有非零缓存读/写时不查；
      2) 必须精确校验 bill.prompt_tokens == usage.prompt_tokens 且 bill.completion_tokens == usage.completion_tokens；
      3) 校验 cached + cache_write <= prompt_tokens；
      4) 超时、异常或未匹配一律保留原 usage，绝不中断响应、绝不伪造计数。
    """
    if not isinstance(usage, dict) or not turn_id or acct is None or not isinstance(cfg, dict):
        return usage
    prompt_tokens = int(usage.get("prompt_tokens") or 0)
    completion_tokens = int(usage.get("completion_tokens") or 0)
    if prompt_tokens <= 0:
        return usage
    existing_cached = int(
        usage.get("cached_tokens")
        or usage.get("cache_read_input_tokens")
        or (usage.get("prompt_tokens_details") or {}).get("cached_tokens")
        or 0
    )
    existing_write = int(
        usage.get("cache_creation_input_tokens")
        or usage.get("prompt_cache_write_tokens")
        or 0
    )
    if existing_cached > 0 or existing_write > 0:
        return usage
    try:
        timeout = float(cfg.get("cache_usage_lookup_timeout", 3.0))
    except (TypeError, ValueError):
        timeout = 3.0
    timeout = max(0.0, min(10.0, timeout))
    if timeout <= 0:
        return usage

    deadline = time.monotonic() + timeout
    for delay in (0.0, 0.25, 0.75):
        remaining = deadline - time.monotonic()
        if remaining <= delay:
            break
        if delay > 0:
            time.sleep(delay)
        req_timeout = deadline - time.monotonic()
        if req_timeout <= 0.05:
            break
        try:
            bill = fetch_session_usage(acct, cfg, turn_id, timeout=req_timeout)
        except Exception:
            break
        if not isinstance(bill, dict):
            continue
        if bill.get("prompt_tokens") != prompt_tokens:
            continue
        if "completion_tokens" not in bill or bill.get("completion_tokens") != completion_tokens:
            continue
        if "cached_tokens" not in bill and "cache_write_tokens" not in bill:
            continue
        b_cached = int(bill.get("cached_tokens") or 0)
        b_write = int(bill.get("cache_write_tokens") or 0)
        if b_cached < 0 or b_write < 0 or (b_cached + b_write) > prompt_tokens:
            continue
        merged = dict(usage)
        if "cached_tokens" in bill:
            merged["cache_read_input_tokens"] = b_cached
            merged["cached_tokens"] = b_cached
            merged["prompt_cache_hit_tokens"] = b_cached
            merged["prompt_tokens_details"] = {"cached_tokens": b_cached}
        if "cache_write_tokens" in bill and (b_write > 0 or "cache_creation_input_tokens" in merged):
            merged["cache_creation_input_tokens"] = b_write
            merged["prompt_cache_write_tokens"] = b_write
        return merged
    return usage


class TraeStream:
    """将 Trae SOLO SSE 实时翻译为标准 OpenAI Chat SSE 字节流，无缝复用 wb_proxy 三协议。

    特性：
      - 支持 Content-Encoding: gzip / deflate 的零缓冲增量流式解压；
      - tool_calls 增量去重（防首帧 id/name 重发拼接成双倍名）+ 剔除空占位条目；
      - 无 event:done 提前 EOF 标 finish_reason="length"（不伪装 stop/tool_calls）；
      - preflight 短窗拦截首帧 error，超时后放行给 wb_proxy SSEHeartbeat 发 1.5s 真心跳；
      - event:done 时若 SSE 缓存明细缺失/为 0，按单轮 turn_id 补查商业账单回填真实 cached_tokens（零正文缓冲）；
      - 流中途遇 event:error 同步回调 pool.note_failure 给账号上冷却（如 4010 30m 熔断）。
    """

    def __init__(self, raw_resp, model_id, acct, pool, requested_model=None,
                 head_keepalive_seconds=1.5, cfg=None, usage_turn_id=""):
        self.raw = raw_resp
        self.model = str(requested_model or model_id)
        self.upstream_model = str(model_id)
        self.acct = acct
        self.pool = pool
        self._cfg = cfg
        self._usage_turn_id = str(usage_turn_id or "").strip()
        self.head_keepalive_seconds = max(0.0, float(head_keepalive_seconds or 0.0))
        self.chat_id = "chatcmpl-trae-" + uuid.uuid4().hex[:16]
        self.created = int(time.time())
        self.status = 200
        self.headers = {"Content-Type": "text/event-stream"}
        self._buf = deque()
        self._closed = False
        self._released = False
        self._preflight_done = False
        self._in_preflight = False
        self._penalized = False
        self._saw_done = False
        self._saw_tool_calls = False
        self._emitted_first_data = False
        self._usage = None
        self._finish_reason = "stop"
        self._cur_event = ""
        self._data_lines = []
        self._tool_idx_map = {}
        self._tc_seen = {}
        self._eof = False
        # 增量流式解压状态（gzip / deflate）
        enc = ""
        try:
            hdrs = getattr(raw_resp, "headers", None)
            if hdrs is not None:
                enc = str(hdrs.get("Content-Encoding") or "").strip().lower()
        except Exception:
            enc = ""
        self._content_encoding = enc
        self._decompressor = None
        if enc == "gzip":
            self._decompressor = zlib.decompressobj(16 + zlib.MAX_WBITS)
        elif enc == "deflate":
            self._decompressor = zlib.decompressobj()
        self._raw_line_buf = b""
        self._raw_eof = False

    def _make_chunk(self, delta=None, finish_reason=None, usage=None):
        obj = {
            "id": self.chat_id,
            "object": "chat.completion.chunk",
            "created": self.created,
            "model": self.model,
            "choices": [{
                "index": 0,
                "delta": delta if delta is not None else {},
                "finish_reason": finish_reason,
            }],
        }
        if usage is not None:
            obj["usage"] = usage
        return ("data: " + json.dumps(obj, ensure_ascii=False) + "\n\n").encode("utf-8")

    def _translate_tool_calls(self, raw_tcs):
        if not raw_tcs:
            return None
        arr = raw_tcs if isinstance(raw_tcs, list) else ([raw_tcs] if isinstance(raw_tcs, dict) else [])
        out = []
        for tc in arr:
            if not isinstance(tc, dict):
                continue
            raw_idx = tc.get("index")
            if isinstance(raw_idx, int):
                idx = raw_idx
            else:
                tid = str(tc.get("id") or "")
                idx = self._tool_idx_map.setdefault(tid or ("idx_%d" % len(self._tool_idx_map)), len(self._tool_idx_map))
            seen = self._tc_seen.setdefault(idx, {"id": "", "name": ""})
            fn = tc.get("function") if isinstance(tc.get("function"), dict) else (
                tc.get("function_call") if isinstance(tc.get("function_call"), dict) else {}
            )
            entry = {"index": idx}
            raw_id = str(tc.get("id") or "").strip()
            if raw_id and raw_id != seen["id"]:
                seen["id"] = raw_id
                entry["id"] = raw_id
            raw_type = str(tc.get("type") or "").strip()
            if raw_type:
                entry["type"] = raw_type
            elif "id" in entry:
                entry["type"] = "function"
            if fn:
                fn_clean = {}
                raw_name = str(fn.get("name") or "")
                if raw_name:
                    prev_name = seen["name"]
                    if not prev_name:
                        seen["name"] = raw_name
                        fn_clean["name"] = raw_name
                    elif raw_name == prev_name:
                        pass
                    elif raw_name.startswith(prev_name):
                        diff = raw_name[len(prev_name):]
                        seen["name"] = raw_name
                        if diff:
                            fn_clean["name"] = diff
                    else:
                        seen["name"] = prev_name + raw_name
                        fn_clean["name"] = raw_name
                raw_args = fn.get("arguments")
                if isinstance(raw_args, str) and raw_args:
                    fn_clean["arguments"] = raw_args
                elif raw_args is not None and not isinstance(raw_args, str):
                    s_args = str(raw_args)
                    if s_args:
                        fn_clean["arguments"] = s_args
                if fn_clean:
                    entry["function"] = fn_clean
            # 丢弃空占位条目（只剩 index 无 function/id/type）：严格客户端见无 function 会判整帧非法
            if "function" in entry or "id" in entry or "type" in entry:
                out.append(entry)
        return out or None

    def _note_midstream_error(self, code, msg):
        """流中途收到 event:error 时同步给账号池上冷却（preflight 阶段交由 open_chat 处理，不重复罚）。"""
        if self._in_preflight or self._penalized or self.pool is None or self.acct is None:
            return
        self._penalized = True
        if not hasattr(self.pool, "note_failure"):
            return
        kind, http_st = classify_error(code, msg, status=502)
        if kind == "no_penalty":
            return
        if kind == "auth_dead":
            fatal = str(code) in ("20101", "20403", "no_refresh_token", "token_expired")
            self.pool.note_failure(self.acct, msg, cooldown=COOLDOWN_AUTH, disable=fatal)
        elif kind == "risk_4010":
            self.pool.note_failure(self.acct, "流中触发 4010 频控，已长冷却 30m: %s" % msg, cooldown=COOLDOWN_RISK_4010)
        elif kind == "plan_limit":
            self.pool.note_failure(self.acct, msg, cooldown=COOLDOWN_PLAN, model=self.upstream_model)
        elif kind == "rate_limit":
            self.pool.note_failure(self.acct, msg, cooldown=COOLDOWN_RATE)
        else:
            self.pool.note_failure(self.acct, msg, cooldown=COOLDOWN_OVERLOAD, model=self.upstream_model)

    def _dispatch_event(self, ev_name, data_str):
        if not ev_name:
            return
        try:
            obj = json.loads(data_str) if data_str else {}
        except ValueError:
            return
        if not isinstance(obj, dict):
            return

        if ev_name == "error":
            code = str(obj.get("code") or "")
            msg = str(obj.get("message") or obj.get("msg") or "Trae stream error")
            self._note_midstream_error(code, msg)
            kind, http_st = classify_error(code, msg, status=502)
            if kind == "no_penalty":
                raise TraeBadRequest(msg, code=code)
            if kind == "auth_dead":
                raise TraeAuthError(msg, status=401, code=code)
            raise TraeError(msg, status=http_st, code=code)

        if ev_name == "output":
            delta = {}
            if obj.get("reasoning_content"):
                delta["reasoning_content"] = str(obj["reasoning_content"])
            if obj.get("response"):
                delta["content"] = str(obj["response"])
            tcs = self._translate_tool_calls(obj.get("tool_calls"))
            if tcs:
                self._saw_tool_calls = True
                delta["tool_calls"] = tcs
            if delta:
                self._emitted_first_data = True
                self._buf.append(self._make_chunk(delta=delta))
            return

        if ev_name == "token_usage":
            self._usage = _normalize_usage(obj)
            return

        if ev_name == "done":
            self._saw_done = True
            fr = str(obj.get("finish_reason") or "").strip()
            if fr:
                self._finish_reason = fr
            if self._saw_tool_calls and self._finish_reason in ("", "stop"):
                self._finish_reason = "tool_calls"
            if self._usage and self._usage_turn_id:
                self._usage = _enrich_usage_from_billing(
                    self._usage, self.acct, self._cfg, self._usage_turn_id
                )
            self._buf.append(self._make_chunk(delta={}, finish_reason=self._finish_reason, usage=self._usage))
            self._buf.append(b"data: [DONE]\n\n")
            self._eof = True

    def _read_compressed_line(self):
        """零缓冲增量解压 gzip / deflate SSE 流并逐行切分。"""
        while True:
            nl = self._raw_line_buf.find(b"\n")
            if nl >= 0:
                line = self._raw_line_buf[:nl + 1]
                self._raw_line_buf = self._raw_line_buf[nl + 1:]
                return line
            if self._raw_eof:
                if self._raw_line_buf:
                    line = self._raw_line_buf
                    self._raw_line_buf = b""
                    return line
                return b""
            reader = getattr(self.raw, "read1", None) or self.raw.read
            chunk = reader(8192)
            if not chunk:
                self._raw_eof = True
                try:
                    tail = self._decompressor.flush()
                    if tail:
                        self._raw_line_buf += tail
                except Exception:
                    pass
                continue
            try:
                dec = self._decompressor.decompress(chunk)
            except zlib.error:
                if self._content_encoding == "deflate":
                    # 兼容无 zlib 头部的 raw deflate
                    self._decompressor = zlib.decompressobj(-zlib.MAX_WBITS)
                    dec = self._decompressor.decompress(chunk)
                else:
                    raise
            if dec:
                self._raw_line_buf += dec

    def _read_next_line(self):
        if self._decompressor is not None:
            raw_ln = self._read_compressed_line()
        else:
            raw_ln = self.raw.readline()
        if not raw_ln:
            self._eof = True
            return None
        return raw_ln.decode("utf-8", "replace").rstrip("\r\n")

    def _pump_one_event(self):
        while not self._eof and not self._buf:
            ln = self._read_next_line()
            if ln is None:
                if self._cur_event:
                    ev = self._cur_event
                    ds = "\n".join(self._data_lines)
                    self._cur_event = ""
                    self._data_lines = []
                    self._dispatch_event(ev, ds)
                if not self._buf and not self._saw_done:
                    if self._emitted_first_data:
                        # 提前断流（未见 event:done）：诚实报 length 截断，绝不伪装成正常 stop/tool_calls
                        self._buf.append(self._make_chunk(delta={}, finish_reason="length", usage=self._usage))
                        self._buf.append(b"data: [DONE]\n\n")
                break
            if ln == "":
                if self._cur_event:
                    ev = self._cur_event
                    ds = "\n".join(self._data_lines)
                    self._cur_event = ""
                    self._data_lines = []
                    self._dispatch_event(ev, ds)
                continue
            if ln.startswith("event:"):
                self._cur_event = ln[6:].strip()
            elif ln.startswith("data:"):
                self._data_lines.append(ln[5:].strip())

    def _wait_preflight_readable(self, deadline):
        if b"\n" in self._raw_line_buf or self._raw_eof:
            return True
        return _wait_readable_without_poison(self.raw, deadline)

    def preflight(self):
        """预检首帧：短窗拦截 HTTP 200 内嵌的 event:error；大上下文思考期超时后立即放行给 SSEHeartbeat。"""
        if self._preflight_done:
            return
        self._preflight_done = True
        self._in_preflight = True
        preflight_wait = min(max(0.5, self.head_keepalive_seconds), 5.0) if self.head_keepalive_seconds > 0 else 0.0
        deadline = (time.monotonic() + preflight_wait) if preflight_wait > 0 else None
        try:
            seen_meta = False
            while not self._eof and not self._buf:
                if deadline is not None and not self._wait_preflight_readable(deadline):
                    # 首帧预填充等待超过 head_keepalive_seconds：零毒化放行，让 wb_proxy 立刻提交 200 并启动 1.5s 真心跳
                    return
                try:
                    ln = self._read_next_line()
                except (socket.timeout, TimeoutError):
                    return
                if ln is None:
                    raise TraeUnavailable("Trae 上游返回空流", status=502, code="EMPTY_STREAM")
                if ln == "":
                    if self._cur_event:
                        ev = self._cur_event
                        ds = "\n".join(self._data_lines)
                        self._cur_event = ""
                        self._data_lines = []
                        if ev in ("metadata", "timing_cost"):
                            seen_meta = True
                            continue
                        self._dispatch_event(ev, ds)
                        if self._buf:
                            break
                    continue
                if ln.startswith("event:"):
                    self._cur_event = ln[6:].strip()
                elif ln.startswith("data:"):
                    self._data_lines.append(ln[5:].strip())
            if not self._buf and not seen_meta:
                raise TraeUnavailable("Trae 上游返回空流", status=502, code="EMPTY_STREAM")
        except Exception:
            self.close()
            raise
        finally:
            self._in_preflight = False
            if not self._closed:
                _set_response_timeout(self.raw, CHAT_TIMEOUT)

    def __iter__(self):
        return self

    def __next__(self):
        if self._closed:
            raise StopIteration
        if not self._buf and not self._eof:
            self._pump_one_event()
        if self._buf:
            return self._buf.popleft()
        self.close()
        raise StopIteration

    def readline(self):
        try:
            return self.__next__()
        except StopIteration:
            return b""

    def read(self, n=-1):
        chunks = list(self)
        return b"".join(chunks)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    def close(self):
        if self._closed:
            return
        self._closed = True
        try:
            if self.raw is not None:
                self.raw.close()
        except Exception:
            pass
        if not self._released:
            self._released = True
            self.pool.release(self.acct)


# ---------------------------------------------------------------------------
# 对话入口（含 401 自动续期重放 + 7 类错误分级）
# ---------------------------------------------------------------------------


def _open_solo_http(acct, cfg, solo_body, timeout=FIRST_BYTE_TIMEOUT):
    agent_host = (cfg.get("agent_host") or AGENT_HOST_DEFAULT).rstrip("/")
    ide_ver = _get_ide_version(cfg)
    raw_bytes = json.dumps(solo_body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    url = agent_host + EP_CHAT
    netloc = urllib.parse.urlsplit(url).netloc
    headers = _solo_headers(acct, EP_CHAT, ide_ver, host=netloc, content_length=len(raw_bytes))
    try:
        return _urlopen_trae(
            url,
            headers,
            raw_bytes,
            timeout=timeout,
            cfg=cfg,
            proxy_url=acct.proxy_url,
            identity="trae:%s" % acct.uid,
        )
    except urllib.error.HTTPError as exc:
        err_raw = b""
        try:
            err_raw = _decode_http_body(exc.read(ERROR_BODY_MAX), exc.headers.get("Content-Encoding") if exc.headers else "")
        except Exception:
            pass
        text = err_raw.decode("utf-8", "replace")
        code, msg = _parse_error_envelope(text, exc.code)
        kind, http_st = classify_error(code, msg, status=exc.code)
        if kind == "no_penalty":
            raise TraeBadRequest(msg or ("HTTP %d" % exc.code), code=code)
        if kind == "auth_dead":
            raise TraeAuthError(msg or ("HTTP %d" % exc.code), status=401, code=code)
        raise TraeError(msg or ("HTTP %d" % exc.code), status=http_st, code=code)


def open_chat(cfg, chat_body, session_key=None, allowed_accounts=None, inflight_keys=None):
    """选号并打开 Trae SOLO 流（强制 TTNet uTLS 桥 + 单号 RPM 限流 + 401 自动续期 + 4010 熔断）。"""
    if not configured_config(cfg):
        raise TraeBadRequest("Trae 出口未启用：请到设置页打开「启用 Trae 出口」。")

    requested_model = str(chat_body.get("model") or DEFAULT_MODEL).strip() or DEFAULT_MODEL
    func_name = str(cfg.get("function") or "solo_work_lite")
    head_hb = float(cfg.get("head_keepalive_seconds", 1.5))
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)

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
                cfg, model=requested_model, session_key=session_key,
                exclude_uids=tried, allowed_accounts=allowed_accounts,
                inflight_keys=inflight_keys,
            )
            tried.add(acct.uid)
            stream = None
            try:
                ensure_fresh_token(acct, cfg, force=False)
                # llm_utils_chat 的商业账单按 session_id 汇总；每轮请求用独立 UUID 隔离账单，
                # 账号级会话粘性仍由 pool.acquire(..., session_key=session_key) 保障。
                turn_id = str(uuid.uuid4())
                solo_body = chat_to_solo_body(chat_body, requested_model, function=func_name, session_id=turn_id)

                try:
                    raw_r = _open_solo_http(acct, cfg, solo_body, timeout=attempt_timeout)
                except TraeAuthError:
                    ensure_fresh_token(acct, cfg, force=True)
                    raw_r = _open_solo_http(acct, cfg, solo_body, timeout=attempt_timeout)

                stream = TraeStream(
                    raw_r, requested_model, acct, pool,
                    requested_model=requested_model,
                    head_keepalive_seconds=head_hb,
                    cfg=cfg,
                    usage_turn_id=turn_id,
                )
                stream.preflight()
                _set_response_timeout(stream.raw, CHAT_TIMEOUT)
                pool.note_success(acct)
                return stream, acct, requested_model

            except TraeBadRequest:
                if stream is not None:
                    stream.close()
                else:
                    pool.release(acct)
                raise
            except TraeAuthError as exc:
                if stream is not None:
                    stream.close()
                else:
                    pool.release(acct)
                fatal = exc.code in ("20101", "20403", "no_refresh_token", "token_expired")
                pool.note_failure(acct, str(exc), cooldown=COOLDOWN_AUTH, disable=fatal)
                last_exc = exc
            except TraeError as exc:
                if stream is not None:
                    stream.close()
                else:
                    pool.release(acct)
                kind, _ = classify_error(exc.code, str(exc), status=exc.status)
                if kind == "no_penalty":
                    raise TraeBadRequest(str(exc), code=exc.code)
                if kind == "risk_4010":
                    pool.note_failure(acct, "触发 4010 频控，已长冷却 30m: %s" % exc, cooldown=COOLDOWN_RISK_4010)
                elif kind == "plan_limit":
                    pool.note_failure(acct, str(exc), cooldown=COOLDOWN_PLAN, model=requested_model)
                elif kind == "rate_limit":
                    pool.note_failure(acct, str(exc), cooldown=COOLDOWN_RATE)
                else:
                    pool.note_failure(acct, str(exc), cooldown=COOLDOWN_OVERLOAD, model=requested_model)
                last_exc = exc
            except Exception as exc:
                if stream is not None:
                    stream.close()
                else:
                    pool.release(acct)
                pool.note_failure(acct, str(exc), cooldown=COOLDOWN_OVERLOAD, model=requested_model)
                last_exc = TraeUnavailable(str(exc), status=502)

    if last_exc is not None:
        raise last_exc
    raise TraeUnavailable("Trae 暂无可用账号", status=503)


# ---------------------------------------------------------------------------
# 积分查询、每日签到（含 9074 退避与换指纹）与保活
# ---------------------------------------------------------------------------


def fetch_quota(acct, cfg):
    ide_ver = _get_ide_version(cfg)
    ug_host = (cfg.get("ug_host") or UG_HOST_DEFAULT).rstrip("/")
    doc = _post_json_trae(
        ug_host + EP_ENT_USAGE,
        _ug_headers(acct, ide_ver),
        {"require_usage": True, "req_source": 1, "full_data": True},
        cfg, acct=acct, timeout=API_TIMEOUT,
    )
    packs_raw = doc.get("user_entitlement_pack_list") or []
    if not isinstance(packs_raw, list) or not packs_raw:
        raise TraeUnavailable("Trae 权益包列表为空（接口异常，保留上次积分）", status=502)
    now = time.time()
    packs = []
    earliest_exp = 0.0
    for p in packs_raw:
        if not isinstance(p, dict):
            continue
        base = p.get("entitlement_base_info") or {}
        q = base.get("quota") or {}
        u = p.get("usage") or {}
        lim = q.get("credits_limit")
        if lim is None or float(lim or 0) <= 0:
            continue
        end_ts = _normalize_ts(base.get("end_time"))
        used = float(u.get("credits_used") or u.get("credits_amount") or 0.0)
        rem = max(0.0, float(lim) - used)
        packs.append({
            "pack": str(base.get("product_name") or base.get("pack_name") or ("type_%s" % base.get("product_type"))),
            "credits_limit": float(lim),
            "used": round(used, 2),
            "remain": round(rem, 2),
            "expire_time": int(end_ts) if end_ts > 0 else 0,
        })
        if end_ts > now and rem > 0 and (earliest_exp == 0 or end_ts < earliest_exp):
            earliest_exp = end_ts
    usage_sum = doc.get("usage_summary") if isinstance(doc.get("usage_summary"), dict) else {}
    snap = {
        "total_balance": round(float(doc.get("total_balance") or 0.0), 2),
        "total_amount": round(float(usage_sum.get("total_amount") or sum(x["credits_limit"] for x in packs)), 2),
        "consumed": round(float(usage_sum.get("consumed_amount") or 0.0), 2),
        "packs": packs,
        "expire_time": int(earliest_exp) if earliest_exp > 0 else 0,
        "fetched_at": now,
    }
    with acct._lock:
        acct.credits_cache = snap
    return snap


def checkin_account(cfg, uid, force=False):
    """执行 Trae CN 每日签到（含 9074 指数退避，自动错峰保号）。"""
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise TraeNotFound("找不到 Trae 账号：%s" % uid)
    now = time.time()
    today = _checkin_day(now)
    if not force and acct.checkin_cool_until > now:
        wait_s = int(acct.checkin_cool_until - now)
        return {"ok": False, "uid": uid, "rate_limited": True, "message": "签到 9074 冷却中，剩余 %ds" % wait_s}

    ensure_fresh_token(acct, cfg, force=False)
    ide_ver = _get_ide_version(cfg)
    ug_host = (cfg.get("ug_host") or UG_HOST_DEFAULT).rstrip("/")

    st_doc = _post_json_trae(
        ug_host + EP_CHECKIN_STATUS, _ug_headers(acct, ide_ver),
        {"req_source": 1}, cfg, acct=acct, timeout=API_TIMEOUT,
    )
    st_code = int(st_doc.get("code") or 0)
    if st_code == 9074:
        return {"ok": False, "uid": uid, "rate_limited": True, "message": "签到状态 9074 限流（内存跳过，未持久化）"}
    if st_code != 0:
        raise TraeError(str(st_doc.get("message") or st_doc.get("msg") or ("code=%d" % st_code)), status=502, code=str(st_code))

    already = bool(st_doc.get("checked_in"))
    if not already and st_doc.get("enable", True):
        cl_doc = _post_json_trae(
            ug_host + EP_CHECKIN_CLAIM, _ug_headers(acct, ide_ver),
            {"req_source": 1}, cfg, acct=acct, timeout=API_TIMEOUT,
        )
        cl_code = int(cl_doc.get("code") or 0)
        if cl_code == 9074:
            with acct._lock:
                acct.checkin_9074_streak = min(3, acct.checkin_9074_streak + 1)
                backoff = min(3600.0, COOLDOWN_CHECKIN_9074_BASE * (2 ** acct.checkin_9074_streak))
                acct.checkin_cool_until = time.time() + backoff
            pool.save_state()
            return {"ok": False, "uid": uid, "rate_limited": True, "message": "签到 9074 限流，退避 %ds（可点「换指纹」脱钩）" % int(backoff)}
        if cl_code == 9095:
            # 9095 为设备维度「今日已签到」：复核账号真实 status，避免把别的号签过误记为本号已签
            re_doc = _post_json_trae(
                ug_host + EP_CHECKIN_STATUS, _ug_headers(acct, ide_ver),
                {"req_source": 1}, cfg, acct=acct, timeout=API_TIMEOUT,
            )
            if not bool(re_doc.get("checked_in")):
                return {
                    "ok": False,
                    "uid": uid,
                    "device_already_checked_in": True,
                    "message": "签到返回 9095（当前设备指纹今日已签，但该账号未签，可点「换指纹」后重试）",
                }
            already = True
        elif cl_code != 0 and "already" not in str(cl_doc.get("message") or "").lower():
            raise TraeError(str(cl_doc.get("message") or ("code=%d" % cl_code)), status=502, code=str(cl_code))

    with acct._lock:
        acct.last_checkin_day = today
        acct.last_checkin_at = time.time()
        acct.checkin_9074_streak = 0
        acct.checkin_cool_until = 0.0
    snap = fetch_quota(acct, cfg)
    pool.save_state()
    invalidate_overview()
    return {
        "ok": True,
        "uid": uid,
        "already_checked_in": already,
        "day": today,
        "gained": 0 if already else int(st_doc.get("credits") or 100),
        "total_balance": snap.get("total_balance"),
    }


def _refresh_one_account(acct, cfg, do_checkin=False):
    try:
        ensure_fresh_token(acct, cfg, force=False)
        if do_checkin and cfg.get("auto_checkin", True) and acct.last_checkin_day != _checkin_day():
            try:
                checkin_account(cfg, acct.uid, force=False)
                return {"uid": acct.uid, "ok": True, "total_balance": acct.known_remain()}
            except TraeAuthError:
                raise
            except Exception:
                pass
        snap = fetch_quota(acct, cfg)
        return {"uid": acct.uid, "ok": True, "total_balance": snap.get("total_balance")}
    except TraeAuthError as exc:
        fatal = exc.code in ("20101", "20403", "no_refresh_token", "token_expired")
        pool_for(cfg["accounts_dir"], trigger_auto=False).note_failure(acct, str(exc), cooldown=COOLDOWN_AUTH, disable=fatal)
        return {"uid": acct.uid, "ok": False, "error": str(exc)}
    except Exception as exc:
        return {"uid": acct.uid, "ok": False, "error": str(exc)}


def _refresh_accounts_parallel(pool, accts, cfg, max_workers=3, do_checkin=False):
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
    rows = _refresh_accounts_parallel(pool, targets, cfg, max_workers=3, do_checkin=False)
    return {"ok": True, "refreshed": sum(1 for r in rows if r.get("ok")), "total": len(targets), "results": rows}


def checkin_all(cfg, force=False):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    targets = [a for a in pool.accounts if not a.disabled]
    results = []
    for a in targets:
        try:
            results.append(checkin_account(cfg, a.uid, force=force))
        except Exception as exc:
            results.append({"uid": a.uid, "ok": False, "error": str(exc)})
        time.sleep(0.5)
    return {"ok": True, "checked_in": sum(1 for r in results if r.get("ok")), "total": len(targets), "results": results}


def keepalive(cfg):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    targets = [a for a in pool.accounts if not a.disabled]
    rows = _refresh_accounts_parallel(
        pool, targets, cfg, max_workers=2, do_checkin=bool(cfg.get("auto_checkin", True))
    )
    return {"ok": True, "refreshed": sum(1 for r in rows if r.get("ok")), "total": len(targets), "results": rows}


# ---------------------------------------------------------------------------
# 模型目录、健康检查、总览与账号运维接口
# ---------------------------------------------------------------------------

_OVERVIEW_LOCK = threading.Lock()
_OVERVIEW_CACHE = {"at": 0.0, "dir": "", "data": None}
_MODELS_LOCK = threading.Lock()
_MODELS_CACHE = {"at": 0.0, "entries": None}


def invalidate_overview():
    with _OVERVIEW_LOCK:
        _OVERVIEW_CACHE["at"] = 0.0
        _OVERVIEW_CACHE["data"] = None


def _builtin_model_entries():
    created = int(time.time())
    return [
        {
            "id": m["id"],
            "object": "model",
            "created": created,
            "owned_by": "trae",
            "name": m["name"],
            "context_window": m["context_window"],
            "max_output_tokens": DEFAULT_MAX_OUTPUT_TOKENS,
            "supports_reasoning": m["supports_reasoning"],
        }
        for m in BUILTIN_MODELS
    ]


def model_entries(cfg, force=False):
    now = time.time()
    with _MODELS_LOCK:
        if not force and _MODELS_CACHE["entries"] and (now - _MODELS_CACHE["at"]) < MODELS_CACHE_TTL:
            return list(_MODELS_CACHE["entries"])
    entries = _builtin_model_entries()
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    cand = next((a for a in pool.accounts if a.healthy(now)), None)
    if cand is not None:
        try:
            ide_ver = _get_ide_version(cfg)
            agent_host = (cfg.get("agent_host") or AGENT_HOST_DEFAULT).rstrip("/")
            doc = _post_json_trae(
                agent_host + EP_MODELS,
                _solo_headers(cand, EP_MODELS, ide_ver),
                {
                    "function": cfg.get("function") or "solo_work_lite",
                    "config_names": None,
                    "need_prompt": False,
                    "current_config_info": None,
                    "poly_prompt": True,
                    "mode_type": None,
                    "agent_type": None,
                },
                cfg, acct=cand, timeout=15.0,
            )
            seen = set()
            live = []
            created = int(now)
            for item in (doc.get("config_info_list") or ()):
                if not isinstance(item, dict):
                    continue
                if item.get("usage") != "chat_completion" or item.get("is_invisible_to_user"):
                    continue
                cn = str(item.get("config_name") or "").strip()
                if not cn or cn.startswith("custom_model") or cn in seen:
                    continue
                seen.add(cn)
                live.append({
                    "id": cn,
                    "object": "model",
                    "created": created,
                    "owned_by": "trae",
                    "name": str(item.get("display_name") or cn),
                    "context_window": int(item.get("max_tokens") or 200000),
                    "max_output_tokens": DEFAULT_MAX_OUTPUT_TOKENS,
                    "supports_reasoning": True,
                })
            if live:
                entries = live
        except Exception:
            pass
    with _MODELS_LOCK:
        _MODELS_CACHE["at"] = now
        _MODELS_CACHE["entries"] = list(entries)
    return entries


def models_meta(cfg):
    entries = model_entries(cfg)
    return {
        "source": "trae-cn",
        "count": len(entries),
        "agent_host": cfg.get("agent_host") or AGENT_HOST_DEFAULT,
        "ide_version": _VERSION_CACHE.get("version") or IDE_VERSION_FALLBACK,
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
        "require_tls_bridge": bool(cfg.get("require_tls_bridge", True)),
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
    total_points = round(sum(float(a["total_balance"] or 0) for a in accounts if not a["disabled"]), 2)
    active_sessions_total = sum(int(a["active_sessions"] or 0) for a in accounts)
    active_concurrent_total = sum(int(a["in_flight"] or 0) for a in accounts)
    core_in_use = sum(1 for a in accounts if a["in_core"])
    m_list = [m["id"] for m in (_MODELS_CACHE["entries"] or _builtin_model_entries())]
    data = {
        "provider": "trae",
        "accounts": accounts,
        "summary": {
            "total": total,
            "ready": ready,
            "cooling": cooling,
            "disabled": disabled,
            "checked_in_today": checked_in,
            "total_points": total_points,
            "max_concurrent": cfg.get("max_concurrent"),
            "max_rpm_per_account": cfg.get("max_rpm_per_account"),
            "active_sessions": active_sessions_total,
            "active_concurrent": active_concurrent_total,
            "core_pool_size": core_size,
            "core_max_sessions": max_sessions,
            "core_session_ttl_minutes": ttl_min,
            "core_in_use": core_in_use,
            "require_tls_bridge": bool(cfg.get("require_tls_bridge", True)),
            "ide_version": _VERSION_CACHE.get("version") or IDE_VERSION_FALLBACK,
        },
        "models": {
            "count": len(m_list),
            "list": m_list,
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
        raise TraeNotFound("找不到 Trae 账号：%s" % uid)
    ensure_fresh_token(acct, cfg, force=False)
    snap = fetch_quota(acct, cfg)
    model = DEFAULT_MODEL
    solo_body = chat_to_solo_body(
        {"model": model, "messages": [{"role": "user", "content": "Reply with OK only."}]},
        model, function=cfg.get("function") or "solo_work_lite",
    )
    t0 = time.monotonic()
    raw = _open_solo_http(acct, cfg, solo_body, timeout=20.0)
    stream = TraeStream(raw, model, acct, pool, requested_model=model, head_keepalive_seconds=0.0)
    try:
        stream.preflight()
        ttft_ms = int((time.monotonic() - t0) * 1000)
        for _ in stream:
            pass
        total_ms = int((time.monotonic() - t0) * 1000)
    finally:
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
        "total_balance": snap.get("total_balance"),
        "message": "测试通过（%s，首字 %dms，余额 %s 分）" % (model, ttft_ms, snap.get("total_balance")),
    }


def test_connection(cfg):
    if not configured_config(cfg):
        raise TraeBadRequest("Trae 出口未启用")
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    candidates = [a for a in pool.accounts if not a.disabled]
    if not candidates:
        raise TraeUnavailable("没有可用的 Trae 账号可供连通性测试", status=503)
    return test_account(cfg, candidates[0].uid)


def enable(cfg, uid):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise TraeNotFound("找不到 Trae 账号：%s" % uid)
    with acct._lock:
        acct.disabled = False
        acct.disabled_reason = ""
        acct.cool_until = 0.0
        acct.consec_errors = 0
        acct.last_error = ""
    pool.save_state()
    invalidate_overview()
    return {"ok": True, "uid": uid}


def disable(cfg, uid, reason=""):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise TraeNotFound("找不到 Trae 账号：%s" % uid)
    with acct._lock:
        acct.disabled = True
        acct.disabled_reason = str(reason or "手动停用")[:200]
    with pool._lock:
        pool._prune_core_uid_locked(acct.uid, reason="disabled")
    pool.save_state()
    invalidate_overview()
    return {"ok": True, "uid": uid}


def remove(cfg, uid):
    res = pool_for(cfg["accounts_dir"], trigger_auto=False).remove(uid)
    invalidate_overview()
    return res


def clear_cooldown(cfg, uid):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise TraeNotFound("找不到 Trae 账号：%s" % uid)
    with acct._lock:
        acct.cool_until = 0.0
        acct.model_cooldowns.clear()
        acct.checkin_cool_until = 0.0
        acct.checkin_9074_streak = 0
        acct.consec_errors = 0
        acct.last_error = ""
    pool.save_state()
    invalidate_overview()
    return {"ok": True, "uid": uid}


def rotate_fingerprint(cfg, uid):
    """递增账号 UG 设备指纹种子（用于 9074 签到限流脱钩，不影响原 device_id/machine_id）。"""
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise TraeNotFound("找不到 Trae 账号：%s" % uid)
    with acct._lock:
        acct.device_seed = int(acct.device_seed or 0) + 1
        acct.checkin_cool_until = 0.0
        acct.checkin_9074_streak = 0
    pool.save_state()
    invalidate_overview()
    return {"ok": True, "uid": uid, "device_seed": acct.device_seed}


def set_note(cfg, uid, note):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise TraeNotFound("找不到 Trae 账号：%s" % uid)
    with acct._lock:
        acct.note = str(note or "").strip()[:200]
    pool.save_state()
    invalidate_overview()
    return {"ok": True, "uid": uid, "note": acct.note}


def set_proxy_slot(cfg, uid, slot_id):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise TraeNotFound("找不到 Trae 账号：%s" % uid)
    slot = str(slot_id or "").strip()
    with acct._lock:
        acct.proxy_slot = slot
    save_auth(cfg["accounts_dir"], acct.to_auth_doc())
    with pool._lock:
        pool._resolve_proxy_urls_locked()
    invalidate_overview()
    return {"ok": True, "uid": uid, "proxy_slot": slot}


def batch_action(cfg, action, uids):
    act = str(action or "").strip().lower()
    targets = [str(u).strip() for u in (uids or ()) if str(u).strip()]
    if not targets:
        raise TraeBadRequest("uids required")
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
                raise TraeBadRequest("unknown batch action: %s" % act)
            done.append(u)
        except Exception as exc:
            failed.append({"uid": u, "error": str(exc)})
    invalidate_overview()
    return {"ok": True, "action": act, "done": done, "failed": failed}


# ---------------------------------------------------------------------------
# 多格式账号导入与导出（原生兼容 AG格式 / Cockpit格式 / trae-accounts/v1）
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
            return _extract_import_entries(json.loads(text))
        except ValueError:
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
            return out
    return []


def _normalize_import_item(item):
    if not isinstance(item, dict):
        return None, "条目必须是 JSON 对象", None, None

    auth_sub = item.get("auth") if isinstance(item.get("auth"), dict) else {}
    acct_sub = item.get("account") if isinstance(item.get("account"), dict) else {}
    kp = item.get("device_key_pair") if isinstance(item.get("device_key_pair"), dict) else {}

    at = str(
        item.get("access_token") or item.get("accessToken")
        or auth_sub.get("accessToken") or auth_sub.get("access_token") or ""
    ).strip()
    rt = str(
        item.get("refresh_token") or item.get("refreshToken")
        or auth_sub.get("refreshToken") or auth_sub.get("refresh_token") or ""
    ).strip()
    if not at and not rt:
        return None, "缺少 access_token 与 refresh_token", None, None

    raw_uid = item.get("uid") or item.get("user_id") or acct_sub.get("uid") or acct_sub.get("user_id")
    uid = _safe_uid(raw_uid) if raw_uid not in (None, "") else ""
    if not uid:
        uid = "tr-" + hashlib.sha256((at or rt).encode("utf-8")).hexdigest()[:12]

    phone = str(item.get("phone") or item.get("mobile") or "").strip()[:32]
    nickname = str(item.get("nickname") or acct_sub.get("nickname") or phone or uid).strip() or uid
    exp = _normalize_ts(item.get("expires_at") or item.get("expires_at_ms")) or _jwt_expiry(at)
    priv_pem = str(kp.get("private_key_pem") or item.get("device_key") or item.get("private_key_pem") or "").strip()
    pub_pem = str(kp.get("public_key_pem") or item.get("public_key_pem") or "").strip()

    auth = {
        "uid": uid,
        "phone": phone,
        "nickname": nickname,
        "domain": str(item.get("domain") or "trae.cn").strip(),
        "access_token": at,
        "refresh_token": rt,
        "expires_at": int(exp) if exp > 0 else 0,
        "device_id": str(item.get("device_id") or item.get("deviceId") or "").strip(),
        "machine_id": str(item.get("machine_id") or item.get("machineId") or "").strip(),
        "device_key_pair": {"private_key_pem": priv_pem, "public_key_pem": pub_pem},
        "client_id": str(item.get("client_id") or item.get("clientId") or "").strip(),
        "proxySlot": str(item.get("proxySlot") or item.get("proxy_slot") or "").strip(),
        "updated_at": int(time.time()),
    }

    note = item.get("note")
    note_val = str(note).strip()[:200] if note is not None else None

    initial_credits = None
    q = item.get("quota") if isinstance(item.get("quota"), dict) else {}
    bal = item.get("balance") if item.get("balance") is not None else q.get("total_balance")
    if bal is not None:
        try:
            packs = q.get("packs") if isinstance(q.get("packs"), list) else []
            now = time.time()
            earliest = 0.0
            for pk in packs:
                if isinstance(pk, dict):
                    et = _normalize_ts(pk.get("expire_time"))
                    if et > now and (earliest == 0 or et < earliest):
                        earliest = et
            initial_credits = {
                "total_balance": round(float(bal), 2),
                "total_amount": round(float(q.get("total_amount") or bal), 2),
                "consumed": round(float(q.get("consumed") or 0.0), 2),
                "packs": packs,
                "expire_time": int(earliest) if earliest > 0 else 0,
                "fetched_at": now,
            }
        except (TypeError, ValueError):
            initial_credits = None

    return auth, None, note_val, initial_credits


def import_accounts(cfg, raw_entries, dry_run=False, overwrite=False, refresh=False):
    entries = _extract_import_entries(raw_entries)
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    added, updated, skipped, invalid, changed = [], [], [], [], []
    seen = set()

    for idx, item in enumerate(entries):
        auth, err, note_val, init_credits = _normalize_import_item(item)
        if err:
            raw_uid = str(item.get("uid") or item.get("phone") or "") if isinstance(item, dict) else ""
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
        (updated if existing is not None else added).append(row)

    if not dry_run and (added or updated):
        invalidate_overview()
        if refresh and changed:
            threading.Thread(
                target=_refresh_accounts_parallel,
                args=(pool, list(changed), dict(cfg), 2, False),
                daemon=True,
                name="trae-import-refresh",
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
            "format": "trae/v1",
            "uid": a.uid,
            "phone": a.phone,
            "nickname": a.nickname,
            "domain": a.domain,
            "device_id": a.device_id,
            "machine_id": a.machine_id,
            "client_id": a.client_id or CLIENT_ID_IDE,
            "balance": c.get("total_balance"),
            "proxySlot": a.proxy_slot,
            "note": a.note,
        }
        if include_secrets:
            row["access_token"] = a.access_token
            row["refresh_token"] = a.refresh_token
            row["expires_at"] = int(a.expires_at) if a.expires_at > 0 else 0
            row["device_key_pair"] = {
                "private_key_pem": a.private_key_pem,
                "public_key_pem": a.public_key_pem,
            }
        items.append(row)
    return {
        "format": "trae-accounts/v1",
        "exported_at": wb_time.iso_seconds(time.time()),
        "count": len(items),
        "accounts": items,
    }

#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Mistral Vibe / Studio multi-account native realm for workbuddy2api-hub.

Synthesizes the core strengths of Mistral Vibe gateways into a zero-dependency
Python 3.9+ stdlib module integrated with Hub's native infrastructure:
  - Official Vibe CLI 3.2.2 User-Agent, UUID x-affinity & clean header allowlist
  - Dual-pool billing & automatic $300 Vibe -> $30 Studio fallback (vibe_then_api)
  - Built-in Mistral Console PKCE S256 browser login & re-auth
  - Live /v1/billing/subscription + /v1/billing/budget & /v1/models discovery
  - Strict Mistral wire normalization (developer->system, 422 field stripping,
    deterministic 9-char alphanumeric tool_call_id mapping, thinking/text SSE)
  - Session-sticky x-affinity caching, per-account proxy slots, core pool
    Redis state sync, soft concurrency caps, and single-account anti-lockout.
"""

import base64
from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed
import hashlib
import http.client
import ipaddress
import json
import math
import os
import platform
import re
import secrets
import socket
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

import wb_accounts
import wb_core_pool
import wb_image_codec
import wb_settings
import wb_time
import wb_upstream_pool

# ---------------------------------------------------------------------------
# Constants & Defaults
# ---------------------------------------------------------------------------

DEFAULT_API_BASE = "https://api.mistral.ai/v1"
DEFAULT_CONSOLE_BASE = "https://console.mistral.ai"
DEFAULT_VIBE_VERSION = "3.2.2"
DEFAULT_USER_AGENT = "speakeasy-sdk/python 3.5.0 2.935.1 1.0.0 mistralai"
DEFAULT_CALL_SOURCE = "vibe_code"
DEFAULT_MODEL = "mistral-vibe-cli-latest"
DEFAULT_BUDGET_FALLBACK_MODE = "vibe_then_api"
VALID_BUDGET_MODES = ("vibe_then_api", "vibe_only", "api_only")
VALID_ACCOUNT_CHANNEL_MODES = ("", "vibe_then_api", "vibe_only", "api_only")

STORE_SUBDIR = "mistral"
CONFIG_FILE = "config.json"
STATE_FILE = "state.json"
CATALOG_FILE = "catalog.json"

API_TIMEOUT = 25.0
CONFIG_SCHEMA_VERSION = 3
_LEGACY_DEFAULT_FIRST_TOKEN_TIMEOUT = 18
DEFAULT_FIRST_TOKEN_TIMEOUT = 14
DEFAULT_MAX_REQUEST_BODY_MB = 25
MAX_REQUEST_BODY_MB_MIN = 1
MAX_REQUEST_BODY_MB_MAX = 100
RETRY_FIRST_TOKEN_TIMEOUT = 14.0
LARGE_PAYLOAD_BYTES = 2 * 1024 * 1024
ATTEMPT1_LARGE_FIRST_TOKEN_TIMEOUT = 16.0
LARGE_FIRST_TOKEN_TIMEOUT = 18.0
XLARGE_PAYLOAD_BYTES = 4 * 1024 * 1024
ATTEMPT1_XLARGE_FIRST_TOKEN_TIMEOUT = 20.0
XLARGE_FIRST_TOKEN_TIMEOUT = 22.0
SEMANTIC_LARGE_IMAGES = 10
MIN_RETRY_WINDOW_SECONDS = 5.0
LARGE_MIN_RETRY_WINDOW_SECONDS = 8.0
XLARGE_MIN_RETRY_WINDOW_SECONDS = 10.0
CHAT_STREAM_TIMEOUT = 300.0
OPEN_BUDGET_SECONDS = 55.0
MAX_OPEN_ATTEMPTS = 4
MAX_IMAGES_PER_REQUEST = 20
IMAGE_OFFLOAD_QUANTUM = 4
IMAGE_COMPRESS_ENABLED_DEFAULT = False
IMAGE_MAX_EDGE_DEFAULT = wb_image_codec.DEFAULT_MAX_EDGE
IMAGE_COMPRESS_MIN_KB_DEFAULT = wb_image_codec.DEFAULT_MIN_KB
IMAGE_COMPRESS_QUALITY_DEFAULT = wb_image_codec.DEFAULT_QUALITY
STREAM_TEST_MAX_FRAMES = 512
STREAM_TEST_MAX_BYTES = 256 * 1024
ERROR_BODY_MAX = 8192
NONSTREAM_BODY_MAX = 2 * 1024 * 1024
OVERVIEW_CACHE_TTL = 5.0
PKCE_ATTEMPT_TTL = 300.0
STATS_SAVE_INTERVAL = 30.0
ASYNC_IMPORT_REFRESH_THRESHOLD = 5

DEFAULT_MAX_CONCURRENT = 10
CORE_POOL_SIZE_DEFAULT = 0
CORE_MAX_SESSIONS_DEFAULT = 30
CORE_SESSION_TTL_DEFAULT = 30
EVICT_SMALL_TOKENS_DEFAULT = 10000
EVICT_IDLE_MINUTES_DEFAULT = 10

COOLDOWN_AUTH = 300.0
COOLDOWN_AUTH_INVALID = 3600.0
COOLDOWN_RATE_DEFAULT = 60.0
COOLDOWN_QUOTA = 1800.0
COOLDOWN_TRANSIENT_MULTI = 15.0
TRANSIENT_STREAK_WINDOW = 60.0
TRANSIENT_STREAK_THRESHOLD = 3
DEFAULT_HEDGE_DELAY_SECONDS = 6.0
HEDGE_DELAY_MAX_SECONDS = 30.0

VALID_MISTRAL_TOOL_ID = re.compile(r"^[A-Za-z0-9]{9}$")
LEGAL_KEY_RE = re.compile(r"^[\x21-\x7E]{6,512}$")
RAW_RANDOM_KEY_RE = re.compile(r"^[A-Za-z0-9_-]{28,512}$")
UUID_RE = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\Z")
SAFE_AFFINITY_RE = re.compile(r"^[A-Za-z0-9._:@/-]{1,128}\Z")
VIBE_UA_VERSION_RE = re.compile(r"Mistral-Vibe/([0-9][0-9A-Za-z._-]{0,31})")
SAFE_PROCESS_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,128}$")
URL_CREDS_RE = re.compile(r"(https?://)([^/\s@]+)@")
BEARER_RE = re.compile(r"\bBearer\s+[\x21-\x7E]+", re.IGNORECASE)
TIER_NOT_ALLOWED_RE = re.compile(r'tier_not_allowed|"code"\s*:\s*(?:"1910"|1910\b)', re.IGNORECASE)
_BILLING_HEADER_PREFIX_RE = re.compile(
    r"(?i)^[ \t]*x-anthropic-billing-(?:header|hdr)[ \t]*:[ \t]*"
)
_BILLING_BARE_VERSION_RE = re.compile(
    r"^[0-9]+(?:\.[0-9A-Za-z_-]+){1,4}[ \t]*;?$"
)
_BILLING_PAIR_RE = re.compile(
    r"(?i)([a-z_][a-z0-9_-]{0,40})=([^\s;]*)(?:([ \t]*;[ \t]*)|[ \t]+|$)"
)
_BILLING_CONT_LINE_RE = re.compile(
    r"(?i)^[ \t]*(?:(?:cc_[a-z0-9_]+|cch)=[^\s;]*(?:[ \t]*;[ \t]*|[ \t]+|$))+$"
)

RPM_LIMIT_HEADERS = ("x-ratelimit-limit-req-minute", "ratelimit-limit", "x-ratelimit-limit-requests")
RPM_REM_HEADERS = ("x-ratelimit-remaining-req-minute", "ratelimit-remaining", "x-ratelimit-remaining-requests")
RPM_RESET_HEADERS = ("x-ratelimit-reset-req-minute", "ratelimit-reset", "x-ratelimit-reset-requests")
TPM_LIMIT_HEADERS = ("x-ratelimit-limit-tokens-minute", "x-ratelimit-limit-tokens", "ratelimit-limit-tokens")
TPM_REM_HEADERS = ("x-ratelimit-remaining-tokens-minute", "x-ratelimit-remaining-tokens", "ratelimit-remaining-tokens")
TPM_RESET_HEADERS = ("x-ratelimit-reset-tokens-minute", "x-ratelimit-reset-tokens", "ratelimit-reset-tokens")

KNOWN_MODEL_MAX_TOKENS = {
    "deepseek-v4-1-flash-1017": 128000,
    "zai-glm-5-3-flash": 131072,
    "zai-glm-5-3": 131072,
    "mistral-large-4": 262144,
    "mistral-large-4-0-8": 262144,
    "mistral-large-2512": 262144,
    "mistral-medium-2604": 262144,
    "mistral-small-2603": 256000,
    "ministral-8b-2512": 262144,
    "ministral-14b-2512": 262144,
    "ministral-3b-2512": 262144,
    "codestral-2508": 8192,
    "codestral-latest": 8192,
    "voxtral-small-2507": 32000,
}

KNOWN_MODEL_MAX_TOKENS_PREFIXES = (
    ("deepseek-v4-1-flash", 128000),
    ("zai-glm-5-3", 131072),
    ("mistral-large-4", 262144),
)

STRIPPED_MSG_FIELDS = frozenset((
    "reasoning_content",
    "reasoning",
    "reasoning_details",
    "cache_control",
    "provider_metadata",
))

FALLBACK_MODELS = (
    {"id": "mistral-vibe-cli-latest", "name": "Mistral Vibe CLI Latest", "context_window": 256000, "supports_reasoning": True},
    {"id": "mistral-large-latest", "name": "Mistral Large Latest", "context_window": 256000, "supports_reasoning": True},
    {"id": "devstral-latest", "name": "Devstral Latest", "context_window": 256000, "supports_reasoning": True},
    {"id": "codestral-latest", "name": "Codestral Latest", "context_window": 256000, "supports_reasoning": False},
    {"id": "mistral-medium-latest", "name": "Mistral Medium Latest", "context_window": 128000, "supports_reasoning": True},
    {"id": "mistral-small-latest", "name": "Mistral Small Latest", "context_window": 128000, "supports_reasoning": False},
)

DEFAULT_CONFIG = {
    "config_version": CONFIG_SCHEMA_VERSION,
    "enabled": False,
    "api_base": DEFAULT_API_BASE,
    "console_base": DEFAULT_CONSOLE_BASE,
    "user_agent": DEFAULT_USER_AGENT,
    "budget_fallback_mode": DEFAULT_BUDGET_FALLBACK_MODE,
    "call_source": DEFAULT_CALL_SOURCE,
    "full_vibe_attribution": False,
    "send_affinity": True,
    "replay_reasoning": True,
    "max_concurrent": DEFAULT_MAX_CONCURRENT,
    "first_token_timeout_seconds": DEFAULT_FIRST_TOKEN_TIMEOUT,
    "hedge_delay_seconds": DEFAULT_HEDGE_DELAY_SECONDS,
    "max_request_body_mb": DEFAULT_MAX_REQUEST_BODY_MB,
    "core_pool_size": CORE_POOL_SIZE_DEFAULT,
    "core_max_sessions": CORE_MAX_SESSIONS_DEFAULT,
    "core_session_ttl_minutes": CORE_SESSION_TTL_DEFAULT,
    "evict_small_tokens": EVICT_SMALL_TOKENS_DEFAULT,
    "evict_idle_minutes": EVICT_IDLE_MINUTES_DEFAULT,
    "image_compress_enabled": IMAGE_COMPRESS_ENABLED_DEFAULT,
    "image_max_edge": IMAGE_MAX_EDGE_DEFAULT,
    "image_compress_min_kb": IMAGE_COMPRESS_MIN_KB_DEFAULT,
    "image_compress_quality": IMAGE_COMPRESS_QUALITY_DEFAULT,
    "model_map": {},
}

# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------


class MistralError(Exception):
    def __init__(self, message, status=502, code="", retry_after=None, headers=None):
        super().__init__(_redact_sensitive_text(message or "Mistral upstream error"))
        self.status = int(status or 502)
        self.code = str(code or "")
        self.retry_after = retry_after
        self.headers = dict(headers) if isinstance(headers, dict) else {}


class MistralBadRequest(MistralError):
    def __init__(self, message, status=400, code="invalid_request"):
        super().__init__(message, status=status, code=code)


class MistralAuthError(MistralError):
    def __init__(self, message, status=401, code="auth_error", headers=None):
        super().__init__(message, status=status, code=code, headers=headers)


class MistralModelTierError(MistralError):
    def __init__(self, message, status=403, code="tier_not_allowed", headers=None):
        super().__init__(message, status=status, code=code, headers=headers)


class MistralNotFound(MistralError):
    def __init__(self, message, code="not_found"):
        super().__init__(message, status=404, code=code)


class MistralQuotaError(MistralError):
    def __init__(self, message, status=402, code="quota_exhausted", headers=None):
        super().__init__(message, status=status, code=code, headers=headers)


class MistralRateLimitError(MistralError):
    def __init__(self, message, status=429, code="rate_limit", retry_after=None, headers=None):
        super().__init__(message, status=status, code=code, retry_after=retry_after, headers=headers)


class MistralBusy(MistralError):
    def __init__(self, message, status=520, code="pool_busy"):
        super().__init__(message, status=status, code=code)


class MistralUnavailable(MistralError):
    def __init__(self, message, status=503, code="unavailable", retry_after=None, headers=None):
        super().__init__(message, status=status, code=code, retry_after=retry_after, headers=headers)


# ---------------------------------------------------------------------------
# Small Utilities
# ---------------------------------------------------------------------------


def _redact_sensitive_text(text):
    """Strip embedded URL credentials and Bearer tokens from diagnostic strings."""
    s = str(text or "")
    if not s:
        return ""
    s = URL_CREDS_RE.sub(r"\1***@", s)
    s = BEARER_RE.sub("Bearer ***", s)
    return s


def _safe_uid(raw):
    s = re.sub(r"[^A-Za-z0-9._-]+", "_", str(raw or "").strip())
    return s.strip("._")[:80]


def _mask_secret(val):
    s = str(val or "").strip()
    if not s:
        return ""
    if len(s) <= 8:
        return s[:2] + "…" + s[-2:]
    return s[:4] + "…" + s[-4:]


def _clamped_float(val, default, lo, hi):
    if isinstance(val, bool) or val is None:
        return float(default)
    try:
        n = float(val)
    except (TypeError, ValueError, OverflowError):
        return float(default)
    if not math.isfinite(n):
        return float(default)
    return max(float(lo), min(float(hi), n))


def _clamped_int(val, default, lo, hi):
    if isinstance(val, bool) or val is None:
        return default
    try:
        n = int(val)
    except (TypeError, ValueError, OverflowError):
        return default
    return max(lo, min(hi, n))


def _allow_private_base():
    return str(os.environ.get("WB_MISTRAL_ALLOW_PRIVATE_BASE") or "").strip().lower() in ("1", "true", "yes")


def _is_private_or_local_host(host):
    h = str(host or "").strip().lower().rstrip(".")
    if not h:
        return True
    if h in ("localhost", "ip6-localhost", "ip6-loopback") or h.endswith(".local") or h.endswith(".internal"):
        return True
    try:
        ip = ipaddress.ip_address(h)
        return bool(
            ip.is_private
            or ip.is_loopback
            or ip.is_link_local
            or ip.is_multicast
            or ip.is_reserved
            or ip.is_unspecified
        )
    except ValueError:
        return False


def _normalize_url(val, default, require_https=False):
    s = str(val or "").strip().rstrip("/")
    if not s:
        return default
    parsed = urllib.parse.urlparse(s)
    allowed_schemes = ("https",) if (require_https and not _allow_private_base()) else ("http", "https")
    if parsed.scheme not in allowed_schemes or not parsed.netloc:
        raise MistralBadRequest("无效的上游地址（仅支持 %s URL）：%s" % ("/".join(allowed_schemes), s[:80]))
    if parsed.username or parsed.password:
        raise MistralBadRequest("上游地址不得包含内嵌账号密码")
    host = parsed.hostname or ""
    if not host:
        raise MistralBadRequest("上游地址缺少主机名")
    if not _allow_private_base() and _is_private_or_local_host(host):
        raise MistralBadRequest("出于安全限制，上游地址不允许指向本机或内网地址（测试环境可设置 WB_MISTRAL_ALLOW_PRIVATE_BASE=1）")
    return s


def _atomic_write_json(path, data, mode=None):
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    tmp = "%s.%d.%s.tmp" % (path, os.getpid(), secrets.token_hex(4))
    raw = json.dumps(data, ensure_ascii=False, indent=2).encode("utf-8")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode if mode is not None else 0o600)
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(raw)
            fh.flush()
            try:
                os.fsync(fh.fileno())
            except OSError:
                pass
        os.replace(tmp, path)
        if mode is not None:
            try:
                os.chmod(path, mode)
            except OSError:
                pass
    finally:
        if os.path.exists(tmp):
            try:
                os.unlink(tmp)
            except OSError:
                pass


def _read_json(path, default=None):
    if not os.path.exists(path):
        return default
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:
        return default


def _set_response_timeout(raw_resp, timeout):
    """Adjust underlying socket timeout via bounded BFS (covers HTTPResponse.fp.raw._sock & pooled sockets)."""
    if raw_resp is None or timeout is None:
        return False
    try:
        t_val = float(timeout)
        if not math.isfinite(t_val) or t_val <= 0:
            return False
    except (TypeError, ValueError):
        return False

    queue = deque([(raw_resp, 0)])
    visited = {id(raw_resp)}
    while queue:
        obj, depth = queue.popleft()
        fn = getattr(obj, "settimeout", None)
        if callable(fn):
            try:
                fn(t_val)
                return True
            except Exception:
                pass
        if depth >= 4:
            continue
        for attr in ("_pool_conn", "fp", "raw", "_fp", "_sock", "sock"):
            sub = getattr(obj, attr, None)
            if sub is not None and id(sub) not in visited:
                visited.add(id(sub))
                queue.append((sub, depth + 1))
    return False


def _headers_lower(hdrs):
    out = {}
    if hdrs is None:
        return out
    items = hdrs.items() if hasattr(hdrs, "items") else []
    for k, v in items:
        out[str(k).lower()] = str(v).strip()
    return out


def _first_header(h, names):
    if not isinstance(h, dict):
        return None
    for name in names:
        val = h.get(name)
        if val is not None and str(val).strip() != "":
            return str(val).strip()
    return None


def _parse_optional_int(raw_val):
    if raw_val is None:
        return None
    s = str(raw_val).strip()
    if not s:
        return None
    try:
        num = float(s)
        if not math.isfinite(num):
            return None
        return int(num)
    except (TypeError, ValueError, OverflowError):
        return None


def _is_tier_not_allowed(status, body_text="", parsed=None):
    if int(status or 0) != 403:
        return False
    if isinstance(parsed, dict):
        err = parsed.get("error") if isinstance(parsed.get("error"), dict) else {}
        for cand in (parsed.get("code"), err.get("code"), parsed.get("type"), err.get("type")):
            if cand is not None and str(cand).strip().lower() in ("1910", "tier_not_allowed"):
                return True
    return bool(body_text and TIER_NOT_ALLOWED_RE.search(body_text))


def _model_max_tokens_cap(upstream_model):
    low = str(upstream_model or "").strip().lower()
    if not low:
        return None
    if low in KNOWN_MODEL_MAX_TOKENS:
        return KNOWN_MODEL_MAX_TOKENS[low]
    for prefix, cap in KNOWN_MODEL_MAX_TOKENS_PREFIXES:
        if low == prefix or low.startswith(prefix + "-"):
            return cap
    return None


def _parse_reset_epoch(raw_val, now=None):
    """Parse Retry-After / ratelimit-reset (delta seconds, epoch, or HTTP date)."""
    if raw_val is None:
        return 0.0
    s = str(raw_val).strip()
    if not s:
        return 0.0
    now = float(now if now is not None else time.time())
    try:
        num = float(s)
        if not math.isfinite(num) or num <= 0:
            return 0.0
        if num > 1_000_000_000:
            return num
        return now + num
    except (TypeError, ValueError, OverflowError):
        pass
    try:
        from email.utils import parsedate_to_datetime
        dt = parsedate_to_datetime(s)
        if dt is not None:
            ts = dt.timestamp()
            return ts if (math.isfinite(ts) and ts > now) else 0.0
    except Exception:
        pass
    return 0.0


def _requested_effort(payload):
    if not isinstance(payload, dict):
        return ""
    effort = payload.get("reasoning_effort")
    if isinstance(effort, str) and effort.strip():
        return effort.strip().lower()
    reasoning = payload.get("reasoning")
    if isinstance(reasoning, dict):
        e = reasoning.get("effort")
        if isinstance(e, str) and e.strip():
            return e.strip().lower()
    return ""


def _normalize_reasoning_effort(effort, upstream_model):
    """Map client reasoning_effort to values accepted by each Mistral-hosted model family.

    Live Mistral API strictly rejects unsupported enum values with HTTP 400:
      - deepseek-v4*: ['none', 'low', 'high', 'xhigh', 'max'] (rejects 'medium')
      - zai-glm-5* / glm-5*: ['low', 'high', 'max'] (rejects 'none', 'medium', 'xhigh')
    """
    eff = str(effort or "").strip().lower()
    if not eff:
        return ""
    low_model = str(upstream_model or "").strip().lower()
    if low_model.startswith("deepseek-v4"):
        if eff == "medium":
            return "high"
        if eff == "minimal":
            return "low"
        if eff in ("none", "low", "high", "xhigh", "max"):
            return eff
        return ""
    if "glm-5" in low_model:
        if eff == "medium":
            return "high"
        if eff == "minimal":
            return "low"
        if eff == "xhigh":
            return "max"
        if eff in ("low", "high", "max"):
            return eff
        return ""
    if eff == "minimal":
        return "low"
    if eff in ("none", "low", "medium", "high", "xhigh", "max"):
        return eff
    return ""


def _normalize_model_map(raw):
    out = {}
    if isinstance(raw, dict):
        for k, v in raw.items():
            alias = str(k or "").strip()
            target = str(v or "").strip()
            if alias and target:
                out[alias] = target
    elif isinstance(raw, str):
        for line in raw.splitlines():
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            sep = "=" if "=" in line else ("->" if "->" in line else ":")
            if sep in line:
                left, right = line.split(sep, 1)
                alias, target = left.strip(), right.strip()
                if alias and target:
                    out[alias] = target
    return out


# ---------------------------------------------------------------------------
# Configuration Persistence
# ---------------------------------------------------------------------------


def _store_dir(accounts_dir):
    return os.path.join(os.path.abspath(accounts_dir), STORE_SUBDIR)


def _config_path(accounts_dir):
    return os.path.join(_store_dir(accounts_dir), CONFIG_FILE)


def _catalog_path(accounts_dir):
    return os.path.join(_store_dir(accounts_dir), CATALOG_FILE)


def _auth_path(accounts_dir, uid):
    return os.path.join(_store_dir(accounts_dir), _safe_uid(uid) + ".json")


def load_config(accounts_dir):
    adir = os.path.abspath(accounts_dir)
    raw = _read_json(_config_path(adir), {})
    if not isinstance(raw, dict):
        raw = {}
    cfg = dict(DEFAULT_CONFIG)
    cfg["enabled"] = bool(raw.get("enabled", False))
    try:
        cfg["api_base"] = _normalize_url(raw.get("api_base"), DEFAULT_API_BASE)
    except MistralBadRequest:
        cfg["api_base"] = DEFAULT_API_BASE
    try:
        cfg["console_base"] = _normalize_url(raw.get("console_base"), DEFAULT_CONSOLE_BASE, require_https=True)
    except MistralBadRequest:
        cfg["console_base"] = DEFAULT_CONSOLE_BASE
    schema_ver = _clamped_int(raw.get("config_version"), 1 if raw else CONFIG_SCHEMA_VERSION, 0, 1000)
    ua = str(raw.get("user_agent") or "").strip()
    if len(ua) > 256 or "\r" in ua or "\n" in ua:
        ua = ""
    cfg["user_agent"] = ua if ua else DEFAULT_USER_AGENT
    mode = str(raw.get("budget_fallback_mode") or DEFAULT_BUDGET_FALLBACK_MODE).strip().lower()
    cfg["budget_fallback_mode"] = mode if mode in VALID_BUDGET_MODES else DEFAULT_BUDGET_FALLBACK_MODE
    cs = str(raw.get("call_source") if raw.get("call_source") is not None else DEFAULT_CALL_SOURCE).strip()
    cfg["call_source"] = cs
    cfg["full_vibe_attribution"] = bool(raw.get("full_vibe_attribution", False))
    cfg["send_affinity"] = bool(raw.get("send_affinity", True))
    cfg["replay_reasoning"] = bool(raw.get("replay_reasoning", True))
    cfg["max_concurrent"] = _clamped_int(raw.get("max_concurrent"), DEFAULT_MAX_CONCURRENT, 1, 100)
    raw_ft = _clamped_int(raw.get("first_token_timeout_seconds"), DEFAULT_FIRST_TOKEN_TIMEOUT, 10, 180)
    # One-time migration for legacy config.json persisted with the old 18s default:
    # upgrade legacy 18 -> 14 automatically while preserving custom values and explicit v2+ saves.
    if raw and schema_ver < 2 and raw_ft == _LEGACY_DEFAULT_FIRST_TOKEN_TIMEOUT:
        raw_ft = DEFAULT_FIRST_TOKEN_TIMEOUT
    cfg["config_version"] = max(schema_ver, CONFIG_SCHEMA_VERSION)
    cfg["first_token_timeout_seconds"] = raw_ft
    cfg["hedge_delay_seconds"] = _clamped_float(
        raw.get("hedge_delay_seconds"), DEFAULT_HEDGE_DELAY_SECONDS, 0.0, HEDGE_DELAY_MAX_SECONDS
    )
    cfg["max_request_body_mb"] = _clamped_int(
        raw.get("max_request_body_mb"),
        DEFAULT_MAX_REQUEST_BODY_MB,
        MAX_REQUEST_BODY_MB_MIN,
        MAX_REQUEST_BODY_MB_MAX,
    )
    cfg["core_pool_size"] = _clamped_int(raw.get("core_pool_size"), CORE_POOL_SIZE_DEFAULT, 0, 200)
    cfg["core_max_sessions"] = _clamped_int(raw.get("core_max_sessions"), CORE_MAX_SESSIONS_DEFAULT, 1, 500)
    cfg["core_session_ttl_minutes"] = _clamped_int(
        raw.get("core_session_ttl_minutes"), CORE_SESSION_TTL_DEFAULT, 5, 1440
    )
    cfg["evict_small_tokens"] = _clamped_int(
        raw.get("evict_small_tokens"), EVICT_SMALL_TOKENS_DEFAULT, 0, 1000000
    )
    cfg["evict_idle_minutes"] = _clamped_int(
        raw.get("evict_idle_minutes"), EVICT_IDLE_MINUTES_DEFAULT, 0, 1440
    )
    cfg["image_compress_enabled"] = bool(raw.get("image_compress_enabled", IMAGE_COMPRESS_ENABLED_DEFAULT))
    cfg["image_max_edge"] = _clamped_int(raw.get("image_max_edge"), IMAGE_MAX_EDGE_DEFAULT, 512, 4096)
    cfg["image_compress_min_kb"] = _clamped_int(
        raw.get("image_compress_min_kb"), IMAGE_COMPRESS_MIN_KB_DEFAULT, 32, 4096
    )
    cfg["image_compress_quality"] = _clamped_int(
        raw.get("image_compress_quality"), IMAGE_COMPRESS_QUALITY_DEFAULT, 50, 95
    )
    cfg["model_map"] = _normalize_model_map(raw.get("model_map"))
    cfg["accounts_dir"] = adir
    return cfg


def save_config(accounts_dir, patch):
    if not isinstance(patch, dict):
        raise MistralBadRequest("mistral 配置必须是 JSON 对象")
    adir = os.path.abspath(accounts_dir)
    cur = load_config(adir)
    cur.pop("accounts_dir", None)
    if "enabled" in patch:
        cur["enabled"] = bool(patch["enabled"])
    if "api_base" in patch:
        cur["api_base"] = _normalize_url(patch["api_base"], DEFAULT_API_BASE)
    if "console_base" in patch:
        cur["console_base"] = _normalize_url(patch["console_base"], DEFAULT_CONSOLE_BASE, require_https=True)
    if "user_agent" in patch:
        ua = str(patch["user_agent"] or "").strip()
        if len(ua) > 256 or "\r" in ua or "\n" in ua:
            raise MistralBadRequest("user_agent 格式非法")
        cur["user_agent"] = ua or DEFAULT_USER_AGENT
    if "budget_fallback_mode" in patch:
        mode = str(patch["budget_fallback_mode"] or "").strip().lower()
        if mode not in VALID_BUDGET_MODES:
            raise MistralBadRequest("budget_fallback_mode 必须为 vibe_then_api / vibe_only / api_only")
        cur["budget_fallback_mode"] = mode
    if "call_source" in patch:
        cs = str(patch["call_source"] or "").strip()
        if len(cs) > 64:
            raise MistralBadRequest("call_source 长度不能超过 64")
        cur["call_source"] = cs
    if "full_vibe_attribution" in patch:
        cur["full_vibe_attribution"] = bool(patch["full_vibe_attribution"])
    if "send_affinity" in patch:
        cur["send_affinity"] = bool(patch["send_affinity"])
    if "replay_reasoning" in patch:
        cur["replay_reasoning"] = bool(patch["replay_reasoning"])
    if "max_concurrent" in patch:
        cur["max_concurrent"] = _clamped_int(patch["max_concurrent"], DEFAULT_MAX_CONCURRENT, 1, 100)
    if "first_token_timeout_seconds" in patch:
        cur["first_token_timeout_seconds"] = _clamped_int(
            patch["first_token_timeout_seconds"], DEFAULT_FIRST_TOKEN_TIMEOUT, 10, 180
        )
    if "hedge_delay_seconds" in patch:
        cur["hedge_delay_seconds"] = _clamped_float(
            patch["hedge_delay_seconds"], DEFAULT_HEDGE_DELAY_SECONDS, 0.0, HEDGE_DELAY_MAX_SECONDS
        )
    if "max_request_body_mb" in patch:
        cur["max_request_body_mb"] = _clamped_int(
            patch["max_request_body_mb"],
            DEFAULT_MAX_REQUEST_BODY_MB,
            MAX_REQUEST_BODY_MB_MIN,
            MAX_REQUEST_BODY_MB_MAX,
        )
    if "core_pool_size" in patch:
        cur["core_pool_size"] = _clamped_int(patch["core_pool_size"], CORE_POOL_SIZE_DEFAULT, 0, 200)
    if "core_max_sessions" in patch:
        cur["core_max_sessions"] = _clamped_int(patch["core_max_sessions"], CORE_MAX_SESSIONS_DEFAULT, 1, 500)
    if "core_session_ttl_minutes" in patch:
        cur["core_session_ttl_minutes"] = _clamped_int(
            patch["core_session_ttl_minutes"], CORE_SESSION_TTL_DEFAULT, 5, 1440
        )
    if "evict_small_tokens" in patch:
        cur["evict_small_tokens"] = _clamped_int(
            patch["evict_small_tokens"], EVICT_SMALL_TOKENS_DEFAULT, 0, 1000000
        )
    if "evict_idle_minutes" in patch:
        cur["evict_idle_minutes"] = _clamped_int(
            patch["evict_idle_minutes"], EVICT_IDLE_MINUTES_DEFAULT, 0, 1440
        )
    if "image_compress_enabled" in patch:
        cur["image_compress_enabled"] = bool(patch["image_compress_enabled"])
    if "image_max_edge" in patch:
        cur["image_max_edge"] = _clamped_int(patch["image_max_edge"], IMAGE_MAX_EDGE_DEFAULT, 512, 4096)
    if "image_compress_min_kb" in patch:
        cur["image_compress_min_kb"] = _clamped_int(
            patch["image_compress_min_kb"], IMAGE_COMPRESS_MIN_KB_DEFAULT, 32, 4096
        )
    if "image_compress_quality" in patch:
        cur["image_compress_quality"] = _clamped_int(
            patch["image_compress_quality"], IMAGE_COMPRESS_QUALITY_DEFAULT, 50, 95
        )
    if "model_map" in patch:
        cur["model_map"] = _normalize_model_map(patch["model_map"])
    _atomic_write_json(_config_path(adir), cur, mode=0o600)
    invalidate_overview()
    return load_config(adir)


def configured_config(cfg):
    return bool(isinstance(cfg, dict) and cfg.get("enabled"))


def configured(accounts_dir):
    return configured_config(load_config(accounts_dir))


def masked_config(accounts_dir):
    cfg = load_config(accounts_dir)
    return {
        "enabled": bool(cfg["enabled"]),
        "configured": configured_config(cfg),
        "api_base": cfg["api_base"],
        "console_base": cfg["console_base"],
        "user_agent": cfg["user_agent"],
        "budget_fallback_mode": cfg["budget_fallback_mode"],
        "call_source": cfg["call_source"],
        "full_vibe_attribution": bool(cfg["full_vibe_attribution"]),
        "send_affinity": bool(cfg["send_affinity"]),
        "replay_reasoning": bool(cfg["replay_reasoning"]),
        "max_concurrent": cfg["max_concurrent"],
        "first_token_timeout_seconds": cfg["first_token_timeout_seconds"],
        "max_request_body_mb": cfg["max_request_body_mb"],
        "core_pool_size": cfg["core_pool_size"],
        "core_max_sessions": cfg["core_max_sessions"],
        "core_session_ttl_minutes": cfg["core_session_ttl_minutes"],
        "evict_small_tokens": cfg["evict_small_tokens"],
        "evict_idle_minutes": cfg["evict_idle_minutes"],
        "image_compress_enabled": bool(cfg["image_compress_enabled"]),
        "image_max_edge": cfg["image_max_edge"],
        "image_compress_min_kb": cfg["image_compress_min_kb"],
        "image_compress_quality": cfg["image_compress_quality"],
        "model_map": dict(cfg["model_map"]),
    }


# ---------------------------------------------------------------------------
# HTTP Client (Stdlib + wb_upstream_pool Keep-Alive + Per-Account Proxy)
# ---------------------------------------------------------------------------


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise urllib.error.HTTPError(req.full_url, code, "Redirect blocked: %s" % msg, headers, fp)


def _http_open(method, url, headers, body_bytes=None, timeout=API_TIMEOUT,
               proxy_url="", allow_redirects=False):
    """Open HTTP request via Hub keep-alive pool (when enabled) or stdlib urllib.

    Never swallows network/HTTP exceptions to silently re-send POST requests.
    wb_upstream_pool.urlopen uses http.client directly and never auto-follows
    3xx redirects, preserving Bearer key isolation.
    """
    req = urllib.request.Request(url, data=body_bytes, headers=dict(headers or {}), method=method)
    if wb_upstream_pool.enabled():
        try:
            resp = wb_upstream_pool.urlopen(
                req,
                timeout=timeout,
                proxy=proxy_url or "",
            )
            status = int(getattr(resp, "status", 200) or 200)
            if not allow_redirects and 300 <= status < 400:
                hdrs = getattr(resp, "headers", None)
                try:
                    resp.close()
                except Exception:
                    pass
                raise urllib.error.HTTPError(url, status, "Redirect blocked", hdrs, None)
            return resp
        except wb_upstream_pool.PoolBypass:
            # Explicit pool bypass (e.g. SOCKS proxy unsupported by http.client pool)
            pass

    handlers = []
    if proxy_url:
        handlers.append(urllib.request.ProxyHandler({"http": proxy_url, "https": proxy_url}))
    if not allow_redirects:
        handlers.append(_NoRedirectHandler())
    if handlers:
        opener = urllib.request.build_opener(*handlers)
        return opener.open(req, timeout=timeout)
    return urllib.request.urlopen(req, timeout=timeout)


def _http_json(method, url, headers, body=None, timeout=API_TIMEOUT,
               proxy_url="", allow_redirects=False):
    """Perform a JSON HTTP call, returning (status, resp_headers_lower, parsed_json_or_raw)."""
    raw_bytes = None
    req_headers = dict(headers or {})
    if body is not None:
        raw_bytes = json.dumps(body, ensure_ascii=False).encode("utf-8")
        req_headers.setdefault("Content-Type", "application/json")
    try:
        resp = _http_open(
            method, url, req_headers, body_bytes=raw_bytes,
            timeout=timeout, proxy_url=proxy_url, allow_redirects=allow_redirects,
        )
        try:
            status = int(getattr(resp, "status", 200) or 200)
            hdrs = _headers_lower(getattr(resp, "headers", None))
            data = resp.read()
        finally:
            try:
                resp.close()
            except Exception:
                pass
    except urllib.error.HTTPError as exc:
        status = int(getattr(exc, "code", 502) or 502)
        hdrs = _headers_lower(getattr(exc, "headers", None))
        try:
            data = exc.read(ERROR_BODY_MAX) if exc.fp is not None else b""
        except Exception:
            data = b""
        finally:
            try:
                exc.close()
            except Exception:
                pass
    except (urllib.error.URLError, socket.timeout, TimeoutError, OSError, http.client.HTTPException) as exc:
        raise MistralUnavailable("网络请求失败：%s" % _redact_sensitive_text(exc), status=502, code="network_error")

    text = data.decode("utf-8", "replace") if data else ""
    try:
        payload = json.loads(text) if text else {}
    except Exception:
        payload = {"raw": text[:400]}
    return status, hdrs, payload


def _extract_error_message(payload, fallback="Mistral upstream error"):
    if isinstance(payload, dict):
        err = payload.get("error")
        if isinstance(err, dict):
            msg = err.get("message") or err.get("detail")
            if msg:
                return _redact_sensitive_text(str(msg))[:400]
        elif isinstance(err, str) and err.strip():
            return _redact_sensitive_text(err.strip())[:400]
        for k in ("message", "detail", "raw"):
            v = payload.get(k)
            if isinstance(v, str) and v.strip():
                return _redact_sensitive_text(v.strip())[:400]
            if isinstance(v, list) and v:
                return _redact_sensitive_text(json.dumps(v, ensure_ascii=False))[:400]
    return _redact_sensitive_text(str(fallback))[:400]


def _is_quota_message(msg):
    low = str(msg or "").lower()
    return any(tok in low for tok in (
        "budget", "quota", "allowance", "insufficient", "exhausted",
        "credit", "billing", "spend limit", "usage limit",
    ))


def _is_invalid_api_key_message(msg):
    low = str(msg or "").lower()
    return any(tok in low for tok in (
        "invalid api", "invalid_api_key", "api key not valid",
        "incorrect api key", "invalid token",
    ))


# ---------------------------------------------------------------------------
# Mistral Wire Normalization & Response SSE Translation
# ---------------------------------------------------------------------------


def max_request_body_bytes(cfg):
    """Return configured raw pre-compression request body ceiling in bytes."""
    mb = _clamped_int(
        (cfg or {}).get("max_request_body_mb") if isinstance(cfg, dict) else None,
        DEFAULT_MAX_REQUEST_BODY_MB,
        MAX_REQUEST_BODY_MB_MIN,
        MAX_REQUEST_BODY_MB_MAX,
    )
    return int(mb) * 1024 * 1024


def _to_deterministic_uuid(seed):
    """Return a canonical lowercase RFC 4122 UUID string derived from *seed*.

    Existing standard UUID strings are normalized to lowercase verbatim so client-
    generated session IDs stay untouched; proxy-synthesized keys (such as `pfx-*`)
    are deterministically folded into UUIDv4 shape so cache routing remains sticky
    without exposing internal proxy prefixes to upstream.
    """
    s = str(seed or "").strip()
    if not s:
        return ""
    if UUID_RE.match(s):
        return s.lower()
    raw = bytearray(hashlib.sha256(s.encode("utf-8", "replace")).digest()[:16])
    raw[6] = (raw[6] & 0x0F) | 0x40
    raw[8] = (raw[8] & 0x3F) | 0x80
    hx = raw.hex()
    return "%s-%s-%s-%s-%s" % (hx[0:8], hx[8:12], hx[12:16], hx[16:20], hx[20:32])


def _vibe_platform_id():
    if sys.platform == "darwin":
        return "darwin"
    if sys.platform.startswith("win"):
        return "windows"
    return "linux"


def _detect_os_version():
    if sys.platform.startswith("linux"):
        try:
            with open("/etc/os-release", "r", encoding="utf-8", errors="replace") as f:
                for line in f:
                    if line.startswith("PRETTY_NAME="):
                        val = line.split("=", 1)[1].strip().strip('"').strip("'")
                        if val:
                            return val[:80]
        except Exception:
            pass
    try:
        rel = str(platform.release() or "").strip()
        if rel:
            return rel[:80]
    except Exception:
        pass
    return ""


_VIBE_PLATFORM_OS = _vibe_platform_id()
_VIBE_PLATFORM_ARCH = (platform.machine() or "x86_64").strip().lower() or "x86_64"
_VIBE_PLATFORM_OS_VERSION = _detect_os_version()


def _vibe_version_from_cfg(cfg):
    ua = str((cfg or {}).get("user_agent") or DEFAULT_USER_AGENT)
    m = VIBE_UA_VERSION_RE.search(ua)
    return m.group(1) if m else DEFAULT_VIBE_VERSION


def build_affinity_header(session_key):
    """Return {'x-affinity': safe_key} for Mistral prefix cache routing.

    Preserves safe client/proxy session keys (including `pfx-*` and UUIDs) verbatim
    to keep Mistral KV-cache routing sticky; hashes only unsafe or overlong values.
    """
    if not session_key:
        return {}
    s = str(session_key).strip()
    if not s:
        return {}
    if SAFE_AFFINITY_RE.match(s):
        return {"x-affinity": s}
    return {"x-affinity": hashlib.sha256(s.encode("utf-8", "replace")).hexdigest()[:32]}


def _normalize_tool_id(raw_id, id_map, rev_map):
    """Map any OpenAI/Anthropic tool_call_id deterministically to [A-Za-z0-9]{9}."""
    key = str(raw_id or "").strip()
    if key and key in id_map:
        return id_map[key]
    if key and VALID_MISTRAL_TOOL_ID.match(key) and key not in rev_map:
        id_map[key] = key
        rev_map[key] = key
        return key
    seed = key or ("auto-%d" % len(id_map))
    attempt = 0
    chars = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
    while True:
        material = ("%s#%d" % (seed, attempt)).encode("utf-8")
        digest = hashlib.sha256(material).digest()
        num = int.from_bytes(digest[:8], "big")
        out = []
        for _ in range(9):
            out.append(chars[num % 62])
            num //= 62
        cand = "".join(out)
        if cand not in rev_map:
            if key:
                id_map[key] = cand
            rev_map[cand] = key or cand
            return cand
        attempt += 1


def _stringify_arguments(val):
    if isinstance(val, str):
        return val
    if val is None:
        return "{}"
    try:
        return json.dumps(val, ensure_ascii=False)
    except Exception:
        return "{}"


_STRUCTURED_TEXT_TYPES = frozenset(("text", "input_text", "output_text", "summary_text"))
_IMAGE_PART_TYPES = frozenset(("image_url", "input_image", "image"))
_EXTRACT_TEXT_MAX_DEPTH = 12


def _strip_image_nodes(obj, depth=0):
    """Recursively strip image blocks before JSON fallback so base64 data never leaks into text."""
    if obj is None or depth > _EXTRACT_TEXT_MAX_DEPTH:
        return None
    if isinstance(obj, list):
        cleaned_list = []
        for item in obj:
            c = _strip_image_nodes(item, depth + 1)
            if c is not None:
                cleaned_list.append(c)
        return cleaned_list
    if isinstance(obj, dict):
        ptype = str(obj.get("type") or "").strip().lower()
        if ptype in _IMAGE_PART_TYPES:
            return None
        out = {}
        for k, v in obj.items():
            c = _strip_image_nodes(v, depth + 1)
            if c is not None or v is None:
                out[k] = c
        return out
    return obj


def _extract_structured_text(content, depth=0):
    """Recursively extract readable text from OpenAI/Responses/Anthropic blocks.

    Supports `text`/`input_text`/`output_text`/`summary_text`, nested
    `content`/`output`/`result`/`json` wrappers, and deterministic JSON fallback
    so structured payloads are never silently dropped. Image parts are stripped
    and never serialized into fallback text so callers extract them separately
    via `_clean_content_part` / `_collect_nested_images`.
    """
    if content is None or depth > _EXTRACT_TEXT_MAX_DEPTH:
        return ""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        pieces = []
        for item in content:
            txt = _extract_structured_text(item, depth + 1)
            if txt:
                pieces.append(txt)
        return "\n".join(pieces)
    if isinstance(content, dict):
        ptype = str(content.get("type") or "").strip().lower()
        if ptype in _IMAGE_PART_TYPES:
            return ""
        if ptype in _STRUCTURED_TEXT_TYPES:
            raw_t = content.get("text")
            if isinstance(raw_t, str):
                return raw_t
            if isinstance(raw_t, dict) and isinstance(raw_t.get("value"), str):
                return raw_t["value"]
            return ""
        if not ptype and isinstance(content.get("text"), str):
            return content["text"]
        saw_wrapper = False
        for key in ("content", "output", "result"):
            if key in content:
                saw_wrapper = True
                if content[key] is not None:
                    nested = _extract_structured_text(content[key], depth + 1)
                    if nested:
                        return nested
        if "json" in content and content["json"] is not None:
            sanitized_json = _strip_image_nodes(content["json"], depth + 1)
            if sanitized_json is None:
                return ""
            try:
                return json.dumps(sanitized_json, ensure_ascii=False, sort_keys=True)
            except Exception:
                return str(sanitized_json)
        if isinstance(content.get("text"), str):
            return content["text"]
        if saw_wrapper:
            return ""
        sanitized = _strip_image_nodes(content, depth + 1)
        if not sanitized:
            return ""
        try:
            return json.dumps(sanitized, ensure_ascii=False, sort_keys=True)
        except Exception:
            return str(sanitized)
    return str(content)


def _clean_content_part(part):
    if not isinstance(part, dict):
        return None
    cleaned = {k: v for k, v in part.items() if k not in STRIPPED_MSG_FIELDS}
    ptype = str(cleaned.get("type") or "").strip().lower()
    if ptype in _STRUCTURED_TEXT_TYPES:
        raw_t = cleaned.get("text")
        if isinstance(raw_t, str):
            return {"type": "text", "text": raw_t}
        if isinstance(raw_t, dict) and isinstance(raw_t.get("value"), str):
            return {"type": "text", "text": raw_t["value"]}
    if ptype in ("image_url", "input_image"):
        iu = cleaned.get("image_url")
        if iu is None and ptype == "input_image":
            iu = cleaned.get("url")
        if isinstance(iu, str) and iu:
            return {"type": "image_url", "image_url": {"url": iu}}
        if isinstance(iu, dict) and iu.get("url"):
            return {"type": "image_url", "image_url": {"url": str(iu["url"])}}
    if ptype == "image" and isinstance(cleaned.get("source"), dict):
        src = cleaned["source"]
        stype = str(src.get("type") or "").strip().lower()
        if stype == "base64" and src.get("data"):
            mt = str(src.get("media_type") or "image/png").strip() or "image/png"
            return {"type": "image_url", "image_url": {"url": "data:%s;base64,%s" % (mt, src["data"])}}
        if stype == "url" and src.get("url"):
            return {"type": "image_url", "image_url": {"url": str(src["url"])}}
    return None


def _collect_nested_images(obj, out_imgs, depth=0):
    if obj is None or depth > _EXTRACT_TEXT_MAX_DEPTH:
        return
    if isinstance(obj, list):
        for item in obj:
            _collect_nested_images(item, out_imgs, depth + 1)
        return
    if isinstance(obj, dict):
        cp = _clean_content_part(obj)
        if cp is not None and cp.get("type") == "image_url":
            out_imgs.append(cp)
            return
        for key in ("content", "output", "result"):
            if key in obj and obj[key] is not None:
                _collect_nested_images(obj[key], out_imgs, depth + 1)


def _normalize_messages(messages, replay_reasoning=True):
    """Normalize OpenAI/Claude-bridged messages for strict Mistral API schema.

    Only leading consecutive `system`/`developer` messages are merged into `out[0]`.
    Mid-conversation `system`/`developer` reminders (e.g. Claude Code >= 2.1.286)
    are kept IN-PLACE as `role: "system"` rather than hoisted to index 0, so the
    cached prompt prefix stays bit-for-bit identical across turns. Adjacent mid-
    conversation system blocks are merged with `\\n\\n`, and any system reminder
    or tool-result image arriving inside an open `assistant(tool_calls) -> tool...`
    sequence is deferred until that tool-result run completes so Mistral never
    rejects role ordering or image blocks inside `role: "tool"`.
    """
    out = []
    id_map = {}
    rev_map = {}
    leading_system_parts = []
    pending_tool_ids = set()
    deferred_mid_systems = []
    pending_tool_images = []

    def _append_mid_system(text_value):
        if not text_value:
            return
        if out and out[-1].get("role") == "system":
            out[-1]["content"] = out[-1]["content"] + "\n\n" + text_value
        else:
            out.append({"role": "system", "content": text_value})

    def _flush_deferred_systems(allow_trailing_system=True):
        if deferred_mid_systems:
            joined = "\n\n".join(deferred_mid_systems)
            deferred_mid_systems.clear()
            if allow_trailing_system:
                _append_mid_system(joined)
            else:
                # Mistral rejects a trailing `role: "system"` at the end of `messages`;
                # emit deferred end-of-conversation reminders as `user` to keep prefix intact.
                out.append({"role": "user", "content": joined})

    def _flush_pending_tool_images():
        if pending_tool_images:
            out.append({
                "role": "user",
                "content": [{"type": "text", "text": "[tool result image(s)]"}] + list(pending_tool_images),
            })
            pending_tool_images.clear()

    for msg in messages or []:
        if not isinstance(msg, dict):
            continue
        role = str(msg.get("role") or "user").strip().lower()
        if role in ("developer", "system"):
            content = msg.get("content")
            sys_text = ""
            if isinstance(content, str):
                sys_text = _strip_billing_header_text(content)
            elif isinstance(content, list):
                texts = []
                for p in content:
                    if isinstance(p, str):
                        cleaned = _strip_billing_header_text(p)
                        if cleaned:
                            texts.append(cleaned)
                    else:
                        extracted = _extract_structured_text(p)
                        if extracted:
                            cleaned = _strip_billing_header_text(extracted)
                            if cleaned:
                                texts.append(cleaned)
                if texts:
                    sys_text = "\n".join(texts)
            else:
                extracted = _extract_structured_text(content)
                if extracted:
                    sys_text = _strip_billing_header_text(extracted)
            if sys_text:
                if not out:
                    leading_system_parts.append(sys_text)
                elif pending_tool_ids:
                    deferred_mid_systems.append(sys_text)
                else:
                    # Keep any pending_tool_images buffered AFTER mid-system so tool -> system -> user
                    # ordering is preserved and never emits a trailing `role: "system"`.
                    _flush_deferred_systems(allow_trailing_system=True)
                    _append_mid_system(sys_text)
            continue

        if role not in ("tool", "function"):
            if pending_tool_ids:
                pending_tool_ids.clear()
            _flush_deferred_systems(allow_trailing_system=True)
            if role != "user":
                _flush_pending_tool_images()

        if role == "user":
            lead_tool_imgs = list(pending_tool_images)
            if lead_tool_imgs:
                pending_tool_images.clear()
            content = msg.get("content")
            parts = []
            if lead_tool_imgs:
                parts.append({"type": "text", "text": "[tool result image(s)]"})
                parts.extend(lead_tool_imgs)
            if isinstance(content, str):
                if lead_tool_imgs:
                    if content:
                        parts.append({"type": "text", "text": content})
                    out.append({"role": "user", "content": parts})
                else:
                    out.append({"role": "user", "content": content})
            elif isinstance(content, list):
                for p in content:
                    if isinstance(p, str):
                        parts.append({"type": "text", "text": p})
                    else:
                        cp = _clean_content_part(p)
                        if cp is not None:
                            parts.append(cp)
                        else:
                            nested_imgs = []
                            _collect_nested_images(p, nested_imgs)
                            fallback = _extract_structured_text(p)
                            if fallback:
                                parts.append({"type": "text", "text": fallback})
                            if nested_imgs:
                                parts.extend(nested_imgs)
                if len(parts) == 1 and parts[0].get("type") == "text":
                    out.append({"role": "user", "content": parts[0]["text"]})
                elif parts:
                    out.append({"role": "user", "content": parts})
                else:
                    out.append({"role": "user", "content": ""})
            else:
                cp = _clean_content_part(content)
                if cp is not None and cp.get("type") == "image_url":
                    parts.append(cp)
                else:
                    nested_imgs = []
                    _collect_nested_images(content, nested_imgs)
                    fallback = _extract_structured_text(content)
                    if fallback:
                        parts.append({"type": "text", "text": fallback})
                    if nested_imgs:
                        parts.extend(nested_imgs)
                if len(parts) == 1 and parts[0].get("type") == "text":
                    out.append({"role": "user", "content": parts[0]["text"]})
                elif parts:
                    out.append({"role": "user", "content": parts})
                else:
                    out.append({"role": "user", "content": ""})
            continue

        if role == "assistant":
            thinking_blocks = []
            text_parts = []
            if replay_reasoning:
                inline_r = msg.get("reasoning_content")
                if not isinstance(inline_r, str) or not inline_r:
                    inline_r = msg.get("reasoning")
                if isinstance(inline_r, str) and inline_r:
                    thinking_blocks.append({
                        "type": "thinking",
                        "thinking": [{"type": "text", "text": inline_r}],
                    })

            raw_content = msg.get("content")
            if isinstance(raw_content, str):
                if raw_content:
                    text_parts.append(raw_content)
            elif isinstance(raw_content, list):
                for block in raw_content:
                    if isinstance(block, str):
                        if block:
                            text_parts.append(block)
                        continue
                    if not isinstance(block, dict):
                        continue
                    btype = str(block.get("type") or "").strip().lower()
                    if btype in _STRUCTURED_TEXT_TYPES:
                        raw_t = block.get("text")
                        if isinstance(raw_t, str) and raw_t:
                            text_parts.append(raw_t)
                        elif isinstance(raw_t, dict) and isinstance(raw_t.get("value"), str) and raw_t["value"]:
                            text_parts.append(raw_t["value"])
                    elif btype == "thinking" and replay_reasoning:
                        items = block.get("thinking")
                        if isinstance(items, list):
                            sub = [
                                {"type": "text", "text": it["text"]}
                                for it in items
                                if isinstance(it, dict) and isinstance(it.get("text"), str) and it["text"]
                            ]
                            if sub:
                                thinking_blocks.append({"type": "thinking", "thinking": sub})
                        elif isinstance(block.get("text"), str) and block["text"]:
                            thinking_blocks.append({
                                "type": "thinking",
                                "thinking": [{"type": "text", "text": block["text"]}],
                            })
                    elif btype == "reasoning" and replay_reasoning and isinstance(block.get("text"), str) and block["text"]:
                        thinking_blocks.append({
                            "type": "thinking",
                            "thinking": [{"type": "text", "text": block["text"]}],
                        })

            tool_calls = []
            for tc in msg.get("tool_calls") or []:
                if not isinstance(tc, dict):
                    continue
                fn = tc.get("function") if isinstance(tc.get("function"), dict) else {}
                name = str(fn.get("name") or tc.get("name") or "tool").strip() or "tool"
                args = _stringify_arguments(fn.get("arguments") if "arguments" in fn else tc.get("arguments"))
                cid = _normalize_tool_id(tc.get("id"), id_map, rev_map)
                tool_calls.append({
                    "id": cid,
                    "type": "function",
                    "function": {"name": name, "arguments": args},
                })

            joined_text = "".join(text_parts)
            if not thinking_blocks and not joined_text and not tool_calls:
                continue
            if thinking_blocks:
                content_val = list(thinking_blocks)
                if joined_text:
                    content_val.append({"type": "text", "text": joined_text})
            else:
                content_val = joined_text

            clean_msg = {"role": "assistant", "content": content_val}
            if tool_calls:
                clean_msg["tool_calls"] = tool_calls
                pending_tool_ids = {tc["id"] for tc in tool_calls if tc.get("id")}
            out.append(clean_msg)
            continue

        if role in ("tool", "function"):
            raw_tid = msg.get("tool_call_id") or msg.get("id") or (msg.get("name") if role == "function" else "")
            tid = _normalize_tool_id(raw_tid, id_map, rev_map)
            raw_c = msg.get("content")
            tool_images = []
            if isinstance(raw_c, str):
                tool_content = raw_c
            elif isinstance(raw_c, list):
                text_pieces = []
                for block in raw_c:
                    if isinstance(block, str):
                        text_pieces.append(block)
                    else:
                        cp = _clean_content_part(block)
                        if cp is not None:
                            if cp.get("type") == "image_url":
                                tool_images.append(cp)
                            elif isinstance(cp.get("text"), str):
                                text_pieces.append(cp["text"])
                        else:
                            _collect_nested_images(block, tool_images)
                            fallback = _extract_structured_text(block)
                            if fallback:
                                text_pieces.append(fallback)
                tool_content = "\n".join(text_pieces)
            else:
                cp = _clean_content_part(raw_c)
                if cp is not None and cp.get("type") == "image_url":
                    tool_images.append(cp)
                    tool_content = ""
                else:
                    _collect_nested_images(raw_c, tool_images)
                    tool_content = _extract_structured_text(raw_c)
            if tool_images:
                pending_tool_images.extend(tool_images)
                if not tool_content:
                    tool_content = "[image attached in following user message]"
            entry = {
                "role": "tool",
                "tool_call_id": tid,
                "content": tool_content,
            }
            tname = str(msg.get("name") or "").strip()
            if tname:
                entry["name"] = tname
            out.append(entry)
            if pending_tool_ids:
                pending_tool_ids.discard(tid)
            continue

        # Unknown custom role: preserve text safely as user message rather than silently dropping context
        raw_c = msg.get("content")
        fallback_text = _extract_structured_text(raw_c)
        if fallback_text:
            out.append({"role": "user", "content": fallback_text})

    _flush_deferred_systems(allow_trailing_system=bool(pending_tool_images))
    _flush_pending_tool_images()
    if leading_system_parts:
        out.insert(0, {"role": "system", "content": "\n\n".join(leading_system_parts)})
    return out, id_map, rev_map


def _normalize_tools(tools):
    if not isinstance(tools, list):
        return []
    out = []
    for item in tools:
        if not isinstance(item, dict):
            continue
        fn = item.get("function") if item.get("type") == "function" and isinstance(item.get("function"), dict) else item
        name = str(fn.get("name") or "").strip()
        if not name:
            continue
        params = fn.get("parameters")
        if not isinstance(params, dict):
            params = fn.get("inputSchema") if isinstance(fn.get("inputSchema"), dict) else (
                fn.get("schema") if isinstance(fn.get("schema"), dict) else {"type": "object", "properties": {}}
            )
        entry = {
            "type": "function",
            "function": {
                "name": name,
                "description": str(fn.get("description") or ""),
                "parameters": params,
            },
        }
        out.append(entry)
    return out


def _strip_billing_header_text(text):
    """Strip leading Claude Code `x-anthropic-billing-header` / `hdr` metadata lines.

    Claude Code 2.1.37+ prepends a per-turn rotating `cch=<hash>` billing header
    at byte 0 of the `system` prompt, which breaks both prefix-affinity hashing
    and Mistral's prefix KV cache (causing 0% cache hits on `/v1/messages`).

    Design bounds:
      - Runs in O(header_len) by scanning at most a 4 KiB window on line 0 without
        splitting or copying multi-megabyte prompts, and uses `str.isspace()` for
        zero-copy blank detection.
      - Deliberately anchored to leading metadata lines only so mid-prompt
        documentation/code examples mentioning `x-anthropic-billing-header` are
        never altered (note: if an upstream gateway prepends its own system block
        ahead of Claude Code's billing block before flattening to a single string,
        that non-leading block is left untouched by design).
    """
    if not isinstance(text, str) or not text:
        return text
    cur = text
    changed = False
    for _ in range(8):
        n = len(cur)
        idx = 0
        while idx < n and idx < 64 and cur[idx] in " \t\r\n":
            idx += 1
        head_probe = cur[idx:idx + 32].lower()
        if not (
            head_probe.startswith("x-anthropic-billing-header")
            or head_probe.startswith("x-anthropic-billing-hdr")
        ):
            break
        nl = cur.find("\n", idx)
        line_end = n if nl < 0 else nl
        scan_end = min(line_end, idx + 4096)
        is_truncated_line = line_end > scan_end
        first_window = cur[idx:scan_end].rstrip("\r")
        hdr_m = _BILLING_HEADER_PREFIX_RE.match(first_window)
        if hdr_m is None:
            break
        rhs_start = idx + hdr_m.end()
        rhs_window = first_window[hdr_m.end():]
        if not rhs_window.strip():
            break

        full_line_strip = False
        prefix_strip_end = 0
        if not is_truncated_line and _BILLING_BARE_VERSION_RE.fullmatch(rhs_window.strip()):
            full_line_strip = True
        else:
            pos = 0
            rhs_len = len(rhs_window)
            last_known_end = 0
            last_semi_pair_end = 0
            all_pairs_end = 0
            for _tok in range(64):
                while pos < rhs_len and rhs_window[pos] in " \t;":
                    pos += 1
                if pos >= rhs_len:
                    break
                pm = _BILLING_PAIR_RE.match(rhs_window, pos)
                if pm is None:
                    break
                key = pm.group(1).lower()
                pos = pm.end()
                all_pairs_end = pos
                if key == "cch" or key.startswith("cc_"):
                    last_known_end = pos
                if pm.group(3):
                    last_semi_pair_end = pos
            if last_known_end == 0:
                break
            if not is_truncated_line and not rhs_window[all_pairs_end:].strip(" \t;"):
                full_line_strip = True
            else:
                prefix_strip_end = max(last_known_end, last_semi_pair_end)

        changed = True
        if not full_line_strip:
            cut = rhs_start + prefix_strip_end
            while cut < line_end and cur[cut] in " \t;":
                cut += 1
            cur = cur[cut:]
            continue

        pos = n if nl < 0 else nl + 1
        while pos < n:
            next_nl = cur.find("\n", pos)
            next_end = n if next_nl < 0 else next_nl
            cand = cur[pos:next_end].rstrip("\r")
            if len(cand) > 400 or not _BILLING_CONT_LINE_RE.fullmatch(cand):
                break
            pos = n if next_nl < 0 else next_nl + 1
        while pos < n and cur[pos] in "\r\n":
            pos += 1
        cur = cur[pos:]

    if not changed:
        return text
    return "" if (not cur or cur.isspace()) else cur


def _strip_anthropic_billing_header(messages):
    """Copy-on-write strip of Claude Code billing headers from system/developer messages only."""
    if not isinstance(messages, list) or not messages:
        return messages
    changed = False
    out = []
    for msg in messages:
        if not isinstance(msg, dict):
            out.append(msg)
            continue
        role = str(msg.get("role") or "").strip().lower()
        if role not in ("system", "developer"):
            out.append(msg)
            continue
        content = msg.get("content")
        if isinstance(content, str):
            cleaned = _strip_billing_header_text(content)
            if cleaned == content:
                out.append(msg)
            else:
                changed = True
                if cleaned:
                    copied = dict(msg)
                    copied["content"] = cleaned
                    out.append(copied)
            continue
        if isinstance(content, list):
            part_changed = False
            next_parts = []
            for p in content:
                if isinstance(p, str):
                    cleaned = _strip_billing_header_text(p)
                    if cleaned != p:
                        part_changed = True
                        if cleaned:
                            next_parts.append(cleaned)
                    else:
                        next_parts.append(p)
                elif isinstance(p, dict) and isinstance(p.get("text"), str):
                    cleaned = _strip_billing_header_text(p["text"])
                    if cleaned != p["text"]:
                        part_changed = True
                        if cleaned:
                            cp = dict(p)
                            cp["text"] = cleaned
                            next_parts.append(cp)
                    else:
                        next_parts.append(p)
                else:
                    next_parts.append(p)
            if not part_changed:
                out.append(msg)
            else:
                changed = True
                if next_parts:
                    copied = dict(msg)
                    copied["content"] = next_parts
                    out.append(copied)
            continue
        out.append(msg)
    return out if changed else messages


def build_chat_body(payload, session_key=None):
    """Shallow normalized copy of client chat payload for wb_proxy contract."""
    if not isinstance(payload, dict):
        raise MistralBadRequest("请求体必须是 JSON 对象")
    body = dict(payload)
    raw_messages = body.get("messages")
    if not isinstance(raw_messages, list) or not raw_messages:
        raise MistralBadRequest("messages 不能为空")
    cleaned_messages = _strip_anthropic_billing_header(raw_messages)
    if not cleaned_messages:
        raise MistralBadRequest("messages 不能为空")
    body["messages"] = cleaned_messages
    return body


def _offload_excess_images(messages, max_images=MAX_IMAGES_PER_REQUEST, quantum=IMAGE_OFFLOAD_QUANTUM):
    """Replace oldest images in fixed batches when total image blocks exceed Mistral's cap.

    Batching by `quantum` (default 4) keeps history mutations sparse so prompt prefix
    caching stays warm across consecutive turns.
    """
    if not isinstance(messages, list) or not messages or int(max_images or 0) <= 0:
        return messages, 0

    total_images = 0
    for msg in messages:
        if not isinstance(msg, dict) or not isinstance(msg.get("content"), list):
            continue
        for part in msg["content"]:
            if isinstance(part, dict) and part.get("type") == "image_url":
                total_images += 1

    if total_images <= max_images:
        return messages, 0

    q = max(1, int(quantum or 1))
    excess = total_images - max_images
    remove_count = min(total_images, ((excess + q - 1) // q) * q)

    seen_index = 0
    out = []
    for msg in messages:
        if not isinstance(msg, dict) or not isinstance(msg.get("content"), list):
            out.append(msg)
            continue
        changed = False
        next_parts = []
        for part in msg["content"]:
            if isinstance(part, dict) and part.get("type") == "image_url":
                seen_index += 1
                if seen_index <= remove_count:
                    changed = True
                    next_parts.append({
                        "type": "text",
                        "text": "[image omitted from this request to stay inside the image limit (not a failed read); image #%d]" % seen_index,
                    })
                    continue
            next_parts.append(part)
        if not changed:
            out.append(msg)
            continue
        copied = dict(msg)
        if copied.get("role") in ("user", "tool") and all(
            isinstance(p, dict) and p.get("type") == "text" and isinstance(p.get("text"), str)
            for p in next_parts
        ):
            copied["content"] = "\n".join(p["text"] for p in next_parts)
        else:
            copied["content"] = next_parts
        out.append(copied)

    return out, remove_count


def _prepare_mistral_base(chat_body, upstream_model, cfg, compress_budget=None):
    """Build bucket-independent normalized Mistral payload + bounded Base64 image compression."""
    body = {}
    body["model"] = str(upstream_model or DEFAULT_MODEL).strip()
    messages, _id_map, rev_map = _normalize_messages(
        chat_body.get("messages"),
        replay_reasoning=bool(cfg.get("replay_reasoning", True)),
    )
    if not messages:
        raise MistralBadRequest("规范化后的 messages 为空")
    messages, _offloaded_images = _offload_excess_images(messages)
    messages, img_stats = wb_image_codec.compress_messages_images(
        messages,
        enabled=bool(cfg.get("image_compress_enabled", IMAGE_COMPRESS_ENABLED_DEFAULT)),
        max_edge=cfg.get("image_max_edge", IMAGE_MAX_EDGE_DEFAULT),
        min_kb=cfg.get("image_compress_min_kb", IMAGE_COMPRESS_MIN_KB_DEFAULT),
        quality=cfg.get("image_compress_quality", IMAGE_COMPRESS_QUALITY_DEFAULT),
        budget_seconds=(
            compress_budget
            if compress_budget is not None
            else wb_image_codec.DEFAULT_REQUEST_BUDGET_SECONDS
        ),
    )
    body["messages"] = messages
    body["stream"] = True

    temp = chat_body.get("temperature")
    if isinstance(temp, (int, float)) and not isinstance(temp, bool):
        body["temperature"] = float(temp)
    top_p = chat_body.get("top_p")
    # Mistral rejects greedy sampling (temperature == 0) combined with top_p
    if isinstance(top_p, (int, float)) and not isinstance(top_p, bool):
        if body.get("temperature") != 0.0:
            body["top_p"] = float(top_p)

    max_tokens = chat_body.get("max_tokens")
    if max_tokens is None:
        max_tokens = chat_body.get("max_completion_tokens")
    if max_tokens is None:
        max_tokens = chat_body.get("max_output_tokens")
    if isinstance(max_tokens, int) and not isinstance(max_tokens, bool) and max_tokens > 0:
        cap = _model_max_tokens_cap(body["model"])
        body["max_tokens"] = min(max_tokens, cap) if cap else max_tokens

    stop = chat_body.get("stop")
    if isinstance(stop, str) and stop:
        body["stop"] = [stop]
    elif isinstance(stop, list):
        clean_stop = [s for s in stop if isinstance(s, str) and s]
        if clean_stop:
            body["stop"] = clean_stop

    seed = chat_body.get("random_seed")
    if seed is None:
        seed = chat_body.get("seed")
    if isinstance(seed, int) and not isinstance(seed, bool):
        body["random_seed"] = seed

    for pkey in ("presence_penalty", "frequency_penalty"):
        pv = chat_body.get(pkey)
        if isinstance(pv, (int, float)) and not isinstance(pv, bool):
            body[pkey] = float(pv)

    resp_fmt = chat_body.get("response_format")
    if isinstance(resp_fmt, dict) and resp_fmt:
        body["response_format"] = resp_fmt

    tools = _normalize_tools(chat_body.get("tools"))
    if tools:
        body["tools"] = tools
        tc = chat_body.get("tool_choice")
        if tc is not None:
            if isinstance(tc, str) and tc in ("auto", "none", "any", "required"):
                body["tool_choice"] = tc
            elif isinstance(tc, dict):
                body["tool_choice"] = tc
        ptc = chat_body.get("parallel_tool_calls")
        if isinstance(ptc, bool):
            body["parallel_tool_calls"] = ptc

    effort = _normalize_reasoning_effort(_requested_effort(chat_body), body["model"])
    if effort:
        body["reasoning_effort"] = effort

    return body, rev_map, img_stats


def _apply_bucket_metadata(base_body, chat_body, cfg, bucket="vibe", session_key=None, message_id=None):
    """Shallow-copy *base_body* and attach bucket-specific Vibe/Studio billing attribution."""
    body = dict(base_body)
    raw_meta = chat_body.get("metadata")
    meta = {}
    if isinstance(raw_meta, dict):
        for mk, mv in raw_meta.items():
            if not isinstance(mk, str) or not mk.strip() or mv is None:
                continue
            if isinstance(mv, str):
                meta[mk] = mv
            elif isinstance(mv, bool):
                meta[mk] = "true" if mv else "false"
            elif isinstance(mv, (int, float)) and math.isfinite(mv):
                meta[mk] = str(mv)
    if bucket == "api":
        meta.pop("call_source", None)
    else:
        raw_cs = cfg.get("call_source")
        call_source = (DEFAULT_CALL_SOURCE if raw_cs is None else str(raw_cs)).strip()
        if call_source:
            meta["call_source"] = call_source
        if cfg.get("full_vibe_attribution"):
            vibe_ver = _vibe_version_from_cfg(cfg)
            defaults = {
                "call_type": "main_call",
                "host_kind": "local",
                "version": vibe_ver,
                "os": _VIBE_PLATFORM_OS,
                "arch": _VIBE_PLATFORM_ARCH,
                "agent_entrypoint": "cli",
                "agent_version": vibe_ver,
                "client_name": "vibe_client",
                "client_version": vibe_ver,
            }
            if _VIBE_PLATFORM_OS_VERSION:
                defaults["os_version"] = _VIBE_PLATFORM_OS_VERSION
            if session_key and "session_id" not in meta:
                sid = _to_deterministic_uuid(session_key)
                if sid:
                    defaults["session_id"] = sid
            if "message_id" not in meta:
                defaults["message_id"] = (
                    _to_deterministic_uuid(message_id)
                    if message_id
                    else str(uuid.uuid4())
                )
            for dk, dv in defaults.items():
                meta.setdefault(dk, dv)
    if meta:
        body["metadata"] = meta
    else:
        body.pop("metadata", None)
    return body


def prepare_mistral_payload(chat_body, upstream_model, cfg, bucket="vibe", session_key=None, compress_budget=None):
    """Build strict Mistral /v1/chat/completions payload + Vibe/Studio attribution."""
    base_body, rev_map, _img_stats = _prepare_mistral_base(
        chat_body, upstream_model, cfg, compress_budget=compress_budget
    )
    body = _apply_bucket_metadata(base_body, chat_body, cfg, bucket=bucket, session_key=session_key)
    return body, rev_map


def _extract_content_parts(content_list):
    """Extract thinking and text strings from Mistral array-form content."""
    thinking = []
    answer = []
    for item in content_list or []:
        if isinstance(item, str):
            answer.append(item)
            continue
        if not isinstance(item, dict):
            continue
        itype = item.get("type")
        if itype == "text" and isinstance(item.get("text"), str):
            answer.append(item["text"])
        elif itype == "thinking":
            sub = item.get("thinking")
            if isinstance(sub, list):
                for s in sub:
                    if isinstance(s, dict) and isinstance(s.get("text"), str):
                        thinking.append(s["text"])
            elif isinstance(sub, str):
                thinking.append(sub)
            elif isinstance(item.get("text"), str):
                thinking.append(item["text"])
        elif itype == "reasoning" and isinstance(item.get("text"), str):
            thinking.append(item["text"])
    return "".join(thinking), "".join(answer)


def _normalize_usage(raw_usage):
    if not isinstance(raw_usage, dict):
        return None
    prompt_t = int(raw_usage.get("prompt_tokens") or 0)
    comp_t = int(raw_usage.get("completion_tokens") or 0)
    total_t = int(raw_usage.get("total_tokens") or (prompt_t + comp_t))
    p_det = raw_usage.get("prompt_tokens_details") if isinstance(raw_usage.get("prompt_tokens_details"), dict) else {}
    cached_t = int(p_det.get("cached_tokens") or raw_usage.get("cached_tokens") or 0)
    c_det = raw_usage.get("completion_tokens_details") if isinstance(raw_usage.get("completion_tokens_details"), dict) else {}
    reason_t = int(c_det.get("reasoning_tokens") or raw_usage.get("reasoning_tokens") or 0)
    out = {
        "prompt_tokens": prompt_t,
        "completion_tokens": comp_t,
        "total_tokens": total_t,
    }
    if cached_t > 0 or "prompt_tokens_details" in raw_usage:
        out["prompt_tokens_details"] = {"cached_tokens": cached_t}
    if reason_t > 0 or "completion_tokens_details" in raw_usage:
        out["completion_tokens_details"] = {"reasoning_tokens": reason_t}
    return out


_SSE_FAST_PATH_REJECT_RE = re.compile(
    rb'"(?:tool_calls|error|thinking|reasoning)"\s*:'
    rb'|"(?:usage)"\s*:\s*\{'
    rb'|"(?:content)"\s*:\s*\['
    rb'|"(?:choices)"\s*:\s*\[\s*\]'
)


def _is_valid_utf8_bytes(data):
    if data.isascii():
        return True
    try:
        data.decode("utf-8")
        return True
    except UnicodeDecodeError:
        return False


class MistralStream:
    """Consume Mistral Chat Completions SSE and yield normalized OpenAI Chat SSE bytes."""

    def __init__(self, raw_resp, upstream_model, acct, pool, requested_model=None, bucket="vibe", deadline=None, session_key=None):
        self.raw = raw_resp
        self.model = str(upstream_model or DEFAULT_MODEL)
        self.requested_model = str(requested_model or self.model)
        self._fast_model_bytes = (
            (
                ('"model":' + json.dumps(self.requested_model, ensure_ascii=False)).encode("utf-8"),
                ('"model": ' + json.dumps(self.requested_model, ensure_ascii=False)).encode("utf-8"),
            )
            if self.requested_model and self.requested_model == self.model
            else ()
        )
        self.acct = acct
        self.pool = pool
        self.bucket = bucket
        self.session_key = session_key
        self._deadline = float(deadline) if deadline is not None else None
        self._wb_billed_model = self.model
        self._created = int(time.time())
        self._pending = deque()
        self._done = False
        self._close_lock = threading.Lock()
        self._closed = False
        self._released = False
        self._in_preflight = False
        self._penalized = False
        self._usage = None
        self._stats_recorded = False
        self._session_usage_recorded = False
        self._tool_index_map = {}
        self._next_tool_index = 0
        self._last_tool_index = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    def _record_session_tokens_once(self, usage_dict):
        if not self.session_key or self.pool is None or not isinstance(usage_dict, dict):
            return
        pt = usage_dict.get("prompt_tokens")
        if pt is None:
            return
        try:
            pt_int = int(pt)
        except (TypeError, ValueError):
            return
        with self._close_lock:
            if self._session_usage_recorded:
                return
            self._session_usage_recorded = True
        try:
            if pt_int > 0:
                self.pool.note_session_usage(self.session_key, pt_int, exact=True)
            else:
                # Missing/zero prompt_tokens must NOT overwrite an existing large session with 0
                self.pool.note_session_usage(self.session_key, None, exact=False)
        except Exception:
            pass

    def close(self):
        with self._close_lock:
            need_close = not self._closed
            need_release = not self._released
            already_recorded = self._session_usage_recorded
            self._closed = True
            self._released = True
        if need_close:
            try:
                self.raw.close()
            except Exception:
                pass
        if isinstance(self._usage, dict):
            self._record_session_tokens_once(self._usage)
        elif not already_recorded and not getattr(self, "_suppress_session_touch", False) and self.session_key and self.pool is not None:
            # Refresh last_active on early client abort without usage block
            try:
                self.pool.note_session_usage(self.session_key, None, exact=False)
            except Exception:
                pass
        if need_release and self.pool is not None:
            try:
                self.pool.release(self.acct)
            except Exception:
                pass

    def finish_credit_sample(self, usage=None):
        base = dict(usage) if isinstance(usage, dict) else (dict(self._usage) if isinstance(self._usage, dict) else {})
        if base:
            self._record_session_tokens_once(base)
        if not self._stats_recorded and base:
            self._stats_recorded = True
            if self.acct is not None and self.pool is not None:
                self.acct.record_usage_stats(base, bucket=self.bucket)
                self.pool.maybe_save_state_debounced()
        return base

    def _penalize_midstream(self, exc):
        if not self._in_preflight and not self._penalized and self.pool is not None:
            self._penalized = True
            try:
                self.pool.note_failure(self.acct, exc, bucket=self.bucket)
            except Exception:
                pass

    def _normalize_tool_calls(self, raw_tcs):
        norm_tcs = []
        for tc in raw_tcs:
            if not isinstance(tc, dict):
                continue
            tcc = dict(tc)
            if isinstance(tcc.get("index"), int) and not isinstance(tcc.get("index"), bool):
                idx = tcc["index"]
                self._last_tool_index = idx
                self._next_tool_index = max(self._next_tool_index, idx + 1)
            else:
                tc_id = str(tcc.get("id") or "").strip()
                if tc_id:
                    if tc_id not in self._tool_index_map:
                        self._tool_index_map[tc_id] = self._next_tool_index
                        self._next_tool_index += 1
                    idx = self._tool_index_map[tc_id]
                    self._last_tool_index = idx
                    tcc["index"] = idx
                elif self._last_tool_index is not None:
                    tcc["index"] = self._last_tool_index
                else:
                    idx = self._next_tool_index
                    self._next_tool_index += 1
                    self._last_tool_index = idx
                    tcc["index"] = idx
            fn = tcc.get("function")
            if isinstance(fn, dict) and "arguments" in fn and not isinstance(fn["arguments"], str):
                fn_copy = dict(fn)
                fn_copy["arguments"] = _stringify_arguments(fn["arguments"])
                tcc["function"] = fn_copy
            norm_tcs.append(tcc)
        return norm_tcs

    def _convert_nonstream_completion(self, obj):
        """Convert a full non-stream Chat Completion JSON payload into SSE delta chunks."""
        usage = _normalize_usage(obj.get("usage"))
        if usage:
            self._usage = usage
        resp_id = str(obj.get("id") or ("chatcmpl-mistral-%d" % self._created))
        created = int(obj.get("created") or self._created)
        choices = obj.get("choices") or []
        chunks = []
        for ch in choices:
            if not isinstance(ch, dict):
                continue
            msg = ch.get("message") if isinstance(ch.get("message"), dict) else {}
            delta = {"role": str(msg.get("role") or "assistant")}
            raw_c = msg.get("content")
            if isinstance(raw_c, list):
                think_s, ans_s = _extract_content_parts(raw_c)
                if think_s:
                    delta["reasoning_content"] = think_s
                if ans_s:
                    delta["content"] = ans_s
            elif isinstance(raw_c, str) and raw_c:
                delta["content"] = raw_c
            if isinstance(msg.get("reasoning_content"), str) and msg["reasoning_content"] and "reasoning_content" not in delta:
                delta["reasoning_content"] = msg["reasoning_content"]
            if isinstance(msg.get("tool_calls"), list) and msg["tool_calls"]:
                delta["tool_calls"] = self._normalize_tool_calls(msg["tool_calls"])
            frame = {
                "id": resp_id,
                "object": "chat.completion.chunk",
                "created": created,
                "model": self.requested_model,
                "choices": [{"index": int(ch.get("index") or 0), "delta": delta, "finish_reason": ch.get("finish_reason") or "stop"}],
            }
            if usage:
                frame["usage"] = usage
            chunks.append(("data: " + json.dumps(frame, ensure_ascii=False) + "\n\n").encode("utf-8", "replace"))
        return chunks

    def _transform_event(self, event):
        if not isinstance(event, dict):
            return None
        if isinstance(event.get("error"), dict) and event["error"]:
            msg = _extract_error_message(event)
            exc = MistralQuotaError(msg, status=402) if _is_quota_message(msg) else MistralUnavailable(msg, status=502)
            self._penalize_midstream(exc)
            raise exc

        usage = _normalize_usage(event.get("usage"))
        if usage:
            self._usage = usage

        out = dict(event)
        out["model"] = self.requested_model
        if usage:
            out["usage"] = usage

        choices = out.get("choices")
        if isinstance(choices, list) and choices:
            new_choices = []
            for ch in choices:
                if not isinstance(ch, dict):
                    new_choices.append(ch)
                    continue
                ch_copy = dict(ch)
                delta = ch_copy.get("delta")
                if isinstance(delta, dict):
                    nd = dict(delta)
                    if isinstance(delta.get("content"), list):
                        think_s, ans_s = _extract_content_parts(delta["content"])
                        nd.pop("content", None)
                        if think_s:
                            nd["reasoning_content"] = think_s
                        if ans_s:
                            nd["content"] = ans_s
                    if isinstance(delta.get("tool_calls"), list):
                        nd["tool_calls"] = self._normalize_tool_calls(delta["tool_calls"])
                    ch_copy["delta"] = nd
                new_choices.append(ch_copy)
            out["choices"] = new_choices

        return ("data: " + json.dumps(out, ensure_ascii=False) + "\n\n").encode("utf-8", "replace")

    def _read_next_chunk(self):
        while True:
            if self._deadline is not None:
                rem = self._deadline - time.monotonic()
                if rem <= 0:
                    self._done = True
                    raise TimeoutError("流式响应超过总超时上限")
                _set_response_timeout(self.raw, max(0.2, rem))
            line = self.raw.readline()
            if not line:
                self._done = True
                return None
            stripped = line.strip()
            if not stripped or stripped.startswith(b":"):
                continue
            if stripped.startswith(b"{"):
                rest = self.raw.read(NONSTREAM_BODY_MAX) or b""
                try:
                    obj = json.loads((stripped + rest).decode("utf-8", "replace"))
                except Exception:
                    exc = MistralUnavailable("上游返回异常非 SSE 响应", status=502)
                    self._penalize_midstream(exc)
                    raise exc
                if isinstance(obj, dict) and obj.get("error"):
                    msg = _extract_error_message(obj)
                    exc = MistralQuotaError(msg, status=402) if _is_quota_message(msg) else MistralUnavailable(msg, status=502)
                    self._penalize_midstream(exc)
                    raise exc
                self._done = True
                if isinstance(obj, dict) and isinstance(obj.get("choices"), list) and obj["choices"]:
                    chunks = self._convert_nonstream_completion(obj)
                    if chunks:
                        for extra in chunks[1:]:
                            self._pending.append(extra)
                        return chunks[0]
                return None
            if not stripped.startswith(b"data:"):
                continue
            data = stripped[5:].strip()
            if not data:
                continue
            if data == b"[DONE]":
                self._done = True
                self._drain_eof_for_keepalive()
                return None
            # Zero-parse fast path for post-preflight plain-text delta frames when
            # requested_model == upstream_model and the exact model field appears
            # once without object-usage/tool_calls/error/thinking/reasoning/array-content.
            # Preflight always runs through the full JSON slow path so HTTP 200 is
            # never committed on malformed or invalid first frames.
            if (
                not self._in_preflight
                and self._fast_model_bytes
                and data.startswith(b"{")
                and data.endswith(b"}")
                and b'"choices"' in data
                and b'"delta"' in data
                and data.count(b'"model"') == 1
                and any(pat in data for pat in self._fast_model_bytes)
                and _SSE_FAST_PATH_REJECT_RE.search(data) is None
                and _is_valid_utf8_bytes(data)
            ):
                return b"data: " + data + b"\n\n"
            try:
                obj = json.loads(data.decode("utf-8", "replace"))
            except Exception:
                continue
            chunk = self._transform_event(obj)
            if chunk is not None:
                return chunk

    def _drain_eof_for_keepalive(self):
        """Consume trailing blank line + HTTP/1.1 chunked EOF after `data: [DONE]`.

        Without draining through the 0-byte final chunk, `_PooledResponse._chunked_done`
        remains False and `wb_upstream_pool` discards 100% of Mistral SSE connections
        instead of returning them to the keep-alive pool.
        """
        raw = self.raw
        if raw is None:
            return
        try:
            isclosed = getattr(raw, "isclosed", None)
            if callable(isclosed) and isclosed():
                return
        except Exception:
            pass
        try:
            _set_response_timeout(raw, 0.25)
        except Exception:
            pass
        try:
            for _ in range(4):
                tail = raw.read(256)
                if not tail:
                    break
        except Exception:
            pass

    def preflight(self):
        """Wait for first valid SSE frame before headers are sent downstream."""
        self._in_preflight = True
        try:
            while not self._done:
                chunk = self._read_next_chunk()
                if chunk is not None:
                    self._pending.append(chunk)
                    return
            if not self._pending:
                err = MistralUnavailable("上游返回空流，无有效输出内容", status=502, code="empty_stream")
                err._wb_pool_reused = getattr(self.raw, "_wb_pool_reused", None)
                raise err
        finally:
            self._in_preflight = False

    def __iter__(self):
        while self._pending:
            yield self._pending.popleft()
        while not self._done:
            chunk = self._read_next_chunk()
            if chunk is not None:
                yield chunk
        yield b"data: [DONE]\n\n"


# ---------------------------------------------------------------------------
# Account Model & Multi-Account Dual-Pool Scheduler
# ---------------------------------------------------------------------------


def _meter_of(raw_budget):
    if not isinstance(raw_budget, dict):
        return None
    pct = raw_budget.get("usage_percentage")
    total = raw_budget.get("initial_budget")
    pct_val = float(pct) if isinstance(pct, (int, float)) and not isinstance(pct, bool) else None
    total_val = float(total) if isinstance(total, (int, float)) and not isinstance(total, bool) else None
    used_val = round((pct_val / 100.0) * total_val, 4) if (pct_val is not None and total_val is not None) else None
    rem_val = round(max(0.0, total_val - used_val), 4) if (used_val is not None and total_val is not None) else None
    return {
        "percent": round(pct_val, 2) if pct_val is not None else None,
        "total": round(total_val, 2) if total_val is not None else None,
        "used": used_val,
        "remaining": rem_val,
        "currency": str(raw_budget.get("currency") or "USD"),
        "reset_at": str(raw_budget.get("reset_at") or ""),
        "payg_enabled": bool(raw_budget.get("payg_enabled", False)),
    }


class MistralAccount:
    def __init__(self, auth_doc, state=None):
        self._lock = threading.Lock()
        self.uid = _safe_uid(auth_doc.get("uid"))
        self.label = str(auth_doc.get("label") or auth_doc.get("name") or self.uid).strip() or self.uid
        self.api_key = str(auth_doc.get("apiKey") or auth_doc.get("api_key") or "").strip()
        self.studio_api_key = str(auth_doc.get("studioApiKey") or auth_doc.get("studio_api_key") or "").strip()
        self.base_url = str(auth_doc.get("baseUrl") or auth_doc.get("base_url") or "").strip().rstrip("/")
        ch = str(auth_doc.get("channelMode") or auth_doc.get("channel_mode") or "").strip().lower()
        self.channel_mode = ch if ch in VALID_ACCOUNT_CHANNEL_MODES else ""
        self.priority = _clamped_int(auth_doc.get("priority"), 100, -1000, 1000)
        self.proxy_slot = str(auth_doc.get("proxySlot") or auth_doc.get("proxy_slot") or "").strip()
        self.proxy_url = ""
        self.note = str(auth_doc.get("note") or "")
        self.created_at = str(auth_doc.get("createdAt") or wb_time.iso_seconds(time.time()))

        st = state if isinstance(state, dict) else {}
        self.disabled = bool(st.get("disabled", False))
        self.disabled_reason = str(st.get("disabled_reason") or "")
        self.cool_until = float(st.get("cool_until") or 0.0)
        self.cool_reason = str(st.get("cool_reason") or "")
        self.vibe_cool_until = float(st.get("vibe_cool_until") or 0.0)
        self.api_cool_until = float(st.get("api_cool_until") or 0.0)
        self.last_error = str(st.get("last_error") or "")
        self.consec_errors = int(st.get("consec_errors") or 0)
        self.plan = str(st.get("plan") or "")
        self.payg = bool(st.get("payg", False))
        self.vibe_payg = bool(st.get("vibe_payg", False))
        self.vibe_quota = st.get("vibe_quota") if isinstance(st.get("vibe_quota"), dict) else None
        self.studio_quota = st.get("studio_quota") if isinstance(st.get("studio_quota"), dict) else None
        self.budget_updated_at = float(st.get("budget_updated_at") or 0.0)
        self.budget_error = str(st.get("budget_error") or "")
        self._served_models = []
        self._served_models_lower = frozenset()
        self.served_models = list(st.get("served_models") or [])
        self.rate_limits = dict(st.get("rate_limits") or {})
        raw_stats = st.get("stats") if isinstance(st.get("stats"), dict) else {}
        self.stats = {
            "requests": int(raw_stats.get("requests") or 0),
            "vibe_requests": int(raw_stats.get("vibe_requests") or 0),
            "api_requests": int(raw_stats.get("api_requests") or 0),
            "input_tokens": int(raw_stats.get("input_tokens") or 0),
            "cached_tokens": int(raw_stats.get("cached_tokens") or 0),
            "output_tokens": int(raw_stats.get("output_tokens") or 0),
            "errors": int(raw_stats.get("errors") or 0),
            "last_used_at": float(raw_stats.get("last_used_at") or 0.0),
        }
        self.in_flight = 0
        self.last_used_monotonic = 0.0
        self._transient_count = 0
        self._transient_last_at = 0.0
        self._cool_set_at = 0.0
        self._vibe_cool_set_at = 0.0
        self._api_cool_set_at = 0.0
        self._drift_vibe_ok = 0
        self._drift_api_ok = 0
        self._drift_last_api_at = 0.0
        self._drift_baseline = None
        self._drift_alert = None

    def reset_drift_state_locked(self):
        self._drift_baseline = None
        self._drift_alert = None

    def note_api_activity(self, now_ts=None):
        ts = float(now_ts if now_ts is not None else time.time())
        with self._lock:
            self._drift_api_ok += 1
            if ts > self._drift_last_api_at:
                self._drift_last_api_at = ts

    @property
    def served_models(self):
        return self._served_models

    @served_models.setter
    def served_models(self, models):
        cleaned = [str(m).strip() for m in (models or []) if str(m or "").strip()]
        self._served_models = cleaned
        self._served_models_lower = frozenset(m.lower() for m in cleaned)

    @property
    def nickname(self):
        return self.label

    @property
    def email(self):
        return self.label if "@" in self.label else ""

    def has_separate_studio_key(self):
        return bool(self.studio_api_key and self.api_key and self.studio_api_key != self.api_key)

    def effective_base_url(self, cfg):
        return (self.base_url or cfg.get("api_base") or DEFAULT_API_BASE).rstrip("/")

    def key_for_bucket(self, bucket):
        if bucket == "api" and self.studio_api_key:
            return self.studio_api_key
        return self.api_key or self.studio_api_key

    def effective_channel_mode(self, cfg):
        if self.channel_mode in VALID_BUDGET_MODES:
            return self.channel_mode
        g = str(cfg.get("budget_fallback_mode") or DEFAULT_BUDGET_FALLBACK_MODE).strip().lower()
        return g if g in VALID_BUDGET_MODES else DEFAULT_BUDGET_FALLBACK_MODE

    def bucket_exhausted(self, bucket):
        if bucket == "api":
            m = self.studio_quota
            if not isinstance(m, dict) or m.get("percent") is None:
                return False
            if self.payg or m.get("payg_enabled"):
                return False
            return float(m["percent"]) >= 99.9
        m = self.vibe_quota
        if not isinstance(m, dict) or m.get("percent") is None:
            return False
        if self.vibe_payg or m.get("payg_enabled"):
            return False
        return float(m["percent"]) >= 99.9

    def bucket_usage_percent(self, bucket):
        m = self.studio_quota if bucket == "api" else self.vibe_quota
        if isinstance(m, dict) and isinstance(m.get("percent"), (int, float)):
            return float(m["percent"])
        return 0.0

    def model_match_rank(self, model_id):
        """Three-state model support rank: 0=explicitly served, 1=unsynced, 2=explicitly missing."""
        mid = str(model_id or "").strip().lower()
        if not mid:
            return 0
        with self._lock:
            served_lower = self._served_models_lower
        if not served_lower:
            return 1
        return 0 if mid in served_lower else 2

    def supports_model(self, model_id):
        """Return True when served_models is unknown (not yet synced) or includes model_id."""
        return self.model_match_rank(model_id) < 2

    def record_usage_stats(self, usage, bucket="vibe"):
        if not isinstance(usage, dict):
            return
        pt = int(usage.get("prompt_tokens") or 0)
        ct = int(usage.get("completion_tokens") or 0)
        p_det = usage.get("prompt_tokens_details") if isinstance(usage.get("prompt_tokens_details"), dict) else {}
        cached = int(p_det.get("cached_tokens") or 0)
        with self._lock:
            self.stats["requests"] += 1
            if bucket == "api":
                self.stats["api_requests"] += 1
            else:
                self.stats["vibe_requests"] += 1
            self.stats["input_tokens"] += max(0, pt)
            self.stats["cached_tokens"] += max(0, cached)
            self.stats["output_tokens"] += max(0, ct)
            self.stats["last_used_at"] = time.time()

    def to_auth_doc(self):
        with self._lock:
            return {
                "uid": self.uid,
                "label": self.label,
                "apiKey": self.api_key,
                "studioApiKey": self.studio_api_key,
                "baseUrl": self.base_url,
                "channelMode": self.channel_mode,
                "priority": self.priority,
                "proxySlot": self.proxy_slot,
                "note": self.note,
                "createdAt": self.created_at,
            }

    def to_state_doc(self):
        with self._lock:
            return {
                "disabled": self.disabled,
                "disabled_reason": self.disabled_reason,
                "cool_until": self.cool_until,
                "cool_reason": self.cool_reason,
                "vibe_cool_until": self.vibe_cool_until,
                "api_cool_until": self.api_cool_until,
                "last_error": self.last_error,
                "consec_errors": self.consec_errors,
                "plan": self.plan,
                "payg": self.payg,
                "vibe_payg": self.vibe_payg,
                "vibe_quota": self.vibe_quota,
                "studio_quota": self.studio_quota,
                "budget_updated_at": self.budget_updated_at,
                "budget_error": self.budget_error,
                "served_models": list(self.served_models),
                "rate_limits": dict(self.rate_limits),
                "stats": dict(self.stats),
            }

    def to_public_dict(
        self,
        cfg,
        active_sessions=0,
        max_sessions=0,
        in_core=False,
        max_concurrent=None,
        soonest_session_expiry=None,
        small_sessions=0,
    ):
        now = time.time()
        eff_max_conc = int(max_concurrent or (cfg.get("max_concurrent") if isinstance(cfg, dict) else None) or DEFAULT_MAX_CONCURRENT)
        with self._lock:
            if self.disabled:
                status = "disabled"
            elif self.cool_until > now:
                status = "cooling"
            else:
                status = "ready"
            eff_mode = self.effective_channel_mode(cfg)
            if eff_mode == "api_only":
                active_bucket = "api"
            elif eff_mode == "vibe_only":
                active_bucket = "vibe"
            else:
                active_bucket = "api" if (self.bucket_exhausted("vibe") or self.vibe_cool_until > now) else "vibe"

            return {
                "uid": self.uid,
                "label": self.label,
                "nickname": self.label,
                "masked_key": _mask_secret(self.api_key),
                "has_studio_key": bool(self.studio_api_key),
                "masked_studio_key": _mask_secret(self.studio_api_key),
                "base_url": self.effective_base_url(cfg),
                "channel_mode": self.channel_mode,
                "effective_channel_mode": eff_mode,
                "active_bucket": active_bucket,
                "priority": self.priority,
                "proxy_slot": self.proxy_slot,
                "note": self.note,
                "status": status,
                "disabled": self.disabled,
                "disabled_reason": self.disabled_reason,
                "cool_remaining": max(0, int(self.cool_until - now)),
                "cool_reason": self.cool_reason,
                "vibe_cool_remaining": max(0, int(self.vibe_cool_until - now)),
                "api_cool_remaining": max(0, int(self.api_cool_until - now)),
                "last_error": self.last_error,
                "plan": self.plan,
                "payg": self.payg,
                "vibe_payg": self.vibe_payg,
                "vibe_quota": dict(self.vibe_quota) if isinstance(self.vibe_quota, dict) else None,
                "studio_quota": dict(self.studio_quota) if isinstance(self.studio_quota, dict) else None,
                "budget_updated_at": wb_time.iso_seconds(self.budget_updated_at) if self.budget_updated_at else "",
                "budget_error": self.budget_error,
                "served_models_count": len(self.served_models),
                "rate_limits": dict(self.rate_limits) if isinstance(self.rate_limits, dict) else {},
                "in_flight": self.in_flight,
                "max_concurrent": eff_max_conc,
                "active_sessions": int(active_sessions),
                "max_sessions": int(max_sessions),
                "soonest_session_expiry": soonest_session_expiry,
                "small_sessions": int(small_sessions or 0),
                "in_core": bool(in_core),
                "vibe_drift": dict(self._drift_alert) if isinstance(self._drift_alert, dict) else None,
                "stats": dict(self.stats),
                "created_at": self.created_at,
            }


def save_auth(accounts_dir, auth_doc):
    uid = _safe_uid(auth_doc.get("uid"))
    if not uid:
        raise MistralBadRequest("无效的账号 UID")
    path = _auth_path(accounts_dir, uid)
    _atomic_write_json(path, auth_doc, mode=0o600)
    return path


class MistralPoolPolicy(wb_core_pool.DefaultPoolPolicy):
    """Mistral-specific scheduling hooks on top of wb_core_pool.DefaultPoolPolicy."""

    def bucket_priority_order(self, cfg=None):
        return ("vibe", "api")

    def prefer_bucket_globally(self, cfg=None):
        # Per-account independent active bucket: each account still prefers its own Vibe
        # bucket before its own Studio(api) bucket, while accounts that already transitioned
        # to Studio participate equally across the whole pool without starving or breaking
        # warm sticky sessions.
        return False

    def buckets_for(self, acct, cfg=None):
        mode = acct.effective_channel_mode(cfg or {})
        if mode == "vibe_only":
            return ("vibe",)
        if mode == "api_only":
            return ("api",)
        return ("vibe", "api")

    def bucket_available(self, acct, bucket, now, cfg=None, ignore_exhausted=False):
        if bucket not in self.buckets_for(acct, cfg=cfg):
            return False
        if not acct.key_for_bucket(bucket):
            return False
        b_cool = acct.api_cool_until if bucket == "api" else acct.vibe_cool_until
        if b_cool > now:
            return False
        if not ignore_exhausted and acct.bucket_exhausted(bucket):
            return False
        return True

    def _active_bucket_for(self, acct, cfg=None, now=None):
        ts = time.time() if now is None else float(now)
        buckets = self.buckets_for(acct, cfg=cfg)
        for bucket in buckets:
            if self.bucket_available(acct, bucket, ts, cfg=cfg, ignore_exhausted=False):
                return bucket
        for bucket in buckets:
            if self.bucket_available(acct, bucket, ts, cfg=cfg, ignore_exhausted=True):
                return bucket
        return buckets[0] if buckets else "vibe"

    def core_promotion_sort_key(self, acct, cfg=None, now=None):
        active_bucket = self._active_bucket_for(acct, cfg=cfg, now=now)
        return (-acct.priority, acct.bucket_usage_percent(active_bucket), acct.uid)

    def supports_model(self, acct, model):
        return acct.supports_model(model)

    def model_match_rank(self, acct, model):
        return acct.model_match_rank(model) if model else 0

    def rank_key(self, acct, bucket, model=None, max_concurrent=DEFAULT_MAX_CONCURRENT, cfg=None):
        in_flight = acct.in_flight
        over_cap = 1 if in_flight >= max(1, int(max_concurrent or 1)) else 0
        return (
            self.model_match_rank(acct, model),
            over_cap,
            -acct.priority,
            in_flight,
            acct.bucket_usage_percent(bucket),
            acct.last_used_monotonic,
        )


def _pool_config_from_dict(cfg):
    cfg = cfg if isinstance(cfg, dict) else {}
    return wb_core_pool.PoolConfig(
        core_pool_size=cfg.get("core_pool_size", CORE_POOL_SIZE_DEFAULT),
        core_max_sessions=cfg.get("core_max_sessions", CORE_MAX_SESSIONS_DEFAULT),
        core_session_ttl_minutes=cfg.get("core_session_ttl_minutes", CORE_SESSION_TTL_DEFAULT),
        max_concurrent=cfg.get("max_concurrent", DEFAULT_MAX_CONCURRENT),
        evict_small_tokens=cfg.get("evict_small_tokens", EVICT_SMALL_TOKENS_DEFAULT),
        evict_idle_minutes=cfg.get("evict_idle_minutes", EVICT_IDLE_MINUTES_DEFAULT),
    )


class MistralPool:
    def __init__(self, accounts_dir):
        self.accounts_dir = os.path.abspath(accounts_dir)
        self.store_dir = _store_dir(self.accounts_dir)
        self._lock = threading.RLock()
        self.accounts = []
        self._by_uid = {}
        cfg = load_config(self.accounts_dir)
        p_cfg = _pool_config_from_dict(cfg)
        self.affinity = wb_accounts.SessionAffinity(
            ttl=7200 if p_cfg.core_pool_size <= 0 else p_cfg.core_session_ttl_seconds
        )
        self._policy = MistralPoolPolicy()
        self._scheduler = wb_core_pool.CorePoolScheduler(
            self.affinity,
            policy=self._policy,
            concurrency_policy=wb_core_pool.OverflowEvictConcurrencyPolicy(),
            config=p_cfg,
            lock=self._lock,
        )
        # Backward-compatible attribute aliases for tests & diagnostic views
        self._core_slots = self._scheduler._core_slots
        self._proxy_slots_sig = None
        self._last_state_save = 0.0
        self.reload()

    @property
    def _core_size(self):
        return self._scheduler.core_size

    @property
    def _core_max_sessions(self):
        return self._scheduler.core_max_sessions

    @property
    def _core_ttl_seconds(self):
        return self._scheduler.core_ttl_seconds

    def _state_path(self):
        return os.path.join(self.store_dir, STATE_FILE)

    def snapshot_accounts(self):
        """Return a thread-safe shallow copy of accounts."""
        with self._lock:
            return list(self.accounts)

    def _proxy_settings_sig(self):
        try:
            sp = wb_settings.settings_path(self.accounts_dir)
            st = os.stat(sp)
            return (st.st_mtime_ns, st.st_size)
        except OSError:
            return None

    def _resolve_proxy_urls_locked(self, force=False):
        sig = self._proxy_settings_sig()
        if not force and sig is not None and sig == self._proxy_slots_sig:
            return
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
            with acct._lock:
                slot = slot_map.get(acct.proxy_slot) if acct.proxy_slot else None
                acct.proxy_url = str(slot.get("url") or "").strip() if isinstance(slot, dict) else ""
        self._proxy_slots_sig = sig

    def reload(self):
        os.makedirs(self.store_dir, exist_ok=True)
        state_map = _read_json(self._state_path(), {})
        if not isinstance(state_map, dict):
            state_map = {}
        loaded = []
        by_uid = {}
        skip = frozenset((CONFIG_FILE, STATE_FILE, CATALOG_FILE))
        for name in sorted(os.listdir(self.store_dir)):
            if not name.endswith(".json") or name in skip or name.startswith("."):
                continue
            doc = _read_json(os.path.join(self.store_dir, name))
            if not isinstance(doc, dict):
                continue
            uid = _safe_uid(doc.get("uid") or os.path.splitext(name)[0])
            if not uid or uid in by_uid:
                continue
            doc["uid"] = uid
            acct = MistralAccount(doc, state=state_map.get(uid))
            if not acct.api_key and not acct.studio_api_key:
                continue
            loaded.append(acct)
            by_uid[uid] = acct
        with self._lock:
            self.accounts = loaded
            self._by_uid = by_uid
            self._resolve_proxy_urls_locked(force=True)

    def save_state(self):
        with self._lock:
            data = {a.uid: a.to_state_doc() for a in self.accounts}
            self._last_state_save = time.monotonic()
        try:
            _atomic_write_json(self._state_path(), data, mode=0o600)
        except OSError:
            pass

    def maybe_save_state_debounced(self):
        if (time.monotonic() - self._last_state_save) >= STATS_SAVE_INTERVAL:
            self.save_state()

    def get(self, uid):
        with self._lock:
            return self._by_uid.get(str(uid or "").strip())

    def upsert(self, auth_doc):
        uid = _safe_uid(auth_doc.get("uid"))
        if not uid:
            uid = "ms_" + secrets.token_hex(6)
            auth_doc = dict(auth_doc)
            auth_doc["uid"] = uid
        save_auth(self.accounts_dir, auth_doc)
        with self._lock:
            existing = self._by_uid.get(uid)
            if existing is not None:
                with existing._lock:
                    old_api_key = existing.api_key
                    old_studio_key = existing.studio_api_key
                    old_ch = existing.channel_mode
                    if auth_doc.get("label"):
                        existing.label = str(auth_doc["label"]).strip()
                    if auth_doc.get("apiKey"):
                        existing.api_key = str(auth_doc["apiKey"]).strip()
                    if "studioApiKey" in auth_doc and auth_doc["studioApiKey"] is not None:
                        existing.studio_api_key = str(auth_doc["studioApiKey"]).strip()
                    if "baseUrl" in auth_doc and auth_doc["baseUrl"] is not None:
                        existing.base_url = str(auth_doc["baseUrl"]).strip().rstrip("/")
                    if "channelMode" in auth_doc:
                        ch = str(auth_doc["channelMode"] or "").strip().lower()
                        if ch in VALID_ACCOUNT_CHANNEL_MODES:
                            existing.channel_mode = ch
                    if (
                        existing.api_key != old_api_key
                        or existing.studio_api_key != old_studio_key
                        or existing.channel_mode != old_ch
                    ):
                        existing.reset_drift_state_locked()
                    if "priority" in auth_doc and auth_doc["priority"] is not None:
                        existing.priority = _clamped_int(auth_doc["priority"], existing.priority, -1000, 1000)
                    if "proxySlot" in auth_doc and auth_doc["proxySlot"] is not None:
                        existing.proxy_slot = str(auth_doc["proxySlot"]).strip()
                    if "note" in auth_doc and auth_doc["note"] is not None:
                        existing.note = str(auth_doc["note"])
                    existing.disabled = False
                    existing.disabled_reason = ""
                    existing.cool_until = 0.0
                    existing.cool_reason = ""
                    existing.vibe_cool_until = 0.0
                    existing.api_cool_until = 0.0
                    existing.consec_errors = 0
                    existing.last_error = ""
                acct = existing
            else:
                acct = MistralAccount(auth_doc)
                self.accounts.append(acct)
                self._by_uid[uid] = acct
            self._resolve_proxy_urls_locked(force=True)
            self._scheduler.mark_dirty()
        self.save_state()
        return acct

    def prune_account(self, uid, reason="prune"):
        """Remove *uid* from core slots & SessionAffinity and mark Redis core state dirty."""
        with self._lock:
            self._scheduler.prune_account(uid, reason=reason)
            self._scheduler.mark_dirty()

    def remove(self, uid):
        uid = str(uid or "").strip()
        with self._lock:
            acct = self._by_uid.pop(uid, None)
            if acct is None:
                raise MistralNotFound("找不到 Mistral 账号：%s" % uid)
            self.accounts = [a for a in self.accounts if a.uid != uid]
            self.prune_account(uid, reason="removed")
        path = _auth_path(self.accounts_dir, uid)
        if os.path.exists(path):
            try:
                os.unlink(path)
            except OSError:
                pass
        self.save_state()
        return {"ok": True, "uid": uid}

    # ---- Core Pool & Redis State Sync (delegated to wb_core_pool.CorePoolScheduler) ----

    def apply_core_pool(self, size=None, max_sessions=None, ttl_minutes=None, config=None, inflight_keys=None):
        cfg = dict(config) if isinstance(config, dict) else load_config(self.accounts_dir)
        if size is not None:
            cfg["core_pool_size"] = size
        if max_sessions is not None:
            cfg["core_max_sessions"] = max_sessions
        if ttl_minutes is not None:
            cfg["core_session_ttl_minutes"] = ttl_minutes
        self._scheduler.apply_config(_pool_config_from_dict(cfg), inflight_keys=inflight_keys)

    def mark_core_state_dirty(self):
        """Called by wb_redis_state when a flush fails so next tick retries."""
        self._scheduler.mark_dirty()

    def ensure_core_slots_for_view(self, now=None, config=None):
        cfg = config if isinstance(config, dict) else load_config(self.accounts_dir)
        with self._lock:
            accounts = list(self.accounts)
        return self._scheduler.ensure_core_slots(accounts, cfg=cfg, now=now)

    def core_pool_status(self, config=None):
        cfg = config if isinstance(config, dict) else load_config(self.accounts_dir)
        self.apply_core_pool(config=cfg)
        with self._lock:
            accounts = list(self.accounts)
        return self._scheduler.status(accounts, cfg=cfg)

    def export_core_state(self, force=False):
        return self._scheduler.export_state(force=force)

    def restore_core_state(self, payload):
        with self._lock:
            valid_uids = {a.uid for a in self.accounts if a.uid and not a.disabled}
        return self._scheduler.restore_state(payload, valid_uids=valid_uids)

    # ---- Rate Limit Capture & Candidate Selection ----

    def capture_rate_limits(self, acct, headers, status, bucket="vibe", is_quota_error=False, apply_cooldown=True):
        if not headers:
            return False
        now = time.time()
        h = _headers_lower(headers)
        rpm_limit = _parse_optional_int(_first_header(h, RPM_LIMIT_HEADERS))
        rpm_rem_raw = _first_header(h, RPM_REM_HEADERS)
        rpm_rem = _parse_optional_int(rpm_rem_raw)
        rpm_reset = _first_header(h, RPM_RESET_HEADERS)
        tpm_limit = _parse_optional_int(_first_header(h, TPM_LIMIT_HEADERS))
        tpm_rem_raw = _first_header(h, TPM_REM_HEADERS)
        tpm_rem = _parse_optional_int(tpm_rem_raw)
        tpm_reset = _first_header(h, TPM_RESET_HEADERS)

        has_rpm = any(v is not None for v in (rpm_limit, rpm_rem, rpm_reset))
        has_tpm = any(v is not None for v in (tpm_limit, tpm_rem, tpm_reset))

        # Only trust Retry-After on HTTP 429 (Cloudflare 5xx often injects misleading Retry-After)
        retry_after = h.get("retry-after") if (int(status or 0) == 429 and not is_quota_error) else None
        retry_until = _parse_reset_epoch(retry_after, now=now) if retry_after else 0.0

        exhausted_reset = 0.0
        if apply_cooldown and not is_quota_error:
            for rem_val, rst_s in ((rpm_rem, rpm_reset), (tpm_rem, tpm_reset)):
                if rem_val is not None and rem_val <= 0:
                    ts = _parse_reset_epoch(rst_s, now=now)
                    if ts > exhausted_reset:
                        exhausted_reset = ts

        updated = False
        with acct._lock:
            if has_rpm or has_tpm:
                rl = dict(acct.rate_limits) if isinstance(acct.rate_limits, dict) else {}
                if has_rpm:
                    if rpm_limit is not None:
                        rl["rpm_limit"] = rpm_limit
                    if rpm_rem is not None:
                        rl["rpm_remaining"] = rpm_rem
                    if rpm_reset is not None:
                        rl["rpm_reset"] = rpm_reset
                if has_tpm:
                    if tpm_limit is not None:
                        rl["tpm_limit"] = tpm_limit
                    if tpm_rem is not None:
                        rl["tpm_remaining"] = tpm_rem
                    if tpm_reset is not None:
                        rl["tpm_reset"] = tpm_reset
                rl["updated_at"] = now
                acct.rate_limits = rl
                updated = True
            if apply_cooldown and (exhausted_reset > now or retry_until > now):
                until = min(max(exhausted_reset, retry_until), now + 600.0)
                set_mono = time.monotonic()
                if acct.has_separate_studio_key():
                    if bucket == "api":
                        if until > acct.api_cool_until:
                            acct.api_cool_until = until
                            acct._api_cool_set_at = set_mono
                    else:
                        if until > acct.vibe_cool_until:
                            acct.vibe_cool_until = until
                            acct._vibe_cool_set_at = set_mono
                else:
                    if until > acct.cool_until:
                        acct.cool_until = until
                        acct.cool_reason = "RATE_LIMIT"
                        acct._cool_set_at = set_mono
        return updated

    def _bucket_order_for(self, acct, cfg):
        return self._policy.buckets_for(acct, cfg=cfg)

    def _translate_schedule_error(self, exc):
        if isinstance(exc, wb_core_pool.PoolBusyError):
            return MistralBusy(str(exc) or "号池满载，请稍后重试", status=520)
        if isinstance(exc, wb_core_pool.PoolRateLimitError):
            msg = str(exc).replace("所有账号", "所有 Mistral 账号")
            return MistralRateLimitError(msg, status=429, retry_after=exc.retry_after)
        if isinstance(exc, wb_core_pool.PoolQuotaError):
            return MistralQuotaError("所有 Mistral 账号的 Vibe 与 Studio 额度均已耗尽或在冷却中", status=429)
        if isinstance(exc, wb_core_pool.PoolUnavailableError):
            if exc.reason == "no_accounts":
                return MistralUnavailable("尚未配置任何 Mistral 账号，请先在面板添加或 PKCE 登录", status=503)
            if exc.reason == "all_disabled":
                return MistralUnavailable("所有 Mistral 账号均已停用", status=503)
            return MistralUnavailable(str(exc), status=exc.status)
        return MistralUnavailable(str(exc), status=503)

    def acquire_candidate(
        self,
        cfg,
        session_key=None,
        allowed_accounts=None,
        exclude_uids=None,
        exclude_pairs=None,
        skip_buckets_by_uid=None,
        inflight_keys=None,
        requested_model=None,
        estimated_tokens=None,
        now=None,
    ):
        """Atomically pick & acquire one (MistralAccount, bucket) via CorePoolScheduler."""
        self.apply_core_pool(config=cfg, inflight_keys=inflight_keys)
        with self._lock:
            self._resolve_proxy_urls_locked()
            all_accts = list(self.accounts)
        try:
            return self._scheduler.acquire_or_plan(
                all_accts,
                cfg=cfg,
                session_key=session_key,
                allowed_accounts=allowed_accounts,
                exclude_uids=exclude_uids,
                exclude_pairs=exclude_pairs,
                skip_buckets_by_uid=skip_buckets_by_uid,
                inflight_keys=inflight_keys,
                requested_model=requested_model,
                estimated_tokens=estimated_tokens,
                acquire=True,
                now=now,
            )
        except wb_core_pool.PoolScheduleError as exc:
            raise self._translate_schedule_error(exc)

    def select_candidates(
        self,
        cfg,
        session_key=None,
        allowed_accounts=None,
        max_attempts=MAX_OPEN_ATTEMPTS,
        inflight_keys=None,
        requested_model=None,
        estimated_tokens=None,
        now=None,
    ):
        """Return ordered list of (MistralAccount, bucket) pairs without acquiring in_flight."""
        self.apply_core_pool(config=cfg, inflight_keys=inflight_keys)
        with self._lock:
            self._resolve_proxy_urls_locked()
            all_accts = list(self.accounts)
        try:
            return self._scheduler.select_candidates(
                all_accts,
                cfg=cfg,
                session_key=session_key,
                allowed_accounts=allowed_accounts,
                inflight_keys=inflight_keys,
                requested_model=requested_model,
                estimated_tokens=estimated_tokens,
                max_attempts=max_attempts,
                now=now,
            )
        except wb_core_pool.PoolScheduleError as exc:
            raise self._translate_schedule_error(exc)

    def acquire_account(self, acct):
        self._policy.try_acquire_concurrency(acct, max_concurrent=10**9, hard_cap=False)

    def release(self, acct):
        self._policy.release_concurrency(acct)

    def note_session_usage(self, session_key, prompt_tokens=None, now=None, exact=True):
        self._scheduler.record_session_usage(session_key, prompt_tokens=prompt_tokens, now=now, exact=exact)

    def replace_session_key(self, old_key, new_key, uid):
        return self._scheduler.replace_session_key(old_key, new_key, uid)

    def demote_session(self, session_key, uid):
        self._scheduler.demote_session(session_key, uid)

    def note_success(
        self,
        acct,
        session_key=None,
        bucket=None,
        request_started_mono=None,
        force_clear_cooldown=False,
        estimated_tokens=None,
    ):
        now = time.time()
        with acct._lock:
            acct.consec_errors = 0
            acct._transient_count = 0
            acct.last_error = ""
            # Always clear expired cooldown metadata; only clear an active future cooldown
            # if explicitly forced (manual account test) or strictly older than this request
            # so neither same-request preventive rate-limit cooldowns nor concurrent sibling
            # failures (401/402/429) get wiped out.
            if (
                force_clear_cooldown
                or acct.cool_until <= now
                or (request_started_mono is not None and acct._cool_set_at < request_started_mono)
            ):
                acct.cool_until = 0.0
                acct.cool_reason = ""
                acct._cool_set_at = 0.0
            if bucket == "api":
                acct._drift_api_ok += 1
                if now > acct._drift_last_api_at:
                    acct._drift_last_api_at = now
                if (
                    force_clear_cooldown
                    or acct.api_cool_until <= now
                    or (request_started_mono is not None and acct._api_cool_set_at < request_started_mono)
                ):
                    acct.api_cool_until = 0.0
                    acct._api_cool_set_at = 0.0
            elif bucket == "vibe":
                acct._drift_vibe_ok += 1
                if (
                    force_clear_cooldown
                    or acct.vibe_cool_until <= now
                    or (request_started_mono is not None and acct._vibe_cool_set_at < request_started_mono)
                ):
                    acct.vibe_cool_until = 0.0
                    acct._vibe_cool_set_at = 0.0
        if session_key:
            try:
                self._scheduler.refresh_if_bound(session_key, acct.uid, now=now, tokens=estimated_tokens, exact=False)
            except Exception:
                pass

    def note_failure(self, acct, exc, bucket="vibe"):
        """Classify failure and apply smart cooldown (never lock out sole enabled account on 5xx)."""
        now = time.time()
        set_mono = time.monotonic()
        status = int(getattr(exc, "status", 502) or 502)
        msg = _redact_sensitive_text(exc or "upstream error")[:240]
        with self._lock:
            enabled_count = sum(1 for a in self.accounts if not a.disabled)

        with acct._lock:
            # 403 tier_not_allowed (code 1910) is model-tier gating, not an account outage;
            # never cool down or increment consecutive error streaks on this healthy account.
            if isinstance(exc, MistralModelTierError):
                return

            # Poison-pill protection: a dead/empty reused keep-alive socket shouldn't burn
            # a healthy account's error streak or trigger cooldown; the pool already evicted it.
            if (
                not isinstance(exc, (MistralAuthError, MistralQuotaError, MistralRateLimitError))
                and getattr(exc, "_wb_pool_reused", False) is True
                and getattr(exc, "code", "") in ("empty_stream", "network_error")
            ):
                acct.last_error = msg
                return

            acct.consec_errors += 1
            acct.stats["errors"] += 1
            acct.last_error = msg

            if isinstance(exc, MistralAuthError) or status in (401, 403):
                is_hard_invalid = (status == 401 and _is_invalid_api_key_message(msg))
                target = now + (COOLDOWN_AUTH_INVALID if is_hard_invalid else COOLDOWN_AUTH)
                if acct.has_separate_studio_key():
                    if bucket == "api":
                        acct.api_cool_until = max(acct.api_cool_until, target)
                        acct._api_cool_set_at = set_mono
                    else:
                        acct.vibe_cool_until = max(acct.vibe_cool_until, target)
                        acct._vibe_cool_set_at = set_mono
                else:
                    acct.cool_until = max(acct.cool_until, target)
                    acct.cool_reason = "AUTH_INVALID" if is_hard_invalid else "AUTH_ERROR"
                    acct._cool_set_at = set_mono
                return

            if isinstance(exc, MistralQuotaError) or status == 402:
                target = now + COOLDOWN_QUOTA
                if bucket == "api":
                    acct.api_cool_until = max(acct.api_cool_until, target)
                    acct._api_cool_set_at = set_mono
                else:
                    acct.vibe_cool_until = max(acct.vibe_cool_until, target)
                    acct._vibe_cool_set_at = set_mono
                return

            if isinstance(exc, MistralRateLimitError) or status == 429:
                wait_s = float(getattr(exc, "retry_after", None) or COOLDOWN_RATE_DEFAULT)
                wait_s = max(5.0, min(600.0, wait_s))
                target = now + wait_s
                if acct.has_separate_studio_key():
                    if bucket == "api":
                        acct.api_cool_until = max(acct.api_cool_until, target)
                        acct._api_cool_set_at = set_mono
                    else:
                        acct.vibe_cool_until = max(acct.vibe_cool_until, target)
                        acct._vibe_cool_set_at = set_mono
                else:
                    acct.cool_until = max(acct.cool_until, target)
                    acct.cool_reason = "RATE_LIMIT"
                    acct._cool_set_at = set_mono
                return

            # Transient 5xx / timeout / connection reset:
            # Never lock out the sole enabled account; with multiple accounts, only cool
            # briefly (15s) after >= 3 consecutive transient errors within 60s.
            within = (now - acct._transient_last_at) <= TRANSIENT_STREAK_WINDOW
            acct._transient_count = (acct._transient_count + 1) if within else 1
            acct._transient_last_at = now
            if enabled_count > 1 and acct._transient_count >= TRANSIENT_STREAK_THRESHOLD:
                acct._transient_count = 0
                acct.cool_until = max(acct.cool_until, now + COOLDOWN_TRANSIENT_MULTI)
                acct.cool_reason = "TRANSIENT_%d" % status
                acct._cool_set_at = set_mono


# ---------------------------------------------------------------------------
# Singleton Pool Registry & Overview Cache
# ---------------------------------------------------------------------------

_POOLS_LOCK = threading.Lock()
_POOLS = {}
_LOGGER = None


def set_logger(logger):
    """Install gateway logger callback without creating an import cycle."""
    global _LOGGER
    _LOGGER = logger


def _log(msg, level="INFO"):
    logger = _LOGGER
    if logger is None:
        return
    try:
        logger(msg, level=level, tag="mistral")
    except Exception:
        try:
            logger(msg)
        except Exception:
            pass


def _is_timeout_exception(exc):
    if isinstance(exc, (socket.timeout, TimeoutError)):
        return True
    reason = getattr(exc, "reason", None)
    if isinstance(reason, (socket.timeout, TimeoutError)):
        return True
    code = str(getattr(exc, "code", "") or "").lower()
    if code in ("upstream_timeout", "stream_timeout"):
        return True
    return "timed out" in str(exc).lower()
_OVERVIEW_LOCK = threading.Lock()
_OVERVIEW_CACHE = {"at": 0.0, "dir": "", "data": None}


def pool_for(accounts_dir, trigger_auto=False):
    adir = os.path.abspath(accounts_dir)
    with _POOLS_LOCK:
        pool = _POOLS.get(adir)
        if pool is None:
            pool = MistralPool(adir)
            _POOLS[adir] = pool
    return pool


def invalidate_overview():
    with _OVERVIEW_LOCK:
        _OVERVIEW_CACHE["at"] = 0.0
        _OVERVIEW_CACHE["data"] = None


# ---------------------------------------------------------------------------
# Model Resolution & Discovery
# ---------------------------------------------------------------------------


def _load_catalog(accounts_dir):
    doc = _read_json(_catalog_path(accounts_dir), {})
    return doc if isinstance(doc, dict) else {}


def _save_catalog(accounts_dir, models_list):
    doc = {
        "updated_at": wb_time.iso_seconds(time.time()),
        "models": list(models_list or []),
    }
    _atomic_write_json(_catalog_path(accounts_dir), doc, mode=0o600)


def resolve_upstream_model(requested_model, cfg):
    """Map client-requested model alias via cfg['model_map'] or strip provider prefixes."""
    req = str(requested_model or DEFAULT_MODEL).strip() or DEFAULT_MODEL
    mmap = cfg.get("model_map") if isinstance(cfg, dict) else {}
    if isinstance(mmap, dict):
        if req in mmap:
            return mmap[req]
        low = req.lower()
        for k, v in mmap.items():
            if k.lower() == low:
                return v
    for prefix in ("mistral-vibe/", "mistral/", "ownmistral/"):
        if req.lower().startswith(prefix):
            stripped = req[len(prefix):].strip()
            if stripped:
                return resolve_upstream_model(stripped, cfg) if isinstance(mmap, dict) and stripped in mmap else stripped
    return req


def model_entries(cfg):
    created = int(time.time())
    catalog = _load_catalog(cfg["accounts_dir"])
    raw_models = catalog.get("models") if isinstance(catalog.get("models"), list) else []
    seen = set()
    out = []

    mmap = cfg.get("model_map") if isinstance(cfg.get("model_map"), dict) else {}
    for alias, target in mmap.items():
        if alias in seen:
            continue
        seen.add(alias)
        out.append({
            "id": alias,
            "object": "model",
            "created": created,
            "owned_by": "mistral",
            "upstream_id": target,
            "alias": True,
        })

    source_list = raw_models if raw_models else list(FALLBACK_MODELS)
    for item in source_list:
        if not isinstance(item, dict):
            continue
        mid = str(item.get("id") or "").strip()
        if not mid or mid in seen:
            continue
        seen.add(mid)
        out.append({
            "id": mid,
            "object": "model",
            "created": int(item.get("created") or created),
            "owned_by": str(item.get("owned_by") or "mistral"),
            "upstream_id": mid,
            "name": str(item.get("name") or mid),
            "context_window": int(item.get("context_window") or item.get("max_context_length") or 128000),
            "supports_reasoning": bool(item.get("supports_reasoning", False)),
        })
    return out


def models_meta(cfg):
    catalog = _load_catalog(cfg["accounts_dir"])
    raw_models = catalog.get("models") if isinstance(catalog.get("models"), list) else []
    return {
        "source": "mistral-synced" if raw_models else "mistral-fallback",
        "count": len(model_entries(cfg)),
        "updated_at": str(catalog.get("updated_at") or ""),
        "api_base": cfg.get("api_base") or DEFAULT_API_BASE,
    }


def _mistral_headers(api_key, cfg, stream=False, session_key=None):
    hdrs = {
        "Authorization": "Bearer " + str(api_key).strip(),
        "User-Agent": str(cfg.get("user_agent") or DEFAULT_USER_AGENT),
        "Accept": "text/event-stream" if stream else "application/json",
    }
    if stream:
        hdrs["Content-Type"] = "application/json"
    if cfg.get("send_affinity", True) and session_key:
        hdrs.update(build_affinity_header(session_key))
    return hdrs


# ---------------------------------------------------------------------------
# Upstream Chat Open with Pre-First-Byte Failover & Dual-Pool Fallback
# ---------------------------------------------------------------------------


def _open_mistral_http(acct, cfg, req_body, bucket="vibe", session_key=None, timeout=DEFAULT_FIRST_TOKEN_TIMEOUT):
    api_key = acct.key_for_bucket(bucket)
    if not api_key:
        raise MistralAuthError("账号缺少可用 API Key", status=401)
    url = acct.effective_base_url(cfg) + "/chat/completions"
    headers = _mistral_headers(api_key, cfg, stream=True, session_key=session_key)
    raw_bytes = json.dumps(req_body, ensure_ascii=False).encode("utf-8")
    try:
        resp = _http_open(
            "POST",
            url,
            headers,
            body_bytes=raw_bytes,
            timeout=timeout,
            proxy_url=acct.proxy_url,
            allow_redirects=False,
        )
        try:
            resp._wb_req_bytes = len(raw_bytes)
        except Exception:
            pass
        return resp
    except urllib.error.HTTPError as exc:
        status = int(getattr(exc, "code", 502) or 502)
        hdrs = _headers_lower(getattr(exc, "headers", None))
        try:
            body_raw = exc.read(ERROR_BODY_MAX) if exc.fp is not None else b""
        except Exception:
            body_raw = b""
        finally:
            try:
                exc.close()
            except Exception:
                pass
        body_text = body_raw.decode("utf-8", "replace") if body_raw else ""
        try:
            parsed = json.loads(body_text) if body_text else {}
        except Exception:
            parsed = {"raw": body_text[:400]}
        msg = _extract_error_message(parsed, "HTTP %d" % status)
        if status in (400, 422):
            err = MistralBadRequest(msg, status=status)
        elif status == 413:
            err = MistralBadRequest(msg, status=413, code="request_too_large")
        elif _is_tier_not_allowed(status, body_text, parsed):
            err = MistralModelTierError(msg, status=403, headers=hdrs)
        elif status in (401, 403):
            err = MistralAuthError(msg, status=status, headers=hdrs)
        elif status == 402 or (status == 429 and _is_quota_message(msg)):
            err = MistralQuotaError(msg, status=status, headers=hdrs)
        elif status == 429:
            now = time.time()
            reset_ts_exhausted = []
            reset_ts_all = []
            ra_hdr = hdrs.get("retry-after")
            if ra_hdr:
                ts = _parse_reset_epoch(ra_hdr, now=now)
                if ts > now:
                    reset_ts_exhausted.append(ts)
                    reset_ts_all.append(ts)
            for rem_names, rst_names in ((RPM_REM_HEADERS, RPM_RESET_HEADERS), (TPM_REM_HEADERS, TPM_RESET_HEADERS)):
                rst_raw = _first_header(hdrs, rst_names)
                if not rst_raw:
                    continue
                ts = _parse_reset_epoch(rst_raw, now=now)
                if ts <= now:
                    continue
                reset_ts_all.append(ts)
                rem_val = _parse_optional_int(_first_header(hdrs, rem_names))
                if rem_val is not None and rem_val <= 0:
                    reset_ts_exhausted.append(ts)
            ra_ts = max(reset_ts_exhausted) if reset_ts_exhausted else (max(reset_ts_all) if reset_ts_all else 0.0)
            ra_sec = max(5, min(600, int(ra_ts - now))) if ra_ts > now else int(COOLDOWN_RATE_DEFAULT)
            err = MistralRateLimitError(msg, status=429, retry_after=ra_sec, headers=hdrs)
        else:
            err = MistralUnavailable("上游返回 HTTP %d: %s" % (status, msg), status=502, headers=hdrs)
        err._req_bytes = len(raw_bytes)
        raise err
    except (urllib.error.URLError, socket.timeout, TimeoutError, OSError, http.client.HTTPException) as exc:
        err_code = "upstream_timeout" if _is_timeout_exception(exc) else "network_error"
        wrapped = MistralUnavailable(
            "连接上游超时或断开：%s" % _redact_sensitive_text(exc),
            status=502,
            code=err_code,
        )
        wrapped._wb_pool_reused = getattr(exc, "_wb_pool_reused", None)
        wrapped._req_bytes = len(raw_bytes)
        raise wrapped


def _estimate_str_json_bytes(s, remaining_cap=None):
    """Estimate JSON-encoded UTF-8 byte length of *s* with <=256 KiB peak temp allocation."""
    n = len(s)
    if remaining_cap is not None and (n + 2) >= remaining_cap:
        # UTF-8 encoded length + JSON quotes/escapes is always >= len(s) + 2
        return n + 2
    # C-level zero-allocation escape overhead count for common JSON-escaped characters
    esc = s.count('"') + s.count("\\") + s.count("\n") + s.count("\r") + s.count("\t")
    if s.isascii():
        return n + esc + 2
    if n <= 65536:
        return len(s.encode("utf-8", "replace")) + esc + 2
    total = esc + 2
    chunk_size = 65536
    for i in range(0, n, chunk_size):
        chunk = s[i:i + chunk_size]
        if chunk.isascii():
            total += len(chunk)
        else:
            total += len(chunk.encode("utf-8", "replace"))
        if remaining_cap is not None and total >= remaining_cap:
            return total
    return total


def _estimate_payload_bytes(obj, cap=None):
    """Iterative, bounded-memory estimate of serialized JSON UTF-8 byte length.

    Uses C-level `str.isascii()` + 64K chunked UTF-8 sizing + JSON escape counting,
    prioritizes `messages` ahead of large `tools` schemas so node limits cannot
    starve prompt body accounting, and short-circuits once `cap` bytes are reached.
    """
    if obj is None:
        return 4
    total = 0
    stack = [obj]
    visited = 0
    max_nodes = 200000
    while stack and visited < max_nodes:
        cur = stack.pop()
        visited += 1
        if isinstance(cur, str):
            rem = (cap - total) if cap is not None else None
            total += _estimate_str_json_bytes(cur, rem)
        elif isinstance(cur, dict):
            total += 2
            has_msg = False
            msg_val = None
            pending_vals = []
            for k, v in cur.items():
                if isinstance(k, str):
                    rem = (cap - total) if cap is not None else None
                    total += _estimate_str_json_bytes(k, rem) + 2
                else:
                    total += 8
                if cap is not None and total >= cap:
                    return total
                if k == "messages":
                    has_msg = True
                    msg_val = v
                else:
                    pending_vals.append(v)
            for v in reversed(pending_vals):
                stack.append(v)
            if has_msg:
                stack.append(msg_val)
        elif isinstance(cur, (list, tuple)):
            total += 2 + len(cur)
            for item in reversed(cur):
                stack.append(item)
        elif isinstance(cur, (bytes, bytearray)):
            total += len(cur)
        else:
            total += 8
        if cap is not None and total >= cap:
            return total
    return total


def _safe_positive_float(val, default):
    if isinstance(val, bool) or val is None:
        return float(default)
    try:
        num = float(val)
        return num if (math.isfinite(num) and num > 0) else float(default)
    except Exception:
        return float(default)


def _min_viable_retry_window(req_bytes, retained_images=0):
    """Return minimum remaining budget required to start another attempt for this payload tier."""
    if isinstance(req_bytes, bool):
        size = 0
    else:
        try:
            size = max(0, int(req_bytes or 0))
        except Exception:
            size = 0
    if isinstance(retained_images, bool):
        imgs = 0
    else:
        try:
            imgs = max(0, int(retained_images or 0))
        except Exception:
            imgs = 0
    if size >= XLARGE_PAYLOAD_BYTES or imgs >= SEMANTIC_LARGE_IMAGES:
        return float(XLARGE_MIN_RETRY_WINDOW_SECONDS)
    if size >= LARGE_PAYLOAD_BYTES:
        return float(LARGE_MIN_RETRY_WINDOW_SECONDS)
    return float(MIN_RETRY_WINDOW_SECONDS)


def _effective_first_token_timeout(
    base_timeout,
    req_bytes,
    open_budget=OPEN_BUDGET_SECONDS,
    retained_images=0,
    attempt_idx=0,
):
    """Scale per-attempt first-token timeout by payload size, image count, and timeout stage.

    Production bimodal telemetry on Mistral shows healthy <2 MiB requests return in 1~10s,
    while stalls beyond 12~14s are silent Kong blackholes that never recover within 25s+
    whereas a fresh attempt recovers in 1~4s. We therefore keep retry windows tight so
    `open_budget` (55s) fits 4 independent attempts for <2 MiB and 3 attempts for large/xlarge:

    - Fast stage (`attempt_idx == 0`, before any real timeout):
      * < 2 MiB & < 10 images: `base_timeout` (12s -> 12+14+14+15=55s; 14s -> 14+14+14+13=55s)
      * 2 MiB .. <4 MiB & < 10 images: floor at 16s (16+18+21=55s, min retry 8s)
      * >= 4 MiB or >= 10 retained images: floor at 20s (20+22+13=55s, min retry 10s)
    - Retry stage (`attempt_idx >= 1`, after a real timeout or on final attempt):
      * < 2 MiB & < 10 images: floor at 14s
      * 2 MiB .. <4 MiB & < 10 images: floor at 18s
      * >= 4 MiB or >= 10 retained images: floor at 22s
    """
    base = _safe_positive_float(base_timeout, DEFAULT_FIRST_TOKEN_TIMEOUT)
    budget = _safe_positive_float(open_budget, OPEN_BUDGET_SECONDS)
    if isinstance(req_bytes, bool):
        size = 0
    else:
        try:
            size = max(0, int(req_bytes or 0))
        except Exception:
            size = 0
    if isinstance(retained_images, bool):
        imgs = 0
    else:
        try:
            imgs = max(0, int(retained_images or 0))
        except Exception:
            imgs = 0
    if isinstance(attempt_idx, bool):
        idx = 0
    else:
        try:
            idx = max(0, int(attempt_idx or 0))
        except Exception:
            idx = 0

    is_xlarge = size >= XLARGE_PAYLOAD_BYTES or imgs >= SEMANTIC_LARGE_IMAGES
    is_large = (not is_xlarge) and size >= LARGE_PAYLOAD_BYTES
    if idx == 0:
        if is_xlarge:
            floor = max(base, float(ATTEMPT1_XLARGE_FIRST_TOKEN_TIMEOUT))
        elif is_large:
            floor = max(base, float(ATTEMPT1_LARGE_FIRST_TOKEN_TIMEOUT))
        else:
            floor = base
    else:
        if is_xlarge:
            floor = max(base, float(XLARGE_FIRST_TOKEN_TIMEOUT))
        elif is_large:
            floor = max(base, float(LARGE_FIRST_TOKEN_TIMEOUT))
        else:
            floor = max(base, float(RETRY_FIRST_TOKEN_TIMEOUT))
    return min(floor, budget)


def _abort_raw_response(raw_resp):
    """Wake up a blocked worker reading ``raw_resp`` without racing ``SSLSocket._sslobj``.

    Do NOT call ``SSLSocket.shutdown()`` (stdlib sets ``_sslobj = None`` without a lock)
    and do NOT call ``raw_resp.close()`` from another thread; the owning worker closes
    the response exclusively in its ``finally`` block.
    """
    if raw_resp is None:
        return
    try:
        fp = getattr(raw_resp, "fp", None)
        raw_io = getattr(fp, "raw", None) if fp is not None else None
        sock = getattr(raw_io, "_sock", None) if raw_io is not None else None
        if sock is not None:
            # Bypass SSLSocket.shutdown() so C SSL_read unblocks safely via OS shutdown(2).
            socket.socket.shutdown(sock, socket.SHUT_RDWR)
    except Exception:
        pass


def open_chat(
    cfg,
    chat_body,
    session_key=None,
    allowed_accounts=None,
    inflight_keys=None,
    raw_body_bytes=None,
):
    """Atomically acquire candidate (account, bucket) via CorePoolScheduler and open Mistral SSE stream."""
    if not configured_config(cfg):
        raise MistralBadRequest("Mistral 出口未启用：请到设置页打开「启用 Mistral 出口」。")

    # Reject oversized raw requests BEFORE image compression or pool acquisition;
    # compressed payload size is intentionally NOT re-checked.
    max_body_mb = _clamped_int(
        cfg.get("max_request_body_mb"),
        DEFAULT_MAX_REQUEST_BODY_MB,
        MAX_REQUEST_BODY_MB_MIN,
        MAX_REQUEST_BODY_MB_MAX,
    )
    max_body_bytes = int(max_body_mb) * 1024 * 1024
    if isinstance(raw_body_bytes, int) and not isinstance(raw_body_bytes, bool) and raw_body_bytes > 0:
        pre_compress_bytes = raw_body_bytes
    else:
        pre_compress_bytes = _estimate_payload_bytes(chat_body, cap=max_body_bytes + 1)
    if pre_compress_bytes > max_body_bytes:
        shown_mb = math.ceil((pre_compress_bytes / (1024.0 * 1024.0)) * 10.0) / 10.0
        raise MistralBadRequest(
            "请求体大小 %.1f MB 超过单次允许上限（%d MB），请减少内联图片或精简历史上下文后重试"
            % (shown_mb, max_body_mb),
            status=413,
            code="request_too_large",
        )

    base_first_tok_timeout = _safe_positive_float(
        cfg.get("first_token_timeout_seconds"), DEFAULT_FIRST_TOKEN_TIMEOUT
    )
    hedge_delay = _clamped_float(
        cfg.get("hedge_delay_seconds"), DEFAULT_HEDGE_DELAY_SECONDS, 0.0, HEDGE_DELAY_MAX_SECONDS
    )
    open_budget = max(float(OPEN_BUDGET_SECONDS), base_first_tok_timeout)
    # Anchor end-to-end deadline BEFORE payload preparation/image compression so
    # total local + upstream wait strictly stays inside 55s (< new-api-cf 60s gate).
    deadline = time.monotonic() + open_budget

    requested_model = str(chat_body.get("model") or DEFAULT_MODEL).strip() or DEFAULT_MODEL
    upstream_model = resolve_upstream_model(requested_model, cfg)
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    est_tokens = wb_core_pool.estimate_chat_prompt_tokens(chat_body)

    # Pre-validate, normalize, offload, and bounded-compress ONCE BEFORE acquiring concurrency
    # or triggering Stage 4 eviction, and share `base_body` across vibe -> api fallback.
    initial_bucket = "api" if cfg.get("budget_fallback_mode") == "api_only" else "vibe"
    compress_budget = min(
        wb_image_codec.DEFAULT_REQUEST_BUDGET_SECONDS,
        max(0.3, (deadline - time.monotonic()) * 0.1),
    )
    base_body, _rev_map, img_stats = _prepare_mistral_base(
        chat_body, upstream_model, cfg, compress_budget=compress_budget
    )
    req_message_id = str(uuid.uuid4())
    payload_cache = {
        initial_bucket: _apply_bucket_metadata(
            base_body, chat_body, cfg, bucket=initial_bucket, session_key=session_key, message_id=req_message_id
        )
    }

    est_payload_bytes = _estimate_payload_bytes(payload_cache[initial_bucket], cap=XLARGE_PAYLOAD_BYTES)
    retained_images = int(img_stats.get("retained_images") or 0)
    min_retry_window = _min_viable_retry_window(est_payload_bytes, retained_images=retained_images)
    last_exc = None
    tried_pairs = set()
    skip_buckets_by_uid = {}
    tier_failed_uids = set()
    timeout_attempts = 0

    def _record_leg_failure(
        leg_idx,
        acct,
        bucket,
        attempt_started_mono,
        attempt_timeout,
        raw_resp,
        exc,
        is_preflight_io=False,
        preserve_last_exc=False,
        allow_demote=True,
    ):
        nonlocal timeout_attempts, last_exc
        if isinstance(exc, MistralModelTierError):
            tier_failed_uids.add(acct.uid)
            if session_key and allow_demote:
                pool.demote_session(session_key, acct.uid)
            if getattr(exc, "headers", None):
                pool.capture_rate_limits(
                    acct, exc.headers, exc.status,
                    bucket=bucket, is_quota_error=False,
                )
            pool.note_failure(acct, exc, bucket=bucket)
            elapsed_ms = int(round((time.monotonic() - attempt_started_mono) * 1000))
            reused_flag = getattr(exc, "_wb_pool_reused", getattr(raw_resp, "_wb_pool_reused", None))
            req_bytes = getattr(exc, "_req_bytes", getattr(raw_resp, "_wb_req_bytes", 0)) or est_payload_bytes
            _log(
                "mistral attempt %d/%d failed: acct=%s bucket=%s model=%s bytes=%d elapsed=%dms limit=%.1fs reused=%s code=%s status=%d err=%s"
                % (
                    leg_idx + 1,
                    MAX_OPEN_ATTEMPTS,
                    acct.uid[:12],
                    bucket,
                    upstream_model,
                    int(req_bytes or 0),
                    elapsed_ms,
                    attempt_timeout,
                    "?" if reused_flag is None else ("1" if reused_flag else "0"),
                    getattr(exc, "code", "") or "tier_not_allowed",
                    int(getattr(exc, "status", 403) or 403),
                    str(exc)[:120],
                ),
                level="WARN",
            )
            if not preserve_last_exc:
                last_exc = exc
            return
        if is_preflight_io:
            if bucket == "vibe":
                skip_buckets_by_uid.setdefault(acct.uid, set()).add("api")
            is_timeout_exc = _is_timeout_exception(exc)
            if is_timeout_exc:
                timeout_attempts += 1
            preserve_warm_sticky = (leg_idx == 0 and is_timeout_exc)
            if session_key and allow_demote and not preserve_warm_sticky:
                pool.demote_session(session_key, acct.uid)
            wrapped = MistralUnavailable(
                "流式首字超时或连接断开：%s" % _redact_sensitive_text(exc),
                status=502,
                code="stream_timeout" if is_timeout_exc else "network_error",
            )
            wrapped._wb_pool_reused = getattr(raw_resp, "_wb_pool_reused", getattr(exc, "_wb_pool_reused", None))
            pool.note_failure(acct, wrapped, bucket=bucket)
            elapsed_ms = int(round((time.monotonic() - attempt_started_mono) * 1000))
            reused_flag = wrapped._wb_pool_reused
            req_bytes = getattr(raw_resp, "_wb_req_bytes", 0) or est_payload_bytes
            _log(
                "mistral attempt %d/%d preflight failed: acct=%s bucket=%s model=%s bytes=%d elapsed=%dms limit=%.1fs reused=%s err=%s"
                % (
                    leg_idx + 1,
                    MAX_OPEN_ATTEMPTS,
                    acct.uid[:12],
                    bucket,
                    upstream_model,
                    int(req_bytes or 0),
                    elapsed_ms,
                    attempt_timeout,
                    "?" if reused_flag is None else ("1" if reused_flag else "0"),
                    str(exc)[:120],
                ),
                level="WARN",
            )
            if not preserve_last_exc:
                last_exc = wrapped
            return
        # Stop-loss: when both buckets share one API key, a 401/403 auth error on either
        # bucket must skip the sibling bucket too (avoid double 401 on the same dead key).
        if isinstance(exc, MistralAuthError) and not acct.has_separate_studio_key():
            skip_buckets_by_uid.setdefault(acct.uid, set()).update(("api", "vibe"))
        elif bucket == "vibe" and not isinstance(exc, MistralQuotaError):
            skip_buckets_by_uid.setdefault(acct.uid, set()).add("api")
        can_fallback_studio_same_acct = (
            bucket == "vibe"
            and isinstance(exc, MistralQuotaError)
            and "api" in pool._bucket_order_for(acct, cfg)
            and bool(acct.key_for_bucket("api"))
            and acct.api_cool_until <= time.time()
            and not acct.bucket_exhausted("api")
        )
        is_timeout_exc = _is_timeout_exception(exc)
        if is_timeout_exc:
            timeout_attempts += 1
        preserve_warm_sticky = (leg_idx == 0 and is_timeout_exc)
        if session_key and allow_demote and not can_fallback_studio_same_acct and not preserve_warm_sticky:
            pool.demote_session(session_key, acct.uid)
        if getattr(exc, "headers", None):
            pool.capture_rate_limits(
                acct, exc.headers, exc.status,
                bucket=bucket, is_quota_error=isinstance(exc, MistralQuotaError),
            )
        pool.note_failure(acct, exc, bucket=bucket)
        elapsed_ms = int(round((time.monotonic() - attempt_started_mono) * 1000))
        reused_flag = getattr(exc, "_wb_pool_reused", getattr(raw_resp, "_wb_pool_reused", None))
        req_bytes = getattr(exc, "_req_bytes", getattr(raw_resp, "_wb_req_bytes", 0)) or est_payload_bytes
        _log(
            "mistral attempt %d/%d failed: acct=%s bucket=%s model=%s bytes=%d elapsed=%dms limit=%.1fs reused=%s code=%s status=%d err=%s"
            % (
                leg_idx + 1,
                MAX_OPEN_ATTEMPTS,
                acct.uid[:12],
                bucket,
                upstream_model,
                int(req_bytes or 0),
                elapsed_ms,
                attempt_timeout,
                "?" if reused_flag is None else ("1" if reused_flag else "0"),
                getattr(exc, "code", "") or "error",
                int(getattr(exc, "status", 502) or 502),
                str(exc)[:120],
            ),
            level="WARN",
        )
        if not preserve_last_exc:
            last_exc = exc

    def _run_hedged_pair(acct1, bucket1, started1, timeout1, deadline1):
        """Race attempt 1 with a backup vibe account if first token takes > hedge_delay."""
        race_lock = threading.Lock()
        any_done = threading.Event()
        winner_box = {"leg": None}
        aborted_ids = set()

        def _make_leg(leg_num, acct, bucket, started_mono, timeout_s, leg_deadline):
            return {
                "num": leg_num,
                "acct": acct,
                "bucket": bucket,
                "started_mono": started_mono,
                "timeout": timeout_s,
                "deadline": leg_deadline,
                "raw_resp": None,
                "stream": None,
                "ok": False,
                "exc": None,
                "is_bad_request": False,
                "is_preflight_io": False,
                "done": threading.Event(),
            }

        def _abort_other_legs(keep_num, legs_list):
            to_abort = []
            with race_lock:
                for lg in legs_list:
                    if lg["num"] != keep_num:
                        aborted_ids.add(lg["num"])
                        if lg["raw_resp"] is not None:
                            to_abort.append(lg["raw_resp"])
            for rr in to_abort:
                _abort_raw_response(rr)

        def _worker(leg, legs_list):
            acct = leg["acct"]
            bucket = leg["bucket"]
            raw_resp = None
            stream = None
            transferred = False
            try:
                with race_lock:
                    if leg["num"] in aborted_ids:
                        return
                req_body = payload_cache[bucket]
                raw_resp = _open_mistral_http(
                    acct, cfg, req_body, bucket=bucket, session_key=session_key, timeout=leg["timeout"]
                )
                with race_lock:
                    if leg["num"] in aborted_ids:
                        return
                    leg["raw_resp"] = raw_resp
                pool.capture_rate_limits(
                    acct, getattr(raw_resp, "headers", None), getattr(raw_resp, "status", 200),
                    bucket=bucket, is_quota_error=False,
                )
                rem_preflight = leg["deadline"] - time.monotonic()
                if rem_preflight <= 0.1:
                    raise TimeoutError("流式首字等待超过单次超时上限")
                _set_response_timeout(raw_resp, max(0.2, rem_preflight))
                stream = MistralStream(
                    raw_resp,
                    upstream_model,
                    acct,
                    pool,
                    requested_model=requested_model,
                    bucket=bucket,
                    deadline=leg["deadline"],
                    session_key=session_key,
                )
                stream.preflight()
                with race_lock:
                    if leg["num"] in aborted_ids or winner_box["leg"] is not None:
                        return
                    winner_box["leg"] = leg
                    leg["ok"] = True
                    leg["stream"] = stream
                    transferred = True
                    for lg in legs_list:
                        if lg["num"] != leg["num"]:
                            aborted_ids.add(lg["num"])
            except MistralBadRequest as exc:
                with race_lock:
                    if leg["num"] not in aborted_ids:
                        leg["exc"] = exc
                        leg["is_bad_request"] = True
            except (MistralModelTierError, MistralError) as exc:
                with race_lock:
                    if leg["num"] not in aborted_ids:
                        leg["exc"] = exc
            except (socket.timeout, TimeoutError, OSError, http.client.HTTPException) as exc:
                with race_lock:
                    if leg["num"] not in aborted_ids:
                        leg["exc"] = exc
                        leg["is_preflight_io"] = True
            except Exception as exc:
                with race_lock:
                    if leg["num"] not in aborted_ids:
                        leg["exc"] = MistralUnavailable(
                            "流式首字处理异常：%s" % _redact_sensitive_text(exc),
                            status=502,
                            code="network_error",
                        )
            finally:
                with race_lock:
                    leg["raw_resp"] = None if transferred else raw_resp
                if not transferred:
                    if stream is not None:
                        stream._suppress_session_touch = True
                        stream.close()  # already calls pool.release(self.acct)
                    else:
                        if raw_resp is not None:
                            try:
                                raw_resp.close()
                            except Exception:
                                pass
                        pool.release(acct)
                leg["done"].set()
                any_done.set()

        leg1 = _make_leg(1, acct1, bucket1, started1, timeout1, deadline1)
        legs = [leg1]
        t1 = threading.Thread(target=_worker, args=(leg1, legs), daemon=True, name="mistral-hedge-1")
        try:
            t1.start()
        except Exception as exc:
            pool.release(acct1)
            leg1["exc"] = MistralUnavailable(
                "无法启动对冲请求线程：%s" % _redact_sensitive_text(exc),
                status=502,
                code="network_error",
            )
            leg1["done"].set()
            _record_leg_failure(
                0, acct1, bucket1, started1, timeout1, None, leg1["exc"], is_preflight_io=False
            )
            return None, len(legs)

        # Wait up to hedge_delay for Leg 1; fast responses pay zero hedge overhead.
        if not leg1["done"].wait(timeout=hedge_delay):
            rem_hedge = deadline - time.monotonic()
            if rem_hedge >= min_retry_window and not leg1["done"].is_set():
                picked2 = None
                try:
                    picked2 = pool.acquire_candidate(
                        cfg,
                        session_key=session_key,
                        allowed_accounts=allowed_accounts,
                        exclude_uids=tier_failed_uids | {acct1.uid},
                        exclude_pairs=tried_pairs,
                        skip_buckets_by_uid=skip_buckets_by_uid,
                        inflight_keys=inflight_keys,
                        requested_model=upstream_model,
                        estimated_tokens=est_tokens,
                    )
                except MistralError:
                    picked2 = None
                if picked2 is not None:
                    acct2, bucket2 = picked2
                    should_start = False
                    leg2 = None
                    started2 = time.monotonic()
                    rem_after_pick = deadline - started2
                    with race_lock:
                        if (
                            bucket2 == "vibe"
                            and acct2.uid != acct1.uid
                            and winner_box["leg"] is None
                            and not leg1["done"].is_set()
                            and rem_after_pick >= min_retry_window
                            and bucket2 in payload_cache
                        ):
                            tried_pairs.add((acct2.uid, bucket2))
                            timeout2 = min(timeout1, rem_after_pick)
                            leg2 = _make_leg(2, acct2, bucket2, started2, timeout2, started2 + timeout2)
                            legs.append(leg2)
                            should_start = True
                    if should_start and leg2 is not None:
                        t2 = threading.Thread(target=_worker, args=(leg2, legs), daemon=True, name="mistral-hedge-2")
                        try:
                            t2.start()
                            _log(
                                "mistral hedge fired after %.1fs: model=%s leg1=%s leg2=%s rem=%.1fs"
                                % (hedge_delay, upstream_model, acct1.uid[:12], acct2.uid[:12], rem_after_pick)
                            )
                        except Exception as exc:
                            with race_lock:
                                if leg2 in legs:
                                    legs.remove(leg2)
                            pool.release(acct2)
                            _log(
                                "mistral hedge leg2 thread start failed: acct=%s err=%s" % (acct2.uid[:12], exc),
                                level="WARN",
                            )
                    else:
                        pool.release(acct2)

        while True:
            any_done.clear()
            with race_lock:
                winner = winner_box["leg"]
                bad_leg = next((lg for lg in legs if lg["is_bad_request"] and lg["exc"] is not None), None)
                all_done = all(lg["done"].is_set() for lg in legs)
            if winner is not None:
                _abort_other_legs(winner["num"], legs)
                # Preserve hard errors (401/402/429/1910) already observed on losing legs.
                for lg in legs:
                    if lg["num"] != winner["num"] and lg["done"].is_set() and lg["exc"] is not None:
                        _record_leg_failure(
                            lg["num"] - 1,
                            lg["acct"],
                            lg["bucket"],
                            lg["started_mono"],
                            lg["timeout"],
                            lg["raw_resp"],
                            lg["exc"],
                            is_preflight_io=lg["is_preflight_io"],
                            preserve_last_exc=True,
                            allow_demote=False,
                        )
                win_stream = winner["stream"]
                win_acct = winner["acct"]
                win_bucket = winner["bucket"]
                win_stream._deadline = None
                _set_response_timeout(win_stream.raw, CHAT_STREAM_TIMEOUT)
                pool.note_success(
                    win_acct,
                    session_key=session_key,
                    bucket=win_bucket,
                    request_started_mono=winner["started_mono"],
                    estimated_tokens=est_tokens,
                )
                if len(legs) > 1:
                    loser = legs[0] if winner["num"] == 2 else legs[1]
                    _log(
                        "mistral hedge winner: leg=%d/%d model=%s winner=%s loser=%s elapsed=%dms"
                        % (
                            winner["num"],
                            len(legs),
                            upstream_model,
                            win_acct.uid[:12],
                            loser["acct"].uid[:12],
                            int(round((time.monotonic() - started1) * 1000)),
                        )
                    )
                return (win_stream, win_acct, upstream_model), len(legs)
            if bad_leg is not None:
                _abort_other_legs(bad_leg["num"], legs)
                raise bad_leg["exc"]
            if all_done:
                break
            if time.monotonic() >= (deadline + 0.5):
                _abort_other_legs(-1, legs)
                for lg in legs:
                    if lg["done"].is_set() and lg["exc"] is not None:
                        _record_leg_failure(
                            lg["num"] - 1,
                            lg["acct"],
                            lg["bucket"],
                            lg["started_mono"],
                            lg["timeout"],
                            lg["raw_resp"],
                            lg["exc"],
                            is_preflight_io=lg["is_preflight_io"],
                        )
                if last_exc is None:
                    last_exc = MistralUnavailable("流式首字等待超过总超时上限", status=502, code="upstream_timeout")
                return None, len(legs)
            any_done.wait(timeout=0.05)

        for lg in legs:
            if lg["exc"] is not None:
                _record_leg_failure(
                    lg["num"] - 1,
                    lg["acct"],
                    lg["bucket"],
                    lg["started_mono"],
                    lg["timeout"],
                    lg["raw_resp"],
                    lg["exc"],
                    is_preflight_io=lg["is_preflight_io"],
                )
        return None, len(legs)

    idx = 0
    while idx < MAX_OPEN_ATTEMPTS:
        remaining = deadline - time.monotonic()
        if idx == 0 and remaining <= 0.5:
            last_exc = MistralUnavailable(
                "请求预处理耗时超过总超时预算",
                status=502,
                code="upstream_timeout",
            )
            break
        if idx > 0 and remaining < min_retry_window:
            break
        try:
            picked = pool.acquire_candidate(
                cfg,
                session_key=session_key,
                allowed_accounts=allowed_accounts,
                exclude_uids=tier_failed_uids,
                exclude_pairs=tried_pairs,
                skip_buckets_by_uid=skip_buckets_by_uid,
                inflight_keys=inflight_keys,
                requested_model=upstream_model,
                estimated_tokens=est_tokens,
            )
        except MistralError as exc:
            if last_exc is not None:
                break
            raise
        if picked is None:
            break

        acct, bucket = picked
        raw_resp = None
        stream = None
        transferred = False
        idx_step = 1
        attempt_started_mono = time.monotonic()
        rem_now = deadline - attempt_started_mono
        timeout_stage = timeout_attempts if idx < (MAX_OPEN_ATTEMPTS - 1) else max(1, timeout_attempts)
        attempt_target = _effective_first_token_timeout(
            base_first_tok_timeout,
            est_payload_bytes,
            open_budget=open_budget,
            retained_images=retained_images,
            attempt_idx=timeout_stage,
        )
        attempt_timeout = attempt_target
        try:
            # Re-check remaining budget AFTER acquire_candidate() so lock/proxy wait cannot
            # push attempt_deadline past the overall open_budget (55s < new-api 60s).
            if idx == 0 and rem_now <= 0.5:
                last_exc = MistralUnavailable(
                    "请求预处理耗时超过总超时预算",
                    status=502,
                    code="upstream_timeout",
                )
                break
            if idx > 0 and rem_now < min_retry_window:
                break
            if (rem_now - attempt_target) < min_retry_window:
                attempt_timeout = rem_now
            else:
                attempt_timeout = min(attempt_target, rem_now)
            attempt_deadline = attempt_started_mono + attempt_timeout

            tried_pairs.add((acct.uid, bucket))
            if (
                idx == 0
                and hedge_delay > 0
                and bucket == "vibe"
                and attempt_timeout > (hedge_delay + 1.0)
                and rem_now >= (hedge_delay + min_retry_window)
                and bucket in payload_cache
            ):
                transferred = True  # ownership transferred to _run_hedged_pair workers
                hedged, consumed_legs = _run_hedged_pair(acct, bucket, attempt_started_mono, attempt_timeout, attempt_deadline)
                if hedged is not None:
                    return hedged
                idx_step = max(1, consumed_legs)
                continue

            if bucket not in payload_cache:
                payload_cache[bucket] = _apply_bucket_metadata(
                    base_body, chat_body, cfg, bucket=bucket, session_key=session_key, message_id=req_message_id
                )
            req_body = payload_cache[bucket]
            raw_resp = _open_mistral_http(
                acct, cfg, req_body, bucket=bucket, session_key=session_key, timeout=attempt_timeout
            )
            if bucket == "api":
                acct.note_api_activity()
            pool.capture_rate_limits(
                acct, getattr(raw_resp, "headers", None), getattr(raw_resp, "status", 200),
                bucket=bucket, is_quota_error=False,
            )
            # Enforce strict attempt_deadline across HTTP open + SSE preflight (prevents keep-alive
            # comment heartbeats or slow prefill from breaching 55s / new-api 60s gateway limit).
            rem_preflight = attempt_deadline - time.monotonic()
            if rem_preflight <= 0.1:
                raise TimeoutError("流式首字等待超过单次超时上限")
            _set_response_timeout(raw_resp, max(0.2, rem_preflight))
            stream = MistralStream(
                raw_resp,
                upstream_model,
                acct,
                pool,
                requested_model=requested_model,
                bucket=bucket,
                deadline=attempt_deadline,
                session_key=session_key,
            )
            stream.preflight()
            # Clear preflight deadline once first chunk arrives so normal streaming uses 300s timeout
            stream._deadline = None
            _set_response_timeout(stream.raw, CHAT_STREAM_TIMEOUT)
            pool.note_success(
                acct,
                session_key=session_key,
                bucket=bucket,
                request_started_mono=attempt_started_mono,
                estimated_tokens=est_tokens,
            )
            transferred = True
            return stream, acct, upstream_model
        except MistralBadRequest:
            raise
        except MistralModelTierError as exc:
            _record_leg_failure(idx, acct, bucket, attempt_started_mono, attempt_timeout, raw_resp, exc)
        except MistralError as exc:
            _record_leg_failure(idx, acct, bucket, attempt_started_mono, attempt_timeout, raw_resp, exc)
        except (socket.timeout, TimeoutError, OSError, http.client.HTTPException) as exc:
            _record_leg_failure(
                idx, acct, bucket, attempt_started_mono, attempt_timeout, raw_resp, exc, is_preflight_io=True
            )
        finally:
            if not transferred:
                if stream is not None:
                    stream._suppress_session_touch = True
                    stream.close()
                else:
                    if raw_resp is not None:
                        try:
                            raw_resp.close()
                        except Exception:
                            pass
                    pool.release(acct)
            idx += idx_step

    pool.save_state()
    if last_exc is not None:
        raise last_exc
    raise MistralUnavailable("没有可用的 Mistral 账号可以处理请求", status=503)


# ---------------------------------------------------------------------------
# Quota Refresh, Model Sync & PKCE OAuth Login
# ---------------------------------------------------------------------------


_VIBE_DRIFT_API_EPS = 0.0001
_VIBE_DRIFT_VIBE_EPS = 0.00005
_VIBE_DRIFT_API_GRACE_SECONDS = 180.0


def _observe_vibe_drift_locked(cfg, acct, vibe_m, studio_m, now_ts, reset_drift=False):
    """Detect Vibe attribution silent fallback onto the $30 Studio API pool.

    Caller must hold `acct._lock`. Returns a newly recorded or intensified alert
    dict so the caller emits WARN only on initial detection or actual growth.
    """
    if acct.has_separate_studio_key() or acct.effective_channel_mode(cfg) == "api_only":
        acct.reset_drift_state_locked()
        return None
    if vibe_m is None or studio_m is None:
        if reset_drift:
            acct.reset_drift_state_locked()
        return None

    vibe_used = float(vibe_m.get("used") or 0.0)
    studio_used = float(studio_m.get("used") or 0.0)
    vibe_ok = int(acct._drift_vibe_ok)
    api_ok = int(acct._drift_api_ok)

    if reset_drift or not isinstance(acct._drift_baseline, dict):
        acct._drift_baseline = {
            "vibe_used": vibe_used,
            "studio_used": studio_used,
            "vibe_ok": vibe_ok,
            "api_ok": api_ok,
            "at": now_ts,
        }
        if reset_drift:
            acct._drift_alert = None
        return None

    base = acct._drift_baseline
    delta_vibe = vibe_used - float(base.get("vibe_used") or 0.0)
    delta_api = studio_used - float(base.get("studio_used") or 0.0)
    vibe_reqs = vibe_ok - int(base.get("vibe_ok") or 0)
    api_reqs = api_ok - int(base.get("api_ok") or 0)

    def _roll():
        acct._drift_baseline = {
            "vibe_used": vibe_used,
            "studio_used": studio_used,
            "vibe_ok": vibe_ok,
            "api_ok": api_ok,
            "at": now_ts,
        }

    # Billing cycle reset or normal Vibe pool consumption -> healthy
    if delta_vibe < -_VIBE_DRIFT_VIBE_EPS or delta_api < -_VIBE_DRIFT_API_EPS or delta_vibe > _VIBE_DRIFT_VIBE_EPS:
        _roll()
        acct._drift_alert = None
        return None

    # Intentional Studio fallback traffic in this window or within billing-lag grace period -> roll baseline
    recent_api_grace = (
        acct._drift_last_api_at > 0.0
        and (now_ts - acct._drift_last_api_at) < _VIBE_DRIFT_API_GRACE_SECONDS
        and delta_api >= _VIBE_DRIFT_API_EPS
    )
    if api_reqs > 0 or recent_api_grace:
        _roll()
        return None

    # External spend while this hub sent zero Vibe requests -> roll baseline to avoid false alarm
    if vibe_reqs <= 0:
        if abs(delta_api) >= _VIBE_DRIFT_API_EPS or abs(delta_vibe) >= _VIBE_DRIFT_VIBE_EPS:
            _roll()
        return None

    # Sent >= 1 Vibe request with 0 recent Studio requests, yet Studio spend rose while Vibe stayed flat
    if delta_api >= _VIBE_DRIFT_API_EPS and delta_vibe <= _VIBE_DRIFT_VIBE_EPS:
        prev = acct._drift_alert if isinstance(acct._drift_alert, dict) else None
        round_api = round(delta_api, 4)
        round_vibe = round(delta_vibe, 4)
        should_warn = (
            prev is None
            or round_api > float(prev.get("delta_api") or 0.0)
            or vibe_reqs > int(prev.get("vibe_reqs") or 0)
        )
        alert = {
            "detected_at": float(prev["detected_at"]) if (prev and prev.get("detected_at")) else now_ts,
            "updated_at": now_ts,
            "delta_api": round_api,
            "delta_vibe": round_vibe,
            "vibe_reqs": vibe_reqs,
            "studio_used": round(studio_used, 4),
            "vibe_used": round(vibe_used, 4),
        }
        acct._drift_alert = alert
        return dict(alert) if should_warn else None

    return None


def refresh_account_budget(cfg, acct, manual=False, reset_drift=False):
    """Fetch /v1/billing/subscription and /v1/billing/budget for one account."""
    primary_key = acct.api_key or acct.studio_api_key
    if not primary_key:
        raise MistralAuthError("账号缺少 API Key")
    base = acct.effective_base_url(cfg)
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)

    def _get(subpath, key):
        headers = _mistral_headers(key, cfg, stream=False)
        try:
            st, hdrs, data = _http_json(
                "GET", base + "/" + subpath, headers, timeout=15.0,
                proxy_url=acct.proxy_url, allow_redirects=False,
            )
            return st, hdrs, data
        except MistralError as exc:
            return 502, {}, {"error": str(exc)}

    sub_st, sub_hdrs, sub_data = _get("billing/subscription", primary_key)
    bud_st, bud_hdrs, bud_data = _get("billing/budget", primary_key)
    pool.capture_rate_limits(acct, sub_hdrs, sub_st, bucket="vibe")
    pool.capture_rate_limits(acct, bud_hdrs, bud_st, bucket="vibe")

    errors = []
    if sub_st >= 400:
        errors.append("subscription HTTP %d" % sub_st)
    if bud_st >= 400:
        errors.append("budget HTTP %d" % bud_st)

    vibe_m = _meter_of(bud_data.get("vibe_budget")) if bud_st < 400 and isinstance(bud_data, dict) else None
    studio_m = _meter_of(bud_data.get("api_budget")) if bud_st < 400 and isinstance(bud_data, dict) else None

    # If a separate Studio key from another workspace is configured, query its api_budget directly
    if acct.has_separate_studio_key():
        s_st, s_hdrs, s_data = _get("billing/budget", acct.studio_api_key)
        pool.capture_rate_limits(acct, s_hdrs, s_st, bucket="api")
        if s_st < 400 and isinstance(s_data, dict):
            sep_studio = _meter_of(s_data.get("api_budget"))
            if sep_studio is not None:
                studio_m = sep_studio
        elif s_st >= 400:
            errors.append("studio budget HTTP %d" % s_st)

    drift_detected = None
    now_ts = time.time()
    with acct._lock:
        prev_vibe_pct = float((acct.vibe_quota or {}).get("percent") or 0.0)
        prev_studio_pct = float((acct.studio_quota or {}).get("percent") or 0.0)
        if sub_st < 400 and isinstance(sub_data, dict):
            if isinstance(sub_data.get("plan_name"), str):
                acct.plan = sub_data["plan_name"]
            acct.payg = bool(sub_data.get("payg_enabled", False))
            acct.vibe_payg = bool(sub_data.get("vibe_payg_enabled", False))
        if vibe_m is not None:
            acct.vibe_quota = vibe_m
            new_pct = float(vibe_m.get("percent") or 0.0)
            # Only clear runtime 402 cooldown on explicit manual refresh or clear monthly reset
            if not acct.bucket_exhausted("vibe") and (manual or (prev_vibe_pct - new_pct) >= 5.0):
                acct.vibe_cool_until = 0.0
        if studio_m is not None:
            acct.studio_quota = studio_m
            new_s_pct = float(studio_m.get("percent") or 0.0)
            if not acct.bucket_exhausted("api") and (manual or (prev_studio_pct - new_s_pct) >= 5.0):
                acct.api_cool_until = 0.0
        drift_detected = _observe_vibe_drift_locked(
            cfg, acct, vibe_m, studio_m, now_ts, reset_drift=reset_drift
        )
        drift_snapshot = dict(acct._drift_alert) if isinstance(acct._drift_alert, dict) else None
        acct.budget_updated_at = now_ts
        acct.budget_error = "; ".join(errors)

    if drift_detected:
        _log(
            "vibe_drift_detected uid=%s label=%s vibe_reqs=%d delta_vibe=%.4f delta_api=%.4f"
            % (
                acct.uid,
                acct.label,
                drift_detected["vibe_reqs"],
                drift_detected["delta_vibe"],
                drift_detected["delta_api"],
            ),
            level="WARN",
        )

    return {
        "uid": acct.uid,
        "ok": not errors,
        "vibe_quota": acct.vibe_quota,
        "studio_quota": acct.studio_quota,
        "plan": acct.plan,
        "vibe_drift": drift_snapshot,
        "error": "; ".join(errors),
    }


def refresh_credits(cfg, uid=None, manual=True, reset_drift=False):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    if uid:
        acct = pool.get(uid)
        if acct is None:
            raise MistralNotFound("找不到 Mistral 账号：%s" % uid)
        res = refresh_account_budget(cfg, acct, manual=manual, reset_drift=reset_drift)
        pool.save_state()
        invalidate_overview()
        return {"ok": res["ok"], "results": [res], "refreshed": 1 if res["ok"] else 0}

    targets = [a for a in pool.snapshot_accounts() if not a.disabled]
    results = []
    if targets:
        workers = min(6, len(targets))
        with ThreadPoolExecutor(max_workers=workers) as ex:
            futs = {
                ex.submit(refresh_account_budget, cfg, a, manual, reset_drift): a
                for a in targets
            }
            for fut in as_completed(futs):
                a = futs[fut]
                try:
                    results.append(fut.result())
                except Exception as exc:
                    results.append({"uid": a.uid, "ok": False, "error": _redact_sensitive_text(exc)[:200]})
    pool.save_state()
    invalidate_overview()
    ok_n = sum(1 for r in results if r.get("ok"))
    return {"ok": True, "refreshed": ok_n, "total": len(targets), "results": results}


def sync_models(cfg, uid=None):
    """Fetch /v1/models from one or all enabled accounts and update local catalog."""
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    if uid:
        acct = pool.get(uid)
        if acct is None:
            raise MistralNotFound("找不到 Mistral 账号：%s" % uid)
        targets = [acct]
    else:
        targets = [a for a in pool.snapshot_accounts() if not a.disabled]
    if not targets:
        raise MistralUnavailable("没有启用的 Mistral 账号可供同步模型", status=503)

    merged = {}
    errors = []
    for acct in targets:
        eff_mode = acct.effective_channel_mode(cfg)
        if eff_mode == "api_only":
            sync_pairs = [("api", acct.key_for_bucket("api"))]
        elif eff_mode == "vibe_only":
            sync_pairs = [("vibe", acct.key_for_bucket("vibe"))]
        elif acct.has_separate_studio_key():
            sync_pairs = [("vibe", acct.api_key), ("api", acct.studio_api_key)]
        else:
            sync_pairs = [("vibe", acct.api_key or acct.studio_api_key)]
        sync_pairs = [(b, k) for b, k in sync_pairs if k]
        if not sync_pairs:
            continue
        url = acct.effective_base_url(cfg) + "/models"
        served = []
        any_ok = False
        for sync_bucket, key in sync_pairs:
            headers = _mistral_headers(key, cfg, stream=False)
            try:
                st, hdrs, data = _http_json(
                    "GET", url, headers, timeout=15.0,
                    proxy_url=acct.proxy_url, allow_redirects=False,
                )
                pool.capture_rate_limits(acct, hdrs, st, bucket=sync_bucket)
                if st >= 400:
                    errors.append("%s(%s): HTTP %d" % (acct.label, sync_bucket, st))
                    continue
                any_ok = True
                rows = data.get("data") if isinstance(data, dict) and isinstance(data.get("data"), list) else []
                for m in rows:
                    if not isinstance(m, dict):
                        continue
                    mid = str(m.get("id") or "").strip()
                    if not mid:
                        continue
                    caps = m.get("capabilities") if isinstance(m.get("capabilities"), dict) else {}
                    if caps and caps.get("completion_chat") is False:
                        continue
                    served.append(mid)
                    aliases = m.get("aliases") if isinstance(m.get("aliases"), list) else []
                    for alias in aliases:
                        al = str(alias or "").strip()
                        if al:
                            served.append(al)
                    if mid not in merged:
                        merged[mid] = {
                            "id": mid,
                            "name": str(m.get("name") or mid),
                            "owned_by": str(m.get("owned_by") or "mistral"),
                            "created": int(m.get("created") or int(time.time())),
                            "context_window": int(m.get("max_context_length") or 128000),
                            "supports_reasoning": bool(caps.get("reasoning") or "reasoning" in mid.lower()),
                        }
            except Exception as exc:
                errors.append("%s(%s): %s" % (acct.label, sync_bucket, _redact_sensitive_text(exc)[:120]))
        if any_ok:
            with acct._lock:
                acct.served_models = list(dict.fromkeys(served))

    if merged:
        _save_catalog(cfg["accounts_dir"], sorted(merged.values(), key=lambda x: x["id"]))
    pool.save_state()
    invalidate_overview()
    return {
        "ok": bool(merged),
        "count": len(merged),
        "models": sorted(merged.keys()),
        "errors": errors,
    }


def keepalive(cfg):
    """Periodic background refresh of enabled accounts' dual-pool budgets."""
    if not configured_config(cfg):
        return {"ok": False, "refreshed": 0}
    res = refresh_credits(cfg, manual=False)
    return {"ok": True, "refreshed": res.get("refreshed", 0), "total": res.get("total", 0)}


class MistralPkceManager:
    """In-memory PKCE S256 sign-in manager for Mistral Console browser OAuth."""

    def __init__(self):
        self._lock = threading.Lock()
        self._attempts = {}

    def _prune_locked(self, now):
        expired = [pid for pid, rec in self._attempts.items() if rec["expires_at"] <= now]
        for pid in expired:
            self._attempts.pop(pid, None)

    @staticmethod
    def _safe_console_url(raw_url, console_base, require_prefix=""):
        if not isinstance(raw_url, str) or not raw_url:
            return ""
        try:
            exp = urllib.parse.urlparse(console_base)
            got = urllib.parse.urlparse(raw_url)
            if got.scheme != exp.scheme or got.netloc != exp.netloc or got.username or got.password:
                return ""
            if require_prefix and not (got.path or "").startswith(require_prefix):
                return ""
            return raw_url
        except Exception:
            return ""

    def start(self, cfg, uid="", label="", priority=100, base_url="", proxy_slot=""):
        console_base = _normalize_url(cfg.get("console_base"), DEFAULT_CONSOLE_BASE, require_https=True)
        clean_base_url = _normalize_url(base_url, "") if str(base_url or "").strip() else ""
        if uid:
            pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
            if pool.get(uid) is None:
                raise MistralNotFound("找不到目标 Mistral 账号：%s" % uid)

        verifier = base64.urlsafe_b64encode(secrets.token_bytes(48)).rstrip(b"=").decode("ascii")
        challenge = base64.urlsafe_b64encode(
            hashlib.sha256(verifier.encode("ascii")).digest()
        ).rstrip(b"=").decode("ascii")

        headers = {
            "Accept": "application/json",
            "Content-Type": "application/json",
            "User-Agent": str(cfg.get("user_agent") or DEFAULT_USER_AGENT),
        }
        st, _hdrs, payload = _http_json(
            "POST",
            console_base + "/api/vibe/sign-in",
            headers,
            body={"code_challenge": challenge, "code_challenge_method": "S256"},
            timeout=15.0,
            allow_redirects=False,
        )
        if st >= 400 or not isinstance(payload, dict):
            raise MistralUnavailable("发起 Mistral PKCE 登录失败（HTTP %d）" % st, status=502)

        process_id = str(payload.get("process_id") or "")
        sign_in_url = self._safe_console_url(payload.get("sign_in_url"), console_base)
        poll_url = self._safe_console_url(payload.get("poll_url"), console_base, require_prefix="/api/vibe/sign-in")
        if not SAFE_PROCESS_ID_RE.match(process_id) or not sign_in_url or not poll_url:
            raise MistralUnavailable("Mistral PKCE 返回了异常的登录参数", status=502)

        now = time.time()
        expires_at = now + PKCE_ATTEMPT_TTL
        with self._lock:
            self._prune_locked(now)
            self._attempts[process_id] = {
                "verifier": verifier,
                "poll_url": poll_url,
                "console_base": console_base,
                "expires_at": expires_at,
                "in_exchange": False,
                "uid": str(uid or "").strip(),
                "label": str(label or "").strip(),
                "priority": _clamped_int(priority, 100, -1000, 1000),
                "base_url": clean_base_url,
                "proxy_slot": str(proxy_slot or "").strip(),
            }
        return {
            "ok": True,
            "process_id": process_id,
            "sign_in_url": sign_in_url,
            "expires_at": int(expires_at * 1000),
        }

    def poll(self, cfg, process_id):
        pid = str(process_id or "").strip()
        now = time.time()
        with self._lock:
            self._prune_locked(now)
            attempt = self._attempts.get(pid)
            if attempt is None:
                raise MistralNotFound("PKCE 登录会话不存在或已过期")
            if attempt.get("in_exchange"):
                return {"ok": True, "status": "pending"}
            poll_url = attempt["poll_url"]

        headers = {
            "Accept": "application/json",
            "User-Agent": str(cfg.get("user_agent") or DEFAULT_USER_AGENT),
        }
        st, _hdrs, polled = _http_json("GET", poll_url, headers, timeout=15.0, allow_redirects=False)
        if st >= 400 or not isinstance(polled, dict):
            return {"ok": True, "status": "pending", "warning": "poll HTTP %d" % st}

        status = str(polled.get("status") or "").strip().lower()
        if status == "pending":
            return {"ok": True, "status": "pending"}
        if status != "completed":
            with self._lock:
                self._attempts.pop(pid, None)
            return {
                "ok": False,
                "status": status if status in ("expired", "denied") else "failed",
                "error": str(polled.get("message") or ("PKCE 登录状态：" + status)),
            }

        exchange_token = str(polled.get("exchange_token") or "").strip()
        if not exchange_token:
            with self._lock:
                self._attempts.pop(pid, None)
            raise MistralUnavailable("Mistral 登录完成但未返回 exchange_token", status=502)

        # Atomically claim exchange ownership to prevent concurrent poll re-entry
        with self._lock:
            live = self._attempts.get(pid)
            if live is None:
                raise MistralNotFound("PKCE 登录会话不存在或已过期")
            if live.get("in_exchange"):
                return {"ok": True, "status": "pending"}
            live["in_exchange"] = True
            attempt_snap = dict(live)

        try:
            ex_url = "%s/api/vibe/sign-in/%s/exchange" % (
                attempt_snap["console_base"], urllib.parse.quote(pid, safe="")
            )
            ex_st, _ex_hdrs, exchanged = _http_json(
                "POST",
                ex_url,
                dict(headers, **{"Content-Type": "application/json"}),
                body={"exchange_token": exchange_token, "code_verifier": attempt_snap["verifier"]},
                timeout=15.0,
                allow_redirects=False,
            )
        finally:
            with self._lock:
                self._attempts.pop(pid, None)

        api_key = str((exchanged or {}).get("api_key") or "").strip() if isinstance(exchanged, dict) else ""
        if ex_st >= 400 or not LEGAL_KEY_RE.match(api_key):
            raise MistralUnavailable("Mistral PKCE 换取 Key 失败（HTTP %d）" % ex_st, status=502)

        pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
        existing = pool.get(attempt_snap["uid"]) if attempt_snap["uid"] else None
        if existing is not None:
            doc = existing.to_auth_doc()
            doc["apiKey"] = api_key
            acct = pool.upsert(doc)
        else:
            count = len(pool.snapshot_accounts()) + 1
            acct = pool.upsert({
                "uid": "ms_" + secrets.token_hex(6),
                "label": attempt_snap["label"] or ("Mistral Vibe #%d" % count),
                "apiKey": api_key,
                "studioApiKey": "",
                "baseUrl": attempt_snap["base_url"],
                "channelMode": "",
                "priority": attempt_snap["priority"],
                "proxySlot": attempt_snap["proxy_slot"],
                "note": "PKCE 登录",
            })

        try:
            refresh_account_budget(cfg, acct, manual=True)
            sync_models(cfg, uid=acct.uid)
        except Exception:
            pass
        pool.save_state()
        invalidate_overview()
        return {
            "ok": True,
            "status": "done",
            "account": acct.to_public_dict(cfg),
        }


_PKCE = MistralPkceManager()


def pkce_start(cfg, payload=None):
    p = payload if isinstance(payload, dict) else {}
    return _PKCE.start(
        cfg,
        uid=p.get("uid") or "",
        label=p.get("label") or p.get("name") or "",
        priority=p.get("priority", 100),
        base_url=p.get("base_url") or "",
        proxy_slot=p.get("proxy_slot") or "",
    )


def pkce_poll(cfg, process_id):
    return _PKCE.poll(cfg, process_id)


# ---------------------------------------------------------------------------
# Health, Overview & Account Management Operations
# ---------------------------------------------------------------------------


def health(cfg):
    if not configured_config(cfg):
        return {"ok": False, "configured": False, "accounts_total": 0, "accounts_ready": 0}
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    now = time.time()
    accts = pool.snapshot_accounts()
    total = len(accts)
    ready = sum(1 for a in accts if not a.disabled and a.cool_until <= now)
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
    st = pool.core_pool_status(config=cfg)
    with pool._lock:
        pool_accounts = list(pool.accounts)
    core_size = int(st.get("core_pool_size") or 0)
    max_sessions = int(st.get("core_max_sessions") or 0)
    max_conc = int(st.get("max_concurrent") or cfg.get("max_concurrent") or DEFAULT_MAX_CONCURRENT)
    ttl_min = int(st.get("core_session_ttl_minutes") or 30)
    core_uids = set(st.get("active_uids") or ())
    uids = [a.uid for a in pool_accounts if a.uid]
    sess_stats = pool._scheduler.account_session_stats(uids, now=now) if uids else {}

    accounts = [
        a.to_public_dict(
            cfg,
            active_sessions=int((sess_stats.get(a.uid) or {}).get("active_sessions", 0)),
            max_sessions=(max_sessions if core_size > 0 else 0),
            in_core=bool(core_size > 0 and a.uid in core_uids),
            max_concurrent=max_conc,
            soonest_session_expiry=(sess_stats.get(a.uid) or {}).get("soonest_expiry"),
            small_sessions=int((sess_stats.get(a.uid) or {}).get("small_sessions", 0)),
        )
        for a in pool_accounts
    ]

    total = len(accounts)
    ready = sum(1 for a in accounts if a["status"] == "ready")
    cooling = sum(1 for a in accounts if a["status"] == "cooling")
    disabled = sum(1 for a in accounts if a["status"] == "disabled")
    vibe_total = round(sum(float((a["vibe_quota"] or {}).get("total") or 0) for a in accounts if not a["disabled"]), 2)
    vibe_used = round(sum(float((a["vibe_quota"] or {}).get("used") or 0) for a in accounts if not a["disabled"]), 2)
    vibe_remaining = round(sum(float((a["vibe_quota"] or {}).get("remaining") or 0) for a in accounts if not a["disabled"]), 2)
    studio_total = round(sum(float((a["studio_quota"] or {}).get("total") or 0) for a in accounts if not a["disabled"]), 2)
    studio_used = round(sum(float((a["studio_quota"] or {}).get("used") or 0) for a in accounts if not a["disabled"]), 2)
    studio_remaining = round(sum(float((a["studio_quota"] or {}).get("remaining") or 0) for a in accounts if not a["disabled"]), 2)
    active_sessions_total = sum(int(a["active_sessions"] or 0) for a in accounts)
    active_concurrent_total = sum(int(a["in_flight"] or 0) for a in accounts)
    # Effective capacity accounts: ready accounts that have at least one non-exhausted/non-cooled bucket
    # (falls back to ready if all cached snapshots look exhausted/stale)
    usable_ready = sum(
        1 for a in pool_accounts
        if pool._policy.is_eligible_for_core(a, now, cfg=cfg, ignore_exhausted=False)
    )
    cap_accts = usable_ready if usable_ready > 0 else ready
    total_max_concurrent = cap_accts * max_conc
    total_max_sessions = (cap_accts * max_sessions) if core_size > 0 else 0
    effective_ttl_min = ttl_min if core_size > 0 else max(1, int(wb_core_pool.DEFAULT_FULL_POOL_AFFINITY_TTL // 60))
    models_list = [m["id"] for m in model_entries(cfg)]
    drift_accounts = []
    for a in accounts:
        if a.get("disabled") or a.get("effective_channel_mode") == "api_only":
            continue
        da = a.get("vibe_drift")
        if isinstance(da, dict):
            drift_accounts.append({
                "uid": a["uid"],
                "label": a["label"],
                "delta_api": da.get("delta_api", 0.0),
                "delta_vibe": da.get("delta_vibe", 0.0),
                "vibe_reqs": da.get("vibe_reqs", 0),
                "detected_at": da.get("detected_at", 0.0),
            })
    vibe_drift_alert = None
    if drift_accounts:
        vibe_drift_alert = {
            "detected": True,
            "count": len(drift_accounts),
            "total_delta_api": round(sum(float(x["delta_api"] or 0.0) for x in drift_accounts), 4),
            "detected_at": max(float(x["detected_at"] or 0.0) for x in drift_accounts),
            "accounts": drift_accounts,
        }

    data = {
        "provider": "mistral",
        "accounts": accounts,
        "summary": {
            "total": total,
            "ready": ready,
            "cooling": cooling,
            "disabled": disabled,
            "vibe_total_usd": vibe_total,
            "vibe_used_usd": vibe_used,
            "vibe_remaining_usd": vibe_remaining,
            "studio_total_usd": studio_total,
            "studio_used_usd": studio_used,
            "studio_remaining_usd": studio_remaining,
            "max_concurrent": max_conc,
            "total_max_concurrent": total_max_concurrent,
            "active_sessions": active_sessions_total,
            "total_max_sessions": total_max_sessions,
            "active_concurrent": active_concurrent_total,
            "core_pool_size": core_size,
            "core_max_sessions": max_sessions,
            "core_session_ttl_minutes": ttl_min,
            "effective_session_ttl_minutes": effective_ttl_min,
            "core_in_use": sum(1 for a in accounts if a["in_core"]),
            "overflow_picks": int(st.get("overflow_picks") or 0),
            "evicted_small": int(st.get("evicted_small") or 0),
            "evicted_idle": int(st.get("evicted_idle") or 0),
            "busy_520": int(st.get("busy_520") or 0),
            "vibe_drift_alert": vibe_drift_alert,
        },
        "image_codec": wb_image_codec.codec_status(
            max_edge=cfg.get("image_max_edge", IMAGE_MAX_EDGE_DEFAULT),
            quality=cfg.get("image_compress_quality", IMAGE_COMPRESS_QUALITY_DEFAULT),
        ),
        "models": {
            "count": len(models_list),
            "list": models_list,
            "model_map": dict(cfg.get("model_map") or {}),
        },
        "config": masked_config(adir),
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
        raise MistralNotFound("找不到 Mistral 账号：%s" % uid)
    t0 = time.monotonic()
    bud = refresh_account_budget(cfg, acct, manual=True)
    model_sync = sync_models(cfg, uid=acct.uid)
    elapsed_ms = int((time.monotonic() - t0) * 1000)
    if not model_sync.get("ok"):
        err = "; ".join(model_sync.get("errors") or []) or bud.get("error") or "无法连接 Mistral 上游"
        raise MistralUnavailable("测试失败：%s" % err, status=502)
    pool.note_success(acct, force_clear_cooldown=True)
    pool.save_state()
    invalidate_overview()
    vq = acct.vibe_quota or {}
    sq = acct.studio_quota or {}
    return {
        "ok": True,
        "uid": acct.uid,
        "elapsed_ms": elapsed_ms,
        "models_count": model_sync.get("count", 0),
        "vibe_remaining": vq.get("remaining"),
        "studio_remaining": sq.get("remaining"),
        "message": "测试通过（%dms，发现 %d 模型，Vibe 剩余 $%s / Studio 剩余 $%s）"
        % (
            elapsed_ms,
            model_sync.get("count", 0),
            vq.get("remaining") if vq.get("remaining") is not None else "-",
            sq.get("remaining") if sq.get("remaining") is not None else "-",
        ),
    }


def _pick_default_stream_test_model(cfg, acct):
    mmap = cfg.get("model_map") if isinstance(cfg, dict) and isinstance(cfg.get("model_map"), dict) else {}
    mapped_targets = [str(v).strip() for v in mmap.values() if str(v or "").strip()]
    if "deepseek-v4-1-flash-1017" in mapped_targets:
        return "deepseek-v4-1-flash-1017"
    if mapped_targets:
        return mapped_targets[0]
    with acct._lock:
        served = list(acct.served_models)
    if served:
        if "deepseek-v4-1-flash-1017" in served:
            return "deepseek-v4-1-flash-1017"
        return served[0]
    return DEFAULT_MODEL


def stream_test_account(cfg, uid, model=None, bucket="vibe"):
    """Run a direct, isolated real streaming chat test against one Mistral account.

    Intentionally bypasses pool selection, cooldown mutation, failover, and usage logs
    so the result reflects the exact target account and bucket without disturbing routing.
    """
    if not configured_config(cfg):
        raise MistralBadRequest("Mistral 出口未启用")
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise MistralNotFound("找不到 Mistral 账号：%s" % uid)

    norm_bucket = str(bucket or "vibe").strip().lower() or "vibe"
    if norm_bucket not in ("vibe", "api"):
        raise MistralBadRequest("bucket 仅支持 vibe 或 api")

    with pool._lock:
        pool._resolve_proxy_urls_locked()

    if model is not None and not isinstance(model, str):
        raise MistralBadRequest("model 参数必须为字符串")
    raw_model = str(model or "").strip()
    if len(raw_model) > 160:
        raise MistralBadRequest("model 名称过长（上限 160 字符）")
    upstream_model = resolve_upstream_model(raw_model, cfg) if raw_model else _pick_default_stream_test_model(cfg, acct)
    result_base = {
        "uid": acct.uid,
        "label": acct.label,
        "model": upstream_model,
        "bucket": norm_bucket,
        "status": 0,
        "first_token_ms": 0,
        "elapsed_ms": 0,
        "preview": "",
        "usage": None,
        "error": "",
    }

    if not acct.key_for_bucket(norm_bucket):
        err = "账号缺少可用于 %s 池的 API Key" % ("Studio" if norm_bucket == "api" else "Vibe")
        return dict(result_base, ok=False, error=err, message=err)

    req_body, _ = prepare_mistral_payload(
        {
            "model": upstream_model,
            "messages": [{"role": "user", "content": "hi"}],
            "max_tokens": 64,
            "temperature": 0,
            "stream": True,
        },
        upstream_model,
        cfg,
        bucket=norm_bucket,
    )

    ft_timeout = _safe_positive_float(
        cfg.get("first_token_timeout_seconds"), DEFAULT_FIRST_TOKEN_TIMEOUT
    )
    hard_cap = max(60.0, ft_timeout + 30.0)
    t0 = time.monotonic()
    hard_deadline = t0 + hard_cap

    raw_resp = None
    stream = None
    upstream_status = 0
    first_token_ms = 0
    answer_parts = []
    reasoning_parts = []
    saw_output = False
    preview_cap = 500
    rate_limits_updated = False

    def _append_capped(parts, cur_len, text):
        if not text or cur_len >= preview_cap:
            return cur_len
        take = text[: preview_cap - cur_len]
        parts.append(take)
        return cur_len + len(take)

    ans_len = 0
    reason_len = 0

    try:
        raw_resp = _open_mistral_http(
            acct, cfg, req_body, bucket=norm_bucket, session_key=None, timeout=ft_timeout
        )
        if norm_bucket == "api":
            acct.note_api_activity()
        upstream_status = int(getattr(raw_resp, "status", 200) or 200)
        if pool.capture_rate_limits(
            acct,
            getattr(raw_resp, "headers", None),
            upstream_status,
            bucket=norm_bucket,
            is_quota_error=False,
            apply_cooldown=False,
        ):
            rate_limits_updated = True

        stream = MistralStream(
            raw_resp,
            upstream_model,
            acct,
            pool=None,
            requested_model=upstream_model,
            bucket=norm_bucket,
            deadline=hard_deadline,
        )
        stream.preflight()
        rem_after_preflight = max(0.2, hard_deadline - time.monotonic())
        _set_response_timeout(stream.raw, min(30.0, max(0.2, min(ft_timeout, rem_after_preflight))))

        frames_read = 0
        bytes_read = 0
        for chunk in stream:
            if time.monotonic() > hard_deadline:
                raise TimeoutError("流式测试总耗时超过 %ds，已中止" % int(hard_cap))
            frames_read += 1
            bytes_read += len(chunk) if isinstance(chunk, (bytes, bytearray, str)) else 0
            if frames_read > STREAM_TEST_MAX_FRAMES or bytes_read > STREAM_TEST_MAX_BYTES:
                break
            text_chunk = chunk.decode("utf-8", "replace") if isinstance(chunk, (bytes, bytearray)) else str(chunk)
            for line in text_chunk.splitlines():
                line = line.strip()
                if not line.startswith("data:"):
                    continue
                data_s = line[5:].strip()
                if not data_s or data_s == "[DONE]":
                    continue
                try:
                    ev = json.loads(data_s)
                except Exception:
                    continue
                choices = ev.get("choices")
                if not isinstance(choices, list) or not choices:
                    continue
                delta = choices[0].get("delta") if isinstance(choices[0], dict) else None
                if not isinstance(delta, dict):
                    continue
                c_txt = delta.get("content") if isinstance(delta.get("content"), str) else ""
                r_txt = delta.get("reasoning_content") if isinstance(delta.get("reasoning_content"), str) else ""
                has_tc = isinstance(delta.get("tool_calls"), list) and len(delta["tool_calls"]) > 0
                if c_txt or r_txt or has_tc:
                    saw_output = True
                    if first_token_ms == 0:
                        first_token_ms = max(1, int((time.monotonic() - t0) * 1000))
                    if c_txt:
                        ans_len = _append_capped(answer_parts, ans_len, c_txt)
                    if r_txt:
                        reason_len = _append_capped(reasoning_parts, reason_len, r_txt)

        elapsed_ms = max(1, int((time.monotonic() - t0) * 1000))
        preview = "".join(answer_parts).strip() or "".join(reasoning_parts).strip()
        if saw_output and not preview:
            preview = "（模型返回了工具调用，无文本预览）"
        usage = dict(stream._usage) if isinstance(stream._usage, dict) else None
        ok = bool(saw_output)
        err_msg = "" if ok else "上游流式响应结束，但未返回任何有效输出内容"
        msg = (
            "流式测试通过（首字 %dms / 总耗时 %dms / %s / %s）"
            % (first_token_ms, elapsed_ms, norm_bucket, upstream_model)
            if ok
            else "流式测试失败：%s" % err_msg
        )
        return dict(
            result_base,
            ok=ok,
            status=upstream_status,
            first_token_ms=first_token_ms,
            elapsed_ms=elapsed_ms,
            preview=preview,
            usage=usage,
            error=err_msg,
            message=msg,
        )
    except MistralError as exc:
        if getattr(exc, "headers", None):
            if pool.capture_rate_limits(
                acct,
                exc.headers,
                exc.status,
                bucket=norm_bucket,
                is_quota_error=isinstance(exc, MistralQuotaError),
                apply_cooldown=False,
            ):
                rate_limits_updated = True
        elapsed_ms = max(1, int((time.monotonic() - t0) * 1000))
        preview = "".join(answer_parts).strip() or "".join(reasoning_parts).strip()
        err_msg = _redact_sensitive_text(exc)
        return dict(
            result_base,
            ok=False,
            status=int(exc.status or upstream_status or 502),
            first_token_ms=first_token_ms,
            elapsed_ms=elapsed_ms,
            preview=preview,
            error=err_msg,
            message="流式测试失败（HTTP %d）：%s" % (int(exc.status or 502), err_msg),
        )
    except (socket.timeout, TimeoutError, OSError, http.client.HTTPException) as exc:
        elapsed_ms = max(1, int((time.monotonic() - t0) * 1000))
        preview = "".join(answer_parts).strip() or "".join(reasoning_parts).strip()
        err_msg = _redact_sensitive_text(exc)
        return dict(
            result_base,
            ok=False,
            status=upstream_status or 502,
            first_token_ms=first_token_ms,
            elapsed_ms=elapsed_ms,
            preview=preview,
            error=err_msg,
            message="流式测试超时或中断：%s" % err_msg,
        )
    finally:
        if stream is not None:
            stream.close()
        elif raw_resp is not None:
            try:
                raw_resp.close()
            except Exception:
                pass
        if rate_limits_updated:
            pool.save_state()
            invalidate_overview()


def test_connection(cfg):
    if not configured_config(cfg):
        raise MistralBadRequest("Mistral 出口未启用")
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    candidates = [a for a in pool.snapshot_accounts() if not a.disabled]
    if not candidates:
        raise MistralUnavailable("没有可用的 Mistral 账号可供连通性测试", status=503)
    return test_account(cfg, candidates[0].uid)


def enable(cfg, uid):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise MistralNotFound("找不到 Mistral 账号：%s" % uid)
    with acct._lock:
        acct.disabled = False
        acct.disabled_reason = ""
        acct.cool_until = 0.0
        acct.cool_reason = ""
        acct.vibe_cool_until = 0.0
        acct.api_cool_until = 0.0
        acct.consec_errors = 0
        acct.last_error = ""
    pool.save_state()
    invalidate_overview()
    return {"ok": True, "uid": uid}


def disable(cfg, uid, reason=""):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise MistralNotFound("找不到 Mistral 账号：%s" % uid)
    with acct._lock:
        acct.disabled = True
        acct.disabled_reason = str(reason or "手动停用")[:200]
    pool.prune_account(acct.uid, reason="disabled")
    pool.save_state()
    invalidate_overview()
    return {"ok": True, "uid": uid}


def remove(cfg, uid):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    res = pool.remove(uid)
    invalidate_overview()
    return res


def clear_cooldown(cfg, uid):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise MistralNotFound("找不到 Mistral 账号：%s" % uid)
    with acct._lock:
        acct.cool_until = 0.0
        acct.cool_reason = ""
        acct.vibe_cool_until = 0.0
        acct.api_cool_until = 0.0
        acct.consec_errors = 0
        acct._transient_count = 0
        acct.last_error = ""
    pool.save_state()
    invalidate_overview()
    return {"ok": True, "uid": uid}


def set_note(cfg, uid, note):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise MistralNotFound("找不到 Mistral 账号：%s" % uid)
    with acct._lock:
        acct.note = str(note or "")[:300]
    save_auth(cfg["accounts_dir"], acct.to_auth_doc())
    invalidate_overview()
    return {"ok": True, "uid": uid, "note": acct.note}


def set_proxy_slot(cfg, uid, slot_id):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise MistralNotFound("找不到 Mistral 账号：%s" % uid)
    slot = str(slot_id or "").strip()
    with acct._lock:
        acct.proxy_slot = slot
    with pool._lock:
        pool._resolve_proxy_urls_locked(force=True)
    save_auth(cfg["accounts_dir"], acct.to_auth_doc())
    invalidate_overview()
    return {"ok": True, "uid": uid, "proxy_slot": slot}


def set_channel_mode(cfg, uid, mode):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise MistralNotFound("找不到 Mistral 账号：%s" % uid)
    ch = str(mode or "").strip().lower()
    if ch not in VALID_ACCOUNT_CHANNEL_MODES:
        raise MistralBadRequest("channel_mode 必须为 空(继承全局) / vibe_then_api / vibe_only / api_only")
    with acct._lock:
        if acct.channel_mode != ch:
            acct.channel_mode = ch
            acct.reset_drift_state_locked()
    save_auth(cfg["accounts_dir"], acct.to_auth_doc())
    invalidate_overview()
    return {"ok": True, "uid": uid, "channel_mode": ch}


def set_priority(cfg, uid, priority):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise MistralNotFound("找不到 Mistral 账号：%s" % uid)
    prio = _clamped_int(priority, 100, -1000, 1000)
    with acct._lock:
        acct.priority = prio
    save_auth(cfg["accounts_dir"], acct.to_auth_doc())
    invalidate_overview()
    return {"ok": True, "uid": uid, "priority": prio}


def batch_action(cfg, action, uids):
    act = str(action or "").strip().lower()
    if act not in ("enable", "disable", "clear-cooldown", "delete", "refresh"):
        raise MistralBadRequest("不支持的批量操作：%s" % act)
    if not isinstance(uids, list) or not uids:
        raise MistralBadRequest("uids 不能为空")
    ok_ids = []
    failed = []
    for raw_uid in uids:
        uid = str(raw_uid or "").strip()
        if not uid:
            continue
        try:
            if act == "enable":
                enable(cfg, uid)
            elif act == "disable":
                disable(cfg, uid)
            elif act == "clear-cooldown":
                clear_cooldown(cfg, uid)
            elif act == "delete":
                remove(cfg, uid)
            elif act == "refresh":
                refresh_credits(cfg, uid=uid, manual=True)
            ok_ids.append(uid)
        except Exception as exc:
            failed.append({"uid": uid, "error": _redact_sensitive_text(exc)[:160]})
    invalidate_overview()
    return {"ok": True, "action": act, "succeeded": ok_ids, "failed": failed}


# ---------------------------------------------------------------------------
# Import / Export (JSON array/object or lines: label|api_key[|studio_key])
# ---------------------------------------------------------------------------


def _looks_like_raw_api_key(token):
    """Heuristic: a 28+ char ASCII random token without spaces, '@' or CJK."""
    s = str(token or "").strip()
    if not s or "@" in s or " " in s:
        return False
    return bool(RAW_RANDOM_KEY_RE.match(s))


def _parse_import_entries(raw_entries):
    if isinstance(raw_entries, dict):
        if isinstance(raw_entries.get("accounts"), list):
            return raw_entries["accounts"]
        return [raw_entries]
    if isinstance(raw_entries, list):
        return raw_entries
    if isinstance(raw_entries, str):
        text = raw_entries.strip()
        if not text:
            return []
        if text.startswith("[") or text.startswith("{"):
            try:
                parsed = json.loads(text)
                return _parse_import_entries(parsed)
            except Exception:
                pass
        items = []
        for idx, raw_line in enumerate(text.splitlines(), 1):
            line = raw_line.strip()
            if not line or line.startswith("#"):
                continue
            # Split on single delimiter without collapsing consecutive empties (e.g. label||studioKey)
            if "|" in line:
                parts = [p.strip() for p in line.split("|")]
            elif "\t" in line:
                parts = [p.strip() for p in line.split("\t")]
            else:
                parts = [line]
            if len(parts) == 1:
                items.append({"label": "", "apiKey": parts[0]})
            elif len(parts) == 2:
                # Guard against accidentally storing a raw Mistral key as a public label
                if _looks_like_raw_api_key(parts[0]) and _looks_like_raw_api_key(parts[1]):
                    items.append({"label": "", "apiKey": parts[0], "studioApiKey": parts[1]})
                else:
                    items.append({"label": parts[0], "apiKey": parts[1]})
            else:
                items.append({
                    "label": parts[0],
                    "apiKey": parts[1],
                    "studioApiKey": parts[2],
                    "note": parts[3] if len(parts) > 3 else "",
                })
        return items
    raise MistralBadRequest("不支持的导入格式，请提供 JSON 或每行「名称|VibeKey|StudioKey(可选)」文本")


def _normalize_import_item(item, fallback_index):
    if not isinstance(item, dict):
        raise MistralBadRequest("导入条目必须是对象")
    api_key = str(item.get("apiKey") or item.get("api_key") or item.get("key") or "").strip()
    studio_key = str(item.get("studioApiKey") or item.get("studio_api_key") or "").strip()
    if not api_key and studio_key:
        api_key = studio_key
        studio_key = ""
    if not LEGAL_KEY_RE.match(api_key):
        raise MistralBadRequest("第 %d 条缺少合法的 Mistral API Key" % fallback_index)
    if studio_key and not LEGAL_KEY_RE.match(studio_key):
        raise MistralBadRequest("第 %d 条 Studio Key 格式非法" % fallback_index)
    label = str(item.get("label") or item.get("name") or item.get("email") or "").strip()
    if not label or label == api_key or label == studio_key:
        label = "Mistral-%s" % api_key[-4:]
    uid = _safe_uid(item.get("uid") or "")
    if not uid:
        uid = "ms_" + hashlib.sha256(api_key.encode("utf-8")).hexdigest()[:12]
    base_url = str(item.get("baseUrl") or item.get("base_url") or "").strip()
    if base_url:
        base_url = _normalize_url(base_url, DEFAULT_API_BASE)
    ch = str(item.get("channelMode") or item.get("channel_mode") or "").strip().lower()
    if ch not in VALID_ACCOUNT_CHANNEL_MODES:
        ch = ""
    return {
        "uid": uid,
        "label": label[:120],
        "apiKey": api_key,
        "studioApiKey": studio_key,
        "baseUrl": base_url,
        "channelMode": ch,
        "priority": _clamped_int(item.get("priority"), 100, -1000, 1000),
        "proxySlot": str(item.get("proxySlot") or item.get("proxy_slot") or "").strip(),
        "note": str(item.get("note") or "")[:300],
        "createdAt": str(item.get("createdAt") or wb_time.iso_seconds(time.time())),
    }


def _bg_refresh_imported(cfg, imported_accounts):
    try:
        workers = min(4, len(imported_accounts))
        if workers > 0:
            with ThreadPoolExecutor(max_workers=workers) as ex:
                list(ex.map(lambda a: refresh_account_budget(cfg, a, manual=True), imported_accounts))
            sync_models(cfg, uid=imported_accounts[0].uid)
            pool_for(cfg["accounts_dir"], trigger_auto=False).save_state()
            invalidate_overview()
    except Exception:
        pass


def import_accounts(cfg, raw_entries, dry_run=False, overwrite=False, refresh=False):
    items = _parse_import_entries(raw_entries)
    if not items:
        raise MistralBadRequest("没有解析到任何可导入的 Mistral 账号")

    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    existing_uids = {a.uid for a in pool.snapshot_accounts()}
    preview = []
    errors = []
    imported = []
    skipped = []

    for idx, raw in enumerate(items, 1):
        try:
            doc = _normalize_import_item(raw, idx)
        except MistralError as exc:
            errors.append({"index": idx, "error": str(exc)})
            continue
        exists = doc["uid"] in existing_uids
        if exists and not overwrite:
            skipped.append({"uid": doc["uid"], "label": doc["label"], "reason": "已存在"})
            preview.append({"uid": doc["uid"], "label": doc["label"], "masked_key": _mask_secret(doc["apiKey"]), "action": "skip"})
            continue
        preview.append({
            "uid": doc["uid"],
            "label": doc["label"],
            "masked_key": _mask_secret(doc["apiKey"]),
            "has_studio_key": bool(doc["studioApiKey"]),
            "action": "overwrite" if exists else "create",
        })
        if not dry_run:
            acct = pool.upsert(doc)
            existing_uids.add(acct.uid)
            imported.append(acct)

    refresh_async = False
    if not dry_run and imported:
        if refresh:
            if len(imported) > ASYNC_IMPORT_REFRESH_THRESHOLD:
                refresh_async = True
                threading.Thread(
                    target=_bg_refresh_imported,
                    args=(dict(cfg), list(imported)),
                    name="mistral-import-refresh",
                    daemon=True,
                ).start()
            else:
                _bg_refresh_imported(cfg, imported)
        pool.save_state()
        invalidate_overview()

    return {
        "ok": True,
        "dry_run": bool(dry_run),
        "total": len(items),
        "imported": len(imported),
        "skipped": len(skipped),
        "refresh_async": refresh_async,
        "errors": errors,
        "preview": preview,
    }


def export_accounts(cfg, uids=None, include_secrets=True):
    pool = pool_for(cfg["accounts_dir"], trigger_auto=False)
    want = {str(u).strip() for u in uids} if uids else None
    out = []
    for acct in pool.snapshot_accounts():
        if want is not None and acct.uid not in want:
            continue
        doc = acct.to_auth_doc()
        if not include_secrets:
            doc["apiKey"] = _mask_secret(doc["apiKey"])
            doc["studioApiKey"] = _mask_secret(doc["studioApiKey"])
        out.append(doc)
    return {
        "provider": "mistral",
        "exported_at": wb_time.iso_seconds(time.time()),
        "count": len(out),
        "accounts": out,
    }

#!/usr/bin/env python3
"""WPS 灵犀（lingxi.wps.cn / lingxi.kdocs.cn）原生直连适配器、账号池与核心调度。

把 WPS 灵犀三步协议（`cowork/sessions` → `credits/runs` → `agent-runtime/chat/completions`）
直接集成进本网关进程：

- 复用 `wb_accounts.SessionAffinity` 与 `reconcile_core_working_set` 共享核心基座；
- 兼容多域嵌套 Cookie JSON（如 `cookies[".kdocs.cn"]["wps_sid"]`）与整段 Cookie / 裸 sid；
- 自动展平工具 JSON Schema（展开 `$ref`、消解 `anyOf`/`oneOf`/数组 `type`）；
- 流式响应统一转为标准 OpenAI SSE 帧，修正 `usage.total_tokens` 与扁平缓存字段；
- `429` 按模型冷却隔离并附带短窗口跨号连续 `429` 熔断刹车，防止全池雪崩。
"""

from __future__ import annotations

from collections import deque
from contextlib import contextmanager
import copy
from datetime import datetime, timezone, timedelta
import fcntl
import hashlib
import http.client
import io
import json
import math
import os
import re
import socket
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

import wb_accounts
import wb_settings
import wb_time
import wb_upstream_pool

# ---------------------------------------------------------------------------
# 常量
# ---------------------------------------------------------------------------

BASE_HOST = (
    str(os.environ.get("WB_LINGXI_HOST") or "").strip().rstrip("/")
    or "https://lingxi.wps.cn"
)
FALLBACK_HOST = (
    str(os.environ.get("WB_LINGXI_FALLBACK_HOST") or "").strip().rstrip("/")
    or "https://lingxi.kdocs.cn"
)

EP_PROFILE = "/api/public/v1/account/profile"
EP_PLANS = "/api/aioffice/v1/sessions/plans"
EP_BALANCE = "/api/public/v1/credits/balance"
EP_TASKS = "/api/public/v1/tasks"
EP_CLAIM = "/api/public/v1/tasks/%s/claim"
EP_SESSIONS = "/api/aioffice/v1/cowork/sessions"
EP_RUNS = "/api/public/v1/credits/runs"
EP_CHAT = "/api/public/v1/agent-runtime/chat/completions"

APP_NAME = "lingxi_claw"
APP_VERSION = "1.3.31"
CLIENT_TYPE = "lingxi_claw"
CLIENT_LANG = "zh-CN"
LINGXI_USER_AGENT = (
    str(os.environ.get("WB_LINGXI_USER_AGENT") or "").strip()
    or "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
       "(KHTML, like Gecko) lingxi_claw/1.3.31 Chrome/134.0.0.0 Electron/35.0.0 Safari/537.36"
)
DEVICE_ID = hashlib.sha256(b"workbuddy2api-hub:lingxi").hexdigest()[:32]

CATALOG_TTL = 3600.0
CATALOG_MIN_INTERVAL = 60.0
ERR_THRESHOLD = 3
ERR_COOLDOWN = 600.0
SOFT_COOLDOWN = 60.0
MODEL_ERROR_COOLDOWN = 120.0
CREDIT_COOLDOWN = 600.0
PERMISSION_DENIED_COOLDOWNS = (1800.0, 3600.0, 10800.0, 21600.0)
PERMISSION_BRAKE_THRESHOLD = 3
MAX_OPEN_ATTEMPTS = 5
BUSY_WAIT_SECONDS = 10.0
ERROR_BODY_MAX = 256 * 1024
MODELS_BODY_MAX = 2 * 1024 * 1024
EXPIRING_WINDOW_DAYS_DEFAULT = 15

CORE_POOL_SIZE_DEFAULT = 10
CORE_MAX_SESSIONS_DEFAULT = 3
CORE_SESSION_TTL_DEFAULT = 30

CREDITS_CACHE_MIN_INTERVAL = 300.0
CREDITS_CACHE_MIN_DELTA = 5.0
CREDIT_BASELINE_TTL = 300.0
DEFAULT_MAX_OUTPUT_TOKENS = 131072

RATE_BRAKE_WINDOW_SECONDS = 10.0
RATE_BRAKE_DISTINCT_THRESHOLD = 3
RATE_BRAKE_COOLDOWN_SECONDS = 10.0
EXPORT_FORMAT = "workbuddy-lingxi-export"
EXPORT_VERSION = 1
EXTERNAL_USAGE_THRESHOLD = 5.0
EXTERNAL_USAGE_GRACE_SECONDS = 90.0

DEFAULTS = {
    "enabled": False,
    "timeout_seconds": 30.0,
    "stream_timeout_seconds": 600.0,
    "models_ttl_seconds": 300.0,
    "max_concurrent": 2,
    "busy_wait_seconds": BUSY_WAIT_SECONDS,
    "credits_auto_claim": True,
    "core_pool_size": CORE_POOL_SIZE_DEFAULT,
    "core_max_sessions": CORE_MAX_SESSIONS_DEFAULT,
    "core_session_ttl_minutes": CORE_SESSION_TTL_DEFAULT,
    "reserve_credits": 0.0,
}

# 内置模型目录快照（/api/aioffice/v1/sessions/plans 实测目录兜底）
SEED_CATALOG = (
    {
        "id": "deepseek-v4.1-flash",
        "name": "DeepSeek V4.1 Flash",
        "multiplier": "～0.12x",
        "context_window": 1048576,
        "max_output_tokens": 393216,
        "supports_images": True,
        "supports_reasoning": True,
        "reasoning_efforts": ["low", "high", "max"],
        "description": "原生多模态，推理性能全面提升",
    },
    {
        "id": "deepseek-v4-pro-0813",
        "name": "DeepSeek V4 Pro",
        "multiplier": "0.40x",
        "context_window": 1048576,
        "max_output_tokens": 393216,
        "supports_images": False,
        "supports_reasoning": True,
        "reasoning_efforts": ["low", "high", "max"],
        "description": "适用于复杂代码与深度分析任务",
    },
    {
        "id": "qwen3.8_flash",
        "name": "Qwen3.8-Flash",
        "multiplier": "～0.08x",
        "context_window": 1048576,
        "max_output_tokens": 131072,
        "supports_images": True,
        "supports_reasoning": True,
        "reasoning_efforts": ["low", "high", "max"],
        "description": "原生多模态，拥有出色的响应速度",
    },
    {
        "id": "qwen4_max",
        "name": "Qwen4-Max",
        "multiplier": "0.65x",
        "context_window": 1000000,
        "max_output_tokens": 262144,
        "supports_images": True,
        "supports_reasoning": True,
        "reasoning_efforts": ["low", "high", "max"],
        "description": "千问旗舰多模态模型，适用于编程与复杂智能体任务",
    },
    {
        "id": "mimo-v2.6-pro",
        "name": "Xiaomi MiMo-V2.6 Pro",
        "multiplier": "0.10x",
        "context_window": 1048576,
        "max_output_tokens": 131072,
        "supports_images": True,
        "supports_reasoning": False,
        "reasoning_efforts": [],
        "description": "小米自研模型，原生全模态",
    },
    {
        "id": "GLM-5.4",
        "name": "GLM-5.4",
        "multiplier": "～0.75x",
        "context_window": 1048576,
        "max_output_tokens": 131072,
        "supports_images": True,
        "supports_reasoning": True,
        "reasoning_efforts": ["low", "high", "max"],
        "description": "智谱旗舰模型，强视觉与复杂长程任务能力",
    },
    {
        "id": "GLM-5.3-Flash",
        "name": "GLM-5.3-Flash",
        "multiplier": "~0.11x",
        "context_window": 1048576,
        "max_output_tokens": 131072,
        "supports_images": True,
        "supports_reasoning": True,
        "reasoning_efforts": ["low", "high", "max"],
        "description": "原生多模态，前沿智能普惠",
    },
    {
        "id": "GLM-5.3",
        "name": "GLM-5.3",
        "multiplier": "~0.75x",
        "context_window": 1048576,
        "max_output_tokens": 131072,
        "supports_images": False,
        "supports_reasoning": True,
        "reasoning_efforts": ["low", "high", "max"],
        "description": "智谱旗舰版模型，适用于高精复杂任务",
    },
    {
        "id": "minimax_m3",
        "name": "MiniMax-M3",
        "multiplier": "0.20x",
        "context_window": 1048576,
        "max_output_tokens": 524288,
        "supports_images": True,
        "supports_reasoning": True,
        "reasoning_efforts": [],
        "description": "自适应思考，无需手动调节推理强度",
    },
    {
        "id": "doubao_seed_2_1_pro_260628",
        "name": "Doubao-Seed-2.1 Pro",
        "multiplier": "～0.50x",
        "context_window": 262144,
        "max_output_tokens": 262144,
        "supports_images": True,
        "supports_reasoning": True,
        "reasoning_efforts": ["low", "high", "max"],
        "description": "适用于综合业务场景",
    },
    {
        "id": "kimi-k3",
        "name": "Kimi-K3",
        "multiplier": "1.60x",
        "context_window": 1048576,
        "max_output_tokens": 1048576,
        "supports_images": True,
        "supports_reasoning": True,
        "reasoning_efforts": ["low", "high", "max"],
        "description": "编程能力突出，适用于大型代码库分析",
    },
    {
        "id": "kimi-k3.1-pro",
        "name": "Kimi-K3.1 Pro",
        "multiplier": "~1.10x",
        "context_window": 1048576,
        "max_output_tokens": 1048576,
        "supports_images": True,
        "supports_reasoning": True,
        "reasoning_efforts": ["low", "high", "max"],
        "description": "Kimi 最新旗舰模型，擅长长程代码与研究任务",
    },
    {
        "id": "hy4",
        "name": "Hy4",
        "multiplier": "0.40x",
        "context_window": 1048576,
        "max_output_tokens": 65536,
        "supports_images": True,
        "supports_reasoning": False,
        "reasoning_efforts": [],
        "description": "混元旗舰模型，适用于复杂办公、编程任务",
    },
    {
        "id": "hy4-flash",
        "name": "Hy4-Flash",
        "multiplier": "0.04x",
        "context_window": 1048576,
        "max_output_tokens": 65536,
        "supports_images": True,
        "supports_reasoning": False,
        "reasoning_efforts": [],
        "description": "混元轻量模型，高性价比实用首选",
    },
)
SEED_MODEL_IDS = tuple(item["id"] for item in SEED_CATALOG)
_SEED_BY_LOWER = {item["id"].lower(): dict(item) for item in SEED_CATALOG}

_LOCK = threading.RLock()


# ---------------------------------------------------------------------------
# 异常体系
# ---------------------------------------------------------------------------

class LingxiError(Exception):
    def __init__(self, message, status=None, code=None):
        super().__init__(message)
        self.status = status
        self.code = code


class LingxiAuthError(LingxiError):
    def __init__(self, message, status=401, code=None, permanent=True):
        super().__init__(message, status=status, code=code)
        self.permanent = bool(permanent)


class LingxiBadRequest(LingxiError):
    pass


class LingxiNotFound(LingxiError):
    pass


class LingxiConflict(LingxiError):
    pass


class LingxiRunExpired(LingxiError):
    """一次性 run/session 已失效或冲突（未出帧前可重领一次，不冷却账号）。"""
    pass


class LingxiUpstreamError(LingxiError):
    pass


class LingxiModelError(LingxiUpstreamError):
    """单账号单模型级权限/限流隔离错误。"""
    pass


class LingxiPermissionError(LingxiUpstreamError):
    """上游返回 403 PermissionDenied / 无权限（走阶梯长冷却与跨号快速熔断）。"""
    pass


class LingxiUnavailable(LingxiError):
    pass


class LingxiBusy(LingxiUnavailable):
    """账号池健康但并发名额被占满，返回 520 防止网关误禁用渠道。"""
    pass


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
    return {
        "enabled": raw.get("enabled") is True,
        "timeout_seconds": _positive_float(
            raw.get("timeout_seconds"), DEFAULTS["timeout_seconds"], 1.0, 600.0),
        "stream_timeout_seconds": _positive_float(
            raw.get("stream_timeout_seconds"),
            DEFAULTS["stream_timeout_seconds"], 1.0, 3600.0),
        "models_ttl_seconds": _positive_float(
            raw.get("models_ttl_seconds"),
            DEFAULTS["models_ttl_seconds"], 60.0, 86400.0),
        "max_concurrent": _positive_int(
            raw.get("max_concurrent"), DEFAULTS["max_concurrent"], 1, 20),
        "busy_wait_seconds": _positive_float(
            raw.get("busy_wait_seconds"), DEFAULTS["busy_wait_seconds"], 0.0, 120.0),
        "credits_auto_claim": (
            raw.get("credits_auto_claim", DEFAULTS["credits_auto_claim"]) is not False
        ),
        "core_pool_size": _positive_int(
            raw.get("core_pool_size"), DEFAULTS["core_pool_size"], 0, 50),
        "core_max_sessions": _positive_int(
            raw.get("core_max_sessions"), DEFAULTS["core_max_sessions"], 0, 100),
        "core_session_ttl_minutes": _positive_int(
            raw.get("core_session_ttl_minutes"),
            DEFAULTS["core_session_ttl_minutes"], 1, 1440),
        "reserve_credits": _positive_float(
            raw.get("reserve_credits"), DEFAULTS["reserve_credits"], 0.0, 1000000.0),
    }


def load_config(accounts_dir):
    raw = wb_settings.load(accounts_dir).get("lingxi")
    if not isinstance(raw, dict):
        raw = {}
    out = _clamp_config_fields(raw)
    out["accounts_dir"] = accounts_dir
    return out


def save_config(accounts_dir, patch):
    if not isinstance(patch, dict):
        raise ValueError("lingxi 必须是 JSON 对象")
    with _LOCK:
        data = wb_settings.load(accounts_dir)
        cur = data.get("lingxi") if isinstance(data.get("lingxi"), dict) else {}
        merged = dict(cur)
        for key in (
            "enabled", "timeout_seconds", "stream_timeout_seconds",
            "models_ttl_seconds", "max_concurrent", "busy_wait_seconds",
            "credits_auto_claim", "core_pool_size", "core_max_sessions",
            "core_session_ttl_minutes", "reserve_credits",
        ):
            if key in patch and patch[key] is not None:
                merged[key] = patch[key]
        if "enabled" in patch:
            if not isinstance(patch.get("enabled"), bool):
                raise ValueError("enabled 必须是布尔值")
        elif "enabled" not in merged:
            merged["enabled"] = False
        elif not isinstance(merged.get("enabled"), bool):
            merged["enabled"] = bool(merged.get("enabled"))
        data["lingxi"] = _clamp_config_fields(merged)
        wb_settings.save(accounts_dir, data)
    pool = _POOLS.get(os.path.abspath(str(accounts_dir or ".")))
    if pool is not None:
        _sync_live_pool_config(accounts_dir, data["lingxi"])
    return load_config(accounts_dir)


def configured_config(config):
    return bool(config and config.get("enabled"))


def configured(accounts_dir):
    return configured_config(load_config(accounts_dir))


def masked_config(accounts_dir):
    cfg = load_config(accounts_dir)
    pool = pool_for(accounts_dir, trigger_auto=False)
    stats = pool.stats()
    return {
        "enabled": bool(cfg.get("enabled")),
        "configured": configured_config(cfg),
        "base_url": BASE_HOST,
        "fallback_url": FALLBACK_HOST,
        "accounts": stats["total"],
        "healthy": stats["healthy"],
        "timeout_seconds": cfg["timeout_seconds"],
        "stream_timeout_seconds": cfg["stream_timeout_seconds"],
        "models_ttl_seconds": cfg["models_ttl_seconds"],
        "max_concurrent": cfg["max_concurrent"],
        "busy_wait_seconds": cfg["busy_wait_seconds"],
        "credits_auto_claim": cfg["credits_auto_claim"],
        "core_pool_size": cfg["core_pool_size"],
        "core_max_sessions": cfg["core_max_sessions"],
        "core_session_ttl_minutes": cfg["core_session_ttl_minutes"],
        "reserve_credits": cfg["reserve_credits"],
    }


# ---------------------------------------------------------------------------
# 凭据解析与磁盘存储
# ---------------------------------------------------------------------------

def accounts_path(accounts_dir):
    return os.path.join(str(accounts_dir or "."), "lingxi")


def _auth_filename(uid):
    safe = re.sub(r"[^A-Za-z0-9_.-]+", "_", str(uid or "").strip())
    return "lingxi-%s.json" % (safe or "unknown")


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


@contextmanager
def _account_file_lock(accounts_dir, uid):
    folder = accounts_path(accounts_dir)
    os.makedirs(folder, exist_ok=True)
    safe = re.sub(r"[^A-Za-z0-9_.-]+", "_", str(uid or "unknown"))
    lock_path = os.path.join(folder, ".lingxi-%s.lock" % safe)
    with open(lock_path, "a+", encoding="utf-8") as fh:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)


def _strip_cookie_prefix(text):
    value = str(text or "").strip().strip("\"'").strip()
    if value.lower().startswith("cookie:"):
        value = value[len("cookie:"):].strip()
    return value.strip().strip("\"'")


def _clean_cookie_val(value):
    return re.sub(r"[\r\n]+", "", str(value or "")).strip()


def parse_cookie_input(raw):
    """兼容整段 Cookie header、分号键值串或裸 wps_sid，提取 wps_sid/uid/branch。"""
    text = _strip_cookie_prefix(raw)
    if not text:
        return {}
    if "=" not in text:
        sid = _clean_cookie_val(text)
        return {"wps_sid": sid} if sid else {}
    out = {}
    for seg in text.split(";"):
        key, sep, val = seg.partition("=")
        if not sep:
            continue
        name = key.strip()
        item = _clean_cookie_val(val)
        if not item:
            continue
        if name in ("wps_sid", "uid", "copilot_server_branch"):
            out[name] = item
        elif name == "wps_userid" and not out.get("uid"):
            out["uid"] = item
    return out


def _pick_nested_cookies(cookies_obj):
    """兼容按域名嵌套的多域 Cookie 导出格式（如 账号01_7621.json）。"""
    if not isinstance(cookies_obj, dict):
        return {}
    if isinstance(cookies_obj.get("wps_sid"), str) and cookies_obj.get("wps_sid"):
        out = {}
        for k, v in cookies_obj.items():
            if k in ("wps_sid", "uid", "copilot_server_branch") and v not in (None, ""):
                cleaned = _clean_cookie_val(v)
                if cleaned:
                    out[k] = cleaned
            elif k == "wps_userid" and not out.get("uid") and v not in (None, ""):
                cleaned = _clean_cookie_val(v)
                if cleaned:
                    out["uid"] = cleaned
        return out
    out = {}
    ordered_domains = [".kdocs.cn", ".wps.cn", ".lingxi.kdocs.cn", "www.kdocs.cn"]
    for dom in ordered_domains + [k for k in cookies_obj if k not in ordered_domains]:
        sub = cookies_obj.get(dom)
        if not isinstance(sub, dict):
            continue
        if not out.get("wps_sid") and sub.get("wps_sid"):
            out["wps_sid"] = _clean_cookie_val(sub["wps_sid"])
        if not out.get("uid") and sub.get("uid") not in (None, ""):
            out["uid"] = _clean_cookie_val(sub["uid"])
        elif not out.get("uid") and sub.get("wps_userid") not in (None, ""):
            out["uid"] = _clean_cookie_val(sub["wps_userid"])
        if not out.get("copilot_server_branch") and sub.get("copilot_server_branch"):
            out["copilot_server_branch"] = _clean_cookie_val(sub["copilot_server_branch"])
    return out


def save_auth(accounts_dir, auth):
    uid = str(auth.get("user_id") or "").strip()
    if not uid:
        raise ValueError("user_id is required")
    path = os.path.join(accounts_path(accounts_dir), _auth_filename(uid))
    _atomic_write(path, auth)
    return auth


def delete_auth(accounts_dir, uid):
    path = os.path.join(accounts_path(accounts_dir), _auth_filename(uid))
    try:
        os.unlink(path)
        return True
    except OSError:
        return False


def load_auths(accounts_dir):
    folder = accounts_path(accounts_dir)
    if not os.path.isdir(folder):
        return []
    out = []
    for name in sorted(os.listdir(folder)):
        if not (name.startswith("lingxi-") and name.endswith(".json")):
            continue
        path = os.path.join(folder, name)
        try:
            with open(path, encoding="utf-8") as fh:
                data = json.load(fh)
            if isinstance(data, dict) and data.get("wps_sid"):
                if not data.get("user_id"):
                    data["user_id"] = name[len("lingxi-"):-len(".json")]
                out.append(data)
        except Exception:
            continue
    return out


def _canonical_model_key(model):
    mid = str(model or "").strip()
    if not mid:
        return "default"
    lower = mid.lower()
    if lower in _SEED_BY_LOWER:
        return _SEED_BY_LOWER[lower]["id"].lower()
    return lower


def _canonical_model(acct, model):
    mid = str(model or "").strip()
    if not mid:
        return mid
    lower = mid.lower()
    for item in acct.models or ():
        if str(item.get("id") or "").lower() == lower:
            return str(item["id"])
    if lower in _SEED_BY_LOWER:
        return _SEED_BY_LOWER[lower]["id"]
    return mid


def _parse_iso_ts(raw):
    text = str(raw or "").strip()
    if not text:
        return None
    if text.isdigit():
        try:
            return float(text)
        except ValueError:
            return None
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone(timedelta(hours=8)))
        return dt.timestamp()
    except Exception:
        return None


# ---------------------------------------------------------------------------
# 账号实体
# ---------------------------------------------------------------------------

class LingxiAccount(object):
    def __init__(self, auth, pool):
        self.auth = dict(auth)
        self.pool = pool
        self.uid = str(auth.get("user_id") or "")
        self.name = self.uid
        self.nickname = str(auth.get("user_name") or self.uid)
        self.proxy_slot = str(auth.get("proxySlot") or "").strip()
        self.proxy = ""
        self.disabled = False
        self.disabled_reason = ""
        self.manual_disabled = False
        self.cool_until = 0.0
        self.err_count = 0
        self.last_error = ""
        self.last_cool_until_ts = 0.0
        self.permission_denied_count = 0
        self.permission_denied_at = 0.0
        self._last_cool_is_perm = False
        self.model_cooldowns = {}
        self.active_concurrent = 0
        self.max_concurrent = pool.config.get("max_concurrent", 2)
        self.last_used = 0.0
        self.models = [dict(m) for m in SEED_CATALOG]
        self.models_fetched_at = 0.0
        self._models_refreshing = False
        self.checkin = None
        self.note = ""
        self.tasks_enabled = True
        self.profile_name = ""
        self.info = None
        self.info_fetched_at = 0.0
        self.credits_cache = None
        self._credits_persisted_remain = None
        self._credits_persisted_at = 0.0
        self._preferred_host = ""
        self._lock = threading.RLock()
        self._credit_sample_lock = threading.RLock()
        self._credit_state_lock = threading.Lock()
        self._credit_settled_used = None
        self._credit_settled_snap = None
        self._last_sampled_snap = None
        self._credit_settled_at = 0.0
        self._credit_inflight = 0
        self._last_request_finished_at = 0.0
        self._ext_persist_needed = False
        self._expected_used = None
        self.hub_credits_spent = 0.0
        self.external_usage_delta = 0.0
        self.external_usage_at = 0.0
        self._balance_lock = threading.Lock()

    def chat_base_url(self):
        return self._preferred_host or BASE_HOST

    def cookie_header(self):
        sid = str(self.auth.get("wps_sid") or "").strip()
        parts = []
        if sid:
            parts.append("wps_sid=%s" % sid)
        uid = str(self.auth.get("user_id") or "").strip()
        if uid and uid.isdigit():
            parts.append("uid=%s" % uid)
        branch = str(self.auth.get("copilot_server_branch") or "").strip()
        if branch:
            parts.append("copilot_server_branch=%s" % branch)
        return "; ".join(parts)

    def healthy(self, now=None):
        now = time.time() if now is None else now
        return bool(
            not self.disabled
            and self.auth.get("wps_sid")
            and now >= self.cool_until
        )

    def expired(self):
        # 灵犀 Cookie 无客户端过期时间，仅空值或已被 401 停用才失效
        return not bool(self.auth.get("wps_sid"))

    def expiring_soon(self, skew=0):
        return False

    def model_disabled(self, mid, now=None):
        raw = str(mid or "").strip().lower()
        if not raw:
            return False
        canon = _canonical_model_key(raw)
        now = time.time() if now is None else now
        with self._lock:
            until = float(self.model_cooldowns.get(canon) or 0.0)
            if until <= now:
                self.model_cooldowns.pop(canon, None)
                return False
            return True

    def note_model_error(self, mid, cooldown=MODEL_ERROR_COOLDOWN):
        raw = str(mid or "").strip().lower()
        if not raw:
            return
        canon = _canonical_model_key(raw)
        until = time.time() + max(1.0, float(cooldown or MODEL_ERROR_COOLDOWN))
        with self._lock:
            self.model_cooldowns[canon] = until

    def clear_model_cooldown(self, mid=None):
        with self._lock:
            if mid is None:
                if not self.model_cooldowns:
                    return False
                self.model_cooldowns.clear()
                return True
            canon = _canonical_model_key(mid)
            if canon in self.model_cooldowns:
                self.model_cooldowns.pop(canon, None)
                return True
            return False

    def has_model(self, mid):
        key = str(mid or "").strip().lower()
        if not key:
            return True
        if not self.models:
            return True
        return any(str(m.get("id") or "").lower() == key for m in self.models)

    def known_remain(self):
        with self._balance_lock:
            info = self.info
            if isinstance(info, dict):
                tot = (info.get("credits") or {}).get("total")
                if isinstance(tot, dict) and tot.get("remain") is not None:
                    try:
                        return float(tot["remain"])
                    except (TypeError, ValueError):
                        pass
            cache = self.credits_cache
            if isinstance(cache, dict) and cache.get("remain") is not None:
                try:
                    return float(cache["remain"])
                except (TypeError, ValueError):
                    pass
        return None

    def known_expiring_packages(self, now=None):
        now = time.time() if now is None else float(now)
        with self._balance_lock:
            info = self.info
            if isinstance(info, dict):
                pkgs = (info.get("credits") or {}).get("packages")
                if isinstance(pkgs, list):
                    return list(pkgs)
            cache = self.credits_cache
            if isinstance(cache, dict) and isinstance(cache.get("packages"), list):
                return list(cache["packages"])
        return []

    def package_end_ts(self, now=None):
        now = time.time() if now is None else float(now)
        ends = []
        for p in self.known_expiring_packages(now=now):
            if p.get("no_expiry"):
                continue
            try:
                end = float(p.get("end") or 0)
                rem = float(p.get("remain") or 0)
            except (TypeError, ValueError):
                continue
            if rem > 0 and end >= now:
                ends.append(end)
        return min(ends) if ends else None

    def known_expiring(self, now=None):
        now = time.time() if now is None else float(now)
        horizon = now + EXPIRING_WINDOW_DAYS_DEFAULT * 86400.0
        total = 0.0
        found = False
        for p in self.known_expiring_packages(now=now):
            if p.get("no_expiry"):
                continue
            try:
                end = float(p.get("end") or 0)
                rem = float(p.get("remain") or 0)
            except (TypeError, ValueError):
                continue
            if rem > 0 and end >= now and end <= horizon:
                total += rem
                found = True
        return total if found else None

    def credits_snapshot(self):
        with self._balance_lock:
            info = self.info
            cache = self.credits_cache
            fetched_at = float(self.info_fetched_at or 0.0)
        with self._lock:
            checkin_raw = dict(self.checkin) if isinstance(self.checkin, dict) else None
        now = time.time()
        cred_info = (info.get("credits") or {}) if isinstance(info, dict) else {}
        tot = cred_info.get("total") if isinstance(cred_info.get("total"), dict) else None
        if not isinstance(tot, dict):
            tot = cache if isinstance(cache, dict) else {}
        if not fetched_at and isinstance(cache, dict):
            fetched_at = float(cache.get("fetched_at") or 0.0)
        remain = tot.get("remain")
        amount = tot.get("amount")
        used = tot.get("used")
        if remain is None:
            return None

        raw_pkgs = self.known_expiring_packages(now=now)
        snap_pkgs = []
        earliest_pkg = None
        earliest_end = None
        for p in raw_pkgs:
            if not isinstance(p, dict):
                continue
            no_expiry = bool(p.get("no_expiry"))
            end_raw = p.get("end")
            try:
                end_ts_p = float(end_raw) if (end_raw not in (None, "") and not no_expiry) else None
            except (TypeError, ValueError):
                end_ts_p = None
            rem_p = float(p.get("remain") or 0.0)
            amt_p = float(p.get("amount") if p.get("amount") is not None else (p.get("size") or rem_p))
            used_p = float(p.get("used") or 0.0)
            cycle_end = str(p.get("cycle_end_time") or "")
            if not cycle_end and end_ts_p is not None:
                cycle_end = wb_time.iso_seconds(end_ts_p)
            elif not cycle_end and p.get("expire_time"):
                cycle_end = str(p.get("expire_time"))
            days_p = round((end_ts_p - now) / 86400.0, 1) if end_ts_p is not None else None
            is_expired_p = bool(end_ts_p is not None and end_ts_p < now)
            pkg_view = {
                "name": str(p.get("name") or "赠送智点"),
                "grant_reason": str(p.get("grant_reason") or ""),
                "package_code": str(p.get("package_code") or ""),
                "remain": round(rem_p, 2),
                "amount": round(amt_p, 2),
                "size": round(amt_p, 2),
                "used": round(used_p, 2),
                "end": end_ts_p,
                "expire_time": str(p.get("expire_time") or ""),
                "cycle_start_time": str(p.get("cycle_start_time") or ""),
                "cycle_end_time": cycle_end,
                "days_left": days_p,
                "no_expiry": no_expiry,
                "is_expired": is_expired_p,
                "in_usage": bool(p.get("in_usage", rem_p > 0 and not is_expired_p)),
                "status": int(p.get("status") if p.get("status") is not None else (0 if (rem_p > 0 and not is_expired_p) else 3)),
            }
            snap_pkgs.append(pkg_view)
            if not no_expiry and end_ts_p is not None and rem_p > 0 and end_ts_p >= now:
                if earliest_end is None or end_ts_p < earliest_end:
                    earliest_end = end_ts_p
                    earliest_pkg = {
                        "name": pkg_view["name"],
                        "remain": pkg_view["remain"],
                        "cycle_end_time": cycle_end,
                        "days_left": days_p,
                    }

        end_ts = self.package_end_ts(now=now)
        days_left = (
            max(0, int((end_ts - now) // 86400))
            if end_ts is not None else None
        )
        expiring_rem = self.known_expiring(now=now)
        pkg_text = ""
        if expiring_rem is not None and end_ts is not None:
            pkg_text = "近期批次 %s 智点" % round(expiring_rem, 1)
        elif amount:
            pkg_text = "智点批次"
        size_val = amount if amount is not None else round(float(remain or 0) + float(used or 0), 2)
        used_pct = ("%.1f%%" % (float(used or 0) / float(size_val) * 100.0)) if size_val else "0.0%"
        checkin_meta = None
        if checkin_raw is not None:
            checkin_meta = {
                "today_checked_in": str(checkin_raw.get("day") or "") == _today_date_str(now) and bool(checkin_raw.get("ok")),
                "today_credit": checkin_raw.get("credit") or 0,
                "ts": checkin_raw.get("ts") or "",
                "message": checkin_raw.get("message") or "",
            }
        return {
            "remain": remain,
            "amount": amount,
            "size": size_val,
            "used": used,
            "used_percent": used_pct,
            "days_left": days_left,
            "expires_at": wb_time.iso_seconds(end_ts) if end_ts is not None else "",
            "earliest_expiring": earliest_pkg,
            "package": pkg_text,
            "packages": snap_pkgs,
            "updated_iso": wb_time.iso_seconds(fetched_at) if fetched_at else "",
            "checkin": checkin_meta,
        }

    def checked_in_today(self, now=None):
        if not isinstance(self.checkin, dict) or not self.checkin.get("ok"):
            return False
        day = str(self.checkin.get("day") or "")
        return day == _today_date_str(now)

    def view(self, now=None):
        now = time.time() if now is None else now
        with self._lock:
            cool_until = float(self.cool_until or 0.0)
            cooling = cool_until > now
            disabled = bool(self.disabled)
            manual_disabled = bool(self.manual_disabled)
            reason = self.disabled_reason or self.last_error
            err_count = int(self.err_count or 0)
            last_error = self.last_error
            last_cool_until_ts = float(self.last_cool_until_ts or 0.0)
            perm_denied_count = int(self.permission_denied_count or 0)
            perm_denied_at = float(self.permission_denied_at or 0.0)
            last_cool_is_perm = bool(self._last_cool_is_perm)
            model_snap = dict(self.model_cooldowns)
            active_conc = int(self.active_concurrent or 0)
            max_conc = int(self.max_concurrent or 2)
            note = self.note
            tasks_enabled = bool(self.tasks_enabled)
            profile_name = self.profile_name
            checkin = dict(self.checkin) if isinstance(self.checkin, dict) else None
            proxy_slot = self.proxy_slot
            last_used = self.last_used
            updated_at = int(self.auth.get("updated_at") or 0)
        with self._credit_state_lock:
            ext_delta = round(float(self.external_usage_delta or 0.0), 2)
            ext_at = float(self.external_usage_at or 0.0)
            hub_spent = round(float(self.hub_credits_spent or 0.0), 2)

        expired = self.expired()
        cooldown_for = int(max(1, cool_until - now)) if cooling else 0
        model_cooldowns = {}
        model_cooldown_list = []
        for k, until in list(model_snap.items()):
            if until > now:
                rem_s = int(max(1, until - now))
                model_cooldowns[k] = rem_s
                model_cooldown_list.append({
                    "model": k, "remaining": rem_s, "until": round(until, 1),
                })

        reserve = float(getattr(self.pool, "_reserve_credits", 0.0) or 0.0)
        rem = self.known_remain()
        reserve_blocked = bool(reserve > 0.0 and rem is not None and rem <= reserve)

        return {
            "uid": self.uid,
            "user_name": self.nickname,
            "nickname": self.nickname,
            "loginmode": self.auth.get("loginmode") or "",
            "is_plus": bool(self.auth.get("is_plus")),
            "disabled": disabled,
            "manual_disabled": manual_disabled,
            "cooling": cooling,
            "cooldown_for": cooldown_for,
            "cool_until_ts": round(cool_until, 1) if cooling else 0.0,
            "last_cool_until_ts": round(last_cool_until_ts, 1) if last_cool_until_ts else 0.0,
            "permission_denied": bool(perm_denied_count > 0),
            "permission_denied_cooling": bool(cooling and perm_denied_count > 0 and last_cool_is_perm),
            "permission_denied_count": perm_denied_count,
            "permission_denied_at": wb_time.iso_seconds(perm_denied_at) if perm_denied_at else None,
            "err_count": err_count,
            "err_threshold": ERR_THRESHOLD,
            "last_error": last_error,
            "reason": reason,
            "expired": expired,
            "token_expired": bool(disabled and not manual_disabled),
            "token_remaining": "需重贴 Cookie" if (disabled and not manual_disabled) else "Cookie 长期",
            "expires_at": wb_time.iso_seconds(updated_at) if updated_at else "",
            "active_concurrent": active_conc,
            "max_concurrent": max_conc,
            "models": len(self.models),
            "credits": self.credits_snapshot(),
            "reserve_blocked": reserve_blocked,
            "checkin": checkin,
            "note": note,
            "tasks_enabled": tasks_enabled,
            "profile_name": profile_name,
            "external_usage_delta": ext_delta,
            "external_usage_at": wb_time.iso_seconds(ext_at) if ext_at else None,
            "hub_credits_spent": hub_spent,
            "proxy_slot": proxy_slot,
            "last_used": wb_time.iso_seconds(last_used) if last_used else None,
            "healthy": self.healthy(now) and not reserve_blocked,
            "model_cooldowns": model_cooldowns,
            "model_cooldown_list": model_cooldown_list,
        }


# ---------------------------------------------------------------------------
# 灵犀账号池与共享核心基座调度
# ---------------------------------------------------------------------------

class LingxiPool(object):
    def __init__(self, accounts_dir, config):
        self.accounts_dir = accounts_dir
        self.folder = accounts_path(accounts_dir)
        self.state_file = os.path.join(self.folder, "state.json")
        self.config = dict(config)
        self.accounts = []
        self._lock = threading.RLock()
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
        self._core_cursor = 0
        self._core_budget = threading.local()
        self._core_promotions = 0
        self._core_evictions = 0
        self._core_drops = deque(maxlen=20)
        self._core_dirty = False
        self._credits_dirty = False
        self._state_write_lock = threading.Lock()
        # 跨号连续 429 防雪崩刹车：model_key -> {"hits": deque([(ts, uid)]), "until": ts}
        self._rate_brake = {}
        self._rate_brake_lock = threading.Lock()
        self.load()
        self.apply_core_pool(config=self.config)

    # ---- 持久化 ----
    def load(self):
        auths = load_auths(self.accounts_dir)
        state = self._load_state()
        accounts = []
        for auth in auths:
            acct = LingxiAccount(auth, self)
            entry = state.get(acct.uid) or {}
            acct.err_count = int(entry.get("err_count") or 0)
            acct.cool_until = float(entry.get("cool_until") or 0)
            acct.last_cool_until_ts = float(entry.get("last_cool_until_ts") or 0)
            acct.permission_denied_count = max(0, int(entry.get("permission_denied_count") or 0))
            acct.permission_denied_at = float(entry.get("permission_denied_at") or 0.0)
            acct._last_cool_is_perm = bool(entry.get("last_cool_is_perm", acct.permission_denied_count > 0))
            acct.disabled = bool(entry.get("disabled"))
            acct.disabled_reason = str(entry.get("reason") or "")
            acct.last_error = str(entry.get("last_error") or "")
            acct.manual_disabled = entry.get("manual_disabled") is True
            acct.note = str(entry.get("note") or "")[:200]
            acct.tasks_enabled = bool(entry.get("tasks_enabled", True))
            acct.profile_name = str(entry.get("profile_name") or "")[:120]
            if entry.get("expected_used") is not None:
                try:
                    acct._expected_used = float(entry["expected_used"])
                except (TypeError, ValueError):
                    acct._expected_used = None
            try:
                acct.external_usage_delta = max(0.0, float(entry.get("external_usage_delta") or 0.0))
            except (TypeError, ValueError):
                acct.external_usage_delta = 0.0
            try:
                acct.external_usage_at = float(entry.get("external_usage_at") or 0.0)
            except (TypeError, ValueError):
                acct.external_usage_at = 0.0
            try:
                acct.hub_credits_spent = max(0.0, float(entry.get("hub_credits_spent") or 0.0))
            except (TypeError, ValueError):
                acct.hub_credits_spent = 0.0
            try:
                acct._last_request_finished_at = max(0.0, float(entry.get("last_request_finished_at") or 0.0))
            except (TypeError, ValueError):
                acct._last_request_finished_at = 0.0
            loaded_snap = _normalize_credit_snapshot(entry.get("credit_snap"))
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
                if loaded_snap is None and acct._expected_used is not None:
                    loaded_snap = _build_credit_snapshot(acct.credits_cache)
            if loaded_snap is not None:
                acct._credit_settled_snap = loaded_snap
                if acct._expected_used is None:
                    acct._expected_used = float(loaded_snap.get("used") or 0.0)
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
                        "last_cool_until_ts": acct.last_cool_until_ts,
                        "permission_denied_count": int(acct.permission_denied_count or 0),
                        "permission_denied_at": float(acct.permission_denied_at or 0.0),
                        "last_cool_is_perm": bool(acct._last_cool_is_perm),
                        "disabled": acct.disabled,
                        "manual_disabled": bool(acct.manual_disabled),
                        "reason": acct.disabled_reason,
                        "last_error": acct.last_error,
                        "checkin": acct.checkin,
                        "note": acct.note,
                        "tasks_enabled": bool(acct.tasks_enabled),
                        "profile_name": acct.profile_name,
                    }
                with acct._credit_state_lock:
                    row["expected_used"] = acct._expected_used
                    row["external_usage_delta"] = round(float(acct.external_usage_delta or 0.0), 2)
                    row["external_usage_at"] = float(acct.external_usage_at or 0.0)
                    row["hub_credits_spent"] = round(float(acct.hub_credits_spent or 0.0), 2)
                    row["last_request_finished_at"] = float(acct._last_request_finished_at or 0.0)
                    if isinstance(acct._credit_settled_snap, dict):
                        row["credit_snap"] = acct._credit_settled_snap
                with acct._balance_lock:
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

    # ---- 查询与管理 ----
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
            core_size = int(self._core_size or 0)
            max_sessions = int(self._core_max_sessions or 0)
            core_uids = {u for uids in self._core_slots.values() for u in uids}
            draining_uids = {u for dset in self._core_draining.values() for u in dset}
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
            row["exclusive"] = False
            rows.append(row)
        return rows

    def apply_proxy_slots(self, slots=None):
        if slots is None:
            slots = wb_settings.proxy_slots(self.accounts_dir)
        by_id = {entry["id"]: entry for entry in slots if entry.get("enabled")}
        with self._lock:
            for acct in self.accounts:
                slot = by_id.get(acct.proxy_slot)
                acct.proxy = slot["url"] if slot else ""

    def stats(self):
        now = time.time()
        with self._lock:
            accounts = list(self.accounts)
        total = len(accounts)
        disabled = sum(1 for a in accounts if a.disabled)
        cooling = sum(1 for a in accounts if not a.disabled and a.cool_until > now)
        expired = sum(1 for a in accounts if not a.disabled and a.expired())
        healthy = sum(1 for a in accounts if a.healthy(now))
        return {
            "total": total,
            "healthy": healthy,
            "cooling": cooling,
            "disabled": disabled,
            "expired": expired,
        }

    def add(self, auth, note=None, tasks_enabled=None, profile_name=None):
        acct = LingxiAccount(auth, self)
        with self._lock:
            existing = self.get(acct.uid)
            if existing is not None:
                sid_changed = str(existing.auth.get("wps_sid") or "") != str(auth.get("wps_sid") or "")
                with existing._lock:
                    existing.auth = dict(auth)
                    existing.nickname = acct.nickname
                    existing.proxy_slot = acct.proxy_slot
                    existing.disabled = False
                    existing.disabled_reason = ""
                    existing.manual_disabled = False
                    existing.cool_until = 0.0
                    existing.err_count = 0
                    existing.last_error = ""
                    if sid_changed:
                        existing.permission_denied_count = 0
                        existing.permission_denied_at = 0.0
                        existing._last_cool_is_perm = False
                    if note is not None:
                        existing.note = str(note or "").strip()[:200]
                    if tasks_enabled is not None:
                        existing.tasks_enabled = bool(tasks_enabled)
                    if profile_name is not None:
                        existing.profile_name = str(profile_name or "").strip()[:120]
                if sid_changed:
                    with existing._credit_state_lock:
                        existing._expected_used = None
                        existing._credit_settled_used = None
                        existing._credit_settled_snap = None
                        existing._last_sampled_snap = None
                        existing._credit_settled_at = 0.0
                        existing._last_request_finished_at = 0.0
                        existing.external_usage_delta = 0.0
                        existing.external_usage_at = 0.0
                existing.clear_model_cooldown()
                target = existing
            else:
                if note is not None:
                    acct.note = str(note or "").strip()[:200]
                if tasks_enabled is not None:
                    acct.tasks_enabled = bool(tasks_enabled)
                if profile_name is not None:
                    acct.profile_name = str(profile_name or "").strip()[:120]
                self.accounts.append(acct)
                target = acct
        self.apply_proxy_slots()
        self.save_state()
        return target

    def remove(self, uid, save=True):
        acct = self.get(uid)
        if acct is None:
            return False
        with self._lock:
            self.accounts = [a for a in self.accounts if a.uid != uid]
            self._prune_core_uid_locked(uid, "removed")
        delete_auth(self.accounts_dir, uid)
        if save:
            self.save_state()
        return True

    def enable(self, uid, save=True):
        acct = self.get(uid)
        if acct is None:
            return False
        with acct._lock:
            acct.disabled = False
            acct.disabled_reason = ""
            acct.manual_disabled = False
            acct.last_error = ""
            acct.err_count = 0
            acct.cool_until = 0.0
        acct.clear_model_cooldown()
        if save:
            self.save_state()
        return True

    def disable(self, uid, reason="manual disable", save=True):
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
            acct.last_error = ""
            acct.permission_denied_count = 0
            acct.permission_denied_at = 0.0
            acct._last_cool_is_perm = False
        with acct._credit_state_lock:
            acct.external_usage_delta = 0.0
            acct.external_usage_at = 0.0
        acct.clear_model_cooldown()
        if save:
            self.save_state()
        return True

    def set_note(self, uid, note):
        acct = self.get(uid)
        if acct is None:
            return False
        with acct._lock:
            acct.note = str(note or "").strip()[:200]
        self.save_state()
        return True

    def set_tasks_enabled(self, uid, enabled):
        acct = self.get(uid)
        if acct is None:
            return False
        with acct._lock:
            acct.tasks_enabled = bool(enabled)
        self.save_state()
        return True

    # ---- 核心号池与 Redis 状态 ----
    def apply_core_pool(self, size=None, max_sessions=None,
                        ttl_minutes=None, reserve_credits=None, config=None):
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
            self._core_size = size
            self._core_max_sessions = max_sessions
            self._core_ttl_seconds = ttl_seconds
            self._reserve_credits = reserve
            if getattr(self.affinity, "ttl", None) != expected_ttl:
                self.affinity.set_ttl(expected_ttl)
            if size <= 0:
                self._core_slots.clear()
                self._core_draining.clear()
            else:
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

    def _reserve_blocked(self, acct):
        reserve = self._reserve_credits
        if reserve <= 0.0:
            return False
        rem = acct.known_remain()
        return rem is not None and rem <= reserve

    def _core_account_spec(self, acct, now=None):
        now = time.time() if now is None else float(now)
        rem = acct.known_remain()
        expiring = acct.known_expiring(now=now)
        end_ts = acct.package_end_ts(now=now)
        soon_threshold = now + EXPIRING_WINDOW_DAYS_DEFAULT * 86400.0
        has_expiring = expiring is not None and expiring > 0
        not_expired = (end_ts is None or end_ts >= now)
        ending_soon = end_ts is not None and now <= end_ts <= soon_threshold
        in_expiring = bool(not_expired and (has_expiring or ending_soon))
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
        now = time.time()
        rem = acct.known_remain()
        expiring = acct.known_expiring(now=now)
        end_ts = acct.package_end_ts(now=now)
        soon_threshold = now + EXPIRING_WINDOW_DAYS_DEFAULT * 86400.0
        has_expiring = expiring is not None and expiring > 0
        not_expired = (end_ts is None or end_ts >= now)
        ending_soon = end_ts is not None and now <= end_ts <= soon_threshold
        exp_days = (max(0.0, (end_ts - now) / 86400.0)
                    if (end_ts is not None and end_ts >= now) else None)
        spec = wb_accounts.build_core_priority_spec(
            acct.uid,
            remain=rem,
            reserve=0.0,
            in_expiring=bool(not_expired and (has_expiring or ending_soon)),
            expiring_days=exp_days,
            expiring_remain=expiring,
        )
        sk = spec["sort_key"]
        return (sk[0], sk[1], sk[2], sk[3], acct.active_concurrent, acct.last_used or 0.0, acct.uid)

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

    def _has_busy_candidate(self, accounts, model, exclude, allowed_accounts, now):
        return any(
            a.uid not in exclude
            and (allowed_accounts is None or a.uid in allowed_accounts)
            and a.healthy(now)
            and not a.model_disabled(model, now=now)
            and not self._reserve_blocked(a)
            and a.active_concurrent >= a.max_concurrent
            for a in accounts
        )

    def _pick_core_locked(self, accounts, model="", session_key=None, exclude=None,
                          allowed_accounts=None, inflight_keys=None, now=None,
                          acquire_slot=False):
        now = time.time() if now is None else now
        exclude = set(exclude or ())
        try_acquire = (self.acquire if acquire_slot
                       else lambda a: a.active_concurrent < a.max_concurrent)
        release_unused = (self.release if acquire_slot else (lambda _a: None))

        global_base = [
            a for a in accounts
            if a.healthy(now) and not self._reserve_blocked(a)
        ]
        if not global_base:
            return None, False

        slot_key = ("lingxi", "", "")
        core_uids, draining_set = self._sync_core_slots_locked(
            slot_key, global_base, now)

        filtered = [a for a in global_base
                    if a.uid not in exclude
                    and not a.model_disabled(model, now=now)
                    and (allowed_accounts is None or a.uid in allowed_accounts)]
        eligible = [a for a in filtered if a.has_model(model)] or filtered
        if not eligible:
            return None, False
        eligible_by_uid = {a.uid: a for a in eligible}
        max_sessions = int(self._core_max_sessions or 0)

        # 0. 老会话续约检查（无副作用 peek 防止 msgstat-* 延长即将迁离的 draining TTL）
        if session_key:
            existing_uid = self.affinity.peek(session_key)
            if existing_uid and existing_uid in eligible_by_uid:
                if existing_uid not in draining_set or not wb_accounts.is_ephemeral_affinity_key(session_key):
                    self.affinity.get(session_key)
                    acct = eligible_by_uid[existing_uid]
                    if not try_acquire(acct):
                        return None, True
                    return acct, False

        scoped_core = [u for u in core_uids if u in eligible_by_uid]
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
                    accounts, model, exclude, allowed_accounts, now)
            acct, evicted = self._plan_and_commit_core(
                runnable, session_key, max_sessions, inflight_keys, now,
                allow_evict=True, try_acquire=try_acquire,
                release_on_mismatch=release_unused)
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
                    key=lambda a: (counts.get(a.uid, 0), a.active_concurrent, self._credit_sort_key(a)),
                )
                for chosen in ordered:
                    if try_acquire(chosen):
                        self.affinity.bind(session_key, chosen.uid)
                        return chosen, False
            return None, self._has_busy_candidate(
                accounts, model, exclude, allowed_accounts, now)

        core_set = set(core_uids)
        runnable_core_accts = [
            eligible_by_uid[u] for u in scoped_core
            if eligible_by_uid[u].active_concurrent < eligible_by_uid[u].max_concurrent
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
                        self._core_cursor = (self._core_cursor + 1) % max(1, len(runnable_active))
                    return cand, False
            return None, self._has_busy_candidate(
                accounts, model, exclude, allowed_accounts, now)

        # Level 1: active_core 均摊占槽
        if rotated_active:
            acct, _ = self._plan_and_commit_core(
                rotated_active, session_key, max_sessions, inflight_keys,
                now, allow_evict=False, try_acquire=try_acquire,
                release_on_mismatch=release_unused)
            if acct is not None:
                self._core_cursor = (self._core_cursor + 1) % max(1, len(runnable_active))
                return acct, False

        # Level 2: 复用 draining_core 保护单 IP 与缓存
        if rotated_draining:
            acct, _ = self._plan_and_commit_core(
                rotated_draining, session_key, max_sessions, inflight_keys,
                now, allow_evict=False, try_acquire=try_acquire,
                release_on_mismatch=release_unused)
            if acct is not None:
                return acct, False

        # 若核心号尚有会话余量但瞬时并发满，排队等待而非盲目扩容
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

        # Level 3: 受控扩容备用号（受 promotion_budget 约束）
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
                now, allow_evict=True, try_acquire=try_acquire,
                release_on_mismatch=release_unused)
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
                key=lambda a: (counts.get(a.uid, 0), a.active_concurrent, self._credit_sort_key(a)),
            )
            for chosen in ordered:
                if try_acquire(chosen):
                    self.affinity.bind(session_key, chosen.uid)
                    return chosen, False
        return None, self._has_busy_candidate(
            accounts, model, exclude, allowed_accounts, now)

    def _pick_legacy_locked(self, accounts, model="", session_key=None, exclude=None,
                            allowed_accounts=None, now=None, acquire_slot=False):
        now = time.time() if now is None else now
        exclude = set(exclude or ())
        try_acquire = (self.acquire if acquire_slot
                       else lambda a: a.active_concurrent < a.max_concurrent)
        if session_key:
            uid = self.affinity.get(session_key)
            if uid and uid not in exclude and (allowed_accounts is None or uid in allowed_accounts):
                acct = self.get(uid)
                if (acct is not None and acct.healthy(now)
                        and not acct.model_disabled(model, now=now)
                        and not self._reserve_blocked(acct)):
                    if try_acquire(acct):
                        return acct, False
                    return None, True
        pool = [
            a for a in accounts
            if a.uid not in exclude
            and (allowed_accounts is None or a.uid in allowed_accounts)
            and a.healthy(now)
            and not a.model_disabled(model, now=now)
            and not self._reserve_blocked(a)
            and a.active_concurrent < a.max_concurrent
        ]
        capable = [a for a in pool if a.has_model(model)]
        candidates = sorted(capable or pool, key=self._credit_sort_key)
        for acct in candidates:
            if try_acquire(acct):
                return acct, False
        return None, self._has_busy_candidate(accounts, model, exclude, allowed_accounts, now)

    def _pick_internal(self, model="", session_key=None, exclude=None,
                       allowed_accounts=None, inflight_keys=None, acquire_slot=False):
        now = time.time()
        with self._lock:
            accounts = list(self.accounts)
            if int(self._core_size or 0) > 0:
                return self._pick_core_locked(
                    accounts, model=model, session_key=session_key,
                    exclude=exclude, allowed_accounts=allowed_accounts,
                    inflight_keys=inflight_keys, now=now, acquire_slot=acquire_slot)
            return self._pick_legacy_locked(
                accounts, model=model, session_key=session_key,
                exclude=exclude, allowed_accounts=allowed_accounts,
                now=now, acquire_slot=acquire_slot)

    def pick(self, model="", session_key=None, exclude=None,
             allowed_accounts=None, inflight_keys=None):
        acct, _has_busy = self._pick_internal(
            model=model, session_key=session_key, exclude=exclude,
            allowed_accounts=allowed_accounts, inflight_keys=inflight_keys,
            acquire_slot=False)
        return acct

    def pick_and_acquire(self, model="", session_key=None, exclude=None,
                         allowed_accounts=None, inflight_keys=None):
        return self._pick_internal(
            model=model, session_key=session_key, exclude=exclude,
            allowed_accounts=allowed_accounts, inflight_keys=inflight_keys,
            acquire_slot=True)

    def bind_session(self, session_key, uid):
        if session_key and uid:
            self.affinity.bind(session_key, uid)

    def demote_session(self, session_key, uid=None):
        if not session_key:
            return False
        return self.affinity.demote(session_key, uid=uid)

    # ---- 跨号 429 刹车 ----
    def _record_rate_limit_hit(self, model, uid, now=None):
        """同一模型在短窗口内连续跨不同账号触发 429 时拉闸，避免扫凉全池。"""
        now = time.time() if now is None else float(now)
        mkey = _canonical_model_key(model)
        with self._rate_brake_lock:
            slot = self._rate_brake.setdefault(mkey, {"hits": deque(), "until": 0.0})
            hits = slot["hits"]
            hits.append((now, uid))
            cutoff = now - RATE_BRAKE_WINDOW_SECONDS
            while hits and hits[0][0] < cutoff:
                hits.popleft()
            distinct = {u for _t, u in hits if u}
            if len(distinct) >= RATE_BRAKE_DISTINCT_THRESHOLD:
                slot["until"] = max(slot["until"], now + RATE_BRAKE_COOLDOWN_SECONDS)
                return True
        return False

    def rate_brake_active(self, model, now=None):
        now = time.time() if now is None else float(now)
        mkey = _canonical_model_key(model)
        with self._rate_brake_lock:
            slot = self._rate_brake.get(mkey)
            if not slot:
                return False
            return now < float(slot.get("until") or 0.0)

    def core_pool_status(self):
        with self._lock:
            size = int(self._core_size or 0)
            max_sessions = int(self._core_max_sessions or 0)
            ttl_min = max(1, int((self._core_ttl_seconds or 1800) // 60))
            reserve = float(self._reserve_credits or 0.0)
            slots_copy = {k: list(v) for k, v in self._core_slots.items() if v}
            draining_copy = {k: set(v) for k, v in self._core_draining.items() if v}
            by_uid = {a.uid: a for a in self.accounts if a.uid}
            promotions = int(self._core_promotions or 0)
            evictions = int(self._core_evictions or 0)
            events = list(self._core_drops)
        all_uids = list(dict.fromkeys(u for uids in slots_copy.values() for u in uids))
        counts = self.affinity.primary_counts(all_uids) if all_uids else {}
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
            "models": models,
            "recent_events": events,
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
        restored_bindings = self.affinity.import_state(
            snapshot.get("bindings"), valid_uids=valid_uids)
        restored_slots = 0
        raw_slots = snapshot.get("core_slots") or []
        with self._lock:
            size = int(self._core_size or 0)
            if size > 0 and isinstance(raw_slots, list):
                merged = wb_accounts.merge_legacy_core_slots(
                    raw_slots,
                    base_key_fn=lambda _kp: ("lingxi", "", ""),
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
        return {
            "restored_slots": restored_slots,
            "restored_bindings": restored_bindings,
        }

    # ---- 并发槽位与错误统计 ----
    def acquire(self, acct):
        with acct._lock:
            if acct.active_concurrent >= acct.max_concurrent:
                return False
            acct.active_concurrent += 1
            acct.last_used = time.time()
            return True

    def release(self, acct):
        if acct is None:
            return
        with acct._lock:
            if acct.active_concurrent > 0:
                acct.active_concurrent -= 1
        with self._release_cond:
            self._release_cond.notify_all()

    def wait_for_slot(self, timeout):
        if timeout <= 0:
            return
        with self._release_cond:
            self._release_cond.wait(timeout=timeout)

    def busy_accounts(self, exclude=None, allowed_accounts=None, model=""):
        exclude = set(exclude or ())
        now = time.time()
        with self._lock:
            return [
                a for a in self.accounts
                if a.uid not in exclude
                and (allowed_accounts is None or a.uid in allowed_accounts)
                and a.healthy(now)
                and not a.model_disabled(model, now=now)
                and not self._reserve_blocked(a)
                and a.active_concurrent >= a.max_concurrent
            ]

    def note_success(self, acct, model=""):
        changed = False
        with acct._lock:
            if acct.err_count:
                acct.err_count = 0
                changed = True
            if acct.last_error:
                acct.last_error = ""
                changed = True
            if acct.permission_denied_count or acct.permission_denied_at or acct._last_cool_is_perm:
                acct.permission_denied_count = 0
                acct.permission_denied_at = 0.0
                acct._last_cool_is_perm = False
                changed = True
            if acct.disabled and not acct.manual_disabled:
                acct.disabled = False
                acct.disabled_reason = ""
                changed = True
        if model:
            acct.clear_model_cooldown(model)
        if changed:
            self.save_state()

    def note_model_error(self, acct, model, message="", cooldown=MODEL_ERROR_COOLDOWN):
        acct.note_model_error(model, cooldown=cooldown)
        if message:
            with acct._lock:
                acct.last_error = str(message)[:200]

    def exhaustion_summary(self, model="", exclude=None, allowed_accounts=None):
        exclude = set(exclude or ())
        now = time.time()
        counts = {
            "total": 0, "disabled": 0, "cooling": 0,
            "model_blocked": 0, "reserve_blocked": 0, "busy": 0,
            "excluded": 0, "healthy": 0,
        }
        with self._lock:
            snap = list(self.accounts)
        for acct in snap:
            if allowed_accounts is not None and acct.uid not in allowed_accounts:
                continue
            counts["total"] += 1
            if acct.disabled:
                counts["disabled"] += 1
            elif now < acct.cool_until:
                counts["cooling"] += 1
            elif model and acct.model_disabled(model, now=now):
                counts["model_blocked"] += 1
            elif self._reserve_blocked(acct):
                counts["reserve_blocked"] += 1
            elif acct.uid in exclude:
                counts["excluded"] += 1
            elif acct.active_concurrent >= acct.max_concurrent:
                counts["busy"] += 1
            else:
                counts["healthy"] += 1
        return counts

    def note_error(self, acct, message, soft=False, terminal=False, cooldown=None):
        msg = str(message or "")[:200]
        now = time.time()
        with acct._lock:
            acct.last_error = msg
            if terminal:
                acct.disabled = True
                acct.disabled_reason = msg
            elif soft:
                delay = SOFT_COOLDOWN if cooldown is None else max(0.0, float(cooldown))
                acct.cool_until = now + delay
                acct.last_cool_until_ts = acct.cool_until
                acct._last_cool_is_perm = False
            else:
                acct.err_count += 1
                if acct.err_count >= ERR_THRESHOLD:
                    acct.cool_until = now + ERR_COOLDOWN
                    acct.last_cool_until_ts = acct.cool_until
                    acct._last_cool_is_perm = False
                    acct.err_count = 0
        if terminal:
            with self._lock:
                self._prune_core_uid_locked(acct.uid, "terminal_error")
        self.save_state()

    def note_permission_denied(self, acct, message, apply_cooldown=True):
        """记录 403 PermissionDenied / 无权限：独立阶梯退避（30m→1h→3h→6h）并移出核心池。"""
        msg = str(message or "无权限")[:200]
        now = time.time()
        with acct._lock:
            acct.permission_denied_count = int(acct.permission_denied_count or 0) + 1
            acct.permission_denied_at = now
            acct.last_error = msg
            acct.err_count = 0
            if apply_cooldown:
                idx = min(acct.permission_denied_count - 1, len(PERMISSION_DENIED_COOLDOWNS) - 1)
                delay = PERMISSION_DENIED_COOLDOWNS[idx]
                acct.cool_until = now + delay
                acct.last_cool_until_ts = acct.cool_until
                acct._last_cool_is_perm = True
        with self._lock:
            self._prune_core_uid_locked(acct.uid, "permission_denied")
        self.save_state()


_POOLS = {}
_POOLS_LOCK = threading.Lock()


def _sync_live_pool_config(accounts_dir, cfg):
    key = os.path.abspath(str(accounts_dir or "."))
    with _POOLS_LOCK:
        pool = _POOLS.get(key)
    if pool is None:
        return
    with pool._lock:
        pool.config = dict(cfg)
        for acct in list(pool.accounts):
            acct.max_concurrent = cfg.get("max_concurrent", 2)
    pool.apply_core_pool(config=cfg)


def pool_for(accounts_dir, trigger_auto=False):
    key = os.path.abspath(str(accounts_dir or "."))
    cfg = load_config(accounts_dir)
    with _POOLS_LOCK:
        pool = _POOLS.get(key)
        if pool is None:
            pool = LingxiPool(accounts_dir, cfg)
            _POOLS[key] = pool
    if trigger_auto:
        _maybe_kick_auto_refresh(pool)
    return pool


def invalidate_pool(accounts_dir=None):
    with _POOLS_LOCK:
        if accounts_dir is None:
            _POOLS.clear()
        else:
            _POOLS.pop(os.path.abspath(str(accounts_dir or ".")), None)


def _maybe_kick_auto_refresh(pool):
    if not configured_config(pool.config):
        return
    stale = [
        a for a in list(pool.accounts)
        if not a.disabled and (not a.info or (time.time() - a.info_fetched_at >= 300.0))
    ]
    if stale:
        _trigger_overview_refresh(pool, stale)


# ---------------------------------------------------------------------------
# 出站 HTTP 传输（支持 TLS 桥与代理槽位）
# ---------------------------------------------------------------------------

def _opener(proxy=""):
    if not proxy:
        return urllib.request.build_opener()
    return urllib.request.build_opener(
        urllib.request.ProxyHandler({"http": proxy, "https": proxy}))


_DEFAULT_OPENER_FN = _opener


def _request_identity(headers):
    if not headers:
        return ""
    pairs = headers.items() if hasattr(headers, "items") else headers
    for key, value in pairs:
        if str(key or "").strip().lower() == "cookie" and value:
            return "lingxi-ck:" + hashlib.sha256(str(value).encode("utf-8")).hexdigest()[:16]
    return ""


def _open_url(req, timeout=30.0, proxy="", identity=None):
    """优先经 wb_upstream_pool 复用 HTTP(S) 长连接；对齐 wb_codearts 的 TLS 桥 fail-closed。"""
    proxy = str(proxy or "").strip()
    if _opener is _DEFAULT_OPENER_FN:
        target_is_https = str(req.full_url).lower().startswith("https://")
        bridge_required = target_is_https and wb_upstream_pool.tls_bridge_required()
        if bridge_required and not wb_upstream_pool.enabled():
            raise LingxiUnavailable(
                "连不上上游服务：TLS bridge requires WB_UPSTREAM_KEEPALIVE to be enabled")
        if wb_upstream_pool.enabled():
            ident = (identity if identity is not None
                     else _request_identity(getattr(req, "headers", None)))
            try:
                return wb_upstream_pool.urlopen(
                    req, timeout=timeout, proxy=proxy, identity=ident)
            except wb_upstream_pool.PoolBypass:
                if bridge_required:
                    raise LingxiUnavailable(
                        "连不上上游服务：TLS bridge cannot handle this proxy or redirect")
    return _opener(proxy).open(req, timeout=timeout)


def _error_text(raw):
    text = raw.decode("utf-8", "replace").strip() if isinstance(raw, bytes) else str(raw or "")
    try:
        obj = json.loads(text)
    except Exception:
        obj = None
    if isinstance(obj, dict):
        for k in ("hint", "msg", "message", "detail", "error_message", "error_msg"):
            v = obj.get(k)
            if isinstance(v, str) and v.strip():
                return v.strip()[:300]
        if isinstance(obj.get("data"), dict):
            inner = _error_text(json.dumps(obj["data"], ensure_ascii=False).encode("utf-8"))
            if inner:
                return inner
        if isinstance(obj.get("error"), dict):
            inner = _error_text(json.dumps(obj["error"], ensure_ascii=False).encode("utf-8"))
            if inner:
                return inner
    return text[:300]


def _lingxi_headers(acct, accept="application/json", base_host=BASE_HOST):
    headers = {
        "Cookie": acct.cookie_header(),
        "Origin": base_host,
        "Referer": base_host + "/",
        "Accept": accept,
        "Accept-Language": CLIENT_LANG,
        "Content-Type": "application/json",
        "User-Agent": LINGXI_USER_AGENT,
        "X-Client-Type": CLIENT_TYPE,
        "x-kso-app-name": APP_NAME,
        "x-kso-app-version": APP_VERSION,
        "x-kso-device-id": DEVICE_ID,
    }
    return headers


def _http(method, url, headers=None, body=None, timeout=30.0, proxy="", max_bytes=ERROR_BODY_MAX * 4):
    req_headers = dict(headers or {})
    if not any(str(k or "").strip().lower() == "user-agent" for k in req_headers):
        req_headers["User-Agent"] = LINGXI_USER_AGENT
    req = urllib.request.Request(url, data=body, headers=req_headers, method=method)
    try:
        with _open_url(req, timeout=timeout, proxy=proxy) as resp:
            raw = resp.read(max_bytes)
            if len(raw) >= max_bytes and resp.read(1):
                raise LingxiError("上游响应体超过上限", status=getattr(resp, "status", 502))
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
        raise LingxiUnavailable("连不上灵犀上游：%s" % reason)


def _json_http(method, url, headers=None, body=None, timeout=30.0, proxy="", max_bytes=ERROR_BODY_MAX * 4):
    raw_bytes = json.dumps(body, ensure_ascii=False).encode("utf-8", "replace") if body is not None else None
    status, raw = _http(method, url, headers, raw_bytes, timeout, proxy, max_bytes=max_bytes)
    try:
        parsed = json.loads(raw.decode("utf-8", "replace"))
    except Exception:
        parsed = None
    if status >= 400:
        err_code = str(parsed.get("code") or "") if isinstance(parsed, dict) else ""
        msg = _error_text(raw)
        raise _classify_error(err_code, msg, status=status)
    if not isinstance(parsed, dict):
        raise LingxiError("灵犀返回了无法解析的 JSON：%s" % raw[:200].decode("utf-8", "replace"))
    return parsed


def _host_order(acct):
    pref = str(getattr(acct, "_preferred_host", "") or "").strip().rstrip("/")
    hosts = []
    if pref and pref in (BASE_HOST, FALLBACK_HOST):
        hosts.append(pref)
    for h in (BASE_HOST, FALLBACK_HOST):
        if h not in hosts:
            hosts.append(h)
    return hosts


def _account_json(acct, path, method="GET", body=None, timeout=30.0, max_bytes=ERROR_BODY_MAX * 4):
    last_exc = None
    for host in _host_order(acct):
        headers = _lingxi_headers(acct, accept="application/json", base_host=host)
        try:
            res = _json_http(
                method, host + path, headers=headers, body=body,
                timeout=timeout, proxy=acct.proxy, max_bytes=max_bytes)
            acct._preferred_host = host
            return res
        except (LingxiAuthError, LingxiUnavailable, LingxiError) as exc:
            last_exc = exc
            continue
    if last_exc is not None:
        raise last_exc
    raise LingxiUnavailable("灵犀没有可用的服务域")


# ---------------------------------------------------------------------------
# 错误分类与模式识别
# ---------------------------------------------------------------------------

_AUDIT_RE = re.compile(
    r"\bAuditFailed\b|\baudit[_-]?blocked\b|暂时无法回答此问题|内容审核|content_filter|moderation", re.I)
_RUN_EXPIRED_RE = re.compile(
    r"SQLNoRows|会话不存在|session not found|数据不存在|run not found", re.I)
_CREDIT_EXHAUSTED_RE = re.compile(
    r"credit[s]?\s*(?:is\s*)?(?:not enough|insufficient|exhausted)|"
    r"insufficient[_ ]credits|积分不足|余额不足|智点不足|额度不足", re.I)
_MODEL_MISSING_RE = re.compile(
    r"model[^.]{0,40}(?:not found|not exist|not allowed|unsupported|permission)|"
    r"模型不存在|无此模型|模型不可用|无权使用该模型", re.I)
_AUTH_FAILED_RE = re.compile(
    r"unauthor|unauthenticated|login required|not logged in|"
    r"wps_sid\s*(?:is\s*)?(?:required|invalid|expired)|登录(?:态)?(?:已)?失效|请先登录", re.I)
_RATE_LIMIT_RE = re.compile(
    r"too many requests|rate[_ ]?limit|frequency[_ ]?limit|tpm|rpm|并发|频繁", re.I)
_PERMISSION_DENIED_RE = re.compile(
    r"\bpermission[_ ]?denied\b|\bno[_ ]?permission\b|无(?:对话)?权限", re.I)


def _classify_error(code, message, status=None):
    code_str = str(code or "").strip()
    msg_str = str(message or "").strip()
    joined = (code_str + " " + msg_str).lower()

    if _RUN_EXPIRED_RE.search(joined):
        return LingxiRunExpired(msg_str or "会话或 run 已失效", status=status or 409, code=code_str or "SQLNoRows")
    if _AUDIT_RE.search(joined):
        return LingxiBadRequest(msg_str or "内容触发安全审核", status=400, code=code_str or "AuditFailed")
    if status == 401 or _AUTH_FAILED_RE.search(joined):
        return LingxiAuthError(msg_str or "WPS 灵犀登录态已失效，请重新粘贴 Cookie",
                               status=401, code=code_str or "401", permanent=True)
    if status == 402 or _CREDIT_EXHAUSTED_RE.search(joined):
        return LingxiUpstreamError(msg_str or "智点不足", status=429, code="CREDIT_EXHAUSTED")
    if status == 404 or _MODEL_MISSING_RE.search(joined):
        return LingxiModelError(msg_str or "模型不可用", status=404, code=code_str or "model_not_found")
    if status == 429 or _RATE_LIMIT_RE.search(joined):
        return LingxiModelError(msg_str or "上游限流", status=429, code=code_str or "429")
    if status == 409:
        return LingxiConflict(msg_str or "资源冲突", status=409, code=code_str or "409")
    if status in (400, 422):
        return LingxiBadRequest(msg_str or "请求参数错误", status=status, code=code_str or str(status))
    if (status == 403 or status is None) and _PERMISSION_DENIED_RE.search(joined):
        return LingxiPermissionError(msg_str or "无权限", status=403, code=code_str or "PermissionDenied")
    if status == 403:
        return LingxiUpstreamError(msg_str or "上游拒绝请求 (403)", status=403, code=code_str or "403")
    if status is not None and status >= 500:
        return LingxiUnavailable("灵犀返回 HTTP %s：%s" % (status, msg_str), status=status, code=code_str)
    return LingxiUpstreamError(msg_str or "灵犀上游错误", status=status, code=code_str)


# ---------------------------------------------------------------------------
# 请求规整（Schema 展平 / 工具处理 / 入参映射）
# ---------------------------------------------------------------------------

_MAX_SCHEMA_DEPTH = 24
_SCHEMA_DROP_KEYS = frozenset((
    "$defs", "definitions", "$schema", "$id", "$comment", "$anchor",
    "$dynamicRef", "$dynamicAnchor",
    "additionalProperties", "additionalItems",
    "unevaluatedProperties", "unevaluatedItems",
    "propertyNames", "patternProperties",
    "dependentSchemas", "dependentRequired", "dependencies",
    "not", "if", "then", "else",
    "contentMediaType", "contentEncoding", "contentSchema",
))


_PROXY_REQUIRED_ATTRS = (
    "normalize_tools",
    "normalize_roles",
    "merge_adjacent_tool_calls",
    "reorder_early_tool_results",
    "repack_tool_result_blocks",
    "cleanup_orphan_tool_calls",
    "strip_replay_boundaries",
)


def _proxy_module():
    """获取正在运行的那份 wb_proxy，避免 PM2 以 `__main__` 启动时二次加载模块。"""
    main = sys.modules.get("__main__")
    if main is not None and all(hasattr(main, a) for a in _PROXY_REQUIRED_ATTRS):
        return main
    cached = sys.modules.get("wb_proxy")
    if cached is not None and all(hasattr(cached, a) for a in _PROXY_REQUIRED_ATTRS):
        return cached
    import wb_proxy as module
    return module


def _schema_type_of(schema):
    if isinstance(schema, dict):
        kind = schema.get("type")
        if isinstance(kind, list):
            for item in kind:
                if isinstance(item, str) and item != "null":
                    return item
        if isinstance(kind, str) and kind:
            return kind
        if isinstance(schema.get("properties"), dict):
            return "object"
        if isinstance(schema.get("items"), dict):
            return "array"
    return "string"


def _branch_score(branch):
    if not isinstance(branch, dict):
        return 0
    if isinstance(branch.get("$ref"), str) and branch.get("$ref"):
        return 3
    t = branch.get("type")
    if isinstance(t, list):
        kinds = [x for x in t if x != "null"]
        t = kinds[0] if kinds else "null"
    if t == "null":
        return 0
    if isinstance(branch.get("properties"), dict) or t == "object":
        return 4
    if isinstance(branch.get("items"), dict) or t == "array":
        return 3
    if isinstance(t, str) and t:
        return 2
    return 1


def _is_constraint_only_branch(branch):
    """判断 union/allOf 分支是否仅含约束字段（如 `{"required": ["path"]}`），不含类型/结构定义。"""
    if not isinstance(branch, dict):
        return False
    return not any(
        k in branch for k in ("type", "properties", "items", "$ref", "anyOf", "oneOf", "allOf", "enum", "const")
    )


def sanitize_schema(schema, defs=None, seen=frozenset(), depth=0):
    """灵犀薄展平层：展开 $ref/allOf/anyOf/oneOf 与数组 type，剥离 Draft 2020-12 扩展与布尔子 Schema。"""
    if depth > _MAX_SCHEMA_DEPTH:
        return {"type": "string"}
    if not isinstance(schema, dict):
        return {"type": _schema_type_of(schema)}
    defs = dict(defs) if isinstance(defs, dict) else {}
    for dkey in ("$defs", "definitions"):
        local = schema.get(dkey)
        if isinstance(local, dict):
            defs.update(local)

    node = {
        k: v for k, v in schema.items()
        if k not in _SCHEMA_DROP_KEYS and v is not None
    }
    precleaned_props = set()

    all_of = node.pop("allOf", None)
    if isinstance(all_of, list) and all_of:
        merged_all = dict(node)
        merged_props = dict(merged_all.get("properties") or {}) if isinstance(merged_all.get("properties"), dict) else {}
        merged_req = list(merged_all.get("required") or []) if isinstance(merged_all.get("required"), list) else []
        for part in all_of:
            if not isinstance(part, dict):
                continue
            if _is_constraint_only_branch(part):
                req_part = part.get("required")
                if isinstance(req_part, list):
                    for rk in req_part:
                        if rk is not None and rk not in merged_req:
                            merged_req.append(rk)
                continue
            sub = sanitize_schema(part, defs, seen, depth + 1)
            if isinstance(sub.get("properties"), dict):
                for pk, pv in sub["properties"].items():
                    merged_props[pk] = pv
                    precleaned_props.add(pk)
            if isinstance(sub.get("required"), list):
                for rk in sub["required"]:
                    if rk not in merged_req:
                        merged_req.append(rk)
            for k, v in sub.items():
                if k not in ("properties", "required") and k not in merged_all:
                    merged_all[k] = v
        if merged_props:
            merged_all["properties"] = merged_props
            merged_all["type"] = "object"
        if merged_req:
            merged_all["required"] = merged_req
        node = merged_all

    ref = node.get("$ref")
    if isinstance(ref, str) and ref.startswith("#/"):
        if ref in seen:
            return {"type": "string"}
        tokens = [
            t.replace("~1", "/").replace("~0", "~")
            for t in ref[2:].split("/")
        ]
        # 同时兼容 #/$defs/Foo 与 #/definitions/Foo
        target = None
        if len(tokens) >= 2 and tokens[0] in ("$defs", "definitions"):
            cur = defs.get(tokens[1])
            for tk in tokens[2:]:
                cur = cur.get(tk) if isinstance(cur, dict) else None
            target = cur
        if target is None:
            return {"type": "string"}
        resolved = dict(sanitize_schema(target, defs, seen | {ref}, depth + 1))
        for extra in ("description", "title", "default"):
            if extra in node and node[extra] is not None and extra not in resolved:
                resolved[extra] = node[extra]
        return resolved
    elif "$ref" in node:
        node.pop("$ref", None)

    for key in ("anyOf", "oneOf"):
        branches = node.pop(key, None)
        if not (isinstance(branches, list) and branches):
            continue
        cands = [b for b in branches if isinstance(b, dict)]
        if not cands:
            continue
        chosen = max(cands, key=_branch_score)
        outer_has_object = (
            isinstance(node.get("properties"), dict)
            or (isinstance(node.get("type"), str) and node.get("type").strip() == "object")
        )
        if outer_has_object or _is_constraint_only_branch(chosen):
            # 外层已有 object/properties（例如 anyOf: [{required:[a]}, {required:[b]}]），
            # 将选中分支合并进外层，严禁丢弃外层属性定义。
            merged_props = dict(node.get("properties") or {}) if isinstance(node.get("properties"), dict) else {}
            merged_req = list(node.get("required") or []) if isinstance(node.get("required"), list) else []
            if _is_constraint_only_branch(chosen):
                req_part = chosen.get("required")
                if isinstance(req_part, list):
                    for rk in req_part:
                        if rk is not None and rk not in merged_req:
                            merged_req.append(rk)
            else:
                sub = sanitize_schema(chosen, defs, seen, depth + 1)
                if isinstance(sub.get("properties"), dict):
                    for pk, pv in sub["properties"].items():
                        merged_props[pk] = pv
                        precleaned_props.add(pk)
                if isinstance(sub.get("required"), list):
                    for rk in sub["required"]:
                        if rk not in merged_req:
                            merged_req.append(rk)
                for k, v in sub.items():
                    if k not in ("properties", "required", "type") and k not in node:
                        node[k] = v
            if merged_props:
                node["properties"] = merged_props
                node["type"] = "object"
            if merged_req:
                node["required"] = merged_req
            continue
        # 纯联合类型叶节点：选中最佳分支展平并保留外层元数据，同时剥离可能并存的另一 union 键
        node.pop("oneOf", None)
        node.pop("anyOf", None)
        merged = dict(sanitize_schema(chosen, defs, seen, depth + 1))
        for extra in ("description", "title", "default"):
            if extra in node and node[extra] is not None and extra not in merged:
                merged[extra] = node[extra]
        return merged

    kind = node.get("type")
    if isinstance(kind, list):
        kinds = [x.strip() for x in kind if isinstance(x, str) and x.strip() and x.strip() != "null"]
        kind = kinds[0] if kinds else "string"
    node["type"] = kind.strip() if isinstance(kind, str) and kind.strip() else _schema_type_of(node)

    if "required" in node:
        req = node["required"]
        if isinstance(req, list):
            cleaned_req = [str(x).strip() for x in req if x is not None and str(x).strip()]
            if cleaned_req:
                node["required"] = cleaned_req
            else:
                node.pop("required", None)
        else:
            node.pop("required", None)

    props = node.get("properties")
    if isinstance(props, dict):
        node["properties"] = {
            name: (value if name in precleaned_props else sanitize_schema(value, defs, seen, depth + 1))
            for name, value in props.items()
        }
    elif node.get("type") == "object":
        node["properties"] = {}

    prefix_items = node.pop("prefixItems", None)
    if "items" in node:
        items = node["items"]
        if isinstance(items, dict):
            node["items"] = sanitize_schema(items, defs, seen, depth + 1)
        elif isinstance(items, list) and items:
            first_dict = next((it for it in items if isinstance(it, dict)), None)
            if first_dict is not None:
                node["items"] = sanitize_schema(first_dict, defs, seen, depth + 1)
            else:
                node.pop("items", None)
        else:
            # 拦截 Draft 2020-12 布尔子 Schema（items: false/true）或空列表
            first_dict = (
                next((it for it in prefix_items if isinstance(it, dict)), None)
                if isinstance(prefix_items, list) else None
            )
            if first_dict is not None:
                node["items"] = sanitize_schema(first_dict, defs, seen, depth + 1)
            else:
                node.pop("items", None)
    elif isinstance(prefix_items, list):
        first_dict = next((it for it in prefix_items if isinstance(it, dict)), None)
        if first_dict is not None:
            node["items"] = sanitize_schema(first_dict, defs, seen, depth + 1)
    return node


def _flatten_content(content):
    """规整消息 content：剥离 cache_control/空文本块，纯文本拍平为字符串以防灵犀 400。"""
    if content is None:
        return ""
    if isinstance(content, str):
        return content
    if not isinstance(content, list):
        return str(content)
    parts = []
    for piece in content:
        if isinstance(piece, str):
            if piece:
                parts.append({"type": "text", "text": piece})
            continue
        if not isinstance(piece, dict):
            continue
        ptype = str(piece.get("type") or "")
        if ptype in ("text", "input_text", "output_text", "summary_text") or (not ptype and "text" in piece):
            text = piece.get("text")
            if text is not None:
                text_str = str(text)
                if text_str:
                    parts.append({"type": "text", "text": text_str})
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
            mime = str(piece.get("mimeType") or piece.get("mime_type") or "image/png")
            url = "data:%s;base64,%s" % (mime, piece["data"])
        if url:
            image = {"url": url}
            if isinstance(raw, dict) and raw.get("detail"):
                image["detail"] = str(raw["detail"])
            parts.append({"type": "image_url", "image_url": image})
    if any(part.get("type") == "image_url" for part in parts):
        return parts
    return "".join(str(part.get("text") or "") for part in parts)


def _normalize_tool_call_args(tool_calls):
    """确保历史 assistant.tool_calls[].function.arguments 恒为字符串（不做指纹改写）。"""
    if not isinstance(tool_calls, list):
        return tool_calls
    out = []
    for tc in tool_calls:
        if not isinstance(tc, dict):
            out.append(tc)
            continue
        item = dict(tc)
        fn = item.get("function")
        if isinstance(fn, dict):
            fn = dict(fn)
            raw_args = fn.get("arguments")
            if raw_args is None:
                fn["arguments"] = "{}"
            elif not isinstance(raw_args, str):
                try:
                    fn["arguments"] = json.dumps(raw_args, ensure_ascii=False)
                except (TypeError, ValueError):
                    fn["arguments"] = str(raw_args)
            item["function"] = fn
        out.append(item)
    return out


def _normalize_messages(messages):
    """复用 wb_proxy 公共消息规整管线，拍平 content 并字符串化 tool_calls arguments。"""
    if not isinstance(messages, list):
        return []
    proxy = _proxy_module()
    msgs = [dict(m) for m in proxy.normalize_roles(messages) if isinstance(m, dict)]
    for msg in msgs:
        msg["content"] = _flatten_content(msg.get("content"))
        if "tool_calls" in msg and msg["tool_calls"] is not None:
            msg["tool_calls"] = _normalize_tool_call_args(msg["tool_calls"])
    msgs, _ = proxy.merge_adjacent_tool_calls(msgs)
    msgs, _ = proxy.reorder_early_tool_results(msgs)
    msgs, _ = proxy.repack_tool_result_blocks(msgs)
    msgs, _ = proxy.cleanup_orphan_tool_calls(msgs)
    return proxy.strip_replay_boundaries(msgs)


def _sanitize_tools(tools, functions=None):
    """复用 wb_proxy.normalize_tools 做统一工具规整（跳过 WorkBuddy 指纹改写），再过灵犀薄展平层。"""
    tmp = {}
    if isinstance(tools, list) and tools:
        tmp["tools"] = list(tools)
    elif isinstance(functions, list) and functions:
        tmp["functions"] = list(functions)
    else:
        return None
    _proxy_module().normalize_tools(tmp, sanitize_fingerprint=False)
    normalized = tmp.get("tools")
    if not isinstance(normalized, list) or not normalized:
        return None
    out = []
    for item in normalized:
        if not isinstance(item, dict):
            continue
        fn = item.get("function")
        if not isinstance(fn, dict):
            continue
        name = str(fn.get("name") or "").strip()
        if not name:
            continue
        piece = {
            "name": name,
            "description": str(fn.get("description") or ""),
        }
        raw_params = fn.get("parameters")
        if not isinstance(raw_params, dict) or not raw_params:
            params = {"type": "object", "properties": {}}
        else:
            params = sanitize_schema(raw_params)
            # 灵犀要求根 parameters 必须是 object，否则会报 502 AI服务异常
            if params.get("type") != "object":
                props = params.get("properties") if isinstance(params.get("properties"), dict) else {}
                params = {"type": "object", "properties": props}
            elif not isinstance(params.get("properties"), dict):
                params["properties"] = {}
        piece["parameters"] = params
        out.append({"type": "function", "function": piece})
    return out or None


def _apply_tool_choice(tools, choice):
    """规整 tool_choice 并与清洗后的 tools 联动（对齐 CodeArts 具名工具收窄语义）。"""
    if not tools or choice is None:
        return tools, None
    if isinstance(choice, str):
        val = choice.strip().lower()
        return tools, (val if val in ("auto", "none", "required") else None)
    if isinstance(choice, dict):
        ctype = str(choice.get("type") or "").strip().lower()
        if ctype in ("auto", "none", "required"):
            return tools, ctype
        if ctype == "function" or "function" in choice or "name" in choice:
            fn = choice.get("function")
            target_name = ""
            if isinstance(fn, dict) and fn.get("name"):
                target_name = str(fn.get("name")).strip()
            elif choice.get("name"):
                target_name = str(choice.get("name")).strip()
            if target_name:
                narrowed = [
                    t for t in tools
                    if isinstance(t, dict)
                    and isinstance(t.get("function"), dict)
                    and t["function"].get("name") == target_name
                ]
                if narrowed:
                    return narrowed, "required"
        return tools, None
    return tools, None


def _sanitize_tool_choice(choice):
    if isinstance(choice, str):
        val = choice.strip().lower()
        return val if val in ("auto", "none", "required") else None
    if isinstance(choice, dict):
        ctype = str(choice.get("type") or "").strip().lower()
        if ctype in ("auto", "none", "required"):
            return ctype
        if ctype == "function" or "function" in choice or "name" in choice:
            return "required"
    return None


def _last_user_text(messages):
    for item in reversed(messages or ()):
        if not isinstance(item, dict) or str(item.get("role") or "") != "user":
            continue
        content = item.get("content")
        if isinstance(content, str) and content.strip():
            return content.strip()[:60]
        if isinstance(content, list):
            joined = "".join(
                str(b.get("text") or "")
                for b in content if isinstance(b, dict)
            ).strip()
            if joined:
                return joined[:60]
    return "灵犀会话"


def _requested_effort(payload):
    if not isinstance(payload, dict):
        return ""
    eff = payload.get("reasoning_effort") or payload.get("reasoningEffort")
    if eff is not None:
        return str(eff).strip().lower()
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


def _model_output_limit(acct, model):
    key = str(model or "").strip().lower()
    for item in tuple(acct.models or ()) + tuple(SEED_CATALOG):
        if str(item.get("id") or "").strip().lower() == key:
            for field in ("max_output_tokens", "max_tokens"):
                try:
                    val = int(item.get(field) or 0)
                    if val > 0:
                        return val
                except (TypeError, ValueError):
                    pass
    return DEFAULT_MAX_OUTPUT_TOKENS


def build_chat_body(payload, session_key=None):
    """校验并规整入站对话请求体（独立副本，不污染调用方字典）。"""
    if not isinstance(payload, dict):
        raise LingxiBadRequest("请求体必须是 JSON 对象", status=400)
    messages = _normalize_messages(payload.get("messages"))
    if not messages:
        raise LingxiBadRequest("messages 不能为空", status=400)
    model = str(payload.get("model") or "deepseek-v4.1-flash").strip() or "deepseek-v4.1-flash"
    body = {
        "stream": True,
        "model": model,
        "messages": messages,
    }
    tools = _sanitize_tools(payload.get("tools"), functions=payload.get("functions"))
    if tools:
        tools, choice = _apply_tool_choice(tools, payload.get("tool_choice"))
        body["tools"] = tools
        if choice is not None:
            body["tool_choice"] = choice
    temp = payload.get("temperature")
    if isinstance(temp, (int, float)) and not isinstance(temp, bool):
        body["temperature"] = temp
    top_p = payload.get("top_p")
    if isinstance(top_p, (int, float)) and not isinstance(top_p, bool):
        body["top_p"] = top_p
    max_tok_raw = payload.get("max_tokens")
    if max_tok_raw is None:
        max_tok_raw = payload.get("max_completion_tokens")
    if max_tok_raw is not None:
        if isinstance(max_tok_raw, bool):
            raise LingxiBadRequest("max_tokens must be a positive integer", status=400)
        try:
            max_tok = int(max_tok_raw)
        except (TypeError, ValueError):
            raise LingxiBadRequest("max_tokens must be a positive integer", status=400)
        if max_tok <= 0:
            raise LingxiBadRequest("max_tokens must be a positive integer", status=400)
        body["_requested_max_tokens"] = max_tok
    effort = _requested_effort(payload)
    if effort and effort != "none":
        body["reasoning_effort"] = effort
        body["llm_arguments"] = {"reasoning_effort": effort}
    return body


# ---------------------------------------------------------------------------
# SSE 流转换（choices[].text & 扁平 usage → 标准 OpenAI SSE）
# ---------------------------------------------------------------------------

def _normalize_usage(raw_usage):
    if not isinstance(raw_usage, dict) or not raw_usage:
        return None
    def _int_val(v):
        if isinstance(v, bool) or v is None:
            return None
        try:
            return int(v)
        except (TypeError, ValueError):
            return None

    prompt = _int_val(raw_usage.get("prompt_tokens"))
    if prompt is None:
        prompt = 0
    completion = _int_val(raw_usage.get("completion_tokens"))
    if completion is None:
        completion = 0

    cached = _int_val(raw_usage.get("cached_tokens"))
    if cached is None and isinstance(raw_usage.get("prompt_tokens_details"), dict):
        cached = _int_val(raw_usage["prompt_tokens_details"].get("cached_tokens"))

    reasoning = _int_val(raw_usage.get("reasoning_tokens"))
    if reasoning is None and isinstance(raw_usage.get("completion_tokens_details"), dict):
        reasoning = _int_val(raw_usage["completion_tokens_details"].get("reasoning_tokens"))

    out = {
        "prompt_tokens": prompt,
        "completion_tokens": completion,
        # 灵犀原生 usage.total_tokens 是上下文总长，强制重算为 prompt + completion
        "total_tokens": prompt + completion,
    }
    if cached is not None:
        out["prompt_tokens_details"] = {"cached_tokens": cached}
    if reasoning is not None:
        out["completion_tokens_details"] = {"reasoning_tokens": reasoning}
    return out


def _normalize_tool_calls(items):
    if not isinstance(items, list):
        return None
    out = []
    for item in items:
        if not isinstance(item, dict):
            continue
        call = {}
        idx = item.get("index")
        if isinstance(idx, int) and not isinstance(idx, bool):
            call["index"] = idx
        if isinstance(item.get("id"), str) and item["id"]:
            call["id"] = item["id"]
            call["type"] = "function"
        fn = item.get("function")
        if isinstance(fn, dict):
            piece = {}
            if isinstance(fn.get("name"), str) and fn["name"]:
                piece["name"] = fn["name"]
            if isinstance(fn.get("arguments"), str):
                piece["arguments"] = fn["arguments"]
            call["function"] = piece
        if call:
            out.append(call)
    return out or None


class LingxiStream(object):
    """将 WPS 灵犀 SSE 流转换为标准 OpenAI SSE 帧流，并负责释放并发槽位与智点增量结算。"""

    def __init__(self, raw, model, acct, pool):
        self.raw = raw
        self.model = model
        self.acct = acct
        self.pool = pool
        self._pending_lines = deque()
        self._done = False
        self._finish_sent = False
        self._started = False
        self._usage = None
        self._created = int(time.time())
        self._closed = False
        self._close_lock = threading.Lock()
        self._credit_baseline = None
        self._credit_baseline_ready = False
        self._credit_finalized = False
        self._credit_inflight_held = False
        self._chat_attempted = False
        self._last_credit_usage = None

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
        self._release_credit_inflight()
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
                if self._chat_attempted:
                    acct._last_request_finished_at = time.time()
                self._credit_inflight_held = False

    def seed_credit_baseline(self, used):
        try:
            self._credit_baseline = None if used is None else float(used)
            self._credit_baseline_ready = used is not None
        except (TypeError, ValueError):
            self._credit_baseline = None
            self._credit_baseline_ready = False

    def adopt_credit_baseline(self, source):
        self.seed_credit_baseline(source._credit_baseline)
        with self.acct._credit_state_lock:
            if source._credit_inflight_held and not self._credit_inflight_held:
                source._credit_inflight_held = False
                self._credit_inflight_held = True

    def take_credit_baseline(self):
        self._acquire_credit_inflight()
        now = time.time()
        with self.acct._credit_state_lock:
            settled = self.acct._credit_settled_used
            age = now - (self.acct._credit_settled_at or 0.0)
            if settled is not None and age < CREDIT_BASELINE_TTL:
                self.seed_credit_baseline(settled)
                return settled
        ext_flagged = False
        sampled = False
        with self.acct._credit_sample_lock:
            now = time.time()
            with self.acct._credit_state_lock:
                settled = self.acct._credit_settled_used
                age = now - (self.acct._credit_settled_at or 0.0)
                if settled is not None and age < CREDIT_BASELINE_TTL:
                    self.seed_credit_baseline(settled)
                    return settled
            current, curr_snap = _sample_credit_snapshot(self.acct)
            if current is not None:
                sampled = True
                sample_now = time.time()
                with self.acct._credit_state_lock:
                    prev_used = self.acct._credit_settled_used
                    prev_snap = self.acct._credit_settled_snap
                    if prev_snap is None and self.acct._expected_used is not None:
                        prev_snap = _scalar_credit_snapshot(self.acct._expected_used)
                    if prev_snap is None:
                        self.acct._credit_settled_used = float(current)
                        self.acct._credit_settled_snap = curr_snap
                        self.acct._expected_used = float(current)
                        self.acct._credit_settled_at = sample_now
                    elif self.acct._credit_inflight <= 1:
                        delta = _calc_snapshot_consumed_delta(prev_snap, curr_snap, sample_now)
                        if delta > 0:
                            within_grace = (
                                self.acct._last_request_finished_at > 0.0
                                and (sample_now - self.acct._last_request_finished_at) < EXTERNAL_USAGE_GRACE_SECONDS
                            )
                            if not within_grace and delta > EXTERNAL_USAGE_THRESHOLD:
                                self.acct.external_usage_delta = round(
                                    float(self.acct.external_usage_delta or 0.0) + delta,
                                    2,
                                )
                                self.acct.external_usage_at = sample_now
                                ext_flagged = True
                            else:
                                self.acct.hub_credits_spent = round(
                                    float(self.acct.hub_credits_spent or 0.0) + delta,
                                    4,
                                )
                        self.acct._credit_settled_used = float(current)
                        self.acct._credit_settled_snap = curr_snap
                        self.acct._expected_used = float(current)
                        self.acct._credit_settled_at = sample_now
                    else:
                        # 存在并发在飞请求时，保留既有已结算快照基线，不覆盖推进，
                        # 避免未记账的增量被静默吞掉；交由在飞请求 finish_credit_sample 统一结算。
                        if prev_used is None:
                            self.acct._credit_settled_used = float(prev_snap.get("used") or current)
                        self.acct._credit_settled_at = sample_now
                    current = self.acct._credit_settled_used
            self.seed_credit_baseline(current)
        if self.acct.pool is not None:
            if ext_flagged:
                self.acct.pool.save_state()
            elif sampled:
                self.acct.pool.maybe_persist_credits(self.acct)
        return self._credit_baseline

    def finish_credit_sample(self, usage):
        if self._credit_finalized:
            return self._last_credit_usage
        self._credit_finalized = True
        self._last_credit_usage = usage
        self._chat_attempted = True
        sampled = False
        try:
            if not isinstance(usage, dict):
                return usage
            if not self._credit_baseline_ready or self._credit_baseline is None:
                return usage
            with self.acct._credit_sample_lock:
                current, curr_snap = _sample_credit_snapshot(self.acct)
                if current is None:
                    return usage
                sampled = True
                sample_now = time.time()
                with self.acct._credit_state_lock:
                    prev_snap = self.acct._credit_settled_snap
                    settled = self.acct._credit_settled_used
                    if settled is None:
                        settled = float(self._credit_baseline)
                    if prev_snap is None:
                        prev_snap = _scalar_credit_snapshot(settled)
                    delta = _calc_snapshot_consumed_delta(prev_snap, curr_snap, sample_now)
                    if delta > 0:
                        self.acct._credit_settled_used = float(current)
                        self.acct._credit_settled_snap = curr_snap
                        self.acct._credit_settled_at = sample_now
                        self.acct._expected_used = float(current)
                        self.acct.hub_credits_spent = round(
                            float(self.acct.hub_credits_spent or 0.0) + delta,
                            4,
                        )
                    elif self.acct._credit_inflight <= 1:
                        self.acct._credit_settled_used = float(current)
                        self.acct._credit_settled_snap = curr_snap
                        self.acct._credit_settled_at = sample_now
                        self.acct._expected_used = float(current)
                    elif self.acct._expected_used is None:
                        self.acct._expected_used = float(current)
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
            if sampled and self.acct.pool is not None:
                try:
                    self.acct.pool.maybe_persist_credits(self.acct)
                except Exception:
                    pass

    def _readline_safe(self):
        try:
            return self.raw.readline()
        except (urllib.error.URLError, socket.timeout, TimeoutError,
                ConnectionError, OSError, http.client.HTTPException) as exc:
            reason = getattr(exc, "reason", None) or exc
            raise LingxiUnavailable("灵犀上游读取异常：%s" % reason)

    def _raise_if_frame_error(self, payload):
        err_obj = payload.get("error")
        if err_obj:
            if isinstance(err_obj, dict):
                code = str(err_obj.get("code") or err_obj.get("type") or "").strip()
                msg = str(err_obj.get("message") or "").strip() or _error_text(
                    json.dumps(payload, ensure_ascii=False).encode("utf-8"))
                status = err_obj.get("status")
                try:
                    status = int(status) if status is not None else None
                except (TypeError, ValueError):
                    status = None
                raise _classify_error(code, msg or "灵犀返回错误", status=status)
            msg = str(err_obj).strip()
            raise _classify_error("", msg or "灵犀返回错误", status=None)
        raw_code = payload.get("code")
        if raw_code is None:
            raw_code = payload.get("error_code")
        code_str = str(raw_code if raw_code is not None else "").strip()
        if code_str and code_str.lower() not in ("0", "success"):
            msg = _error_text(json.dumps(payload, ensure_ascii=False).encode("utf-8"))
            raise _classify_error(code_str, msg or ("灵犀返回 %s" % code_str), status=None)
        result = payload.get("result")
        res_str = str(result or "").strip()
        if res_str and res_str.lower() != "ok":
            msg = _error_text(json.dumps(payload, ensure_ascii=False).encode("utf-8"))
            raise _classify_error(res_str, msg or ("result=%s" % res_str), status=None)

    def _has_substantive_payload(self, payload):
        choices = payload.get("choices")
        if isinstance(choices, list) and choices:
            c0 = choices[0] if isinstance(choices[0], dict) else {}
            if c0.get("text") or c0.get("reasoning_content") or c0.get("tool_calls") or c0.get("finish_reason"):
                return True
            delta = c0.get("delta")
            if isinstance(delta, dict) and (delta.get("content") or delta.get("reasoning_content") or delta.get("tool_calls")):
                return True
        if isinstance(payload.get("usage"), dict) and payload.get("usage"):
            return True
        return False

    def preflight(self):
        """首帧校验：捕获 200 SSE 内嵌错误或传输中断，确保可换号重试或准确回错。"""
        saw_done = False
        while len(self._pending_lines) < 64:
            line = self._readline_safe()
            if not line:
                if saw_done or not self._pending_lines:
                    raise LingxiUnavailable("灵犀上游空响应中断")
                return
            stripped = line.strip()
            if not stripped:
                continue
            if not stripped.startswith(b"data:"):
                if not self._pending_lines and stripped.startswith(b"{"):
                    try:
                        raw_obj = json.loads(stripped.decode("utf-8", "replace"))
                    except Exception:
                        raw_obj = None
                    if isinstance(raw_obj, dict):
                        self._raise_if_frame_error(raw_obj)
                        raise LingxiUnavailable(
                            _error_text(stripped) or "灵犀返回非 SSE JSON 响应")
                continue
            data = stripped[5:].strip()
            if not data:
                continue
            if data == b"[DONE]":
                saw_done = True
                norm = line if line.endswith(b"\n") else line + b"\n"
                self._pending_lines.append(norm)
                raise LingxiUnavailable("灵犀上游提前结束无输出")
            norm = line if line.endswith(b"\n") else line + b"\n"
            self._pending_lines.append(norm)
            try:
                payload = json.loads(data.decode("utf-8", "replace"))
            except Exception:
                continue
            if not isinstance(payload, dict):
                continue
            self._raise_if_frame_error(payload)
            if self._has_substantive_payload(payload):
                return

    def _chunk(self, delta, finish=None):
        out = {
            "id": "chatcmpl-lingxi",
            "object": "chat.completion.chunk",
            "created": self._created,
            "model": self.model,
            "choices": [{
                "index": 0,
                "delta": delta or {},
                "finish_reason": finish,
            }],
        }
        return ("data: " + json.dumps(out, ensure_ascii=False) + "\n\n").encode("utf-8")

    def __iter__(self):
        while not self._done:
            if self._pending_lines:
                line = self._pending_lines.popleft()
            else:
                line = self._readline_safe()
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
            try:
                payload = json.loads(text)
            except Exception:
                continue
            if not isinstance(payload, dict):
                continue
            self._raise_if_frame_error(payload)

            norm_usage = _normalize_usage(payload.get("usage"))
            if norm_usage is not None:
                self._usage = norm_usage

            choices = payload.get("choices")
            if isinstance(choices, list) and choices:
                choice = choices[0] if isinstance(choices[0], dict) else {}
                delta = dict(choice["delta"]) if isinstance(choice.get("delta"), dict) else {}
                if not delta.get("content") and isinstance(choice.get("text"), str) and choice["text"]:
                    delta["content"] = choice["text"]
                if not delta.get("reasoning_content") and isinstance(choice.get("reasoning_content"), str) and choice["reasoning_content"]:
                    delta["reasoning_content"] = choice["reasoning_content"]
                if not delta.get("tool_calls"):
                    calls = _normalize_tool_calls(choice.get("tool_calls"))
                    if calls:
                        delta["tool_calls"] = calls
                finish = choice.get("finish_reason")
                finish_str = str(finish).strip() if isinstance(finish, str) and finish.strip() else None
                if delta or finish_str:
                    self._started = True
                    yield self._chunk(delta, finish=finish_str)
                    if finish_str:
                        self._finish_sent = True

        if not self._finish_sent:
            if not self._started and self._usage is None:
                raise LingxiUnavailable("灵犀上游流在完成事件之前异常断开")
            yield self._chunk({}, finish="stop")
        if self._usage:
            yield ("data: " + json.dumps({
                "id": "chatcmpl-lingxi",
                "object": "chat.completion.chunk",
                "created": self._created,
                "model": self.model,
                "choices": [{"index": 0, "delta": {}, "finish_reason": None}],
                "usage": self._usage,
            }, ensure_ascii=False) + "\n\n").encode("utf-8")
        yield b"data: [DONE]\n\n"


# ---------------------------------------------------------------------------
# 余额、模型与每日签到
# ---------------------------------------------------------------------------

def _today_date_str(now=None):
    tz = timezone(timedelta(hours=8))
    dt = datetime.fromtimestamp(time.time() if now is None else float(now), tz=tz)
    return dt.strftime("%Y-%m-%d")


def fetch_profile(acct, timeout=10.0):
    """校验 WPS 登录态并同步账号真实昵称。"""
    data = _account_json(acct, EP_PROFILE, method="GET", timeout=timeout)
    payload = data.get("data") if isinstance(data.get("data"), dict) else {}
    pname = str(payload.get("name") or "").strip()[:120]
    with acct._lock:
        if pname:
            acct.profile_name = pname
    return {"name": pname, "id": str(payload.get("id") or acct.uid)}


def _scalar_credit_snapshot(used):
    try:
        used_f = round(float(used), 4)
    except (TypeError, ValueError):
        return None
    return {
        "used": used_f,
        "remain": None,
        "purch_used": 0.0,
        "purch_remain": 0.0,
        "has_batches": False,
        "batches": [],
    }


def _build_credit_snapshot(credits_obj):
    if not isinstance(credits_obj, dict):
        return None
    used_val = credits_obj.get("used")
    remain_val = credits_obj.get("remain")
    try:
        used_f = round(float(used_val), 4) if used_val is not None else 0.0
    except (TypeError, ValueError):
        used_f = 0.0
    try:
        remain_f = round(float(remain_val), 4) if remain_val is not None else None
    except (TypeError, ValueError):
        remain_f = None
    batches = []
    purch_used = 0.0
    purch_remain = 0.0
    pkgs = credits_obj.get("packages")
    if isinstance(pkgs, list):
        for p in pkgs:
            if not isinstance(p, dict):
                continue
            is_purch = bool(p.get("no_expiry")) and str(p.get("name") or "") == "购买智点"
            try:
                p_val = round(float(p.get("amount") if p.get("amount") is not None else (p.get("size") or 0.0)), 4)
                p_rem = round(float(p.get("remain") or 0.0), 4)
                p_used = round(float(p.get("used") or 0.0), 4)
            except (TypeError, ValueError):
                continue
            if is_purch:
                purch_used = round(purch_used + p_used, 4)
                purch_remain = round(purch_remain + p_rem, 4)
                continue
            exp_ts = p.get("end")
            if exp_ts is None and p.get("expire_time"):
                exp_ts = _parse_iso_ts(p.get("expire_time"))
            if p.get("is_expired") and p_rem <= 0:
                continue
            if p_rem <= 0 and p_val <= 0 and p_used <= 0:
                continue
            exp_key = str(p.get("expire_time") or p.get("cycle_end_time") or "")
            pkg_id = str(p.get("package_code") or "").strip()
            batches.append({
                "id": pkg_id,
                "exp": exp_key,
                "end": float(exp_ts) if exp_ts is not None else None,
                "val": p_val,
                "rem": p_rem,
                "used": p_used,
            })
    return {
        "used": used_f,
        "remain": remain_f,
        "purch_used": purch_used,
        "purch_remain": purch_remain,
        "has_batches": bool(batches),
        "batches": batches,
    }


def _normalize_credit_snapshot(raw):
    if not isinstance(raw, dict):
        return None
    try:
        used_f = round(float(raw.get("used") or 0.0), 4)
        rem_raw = raw.get("remain")
        remain_f = None if rem_raw is None else round(float(rem_raw), 4)
        purch_used = round(float(raw.get("purch_used") or 0.0), 4)
        purch_remain = round(float(raw.get("purch_remain") or 0.0), 4)
    except (TypeError, ValueError):
        return None
    batches = []
    for b in raw.get("batches") or ():
        if not isinstance(b, dict):
            continue
        try:
            end_raw = b.get("end")
            batches.append({
                "id": str(b.get("id") or "").strip(),
                "exp": str(b.get("exp") or ""),
                "end": None if end_raw is None else float(end_raw),
                "val": round(float(b.get("val") or 0.0), 4),
                "rem": round(float(b.get("rem") or 0.0), 4),
                "used": round(float(b.get("used") or 0.0), 4),
            })
        except (TypeError, ValueError):
            continue
    return {
        "used": used_f,
        "remain": remain_f,
        "purch_used": purch_used,
        "purch_remain": purch_remain,
        "has_batches": bool(raw.get("has_batches") and batches),
        "batches": batches,
    }


def _calc_snapshot_consumed_delta(prev_snap, curr_snap, now=None):
    """按批次指纹计算两次余额快照之间的真实智点消耗增量。

    WPS 灵犀在某赠送批次耗尽（balance=0）后会将其从 bonus_credits / bonus_summary
    中直接移除，导致 total_consumed 归零回落。本函数通过 (expire_time, value) 对齐：
    - 仍在途批次：累加 max(0, curr.used - prev.used)
    - 消失且未到期批次：判定已耗尽，累加 prev.rem
    - 消失且已到期批次：自然过期作废，计 0
    - 新出现批次（签到/活动赠送）：仅累加 curr.used，新增额度不干扰消耗
    - 购买智点：累加 max(0, curr.purch_used - prev.purch_used)
    """
    if not isinstance(prev_snap, dict) or not isinstance(curr_snap, dict):
        return 0.0
    now_ts = time.time() if now is None else float(now)
    prev_has = bool(prev_snap.get("has_batches"))
    curr_has = bool(curr_snap.get("has_batches"))
    if not prev_has:
        return max(0.0, round(float(curr_snap.get("used") or 0.0) - float(prev_snap.get("used") or 0.0), 4))
    if not curr_has:
        curr_rem = curr_snap.get("remain")
        curr_purch_rem = float(curr_snap.get("purch_remain") or 0.0)
        if curr_rem is not None and float(curr_rem) <= curr_purch_rem + 1e-6:
            delta = max(0.0, float(curr_snap.get("purch_used") or 0.0) - float(prev_snap.get("purch_used") or 0.0))
            for b in prev_snap.get("batches") or ():
                end_ts = b.get("end")
                if end_ts is None or float(end_ts) > now_ts:
                    delta += max(0.0, float(b.get("rem") or 0.0))
            return round(max(0.0, delta), 4)
        return max(0.0, round(float(curr_snap.get("used") or 0.0) - float(prev_snap.get("used") or 0.0), 4))

    def _batch_key(b):
        bid = str(b.get("id") or "").strip()
        if bid:
            return ("id", bid)
        return ("ev", str(b.get("exp") or ""), round(float(b.get("val") or 0.0), 4))

    prev_groups = {}
    for b in prev_snap.get("batches") or ():
        prev_groups.setdefault(_batch_key(b), []).append(b)
    curr_groups = {}
    for b in curr_snap.get("batches") or ():
        curr_groups.setdefault(_batch_key(b), []).append(b)

    delta = max(0.0, float(curr_snap.get("purch_used") or 0.0) - float(prev_snap.get("purch_used") or 0.0))
    for key in set(prev_groups.keys()) | set(curr_groups.keys()):
        plist = list(prev_groups.get(key) or [])
        clist = sorted(
            curr_groups.get(key) or [],
            key=lambda x: (-float(x.get("used") or 0.0), float(x.get("rem") or 0.0)),
        )
        matched_prev = set()
        unmatched_curr = []
        # 第一轮：按单调消耗优先配对（为每个当前批匹配 used <= c.used 且差值最小的旧批）
        for c_b in clist:
            c_used = float(c_b.get("used") or 0.0)
            best_idx = None
            best_diff = None
            for idx, p_b in enumerate(plist):
                if idx in matched_prev:
                    continue
                p_used = float(p_b.get("used") or 0.0)
                if p_used <= c_used + 1e-6:
                    diff = c_used - p_used
                    if best_diff is None or diff < best_diff:
                        best_diff = diff
                        best_idx = idx
            if best_idx is not None:
                matched_prev.add(best_idx)
                if best_diff and best_diff > 0:
                    delta += best_diff
            else:
                unmatched_curr.append(c_b)
        # 第二轮：若剩余 curr 已消费（c.used > 0）且存在剩余 prev（并发旧读导致 c.used < p.used），
        # 按旧读配对计 0，避免把并发旧读误算为旧批耗尽；而 c.used == 0 属于新赠整批，不吞掉已耗尽旧批。
        still_unmatched_curr = []
        for c_b in unmatched_curr:
            c_used = float(c_b.get("used") or 0.0)
            if c_used > 0:
                stale_idx = next((i for i in range(len(plist)) if i not in matched_prev), None)
                if stale_idx is not None:
                    matched_prev.add(stale_idx)
                    continue
            still_unmatched_curr.append(c_b)
        # 未匹配的 prev 批 = 本次已消失（未到期则判定耗尽，计入 prev.rem；已到期自然作废计 0）
        for idx, p_b in enumerate(plist):
            if idx in matched_prev:
                continue
            end_ts = p_b.get("end")
            if end_ts is None or float(end_ts) > now_ts:
                delta += max(0.0, float(p_b.get("rem") or 0.0))
        # 未匹配的 curr 批 = 本次新增（如签到/活动赠送），仅统计其已消耗部分
        for c_b in still_unmatched_curr:
            cu = float(c_b.get("used") or 0.0)
            if cu > 0:
                delta += cu
    return round(max(0.0, delta), 4)


def _fetch_balance_unlocked(acct, timeout=15.0, _from_sample=False):
    data = _account_json(acct, EP_BALANCE, method="GET", timeout=timeout)
    payload = data.get("data") if isinstance(data.get("data"), dict) else {}
    remain = payload.get("total_balance")
    if remain is None:
        remain = payload.get("credits_balance")
    try:
        remain_f = float(remain) if remain is not None else None
    except (TypeError, ValueError):
        remain_f = None

    bonus_sum = payload.get("bonus_summary") if isinstance(payload.get("bonus_summary"), dict) else {}
    purch_sum = payload.get("purchased_summary") if isinstance(payload.get("purchased_summary"), dict) else {}
    total_amount = float(bonus_sum.get("total_value") or 0) + float(purch_sum.get("total_value") or 0)
    total_used = float(bonus_sum.get("total_consumed") or 0) + float(purch_sum.get("total_consumed") or 0)
    if remain_f is not None and total_amount < remain_f:
        total_amount = remain_f + total_used

    now = time.time()
    active_pkgs = []
    hist_pkgs = []
    for item in payload.get("bonus_credits") or ():
        if not isinstance(item, dict):
            continue
        exp = _parse_iso_ts(item.get("expire_time"))
        start_ts = _parse_iso_ts(item.get("start_time") or item.get("grant_time") or item.get("created_at"))
        try:
            bal = float(item.get("balance") or 0)
            val = float(item.get("value") if item.get("value") is not None else bal)
            consumed = float(item.get("consumed") or 0)
        except (TypeError, ValueError):
            continue
        if bal <= 0 and val <= 0 and consumed <= 0:
            continue
        if exp is None and bal <= 0 and val <= 0:
            continue
        no_expiry = (exp is None)
        is_expired = bool(exp is not None and exp < now)
        pkg_name = str(
            item.get("name") or item.get("title") or item.get("grant_reason") or "赠送智点"
        ).strip() or "赠送智点"
        grant_reason = str(
            item.get("grant_reason") or item.get("reason") or item.get("source") or item.get("type") or ""
        ).strip()
        pkg_code = str(item.get("id") or item.get("batch_id") or "").strip()
        cycle_end = wb_time.iso_seconds(exp) if exp is not None else ""
        cycle_start = (
            wb_time.iso_seconds(start_ts) if start_ts is not None
            else str(item.get("start_time") or item.get("grant_time") or "")
        )
        entry = {
            "name": pkg_name,
            "grant_reason": grant_reason,
            "package_code": pkg_code,
            "remain": round(bal, 2),
            "amount": round(val, 2),
            "size": round(val, 2),
            "used": round(consumed, 2),
            "end": exp,
            "expire_time": item.get("expire_time") or "",
            "cycle_start_time": cycle_start,
            "cycle_end_time": cycle_end,
            "no_expiry": no_expiry,
            "is_expired": is_expired,
            "in_usage": bool(bal > 0 and not is_expired),
            "status": 0 if (bal > 0 and not is_expired) else 3,
        }
        if bal > 0 and not is_expired:
            active_pkgs.append(entry)
        else:
            hist_pkgs.append(entry)
    active_pkgs.sort(key=lambda p: (p["end"] is None, p["end"] or 0.0))
    hist_pkgs.sort(key=lambda p: p["end"] or 0.0, reverse=True)
    packages = active_pkgs + hist_pkgs[:20]

    purch_val = float(purch_sum.get("total_value") or 0)
    purch_used = float(purch_sum.get("total_consumed") or 0)
    purch_bal_raw = purch_sum.get("total_balance")
    try:
        purch_rem = float(purch_bal_raw) if purch_bal_raw is not None else max(0.0, round(purch_val - purch_used, 2))
    except (TypeError, ValueError):
        purch_rem = max(0.0, round(purch_val - purch_used, 2))
    if purch_val > 0 or purch_rem > 0 or purch_used > 0:
        packages.append({
            "name": "购买智点",
            "grant_reason": "付费购买（长期有效）",
            "package_code": "",
            "remain": round(purch_rem, 2),
            "amount": round(purch_val, 2),
            "size": round(purch_val, 2),
            "used": round(purch_used, 2),
            "end": None,
            "expire_time": "",
            "cycle_start_time": "",
            "cycle_end_time": "",
            "no_expiry": True,
            "is_expired": False,
            "in_usage": bool(purch_rem > 0),
            "status": 0 if purch_rem > 0 else 3,
        })

    size_val = round(total_amount, 2) if total_amount else None
    used_pct = ("%.1f%%" % (total_used / size_val * 100.0)) if size_val else "0.0%"
    credits_obj = {
        "remain": remain_f,
        "amount": size_val,
        "size": size_val,
        "used": round(total_used, 2),
        "used_percent": used_pct,
        "packages": packages,
        "fetched_at": now,
        "updated_iso": wb_time.iso_seconds(now),
    }
    with acct._balance_lock:
        if not isinstance(acct.info, dict):
            acct.info = {}
        acct.info["credits"] = {
            "total": {
                "remain": remain_f,
                "amount": credits_obj["amount"],
                "used": credits_obj["used"],
            },
            "packages": packages,
        }
        acct.info_fetched_at = now
        acct.credits_cache = {
            "remain": remain_f,
            "amount": credits_obj["amount"],
            "used": credits_obj["used"],
            "packages": packages,
            "fetched_at": acct.info_fetched_at,
        }
    curr_snap = _build_credit_snapshot(credits_obj)
    if _from_sample:
        acct._last_sampled_snap = curr_snap
    else:
        used_val = float(credits_obj["used"] or 0.0)
        with acct._credit_state_lock:
            if acct._credit_inflight == 0:
                prev_snap = acct._credit_settled_snap
                if prev_snap is None and acct._expected_used is not None:
                    prev_snap = _scalar_credit_snapshot(acct._expected_used)
                if prev_snap is None:
                    acct._expected_used = used_val
                    acct._credit_settled_used = used_val
                    acct._credit_settled_snap = curr_snap
                    acct._credit_settled_at = now
                else:
                    delta = _calc_snapshot_consumed_delta(prev_snap, curr_snap, now)
                    if delta > 0:
                        within_grace = (
                            acct._last_request_finished_at > 0.0
                            and (now - acct._last_request_finished_at) < EXTERNAL_USAGE_GRACE_SECONDS
                        )
                        if not within_grace and delta > EXTERNAL_USAGE_THRESHOLD:
                            acct.external_usage_delta = round(
                                float(acct.external_usage_delta or 0.0) + delta,
                                2,
                            )
                            acct.external_usage_at = now
                            acct._ext_persist_needed = True
                        else:
                            acct.hub_credits_spent = round(
                                float(acct.hub_credits_spent or 0.0) + delta,
                                4,
                            )
                    acct._expected_used = used_val
                    acct._credit_settled_used = used_val
                    acct._credit_settled_snap = curr_snap
                    acct._credit_settled_at = now
    return credits_obj


def fetch_balance(acct, timeout=15.0, _from_sample=False):
    if _from_sample:
        return _fetch_balance_unlocked(acct, timeout=timeout, _from_sample=True)
    with acct._credit_sample_lock:
        cred = _fetch_balance_unlocked(acct, timeout=timeout, _from_sample=False)
    if acct.pool is not None:
        with acct._credit_state_lock:
            force_save = bool(acct._ext_persist_needed)
            acct._ext_persist_needed = False
        if force_save:
            acct.pool.save_state()
        else:
            acct.pool.maybe_persist_credits(acct)
    return cred


def _sample_credit_used(acct):
    try:
        with acct._credit_sample_lock:
            cred = fetch_balance(acct, timeout=5.0, _from_sample=True)
        used = cred.get("used")
        return None if used is None else float(used)
    except Exception:
        return None


def _sample_credit_snapshot(acct):
    """在持有 _credit_sample_lock 下复用 _sample_credit_used 并附带批次指纹快照。"""
    acct._last_sampled_snap = None
    current = _sample_credit_used(acct)
    if current is None:
        acct._last_sampled_snap = None
        return None, None
    snap = acct._last_sampled_snap
    acct._last_sampled_snap = None
    if snap is None:
        snap = _scalar_credit_snapshot(current)
    return float(current), snap


def ensure_models(acct, force=False, timeout=15.0):
    now = time.time()
    ttl = float(acct.pool.config.get("models_ttl_seconds") or DEFAULTS["models_ttl_seconds"])
    if not force and acct.models and acct.models_fetched_at > 0 and (now - acct.models_fetched_at) < ttl:
        return list(acct.models)
    try:
        data = _account_json(acct, EP_PLANS, method="GET", timeout=timeout, max_bytes=MODELS_BODY_MAX)
    except LingxiAuthError:
        raise
    except LingxiError:
        return list(acct.models)
    payload = data.get("data") if isinstance(data.get("data"), dict) else {}
    parsed = []
    seen = set()
    for item in payload.get("models") or ():
        if not isinstance(item, dict):
            continue
        mid = str(item.get("key") or item.get("id") or "").strip()
        if not mid or mid.lower() in seen:
            continue
        seen.add(mid.lower())
        seed = _SEED_BY_LOWER.get(mid.lower()) or {}
        efforts = item.get("reasoning_efforts")
        if not isinstance(efforts, list):
            efforts = seed.get("reasoning_efforts") or []
        parsed.append({
            "id": mid,
            "name": str(item.get("name") or seed.get("name") or mid),
            "multiplier": str(item.get("multiplier") or seed.get("multiplier") or ""),
            "context_window": int(item.get("max_context_tokens") or seed.get("context_window") or 1048576),
            "max_output_tokens": int(item.get("max_new_tokens") or seed.get("max_output_tokens") or 131072),
            "supports_images": bool(item.get("support_multimodal", seed.get("supports_images", False))),
            "supports_reasoning": bool(efforts or seed.get("supports_reasoning")),
            "reasoning_efforts": list(efforts),
            "description": str(item.get("intro") or item.get("desc") or seed.get("description") or ""),
        })
    if parsed:
        acct.models = parsed
        acct.models_fetched_at = time.time()
    return list(acct.models)


_CATALOG_LOCK = threading.Lock()
_CATALOG_STATE = {
    "models": [dict(m) for m in SEED_CATALOG],
    "source": "seed",
    "fetched_at": 0.0,
}


def invalidate_models():
    with _CATALOG_LOCK:
        _CATALOG_STATE["fetched_at"] = 0.0


def model_entries(config):
    ttl = float((config or {}).get("models_ttl_seconds") or DEFAULTS["models_ttl_seconds"])
    now = time.time()
    with _CATALOG_LOCK:
        if _CATALOG_STATE["models"] and _CATALOG_STATE["fetched_at"] > 0 and (now - _CATALOG_STATE["fetched_at"]) < ttl:
            items = list(_CATALOG_STATE["models"])
            cat_ts = int(_CATALOG_STATE.get("fetched_at") or now)
        else:
            items = None
            cat_ts = int(now)
    if items is None:
        pool = pool_for(config["accounts_dir"], trigger_auto=False)
        healthy = [a for a in list(pool.accounts) if a.healthy(now)]
        fetched = None
        for acct in healthy[:3]:
            try:
                res = ensure_models(acct, force=True, timeout=10.0)
                if res:
                    fetched = res
                    src = "api"
                    break
            except LingxiAuthError as exc:
                pool.note_error(acct, str(exc), terminal=True)
            except LingxiError:
                continue
        with _CATALOG_LOCK:
            if fetched:
                _CATALOG_STATE["models"] = fetched
                _CATALOG_STATE["source"] = "api"
                _CATALOG_STATE["fetched_at"] = time.time()
            items = list(_CATALOG_STATE["models"])
            cat_ts = int(_CATALOG_STATE.get("fetched_at") or now)

    out = []
    for m in items:
        mid = m["id"]
        out.append({
            "id": mid,
            "object": "model",
            "created": cat_ts,
            "owned_by": "lingxi",
            "name": m.get("name") or mid,
            "description": m.get("description") or "",
            "context_window": m.get("context_window") or 1048576,
            "max_output_tokens": m.get("max_output_tokens") or 131072,
            "supports_images": bool(m.get("supports_images")),
            "supports_reasoning": bool(m.get("supports_reasoning")),
            "reasoning_efforts": list(m.get("reasoning_efforts") or []),
            "multiplier": m.get("multiplier") or "",
        })
    return out


def refresh_models(config):
    invalidate_models()
    entries = model_entries(config)
    with _CATALOG_LOCK:
        src = _CATALOG_STATE["source"]
    return {
        "ok": True,
        "count": len(entries),
        "models": len(entries),
        "source": src,
        "message": "已刷新灵犀模型目录（%d 个）" % len(entries),
    }


def models_meta(config):
    with _CATALOG_LOCK:
        src = _CATALOG_STATE["source"]
        return {
            "source": "lingxi",
            "origin": src,
            "stale": src != "api",
            "fetched_at": _CATALOG_STATE["fetched_at"],
            "realm": "lingxi",
        }


# ---------------------------------------------------------------------------
# 对话入口（三段请求 + 核心池调度 + 429 防雪崩）
# ---------------------------------------------------------------------------

def _create_run(acct, model, messages, timeout=30.0):
    last_exc = None
    last_text = _last_user_text(messages)
    for host in _host_order(acct):
        headers = _lingxi_headers(acct, accept="application/json", base_host=host)
        try:
            sess_res = _json_http(
                "POST", host + EP_SESSIONS, headers=headers,
                body={
                    "session_type": "cowork_client",
                    "agent_version": 2,
                    "env": {
                        "device_id": DEVICE_ID,
                        "device_name": "workbuddy-hub",
                        "work_space_dir": "workbuddy-hub",
                    },
                },
                timeout=timeout, proxy=acct.proxy,
            )
            session_id = str((sess_res.get("data") or {}).get("session_id") or "").strip()
            if not session_id:
                raise LingxiError("灵犀未返回 session_id")

            run_res = _json_http(
                "POST", host + EP_RUNS, headers=headers,
                body={
                    "client_request_id": str(int(time.time() * 1000)),
                    "session_id": session_id,
                    "model_provider": "lingxi",
                    "model_id": model,
                    "agent_input": {
                        "text": last_text,
                        "files": [],
                        "file_ids": [],
                        "expect_model": model,
                        "refs": [],
                        "permission_mode": "default",
                        "current_mode": "agent",
                        "browser_plugin_enabled": False,
                    },
                },
                timeout=timeout, proxy=acct.proxy,
            )
            rdata = run_res.get("data") if isinstance(run_res.get("data"), dict) else {}
            run_id = str(rdata.get("run_id") or "").strip()
            if not run_id:
                raise LingxiError("灵犀未返回 run_id")
            acct._preferred_host = host
            return {"base": host, "session_id": session_id, "run_id": run_id}
        except LingxiAuthError as exc:
            last_exc = exc
            continue
        except LingxiError as exc:
            if (isinstance(exc, (LingxiPermissionError, LingxiBadRequest, LingxiModelError))
                    or exc.status in (400, 403, 404, 429)
                    or getattr(exc, "code", None) == "CREDIT_EXHAUSTED"):
                raise
            last_exc = exc
            continue
    if last_exc is not None:
        raise last_exc
    raise LingxiUnavailable("灵犀没有可用的对话域")


def _client_chat(acct, body):
    model = _canonical_model(acct, body.get("model"))
    out_body = dict(body)
    req_max = out_body.pop("_requested_max_tokens", None)
    test_timeout = out_body.pop("_test_timeout", None)
    out_body["model"] = model
    if req_max is not None:
        out_body["base_llm_arguments"] = {
            "max_tokens": min(int(req_max), _model_output_limit(acct, model))
        }
    raw = json.dumps(out_body, ensure_ascii=False).encode("utf-8", "replace")
    timeout = float(
        test_timeout if test_timeout is not None
        else (acct.pool.config.get("stream_timeout_seconds") or DEFAULTS["stream_timeout_seconds"])
    )
    api_timeout = float(
        min(float(test_timeout), float(acct.pool.config.get("timeout_seconds") or DEFAULTS["timeout_seconds"]))
        if test_timeout is not None
        else (acct.pool.config.get("timeout_seconds") or DEFAULTS["timeout_seconds"])
    )

    baseline = LingxiStream(io.BytesIO(b""), model, acct, acct.pool)
    baseline.take_credit_baseline()
    try:
        for attempt in (0, 1):
            run = _create_run(acct, model, out_body.get("messages") or [], timeout=api_timeout)
            headers = _lingxi_headers(acct, accept="text/event-stream", base_host=run["base"])
            headers["x-cc-session-id"] = run["session_id"]
            headers["x-cc-run-id"] = run["run_id"]
            req = urllib.request.Request(run["base"] + EP_CHAT, data=raw, headers=headers, method="POST")
            try:
                resp = _open_url(req, timeout=timeout, proxy=acct.proxy)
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
                if exc.code == 409 and attempt == 0:
                    continue
                err_code = ""
                try:
                    obj = json.loads(err.decode("utf-8", "replace"))
                    if isinstance(obj, dict):
                        err_code = str(obj.get("code") or obj.get("error_code") or "")
                except Exception:
                    pass
                raise _classify_error(err_code, _error_text(err), status=exc.code)
            except (urllib.error.URLError, socket.timeout, TimeoutError,
                    ConnectionError, OSError, http.client.HTTPException,
                    wb_upstream_pool.TlsBridgeUnavailable, ValueError, RuntimeError) as exc:
                reason = getattr(exc, "reason", None) or exc
                raise LingxiUnavailable("连不上灵犀对话接口：%s" % reason)

            stream = LingxiStream(resp, model, acct, acct.pool)
            stream._chat_attempted = True
            stream.adopt_credit_baseline(baseline)
            try:
                stream.preflight()
            except LingxiRunExpired:
                stream.abort_preflight()
                if attempt == 0:
                    baseline._acquire_credit_inflight()
                    continue
                raise
            except Exception:
                stream.abort_preflight()
                raise
            return stream, model
        raise LingxiConflict("灵犀 run 冲突重试仍失败")
    finally:
        baseline._release_credit_inflight()


def _busy_wait_seconds(config):
    return _positive_float((config or {}).get("busy_wait_seconds"), BUSY_WAIT_SECONDS, 0.0, 120.0)


def open_chat(config, body, session_key=None, allowed_accounts=None, inflight_keys=None):
    if not configured_config(config):
        raise LingxiBadRequest("灵犀出口未启用：请到设置页打开「启用灵犀出口」。")
    pool = pool_for(config["accounts_dir"])
    model = body.get("model") or "deepseek-v4.1-flash"
    if pool.rate_brake_active(model):
        raise LingxiUpstreamError("灵犀该模型当前触发高频限流短保护，请稍后重试", status=429, code="429")

    exclude = set()
    perm_denied_uids = set()
    last_error = None
    attempts = min(max(2, len(pool.accounts) + 1), MAX_OPEN_ATTEMPTS)
    wait_started = time.time()
    wait_deadline = wait_started + _busy_wait_seconds(config)

    with pool.promotion_budget(2):
        for _ in range(attempts):
            acct = None
            while True:
                cur_inflight = inflight_keys() if callable(inflight_keys) else inflight_keys
                acct, has_busy = pool.pick_and_acquire(
                    model, session_key=session_key, exclude=exclude,
                    allowed_accounts=allowed_accounts, inflight_keys=cur_inflight)
                if acct is not None:
                    break
                if not has_busy:
                    break
                remaining = wait_deadline - time.time()
                if remaining <= 0:
                    raise LingxiBusy(
                        "当前灵犀并发名额已满（已等待 %.1fs），请稍后重试。" % (time.time() - wait_started))
                pool.wait_for_slot(min(remaining, 0.25))
            if acct is None:
                break
            try:
                stream, used = _client_chat(acct, body)
                pool.note_success(acct, model=model)
                if pool._core_size <= 0:
                    pool.bind_session(session_key, acct.uid)
                return stream, acct, used
            except LingxiBadRequest:
                pool.release(acct)
                raise
            except LingxiAuthError as exc:
                pool.note_error(acct, str(exc), terminal=True)
                pool.demote_session(session_key, acct.uid)
                pool.release(acct)
                exclude.add(acct.uid)
                last_error = exc
            except LingxiModelError as exc:
                pool.note_model_error(acct, model, str(exc), cooldown=MODEL_ERROR_COOLDOWN)
                pool.demote_session(session_key, acct.uid)
                pool.release(acct)
                exclude.add(acct.uid)
                last_error = exc
                if exc.status == 429 and pool._record_rate_limit_hit(model, acct.uid):
                    break
            except LingxiRunExpired as exc:
                # 仅 run 冲突不处罚号
                pool.demote_session(session_key, acct.uid)
                pool.release(acct)
                exclude.add(acct.uid)
                last_error = exc
            except LingxiPermissionError as exc:
                pool.note_permission_denied(acct, str(exc), apply_cooldown=True)
                pool.demote_session(session_key, acct.uid)
                pool.release(acct)
                exclude.add(acct.uid)
                perm_denied_uids.add(acct.uid)
                last_error = exc
                if len(perm_denied_uids) >= PERMISSION_BRAKE_THRESHOLD:
                    break
            except LingxiUpstreamError as exc:
                soft = (exc.status == 429 or exc.code == "CREDIT_EXHAUSTED")
                cooldown = CREDIT_COOLDOWN if exc.code == "CREDIT_EXHAUSTED" else None
                pool.note_error(acct, str(exc), soft=soft, cooldown=cooldown)
                pool.demote_session(session_key, acct.uid)
                pool.release(acct)
                exclude.add(acct.uid)
                last_error = exc
            except LingxiUnavailable as exc:
                pool.note_error(acct, str(exc), soft=True)
                pool.demote_session(session_key, acct.uid)
                pool.release(acct)
                exclude.add(acct.uid)
                last_error = exc
            except LingxiError as exc:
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
        model=model, exclude=exclude, allowed_accounts=allowed_accounts)
    raise LingxiUnavailable(
        "当前暂无可用的灵犀账号（total=%(total)d disabled=%(disabled)d cooling=%(cooling)d "
        "model_blocked=%(model_blocked)d reserve=%(reserve_blocked)d busy=%(busy)d），请稍后重试。"
        % summary)


# ---------------------------------------------------------------------------
# 概览、批量导入、签到与代理管理
# ---------------------------------------------------------------------------

_overview_refresh_lock = threading.Lock()
_overview_refreshing = set()
_health_cache = {"at": 0.0, "value": None}


def _refresh_accounts_parallel(accounts, timeout=8.0, max_workers=5, verify_profile=False):
    targets = [a for a in accounts if a is not None]
    if not targets:
        return 0, []
    from concurrent.futures import ThreadPoolExecutor, as_completed
    refreshed = 0
    errors = []
    workers = max(1, min(int(max_workers or 1), len(targets)))

    def _one(acct):
        if verify_profile:
            fetch_profile(acct, timeout=timeout)
        fetch_balance(acct, timeout=timeout)

    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = {ex.submit(_one, a): a for a in targets}
        for fut in as_completed(futs):
            acct = futs[fut]
            try:
                fut.result()
                refreshed += 1
            except LingxiAuthError as exc:
                if acct.pool is not None:
                    acct.pool.note_error(acct, str(exc), terminal=True)
                errors.append("%s: %s" % (acct.nickname, str(exc)[:160]))
            except Exception as exc:
                errors.append("%s: %s" % (acct.nickname, str(exc)[:160]))
    return refreshed, errors


def _trigger_overview_refresh(pool, accounts):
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
            _refresh_accounts_parallel(targets, timeout=8.0, max_workers=5)
        finally:
            with _overview_refresh_lock:
                _overview_refreshing.discard(key)
            invalidate_overview()

    threading.Thread(target=_run, name="lingxi-overview-refresh", daemon=True).start()
    return True


def overview(config, force=False):
    pool = pool_for(config["accounts_dir"])
    accounts_list = list(pool.accounts)
    if force:
        _refresh_accounts_parallel(accounts_list, timeout=8.0, max_workers=5)
        refreshing = False
    else:
        now = time.time()
        stale = [
            acct for acct in accounts_list
            if not acct.disabled and (not acct.info or (now - acct.info_fetched_at >= 60.0))
        ]
        refreshing = (
            _trigger_overview_refresh(pool, stale) if stale
            else (pool.accounts_dir in _overview_refreshing)
        )
    stats = pool.stats()
    credit_remain = credit_total = credit_used = 0.0
    for acct in accounts_list:
        snap = acct.credits_snapshot()
        if isinstance(snap, dict):
            credit_remain += float(snap.get("remain") or 0)
            credit_total += float(snap.get("amount") or 0)
            credit_used += float(snap.get("used") or 0)
    stats["credits"] = round(credit_remain, 2)
    stats["credits_total"] = round(credit_total, 2)
    stats["credits_used"] = round(credit_used, 2)
    accounts = pool.list()
    core_status = pool.core_pool_status()
    stats["active_sessions"] = sum(int(a.get("active_sessions") or 0) for a in accounts)
    stats["active_concurrent"] = sum(int(a.get("active_concurrent") or 0) for a in accounts)
    stats["core_pool_size"] = int(core_status.get("core_pool_size") or 0)
    stats["core_max_sessions"] = int(core_status.get("core_max_sessions") or 0)
    return {
        "service": "lingxi",
        "region": "cn",
        "online": bool(config.get("enabled")),
        "base_url": BASE_HOST,
        "refreshing": bool(refreshing),
        "stats": stats,
        "core_pool": core_status,
        "accounts": accounts,
        "models": [{"id": m["id"], "name": m.get("name") or m["id"]} for m in model_entries(config)],
    }


def health(config, force=False):
    now = time.time()
    with _LOCK:
        if not force and _health_cache["value"] is not None and (now - _health_cache["at"]) < 5.0:
            return dict(_health_cache["value"])
    pool = pool_for(config["accounts_dir"], trigger_auto=False)
    st = pool.stats()
    val = {
        "ok": bool(config.get("enabled")),
        "configured": bool(config.get("enabled")),
        "accounts": st["total"],
        "healthy": st["healthy"],
        "base_url": BASE_HOST,
    }
    with _LOCK:
        _health_cache.update({"at": now, "value": val})
    return dict(val)


def invalidate_overview():
    with _LOCK:
        _health_cache["at"] = 0.0


def enable(config, uid):
    if not pool_for(config["accounts_dir"], trigger_auto=False).enable(uid):
        raise LingxiNotFound("account not found")
    invalidate_overview()
    return {"ok": True, "message": "已启用 %s" % uid}


def disable(config, uid, reason="manual disable"):
    if not pool_for(config["accounts_dir"], trigger_auto=False).disable(uid, reason):
        raise LingxiNotFound("account not found")
    invalidate_overview()
    return {"ok": True, "message": "已停用 %s" % uid}


def remove(config, uid):
    if not pool_for(config["accounts_dir"], trigger_auto=False).remove(uid):
        raise LingxiNotFound("account not found")
    invalidate_overview()
    return {"ok": True, "deleted": True, "message": "已删除 %s" % uid}


def clear_cooldown(config, uid):
    if not pool_for(config["accounts_dir"], trigger_auto=False).clear_cooldown(uid):
        raise LingxiNotFound("account not found")
    invalidate_overview()
    return {"ok": True, "message": "已清冷却 %s" % uid}


def set_note(config, uid, note):
    pool = pool_for(config["accounts_dir"], trigger_auto=False)
    if not pool.set_note(uid, note):
        raise LingxiNotFound("account not found")
    invalidate_overview()
    return {"ok": True, "uid": uid, "note": pool.get(uid).note}


def set_tasks_enabled(config, uid, enabled):
    pool = pool_for(config["accounts_dir"], trigger_auto=False)
    if not pool.set_tasks_enabled(uid, enabled):
        raise LingxiNotFound("account not found")
    invalidate_overview()
    return {"ok": True, "uid": uid, "tasks_enabled": bool(pool.get(uid).tasks_enabled)}


def refresh_credits(config):
    pool = pool_for(config["accounts_dir"], trigger_auto=False)
    targets = [a for a in list(pool.accounts) if not a.disabled]
    refreshed, errors = _refresh_accounts_parallel(targets, timeout=15.0, max_workers=5)
    invalidate_overview()
    return {
        "ok": not errors,
        "refreshed": refreshed,
        "errors": errors[:3],
        "message": "已刷新 %d 个灵犀账号的智点" % refreshed,
    }


def credits_detail(config, uid, refresh=True):
    """查询单个灵犀账号的完整智点批次与过期明细。"""
    pool = pool_for(config["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise LingxiNotFound("account not found")
    with acct._balance_lock:
        has_pkgs = bool(
            (isinstance(acct.info, dict) and (acct.info.get("credits") or {}).get("packages"))
            or (isinstance(acct.credits_cache, dict) and acct.credits_cache.get("packages"))
        )
    if refresh or not has_pkgs or acct.credits_snapshot() is None:
        try:
            fetch_balance(acct, timeout=15.0)
            pool.save_state()
            invalidate_overview()
        except LingxiAuthError as exc:
            pool.note_error(acct, str(exc), terminal=True)
            invalidate_overview()
            return {
                "ok": False,
                "uid": acct.uid,
                "nickname": acct.nickname,
                "realm": "cn",
                "service": "lingxi",
                "need_relogin": True,
                "error": str(exc)[:200],
                "credits": acct.credits_snapshot(),
            }
        except LingxiError as exc:
            snap = acct.credits_snapshot()
            if refresh or snap is None:
                return {
                    "ok": False,
                    "uid": acct.uid,
                    "nickname": acct.nickname,
                    "realm": "cn",
                    "service": "lingxi",
                    "error": str(exc)[:200],
                    "credits": snap,
                }
    return {
        "ok": True,
        "uid": acct.uid,
        "nickname": acct.nickname,
        "realm": "cn",
        "service": "lingxi",
        "credits": acct.credits_snapshot(),
    }


def test_account(config, uid):
    pool = pool_for(config["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise LingxiNotFound("account not found")
    started = time.time()
    deadline = started + 25.0
    try:
        mods = ensure_models(acct, force=True, timeout=15.0)
        model_ids = [str(m.get("id") or "") for m in mods if isinstance(m, dict) and m.get("id")]
        test_model = "deepseek-v4.1-flash"
        if model_ids and not any(m.lower() == test_model for m in model_ids):
            test_model = model_ids[0]
        stream, used_model = _client_chat(
            acct,
            {
                "model": test_model,
                "messages": [{"role": "user", "content": "hi"}],
                "stream": True,
                "_requested_max_tokens": 16,
                "_test_timeout": 25.0,
            },
        )
        reply_parts = []
        got_chunk = False
        try:
            for raw_chunk in stream:
                if time.time() > deadline:
                    raise LingxiUnavailable("灵犀测试对话超时（>25s）")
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
            raise LingxiUnavailable("灵犀测试对话未返回有效内容")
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
            cred = cache
        else:
            try:
                cred = fetch_balance(acct, timeout=10.0)
            except Exception:
                cred = cache or {}
        reply_preview = "".join(reply_parts).strip().replace("\n", " ")[:40]
        return {
            "ok": True,
            "uid": uid,
            "model": used_model,
            "models": len(mods),
            "credits": cred.get("remain") if isinstance(cred, dict) else None,
            "elapsed_ms": elapsed_ms,
            "reply": reply_preview,
            "message": "对话正常（%s，%dms）" % (used_model, elapsed_ms),
        }
    except LingxiAuthError as exc:
        pool.note_error(acct, str(exc), terminal=True)
        return {
            "ok": False,
            "uid": uid,
            "status": getattr(exc, "status", 401) or 401,
            "code": getattr(exc, "code", "") or "401",
            "message": "Cookie 已失效：%s" % str(exc)[:260],
        }
    except LingxiPermissionError as exc:
        pool.note_permission_denied(acct, str(exc), apply_cooldown=True)
        return {
            "ok": False,
            "uid": uid,
            "status": getattr(exc, "status", 403) or 403,
            "code": getattr(exc, "code", None) or "PermissionDenied",
            "message": ("对话失败（HTTP 403）：%s" % str(exc))[:300],
        }
    except LingxiError as exc:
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
    pool_for(accounts_dir, trigger_auto=False).apply_proxy_slots(slots)


def set_proxy_slot(config, uid, slot_id):
    pool = pool_for(config["accounts_dir"], trigger_auto=False)
    acct = pool.get(uid)
    if acct is None:
        raise LingxiNotFound("account not found")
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
    valid = {entry["id"] for entry in slots}
    pool = pool_for(accounts_dir, trigger_auto=False)
    changed = 0
    for acct in list(pool.accounts):
        if acct.proxy_slot and acct.proxy_slot not in valid:
            acct.proxy_slot = ""
            acct.auth.pop("proxySlot", None)
            acct.auth = save_auth(accounts_dir, acct.auth)
            changed += 1
    pool.apply_proxy_slots(slots)
    return changed


def _finish_checkin(acct, trigger, day, ok, message, already=False, credit=None):
    ts = ""
    try:
        import wb_activity
        nickname = (
            getattr(acct, "profile_name", "")
            or getattr(acct, "nickname", "")
            or str(getattr(acct, "uid", "") or "")[:8]
        )
        row = wb_activity.record(
            uid=getattr(acct, "uid", ""),
            nickname=nickname,
            realm="lingxi",
            task=wb_activity.TASK_CHECKIN,
            trigger=trigger or "unknown",
            ok=bool(ok),
            message=message or ("成功" if ok else "失败"),
        )
        if isinstance(row, dict):
            ts = str(row.get("ts") or "")
    except Exception:
        pass
    if not ts:
        ts = datetime.now().astimezone().isoformat(timespec="seconds")
    res = {"ok": bool(ok), "day": day, "ts": ts, "message": message}
    if already:
        res["already"] = True
    if credit is not None:
        res["credit"] = credit
    acct.checkin = res
    if acct.pool is not None:
        acct.pool.save_state()
    return {"uid": acct.uid, **res}


def _checkin_one(acct, trigger="manual"):
    now = time.time()
    today = _today_date_str(now)
    try:
        try:
            before_rem = fetch_balance(acct, timeout=15.0).get("remain")
        except LingxiAuthError:
            raise
        except LingxiError:
            before_rem = acct.known_remain()

        tasks_res = _account_json(acct, EP_TASKS, method="GET", timeout=15.0)
        tasks = ((tasks_res.get("data") or {}).get("tasks")) or []
        daily = next((t for t in tasks if isinstance(t, dict) and t.get("task_key") == "daily_check_in"), None)
        if daily is None:
            return _finish_checkin(acct, trigger, today, False, "未找到每日签到任务")
        status = str(daily.get("status") or "")
        if status == "claimed":
            return _finish_checkin(acct, trigger, today, True, "今日已签到", already=True)

        claim = _account_json(
            acct, (EP_CLAIM % "daily_check_in") + "?date=" + today,
            method="POST", body={}, timeout=15.0)
        r_val = str(claim.get("result") or "")
        if r_val and r_val.lower() != "ok":
            msg = _error_text(json.dumps(claim, ensure_ascii=False).encode("utf-8")) or r_val
            return _finish_checkin(acct, trigger, today, False, msg)
    except LingxiAuthError as exc:
        if acct.pool is not None:
            acct.pool.note_error(acct, str(exc), terminal=True)
        return _finish_checkin(acct, trigger, today, False, str(exc)[:200])
    except Exception as exc:
        return _finish_checkin(acct, trigger, today, False, str(exc)[:200])

    try:
        after_rem = fetch_balance(acct, timeout=15.0).get("remain")
    except LingxiError:
        after_rem = before_rem
    gained = None
    if before_rem is not None and after_rem is not None and after_rem >= before_rem:
        gained = round(after_rem - before_rem, 2)
    msg = ("签到成功 (+%s 智点)" % gained) if (gained and gained > 0) else "今日已签到"
    return _finish_checkin(acct, trigger, today, True, msg, credit=gained or 0)


def checkin(config, uid="", trigger="manual"):
    pool = pool_for(config["accounts_dir"], trigger_auto=False)
    uid = str(uid or "").strip()
    if uid:
        acct = pool.get(uid)
        if acct is None:
            raise LingxiNotFound("account not found")
        res = _checkin_one(acct, trigger=trigger)
        invalidate_overview()
        return res
    targets = [a for a in list(pool.accounts) if not a.disabled and getattr(a, "tasks_enabled", True)]
    results = []
    ok_count = 0
    for idx, acct in enumerate(targets):
        try:
            item = _checkin_one(acct, trigger=trigger)
        except Exception as exc:
            item = _finish_checkin(acct, trigger, _today_date_str(time.time()), False, str(exc)[:180])
        results.append(item)
        if item.get("ok"):
            ok_count += 1
        if idx + 1 < len(targets):
            time.sleep(0.3)
    invalidate_overview()
    return {
        "ok": True,
        "total": len(targets),
        "succeeded": ok_count,
        "results": results,
        "message": "已完成灵犀签到：%d/%d" % (ok_count, len(targets)),
    }


def keepalive(config, pace_seconds=0.3):
    """并发巡检灵犀账号登录态与余额（同步 profile 校验 401 并对账外部消耗）。"""
    pool = pool_for(config["accounts_dir"], trigger_auto=False)
    accounts = [a for a in list(pool.accounts) if not a.disabled]
    checked, errors = _refresh_accounts_parallel(
        accounts, timeout=10.0, max_workers=5, verify_profile=True)
    pool.save_state()
    invalidate_overview()
    return {
        "ok": True,
        "refreshed": checked,
        "errors": errors[:3],
        "message": "已巡检 %d 个灵犀账号（正常 %d 个）" % (len(accounts), checked),
    }


def export_accounts(config, uids=None, include_secrets=True):
    """导出灵犀账号为自描述 JSON 文档，支持全量、多选与单账号无损迁移。"""
    pool = pool_for(config["accounts_dir"], trigger_auto=False)
    wanted = None
    if uids is not None:
        wanted_list = [str(u).strip() for u in uids if str(u).strip()]
        known = {a.uid for a in list(pool.accounts)}
        missing = [u for u in wanted_list if u not in known]
        if missing:
            raise LingxiNotFound("no such account: %s" % ", ".join(missing[:5]))
        wanted = set(wanted_list)
    rows = []
    for acct in sorted(list(pool.accounts), key=lambda a: a.uid):
        if wanted is not None and acct.uid not in wanted:
            continue
        with acct._lock:
            row = {
                "user_id": acct.uid,
                "user_name": acct.nickname,
                "nickname": acct.nickname,
                "updated_at": int(acct.auth.get("updated_at") or int(time.time())),
                "is_plus": bool(acct.auth.get("is_plus")),
                "tasks_enabled": bool(acct.tasks_enabled),
            }
            if include_secrets:
                row["wps_sid"] = str(acct.auth.get("wps_sid") or "")
                branch = str(acct.auth.get("copilot_server_branch") or "").strip()
                if branch:
                    row["copilot_server_branch"] = branch
            loginmode = str(acct.auth.get("loginmode") or "").strip()
            if loginmode:
                row["loginmode"] = loginmode
            if acct.proxy_slot:
                row["proxySlot"] = acct.proxy_slot
            if acct.note:
                row["note"] = acct.note
            if acct.profile_name:
                row["profile_name"] = acct.profile_name
        rows.append(row)
    return {
        "format": EXPORT_FORMAT,
        "version": EXPORT_VERSION,
        "exportedAt": wb_time.iso_seconds(time.time()),
        "count": len(rows),
        "accounts": rows,
    }


def batch_action(config, action, uids):
    """对勾选的灵犀账号执行批量操作：启停 / 清冷却 / 删号 / 刷智点。"""
    act = str(action or "").strip().lower()
    allowed = ("enable", "disable", "clear-cooldown", "delete", "refresh-credits")
    if act not in allowed:
        raise LingxiBadRequest("不支持的批量操作：%s" % act)
    if not isinstance(uids, list):
        raise LingxiBadRequest("uids 必须是数组")
    targets = []
    seen = set()
    for raw in uids:
        u = str(raw or "").strip()
        if u and u not in seen:
            seen.add(u)
            targets.append(u)
    if not targets:
        raise LingxiBadRequest("请至少选择一个灵犀账号")

    pool = pool_for(config["accounts_dir"], trigger_auto=False)
    if act == "refresh-credits":
        accts = [pool.get(u) for u in targets]
        missing = [u for u, a in zip(targets, accts) if a is None]
        found = [a for a in accts if a is not None]
        refreshed, errors = _refresh_accounts_parallel(found, timeout=15.0, max_workers=5)
        invalidate_overview()
        return {
            "ok": not errors,
            "action": act,
            "affected": refreshed,
            "missing": missing,
            "errors": errors[:3],
            "message": "已刷新 %d 个灵犀账号智点" % refreshed,
        }

    op_map = {
        "enable": lambda u: pool.enable(u, save=False),
        "disable": lambda u: pool.disable(u, "batch disable", save=False),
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
        return [raw]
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
    """兼容裸 sid、整段 Cookie、flat JSON 与多域嵌套 Cookie 导出 JSON。"""
    if isinstance(item, str):
        pairs = parse_cookie_input(item)
        sid = pairs.get("wps_sid", "")
        if not sid:
            return None, "缺少 wps_sid"
        uid = pairs.get("uid") or ("lx-" + hashlib.sha256(sid.encode("utf-8")).hexdigest()[:12])
        auth = {
            "user_id": uid,
            "user_name": uid,
            "wps_sid": sid,
            "updated_at": int(time.time()),
        }
        if pairs.get("copilot_server_branch"):
            auth["copilot_server_branch"] = pairs["copilot_server_branch"]
        return auth, None

    if not isinstance(item, dict):
        return None, "不是合法的 JSON 对象或 Cookie 串"

    inner = item.get("lingxi") if isinstance(item.get("lingxi"), dict) else None
    src = inner if inner is not None else item
    nested_cookies = _pick_nested_cookies(src.get("cookies") or item.get("cookies"))

    cookie_raw = str(
        src.get("cookie") or src.get("raw") or src.get("wps_sid")
        or item.get("cookie") or item.get("raw") or item.get("wps_sid") or ""
    ).strip()
    pairs = parse_cookie_input(cookie_raw) if cookie_raw else {}

    sid = _clean_cookie_val(pairs.get("wps_sid") or nested_cookies.get("wps_sid") or "")
    if not sid:
        return None, "缺少 wps_sid Cookie"

    raw_uid = (
        src.get("user_id") or src.get("uid") or src.get("wps_userid")
        or item.get("user_id") or item.get("uid") or item.get("wps_userid")
        or pairs.get("uid") or nested_cookies.get("uid")
    )
    uid = _clean_cookie_val(raw_uid) if raw_uid not in (None, "") else ""
    if not uid:
        uid = "lx-" + hashlib.sha256(sid.encode("utf-8")).hexdigest()[:12]

    nickname = str(
        item.get("nickname") or item.get("account_name") or item.get("user_name")
        or src.get("nickname") or src.get("user_name")
        or uid
    ).strip() or uid

    auth = {
        "user_id": uid,
        "user_name": nickname,
        "wps_sid": sid,
        "updated_at": int(time.time()),
    }
    branch = _clean_cookie_val(
        src.get("copilot_server_branch") or item.get("copilot_server_branch")
        or pairs.get("copilot_server_branch") or nested_cookies.get("copilot_server_branch") or ""
    )
    if branch:
        auth["copilot_server_branch"] = branch
    if "is_plus" in item or "is_plus" in src:
        auth["is_plus"] = bool(src.get("is_plus") if "is_plus" in src else item.get("is_plus"))
    loginmode = str(src.get("loginmode") or item.get("loginmode") or "").strip()
    if loginmode:
        auth["loginmode"] = loginmode[:64]
    proxy_slot = str(item.get("proxySlot") or src.get("proxySlot") or "").strip()
    if proxy_slot:
        auth["proxySlot"] = proxy_slot
    return auth, None


def _extract_import_meta(item):
    if not isinstance(item, dict):
        return None, None, None
    inner = item.get("lingxi") if isinstance(item.get("lingxi"), dict) else None
    src = inner if inner is not None else item
    note = None
    if "note" in item or "note" in src:
        raw_note = item.get("note") if "note" in item else src.get("note")
        note = str(raw_note or "").strip()[:200]
    tasks_enabled = None
    if "tasks_enabled" in item or "tasks_enabled" in src:
        raw_tasks = item.get("tasks_enabled") if "tasks_enabled" in item else src.get("tasks_enabled")
        tasks_enabled = bool(raw_tasks)
    profile_name = None
    if "profile_name" in item or "profile_name" in src:
        raw_pname = item.get("profile_name") if "profile_name" in item else src.get("profile_name")
        profile_name = str(raw_pname or "").strip()[:120]
    return note, tasks_enabled, profile_name


def import_accounts(config, raw_entries, dry_run=False, overwrite=False, refresh=False):
    entries = _extract_import_entries(raw_entries)
    pool = pool_for(config["accounts_dir"], trigger_auto=False)
    added = []
    updated = []
    skipped = []
    invalid = []
    changed_accts = []
    seen_uids = set()

    for idx, item in enumerate(entries):
        auth, err = _normalize_import_item(item)
        if err:
            raw_uid = str(item.get("uid") or item.get("user_id") or "") if isinstance(item, dict) else ""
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
        note_meta, tasks_meta, pname_meta = _extract_import_meta(item)
        if not dry_run:
            with _account_file_lock(pool.accounts_dir, uid):
                if existing is not None and not auth.get("proxySlot") and existing.proxy_slot:
                    auth["proxySlot"] = existing.proxy_slot
                saved = save_auth(pool.accounts_dir, auth)
                acct_obj = pool.add(
                    saved, note=note_meta, tasks_enabled=tasks_meta,
                    profile_name=pname_meta,
                )
                changed_accts.append(acct_obj)
        if existing is not None:
            updated.append(row_info)
        else:
            added.append(row_info)

    if not dry_run and (added or updated):
        invalidate_overview()
        if refresh and changed_accts:
            _trigger_overview_refresh(pool, changed_accts)
    return {
        "ok": True,
        "dry_run": bool(dry_run),
        "total": len(entries),
        "added": added,
        "updated": updated,
        "skipped": skipped,
        "invalid": invalid,
    }

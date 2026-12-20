"""Reusable core-pool scheduling engine with pluggable account & concurrency policies.

Architecture (Composition + Strategy Pattern with Default Base Implementations):
  - DefaultPoolPolicy: sensible default account health / ranking / concurrency hooks.
    Any realm works out of the box and only overrides vendor-specific rules
    (e.g., Mistral dual Vibe/Studio buckets & 3-state served_models ranking).
  - ConcurrencyPolicy: pluggable saturation & eviction strategies:
      * OverflowEvictConcurrencyPolicy (default):
          1. Renew existing sticky session if its account has free concurrency.
          2. Bind to a core account with free concurrency AND free session slot.
          3. When core is full (concurrency OR sessions), pull up standby accounts
             outside the core pool (enforcing the same concurrency & session limits).
          4. When ALL healthy accounts (core + standby) are full:
             - If no account has free concurrency (in_flight >= max_concurrent everywhere):
               raise PoolBusyError (HTTP 520).
             - Otherwise, evict ONE idle (non-in-flight) session on demand across
               concurrency-free accounts:
                 Level 1: smallest prompt_tokens < evict_small_tokens (default 10k)
                 Level 2: longest idle >= evict_idle_seconds (default 600s / 10 min)
                 Fallback: raise PoolBusyError (HTTP 520, "号池满载，请稍后重试").
      * SoftCapConcurrencyPolicy: legacy soft-cap ordering with standby overflow.
  - CorePoolScheduler: thread-safe engine owning core-slot maintenance, atomic
    concurrency acquisition, session metadata (prompt_tokens + last_active), and
    Redis-compatible state export/restore.

Lock hierarchy (strict DAG — zero deadlock):
  scheduler._lock (shared with pool._lock when passed in)
    -> affinity._lock
      -> account._lock (leaf)
"""

from collections import deque
import math
import threading
import time

try:
    import wb_time
except Exception:  # pragma: no cover - standalone fallback
    wb_time = None


DEFAULT_EVICT_SMALL_TOKENS = 10000
DEFAULT_EVICT_IDLE_SECONDS = 600.0
DEFAULT_FULL_POOL_AFFINITY_TTL = 7200
MAX_DROP_HISTORY = 50


def _iso_now(now=None):
    ts = time.time() if now is None else float(now)
    if wb_time is not None and hasattr(wb_time, "iso_seconds"):
        return wb_time.iso_seconds(ts)
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(ts))


class PoolScheduleError(Exception):
    """Base scheduling error raised by CorePoolScheduler."""

    def __init__(self, message, status=503, code="pool_error", retry_after=None, reason=""):
        super().__init__(str(message))
        self.status = int(status)
        self.code = str(code or "pool_error")
        self.retry_after = retry_after
        self.reason = str(reason or "")


class PoolUnavailableError(PoolScheduleError):
    """No enabled/available accounts exist in the pool."""

    def __init__(self, message, status=503, code="unavailable", reason=""):
        super().__init__(message, status=status, code=code, reason=reason)


class PoolRateLimitError(PoolScheduleError):
    """All enabled accounts are currently cooling down."""

    def __init__(self, message, status=429, retry_after=None, code="rate_limit", reason="all_cooled"):
        super().__init__(message, status=status, code=code, retry_after=retry_after, reason=reason)


class PoolQuotaError(PoolScheduleError):
    """All eligible accounts' billing buckets are exhausted or cooled."""

    def __init__(self, message, status=429, code="quota_exhausted", reason="all_buckets_exhausted"):
        super().__init__(message, status=status, code=code, reason=reason)


class PoolBusyError(PoolScheduleError):
    """All healthy accounts are saturated and no session qualifies for eviction (HTTP 520)."""

    def __init__(self, message="号池满载，请稍后重试", status=520, code="pool_busy", reason="pool_full"):
        super().__init__(message, status=status, code=code, reason=reason)


def _safe_int(val, default, lo, hi=None):
    if val is None or val == "":
        n = int(default)
    else:
        try:
            n = int(val)
        except (TypeError, ValueError):
            n = int(default)
    if n < lo:
        n = lo
    if hi is not None and n > hi:
        n = hi
    return n


def _safe_float(val, default, lo, hi=None):
    if val is None or val == "":
        n = float(default)
    else:
        try:
            n = float(val)
        except (TypeError, ValueError):
            n = float(default)
    if not math.isfinite(n):
        n = float(default)
    if n < lo:
        n = lo
    if hi is not None and n > hi:
        n = hi
    return n


class PoolConfig:
    """Normalized scheduling parameters for CorePoolScheduler."""

    __slots__ = (
        "core_pool_size",
        "core_max_sessions",
        "core_session_ttl_seconds",
        "max_concurrent",
        "evict_small_tokens",
        "evict_idle_seconds",
    )

    def __init__(
        self,
        core_pool_size=0,
        core_max_sessions=15,
        core_session_ttl_minutes=30,
        max_concurrent=5,
        evict_small_tokens=DEFAULT_EVICT_SMALL_TOKENS,
        evict_idle_minutes=10,
    ):
        self.core_pool_size = _safe_int(core_pool_size, 0, 0)
        self.core_max_sessions = _safe_int(core_max_sessions, 15, 1)
        self.core_session_ttl_seconds = _safe_int(core_session_ttl_minutes, 30, 1) * 60
        self.max_concurrent = _safe_int(max_concurrent, 5, 1)
        self.evict_small_tokens = _safe_int(evict_small_tokens, DEFAULT_EVICT_SMALL_TOKENS, 0)
        self.evict_idle_seconds = _safe_float(evict_idle_minutes, 10.0, 0.0) * 60.0


class DefaultPoolPolicy:
    """Default account-level strategy hooks. Subclass to customize realm-specific rules."""

    def account_uid(self, acct):
        return str(getattr(acct, "uid", "") or "")

    def account_disabled(self, acct):
        return bool(getattr(acct, "disabled", False))

    def account_cool_until(self, acct):
        return float(getattr(acct, "cool_until", 0.0) or 0.0)

    def account_priority(self, acct):
        return int(getattr(acct, "priority", 100) or 0)

    def account_in_flight(self, acct):
        val = getattr(acct, "in_flight", None)
        if val is None:
            val = getattr(acct, "active_concurrent", 0)
        return int(val or 0)

    def account_last_used(self, acct):
        val = getattr(acct, "last_used_monotonic", None)
        if val is None:
            val = getattr(acct, "last_used", 0.0)
        return float(val or 0.0)

    def bucket_priority_order(self, cfg=None):
        """Per-account preference order of buckets (first available bucket wins for an account)."""
        return ("default",)

    def prefer_bucket_globally(self, cfg=None):
        """Whether bucket rank overrides cross-account load balance & sticky affinity.

        True (default): any account on an earlier bucket (e.g. vibe) outranks accounts on
        later buckets (e.g. api). False: each account still picks its own highest-priority
        bucket first via ``bucket_priority_order``, while accounts on different active buckets
        participate equally in pool-wide scheduling, sticky renew, and eviction.
        """
        return True

    def buckets_for(self, acct, cfg=None):
        """Ordered buckets supported by *acct*."""
        return ("default",)

    def bucket_available(self, acct, bucket, now, cfg=None, ignore_exhausted=False):
        """Return True if *acct* can currently serve *bucket*."""
        return bucket in self.buckets_for(acct, cfg=cfg)

    def available_buckets(self, acct, now, cfg=None, exclude_pairs=None, skip_buckets=None, ignore_exhausted=False):
        uid = self.account_uid(acct)
        excl = exclude_pairs or ()
        skips = skip_buckets or ()
        out = []
        for bucket in self.buckets_for(acct, cfg=cfg):
            if bucket in skips or (uid, bucket) in excl:
                continue
            if self.bucket_available(acct, bucket, now, cfg=cfg, ignore_exhausted=ignore_exhausted):
                out.append(bucket)
        return out

    def is_eligible_for_core(self, acct, now, cfg=None, ignore_exhausted=False):
        """Return True if *acct* may hold or be promoted into a core slot."""
        if self.account_disabled(acct) or self.account_cool_until(acct) > now:
            return False
        return bool(self.available_buckets(acct, now, cfg=cfg, ignore_exhausted=ignore_exhausted))

    def core_promotion_sort_key(self, acct, cfg=None, now=None):
        """Sort key for promoting standby accounts into core slots (smaller wins)."""
        return (-self.account_priority(acct), self.account_uid(acct))

    def supports_model(self, acct, model):
        """Return False only when *acct* is known to reject *model*."""
        return True

    def model_match_rank(self, acct, model):
        """Three-state rank: 0=explicitly served, 1=unsynced/unknown, 2=explicitly missing."""
        return 0

    def rank_key(self, acct, bucket, model=None, max_concurrent=5, cfg=None):
        """Ordering key within a candidate tier (smaller wins)."""
        in_flight = self.account_in_flight(acct)
        over_cap = 1 if in_flight >= max(1, int(max_concurrent or 1)) else 0
        return (
            self.model_match_rank(acct, model),
            over_cap,
            -self.account_priority(acct),
            in_flight,
            self.account_last_used(acct),
        )

    def try_acquire_concurrency(self, acct, max_concurrent, hard_cap=True):
        """Atomically acquire one concurrency slot on *acct* (leaf lock only)."""
        cap = max(1, int(max_concurrent or 1))
        lock = getattr(acct, "_lock", None)
        if lock is not None:
            with lock:
                cur = self.account_in_flight(acct)
                if hard_cap and cur >= cap:
                    return False
                if hasattr(acct, "in_flight"):
                    acct.in_flight = cur + 1
                else:
                    acct.active_concurrent = cur + 1
                if hasattr(acct, "last_used_monotonic"):
                    acct.last_used_monotonic = time.monotonic()
                return True
        cur = self.account_in_flight(acct)
        if hard_cap and cur >= cap:
            return False
        if hasattr(acct, "in_flight"):
            acct.in_flight = cur + 1
        else:
            acct.active_concurrent = cur + 1
        if hasattr(acct, "last_used_monotonic"):
            acct.last_used_monotonic = time.monotonic()
        return True

    def release_concurrency(self, acct):
        """Release one concurrency slot on *acct* (leaf lock only)."""
        lock = getattr(acct, "_lock", None)
        if lock is not None:
            with lock:
                cur = self.account_in_flight(acct)
                new_val = max(0, cur - 1)
                if hasattr(acct, "in_flight"):
                    acct.in_flight = new_val
                else:
                    acct.active_concurrent = new_val
            return
        cur = self.account_in_flight(acct)
        new_val = max(0, cur - 1)
        if hasattr(acct, "in_flight"):
            acct.in_flight = new_val
        else:
            acct.active_concurrent = new_val


class ConcurrencyPolicy:
    """Base strategy controlling concurrency cap, standby overflow, and session eviction."""

    name = "base"
    hard_cap = True
    allow_standby_overflow = True

    def pick_eviction_victim(
        self,
        eligible_uid_set,
        bindings,
        session_meta,
        inflight_set,
        current_session_key,
        now,
        affinity_ttl,
        small_tokens_threshold,
        idle_seconds_threshold,
    ):
        """Return (victim_session_key, victim_uid, reason) or None."""
        return None


class OverflowEvictConcurrencyPolicy(ConcurrencyPolicy):
    """Hard concurrency + standby scale-out + 2-tier on-demand eviction (<10k -> >=10m idle) -> 520."""

    name = "overflow_evict"
    hard_cap = True
    allow_standby_overflow = True

    def pick_eviction_victim(
        self,
        eligible_uid_set,
        bindings,
        session_meta,
        inflight_set,
        current_session_key,
        now,
        affinity_ttl,
        small_tokens_threshold,
        idle_seconds_threshold,
    ):
        if not eligible_uid_set:
            return None

        small_victim = None   # (tokens, last_active, exp, key, uid)
        idle_victim = None    # (last_active, exp, key, uid)

        for key, entries in bindings.items():
            if not key or key == current_session_key or key in inflight_set:
                continue
            if not entries or entries[0][1] <= now:
                continue
            uid, exp = entries[0]
            if uid not in eligible_uid_set:
                continue

            meta = session_meta.get(key)
            if isinstance(meta, dict):
                tokens = meta.get("tokens")
                last_active = float(meta.get("last_active") or (exp - affinity_ttl))
            else:
                # Unknown token count (e.g. restored from Redis without meta):
                # protect from <10k eviction so big sessions aren't falsely kicked,
                # while still allowing Level-2 idle eviction based on inferred last_active.
                tokens = None
                last_active = float(exp - affinity_ttl)

            # Level 1: sessions whose prompt_tokens < small_tokens_threshold (default 10k)
            if tokens is not None and small_tokens_threshold > 0 and tokens < small_tokens_threshold:
                cand = (int(tokens), last_active, exp, key, uid)
                if small_victim is None or cand[:3] < small_victim[:3]:
                    small_victim = cand

            # Level 2: sessions idle for >= idle_seconds_threshold (default 10 min; 0 disables Level-2 eviction)
            idle_for = now - last_active
            if idle_seconds_threshold > 0 and idle_for >= idle_seconds_threshold:
                cand = (last_active, exp, key, uid)
                if idle_victim is None or cand[:2] < idle_victim[:2]:
                    idle_victim = cand

        if small_victim is not None:
            return (small_victim[3], small_victim[4], "small_tokens")
        if idle_victim is not None:
            return (idle_victim[2], idle_victim[3], "idle_timeout")
        return None


class SoftCapConcurrencyPolicy(ConcurrencyPolicy):
    """Legacy soft-cap mode: never raises 520 on saturation; falls back to soonest-expiring eviction."""

    name = "soft_cap"
    hard_cap = False
    allow_standby_overflow = True

    def pick_eviction_victim(
        self,
        eligible_uid_set,
        bindings,
        session_meta,
        inflight_set,
        current_session_key,
        now,
        affinity_ttl,
        small_tokens_threshold,
        idle_seconds_threshold,
    ):
        victim = None  # (exp, key, uid)
        for key, entries in bindings.items():
            if not key or key == current_session_key or key in inflight_set:
                continue
            if not entries or entries[0][1] <= now:
                continue
            uid, exp = entries[0]
            if uid not in eligible_uid_set:
                continue
            cand = (exp, key, uid)
            if victim is None or cand[0] < victim[0]:
                victim = cand
        if victim is None:
            return None
        return (victim[1], victim[2], "lru_expiry")


_ESTIMATE_DICT_KEYS = frozenset((
    "content",
    "text",
    "arguments",
    "name",
    "description",
    "parameters",
    "function",
    "tool_calls",
    "properties",
    "items",
    "input_schema",
    "inputSchema",
    "schema",
    "reasoning_content",
    "reasoning",
))
_ESTIMATE_MAX_DEPTH = 10
_ESTIMATE_MAX_NODES = 4096


def estimate_chat_prompt_tokens(chat_body):
    """Fast bounded-CPU heuristic token estimate for initial Turn-1 session classification.

    Covers messages, reasoning, tool_calls, and OpenAI/Anthropic tool schemas.
    Overwritten with exact upstream usage.prompt_tokens once the stream completes.
    """
    if not isinstance(chat_body, dict):
        return 0
    total_bytes = 0
    visited = 0

    def _accumulate(obj, depth=0):
        nonlocal total_bytes, visited
        if depth > _ESTIMATE_MAX_DEPTH or obj is None or visited >= _ESTIMATE_MAX_NODES:
            return
        visited += 1
        if isinstance(obj, str):
            total_bytes += len(obj.encode("utf-8", errors="ignore"))
        elif isinstance(obj, list):
            for item in obj:
                if visited >= _ESTIMATE_MAX_NODES:
                    break
                _accumulate(item, depth + 1)
        elif isinstance(obj, dict):
            # Skip base64 image blobs so they don't distort text token estimate wildly;
            # count each image roughly as ~1k tokens (~3500 bytes equivalent).
            if obj.get("type") == "image_url" or "image_url" in obj:
                total_bytes += 3500
                return
            for k, v in obj.items():
                if visited >= _ESTIMATE_MAX_NODES:
                    break
                if k in _ESTIMATE_DICT_KEYS:
                    _accumulate(v, depth + 1)
                elif isinstance(v, dict) and depth >= 3:
                    # Traverse nested JSON Schema property maps (e.g. properties.<arg_name>.description)
                    _accumulate(v, depth + 1)

    _accumulate(chat_body.get("messages"))
    _accumulate(chat_body.get("tools"))
    if total_bytes <= 0:
        return 0
    # ~3.5 UTF-8 bytes per token fits both English (~4B/tok) and Chinese (~2-3B/tok) well.
    return max(1, int(total_bytes / 3.5))


class CorePoolScheduler:
    """Unified core-pool, concurrency, session-affinity, and overflow/eviction engine."""

    def __init__(
        self,
        affinity,
        policy=None,
        concurrency_policy=None,
        config=None,
        lock=None,
    ):
        self.affinity = affinity
        self.policy = policy if policy is not None else DefaultPoolPolicy()
        self.concurrency_policy = (
            concurrency_policy if concurrency_policy is not None else OverflowEvictConcurrencyPolicy()
        )
        self._lock = lock if lock is not None else threading.RLock()
        self._config = config if isinstance(config, PoolConfig) else PoolConfig()

        # Core working-set slots (keyed by slot group, default "default")
        self._core_slots = {}
        self._core_dirty = False
        self._core_promotions = 0
        self._core_evictions = 0
        self._overflow_picks = 0
        self._evicted_small = 0
        self._evicted_idle = 0
        self._busy_520 = 0
        self._core_drops = deque(maxlen=MAX_DROP_HISTORY)

        # Lightweight session metadata: {session_key: {"tokens": int|None, "last_active": float, "exact": bool}}
        self._session_meta = {}

    @property
    def core_size(self):
        with self._lock:
            return int(self._config.core_pool_size)

    @property
    def core_max_sessions(self):
        with self._lock:
            return int(self._config.core_max_sessions)

    @property
    def core_ttl_seconds(self):
        with self._lock:
            return int(self._config.core_session_ttl_seconds)

    def apply_config(self, config, inflight_keys=None):
        """Apply updated PoolConfig; updates affinity TTL, clamps/trims bindings, and resets core slots when size==0."""
        if not isinstance(config, PoolConfig):
            raise TypeError("config must be a PoolConfig instance")
        expected_ttl = (
            DEFAULT_FULL_POOL_AFFINITY_TTL
            if config.core_pool_size <= 0
            else config.core_session_ttl_seconds
        )
        with self._lock:
            prev = self._config
            prev_ttl = getattr(self.affinity, "ttl", None)
            changed = (
                prev.core_pool_size != config.core_pool_size
                or prev.core_max_sessions != config.core_max_sessions
                or prev.core_session_ttl_seconds != config.core_session_ttl_seconds
            )
            self._config = config
            if prev_ttl != expected_ttl and hasattr(self.affinity, "set_ttl"):
                self.affinity.set_ttl(expected_ttl)
            if config.core_pool_size <= 0:
                had_slots = bool(self._core_slots)
                self._core_slots.clear()
                if had_slots or changed:
                    self._core_dirty = True
            elif changed:
                self._core_dirty = True
            if changed or (prev_ttl is not None and prev_ttl != expected_ttl):
                self._reconcile_bindings_locked(inflight_keys=inflight_keys)

    def _reconcile_bindings_locked(self, now=None, clamp_ttl=True, enforce_max_sessions=True, inflight_keys=None):
        """Clamp existing binding expiries to current TTL and trim excess per-account primary sessions.

        Must be called with self._lock held and WITHOUT self.affinity._lock held.
        - Preserves pre-clamp original expiry timestamps for trim ordering so legacy snapshots without
          session_meta still retain the freshest sessions instead of degrading to lexical key order.
        - Protects active in-flight sessions from being trimmed during live config changes.
        - Sanitizes NaN/Inf expiries and enforces monotonic history expiry (live[i].exp <= live[0].exp).
        """
        ts = time.time() if now is None else float(now)
        aff_ttl = float(getattr(self.affinity, "ttl", 1800) or 1800)
        max_exp = ts + aff_ttl
        core_size = int(self._config.core_pool_size)
        max_sessions = int(self._config.core_max_sessions)
        small_tok_th = int(self._config.evict_small_tokens)
        inflight_set = self._unpack_inflight(inflight_keys) if inflight_keys is not None else set()

        clamped = 0
        trimmed = 0
        changed = False
        with self.affinity._lock:
            bindings = self.affinity.bindings
            by_uid = {}
            for key, entries in list(bindings.items()):
                if not entries:
                    bindings.pop(key, None)
                    changed = True
                    continue
                live = []
                orig_prim_exp = None
                for item in entries:
                    if not isinstance(item, (list, tuple)) or len(item) != 2:
                        changed = True
                        continue
                    uid, raw_exp = item[0], item[1]
                    try:
                        exp = float(raw_exp)
                    except (TypeError, ValueError):
                        changed = True
                        continue
                    if not math.isfinite(exp) or exp <= ts:
                        changed = True
                        continue
                    if orig_prim_exp is None:
                        orig_prim_exp = exp
                    if clamp_ttl and exp > max_exp:
                        exp = max_exp
                        clamped += 1
                        changed = True
                    # Keep fallback history expiry <= primary expiry so history never outlives primary
                    if live and exp > live[0][1]:
                        exp = live[0][1]
                        changed = True
                    live.append((uid, exp))
                if not live:
                    bindings.pop(key, None)
                    changed = True
                    continue
                if len(live) != len(entries) or live != entries:
                    bindings[key] = live
                prim_uid = live[0][0]
                by_uid.setdefault(prim_uid, []).append((key, orig_prim_exp))

            if enforce_max_sessions and core_size > 0 and max_sessions > 0:
                for uid, items in by_uid.items():
                    if len(items) <= max_sessions:
                        continue
                    excess = len(items) - max_sessions

                    def _trim_sort_key(item):
                        k, orig_exp = item
                        meta = self._session_meta.get(k)
                        inferred_la = float(orig_exp - aff_ttl)
                        if isinstance(meta, dict):
                            toks = meta.get("tokens")
                            raw_la = meta.get("last_active")
                            try:
                                la = float(raw_la) if raw_la is not None else inferred_la
                                if not math.isfinite(la) or la <= 0.0:
                                    la = inferred_la
                            except (TypeError, ValueError):
                                la = inferred_la
                        else:
                            toks = None
                            la = inferred_la
                        is_inflight = 1 if k in inflight_set else 0
                        is_small = 0 if (toks is not None and small_tok_th > 0 and toks < small_tok_th) else 1
                        return (is_inflight, is_small, int(toks) if is_small == 0 else 0, la, orig_exp, k)

                    items.sort(key=_trim_sort_key)
                    for victim_key, _ in items:
                        if excess <= 0:
                            break
                        if victim_key in inflight_set:
                            # Never forcibly trim an actively streaming in-flight session
                            continue
                        bindings.pop(victim_key, None)
                        self._session_meta.pop(victim_key, None)
                        trimmed += 1
                        excess -= 1
                        changed = True

            if changed:
                self.affinity._dirty = True

        if changed:
            self._core_dirty = True
            self._prune_session_meta_locked(now=ts)
        return {"clamped": clamped, "trimmed": trimmed}

    def mark_dirty(self):
        with self._lock:
            self._core_dirty = True
        if hasattr(self.affinity, "mark_dirty"):
            self.affinity.mark_dirty()

    def prune_account(self, uid, reason="prune"):
        uid = str(uid or "").strip()
        if not uid:
            return
        with self._lock:
            for slot_key, uids in list(self._core_slots.items()):
                if uid in uids:
                    self._core_slots[slot_key] = [u for u in uids if u != uid]
                    self._core_evictions += 1
                    self._core_drops.append({
                        "at": _iso_now(),
                        "kind": reason or "prune",
                        "detail": uid[:40],
                    })
                    self._core_dirty = True
            self._drop_affinity_uid_locked(uid)
            self._prune_session_meta_locked()

    def _drop_affinity_uid_locked(self, uid):
        """Remove all SessionAffinity bindings referencing *uid* (keeps lock hierarchy)."""
        if hasattr(self.affinity, "drop_uid"):
            try:
                self.affinity.drop_uid(uid)
                return
            except Exception:
                pass
        lock = getattr(self.affinity, "_lock", None)
        bindings = getattr(self.affinity, "bindings", None)
        if lock is None or not isinstance(bindings, dict):
            return
        with lock:
            changed = False
            for sk, entries in list(bindings.items()):
                if not isinstance(entries, list):
                    continue
                filtered = [item for item in entries if item and item[0] != uid]
                if len(filtered) != len(entries):
                    changed = True
                    if filtered:
                        bindings[sk] = filtered
                    else:
                        bindings.pop(sk, None)
            if changed:
                self.affinity._dirty = True

    def _prune_session_meta_locked(self, now=None):
        """Drop session_meta keys that are missing or expired in affinity.bindings.

        Must be called with self._lock held and WITHOUT self.affinity._lock held.
        """
        if not self._session_meta:
            return
        ts = time.time() if now is None else float(now)
        with self.affinity._lock:
            live_keys = {
                k for k, v in self.affinity.bindings.items()
                if v and v[0][1] > ts
            }
        stale = [k for k in self._session_meta if k not in live_keys]
        for k in stale:
            self._session_meta.pop(k, None)

    def _meta_prune_threshold(self):
        return max(256, int(getattr(self.affinity, "max_entries", 5000)) // 2)

    def record_session_usage(self, session_key, prompt_tokens=None, now=None, exact=True):
        """Record exact or estimated prompt_tokens & last_active for *session_key*."""
        if not session_key:
            return
        ts = time.time() if now is None else float(now)
        with self._lock:
            cur = self._session_meta.get(session_key)
            prev_toks = cur.get("tokens") if isinstance(cur, dict) else None
            prev_exact = bool(cur.get("exact", False)) if isinstance(cur, dict) else False
            dirty = False
            if prompt_tokens is None:
                if cur is None:
                    self._session_meta[session_key] = {"tokens": None, "last_active": ts, "exact": False}
                else:
                    cur["last_active"] = max(float(cur.get("last_active") or 0.0), ts)
            else:
                toks = max(0, int(prompt_tokens))
                prev_ts = float(cur.get("last_active") or 0.0) if isinstance(cur, dict) else 0.0
                small_th = int(self._config.evict_small_tokens)
                idle_th = float(self._config.evict_idle_seconds)
                protect_window = idle_th if idle_th > 0 else 600.0
                if (
                    exact
                    and prev_exact
                    and prev_toks is not None
                    and small_th > 0
                    and prev_toks >= small_th
                    and toks < small_th
                    and (ts - prev_ts) < protect_window
                ):
                    # Defense-in-depth: a transient tiny helper sharing the same explicit
                    # session_key must not immediately downgrade a recently warm >=small_th
                    # session below the Level-1 eviction threshold.
                    cur["last_active"] = max(prev_ts, ts)
                elif exact or cur is None or cur.get("tokens") is None:
                    new_exact = bool(exact)
                    self._session_meta[session_key] = {"tokens": toks, "last_active": ts, "exact": new_exact}
                    if prev_toks != toks or (new_exact and not prev_exact):
                        dirty = True
                else:
                    # Estimated update on an existing session: upgrade if growing, don't downgrade exact value
                    new_toks = max(int(prev_toks or 0), toks) if prev_exact else toks
                    cur["tokens"] = new_toks
                    cur["last_active"] = max(float(cur.get("last_active") or 0.0), ts)
                    if prev_toks != new_toks:
                        dirty = True
            if dirty:
                self._core_dirty = True
            if len(self._session_meta) > self._meta_prune_threshold():
                self._prune_session_meta_locked(now=ts)

    def bind_session(self, session_key, uid, now=None, tokens=None, exact=False):
        """Bind *session_key* -> *uid* in SessionAffinity and update session metadata."""
        if not session_key or not uid:
            return
        ts = time.time() if now is None else float(now)
        with self._lock:
            with self.affinity._lock:
                self._commit_binding_locked(session_key, uid, ts)
            self._update_meta_locked(session_key, ts, tokens=tokens, exact=exact)

    def refresh_if_bound(self, session_key, uid, now=None, tokens=None, exact=False):
        """Safely renew session TTL/metadata on *uid* without ever exceeding core_max_sessions.

        - If *session_key* is already bound to *uid*: slides TTL and refreshes metadata.
        - If core_pool_size <= 0: binds freely (full-pool mode).
        - If core_pool_size > 0 and *session_key* already has a different live primary:
          does NOT hijack the existing primary (protects temporary concurrency spillover).
        - If core_pool_size > 0, unbound, and *uid* has < core_max_sessions: binds cleanly.
        - If core_pool_size > 0 and *uid* is already at/above core_max_sessions: does NOT add
          an over-cap binding (prevents post-request note_success from breaching max_sessions).
        """
        if not session_key or not uid:
            return False
        ts = time.time() if now is None else float(now)
        with self._lock:
            core_size = int(self._config.core_pool_size)
            max_sessions = int(self._config.core_max_sessions)
            committed = False
            with self.affinity._lock:
                live = self.affinity._live(session_key, ts)
                already_primary = bool(live and live[0][0] == uid)
                other_primary = bool(live and live[0][0] != uid)
                if already_primary or core_size <= 0 or max_sessions <= 0:
                    self._commit_binding_locked(session_key, uid, ts)
                    committed = True
                elif not other_primary:
                    live_cnt = self.affinity._primary_counts_locked({uid}, now=ts).get(uid, 0)
                    if live_cnt < max_sessions:
                        self._commit_binding_locked(session_key, uid, ts)
                        committed = True
            if committed:
                self._update_meta_locked(session_key, ts, tokens=tokens, exact=exact)
            return committed

    def account_session_stats(self, uids=None, now=None):
        """Return per-account live session telemetry: active_sessions, soonest_expiry, small_sessions."""
        ts = time.time() if now is None else float(now)
        uid_set = {str(u) for u in uids if u} if uids is not None else None
        out = {}
        if uid_set is not None:
            for u in uid_set:
                out[u] = {"active_sessions": 0, "soonest_expiry": None, "small_sessions": 0}
        with self._lock:
            small_tok_th = int(self._config.evict_small_tokens)
            with self.affinity._lock:
                for key, entries in self.affinity.bindings.items():
                    if not entries:
                        continue
                    uid, raw_exp = entries[0]
                    try:
                        exp = float(raw_exp)
                    except (TypeError, ValueError):
                        continue
                    if not math.isfinite(exp) or exp <= ts:
                        continue
                    if uid_set is not None and uid not in uid_set:
                        continue
                    rec = out.get(uid)
                    if rec is None:
                        rec = {"active_sessions": 0, "soonest_expiry": None, "small_sessions": 0}
                        out[uid] = rec
                    rec["active_sessions"] += 1
                    rem = max(0, int(exp - ts))
                    if rec["soonest_expiry"] is None or rem < rec["soonest_expiry"]:
                        rec["soonest_expiry"] = rem
                    meta = self._session_meta.get(key)
                    if (
                        isinstance(meta, dict)
                        and meta.get("tokens") is not None
                        and small_tok_th > 0
                        and int(meta["tokens"]) < small_tok_th
                    ):
                        rec["small_sessions"] += 1
        return out

    def replace_session_key(self, old_key, new_key, uid):
        """Atomically migrate Turn-1 session key & metadata to Turn-2 key without double-counting leases."""
        if not old_key or not new_key or old_key == new_key or not uid:
            return False
        with self._lock:
            replace = getattr(self.affinity, "replace_key", None)
            if callable(replace):
                migrated = bool(replace(old_key, new_key, uid))
            else:
                with self.affinity._lock:
                    self._commit_binding_locked(new_key, uid, time.time())
                migrated = True
            if migrated:
                old_meta = self._session_meta.pop(old_key, None)
                if isinstance(old_meta, dict) and new_key not in self._session_meta:
                    self._session_meta[new_key] = dict(old_meta)
                self._core_dirty = True
            return migrated

    def demote_session(self, session_key, uid):
        """Demote *uid* from *session_key* after a failed upstream attempt.

        When core_pool_size > 0, if demoting promotes a historical fallback account (live[1])
        whose primary session count already exceeds core_max_sessions, drop that over-cap
        promotion so demotion never breaches max_sessions.
        """
        if not session_key or not uid:
            return
        with self._lock:
            if hasattr(self.affinity, "demote"):
                try:
                    self.affinity.demote(session_key, uid)
                except Exception:
                    return
            core_size = int(self._config.core_pool_size)
            max_sessions = int(self._config.core_max_sessions)
            if core_size > 0 and max_sessions > 0:
                ts = time.time()
                dropped_any = False
                with self.affinity._lock:
                    while True:
                        live = self.affinity._live(session_key, ts)
                        if not live:
                            break
                        new_uid = live[0][0]
                        cnt = self.affinity._primary_counts_locked({new_uid}, now=ts).get(new_uid, 0)
                        if cnt <= max_sessions:
                            break
                        # Newly promoted fallback account is already over cap -> drop it from front
                        remaining = live[1:]
                        if remaining:
                            self.affinity.bindings[session_key] = remaining
                        else:
                            self.affinity.bindings.pop(session_key, None)
                        self.affinity._dirty = True
                        dropped_any = True
                if dropped_any:
                    self._core_dirty = True

    def _commit_binding_locked(self, session_key, uid, now):
        """Must be called with self.affinity._lock held."""
        aff = self.affinity
        if len(aff.bindings) >= aff.max_entries:
            aff.bindings = {k: v for k, v in aff.bindings.items() if v and v[0][1] > now}
        entries = [entry for entry in (aff.bindings.get(session_key) or []) if entry[0] != uid]
        entries.insert(0, (uid, now + aff.ttl))
        aff.bindings[session_key] = entries[:aff.history]
        aff._dirty = True

    def _update_meta_locked(self, session_key, now, tokens=None, exact=False):
        """Must be called with self._lock held and WITHOUT self.affinity._lock held."""
        cur = self._session_meta.get(session_key)
        if tokens is None:
            if cur is None:
                # Unknown token count: store None so restored/unknown sessions stay protected from <10k eviction
                self._session_meta[session_key] = {"tokens": None, "last_active": now, "exact": False}
            else:
                cur["last_active"] = max(float(cur.get("last_active") or 0.0), now)
        else:
            toks = max(0, int(tokens))
            if exact or cur is None or cur.get("tokens") is None:
                self._session_meta[session_key] = {"tokens": toks, "last_active": now, "exact": bool(exact)}
            else:
                prev_toks = int(cur.get("tokens") or 0)
                cur["tokens"] = max(prev_toks, toks) if cur.get("exact") else toks
                cur["last_active"] = max(float(cur.get("last_active") or 0.0), now)
        if len(self._session_meta) > self._meta_prune_threshold():
            self._prune_session_meta_locked(now=now)

    def ensure_core_slots(self, accounts, cfg=None, now=None, slot_group="default"):
        """Reconcile core working-set slots: evict unhealthy/exhausted, promote fresh standby."""
        ts = time.time() if now is None else float(now)
        with self._lock:
            core_size = int(self._config.core_pool_size)
            if core_size <= 0:
                return []
            by_uid = {self.policy.account_uid(a): a for a in accounts if self.policy.account_uid(a)}

            # Prefer accounts with non-exhausted usable buckets; if ALL snapshots look exhausted
            # (stale snapshot safeguard), fall back to uncooled accounts so traffic never deadlocks.
            strict_eligible = {
                u for u, a in by_uid.items()
                if self.policy.is_eligible_for_core(a, ts, cfg=cfg, ignore_exhausted=False)
            }
            if strict_eligible:
                eligible_set = strict_eligible
            else:
                eligible_set = {
                    u for u, a in by_uid.items()
                    if self.policy.is_eligible_for_core(a, ts, cfg=cfg, ignore_exhausted=True)
                }

            old_slots = list(self._core_slots.get(slot_group) or [])
            valid = []
            dropped = []
            for u in old_slots:
                if u in eligible_set and u not in valid:
                    valid.append(u)
                else:
                    dropped.append(u)

            if dropped:
                self._core_dirty = True
                for u in dropped:
                    self._core_drops.append({
                        "at": _iso_now(ts),
                        "kind": "slot_evict",
                        "detail": u[:40],
                    })

            if len(valid) < core_size:
                existing = set(valid)
                cands = [by_uid[u] for u in eligible_set if u not in existing]
                cands.sort(key=lambda a: self.policy.core_promotion_sort_key(a, cfg=cfg, now=ts))
                for a in cands:
                    if len(valid) >= core_size:
                        break
                    valid.append(self.policy.account_uid(a))
                    self._core_promotions += 1
                    self._core_dirty = True

            final_slots = valid[:core_size]
            if final_slots != old_slots:
                self._core_slots[slot_group] = final_slots
            return list(final_slots)

    def status(self, accounts, cfg=None, now=None, slot_group="default"):
        ts = time.time() if now is None else float(now)
        core_uids = self.ensure_core_slots(accounts, cfg=cfg, now=ts, slot_group=slot_group)
        with self._lock:
            return {
                "enabled": self._config.core_pool_size > 0,
                "policy": self.concurrency_policy.name,
                "core_pool_size": self._config.core_pool_size,
                "core_max_sessions": self._config.core_max_sessions,
                "core_session_ttl_minutes": max(1, int(self._config.core_session_ttl_seconds // 60)),
                "max_concurrent": self._config.max_concurrent,
                "evict_small_tokens": self._config.evict_small_tokens,
                "evict_idle_minutes": max(0, int(self._config.evict_idle_seconds // 60)),
                "active_uids": list(core_uids),
                "in_use": len(core_uids),
                "promotions": self._core_promotions,
                "evictions": self._core_evictions,
                "overflow_picks": self._overflow_picks,
                "evicted_small": self._evicted_small,
                "evicted_idle": self._evicted_idle,
                "busy_520": self._busy_520,
            }

    def export_state(self, force=False, slot_group="default"):
        # Single atomic critical section (scheduler._lock -> affinity._lock) so slots, bindings,
        # session_meta, and _core_dirty clear stay strictly consistent.
        now = time.time()
        with self._lock:
            core_dirty = bool(self._core_dirty)
            slots = list(self._core_slots.get(slot_group) or [])
            bindings = self.affinity.export_state(force=(force or core_dirty))
            if bindings is None and not force and not core_dirty:
                return None
            if bindings is None:
                bindings = self.affinity.export_state(force=True) or {}
            self._prune_session_meta_locked(now=now)
            meta_snapshot = {
                k: {
                    "tokens": v.get("tokens"),
                    "last_active": round(float(v.get("last_active") or 0.0), 2),
                    "exact": bool(v.get("exact", False)),
                }
                for k, v in self._session_meta.items()
                if k in bindings
            }
            self._core_dirty = False
        return {
            "version": 1,
            "saved_at": round(now, 2),
            "core_slots": slots,
            "bindings": bindings,
            "session_meta": meta_snapshot,
        }

    def restore_state(self, payload, valid_uids, slot_group="default"):
        if not isinstance(payload, dict):
            return {"restored_bindings": 0, "restored_slots": 0, "clamped": 0, "trimmed": 0}
        valid_set = set(valid_uids or ())
        with self._lock:
            core_size = int(self._config.core_pool_size)
            restored_slots = 0
            raw_slots = payload.get("core_slots")
            if core_size > 0 and isinstance(raw_slots, list):
                valid = [str(u) for u in raw_slots if str(u) in valid_set][:core_size]
                self._core_slots[slot_group] = valid
                restored_slots = len(valid)
            restored_bindings = 0
            raw_bindings = payload.get("bindings")
            if isinstance(raw_bindings, dict) and raw_bindings:
                restored_bindings = int(self.affinity.import_state(raw_bindings, valid_uids=valid_set) or 0)
            raw_meta = payload.get("session_meta")
            if isinstance(raw_meta, dict) and raw_meta:
                with self.affinity._lock:
                    live_keys = set(self.affinity.bindings.keys())
                for k, v in raw_meta.items():
                    if k not in live_keys or not isinstance(v, dict) or k in self._session_meta:
                        continue
                    toks = v.get("tokens")
                    try:
                        toks_norm = None if toks is None else max(0, int(toks))
                    except (TypeError, ValueError):
                        toks_norm = None
                    try:
                        la = float(v.get("last_active") or 0.0)
                        if not math.isfinite(la) or la < 0.0:
                            la = 0.0
                    except (TypeError, ValueError):
                        la = 0.0
                    self._session_meta[k] = {
                        "tokens": toks_norm,
                        "last_active": la,
                        "exact": bool(v.get("exact", False)),
                    }
            # Immediately clamp restored TTLs to current affinity.ttl and trim excess per-account sessions
            rec = self._reconcile_bindings_locked()
            return {
                "restored_bindings": restored_bindings,
                "restored_slots": restored_slots,
                "clamped": rec["clamped"],
                "trimmed": rec["trimmed"],
            }

    # ---- Core Scheduling Helpers ----

    def _unpack_inflight(self, inflight_keys):
        if inflight_keys is None:
            return set()
        if callable(inflight_keys):
            try:
                raw = inflight_keys() or ()
            except Exception:
                raw = ()
        else:
            raw = inflight_keys
        return {str(k) for k in raw if k}

    def _prepare_usable(
        self,
        all_accounts,
        cfg,
        now,
        allowed_accounts=None,
        exclude_uids=None,
        exclude_pairs=None,
        skip_buckets_by_uid=None,
    ):
        """Filter accounts to ready & bucket-usable map; raises PoolScheduleError when empty."""
        accts = list(all_accounts or ())
        if allowed_accounts:
            allow_set = {str(u).strip() for u in allowed_accounts if str(u).strip()}
            accts = [a for a in accts if self.policy.account_uid(a) in allow_set]

        if not accts:
            raise PoolUnavailableError("尚未配置任何可用账号", status=503, reason="no_accounts")

        enabled = [a for a in accts if not self.policy.account_disabled(a)]
        if not enabled:
            raise PoolUnavailableError("所有账号均已停用", status=503, reason="all_disabled")

        ready = [a for a in enabled if self.policy.account_cool_until(a) <= now]
        if not ready:
            soonest = min(self.policy.account_cool_until(a) for a in enabled)
            wait_s = max(1, int(soonest - now))
            raise PoolRateLimitError(
                "所有账号均在冷却中，请 %d 秒后重试" % wait_s,
                status=429,
                retry_after=wait_s,
            )

        excl_uids = set(exclude_uids or ())
        if excl_uids:
            ready = [a for a in ready if self.policy.account_uid(a) not in excl_uids]
            if not ready:
                return [], {}

        skip_map = skip_buckets_by_uid or {}

        def _buckets_map(ignore_exhausted):
            bmap = {}
            out = []
            for a in ready:
                uid = self.policy.account_uid(a)
                bs = self.policy.available_buckets(
                    a,
                    now,
                    cfg=cfg,
                    exclude_pairs=exclude_pairs,
                    skip_buckets=skip_map.get(uid),
                    ignore_exhausted=ignore_exhausted,
                )
                if bs:
                    bmap[uid] = bs
                    out.append(a)
            return out, bmap

        # Pass 1: non-exhausted, non-cooled buckets
        usable, bmap = _buckets_map(ignore_exhausted=False)
        # Pass 2: stale-snapshot safeguard (all snapshots >= 99.9% but not runtime-cooled)
        if not usable:
            usable, bmap = _buckets_map(ignore_exhausted=True)
        if not usable:
            if exclude_pairs or excl_uids:
                return [], {}
            raise PoolQuotaError("所有账号额度均已耗尽或在冷却中", status=429)

        return usable, bmap

    def _split_core_standby(self, all_accounts, usable, cfg, now, requested_model=None, slot_group="default"):
        core_uids = self.ensure_core_slots(all_accounts, cfg=cfg, now=now, slot_group=slot_group)
        if not core_uids:
            return list(usable), []
        core_set = set(core_uids)
        core_accts = [a for a in usable if self.policy.account_uid(a) in core_set]
        standby_accts = [a for a in usable if self.policy.account_uid(a) not in core_set]

        if not core_accts:
            return standby_accts, []

        # Model tier escape: if no core account supports requested_model while a standby account does,
        # prioritize standby accounts so tier-restricted core slots never deadlock.
        if requested_model:
            if not any(self.policy.supports_model(a, requested_model) for a in core_accts) and any(
                self.policy.supports_model(a, requested_model) for a in standby_accts
            ):
                return standby_accts, core_accts
        return core_accts, standby_accts

    def _best_bucket_for(self, uid, buckets_map, bucket_order):
        bs = buckets_map.get(uid) or ()
        if not bs:
            return None, len(bucket_order)
        for idx, b in enumerate(bucket_order):
            if b in bs:
                return b, idx
        return bs[0], len(bucket_order)

    def _account_model_rank(self, acct, requested_model):
        if not requested_model:
            return 0
        return int(self.policy.model_match_rank(acct, requested_model) or 0)

    def _sort_tier(self, accts, buckets_map, bucket_order, requested_model, max_concurrent, cfg, warm_uids=None, counts=None):
        warm = warm_uids or ()
        cnts = counts or {}
        use_global_bucket = bool(self.policy.prefer_bucket_globally(cfg=cfg))

        def _key(a):
            uid = self.policy.account_uid(a)
            bucket, b_idx = self._best_bucket_for(uid, buckets_map, bucket_order)
            m_rank = self._account_model_rank(a, requested_model)
            unsupported = 1 if m_rank >= 2 else 0
            eff_b_idx = b_idx if use_global_bucket else 0
            rk = self.policy.rank_key(a, bucket, model=requested_model, max_concurrent=max_concurrent, cfg=cfg)
            # Strict weak order: supported/unsynced before explicitly unsupported,
            # global bucket tier (when enabled), explicit match before unsynced,
            # warm affinity history, lowest session count, then policy rank_key.
            return (unsupported, eff_b_idx, m_rank, 0 if uid in warm else 1, cnts.get(uid, 0), rk)

        return sorted(accts, key=_key)

    def _try_pick_from_group(
        self,
        group,
        buckets_map,
        bucket_order,
        requested_model,
        max_concurrent,
        cfg,
        acquire,
        hard_cap,
        enforce_sessions=False,
        session_key=None,
        max_sessions=0,
        warm_uids=None,
        existing_uid=None,
        now=None,
        estimated_tokens=None,
        preserve_primary=False,
    ):
        """Try to pick (and atomically acquire if acquire=True) one (acct, bucket) from *group*."""
        if not group:
            return None
        with self.affinity._lock:
            counts = self.affinity._primary_counts_locked(
                {self.policy.account_uid(a) for a in group}, now=now
            ) if enforce_sessions else {}
        ordered = self._sort_tier(
            group, buckets_map, bucket_order, requested_model, max_concurrent, cfg,
            warm_uids=warm_uids, counts=counts,
        )
        for acct in ordered:
            uid = self.policy.account_uid(acct)
            bucket, _ = self._best_bucket_for(uid, buckets_map, bucket_order)
            if not bucket:
                continue
            if hard_cap and self.policy.account_in_flight(acct) >= max_concurrent:
                continue
            is_self_renew = bool(existing_uid and uid == existing_uid)
            skip_rebind = bool(preserve_primary and not is_self_renew)
            if enforce_sessions and not is_self_renew and not skip_rebind and counts.get(uid, 0) >= max_sessions:
                continue
            if not acquire:
                if enforce_sessions and not skip_rebind:
                    with self.affinity._lock:
                        live_cnt = self.affinity._primary_counts_locked({uid}, now=now).get(uid, 0)
                        if not is_self_renew and live_cnt >= max_sessions:
                            continue
                        self._commit_binding_locked(session_key, uid, now)
                    self._update_meta_locked(session_key, now, tokens=estimated_tokens, exact=False)
                return (acct, bucket)

            # Atomic bind + concurrency acquisition under scheduler._lock -> affinity._lock -> acct._lock
            with self.affinity._lock:
                if enforce_sessions and not is_self_renew and not skip_rebind:
                    live_cnt = self.affinity._primary_counts_locked({uid}, now=now).get(uid, 0)
                    if live_cnt >= max_sessions:
                        continue
                if not self.policy.try_acquire_concurrency(acct, max_concurrent, hard_cap=hard_cap):
                    continue
                if enforce_sessions and session_key and not skip_rebind:
                    self._commit_binding_locked(session_key, uid, now)
            if enforce_sessions and session_key and not skip_rebind:
                self._update_meta_locked(session_key, now, tokens=estimated_tokens, exact=False)
            return (acct, bucket)
        return None

    def acquire_or_plan(
        self,
        all_accounts,
        cfg=None,
        session_key=None,
        allowed_accounts=None,
        exclude_uids=None,
        exclude_pairs=None,
        skip_buckets_by_uid=None,
        inflight_keys=None,
        requested_model=None,
        estimated_tokens=None,
        acquire=True,
        now=None,
        slot_group="default",
    ):
        """Select (and atomically acquire if acquire=True) one (acct, bucket) pair.

        Follows the 4-stage pipeline:
          1. Sticky renew on existing bound account (if model-compatible & concurrency free)
          2. Bind to core pool account (free concurrency & free session slot)
          3. Standby overflow: pull up healthy non-core account when core is full
          4. On-demand 2-tier eviction (<10k tokens -> >=10min idle) across conc-free accounts,
             or raise PoolBusyError (HTTP 520) if all accounts are full and none are evictable.
        """
        ts = time.time() if now is None else float(now)
        usable, buckets_map = self._prepare_usable(
            all_accounts,
            cfg,
            ts,
            allowed_accounts=allowed_accounts,
            exclude_uids=exclude_uids,
            exclude_pairs=exclude_pairs,
            skip_buckets_by_uid=skip_buckets_by_uid,
        )
        if not usable:
            return None

        bucket_order = self.policy.bucket_priority_order(cfg=cfg)
        use_global_bucket = bool(self.policy.prefer_bucket_globally(cfg=cfg))

        with self._lock:
            core_size = int(self._config.core_pool_size)
            max_sessions = int(self._config.core_max_sessions)
            max_concurrent = int(self._config.max_concurrent)
            small_tok_th = int(self._config.evict_small_tokens)
            idle_sec_th = float(self._config.evict_idle_seconds)

            hard_cap = bool(self.concurrency_policy.hard_cap)
            allow_overflow = bool(self.concurrency_policy.allow_standby_overflow)
            enforce_sessions = bool(core_size > 0 and max_sessions > 0 and session_key)

            primary_accts, standby_accts = self._split_core_standby(
                all_accounts, usable, cfg, ts, requested_model=requested_model, slot_group=slot_group
            )
            all_usable = list(primary_accts) + (list(standby_accts) if allow_overflow else [])
            usable_by_uid = {self.policy.account_uid(a): a for a in all_usable}

            # Inspect existing session history (primary + warm backups)
            existing_uid = None
            warm_uids = set()
            all_counts = {}
            if session_key:
                with self.affinity._lock:
                    live = self.affinity._live(session_key, ts)
                    if live:
                        existing_uid = live[0][0]
                        warm_uids = {u for u, _exp in live[1:] if u in usable_by_uid}
                    if enforce_sessions and existing_uid and existing_uid in usable_by_uid:
                        all_counts = self.affinity._primary_counts_locked(set(usable_by_uid.keys()), now=ts)

            # Stage 1: Sticky renew on existing primary account (if healthy, model-compatible,
            # bucket-optimal & conc-free). Uses strict weak-order tuple (unsupported, b_idx) so
            # an unsynced sticky account (m_rank=1) isn't broken by synced peers and non-transitive
            # ping-pong between (m_rank=0, studio) and (m_rank=2, vibe) is impossible.
            sticky_conc_overflow = False
            if existing_uid and existing_uid in usable_by_uid:
                sticky_acct = usable_by_uid[existing_uid]
                sticky_bucket, sticky_b_idx = self._best_bucket_for(existing_uid, buckets_map, bucket_order)
                sticky_m_rank = self._account_model_rank(sticky_acct, requested_model)
                sticky_tier = (1 if sticky_m_rank >= 2 else 0, sticky_b_idx if use_global_bucket else 0)

                def _alt_is_strictly_better(alt):
                    alt_uid = self.policy.account_uid(alt)
                    if alt_uid == existing_uid:
                        return False
                    if hard_cap and self.policy.account_in_flight(alt) >= max_concurrent:
                        return False
                    if enforce_sessions and all_counts.get(alt_uid, 0) >= max_sessions:
                        return False
                    alt_m = self._account_model_rank(alt, requested_model)
                    _, alt_b = self._best_bucket_for(alt_uid, buckets_map, bucket_order)
                    return (1 if alt_m >= 2 else 0, alt_b if use_global_bucket else 0) < sticky_tier

                has_better_alt = any(_alt_is_strictly_better(a) for a in all_usable)
                if sticky_bucket and not has_better_alt:
                    if not acquire:
                        if not hard_cap or self.policy.account_in_flight(sticky_acct) < max_concurrent:
                            with self.affinity._lock:
                                self._commit_binding_locked(session_key, existing_uid, ts)
                            self._update_meta_locked(session_key, ts, tokens=estimated_tokens, exact=False)
                            return (sticky_acct, sticky_bucket)
                    else:
                        acquired_sticky = False
                        with self.affinity._lock:
                            if self.policy.try_acquire_concurrency(sticky_acct, max_concurrent, hard_cap=hard_cap):
                                self._commit_binding_locked(session_key, existing_uid, ts)
                                acquired_sticky = True
                        if acquired_sticky:
                            # Update metadata AFTER releasing non-reentrant affinity._lock (prevents self-deadlock on prune)
                            self._update_meta_locked(session_key, ts, tokens=estimated_tokens, exact=False)
                            return (sticky_acct, sticky_bucket)
                    # Healthy, model-compatible sticky account only missed Stage 1 due to
                    # temporary max_concurrent saturation -> spillover must NOT hijack its
                    # primary affinity binding.
                    sticky_conc_overflow = True

            # Stage 2: Core pool (free concurrency & free session slot, no eviction)
            pick = self._try_pick_from_group(
                primary_accts,
                buckets_map,
                bucket_order,
                requested_model,
                max_concurrent,
                cfg,
                acquire=acquire,
                hard_cap=hard_cap,
                enforce_sessions=enforce_sessions,
                session_key=session_key,
                max_sessions=max_sessions,
                warm_uids=warm_uids,
                existing_uid=existing_uid,
                now=ts,
                estimated_tokens=estimated_tokens,
                preserve_primary=sticky_conc_overflow,
            )
            if pick is not None:
                return pick

            # Stage 3: Standby scale-out when core is full (concurrency OR sessions)
            if allow_overflow and standby_accts:
                pick = self._try_pick_from_group(
                    standby_accts,
                    buckets_map,
                    bucket_order,
                    requested_model,
                    max_concurrent,
                    cfg,
                    acquire=acquire,
                    hard_cap=hard_cap,
                    enforce_sessions=enforce_sessions,
                    session_key=session_key,
                    max_sessions=max_sessions,
                    warm_uids=warm_uids,
                    existing_uid=existing_uid,
                    now=ts,
                    estimated_tokens=estimated_tokens,
                    preserve_primary=sticky_conc_overflow,
                )
                if pick is not None:
                    if self.policy.account_uid(pick[0]) != existing_uid:
                        self._overflow_picks += 1
                    return pick

            # Stage 4: All accounts (core + standby) are full.
            # First check whether ANY account still has free concurrency.
            conc_free_accts = [
                a for a in all_usable
                if not hard_cap or self.policy.account_in_flight(a) < max_concurrent
            ]
            if not conc_free_accts:
                if exclude_pairs or exclude_uids:
                    return None
                self._busy_520 += 1
                raise PoolBusyError("号池满载，请稍后重试", status=520, reason="concurrency_full")

            # If sessions aren't enforced (e.g. no session_key or core_size == 0), retry soft/conc-free directly
            if not enforce_sessions:
                pick = self._try_pick_from_group(
                    conc_free_accts,
                    buckets_map,
                    bucket_order,
                    requested_model,
                    max_concurrent,
                    cfg,
                    acquire=acquire,
                    hard_cap=hard_cap,
                    enforce_sessions=False,
                    session_key=session_key,
                    max_sessions=0,
                    warm_uids=warm_uids,
                    existing_uid=existing_uid,
                    now=ts,
                    estimated_tokens=estimated_tokens,
                )
                if pick is not None:
                    return pick
                if exclude_pairs or exclude_uids:
                    return None
                self._busy_520 += 1
                raise PoolBusyError("号池满载，请稍后重试", status=520, reason="concurrency_full")

            # Sessions are full on every conc-free account -> on-demand 2-tier eviction!
            # Snapshot inflight_keys ONLY here under self._lock (inflight_keys must be a leaf
            # non-reentrant callback) to eliminate TOCTOU races and avoid lock overhead on Stages 1-3.
            inflight_set = self._unpack_inflight(inflight_keys)

            # Restrict eviction pool to model-compatible accounts when any exist, preventing
            # innocent evictions on tier-missing accounts that would immediately fail with 403.
            evict_candidates = list(conc_free_accts)
            if requested_model:
                model_ok = [a for a in evict_candidates if self.policy.supports_model(a, requested_model)]
                if model_ok:
                    evict_candidates = model_ok

            # Group by preferred bucket tier when global bucket priority is enabled;
            # otherwise evict across all model-compatible conc-free accounts equally.
            tier_groups = {}
            for a in evict_candidates:
                uid = self.policy.account_uid(a)
                _, b_idx = self._best_bucket_for(uid, buckets_map, bucket_order)
                tier_groups.setdefault(b_idx if use_global_bucket else 0, []).append(a)

            conc_free_by_uid = {self.policy.account_uid(a): a for a in evict_candidates}
            aff_ttl = float(getattr(self.affinity, "ttl", 1800) or 1800)

            for b_idx in sorted(tier_groups.keys()):
                eligible_uids = {self.policy.account_uid(a) for a in tier_groups[b_idx]}
                while eligible_uids:
                    with self.affinity._lock:
                        victim = self.concurrency_policy.pick_eviction_victim(
                            eligible_uid_set=eligible_uids,
                            bindings=self.affinity.bindings,
                            session_meta=self._session_meta,
                            inflight_set=inflight_set,
                            current_session_key=session_key,
                            now=ts,
                            affinity_ttl=aff_ttl,
                            small_tokens_threshold=small_tok_th,
                            idle_seconds_threshold=idle_sec_th,
                        )
                        if victim is None:
                            break
                        victim_key, target_uid, evict_reason = victim
                        target_acct = conc_free_by_uid.get(target_uid)
                        if target_acct is None:
                            eligible_uids.discard(target_uid)
                            continue
                        target_bucket, _ = self._best_bucket_for(target_uid, buckets_map, bucket_order)
                        if not target_bucket:
                            eligible_uids.discard(target_uid)
                            continue

                        if acquire:
                            if not self.policy.try_acquire_concurrency(target_acct, max_concurrent, hard_cap=hard_cap):
                                eligible_uids.discard(target_uid)
                                continue
                        elif hard_cap and self.policy.account_in_flight(target_acct) >= max_concurrent:
                            eligible_uids.discard(target_uid)
                            continue

                        # Atomically evict victim_key and bind current session_key to target_uid
                        self.affinity.bindings.pop(victim_key, None)
                        self._session_meta.pop(victim_key, None)
                        self._commit_binding_locked(session_key, target_uid, ts)

                    # Update metadata & stats AFTER releasing affinity._lock (still holding self._lock)
                    self._update_meta_locked(session_key, ts, tokens=estimated_tokens, exact=False)
                    self._core_evictions += 1
                    if evict_reason == "small_tokens":
                        self._evicted_small += 1
                    elif evict_reason == "idle_timeout":
                        self._evicted_idle += 1
                    self._core_dirty = True
                    self._core_drops.append({
                        "at": _iso_now(ts),
                        "kind": evict_reason,
                        "detail": "%s<-%s" % (target_uid[:20], str(victim_key)[:20]),
                    })
                    return (target_acct, target_bucket)

            # No evictable session found (<10k or >=10min idle) -> HTTP 520 pool full!
            if exclude_pairs or exclude_uids:
                return None
            self._busy_520 += 1
            raise PoolBusyError("号池满载，请稍后重试", status=520, reason="sessions_full")

    def select_candidates(
        self,
        all_accounts,
        cfg=None,
        session_key=None,
        allowed_accounts=None,
        inflight_keys=None,
        requested_model=None,
        estimated_tokens=None,
        max_attempts=6,
        now=None,
        slot_group="default",
    ):
        """Plan ordered (acct, bucket) list without acquiring in_flight.

        Note: when core_pool_size > 0 and session_key is provided, this performs the same
        session binding / overflow / eviction state transition as acquire_or_plan(acquire=False)
        so callers & tests observe identical affinity scheduling semantics without holding concurrency.
        """
        ts = time.time() if now is None else float(now)
        first = self.acquire_or_plan(
            all_accounts,
            cfg=cfg,
            session_key=session_key,
            allowed_accounts=allowed_accounts,
            inflight_keys=inflight_keys,
            requested_model=requested_model,
            estimated_tokens=estimated_tokens,
            acquire=False,
            now=ts,
            slot_group=slot_group,
        )
        usable, buckets_map = self._prepare_usable(
            all_accounts, cfg, ts, allowed_accounts=allowed_accounts
        )
        bucket_order = self.policy.bucket_priority_order(cfg=cfg)
        use_global_bucket = bool(self.policy.prefer_bucket_globally(cfg=cfg))
        with self._lock:
            max_concurrent = int(self._config.max_concurrent)

        candidates = []
        seen = set()

        def _push(acct, bucket):
            key = (self.policy.account_uid(acct), bucket)
            if key not in seen:
                seen.add(key)
                candidates.append((acct, bucket))

        if first is not None:
            _push(first[0], first[1])

        if use_global_bucket:
            for bucket in bucket_order:
                eligible = [a for a in usable if bucket in (buckets_map.get(self.policy.account_uid(a)) or ())]
                eligible.sort(
                    key=lambda a: (
                        1 if self._account_model_rank(a, requested_model) >= 2 else 0,
                        self._account_model_rank(a, requested_model),
                        self.policy.rank_key(
                            a, bucket, model=requested_model, max_concurrent=max_concurrent, cfg=cfg
                        ),
                    )
                )
                for a in eligible:
                    _push(a, bucket)
        else:
            # Pass 1: every usable account's own best active bucket participates equally.
            active_pairs = []
            for a in usable:
                uid = self.policy.account_uid(a)
                best_b, _ = self._best_bucket_for(uid, buckets_map, bucket_order)
                if best_b:
                    active_pairs.append((a, best_b))
            active_pairs.sort(
                key=lambda pair: (
                    1 if self._account_model_rank(pair[0], requested_model) >= 2 else 0,
                    self._account_model_rank(pair[0], requested_model),
                    self.policy.rank_key(
                        pair[0], pair[1], model=requested_model, max_concurrent=max_concurrent, cfg=cfg
                    ),
                )
            )
            for a, best_b in active_pairs:
                _push(a, best_b)
            # Pass 2: secondary fallback buckets per account (e.g. own Studio after own Vibe).
            for bucket in bucket_order:
                eligible = [
                    a for a in usable
                    if bucket in (buckets_map.get(self.policy.account_uid(a)) or ())
                    and (self.policy.account_uid(a), bucket) not in seen
                ]
                eligible.sort(
                    key=lambda a: (
                        1 if self._account_model_rank(a, requested_model) >= 2 else 0,
                        self._account_model_rank(a, requested_model),
                        self.policy.rank_key(
                            a, bucket, model=requested_model, max_concurrent=max_concurrent, cfg=cfg
                        ),
                    )
                )
                for a in eligible:
                    _push(a, bucket)

        limit = max(2, int(max_attempts or 6))
        return candidates[:limit]


def peek_sticky_account(
    affinity,
    eligible_by_uid,
    draining_set,
    session_key,
    is_ephemeral_fn=None,
    now=None,
):
    """Side-effect-free sticky session lookup used by realm core-pool schedulers.

    Uses ``affinity.peek`` instead of ``affinity.get`` so ephemeral keys
    (e.g. ``msgstat-*``) that are migrating off a draining slot do not extend
    their old binding TTL. Returns the eligible account object or ``None``.
    """
    if not session_key or affinity is None or not eligible_by_uid:
        return None
    try:
        existing_uid = affinity.peek(session_key, now=now)
    except TypeError:
        existing_uid = affinity.peek(session_key)
    if not existing_uid or existing_uid not in eligible_by_uid:
        return None
    if existing_uid in (draining_set or ()):
        if is_ephemeral_fn is not None and is_ephemeral_fn(session_key):
            return None
    return eligible_by_uid[existing_uid]

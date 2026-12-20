#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""SQLite (WAL) storage engine for workbuddy2api-hub request usage records.

Replaces full-file JSONL scanning for `/usage/recent` pagination, multi-filter
queries, and exact row counts with indexed SQLite queries (< 5 ms), while
remaining 100% Python 3.9+ stdlib with zero third-party dependencies.

Concurrency model:
  - WAL journal mode + `synchronous=NORMAL` + `busy_timeout=5000`: safe under
    multi-threaded request bursts and 5-minute blue-green dual-process overlap.
  - One dedicated write connection guarded by a per-DB lock for short atomic
    INSERT/DELETE transactions (< 0.2 ms).
  - Bounded idle pool of read connections (up to 8) to avoid per-thread FD
    leaks in ThreadingHTTPServer while keeping page cache warm.
"""
import atexit
from collections import deque
import json
import math
import os
import secrets
import sqlite3
import threading
import time

SCHEMA_VERSION = 1
DEFAULT_RETENTION_DAYS = 30
PRUNE_INTERVAL_SECONDS = 6 * 3600
PRUNE_BATCH_SIZE = 10000
READ_POOL_MAX = 8

_KNOWN_ROW_KEYS = frozenset((
    "at", "iso", "realm", "model", "requested_model", "account", "key",
    "outcome", "kind", "error", "status", "message", "stream",
    "elapsed_ms", "ttft_ms", "gen_ms",
    "prompt_tokens", "completion_tokens", "reasoning_tokens",
    "cached_tokens", "total_tokens", "credit",
    "tokens_per_sec", "cache_hit_pct", "reasoning_effort",
    "request_id", "upstream_request_id", "cost_policy",
    "proxy_slot", "proxy_exit", "usage_missing",
))

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS usage_records (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    at REAL NOT NULL,
    iso TEXT NOT NULL DEFAULT '',
    realm TEXT NOT NULL DEFAULT '',
    model TEXT NOT NULL DEFAULT '',
    requested_model TEXT,
    account TEXT NOT NULL DEFAULT '',
    key_id TEXT NOT NULL DEFAULT '',
    outcome TEXT NOT NULL DEFAULT 'completed',
    kind TEXT NOT NULL DEFAULT 'chat',
    is_error INTEGER NOT NULL DEFAULT 0,
    status INTEGER,
    message TEXT,
    stream INTEGER,
    elapsed_ms REAL,
    ttft_ms REAL,
    gen_ms REAL,
    prompt_tokens INTEGER,
    completion_tokens INTEGER,
    reasoning_tokens INTEGER,
    cached_tokens INTEGER,
    total_tokens INTEGER,
    credit REAL,
    tokens_per_sec REAL,
    cache_hit_pct REAL,
    reasoning_effort TEXT,
    request_id TEXT NOT NULL DEFAULT '',
    upstream_request_id TEXT NOT NULL DEFAULT '',
    cost_policy TEXT,
    proxy_slot TEXT,
    proxy_exit TEXT,
    usage_missing INTEGER NOT NULL DEFAULT 0,
    extra_json TEXT
);

CREATE TABLE IF NOT EXISTS usage_meta (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_usage_realm_at_id
    ON usage_records(realm, at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_usage_at_id
    ON usage_records(at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_usage_realm_account_at
    ON usage_records(realm, account, at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_usage_realm_model_at
    ON usage_records(realm, model, at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_usage_realm_outcome_at
    ON usage_records(realm, outcome, at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_usage_req_id
    ON usage_records(request_id) WHERE request_id <> '';
CREATE INDEX IF NOT EXISTS idx_usage_at_credit
    ON usage_records(at DESC, id DESC) WHERE credit > 0;
CREATE INDEX IF NOT EXISTS idx_usage_realm_error_at
    ON usage_records(realm, is_error, at DESC);
"""

_SELECT_COLS = (
    "id, at, iso, realm, model, requested_model, account, key_id, "
    "outcome, kind, is_error, status, message, stream, "
    "elapsed_ms, ttft_ms, gen_ms, "
    "prompt_tokens, completion_tokens, reasoning_tokens, "
    "cached_tokens, total_tokens, credit, "
    "tokens_per_sec, cache_hit_pct, reasoning_effort, "
    "request_id, upstream_request_id, cost_policy, "
    "proxy_slot, proxy_exit, usage_missing, extra_json"
)

_INSERT_SQL = """
INSERT INTO usage_records (
    at, iso, realm, model, requested_model, account, key_id,
    outcome, kind, is_error, status, message, stream,
    elapsed_ms, ttft_ms, gen_ms,
    prompt_tokens, completion_tokens, reasoning_tokens,
    cached_tokens, total_tokens, credit,
    tokens_per_sec, cache_hit_pct, reasoning_effort,
    request_id, upstream_request_id, cost_policy,
    proxy_slot, proxy_exit, usage_missing, extra_json
) VALUES (
    ?, ?, ?, ?, ?, ?, ?,
    ?, ?, ?, ?, ?, ?,
    ?, ?, ?,
    ?, ?, ?,
    ?, ?, ?,
    ?, ?, ?,
    ?, ?, ?,
    ?, ?, ?, ?
)
"""


def sqlite_enabled():
    """Global feature switch; default enabled, WB_USAGE_SQLITE=0 falls back to JSONL."""
    raw = str(os.environ.get("WB_USAGE_SQLITE", "1")).strip().lower()
    return raw not in ("0", "false", "no", "off")


def retention_days():
    """Retention window in days (0 disables automatic pruning)."""
    raw = os.environ.get("WB_USAGE_DB_RETENTION_DAYS")
    if raw is None or str(raw).strip() == "":
        return DEFAULT_RETENTION_DAYS
    try:
        return max(0, int(str(raw).strip()))
    except (TypeError, ValueError):
        return DEFAULT_RETENTION_DAYS


def db_path_for_usage_log(usage_log_path):
    """Derive `usage.db` path alongside the active `usage.jsonl`."""
    directory = os.path.dirname(os.path.abspath(usage_log_path))
    return os.path.join(directory, "usage.db")


def _finite_float(val):
    if val is None or isinstance(val, bool):
        return None
    try:
        num = float(val)
        return num if math.isfinite(num) else None
    except (TypeError, ValueError, OverflowError):
        return None


def _opt_int(val):
    if val is None or isinstance(val, bool):
        return None
    try:
        num = float(val)
        return int(num) if math.isfinite(num) else None
    except (TypeError, ValueError, OverflowError):
        return None


def _opt_str(val):
    if val is None:
        return None
    s = str(val)
    return s if s != "" else None


def _req_str(val, default=""):
    if val is None:
        return default
    return str(val)


def _escape_like(text):
    return str(text).replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _row_to_params(row):
    """Convert a usage/error dict into a 32-tuple matching `_INSERT_SQL`."""
    at_val = _finite_float(row.get("at"))
    if at_val is None:
        at_val = time.time()

    is_error = 1 if row.get("error") else 0
    outcome = str(row.get("outcome") or ("failed" if is_error else "completed"))
    kind = str(row.get("kind") or "chat")
    stream_raw = row.get("stream")
    stream_val = None if stream_raw is None else (1 if stream_raw else 0)
    usage_missing = 1 if row.get("usage_missing") else 0

    extras = {k: v for k, v in row.items() if k not in _KNOWN_ROW_KEYS}
    extra_json = None
    if extras:
        try:
            extra_json = json.dumps(extras, ensure_ascii=False, separators=(",", ":"))
        except Exception:
            extra_json = None

    return (
        at_val,
        _req_str(row.get("iso")),
        _req_str(row.get("realm")),
        _req_str(row.get("model")),
        _opt_str(row.get("requested_model")),
        _req_str(row.get("account")),
        _req_str(row.get("key")),
        outcome,
        kind,
        is_error,
        _opt_int(row.get("status")),
        _opt_str(row.get("message")),
        stream_val,
        _finite_float(row.get("elapsed_ms")),
        _finite_float(row.get("ttft_ms")),
        _finite_float(row.get("gen_ms")),
        _opt_int(row.get("prompt_tokens")),
        _opt_int(row.get("completion_tokens")),
        _opt_int(row.get("reasoning_tokens")),
        _opt_int(row.get("cached_tokens")),
        _opt_int(row.get("total_tokens")),
        _finite_float(row.get("credit")),
        _finite_float(row.get("tokens_per_sec")),
        _finite_float(row.get("cache_hit_pct")),
        _opt_str(row.get("reasoning_effort")),
        _req_str(row.get("request_id")),
        _req_str(row.get("upstream_request_id")),
        _opt_str(row.get("cost_policy")),
        _opt_str(row.get("proxy_slot")),
        _opt_str(row.get("proxy_exit")),
        usage_missing,
        extra_json,
    )


def _record_to_dict(rec):
    """Reconstruct a JSONL-compatible usage row dict from a SELECT tuple."""
    (
        _rid, at_val, iso, realm, model, requested_model, account, key_id,
        outcome, kind, is_error, status, message, stream_val,
        elapsed_ms, ttft_ms, gen_ms,
        prompt_tokens, completion_tokens, reasoning_tokens,
        cached_tokens, total_tokens, credit,
        tokens_per_sec, cache_hit_pct, reasoning_effort,
        request_id, upstream_request_id, cost_policy,
        proxy_slot, proxy_exit, usage_missing, extra_json,
    ) = rec

    out = {
        "at": at_val,
        "iso": iso,
        "model": model,
        "outcome": outcome,
        "elapsed_ms": elapsed_ms,
        "key": key_id,
    }
    if realm:
        out["realm"] = realm
    if kind and (not is_error or kind != "chat"):
        out["kind"] = kind
    if is_error:
        out["error"] = True
        if status is not None:
            out["status"] = status
        if message is not None:
            out["message"] = message
    if stream_val is not None:
        out["stream"] = bool(stream_val)
    if ttft_ms is not None:
        out["ttft_ms"] = ttft_ms
    if gen_ms is not None:
        out["gen_ms"] = gen_ms
    if requested_model:
        out["requested_model"] = requested_model
    if account:
        out["account"] = account
    if prompt_tokens is not None:
        out["prompt_tokens"] = prompt_tokens
    if completion_tokens is not None:
        out["completion_tokens"] = completion_tokens
    if reasoning_tokens is not None:
        out["reasoning_tokens"] = reasoning_tokens
    if cached_tokens is not None:
        out["cached_tokens"] = cached_tokens
    if total_tokens is not None:
        out["total_tokens"] = total_tokens
    if credit is not None:
        out["credit"] = credit
    if tokens_per_sec is not None:
        out["tokens_per_sec"] = tokens_per_sec
    if cache_hit_pct is not None:
        out["cache_hit_pct"] = cache_hit_pct
    if reasoning_effort:
        out["reasoning_effort"] = reasoning_effort
    if request_id:
        out["request_id"] = request_id
    if upstream_request_id:
        out["upstream_request_id"] = upstream_request_id
    if cost_policy:
        out["cost_policy"] = cost_policy
    if proxy_slot:
        out["proxy_slot"] = proxy_slot
    if proxy_exit:
        out["proxy_exit"] = proxy_exit
    if usage_missing:
        out["usage_missing"] = True
    if extra_json:
        try:
            extras = json.loads(extra_json)
            if isinstance(extras, dict):
                for k, v in extras.items():
                    if k not in out:
                        out[k] = v
        except Exception:
            pass
    return out


def _build_where(realm=None, account=None, model=None, key=None, outcome=None, req_id=None):
    clauses = []
    params = []
    if realm and realm != "all":
        clauses.append("realm = ?")
        params.append(str(realm))
    if account:
        clauses.append("account = ?")
        params.append(str(account))
    if model:
        clauses.append("model = ?")
        params.append(str(model))
    if key:
        clauses.append("key_id = ?")
        params.append(str(key))
    if outcome:
        o = str(outcome)
        if o == "failed":
            clauses.append("outcome <> 'completed'")
        elif o == "completed":
            clauses.append("outcome = 'completed'")
        else:
            clauses.append("outcome = ?")
            params.append(o)
    if req_id:
        q = str(req_id).strip().lower()
        if q:
            pat = "%" + _escape_like(q) + "%"
            clauses.append(
                "(LOWER(request_id) LIKE ? ESCAPE '\\' OR LOWER(upstream_request_id) LIKE ? ESCAPE '\\')"
            )
            params.extend((pat, pat))
    where_sql = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    return where_sql, params


class UsageStore:
    """Thread-safe SQLite WAL store bound to a single `usage.db` path."""

    def __init__(self, db_path):
        self.db_path = os.path.abspath(db_path)
        self._write_lock = threading.Lock()
        self._writer = None
        self._read_lock = threading.Lock()
        self._readers = deque()
        self._initialized = False
        self._db_uuid = 0
        self._write_seq = 0
        # Delay first background prune by 5 minutes after startup so boot/tests stay instant
        self._last_prune_mono = time.monotonic() - PRUNE_INTERVAL_SECONDS + 300.0

    def _connect(self, readonly=False):
        directory = os.path.dirname(self.db_path)
        if directory and not readonly:
            os.makedirs(directory, exist_ok=True)
        conn = sqlite3.connect(
            self.db_path,
            timeout=5.0,
            isolation_level=None,
            check_same_thread=False,
        )
        conn.execute("PRAGMA busy_timeout = 5000")
        conn.execute("PRAGMA temp_store = MEMORY")
        conn.execute("PRAGMA cache_size = -16000")
        if readonly:
            conn.execute("PRAGMA query_only = ON")
        else:
            conn.execute("PRAGMA journal_mode = WAL")
            conn.execute("PRAGMA synchronous = NORMAL")
        return conn

    def _ensure_writer_locked(self):
        if self._writer is None:
            self._writer = self._connect(readonly=False)
        if not self._initialized:
            self._writer.executescript(_SCHEMA_SQL)
            self._writer.execute(
                "INSERT OR REPLACE INTO usage_meta (k, v) VALUES ('schema_version', ?)",
                (str(SCHEMA_VERSION),),
            )
            uuid_row = self._writer.execute(
                "SELECT v FROM usage_meta WHERE k = 'db_uuid'"
            ).fetchone()
            if not uuid_row or not uuid_row[0]:
                db_uuid = str(secrets.randbits(62) or 1)
                self._writer.execute(
                    "INSERT OR REPLACE INTO usage_meta (k, v) VALUES ('db_uuid', ?)",
                    (db_uuid,),
                )
            else:
                db_uuid = str(uuid_row[0])
            try:
                self._db_uuid = int(db_uuid)
            except ValueError:
                self._db_uuid = abs(hash(db_uuid)) or 1
            self._initialized = True
        return self._writer

    def ensure_initialized(self):
        with self._write_lock:
            self._ensure_writer_locked()

    def _reset_writer_locked(self):
        if self._writer is not None:
            try:
                self._writer.close()
            except Exception:
                pass
            self._writer = None
            self._initialized = False

    def _acquire_reader(self):
        if not self._initialized:
            self.ensure_initialized()
        with self._read_lock:
            if self._readers:
                return self._readers.pop()
        return self._connect(readonly=True)

    def _release_reader(self, conn, broken=False):
        if conn is None:
            return
        if broken:
            try:
                conn.close()
            except Exception:
                pass
            return
        with self._read_lock:
            if len(self._readers) < READ_POOL_MAX:
                self._readers.append(conn)
                return
        try:
            conn.close()
        except Exception:
            pass

    def close(self):
        with self._write_lock:
            self._reset_writer_locked()
        with self._read_lock:
            while self._readers:
                conn = self._readers.popleft()
                try:
                    conn.close()
                except Exception:
                    pass

    def insert_row(self, row, error_hook=None):
        """Persist one usage/error dict in a short WAL transaction."""
        params = _row_to_params(row)
        try:
            with self._write_lock:
                conn = self._ensure_writer_locked()
                try:
                    conn.execute(_INSERT_SQL, params)
                except sqlite3.DatabaseError:
                    # Handle external file replacement or stale connection cleanly once
                    self._reset_writer_locked()
                    conn = self._ensure_writer_locked()
                    conn.execute(_INSERT_SQL, params)
                self._write_seq += 1
                self._maybe_prune_locked(conn)
            return True
        except Exception as exc:
            if error_hook is not None:
                try:
                    error_hook(str(exc))
                except Exception:
                    pass
            return False

    def _maybe_prune_locked(self, conn):
        days = retention_days()
        if days <= 0:
            return
        now_mono = time.monotonic()
        if self._last_prune_mono and (now_mono - self._last_prune_mono) < PRUNE_INTERVAL_SECONDS:
            return
        self._last_prune_mono = now_mono
        self._prune_locked(conn, days, max_batches=2)

    def _prune_locked(self, conn, days, max_batches=20):
        cutoff = time.time() - float(days) * 86400.0
        deleted = 0
        for _ in range(max_batches):
            cur = conn.execute(
                "DELETE FROM usage_records WHERE id IN ("
                "SELECT id FROM usage_records WHERE at < ? LIMIT ?"
                ")",
                (cutoff, PRUNE_BATCH_SIZE),
            )
            batch_n = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
            deleted += batch_n
            if batch_n < PRUNE_BATCH_SIZE:
                break
        if deleted > 0:
            self._write_seq += 1
            try:
                conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
            except Exception:
                pass
        return deleted

    def prune_older_than(self, days=None):
        target_days = retention_days() if days is None else max(0, int(days))
        if target_days <= 0:
            return 0
        with self._write_lock:
            conn = self._ensure_writer_locked()
            return self._prune_locked(conn, target_days, max_batches=100)

    def query_recent(self, limit=100, realm=None, page=1, account=None, model=None,
                     key=None, outcome=None, req_id=None):
        """Return `(rows, total, page, total_pages)` ordered newest-first."""
        limit = max(1, int(limit))
        page = max(1, int(page))
        if not self._initialized and not os.path.isfile(self.db_path):
            return [], 0, 1, 1
        where_sql, params = _build_where(
            realm=realm, account=account, model=model,
            key=key, outcome=outcome, req_id=req_id,
        )
        conn = None
        broken = False
        try:
            conn = self._acquire_reader()
            conn.execute("BEGIN")
            try:
                row_cnt = conn.execute("SELECT COUNT(*) FROM usage_records" + where_sql, params).fetchone()
                total = int(row_cnt[0]) if row_cnt else 0
                total_pages = max(1, (total + limit - 1) // limit) if total > 0 else 1
                page = min(page, total_pages)
                if total == 0:
                    return [], 0, 1, 1
                offset = (page - 1) * limit
                sql = (
                    "SELECT " + _SELECT_COLS + " FROM usage_records"
                    + where_sql
                    + " ORDER BY at DESC, id DESC LIMIT ? OFFSET ?"
                )
                recs = conn.execute(sql, params + [limit, offset]).fetchall()
                return [_record_to_dict(rec) for rec in recs], total, page, total_pages
            finally:
                try:
                    conn.execute("ROLLBACK")
                except Exception:
                    broken = True
        except sqlite3.DatabaseError:
            broken = True
            raise
        finally:
            self._release_reader(conn, broken=broken)

    def count_rows(self, realm=None):
        if not self._initialized and not os.path.isfile(self.db_path):
            return 0
        where_sql, params = _build_where(realm=realm)
        conn = None
        broken = False
        try:
            conn = self._acquire_reader()
            row_cnt = conn.execute("SELECT COUNT(*) FROM usage_records" + where_sql, params).fetchone()
            return int(row_cnt[0]) if row_cnt else 0
        except sqlite3.DatabaseError:
            broken = True
            raise
        finally:
            self._release_reader(conn, broken=broken)

    def revision_token(self):
        """Cheap cache stamp sensitive to both in-process and cross-process WAL writes."""
        def _stat_pair(path):
            try:
                st = os.stat(path)
                return (st.st_ino, st.st_size, st.st_mtime_ns)
            except OSError:
                return None
        return (self.db_path, self._write_seq, _stat_pair(self.db_path), _stat_pair(self.db_path + "-wal"))

    def cursor_key(self):
        """Return `(max_id, db_uuid, min_id)` for incremental id-cursor folds."""
        if not self._initialized and not os.path.isfile(self.db_path):
            return (0, 0, 0)
        conn = None
        broken = False
        try:
            conn = self._acquire_reader()
            row = conn.execute(
                "SELECT COALESCE(MAX(id), 0), COALESCE(MIN(id), 0), "
                "COALESCE((SELECT v FROM usage_meta WHERE k = 'db_uuid'), '0') "
                "FROM usage_records"
            ).fetchone()
            if not row:
                return (0, self._db_uuid, 0)
            max_id = int(row[0] or 0)
            min_id = int(row[1] or 0)
            try:
                db_uuid = int(row[2] or 0) or self._db_uuid
            except (TypeError, ValueError):
                db_uuid = self._db_uuid or abs(hash(str(row[2])))
            return (max_id, db_uuid, min_id)
        except sqlite3.DatabaseError:
            broken = True
            raise
        finally:
            self._release_reader(conn, broken=broken)

    def query_daily_stats(self, midnight_at):
        """Aggregate today's usage since `midnight_at` (excluding client_aborted)."""
        out = {"tokens": {}, "credits": {}, "models": {}, "keytokens": {}}
        if not self._initialized and not os.path.isfile(self.db_path):
            return out
        conn = None
        broken = False
        try:
            conn = self._acquire_reader()
            cur = conn.execute(
                "SELECT account, model, key_id, "
                "COALESCE(SUM(COALESCE(total_tokens, 0)), 0), "
                "COALESCE(SUM(COALESCE(credit, 0.0)), 0.0) "
                "FROM usage_records "
                "WHERE at >= ? AND outcome <> 'client_aborted' "
                "GROUP BY account, model, key_id",
                (float(midnight_at),),
            )
            for uid, mid, kid, tok, cred in cur.fetchall():
                tok_i = int(tok or 0)
                cred_f = float(cred or 0.0)
                if not math.isfinite(cred_f):
                    cred_f = 0.0
                if kid:
                    out["keytokens"][kid] = out["keytokens"].get(kid, 0) + tok_i
                if not uid:
                    continue
                out["tokens"][uid] = out["tokens"].get(uid, 0) + tok_i
                if cred_f:
                    out["credits"][uid] = out["credits"].get(uid, 0.0) + cred_f
                if mid:
                    per = out["models"].setdefault(uid, {})
                    per[mid] = per.get(mid, 0) + tok_i
            return out
        except sqlite3.DatabaseError:
            broken = True
            raise
        finally:
            self._release_reader(conn, broken=broken)

    def query_by_account(self):
        """Aggregate non-error usage per account plus each account's top 5 models."""
        if not self._initialized and not os.path.isfile(self.db_path):
            return []
        conn = None
        broken = False
        try:
            conn = self._acquire_reader()
            conn.execute("BEGIN")
            try:
                acct_rows = conn.execute(
                    "SELECT CASE WHEN account = '' THEN '(unattributed)' ELSE account END AS acct, "
                    "COUNT(*) AS reqs, "
                    "COALESCE(SUM(COALESCE(prompt_tokens, 0)), 0), "
                    "COALESCE(SUM(COALESCE(completion_tokens, 0)), 0), "
                    "COALESCE(SUM(COALESCE(reasoning_tokens, 0)), 0), "
                    "COALESCE(SUM(COALESCE(cached_tokens, 0)), 0), "
                    "COALESCE(SUM(COALESCE(total_tokens, 0)), 0), "
                    "COALESCE(SUM(COALESCE(credit, 0.0)), 0.0) "
                    "FROM usage_records "
                    "WHERE is_error = 0 "
                    "GROUP BY acct "
                    "ORDER BY 7 DESC"
                ).fetchall()
                if not acct_rows:
                    return []
                model_rows = conn.execute(
                    "SELECT CASE WHEN account = '' THEN '(unattributed)' ELSE account END AS acct, "
                    "CASE WHEN model = '' THEN '?' ELSE model END AS mid, "
                    "COUNT(*) AS cnt "
                    "FROM usage_records "
                    "WHERE is_error = 0 "
                    "GROUP BY acct, mid "
                    "ORDER BY acct ASC, cnt DESC"
                ).fetchall()
            finally:
                try:
                    conn.execute("ROLLBACK")
                except Exception:
                    broken = True

            top_models = {}
            for acct, mid, cnt in model_rows:
                lst = top_models.setdefault(acct, [])
                if len(lst) < 5:
                    lst.append((mid, int(cnt)))

            out = []
            for acct, reqs, pt, ct, rt, cached, tot, cred in acct_rows:
                cred_f = float(cred or 0.0)
                if not math.isfinite(cred_f):
                    cred_f = 0.0
                out.append({
                    "account": acct,
                    "requests": int(reqs),
                    "prompt_tokens": int(pt),
                    "completion_tokens": int(ct),
                    "reasoning_tokens": int(rt),
                    "cached_tokens": int(cached),
                    "total_tokens": int(tot),
                    "credit": round(cred_f, 4),
                    "models": top_models.get(acct, []),
                })
            return out
        except sqlite3.DatabaseError:
            broken = True
            raise
        finally:
            self._release_reader(conn, broken=broken)

    def query_perf_samples(self, sample=5000, realm=None, since_at=None, until_at=None):
        """Fetch lightweight numeric tuples for the newest `sample` matching rows."""
        sample = max(1, int(sample))
        if not self._initialized and not os.path.isfile(self.db_path):
            return [], False, None
        clauses = []
        params = []
        if realm and realm != "all":
            clauses.append("realm = ?")
            params.append(str(realm))
        if since_at is not None:
            clauses.append("at >= ?")
            params.append(float(since_at))
        if until_at is not None:
            clauses.append("at <= ?")
            params.append(float(until_at))
        where_sql = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        sql = (
            "SELECT at, realm, model, account, outcome, ttft_ms, gen_ms, "
            "elapsed_ms, tokens_per_sec, cache_hit_pct "
            "FROM usage_records" + where_sql
            + " ORDER BY at DESC, id DESC LIMIT ?"
        )
        conn = None
        broken = False
        try:
            conn = self._acquire_reader()
            rows = conn.execute(sql, params + [sample]).fetchall()
            sample_capped = len(rows) >= sample
            sample_from = rows[-1][0] if rows else None
            return rows, sample_capped, sample_from
        except sqlite3.DatabaseError:
            broken = True
            raise
        finally:
            self._release_reader(conn, broken=broken)

    def query_timeseries(self, realm=None, lo=0.0, hi=0.0, step=3600, origin=0.0, credit_limit=50):
        """Bucketed token/credit timeseries + latest credited rows in one WAL snapshot."""
        step_f = float(max(1, int(step)))
        origin_f = float(origin)
        lo_f = float(lo)
        hi_f = float(hi)
        if not self._initialized and not os.path.isfile(self.db_path):
            return {
                "ok": True, "realm": realm or "all", "bucket_seconds": int(step),
                "since": lo, "until": hi, "series": [], "credits": [],
            }
        where_parts = ["at >= ?", "at <= ?"]
        where_params = [lo_f, hi_f]
        if realm and realm != "all":
            where_parts.append("realm = ?")
            where_params.append(str(realm))
        where_sql = " WHERE " + " AND ".join(where_parts)

        bucket_expr = (
            "CASE WHEN at >= ? THEN CAST((at - ?) / ? AS INTEGER) "
            "ELSE CAST((at - ?) / ? AS INTEGER) - 1 END"
        )
        series_sql = (
            "SELECT " + bucket_expr + " AS bkey, "
            "SUM(CASE WHEN outcome = 'completed' THEN 1 ELSE 0 END), "
            "SUM(CASE WHEN outcome <> 'completed' THEN 1 ELSE 0 END), "
            "SUM(CASE WHEN outcome = 'completed' THEN COALESCE(prompt_tokens, 0) ELSE 0 END), "
            "SUM(CASE WHEN outcome = 'completed' THEN COALESCE(completion_tokens, 0) ELSE 0 END), "
            "SUM(CASE WHEN outcome = 'completed' THEN COALESCE(reasoning_tokens, 0) ELSE 0 END), "
            "SUM(CASE WHEN outcome = 'completed' THEN COALESCE(cached_tokens, 0) ELSE 0 END), "
            "SUM(CASE WHEN outcome = 'completed' THEN COALESCE(total_tokens, 0) ELSE 0 END), "
            "SUM(CASE WHEN outcome <> 'client_aborted' THEN COALESCE(credit, 0.0) ELSE 0.0 END) "
            "FROM usage_records" + where_sql + " GROUP BY bkey ORDER BY bkey ASC"
        )
        credits_sql = (
            "SELECT at, iso, model, account, credit, COALESCE(total_tokens, 0) "
            "FROM usage_records WHERE credit > 0 AND " + " AND ".join(where_parts)
            + " ORDER BY at DESC, id DESC LIMIT ?"
        )
        conn = None
        broken = False
        try:
            conn = self._acquire_reader()
            conn.execute("BEGIN")
            try:
                s_rows = conn.execute(
                    series_sql,
                    [origin_f, origin_f, step_f, origin_f, step_f] + where_params,
                ).fetchall()
                c_rows = conn.execute(
                    credits_sql,
                    where_params + [max(1, int(credit_limit))],
                ).fetchall()
            finally:
                try:
                    conn.execute("ROLLBACK")
                except Exception:
                    broken = True

            origin_out = int(origin) if isinstance(lo, int) else float(origin)
            step_out = int(step)
            series = []
            for bkey, reqs, errs, pt, ct, rt, cached, tot, cred in s_rows:
                cred_f = float(cred or 0.0)
                if not math.isfinite(cred_f):
                    cred_f = 0.0
                series.append({
                    "at": origin_out + int(bkey) * step_out,
                    "requests": int(reqs or 0),
                    "errors": int(errs or 0),
                    "prompt_tokens": int(pt or 0),
                    "completion_tokens": int(ct or 0),
                    "reasoning_tokens": int(rt or 0),
                    "cached_tokens": int(cached or 0),
                    "total_tokens": int(tot or 0),
                    "credit": cred_f,
                })
            credits = [
                {
                    "at": c_at,
                    "iso": c_iso or "",
                    "model": c_model or "",
                    "account": c_acct or "",
                    "credit": c_cred or 0,
                    "total_tokens": int(c_tot or 0),
                }
                for c_at, c_iso, c_model, c_acct, c_cred, c_tot in c_rows
            ]
            return {
                "ok": True,
                "realm": realm or "all",
                "bucket_seconds": step_out,
                "since": lo,
                "until": hi,
                "series": series,
                "credits": credits,
            }
        except sqlite3.DatabaseError:
            broken = True
            raise
        finally:
            self._release_reader(conn, broken=broken)

    def iter_rows(self, after_id=0, max_id=None, since_at=None, until_at=None, batch_size=2000):
        """Stream `(row_id, row_dict)` in bounded batches via PK `id` or `at` index."""
        if not self._initialized and not os.path.isfile(self.db_path):
            return
        after_i = int(after_id or 0)
        clauses = []
        params = []
        use_at_order = (
            after_i <= 0 and max_id is None and (since_at is not None or until_at is not None)
        )
        if after_i > 0:
            clauses.append("id > ?")
            params.append(after_i)
        if max_id is not None:
            clauses.append("id <= ?")
            params.append(int(max_id))
        if since_at is not None:
            clauses.append("at >= ?")
            params.append(float(since_at))
        if until_at is not None:
            clauses.append("at <= ?")
            params.append(float(until_at))
        where_sql = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        order_sql = " ORDER BY at ASC, id ASC" if use_at_order else " ORDER BY id ASC"
        sql = "SELECT " + _SELECT_COLS + " FROM usage_records" + where_sql + order_sql
        conn = None
        broken = False
        try:
            conn = self._acquire_reader()
            cur = conn.execute(sql, params)
            while True:
                batch = cur.fetchmany(batch_size)
                if not batch:
                    break
                for rec in batch:
                    yield int(rec[0]), _record_to_dict(rec)
        except sqlite3.DatabaseError:
            broken = True
            raise
        finally:
            self._release_reader(conn, broken=broken)


_STORES_LOCK = threading.Lock()
_STORES = {}


def store_for(db_path):
    key = os.path.abspath(db_path)
    with _STORES_LOCK:
        st = _STORES.get(key)
        if st is None:
            st = UsageStore(key)
            _STORES[key] = st
        return st


def store_for_usage_log(usage_log_path):
    return store_for(db_path_for_usage_log(usage_log_path))


def ensure_initialized(usage_log_path):
    st = store_for_usage_log(usage_log_path)
    st.ensure_initialized()
    return st


def is_ready_for_usage_log(usage_log_path):
    """Return True when SQLite is enabled and `usage.db` exists (or no legacy JSONL exists)."""
    if not sqlite_enabled():
        return False
    db_file = db_path_for_usage_log(usage_log_path)
    if os.path.isfile(db_file):
        return True
    # Preserve backwards compatibility for isolated tests that write directly to a
    # temp usage.jsonl without calling _persist_usage() or server startup.
    if os.path.isfile(usage_log_path):
        return False
    return True


def insert_row(usage_log_path, row, error_hook=None):
    if not sqlite_enabled():
        return False
    return store_for_usage_log(usage_log_path).insert_row(row, error_hook=error_hook)


def query_recent(usage_log_path, limit=100, realm=None, page=1, account=None,
                 model=None, key=None, outcome=None, req_id=None):
    return store_for_usage_log(usage_log_path).query_recent(
        limit=limit, realm=realm, page=page, account=account,
        model=model, key=key, outcome=outcome, req_id=req_id,
    )


def count_rows(usage_log_path, realm=None):
    return store_for_usage_log(usage_log_path).count_rows(realm=realm)


def revision_token(usage_log_path):
    return store_for_usage_log(usage_log_path).revision_token()


def cursor_key(usage_log_path):
    return store_for_usage_log(usage_log_path).cursor_key()


def query_daily_stats(usage_log_path, midnight_at):
    return store_for_usage_log(usage_log_path).query_daily_stats(midnight_at)


def query_by_account(usage_log_path):
    return store_for_usage_log(usage_log_path).query_by_account()


def query_perf_samples(usage_log_path, sample=5000, realm=None, since_at=None, until_at=None):
    return store_for_usage_log(usage_log_path).query_perf_samples(
        sample=sample, realm=realm, since_at=since_at, until_at=until_at,
    )


def query_timeseries(usage_log_path, realm=None, lo=0.0, hi=0.0, step=3600, origin=0.0, credit_limit=50):
    return store_for_usage_log(usage_log_path).query_timeseries(
        realm=realm, lo=lo, hi=hi, step=step, origin=origin, credit_limit=credit_limit,
    )


def iter_rows(usage_log_path, after_id=0, max_id=None, since_at=None, until_at=None, batch_size=2000):
    return store_for_usage_log(usage_log_path).iter_rows(
        after_id=after_id, max_id=max_id, since_at=since_at, until_at=until_at, batch_size=batch_size,
    )


def close_all():
    with _STORES_LOCK:
        items = list(_STORES.values())
        _STORES.clear()
    for st in items:
        try:
            st.close()
        except Exception:
            pass


atexit.register(close_all)

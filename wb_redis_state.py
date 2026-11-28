#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Zero-dependency standard-library Redis snapshot sync for core pool & session affinity."""
import json
import socket
import threading
import time
import urllib.parse


class RedisCommandError(RuntimeError):
    """Raised when Redis answers with a RESP error frame (-ERR ...)."""


def parse_redis_url(url):
    """Parse redis://[:password@]host[:port][/db] into connection fields."""
    raw = str(url or "").strip()
    if not raw:
        raise ValueError("empty redis url")
    parsed = urllib.parse.urlparse(raw)
    if parsed.scheme not in ("redis", ""):
        raise ValueError("unsupported redis scheme: %s" % parsed.scheme)
    host = parsed.hostname or "127.0.0.1"
    port = int(parsed.port or 6379)
    username = urllib.parse.unquote(parsed.username) if parsed.username else None
    password = urllib.parse.unquote(parsed.password) if parsed.password else None
    path = (parsed.path or "").lstrip("/")
    db = int(path) if path else 0
    return host, port, username, password, db


def _encode_command(*parts):
    """Encode a Redis RESP2 array command."""
    chunks = ["*%d\r\n" % len(parts)]
    out = [chunks[0].encode("ascii")]
    for part in parts:
        data = part if isinstance(part, (bytes, bytearray)) else str(part).encode("utf-8")
        out.append(("$%d\r\n" % len(data)).encode("ascii"))
        out.append(bytes(data))
        out.append(b"\r\n")
    return b"".join(out)


class _ConnReader(object):
    """Buffered byte/line reader over a blocking TCP socket."""

    def __init__(self, sock):
        self._sock = sock
        self._buf = bytearray()

    def _fill(self):
        chunk = self._sock.recv(16384)
        if not chunk:
            raise ConnectionError("redis connection closed")
        self._buf.extend(chunk)

    def readline(self):
        while True:
            idx = self._buf.find(b"\r\n")
            if idx != -1:
                line = bytes(self._buf[:idx])
                del self._buf[:idx + 2]
                return line
            self._fill()

    def readexact(self, n):
        while len(self._buf) < n + 2:
            self._fill()
        data = bytes(self._buf[:n])
        if self._buf[n:n + 2] != b"\r\n":
            raise ConnectionError("malformed redis bulk terminator")
        del self._buf[:n + 2]
        return data

    def read_reply(self):
        line = self.readline()
        if not line:
            raise ConnectionError("empty redis reply")
        prefix = chr(line[0])
        rest = line[1:]
        if prefix == "+":
            return rest.decode("utf-8", "replace")
        if prefix == "-":
            raise RedisCommandError(rest.decode("utf-8", "replace"))
        if prefix == ":":
            return int(rest)
        if prefix == "$":
            length = int(rest)
            if length < 0:
                return None
            return self.readexact(length)
        if prefix == "*":
            count = int(rest)
            if count < 0:
                return None
            return [self.read_reply() for _ in range(count)]
        raise ConnectionError("unknown redis RESP prefix: %r" % prefix)


class StdlibRedisClient(object):
    """Minimal pure-stdlib TCP RESP2 client using short-lived timeouts."""

    def __init__(self, url, timeout=1.0):
        self.url = url
        self.timeout = max(0.2, float(timeout))
        self.host, self.port, self.username, self.password, self.db = parse_redis_url(url)

    def execute(self, *args):
        sock = socket.create_connection((self.host, self.port), timeout=self.timeout)
        try:
            sock.settimeout(self.timeout)
            reader = _ConnReader(sock)
            if self.password is not None:
                auth_cmd = (
                    ("AUTH", self.username, self.password)
                    if self.username else ("AUTH", self.password)
                )
                sock.sendall(_encode_command(*auth_cmd))
                reader.read_reply()
            if self.db:
                sock.sendall(_encode_command("SELECT", self.db))
                reader.read_reply()
            sock.sendall(_encode_command(*args))
            return reader.read_reply()
        finally:
            try:
                sock.close()
            except Exception:
                pass

    def ping(self):
        return self.execute("PING")

    def get_bytes(self, key):
        return self.execute("GET", key)

    def set_bytes(self, key, value, ex=3600):
        if ex and int(ex) > 0:
            return self.execute("SET", key, value, "EX", int(ex))
        return self.execute("SET", key, value)


class RedisStateSync(object):
    """Background debounced snapshot sync for AccountPool & SessionAffinity."""

    def __init__(self, url, key, pool, ttl_seconds=3600, interval=3.0, log=None,
                 client=None, extra_pools=None):
        self.key = str(key or "wb:core_state:default")
        self.pool = pool
        self.extra_pools = dict(extra_pools or {})
        self.ttl_seconds = max(60, int(ttl_seconds or 3600))
        self.interval = max(0.2, float(interval or 3.0))
        self._log = log
        self._client = client or StdlibRedisClient(url)
        self._stop = threading.Event()
        self._thread = None
        self._lock = threading.Lock()
        self._last_sync_at = None
        self._last_error = ""
        self._restored_bindings = 0
        self._restored_slots = 0
        self._extra_restored = {}

    def _resolve_extra_pools(self):
        resolved = {}
        for name, target in self.extra_pools.items():
            try:
                pool = target() if callable(target) else target
            except Exception as exc:
                self._emit_warn("redis extra pool resolve failed (%s): %s" % (name, exc))
                continue
            if pool is not None:
                resolved[str(name)] = pool
        return resolved

    def set_ttl(self, ttl_seconds):
        with self._lock:
            self.ttl_seconds = max(60, int(ttl_seconds or 3600))

    def _emit_warn(self, msg):
        if callable(self._log):
            try:
                self._log(msg, level="WARN", tag="redis")
            except TypeError:
                try:
                    self._log(msg)
                except Exception:
                    pass
            except Exception:
                pass

    def restore(self):
        """Load snapshot from Redis once on startup, returning restore counts."""
        try:
            raw = self._client.get_bytes(self.key)
        except Exception as exc:
            with self._lock:
                self._last_error = str(exc)[:200]
            self._emit_warn("redis state restore failed (%s): %s" % (self.key, exc))
            return {"restored_bindings": 0, "restored_slots": 0, "error": str(exc)[:200]}
        if not raw:
            return {"restored_bindings": 0, "restored_slots": 0}
        try:
            payload = json.loads(raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw))
            counts = self.pool.restore_core_state(payload) if self.pool is not None else {
                "restored_bindings": 0, "restored_slots": 0}
            extra_counts = {}
            raw_extras = payload.get("extra_pools")
            if isinstance(raw_extras, dict):
                for name, pool in self._resolve_extra_pools().items():
                    sub = raw_extras.get(name)
                    if isinstance(sub, dict) and hasattr(pool, "restore_core_state"):
                        extra_counts[name] = pool.restore_core_state(sub)
        except Exception as exc:
            with self._lock:
                self._last_error = str(exc)[:200]
            self._emit_warn("redis state decode failed (%s): %s" % (self.key, exc))
            return {"restored_bindings": 0, "restored_slots": 0, "error": str(exc)[:200]}
        with self._lock:
            self._restored_bindings = int(counts.get("restored_bindings", 0) or 0)
            self._restored_slots = int(counts.get("restored_slots", 0) or 0)
            self._extra_restored = dict(extra_counts)
            self._last_error = ""
            self._last_sync_at = time.time()
        out = dict(counts)
        if extra_counts:
            out["extra_pools"] = dict(extra_counts)
        return out

    def flush(self, force=False):
        """Persist core pool + affinity state to Redis if dirty (or forced)."""
        extras = self._resolve_extra_pools()
        if self.pool is None and not extras:
            return False
        main_payload = self.pool.export_core_state(force=force) if self.pool is not None else None
        extra_payloads = {}
        any_extra_dirty = False
        for name, ep in extras.items():
            if hasattr(ep, "export_core_state"):
                sub = ep.export_core_state(force=force)
                extra_payloads[name] = sub
                if sub is not None:
                    any_extra_dirty = True
        if main_payload is None and not any_extra_dirty:
            return False
        if self.pool is not None and main_payload is None:
            main_payload = self.pool.export_core_state(force=True)
        for name, ep in extras.items():
            if name in extra_payloads and extra_payloads[name] is None:
                extra_payloads[name] = ep.export_core_state(force=True)
        payload = dict(main_payload) if isinstance(main_payload, dict) else {
            "version": 1,
            "saved_at": round(time.time(), 2),
            "core_slots": [],
            "bindings": {},
        }
        cleaned_extras = {k: v for k, v in extra_payloads.items() if isinstance(v, dict)}
        if cleaned_extras:
            payload["extra_pools"] = cleaned_extras
        with self._lock:
            ttl = self.ttl_seconds
        try:
            blob = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            self._client.set_bytes(self.key, blob, ex=ttl)
        except Exception as exc:
            for pool in ([self.pool] + list(extras.values())):
                if pool is None:
                    continue
                try:
                    pool.mark_core_state_dirty()
                except Exception:
                    pass
            with self._lock:
                self._last_error = str(exc)[:200]
            self._emit_warn("redis state flush failed (%s): %s" % (self.key, exc))
            return False
        with self._lock:
            self._last_sync_at = time.time()
            self._last_error = ""
        return True

    def _run(self):
        while not self._stop.wait(self.interval):
            try:
                self.flush(force=False)
            except Exception as exc:
                with self._lock:
                    self._last_error = str(exc)[:200]
                self._emit_warn("redis state background flush error (%s): %s" % (self.key, exc))

    def start(self):
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run, name="wb-redis-state-sync", daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self._thread is not None:
            try:
                self._thread.join(timeout=1.5)
            except Exception:
                pass
        # Flush only if dirty so an idle drained blue/green instance does not overwrite fresh state
        self.flush(force=False)

    def status(self):
        with self._lock:
            out = {
                "enabled": True,
                "key": self.key,
                "last_sync_at": self._last_sync_at,
                "last_error": self._last_error,
                "restored_bindings": self._restored_bindings,
                "restored_slots": self._restored_slots,
            }
            if self._extra_restored:
                out["extra_pools"] = dict(self._extra_restored)
            return out

# -*- coding: utf-8 -*-
"""Deterministic inline Base64 image compression and animated-GIF flattening for Mistral.

Design invariants:
  - Optional soft dependency on Pillow (`python3-pil`): when unavailable, every call
    fails open and returns the original data URL untouched so the pure-stdlib test
    matrix and fallback environments keep working with zero hard dependency.
  - Byte-for-byte deterministic output across turns and cluster nodes running the
    same Pillow/libjpeg-turbo build (`JPEG quality=82, subsampling=0 (4:4:4),
    optimize=False, progressive=False, white-background RGB flattening, EXIF stripped`),
    preserving Mistral Prefix KV Cache hits across multi-turn agent sessions.
  - O(1) Base64 length precheck skips small non-GIF images without hashing or touching
    the LRU cache; GIFs are detected by both MIME (`image/gif`) and Base64 magic prefix
    (`R0lGOD` -> `GIF87a`/`GIF89a`) and animated frames are always flattened to frame 0
    regardless of `min_kb` to eliminate Mistral HTTP 400 animated-GIF rejections.
  - Singleflight in-flight deduplication + bounded semaphore (4) + 16MP / 24MiB
    decompression-bomb guard + hard per-request time budget (timeout results are
    never cached in the LRU).
"""

import base64
from collections import OrderedDict
import hashlib
import io
import re
import threading
import time

try:
    import PIL
    from PIL import Image, ImageOps
    _PIL_AVAILABLE = True
    _PIL_VERSION = str(getattr(PIL, "__version__", "") or "unknown")
    _RESAMPLE_LANCZOS = getattr(getattr(Image, "Resampling", Image), "LANCZOS")
    # Set a single process-wide ceiling once at import time instead of mutating
    # Image.MAX_IMAGE_PIXELS per request thread (which races with wb_image_format).
    _PIL_CEILING = max(40_000_000, int(getattr(Image, "MAX_IMAGE_PIXELS", 0) or 0))
    Image.MAX_IMAGE_PIXELS = _PIL_CEILING
except Exception:  # pragma: no cover - pure stdlib fallback when Pillow is absent
    PIL = None
    Image = None
    ImageOps = None
    _PIL_AVAILABLE = False
    _PIL_VERSION = ""
    _RESAMPLE_LANCZOS = None

CODEC_VERSION = "v1"
DEFAULT_MAX_EDGE = 1568
DEFAULT_MIN_KB = 200
DEFAULT_QUALITY = 82
SUBSAMPLING_444 = 0
ALPHA_POLICY = "white_rgb"

MAX_INPUT_B64_BYTES = 24 * 1024 * 1024   # 24 MiB Base64 (~18 MiB raw image)
MAX_DECODED_RAW_BYTES = 20 * 1024 * 1024  # 20 MiB raw binary cap
MAX_IMAGE_PIXELS = 16_000_000             # 16 MP cap (covers 4K/5K screenshots safely)
MAX_CACHE_ENTRIES = 512
MAX_CACHE_BYTES = 64 * 1024 * 1024        # 64 MiB total cached data-URL bytes
MAX_SINGLE_CACHED_BYTES = 4 * 1024 * 1024
MAX_CONCURRENT_ENCODES = 4
DEFAULT_REQUEST_BUDGET_SECONDS = 3.0
ANIMATED_GIF_MAGIC_B64 = "R0lGOD"

_DATA_IMAGE_HEAD_RE = re.compile(r"^data:image/([a-zA-Z0-9.+-]+);base64,", re.IGNORECASE)
_PASSTHROUGH = object()

_CACHE_LOCK = threading.Lock()
_LRU_CACHE = OrderedDict()  # key -> (value_or_PASSTHROUGH, byte_cost)
_LRU_TOTAL_BYTES = 0
_INFLIGHT = {}              # key -> _InflightSlot
_ENCODE_SEM = threading.BoundedSemaphore(MAX_CONCURRENT_ENCODES)

_STATS_LOCK = threading.Lock()
_STATS = {
    "hits": 0,
    "misses": 0,
    "passthrough": 0,
    "compressed": 0,
    "animated_fixed": 0,
    "budget_skips": 0,
    "errors": 0,
    "saved_bytes": 0,
}

_PROBE_LOCK = threading.Lock()
_PROBE_CACHE = {}  # (max_edge, quality) -> short sha256 of canonical 16x16 JPEG output


class _InflightSlot:
    __slots__ = ("event", "result", "ok", "was_animated")

    def __init__(self):
        self.event = threading.Event()
        self.result = None
        self.ok = False
        self.was_animated = False


def is_available():
    return bool(_PIL_AVAILABLE)


def pil_version():
    return _PIL_VERSION


def _stat_inc(name, delta=1):
    if not delta:
        return
    with _STATS_LOCK:
        _STATS[name] = int(_STATS.get(name, 0)) + int(delta)


def reset_cache_and_stats():
    """Clear LRU cache and counters (primarily for unit tests)."""
    global _LRU_TOTAL_BYTES
    with _CACHE_LOCK:
        _LRU_CACHE.clear()
        _LRU_TOTAL_BYTES = 0
        _INFLIGHT.clear()
    with _STATS_LOCK:
        for k in list(_STATS):
            _STATS[k] = 0


def _canonical_probe_digest(quality=DEFAULT_QUALITY):
    """Encode a deterministic 16x16 RGB gradient once to verify encoder byte parity across nodes."""
    if not _PIL_AVAILABLE:
        return "unavailable"
    q = max(50, min(95, int(quality or DEFAULT_QUALITY)))
    with _PROBE_LOCK:
        hit = _PROBE_CACHE.get(q)
        if hit:
            return hit
    try:
        img = Image.new("RGB", (16, 16))
        try:
            px = img.load()
            for y in range(16):
                for x in range(16):
                    px[x, y] = ((x * 17) & 255, (y * 17) & 255, ((x + y) * 8) & 255)
            buf = io.BytesIO()
            img.save(
                buf,
                format="JPEG",
                quality=q,
                subsampling=SUBSAMPLING_444,
                optimize=False,
                progressive=False,
            )
            digest = hashlib.sha256(buf.getvalue()).hexdigest()[:12]
        finally:
            img.close()
    except Exception:
        digest = "err"
    with _PROBE_LOCK:
        _PROBE_CACHE[q] = digest
    return digest


def codec_fingerprint(max_edge=DEFAULT_MAX_EDGE, quality=DEFAULT_QUALITY):
    """Cross-node parity fingerprint combining Pillow version, parameters, and encoder probe."""
    me = max(512, min(4096, int(max_edge or DEFAULT_MAX_EDGE)))
    q = max(50, min(95, int(quality or DEFAULT_QUALITY)))
    probe = _canonical_probe_digest(q)
    return "pil=%s|ver=%s|edge=%d|q=%d|sub=%d|alpha=%s|probe=%s" % (
        _PIL_VERSION or "none",
        CODEC_VERSION,
        me,
        q,
        SUBSAMPLING_444,
        ALPHA_POLICY,
        probe,
    )


def codec_status(max_edge=DEFAULT_MAX_EDGE, quality=DEFAULT_QUALITY):
    with _CACHE_LOCK:
        entries = len(_LRU_CACHE)
        cbytes = _LRU_TOTAL_BYTES
    with _STATS_LOCK:
        st = dict(_STATS)
    return {
        "available": _PIL_AVAILABLE,
        "pil_version": _PIL_VERSION,
        "codec_version": CODEC_VERSION,
        "codec_fingerprint": codec_fingerprint(max_edge=max_edge, quality=quality),
        "cache_entries": entries,
        "cache_bytes": cbytes,
        "hits": st["hits"],
        "misses": st["misses"],
        "passthrough": st["passthrough"],
        "compressed": st["compressed"],
        "animated_fixed": st["animated_fixed"],
        "budget_skips": st["budget_skips"],
        "errors": st["errors"],
        "saved_bytes": st["saved_bytes"],
    }


def _parse_data_image(url):
    """Return `(subtype_lower, b64_offset)` if *url* is an inline Base64 image, else None."""
    if not isinstance(url, str) or len(url) < 28:
        return None
    if not (url[:11].lower() == "data:image/"):
        return None
    m = _DATA_IMAGE_HEAD_RE.match(url[:80])
    if m is None:
        return None
    return m.group(1).strip().lower(), m.end()


def _is_gif_candidate(subtype, url, b64_offset):
    if subtype == "gif":
        return True
    head = url[b64_offset:b64_offset + 16].lstrip()
    return head.startswith(ANIMATED_GIF_MAGIC_B64)


def _lru_get(key):
    with _CACHE_LOCK:
        item = _LRU_CACHE.get(key)
        if item is None:
            return False, None
        _LRU_CACHE.move_to_end(key)
        return True, item[0]


def _lru_put(key, value):
    global _LRU_TOTAL_BYTES
    if value is _PASSTHROUGH:
        cost = 64
    elif isinstance(value, str):
        cost = len(value)
        if cost > MAX_SINGLE_CACHED_BYTES:
            return
    else:
        return
    with _CACHE_LOCK:
        prev = _LRU_CACHE.pop(key, None)
        if prev is not None:
            _LRU_TOTAL_BYTES = max(0, _LRU_TOTAL_BYTES - prev[1])
        _LRU_CACHE[key] = (value, cost)
        _LRU_TOTAL_BYTES += cost
        while _LRU_CACHE and (len(_LRU_CACHE) > MAX_CACHE_ENTRIES or _LRU_TOTAL_BYTES > MAX_CACHE_BYTES):
            _, (_, evicted_cost) = _LRU_CACHE.popitem(last=False)
            _LRU_TOTAL_BYTES = max(0, _LRU_TOTAL_BYTES - evicted_cost)


def _encode_deterministic_jpeg(orig_url, b64_offset, max_edge, quality, need_size_compress):
    """Decode Base64 image safely and emit deterministic 4:4:4 JPEG or `_PASSTHROUGH`.

    Returns `(value_or_PASSTHROUGH, was_animated)`.
    Raises on corrupt/unsupported images or decompression bombs (caller fails open).
    """
    b64_part = orig_url[b64_offset:]
    raw_bytes = base64.b64decode(b64_part, validate=False)
    if not raw_bytes or len(raw_bytes) > MAX_DECODED_RAW_BYTES:
        return _PASSTHROUGH, False

    img = None
    transposed = None
    rgb = None
    resized = None
    try:
        # Defense-in-depth pixel bomb check before loading any pixel buffers
        img = Image.open(io.BytesIO(raw_bytes))
        w, h = img.size
        if w <= 0 or h <= 0 or (w * h) > MAX_IMAGE_PIXELS:
            raise ValueError("image exceeds MAX_IMAGE_PIXELS (%dx%d)" % (w, h))

        n_frames = 1
        try:
            n_frames = int(getattr(img, "n_frames", 1) or 1)
        except Exception:
            n_frames = 1
        is_animated = bool(getattr(img, "is_animated", False)) or n_frames > 1

        # Small static GIFs below min_kb do not need re-encoding
        if not is_animated and not need_size_compress:
            return _PASSTHROUGH, False

        if is_animated:
            img.seek(0)

        # Force decode now; header w*h <= MAX_IMAGE_PIXELS was already verified above
        # without mutating the process-global Image.MAX_IMAGE_PIXELS from worker threads.
        img.load()
        transposed = ImageOps.exif_transpose(img)

        work = transposed if transposed is not None else img
        w, h = work.size
        if w <= 0 or h <= 0 or (w * h) > MAX_IMAGE_PIXELS:
            raise ValueError("transposed image exceeds MAX_IMAGE_PIXELS (%dx%d)" % (w, h))

        # Flatten alpha onto solid white in one pass (avoids slow PNG optimize)
        has_alpha = (
            work.mode in ("RGBA", "LA", "PA")
            or (work.mode == "P" and "transparency" in (work.info or {}))
        )
        if has_alpha:
            rgba = work.convert("RGBA")
            try:
                bg = Image.new("RGB", rgba.size, (255, 255, 255))
                bg.paste(rgba, mask=rgba.split()[3])
                rgb = bg
            finally:
                rgba.close()
        elif work.mode != "RGB":
            rgb = work.convert("RGB")
        else:
            rgb = work

        # Downscale only when longest edge exceeds max_edge; never upscale
        cur_w, cur_h = rgb.size
        longest = max(cur_w, cur_h)
        if longest > max_edge:
            scale = float(max_edge) / float(longest)
            new_w = max(1, int(round(cur_w * scale)))
            new_h = max(1, int(round(cur_h * scale)))
            resized = rgb.resize((new_w, new_h), _RESAMPLE_LANCZOS)
            out_img = resized
        else:
            out_img = rgb

        buf = io.BytesIO()
        out_img.save(
            buf,
            format="JPEG",
            quality=quality,
            subsampling=SUBSAMPLING_444,
            optimize=False,
            progressive=False,
        )
        encoded = buf.getvalue()
        if not encoded:
            return _PASSTHROUGH, is_animated

        new_url = "data:image/jpeg;base64," + base64.b64encode(encoded).decode("ascii")
        # Never inflate regular images; animated GIFs must still be replaced to prevent Mistral 400
        if not is_animated and len(new_url) >= len(orig_url):
            return _PASSTHROUGH, False
        return new_url, is_animated
    finally:
        for obj in (resized, rgb, transposed, img):
            if obj is not None:
                try:
                    obj.close()
                except Exception:
                    pass


def compress_data_image_url(
    url,
    max_edge=DEFAULT_MAX_EDGE,
    min_kb=DEFAULT_MIN_KB,
    quality=DEFAULT_QUALITY,
    deadline=None,
):
    """Compress one inline `data:image/...;base64,...` URL deterministically with Singleflight + LRU.

    Returns `(out_url, info_dict)` where `info_dict` has `changed`, `animated_fixed`,
    `cache_hit`, `budget_skipped`, `saved_bytes`. Always fails open to `url`.
    """
    noop = {
        "changed": False,
        "animated_fixed": False,
        "cache_hit": False,
        "budget_skipped": False,
        "saved_bytes": 0,
    }
    if not _PIL_AVAILABLE:
        return url, noop

    parsed = _parse_data_image(url)
    if parsed is None:
        return url, noop
    subtype, b64_offset = parsed
    b64_len = len(url) - b64_offset
    if b64_len <= 0 or b64_len > MAX_INPUT_B64_BYTES:
        return url, noop

    me = max(512, min(4096, int(max_edge or DEFAULT_MAX_EDGE)))
    mkb = max(32, min(4096, int(min_kb or DEFAULT_MIN_KB)))
    q = max(50, min(95, int(quality or DEFAULT_QUALITY)))
    min_b64_len = int(mkb * 1024 * 4 // 3)
    gif_cand = _is_gif_candidate(subtype, url, b64_offset)
    need_size_compress = b64_len >= min_b64_len

    # O(1) skip for small non-GIF images: no SHA256, no LRU pollution
    if not gif_cand and not need_size_compress:
        return url, noop

    # Hash raw Base64 payload bytes directly (OpenSSL C layer releases GIL)
    digest = hashlib.sha256(url[b64_offset:].encode("ascii", "ignore")).hexdigest()
    cache_key = (CODEC_VERSION, digest, me, q, SUBSAMPLING_444, ALPHA_POLICY, bool(need_size_compress))

    found, cached_val = _lru_get(cache_key)
    if found:
        _stat_inc("hits")
        if cached_val is _PASSTHROUGH:
            return url, dict(noop, cache_hit=True)
        saved = max(0, len(url) - len(cached_val))
        return cached_val, {
            "changed": True,
            "animated_fixed": bool(gif_cand),
            "cache_hit": True,
            "budget_skipped": False,
            "saved_bytes": saved,
        }

    # Singleflight claim or join existing in-flight encode for the same key
    leader = False
    with _CACHE_LOCK:
        # Re-check LRU under lock before creating slot
        item = _LRU_CACHE.get(cache_key)
        if item is not None:
            _LRU_CACHE.move_to_end(cache_key)
            _stat_inc("hits")
            cached_val = item[0]
            if cached_val is _PASSTHROUGH:
                return url, dict(noop, cache_hit=True)
            saved = max(0, len(url) - len(cached_val))
            return cached_val, {
                "changed": True,
                "animated_fixed": bool(gif_cand),
                "cache_hit": True,
                "budget_skipped": False,
                "saved_bytes": saved,
            }
        slot = _INFLIGHT.get(cache_key)
        if slot is None:
            slot = _InflightSlot()
            _INFLIGHT[cache_key] = slot
            leader = True

    if not leader:
        wait_timeout = None
        if deadline is not None:
            wait_timeout = deadline - time.monotonic()
            if wait_timeout <= 0:
                _stat_inc("budget_skips")
                return url, dict(noop, budget_skipped=True)
        if not slot.event.wait(timeout=wait_timeout):
            _stat_inc("budget_skips")
            return url, dict(noop, budget_skipped=True)
        if not slot.ok or slot.result is None:
            return url, noop
        _stat_inc("hits")
        if slot.result is _PASSTHROUGH:
            return url, dict(noop, cache_hit=True)
        saved = max(0, len(url) - len(slot.result))
        return slot.result, {
            "changed": True,
            "animated_fixed": bool(slot.was_animated),
            "cache_hit": True,
            "budget_skipped": False,
            "saved_bytes": saved,
        }

    # Leader path: bounded semaphore acquire with strict budget timeout; never cache timeouts/errors
    _stat_inc("misses")
    acquired = False
    try:
        if deadline is not None:
            rem = deadline - time.monotonic()
            if rem <= 0:
                _stat_inc("budget_skips")
                return url, dict(noop, budget_skipped=True)
            acquired = _ENCODE_SEM.acquire(timeout=rem)
        else:
            acquired = _ENCODE_SEM.acquire()

        if not acquired:
            _stat_inc("budget_skips")
            return url, dict(noop, budget_skipped=True)

        result_val, was_animated = _encode_deterministic_jpeg(
            url, b64_offset, me, q, need_size_compress
        )
        _lru_put(cache_key, result_val)
        slot.result = result_val
        slot.was_animated = bool(was_animated)
        slot.ok = True

        if result_val is _PASSTHROUGH:
            _stat_inc("passthrough")
            return url, noop
        saved = max(0, len(url) - len(result_val))
        _stat_inc("compressed")
        if was_animated:
            _stat_inc("animated_fixed")
        if saved > 0:
            _stat_inc("saved_bytes", saved)
        return result_val, {
            "changed": True,
            "animated_fixed": bool(was_animated),
            "cache_hit": False,
            "budget_skipped": False,
            "saved_bytes": saved,
        }
    except Exception:
        _stat_inc("errors")
        return url, noop
    finally:
        if acquired:
            try:
                _ENCODE_SEM.release()
            except Exception:
                pass
        with _CACHE_LOCK:
            if _INFLIGHT.get(cache_key) is slot:
                _INFLIGHT.pop(cache_key, None)
        slot.event.set()


def compress_messages_images(
    messages,
    enabled=False,
    max_edge=DEFAULT_MAX_EDGE,
    min_kb=DEFAULT_MIN_KB,
    quality=DEFAULT_QUALITY,
    budget_seconds=DEFAULT_REQUEST_BUDGET_SECONDS,
):
    """Copy-on-write compress inline Base64 images in normalized Mistral *messages*.

    Always counts and returns `retained_images` (all `image_url` blocks including
    external URLs) so callers can enforce semantic timeout floors accurately.

    Priority scheduling under *budget_seconds*:
      1. Animated GIF candidates (MIME or `R0lGOD` magic) — always processed first
         with a dedicated minimum time floor so Mistral 400 errors are avoided.
      2. Uncached/cached non-GIF images >= `min_kb` — sorted by URL length descending
         (largest payload reduction first). Once *budget_seconds* expires, remaining
         non-GIF images still check LRU hits in O(1) and otherwise fail-open verbatim.
    """
    stats = {
        "retained_images": 0,
        "compressed": 0,
        "animated_fixed": 0,
        "cache_hits": 0,
        "budget_skips": 0,
        "saved_bytes": 0,
    }
    if not isinstance(messages, list) or not messages:
        return messages, stats

    me = max(512, min(4096, int(max_edge or DEFAULT_MAX_EDGE)))
    mkb = max(32, min(4096, int(min_kb or DEFAULT_MIN_KB)))
    q = max(50, min(95, int(quality or DEFAULT_QUALITY)))
    min_b64_len = int(mkb * 1024 * 4 // 3)

    gif_slots = []
    regular_slots = []

    for mi, msg in enumerate(messages):
        if not isinstance(msg, dict) or not isinstance(msg.get("content"), list):
            continue
        for pi, part in enumerate(msg["content"]):
            if not isinstance(part, dict) or part.get("type") != "image_url":
                continue
            iu = part.get("image_url")
            url = iu.get("url") if isinstance(iu, dict) else (iu if isinstance(iu, str) else "")
            if not isinstance(url, str) or not url:
                continue
            stats["retained_images"] += 1
            if not enabled or not _PIL_AVAILABLE:
                continue
            parsed = _parse_data_image(url)
            if parsed is None:
                continue
            subtype, b64_offset = parsed
            b64_len = len(url) - b64_offset
            if b64_len <= 0 or b64_len > MAX_INPUT_B64_BYTES:
                continue
            if _is_gif_candidate(subtype, url, b64_offset):
                gif_slots.append((mi, pi, url))
            elif b64_len >= min_b64_len:
                regular_slots.append((mi, pi, url))

    if not enabled or not _PIL_AVAILABLE or (not gif_slots and not regular_slots):
        return messages, stats

    now_mono = time.monotonic()
    budget = max(0.1, float(budget_seconds if budget_seconds is not None else DEFAULT_REQUEST_BUDGET_SECONDS))
    req_deadline = now_mono + budget
    # Give animated GIFs a dedicated floor so a tight overall budget cannot re-introduce 400s
    gif_deadline = max(req_deadline, now_mono + 1.5)

    replacements = {}  # (mi, pi) -> new_url

    # 1. Animated GIF candidates first (highest priority)
    for mi, pi, url in gif_slots:
        new_url, info = compress_data_image_url(
            url, max_edge=me, min_kb=mkb, quality=q, deadline=gif_deadline
        )
        if info["changed"]:
            replacements[(mi, pi)] = new_url
            stats["compressed"] += 1
            stats["saved_bytes"] += info["saved_bytes"]
        if info["animated_fixed"]:
            stats["animated_fixed"] += 1
        if info["cache_hit"]:
            stats["cache_hits"] += 1
        if info["budget_skipped"]:
            stats["budget_skips"] += 1

    # 2. Regular large images sorted largest-first; after deadline only O(1) LRU hits apply
    regular_slots.sort(key=lambda item: len(item[2]), reverse=True)
    for mi, pi, url in regular_slots:
        if time.monotonic() >= req_deadline:
            # Check O(1) LRU hit without blocking or decoding; fail open on miss
            parsed = _parse_data_image(url)
            if parsed is not None:
                _, b64_off = parsed
                digest = hashlib.sha256(url[b64_off:].encode("ascii", "ignore")).hexdigest()
                ckey = (CODEC_VERSION, digest, me, q, SUBSAMPLING_444, ALPHA_POLICY, True)
                found, cached_val = _lru_get(ckey)
                if found:
                    _stat_inc("hits")
                    stats["cache_hits"] += 1
                    if cached_val is not _PASSTHROUGH:
                        replacements[(mi, pi)] = cached_val
                        stats["compressed"] += 1
                        stats["saved_bytes"] += max(0, len(url) - len(cached_val))
                    continue
            _stat_inc("budget_skips")
            stats["budget_skips"] += 1
            continue

        new_url, info = compress_data_image_url(
            url, max_edge=me, min_kb=mkb, quality=q, deadline=req_deadline
        )
        if info["changed"]:
            replacements[(mi, pi)] = new_url
            stats["compressed"] += 1
            stats["saved_bytes"] += info["saved_bytes"]
        if info["cache_hit"]:
            stats["cache_hits"] += 1
        if info["budget_skipped"]:
            stats["budget_skips"] += 1

    if not replacements:
        return messages, stats

    # Copy-on-write rebuild only touched messages/parts
    touched_msgs = {mi for (mi, _pi) in replacements}
    out = []
    for mi, msg in enumerate(messages):
        if mi not in touched_msgs:
            out.append(msg)
            continue
        copied_msg = dict(msg)
        new_parts = list(msg["content"])
        for pi in range(len(new_parts)):
            rep = replacements.get((mi, pi))
            if rep is not None:
                part_copy = dict(new_parts[pi])
                part_copy["image_url"] = {"url": rep}
                new_parts[pi] = part_copy
        copied_msg["content"] = new_parts
        out.append(copied_msg)
    return out, stats

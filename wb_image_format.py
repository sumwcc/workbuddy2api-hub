# -*- coding: utf-8 -*-
"""Vision image format compatibility.

Some model providers only accept png/jpeg/webp/gif. This module detects the
real format from magic bytes (never the extension alone) and converts the
unsupported union (TIFF/SVG/AVIF/HEIC/BMP/JP2/ICO/TGA) according to
``image_format_policy`` (off/png/jpeg/auto).

Conversion prefers in-process Pillow (C-accelerated, GIL-releasing, zero
subprocess overhead, full BMP/TIFF/ICO/TGA/JP2 coverage) when installed; pure
stdlib BMP->PNG provides a zero-dependency fallback when Pillow is absent, and
verified ImageMagick (``magick``/``convert``) / ``ffmpeg`` serve remaining
formats under strict security and resource guardrails.
"""
import base64
import io
import os
import re
import shutil
import struct
import subprocess
import tempfile
import threading
import time
import zlib

POLICIES = ("off", "png", "jpeg", "auto")
DEFAULT_POLICY = "auto"
POLICY_ENV = "IMAGE_FORMAT_POLICY"

#: Formats the providers already accept; leave untouched.
NATIVE_FORMATS = ("png", "jpeg", "gif", "webp")
#: Formats we convert when policy != off.
TARGET_FORMATS = ("tiff", "svg", "avif", "heic", "heif", "bmp", "jp2", "ico", "tga")

FORMAT_BY_MIME = {
    "image/png": "png", "image/jpeg": "jpeg", "image/jpg": "jpeg",
    "image/gif": "gif", "image/webp": "webp",
    "image/tiff": "tiff", "image/tif": "tiff",
    "image/svg+xml": "svg", "image/svg": "svg",
    "image/avif": "avif",
    "image/heic": "heic", "image/heif": "heic",
    "image/bmp": "bmp", "image/x-ms-bmp": "bmp", "image/x-bmp": "bmp",
    "image/jp2": "jp2", "image/jpeg2000": "jp2", "image/jpx": "jp2",
    "image/x-icon": "ico", "image/vnd.microsoft.icon": "ico", "image/ico": "ico",
    "image/x-tga": "tga", "image/tga": "tga",
}
MIME_BY_FORMAT = {
    "png": "image/png", "jpeg": "image/jpeg", "gif": "image/gif",
    "webp": "image/webp", "tiff": "image/tiff", "svg": "image/svg+xml",
    "avif": "image/avif", "heic": "image/heic", "bmp": "image/bmp",
    "jp2": "image/jp2", "ico": "image/x-icon", "tga": "image/x-tga",
}
EXT_BY_FORMAT = {
    "png": "png", "jpeg": "jpg", "gif": "gif", "webp": "webp",
    "tiff": "tiff", "svg": "svg", "avif": "avif", "heic": "heic",
    "bmp": "bmp", "jp2": "jp2", "ico": "ico", "tga": "tga",
}

#: Limits protect against decompression bombs / memory exhaustion / worker starvation.
MAX_INPUT_BYTES = int(os.environ.get("IMAGE_CONVERT_MAX_BYTES", str(32 * 1024 * 1024)))
MAX_PIXELS = int(os.environ.get("IMAGE_CONVERT_MAX_PIXELS", str(40_000_000)))
CONVERT_TIMEOUT = float(os.environ.get("IMAGE_CONVERT_TIMEOUT", "20"))
SEMAPHORE_WAIT_TIMEOUT = float(os.environ.get("IMAGE_CONVERT_WAIT_TIMEOUT", "8"))
REQUEST_CONVERT_BUDGET = float(os.environ.get("IMAGE_CONVERT_REQUEST_BUDGET", "15"))
JPEG_QUALITY = int(os.environ.get("IMAGE_CONVERT_JPEG_QUALITY", "85"))
JPEG_BACKGROUND = os.environ.get("IMAGE_CONVERT_JPEG_BACKGROUND", "white")
_SEMAPHORE = threading.BoundedSemaphore(max(1, int(os.environ.get("IMAGE_CONVERT_CONCURRENCY", "2"))))
_PROBE_LOCK = threading.Lock()
_LOGGER = None

#: Strict SVG SSRF / XXE / LFI guardrail patterns (blocks external href, DOCTYPE/ENTITY, scripts, url()).
_SVG_DANGEROUS_TAG_RE = re.compile(
    r"<!\s*(?:doctype|entity)|<\s*(?:script|foreignobject|iframe|object|embed|applet)\b"
    r"|xi\s*:\s*include|<\?\s*xml-stylesheet|@import\b",
    re.IGNORECASE,
)
_SVG_EXTERNAL_HREF_RE = re.compile(
    r"(?:xlink\s*:\s*)?href\s*=\s*(?:['\"]\s*(?!#)|(?![\s'\"]*#))",
    re.IGNORECASE,
)
_SVG_EXTERNAL_URL_RE = re.compile(
    r"\burl\s*\(\s*['\"]?\s*(?!#)",
    re.IGNORECASE,
)


class ImageConversionError(Exception):
    def __init__(self, src, dst, reason):
        self.src, self.dst, self.reason = src, dst, reason
        super(ImageConversionError, self).__init__(
            "unsupported_image_conversion: %s -> %s %s" % (src, dst, reason)
        )


class ImageConversionBusyError(ImageConversionError):
    """Raised when conversion semaphore or per-request time budget is exhausted."""


class _PixelLimitExceeded(ValueError):
    """Internal sentinel: never swallow decompression-bomb / pixel-cap violations."""


def set_logger(fn):
    global _LOGGER
    _LOGGER = fn


def _emit(event):
    if _LOGGER is None:
        return
    try:
        _LOGGER(event)
    except Exception:
        pass


def policy(accounts_dir=None, override=None):
    """Resolve off/png/jpeg/auto. Env wins over settings; bad values fall back."""
    raw = override
    if raw is None:
        raw = os.environ.get(POLICY_ENV)
    if raw is None or str(raw).strip() == "":
        try:
            import wb_settings
            raw = wb_settings.image_format_policy(accounts_dir) if accounts_dir else DEFAULT_POLICY
        except Exception:
            raw = DEFAULT_POLICY
    value = str(raw or "").strip().lower()
    if value not in POLICIES:
        _emit({"event": "image_format_policy_invalid", "value": str(raw)[:32],
               "fallback": DEFAULT_POLICY})
        return DEFAULT_POLICY
    return value


def format_from_mime(mime):
    return FORMAT_BY_MIME.get(str(mime or "").split(";")[0].strip().lower(), "")


def sniff_format(data, declared_mime=""):
    """Magic-byte detection; declared MIME only breaks ties (TGA/HEIF brands)."""
    if not data:
        return format_from_mime(declared_mime)
    head = data[:64]
    if head.startswith(b"\x89PNG\r\n\x1a\n"):
        return "png"
    if head.startswith(b"\xff\xd8\xff"):
        return "jpeg"
    if head[:6] in (b"GIF87a", b"GIF89a"):
        return "gif"
    if head[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "webp"
    if head.startswith(b"BM"):
        return "bmp"
    if head[:4] in (b"II*\x00", b"MM\x00*"):
        return "tiff"
    if data[:12] == b"\x00\x00\x00\x0cjP  \r\n\x87\n":
        return "jp2"
    if head[:4] == b"\x00\x00\x01\x00":
        return "ico"
    if len(data) >= 12 and data[4:8] == b"ftyp":
        brand = data[8:12].lower()
        if brand in (b"avif", b"avis"):
            return "avif"
        if brand in (b"heic", b"heix", b"hevc", b"hevx", b"heim", b"heis",
                     b"hevm", b"hevs", b"mif1", b"msf1"):
            return "heic"
    text = data[:1024].lstrip(b"\xef\xbb\xbf \t\r\n").lower()
    if text.startswith(b"<?xml") or text.startswith(b"<svg") or b"<svg" in text:
        return "svg"
    if data[-18:] == b"TRUEVISION-XFILE.\x00":
        return "tga"
    declared = format_from_mime(declared_mime)
    if declared == "tga" and len(data) >= 18:
        return "tga"
    return declared


def _validate_svg_safe(data):
    """Reject SVG documents with XXE/DOCTYPE/script/external href or url() SSRF/LFI vectors."""
    if b"\x00" in data:
        raise ValueError("svg contains null byte")
    text = data.decode("utf-8", "replace")
    if _SVG_DANGEROUS_TAG_RE.search(text):
        raise ValueError("svg contains forbidden directive or active element")
    if _SVG_EXTERNAL_HREF_RE.search(text):
        raise ValueError("svg contains forbidden external href")
    if _SVG_EXTERNAL_URL_RE.search(text):
        raise ValueError("svg contains forbidden external url()")


# ---------------------------------------------------------------- PNG writer
def _png_chunk(tag, payload):
    return (struct.pack(">I", len(payload)) + tag + payload
            + struct.pack(">I", zlib.crc32(tag + payload) & 0xFFFFFFFF))


def _png_encode(width, height, rows, has_alpha):
    color_type = 6 if has_alpha else 2
    raw = bytearray()
    for row in rows:
        raw.append(0)
        raw.extend(row)
    ihdr = struct.pack(">IIBBBBB", width, height, 8, color_type, 0, 0, 0)
    return (b"\x89PNG\r\n\x1a\n" + _png_chunk(b"IHDR", ihdr)
            + _png_chunk(b"IDAT", zlib.compress(bytes(raw), 6))
            + _png_chunk(b"IEND", b""))


def _bmp_to_png(data):
    """Pure-stdlib fallback for uncompressed 24/32-bit BI_RGB BMPs."""
    if len(data) < 54 or data[:2] != b"BM":
        raise ValueError("not a BMP file")
    offset = struct.unpack_from("<I", data, 10)[0]
    header = struct.unpack_from("<I", data, 14)[0]
    width = struct.unpack_from("<i", data, 18)[0]
    height = struct.unpack_from("<i", data, 22)[0]
    planes = struct.unpack_from("<H", data, 26)[0]
    bpp = struct.unpack_from("<H", data, 28)[0]
    compression = struct.unpack_from("<I", data, 30)[0] if header >= 40 else 0
    # Only BI_RGB (compression == 0) guarantees standard BGR(A) channel order.
    if planes != 1 or width <= 0 or height == 0 or compression != 0 or bpp not in (24, 32):
        raise ValueError("unsupported BMP variant")
    topdown = height < 0
    height = abs(height)
    if width * height > MAX_PIXELS:
        raise _PixelLimitExceeded("pixels exceed %d" % MAX_PIXELS)
    row_size = ((bpp * width + 31) // 32) * 4
    if offset + row_size * height > len(data):
        raise ValueError("truncated BMP")
    rows, alpha_used, has_alpha = [], False, bpp == 32
    for y in range(height):
        src_y = y if topdown else height - 1 - y
        base = offset + src_y * row_size
        row = bytearray()
        for x in range(width):
            pos = base + x * (bpp // 8)
            b, g, r = data[pos], data[pos + 1], data[pos + 2]
            if bpp == 32:
                a = data[pos + 3]
                alpha_used = alpha_used or bool(a)
                row.extend((r, g, b, a))
            else:
                row.extend((r, g, b))
        rows.append(bytes(row))
    if has_alpha and not alpha_used:
        rows = [bytes(v for i, v in enumerate(row) if i % 4 != 3) for row in rows]
        has_alpha = False
    return _png_encode(width, height, rows, has_alpha)


# ---------------------------------------------------------------- conversion
_CONVERTER_CACHE = None
_PIL_MODS = False  # False = unprobed, None = unavailable, (Image, ImageOps) tuple


def _force_no_convert():
    return str(os.environ.get("WB_TEST_FORCE_NO_CONVERT") or "").strip().lower() in ("1", "true", "yes")


def _pil_modules():
    """Return (PIL.Image, PIL.ImageOps) or None, probed once under _PROBE_LOCK."""
    global _PIL_MODS
    if _force_no_convert():
        return None
    cached = _PIL_MODS
    if cached is not False:
        return cached
    with _PROBE_LOCK:
        if _PIL_MODS is not False:
            return _PIL_MODS
        try:
            from PIL import Image as _pil_img, ImageOps as _pil_ops
            # Set process-wide ceiling once at init so worker threads never race on global state.
            cur_max = getattr(_pil_img, "MAX_IMAGE_PIXELS", 0) or 0
            if int(cur_max) < MAX_PIXELS:
                _pil_img.MAX_IMAGE_PIXELS = MAX_PIXELS
            _PIL_MODS = (_pil_img, _pil_ops)
        except Exception:
            _PIL_MODS = None
        return _PIL_MODS


def _pil_image_module():
    mods = _pil_modules()
    return mods[0] if mods is not None else None


def _converter_available():
    """Return 'magick' / 'convert' / 'ffmpeg' / None, ImageMagick verified under _PROBE_LOCK.

    注意：Windows 自带 NTFS 的 convert.exe（同名），不能只看 shutil.which；
    必须 `-version` 输出里含 "ImageMagick" 才算数。ImageMagick 7 优先用 `magick`。
    """
    global _CONVERTER_CACHE
    if _force_no_convert():
        return None
    if _CONVERTER_CACHE is not None:
        return _CONVERTER_CACHE or None
    with _PROBE_LOCK:
        if _CONVERTER_CACHE is not None:
            return _CONVERTER_CACHE or None
        chosen = ""
        if shutil.which("magick"):
            chosen = "magick"
        else:
            cvt = shutil.which("convert")
            if cvt:
                try:
                    proc = subprocess.run([cvt, "-version"], capture_output=True, timeout=5)
                    blob = (proc.stdout or b"") + (proc.stderr or b"")
                    if b"ImageMagick" in blob:
                        chosen = "convert"
                except Exception:
                    pass
        if not chosen and shutil.which("ffmpeg"):
            chosen = "ffmpeg"
        _CONVERTER_CACHE = chosen
        return chosen or None


def _has_any_converter():
    return (_pil_modules() is not None) or (_converter_available() is not None)


def _identify_pil(data):
    mods = _pil_modules()
    if mods is None:
        raise RuntimeError("pillow unavailable")
    pil_img, _pil_ops = mods
    bomb_exc = getattr(pil_img, "DecompressionBombError", Exception)
    try:
        with pil_img.open(io.BytesIO(data)) as img:
            width, height = img.size
            if width <= 0 or height <= 0:
                raise ValueError("invalid image dimensions")
            if width * height > MAX_PIXELS:
                raise _PixelLimitExceeded("pixels exceed %d" % MAX_PIXELS)
            has_alpha = (img.mode in ("RGBA", "LA", "PA")) or ("transparency" in (img.info or {}))
            opaque = not has_alpha
            colors = 0
            if width * height <= 4_000_000:
                sample = None
                try:
                    sample = img.convert("RGB") if img.mode not in ("RGB", "L", "P") else img
                    palette = sample.getcolors(maxcolors=4097)
                    colors = len(palette) if palette is not None else 4097
                except bomb_exc as exc:
                    raise _PixelLimitExceeded("pixels exceed %d (%s)" % (MAX_PIXELS, exc))
                except Exception:
                    colors = 0
                finally:
                    if sample is not None and sample is not img:
                        try:
                            sample.close()
                        except Exception:
                            pass
            return {"width": int(width), "height": int(height),
                    "opaque": opaque, "colors": int(colors)}
    except _PixelLimitExceeded:
        raise
    except bomb_exc as exc:
        raise _PixelLimitExceeded("pixels exceed %d (%s)" % (MAX_PIXELS, exc))


def _convert_pil(data, dst):
    mods = _pil_modules()
    if mods is None:
        raise RuntimeError("pillow unavailable")
    pil_img, pil_ops = mods
    bomb_exc = getattr(pil_img, "DecompressionBombError", Exception)
    try:
        with pil_img.open(io.BytesIO(data)) as img:
            width, height = img.size
            if width <= 0 or height <= 0:
                raise ValueError("invalid image dimensions")
            if width * height > MAX_PIXELS:
                raise _PixelLimitExceeded("pixels exceed %d" % MAX_PIXELS)
            if int(getattr(img, "n_frames", 1) or 1) > 1:
                try:
                    img.seek(0)
                except Exception:
                    pass
            img.load()
            transposed = None
            frame = None
            rgba = None
            rgb = None
            try:
                transposed = pil_ops.exif_transpose(img)
                work = transposed if transposed is not None else img
                tw, th = work.size
                if tw <= 0 or th <= 0 or (tw * th) > MAX_PIXELS:
                    raise _PixelLimitExceeded("pixels exceed %d" % MAX_PIXELS)
                out = io.BytesIO()
                if dst == "png":
                    frame = work if work.mode in ("RGB", "RGBA", "L", "LA", "P") else work.convert("RGBA")
                    frame.save(out, format="PNG")
                elif dst == "jpeg":
                    if work.mode in ("RGBA", "LA", "PA") or ("transparency" in (work.info or {})):
                        rgba = work.convert("RGBA")
                        rgb = pil_img.new("RGB", rgba.size, JPEG_BACKGROUND)
                        rgb.paste(rgba, mask=rgba.split()[-1])
                    else:
                        rgb = work if work.mode == "RGB" else work.convert("RGB")
                    rgb.save(out, format="JPEG", quality=JPEG_QUALITY)
                else:
                    raise ValueError("unsupported target format %s" % dst)
                return out.getvalue()
            finally:
                for obj in (rgb, rgba, frame, transposed):
                    if obj is not None and obj is not img:
                        try:
                            obj.close()
                        except Exception:
                            pass
    except _PixelLimitExceeded:
        raise
    except bomb_exc as exc:
        raise _PixelLimitExceeded("pixels exceed %d (%s)" % (MAX_PIXELS, exc))


_IM_LIMIT_ARGS = ["-limit", "memory", "256MiB", "-limit", "map", "512MiB", "-limit", "area", "160MP"]


def _identify(path):
    fmt = "%w %h %[opaque] %[colors]"
    attempts = []
    if not _force_no_convert():
        if shutil.which("identify"):
            attempts.append(["identify"] + _IM_LIMIT_ARGS + ["-format", fmt + "\n", path + "[0]"])
        conv = _converter_available()
        if conv == "magick":
            attempts.append(["magick", "identify"] + _IM_LIMIT_ARGS + ["-format", fmt + "\n", path + "[0]"])
            attempts.append(["magick"] + _IM_LIMIT_ARGS + [path + "[0]", "-format", fmt, "info:"])
        elif conv == "convert":
            attempts.append(["convert"] + _IM_LIMIT_ARGS + [path + "[0]", "-format", fmt, "info:"])
    last = "identify failed"
    for cmd in attempts:
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, timeout=CONVERT_TIMEOUT)
        except Exception as exc:
            last = str(exc)[:160]
            continue
        out = (proc.stdout or "").strip()
        if proc.returncode == 0 and out:
            parts = out.splitlines()[0].split()
            if len(parts) >= 4 and parts[0].isdigit() and parts[1].isdigit():
                opaque, colors = parts[2], parts[3]
                return {"width": int(parts[0]), "height": int(parts[1]),
                        "opaque": opaque.lower() == "true",
                        "colors": int(colors) if colors.isdigit() else 0}
        last = (proc.stderr or "identify failed").strip()[:160]
    raise RuntimeError(last)


def _auto_target(fmt, info):
    if not info["opaque"]:
        return "png"
    if fmt in ("svg", "ico"):
        return "png"
    # 尺寸未知（identify 不可用或读不出）时无法判断照片/线条图，回退 PNG：
    # PNG 无外部编码器依赖、无损且体积可控，比在无 ImageMagick 环境里猜 jpeg 更安全。
    if not info.get("width") or not info.get("height"):
        return "png"
    if info["colors"] and info["colors"] <= 4096:
        return "png"           # screenshot / UI / line art / text
    return "jpeg"


def _convert(data, src, dst, info):
    """Pillow 优先（C 加速、释放 GIL、支持全变体 BMP/TIFF/ICO/TGA）；回退 stdlib BMP / ImageMagick / ffmpeg。"""
    if src == "svg":
        _validate_svg_safe(data)
    pil_err = None
    if src != "svg" and _pil_modules() is not None:
        try:
            return _convert_pil(data, dst)
        except _PixelLimitExceeded:
            raise
        except Exception as exc:
            pil_err = str(exc)[:160]
    bmp_err = None
    if src == "bmp" and dst == "png":
        try:
            return _bmp_to_png(data)
        except _PixelLimitExceeded:
            raise
        except Exception as exc:
            bmp_err = str(exc)[:160]
    conv = _converter_available()
    if conv is None:
        detail = bmp_err or pil_err
        if detail:
            raise RuntimeError("image conversion failed (%s) and no external converter" % detail)
        raise RuntimeError("no image converter available (pillow/convert/ffmpeg)")
    if conv == "ffmpeg":
        if src == "svg":
            raise RuntimeError("ffmpeg does not safely render svg")
        w, h = int(info.get("width") or 0), int(info.get("height") or 0)
        if w <= 0 or h <= 0 or (w * h) > MAX_PIXELS:
            raise RuntimeError("refusing unprobed or oversized image on ffmpeg fallback")
    work = tempfile.mkdtemp(prefix="wbimg-")
    src_path = os.path.join(work, "in." + EXT_BY_FORMAT.get(src, "img"))
    dst_path = os.path.join(work, "out." + EXT_BY_FORMAT[dst])
    try:
        with open(src_path, "wb") as fh:
            fh.write(data)
        source = src_path + ("[0]" if src in ("tiff", "ico") else "")
        if conv in ("magick", "convert"):
            cmd = ([conv, "convert"] if conv == "magick" else ["convert"])
            cmd += _IM_LIMIT_ARGS + [source]
            if dst == "jpeg":
                cmd += ["-background", JPEG_BACKGROUND, "-alpha", "remove", "-alpha", "off",
                        "-quality", str(JPEG_QUALITY)]
            cmd.append(dst_path)
            proc = subprocess.run(cmd, capture_output=True, timeout=CONVERT_TIMEOUT)
            if proc.returncode != 0:
                raise RuntimeError((proc.stderr or b"convert failed").decode("utf-8", "replace").strip()[:160])
        elif conv == "ffmpeg":
            codec = "png" if dst == "png" else "mjpeg"
            proc = subprocess.run(
                ["ffmpeg", "-protocol_whitelist", "file", "-v", "error", "-y",
                 "-i", src_path, "-frames:v", "1", "-c:v", codec, dst_path],
                capture_output=True, timeout=CONVERT_TIMEOUT,
            )
            if proc.returncode != 0:
                raise RuntimeError((proc.stderr or b"ffmpeg failed").decode("utf-8", "replace").strip()[:160])
        else:
            raise RuntimeError("no image converter available (pillow/convert/ffmpeg)")
        with open(dst_path, "rb") as fh:
            return fh.read()
    finally:
        shutil.rmtree(work, ignore_errors=True)


def convert_bytes(data, declared_mime="", policy_name=None, accounts_dir=None, deadline=None):
    """Return (data, mime, src_format, dst_format or '') after policy handling."""
    policy_name = policy(accounts_dir, override=policy_name)
    src = sniff_format(data, declared_mime)
    if not src or policy_name == "off" or src in NATIVE_FORMATS:
        return data, MIME_BY_FORMAT.get(src, declared_mime or "application/octet-stream"), src, ""
    if src not in TARGET_FORMATS:
        return data, MIME_BY_FORMAT.get(src, declared_mime or "application/octet-stream"), src, ""
    if len(data) > MAX_INPUT_BYTES:
        raise ImageConversionError(src, policy_name, "input exceeds %d bytes" % MAX_INPUT_BYTES)
    if src == "svg":
        try:
            _validate_svg_safe(data)
        except Exception as exc:
            raise ImageConversionError(src, policy_name, str(exc)[:160])
    if not _has_any_converter() and src != "bmp":
        raise ImageConversionError(src, policy_name, "no image converter available")
    if deadline is not None:
        rem = float(deadline) - time.monotonic()
        if rem <= 0.0:
            raise ImageConversionBusyError(src, policy_name, "request image conversion budget exceeded")
        wait_timeout = min(SEMAPHORE_WAIT_TIMEOUT, rem)
    else:
        wait_timeout = SEMAPHORE_WAIT_TIMEOUT
    if not _SEMAPHORE.acquire(timeout=max(0.0, wait_timeout)):
        raise ImageConversionBusyError(src, policy_name, "image conversion queue busy; retry shortly")
    started = time.time()
    try:
        info = None
        if src != "svg" and _pil_modules() is not None:
            try:
                info = _identify_pil(data)
            except _PixelLimitExceeded as exc:
                raise ImageConversionError(src, policy_name, str(exc)[:160])
            except Exception:
                info = None
        if info is None and _converter_available() is not None:
            probe_path = None
            try:
                with tempfile.NamedTemporaryFile(suffix="." + EXT_BY_FORMAT.get(src, "img"), delete=False) as fh:
                    probe_path = fh.name
                    fh.write(data)
                try:
                    info = _identify(probe_path)
                except Exception:
                    info = None
            except OSError:
                info = None
            finally:
                if probe_path:
                    try:
                        os.unlink(probe_path)
                    except OSError:
                        pass
        if info is None:
            info = {"width": 0, "height": 0, "opaque": True, "colors": 0}
        if info["width"] and info["height"] and info["width"] * info["height"] > MAX_PIXELS:
            raise ImageConversionError(src, policy_name, "pixels exceed %d" % MAX_PIXELS)
        dst = _auto_target(src, info) if policy_name == "auto" else policy_name
        try:
            out = _convert(data, src, dst, info)
        except ImageConversionError:
            raise
        except Exception as exc:
            raise ImageConversionError(src, dst, str(exc)[:160])
        elapsed = int((time.time() - started) * 1000)
        _emit({"event": "image_format_converted", "src": src, "dst": dst,
               "policy": policy_name, "src_bytes": len(data), "dst_bytes": len(out),
               "elapsed_ms": elapsed, "width": info["width"], "height": info["height"]})
        return out, MIME_BY_FORMAT[dst], src, dst
    finally:
        _SEMAPHORE.release()


def _peek_b64_head(payload, max_b64_chars=1408):
    """Decode only the first ~1056 bytes of a base64 payload for O(1) magic sniffing (incl. SVG)."""
    compact = "".join(payload[: max_b64_chars * 2].split())[:max_b64_chars]
    usable = (len(compact) // 4) * 4
    if usable <= 0:
        return b""
    try:
        return base64.b64decode(compact[:usable], validate=False)
    except Exception:
        return b""


def _peek_b64_has_tga_footer(payload):
    """Check whether the end of a base64 payload carries the TGA footer signature."""
    if len(payload) < 24:
        return False
    tail = "".join(payload[-64:].split())
    # Align tail to 4-char boundary from the right to decode trailing bytes cleanly.
    rem = len(tail) % 4
    if rem:
        tail = tail[rem:]
    if len(tail) < 24:
        return False
    try:
        raw_tail = base64.b64decode(tail, validate=False)
    except Exception:
        return False
    return raw_tail.endswith(b"TRUEVISION-XFILE.\x00")


def _check_b64_length(payload, src, policy_name):
    max_b64_len = (MAX_INPUT_BYTES * 4 // 3) + 64
    if len(payload) <= max_b64_len:
        return
    if len(payload) > max_b64_len * 2:
        raise ImageConversionError(src, policy_name, "input exceeds %d bytes" % MAX_INPUT_BYTES)
    ws = payload.count(" ") + payload.count("\n") + payload.count("\r") + payload.count("\t")
    if (len(payload) - ws) > max_b64_len:
        raise ImageConversionError(src, policy_name, "input exceeds %d bytes" % MAX_INPUT_BYTES)


def _convert_b64_blob(b64_payload, declared_mime, policy_name, accounts_dir=None, deadline=None):
    """Convert raw base64 image string if sniffed format is in TARGET_FORMATS.

    Returns (new_b64, out_mime, info) or (None, None, None) if untouched.
    """
    if not isinstance(b64_payload, str) or not b64_payload:
        return None, None, None
    policy_name = policy(accounts_dir, override=policy_name)
    if policy_name == "off":
        return None, None, None
    prefix = _peek_b64_head(b64_payload)
    src = sniff_format(prefix, declared_mime)
    if (not src or src in NATIVE_FORMATS) and _peek_b64_has_tga_footer(b64_payload):
        src = "tga"
    if not src or src in NATIVE_FORMATS or src not in TARGET_FORMATS:
        return None, None, None
    _check_b64_length(b64_payload, src, policy_name)
    try:
        raw = base64.b64decode(b64_payload, validate=False)
    except Exception:
        return None, None, None
    data, out_mime, src_fmt, dst = convert_bytes(
        raw, declared_mime, policy_name, accounts_dir, deadline=deadline)
    if not dst:
        return None, None, None
    return base64.b64encode(data).decode("ascii"), out_mime, {
        "src": src_fmt, "dst": dst, "src_bytes": len(raw), "dst_bytes": len(data)}


def normalize_data_url(url, policy_name=None, accounts_dir=None, deadline=None):
    """Convert a data:image/...;base64 URL; return (url, info or None)."""
    if not isinstance(url, str) or not url.lower().startswith("data:image/"):
        return url, None
    policy_name = policy(accounts_dir, override=policy_name)
    if policy_name == "off":
        return url, None
    head, sep, payload = url.partition(",")
    if not sep or "base64" not in head.lower():
        return url, None
    mime = head[5:].split(";")[0].strip().lower()
    new_b64, out_mime, info = _convert_b64_blob(
        payload, mime, policy_name, accounts_dir, deadline=deadline)
    if not info:
        return url, None
    return "data:%s;base64,%s" % (out_mime, new_b64), info


def _normalize_content_parts(parts, policy_name, accounts_dir, deadline=None, _depth=0):
    if _depth > 8:
        return 0
    count = 0
    for part in parts or ():
        if not isinstance(part, dict):
            continue
        ptype = str(part.get("type") or "")
        # Recursive traversal for Anthropic tool_result / nested multimodal content blocks
        if ptype == "tool_result" and isinstance(part.get("content"), list):
            count += _normalize_content_parts(
                part["content"], policy_name, accounts_dir, deadline=deadline, _depth=_depth + 1)
            continue
        # Anthropic / Responses base64 source blocks (works regardless of media_type prefix, zero URL concat copy)
        if ptype in ("image", "input_image") and isinstance(part.get("source"), dict):
            source = part["source"]
            if str(source.get("type") or "") == "base64" and isinstance(source.get("data"), str) and source["data"]:
                mime = str(source.get("media_type") or "image/png")
                new_b64, out_mime, info = _convert_b64_blob(
                    source["data"], mime, policy_name, accounts_dir, deadline=deadline)
                if info:
                    source["media_type"] = out_mime
                    source["data"] = new_b64
                    count += 1
        # Flat {"type": "image", "data": "...", "mimeType"/"mime_type": "..."} shape
        if ptype in ("image", "input_image") and isinstance(part.get("data"), str) and part["data"]:
            mime_key = "mimeType" if "mimeType" in part else ("mime_type" if "mime_type" in part else "mimeType")
            mime = str(part.get("mimeType") or part.get("mime_type") or "image/png")
            new_b64, out_mime, info = _convert_b64_blob(
                part["data"], mime, policy_name, accounts_dir, deadline=deadline)
            if info:
                part[mime_key] = out_mime
                part["data"] = new_b64
                count += 1
        # OpenAI / Responses image_url / url fields (write back to exact field that supplied url)
        holder = part.get("image_url")
        url = None
        url_slot = None
        if isinstance(holder, dict) and isinstance(holder.get("url"), str):
            url = holder["url"]
            url_slot = "image_url_dict"
        elif isinstance(holder, str):
            url = holder
            url_slot = "image_url_str"
        elif isinstance(part.get("url"), str):
            url = part["url"]
            url_slot = "url"
        if url is not None:
            new_url, info = normalize_data_url(url, policy_name, accounts_dir, deadline=deadline)
            if info:
                if url_slot == "image_url_dict":
                    holder["url"] = new_url
                elif url_slot == "image_url_str":
                    part["image_url"] = new_url
                else:
                    part["url"] = new_url
                count += 1
    return count


def normalize_payload(payload, accounts_dir=None, policy_name=None):
    """Walk chat/responses/messages/media payloads and convert unsupported image fields."""
    if not isinstance(payload, dict):
        return 0
    policy_name = policy(accounts_dir, override=policy_name)
    if policy_name == "off":
        return 0
    deadline = time.monotonic() + REQUEST_CONVERT_BUDGET
    count = 0
    for message in payload.get("messages") or ():
        if isinstance(message, dict) and isinstance(message.get("content"), list):
            count += _normalize_content_parts(
                message["content"], policy_name, accounts_dir, deadline=deadline)
    for item in payload.get("input") or ():
        if not isinstance(item, dict):
            continue
        if isinstance(item.get("content"), list):
            count += _normalize_content_parts(
                item["content"], policy_name, accounts_dir, deadline=deadline)
        else:
            count += _normalize_content_parts([item], policy_name, accounts_dir, deadline=deadline)
        # Responses function_call_output / custom_tool_call_output may carry multimodal output arrays/dicts
        out_field = item.get("output")
        if isinstance(out_field, list):
            count += _normalize_content_parts(
                out_field, policy_name, accounts_dir, deadline=deadline)
        elif isinstance(out_field, dict):
            count += _normalize_content_parts(
                [out_field], policy_name, accounts_dir, deadline=deadline)
    for key in ("image", "images", "mask", "input_reference", "reference_images"):
        value = payload.get(key)
        if isinstance(value, str):
            new_url, info = normalize_data_url(value, policy_name, accounts_dir, deadline=deadline)
            if info:
                payload[key] = new_url
                count += 1
        elif isinstance(value, list):
            out = []
            changed = False
            for item in value:
                if isinstance(item, str):
                    new_url, info = normalize_data_url(item, policy_name, accounts_dir, deadline=deadline)
                    out.append(new_url)
                    if info:
                        changed = True
                        count += 1
                elif isinstance(item, dict):
                    item_copy = None
                    for field in ("url", "image_url"):
                        raw_val = item.get(field)
                        if isinstance(raw_val, str):
                            new_url, info = normalize_data_url(raw_val, policy_name, accounts_dir, deadline=deadline)
                            if info:
                                item_copy = dict(item_copy or item)
                                item_copy[field] = new_url
                                changed = True
                                count += 1
                        elif field == "image_url" and isinstance(raw_val, dict) and isinstance(raw_val.get("url"), str):
                            new_url, info = normalize_data_url(raw_val["url"], policy_name, accounts_dir, deadline=deadline)
                            if info:
                                item_copy = dict(item_copy or item)
                                nested = dict(raw_val)
                                nested["url"] = new_url
                                item_copy[field] = nested
                                changed = True
                                count += 1
                    out.append(item_copy if item_copy is not None else item)
                else:
                    out.append(item)
            if changed:
                payload[key] = out
    return count

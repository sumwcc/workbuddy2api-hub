"""Core regression tests for wb_image_codec, Mistral dual-dimension timeout, and streaming prompt_fingerprint."""

import base64
import io
import os
import shutil
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import wb_image_codec
import wb_mistral
import wb_proxy


class TestImageCodecAndFingerprint(unittest.TestCase):
    def setUp(self):
        wb_image_codec.reset_cache_and_stats()
        self.adir = tempfile.mkdtemp(prefix="wb-img-codec-")

    def tearDown(self):
        wb_image_codec.reset_cache_and_stats()
        shutil.rmtree(self.adir, ignore_errors=True)

    def test_o1_small_skip_external_url_and_fail_open_without_pillow(self):
        small_url = "data:image/png;base64," + ("A" * 1024)
        ext_url = "https://cdn.example.com/screen.png"
        msgs = [{"role": "user", "content": [
            {"type": "image_url", "image_url": {"url": small_url}},
            {"type": "image_url", "image_url": {"url": ext_url}},
        ]}]
        with mock.patch.object(wb_image_codec, "_PIL_AVAILABLE", True), \
             mock.patch.object(wb_image_codec, "_encode_deterministic_jpeg") as enc:
            out, st = wb_image_codec.compress_messages_images(msgs, enabled=True, min_kb=200)
        enc.assert_not_called()
        self.assertIs(out, msgs)
        self.assertEqual(st["retained_images"], 2)
        self.assertEqual(wb_image_codec.codec_status()["cache_entries"], 0)

        # Missing Pillow must fail open cleanly even on large inline Base64 images
        big_url = "data:image/png;base64," + ("B" * (400 * 1024))
        msgs_big = [{"role": "user", "content": [{"type": "image_url", "image_url": {"url": big_url}}]}]
        with mock.patch.object(wb_image_codec, "_PIL_AVAILABLE", False):
            out2, st2 = wb_image_codec.compress_messages_images(msgs_big, enabled=True, min_kb=200)
        self.assertIs(out2, msgs_big)
        self.assertEqual(st2["retained_images"], 1)
        self.assertEqual(st2["compressed"], 0)

    def test_deterministic_compress_lru_hit_and_non_inflation_sentinel(self):
        big_url = "data:image/png;base64," + ("C" * (320 * 1024))
        shrunk_url = "data:image/jpeg;base64," + ("D" * (40 * 1024))
        calls = []

        def fake_enc(orig_url, b64_offset, max_edge, quality, need_size):
            calls.append((max_edge, quality, need_size))
            return shrunk_url, False

        with mock.patch.object(wb_image_codec, "_PIL_AVAILABLE", True), \
             mock.patch.object(wb_image_codec, "_encode_deterministic_jpeg", side_effect=fake_enc):
            msgs = [{"role": "user", "content": [{"type": "image_url", "image_url": {"url": big_url}}]}]
            out1, st1 = wb_image_codec.compress_messages_images(msgs, enabled=True, min_kb=200)
            out2, st2 = wb_image_codec.compress_messages_images(msgs, enabled=True, min_kb=200)

        self.assertEqual(len(calls), 1)
        self.assertEqual(out1[0]["content"][0]["image_url"]["url"], shrunk_url)
        self.assertEqual(out2[0]["content"][0]["image_url"]["url"], shrunk_url)
        self.assertEqual(st1["compressed"], 1)
        self.assertEqual(st2["cache_hits"], 1)
        # Copy-on-write: caller input must never be mutated
        self.assertEqual(msgs[0]["content"][0]["image_url"]["url"], big_url)

        # Non-inflation returns _PASSTHROUGH sentinel with tiny 64-byte LRU cost
        wb_image_codec.reset_cache_and_stats()
        with mock.patch.object(wb_image_codec, "_PIL_AVAILABLE", True), \
             mock.patch.object(wb_image_codec, "_encode_deterministic_jpeg", return_value=(wb_image_codec._PASSTHROUGH, False)) as enc2:
            out_p1, _ = wb_image_codec.compress_messages_images(msgs, enabled=True, min_kb=200)
            out_p2, st_p2 = wb_image_codec.compress_messages_images(msgs, enabled=True, min_kb=200)
        self.assertEqual(enc2.call_count, 1)
        self.assertIs(out_p1, msgs)
        self.assertIs(out_p2, msgs)
        self.assertEqual(st_p2["cache_hits"], 1)
        self.assertEqual(wb_image_codec.codec_status()["cache_bytes"], 64)

    def test_real_pillow_444_jpeg_and_animated_gif_when_available(self):
        if not wb_image_codec.is_available():
            return
        from PIL import Image

        # Realistic 1800x1000 noisy RGBA PNG (>200KB, triggers alpha flattening + downscale to 1568)
        import random
        rng = random.Random(42)
        raw = bytearray(1800 * 1000 * 4)
        for y in range(1000):
            base = y * 1800 * 4
            rb = (y * 255) // 1000
            for x in range(1800):
                off = base + x * 4
                n = rng.randint(-12, 12)
                raw[off] = max(0, min(255, rb + n))
                raw[off + 1] = max(0, min(255, ((x * 255) // 1800) + n))
                raw[off + 2] = max(0, min(255, ((x + y) & 255) + n))
                raw[off + 3] = 220
        img = Image.frombytes("RGBA", (1800, 1000), bytes(raw))
        buf = io.BytesIO()
        img.save(buf, format="PNG")
        img.close()
        png_url = "data:image/png;base64," + base64.b64encode(buf.getvalue()).decode("ascii")

        out_url, info = wb_image_codec.compress_data_image_url(png_url, max_edge=1568, min_kb=200, quality=82)
        self.assertTrue(info["changed"])
        self.assertTrue(out_url.startswith("data:image/jpeg;base64,"))
        self.assertLess(len(out_url), len(png_url))
        dec = Image.open(io.BytesIO(base64.b64decode(out_url.split(",", 1)[1])))
        try:
            self.assertEqual(max(dec.size), 1568)
            self.assertEqual(dec.mode, "RGB")
        finally:
            dec.close()

        # Small 2-frame animated GIF disguised as image/png must STILL be flattened via R0lGOD magic
        f1 = Image.new("RGB", (32, 32), (255, 0, 0))
        f2 = Image.new("RGB", (32, 32), (0, 255, 0))
        gbuf = io.BytesIO()
        f1.save(gbuf, format="GIF", save_all=True, append_images=[f2], duration=100, loop=0)
        f1.close(); f2.close()
        disguised_gif = "data:image/png;base64," + base64.b64encode(gbuf.getvalue()).decode("ascii")
        gif_out, gif_info = wb_image_codec.compress_data_image_url(disguised_gif, max_edge=1568, min_kb=200, quality=82)
        self.assertTrue(gif_info["changed"])
        self.assertTrue(gif_info["animated_fixed"])
        self.assertTrue(gif_out.startswith("data:image/jpeg;base64,"))

    def test_animated_gif_magic_bypasses_min_kb_on_stdlib_mock(self):
        small_disguised_gif = "data:image/png;base64,R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7"
        static_jpeg = "data:image/jpeg;base64,/9j/4AAQ"
        with mock.patch.object(wb_image_codec, "_PIL_AVAILABLE", True), \
             mock.patch.object(wb_image_codec, "_encode_deterministic_jpeg", return_value=(static_jpeg, True)) as enc:
            out_url, info = wb_image_codec.compress_data_image_url(small_disguised_gif, min_kb=200)
        self.assertEqual(enc.call_count, 1)
        self.assertEqual(out_url, static_jpeg)
        self.assertTrue(info["animated_fixed"])

    def test_singleflight_concurrent_dedup_and_inflight_cleanup(self):
        big_url = "data:image/png;base64," + ("E" * (320 * 1024))
        shrunk_url = "data:image/jpeg;base64," + ("F" * (32 * 1024))
        started = threading.Event()
        release = threading.Event()
        encode_calls = []

        def slow_enc(*_a, **_kw):
            encode_calls.append(1)
            started.set()
            release.wait(timeout=2.0)
            return shrunk_url, False

        results = []

        def worker():
            u, _ = wb_image_codec.compress_data_image_url(big_url, min_kb=200, deadline=time.monotonic() + 3.0)
            results.append(u)

        with mock.patch.object(wb_image_codec, "_PIL_AVAILABLE", True), \
             mock.patch.object(wb_image_codec, "_encode_deterministic_jpeg", side_effect=slow_enc):
            threads = [threading.Thread(target=worker) for _ in range(6)]
            for t in threads:
                t.start()
            self.assertTrue(started.wait(timeout=1.5))
            time.sleep(0.05)
            release.set()
            for t in threads:
                t.join(timeout=3.0)

        self.assertEqual(len(encode_calls), 1)
        self.assertEqual(results, [shrunk_url] * 6)
        self.assertEqual(len(wb_image_codec._INFLIGHT), 0)

    def test_budget_timeout_fails_open_and_never_poisons_lru(self):
        big_url = "data:image/png;base64," + ("G" * (320 * 1024))
        shrunk_url = "data:image/jpeg;base64," + ("H" * (32 * 1024))
        with mock.patch.object(wb_image_codec, "_PIL_AVAILABLE", True), \
             mock.patch.object(wb_image_codec, "_encode_deterministic_jpeg", return_value=(shrunk_url, False)) as enc:
            # Already-expired deadline -> fail open without encoding or polluting LRU
            out_u, info = wb_image_codec.compress_data_image_url(big_url, min_kb=200, deadline=time.monotonic() - 0.1)
            self.assertEqual(out_u, big_url)
            self.assertTrue(info["budget_skipped"])
            self.assertEqual(enc.call_count, 0)
            self.assertEqual(wb_image_codec.codec_status()["cache_entries"], 0)
            # Subsequent request with valid budget must still compress normally
            out_u2, info2 = wb_image_codec.compress_data_image_url(big_url, min_kb=200, deadline=time.monotonic() + 2.0)
            self.assertEqual(out_u2, shrunk_url)
            self.assertTrue(info2["changed"])
            self.assertEqual(enc.call_count, 1)

    def test_dual_dimension_timeout_and_bucket_fallback_reuse(self):
        # Attempt 1 fast-failover tiers: <2MiB -> base(14s/12s), 2..4MiB -> 16s, >=4MiB or >=10 imgs -> 20s
        self.assertEqual(wb_mistral._effective_first_token_timeout(12, 500_000, attempt_idx=0), 12.0)
        self.assertEqual(wb_mistral._effective_first_token_timeout(14, 500_000, attempt_idx=0), 14.0)
        self.assertEqual(wb_mistral._effective_first_token_timeout(14, 2 * 1024 * 1024, attempt_idx=0), 16.0)
        self.assertEqual(wb_mistral._effective_first_token_timeout(14, 4 * 1024 * 1024, attempt_idx=0), 20.0)
        self.assertEqual(wb_mistral._effective_first_token_timeout(14, 900_000, retained_images=12, attempt_idx=0), 20.0)
        self.assertEqual(wb_mistral._effective_first_token_timeout(14, 900_000, retained_images=4, attempt_idx=0), 14.0)
        # Attempt 2+ tight retry tiers (4 attempts for <2MiB, 3 for large/xlarge inside 55s): 14s / 18s / 22s
        self.assertEqual(wb_mistral._effective_first_token_timeout(12, 900_000, retained_images=0, attempt_idx=1), 14.0)
        self.assertEqual(wb_mistral._effective_first_token_timeout(14, 2 * 1024 * 1024, attempt_idx=1), 18.0)
        self.assertEqual(wb_mistral._effective_first_token_timeout(14, 900_000, retained_images=12, attempt_idx=1), 22.0)

        # Verify config round-trip & overview image_codec exposure
        cfg = wb_mistral.save_config(self.adir, {
            "enabled": True,
            "image_compress_enabled": True,
            "image_max_edge": 1280,
            "image_compress_min_kb": 150,
            "image_compress_quality": 80,
        })
        self.assertTrue(cfg["image_compress_enabled"])
        self.assertEqual(cfg["image_max_edge"], 1280)
        self.assertEqual(cfg["image_compress_min_kb"], 150)
        self.assertEqual(cfg["image_compress_quality"], 80)
        ov = wb_mistral.overview(cfg, force=True)
        self.assertIn("codec_fingerprint", ov["image_codec"])
        self.assertIn("edge=1280|q=80", ov["image_codec"]["codec_fingerprint"])

    def test_prompt_fingerprint_prefix_continuity_key_order_and_surrogates(self):
        turn1 = [
            {"role": "system", "content": "You are helpful \ud83d"},
            {"role": "user", "content": [{"text": "hi", "type": "text"}]},
        ]
        turn2 = list(turn1) + [
            {"role": "assistant", "content": "hello"},
            {"role": "user", "content": [{"type": "image_url", "image_url": {"url": "data:image/png;base64," + ("A" * 4096)}}]},
        ]
        turn2_reordered = [
            {"content": "You are helpful \ud83d", "role": "system"},
            {"content": [{"type": "text", "text": "hi"}], "role": "user"},
            {"content": "hello", "role": "assistant"},
            {"content": [{"image_url": {"url": "data:image/png;base64," + ("A" * 4096)}, "type": "image_url"}], "role": "user"},
        ]
        fp1 = wb_proxy.prompt_fingerprint(turn1)
        fp2_a = wb_proxy.prompt_fingerprint(turn2[:-1])
        fp2_b = wb_proxy.prompt_fingerprint(turn2)
        fp2_re = wb_proxy.prompt_fingerprint(turn2_reordered)
        # Prefix continuity: turn(k+1).prefix_sha MUST equal turn(k).msgs_sha
        self.assertEqual(fp2_a["prefix_sha"], fp1["msgs_sha"])
        self.assertEqual(fp2_b["prefix_sha"], fp2_a["msgs_sha"])
        # System fingerprint stable across turns
        self.assertEqual(fp1["system_sha"], fp2_b["system_sha"])
        self.assertTrue(len(fp1["system_sha"]) == 12)
        # Dict key insertion order invariant
        self.assertEqual(fp2_b["msgs_sha"], fp2_re["msgs_sha"])
        self.assertEqual(fp2_b["prefix_sha"], fp2_re["prefix_sha"])


if __name__ == "__main__":
    unittest.main()

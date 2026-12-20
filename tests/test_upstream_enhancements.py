# -*- coding: utf-8 -*-
"""Focused regression tests for the 5 integrated upstream & pool enhancements:

1. Mistral per-account independent active bucket whole-pool scheduling & sticky retention
2. CodeArts upstream 5xx (CodeArtsServerError) single backoff retry & 5xx passthrough
3. CodeArts pre-send dual guardrails (_fit_context_window & _check_image_budget)
4. CodeArts mid-stream 'param is invalid' -> retryable 429 (UPSTREAM_STREAM_REJECTED)
5. Unified vision image-format compatibility layer (wb_image_format + settings + CodeArts shim)
"""
import base64
import io
import os
import struct
import sys
import tempfile
import time
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import wb_codearts as C
import wb_image_format as IFMT
import wb_mistral as M
import wb_proxy as P
import wb_settings as S


def _make_bmp_24(width=2, height=2, rgb=(0x10, 0x80, 0xF0)):
    """Build a minimal valid 24-bit uncompressed BMP in pure stdlib."""
    row_stride = ((width * 3 + 3) // 4) * 4
    pixel_bytes = bytearray()
    b, g, r = rgb[2], rgb[1], rgb[0]
    for _ in range(height):
        row = bytearray([b, g, r] * width)
        row.extend(b"\x00" * (row_stride - len(row)))
        pixel_bytes.extend(row)
    file_size = 54 + len(pixel_bytes)
    file_hdr = struct.pack("<2sIHHI", b"BM", file_size, 0, 0, 54)
    dib_hdr = struct.pack("<IiiHHIIiiII", 40, width, height, 1, 24, 0, len(pixel_bytes), 2835, 2835, 0, 0)
    return file_hdr + dib_hdr + bytes(pixel_bytes)


class TestUpstreamEnhancements(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.adir = self._tmp.name

    def tearDown(self):
        self._tmp.cleanup()

    def _make_mistral_pool(self):
        cfg = M.save_config(
            self.adir,
            {
                "enabled": True,
                "budget_fallback_mode": "vibe_then_api",
                "core_pool_size": 2,
                "core_max_sessions": 5,
                "max_concurrent": 5,
            },
        )
        M.import_accounts(
            cfg,
            "acctA|vibeKeyA123456789012345678901234|studioKeyA987654321098765432109\n"
            "acctB|vibeKeyB123456789012345678901234|studioKeyB987654321098765432109",
            refresh=False,
        )
        pool = M.pool_for(self.adir, trigger_auto=False)
        pool.reload()
        return cfg, pool

    # 1. Mistral per-account independent active bucket whole-pool scheduling
    def test_mistral_per_account_independent_bucket_whole_pool_scheduling(self):
        cfg, pool = self._make_mistral_pool()
        accts = {a.label: a for a in pool.snapshot_accounts()}
        a, b = accts["acctA"], accts["acctB"]
        # acctA still has vibe -> must choose its OWN vibe first
        a.vibe_quota = {"percent": 10.0, "total": 300.0, "used": 30.0, "remaining": 270.0, "payg_enabled": False}
        a.studio_quota = {"percent": 0.0, "total": 30.0, "used": 0.0, "remaining": 30.0, "payg_enabled": False}
        b.vibe_quota = {"percent": 80.0, "total": 300.0, "used": 240.0, "remaining": 60.0, "payg_enabled": False}
        b.studio_quota = {"percent": 0.0, "total": 30.0, "used": 0.0, "remaining": 30.0, "payg_enabled": False}

        picked, bucket = pool.acquire_candidate(cfg, session_key="sess-vibe-first")
        pool.release(picked)
        self.assertEqual((picked.uid, bucket), (a.uid, "vibe"))

        # Balance sessions to 1 each (sess-b1 lands on acctB with 0 sessions vs acctA's 1).
        picked_b, bucket_b = pool.acquire_candidate(cfg, session_key="sess-b1")
        pool.release(picked_b)
        self.assertEqual((picked_b.uid, bucket_b), (b.uid, "vibe"))

        # Now exhaust acctA's Vibe (leaving Studio 0% used), while acctB stays on Vibe (80% used, 1 in_flight).
        # Both have 1 active session; acctA on Studio must participate equally and win over busier acctB.
        a.vibe_quota = {"percent": 100.0, "total": 300.0, "used": 300.0, "remaining": 0.0, "payg_enabled": False}
        b.in_flight = 1
        try:
            picked2, bucket2 = pool.acquire_candidate(cfg, session_key="sess-mixed-pool")
            pool.release(picked2)
            self.assertEqual((picked2.uid, bucket2), (a.uid, "api"))

            # core_promotion_sort_key uses active bucket usage (acctA Studio 0% < acctB Vibe 80%)
            self.assertLess(
                pool._policy.core_promotion_sort_key(a, cfg=cfg),
                pool._policy.core_promotion_sort_key(b, cfg=cfg),
            )
            # select_candidates binds sess-cands onto b (balancing b from 1->2 sessions to match a's 2);
            # then at equal 2 vs 2 sessions, sess-cands-2 must rank acctA(api) #1 ahead of busier acctB(vibe).
            cands = pool.select_candidates(cfg, session_key="sess-cands")
            self.assertEqual((cands[0][0].uid, cands[0][1]), (b.uid, "vibe"))
            self.assertIn((a.uid, "api"), [(x.uid, bk) for x, bk in cands[:2]])
            cands2 = pool.select_candidates(cfg, session_key="sess-cands-2")
            self.assertEqual((cands2[0][0].uid, cands2[0][1]), (a.uid, "api"))
        finally:
            b.in_flight = 0

    # 2. Mistral sticky session retained when bound account transitions Vibe -> Studio
    def test_mistral_sticky_session_not_hijacked_after_vibe_to_studio_switch(self):
        cfg, pool = self._make_mistral_pool()
        accts = {a.label: a for a in pool.snapshot_accounts()}
        a, b = accts["acctA"], accts["acctB"]
        a.vibe_quota = {"percent": 5.0, "total": 300.0, "used": 15.0, "remaining": 285.0, "payg_enabled": False}
        a.studio_quota = {"percent": 10.0, "total": 30.0, "used": 3.0, "remaining": 27.0, "payg_enabled": False}
        b.vibe_quota = {"percent": 20.0, "total": 300.0, "used": 60.0, "remaining": 240.0, "payg_enabled": False}
        b.studio_quota = {"percent": 0.0, "total": 30.0, "used": 0.0, "remaining": 30.0, "payg_enabled": False}

        p1, b1 = pool.acquire_candidate(cfg, session_key="sess-sticky")
        pool.release(p1)
        self.assertEqual((p1.uid, b1), (a.uid, "vibe"))

        # acctA exhausts Vibe -> switches to Studio; acctB still has idle Vibe.
        # Sticky affinity must NOT be broken by acctB having Vibe.
        a.vibe_quota = {"percent": 100.0, "total": 300.0, "used": 300.0, "remaining": 0.0, "payg_enabled": False}
        p2, b2 = pool.acquire_candidate(cfg, session_key="sess-sticky")
        pool.release(p2)
        self.assertEqual((p2.uid, b2), (a.uid, "api"))

    # 3. CodeArts 5xx passthrough + single backoff retry without cooling account
    def test_codearts_5xx_passthrough_and_single_backoff_retry(self):
        exc = C.CodeArtsServerError("CodeArts 返回 HTTP 504：Backend timeout", status=504, account_uid="acctX")
        self.assertIsInstance(exc, C.CodeArtsError)
        self.assertEqual(exc.http_status, 504)
        self.assertEqual(exc.account_uid, "acctX")
        self.assertTrue(exc.retryable)

        recorded = []

        class _FakeHandler:
            def __init__(self):
                self.calls = []

            def _error(self, status, message):
                self.calls.append((status, message))
                return status, message

        with mock.patch.object(P, "record_error", side_effect=lambda *a, **kw: recorded.append((a, kw))):
            h1 = _FakeHandler()
            P.upstream_failure_response(h1, "deepseek-v4.1-flash", exc, t_start=time.time(), key_id="k1")
            self.assertEqual(h1.calls[0][0], 504)
            self.assertEqual(recorded[-1][1].get("account"), "acctX")

            h2 = _FakeHandler()
            P.upstream_failure_response(h2, "m", C.CodeArtsError("boom"), t_start=time.time())
            self.assertEqual(h2.calls[0][0], 502)

            h3 = _FakeHandler()
            P.upstream_failure_response(h3, "m", C.CodeArtsUnavailable("no usable account: x"), t_start=time.time())
            self.assertEqual(h3.calls[0][0], 503)
            self.assertIn("dashboard", h3.calls[0][1])

            # Passthrough upstream 503 must NOT pretend the pool is empty, and must sanitize vendor names
            h4 = _FakeHandler()
            P.upstream_failure_response(
                h4, "m", C.CodeArtsServerError("CodeArts HTTP 503 overloaded", status=503, account_uid="acctY"),
                t_start=time.time(),
            )
            self.assertEqual(h4.calls[0][0], 503)
            self.assertNotIn("dashboard", h4.calls[0][1])
            self.assertNotIn("CodeArts", h4.calls[0][1])

        # Stub open_chat: single account hits 504 once -> retries once -> succeeds without cooling.
        class _FakeAcct:
            uid = "ca-acct-1"
            cool_until = 0.0
            disabled = False

        class _FakePool:
            def __init__(self):
                self.accounts = [_FakeAcct()]
                self._core_size = 0
                self.released = 0
                self.errors = 0
                self.successes = 0

            def promotion_budget(self, _n):
                from contextlib import nullcontext
                return nullcontext()

            def pick_and_acquire(self, *a, **kw):
                return self.accounts[0], False

            def release(self, _a):
                self.released += 1

            def note_error(self, *a, **kw):
                self.errors += 1

            def note_success(self, *a, **kw):
                self.successes += 1

            def bind_session(self, *a, **kw):
                pass

        fp = _FakePool()
        calls = {"n": 0}

        def _flaky_chat(acct, body, sk):
            calls["n"] += 1
            if calls["n"] == 1:
                raise C.CodeArtsServerError("HTTP 504: Backend timeout", status=504, account_uid=acct.uid)
            return "OK_STREAM", "deepseek-v4.1-flash"

        with mock.patch.object(C, "pool_for", return_value=fp), \
             mock.patch.object(C, "_ensure_token"), \
             mock.patch.object(C, "ensure_models"), \
             mock.patch.object(C, "_client_chat", side_effect=_flaky_chat), \
             mock.patch.object(C.time, "sleep") as m_sleep:
            stream, acct, used = C.open_chat({"enabled": True, "accounts_dir": self.adir}, {"model": "deepseek-v4.1-flash"})
            self.assertEqual(stream, "OK_STREAM")
            self.assertEqual(calls["n"], 2)
            self.assertEqual(fp.errors, 0)
            m_sleep.assert_called_once_with(C.SERVER_RETRY_BACKOFF)

        # Persistent 504 stops after SERVER_RETRY_MAX=1 retry and raises 504 with account_uid.
        fp2 = _FakePool()
        calls2 = {"n": 0}

        def _always_504(acct, body, sk):
            calls2["n"] += 1
            raise C.CodeArtsServerError("HTTP 504: Backend timeout", status=504, account_uid=acct.uid)

        with mock.patch.object(C, "pool_for", return_value=fp2), \
             mock.patch.object(C, "_ensure_token"), \
             mock.patch.object(C, "ensure_models"), \
             mock.patch.object(C, "_client_chat", side_effect=_always_504), \
             mock.patch.object(C.time, "sleep"):
            with self.assertRaises(C.CodeArtsServerError) as ctx:
                C.open_chat({"enabled": True, "accounts_dir": self.adir}, {"model": "deepseek-v4.1-flash"})
            self.assertEqual(ctx.exception.http_status, 504)
            self.assertEqual(ctx.exception.account_uid, "ca-acct-1")
            self.assertEqual(calls2["n"], 1 + C.SERVER_RETRY_MAX)
            self.assertEqual(fp2.errors, 0)

    # 4. CodeArts context window guardrail & fallback table
    def test_codearts_context_window_fit_and_fallback(self):
        class _Acct:
            def __init__(self, models):
                self.models = models

        model = "deepseek-v4.1-flash-1017"
        self.assertEqual(C._model_context_limit(_Acct([]), model), 1_048_576)
        self.assertEqual(C._model_context_limit(_Acct([]), "no-such-model"), 0)
        # Bool metadata & non-dict items are safely ignored
        self.assertEqual(C._model_context_limit(_Acct(["bad", {"id": "no-such-model", "context_window": True}]), "no-such-model"), 0)

        # Deep 350-level nested JSON must not hit RecursionError, and tool schema 'image_url' is NOT charged 1500 tokens
        deep = "leaf"
        for _ in range(350):
            deep = {"nested": deep}
        tool_body = {
            "model": model,
            "messages": [{"role": "user", "content": "hi"}],
            "tools": [{"type": "function", "function": {"name": "fetch", "parameters": {
                "type": "object", "properties": {"image_url": {"type": "string"}}, "extra": deep,
            }}}],
        }
        self.assertLess(C._estimate_prompt_tokens(tool_body), 1500)
        self.assertEqual(C._image_payload_bytes(tool_body), 0)

        acct = _Acct([{"id": model, "context_window": 1_048_576, "max_tokens": 65_536}])
        # Normal request stays untouched
        small = {"model": model, "messages": [{"role": "user", "content": "hi"}], "max_tokens": 65_536}
        C._fit_context_window(acct, model, small)
        self.assertEqual(small["max_tokens"], 65_536)

        # Slightly over window -> shrinks max_tokens cleanly
        tight = {"model": model, "messages": [{"role": "user", "content": "a" * 3_600_000}], "max_tokens": 65_536}
        C._fit_context_window(acct, model, tight)
        self.assertLess(tight["max_tokens"], 65_536)
        self.assertGreaterEqual(tight["max_tokens"], C._MIN_OUTPUT_RESERVE)

        # Far over window -> 400 context_window_exceeded
        huge = {"model": model, "messages": [{"role": "user", "content": "a" * 5_000_000}], "max_tokens": 65_536}
        with self.assertRaises(C.CodeArtsBadRequest) as ctx:
            C._fit_context_window(acct, model, huge)
        self.assertEqual(ctx.exception.status, 400)
        self.assertEqual(ctx.exception.code, "context_window_exceeded")

        # Large base64 screenshot does not trigger text-rate false overflow
        blob = base64.b64encode(b"z" * 6_000_000).decode("ascii")
        img_body = {
            "model": model,
            "messages": [{"role": "user", "content": [
                {"type": "text", "text": "看图"},
                {"type": "image_url", "image_url": {"url": "data:image/png;base64," + blob}},
            ]}],
            "max_tokens": 65_536,
        }
        self.assertLess(C._estimate_prompt_tokens(img_body), 10_000)
        C._fit_context_window(acct, model, img_body)
        self.assertEqual(img_body["max_tokens"], 65_536)

    # 5. CodeArts base64 image total budget guardrail (9.5 MiB)
    def test_codearts_image_budget_guardrail(self):
        ok_body = {"messages": [{"role": "user", "content": [
            {"type": "image_url", "image_url": {"url": "data:image/png;base64," + "A" * 9_030_000}},
        ]}]}
        C._check_image_budget(ok_body)

        # Multi-message sum crossing 9.5 MiB fails with actionable 400
        part = {"type": "image_url", "image_url": {"url": "data:image/png;base64," + "A" * 5_100_000}}
        over_body = {"messages": [{"role": "user", "content": [part]}, {"role": "user", "content": [part]}]}
        with self.assertRaises(C.CodeArtsBadRequest) as ctx:
            C._check_image_budget(over_body)
        self.assertEqual(ctx.exception.status, 400)
        self.assertEqual(ctx.exception.code, "image_payload_too_large")

        # Anthropic source.data counts too; pure text is never charged
        anth_over = {"messages": [{"role": "user", "content": [
            {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "A" * 10_200_000}},
        ]}]}
        with self.assertRaises(C.CodeArtsBadRequest):
            C._check_image_budget(anth_over)
        self.assertEqual(C._image_payload_bytes({"messages": [{"role": "user", "content": "a" * 15_000_000}]}), 0)

    # 6. CodeArts mid-stream param-invalid -> retryable 429 vs first-frame terminal 400
    def test_codearts_mid_stream_param_invalid_becomes_retryable_429(self):
        frame = (
            b'data: {"error_code":"invalid_param","error_msg":'
            b'"The request param is invalid, Please check it"}\n\n'
        )

        class _Pool:
            config = {}

        class _Acct:
            uid = "ca-stream-1"
            nickname = "test"
            pool = _Pool()

        s_first = C.CodeArtsStream(io.BytesIO(frame), "deepseek-v4.1-flash-1017", _Acct(), _Acct.pool)
        with self.assertRaises(C.CodeArtsBadRequest) as ctx1:
            s_first.preflight()
        self.assertEqual(ctx1.exception.status, 400)
        self.assertEqual(str(ctx1.exception.code), "invalid_param")

        s_mid = C.CodeArtsStream(io.BytesIO(frame), "deepseek-v4.1-flash-1017", _Acct(), _Acct.pool)
        with self.assertRaises(C.CodeArtsUpstreamError) as ctx2:
            list(s_mid)
        self.assertNotIsInstance(ctx2.exception, C.CodeArtsBadRequest)
        self.assertEqual(ctx2.exception.status, 429)
        self.assertEqual(ctx2.exception.code, "UPSTREAM_STREAM_REJECTED")

    # 7. Vision image-format compatibility layer: BMP conversion, mislabeled magic, native passthrough, off policy
    def test_image_format_bmp_auto_policy_and_native_passthrough(self):
        bmp_raw = _make_bmp_24(4, 4)
        bmp_b64 = base64.b64encode(bmp_raw).decode("ascii")
        png_raw = IFMT._bmp_to_png(bmp_raw)
        png_b64 = base64.b64encode(png_raw).decode("ascii")

        # OpenAI image_url + Anthropic base64 source + mislabeled BMP claiming image/png
        payload = {
            "messages": [{
                "role": "user",
                "content": [
                    {"type": "image_url", "image_url": {"url": "data:image/bmp;base64," + bmp_b64}},
                    {"type": "image", "source": {"type": "base64", "media_type": "image/bmp", "data": bmp_b64}},
                    {"type": "image_url", "image_url": {"url": "data:image/png;base64," + bmp_b64}},
                    {"type": "image_url", "image_url": {"url": "data:image/png;base64," + png_b64}},
                ],
            }]
        }
        # Force stdlib path so behavior is deterministic regardless of local PIL/ImageMagick install
        with mock.patch.dict(os.environ, {"WB_TEST_FORCE_NO_CONVERT": "1"}):
            converted = IFMT.normalize_payload(payload, policy_name="auto")
        self.assertEqual(converted, 3)
        parts = payload["messages"][0]["content"]
        self.assertTrue(parts[0]["image_url"]["url"].startswith("data:image/png;base64,"))
        self.assertEqual(parts[1]["source"]["media_type"], "image/png")
        self.assertTrue(parts[2]["image_url"]["url"].startswith("data:image/png;base64,"))
        # Native PNG stayed byte-identical
        self.assertEqual(parts[3]["image_url"]["url"], "data:image/png;base64," + png_b64)

        # Policy off leaves BMP untouched
        off_payload = {
            "messages": [{"role": "user", "content": [
                {"type": "image_url", "image_url": {"url": "data:image/bmp;base64," + bmp_b64}},
            ]}]
        }
        self.assertEqual(IFMT.normalize_payload(off_payload, policy_name="off"), 0)
        self.assertTrue(off_payload["messages"][0]["content"][0]["image_url"]["url"].startswith("data:image/bmp;"))

    # 8. Vision image-format settings roundtrip, bomb/no-converter guards & CodeArts shim
    def test_image_format_limits_no_converter_and_settings_roundtrip(self):
        self.assertEqual(S.image_format_policy(self.adir), "auto")
        self.assertEqual(S.set_image_format_policy(self.adir, "png"), "png")
        self.assertEqual(S.image_format_policy(self.adir), "png")
        with self.assertRaises(ValueError):
            S.set_image_format_policy(self.adir, "gif")

        # No converter available -> non-BMP (TIFF) raises ImageConversionError, BMP->PNG still works
        tiff_fake = b"II*\x00" + b"\x00" * 32
        with mock.patch.dict(os.environ, {"WB_TEST_FORCE_NO_CONVERT": "1"}):
            with self.assertRaises(IFMT.ImageConversionError):
                IFMT.convert_bytes(tiff_fake, "image/tiff", policy_name="auto")
            out, mime, src, dst = IFMT.convert_bytes(_make_bmp_24(2, 2), "image/bmp", policy_name="auto")
            self.assertEqual((mime, src, dst), ("image/png", "bmp", "png"))
            self.assertTrue(out.startswith(b"\x89PNG\r\n\x1a\n"))

        # Pixel bomb BMP header (> MAX_PIXELS) rejected cleanly inside _bmp_to_png
        bomb_hdr = struct.pack("<2sIHHI", b"BM", 100, 0, 0, 54) + struct.pack(
            "<IiiHHIIiiII", 40, 10000, 10000, 1, 24, 0, 46, 2835, 2835, 0, 0
        )
        with self.assertRaises(ValueError):
            IFMT._bmp_to_png(bomb_hdr)

        # CodeArts build_chat_body invokes shared shim respecting live accounts_dir policy
        bmp_b64 = base64.b64encode(_make_bmp_24(2, 2)).decode("ascii")
        S.set_image_format_policy(self.adir, "auto")
        with mock.patch.object(C, "_resolve_accounts_dir", return_value=self.adir), \
             mock.patch.dict(os.environ, {"WB_TEST_FORCE_NO_CONVERT": "1"}):
            chat_body = C.build_chat_body({
                "model": "deepseek-v4.1-flash-1017",
                "messages": [{"role": "user", "content": [
                    {"type": "image_url", "image_url": {"url": "data:image/bmp;base64," + bmp_b64}},
                ]}],
            })
        self.assertTrue(chat_body["messages"][0]["content"][0]["image_url"]["url"].startswith("data:image/png;base64,"))

    # 9. Security & deep nesting: SVG SSRF block, nested tool_result/function_call_output, BI_BITFIELDS & policy case
    def test_image_format_svg_ssrf_nested_blocks_and_bmp_variants(self):
        # Block SVG SSRF/XXE/LFI vectors even when a converter is mocked available
        bad_svgs = [
            b'<!DOCTYPE svg [<!ENTITY x SYSTEM "file:///etc/passwd">]><svg>&x;</svg>',
            b'<svg xmlns:xlink="http://www.w3.org/1999/xlink"><image xlink:href="file:///etc/passwd"/></svg>',
            b'<svg><image href="http://127.0.0.1:8788/settings"/></svg>',
            b'<svg><rect style="fill:url(http://evil.test/x)"/></svg>',
        ]
        with mock.patch.object(IFMT, "_converter_available", return_value="convert"):
            for raw_svg in bad_svgs:
                with self.assertRaises(IFMT.ImageConversionError):
                    IFMT.convert_bytes(raw_svg, "image/svg+xml", policy_name="png")

        # Pure-stdlib BMP encoder rejects BI_BITFIELDS (compression=3) rather than mangling colors
        bitfields_bmp = bytearray(_make_bmp_24(2, 2))
        struct.pack_into("<I", bitfields_bmp, 30, 3)
        with self.assertRaises(ValueError):
            IFMT._bmp_to_png(bytes(bitfields_bmp))

        # Nested Anthropic tool_result (even with application/octet-stream), Responses function_call_output,
        # flat data+mimeType, and video reference_images are all converted; uppercase "OFF" skips cleanly.
        bmp_b64 = base64.b64encode(_make_bmp_24(2, 2)).decode("ascii")
        nested_payload = {
            "messages": [{"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "t1", "content": [
                    {"type": "image", "source": {"type": "base64", "media_type": "application/octet-stream", "data": bmp_b64}},
                ]},
                {"type": "image", "data": bmp_b64, "mimeType": "image/bmp"},
            ]}],
            "input": [{
                "type": "function_call_output",
                "output": [{"type": "input_image", "image_url": "data:image/bmp;base64," + bmp_b64}],
            }],
            "reference_images": [
                {"url": "data:image/bmp;base64," + bmp_b64},
                {"image_url": "data:image/bmp;base64," + bmp_b64},
            ],
        }
        with mock.patch.dict(os.environ, {"WB_TEST_FORCE_NO_CONVERT": "1"}):
            self.assertEqual(IFMT.normalize_payload(nested_payload, policy_name="OFF"), 0)
            converted = IFMT.normalize_payload(nested_payload, policy_name="AUTO")
        self.assertEqual(converted, 5)
        self.assertEqual(nested_payload["messages"][0]["content"][0]["content"][0]["source"]["media_type"], "image/png")
        self.assertEqual(nested_payload["messages"][0]["content"][1]["mimeType"], "image/png")
        self.assertTrue(nested_payload["input"][0]["output"][0]["image_url"].startswith("data:image/png;base64,"))
        self.assertTrue(nested_payload["reference_images"][0]["url"].startswith("data:image/png;base64,"))
        self.assertTrue(nested_payload["reference_images"][1]["image_url"].startswith("data:image/png;base64,"))

    # 10. wb_proxy mid-stream 429 UPSTREAM_STREAM_REJECTED propagation & build_upstream_body ImageConversionError
    def test_proxy_midstream_429_and_image_error_status_mapping(self):
        exc429 = C.CodeArtsUpstreamError("CodeArts param invalid", status=429, code="UPSTREAM_STREAM_REJECTED")
        self.assertEqual(
            P._stream_abort_error_meta(exc429),
            (429, "rate_limit_error", "rate_limit_error", "UPSTREAM_STREAM_REJECTED"),
        )
        exc504 = C.CodeArtsServerError("CodeArts timeout", status=504, code="APIG.0203")
        self.assertEqual(P._stream_abort_error_meta(exc504)[0], 504)

        frame_chat = P.chat_stream_error_frame("aborted", code="UPSTREAM_STREAM_REJECTED", err_type="rate_limit_error")
        self.assertIn(b"UPSTREAM_STREAM_REJECTED", frame_chat)
        self.assertIn(b"rate_limit_error", frame_chat)
        frame_resp = P.responses_stream_error_frame("aborted", code="UPSTREAM_STREAM_REJECTED")
        self.assertIn(b"UPSTREAM_STREAM_REJECTED", frame_resp)

        # Verify non-stream handlers preserve HTTP 429 instead of collapsing to 502
        class _DummyAcct:
            uid = "acct-mid-1"

        class _DummyUp:
            def close(self):
                pass

        class _DummyHandler:
            def __init__(self):
                self.replies = []

            def _key_id(self):
                return "k-mid"

            def _error(self, status, message, err_type="server_error"):
                self.replies.append(("openai", status, message, err_type))

            def _anthropic_error(self, status, message, err_type="api_error"):
                self.replies.append(("anthropic", status, message, err_type))

        rec_statuses = []
        with mock.patch.object(P, "aggregate_stream", side_effect=exc429), \
             mock.patch.object(P, "record_error", side_effect=lambda _m, st, *_a, **_kw: rec_statuses.append(st)):
            h = _DummyHandler()
            P.Handler._chat_nonstream_response(h, _DummyUp(), "deepseek-v4.1-flash", "fp", _DummyAcct(), time.time(), realm="codearts")
            P.Handler._messages_nonstream_response(h, _DummyUp(), "deepseek-v4.1-flash", "fp", _DummyAcct(), time.time(), realm="codearts")
            P.Handler._responses_compaction_response(h, _DummyUp(), "deepseek-v4.1-flash", "fp", _DummyAcct(), time.time(), False, realm="codearts")
        self.assertEqual(rec_statuses, [429, 429, 429])
        self.assertEqual([r[1] for r in h.replies], [429, 429, 429])
        self.assertTrue(all("CodeArts" not in r[2] for r in h.replies))

        # build_upstream_body propagates ImageConversionError directly (not ValueError)
        tiff_b64 = base64.b64encode(b"II*\x00" + b"\x00" * 32).decode("ascii")
        with mock.patch.dict(os.environ, {"WB_TEST_FORCE_NO_CONVERT": "1"}):
            with self.assertRaises(IFMT.ImageConversionError):
                P.build_upstream_body({
                    "model": "deepseek-v4.1-flash",
                    "messages": [{"role": "user", "content": [
                        {"type": "image_url", "image_url": {"url": "data:image/tiff;base64," + tiff_b64}},
                    ]}],
                })


if __name__ == "__main__":
    unittest.main(verbosity=2)

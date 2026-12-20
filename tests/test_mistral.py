#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Core regression tests for wb_mistral native realm & wb_proxy integration."""

import http.client
import io
import json
import os
import sys
import tempfile
import threading
import time
import unittest
from http.server import ThreadingHTTPServer
from unittest import mock
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import wb_mistral
import wb_proxy
import wb_settings
import wb_upstream_pool


class _FakeHTTPResponse:
    def __init__(self, body_bytes, status=200, headers=None, raise_on_read=None):
        self._buf = io.BytesIO(body_bytes)
        self.status = status
        self.headers = dict(headers or {})
        self.closed = False
        self._raise_on_read = raise_on_read

    def readline(self):
        if self._raise_on_read is not None:
            raise self._raise_on_read
        return self._buf.readline()

    def read(self, n=-1):
        if self._raise_on_read is not None:
            raise self._raise_on_read
        return self._buf.read(n)

    def close(self):
        self.closed = True


class TestMistralRealm(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix="wb-mistral-test-")
        self.adir = os.path.join(self._tmp.name, "accounts")
        os.makedirs(self.adir, exist_ok=True)
        wb_mistral._POOLS.clear()
        wb_mistral.invalidate_overview()

    def tearDown(self):
        wb_mistral._POOLS.clear()
        wb_mistral.invalidate_overview()
        self._tmp.cleanup()

    def test_config_ssrf_and_import_export(self):
        cfg = wb_mistral.load_config(self.adir)
        self.assertFalse(cfg["enabled"])
        self.assertEqual(cfg["user_agent"], wb_mistral.DEFAULT_USER_AGENT)

        for bad_url in (
            "ftp://bad.example.com",
            "https://u:p@api.mistral.ai/v1",
            "http://127.0.0.1:3306",
            "http://169.254.169.254/latest/meta-data",
            "http://localhost:6379",
        ):
            with self.assertRaises(wb_mistral.MistralBadRequest):
                wb_mistral.save_config(self.adir, {"api_base": bad_url})
        with self.assertRaises(wb_mistral.MistralBadRequest):
            wb_mistral.save_config(self.adir, {"console_base": "http://console.mistral.ai"})

        cfg = wb_mistral.save_config(self.adir, {
            "enabled": True,
            "model_map": "deepseek-v4.1-flash=deepseek-v4-1-flash-1017\nglm-5.3=zai-glm-5-3",
            "call_source": "",
        })
        self.assertEqual(cfg["call_source"], "")
        self.assertEqual(wb_mistral.resolve_upstream_model("mistral/glm-5.3", cfg), "zai-glm-5-3")

        # Real Mistral keys have no 'mstr' prefix: 2-col raw keys must NOT leak into label
        k1 = "AbCdEfGhIjKlMnOpQrStUvWxYz123456"
        k2 = "ZyXwVuTsRqPoNmLkJiHgFeDcBa654321"
        raw_lines = f"{k1}|{k2}\nmy,label||{k2}"
        done = wb_mistral.import_accounts(cfg, raw_lines, dry_run=False, refresh=False)
        self.assertEqual(done["imported"], 2)
        accts = wb_mistral.pool_for(self.adir).snapshot_accounts()
        self.assertNotEqual(accts[0].label, k1)
        self.assertEqual(accts[0].api_key, k1)
        self.assertEqual(accts[0].studio_api_key, k2)
        self.assertEqual(accts[1].label, "my,label")

        masked_exp = wb_mistral.export_accounts(cfg, include_secrets=False)
        self.assertNotIn(k1, json.dumps(masked_exp))

    def test_upstream_pool_urlopen_and_no_redirect(self):
        calls = []

        def fake_pool_urlopen(req, timeout=30, proxy=""):
            calls.append((isinstance(req, urllib.request.Request), req.get_method(), req.full_url, timeout, proxy))
            return _FakeHTTPResponse(b'{"ok":true}', status=200)

        with mock.patch.object(wb_upstream_pool, "enabled", return_value=True), \
             mock.patch.object(wb_upstream_pool, "urlopen", side_effect=fake_pool_urlopen):
            resp = wb_mistral._http_open("POST", "https://api.mistral.ai/v1/chat/completions", {"Authorization": "Bearer k"}, b"{}", timeout=12.0, proxy_url="http://p:8080")
            resp.close()
        self.assertEqual(calls, [(True, "POST", "https://api.mistral.ai/v1/chat/completions", 12.0, "http://p:8080")])

        # Redirects must be blocked when allow_redirects=False (prevents Bearer leak)
        with mock.patch.object(wb_upstream_pool, "enabled", return_value=True), \
             mock.patch.object(wb_upstream_pool, "urlopen", return_value=_FakeHTTPResponse(b"", status=302, headers={"Location": "https://evil.example/"})):
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                wb_mistral._http_open("GET", "https://api.mistral.ai/v1/models", {"Authorization": "Bearer k"}, allow_redirects=False)
            self.assertEqual(ctx.exception.code, 302)

        # Network error in wb_upstream_pool must NOT silently retry via urllib
        with mock.patch.object(wb_upstream_pool, "enabled", return_value=True), \
             mock.patch.object(wb_upstream_pool, "urlopen", side_effect=OSError("reset")), \
             mock.patch.object(urllib.request, "urlopen", side_effect=AssertionError("must not fallback-retry POST")):
            with self.assertRaises(OSError):
                wb_mistral._http_open("POST", "https://api.mistral.ai/v1/chat/completions", {}, b"{}")

    def test_wire_normalization_tools_images_and_attribution(self):
        cfg = wb_mistral.save_config(self.adir, {"enabled": True, "full_vibe_attribution": True})
        raw_req = {
            "model": "deepseek-v4.1-flash",
            "temperature": 0,
            "top_p": 0.9,
            "max_completion_tokens": 512,
            "seed": 42,
            "store": True,
            "stream_options": {"include_usage": True},
            "user": "u123",
            "reasoning": {"effort": "high"},
            "messages": [
                {"role": "developer", "content": "Follow rules.", "cache_control": {"type": "ephemeral"}},
                {"role": "user", "content": [
                    {"type": "input_text", "text": "Inspect"},
                    {"type": "input_image", "image_url": "https://img.example/a.png"},
                ]},
                {
                    "role": "assistant",
                    "reasoning_content": "Thinking step",
                    "content": "Calling tool",
                    "tool_calls": [{
                        "id": "call_very_long_openai_id_999",
                        "type": "function",
                        "function": {"name": "screenshot", "arguments": {"tab": 1}},
                    }],
                },
                {
                    "role": "tool",
                    "name": "screenshot",
                    "tool_call_id": "call_very_long_openai_id_999",
                    "content": [
                        {"type": "text", "text": "ok"},
                        {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA"}},
                    ],
                },
                {"role": "function", "name": "legacy_fn", "content": "done"},
            ],
            "tools": [{"type": "function", "function": {"name": "screenshot", "parameters": {"type": "object"}}}],
        }

        vibe_body, _ = wb_mistral.prepare_mistral_payload(raw_req, "deepseek-v4-1-flash-1017", cfg, bucket="vibe", session_key="sess-1")
        self.assertNotIn("top_p", vibe_body)
        self.assertNotIn("store", vibe_body)
        self.assertEqual(vibe_body["messages"][0], {"role": "system", "content": "Follow rules."})
        self.assertEqual(vibe_body["messages"][1]["content"][1]["type"], "image_url")
        self.assertEqual(vibe_body["messages"][3]["name"], "screenshot")
        self.assertEqual(vibe_body["messages"][3]["content"], "ok")
        self.assertEqual(vibe_body["messages"][4]["role"], "tool")
        self.assertEqual(vibe_body["messages"][4]["content"], "done")
        self.assertEqual(vibe_body["messages"][5]["role"], "user")
        self.assertEqual(vibe_body["messages"][5]["content"][1]["type"], "image_url")
        self.assertEqual(vibe_body["messages"][2]["tool_calls"][0]["id"], vibe_body["messages"][3]["tool_call_id"])
        self.assertRegex(vibe_body["messages"][2]["tool_calls"][0]["id"], r"^[A-Za-z0-9]{9}$")
        self.assertEqual(vibe_body["metadata"]["call_source"], "vibe_code")

        # Studio bucket omits call_source; explicit empty call_source in config is also honored
        studio_body, _ = wb_mistral.prepare_mistral_payload(raw_req, "deepseek-v4-1-flash-1017", cfg, bucket="api")
        self.assertNotIn("call_source", studio_body.get("metadata") or {})
        cfg_empty = wb_mistral.save_config(self.adir, {"call_source": "", "full_vibe_attribution": False})
        empty_cs_body, _ = wb_mistral.prepare_mistral_payload(raw_req, "deepseek-v4-1-flash-1017", cfg_empty, bucket="vibe")
        self.assertNotIn("call_source", empty_cs_body.get("metadata") or {})

        # Model-specific reasoning_effort normalization (avoid HTTP 400 on 'medium' / preserve 'xhigh'/'max')
        base_msg = {"messages": [{"role": "user", "content": "hi"}]}
        for up_model, req_eff, expected in (
            ("deepseek-v4-1-flash-1017", "medium", "high"),
            ("deepseek-v4-1-flash-1017", "xhigh", "xhigh"),
            ("deepseek-v4-1-flash-1017", "max", "max"),
            ("deepseek-v4-1-flash-1017", "none", "none"),
            ("zai-glm-5-3", "medium", "high"),
            ("zai-glm-5-3-flash", "xhigh", "max"),
            ("zai-glm-5-3", "none", None),
            ("mistral-large-latest", "medium", "medium"),
        ):
            req_eff_body, _ = wb_mistral.prepare_mistral_payload(
                dict(base_msg, reasoning_effort=req_eff), up_model, cfg, bucket="vibe"
            )
            self.assertEqual(req_eff_body.get("reasoning_effort"), expected)

    def test_sse_fragmented_tool_calls_nonstream_json_and_empty_stream(self):
        cfg = wb_mistral.save_config(self.adir, {"enabled": True})
        wb_mistral.import_accounts(cfg, "a1|mstrl_sse_key_0001", refresh=False)
        pool = wb_mistral.pool_for(self.adir)
        acct = pool.snapshot_accounts()[0]

        # Fragmented tool_calls WITHOUT index: chunk 1 has id, chunk 2 omits id -> MUST share index 0
        sse_lines = (
            'data: {"id":"cmpl-1","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"role":"assistant","content":[{"type":"thinking","thinking":[{"type":"text","text":"t1"}]},{"type":"text","text":"hi"}]},"finish_reason":null}]}\n\n'
            'data: {"id":"cmpl-1","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"tool_calls":[{"id":"abc123456","type":"function","function":{"name":"f","arguments":"{\\"a\\":"}}]},"finish_reason":null}]}\n\n'
            'data: {"id":"cmpl-1","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"tool_calls":[{"function":{"arguments":"1}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":100,"completion_tokens":10,"total_tokens":110,"prompt_tokens_details":{"cached_tokens":80}}}\n\n'
            'data: [DONE]\n\n'
        ).encode("utf-8")
        pool.acquire_account(acct)
        stream = wb_mistral.MistralStream(_FakeHTTPResponse(sse_lines), "m", acct, pool, requested_model="alias-m", bucket="vibe")
        with stream:
            stream.preflight()
            frames = list(stream)
        self.assertEqual(acct.in_flight, 0)
        c1 = json.loads(frames[1][6:].decode("utf-8"))
        c2 = json.loads(frames[2][6:].decode("utf-8"))
        self.assertEqual(c1["choices"][0]["delta"]["tool_calls"][0]["index"], 0)
        self.assertEqual(c2["choices"][0]["delta"]["tool_calls"][0]["index"], 0)

        # Non-stream full JSON response must be converted to SSE rather than swallowed
        full_json = json.dumps({
            "id": "cmpl-ns",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "full answer"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7},
        }).encode("utf-8")
        pool.acquire_account(acct)
        ns_stream = wb_mistral.MistralStream(_FakeHTTPResponse(full_json), "m", acct, pool, requested_model="alias-m")
        with ns_stream:
            ns_stream.preflight()
            ns_frames = list(ns_stream)
        self.assertIn("full answer", ns_frames[0].decode("utf-8"))

        # Empty stream in preflight must raise MistralUnavailable(code="empty_stream")
        pool.acquire_account(acct)
        empty_stream = wb_mistral.MistralStream(_FakeHTTPResponse(b"data: [DONE]\n\n"), "m", acct, pool)
        with empty_stream:
            with self.assertRaises(wb_mistral.MistralUnavailable) as ctx:
                empty_stream.preflight()
            self.assertEqual(ctx.exception.code, "empty_stream")
        self.assertEqual(acct.in_flight, 0)

    def test_open_chat_incomplete_read_and_resource_cleanup(self):
        cfg = wb_mistral.save_config(self.adir, {"enabled": True})
        wb_mistral.import_accounts(cfg, "a1|mstrl_inc_0001\na2|mstrl_inc_0002", refresh=False)
        pool = wb_mistral.pool_for(self.adir)
        bad_resp = _FakeHTTPResponse(b"", raise_on_read=http.client.IncompleteRead(b"partial"))
        good_resp = _FakeHTTPResponse(b'data: {"id":"ok","choices":[{"index":0,"delta":{"content":"recovered"},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n')
        seq = [bad_resp, good_resp]

        with mock.patch.object(wb_mistral, "_open_mistral_http", side_effect=seq):
            stream, used_acct, _ = wb_mistral.open_chat(cfg, {"model": "mistral-large-latest", "messages": [{"role": "user", "content": "hi"}]})
            with stream:
                out = b"".join(stream)
        self.assertIn(b"recovered", out)
        self.assertTrue(bad_resp.closed)
        self.assertTrue(good_resp.closed)
        for a in pool.snapshot_accounts():
            self.assertEqual(a.in_flight, 0)

    def test_dual_pool_429_quota_fallback_and_budget_refresh(self):
        cfg = wb_mistral.save_config(self.adir, {"enabled": True, "budget_fallback_mode": "vibe_then_api"})
        wb_mistral.import_accounts(cfg, "a1|vibeKey12345678901234567890123456|studioKey987654321098765432109876", refresh=False)
        pool = wb_mistral.pool_for(self.adir)
        acct = pool.snapshot_accounts()[0]

        # Non-quota errors (timeout / 502) on Vibe must NOT cross-fall back to the same account's Studio ($30) pool
        timeout_calls = []

        def fake_timeout(a, c, req_body, bucket="vibe", session_key=None, timeout=45.0):
            timeout_calls.append(bucket)
            raise wb_mistral.MistralUnavailable("连接上游超时或断开：timed out", status=502, code="network_error")

        with mock.patch.object(wb_mistral, "_open_mistral_http", side_effect=fake_timeout):
            with self.assertRaises(wb_mistral.MistralUnavailable):
                wb_mistral.open_chat(cfg, {"model": "mistral-large-latest", "messages": [{"role": "user", "content": "hi"}]})
        self.assertEqual(timeout_calls, ["vibe"])
        self.assertEqual(acct.in_flight, 0)

        # HTTP 429 quota error with Retry-After must NOT set account-wide cool_until -> immediately falls back to Studio
        calls = []

        def fake_open(a, c, req_body, bucket="vibe", session_key=None, timeout=45.0):
            calls.append((bucket, a.key_for_bucket(bucket)))
            if bucket == "vibe":
                raise wb_mistral.MistralQuotaError("Vibe monthly budget exhausted", status=429, headers={"Retry-After": "60"})
            return _FakeHTTPResponse(b'data: {"id":"s1","choices":[{"index":0,"delta":{"content":"studio ok"},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n')

        with mock.patch.object(wb_mistral, "_open_mistral_http", side_effect=fake_open):
            stream, used, _ = wb_mistral.open_chat(cfg, {"model": "mistral-large-latest", "messages": [{"role": "user", "content": "hi"}]})
            with stream:
                list(stream)
        self.assertEqual(used.uid, acct.uid)
        self.assertEqual(calls[0][0], "vibe")
        self.assertEqual(calls[1][0], "api")
        self.assertEqual(acct.cool_until, 0.0)
        self.assertGreater(acct.vibe_cool_until, time.time())

        # Non-manual background budget refresh with lagging bill (95%) must NOT clear runtime 402/quota cooldown
        acct.vibe_quota = {"percent": 95.0, "total": 300.0, "used": 285.0, "remaining": 15.0, "payg_enabled": False}
        queried_keys = []

        def fake_json(method, url, headers, **kw):
            queried_keys.append((url.rsplit("/", 1)[-1], headers.get("Authorization")))
            if url.endswith("billing/subscription"):
                return 200, {}, {"plan_name": "INDIVIDUAL", "payg_enabled": False, "vibe_payg_enabled": False}
            return 200, {}, {
                "vibe_budget": {"usage_percentage": 95.0, "initial_budget": 300.0},
                "api_budget": {"usage_percentage": 20.0, "initial_budget": 30.0},
            }

        with mock.patch.object(wb_mistral, "_http_json", side_effect=fake_json):
            wb_mistral.refresh_account_budget(cfg, acct, manual=False)
        self.assertGreater(acct.vibe_cool_until, time.time())
        # Separate studio key must have been queried directly for api_budget
        self.assertTrue(any("studioKey" in str(auth) for _, auth in queried_keys))

    def test_single_account_anti_lockout_and_multi_account_cooldown(self):
        cfg = wb_mistral.save_config(self.adir, {"enabled": True})
        wb_mistral.import_accounts(cfg, "solo|mstrl_solo_key_0001", refresh=False)
        pool = wb_mistral.pool_for(self.adir)
        solo = pool.snapshot_accounts()[0]

        pool.capture_rate_limits(solo, {"Retry-After": "60"}, status=502)
        self.assertEqual(solo.cool_until, 0.0)
        for _ in range(5):
            pool.note_failure(solo, wb_mistral.MistralUnavailable("reset", status=502), bucket="vibe")
        self.assertEqual(solo.cool_until, 0.0)

        wb_mistral.import_accounts(cfg, "peer|mstrl_peer_key_0002|mstrl_peer_studio_0002", refresh=False)
        solo._transient_count = 0
        for _ in range(3):
            pool.note_failure(solo, wb_mistral.MistralUnavailable("reset", status=502), bucket="vibe")
        self.assertGreater(solo.cool_until, time.time())

        # Separate studio key: 429 on vibe cools only vibe_cool_until, leaving api bucket usable
        peer = pool.snapshot_accounts()[1]
        pool.capture_rate_limits(peer, {"Retry-After": "30"}, status=429, bucket="vibe")
        self.assertEqual(peer.cool_until, 0.0)
        self.assertGreater(peer.vibe_cool_until, time.time() + 10)
        self.assertEqual(peer.api_cool_until, 0.0)

    def test_pkce_ssrf_and_concurrent_poll_dedup(self):
        cfg = wb_mistral.save_config(self.adir, {"enabled": True})
        mgr = wb_mistral.MistralPkceManager()

        # Invalid base_url in PKCE start must fail SSRF check immediately
        with self.assertRaises(wb_mistral.MistralBadRequest):
            mgr.start(cfg, base_url="http://127.0.0.1:8080")

        # Invalid poll_url path prefix must be blocked
        with mock.patch.object(wb_mistral, "_http_json", return_value=(200, {}, {
            "process_id": "proc_bad_path",
            "sign_in_url": "https://console.mistral.ai/vibe/auth?p=1",
            "poll_url": "https://console.mistral.ai/admin/secret",
        })):
            with self.assertRaises(wb_mistral.MistralUnavailable):
                mgr.start(cfg)

        # Concurrent poll while exchange is in progress must return pending without double exchange
        with mock.patch.object(wb_mistral, "_http_json", return_value=(200, {}, {
            "process_id": "proc_race_1",
            "sign_in_url": "https://console.mistral.ai/vibe/auth?p=1",
            "poll_url": "https://console.mistral.ai/api/vibe/sign-in/proc_race_1",
        })):
            mgr.start(cfg, label="race@example.com")
        mgr._attempts["proc_race_1"]["in_exchange"] = True
        r_dup = mgr.poll(cfg, "proc_race_1")
        self.assertEqual(r_dup["status"], "pending")

    def test_core_pool_redis_dirty_and_remove_affinity_cleanup(self):
        cfg = wb_mistral.save_config(self.adir, {"enabled": True, "core_pool_size": 1, "core_max_sessions": 2})
        wb_mistral.import_accounts(cfg, "a1|mstrl_core_0001\na2|mstrl_core_0002", refresh=False)
        pool = wb_mistral.pool_for(self.adir)
        pool.apply_core_pool(config=cfg)
        pool.ensure_core_slots_for_view()
        core_uid = pool.core_pool_status()["active_uids"][0]
        core_acct = pool.get(core_uid)
        pool.note_success(core_acct, session_key="sess-sticky")

        # Callable inflight_keys (as passed by wb_proxy.session_inflight_keys) must unpack cleanly:
        # 1) fill 2nd core lease on core_uid with sess-core-2
        # 2) core is now full (2/2) -> sess-core-3 & sess-core-4 pull up standby account instead of evicting
        # 3) all accounts (core + standby) now full -> sess-core-5 evicts an idle <10k session while protecting in-flight sess-sticky
        cands2 = pool.select_candidates(cfg, session_key="sess-core-2", inflight_keys=lambda: ("sess-sticky",), estimated_tokens=500)
        self.assertTrue(cands2 and cands2[0][0].uid == core_uid)
        self.assertEqual(pool.affinity.peek("sess-core-2"), core_uid)

        standby_uid = next(a.uid for a in pool.snapshot_accounts() if a.uid != core_uid)
        cands3 = pool.select_candidates(cfg, session_key="sess-core-3", inflight_keys=lambda: ("sess-sticky",), estimated_tokens=500)
        self.assertTrue(cands3 and cands3[0][0].uid == standby_uid)
        self.assertEqual(pool.affinity.peek("sess-core-3"), standby_uid)
        self.assertGreaterEqual(pool.core_pool_status(config=cfg)["overflow_picks"], 1)

        cands4 = pool.select_candidates(cfg, session_key="sess-core-4", inflight_keys=lambda: ("sess-sticky",), estimated_tokens=500)
        self.assertTrue(cands4 and cands4[0][0].uid == standby_uid)
        self.assertEqual(pool.affinity.peek("sess-core-4"), standby_uid)

        # Now both core_uid (2/2) and standby_uid (2/2) are full; 5th session triggers <10k eviction while protecting in-flight sess-sticky
        cands5 = pool.select_candidates(cfg, session_key="sess-core-5", inflight_keys=lambda: ("sess-sticky",), estimated_tokens=500)
        self.assertTrue(cands5)
        self.assertEqual(pool.affinity.peek("sess-sticky"), core_uid)
        self.assertEqual(pool.affinity.peek("sess-core-5"), cands5[0][0].uid)
        st_after = pool.core_pool_status(config=cfg)
        self.assertGreaterEqual(st_after["evictions"], 1)
        self.assertGreaterEqual(st_after["evicted_small"], 1)

        snap = pool.export_core_state(force=True)
        self.assertEqual(len(snap["core_slots"]), 1)
        self.assertIsNone(pool.export_core_state(force=False))
        # mark_core_state_dirty restores dirty flag for wb_redis_state retry
        pool.mark_core_state_dirty()
        self.assertIsNotNone(pool.export_core_state(force=False))

        # remove() must purge SessionAffinity.bindings for that uid
        pool.remove(core_uid)
        self.assertIsNone(pool.affinity.peek("sess-sticky"))
        self.assertIsNone(pool.affinity.peek("sess-core-2"))

        # restore_core_state must NOT populate core_slots when core_pool_size == 0
        cfg0 = wb_mistral.save_config(self.adir, {"core_pool_size": 0})
        pool.apply_core_pool(config=cfg0)
        res0 = pool.restore_core_state({"core_slots": [pool.snapshot_accounts()[0].uid], "bindings": {}})
        self.assertEqual(res0["restored_slots"], 0)

    def test_proxy_http_integration_stream_responses_messages_export_and_redaction(self):
        old_adir = wb_proxy.ACCOUNTS_DIR
        old_api_key = wb_proxy.API_KEY
        wb_proxy.ACCOUNTS_DIR = self.adir
        wb_proxy.API_KEY = "test-hub-key"
        wb_settings.set_panel_password(self.adir, "panel-pass-123")
        wb_settings.set_enable_anthropic_messages(self.adir, True)
        panel_tok = wb_proxy.PANEL.create()
        wb_mistral.save_config(self.adir, {
            "enabled": True,
            "model_map": {"deepseek-v4.1-flash": "deepseek-v4-1-flash-1017"},
        })
        # Include phone-like digit sequence inside API key to verify export redactor doesn't corrupt it
        phone_like_key = "key-13812345678-xyz999"
        wb_mistral.import_accounts(wb_mistral.load_config(self.adir), f"u1|{phone_like_key}", refresh=False)

        # Verify public error sanitizer redacts Bearer tokens, proxy creds, and vendor names
        san = wb_proxy._sanitize_mistral_public_error("Mistral Vibe error via http://user:secret@10.0.0.1:8080 Bearer rawSecretTok123")
        self.assertNotIn("secret", san)
        self.assertNotIn("rawSecretTok123", san)
        self.assertNotIn("Mistral", san)

        server = ThreadingHTTPServer(("127.0.0.1", 0), wb_proxy.Handler)
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()
        base = "http://127.0.0.1:%d" % port

        def req_raw(method, path, body=None, headers=None):
            data = json.dumps(body).encode("utf-8") if body is not None else None
            hdrs = dict(headers or {})
            if data is not None:
                hdrs.setdefault("Content-Type", "application/json")
            r = urllib.request.Request(base + path, data=data, headers=hdrs, method=method)
            with urllib.request.urlopen(r, timeout=5) as resp:
                return resp.status, resp.read().decode("utf-8")

        fake_sse = (
            b'data: {"id":"cmpl-m1","object":"chat.completion.chunk","created":1700000000,"model":"deepseek-v4-1-flash-1017","choices":[{"index":0,"delta":{"role":"assistant","content":"hi from mistral"},"finish_reason":null}]}\n\n'
            b'data: {"id":"cmpl-m1","object":"chat.completion.chunk","created":1700000000,"model":"deepseek-v4-1-flash-1017","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":12,"completion_tokens":4,"total_tokens":16}}\n\n'
            b'data: [DONE]\n\n'
        )

        try:
            with mock.patch.object(wb_mistral, "_open_mistral_http", side_effect=lambda *a, **kw: _FakeHTTPResponse(fake_sse)):
                st, body = req_raw("GET", "/mistral/accounts/export?secrets=1", headers={"X-Panel-Token": panel_tok})
                self.assertEqual(st, 200)
                exp = json.loads(body)
                self.assertEqual(exp["accounts"][0]["apiKey"], phone_like_key)

                # Stream=True chat completions
                st, sse_out = req_raw(
                    "POST", "/v1/chat/completions",
                    body={"model": "deepseek-v4.1-flash", "messages": [{"role": "user", "content": "hi"}], "stream": True},
                    headers={"Authorization": "Bearer test-hub-key", "X-Realm": "mistral"},
                )
                self.assertEqual(st, 200)
                self.assertIn("hi from mistral", sse_out)
                self.assertIn("[DONE]", sse_out)

                # Non-stream chat + Responses + Anthropic Messages
                for path, payload in (
                    ("/v1/chat/completions", {"model": "deepseek-v4.1-flash", "messages": [{"role": "user", "content": "hi"}], "stream": False}),
                    ("/v1/responses", {"model": "deepseek-v4.1-flash", "input": "hi", "stream": False}),
                    ("/v1/messages", {"model": "deepseek-v4.1-flash", "max_tokens": 32, "messages": [{"role": "user", "content": "hi"}], "stream": False}),
                ):
                    st, res_txt = req_raw("POST", path, body=payload, headers={"Authorization": "Bearer test-hub-key", "X-Realm": "mistral"})
                    self.assertEqual(st, 200)
                    self.assertIn("hi from mistral", res_txt)

                # Admin single-account stream test endpoint: unauthorized without panel token -> 401
                uid = wb_mistral.pool_for(self.adir).snapshot_accounts()[0].uid
                with self.assertRaises(urllib.error.HTTPError) as ctx_unauth:
                    req_raw(
                        "POST", "/mistral/accounts/stream-test",
                        body={"uid": uid, "model": "deepseek-v4-1-flash-1017", "bucket": "vibe"},
                    )
                self.assertEqual(ctx_unauth.exception.code, 401)
                ctx_unauth.exception.close()

                st, st_body = req_raw(
                    "POST", "/mistral/accounts/stream-test",
                    body={"uid": uid, "model": "deepseek-v4-1-flash-1017", "bucket": "vibe"},
                    headers={"X-Panel-Token": panel_tok},
                )
                self.assertEqual(st, 200)
                st_res = json.loads(st_body)
                self.assertTrue(st_res["ok"])
                self.assertIn("hi from mistral", st_res["preview"])
                self.assertGreaterEqual(st_res["first_token_ms"], 1)
        finally:
            server.shutdown()
            server.server_close()
            wb_proxy.ACCOUNTS_DIR = old_adir
            wb_proxy.API_KEY = old_api_key

    def test_rate_limits_minute_headers_merge_and_success_clears_cooldown(self):
        cfg = wb_mistral.save_config(self.adir, {"enabled": True})
        wb_mistral.import_accounts(cfg, "u1|k_rl_1111111111111111111111111111", refresh=False)
        pool = wb_mistral.pool_for(self.adir)
        acct = pool.snapshot_accounts()[0]

        # Malformed inf/nan headers must never raise OverflowError or pollute state
        self.assertIsNone(wb_mistral._parse_optional_int("inf"))
        self.assertIsNone(wb_mistral._parse_optional_int("1e309"))
        self.assertIsNone(wb_mistral._parse_optional_int("nan"))
        self.assertEqual(wb_mistral._parse_reset_epoch("inf"), 0.0)
        self.assertEqual(wb_mistral._parse_reset_epoch("nan"), 0.0)

        updated = pool.capture_rate_limits(
            acct,
            {
                "x-ratelimit-limit-req-minute": "1333",
                "x-ratelimit-remaining-req-minute": "1331",
                "x-ratelimit-reset-req-minute": "42",
                "x-ratelimit-limit-tokens-minute": "10000000",
                "x-ratelimit-remaining-tokens-minute": "9999961",
            },
            status=200,
        )
        self.assertTrue(updated)
        self.assertEqual(acct.rate_limits["rpm_limit"], 1333)
        self.assertEqual(acct.rate_limits["rpm_remaining"], 1331)
        self.assertEqual(acct.rate_limits["tpm_limit"], 10000000)
        self.assertEqual(acct.rate_limits["tpm_remaining"], 9999961)

        # Responses without rate-limit headers must not wipe previously captured values
        updated2 = pool.capture_rate_limits(acct, {"content-type": "application/json"}, status=200)
        self.assertFalse(updated2)
        self.assertEqual(acct.rate_limits["rpm_remaining"], 1331)
        self.assertEqual(acct.rate_limits["tpm_remaining"], 9999961)

        pub = acct.to_public_dict(cfg)
        self.assertEqual(pub["rate_limits"]["rpm_remaining"], 1331)

        # note_success clears expired cooldown and force-clears when requested
        acct.cool_until = time.time() - 5.0
        acct.cool_reason = "RATE_LIMIT"
        acct.last_error = "stale"
        pool.note_success(acct, bucket="vibe")
        self.assertEqual(acct.cool_until, 0.0)
        self.assertEqual(acct.cool_reason, "")
        self.assertEqual(acct.last_error, "")

        # Preventive 200 rate-limit cooldown (remaining=0, reset=35) must NOT be wiped by same-request note_success
        fake_sse = b'data: {"id":"cmpl-rl","object":"chat.completion.chunk","created":1700000000,"model":"deepseek-v4-1-flash-1017","choices":[{"index":0,"delta":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n'
        fake_resp = _FakeHTTPResponse(
            fake_sse,
            headers={
                "x-ratelimit-remaining-req-minute": "0",
                "x-ratelimit-reset-req-minute": "35",
            },
        )
        with mock.patch.object(wb_mistral, "_open_mistral_http", return_value=fake_resp):
            stream, _chosen, _ = wb_mistral.open_chat(
                cfg,
                {"model": "deepseek-v4-1-flash-1017", "messages": [{"role": "user", "content": "hi"}]},
            )
            stream.close()
        self.assertGreater(acct.cool_until, time.time() + 20.0)
        self.assertEqual(acct.cool_reason, "RATE_LIMIT")

        # Concurrent sibling failure set after request_started_mono must also be preserved
        started_before = time.monotonic()
        pool.note_failure(acct, wb_mistral.MistralAuthError("bad key", status=401), bucket="vibe")
        auth_cool = acct.cool_until
        pool.note_success(acct, bucket="vibe", request_started_mono=started_before)
        self.assertEqual(acct.cool_until, auth_cool)
        # Explicit force_clear_cooldown (manual test) clears it
        pool.note_success(acct, bucket="vibe", force_clear_cooldown=True)
        self.assertEqual(acct.cool_until, 0.0)

    def test_tier_not_allowed_403_no_cooldown_and_served_models_priority(self):
        cfg = wb_mistral.save_config(self.adir, {"enabled": True, "budget_fallback_mode": "vibe_then_api"})
        wb_mistral.import_accounts(
            cfg,
            "a1|k_tier_111111111111111111111111111|sk_tier_1111111111111111111111111\n"
            "a2|k_tier_222222222222222222222222222|sk_tier_2222222222222222222222222\n"
            "a3|k_tier_333333333333333333333333333|sk_tier_3333333333333333333333333",
            refresh=False,
        )
        pool = wb_mistral.pool_for(self.adir)
        a1, a2, a3 = pool.snapshot_accounts()
        a1.priority = 300
        a2.priority = 200
        a3.priority = 100

        # Real HTTPError classification: 403 code 1910 -> MistralModelTierError, 403 code 19101 -> MistralAuthError
        err_1910 = urllib.error.HTTPError(
            "https://api.mistral.ai/v1/chat/completions", 403, "Forbidden", {},
            io.BytesIO(b'{"code":"1910","type":"tier_not_allowed","message":"upgrade tier"}'),
        )
        with mock.patch.object(wb_mistral, "_http_open", side_effect=err_1910):
            with self.assertRaises(wb_mistral.MistralModelTierError):
                wb_mistral._open_mistral_http(a1, cfg, {"model": "mistral-large-4", "messages": []})

        err_19101 = urllib.error.HTTPError(
            "https://api.mistral.ai/v1/chat/completions", 403, "Forbidden", {},
            io.BytesIO(b'{"code":"19101","message":"forbidden key"}'),
        )
        with mock.patch.object(wb_mistral, "_http_open", side_effect=err_19101):
            with self.assertRaises(wb_mistral.MistralAuthError):
                wb_mistral._open_mistral_http(a1, cfg, {"model": "mistral-large-4", "messages": []})

        # 429 multi-reset header picks exhausted TPM reset (55s) over non-exhausted RPM reset (5s)
        err_429 = urllib.error.HTTPError(
            "https://api.mistral.ai/v1/chat/completions", 429, "Too Many Requests",
            {
                "x-ratelimit-remaining-req-minute": "100",
                "x-ratelimit-reset-req-minute": "5",
                "x-ratelimit-remaining-tokens-minute": "0",
                "x-ratelimit-reset-tokens-minute": "55",
            },
            io.BytesIO(b'{"message":"rate limit exceeded"}'),
        )
        with mock.patch.object(wb_mistral, "_http_open", side_effect=err_429):
            with self.assertRaises(wb_mistral.MistralRateLimitError) as ctx429:
                wb_mistral._open_mistral_http(a1, cfg, {"model": "deepseek-v4-1-flash-1017", "messages": []})
        self.assertGreaterEqual(ctx429.exception.retry_after, 50)

        # Three-state served_models priority: explicitly served (a3) < unsynced (a2) < explicitly missing (a1)
        a1.served_models = ["deepseek-v4-1-flash-1017"]
        a2.served_models = []
        a3.served_models = ["deepseek-v4-1-flash-1017", "mistral-large-4"]
        pool.affinity.bind("sess-tier", a1.uid)
        cands = pool.select_candidates(cfg, session_key="sess-tier", requested_model="mistral-large-4")
        vibe_order = [a.uid for a, b in cands if b == "vibe"]
        self.assertEqual(vibe_order[:3], [a3.uid, a2.uid, a1.uid])

        # Core pool fallback: when sole core slot (a1) lacks model, escape core to pick a3
        cfg_core = wb_mistral.save_config(self.adir, {"enabled": True, "core_pool_size": 1})
        pool.apply_core_pool(config=cfg_core)
        with pool._lock:
            pool._core_slots["default"] = [a1.uid]
        cands_core = pool.select_candidates(cfg_core, requested_model="mistral-large-4")
        self.assertEqual(cands_core[0][0].uid, a3.uid)
        cfg = wb_mistral.save_config(self.adir, {"enabled": True, "core_pool_size": 0})
        pool.apply_core_pool(config=cfg)

        # 403 tier_not_allowed (code 1910) skips both buckets of a1 without cooling a1
        a1.served_models = []
        a2.served_models = []
        a3.served_models = []
        calls = []
        fake_sse = b'data: {"id":"cmpl-t2","object":"chat.completion.chunk","created":1700000000,"model":"mistral-large-4","choices":[{"index":0,"delta":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n'

        def fake_open(acct, _cfg, _body, bucket="vibe", **_kw):
            calls.append((acct.uid, bucket))
            if acct.uid == a1.uid:
                raise wb_mistral.MistralModelTierError("tier not allowed", status=403)
            return _FakeHTTPResponse(fake_sse)

        with mock.patch.object(wb_mistral, "_open_mistral_http", side_effect=fake_open):
            stream, chosen, _ = wb_mistral.open_chat(
                cfg,
                {"model": "mistral-large-4", "messages": [{"role": "user", "content": "hi"}]},
            )
            stream.close()
        self.assertEqual(chosen.uid, a2.uid)
        self.assertEqual(calls, [(a1.uid, "vibe"), (a2.uid, "vibe")])
        self.assertEqual(a1.cool_until, 0.0)
        self.assertEqual(a1.vibe_cool_until, 0.0)
        self.assertEqual(a1.api_cool_until, 0.0)
        self.assertEqual(a1.consec_errors, 0)

    def test_offload_excess_images_quantum_and_max_tokens_cap(self):
        cfg = wb_mistral.load_config(self.adir)
        # 20 images -> unchanged
        msgs_20 = [
            {"role": "user", "content": [{"type": "image_url", "image_url": {"url": f"https://img/{i}.png"}}]}
            for i in range(20)
        ]
        body20, _ = wb_mistral.prepare_mistral_payload(
            {"messages": msgs_20, "max_tokens": 999999}, "deepseek-v4-1-flash-1017", cfg
        )
        img_cnt_20 = sum(
            1 for m in body20["messages"] if isinstance(m.get("content"), list)
            for p in m["content"] if isinstance(p, dict) and p.get("type") == "image_url"
        )
        self.assertEqual(img_cnt_20, 20)
        self.assertEqual(body20["max_tokens"], 128000)

        # 21 images -> oldest 4 replaced (quantum=4), leaving 17 images
        msgs_21 = [
            {"role": "user", "content": [{"type": "image_url", "image_url": {"url": f"https://img/{i}.png"}}]}
            for i in range(21)
        ]
        body21, _ = wb_mistral.prepare_mistral_payload(
            {"messages": msgs_21, "max_tokens": 500000}, "zai-glm-5-3", cfg
        )
        img_cnt_21 = sum(
            1 for m in body21["messages"] if isinstance(m.get("content"), list)
            for p in m["content"] if isinstance(p, dict) and p.get("type") == "image_url"
        )
        self.assertEqual(img_cnt_21, 17)
        self.assertEqual(body21["max_tokens"], 131072)
        self.assertIn("image #1", body21["messages"][0]["content"])
        self.assertIn("image #4", body21["messages"][3]["content"])
        self.assertIsInstance(body21["messages"][4]["content"], list)

        # Prefix boundary check: mistral-large-40 must not collide with mistral-large-4 cap
        body_custom, _ = wb_mistral.prepare_mistral_payload(
            {"messages": [{"role": "user", "content": "hi"}], "max_tokens": 300000},
            "mistral-large-40",
            cfg,
        )
        self.assertEqual(body_custom["max_tokens"], 300000)

    def test_stream_test_account_isolated_from_routing_and_cooldown(self):
        cfg = wb_mistral.save_config(self.adir, {"enabled": True})
        wb_mistral.import_accounts(cfg, "solo|k_st_1111111111111111111111111111", refresh=False)
        pool = wb_mistral.pool_for(self.adir)
        acct = pool.snapshot_accounts()[0]
        acct.cool_until = time.time() + 180.0
        acct.cool_reason = "AUTH_ERROR"
        orig_cool = acct.cool_until

        # Verify _set_response_timeout reaches 3-level fp.raw._sock (HTTPResponse) and _pool_conn.sock
        class _DummySock:
            def __init__(self):
                self.timeout = 10.0
            def settimeout(self, t):
                self.timeout = t
        sock1 = _DummySock()
        nested_resp = type("R", (), {"fp": type("FP", (), {"raw": type("RAW", (), {"_sock": sock1})()})()})()
        self.assertTrue(wb_mistral._set_response_timeout(nested_resp, 3.5))
        self.assertEqual(sock1.timeout, 3.5)

        # Verify MistralStream deadline interrupts infinite keep-alive comment heartbeats
        class _KeepAliveResp:
            def readline(self):
                return b": keep-alive\n"
            def close(self):
                pass
        ka_stream = wb_mistral.MistralStream(
            _KeepAliveResp(), "deepseek-v4-1-flash-1017", acct, pool=None, deadline=time.monotonic() - 0.1
        )
        with self.assertRaises(TimeoutError):
            ka_stream.preflight()

        fake_sse = (
            b'data: {"id":"cmpl-st1","object":"chat.completion.chunk","created":1700000000,"model":"deepseek-v4-1-flash-1017","choices":[{"index":0,"delta":{"role":"assistant","content":"hello"},"finish_reason":null}]}\n\n'
            b'data: {"id":"cmpl-st1","object":"chat.completion.chunk","created":1700000000,"model":"deepseek-v4-1-flash-1017","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":2,"total_tokens":7}}\n\n'
            b'data: [DONE]\n\n'
        )
        fake_resp = _FakeHTTPResponse(
            fake_sse,
            headers={"x-ratelimit-limit-req-minute": "1333", "x-ratelimit-remaining-req-minute": "1330"},
        )
        with mock.patch.object(wb_mistral, "_open_mistral_http", return_value=fake_resp):
            res = wb_mistral.stream_test_account(cfg, acct.uid, model="deepseek-v4-1-flash-1017", bucket="vibe")
        self.assertTrue(res["ok"])
        self.assertEqual(res["preview"], "hello")
        self.assertEqual(res["usage"]["total_tokens"], 7)
        self.assertEqual(acct.in_flight, 0)
        self.assertEqual(acct.stats["requests"], 0)
        self.assertEqual(acct.cool_until, orig_cool)
        self.assertEqual(acct.rate_limits["rpm_remaining"], 1330)

        # Error inside stream_test_account must not mutate cooldown
        acct.cool_until = 0.0
        rl_exc = wb_mistral.MistralRateLimitError(
            "too many requests", status=429, retry_after=90, headers={"Retry-After": "90"}
        )
        with mock.patch.object(wb_mistral, "_open_mistral_http", side_effect=rl_exc):
            res_err = wb_mistral.stream_test_account(cfg, acct.uid, model="deepseek-v4-1-flash-1017", bucket="vibe")
        self.assertFalse(res_err["ok"])
        self.assertEqual(res_err["status"], 429)
        self.assertEqual(acct.cool_until, 0.0)

    def test_vibe_322_fingerprint_migration_and_uuid_affinity(self):
        # Fresh config keeps proven Speakeasy SDK UA and 25 MB raw limit
        fresh = wb_mistral.load_config(self.adir)
        self.assertEqual(fresh["user_agent"], "speakeasy-sdk/python 3.5.0 2.935.1 1.0.0 mistralai")
        self.assertEqual(fresh["max_request_body_mb"], 25)

        cfg_path = wb_mistral._config_path(self.adir)
        os.makedirs(os.path.dirname(cfg_path), exist_ok=True)
        # v1 migrates legacy 18s timeout -> 14s while keeping Speakeasy UA untouched
        with open(cfg_path, "w", encoding="utf-8") as f:
            json.dump({
                "enabled": True,
                "first_token_timeout_seconds": 18,
                "user_agent": "speakeasy-sdk/python 3.5.0 2.935.1 1.0.0 mistralai",
            }, f)
        v1_mig = wb_mistral.load_config(self.adir)
        self.assertEqual(v1_mig["first_token_timeout_seconds"], 14)
        self.assertEqual(v1_mig["user_agent"], wb_mistral.DEFAULT_USER_AGENT)

        # v2 preserves explicit v2 18s timeout and existing UA
        with open(cfg_path, "w", encoding="utf-8") as f:
            json.dump({
                "config_version": 2,
                "enabled": True,
                "first_token_timeout_seconds": 18,
                "user_agent": "speakeasy-sdk/python 3.5.0 2.935.1 1.0.0 mistralai",
            }, f)
        v2_mig = wb_mistral.load_config(self.adir)
        self.assertEqual(v2_mig["first_token_timeout_seconds"], 18)
        self.assertEqual(v2_mig["user_agent"], wb_mistral.DEFAULT_USER_AGENT)

        # Control chars in persisted config.json UA fall back to safe default
        with open(cfg_path, "w", encoding="utf-8") as f:
            json.dump({"config_version": 3, "enabled": True, "user_agent": "bad\r\nX-Injected: 1"}, f)
        self.assertEqual(wb_mistral.load_config(self.adir)["user_agent"], wb_mistral.DEFAULT_USER_AGENT)

        # Custom UA is preserved untouched
        custom = wb_mistral.save_config(self.adir, {"user_agent": "mistral-client-python/Mistral-Vibe/3.3.0"})
        self.assertEqual(custom["user_agent"], "mistral-client-python/Mistral-Vibe/3.3.0")

        # x-affinity preserves safe pfx-* and UUID keys verbatim for sticky KV-cache routing,
        # and hashes unsafe/surrogate/newline inputs safely without crashing
        orig_uuid = "A4072215-4829-42D1-93B4-D4E7B9278D90"
        self.assertEqual(wb_mistral.build_affinity_header(orig_uuid), {"x-affinity": orig_uuid})
        self.assertIsNone(wb_mistral.UUID_RE.match(orig_uuid + "\n"))
        self.assertEqual(
            wb_mistral.build_affinity_header("pfx-7a62bef6cf6fe61b"),
            {"x-affinity": "pfx-7a62bef6cf6fe61b"},
        )
        surrogate_hdr = wb_mistral.build_affinity_header("bad-\ud800-key")["x-affinity"]
        self.assertRegex(surrogate_hdr, r"^[0-9a-f]{32}$")
        nl_hdr = wb_mistral.build_affinity_header(orig_uuid + "\nX-Bad: 1")["x-affinity"]
        self.assertRegex(nl_hdr, r"^[0-9a-f]{32}$")

        # Full vibe attribution: unique per-request message_id, strict dict[str, str], client preservation
        cfg_attr = wb_mistral.save_config(self.adir, {
            "enabled": True,
            "user_agent": wb_mistral.DEFAULT_USER_AGENT,
            "full_vibe_attribution": True,
        })
        req_with_meta = {
            "messages": [{"role": "user", "content": "hi"}],
            "metadata": {"session_id": None, "custom_tag": "keep", "turn": 3, "nested": {"x": 1}},
        }
        body1, _ = wb_mistral.prepare_mistral_payload(
            req_with_meta, "deepseek-v4-1-flash-1017", cfg_attr, bucket="vibe", session_key="pfx-7a62bef6cf6fe61b"
        )
        body2, _ = wb_mistral.prepare_mistral_payload(
            req_with_meta, "deepseek-v4-1-flash-1017", cfg_attr, bucket="vibe", session_key="pfx-7a62bef6cf6fe61b"
        )
        meta1, meta2 = body1["metadata"], body2["metadata"]
        self.assertEqual(meta1["call_source"], "vibe_code")
        self.assertEqual(meta1["client_name"], "vibe_client")
        self.assertEqual(meta1["version"], "3.2.2")
        self.assertRegex(meta1["session_id"], r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
        self.assertEqual(meta1["session_id"], meta2["session_id"])
        self.assertEqual(meta1["custom_tag"], "keep")
        self.assertEqual(meta1["turn"], "3")
        self.assertNotIn("nested", meta1)
        self.assertNotEqual(meta1["message_id"], meta2["message_id"])
        self.assertTrue(all(isinstance(k, str) and isinstance(v, str) for k, v in meta1.items()))

        # bucket="api" omits Vibe call_source and attribution fields
        api_body, _ = wb_mistral.prepare_mistral_payload(
            {"messages": [{"role": "user", "content": "hi"}]},
            "deepseek-v4-1-flash-1017",
            cfg_attr,
            bucket="api",
            session_key="pfx-7a62bef6cf6fe61b",
        )
        self.assertNotIn("call_source", api_body.get("metadata") or {})
        self.assertNotIn("client_name", api_body.get("metadata") or {})

    def test_raw_body_over_25mb_rejected_before_compression_and_upstream_413_no_retry(self):
        cfg = wb_mistral.save_config(self.adir, {"enabled": True, "max_request_body_mb": 25})
        wb_mistral.import_accounts(cfg, "a1|mstrl_size_key_0001\na2|mstrl_size_key_0002", refresh=False)
        req = {"model": "deepseek-v4-1-flash-1017", "messages": [{"role": "user", "content": "hi"}]}

        # > 25 MiB raw_body_bytes fails fast with HTTP 413 BEFORE _prepare_mistral_base / compression
        with mock.patch.object(wb_mistral, "_prepare_mistral_base", side_effect=AssertionError("must not compress oversized raw request")):
            with self.assertRaises(wb_mistral.MistralBadRequest) as ctx:
                wb_mistral.open_chat(cfg, req, raw_body_bytes=25 * 1024 * 1024 + 1)
        self.assertEqual(ctx.exception.status, 413)
        self.assertEqual(ctx.exception.code, "request_too_large")
        self.assertIn("25.1 MB", str(ctx.exception))

        # <= 25 MiB raw_body_bytes proceeds without checking post-compression size
        fake_sse = (
            b'data: {"id":"cmpl-ok","object":"chat.completion.chunk","created":1700000000,"model":"deepseek-v4-1-flash-1017","choices":[{"index":0,"delta":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}\n\n'
            b'data: [DONE]\n\n'
        )
        with mock.patch.object(wb_mistral, "_open_mistral_http", return_value=_FakeHTTPResponse(fake_sse)):
            stream, _acct, _model = wb_mistral.open_chat(cfg, req, raw_body_bytes=25 * 1024 * 1024)
            stream.close()

        # Without raw_body_bytes, direct open_chat checks pre-compression estimated payload size
        cfg_1mb = wb_mistral.save_config(self.adir, {"enabled": True, "max_request_body_mb": 1})
        big_req = {"model": "deepseek-v4-1-flash-1017", "messages": [{"role": "user", "content": "a" * (1024 * 1024 + 64)}]}
        with mock.patch.object(wb_mistral, "_prepare_mistral_base", side_effect=AssertionError("must reject before compression")):
            with self.assertRaises(wb_mistral.MistralBadRequest) as ctx2:
                wb_mistral.open_chat(cfg_1mb, big_req)
        self.assertEqual(ctx2.exception.status, 413)

        # Upstream Mistral HTTP 413 must fail immediately without retrying other accounts or cooling down
        pool = wb_mistral.pool_for(self.adir)
        http_413 = urllib.error.HTTPError(
            "https://api.mistral.ai/v1/chat/completions", 413, "Payload Too Large", {}, io.BytesIO(b'{"message":"too large"}')
        )
        open_calls = []

        def fake_http_open(*args, **kwargs):
            open_calls.append(1)
            raise http_413

        with mock.patch.object(wb_mistral, "_http_open", side_effect=fake_http_open):
            with self.assertRaises(wb_mistral.MistralBadRequest) as ctx3:
                wb_mistral.open_chat(cfg, req, raw_body_bytes=1024)
        self.assertEqual(ctx3.exception.status, 413)
        self.assertEqual(ctx3.exception.code, "request_too_large")
        self.assertEqual(len(open_calls), 1)
        self.assertTrue(all(a.consec_errors == 0 and a.cool_until == 0.0 for a in pool.accounts))

    def test_proxy_mistral_ingress_413_negative_chunked_and_compact(self):
        # 1. _read_chunked_body rejects negative hex chunk size (prevents max_bytes bypass)
        dummy_h = wb_proxy.Handler.__new__(wb_proxy.Handler)
        dummy_h.rfile = io.BytesIO(b"-100\r\n\r\n10\r\n" + b"A" * 16 + b"\r\n0\r\n\r\n")
        dummy_h.close_connection = False
        dummy_h._body_consumed = False
        with self.assertRaises(wb_proxy.BadJSON):
            dummy_h._read_chunked_body(max_bytes=8)

        # 2. _stream_abort_error_meta preserves 413 from follow-up MistralBadRequest
        self.assertEqual(
            wb_proxy._stream_abort_error_meta(wb_mistral.MistralBadRequest("too big", status=413)),
            (413, "request_too_large", "request_too_large", "request_too_large"),
        )

        # 3. Live HTTP ingress enforces max_request_body_mb across chat, messages, and responses/compact
        wb_mistral.save_config(self.adir, {"enabled": True, "max_request_body_mb": 1})
        wb_settings.set_enable_anthropic_messages(self.adir, True)
        wb_settings.set_api_keys(self.adir, [{"key": "wb_ms_413_key", "name": "ms413", "realm": "mistral", "enabled": True}])

        udir = os.path.join(self._tmp.name, "usage")
        os.makedirs(udir, exist_ok=True)
        ulog = os.path.join(udir, "usage.jsonl")
        recorded_errors = []

        def fake_record_error(model, status, message, **kwargs):
            recorded_errors.append((model, status, message, kwargs))

        server = ThreadingHTTPServer(("127.0.0.1", 0), wb_proxy.Handler)
        port = server.server_address[1]
        t = threading.Thread(target=server.serve_forever, daemon=True)
        t.start()
        try:
            with mock.patch.object(wb_proxy, "ACCOUNTS_DIR", self.adir), \
                 mock.patch.object(wb_proxy, "USAGE_DIR", udir), \
                 mock.patch.object(wb_proxy, "USAGE_LOG", ulog), \
                 mock.patch.object(wb_proxy, "record_error", side_effect=fake_record_error):
                oversized = json.dumps({
                    "model": "deepseek-v4.1-flash",
                    "messages": [{"role": "user", "content": "x" * (1024 * 1024 + 512)}],
                }).encode("utf-8")
                for path, hdrs, expect_nested_type in (
                    ("/v1/chat/completions", {"Authorization": "Bearer wb_ms_413_key"}, "request_too_large"),
                    ("/v1/messages", {"x-api-key": "wb_ms_413_key", "anthropic-version": "2023-06-01"}, "request_too_large"),
                    ("/v1/responses/compact", {"Authorization": "Bearer wb_ms_413_key"}, "request_too_large"),
                ):
                    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
                    try:
                        conn.request("POST", path, body=oversized, headers=dict(hdrs, **{"Content-Type": "application/json"}))
                        resp = conn.getresponse()
                        body = json.loads(resp.read().decode("utf-8"))
                        self.assertEqual(resp.status, 413, f"expected 413 on {path}, got {resp.status}: {body}")
                        self.assertEqual((body.get("error") or {}).get("type"), expect_nested_type)
                    finally:
                        conn.close()
                self.assertEqual(len(recorded_errors), 3)
                for _model, st, _msg, kw in recorded_errors:
                    self.assertEqual(st, 413)
                    self.assertEqual(kw.get("realm"), "mistral")
        finally:
            server.shutdown()
            server.server_close()

    def test_auth_401_stop_loss_and_poison_pill_reused_socket(self):
        cfg = wb_mistral.save_config(
            self.adir,
            {"enabled": True, "budget_fallback_mode": "api_only", "hedge_delay_seconds": 0},
        )
        pool = wb_mistral.pool_for(self.adir)
        acct = pool.upsert({"uid": "ms_401_shared", "label": "bad", "apiKey": "bad-key-1234567890"})
        calls = []

        def fake_open(_acct, _cfg, _body, bucket="vibe", session_key=None, timeout=14.0):
            calls.append(bucket)
            raise wb_mistral.MistralAuthError("Invalid API key", status=401)

        with mock.patch.object(wb_mistral, "_open_mistral_http", side_effect=fake_open):
            with self.assertRaises(wb_mistral.MistralAuthError):
                wb_mistral.open_chat(cfg, {"model": "mistral-large-latest", "messages": [{"role": "user", "content": "hi"}]})
        # Sharing one key across api/vibe must NOT retry the exact same dead key on vibe
        self.assertEqual(calls, ["api"])
        self.assertEqual(acct.cool_reason, "AUTH_INVALID")
        self.assertGreater(acct.cool_until - time.time(), wb_mistral.COOLDOWN_AUTH_INVALID - 30.0)

        # Generic 401 "Unauthorized" uses short COOLDOWN_AUTH (300s), NOT 3600s
        acct_soft = pool.upsert({"uid": "ms_401_soft", "label": "soft", "apiKey": "soft-key-1234567890"})
        pool.note_failure(acct_soft, wb_mistral.MistralAuthError("Unauthorized", status=401), bucket="vibe")
        self.assertEqual(acct_soft.cool_reason, "AUTH_ERROR")
        self.assertLess(acct_soft.cool_until - time.time(), wb_mistral.COOLDOWN_AUTH + 30.0)

        # Poison-pill protection: reused keep-alive socket empty_stream must not penalize account
        acct2 = pool.upsert({"uid": "ms_reused_ok", "label": "good", "apiKey": "good-key-1234567890"})
        err_empty = wb_mistral.MistralUnavailable("empty", status=502, code="empty_stream")
        err_empty._wb_pool_reused = True
        pool.note_failure(acct2, err_empty, bucket="vibe")
        self.assertEqual(acct2.consec_errors, 0)
        self.assertEqual(acct2.cool_until, 0.0)

        # Reused keep-alive socket ConnectionResetError during preflight must map to network_error (not stream_timeout)
        cfg_reused = wb_mistral.save_config(
            self.adir,
            {"enabled": True, "budget_fallback_mode": "vibe_only", "hedge_delay_seconds": 0},
        )

        class _ResetResp:
            headers = {}
            status = 200
            _wb_pool_reused = True
            def readline(self):
                raise ConnectionResetError("reset by peer")
            def read(self, _n=-1):
                return b""
            def close(self):
                pass

        with mock.patch.object(wb_mistral, "_open_mistral_http", return_value=_ResetResp()):
            with self.assertRaises(wb_mistral.MistralUnavailable) as ctx:
                wb_mistral.open_chat(
                    cfg_reused,
                    {"model": "mistral-large-latest", "messages": [{"role": "user", "content": "hi"}]},
                    allowed_accounts={acct2.uid},
                )
        self.assertEqual(ctx.exception.code, "network_error")
        self.assertEqual(acct2.consec_errors, 0)

    def test_smart_hedging_slow_leg1_cancelled_and_fast_leg1_skips_hedge(self):
        self.assertIn("hedge_delay_seconds", wb_mistral.DEFAULT_CONFIG)
        cfg_frac = wb_mistral.save_config(
            self.adir,
            {"enabled": True, "budget_fallback_mode": "vibe_only", "hedge_delay_seconds": 0.25},
        )
        self.assertAlmostEqual(cfg_frac["hedge_delay_seconds"], 0.25)
        cfg_nan = wb_mistral.save_config(
            self.adir,
            {"enabled": True, "hedge_delay_seconds": float("nan")},
        )
        self.assertEqual(cfg_nan["hedge_delay_seconds"], wb_mistral.DEFAULT_HEDGE_DELAY_SECONDS)

        cfg = wb_mistral.save_config(
            self.adir,
            {"enabled": True, "budget_fallback_mode": "vibe_only", "hedge_delay_seconds": 0.25},
        )
        pool = wb_mistral.pool_for(self.adir)
        a1 = pool.upsert({"uid": "ms_h1", "label": "h1", "apiKey": "key-h1-1234567890", "priority": 200})
        a2 = pool.upsert({"uid": "ms_h2", "label": "h2", "apiKey": "key-h2-1234567890", "priority": 100})
        # Simulate a sibling concurrent request holding 1 slot on a1: loser release must NOT double-decrement it!
        pool.acquire_account(a1)
        self.assertEqual(a1.in_flight, 1)
        seen_uids = []

        class _FakeResp:
            def __init__(self, lines, delay=0.0):
                self._lines = list(lines)
                self._delay = delay
                self._closed = False
                self.headers = {}
                self.status = 200
                self._wb_pool_reused = False

            def readline(self):
                if self._delay:
                    time.sleep(self._delay)
                if self._closed or not self._lines:
                    return b""
                return self._lines.pop(0)

            def read(self, _n=-1):
                return b""

            def isclosed(self):
                return self._closed

            def close(self):
                self._closed = True

        good_lines = [
            b'data: {"id":"1","model":"mistral-large-latest","choices":[{"delta":{"content":"ok"}}]}\n',
            b'data: [DONE]\n',
        ]

        def slow_then_fast(acct, _cfg, _body, bucket="vibe", session_key=None, timeout=14.0):
            seen_uids.append(acct.uid)
            if acct.uid == a1.uid:
                return _FakeResp(good_lines, delay=0.8)
            return _FakeResp(good_lines, delay=0.01)

        with mock.patch.object(wb_mistral, "_open_mistral_http", side_effect=slow_then_fast):
            stream, win_acct, _model = wb_mistral.open_chat(
                cfg, {"model": "mistral-large-latest", "messages": [{"role": "user", "content": "hi"}]}
            )
            try:
                self.assertEqual(win_acct.uid, a2.uid)
                self.assertEqual(set(seen_uids), {a1.uid, a2.uid})
                self.assertEqual(a1.consec_errors, 0)
            finally:
                stream.close()
        # Wait briefly for aborted Leg 1 worker to finish its finally block
        deadline_wait = time.monotonic() + 2.0
        while a1.in_flight > 1 and time.monotonic() < deadline_wait:
            time.sleep(0.02)
        self.assertEqual(a1.in_flight, 1)  # sibling request slot intact (no double release!)
        pool.release(a1)
        self.assertEqual(a1.in_flight, 0)

        # In-flight hedge: Leg 1 fails with 429 at 0.35s (> hedge_delay=0.25s) while Leg 2 wins at 0.45s
        def inflight_429_and_win(acct, _cfg, _body, bucket="vibe", session_key=None, timeout=14.0):
            if acct.uid == a1.uid:
                time.sleep(0.35)
                raise wb_mistral.MistralRateLimitError("rate limit", status=429, retry_after=30)
            return _FakeResp(good_lines, delay=0.20)

        a1.cool_until = 0.0
        with mock.patch.object(wb_mistral, "_open_mistral_http", side_effect=inflight_429_and_win):
            stream, win_acct, _model = wb_mistral.open_chat(
                cfg, {"model": "mistral-large-latest", "messages": [{"role": "user", "content": "hi"}]}
            )
            stream.close()
        self.assertEqual(win_acct.uid, a2.uid)
        self.assertGreater(a1.cool_until, time.time())
        a1.cool_until = 0.0

        # Fast-fail on Leg 1 must advance idx by exactly 1 (no double increment in finally)
        attempts = []
        a3 = pool.upsert({"uid": "ms_h3", "label": "h3", "apiKey": "key-h3-1234567890", "priority": 90})
        a4 = pool.upsert({"uid": "ms_h4", "label": "h4", "apiKey": "key-h4-1234567890", "priority": 80})

        def fail_three_then_ok(acct, _cfg, _body, bucket="vibe", session_key=None, timeout=14.0):
            attempts.append(acct.uid)
            if len(attempts) < 4:
                raise wb_mistral.MistralRateLimitError("rate limit", status=429, retry_after=30)
            return _FakeResp(good_lines, delay=0.01)

        with mock.patch.object(wb_mistral, "_open_mistral_http", side_effect=fail_three_then_ok):
            stream, _win_acct, _model = wb_mistral.open_chat(
                cfg, {"model": "mistral-large-latest", "messages": [{"role": "user", "content": "hi"}]}
            )
            stream.close()
        self.assertEqual(len(attempts), 4)
        for ax in (a1, a2, a3, a4):
            ax.cool_until = 0.0

        # Fast Leg 1 finishes before hedge_delay -> Leg 2 is never called
        seen_uids.clear()
        with mock.patch.object(wb_mistral, "_open_mistral_http", side_effect=lambda acct, *_a, **_kw: (seen_uids.append(acct.uid), _FakeResp(good_lines, delay=0.01))[1]):
            stream, _win_acct, _model = wb_mistral.open_chat(
                cfg, {"model": "mistral-large-latest", "messages": [{"role": "user", "content": "hi"}]}
            )
            try:
                self.assertEqual(len(seen_uids), 1)
            finally:
                stream.close()

    def test_upstream_pool_dns_cache_round_robin_and_invalidate(self):
        import wb_upstream_pool as P

        P._DNS_CACHE.clear()
        P._DNS_GEN.clear()
        calls = []

        def fake_getaddrinfo(host, port, *_args, **_kw):
            calls.append((host, port))
            return [
                (2, 1, 6, "", ("1.1.1.1", port)),
                (2, 1, 6, "", ("2.2.2.2", port)),
            ]

        with mock.patch.object(P.socket, "getaddrinfo", side_effect=fake_getaddrinfo):
            r1 = P._dns_resolve("example.test", 443)
            r2 = P._dns_resolve("example.test.", 443)
            self.assertEqual(len(calls), 1)
            self.assertEqual(r1[0][3][0], "1.1.1.1")
            self.assertEqual(r2[0][3][0], "2.2.2.2")
            P._dns_invalidate("example.test", 443)
            P._dns_resolve("example.test", 443)
            self.assertEqual(len(calls), 2)
            # Localhost (including trailing dot) / literal IP / IPv6 zone-id bypass cache
            self.assertIsNone(P._dns_resolve("127.0.0.1", 8080))
            self.assertIsNone(P._dns_resolve("localhost.", 8080))
            self.assertIsNone(P._dns_resolve("fe80::1%eth0", 8080))
            self.assertEqual(len(calls), 2)

        with mock.patch.dict(os.environ, {"WB_DNS_CACHE_TTL": "nan"}):
            self.assertEqual(P._dns_cache_ttl(), 30.0)

        # Invalidate while leader is in-flight must NOT allow stale result write-back
        P._DNS_CACHE.clear()
        entered = threading.Event()
        release = threading.Event()

        def slow_getaddrinfo(host, port, *_args, **_kw):
            entered.set()
            release.wait(timeout=2.0)
            return [(2, 1, 6, "", ("9.9.9.9", port))]

        t = threading.Thread(target=lambda: P._dns_resolve("race.test", 443), daemon=True)
        with mock.patch.object(P.socket, "getaddrinfo", side_effect=slow_getaddrinfo):
            t.start()
            self.assertTrue(entered.wait(timeout=1.0))
            P._dns_invalidate("race.test", 443)
            release.set()
            t.join(timeout=2.0)
        self.assertNotIn(("race.test", 443), P._DNS_CACHE)


if __name__ == "__main__":
    unittest.main(verbosity=2)

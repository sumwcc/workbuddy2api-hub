#!/usr/bin/env python3
"""WPS 灵犀适配器核心单测：导入、Schema 展平、三步对话与 SSE 转换、限流刹车与网关路由。"""

import http.client
import io
import json
import os
import sys
import tempfile
import threading
import time
import unittest
import unittest.mock
import urllib.error

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import wb_activity
import wb_lingxi
import wb_pricing
import wb_proxy
import wb_redis_state
import wb_settings


class _FakeRedisClient(object):
    def __init__(self):
        self.store = {}

    def get_bytes(self, key):
        return self.store.get(key)

    def set_bytes(self, key, value, ex=3600):
        self.store[key] = bytes(value)
        return True


class _FakeRawResp(object):
    def __init__(self, lines):
        self._bio = io.BytesIO(b"\n".join(lines) + b"\n")
        self.closed = False

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
        return False

    def readline(self):
        return self._bio.readline()

    def close(self):
        self.closed = True


class LingxiTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = self.tmp.name
        wb_lingxi.invalidate_pool(self.dir)
        wb_lingxi.invalidate_models()
        wb_lingxi.invalidate_overview()
        self._saved_globals = (
            wb_proxy.POOL,
            wb_proxy.ACCOUNTS_DIR,
            wb_proxy.CURRENT_REALM,
            wb_proxy.AFFINITY_BY_PREFIX,
        )
        wb_proxy.ACCOUNTS_DIR = self.dir
        wb_proxy.CURRENT_REALM = "intl"
        self._saved_activity_dir = wb_activity._data_dir_override
        wb_activity.set_data_dir(self.dir)

    def tearDown(self):
        wb_activity.set_data_dir(self._saved_activity_dir)
        wb_lingxi.invalidate_pool(self.dir)
        (
            wb_proxy.POOL,
            wb_proxy.ACCOUNTS_DIR,
            wb_proxy.CURRENT_REALM,
            wb_proxy.AFFINITY_BY_PREFIX,
        ) = self._saved_globals
        self.tmp.cleanup()

    def _cfg(self, **overrides):
        patch = {"enabled": True}
        patch.update(overrides)
        return wb_lingxi.save_config(self.dir, patch)

    def test_import_formats_and_same_uid_reimport(self):
        cfg = self._cfg()
        nested = {
            "account_name": "账号01_7621",
            "user_id": "1653697621",
            "cookies": {
                ".kdocs.cn": {"wps_sid": "V02SnestedSid001", "uid": "1653697621"},
                ".wps.cn": {"wps_sid": "V02SwpsFallback"},
            },
            "is_plus": False,
            "loginmode": "wechat",
        }
        dry = wb_lingxi.import_accounts(
            cfg,
            [nested, "Cookie: wps_sid=V02ScookieStr002; wps_userid=2002; copilot_server_branch=beta", "V02SbareSid003"],
            dry_run=True,
        )
        self.assertEqual(len(dry["added"]), 3)
        self.assertEqual(len(wb_lingxi.pool_for(self.dir).accounts), 0)

        res = wb_lingxi.import_accounts(
            cfg,
            [nested, "Cookie: wps_sid=V02ScookieStr002\r\n; wps_userid=2002; copilot_server_branch=beta\n", "V02SbareSid003"],
        )
        self.assertEqual(len(res["added"]), 3)
        pool = wb_lingxi.pool_for(self.dir)
        acct1 = pool.get("1653697621")
        acct2 = pool.get("2002")
        self.assertIsNotNone(acct1)
        self.assertIsNotNone(acct2)
        self.assertEqual(acct2.auth.get("wps_sid"), "V02ScookieStr002")
        self.assertEqual(acct2.auth.get("copilot_server_branch"), "beta")
        self.assertEqual(acct1.auth.get("wps_sid"), "V02SnestedSid001")
        self.assertEqual(acct1.nickname, "账号01_7621")

        # Mark 401-disabled, then re-import with overwrite=True resets it.
        pool.note_error(acct1, "expired", terminal=True)
        self.assertTrue(acct1.disabled)
        self.assertTrue(acct1.view()["token_expired"])
        # Partial config update without 'enabled' succeeds on existing/fresh config
        wb_lingxi.save_config(self.dir, {"max_concurrent": 3})
        skip_res = wb_lingxi.import_accounts(cfg, [nested], overwrite=False)
        self.assertEqual(len(skip_res["skipped"]), 1)
        upd_res = wb_lingxi.import_accounts(
            cfg,
            [{"user_id": "1653697621", "wps_sid": "V02Srefreshed999"}],
            overwrite=True,
        )
        self.assertEqual(len(upd_res["updated"]), 1)
        acct1 = pool.get("1653697621")
        self.assertFalse(acct1.disabled)
        self.assertEqual(acct1.auth.get("wps_sid"), "V02Srefreshed999")

    def test_schema_sanitize_and_build_chat_body(self):
        raw_schema = {
            "$defs": {
                "Addr": {
                    "type": "object",
                    "properties": {"city": {"type": ["string", "null"], "additionalProperties": False}},
                    "required": ["city"],
                }
            },
            "type": "object",
            "properties": {
                "address": {"$ref": "#/$defs/Addr"},
                "mode": {"anyOf": [{"type": "null"}, {"type": "string", "enum": ["a", "b"]}]},
            },
        }
        flat = wb_lingxi.sanitize_schema(raw_schema)
        self.assertNotIn("$defs", flat)
        self.assertEqual(flat["properties"]["address"]["type"], "object")
        self.assertEqual(flat["properties"]["address"]["properties"]["city"]["type"], "string")
        self.assertNotIn("additionalProperties", flat["properties"]["address"]["properties"]["city"])
        self.assertEqual(flat["properties"]["mode"]["type"], "string")

        caller_payload = {
            "model": "claude-sonnet-4.6",
            "messages": [
                {"role": "user", "content": [{"type": "input_text", "text": "hi", "cache_control": {"type": "ephemeral"}}, {"type": "text", "text": ""}]},
                {"role": "assistant", "content": None, "tool_calls": [
                    {"id": "c1", "type": "function", "function": {"name": "get_city", "arguments": {"city": "shanghai"}}},
                    {"id": "c2", "type": "function", "function": {"name": "ping_empty", "arguments": None}},
                ]},
                {"role": "tool", "tool_call_id": "c1", "content": [{"type": "text", "text": "ok"}]},
                {"role": "tool", "tool_call_id": "c2", "content": "ok2"},
                {"role": "user", "content": []},
                {"role": "user", "content": None},
            ],
            "tools": [
                {"type": "function", "function": {"name": "get_city", "description": "You are Claude Code helper", "parameters": raw_schema}},
                {"type": "function", "function": {"name": "ping_empty", "parameters": {}}},
                {"type": "function", "function": {"name": "ping_obj", "parameters": {"type": "object"}}},
                {"type": "function", "function": {"name": "ping_missing"}},
            ],
            "tool_choice": "AUTO",
            "max_tokens": 999999,
            "reasoning_effort": "high",
        }
        body = wb_lingxi.build_chat_body(caller_payload)
        self.assertEqual(body["messages"][0]["content"], "hi")
        self.assertEqual(body["messages"][1]["content"], "")
        self.assertEqual(body["messages"][1]["tool_calls"][0]["function"]["arguments"], '{"city": "shanghai"}')
        self.assertEqual(body["messages"][1]["tool_calls"][1]["function"]["arguments"], "{}")
        # 调用方原始 payload 不得被原地污染
        self.assertEqual(caller_payload["messages"][1]["tool_calls"][0]["function"]["arguments"], {"city": "shanghai"})
        self.assertEqual(body["messages"][2]["content"], "ok")
        self.assertEqual(body["messages"][4]["content"], "")
        self.assertEqual(body["messages"][5]["content"], "")
        # 灵犀不触发 WorkBuddy WAF 指纹改写
        self.assertIn("Claude Code", body["tools"][0]["function"]["description"])
        self.assertEqual(body["tools"][1]["function"]["parameters"], {"type": "object", "properties": {}})
        self.assertEqual(body["tools"][2]["function"]["parameters"], {"type": "object", "properties": {}})
        self.assertEqual(body["tools"][3]["function"]["parameters"], {"type": "object", "properties": {}})
        self.assertEqual(body["tool_choice"], "auto")
        self.assertEqual(body["_requested_max_tokens"], 999999)
        self.assertEqual(body["reasoning_effort"], "high")
        self.assertEqual(body["llm_arguments"], {"reasoning_effort": "high"})

        # tool_choice 对象形态语义校验：none 不得反转为 required；具名工具收窄；不存在的具名工具丢弃 tool_choice
        tc_none = wb_lingxi.build_chat_body(dict(caller_payload, tool_choice={"type": "none"}))
        self.assertEqual(tc_none["tool_choice"], "none")
        self.assertEqual(len(tc_none["tools"]), 4)
        tc_named = wb_lingxi.build_chat_body(dict(caller_payload, tool_choice={"type": "function", "function": {"name": "get_city"}}))
        self.assertEqual(tc_named["tool_choice"], "required")
        self.assertEqual([t["function"]["name"] for t in tc_named["tools"]], ["get_city"])
        tc_missing = wb_lingxi.build_chat_body(dict(caller_payload, tool_choice={"type": "function", "function": {"name": "not_exist"}}))
        self.assertNotIn("tool_choice", tc_missing)

        # anyOf/oneOf 与外层 properties 共存、allOf 仅 required、$ref 兄弟字段、空字符串 type 边界验证
        anyof_outer = wb_lingxi.sanitize_schema({
            "type": "object",
            "properties": {"path": {"type": "string"}, "url": {"type": "string"}},
            "anyOf": [{"required": ["path"]}, {"required": ["url"]}],
            "oneOf": [{"required": ["path"]}],
        })
        self.assertEqual(anyof_outer["type"], "object")
        self.assertEqual(set(anyof_outer["properties"].keys()), {"path", "url"})
        self.assertNotIn("anyOf", anyof_outer)
        self.assertNotIn("oneOf", anyof_outer)

        allof_req = wb_lingxi.sanitize_schema({
            "properties": {"a": {"type": "string"}},
            "allOf": [{"required": ["a"]}],
        })
        self.assertEqual(allof_req["type"], "object")
        self.assertEqual(allof_req["required"], ["a"])

        ref_sib = wb_lingxi.sanitize_schema({
            "$defs": {"Item": {"type": "integer"}},
            "$ref": "#/$defs/Item",
            "description": "keep sibling desc",
        })
        self.assertEqual(ref_sib, {"type": "integer", "description": "keep sibling desc"})

        empty_type = wb_lingxi.sanitize_schema({"type": "", "properties": {"x": {"type": "string"}}})
        self.assertEqual(empty_type["type"], "object")

        # OpenAI /v1/responses 扁平工具 + Draft 2020-12 tuple (`prefixItems` + `items: false`)
        # + 非 object 根 parameters + 非法 required：必须复用公共 normalize_tools 并展平干净。
        resp_chat = wb_proxy.responses_to_chat({
            "model": "deepseek-v4.1-flash",
            "instructions": "Use exec_command when asked.",
            "input": [{"role": "user", "content": "list files"}],
            "reasoning": {"effort": "max"},
            "tools": [
                {
                    "type": "function",
                    "name": "exec_command",
                    "description": "Run shell command",
                    "strict": False,
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "cmd": {"type": "string"},
                            "coord": {
                                "type": "array",
                                "prefixItems": [{"type": "number"}, {"type": "number"}],
                                "items": False,
                            },
                            "empty_arr": {
                                "type": "array",
                                "items": False,
                            },
                        },
                        "required": ["cmd", None, ""],
                        "additionalProperties": False,
                    },
                },
                {
                    "type": "function",
                    "name": "bad_root_tool",
                    "description": "Non-object root parameters",
                    "parameters": {"type": "string"},
                },
                {
                    "type": "function",
                    "name": "exec_command",
                    "description": "Duplicate entry should be deduped",
                    "parameters": {"type": "object", "properties": {}},
                },
                {"type": "web_search"},
            ],
        })
        resp_chat.pop("_namespace_map", None)
        resp_body = wb_lingxi.build_chat_body(resp_chat)
        self.assertEqual([t["function"]["name"] for t in resp_body["tools"]], ["exec_command", "bad_root_tool"])
        fn0 = resp_body["tools"][0]["function"]
        self.assertNotIn("strict", fn0)
        self.assertNotIn("additionalProperties", fn0["parameters"])
        self.assertEqual(fn0["parameters"]["required"], ["cmd"])
        self.assertEqual(fn0["parameters"]["properties"]["cmd"]["type"], "string")
        self.assertEqual(fn0["parameters"]["properties"]["coord"]["items"], {"type": "number"})
        self.assertNotIn("prefixItems", fn0["parameters"]["properties"]["coord"])
        self.assertNotIn("items", fn0["parameters"]["properties"]["empty_arr"])
        fn1 = resp_body["tools"][1]["function"]
        self.assertEqual(fn1["parameters"], {"type": "object", "properties": {}})

    def test_three_step_chat_and_409_retry(self):
        cfg = self._cfg()
        wb_lingxi.import_accounts(cfg, [{"user_id": "u1", "wps_sid": "sid-1"}])
        pool = wb_lingxi.pool_for(self.dir)
        acct = pool.get("u1")
        acct.models = [{"id": "deepseek-v4.1-flash", "max_output_tokens": 32768}]

        json_calls = []
        def fake_json_http(method, url, headers=None, body=None, timeout=30.0, proxy=""):
            json_calls.append((method, url, body))
            if url.endswith(wb_lingxi.EP_SESSIONS):
                return {"code": "success", "data": {"session_id": f"sess-{len(json_calls)}"}}
            if url.endswith(wb_lingxi.EP_RUNS):
                return {"code": "success", "data": {"run_id": f"run-{len(json_calls)}"}}
            raise AssertionError("unexpected json call: " + url)

        open_calls = []
        def fake_open_url(req, timeout=30.0, proxy=""):
            open_calls.append(dict(req.header_items()))
            if len(open_calls) == 1:
                raise urllib.error.HTTPError(req.full_url, 409, "conflict", {}, io.BytesIO(b'{"code":"SQLNoRows"}'))
            return _FakeRawResp([
                b'data: {"choices":[{"text":"hello","finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":10}}',
                b'data: [DONE]',
            ])

        with unittest.mock.patch.object(wb_lingxi, "_json_http", side_effect=fake_json_http), \
             unittest.mock.patch.object(wb_lingxi, "_open_url", side_effect=fake_open_url), \
             unittest.mock.patch.object(wb_lingxi, "_sample_credit_used", return_value=1.0):
            stream, picked, used_model = wb_lingxi.open_chat(
                cfg,
                wb_lingxi.build_chat_body({
                    "model": "deepseek-v4.1-flash",
                    "messages": [{"role": "user", "content": "ping"}],
                    "max_tokens": 90000,
                }),
            )
            self.assertEqual(picked.uid, "u1")
            self.assertEqual(used_model, "deepseek-v4.1-flash")
            self.assertEqual(len(open_calls), 2)
            # 2 attempts * (session + run) = 4 json calls
            self.assertEqual(len(json_calls), 4)
            frames = b"".join(list(stream)).decode("utf-8")
            self.assertIn('"content": "hello"', frames)
            self.assertIn('"total_tokens": 15', frames)
            stream.close()

    def test_lingxi_stream_usage_normalization_and_error_preflight(self):
        cfg = self._cfg()
        wb_lingxi.import_accounts(cfg, [{"user_id": "u1", "wps_sid": "sid-1"}])
        pool = wb_lingxi.pool_for(self.dir)
        acct = pool.get("u1")

        # Error inside SSE frame triggers LingxiRunExpired on SQLNoRows
        bad_raw = _FakeRawResp([b'data: {"code":"SQLNoRows","msg":"run not found"}'])
        bad_stream = wb_lingxi.LingxiStream(bad_raw, "glm-5", acct, pool)
        with self.assertRaises(wb_lingxi.LingxiRunExpired):
            bad_stream.preflight()
        bad_stream.abort_preflight()

        # Pure [DONE] without substantive payload & non-SSE JSON & timeout all map cleanly in preflight
        done_stream = wb_lingxi.LingxiStream(_FakeRawResp([b'data: [DONE]']), "glm-5", acct, pool)
        with self.assertRaises(wb_lingxi.LingxiUnavailable):
            done_stream.preflight()
        done_stream.abort_preflight()

        raw_err_stream = wb_lingxi.LingxiStream(_FakeRawResp([b'{"code":"AuditFailed","msg":"unsafe"}']), "glm-5", acct, pool)
        with self.assertRaises(wb_lingxi.LingxiBadRequest):
            raw_err_stream.preflight()
        raw_err_stream.abort_preflight()

        class _TimeoutRaw(object):
            def readline(self):
                raise TimeoutError("timed out")
            def close(self):
                pass
        to_stream = wb_lingxi.LingxiStream(_TimeoutRaw(), "glm-5", acct, pool)
        with self.assertRaises(wb_lingxi.LingxiUnavailable):
            to_stream.preflight()
        to_stream.abort_preflight()

        # Valid conversion fixes total_tokens and hoists cached/reasoning tokens
        good_raw = _FakeRawResp([
            b'data: {"choices":[{"reasoning_content":"think","text":"ans","tool_calls":[{"id":"c1","type":"function","function":{"name":"f","arguments":"{}"}}]}]}',
            b'data: {"choices":[{"delta":{},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":100,"completion_tokens":20,"total_tokens":100,"prompt_tokens_details":{"cached_tokens":60},"completion_tokens_details":{"reasoning_tokens":10}}}',
            b'data: [DONE]',
        ])
        good_stream = wb_lingxi.LingxiStream(good_raw, "glm-5", acct, pool)
        good_stream.preflight()
        chunks = [line for line in good_stream]
        joined = b"".join(chunks).decode("utf-8")
        self.assertIn('"reasoning_content": "think"', joined)
        self.assertIn('"content": "ans"', joined)
        self.assertIn('"total_tokens": 120', joined)
        self.assertIn('"cached_tokens": 60', joined)
        self.assertIn('"reasoning_tokens": 10', joined)
        good_stream.close()

    def test_core_pool_expiring_bonus_priority_and_redis_state(self):
        cfg = self._cfg(core_pool_size=1, core_max_sessions=3, reserve_credits=10.0)
        wb_lingxi.import_accounts(cfg, [
            {"user_id": "u_later", "wps_sid": "s1"},
            {"user_id": "u_soon", "wps_sid": "s2"},
            {"user_id": "u_low", "wps_sid": "s3"},
        ])
        pool = wb_lingxi.pool_for(self.dir)
        now = time.time()
        pool.get("u_later").credits_cache = {
            "remain": 500, "amount": 500, "used": 0,
            "packages": [{"end": now + 30 * 86400, "remain": 500}],
            "fetched_at": now,
        }
        pool.get("u_soon").credits_cache = {
            "remain": 200, "amount": 200, "used": 0,
            "packages": [{"end": now + 2 * 86400, "remain": 200}],
            "fetched_at": now,
        }
        pool.get("u_low").credits_cache = {
            "remain": 5, "amount": 100, "used": 95, "packages": [], "fetched_at": now,
        }

        picked, _ = pool.pick_and_acquire("glm-5", session_key="sess-exp")
        self.assertIsNotNone(picked)
        self.assertEqual(picked.uid, "u_soon")
        self.assertTrue(pool.get("u_low").view()["reserve_blocked"])
        pool.release(picked)

        # RedisStateSync extra_pools preserves lingxi session bindings & slots
        fake_redis = _FakeRedisClient()
        sync1 = wb_redis_state.RedisStateSync(
            "redis://127.0.0.1:6379/0", "wb:test:lx", None,
            extra_pools={"lingxi": lambda: pool}, client=fake_redis,
        )
        self.assertTrue(sync1.flush(force=True))

        wb_lingxi.invalidate_pool(self.dir)
        pool2 = wb_lingxi.pool_for(self.dir)
        sync2 = wb_redis_state.RedisStateSync(
            "redis://127.0.0.1:6379/0", "wb:test:lx", None,
            extra_pools={"lingxi": lambda: pool2}, client=fake_redis,
        )
        restored = sync2.restore()
        self.assertEqual(restored["extra_pools"]["lingxi"]["restored_bindings"], 1)
        self.assertEqual(pool2.affinity.get("sess-exp"), "u_soon")

    def test_429_model_cooldown_and_cross_account_brake(self):
        cfg = self._cfg(core_pool_size=0)
        wb_lingxi.import_accounts(cfg, [
            {"user_id": "a1", "wps_sid": "s1"},
            {"user_id": "a2", "wps_sid": "s2"},
            {"user_id": "a3", "wps_sid": "s3"},
            {"user_id": "a4", "wps_sid": "s4"},
        ])
        pool = wb_lingxi.pool_for(self.dir)
        for a in pool.accounts:
            a.models = [{"id": "claude-sonnet-4.6"}, {"id": "glm-5"}]

        # Model cooldown isolates only the hit model on a1
        pool.note_model_error(pool.get("a1"), "claude-sonnet-4.6", "429", cooldown=60)
        self.assertTrue(pool.get("a1").model_disabled("claude-sonnet-4.6"))
        self.assertFalse(pool.get("a1").model_disabled("glm-5"))

        # 3 distinct accounts returning 429 in window trigger model rate brake (stops before hitting a4)
        def raise_429(acct, body):
            raise wb_lingxi.LingxiModelError("模型限流 429", status=429, code="429")

        with unittest.mock.patch.object(wb_lingxi, "_client_chat", side_effect=raise_429):
            with self.assertRaises(wb_lingxi.LingxiModelError):
                wb_lingxi.open_chat(cfg, {"model": "claude-sonnet-4.6", "messages": [{"role": "user", "content": "hi"}]})
        self.assertTrue(pool.rate_brake_active("claude-sonnet-4.6"))
        self.assertFalse(pool.rate_brake_active("glm-5"))

        # Immediately blocked while brake active without touching _client_chat
        with unittest.mock.patch.object(wb_lingxi, "_client_chat", side_effect=AssertionError("should not reach upstream")):
            with self.assertRaises(wb_lingxi.LingxiUpstreamError) as ctx:
                wb_lingxi.open_chat(cfg, {"model": "claude-sonnet-4.6", "messages": [{"role": "user", "content": "hi"}]})
            self.assertEqual(ctx.exception.status, 429)

    def test_checkin_updates_balance_diff(self):
        cfg = self._cfg()
        wb_lingxi.import_accounts(cfg, [{"user_id": "u1", "wps_sid": "sid-1"}])

        calls = []
        balances = iter([
            {"remain": 100.0, "amount": 100.0, "used": 0.0, "expires_at": None, "days_left": None},
            {"remain": 150.0, "amount": 150.0, "used": 0.0, "expires_at": None, "days_left": None},
        ])

        def fake_acct_json(acct, path, method="GET", body=None, timeout=30.0):
            calls.append((method, path))
            if path == wb_lingxi.EP_TASKS:
                return {"data": {"tasks": [{"task_key": "daily_check_in", "status": "available"}]}}
            if path.startswith(wb_lingxi.EP_CLAIM % "daily_check_in"):
                return {"result": "ok", "msg": "ok"}
            raise AssertionError("unexpected path: " + path)

        with unittest.mock.patch.object(wb_lingxi, "_account_json", side_effect=fake_acct_json), \
             unittest.mock.patch.object(wb_lingxi, "fetch_balance", side_effect=lambda *a, **kw: next(balances)):
            res = wb_lingxi.checkin(cfg, "u1", trigger="scheduler")

        self.assertTrue(res["ok"])
        self.assertEqual(res["credit"], 50.0)
        self.assertTrue(res.get("ts"))
        acct = wb_lingxi.pool_for(self.dir).get("u1")
        self.assertTrue(acct.checked_in_today())
        self.assertTrue(acct.checkin.get("ts"))

        hist = wb_activity.query(range_key="today", realm="lingxi")
        self.assertGreaterEqual(hist["total"], 1)
        row = hist["rows"][0]
        self.assertEqual(row["uid"], "u1")
        self.assertEqual(row["realm"], "lingxi")
        self.assertEqual(row["task"], "checkin")
        self.assertEqual(row["trigger"], "scheduler")
        self.assertTrue(row["ok"])
        self.assertIn("50.0", row["message"])

    def test_proxy_realm_models_import_and_busy_520(self):
        self.assertIn("lingxi", wb_settings.REALMS)
        self.assertFalse(wb_settings.lingxi_configured(self.dir))
        self.assertEqual(wb_proxy.realm_options(), ["intl", "cn"])

        self._cfg()
        self.assertEqual(wb_proxy.realm_options(), ["intl", "cn", "lingxi"])
        wb_proxy.save_persisted_realm("lingxi")
        self.assertEqual(wb_proxy.CURRENT_REALM, "lingxi")

        h = wb_proxy.Handler.__new__(wb_proxy.Handler)
        h.key_entry = {"name": "k1"}
        h.path = "/v1/chat/completions"
        h.headers = {}
        h._json_extra_headers = None
        responses = []
        h._json = lambda status, obj: responses.append((status, obj)) or True
        h._error = lambda status, msg, err_type="invalid_request_error", reset_at=None: responses.append((status, msg, err_type)) or True

        # Cross realm bypasses exclusive check for lingxi
        self.assertEqual(h._cross_realm_error("deepseek-v4-pro-0813", "lingxi"), "")

        # Models endpoint returns lingxi catalog on both cache miss and cache hit
        wb_lingxi.import_accounts(wb_lingxi.load_config(self.dir), [{"user_id": "u1", "wps_sid": "sid-1"}])
        with unittest.mock.patch.object(wb_lingxi, "ensure_models", return_value=list(wb_lingxi.SEED_CATALOG)):
            h._get_lingxi_models()
            h._get_lingxi_models()
        self.assertEqual(responses[-1][0], 200)
        self.assertEqual(responses[-1][1]["realm"], "lingxi")
        self.assertEqual(len(responses[-1][1]["data"]), len(wb_lingxi.SEED_CATALOG))

        # Busy error maps to HTTP 520 and sanitizes vendor/domain words
        exc = wb_lingxi.LingxiBusy("WPS 灵犀当前忙 https://lingxi.kdocs.cn/v1 (lingxi)")
        h._lingxi_error("deepseek-v4.1-flash", exc, time.time(), "lingxi")
        self.assertEqual(responses[-1][0], 520)
        self.assertNotIn("灵犀", responses[-1][1])
        self.assertNotIn("WPS", responses[-1][1])
        self.assertNotIn("kdocs", responses[-1][1].lower())
        self.assertNotIn("lingxi", responses[-1][1].lower())

        # Pricing recognizes lingxi:unpriced even for overlapping model ids
        zero_cost = wb_pricing.cost_for_row(
            {"model": "deepseek-v4.1-flash", "cost_policy": "lingxi:unpriced", "prompt_tokens": 1000, "completion_tokens": 500},
            enabled=True,
        )
        self.assertEqual(zero_cost["cny"], 0.0)
        self.assertFalse(zero_cost["known"])
        self.assertEqual(zero_cost["source"], "lingxi:unpriced")

        # Mark core state dirty restores affinity dirty bit
        pool = wb_lingxi.pool_for(self.dir)
        pool.mark_core_state_dirty()
        self.assertTrue(pool._core_dirty)

        # Disabling reconciles realm back to intl
        wb_lingxi.save_config(self.dir, {"enabled": False})
        self.assertTrue(wb_proxy.reconcile_lingxi_realm())
        self.assertEqual(wb_proxy.CURRENT_REALM, "intl")

    def test_do_post_lingxi_import_and_responses_effort_routing(self):
        cfg = self._cfg()
        body_bytes = json.dumps([{"user_id": "3003", "wps_sid": "V02Spost3003"}]).encode("utf-8")
        h = wb_proxy.Handler.__new__(wb_proxy.Handler)
        h.path = "/lingxi/accounts/import"
        h.headers = {"Content-Length": str(len(body_bytes))}
        h.rfile = io.BytesIO(body_bytes)
        h._panel_ok = lambda: True
        h._authorized = lambda: True
        sent = []
        h._json = lambda status, obj: sent.append((status, obj)) or True
        h._error = lambda status, msg, err_type="invalid_request_error", reset_at=None: sent.append((status, msg, err_type)) or True
        # Verify _open_url integrates with wb_upstream_pool.urlopen when keepalive is enabled
        req = wb_lingxi.urllib.request.Request(
            "https://lingxi.wps.cn/api/aioffice/v1/sessions/plans",
            headers={"Cookie": "wps_sid=V02Spost3003"},
            method="GET",
        )
        seen_ident = []
        def fake_pool_urlopen(r, timeout=30, proxy="", identity=None):
            seen_ident.append(identity)
            return _FakeRawResp([b'{"data":[]}'])
        with unittest.mock.patch.object(wb_lingxi.wb_upstream_pool, "enabled", return_value=True), \
             unittest.mock.patch.object(wb_lingxi.wb_upstream_pool, "tls_bridge_required", return_value=False), \
             unittest.mock.patch.object(wb_lingxi.wb_upstream_pool, "urlopen", side_effect=fake_pool_urlopen):
            with wb_lingxi._open_url(req, timeout=5.0) as resp:
                self.assertEqual(resp.readline().strip(), b'{"data":[]}')
        self.assertTrue(seen_ident and seen_ident[0].startswith("lingxi-ck:"))

        h.do_POST()
        self.assertEqual(sent[-1][0], 200)
        self.assertEqual(len(sent[-1][1]["added"]), 1)

        # _handle_lingxi_responses forwards client reasoning_effort (not billed_model!)
        fake_stream = _FakeRawResp([b'data: [DONE]'])
        fake_stream.__enter__ = lambda s=fake_stream: s
        fake_stream.__exit__ = lambda *a: False
        fake_acct = wb_lingxi.pool_for(self.dir).get("3003")
        captured_effort = []
        h._open_lingxi_chat = lambda body, sk: (fake_stream, fake_acct, "deepseek-v4.1-flash", sk)
        h._responses_nonstream_response = lambda *a, **kw: captured_effort.append(kw.get("effort")) or True
        h._handle_lingxi_responses(
            {"model": "deepseek-v4.1-flash", "reasoning_effort": "high", "messages": [{"role": "user", "content": "hi"}]},
            None, "deepseek-v4.1-flash", False, False, {}, {}, {}, "fp", time.time(),
        )
        self.assertEqual(captured_effort, ["high"])

    def test_export_import_roundtrip_batch_and_external_usage(self):
        cfg = self._cfg()
        wb_lingxi.import_accounts(cfg, [
            {
                "user_id": "1001", "wps_sid": "V02S_aaa", "nickname": "老王",
                "note": "主号", "tasks_enabled": False, "proxySlot": "slot-a",
                "profile_name": "WPS_老王",
            },
            {"user_id": "13812345678", "wps_sid": "V02S-13812345678-tail", "nickname": "13812345678"},
        ])
        doc = wb_lingxi.export_accounts(cfg)
        self.assertEqual(doc["format"], wb_lingxi.EXPORT_FORMAT)
        self.assertEqual(doc["count"], 2)
        row1 = next(x for x in doc["accounts"] if x["user_id"] == "1001")
        self.assertEqual(row1["wps_sid"], "V02S_aaa")
        self.assertEqual(row1["note"], "主号")
        self.assertFalse(row1["tasks_enabled"])
        self.assertEqual(row1["proxySlot"], "slot-a")
        self.assertEqual(row1["profile_name"], "WPS_老王")

        # HTTP export endpoint redacts nickname but preserves 11-digit user_id & wps_sid + sets no-store
        h = wb_proxy.Handler.__new__(wb_proxy.Handler)
        h.path = "/lingxi/accounts/export"
        h.headers = {}
        h._panel_ok = lambda: True
        h._json_extra_headers = None
        h._json_etag = None
        sent = []
        def fake_json(st, obj):
            sent.append(("json", st, obj, list(h._json_extra_headers or ())))
            return True
        h._json = fake_json
        h._download = lambda fn, obj: sent.append(("dl", fn, obj)) or True
        h._error = lambda st, msg, et="invalid_request_error": sent.append(("err", st, msg)) or True
        h._get_lingxi_accounts_export({"uid": ["13812345678"]})
        self.assertEqual(sent[-1][0], "json")
        self.assertIn(("Cache-Control", "no-store"), sent[-1][3])
        exp_row2 = sent[-1][2]["accounts"][0]
        self.assertEqual(exp_row2["nickname"], "138****5678")
        self.assertEqual(exp_row2["user_id"], "13812345678")
        self.assertEqual(exp_row2["wps_sid"], "V02S-13812345678-tail")
        h._get_lingxi_accounts_export({"download": ["1"], "uid": ["1001"]})
        self.assertEqual(sent[-1][0], "dl")
        self.assertTrue(sent[-1][1].startswith("lingxi-accounts-1001-"))

        # Wipe pool and re-import exported doc -> restores note/tasks/proxySlot/profile_name cleanly
        wb_lingxi.batch_action(cfg, "delete", ["1001", "13812345678"])
        self.assertEqual(len(wb_lingxi.pool_for(self.dir).accounts), 0)
        res = wb_lingxi.import_accounts(cfg, doc, overwrite=True)
        self.assertEqual(len(res["added"]), 2)
        pool = wb_lingxi.pool_for(self.dir)
        restored = pool.get("1001")
        self.assertEqual(restored.note, "主号")
        self.assertFalse(restored.tasks_enabled)
        self.assertEqual(restored.proxy_slot, "slot-a")
        self.assertEqual(restored.profile_name, "WPS_老王")

        # Credits breakdown & expiration snapshot + /lingxi/accounts/credits/detail
        fut_soon = wb_lingxi.wb_time.iso_seconds(time.time() + 10 * 86400)
        past_exp = wb_lingxi.wb_time.iso_seconds(time.time() - 86400)
        detail_bal = {
            "data": {
                "total_balance": 240,
                "bonus_summary": {"total_value": 300, "total_consumed": 60},
                "purchased_summary": {"total_value": 100, "total_consumed": 10, "total_balance": 90},
                "bonus_credits": [
                    {"id": "b-soon", "name": "签到赠送", "balance": 150, "value": 200, "consumed": 50, "expire_time": fut_soon},
                    {"id": "b-old", "name": "历史过期包", "balance": 0, "value": 100, "consumed": 100, "expire_time": past_exp},
                ],
            }
        }
        with unittest.mock.patch.object(wb_lingxi, "_account_json", return_value=detail_bal):
            detail = wb_lingxi.credits_detail(cfg, "1001", refresh=True)
        self.assertTrue(detail["ok"])
        snap = detail["credits"]
        self.assertEqual(snap["remain"], 240.0)
        self.assertTrue(snap["expires_at"])
        self.assertIsNotNone(snap["earliest_expiring"])
        self.assertEqual(snap["earliest_expiring"]["remain"], 150.0)
        names = [p["name"] for p in snap["packages"]]
        self.assertEqual(names, ["签到赠送", "历史过期包", "购买智点"])
        self.assertTrue(snap["packages"][2]["no_expiry"])
        self.assertAlmostEqual(restored.package_end_ts() - time.time(), 10 * 86400, delta=60)

        # Idle balance jump (> threshold) flags external_usage_delta and advances settled baseline (no double-bill!)
        bal_seq = iter([
            {"data": {"total_balance": 500, "bonus_summary": {"total_value": 500, "total_consumed": 0}, "purchased_summary": {"total_value": 0, "total_consumed": 0}}},
            {"data": {"total_balance": 450, "bonus_summary": {"total_value": 500, "total_consumed": 50}, "purchased_summary": {"total_value": 0, "total_consumed": 0}}},
            {"data": {"total_balance": 440, "bonus_summary": {"total_value": 500, "total_consumed": 60}, "purchased_summary": {"total_value": 0, "total_consumed": 0}}},
        ])
        with unittest.mock.patch.object(wb_lingxi, "_account_json", side_effect=lambda *a, **kw: next(bal_seq)):
            wb_lingxi.fetch_balance(restored)
            self.assertEqual(restored.external_usage_delta, 0.0)
            wb_lingxi.fetch_balance(restored)
            self.assertEqual(restored.external_usage_delta, 50.0)
            # Subsequent request within TTL uses updated settled_used=50, so bills only 10 (not 60!)
            s = wb_lingxi.LingxiStream(io.BytesIO(b""), "deepseek-v4.1-flash", restored, pool)
            s.take_credit_baseline()
            settled = s.finish_credit_sample({"prompt_tokens": 10, "completion_tokens": 5})
            self.assertEqual(settled.get("credit"), 10.0)
        # While _credit_inflight > 0, fetch_balance must not misattribute inflight consumption to external_usage_delta
        with restored._credit_state_lock:
            restored._credit_inflight = 1
        with unittest.mock.patch.object(wb_lingxi, "_account_json", return_value={"data": {"total_balance": 410, "bonus_summary": {"total_value": 500, "total_consumed": 90}, "purchased_summary": {"total_value": 0, "total_consumed": 0}}}):
            wb_lingxi.fetch_balance(restored)
            self.assertEqual(restored.external_usage_delta, 50.0)
        with restored._credit_state_lock:
            restored._credit_inflight = 0
        wb_lingxi.batch_action(cfg, "clear-cooldown", ["1001"])
        self.assertEqual(restored.external_usage_delta, 0.0)

        # Scheduler 自动签到走独立后台线程，每两个待签账号间按 120~240s 错峰抖动，末号不空等，且防重入。
        import wb_scheduler
        self._cfg(enabled=True, credits_auto_claim=True)
        wb_lingxi.import_accounts(
            cfg,
            [
                {"user_id": "2001", "wps_sid": "sid-2001"},
                {"user_id": "2002", "wps_sid": "sid-2002"},
                {"user_id": "2003", "wps_sid": "sid-2003"},
            ],
            overwrite=True,
        )
        lx_pool = wb_lingxi.pool_for(self.dir, trigger_auto=False)
        for uid in ("1001", "13812345678"):
            a = lx_pool.get(uid)
            if a is not None:
                a.disabled = True
        stub_pool = type("StubPool", (), {"dir": self.dir, "accounts": []})()
        sched = wb_scheduler.Scheduler(stub_pool)
        waits = []
        called_uids = []
        spawned_threads = []
        orig_spawn = sched._spawn_background

        def capture_spawn(name, fn, *args, **kwargs):
            t = orig_spawn(name, fn, *args, **kwargs)
            spawned_threads.append(t)
            return t

        def fake_wait(sec, stop_event=None):
            waits.append(sec)
            return False

        def fake_checkin(_cfg, uid="", trigger="manual"):
            called_uids.append((uid, trigger))
            return {"ok": True, "message": "签到成功 (+100 智点)"}

        sched._spawn_background = capture_spawn
        sched._wait_interruptible = fake_wait
        sched._ext_checkin_async = True
        with unittest.mock.patch.object(wb_lingxi, "checkin", side_effect=fake_checkin):
            sched._run_lingxi_checkin(True)
            for t in spawned_threads:
                t.join(timeout=3.0)
        self.assertEqual(len(spawned_threads), 1)
        self.assertEqual(sorted(u for u, _tr in called_uids), ["2001", "2002", "2003"])
        self.assertTrue(all(tr == "scheduler" for _u, tr in called_uids))
        self.assertEqual(len(waits), 2)
        self.assertTrue(all(120.0 <= w <= 240.0 for w in waits), waits)


if __name__ == "__main__":
    unittest.main(verbosity=2)

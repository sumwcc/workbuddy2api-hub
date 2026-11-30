"""Loomy (讯飞) 原生出口核心主流程单测。"""

import io
import json
import os
import sys
import tempfile
import time
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import wb_loomy
import wb_settings


class _FakeResponse:
    def __init__(self, body_bytes, status=200):
        self._buf = io.BytesIO(body_bytes)
        self.status = status
        self.closed = False

    def readline(self, *args):
        return self._buf.readline(*args)

    def read(self, *args):
        return self._buf.read(*args)

    def close(self):
        self.closed = True

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
        return False


class TestLoomyIntegration(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        wb_loomy.reset_pools()
        wb_loomy.invalidate_models()
        wb_loomy.invalidate_overview()
        self.cfg = wb_loomy.save_config(self.tmp.name, {"enabled": True, "max_concurrent": 2})

    def tearDown(self):
        wb_loomy.reset_pools()
        self.tmp.cleanup()

    def test_import_loomy_v1_json_and_text_lines(self):
        sample_v1 = {
            "format": "loomy/v1",
            "product": "loomy",
            "phone": "17067638596",
            "userid": "261129001107799271",
            "session": "9276272df842490e92b12aed30d94f73",
            "expire_at": "2026-12-12T16:11:28+00:00",
            "balance": 26000,
            "daily_balance": 4999,
            "note": "账号01_261129001107",
        }
        res = wb_loomy.import_accounts(self.cfg, [sample_v1], dry_run=False, overwrite=False, refresh=False)
        self.assertEqual(len(res["added"]), 1)
        self.assertEqual(len(res["invalid"]), 0)

        pool = wb_loomy.pool_for(self.tmp.name)
        acct = pool.get("261129001107799271")
        self.assertIsNotNone(acct)
        self.assertEqual(acct.phone, "17067638596")
        self.assertEqual(acct.note, "账号01_261129001107")
        self.assertGreater(acct.expire_at, 1790000000)
        self.assertEqual(acct.available_points(), 30999.0)

        # 纯文本行支持跳过注释、支持 uid:session，拒收无效短行
        text_res = wb_loomy.import_accounts(
            self.cfg,
            "# 注释行应忽略\n10002:abcdef0123456789abcdef0123456789\nbadline\n",
            dry_run=False,
            overwrite=False,
            refresh=False,
        )
        self.assertEqual(len(text_res["added"]), 1)
        self.assertEqual(len(text_res["invalid"]), 1)
        self.assertIsNotNone(pool.get("10002"))

    def test_build_chat_body_sanitizes_empty_and_image_only_messages(self):
        payload = {
            "model": "DeepSeek-V4.1-Flash",
            "stream": False,
            "messages": [
                {"role": "system", "content": ""},
                {"role": "user", "content": [{"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA"}}]},
                {"role": "assistant", "content": None},
            ],
        }
        body = wb_loomy.build_chat_body(payload)
        self.assertTrue(body["stream"])
        self.assertEqual(body["messages"][0]["content"], " ")
        self.assertIsInstance(body["messages"][1]["content"], list)
        self.assertEqual(body["messages"][1]["content"][0], {"type": "text", "text": "[image]"})
        self.assertEqual(body["messages"][2]["content"], " ")

    def test_chat_headers_switch_purpose_for_vision_and_include_required_headers(self):
        text_body = {"model": "DeepSeek-V4.1-Flash", "messages": [{"role": "user", "content": "hi"}]}
        h_text = wb_loomy._chat_headers("sess1234567890abcdef1234567890ab", self.cfg, text_body, session_key="sk1")
        self.assertEqual(h_text["Authorization"], "Bearer sess1234567890abcdef1234567890ab")
        self.assertEqual(h_text["token"], "sess1234567890abcdef1234567890ab")
        self.assertTrue(h_text["traceparent"].startswith("00-"))
        self.assertEqual(h_text["loomy-version"], "0.9.39")
        self.assertEqual(h_text["X-Loomy-Request-Purpose"], "chat.message")
        self.assertTrue(h_text["x-session-affinity"].startswith("ses_"))

        img_body = {
            "model": "DeepSeek-V4.1-Flash",
            "messages": [{"role": "user", "content": [
                {"type": "text", "text": "describe"},
                {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA"}},
            ]}],
        }
        h_img = wb_loomy._chat_headers("sess1234567890abcdef1234567890ab", self.cfg, img_body, session_key="sk1")
        self.assertEqual(h_img["X-Loomy-Request-Purpose"], "kb.vision")

    def test_error_classification_distinguishes_100002_banned_and_content_filter(self):
        e_exp = wb_loomy._classify_error("100002", "登录已失效，请重新登录", status=200)
        self.assertIsInstance(e_exp, wb_loomy.LoomyAuthError)
        self.assertTrue(e_exp.permanent)

        e_hdr = wb_loomy._classify_error("100002", "缺少 token", status=200)
        self.assertIsInstance(e_hdr, wb_loomy.LoomyUpstreamError)
        self.assertNotIsInstance(e_hdr, wb_loomy.LoomyAuthError)

        e_ban = wb_loomy._classify_error("100100", "账号已被停用", status=200)
        self.assertIsInstance(e_ban, wb_loomy.LoomyAuthError)
        self.assertTrue(e_ban.banned)

        e_mod = wb_loomy._classify_error("403", "内容可能包含敏感信息，无法处理", status=403, err_type="data_inspection_failed")
        self.assertIsInstance(e_mod, wb_loomy.LoomyBadRequest)

        e_quota = wb_loomy._classify_error("402", "insufficient_quota", status=402)
        self.assertEqual(e_quota.code, "CREDIT_EXHAUSTED")

    def test_open_chat_preflight_failover_on_http200_expired_and_no_cool_on_moderation(self):
        future = time.time() + 86400 * 10
        wb_loomy.import_accounts(self.cfg, [
            {"userid": "u1", "session": "a" * 32, "expire_at": future, "balance": 1000, "daily_balance": 500},
            {"userid": "u2", "session": "b" * 32, "expire_at": future, "balance": 1000, "daily_balance": 500},
        ], refresh=False)

        expired_200 = _FakeResponse(json.dumps({"code": "100002", "desc": "登录已失效，请重新登录", "data": {}}).encode("utf-8"))
        ok_sse = _FakeResponse(
            b'data: {"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","content":"ok"},"finish_reason":null}]}\n\n'
            b'data: {"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":2,"total_tokens":7,"points_consumed":2}}\n\n'
            b'data: [DONE]\n\n'
        )
        with mock.patch.object(wb_loomy, "fetch_models", return_value=wb_loomy._fallback_model_entries()), \
                mock.patch.object(wb_loomy, "_client_chat", side_effect=[expired_200, ok_sse]):
            body = wb_loomy.build_chat_body({"model": "DeepSeek-V4.1-Flash", "messages": [{"role": "user", "content": "hi"}]})
            stream, acct, _m = wb_loomy.open_chat(self.cfg, body, session_key="s1")
            with stream:
                chunks = list(stream)
            usage = stream.finish_credit_sample()

        pool = wb_loomy.pool_for(self.tmp.name)
        self.assertTrue(pool.get("u1").disabled)
        self.assertEqual(acct.uid, "u2")
        self.assertEqual(usage.get("credit"), 2.0)
        # 日赠额优先扣 2 分：500 -> 498，永久余额 1000 不变
        self.assertEqual(acct.credits_cache["daily_balance"], 498.0)
        self.assertEqual(acct.credits_cache["balance"], 1000.0)
        self.assertTrue(any(b'"content": "ok"' in c for c in chunks))

        # 内容审核 403 不应冷却或停用 u2
        mod_exc = wb_loomy.LoomyBadRequest("内容可能包含敏感信息", status=400, code="data_inspection_failed")
        with mock.patch.object(wb_loomy, "_client_chat", side_effect=mod_exc):
            with self.assertRaises(wb_loomy.LoomyBadRequest):
                wb_loomy.open_chat(self.cfg, body, session_key="s2")
        self.assertFalse(acct.disabled)
        self.assertEqual(acct.cool_until, 0.0)

    def test_pool_priority_prefers_daily_and_soonest_expiry_and_disables_expired(self):
        now = time.time()
        wb_loomy.import_accounts(self.cfg, [
            {"userid": "expired_u", "session": "1" * 32, "expire_at": now - 60, "balance": 99999, "daily_balance": 4999},
            {"userid": "later_u", "session": "2" * 32, "expire_at": now + 86400 * 12, "balance": 26000, "daily_balance": 4999},
            {"userid": "sooner_u", "session": "3" * 32, "expire_at": now + 86400 * 3, "balance": 26000, "daily_balance": 4999},
            {"userid": "nodaily_u", "session": "4" * 32, "expire_at": now + 86400 * 2, "balance": 26000, "daily_balance": 0},
        ], refresh=False)

        pool = wb_loomy.pool_for(self.tmp.name)
        chosen = pool.acquire(self.cfg, model="DeepSeek-V4.1-Flash")
        try:
            self.assertEqual(chosen.uid, "sooner_u")
        finally:
            pool.release(chosen)

    def test_redis_core_state_roundtrip_and_settings_realm(self):
        self.assertIn("loomy", wb_settings.REALMS)
        self.assertTrue(wb_settings.loomy_configured(self.tmp.name))

        future = time.time() + 86400 * 10
        wb_loomy.import_accounts(self.cfg, [
            {"userid": "u9", "session": "9" * 32, "expire_at": future, "balance": 1000, "daily_balance": 100},
        ], refresh=False)
        pool = wb_loomy.pool_for(self.tmp.name)
        pool.bind_session("sess-key-1", "u9")
        exported = pool.export_core_state(force=True)
        self.assertIsNotNone(exported)
        self.assertIn("sess-key-1", exported["bindings"])

        pool._sessions.clear()
        restored = pool.restore_core_state(exported)
        self.assertEqual(restored["restored_bindings"], 1)
        self.assertEqual(pool._sessions["sess-key-1"][0], "u9")

    def test_model_alias_and_beijing_midnight_cooldown(self):
        with mock.patch.object(wb_loomy, "fetch_models", return_value=wb_loomy._fallback_model_entries()):
            self.assertEqual(
                wb_loomy.resolve_upstream_model("deepseek-v4.1-flash-1017", self.cfg),
                "deepseek-v4-flash-1017",
            )
            self.assertEqual(
                wb_loomy.resolve_upstream_model("deepseek-v4.1-flash", self.cfg),
                "DeepSeek-V4.1-Flash",
            )
        # 北京时间 2026-11-29 23:00:00 -> 距次日 00:01 应为 3660s
        ts_23 = 1795964400.0
        sec = wb_loomy._seconds_until_beijing_midnight(ts_23)
        self.assertAlmostEqual(sec, 3660.0, delta=2.0)

    def test_server_overload_uses_model_cooldown_and_isolated_realm_slots(self):
        import wb_proxy
        self.assertIsNot(wb_proxy._chat_slots_for_realm("loomy"), wb_proxy._chat_slots_for_realm("cn"))
        self.assertIsNot(wb_proxy._chat_slots_for_realm("loomy"), wb_proxy._chat_slots_for_realm("codearts"))
        self.assertIs(wb_proxy._chat_slots_for_realm("intl"), wb_proxy._chat_slots_for_realm("cn"))

        future = time.time() + 86400 * 10
        wb_loomy.import_accounts(self.cfg, [
            {"userid": "u1", "session": "a" * 32, "expire_at": future, "balance": 1000, "daily_balance": 500},
            {"userid": "u2", "session": "b" * 32, "expire_at": future, "balance": 1000, "daily_balance": 500},
            {"userid": "u3", "session": "c" * 32, "expire_at": future, "balance": 1000, "daily_balance": 500},
        ], refresh=False)

        seen_timeouts = []
        def fake_chat(acct, cfg, body, session_key=None, timeout=None):
            seen_timeouts.append(timeout)
            raise wb_loomy.LoomyUnavailable("Loomy 上游返回 HTTP 503：该模型服务暂时不可用", status=503)

        with mock.patch.object(wb_loomy, "fetch_models", return_value=wb_loomy._fallback_model_entries()), \
                mock.patch.object(wb_loomy, "_client_chat", side_effect=fake_chat):
            body = wb_loomy.build_chat_body({"model": "deepseek-v4-flash-1017", "messages": [{"role": "user", "content": "hi"}]})
            with self.assertRaises(wb_loomy.LoomyUnavailable):
                wb_loomy.open_chat(self.cfg, body, session_key="s_ov")

        # 最多尝试 MAX_OPEN_ATTEMPTS=2 次，且单次首包超时 <= 25s
        self.assertEqual(len(seen_timeouts), 2)
        self.assertTrue(all(t is not None and t <= wb_loomy.FIRST_BYTE_TIMEOUT for t in seen_timeouts))

        pool = wb_loomy.pool_for(self.tmp.name)
        u1 = pool.get("u1")
        # 绝不触发全账号冷却：u1 的 cool_until 仍为 0，只有 deepseek-v4-flash-1017 在 15s 短退避，GLM-5.3-Flash 立即可用
        self.assertEqual(u1.cool_until, 0.0)
        self.assertTrue(u1.is_model_cooling("deepseek-v4-flash-1017"))
        self.assertFalse(u1.is_model_cooling("GLM-5.3-Flash"))


if __name__ == "__main__":
    unittest.main()

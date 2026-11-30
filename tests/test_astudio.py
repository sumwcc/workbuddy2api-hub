"""AStudio 原生出口薄层主流程单测（≤10 个测试方法）。"""

import io
import json
import os
import sys
import tempfile
import time
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import wb_astudio
import wb_proxy


class _FakeRawResp:
    def __init__(self, lines):
        self._buf = io.BytesIO(b"".join(
            (ln if isinstance(ln, bytes) else ln.encode("utf-8")) for ln in lines
        ))
        self.closed = False

    def readline(self):
        return self._buf.readline()

    def read(self, n=-1):
        return self._buf.read(n)

    def close(self):
        self.closed = True


class TestAStudio(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.accounts_dir = self._tmp.name
        wb_astudio._POOLS.clear()
        self.cfg = wb_astudio.save_config(self.accounts_dir, {"enabled": True, "max_concurrent": 5})

    def tearDown(self):
        wb_astudio._POOLS.clear()
        self._tmp.cleanup()

    def test_import_seller_json_and_dedupe(self):
        seller_doc = {
            "phone": "13316396049",
            "token": "5b2b92f0-29f…",
            "points": 1300,
            "session": {
                "accountId": "22123509072",
                "uid": "22123509072",
                "token": "5b2b92f0-29fc-4e96-b24d-f5e49a988352",
                "ssoSessionId": "5b2b92f0-29fc-4e96-b24d-f5e49a988352",
                "modelBearerToken": "eyJ0eXAiOiJKV1QiLCJhbGciOiJIUzI1NiJ9.eyJ1aWQiOiIyMjEyMzUwOTA3MiIsImV4cCI6MTg5MDMwMTMyNX0.sig",
            },
        }
        res = wb_astudio.import_accounts(self.cfg, [seller_doc, seller_doc], dry_run=False, overwrite=False, refresh=False)
        self.assertEqual(len(res["added"]), 1)
        self.assertEqual(len(res["skipped"]), 1)
        pool = wb_astudio.pool_for(self.accounts_dir)
        acct = pool.get("22123509072")
        self.assertIsNotNone(acct)
        # 必须优先取 session 内完整 token，而不是顶层截断的 "5b2b92f0-29f…"
        self.assertEqual(acct.token, "5b2b92f0-29fc-4e96-b24d-f5e49a988352")
        self.assertEqual(acct.available_points(spark=False), 1300.0)
        exp = wb_astudio.export_accounts(self.cfg, include_secrets=False)
        self.assertEqual(exp["count"], 1)
        self.assertNotIn("modelBearerToken", exp["accounts"][0])

    def test_chat_to_responses_folds_over_9_tools_and_interleaves(self):
        msgs = [{"role": "system", "content": "You are helpful."}]
        # 构造 11 轮工具调用，验证超过 9 个时最旧 2 个被折叠、最近 9 个交错配对
        tool_calls = []
        for i in range(11):
            tool_calls.append({
                "id": f"call_ext_{i}",
                "type": "function",
                "function": {"name": "read_file", "arguments": json.dumps({"idx": i})},
            })
        msgs.append({"role": "assistant", "content": "", "tool_calls": tool_calls})
        for i in range(11):
            content = [{"type": "text", "text": f"out_{i}"}]
            if i == 10:
                content.append({"type": "image_url", "image_url": {"url": "https://img.test/a.png"}})
            msgs.append({"role": "tool", "tool_call_id": f"call_ext_{i}", "content": content})
        msgs.append({"role": "user", "content": "continue"})

        req = wb_astudio.chat_to_responses_body(
            {
                "model": "deepseek-v4.1-flash",
                "messages": msgs,
                "tools": [{"type": "function", "function": {"name": "read_file", "parameters": {"type": "object"}}}],
                "tool_choice": "required",
                "reasoning_effort": "high",
            },
            "xdeepseek-flash-in",
            rewrite_call_id=lambda cid: "real_" + cid,
        )
        self.assertEqual(req["instructions"], "You are helpful.")
        self.assertEqual(req["reasoning"], {"effort": "high"})
        # tool_choice="required" 不在白名单内，不应透传
        self.assertNotIn("tool_choice", req)
        items = req["input"]
        fn_calls = [x for x in items if x.get("type") == "function_call"]
        self.assertEqual(len(fn_calls), 9)
        self.assertEqual(fn_calls[0]["call_id"], "real_call_ext_2")
        # 每个 function_call 紧跟同 call_id 的 function_call_output
        for idx, it in enumerate(items):
            if it.get("type") == "function_call":
                nxt = items[idx + 1]
                self.assertEqual(nxt.get("type"), "function_call_output")
                self.assertEqual(nxt.get("call_id"), it["call_id"])
        # 工具结果中的图片被提取为独立 user 多模态消息
        img_msgs = [x for x in items if x.get("role") == "user" and isinstance(x.get("content"), list)]
        self.assertEqual(len(img_msgs), 1)
        self.assertTrue(any(p.get("type") == "input_image" for p in img_msgs[0]["content"]))

    def test_idvault_sticky_assign_invalidate_and_rebind(self):
        vault = wb_astudio.AStudioIDVault(os.path.join(self.accounts_dir, "astudio", "idvault.json"))
        scope = wb_astudio.AStudioIDVault.scope("u1", "xdeepseek-flash-in")
        vault.harvest(scope, "call_real_A")
        vault.harvest(scope, "call_real_B")
        m1 = vault.assign(scope, "client_1")
        m2 = vault.assign(scope, "client_2")
        self.assertNotEqual(m1, m2)
        self.assertEqual(vault.assign(scope, "client_1"), m1)
        # 剔除失效真 id 后池与绑定同步清空
        vault.invalidate(scope, [m1])
        self.assertEqual(vault.pool_size(scope), 1)
        self.assertEqual(vault.assign(scope, "client_1"), m2)
        # 重绑
        vault.harvest(scope, "call_real_C")
        vault.rebind(scope, ["client_1"], "call_real_C")
        self.assertEqual(vault.assign(scope, "client_1"), "call_real_C")

    def test_stream_translates_reasoning_text_tools_and_usage(self):
        pool = wb_astudio.pool_for(self.accounts_dir)
        auth = wb_astudio.save_auth(self.accounts_dir, {
            "uid": "u1", "accountId": "u1",
            "modelBearerToken": "eyJ0eXAiOiJKV1QiLCJhbGciOiJIUzI1NiJ9.eyJleHAiOjE4OTAzMDEzMjV9.x",
        })
        acct = pool.add(auth)
        sse_lines = [
            "event: response.created\n",
            'data: {"type":"response.created","response":{"id":"resp_1"}}\n\n',
            "event: response.reasoning_text.delta\n",
            'data: {"type":"response.reasoning_text.delta","delta":"think "}\n\n',
            "event: response.output_text.delta\n",
            'data: {"type":"response.output_text.delta","delta":"hello"}\n\n',
            "event: response.output_item.added\n",
            'data: {"type":"response.output_item.added","output_index":1,"item":{"id":"fc_1","type":"function_call","call_id":"call_upstream_99","name":"ping","arguments":""}}\n\n',
            "event: response.function_call_arguments.delta\n",
            'data: {"type":"response.function_call_arguments.delta","item_id":"fc_1","delta":"{}"}\n\n',
            "event: response.completed\n",
            'data: {"type":"response.completed","response":{"status":"completed","usage":{"input_tokens":100,"input_tokens_details":{"cached_tokens":64},"output_tokens":20,"output_tokens_details":{"reasoning_tokens":8},"total_tokens":120}}}\n\n',
        ]
        stream = wb_astudio.AStudioStream(_FakeRawResp(sse_lines), "xdeepseek-flash-in", acct, pool, requested_model="deepseek-v4.1-flash")
        stream.preflight()
        chunks = [c.decode("utf-8") for c in stream]
        joined = "".join(chunks)
        self.assertIn('"reasoning_content": "think "', joined)
        self.assertIn('"content": "hello"', joined)
        self.assertIn('"call_upstream_99"', joined)
        self.assertIn('"cached_tokens": 64', joined)
        self.assertIn('"reasoning_tokens": 8', joined)
        self.assertIn('"finish_reason": "tool_calls"', joined)
        self.assertTrue(joined.endswith("data: [DONE]\n\n"))
        # 验证收割进 IDVault
        scope = wb_astudio.AStudioIDVault.scope("u1", "xdeepseek-flash-in")
        self.assertEqual(pool.vault.pool_size(scope), 1)

    def test_stream_preflight_intercepts_response_failed(self):
        pool = wb_astudio.pool_for(self.accounts_dir)
        auth = wb_astudio.save_auth(self.accounts_dir, {"uid": "u1", "accountId": "u1", "modelBearerToken": "tok"})
        acct = pool.add(auth)
        sse_lines = [
            "event: response.failed\n",
            'data: {"type":"response.failed","response":{"error":{"code":"no_valid_authorization","message":"lacks an active order"}}}\n\n',
        ]
        stream = wb_astudio.AStudioStream(_FakeRawResp(sse_lines), "spark-x2.5", acct, pool)
        with self.assertRaises(wb_astudio.AStudioError) as ctx:
            stream.preflight()
        self.assertEqual(ctx.exception.status, 403)

    def test_open_chat_403_model_cooldown_and_401_jwt_refresh(self):
        pool = wb_astudio.pool_for(self.accounts_dir)
        auth = wb_astudio.save_auth(self.accounts_dir, {
            "uid": "u1", "accountId": "u1",
            "ssoSessionId": "sid-1", "token": "sid-1",
            "modelBearerToken": "eyJ0eXAiOiJKV1QiLCJhbGciOiJIUzI1NiJ9.eyJleHAiOjE4OTAzMDEzMjV9.old",
        })
        acct = pool.add(auth)
        # 1) 403 仅冷却单个模型，不冷却整个账号
        with mock.patch.object(
            wb_astudio, "_open_responses_http",
            side_effect=wb_astudio.AStudioError("no valid authorization", status=403, code="11200"),
        ):
            with self.assertRaises(wb_astudio.AStudioError):
                wb_astudio.open_chat(self.cfg, {"model": "xopglm51", "messages": [{"role": "user", "content": "hi"}]})
        self.assertEqual(acct.cool_until, 0.0)
        self.assertTrue(acct.is_model_cooling("xopglm51"))
        self.assertFalse(acct.is_model_cooling("xdeepseek-flash-in"))

        # 2) 401 时自动强刷 JWT 后重放成功
        ok_sse = [
            "event: response.output_text.delta\n",
            'data: {"type":"response.output_text.delta","delta":"OK"}\n\n',
            "event: response.completed\n",
            'data: {"type":"response.completed","response":{"status":"completed","usage":{"input_tokens":5,"output_tokens":1,"total_tokens":6}}}\n\n',
        ]
        calls = {"n": 0}
        def _fake_open(a, cfg, body, timeout=25.0):
            calls["n"] += 1
            if calls["n"] == 1:
                raise wb_astudio.AStudioAuthError("expired jwt", status=401)
            return _FakeRawResp(ok_sse)

        with mock.patch.object(wb_astudio, "_open_responses_http", side_effect=_fake_open), \
             mock.patch.object(wb_astudio, "ensure_fresh_jwt", return_value="new-jwt") as m_ref:
            stream, used_acct, up_model = wb_astudio.open_chat(
                self.cfg, {"model": "deepseek-v4.1-flash", "messages": [{"role": "user", "content": "hi"}]}
            )
            self.assertEqual(used_acct.uid, "u1")
            self.assertEqual(up_model, "xdeepseek-flash-in")
            self.assertTrue(any(c.kwargs.get("force") is True for c in m_ref.call_args_list))
            stream.close()

    def test_isolated_astudio_realm_chat_slots(self):
        as_sem = wb_proxy._chat_slots_for_realm("astudio")
        lm_sem = wb_proxy._chat_slots_for_realm("loomy")
        wb_sem = wb_proxy._chat_slots_for_realm("cn")
        self.assertIsNot(as_sem, lm_sem)
        self.assertIsNot(as_sem, wb_sem)
        self.assertIn("astudio", wb_proxy._REALM_CHAT_SLOTS)


if __name__ == "__main__":
    unittest.main()

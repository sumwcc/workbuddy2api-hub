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

    def test_chat_to_responses_preserves_prefix_and_supports_epoch_fallback(self):
        def _build_msgs(n_calls):
            msgs = [{"role": "system", "content": "You are helpful."}]
            for i in range(n_calls):
                msgs.append({
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [{
                        "id": f"call_ext_{i}",
                        "type": "function",
                        "function": {"name": "read_file", "arguments": json.dumps({"idx": i})},
                    }],
                })
                content = [{"type": "text", "text": f"out_{i}"}]
                if i == n_calls - 1:
                    content.append({"type": "image_url", "image_url": {"url": "https://img.test/a.png"}})
                msgs.append({"role": "tool", "tool_call_id": f"call_ext_{i}", "content": content})
            msgs.append({"role": "user", "content": "continue"})
            return msgs

        rw = lambda cid: "real_" + cid
        # 1) 默认模式：12 轮与 13 轮都不主动折叠，前 12 轮的 input 前缀字节级 100% 一致（不破坏 KV-Cache）
        req12 = wb_astudio.chat_to_responses_body(
            {
                "model": "deepseek-v4.1-flash",
                "messages": _build_msgs(12),
                "tools": [{"type": "function", "function": {"name": "read_file", "parameters": {"type": "object"}}}],
                "tool_choice": "required",
                "reasoning_effort": "high",
            },
            "xdeepseek-flash-in",
            rewrite_call_id=rw,
        )
        req13 = wb_astudio.chat_to_responses_body(
            {"model": "deepseek-v4.1-flash", "messages": _build_msgs(13)},
            "xdeepseek-flash-in",
            rewrite_call_id=rw,
        )
        self.assertEqual(req12["instructions"], "You are helpful.")
        self.assertEqual(req12["reasoning"], {"effort": "high"})
        self.assertNotIn("tool_choice", req12)
        fn12 = [x for x in req12["input"] if x.get("type") == "function_call"]
        self.assertEqual(len(fn12), 12)
        # 前 11 轮的 22 个交错项（function_call + function_call_output）前缀字节完全一致
        self.assertEqual(req12["input"][:22], req13["input"][:22])
        # 工具结果中的图片被提取为独立 user 多模态消息
        img_msgs = [x for x in req12["input"] if x.get("role") == "user" and isinstance(x.get("content"), list)]
        self.assertEqual(len(img_msgs), 1)
        self.assertTrue(any(p.get("type") == "input_image" for p in img_msgs[0]["content"]))

        # 2) 显式兜底分批折叠（max_tool_calls=9）：12 轮和 13 轮都在同一批次（前 9 个折，保留 3/4 个），前缀仍稳定！
        fb12 = wb_astudio.chat_to_responses_body(
            {"model": "deepseek-v4.1-flash", "messages": _build_msgs(12)},
            "xdeepseek-flash-in", rewrite_call_id=rw, max_tool_calls=9,
        )
        fb13 = wb_astudio.chat_to_responses_body(
            {"model": "deepseek-v4.1-flash", "messages": _build_msgs(13)},
            "xdeepseek-flash-in", rewrite_call_id=rw, max_tool_calls=9,
        )
        self.assertEqual(len([x for x in fb12["input"] if x.get("type") == "function_call"]), 3)
        self.assertEqual(len([x for x in fb13["input"] if x.get("type") == "function_call"]), 4)
        self.assertEqual(fb12["input"][:9], fb13["input"][:9])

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

    def test_core_pool_session_limit_and_scale_out(self):
        cfg = wb_astudio.save_config(self.accounts_dir, {
            "enabled": True,
            "max_concurrent": 5,
            "core_pool_size": 2,
            "core_max_sessions": 2,
            "core_session_ttl_minutes": 30,
        })
        pool = wb_astudio.pool_for(self.accounts_dir)
        for uid, pts in (("u1", 1000), ("u2", 900), ("u3", 500)):
            auth = wb_astudio.save_auth(self.accounts_dir, {
                "uid": uid, "accountId": uid,
                "modelBearerToken": "eyJ0eXAiOiJKV1QiLCJhbGciOiJIUzI1NiJ9.eyJleHAiOjE4OTAzMDEzMjV9.x",
            })
            pool.add(auth, initial_credits={"general_balance": pts})

        # 前 4 个独立会话必须全部收敛在前 2 个核心号内（每号最多 2 个会话）
        assigned = {}
        for i in range(4):
            sk = f"sess-{i}"
            acct = pool.acquire(cfg, model="xdeepseek-flash-in", session_key=sk, inflight_keys=lambda: set())
            assigned[sk] = acct.uid
            pool.release(acct)
        core_used = set(assigned.values())
        self.assertEqual(len(core_used), 2)
        self.assertNotIn("u3", core_used)

        # 老会话 sess-0 必须粘性续约到原账号
        again = pool.acquire(cfg, model="xdeepseek-flash-in", session_key="sess-0", inflight_keys=lambda: set())
        self.assertEqual(again.uid, assigned["sess-0"])
        pool.release(again)

        # 第 5 个新会话触发受控扩容，把热备 u3 晋升进核心池
        fifth = pool.acquire(cfg, model="xdeepseek-flash-in", session_key="sess-4", inflight_keys=lambda: set())
        self.assertEqual(fifth.uid, "u3")
        pool.release(fifth)

        ov = wb_astudio.overview(cfg, force=True)
        by_uid = {a["uid"]: a for a in ov["accounts"]}
        self.assertEqual(by_uid["u3"]["active_sessions"], 1)
        self.assertEqual(by_uid["u3"]["max_sessions"], 2)
        self.assertTrue(by_uid["u3"]["in_core"])
        self.assertEqual(ov["summary"]["active_sessions"], 5)
        self.assertEqual(ov["summary"]["core_max_sessions"], 2)
        self.assertEqual(ov["summary"]["core_pool_size"], 2)

    def test_core_pool_export_restore_and_zero_toggle(self):
        cfg = wb_astudio.save_config(self.accounts_dir, {
            "enabled": True,
            "core_pool_size": 2,
            "core_max_sessions": 3,
            "core_session_ttl_minutes": 45,
        })
        pool = wb_astudio.pool_for(self.accounts_dir)
        for uid in ("u1", "u2", "u3"):
            auth = wb_astudio.save_auth(self.accounts_dir, {
                "uid": uid, "accountId": uid,
                "modelBearerToken": "eyJ0eXAiOiJKV1QiLCJhbGciOiJIUzI1NiJ9.eyJleHAiOjE4OTAzMDEzMjV9.x",
            })
            pool.add(auth, initial_credits={"general_balance": 1000})
        a1 = pool.acquire(cfg, model="xdeepseek-flash-in", session_key="s-keep")
        pool.release(a1)
        snap = pool.export_core_state(force=True)
        self.assertTrue(snap["core_slots"])
        self.assertTrue(snap["bindings"])

        # 模拟重启后从 Redis 快照恢复核心槽位与会话绑定
        wb_astudio._POOLS.clear()
        pool2 = wb_astudio.pool_for(self.accounts_dir)
        restored = pool2.restore_core_state(snap)
        self.assertEqual(restored["restored_slots"], 1)
        self.assertGreaterEqual(restored["restored_bindings"], 1)
        self.assertEqual(pool2.affinity.peek("s-keep"), a1.uid)

        # 允许把 core_pool_size 和 core_max_sessions 设为 0（关闭核心池 / 不限会话）
        cfg_off = wb_astudio.save_config(self.accounts_dir, {
            "core_pool_size": 0,
            "core_max_sessions": 0,
        })
        self.assertEqual(cfg_off["core_pool_size"], 0)
        self.assertEqual(cfg_off["core_max_sessions"], 0)
        pool2.apply_core_pool(config=cfg_off)
        self.assertFalse(pool2.core_pool_status()["enabled"])


if __name__ == "__main__":
    unittest.main()

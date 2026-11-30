"""Trae CN 原生出口薄层主流程单测（≤10 个测试方法，含线报文/gzip/工具去重/缓存三协议/防风控实证）。"""

import base64
import gzip
import io
import json
import os
import socket
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import wb_codearts_crypto
import wb_proxy
import wb_trae
import wb_upstream_pool


def _make_jwt(payload_dict):
    hdr = base64.urlsafe_b64encode(b'{"alg":"HS256","typ":"JWT"}').rstrip(b"=").decode()
    body = base64.urlsafe_b64encode(json.dumps(payload_dict).encode()).rstrip(b"=").decode()
    return f"{hdr}.{body}.sig"


def _make_p256_pkcs8_pem(d_int=0x123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0):
    """构造标准 PKCS#8 P-256 EC 私钥 PEM（零第三方依赖）。"""
    d_bytes = d_int.to_bytes(32, "big")
    sec1_body = b"\x02\x01\x01\x04\x20" + d_bytes
    sec1 = b"\x30" + bytes([len(sec1_body)]) + sec1_body
    alg_id = bytes.fromhex("301306072a8648ce3d020106082a8648ce3d030107")
    pkcs8_inner = b"\x02\x01\x00" + alg_id + b"\x04" + bytes([len(sec1)]) + sec1
    pkcs8 = b"\x30" + bytes([len(pkcs8_inner)]) + pkcs8_inner
    b64 = base64.b64encode(pkcs8).decode("ascii")
    lines = [b64[i:i + 64] for i in range(0, len(b64), 64)]
    return "-----BEGIN PRIVATE KEY-----\n" + "\n".join(lines) + "\n-----END PRIVATE KEY-----\n"


class _FakeRawResp:
    def __init__(self, chunks, headers=None):
        self._chunks = list(chunks)
        self._idx = 0
        self.headers = dict(headers or {})
        self.closed = False

    def readline(self):
        if self._idx >= len(self._chunks):
            return b""
        item = self._chunks[self._idx]
        self._idx += 1
        if isinstance(item, BaseException):
            raise item
        return item if isinstance(item, bytes) else item.encode("utf-8")

    def read(self, n=-1):
        if self._idx >= len(self._chunks):
            return b""
        item = self._chunks[self._idx]
        self._idx += 1
        if isinstance(item, BaseException):
            raise item
        return item if isinstance(item, bytes) else item.encode("utf-8")

    def close(self):
        self.closed = True


class _DummyPool:
    def __init__(self):
        self.released = 0
        self.failures = []

    def release(self, acct):
        self.released += 1

    def note_failure(self, acct, reason, cooldown=0.0, model=None, disable=False):
        self.failures.append((acct.uid, reason, cooldown, model, disable))


class TestTrae(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.accounts_dir = self._tmp.name
        wb_trae._POOLS.clear()
        self.cfg = wb_trae.save_config(
            self.accounts_dir,
            {
                "enabled": True,
                "require_tls_bridge": True,
                "max_concurrent": 2,
                "max_rpm_per_account": 6,
                "busy_wait_seconds": 0.05,
            },
        )

    def tearDown(self):
        wb_trae._POOLS.clear()
        self._tmp.cleanup()

    def test_import_ag_and_cockpit_formats_and_dedupe(self):
        exp_ts = int(time.time()) + 86400 * 10
        tok = _make_jwt({"uid": "7637119001", "exp": exp_ts})
        pem = _make_p256_pkcs8_pem()
        ag_doc = {
            "uid": "7637119001",
            "phone": "17051599630",
            "nickname": "trae_ag",
            "domain": "trae.cn",
            "access_token": tok,
            "refresh_token": "rt_ag_123456",
            "device_id": "dev-ag-001",
            "machine_id": "mach-ag-001",
            "device_key_pair": {"private_key_pem": pem, "public_key_pem": "PUB"},
            "balance": 1999,
            "quota": {"packs": [{"balance": 1999, "amount": 2000, "expire_time": exp_ts}]},
        }
        cockpit_doc = {
            "user_id": "7637119002",
            "mobile": "17051599631",
            "name": "trae_cockpit",
            "token": _make_jwt({"uid": "7637119002", "exp": exp_ts}),
            "refreshToken": "rt_ck_789",
            "deviceId": "dev-ck-002",
            "privateKeyPem": pem,
            "total_balance": 1500,
        }
        res = wb_trae.import_accounts(
            self.cfg, [ag_doc, ag_doc, cockpit_doc], dry_run=False, overwrite=False, refresh=False
        )
        self.assertEqual(len(res["added"]), 2)
        self.assertEqual(len(res["skipped"]), 1)
        pool = wb_trae.pool_for(self.accounts_dir)
        a1 = pool.get("7637119001")
        a2 = pool.get("7637119002")
        self.assertEqual(a1.device_id, "dev-ag-001")
        self.assertIn("BEGIN PRIVATE KEY", a1.private_key_pem)
        self.assertEqual(a1.known_remain(), 1999.0)
        self.assertEqual(a2.refresh_token, "rt_ck_789")
        exp = wb_trae.export_accounts(self.cfg, include_secrets=False)
        self.assertEqual(exp["count"], 2)
        self.assertNotIn("access_token", exp["accounts"][0])
        self.assertNotIn("private_key_pem", exp["accounts"][0])

    def test_chat_to_solo_body_tools_stop_and_wire_header_order(self):
        payload = {
            "model": "deepseek-v4.1-flash",
            "max_tokens": 999999,
            "stop": ["</end>"],
            "messages": [
                {"role": "system", "content": "You are a coding assistant."},
                {"role": "user", "content": "check status"},
                {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [{
                        "id": "call_1",
                        "type": "function",
                        "function": {"name": "read_file", "arguments": '{"path":"a.py"}'},
                    }],
                },
                {"role": "tool", "tool_call_id": "call_1", "name": "read_file", "content": "ok"},
            ],
            "tools": [
                {"type": "advisor_20260301", "name": "advisor"},
                {"type": "function", "function": {"name": "AdvisorTool", "parameters": {"type": "object"}}},
                {"type": "function", "function": {"name": "read_file", "description": "Read", "parameters": {"type": "object", "properties": {"path": {"type": "string"}}}}},
            ],
            "tool_choice": {"type": "function", "function": {"name": "AdvisorTool"}},
        }
        chat_body = wb_trae.build_chat_body(payload)
        solo = wb_trae.chat_to_solo_body(chat_body, "deepseek-v4.1-flash")
        self.assertNotIn("session_id", solo)
        self.assertNotIn("request_id", solo)
        self.assertEqual(solo["max_tokens"], 128000)
        self.assertEqual(solo["stop"], ["</end>"])
        self.assertEqual(len(solo["tools"]), 1)
        self.assertEqual(solo["tools"][0]["function"]["name"], "read_file")
        self.assertIsInstance(solo["tools"][0]["function"]["parameters"], str)
        # 指向被剔除工具的 tool_choice 必须一并清除
        self.assertNotIn("tool_choice", solo)

        # 实抓经 wb_upstream_pool 发出的真实 HTTP/1.1 线报文头顺序与大小写
        captured = {}
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("127.0.0.1", 0))
        srv.listen(1)
        port = srv.getsockname()[1]

        def _accept_once():
            c, _ = srv.accept()
            with c:
                buf = b""
                while b"\r\n\r\n" not in buf:
                    chunk = c.recv(4096)
                    if not chunk:
                        break
                    buf += chunk
                captured["head"] = buf.split(b"\r\n\r\n", 1)[0].decode("latin-1")
                c.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")

        t = threading.Thread(target=_accept_once, daemon=True)
        t.start()
        try:
            acct = wb_trae.TraeAccount({
                "uid": "u_wire",
                "access_token": "tok_wire",
                "device_id": "dev_wire",
                "machine_id": "mach_wire",
            })
            body_bytes = b'{"model":"deepseek-v4.1-flash"}'
            url = f"http://127.0.0.1:{port}{wb_trae.EP_CHAT}"
            hdrs = wb_trae._solo_headers(acct, wb_trae.EP_CHAT, "3.4.25", host=f"127.0.0.1:{port}", content_length=len(body_bytes))
            resp = wb_upstream_pool.urlopen(
                wb_trae.urllib.request.Request(url, data=body_bytes, method="POST"),
                timeout=5, headers=hdrs, tls_profile=wb_trae.TLS_PROFILE_TRAE, require_bridge=False,
            )
            resp.read()
            resp.close()
        finally:
            t.join(timeout=3)
            srv.close()

        lines = captured["head"].split("\r\n")[1:]
        names = [ln.split(":", 1)[0] for ln in lines]
        self.assertEqual(names[:9], [
            "Host", "Connection", "Content-Length",
            "accept-encoding", "content-type",
            "sec-fetch-dest", "sec-fetch-mode", "sec-fetch-site",
            "User-Agent",
        ])
        self.assertEqual(names[-4:], ["accept", "X-SS-DP", "x-tt-trace-id", "Referer"])
        # 除 6 个官方首字母大写头外，其余必须全小写
        upper_allowed = {"Host", "Connection", "Content-Length", "User-Agent", "X-SS-DP", "Referer"}
        for nm in names:
            if nm not in upper_allowed:
                self.assertEqual(nm, nm.lower(), f"unexpected uppercase header on wire: {nm}")

    def test_gzip_sse_tool_dedupe_cache_and_truncated_stream(self):
        acct = wb_trae.TraeAccount({"uid": "u_s1"})
        pool = _DummyPool()
        # 1) gzip 压缩的 SOLO SSE + 重复首帧 tool_calls + 空占位条目 + cache_read/cache_creation
        raw_sse = (
            "id:1\nevent:metadata\ndata:{\"session_id\":\"s1\"}\n\n"
            "event:output\ndata:{\"reasoning_content\":\"think\"}\n\n"
            "event:output\ndata:{\"tool_calls\":[{\"index\":0,\"id\":\"call_9\",\"type\":\"function\",\"function_call\":{\"name\":\"get_\",\"arguments\":\"{\\\"city\\\":\"}},{\"index\":1,\"id\":\"\",\"type\":\"\",\"function_call\":{\"name\":\"\",\"arguments\":\"\"}}]}\n\n"
            "event:output\ndata:{\"tool_calls\":[{\"index\":0,\"id\":\"call_9\",\"type\":\"function\",\"function_call\":{\"name\":\"get_weather\",\"arguments\":\"\\\"Beijing\\\"}\"}}]}\n\n"
            "event:output\ndata:{\"tool_calls\":[{\"index\":0,\"id\":\"call_9\",\"type\":\"function\",\"function_call\":{\"name\":\"get_weather\",\"arguments\":\"\"}}]}\n\n"
            "event:token_usage\ndata:{\"prompt_tokens\":10000,\"completion_tokens\":50,\"total_tokens\":10050,\"reasoning_tokens\":20,\"cache_read_input_tokens\":9300,\"cache_creation_input_tokens\":400}\n\n"
            "event:done\ndata:{\"finish_reason\":\"stop\"}\n\n"
        ).encode("utf-8")
        gz = gzip.compress(raw_sse)
        # 切成多块喂给增量解压器
        raw = _FakeRawResp([gz[:30], gz[30:90], gz[90:]], headers={"Content-Encoding": "gzip"})
        stream = wb_trae.TraeStream(raw, "deepseek-v4.1-flash", acct, pool, head_keepalive_seconds=0.5)
        stream.preflight()
        emitted = []
        with stream:
            for chunk in stream:
                emitted.append(chunk.decode("utf-8"))
        self.assertTrue(raw.closed)
        self.assertEqual(pool.released, 1)
        data_objs = [
            json.loads(ln[5:].strip())
            for ln in emitted
            if ln.startswith("data:") and ln[5:].strip() != "[DONE]"
        ]
        # 验证 tool_calls 去重 + 空占位丢弃：拼接后的 name 必须是 "get_weather" 而非 "get_get_weatherget_weather"
        tc_names = ""
        tc_args = ""
        tc_ids = []
        for obj in data_objs:
            tcs = ((obj.get("choices") or [{}])[0].get("delta") or {}).get("tool_calls") or []
            for tc in tcs:
                self.assertEqual(tc["index"], 0)  # index=1 空占位已被丢弃
                self.assertTrue("function" in tc or "id" in tc or "type" in tc)
                if tc.get("id"):
                    tc_ids.append(tc["id"])
                fn = tc.get("function") or {}
                tc_names += fn.get("name") or ""
                tc_args += fn.get("arguments") or ""
        self.assertEqual(tc_ids, ["call_9"])
        self.assertEqual(tc_names, "get_weather")
        self.assertEqual(tc_args, '{"city":"Beijing"}')
        self.assertEqual(data_objs[-1]["choices"][0]["finish_reason"], "tool_calls")

        # 验证三协议 Usage / Cache 口径完整对齐
        usage = data_objs[-1]["usage"]
        self.assertEqual(usage["prompt_tokens_details"]["cached_tokens"], 9300)
        self.assertEqual(usage["prompt_cache_hit_tokens"], 9300)
        self.assertEqual(usage["cache_read_input_tokens"], 9300)
        self.assertEqual(usage["cache_creation_input_tokens"], 400)
        self.assertEqual(usage["prompt_cache_write_tokens"], 400)
        resp_u = wb_proxy._responses_usage(usage)
        self.assertEqual(resp_u["input_tokens_details"]["cached_tokens"], 9300)
        anth_u = wb_proxy._anthropic_usage(usage)
        self.assertEqual(anth_u["cache_read_input_tokens"], 9300)
        self.assertEqual(anth_u["cache_creation_input_tokens"], 400)
        self.assertEqual(anth_u["input_tokens"], 300)  # 10000 - 9300 - 400

        # 2) 无 done 提前断流必须报 length，绝不伪装成 stop/tool_calls
        trunc_raw = _FakeRawResp([
            "event:output\n",
            'data:{"tool_calls":[{"index":0,"id":"c1","type":"function","function_call":{"name":"bash","arguments":"{\\"cmd\\":"}}]}\n',
            "\n",
        ])
        trunc_stream = wb_trae.TraeStream(trunc_raw, "deepseek-v4.1-flash", acct, _DummyPool())
        trunc_objs = [
            json.loads(c.decode()[5:].strip())
            for c in trunc_stream
            if c.decode().startswith("data:") and c.decode()[5:].strip() != "[DONE]"
        ]
        self.assertEqual(trunc_objs[-1]["choices"][0]["finish_reason"], "length")

    def test_preflight_timeout_head_heartbeat_and_midstream_4010_cooldown(self):
        acct = wb_trae.TraeAccount({"uid": "u_hb"})
        pool = _DummyPool()
        # 1) preflight 遇到 metadata 后超时：正常放行，让 wb_proxy.SSEHeartbeat 发出 1.5s 真心跳
        raw = _FakeRawResp([
            "event:metadata\n",
            'data:{"session_id":"s1"}\n',
            "\n",
            socket.timeout("prefill thinking"),
            "event:output\n",
            'data:{"response":"hello"}\n',
            "\n",
            "event:error\n",
            'data:{"code":4010,"message":"access denied"}\n',
            "\n",
        ])
        stream = wb_trae.TraeStream(raw, "deepseek-v4.1-flash", acct, pool, head_keepalive_seconds=0.1)
        stream.preflight()  # 超时不应抛错，立即放行给 SSEHeartbeat

        # 验证 SSEHeartbeat 在首帧写出前按 head_interval 发出真实 : keepalive\n\n
        written = []
        with wb_proxy.SSEHeartbeat(lambda b: written.append(b), interval=15.0, head_interval=0.06) as hb:
            time.sleep(0.15)
            hb.write(b"data: {}\n\n")
        self.assertTrue(any(w == b": keepalive\n\n" for w in written))

        # 2) 流中途遇到 4010 必须同步回调 pool.note_failure 上 30 分钟冷却
        first = next(stream)
        self.assertIn(b"hello", first)
        with self.assertRaises(wb_trae.TraeError):
            next(stream)
        self.assertEqual(len(pool.failures), 1)
        self.assertEqual(pool.failures[0][0], "u_hb")
        self.assertEqual(pool.failures[0][2], wb_trae.COOLDOWN_RISK_4010)

    def test_classify_error_and_input_token_usage_compat(self):
        self.assertEqual(wb_trae.classify_error(4001, "invalid param", 400), ("no_penalty", 400))
        self.assertEqual(wb_trae.classify_error(4011, "context length exceeded", 400), ("no_penalty", 400))
        self.assertEqual(wb_trae.classify_error(4026, "content safety", 400), ("no_penalty", 400))
        self.assertEqual(wb_trae.classify_error(4010, "access denied", 403), ("risk_4010", 429))
        self.assertEqual(wb_trae.classify_error(1005, "model quota exceeded", 429), ("plan_limit", 403))
        self.assertEqual(wb_trae.classify_error(4008, "too many requests", 429), ("rate_limit", 429))
        self.assertEqual(wb_trae.classify_error(1001, "token invalid", 401), ("auth_dead", 401))
        # 兼容 input_token / output_token 与显式 0 缓存命中
        u = wb_trae._normalize_usage({"input_token": 500, "output_token": 80, "cache_read_input_tokens": 0})
        self.assertEqual(u["prompt_tokens"], 500)
        self.assertEqual(u["completion_tokens"], 80)
        self.assertEqual(u["total_tokens"], 580)
        self.assertEqual(u["prompt_tokens_details"]["cached_tokens"], 0)

    def test_p256_pem_and_device_proof_exchange_token_probe(self):
        pem = _make_p256_pkcs8_pem()
        d_val = wb_codearts_crypto.ec_private_key_from_pem(pem)
        self.assertEqual(d_val, 0x123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0)
        sig_b64 = wb_codearts_crypto.sign_es256_der_b64(pem, b"test-payload")
        self.assertEqual(base64.b64decode(sig_b64)[0], 0x30)

        acct = wb_trae.TraeAccount({
            "uid": "u_dp_1",
            "refresh_token": "rt_old",
            "device_id": "dev_1",
            "machine_id": "mach_1",
            "device_key_pair": {"private_key_pem": pem},
            "client_id": wb_trae.CLIENT_ID_IDE,
        })
        dp = wb_trae.build_device_proof_payload(
            acct, wb_trae.EP_EXCHANGE_V3, wb_trae.CLIENT_ID_IDE, "rt_old", timestamp=1796000000, nonce="nonce123"
        )
        self.assertEqual(dp["DeviceProof"]["Timestamp"], 1796000000)
        self.assertEqual(dp["DeviceProof"]["Nonce"], "nonce123")
        self.assertEqual(base64.b64decode(dp["DeviceProof"]["Signature"])[0], 0x30)

        new_tok = _make_jwt({"uid": "u_dp_1", "exp": int(time.time()) + 86400 * 14})
        seen_cids = []

        def fake_post_json(url, headers_pairs, payload, cfg, acct=None, timeout=20):
            seen_cids.append(payload["ClientID"])
            if payload["ClientID"] == wb_trae.CLIENT_ID_IDE:
                raise wb_trae.TraeError("invalid client_id", status=400, code="10101")
            return {"Result": {"Token": new_tok, "RefreshToken": "rt_new", "TokenExpireDuration": 1209600}}

        with mock.patch.object(wb_trae, "_post_json_trae", side_effect=fake_post_json):
            got = wb_trae.refresh_account_token(acct, self.cfg)
        self.assertEqual(got, new_tok)
        self.assertEqual(seen_cids, [wb_trae.CLIENT_ID_IDE, wb_trae.CLIENT_ID_SOLO])
        self.assertEqual(acct.client_id, wb_trae.CLIENT_ID_SOLO)

    def test_require_tls_bridge_fail_closed_including_external_disabled(self):
        # 1) _urlopen_trae 传递 tls_profile=trae-aha + require_bridge=True 并 fail-closed
        with mock.patch.object(
            wb_upstream_pool,
            "urlopen",
            side_effect=wb_upstream_pool.TlsBridgeUnavailable("bridge not started"),
        ) as m_open:
            with self.assertRaises(wb_trae.TraeUnavailable) as ctx:
                wb_trae._urlopen_trae(
                    "https://api5-normal.mchost.guru/api/agent/v3/llm_utils_chat",
                    [("User-Agent", "aha")],
                    b"{}",
                    10,
                    self.cfg,
                )
        self.assertIn("uTLS", str(ctx.exception))
        _, kwargs = m_open.call_args
        self.assertEqual(kwargs.get("tls_profile"), wb_trae.TLS_PROFILE_TRAE)
        self.assertTrue(kwargs.get("require_bridge"))

        # 2) external bridge disabled 分支在 require_bridge=True 下同样必须拒绝回退裸 Python TLS
        with mock.patch.object(wb_upstream_pool, "_external_tls_bridge", return_value=(("127.0.0.1", 19999), "s" * 40)), \
             mock.patch.object(wb_upstream_pool, "_sync_tls_state"), \
             mock.patch.object(wb_upstream_pool, "_TLS_BRIDGE_STATE", "disabled"):
            with self.assertRaises(wb_upstream_pool.TlsBridgeUnavailable):
                wb_upstream_pool._resolve_tls_route("https", "api5-normal.mchost.guru", None, require_bridge=True)

    def test_per_account_rpm_cap_and_core_pool_redis_sync(self):
        cfg = wb_trae.save_config(
            self.accounts_dir,
            {
                "enabled": True,
                "core_pool_size": 2,
                "core_max_sessions": 1,
                "core_session_ttl_minutes": 30,
                "max_concurrent": 4,
                "max_rpm_per_account": 2,
                "busy_wait_seconds": 0.05,
            },
        )
        exp_ts = int(time.time()) + 86400 * 10
        wb_trae.import_accounts(
            cfg,
            [
                {"uid": f"tr_c{i}", "access_token": _make_jwt({"uid": f"tr_c{i}", "exp": exp_ts}), "balance": 2000}
                for i in range(1, 4)
            ],
            dry_run=False,
            refresh=False,
        )
        pool = wb_trae.pool_for(self.accounts_dir)
        pool.apply_core_pool(config=cfg)
        a_s1 = pool.acquire(cfg, "deepseek-v4.1-flash", "sess-1")
        pool.release(a_s1)
        a_s1_again = pool.acquire(cfg, "deepseek-v4.1-flash", "sess-1")
        self.assertEqual(a_s1_again.uid, a_s1.uid)
        pool.release(a_s1_again)
        # 第二条新会话因单号会话上限=1，必须分给核心池另一个账号
        a_s2 = pool.acquire(cfg, "deepseek-v4.1-flash", "sess-2")
        self.assertNotEqual(a_s2.uid, a_s1.uid)
        pool.release(a_s2)

        state = pool.export_core_state()
        self.assertGreaterEqual(len(state.get("bindings") or {}), 2)
        wb_trae._POOLS.clear()
        pool2 = wb_trae.pool_for(self.accounts_dir)
        pool2.apply_core_pool(config=cfg)
        restored = pool2.restore_core_state(state)
        self.assertGreaterEqual(restored["restored_bindings"], 2)
        self.assertEqual(restored["restored_slots"], 1)

    def test_proxy_realm_slot_isolation_and_error_sanitization(self):
        self.assertIn("trae", wb_proxy._REALM_CHAT_SLOTS)
        self.assertIsNot(wb_proxy._REALM_CHAT_SLOTS["trae"], wb_proxy._REALM_CHAT_SLOTS["astudio"])
        self.assertIsNot(wb_proxy._REALM_CHAT_SLOTS["trae"], wb_proxy._chat_slots_for_realm("cn"))
        cleaned = wb_proxy._sanitize_trae_public_error(
            "Trae upstream api5-normal.mchost.guru / trae.cn 字节跳动 error"
        )
        self.assertNotIn("mchost.guru", cleaned)
        self.assertNotIn("trae.cn", cleaned)
        self.assertNotIn("Trae", cleaned)
        self.assertNotIn("字节", cleaned)

    def test_billing_cache_usage_recovery_guards_and_zero_body_buffering(self):
        acct = wb_trae.TraeAccount({"uid": "u_bill", "access_token": "tok_bill"})
        cfg = wb_trae.save_config(self.accounts_dir, {"enabled": True, "cache_usage_lookup_timeout": 2.0})

        # 1) chat_to_solo_body 仅在显式传入 session_id 时写入隔离账单 turn_id
        s_with = wb_trae.chat_to_solo_body({"messages": [{"role": "user", "content": "hi"}]}, "deepseek-v4.1-flash", session_id="turn-uuid-1")
        self.assertEqual(s_with["session_id"], "turn-uuid-1")

        # 2) 商业账单解析（不重复相加总计与子项）
        parsed = wb_trae._parse_session_usage_bill({
            "user_usage_group_by_session": {
                "extra_info": {"input_token": 7063, "output_token": 72, "cache_read_token": 7040, "cache_write_token": 0},
                "usage_group_details": [{"extra_info": {"input_token": 7063, "output_token": 72, "cache_read_token": 7040}}],
            }
        })
        self.assertEqual(parsed, {"prompt_tokens": 7063, "completion_tokens": 72, "cached_tokens": 7040, "cache_write_tokens": 0})

        # 3) 正文实时透出（0 正文缓存），仅 done 时触发账单补查且精确校验 input/output 后补入三协议 cached_tokens
        raw_sse = [
            "event:output\n", 'data:{"response":"hello"}\n', "\n",
            "event:token_usage\n", 'data:{"prompt_tokens":7063,"completion_tokens":72,"total_tokens":7135,"cache_read_input_tokens":0,"cache_creation_input_tokens":0,"reasoning_tokens":60}\n', "\n",
            "event:done\n", 'data:{"finish_reason":"stop"}\n', "\n",
        ]
        calls = []
        def fake_bill(a, c, tid, timeout=3.0):
            calls.append(tid)
            return {"prompt_tokens": 7063, "completion_tokens": 72, "cached_tokens": 7040, "cache_write_tokens": 0}

        with mock.patch.object(wb_trae, "fetch_session_usage", side_effect=fake_bill):
            stream = wb_trae.TraeStream(
                _FakeRawResp(raw_sse), "deepseek-v4.1-flash", acct, _DummyPool(),
                cfg=cfg, usage_turn_id="turn-uuid-1",
            )
            first_chunk = next(stream)
            self.assertIn(b"hello", first_chunk)
            self.assertEqual(calls, [])  # 正文吐出时绝不阻塞查账单
            rest = list(stream)
        self.assertEqual(calls, ["turn-uuid-1"])
        final_obj = json.loads(rest[0].decode("utf-8")[5:].strip())
        u = final_obj["usage"]
        self.assertEqual(u["prompt_tokens_details"]["cached_tokens"], 7040)
        self.assertEqual(u["cache_read_input_tokens"], 7040)
        self.assertEqual(wb_proxy._responses_usage(u)["input_tokens_details"]["cached_tokens"], 7040)
        anth = wb_proxy._anthropic_usage(u)
        self.assertEqual(anth["cache_read_input_tokens"], 7040)
        self.assertEqual(anth["input_tokens"], 23)  # 7063 - 7040

        # 4) 账单 input/output 不匹配时拒绝覆盖，保持原始 0
        with mock.patch.object(wb_trae, "fetch_session_usage", return_value={"prompt_tokens": 9999, "completion_tokens": 72, "cached_tokens": 9000}), \
             mock.patch.object(wb_trae.time, "sleep"):
            kept = wb_trae._enrich_usage_from_billing(
                {"prompt_tokens": 7063, "completion_tokens": 72, "total_tokens": 7135, "cached_tokens": 0},
                acct, cfg, "turn-mismatch",
            )
        self.assertEqual(kept["cached_tokens"], 0)


if __name__ == "__main__":
    unittest.main()

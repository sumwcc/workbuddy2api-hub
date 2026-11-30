"""Trae CN 原生出口薄层主流程单测（≤10 个测试方法）。"""

import base64
import json
import os
import socket
import sys
import tempfile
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
    def __init__(self, chunks):
        self._chunks = list(chunks)
        self._idx = 0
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
        out = []
        while self._idx < len(self._chunks):
            item = self._chunks[self._idx]
            self._idx += 1
            if isinstance(item, BaseException):
                raise item
            out.append(item if isinstance(item, bytes) else item.encode("utf-8"))
        return b"".join(out)

    def close(self):
        self.closed = True


class _DummyPool:
    def __init__(self):
        self.released = 0

    def release(self, acct):
        self.released += 1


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
        self.assertIsNotNone(a1)
        self.assertIsNotNone(a2)
        self.assertEqual(a1.device_id, "dev-ag-001")
        self.assertIn("BEGIN PRIVATE KEY", a1.private_key_pem)
        self.assertEqual(a1.known_remain(), 1999.0)
        self.assertEqual(a2.refresh_token, "rt_ck_789")
        exp = wb_trae.export_accounts(self.cfg, include_secrets=False)
        self.assertEqual(exp["count"], 2)
        self.assertNotIn("access_token", exp["accounts"][0])
        self.assertNotIn("private_key_pem", exp["accounts"][0])

    def test_chat_to_solo_body_and_advisor_tool_blocking(self):
        payload = {
            "model": "deepseek-v4.1-flash",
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
                {"type": "function", "function": {"name": "advisor_tool", "parameters": {"type": "object"}}},
                {"type": "function", "function": {"name": "read_file", "description": "Read", "parameters": {"type": "object", "properties": {"path": {"type": "string"}}}}},
            ],
            "reasoning_effort": "high",
        }
        chat_body = wb_trae.build_chat_body(payload)
        self.assertEqual(wb_trae._requested_effort(payload), "high")
        sid1 = wb_trae._stable_session_uuid("u1", "sess-abc", "deepseek-v4.1-flash")
        sid2 = wb_trae._stable_session_uuid("u1", "sess-abc", "deepseek-v4.1-flash")
        self.assertEqual(sid1, sid2)
        solo = wb_trae.chat_to_solo_body(chat_body, "deepseek-v4.1-flash", session_id=sid1)
        self.assertEqual(solo["session_id"], sid1)
        self.assertEqual(solo["function"], "solo_work_lite")
        self.assertEqual(len(solo["tools"]), 1)
        self.assertEqual(solo["tools"][0]["function"]["name"], "read_file")
        self.assertIsInstance(solo["tools"][0]["function"]["parameters"], str)
        self.assertEqual(json.loads(solo["tools"][0]["function"]["parameters"])["type"], "object")

    def test_trae_stream_translation_usage_and_keepalive(self):
        acct = wb_trae.TraeAccount({"uid": "u_s1"})
        pool = _DummyPool()
        chunks = [
            socket.timeout("wait first token"),
            "event: output\n",
            'data: {"reasoning_content":"think"}\n',
            "\n",
            "event: output\n",
            'data: {"tool_calls":[{"id":"call_9","type":"function","function":{"name":"ls","arguments":"{}"}}]}\n',
            "\n",
            "event: token_usage\n",
            'data: {"prompt_tokens":1000,"completion_tokens":50,"cache_read_tokens":900}\n',
            "\n",
            "event: done\n",
            'data: {"finish_reason":"stop"}\n',
            "\n",
        ]
        raw = _FakeRawResp(chunks)
        stream = wb_trae.TraeStream(raw, "deepseek-v4.1-flash", acct, pool, head_keepalive_seconds=0.5)
        emitted = []
        with stream:
            while True:
                line = stream.readline()
                if not line:
                    break
                emitted.append(line.decode("utf-8"))
        self.assertTrue(raw.closed)
        self.assertEqual(pool.released, 1)
        self.assertTrue(any(ln.startswith(": keepalive") for ln in emitted))
        data_objs = [
            json.loads(ln[5:].strip())
            for ln in emitted
            if ln.startswith("data:") and ln[5:].strip() != "[DONE]"
        ]
        self.assertEqual(data_objs[0]["choices"][0]["delta"]["reasoning_content"], "think")
        self.assertEqual(data_objs[-1]["choices"][0]["finish_reason"], "tool_calls")
        usage = data_objs[-1]["usage"]
        self.assertEqual(usage["prompt_tokens_details"]["cached_tokens"], 900)
        self.assertEqual(usage["cache_read_input_tokens"], 900)

        err_raw = _FakeRawResp([
            "event: error\n",
            'data: {"code":4010,"message":"access denied"}\n',
            "\n",
        ])
        err_stream = wb_trae.TraeStream(err_raw, "deepseek-v4.1-flash", acct, _DummyPool())
        with self.assertRaises(wb_trae.TraeError) as ctx:
            err_stream.preflight()
        self.assertEqual(str(ctx.exception.code), "4010")
        self.assertTrue(err_raw.closed)

    def test_classify_error_seven_classes(self):
        self.assertEqual(wb_trae.classify_error(4001, "invalid param", 400), ("no_penalty", 400))
        self.assertEqual(wb_trae.classify_error(4011, "context length exceeded", 400), ("no_penalty", 400))
        self.assertEqual(wb_trae.classify_error(4026, "content safety", 400), ("no_penalty", 400))
        self.assertEqual(wb_trae.classify_error(4010, "access denied", 403), ("risk_4010", 429))
        self.assertEqual(wb_trae.classify_error(1005, "model quota exceeded", 429), ("plan_limit", 403))
        self.assertEqual(wb_trae.classify_error(4008, "too many requests", 429), ("rate_limit", 429))
        self.assertEqual(wb_trae.classify_error(1001, "token invalid", 401), ("auth_dead", 401))
        self.assertEqual(wb_trae.classify_error(503, "overload", 503), ("overload", 502))

    def test_p256_pem_and_device_proof_exchange_token_probe(self):
        pem = _make_p256_pkcs8_pem()
        d_val = wb_codearts_crypto.ec_private_key_from_pem(pem)
        self.assertEqual(d_val, 0x123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0)
        sig_b64 = wb_codearts_crypto.sign_es256_der_b64(pem, b"test-payload")
        der = base64.b64decode(sig_b64)
        self.assertEqual(der[0], 0x30)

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
        self.assertEqual(acct.access_token, new_tok)
        self.assertEqual(acct.refresh_token, "rt_new")

    def test_require_tls_bridge_fail_closed(self):
        with mock.patch.object(
            wb_upstream_pool,
            "urlopen",
            side_effect=wb_upstream_pool.TlsBridgeUnavailable("bridge not started"),
        ) as m_open:
            with self.assertRaises(wb_trae.TraeUnavailable) as ctx:
                wb_trae._urlopen_trae(
                    "https://api5-normal.mchost.guru/v1/solo",
                    [("User-Agent", "aha")],
                    b"{}",
                    10,
                    self.cfg,
                )
        self.assertIn("uTLS", str(ctx.exception))
        _, kwargs = m_open.call_args
        self.assertEqual(kwargs.get("tls_profile"), wb_trae.TLS_PROFILE_TRAE)
        self.assertTrue(kwargs.get("require_bridge"))

    def test_per_account_rpm_cap_and_concurrency(self):
        cfg = wb_trae.save_config(
            self.accounts_dir,
            {
                "enabled": True,
                "max_concurrent": 4,
                "max_rpm_per_account": 2,
                "core_pool_size": 0,
                "busy_wait_seconds": 0.05,
            },
        )
        exp_ts = int(time.time()) + 86400 * 10
        wb_trae.import_accounts(
            cfg,
            [
                {"uid": "tr_a", "access_token": _make_jwt({"uid": "tr_a", "exp": exp_ts}), "balance": 1000},
                {"uid": "tr_b", "access_token": _make_jwt({"uid": "tr_b", "exp": exp_ts}), "balance": 1000},
            ],
            dry_run=False,
            refresh=False,
        )
        pool = wb_trae.pool_for(self.accounts_dir)
        a1 = pool.acquire(cfg, "deepseek-v4.1-flash", "s1")
        pool.release(a1)
        a2 = pool.acquire(cfg, "deepseek-v4.1-flash", "s1")
        self.assertEqual(a2.uid, a1.uid)
        pool.release(a2)
        a3 = pool.acquire(cfg, "deepseek-v4.1-flash", "s1")
        self.assertNotEqual(a3.uid, a1.uid)
        pool.release(a3)
        a4 = pool.acquire(cfg, "deepseek-v4.1-flash", "s2")
        self.assertEqual(a4.uid, a3.uid)
        pool.release(a4)
        with self.assertRaises(wb_trae.TraeBusy):
            pool.acquire(cfg, "deepseek-v4.1-flash", "s3")

    def test_core_working_set_max_sessions_and_redis_sync(self):
        cfg = wb_trae.save_config(
            self.accounts_dir,
            {
                "enabled": True,
                "core_pool_size": 2,
                "core_max_sessions": 1,
                "core_session_ttl_minutes": 30,
                "max_rpm_per_account": 20,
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
        a_s2 = pool.acquire(cfg, "deepseek-v4.1-flash", "sess-2")
        self.assertNotEqual(a_s2.uid, a_s1.uid)
        pool.release(a_s2)

        state = pool.export_core_state()
        self.assertGreaterEqual(len(state.get("bindings") or {}), 2)
        slots_list = state.get("core_slots") or []
        self.assertTrue(slots_list)
        self.assertEqual(len(slots_list[0][1]), 2)

        wb_trae._POOLS.clear()
        pool2 = wb_trae.pool_for(self.accounts_dir)
        pool2.apply_core_pool(config=cfg)
        restored = pool2.restore_core_state(state)
        self.assertGreaterEqual(restored["restored_bindings"], 2)
        self.assertEqual(restored["restored_slots"], 1)
        self.assertEqual(len(next(iter(pool2._core_slots.values()), [])), 2)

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


if __name__ == "__main__":
    unittest.main()

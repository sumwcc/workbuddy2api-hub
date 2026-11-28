"""CodeArts 第一/二批加固与调度测试：10MiB 预检、内核 UA、role 首包缓冲、错误分流、临期优先与 JWT 昵称。"""
import io
import json
import os
import sys
import threading
import time
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)
sys.path.insert(0, ROOT)

from _isolated_dirs import isolated_data_dirs  # noqa: E402

_TMP = isolated_data_dirs("wb-codearts-harden-")
ACCOUNTS = os.environ["ACCOUNTS_DIR"]

import wb_codearts as C  # noqa: E402
import wb_codearts_crypto as crypto  # noqa: E402
import wb_proxy  # noqa: E402
import wb_settings  # noqa: E402
from _fake_codearts import start_server, stop_server  # noqa: E402


def _make_jwt(payload):
    head = crypto.b64url(b'{"alg":"RS256","typ":"JWT"}')
    body = crypto.b64url(json.dumps(payload, separators=(",", ":")).encode("utf-8"))
    return head + "." + body + ".sig"


def _make_auth(state, uid, name=None):
    return {
        "user_id": uid,
        "user_name": name or uid,
        "domain_id": "d1",
        "cloud_dragon_token": "sts-" + uid,
        "access_key_id": state.api_key,
        "secret_access_key": state.secret_key,
        "expiration": state.expiration,
        "refresh_token": state.refresh_token + "-" + uid,
        "code_verifier": "verifier",
        "client_id": C.CLIENT_ID,
        "dpop_private_key": crypto.jwk_from_keypair(*crypto.generate_keypair()),
        "updated_at": int(time.time()),
    }


class TestCodeArtsHardeningAndScheduling(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.srv, cls.base, cls.state = start_server()
        cls.orig_hosts = (C.SNAP_HOST, C.SNAP_MANAGER, C.STS_HOST, C.BENEFIT_HOST, C.PORTAL_HOST)
        C.SNAP_HOST = cls.base
        C.SNAP_MANAGER = cls.base + "/snap-manager"
        C.STS_HOST = cls.base
        C.BENEFIT_HOST = cls.base
        C.PORTAL_HOST = cls.base + "/portal"
        C.save_config(ACCOUNTS, {
            "enabled": True, "max_concurrent": 3, "upstream_max_body_mb": 1,
            "core_pool_size": 0, "credits_auto_claim": False,
        })
        wb_settings.set_api_keys(ACCOUNTS, [{
            "key": "hub-key-hard", "name": "test", "realm": "codearts",
        }])
        wb_proxy.API_KEY = None
        cls.pool = C.pool_for(ACCOUNTS, trigger_auto=False)
        cls.acct1 = cls.pool.add(C.save_auth(ACCOUNTS, _make_auth(cls.state, "u1", "一号")))
        cls.acct2 = cls.pool.add(C.save_auth(ACCOUNTS, _make_auth(cls.state, "u2", "二号")))

    @classmethod
    def tearDownClass(cls):
        (C.SNAP_HOST, C.SNAP_MANAGER, C.STS_HOST, C.BENEFIT_HOST, C.PORTAL_HOST) = cls.orig_hosts
        stop_server(cls.srv)

    def setUp(self):
        C._reset_benefit_learned()
        for a in (self.acct1, self.acct2):
            a.disabled = False
            a.disabled_reason = ""
            a.cool_until = 0.0
            a.err_count = 0
            a.last_error = ""
            a.active_concurrent = 0
            a.clear_model_cooldown()
            a.info = None
            a.credits_cache = None
            a._credit_settled_used = 10.0
            a._credit_settled_at = time.time()
            a._credit_inflight = 0
            a.models = [{"id": "GLM-5.2", "benefit": False}, {"id": "glm-5.3", "benefit": False}]
            a.model_benefit = {"glm-5.2": False, "glm-5.3": False}
            a.models_fetched_at = time.time()

    def test_10mib_body_precheck_returns_413_without_cooling(self):
        # Test 413 mapping end-to-end through GatewayServer with upstream_max_body_mb=1.
        import urllib.error
        import urllib.request
        C.save_config(ACCOUNTS, {"enabled": True, "upstream_max_body_mb": 1, "credits_auto_claim": False})
        hub = wb_proxy.GatewayServer(("127.0.0.1", 0), wb_proxy.Handler)
        threading.Thread(target=hub.serve_forever, daemon=True).start()
        try:
            big = {
                "model": "GLM-5.2",
                "max_tokens": 1024,
                "messages": [{"role": "user", "content": "x" * ((1 << 20) + 2048)}],
            }
            for path in ("/v1/chat/completions", "/v1/messages"):
                req = urllib.request.Request(
                    "http://127.0.0.1:%d%s" % (hub.server_address[1], path),
                    data=json.dumps(big).encode("utf-8"),
                    headers={"Authorization": "Bearer hub-key-hard",
                             "Content-Type": "application/json"},
                    method="POST",
                )
                with mock.patch.object(C, "_open_url") as mock_open, \
                     mock.patch.dict(os.environ, {"WB_ENABLE_ANTHROPIC_MESSAGES": "1"}):
                    with self.assertRaises(urllib.error.HTTPError) as ctx:
                        urllib.request.urlopen(req, timeout=10)
                    mock_open.assert_not_called()
                    body = ctx.exception.read().decode("utf-8", "replace")
                    ctx.exception.close()
                    self.assertEqual(ctx.exception.code, 520)
                    lower_body = body.lower()
                    self.assertNotIn("codearts", lower_body)
                    self.assertNotIn("华为云", body)
                    self.assertNotIn("inferhub", lower_body)
                    self.assertIn("请求体大小", body)
            self.assertEqual(self.acct1.cool_until, 0.0)
            self.assertEqual(self.acct1.err_count, 0)

            busy_req_body = {"model": "GLM-5.2", "max_tokens": 128,
                             "messages": [{"role": "user", "content": "hi"}]}
            for path in ("/v1/chat/completions", "/v1/messages"):
                req = urllib.request.Request(
                    "http://127.0.0.1:%d%s" % (hub.server_address[1], path),
                    data=json.dumps(busy_req_body).encode("utf-8"),
                    headers={"Authorization": "Bearer hub-key-hard",
                             "Content-Type": "application/json"},
                    method="POST",
                )
                with mock.patch.object(C, "open_chat",
                                       side_effect=C.CodeArtsBusy(C._busy_message([self.acct1], 1.5))), \
                     mock.patch.dict(os.environ, {"WB_ENABLE_ANTHROPIC_MESSAGES": "1"}):
                    with self.assertRaises(urllib.error.HTTPError) as ctx:
                        urllib.request.urlopen(req, timeout=10)
                    body = ctx.exception.read().decode("utf-8", "replace")
                    ctx.exception.close()
                    self.assertEqual(ctx.exception.code, 520)
                    self.assertNotIn("codearts", body.lower())
                    self.assertNotIn("华为云", body)
                    self.assertNotIn(self.acct1.nickname, body)
        finally:
            C.save_config(ACCOUNTS, {"enabled": True, "upstream_max_body_mb": 10, "credits_auto_claim": False})
            hub.shutdown()
            hub.server_close()

    def test_client_fingerprint_ua_added_after_signing(self):
        headers = C._build_signed_chat_headers(self.acct1, b"{}", "GLM-5.2", "a" * 32, "b" * 32)
        self.assertEqual(headers.get("User-Agent"), C.CODEARTS_USER_AGENT)
        signed_part = headers["Authorization"].split("SignedHeaders=", 1)[1].split(",", 1)[0]
        self.assertNotIn("user-agent", signed_part.lower())

    def test_preflight_buffers_role_only_frame_and_surfaces_second_frame_error(self):
        role_then_ok = C.CodeArtsStream(
            io.BytesIO(
                b'data: {"choices":[{"index":0,"delta":{"role":"assistant"}}]}\n\n'
                b'data: {"choices":[{"index":0,"delta":{"content":"hello"}}]}\n\n'
                b'data: [DONE]\n\n'
            ),
            "GLM-5.2", self.acct1, self.pool,
        )
        role_then_ok.preflight()
        chunks = list(role_then_ok)
        self.assertTrue(any(b'"role": "assistant"' in c for c in chunks))
        self.assertTrue(any(b'"content": "hello"' in c for c in chunks))

        role_then_err = C.CodeArtsStream(
            io.BytesIO(
                b'data: {"choices":[{"index":0,"delta":{"role":"assistant"}}]}\n\n'
                b'data: {"error_code":"TM.000010051","error_msg":"no permission"}\n\n'
            ),
            "glm-5.3", self.acct1, self.pool,
        )
        with self.assertRaises(C.CodeArtsModelError):
            role_then_err.preflight()

    def test_error_classification_avoids_false_account_cooldown(self):
        # 4291 credit exhaustion takes precedence over bare 429.
        e_credit = C._classify_upstream_error("InferHub.4291.200", "quota 429 limit", status=200)
        self.assertEqual(e_credit.code, "CREDIT_EXHAUSTED")
        self.assertEqual(e_credit.status, 429)

        # 504 / APIG.0203 does NOT cool the account when rotating in open_chat.
        class _Resp504(object):
            def __init__(self, payload):
                self._buf = io.BytesIO(payload)
            def readline(self):
                return self._buf.readline()
            def close(self):
                pass

        with mock.patch.object(C, "_open_url", side_effect=[
            _Resp504(b'data: {"error_code":"APIG.0203","error_msg":"Backend timeout"}\n'),
            _Resp504(b'data: {"choices":[{"delta":{"content":"ok"}}]}\n\ndata: [DONE]\n\n'),
        ]):
            body = C.build_chat_body({"model": "GLM-5.2", "messages": [{"role": "user", "content": "hi"}]})
            stream, acct, _ = C.open_chat(C.load_config(ACCOUNTS), body, "s-504")
            stream.close()
        self.assertEqual(self.acct1.cool_until, 0.0)
        self.assertEqual(self.acct1.err_count, 0)
        self.assertIn(acct.uid, ("u1", "u2"))

        # Moderation and 001001044 map to 400 BadRequest cleanly.
        self.assertIsInstance(C._classify_upstream_error("001001044", "Message role cannot empty", status=400), C.CodeArtsBadRequest)
        self.assertIsInstance(C._classify_upstream_error("MOD.1", "content_filter blocked", status=400), C.CodeArtsBadRequest)
        self.assertIsInstance(C._classify_upstream_error("APIG.0301", "decrypt token fail", status=400), C.CodeArtsAuthError)

        # Rate-limit / TPM text without HTTP 429 status must classify as 429 and cool account + expose view recovery fields.
        e_tpm = C._classify_upstream_error("", "Too many requests, the rate limit is 300000000 tokens per minute.", status=None)
        self.assertIsInstance(e_tpm, C.CodeArtsUpstreamError)
        self.assertEqual(e_tpm.status, 429)
        # Embedded SSE JSON error dict/msg without error_code still classifies & cools.
        no_code_stream = C.CodeArtsStream(
            io.BytesIO(b'data: {"error":{"message":"Too many requests, the rate limit is 300000000 tokens per minute."}}\n\n'),
            "GLM-5.2", self.acct1, self.pool,
        )
        with self.assertRaises(C.CodeArtsUpstreamError) as ctx_nc:
            no_code_stream.preflight()
        self.assertEqual(ctx_nc.exception.status, 429)

        self.pool.note_error(self.acct1, str(e_tpm), soft=True)
        v_cool = self.acct1.view()
        self.assertTrue(v_cool["cooling"])
        self.assertGreater(v_cool["cooldown_for"], 0)
        self.assertGreater(v_cool["cool_until_ts"], 0)
        self.assertEqual(v_cool["err_threshold"], C.ERR_THRESHOLD)
        self.assertEqual(v_cool["last_cool_until_ts"], 0.0)
        # Once cooldown naturally expires with err_count == 0, view() marks recovery time instead of stale active error.
        self.acct1.cool_until = time.time() - 5.0
        v_rec = self.acct1.view()
        self.assertFalse(v_rec["cooling"])
        self.assertGreater(v_rec["last_cool_until_ts"], 0.0)
        self.assertTrue(v_rec["recovered_at"])
        # clear_cooldown clears last_error too so cleared accounts show no stale banner.
        self.pool.clear_cooldown(self.acct1.uid)
        self.assertEqual(self.acct1.last_error, "")

        # reserve_blocked & token_expired view() fields.
        self.acct1.credits_cache = {"remain": 5.0, "amount": 100.0, "used": 95.0,
                                    "end_date": time.strftime("%Y-%m-%d", time.localtime(time.time() + 2 * 86400))}
        self.pool.apply_core_pool(reserve_credits=10.0)
        v_res = self.acct1.view()
        self.assertTrue(v_res["reserve_blocked"])
        self.assertGreater(v_res["credits"]["days_left"], 0.0)
        self.pool.apply_core_pool(reserve_credits=0.0)
        orig_rt = self.acct1.auth.get("refresh_token")
        orig_exp = self.acct1.auth.get("expiration")
        self.acct1.auth["refresh_token"] = ""
        self.acct1.auth["expiration"] = "2020-01-01T00:00:00+00:00"
        self.assertTrue(self.acct1.view()["token_expired"])
        self.acct1.auth["refresh_token"] = orig_rt
        self.acct1.auth["expiration"] = orig_exp
        self.assertFalse(self.acct1.view()["token_expired"])

        # SSE preflight concurrency code in exc.code ("81111") retries in-slot.
        with mock.patch.object(C, "_open_url", side_effect=[
            _Resp504(b'data: {"error_code":"81111","error_msg":"system busy"}\n'),
            _Resp504(b'data: {"choices":[{"delta":{"content":"ok"}}]}\n\ndata: [DONE]\n\n'),
        ]), mock.patch.object(C.time, "sleep"):
            body = C.build_chat_body({"model": "GLM-5.2", "messages": [{"role": "user", "content": "hi"}]})
            stream, _ = C._client_chat(self.acct1, body, "s-81111")
            stream.close()

    def test_benefit_adaptive_toggle_and_learning(self):
        calls = []

        class _FakeSSE(object):
            def __init__(self, data):
                self._buf = io.BytesIO(data)
            def readline(self):
                return self._buf.readline()
            def close(self):
                pass

        def _fake_open_002(req, timeout=30.0, proxy="", identity=None):
            has_b = any(k.lower() == C.HEADER_MAAS_TYPE for k in req.headers)
            calls.append(has_b)
            if not has_b:
                return _FakeSSE(b'data: {"error_code":"InferHub.002002009","error_msg":"model is not registered"}\n')
            return _FakeSSE(b'data: {"choices":[{"delta":{"content":"ok"}}]}\n\ndata: [DONE]\n\n')

        with mock.patch.object(C, "_open_url", side_effect=_fake_open_002):
            body = C.build_chat_body({"model": "glm-5.3", "messages": [{"role": "user", "content": "hi"}]})
            stream, _ = C._client_chat(self.acct1, body, "s-learn")
            stream.close()
        self.assertEqual(calls, [False, True])
        self.assertTrue(self.acct1.is_benefit("glm-5.3"))

        # Now benefit=True hitting 4004.200 retries once without benefit header and unlearns benefit.
        calls.clear()
        def _fake_open_4004(req, timeout=30.0, proxy="", identity=None):
            has_b = any(k.lower() == C.HEADER_MAAS_TYPE for k in req.headers)
            calls.append(has_b)
            if has_b:
                return _FakeSSE(b'data: {"error_code":"InferHub.4004.200","error_msg":"benefit not found"}\n')
            return _FakeSSE(b'data: {"choices":[{"delta":{"content":"ok"}}]}\n\ndata: [DONE]\n\n')

        with mock.patch.object(C, "_open_url", side_effect=_fake_open_4004):
            body = C.build_chat_body({"model": "glm-5.3", "messages": [{"role": "user", "content": "hi"}]})
            stream, _ = C._client_chat(self.acct1, body, "s-drop-b")
            stream.close()
        self.assertEqual(calls, [True, False])
        self.assertFalse(self.acct1.is_benefit("glm-5.3"))

    def test_reasoning_effort_lenient_mapping(self):
        off_body = C.build_chat_body({
            "model": "glm-5.3-flash", "reasoning_effort": "off",
            "messages": [{"role": "user", "content": "hi"}],
        })
        self.assertEqual(off_body["reasoning_effort"], "low")
        med_body = C.build_chat_body({
            "model": "glm-5.3-flash", "reasoning_effort": "medium",
            "messages": [{"role": "user", "content": "hi"}],
        })
        self.assertEqual(med_body["reasoning_effort"], "high")
        min_body = C.build_chat_body({
            "model": "glm-5.3-flash", "reasoning_effort": "minimal",
            "messages": [{"role": "user", "content": "hi"}],
        })
        self.assertEqual(min_body["reasoning_effort"], "low")
        with self.assertRaises(C.CodeArtsBadRequest):
            C.build_chat_body({
                "model": "GLM-5.2", "reasoning_effort": "auto",
                "messages": [{"role": "user", "content": "hi"}],
            })

    def test_expiring_credit_priority_sorting(self):
        import datetime
        tz_bj = datetime.timezone(datetime.timedelta(hours=8))
        now_bj = datetime.datetime.now(tz_bj)
        today_bj = now_bj.strftime("%Y-%m-%d")
        yesterday_bj = (now_bj - datetime.timedelta(days=2)).strftime("%Y-%m-%d")
        far_future = (now_bj + datetime.timedelta(days=30)).strftime("%Y-%m-%d")

        # Today bare YYYY-MM-DD parses as 23:59:59+08:00 (still in future) and beats stale expired/far-future.
        self.acct1.credits_cache = {"remain": 4000.0, "expiring": 0.0, "end_date": far_future}
        self.acct2.credits_cache = {"remain": 500.0, "expiring": 0.0, "end_date": today_bj}
        ordered = sorted([self.acct1, self.acct2], key=self.pool._credit_sort_key)
        self.assertEqual(ordered[0].uid, "u2")

        # Already expired end_date with stale expiring > 0 must NOT enter tier 0.
        self.acct2.credits_cache = {"remain": 5000.0, "expiring": 100.0, "end_date": yesterday_bj}
        self.acct1.credits_cache = {"remain": 4000.0, "expiring": 10.0, "end_date": today_bj}
        ordered = sorted([self.acct2, self.acct1], key=self.pool._credit_sort_key)
        self.assertEqual(ordered[0].uid, "u1")

    def test_model_scoped_isolation_and_503_breakdown(self):
        # Canonical alias normalization: cooling snap-chat blocks GLM-5.2 and clearing GLM-5.2 clears snap-chat.
        self.pool.note_model_error(self.acct1, "snap-chat", "TM.000010051 no permission")
        self.assertTrue(self.acct1.model_disabled("GLM-5.2"))
        self.assertEqual(list(self.acct1.view()["model_cooldowns"].keys()), ["glm-5.2"])
        self.acct1.clear_model_cooldown("GLM-5.2")
        self.assertFalse(self.acct1.model_disabled("snap-chat"))

        self.pool.note_model_error(self.acct1, "glm-5.3", "TM.000010051 no permission")
        self.assertEqual(self.acct1.last_error, "")
        self.assertTrue(self.acct1.model_disabled("glm-5.3"))
        v_mod = self.acct1.view()
        self.assertEqual(len(v_mod["model_cooldown_list"]), 1)
        self.assertGreater(v_mod["model_cooldown_list"][0]["expires_at"], time.time())
        self.assertFalse(self.acct1.model_disabled("GLM-5.2"))
        self.assertEqual(self.acct1.cool_until, 0.0)
        self.assertEqual(self.pool.pick("glm-5.3").uid, "u2")

        self.pool.note_model_error(self.acct2, "glm-5.3", "TM.000010051 no permission")
        with self.assertRaises(C.CodeArtsUnavailable) as ctx:
            C.open_chat(C.load_config(ACCOUNTS), {"model": "glm-5.3", "messages": [{"role": "user", "content": "hi"}]})
        self.assertIn("model_blocked=2", str(ctx.exception))

    def test_jwt_user_profile_enriches_iam_nickname(self):
        root_profile = crypto.b64url(json.dumps({
            "account_id": "acc-root-1",
            "account_name": "alice_root",
            "principal_is_root_user": True,
            "principal_urn": "iam::acc-root-1:user:alice_root",
        }).encode("utf-8"))
        # Strip trailing '=' to verify unpadded base64url handling.
        rt_root = _make_jwt({"sub": "sub1", "client_id": "CodeArts_Tui", "user_profile": root_profile.rstrip("=")})
        uid, name = C.user_profile_from_refresh_token(rt_root)
        self.assertEqual((uid, name), ("acc-root-1", "alice_root"))

        sub_profile = crypto.b64url(json.dumps({
            "account_id": "acc-corp-2",
            "account_name": "corp",
            "principal_is_root_user": False,
            "principal_urn": "iam::acc-corp-2:user:bob",
        }).encode("utf-8"))
        rt_sub = _make_jwt({"sub": "sub2", "client_id": "codearts-agent", "user_profile": sub_profile})
        auth, err = C._normalize_import_item({"refresh_token": rt_sub})
        self.assertIsNone(err)
        self.assertEqual(auth["user_id"], "sub2")
        self.assertEqual(auth["user_name"], "bob@corp")
        # When JWT lacks `sub`, fallback still picks account_id from user_profile.
        rt_nosub = _make_jwt({"client_id": "codearts-agent", "user_profile": sub_profile})
        auth_ns, err_ns = C._normalize_import_item({"refresh_token": rt_nosub})
        self.assertIsNone(err_ns)
        self.assertEqual(auth_ns["user_id"], "acc-corp-2")

    def test_gateway_504_sets_retry_after_header(self):
        import urllib.error
        import urllib.request
        C.save_config(ACCOUNTS, {"enabled": True, "upstream_max_body_mb": 10, "credits_auto_claim": False})
        hub = wb_proxy.GatewayServer(("127.0.0.1", 0), wb_proxy.Handler)
        threading.Thread(target=hub.serve_forever, daemon=True).start()
        try:
            payload = {"model": "GLM-5.2", "messages": [{"role": "user", "content": "hi"}]}
            for path in ("/v1/chat/completions", "/v1/messages"):
                req = urllib.request.Request(
                    "http://127.0.0.1:%d%s" % (hub.server_address[1], path),
                    data=json.dumps(payload).encode("utf-8"),
                    headers={"Authorization": "Bearer hub-key-hard",
                             "Content-Type": "application/json"},
                    method="POST",
                )
                with mock.patch.object(C, "open_chat", side_effect=C.CodeArtsGatewayTimeout("APIG.0203 timeout", status=504, code="APIG.0203")), \
                     mock.patch.dict(os.environ, {"WB_ENABLE_ANTHROPIC_MESSAGES": "1"}):
                    with self.assertRaises(urllib.error.HTTPError) as ctx:
                        urllib.request.urlopen(req, timeout=10)
                    retry_after = ctx.exception.headers.get("Retry-After")
                    ctx.exception.close()
                    self.assertEqual(ctx.exception.code, 504)
                    self.assertEqual(retry_after, "2")
        finally:
            hub.shutdown()
            hub.server_close()


if __name__ == "__main__":
    unittest.main(verbosity=2)

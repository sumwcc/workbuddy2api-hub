import io
import json
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import wb_codearts as C
import wb_proxy as proxy
import wb_webtools as W


def _sse(chunks):
    lines = []
    for c in chunks:
        lines.append(("data: " + json.dumps(c, ensure_ascii=False) + "\n\n").encode("utf-8"))
    lines.append(b"data: [DONE]\n\n")
    return lines


class _FakeUpstream:
    def __init__(self, lines, uid="01a1test0001", credit=None):
        self._lines = list(lines)
        self._wb_billed_model = "deepseek-v4.1-flash"
        self._wb_account_uid = uid
        self.closed = False
        self.released_inflight = False
        self.settled_calls = 0
        self._credit = credit

    def __iter__(self):
        return iter(self._lines)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
        return False

    def finish_credit_sample(self, usage):
        self.settled_calls += 1
        self.released_inflight = True
        out = dict(usage or {})
        if self._credit is not None:
            out["credit"] = self._credit
        return out

    def _release_credit_inflight(self):
        self.released_inflight = True

    def close(self):
        self.closed = True


class _FakeAcct:
    def __init__(self, uid="01a1test0001"):
        self.uid = uid
        self.proxy = None
        self.proxy_slot = None
        self.realm = "codearts"

    def chat_base_url(self):
        return "https://codearts.example"


class _FakeHandler(proxy.Handler):
    def __init__(self):
        self.path = "/v1/responses"
        self.headers = {}
        self.key_entry = None
        self.wfile = io.BytesIO()
        self.sent_status = None
        self.json_body = None

    def _key_id(self):
        return "test-key"

    def send_response(self, code, message=None):
        self.sent_status = code

    def send_header(self, k, v):
        pass

    def end_headers(self):
        pass

    def _json(self, code, body):
        self.sent_status = code
        self.json_body = body
        return code, body

    def _error(self, code, msg, err_type="server_error", reset_at=None):
        self.sent_status = code
        self.json_body = {"error": {"message": msg, "type": err_type}}
        return code, msg


class TestCodeArtsWebToolsAndCreditGuard(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.pool = C.CodeArtsPool(self.tmp.name, C.load_config(self.tmp.name))
        self.acct = C.CodeArtsAccount({"user_id": "01a1test0001"}, self.pool)
        self.acct.credits_cache = {
            "remain": 3186.77,
            "amount": 4600.0,
            "used": 1413.23,
            "end_date": "2026-12-20",
        }

    def tearDown(self):
        self.tmp.cleanup()

    def test_follow_up_routes_codearts_without_touching_workbuddy_open_upstream(self):
        captured = []
        holder = {
            "realm": "codearts",
            "session_key": "sess-ca-1",
            "base_body": {
                "model": "deepseek-v4.1-flash",
                "messages": [{"role": "user", "content": "search weather"}],
                "tools": [{"type": "function", "function": {"name": "web_search", "parameters": {"type": "object"}}}],
                "_web_tools": True,
            },
            "base_messages": [{"role": "user", "content": "search weather"}],
        }
        fake_upstream = _FakeUpstream(_sse([{"choices": [{"delta": {"content": "sunny"}, "finish_reason": "stop"}]}]))
        fake_acct = _FakeAcct()

        def fake_open_codearts(body, sk):
            captured.append((body, sk))
            return fake_upstream, fake_acct, "deepseek-v4.1-flash", sk

        with mock.patch.object(proxy, "open_upstream", side_effect=AssertionError("must not call open_upstream")), \
                mock.patch.object(W, "execute", return_value="Weather: sunny"):
            stream, acct, billed = proxy.follow_up_with_tool_results(
                [{"name": "web_search", "arguments": '{"query":"weather"}'}],
                holder, "deepseek-v4.1-flash", "sess-ca-1", 0.0,
                open_codearts=fake_open_codearts)

        self.assertIs(stream, fake_upstream)
        self.assertIs(acct, fake_acct)
        self.assertEqual(billed, "deepseek-v4.1-flash")
        self.assertEqual(len(captured), 1)
        self.assertEqual(captured[0][1], "sess-ca-1")
        self.assertEqual([m["role"] for m in captured[0][0]["messages"]], ["user", "assistant", "tool"])

    def test_follow_up_codearts_standalone_uses_open_codearts_chat_body(self):
        holder = {
            "realm": "codearts",
            "base_body": {
                "model": "deepseek-v4.1-flash",
                "messages": [{"role": "user", "content": "hi"}],
            },
            "base_messages": [{"role": "user", "content": "hi"}],
        }
        fake_upstream = _FakeUpstream([])
        fake_acct = _FakeAcct()

        with mock.patch.object(proxy, "open_upstream", side_effect=AssertionError("must not call open_upstream")), \
                mock.patch.object(proxy, "_open_codearts_chat_body",
                                   return_value=(fake_upstream, fake_acct, "deepseek-v4.1-flash", "derived-sk")) as opener, \
                mock.patch.object(W, "execute", return_value="ok"):
            stream, acct, billed = proxy.follow_up_with_tool_results(
                [{"name": "web_search", "arguments": '{"query":"hi"}'}],
                holder, "deepseek-v4.1-flash", None, 0.0)

        self.assertIs(stream, fake_upstream)
        self.assertIs(acct, fake_acct)
        self.assertEqual(billed, "deepseek-v4.1-flash")
        self.assertEqual(holder.get("session_key"), "derived-sk")
        opener.assert_called_once()

    def test_real_fetch_account_info_preserves_cache_and_rejects_zero_baseline(self):
        self.acct._credit_settled_used = None
        self.acct._credit_settled_at = 0.0
        bad_raw_empty = {
            "end_date": "2026-12-20",
            "package": {"package_name_cn": "体验版"},
            "metrics": [{"name": "usageTotalPackageCredit", "package_credit_amount": 0.0,
                         "package_credit_used": 0.0, "package_credit_remain": 0.0}],
        }
        bad_raw_zero = {
            "end_date": "2026-12-20",
            "package": {"package_name_cn": "体验版"},
            "metrics": [{"name": "usageTotalPackageCredit", "package_credit_amount": 4600.0,
                         "package_credit_used": 0.0, "package_credit_remain": 4600.0}],
        }
        with mock.patch.object(C, "_ensure_token"), \
                mock.patch.object(C, "_signed_headers", return_value={}), \
                mock.patch.object(C, "_json_http", side_effect=[bad_raw_empty, bad_raw_zero]):
            s1 = C.CodeArtsStream(io.BytesIO(b""), "GLM-5.2", self.acct, self.pool)
            self.assertIsNone(s1.take_credit_baseline())
            s1._release_credit_inflight()
            s2 = C.CodeArtsStream(io.BytesIO(b""), "GLM-5.2", self.acct, self.pool)
            self.assertIsNone(s2.take_credit_baseline())
            s2._release_credit_inflight()
        self.assertIsNone(self.acct._credit_settled_used)
        self.assertEqual(self.acct.credits_cache["used"], 1413.23)

    def test_transient_dip_lagged_intermediate_and_bounce_do_not_double_count(self):
        self.acct._credit_settled_used = 2000.36
        self.acct._credit_settled_at = time.time()
        self.acct._credit_rollback_end_date = "2026-12-20"
        self.acct._credit_explicit_pending = 0.0
        self.acct._credit_inflight = 0

        dip_info = {"end_date": "2026-12-20", "credits": {"total": {"amount": 4600.0, "used": 1900.0, "remain": 2700.0}}}
        lag_info = {"end_date": "2026-12-20", "credits": {"total": {"amount": 4600.0, "used": 1905.0, "remain": 2695.0}}}
        bounce_info = {"end_date": "2026-12-20", "credits": {"total": {"amount": 4600.0, "used": 2000.72, "remain": 2599.28}}}
        next_info = {"end_date": "2026-12-20", "credits": {"total": {"amount": 4600.0, "used": 2001.10, "remain": 2598.90}}}

        streams = [C.CodeArtsStream(io.BytesIO(b""), "GLM-5.2", self.acct, self.pool) for _ in range(4)]
        for s in streams:
            s.seed_credit_baseline(2000.36)

        with mock.patch.object(C, "_ensure_token"), \
                mock.patch.object(C, "fetch_account_info", side_effect=[dip_info, lag_info, bounce_info, next_info]):
            u1 = streams[0].finish_credit_sample({"total_tokens": 100})
            u2 = streams[1].finish_credit_sample({"total_tokens": 100})
            u3 = streams[2].finish_credit_sample({"total_tokens": 100})
            u4 = streams[3].finish_credit_sample({"total_tokens": 100})
        self.assertIsNone(u1.get("credit"))
        self.assertIsNone(u2.get("credit"))
        self.assertEqual(u3.get("credit"), 0.36)
        self.assertEqual(u4.get("credit"), 0.38)
        self.assertEqual(self.acct._credit_settled_used, 2001.10)
        self.assertIsNone(self.acct._credit_rollback_peak)

    def test_cross_cycle_end_date_change_clears_peak_and_bills_new_cycle(self):
        self.acct._credit_settled_used = 2000.36
        self.acct._credit_settled_at = time.time() - (C.CREDIT_BASELINE_TTL + 10.0)
        self.acct._credit_rollback_end_date = "2026-12-20"
        renew_info = {"end_date": "2027-01-20", "credits": {"total": {"amount": 4600.0, "used": 50.0, "remain": 4550.0}}}
        next_info = {"end_date": "2027-01-20", "credits": {"total": {"amount": 4600.0, "used": 51.2, "remain": 4548.8}}}

        s1 = C.CodeArtsStream(io.BytesIO(b""), "GLM-5.2", self.acct, self.pool)
        with mock.patch.object(C, "_ensure_token"), \
                mock.patch.object(C, "fetch_account_info", side_effect=[renew_info, next_info]):
            self.assertEqual(s1.take_credit_baseline(), 50.0)
            self.assertIsNone(self.acct._credit_rollback_peak)
            self.assertEqual(self.acct._credit_rollback_end_date, "2027-01-20")
            u = s1.finish_credit_sample({"total_tokens": 50})
        self.assertEqual(u.get("credit"), 1.2)

    def test_stream_and_nonstream_multi_round_settle_intermediate_and_handle_busy_error(self):
        u1 = _FakeUpstream(_sse([
            {"choices": [{"delta": {"tool_calls": [{"index": 0, "id": "c1", "function": {"name": "web_search", "arguments": '{"query":"a"}'}}]}, "finish_reason": "tool_calls"}],
             "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}},
        ]), credit=0.40)
        u2 = _FakeUpstream(_sse([
            {"choices": [{"delta": {"content": "done"}, "finish_reason": "stop"}],
             "usage": {"prompt_tokens": 20, "completion_tokens": 6, "total_tokens": 26}},
        ]), credit=0.60)
        recorded = []
        h = _FakeHandler()
        base_body = {"model": "deepseek-v4.1-flash", "messages": [{"role": "user", "content": "hi"}], "_web_tools": True}

        with mock.patch.object(h, "_open_codearts_chat", return_value=(u2, _FakeAcct("01a1test0002"), "deepseek-v4.1-flash", "sk2")), \
                mock.patch.object(W, "execute", return_value="res"), \
                mock.patch.object(proxy, "record_usage", lambda model, usage, **kw: recorded.append((model, usage, kw))):
            h._responses_stream_response(
                u1, "deepseek-v4.1-flash", set(), {}, "fp", _FakeAcct("01a1test0001"), 0.0,
                base_body=base_body, session_key="sk1", realm="codearts")

        self.assertEqual(u1.settled_calls, 1)
        self.assertEqual(u2.settled_calls, 1)
        self.assertTrue(u1.released_inflight and u2.released_inflight)
        self.assertEqual(len(recorded), 1)
        self.assertEqual(recorded[0][1]["credit"], 1.0)
        self.assertEqual(recorded[0][1]["total_tokens"], 41)

        # Non-stream CodeArtsBusy during follow-up maps to HTTP 520 and still releases inflight.
        h2 = _FakeHandler()
        u3 = _FakeUpstream([], credit=0.25)
        round1_obj = {
            "choices": [{"message": {"role": "assistant", "tool_calls": [{"id": "c1", "function": {"name": "web_search", "arguments": '{"query":"a"}'}}]}}],
            "usage": {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7},
        }
        with mock.patch.object(proxy, "aggregate_stream", return_value=round1_obj), \
                mock.patch.object(W, "execute", return_value="res"), \
                mock.patch.object(proxy, "record_error"), \
                mock.patch.object(h2, "_open_codearts_chat", side_effect=C.CodeArtsBusy("busy")):
            h2._responses_nonstream_response(
                u3, "deepseek-v4.1-flash", set(), {}, "fp", _FakeAcct("01a1test0001"), 0.0,
                base_body=base_body, session_key="sk1", realm="codearts")

        self.assertEqual(h2.sent_status, 520)
        self.assertEqual(u3.settled_calls, 1)
        self.assertTrue(u3.released_inflight)


if __name__ == "__main__":
    unittest.main()

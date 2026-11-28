import io
import os
import sys
import tempfile
import time
import unittest
import unittest.mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import wb_lingxi
import wb_proxy


def _make_balance_resp(bonus_items, purch_val=0, purch_used=0, purch_rem=0):
    total_val = sum(float(x["value"]) for x in bonus_items)
    total_used = sum(float(x["consumed"]) for x in bonus_items)
    total_bal = sum(float(x["balance"]) for x in bonus_items) + float(purch_rem)
    return {
        "data": {
            "total_balance": total_bal,
            "bonus_summary": {
                "total_value": total_val,
                "total_consumed": total_used,
                "items": bonus_items,
            },
            "purchased_summary": {
                "total_value": purch_val,
                "total_consumed": purch_used,
                "total_balance": purch_rem,
            },
            "bonus_credits": bonus_items,
        }
    }


class TestLingxiCreditsTracking(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        wb_lingxi.invalidate_pool(self.tmp.name)
        self.cfg = {"accounts_dir": self.tmp.name, "lingxi": {"enabled": True}}
        wb_lingxi.import_accounts(self.cfg, [{"user_id": "1932627366", "wps_sid": "sid-test"}])
        self.pool = wb_lingxi.pool_for(self.tmp.name)
        self.acct = self.pool.get("1932627366")
        self.fut1 = wb_lingxi.wb_time.iso_seconds(time.time() + 20 * 86400)
        self.fut2 = wb_lingxi.wb_time.iso_seconds(time.time() + 20 * 86400 + 16)
        self.fut3 = wb_lingxi.wb_time.iso_seconds(time.time() + 25 * 86400)

    def tearDown(self):
        wb_lingxi.invalidate_pool(self.tmp.name)

    def test_cross_batch_exhaustion_preserves_exact_delta(self):
        """第 1 批 800 耗尽被 WPS 移除并扣入第 2 批 800 时，差分精准等于 5 + 7 = 12。"""
        b_before = _make_balance_resp([
            {"balance": 5, "value": 800, "consumed": 795, "expire_time": self.fut1},
            {"balance": 800, "value": 800, "consumed": 0, "expire_time": self.fut2},
        ])
        b_after = _make_balance_resp([
            {"balance": 793, "value": 800, "consumed": 7, "expire_time": self.fut2},
        ])
        seq = iter([b_before, b_after])
        with unittest.mock.patch.object(wb_lingxi, "_account_json", side_effect=lambda *a, **kw: next(seq)):
            s = wb_lingxi.LingxiStream(io.BytesIO(b""), "deepseek-v4.1-flash", self.acct, self.pool)
            s.take_credit_baseline()
            usage = s.finish_credit_sample({"prompt_tokens": 1000, "completion_tokens": 200})
        self.assertEqual(usage.get("credit"), 12.0)
        self.assertEqual(self.acct.hub_credits_spent, 12.0)
        self.assertEqual(self.acct.external_usage_delta, 0.0)

        # 同到期日同面额下「旧批耗尽 + 同期新赠同面额」不丢账（50 + 5 = 55）
        snap_prev = wb_lingxi._build_credit_snapshot({
            "remain": 850.0, "used": 750.0, "packages": [
                {"name": "赠送智点", "amount": 800.0, "remain": 800.0, "used": 0.0, "expire_time": self.fut1, "end": time.time() + 86400},
                {"name": "赠送智点", "amount": 800.0, "remain": 50.0, "used": 750.0, "expire_time": self.fut1, "end": time.time() + 86400},
            ]
        })
        snap_curr = wb_lingxi._build_credit_snapshot({
            "remain": 1595.0, "used": 5.0, "packages": [
                {"name": "赠送智点", "amount": 800.0, "remain": 800.0, "used": 0.0, "expire_time": self.fut1, "end": time.time() + 86400},
                {"name": "赠送智点", "amount": 800.0, "remain": 795.0, "used": 5.0, "expire_time": self.fut1, "end": time.time() + 86400},
            ]
        })
        self.assertEqual(wb_lingxi._calc_snapshot_consumed_delta(snap_prev, snap_curr), 55.0)

    def test_checkin_new_batch_does_not_disturb_delta(self):
        """签到新增 100 智点批次的同时消费 4 点，应精准计 4 点。"""
        b_before = _make_balance_resp([
            {"balance": 555, "value": 800, "consumed": 245, "expire_time": self.fut1},
        ])
        b_after = _make_balance_resp([
            {"balance": 551, "value": 800, "consumed": 249, "expire_time": self.fut1},
            {"balance": 100, "value": 100, "consumed": 0, "expire_time": self.fut3},
        ])
        seq = iter([b_before, b_after])
        with unittest.mock.patch.object(wb_lingxi, "_account_json", side_effect=lambda *a, **kw: next(seq)):
            s = wb_lingxi.LingxiStream(io.BytesIO(b""), "deepseek-v4.1-flash", self.acct, self.pool)
            s.take_credit_baseline()
            usage = s.finish_credit_sample({"prompt_tokens": 500, "completion_tokens": 50})
        self.assertEqual(usage.get("credit"), 4.0)
        self.assertEqual(self.acct.hub_credits_spent, 4.0)

    def test_expired_batch_disappearance_not_counted_as_consumption(self):
        """已到期批次自然消失，不计入消耗也不误报外耗。"""
        past_exp = wb_lingxi.wb_time.iso_seconds(time.time() - 10)
        b_before = _make_balance_resp([
            {"balance": 300, "value": 800, "consumed": 500, "expire_time": past_exp},
            {"balance": 800, "value": 800, "consumed": 0, "expire_time": self.fut2},
        ])
        b_after = _make_balance_resp([
            {"balance": 800, "value": 800, "consumed": 0, "expire_time": self.fut2},
        ])
        seq = iter([b_before, b_after])
        with unittest.mock.patch.object(wb_lingxi, "_account_json", side_effect=lambda *a, **kw: next(seq)):
            wb_lingxi.fetch_balance(self.acct)
            wb_lingxi.fetch_balance(self.acct)
        self.assertEqual(self.acct.hub_credits_spent, 0.0)
        self.assertEqual(self.acct.external_usage_delta, 0.0)

    def test_grace_window_absorbs_delayed_settlement_without_external_alarm(self):
        """请求结束后 90 秒内的延迟扣费归入 hub_credits_spent，超过 90 秒空闲扣费才报外耗。"""
        b0 = _make_balance_resp([{"balance": 800, "value": 800, "consumed": 0, "expire_time": self.fut1}])
        b1_same = _make_balance_resp([{"balance": 800, "value": 800, "consumed": 0, "expire_time": self.fut1}])
        b2_delayed = _make_balance_resp([{"balance": 785, "value": 800, "consumed": 15, "expire_time": self.fut1}])
        b3_external = _make_balance_resp([{"balance": 755, "value": 800, "consumed": 45, "expire_time": self.fut1}])
        seq = iter([b0, b1_same, b2_delayed, b3_external])
        with unittest.mock.patch.object(wb_lingxi, "_account_json", side_effect=lambda *a, **kw: next(seq)):
            s = wb_lingxi.LingxiStream(io.BytesIO(b""), "deepseek-v4.1-flash", self.acct, self.pool)
            s.take_credit_baseline()
            usage = s.finish_credit_sample({"prompt_tokens": 100, "completion_tokens": 20})
            self.assertNotIn("credit", usage)
            # 紧接着（宽限期 90s 内）巡检发现延迟扣了 15 点 -> 归入 hub_credits_spent，不报外耗
            wb_lingxi.fetch_balance(self.acct)
            self.assertEqual(self.acct.external_usage_delta, 0.0)
            self.assertEqual(self.acct.hub_credits_spent, 15.0)
            # 模拟空闲已超过 90 秒后再额外掉 30 点 -> 确认为真外耗
            with self.acct._credit_state_lock:
                self.acct._last_request_finished_at = time.time() - (wb_lingxi.EXTERNAL_USAGE_GRACE_SECONDS + 10.0)
            wb_lingxi.fetch_balance(self.acct)
            self.assertEqual(self.acct.external_usage_delta, 30.0)
            self.assertEqual(self.acct.hub_credits_spent, 15.0)

    def test_state_persists_hub_credits_spent_and_snapshot_across_reload(self):
        """finish_credit_sample 消费 ≥5 智点自动落盘最新 credit_snap 与 hub_credits_spent，重启不误报外耗。"""
        b0 = _make_balance_resp([
            {"balance": 3, "value": 800, "consumed": 797, "expire_time": self.fut1},
            {"balance": 800, "value": 800, "consumed": 0, "expire_time": self.fut2},
        ])
        b1 = _make_balance_resp([
            {"balance": 795, "value": 800, "consumed": 5, "expire_time": self.fut2},
        ])
        seq = iter([b0, b1])
        with unittest.mock.patch.object(wb_lingxi, "_account_json", side_effect=lambda *a, **kw: next(seq)):
            s = wb_lingxi.LingxiStream(io.BytesIO(b""), "deepseek-v4.1-flash", self.acct, self.pool)
            s.take_credit_baseline()
            usage = s.finish_credit_sample({"prompt_tokens": 200, "completion_tokens": 50})
        self.assertEqual(usage.get("credit"), 8.0)
        self.assertEqual(self.acct.hub_credits_spent, 8.0)

        # 不手动调 save_state()，直接模拟进程重启：state.json 必须已是最新快照，首次拉余额不得误报外耗
        wb_lingxi.invalidate_pool(self.tmp.name)
        pool2 = wb_lingxi.pool_for(self.tmp.name)
        acct2 = pool2.get("1932627366")
        self.assertEqual(acct2.hub_credits_spent, 8.0)
        self.assertEqual(acct2.view()["hub_credits_spent"], 8.0)
        self.assertGreater(acct2._last_request_finished_at, 0.0)
        with unittest.mock.patch.object(wb_lingxi, "_account_json", return_value=b1):
            wb_lingxi.fetch_balance(acct2)
        self.assertEqual(acct2.external_usage_delta, 0.0)

        # 并发 in-flight > 1 时 take_credit_baseline 不覆盖既有已结算快照，避免吞掉在飞消耗
        b2 = _make_balance_resp([
            {"balance": 785, "value": 800, "consumed": 15, "expire_time": self.fut2},
        ])
        with acct2._credit_state_lock:
            acct2._credit_settled_at = 0.0
            acct2._credit_inflight = 1
        with unittest.mock.patch.object(wb_lingxi, "_account_json", return_value=b2):
            s2 = wb_lingxi.LingxiStream(io.BytesIO(b""), "deepseek-v4.1-flash", acct2, pool2)
            s2.take_credit_baseline()
            # 此时 _credit_inflight == 2，快照基线仍保持 b1(used=5)，随后 finish_credit_sample 结算完整 10 点
            self.assertEqual(acct2._credit_settled_snap["used"], 5.0)
            u2 = s2.finish_credit_sample({"prompt_tokens": 100, "completion_tokens": 20})
        with acct2._credit_state_lock:
            acct2._credit_inflight = 0
        self.assertEqual(u2.get("credit"), 10.0)
        self.assertEqual(acct2.hub_credits_spent, 18.0)

    def test_by_account_folds_credit_and_invalidates_legacy_cache(self):
        """/usage/by-account 折叠累加 credit，且旧版缺 credit 的缓存桶会被校验拒绝以触发重建。"""
        buckets = {}
        wb_proxy._fold_usage_by_account(
            {"account": "1932627366", "model": "deepseek-v4.1-flash",
             "prompt_tokens": 1000, "completion_tokens": 100, "cached_tokens": 900,
             "total_tokens": 1100, "credit": 12.5},
            buckets,
        )
        wb_proxy._fold_usage_by_account(
            {"account": "1932627366", "model": "deepseek-v4.1-flash",
             "prompt_tokens": 500, "completion_tokens": 50, "cached_tokens": 400,
             "total_tokens": 550, "credit": 3.25},
            buckets,
        )
        self.assertAlmostEqual(buckets["1932627366"]["credit"], 15.75, places=4)
        self.assertTrue(wb_proxy._usage_cache_buckets_ok(buckets))

        legacy_bucket = dict(buckets["1932627366"])
        legacy_bucket.pop("credit")
        self.assertFalse(wb_proxy._usage_cache_buckets_ok({"1932627366": legacy_bucket}))

    def test_account_sends_real_hi_chat_and_clears_cooldown_on_success(self):
        """test_account 真发 hi 对话：成功时清冷却、不误减并发计数并返回对话正常。"""
        self.acct.cool_until = time.time() + 300
        self.acct.err_count = 2
        self.acct.last_error = "无权限"
        self.acct.active_concurrent = 1

        sse_raw = io.BytesIO(
            b'data: {"choices":[{"index":0,"delta":{"content":"Hi!"}}]}\n\n'
            b'data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\n'
            b'data: [DONE]\n\n'
        )
        fake_stream = wb_lingxi.LingxiStream(sse_raw, "deepseek-v4.1-flash", self.acct, self.pool)
        fake_stream._acquire_credit_inflight()
        captured = {}

        def fake_client_chat(acct, body):
            captured.update(body)
            return fake_stream, "deepseek-v4.1-flash"

        with unittest.mock.patch.object(wb_lingxi, "ensure_models", return_value=[{"id": "deepseek-v4.1-flash"}]), \
             unittest.mock.patch.object(wb_lingxi, "_client_chat", side_effect=fake_client_chat), \
             unittest.mock.patch.object(wb_lingxi, "fetch_balance", return_value={"remain": 1500.0}):
            res = wb_lingxi.test_account(self.cfg, "1932627366")

        self.assertTrue(res["ok"])
        self.assertEqual(captured["model"], "deepseek-v4.1-flash")
        self.assertEqual(captured["messages"], [{"role": "user", "content": "hi"}])
        self.assertEqual(res["reply"], "Hi!")
        self.assertEqual(self.acct.cool_until, 0.0)
        self.assertEqual(self.acct.err_count, 0)
        self.assertEqual(self.acct.active_concurrent, 1)
        self.assertEqual(self.acct._credit_inflight, 0)

    def test_account_reports_403_permission_denied_failure(self):
        """test_account 遇到上游 403 无权限时触发 note_permission_denied 并返回精准状态码和原因。"""
        with unittest.mock.patch.object(wb_lingxi, "ensure_models", return_value=[{"id": "deepseek-v4.1-flash"}]), \
             unittest.mock.patch.object(
                 wb_lingxi,
                 "_client_chat",
                 side_effect=wb_lingxi._classify_error("PermissionDenied", "无权限", status=403),
             ):
            res = wb_lingxi.test_account(self.cfg, "1932627366")

        self.assertFalse(res["ok"])
        self.assertEqual(res["status"], 403)
        self.assertIn("HTTP 403", res["message"])
        self.assertIn("无权限", res["message"])
        self.assertEqual(self.acct.permission_denied_count, 1)
        self.assertGreater(self.acct.cool_until, time.time())
        self.assertTrue(self.acct.view()["permission_denied_cooling"])
        # SSE 200 帧内 PermissionDenied 也应准确分类，但单模型权限报错归模型级
        self.assertIsInstance(wb_lingxi._classify_error("PermissionDenied", "无权限", status=None), wb_lingxi.LingxiPermissionError)
        self.assertIsInstance(wb_lingxi._classify_error("", "model permission denied", status=403), wb_lingxi.LingxiModelError)

    def test_permission_denied_escalates_cooldown_and_breaks_after_threshold(self):
        """连续 403 PermissionDenied 触发阶梯长冷却（30m→1h）并在 3 个不同号后快速熔断。"""
        wb_lingxi.save_config(self.tmp.name, {"enabled": True})
        wb_lingxi.import_accounts(
            self.cfg,
            [
                {"user_id": "1932627366", "wps_sid": "sid-1"},
                {"user_id": "1932627367", "wps_sid": "sid-2"},
                {"user_id": "1932627368", "wps_sid": "sid-3"},
                {"user_id": "1932627369", "wps_sid": "sid-4"},
            ],
            overwrite=True,
        )
        tried = []

        def fake_chat(acct, body):
            tried.append(acct.uid)
            raise wb_lingxi._classify_error("PermissionDenied", "无权限", status=403)

        cfg_enabled = dict(self.cfg, enabled=True)
        with unittest.mock.patch.object(wb_lingxi, "_client_chat", side_effect=fake_chat):
            with self.assertRaises(wb_lingxi.LingxiPermissionError):
                wb_lingxi.open_chat(cfg_enabled, {"model": "deepseek-v4.1-flash", "messages": [{"role": "user", "content": "hi"}]})

        # 应在第 3 个不同号吃 403 后立即熔断，不再尝试第 4 个号
        self.assertEqual(len(tried), wb_lingxi.PERMISSION_BRAKE_THRESHOLD)
        pool = wb_lingxi.pool_for(self.tmp.name)
        first = pool.get(tried[0])
        self.assertEqual(first.permission_denied_count, 1)
        self.assertTrue(first.view()["permission_denied"])
        self.assertGreater(first.cool_until - time.time(), 1700.0)
        # 第二次 403 阶梯升级到 3600s；清冷却后清零
        pool.note_permission_denied(first, "无权限")
        self.assertEqual(first.permission_denied_count, 2)
        self.assertGreater(first.cool_until - time.time(), 3500.0)
        pool.clear_cooldown(first.uid)
        self.assertEqual(first.permission_denied_count, 0)
        self.assertFalse(first.view()["permission_denied"])

    def test_codearts_test_account_sends_real_hi_chat(self):
        """CodeArts test_account 真发 hi 对话：成功时清冷却且不误减并发计数。"""
        import wb_codearts
        ca_dir = os.path.join(self.tmp.name, "ca")
        os.makedirs(os.path.join(ca_dir, "codearts"), exist_ok=True)
        wb_codearts.invalidate_pool(ca_dir)
        ca_cfg = {"accounts_dir": ca_dir, "codearts": {"enabled": True}}
        pool = wb_codearts.pool_for(ca_dir)
        acct = wb_codearts.CodeArtsAccount({"user_id": "ca-u1", "access_token": "tok"}, pool)
        acct.cool_until = time.time() + 120
        acct.err_count = 1
        acct.last_error = "old error"
        acct.active_concurrent = 1
        pool.accounts = [acct]

        sse_raw = io.BytesIO(
            b'data: {"choices":[{"index":0,"delta":{"content":"Hello"}}]}\n\n'
            b'data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\n'
            b'data: [DONE]\n\n'
        )
        fake_stream = wb_codearts.CodeArtsStream(sse_raw, "deepseek-v4.1-flash", acct, pool)
        fake_stream._acquire_credit_inflight()
        captured = {}

        def fake_ca_chat(a, body, session_key):
            captured.update(body)
            return fake_stream, "deepseek-v4.1-flash"

        with unittest.mock.patch.object(wb_codearts, "_ensure_token", return_value=True), \
             unittest.mock.patch.object(wb_codearts, "ensure_models", return_value=[{"id": "GLM-5.2"}, {"id": "deepseek-v4-flash-0731"}]), \
             unittest.mock.patch.object(wb_codearts, "_client_chat", side_effect=fake_ca_chat), \
             unittest.mock.patch.object(wb_codearts, "fetch_account_info", return_value={"credits": {"total": {"remain": 88.0}}}):
            res = wb_codearts.test_account(ca_cfg, "ca-u1")

        self.assertTrue(res["ok"])
        self.assertEqual(captured["model"], "deepseek-v4-flash-0731")
        self.assertEqual(captured["messages"], [{"role": "user", "content": "hi"}])
        self.assertEqual(res["reply"], "Hello")
        self.assertEqual(acct.cool_until, 0.0)
        self.assertEqual(acct.active_concurrent, 1)
        self.assertEqual(acct._credit_inflight, 0)
        wb_codearts.invalidate_pool(ca_dir)


if __name__ == "__main__":
    unittest.main()

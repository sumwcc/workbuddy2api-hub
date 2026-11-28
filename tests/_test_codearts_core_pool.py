#!/usr/bin/env python3
"""CodeArts 核心池、三协议前缀亲和、积分缓存与 Redis 联合状态单测。"""

import io
import json
import os
import shutil
import sys
import tempfile
import time
import unittest
import unittest.mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import wb_accounts
import wb_codearts
import wb_proxy
import wb_redis_state
import wb_settings


class _FakeRedisClient(object):
    def __init__(self, fail_set=False):
        self.store = {}
        self.fail_set = fail_set
        self.sets = 0

    def get_bytes(self, key):
        return self.store.get(key)

    def set_bytes(self, key, value, ex=3600):
        self.sets += 1
        if self.fail_set:
            raise RuntimeError("redis down")
        self.store[key] = bytes(value)
        return True


def _write_codearts_auth(root, uid, nickname=None):
    folder = wb_codearts.accounts_path(root)
    os.makedirs(folder, exist_ok=True)
    auth = {
        "user_id": uid,
        "user_name": nickname or uid,
        "domain_id": "dom-1",
        "cloud_dragon_token": "tok-" + uid,
        "access_key_id": "ak-" + uid,
        "secret_access_key": "sk-" + uid,
        "expiration": "2099-01-01T00:00:00Z",
        "refresh_token": "rt-" + uid,
    }
    path = os.path.join(folder, "codearts-%s.json" % uid)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(auth, fh)
    return auth


def _make_sse_stream(acct, pool, text="ok"):
    body = (
        'data: {"choices":[{"delta":{"content":"%s"}}]}\n\n'
        'data: {"choices":[{"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":2,"total_tokens":12}}\n\n'
        'data: [DONE]\n\n'
    ) % text
    return wb_codearts.CodeArtsStream(io.BytesIO(body.encode("utf-8")), "GLM-5.2", acct, pool)


class CodeArtsCorePoolTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = self.tmp.name
        wb_codearts.invalidate_pool(self.dir)
        self._saved_globals = (
            wb_proxy.POOL,
            wb_proxy.ACCOUNTS_DIR,
            wb_proxy.CURRENT_REALM,
            wb_proxy.AFFINITY_BY_PREFIX,
            wb_proxy.AFFINITY_MAX_MSGS,
            wb_proxy.AFFINITY_PAGE_SIZE,
            wb_proxy.MSGSTAT_SHARDS,
        )

    def tearDown(self):
        wb_codearts.invalidate_pool(self.dir)
        (
            wb_proxy.POOL,
            wb_proxy.ACCOUNTS_DIR,
            wb_proxy.CURRENT_REALM,
            wb_proxy.AFFINITY_BY_PREFIX,
            wb_proxy.AFFINITY_MAX_MSGS,
            wb_proxy.AFFINITY_PAGE_SIZE,
            wb_proxy.MSGSTAT_SHARDS,
        ) = self._saved_globals
        self.tmp.cleanup()

    def test_01_independent_config_defaults_and_isolation(self):
        cfg = wb_codearts.load_config(self.dir)
        self.assertEqual(cfg["core_pool_size"], 10)
        self.assertEqual(cfg["core_max_sessions"], 3)
        self.assertEqual(cfg["core_session_ttl_minutes"], 30)
        self.assertEqual(cfg["reserve_credits"], 0.0)
        self.assertEqual(cfg["max_concurrent"], 1)

        wb_settings.set_core_pool_size(self.dir, 6)
        wb_settings.set_core_max_sessions(self.dir, 9)
        wb_settings.set_core_session_ttl_minutes(self.dir, 45)

        wb_codearts.save_config(self.dir, {
            "enabled": True,
            "max_concurrent": 3,
            "core_pool_size": 10,
            "core_max_sessions": 3,
            "core_session_ttl_minutes": 30,
            "reserve_credits": 50.0,
        })
        self.assertEqual(wb_settings.core_pool_size(self.dir), 6)
        self.assertEqual(wb_settings.core_max_sessions(self.dir), 9)
        self.assertEqual(wb_settings.core_session_ttl_minutes(self.dir), 45)
        ca_after = wb_codearts.load_config(self.dir)
        self.assertEqual(ca_after["core_pool_size"], 10)
        self.assertEqual(ca_after["core_max_sessions"], 3)
        self.assertEqual(ca_after["reserve_credits"], 50.0)

    def test_02_10x3_core_sticky_scale_out_and_lossless_shrink(self):
        wb_codearts.save_config(self.dir, {
            "enabled": True,
            "max_concurrent": 3,
            "core_pool_size": 10,
            "core_max_sessions": 3,
            "core_session_ttl_minutes": 30,
        })
        for idx in range(1, 13):
            _write_codearts_auth(self.dir, "hw-%02d" % idx)
        pool = wb_codearts.pool_for(self.dir, trigger_auto=False)
        for idx, acct in enumerate(sorted(pool.accounts, key=lambda a: a.uid), start=1):
            remain = float(1300 - idx * 100)  # hw-01=1200 .. hw-10=300, hw-11=200, hw-12=100
            acct.credits_cache = {"remain": remain, "fetched_at": time.time()}

        bound_uids = {}
        for s in range(30):
            sk = "sess-%02d" % s
            acct = pool.pick("GLM-5.2", session_key=sk)
            self.assertIsNotNone(acct)
            bound_uids[sk] = acct.uid
        self.assertEqual(len(set(bound_uids.values())), 10)
        self.assertNotIn("hw-11", set(bound_uids.values()))
        self.assertNotIn("hw-12", set(bound_uids.values()))

        # 复用阶段严格粘性命中
        for sk, expected_uid in bound_uids.items():
            self.assertEqual(pool.pick("GLM-5.2", session_key=sk).uid, expected_uid)

        # 第 31 个新会话触发高积分备用号 hw-11 (200 > 100) 弹性扩容
        extra = pool.pick("GLM-5.2", session_key="sess-31")
        self.assertEqual(extra.uid, "hw-11")
        status = pool.core_pool_status()
        self.assertEqual(status["promotions"], 1)
        self.assertEqual(len(status["models"]["default"]), 11)

        # 释放扩展槽上唯一主绑定会话后，尾端空闲无损缩容回到 10
        pool.demote_session("sess-31", "hw-11")
        again = pool.pick("GLM-5.2", session_key="sess-00")
        self.assertEqual(again.uid, bound_uids["sess-00"])
        self.assertEqual(len(pool.core_pool_status()["models"]["default"]), 10)

    def test_03_full_inflight_fallback_and_error_demote(self):
        wb_codearts.save_config(self.dir, {
            "enabled": True,
            "max_concurrent": 3,
            "core_pool_size": 10,
            "core_max_sessions": 1,
            "busy_wait_seconds": 0.2,
        })
        _write_codearts_auth(self.dir, "solo-1")
        pool = wb_codearts.pool_for(self.dir, trigger_auto=False)
        a1 = pool.pick("GLM-5.2", session_key="s1")
        self.assertEqual(a1.uid, "solo-1")
        # 即使唯一账号上 s1 已在飞不可驱逐，第 2 个新会话也必须降级复用而不是报不可用
        a2 = pool.pick("GLM-5.2", session_key="s2", inflight_keys={"s1"})
        self.assertEqual(a2.uid, "solo-1")

        # 加第 2 个号测试：已绑定健康号并发暂满时等待原号、真实上游错才 demote 换号
        _write_codearts_auth(self.dir, "solo-2")
        wb_codearts.invalidate_pool(self.dir)
        wb_codearts.save_config(self.dir, {"max_concurrent": 1, "core_max_sessions": 3})
        pool = wb_codearts.pool_for(self.dir, trigger_auto=False)
        a1 = pool.get("solo-1")
        a2 = pool.get("solo-2")
        a1.credits_cache = {"remain": 900.0, "fetched_at": time.time()}
        a2.credits_cache = {"remain": 500.0, "fetched_at": time.time()}

        picked = pool.pick("GLM-5.2", session_key="pinned-s1")
        self.assertEqual(picked.uid, "solo-1")
        self.assertTrue(pool.acquire(a1))
        # pinned-s1 的主号并发暂时打满，pick 返回 None 等原号释放，不漂移去 solo-2
        self.assertIsNone(pool.pick("GLM-5.2", session_key="pinned-s1"))
        pool.release(a1)

        calls = []
        orig_client = wb_codearts._client_chat
        orig_tok = wb_codearts._ensure_token
        orig_mods = wb_codearts.ensure_models
        try:
            wb_codearts._ensure_token = lambda a: None
            wb_codearts.ensure_models = lambda a, timeout=8.0: []

            def fake_chat(acct, body, session_key):
                calls.append(acct.uid)
                if acct.uid == "solo-1":
                    raise wb_codearts.CodeArtsUpstreamError("rate limited", status=429, code="429")
                return _make_sse_stream(acct, pool), "GLM-5.2"

            wb_codearts._client_chat = fake_chat
            stream, chosen, _ = wb_codearts.open_chat(
                wb_codearts.load_config(self.dir), {"model": "GLM-5.2"}, "pinned-s1")
            stream.close()
        finally:
            wb_codearts._client_chat = orig_client
            wb_codearts._ensure_token = orig_tok
            wb_codearts.ensure_models = orig_mods
        self.assertEqual(calls, ["solo-1", "solo-2"])
        self.assertEqual(chosen.uid, "solo-2")
        self.assertEqual(pool.affinity.get("pinned-s1"), "solo-2")

    def test_04_allowed_accounts_reserve_credits_and_cache_throttle(self):
        wb_codearts.save_config(self.dir, {
            "enabled": True,
            "max_concurrent": 3,
            "core_pool_size": 2,
            "core_max_sessions": 3,
            "reserve_credits": 100.0,
        })
        for uid in ("c1", "c2", "c3", "c4"):
            _write_codearts_auth(self.dir, uid)
        pool = wb_codearts.pool_for(self.dir, trigger_auto=False)
        remains = {"c1": 800.0, "c2": 600.0, "c3": 50.0, "c4": 400.0}
        for uid, rem in remains.items():
            acct = pool.get(uid)
            acct.credits_cache = {"remain": rem, "fetched_at": time.time()}

        # c3 <= reserve_credits(100) 被排除；核心池固定 c1, c2
        p1 = pool.pick("GLM-5.2", session_key="global-s1")
        self.assertIn(p1.uid, {"c1", "c2"})

        # 白名单与核心无交集时穿透至 c4（跳过低于预留积分的 c3）
        pen = pool.pick("GLM-5.2", session_key="scoped-s1", allowed_accounts={"c3", "c4"})
        self.assertEqual(pen.uid, "c4")
        # 仍保持全局共享核心基座未分裂
        self.assertEqual(len(pool.core_pool_status()["models"]["default"]), 2)

        # credits_cache 落盘节流（变化 <10 且未超 300s 不重写 state.json）与重启保留
        acct1 = pool.get("c1")
        pool.maybe_persist_credits(acct1, force=True)
        mtime1 = os.path.getmtime(pool.state_file)
        acct1.credits_cache = {"remain": 798.5, "fetched_at": time.time()}
        pool.maybe_persist_credits(acct1, force=False)
        self.assertTrue(pool._credits_dirty)
        self.assertEqual(os.path.getmtime(pool.state_file), mtime1)
        pool.flush_dirty_credits()

        wb_codearts.invalidate_pool(self.dir)
        reloaded = wb_codearts.pool_for(self.dir, trigger_auto=False)
        self.assertAlmostEqual(reloaded.get("c1").known_remain(), 798.5, places=1)
        self.assertIsNone(reloaded.get("c1").info)

    def test_05_three_protocols_prefix_affinity_turn2_and_long_conv(self):
        wb_codearts.save_config(self.dir, {
            "enabled": True,
            "max_concurrent": 3,
            "core_pool_size": 2,
            "core_max_sessions": 3,
        })
        _write_codearts_auth(self.dir, "p1")
        _write_codearts_auth(self.dir, "p2")
        ca_pool = wb_codearts.pool_for(self.dir, trigger_auto=False)
        ca_pool.get("p1").credits_cache = {"remain": 900.0, "fetched_at": time.time()}
        ca_pool.get("p2").credits_cache = {"remain": 800.0, "fetched_at": time.time()}

        wb_proxy.ACCOUNTS_DIR = self.dir
        wb_proxy.CURRENT_REALM = "codearts"
        wb_proxy.AFFINITY_BY_PREFIX = True
        wb_proxy.AFFINITY_MAX_MSGS = 400
        wb_proxy.AFFINITY_PAGE_SIZE = 0  # 验证不受 PAGE_SIZE=0 影响

        handler = wb_proxy.Handler.__new__(wb_proxy.Handler)
        handler.headers = {}
        handler._key_allowed_accounts = lambda: None
        handler._key_id = lambda: None

        orig_client = wb_codearts._client_chat
        orig_tok = wb_codearts._ensure_token
        orig_mods = wb_codearts.ensure_models
        try:
            wb_codearts._ensure_token = lambda a: None
            wb_codearts.ensure_models = lambda a, timeout=8.0: []
            wb_codearts._client_chat = (
                lambda acct, body, sk: (_make_sse_stream(acct, ca_pool), "GLM-5.2")
            )

            # 1) Chat Completions Turn1 -> Turn2 -> 420 msgs
            t1_chat = {"model": "GLM-5.2", "messages": [
                {"role": "system", "content": "sys"},
                {"role": "user", "content": "topic A"},
            ]}
            t2_chat = {"model": "GLM-5.2", "messages": [
                {"role": "system", "content": "sys"},
                {"role": "user", "content": "topic A"},
                {"role": "assistant", "content": "reply A"},
                {"role": "user", "content": "follow up A"},
            ]}
            s1, a1, _, k1 = handler._open_codearts_chat(t1_chat, None)
            s1.close()
            s2, a2, _, k2 = handler._open_codearts_chat(t2_chat, None)
            s2.close()
            self.assertEqual(a1.uid, a2.uid)
            self.assertNotEqual(k1, k2)

            long_msgs = list(t2_chat["messages"])
            for i in range(420):
                long_msgs.append({"role": "user" if i % 2 == 0 else "assistant", "content": "m-%d" % i})
            sl, al, _, kl = handler._open_codearts_chat({"model": "GLM-5.2", "messages": long_msgs}, None)
            sl.close()
            self.assertEqual(kl, k2)
            self.assertEqual(al.uid, a1.uid)

            # 2) Responses API Turn1 -> Turn2
            r1 = wb_proxy.responses_to_chat({"model": "GLM-5.2", "instructions": "inst", "input": "topic R"})
            r2 = wb_proxy.responses_to_chat({"model": "GLM-5.2", "instructions": "inst", "input": [
                {"role": "user", "content": "topic R"},
                {"role": "assistant", "content": "ans R"},
                {"role": "user", "content": "next R"},
            ]})
            sr1, ar1, _, kr1 = handler._open_codearts_chat(r1, None)
            sr1.close()
            sr2, ar2, _, kr2 = handler._open_codearts_chat(r2, None)
            sr2.close()
            self.assertEqual(ar1.uid, ar2.uid)
            self.assertTrue(kr1 and kr2)

            # 3) Anthropic Messages API Turn1 -> Turn2
            m1 = wb_proxy.messages_to_chat({"model": "GLM-5.2", "system": "sysM", "messages": [
                {"role": "user", "content": [{"type": "text", "text": "topic M"}]},
            ]})
            m2 = wb_proxy.messages_to_chat({"model": "GLM-5.2", "system": "sysM", "messages": [
                {"role": "user", "content": [{"type": "text", "text": "topic M"}]},
                {"role": "assistant", "content": [{"type": "text", "text": "ans M"}]},
                {"role": "user", "content": [{"type": "text", "text": "next M"}]},
            ]})
            sm1, am1, _, km1 = handler._open_codearts_chat(m1, None)
            sm1.close()
            sm2, am2, _, km2 = handler._open_codearts_chat(m2, None)
            sm2.close()
            self.assertEqual(am1.uid, am2.uid)
            self.assertTrue(km1 and km2)
        finally:
            wb_codearts._client_chat = orig_client
            wb_codearts._ensure_token = orig_tok
            wb_codearts.ensure_models = orig_mods

    def test_06_derive_chat_id_multimodal_and_canonical_model_key(self):
        wb_codearts.save_config(self.dir, {"enabled": True, "core_pool_size": 2, "core_max_sessions": 3})
        _write_codearts_auth(self.dir, "m1")
        _write_codearts_auth(self.dir, "m2")
        pool = wb_codearts.pool_for(self.dir, trigger_auto=False)

        msgs = [{"role": "user", "content": [{"type": "text", "text": "stable-block"}]}]
        cid1 = wb_codearts._derive_chat_id(None, msgs)
        cid2 = wb_codearts._derive_chat_id(None, msgs)
        self.assertEqual(cid1, cid2)

        pool.pick("snap-chat", session_key="alias-1")
        pool.pick("GLM-5.2", session_key="alias-2")
        self.assertEqual(list(pool.core_pool_status()["models"].keys()), ["default"])

    def test_07_redis_state_sync_joint_persistence_and_rollback(self):
        wb_codearts.save_config(self.dir, {"enabled": True, "core_pool_size": 2, "core_max_sessions": 3})
        _write_codearts_auth(self.dir, "r1")
        _write_codearts_auth(self.dir, "r2")
        ca_pool = wb_codearts.pool_for(self.dir, trigger_auto=False)
        wb_pool = wb_accounts.AccountPool(self.dir)
        wb_pool._core_size = 2
        wb_pool._core_slots = {("intl", "", ""): ["wb-1"]}
        wb_pool.affinity.bind("wb-sess", "wb-1")

        ca_pool.pick("GLM-5.2", session_key="ca-sess")

        fake_client = _FakeRedisClient()
        sync = wb_redis_state.RedisStateSync(
            "redis://127.0.0.1:6379/0", "wb:core_state:test", wb_pool,
            client=fake_client,
            extra_pools={"codearts": lambda: wb_codearts.pool_for(self.dir, trigger_auto=False)},
        )
        self.assertTrue(sync.flush(force=False))
        saved = json.loads(fake_client.store["wb:core_state:test"].decode("utf-8"))
        self.assertIn("wb-sess", saved["bindings"])
        self.assertIn("codearts", saved["extra_pools"])
        self.assertIn("ca-sess", saved["extra_pools"]["codearts"]["bindings"])

        # 单侧失败写入 -> 双侧都标脏以便下次重试
        fake_client.fail_set = True
        ca_pool.mark_core_state_dirty()
        self.assertFalse(sync.flush(force=False))
        self.assertIsNotNone(wb_pool.export_core_state(force=False))
        self.assertIsNotNone(ca_pool.export_core_state(force=False))

        # 重建池并恢复
        fake_client.fail_set = False
        wb_codearts.invalidate_pool(self.dir)
        wb_pool_new = wb_accounts.AccountPool(self.dir)
        sync2 = wb_redis_state.RedisStateSync(
            "redis://127.0.0.1:6379/0", "wb:core_state:test", wb_pool_new,
            client=fake_client,
            extra_pools={"codearts": lambda: wb_codearts.pool_for(self.dir, trigger_auto=False)},
        )
        res = sync2.restore()
        self.assertEqual(res["extra_pools"]["codearts"]["restored_bindings"], 1)
        ca_reloaded = wb_codearts.pool_for(self.dir, trigger_auto=False)
        self.assertIn(ca_reloaded.affinity.get("ca-sess"), {"r1", "r2"})

    def test_08_stream_close_idempotent_with_max_concurrent_3(self):
        wb_codearts.save_config(self.dir, {"enabled": True, "max_concurrent": 3})
        _write_codearts_auth(self.dir, "mc-1")
        pool = wb_codearts.pool_for(self.dir, trigger_auto=False)
        acct = pool.get("mc-1")
        s1 = _make_sse_stream(acct, pool, "a")
        s2 = _make_sse_stream(acct, pool, "b")
        self.assertTrue(pool.acquire(acct))
        self.assertTrue(pool.acquire(acct))
        self.assertEqual(acct.active_concurrent, 2)
        # 模拟外层 with upstream + 内部 finally 两次关闭 s1：计数只能减 1
        with s1:
            s1.close()
        self.assertEqual(acct.active_concurrent, 1)
        s2.close()
        self.assertEqual(acct.active_concurrent, 0)

    def test_09_concurrent_pick_and_acquire_zero_busy_wait_fallback(self):
        wb_codearts.save_config(self.dir, {
            "enabled": True,
            "max_concurrent": 1,
            "busy_wait_seconds": 0.0,
            "core_pool_size": 2,
            "core_max_sessions": 3,
        })
        _write_codearts_auth(self.dir, "z1")
        _write_codearts_auth(self.dir, "z2")
        pool = wb_codearts.pool_for(self.dir, trigger_auto=False)
        pool.get("z1").credits_cache = {"remain": 900.0, "fetched_at": time.time()}
        pool.get("z2").credits_cache = {"remain": 800.0, "fetched_at": time.time()}

        orig_client = wb_codearts._client_chat
        orig_tok = wb_codearts._ensure_token
        orig_mods = wb_codearts.ensure_models
        try:
            wb_codearts._ensure_token = lambda a: None
            wb_codearts.ensure_models = lambda a, timeout=8.0: []
            wb_codearts._client_chat = (
                lambda acct, body, sk: (_make_sse_stream(acct, pool), "GLM-5.2")
            )
            cfg = wb_codearts.load_config(self.dir)
            s1, a1, _ = wb_codearts.open_chat(cfg, {"model": "GLM-5.2"}, "new-z1")
            try:
                # busy_wait_seconds=0 下，第二个新会话绝不会误绑或死等忙碌号 z1，直接落到空闲核心 z2
                s2, a2, _ = wb_codearts.open_chat(cfg, {"model": "GLM-5.2"}, "new-z2")
                self.assertEqual(a1.uid, "z1")
                self.assertEqual(a2.uid, "z2")
                self.assertEqual(pool.affinity.get("new-z1"), "z1")
                self.assertEqual(pool.affinity.get("new-z2"), "z2")
                s2.close()
            finally:
                s1.close()
        finally:
            wb_codearts._client_chat = orig_client
            wb_codearts._ensure_token = orig_tok
            wb_codearts.ensure_models = orig_mods

    def test_10_no_system_message_turn2_prebind_migration(self):
        wb_codearts.save_config(self.dir, {
            "enabled": True,
            "max_concurrent": 3,
            "core_pool_size": 2,
            "core_max_sessions": 3,
        })
        _write_codearts_auth(self.dir, "ns1")
        _write_codearts_auth(self.dir, "ns2")
        ca_pool = wb_codearts.pool_for(self.dir, trigger_auto=False)
        wb_proxy.ACCOUNTS_DIR = self.dir
        wb_proxy.AFFINITY_BY_PREFIX = True
        handler = wb_proxy.Handler.__new__(wb_proxy.Handler)
        handler.headers = {}
        handler._key_allowed_accounts = lambda: None
        handler._key_id = lambda: None

        orig_client = wb_codearts._client_chat
        orig_tok = wb_codearts._ensure_token
        orig_mods = wb_codearts.ensure_models
        try:
            wb_codearts._ensure_token = lambda a: None
            wb_codearts.ensure_models = lambda a, timeout=8.0: []
            wb_codearts._client_chat = (
                lambda acct, body, sk: (_make_sse_stream(acct, ca_pool), "GLM-5.2")
            )
            t1 = {"model": "GLM-5.2", "messages": [{"role": "user", "content": "no sys hello"}]}
            t2 = {"model": "GLM-5.2", "messages": [
                {"role": "user", "content": "no sys hello"},
                {"role": "assistant", "content": "hi"},
                {"role": "user", "content": "follow up"},
            ]}
            s1, a1, _, k1 = handler._open_codearts_chat(t1, None)
            s1.close()
            s2, a2, _, k2 = handler._open_codearts_chat(t2, None)
            s2.close()
            self.assertEqual(a1.uid, a2.uid)
            self.assertNotEqual(k1, k2)
        finally:
            wb_codearts._client_chat = orig_client
            wb_codearts._ensure_token = orig_tok
            wb_codearts.ensure_models = orig_mods

    def test_11_v3_cursor_balance_bounded_draining_rotate_and_killswitch(self):
        wb_codearts.save_config(self.dir, {
            "enabled": True,
            "max_concurrent": 3,
            "core_pool_size": 3,
            "core_max_sessions": 3,
        })
        for uid, rem in (("ca-1", 4000.0), ("ca-2", 4000.0), ("ca-3", 4000.0), ("ca-4", 100.0)):
            _write_codearts_auth(self.dir, uid)
        pool = wb_codearts.pool_for(self.dir, trigger_auto=False)
        for uid, rem in (("ca-1", 4000.0), ("ca-2", 4000.0), ("ca-3", 4000.0), ("ca-4", 100.0)):
            pool.get(uid).credits_cache = {"remain": rem, "fetched_at": time.time()}

        # Cursor distributes single-turn expired batches across ca-1..ca-3 instead of pinning index 0
        chosen_seq = []
        for idx in range(3):
            acct = pool.pick("GLM-5.2", session_key="turn-%d" % idx)
            chosen_seq.append(acct.uid)
            pool.demote_session("turn-%d" % idx, acct.uid)
        self.assertEqual(len(set(chosen_seq)), 3)

        # Pin ca-1 with an active multi-turn conversation, drop ca-1 way below ca-4 -> ca-1 drains first
        pin_ca1 = pool.pick("GLM-5.2", session_key="long-ca1")
        self.assertEqual(pin_ca1.uid, "ca-1")
        pool.get("ca-1").credits_cache = {"remain": 200.0, "fetched_at": time.time()}
        pool.get("ca-4").credits_cache = {"remain": 4200.0, "fetched_at": time.time()}

        # With WB_CORE_IDLE_ROTATE=0 killswitch, ca-1 does NOT drain or swap
        with unittest.mock.patch.dict(os.environ, {"WB_CORE_IDLE_ROTATE": "0"}):
            self.assertEqual(pool.pick("GLM-5.2", session_key="ks-1").uid, "ca-2")
            self.assertEqual(pool.core_pool_status()["draining_uids"], [])

        # Re-enable rotation: ca-1 drains, refuses new msgstat/sessions, keeps long-ca1, swaps out when idle
        self.assertEqual(pool.pick("GLM-5.2", session_key="long-ca1").uid, "ca-1")
        self.assertIn("ca-1", pool.core_pool_status()["draining_uids"])
        pool.affinity.bind("msgstat-ca-1", "ca-1")
        migrated = pool.pick("GLM-5.2", session_key="msgstat-ca-1")
        self.assertNotEqual(migrated.uid, "ca-1")

        # Simulate active concurrent inflight on ca-1 -> stays until both session and inflight clear
        self.assertTrue(pool.acquire(pool.get("ca-1")))
        pool.demote_session("long-ca1", "ca-1")
        pool.pick("GLM-5.2", session_key="check-busy")
        self.assertIn("ca-1", [e["uid"] for e in pool.core_pool_status()["models"]["default"]])
        pool.release(pool.get("ca-1"))

        pool.pick("GLM-5.2", session_key="check-rotate")
        final_uids = {e["uid"] for e in pool.core_pool_status()["models"]["default"]}
        self.assertIn("ca-4", final_uids)
        self.assertNotIn("ca-1", final_uids)

        # Legacy multi-model Redis state merges cleanly into ("codearts", "", "")
        pool._core_slots.clear()
        pool.affinity.bindings.clear()
        res = pool.restore_core_state({
            "version": 1,
            "core_slots": [
                [["codearts", "", "glm-5.2"], ["ca-2", "ca-3"]],
                [["codearts", "", "qwen"], ["ca-4", "ca-1"]],
            ],
            "bindings": {"b-ca1": [["ca-1", time.time() + 1000]]},
        })
        self.assertEqual(res["restored_slots"], 1)
        self.assertEqual(len(pool._core_slots[("codearts", "", "")]), 3)
        self.assertIn("ca-1", pool._core_slots[("codearts", "", "")])

        # Busy concurrency on core account with session headroom queues instead of scaling out
        wb_codearts.save_config(self.dir, {
            "enabled": True,
            "max_concurrent": 1,
            "core_pool_size": 1,
            "core_max_sessions": 3,
        })
        ca_busy_dir = tempfile.mkdtemp(prefix="ca_busy_guard_")
        try:
            wb_codearts.save_config(ca_busy_dir, {
                "enabled": True,
                "max_concurrent": 1,
                "core_pool_size": 1,
                "core_max_sessions": 3,
            })
            _write_codearts_auth(ca_busy_dir, "cb1")
            _write_codearts_auth(ca_busy_dir, "cb2")
            bpool = wb_codearts.pool_for(ca_busy_dir, trigger_auto=False)
            bpool.get("cb1").credits_cache = {"remain": 2000.0, "fetched_at": time.time()}
            bpool.get("cb2").credits_cache = {"remain": 1500.0, "fetched_at": time.time()}
            a_hold, busy0 = bpool.pick_and_acquire("GLM-5.2", session_key="b-sess-1")
            self.assertEqual(a_hold.uid, "cb1")
            self.assertFalse(busy0)
            a_wait, busy1 = bpool.pick_and_acquire("GLM-5.2", session_key="b-sess-2")
            self.assertIsNone(a_wait)
            self.assertTrue(busy1)
            self.assertEqual(len(bpool.core_pool_status()["models"]["default"]), 1)
            bpool.release(a_hold)

            # _plan_and_commit_core demotes orphan real_uid binding if try_acquire rejects real_acct
            orig_acq = bpool.affinity.acquire_core_slot
            def mismatch_acq(sk, cands, **kw):
                bpool.affinity.bind(sk, "cb2")
                return "cb2", None
            bpool.affinity.acquire_core_slot = mismatch_acq
            try:
                res_acct, _ev = bpool._plan_and_commit_core(
                    [bpool.get("cb1"), bpool.get("cb2")], "mm-key", 3, (),
                    time.time(), False, lambda a: a.uid == "cb1", lambda _a: None)
                self.assertIsNone(res_acct)
                self.assertIsNone(bpool.affinity.peek("mm-key"))
            finally:
                bpool.affinity.acquire_core_slot = orig_acq
        finally:
            wb_codearts.invalidate_pool(ca_busy_dir)
            shutil.rmtree(ca_busy_dir, ignore_errors=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)

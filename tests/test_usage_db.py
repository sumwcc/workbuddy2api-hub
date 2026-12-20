#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Main-flow unit & integration tests for wb_usage_db SQLite WAL storage."""
import json
import os
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

HUB_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HUB_ROOT not in sys.path:
    sys.path.insert(0, HUB_ROOT)

import wb_proxy
import wb_usage_db


class TestUsageDb(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.mkdtemp(prefix="wb_usage_db_test_")
        self.usage_log = os.path.join(self.tmpdir, "usage.jsonl")
        self.db_path = wb_usage_db.db_path_for_usage_log(self.usage_log)

    def tearDown(self):
        wb_usage_db.close_all()
        for name in os.listdir(self.tmpdir):
            try:
                os.unlink(os.path.join(self.tmpdir, name))
            except OSError:
                pass
        try:
            os.rmdir(self.tmpdir)
        except OSError:
            pass

    def test_insert_and_lossless_roundtrip_usage_and_error_rows(self):
        store = wb_usage_db.store_for(self.db_path)
        now = time.time()
        ok_row = {
            "at": now - 10,
            "iso": "2026-12-05T15:00:00",
            "realm": "mistral",
            "model": "deepseek-v4-1-flash-1017",
            "requested_model": "deepseek-v4.1-flash",
            "account": "ms_abc123",
            "key": "k-prod",
            "outcome": "completed",
            "kind": "chat",
            "stream": True,
            "elapsed_ms": 1234.5,
            "ttft_ms": 456.0,
            "gen_ms": 778.5,
            "prompt_tokens": 1000,
            "completion_tokens": 250,
            "reasoning_tokens": 80,
            "cached_tokens": 600,
            "total_tokens": 1250,
            "credit": 0.0,
            "tokens_per_sec": 321.1,
            "cache_hit_pct": 60.0,
            "reasoning_effort": "high",
            "request_id": "req-abc-001",
            "upstream_request_id": "up-xyz-999",
            "cost_policy": "mistral:unpriced",
            "proxy_slot": "slot-1",
            "proxy_exit": "1.2.3.4",
            "custom_extra": "kept-via-extra-json",
        }
        err_row = {
            "at": now,
            "iso": "2026-12-05T15:00:10",
            "realm": "mistral",
            "model": "deepseek-v4-1-flash-1017",
            "error": True,
            "outcome": "failed",
            "status": 502,
            "message": "timeout after 45s",
            "elapsed_ms": 45012,
            "key": "k-prod",
            "request_id": "req-err-002",
        }
        self.assertTrue(store.insert_row(ok_row))
        self.assertTrue(store.insert_row(err_row))

        # Verify WAL mode is active
        check_conn = sqlite3.connect(self.db_path)
        try:
            mode = check_conn.execute("PRAGMA journal_mode").fetchone()[0]
        finally:
            check_conn.close()
        self.assertEqual(str(mode).lower(), "wal")

        rows, total, page, total_pages = store.query_recent(limit=10, realm="mistral", page=1)
        self.assertEqual((total, page, total_pages), (2, 1, 1))
        # Newest first: err_row then ok_row
        r_err, r_ok = rows[0], rows[1]
        self.assertTrue(r_err["error"])
        self.assertEqual(r_err["status"], 502)
        self.assertEqual(r_err["message"], "timeout after 45s")
        self.assertNotIn("prompt_tokens", r_err)
        self.assertNotIn("stream", r_err)

        self.assertEqual(r_ok["requested_model"], "deepseek-v4.1-flash")
        self.assertEqual(r_ok["cached_tokens"], 600)
        self.assertEqual(r_ok["reasoning_effort"], "high")
        self.assertEqual(r_ok["upstream_request_id"], "up-xyz-999")
        self.assertEqual(r_ok["custom_extra"], "kept-via-extra-json")
        self.assertTrue(r_ok["stream"])

    def test_pagination_and_multidim_filters_including_req_id_and_failed_bucket(self):
        store = wb_usage_db.store_for(self.db_path)
        base_at = time.time() - 100
        samples = [
            {"at": base_at + 1, "iso": "2026-12-05T15:01:01", "realm": "mistral", "model": "deepseek-v4-1-flash-1017", "account": "u1", "key": "k1", "outcome": "completed", "request_id": "req-100_alpha"},
            {"at": base_at + 2, "iso": "2026-12-05T15:01:02", "realm": "mistral", "model": "zai-glm-5-3", "account": "u1", "key": "k1", "outcome": "client_aborted", "error": True, "request_id": "req-200"},
            {"at": base_at + 3, "iso": "2026-12-05T15:01:03", "realm": "mistral", "model": "deepseek-v4-1-flash-1017", "account": "u2", "key": "k2", "outcome": "upstream_aborted", "error": True, "upstream_request_id": "UP-300-BETA"},
            {"at": base_at + 4, "iso": "2026-12-05T15:01:04", "realm": "mistral", "model": "deepseek-v4-1-flash-1017", "account": "u2", "key": "k1", "outcome": "failed", "error": True, "request_id": "req-400%pct"},
            {"at": base_at + 5, "iso": "2026-12-05T15:01:05", "realm": "cn", "model": "deepseek-v4-1-flash-1017", "account": "cn1", "key": "k1", "outcome": "completed", "request_id": "req-cn-500"},
        ]
        for row in samples:
            store.insert_row(row)

        # Realm isolation & pagination
        p1, total, page, tp = store.query_recent(limit=2, realm="mistral", page=1)
        self.assertEqual((total, page, tp, len(p1)), (4, 1, 2, 2))
        self.assertEqual(p1[0]["request_id"], "req-400%pct")
        p2, _, page2, _ = store.query_recent(limit=2, realm="mistral", page=2)
        self.assertEqual(page2, 2)
        self.assertEqual(p2[-1]["request_id"], "req-100_alpha")

        # Global ("all") includes cn row
        self.assertEqual(store.count_rows(realm="all"), 5)
        self.assertEqual(store.count_rows(realm="mistral"), 4)

        # outcome="failed" matches failed + client_aborted + upstream_aborted (not completed)
        f_rows, f_total, _, _ = store.query_recent(limit=10, realm="mistral", outcome="failed")
        self.assertEqual(f_total, 3)
        self.assertEqual({r["outcome"] for r in f_rows}, {"failed", "client_aborted", "upstream_aborted"})

        # Exact outcome="client_aborted"
        ca_rows, ca_total, _, _ = store.query_recent(limit=10, realm="mistral", outcome="client_aborted")
        self.assertEqual(ca_total, 1)
        self.assertEqual(ca_rows[0]["request_id"], "req-200")

        # req_id matches both request_id and upstream_request_id (case-insensitive) and escapes LIKE wildcards
        up_rows, up_total, _, _ = store.query_recent(limit=10, realm="mistral", req_id="beta")
        self.assertEqual(up_total, 1)
        self.assertEqual(up_rows[0]["upstream_request_id"], "UP-300-BETA")

        pct_rows, pct_total, _, _ = store.query_recent(limit=10, realm="mistral", req_id="%pct")
        self.assertEqual(pct_total, 1)
        self.assertEqual(pct_rows[0]["request_id"], "req-400%pct")

        # Combined account + model + key filter
        comb, comb_total, _, _ = store.query_recent(
            limit=10, realm="mistral", account="u1", model="deepseek-v4-1-flash-1017", key="k1"
        )
        self.assertEqual(comb_total, 1)
        self.assertEqual(comb[0]["request_id"], "req-100_alpha")

    def test_prune_older_than_and_revision_token(self):
        store = wb_usage_db.store_for(self.db_path)
        now = time.time()
        store.insert_row({"at": now - 40 * 86400, "iso": "2026-10-20T00:00:00", "realm": "mistral", "model": "m1"})
        store.insert_row({"at": now - 35 * 86400, "iso": "2026-10-25T00:00:00", "realm": "mistral", "model": "m1"})
        store.insert_row({"at": now - 60, "iso": "2026-12-05T15:00:00", "realm": "mistral", "model": "m1"})

        tok_before = store.revision_token()
        deleted = store.prune_older_than(days=30)
        self.assertEqual(deleted, 2)
        self.assertEqual(store.count_rows(realm="mistral"), 1)
        self.assertNotEqual(store.revision_token(), tok_before)

    def test_concurrent_writes_and_reads_wal_safety(self):
        store = wb_usage_db.store_for(self.db_path)
        store.ensure_initialized()
        errors = []

        def writer(tid):
            try:
                for i in range(25):
                    ok = store.insert_row({
                        "at": time.time(),
                        "iso": "2026-12-05T15:10:00",
                        "realm": "mistral",
                        "model": "deepseek-v4-1-flash-1017",
                        "account": f"acct_{tid}",
                        "request_id": f"req-{tid}-{i}",
                        "total_tokens": 100 + i,
                    })
                    if not ok:
                        errors.append(f"write failed {tid}-{i}")
            except Exception as exc:
                errors.append(repr(exc))

        def reader():
            try:
                for p in range(1, 12):
                    store.query_recent(limit=10, realm="mistral", page=p)
            except Exception as exc:
                errors.append(repr(exc))

        threads = [threading.Thread(target=writer, args=(t,)) for t in range(8)]
        threads += [threading.Thread(target=reader) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=15)

        self.assertEqual(errors, [])
        self.assertEqual(store.count_rows(realm="mistral"), 200)

    def test_proxy_dual_write_recent_count_versioned_cache_and_fallback(self):
        old_log = wb_proxy.USAGE_LOG
        old_dir = wb_proxy.USAGE_DIR
        wb_proxy.USAGE_DIR = self.tmpdir
        wb_proxy.USAGE_LOG = self.usage_log
        try:
            # 1. Legacy compatibility: when only usage.jsonl exists (no usage.db), fall back to jsonl
            with open(self.usage_log, "w", encoding="utf-8") as fh:
                fh.write(json.dumps({
                    "at": time.time() - 5, "iso": "2026-12-05T15:00:00",
                    "realm": "mistral", "model": "deepseek-v4-1-flash-1017",
                    "outcome": "completed", "elapsed_ms": 100, "key": "",
                }) + "\n")
            res_legacy = wb_proxy.recent_usage(limit=10, realm="mistral", page=1)
            self.assertEqual(res_legacy["storage"], "jsonl")
            self.assertEqual(res_legacy["total"], 1)

            # 2. Once usage.db is initialized (as _bootstrap_runtime does), writes & reads use sqlite
            wb_usage_db.ensure_initialized(self.usage_log)
            wb_proxy.record_usage(
                "deepseek-v4-1-flash-1017",
                {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
                stream=True, elapsed_ms=300, ttft_ms=120, realm="mistral",
                account="ms_1", request_id="req-live-1",
            )
            wb_proxy.record_error(
                "deepseek-v4-1-flash-1017", 502, "upstream timeout",
                elapsed_ms=45000, realm="mistral", request_id="req-live-2",
            )
            self.assertTrue(os.path.isfile(self.db_path))

            res_sql = wb_proxy.recent_usage(limit=10, realm="mistral", page=1)
            self.assertEqual(res_sql["storage"], "sqlite")
            self.assertEqual(res_sql["db_file"], self.db_path)
            self.assertEqual(res_sql["total"], 2)
            self.assertTrue(res_sql["total_exact"])
            self.assertEqual(wb_proxy.count_usage_rows("mistral"), 2)

            # 3. _versioned_recent_reply detects new writes immediately
            qkey = (10, "mistral", 1, None, None, None, None, None)
            v1 = wb_proxy._versioned_recent_reply(qkey, None)
            self.assertEqual(v1["total"], 2)
            v1_same = wb_proxy._versioned_recent_reply(qkey, v1["revision"])
            self.assertTrue(v1_same.get("unchanged"))

            wb_proxy.record_usage(
                "deepseek-v4-1-flash-1017",
                {"prompt_tokens": 20, "completion_tokens": 10, "total_tokens": 30},
                stream=True, elapsed_ms=200, ttft_ms=80, realm="mistral",
                account="ms_1", request_id="req-live-3",
            )
            v2 = wb_proxy._versioned_recent_reply(qkey, v1["revision"])
            self.assertFalse(v2.get("unchanged"))
            self.assertEqual(v2["total"], 3)

            # 4. WB_USAGE_SQLITE=0 emergency fallback reads/writes jsonl cleanly
            with mock.patch.dict(os.environ, {"WB_USAGE_SQLITE": "0"}):
                res_off = wb_proxy.recent_usage(limit=10, realm="mistral", page=1)
                self.assertEqual(res_off["storage"], "jsonl")
                # Stage 2 stopped writing JSONL when SQLite is active, so JSONL still has only the 1 pre-seeded row
                self.assertEqual(res_off["total"], 1)
                wb_proxy.record_usage(
                    "deepseek-v4-1-flash-1017",
                    {"prompt_tokens": 5, "completion_tokens": 5, "total_tokens": 10},
                    stream=True, elapsed_ms=100, realm="mistral", account="ms_1",
                )
                res_off2 = wb_proxy.recent_usage(limit=10, realm="mistral", page=1)
                self.assertEqual(res_off2["total"], 2)
        finally:
            wb_proxy.USAGE_LOG = old_log
            wb_proxy.USAGE_DIR = old_dir

    def test_stage2_single_write_sqlite_daily_and_by_account(self):
        old_log = wb_proxy.USAGE_LOG
        old_dir = wb_proxy.USAGE_DIR
        wb_proxy.USAGE_DIR = self.tmpdir
        wb_proxy.USAGE_LOG = self.usage_log
        try:
            wb_usage_db.ensure_initialized(self.usage_log)
            # Write directly through record_usage / record_error: must NOT create usage.jsonl
            wb_proxy.record_usage(
                "deepseek-v4-1-flash-1017",
                {"prompt_tokens": 100, "completion_tokens": 50, "total_tokens": 150, "credit": 1.25},
                stream=True, elapsed_ms=800, ttft_ms=200, gen_ms=600,
                realm="mistral", account="ms_a1", key="k-main", request_id="s2-1",
            )
            wb_proxy.record_usage(
                "zai-glm-5-3",
                {"prompt_tokens": 40, "completion_tokens": 10, "total_tokens": 50, "credit": 0.5},
                stream=False, elapsed_ms=400, ttft_ms=350, gen_ms=50,
                realm="mistral", account="ms_a1", key="k-main", request_id="s2-2",
            )
            # Client abort must be excluded from daily guard totals
            wb_proxy.record_error(
                "deepseek-v4-1-flash-1017", 499, "client closed",
                elapsed_ms=500, account="ms_a1", usage={"total_tokens": 999, "credit": 9.0},
                outcome="client_aborted", key="k-main", realm="mistral",
            )
            # Yesterday row must be excluded from daily_usage_stats
            wb_usage_db.insert_row(self.usage_log, {
                "at": time.time() - 2 * 86400, "iso": "2026-12-03T10:00:00",
                "realm": "mistral", "model": "deepseek-v4-1-flash-1017",
                "account": "ms_a1", "key": "k-main", "outcome": "completed",
                "total_tokens": 5000, "credit": 10.0,
            })

            self.assertFalse(os.path.exists(self.usage_log))

            daily = wb_proxy.daily_usage_stats(ttl=0)
            self.assertEqual(daily["tokens"]["ms_a1"], 200)
            self.assertAlmostEqual(daily["credits"]["ms_a1"], 1.75, places=4)
            self.assertEqual(daily["models"]["ms_a1"]["deepseek-v4-1-flash-1017"], 150)
            self.assertEqual(daily["keytokens"]["k-main"], 200)

            by_acct = wb_proxy.usage_by_account(ttl=0)
            self.assertEqual(len(by_acct), 1)
            self.assertEqual(by_acct[0]["account"], "ms_a1")
            self.assertEqual(by_acct[0]["requests"], 3)
            self.assertEqual(by_acct[0]["total_tokens"], 5200)
            self.assertAlmostEqual(by_acct[0]["credit"], 11.75, places=4)
            self.assertEqual(by_acct[0]["models"][0], ("deepseek-v4-1-flash-1017", 2))
        finally:
            wb_proxy.USAGE_LOG = old_log
            wb_proxy.USAGE_DIR = old_dir

    def test_stage2_perf_stats_and_timeseries_from_sqlite(self):
        old_log = wb_proxy.USAGE_LOG
        old_dir = wb_proxy.USAGE_DIR
        wb_proxy.USAGE_DIR = self.tmpdir
        wb_proxy.USAGE_LOG = self.usage_log
        try:
            wb_usage_db.ensure_initialized(self.usage_log)
            now = time.time()
            for idx, (ttft, gen, wall, cred) in enumerate(((100, 400, 500, 1.5), (300, 700, 1000, 2.5))):
                wb_usage_db.insert_row(self.usage_log, {
                    "at": now - 60 + idx, "iso": "2026-12-05T15:00:00",
                    "realm": "mistral", "model": "deepseek-v4-1-flash-1017",
                    "account": "ms_p1", "key": "k1", "outcome": "completed",
                    "ttft_ms": ttft, "gen_ms": gen, "elapsed_ms": wall,
                    "tokens_per_sec": 100.0 + idx * 50.0, "cache_hit_pct": 50.0,
                    "prompt_tokens": 100, "completion_tokens": 50,
                    "cached_tokens": 50, "total_tokens": 150, "credit": cred,
                })
            wb_usage_db.insert_row(self.usage_log, {
                "at": now - 10, "iso": "2026-12-05T15:01:00",
                "realm": "mistral", "model": "deepseek-v4-1-flash-1017",
                "account": "ms_p1", "key": "k1", "outcome": "failed",
                "error": True, "status": 502, "elapsed_ms": 45000,
            })

            perf = wb_proxy.perf_stats(sample=100, realm="mistral", ttl=0)
            self.assertEqual(perf["sampled"], 3)
            self.assertEqual(perf["success"], 2)
            self.assertEqual(perf["errors"], 1)
            self.assertAlmostEqual(perf["success_rate_pct"], 66.7, places=1)
            self.assertIn("deepseek-v4-1-flash-1017", perf["by_model"])
            self.assertIn("mistral", perf["by_model_realm"]["deepseek-v4-1-flash-1017"])
            self.assertIn("ms_p1", perf["by_model_acct"]["deepseek-v4-1-flash-1017"]["mistral"])

            ts = wb_proxy.usage_timeseries(realm="mistral", range="today", ttl=0)
            self.assertTrue(ts["ok"])
            self.assertEqual(sum(b["requests"] for b in ts["series"]), 2)
            self.assertEqual(sum(b["errors"] for b in ts["series"]), 1)
            self.assertAlmostEqual(sum(b["credit"] for b in ts["series"]), 4.0, places=4)
            self.assertEqual(len(ts["credits"]), 2)
            self.assertEqual(ts["credits"][0]["credit"], 2.5)
        finally:
            wb_proxy.USAGE_LOG = old_log
            wb_proxy.USAGE_DIR = old_dir

    def test_stage2_snapshot_analytics_board_and_prune_cursor_reset(self):
        old_log = wb_proxy.USAGE_LOG
        old_dir = wb_proxy.USAGE_DIR
        wb_proxy.USAGE_DIR = self.tmpdir
        wb_proxy.USAGE_LOG = self.usage_log
        try:
            wb_usage_db.ensure_initialized(self.usage_log)
            now = time.time()
            # One old row (40d ago) + one today row
            wb_usage_db.insert_row(self.usage_log, {
                "at": now - 40 * 86400, "iso": "2026-10-20T00:00:00",
                "realm": "mistral", "model": "deepseek-v4-1-flash-1017",
                "account": "ms_c1", "key": "k1", "outcome": "completed",
                "prompt_tokens": 500, "completion_tokens": 100, "total_tokens": 600,
                "elapsed_ms": 500,
            })
            wb_usage_db.insert_row(self.usage_log, {
                "at": now - 30, "iso": "2026-12-05T15:00:00",
                "realm": "mistral", "model": "deepseek-v4-1-flash-1017",
                "account": "ms_c1", "key": "k1", "outcome": "completed",
                "prompt_tokens": 200, "completion_tokens": 50, "total_tokens": 250,
                "elapsed_ms": 300,
            })

            snap1 = wb_proxy.usage_snapshot(realm="mistral", ttl=0)
            self.assertEqual(snap1["requests"], 2)
            self.assertEqual(snap1["total_tokens"], 850)
            self.assertTrue(snap1["log_file"].endswith("(SQLite)"))

            analytics = wb_proxy.compute_usage_analytics(ttl=0, realm="mistral", range="today")
            self.assertEqual(analytics["summary"]["window"]["requests"], 1)
            self.assertEqual(analytics["summary"]["all_time"]["requests"], 2)

            # UsageBoard build + no JSON aggregate cache written
            stop = threading.Event()
            core, perf_bundle = wb_proxy._build_usage_board(("today", None, None), True, stop, lambda *_: None)
            self.assertIsNotNone(core)
            self.assertIsNotNone(perf_bundle)
            cache_files = [n for n in os.listdir(self.tmpdir) if n.startswith("usage-aggregate-cache")]
            self.assertEqual(cache_files, [])

            # Prune the 40d row -> min_id rises -> incremental snapshot cleanly re-folds to 1 row
            deleted = wb_usage_db.store_for(self.db_path).prune_older_than(days=30)
            self.assertEqual(deleted, 1)
            snap2 = wb_proxy.usage_snapshot(realm="mistral", ttl=0)
            self.assertEqual(snap2["requests"], 1)
            self.assertEqual(snap2["total_tokens"], 250)
        finally:
            wb_proxy.USAGE_LOG = old_log
            wb_proxy.USAGE_DIR = old_dir


if __name__ == "__main__":
    unittest.main(verbosity=2)

import json
import os
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import wb_codearts
import wb_lingxi
import wb_proxy


class TestSurrogateUtf8Safety(unittest.TestCase):
    def test_parse_json_safe_scrubs_lone_surrogates_and_keeps_valid_emoji(self):
        # 含孤立高代理 \ud83d 以及合法完整 emoji \ud83d\ude00（😀）
        raw = '{"model":"deepseek-v4.1-flash","messages":[{"role":"user","content":"broken \\ud83d ok \\ud83d\\ude00"}]}'
        parsed = wb_proxy._parse_json_safe(raw)
        content = parsed["messages"][0]["content"]
        self.assertEqual(content, "broken \ufffd ok 😀")
        # 必须可被严格 UTF-8 编码
        encoded = json.dumps(parsed, ensure_ascii=False).encode("utf-8")
        self.assertIn("😀".encode("utf-8"), encoded)

    def test_codearts_derive_chat_id_and_build_body_handle_lone_surrogate(self):
        broken_msg = [{"role": "user", "content": "hello \ud83d world"}]
        cid = wb_codearts._derive_chat_id(None, broken_msg)
        self.assertEqual(len(cid), 32)
        cid2 = wb_codearts._derive_chat_id("sess-\ud83d-key", broken_msg)
        self.assertEqual(len(cid2), 32)
        body = wb_codearts.build_chat_body(
            {"model": "deepseek-v4.1-flash", "messages": broken_msg},
            session_key=None,
        )
        raw = json.dumps(body, ensure_ascii=False).encode("utf-8", "replace")
        self.assertTrue(len(raw) > 0)

    def test_lingxi_build_body_and_encode_handle_lone_surrogate(self):
        broken_msg = [{"role": "user", "content": "prefix \ud83d suffix"}]
        body = wb_lingxi.build_chat_body(
            {"model": "deepseek-v4.1-flash", "messages": broken_msg},
            session_key=None,
        )
        raw = json.dumps(body, ensure_ascii=False).encode("utf-8", "replace")
        self.assertTrue(len(raw) > 0)


if __name__ == "__main__":
    unittest.main()

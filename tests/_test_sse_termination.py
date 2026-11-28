import io
import os
import sys
import time
import types
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import wb_proxy as proxy


class DoneOnly:
    def __iter__(self):
        yield b'data: [DONE]\n\n'
        raise AssertionError('read after terminal event')


class ErrorAfterText:
    """One text chunk followed by an in-band upstream error."""

    def __iter__(self):
        yield (b'data: {"id":"x","choices":[{"index":0,'
               b'"delta":{"content":"partial"},"finish_reason":null}]}\n\n')
        yield b'data: {"error":{"code":11140,"message":"account restricted"}}\n\n'
        raise AssertionError('read after terminal error')


class Read1Stream:
    def __init__(self):
        self.reads = 0

    def read1(self, size):
        self.reads += 1
        if self.reads > 1:
            raise AssertionError('read after terminal event')
        return (b'data: {"id":"x","choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":null}]}\n\n'
                b'data: {"id":"x","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\n'
                b'data: {"choices":[],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}\n\n'
                b'data: [DONE]\n\n')


@mock.patch.dict(os.environ, {"WB_STOP_AT_SSE_DONE": "1"})
class ProtocolRegression(unittest.TestCase):
    def test_default_keeps_reading_after_done(self):
        class Continued:
            reached_end = False
            def __iter__(self):
                yield b"data: [DONE]\n\n"
                self.reached_end = True
        with mock.patch.dict(os.environ, {"WB_STOP_AT_SSE_DONE": "0"}):
            for consume in (lambda stream: proxy.aggregate_stream(stream, 'model', 'id'),
                            lambda stream: list(proxy.stream_responses_events(stream, 'model', {})),
                            self.run_chat):
                stream = Continued()
                consume(stream)
                self.assertTrue(stream.reached_end)

    def test_aggregate_stops_at_done(self):
        proxy.aggregate_stream(DoneOnly(), 'model', 'id')

    def test_responses_stops_at_done(self):
        list(proxy.stream_responses_events(DoneOnly(), 'model', {}))

    def run_chat(self, stream):
        output = io.BytesIO()
        handler = types.SimpleNamespace(wfile=output, _key_id=lambda: None)
        account = types.SimpleNamespace(uid='test')
        with mock.patch.object(proxy.wb_settings, 'egress_backoff_enabled', return_value=False), \
             mock.patch.object(proxy, 'record_upstream_usage'), \
             mock.patch.object(proxy, 'record_error') as error:
            proxy.Handler._chat_stream_response(handler, stream, 'model', None, account,
                                                time.time(), headers_sent=True)
        error.assert_not_called()
        return output.getvalue()

    def test_chat_stops_at_done(self):
        self.assertIn(b'data: [DONE]\n\n', self.run_chat(DoneOnly()))

    def test_chat_read1_delivers_finish_usage_and_done_without_another_read(self):
        stream = Read1Stream()
        output = self.run_chat(stream)
        self.assertEqual(stream.reads, 1)
        self.assertIn(b'"finish_reason": "stop"', output)
        self.assertIn(b'"total_tokens": 2', output)
        self.assertIn(b'data: [DONE]\n\n', output)

    def test_chat_error_after_text_is_terminal_and_not_counted_as_success(self):
        output = io.BytesIO()
        handler = types.SimpleNamespace(wfile=output, _key_id=lambda: "k-1")
        account = types.SimpleNamespace(uid='test')
        with mock.patch.object(proxy.wb_settings, 'egress_backoff_enabled',
                               return_value=False), \
             mock.patch.object(proxy, 'record_upstream_usage') as success, \
             mock.patch.object(proxy, 'record_error') as error:
            proxy.Handler._chat_stream_response(
                handler, ErrorAfterText(), 'model', None, account,
                time.time(), headers_sent=True)
        body = output.getvalue()
        self.assertIn(b'partial', body)
        self.assertIn(b'"error"', body)
        self.assertIn(b'11140', body)
        self.assertNotIn(b'data: [DONE]\n\n', body)
        error.assert_called_once()
        success.assert_not_called()

    def test_responses_error_emits_response_failed_and_marks_holder(self):
        holder = {"usage": None}
        frames = b"".join(proxy.stream_responses_events(ErrorAfterText(), 'model', holder))
        self.assertTrue(holder.get("failed"))
        self.assertIn(b"event: response.failed", frames)
        self.assertIn(b'"11140"', frames)
        self.assertNotIn(b"event: response.completed", frames)

    def test_messages_error_sets_holder_failed_and_works_without_holder(self):
        holder = {}
        frames_with = b"".join(proxy.stream_messages_events(ErrorAfterText(), 'model', holder))
        self.assertTrue(holder.get("failed"))
        self.assertIn(b"event: error", frames_with)
        self.assertNotIn(b"event: message_stop", frames_with)
        frames_none = b"".join(proxy.stream_messages_events(ErrorAfterText(), 'model', None))
        self.assertIn(b"event: error", frames_none)

    def test_aggregate_stream_raises_on_inband_error(self):
        with self.assertRaises(RuntimeError) as ctx:
            proxy.aggregate_stream(ErrorAfterText(), 'model', 'id')
        self.assertIn("11140", str(ctx.exception))

    def test_non_dict_sse_frames_do_not_crash_parsers(self):
        class NonDictFrames:
            def __iter__(self):
                yield b'data: null\n\n'
                yield b'data: []\n\n'
                yield b'data: {"id":"x","choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}]}\n\n'
                yield b'data: [DONE]\n\n'

        agg = proxy.aggregate_stream(NonDictFrames(), 'model', 'id')
        self.assertEqual(agg["choices"][0]["message"]["content"], "ok")
        msg_frames = b"".join(proxy.stream_messages_events(NonDictFrames(), 'model', {}))
        self.assertIn(b"event: message_stop", msg_frames)
        resp_frames = b"".join(proxy.stream_responses_events(NonDictFrames(), 'model', {}))
        self.assertIn(b"event: response.completed", resp_frames)

    def test_chat_first_frame_error_skips_empty_stream_and_egress_success(self):
        class ImmediateError:
            def __iter__(self):
                yield b'data: {"error":{"code":0,"message":"boom"}}\n\n'

        output = io.BytesIO()
        handler = types.SimpleNamespace(wfile=output, _key_id=lambda: "k-1")
        account = types.SimpleNamespace(
            uid='test', chat_base_url=lambda: 'https://example.invalid',
            chat_path='/v1/chat/completions', proxy=None)
        with mock.patch.object(proxy.wb_settings, 'egress_backoff_enabled',
                               return_value=True), \
             mock.patch.object(proxy.wb_egress, 'note_success') as note_ok, \
             mock.patch.object(proxy, 'record_upstream_usage') as success, \
             mock.patch.object(proxy, 'record_error') as error:
            proxy.Handler._chat_stream_response(
                handler, ImmediateError(), 'model', None, account,
                time.time(), headers_sent=True)
        body = output.getvalue()
        self.assertNotIn(b'empty upstream stream', body)
        self.assertNotIn(b'data: [DONE]\n\n', body)
        self.assertIn(b'"code": 0', body)
        note_ok.assert_not_called()
        success.assert_not_called()
        error.assert_called_once()
        self.assertIn("boom (code 0)", error.call_args[0][2])

    def test_messages_error_preserves_usage_before_error(self):
        class UsageThenError:
            def __iter__(self):
                yield b'data: {"id":"x","choices":[{"index":0,"delta":{"content":"hi"},"finish_reason":null}],"usage":{"prompt_tokens":3,"completion_tokens":1,"total_tokens":4}}\n\n'
                yield b'data: {"error":{"code":11140,"message":"restricted"}}\n\n'

        holder = {}
        frames = b"".join(proxy.stream_messages_events(UsageThenError(), 'model', holder))
        self.assertTrue(holder.get("failed"))
        self.assertEqual((holder.get("usage") or {}).get("total_tokens"), 4)
        self.assertIn(b"event: error", frames)


if __name__ == '__main__':
    unittest.main()

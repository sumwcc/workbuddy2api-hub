"""Deterministic tests for the three upstream-request repairs.

No network and no upstream account needed: the functions under test are pure
body transformations, so each case feeds a synthetic request and asserts the
shape that leaves for the upstream.

  1. prompt_cache_key injection  - reuse the upstream prefix cache, account scoped
  2. deepseek thinking + effort  - thinking.type alone does not enable the trace
  3. tool-call pairing repair    - orphaned calls / split results kill a session
"""
import copy
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from _isolated_dirs import isolated_data_dirs  # noqa: E402  (its own data root)
# Its own directories, removed when this process exits. The suite used to point
# both at tests/_acc and tests/_use, which it shared with
# _test_namespace_tools.py, and every run left those directories in the checkout.
_TMP = isolated_data_dirs("wb-upstream-repairs-")

import wb_proxy as P

PASS = FAIL = 0


def check(label, cond, extra=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print("  [PASS] " + label)
    else:
        FAIL += 1
        print("  [FAIL] " + label + ("  " + str(extra) if extra else ""))


def assistant_with_calls(*ids):
    return {"role": "assistant", "content": "",
            "tool_calls": [{"id": i, "type": "function",
                            "function": {"name": "f", "arguments": "{}"}} for i in ids]}


def tool_result(tid):
    return {"role": "tool", "tool_call_id": tid, "content": "ok"}


print("[1] prompt_cache_key: account scoped, stable per session (opt-in helper)")

body = {"model": "m", "messages": [{"role": "user", "content": "hi"}]}
out = P.inject_prompt_cache_key(body, "abcdef1234567890", "conv-1")
key = out.get("prompt_cache_key")
check("key is injected", isinstance(key, str) and key, key)
check("key carries the account prefix", key.startswith("wb2a-abcdef12-"), key)
check("source body is not mutated", "prompt_cache_key" not in body)

same = P.inject_prompt_cache_key(body, "abcdef1234567890", "conv-1")
check("same account + same session is stable",
      same["prompt_cache_key"] == key)

other_conv = P.inject_prompt_cache_key(body, "abcdef1234567890", "conv-2")
check("different session -> different key",
      other_conv["prompt_cache_key"] != key)

other_uid = P.inject_prompt_cache_key(body, "9999999999999999", "conv-1")
check("different account -> different key (no cross-account cache reads)",
      other_uid["prompt_cache_key"] != key)
check("different account -> different prefix",
      other_uid["prompt_cache_key"].startswith("wb2a-99999999-"),
      other_uid["prompt_cache_key"])

client_key = {"model": "m", "prompt_cache_key": "client-chose-this",
              "messages": [{"role": "user", "content": "hi"}]}
kept = P.inject_prompt_cache_key(client_key, "abcdef1234567890", "conv-1")
check("an explicit client key is never overwritten",
      kept["prompt_cache_key"] == "client-chose-this")

blank_key = {"model": "m", "prompt_cache_key": "   ",
             "messages": [{"role": "user", "content": "hi"}]}
filled = P.inject_prompt_cache_key(blank_key, "abcdef1234567890", "conv-1")
check("a blank client key is treated as absent",
      filled["prompt_cache_key"] == key)

by_conv_id = {"model": "m", "conversation_id": "from-body",
              "messages": [{"role": "user", "content": "hi"}]}
via_body = P.inject_prompt_cache_key(by_conv_id, "abcdef1234567890", "conv-1")
via_arg = P.inject_prompt_cache_key(
    {"model": "m", "messages": [{"role": "user", "content": "hi"}]},
    "abcdef1234567890", "from-body")
check("body conversation_id outranks the session key argument",
      via_body["prompt_cache_key"] == via_arg["prompt_cache_key"])

camel = P.inject_prompt_cache_key(
    {"model": "m", "conversationId": "from-body",
     "messages": [{"role": "user", "content": "hi"}]},
    "abcdef1234567890", "conv-1")
check("camelCase conversationId is recognised too",
      camel["prompt_cache_key"] == via_arg["prompt_cache_key"])

empty_uid = P.inject_prompt_cache_key(body, "", "")
check("an empty account still yields a key with a placeholder prefix",
      empty_uid["prompt_cache_key"].startswith("wb2a---"), empty_uid["prompt_cache_key"])

print()
print("[2] deepseek thinking: effort is filled in, explicit choices are honoured")


def deepseek_body(model="deepseek-v4.1-flash", **extra):
    payload = {"model": model,
               "messages": [{"role": "user", "content": "hi"}]}
    payload.update(extra)
    return P.build_upstream_body(payload)


bare = deepseek_body()
check("thinking is enabled", (bare.get("thinking") or {}).get("type") == "enabled",
      bare.get("thinking"))
check("an effort level is filled in alongside it",
      isinstance(bare.get("reasoning_effort"), str) and bare["reasoning_effort"],
      bare.get("reasoning_effort"))
check("the filled level matches the catalog default",
      bare.get("reasoning_effort") == (P.model_default_effort("deepseek-v4.1-flash") or "high"),
      bare.get("reasoning_effort"))

explicit = deepseek_body(reasoning_effort="low")
check("an explicit effort is left alone", explicit["reasoning_effort"] == "low")

camel_explicit = deepseek_body(reasoningEffort="max")
check("a camelCase explicit effort is left alone",
      camel_explicit.get("reasoningEffort") == "max"
      and "reasoning_effort" not in camel_explicit, camel_explicit.get("reasoning_effort"))

disabled = deepseek_body(thinking={"type": "disabled"})
check("thinking disabled is not re-enabled",
      disabled["thinking"] == {"type": "disabled"}, disabled.get("thinking"))
check("thinking disabled does not gain an effort",
      not disabled.get("reasoning_effort"), disabled.get("reasoning_effort"))

none_effort = deepseek_body(reasoning_effort="none")
check("effort 'none' is not overridden",
      none_effort["reasoning_effort"] == "none", none_effort.get("reasoning_effort"))

enabled_no_effort = deepseek_body(thinking={"type": "enabled"})
check("an enabled-but-effortless request gains the effort",
      enabled_no_effort.get("reasoning_effort"), enabled_no_effort)

non_deepseek = deepseek_body(model="glm-5.3")
check("non-deepseek models are untouched",
      "thinking" not in non_deepseek and "reasoning_effort" not in non_deepseek,
      (non_deepseek.get("thinking"), non_deepseek.get("reasoning_effort")))

try:
    os.environ["WB_DEFAULT_REASONING_EFFORT"] = "off"
    off_body = deepseek_body()
    check("the default effort can be turned off",
          "reasoning_effort" not in off_body, off_body.get("reasoning_effort"))

    os.environ["WB_DEFAULT_REASONING_EFFORT"] = "catalog"
    catalog_body = deepseek_body()
    expected = P.model_default_effort("deepseek-v4.1-flash")
    check("catalog mode uses only the catalog default",
          catalog_body.get("reasoning_effort") == expected,
          (catalog_body.get("reasoning_effort"), expected))
finally:
    os.environ.pop("WB_DEFAULT_REASONING_EFFORT", None)

print()
print("[3] tool pairing: repack results, drop orphans")

split = [{"role": "user", "content": "go"},
         assistant_with_calls("c0", "c1"),
         tool_result("c0"),
         {"role": "developer", "content": "<image_resize_notice>"},
         tool_result("c1")]
fixed, changed = P.repack_tool_result_blocks(copy.deepcopy(split))
check("an interleaved message is reported as a change", changed)
check("results are now adjacent",
      [m.get("role") for m in fixed[1:5]] == ["assistant", "tool", "tool", "developer"],
      [m.get("role") for m in fixed[1:5]])
check("result order is preserved",
      [m.get("tool_call_id") for m in fixed if m.get("role") == "tool"] == ["c0", "c1"])
check("the intruder is kept, only moved",
      any(m.get("content") == "<image_resize_notice>" for m in fixed))

before_first = [{"role": "user", "content": "go"},
                assistant_with_calls("c0"),
                {"role": "developer", "content": "<notice>"},
                tool_result("c0")]
fixed_bf, changed_bf = P.repack_tool_result_blocks(copy.deepcopy(before_first))
check("an intruder before the first result is moved", changed_bf)
check("the result becomes adjacent in that case too",
      [m.get("role") for m in fixed_bf[1:4]] == ["assistant", "tool", "developer"],
      [m.get("role") for m in fixed_bf[1:4]])

adjacent = [{"role": "user", "content": "go"},
            assistant_with_calls("c0"),
            tool_result("c0")]
unchanged, changed2 = P.repack_tool_result_blocks(copy.deepcopy(adjacent))
check("an already-correct batch is left alone", not changed2)
check("and returned as the same object", unchanged is not None)

two_batches = [assistant_with_calls("a0"),
               tool_result("a0"),
               assistant_with_calls("b0"),
               tool_result("b0")]
kept_batches, changed3 = P.repack_tool_result_blocks(copy.deepcopy(two_batches))
check("a second batch is not swallowed as an intruder", not changed3)
check("both batches survive",
      len([m for m in kept_batches if m.get("role") == "assistant"]) == 2)

orphan_call = [{"role": "user", "content": "go"},
               assistant_with_calls("c0", "c1"),
               tool_result("c0")]
cleaned, changed4 = P.cleanup_orphan_tool_calls(copy.deepcopy(orphan_call))
check("an unanswered call is reported as a change", changed4)
check("the unanswered call is dropped",
      [tc["id"] for tc in cleaned[1]["tool_calls"]] == ["c0"],
      cleaned[1].get("tool_calls"))
check("the answered call survives", cleaned[2]["tool_call_id"] == "c0")

orphan_result = [{"role": "user", "content": "go"},
                 {"role": "assistant", "content": "done"},
                 tool_result("ghost")]
cleaned2, changed5 = P.cleanup_orphan_tool_calls(copy.deepcopy(orphan_result))
check("a result with no call is reported as a change", changed5)
check("the orphan result is removed",
      [m.get("role") for m in cleaned2] == ["user", "assistant"],
      [m.get("role") for m in cleaned2])

all_orphan = [{"role": "user", "content": "go"},
              assistant_with_calls("c0"),
              {"role": "user", "content": "next"}]
cleaned3, changed6 = P.cleanup_orphan_tool_calls(copy.deepcopy(all_orphan))
check("a fully unanswered batch is reported as a change", changed6)
check("the empty tool_calls key is removed entirely",
      "tool_calls" not in cleaned3[1], cleaned3[1])
check("the rest of the conversation is intact", len(cleaned3) == 3)

no_tools = [{"role": "user", "content": "hi"},
            {"role": "assistant", "content": "hello"}]
cleaned4, changed7 = P.cleanup_orphan_tool_calls(copy.deepcopy(no_tools))
check("a tool-free conversation is untouched", not changed7)
check("and keeps its length", len(cleaned4) == 2)

print()
print("[3b] split parallel batches merge; truncated arguments are dropped")

split_batch = [{"role": "user", "content": "go"},
               assistant_with_calls("c0"),
               assistant_with_calls("c1"),
               tool_result("c0"),
               tool_result("c1")]
merged, changed8 = P.merge_adjacent_tool_calls(copy.deepcopy(split_batch))
check("back-to-back tool_calls batches are reported as a change", changed8)
check("both calls now ride on one assistant",
      [tc["id"] for tc in merged[1].get("tool_calls", [])] == ["c0", "c1"],
      merged[1].get("tool_calls"))
check("the duplicate assistant is gone",
      len([m for m in merged if m.get("role") == "assistant"]) == 1)

empty_array = [assistant_with_calls("c0"),
               {"role": "assistant", "content": [],
                "tool_calls": assistant_with_calls("c1")["tool_calls"]},
               tool_result("c0"),
               tool_result("c1")]
merged_arr, changed9 = P.merge_adjacent_tool_calls(copy.deepcopy(empty_array))
check("content: [] counts as empty and merges", changed9)
check("empty-array batch keeps both calls",
      [tc["id"] for tc in merged_arr[0].get("tool_calls", [])] == ["c0", "c1"])

reasoned = [{"role": "assistant", "content": None, "reasoning_content": "first",
             "tool_calls": assistant_with_calls("c0")["tool_calls"]},
            {"role": "assistant", "content": "",
             "reasoning_content": "second",
             "tool_calls": assistant_with_calls("c1")["tool_calls"]}]
merged_r, changed10 = P.merge_adjacent_tool_calls(copy.deepcopy(reasoned))
check("reasoning traces are preserved on merge",
      merged_r[0].get("reasoning_content") == "first\nsecond",
      merged_r[0].get("reasoning_content"))

text_then_calls = [{"role": "assistant", "content": "",
                    "tool_calls": assistant_with_calls("c0")["tool_calls"]},
                   {"role": "assistant", "content": "done"}]
merged_t, changed11 = P.merge_adjacent_tool_calls(copy.deepcopy(text_then_calls))
check("a trailing plain assistant folds into the content-less call message",
      changed11 and merged_t[0].get("content") == "done" and len(merged_t) == 1)

not_empty = [assistant_with_calls("c0"),
             {"role": "assistant", "content": "kept",
              "tool_calls": assistant_with_calls("c1")["tool_calls"]}]
merged_c, changed12 = P.merge_adjacent_tool_calls(copy.deepcopy(not_empty))
check("a trailing batch with real content is merged too", changed12)
check("both calls survive the merge",
      [tc["id"] for tc in merged_c[0]["tool_calls"]] == ["c0", "c1"],
      merged_c[0].get("tool_calls"))
check("the trailing text is carried, not dropped",
      merged_c[0].get("content") == "kept", merged_c[0].get("content"))

orig_no_copy = [assistant_with_calls("c0"), assistant_with_calls("c1")]
merged_nocopy, changed_nc = P.merge_adjacent_tool_calls(orig_no_copy)
check("merge_adjacent_tool_calls does not mutate caller dicts in place",
      changed_nc and len(orig_no_copy[0]["tool_calls"]) == 1
      and len(merged_nocopy[0]["tool_calls"]) == 2)
check("non-str/non-list content mix returns None safely without TypeError",
      P._merge_assistant_content("kept", 123) is None
      and P._merge_assistant_content({"type": "text"}, "kept") is None)

separated = [assistant_with_calls("c0"),
             {"role": "user", "content": "hi"},
             assistant_with_calls("c1")]
_, changed13 = P.merge_adjacent_tool_calls(copy.deepcopy(separated))
check("non-adjacent batches are never merged", not changed13)

check("an empty string is a legal no-argument call",
      not P.is_truncated_arguments(""))
check("whitespace is a legal no-argument call",
      not P.is_truncated_arguments("   "))
check("valid JSON object is complete", not P.is_truncated_arguments('{"a":1}'))
check("valid JSON scalar is complete", not P.is_truncated_arguments("null"))
check("half-written JSON is truncated", P.is_truncated_arguments('{"a":'))
check("plain text is not silently accepted", P.is_truncated_arguments("not json"))

mixed_calls = [{"id": "ok", "function": {"name": "f", "arguments": '{"a":1}'}},
               {"id": "cut", "function": {"name": "f", "arguments": '{"a":'}},
               {"id": "noargs", "function": {"name": "f", "arguments": ""}}]
kept_calls = P.drop_truncated_tool_calls(mixed_calls)
check("only the truncated call is dropped",
      [c["id"] for c in kept_calls] == ["ok", "noargs"])

def sse_line(obj):
    return ("data: " + json.dumps(obj) + "\n\n").encode("utf-8")


truncated_stream = [
    sse_line({"choices": [{"delta": {"tool_calls": [
        {"index": 0, "id": "call_t", "function": {"name": "f",
                                                  "arguments": '{"a":'}}]},
        "finish_reason": "length"}]}),
]
agg = P.aggregate_stream(iter(truncated_stream), "m", None)
check("aggregate_stream drops a truncated call at max_tokens",
      "tool_calls" not in agg["choices"][0]["message"])
check("aggregate_stream keeps the length finish reason",
      agg["choices"][0]["finish_reason"] == "length")

complete_stream = [
    sse_line({"choices": [{"delta": {"tool_calls": [
        {"index": 0, "id": "call_c", "function": {"name": "f",
                                                  "arguments": '{"a":1}'}}]},
        "finish_reason": "length"}]}),
]
agg2 = P.aggregate_stream(iter(complete_stream), "m", None)
check("aggregate_stream keeps a complete call even at max_tokens",
      [tc["id"] for tc in agg2["choices"][0]["message"].get("tool_calls", [])] == ["call_c"])

eof_stream = [
    sse_line({"choices": [{"delta": {"tool_calls": [
        {"index": 0, "id": "call_e", "function": {"name": "f",
                                                  "arguments": '{"a":'}}]},
        "finish_reason": "tool_calls"}]}),
]
agg3 = P.aggregate_stream(iter(eof_stream), "m", None)
check("aggregate_stream drops a truncated call on EOF without [DONE]",
      "tool_calls" not in agg3["choices"][0]["message"])

resp_stream = [
    sse_line({"choices": [{"delta": {"tool_calls": [
        {"index": 0, "id": "call_r", "function": {"name": "f",
                                                  "arguments": '{"a":'}}]},
        "finish_reason": "tool_calls"}]}),
]
resp_raw = b"".join(P.stream_responses_events(
    iter(resp_stream), "m", {"usage": None})).decode("utf-8")
check("stream_responses_events drops the truncated done event",
      "function_call_arguments.done" not in resp_raw, resp_raw[-400:])
check("stream_responses_events marks the response incomplete",
      '"status": "incomplete"' in resp_raw)

reason_only_stream = [
    sse_line({"choices": [{"delta": {"reasoning_content": "thinking..."}}]}),
    sse_line({"choices": [{"delta": {}, "finish_reason": "stop"}]}),
]
reason_holder = {"usage": None}
reason_only_raw = b"".join(P.stream_responses_events(
    iter(reason_only_stream), "m", reason_holder)).decode("utf-8")
check("a reasoning-only stream emits response.failed",
      "response.failed" in reason_only_raw, reason_only_raw[-500:])
check("a reasoning-only stream does not emit response.completed",
      "response.completed" not in reason_only_raw)
check("a reasoning-only stream marks the holder",
      reason_holder.get("empty_reasoning") is True)

reason_chat = {"choices": [{"message": {
    "role": "assistant", "content": "", "reasoning_content": "thinking"},
    "finish_reason": "stop"}], "usage": {}}
reason_resp = P.chat_to_response(reason_chat, "m", set(), {}, {})
check("chat_to_response keeps the reasoning item",
      any(o.get("type") == "reasoning" for o in reason_resp.get("output") or []))
check("a reasoning-only Responses object is rejected",
      P.reasoning_only_response(reason_resp))

normal_chat = {"choices": [{"message": {
    "role": "assistant", "content": "answer"}, "finish_reason": "stop"}],
    "usage": {}}
normal_resp = P.chat_to_response(normal_chat, "m", set(), {}, {})
check("a normal answer is not rejected",
      not P.reasoning_only_response(normal_resp))

print()
print("[3c] an early tool result is moved behind its call")

early = [{"role": "user", "content": "go"},
         tool_result("c0"),
         assistant_with_calls("c0")]
moved_e, changed_e1 = P.reorder_early_tool_results(copy.deepcopy(early))
check("a result before its call is reported as a change", changed_e1)
check("the result now follows the call",
      [m.get("role") for m in moved_e[1:]] == ["assistant", "tool"],
      [m.get("role") for m in moved_e[1:]])
moved_result = [m for m in moved_e if m.get("role") == "tool"][0]
check("only the order changes, the content is identical",
      moved_result.get("tool_call_id") == "c0"
      and moved_result.get("content") == "ok")

already_ordered = [{"role": "user", "content": "go"},
                   assistant_with_calls("c0"),
                   tool_result("c0")]
same_e, changed_e2 = P.reorder_early_tool_results(copy.deepcopy(already_ordered))
check("an already-correct batch is left alone", not changed_e2)

no_call = [{"role": "user", "content": "go"},
           tool_result("ghost"),
           {"role": "assistant", "content": "done"}]
kept_e, changed_e3 = P.reorder_early_tool_results(copy.deepcopy(no_call))
check("a result with no call is left for cleanup_orphan_tool_calls",
      not changed_e3)

two_turns = [{"role": "user", "content": "go"},
             assistant_with_calls("c0"),
             tool_result("c0"),
             {"role": "user", "content": "again"},
             tool_result("c1"),
             assistant_with_calls("c1")]
moved2_e, changed_e4 = P.reorder_early_tool_results(copy.deepcopy(two_turns))
check("a later turn's early result is moved as well", changed_e4)
check("each result keeps its own pair",
      [m.get("tool_call_id") for m in moved2_e if m.get("role") == "tool"]
      == ["c0", "c1"], moved2_e)

early_payload = {
    "model": "m",
    "input": [
        {"type": "message", "role": "user",
         "content": [{"type": "input_text", "text": "go"}]},
        {"type": "function_call_output", "call_id": "c0", "output": "ok"},
        {"type": "function_call", "name": "f", "arguments": "{}", "call_id": "c0"},
        {"type": "message", "role": "user",
         "content": [{"type": "input_text", "text": "next"}]},
    ],
    "tools": [{"type": "function", "name": "f",
               "parameters": {"type": "object", "properties": {}}}],
}
early_body = P.build_upstream_body(P.responses_to_chat(early_payload))
early_roles = [m.get("role") for m in early_body["messages"]]
check("build_upstream_body emits the call before its result",
      early_roles[-3:] == ["assistant", "tool", "user"], early_roles)

print()
print("[4] integration: build_upstream_body applies the repairs")

broken = {"model": "deepseek-v4.1-flash",
          "messages": [{"role": "user", "content": "go"},
                       assistant_with_calls("c0", "c1"),
                       tool_result("c0")]}
built = P.build_upstream_body(broken)
check("the orphaned call is gone from the outbound body",
      [tc["id"] for tc in built["messages"][2]["tool_calls"]] == ["c0"],
      built["messages"][2].get("tool_calls"))
check("the deepseek effort rides along", built.get("reasoning_effort"),
      built.get("reasoning_effort"))
check("stream is still forced", built.get("stream") is True)
check("usage reporting is still requested",
      (built.get("stream_options") or {}).get("include_usage") is True)
check("no cache key yet: that is account scoped and added per candidate",
      "prompt_cache_key" not in built)
check("the caller's payload is not mutated",
      len(broken["messages"][1]["tool_calls"]) == 2)

split_body = {"model": "deepseek-v4.1-flash",
              "messages": [{"role": "user", "content": "go"},
                           assistant_with_calls("c0"),
                           assistant_with_calls("c1"),
                           tool_result("c0"),
                           tool_result("c1")]}
built_split = P.build_upstream_body(split_body)
split_assistants = [m for m in built_split["messages"] if m.get("role") == "assistant"]
check("a split parallel batch leaves as one assistant",
      len(split_assistants) == 1, len(split_assistants))
check("both calls survive the merge",
      [tc["id"] for tc in split_assistants[0].get("tool_calls", [])] == ["c0", "c1"],
      split_assistants[0].get("tool_calls"))

print()
print("[5] prompt_cache_key is off by default")

check("the injection is opt-in, not always-on",
      P.prompt_cache_key_enabled() is False,
      P.prompt_cache_key_enabled())

import os as _os
_os.environ["WB_PROMPT_CACHE_KEY"] = "1"
check("it can be switched on with WB_PROMPT_CACHE_KEY=1",
      P.prompt_cache_key_enabled() is True)
_os.environ["WB_PROMPT_CACHE_KEY"] = "0"
check("and switched back off", P.prompt_cache_key_enabled() is False)
del _os.environ["WB_PROMPT_CACHE_KEY"]

print()
print("[6] chat body serialization is compact (official JSON.stringify shape)")

raw = P.encode_upstream_body({"model": "m", "messages": [
    {"role": "user", "content": "hi"}]})
check("no whitespace between JSON tokens",
      raw == b'{"model":"m","messages":[{"role":"user","content":"hi"}]}', raw)
check("round-trips to the same object",
      json.loads(raw.decode("utf-8"))["messages"][0]["content"] == "hi")
check("non-ASCII stays UTF-8 instead of \\u escapes",
      P.encode_upstream_body({"content": "\u4e2d\u6587"})
      == b'{"content":"\xe4\xb8\xad\xe6\x96\x87"}',
      P.encode_upstream_body({"content": "\u4e2d\u6587"}))
check("compact output is shorter than the old default separators",
      len(raw) < len(json.dumps({"model": "m", "messages": [
          {"role": "user", "content": "hi"}]}, ensure_ascii=False).encode("utf-8")))

print()
print("[7] empty text parts: upstream answers 11151, so fill them before sending")

# 上游把「字符串 content 里以 [ 开头的 JSON 数组」当 parts 解析，并对每个 text
# 段的长度做校验；"" / null / 缺失一律 400 / 11151，整段会话就此退役。下面是
# 抓取表单/按钮时最常见的形状（按钮没有可见文字，text 就是空串）。
FORM_DUMP = json.dumps([
    {"cls": "hamburger menu", "tag": "BUTTON", "text": "", "type": "submit"},
    {"cls": "ss-navigateright", "tag": "BUTTON", "text": "Next Step", "type": "button"},
    {"name": "title", "placeholder": "Give your list a title",
     "tag": "INPUT", "text": "", "type": "text"},
], ensure_ascii=False)


def parsed_parts(content):
    """Parts an upstream sniffer would see: a real list, or a string array."""
    if isinstance(content, list):
        return content
    if not isinstance(content, str):
        return None
    stripped = content.lstrip()
    if not stripped.startswith("["):
        return None
    try:
        value = json.loads(stripped)
    except ValueError:
        return None
    return value if isinstance(value, list) else None


def empty_text_parts(content):
    parts = parsed_parts(content)
    if parts is None:
        return []
    return [part for part in parts if isinstance(part, dict)
            and part.get("type") == "text"
            and (part.get("text") is None or part.get("text") == "")]


def guarded(content, role="tool"):
    message = {"role": role, "content": content}
    if role == "tool":
        message["tool_call_id"] = "c1"
    return P.guard_empty_text_parts([message])[0]["content"]


# --- the two shapes that really reach the upstream -------------------------
for label, content in [
        ("string parts, text is \"\"", '[{"type":"text","text":""}]'),
        ("string parts, text is null", '[{"type":"text","text":null}]'),
        ("string parts, text is absent", '[{"type":"text"}]'),
        ("a captured form dump", FORM_DUMP)]:
    out = guarded(content)
    check("filled: " + label, empty_text_parts(out) == [], out)

kept = parsed_parts(guarded(FORM_DUMP))
check("the non-empty sibling text survives verbatim",
      [p.get("text") for p in kept if (p.get("text") or "").strip()] == ["Next Step"],
      kept)
check("other keys on a filled part are untouched",
      kept[2].get("name") == "title" and kept[2].get("tag") == "INPUT", kept[2])

real_parts = [{"type": "text", "text": ""},
              {"type": "image_url", "image_url": {"url": "http://x/y.png"}},
              {"type": "text", "text": "hi"}]
out_parts = guarded(real_parts)
check("a real parts list is filled too", empty_text_parts(out_parts) == [])
check("non-text parts keep their identity (no copy, no rewrite)",
      out_parts[1] is real_parts[1], out_parts[1])
check("the caller's own part dicts are not mutated",
      real_parts[0]["text"] == "", real_parts[0])
check("the placeholder is one space (length > 0 is all upstream checks)",
      out_parts[0]["text"] == P.EMPTY_TEXT_PART_FILL == " ", out_parts[0])

# --- shapes that must stay byte-for-byte identical -------------------------
untouched = [
    ("whitespace is already long enough", '[{"type":"text","text":"   "}]'),
    ("an unknown part type is ignored upstream", '[{"type":"textarea","text":""}]'),
    ("objects are not sniffed as parts", '{"type":"text","text":""}'),
    ("an object without a type is ignored", '[{"text":""}]'),
    ("plain text is not JSON", "form: [] {ok}"),
    ("a data array without part types is data", '[{"cls":"x","text":""}]'),
    ("arrays of scalars are not parts", '["","x"]'),
    ("numbers are not strings", '[{"type":"text","text":0}]'),
]
for label, content in untouched:
    check("untouched: " + label, guarded(content) == content, guarded(content))

check("an empty parts array stays empty", guarded("[]") == "[]")
check("two passes are idempotent", guarded(guarded(FORM_DUMP)) == guarded(FORM_DUMP))

# --- the call site: build_upstream_body must apply it ----------------------
tool_turn = [
    {"role": "user", "content": "dump the form"},
    assistant_with_calls("c1"),
    {"role": "tool", "tool_call_id": "c1", "content": FORM_DUMP},
    {"role": "user", "content": "continue"},
]
built = P.build_upstream_body({"model": "kimi-k3.1-pro",
                               "messages": copy.deepcopy(tool_turn)})
tool_contents = [m.get("content") for m in built["messages"]
                 if m.get("role") == "tool"]
check("build_upstream_body fills an empty text part in a tool result",
      tool_contents and empty_text_parts(tool_contents[0]) == [], tool_contents)

built_list = P.build_upstream_body({"model": "kimi-k3.1-pro", "messages": [
    {"role": "user", "content": [{"type": "text", "text": ""},
                                 {"type": "text", "text": "go"}]}]})
check("build_upstream_body fills an empty part in a user content list",
      empty_text_parts(built_list["messages"][-1]["content"]) == [],
      built_list["messages"][-1]["content"])

print()
print("[7] orphan+dup tool results, TraeCode sanitize, free-model reserve, warm_sweep & cn_rewards")
import tempfile
import wb_accounts as A
import wb_codearts as CA
import wb_settings as S

orphan_then_valid = [
    assistant_with_calls("c1"),
    tool_result("orphan_0"),
    tool_result("c1"),
    tool_result("c1"),
]
repacked, _ = P.repack_tool_result_blocks(copy.deepcopy(orphan_then_valid))
deduped, changed_dd = P.cleanup_orphan_tool_calls(repacked)
check("orphan before valid result is dropped and duplicate tool result is deduped",
      changed_dd and [m.get("tool_call_id") for m in deduped if m.get("role") == "tool"] == ["c1"],
      deduped)

trae_prompt = "You are an interactive agent in TraeCode that helps the USER solve tasks."
check("TraeCode fingerprint detected", P.has_fingerprint(trae_prompt))
trae_clean = P.sanitize_text(trae_prompt)
check("TraeCode phrase stripped while preserving instructions",
      trae_clean == "You are an interactive agent that helps the USER solve tasks."
      and not P.has_fingerprint(trae_clean),
      trae_clean)

check("model_id_is_free honors nonzero price over free suffix",
      P.model_id_is_free("hy4flash-free")
      and not P.model_id_is_free("my-free", {"credits": "x0.30"}))
acc_free = A.Account({"uid": "u-free", "accessToken": "t"})
acc_free.reserve_credits = 100
acc_free.credits = {"remain": 5}
acc_free.free_models = {"hy4flash-free"}
check("low-credit account bypasses reserve for free model and blocks paid model",
      acc_free.ready(model="HY4FLASH-FREE") and not acc_free.ready(model="deepseek-v4.1-flash"),
      (acc_free.ready(model="HY4FLASH-FREE"), acc_free.ready(model="deepseek-v4.1-flash")))

with tempfile.TemporaryDirectory() as tmpd:
    check("cn_rewards_random_enabled defaults false", not S.cn_rewards_random_enabled(tmpd))
    S.set_cn_rewards_random_enabled(tmpd, True)
    tasks_r, state_r = S.cn_rewards_schedule(tmpd, 1795651200)
    check("cn_rewards_schedule draws & persists slot when enabled",
          tasks_r == ("checkin", "travel") and isinstance(state_r.get("time"), str))

    class _DummyPool:
        def __init__(self, d, accs):
            self.dir = d
            self.accounts = accs
            self._lock = __import__("threading").Lock()
    a1 = A.Account({"uid": "warm-1", "accessToken": "tok-1"})
    a2 = A.Account({"uid": "warm-2", "accessToken": "tok-2", "enabled": False})
    a1.fetch_credits = lambda: {"ok": True}
    a2.fetch_credits = lambda: {"ok": True}
    ref = A.CreditsRefresher(_DummyPool(tmpd, [a1, a2]), warm_start=True, warm_gap=0.0)
    check("warm_sweep refreshes enabled accounts only", ref.warm_sweep() == 1)

print()
print("[8] replay_boundary strip, identity defaults, browser-complete filter/rescue, usage_io & 503 inflight")
import wb_identity as ID
import wb_usage_io as UIO
import wb_usage_board as UBD

replay_msgs = [
    {"role": "assistant", "content": "step1", "tool_calls": [
        {"id": "t1", "type": "function", "function": {"name": "read", "arguments": "{}"}}]},
    {"role": "assistant", "_wb_replay_boundary": True, "tool_calls": [
        {"id": "t2", "type": "function", "function": {"name": "edit", "arguments": "{}"}}]},
]
merged_rb, chg_rb = P.merge_adjacent_tool_calls(copy.deepcopy(replay_msgs))
check("merge_adjacent_tool_calls respects _wb_replay_boundary", not chg_rb and len(merged_rb) == 2)
stripped_rb = P.strip_replay_boundaries(merged_rb)
check("strip_replay_boundaries strips internal key only",
      "_wb_replay_boundary" not in stripped_rb[1] and len(stripped_rb) == 2)
built_ca = CA.build_chat_body({
    "model": "glm-5.2",
    "messages": [
        {"role": "user", "content": "hi"},
        {"role": "assistant", "_wb_replay_boundary": True, "content": "ok"},
    ],
})
check("wb_codearts.build_chat_body strips _wb_replay_boundary",
      all("_wb_replay_boundary" not in m for m in built_ca["messages"]))

check("default_versions includes desktop_cli_cn",
      ID.default_versions().get("desktop_cli_cn") == ID.DESKTOP_CLI_CN)

check("browser_complete_directive_only recognizes standalone directive",
      P.browser_complete_directive_only('  ::browser-complete{"done":true}\n')
      and not P.browser_complete_directive_only('::browser-complete{"done":true} extra')
      and not P.browser_complete_directive_only('::browser-completed{}'))

bf1 = P.BrowserCompleteStreamFilter()
out1 = [bf1.feed("  ::browser"), bf1.feed("-complete{title='ok'}"), bf1.feed("")]
out1.append(bf1.flush())
check("BrowserCompleteStreamFilter suppresses standalone directive split across chunks",
      "".join(out1) == "" and bf1.saw_directive and bf1.captured_directive == "::browser-complete{title='ok'}")

bf2 = P.BrowserCompleteStreamFilter()
out2 = bf2.feed("::browser-complete{x=1}继续正文") + bf2.flush()
check("BrowserCompleteStreamFilter releases trailing prose when directive is followed by text",
      out2 == "继续正文" and bf2.saw_directive)

bf3 = P.BrowserCompleteStreamFilter()
out3 = bf3.feed("::browser-c") + bf3.flush()
check("BrowserCompleteStreamFilter flushes incomplete prefix verbatim on EOF",
      out3 == "::browser-c" and not bf3.saw_directive)

bf4 = P.BrowserCompleteStreamFilter()
out4 = bf4.feed("正常正文 ") + bf4.feed("::browser-complete{mid}") + bf4.flush()
check("BrowserCompleteStreamFilter leaves mid-prose directives untouched",
      out4 == "正常正文 ::browser-complete{mid}" and not bf4.saw_directive)

rescue_pl = P._build_browser_complete_rescue_payload(
    {"model": "deepseek-v4.1-flash", "messages": [{"role": "user", "content": "go"}]},
    "::browser-complete{step=1}",
)
check("rescue payload appends assistant directive + nudge without mutating caller",
      len(rescue_pl["messages"]) == 3
      and rescue_pl["messages"][1]["content"] == "::browser-complete{step=1}"
      and rescue_pl["messages"][2]["content"] == P.BROWSER_COMPLETE_NUDGE)

check("wb_usage_io exposes _invalidate_archives and wb_usage_board exports UsageBoard",
      callable(getattr(UIO, "_invalidate_archives", None)) and hasattr(UBD, "UsageBoard"))

# Code-review P1/P2 regression checks:
check("browser_complete supports nested JSON braces",
      P.browser_complete_directive_only('::browser-complete{"meta":{"ok":true}}')
      and P.strip_leading_browser_complete('::browser-complete{"a":{"b":1}}Tail') == ("Tail", '::browser-complete{"a":{"b":1}}'))
bf_nested = P.BrowserCompleteStreamFilter()
out_nested = bf_nested.feed('::browser-complete{"a":{"b":"}"}}') + bf_nested.feed("ok") + bf_nested.flush()
check("BrowserCompleteStreamFilter handles nested braces and escaped quotes",
      out_nested == "ok" and bf_nested.saw_directive and bf_nested.captured_directive == '::browser-complete{"a":{"b":"}"}}')

trae_multi = "You are an interactive agent in   TraeCode that assists."
check("TraeCode multi-whitespace fingerprint detected and stripped",
      P.has_fingerprint(trae_multi)
      and P.sanitize_text(trae_multi) == "You are an interactive agent that assists.")

import wb_lingxi as LX
import wb_scheduler as SC
with tempfile.TemporaryDirectory() as tmpd2:
    lx_pool = LX.LingxiPool(tmpd2, {})
    lx_acc = LX.LingxiAccount({"user_id": "lx-1", "token": "t"}, lx_pool)
    check("LingxiAccount defines chat_base_url for egress backoff",
          isinstance(lx_acc.chat_base_url(), str) and lx_acc.chat_base_url().startswith("http"))

    calls_ub = []
    board_ub = UBD.UsageBoard(
        lambda: 1,
        lambda stop: None,
        lambda k, m, s, p: (calls_ub.append(m), ({"ok": len(calls_ub)}, {"p": len(calls_ub)}))[1],
        lambda e: None,
    )
    board_ub.request("today", None, None, force=True)
    with board_ub.condition:
        item_ub = board_ub.entries["today"]
        force_val = bool(item_ub["force"])
    board_ub.start()
    __import__("time").sleep(0.15)
    board_ub.close()
    with board_ub.condition:
        cleared_force = not board_ub.entries["today"]["force"]
    check("UsageBoard resets item force after execution", force_val and cleared_force and len(calls_ub) == 1)

    with open(os.path.join(tmpd2, "settings.json"), "w") as sf:
        __import__("json").dump({"credits_refresh_hours": 0}, sf)
    class _StubAcc(A.Account):
        pass
    sa = _StubAcc({"uid": "sa-1", "accessToken": "tok"})
    sa.fetch_credits = lambda: (_ for _ in ()).throw(AssertionError("should not fetch when ttl==0"))
    ref0 = A.CreditsRefresher(_DummyPool(tmpd2, [sa]), warm_start=True, warm_gap=0.0)
    check("warm_sweep respects credits_refresh_hours==0", ref0.warm_sweep() == 0)

    class _MockAcc:
        uid = "cn-1"
        realm = "cn"
        account_banned = False
        expires_at = 9999999999
        def task_active(self): return True
        def is_enterprise(self): return False
        def can_checkin(self): return False
        def can_report_activity(self): return False
    sched = SC.Scheduler(_DummyPool(tmpd2, []))
    cflags = sched._account_cycle_flags(_MockAcc(), False, False, False, False, set(), False, run_claim=True)
    check("Scheduler _account_cycle_flags marks will_call when run_claim=True",
          isinstance(cflags, dict) and cflags.get("need_claim") and cflags.get("will_call"))

print()
print("PASS=%d FAIL=%d" % (PASS, FAIL))
sys.exit(1 if FAIL else 0)

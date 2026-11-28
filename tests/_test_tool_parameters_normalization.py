"""Regression tests for function parameters schema normalization (code 11129)
and tool_calls arguments serialization (code 11101).

Reported symptom:
Clients (e.g. Hermes Agent, OpenAI-compatible SDKs) defining zero-argument tools
emit `"parameters": {}` (missing `type: "object"`). The upstream Go struct validator
strictly rejects the request with HTTP 400:
    upstream 400: {"code":11129,"msg":"invalid function call parameters"}
    extError: {"code":"invalid_function_parameters", ...}
    displayMsg: {"zh":"工具定义不合规，请新建任务重试"}

Similar failures occur when:
  - parameters is empty dict or None
  - parameters specifies properties but omits `type: "object"`
  - required is None or a non-list string
  - history tool_calls function arguments is a dict instead of string

These tests verify:
  1. Parameters dictionary is normalized to have `type: "object"` and a valid `properties` dict.
  2. `required` field is validated into a clean list of strings or dropped.
  3. Empty `tools` array is stripped to avoid upstream rejecting empty tool list.
  4. Root-level legacy `functions` parameter is mapped to `tools`.
  5. In-history `tool_calls[].function.arguments` as a dict or None is properly serialized to JSON string.
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from _isolated_dirs import isolated_data_dirs  # noqa: E402
_TMP = isolated_data_dirs("wb-tool-params-norm-")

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


print("[1] Zero-argument tool parameters: {} gain type: object and properties: {}")
fn = {"name": "get_time", "description": "time", "parameters": {}}
P._normalize_tool_parameters(fn)
check("type is object", fn["parameters"].get("type") == "object", fn["parameters"])
check("properties is dict", isinstance(fn["parameters"].get("properties"), dict), fn["parameters"])

print()
print("[2] Missing type with properties gains type: object")
fn = {"name": "search", "parameters": {"properties": {"q": {"type": "string"}}}}
P._normalize_tool_parameters(fn)
check("type added", fn["parameters"].get("type") == "object", fn["parameters"])
check("properties preserved", "q" in fn["parameters"].get("properties", {}), fn["parameters"])

print()
print("[3] None or non-dict parameters normalized to valid object schema")
for val in (None, [], "str", True):
    fn = {"name": "test", "parameters": val}
    P._normalize_tool_parameters(fn)
    check("val=%r -> valid schema" % (val,),
          fn["parameters"] == {"type": "object", "properties": {}}, fn["parameters"])

print()
print("[4] required field cleaned up")
fn = {"name": "t1", "parameters": {"type": "object", "properties": {"a": {}}, "required": None}}
P._normalize_tool_parameters(fn)
check("required None dropped", "required" not in fn["parameters"], fn["parameters"])

fn = {"name": "t2", "parameters": {"type": "object", "properties": {"a": {}}, "required": "a"}}
P._normalize_tool_parameters(fn)
check("required string wrapped into list", fn["parameters"].get("required") == ["a"], fn["parameters"])

fn = {"name": "t3", "parameters": {"type": "object", "properties": {"a": {}, "b": {}}, "required": ["a", None, "b"]}}
P._normalize_tool_parameters(fn)
check("required list filtered None", fn["parameters"].get("required") == ["a", "b"], fn["parameters"])

print()
print("[5] normalize_tools end-to-end on payload")
obj = {
    "tools": [
        {"type": "function", "function": {"name": "fn1", "parameters": {}}},
        {"type": "function", "name": "fn2", "parameters": {}}
    ]
}
P.normalize_tools(obj)
check("fn1 normalized", obj["tools"][0]["function"]["parameters"] == {"type": "object", "properties": {}}, obj)
check("fn2 wrapped & normalized", obj["tools"][1]["function"]["parameters"] == {"type": "object", "properties": {}}, obj)

print()
print("[6] Empty tools list stripped")
obj = {"tools": []}
P.normalize_tools(obj)
check("empty tools popped", "tools" not in obj, obj)

print()
print("[7] Legacy functions mapped to tools")
obj = {
    "functions": [
        {"name": "legacy_fn", "parameters": {}}
    ]
}
P.normalize_tools(obj)
check("functions popped", "functions" not in obj, obj)
check("tools gained", "tools" in obj and len(obj["tools"]) == 1, obj)
check("legacy_fn parameters normalized", obj["tools"][0]["function"]["parameters"] == {"type": "object", "properties": {}}, obj)

print()
print("[8] sanitize_tool_calls: non-string arguments (dict, list, int, bool, None) serialized to string")
tool_calls = [
    {
        "id": "call_1",
        "type": "function",
        "function": {"name": "fn1", "arguments": {"city": "Beijing"}}
    },
    {
        "id": "call_2",
        "type": "function",
        "function": {"name": "fn2", "arguments": None}
    },
    {
        "id": "call_3",
        "type": "function",
        "function": {"name": "fn3", "arguments": "{\"city\":\"Shanghai\"}"}
    },
    {
        "id": "call_4",
        "type": "function",
        "function": {"name": "fn4", "arguments": [1, 2, "a"]}
    },
    {
        "id": "call_5",
        "type": "function",
        "function": {"name": "fn5", "arguments": 123}
    },
    {
        "id": "call_6",
        "type": "function",
        "function": {"name": "fn6", "arguments": True}
    }
]
res = P.sanitize_tool_calls(tool_calls)
check("dict arguments converted to JSON string", res[0]["function"]["arguments"] == '{"city": "Beijing"}', res[0]["function"]["arguments"])
check("None arguments converted to empty JSON object", res[1]["function"]["arguments"] == "{}", res[1]["function"]["arguments"])
check("string arguments untouched", res[2]["function"]["arguments"] == '{"city":"Shanghai"}', res[2]["function"]["arguments"])
check("list arguments converted to JSON string", res[3]["function"]["arguments"] == '[1, 2, "a"]', res[3]["function"]["arguments"])
check("int arguments converted to JSON string", res[4]["function"]["arguments"] == '123', res[4]["function"]["arguments"])
check("bool arguments converted to JSON string", res[5]["function"]["arguments"] == 'true', res[5]["function"]["arguments"])

print()
print("[9] Deep recursive normalization: python type aliases mapped to json schema types")
fn = {
    "name": "calc",
    "parameters": {
        "type": "dict",
        "properties": {
            "a": {"type": "int"},
            "b": {"type": "float"},
            "c": {"type": "str"},
            "d": {"type": "bool"},
            "items": {"type": "list", "items": {"type": "str"}}
        }
    }
}
P._normalize_tool_parameters(fn)
p = fn["parameters"]
check("dict mapped to object", p.get("type") == "object", p)
check("int mapped to integer", p["properties"]["a"].get("type") == "integer", p)
check("float mapped to number", p["properties"]["b"].get("type") == "number", p)
check("str mapped to string", p["properties"]["c"].get("type") == "string", p)
check("bool mapped to boolean", p["properties"]["d"].get("type") == "boolean", p)
check("list mapped to array and inner str to string", p["properties"]["items"].get("type") == "array" and p["properties"]["items"]["items"].get("type") == "string", p)

print()
print("[10] Deep recursive normalization: null description / title / format stripped")
fn = {
    "name": "nested_clean",
    "parameters": {
        "type": "object",
        "properties": {
            "top_val": {"type": "string", "description": None, "title": None},
            "sub": {
                "type": "object",
                "properties": {
                    "inner": {"type": "string", "description": None}
                }
            },
            "tags": {
                "type": "array",
                "items": {"type": "string", "description": None}
            }
        }
    }
}
P._normalize_tool_parameters(fn)
p = fn["parameters"]
check("top_val description stripped", "description" not in p["properties"]["top_val"], p)
check("top_val title stripped", "title" not in p["properties"]["top_val"], p)
check("sub.inner description stripped", "description" not in p["properties"]["sub"]["properties"]["inner"], p)
check("tags items description stripped", "description" not in p["properties"]["tags"]["items"], p)

print()
print("[11] Tuple items array unpacked into single dictionary")
fn = {
    "name": "tuple_tool",
    "parameters": {
        "type": "object",
        "properties": {
            "coords": {
                "type": "array",
                "items": [{"type": "number", "description": None}, {"type": "number"}]
            }
        }
    }
}
P._normalize_tool_parameters(fn)
p = fn["parameters"]
check("items converted to dict", isinstance(p["properties"]["coords"]["items"], dict), p)
check("items type preserved", p["properties"]["coords"]["items"].get("type") == "number", p)
check("items inner null description stripped", "description" not in p["properties"]["coords"]["items"], p)

print()
print("[12] Definitions / $defs and anyOf / oneOf recursively normalized")
fn = {
    "name": "defs_tool",
    "parameters": {
        "type": "object",
        "$defs": {
            "Config": {"type": "dict", "properties": {"timeout": {"type": "int", "description": None}}}
        },
        "properties": {
            "mode": {
                "anyOf": [
                    {"type": "str", "description": None},
                    {"type": "int"}
                ]
            }
        }
    }
}
P._normalize_tool_parameters(fn)
p = fn["parameters"]
check("$defs Config type mapped to object", p["$defs"]["Config"].get("type") == "object", p)
check("$defs timeout type mapped to integer", p["$defs"]["Config"]["properties"]["timeout"].get("type") == "integer", p)
check("$defs timeout null description stripped", "description" not in p["$defs"]["Config"]["properties"]["timeout"], p)
check("anyOf branch 0 mapped to string", p["properties"]["mode"]["anyOf"][0].get("type") == "string", p)
check("anyOf branch 0 null description stripped", "description" not in p["properties"]["mode"]["anyOf"][0], p)
check("anyOf branch 1 mapped to integer", p["properties"]["mode"]["anyOf"][1].get("type") == "integer", p)

print()
print("[13] Tools wrapping without type='function'")
obj = {
    "tools": [
        {"name": "bare_tool", "parameters": {"type": "object"}}
    ]
}
P.normalize_tools(obj)
check("bare_tool wrapped with function", "function" in obj["tools"][0], obj)
check("bare_tool type set to function", obj["tools"][0].get("type") == "function", obj)
check("bare_tool parameters normalized", obj["tools"][0]["function"]["parameters"].get("properties") == {}, obj)

print()
print("[14] Constraint keywords sent as strings are coerced (code 11129)")
fn = {"name": "t14", "parameters": {"type": "object", "properties": {
    "n": {"type": "integer", "minimum": "1", "maximum": "10"},
    "s": {"type": "string", "minLength": "1", "maxLength": "9"},
    "a": {"type": "array", "items": {"type": "string"},
          "minItems": "1", "maxItems": "5"},
    "f": {"type": "number", "exclusiveMinimum": "0",
          "exclusiveMaximum": "1", "multipleOf": "2"},
    "g": {"type": "number", "minimum": "1.5"},
}}}
P._normalize_tool_parameters(fn)
props = fn["parameters"]["properties"]
check("minimum '1' -> 1", props["n"].get("minimum") == 1, props["n"])
check("maximum '10' -> 10", props["n"].get("maximum") == 10, props["n"])
check("minLength '1' -> 1", props["s"].get("minLength") == 1, props["s"])
check("maxLength '9' -> 9", props["s"].get("maxLength") == 9, props["s"])
check("minItems '1' -> 1", props["a"].get("minItems") == 1, props["a"])
check("maxItems '5' -> 5", props["a"].get("maxItems") == 5, props["a"])
check("exclusiveMinimum '0' -> 0", props["f"].get("exclusiveMinimum") == 0, props["f"])
check("exclusiveMaximum '1' -> 1", props["f"].get("exclusiveMaximum") == 1, props["f"])
check("multipleOf '2' -> 2", props["f"].get("multipleOf") == 2, props["f"])
check("fractional string keeps its fraction", props["g"].get("minimum") == 1.5, props["g"])
check("integer stays integer, not float",
      isinstance(props["n"].get("minimum"), int), props["n"])

print()
print("[15] Unparseable numbers dropped; boolean keywords coerced")
fn = {"name": "t15", "parameters": {"type": "object", "properties": {
    "a": {"type": "integer", "minimum": "abc"},
    "b": {"type": "string", "maxLength": None},
    "c": {"type": "array", "items": {"type": "string"}, "uniqueItems": "true"},
    "d": {"type": "string", "deprecated": "false"},
}}}
fn["parameters"]["additionalProperties"] = "false"
P._normalize_tool_parameters(fn)
props = fn["parameters"]["properties"]
check("minimum 'abc' dropped", "minimum" not in props["a"], props["a"])
check("maxLength None dropped", "maxLength" not in props["b"], props["b"])
check("uniqueItems 'true' -> True", props["c"].get("uniqueItems") is True, props["c"])
check("deprecated 'false' -> False", props["d"].get("deprecated") is False, props["d"])
check("additionalProperties 'false' -> False",
      fn["parameters"].get("additionalProperties") is False, fn["parameters"])

fn = {"name": "t15b", "parameters": {"type": "object", "properties": {
    "a": {"type": "number", "minimum": "NaN"},
    "b": {"type": "number", "maximum": "Infinity"},
    "c": {"type": "number", "multipleOf": float("inf")},
}}}
P._normalize_tool_parameters(fn)
props = fn["parameters"]["properties"]
check("NaN string dropped", "minimum" not in props["a"], props["a"])
check("Infinity string dropped", "maximum" not in props["b"], props["b"])
check("infinite float dropped", "multipleOf" not in props["c"], props["c"])

print()
print("[16] enum / examples / string keywords")
fn = {"name": "t16", "parameters": {"type": "object", "properties": {
    "a": {"type": "string", "enum": "x"},
    "b": {"type": "string", "examples": None},
    "c": {"type": "string", "examples": ["x"]},
    "d": {"type": "string", "description": 5},
    "e": {"type": "string", "title": None},
    "f": {"type": "string", "format": 1},
}}}
P._normalize_tool_parameters(fn)
props = fn["parameters"]["properties"]
check("enum not a list dropped", "enum" not in props["a"], props["a"])
check("examples None dropped", "examples" not in props["b"], props["b"])
check("examples list kept", props["c"].get("examples") == ["x"], props["c"])
check("description 5 -> '5'", props["d"].get("description") == "5", props["d"])
check("title None dropped", "title" not in props["e"], props["e"])
check("format 1 -> '1'", props["f"].get("format") == "1", props["f"])

fn = {"name": "t16b", "description": 7, "parameters": {"type": "object"}}
P._normalize_tool_parameters(fn)
check("tool description 7 -> '7'", fn.get("description") == "7", fn)

print()
print("[17] Nested levels are hardened too")
fn = {"name": "t17", "parameters": {"type": "object", "properties": {
    "a": {"type": "string", "default": None},
    "outer": {"type": "object", "properties": {
        "inner": {"type": "array", "minItems": "2",
                  "items": {"type": "object", "properties": {
                      "n": {"type": "integer", "minimum": "0",
                            "examples": None}}}}}},
}}}
P._normalize_tool_parameters(fn)
props = fn["parameters"]["properties"]
check("default None dropped (step 1 already did this)",
      "default" not in props["a"], props["a"])
deep = props["outer"]["properties"]["inner"]
check("nested minItems '2' -> 2", deep.get("minItems") == 2, deep)
deep_item = deep["items"]["properties"]["n"]
check("nested minimum '0' -> 0", deep_item.get("minimum") == 0, deep_item)
check("nested examples None dropped", "examples" not in deep_item, deep_item)

print()
print("[18] Normalization is idempotent and leaves a valid schema untouched")
fn = {"name": "t18", "parameters": {"type": "object", "properties": {
    "city": {"type": "string", "description": "city", "minLength": 1},
    "days": {"type": "integer", "minimum": 1, "maximum": 7, "default": 3},
}, "required": ["city"]}}
P._normalize_tool_parameters(fn)
first = repr(fn["parameters"])
P._normalize_tool_parameters(fn)
check("second pass changes nothing", repr(fn["parameters"]) == first, fn["parameters"])
check("numeric minimum untouched", fn["parameters"]["properties"]["days"]["minimum"] == 1, fn)
check("default 3 untouched", fn["parameters"]["properties"]["days"]["default"] == 3, fn)
check("required untouched", fn["parameters"]["required"] == ["city"], fn)

print()
print("[19] Pattern normalization (JS \\u escapes -> RE2 \\x{...}, \\_, broken pattern drop)")
fn = {"name": "t19", "parameters": {"type": "object", "properties": {
    "path": {"type": "string", "pattern": r"^[^\uD800-\uDFFF]*$"},
    "brace_u": {"type": "string", "pattern": r"^\u{4E00}+$"},
    "escaped_us": {"type": "string", "pattern": r"x\_y"},
    "escaped_slash": {"type": "string", "pattern": r"^\\uD800$"},
    "even_underscore": {"type": "string", "pattern": r"\\_"},
    "posix": {"type": "string", "pattern": r"^[[:alpha:]]+$"},
    "broken": {"type": "string", "pattern": r"a\uD800("},
    "plain_broken": {"type": "string", "pattern": r"a("},
    "oob_u": {"type": "string", "pattern": r"^\u{110000}$"},
    "rev_range": {"type": "string", "pattern": r"^[\u005a-\u0041]+$"},
    "lookahead": {"type": "string", "pattern": r"^(?=a)b$"},
    "backref": {"type": "string", "pattern": r"^(a)\1$"},
    "class_backref": {"type": "string", "pattern": r"^[\1]+$"},
    "dict_prop": {"type": "object", "patternProperties": {
        r"^\u0061.*$": {"type": "int", "pattern": r"x\_y"},
        r"bad\uD800(": {"type": "string"},
    }},
    "all_bad_pp": {"type": "object", "patternProperties": {
        r"bad(": {"type": "string"},
    }},
}}}
P._normalize_tool_parameters(fn)
props = fn["parameters"]["properties"]
check("JS surrogate \\u -> RE2 \\x{...}",
      props["path"].get("pattern") == r"^[^\x{D800}-\x{DFFF}]*$", props["path"])
check("JS braced \\u{4E00} -> RE2 \\x{4E00}",
      props["brace_u"].get("pattern") == r"^\x{4E00}+$", props["brace_u"])
check("\\_ -> _", props["escaped_us"].get("pattern") == "x_y", props["escaped_us"])
check("literal backslash before u preserved",
      props["escaped_slash"].get("pattern") == r"^\\uD800$", props["escaped_slash"])
check("even \\\\_ preserved as \\\\_",
      props["even_underscore"].get("pattern") == r"\\_", props["even_underscore"])
check("RE2 POSIX [[:alpha:]] kept",
      props["posix"].get("pattern") == r"^[[:alpha:]]+$", props["posix"])
check("broken pattern with \\u dropped while keeping type",
      "pattern" not in props["broken"] and props["broken"].get("type") == "string", props["broken"])
check("plain broken pattern without \\u dropped",
      "pattern" not in props["plain_broken"] and props["plain_broken"].get("type") == "string", props["plain_broken"])
check("out-of-range \\u{110000} dropped",
      "pattern" not in props["oob_u"], props["oob_u"])
check("reversed class range dropped",
      "pattern" not in props["rev_range"], props["rev_range"])
check("lookahead rejected by RE2 guard",
      "pattern" not in props["lookahead"], props["lookahead"])
check("numeric backreference rejected by RE2 guard",
      "pattern" not in props["backref"], props["backref"])
check("class-local \\1 rejected by RE2 guard",
      "pattern" not in props["class_backref"], props["class_backref"])
pp = props["dict_prop"]["patternProperties"]
check("patternProperties key & value normalized and invalid key dropped",
      list(pp.keys()) == [r"^\x{0061}.*$"]
      and pp[r"^\x{0061}.*$"].get("type") == "integer"
      and pp[r"^\x{0061}.*$"].get("pattern") == "x_y", pp)
check("all-invalid patternProperties removes empty dict",
      "patternProperties" not in props["all_bad_pp"], props["all_bad_pp"])
check("upstream_error_code handles top-level, nested, empty str and ignores bool",
      P.upstream_error_code('{"code":11102,"msg":"not found"}') == 11102
      and P.upstream_error_code('{"error":{"code":"11102","message":"x"}}') == 11102
      and P.upstream_error_code('{"code":"","error":{"code":14401}}') == 14401
      and P.upstream_error_code('{"code":true}') is None
      and 11102 in P.MODEL_SCOPED_ERROR_CODES
      and 14401 in P.MODEL_SCOPED_ERROR_CODES)

print()
print("[20] Draft 2020-12 prefixItems / boolean subschemas / tool name strip / depth guard")
fn20 = {"name": "t20", "parameters": {"type": "object", "properties": {
    "tuple_false": {"type": "array", "prefixItems": [{"type": "number"}, {"type": "string"}], "items": False},
    "tuple_empty": {"type": "array", "prefixItems": [{"type": "integer"}], "items": []},
    "bare_false": {"type": "array", "items": False},
    "bool_prop": False,
    "mixed_anyof": {"anyOf": [True, False, {"type": "string"}]},
    "bool_pp": {"type": "object", "patternProperties": {"^x-": True, "^y-": {"type": "integer"}}},
}, "$defs": {"bad_bool": False, "good_def": {"type": "string"}}}}
P._normalize_tool_parameters(fn20)
p20 = fn20["parameters"]["properties"]
check("prefixItems + items=False promotes first item",
      p20["tuple_false"].get("items") == {"type": "number"} and "prefixItems" not in p20["tuple_false"], p20["tuple_false"])
check("prefixItems + items=[] promotes first item",
      p20["tuple_empty"].get("items") == {"type": "integer"} and "prefixItems" not in p20["tuple_empty"], p20["tuple_empty"])
check("bare items=False stripped", "items" not in p20["bare_false"], p20["bare_false"])
check("boolean property schema coerced to string", p20["bool_prop"] == {"type": "string"}, p20["bool_prop"])
check("anyOf drops boolean branches", p20["mixed_anyof"].get("anyOf") == [{"type": "string"}], p20["mixed_anyof"])
check("patternProperties drops boolean entries",
      list(p20["bool_pp"]["patternProperties"].keys()) == ["^y-"], p20["bool_pp"])
check("$defs drops boolean entries",
      list(fn20["parameters"]["$defs"].keys()) == ["good_def"], fn20["parameters"]["$defs"])

# Trimmed name write-back + sanitize_fingerprint=False option
obj20 = {"tools": [{"type": "function", "name": " valid_name ", "description": "You are Claude Code.", "parameters": {}}]}
P.normalize_tools(obj20, sanitize_fingerprint=False)
check("stripped tool name written back", obj20["tools"][0]["function"]["name"] == "valid_name", obj20)
check("sanitize_fingerprint=False preserves description",
      "Claude Code" in obj20["tools"][0]["function"]["description"], obj20)

# Deep recursion guard (40 levels must not raise RecursionError)
deep_s = {"type": "string"}
for _ in range(40):
    deep_s = {"type": "object", "properties": {"next": deep_s}}
P._deep_normalize_schema(deep_s)
check("40-level nested schema completes without RecursionError", deep_s.get("type") == "object")

print()
print("SUMMARY: PASS=%d FAIL=%d" % (PASS, FAIL))
sys.exit(1 if FAIL else 0)

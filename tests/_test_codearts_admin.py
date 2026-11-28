"""`/codearts/*` 管理端点：本地账号池的增删启停、OAuth 与设置。"""
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)
sys.path.insert(0, ROOT)

from _isolated_dirs import isolated_data_dirs  # noqa: E402

_TMP = isolated_data_dirs("wb-codearts-admin-")
ACCOUNTS = os.environ["ACCOUNTS_DIR"]

import wb_codearts as C  # noqa: E402
import wb_codearts_crypto as crypto  # noqa: E402
import wb_proxy  # noqa: E402
from _fake_codearts import start_server, stop_server  # noqa: E402

PASS = FAIL = 0


def check(label, cond, extra=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print("  [PASS] " + label)
    else:
        FAIL += 1
        print("  [FAIL] " + label + ("  " + str(extra) if extra else ""))


def call(method, path, payload=None, token=None, key=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["X-Panel-Token"] = token
    if key:
        headers["Authorization"] = "Bearer " + key
    data = None if payload is None else json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(HUB + path, data=data, headers=headers,
                                 method=method)
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            raw = resp.read().decode("utf-8", "replace")
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", "replace")
        try:
            return exc.code, json.loads(raw)
        except Exception:
            return exc.code, {"raw": raw}


srv, base, state = start_server()
C.SNAP_HOST = base
C.SNAP_MANAGER = base + "/snap-manager"
C.STS_HOST = base
C.BENEFIT_HOST = base
C.PORTAL_HOST = base + "/portal"

hub = wb_proxy.GatewayServer(("127.0.0.1", 0), wb_proxy.Handler)
threading.Thread(target=hub.serve_forever, daemon=True).start()
HUB = "http://127.0.0.1:%d" % hub.server_address[1]
HUB_PORT = hub.server_address[1]

try:
    wb_proxy.POOL = None
    wb_proxy.API_KEY = None
    C.save_config(ACCOUNTS, {"enabled": True})
    auth = {
        "user_id": "u1", "user_name": "账号一", "domain_id": "d1",
        "cloud_dragon_token": state.token,
        "access_key_id": state.api_key, "secret_access_key": state.secret_key,
        "expiration": state.expiration, "refresh_token": state.refresh_token,
        "code_verifier": "v", "client_id": C.CLIENT_ID,
        "dpop_private_key": crypto.jwk_from_keypair(*crypto.generate_keypair()),
    }
    C.pool_for(ACCOUNTS).add(C.save_auth(ACCOUNTS, auth))

    status, body = call("POST", "/panel/login", {"password": "admin"})
    check("panel login", status == 200 and body.get("token"), (status, body))
    token = body.get("token")

    print("== auth ==")
    status, body = call("GET", "/codearts/overview")
    check("overview without panel -> 401", status == 401, (status, body))
    status, body = call("POST", "/codearts/accounts/delete", {"uid": "u1"},
                        key="any-key")
    check("delete with api key only -> 401", status == 401, (status, body))
    status, body = call("GET", "/codearts/overview", token=token)
    check("overview with panel", status == 200, (status, body))
    check("overview accounts", len(body.get("accounts") or []) == 1, body)
    check("overview online", body.get("online") is True, body)
    check("overview no token leak", state.token not in json.dumps(body), body)

    print("== account actions ==")
    for action in ("disable", "enable", "clear-cooldown", "checkin"):
        status, body = call("POST", "/codearts/accounts/" + action,
                            {"uid": "u1"}, token=token)
        check("%s ok" % action, status == 200 and body.get("ok") is True,
              (status, body))
    check("account still in pool", C.pool_for(ACCOUNTS).get("u1") is not None)

    print("== account admin ==")
    status, body = call("POST", "/codearts/accounts/note",
                        {"uid": "u1", "note": "hello"}, token=token)
    check("note saved", status == 200 and body.get("note") == "hello",
          (status, body))
    status, body = call("POST", "/codearts/accounts/tasks",
                        {"uid": "u1", "enabled": False}, token=token)
    check("tasks disabled", status == 200
          and body.get("tasks_enabled") is False, (status, body))
    status, body = call("POST", "/codearts/accounts/test",
                        {"uid": "u1"}, token=token)
    check("account test", status == 200 and body.get("ok") is True,
          (status, body))
    status, body = call("POST", "/codearts/credits/refresh", {}, token=token)
    check("credits refresh", status == 200 and body.get("ok") is True,
          (status, body))
    status, body = call("GET", "/codearts/overview", token=token)
    acct = (body.get("accounts") or [{}])[0]
    check("overview note", acct.get("note") == "hello", acct)
    check("overview tasks flag", acct.get("tasks_enabled") is False, acct)

    print("== proxy slots ==")
    import wb_settings
    wb_settings.set_proxy_slots(ACCOUNTS, [
        {"id": "slot-1", "name": "one", "url": "http://127.0.0.1:7890",
         "enabled": True},
    ])
    status, body = call("POST", "/codearts/accounts/proxy",
                        {"uid": "u1", "slot_id": "slot-1"}, token=token)
    check("proxy bind ok", status == 200 and body.get("proxy_slot") == "slot-1",
          (status, body))
    check("proxy resolved", body.get("proxy") == "http://127.0.0.1:7890", body)
    check("proxy persisted",
          C.load_auths(ACCOUNTS)[0].get("proxySlot") == "slot-1",
          C.load_auths(ACCOUNTS)[0])
    status, body = call("POST", "/codearts/accounts/proxy",
                        {"uid": "u1", "slot_id": ""}, token=token)
    check("proxy direct ok", status == 200 and body.get("proxy_slot") == "",
          (status, body))
    check("proxy direct resolved", body.get("proxy") == "", body)
    status, body = call("POST", "/codearts/accounts/proxy",
                        {"uid": "nope", "slot_id": "slot-1"}, token=token)
    check("proxy unknown -> 404", status == 404, (status, body))
    status, body = call("POST", "/codearts/accounts/proxy",
                        {"slot_id": "slot-1"}, token=token)
    check("proxy missing uid -> 400", status == 400, (status, body))
    # Removing a slot must clear the CodeArts binding, like WorkBuddy.
    status, body = call("POST", "/codearts/accounts/proxy",
                        {"uid": "u1", "slot_id": "slot-1"}, token=token)
    status, body = call("POST", "/proxy/slots/save", {"slots": []}, token=token)
    check("proxy slots save", status == 200, (status, body))
    check("codearts binding cleared",
          not C.load_auths(ACCOUNTS)[0].get("proxySlot"),
          C.load_auths(ACCOUNTS)[0])
    check("codearts direct after removal",
          C.pool_for(ACCOUNTS).get("u1").proxy == "",
          C.pool_for(ACCOUNTS).get("u1").proxy)

    status, body = call("POST", "/codearts/accounts/enable", {}, token=token)
    check("missing uid -> 400", status == 400, (status, body))

    status, body = call("POST", "/codearts/keepalive", {}, token=token)
    check("keepalive", status == 200, (status, body))

    status, body = call("POST", "/codearts/models/refresh", {}, token=token)
    check("models refresh", status == 200 and body.get("models", 0) >= 3,
          (status, body))

    status, body = call("POST", "/codearts/test", {}, token=token)
    check("test connection", status == 200 and body.get("ok") is True,
          (status, body))

    print("== oauth ==")
    status, body = call("POST", "/codearts/accounts/oauth/start", {}, token=token)
    check("oauth start", status == 200 and body.get("session_id"), (status, body))
    session_id = body["session_id"]
    check("oauth url", "authorize" in body.get("auth_url", ""), body)
    status, body = call("POST", "/codearts/accounts/oauth/poll",
                        {"session_id": session_id}, token=token)
    check("oauth poll pending", status == 200 and body.get("status") == "pending",
          (status, body))
    status, body = call("POST", "/codearts/accounts/oauth/callback", {
        "session_id": session_id,
        "callback_url": "http://127.0.0.1:%d/oauth/callback?code=abc" % HUB_PORT,
    }, token=token)
    check("oauth callback done", status == 200 and body.get("status") == "done",
          (status, body))

    print("== browser callback ==")
    started = call("POST", "/codearts/accounts/oauth/start", {}, token=token)[1]
    try:
        urllib.request.urlopen(HUB + "/oauth/callback?code=abc", timeout=20)
        check("callback without session identifier rejected", False)
    except urllib.error.HTTPError as exc:
        check("callback without session identifier rejected", exc.code == 400, exc.code)
    query = urllib.parse.parse_qs(urllib.parse.urlsplit(started["auth_url"]).query)
    ticket = (query.get("ticket_id") or [""])[0]
    req = urllib.request.Request(
        HUB + "/oauth/callback?code=abc&ticket_id=" + urllib.parse.quote(ticket))
    with urllib.request.urlopen(req, timeout=20) as resp:
        html = resp.read().decode("utf-8", "replace")
    check("browser callback 200", resp.status == 200, resp.status)
    check("browser callback html", "登录成功" in html, html[:200])
    check("browser callback saved account",
          C.pool_for(ACCOUNTS).get("u1") is not None)

    print("== delete ==")
    status, body = call("POST", "/codearts/accounts/delete", {"uid": "nope"},
                        token=token)
    check("delete missing -> 404", status == 404, (status, body))
    status, body = call("POST", "/codearts/accounts/delete", {"uid": "u1"},
                        token=token)
    check("delete ok", status == 200 and body.get("deleted") is True,
          (status, body))
    check("account gone", C.pool_for(ACCOUNTS).get("u1") is None)
    check("auth file gone", C.load_auths(ACCOUNTS) == [])

    print("== settings ==")
    status, body = call("GET", "/settings", token=token)
    check("settings has codearts", isinstance(body.get("codearts"), dict), body)
    check("settings no secret", state.token not in json.dumps(body), body)
    check("settings codearts has no key", "api_key" not in body["codearts"], body)
    status, body = call("POST", "/settings/save", {
        "codearts": {"enabled": True, "max_concurrent": 2},
    }, token=token)
    check("settings save", status == 200, (status, body))
    check("settings max concurrent",
          body["codearts"].get("max_concurrent") == 2, body)
    print("== import & cross-process refresh protection ==")
    sample_v1 = {
        "format": "codearts-only/v1",
        "product": "codearts",
        "phone": "17017410732",
        "codearts": {
            "access_key_id": "AK-IMP-1",
            "secret_access_key": "SK-IMP-1",
            "security_token": "STS-IMP-1",
            "expiration": "2099-01-01T00:00:00Z",
            "refresh_token": "RT-IMP-1",
            "account_id": "01a1ee-import-01",
            "client_id": "CodeArts_Tui",
            "dpop": {"privateJwk": {"kty": "EC", "crv": "P-256", "d": "priv-d", "x": "px", "y": "py"}},
        },
    }
    bad_v1 = {"format": "codearts-only/v1", "codearts": {"account_id": "broken"}}
    status, body = call("POST", "/codearts/accounts/import", {
        "items": [sample_v1, bad_v1], "dryRun": True, "overwrite": False,
    }, token=token)
    check("import dryRun 200", status == 200 and body.get("dry_run") is True, (status, body))
    check("import dryRun added 1", len(body.get("added") or []) == 1, body)
    check("import dryRun invalid 1", len(body.get("invalid") or []) == 1, body)
    check("import dryRun did not persist",
          C.pool_for(wb_proxy.ACCOUNTS_DIR, trigger_auto=False).get("01a1ee-import-01") is None)

    status, body = call("POST", "/codearts/accounts/import", {
        "items": [sample_v1, dict(sample_v1)], "dryRun": False, "overwrite": False,
    }, token=token)
    check("import commit 200", status == 200, (status, body))
    check("import added 1 deduped 1",
          len(body.get("added") or []) == 1 and len(body.get("skipped") or []) == 1, body)
    imp_acct = C.pool_for(wb_proxy.ACCOUNTS_DIR, trigger_auto=False).get("01a1ee-import-01")
    check("import preserved client_id",
          imp_acct is not None and imp_acct.auth.get("client_id") == "CodeArts_Tui",
          getattr(imp_acct, "auth", None))
    check("import preserved dpop privateJwk",
          imp_acct is not None and (imp_acct.auth.get("dpop_private_key") or {}).get("d") == "priv-d",
          getattr(imp_acct, "auth", None))

    status, body = call("POST", "/codearts/accounts/import", {
        "items": [sample_v1], "dryRun": False, "overwrite": False,
    }, token=token)
    check("import duplicate skipped", len(body.get("skipped") or []) == 1, body)

    sample_v1_upd = json.loads(json.dumps(sample_v1))
    sample_v1_upd["codearts"]["security_token"] = "STS-IMP-2"
    status, body = call("POST", "/codearts/accounts/import", {
        "items": [sample_v1_upd], "dryRun": False, "overwrite": True,
    }, token=token)
    check("import overwrite updated", len(body.get("updated") or []) == 1, body)
    check("import overwrite stored new token",
          imp_acct.auth.get("cloud_dragon_token") == "STS-IMP-2", imp_acct.auth)

    # 模拟蓝绿重叠：磁盘已被另一个进程先刷新成 RT-DISK-NEW 与未过期时间，当前内存还是旧过期态，
    # `_ensure_token` 必须从磁盘同步且零次调用上游 `refresh_token_for`。
    imp_acct.auth["expiration"] = "2000-01-01T00:00:00Z"
    imp_acct.auth["refresh_token"] = "RT-OLD"
    disk_newer = dict(imp_acct.auth)
    disk_newer["refresh_token"] = "RT-DISK-NEW"
    disk_newer["cloud_dragon_token"] = "STS-DISK-NEW"
    disk_newer["expiration"] = "2099-01-01T00:00:00Z"
    disk_newer["updated_at"] = int(time.time()) + 100
    C.save_auth(wb_proxy.ACCOUNTS_DIR, disk_newer)
    orig_refresh_fn = C.refresh_token_for
    refresh_calls = []
    C.refresh_token_for = lambda *a, **kw: refresh_calls.append(1)
    try:
        C._ensure_token(imp_acct)
    finally:
        C.refresh_token_for = orig_refresh_fn
    check("cross-process disk sync skips duplicate refresh",
          len(refresh_calls) == 0 and imp_acct.auth.get("refresh_token") == "RT-DISK-NEW",
          (refresh_calls, imp_acct.auth.get("refresh_token")))

    # JWT refresh_token 携带 client_id 时，即使外层 JSON 误标为 codearts-agent 也必须纠正；
    # 且 refresh_token_for 也优先采用 JWT 内的真实 client_id。
    import base64
    jwt_payload = base64.urlsafe_b64encode(
        json.dumps({"client_id": "CodeArts_Tui", "sub": "uid-jwt-cid"}).encode("utf-8")
    ).decode("ascii").rstrip("=")
    jwt_rt = "eyJhbGciOiJFUzI1NiJ9.%s.sig" % jwt_payload
    auth_fixed, err_fixed = C._normalize_import_item({
        "user_id": "uid-jwt-cid",
        "client_id": "codearts-agent",
        "refresh_token": jwt_rt,
        "cloud_dragon_token": "STS-JWT",
        "access_key_id": "AK",
        "secret_access_key": "SK",
        "expiration": "2099-01-01T00:00:00Z",
    })
    check("import resolves client_id from refresh_token JWT",
          err_fixed is None and (auth_fixed or {}).get("client_id") == "CodeArts_Tui",
          (auth_fixed, err_fixed))
    captured_forms = []
    orig_req_token = C.request_token
    C.request_token = lambda form, *a, **kw: (
        captured_forms.append(dict(form)) or {
            "user_id": "uid-jwt-cid",
            "user_name": "u",
            "domain_id": "d",
            "refresh_token": jwt_rt,
            "credentials": {
                "access_key_id": "AK",
                "secret_access_key": "SK",
                "security_token": "STS",
                "expiration": "2099-01-01T00:00:00Z",
            },
        }
    )
    try:
        tok_out = C.refresh_token_for({"client_id": "codearts-agent", "refresh_token": jwt_rt})
    finally:
        C.request_token = orig_req_token
    check("refresh_token_for sends JWT client_id",
          bool(captured_forms) and captured_forms[0].get("client_id") == "CodeArts_Tui"
          and tok_out.get("client_id") == "CodeArts_Tui",
          (captured_forms, tok_out))

    wb_proxy.CURRENT_REALM = "codearts"
    status, body = call("POST", "/settings/save", {
        "codearts": {"enabled": False},
    }, token=token)
    check("disable save", status == 200, (status, body))
    check("disable warning", "warning" in body, body)
    check("disable resets realm", wb_proxy.CURRENT_REALM == "intl",
          wb_proxy.CURRENT_REALM)
finally:
    try:
        hub.shutdown()
        hub.server_close()
    except Exception:
        pass
    stop_server(srv)

print("PASS=%d FAIL=%d" % (PASS, FAIL))
sys.exit(1 if FAIL else 0)

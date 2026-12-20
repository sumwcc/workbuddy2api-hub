# -*- coding: utf-8 -*-
"""CodeArts OAuth 回调的会话识别：华为云把 `ticket_id` 改名成 `state`。

背景（issue #734）：授权链接里带 `ticket_id=<32 hex>`，而华为云回调回来的是
`state=<同一个 hex>.pkg`。旧实现只认 `ticket_id` / `secret`，于是每一个真实
浏览器回调都会撞上「回调缺少会话标识」，用户必须自己拼 URL 才能登录。

本套件钉住三件事：`state` 能认出会话、`ticket_id` / `secret` 两种老形态不受影响、
以及「没有会话标识或用陌生标识」时仍然严格拒绝（不猜最近的 pending 会话）。
"""
import os
import sys
import urllib.parse

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)
sys.path.insert(0, ROOT)

from _isolated_dirs import isolated_data_dirs  # noqa: E402

_TMP = isolated_data_dirs("wb-codearts-oauth-state-")
ACCOUNTS = os.environ["ACCOUNTS_DIR"]

import wb_codearts as C  # noqa: E402

PASS = FAIL = 0


def check(label, cond, extra=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print("  [PASS] " + label)
    else:
        FAIL += 1
        print("  [FAIL] " + label + ("  " + str(extra) if extra else ""))


def reset_sessions():
    """清掉上一个用例留下的会话与试探缓存，避免串味。"""
    with C._OAUTH_LOCK:
        C._OAUTH_SESSIONS.clear()
        C._TRIAL_FAILED_CODES.clear()
        C._TRIAL_TIMESTAMPS.clear()


def new_session():
    cfg = C.load_config(ACCOUNTS)
    started = C.oauth_start(cfg, port=8789)
    with C._OAUTH_LOCK:
        session = C._OAUTH_SESSIONS[started["session_id"]]
    return cfg, started, session


def call(cfg, query_string):
    """模拟浏览器 GET /oauth/callback?<query_string>，返回 (status, html)。"""
    query = urllib.parse.parse_qs(query_string, keep_blank_values=True)
    return C.oauth_callback_get(cfg, query)


print("CodeArts OAuth 回调：state 作为 ticket_id 别名")

# --- 1. state -> 候选 ticket_id 的展开 --------------------------------------
check("`<hex>.pkg` 展开出裸 hex 与原文两种候选",
      C._state_candidates("abc123.pkg") == ["abc123", "abc123.pkg"],
      C._state_candidates("abc123.pkg"))
check("裸 hex 只有一种候选",
      C._state_candidates("cc7e7f9ea201009221489b09a8fe2fcc")
      == ["cc7e7f9ea201009221489b09a8fe2fcc"])
check("空串没有候选", C._state_candidates("") == [])
check("None 没有候选", C._state_candidates(None) == [])

# --- 2. 华为云的真实回调形态：只有 state + code ------------------------------
reset_sessions()
cfg, started, session = new_session()
status, html = call(cfg, "code=FAKE_CODE&state=%s.pkg" % session.ticket_id)
check("state 形态命中会话（不再报缺少会话标识）",
      "缺少会话标识" not in html, html[:120])
check("state 形态走到兑换分支（假 code 被上游拒，说明会话已认出）",
      status == 400 and "登录失败" in html, (status, html[:160]))
check("会话状态被标成 error 而不是停在 pending", session.status == "error")

# --- 3. state 原样回传（不带 .pkg）也能命中 ---------------------------------
reset_sessions()
cfg, started, session = new_session()
status, html = call(cfg, "code=FAKE_CODE&state=%s" % session.ticket_id)
check("state 裸 hex 也能命中",
      "缺少会话标识" not in html and "登录失败" in html, (status, html[:160]))

# --- 4. 仍然兼容原始的 ticket_id 形态 ---------------------------------------
reset_sessions()
cfg, started, session = new_session()
status, html = call(cfg, "code=FAKE_CODE&ticket_id=%s" % session.ticket_id)
check("ticket_id 形态照旧可用",
      "缺少会话标识" not in html and "登录失败" in html, (status, html[:160]))

# --- 5. 陌生 state (.pkg) 必须拒绝，且绝不外呼 _exchange_session ---------------
reset_sessions()
cfg, started, session = new_session()
pkg_calls = []
_orig_ex5 = C._exchange_session
C._exchange_session = lambda *a, **kw: pkg_calls.append(a)
try:
    status, html = call(cfg, "code=FAKE_CODE&state=deadbeefdeadbeefdeadbeefdeadbeef.pkg")
finally:
    C._exchange_session = _orig_ex5
check("陌生 state 被拒（不会登进别人的会话）",
      status == 400 and "会话不存在" in html, (status, html[:160]))
check("陌生 .pkg state 绝不外呼 _exchange_session",
      len(pkg_calls) == 0, pkg_calls)
check("陌生 state 不影响原会话状态",
      session.status == "pending", session.status)

# --- 6. 完全没有会话标识时必须报错，不能凭空造一个 --------------------------
reset_sessions()
cfg, started, session = new_session()
status, html = call(cfg, "code=FAKE_CODE")
check("有 pending 会话但无任何标识时仍拒绝（不猜）",
      status == 400 and "缺少会话标识" in html, (status, html[:160]))
check("拒绝后会话仍是 pending", session.status == "pending", session.status)

# --- 7. 零会话时同样报「缺少会话标识」 --------------------------------------
reset_sessions()
cfg = C.load_config(ACCOUNTS)
status, html = call(cfg, "code=FAKE_CODE")
check("无 pending 会话时也报「缺少会话标识」",
      status == 400 and "缺少会话标识" in html, (status, html[:160]))

# --- 8. secret 形态不受影响 --------------------------------------------------
reset_sessions()
cfg, started, session = new_session()
redirect = urllib.parse.quote("https://codearts.huaweicloud.com/portal/x", safe="")
status, html = call(cfg, "secret=%s&redirect=%s" % (session.secret, redirect))
check("secret + redirect 形态照旧走「继续授权」",
      status == 200 and "正在继续华为云授权" in html, (status, html[:160]))

# --- 9. 华为云 2026-11 随机 72 位 hex state：按 PKCE 密码学匹配唯一会话 ------
reset_sessions()
cfg, _, s_old = new_session()
_, _, s_new = new_session()
s_old.created_at -= 10.0
orig_exchange = C._exchange_session
trial_calls = []


def _fake_pkce_exchange(config, cand, code, timeout=30.0):
    trial_calls.append((cand.id, code, timeout))
    if code == "TRANSIENT_ERR":
        raise C.CodeArtsUnavailable("upstream timeout")
    # 模拟华为云按 PKCE code_verifier 校验：只有 s_old 能兑换成功
    if cand is s_old and code == "REAL_PKCE_CODE":
        cand.status = "done"
        cand.message = "登录成功：demo"
        return {"uid": "demo"}
    raise C.CodeArtsBadRequest("invalid_grant: pkce verifier mismatch")


C._exchange_session = _fake_pkce_exchange
try:
    rand_state = "a" * 72
    status, html = call(cfg, "code=REAL_PKCE_CODE&state=%s" % rand_state)
    check("随机 72 位 state 命中真正匹配 PKCE 的 pending 会话",
          status == 200 and "登录成功" in html, (status, html[:160]))
    check("试探兑换使用 8s 短超时",
          all(t == C._TRIAL_TIMEOUT_SECONDS for _, _, t in trial_calls), trial_calls)
    check("命中的会话被标为 done", s_old.status == "done", s_old.status)
    check("未命中的另一 pending 会话不受污染", s_new.status == "pending", s_new.status)
    # 显式传入错误 ticket_id 时仍严格拒绝，不触发 pending 试探
    trial_calls.clear()
    status_bad, html_bad = call(cfg, "code=REAL_PKCE_CODE&ticket_id=wrong_ticket")
    check("显式错误 ticket_id 不走随机 state 兜底",
          status_bad == 400 and "会话不存在" in html_bad and not trial_calls,
          (status_bad, html_bad[:160], trial_calls))
    # 假 code 全候选 400 后写入失败缓存，重复重放不再外呼
    trial_calls.clear()
    call(cfg, "code=BOGUS_REPLAY&state=%s" % rand_state)
    first_n = len(trial_calls)
    call(cfg, "code=BOGUS_REPLAY&state=%s" % rand_state)
    check("失败 code 缓存阻断重放外呼放大",
          first_n == 1 and len(trial_calls) == 1, (first_n, len(trial_calls)))
    # 遇 5xx/超时 (CodeArtsUnavailable) 立即中止试探，不串行打满剩余候选
    _, _, s_extra = new_session()
    trial_calls.clear()
    call(cfg, "code=TRANSIENT_ERR&state=%s" % rand_state)
    check("遇上游 5xx/超时立即中止试探",
          len(trial_calls) == 1, len(trial_calls))
    # 并发认领保护：in_exchange=True 时精确回调返回 409 且不把会话写坏为 error
    s_new.in_exchange = True
    st_busy, _ = call(cfg, "code=REAL_PKCE_CODE&ticket_id=%s" % s_new.ticket_id)
    s_new.in_exchange = False
    check("并发兑换中返回 409 且保持 pending",
          st_busy == 409 and s_new.status == "pending", (st_busy, s_new.status))
finally:
    C._exchange_session = orig_exchange

print()
print("PASS=%d FAIL=%d" % (PASS, FAIL))
sys.exit(1 if FAIL else 0)

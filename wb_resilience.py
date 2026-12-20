#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Reusable stdlib-only resilience primitives for multi-account upstream pools.

Centralizes concurrency-safe smart hedging, safe socket aborting, poison-pill
detection on reused keep-alive sockets, hard invalid-API-key classification,
and finite-safe float clamping so every provider realm shares one battle-tested
implementation instead of duplicating subtle locking logic.
"""

import math
import socket
import threading
import time


_INVALID_API_KEY_PATTERNS = (
    "invalid api",
    "invalid_api_key",
    "api key not valid",
    "incorrect api key",
    "invalid token",
)


def clamped_float(val, default, lo, hi):
    """Clamp numeric input to ``[lo, hi]``, rejecting bools, NaN, Inf, and overflow."""
    if isinstance(val, bool) or val is None:
        return float(default)
    try:
        num = float(val)
    except (TypeError, ValueError, OverflowError):
        return float(default)
    if not math.isfinite(num):
        return float(default)
    return max(float(lo), min(float(hi), num))


def is_hard_invalid_api_key_message(msg):
    """Return True only for unambiguous invalid-API-key errors (never bare 'unauthorized')."""
    low = str(msg or "").lower()
    return any(tok in low for tok in _INVALID_API_KEY_PATTERNS)


def is_poison_pill_reused_error(exc, codes=("empty_stream", "network_error")):
    """Return True when a transient failure hit a reused keep-alive connection."""
    return (
        getattr(exc, "_wb_pool_reused", False) is True
        and getattr(exc, "code", "") in codes
    )


def abort_raw_response(raw_resp):
    """Wake a blocked worker reading ``raw_resp`` without racing ``SSLSocket._sslobj``.

    Calls ``socket.socket.shutdown(sock, SHUT_RDWR)`` directly (bypassing
    ``ssl.SSLSocket.shutdown()``, which clears ``_sslobj = None`` without a lock)
    and deliberately leaves ``raw_resp.close()`` to the owning worker's ``finally``.
    Note: after ``race_lock`` is released, ``shutdown()`` and the worker's
    ``close()`` are not OS-atomic; a theoretical microsecond fd-reuse race can
    only hit an already-closed fd (``EBADF`` is swallowed harmlessly).
    """
    if raw_resp is None:
        return
    try:
        fp = getattr(raw_resp, "fp", None)
        raw_io = getattr(fp, "raw", None) if fp is not None else None
        sock = getattr(raw_io, "_sock", None) if raw_io is not None else None
        if sock is not None:
            socket.socket.shutdown(sock, socket.SHUT_RDWR)
    except Exception:
        pass


def _uid_tag(acct):
    return str(getattr(acct, "uid", "") or "")[:12]


def _emit_log(on_log, msg, level="INFO"):
    if on_log is None:
        return
    try:
        on_log(msg, level)
    except Exception:
        pass


def _make_hedge_leg(leg_num, acct, bucket, started_mono, timeout_s, leg_deadline):
    return {
        "num": leg_num,
        "acct": acct,
        "bucket": bucket,
        "started_mono": started_mono,
        "timeout": timeout_s,
        "deadline": leg_deadline,
        "raw_resp": None,
        "stream": None,
        "ok": False,
        "exc": None,
        "is_bad_request": False,
        "is_preflight_io": False,
        "done": threading.Event(),
    }


def _collect_abort_handles_locked(aborted_ids, keep_num, legs):
    """Mark all legs except ``keep_num`` aborted while caller holds ``race_lock``."""
    handles = []
    for leg in legs:
        if leg["num"] != keep_num:
            aborted_ids.add(leg["num"])
            if leg["raw_resp"] is not None:
                handles.append(leg["raw_resp"])
    return handles


def _abort_raw_handles(handles):
    for raw_resp in handles:
        abort_raw_response(raw_resp)


def _release_worker_resources(acct, raw_resp, stream, release_account):
    if stream is not None:
        try:
            stream._suppress_session_touch = True
        except Exception:
            pass
        stream.close()  # stream.close() releases the account slot
        return
    if raw_resp is not None:
        try:
            raw_resp.close()
        except Exception:
            pass
    release_account(acct)


def _run_leg_worker(
    leg,
    legs_list,
    race_lock,
    aborted_ids,
    winner_box,
    any_done,
    execute_leg,
    release_account,
    wrap_unexpected_exc,
):
    acct = leg["acct"]
    raw_resp = None
    stream = None
    transferred = False
    try:
        with race_lock:
            if leg["num"] in aborted_ids:
                return

        def _is_aborted():
            with race_lock:
                return leg["num"] in aborted_ids

        def _register_raw(resp):
            nonlocal raw_resp
            raw_resp = resp
            with race_lock:
                if leg["num"] in aborted_ids:
                    return False
                leg["raw_resp"] = resp
                return True

        def _claim_win(built_stream):
            nonlocal stream, transferred
            stream = built_stream
            with race_lock:
                if leg["num"] in aborted_ids or winner_box["leg"] is not None:
                    return False
                winner_box["leg"] = leg
                leg["ok"] = True
                leg["stream"] = built_stream
                transferred = True
                for other in legs_list:
                    if other["num"] != leg["num"]:
                        aborted_ids.add(other["num"])
                return True

        status_kind, exc_val, raw_used, stream_used = execute_leg(
            leg, _is_aborted, _register_raw, _claim_win
        )
        if raw_used is not None:
            raw_resp = raw_used
        if stream_used is not None:
            stream = stream_used
        if status_kind == "won" or exc_val is None or transferred:
            return
        with race_lock:
            if leg["num"] not in aborted_ids:
                leg["exc"] = exc_val
                if status_kind == "bad_request":
                    leg["is_bad_request"] = True
                elif status_kind == "preflight_io":
                    leg["is_preflight_io"] = True
    except Exception as exc:
        with race_lock:
            if not transferred and leg["num"] not in aborted_ids:
                leg["exc"] = wrap_unexpected_exc(exc)
    finally:
        with race_lock:
            leg["raw_resp"] = None if transferred else raw_resp
        if not transferred:
            _release_worker_resources(acct, raw_resp, stream, release_account)
        leg["done"].set()
        any_done.set()


def _maybe_spawn_backup(
    ctx,
    leg1,
    legs,
    timeout1,
    overall_deadline,
    hedge_delay,
    min_retry_window,
):
    if leg1["done"].wait(timeout=hedge_delay):
        return
    if (overall_deadline - time.monotonic()) < min_retry_window or leg1["done"].is_set():
        return
    picked2 = ctx["acquire_backup"](leg1["acct"])
    if picked2 is None:
        return
    acct2, bucket2 = picked2
    started2 = time.monotonic()
    rem_after_pick = overall_deadline - started2
    # Keep external predicates outside race_lock so race_lock remains a strict leaf lock.
    if (
        rem_after_pick < min_retry_window
        or leg1["done"].is_set()
        or not ctx["can_hedge_backup"](leg1["acct"], acct2, bucket2)
    ):
        ctx["release_account"](acct2)
        return
    leg2 = None
    with ctx["race_lock"]:
        if ctx["winner_box"]["leg"] is None and not leg1["done"].is_set():
            timeout2 = min(timeout1, rem_after_pick)
            leg2 = _make_hedge_leg(2, acct2, bucket2, started2, timeout2, started2 + timeout2)
            legs.append(leg2)
    if leg2 is None:
        ctx["release_account"](acct2)
        return
    t2 = threading.Thread(
        target=_run_leg_worker,
        args=(
            leg2, legs, ctx["race_lock"], ctx["aborted_ids"], ctx["winner_box"],
            ctx["any_done"], ctx["execute_leg"], ctx["release_account"],
            ctx["wrap_unexpected_exc"],
        ),
        daemon=True,
        name="%s-2" % ctx["thread_prefix"],
    )
    try:
        t2.start()
    except Exception as exc:
        with ctx["race_lock"]:
            if leg2 in legs:
                legs.remove(leg2)
        ctx["release_account"](acct2)
        _emit_log(
            ctx["on_log"],
            "%s hedge leg2 thread start failed: acct=%s err=%s"
            % (ctx["label"], _uid_tag(acct2), exc),
            level="WARN",
        )
        return
    if ctx["on_backup_committed"] is not None:
        ctx["on_backup_committed"](acct2, bucket2)
    _emit_log(
        ctx["on_log"],
        "%s hedge fired after %.1fs: model=%s leg1=%s leg2=%s rem=%.1fs"
        % (
            ctx["label"], hedge_delay, ctx["model"],
            _uid_tag(leg1["acct"]), _uid_tag(acct2), rem_after_pick,
        ),
    )


def _handle_winner(ctx, winner, legs, to_abort, started1):
    _abort_raw_handles(to_abort)
    for lg in legs:
        if lg["num"] != winner["num"] and lg["done"].is_set() and lg["exc"] is not None:
            ctx["on_leg_failure"](lg, preserve_last_exc=True, allow_demote=False)
    try:
        result = ctx["on_winner"](winner, legs)
    except Exception:
        _release_worker_resources(
            winner["acct"], winner["raw_resp"], winner["stream"], ctx["release_account"]
        )
        raise
    if len(legs) > 1:
        loser = legs[0] if winner["num"] == 2 else legs[1]
        _emit_log(
            ctx["on_log"],
            "%s hedge winner: leg=%d/%d model=%s winner=%s loser=%s elapsed=%dms"
            % (
                ctx["label"], winner["num"], len(legs), ctx["model"],
                _uid_tag(winner["acct"]), _uid_tag(loser["acct"]),
                int(round((time.monotonic() - started1) * 1000)),
            ),
        )
    return result, len(legs), "won"


def _await_race_outcome(ctx, legs, overall_deadline, started1):
    race_lock = ctx["race_lock"]
    aborted_ids = ctx["aborted_ids"]
    winner_box = ctx["winner_box"]
    any_done = ctx["any_done"]
    while True:
        any_done.clear()
        winner = None
        bad_leg = None
        timed_out = False
        all_done = False
        to_abort = []
        # Atomically decide winner vs bad_leg vs timeout while writing aborted_ids
        # so a late claim_win can never succeed after the coordinator gives up.
        with race_lock:
            winner = winner_box["leg"]
            if winner is not None:
                to_abort = _collect_abort_handles_locked(aborted_ids, winner["num"], legs)
            else:
                bad_leg = next(
                    (lg for lg in legs if lg["is_bad_request"] and lg["exc"] is not None),
                    None,
                )
                if bad_leg is not None:
                    to_abort = _collect_abort_handles_locked(aborted_ids, bad_leg["num"], legs)
                elif all(lg["done"].is_set() for lg in legs):
                    all_done = True
                elif time.monotonic() >= (overall_deadline + 0.5):
                    timed_out = True
                    to_abort = _collect_abort_handles_locked(aborted_ids, -1, legs)
        if winner is not None:
            return _handle_winner(ctx, winner, legs, to_abort, started1)
        if bad_leg is not None:
            _abort_raw_handles(to_abort)
            raise bad_leg["exc"]
        if all_done:
            for lg in legs:
                if lg["exc"] is not None:
                    ctx["on_leg_failure"](lg, preserve_last_exc=False, allow_demote=True)
            return None, len(legs), "all_failed"
        if timed_out:
            _abort_raw_handles(to_abort)
            for lg in legs:
                if lg["done"].is_set() and lg["exc"] is not None:
                    ctx["on_leg_failure"](lg, preserve_last_exc=False, allow_demote=True)
            return None, len(legs), "timeout"
        any_done.wait(timeout=0.05)


def run_hedged_race(
    leg1_acct,
    leg1_bucket,
    started1,
    timeout1,
    deadline1,
    overall_deadline,
    hedge_delay,
    min_retry_window,
    execute_leg,
    release_account,
    acquire_backup,
    can_hedge_backup,
    on_leg_failure,
    on_winner,
    wrap_unexpected_exc,
    on_backup_committed=None,
    on_log=None,
    label="upstream",
    model="",
    thread_prefix="hedge",
):
    """Race attempt 1 against at most one backup leg after ``hedge_delay``.

    Returns ``(winner_payload, consumed_legs, stop_reason)`` where
    ``stop_reason`` is one of ``"won"``, ``"timeout"``, ``"all_failed"``, or
    ``"start_failed"``. ``can_hedge_backup`` must be a pure predicate (no side
    effects); use ``on_backup_committed`` to record backup attempts once started.
    """
    ctx = {
        "race_lock": threading.Lock(),
        "any_done": threading.Event(),
        "winner_box": {"leg": None},
        "aborted_ids": set(),
        "execute_leg": execute_leg,
        "release_account": release_account,
        "acquire_backup": acquire_backup,
        "can_hedge_backup": can_hedge_backup,
        "on_backup_committed": on_backup_committed,
        "on_leg_failure": on_leg_failure,
        "on_winner": on_winner,
        "wrap_unexpected_exc": wrap_unexpected_exc,
        "on_log": on_log,
        "label": label,
        "model": model,
        "thread_prefix": thread_prefix,
    }
    leg1 = _make_hedge_leg(1, leg1_acct, leg1_bucket, started1, timeout1, deadline1)
    legs = [leg1]
    t1 = threading.Thread(
        target=_run_leg_worker,
        args=(
            leg1, legs, ctx["race_lock"], ctx["aborted_ids"], ctx["winner_box"],
            ctx["any_done"], execute_leg, release_account, wrap_unexpected_exc,
        ),
        daemon=True,
        name="%s-1" % thread_prefix,
    )
    try:
        t1.start()
    except Exception as exc:
        release_account(leg1_acct)
        leg1["exc"] = wrap_unexpected_exc(RuntimeError("无法启动对冲请求线程：%s" % exc))
        leg1["done"].set()
        on_leg_failure(leg1, preserve_last_exc=False, allow_demote=True)
        return None, len(legs), "start_failed"

    _maybe_spawn_backup(
        ctx, leg1, legs, timeout1, overall_deadline, hedge_delay, min_retry_window
    )
    return _await_race_outcome(ctx, legs, overall_deadline, started1)

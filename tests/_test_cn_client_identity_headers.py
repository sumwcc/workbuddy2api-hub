"""Tests for CN desktop X-Client-* identity headers & non-desktop stripping (5f23389)."""
import io
import json
import os
import sys
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import wb_accounts
import wb_identity
import wb_proxy
import wb_tasks
import wb_upstream_pool


def _make_account(realm="cn", product="workbuddy", uid="u-test"):
    return wb_accounts.Account({
        "uid": uid,
        "realm": realm,
        "product": product,
        "accessToken": "tok-" + uid,
        "refreshToken": "rtok-" + uid,
        "expiresAt": 4102444800,
    })


class _DummyResp(object):
    def __init__(self, obj):
        self._raw = json.dumps(obj).encode("utf-8")

    def read(self):
        return self._raw

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class CnClientIdentityHeaderTests(unittest.TestCase):
    def setUp(self):
        self._orig_env = os.environ.get(wb_identity.NO_CLIENT_IDENTITY_ENV)
        os.environ.pop(wb_identity.NO_CLIENT_IDENTITY_ENV, None)

    def tearDown(self):
        if self._orig_env is None:
            os.environ.pop(wb_identity.NO_CLIENT_IDENTITY_ENV, None)
        else:
            os.environ[wb_identity.NO_CLIENT_IDENTITY_ENV] = self._orig_env

    def test_cn_desktop_chat_and_media_inject_identity_headers(self):
        cn = _make_account(realm="cn", product="workbuddy")
        for purpose in ("chat", "media"):
            h = cn.headers(purpose=purpose)
            self.assertEqual(h.get("X-Client-Version"), wb_identity.desktop_version("cn"))
            self.assertEqual(h.get("X-Client-Platform"), "windows")
            self.assertEqual(h.get("X-Client-Product"), "WorkBuddy")

    def test_intl_and_cli_and_vscode_omit_client_identity(self):
        for realm, product in (
            ("intl", "workbuddy"),
            ("cn", "cli"),
            ("intl", "cli"),
            ("cn", "vscode"),
            ("intl", "vscode"),
        ):
            acct = _make_account(realm=realm, product=product)
            h = acct.headers(purpose="chat")
            for k in wb_identity.CLIENT_IDENTITY_HEADERS:
                self.assertNotIn(k, h, (realm, product, k))

    def test_cn_billing_refresh_and_remote_config_inject_identity(self):
        cn = _make_account(realm="cn")
        intl = _make_account(realm="intl")

        hb_cn = cn.headers(purpose="billing")
        self.assertEqual(hb_cn.get("X-Client-Version"), wb_identity.desktop_version("cn"))
        self.assertEqual(hb_cn.get("X-Client-Platform"), "windows")
        self.assertEqual(hb_cn.get("X-Client-Product"), "WorkBuddy")

        hb_intl = intl.headers(purpose="billing")
        for k in wb_identity.CLIENT_IDENTITY_HEADERS:
            self.assertNotIn(k, hb_intl)

        rc_cn = wb_proxy.remote_config_headers(cn, "cn")
        self.assertEqual(rc_cn.get("X-Client-Product"), "WorkBuddy")
        rc_intl = wb_proxy.remote_config_headers(intl, "intl")
        self.assertNotIn("X-Client-Product", rc_intl)

        seen_refresh = []
        with mock.patch.object(
            wb_accounts,
            "http_json",
            side_effect=lambda url, **kw: (
                seen_refresh.append(dict(kw.get("headers") or {}))
                or {"data": {"accessToken": "new-tok"}}
            ),
        ):
            self.assertTrue(cn._refresh_locked())
            self.assertTrue(intl._refresh_locked())
        self.assertEqual(seen_refresh[0].get("X-Client-Platform"), "windows")
        self.assertEqual(seen_refresh[0].get("X-Client-Product"), "WorkBuddy")
        for k in wb_identity.CLIENT_IDENTITY_HEADERS:
            self.assertNotIn(k, seen_refresh[1])

    def test_miniprogram_growth_paths_drop_desktop_identity(self):
        cn = _make_account(realm="cn", product="workbuddy")
        captured = []

        def fake_urlopen(req, timeout=15, proxy=""):
            captured.append(dict(req.header_items()))
            return _DummyResp({"code": 0, "data": {"tasks": [], "results": [], "credit": 0}})

        with mock.patch.object(wb_accounts, "urlopen", side_effect=fake_urlopen):
            wb_tasks.fetch_growth_tasks(cn, mp=True)
            wb_tasks.accept_tasks(cn, ["t1"], mp=True)
            wb_tasks.claim_task(cn, "t1", mp=True)
            wb_tasks.report_mp_events(cn, [{"eventCode": "mp_open"}])

        self.assertEqual(len(captured), 4)
        for hdrs in captured[:3]:
            lower = {k.lower(): v for k, v in hdrs.items()}
            self.assertEqual(lower.get("x-client-platform"), "miniprogram")
            self.assertNotIn("x-client-version", lower)
            self.assertNotIn("x-client-product", lower)

        mp_rep = {k.lower(): v for k, v in captured[3].items()}
        self.assertEqual(mp_rep.get("x-client-platform"), "mp-weixin")
        self.assertEqual(mp_rep.get("x-client-product"), "workbuddy-mp")
        self.assertEqual(mp_rep.get("x-client-version"), "2.4.0")

    def test_web_billing_drops_desktop_identity_before_setting_web(self):
        cn = _make_account(realm="cn")
        captured = []

        def fake_http_json(url, **kw):
            captured.append(dict(kw.get("headers") or {}))
            return {"code": 0, "data": {}}

        with mock.patch.object(wb_accounts, "http_json", side_effect=fake_http_json):
            cn._fetch_credits_cn_detailed()
            cn._fetch_tier_summary()

        self.assertGreaterEqual(len(captured), 2)
        for hdrs in captured:
            self.assertEqual(hdrs.get("X-Client-Platform"), "web")
            self.assertNotIn("X-Client-Version", hdrs)
            self.assertNotIn("X-Client-Product", hdrs)

    def test_escape_hatch_env_disables_client_identity(self):
        os.environ[wb_identity.NO_CLIENT_IDENTITY_ENV] = "1"
        cn = _make_account(realm="cn", product="workbuddy")
        for purpose in ("chat", "billing", "media"):
            h = cn.headers(purpose=purpose)
            for k in wb_identity.CLIENT_IDENTITY_HEADERS:
                self.assertNotIn(k, h)
        self.assertNotIn("X-Client-Product", wb_proxy.remote_config_headers(cn, "cn"))

    def test_canonical_header_names_registered(self):
        for low, want in (
            ("x-client-version", "X-Client-Version"),
            ("x-client-platform", "X-Client-Platform"),
            ("x-client-product", "X-Client-Product"),
        ):
            self.assertEqual(wb_upstream_pool._OFFICIAL_HEADER_SPELLING.get(low), want)


if __name__ == "__main__":
    unittest.main(verbosity=2)

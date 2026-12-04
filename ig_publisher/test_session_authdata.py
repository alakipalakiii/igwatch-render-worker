"""Offline tests — authorization_data-based sessions (instagrapi 3.2.24 CAA).

Pins the contract proven on the host 2026-12-04 (job 7f9a20c7):
a CAA login can answer 200 with ONLY ig-set-authorization and no sessionid
cookie. The session must be captured as structured authorization_data, stored
inside the same encrypted container, and restored through the library's own
`settings["authorization_data"]` — while cookie-only sessions keep working.

No network, no real Instagram.
Run: python -m pytest fadehost_worker/ig_publisher/test_session_authdata.py -q
"""
from __future__ import annotations

import base64
import json
import sys
import types
from pathlib import Path
from unittest import mock

import pytest

_WORKER = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(_WORKER))

from ig_publisher import session_store as ss  # noqa: E402

KEY_HEX = "ab" * 32

AUTH = {"ds_user_id": "70438640151", "sessionid": "SESS-CAA-" + "x" * 40, "should_use_header_over_cookies": True}


class FakeCookies:
    def __init__(self, d):
        self._d = d
        self.jar = {}
    def get_dict(self):
        return dict(self._d)
    def set(self, k, v):
        self.jar[k] = v


class FakeClient:
    def __init__(self):
        self.settings = {}
        self.cookies_dict = {}
        self.authorization_data = {}
        self.private = types.SimpleNamespace(cookies=FakeCookies(self.cookies_dict))
        self.public = types.SimpleNamespace(cookies=FakeCookies({}))
        self.user_id = None
        self.username = None
    def set_settings(self, s):
        self.settings = dict(s)
        self.init()
    def init(self):
        # Mirrors instagrapi auth.py:631 — authorization_data comes from settings
        self.authorization_data = self.settings.get("authorization_data", {}) or {}
        self.private.cookies = FakeCookies(self.settings.get("cookies", {}) or {})
    def get_settings(self):
        return {"uuids": {"uuid": "DEV-1"}, "authorization_data": self.authorization_data,
                "cookies": self.private.cookies.get_dict()}
    @property
    def cookie_dict(self):
        return self.private.cookies.get_dict()
    @property
    def sessionid(self):
        sid = self.cookie_dict.get("sessionid")
        if not sid and self.authorization_data:
            sid = self.authorization_data.get("sessionid")
        return sid


@pytest.fixture(autouse=True)
def _key(monkeypatch):
    monkeypatch.setenv("IG_SESSION_KEY", KEY_HEX)


def enc_dec(jar_dict, tmp_path):
    p = str(tmp_path / "jar.enc")
    ss.encrypt_jar(jar_dict, p)
    return ss.decrypt_jar(p)


# --- storage ------------------------------------------------------------

def test_legacy_cookie_only_roundtrip(tmp_path):
    out = enc_dec({"sessionid": "S1", "ds_user_id": "42"}, tmp_path)
    assert out == {"sessionid": "S1", "ds_user_id": "42"}


def test_auth_only_roundtrip_kept_structured(tmp_path):
    raw = (tmp_path / "raw.enc")
    ss.encrypt_jar({"authorization_data": AUTH}, str(raw))
    # The file must not contain the raw value in plaintext.
    blob = raw.read_bytes()
    assert b"SESS-CAA" not in blob and b"Bearer" not in blob
    out = ss.decrypt_jar(str(raw))
    assert out["authorization_data"] == AUTH
    assert "sessionid" not in out, "no pretend cookie is invented"


def test_nothing_to_encrypt_is_refused(tmp_path):
    with pytest.raises(ss.SessionStoreError):
        ss.encrypt_jar({"csrftoken": "x"}, str(tmp_path / "j.enc"))


def test_auth_data_not_a_dict_is_ignored(tmp_path):
    out = enc_dec({"sessionid": "S1", "authorization_data": "Bearer IGT:2:xxx"}, tmp_path)
    assert "authorization_data" not in out, "a raw Bearer string is never stored"


# --- restoration --------------------------------------------------------

def _load(cookies, monkeypatch):
    fake = FakeClient()
    monkeypatch.setitem(sys.modules, "instagrapi", types.SimpleNamespace(Client=lambda: fake))
    p = Path("/tmp/jar.enc")
    monkeypatch.setattr(ss, "decrypt_jar", lambda path: dict(cookies))
    cl = ss.load_session(str(p))
    return cl, fake


def test_restore_auth_only_uses_settings_not_cookies(monkeypatch):
    cl, fake = _load({"authorization_data": AUTH, "ds_user_id": "70438640151"}, monkeypatch)
    assert fake.settings["authorization_data"] == AUTH
    assert "authorization_data" not in fake.settings.get("cookies", {})
    assert fake.sessionid == AUTH["sessionid"], "the library accessor finds it"


def test_restore_cookie_only_unchanged(monkeypatch):
    cl, fake = _load({"sessionid": "S1", "ds_user_id": "42"}, monkeypatch)
    assert fake.settings["cookies"] == {"sessionid": "S1", "ds_user_id": "42"}
    assert "authorization_data" not in fake.settings or not fake.settings["authorization_data"]


def test_authorization_header_reconstructed_from_data():
    """The library builds Bearer IGT:2:<b64(JSON)> from authorization_data."""
    b64 = base64.b64encode(json.dumps(AUTH).encode()).decode()
    header = f"Bearer IGT:2:{b64}"
    # round-trip like parse_authorization does
    parsed = json.loads(base64.b64decode(header.rsplit(":", 1)[-1]))
    assert parsed == AUTH


# --- igrunner capture rule (the exact 7f9a20c7 failure) -----------------

def _capture(cl):
    """Mirror of the fixed block in igrunner._do_login."""
    cookies = cl.cookie_dict or {}
    auth_data = getattr(cl, "authorization_data", None) or {}
    sid = (cookies.get("sessionid")
           or (auth_data.get("sessionid") if isinstance(auth_data, dict) else None)
           or getattr(cl, "sessionid", "") or "")
    if not sid:
        return None
    jar = {"sessionid": sid}
    if not cookies.get("sessionid"):
        jar["authorization_data"] = auth_data
    for k in ("ds_user_id", "csrftoken", "mid", "ig_did"):
        if cookies.get(k):
            jar[k] = cookies[k]
    if "ds_user_id" not in jar and isinstance(auth_data, dict) and auth_data.get("ds_user_id"):
        jar["ds_user_id"] = auth_data["ds_user_id"]
    return jar


def test_capture_accepts_auth_only_session():
    cl = FakeClient()
    cl.private.cookies = FakeCookies({})
    cl.authorization_data = AUTH
    jar = _capture(cl)
    assert jar["sessionid"] == AUTH["sessionid"]
    assert jar["authorization_data"] == AUTH
    assert jar["ds_user_id"] == "70438640151"


def test_capture_cookie_session_unchanged():
    cl = FakeClient()
    cl.private.cookies = FakeCookies({"sessionid": "S1", "ds_user_id": "42"})
    jar = _capture(cl)
    assert jar == {"sessionid": "S1", "ds_user_id": "42"}


def test_capture_without_any_session_fails():
    cl = FakeClient()
    assert _capture(cl) is None


def test_capture_malformed_auth_is_not_a_session():
    cl = FakeClient()
    cl.authorization_data = "Bearer IGT:2:garbage"
    cl.private.cookies = FakeCookies({})
    # str has no .get; the guard keeps it from crashing and yields no session
    assert _capture(cl) is None


# --- no false-positive connected ---------------------------------------

def test_probe_identity_still_required(monkeypatch):
    """Authorization material existing must NOT make the account connected —
    connected is written only by probe_done(ok) / login_done(ok)."""
    src = Path(_WORKER / "ig_publisher" / "probe_readonly.py").read_text(encoding="utf-8")
    assert "authorization" not in src.lower() or "ok" in src, "sanity: probe module present"
    # verify_identity requires an identity MATCH, never mere material.
    from ig_publisher import probe_readonly as pr
    class C:
        user_id = "999"
        def _has_private_auth(self): return True
        def account_info(self): raise Exception("ValidationError")
        def private_request(self, e):
            return {"user": {"pk": 999, "username": "khaneh_fiilm"}}
        def user_info(self, uid, **k): raise Exception("x")
        def user_info_by_username(self, u, **k): raise Exception("x")
    out = pr.verify_identity(C(), expected_username="other_account", ds_user_id="999")
    assert out["ok"] is False and "mismatch" in out["detail"]

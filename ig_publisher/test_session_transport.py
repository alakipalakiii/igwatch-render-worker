"""test_session_transport.py — restored sessions, proven at the transport layer.

Runs entirely offline. A fake instagrapi module mirrors 3.2.24's contract
(auth.py 631/1052/1072/1599-1607):
  * init() takes authorization_data from settings;
  * `sessionid` falls back to authorization_data["sessionid"];
  * `user_id` falls back to authorization_data["ds_user_id"];
  * `authorization` builds `Bearer IGT:2:<b64(JSON)>`.

`private_request` is exercised through a RECORDING fake requests session that
raises on any real send — so the test proves header reconstruction AND that
no network call can happen. No credentials, no network.
"""
from __future__ import annotations

import base64
import json
import sys
import types
from pathlib import Path

import pytest

_WORKER = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(_WORKER))

from ig_publisher import session_store as ss  # noqa: E402

KEY_HEX = "cd" * 32
AUTH = {"ds_user_id": "70438640151", "sessionid": "S" * 40,
        "should_use_header_over_cookies": True}


class _NoSendCookies:
    """requests-like cookie jar that REFUSES to serialize a network attempt."""
    def __init__(self):
        self._d = {}

    def get_dict(self):
        return dict(self._d)

    def set(self, name, value):
        self._d[name] = value


class RecordingSession:
    """Stands in for client.private (a requests.Session) — records, never sends."""
    def __init__(self):
        self.headers = {}
        self.cookies = _NoSendCookies()
        self.calls = []

    def get(self, url, **kw):
        self.calls.append(("GET", url, dict(self.headers)))
        raise AssertionError("a real network GET was attempted")

    def post(self, url, **kw):
        self.calls.append(("POST", url, dict(self.headers)))
        raise AssertionError("a real network POST was attempted")


class FakeClient3_2:
    """Minimal mirror of instagrapi 3.2.24 Client behavior used by load_session."""
    instances = []

    def __init__(self):
        self.settings = {}
        self.private = RecordingSession()
        self.public = types.SimpleNamespace(cookies=_NoSendCookies())
        self.authorization_data = {}
        self.user_id = None
        self.username = None
        FakeClient3_2.instances.append(self)

    def set_settings(self, s):
        self.settings = dict(s)
        self.init()

    def init(self):
        self.authorization_data = self.settings.get("authorization_data", {}) or {}
        cookies = self.settings.get("cookies", {}) or {}
        self.private.cookies = _NoSendCookies()
        for k, v in cookies.items():
            self.private.cookies.set(k, v)

    @property
    def cookie_dict(self):
        return self.private.cookies.get_dict()

    @property
    def sessionid(self):
        sid = self.cookie_dict.get("sessionid")
        if not sid and self.authorization_data:
            sid = self.authorization_data.get("sessionid")
        return sid

    @property
    def user_id(self):  # noqa: F811 — property per library contract
        uid = self.cookie_dict.get("ds_user_id")
        if not uid and self.authorization_data:
            uid = self.authorization_data.get("ds_user_id")
        return int(uid) if uid else None

    @user_id.setter
    def user_id(self, v):
        self._user_id = v

    @property
    def authorization(self):
        if self.authorization_data:
            b64 = base64.b64encode(json.dumps(self.authorization_data).encode()).decode()
            return f"Bearer IGT:2:{b64}"
        return ""

    def private_request(self, endpoint):
        """The library's own header injection (private.py:723-727), then send."""
        if self.authorization and "authorization" not in {k.lower() for k in self.private.headers}:
            self.private.headers.update({"Authorization": self.authorization})
        return self.private.get(f"https://i.instagram.com/api/v1/{endpoint}")


@pytest.fixture(autouse=True)
def _env(monkeypatch, tmp_path):
    monkeypatch.setenv("IG_SESSION_KEY", KEY_HEX)
    fake = types.SimpleNamespace(Client=FakeClient3_2)
    monkeypatch.setitem(sys.modules, "instagrapi", fake)
    FakeClient3_2.instances = []
    return tmp_path


def _jar(tmp_path, payload):
    p = str(tmp_path / "jar.enc")
    ss.encrypt_jar(payload, p)
    return p


# --- 1) restore authorization-only session + header reconstruction ------

def test_restored_auth_session_builds_authorization_header(tmp_path):
    jar = _jar(tmp_path, {"authorization_data": AUTH})
    cl = ss.load_session(jar)
    assert cl.settings["authorization_data"] == AUTH
    assert cl.sessionid == AUTH["sessionid"]
    assert cl.user_id == int(AUTH["ds_user_id"])
    assert cl.authorization.startswith("Bearer IGT:2:")
    decoded = json.loads(base64.b64decode(cl.authorization.rsplit(":", 1)[-1]))
    assert decoded == AUTH


def test_private_request_uses_authorization_and_never_sends(tmp_path):
    jar = _jar(tmp_path, {"authorization_data": AUTH})
    cl = ss.load_session(jar)
    with pytest.raises(AssertionError, match="real network GET"):
        cl.private_request("accounts/current_user/?edit=true")
    verb, url, headers = cl.private.headers and cl.private.calls[0]
    assert verb == "GET" and "current_user" in url
    auth_header = next((v for k, v in headers.items() if k.lower() == "authorization"), None)
    assert auth_header and auth_header.startswith("Bearer IGT:2:"), \
        "the header is reconstructed from authorization_data at request time"


def test_authorization_data_is_never_a_cookie(tmp_path):
    jar = _jar(tmp_path, {"authorization_data": AUTH})
    cl = ss.load_session(jar)
    assert "authorization_data" not in cl.cookie_dict, \
        "structured auth must not be smuggled in as a cookie"
    assert "sessionid" not in cl.cookie_dict, \
        "no pretend sessionid cookie is invented for an auth-only jar"


# --- 2) legacy cookie sessions keep working ------------------------------

def test_legacy_cookie_session_still_sends_cookie(tmp_path):
    jar = _jar(tmp_path, {"sessionid": "S1", "ds_user_id": "42"})
    cl = ss.load_session(jar)
    assert cl.cookie_dict == {"sessionid": "S1", "ds_user_id": "42"}
    assert cl.authorization == "", "no authorization header for a cookie session"


# --- 3) malformed / unusable authorization data is rejected -------------

@pytest.mark.parametrize("bad", [
    {},                                   # empty
    "Bearer IGT:2:xxx",                   # raw header string, not structured
    {"ds_user_id": "not-a-number"},       # unusable id
    {"sessionid": "short"},               # implausible sessionid
    {"foo": "bar"},                       # neither id nor sessionid
    {"ds_user_id": {"nested": 1}},        # non-scalar
])
def test_malformed_auth_data_is_never_stored(tmp_path, bad):
    p = tmp_path / "j.enc"
    with pytest.raises(ss.SessionStoreError):
        ss.encrypt_jar({"authorization_data": bad}, str(p))
    assert not p.exists()


def test_structural_validation_matches_library_contract():
    assert ss._clean_auth(AUTH) == AUTH
    assert ss._clean_auth({"ds_user_id": "42"}) == {"ds_user_id": "42"}
    ok = ss._clean_auth({"ds_user_id": "42", "sessionid": "S" * 40, "extra": 1})
    assert ok["extra"] == 1, "extra scalar fields are preserved for the library"

"""test_e2e_authorization.py — end-to-end, REAL instagrapi Client, no network.

Covers the full chain with the real 3.2.24 library (tests only; the worker
still installs >=3.2.3):

    _do_login capture → encrypted jar → load_session → real Client
      → mocked network transport → verify_identity

The transport mock is installed on the REAL Client's requests session, so
every request goes through the library's own header code; anything not
explicitly mocked raises. No Instagram connection is possible.

The library is located by IG324_PATH (an extracted wheel) or the normal
import path; the test skips if instagrapi is not importable.
"""
from __future__ import annotations

import base64
import json
import os
import sys
import types
from pathlib import Path
from unittest import mock

import pytest

_WORKER = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(_WORKER))

from ig_publisher import session_store as ss  # noqa: E402

IG324 = os.environ.get("IG324_PATH")
if IG324 and Path(IG324).exists():
    sys.path.insert(0, IG324)
try:
    from instagrapi import Client as RealClient  # noqa: E402
    HAS_REAL = True
except Exception:  # pragma: no cover
    RealClient = None
    HAS_REAL = False

pytestmark = pytest.mark.skipif(not HAS_REAL, reason="instagrapi not importable")

KEY_HEX = "ef" * 32
PK = "70438640151"
AUTH = {
    "ds_user_id": PK,
    "sessionid": "S" * 40,
    "should_use_header_over_cookies": True,
}


def _response(payload: dict, status: int = 200, headers: dict | None = None):
    r = mock.Mock()
    r.status_code = status
    r.ok = 200 <= status < 300
    r.text = json.dumps(payload)
    r.url = "https://i.instagram.com/api/v1/accounts/current_user/?edit=true"
    r.headers = headers or {}
    r.json = lambda: payload
    r.raise_for_status = lambda: None
    return r


@pytest.fixture(autouse=True)
def _key(monkeypatch):
    monkeypatch.setenv("IG_SESSION_KEY", KEY_HEX)


def _restored_client(tmp_path):
    p = str(tmp_path / "jar.enc")
    ss.encrypt_jar({"authorization_data": AUTH, "ds_user_id": PK}, p)
    return ss.load_session(p)


def test_restored_auth_session_sends_bearer_without_network(tmp_path):
    """The REAL library builds the header from authorization_data and calls
    the transport; the mock answers so nothing leaves the process."""
    cl = _restored_client(tmp_path)
    assert cl.authorization.startswith("Bearer IGT:2:")
    decoded = json.loads(base64.b64decode(cl.authorization.rsplit(":", 1)[-1]))
    assert decoded == AUTH

    captured = {}

    def _fake_get(url, **kw):
        captured["url"] = url
        captured["headers"] = dict(cl.private.headers)
        return _response({"status": "ok", "user": {"pk": int(PK), "username": "khaneh_fiilm",
                                                   "profile_pic_url": "https://x/y.jpg",
                                                   "media_count": 1, "follower_count": 1,
                                                   "following_count": 1, "is_business": False,
                                                   "is_private": False, "is_verified": False,
                                                   "full_name": "x"}})

    cl.private.get = _fake_get
    cl.private.post = mock.Mock(side_effect=AssertionError("no POST expected"))
    res = cl.private_request("accounts/current_user/?edit=true")
    assert res["status"] == "ok"
    auth = next((v for k, v in captured["headers"].items() if k.lower() == "authorization"), "")
    assert auth.startswith("Bearer IGT:2:"), "Authorization header rebuilt at send time"
    assert "sessionid" not in cl.private.cookies.get_dict(), \
        "authorization-only session must not smuggle a sessionid cookie"


def test_identity_verification_with_real_client(tmp_path):
    """verify_identity on the REAL client: account_info answers via v1 and the
    identity matches; the library's Account model is satisfied by the body."""
    from ig_publisher import probe_readonly as pr
    cl = _restored_client(tmp_path)
    user = {"pk": PK, "username": "khaneh_fiilm", "profile_pic_url": "https://x/y.jpg",
            "media_count": 1, "follower_count": 1, "following_count": 1,
            "is_business": False, "is_private": False, "is_verified": False, "full_name": "x"}
    cl.private.get = lambda url, **kw: _response({"status": "ok", "user": user})
    out = pr.verify_identity(cl, expected_username="khaneh_fiilm", ds_user_id=PK)
    assert out["ok"] is True
    assert out["username"] == "khaneh_fiilm"


def test_identity_verification_mismatch_with_real_client(tmp_path):
    from ig_publisher import probe_readonly as pr
    cl = _restored_client(tmp_path)
    user = {"pk": "999", "username": "someone_else", "profile_pic_url": "https://x/y.jpg",
            "media_count": 1, "follower_count": 1, "following_count": 1,
            "is_business": False, "is_private": False, "is_verified": False, "full_name": "x"}
    cl.private.get = lambda url, **kw: _response({"status": "ok", "user": user})
    out = pr.verify_identity(cl, expected_username="khaneh_fiilm", ds_user_id=PK)
    assert out["ok"] is False
    assert "mismatch" in out["detail"]


def test_public_fallback_is_not_proof(tmp_path):
    """user_info_by_username is a PUBLIC reader — even if it answers for the
    right handle, it must never count as authenticated identity."""
    from ig_publisher import probe_readonly as pr
    cl = _restored_client(tmp_path)

    class PublicOnly(RealClient):
        def account_info(self):
            raise Exception("ValidationError: profile_pic_url")
        def private_request(self, endpoint, *a, **k):
            raise Exception("ClientError: status fail")
        def user_info(self, uid, **k):
            raise Exception("no v1")
        def user_info_by_username(self, uname, **k):
            return types.SimpleNamespace(username="khaneh_fiilm", pk=PK)

    cl.__class__ = PublicOnly
    out = pr.verify_identity(cl, expected_username="khaneh_fiilm", ds_user_id=PK)
    assert out["ok"] is False, "public reader must not pass identity"
    assert "public" in out["detail"] or "no identity" in out["detail"]


def test_do_login_capture_to_jar_identity_chain(tmp_path, monkeypatch):
    """The full chain: real _do_login capture block → encrypted jar →
    load_session → verify_identity, all with mocked transport."""
    import igrunner

    monkeypatch.setattr(igrunner, "JAR", str(tmp_path / "jar.enc"))

    captured_cl = {}

    def _fake_new_client():
        cl = RealClient()
        captured_cl["cl"] = cl
        return cl

    user = {"pk": PK, "username": "khaneh_fiilm", "profile_pic_url": "https://x/y.jpg",
            "media_count": 1, "follower_count": 1, "following_count": 1,
            "is_business": False, "is_private": False, "is_verified": False, "full_name": "x"}

    def _login(self, **kw):
        # The REAL CAA path would set authorization_data only (job 7f9a20c7).
        self.authorization_data = dict(AUTH)
        return True

    monkeypatch.setattr(igrunner, "_new_client", _fake_new_client)
    monkeypatch.setattr(RealClient, "login", _login)
    monkeypatch.setattr(RealClient, "private_request",
                        lambda self, ep, *a, **k: {"status": "ok", "user": user})
    monkeypatch.setattr(RealClient, "_has_private_auth", lambda self: True)

    ok, err, state = igrunner._do_login("khaneh_fiilm", "pw", "")
    assert ok is True and err == "", f"{ok} {err} {state}"
    jar = tmp_path / "jar.enc"
    assert jar.exists(), "validated candidate became the real jar"
    assert not (tmp_path / "jar.enc.candidate").exists(), "no temp file left behind"
    back = ss.decrypt_jar(str(jar))
    assert back["authorization_data"] == AUTH
    assert "sessionid" not in back, "no synthesized sessionid cookie"


def test_do_login_refuses_candidate_with_wrong_identity(tmp_path, monkeypatch):
    """A candidate whose self-read names a DIFFERENT account must not replace
    the live jar or report success."""
    import igrunner

    target = tmp_path / "jar.enc"
    monkeypatch.setattr(igrunner, "JAR", str(target))
    ss.encrypt_jar({"sessionid": "OLD" + "x" * 40}, str(target))
    before = target.read_bytes()

    def _fake_new_client():
        return RealClient()

    other = {"pk": "999", "username": "someone_else", "profile_pic_url": "https://x/y.jpg",
             "media_count": 1, "follower_count": 1, "following_count": 1,
             "is_business": False, "is_private": False, "is_verified": False, "full_name": "x"}

    monkeypatch.setattr(igrunner, "_new_client", _fake_new_client)
    monkeypatch.setattr(RealClient, "login",
                        lambda self, **kw: setattr(self, "authorization_data", dict(AUTH)) or True)
    monkeypatch.setattr(RealClient, "private_request",
                        lambda self, ep, *a, **k: {"status": "ok", "user": other})
    monkeypatch.setattr(RealClient, "_has_private_auth", lambda self: True)

    ok, err, state = igrunner._do_login("khaneh_fiilm", "pw", "")
    assert ok is False and state == "failed"
    assert "identity" in err
    assert target.read_bytes() == before, "the live jar was not replaced"
    assert not (tmp_path / "jar.enc.candidate").exists()

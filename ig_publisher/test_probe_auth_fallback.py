"""test_probe_auth_fallback.py — fail-closed when private auth cannot be proven.

Targeted regression for the final deploy: a client that does NOT expose
`_has_private_auth`, or whose accessor raises, must never be treated as
authenticated — the identity answer is refused even if it looks correct.
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from ig_publisher import probe_readonly as pr  # noqa: E402


class User:
    def __init__(self, username, pk):
        self.username = username
        self.pk = pk


class _Base:
    user_id = "999"
    def account_info(self):
        return User("khaneh_fiilm", "999")
    def private_request(self, ep):
        return {"user": {"pk": 999, "username": "khaneh_fiilm"}}


def test_missing_accessor_fails_closed():
    out = pr.verify_identity(_Base(), expected_username="khaneh_fiilm", ds_user_id="999")
    assert out["ok"] is False
    assert "private auth" in out["detail"] or "not a session proof" in out["detail"]


def test_raising_accessor_fails_closed():
    class Weird(_Base):
        def _has_private_auth(self):
            raise RuntimeError("accessor exploded")
    out = pr.verify_identity(Weird(), expected_username="khaneh_fiilm", ds_user_id="999")
    assert out["ok"] is False


def test_true_accessor_still_accepted():
    class Authed(_Base):
        def _has_private_auth(self):
            return True
    out = pr.verify_identity(Authed(), expected_username="khaneh_fiilm", ds_user_id="999")
    assert out["ok"] is True
    assert out["username"] == "khaneh_fiilm"

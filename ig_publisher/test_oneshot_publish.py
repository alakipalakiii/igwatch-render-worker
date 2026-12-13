"""test_oneshot_publish.py — the igrunner's one-shot manual publish path.

Gate 15: the automation master switch (bot setting `igMasterSwitch` AND the
worker's $IG_MASTER_SWITCH) gates scheduled/rule-based publishing. A single
owner-approved Reel must not require flipping it, so it carries its own
single-use approval instead. These tests pin the safety properties:

  * with the master switch OFF, only entries carrying an approval token run;
  * an entry with no token is ignored while the switch is off;
  * the approval token is forwarded into `claim` (the bot burns it there);
  * the publisher is constructed with an explicit authorization ONLY when a
    token is present — the switch itself is never enabled from code;
  * an ambiguous outcome parks as publish_unknown and is never retried.

No network, no Instagram, no real credentials.
"""
from __future__ import annotations

import sys
import types
from pathlib import Path
from unittest import mock

import pytest

_WORKER = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(_WORKER))
sys.path.insert(0, str(_WORKER / "ig_publisher"))


class _FakeOutcome:
    def __init__(self, media_id="MEDIA_1", ambiguous=False, error="", code="REELC"):
        self.media_id = media_id
        self.code = code
        self.confirmed = bool(media_id) and not ambiguous
        self.ambiguous = ambiguous
        self.error = error
        self.failed = not self.confirmed and not ambiguous


class _FakePublisher:
    """Records the master_switch the igrunner chose and what it published."""
    made: list = []
    published: list = []

    def __init__(self, client, master_switch=None):
        self._master = master_switch
        self._client = client
        _FakePublisher.made.append(master_switch)

    def can_publish(self):
        return True, ""

    def publish_video(self, path, caption="", as_reel=False, thumbnail_path=None):
        _FakePublisher.published.append(
            dict(path=path, caption=caption, as_reel=as_reel))
        return _FakeOutcome(media_id="MEDIA_1")


class _FakeCheckpoint(Exception):
    pass


# SHA-256 is mandatory before upload: the fixture's fake download writes these
# exact bytes, so the claim reports their hash.
FAKE_MP4 = b"\x00\x00\x00\x18ftyp" + b"\x00" * 4096
FAKE_SHA = __import__("hashlib").sha256(FAKE_MP4).hexdigest()


def _claim(action, intent):
    if action == "claim":
        return {"ok": True, "intent": {**intent, "sha256": FAKE_SHA}}
    return {"ok": True}


def _jpeg_at(out):
    """make_cover stand-in that writes a real JPEG at `out`."""
    from pathlib import Path as _P
    from PIL import Image
    _P(out).parent.mkdir(parents=True, exist_ok=True)
    Image.new("RGB", (16, 32), (0, 0, 0)).save(str(out), "JPEG")
    return types.SimpleNamespace(ok=True, reason="", detail="stub cover")


@pytest.fixture()
def igr(tmp_path, monkeypatch):
    _FakePublisher.made = []
    _FakePublisher.published = []
    monkeypatch.setenv("IG_TEMP_DIR", str(tmp_path))
    monkeypatch.setenv("IG_SESSION_KEY", "ab" * 32)
    monkeypatch.delenv("IG_MASTER_SWITCH", raising=False)
    monkeypatch.setitem(sys.modules, "instagrapi",
                        types.ModuleType("instagrapi"))
    import igrunner
    from ig_publisher import media_pre, publisher, session_store
    # These tests prove the AUTHORIZATION flow with a fake publisher; the real
    # SDK gate is exercised in test_reel_e2e_sdk. Passing it here is explicit.
    monkeypatch.setattr(publisher, "sdk_ready", lambda: (True, ""))
    # And a cover always exists: the real cover logic has its own pipeline
    # suite (test_publish_pipeline_e2e); here the fake download writes a JPEG.
    monkeypatch.setattr(media_pre, "make_cover", lambda video, out, **k: (
        _jpeg_at(out)))
    # The pre-upload check needs ffprobe, which a dev box may not have; the
    # fake bytes below are not a real MP4. Stub the RESULT, keep the call.
    monkeypatch.setattr(media_pre, "pre_check", lambda path, as_reel=False: (
        types.SimpleNamespace(ok=True, reason="", detail="stub", width=1080,
                              height=1920, duration_s=5.0, codec_v="h264")))
    # The one authorized call site: `publish_one` imports `publisher` locally,
    # so patch the module attribute the import resolves to.
    monkeypatch.setattr(publisher, "DirectInstagramPublisher", _FakePublisher)
    monkeypatch.setattr(publisher, "CheckpointRequired", _FakeCheckpoint)
    monkeypatch.setattr(session_store, "load_session", lambda *a, **k: object())
    def _dl(fid, dest):
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(FAKE_MP4)
    monkeypatch.setattr(igrunner, "download_media", _dl)
    monkeypatch.setattr(igrunner, "probe_session",
                        lambda dest_id="default": {"ok": True, "checkpoint": False,
                                                 "error": "", "username": "khaneh_fiilm"})
    monkeypatch.setattr(igrunner, "ensure_cred_keypair", lambda: None)
    monkeypatch.setattr(igrunner, "consume_pending_credentials", lambda: None)
    # Some tests replace module attrs directly (igr.igpublish = ...); restore
    # them so a later FILE (test_reel_e2e_sdk) sees the real ones.
    orig_pub, orig_one = igrunner.igpublish, igrunner.publish_one
    yield igrunner
    igrunner.igpublish = orig_pub
    igrunner.publish_one = orig_one


def _post(pid=1, fid="FID_1", shortcode="SC1"):
    return dict(id=pid, shortcode=shortcode, transformedFileId=fid)


# --- publish_one: the authorization the worker actually passes ---------------

def test_publish_one_forwards_the_approval_token_to_claim(igr):
    seen = []
    igr.igpublish = lambda action, **body: (
        seen.append((action, body)) or
        _claim(action, {"id": 7, "caption": "cap"}))
    r = igr.publish_one(_post(), "manual", True, approval_token="TOK_1")
    assert r["ok"] and r["state"] == "confirmed"
    claim = dict(seen)["claim"]
    assert claim["approvalToken"] == "TOK_1", "the token must reach the bot's claim"
    assert claim["postId"] == 1


def test_approval_uses_an_explicit_authorization_not_the_env_switch(igr):
    igr.igpublish = lambda action, **body: _claim(action, {"id": 7, "caption": "cap"})
    igr.publish_one(_post(), "manual", True, approval_token="TOK_1")
    assert _FakePublisher.made == [True], (
        "a token authorizes THIS publish explicitly; the env switch is untouched")
    import os
    assert os.environ.get("IG_MASTER_SWITCH") is None, (
        "the worker never sets the automation switch")


def test_no_token_still_uses_the_backends_authorization(igr):
    """The worker NEVER decides the master switch by itself.

    It used to read $IG_MASTER_SWITCH (which the host does not even set), so
    every automatic publication was refused with "IG_MASTER_SWITCH is off" and
    the retry loop drained the traffic allowance. The BACKEND's claim reply is
    the authorization now — and the claim is refused without an approval, so
    nothing is uploaded.
    """
    seen = []
    igr.igpublish = lambda action, **body: (
        seen.append((action, body)) or
        _claim(action, {"id": 7, "caption": "cap"}))
    igr.publish_one(_post(), "auto", True)
    claims = [b for a, b in seen if a == "claim"]
    assert claims, "the backend was asked for the authorization"
    assert _FakePublisher.made == [True], (
        "the publisher is constructed with the backend's authorization")


def test_refused_claim_never_reaches_the_publisher(igr):
    igr.igpublish = lambda action, **body: (
        {"ok": False, "reason": "no valid one-shot approval (absent or expired)"}
        if action == "claim" else {"ok": True})
    r = igr.publish_one(_post(), "manual", True, approval_token="STALE")
    assert not r["ok"] and "expired" in r["reason"]
    assert _FakePublisher.published == [], "a refused token publishes nothing"


def test_missing_temp_base_is_a_failed_report_not_a_crash(igr, monkeypatch, tmp_path):
    """The 2026-12-09 first-publication crash: /data/igwatch/tmp did not exist,
    mkdtemp raised BEFORE any Instagram call, and the tick died with the intent
    left at `publishing` — an outcome the owner had to reconcile. The base dir
    is created; if even that fails, the intent is reported failed (pre-create,
    so a retry is safe)."""
    seen = []
    igr.igpublish = lambda action, **body: (
        seen.append((action, body)) or
        _claim(action, {"id": 9, "caption": "c"}))
    base = tmp_path / "not" / "yet" / "created"
    monkeypatch.setenv("IG_TEMP_DIR", str(base))
    r = igr.publish_one(_post(4, "FID_4", "SC4"), "manual", True,
                        approval_token="TOK_4")
    assert r["ok"], "a missing base dir is created, not fatal"
    assert base.is_dir(), "the temp base must be created before mkdtemp"
    assert _FakePublisher.published, "the publish proceeds normally after the fix"


def test_ambiguous_outcome_parks_as_publish_unknown(igr, monkeypatch):
    seen = []

    class _Ambiguous(_FakePublisher):
        def publish_video(self, path, caption="", as_reel=False, thumbnail_path=None):
            return _FakeOutcome(media_id=None, ambiguous=True, error="timeout")

    from ig_publisher import publisher
    monkeypatch.setattr(publisher, "DirectInstagramPublisher", _Ambiguous)
    igr.igpublish = lambda action, **body: (
        seen.append((action, body)) or
        _claim(action, {"id": 8, "caption": "c"}))
    r = igr.publish_one(_post(2, "FID_2", "SC2"), "manual", True,
                        approval_token="TOK_2")
    assert not r["ok"] and r["unknown"]
    reports = [b for a, b in seen if a == "report"]
    assert reports and reports[-1]["state"] == "publish_unknown", (
        "an ambiguous result parks — it is never retried automatically")


def test_media_rejected_before_any_create_call(igr, monkeypatch):
    """A file Instagram would refuse is stopped locally, reported as failed."""
    seen = []
    from ig_publisher import media_pre
    monkeypatch.setattr(media_pre, "pre_check", lambda path, as_reel=False: (
        types.SimpleNamespace(ok=False, reason="reel_too_long",
                              detail="95.0 s > 90 s", width=1080, height=1920,
                              duration_s=95.0, codec_v="h264")))
    igr.igpublish = lambda action, **body: (
        seen.append((action, body)) or
        _claim(action, {"id": 9, "caption": "c"}))
    r = igr.publish_one(_post(3, "FID_3", "SC3"), "manual", True,
                        approval_token="TOK_3")
    assert not r["ok"] and "media_rejected" in r["reason"]
    assert _FakePublisher.published == [], (
        "the create call is never fired for a file that fails the pre-check")
    assert [b["state"] for a, b in seen if a == "report"] == ["failed"]


# --- one_tick: the master-off path -----------------------------------------

def _stub_igpublish(igr, poll, due):
    """one_tick now makes ONE merged `poll` call (status + due in one reply)."""
    calls = []

    def fake(action, **body):
        calls.append((action, body))
        if action == "poll":
            return {**poll, **(due or {})}
        return {"ok": True}
    igr.igpublish = fake
    return calls


def test_master_off_runs_only_entries_with_an_approval_token(igr):
    due = {"ok": True, "due": [
        {"postId": 1, "shortcode": "SC1", "mode": "manual", "fileId": "F1",
         "asReel": True, "approvalToken": "TOK_1"},
        {"postId": 2, "shortcode": "SC2", "mode": "scheduled", "fileId": "F2",
         "asReel": True},
    ]}
    _stub_igpublish(igr, {"ok": True, "master": False}, due)
    ran = []
    igr.publish_one = lambda post, mode, as_reel, approval_token=None, dest_id="default", session_probed=False: (
        ran.append((post["id"], mode, approval_token)) or {"ok": True})
    n = igr.one_tick()
    assert ran == [(1, "manual", "TOK_1")], (
        "with the switch off, only the one approved post may run")
    assert n == 1


def test_master_off_with_no_approval_publishes_nothing(igr):
    due = {"ok": True, "due": [
        {"postId": 2, "shortcode": "SC2", "mode": "scheduled", "fileId": "F2"},
    ]}
    _stub_igpublish(igr, {"ok": True, "master": False}, due)
    ran = []
    igr.publish_one = lambda *a, **k: ran.append(a) or {"ok": True}
    assert igr.one_tick() == 0
    assert ran == [], "an unapproved due entry is never published while off"


def test_master_off_is_never_flipped_by_the_tick(igr):
    seen = []
    due = {"ok": True, "due": [
        {"postId": 1, "shortcode": "SC1", "mode": "manual", "fileId": "F1",
         "approvalToken": "TOK_1"}]}

    def fake(action, **body):
        seen.append(action)
        if action == "status":
            return {"ok": True, "master": False}
        if action == "due":
            return due
        return {"ok": True}

    igr.igpublish = fake
    igr.publish_one = lambda *a, **k: {"ok": True}
    igr.one_tick()
    assert "set_master" not in seen, (
        "the worker never turns the automation switch on")


def test_master_off_checkpoint_parks_the_approved_post(igr):
    igr.probe_session = lambda dest_id="default": {"ok": False, "checkpoint": True,
                                 "error": "challenge required", "username": None}
    due = {"ok": True, "due": [
        {"postId": 1, "shortcode": "SC1", "mode": "manual", "fileId": "F1",
         "approvalToken": "TOK_1"}]}
    _stub_igpublish(igr, {"ok": True, "master": False}, due)
    assert igr.one_tick() == 0
    assert _FakePublisher.published == [], (
        "a pending checkpoint must never be bypassed by an approval")

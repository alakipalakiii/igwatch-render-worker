"""test_probe_frequency.py — the probe rate must NOT grow with the queue.

The production incident: Instagram restricted the account, and `_run_due`
probed the session ONCE PER QUEUED POST — 6 due posts meant 6 probes every
20 s, and the traffic allowance (1 GB/day) was gone. The fix groups the due
posts by destination and probes each destination at most ONCE per cycle.

These tests pin the contract:
  * 1, 6, 20 and 50 queued posts cost EXACTLY ONE probe per destination;
  * a restricted destination is skipped whole and reported ONCE (not per post);
  * a destination under cooldown is never probed (the poll excludes it);
  * the busy flag falls back to the idle interval when nothing is actionable.

Run:  python -I -m pytest ig_publisher/test_probe_frequency.py -q
"""
from __future__ import annotations

import sys
import types
from pathlib import Path

import pytest

_WORKER = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(_WORKER))
sys.path.insert(0, str(_WORKER / "ig_publisher"))


@pytest.fixture()
def igr(tmp_path, monkeypatch):
    monkeypatch.setenv("IG_TEMP_DIR", str(tmp_path))
    monkeypatch.setenv("IG_SESSION_KEY", "ab" * 32)
    monkeypatch.setitem(sys.modules, "instagrapi", types.ModuleType("instagrapi"))
    import igrunner
    monkeypatch.setattr(igrunner, "ensure_cred_keypair", lambda: None)
    monkeypatch.setattr(igrunner, "consume_pending_credentials", lambda: None)
    yield igrunner


def _due(n: int, dest_id: str = "default") -> list:
    return [{"postId": i, "shortcode": f"SC{i}", "mode": "auto", "destId": dest_id,
             "fileId": f"F{i}", "asReel": True} for i in range(n)]


def _probe_counter(igr, monkeypatch, probe=None):
    """Count the probes of one destination."""
    calls = []

    def _probe(dest_id="default"):
        calls.append(dest_id)
        return probe or {"ok": True, "checkpoint": False, "restricted": False,
                         "error": "", "username": "khaneh_fiilm"}
    monkeypatch.setattr(igr, "probe_session", _probe)
    return calls


# --- 1) the probe count is flat in the queue length -------------------------

@pytest.mark.parametrize("n", [1, 6, 20, 50])
def test_one_probe_per_destination_however_long_the_queue(igr, monkeypatch, n):
    """1, 6, 20 and 50 queued posts: exactly ONE probe, every time."""
    calls = _probe_counter(igr, monkeypatch)
    published = []
    monkeypatch.setattr(igr, "publish_one",
                        lambda post, mode, as_reel, approval_token=None,
                        dest_id="default", session_probed=False:
                        published.append(post["id"]) or {"ok": True})
    igr._run_due(_due(n))
    assert len(calls) == 1, f"{n} queued posts cost {len(calls)} probes"
    assert len(published) == n, "every queued post is still published"


def test_two_destinations_cost_two_probes(igr, monkeypatch):
    """The probe count follows the DESTINATIONS, not the posts."""
    calls = _probe_counter(igr, monkeypatch)
    monkeypatch.setattr(igr, "publish_one", lambda *a, **k: {"ok": True})
    due = _due(20, "default") + _due(30, "second")
    igr._run_due(due)
    assert sorted(calls) == ["default", "second"], calls


# --- 2) a restricted destination is skipped whole, and reported ONCE --------

def test_a_restricted_destination_is_reported_once_not_once_per_post(igr, monkeypatch):
    calls = _probe_counter(igr, monkeypatch, probe={
        "ok": False, "checkpoint": False, "restricted": True,
        "error": "restricted: FeedbackRequired", "retryAfterMs": 0,
        "username": None})
    reports = []
    monkeypatch.setattr(igr, "publish_one", lambda *a, **k: {"ok": True})
    monkeypatch.setattr(igr, "igpublish",
                        lambda action, **body: reports.append((action, body)) or {"ok": True})
    igr._run_due(_due(20))
    restricts = [b for a, b in reports if a == "restrict"]
    assert len(restricts) == 1, f"one notice per restriction, got {len(restricts)}"
    assert restricts[0]["destId"] == "default"


def test_a_restricted_destination_publishes_nothing(igr, monkeypatch):
    """Nothing reaches Instagram while the account is restricted."""
    _probe_counter(igr, monkeypatch, probe={
        "ok": False, "checkpoint": False, "restricted": True,
        "error": "restricted", "retryAfterMs": 0, "username": None})
    published = []
    monkeypatch.setattr(igr, "publish_one",
                        lambda post, *a, **k: published.append(post["id"]) or {"ok": True})
    monkeypatch.setattr(igr, "igpublish", lambda *a, **k: {"ok": True})
    igr._run_due(_due(6))
    assert published == [], "a restricted account publishes nothing"


# --- 3) the poll excludes a cooling destination from the busy flag ----------

def test_a_cooling_destination_keeps_the_worker_idle(igr, monkeypatch):
    """Nothing actionable → the worker returns to the idle interval."""
    monkeypatch.setattr(igr, "igpublish", lambda action, **body: (
        {"ok": True, "master": True, "auto": True,
         "due": _due(6), "cooling": ["default"], "credential": {"job": None}}
        if action == "poll" else {"ok": True}))
    monkeypatch.setattr(igr, "probe_session",
                        lambda dest_id="default": pytest.fail("a cooling destination must never be probed"))
    monkeypatch.setattr(igr, "publish_one", lambda *a, **k: pytest.fail("nothing may publish"))
    monkeypatch.setattr(igr, "tick_auto", lambda needed: None)
    igr.one_tick()
    assert igr._BUSY is False, "a cooling destination must not keep the worker busy"


def test_an_actionable_destination_keeps_the_worker_busy(igr, monkeypatch):
    monkeypatch.setattr(igr, "igpublish", lambda action, **body: (
        {"ok": True, "master": True, "auto": True,
         "due": _due(1), "cooling": [], "credential": {"job": None}}
        if action == "poll" else {"ok": True}))
    monkeypatch.setattr(igr, "tick_auto", lambda needed: None)
    monkeypatch.setattr(igr, "probe_session",
                        lambda dest_id="default": {"ok": True, "checkpoint": False,
                                                 "restricted": False, "error": ""})
    monkeypatch.setattr(igr, "publish_one", lambda *a, **k: {"ok": True})
    igr.one_tick()
    assert igr._BUSY is True, "an actionable destination keeps the worker busy"


# --- 4) publish_one does not probe again when the cycle already did ---------

def test_publish_one_skips_the_second_probe(igr, monkeypatch):
    """The cycle's probe is THE probe — a second one would grow with the queue."""
    calls = _probe_counter(igr, monkeypatch)
    monkeypatch.setattr(igr, "igpublish", lambda action, **body: (
        {"ok": True, "authorized": True, "destId": "default", "mode": "auto",
         "intent": {"id": 7, "caption": "c", "sha256": "x"}}
        if action == "claim" else {"ok": True}))
    monkeypatch.setattr(igr, "download_media",
                        lambda fid, dest: dest.write_bytes(b"\x00\x00\x00\x18ftyp"))
    from ig_publisher import publisher as pub_mod
    monkeypatch.setattr(pub_mod, "sdk_ready", lambda: (True, ""))

    class _Pub:
        def __init__(self, client, master_switch=None): pass
        def can_publish(self): return (True, "")
        def publish_video(self, *a, **k):
            o = pub_mod.PublishOutcome.ok("MEDIA", "CODE")
            return o
    monkeypatch.setattr(pub_mod, "DirectInstagramPublisher", _Pub)
    from ig_publisher import media_pre
    monkeypatch.setattr(media_pre, "pre_check", lambda path, as_reel=False: (
        types.SimpleNamespace(ok=True, reason="", detail="", width=1080,
                              height=1920, duration_s=5.0, codec_v="h264")))
    monkeypatch.setattr(media_pre, "make_cover", lambda video, out, **k: (
        types.SimpleNamespace(ok=True, reason="", detail="")))
    monkeypatch.setattr(media_pre, "validate_cover", lambda path: (
        types.SimpleNamespace(ok=True, reason="", detail="")))
    monkeypatch.setattr(igr, "jar_for", lambda dest_id="default": "/tmp/x.enc")

    igr.publish_one({"id": 1, "shortcode": "SC1", "transformedFileId": "F1",
                     "sha256": "x"}, "auto", True, dest_id="default",
                    session_probed=True)
    assert calls == [], "the cycle already probed this destination"

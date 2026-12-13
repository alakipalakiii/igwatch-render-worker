"""test_worker_contract.py — the WORKER half of the scheduling contract.

The production incident: the backend offered blocked jobs to the worker, and
the worker claimed them every 20 seconds — 42 claims for ONE post in 34
minutes, ~120 MB/hour, until the 1 GB/day allowance was gone.

This file tests the WORKER against the REAL backend contract (the real due
list shape, the real claim reply) and pins:

  * the worker claims ONLY what the backend offered;
  * ONE probe per destination per cycle, whatever the queue length;
  * the BUSY flag follows real work, not the queue size;
  * a platform 429 is honoured with a persistent backoff (no tight retry).

Run:  python -I -m pytest ig_publisher/test_worker_contract.py -q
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
    # The module-source cache is a network read; the tests never need it.
    monkeypatch.setattr(igrunner, "_mgr_sources", lambda refresh=False: {})
    yield igrunner


def _due(n: int, dest_id: str = "default") -> list:
    return [{"postId": i + 1, "shortcode": f"SC{i + 1}", "mode": "auto", "destId": dest_id,
             "fileId": f"F{i + 1}", "asReel": True} for i in range(n)]


# ── 1) the worker claims only what the backend offered ─────────────────────

def test_the_worker_claims_only_the_offered_entries(igr, monkeypatch):
    """A blocked job is NOT in the due list, so the worker cannot claim it."""
    offered = _due(3)
    claims = []
    monkeypatch.setattr(igr, "probe_session", lambda dest_id="default": {
        "ok": True, "checkpoint": False, "restricted": False, "error": ""})
    monkeypatch.setattr(igr, "publish_one",
                        lambda post, mode, as_reel, approval_token=None,
                        dest_id="default", session_probed=False:
                        claims.append(post["id"]) or {"ok": True})
    monkeypatch.setattr(igr, "igpublish", lambda *a, **k: {"ok": True})
    igr._run_due(offered)
    assert claims == [1, 2, 3], claims


def test_an_empty_due_list_costs_nothing(igr, monkeypatch):
    """The blocked-queue case: the backend offers nothing, so the worker does
    nothing — no probe, no claim, no download."""
    probes = []
    monkeypatch.setattr(igr, "probe_session",
                        lambda dest_id="default": probes.append(dest_id) or {"ok": True})
    monkeypatch.setattr(igr, "publish_one", lambda *a, **k: pytest.fail("nothing may publish"))
    assert igr._run_due([]) == 0
    assert probes == [], "an empty due list must cost no probe"


# ── 2) the probe frequency is bounded by the DESTINATIONS ──────────────────

@pytest.mark.parametrize("n", [1, 7, 20, 50])
def test_the_probe_count_is_flat_in_the_queue_length(igr, monkeypatch, n):
    """1, 7, 20 and 50 offered posts: exactly ONE probe, every time."""
    probes = []
    monkeypatch.setattr(igr, "probe_session", lambda dest_id="default": (
        probes.append(dest_id) or
        {"ok": True, "checkpoint": False, "restricted": False, "error": ""}))
    monkeypatch.setattr(igr, "publish_one", lambda *a, **k: {"ok": True})
    igr._run_due(_due(n))
    assert len(probes) == 1, f"{n} posts cost {len(probes)} probes"


def test_two_destinations_cost_two_probes(igr, monkeypatch):
    probes = []
    monkeypatch.setattr(igr, "probe_session", lambda dest_id="default": (
        probes.append(dest_id) or
        {"ok": True, "checkpoint": False, "restricted": False, "error": ""}))
    monkeypatch.setattr(igr, "publish_one", lambda *a, **k: {"ok": True})
    igr._run_due(_due(20, "default") + _due(30, "second"))
    assert sorted(probes) == ["default", "second"], probes


# ── 3) the BUSY flag follows real work ─────────────────────────────────────

def test_busy_is_false_when_the_backend_offers_nothing(igr, monkeypatch):
    """The blocked-queue case at the loop level: the poll returns no due
    entries, so the worker returns to the idle interval."""
    monkeypatch.setattr(igr, "igpublish", lambda action, **body: (
        {"ok": True, "master": True, "auto": True, "due": [], "cooling": [],
         "credential": {"job": None}}
        if action == "poll" else {"ok": True}))
    monkeypatch.setattr(igr, "tick_auto", lambda needed: None)
    monkeypatch.setattr(igr, "probe_session", lambda *a, **k: pytest.fail("no probe"))
    igr.one_tick()
    assert igr._BUSY is False, "nothing actionable ⇒ the worker must idle"


def test_busy_is_false_when_every_due_entry_is_cooling(igr, monkeypatch):
    monkeypatch.setattr(igr, "igpublish", lambda action, **body: (
        {"ok": True, "master": True, "auto": True, "due": _due(7),
         "cooling": ["default"], "credential": {"job": None}}
        if action == "poll" else {"ok": True}))
    monkeypatch.setattr(igr, "tick_auto", lambda needed: None)
    monkeypatch.setattr(igr, "probe_session", lambda *a, **k: pytest.fail("no probe"))
    igr.one_tick()
    assert igr._BUSY is False, "a cooling destination is not actionable"


def test_busy_is_true_when_work_is_offered(igr, monkeypatch):
    monkeypatch.setattr(igr, "igpublish", lambda action, **body: (
        {"ok": True, "master": True, "auto": True, "due": _due(1), "cooling": [],
         "credential": {"job": None}}
        if action == "poll" else {"ok": True}))
    monkeypatch.setattr(igr, "tick_auto", lambda needed: None)
    monkeypatch.setattr(igr, "probe_session", lambda dest_id="default": {
        "ok": True, "checkpoint": False, "restricted": False, "error": ""})
    monkeypatch.setattr(igr, "publish_one", lambda *a, **k: {"ok": True})
    igr.one_tick()
    assert igr._BUSY is True


def test_the_traffic_breaker_idles_the_worker(igr, monkeypatch):
    """The poll's traffic verdict is honoured: no heavy work while the
    host's daily allowance is nearly spent."""
    monkeypatch.setattr(igr, "igpublish", lambda action, **body: (
        {"ok": True, "master": True, "auto": True, "due": [],
         "cooling": [], "trafficBlocked": True, "trafficReason": "quota",
         "credential": {"job": None}}
        if action == "poll" else {"ok": True}))
    monkeypatch.setattr(igr, "tick_auto", lambda needed: None)
    monkeypatch.setattr(igr, "publish_one", lambda *a, **k: pytest.fail("nothing may publish"))
    igr.one_tick()
    assert igr._BUSY is False, "a closed traffic breaker idles the worker"


# ── 4) the platform 429 backoff is persistent and conservative ─────────────

def test_the_throttle_backoff_grows_and_resets(igr, monkeypatch, tmp_path):
    """A 429 must not be retried immediately, and the wait must GROW — a
    fixed 30 s sleep just produced another 429 every 30 s."""
    import urllib.error
    # The ladder position is PERSISTED, so every test starts from a clean
    # state file (otherwise one test's rungs leak into the next).
    monkeypatch.setattr(igr, "_THROTTLE_STATE_FILE", tmp_path / "throttle.json")
    igr._throttle[0] = 0
    body = '{"ok":false,"error_code":429,"parameters":{"retry_after":9}}'
    waits = []
    for _ in range(4):
        waits.append(igr._throttle_wait(
            urllib.error.HTTPError("u", 429, "x", {}, None), body))
    assert waits == [30, 60, 120, 300], waits
    assert waits == sorted(waits), "the backoff must never shrink"
    # The ladder position is PERSISTED, so it cannot be reset by clearing the
    # in-memory index — only a SUCCESSFUL tick clears it (and the state file).
    igr._throttle[0] = 0
    assert igr._throttle_wait(
        urllib.error.HTTPError("u", 429, "x", {}, None), body) == 600, \
        "the persisted rung keeps the ladder going after a restart"
    # A successful tick clears both.
    igr._throttle[0] = 0
    igr._throttle_state_save(0)
    assert igr._throttle_wait(
        urllib.error.HTTPError("u", 429, "x", {}, None), body) == 30


def test_the_servers_retry_after_is_honoured(igr, monkeypatch):
    import urllib.error
    igr._throttle[0] = 0
    # The server asks for MORE than the ladder rung → the server wins.
    w = igr._throttle_wait(
        urllib.error.HTTPError("u", 429, "x", {}, None),
        '{"error_code":429,"parameters":{"retry_after":900}}')
    assert w == 900, w


def test_a_429_does_not_trigger_the_module_refresh(igr, monkeypatch):
    """The 429 is a rate limit, not a stale snapshot: the refresh path must
    not fire (it would cost another full manage/run)."""
    import urllib.error
    refreshed = []
    monkeypatch.setattr(igr, "_mgr_sources", lambda refresh=False: refreshed.append(refresh))
    monkeypatch.setattr(igr, "_closure", lambda module: {"endpoints/igpublish": "x"})

    def _post(module, args):
        raise urllib.error.HTTPError("u", 429, "Too many requests", {}, None)
    monkeypatch.setattr(igr, "_mgr_post", _post)
    with pytest.raises(urllib.error.HTTPError):
        igr.mgr_run("endpoints/igpublish", {"action": "poll"})
    assert refreshed == [], "a 429 must not trigger a module-source refresh"


# ── 5) the throttle ladder SURVIVES a restart ─────────────────────────────

def test_the_throttle_ladder_survives_a_restart(igr, monkeypatch, tmp_path):
    """A worker that restarts during a 429 storm must NOT start again at the
    tight 30 s rung — that is the loop this replaces."""
    import urllib.error
    state = tmp_path / "throttle.json"
    monkeypatch.setattr(igr, "_THROTTLE_STATE_FILE", state)
    igr._throttle[0] = 0
    body = '{"error_code":429,"parameters":{"retry_after":9}}'
    igr._throttle_wait(urllib.error.HTTPError("u", 429, "x", {}, None), body)
    igr._throttle_wait(urllib.error.HTTPError("u", 429, "x", {}, None), body)
    assert state.exists(), "the ladder position is persisted"
    # A fresh process (the module-level state is what a restart resets).
    igr._throttle[0] = 0
    resumed = igr._throttle_state_load()
    assert resumed == 2, f"the restart must resume at rung 2, got {resumed}"
    # And the resumed wait is the CONSERVATIVE one, not 30 s.
    w = igr._throttle_wait(urllib.error.HTTPError("u", 429, "x", {}, None), body)
    assert w >= 120, f"the resumed wait must be conservative, got {w}s"


def test_a_successful_tick_clears_the_persisted_ladder(igr, monkeypatch, tmp_path):
    """A recovered window must clear the state, so the NEXT process starts
    clean (the limit is per window)."""
    state = tmp_path / "throttle.json"
    monkeypatch.setattr(igr, "_THROTTLE_STATE_FILE", state)
    igr._throttle[0] = 3
    igr._throttle_state_save(3)
    assert igr._throttle_state_load() == 3
    igr._throttle[0] = 0
    igr._throttle_state_save(0)
    assert igr._throttle_state_load() == 0, "the cleared state is persisted too"

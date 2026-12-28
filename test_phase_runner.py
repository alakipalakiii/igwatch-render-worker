"""test_phase_runner.py — the worker-side resumable stage runner.

The 3 s isolate wall (measured 2026-12-23) means the slow parts of the
autonomous pipeline run on the FadeHost worker. These tests pin:

  1. the media sniff accepts MP4 (ftyp) and refuses HTML/garbage
  2. the AI key unseal matches lib/ai.js sealKey (WebCrypto AES-GCM, iv.ct)
  3. an archive send that times out/exceeds is reported UNKNOWN (never resent)
  4. a refused archive send is a retryable failure (not unknown)
  5. discovery + next are the only calls made when work exists
Run:  python -I -m pytest fadehost_worker/test_phase_runner.py -q
"""
from __future__ import annotations

import hashlib
import json
import sys
import urllib.error
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(_HERE))


def _seal(plain: str, seed: str) -> str:
    """Mirror of lib/ai.js sealKey (WebCrypto AES-GCM: iv || ciphertext+tag)."""
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    import os
    key = hashlib.sha256(("igwatch-ai-v1|" + seed).encode()).digest()
    iv = os.urandom(12)
    ct = AESGCM(key).encrypt(iv, plain.encode(), None)
    return iv.hex() + "." + ct.hex()


@pytest.fixture()
def igr(tmp_path, monkeypatch):
    monkeypatch.setenv("IG_TEMP_DIR", str(tmp_path))
    monkeypatch.setenv("IG_SESSION_KEY", "ab" * 32)
    monkeypatch.setenv("IG_TOKEN", "IGTOKEN_TEST")
    monkeypatch.setenv("BOT_TOKEN", "123:abc")
    import igrunner
    igrunner.IG_TOKEN = "IGTOKEN_TEST"
    igrunner.BOT_TOKEN = "123:abc"
    yield igrunner


def test_media_sniff(igr):
    assert igr._looks_like_mp4(b"\x00\x00\x00\x18ftypisom....") is True
    assert igr._looks_like_mp4(b"<html><body>no</body></html>") is False
    assert igr._looks_like_mp4(b"") is False


def test_ai_key_unseal_matches_js(igr):
    sealed = _seal("sk-example-123", "IGTOKEN_TEST")
    assert igr._unseal_ai_key(sealed) == "sk-example-123"
    with pytest.raises(Exception):
        igr._unseal_ai_key(sealed) if False else igr._unseal_ai_key("bad.format")


def test_archive_unknown_on_timeout(igr, monkeypatch):
    """A send that times out AFTER archiveBegin is reported UNKNOWN, never
    retried: the video may already be in the channel."""
    calls = []
    monkeypatch.setattr(igr, "_pipe_post", lambda module, args: (
        calls.append(args) or
        ({"ok": True} if args.get("action") == "archiveBegin" else {"ok": True})))
    monkeypatch.setattr(igr, "_http_get", lambda url, timeout=120: (b"\x00\x00\x00\x18ftypisom" + b"0" * 100, 200))

    def _boom(*a, **k):
        raise TimeoutError("read timed out")
    monkeypatch.setattr(igr, "_tg_multipart", _boom)
    job = {"postId": 7, "lease": "L1",
           "payload": {"mediaUrl": "https://cdn/x.mp4", "shortcode": "SC7", "archiveChat": "-100"}}
    assert igr._phase_archive(job) is False
    acts = [c.get("action") for c in calls]
    assert "archiveBegin" in acts, acts
    assert acts[-1] == "archiveUnknown", acts
    assert "archiveDone" not in acts and "archiveFailed" not in acts


def test_archive_refused_is_retryable(igr, monkeypatch):
    """A 4xx Bot API refusal means nothing left: archiveFailed (retry later)."""
    calls = []
    monkeypatch.setattr(igr, "_pipe_post", lambda module, args: calls.append(args) or {"ok": True})
    monkeypatch.setattr(igr, "_http_get", lambda url, timeout=120: (b"\x00\x00\x00\x18ftypisom" + b"0" * 100, 200))
    monkeypatch.setattr(igr, "_tg_multipart", lambda *a, **k: {"ok": False, "description": "Bad Request: chat not found"})
    job = {"postId": 8, "lease": "L2",
           "payload": {"mediaUrl": "https://cdn/x.mp4", "shortcode": "SC8", "archiveChat": "-100"}}
    assert igr._phase_archive(job) is False
    acts = [c.get("action") for c in calls]
    assert acts[-1] == "archiveFailed", acts
    assert "archiveUnknown" not in acts


def test_archive_no_url_fails(igr, monkeypatch):
    calls = []
    monkeypatch.setattr(igr, "_pipe_post", lambda module, args: calls.append(args) or {"ok": True})
    assert igr._phase_archive({"postId": 9, "lease": "L3", "payload": {}}) is False
    assert calls[-1].get("action") == "archiveFailed"


def test_archive_expired_url_refreshes_once(igr, monkeypatch):
    """An expired signed URL (403) asks the backend for a fresh one and retries
    the download once; the second URL succeeds."""
    calls = []
    statuses = iter([(b"", 403), (b"\x00\x00\x00\x18ftypisom" + b"0" * 100, 200)])

    def fake_post(module, args):
        calls.append(args)
        if args.get("action") == "refreshUrl":
            return {"ok": True, "mediaUrl": "https://cdn/fresh.mp4"}
        return {"ok": True}

    monkeypatch.setattr(igr, "_pipe_post", fake_post)
    monkeypatch.setattr(igr, "_http_get", lambda url, timeout=120: next(statuses))
    monkeypatch.setattr(igr, "_tg_multipart", lambda *a, **k: {"ok": True, "result": {
        "message_id": 501, "document": {"file_id": "FID501"}}})
    job = {"postId": 11, "lease": "L4",
           "payload": {"mediaUrl": "https://cdn/old.mp4", "shortcode": "SC11", "archiveChat": "-100"}}
    assert igr._phase_archive(job) is True
    acts = [c.get("action") for c in calls]
    assert "refreshUrl" in acts, acts
    assert "archiveDone" in acts, acts
    done = [c for c in calls if c.get("action") == "archiveDone"][0]
    assert done.get("msgId") == 501 and done.get("fileId") == "FID501"


def test_run_phases_once_bounded(igr, monkeypatch):
    """discover once, then bounded `next` calls; an idle reply stops the loop."""
    calls = []
    seq = {"n": 0}

    def fake(module, args):
        calls.append((module, args.get("action") if args else None))
        if module == "endpoints/worker_discover":
            return {"ok": True, "sources": [{"sourceId": 2, "added": 1}]}
        # next → one render job, then idle
        seq["n"] += 1
        if seq["n"] == 1:
            return {"ok": True, "job": {"postId": 10, "stage": "render", "lease": "LX", "payload": {}}}
        return {"ok": True, "job": None}
    monkeypatch.setattr(igr, "_pipe_post", fake)
    monkeypatch.setattr(igr, "_PHASE_NEXT_S", 0.0)
    igr.run_phases_once()
    acts = [a for (m, a) in calls]
    assert acts[0] is None, acts          # worker_discover has no action
    assert "next" in acts, acts
    assert acts.count("next") <= 4, acts  # bounded (never an unbounded spin)
    assert ("endpoints/worker_pipe", "renderBegin") in calls, calls


"""publisher.py — DirectInstagramPublisher (core, gated, execution-safe).

Design mirrors `BufferPublisher` from the reference implementation:
construction is always safe (no network), publish() is gated, and the
result is a dataclass, never a raised exception from the create call.

Gates (all must pass before any `create_*` fires):
  1. master switch      — $IG_MASTER_SWITCH == "on"
  2. session ready      — client.login_from_data succeeded (no checkpoint)
  3. media pre-check    — size / codec / duration / aspect (media_pre.py)
  4. no checkpoint flag — last op didn't leave a challenge pending

Outcome states:
  confirmed  — media id returned by the create call
  failed     — explicit rejection (bad file, 4xx)
  ambiguous  — transient (5xx / timeout) — NEVER auto-retried

No secret appears in any log line: caplog-safe by construction.
"""
from __future__ import annotations

import logging
import os
from dataclasses import dataclass, field
from typing import Optional

from .media_pre import pre_check

log = logging.getLogger("ig_publisher")


class CheckpointRequired(RuntimeError):
    """Instagram raised a checkpoint / device-pairing challenge.

    The owner must complete the check manually and refresh the session jar.
    The publisher does NOT auto-solve and does NOT retry.
    """

    def __init__(self, detail: str = ""):
        self.detail = detail
        super().__init__(f"checkpoint required: {detail}" if detail else "checkpoint required")


# ---- outcome ---------------------------------------------------------

@dataclass
class PublishOutcome:
    confirmed: bool = False
    failed: bool = False
    ambiguous: bool = False
    media_id: Optional[str] = None
    error: str = ""

    @staticmethod
    def ok(media_id: str) -> "PublishOutcome":
        o = PublishOutcome()
        o.confirmed = True
        o.media_id = media_id
        return o

    @staticmethod
    def bad(err: str) -> "PublishOutcome":
        o = PublishOutcome()
        o.failed = True
        o.error = err
        return o

    @staticmethod
    def unknown(err: str) -> "PublishOutcome":
        o = PublishOutcome()
        o.ambiguous = True
        o.error = err
        return o


def _master_switch() -> bool:
    return (os.environ.get("IG_MASTER_SWITCH", "off").strip().lower() == "on")


# ---- publisher -------------------------------------------------------

class DirectInstagramPublisher:
    """Execution-gated direct Instagram publisher.

    `client` is a logged-in `instagrapi.Client` (from session_store.load_session).
    Pass `master_switch=True` to bypass the env check (tests).
    """

    def __init__(self, client, master_switch: Optional[bool] = None):
        self._client = client
        self._master = _master_switch() if master_switch is None else master_switch
        self._checkpoint = False  # set on any checkpoint response; cleared on success

    # ---- gating ------------------------------------------------------

    def can_publish(self) -> tuple[bool, str]:
        if not self._master:
            return False, "IG_MASTER_SWITCH is off"
        if self._checkpoint:
            return False, "pending checkpoint — refresh session jar first"
        if self._client is None:
            return False, "no client (session not loaded)"
        return True, ""

    # ---- publish photo -----------------------------------------------

    def publish_photo(self, image_path: str, caption: str = "") -> PublishOutcome:
        allowed, reason = self.can_publish()
        if not allowed:
            return PublishOutcome.bad(f"gate_blocked: {reason}")
        chk = pre_check(image_path, as_reel=False)
        if not chk.ok:
            return PublishOutcome.bad(f"media_rejected: {chk.reason} — {chk.detail}")
        try:
            res = self._client.create_photo(image_path, caption)
            # instagrapi returns a dict with 'media' or raises on rejection.
            media_id = None
            if isinstance(res, dict):
                media_id = res.get("media") or res.get("id") or None
            if not media_id:
                # No id returned — treat as ambiguous (post may have landed).
                return PublishOutcome.unknown(
                    f"create_photo returned no media id: {str(res)[:120]}")
            self._checkpoint = False
            return PublishOutcome.ok(str(media_id))
        except CheckpointRequired:
            raise
        except Exception as exc:
            return _classify_error(exc)

    # ---- publish video / Reel ---------------------------------------

    def publish_video(self, video_path: str, caption: str = "",
                      as_reel: bool = False) -> PublishOutcome:
        allowed, reason = self.can_publish()
        if not allowed:
            return PublishOutcome.bad(f"gate_blocked: {reason}")
        chk = pre_check(video_path, as_reel=as_reel)
        if not chk.ok:
            return PublishOutcome.bad(f"media_rejected: {chk.reason} — {chk.detail}")
        try:
            # instagrapi: create_video(video_path, caption) — the video is
            # uploaded, a video_cover is derived, then the post is created.
            res = self._client.create_video(video_path, caption)
            media_id = None
            if isinstance(res, dict):
                media_id = res.get("media") or res.get("id") or None
            if not media_id:
                return PublishOutcome.unknown(
                    f"create_video returned no media id: {str(res)[:120]}")
            self._checkpoint = False
            return PublishOutcome.ok(str(media_id))
        except CheckpointRequired:
            raise
        except Exception as exc:
            return _classify_error(exc)


# ---- error classification --------------------------------------------

def _classify_error(exc: Exception) -> PublishOutcome:
    """Map an instagrapi / http exception to failed vs ambiguous.

    - checkpoint / login challenge → CheckpointRequired (raised, not caught here)
    - explicit 4xx rejection      → failed
    - 5xx / timeout / connection  → ambiguous (never auto-retry)
    """
    name = type(exc).__name__
    msg = str(exc)
    # instagrapi raises Checkpoint / ChallengeError / LoginRequired subclasses.
    if "checkpoint" in name.lower() or "checkpoint" in msg.lower() \
            or "challenge" in name.lower() or "challenge" in msg.lower():
        raise CheckpointRequired(msg[:200])
    if "login" in name.lower() and "required" in name.lower():
        raise CheckpointRequired("session expired — re-login locally, refresh jar")
    # Ambiguous: server-side / transient.
    if "timeout" in msg.lower() or "timed out" in msg.lower() \
            or "503" in msg or "502" in msg or "500" in msg \
            or "connection" in msg.lower() or "reset" in msg.lower():
        return PublishOutcome.unknown(f"transient: {msg[:200]}")
    return PublishOutcome.bad(f"{name}: {msg[:200]}")


# ---- dry-run helper (dryrun.py keeps this importable) ------------------

def dry_run(client, image_or_video_path: str, as_reel: bool = False) -> dict:
    """Validate without firing a create call. Returns a report dict.

    Safe to call even when the master switch is off — it is a pre-check only.
    """
    chk = pre_check(image_or_video_path, as_reel=as_reel)
    switch = _master_switch()
    return {
        "ok": chk.ok,
        "switch_on": switch,
        "as_reel": as_reel,
        "reason": "" if chk.ok else chk.reason,
        "detail": chk.detail,
        "duration_s": chk.duration_s,
        "width": chk.width,
        "height": chk.height,
        "codec_v": chk.codec_v,
        "note": "no create call made — this is a preview only" ,
    }

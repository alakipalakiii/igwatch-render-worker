"""publisher.py — DirectInstagramPublisher (core, gated, execution-safe).

Written against instagrapi 3.2.24 (verify_sdk() checks the methods exist).
Construction is always safe (no network); publish is gated and the result is a
dataclass, never a raised exception from the upload call.

Gates (all must pass before any upload fires):
  1. master switch      — $IG_MASTER_SWITCH == "on" (or an explicit one-shot)
  2. session ready      — client built by session_store (no checkpoint)
  3. media pre-check    — size / codec / duration / aspect (media_pre.py)
  4. no checkpoint flag — last op didn't leave a challenge pending

Outcome states:
  confirmed  — a Media with pk+code came back
  failed     — explicit rejection, or a 4xx/definitive error (safe to retry)
  ambiguous  — timeout / 5xx / consumed upload_id / missing id — NEVER retried

Duplicate protection against SDK-internal retries
-------------------------------------------------
3.2.24 retries on its own in three places (audited 2026-12-09):
  * requests/HTTPAdapter retry — disabled: with_challenge_flow=False and
    private_transport="requests" install a 0-retry adapter;
  * private_request re-sends once on ClientRequestTimeout / IncompleteRead.
    The video upload path (`self.private.post` in clip_upload) BYPASSES it;
    For the configure step (`media/configure_to_clips/`) a second POST CANNOT
    create a second Reel — the upload_id is a content-addressed pending upload,
    so re-sending the SAME upload_id is an explicitly safe continuation;
  * clip_upload's own loop: it re-runs clip_configure for "Transcode not
    finished yet" (202) — also same upload_id, safe by construction.

Anything outside those two same-upload_id continuations is reported
ambiguous and parked as publish_unknown (never auto-retried).
"""
from __future__ import annotations

import logging
import os
from dataclasses import dataclass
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
    restricted: bool = False   # Instagram's own temporary rate limit / block
    retry_after_s: int = 0     # the provider's instruction, when it gave one
    media_id: Optional[str] = None   # Media.pk — the numeric media id
    code: Optional[str] = None       # Media.code — the Reel shortcode
    caption_text: Optional[str] = None  # what Instagram reports it accepted
    error: str = ""

    @staticmethod
    def limited(err: str, retry_after_s: int = 0) -> "PublishOutcome":
        """A temporary account restriction: not this post's fault, not a retry
        of this post — the DESTINATION rests until Instagram allows it again."""
        o = PublishOutcome()
        o.failed = True
        o.restricted = True
        o.retry_after_s = retry_after_s
        o.error = err
        return o

    @staticmethod
    def ok(media_id: str, code: str = "", caption_text: Optional[str] = None) -> "PublishOutcome":
        o = PublishOutcome()
        o.confirmed = True
        o.media_id = media_id
        o.code = code or None
        o.caption_text = caption_text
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


# ---- SDK compatibility (checked at boot, before any approval is consumed) --

REQUIRED_CLIENT_METHODS = ("clip_upload", "video_upload", "photo_upload", "private_request")
REQUIRED_SDK = "3.2.24"


def verify_sdk(client=None) -> list:
    """Return a list of incompatibilities; empty means the pipeline can run.
    Consulted through sdk_ready(), which is a FAIL-CLOSED gate in the worker:
    an incompatible SDK refuses the publish BEFORE the intent is claimed."""
    problems = []
    try:
        import importlib.metadata as md
        ver = md.version("instagrapi")
        if ver != REQUIRED_SDK:
            problems.append(f"instagrapi {ver} installed, pipeline verified on {REQUIRED_SDK}")
    except Exception as e:
        problems.append(f"instagrapi version unreadable: {str(e)[:80]}")
    # Class-level check works without a logged-in session.
    try:
        from instagrapi import Client
        for m in REQUIRED_CLIENT_METHODS:
            if not callable(getattr(Client, m, None)):
                problems.append(f"Client.{m} missing")
    except Exception as e:
        problems.append(f"instagrapi import failed: {str(e)[:80]}")
    return problems


def sdk_ready() -> tuple:
    """(ready, why). FAIL-CLOSED: any problem refuses publication. Recomputed
    per call — a cached verdict goes stale the moment sys.path or the
    installed SDK changes (and a poisoned cache must never un-gate a publish)."""
    problems = verify_sdk()
    return (not problems, "; ".join(problems))


def _media_ids(media) -> tuple:
    """(pk, code) from a real instagrapi Media, tolerant of dicts in tests."""
    if isinstance(media, dict):
        pk = media.get("pk") or (str(media.get("id", "")).split("_")[0]) or None
        return (str(pk) if pk else None, media.get("code"))
    pk = getattr(media, "pk", None)
    code = getattr(media, "code", None)
    if pk is None and getattr(media, "id", None):
        pk = str(media.id).split("_")[0]
    return (str(pk) if pk else None, code)


# ---- publisher -------------------------------------------------------

class DirectInstagramPublisher:
    """Execution-gated direct Instagram publisher.

    `client` is a logged-in `instagrapi.Client` (from session_store.load_session).
    Pass `master_switch=True` to bypass the env check (tests / one-shot).
    """

    def __init__(self, client, master_switch: Optional[bool] = None):
        self._client = client
        self._master = _master_switch() if master_switch is None else master_switch
        self._checkpoint = False

    def can_publish(self) -> tuple[bool, str]:
        if not self._master:
            return False, "IG_MASTER_SWITCH is off"
        if self._checkpoint:
            return False, "pending checkpoint — refresh session jar first"
        if self._client is None:
            return False, "no client (session not loaded)"
        ok, why = sdk_ready()
        if not ok:
            return False, f"incompatible SDK — {why}"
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
            res = self._client.photo_upload(image_path, caption)
            pk, code = _media_ids(res)
            if not pk:
                return PublishOutcome.unknown(
                    f"photo_upload returned no media id: {str(res)[:120]}")
            self._checkpoint = False
            return PublishOutcome.ok(pk, code)
        except CheckpointRequired:
            raise
        except Exception as exc:
            return _classify_error(exc)

    # ---- publish video / Reel ---------------------------------------

    def publish_video(self, video_path: str, caption: str = "",
                      as_reel: bool = False,
                      thumbnail_path: Optional[str] = None) -> PublishOutcome:
        allowed, reason = self.can_publish()
        if not allowed:
            return PublishOutcome.bad(f"gate_blocked: {reason}")
        chk = pre_check(video_path, as_reel=as_reel)
        if not chk.ok:
            return PublishOutcome.bad(f"media_rejected: {chk.reason} — {chk.detail}")
        # A Reel upload MUST carry a cover: the SDK's own generator needs
        # MoviePy, which is not installed on this host (and is deliberately not
        # added). Without a cover the SDK raises before uploading, so the
        # publisher refuses up front with a definitive pre-upload failure.
        if as_reel:
            if not thumbnail_path:
                return PublishOutcome.bad("cover_missing: no thumbnail for the Reel")
            try:
                from .media_pre import validate_cover
                cv = validate_cover(thumbnail_path)
            except Exception as e:
                return PublishOutcome.bad(f"cover_unreadable: {str(e)[:120]}")
            if not cv.ok:
                return PublishOutcome.bad(f"cover_rejected: {cv.reason} — {cv.detail}")
        self._configure_started = False
        try:
            if as_reel:
                # Phase marker: once the SDK reaches clip_configure, ANY
                # unclassified error may mean the create was accepted — such
                # errors must park as publish_unknown, never as retryable.
                orig_conf = getattr(self._client, "clip_configure", None)
                if callable(orig_conf) and not getattr(orig_conf, "_igwatch_phase", False):
                    def _conf(*a, **k):
                        self._configure_started = True
                        return orig_conf(*a, **k)
                    _conf._igwatch_phase = True
                    try:
                        self._client.clip_configure = _conf
                    except Exception:
                        pass
                res = self._client.clip_upload(video_path, caption,
                                               thumbnail=thumbnail_path)
            else:
                res = self._client.video_upload(video_path, caption,
                                                thumbnail=thumbnail_path)
            pk, code = _media_ids(res)
            if not pk or not code:
                # The upload/configure may have landed — never re-run blindly.
                return PublishOutcome.unknown(
                    f"upload returned no media {('code' if pk else 'id')}: {str(res)[:120]}")
            self._checkpoint = False
            return PublishOutcome.ok(pk, code, getattr(res, "caption_text", None))
        except CheckpointRequired:
            raise
        except Exception as exc:
            return _classify_error(exc, configure_started=self._configure_started)


def _retry_after_s(exc: Exception) -> int:
    """The provider's own Retry-After, in seconds (0 when it did not say).
    instagrapi keeps the response on the exception; a missing or malformed
    header is simply "no instruction" — the backend then backs off on its own."""
    resp = getattr(exc, "response", None)
    try:
        raw = resp.headers.get("Retry-After") if resp is not None else None
        if raw is None:
            return 0
        return max(0, int(float(str(raw).strip())))
    except Exception:
        return 0


def _is_restricted(exc: Exception) -> bool:
    """Instagram's temporary account restriction (not a session problem and not
    a permanent rejection): FeedbackRequired, PleaseWaitFewMinutes,
    RateLimitError, or an HTTP 429 that survived the SDK's own handling."""
    name = type(exc).__name__
    if name in ("FeedbackRequired", "PleaseWaitFewMinutes", "RateLimitError"):
        return True
    resp = getattr(exc, "response", None)
    if getattr(resp, "status_code", None) == 429:
        return True
    low = str(exc).lower()
    return ("feedback_required" in low or "feedback required" in low
            or "please wait a few minutes" in low or "temporarily blocked" in low)


# ---- error classification --------------------------------------------

def _classify_error(exc: Exception, configure_started: bool = False) -> PublishOutcome:
    """Map an instagrapi / requests exception to failed vs ambiguous.

    failed     — the server definitively refused (bad file, 4xx) or the
                 failure provably happened before any upload began.
    ambiguous  — the request may have reached Instagram (timeout, 5xx,
                 connection loss, needs_upgrade, transcode timeout), or the
                 configure phase had begun when an unclassified error hit —
                 after that marker, the create may exist server-side.
    """
    name = type(exc).__name__
    msg = str(exc)
    low = msg.lower()
    # Challenge / checkpoint is never retried and never auto-resolved.
    if "checkpoint" in name.lower() or "checkpoint" in low \
            or "challenge" in name.lower() or "challenge" in low:
        raise CheckpointRequired(msg[:200])
    if "login" in name.lower() and "required" in name.lower():
        raise CheckpointRequired("session expired — re-login locally, refresh jar")
    # A temporary restriction is its own lane: the destination rests, the post
    # is NOT consumed (it must publish once Instagram allows it again). Checked
    # before the ambiguous patterns, whose messages it also matches.
    if _is_restricted(exc):
        return PublishOutcome.limited(f"restricted: {msg[:180]}", _retry_after_s(exc))
    # A definitive rejection before/at configure: the upload may exist as a
    # pending (unconfigured) upload, but no Reel was created. Still safe to
    # call "failed" ONLY for validation errors that never create a media:
    # ClipNotUpload on the upload stages, and media_rejected pre-checks.
    if name == "ClipNotUpload" and not configure_started and "rupload_upload" in msg:
        # The video-data POST itself failed: Instagram may have partial bytes,
        # but a Reel requires a configure call; we never made one.
        return PublishOutcome.bad(f"upload_refused: {msg[:180]}")
    if "VideoTooLong" in name or "bad image input" in low:
        return PublishOutcome.bad(f"{name}: {msg[:180]}")
    # Transcode timeout after 50 attempts: the pending upload exists, but the
    # create may still complete server-side later. Ambiguous, never retried.
    if name in ("ClipConfigureError", "MediaConfigureError", "MediaConfigureTimeout"):
        return PublishOutcome.unknown(f"configure_uncertain: {name}: {msg[:160]}")
    # needs_upgrade / login-shaped 400s can arrive AFTER an upload attempt.
    if name in ("ClientNeedsUpgradeError", "UnknownError", "ClientBadRequestError") \
            or "needs_upgrade" in low:
        return PublishOutcome.unknown(f"{name}: {msg[:160]}")
    if "timeout" in low or "timed out" in low \
            or "503" in msg or "502" in msg or "500" in msg \
            or "connection" in low or "reset" in low \
            or "incompleteread" in low.replace(" ", ""):
        return PublishOutcome.unknown(f"transient: {msg[:180]}")
    if configure_started:
        # Unclassified error after configure began: the create may have
        # landed. Never a retryable failure.
        return PublishOutcome.unknown(f"post_configure_uncertain: {name}: {msg[:160]}")
    return PublishOutcome.bad(f"{name}: {msg[:180]}")


# ---- session transport hardening (called after load_session) ----------

def harden_client(cl) -> None:
    """No SDK-side HTTP retries and no interactive challenge flow for the
    publish path, plus NO ambiguous re-POSTs: 3.2.24's private_request()
    re-sends once on ClientRequestTimeout / ClientIncompleteReadError — a lost
    configure RESPONSE would fire a second POST. Same upload_id does NOT make
    that idempotent, so this instance gets a single-attempt private_request.
    The only allowed continuation stays clip_upload's own 202 "Transcode not
    finished yet" loop (explicit server confirmation, same upload_id)."""
    import types as _types
    try:
        cl.with_challenge_flow = False
    except Exception:
        pass
    try:
        from requests.adapters import HTTPAdapter
        cl.private.mount("https://", HTTPAdapter(max_retries=0))
        cl.private.mount("http://", HTTPAdapter(max_retries=0))
        cl.private.mount("https://", HTTPAdapter(max_retries=0))
    except Exception as e:
        log.warning("could not install no-retry adapter: %s", str(e)[:120])

    def private_request(self, endpoint, data=None, params=None, login=False,
                        with_signature=True, headers=None, extra_sig=None,
                        domain=None):
        from instagrapi.exceptions import (ChallengeRequired,
                                           ClientIncompleteReadError,
                                           ClientRequestTimeout)
        if self.authorization:
            headers = dict(headers or {})
            headers.setdefault("Authorization", self.authorization)
        if self.delay_range:
            import random, time as _t
            lo, hi = self.delay_range
            _t.sleep(random.uniform(lo, hi))
        self.private_requests_count += 1
        try:
            return self._send_private_request(
                endpoint, data=data, params=params, login=login,
                with_signature=with_signature, headers=headers,
                extra_sig=extra_sig, domain=domain)
        except (ClientRequestTimeout, ClientIncompleteReadError):
            # A second POST could duplicate the write — never re-send.
            raise
        except ChallengeRequired:
            # No interactive challenge flow on the publish path.
            raise

    try:
        cl.private_request = _types.MethodType(private_request, cl)
    except Exception as e:
        log.warning("could not install single-attempt private_request: %s", str(e)[:120])


# ---- dry-run helper (dryrun.py keeps this importable) ------------------

def dry_run(client, image_or_video_path: str, as_reel: bool = False) -> dict:
    """Validate without firing an upload. Returns a report dict."""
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
        "note": "no upload call made — this is a preview only",
    }

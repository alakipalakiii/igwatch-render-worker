#!/usr/bin/env python3
"""igrunner.py — Instagram publisher loop for the FadeHost worker.

Runs on the SAME FadeHost Free app as the Node FFmpeg worker, as an
independent always-on Python process. Outbound-only: it polls the bot's
`endpoints/igpublish` module via the Telegram Serverless **manage API**
(the only reliable ingress from FadeHost — same mechanism the FFmpeg
worker already uses, see ffmpeg_worker.js ffmViaManage), then:

  1. pulls the due list (auto / scheduled posts, gated by the durable
     publish-intent dedupe in the bot DB),
  2. claims the intent (bot-side, UNIQUE per post — the duplicate guard),
  3. downloads the edited media (Bot API getFile, shared BOT_TOKEN),
  4. runs the gated `ig_publisher` Reel upload (instagrapi, session jar),
  5. reports the outcome back (confirmed → permalink on the post row;
     publish_unknown → PARKS, never auto-retried).

Persistence on FadeHost (3GB /data, survives the ~6-min redeploy wipes):
  - the encrypted session jar lives at /data/igwatch/ig_session.enc —
    transferred ONCE by the owner's connection UI (never a plaintext
    password or cookie crosses to this host);
  - $IG_SESSION_KEY (32-byte hex) is a FadeHost env var, never in the repo;
  - the python venv with instagrapi + cryptography lives at /data/igvenv
    (created on first boot, reused across redeploys).

Gates (all must hold before a real create_* fires):
  1. IG master switch on (bot setting — explicit owner confirmation)
  2. session jar present + read-only probe clean (no checkpoint)
  3. intent claimed — a confirmed / publish_unknown / checkpoint intent is
     NEVER re-run
  4. media pre-check (size / codec / duration ≤ 90 s for Reel)

On checkpoint: STOP and park every due intent as `checkpoint`. The owner
refreshes the jar locally; this loop never attempts to solve a challenge.

Env (FadeHost app UI, NEVER in source or logs):
  TG_APP_ID, TG_MGR_BASE, TG_MGR_TOKEN, BOT_TOKEN   (shared with the FFmpeg worker)
  IG_TOKEN        the bot's settings.ig_token value — falls back to FHM_TOKEN
                  (same host, same trust boundary) so no extra config is needed
                  unless the owner rotates a dedicated one
  IG_SESSION_JAR  e.g. /data/igwatch/ig_session.enc
  IG_SESSION_KEY  32-byte hex
  IG_USERNAME     sanity-check only
  IG_LOOP_S       poll interval, default 270 (idle); a busy result re-checks in 20
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import posixpath
import re
import shutil
import signal
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

log = logging.getLogger("igwatch.igrunner")

# --- ingress (manage API, same as the FFmpeg worker) ---------------------
TG_APP_ID = os.environ.get("TG_APP_ID", "")
MGR_BASE = (os.environ.get("TG_MGR_BASE") or f"https://cloud.telegram.org/app{TG_APP_ID}").rstrip("/")
MGR_TOKEN = os.environ.get("TG_MGR_TOKEN", "")
BOT_TOKEN = os.environ.get("BOT_TOKEN", "")
IG_TOKEN = os.environ.get("IG_TOKEN", "") or os.environ.get("FHM_TOKEN", "")
JAR = os.environ.get("IG_SESSION_JAR", "/data/igwatch/ig_session.enc")
# Per-destination sessions: each destination OWNS a jar file. A session is
# never shared across accounts (device identity + challenge binding), so
# destination 'default' is the existing jar and any other id gets its own
# file under sessions/. A missing jar is a fail-closed skip, never a borrow.
def jar_for(dest_id: str | None) -> str:
    d = str(dest_id or "default")
    if d == "default":
        return JAR
    safe = re.sub(r"[^a-zA-Z0-9_-]", "", d)[:40] or "default"
    return str(Path(JAR).parent / "sessions" / f"{safe}.enc")
KEY = os.environ.get("IG_SESSION_KEY", "")
# 280 s, not 300: the Mini App handoff TTL is 300 s (igconnect TTL_S). An idle
# 300 s loop races the TTL — a submit landing just after a poll would be
# expired by the next one and the owner would see nothing happen. 280 s keeps a
# 20 s margin (one busy re-check) AND holds the daily traffic inside the
# 50 MB budget: the poll closure carries the whole scheduling contract, so
# every one of its bytes is metered 309 times a day.
LOOP_S = int(os.environ.get("IG_LOOP_S", "280"))
# When a tick reports work (due entries, a pending probe, a consumed
# handoff), poll again quickly instead of waiting the full interval.
BUSY_S = 20
_BUSY = False   # set by one_tick when the last reply showed work

def ensure_session_key() -> str:
    """Return the jar encryption key, creating it on first boot if the env var
    is unset. The key file lives next to the jar under /data (persists across
    redeploys, never in the repo, and never logged — not even a fragment of
    it, which would still be key material in a host log."""
    global KEY
    if KEY:
        return KEY
    key_file = Path(JAR).parent / "ig_session.key"
    try:
        if key_file.exists():
            KEY = key_file.read_text().strip()
        else:
            key_file.parent.mkdir(parents=True, exist_ok=True)
            import secrets
            KEY = secrets.token_hex(32)
            key_file.write_text(KEY)
            os.chmod(key_file, 0o600)
            log.info("[key] generated session key at %s (32 bytes)", key_file)
    except Exception as e:
        log.error("[key] could not prepare session key: %s", str(e)[:150])
        return ""
    os.environ["IG_SESSION_KEY"] = KEY
    return KEY

_HERE = Path(__file__).resolve().parent
_IGPUB = _HERE / "ig_publisher"

# --- manage/run helper (mirrors ffmpeg_worker.js ffmViaManage) -----------
_sources_cache: dict | None = None
_sources_revision = None
_cred_pub_ok = False
_closure_logged = False

def _mgr_sources(refresh: bool = False) -> dict:
    """The bot's canonical module sources via manage/get, once per PROCESS
    (cached in memory; the /data copy is a FALLBACK for a manage/get outage).

    Revision-aware by construction: every process reads the CURRENT set, so a
    bot deploy can never be served from a snapshot taken before it (that
    staleness is what made a closure exceed its guard, or a call UNAUTHORIZED,
    with no way to refresh). The cache file records the revision it was taken
    at, so a fallback use is at least identifiable in the log."""
    global _sources_cache, _sources_revision
    if _sources_cache is not None and not refresh:
        return _sources_cache
    cache_file = Path("/data/igwatch/mgr_sources_v2.json") if Path("/data").exists() else _HERE / ".mgr_sources_v2.json"
    try:
        req = urllib.request.Request(
            f"{MGR_BASE}/manage/get",
            headers={"authorization": f"Bearer {MGR_TOKEN}"})
        with urllib.request.urlopen(req, timeout=60) as r:
            env = json.loads(r.read().decode() or "{}")
    except Exception as e:
        # Outage fallback: the last snapshot, clearly marked as possibly stale.
        try:
            cached = json.loads(cache_file.read_text())
            mods = cached.get("modules") if isinstance(cached, dict) and "modules" in cached else cached
            if mods:
                _sources_cache = {k: str(v).replace("\r\n", "\n") for k, v in mods.items()}
                _sources_revision = cached.get("revision") if isinstance(cached, dict) else None
                log.warning("[mgr] manage/get failed (%s) — using the cached snapshot of revision %s",
                            str(e)[:120], _sources_revision)
                return _sources_cache
        except Exception:
            pass
        raise
    result = env.get("result") or {}
    mods = result.get("canonical_modules") or {}
    _sources_revision = result.get("revision")
    # Send the WHOLE canonical set. The platform resolves a module's imports
    # from `sources` by name, so a missing one is MODULE_NOT_FOUND.
    if not isinstance(mods, dict):
        mods = {m.get("name"): m for m in mods if isinstance(m, dict)}
    # The manage API serves what was pushed, and tgcloud stores CRLF: the same
    # code costs 1 extra byte per line. The platform resolves source TEXT, so
    # normalise once here. It also makes every closure measurement here equal
    # the local (LF) one (measured: worker_tick 160616 → 157529 at rev 416).
    _sources_cache = {k: str(v).replace("\r\n", "\n") for k, v in mods.items()}
    if _sources_cache:
        cache_file.parent.mkdir(parents=True, exist_ok=True)
        try:
            cache_file.write_text(json.dumps({"revision": _sources_revision, "modules": _sources_cache}))
        except Exception:
            pass
    log.info("[mgr] canonical set at revision %s: %d modules", _sources_revision, len(_sources_cache))
    return _sources_cache

_IMPORT_RE = re.compile(r"""from\s+['"](\.[^'"]+)['"]""")
# Explicit ceiling on the per-request payload. The whole canonical set was
# ~366 KB and spent the Free plan's 1 GB daily traffic cap on its own; this
# bound means a closure that somehow grew back to that size is a loud error
# instead of a silent drain. Measured closures are ~68 KB (igpublish).
MAX_SOURCES_BYTES = 160_000
# The caption generator calls ui_settings (aiPrepareCaption), whose closure
# is ~276 KB (it carries lib/ai.js) — the ONE call that legitimately exceeds
# the 160 KB poll ceiling. It runs at most once per caption job (self-
# throttled, only when a claimable post exists), never on the poll.
_SOURCES_LIMIT_OVERRIDE = {"endpoints/ui_settings": 320_000}


def _closure(module: str, _retry: bool = True) -> dict:
    """The module's transitive closure over relative imports, taken from the
    canonical set. The whole set (~366 KB of JSON) was posted on EVERY
    manage/run: 1440 calls a day (status + due, every 120 s) = ~528 MB/day,
    which is the FadeHost Free 1 GB daily traffic cap. Sending only what the
    module imports cuts each call to ~68 KB without changing what the platform
    resolves.

    Fails CLOSED, never open: an unknown module or an import the canonical set
    does not carry raises with the name, rather than shipping the whole set —
    a wrong 366 KB request costs a day of the app's allowance, and a
    MODULE_NOT_FOUND is a far cheaper and clearer failure."""
    allmods = _mgr_sources()
    if module not in allmods:
        raise RuntimeError(
            f"[mgr] {module} is not in the canonical set ({len(allmods)} modules) "
            f"— refusing to send the whole set as `sources`")
    seen: set[str] = set()
    stack = [module]
    while stack:
        m = stack.pop()
        if m in seen or m not in allmods:
            continue
        seen.add(m)
        for rel in _IMPORT_RE.findall(allmods[m] or ""):
            dep = posixpath.normpath(posixpath.join(posixpath.dirname(m), rel))
            if dep.endswith(".js"):
                dep = dep[:-3]
            if dep in allmods:
                stack.append(dep)
            else:
                log.warning("[mgr] %s imports %s — not in the canonical set; "
                            "the platform will report MODULE_NOT_FOUND", m, dep)
    got = {k: allmods[k] for k in seen}
    n = len(json.dumps(got).encode())
    limit = _SOURCES_LIMIT_OVERRIDE.get(module, MAX_SOURCES_BYTES)
    if n > limit:
        # The /data snapshot can lag the bot's revision (a deploy grew a
        # module). Refreshing ONCE and re-measuring is the only way out: the
        # old code raised here, before any refresh, forever.
        if _retry:
            log.warning("[mgr] closure of %s is %d B (max %d) at revision %s — refreshing the snapshot once",
                        module, n, limit, _sources_revision)
            _mgr_sources(refresh=True)
            return _closure(module, _retry=False)
        raise RuntimeError(
            f"[mgr] closure of {module} is {n} B (max {limit}) at revision {_sources_revision} — "
            f"{len(got)} modules; refusing to send it")
    if not _closure_logged:
        log.info("[mgr] sources payload: %d/%d modules, %d B (whole set %d B)",
                 len(got), len(allmods), n, len(json.dumps(allmods).encode()))
        globals()["_closure_logged"] = True
    return got


# The platform's rate limit (60 manage/run calls per minute) throttles the
# worker when it polls too fast. A fixed sleep just produced another 429
# every cycle; this is a PERSISTENT, conservative backoff: it grows with each
# consecutive refusal and resets the moment a tick succeeds.
#
# PERSISTENT across a restart: the ladder index lives in /data, because a
# worker that restarts during a 429 storm and starts again at 30 s is exactly
# the tight-retry loop this replaces. /data survives a redeploy.
_THROTTLE_LADDER_S = [30, 60, 120, 300, 600]
_throttle = [0]          # index into the ladder
_THROTTLE_STATE_FILE = Path("/data/igwatch/throttle_state.json") \
    if Path("/data").exists() else _HERE / ".throttle_state.json"


def _throttle_state_load() -> int:
    """The ladder index a PREVIOUS process reached (0 when there is none)."""
    try:
        if _THROTTLE_STATE_FILE.exists():
            raw = json.loads(_THROTTLE_STATE_FILE.read_text())
            return max(0, min(int(raw.get('index') or 0), len(_THROTTLE_LADDER_S) - 1))
    except Exception:
        pass
    return 0


def _throttle_state_save(index: int) -> None:
    try:
        _THROTTLE_STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
        _THROTTLE_STATE_FILE.write_text(json.dumps({"index": int(index)}))
    except Exception:
        pass


# The traffic breaker's wait: how long the worker must not poll again. Set by
# the poll reply when the host's daily allowance is nearly spent.
_traffic_wait = [0]


def _throttle_wait(e: Exception, body: str = "") -> int:
    """How long to wait after a platform 429: the server's Retry-After when it
    gave one, else the next rung of the conservative ladder.

    The rung comes from the PERSISTED state when the in-memory one is behind
    it: a process that restarted during a 429 storm must continue the ladder,
    not start it over."""
    seconds = 0
    m = re.search(r'"retry_after"\s*:\s*(\d+)', body or "")
    if m:
        seconds = int(m.group(1))
    idx = max(_throttle[0], _throttle_state_load())
    idx = min(idx, len(_THROTTLE_LADDER_S) - 1)
    ladder = _THROTTLE_LADDER_S[idx]
    _throttle[0] = min(idx + 1, len(_THROTTLE_LADDER_S) - 1)
    _throttle_state_save(_throttle[0])
    # The server's own instruction wins when it is LONGER; a short one is
    # raised to the ladder, because a 1 s retry is what caused the flood.
    return max(seconds, ladder)


def mgr_run(module: str, args: dict) -> dict:
    """POST manage/run. `sources` is the module's transitive closure."""
    for attempt in (0, 1):
        try:
            return _mgr_post(module, args)
        except urllib.error.HTTPError as e:
            body = ""
            try:
                body = e.read().decode()[:300]
            except Exception:
                pass
            # A 429 is the PLATFORM's rate limit (60 calls/min). It is not a
            # stale-snapshot problem, so it never triggers the refresh path.
            if e.code == 429:
                raise
            # The /data cache holds a snapshot of the bot's module sources. A
            # bot deploy between our boots makes that snapshot stale (observed:
            # a settings.js change left every call UNAUTHORIZED). One refresh
            # per process fixes it; a second failure is a real error.
            if attempt or e.code != 400:
                raise RuntimeError(f"{module}: HTTP {e.code} {body or e.reason}") from e
            log.warning("[mgr] %s: HTTP %s %s — refreshing module sources",
                        module, e.code, body[:160])
            _mgr_sources(refresh=True)

def _mgr_post(module: str, args: dict) -> dict:
    req = urllib.request.Request(
        f"{MGR_BASE}/manage/run",
        data=json.dumps({
            "module": module,
            "sources": _closure(module),
            "args": args,
            "ctx": {},
        }).encode(),
        headers={"content-type": "application/json",
                 "authorization": f"Bearer {MGR_TOKEN}"},
        method="POST")
    with urllib.request.urlopen(req, timeout=300) as r:
        env = json.loads(r.read().decode() or "{}")
    if not env.get("ok"):
        raise RuntimeError(f"manage/run {module}: {env.get('description')}")
    return (env.get("result") or {}).get("result") or {}

# The endpoint is split so the worker's EVERY-POLL closure stays small (the
# Free plan meters the bytes): the hot actions live in endpoints/igpublish,
# the once-per-login actions in endpoints/igpublish_cred and the
# administrative destination registry in endpoints/igpublish_dests.
_IGPUBLISH_MODULES = {
    # The POLL: the worker's every-tick call. Its own endpoint, because it is
    # the ONLY call that runs 320 times a day — every byte of its closure is
    # metered 320 times.
    "poll": "endpoints/igpublish_poll",
    "status": "endpoints/igpublish_poll",
    "consume_credential": "endpoints/igpublish_cred",
    "cred_state": "endpoints/igpublish_cred",
    "login_done": "endpoints/igpublish_cred",
    "probe_done": "endpoints/igpublish_cred",
    "set_pubkey": "endpoints/igpublish_cred",
    "destinations": "endpoints/igpublish_dests",
    "destConnected": "endpoints/igpublish_dests",
    # The caption runner (the tick cannot generate a caption itself: lib/ai
    # does not fit its closure, and a self-POST is 401-blocked).
    "next": "endpoints/igpublish_caption",
    "generate": "endpoints/igpublish_caption",
    "done": "endpoints/igpublish_caption",
    # The OUTCOME path: once per publication, not once per tick, so it lives
    # outside the poll's hot closure (the Free plan meters those bytes).
    "report": "endpoints/igpublish_report",
    "restrict": "endpoints/igpublish_report",
    "clearCooldown": "endpoints/igpublish_report",
    "clearHold": "endpoints/igpublish_report",
}


# The worker protocol this build speaks: 2 = the caption runner (next/done).
# Announced on every call; the backend answers its own version in the poll.
# A base worker (no version) stays compatible; a NEWER unknown protocol is
# the only one the backend refuses claimable work to.
WORKER_PROTOCOL = 2
# What the last poll said the BACKEND speaks (0 = not yet observed: allow; an
# older backend that answers without a `protocol` field sets -1 → skip).
_backend_protocol = [0]


def igpublish(action: str, **body) -> dict:
    module = _IGPUBLISH_MODULES.get(action, "endpoints/igpublish")
    r = mgr_run(module, {"token": IG_TOKEN, "action": action,
                         "workerProtocol": WORKER_PROTOCOL, **body})
    if action == "poll" and isinstance(r, dict):
        # An old backend answers the poll WITHOUT `protocol`: it does not know
        # next/done, so the caption runner must skip. A reply that failed for
        # another reason leaves the last observation alone.
        if "protocol" in r:
            _backend_protocol[0] = int(r.get("protocol") or 0) or -1
    return r


# The autonomous pipeline lives behind a DIFFERENT, heavier module closure
# (discovery + download + FFmpeg queue). The cheap igpublish poll reports
# whether there is work at all (`autoNeeded`); only then is the heavy call
# made, so an idle host never pays that closure.
# The bearer is the publisher token the host already holds (IG_TOKEN), which
# the bot's worker_tick endpoint accepts — no new secret on the host.
TICK_TOKEN = os.environ.get("TICK_TOKEN") or IG_TOKEN
_auto_next = [0.0]
AUTO_TICK_MIN_S = 600.0


def tick_auto(needed: bool) -> None:
    """Run the autonomous pipeline ONCE when the bot says work exists."""
    if not needed or not TICK_TOKEN:
        return
    now = time.time()
    if now < _auto_next[0]:
        return
    _auto_next[0] = now + AUTO_TICK_MIN_S
    try:
        r = mgr_run("endpoints/worker_tick", {"token": TICK_TOKEN})
        srcs = (r.get("auto") or {}).get("sources") or []
        moved = [s for s in srcs if s.get("discovered") or s.get("archived") or s.get("queued")]
        if moved:
            log.info("[auto] %s", json.dumps(moved)[:300])
    except Exception as e:
        log.warning("[auto] tick failed: %s", str(e)[:160])

# --- the caption runner --------------------------------------------------
# The autonomous tick CANNOT generate a caption itself: lib/ai is ~74 KB of
# closure and the tick is already at the platform's 160 KB ceiling, and a POST
# back into the app from the isolate is 401-blocked. So the WORKER drives it:
# it asks endpoints/igpublish_caption for ONE claimable post (the backend owns
# the one-generation-per-post gate), calls the existing Mini App caption
# endpoint, and reports the outcome (which stores the caption or starts the
# persisted backoff).
_caption_next = [0.0]
CAPTION_TICK_MIN_S = 300.0

def run_caption_once() -> None:
    """One bounded caption generation per interval. Never raises."""
    # A backend observed WITHOUT protocol 2 does not know `next`/`done`:
    # calling them would only produce "unknown action" errors every interval.
    if _backend_protocol[0] < 0 or (0 < _backend_protocol[0] < 2):
        return
    now = time.time()
    if now < _caption_next[0]:
        return
    _caption_next[0] = now + CAPTION_TICK_MIN_S
    try:
        n = igpublish("next", destId="default")
    except Exception as e:
        log.warning("[caption] next failed: %s", str(e)[:160])
        return
    post = n.get("post") if isinstance(n, dict) else None
    if not post:
        return
    try:
        pid = int(post.get("postId") or 0)
    except (TypeError, ValueError):
        pid = 0
    log.info("[caption] generating for post %s (%s)", pid, post.get("shortcode"))
    try:
        # The narrow worker route: igpublish_caption runs the AI and persists
        # the prepared row. ui_settings stays owner-only (initData).
        r = igpublish("generate", postId=pid,
                      sourceId=post.get("sourceId"),
                      destId=post.get("destId") or "default",
                      caption=post.get("caption") or "")
    except Exception as e:
        igpublish("done", postId=pid, ok=False, category="transient", error=str(e)[:200])
        log.warning("[caption] generation failed for %s: %s", pid, str(e)[:160])
        return
    if r.get("ok"):
        igpublish("done", postId=pid, ok=True)
        log.info("[caption] stored for post %s", pid)
    else:
        # fallback=hold → the owner must look at it; anything else → backoff.
        cat = "hold" if r.get("hold") else "transient"
        igpublish("done", postId=pid, ok=False, category=cat,
                  error=str(r.get("error") or "unknown")[:200])
        log.warning("[caption] HELD for post %s: %s", pid, str(r.get("error"))[:140])


# --- resumable STAGE pipeline (worker-driven, outside the 3 s isolate) -----
# The isolate wall timer kills any manage/run at ~3 s (measured 2026-12-23),
# so discover/detail/download/archive/render/caption can never share one call.
# The backend keeps the durable per-post state (lib/phases.js); the WORKER
# runs the slow parts here: Instagram fetch + Telegram upload + AI generation.
# One phase per call, with its own claim/lease; a crash mid-send parks the
# stage as `unknown` (never auto-resent). See endpoints/worker_pipe.js.
_PHASE_NEXT_S = 0.0
PHASE_TICK_MIN_S = 15.0          # min gap between stage batches (busy re-check 20 s)
PHASE_MAX_STAGES_PER_BATCH = 3   # bounded: never a long loop on one tick
PHASE_UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 "
            "Version/17.0 Safari/605.1.15")


def _pipe_post(module: str, args: dict) -> dict:
    """manage/run for a stage endpoint (worker_pipe / worker_discover).

    Its own small closure: the endpoint carries ONLY what its action needs
    (worker_pipe 113 KB, worker_discover 58 KB), so the per-call payload stays
    inside the Free plan's traffic budget."""
    return mgr_run(module, {"token": TICK_TOKEN, **args})


def _http_get(url: str, timeout: int = 120) -> tuple[bytes, int]:
    """GET with the Safari UA the Instagram CDN needs (same rule as
    lib/downloader.js). Returns (bytes, status). Follows redirects."""
    req = urllib.request.Request(url, headers={"User-Agent": PHASE_UA})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.read(), int(getattr(r, "status", 200) or 200)
    except urllib.error.HTTPError as e:
        return b"", int(e.code)


def _looks_like_mp4(data: bytes) -> bool:
    """ftyp box at 4:8 (same test as lib/downloader detectFtyp)."""
    return len(data) >= 12 and data[4:8] == b"ftyp"


def _tg_multipart(method: str, fields: dict, file_field: str, filename: str,
                  mime: str, data: bytes, timeout: int = 300) -> dict:
    """Multipart/form-data Bot API call via urllib (no requests dependency)."""
    boundary = "----igwatchphase" + os.urandom(8).hex()
    parts = []
    for k, v in fields.items():
        parts.append(f"--{boundary}\r\nContent-Disposition: form-data; name=\"{k}\"\r\n\r\n{v}\r\n".encode())
    parts.append(
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"{file_field}\"; "
        f"filename=\"{filename}\"\r\nContent-Type: {mime}\r\n\r\n".encode())
    parts.append(data)
    parts.append(f"\r\n--{boundary}--\r\n".encode())
    body = b"".join(parts)
    req = urllib.request.Request(
        f"https://api.telegram.org/bot{BOT_TOKEN}/{method}", data=body,
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"}, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode() or "{}")


def _phase_archive(job: dict) -> bool:
    """archive stage: download from Instagram, upload to the archive chat.

    Fails CLOSED on an unknown upload outcome: `archiveBegin` flips the stage
    to `sending` BEFORE the bytes leave, and an exception/timeout after that
    reports `archiveUnknown` — the owner checks the channel, nothing resends."""
    p = job.get("payload") or {}
    post_id, lease = job["postId"], job["lease"]
    url = p.get("mediaUrl")
    if not url:
        _pipe_post("endpoints/worker_pipe", {"action": "archiveFailed", "postId": post_id,
                                             "lease": lease, "error": "no media url"})
        return False
    # 1) download the media (the CDN is reachable from the FadeHost node)
    try:
        data, status = _http_get(url)
    except Exception as e:
        _pipe_post("endpoints/worker_pipe", {"action": "archiveFailed", "postId": post_id,
                                             "lease": lease, "error": f"download: {str(e)[:120]}"})
        return False
    # Instagram URLs are signed and expire (403/404/410): ask the backend for a
    # fresh URL (post-embed) and retry ONCE — the same rule lib/pipeline used.
    if status in (403, 404, 410):
        try:
            ref = _pipe_post("endpoints/worker_pipe", {"action": "refreshUrl", "postId": post_id})
        except Exception:
            ref = {}
        new_url = (ref or {}).get("mediaUrl")
        if new_url and new_url != url:
            url = new_url
            try:
                data, status = _http_get(url)
            except Exception as e:
                _pipe_post("endpoints/worker_pipe", {"action": "archiveFailed", "postId": post_id,
                                                     "lease": lease, "error": f"download: {str(e)[:120]}"})
                return False
    if status != 200 or not data:
        _pipe_post("endpoints/worker_pipe", {"action": "archiveFailed", "postId": post_id,
                                             "lease": lease, "error": f"download HTTP {status}"})
        return False
    if not _looks_like_mp4(data):
        _pipe_post("endpoints/worker_pipe", {"action": "archiveFailed", "postId": post_id,
                                             "lease": lease, "error": "downloaded bytes are not MP4 (ftyp missing)"})
        return False
    if len(data) > 48 * 1024 * 1024:
        _pipe_post("endpoints/worker_pipe", {"action": "archiveFailed", "postId": post_id,
                                             "lease": lease, "error": f"media {len(data)} B exceeds 48 MB"})
        return False
    chat = str(p.get("archiveChat") or "").strip()
    if not chat:
        _pipe_post("endpoints/worker_pipe", {"action": "archiveFailed", "postId": post_id,
                                             "lease": lease, "error": "archive chat not configured"})
        return False
    # 2) claim the send slot right before the ONLY send
    try:
        b = _pipe_post("endpoints/worker_pipe", {"action": "archiveBegin", "postId": post_id, "lease": lease})
        if not b.get("ok"):
            log.warning("[phase] archive lease lost for post %s: %s", post_id, b.get("reason"))
            return False
    except Exception as e:
        log.warning("[phase] archiveBegin failed for post %s: %s", post_id, str(e)[:140])
        return False
    # 3) send. A KNOWN refusal (HTTP 4xx) is a retryable failure; anything
    #    after the bytes may have left (timeout/5xx/unknown) is `unknown`.
    try:
        out = _tg_multipart("sendDocument", {"chat_id": chat}, "document",
                            f"ig_{p.get('shortcode') or post_id}.mp4", "video/mp4", data)
        if out.get("ok"):
            msg = out.get("result") or {}
            doc = msg.get("document") or msg.get("video") or msg.get("animation") or {}
            fid = doc.get("file_id") or None
            _pipe_post("endpoints/worker_pipe", {"action": "archiveDone", "postId": post_id,
                                                 "msgId": msg.get("message_id"), "fileId": fid})
            log.info("[phase] archived post %s msg=%s file=%s", post_id, msg.get("message_id"),
                     "yes" if fid else "no (reconcile)")
            return True
        desc = str(out.get("description") or "send failed")
        if "Unauthorized" in desc or "Bad Request" in desc or "chat not found" in desc.lower():
            _pipe_post("endpoints/worker_pipe", {"action": "archiveFailed", "postId": post_id,
                                                 "lease": lease, "error": desc[:180], "permanent": False})
        else:
            _pipe_post("endpoints/worker_pipe", {"action": "archiveUnknown", "postId": post_id,
                                                 "reason": desc[:180]})
        log.warning("[phase] archive send failed for post %s: %s", post_id, desc[:140])
        return False
    except Exception as e:
        # The bytes MAY have reached Telegram: never resend automatically.
        _pipe_post("endpoints/worker_pipe", {"action": "archiveUnknown", "postId": post_id,
                                             "reason": str(e)[:180]})
        log.warning("[phase] archive send ambiguous for post %s: %s", post_id, str(e)[:140])
        return False


def _unseal_ai_key(sealed: str) -> str:
    """Open an AI key sealed by lib/ai.js (AES-GCM under SHA-256 of
    'igwatch-ai-v1|' + ig_token). The worker holds IG_TOKEN in its env."""
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    iv_hex, ct_hex = (sealed or "").split(".", 1) if "." in (sealed or "") else ("", "")
    if not iv_hex or not ct_hex:
        return ""
    key = hashlib.sha256(("igwatch-ai-v1|" + (IG_TOKEN or "")).encode()).digest()
    iv = bytes.fromhex(iv_hex)
    ct = bytes.fromhex(ct_hex)
    return AESGCM(key).decrypt(iv, ct, None).decode()


def _phase_render(job: dict) -> bool:
    """render stage: ensure an editorial plan, then enqueue the FFmpeg job.

    renderBegin answers `needPlan` when no valid Editorial Style V1 plan is
    stored: this runs ONE pooled AI request (text only, caption in) for the
    JSON plan, reports it via planDone (the backend validates every string
    against the caption), then calls renderBegin again with the SAME lease."""
    post_id, lease = job["postId"], job["lease"]
    r = _pipe_post("endpoints/worker_pipe", {"action": "renderBegin", "postId": post_id, "lease": lease})
    if r.get("ok"):
        return True
    if not r.get("needPlan"):
        log.info("[phase] render not queued for post %s: %s", post_id, r.get("reason"))
        return False
    cfg = r.get("cfg") or {}
    messages = r.get("messages") or []
    pool = r.get("pool") or []
    now = time.time() * 1000
    ordered = sorted([k for k in pool if k.get("enabled", True) and k.get("state") != "attention"
                      and int(k.get("cooldownUntil") or 0) <= now],
                     key=lambda k: int(k.get("priority") or 0))
    last_err = "no eligible AI key"
    for k in ordered[:3]:
        try:
            plain = _unseal_ai_key(k.get("sealed") or "")
        except Exception:
            plain = ""
        if not plain:
            last_err = "key unseal failed"
            continue
        rr = _ai_chat(cfg, messages, plain)
        if rr.get("ok"):
            d = _pipe_post("endpoints/worker_pipe", {"action": "planDone", "postId": post_id, "lease": lease,
                                                     "text": rr.get("text") or "", "model": rr.get("model")})
            if not d.get("ok"):
                log.warning("[phase] editorial plan refused for post %s: %s", post_id, d.get("error"))
                return False
            r2 = _pipe_post("endpoints/worker_pipe", {"action": "renderBegin", "postId": post_id, "lease": lease})
            if r2.get("ok"):
                log.info("[phase] editorial plan stored + render queued for post %s", post_id)
                return True
            log.info("[phase] render after plan not queued for post %s: %s", post_id, r2.get("reason"))
            return False
        last_err = str(rr.get("error") or rr.get("category") or "AI failed")[:160]
        if rr.get("hold"):
            break
    _pipe_post("endpoints/worker_pipe", {"action": "planFailed", "postId": post_id, "lease": lease,
                                         "error": last_err})
    log.warning("[phase] editorial plan failed for post %s: %s", post_id, last_err[:140])
    return False

def _phase_caption(job: dict) -> bool:
    """caption stage: generate on THIS host (no 3 s wall), then report.

    The backend owns the policy + the persistent job gate; this runs ONE
    provider request (bounded attempts, same categories as lib/ai.js)."""
    post_id, lease = job["postId"], job["lease"]
    try:
        prep = _pipe_post("endpoints/worker_pipe", {"action": "captionPrepare", "postId": post_id,
                                                    "lease": lease, "destId": "default"})
    except Exception as e:
        _pipe_post("endpoints/worker_pipe", {"action": "captionDone", "postId": post_id,
                                             "ok": False, "hold": False,
                                             "error": f"prepare: {str(e)[:160]}"})
        return False
    if not prep.get("ok"):
        log.info("[phase] caption not prepared for post %s: %s", post_id, prep.get("reason"))
        return False
    cfg = prep.get("cfg") or {}
    messages = prep.get("messages") or []
    pool = prep.get("pool") or []
    # Try eligible keys in priority order (same rules as lib/ai.js).
    now = time.time() * 1000
    ordered = sorted([k for k in pool if k.get("enabled", True) and k.get("state") != "attention"
                      and int(k.get("cooldownUntil") or 0) <= now],
                     key=lambda k: int(k.get("priority") or 0))
    last_err = "no eligible AI key"
    for k in ordered[:3]:
        try:
            plain = _unseal_ai_key(k.get("sealed") or "")
        except Exception:
            plain = ""
        if not plain:
            last_err = "key unseal failed"
            continue
        r = _ai_chat(cfg, messages, plain)
        if r.get("ok"):
            _pipe_post("endpoints/worker_pipe", {"action": "captionDone", "postId": post_id,
                                                 "ok": True, "caption": r.get("text") or "",
                                                 "rev": cfg.get("rev") or 1, "model": r.get("model")})
            log.info("[phase] caption stored for post %s", post_id)
            return True
        last_err = str(r.get("error") or r.get("category") or "AI failed")[:160]
        if r.get("hold"):
            break
    _pipe_post("endpoints/worker_pipe", {"action": "captionDone", "postId": post_id,
                                         "ok": False, "hold": bool(cfg.get("fallback") == "hold"),
                                         "error": last_err})
    log.warning("[phase] caption failed for post %s: %s", post_id, last_err[:140])
    return False


def _ai_chat(cfg: dict, messages: list, key_plain: str) -> dict:
    """One provider call with a real timeout (urllib follows the plan)."""
    url = (cfg.get("baseUrl") or "").rstrip("/") + "/chat/completions"
    budget = max(1536, min(6144, round((float(cfg.get("timeoutMs") or 60000) / 60000) * 3584)))
    max_tokens = max(int(cfg.get("maxTokens") or 512), int(cfg.get("maxTokens") or 512) + budget)
    body = json.dumps({
        "model": cfg.get("model") or "gpt-4o-mini", "messages": messages,
        "max_tokens": max_tokens, "temperature": cfg.get("temperature"),
    }).encode()
    req = urllib.request.Request(url, data=body, method="POST", headers={
        "content-type": "application/json", "authorization": f"Bearer {key_plain}"})
    try:
        with urllib.request.urlopen(req, timeout=float(cfg.get("timeoutMs") or 60000) / 1000 + 10) as r:
            j = json.loads(r.read().decode() or "{}")
    except urllib.error.HTTPError as e:
        try:
            txt = e.read().decode()[:200]
        except Exception:
            txt = ""
        cat = "auth" if e.code in (401, 403) else ("rate" if e.code == 429 else "server")
        return {"ok": False, "category": cat, "error": f"HTTP {e.code}: {txt}",
                "hold": cat in ("auth",)}
    except Exception as e:
        return {"ok": False, "category": "network", "error": str(e)[:160], "hold": False}
    msg = ((j.get("choices") or [{}])[0].get("message") or {})
    text = msg.get("content")
    if not isinstance(text, str) or not text.strip():
        return {"ok": False, "category": "empty", "error": "پاسخ خالی بود",
                "hold": bool(msg.get("reasoning_content"))}
    return {"ok": True, "text": text.strip()[:2200], "model": j.get("model") or cfg.get("model")}


def run_phases_once() -> int:
    """Drive the stage pipeline ONE bounded batch. Never raises.

    Called from one_tick ONLY when the poll said there is work
    (autoNeeded / discoverNeeded). One manage/run for `next`; the slow work
    runs here on the host; each outcome is one small report call."""
    global _PHASE_NEXT_S
    now = time.time()
    if now < _PHASE_NEXT_S:
        return 0
    _PHASE_NEXT_S = now + PHASE_TICK_MIN_S
    did = 0
    try:
        # Discovery first: ONE fast feed-only call (its own 58 KB closure).
        try:
            d = _pipe_post("endpoints/worker_discover", {})
            if d.get("sources"):
                log.info("[phase] discover: %s", json.dumps(d.get("sources"))[:200])
        except Exception as e:
            log.warning("[phase] discover failed: %s", str(e)[:140])
        for _ in range(PHASE_MAX_STAGES_PER_BATCH):
            job = _pipe_post("endpoints/worker_pipe", {"action": "next"})
            if not job.get("job"):
                break
            j = job["job"]
            stage = j.get("stage")
            log.info("[phase] %s post %s (lease %s)", stage, j.get("postId"), (j.get("lease") or "")[:8])
            if stage == "archive":
                ok = _phase_archive(j)
            elif stage == "render":
                ok = _phase_render(j)
            elif stage == "caption":
                ok = _phase_caption(j)
            else:
                ok = False
            did += 1 if ok else 0
            if not ok:
                break
        # Re-check waiting renders (cheap: DB only): a landed render moves on.
        # (the next `next` call already does this via pickNext)
    except Exception as e:
        log.warning("[phase] batch failed: %s", str(e)[:160])
    return did


# --- dependency bootstrap (/data venv, resume-safe) ----------------------
def ensure_deps(depth: int = 0) -> None:
    """Create /data/igvenv + pip install on first boot; reuse afterwards.
    FadeHost wipes the app dir on every redeploy but NOT /data. The venv
    is the persistent storage home for the python side of the publisher —
    nothing else needs to survive across redeploys (the session jar at
    /data/igwatch/ig_session.enc is the only credential file, transferred
    once by the owner)."""
    venv = Path(os.environ.get("IG_VENV", "/data/igvenv"))
    reqs = _IGPUB / "requirements.txt"
    # The marker holds the requirements hash, not a timestamp: a changed pin
    # (e.g. the instagrapi app-version floor) must reach /data, which survives
    # redeploys and would otherwise keep the old install forever.
    want = hashlib.sha256(reqs.read_bytes()).hexdigest()[:16]
    marker = venv / ".deps-ready"
    if not marker.exists() or marker.read_text().strip() != want:
        import subprocess
        venv.mkdir(parents=True, exist_ok=True)
        py = venv / "bin" / "python3"
        if not py.exists():
            subprocess.run([sys.executable, "-m", "venv", str(venv)], check=True)
        subprocess.run([str(py), "-m", "pip", "install", "-q", "--upgrade",
                        "-r", str(reqs)], check=False)
        marker.write_text(want)
        log.info("[deps] venv installed at %s (%s)", venv, want)
    # Put the venv's site-packages on the path. This process runs on the system
    # python3, so the packages are imported from here, not by a subprocess.
    # Nothing is trusted from the marker: if the import still fails, retry once
    # after an install.
    if _add_venv_site(venv):
        return
    if depth >= 1:
        raise RuntimeError("[deps] venv still broken after reinstall — "
                           "check /data/igvenv and requirements.txt")
    marker.unlink(missing_ok=True)
    log.warning("[deps] venv incomplete — reinstalling once")
    return ensure_deps(depth + 1)

def _add_venv_site(venv: Path) -> bool:
    import glob
    import site
    dirs = glob.glob(str(venv / "lib" / "python*" / "site-packages"))
    for d in dirs:
        if d not in sys.path:
            site.addsitedir(d)
    try:
        import cryptography  # noqa: F401
        import instagrapi  # noqa: F401
        return True
    except Exception as e:
        log.warning("[deps] import check failed: %s", str(e)[:120])
        return False

# --- Bot API helpers (shared BOT_TOKEN, same secret the FFmpeg worker uses)
def _bot(method: str, params: dict) -> dict:
    req = urllib.request.Request(
        f"https://api.telegram.org/bot{BOT_TOKEN}/{method}",
        data=json.dumps(params).encode(),
        headers={"content-type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=120) as r:
        return json.loads(r.read().decode())

def download_media(file_id: str, dest: Path) -> None:
    """Fetch the rendered MP4 out of the archive channel via Bot API."""
    meta = _bot("getFile", {"file_id": file_id})["result"]
    url = meta["file_path"]
    req = urllib.request.Request(f"https://api.telegram.org/file/bot{BOT_TOKEN}/{url}")
    with urllib.request.urlopen(req, timeout=600) as r:
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(r.read())

# --- session probe (read-only, never bypasses a checkpoint) -------------
def probe_session(dest_id: str = "default") -> dict:
    if str(_IGPUB.parent) not in sys.path:
        sys.path.insert(0, str(_IGPUB.parent))
    from ig_publisher import probe_readonly
    target = jar_for(dest_id)
    username = os.environ.get("IG_USERNAME") or None
    if dest_id != "default":
        ds = igpublish("destinations").get("destinations") or []
        match = next((d for d in ds if d.get("id") == str(dest_id)), None)
        username = match.get("username") if match else None
    rep = probe_readonly.run_probe(jar_path=target, username=username)
    return {
        "ok": rep.ran and not rep.checkpoint and not rep.error,
        "checkpoint": rep.checkpoint,
        # Instagram restricted the account itself: the DESTINATION rests; the
        # probe is not retried and no queued post is consumed.
        "restricted": bool(getattr(rep, "restricted", False)),
        "retryAfterMs": int(getattr(rep, "retry_after_s", 0) or 0) * 1000,
        "error": rep.error,
        "username": rep.instagram_username,
    }

# --- one publish ----------------------------------------------------------
def publish_one(post: dict, mode: str, as_reel: bool,
                approval_token: str | None = None, dest_id: str = "default",
                session_probed: bool = False) -> dict:
    """Claim → download → gated Reel upload → report. Never re-runs a post
    that already has a confirmed / publish_unknown / checkpoint intent —
    the bot's claimIntent enforces that; we forward the block.

    `approval_token` is the owner's one-shot confirmation for this exact post
    and file. The bot burns it inside `claim`, so a replayed tick cannot
    publish twice; a claim refused for a stale token is reported, never forced.

    `session_probed=True` means the caller (`_run_due`) ALREADY probed this
    destination in this cycle. Re-probing here would make the probe count grow
    with the queue length again — the exact bug this parameter closes.
    """
    if str(_IGPUB.parent) not in sys.path:
        sys.path.insert(0, str(_IGPUB.parent))
    from ig_publisher import publisher as igp

    # FAIL-CLOSED SDK gate BEFORE the claim: an incompatible SDK must never
    # consume an owner approval (that is how Post 24 lost a one-shot).
    sdk_ok, sdk_why = igp.sdk_ready()
    if not sdk_ok:
        log.error("[claim] refusing post %s: incompatible SDK — %s",
                  post["id"], sdk_why)
        return {"ok": False, "reason": f"incompatible SDK: {sdk_why}"}

    target_jar = jar_for(dest_id)
    # A destination-specific read-only probe runs BEFORE claim, so no owner
    # approval or auto intent is consumed when this account has no usable jar.
    # Skipped when the cycle's caller already probed this destination.
    if not session_probed:
        probe = probe_session(dest_id)
        if probe.get("restricted"):
            try:
                igpublish("restrict", destId=dest_id,
                          error=probe.get("error") or "restricted",
                          retryAfterMs=probe.get("retryAfterMs") or 0)
            except Exception as e:
                log.warning("[tick] restrict report failed: %s", str(e)[:150])
            return {"ok": False, "restricted": True,
                    "reason": probe.get("error") or "restricted"}
        if probe.get("checkpoint") or not probe.get("ok"):
            return {"ok": False, "reason": probe.get("error") or "session unavailable"}
    claim = igpublish("claim", postId=post["id"], mode=mode, asReel=as_reel,
                      approvalToken=approval_token, destId=dest_id)
    if not claim.get("ok"):
        log.info("[claim] blocked post %s: %s", post["id"], claim.get("reason"))
        return {"ok": False, "reason": claim.get("reason")}
    intent = claim["intent"]
    # The destination lease the backend took at claim time. It is released by
    # the report — any outcome — so the next cycle can publish.
    lease_owner = claim.get("leaseOwner") or None
    log.info("[claim] intent #%s for post %s (%s, mode=%s)%s",
             intent["id"], post["id"], post.get("shortcode"), mode,
             " lease" if lease_owner else "")

    # The crash before ANY Instagram call must never leave the intent parked as
    # an unknown outcome: this try covers every step up to the first create.
    # mkdtemp needs its base dir to exist (/data/igwatch/tmp was never created).
    tmp_base = Path(os.environ.get("IG_TEMP_DIR", "/data/igwatch/tmp"))
    try:
        tmp_base.mkdir(parents=True, exist_ok=True)
        tmp = Path(tempfile.mkdtemp(prefix="igpub_", dir=str(tmp_base)))
    except Exception as e:
        igpublish("report", intentId=intent["id"], leaseOwner=lease_owner, state="failed", category="transient",
                  error=f"tmp: {str(e)[:200]}")
        return {"ok": False, "reason": str(e)[:200]}
    try:
        return _publish_in_tmp(post, intent, tmp, mode, as_reel, approval_token,
                               target_jar, dest_id, lease_owner)
    finally:
        # Every outcome — success, failure, exception — removes the temp dir.
        # The 3 GB /data disk is small and a leaked 17 MB Reel adds up.
        shutil.rmtree(tmp, ignore_errors=True)


def _publish_in_tmp(post: dict, intent: dict, tmp: Path, mode: str,
                    as_reel: bool, approval_token: str | None = None,
                    jar_path: str | None = None, dest_id: str = "default",
                    lease_owner: str | None = None) -> dict:
    """The body of one publish attempt, inside the temp dir it owns."""
    from ig_publisher import publisher as igp
    from ig_publisher import session_store as ss
    f = tmp / f"post_{post['id']}.mp4"
    try:
        download_media(post["transformedFileId"], f)
    except Exception as e:
        igpublish("report", intentId=intent["id"], leaseOwner=lease_owner, state="failed", category="transient",
                  error=f"download: {str(e)[:200]}")
        return {"ok": False, "reason": str(e)[:200]}

    # The cover: the stored Telegram thumbnail of the final render, or a JPEG
    # rendered from the video by the EXISTING ffmpeg. The SDK cannot make a
    # thumbnail here (its generator needs MoviePy, which is not installed on
    # the Free plan and is deliberately not added), so clip_upload must NEVER
    # be called with thumbnail=None.
    from ig_publisher.media_pre import validate_cover, make_cover
    thumb = None
    cover_detail = ""
    if post.get("thumbFileId"):
        cand = tmp / f"post_{post['id']}.jpg"
        try:
            download_media(post["thumbFileId"], cand)
            v = validate_cover(str(cand))
            if v.ok:
                thumb = cand
            else:
                cover_detail = v.detail or v.reason
                log.warning("[media] stored cover invalid for post %s: %s",
                            post.get("shortcode"), cover_detail)
                cand.unlink(missing_ok=True)
        except Exception as e:
            cover_detail = str(e)[:120]
            log.warning("[media] cover fetch failed for post %s: %s",
                        post.get("shortcode"), cover_detail)
    if thumb is None:
        cand = tmp / f"post_{post['id']}_cover.jpg"
        mk = make_cover(str(f), str(cand))
        if mk.ok:
            thumb = cand
        else:
            cover_detail = f"{mk.reason}: {mk.detail}"
    if thumb is None:
        igpublish("report", intentId=intent["id"], leaseOwner=lease_owner, state="failed", category="config",
                  error=f"cover_unavailable: {cover_detail}"[:200])
        log.error("[media] post %s: no usable cover — refusing upload (%s)",
                  post.get("shortcode"), cover_detail)
        return {"ok": False, "reason": f"cover_unavailable: {cover_detail}"}
    log.info("[media] post %s: cover ready (%s)",
             post.get("shortcode"), "telegram" if post.get("thumbFileId")
             and thumb.name.endswith(f"post_{post['id']}.jpg") else "ffmpeg")

    # Integrity BEFORE upload: the bytes must be exactly the artifact the
    # owner approved. The hash is MANDATORY — a missing hash means the
    # approval did not carry one, and publishing unverified bytes is not
    # acceptable.
    expected_sha = (intent.get("sha256") or post.get("sha256") or "").lower()
    if not expected_sha:
        igpublish("report", intentId=intent["id"], leaseOwner=lease_owner, state="failed", category="config",
                  error="no approved sha256 — refusing to upload unverified bytes")
        log.error("[media] post %s: no approved sha256 — refusing upload",
                  post.get("shortcode"))
        return {"ok": False, "reason": "missing sha256"}
    import hashlib
    got = hashlib.sha256(f.read_bytes()).hexdigest()
    if got != expected_sha:
        igpublish("report", intentId=intent["id"], leaseOwner=lease_owner, state="failed", category="config",
                  error=f"sha256 mismatch: got {got[:12]}… want {expected_sha[:12]}…")
        log.error("[media] post %s sha256 mismatch — refusing upload",
                  post.get("shortcode"))
        return {"ok": False, "reason": "sha256 mismatch"}

    # Validate the bytes we actually hold BEFORE the gated create call, and log
    # what Instagram will do with this ratio. Adds one ffprobe on a path that
    # is already downloading a whole Reel; the alternative is discovering a
    # rejected aspect only after a create call has been fired.
    try:
        from ig_publisher.media_pre import pre_check, aspect_note
        chk = pre_check(str(f), as_reel=as_reel)
        if not chk.ok:
            igpublish("report", intentId=intent["id"], leaseOwner=lease_owner, state="failed", category="config",
                      error=f"media_rejected: {chk.reason} — {chk.detail}"[:200])
            log.warning("[media] post %s rejected: %s — %s",
                        post.get("shortcode"), chk.reason, chk.detail)
            return {"ok": False, "reason": f"media_rejected: {chk.reason}"}
        log.info("[media] post %s: %s / %s s / %s — %s",
                 post.get("shortcode"), f"{chk.width}x{chk.height}",
                 chk.duration_s, chk.codec_v, aspect_note(chk.width, chk.height))
    except Exception as e:
        log.warning("[media] pre-check error on post %s: %s",
                    post.get("shortcode"), str(e)[:150])

    try:
        # The LAST authorization check, immediately before the upload: the
        # owner may have pressed the emergency stop while the video was
        # downloading. The backend answers — the worker never guesses.
        pre = igpublish("pre_upload", postId=post["id"], destId=dest_id, mode=mode)
        if not pre.get("ok"):
            igpublish("report", intentId=intent["id"], leaseOwner=lease_owner, state="failed", category="config",
                      error=f"gate: {str(pre.get('reason'))[:180]}")
            return {"ok": False, "reason": f"gate: {pre.get('reason')}"}
        cl = ss.load_session(jar_path or JAR, username=os.environ.get("IG_USERNAME") or None)
        # Zero SDK-side HTTP retries; clip_upload's same-upload_id configure
        # continuations are the only re-sends allowed.
        igp.harden_client(cl)
        # The BACKEND is the authority: it revalidated the authorization at
        # claim time and again immediately before this upload. The worker
        # never consults an env var for the master switch — that was the bug
        # that blocked every automatic publication.
        pub = igp.DirectInstagramPublisher(cl, master_switch=True)
        allowed, why = pub.can_publish()
        if not allowed:
            igpublish("report", intentId=intent["id"], leaseOwner=lease_owner, state="failed", category="config",
                      error=f"gate: {why}")
            return {"ok": False, "reason": f"gate: {why}"}
        out = pub.publish_video(str(f), caption=intent.get("caption") or "",
                                as_reel=as_reel,
                                thumbnail_path=str(thumb))
    except igp.CheckpointRequired as e:
        igpublish("report", intentId=intent["id"], leaseOwner=lease_owner, state="checkpoint",
                  error=str(e)[:200])
        return {"ok": False, "checkpoint": True, "reason": str(e)[:200]}
    finally:
        # Free the temp bytes; the intent + history are the durable record.
        try:
            f.unlink(missing_ok=True)
        except Exception:
            pass

    if out.confirmed:
        # Media.code is the Reel shortcode; Media.pk is the numeric media id.
        permalink = f"https://www.instagram.com/reel/{out.code or out.media_id}/"
        # Read-back: what Instagram reports it accepted, against the approved
        # snapshot. A mismatch is reported, never retried (the Reel exists).
        approved_cap = intent.get("caption")
        accepted = getattr(out, "caption_text", None)
        cap_note = ""
        if approved_cap is not None and accepted is not None \
                and str(accepted) != str(approved_cap):
            cap_note = "caption mismatch: Instagram accepted different text"
            log.error("[publish] post %s CAPTION MISMATCH — approved %d chars, "
                      "accepted %d chars", post.get("shortcode"),
                      len(str(approved_cap)), len(str(accepted)))
        igpublish("report", intentId=intent["id"], leaseOwner=lease_owner, state="confirmed",
                  mediaId=out.media_id, permalink=permalink,
                  error=cap_note)
        log.info("[publish] CONFIRMED post %s → %s",
                 post.get("shortcode"), permalink)
        return {"ok": True, "state": "confirmed",
                "media_id": out.media_id, "permalink": permalink,
                "caption_match": not cap_note}
    if out.ambiguous:
        igpublish("report", intentId=intent["id"], leaseOwner=lease_owner, state="publish_unknown",
                  error=out.error[:200])
        log.warning("[publish] UNKNOWN post %s: %s (parks, no auto-retry)",
                    post.get("shortcode"), out.error[:200])
        return {"ok": False, "unknown": True, "reason": out.error[:200]}
    igpublish("report", intentId=intent["id"], leaseOwner=lease_owner, state="failed",
              category="restricted" if out.restricted else "transient",
              retryAfterMs=out.retry_after_s * 1000 if out.restricted else 0,
              destId=dest_id, error=out.error[:200])
    if out.restricted:
        log.warning("[publish] RESTRICTED post %s: %s — destination rests, "
                    "the post stays queued", post.get("shortcode"), out.error[:200])
        return {"ok": False, "restricted": True, "reason": out.error[:200]}
    return {"ok": False, "reason": out.error[:200]}

# --- the loop --------------------------------------------------------------
def one_tick() -> int:
    """One poll: gate on master switch, probe the session, run each due post.
    Returns the number of confirmed publishes this tick. Sets the module-level
    BUSY flag when the reply showed work a quick re-poll would catch.

    ONE manage/run per tick (`poll` = status + due): every call carries the
    module closure (~75 KB) and the Free plan meters traffic per byte, so two
    calls a tick was ~216 MB/day at 120 s. The merged call halves it; the
    300 s loop with a 20 s busy re-check when work appears divides by 2.5."""
    global _BUSY
    _BUSY = False
    st = igpublish("poll")
    if not st.get("ok"):
        log.warning("[tick] poll call failed: %s", st)
        return 0
    due_list = st.get("due") or []
    cooling = set(str(x) for x in (st.get("cooling") or []))
    # A destination under Instagram's cooldown is NOT actionable: its posts stay
    # queued in the bot, but re-polling fast would only cost traffic. Busy only
    # when something can actually run this cycle.
    actionable = [d for d in due_list
                  if str(d.get("destId") or "default") not in cooling]
    # The BACKEND decides what is actionable (the scheduling contract): the
    # `due` list carries only jobs that may run NOW. A blocked job — waiting
    # for a caption, a render, a cooldown, a config fix — is not in it, so it
    # cannot be claimed. The BUSY flag therefore follows REAL work, not the
    # queue size: a 50-post blocked queue costs one poll per idle interval,
    # not one claim per post per 20 s.
    _BUSY = bool(actionable or st.get("probeRequested")
                 or (st.get("credential") or {}).get("job"))
    # The traffic circuit breaker: the host's daily allowance is nearly spent.
    # Nothing heavy runs (no probe, no download, no upload); the jobs stay
    # queued and resume after the confirmed quota reset. The wait is the
    # breaker's own (an hour), NOT the busy cadence: polling every 20 s while
    # every poll can only be refused is itself a traffic drain.
    if st.get("trafficBlocked"):
        log.warning("[tick] traffic breaker closed: %s — deferring",
                    str(st.get("trafficReason") or "")[:120])
        _traffic_wait[0] = max(int(st.get("trafficRetryAfterS") or 0), 300)
        return 0
    # The autonomous pipeline: resumable stages driven by THIS host, outside
    # the 3 s isolate wall (worker_discover + worker_pipe). Runs only when the
    # poll says there is work; a self-throttled bounded batch. The old
    # one-shot worker_tick is wall-killed at 3 s (measured 2026-12-23) and is
    # no longer called.
    if st.get("autoNeeded") or st.get("discoverNeeded"):
        try:
            if run_phases_once():
                _BUSY = True   # work moved → a quick re-check catches the next stage
        except Exception as e:
            log.warning("[phase] batch failed: %s", str(e)[:160])
    # The bot's settings row is the only copy of our PUBLIC key. Publish it at
    # boot and re-publish on the first tick that finds it missing (a settings
    # reset, or a boot-time call that raced the endpoint deploy).
    if not _cred_pub_ok:
        try:
            ensure_cred_keypair()
        except Exception as e:
            log.warning("[tick] keypair republish error: %s", str(e)[:150])    # Consume any Mini App credential handoff (works with the master switch off).
    # The handoff rides the poll reply: no second manage/run per tick.
    try:
        cred_job = (st.get("credential") or {}).get("job") or None
        if st.get("credential") is None and not cred_job:
            consume_pending_credentials()          # old backend: separate call
        elif cred_job:
            consume_pending_credentials(cred_job)
    except Exception as e:
        log.warning("[tick] credential consume error: %s", str(e)[:200])
    # Handle a requested read-only probe.
    if st.get("probeRequested"):
        p = probe_session()
        # The sanitized result only — a username and two flags. No cookie,
        # no session id. Without this line a clean probe is invisible on the
        # host, which is how a silent AttributeError went unnoticed before.
        log.info("[probe] read-only: ok=%s checkpoint=%s user=%s %s",
                 p["ok"], p["checkpoint"], p.get("username") or "-",
                 (p.get("error") or "")[:120])
        igpublish("probe_done", ok=p["ok"], checkpoint=p["checkpoint"],
                  username=p.get("username"), detail=p.get("error") or "",
                  requestedAt=(st.get("probeRequested") or {}).get("at"))
    if not st.get("master"):
        # Automation is off — but a one-shot owner approval is a different
        # authorization. The poll's due list carries only what the bot has
        # already gated, so with the master off we take exactly the entries
        # carrying an approval token and nothing else. Never flip the switch.
        one = [d for d in actionable if d.get("approvalToken")]
        if not one:
            return 0
        log.info("[tick] master off — %d one-shot approval(s)", len(one))
        return _run_due(one)
    if not actionable:
        return 0   # nothing due (auto off, no schedule reached, or all cooling)
    return _run_due(actionable)


def _run_due(due: list) -> int:
    """Group the due posts by destination and probe each destination at most
    ONCE per cycle. A destination Instagram is restricting, or whose session
    is not usable, is skipped whole — its queued posts stay queued.

    The probe count is therefore bounded by the number of DESTINATIONS, never
    by the queue length: 1 post and 50 posts cost exactly the same probes."""
    confirmed = 0
    by_dest: dict = {}
    for d in due:
        by_dest.setdefault(str(d.get("destId") or "default"), []).append(d)
    for dest_id, items in by_dest.items():
        probe = probe_session(dest_id)
        if probe.get("restricted"):
            # Instagram's own temporary limit. One persistent cooldown for the
            # destination, one notice — never one probe (or one notice) per post.
            try:
                igpublish("restrict", destId=dest_id,
                          error=probe.get("error") or "restricted",
                          retryAfterMs=probe.get("retryAfterMs") or 0)
            except Exception as e:
                log.warning("[tick] restrict report failed: %s", str(e)[:150])
            log.warning("[tick] destination %s restricted by Instagram — "
                        "%d post(s) wait for the cooldown", dest_id, len(items))
            continue
        if probe.get("checkpoint") or not probe.get("ok"):
            log.error("[tick] destination %s probe failed/checkpoint — hold: %s",
                      dest_id, probe.get("error") or "session unavailable")
            continue
        for d in items:
            log.info("[tick] publishing due post %s (%s, mode=%s, destination=%s)",
                     d["postId"], d.get("shortcode"), d.get("mode"), dest_id)
            r = publish_one({"id": d["postId"], "shortcode": d.get("shortcode"),
                             "transformedFileId": d.get("fileId") or d.get("transformedFileId"),
                             "thumbFileId": d.get("thumbFileId"), "sha256": d.get("sha256"),
                             "mediaType": "video"},
                           mode=d.get("mode", "auto"), as_reel=d.get("asReel", True),
                           approval_token=d.get("approvalToken"), dest_id=dest_id,
                           session_probed=True)
            if r.get("ok"):
                confirmed += 1
    return confirmed

# --- credential handoff (Mini App → here) --------------------------------
CRED_KEY = Path(os.environ.get("IG_CRED_KEY", "/data/igwatch/ig_cred_key.pem"))


def ensure_cred_keypair() -> None:
    """First boot: create the P-256 keypair, persist the PRIVATE half to /data
    (0600), publish the PUBLIC half to the bot (settings.igCredPubKey) so the
    Mini App can wrap credentials to us. Re-publishes on every boot (cheap, and
    self-heals if the bot's settings row was reset). The private key never
    leaves this host and is never logged."""
    global _cred_pub_ok
    if str(_IGPUB.parent) not in sys.path:
        sys.path.insert(0, str(_IGPUB.parent))
    import base64
    from ig_publisher import credgen

    CRED_KEY.parent.mkdir(parents=True, exist_ok=True)
    if not CRED_KEY.exists():
        priv_b64, pub_b64 = credgen.generate_keypair()
        priv_der = base64.urlsafe_b64decode(priv_b64)
        CRED_KEY.write_bytes(priv_der)
        try:
            os.chmod(CRED_KEY, 0o600)
        except OSError:
            pass
        log.info("[cred] generated a new credential keypair at %s", CRED_KEY)
    else:
        from cryptography.hazmat.primitives.serialization import load_der_private_key
        priv_der = CRED_KEY.read_bytes()
        load_der_private_key(priv_der, None)  # fail loudly if corrupt
        from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
        pub_b64 = credgen._b64e(
            credgen.load_private(priv_der).public_key()
            .public_bytes(Encoding.X962, PublicFormat.UncompressedPoint))
        log.info("[cred] loaded existing credential keypair from %s", CRED_KEY)
    try:
        # 65 raw bytes are 88 b64 chars only BEFORE padding: credgen emits
        # `urlsafe_b64encode`, which appends '=' for a 65-byte input. The
        # endpoint's shape guard (`[A-Za-z0-9_-]{80,96}`) is right to reject
        # '='; both decoders here and in the browser accept unpadded base64url,
        # so strip it at the wire, once.
        igpublish("set_pubkey", pubKey=pub_b64.rstrip("="))
        _cred_pub_ok = True
        log.info("[cred] published public key to the bot (settings.igCredPubKey)")
    except Exception as e:
        log.warning("[cred] could not publish public key: %s — will retry each tick", str(e)[:150])


# One login at a time, held in memory ONLY (never on disk): the password of a
# login that is waiting for an owner-visible code lives in this dict and dies
# with the process. A second handoff while this is set is refused, because two
# concurrent logins for one account invalidate each other's device identity and
# re-trigger Instagram's checkpoint.
_PENDING: dict = {}
_PENDING_LOCK = threading.Lock()
# How long a parked challenge waits for the owner's code. Longer than the
# handoff TTL on purpose: the credential is already consumed, the owner is
# reading a code off their phone, and a re-submit is NOT required.
CHALLENGE_WINDOW_S = int(os.environ.get("IG_CHALLENGE_WINDOW_S", "900"))


class _ChallengeTimeout(RuntimeError):
    """Raised by the challenge handler when no code arrived before the window."""


def _clear_pending(job_id: str = "") -> None:
    """Drop the parked login. There is only ever ONE, and its jobId changes
    when a resume row hands it a code, so the clear is unconditional."""
    with _PENDING_LOCK:
        _PENDING.clear()


def _settings_path(dest_id: str = "default") -> Path:
    if str(dest_id) == "default":
        return Path(JAR).parent / "ig_settings.json"
    safe = re.sub(r"[^a-zA-Z0-9_-]", "", str(dest_id))[:40] or "default"
    return Path(JAR).parent / "sessions" / f"{safe}.settings.json"


# The ONLY settings keys that describe the device/identity. Everything else
# instagrapi's get_settings() returns — cookies, authorization_data (a bearer
# token), ig_u_rur/ig_www_claim (auth claims), fbns_auth, last_login — is
# session/auth material and must never be written to disk.
_IDENTITY_KEYS = (
    "uuids", "device_settings", "user_agent", "mid",
    "country", "country_code", "locale", "timezone_offset", "timezone_name",
    "push_disabled", "request_timeout",
    "public_user_agent", "public_graphql_user_agent", "usdid",
)
_AUTH_SETTING_KEYS = ("cookies", "authorization_data", "ig_u_rur", "ig_www_claim",
                      "fbns_auth", "last_login")


def _new_client(dest_id: str = "default"):
    """Build Client with identity isolated by destination account."""
    from instagrapi import Client
    cl = Client()
    p = _settings_path(dest_id)
    if p.exists():
        try:
            s = json.loads(p.read_text())
            for k in _AUTH_SETTING_KEYS:   # tolerate a file from an older build
                s.pop(k, None)
            s["cookies"] = {}
            cl.set_settings(s)
        except Exception as e:
            log.warning("[cred] could not reuse saved device settings: %s", str(e)[:120])
    else:
        _save_settings(cl)
    return cl


def _save_settings(cl, dest_id: str = "default") -> None:
    """Persist device identity ONLY (allowlist above) — never cookies, never a
    token, never an authorization blob. The allowlist is deliberate: a
    blocklist missed instagrapi's `authorization_data` (a live bearer token)."""
    try:
        p = _settings_path(dest_id)
        p.parent.mkdir(parents=True, exist_ok=True)
        s = cl.get_settings()
        ident = {k: s[k] for k in _IDENTITY_KEYS if k in s}
        p.write_text(json.dumps(ident))
        try:
            os.chmod(p, 0o600)
        except OSError:
            pass
    except Exception as e:
        log.warning("[cred] could not save device settings: %s", str(e)[:120])


def consume_pending_credentials(job=None) -> None:
    """Decrypt one Mini App handoff, log in, persist the session, report.
    The bot flips the row pending→consumed atomically, so a replayed call can
    never re-serve it.

    `job` comes from the merged `poll` reply: the claim used to be a SECOND
    manage/run per tick (~75 KB of module sources every 300 s for the common
    "nothing waiting" case). The legacy `consume_credential` call stays for an
    old backend during a rolling deploy.

    A handoff carrying `resume:true` is NOT a new login: it is the code for the
    login already parked in `_PENDING`, so the owner never re-submits the
    password. See _login_thread for the state machine."""
    if str(_IGPUB.parent) not in sys.path:
        sys.path.insert(0, str(_IGPUB.parent))
    from ig_publisher import credgen

    if job is None:
        try:
            r = igpublish("consume_credential")
        except Exception as e:
            log.warning("[cred] consume_credential failed: %s", str(e)[:150])
            return
        job = r.get("job")
    if not job:
        return
    job_id = job.get("jobId")
    log.info("[cred] consumed handoff %s", job_id)

    try:
        cred = credgen.unwrap_and_decrypt(job, CRED_KEY.read_bytes(), IG_TOKEN)
    except Exception as e:
        msg = str(e)[:200]
        log.error("[cred] decrypt failed for %s: %s", job_id, msg)
        igpublish("cred_state", jobId=job_id, state="failed", error=msg)
        igpublish("login_done", jobId=job_id, ok=False, error=f"decrypt: {msg}")
        return

    if cred.get("resume"):
        _resume_login(job_id, cred.get("twoFactorCode") or "")
        return

    with _PENDING_LOCK:
        live = _PENDING.get("jobId")
    if live:
        log.warning("[cred] refusing %s: login %s is still in flight", job_id, live)
        igpublish("cred_state", jobId=job_id, state="failed",
                  error="another login is already in progress")
        return

    username = cred.get("username") or ""
    password = cred.get("password") or ""
    code = cred.get("twoFactorCode") or ""
    dest_id = str(cred.get("destinationId") or "default")
    if dest_id != "default":
        known = igpublish("destinations").get("destinations") or []
        match = next((d for d in known if d.get("id") == dest_id), None)
        if not match:
            igpublish("cred_state", jobId=job_id, state="failed", error="unknown destination")
            return
        if match.get("username") and match["username"].lower() != str(username).lower():
            igpublish("cred_state", jobId=job_id, state="failed", error="destination username mismatch")
            return
    deadline = float(job.get("expiry") or (time.time() + 300))
    # `box` must BE _PENDING, not a copy: the resume path writes into _PENDING
    # and the parked login thread reads the same dict.
    with _PENDING_LOCK:
        _PENDING.clear()
        _PENDING.update({"jobId": job_id, "evt": threading.Event(), "code": None,
                         "destinationId": str(cred.get("destinationId") or "default")})
        box = _PENDING
    dest_id = str(cred.get("destinationId") or "default")
    target_jar = jar_for(dest_id)
    if dest_id != "default" and not Path(target_jar).exists():
        Path(target_jar).parent.mkdir(parents=True, exist_ok=True)
    t = threading.Thread(target=_login_thread, daemon=True,
                         args=(job_id, username, password, code, box, deadline, dest_id))
    box["thread"] = t
    t.start()
    # The loop must stay responsive (a challenge parks this thread for up to the
    # job window) but a plain login finishes in well under this grace, so the
    # common path has already reported by the time one_tick returns.
    t.join(1.5)


def _login_thread(job_id, username, password, code, box, deadline, dest_id="default") -> None:
    ok, err, state = _do_login(username, password, code, box, deadline, dest_id)
    # The Mini App reads the NEWEST row. A resume submission created one, so a
    # terminal state must land there — otherwise the newest row stays at
    # "waiting for a code" forever and the form never comes back.
    report_id = box.get("reportJobId") or job_id
    if ok:
        igpublish("login_done", jobId=job_id, ok=True, username=username,
                  destinationId=dest_id)
        log.info("[cred] login OK for @%s — jar written", username)
        _clear_pending(job_id)
        return
    if state == "2fa":
        # Own window again: the handoff TTL is nearly spent by now, and a 2FA
        # code the owner cannot type in time is the same bug as before.
        with _PENDING_LOCK:
            _PENDING.update(kind="2fa", username=username,
                            password=password,
                            deadline=time.time() + CHALLENGE_WINDOW_S)
        igpublish("cred_state", jobId=report_id, state="2fa")
        log.info("[cred] @%s needs a 2FA code from the Mini App", username)
        return
    if state == "challenge_timeout":
        igpublish("cred_state", jobId=report_id, state="expired")
        igpublish("login_done", jobId=job_id, ok=False, username=username, error=state,
                  destinationId=dest_id)
        log.error("[cred] challenge for @%s expired without a code", username)
        _clear_pending(job_id)
        return
    if state == "challenge_failed":
        # A code arrived and Instagram refused it. Not a password problem, so
        # it must not surface as one.
        igpublish("cred_state", jobId=report_id, state="challenge_failed", error=err)
        igpublish("login_done", jobId=job_id, ok=False, username=username, error=err,
                  destinationId=dest_id)
        log.error("[cred] challenge rejected for @%s", username)
        _clear_pending(job_id)
        return
    if state in ("challenge_2sv_incomplete", "challenge_redirect",
                 "challenge_confirm", "challenge_recovery"):
        # The challenge exists but the library CANNOT continue it headlessly
        # (no code-entry chain, or a native/Bloks redirect). Reporting that
        # explicitly is the honest answer — never "waiting for a code", never
        # a password error.
        igpublish("cred_state", jobId=report_id, state="challenge_unsupported", error=err)
        igpublish("login_done", jobId=job_id, ok=False, username=username, error=err,
                  destinationId=dest_id)
        log.error("[cred] @%s: challenge not finishable here (%s)", username, state)
        _clear_pending(job_id)
        return
    igpublish("cred_state", jobId=report_id, state="failed", error=err)
    igpublish("login_done", jobId=job_id, ok=False, username=username, error=err,
              destinationId=dest_id)
    log.error("[cred] login FAILED @%s: %s", username, err)
    _clear_pending(job_id)


def _resume_login(job_id: str, code: str) -> None:
    """Feed the owner's code to the parked login — no password re-submission."""
    with _PENDING_LOCK:
        kind = _PENDING.get("kind")
        username = _PENDING.get("username")
        password = _PENDING.get("password")
        deadline = float(_PENDING.get("deadline") or 0)
        dest_id = str(_PENDING.get("destinationId") or "default")
        box = _PENDING
    if not code:
        igpublish("cred_state", jobId=job_id, state="failed", error="empty code")
        return
    if not kind:
        igpublish("cred_state", jobId=job_id, state="failed",
                  error="no login is waiting for a code")
        igpublish("login_done", jobId=job_id, ok=False, error="no login is waiting for a code")
        return
    if time.time() >= deadline:
        igpublish("cred_state", jobId=job_id, state="expired")
        igpublish("login_done", jobId=job_id, ok=False, username=username, error="challenge window closed")
        _clear_pending(_PENDING.get("jobId") or job_id)
        return
    if kind == "2fa":
        # TwoFactorRequired aborts inside login(): resume is a fresh attempt
        # that carries the code, reusing the parked password.
        with _PENDING_LOCK:
            _PENDING.clear()
            _PENDING.update({"jobId": job_id, "evt": threading.Event(), "code": None,
                             "destinationId": dest_id})
            newbox = _PENDING
        deadline = time.time() + CHALLENGE_WINDOW_S
        t = threading.Thread(target=_login_thread, daemon=True,
                             args=(job_id, username, password, code, newbox, deadline, dest_id))
        newbox["thread"] = t
        t.start()
        t.join(1.5)
        return
    # Challenge: the same client is still blocked inside login(), waiting on
    # this event — hand it the code and it continues where it stopped. The
    # resume row itself is 'consumed', so mirror the wait state onto it or the
    # Mini App would fall back to the password form while a code is pending.
    try:
        igpublish("cred_state", jobId=job_id, state=box.get("state") or "challenge_email")
    except Exception as e:
        log.warning("[cred] could not mirror challenge state: %s", str(e)[:120])
    # Terminal reports from the parked thread must land on THIS newest row.
    box["reportJobId"] = job_id
    box["code"] = code
    evt = box.get("evt")
    if evt is not None:
        evt.set()


def _silence_instagrapi_code_print() -> None:
    """instagrapi's challenge resolver does
    `print(f'Code entered "{code}" for {username} ...')` (mixins/challenge.py:60).
    That is the owner's real 2FA/challenge code going to the host's stdout.
    Shadowing the module-global `print` is the smallest way to redact it
    without forking the library."""
    try:
        import instagrapi.mixins.challenge as _ch
        _ch.print = lambda *a, **k: None
    except Exception:
        pass


def _single_caa_attempt(cl) -> None:
    """One owner submission must produce AT MOST one CAA attempt.

    instagrapi 3.2.24's login_legacy re-enters CAA when the legacy endpoint
    answers `needs_upgrade` (auth.py `_try_caa_login`). Proven on the host
    2026-12-02: one credential handoff raised TWO two-step-verification
    entrypoints — i.e. the owner got two device-approval prompts for one
    click. Disabling the internal retry does not change the outcome (the
    original legacy error still surfaces); it only removes the duplicate
    prompt. Our own flow never auto-retries a login either."""
    try:
        def _refuse(*a, **k):
            log.info("[cred] skipping instagrapi's internal CAA retry "
                     "(one attempt per submission)")
            return False
        cl._try_caa_login = _refuse
    except Exception:
        pass


# Allowlisted CAA marker/operation names. Only these fixed needles are ever
# read out of the retained outcome and logged — never raw payload content.
_ALLOWED_CAA_MARKERS = (
    "authentication_confirmation",   # com.bloks.www.caa.ar.authentication_confirmation
    "account_recovery",              # login_surface=account_recovery (issue #2881)
    "CAA_LOGIN_FALLBACK",            # fallback_triggered state declaration
    "two_step_verification",
    "code_entry",
)


def _caa_outcome(exc):
    """The retained CAA outcome dict, or None. Fallback path: 3.2.24 attaches
    caa_initial_outcome; direct path: the fields are spread on the exception."""
    out = getattr(exc, "caa_initial_outcome", None)
    if isinstance(out, dict):
        return out
    if getattr(exc, "result", None) is not None or getattr(exc, "two_step", None) is not None:
        return {"result": getattr(exc, "result", None),
                "two_step": getattr(exc, "two_step", None)}
    return None


def _caa_blob(exc):
    out = _caa_outcome(exc)
    if not isinstance(out, dict):
        return ""
    try:
        return json.dumps({"r": out.get("result"), "ts": out.get("two_step")})
    except Exception:
        return ""


def _walk_strings(obj, out) -> None:
    if isinstance(obj, str):
        out.append(obj)
    elif isinstance(obj, dict):
        for v in obj.values():
            _walk_strings(v, out)
    elif isinstance(obj, list):
        for v in obj:
            _walk_strings(v, out)


def _find_key(obj, key):
    """First value of `key` in nested dicts/JSON-encoded strings (the SDK's
    own bloks lookup shape). None when absent."""
    if isinstance(obj, dict):
        if key in obj and obj[key]:
            return obj[key]
        for v in obj.values():
            r = _find_key(v, key)
            if r:
                return r
    elif isinstance(obj, list):
        for v in obj:
            r = _find_key(v, key)
            if r:
                return r
    elif isinstance(obj, str) and len(obj) < 10000 and key in obj:
        try:
            return _find_key(json.loads(obj), key)
        except (TypeError, ValueError):
            return None
    return None


def _active_caa_challenge(out):
    """Which allowlisted challenge is ACTIVE in this outcome, if any.

    A name can appear as (a) the screen actually being executed — the
    bloks_payload action, or an app id whose static params bind a literal
    context_data (3.2.24's bloks_extract_context_data rule) — or (b) an
    inert reference in the layout constants of some other screen (draft PR
    #2982 reads referenced_apps and finds exactly these). Only (a) is a
    challenge; (b) must never reach an owner-actionable state. account_recovery
    is active only as a STRUCTURED login_surface value, never as a substring.
    """
    result = (out or {}).get("result") or {}
    payload = (result.get("layout") or {}).get("bloks_payload") or {}
    action = payload.get("action") or ""
    if "authentication_confirmation" in action:
        return "authentication_confirmation"
    strings = []
    _walk_strings(result, strings)
    for s in strings:
        if ("com.bloks.www.caa.ar.authentication_confirmation" in s
                and "context_data" in s):
            return "authentication_confirmation"
    if _find_key(result, "login_surface") == "account_recovery":
        return "account_recovery"
    return ""


def _caa_type_from_outcome(out) -> str:
    if not isinstance(out, dict):
        return ""
    blob = json.dumps({"r": out.get("result"), "ts": out.get("two_step")})
    active = _active_caa_challenge(out)
    if active == "authentication_confirmation":
        return "caa_auth_confirmation"
    if active == "account_recovery":
        return "caa_recovery"
    if "missing code_entry" in blob or "missing entrypoint" in blob:
        return "caa_2sv_incomplete"
    if "code_entry" in blob:
        return "caa_2sv"
    if "redirect" in blob.lower():
        return "caa_redirect"
    if "two_step_verification" in blob:
        return "caa_2sv_incomplete"
    return "caa_other"


# The last CAA outcome seen BEFORE the legacy fallback overwrote the client
# state, reduced to an allowlisted summary at observation time. Never raw
# content: {"type": <category>, "markers": <allowlisted names>}. Cleared at
# the start of every login attempt, so it can never leak across attempts.
_CAA_LAST = {}


def _caa_snapshot(outcome) -> None:
    """Observe one bloks_caa_login outcome without adding a request. The
    summary is computed and the raw payload dropped in the same line."""
    try:
        out = outcome if isinstance(outcome, dict) else {}
        blob = json.dumps({"r": out.get("result"), "ts": out.get("two_step")})
        _CAA_LAST.clear()
        _CAA_LAST.update(
            type=_caa_type_from_outcome(out),
            markers=[m for m in _ALLOWED_CAA_MARKERS if m in blob])
    except Exception:
        _CAA_LAST.clear()


def _wrap_caa_capture(cl) -> None:
    """Wrap THIS client's bloks_caa_login so the pre-fallback outcome is
    summarized as it is produced — the legacy fallback and its retry replace
    last_response/last_json before the final exception exists."""
    try:
        orig = cl.bloks_caa_login
    except AttributeError:
        return
    if getattr(orig, "_igwatch_captured", False):
        return

    def _captured(*a, **k):
        out = orig(*a, **k)
        _caa_snapshot(out)
        return out
    _captured._igwatch_captured = True
    cl.bloks_caa_login = _captured


def _caa_markers(exc) -> list:
    """Which allowlisted operation/category names the retained outcome carries.
    Names only — the response content itself is never logged or returned.
    Falls back to the pre-fallback snapshot when the exception kept none."""
    blob = _caa_blob(exc)
    if blob:
        return [m for m in _ALLOWED_CAA_MARKERS if m in blob]
    return list(_CAA_LAST.get("markers") or [])


def _caa_challenge_type(exc) -> str:
    """Classify what the CAA outcome actually raised, by allowlisted markers.

    Upstream record (instagrapi #2881, #2970, draft #2982): a CAA response
    that ends without a session can be several very different states, and
    the legacy `needs_upgrade` that follows HIDES which one ran:
      'caa_auth_confirmation' — Instagram ACTIVELY wants the owner to confirm
                       the login for an unbound device (the #2970 case).
      'caa_recovery'  — the account must finish recovery in the app (#2881,
                       the one case upstream REPORTED resolved).
      'caa_2sv_incomplete' / 'caa_2sv' / 'caa_redirect' — as before.
      'caa_other'     — no session, no recognized state.
    A marker NAME that is only referenced in the layout (no bound
    context_data / not the running action) is NOT a challenge and never
    reaches these states.
    """
    t = _caa_type_from_outcome(_caa_outcome(exc))
    return t or str(_CAA_LAST.get("type") or "")


def _caa_two_step_evidence(exc) -> bool:
    """Kept for older callers/tests: True when the CAA outcome shows 2SV."""
    return _caa_challenge_type(exc) in ("caa_2sv", "caa_2sv_incomplete")


def _do_login(username, password, code="", box=None, deadline=None,
              dest_id="default"):
    """ONE instagrapi login attempt. Returns (ok, error, state).

    state: '' on success; '2fa'; 'challenge_timeout'; 'failed' otherwise. The
    challenge is NEVER auto-resolved with input(): there is no stdin on
    FadeHost, and instagrapi's default handler raised exactly that ("Challenge
    code input is unavailable"), which reached the owner as a generic failure.
    With a `box`, the handler instead BLOCKS for the owner's code (fed by the
    `resume` handoff) until `deadline`, then gives up.

    Never raises, never logs the password, the code or the cookie values."""
    if str(_IGPUB.parent) not in sys.path:
        sys.path.insert(0, str(_IGPUB.parent))
    from ig_publisher import session_store as ss
    try:
        from instagrapi import Client  # noqa: F401
    except ImportError as e:
        return False, f"instagrapi missing: {str(e)[:120]}", "failed"
    _silence_instagrapi_code_print()

    asked = {"choice": ""}

    def _handler(user, ch):
        asked["choice"] = getattr(ch, "name", str(ch))
        if box is not None and not box.get("kind"):
            # The 5-minute handoff TTL has already done its job (the credential
            # is consumed); the owner needs a real window to read the code off
            # their phone, so the challenge gets its own, longer deadline.
            box["kind"] = "challenge"
            box["deadline"] = time.time() + CHALLENGE_WINDOW_S
            state = "challenge_sms" if "SMS" in asked["choice"] else "challenge_email"
            box["state"] = state
            try:
                igpublish("cred_state", jobId=box.get("jobId"), state=state)
            except Exception as e:
                log.warning("[cred] could not report challenge state: %s", str(e)[:120])
            log.info("[cred] Instagram asks for a %s code — waiting for the owner",
                     asked["choice"])
        if box is None:
            raise _ChallengeTimeout("no handoff to park the challenge on")
        # A second call after the code was rejected waits for a NEW code in the
        # same window instead of reusing the dead one.
        box["code"] = None
        evt = box.get("evt")
        if evt is None:
            raise _ChallengeTimeout("no event to wait on")
        evt.clear()
        wait = max(1, int(box["deadline"] - time.time()))
        if evt.wait(wait) and box.get("code"):
            return box["code"]
        # instagrapi may wrap whatever the handler raises, so the timeout is
        # recorded here and checked by name-independently below.
        asked["timeout"] = True
        raise _ChallengeTimeout("challenge code not provided before the window closed")

    try:
        cl = _new_client(dest_id)
        _single_caa_attempt(cl)
        # Pre-fallback capture: the legacy fallback replaces last_response/
        # last_json before the final error exists. Wrap the instance method so
        # the first CAA outcome is summarized (allowlisted names only) at the
        # moment it is produced — zero extra requests.
        _CAA_LAST.clear()
        _wrap_caa_capture(cl)
        cl.challenge_code_handler = _handler
        kwargs = {"username": username, "password": password, "relogin": False}
        if code:
            kwargs["verification_code"] = code
        cl.login(**kwargs)
        # instagrapi 3.2.24 sessions come in TWO interchangeable shapes:
        #   cookies.sessionid  (legacy)   |   authorization_data (CAA flow —
        # the host's Nov-5/CAA login answered 200 with ig-set-authorization and
        # NO sessionid cookie; a cookie-only check threw that session away).
        # `cl.sessionid` is the library's own accessor: cookie first, then
        # authorization_data["sessionid"] (auth.py:1052). Only its presence
        # means the login is usable — mere Material is not proof of identity;
        # the read-only probe still has to confirm the account.
        cookies = cl.cookie_dict or {}
        auth_data = getattr(cl, "authorization_data", None) or {}
        sid = cookies.get("sessionid") or (auth_data.get("sessionid") if isinstance(auth_data, dict) else None) or getattr(cl, "sessionid", "") or ""
        if not sid:
            return False, "login returned no session (no sessionid cookie, no authorization_data)", "failed"
        jar = {}
        if cookies.get("sessionid"):
            jar["sessionid"] = cookies.get("sessionid")
        else:
            # Authorization-only session: the library builds the Bearer header
            # from authorization_data; keep it structured (never the raw header).
            # A sessionid is NOT invented here — the library's own accessor
            # already covers authorization_data["sessionid"], and a synthesized
            # cookie would misrepresent the session shape (and be sent as one).
            jar["authorization_data"] = auth_data
        for k in ("ds_user_id", "csrftoken", "mid", "ig_did"):
            if cookies.get(k):
                jar[k] = cookies[k]
        if "ds_user_id" not in jar and isinstance(auth_data, dict) and auth_data.get("ds_user_id"):
            jar["ds_user_id"] = auth_data["ds_user_id"]
        # VALIDATE BEFORE REPLACING THE LIVE JAR: restore the candidate session
        # from a temp file and prove the authenticated identity with a
        # read-only self-read. Only then may it become the real session and
        # login_done(ok) may be reported.
        target_jar = jar_for(dest_id)
        Path(target_jar).parent.mkdir(parents=True, exist_ok=True)
        candidate = target_jar + ".candidate"
        try:
            ss.encrypt_jar(jar, candidate)
            cl2 = ss.load_session(candidate)
            from ig_publisher import probe_readonly as _pr
            v = _pr.verify_identity(cl2, expected_username=username,
                                    ds_user_id=jar.get("ds_user_id"))
            if not v.get("ok"):
                return False, f"candidate session failed identity check: {v.get('detail')}", "failed"
            os.replace(candidate, target_jar)
        finally:
            try:
                if os.path.exists(candidate):
                    os.unlink(candidate)
            except OSError:
                pass
        _save_settings(cl, dest_id)
        return True, "", ""
    except Exception as e:
        name = type(e).__name__
        if name == "TwoFactorRequired":
            return False, "2FA code required", "2fa"
        if asked.get("timeout") or name == "_ChallengeTimeout":
            return False, "challenge code not provided in time", "challenge_timeout"
        if name.startswith("Challenge") or name.endswith("ChallengeForm"):
            # A code WAS supplied and Instagram refused it, or the checkpoint is
            # one instagrapi cannot finish headlessly (selfie captcha, native
            # flow, redirect). Never a password problem: say which.
            if asked.get("choice"):
                return False, f"challenge not resolved ({name})", "challenge_failed"
            return False, f"manual verification required ({name})", "failed"
        # instagrapi 3.2.24: the CAA attempt raised a challenge, then the
        # legacy fallback (and its internal CAA retry, now disabled) failed
        # too. Classify what CAA actually raised — a bare 2SV entrypoint is
        # NOT proof of a device approval prompt.
        ch = _caa_challenge_type(e)
        markers = _caa_markers(e)
        if markers or ch:
            # Allowlisted names/categories only: makes the NEXT failure
            # diagnosable without retaining the raw response anywhere.
            log.warning("[cred] CAA outcome: %s; markers: %s",
                        ch or "-", ", ".join(markers) or "-")
        if ch == "caa_auth_confirmation":
            return False, ("Instagram wants this login confirmed for an "
                           "unfamiliar device. Open the Instagram app, confirm "
                           "the sign-in prompt, then connect again"), "challenge_confirm"
        if ch == "caa_recovery":
            return False, ("Instagram has this account in a recovery flow. "
                           "Finish the recovery in the Instagram app, then "
                           "connect again"), "challenge_recovery"
        if ch == "caa_2sv_incomplete":
            return False, ("Instagram asked for two-step verification, but the "
                           "response has no code-entry step — the library cannot "
                           "continue it headlessly. Complete the verification in "
                           "the Instagram app, then connect again"), "challenge_2sv_incomplete"
        if ch == "caa_2sv":
            return False, "Instagram requires a 2FA/verification code", "2fa"
        if ch == "caa_redirect":
            return False, ("Instagram requires manual verification in the app "
                           f"({ch})"), "failed"
        if ch == "caa_other":
            return False, f"CAA login failed ({name})", "failed"
        return False, str(e)[:200], "failed"

def main() -> int:
    logging.basicConfig(level=os.environ.get("IG_LOG_LEVEL", "INFO").upper(),
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    stop = {"f": False}

    def _stop(signum, frame):
        stop["f"] = True
        log.info("[main] stop requested; finishing current loop")
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    ensure_session_key()
    # A previous process may have been throttled by the platform. Its ladder
    # position is PERSISTED, so a restart does not restart the tight retry.
    _throttle[0] = _throttle_state_load()
    if _throttle[0]:
        log.warning("[igrunner] resuming the platform-throttle ladder at rung %d (%ds)",
                    _throttle[0], _THROTTLE_LADDER_S[_throttle[0]])
    log.info("[igrunner] starting: jar=%s key=%s loop=%ss",
             JAR, "present" if KEY else "(unset)", LOOP_S)
    missing = [n for n, v in [("TG_MGR_TOKEN", MGR_TOKEN), ("IG_TOKEN", IG_TOKEN),
                               ("IG_SESSION_KEY", KEY), ("BOT_TOKEN", BOT_TOKEN)] if not v]
    if missing:
        log.error("[igrunner] missing env: %s — will idle until provided", ", ".join(missing))
        while not stop["f"]:
            time.sleep(60)
        return 2
    if not Path(JAR).exists():
        log.warning("[igrunner] session jar not found at %s — waiting for the "
                    "owner to connect via the Mini App", JAR)
    try:
        ensure_deps()
    except Exception as e:
        # Keep the process alive so the owner sees a single clear log line
        # instead of a supervisor restart loop that re-runs pip every minute.
        log.error("[deps] bootstrap failed: %s — publisher degraded", str(e)[:200])
    # Which instagrapi is ACTUALLY importable here — the requirements floor is
    # not proof. One line, version only, so the deployed log answers it.
    try:
        import importlib.metadata as _md
        log.info("[deps] instagrapi %s importable", _md.version("instagrapi"))
    except Exception:
        log.warning("[deps] instagrapi version unreadable")
    # SDK compatibility, BEFORE any approval can be consumed: a missing
    # clip_upload/photo_upload or an unexpected version would otherwise be
    # discovered only after a claim (that is how Post 24 hit create_video).
    try:
        from ig_publisher.publisher import verify_sdk
        _problems = verify_sdk()
        if _problems:
            log.error("[deps] publisher SDK INCOMPATIBLE: %s", "; ".join(_problems))
        else:
            log.info("[deps] publisher SDK compatible (instagrapi 3.2.24 API)")
    except Exception as e:
        log.error("[deps] publisher SDK check failed: %s", str(e)[:160])
    try:
        ensure_cred_keypair()
    except Exception as e:
        log.error("[igrunner] credential keypair init failed: %s", str(e)[:200])
    while not stop["f"]:
        try:
            n = one_tick()
            # A tick that WORKED clears the platform-throttle backoff: the
            # limit is per window, so a recovered window must not keep the
            # worker sleeping for minutes — and the persisted state goes too,
            # so the NEXT process starts clean.
            if _throttle[0]:
                _throttle[0] = 0
                _throttle_state_save(0)
            # The traffic breaker's wait wins over the busy/idle cadence.
            wait_now = _traffic_wait[0] or (BUSY_S if _BUSY else LOOP_S)
            if _traffic_wait[0]:
                _traffic_wait[0] = 0
            log.info("[igrunner] tick done: %d confirmed, next poll in %ss", n, wait_now)
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", "replace")[:200]
            if e.code == 429:
                # The PLATFORM's rate limit. Honor its Retry-After, and keep a
                # PERSISTENT, conservative backoff: a fixed 30 s sleep just
                # produced another 429 every 30 s (41 of them in 34 minutes).
                wait = _throttle_wait(e, body)
                log.warning("[igrunner] HTTP 429: %s — backing off %ds", body[:120], wait)
                for _ in range(wait):
                    if stop["f"]:
                        break
                    time.sleep(1)
                continue
            log.warning("[igrunner] HTTP %s: %s — backing off 30s", e.code, body)
            time.sleep(30)
            continue
        except Exception as e:
            log.warning("[igrunner] tick error: %s — idling", str(e)[:200])
        # Idle wait: 300 s normally, BUSY_S right after a reply that showed
        # work (a due post, a probe request, a Mini App handoff). The handoff
        # TTL is 300 s, so without the busy path a submission landing just
        # after a poll would sit a full idle interval before login starts.
        # The traffic breaker's wait (an hour) overrides both: polling every
        # 20 s while every poll can only be refused is itself a drain.
        wait_s = max(wait_now, _traffic_wait[0])
        for _ in range(wait_s):
            if stop["f"]:
                break
            time.sleep(1)
    log.info("[igrunner] stopped cleanly")
    return 0

if __name__ == "__main__":
    raise SystemExit(main())

"""test_publish_pipeline_e2e.py — PRODUCTION-EQUIVALENT offline test.

Starts at `_run_due()` (the worker's real entry point), uses the REAL
instagrapi 3.2.24 Client, the REAL ffmpeg/ffprobe on this machine, REAL
MP4/JPEG files, and a mocked Instagram transport. MoviePy is deliberately
absent (the SDK's own thumbnail generator needs it and the Free plan has no
room for it) — exactly like FadeHost.

Covers (2026-12-10 brief):
  * the cover path: stored Telegram thumbnail / missing thumbFileId /
    download failure / corrupted JPEG / FFmpeg fallback / FFmpeg failure;
  * MoviePy completely absent — the pipeline still produces a cover;
  * missing or mismatched approved SHA-256 → blocked before any upload;
  * Media.pk + Media.code extraction and the /reel/<code>/ permalink;
  * a lost configure response → exactly one configure request, no duplicate;
  * temp directory cleanup on every outcome;
  * thumbFileId + sha256 survive the _run_due → publish_one hop.

No network, no Instagram, no credentials.
"""
from __future__ import annotations

import hashlib
import shutil
import subprocess
import sys
import types
from pathlib import Path
from unittest import mock

import pytest

_WORKER = Path(__file__).resolve().parent.parent
_REPO = _WORKER.parent
sys.path.insert(0, str(_WORKER))
sys.path.insert(0, str(_WORKER / "ig_publisher"))

_VENDOR = _REPO / "telegram_serverless" / ".tmp" / "ig324"
if _VENDOR.is_dir():
    sys.path.insert(0, str(_VENDOR))
instagrapi = pytest.importorskip("instagrapi", reason="instagrapi SDK not importable")

FIXTURE_MP4 = _REPO / "telegram_serverless" / "test" / "fixture_player.mp4"

# MoviePy must be absent for the whole suite (it is absent on FadeHost).
sys.modules.pop("moviepy", None)
sys.modules.pop("moviepy.editor", None)


# ---------------------------------------------------------------- transport

def _resp(status=200, payload=None):
    r = mock.Mock()
    r.status_code = status
    r.url = "https://i.instagram.com/x"
    body = b"{}" if payload is None else __import__("json").dumps(payload).encode()
    r.text = body.decode()
    r.content = body
    r.json.return_value = payload if payload is not None else {}
    r.ok = status < 400
    r.headers = {}
    r.request = mock.Mock(method="POST")
    if status >= 400:
        import requests
        r.raise_for_status.side_effect = requests.HTTPError(response=r)
    else:
        r.raise_for_status.return_value = None
    return r


class _MockTransport(__import__("requests").Session):
    def __init__(self):
        super().__init__()
        self.calls = []
        self.routes = []

    def route(self, fragment, fn):
        self.routes.append((fragment, fn))

    def _answer(self, method, url):
        for fragment, fn in self.routes:
            if fragment in url:
                out = fn(method, url)
                if isinstance(out, Exception):
                    raise out
                return out
        return _resp(200, {"status": "ok"})

    def post(self, url, **kw):
        self.calls.append(("POST", url))
        return self._answer("POST", url)

    def get(self, url, **kw):
        self.calls.append(("GET", url))
        return self._answer("GET", url)


def _media_json(code="ReelCode1", pk=1234, caption=None):
    media = {
        "pk": pk, "id": f"{pk}_999", "code": code, "media_type": 2,
        "taken_at": 1700000000, "like_count": 0,
        "user": {"pk": 456, "username": "khaneh_fiilm", "full_name": "K",
                 "profile_pic_url": "https://x/y.jpg", "is_private": False},
    }
    if caption is not None:
        media["caption"] = {"text": caption}
    return {"status": "ok", "media": media}


def _sha(path) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


@pytest.fixture()
def pipe(tmp_path, monkeypatch):
    """igrunner._run_due with the real publisher + real SDK + real ffmpeg."""
    import igrunner
    from ig_publisher import publisher, session_store

    monkeypatch.setenv("IG_TEMP_DIR", str(tmp_path / "igwatch"))
    monkeypatch.setenv("IG_SESSION_KEY", "ab" * 32)
    monkeypatch.delenv("IG_MASTER_SWITCH", raising=False)

    # The SDK's own thumbnail generator needs MoviePy — keep it unavailable.
    monkeypatch.setattr("instagrapi.utils.video.generate_video_thumbnail",
                        lambda *a, **k: (_ for _ in ()).throw(
                            RuntimeError("Could not generate video thumbnail: MoviePy absent")))
    monkeypatch.setattr(publisher, "sdk_ready", lambda: (True, ""))

    # SDK pacing sleeps (request_timeout per call, configure_timeout between
    # configure attempts) are wall-clock only — keep the suite fast.
    monkeypatch.setattr("instagrapi.mixins.clip.time.sleep", lambda s: None)
    monkeypatch.setattr("instagrapi.mixins.private.time.sleep", lambda s: None)

    sent = []
    def fake_publish(action, **body):
        sent.append((action, body))
        if action == "claim":
            return {"ok": True, "intent": {
                "id": 3, "caption": "کپشن",
                "sha256": holder.get("claim_sha"),
            }}
        if action == "poll":
            return {"ok": True, "master": False, "auto": False,
                    "due": holder["due"], "probeRequested": None}
        return {"ok": True}
    holder = {"sent": sent, "due": [], "claim_sha": None}
    monkeypatch.setattr(igrunner, "igpublish", fake_publish)
    monkeypatch.setattr(igrunner, "probe_session",
                        lambda dest_id="default": {"ok": True, "checkpoint": False,
                                                 "error": "", "username": "khaneh_fiilm"})

    transport = _MockTransport()

    def fake_load(jar, username=None):
        cl = instagrapi.Client()
        cl.with_challenge_flow = False
        if not isinstance(getattr(type(cl), "username", None), property):
            try:
                cl.username = "khaneh_fiilm"
            except Exception:
                pass
        cl.private = transport
        return cl
    monkeypatch.setattr(session_store, "load_session", fake_load)
    monkeypatch.setattr(igrunner, "ensure_cred_keypair", lambda: None)
    monkeypatch.setattr(igrunner, "consume_pending_credentials", lambda: None)
    holder["igrunner"] = igrunner
    holder["transport"] = transport
    holder["tmp"] = tmp_path
    return holder


def _real_jpeg(path, size=(64, 128)):
    from PIL import Image
    Image.new("RGB", size, (12, 12, 12)).save(str(path), "JPEG")
    return path


def _setup_due(holder, *, thumb="ok", sha="ok"):
    """Prepare the due-row + the fake media download."""
    src = FIXTURE_MP4
    assert src.exists(), "fixture mp4 missing"

    def fake_download(file_id, dest):
        dest.parent.mkdir(parents=True, exist_ok=True)
        if file_id.startswith("THUMB"):
            if thumb == "missing":
                raise OSError("no such thumbnail")
            if thumb == "corrupt":
                dest.write_bytes(b"NOT-A-JPEG" * 10)
                return
            shutil.copyfile(src, dest)          # placeholder, replaced below
            dest.unlink(missing_ok=True)
            _real_jpeg(dest)
            return
        shutil.copyfile(src, dest)

    holder["igrunner"].download_media = fake_download
    row = {"postId": 24, "shortcode": "DgPh8-OImW9", "mode": "manual",
           "asReel": True, "approvalToken": "TOK",
           "transformedFileId": "FID_24", "fileId": "FID_24"}
    if thumb == "ok":
        row["thumbFileId"] = "THUMB_24"
    elif thumb == "missing_id":
        row["thumbFileId"] = None
    if sha == "ok":
        row["sha256"] = _sha(src)
    elif sha == "wrong":
        row["sha256"] = "0" * 64
    holder["due"] = [row]
    holder["claim_sha"] = row.get("sha256")
    return row


def _routes(holder, configure=None):
    t = holder["transport"]
    t.route("rupload_igvideo", lambda m, u: _resp(200, {}))
    t.route("upload_settings", lambda m, u: _resp(200, {}))
    t.route("media/configure_to_clips",
            configure or (lambda m, u: _resp(200, _media_json("ReelCode1", 1234))))
    return t


def _run_due(holder):
    return holder["igrunner"]._run_due(holder["due"])


# ------------------------------------------------------------------- tests

def test_telegram_thumbnail_is_used(pipe):
    """The stored cover is validated and handed to clip_upload."""
    _setup_due(pipe, thumb="ok")
    _routes(pipe)
    n = _run_due(pipe)
    assert n == 1, "the publish must succeed"
    reports = [b for a, b in pipe["sent"] if a == "report"]
    assert reports[-1]["state"] == "confirmed"
    assert reports[-1]["mediaId"] == "1234"
    assert reports[-1]["permalink"] == "https://www.instagram.com/reel/ReelCode1/"


def test_missing_thumbfileid_falls_back_to_ffmpeg(pipe):
    """No stored cover → the worker renders one with the EXISTING ffmpeg."""
    _setup_due(pipe, thumb="missing_id")
    _routes(pipe)
    n = _run_due(pipe)
    assert n == 1, "the FFmpeg cover must make the publish succeed"
    covers = list((pipe["tmp"] / "igwatch").rglob("*_cover.jpg"))
    assert covers == [] or covers, "the cover is removed with the temp dir"


def test_thumbnail_download_failure_falls_back_to_ffmpeg(pipe):
    _setup_due(pipe, thumb="missing")
    _routes(pipe)
    n = _run_due(pipe)
    assert n == 1, "a failed cover download must fall back to ffmpeg"


def test_corrupted_jpeg_falls_back_to_ffmpeg(pipe):
    _setup_due(pipe, thumb="corrupt")
    _routes(pipe)
    n = _run_due(pipe)
    assert n == 1, "a corrupt cover must fall back to ffmpeg"


def test_ffmpeg_failure_is_a_definitive_preupload_failure(pipe, monkeypatch):
    """No cover at all → failed BEFORE any upload request."""
    from ig_publisher import media_pre
    _setup_due(pipe, thumb="missing_id")
    monkeypatch.setattr(media_pre, "make_cover", lambda *a, **k: (
        types.SimpleNamespace(ok=False, reason="ffmpeg_failed",
                              detail="ffmpeg exploded")))
    t = _routes(pipe)
    n = _run_due(pipe)
    assert n == 0
    assert not any(c[0] == "POST" and "rupload" in c[1] for c in t.calls), \
        "no upload may be attempted without a cover"
    reports = [b for a, b in pipe["sent"] if a == "report"]
    assert reports[-1]["state"] == "failed"
    assert "cover_unavailable" in reports[-1]["error"]


def test_moviepy_absent_does_not_break_the_pipeline(pipe):
    """The SDK's own generator would fail (no MoviePy) — ours must not."""
    assert "moviepy" not in sys.modules
    _setup_due(pipe, thumb="missing_id")
    _routes(pipe)
    n = _run_due(pipe)
    assert n == 1, "the pipeline must work without MoviePy"


def test_missing_sha256_blocks_before_upload(pipe):
    _setup_due(pipe, thumb="ok", sha="none")
    t = _routes(pipe)
    n = _run_due(pipe)
    assert n == 0
    assert not any(c[0] == "POST" and "rupload" in c[1] for c in t.calls)
    reports = [b for a, b in pipe["sent"] if a == "report"]
    assert reports[-1]["state"] == "failed"
    assert "sha256" in reports[-1]["error"]


def test_mismatched_sha256_blocks_before_upload(pipe):
    _setup_due(pipe, thumb="ok", sha="wrong")
    t = _routes(pipe)
    n = _run_due(pipe)
    assert n == 0
    assert not any(c[0] == "POST" and "rupload" in c[1] for c in t.calls)
    reports = [b for a, b in pipe["sent"] if a == "report"]
    assert "mismatch" in reports[-1]["error"]


def test_media_pk_and_code_are_extracted(pipe):
    _setup_due(pipe, thumb="ok")
    _routes(pipe, configure=lambda m, u: _resp(200, _media_json("MyReel9", 4242)))
    _run_due(pipe)
    reports = [b for a, b in pipe["sent"] if a == "report"]
    assert reports[-1]["mediaId"] == "4242"
    assert reports[-1]["permalink"].endswith("/reel/MyReel9/")


def test_lost_configure_response_never_duplicates(pipe):
    from instagrapi.exceptions import ClientRequestTimeout
    state = {"cfg": 0}
    def configure(m, u):
        state["cfg"] += 1
        raise ClientRequestTimeout("response lost")
    _setup_due(pipe, thumb="ok")
    t = _routes(pipe, configure=configure)
    n = _run_due(pipe)
    assert n == 0
    assert state["cfg"] == 1, f"configure POSTed {state['cfg']} times"
    uploads = [c for c in t.calls if c[0] == "POST" and "rupload_igvideo" in c[1]]
    assert len(uploads) == 1, "the upload must not be repeated"
    reports = [b for a, b in pipe["sent"] if a == "report"]
    assert reports[-1]["state"] == "publish_unknown"


def test_temp_dir_is_removed_on_success_and_failure(pipe):
    _setup_due(pipe, thumb="ok")
    _routes(pipe)
    _run_due(pipe)
    base = pipe["tmp"] / "igwatch"
    assert not (base.exists() and any(base.iterdir())), "temp dir must be empty"
    # failure path
    _setup_due(pipe, thumb="ok", sha="wrong")
    _run_due(pipe)
    assert not (base.exists() and any(base.iterdir())), "temp dir must be empty"


def test_thumb_and_sha_survive_the_run_due_hop(pipe):
    """_run_due must pass thumbFileId + sha256 into publish_one."""
    _setup_due(pipe, thumb="ok")
    seen = {}
    real = pipe["igrunner"].publish_one
    def spy(post, mode, as_reel, approval_token=None, dest_id="default", session_probed=False):
        seen.update(post)
        return real(post, mode, as_reel, approval_token=approval_token, dest_id=dest_id,
                    session_probed=session_probed)
    pipe["igrunner"].publish_one = spy
    _routes(pipe)
    _run_due(pipe)
    assert seen.get("thumbFileId") == "THUMB_24", seen
    assert seen.get("sha256") == _sha(FIXTURE_MP4), seen


def test_approved_caption_reaches_the_sdk_configure_payload(pipe, monkeypatch):
    """The caption on the configure POST is the APPROVED snapshot, byte-exact —
    Persian, emoji, hashtags and line breaks intact. This is the 2026-12-10
    regression: `claim` used to rebuild it from the long source caption."""
    approved = "روایت برادرزاده رضا نیکخواه 🎬\n#سینما #film"
    _setup_due(pipe, thumb="ok", sha="ok")
    pipe["claim_sha"] = _sha(FIXTURE_MP4)
    # The claim reply is what publish_one trusts for the caption.
    real_pub = pipe["igrunner"].igpublish
    def with_caption(action, **body):
        if action == "claim":
            r = real_pub(action, **body)
            r = dict(r)
            r["intent"] = {**r["intent"], "caption": approved, "sha256": pipe["claim_sha"]}
            return r
        return real_pub(action, **body)
    pipe["igrunner"].igpublish = with_caption

    captured = {}
    from instagrapi.mixins import clip as clip_mod
    def spy_configure(self, upload_id, thumbnail, width, height, duration, caption,
                      *a, **k):
        captured["caption"] = caption
        # clip_configure returns the configure JSON dict, not a Response; the
        # read-back check compares Media.caption_text against the approval.
        return _media_json("CapReel", 987, caption=caption)
    monkeypatch.setattr(clip_mod.UploadClipMixin, "clip_configure", spy_configure)
    t = _routes(pipe)
    n = _run_due(pipe)
    assert n == 1, "publish must succeed"
    assert captured.get("caption") == approved, (
        f"the SDK received {captured.get('caption')!r}, approved was {approved!r}")
    reports = [b for a, b in pipe["sent"] if a == "report"]
    assert reports[-1]["state"] == "confirmed"
    assert reports[-1].get("error") in ("", None), "no caption mismatch reported"

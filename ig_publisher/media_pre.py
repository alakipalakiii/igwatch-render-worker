"""media_pre.py — pre-upload validation for Instagram media.

Run BEFORE any instagrapi create/upload call. Catches spec violations locally
so we never waste a checkpoint-sensitive API round-trip on a file that will
be rejected server-side.

Hard caps (Instagram platform rules, 2026):
  Photo   : JPG/PNG, ≤ 30 MB, aspect 1:1 / 4:5 / 16:9
  Video   : MP4 (H.264 + AAC), ≤ 1 GB, ≤ 60 min
  Reel    : MP4 (H.264 + AAC), ≤ 512 MB, ≤ 90 s
  Carousel: up to 10 photos, each ≤ 30 MB

No secrets here. No network calls. Pure file + metadata checks.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional


# ---- result ----------------------------------------------------------

@dataclass
class PreCheckResult:
    ok: bool = False
    reason: str = ""
    detail: str = ""
    # populated for video files:
    duration_s: Optional[float] = None
    width: Optional[int] = None
    height: Optional[int] = None
    codec_v: Optional[str] = None
    codec_a: Optional[str] = None


# ---- constants -------------------------------------------------------

PHOTO_MAX_BYTES = 30 * 1024 * 1024
VIDEO_MAX_BYTES = 1 * 1024 * 1024 * 1024
REEL_MAX_BYTES  = 512 * 1024 * 1024
REEL_MAX_SECS   = 90.0
VIDEO_MAX_SECS  = 60 * 60

_ALLOWED_VIDEO_EXT = {".mp4"}
_ALLOWED_PHOTO_EXT = {".jpg", ".jpeg", ".png"}


# ---- public API ------------------------------------------------------

def pre_check(
    path: str,
    as_reel: bool = False,
) -> PreCheckResult:
    """Validate one media file against Instagram caps.

    `path` must be a local file on disk (FadeHost worker already downloaded it).
    Returns PreCheckResult.ok=True with populated fields on success.
    Never raises on a valid but out-of-spec file — returns ok=False + reason.
    """
    if not os.path.isfile(path):
        return PreCheckResult(ok=False, reason="missing_file",
                              detail=f"file not found: {path}")

    ext = os.path.splitext(path)[1].lower()
    size = os.path.getsize(path)

    is_video = ext in _ALLOWED_VIDEO_EXT
    is_photo = ext in _ALLOWED_PHOTO_EXT
    if not is_video and not is_photo:
        return PreCheckResult(
            ok=False, reason="unsupported_container",
            detail=f"extension {ext!r} not accepted (need mp4/jpg/jpeg/png)")

    if is_photo:
        # Gate 16: only Reels are published, so a photo (or a carousel frame
        # that arrived here as a JPG) is refused rather than uploaded as a
        # video. A photo previously slipped through because `.jpg` written to
        # a `.mp4` temp name passed the extension check; this closes it.
        if as_reel:
            return PreCheckResult(
                ok=False, reason="not_a_reel",
                detail="فایل تصویری است، نه ویدئوی Reels — تصویر منتشر نمیشود")
        if size > PHOTO_MAX_BYTES:
            return PreCheckResult(
                ok=False, reason="photo_too_large",
                detail=f"{size} B > {PHOTO_MAX_BYTES} B (30 MB photo cap)")
        return PreCheckResult(ok=True,
                              detail=f"photo {size} B ok")

    # --- video ---
    cap = REEL_MAX_BYTES if as_reel else VIDEO_MAX_BYTES
    if size > cap:
        label = "Reel" if as_reel else "video"
        return PreCheckResult(
            ok=False, reason="video_too_large",
            detail=f"{label} {size} B > cap {cap} B")

    # ffprobe the file for duration + codec (returns None on probe failure).
    probe = _ffprobe(path)
    if probe is None:
        # Cannot confirm duration — refuse Reel (90 s cap unknown), allow
        # generic video only if size already passed.
        if as_reel:
            return PreCheckResult(
                ok=False, reason="reel_probe_failed",
                detail="could not ffprobe duration — Reel 90 s cap unverified")
        return PreCheckResult(ok=True, detail="video ok (probe skipped)")

    duration = probe["duration_s"]
    if as_reel and duration is not None and duration > REEL_MAX_SECS:
        return PreCheckResult(
            ok=False, reason="reel_too_long",
            detail=f"duration {duration:.1f} s > {REEL_MAX_SECS:.0f} s Reel cap")
    if not as_reel and duration is not None and duration > VIDEO_MAX_SECS:
        return PreCheckResult(
            ok=False, reason="video_too_long",
            detail=f"duration {duration:.1f} s > {VIDEO_MAX_SECS} s video cap")

    if probe["codec_v"] and probe["codec_v"].lower() not in ("h264", "avc1"):
        return PreCheckResult(
            ok=False, reason="bad_video_codec",
            detail=f"video codec {probe['codec_v']!r} — need H.264/AVC1")

    asp = _aspect_check(probe["width"], probe["height"], as_reel)
    if asp is not None:
        return asp

    return PreCheckResult(
        ok=True,
        duration_s=duration,
        width=probe["width"],
        height=probe["height"],
        codec_v=probe["codec_v"],
        codec_a=probe["codec_a"],
        detail=f"video {size} B {duration and f'{duration:.1f}s'} ok")


# ---- aspect ratio ----------------------------------------------------
# Meta's Reels/feed media limits are wide (0.01:1 … 10:1), so the hard gate
# here only refuses a ratio Instagram itself would reject. 9:16 (0.5625) is
# what the app shows uncropped, so a deviation is reported as a note rather
# than a refusal — refusing a ratio IG accepts would lose a valid publish.
# ponytail: bounds are Meta's documented API limits; tighten only if a real
# upload is actually rejected for aspect.
REEL_MIN_RATIO, REEL_MAX_RATIO = 0.01, 10.0
_REEL_IDEAL = 9 / 16
REEL_RATIO_TOL = 0.02                    # ±2% around 0.5625 accepts 9:16 in practice


def _aspect_check(w, h, as_reel: bool) -> Optional[PreCheckResult]:
    if not w or not h:
        return None                      # unprobed dimension: nothing to judge
    ratio = w / h
    # Gate 16 (STRICT VERTICAL REELS ONLY): a Reel must be vertical 9:16, so a
    # deviation is a REFUSAL, not a note. Tolerance covers encoder rounding.
    if as_reel and abs(ratio - _REEL_IDEAL) > REEL_RATIO_TOL:
        kind = "افقی" if ratio > 1 else "غیرعمودی"
        return PreCheckResult(
            ok=False, reason="bad_aspect_ratio",
            detail=(f"{w}x{h} (ratio {ratio:.3f}) {kind} است — "
                    f"Reel باید عمودی 9:16 باشد (1080x1920)"))
    if as_reel and (ratio < REEL_MIN_RATIO or ratio > REEL_MAX_RATIO):
        return PreCheckResult(
            ok=False, reason="bad_aspect_ratio",
            detail=(f"{w}x{h} (ratio {ratio:.3f}) outside Meta's Reel limits "
                    f"{REEL_MIN_RATIO}–{REEL_MAX_RATIO}"))
    return None


def aspect_note(w, h) -> str:
    """Human note for the preview: what Instagram will do with this ratio."""
    if not w or not h:
        return ""
    ratio = w / h
    if abs(ratio - _REEL_IDEAL) < 0.02:
        return "9:16 — پر و بدون برش"
    if ratio > 1:
        return f"{w}×{h} (افقی) — اینستاگرام با نوار بالا/پایین نشان میدهد"
    return f"{w}×{h} (ratio {ratio:.3f}) — اینستاگرام ممکن است لبهها را ببرد"


# ---- cover (thumbnail) helpers ----------------------------------------

COVER_MAX_BYTES = 8 * 1024 * 1024
COVER_MAX_SIDE = 1920


def validate_cover(path: str) -> PreCheckResult:
    """A cover must be a readable JPEG (Instagram's cover format) with sane
    dimensions. Checked locally so a corrupt file never reaches an upload."""
    p = Path(path)
    if not p.is_file():
        return PreCheckResult(ok=False, reason="cover_missing",
                              detail=f"no cover file: {p.name}")
    try:
        size = p.stat().st_size
    except OSError as e:
        return PreCheckResult(ok=False, reason="cover_unreadable",
                              detail=str(e)[:120])
    if size <= 0:
        return PreCheckResult(ok=False, reason="cover_empty",
                              detail="cover file is empty")
    if size > COVER_MAX_BYTES:
        return PreCheckResult(ok=False, reason="cover_too_large",
                              detail=f"{size} B > {COVER_MAX_BYTES} B cover cap")
    with p.open("rb") as fh:
        head = fh.read(3)
    if head != b"\xff\xd8\xff":
        return PreCheckResult(ok=False, reason="cover_not_jpeg",
                              detail="cover is not a JPEG (SOI marker missing)")
    # Dimensions via ffprobe (the same binary that reads the media).
    meta = _ffprobe(str(p))
    if meta and meta.get("width") and meta.get("height"):
        w, h = int(meta["width"]), int(meta["height"])
        if w <= 0 or h <= 0:
            return PreCheckResult(ok=False, reason="cover_bad_dimensions",
                                  detail=f"{w}x{h}")
        if max(w, h) > COVER_MAX_SIDE:
            return PreCheckResult(ok=False, reason="cover_too_big",
                                  detail=f"{w}x{h} > {COVER_MAX_SIDE}px")
        return PreCheckResult(ok=True, width=w, height=h,
                              detail=f"cover {w}x{h} ok")
    return PreCheckResult(ok=True, detail="cover JPEG ok (dimensions unverified)")


def make_cover(video_path: str, out_path: str,
               at_seconds: float = 0.0) -> PreCheckResult:
    """Render a JPEG cover from the video with the EXISTING ffmpeg.

    The SDK's own thumbnail generator needs MoviePy (not installed on the
    Free plan and deliberately not added), so the worker makes the cover
    itself. One frame, no audio, scale to fit 1080x1920, JPEG quality 3."""
    bin_ = _ffmpeg_bin()
    if bin_ is None:
        return PreCheckResult(ok=False, reason="no_ffmpeg",
                              detail="ffmpeg not found on this host")
    import subprocess
    cmd = [
        bin_, "-hide_banner", "-loglevel", "error", "-y",
        "-ss", f"{max(0.0, at_seconds):.3f}", "-i", str(video_path),
        "-frames:v", "1",
        "-vf", "scale=1080:1920:force_original_aspect_ratio=decrease,"
               "pad=1080:1920:(ow-iw)/2:(oh-ih)/2:color=black",
        "-q:v", "3", str(out_path),
    ]
    try:
        subprocess.run(cmd, check=True, capture_output=True, timeout=180)
    except Exception as e:
        return PreCheckResult(ok=False, reason="ffmpeg_failed",
                              detail=str(e)[:180])
    return validate_cover(str(out_path))


# ---- ffprobe helper (optional; silent on missing binary) ------------

def _ffprobe_bin() -> Optional[str]:
    """Locate ffprobe. $FFPROBE wins, then PATH, then next to the worker's own
    ffmpeg — the FadeHost bootstrap keeps the pinned build at
    <cache>/bin/ffmpeg, which is NOT on $PATH, so a PATH-only lookup would
    silently refuse every Reel as 'probe failed'."""
    cache = os.environ.get("FFMPEG_CACHE_DIR") or "/data/ffmpeg_cache"
    cands = [os.environ.get("FFPROBE") or "",
             "ffprobe",
             str(Path(os.environ.get("FFMPEG", "")).parent / "ffprobe")
                 if os.environ.get("FFMPEG") else "",
             str(Path(cache) / "bin" / "ffprobe")]
    return _resolve(cands)


def _ffmpeg_bin() -> Optional[str]:
    """Locate ffmpeg — the same binary the renderer uses."""
    cache = os.environ.get("FFMPEG_CACHE_DIR") or "/data/ffmpeg_cache"
    cands = [os.environ.get("FFMPEG") or "", "ffmpeg",
             str(Path(cache) / "bin" / "ffmpeg")]
    return _resolve(cands)


def _resolve(cands) -> Optional[str]:
    import shutil
    for c in cands:
        if not c:
            continue
        if os.sep in c or "/" in c:
            if os.path.isfile(c) and os.access(c, os.X_OK):
                return c
        else:
            found = shutil.which(c)
            if found:
                return found
    return None


def _parse_ffmpeg_stderr(text: str) -> Optional[dict]:
    """Extract duration/dimensions/codecs from `ffmpeg -i` stderr.

    The host ships ffmpeg but NOT ffprobe (the bootstrap extracts only the one
    binary), and `pre_check(as_reel=True)` refuses a Reel it cannot probe. So
    when ffprobe is missing we ask the ffmpeg we already have — same build,
    same demuxer, no new dependency and no change to the renderer.
    """
    import re
    dur = None
    m = re.search(r"Duration:\s*(\d+):(\d\d):(\d\d(?:\.\d+)?)", text)
    if m:
        dur = int(m.group(1)) * 3600 + int(m.group(2)) * 60 + float(m.group(3))
    vw = vh = None
    codec_v = None
    mv = re.search(r"Stream #\d+:\d+.*?Video:\s*([A-Za-z0-9_]+)"
                   r"[^\n]*?(\d{2,5})x(\d{2,5})", text)
    if mv:
        codec_v, vw, vh = mv.group(1), int(mv.group(2)), int(mv.group(3))
    else:
        mv = re.search(r"Stream #\d+:\d+.*?Video:\s*([A-Za-z0-9_]+)", text)
        if mv:
            codec_v = mv.group(1)
        md = re.search(r"Video:[^\n]*?(\d{2,5})x(\d{2,5})", text)
        if md:
            vw, vh = int(md.group(1)), int(md.group(2))
    ma = re.search(r"Stream #\d+:\d+.*?Audio:\s*([A-Za-z0-9_]+)", text)
    if dur is None and vw is None:
        return None
    return {"duration_s": dur, "width": vw, "height": vh,
            "codec_v": codec_v, "codec_a": ma.group(1) if ma else None}


def _ffprobe(path: str) -> Optional[dict]:
    """Duration + codecs + dimensions. Returns None only when nothing on this
    host can read the file. Never raises."""
    import subprocess, json
    bin_ = _ffprobe_bin()
    if bin_ is not None:
        try:
            out = subprocess.check_output(
                [bin_, "-v", "error",
                 "-show_entries",
                 "format=duration:stream=codec_type,codec_name,width,height",
                 "-of", "json", path],
                stderr=subprocess.DEVNULL, timeout=15)
            got = _from_probe_json(json.loads(out))
            if got.get("duration_s") is not None or got.get("width") is not None:
                return got
        except Exception:
            pass          # unusable binary: try ffmpeg below
    ff = _ffmpeg_bin()
    if ff is None:
        return None
    try:
        # `-i` alone exits non-zero ("no output file") — that is the point:
        # everything we need is on stderr.
        p = subprocess.run([ff, "-hide_banner", "-i", path],
                           stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                           timeout=20)
        return _parse_ffmpeg_stderr(p.stderr.decode("utf-8", "replace"))
    except Exception:
        return None


def _from_probe_json(data: dict) -> dict:
    duration = None
    try:
        duration = float((data.get("format") or {}).get("duration"))
    except (TypeError, ValueError):
        duration = None
    codec_v = next((s.get("codec_name") for s in data.get("streams", [])
                    if s.get("codec_type") == "video"), None)
    codec_a = next((s.get("codec_name") for s in data.get("streams", [])
                    if s.get("codec_type") == "audio"), None)
    vw = next((int(s["width"]) for s in data.get("streams", [])
               if s.get("codec_type") == "video" and s.get("width")), None)
    height = next((int(s["height"]) for s in data.get("streams", [])
                   if s.get("codec_type") == "video" and s.get("height")), None)
    return {"duration_s": duration, "width": vw, "height": height,
            "codec_v": codec_v, "codec_a": codec_a}

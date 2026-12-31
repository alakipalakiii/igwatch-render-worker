// ffmpeg_worker.js — FadeHost native-FFmpeg worker (replaces the Cloudinary
// render path). Runs on the FadeHost FREE plan (256MB / 0.25 vCPU / 3GB disk).
//
// One process, one job at a time (concurrency=1). No second bot poller, no
// Telegram update handler — only outbound HTTPS calls to the bot's
// /api/worker_ffm endpoint (claim / heartbeat / complete / fail).
//
// The output is the EXACT spec (see lib/ffmqueue.js + the r92_local_ffmpeg
// sample this was ported from):
//   canvas 1080×1920, black bg, inner video 864×1536 centered (80%),
//   rounded corners r=32 via a real alpha mask, H.264 + AAC, audio kept.
//
// Memory strategy for the 256MB ceiling:
//   - single FFmpeg process, threads=1, preset ultrafast
//   - the alpha mask is a single 864×1536 PNG read once and reused per render
//     (generated on first start; not per-job)
//   - the source is downloaded to /tmp, rendered, then DELETED after a
//     successful submit (spec §4: free temp files after archive registration)
//   - if the source exceeds the size/duration caps, the job is failed with a
//     clear error — NO OOM loop, NO unbounded retry
//
// Required env (set in FadeHost, NEVER in source or logs):
//   TG_BASE        https://<bot>-api.tgcloud.app
//   FFM_TOKEN      value of the bot's worker_ffm_token setting (legacy, global)
//   WORKER_ID      optional registry id — set when the host was added under
//                  «تنظیمات → سرورهای پردازش». Enables per-host capacity and
//                  drain mode. Unset = the default single worker, unchanged.
//   WORKER_TOKEN   per-host bearer issued by the registry (takes precedence
//                  over FFM_TOKEN). Revoking this host never affects others.
//   ARCHIVE_CHAT  private archive channel id (where results are uploaded)
//   BOT_TOKEN     the Telegram bot token, used ONLY here, in the secure env
//   HEARTBEAT_S   heartbeat interval, default 30
//   FFMPEG        optional path to the ffmpeg binary (default: 'ffmpeg')
//
// The mask PNG (rounded-rect alpha for 864×1536, r=32) is written by the
// buildMask() below on first start if it is missing. It is a static asset,
// not per-job state.

const FS = require('fs');
const PATH = require('path');
const ZLIB = require('zlib');
const OS = require('os');
const CP = require('child_process');
const CRYPTO = require('crypto');
// Publisher-visible size cap: the igrunner fetches the finished render through
// the cloud Bot API `getFile`, which refuses anything over 20 MiB. A CRF-paced
// render overshot that once (21,760,015 B) and the artifact became
// undownloadable — so the bitrate is now budgeted from the real duration.
const { planEncode, correctVideoBps, DEFAULT_MIN_VIDEO_BPS: MIN_VIDEO_BPS } = require('./size_budget.js');

// --- TG_APP_ID / ingress tokens --------------------------------------------
// TG_APP_ID  Telegram Serverless app id, used to build the manage API base
//            (cloud.telegram.org/app<id>/manage/run) when TG_MGR_BASE is unset.
// TG_MGR_TOKEN  the project credential (app<id>:secret) from .tgcloud/credentials —
//            the ONLY thing needed to run deployed modules via the manage API,
//            which bypasses the Mini App init-data gate on tgcloud.ai.
const TG_APP_ID = process.env.TG_APP_ID || '';
const MGR_BASE = (process.env.TG_MGR_BASE || `https://cloud.telegram.org/app${TG_APP_ID}`).replace(/\/+$/, '');
const MGR_TOKEN = process.env.TG_MGR_TOKEN || '';
const FHM_TOKEN  = process.env.FHM_TOKEN  || '';
const OWNER_CHAT = Number(process.env.OWNER_CHAT || 0);
const ARCHIVE_CHAT = Number(process.env.ARCHIVE_CHAT || 0);
const BOT_TOKEN = process.env.BOT_TOKEN || '';
const HEARTBEAT_S = Number(process.env.HEARTBEAT_S || 30);

// safeText: read response body as text. Never throws; callers always get ''
// on any error including an already-locked stream.
async function safeText(res, label) {
  if (!res.body) return '';
  let reader;
  try {
    reader = res.body.getReader();
  } catch (e) {
    // Body already locked — another reader consumed it.
    console.error(`[safeText] body locked (${label || '?'}) — stream already consumed`);
    return '';
  }
  try {
    const chunks = [];
    try {
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        chunks.push(value);
      }
    } catch (e) {
      try { reader.cancel(); } catch {}
      return Buffer.concat(chunks).toString('utf8').slice(0, 512);
    }
    try { reader.releaseLock(); } catch {}
    return Buffer.concat(chunks).toString('utf8');
  } catch (e) {
    try { reader.cancel(); } catch {}
    try { reader.releaseLock(); } catch {}
    return '';
  }
}

// Gate 16 canvas constants. OUT_W/OUT_H are the ONLY shipped output size;
// the inner window is derived from the recipe (`innerWpct`) and the corner
// radius from `cornerRadius`, so both are defaults rather than hard rules.
const PW = 864, PH = 1536, R = 32; // default inner video size + corner radius
const OUT_W = 1080, OUT_H = 1920;
const MASK_PNG = PATH.join(__dirname, 'inner_mask_864x1536_r32.png');

// --- ffmpeg binary resolution (bootstrap, no 168MB in git) ------------------
// The BtbN linux64 GPL build is ~150MB tar.xz; we do NOT ship it in the repo.
// On first boot the worker bootstrap-downloads the pinned build into
// FFMPEG_CACHE_DIR, extracts only bin/ffmpeg, verifies it runs, and reuses
// the cached binary on every later boot.
//
// FadeHost wipes the app dir on every redeploy (~6 min free-tier cadence),
// so the cache MUST live on the persistent /data volume (which survives
// redeploy). Default to /data when present; only fall back to the app-local
// dir when /data is absent (e.g. local dev run).
//
// The download is RESUME-able and NON-BLOCKING so the worker never crash-
// loops while it is in flight:
//   - streams to a .part file and resumes from its current size on restart
//     (Range request), so a crash/redeploy mid-download does not restart
//     from 0;
//   - the queue loop never awaits it: ffmpeg is checked lazily before each
//     claim, so the worker stays alive (claim/heartbeat/recovery) even while
//     a download is in flight; a job is only claimed once ffmpeg is ready.
const FFMPEG_BUILD = 'ffmpeg-master-latest-linux64-gpl';
// Pinned artifact (~150MB, x86-64, links system glibc>=4.18); verified by
// running -version before first use.
const FFMPEG_URL = `https://github.com/BtbN/FFmpeg-Builds/releases/download/latest/${FFMPEG_BUILD}.tar.xz`;
const FFMPEG_CACHE_DIR = process.env.FFMPEG_CACHE_DIR || (FS.existsSync('/data') ? PATH.join('/data', 'ffmpeg_cache') : PATH.join(__dirname, 'ffmpeg_cache')); // /data survives FadeHost redeploys; app-local fallback for dev only
const FFMPEG_BIN = PATH.join(FFMPEG_CACHE_DIR, 'bin', 'ffmpeg');
const FFMPEG_PART = PATH.join(FFMPEG_CACHE_DIR, `${FFMPEG_BUILD}.tar.xz.part`);
const FFMPEG_READY_FLAG = PATH.join(FFMPEG_CACHE_DIR, '.ffmpeg-ready');

function ffmpegCached() {
  if (!FS.existsSync(FFMPEG_BIN)) return false;
  try { CP.execFileSync(FFMPEG_BIN, ['-version'], { stdio: 'ignore' }); return true; }
  catch { return false; }
}
function ffmpegReadyFlag() { try { return FS.existsSync(FFMPEG_READY_FLAG); } catch { return false; } }

// One background, resume-aware download. Idempotent: resumes from the .part
// size, extracts+verifies on success, writes the ready flag, deletes the .part.
// Extraction is tarball-format-agnostic: unpack into a scratch dir under the
// cache root, then move the found binary into <cache>/bin/ffmpeg regardless
// of the top-level dir name the build ships with (BtbN uses the build name,
// so this works for any *.tar.xz pinned below).
let bootstrapPromise = null;
// Stream one response body into .part, resume-aware; then extract, verify,
// write the ready flag, clean up scratch+.part.
async function downloadAndExtract(res, scratch, resumed) {
  const fd = FS.openSync(FFMPEG_PART, resumed ? 'r+' : 'w');
  let offset = resumed ? FS.statSync(FFMPEG_PART).size : 0;
  try {
    let reader;
    try { reader = res.body.getReader(); }
    catch (e) {
      // Body locked — prior interrupted download left stream consumed.
      // Delete .part so next retry fetches cleanly from 0.
      FS.closeSync(fd); FS.unlinkSync(FFMPEG_PART);
      throw new Error('ffmpeg download body locked (interrupted prior fetch) — deleted .part, retry fresh');
    }
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      FS.writeSync(fd, value, 0, value.length, offset);
      offset += value.length;
      if (offset % (5 * 1024 * 1024) < value.length) console.log(`[ffmpeg] downloaded ${Math.round(offset / 1048576)} MB`);
    }
    try { reader.releaseLock(); } catch {}
  } finally { try { FS.closeSync(fd); } catch {} }
  // Extract the whole archive into the scratch dir (no GNU --wilds needed),
  // then move the first bin/ffmpeg found up to <cache>/bin/ffmpeg and
  // delete scratch. This is portable across BtbN build names.
  const tarCmd = `tar -xJf '${FFMPEG_PART}' -C '${scratch}' 2>/dev/null || unxz -c '${FFMPEG_PART}' | tar -xf - -C '${scratch}'; src=$(find '${scratch}' -type f -name ffmpeg -path '*/bin/*' | head -1); if [ -z "$src" ]; then echo 'ffmpeg binary not found in archive' >&2; exit 1; fi; mkdir -p '${PATH.join(FFMPEG_CACHE_DIR, 'bin')}'; cp -f "$src" '${FFMPEG_BIN}'; chmod +x '${FFMPEG_BIN}'; rm -rf '${scratch}'; rm -f '${FFMPEG_PART}'`;
  CP.execSync(tarCmd, { stdio: 'pipe', timeout: 5 * 60 * 1000 });
  if (!ffmpegCached()) throw new Error('ffmpeg bootstrap: binary not extracted or not runnable');
  FS.writeFileSync(FFMPEG_READY_FLAG, String(Date.now()));
  console.log(`[ffmpeg] cached + verified at ${FFMPEG_BIN}`);
  return true;
}

function startFfmpegBootstrap() {
  if (bootstrapPromise) return bootstrapPromise;
  // On Windows, use system FFmpeg instead of downloading Linux binary
  if (process.platform === 'win32') {
    console.log('[ffmpeg] Windows detected - using system FFmpeg');
    // Verify system FFmpeg is available
    try {
      CP.execFileSync('ffmpeg', ['-version'], { stdio: 'ignore' });
      console.log('[ffmpeg] Using system FFmpeg from PATH');
      FS.writeFileSync(FFMPEG_READY_FLAG, String(Date.now()));
      return Promise.resolve(true);
    } catch (e) {
      console.error('[ffmpeg] system FFmpeg not found in PATH. Please install FFmpeg and add to PATH.');
      process.exit(2);
    }
  }
  if (bootstrapPromise) return bootstrapPromise;
  bootstrapPromise = (async () => {
    try {
      if (process.env.FFMPEG && process.env.FFMPEG !== 'ffmpeg') return true;
      if (ffmpegReadyFlag() || ffmpegCached()) return true;
      FS.mkdirSync(FFMPEG_CACHE_DIR, { recursive: true });
      const scratch = PATH.join(FFMPEG_CACHE_DIR, '_extract');
      FS.rmSync(scratch, { recursive: true, force: true });
      FS.mkdirSync(scratch, { recursive: true });
      // Resume: continue from the existing .part size, 0 on first boot.
      const startBytes = FS.existsSync(FFMPEG_PART) ? FS.statSync(FFMPEG_PART).size : 0;
      const headers = {};
      if (startBytes > 0) headers['Range'] = `bytes=${startBytes}-`;
      console.log(`[ffmpeg] ${startBytes > 0 ? `resuming download at ${Math.round(startBytes / 1048576)} MB` : 'downloading'} pinned build into ${FFMPEG_CACHE_DIR}`);
      let res = await fetch(FFMPEG_URL, { headers, signal: AbortSignal.timeout(10 * 60 * 1000) });
      // 416 = Range start >= server file size: a previous run already downloaded
      // the whole file but crashed before extraction deleted the .part. Drop
      // it and fetch once more from the top; the download is cheap relative
      // to the extraction+verify step that actually keeps state.
      if (res.status === 416) {
        console.log('[ffmpeg] .part already holds the full file (416) — re-downloading to extract');
        FS.rmSync(FFMPEG_PART, { force: true });
        res = await fetch(FFMPEG_URL, { signal: AbortSignal.timeout(10 * 60 * 1000) });
        if (res.status !== 200) throw new Error(`ffmpeg download HTTP ${res.status}`);
        try { return await downloadAndExtract(res, scratch, false); }
        catch (e) {
          // If body locked from a prior interrupted download, clean it up before
          // the outer catch re-throws. A locked body on 416 means the previous
          // .part fetch left the stream consumed — we must release it so the
          // next worker restart can retry cleanly.
          if (res.body) { try { await res.body.cancel(); } catch {} }
          throw e;
        }
      }
      if (res.status !== 200 && res.status !== 206) throw new Error(`ffmpeg download HTTP ${res.status}`);
      return await downloadAndExtract(res, scratch, res.status === 206);
    } catch (e) {
      console.error(`[ffmpeg] bootstrap failed (will retry on next restart): ${e.message}`);
      return false;
    } finally {
      bootstrapPromise = null;
    }
  })();
  return bootstrapPromise;
}

// True when an ffmpeg binary is usable right now; else kick off (or await)
// the resume-aware bootstrap once and re-check. Cheap to call per claim.
async function ensureFfmpeg() {
  if (process.env.FFMPEG && process.env.FFMPEG !== 'ffmpeg') return true;
  if (ffmpegCached() || ffmpegReadyFlag()) return true;
  await startFfmpegBootstrap();
  return ffmpegCached();
}
// Binary path for runFfmpeg(): $FFMPEG if set, else the cached one, else PATH.
function ffmpegPath() {
  if (process.env.FFMPEG && process.env.FFMPEG !== 'ffmpeg') return process.env.FFMPEG;
  if (ffmpegCached()) return FFMPEG_BIN;
  return 'ffmpeg';
}

// --- watermark font bootstrap -------------------------------------------------
// drawtext needs a font file. The host image may have none, so a small OFL
// Vazirmatn TTF (supports Persian + Latin) is downloaded once into the cache
// directory — the same directory the ffmpeg binary lives in (survives on
// /data). No paid service; ~120 KB.
const WM_FONT_URL = 'https://github.com/rastikerdar/vazirmatn/raw/v33.003/fonts/ttf/Vazirmatn-Regular.ttf';
const WM_FONT_DIR = PATH.join(FFMPEG_CACHE_DIR, 'fonts');
const WM_FONT_PATH = PATH.join(WM_FONT_DIR, 'Vazirmatn-Regular.ttf');
let wmFontPromise = null;
function wmFontCached() { try { return FS.existsSync(WM_FONT_PATH) && FS.statSync(WM_FONT_PATH).size > 10000; } catch { return false; } }
async function ensureWmFont() {
  if (wmFontCached()) return WM_FONT_PATH;
  if (wmFontPromise) return wmFontPromise;
  wmFontPromise = (async () => {
    try {
      FS.mkdirSync(WM_FONT_DIR, { recursive: true });
      const res = await fetch(WM_FONT_URL, { signal: AbortSignal.timeout(60_000) });
      if (!res.ok) throw new Error(`font HTTP ${res.status}`);
      const buf = Buffer.from(await res.arrayBuffer());
      if (buf.length < 10000) throw new Error('font response too small');
      const part = WM_FONT_PATH + '.part';
      FS.writeFileSync(part, buf);
      FS.renameSync(part, WM_FONT_PATH);
      console.log(`[wm] font cached at ${WM_FONT_PATH} (${buf.length} B)`);
      return WM_FONT_PATH;
    } catch (e) {
      console.error(`[wm] font bootstrap failed: ${e.message}`);
      return null;
    } finally { wmFontPromise = null; }
  })();
  return wmFontPromise;
}

// --- idle backoff + gateway 429 handling ------------------------------------
// The manage-API request budget is SHARED app-wide (forensic audit 2026-11-01):
// this worker's idle loop and any tgcloud CLI call draw from the same pool.
// So idle polling backs off exponentially (30→60→120→300s), and a gateway 429
// is honored with the server-requested wait (bounded, jittered) instead of an
// immediate re-poll. Idle polling sends NO heartbeat requests — heartbeats run
// only for an actively claimed job (startHeartbeat, in processJob). Orphan/
// crash-recovery sweeps are available on demand via fhm_control 'sweep'.
// Floor raised 30→60 s (2026-12-05): every claim poll carries the module
// closure, and the Free plan meters bytes. Responsiveness that matters is
// claim→render, not the first idle poll: a busy reply re-checks immediately.
const IDLE_BACKOFF_S = [60, 120, 240, 360];
const MAX_429_WAIT_S = 300;
const startIdleDelay = () => IDLE_BACKOFF_S[0];
function nextIdleDelay(curS) {
  const i = IDLE_BACKOFF_S.indexOf(curS);
  if (i === -1 || i >= IDLE_BACKOFF_S.length - 1) return IDLE_BACKOFF_S[IDLE_BACKOFF_S.length - 1];
  return IDLE_BACKOFF_S[i + 1];
}
// Retry-After: response header first, then the gateway's "retry after N" text.
function parseRetryAfter(res, bodyText) {
  const h = res && res.headers && typeof res.headers.get === 'function'
    ? res.headers.get('retry-after') : null;
  if (h) { const n = Number(h); if (Number.isFinite(n) && n >= 0) return n; }
  const m = /retry after (\d+)/i.exec(String(bodyText || ''));
  return m ? Number(m[1]) : null;
}
// Build the error the main loop waits on. Unparseable 429 → the MAX backoff.
// Bounded ±20% jitter so concurrent callers never re-sync on the same tick.
function makeRateLimitError(res, bodyText) {
  let s = parseRetryAfter(res, bodyText);
  if (s == null) s = MAX_429_WAIT_S;
  s = Math.min(s, MAX_429_WAIT_S);
  const j = s * 0.2;
  const ms = Math.round((s - j + Math.random() * 2 * j) * 1000);
  const e = new Error(`HTTP 429 rate limited (wait ${Math.round(ms / 1000)}s)`);
  e.rateLimited = true;
  e.waitMs = ms;
  return e;
}

// --- worker_ffm endpoint ----------------------------------------------------
// The tgcloud.ai public ingress only accepts verified Mini App init data, so
// an external POST gets 401 before the endpoint runs. The manage API
// (cloud.telegram.org/app<id>/manage/run) is externally reachable with the
// project credential token; call it as a fallback when TG_BASE is 401.
let TG_BASE = process.env.TG_BASE || '';
// FFM_TOKEN is the legacy single-worker bearer (`settings.worker_ffm_token`).
// WORKER_TOKEN + WORKER_ID are the registry route (P4): a host registered in
// «تنظیمات → سرورهای پردازش» gets its own credential, so revoking one host
// cannot break the others. Unset WORKER_ID keeps the exact old behaviour.
const FFM_TOKEN = process.env.FFM_TOKEN || '';
const WORKER_ID = String(process.env.WORKER_ID || '').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 40);
const WORKER_TOKEN = process.env.WORKER_TOKEN || '';
const BEARER = WORKER_TOKEN || FFM_TOKEN;
// Every control-plane call needs a deadline. Node's fetch has none by default,
// so one stalled connection (a dead TG_BASE ingress, a half-open socket) parked
// the whole claim loop forever: no error, no claim stamp, no log line — the
// worker looked alive (the igrunner pipe kept logging) while the render queue
// sat untouched. A timeout turns that into an ordinary [loop] error + backoff.
const FF_HTTP_TIMEOUT_MS = 60_000;

// POST one worker_ffm action. Tries TG_BASE first; on 401 falls back to the
// manage API (which bypasses the Mini App init-data gate).
async function ffm(action, body) {
  const payload = JSON.stringify({ token: BEARER, workerId: WORKER_ID, action, ...body });
  const headers = { 'content-type': 'application/json' };
  if (TG_BASE) {
    try {
      const res = await fetch(`${TG_BASE}/api/worker_ffm`, { method: 'POST', headers, body: payload, signal: AbortSignal.timeout(FF_HTTP_TIMEOUT_MS) });
      if (res.status === 429) {
        const raw429 = await safeText(res, `ffm.${action}.429`);
        throw makeRateLimitError(res, raw429);
      }
      if (res.status === 401 && MGR_TOKEN) return await ffmViaManage(action, body);
      const raw = await safeText(res, `ffm.${action}.primary`);
      if (!res.ok) {
        if (res.status === 401 && MGR_TOKEN) return await ffmViaManage(action, body);
        throw new Error(`worker_ffm ${action} HTTP ${res.status}: ${raw.slice(0, 200)}`);
      }
      let out; try { out = JSON.parse(raw); } catch { throw new Error(`worker_ffm ${action} HTTP ${res.status}: ${raw.slice(0, 200)}`); }
      return out;
    } catch (e) {
      if (e && e.rateLimited) throw e; // honor the 429 wait; do NOT fall back on it
      if (MGR_TOKEN && /401|fetch|ECONN|ETIMEDOUT/.test(String(e.message || e))) return await ffmViaManage(action, body);
      throw e;
    }
  }
  if (MGR_TOKEN) return await ffmViaManage(action, body);
  if (TG_BASE) {
    // re-throw the original TG_BASE error path if no manage fallback configured
    const res = await fetch(`${TG_BASE}/api/worker_ffm`, { method: 'POST', headers, body: payload, signal: AbortSignal.timeout(FF_HTTP_TIMEOUT_MS) });
    const raw = await safeText(res, `ffm.${action}.fallback`);
    if (!res.ok) throw new Error(`worker_ffm ${action} HTTP ${res.status}: ${raw.slice(0, 200)}`);
    let out; try { out = JSON.parse(raw); } catch { throw new Error(`worker_ffm ${action} HTTP ${res.status}: ${raw.slice(0, 200)}`); }
    return out;
  }
  throw new Error('no TG_BASE or TG_MGR_TOKEN configured');
}

// Execute the deployed endpoints/worker_ffm module via the manage /run API.
// `sources` must include the module + every transitive import (lib/*, schema);
// an empty `sources:{}` makes the platform look up a cached module that is
// not stored there — MODULE_NOT_FOUND. The sources are fetched from the
// manage /get endpoint on EVERY boot; the local JSON file is only a fallback
// for when that fetch itself fails (see loadMgrSources).
const MGR_SOURCES_FILE = PATH.join(__dirname, '.mgr_sources.json');
// Transitive closure of one module over its relative imports, taken from the
// canonical map. Mirrors igrunner._closure (proven by test_mgr_closure.py).
const REL_IMPORT_RE = /from\s+['"](\.[^'"]+)['"]/g;
function pickClosure(mods, entry) {
  if (!mods[entry]) throw new Error(`canonical set has no ${entry}`);
  const picked = {};
  const seen = new Set();
  const stack = [entry];
  while (stack.length) {
    const m = stack.pop();
    if (seen.has(m) || !mods[m]) continue;
    seen.add(m);
    picked[m] = mods[m];
    REL_IMPORT_RE.lastIndex = 0;
    let x;
    while ((x = REL_IMPORT_RE.exec(mods[m]))) {
      let dep = x[1];
      if (dep.endsWith('.js')) dep = dep.slice(0, -3);
      dep = PATH.posix.normalize(PATH.posix.join(PATH.posix.dirname(m), dep));
      if (mods[dep] && !seen.has(dep)) stack.push(dep);
    }
  }
  return picked;
}
let mgrSources = null;
let allMods = null;          // whole canonical set, for the worker_tick closure
async function loadMgrSources(refresh) {
  if (mgrSources && !refresh) return mgrSources;
  // The canonical sources are fetched fresh on every boot. They used to be
  // read from a disk cache FIRST, and that cache is untracked so it survives
  // the deploy's `git reset` — the worker then executed whatever bot-side
  // module version happened to be cached on the day it was written, silently
  // (claim polls succeeding against an OLD worker_ffm, e.g. one without the
  // liveness stamp, is how that shows up). A stale bot module is worse than a
  // failed boot, so disk is only a fallback for when the fetch itself fails.
  let res = null;
  try {
    res = await fetch(`${MGR_BASE}/manage/get`, {
      headers: { 'authorization': `Bearer ${MGR_TOKEN}` },
      signal: AbortSignal.timeout(FF_HTTP_TIMEOUT_MS),
    });
  } catch (e) {
    // Fetch unavailable: fall back to the last known-good snapshot, if any.
    try {
      const cached = JSON.parse(FS.readFileSync(MGR_SOURCES_FILE, 'utf8'));
      if (cached && cached['endpoints/worker_ffm']) {
        console.log(`[mgr] manage/get failed (${String(e.message || e).slice(0, 80)}); using cached sources`);
        mgrSources = cached;
        return mgrSources;
      }
    } catch {}
    throw e;
  }
  const raw = await safeText(res, 'loadMgrSources.manageGet');
  let env; try { env = JSON.parse(raw); } catch { env = {}; }
  const mods = env.result?.canonical_modules || {};
  allMods = mods;            // the autonomous tick needs its own closure
  // Send the WHOLE canonical map as `sources`. Picking a hand-listed subset is
  // fragile: worker_ffm's closure reaches publishcard → igpublish → source →
  // rsshub/igembed → igconnect, and adding an import anywhere breaks it with
  // MODULE_NOT_FOUND. The platform hands us every module; passing them all is
  // exactly its contract and always resolves.
  // PER-MODULE CLOSURE, not the whole set. Sending all ~47 modules (~534 KB)
  // on every claim poll — ~2880 polls/day at the 30 s floor — is ~1.5 GB/day:
  // the Free plan's whole quota, twice. The platform resolves imports from
  // `sources` by name, so only worker_ffm's transitive closure is needed.
  // Same rule the igrunner already proved (test_mgr_closure.py): a missing
  // name raises a loud MODULE_NOT_FOUND instead of silently shipping the set.
  const picked = pickClosure(mods, 'endpoints/worker_ffm');
  if (!picked['endpoints/worker_ffm']) {
    try {
      const cached = JSON.parse(FS.readFileSync(MGR_SOURCES_FILE, 'utf8'));
      if (cached && cached['endpoints/worker_ffm']) {
        console.log('[mgr] manage/get returned no worker_ffm; using cached sources');
        mgrSources = cached;
        return mgrSources;
      }
    } catch {}
    throw new Error('manage/get returned no canonical worker_ffm module');
  }
  mgrSources = picked;
  try { FS.writeFileSync(MGR_SOURCES_FILE, JSON.stringify(mgrSources)); } catch {}
  return mgrSources;
}

async function ffmViaManage(action, body) {
  if (!MGR_TOKEN || !MGR_BASE) throw new Error('manage fallback requires TG_MGR_BASE + TG_MGR_TOKEN');
  const sources = await loadMgrSources();
  const res = await fetch(`${MGR_BASE}/manage/run`, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      'authorization': `Bearer ${MGR_TOKEN}`,
    },
    signal: AbortSignal.timeout(FF_HTTP_TIMEOUT_MS),
    body: JSON.stringify({
      module: 'endpoints/worker_ffm',
      sources,
      args: { token: BEARER, workerId: WORKER_ID, action, ...body },
      ctx: {},
    }),
  });
  const raw = await safeText(res, `ffmViaManage.${action}`);
  if (res.status === 429) throw makeRateLimitError(res, raw); // honor gateway 429; no immediate re-poll
  let env; try { env = JSON.parse(raw); } catch { env = {}; }
  if (!res.ok || !env.ok) {
    const desc = String(env.description || `manage/run HTTP ${res.status}`);
    // A stale cached source (a bot-side module was redeployed under us) shows
    // up as a module error, a dropped action, or an old-endpoint shape error
    // (e.g. the pre-change worker_ffm 'jobId required'). Refetch the canonical
    // sources once and retry before giving up.
    if (/MODULE|unknown action|not found|jobId required/i.test(desc)) {
      const sources2 = await loadMgrSources(true);
      const res2 = await fetch(`${MGR_BASE}/manage/run`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization: `Bearer ${MGR_TOKEN}` },
        signal: AbortSignal.timeout(FF_HTTP_TIMEOUT_MS),
        body: JSON.stringify({ module: 'endpoints/worker_ffm', sources: sources2, args: { token: BEARER, workerId: WORKER_ID, action, ...body }, ctx: {} }),
      });
      const t2 = await safeText(res2, `ffmViaManage.${action}.retry`);
      let env2;
      try { env2 = JSON.parse(t2); } catch { env2 = {}; }
      if (res2.ok && env2.ok) {
        mgrSources = sources2; // keep the fresh cache for subsequent calls
        const r2 = env2.result?.result;
        if (!r2 || r2.ok === false) throw new Error(`worker_ffm ${action} via manage: ${JSON.stringify(env2.result).slice(0, 200)}`);
        return r2;
      }
    }
    throw new Error(`worker_ffm ${action} via manage: ${desc.slice(0, 200)}`);
  }
  // /run wraps the module's return in { result, time, log }; the endpoint's
  // own return is at .result.result.
  const r = env.result?.result;
  if (!r || r.ok === false) {
    // Heartbeat shape changed under us (owner/state fields missing) → the
    // cached sources are stale; refetch once and retry.
    if (action === 'heartbeat' && !(r.owner || r.state)) {
      const sources2 = await loadMgrSources(true);
      const res2 = await fetch(`${MGR_BASE}/manage/run`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization: `Bearer ${MGR_TOKEN}` },
        signal: AbortSignal.timeout(FF_HTTP_TIMEOUT_MS),
        body: JSON.stringify({ module: 'endpoints/worker_ffm', sources: sources2, args: { token: BEARER, workerId: WORKER_ID, action, ...body }, ctx: {} }),
      });
      const t2 = await safeText(res2, `ffmViaManage.${action}.heartbeatRetry`);
      let env2;
      try { env2 = JSON.parse(t2); } catch { env2 = {}; }
      const r2 = env2.result?.result;
      if (env2.ok && r2 && (r2.owner || r2.state)) {
        mgrSources = sources2;
        return r2;
      }
    }
    throw new Error(`worker_ffm ${action} via manage: ${JSON.stringify(env.result).slice(0, 200)}`);
  }
  return r;
}

// fhm() — the Control API caller: enqueue / status / pause / resume / list.
// Uses the manage API transport (the only reliable external ingress) with
// the independent FHM_TOKEN. Distinct from ffm() (worker_ffm endpoint:
// claim/heartbeat/complete/fail).
async function fhm(action, body) {
  if (!FHM_TOKEN || !MGR_TOKEN || !MGR_BASE)
    throw new Error('FHM_TOKEN + TG_MGR_TOKEN + TG_APP_ID required for Control API');
  const sources = await loadMgrSources();
  const res = await fetch(`${MGR_BASE}/manage/run`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', 'authorization': `Bearer ${MGR_TOKEN}` },
    signal: AbortSignal.timeout(FF_HTTP_TIMEOUT_MS),
    body: JSON.stringify({
      module: 'endpoints/fhm_control',
      sources,
      args: { token: FHM_TOKEN, action, ...body },
      ctx: {},
    }),
  });
  const raw = await safeText(res, `fhm.${action}`);
  if (res.status === 429) throw makeRateLimitError(res, raw); // honor gateway 429
  let env; try { env = JSON.parse(raw); } catch { env = {}; }
  if (!res.ok || !env.ok) {
    throw new Error(`fhm ${action}: ${env.description || `HTTP ${res.status}`}`);
  }
  const r = env.result?.result;
  if (!r || r.ok === false) {
    throw new Error(`fhm ${action}: ${JSON.stringify(r || env.result).slice(0, 200)}`);
  }
  return r;
}

// ── autonomous tick ────────────────────────────────────────────────────────
// The autonomous pipeline (discover → archive → render) is driven by the
// IGRS's poll reply (`autoNeeded`): only when the bot says there is work
// does the igrunner make ONE extra manage/run to endpoints/worker_tick.
// The Node worker therefore never pays the heavy closure on its own clock.

// Minimal RGBA PNG writer (8-bit, filter 0) — used by buildMask and the
// editorial shade gradient. Pure JS + zlib, no dependency.
const PNG_CRC = (() => {
  const t = [];
  for (let n = 0; n < 256; n++) {
    let c = n;
    for (let k = 0; k < 8; k++) c = (c & 1) ? (0xEDB88320 ^ (c >>> 1)) : (c >>> 1);
    t[n] = c >>> 0;
  }
  return t;
})();
const crc32b = (b) => {
  let c = 0xFFFFFFFF;
  for (let i = 0; i < b.length; i++) c = PNG_CRC[(c ^ b[i]) & 0xFF] ^ (c >>> 8);
  return (c ^ 0xFFFFFFFF) >>> 0;
};
function pngChunk(type, data) {
  const len = Buffer.alloc(4); len.writeUInt32BE(data.length);
  const td = Buffer.concat([Buffer.from(type), data]);
  const crc = Buffer.alloc(4); crc.writeUInt32BE(crc32b(td));
  return Buffer.concat([len, td, crc]);
}
function writePngRGBA(w, h, raw, dest) {
  const sig = Buffer.from([137, 80, 78, 71, 13, 10, 26, 10]);
  const ihdr = Buffer.alloc(13);
  ihdr.writeUInt32BE(w, 0); ihdr.writeUInt32BE(h, 4);
  ihdr[8] = 8; ihdr[9] = 6; // 8-bit RGBA
  const withFilter = Buffer.alloc(h * (1 + w * 4));
  for (let y = 0; y < h; y++) {
    withFilter[y * (1 + w * 4)] = 0;
    raw.copy(withFilter, y * (1 + w * 4) + 1, y * w * 4, (y + 1) * w * 4);
  }
  FS.writeFileSync(dest, Buffer.concat([
    sig, pngChunk('IHDR', ihdr), pngChunk('IDAT', ZLIB.deflateSync(withFilter)), pngChunk('IEND', Buffer.alloc(0)),
  ]));
}

// --- the rounded-rect alpha mask, generated per geometry --------------------
// Gate 16: the inner window and corner radius come from the owner's saved
// recipe, so the mask is built from (w, h, r) rather than fixed constants.
// `dest` defaults to the legacy static path so a dev run still has one.
function buildMask(w = PW, h = PH, r = R, dest = MASK_PNG) {
  const raw = Buffer.alloc(w * h * 4);
  const r2 = r * r;
  for (let y = 0; y < h; y++) {
    for (let x = 0; x < w; x++) {
      const inside =
        (x >= r && x < w - r) || (y >= r && y < h - r) ||
        ((x < r && y < r && (x - r) * (x - r) + (y - r) * (y - r) <= r2) ||
         (x >= w - r && y < r && (x - (w - r)) * (x - (w - r)) + (y - r) * (y - r) <= r2) ||
         (x < r && y >= h - r && (x - r) * (x - r) + (y - (h - r)) * (y - (h - r)) <= r2) ||
         (x >= w - r && y >= h - r && (x - (w - r)) * (x - (w - r)) + (y - (h - r)) * (y - (h - r)) <= r2));
      const a = inside ? 255 : 0;
      const o = (y * w + x) * 4;
      raw[o] = 255; raw[o + 1] = 255; raw[o + 2] = 255; raw[o + 3] = a;
    }
  }
  writePngRGBA(w, h, raw, dest);
  console.log(`[mask] wrote ${dest} (${FS.statSync(dest).size} B)`);
}

// Recipe → geometry. The owner's saved profile drives the inner window; the
// defaults reproduce the original 864×1536/r32 output exactly. An aspect-
// preserving fit happens inside the window (no stretch, rule 7).
function geometryFor(recipe) {
  const cfg = recipe && typeof recipe === 'object' ? recipe : {};
  const pct = Number(cfg.innerWpct);
  const wpct = Number.isFinite(pct) && pct > 0 && pct <= 100 ? pct : 80;
  const innerW = Math.round((OUT_W * wpct) / 100 / 2) * 2;
  // 9:16 inner window: the canvas keeps the same ratio, so a vertical source
  // fills it exactly and a non-vertical one is letterboxed, never cropped.
  const innerH = Math.round((innerW * OUT_H) / OUT_W / 2) * 2;
  const rad = Number(cfg.cornerRadius);
  const r = Number.isFinite(rad) && rad >= 0 ? Math.min(Math.round(rad), Math.floor(innerH / 2)) : R;
  return { innerW, innerH, r, x: Math.round((OUT_W - innerW) / 2), y: Math.round((OUT_H - innerH) / 2),
           bg: bgColorFor(cfg) };
}

// Rule 6: the background colour the owner picked must reach the file. Only a
// plain #rrggbb is accepted — anything else (or a missing value) is the black
// default, so a malformed profile can never produce a broken filter graph.
function bgColorFor(cfg) {
  const c = String(cfg.bgColor || '').trim();
  return /^#[0-9a-fA-F]{6}$/.test(c) ? c : '#000000';
}

// --- source download via Bot API (archive file → /tmp) -----------------------
// Bot API 5xx (incl. 504 Gateway Timeout) and 429 are transient: bounded
// retry with jitter to prevent thundering-herd bursts. Only truly safe ops
// are auto-retried:
//   - getFile (read-only: safe to repeat)
//   - sendVideo with a duplicate guard (re-checked before each retry)
// A per-call AbortSignal timeout bounds each attempt so a hung connection
// cannot wedge the whole job.
const BOT_API_TIMEOUT_MS = 120_000; // 120s — bounds sendVideo upload on slow connections; archive sends can be large (20MB+)
const RETRY_DELAYS_MS = [2_000, 8_000, 20_000]; // ≤3 retries, then give up
// Jitter: ±20% random spread breaks up simultaneous retries from multiple workers
const jitter = (ms) => ms + Math.floor(Math.random() * ms * 0.4) - Math.floor(ms * 0.2);
function isTransientBotError(out, status) {
  // 4xx = client error (bad token, bad chat, bad file) — NOT retryable.
  // 429/5xx = transient (server throttled / gateway 504) — retryable.
  if (status === 429) return true;
  return status >= 500;
}

// Scoped media gateway (endpoints/worker_media.js). When BOT_TOKEN is absent
// (the zero-touch path: the host only holds WORKER_ID + WORKER_TOKEN), the
// worker moves media through the bot instead of talking to Telegram directly,
// so it never needs the full bot token. Same bearer as worker_ffm.
// The media gateway cannot archive a render under manage/run (multipart upload
// to api.telegram.org is "Not supported" there), so a functional host must
// carry BOT_TOKEN for the upload — the proven path. The gateway is therefore
// not used for delivery; leave both off. (Kept as constants so the branches
// remain, should the platform ever allow multipart in manage/run.)
const USE_GATEWAY = false;       // scoped gateway download — off; host has BOT_TOKEN
const GATEWAY_UPLOAD = false;    // gateway upload can't archive — never use it
// The worker's media gateway call. External POSTs to tgcloud.ai are 401-blocked
// by the platform, so this goes through the manage API (the only working
// ingress), exactly like ffmViaManage — same credential, same sources map,
// different module. The bot archives the result server-side, so this host
// never holds BOT_TOKEN.
async function gwCall(action, body) {
  if (!MGR_TOKEN || !MGR_BASE) throw new Error('media gateway requires TG_MGR_BASE + TG_MGR_TOKEN');
  const call = (sources) => fetch(`${MGR_BASE}/manage/run`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', authorization: `Bearer ${MGR_TOKEN}` },
    signal: AbortSignal.timeout(FF_HTTP_TIMEOUT_MS),
    body: JSON.stringify({
      module: 'endpoints/worker_media',
      sources,
      args: { token: BEARER, workerId: WORKER_ID, action, ...body },
      ctx: {},
    }),
  });
  let sources = await loadMgrSources();
  // A large render needs dozens of gateway round-trips (download + upload
  // chunks); the manage API caps at 60 calls/min, so a 429 is EXPECTED mid-
  // transfer. Honor its retry_after and retry the SAME chunk — losing one here
  // loses the whole render (this is what turned an earlier run into
  // send_unknown). Bounded so a hard block still fails rather than hangs.
  let res;
  for (let attempt = 0; ; attempt++) {
    res = await call(sources);
    if (res.status !== 429) break;
    const rl = makeRateLimitError(res, await safeText(res, `gw.${action}.429`));
    if (attempt >= 20) throw rl; // a persistent block fails cleanly
    await sleep(Math.min(rl.waitMs || 15000, 60000));
  }
  let raw = await safeText(res, `gw.${action}`);
  let env; try { env = JSON.parse(raw); } catch { env = {}; }
  if (!res.ok || !env.ok) {
    const desc = String(env.description || `manage/run HTTP ${res.status}`);
    // A stale cached source (worker_media redeployed under us) shows as a
    // module/shape error. Refetch the canonical sources once and retry.
    if (/MODULE|unknown action|not found|jobId required/i.test(desc)) {
      sources = await loadMgrSources(true);
      res = await call(sources);
      raw = await safeText(res, `gw.${action}.retry`);
      try { env = JSON.parse(raw); } catch { env = {}; }
      if (res.ok && env.ok) { mgrSources = sources; return env.result?.result ?? env.result; }
    }
    throw new Error(`worker_media ${action}: ${desc.slice(0, 160)}`);
  }
  return env.result?.result ?? env.result;
}

async function botApi(method, params) {
  let lastErr = 'unknown botApi error';
  for (let attempt = 0; attempt <= RETRY_DELAYS_MS.length; attempt++) {
    let out, status;
    try {
      const res = await fetch(`https://api.telegram.org/bot${BOT_TOKEN}/${method}`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify(params),
        signal: AbortSignal.timeout(BOT_API_TIMEOUT_MS),
      });
      status = res.status;
      // Use text() + JSON.parse instead of res.json(): text() always consumes
      // the body stream and releases the lock, so a retry sees a fresh stream.
      // res.json() can lock the stream on a non-JSON error (e.g. HTML gateway
      // page on 429) — subsequent retries would fail "ReadableStream locked".
      const raw = await safeText(res, `botApi.${method}`);
      try { out = JSON.parse(raw); } catch { out = { ok: false, description: `HTTP ${status}: ${raw.slice(0, 200)}` }; }
    } catch (e) {
      // If safeText itself threw (stream was locked), fall back to raw='' rather
      // than calling safeText(res) again on the same — now-locked — response.
      lastErr = `botApi ${method}: ${e.name === 'TimeoutError' ? 'request timed out (60s)' : e.message}`;
      // Network-level errors are transient — retryable.
      if (attempt < RETRY_DELAYS_MS.length) {
        await sleep(jitter(RETRY_DELAYS_MS[attempt]));
        continue;
      }
      throw new Error(lastErr);
    }
    if (out.ok) return out.result;
    lastErr = `botApi ${method}: ${out.description || status}`;
    if (!isTransientBotError(out, status) || attempt >= RETRY_DELAYS_MS.length)
      throw new Error(lastErr); // 4xx or last attempt — stop, no retry
    // Transient (429/5xx) — respect a server-provided retry_after if present.
    const ra = out.parameters?.retry_after;
    const baseDelay = (typeof ra === 'number' ? Math.ceil(ra * 1000) : RETRY_DELAYS_MS[attempt]);
    const delay = jitter(baseDelay);
    console.warn(`[botApi] ${method} transient (${status}) — retry ${attempt + 1}/${RETRY_DELAYS_MS.length} in ${Math.round(delay / 1000)}s`);
    await sleep(delay);
  }
  throw new Error(lastErr);
}

// Pre-send duplicate guard for a video upload: scan the channel's recent
// history for a prior video with the SAME jobId marker in its caption.
// `marker` is the unique per-job string embedded in our caption. Returns the
// existing message { message_id, file_id } if already sent, else null.
async function findExistingSend(chatId, marker, limit = 20) {
  try {
    const hist = await botApi('getChatHistory', { chat_id: chatId, limit });
    const msgs = Array.isArray(hist) ? hist : (hist?.messages || []);
    for (const m of msgs) {
      const cap = m?.video?.caption || m?.caption || '';
      if ((m?.video || m?.media_group) && String(cap).includes(marker)) {
        return { message_id: m.message_id, file_id: m.video?.file_id || null };
      }
    }
  } catch (e) {
    // History lookup is a best-effort guard: if it fails, fall back to the
    // pre-send check by NOT skipping — we send once and rely on the jobId
    // marker; a second send for the same job is still guarded by a later
    // check. Failing closed on history lookup is safer than silently
    // skipping a send that hasn't happened.
    console.warn(`[dup-guard] getChatHistory ${chatId} failed (${e.message}) — proceeding with send`);
  }
  return null;
}

// Download the job's source THROUGH the bot (no BOT_TOKEN on this host). The
// gateway scopes by job ownership and serves base64 chunks; we poll until the
// reported total is collected, then write atomically.
async function downloadViaGateway(fileId, dest, jobId) {
  const part = dest + '.part';
  const fd = FS.openSync(part, 'w');
  let offset = 0, total = null;
  try {
    for (let guard = 0; guard < 5000; guard++) {
      const c = await gwCall('source', { jobId, start: offset, len: 600000 });
      if (!c || !c.ok) throw new Error('gateway source: ' + (c && c.error || 'failed'));
      total = c.total;
      if (c.data) { const buf = Buffer.from(c.data, 'base64'); FS.writeSync(fd, buf); offset += buf.length; }
      if (offset >= total) break;
      if (!c.data) throw new Error('gateway source: empty chunk before total');
    }
  } finally { FS.closeSync(fd); }
  if (total != null && offset !== total) throw new Error(`gateway source short read ${offset}/${total}`);
  FS.renameSync(part, dest);
  return offset;
}

async function downloadSource(fileId, dest, jobId) {
  if (USE_GATEWAY) return downloadViaGateway(fileId, dest, jobId);
  const f = await botApi('getFile', { file_id: fileId });
  const url = `https://api.telegram.org/file/bot${BOT_TOKEN}/${f.file_path}`;
  // Resume-capable download: a crash/hang mid-download leaves a .part file;
  // a retry resumes from its size (Range) instead of starting over. The dest
  // is written atomically (rename) so a render never sees a truncated source.
  const part = dest + '.part';
  const startBytes = FS.existsSync(part) ? FS.statSync(part).size : 0;
  const headers = startBytes > 0 ? { Range: `bytes=${startBytes}-` } : {};

  let res;
  try {
    res = await fetch(url, { headers, signal: AbortSignal.timeout(5 * 60_000) });
  } catch (e) {
    // Network-level error (hang / timeout / ECONN) — clean the .part and retry.
    FS.unlinkSync(part);
    res = await fetch(url, { headers: {}, signal: AbortSignal.timeout(5 * 60_000) });
    if (!res.ok && res.status !== 206) throw new Error(`source download HTTP ${res.status}`);
    // Fresh stream — fall through to download
  }

  if (!res.ok && res.status !== 206) {
    // Non-2xx: drain the body so the stream is released before retry.
    // Node.js keeps the body readable until fully consumed; we drain it to
    // unlock the stream. Then retry from 0 (previous .part may be garbage).
    try { await res.body.cancel(); } catch {}
    FS.unlinkSync(part);
    res = await fetch(url, { signal: AbortSignal.timeout(5 * 60_000) });
    if (!res.ok) throw new Error(`source download HTTP ${res.status}`);
  }

  const fd = FS.openSync(part, startBytes > 0 ? 'r+' : 'w');
  let offset = startBytes;
  try {
    let reader;
    try { reader = res.body.getReader(); }
    catch (e) {
      // Body locked — retry from scratch via botApi wrapper.
      try { FS.closeSync(fd); } catch {}
      FS.unlinkSync(part);
      throw new Error('source download body locked — retrying from 0');
    }
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      FS.writeSync(fd, value, 0, value.length, offset);
      offset += value.length;
    }
    try { reader.releaseLock(); } catch {}
  } catch (e) {
    try { reader.cancel(); } catch {}
    try { FS.closeSync(fd); } catch {}
    FS.unlinkSync(part);
    throw e; // botApi retry wrapper above will handle it
  } finally { try { FS.closeSync(fd); } catch {} }
  FS.renameSync(part, dest);
  return FS.statSync(dest).size;
}

// --- upload the rendered MP4 to the private archive channel ------------------
// Upload the rendered MP4 to BOTH the private archive channel AND the owner's
// private chat. Each chat gets a unique per-job marker (FFMJOB:<jobId>) in the
// caption, so a re-claim after a crash can detect a prior successful send and
// REUSE its message instead of posting a duplicate. Returns { outMsgId,
// outFileId }.
// Upload the finished render THROUGH the bot. The gateway assembles the chunks
// and archives with the bot token server-side, then records outMsgId/outFileId
// on the job. We return the same shape uploadToChats does.
async function uploadViaGateway(job, localPath) {
  const bytes = FS.readFileSync(localPath);
  const CHUNK = 600000;
  for (let off = 0; off < bytes.length; off += CHUNK) {
    const slice = bytes.subarray(off, Math.min(off + CHUNK, bytes.length));
    const done = off + slice.length >= bytes.length;
    const r = await gwCall('result', {
      jobId: job.jobId, start: off, data: slice.toString('base64'),
      done, totalBytes: bytes.length,
    });
    if (!r || !r.ok) throw new Error('gateway upload: ' + (r && r.error || 'failed'));
    if (done) return { outMsgId: r.msgId ?? null, outFileId: null, bytes: r.bytes ?? bytes.length };
  }
  return { outMsgId: null, outFileId: null, bytes: bytes.length };
}

async function uploadToChats(job, localPath, filename) {
  if (GATEWAY_UPLOAD) return uploadViaGateway(job, localPath);
  const bytes = FS.readFileSync(localPath);
  const marker = 'FFMJOB:' + job.jobId;
  const cap = (extra) => '🎬 ' + filename + ' — ' + marker + ' ' + extra;
  const sendVideo = (chatId, captionText) => {
    const form = new FormData();
    form.append('chat_id', String(chatId));
    form.append('caption', captionText);
    form.append('video', new Blob([bytes], { type: 'video/mp4' }), filename);
    // Explicit dimensions + streaming flag: Telegram shows the correct
    // 9:16 player geometry before the client fetches full metadata.
    form.append('width', String(OUT_W));
    form.append('height', String(OUT_H));
    form.append('supports_streaming', 'true');
    return fetch('https://api.telegram.org/bot' + BOT_TOKEN + '/sendVideo', {
      method: 'POST', body: form,
      signal: AbortSignal.timeout(BOT_API_TIMEOUT_MS),
    });
  };
  // 1) Archive channel (source of truth, registered msg + file_id).
  // Duplicate guard: if a prior run already posted this job, reuse its message.
  let prior = await findExistingSend(ARCHIVE_CHAT, marker);
  if (!prior) {
    // Mark job as 'uploading' BEFORE sending. Then send with AbortError handling:
    // if timeout, the video MAY have arrived at Telegram (Telegram completes before
    // responding). Mark ambiguous so the next worker checks findExistingSend and
    // finds the already-delivered message → completes safely without duplicate.
    try {
      await ffm('uploading', { jobId: job.jobId });
      const res1 = await sendVideo(ARCHIVE_CHAT, cap('خروجی موتور FFmpeg (قاب مشکی + گوشه گرد)'));
      const raw1 = await safeText(res1, 'uploadToChats.archive');
      let out1; try { out1 = JSON.parse(raw1); } catch { out1 = { ok: false, description: 'HTTP ' + res1.status }; }
      if (!out1.ok) {
        for (const d of RETRY_DELAYS_MS) {
          await sleep(d);
          prior = await findExistingSend(ARCHIVE_CHAT, marker);
          if (prior) break;
          let r2;
          try { r2 = await sendVideo(ARCHIVE_CHAT, cap('خروجی موتور FFmpeg (قاب مشکی + گوشه گرد)')); }
          catch (err2) {
            if (err2.name === 'AbortError') {
              await ffm('fail', { jobId: job.jobId, error: 'upload timeout — ambiguous (may have been sent)', ambiguous: true });
              return { outMsgId: null, outFileId: null };
            }
            throw err2;
          }
          const t2 = await safeText(r2, 'uploadToChats.archiveRetry');
          let o2; try { o2 = JSON.parse(t2); } catch { o2 = { ok: false, description: 'HTTP ' + r2.status }; }
          if (o2.ok) { prior = { message_id: o2.result.message_id, file_id: o2.result.video?.file_id || o2.result.file_id }; break; }
          console.warn('[upload] archive send retry failed: ' + o2.description);
        }
        if (!prior) throw new Error('sendVideo archive: ' + (out1.description || 'transient 5xx after retries'));
      } else {
        prior = { message_id: out1.result.message_id, file_id: out1.result.video?.file_id || out1.result.file_id };
      }
    } catch (err) {
      if (err.name === 'AbortError') {
        await ffm('fail', { jobId: job.jobId, error: 'upload timeout — ambiguous (may have been sent)', ambiguous: true });
        return { outMsgId: null, outFileId: null };
      }
      throw err;
    }
  }
  const outMsgId = prior.message_id;
  const outFileId = prior.file_id;

  // 2) The owner's copy is the bot's job, no longer the worker's. The bot
  // replies to `complete` with the publish-ready card (final video + buttons,
  // worker_ffm.sendPublishCard), so a second bare send here would duplicate
  // the exact bytes. Removing it also stops a broken/TG-capped OWNER_CHAT from
  // failing or throttling the upload path — the archive is the source of truth
  // either way. (This worker still returns outMsgId/outFileId from the archive.)
  return { outMsgId, outFileId };
}

// --- the publish card, sent from THIS host ---------------------------------
// worker_ffm `complete` only PREPARES the card (claim + text + buttons): the
// platform api.sendVideo costs ~2.6 s and the platform token, so it cannot
// finish inside the isolate's 3 s wall. Here there is no wall and the real
// BOT_TOKEN. The outcome goes back through worker_ffm `cardResult`.
async function sendCardPlan(plan) {
  const postId = Number(plan.postId);
  const jobId = String(plan.jobId || '');
  const claimId = String(plan.claimId || '');
  if (!postId || !claimId) return;
  const refusedRe = /Bad Request|Unauthorized|Forbidden|Not Found|chat not found|file is invalid|not modified/i;
  if (plan.kind === 'edit') {
    let ok = true, error = '';
    for (const u of (plan.updates || [])) {
      try {
        await botApi('editMessageMedia', {
          chat_id: Number(u.chatId), message_id: Number(u.messageId),
          media: { type: 'video', media: plan.videoFileId, caption: plan.text },
          reply_markup: plan.markup,
        });
      } catch (e) { ok = false; error = String(e.message || e).slice(0, 140); break; }
    }
    await ffm('cardResult', { postId, jobId, claimId, kind: 'edit', ok, fileId: plan.videoFileId, error });
    console.log(`[card] ${jobId} edit ${ok ? 'ok' : 'failed: ' + error}`);
    return;
  }
  const messageIds = [];
  try {
    for (const chatId of (plan.chatIds || [])) {
      const sent = await botApi('sendVideo', {
        chat_id: Number(chatId), video: plan.videoFileId,
        caption: plan.text, reply_markup: plan.markup,
      });
      messageIds.push({ chatId: String(chatId), messageId: Number(sent && sent.message_id) || null });
    }
    await ffm('cardResult', { postId, jobId, claimId, ok: true, messageIds, fileId: plan.videoFileId });
    console.log(`[card] ${jobId} sent to ${messageIds.length} chat(s)`);
  } catch (e) {
    const msg = String(e.message || e).slice(0, 140);
    const refused = messageIds.length === 0 && refusedRe.test(msg);
    await ffm('cardResult', { postId, jobId, claimId, ok: false, refused, messageIds, error: msg });
    console.warn(`[card] ${jobId} ${refused ? 'refused' : 'send_unknown'}: ${msg}`);
  }
}

// --- the actual render (single FFmpeg process, threads=1, ultrafast) ---------
// Geometry comes from the owner's recipe (rules 5/6); the fit inside the inner
// window PRESERVES the source aspect ratio (rule 7: no stretch, no crop):
// `force_original_aspect_ratio=decrease` scales the source so it fits wholly
// inside the window, then `pad` centers it on the (already rounded) black
// window. A horizontal source is therefore letterboxed, not stretched.
function buildFilterGraph({ innerW: IW, innerH: IH, x, y, bg = '#000000' }, wm = null) {
  // The mask PNG is RGBA (alpha holds the rounded-rect shape). `format=gray`
  // DROPS the alpha channel and reads all-white luma → NO corner rounding at
  // all (pixel-verified 2026-11-03: bottom corners fully square). The alpha
  // plane IS the mask — extract it directly.
  // `bg` is the owner's pick from the edit profile (rule 6) — it fills both the
  // canvas outside the window and the letterbox bars inside it, so the frame
  // reads as one colour.
  // PERF: fast_bilinear scaling + removed setsar (measured 2026-11-12: 6% faster
  // on FadeHost 0.25 vCPU, same visual output for 9:16 content).
  // `r=30` is NOT optional: `color` defaults to 25 fps and it is the overlay's
  // main input, so dropping it silently re-timed every render to 25 fps
  // (ffprobe-verified 2026-11-13). Keep it.
  const color = String(bg).replace('#', '0x');
  const base = [
    `[0:v]scale=${IW}:${IH}:force_original_aspect_ratio=decrease:flags=fast_bilinear,` +
      `pad=${IW}:${IH}:(ow-iw)/2:(oh-ih)/2:color=${color}[vs]`,
    `[1:v]format=yuva420p,extractplanes=a[mask]`,
    `[vs][mask]alphamerge[va]`,
    `color=c=${color}:s=${OUT_W}x${OUT_H}:r=30[bg]`,
  ];
  if (!wm) {
    return [...base, `[bg][va]overlay=${x}:${y},format=yuv420p[o]`].join(';');
  }
  // Watermark: applied AFTER the vertical framing (the rounded inner window is
  // composed) and BEFORE the final encode. Static for the whole video; the
  // centre position is clamped to the canvas so it is never clipped. Coordinates
  // are the NORMALIZED centre (0–1) of the watermark on the 1080×1920 canvas.
  const CX = Math.round(Math.max(0, Math.min(1, wm.cx)) * OUT_W);
  const CY = Math.round(Math.max(0, Math.min(1, wm.cy)) * OUT_H);
  const alpha = Math.max(0, Math.min(1, wm.opacity / 100));
  const out = [...base, `[bg][va]overlay=${x}:${y},format=yuv420p[base]`];
  if (wm.kind === 'logo') {
    const widthPx = Math.max(8, Math.round((OUT_W * Math.max(1, Math.min(100, wm.sizePct))) / 100));
    out.push(
      `[2:v]scale=${widthPx}:-2,format=rgba,colorchannelmixer=aa=${alpha}[wm]`,
      `[base][wm]overlay=x='max(0,min(${CX}-overlay_w/2,${OUT_W}-overlay_w))':` +
        `y='max(0,min(${CY}-overlay_h/2,${OUT_H}-overlay_h))',format=yuv420p[o]`,
    );
  } else {
    // drawtext: a textfile avoids all escaping of the @handle text. fontsize is
    // capped so the estimated glyph width cannot exceed the canvas (no clipping).
    const textLen = Math.max(1, String(wm.text || '').length);
    let fontsize = Math.round((OUT_W * Math.max(1, Math.min(100, wm.sizePct))) / 100);
    fontsize = Math.max(12, Math.min(fontsize, Math.floor((OUT_W * 0.94) / (0.58 * textLen))));
    out.push(
      `[base]drawtext=fontfile='${wm.fontPath}':textfile='${wm.textPath}':` +
        `fontcolor=white@${alpha.toFixed(2)}:fontsize=${fontsize}:` +
        `x='max(0,min(${CX}-text_w/2,${OUT_W}-text_w))':` +
        `y='max(0,min(${CY}-text_h/2,${OUT_H}-text_h))'[o]`,
    );
  }
  return out.join(';');
}

// The watermark the recipe asks for, or null (off / invalid). The recipe is the
// job SNAPSHOT — the values rendered are exactly the ones saved at claim time.
function wmSpec(recipe) {
  const r = recipe && typeof recipe === 'object' ? recipe : {};
  if (r.wmOn !== true) return null;
  const cx = Number(r.wmX), cy = Number(r.wmY);
  const sizePct = Number(r.wmSize), op = Number(r.wmOpacity);
  const spec = {
    cx: Number.isFinite(cx) ? cx : 0.5,
    cy: Number.isFinite(cy) ? cy : 0.5,
    sizePct: Number.isFinite(sizePct) && sizePct > 0 ? sizePct : 15,
    opacity: Number.isFinite(op) ? op : 100,
  };
  if (r.wmType === 'logo') {
    if (!r.wmLogoFileId) return null;
    return { ...spec, kind: 'logo', logoFileId: String(r.wmLogoFileId) };
  }
  const text = String(r.wmText || '').trim();
  if (!text) return null;
  return { ...spec, kind: 'text', text: text.slice(0, 31) };
}

// --- EDITORIAL STYLE V1 (the owner-approved Stage-3 identity) --------------
// Full-bleed 1080×1920 source + a top "masthead" card per time window:
// brand «خانه فیلم» (Vazirmatn Black) + source line (Regular), a crimson
// square, eyebrow (Medium, signal red), title (Bold) and sub (Regular) on a
// top shade that fades out. Text is drawn by libass (Persian shaping/shaping
// direction), the shade is a pure-JS RGBA PNG gradient. The production
// watermark (owner's Mini App settings) is applied on top, unchanged.
const ED_FONT_URLS = {
  'Vazirmatn-Regular.ttf': 'https://github.com/rastikerdar/vazirmatn/raw/v33.003/fonts/ttf/Vazirmatn-Regular.ttf',
  'Vazirmatn-Medium.ttf': 'https://github.com/rastikerdar/vazirmatn/raw/v33.003/fonts/ttf/Vazirmatn-Medium.ttf',
  'Vazirmatn-Bold.ttf': 'https://github.com/rastikerdar/vazirmatn/raw/v33.003/fonts/ttf/Vazirmatn-Bold.ttf',
  'Vazirmatn-Black.ttf': 'https://github.com/rastikerdar/vazirmatn/raw/v33.003/fonts/ttf/Vazirmatn-Black.ttf',
};
let edFontsPromise = null;
function edFontsCached() {
  for (const f of Object.keys(ED_FONT_URLS)) {
    try { if (!(FS.existsSync(PATH.join(WM_FONT_DIR, f)) && FS.statSync(PATH.join(WM_FONT_DIR, f)).size > 10000)) return false; }
    catch { return false; }
  }
  return true;
}
async function ensureEdFonts() {
  if (edFontsCached()) return WM_FONT_DIR;
  if (edFontsPromise) return edFontsPromise;
  edFontsPromise = (async () => {
    try {
      FS.mkdirSync(WM_FONT_DIR, { recursive: true });
      for (const [name, url] of Object.entries(ED_FONT_URLS)) {
        const dest = PATH.join(WM_FONT_DIR, name);
        try { if (FS.existsSync(dest) && FS.statSync(dest).size > 10000) continue; } catch {}
        const res = await fetch(url, { signal: AbortSignal.timeout(60_000) });
        if (!res.ok) throw new Error(`${name} HTTP ${res.status}`);
        const buf = Buffer.from(await res.arrayBuffer());
        if (buf.length < 10000) throw new Error(`${name} too small`);
        FS.writeFileSync(dest + '.part', buf);
        FS.renameSync(dest + '.part', dest);
      }
      console.log(`[ed] fonts cached at ${WM_FONT_DIR}`);
      return WM_FONT_DIR;
    } catch (e) {
      console.error(`[ed] font bootstrap failed: ${e.message}`);
      return null;
    } finally { edFontsPromise = null; }
  })();
  return edFontsPromise;
}

// The editorial recipe snapshot, or null when this job is a normal render.
function edSpec(recipe) {
  const r = recipe && typeof recipe === 'object' ? recipe : {};
  if (r.style !== 'Editorial Style V1') return null;
  const e = r.editorial && typeof r.editorial === 'object' ? r.editorial : null;
  if (!e || !Array.isArray(e.cards) || !e.cards.length) return null;
  const clamp01 = (v, d) => { const n = Number(v); return Number.isFinite(n) ? Math.max(0, Math.min(1, n)) : d; };
  const cards = e.cards.map((c) => ({
    start: clamp01(c.start, 0), end: c.end == null ? null : clamp01(c.end, 1),
    eyebrow: String(c.eyebrow || '').trim(), title: String(c.title || '').trim(), sub: String(c.sub || '').trim(),
  })).filter((c) => c.title || c.eyebrow);
  if (!cards.length) return null;
  let segs = (Array.isArray(e.segments) ? e.segments : []).map((s) => ({
    s: clamp01(s?.s, 0), e: clamp01(s?.e, 1),
  })).filter((s) => s.e > s.s + 0.005);
  if (!segs.length) segs = [{ s: 0, e: 1 }];
  return {
    contentType: String(e.contentType || 'other'),
    brand: String(e.brand || 'خانه فیلم').slice(0, 40),
    source: String(e.source || '').trim().slice(0, 60),
    cards, segs,
  };
}

const assTime = (sec) => {
  const s = Math.max(0, Number(sec) || 0);
  const h = Math.floor(s / 3600), m = Math.floor((s % 3600) / 60), x = s % 60;
  return `${h}:${String(m).padStart(2, '0')}:${x.toFixed(2).padStart(5, '0')}`;
};
const assEsc = (t) => String(t).replace(/\\/g, '\\\\').replace(/\{/g, '\\{').replace(/\}/g, '\\}').replace(/\r?\n/g, ' ');

// Vazirmatn advance widths at 100 px, measured from the shipped fonts (prototypes/fonts).
// Used only to predict how libass wraps each card, so the shade band hugs the text.
const ED_W_BOLD = {"ا":26,"ب":89,"پ":89,"ت":89,"ث":89,"ج":69,"چ":69,"ح":69,"خ":69,"د":50,"ذ":50,"ر":36,"ز":36,"ژ":36,"س":120,"ش":120,"ص":126,"ض":126,"ط":76,"ظ":76,"ع":63,"غ":63,"ف":89,"ق":71,"ک":90,"گ":90,"ل":66,"م":61,"ن":69,"و":46,"ه":48,"ی":72,"آ":26,"أ":26,"إ":26,"ئ":72,"ء":43,"ة":48,"ؤ":46,"ك":90,"ي":72,"۰":45,"۱":30,"۲":54,"۳":68,"۴":60,"۵":61,"۶":51,"۷":61,"۸":61,"۹":50,"0":57,"1":57,"2":57,"3":57,"4":57,"5":57,"6":57,"7":57,"8":57,"9":57,"a":53,"b":55,"c":52,"d":56,"e":54,"f":36,"g":57,"h":56,"i":26,"j":26,"k":53,"l":26,"m":86,"n":56,"o":56,"p":55,"q":56,"r":36,"s":52,"t":35,"u":56,"v":51,"w":73,"x":51,"y":50,"z":51,"A":67,"B":64,"C":65,"D":64,"E":56,"F":55,"G":68,"H":70,"I":28,"J":55,"K":63,"L":54,"M":87,"N":70,"O":69,"P":64,"Q":69,"R":63,"S":61,"T":62,"U":66,"V":65,"W":88,"X":63,"Y":63,"Z":61," ":25,"«":47,"»":47,":":29,"،":30,"؛":29,".":29,"!":29,"?":50,"@":90,"#":60,"(":35,")":35,"-":48,"/":37,"_":46};
const ED_W_REG = {"ا":23,"ب":88,"پ":88,"ت":88,"ث":88,"ج":67,"چ":67,"ح":67,"خ":67,"د":48,"ذ":48,"ر":34,"ز":34,"ژ":34,"س":118,"ش":118,"ص":125,"ض":125,"ط":74,"ظ":74,"ع":62,"غ":62,"ف":87,"ق":70,"ک":88,"گ":88,"ل":64,"م":59,"ن":68,"و":45,"ه":47,"ی":71,"آ":23,"أ":23,"إ":24,"ئ":71,"ء":40,"ة":47,"ؤ":45,"ك":88,"ي":71,"۰":43,"۱":29,"۲":53,"۳":66,"۴":57,"۵":59,"۶":49,"۷":59,"۸":59,"۹":49,"0":56,"1":56,"2":56,"3":56,"4":56,"5":56,"6":56,"7":56,"8":56,"9":56,"a":54,"b":57,"c":53,"d":57,"e":54,"f":35,"g":57,"h":56,"i":25,"j":24,"k":51,"l":25,"m":88,"n":56,"o":56,"p":57,"q":58,"r":34,"s":52,"t":34,"u":56,"v":48,"w":75,"x":50,"y":47,"z":49,"A":65,"B":62,"C":65,"D":65,"E":56,"F":55,"G":68,"H":70,"I":27,"J":56,"K":62,"L":53,"M":87,"N":71,"O":69,"P":63,"Q":68,"R":61,"S":59,"T":59,"U":65,"V":64,"W":89,"X":63,"Y":59,"Z":60," ":27,"«":45,"»":45,":":27,"،":28,"؛":27,".":27,"!":27,"?":48,"@":90,"#":62,"(":34,")":35,"-":47,"/":41,"_":47};

function edTextWidth(text, size, table) {
  let w = 0;
  for (const ch of String(text || '')) {
    const u = ch.codePointAt(0);
    if (u === 0x200C || u === 0x200D) continue; // ZWNJ/ZJW: zero advance
    w += (table[ch] ?? (u >= 0x600 && u <= 0x6FF ? 60 : 56));
  }
  return (w * size) / 100;
}

// Predict libass's wrap inside the 888 px text column: greedy on spaces,
// a line never exceeds the column (libass breaks mid-word only for a single
// overlong word, which we reproduce by splitting that word near the column).
function edWrapLines(text, size, table, maxW) {
  const words = String(text || '').trim().split(/\s+/).filter(Boolean);
  const out = [];
  let cur = '';
  for (const w of words) {
    const tr = cur ? `${cur} ${w}` : w;
    if (edTextWidth(tr, size, table) <= maxW || !cur) {
      if (!cur && edTextWidth(w, size, table) > maxW) {
        // overlong single word: walk chars, break where the line fills
        let line = '';
        for (const ch of w) {
          if (edTextWidth(line + ch, size, table) > maxW && line) { out.push(line); line = ch; }
          else line += ch;
        }
        cur = line;
      } else cur = tr;
    } else { out.push(cur); cur = w; }
  }
  if (cur) out.push(cur);
  return out.length ? out : [''];
}

// Height of a card's text block (for the shade gradient): the same geometry
// the prototype used (title step 1.42·48, sub step 1.5·28), with lines
// predicted from the measured glyph widths.
function edCardBottom(card) {
  const tl = Math.max(1, edWrapLines(card.title, 48, ED_W_BOLD, 888).length);
  const sl = card.sub ? Math.max(1, edWrapLines(card.sub, 28, ED_W_REG, 888).length) : 0;
  const ty = 138 + 25 + 12;
  const sy = ty + tl * 68 + 4;
  return sl ? sy + sl * 42 : ty + tl * 68;
}

// The masthead card ASS: one event per card, right-aligned block starting at
// MarginV=138, mixed sizes inside one event (eyebrow → title → sub) so the
// block stacks and wraps within the 888 px column like the Stage-3 layout.
function buildEditorialAss(ed, outDur) {
  const lines = [
    '[Script Info]', 'ScriptType: v4.00+', 'PlayResX: 1080', 'PlayResY: 1920',
    'WrapStyle: 0', 'ScaledBorderAndShadow: yes', '',
    '[V4+ Styles]',
    'Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding',
    // Alignment 9 = top-right; MarginR 96 → the 888 px text column; shadow 3px.
    'Style: Card,Vazirmatn,48,&H00F2F7FA,&H00F2F7FA,&H00000000,&H50000000,-1,0,0,0,100,100,0,0,1,0,3,9,96,96,138,1',
    'Style: Brand,Vazirmatn Black,36,&H00F2F7FA,&H00F2F7FA,&H00000000,&H50000000,0,0,0,0,100,100,0,0,1,0,3,9,96,96,88,1',
    'Style: Source,Vazirmatn,22,&H00F2F7FA,&H00F2F7FA,&H00000000,&H50000000,0,0,0,0,100,100,0,0,1,0,3,7,96,96,104,1',
    'Style: Sq,Sans,10,&H003C30E4,&H003C30E4,&H00000000,&H00000000,0,0,0,0,100,100,0,0,1,0,0,7,0,0,0,1',
    '', '[Events]',
    'Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text',
  ];
  // Brand (right) + source (left) are constant for the whole video on any card.
  const firstT0 = Math.min(...ed.cards.map((c) => c.start));
  const lastT1 = outDur;
  lines.push(`Dialogue: 1,${assTime(firstT0)},${assTime(lastT1)},Brand,,0,0,0,,{\\an9\\pos(954,88)}${assEsc(ed.brand)}`);
  if (ed.source) lines.push(`Dialogue: 1,${assTime(firstT0)},${assTime(lastT1)},Source,,0,0,0,,{\\an7\\pos(96,104)}${assEsc(ed.source)}`);
  // Crimson square next to the brand: (966,98) 18×18 (BGR E4 30 3C = crimson).
  lines.push(`Dialogue: 1,${assTime(firstT0)},${assTime(lastT1)},Sq,,0,0,0,,{\\an7\\pos(966,98)\\p1}m 0 0 l 18 0 18 18 0 18{\\p0}`);
  for (const c of ed.cards) {
    const t0 = c.start * outDur;
    const t1 = c.end == null ? Math.max(t0 + 0.2, outDur - 0.20) : c.end * outDur;
    const parts = [];
    if (c.eyebrow) parts.push(`{\\fs25\\fnVazirmatn Medium\\b0\\c&H7880FF&}${assEsc(c.eyebrow)}`);
    if (c.title) parts.push(`{\\fs48\\fnVazirmatn\\b1\\c&HF2F7FA&}${assEsc(c.title)}`);
    if (c.sub) parts.push(`{\\fs28\\fnVazirmatn\\b0\\c&HF2F7FA&}${assEsc(c.sub)}`);
    if (!parts.length) continue;
    // \N between the blocks: the block wraps line-by-line within 888 px.
    lines.push(`Dialogue: 2,${assTime(t0)},${assTime(t1)},Card,,0,0,0,,${parts.join('\\N')}`);
  }
  return lines.join('\n') + '\n';
}

// The top shade for a card: flat alpha 160 to bottom-10, then a linear fade
// over 140 px (the prototype's SHADE_A fade).
function buildShadePng(bottom, dest) {
  const h = Math.min(1920, Math.max(40, Math.round(bottom + 140)));
  const w = OUT_W;
  const raw = Buffer.alloc(w * h * 4);
  const flat = bottom - 10;
  for (let y = 0; y < h; y++) {
    const a = y <= flat ? 160 : Math.max(0, Math.round(160 * Math.max(0, 1 - (y - flat) / 140)));
    if (!a) continue;
    for (let x = 0; x < w; x++) {
      const o = (y * w + x) * 4;
      raw[o] = 8; raw[o + 1] = 8; raw[o + 2] = 12; raw[o + 3] = a;
    }
  }
  writePngRGBA(w, h, raw, dest);
  return h;
}

// The editorial filter graph + inputs. Returns { args, filter, outDur }.
// inputs: [0..n-1] source (select path: 1 input; concat path: n inputs),
// then one shade PNG per card, then (logo watermark only) the logo PNG.
function buildEditorialJob(ed, srcDur, src, outDurIn, jobId, tmp, wm, fontsDir) {
  void outDurIn;
  const segs = ed.segs.map((s) => ({ s: s.s * srcDur, e: s.e * srcDur }))
    .filter((s) => s.e - s.s > 0.2);
  if (!segs.length) segs.push({ s: 0, e: srcDur });
  const outDur = segs.reduce((t, s) => t + (s.e - s.s), 0);
  const chronological = segs.every((s, i) => i === 0 || (s.s >= segs[i - 1].e - 0.01 && s.s > segs[i - 1].s));
  const full = segs.length === 1 && segs[0].s <= 0.01 && segs[0].e >= srcDur - 0.05;
  const inputs = [];
  let graph = '';
  let cur = '';
  let nextIdx = 0;
  if (chronological) {
    inputs.push('-threads', '1', '-i', src);
    nextIdx = 1;
    if (full) {
      graph = `[0:v]scale=${OUT_W}:${OUT_H}:force_original_aspect_ratio=increase:flags=fast_bilinear,crop=${OUT_W}:${OUT_H},format=yuv420p[vc];[0:a]anull[ac]`;
    } else {
      const expr = segs.map((s) => `between(t,${s.s.toFixed(3)},${s.e.toFixed(3)})`).join('+');
      graph = `[0:v]select='${expr}',setpts=N/(30*TB),scale=${OUT_W}:${OUT_H}:force_original_aspect_ratio=increase:flags=fast_bilinear,crop=${OUT_W}:${OUT_H},format=yuv420p[vc];` +
        `[0:a]aselect='${expr}',asetpts=N/SR/TB[ac]`;
    }
    cur = '[vc]';
  } else {
    // Non-chronological re-cut: one decoded segment input per segment, concat.
    for (const s of segs) {
      inputs.push('-threads', '1', '-ss', s.s.toFixed(3), '-t', (s.e - s.s).toFixed(3), '-i', src);
    }
    nextIdx = segs.length;
    const vv = segs.map((_, i) => `[${i}:v][${i}:a]`).join('');
    const aa = '';
    graph = `${vv}concat=n=${segs.length}:v=1:a=1[vraw][ac];` +
      `[vraw]scale=${OUT_W}:${OUT_H}:force_original_aspect_ratio=increase:flags=fast_bilinear,crop=${OUT_W}:${OUT_H},format=yuv420p[vc]`;
    cur = '[vc]';
  }
  // Card shade PNGs (one per card) + the ASS text overlay.
  const shadeInputs = [];
  for (let k = 0; k < ed.cards.length; k++) {
    const c = ed.cards[k];
    const p = PATH.join(tmp, `${jobId}_shade${k}.png`);
    buildShadePng(edCardBottom(c), p);
    shadeInputs.push(p);
    const t0 = c.start * outDur;
    const t1 = c.end == null ? Math.max(t0 + 0.2, outDur - 0.20) : c.end * outDur;
    const next = `[c${k}]`;
    graph += `;${cur}[${nextIdx}:v]overlay=0:0:enable='between(t,${t0.toFixed(2)},${t1.toFixed(2)})':eof_action=repeat${next}`;
    cur = next;
    nextIdx += 1;
  }
  for (const p of shadeInputs) inputs.push('-i', p);
  const assFile = PATH.join(tmp, `${jobId}_cards.ass`);
  FS.writeFileSync(assFile, buildEditorialAss(ed, outDur), 'utf8');
  graph += `;${cur}ass=filename='${PATH.basename(assFile)}':fontsdir='${PATH.basename(fontsDir)}'[ed]`;
  cur = '[ed]';
  // The owner's production watermark, applied on top like the normal render.
  let logoIdx = null;
  if (wm) {
    const CX = Math.round(Math.max(0, Math.min(1, wm.cx)) * OUT_W);
    const CY = Math.round(Math.max(0, Math.min(1, wm.cy)) * OUT_H);
    const alpha = Math.max(0, Math.min(1, wm.opacity / 100));
    if (wm.kind === 'logo') {
      logoIdx = nextIdx;
      inputs.push('-i', wm.logoPath);
      const widthPx = Math.max(8, Math.round((OUT_W * Math.max(1, Math.min(100, wm.sizePct))) / 100));
      graph += `;${cur}format=yuv420p[wbase];[${logoIdx}:v]scale=${widthPx}:-2,format=rgba,colorchannelmixer=aa=${alpha}[wm]` +
        `;[wbase][wm]overlay=x='max(0,min(${CX}-overlay_w/2,${OUT_W}-overlay_w))':y='max(0,min(${CY}-overlay_h/2,${OUT_H}-overlay_h))',format=yuv420p[o]`;
    } else {
      const textLen = Math.max(1, String(wm.text || '').length);
      let fontsize = Math.round((OUT_W * Math.max(1, Math.min(100, wm.sizePct))) / 100);
      fontsize = Math.max(12, Math.min(fontsize, Math.floor((OUT_W * 0.94) / (0.58 * textLen))));
      const wmFontFile = PATH.isAbsolute(wm.fontPath) ? PATH.basename(wm.fontPath) : wm.fontPath;
      graph += `;${cur}format=yuv420p[wbase];[wbase]drawtext=fontfile='${wmFontFile}':textfile='${wm.textPath}':` +
        `fontcolor=white@${alpha.toFixed(2)}:fontsize=${fontsize}:` +
        `x='max(0,min(${CX}-text_w/2,${OUT_W}-text_w))':y='max(0,min(${CY}-text_h/2,${OUT_H}-text_h))'[o]`;
    }
  } else {
    graph += `;${cur}format=yuv420p[o]`;
  }
  return { inputs, graph, outDur, assFile, shadeInputs };
}

async function runEditorialAsync(src, ed, out, budget, wm, jobId, tmp, fontsDir) {
  const t0 = Date.now();
  // 9:16 sources fill the canvas; other aspect ratios are scaled to cover and
  // centre-cropped (full-bleed, no bars).
  const { inputs, graph, assFile, shadeInputs } = buildEditorialJob(ed, ed.__srcDur, src, 0, jobId, tmp, wm, fontsDir);
  const args = [
    '-v', 'error', '-y',
    ...inputs,
    '-filter_complex', graph,
    '-map', '[o]', '-map', '[ac]', '-map', '0:s?',
    '-c:v', 'libx264', '-preset', 'ultrafast', '-tune', 'zerolatency',
    '-x264-params', 'rc-lookahead=0:sync-lookahead=0',
    '-b:v', String(budget.videoBps),
    '-maxrate', String(budget.videoBps),
    '-bufsize', String(budget.videoBps * 2),
    '-pix_fmt', 'yuv420p',
    '-c:a', 'aac', '-b:a', `${Math.round(budget.audioBps / 1000)}k`,
    '-c:s', 'mov_text',
    '-movflags', '+faststart',
    '-shortest', out,
  ];
  return new Promise((resolve, reject) => {
    const child = CP.spawn(ffmpegPath(), args, { stdio: 'pipe', cwd: tmp });
    let aborted = false;
    const watcher = setInterval(() => {
      if (currentJob?._leaseLost && !aborted) { aborted = true; child.kill('SIGKILL'); }
    }, 1000);
    const drain = (stream) => { let s = ''; stream.on('data', (d) => { s += d; }); return () => s; };
    const getErr = drain(child.stderr);
    child.on('error', (e) => { clearInterval(watcher); reject(e); });
    child.on('close', (code) => {
      clearInterval(watcher);
      try { FS.unlinkSync(assFile); } catch {}
      for (const p of shadeInputs) try { FS.unlinkSync(p); } catch {}
      if (aborted) { reject(new Error('render aborted: lease lost mid-render')); return; }
      if (code !== 0) { reject(new Error(`ffmpeg exit ${code}: ${getErr().slice(0, 300)}`)); return; }
      resolve(Date.now() - t0);
    });
  });
}

function runFfmpegAsync(src, mask, out, geo, budget, wm = null) {
  const t0 = Date.now();
  const filter = buildFilterGraph(geo, wm);
  const args = [
    '-v', 'error', '-y',
    '-threads', '1',
    '-i', src, '-i', mask,
    ...(wm && wm.kind === 'logo' ? ['-i', wm.logoPath] : []),
    '-filter_complex', filter,
    '-map', '[o]', '-map', '0:a', '-map', '0:s?',
    '-c:v', 'libx264', '-preset', 'ultrafast',
    // Bitrate-budgeted, not CRF: the finished file MUST land under the Bot API
    // getFile cap or the publisher cannot fetch the exact artifact at all. CRF
    // cannot promise a byte ceiling. `-maxrate`/`-bufsize` keep a hard scene
    // from spiking past the average. Effects, geometry and audio are untouched.
    '-b:v', String(budget.videoBps),
    '-maxrate', String(budget.videoBps),
    '-bufsize', String(budget.videoBps * 2),
    '-pix_fmt', 'yuv420p',
    '-c:a', 'aac', '-b:a', `${Math.round(budget.audioBps / 1000)}k`,
    '-c:s', 'mov_text',
    '-movflags', '+faststart',
    '-shortest', out,
  ];
  return new Promise((resolve, reject) => {
    // cwd = tmp so a filter can name the font/text by basename (an absolute
    // Windows path has a `:` that the filtergraph parser reads as an option
    // separator). All media paths are absolute args, unaffected by cwd.
    const child = CP.spawn(ffmpegPath(), args, { stdio: 'pipe', cwd: OS.tmpdir() });
    let aborted = false;
    const watcher = setInterval(() => {
      if (currentJob?._leaseLost && !aborted) {
        aborted = true;
        child.kill('SIGKILL');
      }
    }, 1000);
    const drain = (stream) => { let s = ''; stream.on('data', (d) => { s += d; }); return () => s; };
    const getErr = drain(child.stderr);
    child.on('error', (e) => { clearInterval(watcher); reject(e); });
    child.on('close', (code) => {
      clearInterval(watcher);
      if (aborted) { reject(new Error('render aborted: lease lost mid-render')); return; }
      if (code !== 0) { reject(new Error(`ffmpeg exit ${code}: ${getErr().slice(0, 300)}`)); return; }
      resolve(Date.now() - t0);
    });
  });
}

// Real peak-RAM probe: the cgroup v2 peak if available, else the process RSS.
function peakRamBytes() {
  try {
    const p = FS.readFileSync('/sys/fs/cgroup/memory.peak', 'utf8');
    return Number(p.trim() || 0);
  } catch {}
  try {
    const p = FS.readFileSync('/sys/fs/cgroup/memory/memory.usage_in_bytes', 'utf8');
    return Number(p.trim() || 0);
  } catch {}
  return process.memoryUsage().rss;
}

// --- one job ----------------------------------------------------------------
const MAX_SRC_BYTES = Number(process.env.MAX_SRC_BYTES || 20 * 1024 * 1024);
const MAX_SRC_SECS  = Number(process.env.MAX_SRC_SECS  || 120);
// One job at a time: the worker claims, downloads, renders, uploads, then
// completes. A re-claim by a newer instance (lease expiry) supersedes an
// in-flight job; the stale instance bails before its terminal write lands.
//
// LEASE-EXTENSION POLICY: a process only extends a lease it is actively
// rendering. Idle workers (between jobs) send heartbeats with no jobId — a
// liveness signal that keeps the connection warm without grabbing lease
// time. When a new instance claims a job, the stale instance stops rendering
// and stops extending that lease, so the new claimant owns the full lease
// window.
let currentJob = null;
function startHeartbeat() {
  if (currentJob._hb) return;
  currentJob._hb = setInterval(async () => {
    try {
      const r = await ffm('heartbeat', { jobId: currentJob.jobId });
      // Lost the lease (a later worker instance re-claimed the job): stop
      // extending someone else's lease and surface the takeover so the
      // process can bail out of the render cleanly. Compare against THIS
      // host's own id (WORKER_ID, falling back to the legacy default), not a
      // hard-coded 'fadehost_ffmpeg' — a registered host has its own id, and
      // the old constant made every registered worker think it lost its lease
      // the instant it claimed a job.
      const myId = WORKER_ID || 'fadehost_ffmpeg';
      if (r.owner && r.owner !== myId) {
        console.error(`[hb] lease lost for ${currentJob.jobId} (owner=${r.owner}, me=${myId})`);
        currentJob._leaseLost = true;
      } else if (r.state && r.state !== 'processing' && r.state !== 'uploading') {
        console.error(`[hb] job ${currentJob.jobId} left processing (state=${r.state})`);
        currentJob._leaseLost = true;
      }
    } catch (e) {
      console.error('[hb]', e.message);
    }
  }, HEARTBEAT_S * 1000);
}

// --- source probe + Gate 16 vertical gate -----------------------------------
// The host ships ffmpeg but NOT ffprobe (the bootstrap extracts only that one
// binary), so dimensions/duration come from `ffmpeg -i` stderr — the same
// technique the Python publisher uses. Returns null when nothing can read it.
function probeSource(file) {
  try {
    const p = CP.spawnSync(ffmpegPath(), ['-hide_banner', '-i', file], { encoding: 'utf8', timeout: 20000 });
    const txt = String(p.stderr || '');
    let w = null, h = null, dur = null;
    const mv = /Stream #\d+:\d+.*?Video:.*?(\d{2,5})x(\d{2,5})/.exec(txt)
      || /Video:[^\n]*?(\d{2,5})x(\d{2,5})/.exec(txt);
    if (mv) { w = Number(mv[1]); h = Number(mv[2]); }
    const md = /Duration:\s*(\d+):(\d\d):(\d\d(?:\.\d+)?)/.exec(txt);
    if (md) dur = Number(md[1]) * 3600 + Number(md[2]) * 60 + Number(md[3]);
    const audio = /Stream #\d+:\d+.*?Audio:/.test(txt);
    return { w, h, dur, audio };
  } catch { return null; }
}

// Rule 2/3: the shipped product is vertical 9:16 only. A non-vertical source
// is REJECTED before it costs a render; conversion is allowed only when the
// owner explicitly opted in (`recipe.allowNonVertical`), which the menu sets
// behind its own confirm. A probe failure is also a refusal (fail-closed):
// without dimensions we cannot prove the input is vertical.
const VERTICAL_TOL = 0.06; // ±6% around 0.5625 lets 9:16-ish sources through

// A PERMANENT failure: the input can never become eligible, whatever the
// recipe or the run. These are never retried — the backend parks the post.
//
// STRUCTURED FIRST: every such refusal carries `code='PERMANENT_*'`, so the
// classification is a field check, not a guess at prose. The message regex
// stays as a compatibility net for an OLD worker/backend pair mid-deploy and
// for throws that predate the codes.
//
// Deliberately NOT permanent: network/download/provider failures (those
// carry no code and match nothing here), a missing duration BEFORE the probe
// (unreadable source ≠ ineligible source — that stays transient), and
// anything ambiguous.
const PERMANENT_MESSAGE_RE = new RegExp([
  'عمودی ۹:۱۶ نیست',            // horizontal source (vertical-only policy)
  'allowNonVertical',
  'ابعاد منبع تشخیص داده نشد',   // unreadable dimensions after a successful probe
  'بودجهٔ حجم ممکن نیست',        // duration cannot fit the byte ceiling
].join('|'));

function classifyPermanent(e) {
  const code = String((e && e.code) || '');
  if (code.startsWith('PERMANENT_')) return true;
  if (e && e.permanent === true) return true;
  return PERMANENT_MESSAGE_RE.test(String((e && e.message) || e || ''));
}

// A refusal with a stable code. `code` is what the backend parks on.
function permanentError(code, message) {
  const e = new Error(message);
  e.code = code;
  e.permanent = true;
  return e;
}

function assertVertical(probe, recipe) {
  if (recipe && recipe.allowNonVertical) return;
  if (!probe || !probe.w || !probe.h)
    throw permanentError('PERMANENT_DIMENSIONS_UNREADABLE',
      'ابعاد منبع تشخیص داده نشد — برای انتشار عمودی، ویدئو باید قابل خواندن و ۹:۱۶ باشد');
  const ratio = probe.w / probe.h;
  if (Math.abs(ratio - 9 / 16) > VERTICAL_TOL)
    throw permanentError('PERMANENT_NOT_VERTICAL',
      `منبع ${probe.w}x${probe.h} (نسبت ${ratio.toFixed(3)}) عمودی ۹:۱۶ نیست — `
      + 'در حالت پیش‌فرض رد می‌شود؛ تبدیل فقط با انتخاب صریح مالک («تبدیل به عمودی») انجام می‌شود');
}

// Gate 16.3: the durable, first-hand record of the file that was just built.
// Everything here is measured from the real bytes on disk, before they are
// deleted — duration/fps/codecs are read back out of the muxed MP4 (NOT copied
// from the source), and the hash is the approval key the owner's preview can
// be bound to. Telegram's forward object omits duration and never carries a
// hash, so this is the only place the record can come from.
function sha256File(file) {
  const h = CRYPTO.createHash('sha256');
  h.update(FS.readFileSync(file));
  return h.digest('hex');
}

// fps + codec names via ffmpeg -i stderr (the host ships no ffprobe).
function describeStreams(file) {
  try {
    const p = CP.spawnSync(ffmpegPath(), ['-hide_banner', '-i', file], { encoding: 'utf8', timeout: 20000 });
    const txt = String(p.stderr || '');
    const fps = /(\d+(?:\.\d+)?)\s*fps/.exec(txt);
    const v = /Stream #\d+:\d+.*?Video:\s*([A-Za-z0-9_]+)/.exec(txt);
    const a = /Stream #\d+:\d+.*?Audio:\s*([A-Za-z0-9_]+)/.exec(txt);
    return { fps: fps ? Number(fps[1]) : null, codecV: v ? v[1] : null, codecA: a ? a[1] : null };
  } catch { return { fps: null, codecV: null, codecA: null }; }
}

function describeOutput(out, sizeBytes, srcProbe, outProbe, geo, recipe) {
  const st = describeStreams(out);
  const r = recipe && typeof recipe === 'object' ? recipe : {};
  return {
    // real, read back from the finished file
    width: outProbe.w, height: outProbe.h,
    durationSec: outProbe.dur,
    fps: st.fps,
    codecV: st.codecV, codecA: st.codecA,
    hasAudio: !!outProbe.audio,
    bytes: sizeBytes,
    sha256: sha256File(out),
    // the edit that produced it, so the hash is never orphaned from a profile
    profile: {
      name: r.name || null,
      style: r.style || null,
      editorial: (() => { const e = edSpec(r); return e ? { contentType: e.contentType, cards: e.cards.length, segments: e.segs.length } : null; })(),
      innerWpct: r.innerWpct ?? 80,
      cornerRadius: geo.r,
      innerW: geo.innerW, innerH: geo.innerH,
      bg: geo.bg || '#000000',
      keepAudio: r.keepAudio !== false,
      logo: !!r.logoPublicId, text: !!r.textOn,
      watermark: r.wmOn === true ? {
        type: r.wmType === 'logo' ? 'logo' : 'text',
        x: r.wmX ?? 0.5, y: r.wmY ?? 0.5,
        sizePct: r.wmSize ?? 15, opacity: r.wmOpacity ?? 100,
        text: r.wmType === 'logo' ? null : (r.wmText || null),
      } : null,
    },
    source: srcProbe ? { width: srcProbe.w, height: srcProbe.h, durationSec: srcProbe.dur } : null,
    renderedAt: Math.floor(Date.now() / 1000),
  };
}

async function processJob(job) {
  currentJob = job;
  const tmp = OS.tmpdir();
  const src = PATH.join(tmp, `${job.jobId}_src.mp4`);
  const out = PATH.join(tmp, `${job.jobId}_out.mp4`);
  startHeartbeat();
  try {
    // 1) source — hard caps checked BEFORE render (spec §4: overflow → clear error, no OOM loop)
    const bytes = await downloadSource(job.sourceFileId, src, job.jobId);
    if (bytes > MAX_SRC_BYTES) {
      FS.unlinkSync(src);
      throw new Error(`source ${bytes} B exceeds hard cap ${MAX_SRC_BYTES} B — stopping, no retry`);
    }
    if (job.sourceSeconds > MAX_SRC_SECS) {
      FS.unlinkSync(src);
      throw new Error(`source ${job.sourceSeconds}s exceeds cap ${MAX_SRC_SECS}s — stopping, no retry`);
    }
    // 2) Gate 16 vertical gate + recipe-driven geometry. The source must be
    // vertical 9:16 (or the owner explicitly allowed conversion), and the
    // inner window/corner radius come from the owner's saved profile so the
    // settings they see really reach the output file.
    const recipe = job.recipe || {};
    const probe = probeSource(src);
    assertVertical(probe, recipe);
    const geo = geometryFor(recipe);
    // Budget the encode from the SOURCE's real duration. A missing duration is
    // a refusal: without it there is no way to promise the byte ceiling, and
    // an over-cap artifact cannot be downloaded by the publisher at all.
    if (!probe || !probe.dur || probe.dur <= 0)
      throw new Error('مدت منبع خوانده نشد — بودجهٔ بایت قابل محاسبه نیست؛ رندر متوقف شد');
    // The source cap is applied HERE too: the pipeline cannot know a duration
    // at enqueue, so the probe is the first truthful measurement. Over the
    // cap is a DETERMINISTIC refusal — it must never retry.
    if (probe.dur > MAX_SRC_SECS)
      throw permanentError('PERMANENT_SOURCE_TOO_LONG',
        `source duration ${probe.dur.toFixed(1)}s exceeds the ${MAX_SRC_SECS}s cap — this source can never render`);
    const ed = edSpec(recipe);
    let budget;
    if (ed) {
      // Editorial Style V1: budget the OUTPUT timeline (re-cut duration).
      const segs = ed.segs.map((s) => ({ s: s.s * probe.dur, e: s.e * probe.dur }))
        .filter((s) => s.e - s.s > 0.2);
      const outDur = segs.reduce((t, s) => t + (s.e - s.s), 0) || probe.dur;
      budget = planEncode({ durationSec: outDur });
      if (!budget.ok)
        throw permanentError('PERMANENT_SIZE_BUDGET',
          `budget cannot fit: ${budget.reason} — refusing rather than lowering quality`);
      console.log(`[budget] ${job.jobId} ${budget.reason}`);
    } else {
      budget = planEncode({ durationSec: probe.dur });
      if (!budget.ok)
        throw permanentError('PERMANENT_SIZE_BUDGET',
          `budget cannot fit: ${budget.reason} — refusing rather than lowering quality`);
      console.log(`[budget] ${job.jobId} ${budget.reason}`);
    }
    const innerMask = PATH.join(tmp, `${job.jobId}_mask.png`);
    if (!ed) buildMask(geo.innerW, geo.innerH, geo.r, innerMask);
    // Watermark (owner's saved settings, snapshotted in this job's recipe). A
    // text watermark needs the font + a text file; a logo watermark is fetched
    // from the archive/owner chat by its file_id and probed for dimensions.
    let wm = wmSpec(recipe);
    const wmTmp = [];
    if (wm) {
      if (wm.kind === 'text') {
        const font = await ensureWmFont();
        if (!font) {
          console.warn(`[wm] ${job.jobId}: font unavailable — rendering WITHOUT the text watermark`);
          wm = null;
        } else {
          // The filter references the font/text by BASENAME and ffmpeg runs with
          // cwd = tmp: a Windows drive colon (`C:`) is an option separator in a
          // filtergraph string, so an absolute path would break drawtext.
          const fontTmp = PATH.join(tmp, `${job.jobId}_font.ttf`);
          FS.copyFileSync(font, fontTmp);
          const textPath = PATH.join(tmp, `${job.jobId}_wm.txt`);
          FS.writeFileSync(textPath, wm.text, 'utf8');
          wm = { ...wm, fontPath: PATH.basename(fontTmp), textPath: PATH.basename(textPath) };
          wmTmp.push(fontTmp, textPath);
        }
      } else {
        const logoPath = PATH.join(tmp, `${job.jobId}_wm_${wm.logoFileId.slice(-8)}.png`);
        try {
          await downloadSource(wm.logoFileId, logoPath, job.jobId);
          wm = { ...wm, logoPath };
          wmTmp.push(logoPath);
        } catch (e) {
          console.warn(`[wm] ${job.jobId}: logo download failed (${String(e.message || e).slice(0, 120)}) — rendering WITHOUT the logo`);
          wm = null;
        }
      }
    }
    // 3) render. Editorial Style V1 (full-bleed + masthead cards via libass)
    // or the owner's rounded-frame profile. The child process is spawned so we
    // can abort it if the heartbeat flags a lease loss: a superseded instance
    // must not finish+upload a job a newer instance already owns (two
    // completes racing on one row).
    let renderOnce;
    if (ed) {
      const edFonts = await ensureEdFonts();
      if (!edFonts) throw new Error('editorial fonts unavailable — cannot render the card text');
      // ASS fontsdir is named by basename with cwd=tmp (Windows colon rule):
      // copy the four Vazirmatn TTFs into a per-job fonts dir under tmp.
      const fontsTmp = PATH.join(tmp, `${job.jobId}_edfonts`);
      FS.mkdirSync(fontsTmp, { recursive: true });
      for (const f of Object.keys(ED_FONT_URLS)) FS.copyFileSync(PATH.join(edFonts, f), PATH.join(fontsTmp, f));
      ed.__srcDur = probe.dur;
      renderOnce = (b) => runEditorialAsync(src, ed, out, b, wm, job.jobId, tmp, fontsTmp);
    } else {
      renderOnce = (b) => runFfmpegAsync(src, innerMask, out, geo, b, wm);
    }
    let renderMs = await renderOnce(budget);
    // Size is a hard post-condition, so an overshoot gets ONE corrective pass
    // at a lower bitrate rather than shipping an artifact nobody can download.
    let stat = FS.statSync(out);
    if (stat.size > budget.maxBytes) {
      const bps2 = correctVideoBps(budget.videoBps, stat.size, budget.maxBytes, budget.audioBps);
      // The corrected rate must still clear the quality floor: if meeting the
      // size cap would push the picture below an acceptable standard, we STOP
      // and report rather than shipping a degraded file (owner rule).
      if (bps2 < MIN_VIDEO_BPS || bps2 <= 0)
        throw new Error(`حجم خروجی ${stat.size} B از سقف ${budget.maxBytes} B گذشت و اصلاح آن کیفیت را `
          + 'زیر حد قابلقبول میبرد — رندر متوقف شد، هیچ فایلی آپلود نشد');
      console.log(`[budget] ${job.jobId} overshoot ${stat.size} B > ${budget.maxBytes} B → re-encoding at ${bps2} bps`);
      renderMs += await renderOnce({ videoBps: bps2, audioBps: budget.audioBps });
      stat = FS.statSync(out);
    }
    try { FS.unlinkSync(innerMask); } catch {}
    if (ed) { try { FS.rmSync(PATH.join(tmp, `${job.jobId}_edfonts`), { recursive: true, force: true }); } catch {} }
    for (const f of wmTmp) try { FS.unlinkSync(f); } catch {}
    if (currentJob?._leaseLost) {
      // A later worker instance re-claimed this job while we rendered. Bail
      // out before the stale complete/fail lands on top of the new owner's
      // in-flight work.
      throw new Error('lease lost mid-render — superseded by a newer worker instance');
    }
    // 4) validate the REAL output (rule 9): dimensions must be 1080x1920 and
    // the audio presence must match the recipe. A render whose geometry or
    // audio does not match what the owner configured is a BLOCK, never a
    // silent pass — publishing an unverified file is the fallback rule 12 bans.
    stat = FS.statSync(out);
    if (stat.size < 5000) throw new Error(`output too small (${stat.size} B) — render likely failed`);
    const oprobe = probeSource(out);
    if (!oprobe || oprobe.w !== OUT_W || oprobe.h !== OUT_H)
      throw new Error(`خروجی نامعتبر: ${oprobe ? `${oprobe.w}x${oprobe.h}` : 'ابعاد خوانده نشد'} `
        + `— باید ${OUT_W}x${OUT_H} باشد؛ انتشار مسدود شد`);
    if (recipe.keepAudio !== false && probe && probe.audio && !oprobe.audio)
      throw new Error('خروجی صدا ندارد ولی پروفایل ویرایش «حفظ صدا» است — انتشار مسدود شد');
    // Print the real numbers the gate just checked. The artifact is too big for
    // the Bot API getFile cap (20 MB), so this log line is the only first-hand
    // metadata evidence available to the owner for a finished render.
    // Gate 16.3: capture the FULL record here, while the bytes still exist —
    // the temp file is deleted moments later and Telegram's forward object
    // reports duration=0, so nothing downstream can reconstruct this.
    const mediaMeta = describeOutput(out, stat.size, probe, oprobe, geo, recipe);
    console.log(`[verify] ${job.jobId} ${JSON.stringify(mediaMeta)}`);
    const peak = peakRamBytes();
    // 3) upload the result to the archive channel + owner's private chat.
    // The dup-guard marker is the jobId — a crash + re-claim never re-posts
    // a video the previous instance already delivered (mission 2026-10-30 §2).
    const { outMsgId, outFileId } = await uploadToChats(job, out, `ig_ffm_${job.label || job.jobId}.mp4`);
    // 4) free temp files AFTER successful archive registration (spec §4)
    FS.unlinkSync(src); FS.unlinkSync(out);
    const comp = await ffm('complete', {
      jobId: job.jobId, outMsgId, outFileId, renderMs,
      peakRamb: Math.round(peak / 1024), // KB
      meta: mediaMeta,
    });
    // The publish card: the isolate only PREPARES it (the platform api call
    // does not fit the 3 s wall); this host sends it with its own BOT_TOKEN
    // and reports the outcome. Failure never fails the finished job.
    if (comp && comp.card && comp.card.pending) {
      try { await sendCardPlan(comp.card); }
      catch (e) { console.warn(`[card] ${job.jobId} send failed: ${String(e.message || e).slice(0, 140)}`); }
    }
    console.log(`[done] ${job.jobId} renderMs=${renderMs} outMsg=${outMsgId} outFile=${outFileId} peakKB=${Math.round(peak / 1024)}`);
  } catch (e) {
    // Distinguish a crashed-in-flight (ambiguous) from a hard failure.
    // A lease-lost bail is NOT ambiguous: the newer instance owns the job, so
    // report a plain failure (retriable, no retry-count burn beyond the
    // normal path) and let the new instance take over.
    const leaseLost = !!currentJob?._leaseLost;
    const ambiguous = !leaseLost && /heartbeat|connection|ECONN|ETIMEDOUT|fetch/i.test(String(e.message || e));
    // A PERMANENT eligibility failure (the source is horizontal, so the
    // vertical-only policy rejects it) must never be retried: the production
    // incident re-downloaded the same 1276x718 clip 46 times because the
    // missing render looked like "work to do". The class travels with the
    // report, so the backend can park the post permanently.
    const permanent = !leaseLost && !ambiguous && classifyPermanent(e);
    try {
      FS.existsSync(src) && FS.unlinkSync(src);
      FS.existsSync(out) && FS.unlinkSync(out);
    } catch {}
    await ffm('fail', { jobId: job.jobId, error: String(e.message || e).slice(0, 300), ambiguous,
      permanent, permanentCode: permanent ? String(e.code || 'PERMANENT_LEGACY') : null,
      permanentReason: permanent ? String(e.message || e).slice(0, 300) : null });
    console.error(`[fail] ${job.jobId} ${ambiguous ? 'ambiguous' : leaseLost ? 'lease-lost' : permanent ? 'permanent' : 'failed'}: ${e.message}`);
  } finally {
    if (currentJob?._hb) clearInterval(currentJob._hb);
    currentJob = null;
  }
}

// --- IG publish loop as a co-process ----------------------------------------
// Spawns igrunner.py and restarts it if it exits, with a 60s floor between
// attempts so a broken python env cannot spin. Any spawn/exit error is logged
// with the [igrunner] prefix and otherwise ignored: the render loop is the
// priority and must never be affected by the publisher's problems.
let igRunnerChild = null;
let igRunnerNext = 0;
function startIgRunner() {
  // This render-only worker ships no igrunner.py (the Instagram publisher lives
  // in the private bot repo), so spawning it just logs a Python error every
  // 60s and burns free-tier CPU. Default OFF; set IG_RUNNER=on only on a host
  // that actually carries the publisher.
  const mode = String(process.env.IG_RUNNER || 'off').toLowerCase();
  if (mode !== 'on') {
    console.log('[igrunner] disabled by default (IG_RUNNER not "on")');
    return;
  }
  const tick = () => {
    if (Date.now() < igRunnerNext) return setTimeout(tick, 5000).unref();
    const script = require('path').join(__dirname, 'igrunner.py');
    let child;
    try {
      child = CP.spawn('python3', [script], {
        cwd: require('path').dirname(__dirname), stdio: ['ignore', 'pipe', 'pipe'],
        env: process.env,
      });
    } catch (e) {
      console.error('[igrunner] spawn failed:', e.message);
      igRunnerNext = Date.now() + 60_000;
      return setTimeout(tick, 5000).unref();
    }
    igRunnerChild = child;
    const pipe = (stream, sink) => stream && stream.on('data', (b) => {
      for (const line of String(b).split('\n')) if (line.trim()) sink(`[igrunner] ${line}`);
    });
    pipe(child.stdout, console.log);
    pipe(child.stderr, console.error);
    child.on('exit', (code, sig) => {
      igRunnerChild = null;
      console.error(`[igrunner] exited code=${code} sig=${sig || '-'} — retry in 60s`);
      igRunnerNext = Date.now() + 60_000;
      setTimeout(tick, 5000).unref();
    });
    child.on('error', (e) => console.error('[igrunner] error:', e.message));
  };
  tick();
}

// --- poster extraction: ONE frame from an existing file (no render) ----------
//
// Posts archived with sendDocument never carry a Telegram video.thumbnail, so
// the poster must be produced locally. This is NOT a render: it fetches the
// existing archived/final file, grabs a single frame with ffmpeg, and uploads
// that frame as a photo. Cost is one small download + one ffmpeg frame.
async function processPoster(job) {
  const { postId, fileId, token } = job;
  const tmp = OS.tmpdir();
  const src = PATH.join(tmp, `poster_src_${postId}.mp4`);
  const out = PATH.join(tmp, `poster_${postId}.jpg`);
  try {
    console.log(`[poster] ${postId}: downloading source…`);
    await downloadSource(fileId, src, 'poster_' + postId);
    // -frames:v 1, at 1s (past any black lead-in), scaled to a poster width.
    await new Promise((resolve, reject) => {
      const args = ['-v', 'error', '-y', '-ss', '1', '-i', src,
        '-frames:v', '1', '-vf', 'scale=540:-2', '-q:v', '4', out];
      const child = CP.spawn(ffmpegPath(), args, { stdio: 'pipe' });
      let err = '';
      child.stderr.on('data', (d) => { err += d; });
      child.on('error', reject);
      child.on('close', (code) => code === 0 ? resolve() : reject(new Error(`poster ffmpeg exit ${code}: ${err.slice(0, 200)}`)));
    });
    const bytes = FS.readFileSync(out);
    if (bytes.length < 1000) throw new Error(`poster too small (${bytes.length} B)`);
    // Claim the send slot right before the ONLY send. A lost lease or a post
    // already filled elsewhere aborts here — no second photo.
    // `lease` (NOT `token`): ffm() spreads body over its own `token: BEARER`,
    // so a field named `token` here would replace the worker bearer and every
    // posterBegin would be rejected as unauthorized.
    const begin = await ffm('posterBegin', { postId, lease: token });
    if (!begin || begin.ok === false) {
      console.log(`[poster] ${postId}: send skipped (${begin && begin.reason || 'no-slot'})`);
      return;
    }
    // PRIVATE ARCHIVE ONLY. The extracted poster must never land in the owner's
    // chat or any public channel; require ARCHIVE_CHAT explicitly.
    const chat = ARCHIVE_CHAT;
    if (!chat) throw new Error('ARCHIVE_CHAT required for poster archive');
    const form = new FormData();
    form.append('chat_id', String(chat));
    form.append('photo', new Blob([bytes], { type: 'image/jpeg' }), `poster_${postId}.jpg`);
    form.append('disable_notification', 'true');
    const res = await fetch('https://api.telegram.org/bot' + BOT_TOKEN + '/sendPhoto', {
      method: 'POST', body: form, signal: AbortSignal.timeout(BOT_API_TIMEOUT_MS),
    });
    const raw = await safeText(res, 'poster.sendPhoto');
    let out1; try { out1 = JSON.parse(raw); } catch { out1 = { ok: false, description: 'HTTP ' + res.status }; }
    if (!out1.ok) throw new Error('sendPhoto: ' + (out1.description || 'unknown'));
    const photos = out1.result.photo || [];
    const thumbFileId = (photos[photos.length - 1] || {}).file_id;
    if (!thumbFileId) throw new Error('sendPhoto returned no file_id');
    // The extracted image lives ONLY in the PRIVATE ARCHIVE chat above — never
    // the owner chat, never a public channel.
    await ffm('posterComplete', { postId, thumbFileId });
    console.log(`[poster] ${postId}: saved file_id, msg ${out1.result.message_id}, ${bytes.length} B`);
  } catch (e) {
    console.error(`[poster] ${postId} failed: ${e.message}`);
    try { await ffm('posterFail', { postId, error: String(e.message || e).slice(0, 200) }); } catch {}
  } finally {
    try { FS.existsSync(src) && FS.unlinkSync(src); } catch {}
    try { FS.existsSync(out) && FS.unlinkSync(out); } catch {}
  }
}

// --- main loop: claim → process → wait a beat → repeat -----------------------
// Idle pacing: exponential backoff IDLE_BACKOFF_S (30→300s), reset on a
// successful claim. No idle heartbeats (see the backoff block above).
async function main() {
  // The bearer is either this host's own WORKER_TOKEN (the P4 registry route)
  // or the legacy global FFM_TOKEN. Requiring FFM_TOKEN by name would make a
  // host registered via «تنظیمات → سرورهای پردازش» — which sets only
  // WORKER_ID + WORKER_TOKEN — exit at boot even though it holds a valid
  // credential. Gate on the actual bearer.
  //
  // In GATEWAY mode (no BOT_TOKEN, manage credential set) the bot token and
  // archive chat live on the SERVER, not here — the zero-touch host needs
  // neither.
  if (!BEARER) {
    console.error('WORKER_TOKEN (or FFM_TOKEN) required. Exiting.');
    process.exit(2);
  }
  if (!USE_GATEWAY && (!BOT_TOKEN || !ARCHIVE_CHAT)) {
    console.error('Legacy mode needs BOT_TOKEN + ARCHIVE_CHAT (or set TG_MGR_TOKEN+TG_APP_ID for gateway mode). Exiting.');
    process.exit(2);
  }
  // The manage API is the live ingress (tgcloud.ai 401s external POSTs).
  // TG_BASE is kept only for the rare case where the platform later opens
  // external ingress. When neither TG_BASE nor TG_MGR_TOKEN is set, exit.
  if (!TG_BASE && !MGR_TOKEN) {
    console.error('Set TG_BASE or TG_MGR_TOKEN+TG_APP_ID to reach worker_ffm. Exiting.');
    process.exit(2);
  }
  // The manage API is the live ingress (tgcloud.ai 401s external POSTs).
  // TG_BASE is kept only for the rare case where the platform later opens
  // external ingress. When neither TG_BASE nor TG_MGR_TOKEN is set, exit.
  if (!TG_BASE && !MGR_TOKEN) {
    console.error('Set TG_BASE or TG_MGR_TOKEN+TG_APP_ID to reach worker_ffm. Exiting.');
    process.exit(2);
  }
  if (!FS.existsSync(MASK_PNG)) buildMask();
  // Kick off the resume-aware ffmpeg bootstrap in the background (non-blocking).
  // The claim loop below gates on it: the worker stays alive during the ~150MB
  // first download (heartbeats / recovery keep working) and only claims a job
  // once an ffmpeg binary is actually runnable.
  startFfmpegBootstrap();
  // Boot-time poster-queue repair: a 'sending' item left by a crashed instance
  // must be parked as failed for the owner, never auto-resent (a resend would
  // duplicate the photo). Best-effort; a failure here never blocks renders.
  ffm('posterRecover', {}).then((r) => { if (r && r.recovered) console.log(`[poster] recovered ${r.recovered} stuck send(s) → failed`); })
    .catch((e) => console.warn('[poster] recover skipped:', e.message));
  // IG publish loop as a co-process. The FadeHost runtime starts only this
  // Node entrypoint, and `python3 fadehost_worker/igrunner.py` in a start
  // command would replace the render worker. The FFmpeg path above is
  // untouched; this is one detached sibling process with its own log prefix.
  // Disabled by IG_RUNNER=off; crashes here never touch the render loop.
  startIgRunner();
  console.log(`[start] worker up, mgr ${MGR_TOKEN ? MGR_BASE : '(no TG_MGR_TOKEN)'}, fhm ${FHM_TOKEN ? 'ok' : '(no FHM_TOKEN)'}, owner ${OWNER_CHAT || '(none)'}, ffmpeg bootstrap in progress`);
  // Token identity, WITHOUT the secret: which bot this host's BOT_TOKEN is
  // (id + username only). Startup is a good moment for the one identity check
  // a mission or an owner can read off the log.
  if (BOT_TOKEN) botApi('getMe', {}).then((me) => {
    if (me && me.id) console.log(`[bot] identity id=${me.id} @${me.username || '-'}`);
  }).catch((e) => console.warn(`[bot] identity check failed: ${String(e.message || e).slice(0, 120)}`));
  // Backoff state lives OUTSIDE the loop: it was declared inside, so every
  // iteration reset it to 30s and the documented 30→300s ramp never happened —
  // an idle worker polled every 30s forever (2880 manage/run calls a day).
  let idleS = startIdleDelay();
  for (;;) {
    try {
      // Idle: don't block the loop on ffmpeg. No idle heartbeat — the shared
      // manage-API budget is reserved for real claims; liveness is implied by
      // the claim polls themselves (backing off 30→300s while idle/paused).
      if (!(await ensureFfmpeg())) {
        await sleep(idleS * 1000);
        idleS = nextIdleDelay(idleS);
        continue;
      }
      const r = await ffm('claim', {});
      console.log(`[loop] claim: paused=${r.paused} job=${r.job ? r.job.jobId : 'none'} idle=${idleS}s`);
      if (r.blocked) {
        // Registry said no: draining, disabled, or already at capacity. Back
        // off the same way an idle poll does — a blocked host must never spin.
        console.log(`[loop] claim blocked: ${r.blocked}${r.inflight != null ? ` (${r.inflight}/${r.capacity})` : ''}`);
        await sleep(idleS * 1000);
        idleS = nextIdleDelay(idleS);
        continue;
      }
      if (r.paused) {
        // Queue paused: same exponential backoff as idle. Re-polling still
        // detects a resume, just slower; backoff resets when unpaused work
        // actually resumes (a successful claim below).
        await sleep(idleS * 1000);
        idleS = nextIdleDelay(idleS);
        continue;
      }
      if (!r.job) {
        // The claim REPLY already told us whether a poster job
        // is waiting (posterWaiting), so the extra posterClaim manage/run —
        // ~144 KB of module sources each idle poll — only happens when there
        // actually is one. `posterWaiting` absent (old endpoint) → keep the
        // old unconditional probe.
        if (r.posterWaiting !== false) {
          try {
            const pj = await ffm('posterClaim', {});
            console.log(`[poster] claim: ${pj && pj.job ? 'job=' + pj.job.postId : 'none'}`);
            if (pj && pj.job) { await processPoster(pj.job); continue; }
          } catch (e) { console.log('[poster] claim error: ' + (e && e.message)); }
        }
        await sleep(idleS * 1000);
        idleS = nextIdleDelay(idleS);
        continue;
      }
      idleS = startIdleDelay(); // successful claim → normal cadence resumes
      await processJob(r.job);
    } catch (e) {
      console.error('[loop]', e.message);
      // A gateway 429 (from ffm/ffmViaManage/fhm) carries the server-requested,
      // jittered wait — honor it instead of the plain idle interval. Network
      // errors step the backoff too, so a dead endpoint never busy-loops.
      await sleep(e && e.rateLimited ? e.waitMs : idleS * 1000);
      idleS = e && e.rateLimited ? idleS : nextIdleDelay(idleS);
    }
  }
}
const sleep = (ms) => new Promise((res) => setTimeout(res, ms));
// Exported for the offline render-geometry test (test/ffmpeg_geometry.test.mjs).
// The host runs this file as the entrypoint, so the loop still starts there.
module.exports = { geometryFor, assertVertical, classifyPermanent, permanentError, probeSource, buildMask, buildFilterGraph, wmSpec, edSpec, buildEditorialAss, buildShadePng, buildEditorialJob, edCardBottom, OUT_W, OUT_H };
if (require.main === module) main();

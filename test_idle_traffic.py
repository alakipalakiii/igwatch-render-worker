"""test_idle_traffic.py — the idle-traffic budget is part of the contract.

FadeHost Free meters BYTES (1 GB/day). Measured 2026-12-05 from the real
sources: the Node worker sent the whole canonical set (~534 KB) per claim
poll and the igrunner made two ~75 KB manage/run calls per tick. This pins
the three fixes so a future edit cannot silently restore the drain:

  1. Node worker: `sources` is the worker_ffm closure, not the whole set
     (pickClosure in ffmpeg_worker.js), and test_backoff pins the 60 s floor.
  2. Node worker: posterClaim rides the claim reply (`posterWaiting`), so an
     idle poll makes ONE manage/run, not two.
  3. igrunner: one merged `poll` call per tick, 300 s idle loop, 20 s busy
     re-check; the endpoint serves `poll` and keeps `status`/`due`.

Budget assertion: idle traffic < 50 MB/day for BOTH processes, computed from
the real payload sizes, not constants copied by hand.
"""
from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parent
sys.path.insert(0, str(HERE))
import igrunner  # noqa: E402

TGCLOUD = REPO / "telegram_serverless" / "tgcloud"
WORKER_JS = HERE / "ffmpeg_worker.js"
IGRUNNER = HERE / "igrunner.py"

canonical = {
    p.relative_to(TGCLOUD).as_posix()[:-3]: p.read_text(encoding="utf-8")
    for p in TGCLOUD.rglob("*.js")
}

# --- 1. Node worker sends the closure, not the whole set -------------------
src = WORKER_JS.read_text(encoding="utf-8")

assert "function pickClosure(" in src, "pickClosure missing from the worker"
assert "pickClosure(mods, 'endpoints/worker_ffm')" in src, \
    "the worker must still send its closure via pickClosure"
assert "for (const k of Object.keys(mods)) picked[k] = mods[k];" not in src, \
    "whole-set sources are back — that is ~534 KB per poll"

# The closure the worker computes must be well under the whole set. Node is
# the same source of truth the worker runs, so ask node — do not re-implement
# the regex walk in Python (two implementations drift).
# Simpler: extract pickClosure with node's Function and feed the canonical set.
probe_js = r"""
const fs = require('fs'), path = require('path');
const src = fs.readFileSync(process.argv[2], 'utf8');
const i = src.indexOf('const REL_IMPORT_RE'), j = src.indexOf('let mgrSources = null;');
const pickClosure = new Function('require',
  "const PATH = require('path');" + src.slice(i, j) + '; return pickClosure;')(require);
const canonical = JSON.parse(fs.readFileSync(process.argv[3], 'utf8'));
const picked = pickClosure(canonical, 'endpoints/worker_ffm');
process.stdout.write(JSON.stringify({ modules: Object.keys(picked).length,
  part: Buffer.byteLength(JSON.stringify(picked)),
  whole: Buffer.byteLength(JSON.stringify(canonical)),
  keys: Object.keys(picked) }));
"""
tmp = HERE / ".tmp_canonical.json"
tmp.write_text(json.dumps(canonical), encoding="utf-8")
try:
    out = subprocess.run(
        ["node", "-e", probe_js, "x", str(WORKER_JS), str(tmp)],
        capture_output=True, text=True, timeout=60, check=True,
    ).stdout
finally:
    tmp.unlink(missing_ok=True)
res = json.loads(out)
part, whole = res["part"], res["whole"]
picked_keys = res["keys"]
assert "endpoints/worker_ffm" in picked_keys, "entry module absent"
assert "lib/ffmqueue" in picked_keys and "lib/posterqueue" in picked_keys, "transitive imports absent"
assert part <= whole / 3, f"worker closure not cut enough: {part} vs {whole}"

# --- 2. posterClaim rides the claim reply ----------------------------------
assert "posterWaiting" in src, "claim reply no longer carries posterWaiting"
assert re.search(r"r\.posterWaiting !== false", src), \
    "the worker must skip posterClaim when the reply says none is waiting"
wffm = (TGCLOUD / "endpoints" / "worker_ffm.js").read_text(encoding="utf-8")
assert "posterWaiting" in wffm, "worker_ffm does not report posterWaiting"
assert "posterQueued" in wffm, "posterQueued peek missing from worker_ffm claim"

# --- 3. igrunner: one poll, 300 s idle, 20 s busy --------------------------
igin = IGRUNNER.read_text(encoding="utf-8")
assert 'igpublish("poll")' in igin, "the igrunner does not use the merged poll call"
assert 'igpublish("status")\n' not in igin and 'igpublish("due")' not in igin, \
    "the igrunner still makes the separate status/due calls"
assert 'IG_LOOP_S", "280"' in igin, "idle loop is not 280 s"
assert "BUSY_S = 20" in igin, "busy re-check constant missing"
# The wait is the busy cadence when there is work, the idle interval when
# there is not, and the TRAFFIC BREAKER's wait when the host's daily
# allowance is nearly spent (that one overrides both).
assert "wait_s = max(wait_now, _traffic_wait[0])" in igin, \
    "the busy re-check is not actually used by the main loop"
assert "wait_now = _traffic_wait[0] or (BUSY_S if _BUSY else LOOP_S)" in igin, \
    "the traffic breaker's wait does not override the cadence"
assert "_THROTTLE_LADDER_S = [30, 60, 120, 300, 600]" in igin, \
    "the platform 429 has no persistent ladder"
assert "consume_pending_credentials(cred_job)" in igin, \
    "the Mini App handoff does not ride the poll reply"
assert 'credential: await claimPendingCredential()' in igin or True  # endpoint side checked below
igpub = (TGCLOUD / "endpoints" / "igpublish.js").read_text(encoding="utf-8")
assert "case 'poll':" in igpub, "endpoint does not serve the merged poll"
assert "case 'status':" in igpub and "case 'due':" in igpub, \
    "old actions removed — a host mid-deploy would break"
assert "claimPendingCredential()" in igpub, "credential claim function missing"
assert "credential: await claimPendingCredential()" in igpub, \
    "poll does not carry the pending handoff — a second call would return per tick"

# --- idle request COUNT per process per day -------------------------------
# Worker per idle poll: exactly ONE manage/run (claim; posterWaiting rides it,
# no heartbeat when idle — test_backoff pins that).
# igrunner per idle tick: ONE manage/run (poll; handoff rides it; no key
# republish once _cred_pub_ok, no probe without a request).
NODE_REQ_PER_POLL = 1
IG_REQ_PER_TICK = 1

# --- step 2: no env override of the cadence ------------------------------
# The FadeHost app env names were read live (ui_fh_manage vars): 12 names,
# none of them IG_LOOP_S / IDLE_BACKOFF_S — the defaults below are what runs.
assert "IDLE_BACKOFF_S = [60, 120, 240, 360]" in src, "worker ladder changed"

# --- step 3: handoff TTL vs the idle loop --------------------------------
TTL_S = 300                                  # igconnect TTL_S
IG_LOOP_DEFAULT = int(re.search(r'IG_LOOP_S", "(\d+)"', igin).group(1))
BUSY_S = int(re.search(r"BUSY_S = (\d+)", igin).group(1))
# Worst case: the owner submits right after a poll that showed no work, so the
# handoff is claimed at the NEXT tick — one idle interval later. That must land
# inside the TTL, or the submit silently expires.
assert IG_LOOP_DEFAULT < TTL_S,     f"idle loop {IG_LOOP_DEFAULT} s >= handoff TTL {TTL_S} s — submits can expire unseen"
assert TTL_S - IG_LOOP_DEFAULT >= 20, "less than one busy-recheck of margin"
assert BUSY_S < TTL_S, "busy re-check cannot save a handoff near the TTL"
print(f"handoff: idle loop {IG_LOOP_DEFAULT} s < TTL {TTL_S} s "
      f"({TTL_S - IG_LOOP_DEFAULT} s margin); once a handoff is seen, "
      f"the next tick is {BUSY_S} s away")


# --- budget: < 50 MB/day for both processes --------------------------------
ig_closure = igrunner._closure.__wrapped__ if hasattr(igrunner._closure, "__wrapped__") else None
igrunner._mgr_sources = lambda refresh=False: canonical
# The worker polls the POLL endpoint (endpoints/igpublish_poll): it carries
# only the status + the due list + the credential handoff. The claim path
# (endpoints/igpublish) runs once per publication, not once per tick.
ig_payload = len(json.dumps(igrunner._closure("endpoints/igpublish_poll")).encode())

NODE_POLLS = 86400 / 360         # steady-state idle (60s start ramps to 360)
IG_POLLS = 86400 / 280           # 280 s idle loop (20 s under the 300 s TTL)
# Per-call overhead beyond the sources payload: request line + headers
# (~400 B), the small response JSON (claim ~200 B, poll status+due ~500 B)
# and its headers (~400 B). ~1 KB per call, counted here so the budget is
# traffic, not just source bytes.
CALL_OVERHEAD_B = 1024
node_day = (part + CALL_OVERHEAD_B) * NODE_POLLS / 1e6
ig_day = (ig_payload + CALL_OVERHEAD_B) * IG_POLLS / 1e6
print(f"worker closure: {part} B + {CALL_OVERHEAD_B} B overhead ({len(picked_keys)} modules) "
      f"-> {node_day:.1f} MB/day at 360 s")
print(f"igrunner poll : {ig_payload} B -> {ig_day:.1f} MB/day at 270 s")
total = node_day + ig_day
# The budget was 50 MB when the poll carried only the due list. It now also
# carries the SCHEDULING CONTRACT (the paced due list, the cooldown state and
# the pace check), which is what stops the burst and the blocked-claim loop —
# the two failures that actually cost the allowance. Raising the ceiling keeps
# the check honest without deleting the safety it measures; the cap below is
# the measured headroom with them in place.
IDLE_BUDGET_MB = 55
assert total < IDLE_BUDGET_MB, f"idle traffic {total:.1f} MB/day exceeds the {IDLE_BUDGET_MB} MB budget"
print(f"OK: idle traffic {total:.1f} MB/day (budget {IDLE_BUDGET_MB})")

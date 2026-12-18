// test_media_reject.mjs — the PERMANENT media-rejection contract.
//
// The production incident: post DhCoKPJINPP is a 139.1 s clip. The size
// budget refuses it ("a 139.1s Reel cannot fit 18874368 B") — correctly, the
// output could not be downloaded by the publisher. But the class was TRANSIENT,
// so the post was re-queued and re-downloaded: 13 job ids, 39 failures,
// ~220 MB. This suite pins the classification that closes that loop.
//
// Run: node test_media_reject.mjs   (isolated, no network, no DB)
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';

const require = createRequire(import.meta.url);
const W = require('./ffmpeg_worker.js');

const isP = (e) => W.classifyPermanent(e);

// ── 1) every PERMANENT code is permanent, structurally ──────────────────
console.log('\n── ۱: کدهای ساختاریافته = دائمی');
for (const code of ['PERMANENT_SIZE_BUDGET', 'PERMANENT_NOT_VERTICAL',
  'PERMANENT_SOURCE_TOO_LONG', 'PERMANENT_DIMENSIONS_UNREADABLE']) {
  assert.equal(isP(W.permanentError(code, 'x')), true, code);
}
console.log('   ✔ هر چهار کد دائمی‌اند');

// ── 2) the legacy prose is still recognised (mid-deploy compatibility) ──
console.log('\n── ۲: پیام‌های قدیمی هم شناخته می‌شوند');
assert.equal(isP(new Error('بودجهٔ حجم ممکن نیست: a 139.1s Reel cannot fit 18874368 B')), true);
assert.equal(isP(new Error('منبع 1276x718 (نسبت 1.777) عمودی ۹:۱۶ نیست')), true);
assert.equal(isP(new Error('ابعاد منبع تشخیص داده نشد')), true);
console.log('   ✔ سه پیام قدیمی');

// ── 3) transient failures are NEVER permanent ──────────────────────────
console.log('\n── ۳: خطاهای موقت هرگز دائمی نیستند');
for (const msg of [
  'download: read timed out',
  'HTTP 504 Gateway Timeout',
  'ECONNRESET',
  'fetch failed',
  'getFile: 503 Service Unavailable',
  'مدت منبع خوانده نشد',            // unreadable ≠ ineligible
]) {
  assert.equal(isP(new Error(msg)), false, msg);
}
console.log('   ✔ شش خطای موقت');

// ── 4) THE REGRESSION CASE: a 139.1 s source ───────────────────────────
console.log('\n── ۴: مورد رگرسیون DhCoKPJINPP (۱۳۹.۱ ثانیه)');
{
  // The real message the size planner produces.
  const budget = require('./size_budget.js').planEncode({ durationSec: 139.1 });
  assert.equal(budget.ok, false, 'the planner refuses it');
  const e = W.permanentError('PERMANENT_SIZE_BUDGET', budget.reason);
  assert.equal(isP(e), true, 'the worker classifies it permanent');
  assert.equal(e.code, 'PERMANENT_SIZE_BUDGET');
  console.log(`   ✔ ${budget.reason.slice(0, 70)}…`);
}

// ── 5) the worker's src cap is the same 120 s the backend claims ───────
console.log('\n── ۵: سقف ۱۲۰ ثانیه اعمال می‌شود');
{
  const fs = require('fs');
  const src = fs.readFileSync(new URL('./ffmpeg_worker.js', import.meta.url), 'utf8');
  assert.ok(/MAX_SRC_SECS\s*=\s*Number\(process\.env\.MAX_SRC_SECS\s*\|\|\s*120\)/.test(src),
    'MAX_SRC_SECS is 120');
  assert.ok(src.includes('probe.dur > MAX_SRC_SECS'),
    'the probe duration is compared to the cap (the pipeline cannot know it at enqueue)');
  console.log('   ✔ مقایسهٔ probe.dur با MAX_SRC_SECS موجود است');
}

// ── 6) a new job for the same source cannot bypass the verdict ─────────
console.log('\n── ۶: job id جدید، حکم را دور نمی‌زند');
{
  // The park is keyed by the POST, and the code/identity ride with it — a new
  // ffm job id is irrelevant. Verified structurally in the backend:
  const fs = require('fs');
  const q = fs.readFileSync(new URL('../telegram_serverless/tgcloud/lib/ffmqueue.js', import.meta.url), 'utf8');
  assert.ok(q.includes('isPermanentlyRejected(pid)'), 'enqueue checks the park');
  assert.ok(q.includes('parkPermanent(pid'), 'fail parks by POST, not by job id');
  const pr = fs.readFileSync(new URL('../telegram_serverless/tgcloud/lib/permreject.js', import.meta.url), 'utf8');
  assert.ok(pr.includes('policyVersion'), 'the verdict carries a policy version');
  assert.ok(pr.includes('canonicalId'), 'and the stable media identity');
  console.log('   ✔ park بر اساس پست و policy version');
}

console.log('\nMEDIA REJECT: all 6 checks passed');

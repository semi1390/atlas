// independence.js — Stage 1.4: is the repeat-buyer signal REAL or an artifact?
//
// Two checks, both on local data (free):
//
// (A) TEMPORAL OUT-OF-SAMPLE. Circularity risk: a wallet becomes a "repeat buyer" using
//     the same tokens we measure pumps on. Fix: define repeat-buyers using only the
//     FIRST half of tokens (by time), then measure their pump-prediction on the SECOND
//     half they did NOT help define. If lift survives -> real. If it vanishes -> artifact.
//     (This is a mini preview of the Stage 4 freeze-and-forward-test.)
//
// (B) EFFECTIVE SAMPLE SIZE. The 509 "has-repeat-buyer" tokens rest on how many distinct
//     wallets? If a few wallets dominate, effective evidence << token count. Report it.
//
//   WAREHOUSE_DIR=. node independence.js
//
// Needs cases.parquet to carry a timestamp. cases.js stores seconds_to_peak but not the
// entry time, so we re-derive token order from the swaps directly here.

const fs = require('fs');
const path = require('path');
const parquet = require('parquetjs-lite');

const WAREHOUSE_DIR = process.env.WAREHOUSE_DIR || '.';
const CASES = path.join(WAREHOUSE_DIR, 'cases', 'cases.parquet');
const SWAPS_DIR = path.join(WAREHOUSE_DIR, 'swaps');
const MIN_TOKENS_DEF = 3;   // repeat-buyer threshold within the TRAIN half (lower, since half the data)

function listParts(dir){const o=[];if(!fs.existsSync(dir))return o;(function w(x){for(const e of fs.readdirSync(x,{withFileTypes:true})){const p=path.join(x,e.name);e.isDirectory()?w(p):p.endsWith('.parquet')&&o.push(p);}})(dir);return o;}

async function loadCases() {
  const r = await parquet.ParquetReader.openFile(CASES);
  const c = r.getCursor(); const rows = []; let rec;
  while ((rec = await c.next())) rows.push({
    mint: rec.mint, buyers: (rec.first_buyers||'').split(',').filter(Boolean),
    hit3: !!rec.hit_3x,
  });
  await r.close(); return rows;
}

// first swap timestamp per token, to order tokens in time
async function firstSeen() {
  const seen = new Map();
  for (const p of listParts(SWAPS_DIR)) {
    const r = await parquet.ParquetReader.openFile(p);
    const c = r.getCursor(); let rec;
    while ((rec = await c.next())) {
      const t = Number(rec.block_ts) || 0;
      const cur = seen.get(rec.mint);
      if (cur == null || t < cur) seen.set(rec.mint, t);
    }
    await r.close();
  }
  return seen;
}

function r3(cases){ return cases.length ? 100*cases.filter(c=>c.hit3).length/cases.length : 0; }

(async () => {
  const cases = await loadCases();
  const seen = await firstSeen();
  for (const c of cases) c.t = seen.get(c.mint) || 0;
  cases.sort((a,b)=>a.t-b.t);

  const mid = Math.floor(cases.length/2);
  const train = cases.slice(0, mid);     // earlier tokens: DEFINE repeat-buyers here
  const test  = cases.slice(mid);        // later tokens: MEASURE prediction here

  // define repeat-buyers using ONLY train
  const wtcTrain = new Map();
  for (const c of train) for (const b of c.buyers) wtcTrain.set(b, (wtcTrain.get(b)||0)+1);
  const repeatBuyers = new Set([...wtcTrain.entries()].filter(([,n])=>n>=MIN_TOKENS_DEF).map(([w])=>w));

  const baseTest = r3(test);
  const hasRep = c => c.buyers.some(b => repeatBuyers.has(b));
  const testHas = test.filter(hasRep);
  const testNo  = test.filter(c=>!hasRep(c));

  console.log('=== 1.4 (A) TEMPORAL OUT-OF-SAMPLE TEST (notional +3x) ===');
  console.log(`tokens: ${cases.length}  (train=${train.length} earlier, test=${test.length} later)`);
  console.log(`repeat-buyers defined on TRAIN only: ${repeatBuyers.size}`);
  console.log('');
  console.log(`  TEST baseline (+3x, all later tokens):     ${baseTest.toFixed(1)}%  n=${test.length}`);
  console.log(`  TEST with repeat-buyer early:              ${r3(testHas).toFixed(1)}%  n=${testHas.length}  lift ${(baseTest?r3(testHas)/baseTest:0).toFixed(2)}x`);
  console.log(`  TEST without repeat-buyer early:           ${r3(testNo).toFixed(1)}%  n=${testNo.length}  lift ${(baseTest?r3(testNo)/baseTest:0).toFixed(2)}x`);
  console.log('');
  console.log('  READ: lift > ~1.2 on TEST => signal survives out-of-sample (real candidate).');
  console.log('        lift ~ 1.0 on TEST => it was circularity/artifact (the in-sample 1.34x was fake).');

  // (B) effective sample size for the in-sample "has repeat buyer" group
  const wtcAll = new Map();
  for (const c of cases) for (const b of c.buyers) wtcAll.set(b,(wtcAll.get(b)||0)+1);
  const repAll = new Set([...wtcAll.entries()].filter(([,n])=>n>=5).map(([w])=>w));
  const hasRepAll = cases.filter(c=>c.buyers.some(b=>repAll.has(b)));
  // how many distinct repeat-buyers actually carry these tokens, and top wallet's share
  const carriers = new Map();
  for (const c of hasRepAll) for (const b of c.buyers) if (repAll.has(b)) carriers.set(b,(carriers.get(b)||0)+1);
  const sorted = [...carriers.entries()].sort((a,b)=>b[1]-a[1]);
  const topShare = sorted.length ? 100*sorted[0][1]/hasRepAll.length : 0;

  console.log('\n=== 1.4 (B) EFFECTIVE SAMPLE SIZE ===');
  console.log(`  "has repeat-buyer" tokens: ${hasRepAll.length}`);
  console.log(`  distinct repeat-buyers carrying them: ${carriers.size}`);
  console.log(`  top wallet appears in ${sorted[0]?sorted[0][1]:0} of them (${topShare.toFixed(0)}% of the group)`);
  console.log(`  => the ${hasRepAll.length} tokens are NOT ${hasRepAll.length} independent draws; effective N is closer to the number of distinct actors.`);
  console.log('\nCAVEAT: still notional. Realizable-liquidity check (1.3) only worth doing if (A) survives.');
})().catch(e => { console.error('independence error:', e.message); process.exit(1); });
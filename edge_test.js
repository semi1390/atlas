// edge_test.js — Stage 1.2: does an early "repeat buyer" predict a pump?
//
// Reads cases/cases.parquet (built by cases.js). A "repeat buyer" = a wallet that
// appears in the first-30 buyers of at least MIN_TOKENS different tokens. We split
// tokens into "had >=1 repeat buyer early" vs "did not", and compare notional +2x/+3x
// rates. Lift = group rate / base rate.
//
// Guardrails baked in:
//   * Rates are NOTIONAL (paper) — an upper bound, not realizable. Stated in output.
//   * One wallet (BwWK17) dominates, so we run the test THREE ways: full repeat-buyer
//     group, that wallet alone, and the group EXCLUDING it — because if the "edge" is
//     just one bot present everywhere, that's not an edge, it's a tautology.
//   * We report how many tokens each group rests on (independent-evidence sanity).
//
//   WAREHOUSE_DIR=. node edge_test.js

const fs = require('fs');
const path = require('path');
const parquet = require('parquetjs-lite');

const WAREHOUSE_DIR = process.env.WAREHOUSE_DIR || '.';
const CASES = path.join(WAREHOUSE_DIR, 'cases', 'cases.parquet');
const MIN_TOKENS = 5;   // wallet must be early in >=5 tokens to count as "repeat buyer"

async function loadCases() {
  const r = await parquet.ParquetReader.openFile(CASES);
  const c = r.getCursor(); const rows = []; let rec;
  while ((rec = await c.next())) {
    rows.push({
      mint: rec.mint,
      buyers: (rec.first_buyers || '').split(',').filter(Boolean),
      hit2: !!rec.hit_2x, hit3: !!rec.hit_3x,
      mult: Number(rec.max_multiple),
    });
  }
  await r.close();
  return rows;
}

function rate(cases, pred) {
  const sub = cases.filter(pred);
  if (!sub.length) return { n: 0, r2: 0, r3: 0 };
  const h2 = sub.filter(c => c.hit2).length;
  const h3 = sub.filter(c => c.hit3).length;
  return { n: sub.length, r2: 100 * h2 / sub.length, r3: 100 * h3 / sub.length };
}

function line(label, s, base) {
  const lift3 = base.r3 ? (s.r3 / base.r3) : 0;
  console.log(
    `  ${label.padEnd(34)} n=${String(s.n).padStart(4)}  ` +
    `+2x ${s.r2.toFixed(1).padStart(5)}%  +3x ${s.r3.toFixed(1).padStart(5)}%  ` +
    `lift(3x) ${lift3.toFixed(2)}x`);
}

(async () => {
  if (!fs.existsSync(CASES)) { console.log('run cases.js first'); return; }
  const cases = await loadCases();

  // count how many tokens each wallet is an early-buyer in
  const wtc = new Map();
  for (const c of cases) for (const b of c.buyers) wtc.set(b, (wtc.get(b) || 0) + 1);
  const repeatBuyers = new Set([...wtc.entries()].filter(([, n]) => n >= MIN_TOKENS).map(([w]) => w));
  const topWallet = [...wtc.entries()].sort((a, b) => b[1] - a[1])[0]; // BwWK17 expected
  const TOP = topWallet ? topWallet[0] : null;

  const base = rate(cases, () => true);

  console.log('=== STAGE 1.2 — repeat-early-buyer edge test (NOTIONAL rates) ===');
  console.log(`total analyzable tokens: ${cases.length}`);
  console.log(`repeat buyers (early in >=${MIN_TOKENS} tokens): ${repeatBuyers.size}`);
  console.log(`most active early wallet: ${TOP ? TOP.slice(0,12)+'.. ('+topWallet[1]+' tokens)' : 'n/a'}`);
  console.log('');
  line('BASELINE (all tokens)', base, base);
  console.log('  ---');

  // 1) tokens with ANY repeat buyer early
  const hasRepeat = c => c.buyers.some(b => repeatBuyers.has(b));
  line('has ANY repeat-buyer early', rate(cases, hasRepeat), base);
  line('has NO repeat-buyer early',  rate(cases, c => !hasRepeat(c)), base);
  console.log('  ---');

  // 2) the dominant wallet alone
  if (TOP) {
    const hasTop = c => c.buyers.includes(TOP);
    line(`${TOP.slice(0,8)}.. present early`, rate(cases, hasTop), base);
    line(`${TOP.slice(0,8)}.. absent`,        rate(cases, c => !hasTop(c)), base);
    console.log('  ---');
    // 3) repeat buyers EXCLUDING the dominant wallet — is there signal beyond one bot?
    const hasRepeatExTop = c => c.buyers.some(b => b !== TOP && repeatBuyers.has(b));
    line('repeat-buyer (excl. top) early', rate(cases, hasRepeatExTop), base);
  }

  console.log('\nreading guide:');
  console.log('  lift(3x) > 1.0  => that group pumped MORE than the average token (candidate signal)');
  console.log('  lift(3x) ~ 1.0  => no edge; the wallet is just present everywhere (tautology)');
  console.log('  lift(3x) < 1.0  => "follow smart wallets" is NEGATIVE here (also a valid result)');
  console.log('\nCAVEATS: rates are NOTIONAL (paper, inflated by fake prints) — realizable check pending.');
  console.log('         these are DISCOVERY numbers — any signal must be FROZEN and forward-tested (Stage 4).');
})().catch(e => { console.error('edge_test error:', e.message); process.exit(1); });
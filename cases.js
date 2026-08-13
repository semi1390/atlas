// cases.js — reconstruct per-token "cases" from decoded swaps (locked-plan step 1-2).
//
// For each token: order its swaps in time, take the first-buy price as the entry
// reference, find the peak price AFTER entry, and label whether a NOTIONAL +2x / +3x
// move existed. Also capture the first-30-buyer behavior window for later pattern work.
//
// IMPORTANT (honesty): this is NOTIONAL price only. It answers "did a profitable move
// exist on paper?" — the ceiling of opportunity. It does NOT yet check realizable exit
// against pool liquidity (that needs raw_tx reserves, left on Railway). So base rates
// here are an UPPER BOUND on tradeable opportunity, not the tradeable number itself.
//
//   WAREHOUSE_DIR=. node cases.js
//
// Writes cases/cases.parquet (one row per token) and prints base rates + samples.

const fs = require('fs');
const path = require('path');
const parquet = require('parquetjs-lite');

const WAREHOUSE_DIR = process.env.WAREHOUSE_DIR || '.';
const SWAPS_GLOB_DIR = path.join(WAREHOUSE_DIR, 'swaps');
const FIRST_N_BUYERS = 30;
const MIN_SWAPS = 5;         // ignore tokens with too few trades to say anything
const THRESHOLDS = [2, 3];   // notional multiples to test

function listParts(dir) {
  const out = [];
  if (!fs.existsSync(dir)) return out;
  (function walk(d) { for (const e of fs.readdirSync(d, { withFileTypes: true })) {
    const p = path.join(d, e.name); e.isDirectory() ? walk(p) : p.endsWith('.parquet') && out.push(p);
  }})(dir);
  return out;
}

async function loadSwaps() {
  const parts = listParts(SWAPS_GLOB_DIR);
  const byMint = new Map();  // mint -> array of swap rows
  for (const p of parts) {
    const r = await parquet.ParquetReader.openFile(p);
    const c = r.getCursor(); let rec;
    while ((rec = await c.next())) {
      const price = rec.price_sol == null ? null : Number(rec.price_sol);
      const row = {
        mint: rec.mint, side: rec.side, trader: rec.trader,
        block_ts: Number(rec.block_ts) || 0, price,
        lamports: rec.trade_lamports == null ? null : Number(rec.trade_lamports),
      };
      if (!byMint.has(row.mint)) byMint.set(row.mint, []);
      byMint.get(row.mint).push(row);
    }
    await r.close();
  }
  return byMint;
}

function buildCase(mint, swaps) {
  swaps.sort((a, b) => a.block_ts - b.block_ts);
  const priced = swaps.filter(s => s.price != null && s.price > 0);
  if (priced.length < MIN_SWAPS) return null;

  const entry = priced[0];                       // first priced trade = entry reference
  const entryPrice = entry.price;
  const entryTs = entry.block_ts;

  // peak price AFTER entry
  let peak = entryPrice, peakTs = entryTs;
  for (const s of priced) {
    if (s.block_ts >= entryTs && s.price > peak) { peak = s.price; peakTs = s.block_ts; }
  }
  const maxMultiple = peak / entryPrice;

  // first-30 distinct BUYERS (behavior window) — order of first buy
  const buyers = [];
  const seenBuyer = new Set();
  for (const s of swaps) {
    if (s.side !== 'BUY') continue;
    if (seenBuyer.has(s.trader)) continue;
    seenBuyer.add(s.trader);
    buyers.push(s.trader);
    if (buyers.length >= FIRST_N_BUYERS) break;
  }

  const labels = {};
  for (const t of THRESHOLDS) labels[`hit_${t}x`] = maxMultiple >= t;

  return {
    mint,
    n_swaps: swaps.length,
    n_priced: priced.length,
    n_buyers_captured: buyers.length,
    distinct_traders: new Set(swaps.map(s => s.trader)).size,
    entry_price: entryPrice,
    peak_price: peak,
    max_multiple: maxMultiple,
    seconds_to_peak: peakTs - entryTs,
    first_buyers: buyers.join(','),          // stored for later pattern work
    ...labels,
  };
}

(async () => {
  console.log('loading swaps...');
  const byMint = await loadSwaps();
  console.log(`tokens seen: ${byMint.size}`);

  const cases = [];
  for (const [mint, swaps] of byMint) {
    const c = buildCase(mint, swaps);
    if (c) cases.push(c);
  }
  console.log(`tokens with >=${MIN_SWAPS} priced swaps (analyzable): ${cases.length}`);

  // base rates
  console.log('\n=== BASE RATES (NOTIONAL — upper bound, not realizable) ===');
  for (const t of THRESHOLDS) {
    const hits = cases.filter(c => c[`hit_${t}x`]).length;
    const pct = cases.length ? (100 * hits / cases.length) : 0;
    console.log(`  reached +${t}x from entry: ${hits}/${cases.length}  (${pct.toFixed(1)}%)`);
  }

  // dependence check: how concentrated is early-buyer activity across tokens?
  const buyerTokenCount = new Map();
  for (const c of cases) for (const b of c.first_buyers.split(',')) {
    if (b) buyerTokenCount.set(b, (buyerTokenCount.get(b) || 0) + 1);
  }
  const repeatBuyers = [...buyerTokenCount.entries()].filter(([, n]) => n >= 5)
    .sort((a, b) => b[1] - a[1]);
  console.log(`\n=== EARLY-BUYER CONCENTRATION (dependence check) ===`);
  console.log(`  distinct early-buyers across analyzable tokens: ${buyerTokenCount.size}`);
  console.log(`  early-buyers appearing in >=5 tokens: ${repeatBuyers.length}`);
  repeatBuyers.slice(0, 8).forEach(([w, n]) => console.log(`    ${w.slice(0, 12)}..  in ${n} tokens' first-30`));

  // sample winners
  const winners = cases.filter(c => c.hit_3x).sort((a, b) => b.max_multiple - a.max_multiple);
  console.log(`\n=== SAMPLE +3x TOKENS (top by multiple) ===`);
  winners.slice(0, 8).forEach(c => console.log(
    `  ${c.mint.slice(0, 12)}..  ${c.max_multiple.toFixed(1)}x  ` +
    `in ${c.seconds_to_peak}s  swaps=${c.n_swaps} traders=${c.distinct_traders}`));

  // write cases parquet
  const SCHEMA = new parquet.ParquetSchema({
    mint:{type:'UTF8'}, n_swaps:{type:'INT64'}, n_priced:{type:'INT64'},
    n_buyers_captured:{type:'INT64'}, distinct_traders:{type:'INT64'},
    entry_price:{type:'DOUBLE'}, peak_price:{type:'DOUBLE'}, max_multiple:{type:'DOUBLE'},
    seconds_to_peak:{type:'INT64'}, first_buyers:{type:'UTF8'},
    hit_2x:{type:'BOOLEAN'}, hit_3x:{type:'BOOLEAN'},
  });
  const outDir = path.join(WAREHOUSE_DIR, 'cases');
  fs.mkdirSync(outDir, { recursive: true });
  const w = await parquet.ParquetWriter.openFile(SCHEMA, path.join(outDir, 'cases.parquet'));
  for (const c of cases) await w.appendRow(c);
  await w.close();
  console.log(`\nwrote ${cases.length} cases -> cases/cases.parquet`);
  console.log('NOTE: base rates are NOTIONAL (paper) — realizable-exit check needs raw_tx liquidity, pending.');
})().catch(e => { console.error('cases error:', e.message, e.stack); process.exit(1); });
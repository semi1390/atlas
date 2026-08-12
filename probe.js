// probe.js — dump the FULL balance movement for one confirmed Buy and one Sell so we
// can verify the amount/price math before writing the decoder. Read-only.
//
//   node probe.js
//
// For each picked tx it prints, per account: the SOL delta (post-pre lamports) and any
// token balance deltas (by mint/owner). A "buy" should show the trader's SOL going down
// and a non-SOL token going up; a "sell" the reverse. That's what the decoder keys on.

const fs = require('fs');
const path = require('path');
const parquet = require('parquetjs-lite');

const WAREHOUSE_DIR = process.env.WAREHOUSE_DIR || './warehouse';
const RAW_DIR = path.join(WAREHOUSE_DIR, 'raw_tx');
const WSOL = 'So11111111111111111111111111111111111111112';

function listParts(dir) {
  const out = [];
  if (!fs.existsSync(dir)) return out;
  (function walk(d) { for (const e of fs.readdirSync(d, { withFileTypes: true })) {
    const p = path.join(d, e.name); e.isDirectory() ? walk(p) : p.endsWith('.parquet') && out.push(p);
  }})(dir);
  return out;
}

function classifyByLog(logs) {
  // find the pump.fun/pumpswap trade instruction word (ignoring router wrappers)
  for (const l of logs) {
    const m = l.match(/Instruction:\s*(Buy|Sell)\w*/);
    if (m) return m[1].startsWith('Buy') ? 'BUY' : 'SELL';
  }
  return null;
}

function tokenDeltas(meta) {
  // map "owner|mint" -> {mint, owner, pre, post} using ui amounts (raw integer strings)
  const idx = new Map();
  const key = (b) => `${b.owner}|${b.mint}`;
  for (const b of (meta.preTokenBalances || [])) {
    idx.set(key(b), { mint: b.mint, owner: b.owner, pre: BigInt(b.uiTokenAmount.amount), post: 0n, dec: b.uiTokenAmount.decimals });
  }
  for (const b of (meta.postTokenBalances || [])) {
    const k = key(b);
    const e = idx.get(k) || { mint: b.mint, owner: b.owner, pre: 0n, post: 0n, dec: b.uiTokenAmount.decimals };
    e.post = BigInt(b.uiTokenAmount.amount); idx.set(k, e);
  }
  return [...idx.values()].map(e => ({ ...e, delta: e.post - e.pre })).filter(e => e.delta !== 0n);
}

(async () => {
  const parts = listParts(RAW_DIR);
  if (!parts.length) { console.log('no raw_tx yet'); return; }
  const picks = { BUY: null, SELL: null };

  outer:
  for (const p of parts) {
    const r = await parquet.ParquetReader.openFile(p); const c = r.getCursor(); let rec;
    while ((rec = await c.next())) {
      if (rec.program !== 'pumpfun') continue;         // pump.fun bonding-curve trade
      const raw = JSON.parse(rec.raw_json);
      const cls = classifyByLog(raw?.meta?.logMessages || []);
      if (cls && !picks[cls]) picks[cls] = { rec, raw };
      if (picks.BUY && picks.SELL) { await r.close(); break outer; }
    }
    await r.close();
  }

  for (const [cls, hit] of Object.entries(picks)) {
    if (!hit) { console.log(`\n(no ${cls} found in pumpfun sample yet)`); continue; }
    const { rec, raw } = hit; const meta = raw.meta || {};
    const keys = raw?.transaction?.message?.accountKeys || [];
    const acctName = (k) => typeof k === 'string' ? k : (k.pubkey || JSON.stringify(k));

    console.log(`\n\n========== ${cls}  sig=${(rec.sig||'').slice(0,24)}... ==========`);

    // SOL deltas (lamports) — signer is usually account index 0
    const pre = meta.preBalances || [], post = meta.postBalances || [];
    console.log('SOL deltas (lamports, post-pre) for first 6 accounts:');
    for (let i = 0; i < Math.min(6, pre.length); i++) {
      const d = (post[i] ?? 0) - (pre[i] ?? 0);
      if (d !== 0) console.log(`   acct[${i}] ${acctName(keys[i]).slice(0,20)}  ${d > 0 ? '+' : ''}${d}`);
    }

    // token deltas
    console.log('token deltas (raw integer, by owner|mint):');
    for (const t of tokenDeltas(meta)) {
      const isWsol = t.mint === WSOL;
      console.log(`   ${t.owner.slice(0,16)}  ${isWsol ? 'WSOL' : t.mint.slice(0,16)}  ${t.delta > 0n ? '+' : ''}${t.delta}  (dec ${t.dec})`);
    }
  }
  console.log('');
})().catch(e => { console.error('probe error:', e.message); process.exit(1); });
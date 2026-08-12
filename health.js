// health.js — Atlas Stage 0.6 health-check.
// Reads the raw_tx Parquet and prints a plain status: is capture alive, how much,
// and how stale. Run it anytime in a second terminal — it does NOT touch the
// running collector. Safe to run while capture is live.
//
//   node health.js
//
// The number that matters is "last tx: N sec ago". If that keeps growing every time
// you run this, capture has stalled (laptop slept, socket died, quota hit).

const fs = require('fs');
const path = require('path');
const parquet = require('parquetjs-lite');

const WAREHOUSE_DIR = process.env.WAREHOUSE_DIR || './warehouse';
const RAW_DIR = path.join(WAREHOUSE_DIR, 'raw_tx');

function listParquet(dir) {
  const out = [];
  if (!fs.existsSync(dir)) return out;
  (function walk(d) {
    for (const e of fs.readdirSync(d, { withFileTypes: true })) {
      const p = path.join(d, e.name);
      if (e.isDirectory()) walk(p);
      else if (p.endsWith('.parquet')) out.push(p); // ignore .tmp on purpose
    }
  })(dir);
  return out;
}

(async () => {
  const parts = listParquet(RAW_DIR);
  console.log('\n=== Atlas health ===');
  console.log('warehouse:', path.resolve(WAREHOUSE_DIR));

  if (parts.length === 0) {
    console.log('STATUS: NO DATA YET — is collector.js running?\n');
    return;
  }

  let total = 0;
  let latestBlockTs = 0;              // newest on-chain block time seen
  const perProgram = new Map();
  const perDay = new Map();

  for (const p of parts) {
    const day = (p.match(/dt=([\d-]+)/) || [])[1] || 'unknown';
    perDay.set(day, (perDay.get(day) || 0) + 1); // count files per day (cheap)
    const reader = await parquet.ParquetReader.openFile(p);
    const cursor = reader.getCursor();
    let rec;
    while ((rec = await cursor.next())) {
      total++;
      const prog = rec.program || '?';
      perProgram.set(prog, (perProgram.get(prog) || 0) + 1);
      const bt = Number(rec.block_ts) || 0;
      if (bt > latestBlockTs) latestBlockTs = bt;
    }
    await reader.close();
  }

  const nowSec = Math.floor(Date.now() / 1000);
  const staleSec = latestBlockTs ? nowSec - latestBlockTs : null;

  console.log('part files:', parts.length);
  console.log('total tx captured:', total);
  console.log('by program:', Object.fromEntries(perProgram));
  console.log('files by day:', Object.fromEntries([...perDay].sort()));

  if (staleSec === null) {
    console.log('last tx: unknown (no block_ts)');
  } else {
    const flag = staleSec <= 120 ? 'LIVE ✅'
               : staleSec <= 600 ? 'SLOW ⚠️  (nothing new in a few min)'
               : 'STALLED ❌ (capture likely stopped)';
    console.log(`last tx: ${staleSec} sec ago  ->  ${flag}`);
  }
  console.log('');
})().catch((e) => { console.error('health-check error:', e.message); process.exit(1); });
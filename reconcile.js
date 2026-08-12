// reconcile.js — Stage 0.5a completeness backfill (runs INSIDE the collector).
//
// logsSubscribe is best-effort and drops tx under load. This periodically walks
// getSignaturesForAddress over each program, finds signatures we DON'T already have,
// and backfills them. It shares the collector's `seen` set and capture path, so it
// never double-writes. Every sweep is wrapped in try/catch: if reconcile fails, it
// logs and retries next cycle — live capture is NEVER affected.
//
// It only looks back a bounded window (recent gaps are what logsSubscribe misses),
// so work per sweep is capped regardless of how much history exists.

const fs = require('fs');
const path = require('path');
const parquet = require('parquetjs-lite');

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// Load recently-captured signatures from disk into the shared `seen` set at startup,
// so a fresh process (after a redeploy) doesn't re-fetch tx already on the volume.
async function loadRecentSigs(warehouseDir, seen, lookbackDays = 2) {
  const rawDir = path.join(warehouseDir, 'raw_tx');
  if (!fs.existsSync(rawDir)) return 0;
  const cutoff = new Date(Date.now() - lookbackDays * 86400e3).toISOString().slice(0, 10);
  let loaded = 0;
  const dtDirs = fs.readdirSync(rawDir).filter((d) => d.startsWith('dt=') && d.slice(3) >= cutoff);
  for (const d of dtDirs) {
    const dir = path.join(rawDir, d);
    for (const f of fs.readdirSync(dir)) {
      if (!f.endsWith('.parquet')) continue;
      try {
        const r = await parquet.ParquetReader.openFile(path.join(dir, f));
        const c = r.getCursor(); let rec;
        while ((rec = await c.next())) { if (rec.sig) { seen.add(rec.sig); loaded++; } }
        await r.close();
      } catch (e) { /* skip unreadable/partial file */ }
    }
  }
  return loaded;
}

async function getSignatures(rpcUrl, address, before) {
  const body = { jsonrpc: '2.0', id: 1, method: 'getSignaturesForAddress',
    params: [address, { limit: 1000, commitment: 'confirmed', ...(before ? { before } : {}) }] };
  for (let a = 0; a < 4; a++) {
    try {
      const res = await fetch(rpcUrl, { method: 'POST',
        headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });
      if (res.status === 429) { await sleep(500 * (a + 1)); continue; }
      const j = await res.json();
      return j.result || [];
    } catch { await sleep(400 * (a + 1)); }
  }
  return [];
}

// capture(program, sig) must: fetch full tx, store it, mark seen, return true if written.
function startReconciler({ warehouseDir, rpcUrl, programs, seen, capture,
                           intervalMs = 300000, lookbackMs = 1800000, maxPages = 20 }) {
  let running = false;

  async function sweep() {
    if (running) return;              // never overlap sweeps
    running = true;
    let backfilled = 0, checked = 0;
    try {
      const cutoffTime = Math.floor((Date.now() - lookbackMs) / 1000);
      for (const [name, addr] of Object.entries(programs)) {
        let before, done = false, pages = 0;
        while (!done && pages < maxPages) {
          pages++;
          const sigs = await getSignatures(rpcUrl, addr, before);
          if (!sigs.length) break;
          for (const s of sigs) {
            checked++;
            // sigs are newest-first; once past the window, everything older is too -> stop
            if (s.blockTime && s.blockTime < cutoffTime) { done = true; break; }
            if (s.err) continue;
            if (seen.has(s.signature)) continue;
            const ok = await capture(name, s.signature);   // fetch + store + mark seen
            if (ok) backfilled++;
          }
          before = sigs[sigs.length - 1].signature;
          if (done) break;
        }
      }
      if (backfilled > 0) console.log(`[reconcile] backfilled ${backfilled} missed tx (checked ${checked})`);
    } catch (e) {
      console.warn('[reconcile] sweep error (capture unaffected):', e.message);
    } finally {
      running = false;
    }
  }

  setTimeout(sweep, 60000);           // first sweep 1 min after boot
  setInterval(sweep, intervalMs);     // then every intervalMs
  console.log(`[reconcile] enabled: every ${intervalMs / 1000}s, lookback ${lookbackMs / 60000}min`);
}

module.exports = { startReconciler, loadRecentSigs };
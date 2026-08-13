// collector.js — Stage-0 raw collector (Helius -> append-only Parquet), Node.js.
//
// Its ONE job: never lose a transaction touching the pump.fun / PumpSwap programs.
// It captures the RAW transaction (store raw, parse late). Decoding amounts/prices/
// launches/migrations is a SEPARATE pass (parse.js) run over this captured data,
// fixable without ever missing forward data.
//
// Run on Railway as a worker with a mounted Volume:
//   WAREHOUSE_DIR=/data/warehouse   (a persistent Railway Volume — NOT ephemeral disk!)
//   HELIUS_API_KEY=...
//
// Completeness: logsSubscribe is low-latency but best-effort and can drop under load.
// The guarantee is reconcile.js (next step): periodically walk getSignaturesForAddress
// per program to backfill misses. Ship capture now; add the reconciler this week.

const WebSocket = require('ws');
const { ParquetBatchWriter, RAW_TX_SCHEMA } = require('./writer');
const { startReconciler, loadRecentSigs } = require('./reconcile');

const HELIUS_API_KEY = process.env.HELIUS_API_KEY;
if (!HELIUS_API_KEY) { console.error('HELIUS_API_KEY not set'); process.exit(1); }
const WAREHOUSE_DIR = process.env.WAREHOUSE_DIR || './warehouse';
const WS_URL  = `wss://mainnet.helius-rpc.com/?api-key=${HELIUS_API_KEY}`;
const RPC_URL = `https://mainnet.helius-rpc.com/?api-key=${HELIUS_API_KEY}`;

// logsSubscribe allows exactly ONE address per subscription, so one sub per program.
const PROGRAMS = {
  pumpfun:  '6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P',
  pumpswap: 'pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA',
};
const PROGRAM_NAMES = Object.keys(PROGRAMS);

const writer = new ParquetBatchWriter(WAREHOUSE_DIR, 'raw_tx', RAW_TX_SCHEMA,
  { flushRows: 500, flushMs: 10000 });

const seen = new Set();            // de-dupe signatures within a run
const subToProgram = new Map();    // subscription id -> program name

async function fetchRawTx(sig) {
  const body = { jsonrpc: '2.0', id: 1, method: 'getTransaction',
    params: [sig, { maxSupportedTransactionVersion: 0, encoding: 'jsonParsed',
                    commitment: 'confirmed' }] };
  for (let attempt = 0; attempt < 4; attempt++) {
    try {
      const res = await fetch(RPC_URL, { method: 'POST',
        headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });
      if (res.status === 429) { await sleep(500 * (attempt + 1)); continue; } // backoff
      const json = await res.json();
      return json.result || null;
    } catch { await sleep(400 * (attempt + 1)); }
  }
  return null;
}

function store(program, sig, raw) {
  const blockTs = raw.blockTime ?? null;
  const ts = blockTs ?? Math.floor(Date.now() / 1000);
  const dt = new Date(ts * 1000).toISOString().slice(0, 10);
  return writer.add({
    _dt: dt,
    sig,
    slot: raw.slot ?? null,
    block_ts: blockTs,
    program,
    ingested_at: new Date().toISOString(),
    raw_json: JSON.stringify(raw),   // full payload, untouched
  });
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// QUOTA SAVER: the logsNotification already carries the program logs for free.
// Only spend a getTransaction call if the logs show a real event we care about
// (Buy/Sell/Create/Initialize/migrate). This skips the ~60% setup/fee/routing noise
// that the decoder would discard anyway — stretching the Helius key much further.
const KEEP_RE = /Instruction:\s*(Buy|Sell|Create|Initialize|InitializeMint2|Migrat|Graduat)/i;
let sawCount = 0, keptCount = 0;   // for periodic efficiency logging
function logsLookInteresting(logs) {
  if (!Array.isArray(logs)) return true;  // no logs -> don't risk missing it, fetch
  for (const l of logs) if (KEEP_RE.test(l)) return true;
  return false;
}

// Shared capture path used by BOTH the live stream and the reconciler.
// De-dupes on `seen`, fetches the full tx, stores it. Returns true if written.
async function captureSig(program, sig) {
  if (seen.has(sig)) return false;
  seen.add(sig);
  const raw = await fetchRawTx(sig);
  if (!raw) { seen.delete(sig); return false; }  // allow a later retry if fetch failed
  await store(program, sig, raw);
  return true;
}

function connect() {
  const ws = new WebSocket(WS_URL, { maxPayload: 0 });

  ws.on('open', () => {
    PROGRAM_NAMES.forEach((name, i) => {
      ws.send(JSON.stringify({ jsonrpc: '2.0', id: i + 1, method: 'logsSubscribe',
        params: [{ mentions: [PROGRAMS[name]] }, { commitment: 'confirmed' }] }));
    });
    console.log(`[${new Date().toISOString()}] subscribed to ${PROGRAM_NAMES}`);
  });

  ws.on('message', async (data) => {
    let m; try { m = JSON.parse(data); } catch { return; }
    // map subscription id -> program from the ack replies
    if (typeof m.result === 'number' && m.id) { subToProgram.set(m.result, PROGRAM_NAMES[m.id - 1]); return; }
    if (m.method !== 'logsNotification') return;
    const program = subToProgram.get(m.params.subscription) || '?';
    const val = m.params.result.value;
    if (val.err) return;                 // skip failed tx
    sawCount++;
    // QUOTA SAVER: prefilter on the free logs — only fetch if it looks like a real event
    if (!logsLookInteresting(val.logs)) return;
    keptCount++;
    if (keptCount % 200 === 0) {
      const pct = sawCount ? (100 * keptCount / sawCount).toFixed(0) : '?';
      console.log(`[filter] saw ${sawCount}, fetched ${keptCount} (${pct}%) — skipped ${sawCount - keptCount} noise tx for free`);
    }
    await captureSig(program, val.signature);
  });

  ws.on('close', () => { console.warn('socket closed; reconnecting in 3s');
    writer.flush().finally(() => setTimeout(connect, 3000)); });
  ws.on('error', (e) => { console.warn('socket error:', e.message); ws.close(); });
}

// flush on shutdown so nothing buffered is lost
for (const sig of ['SIGINT', 'SIGTERM']) {
  process.on(sig, () => writer.flush().finally(() => process.exit(0)));
}

// Boot: preload recently-captured sigs so a fresh process doesn't re-fetch what's
// already on the volume, then start live capture + the guarded reconcile loop.
(async () => {
  const loaded = await loadRecentSigs(WAREHOUSE_DIR, seen).catch(() => 0);
  if (loaded) console.log(`[boot] preloaded ${loaded} recent sigs from disk (dedup)`);
  connect();
  startReconciler({
    warehouseDir: WAREHOUSE_DIR, rpcUrl: RPC_URL, programs: PROGRAMS,
    seen, capture: captureSig,
    intervalMs: 15 * 60 * 1000,  // sweep every 15 min (quota-saver: was 5)
    lookbackMs: 20 * 60 * 1000,  // cover the last 20 min of gaps
  });
})();
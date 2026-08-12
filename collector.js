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
    const sig = val.signature;
    if (seen.has(sig)) return;
    seen.add(sig);
    if (seen.size > 5_000_000) seen.clear();
    const raw = await fetchRawTx(sig);
    if (raw) await store(program, sig, raw);
  });

  ws.on('close', () => { console.warn('socket closed; reconnecting in 3s');
    writer.flush().finally(() => setTimeout(connect, 3000)); });
  ws.on('error', (e) => { console.warn('socket error:', e.message); ws.close(); });
}

// flush on shutdown so nothing buffered is lost
for (const sig of ['SIGINT', 'SIGTERM']) {
  process.on(sig, () => writer.flush().finally(() => process.exit(0)));
}

connect();

// inspect.js — look at REAL captured transactions so we build the decoder against
// reality, not assumptions. Prints the decode-relevant skeleton of a few raw_tx
// records per program. Read-only; safe to run while the collector is live.
//
//   node inspect.js
//
// Paste its output back and the decoder gets written against exactly this shape.

const fs = require('fs');
const path = require('path');
const parquet = require('parquetjs-lite');

const WAREHOUSE_DIR = process.env.WAREHOUSE_DIR || './warehouse';
const RAW_DIR = path.join(WAREHOUSE_DIR, 'raw_tx');
const PER_PROGRAM = 2; // how many example tx to show per program

function listParts(dir) {
  const out = [];
  if (!fs.existsSync(dir)) return out;
  (function walk(d) {
    for (const e of fs.readdirSync(d, { withFileTypes: true })) {
      const p = path.join(d, e.name);
      if (e.isDirectory()) walk(p);
      else if (p.endsWith('.parquet')) out.push(p);
    }
  })(dir);
  return out;
}

function summarizeInstruction(ix) {
  // jsonParsed instructions may be {program, programId, parsed:{type,info}} or
  // {programId, accounts, data} for un-parseable custom programs.
  if (ix.parsed && ix.parsed.type) return `${ix.program || ''}:${ix.parsed.type}`;
  if (ix.program) return `${ix.program}(parsed)`;
  return `raw(${(ix.programId || '?').slice(0, 6)}..)`;
}

(async () => {
  const parts = listParts(RAW_DIR);
  if (parts.length === 0) { console.log('no raw_tx yet — start collector.js first'); return; }

  const picked = { pumpfun: [], pumpswap: [] };
  const programFreq = new Map(); // top-level programIds seen, across everything

  outer:
  for (const p of parts) {
    const reader = await parquet.ParquetReader.openFile(p);
    const cursor = reader.getCursor(); let rec;
    while ((rec = await cursor.next())) {
      const prog = rec.program;
      if (!picked[prog]) continue;
      if (picked[prog].length < PER_PROGRAM) picked[prog].push(rec);
      if (picked.pumpfun.length >= PER_PROGRAM && picked.pumpswap.length >= PER_PROGRAM) {
        await reader.close(); break outer;
      }
    }
    await reader.close();
  }

  for (const [prog, recs] of Object.entries(picked)) {
    console.log(`\n\n################## ${prog.toUpperCase()} — ${recs.length} example(s) ##################`);
    recs.forEach((rec, n) => {
      const raw = JSON.parse(rec.raw_json);
      const msg = raw?.transaction?.message || {};
      const meta = raw?.meta || {};
      const ixs = msg.instructions || [];
      const inner = meta.innerInstructions || [];
      const preTB = meta.preTokenBalances || [];
      const postTB = meta.postTokenBalances || [];

      console.log(`\n----- ${prog} #${n + 1}  sig=${(rec.sig || '').slice(0, 20)}...  slot=${rec.slot} -----`);

      console.log('logMessages:');
      (meta.logMessages || []).slice(0, 14).forEach((l) => console.log('   ', l.slice(0, 120)));

      console.log('top-level instructions (' + ixs.length + '):');
      ixs.forEach((ix) => console.log('   ', summarizeInstruction(ix)));

      console.log('inner instruction groups:', inner.length,
        '| total inner:', inner.reduce((a, g) => a + (g.instructions || []).length, 0));

      console.log(`token balances: pre=${preTB.length} post=${postTB.length}`);
      if (postTB.length) {
        const t = postTB[0];
        console.log('   example postTokenBalance:', JSON.stringify({
          mint: t.mint, owner: t.owner,
          amount: t.uiTokenAmount && t.uiTokenAmount.amount,
          decimals: t.uiTokenAmount && t.uiTokenAmount.decimals,
        }));
      }
      console.log('SOL balance arrays: pre=' + (meta.preBalances || []).length,
        'post=' + (meta.postBalances || []).length,
        '| accountKeys=' + (msg.accountKeys ? msg.accountKeys.length : 0));

      // record top-level programIds for the frequency table
      ixs.forEach((ix) => {
        const id = ix.programId || (ix.program ? `parsed:${ix.program}` : '?');
        programFreq.set(id, (programFreq.get(id) || 0) + 1);
      });
    });
  }

  console.log('\n\n################## top-level programIds seen (in samples) ##################');
  [...programFreq.entries()].sort((a, b) => b[1] - a[1])
    .forEach(([id, c]) => console.log(`   ${c}x  ${id}`));
  console.log('');
})().catch((e) => { console.error('inspect error:', e.message); process.exit(1); });
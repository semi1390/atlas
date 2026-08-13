// pnl.js — Stage 1.2b: do the repeat early-buyers actually MAKE MONEY?
//
// Notional "price hit 3x" is a mirage — it doesn't mean anyone could sell. This measures
// REALIZED money: for each (wallet, token), sum SOL spent on buys vs SOL received on sells,
// using actual trade_lamports from the swaps. A wallet that bought and never sold is
// bag-HOLDING (unrealized) — we never count that as a win.
//
// Then: compare realized outcomes of "repeat early-buyers" vs everyone else.
//
//   WAREHOUSE_DIR=. node pnl.js

const fs = require('fs');
const path = require('path');
const parquet = require('parquetjs-lite');

const WAREHOUSE_DIR = process.env.WAREHOUSE_DIR || '.';
const SWAPS_DIR = path.join(WAREHOUSE_DIR, 'swaps');
const CASES = path.join(WAREHOUSE_DIR, 'cases', 'cases.parquet');
const MIN_TOKENS = 5;      // repeat-buyer threshold
const LAMPORTS = 1e9;

function listParts(dir){const o=[];if(!fs.existsSync(dir))return o;(function w(x){for(const e of fs.readdirSync(x,{withFileTypes:true})){const p=path.join(x,e.name);e.isDirectory()?w(p):p.endsWith('.parquet')&&o.push(p);}})(dir);return o;}

(async () => {
  // 1) build per-(wallet,token) ledger: sol_in (from sells), sol_out (to buys), token qty net
  const ledger = new Map(); // key wallet|mint -> {out, in, boughtTok, soldTok}
  const key = (w,m)=>w+'|'+m;
  for (const p of listParts(SWAPS_DIR)) {
    const r = await parquet.ParquetReader.openFile(p);
    const c = r.getCursor(); let rec;
    while ((rec = await c.next())) {
      const lam = rec.trade_lamports==null?0:Number(rec.trade_lamports);
      const tok = Number(rec.token_amount)||0;
      const k = key(rec.trader, rec.mint);
      let e = ledger.get(k);
      if (!e) { e = {out:0,in:0,boughtTok:0,soldTok:0}; ledger.set(k,e); }
      if (rec.side==='BUY') { e.out += lam; e.boughtTok += tok; }
      else { e.in += lam; e.soldTok += tok; }
    }
    await r.close();
  }

  // 2) repeat early-buyers, from cases
  const rcur = await parquet.ParquetReader.openFile(CASES);
  const cc = rcur.getCursor(); let cr; const wtc = new Map(); const caseBuyers = new Map();
  while ((cr = await cc.next())) {
    const buyers = (cr.first_buyers||'').split(',').filter(Boolean);
    caseBuyers.set(cr.mint, buyers);
    for (const b of buyers) wtc.set(b,(wtc.get(b)||0)+1);
  }
  await rcur.close();
  const repeatBuyers = new Set([...wtc.entries()].filter(([,n])=>n>=MIN_TOKENS).map(([w])=>w));

  // 3) classify each (wallet,token) position and tally
  // realized ratio = in/out (>1 profit). "still holding" if sold much less than bought.
  function summarize(filterFn) {
    let positions=0, realizedProfit=0, realizedLoss=0, holding=0;
    let totOut=0, totIn=0, grossWinLam=0, grossLossLam=0;
    for (const [k,e] of ledger) {
      const [w,m] = k.split('|');
      if (!filterFn(w,m)) continue;
      if (e.out<=0) continue;               // no buy = skip (e.g. only ever received)
      positions++;
      totOut+=e.out; totIn+=e.in;
      const soldFrac = e.boughtTok>0 ? e.soldTok/e.boughtTok : 0;
      if (soldFrac < 0.5) { holding++; continue; }   // still holding most -> unrealized, don't score
      const net = e.in - e.out;
      if (net>0){ realizedProfit++; grossWinLam+=net; } else { realizedLoss++; grossLossLam+=(-net); }
    }
    const scored = realizedProfit+realizedLoss;
    return { positions, holding, scored,
      winRate: scored? 100*realizedProfit/scored : 0,
      netSol: (totIn-totOut)/LAMPORTS,
      grossWinSol: grossWinLam/LAMPORTS, grossLossSol: grossLossLam/LAMPORTS };
  }

  const all   = summarize(()=>true);
  const rep   = summarize((w)=>repeatBuyers.has(w));
  const nonrep = summarize((w)=>!repeatBuyers.has(w));

  const show = (label,s)=>{
    console.log(`  ${label.padEnd(24)} positions=${String(s.positions).padStart(6)}  holding=${String(s.holding).padStart(6)}  scored=${String(s.scored).padStart(6)}`);
    console.log(`  ${''.padEnd(24)} realized win-rate=${s.winRate.toFixed(1)}%   net=${s.netSol.toFixed(1)} SOL   (won ${s.grossWinSol.toFixed(0)} / lost ${s.grossLossSol.toFixed(0)})`);
  };

  console.log('=== 1.2b REALIZED PnL (actual SOL in vs out; "holding" = sold <50% of buy, unscored) ===');
  console.log(`repeat early-buyers (>=${MIN_TOKENS} tokens): ${repeatBuyers.size}`);
  console.log('');
  show('ALL wallets', all);
  console.log('  ---');
  show('REPEAT early-buyers', rep);
  console.log('  ---');
  show('everyone else', nonrep);
  console.log('\nreading:');
  console.log('  win-rate = share of SOLD-OUT positions that netted positive SOL.');
  console.log('  net SOL  = total realized profit/loss for the group across all their tokens.');
  console.log('  If REPEAT buyers show higher win-rate AND positive net while others bleed => real edge.');
  console.log('  If repeat buyers ALSO net negative => the pump does not convert to their profit either.');
  console.log('\nCAVEATS: prices/lamports are best-effort from decode; "holding" positions are unresolved');
  console.log('         (capture ended mid-life). Still the most REAL money view we have — no notional peaks.');
})().catch(e => { console.error('pnl error:', e.message); process.exit(1); });
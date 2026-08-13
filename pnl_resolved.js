// pnl_resolved.js — 1.2b refined: only FULLY-RESOLVED positions (sold >=90% of what was
// bought), so we're not polluted by the 94% still-holding. For those, compute the realized
// return multiple (sol_in / sol_out) per position and compare repeat-buyers vs others on
// win-rate, median multiple, and profit factor.

const fs = require('fs');
const path = require('path');
const parquet = require('parquetjs-lite');

const WAREHOUSE_DIR = process.env.WAREHOUSE_DIR || '.';
const SWAPS_DIR = path.join(WAREHOUSE_DIR, 'swaps');
const CASES = path.join(WAREHOUSE_DIR, 'cases', 'cases.parquet');
const MIN_TOKENS = 5;
const RESOLVED_FRAC = 0.9;   // sold >=90% of tokens bought = position closed

function listParts(dir){const o=[];if(!fs.existsSync(dir))return o;(function w(x){for(const e of fs.readdirSync(x,{withFileTypes:true})){const p=path.join(x,e.name);e.isDirectory()?w(p):p.endsWith('.parquet')&&o.push(p);}})(dir);return o;}
function median(a){if(!a.length)return 0;const s=[...a].sort((x,y)=>x-y);const m=s.length>>1;return s.length%2?s[m]:(s[m-1]+s[m])/2;}

(async () => {
  const ledger = new Map();
  const key=(w,m)=>w+'|'+m;
  for (const p of listParts(SWAPS_DIR)) {
    const r=await parquet.ParquetReader.openFile(p); const c=r.getCursor(); let rec;
    while ((rec=await c.next())) {
      const lam=rec.trade_lamports==null?0:Number(rec.trade_lamports);
      const tok=Number(rec.token_amount)||0;
      const k=key(rec.trader,rec.mint);
      let e=ledger.get(k); if(!e){e={out:0,in:0,bt:0,st:0};ledger.set(k,e);}
      if(rec.side==='BUY'){e.out+=lam;e.bt+=tok;} else {e.in+=lam;e.st+=tok;}
    }
    await r.close();
  }

  const rc=await parquet.ParquetReader.openFile(CASES); const cc=rc.getCursor(); let cr; const wtc=new Map();
  while((cr=await cc.next())) for(const b of (cr.first_buyers||'').split(',').filter(Boolean)) wtc.set(b,(wtc.get(b)||0)+1);
  await rc.close();
  const repeat=new Set([...wtc.entries()].filter(([,n])=>n>=MIN_TOKENS).map(([w])=>w));

  function analyze(pred){
    const mults=[]; let wins=0, grossWin=0, grossLoss=0;
    for(const [k,e] of ledger){
      const [w]=k.split('|');
      if(!pred(w)) continue;
      if(e.out<=0||e.bt<=0) continue;
      if(e.st/e.bt < RESOLVED_FRAC) continue;         // not resolved
      const mult=e.in/e.out;                           // realized return multiple
      mults.push(mult);
      const net=e.in-e.out;
      if(net>0){wins++;grossWin+=net;} else grossLoss+=(-net);
    }
    const n=mults.length;
    return { n, winRate: n?100*wins/n:0, median: median(mults),
      profitFactor: grossLoss>0? grossWin/grossLoss : (grossWin>0?Infinity:0) };
  }

  const rep=analyze(w=>repeat.has(w));
  const non=analyze(w=>!repeat.has(w));
  const all=analyze(()=>true);

  const show=(l,s)=>console.log(`  ${l.padEnd(22)} resolved=${String(s.n).padStart(5)}  win-rate=${s.winRate.toFixed(1)}%  median-return=${s.median.toFixed(2)}x  profit-factor=${(s.profitFactor===Infinity?'inf':s.profitFactor.toFixed(2))}`);

  console.log('=== RESOLVED-ONLY PnL (positions that sold >=90% of tokens bought) ===');
  console.log(`repeat early-buyers: ${repeat.size}`);
  console.log('');
  show('ALL', all); console.log('  ---');
  show('REPEAT early-buyers', rep);
  show('everyone else', non);
  console.log('\nreading:');
  console.log('  median-return >1.0 = typical closed position was profitable.');
  console.log('  profit-factor = total won / total lost (>1 = group net profitable on closed trades).');
  console.log('  If REPEAT clearly beats others on median-return AND profit-factor => realized edge survives.');
  console.log('  If they match => notional signal does NOT convert to a realized-money edge (honest null).');
  console.log('\nCAVEAT: even resolved positions use best-effort decoded lamports; small samples are noisy.');
})().catch(e=>{console.error('pnl_resolved error:',e.message);process.exit(1);});
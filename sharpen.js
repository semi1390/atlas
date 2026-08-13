// sharpen.js — refine the notional signal into a PRECISE, frozen hypothesis.
//
// Blunt signal was "has >=1 repeat early-buyer" (1.4x lift OOS). Here we test sharper
// variants, all with the same honest temporal train/test split (define on earlier tokens,
// measure on later). We report OOS +3x lift for each, so you can freeze the strongest.
//
// Features tested (all computed from local cases + swap timing):
//   - number of repeat early-buyers present (1 vs 2+ vs 3+)
//   - buying velocity: how fast the first 30 buys arrive (tight burst vs spread out)
//   - early-buyer concentration: few big early buys vs many small
//
//   WAREHOUSE_DIR=. node sharpen.js

const fs=require('fs'); const path=require('path'); const parquet=require('parquetjs-lite');
const WAREHOUSE_DIR=process.env.WAREHOUSE_DIR||'.';
const CASES=path.join(WAREHOUSE_DIR,'cases','cases.parquet');
const SWAPS_DIR=path.join(WAREHOUSE_DIR,'swaps');
const DEF_MIN=3;   // repeat-buyer defined on TRAIN, >=3 tokens

function listParts(dir){const o=[];if(!fs.existsSync(dir))return o;(function w(x){for(const e of fs.readdirSync(x,{withFileTypes:true})){const p=path.join(x,e.name);e.isDirectory()?w(p):p.endsWith('.parquet')&&o.push(p);}})(dir);return o;}

(async()=>{
  // load cases
  const rc=await parquet.ParquetReader.openFile(CASES); const cc=rc.getCursor(); let cr; const cases=[];
  while((cr=await cc.next())) cases.push({mint:cr.mint,buyers:(cr.first_buyers||'').split(',').filter(Boolean),hit3:!!cr.hit_3x});
  await rc.close();

  // per-token: first swap time, and timing/size of the first 30 BUYS (for velocity + concentration)
  const firstTs=new Map(); const earlyBuys=new Map(); // mint -> [{ts,lam}]
  for(const p of listParts(SWAPS_DIR)){
    const r=await parquet.ParquetReader.openFile(p); const c=r.getCursor(); let rec;
    while((rec=await c.next())){
      const t=Number(rec.block_ts)||0;
      if(!firstTs.has(rec.mint)||t<firstTs.get(rec.mint)) firstTs.set(rec.mint,t);
      if(rec.side==='BUY'){ if(!earlyBuys.has(rec.mint)) earlyBuys.set(rec.mint,[]); earlyBuys.get(rec.mint).push({ts:t,lam:Number(rec.trade_lamports)||0}); }
    }
    await r.close();
  }
  for(const c of cases){
    c.t=firstTs.get(c.mint)||0;
    const b=(earlyBuys.get(c.mint)||[]).sort((x,y)=>x.ts-y.ts).slice(0,30);
    // velocity: seconds for first 30 buys (smaller = faster burst)
    c.burstSec = b.length>=2 ? (b[b.length-1].ts-b[0].ts) : 999999;
    // concentration: share of early SOL from the single biggest early buy
    const tot=b.reduce((s,x)=>s+x.lam,0); const mx=b.reduce((m,x)=>Math.max(m,x.lam),0);
    c.topBuyShare = tot>0? mx/tot : 0;
  }

  cases.sort((a,b)=>a.t-b.t);
  const mid=cases.length>>1; const train=cases.slice(0,mid), test=cases.slice(mid);
  const wtc=new Map(); for(const c of train) for(const b of c.buyers) wtc.set(b,(wtc.get(b)||0)+1);
  const repeat=new Set([...wtc.entries()].filter(([,n])=>n>=DEF_MIN).map(([w])=>w));
  const nRep=c=>c.buyers.filter(b=>repeat.has(b)).length;

  const base=100*test.filter(c=>c.hit3).length/test.length;
  const r3=sub=>sub.length?100*sub.filter(c=>c.hit3).length/sub.length:0;
  const row=(label,sub)=>{const r=r3(sub);console.log(`  ${label.padEnd(34)} n=${String(sub.length).padStart(4)}  +3x ${r.toFixed(1).padStart(5)}%  lift ${(base?r/base:0).toFixed(2)}x`);};

  console.log('=== SIGNAL SHARPENING (OOS test set, notional +3x) ===');
  console.log(`test baseline +3x: ${base.toFixed(1)}%  (n=${test.length})`);
  console.log('');
  console.log('-- by NUMBER of repeat early-buyers --');
  row('>=1 repeat buyer',  test.filter(c=>nRep(c)>=1));
  row('>=2 repeat buyers', test.filter(c=>nRep(c)>=2));
  row('>=3 repeat buyers', test.filter(c=>nRep(c)>=3));
  console.log('-- by BUYING VELOCITY (first 30 buys) --');
  row('fast burst (<=60s)', test.filter(c=>c.burstSec<=60));
  row('slow (>300s)',       test.filter(c=>c.burstSec>300));
  console.log('-- by EARLY-BUYER CONCENTRATION --');
  row('top buy >50% of early SOL', test.filter(c=>c.topBuyShare>0.5));
  row('spread (<25%)',             test.filter(c=>c.topBuyShare<0.25));
  console.log('-- COMBINED (strongest single hypothesis candidate) --');
  row('>=2 repeat AND fast burst', test.filter(c=>nRep(c)>=2 && c.burstSec<=60));

  console.log('\nread: pick the variant with the highest lift AND a usable n. That becomes the');
  console.log('      FROZEN hypothesis to forward-test on the next fresh capture (Stage 4).');
  console.log('CAVEAT: still notional; still discovery. Freezing != validation.');
})().catch(e=>{console.error('sharpen error:',e.message);process.exit(1);});
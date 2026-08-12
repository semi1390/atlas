// parse.js — decode raw_tx (facts) into typed swaps / launches / migrations (facts).
// Rules locked from real captured data:
//   * A swap = one non-WSOL mint moving equal-and-opposite between two owners.
//   * The LOG says Buy vs Sell (any variant); the TOKEN MOVEMENT says who's who:
//       BUY  -> trader = token gainer,  pool = token loser  (pool receives SOL)
//       SELL -> trader = token loser,   pool = token gainer (trader receives SOL)
//   * Amount = |token delta| (stored raw, as string, no precision loss).
//   * Trade SOL (best-effort) = native lamport gain of the SOL-receiving side.
//   * Account 0's SOL delta is ignored (it's the fee, not the trade).
// Re-runnable over raw anytime; a fix is just re-run. Raw is never touched.

const fs = require('fs');
const path = require('path');
const parquet = require('parquetjs-lite');
const { ParquetBatchWriter } = require('./writer');

const WAREHOUSE_DIR = process.env.WAREHOUSE_DIR || './warehouse';
const RAW_DIR = path.join(WAREHOUSE_DIR, 'raw_tx');
const WSOL = 'So11111111111111111111111111111111111111112';

const SWAP_SCHEMA = new parquet.ParquetSchema({
  sig:{type:'UTF8'}, slot:{type:'INT64',optional:true}, block_ts:{type:'INT64',optional:true},
  program:{type:'UTF8'}, mint:{type:'UTF8'}, decimals:{type:'INT64',optional:true},
  side:{type:'UTF8'}, trader:{type:'UTF8'}, pool:{type:'UTF8'},
  token_amount:{type:'UTF8'},                    // raw integer as string
  trade_lamports:{type:'INT64',optional:true},   // best-effort SOL size
  price_sol:{type:'DOUBLE',optional:true},       // derived convenience
});
const LAUNCH_SCHEMA = new parquet.ParquetSchema({
  sig:{type:'UTF8'}, slot:{type:'INT64',optional:true}, block_ts:{type:'INT64',optional:true},
  mint:{type:'UTF8',optional:true}, creator:{type:'UTF8',optional:true}, kind:{type:'UTF8'},
});
const MIGRATION_SCHEMA = new parquet.ParquetSchema({
  sig:{type:'UTF8'}, slot:{type:'INT64',optional:true}, block_ts:{type:'INT64',optional:true},
  mint:{type:'UTF8',optional:true}, kind:{type:'UTF8'},
});

function listParts(dir){const o=[];if(!fs.existsSync(dir))return o;(function w(x){for(const e of fs.readdirSync(x,{withFileTypes:true})){const p=path.join(x,e.name);e.isDirectory()?w(p):p.endsWith('.parquet')&&o.push(p);}})(dir);return o;}

function pubkeys(msg){ return (msg.accountKeys||[]).map(k=>typeof k==='string'?k:(k.pubkey||'')); }

function sideFromLogs(logs){
  let buy=false, sell=false;
  for(const l of logs){ const m=l.match(/Instruction:\s*(\w+)/); if(!m)continue;
    if(/Buy/i.test(m[1])) buy=true; if(/Sell/i.test(m[1])) sell=true; }
  if(buy&&!sell) return 'BUY'; if(sell&&!buy) return 'SELL'; return null; // skip ambiguous/both
}

// token deltas by owner|mint -> {mint,owner,delta(BigInt),dec}
function tokenDeltas(meta){
  const idx=new Map(); const key=b=>`${b.owner}|${b.mint}`;
  for(const b of (meta.preTokenBalances||[])) idx.set(key(b),{mint:b.mint,owner:b.owner,pre:BigInt(b.uiTokenAmount.amount),post:0n,dec:b.uiTokenAmount.decimals});
  for(const b of (meta.postTokenBalances||[])){const k=key(b);const e=idx.get(k)||{mint:b.mint,owner:b.owner,pre:0n,post:0n,dec:b.uiTokenAmount.decimals};e.post=BigInt(b.uiTokenAmount.amount);idx.set(k,e);}
  return [...idx.values()].map(e=>({mint:e.mint,owner:e.owner,dec:e.dec,delta:e.post-e.pre})).filter(e=>e.delta!==0n);
}

function nativeDeltaFor(owner, keys, meta){
  const pre=meta.preBalances||[], post=meta.postBalances||[];
  for(let i=0;i<keys.length;i++){ if(keys[i]===owner){ return (post[i]??0)-(pre[i]??0); } }
  return null;
}

function decodeSwap(raw, program){
  const meta=raw.meta||{}; const msg=raw.transaction?.message||{};
  const side=sideFromLogs(meta.logMessages||[]); if(!side) return null;
  const keys=pubkeys(msg);
  const deltas=tokenDeltas(meta).filter(d=>d.mint!==WSOL);
  // group non-WSOL deltas by mint; need exactly one mint with a +X / -X pair
  const byMint=new Map();
  for(const d of deltas){ if(!byMint.has(d.mint)) byMint.set(d.mint,[]); byMint.get(d.mint).push(d); }
  let chosen=null;
  for(const [mint,arr] of byMint){
    const gain=arr.filter(d=>d.delta>0n), loss=arr.filter(d=>d.delta<0n);
    if(gain.length===1 && loss.length===1 && (gain[0].delta === -loss[0].delta)){
      if(chosen) return null; // more than one clean pair -> complex (arb/route); skip
      chosen={mint,dec:gain[0].dec,gainer:gain[0].owner,loser:loss[0].owner,amount:gain[0].delta};
    }
  }
  if(!chosen) return null;

  const trader = side==='BUY' ? chosen.gainer : chosen.loser;
  const pool   = side==='BUY' ? chosen.loser  : chosen.gainer;
  const solReceiver = side==='BUY' ? pool : trader;         // who gets SOL
  let lamports = nativeDeltaFor(solReceiver, keys, meta);
  // WSOL fallback: if the SOL leg was wrapped, use the WSOL token delta magnitude
  if(!(lamports>0)){
    const w=tokenDeltas(meta).find(d=>d.mint===WSOL && d.owner===solReceiver);
    if(w) lamports = Number(w.delta<0n?-w.delta:w.delta);
  }
  lamports = lamports>0 ? lamports : null;

  const amtStr = chosen.amount.toString();
  let price=null;
  if(lamports){ const tokens=Number(chosen.amount)/Math.pow(10,chosen.dec||0); if(tokens>0) price=(lamports/1e9)/tokens; }

  return { sig:raw.__sig, slot:raw.slot??null, block_ts:raw.blockTime??null, program,
           mint:chosen.mint, decimals:chosen.dec??null, side, trader, pool,
           token_amount:amtStr, trade_lamports:lamports, price_sol:price };
}

function decodeLaunch(raw){
  const meta=raw.meta||{}; const logs=meta.logMessages||[];
  const isLaunch = logs.some(l=>/Instruction:\s*(Create|CreateV2|InitializeMint2|Initialize)\b/.test(l));
  if(!isLaunch) return null;
  const msg=raw.transaction?.message||{};
  const newMint=(meta.postTokenBalances||[]).map(b=>b.mint).find(m=>m!==WSOL) || null;
  const creator=pubkeys(msg)[0] || null;
  const kind=(logs.find(l=>/Instruction:\s*(Create\w*)/.test(l))||'').match(/Instruction:\s*(\w+)/)?.[1] || 'Create';
  return { sig:raw.__sig, slot:raw.slot??null, block_ts:raw.blockTime??null, mint:newMint, creator, kind };
}

function decodeMigration(raw){
  const logs=raw.meta?.logMessages||[];
  const hit=logs.find(l=>/Migrat|Graduat/i.test(l)); if(!hit) return null;
  const newMint=(raw.meta?.postTokenBalances||[]).map(b=>b.mint).find(m=>m!==WSOL)||null;
  return { sig:raw.__sig, slot:raw.slot??null, block_ts:raw.blockTime??null, mint:newMint, kind:'migrate' };
}

(async()=>{
  const parts=listParts(RAW_DIR);
  if(!parts.length){ console.log('no raw_tx yet — start collector.js first'); return; }

  const swaps=new ParquetBatchWriter(WAREHOUSE_DIR,'swaps',SWAP_SCHEMA,{flushRows:2000});
  const launches=new ParquetBatchWriter(WAREHOUSE_DIR,'launches',LAUNCH_SCHEMA,{flushRows:500});
  const migrations=new ParquetBatchWriter(WAREHOUSE_DIR,'migrations',MIGRATION_SCHEMA,{flushRows:500});

  const stat={scanned:0,swaps:0,buys:0,sells:0,launches:0,migrations:0,skipped:0,priced:0};
  const samples=[];
  const dtOf=ts=>new Date((Number(ts)||Math.floor(Date.now()/1000))*1000).toISOString().slice(0,10);

  for(const p of parts){
    const r=await parquet.ParquetReader.openFile(p); const c=r.getCursor(); let rec;
    while((rec=await c.next())){
      stat.scanned++;
      const raw=JSON.parse(rec.raw_json); raw.__sig=rec.sig;
      const dt=dtOf(rec.block_ts);

      const sw=decodeSwap(raw, rec.program);
      if(sw){ stat.swaps++; sw.side==='BUY'?stat.buys++:stat.sells++; if(sw.price_sol!=null)stat.priced++;
        await swaps.add({_dt:dt,...sw});
        if(samples.length<8) samples.push(sw);
        continue; }

      const la=decodeLaunch(raw);
      if(la){ stat.launches++; await launches.add({_dt:dt,...la}); continue; }

      const mi=decodeMigration(raw);
      if(mi){ stat.migrations++; await migrations.add({_dt:dt,...mi}); continue; }

      stat.skipped++;
    }
    await r.close();
  }
  await swaps.flush(); await launches.flush(); await migrations.flush();

  console.log('\n=== decode summary ===');
  console.log(stat);
  console.log(`\nprice coverage: ${stat.priced}/${stat.swaps} swaps got a price`);
  console.log('\n--- sample decoded swaps (price = SOL per whole token) ---');
  for(const s of samples){
    const tokens=Number(BigInt(s.token_amount))/Math.pow(10,s.decimals||0);
    console.log(`${s.side.padEnd(4)} ${s.program.padEnd(8)} ${s.mint.slice(0,12)}.. ` +
      `amt=${tokens.toLocaleString(undefined,{maximumFractionDigits:2})} ` +
      `sol=${s.trade_lamports?(s.trade_lamports/1e9).toFixed(4):'   ?  '} ` +
      `price=${s.price_sol!=null?s.price_sol.toExponential(3):'?'} ` +
      `trader=${s.trader.slice(0,8)}..`);
  }
  console.log('');
})().catch(e=>{console.error('parse error:',e.message,e.stack);process.exit(1);});
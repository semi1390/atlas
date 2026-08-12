// logscan.js — frequency of pump.fun / PumpSwap "Instruction: X" log lines across
// ALL captured raw_tx, so the decoder's classifier covers every variant you see.
const fs = require('fs'), path = require('path'), parquet = require('parquetjs-lite');
const RAW = path.join(process.env.WAREHOUSE_DIR || './warehouse', 'raw_tx');
function parts(d){const o=[];if(!fs.existsSync(d))return o;(function w(x){for(const e of fs.readdirSync(x,{withFileTypes:true})){const p=path.join(x,e.name);e.isDirectory()?w(p):p.endsWith('.parquet')&&o.push(p);}})(d);return o;}
(async()=>{
  const freq=new Map(); let tx=0;
  for(const p of parts(RAW)){
    const r=await parquet.ParquetReader.openFile(p); const c=r.getCursor(); let rec;
    while((rec=await c.next())){ tx++;
      const raw=JSON.parse(rec.raw_json); const logs=(raw?.meta?.logMessages)||[];
      for(const l of logs){ const m=l.match(/Instruction:\s*(\w+)/); if(m){ const k=rec.program+' :: '+m[1]; freq.set(k,(freq.get(k)||0)+1);} }
    }
    await r.close();
  }
  console.log('scanned',tx,'tx\n');
  [...freq.entries()].sort((a,b)=>b[1]-a[1]).forEach(([k,c])=>console.log(String(c).padStart(6),k));
})().catch(e=>{console.error(e.message);process.exit(1);});
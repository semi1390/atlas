# Atlas

**A research warehouse for Solana token launches: store every raw on-chain fact, derive everything else later.**

Atlas captures every transaction that touches pump.fun and PumpSwap on Solana, in real time, and keeps it as an append-only dataset. Labels, features and trading hypotheses are computed on top as DuckDB views, so a better definition of "success" never requires re-collecting data.

> Atlas stores immutable facts. Features, labels, hypotheses and strategies are derived from those facts and may evolve. The facts do not.

## How it works

```
Helius (WebSocket + RPC, two keys with failover)
        │
        ▼
collector.js ──► raw_tx Parquet, partitioned by day   (immutable facts)
        │              ├─► reconcile.js  completeness checks
        │              └─► health.js     is the collector alive?
        ▼
parse.js ──► launches / swaps / migrations           (decoded facts)
        ▼
DuckDB views ──► labels, features, experiments       (opinions)
```

Every row keeps its untouched `raw_json` next to the parsed fields, so a parsing bug can always be fixed from source.

## Tech stack

| Layer | Choice |
|---|---|
| Language | Node.js 20+ |
| Source | Helius WebSocket + RPC |
| Fact layer | Append-only Parquet (`parquetjs-lite`), partitioned by `dt=YYYY-MM-DD` |
| Query layer | DuckDB SQL views (`warehouse.sql`) |
| Deploy | Long-running worker (`Procfile`), e.g. Railway with a persistent volume |

## Run locally

```bash
npm install
HELIUS_API_KEY=yourkey WAREHOUSE_DIR=./warehouse npm start
```

When you see `subscribed to [ 'pumpfun', 'pumpswap' ]` and Parquet files appear under `./warehouse/raw_tx/dt=.../`, capture is running. Check row counts from any DuckDB client:

```sql
SELECT program, count(*)
FROM read_parquet('./warehouse/raw_tx/**/*.parquet', hive_partitioning = true)
GROUP BY program;
```

## Docs

- [ARCHITECTURE.md](ARCHITECTURE.md): principles, data model and data flow
- [ROADMAP.md](ROADMAP.md): staged plan
- [RUN.md](RUN.md): running locally and on always-on infrastructure

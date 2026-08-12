# Run Atlas (Node.js)

## 0. The one rule that will bite you (when on Railway/VPS later)
Railway's container filesystem is ephemeral — wiped on every redeploy/restart. Writing
the warehouse to local disk there loses forward data silently, breaking Atlas's one
non-negotiable. On always-on infra you MUST attach a persistent Volume. (On your laptop
now this doesn't apply — a local folder is fine for validating.)

## 1. Files
```
collector.js   # live raw capture (Helius WS -> Parquet)     <- runs now
writer.js      # append-only partitioned Parquet writer (verified)
parse.js       # parse-late pass raw_tx -> typed events       <- later
package.json   # npm start = node collector.js
Procfile       # worker: node collector.js
.env.example
warehouse.sql  # DuckDB views (query layer — reads the Parquet, language-agnostic)
ARCHITECTURE.md
ROADMAP.md     # the locked plan — start here
```

## 2. Run locally (Stage 0.1)
```
npm install
HELIUS_API_KEY=yourkey WAREHOUSE_DIR=./warehouse npm start
```
Watch for `subscribed to [ 'pumpfun', 'pumpswap' ]`, then part files under
`./warehouse/raw_tx/dt=.../`. Files appearing = capture is green.

## 3. Confirm the clock is running
Query layer is DuckDB — it reads the Parquet regardless of what wrote it. Point any
DuckDB client at the folder:
```sql
SELECT program, count(*) FROM read_parquet('./warehouse/raw_tx/**/*.parquet',
       hive_partitioning=true) GROUP BY program;
```
Non-zero rows = forward data is accruing. That's the irreversible win.

## 4. Next
See ROADMAP.md. When capture is green: 0.2 two-key failover, then 0.5a reconcile.js.
No Python anywhere — only the DuckDB query client uses SQL.

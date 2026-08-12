# Atlas — Architecture (LOCKED)

> **Atlas stores immutable facts. Features, labels, hypotheses, and strategies are
> derived from those facts and may evolve. The facts do not.**

Enforced physically, not by discipline: the **fact layer** is append-only Parquet (raw
on-chain payloads, never mutated); the **opinion layer** is DuckDB views (labels,
features, hypotheses) computed at query time. Nothing in the opinion layer is ever
written back into the fact layer.

Atlas = research. ARGUS = execution. Separate systems. Atlas discovers signals; ARGUS
consumes them and reports outcomes back as new facts only.

---

## Core principles (settled; do not relitigate)

1. **Store raw, label late.** Never store `success = true`. Store the primitives; every
   label is a *view*. Upgrading the definition of success never re-collects anything.
2. **Facts can't have a stake in the outcome.** Keep the untransformed `raw_json` on
   every row alongside the parse, so a parsing bug is always correctable from source.
3. **Forward-data continuity is the one non-negotiable.** The decay-testing clock starts
   when the collector turns on. Run it on always-on infra.
4. **Complete, not smart.** Atlas's job is completeness, not cleverness. When in doubt,
   store the raw event and derive later.

## Stack

| Layer       | Choice                                                  |
|-------------|---------------------------------------------------------|
| Language    | Node.js (JavaScript) — query layer is DuckDB SQL        |
| Fact layer  | Append-only Parquet, partitioned by dt=YYYY-MM-DD       |
| Query layer | DuckDB views over the Parquet globs                     |
| Collector   | Long-running Node worker (laptop now, always-on later)  |
| Source      | Helius (WS + RPC), two keys with failover               |

## Data flow

```
Helius (2 keys, failover) -> collector.js -> raw_tx Parquet  (immutable facts)
                                                  |
                                                  |-> reconcile.js  (completeness)
                                                  |-> health-check  (is it alive?)
                                                  v
                                           parse.js -> launches / swaps / migrations
                                                  v
                                           DuckDB views <- labels / features (opinions)
                                                  v
                                           experiments (append-only ledger)
```
Later: Atlas emits a signal -> ARGUS consumes it -> outcomes return as fresh facts only.

## Fact layer — raw dataset (source of truth)

Append-only, partitioned by dt, every row carries ingested_at + raw_json.

**raw_tx/** — one row per transaction touching pump.fun or PumpSwap
`sig, slot, block_ts, program, ingested_at, raw_json`

Typed datasets (**launches**, **swaps**, **migrations**) are produced by parse.js from
raw_tx. They are still facts, just decoded — re-derivable from raw at any time.

Nothing else exists yet, on purpose. Additional raw sources (e.g. funding transfers)
get added only when a gated stage actually needs them — an unbuilt table you have to
add back is a decision; one sitting in the schema is a temptation.

## What runs first

Stage 0 needs only raw_tx capture. That's the irreversible win. Everything above it —
parsing, labels, graphs — is derived and can be built, changed, and rebuilt later
without ever touching the facts underneath.

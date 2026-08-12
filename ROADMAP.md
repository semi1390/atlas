# Atlas — Roadmap (LOCKED)

> **Atlas stores immutable facts. Features, labels, hypotheses, and strategies are
> derived from those facts and may evolve. The facts do not.**

Atlas is the research layer. ARGUS is the execution layer. They are separate systems:
Atlas discovers signals; ARGUS consumes them. ARGUS never discovers anything.

Ordered so the irreversible win (forward-data capture) happens first. Each stage exists
to make the next one trustworthy. Don't jump ahead.

---

## STAGE 0 — Get the clock running (now)

Only goal: raw transactions landing in Parquet, on disk, continuously. No labels, no
clustering, no predictions. If you do only this, Atlas has already met its one
non-negotiable.

**0.1 — Run it locally**
- Unzip. `npm install`.
- `HELIUS_API_KEY=yourkey WAREHOUSE_DIR=./warehouse npm start`
- Watch for `subscribed to [ 'pumpfun', 'pumpswap' ]`.
- Confirm part files appear under `./warehouse/raw_tx/dt=.../`. That's 0.1 done.

**0.2 — Two-key failover** (small edit to collector.js)
- Hold both Helius keys; on a quota error (402 / sustained 429) rotate to the second
  for both the WS URL and RPC calls. Log which key is active so you see the handoff.

**0.3 — Watch the burn for one hour**
- One hour on key #1. Check Helius credit usage → your real cost-per-hour, learned
  before committing to always-on. If brutal, add sampling. Decide with data, not fear.

**Exit:** raw_tx accruing reliably, failover works, hourly cost known.

---

## STAGE 0.5 — Completeness + decoding (after capture is stable)

**0.5a — reconcile.js (completeness guarantee)**
- Periodically walk `getSignaturesForAddress` per program; re-fetch any signature not
  already in raw_tx. Backfills whatever logsSubscribe dropped. Without this you can't
  trust any "appears before X%" number.

**0.5b — Fill the parse.js decoder**
- Use real captured payloads as fixtures. Decode raw_tx → typed **launches**, **swaps**,
  **migrations**. Re-runnable over raw anytime; a decoder bug is fix-and-rerun, raw
  untouched.

**Exit:** reconcile on a timer; parse.js produces typed swaps you can eyeball as correct.

---

## STAGE 0.6 — Health-check (cheapest honest form)

One script that reads the Parquet and prints to a log: launches today, tx captured,
last-seen timestamp, decode-rate, migrations seen. Its job is to catch the "collector
died silently for 8 hours" hole you can't backfill.
- Print to a log. **Not** a web UI, **not** charts — that's building a product to watch
  a pipeline with no data worth watching yet. A log line is the whole feature.

---

## STAGE 0.9 — Move to always-on (before you rely on the data)

Laptop was for validating + cost-tuning; it sleeps, punching unrecoverable holes. Before
Stage 1 means anything, the collector runs 24/7. Same code, `WAREHOUSE_DIR` → persistent
storage. This is a calendar clock you cannot compress — turn it on early even while
building the rest.

---

## STAGE 1 — Control group: does ANYTHING predict success?

Treat wallets as wallets — no identity resolution yet. This is the baseline every later
stage is measured against.

**1.1 — Label as a VIEW (never stored).** Start V1: `3x before 70% drawdown`, notional
price. Known hole: a wash-pump can fake this shape. Define V2 *when V1 is actually
fooled*, not before.

**1.2 — Base rates FIRST.** What fraction of all launches are "successful" under the
label? This denominator is the guard against P(signal|success) vs P(success|signal).
Never report a lift without it.

**1.3 — Test the naive signal.** On raw wallets, is there signal above base rate?
Measure lift AND whether the supporting sample is big enough to trust.

**1.4 — Experiment ledger (pre-registration).** Append-only file, one row per
experiment, written BEFORE you look: hypothesis, dataset, sample size, base rate, then
after: lift, precision, recall, confidence interval, accept/reject. This is what kills
"scan 200 clusters, report the lucky one." Append-only — not a database, not a dashboard.

**Exit:** a documented yes/no with base rate and effective sample size. A clean "no" is
a valid, valuable result.

---

## STAGE 2 — Identity resolution (gated)

**Gate (set the bar BEFORE running Stage 1, not after):** proceed if Stage 1 shows
signal above base rate that a stated mechanism could plausibly strengthen. Weak-but-real
qualifies; "I want to keep going" does not.

- **2.1** Developer history as the test harness: map many deployer wallets → one actor
  (funding sources, shared CEX deposits, timing fingerprints). Checkable, because
  deployer identity is attributable on-chain.
- **2.2** Does resolution improve prediction *over the Stage 1 naive baseline*? If not,
  you learned it isn't worth it — cheaply.

---

## STAGE 3 — Behavioral graph (only if resolution pays off)

Wallet graph, community detection, cluster persistence over time. Same cluster signature
= Sybils OR bundlers OR copytraders OR real crews: detection first, mechanism second.
Success label must be survival-aware or you'll build a rug-detector and cheer.

---

## STAGE 4 — Prediction + separation

Combine validated signals into a score. Backtest with a strict temporal holdout (later
dates only, never random split). Correct for multiple hypotheses. Atlas emits a signal
with a confidence + validity window; ARGUS consumes it and reports outcomes back as
fresh data — never as pressure on Atlas's standards.

---

## STAGE 5 — Execution (one line, not a stage yet)

If a signal survives Stage 4, ARGUS shadow-trades it on live data with no capital before
any real money. (Detail this only when you actually have a surviving signal.)

---

### Where you are now
Stage 0.1. Unzip, `npm install`, run, watch files appear. When capture is green, the
next edits are 0.2 (two-key failover) then 0.5a (reconcile.js).

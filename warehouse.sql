-- ============================================================================
-- OPINION LAYER — DuckDB views over the immutable Parquet fact layer.
-- Nothing here is ever written back to Parquet. Labels/features live ONLY here.
-- Column names are illustrative and must be tuned against real Helius payloads.
-- ============================================================================

-- Point DuckDB at the raw datasets (adjust WAREHOUSE path once).
-- Raw = source of truth. These views only parse/cast — no judgement yet.

CREATE OR REPLACE VIEW v_launches AS
SELECT mint, deployer, created_slot, created_ts, symbol, source
FROM read_parquet('WAREHOUSE/launches/**/*.parquet', hive_partitioning = true);

CREATE OR REPLACE VIEW v_swaps AS
SELECT sig, slot, block_ts, mint, trader, side,
       sol_amount, token_amount, price_sol, venue
FROM read_parquet('WAREHOUSE/swaps/**/*.parquet', hive_partitioning = true);

CREATE OR REPLACE VIEW v_migrations AS
SELECT mint, slot, block_ts, destination, pool, lp_burned
FROM read_parquet('WAREHOUSE/migrations/**/*.parquet', hive_partitioning = true);

-- ----------------------------------------------------------------------------
-- Price trajectory per mint (the substrate every label is computed from).
-- Running peak lets us express drawdown-based labels.
-- ----------------------------------------------------------------------------
CREATE OR REPLACE VIEW v_price_path AS
SELECT
    s.mint,
    s.block_ts,
    s.price_sol,
    MAX(s.price_sol) OVER (
        PARTITION BY s.mint ORDER BY s.block_ts
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS running_peak,
    FIRST_VALUE(s.price_sol) OVER (
        PARTITION BY s.mint ORDER BY s.block_ts
    ) AS entry_price
FROM v_swaps s
WHERE s.price_sol IS NOT NULL;

-- ----------------------------------------------------------------------------
-- LABEL — VERSION 1 (deliberately the simplest honest definition).
-- success = price reached >= 3x entry BEFORE a 70% drawdown from running peak.
--
-- V1 uses NOTIONAL price, on purpose. Known hole: a wash-trade pump can manufacture
-- this exact shape. Define a V2 (realizable exit against liquidity) ONLY when V1 is
-- actually fooled — not before. The label is an opinion; it lives here, never in the
-- fact layer.
-- ----------------------------------------------------------------------------
CREATE OR REPLACE VIEW v_label_v1_3x_before_70dd AS
WITH flagged AS (
    SELECT
        mint,
        block_ts,
        price_sol,
        entry_price,
        running_peak,
        price_sol >= 3.0 * entry_price                    AS hit_3x,
        price_sol <= 0.30 * running_peak                   AS in_70dd
    FROM v_price_path
),
first_events AS (
    SELECT
        mint,
        MIN(block_ts) FILTER (WHERE hit_3x)  AS t_first_3x,
        MIN(block_ts) FILTER (WHERE in_70dd) AS t_first_70dd
    FROM flagged
    GROUP BY mint
)
SELECT
    l.mint,
    l.deployer,
    l.created_ts,
    COALESCE(
        fe.t_first_3x IS NOT NULL
        AND (fe.t_first_70dd IS NULL OR fe.t_first_3x < fe.t_first_70dd),
        false
    ) AS success   -- the ONLY opinion column, derived fresh every query
FROM v_launches l
LEFT JOIN first_events fe USING (mint);

-- Base rate sanity check (guards against the P(cluster|success) vs
-- P(success|cluster) trap: always know your denominator).
-- SELECT success, COUNT(*) FROM v_label_v1_3x_before_70dd GROUP BY success;

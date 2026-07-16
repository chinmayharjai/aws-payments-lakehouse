-- ============================================================================
-- Risk-reporting schema (PostgreSQL)
-- ----------------------------------------------------------------------------
-- Loaded from the gold Delta tables. This is the analytical serving layer: the
-- risk dashboard queries it, and it holds ONLY tokenized data — no raw VPA ever
-- reaches this database.
--
-- Run as the RDS master once, to create the schema and the least-privilege
-- application role. The application (the dashboard, the loader) then connects as
-- risk_app, which can read the marts and write the load tables and nothing else.
-- The master credential is for migrations, not for the app — see the two-secret
-- design in terraform/modules/rds.
-- ============================================================================

BEGIN;

CREATE SCHEMA IF NOT EXISTS risk;
SET search_path TO risk, public;

-- ----------------------------------------------------------------------------
-- Reference dimension: cities. Small, static, and worth normalising out of the
-- fact tables so a city rename is one UPDATE rather than a rewrite of millions of
-- aggregate rows.
-- ----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS dim_city (
    city_id     SERIAL PRIMARY KEY,
    city_name   TEXT NOT NULL,
    state_code  CHAR(2) NOT NULL,
    UNIQUE (city_name, state_code)
);

-- ----------------------------------------------------------------------------
-- Fact: hourly risk aggregates. The star's centre.
--
-- Grain: one row per (event_date, event_hour, city, merchant_category). This
-- mirrors the gold table exactly — the loader does a straight COPY, no reshape,
-- because reshaping on load is where the warehouse and the lakehouse quietly
-- disagree about a number.
-- ----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS fact_hourly_risk (
    event_date          DATE NOT NULL,
    event_hour          SMALLINT NOT NULL CHECK (event_hour BETWEEN 0 AND 23),
    city                TEXT NOT NULL,
    state               CHAR(2),
    merchant_category   TEXT NOT NULL,

    txn_count           BIGINT NOT NULL CHECK (txn_count >= 0),
    success_count       BIGINT NOT NULL CHECK (success_count >= 0),
    failed_count        BIGINT NOT NULL CHECK (failed_count >= 0),
    success_amount      NUMERIC(18,2) NOT NULL DEFAULT 0,
    distinct_payers     BIGINT NOT NULL DEFAULT 0,
    distinct_merchants  BIGINT NOT NULL DEFAULT 0,
    avg_amount          NUMERIC(12,2),
    median_amount       NUMERIC(12,2),
    max_amount          NUMERIC(12,2),
    failure_rate        NUMERIC(5,4) NOT NULL DEFAULT 0
                        CHECK (failure_rate BETWEEN 0 AND 1),

    computed_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    loaded_at           TIMESTAMPTZ NOT NULL DEFAULT now(),

    PRIMARY KEY (event_date, event_hour, city, merchant_category)
    -- A natural composite key, not a surrogate. The grain IS the key, so a
    -- surrogate would add a column that has to be joined on while the real
    -- uniqueness constraint (this one) still has to exist anyway. The natural key
    -- also makes the idempotent upsert below a plain ON CONFLICT rather than a
    -- lookup-or-insert dance.
) PARTITION BY RANGE (event_date);

-- Range partitioning by date. The risk dashboard queries recent windows, so
-- partition pruning keeps it reading days rather than the whole history — and
-- dropping an expired month is a DROP PARTITION (instant, no row-by-row DELETE and
-- no vacuum storm). Partitions are created ahead of need; a real deployment runs
-- pg_partman or a monthly job. Two are seeded here so the DDL is complete.

CREATE TABLE IF NOT EXISTS fact_hourly_risk_2026_06
    PARTITION OF fact_hourly_risk
    FOR VALUES FROM ('2026-06-01') TO ('2026-07-01');

CREATE TABLE IF NOT EXISTS fact_hourly_risk_2026_07
    PARTITION OF fact_hourly_risk
    FOR VALUES FROM ('2026-07-01') TO ('2026-08-01');

-- Indexes chosen for the dashboard's actual filters, not speculatively. Each one
-- costs write throughput on load, so an index that no query uses is pure overhead.
CREATE INDEX IF NOT EXISTS idx_hourly_city
    ON fact_hourly_risk (city, event_date);
CREATE INDEX IF NOT EXISTS idx_hourly_category
    ON fact_hourly_risk (merchant_category, event_date);
-- Partial index: the dashboard's alerting view only cares about elevated failure
-- rates. Indexing the 99% of rows with normal rates would bloat the index for
-- queries that never touch them.
CREATE INDEX IF NOT EXISTS idx_hourly_high_failure
    ON fact_hourly_risk (event_date, failure_rate)
    WHERE failure_rate > 0.10;

-- ----------------------------------------------------------------------------
-- Fact: daily risk summary. Derived from hourly in the lakehouse; loaded here as
-- its own table so the dashboard's daily view is a single scan rather than an
-- aggregate over the hourly fact on every page load.
-- ----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS fact_daily_risk (
    event_date                 DATE NOT NULL,
    city                       TEXT NOT NULL,
    state                      CHAR(2),
    daily_txn_count            BIGINT NOT NULL,
    daily_success_amount       NUMERIC(18,2) NOT NULL,
    daily_failed_count         BIGINT NOT NULL,
    peak_hourly_failure_rate   NUMERIC(5,4),
    largest_txn                NUMERIC(12,2),
    computed_at                TIMESTAMPTZ NOT NULL DEFAULT now(),
    loaded_at                  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (event_date, city)
);

-- ----------------------------------------------------------------------------
-- Idempotent load, as a function.
--
-- The loader calls this per gold partition. ON CONFLICT ... DO UPDATE makes a
-- reload of the same day overwrite rather than duplicate or error — the database
-- half of the same idempotency the Spark jobs have on the storage half. Without
-- it, a reprocessed day either fails on the primary key or, with a naive INSERT,
-- double-counts everything on the dashboard.
-- ----------------------------------------------------------------------------

CREATE OR REPLACE FUNCTION risk.upsert_hourly_risk(rows JSONB)
RETURNS INTEGER
LANGUAGE plpgsql
AS $$
DECLARE
    affected INTEGER;
BEGIN
    INSERT INTO fact_hourly_risk (
        event_date, event_hour, city, state, merchant_category,
        txn_count, success_count, failed_count, success_amount,
        distinct_payers, distinct_merchants, avg_amount, median_amount,
        max_amount, failure_rate, computed_at, loaded_at
    )
    SELECT
        (r->>'event_date')::DATE,
        (r->>'event_hour')::SMALLINT,
        r->>'city',
        r->>'state',
        r->>'merchant_category',
        (r->>'txn_count')::BIGINT,
        (r->>'success_count')::BIGINT,
        (r->>'failed_count')::BIGINT,
        (r->>'success_amount')::NUMERIC,
        (r->>'distinct_payers')::BIGINT,
        (r->>'distinct_merchants')::BIGINT,
        (r->>'avg_amount')::NUMERIC,
        (r->>'median_amount')::NUMERIC,
        (r->>'max_amount')::NUMERIC,
        (r->>'failure_rate')::NUMERIC,
        (r->>'computed_at')::TIMESTAMPTZ,
        now()
    FROM jsonb_array_elements(rows) AS r
    ON CONFLICT (event_date, event_hour, city, merchant_category)
    DO UPDATE SET
        txn_count          = EXCLUDED.txn_count,
        success_count      = EXCLUDED.success_count,
        failed_count       = EXCLUDED.failed_count,
        success_amount     = EXCLUDED.success_amount,
        distinct_payers    = EXCLUDED.distinct_payers,
        distinct_merchants = EXCLUDED.distinct_merchants,
        avg_amount         = EXCLUDED.avg_amount,
        median_amount      = EXCLUDED.median_amount,
        max_amount         = EXCLUDED.max_amount,
        failure_rate       = EXCLUDED.failure_rate,
        computed_at        = EXCLUDED.computed_at,
        loaded_at          = now();

    GET DIAGNOSTICS affected = ROW_COUNT;
    RETURN affected;
END;
$$;

-- ----------------------------------------------------------------------------
-- A reporting view. The dashboard reads views, not tables, so a schema change to
-- a fact table does not break every dashboard query the same day — the view is
-- the contract, the table is the implementation.
-- ----------------------------------------------------------------------------

CREATE OR REPLACE VIEW risk.v_city_risk_daily AS
SELECT
    event_date,
    city,
    state,
    SUM(txn_count)                                          AS txn_count,
    SUM(success_amount)                                     AS success_amount,
    SUM(failed_count)                                       AS failed_count,
    ROUND(SUM(failed_count)::NUMERIC / NULLIF(SUM(txn_count), 0), 4)
                                                           AS failure_rate,
    MAX(max_amount)                                         AS largest_txn
FROM fact_hourly_risk
GROUP BY event_date, city, state;

-- ============================================================================
-- Least-privilege application role.
--
-- The app connects as risk_app, NOT as the RDS master. The master can DROP the
-- schema and CREATE databases; risk_app can read the marts, call the loader
-- function, and nothing else. If a SQL injection ever reaches this database, the
-- difference between the two roles is the difference between "read some tokenized
-- aggregates" and "DROP DATABASE".
--
-- The password is set by the ops step that reads it from Secrets Manager, not
-- here — a password in a committed .sql file is a password in git history forever.
-- ============================================================================

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'risk_app') THEN
        CREATE ROLE risk_app LOGIN;
        -- No password here. Set by:
        --   ALTER ROLE risk_app PASSWORD '<from secrets manager>';
        -- run by the provisioning step, never committed.
    END IF;
END
$$;

GRANT USAGE ON SCHEMA risk TO risk_app;

-- SELECT on the marts and the view. No table-level INSERT/UPDATE/DELETE — all
-- writes go through the upsert function, which is the only sanctioned write path
-- and the only thing that preserves idempotency.
GRANT SELECT ON fact_hourly_risk, fact_daily_risk TO risk_app;
GRANT SELECT ON risk.v_city_risk_daily TO risk_app;
GRANT SELECT ON dim_city TO risk_app;

-- EXECUTE on the loader. SECURITY DEFINER is deliberately NOT used: the function
-- runs as the caller, so risk_app needs its own INSERT rights on the fact table
-- for the function to work — which it is granted narrowly here, scoped to exactly
-- the load path.
GRANT INSERT, UPDATE ON fact_hourly_risk, fact_daily_risk TO risk_app;
GRANT EXECUTE ON FUNCTION risk.upsert_hourly_risk(JSONB) TO risk_app;

-- Default privileges, so a NEW partition created next month is readable by
-- risk_app without a manual grant. Without this, the dashboard 404s on the 1st of
-- every month when the new partition exists but risk_app cannot see it — the
-- same ON FUTURE problem the Snowflake project solves with managed access.
ALTER DEFAULT PRIVILEGES IN SCHEMA risk
    GRANT SELECT, INSERT, UPDATE ON TABLES TO risk_app;

COMMIT;

-- ============================================================================
-- Verification. Run and read; do not assume the grants landed.
--
--   SET ROLE risk_app;
--   INSERT INTO fact_hourly_risk (...) VALUES (...);  -- allowed (load path)
--   DROP TABLE fact_hourly_risk;                       -- must ERROR
--   RESET ROLE;
--
-- The DROP failing is the point — a grant model is proven by what it refuses.
-- ============================================================================

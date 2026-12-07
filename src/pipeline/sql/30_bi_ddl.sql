-- =====================================================================
-- BI serving layer (Postgres schema "bi") - read by the Grafana BI dashboards.
-- DuckDB stays the analytical engine; after every refresh the small,
-- pre-aggregated BI tables are published here, because Grafana reads
-- Postgres natively but has no built-in DuckDB connector.
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS bi;

-- grain: month x medicine x channel group
CREATE TABLE IF NOT EXISTS bi.sales_monthly (
    month_date        DATE NOT NULL,
    year_month        TEXT NOT NULL,
    medicine_id       TEXT NOT NULL,
    generic_name      TEXT,
    therapeutic_class TEXT,
    disease_category  TEXT,
    cold_chain_flag   TEXT,
    channel_group     TEXT NOT NULL,
    txn_count         BIGINT,
    qty_packs         BIGINT,
    gross_sales_usd   NUMERIC(16,2),
    net_sales_usd     NUMERIC(16,2),
    cogs_usd          NUMERIC(16,2),
    gross_margin_usd  NUMERIC(16,2),
    returned_packs    BIGINT
);

-- grain: month x hospital x therapeutic class
CREATE TABLE IF NOT EXISTS bi.demand_monthly (
    month_date            DATE NOT NULL,
    year_month            TEXT NOT NULL,
    hospital_id           TEXT NOT NULL,
    hospital_name         TEXT,
    bed_size_band         TEXT,
    therapeutic_class     TEXT,
    disease_category      TEXT,
    forecast_packs        BIGINT,
    consumed_packs        BIGINT,
    dispensed_packs       BIGINT,
    unfulfilled_packs     BIGINT,
    stockout_days         BIGINT,
    avg_service_level_pct NUMERIC(6,2)
);

-- one row per publish: lets every dashboard show "data as of" and prove the refresh
CREATE TABLE IF NOT EXISTS bi.refresh_status (
    refresh_id        INT,
    published_at      TIMESTAMPTZ NOT NULL,
    sales_from        DATE,
    sales_to          DATE,
    demand_to         DATE,
    fact_sales_rows   BIGINT,
    fact_demand_rows  BIGINT,
    sales_rows        BIGINT,
    demand_rows       BIGINT
);

CREATE INDEX IF NOT EXISTS ix_bi_sales_month  ON bi.sales_monthly (month_date);
CREATE INDEX IF NOT EXISTS ix_bi_sales_class  ON bi.sales_monthly (therapeutic_class);
CREATE INDEX IF NOT EXISTS ix_bi_demand_month ON bi.demand_monthly (month_date);

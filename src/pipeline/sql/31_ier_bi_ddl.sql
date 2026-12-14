-- =====================================================================
-- BI serving layer for Phase 2 (IER) - Postgres schema "bi", read by the
-- Grafana IER dashboards. Published from the DuckDB IER mart after every
-- refresh (full replace inside one transaction).
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS bi;

-- grain: warehouse x medicine x day (last 365 days of the mart)
CREATE TABLE IF NOT EXISTS bi.ier_stock_position (
    snapshot_date         DATE NOT NULL,
    warehouse_id          TEXT NOT NULL,
    warehouse_name        TEXT,
    region                TEXT,
    medicine_id           TEXT NOT NULL,
    generic_name          TEXT,
    therapeutic_class     TEXT,
    cold_chain_flag       TEXT,
    lots_on_hand          INT,
    on_hand_packs         BIGINT,
    available_packs       BIGINT,
    quarantine_packs      BIGINT,
    avg_daily_outflow     NUMERIC(12,2),
    days_of_cover         NUMERIC(12,1),
    safety_stock_packs    NUMERIC(14,0),
    reorder_point_packs   NUMERIC(14,0),
    max_stock_packs       NUMERIC(14,0),
    bin_capacity_packs    BIGINT,
    bin_utilization_pct   NUMERIC(8,1),
    stockout_risk_score   NUMERIC(6,1),
    stock_status          TEXT
);

-- grain: warehouse x medicine x expiry bucket x day (last 365 days)
CREATE TABLE IF NOT EXISTS bi.ier_expiry_daily (
    snapshot_date      DATE NOT NULL,
    warehouse_id       TEXT NOT NULL,
    warehouse_name     TEXT,
    region             TEXT,
    medicine_id        TEXT NOT NULL,
    generic_name       TEXT,
    therapeutic_class  TEXT,
    cold_chain_flag    TEXT,
    expiry_bucket      TEXT NOT NULL,
    bucket_order       INT,
    lots               INT,
    packs              BIGINT,
    value_at_cost_usd  NUMERIC(16,2),
    value_wholesale_usd NUMERIC(16,2)
);

-- grain: one lot on the newest snapshot date (detail table on the dashboards)
CREATE TABLE IF NOT EXISTS bi.ier_lot_latest (
    snapshot_date        DATE NOT NULL,
    lot_id               TEXT NOT NULL,
    warehouse_id         TEXT,
    warehouse_name       TEXT,
    zone_id              TEXT,
    zone_type            TEXT,
    medicine_id          TEXT,
    generic_name         TEXT,
    therapeutic_class    TEXT,
    production_batch_id  TEXT,
    plant_id             TEXT,
    carrier_name         TEXT,
    batch_expiry_date    DATE,
    days_to_expiry       INT,
    pct_shelf_life_left  NUMERIC(6,2),
    expiry_bucket        TEXT,
    inventory_status     TEXT,
    closing_packs        BIGINT,
    available_packs      BIGINT,
    value_wholesale_usd  NUMERIC(16,2)
);

-- grain: warehouse x zone type x day (full history)
CREATE TABLE IF NOT EXISTS bi.ier_fefo_daily (
    snapshot_date             DATE NOT NULL,
    warehouse_id              TEXT NOT NULL,
    warehouse_name            TEXT,
    region                    TEXT,
    zone_type                 TEXT,
    pick_events               BIGINT,
    fefo_violations_wms       BIGINT,
    fefo_violations_recomputed BIGINT,
    packs_picked              BIGINT
);

CREATE TABLE IF NOT EXISTS bi.ier_refresh_status (
    refresh_id          INT,
    published_at        TIMESTAMPTZ NOT NULL,
    snapshot_from       DATE,
    snapshot_to         DATE,
    fact_snapshot_rows  BIGINT,
    fact_position_rows  BIGINT,
    lots_on_hand        BIGINT,
    packs_on_hand       BIGINT
);

CREATE INDEX IF NOT EXISTS ix_bi_ier_pos_date ON bi.ier_stock_position (snapshot_date);
CREATE INDEX IF NOT EXISTS ix_bi_ier_exp_date ON bi.ier_expiry_daily (snapshot_date);
CREATE INDEX IF NOT EXISTS ix_bi_ier_fefo_date ON bi.ier_fefo_daily (snapshot_date);

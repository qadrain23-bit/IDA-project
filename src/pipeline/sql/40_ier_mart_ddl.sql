-- =====================================================================
-- Phase 2 - Inventory, Expiry & Replenishment (IER) data mart (DuckDB)
-- Same database file as the SDI mart: dim_date and dim_medicine are
-- CONFORMED (shared), so IER and SDI facts can be analysed together
-- (fact constellation).
-- =====================================================================

-- ---------- Warehouse (Type 1). Region comes from the warehouse name,
-- ---------- city/state from the delivery feed -------------------------
CREATE TABLE IF NOT EXISTS dim_warehouse (
    warehouse_key        INTEGER PRIMARY KEY,
    warehouse_id         VARCHAR NOT NULL UNIQUE,
    warehouse_gln        VARCHAR,
    warehouse_name       VARCHAR,
    region               VARCHAR,
    city                 VARCHAR,
    state                VARCHAR,
    total_capacity_packs INTEGER
);

-- ---------- Storage zone (Type 1) - outrigger of the warehouse ---------
CREATE TABLE IF NOT EXISTS dim_storage_zone (
    zone_key          INTEGER PRIMARY KEY,
    zone_id           VARCHAR NOT NULL UNIQUE,
    warehouse_id      VARCHAR,
    storage_condition VARCHAR,       -- '2-8 C' or '15-25 C'
    zone_type         VARCHAR        -- Cold room / Ambient
);

-- ---------- Lot: one row per warehouse lot, enriched with its production
-- ---------- batch (02) and inbound shipment line (03) -----------------
CREATE TABLE IF NOT EXISTS dim_lot (
    lot_key                  INTEGER PRIMARY KEY,
    lot_id                   VARCHAR NOT NULL UNIQUE,
    production_batch_id      VARCHAR,
    manufacturing_order_id   VARCHAR,
    plant_id                 VARCHAR,
    batch_completion_date    DATE,
    batch_release_date       DATE,
    batch_expiry_date        DATE,
    batch_yield_pct          DOUBLE,
    cost_per_pack_usd        DOUBLE,
    mfg_lead_time_days       INTEGER,
    inbound_shipment_id      VARCHAR,
    inbound_line_no          INTEGER,
    carrier_name             VARCHAR,
    transport_mode           VARCHAR,
    dispatch_date            DATE,
    delivery_date            DATE,
    transit_days             INTEGER,
    order_to_receipt_days    INTEGER,   -- manufacturing order -> received at warehouse
    shelf_life_at_receipt_days INTEGER
);

-- ---------- Junk dimension: low-cardinality status flags of a snapshot ---
CREATE TABLE IF NOT EXISTS dim_inventory_status (
    status_key          INTEGER PRIMARY KEY,
    inventory_status    VARCHAR,
    expiry_bucket       VARCHAR,       -- Expired / 0-30 / 31-60 / 61-90 / 91-180 / >180 days
    near_expiry_flag    VARCHAR,
    stockout_flag       VARCHAR,
    fefo_source_flag    VARCHAR,       -- FEFOComplianceFlag as sent by the WMS
    status_hash         VARCHAR UNIQUE
);

-- ---------- Periodic snapshot fact: grain = one lot on one day ----------
CREATE TABLE IF NOT EXISTS fact_inventory_snapshot (
    inventory_snapshot_id    VARCHAR PRIMARY KEY,
    snapshot_date_key        INTEGER NOT NULL,   -- role-playing dim_date
    expiry_date_key          INTEGER,            -- role-playing dim_date
    medicine_key             INTEGER NOT NULL,   -- SCD2 version valid on the snapshot date
    warehouse_key            INTEGER NOT NULL,
    zone_key                 INTEGER NOT NULL,
    lot_key                  INTEGER NOT NULL,
    status_key               INTEGER NOT NULL,
    opening_packs            INTEGER,
    received_packs           INTEGER,
    shipped_packs            INTEGER,
    transfer_in_packs        INTEGER,
    transfer_out_packs       INTEGER,
    damaged_packs            INTEGER,
    expired_packs            INTEGER,
    adjustment_packs         INTEGER,
    closing_packs            INTEGER,            -- semi-additive: never sum across days
    quarantine_packs         INTEGER,
    reserved_packs           INTEGER,
    available_packs          INTEGER,
    bin_capacity_packs       INTEGER,
    days_remaining_shelf_life INTEGER,           -- = DaysToExpiry
    pct_shelf_life_remaining DOUBLE,
    value_at_cost_usd        DOUBLE,             -- closing x unit manufacturing cost
    value_at_wholesale_usd   DOUBLE,             -- closing x wholesale price (SCD2 price of that day)
    pick_event               SMALLINT,           -- 1 if the lot was picked that day
    fefo_violation_source    SMALLINT,           -- 1 if the WMS flagged a FEFO miss on a pick
    fefo_violation_derived   SMALLINT,           -- 1 if an earlier-expiring pickable lot existed (our own rule)
    load_extract_id          BIGINT
);

-- ---------- Accumulating daily position: grain = warehouse x medicine x day.
-- Built from the snapshot fact + a calendar, so days on which every lot of a
-- medicine is gone still appear (true stockouts). Holds the replenishment
-- metrics (days of cover, safety stock, reorder point, stock status).
CREATE TABLE IF NOT EXISTS fact_replenishment_daily (
    snapshot_date_key        INTEGER NOT NULL,
    warehouse_key            INTEGER NOT NULL,
    medicine_key             INTEGER NOT NULL,
    lots_on_hand             INTEGER,
    on_hand_packs            INTEGER,
    available_packs          INTEGER,
    quarantine_packs         INTEGER,
    near_expiry_packs        INTEGER,            -- <= 90 days left
    shipped_packs            INTEGER,
    avg_daily_outflow_30d    DOUBLE,
    days_of_cover            DOUBLE,             -- available / avg daily outflow
    safety_stock_days        INTEGER,            -- from dim_medicine (SCD2)
    lead_time_days           DOUBLE,             -- avg order-to-receipt days of this medicine
    safety_stock_packs       DOUBLE,
    reorder_point_packs      DOUBLE,
    max_stock_packs          DOUBLE,             -- overstock threshold
    bin_capacity_packs       INTEGER,
    bin_utilization_pct      DOUBLE,
    stockout_risk_score      DOUBLE,             -- 0 (safe) .. 100 (stocked out)
    stock_status             VARCHAR,            -- Stockout / Below safety stock / Reorder now / Healthy / Overstock / Inactive
    PRIMARY KEY (snapshot_date_key, warehouse_key, medicine_key)
);

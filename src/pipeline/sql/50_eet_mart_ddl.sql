-- =====================================================================
-- Phase 3 - End-to-End Traceability & Cold-Chain Performance (EET) mart (DuckDB)
-- Same database file as the SDI and IER marts. Conformed (shared) dimensions:
--   dim_date, dim_medicine (SDI), dim_warehouse, dim_storage_zone, dim_lot (IER)
-- New: dim_hour, dim_device, dim_vehicle, dim_carrier, dim_reading_profile (junk)
-- Facts: fact_sensor_reading (transaction), fact_thermal_exposure_hourly (periodic snapshot),
--        fact_shipment_delivery (accumulating snapshot), fact_batch_trace (traceability)
-- =====================================================================

-- ---------- Hour of day (time-of-day dimension for the hourly grain) ----
CREATE TABLE IF NOT EXISTS dim_hour (
    hour_key   SMALLINT PRIMARY KEY,      -- 0..23 (UTC)
    hour_label VARCHAR,                   -- '07:00'
    day_part   VARCHAR                    -- Night / Morning / Afternoon / Evening
);

-- ---------- IoT device (Type 1): zone loggers and shipment GPS loggers ---
CREATE TABLE IF NOT EXISTS dim_device (
    device_key       INTEGER PRIMARY KEY,
    device_id        VARCHAR NOT NULL UNIQUE,
    device_type      VARCHAR,
    asset_type       VARCHAR,             -- WarehouseZone / Shipment
    warehouse_id     VARCHAR,
    zone_id          VARCHAR,
    shipment_id      VARCHAR,
    sscc18           VARCHAR,
    source_stream    VARCHAR,
    first_reading_ts TIMESTAMP,
    last_reading_ts  TIMESTAMP
);

-- ---------- Carrier (Type 1) --------------------------------------------
CREATE TABLE IF NOT EXISTS dim_carrier (
    carrier_key     INTEGER PRIMARY KEY,
    carrier_id      VARCHAR NOT NULL UNIQUE,
    carrier_name    VARCHAR,
    transport_modes VARCHAR               -- modes the carrier has been seen using
);

-- ---------- Vehicle = the sealed transport unit of one shipment ---------
-- The source has no truck/flight id, so the conveyance is identified by its
-- SSCC-18 pallet code + seal number (one sealed load per shipment).
CREATE TABLE IF NOT EXISTS dim_vehicle (
    vehicle_key              INTEGER PRIMARY KEY,
    shipment_id              VARCHAR NOT NULL UNIQUE,
    sscc18                   VARCHAR,
    seal_number              VARCHAR,
    carrier_id               VARCHAR,
    carrier_name             VARCHAR,
    transport_mode           VARCHAR,
    refrigerated_flag        VARCHAR,     -- Y for 'Refrigerated road'
    cold_chain_required_flag VARCHAR,
    origin_plant_id          VARCHAR,
    origin_plant_name        VARCHAR,
    destination_warehouse_id VARCHAR,
    logger_device_id         VARCHAR      -- NULL = shipment travelled without telemetry
);

-- ---------- Junk dimension: low-cardinality flags of a reading ----------
CREATE TABLE IF NOT EXISTS dim_reading_profile (
    profile_key           INTEGER PRIMARY KEY,
    reading_quality       VARCHAR,        -- Valid / Suspect
    door_open_flag        VARCHAR,
    late_arrival_flag     VARCHAR,
    source_alert_severity VARCHAR,        -- as sent by the device
    derived_severity      VARCHAR,        -- Normal / Warning / Critical (our medicine-limit rule)
    limit_source          VARCHAR,        -- medicine master / device setting
    profile_hash          VARCHAR UNIQUE
);

-- ---------- Transaction fact: grain = one sensor reading ----------------
CREATE TABLE IF NOT EXISTS fact_sensor_reading (
    sensor_reading_id   VARCHAR PRIMARY KEY,
    event_date_key      INTEGER NOT NULL,     -- role-playing dim_date
    hour_key            SMALLINT NOT NULL,
    event_ts            TIMESTAMP NOT NULL,   -- UTC
    ingestion_ts        TIMESTAMP,
    device_key          INTEGER NOT NULL,
    asset_type          VARCHAR NOT NULL,
    warehouse_key       INTEGER,              -- NULL for shipment readings
    zone_key            INTEGER,              -- NULL for shipment readings
    vehicle_key         INTEGER,              -- NULL for warehouse readings
    profile_key         INTEGER NOT NULL,
    temperature_c       DOUBLE,
    humidity_pct        DOUBLE,
    shock_g             DOUBLE,
    battery_pct         DOUBLE,
    signal_dbm          INTEGER,
    latitude            DOUBLE,
    longitude           DOUBLE,
    gateway_latency_s   INTEGER,
    limit_min_c         DOUBLE,               -- medicine-based allowed range
    limit_max_c         DOUBLE,
    limit_max_humidity  DOUBLE,
    temp_breach         SMALLINT,
    humidity_breach     SMALLINT,
    shock_breach        SMALLINT,
    any_breach          SMALLINT,
    source_breach       SMALLINT,             -- ThresholdBreachFlag as sent by the device
    deviation_c         DOUBLE,               -- degrees outside the range (0 if inside)
    interval_min        DOUBLE,               -- minutes this reading stands for (until the device's next reading)
    load_id             BIGINT
);

-- ---------- Periodic snapshot: grain = one device x one hour ------------
-- each reading's interval is spread over the hours it covers (a 3-hourly zone
-- reading fills 3 hourly rows), so exposure minutes add up per hour
CREATE TABLE IF NOT EXISTS fact_thermal_exposure_hourly (
    date_key                    INTEGER NOT NULL,
    hour_key                    SMALLINT NOT NULL,
    hour_ts                     TIMESTAMP NOT NULL,
    device_key                  INTEGER NOT NULL,
    asset_type                  VARCHAR,
    warehouse_key               INTEGER,
    zone_key                    INTEGER,
    vehicle_key                 INTEGER,
    carrier_key                 INTEGER,
    readings                    INTEGER,      -- readings whose timestamp falls in the hour
    minutes_monitored           DOUBLE,
    minutes_temp_excursion      DOUBLE,
    minutes_humidity_excursion  DOUBLE,
    breach_readings             INTEGER,
    shock_events                INTEGER,
    door_open_readings          INTEGER,
    min_temp_c                  DOUBLE,
    avg_temp_c                  DOUBLE,       -- time-weighted
    max_temp_c                  DOUBLE,
    max_humidity_pct            DOUBLE,
    max_shock_g                 DOUBLE,
    mkt_c                       DOUBLE,       -- mean kinetic temperature of the hour (dH/R = 10,000 K)
    limit_min_c                 DOUBLE,
    limit_max_c                 DOUBLE,
    PRIMARY KEY (device_key, hour_ts)
);

-- ---------- Accumulating snapshot: grain = one shipment line ------------
-- milestones (dispatch, promised, delivered) are role-playing dates; the row
-- is rebuilt each refresh so late deliveries update in place
CREATE TABLE IF NOT EXISTS fact_shipment_delivery (
    shipment_id                VARCHAR NOT NULL,
    line_no                    INTEGER NOT NULL,
    vehicle_key                INTEGER,
    carrier_key                INTEGER,
    medicine_key               INTEGER,       -- SCD2 version valid on the dispatch date
    destination_warehouse_key  INTEGER,
    origin_plant_id            VARCHAR,
    production_batch_id        VARCHAR,       -- degenerate (traceability)
    dispatch_date_key          INTEGER,
    promised_date_key          INTEGER,
    delivery_date_key          INTEGER,
    shipped_packs              INTEGER,
    received_packs             INTEGER,
    damaged_packs              INTEGER,
    short_packs                INTEGER,
    distance_miles             DOUBLE,
    transit_hours              DOUBLE,
    delay_days                 INTEGER,       -- actual - promised (negative = early)
    on_time                    SMALLINT,
    in_full                    SMALLINT,
    otif                       SMALLINT,
    freight_cost_usd           DOUBLE,
    freight_cost_per_pack_usd  DOUBLE,
    freight_cost_per_mile_usd  DOUBLE,
    exception_reason           VARCHAR,
    shipment_status            VARCHAR,
    source_excursion_flag      VARCHAR,       -- TemperatureExcursionFlag from the TMS
    source_refresh_id          INTEGER,       -- lineage: refresh whose file delivered the line (0 = original data)
    PRIMARY KEY (shipment_id, line_no)
);

-- ---------- Traceability fact: grain = one production batch on one shipment line
-- = one warehouse lot. Follows the batch plant -> truck -> warehouse zone -> sale
-- and adds the cold-chain exposure it saw on the way.
CREATE TABLE IF NOT EXISTS fact_batch_trace (
    production_batch_id         VARCHAR,
    shipment_id                 VARCHAR NOT NULL,
    line_no                     INTEGER NOT NULL,
    medicine_key                INTEGER,
    vehicle_key                 INTEGER,
    carrier_key                 INTEGER,
    lot_key                     INTEGER,       -- NULL until the lot shows up in a warehouse snapshot
    warehouse_key               INTEGER,
    zone_key                    INTEGER,
    dispatch_date_key           INTEGER,
    delivery_date_key           INTEGER,
    packs_shipped               INTEGER,
    packs_received              INTEGER,
    transit_monitored_hours     DOUBLE,
    transit_excursion_minutes   DOUBLE,
    transit_shock_events        INTEGER,
    transit_max_temp_c          DOUBLE,
    storage_days                INTEGER,       -- days the lot had stock
    storage_excursion_minutes   DOUBLE,        -- zone excursion minutes on those days
    storage_max_temp_c          DOUBLE,
    packs_on_hand_latest        INTEGER,
    packs_sold                  INTEGER,       -- from fact_sales (SDI) by warehouse lot
    exposure_status             VARCHAR,       -- Clean / Transit excursion / Storage excursion / Transit + storage / No transit telemetry
    excursion_hours_total       DOUBLE,        -- transit + storage minutes out of range / 60
    excursion_risk              VARCHAR,       -- None / Low (< 6 h) / Medium (6-24 h or 2+ shocks) / High (> 24 h) -> QA review
    PRIMARY KEY (shipment_id, line_no)
);

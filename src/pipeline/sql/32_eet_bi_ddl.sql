-- =====================================================================
-- BI serving layer for Phase 3 (EET) - Postgres schema "bi", read by the
-- Grafana EET dashboards. Published from the DuckDB EET mart after every
-- refresh (full replace inside one transaction).
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS bi;

-- grain: storage zone x day (heatmap of warehouse zones)
CREATE TABLE IF NOT EXISTS bi.eet_zone_daily (
    day                         DATE NOT NULL,
    warehouse_id                TEXT,
    warehouse_name              TEXT,
    region                      TEXT,
    zone_id                     TEXT NOT NULL,
    zone_type                   TEXT,          -- Cold room / Ambient
    limit_min_c                 NUMERIC(6,1),
    limit_max_c                 NUMERIC(6,1),
    readings                    INT,
    minutes_monitored           NUMERIC(10,1),
    minutes_temp_excursion      NUMERIC(10,1),
    minutes_humidity_excursion  NUMERIC(10,1),
    breach_readings             INT,
    door_open_readings          INT,
    min_temp_c                  NUMERIC(6,2),
    avg_temp_c                  NUMERIC(6,2),
    max_temp_c                  NUMERIC(6,2),
    max_humidity_pct            NUMERIC(6,2),
    mkt_c                       NUMERIC(6,2)
);

-- grain: storage zone x hour, last 14 days of data (live temperature lines)
CREATE TABLE IF NOT EXISTS bi.eet_zone_hourly_recent (
    hour_ts                 TIMESTAMPTZ NOT NULL,
    warehouse_name          TEXT,
    zone_id                 TEXT NOT NULL,
    zone_type               TEXT,
    avg_temp_c              NUMERIC(6,2),
    max_humidity_pct        NUMERIC(6,2),
    minutes_temp_excursion  NUMERIC(8,1),
    limit_min_c             NUMERIC(6,1),
    limit_max_c             NUMERIC(6,1)
);

-- grain: carrier x transport mode x day (heatmap of vehicles in transit)
CREATE TABLE IF NOT EXISTS bi.eet_transit_daily (
    day                         DATE NOT NULL,
    carrier_name                TEXT,
    transport_mode              TEXT,
    cold_chain_required_flag    TEXT,
    shipments_in_transit        INT,
    readings                    INT,
    minutes_monitored           NUMERIC(10,1),
    minutes_temp_excursion      NUMERIC(10,1),
    minutes_humidity_excursion  NUMERIC(10,1),
    shock_events                INT,
    door_open_readings          INT,
    max_temp_c                  NUMERIC(6,2),
    max_shock_g                 NUMERIC(6,3),
    mkt_c                       NUMERIC(6,2)
);

-- grain: shipment (lines rolled up) with OTIF, freight cost and its telemetry
CREATE TABLE IF NOT EXISTS bi.eet_shipment (
    shipment_id               TEXT NOT NULL,
    dispatch_date             DATE,
    promised_date             DATE,
    delivery_date             DATE,
    delivery_month            DATE,
    carrier_name              TEXT,
    transport_mode            TEXT,
    cold_chain_required_flag  TEXT,
    origin_plant_id           TEXT,
    destination_warehouse     TEXT,
    lines                     INT,
    on_time_lines             INT,
    in_full_lines             INT,
    otif_lines                INT,
    shipped_packs             BIGINT,
    received_packs            BIGINT,
    damaged_packs             BIGINT,
    short_packs               BIGINT,
    distance_miles            NUMERIC(10,1),
    transit_hours             NUMERIC(10,1),
    delay_days                INT,
    freight_cost_usd          NUMERIC(14,2),
    freight_cost_per_pack_usd NUMERIC(10,4),
    freight_cost_per_mile_usd NUMERIC(10,4),
    exception_reason          TEXT,
    logger_device_id          TEXT,
    monitored_hours           NUMERIC(10,1),
    telemetry_coverage_pct    NUMERIC(6,1),
    minutes_temp_excursion    NUMERIC(10,1),
    shock_events              INT,
    max_temp_c                NUMERIC(6,2),
    mkt_c                     NUMERIC(6,2),
    tms_excursion_flag        TEXT
);

-- grain: production batch on one shipment line = one warehouse lot (traceability)
CREATE TABLE IF NOT EXISTS bi.eet_batch_trace (
    production_batch_id        TEXT,
    medicine_id                TEXT,
    generic_name               TEXT,
    cold_chain_flag            TEXT,
    origin_plant_id            TEXT,
    shipment_id                TEXT NOT NULL,
    line_no                    INT,
    carrier_name               TEXT,
    transport_mode             TEXT,
    dispatch_date              DATE,
    delivery_date              DATE,
    lot_id                     TEXT,
    warehouse_name             TEXT,
    zone_id                    TEXT,
    packs_received             BIGINT,
    transit_monitored_hours    NUMERIC(10,1),
    transit_excursion_minutes  NUMERIC(10,1),
    transit_shock_events       INT,
    transit_max_temp_c         NUMERIC(6,2),
    storage_days               INT,
    storage_excursion_minutes  NUMERIC(10,1),
    storage_max_temp_c         NUMERIC(6,2),
    packs_on_hand_latest       BIGINT,
    packs_sold                 BIGINT,
    exposure_status            TEXT,
    excursion_hours_total      NUMERIC(10,1),
    excursion_risk             TEXT
);

-- grain: one reading outside its medicine limits (excursion event list)
CREATE TABLE IF NOT EXISTS bi.eet_excursion_event (
    event_ts        TIMESTAMPTZ NOT NULL,
    asset_type      TEXT,
    location        TEXT,               -- zone id or shipment id
    warehouse_name  TEXT,
    carrier_name    TEXT,
    breach_type     TEXT,
    temperature_c   NUMERIC(6,2),
    humidity_pct    NUMERIC(6,2),
    shock_g         NUMERIC(6,3),
    limit_min_c     NUMERIC(6,1),
    limit_max_c     NUMERIC(6,1),
    deviation_c     NUMERIC(6,2),
    severity        TEXT,
    device_id       TEXT
);

CREATE TABLE IF NOT EXISTS bi.eet_refresh_status (
    refresh_id        INT,
    published_at      TIMESTAMPTZ NOT NULL,
    readings_from     TIMESTAMPTZ,
    readings_to       TIMESTAMPTZ,
    sensor_readings   BIGINT,
    hourly_rows       BIGINT,
    shipments         BIGINT,
    shipment_lines    BIGINT,
    breach_readings   BIGINT
);

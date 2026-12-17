"""Phase 3 (EET) - End-to-End Traceability & Cold-Chain Performance mart.

Step 1  extract()        new staging.stg_iot rows (watermark) -> bronze parquet, one folder per event date
                         data/warehouse/eet_extract/iot/event_date=YYYY-MM-DD/extract_<id>_<n>.parquet
Step 2  run_transform()  PENDING extracts -> DuckDB star schema:
          dimensions   dim_hour, dim_device, dim_carrier, dim_vehicle, dim_reading_profile (junk)
                       + conformed dim_date, dim_medicine (SDI) and dim_warehouse, dim_storage_zone, dim_lot (IER)
          facts        fact_sensor_reading          one reading, breach flags vs MEDICINE limits
                       fact_thermal_exposure_hourly one device x hour: excursion minutes, min/avg/max, MKT
                       fact_shipment_delivery       one shipment line: OTIF, freight cost, delay (accumulating)
                       fact_batch_trace             batch -> shipment -> lot -> zone -> sales, with exposure
          data-quality checks -> ops.eet_dq_check; extracts marked LOADED

Runs after the IER transform: it reuses the IER mart's shipment lines (ref_shipment_line), lots and
warehouse snapshots, and the SDI mart's sales - one fact constellation in one DuckDB file.
"""
from __future__ import annotations

import json
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb

from .config import WAREHOUSE_DIR
from .db import duck_conn, pg_conn, pg_query_df

SQL_DIR = Path(__file__).parent / "sql"
EXTRACT_DIR = WAREHOUSE_DIR / "eet_extract" / "iot"

# ---- business rules (assumptions, also written in the report) ---------------
SHOCK_LIMIT_G = 2.5           # shipment reading with shock >= 2.5 g = shock breach (source rule)
CRITICAL_DEVIATION_C = 3.0    # >= 3 C outside the allowed range = Critical
CRITICAL_SHOCK_G = 3.5
MKT_DH_R = 10000.0            # activation energy / gas constant (83.144 kJ/mol / 8.3144 J/mol/K), USP <1079>
RISK_LOW_H, RISK_HIGH_H = 6, 24  # cumulative excursion hours: < 6 Low, 6-24 Medium, > 24 High (QA review)
MAX_GAP_FACTOR = 2            # a reading stands for at most 2 x the device's normal cadence (longer gap = no data)


def _exists(con, table) -> bool:
    return con.execute("SELECT count(*) FROM information_schema.tables WHERE table_name = ?", [table]).fetchone()[0] > 0


# ============================================================================ step 1: extract
def extract(refresh_id: int | None = None) -> dict:
    from .batch_ingest import init_postgres
    init_postgres()
    t0 = time.perf_counter()
    with pg_conn() as conn, conn.cursor() as cur:
        cur.execute("INSERT INTO ops.etl_watermark (source_key) VALUES ('eet_iot') ON CONFLICT DO NOTHING")
        cur.execute("SELECT last_load_id FROM ops.etl_watermark WHERE source_key = 'eet_iot'")
        since = cur.fetchone()[0] or 0
        cur.execute("SELECT max(_load_id), count(*) FROM staging.stg_iot WHERE _load_id > %s", (since,))
        to_id, n = cur.fetchone()
        if not n:
            return {"rows": 0}
        cur.execute("SELECT coalesce(max(extract_id), 0) + 1 FROM ops.eet_extract_log")
        eid = cur.fetchone()[0]
        with tempfile.TemporaryDirectory() as td:
            csv = Path(td) / "iot.csv"
            with csv.open("w") as fh:
                cur.copy_expert(f"""COPY (SELECT * FROM staging.stg_iot WHERE _load_id > {int(since)}
                                    AND _load_id <= {int(to_id)}) TO STDOUT WITH CSV HEADER""", fh)
            dk = duckdb.connect()
            dk.execute(f"""CREATE TABLE x AS SELECT *, {eid}::BIGINT AS extract_id
                           FROM read_csv('{csv.as_posix()}', header=true, types={{'SSCC18': 'VARCHAR',
                                         'EventTimestampUTC': 'TIMESTAMPTZ', 'IngestionTimestampUTC': 'TIMESTAMPTZ'}})""")
            frm, to, parts = dk.execute("""SELECT min(("EventTimestampUTC" AT TIME ZONE 'UTC')::DATE),
                                                  max(("EventTimestampUTC" AT TIME ZONE 'UTC')::DATE),
                                                  count(DISTINCT ("EventTimestampUTC" AT TIME ZONE 'UTC')::DATE) FROM x""").fetchone()
            EXTRACT_DIR.mkdir(parents=True, exist_ok=True)
            dk.execute(f"""COPY (SELECT *, ("EventTimestampUTC" AT TIME ZONE 'UTC')::DATE AS event_date FROM x ORDER BY "EventTimestampUTC")
                           TO '{EXTRACT_DIR.as_posix()}' (FORMAT PARQUET, PARTITION_BY (event_date),
                           FILENAME_PATTERN 'extract_{eid}_{{i}}', OVERWRITE_OR_IGNORE)""")
            dk.close()
        cur.execute("""INSERT INTO ops.eet_extract_log (extract_id, refresh_id, from_load_id, to_load_id, rows_extracted,
                       event_from, event_to, partitions, duration_s, status) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,'PENDING')""",
                    (eid, refresh_id, since, to_id, n, frm, to, parts, round(time.perf_counter() - t0, 3)))
        cur.execute("UPDATE ops.etl_watermark SET last_load_id = %s, updated_at = now() WHERE source_key = 'eet_iot'", (to_id,))
    return {"extract_id": eid, "rows": n, "event_from": str(frm), "event_to": str(to), "partitions": parts}


def _pending() -> list[tuple]:
    with pg_conn() as conn, conn.cursor() as cur:
        cur.execute("SELECT extract_id, event_from, event_to FROM ops.eet_extract_log WHERE status = 'PENDING' ORDER BY 1")
        return cur.fetchall()


# ============================================================================ step 2: dimensions
def load_reference(con):
    """Medicine-based limits per zone / shipment (built by the micro-batch step from staging)."""
    lim = pg_query_df("SELECT asset_type, location_id, limit_min_c::float8 limit_min_c, limit_max_c::float8 limit_max_c, "
                      "limit_max_humidity::float8 limit_max_humidity FROM staging.iot_location_limits")
    con.execute("""CREATE OR REPLACE TABLE ref_location_limits (asset_type VARCHAR, location_id VARCHAR, limit_min_c DOUBLE,
                   limit_max_c DOUBLE, limit_max_humidity DOUBLE)""")
    if len(lim):
        con.executemany("INSERT INTO ref_location_limits VALUES (?, ?, ?, ?, ?)", lim.astype(object).values.tolist())


def load_dim_hour(con):
    con.execute("""INSERT OR IGNORE INTO dim_hour
                   SELECT h, lpad(h::VARCHAR, 2, '0') || ':00',
                          CASE WHEN h < 6 THEN 'Night' WHEN h < 12 THEN 'Morning' WHEN h < 18 THEN 'Afternoon' ELSE 'Evening' END
                   FROM range(0, 24) t(h)""")


def load_dim_carrier_vehicle(con):
    con.execute("""
        CREATE OR REPLACE TEMP TABLE src_car AS
        SELECT "CarrierID" carrier_id, any_value("CarrierName") carrier_name,
               string_agg(DISTINCT "TransportMode", ', ' ORDER BY "TransportMode") modes
        FROM ref_shipment_line WHERE "CarrierID" IS NOT NULL GROUP BY 1""")
    con.execute("UPDATE dim_carrier SET carrier_name = s.carrier_name, transport_modes = s.modes FROM src_car s WHERE dim_carrier.carrier_id = s.carrier_id")
    con.execute("""INSERT INTO dim_carrier SELECT (SELECT coalesce(max(carrier_key), 0) FROM dim_carrier) + row_number() OVER (ORDER BY carrier_id), *
                   FROM src_car s WHERE NOT EXISTS (SELECT 1 FROM dim_carrier d WHERE d.carrier_id = s.carrier_id)""")
    con.execute("""
        CREATE OR REPLACE TEMP TABLE src_veh AS
        SELECT "ShipmentID" shipment_id, any_value("SSCC18") sscc18, any_value("SealNumber") seal_number,
               any_value("CarrierID") carrier_id, any_value("CarrierName") carrier_name, any_value("TransportMode") transport_mode,
               CASE WHEN any_value("TransportMode") ILIKE 'Refrigerated%' THEN 'Y' ELSE 'N' END refrigerated_flag,
               max("ColdChainRequiredFlag") cold_chain_required_flag, any_value("OriginPlantID") origin_plant_id,
               any_value("OriginPlantName") origin_plant_name, any_value("DestinationWarehouseID") destination_warehouse_id
        FROM ref_shipment_line WHERE "ShipmentID" IS NOT NULL GROUP BY 1""")
    con.execute("""INSERT INTO dim_vehicle
                   SELECT (SELECT coalesce(max(vehicle_key), 0) FROM dim_vehicle) + row_number() OVER (ORDER BY shipment_id), s.*, NULL
                   FROM src_veh s WHERE NOT EXISTS (SELECT 1 FROM dim_vehicle d WHERE d.shipment_id = s.shipment_id)""")


def load_missing_zones(con):
    """Zones that have a logger but never held a lot (e.g. cold rooms outside WH006) are added to the
    conformed dim_storage_zone, so every zone reading has a zone key."""
    con.execute("""
        INSERT INTO dim_storage_zone
        SELECT (SELECT coalesce(max(zone_key), 0) FROM dim_storage_zone) + row_number() OVER (ORDER BY zone_id), *
        FROM (SELECT DISTINCT "StorageZoneID" zone_id, "WarehouseID" warehouse_id,
                     CASE WHEN "StorageZoneID" LIKE '%-COLD-%' THEN '2-8 C' ELSE '15-25 C' END storage_condition,
                     CASE WHEN "StorageZoneID" LIKE '%-COLD-%' THEN 'Cold room' ELSE 'Ambient' END zone_type
              FROM new_iot WHERE "StorageZoneID" IS NOT NULL) s
        WHERE NOT EXISTS (SELECT 1 FROM dim_storage_zone d WHERE d.zone_id = s.zone_id)""")


def load_dim_device(con):
    con.execute("""
        CREATE OR REPLACE TEMP TABLE src_dev AS
        SELECT "DeviceID" device_id, any_value("DeviceType") device_type, any_value("AssetType") asset_type,
               any_value("WarehouseID") warehouse_id, any_value("StorageZoneID") zone_id, any_value("ShipmentID") shipment_id,
               any_value("SSCC18") sscc18, any_value("SourceStream") source_stream,
               min(ts) first_ts, max(ts) last_ts
        FROM new_iot GROUP BY 1""")
    con.execute("""UPDATE dim_device SET last_reading_ts = greatest(dim_device.last_reading_ts, s.last_ts),
                                         first_reading_ts = least(dim_device.first_reading_ts, s.first_ts)
                   FROM src_dev s WHERE dim_device.device_id = s.device_id""")
    con.execute("""INSERT INTO dim_device SELECT (SELECT coalesce(max(device_key), 0) FROM dim_device) + row_number() OVER (ORDER BY device_id), *
                   FROM src_dev s WHERE NOT EXISTS (SELECT 1 FROM dim_device d WHERE d.device_id = s.device_id)""")
    con.execute("""UPDATE dim_vehicle SET logger_device_id = d.device_id FROM dim_device d
                   WHERE d.shipment_id = dim_vehicle.shipment_id AND dim_vehicle.logger_device_id IS NULL""")


# readings of the pending extracts + their medicine limits and derived breach flags
CLASSIFY = f"""
    CREATE OR REPLACE TEMP TABLE cls AS
    SELECT n.*, coalesce(l.limit_min_c, n."StorageMinTempC") lo, coalesce(l.limit_max_c, n."StorageMaxTempC") hi,
           coalesce(l.limit_max_humidity, n."MaxHumidityPct") hmax,
           CASE WHEN l.location_id IS NULL THEN 'device setting' ELSE 'medicine master' END limit_source
    FROM new_iot n
    LEFT JOIN ref_location_limits l ON l.asset_type = n."AssetType"
         AND l.location_id = CASE WHEN n."AssetType" = 'Shipment' THEN n."ShipmentID" ELSE n."StorageZoneID" END;
    CREATE OR REPLACE TEMP TABLE cls2 AS
    SELECT *, ("TemperatureC" < lo OR "TemperatureC" > hi)::SMALLINT tb, coalesce("RelativeHumidityPct" > hmax, FALSE)::SMALLINT hb,
           ("AssetType" = 'Shipment' AND "ShockG" >= {SHOCK_LIMIT_G})::SMALLINT sb,
           round(greatest(lo - "TemperatureC", "TemperatureC" - hi, 0), 2) dev
    FROM cls;
    CREATE OR REPLACE TEMP TABLE cls3 AS
    SELECT *, CASE WHEN dev >= {CRITICAL_DEVIATION_C} OR (sb = 1 AND "ShockG" >= {CRITICAL_SHOCK_G}) THEN 'Critical'
                   WHEN tb + hb + sb > 0 THEN 'Warning' ELSE 'Normal' END sev
    FROM cls2;
"""
def profile_hash(a: str = "") -> str:
    return (f"""md5(concat_ws('|', {a}"ReadingQuality", {a}"DoorOpenFlag", {a}"LateArrivalFlag", {a}"AlertSeverity", """
            f"""{a}sev, {a}limit_source))""")


def load_dim_profile(con):
    con.execute(f"""
        INSERT INTO dim_reading_profile
        SELECT (SELECT coalesce(max(profile_key), 0) FROM dim_reading_profile) + row_number() OVER (), *
        FROM (SELECT DISTINCT "ReadingQuality", "DoorOpenFlag", "LateArrivalFlag", "AlertSeverity", sev, limit_source, {profile_hash()} h
              FROM cls3) s
        WHERE s.h NOT IN (SELECT profile_hash FROM dim_reading_profile)""")


# ============================================================================ facts
def load_fact_reading(con) -> int:
    before = con.execute("SELECT count(*) FROM fact_sensor_reading").fetchone()[0]
    con.execute(f"""
        INSERT OR IGNORE INTO fact_sensor_reading
        SELECT c."SensorReadingID", CAST(strftime(c.ts, '%Y%m%d') AS INTEGER), hour(c.ts), c.ts, c.its,
               d.device_key, c."AssetType", w.warehouse_key, z.zone_key, v.vehicle_key, p.profile_key,
               c."TemperatureC", c."RelativeHumidityPct", c."ShockG", c."BatteryLevelPct", c."SignalStrengthDbm",
               c."Latitude", c."Longitude", c."DataLatencySeconds", c.lo, c.hi, c.hmax, c.tb, c.hb, c.sb,
               greatest(c.tb, c.hb, c.sb), (c."ThresholdBreachFlag" = 'Y')::SMALLINT, c.dev, NULL, c._load_id
        FROM cls3 c
        JOIN dim_device d ON d.device_id = c."DeviceID"
        JOIN dim_reading_profile p ON p.profile_hash = {profile_hash("c.")}
        LEFT JOIN dim_warehouse w ON w.warehouse_id = c."WarehouseID"
        LEFT JOIN dim_storage_zone z ON z.zone_id = c."StorageZoneID"
        LEFT JOIN dim_vehicle v ON v.shipment_id = c."ShipmentID"
        QUALIFY row_number() OVER (PARTITION BY c."SensorReadingID" ORDER BY c._load_id DESC) = 1
        ORDER BY c.ts""")
    return con.execute("SELECT count(*) FROM fact_sensor_reading").fetchone()[0] - before


def update_intervals(con, cutoff: str):
    """Minutes each reading stands for = gap to the device's next reading, capped at 2x its normal cadence."""
    con.execute("""
        CREATE OR REPLACE TEMP TABLE cad AS
        SELECT device_key, median(gap) cadence FROM (
            SELECT device_key, epoch(lead(event_ts) OVER (PARTITION BY device_key ORDER BY event_ts) - event_ts) / 60 gap
            FROM fact_sensor_reading WHERE device_key IN (SELECT DISTINCT device_key FROM touched))
        WHERE gap > 0 GROUP BY 1""")
    con.execute(f"""
        UPDATE fact_sensor_reading f SET interval_min = x.iv FROM (
            SELECT r.sensor_reading_id,
                   coalesce(least(epoch(lead(r.event_ts) OVER (PARTITION BY r.device_key ORDER BY r.event_ts) - r.event_ts) / 60,
                                  {MAX_GAP_FACTOR} * coalesce(c.cadence, 60)), coalesce(c.cadence, 60)) iv
            FROM fact_sensor_reading r LEFT JOIN cad c USING (device_key)
            WHERE r.device_key IN (SELECT DISTINCT device_key FROM touched)
              AND r.event_ts >= TIMESTAMP '{cutoff}' - INTERVAL 2 DAY) x
        WHERE f.sensor_reading_id = x.sensor_reading_id AND f.event_ts >= TIMESTAMP '{cutoff}' - INTERVAL 1 DAY""")
    con.execute("UPDATE fact_sensor_reading SET interval_min = 60 WHERE interval_min IS NULL OR interval_min <= 0")


def build_hourly(con, cutoff: str) -> int:
    """(Re)build device x hour exposure from `cutoff` (hour) on, for the devices that got new readings."""
    con.execute(f"DELETE FROM fact_thermal_exposure_hourly WHERE hour_ts >= TIMESTAMP '{cutoff}' "
                "AND device_key IN (SELECT DISTINCT device_key FROM touched)")
    con.execute(f"""
        INSERT INTO fact_thermal_exposure_hourly
        WITH seg AS (
            SELECT r.*, r.event_ts s, r.event_ts + to_microseconds(CAST(r.interval_min * 60e6 AS BIGINT)) e,
                   p.door_open_flag
            FROM fact_sensor_reading r JOIN dim_reading_profile p USING (profile_key)
            WHERE r.device_key IN (SELECT DISTINCT device_key FROM touched)
              AND r.event_ts >= TIMESTAMP '{cutoff}' - INTERVAL 1 DAY AND r.temperature_c IS NOT NULL),
        hrs AS (
            SELECT seg.*, unnest(generate_series(date_trunc('hour', s), e - INTERVAL 1 MICROSECOND, INTERVAL 1 HOUR)) h FROM seg),
        ov AS (
            SELECT *, epoch(least(e, h + INTERVAL 1 HOUR) - greatest(s, h)) / 60 m, (date_trunc('hour', s) = h) own FROM hrs
            WHERE h >= TIMESTAMP '{cutoff}')
        SELECT CAST(strftime(h, '%Y%m%d') AS INTEGER), hour(h), h, ov.device_key, any_value(asset_type),
               any_value(warehouse_key), any_value(zone_key), any_value(ov.vehicle_key), any_value(v.carrier_key),
               count(*) FILTER (WHERE own), round(sum(m), 2),
               round(coalesce(sum(m) FILTER (WHERE temp_breach = 1), 0), 2),
               round(coalesce(sum(m) FILTER (WHERE humidity_breach = 1), 0), 2),
               count(*) FILTER (WHERE own AND any_breach = 1), count(*) FILTER (WHERE own AND shock_breach = 1),
               count(*) FILTER (WHERE own AND door_open_flag = 'Y'),
               min(temperature_c), round(sum(temperature_c * m) / nullif(sum(m), 0), 2), max(temperature_c),
               max(humidity_pct), max(shock_g),
               round({MKT_DH_R} / -ln(sum(m * exp(-{MKT_DH_R} / (temperature_c + 273.15))) / nullif(sum(m), 0)) - 273.15, 2),
               any_value(limit_min_c), any_value(limit_max_c)
        FROM ov
        LEFT JOIN (SELECT v.vehicle_key, c.carrier_key FROM dim_vehicle v JOIN dim_carrier c USING (carrier_id)) v
               ON v.vehicle_key = ov.vehicle_key
        WHERE m > 0
        GROUP BY h, ov.device_key""")
    return con.execute(f"SELECT count(*) FROM fact_thermal_exposure_hourly WHERE hour_ts >= TIMESTAMP '{cutoff}'").fetchone()[0]


def build_shipment_fact(con) -> int:
    """Accumulating snapshot, rebuilt from the latest version of every shipment line."""
    con.execute("DELETE FROM fact_shipment_delivery")
    con.execute("""
        INSERT INTO fact_shipment_delivery
        SELECT s."ShipmentID", s."ShipmentLineNumber", v.vehicle_key, c.carrier_key, m.medicine_key, w.warehouse_key,
               s."OriginPlantID", s."ProductionBatchID",
               CAST(strftime(s."DispatchDate"::DATE, '%Y%m%d') AS INTEGER),
               CAST(strftime(s."PromisedDeliveryDate"::DATE, '%Y%m%d') AS INTEGER),
               CAST(strftime(s."ActualDeliveryDate"::DATE, '%Y%m%d') AS INTEGER),
               s."ShippedQuantityPacks", s."ReceivedQuantityPacks", s."DamagedQuantityPacks", s."ShortQuantityPacks",
               s."DistanceMiles", s."TransitHours",
               datediff('day', s."PromisedDeliveryDate"::DATE, s."ActualDeliveryDate"::DATE),
               (s."OnTimeDeliveryFlag" = 'Y')::SMALLINT, (s."InFullDeliveryFlag" = 'Y')::SMALLINT, (s."OTIFFlag" = 'Y')::SMALLINT,
               s."FreightCostUSD", s."FreightCostPerPackUSD",
               round(s."FreightCostUSD" / nullif(s."DistanceMiles", 0), 4),
               s."DeliveryExceptionReason", s."ShipmentStatus", s."TemperatureExcursionFlag",
               coalesce(TRY_CAST(regexp_extract(s._source_file, '__r(\\d+)_', 1) AS INTEGER), 0)
        FROM ref_shipment_line s
        LEFT JOIN dim_vehicle v ON v.shipment_id = s."ShipmentID"
        LEFT JOIN dim_carrier c ON c.carrier_id = s."CarrierID"
        LEFT JOIN dim_warehouse w ON w.warehouse_id = s."DestinationWarehouseID"
        LEFT JOIN dim_medicine m ON m.medicine_id = s."MedicineID"
                                AND s."DispatchDate"::DATE BETWEEN m.valid_from AND m.valid_to
        WHERE s."ShipmentID" IS NOT NULL
        QUALIFY row_number() OVER (PARTITION BY s."ShipmentID", s."ShipmentLineNumber" ORDER BY m.valid_from DESC NULLS LAST) = 1""")
    return con.execute("SELECT count(*) FROM fact_shipment_delivery").fetchone()[0]


def build_trace_fact(con) -> int:
    """Batch -> shipment line -> warehouse lot -> zone -> sales, with the exposure seen in transit and in storage."""
    con.execute("DELETE FROM fact_batch_trace")
    con.execute(f"""
        INSERT INTO fact_batch_trace
        WITH transit AS (
            SELECT vehicle_key, sum(minutes_monitored) / 60 mon_h, sum(minutes_temp_excursion) exc_min,
                   sum(shock_events) shocks, max(max_temp_c) max_t
            FROM fact_thermal_exposure_hourly WHERE asset_type = 'Shipment' GROUP BY 1),
        zone_day AS (
            SELECT zone_key, date_key, sum(minutes_temp_excursion) exc_min, max(max_temp_c) max_t
            FROM fact_thermal_exposure_hourly WHERE asset_type = 'WarehouseZone' GROUP BY 1, 2),
        -- a lot in a zone without its own logger takes the WORST monitored zone of the same type
        -- in the same warehouse that day (conservative proxy for recall decisions)
        area_day AS (
            SELECT z.warehouse_id, z.zone_type, d.date_key, max(d.exc_min) exc_min, max(d.max_t) max_t
            FROM zone_day d JOIN dim_storage_zone z USING (zone_key) GROUP BY ALL),
        lot_store AS (
            SELECT f.lot_key, any_value(f.zone_key) zone_key, count(*) n_days,
                   sum(coalesce(z.exc_min, a.exc_min, 0)) exc_min, max(coalesce(z.max_t, a.max_t)) max_t
            FROM fact_inventory_snapshot f
            JOIN dim_storage_zone fz ON fz.zone_key = f.zone_key
            LEFT JOIN zone_day z ON z.zone_key = f.zone_key AND z.date_key = f.snapshot_date_key
            LEFT JOIN area_day a ON a.warehouse_id = fz.warehouse_id AND a.zone_type = fz.zone_type AND a.date_key = f.snapshot_date_key
            WHERE f.opening_packs > 0 OR f.closing_packs > 0 GROUP BY 1),
        latest AS (
            SELECT lot_key, closing_packs FROM fact_inventory_snapshot
            WHERE snapshot_date_key = (SELECT max(snapshot_date_key) FROM fact_inventory_snapshot)),
        sold AS (SELECT warehouse_lot_id, sum(quantity_packs) packs FROM fact_sales GROUP BY 1)
        SELECT s.production_batch_id, s.shipment_id, s.line_no, s.medicine_key, s.vehicle_key, s.carrier_key,
               l.lot_key, s.destination_warehouse_key, ls.zone_key, s.dispatch_date_key, s.delivery_date_key,
               s.shipped_packs, s.received_packs,
               round(t.mon_h, 1), round(t.exc_min, 1), t.shocks, t.max_t,
               ls.n_days, round(ls.exc_min, 1), ls.max_t, coalesce(lt.closing_packs, 0), coalesce(so.packs, 0),
               CASE WHEN t.vehicle_key IS NULL THEN 'No transit telemetry'
                    WHEN (t.exc_min > 0 OR t.shocks > 0) AND ls.exc_min > 0 THEN 'Transit + storage excursion'
                    WHEN t.exc_min > 0 OR t.shocks > 0 THEN 'Transit excursion'
                    WHEN ls.exc_min > 0 THEN 'Storage excursion'
                    ELSE 'Clean' END,
               round((coalesce(t.exc_min, 0) + coalesce(ls.exc_min, 0)) / 60, 1),
               CASE WHEN coalesce(t.exc_min, 0) + coalesce(ls.exc_min, 0) > {RISK_HIGH_H} * 60 THEN 'High'
                    WHEN coalesce(t.exc_min, 0) + coalesce(ls.exc_min, 0) > {RISK_LOW_H} * 60 OR coalesce(t.shocks, 0) >= 2 THEN 'Medium'
                    WHEN coalesce(t.exc_min, 0) + coalesce(ls.exc_min, 0) > 0 OR coalesce(t.shocks, 0) > 0 THEN 'Low'
                    ELSE 'None' END
        FROM fact_shipment_delivery s
        LEFT JOIN transit t USING (vehicle_key)
        LEFT JOIN dim_lot l ON l.inbound_shipment_id = s.shipment_id AND l.inbound_line_no = s.line_no
        LEFT JOIN lot_store ls ON ls.lot_key = l.lot_key
        LEFT JOIN latest lt ON lt.lot_key = l.lot_key
        LEFT JOIN sold so ON so.warehouse_lot_id = l.lot_id""")
    return con.execute("SELECT count(*) FROM fact_batch_trace").fetchone()[0]


def build_gold(con):
    for c in ("event_date_key", "device_key"):
        con.execute(f"CREATE INDEX IF NOT EXISTS ix_fsr_{c} ON fact_sensor_reading ({c})")
    pq = WAREHOUSE_DIR / "parquet" / "fact_thermal_exposure_hourly"
    pq.parent.mkdir(parents=True, exist_ok=True)
    con.execute(f"""COPY (SELECT *, year(hour_ts) exposure_year, month(hour_ts) exposure_month FROM fact_thermal_exposure_hourly)
                    TO '{pq.as_posix()}' (FORMAT PARQUET, PARTITION_BY (exposure_year, exposure_month), OVERWRITE_OR_IGNORE)""")


# ============================================================================ data quality
DQ_CHECKS = {
    "one_row_per_reading": "SELECT count(*), count(*) - count(DISTINCT sensor_reading_id) FROM fact_sensor_reading",
    "reading_has_location": """SELECT count(*), count(*) FILTER (WHERE (asset_type = 'WarehouseZone' AND zone_key IS NULL)
                               OR (asset_type = 'Shipment' AND vehicle_key IS NULL)) FROM fact_sensor_reading""",
    "readings_have_medicine_limits": "SELECT count(*), count(*) FILTER (WHERE limit_min_c IS NULL OR limit_max_c IS NULL) FROM fact_sensor_reading",
    "limits_are_valid_ranges": "SELECT count(*), count(*) FILTER (WHERE limit_min_c >= limit_max_c) FROM fact_sensor_reading",
    "hourly_minutes_within_hour": "SELECT count(*), count(*) FILTER (WHERE minutes_monitored > 60.01 OR minutes_temp_excursion > minutes_monitored + 0.01) FROM fact_thermal_exposure_hourly",
    "one_row_per_device_hour": "SELECT count(*), count(*) - count(DISTINCT (device_key, hour_ts)) FROM fact_thermal_exposure_hourly",
    "otif_equals_on_time_and_in_full": "SELECT count(*), count(*) FILTER (WHERE otif <> on_time * in_full) FROM fact_shipment_delivery",
    "received_plus_damaged_short_equals_shipped": """SELECT count(*), count(*) FILTER (WHERE received_packs + damaged_packs + short_packs <> shipped_packs)
                                                     FROM fact_shipment_delivery""",
    "every_shipment_line_traced": "SELECT (SELECT count(*) FROM fact_shipment_delivery), (SELECT count(*) FROM fact_shipment_delivery) - count(*) FROM fact_batch_trace",
}


def run_dq(con, refresh_id, stats) -> list[dict]:
    res = []
    for name, sql in DQ_CHECKS.items():
        n, bad = con.execute(sql).fetchone()
        res.append({"check_name": name, "rows_checked": n, "rows_failed": bad, "passed": bad == 0, "details": None})
    dropped = stats.get("new_readings", 0) - stats.get("fact_reading_inserted", 0)
    res.append({"check_name": "all_new_readings_loaded", "rows_checked": stats.get("new_readings", 0), "rows_failed": max(dropped, 0),
                "passed": dropped <= 0, "details": "rows with no device/profile match or duplicates"})
    n, agree, src, der = con.execute("""SELECT count(*), count(*) FILTER (WHERE source_breach = any_breach), sum(source_breach), sum(any_breach)
                                        FROM fact_sensor_reading""").fetchone()
    res.append({"check_name": "device_breach_flag_vs_medicine_rule (info)", "rows_checked": n, "rows_failed": n - agree, "passed": True,
                "details": f"device flagged {src} readings, medicine-limit rule flags {der}"})
    no_tel, n_ship = con.execute("SELECT count(*) FILTER (WHERE logger_device_id IS NULL), count(*) FROM dim_vehicle").fetchone()
    res.append({"check_name": "shipments_without_telemetry (info)", "rows_checked": n_ship, "rows_failed": no_tel, "passed": True,
                "details": "shipments with no IoT logger readings (traceability gap)"})
    exc_flag = con.execute("""SELECT count(DISTINCT s.shipment_id) FROM fact_shipment_delivery s
                              JOIN fact_batch_trace t USING (shipment_id, line_no)
                              WHERE s.source_excursion_flag = 'N' AND t.transit_excursion_minutes > 0""").fetchone()[0]
    res.append({"check_name": "tms_excursion_flag_vs_telemetry (info)", "rows_checked": n_ship, "rows_failed": exc_flag, "passed": True,
                "details": "shipments the TMS marks as no excursion but whose logger shows minutes out of range"})
    with pg_conn() as conn, conn.cursor() as cur:
        for r in res:
            cur.execute("INSERT INTO ops.eet_dq_check (refresh_id, check_name, rows_checked, rows_failed, passed, details)"
                        " VALUES (%s,%s,%s,%s,%s,%s)", (refresh_id, r["check_name"], r["rows_checked"], r["rows_failed"], r["passed"], r["details"]))
    return res


# ============================================================================ driver
def run_transform(refresh_id: int | None = None) -> dict:
    started = datetime.now(timezone.utc)
    t0 = time.perf_counter()
    pending = _pending()
    stats: dict = {"pending_extracts": [p[0] for p in pending]}
    con = duck_conn()
    try:
        con.execute((SQL_DIR / "50_eet_mart_ddl.sql").read_text())
        for t in ("dim_medicine", "dim_warehouse", "dim_storage_zone", "ref_shipment_line", "fact_inventory_snapshot"):
            if not _exists(con, t) or con.execute(f"SELECT count(*) FROM {t}").fetchone()[0] == 0:
                raise RuntimeError(f"{t} is empty - run the SDI and IER transforms (sdi_03, ier_02) first")
        load_reference(con)
        load_dim_hour(con)
        con.execute("BEGIN TRANSACTION")
        load_dim_carrier_vehicle(con)
        stats["new_readings"] = 0
        if pending:
            ids = ",".join(str(p[0]) for p in pending)
            lo, hi = min(p[1] for p in pending), max(p[2] for p in pending)
            # partition pruning: only the event_date folders of the pending extracts are opened
            con.execute(f"""CREATE OR REPLACE TEMP TABLE new_iot AS
                            SELECT * EXCLUDE (_event_created_at, _ingested_at),
                                   ("EventTimestampUTC" AT TIME ZONE 'UTC') ts, ("IngestionTimestampUTC" AT TIME ZONE 'UTC') its
                            FROM read_parquet('{EXTRACT_DIR.as_posix()}/*/*.parquet', hive_partitioning=true)
                            WHERE event_date BETWEEN DATE '{lo}' AND DATE '{hi}' AND extract_id IN ({ids})
                              AND "TemperatureC" IS NOT NULL""")
            stats["new_readings"] = con.execute("SELECT count(*) FROM new_iot").fetchone()[0]
        if stats["new_readings"]:
            load_missing_zones(con)
            load_dim_device(con)
            con.execute(CLASSIFY)
            load_dim_profile(con)
            stats["fact_reading_inserted"] = load_fact_reading(con)
            cutoff = con.execute("SELECT strftime(date_trunc('hour', min(ts)), '%Y-%m-%d %H:%M:%S') FROM new_iot").fetchone()[0]
            con.execute("CREATE OR REPLACE TEMP TABLE touched AS SELECT DISTINCT d.device_key FROM new_iot n JOIN dim_device d ON d.device_id = n.\"DeviceID\"")
            update_intervals(con, cutoff)
            stats["hourly_rows_rebuilt"] = build_hourly(con, cutoff)
        stats["shipment_lines"] = build_shipment_fact(con)
        stats["trace_rows"] = build_trace_fact(con)
        con.execute("COMMIT")
        if stats["new_readings"]:
            build_gold(con)
        for t in ("fact_sensor_reading", "fact_thermal_exposure_hourly", "dim_device", "dim_vehicle"):
            stats[f"{t}_total"] = con.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
        stats["event_to"] = str(con.execute("SELECT max(event_ts) FROM fact_sensor_reading").fetchone()[0])
        dq = run_dq(con, refresh_id, stats)
        stats["dq_failed"] = [r["check_name"] for r in dq if not r["passed"]]
    finally:
        con.close()
    with pg_conn() as conn, conn.cursor() as cur:
        if stats["pending_extracts"]:
            cur.execute("UPDATE ops.eet_extract_log SET status = 'LOADED', loaded_at = now() WHERE extract_id = ANY(%s)",
                        (stats["pending_extracts"],))
        stats["duration_s"] = round(time.perf_counter() - t0, 2)
        cur.execute("INSERT INTO ops.pipeline_run (refresh_id, step, started_at, ended_at, status, details)"
                    " VALUES (%s,'transform_eet_mart',%s,now(),%s,%s)",
                    (refresh_id, started, "FAILED" if stats["dq_failed"] else "SUCCESS", json.dumps(stats, default=str)))
    return stats


if __name__ == "__main__":
    print(extract())
    print(run_transform())

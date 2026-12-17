"""BI layer for Phase 3 (EET): publish the EET mart's BI tables from DuckDB to Postgres (schema "bi").

Same pattern as the SDI and IER publish steps: Grafana reads Postgres, so after every refresh the
pre-aggregated EET tables are copied there as one transaction (full replace). The step ends by
recording a storage snapshot, so the Storage dashboard also counts the new IoT rows.
"""
from __future__ import annotations

import time
from datetime import datetime, timezone
from pathlib import Path

from .db import copy_df_to_pg, duck_conn, pg_conn
from .publish_bi import _grant_reader

SQL_DIR = Path(__file__).parent / "sql"
RECENT_DAYS = 14
TABLES = ["eet_zone_daily", "eet_zone_hourly_recent", "eet_transit_daily", "eet_shipment", "eet_batch_trace", "eet_excursion_event"]

SQL = {
    "eet_zone_daily": """
        SELECT d.full_date AS day, w.warehouse_id, w.warehouse_name, w.region, z.zone_id, z.zone_type,
               any_value(h.limit_min_c) limit_min_c, any_value(h.limit_max_c) limit_max_c, sum(h.readings) readings,
               round(sum(h.minutes_monitored), 1) minutes_monitored, round(sum(h.minutes_temp_excursion), 1) minutes_temp_excursion,
               round(sum(h.minutes_humidity_excursion), 1) minutes_humidity_excursion, sum(h.breach_readings) breach_readings,
               sum(h.door_open_readings) door_open_readings, min(h.min_temp_c) min_temp_c,
               round(sum(h.avg_temp_c * h.minutes_monitored) / nullif(sum(h.minutes_monitored), 0), 2) avg_temp_c,
               max(h.max_temp_c) max_temp_c, max(h.max_humidity_pct) max_humidity_pct,
               round(10000 / -ln(sum(h.minutes_monitored * exp(-10000 / (h.mkt_c + 273.15))) / nullif(sum(h.minutes_monitored), 0)) - 273.15, 2) mkt_c
        FROM fact_thermal_exposure_hourly h JOIN dim_date d ON d.date_key = h.date_key
        JOIN dim_storage_zone z USING (zone_key) JOIN dim_warehouse w USING (warehouse_key)
        WHERE h.asset_type = 'WarehouseZone' GROUP BY ALL ORDER BY 1""",
    "eet_zone_hourly_recent": f"""
        SELECT h.hour_ts, w.warehouse_name, z.zone_id, z.zone_type, h.avg_temp_c, h.max_humidity_pct,
               h.minutes_temp_excursion, h.limit_min_c, h.limit_max_c
        FROM fact_thermal_exposure_hourly h JOIN dim_storage_zone z USING (zone_key) JOIN dim_warehouse w USING (warehouse_key)
        WHERE h.asset_type = 'WarehouseZone'
          AND h.hour_ts > (SELECT max(hour_ts) FROM fact_thermal_exposure_hourly WHERE asset_type = 'WarehouseZone') - INTERVAL {RECENT_DAYS} DAY
        ORDER BY 1""",
    "eet_transit_daily": """
        SELECT d.full_date AS day, v.carrier_name, v.transport_mode, v.cold_chain_required_flag,
               count(DISTINCT h.vehicle_key) shipments_in_transit, sum(h.readings) readings,
               round(sum(h.minutes_monitored), 1) minutes_monitored, round(sum(h.minutes_temp_excursion), 1) minutes_temp_excursion,
               round(sum(h.minutes_humidity_excursion), 1) minutes_humidity_excursion, sum(h.shock_events) shock_events,
               sum(h.door_open_readings) door_open_readings, max(h.max_temp_c) max_temp_c, max(h.max_shock_g) max_shock_g,
               round(10000 / -ln(sum(h.minutes_monitored * exp(-10000 / (h.mkt_c + 273.15))) / nullif(sum(h.minutes_monitored), 0)) - 273.15, 2) mkt_c
        FROM fact_thermal_exposure_hourly h JOIN dim_date d ON d.date_key = h.date_key JOIN dim_vehicle v USING (vehicle_key)
        WHERE h.asset_type = 'Shipment' GROUP BY ALL ORDER BY 1""",
    "eet_shipment": """
        WITH tel AS (
            SELECT vehicle_key, sum(minutes_monitored) / 60 mon_h, sum(minutes_temp_excursion) exc, sum(shock_events) shocks,
                   max(max_temp_c) max_t,
                   10000 / -ln(sum(minutes_monitored * exp(-10000 / (mkt_c + 273.15))) / nullif(sum(minutes_monitored), 0)) - 273.15 mkt
            FROM fact_thermal_exposure_hourly WHERE asset_type = 'Shipment' GROUP BY 1)
        SELECT s.shipment_id, min(dd.full_date) dispatch_date, min(pd.full_date) promised_date, max(ad.full_date) delivery_date,
               date_trunc('month', max(ad.full_date))::DATE delivery_month, any_value(v.carrier_name) carrier_name,
               any_value(v.transport_mode) transport_mode, any_value(v.cold_chain_required_flag) cold_chain_required_flag,
               any_value(s.origin_plant_id) origin_plant_id, any_value(w.warehouse_name) destination_warehouse,
               count(*) lines, sum(s.on_time) on_time_lines, sum(s.in_full) in_full_lines, sum(s.otif) otif_lines,
               sum(s.shipped_packs) shipped_packs, sum(s.received_packs) received_packs, sum(s.damaged_packs) damaged_packs,
               sum(s.short_packs) short_packs, max(s.distance_miles) distance_miles, max(s.transit_hours) transit_hours,
               max(s.delay_days) delay_days, round(sum(s.freight_cost_usd), 2) freight_cost_usd,
               round(sum(s.freight_cost_usd) / nullif(sum(s.shipped_packs), 0), 4) freight_cost_per_pack_usd,
               round(sum(s.freight_cost_usd) / nullif(max(s.distance_miles), 0), 4) freight_cost_per_mile_usd,
               string_agg(DISTINCT s.exception_reason, ', ') FILTER (WHERE s.exception_reason <> 'None') exception_reason,
               any_value(v.logger_device_id) logger_device_id, round(any_value(t.mon_h), 1) monitored_hours,
               round(least(100, 100 * any_value(t.mon_h) / nullif(max(s.transit_hours), 0)), 1) telemetry_coverage_pct,
               round(coalesce(any_value(t.exc), 0), 1) minutes_temp_excursion, coalesce(any_value(t.shocks), 0) shock_events,
               any_value(t.max_t) max_temp_c, round(any_value(t.mkt), 2) mkt_c, max(s.source_excursion_flag) tms_excursion_flag
        FROM fact_shipment_delivery s
        LEFT JOIN dim_vehicle v USING (vehicle_key) LEFT JOIN tel t USING (vehicle_key)
        LEFT JOIN dim_warehouse w ON w.warehouse_key = s.destination_warehouse_key
        LEFT JOIN dim_date dd ON dd.date_key = s.dispatch_date_key LEFT JOIN dim_date pd ON pd.date_key = s.promised_date_key
        LEFT JOIN dim_date ad ON ad.date_key = s.delivery_date_key
        GROUP BY s.shipment_id ORDER BY 2""",
    "eet_batch_trace": """
        SELECT t.production_batch_id, m.medicine_id, m.generic_name, m.cold_chain_flag, s.origin_plant_id,
               t.shipment_id, t.line_no, v.carrier_name, v.transport_mode, dd.full_date dispatch_date, ad.full_date delivery_date,
               l.lot_id, w.warehouse_name, z.zone_id, t.packs_received, t.transit_monitored_hours, t.transit_excursion_minutes,
               t.transit_shock_events, t.transit_max_temp_c, t.storage_days, t.storage_excursion_minutes, t.storage_max_temp_c,
               t.packs_on_hand_latest, t.packs_sold, t.exposure_status,
               t.excursion_hours_total, t.excursion_risk
        FROM fact_batch_trace t
        JOIN fact_shipment_delivery s USING (shipment_id, line_no)
        LEFT JOIN dim_medicine m ON m.medicine_key = t.medicine_key LEFT JOIN dim_vehicle v ON v.vehicle_key = t.vehicle_key
        LEFT JOIN dim_lot l ON l.lot_key = t.lot_key LEFT JOIN dim_warehouse w ON w.warehouse_key = t.warehouse_key
        LEFT JOIN dim_storage_zone z ON z.zone_key = t.zone_key
        LEFT JOIN dim_date dd ON dd.date_key = t.dispatch_date_key LEFT JOIN dim_date ad ON ad.date_key = t.delivery_date_key
        ORDER BY dd.full_date""",
    "eet_excursion_event": """
        SELECT r.event_ts, r.asset_type, coalesce(z.zone_id, v.shipment_id) location, w.warehouse_name, v.carrier_name,
               concat_ws(', ', CASE WHEN r.temp_breach = 1 THEN 'Temperature' END, CASE WHEN r.humidity_breach = 1 THEN 'Humidity' END,
                         CASE WHEN r.shock_breach = 1 THEN 'Shock' END) breach_type,
               r.temperature_c, r.humidity_pct, r.shock_g, r.limit_min_c, r.limit_max_c, r.deviation_c, p.derived_severity severity,
               d.device_id
        FROM fact_sensor_reading r JOIN dim_reading_profile p USING (profile_key) JOIN dim_device d USING (device_key)
        LEFT JOIN dim_storage_zone z USING (zone_key) LEFT JOIN dim_warehouse w USING (warehouse_key)
        LEFT JOIN dim_vehicle v USING (vehicle_key)
        WHERE r.any_breach = 1 ORDER BY r.event_ts""",
}


def publish(refresh_id: int | None = None) -> dict:
    t0 = time.perf_counter()
    con = duck_conn(read_only=True)
    try:
        frames = {t: con.execute(SQL[t]).df() for t in TABLES}
        status = con.execute("""SELECT min(event_ts), max(event_ts), count(*), sum(any_breach),
                                       (SELECT count(*) FROM fact_thermal_exposure_hourly),
                                       (SELECT count(DISTINCT shipment_id) FROM fact_shipment_delivery),
                                       (SELECT count(*) FROM fact_shipment_delivery) FROM fact_sensor_reading""").fetchone()
        zone_to = con.execute("SELECT max(event_ts) FROM fact_sensor_reading WHERE asset_type = 'WarehouseZone'").fetchone()[0]
    finally:
        con.close()
    with pg_conn() as conn, conn.cursor() as cur:
        cur.execute((SQL_DIR / "32_eet_bi_ddl.sql").read_text())
        cur.execute("TRUNCATE " + ", ".join(f"bi.{t}" for t in TABLES))
        for t in TABLES:
            # DuckDB sums of integers come back as floats in pandas: match the Postgres integer columns
            cur.execute("SELECT column_name FROM information_schema.columns WHERE table_schema = 'bi' AND table_name = %s "
                        "AND data_type IN ('integer', 'bigint')", (t,))
            df = frames[t]
            for (col,) in cur.fetchall():
                if col in df.columns:
                    df[col] = df[col].round().astype("Int64")
            copy_df_to_pg(conn, df, f"bi.{t}")
        r_from, r_to, n, breaches, hourly, ships, lines = status
        cur.execute("INSERT INTO bi.eet_refresh_status VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                    (refresh_id, datetime.now(timezone.utc), r_from, r_to, n, hourly, ships, lines, int(breaches or 0)))
        _grant_reader(cur)
    from .storage_metrics import collect
    collect(refresh_id)
    return {"refresh_id": refresh_id, "readings_to": str(r_to), "zone_readings_to": str(zone_to), **{t: len(f) for t, f in frames.items()},
            "duration_s": round(time.perf_counter() - t0, 2)}


if __name__ == "__main__":
    print(publish())

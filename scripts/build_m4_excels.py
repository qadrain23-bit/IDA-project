"""Builds the two Milestone 4 (EET) Excel deliverables from the LIVE warehouse.

  docs/Milestone.4.EET.DWH.Excel.xlsx  - star schema, data dictionary, rules, refresh log, micro-batches, DQ, limits, samples
  docs/Milestone.4.EET.BI.Excel.xlsx   - dashboard catalog, KPIs per refresh, zone heatmap, carrier scorecard, traceability

Run after refresh 2 (inside the Airflow container, so it reads your own run):
  docker compose exec airflow-scheduler pip install --user openpyxl matplotlib
  docker compose exec airflow-scheduler python /opt/pipeline/scripts/build_m4_excels.py
Key numbers are Excel formulas over the exported rows, so they recalculate if a row is changed.
"""
import sys
from pathlib import Path

from openpyxl import Workbook
from openpyxl.formatting.rule import ColorScaleRule
from openpyxl.styles import Font

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))
from build_m3_excels import F, GROUP, df_rows, sheet, table  # noqa: E402
from pipeline.db import duck_conn, pg_query_df  # noqa: E402
from pipeline import eet_microbatch as M, eet_transform as T  # noqa: E402

DOCS = ROOT / "docs"
BOLD = Font(name=F, size=10, bold=True)


def overview(wb, title, lines):
    ws = wb.active
    ws.title = "Overview"
    rows = [(title, True), (GROUP, False), ("Course: Intelligent Data Architectures (Fall 2026), IBA Karachi", False), ("", False)] + lines
    for i, (t, b) in enumerate(rows, 1):
        ws.cell(i, 1, t).font = Font(name=F, size=14 if i == 1 else 10, bold=b, color="1F3A5F" if b else "000000")
    ws.column_dimensions["A"].width = 125


def load_refresh_map(con):
    """sensor reading load_id -> refresh that delivered it (micro-batches carry it; the rest is the refresh-0 batch load)."""
    mb = pg_query_df("SELECT batch_id, refresh_id FROM ops.eet_microbatch_log WHERE status = 'SUCCESS'")
    con.execute("CREATE OR REPLACE TEMP TABLE load_ref (load_id BIGINT, refresh_id INTEGER)")
    if len(mb):
        con.executemany("INSERT INTO load_ref VALUES (?, ?)", mb.astype(object).values.tolist())


# ============================================================================ DWH workbook
TABLE_INFO = {
    "dim_date": ("Dimension (conformed, role-playing)", "one calendar day", "date_key", "static", "shared with SDI + IER"),
    "dim_hour": ("Dimension (time of day)", "one hour 0-23 (UTC)", "hour_key", "static", "generated"),
    "dim_medicine": ("Dimension (conformed, SCD Type 2)", "one version of a medicine", "medicine_key", "Type 2", "01_master (SDI transform)"),
    "dim_warehouse": ("Dimension (conformed, Type 1)", "one warehouse", "warehouse_key", "Type 1", "04_warehouse (IER transform)"),
    "dim_storage_zone": ("Dimension (conformed, Type 1)", "one storage zone", "zone_key", "Type 1; EET adds monitored zones without lots", "04_warehouse + 07_iot"),
    "dim_lot": ("Dimension (conformed, Type 1)", "one warehouse lot + batch + inbound line", "lot_key", "Type 1", "04 + 02 + 03 (IER transform)"),
    "dim_device": ("Dimension (Type 1)", "one IoT logger", "device_key", "Type 1 (first/last reading updated)", "07_iot"),
    "dim_carrier": ("Dimension (Type 1)", "one carrier", "carrier_key", "Type 1", "03_delivery"),
    "dim_vehicle": ("Dimension (Type 1)", "one sealed transport unit (SSCC + seal) = one shipment", "vehicle_key", "Type 1 (logger linked when it reports)", "03_delivery + 07_iot"),
    "dim_reading_profile": ("Junk dimension", "one combination of reading flags", "profile_key", "insert-only", "07_iot + derived severity"),
    "fact_sensor_reading": ("Fact - transaction", "one sensor reading", "sensor_reading_id; FKs to all dims", "append (incremental, watermark)", "07_iot via micro-batch + bronze parquet"),
    "fact_thermal_exposure_hourly": ("Fact - periodic snapshot", "one device x one hour", "(device_key, hour_ts)", "rebuilt for new hours of touched devices", "fact_sensor_reading"),
    "fact_shipment_delivery": ("Fact - accumulating snapshot", "one shipment line", "(shipment_id, line_no)", "rebuilt each refresh (late milestones update)", "03_delivery"),
    "fact_batch_trace": ("Fact - traceability (derived)", "one batch on one shipment line = one lot", "(shipment_id, line_no)", "rebuilt each refresh", "all EET facts + IER snapshots + SDI sales"),
}
EET_TABLES = ["dim_hour", "dim_device", "dim_carrier", "dim_vehicle", "dim_reading_profile", "fact_sensor_reading",
              "fact_thermal_exposure_hourly", "fact_shipment_delivery", "fact_batch_trace"]
COLUMN_NOTES = {
    "limit_min_c": "lowest allowed temperature = strictest (highest) minimum of the medicines the zone/shipment protects",
    "limit_max_c": "highest allowed temperature = strictest (lowest) maximum of those medicines",
    "limit_max_humidity": "max relative humidity of those medicines",
    "temp_breach": "1 if temperature < limit_min_c or > limit_max_c",
    "humidity_breach": "1 if humidity > limit_max_humidity",
    "shock_breach": f"1 if a shipment reading has shock >= {T.SHOCK_LIMIT_G} g",
    "source_breach": "ThresholdBreachFlag as sent by the device (compared with our rule in the DQ checks)",
    "deviation_c": "degrees outside the allowed range (0 if inside)",
    "interval_min": f"minutes the reading stands for = gap to the device's next reading, capped at {T.MAX_GAP_FACTOR} x its cadence",
    "minutes_temp_excursion": "minutes of the hour covered by out-of-range readings",
    "minutes_monitored": "minutes of the hour covered by any reading (<= 60)",
    "mkt_c": "mean kinetic temperature, dH/R = 10,000 K: -10000 / ln(time-weighted mean of exp(-10000/T)) - 273.15",
    "otif": "1 if the line was On Time AND In Full (OTIFFlag)",
    "delay_days": "actual delivery date - promised date",
    "freight_cost_per_mile_usd": "freight cost / distance",
    "storage_excursion_minutes": "zone excursion minutes on the days the lot had stock (zones without a logger: worst monitored zone of that type)",
    "transit_excursion_minutes": "temperature minutes out of range on the shipment's logger",
    "excursion_risk": f"None / Low (< {T.RISK_LOW_H} h) / Medium ({T.RISK_LOW_H}-{T.RISK_HIGH_H} h or 2+ shocks) / High (> {T.RISK_HIGH_H} h)",
    "exposure_status": "where the exposure happened: Clean / Transit / Storage / Transit + storage / No transit telemetry",
    "source_refresh_id": "lineage: refresh whose file delivered the line (0 = original data)",
    "load_id": "micro-batch (or batch load) that delivered the reading (lineage)",
    "packs_sold": "packs sold from the lot (SDI fact_sales.warehouse_lot_id)",
    "logger_device_id": "NULL = the shipment has no telemetry",
}
RULES = [
    ("Micro-batch schedule", f"eet_01_iot_microbatch every 5 minutes; one micro-batch = {M.WINDOW_HOURS} h of sensor event time; a 5-min tick "
                             f"loads at most {M.MAX_BATCHES_PER_TICK} windows; a refresh run drains the whole feed", "dags/eet_01_iot_microbatch.py"),
    ("Tick waits for batch files", "a scheduled tick skips while batch files are still in landing (their shipments' limits are not known yet)", "eet_microbatch.run"),
    ("Resume point", "ops.eet_feed_file.rows_done; a stopped run continues at the next window, nothing is loaded twice", "ops.eet_feed_file"),
    ("Dynamic range validation", "allowed range of a reading = strictest range of the MEDICINES it protects: zone -> medicines of lots stored there; "
                                 "shipment -> medicines on its lines (master data, latest version); device setting only if neither is known", "staging.iot_location_limits"),
    ("Zones without lots", "a monitored zone that never held a lot (cold rooms of WH001-WH005) uses the range of its medicine class (cold 2-8 C / ambient 15-25 C)", "iot_location_limits"),
    ("Shock breach", f"shipment reading with shock >= {T.SHOCK_LIMIT_G} g", "fact_sensor_reading.shock_breach"),
    ("Severity", f"Critical if >= {T.CRITICAL_DEVIATION_C} C outside the range or shock >= {T.CRITICAL_SHOCK_G} g; Warning for any other breach", "ops.eet_alert / dim_reading_profile"),
    ("Exposure interval", f"a reading stands for the time until the device's next reading, capped at {T.MAX_GAP_FACTOR} x its normal cadence "
                          "(zones 3 h, trucks 30-60 min); conservative: one bad reading = the whole interval", "interval_min"),
    ("Hourly thermal exposure", "each reading's interval is spread over the clock hours it covers; minutes out of range summed per device x hour", "fact_thermal_exposure_hourly"),
    ("Mean kinetic temperature", "MKT = -(dH/R) / ln(sum(w x exp(-(dH/R)/T_K)) / sum(w)) - 273.15, dH/R = 10,000 K, w = minutes", "mkt_c"),
    ("OTIF", "share of shipment lines with OTIFFlag = Y (on time AND in full); on time and in full shown separately", "fact_shipment_delivery"),
    ("Freight cost efficiency", "USD per pack = freight cost / shipped packs; USD per mile = freight cost / distance", "bi.eet_shipment"),
    ("Storage exposure of a lot", "sum of its zone's excursion minutes on days the lot had stock; zones without their own logger (10 of 12 ambient zones "
                                  "per warehouse) take the worst monitored zone of the same type in that warehouse that day", "fact_batch_trace"),
    ("Excursion risk", f"cumulative transit + storage hours out of range: None 0 / Low < {T.RISK_LOW_H} h / Medium {T.RISK_LOW_H}-{T.RISK_HIGH_H} h "
                       f"or 2+ shocks / High > {T.RISK_HIGH_H} h -> QA review", "fact_batch_trace.excursion_risk"),
    ("Partitioning", "bronze: eet_extract/iot/event_date=YYYY-MM-DD; gold parquet: fact_thermal_exposure_hourly by year/month", "data/warehouse"),
    ("Telemetry backfill (generator)", "the source IoT export ends 31 Dec 2025, so the 30 source shipments dispatched in Jan 2026 get their logger "
                                       "data with the January feed (refresh 1)", "generator.gen_iot"),
]


def build_dwh(con):
    wb = Workbook()
    overview(wb, "Milestone 4 - End-to-End Traceability & Cold-Chain (EET) Data Warehouse", [
        ("Sources: 03_manufacturer_delivery_data, 04_warehouse_data, 07_iot_streaming_data + conformed Dim_Medicine, Dim_Warehouse, Dim_Lot", False),
        ("Pipeline: data/iot_feed -> eet_01_iot_microbatch (every 5 min, Postgres staging + alerts) -> eet_02_transform_mart (bronze parquet per "
         "event date -> DuckDB star schema) -> eet_03_publish_bi (Postgres bi -> Grafana)", False),
        ("All numbers are read from the warehouse by scripts/build_m4_excels.py after refresh 2.", False), ("", False),
        ("Sheets", True),
        ("Star_Schema - tables, grain, keys, row counts", False), ("Data_Dictionary - every EET column with type and meaning", False),
        ("Business_Rules - validation, exposure and risk rules (assumptions)", False),
        ("Refresh_Log - micro-batches, extracts and mart size per refresh (totals are formulas)", False),
        ("Micro_Batches - every micro-batch with formula throughput and rejection rate", False),
        ("DQ_Checks - data-quality results per refresh", False), ("Location_Limits - allowed range per zone and per shipment", False),
        ("Hourly_Check - 200 hourly rows with formulas re-checking excursion share and the stored values", False),
        ("Samples - readings, shipment lines, trace rows", False)])

    ws = sheet(wb, "Star_Schema", "EET star schema (fact constellation with the SDI and IER marts)",
               "Conformed dimensions are shared, so cold-chain exposure, inventory and sales can be analysed together.")
    rows = [[t, *info, con.execute(f"SELECT count(*) FROM {t}").fetchone()[0]] for t, info in TABLE_INFO.items()]
    table(ws, 4, ["Table", "Type", "Grain", "Keys", "Load / history", "Source", "Rows"], rows,
          widths={"Grain": 40, "Source": 40, "Keys": 32, "Load / history": 36}, fmt={"Rows": "#,##0"})

    ws = sheet(wb, "Data_Dictionary", "Data dictionary - EET tables")
    cols = con.execute(f"""SELECT table_name, column_name, data_type FROM information_schema.columns
                           WHERE table_name IN ({",".join(f"'{t}'" for t in EET_TABLES)}) ORDER BY table_name, ordinal_position""").fetchall()
    table(ws, 4, ["Table", "Column", "Type", "Meaning"], [[t, c, d, COLUMN_NOTES.get(c, "")] for t, c, d in cols], widths={"Meaning": 95})

    ws = sheet(wb, "Business_Rules", "Validation, exposure and risk rules (assumptions)",
               "Thresholds are constants at the top of src/pipeline/eet_transform.py and eet_microbatch.py.")
    table(ws, 4, ["Rule", "Definition", "Where"], [list(r) for r in RULES], widths={"Definition": 100, "Rule": 30, "Where": 32})

    # ---- refresh log with formula totals
    ws = sheet(wb, "Refresh_Log", "What each refresh loaded (refresh 0 = historical IoT file through batch ingestion)")
    mb = pg_query_df("""SELECT refresh_id, count(*) n, sum(readings_read) rd, sum(readings_loaded) ld, sum(readings_rejected) rj,
                               sum(breach_readings) br, sum(critical_alerts) cr, sum(late_arrivals) late, sum(duration_s)::float s
                        FROM ops.eet_microbatch_log WHERE status = 'SUCCESS' GROUP BY 1""").set_index("refresh_id")
    b0 = pg_query_df("SELECT rows_read, rows_loaded, rows_rejected, duration_s::float s FROM ops.batch_load_log WHERE source_key = 'iot' AND refresh_id = 0 AND status = 'SUCCESS'")
    ex = pg_query_df("SELECT refresh_id, rows_extracted, partitions, duration_s::float s FROM ops.eet_extract_log ORDER BY extract_id").set_index("refresh_id")
    tr = pg_query_df("""SELECT refresh_id, (details->>'fact_sensor_reading_total')::int r, (details->>'fact_thermal_exposure_hourly_total')::int h,
                               (details->>'shipment_lines')::int l, (details->>'dim_vehicle_total')::int v, (details->>'duration_s')::float s
                        FROM ops.pipeline_run WHERE step = 'transform_eet_mart' ORDER BY run_id""").drop_duplicates("refresh_id", keep="last").set_index("refresh_id")
    load_refresh_map(con)
    br0, cr0, late0 = con.execute("""SELECT sum(r.any_breach), count(*) FILTER (WHERE p.derived_severity = 'Critical'),
                                            count(*) FILTER (WHERE p.late_arrival_flag = 'Y')
                                     FROM fact_sensor_reading r JOIN dim_reading_profile p USING (profile_key)
                                     WHERE r.load_id NOT IN (SELECT load_id FROM load_ref)""").fetchone()
    rows = []
    for i, rid in enumerate(sorted(tr.index), 5):
        if rid == 0 and len(b0):     # historical file: range check done in the transform (same medicine rule)
            path, n, rd, ld, rj, br, cr, late, s = "batch file", 1, *b0.iloc[0][["rows_read", "rows_loaded", "rows_rejected"]], br0, cr0, late0, b0.iloc[0]["s"]
        elif rid in mb.index:
            m = mb.loc[rid]
            path, n, rd, ld, rj, br, cr, late, s = "micro-batch", m.n, m.rd, m.ld, m.rj, m.br, m.cr, m.late, m.s
        else:
            continue
        rows.append([rid, path, n, rd, ld, rj, f"=IF(D{i}>0,F{i}/D{i},0)", br, cr, late, s, ex.loc[rid, "partitions"] if rid in ex.index else None,
                     tr.loc[rid, "r"], tr.loc[rid, "h"], tr.loc[rid, "l"], tr.loc[rid, "v"], tr.loc[rid, "s"]])
    end = table(ws, 4, ["Refresh", "Ingestion path", "Micro-batches", "Readings read", "Readings loaded", "Rejected", "Rejected % (formula)",
                        "Breaches (medicine rule)", "Critical alerts", "Late arrivals", "Ingestion seconds", "event_date partitions",
                        "fact_sensor_reading rows after", "hourly exposure rows after", "shipment lines after", "vehicles after",
                        "Transform seconds"], rows,
                fmt={"Rejected % (formula)": "0.00%", "Readings read": "#,##0", "Readings loaded": "#,##0", "Ingestion seconds": "0.00",
                     "fact_sensor_reading rows after": "#,##0", "hourly exposure rows after": "#,##0", "Transform seconds": "0.00"})
    t = end + 1
    ws.cell(t, 1, "Total").font = BOLD
    for col in "CDEFHIJK":
        ws[f"{col}{t}"] = f"=SUM({col}5:{col}{end})"
        ws[f"{col}{t}"].font, ws[f"{col}{t}"].number_format = BOLD, "#,##0"
    ws[f"G{t}"] = f"=IF(D{t}>0,F{t}/D{t},0)"
    ws[f"G{t}"].font, ws[f"G{t}"].number_format = BOLD, "0.00%"
    ws.cell(t + 1, 1, "Check: loaded rows of all refreshes = fact_sensor_reading rows after refresh 2 ->").font = Font(name=F, size=9, italic=True)
    ws[f"M{t + 1}"] = f'=IF(E{t}=M{end},"match","CHECK")'
    ws.freeze_panes = None

    ws = sheet(wb, "Micro_Batches", "Every micro-batch (ops.eet_microbatch_log) - formula columns re-compute throughput and rejection rate")
    m = pg_query_df("""SELECT batch_id, refresh_id, run_mode, to_char(event_from AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI'),
                              to_char(event_to AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI'), readings_read, readings_loaded, readings_rejected,
                              breach_readings, critical_alerts, late_arrivals, avg_gateway_latency_s::float, duration_s::float
                       FROM ops.eet_microbatch_log WHERE status = 'SUCCESS' ORDER BY batch_id""")
    rows = [list(r) + [f"=IF(M{i}>0,G{i}/M{i},0)", f"=IF(F{i}>0,H{i}/F{i},0)"] for i, r in enumerate(df_rows(m), 5)]
    end = table(ws, 4, ["Batch id", "Refresh", "Mode", "Event from (UTC)", "Event to (UTC)", "Read", "Loaded", "Rejected", "Breaches",
                        "Critical", "Late arrivals", "Avg gateway latency s", "Seconds", "Readings/s (formula)", "Rejected % (formula)"],
                rows, fmt={"Readings/s (formula)": "#,##0", "Rejected % (formula)": "0.0%", "Seconds": "0.000"})
    ws.cell(end + 2, 1, "Overall readings/s").font = BOLD
    ws[f"N{end + 2}"] = f"=SUM(G5:G{end})/SUM(M5:M{end})"
    ws[f"N{end + 2}"].number_format, ws[f"N{end + 2}"].font = "#,##0", BOLD

    ws = sheet(wb, "DQ_Checks", "Data-quality checks run by eet_02_transform_mart (ops.eet_dq_check). '(info)' checks report, never fail.")
    dq = pg_query_df("""SELECT refresh_id, check_name, rows_checked, rows_failed, CASE WHEN passed THEN 'PASS' ELSE 'FAIL' END,
                               coalesce(details, '') FROM ops.eet_dq_check ORDER BY checked_at, check_name""")
    table(ws, 4, ["Refresh", "Check", "Rows checked", "Rows failed / flagged", "Result", "Details"], df_rows(dq),
          widths={"Details": 80, "Check": 40}, fmt={"Rows checked": "#,##0"})

    ws = sheet(wb, "Location_Limits", "Allowed range per location (staging.iot_location_limits, rebuilt every micro-batch run)")
    lim = pg_query_df("""SELECT asset_type, location_id, limit_min_c::float, limit_max_c::float, limit_max_humidity::float, medicines
                         FROM staging.iot_location_limits ORDER BY asset_type DESC, location_id""")
    table(ws, 4, ["Asset", "Zone / shipment", "Min C", "Max C", "Max RH %", "Medicines behind the range"], df_rows(lim))

    ws = sheet(wb, "Hourly_Check", "200 device-hours with excursions: formulas re-check the stored values")
    h = con.execute("""SELECT h.hour_ts, d.device_id, h.asset_type, h.readings, h.minutes_monitored, h.minutes_temp_excursion,
                              h.min_temp_c, h.max_temp_c, h.limit_min_c, h.limit_max_c
                       FROM fact_thermal_exposure_hourly h JOIN dim_device d USING (device_key)
                       WHERE h.minutes_temp_excursion > 0 ORDER BY h.hour_ts DESC LIMIT 200""").fetchall()
    rows = [list(r) + [f"=IF(E{i}>0,F{i}/E{i},0)", f'=IF(AND(F{i}<=E{i},E{i}<=60.01),"ok","CHECK")',
                       f'=IF(OR(G{i}<I{i},H{i}>J{i}),"ok","CHECK")'] for i, r in enumerate(h, 5)]
    end = table(ws, 4, ["Hour (UTC)", "Device", "Asset", "Readings", "Minutes monitored", "Minutes out of range", "Min C", "Max C",
                        "Allowed min", "Allowed max", "Share out (formula)", "Minutes within hour", "Out-of-range temp seen"], rows,
                fmt={"Hour (UTC)": "yyyy-mm-dd hh:mm", "Share out (formula)": "0%"})
    ws.cell(end + 2, 1, "Rows passing both checks:").font = BOLD
    ws[f"L{end + 2}"] = f'=COUNTIFS(L5:L{end},"ok",M5:M{end},"ok")&" / "&COUNTA(L5:L{end})'
    ws[f"L{end + 2}"].font = BOLD

    ws = sheet(wb, "Samples", "Joined samples: newest 100 readings, 60 shipment lines, 60 trace rows")
    r = con.execute("""SELECT r.event_ts, d.device_id, r.asset_type, coalesce(z.zone_id, v.shipment_id), r.temperature_c, r.humidity_pct, r.shock_g,
                              r.limit_min_c, r.limit_max_c, r.any_breach, p.derived_severity, p.limit_source, r.interval_min
                       FROM fact_sensor_reading r JOIN dim_device d USING (device_key) JOIN dim_reading_profile p USING (profile_key)
                       LEFT JOIN dim_storage_zone z USING (zone_key) LEFT JOIN dim_vehicle v USING (vehicle_key)
                       ORDER BY r.event_ts DESC LIMIT 100""").fetchall()
    end = table(ws, 4, ["Event (UTC)", "Device", "Asset", "Zone / shipment", "Temp C", "RH %", "Shock g", "Min C", "Max C", "Breach",
                        "Severity", "Limits from", "Interval min"], [list(x) for x in r], fmt={"Event (UTC)": "yyyy-mm-dd hh:mm"})
    s = con.execute("""SELECT s.shipment_id, s.line_no, c.carrier_name, v.transport_mode, s.production_batch_id, s.shipped_packs, s.received_packs,
                              s.on_time, s.in_full, s.otif, s.freight_cost_usd, s.delay_days, s.source_refresh_id
                       FROM fact_shipment_delivery s JOIN dim_carrier c USING (carrier_key) JOIN dim_vehicle v USING (vehicle_key)
                       ORDER BY s.dispatch_date_key DESC LIMIT 60""").fetchall()
    end = table(ws, end + 3, ["Shipment", "Line", "Carrier", "Mode", "Batch", "Shipped", "Received", "On time", "In full", "OTIF",
                              "Freight USD", "Delay days", "Refresh"], [list(x) for x in s])
    tr_ = con.execute("""SELECT production_batch_id, shipment_id, line_no, exposure_status, excursion_risk, excursion_hours_total,
                                transit_shock_events, storage_days, packs_received, packs_sold FROM fact_batch_trace
                         ORDER BY excursion_hours_total DESC LIMIT 60""").fetchall()
    table(ws, end + 3, ["Batch", "Shipment", "Line", "Exposure", "Risk", "Hours out", "Shocks", "Days stored", "Received", "Sold"],
          [list(x) for x in tr_])
    ws.freeze_panes = None
    out = DOCS / "Milestone.4.EET.DWH.Excel.xlsx"
    wb.save(out)
    return out


# ============================================================================ BI workbook
CATALOG = [
    ("EET 0 | Cold-Chain Pipeline & Data Quality", "Is the IoT feed fresh, fast and clean?", "Newest reading, micro-batches, readings/s, rejected readings, DQ %, readings and breaches per micro-batch, throughput + gateway latency, run time per refresh, feed files, bronze extracts, DQ table, live alerts", "ops.eet_*"),
    ("EET 1 | Excursion Heatmaps (zones & in transit)", "Where and when did temperature/humidity leave the medicines' range?", "Zone x day heatmap of minutes out of range, carrier x day heatmap of shocks, hourly temperature (last 14 days), zone scorecard with MKT, excursion event list", "bi.eet_zone_daily, eet_transit_daily, eet_zone_hourly_recent, eet_excursion_event"),
    ("EET 2 | Carrier OTIF & Freight Cost", "Which carrier delivers on time and in full, and at what cost?", "OTIF / on time / in full, freight cost and USD per pack, OTIF by carrier, USD per pack and per mile by carrier and mode, monthly OTIF, late/short reasons, carrier scorecard", "bi.eet_shipment"),
    ("EET 3 | End-to-End Batch Traceability", "Which batches were exposed, where, and how many packs already reached patients?", "Batch-lines traced, % linked to a lot, % with telemetry, high-risk lines, packs sold from high-risk lots, risk pie, exposure by carrier, searchable trace table", "bi.eet_batch_trace"),
]


def build_bi(con):
    wb = Workbook()
    overview(wb, "Milestone 4 - End-to-End Traceability & Cold-Chain (EET) BI", [
        ("Dashboards: Grafana folder 'Pharma EET - Phase 3' (4 dashboards, BI tables in Postgres schema bi).", False),
        ("Refresh 0 = history 2023-2025; refresh 1 = January 2026; refresh 2 = February 2026 (readings of trucks still on the road run into March).", False),
        ("Blue numbers are exported values; black numbers are Excel formulas over them.", False), ("", False),
        ("Sheets", True),
        ("Dashboard_Catalog - what each dashboard answers", False),
        ("KPIs_by_Refresh - what each refresh added and the cumulative position after it (formulas)", False),
        ("Zone_Heatmap_Monthly - minutes out of range per zone and month, colour scale = heatmap", False),
        ("Zone_Scorecard - per zone: monitored time, minutes out, share out (formula), MKT, extremes", False),
        ("Carrier_Scorecard - OTIF, on time, in full, USD/pack, USD/mile (formulas)", False),
        ("Monthly_OTIF - OTIF % per carrier and delivery month (formulas)", False),
        ("Batch_Trace - every batch-line with exposure and risk; risk summary with COUNTIFS", False),
        ("Excursion_Events - every reading outside its medicine limits", False)])

    ws = sheet(wb, "Dashboard_Catalog", "EET dashboards and the question each one answers")
    table(ws, 4, ["Dashboard", "Question", "Panels", "Source tables"], [list(c) for c in CATALOG],
          widths={"Panels": 90, "Question": 45, "Dashboard": 42, "Source tables": 45})

    # ---- KPIs by refresh: inputs exported, rates are formulas, cumulative = running sums
    load_refresh_map(con)
    rd = dict((r[0], r[1:]) for r in con.execute("""
        SELECT coalesce(l.refresh_id, 0), count(*), count(*) FILTER (WHERE r.asset_type = 'WarehouseZone'),
               count(*) FILTER (WHERE r.asset_type = 'Shipment'), sum(r.temp_breach), sum(r.humidity_breach), sum(r.shock_breach),
               count(*) FILTER (WHERE p.derived_severity = 'Critical')
        FROM fact_sensor_reading r JOIN dim_reading_profile p USING (profile_key) LEFT JOIN load_ref l USING (load_id) GROUP BY 1""").fetchall())
    zn = dict((r[0], r[1:]) for r in con.execute("""
        SELECT CASE WHEN hour_ts < '2026-01-01' THEN 0 WHEN hour_ts < '2026-02-01' THEN 1 ELSE 2 END, sum(minutes_monitored), sum(minutes_temp_excursion)
        FROM fact_thermal_exposure_hourly WHERE asset_type = 'WarehouseZone' GROUP BY 1""").fetchall())
    sh = dict((r[0], r[1:]) for r in con.execute("""
        SELECT source_refresh_id, count(DISTINCT shipment_id), count(*), sum(on_time), sum(in_full), sum(otif), sum(freight_cost_usd), sum(shipped_packs)
        FROM fact_shipment_delivery GROUP BY 1""").fetchall())
    rk = dict((r[0], r[1:]) for r in con.execute("""
        SELECT s.source_refresh_id, count(*) FILTER (WHERE t.excursion_risk = 'High'), count(*) FILTER (WHERE t.exposure_status = 'No transit telemetry')
        FROM fact_batch_trace t JOIN fact_shipment_delivery s USING (shipment_id, line_no) GROUP BY 1""").fetchall())
    ws = sheet(wb, "KPIs_by_Refresh", "KPIs per refresh: what the refresh ADDED (columns B-D) and the CUMULATIVE position after it (F-H)",
               "Rows 5-19 are exported counts (blue). Rows 21-26 and all cumulative cells are formulas. Readings are assigned to the refresh "
               "that delivered them; zone minutes to the month they cover (R0 = up to 31 Dec 2025).")
    labels = ["Sensor readings loaded", "  zone readings", "  shipment readings", "Temperature breaches", "Humidity breaches",
              "Shock breaches (>= 2.5 g)", "Critical readings", "Zone minutes monitored", "Zone minutes out of range",
              "Shipments", "Shipment lines", "On-time lines", "In-full lines", "OTIF lines", "Freight cost USD"]
    vals = {k: list(rd.get(k, [0] * 7)) + list(zn.get(k, [0, 0])) + list(sh.get(k, [0] * 7))[:6] for k in (0, 1, 2)}
    for j, h in enumerate(["KPI", "Refresh 0 (history)", "Refresh 1 (Jan 2026)", "Refresh 2 (Feb 2026)", "", "After R0", "After R1", "After R2"], 1):
        ws.cell(4, j, h).font = BOLD
    for i, lab in enumerate(labels, 5):
        ws.cell(i, 1, lab).font = Font(name=F)
        for j, k in enumerate((0, 1, 2), 2):
            v = vals[k][i - 5]
            c = ws.cell(i, j, float(v or 0) if "USD" in lab or "minutes" in lab else int(v or 0))
            c.font, c.number_format = Font(name=F, color="0000FF"), "#,##0"
        ws[f"F{i}"], ws[f"G{i}"], ws[f"H{i}"] = f"=B{i}", f"=F{i}+C{i}", f"=G{i}+D{i}"
        for col in "FGH":
            ws[f"{col}{i}"].number_format = "#,##0"
    r = 20
    ws.cell(r, 1, "Shipped packs").font = Font(name=F)
    for j, k in enumerate((0, 1, 2), 2):
        c = ws.cell(r, j, int(sh.get(k, [0] * 7)[6] or 0))
        c.font, c.number_format = Font(name=F, color="0000FF"), "#,##0"
    ws[f"F{r}"], ws[f"G{r}"], ws[f"H{r}"] = f"=B{r}", f"=F{r}+C{r}", f"=G{r}+D{r}"
    formulas = [("Share of zone time out of range", "{c}13/{c}12", "0.00%"), ("On time %", "{c}16/{c}15", "0.0%"),
                ("In full %", "{c}17/{c}15", "0.0%"), ("OTIF %", "{c}18/{c}15", "0.0%"),
                ("Freight USD per pack", "{c}19/{c}20", "$0.000"), ("Breach readings per 1,000 readings", "({c}8+{c}9+{c}10)/{c}5*1000", "0.00")]
    for i, (lab, f, nf) in enumerate(formulas, 21):
        ws.cell(i, 1, lab).font = BOLD
        for col in "BCDFGH":
            ws[f"{col}{i}"] = "=IFERROR(" + f.format(c=col) + ",0)"
            ws[f"{col}{i}"].number_format, ws[f"{col}{i}"].font = nf, BOLD
    ws.cell(28, 1, "Batch-lines of the refresh now rated High risk").font = Font(name=F)
    ws.cell(29, 1, "Batch-lines without transit telemetry (now)").font = Font(name=F)
    for j, k in enumerate((0, 1, 2), 2):
        for i, idx in ((28, 0), (29, 1)):
            c = ws.cell(i, j, int(rk.get(k, [0, 0])[idx] or 0))
            c.font = Font(name=F, color="0000FF")
    ws.column_dimensions["A"].width = 46
    for col in "BCDFGH":
        ws.column_dimensions[col].width = 20

    # ---- zone heatmap by month (colour scale)
    ws = sheet(wb, "Zone_Heatmap_Monthly", "Minutes out of temperature range per storage zone and month (colour = heatmap)")
    hm = con.execute("""SELECT z.zone_id, strftime(h.hour_ts, '%Y-%m') ym, sum(h.minutes_temp_excursion)
                        FROM fact_thermal_exposure_hourly h JOIN dim_storage_zone z USING (zone_key)
                        WHERE h.asset_type = 'WarehouseZone' AND h.hour_ts >= '2025-01-01' GROUP BY 1, 2 ORDER BY 1, 2""").fetchall()
    months = sorted({m for _, m, _ in hm})
    zones = sorted({z for z, _, _ in hm})
    grid = {(z, m): v for z, m, v in hm}
    rows = [[z] + [float(grid.get((z, m), 0)) for m in months] for z in zones]
    end = table(ws, 4, ["Zone"] + months + ["Total"], [r + [None] for r in rows], fmt={m: "#,##0" for m in months})
    last = len(months) + 1
    from openpyxl.utils import get_column_letter as L
    for i in range(5, end + 1):
        ws.cell(i, last + 1, f"=SUM(B{i}:{L(last)}{i})").number_format = "#,##0"
    ws.cell(end + 1, 1, "All zones").font = BOLD
    for j in range(2, last + 2):
        ws.cell(end + 1, j, f"=SUM({L(j)}5:{L(j)}{end})").font = BOLD
        ws.cell(end + 1, j).number_format = "#,##0"
    ws.conditional_formatting.add(f"B5:{L(last)}{end}", ColorScaleRule(start_type="num", start_value=0, start_color="FFFFFF",
                                                                         mid_type="num", mid_value=360, mid_color="F4B183",
                                                                         end_type="max", end_color="C00000"))

    ws = sheet(wb, "Zone_Scorecard", "Per storage zone, all history (formula = share of time out of range)")
    zs = con.execute("""SELECT z.zone_id, z.zone_type, w.warehouse_name, any_value(h.limit_min_c), any_value(h.limit_max_c),
                               sum(h.minutes_monitored), sum(h.minutes_temp_excursion), sum(h.breach_readings), min(h.min_temp_c), max(h.max_temp_c),
                               round(10000 / -ln(sum(h.minutes_monitored * exp(-10000 / (h.mkt_c + 273.15))) / sum(h.minutes_monitored)) - 273.15, 2)
                        FROM fact_thermal_exposure_hourly h JOIN dim_storage_zone z USING (zone_key) JOIN dim_warehouse w USING (warehouse_key)
                        WHERE h.asset_type = 'WarehouseZone' GROUP BY ALL ORDER BY 7 DESC""").fetchall()
    rows = [list(r) + [f"=G{i}/F{i}", f"=G{i}/60"] for i, r in enumerate(zs, 5)]
    table(ws, 4, ["Zone", "Type", "Warehouse", "Min C", "Max C", "Minutes monitored", "Minutes out of range", "Breach readings",
                  "Lowest C", "Highest C", "MKT C", "Share out (formula)", "Hours out (formula)"], rows,
          fmt={"Minutes monitored": "#,##0", "Minutes out of range": "#,##0", "Share out (formula)": "0.00%", "Hours out (formula)": "#,##0.0"})

    ws = sheet(wb, "Carrier_Scorecard", "Carrier scorecard (all shipment lines) - rates are formulas")
    cs = con.execute("""SELECT c.carrier_name, v.transport_mode, count(DISTINCT s.shipment_id), count(*), sum(s.on_time), sum(s.in_full),
                               sum(s.otif), sum(s.freight_cost_usd), sum(s.shipped_packs), sum(s.distance_miles), sum(s.damaged_packs),
                               sum(s.short_packs), avg(s.delay_days)
                        FROM fact_shipment_delivery s JOIN dim_carrier c USING (carrier_key) JOIN dim_vehicle v USING (vehicle_key)
                        GROUP BY 1, 2 ORDER BY 1""").fetchall()
    shocks = dict(con.execute("""SELECT c.carrier_name, sum(h.shock_events) FROM fact_thermal_exposure_hourly h
                                 JOIN dim_carrier c USING (carrier_key) GROUP BY 1""").fetchall())
    rows = [list(r) + [shocks.get(r[0], 0), f"=G{i}/D{i}", f"=E{i}/D{i}", f"=F{i}/D{i}", f"=H{i}/I{i}", f"=H{i}/J{i}", f"=N{i}/C{i}*100"]
            for i, r in enumerate(cs, 5)]
    end = table(ws, 4, ["Carrier", "Mode", "Shipments", "Lines", "On-time lines", "In-full lines", "OTIF lines", "Freight USD", "Shipped packs",
                        "Miles (line sum)", "Damaged packs", "Short packs", "Avg delay days", "Shock events", "OTIF %", "On time %", "In full %",
                        "USD per pack", "USD per mile", "Shocks per 100 shipments"], rows,
                fmt={"OTIF %": "0.0%", "On time %": "0.0%", "In full %": "0.0%", "USD per pack": "$0.000", "USD per mile": "$0.000",
                     "Freight USD": "$#,##0", "Avg delay days": "0.00", "Shocks per 100 shipments": "0.0", "Shipped packs": "#,##0"})
    t = end + 1
    ws.cell(t, 1, "All carriers").font = BOLD
    for col in "CDEFGHIJKLN":
        ws[f"{col}{t}"] = f"=SUM({col}5:{col}{end})"
        ws[f"{col}{t}"].font = BOLD
    for col, f, nf in (("O", f"=G{t}/D{t}", "0.0%"), ("P", f"=E{t}/D{t}", "0.0%"), ("Q", f"=F{t}/D{t}", "0.0%"), ("R", f"=H{t}/I{t}", "$0.000"),
                       ("S", f"=H{t}/J{t}", "$0.000"), ("T", f"=N{t}/C{t}*100", "0.0")):
        ws[f"{col}{t}"], ws[f"{col}{t}"].number_format, ws[f"{col}{t}"].font = f, nf, BOLD
    ws.cell(t + 1, 1, "USD per mile uses the sum of line distances (a 2-line shipment counts its distance twice; same for every carrier).").font = Font(name=F, size=9, italic=True)
    ws.freeze_panes = None

    ws = sheet(wb, "Monthly_OTIF", "OTIF lines per carrier and delivery month (2025 onward) - % is a formula")
    mo = con.execute("""SELECT strftime(d.full_date, '%Y-%m'), c.carrier_name, count(*), sum(s.otif)
                        FROM fact_shipment_delivery s JOIN dim_carrier c USING (carrier_key) JOIN dim_date d ON d.date_key = s.delivery_date_key
                        WHERE d.full_date >= '2025-01-01' GROUP BY 1, 2 ORDER BY 1, 2""").fetchall()
    rows = [list(r) + [f"=D{i}/C{i}"] for i, r in enumerate(mo, 5)]
    table(ws, 4, ["Delivery month", "Carrier", "Lines", "OTIF lines", "OTIF % (formula)"], rows, fmt={"OTIF % (formula)": "0.0%"})

    ws = sheet(wb, "Batch_Trace", "Every batch on every shipment line -> lot -> sales, with exposure and risk (bi.eet_batch_trace)")
    bt = pg_query_df("""SELECT production_batch_id, generic_name, cold_chain_flag, shipment_id, line_no, carrier_name, transport_mode,
                               dispatch_date, delivery_date, lot_id, warehouse_name, zone_id, transit_excursion_minutes::float,
                               transit_shock_events, storage_days, storage_excursion_minutes::float, excursion_hours_total::float,
                               exposure_status, excursion_risk, packs_received, packs_sold, packs_on_hand_latest
                        FROM bi.eet_batch_trace ORDER BY dispatch_date""")
    rows = [list(r) + [f"=IFERROR((M{i}+P{i})/60,0)"] for i, r in enumerate(df_rows(bt), 9)]
    end = table(ws, 8, ["Batch", "Medicine", "Cold chain", "Shipment", "Line", "Carrier", "Mode", "Dispatched", "Delivered", "Lot",
                        "Warehouse", "Zone", "Transit min out", "Shocks", "Days stored", "Storage min out", "Hours out (stored)", "Exposure",
                        "Risk", "Received", "Sold", "On hand", "Hours out (formula)"], rows,
                fmt={"Dispatched": "yyyy-mm-dd", "Delivered": "yyyy-mm-dd", "Hours out (formula)": "0.0"})
    ws["A4"], ws["B4"], ws["C4"], ws["D4"] = "Risk", "Batch-lines", "Packs sold", "Packs on hand"
    for c in ("A4", "B4", "C4", "D4"):
        ws[c].font = BOLD
    for k, risk in enumerate(["High", "Medium", "Low"]):
        r = 5 + k
        ws[f"A{r}"] = risk
        ws[f"B{r}"] = f'=COUNTIF(S9:S{end},"{risk}")'
        ws[f"C{r}"] = f'=SUMIF(S9:S{end},"{risk}",U9:U{end})'
        ws[f"D{r}"] = f'=SUMIF(S9:S{end},"{risk}",V9:V{end})'
    ws["F4"], ws["G4"] = "None (clean)", f'=COUNTIF(S9:S{end},"None")'
    ws["F5"], ws["G5"] = "All batch-lines", f"=COUNTA(D9:D{end})"
    ws["F6"], ws["G6"] = "Stored vs formula hours agree", f'=SUMPRODUCT(--(ABS(Q9:Q{end}-W9:W{end})<0.11))&" / "&G5'
    for c in ("F4", "F5", "F6"):
        ws[c].font = BOLD

    ws = sheet(wb, "Excursion_Events", "Every reading outside its medicine limits (bi.eet_excursion_event)")
    ev = pg_query_df("""SELECT to_char(event_ts AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI'), asset_type, location, coalesce(warehouse_name, carrier_name),
                               breach_type, temperature_c::float, humidity_pct::float, shock_g::float, limit_min_c::float, limit_max_c::float,
                               deviation_c::float, severity FROM bi.eet_excursion_event ORDER BY event_ts DESC""")
    table(ws, 4, ["Event (UTC)", "Asset", "Zone / shipment", "Warehouse / carrier", "Breach", "Temp C", "RH %", "Shock g", "Min C", "Max C",
                  "Off by C", "Severity"], df_rows(ev))
    out = DOCS / "Milestone.4.EET.BI.Excel.xlsx"
    wb.save(out)
    return out


if __name__ == "__main__":
    con = duck_conn(read_only=True)
    try:
        print(build_dwh(con))
        print(build_bi(con))
    finally:
        con.close()

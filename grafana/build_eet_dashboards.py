"""Builds the Phase 3 (EET) Grafana dashboards on the Postgres "bi" and "ops" schemas.

Run:  python grafana/build_eet_dashboards.py   -> grafana/dashboards/eet/*.json

0. EET Cold-Chain Pipeline & Data Quality      (data engineering: micro-batches, latency, alerts, DQ)
1. Live Temperature & Humidity Excursion Heatmaps (warehouse zones and in-transit vehicles)
2. Carrier OTIF Delivery Performance & Freight Cost Efficiency
3. End-to-End Batch Traceability                 (batch -> truck -> warehouse zone -> sales, with exposure)

Heatmaps are Grafana "status history" panels: one row per zone (or carrier), one cell per day,
cell colour = minutes outside the medicine's allowed range that day.
The default time window is Nov 2025 - Mar 2026, so the two refresh months (Jan, Feb 2026) are in view.
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from build_bi_dashboards import BLUE, GREEN, ORANGE, RED, YELLOW, layout, var_custom, var_query  # noqa: E402

OUT = Path(__file__).parent / "dashboards" / "eet"
GREY, PURPLE = "#5a5a5a", "#7a5cd6"

# zone loggers read every 3 h, so one out-of-range reading = 180 min (orange); more than one in a day = red
EXCURSION_STEPS = [{"color": GREEN, "value": None}, {"color": ORANGE, "value": 1}, {"color": RED, "value": 181}]
SHOCK_STEPS = [{"color": GREEN, "value": None}, {"color": YELLOW, "value": 1}, {"color": ORANGE, "value": 2}, {"color": RED, "value": 4}]
STATUS_COLORS = {"Clean": GREEN, "Storage excursion": YELLOW, "Transit excursion": ORANGE,
                 "Transit + storage excursion": RED, "No transit telemetry": GREY}
RISK_COLORS = {"None": GREEN, "Low": YELLOW, "Medium": ORANGE, "High": RED}
KPI_COLORS = {"OTIF %": BLUE, "On time %": GREEN, "In full %": YELLOW}

VARS = {
    "warehouse": var_query("warehouse", "Warehouse", "SELECT DISTINCT warehouse_name FROM bi.eet_zone_daily ORDER BY 1"),
    "zone_type": var_custom("zone_type", "Zone type", ["Cold room", "Ambient"]),
    "carrier": var_query("carrier", "Carrier", "SELECT DISTINCT carrier_name FROM bi.eet_shipment WHERE carrier_name IS NOT NULL ORDER BY 1"),
    "mode": var_query("mode", "Transport mode", "SELECT DISTINCT transport_mode FROM bi.eet_shipment WHERE transport_mode IS NOT NULL ORDER BY 1"),
    "medicine": var_query("medicine", "Medicine", "SELECT DISTINCT generic_name FROM bi.eet_batch_trace WHERE generic_name IS NOT NULL ORDER BY 1"),
    "exposure": var_query("exposure", "Exposure status", "SELECT DISTINCT exposure_status FROM bi.eet_batch_trace ORDER BY 1"),
    "batch": {"name": "batch", "label": "Batch / lot / shipment contains", "type": "textbox", "query": "",
              "current": {"text": "", "value": ""}, "hide": 0},
}

Z = "$__timeFilter(day) AND warehouse_name IN ($warehouse) AND zone_type IN ($zone_type)"
T = "$__timeFilter(day) AND carrier_name IN ($carrier) AND transport_mode IN ($mode)"
S = "$__timeFilter(delivery_date) AND carrier_name IN ($carrier) AND transport_mode IN ($mode)"
B = ("generic_name IN ($medicine) AND exposure_status IN ($exposure) AND $__timeFilter(dispatch_date) "
     "AND (production_batch_id || ' ' || shipment_id || ' ' || coalesce(lot_id, '')) ILIKE '%' || '$batch' || '%'")

AS_OF = ("SELECT to_char(readings_to AT TIME ZONE 'UTC', 'DD Mon YYYY HH24:MI') || '  (refresh ' || coalesce(refresh_id::text, '-') || ')' "
         "AS data_as_of FROM bi.eet_refresh_status ORDER BY published_at DESC LIMIT 1")
AS_OF_PANEL = ("Data as of", "stat", AS_OF, 4, 4, dict(color=GREY, fields="/^data_as_of$/",
               desc="Newest sensor reading published to the BI layer (UTC), and which refresh published it."))

# ------------------------------------------------------------------ EET 1: excursion heatmaps
EET1 = [
    ("Zone minutes out of range", "stat", f"SELECT sum(minutes_temp_excursion) AS m FROM bi.eet_zone_daily WHERE {Z}", 4, 4,
     dict(decimals=0, color=RED, unit="m", desc="Minutes the storage zones spent outside the temperature range of the medicines they hold.")),
    ("Share of zone time out of range", "stat",
     f"SELECT 100 * sum(minutes_temp_excursion) / nullif(sum(minutes_monitored), 0) AS pct FROM bi.eet_zone_daily WHERE {Z}", 4, 4,
     dict(unit="percent", decimals=2, thresholds=[{"color": GREEN, "value": None}, {"color": YELLOW, "value": 0.5}, {"color": RED, "value": 2}])),
    ("Zones with an excursion (newest day)", "stat",
     f"""SELECT count(DISTINCT zone_id) FILTER (WHERE minutes_temp_excursion > 0) AS n FROM bi.eet_zone_daily
         WHERE {Z} AND day = (SELECT max(day) FROM bi.eet_zone_daily WHERE $__timeFilter(day))""", 4, 4,
     dict(decimals=0, thresholds=[{"color": GREEN, "value": None}, {"color": ORANGE, "value": 1}])),
    ("In-transit shock events (>= 2.5 g)", "stat", f"SELECT sum(shock_events) AS n FROM bi.eet_transit_daily WHERE {T}", 4, 4,
     dict(decimals=0, color=ORANGE)),
    ("In-transit minutes out of range", "stat",
     f"SELECT sum(minutes_temp_excursion) + sum(minutes_humidity_excursion) AS m FROM bi.eet_transit_daily WHERE {T}", 4, 4,
     dict(decimals=0, unit="m", thresholds=[{"color": GREEN, "value": None}, {"color": RED, "value": 1}],
          desc="Temperature + humidity minutes outside the limits of the medicines on board, over all shipment loggers.")),
    AS_OF_PANEL,
    ("Warehouse zone heatmap: minutes out of temperature range per day", "status-history",
     f"""SELECT day::timestamp AS time, warehouse_id || ' ' || split_part(zone_id, '-', 2) || '-' || split_part(zone_id, '-', 3) AS metric,
                minutes_temp_excursion AS value
         FROM bi.eet_zone_daily WHERE {Z} ORDER BY 1, 2""", 24, 13,
     dict(format="time_series", thresholds=EXCURSION_STEPS, unit="m",
          desc="One row per storage zone, one cell per day. Green = always inside the range of the medicines stored there; "
               "orange = one out-of-range reading (a 3-hour interval), red = more than one.")),
    ("In-transit heatmap: shock events per carrier and mode per day", "status-history",
     f"""SELECT day::timestamp AS time, carrier_name || ' (' || transport_mode || ')' AS metric, sum(shock_events) AS value
         FROM bi.eet_transit_daily WHERE {T} GROUP BY 1, 2 ORDER BY 1, 2""", 24, 7,
     dict(format="time_series", thresholds=SHOCK_STEPS,
          desc="Readings with shock >= 2.5 g from shipment loggers. Temperature and humidity stayed inside the limits in transit "
               "(see the stat above), so handling shocks are the in-transit risk.")),
    ("Hourly temperature in the last 14 days of data (selected warehouses)", "timeseries",
     """SELECT hour_ts AS time, zone_id AS metric, avg_temp_c AS value FROM bi.eet_zone_hourly_recent
        WHERE warehouse_name IN ($warehouse) AND zone_type IN ($zone_type) ORDER BY 1""", 14, 9,
     dict(format="time_series", unit="celsius", soft_min=0,
          desc="Live view: time-weighted average temperature per zone and hour. Cold rooms must stay at 2-8 C, ambient zones at 15-25 C.")),
    ("Zone scorecard (selected range)", "table",
     f"""SELECT zone_id AS "Zone", max(zone_type) AS "Type", max(limit_min_c) || '-' || max(limit_max_c) || ' C' AS "Allowed",
                round(sum(avg_temp_c * minutes_monitored) / nullif(sum(minutes_monitored), 0), 1) AS "Avg C",
                round((10000 / -ln(sum(minutes_monitored * exp(-10000 / (mkt_c + 273.15))) / nullif(sum(minutes_monitored), 0)) - 273.15)::numeric, 1) AS "MKT C",
                max(max_temp_c) AS "Max C", min(min_temp_c) AS "Min C", round(sum(minutes_temp_excursion)) AS "Min out of range",
                round(100 * sum(minutes_temp_excursion) / nullif(sum(minutes_monitored), 0), 2) AS "% time out",
                sum(breach_readings) AS "Breach readings"
         FROM bi.eet_zone_daily WHERE {Z} GROUP BY zone_id ORDER BY "Min out of range" DESC""", 10, 9,
     dict(desc="MKT = mean kinetic temperature (dH/R = 10,000 K): one temperature that has the same effect on the medicine as the varying ones.")),
    ("Excursion events (newest first)", "table",
     """SELECT event_ts AS "Time (UTC)", severity AS "Severity", asset_type AS "Asset", location AS "Zone / shipment",
               coalesce(warehouse_name, carrier_name) AS "Warehouse / carrier", breach_type AS "Breach",
               temperature_c AS "Temp C", limit_min_c || '-' || limit_max_c AS "Allowed C", deviation_c AS "Off by C",
               humidity_pct AS "RH %", shock_g AS "Shock g"
        FROM bi.eet_excursion_event WHERE $__timeFilter(event_ts) ORDER BY event_ts DESC LIMIT 100""", 24, 9, {}),
]

# ------------------------------------------------------------------ EET 2: carrier OTIF & freight cost
OTIF = """round(100.0 * sum(otif_lines) / nullif(sum(lines), 0), 1) AS "OTIF %",
          round(100.0 * sum(on_time_lines) / nullif(sum(lines), 0), 1) AS "On time %",
          round(100.0 * sum(in_full_lines) / nullif(sum(lines), 0), 1) AS "In full %\""""
EET2 = [
    ("OTIF (shipment lines)", "stat", f"SELECT 100.0 * sum(otif_lines) / nullif(sum(lines), 0) AS pct FROM bi.eet_shipment WHERE {S}", 4, 4,
     dict(unit="percent", decimals=1, thresholds=[{"color": RED, "value": None}, {"color": YELLOW, "value": 50}, {"color": GREEN, "value": 85}],
          desc="Share of shipment lines delivered On Time AND In Full (OTIFFlag from the transport system).")),
    ("On time", "stat", f"SELECT 100.0 * sum(on_time_lines) / nullif(sum(lines), 0) AS pct FROM bi.eet_shipment WHERE {S}", 4, 4,
     dict(unit="percent", decimals=1, color=GREEN)),
    ("In full", "stat", f"SELECT 100.0 * sum(in_full_lines) / nullif(sum(lines), 0) AS pct FROM bi.eet_shipment WHERE {S}", 4, 4,
     dict(unit="percent", decimals=1, color=YELLOW)),
    ("Freight cost", "stat", f"SELECT sum(freight_cost_usd) AS usd FROM bi.eet_shipment WHERE {S}", 4, 4,
     dict(unit="currencyUSD", decimals=0)),
    ("Freight cost per pack", "stat", f"SELECT sum(freight_cost_usd) / nullif(sum(shipped_packs), 0) AS usd FROM bi.eet_shipment WHERE {S}", 4, 4,
     dict(unit="currencyUSD", decimals=3, color=PURPLE)),
    AS_OF_PANEL,
    ("OTIF, on time and in full by carrier", "barchart",
     f"""SELECT carrier_name AS carrier, {OTIF} FROM bi.eet_shipment WHERE {S} GROUP BY 1 ORDER BY 2""", 12, 10,
     dict(unit="percent", decimals=1, max=100, show_value="always", colors=KPI_COLORS,
          desc="Line-based. On time and in full are scored separately; OTIF needs both.")),
    ("Freight cost efficiency by carrier and mode", "barchart",
     f"""SELECT carrier_name || ' (' || transport_mode || ')' AS carrier,
                round(sum(freight_cost_usd) / nullif(sum(shipped_packs), 0), 3) AS "USD per pack",
                round(sum(freight_cost_usd) / nullif(sum(distance_miles), 0), 3) AS "USD per mile"
         FROM bi.eet_shipment WHERE {S} GROUP BY 1 ORDER BY 2 DESC""", 12, 10,
     dict(orientation="horizontal", show_value="always", decimals=3, colors={"USD per pack": PURPLE, "USD per mile": BLUE})),
    ("Monthly OTIF % by carrier", "timeseries",
     f"""SELECT delivery_month::timestamp AS time, carrier_name AS metric, 100.0 * sum(otif_lines) / nullif(sum(lines), 0) AS value
         FROM bi.eet_shipment WHERE {S} GROUP BY 1, 2 ORDER BY 1""", 14, 9,
     dict(format="time_series", unit="percent", soft_min=0)),
    ("Why deliveries were late or short", "barchart",
     f"""SELECT coalesce(exception_reason, 'No exception') AS reason, count(*) AS "Shipments"
         FROM bi.eet_shipment WHERE {S} GROUP BY 1 ORDER BY 2 DESC""", 10, 9,
     dict(orientation="horizontal", show_value="always", legend=False, color=ORANGE)),
    ("Carrier scorecard", "table",
     f"""SELECT carrier_name AS "Carrier", transport_mode AS "Mode", count(*) AS "Shipments", sum(lines) AS "Lines",
                round(100.0 * sum(otif_lines) / nullif(sum(lines), 0), 1) AS "OTIF %", round(avg(delay_days), 2) AS "Avg delay days",
                round(sum(freight_cost_usd)) AS "Freight USD", round(sum(freight_cost_usd) / nullif(sum(shipped_packs), 0), 3) AS "USD/pack",
                round(sum(freight_cost_usd) / nullif(sum(distance_miles), 0), 3) AS "USD/mile", sum(damaged_packs) AS "Damaged packs",
                sum(short_packs) AS "Short packs", round(100.0 * sum(shock_events) / nullif(count(*), 0), 1) AS "Shocks per 100 shipments",
                round(avg(telemetry_coverage_pct), 1) AS "Telemetry coverage %",
                count(*) FILTER (WHERE logger_device_id IS NULL) AS "No logger"
         FROM bi.eet_shipment WHERE {S} GROUP BY 1, 2 ORDER BY "OTIF %" DESC""", 24, 8, {}),
]

# ------------------------------------------------------------------ EET 3: batch traceability
EET3 = [
    ("Batch-lines traced", "stat", f"SELECT count(*) AS n FROM bi.eet_batch_trace WHERE {B}", 4, 4, dict(decimals=0)),
    ("Linked to a warehouse lot", "stat",
     f"SELECT 100.0 * count(lot_id) / nullif(count(*), 0) AS pct FROM bi.eet_batch_trace WHERE {B}", 4, 4,
     dict(unit="percent", decimals=1, color=GREEN, desc="Shipment lines whose lot already appears in a warehouse snapshot.")),
    ("With transit telemetry", "stat",
     f"SELECT 100.0 * count(*) FILTER (WHERE exposure_status <> 'No transit telemetry') / nullif(count(*), 0) AS pct FROM bi.eet_batch_trace WHERE {B}",
     4, 4, dict(unit="percent", decimals=1, color=BLUE)),
    ("High-risk batch-lines (QA review)", "stat",
     f"SELECT count(*) FILTER (WHERE excursion_risk = 'High') AS n FROM bi.eet_batch_trace WHERE {B}", 4, 4,
     dict(decimals=0, thresholds=[{"color": GREEN, "value": None}, {"color": RED, "value": 1}],
          desc="Cumulative time out of range > 24 h (transit + storage). Risk: None / Low < 6 h / Medium 6-24 h or 2+ shocks / High > 24 h.")),
    ("Packs sold from high-risk lots", "stat",
     f"SELECT coalesce(sum(packs_sold) FILTER (WHERE excursion_risk = 'High'), 0) AS n FROM bi.eet_batch_trace WHERE {B}", 4, 4,
     dict(decimals=0, color=RED, desc="Packs already sold to pharmacies/patients from those lots: the scope of a recall check.")),
    AS_OF_PANEL,
    ("Excursion risk of batch-lines", "piechart",
     f"""SELECT {", ".join(f'count(*) FILTER (WHERE excursion_risk = {chr(39)}{k}{chr(39)}) AS "{k}"' for k in RISK_COLORS)}
         FROM bi.eet_batch_trace WHERE {B}""", 8, 10,
     dict(colors=RISK_COLORS, desc="Transit excursion = temperature/humidity out of range or shock >= 2.5 g on the truck; storage "
          "excursion = the zone holding the lot was out of range while the lot was there (zones without their own logger use the "
          "worst monitored zone of the same type in that warehouse). Risk by cumulative hours out of range.")),
    ("Exposure status by carrier", "barchart",
     f"""SELECT carrier_name AS carrier, {", ".join(f'count(*) FILTER (WHERE exposure_status = {chr(39)}{k}{chr(39)}) AS "{k}"' for k in STATUS_COLORS)}
         FROM bi.eet_batch_trace WHERE {B} GROUP BY 1 ORDER BY 1""", 16, 10,
     dict(orientation="horizontal", stacking="normal", show_value="never", colors=STATUS_COLORS)),
    ("Trace: batch -> shipment -> warehouse lot -> sales (filter with the text box)", "table",
     f"""SELECT production_batch_id AS "Batch", generic_name AS "Medicine", origin_plant_id AS "Plant", shipment_id AS "Shipment",
                carrier_name AS "Carrier", transport_mode AS "Mode", dispatch_date AS "Dispatched", delivery_date AS "Delivered",
                lot_id AS "Lot", warehouse_name AS "Warehouse", zone_id AS "Zone", exposure_status AS "Exposure",
                excursion_risk AS "Risk", excursion_hours_total AS "Hours out of range",
                transit_excursion_minutes AS "Transit min out", transit_shock_events AS "Shocks", transit_max_temp_c AS "Transit max C",
                storage_days AS "Days stored", storage_excursion_minutes AS "Storage min out", packs_received AS "Received",
                packs_on_hand_latest AS "On hand now", packs_sold AS "Sold"
         FROM bi.eet_batch_trace WHERE {B}
         ORDER BY CASE excursion_risk WHEN 'High' THEN 1 WHEN 'Medium' THEN 2 WHEN 'Low' THEN 3 ELSE 4 END, dispatch_date DESC LIMIT 300""",
     24, 11, {}),
]

# ------------------------------------------------------------------ EET 0: data engineering
EET0 = [
    ("Newest reading loaded", "stat",
     "SELECT to_char(max(readings_to) AT TIME ZONE 'UTC', 'DD Mon YYYY HH24:MI') AS d FROM bi.eet_refresh_status",
     5, 4, dict(color=GREY, fields="/^d$/", desc="Freshness of the IoT feed (UTC sensor time).")),
    ("Micro-batches (last refresh)", "stat",
     "SELECT count(*) AS n FROM ops.eet_microbatch_log WHERE refresh_id = (SELECT max(refresh_id) FROM ops.eet_microbatch_log)", 4, 4,
     dict(decimals=0)),
    ("Avg throughput (readings/s)", "stat",
     "SELECT sum(readings_loaded) / nullif(sum(duration_s), 0) AS rps FROM ops.eet_microbatch_log WHERE status = 'SUCCESS'", 5, 4,
     dict(decimals=0, color=GREEN)),
    ("Rejected readings", "stat", "SELECT coalesce(sum(readings_rejected), 0) AS n FROM ops.eet_microbatch_log", 5, 4,
     dict(decimals=0, color=ORANGE, desc="Failed schema validation (missing id, non-numeric temperature) and went to staging.rejected_rows.")),
    ("DQ checks passed (last run)", "stat",
     """SELECT 100.0 * count(*) FILTER (WHERE passed) / nullif(count(*), 0) AS pct FROM ops.eet_dq_check
        WHERE checked_at = (SELECT max(checked_at) FROM ops.eet_dq_check)""", 5, 4,
     dict(unit="percent", decimals=0, thresholds=[{"color": RED, "value": None}, {"color": GREEN, "value": 100}])),
    ("Readings and breaches per micro-batch (by sensor time)", "timeseries",
     """SELECT event_from AS time, readings_loaded AS "Readings loaded", breach_readings AS "Breaches", readings_rejected AS "Rejected"
        FROM ops.eet_microbatch_log WHERE $__timeFilter(event_from) AND status = 'SUCCESS' ORDER BY 1""", 12, 9,
     dict(format="time_series", bars=True, colors={"Readings loaded": BLUE, "Breaches": RED, "Rejected": ORANGE},
          desc="One bar per 6-hour micro-batch window.")),
    ("Micro-batch throughput and gateway latency", "timeseries",
     """SELECT event_from AS time, throughput_rps AS "Readings/s", avg_gateway_latency_s AS "Avg device->gateway latency (s)"
        FROM ops.eet_microbatch_log WHERE $__timeFilter(event_from) AND status = 'SUCCESS' ORDER BY 1""", 12, 9,
     dict(format="time_series", colors={"Readings/s": GREEN, "Avg device->gateway latency (s)": PURPLE},
          desc="Throughput = readings loaded / micro-batch run time. Latency = DataLatencySeconds sent by the device.")),
    ("EET run time per refresh (s)", "barchart",
     """WITH m AS (SELECT refresh_id, sum(duration_s) s, count(*) n FROM ops.eet_microbatch_log GROUP BY 1),
             e AS (SELECT refresh_id, sum(duration_s) s FROM ops.eet_extract_log GROUP BY 1),
             t AS (SELECT refresh_id, max((details->>'duration_s')::numeric) s FROM ops.pipeline_run WHERE step = 'transform_eet_mart' GROUP BY 1)
        SELECT 'R' || coalesce(t.refresh_id::text, '-') AS refresh, coalesce(m.s, 0) AS "Micro-batches", e.s AS "Bronze extract",
               t.s - coalesce(e.s, 0) AS "Star schema"
        FROM t LEFT JOIN m USING (refresh_id) LEFT JOIN e USING (refresh_id) ORDER BY t.refresh_id""", 8, 9,
     dict(unit="s", decimals=1, stacking="normal", show_value="never",
          colors={"Micro-batches": BLUE, "Bronze extract": ORANGE, "Star schema": GREEN})),
    ("IoT feed files", "table",
     """SELECT file_name AS "File", refresh_id AS "Refresh", rows_total AS "Rows", rows_done AS "Done", batches_done AS "Micro-batches",
               status AS "Status", finished_at AS "Finished" FROM ops.eet_feed_file ORDER BY first_seen_at DESC""", 8, 9, {}),
    ("Bronze extracts (event_date partitions)", "table",
     """SELECT extract_id AS "Extract", refresh_id AS "Refresh", rows_extracted AS "Rows", event_from AS "From", event_to AS "To",
               partitions AS "Partitions", duration_s AS "Seconds", status AS "Status" FROM ops.eet_extract_log ORDER BY extract_id DESC""",
     8, 9, {}),
    ("Data-quality checks (latest result per check)", "table",
     """SELECT DISTINCT ON (check_name) check_name AS "Check", refresh_id AS "Refresh", rows_checked AS "Rows checked",
               rows_failed AS "Rows failed / flagged", CASE WHEN passed THEN 'PASS' ELSE 'FAIL' END AS "Result", details AS "Details"
        FROM ops.eet_dq_check ORDER BY check_name, checked_at DESC""", 14, 10, {}),
    ("Live excursion alerts (raised by the micro-batch range check)", "table",
     """SELECT event_ts AS "Sensor time (UTC)", severity AS "Severity", asset_type AS "Asset", location_id AS "Zone / shipment",
               breach_type AS "Breach", temperature_c AS "Temp C", limit_min_c || '-' || limit_max_c AS "Allowed C",
               shock_g AS "Shock g", limit_source AS "Limits from", raised_at AS "Raised at"
        FROM ops.eet_alert ORDER BY alert_id DESC LIMIT 100""", 10, 10, {}),
]

DASHBOARDS = {
    "eet_00_pipeline_data_quality": ("EET 0 | Cold-Chain Pipeline & Data Quality (data engineering)", EET0, [], ["observability", "eet"]),
    "eet_01_excursion_heatmaps": ("EET 1 | Live Temperature & Humidity Excursion Heatmaps (Zones & In-Transit)", EET1,
                                  ["warehouse", "zone_type", "carrier", "mode"], ["bi", "eet"]),
    "eet_02_carrier_otif_freight": ("EET 2 | Carrier OTIF Delivery Performance & Freight Cost Efficiency", EET2, ["carrier", "mode"], ["bi", "eet"]),
    "eet_03_batch_traceability": ("EET 3 | End-to-End Batch Traceability", EET3, ["medicine", "exposure", "batch"], ["bi", "eet"]),
}
TIME = {"eet_02_carrier_otif_freight": {"from": "2025-01-01T00:00:00.000Z", "to": "now"},
        "eet_03_batch_traceability": {"from": "2023-01-01T00:00:00.000Z", "to": "now"}}


def build():
    OUT.mkdir(parents=True, exist_ok=True)
    for uid, (title, panels, var_keys, tags) in DASHBOARDS.items():
        dash = {"uid": uid, "title": title, "tags": ["pharma", "phase3"] + tags, "timezone": "utc",
                "schemaVersion": 39, "version": 1, "editable": True, "refresh": "30s",
                "time": TIME.get(uid, {"from": "2025-11-01T00:00:00.000Z", "to": "2026-03-31T23:59:59.000Z"}),
                "templating": {"list": [VARS[k] for k in var_keys]},
                "links": [{"title": "EET dashboards", "type": "dashboards", "tags": ["eet"], "asDropdown": True},
                          {"title": "IER dashboards", "type": "dashboards", "tags": ["ier"], "asDropdown": True},
                          {"title": "SDI BI dashboards", "type": "dashboards", "tags": ["bi"], "asDropdown": True}],
                "panels": layout(panels)}
        for p in dash["panels"]:
            if p["type"] == "status-history":
                p["options"] = {"showValue": "never", "rowHeight": 0.85, "colWidth": 0.95,
                                "legend": {"showLegend": False}, "tooltip": {"mode": "single"}}
                p["fieldConfig"]["defaults"]["custom"] = {"lineWidth": 0, "fillOpacity": 90}
            if p["type"] == "table" and p["title"].startswith("Trace:"):
                p["fieldConfig"]["overrides"] = [{"matcher": {"id": "byName", "options": "Risk"}, "properties": [
                    {"id": "custom.cellOptions", "value": {"type": "color-background", "mode": "basic"}},
                    {"id": "mappings", "value": [{"type": "value", "options": {k: {"color": v, "index": i}
                                                                               for i, (k, v) in enumerate(RISK_COLORS.items())}}]}]}]
            if p["type"] == "table" and p["title"].startswith("Excursion events"):
                p["fieldConfig"]["overrides"] = [{"matcher": {"id": "byName", "options": "Severity"}, "properties": [
                    {"id": "custom.cellOptions", "value": {"type": "color-background", "mode": "basic"}},
                    {"id": "mappings", "value": [{"type": "value", "options": {"Critical": {"color": RED, "index": 0},
                                                                               "Warning": {"color": YELLOW, "index": 1}}}]}]}]
        (OUT / f"{uid}.json").write_text(json.dumps(dash, indent=2))
        print("wrote", uid)


if __name__ == "__main__":
    build()

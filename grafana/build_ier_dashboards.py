"""Builds the Phase 2 (IER) Grafana dashboards on the Postgres "bi" and "ops" schemas.

Run:  python grafana/build_ier_dashboards.py   -> grafana/dashboards/ier/*.json

0. IER Pipeline & Data Quality          (data engineering: extraction, partitions, DQ checks, run times)
1. Regional Warehouse Stockout vs Overstock Monitor
2. Near-Expiry Risk Matrix (30/60/90 days + value at risk)
3. FEFO Compliance Score per Warehouse

"Latest day" panels use the newest snapshot day inside the selected time range,
so moving the time picker back shows the position on an earlier day.
Colours follow the entity: each stock status and each expiry bucket keeps one colour.
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from build_bi_dashboards import BLUE, DS, GREEN, ORANGE, RED, YELLOW, layout, var_query  # noqa: E402

OUT = Path(__file__).parent / "dashboards" / "ier"
GREY, PURPLE = "#5a5a5a", "#7a5cd6"

STATUS_COLORS = {"Stockout": RED, "Below safety stock": ORANGE, "Reorder now": YELLOW, "Healthy": GREEN, "Overstock": PURPLE}
BUCKET_COLORS = {"0-30 days": RED, "31-60 days": ORANGE, "61-90 days": YELLOW}
SOURCE_COLORS = {"WMS-reported FEFO %": BLUE, "Recomputed FEFO %": ORANGE}

VARS = {
    "warehouse": var_query("warehouse", "Warehouse", "SELECT DISTINCT warehouse_name FROM bi.ier_stock_position ORDER BY 1"),
    "tclass": var_query("tclass", "Therapeutic class", "SELECT DISTINCT therapeutic_class FROM bi.ier_stock_position ORDER BY 1"),
    "warehouse_f": var_query("warehouse", "Warehouse", "SELECT DISTINCT warehouse_name FROM bi.ier_fefo_daily ORDER BY 1"),
}

P_FILTER = "warehouse_name IN ($warehouse) AND therapeutic_class IN ($tclass)"
P_LATEST = (f"{P_FILTER} AND snapshot_date = (SELECT max(snapshot_date) FROM bi.ier_stock_position "
            f"WHERE $__timeFilter(snapshot_date))")
E_LATEST = (f"{P_FILTER} AND snapshot_date = (SELECT max(snapshot_date) FROM bi.ier_expiry_daily "
            f"WHERE $__timeFilter(snapshot_date))")
F_FILTER = "$__timeFilter(snapshot_date) AND warehouse_name IN ($warehouse)"

AS_OF = ("SELECT to_char(snapshot_to, 'DD Mon YYYY') || '  (refresh ' || coalesce(refresh_id::text, '-') || ')' AS data_as_of "
         "FROM bi.ier_refresh_status ORDER BY published_at DESC LIMIT 1")
AS_OF_PANEL = ("Data as of", "stat", AS_OF, 4, 4, dict(color=GREY, fields="/^data_as_of$/",
               desc="Newest warehouse snapshot day published to the BI layer, and which refresh published it."))


def status_count(status, color, desc=""):
    return (status, "stat", f"SELECT count(*) AS n FROM bi.ier_stock_position WHERE {P_LATEST} AND stock_status = '{status}'",
            4, 4, dict(decimals=0, color=color, desc=desc))


STATUS_COLS = ", ".join(f"""count(*) FILTER (WHERE stock_status = '{s}') AS "{s}\"""" for s in STATUS_COLORS)

# ------------------------------------------------------------------ IER 1: stockout vs overstock
IER1 = [
    status_count("Stockout", RED, "Warehouse x medicine pairs with zero available packs on the latest day while demand exists "
                 "(pairs with no stock AND no demand for 30 days are 'Inactive' and not counted)."),
    status_count("Below safety stock", ORANGE, "Available < avg daily outflow x safety stock days."),
    status_count("Reorder now", YELLOW, "Above safety stock but below the reorder point (demand during lead time + safety stock)."),
    status_count("Healthy", GREEN),
    status_count("Overstock", PURPLE, "Available > reorder point + 60 days of demand."),
    AS_OF_PANEL,
    ("Stock status by regional warehouse (latest day)", "barchart",
     f"""SELECT region || ' - ' || warehouse_id AS warehouse, {STATUS_COLS}
         FROM bi.ier_stock_position WHERE {P_LATEST} GROUP BY 1 ORDER BY 1""",
     14, 10, dict(orientation="horizontal", stacking="normal", colors=STATUS_COLORS, show_value="never",
                  desc="Each bar counts the medicines stocked in that warehouse, split by stock status.")),
    ("Stockout risk score by warehouse (latest day)", "barchart",
     f"""SELECT region || ' - ' || warehouse_id AS warehouse, round(avg(stockout_risk_score), 1) AS "Avg stockout risk (0-100)"
         FROM bi.ier_stock_position WHERE {P_LATEST} GROUP BY 1 ORDER BY 2 DESC""",
     10, 10, dict(orientation="horizontal", legend=False, show_value="always", color=RED, max=100,
                  desc="0 = cover above the reorder point, 100 = stocked out. Average over the medicines of the warehouse.")),
    ("Daily count of medicines stocked out vs overstocked", "timeseries",
     f"""SELECT snapshot_date AS time, count(*) FILTER (WHERE stock_status = 'Stockout') AS "Stockout",
                count(*) FILTER (WHERE stock_status = 'Below safety stock') AS "Below safety stock",
                count(*) FILTER (WHERE stock_status = 'Overstock') AS "Overstock"
         FROM bi.ier_stock_position WHERE $__timeFilter(snapshot_date) AND {P_FILTER} GROUP BY 1 ORDER BY 1""",
     24, 9, dict(format="time_series", colors=STATUS_COLORS)),
    ("Action list: stocked out or below reorder point (latest day)", "table",
     f"""SELECT warehouse_name AS "Warehouse", generic_name AS "Medicine", stock_status AS "Status",
                available_packs AS "Available", quarantine_packs AS "In QC", round(reorder_point_packs) AS "Reorder point",
                round(avg_daily_outflow, 1) AS "Avg daily outflow", days_of_cover AS "Days of cover",
                stockout_risk_score AS "Risk score"
         FROM bi.ier_stock_position WHERE {P_LATEST} AND stock_status IN ('Stockout', 'Below safety stock', 'Reorder now')
         ORDER BY stockout_risk_score DESC, avg_daily_outflow DESC LIMIT 50""", 14, 10, {}),
    ("Overstock list (latest day)", "table",
     f"""SELECT warehouse_name AS "Warehouse", generic_name AS "Medicine", available_packs AS "Available",
                round(max_stock_packs) AS "Max stock", available_packs - round(max_stock_packs) AS "Excess packs",
                days_of_cover AS "Days of cover", bin_utilization_pct AS "Bin use %"
         FROM bi.ier_stock_position WHERE {P_LATEST} AND stock_status = 'Overstock'
         ORDER BY "Excess packs" DESC LIMIT 50""", 10, 10, {}),
]

# ------------------------------------------------------------------ IER 2: near-expiry risk matrix
def bucket_value(b, color):
    return (f"Value expiring in {b}", "stat",
            f"SELECT sum(value_wholesale_usd) AS v FROM bi.ier_expiry_daily WHERE {E_LATEST} AND expiry_bucket = '{b}'",
            4, 4, dict(unit="currencyUSD", decimals=0, color=color))


MATRIX_COLS = ", ".join(f"""round(sum(value_wholesale_usd) FILTER (WHERE expiry_bucket = '{b}')) AS "{b} (USD)\""""
                        for b in ("0-30 days", "31-60 days", "61-90 days", "91-180 days"))
MATRIX_HEAT = [{"color": "transparent", "value": None}, {"color": YELLOW, "value": 1}, {"color": ORANGE, "value": 10000},
               {"color": RED, "value": 50000}]


def matrix(title, dim, w):
    sql = f"""SELECT {dim} AS "{title.split(' x ')[0]}", {MATRIX_COLS},
                     round(sum(value_wholesale_usd) FILTER (WHERE bucket_order BETWEEN 1 AND 3)) AS "Total <= 90 days (USD)",
                     sum(packs) FILTER (WHERE bucket_order BETWEEN 1 AND 3) AS "Packs <= 90 days"
              FROM bi.ier_expiry_daily WHERE {E_LATEST} AND bucket_order BETWEEN 1 AND 4
              GROUP BY 1 ORDER BY "Total <= 90 days (USD)" DESC NULLS LAST, "91-180 days (USD)" DESC"""
    p = (title, "table", sql, w, 9, dict(thresholds=MATRIX_HEAT, desc="Rows = only those with stock expiring within 180 days. Cell colour: yellow > $0, orange > $10k, red > $50k at wholesale price."))
    return p


IER2 = [
    bucket_value("0-30 days", RED), bucket_value("31-60 days", ORANGE), bucket_value("61-90 days", YELLOW),
    ("Packs expiring within 90 days", "stat",
     f"SELECT sum(packs) AS p FROM bi.ier_expiry_daily WHERE {E_LATEST} AND bucket_order BETWEEN 1 AND 3", 4, 4,
     dict(decimals=0, color=ORANGE)),
    ("Share of stock value expiring within 90 days", "stat",
     f"""SELECT 100 * sum(value_wholesale_usd) FILTER (WHERE bucket_order BETWEEN 1 AND 3) / nullif(sum(value_wholesale_usd), 0) AS pct
         FROM bi.ier_expiry_daily WHERE {E_LATEST}""", 4, 4,
     dict(unit="percent", decimals=2, thresholds=[{"color": GREEN, "value": None}, {"color": YELLOW, "value": 2}, {"color": RED, "value": 5}])),
    AS_OF_PANEL,
    matrix("Warehouse x expiry window (value at risk)", "warehouse_name", 12),
    matrix("Therapeutic class x expiry window (value at risk)", "therapeutic_class", 12),
    ("Value at risk over time by expiry window (wholesale USD)", "timeseries",
     f"""SELECT snapshot_date AS time, sum(value_wholesale_usd) FILTER (WHERE expiry_bucket = '0-30 days') AS "0-30 days",
                sum(value_wholesale_usd) FILTER (WHERE expiry_bucket = '31-60 days') AS "31-60 days",
                sum(value_wholesale_usd) FILTER (WHERE expiry_bucket = '61-90 days') AS "61-90 days"
         FROM bi.ier_expiry_daily WHERE $__timeFilter(snapshot_date) AND {P_FILTER} GROUP BY 1 ORDER BY 1""",
     24, 9, dict(format="time_series", unit="currencyUSD", stacked=True, colors=BUCKET_COLORS)),
    ("Lots expiring within 90 days (newest snapshot)", "table",
     """SELECT warehouse_name AS "Warehouse", zone_id AS "Zone", generic_name AS "Medicine", lot_id AS "Lot",
               production_batch_id AS "Batch", batch_expiry_date AS "Expiry date", days_to_expiry AS "Days left",
               pct_shelf_life_left AS "Shelf life left %", available_packs AS "Available", closing_packs AS "On hand",
               round(value_wholesale_usd) AS "Value (USD)"
        FROM bi.ier_lot_latest WHERE days_to_expiry <= 90 AND warehouse_name IN ($warehouse)
        ORDER BY days_to_expiry, value_wholesale_usd DESC""", 24, 9,
     dict(desc="Lot-level detail on the newest snapshot day. Pick these first or move them to faster-selling locations.")),
]

# ------------------------------------------------------------------ IER 3: FEFO compliance
FEFO = ("""100 - 100.0 * sum(fefo_violations_recomputed) / nullif(sum(pick_events), 0) AS "Recomputed FEFO %",
           100 - 100.0 * sum(fefo_violations_wms) / nullif(sum(pick_events), 0) AS "WMS-reported FEFO %\"""")
IER3 = [
    ("Recomputed FEFO compliance", "stat",
     f"SELECT 100 - 100.0 * sum(fefo_violations_recomputed) / nullif(sum(pick_events), 0) AS pct FROM bi.ier_fefo_daily WHERE {F_FILTER}",
     5, 4, dict(unit="percent", decimals=1, thresholds=[{"color": RED, "value": None}, {"color": YELLOW, "value": 90}, {"color": GREEN, "value": 97}],
                desc="Share of picks where no lot of the same medicine in the same warehouse with an EARLIER expiry still had available stock that day.")),
    ("WMS-reported FEFO compliance", "stat",
     f"SELECT 100 - 100.0 * sum(fefo_violations_wms) / nullif(sum(pick_events), 0) AS pct FROM bi.ier_fefo_daily WHERE {F_FILTER}",
     5, 4, dict(unit="percent", decimals=1, color=BLUE, desc="Based on the FEFOComplianceFlag sent by the warehouse system.")),
    ("Pick events", "stat", f"SELECT sum(pick_events) AS n FROM bi.ier_fefo_daily WHERE {F_FILTER}", 5, 4, dict(decimals=0)),
    ("FEFO violations (recomputed)", "stat", f"SELECT sum(fefo_violations_recomputed) AS n FROM bi.ier_fefo_daily WHERE {F_FILTER}",
     5, 4, dict(decimals=0, color=RED)),
    AS_OF_PANEL,
    ("FEFO compliance score per warehouse", "barchart",
     f"""SELECT region || ' - ' || warehouse_id AS warehouse, {FEFO}
         FROM bi.ier_fefo_daily WHERE {F_FILTER} GROUP BY 1 ORDER BY 2""",
     12, 10, dict(unit="percent", decimals=1, min=75, max=100, show_value="always", colors=SOURCE_COLORS,
                  desc="Bars start at 75% so the gaps between warehouses are visible.")),
    ("Recomputed FEFO % - cold room vs ambient zones", "barchart",
     f"""SELECT region || ' - ' || warehouse_id AS warehouse,
                100 - 100.0 * sum(fefo_violations_recomputed) FILTER (WHERE zone_type = 'Cold room') / nullif(sum(pick_events) FILTER (WHERE zone_type = 'Cold room'), 0) AS "Cold room",
                100 - 100.0 * sum(fefo_violations_recomputed) FILTER (WHERE zone_type = 'Ambient') / nullif(sum(pick_events) FILTER (WHERE zone_type = 'Ambient'), 0) AS "Ambient"
         FROM bi.ier_fefo_daily WHERE {F_FILTER} GROUP BY 1 ORDER BY 1""",
     12, 10, dict(unit="percent", decimals=1, min=75, max=100, show_value="always", colors={"Cold room": BLUE, "Ambient": YELLOW})),
    ("Weekly recomputed FEFO % by warehouse", "timeseries",
     f"""SELECT date_trunc('week', snapshot_date) AS time, warehouse_name AS metric,
                100 - 100.0 * sum(fefo_violations_recomputed) / nullif(sum(pick_events), 0) AS value
         FROM bi.ier_fefo_daily WHERE {F_FILTER} GROUP BY 1, 2 ORDER BY 1""",
     24, 9, dict(format="time_series", unit="percent", soft_min=60)),
    ("FEFO scorecard", "table",
     f"""SELECT warehouse_name AS "Warehouse", max(region) AS "Region", sum(pick_events) AS "Picks",
                sum(fefo_violations_wms) AS "WMS violations", sum(fefo_violations_recomputed) AS "Recomputed violations",
                round(100 - 100.0 * sum(fefo_violations_wms) / nullif(sum(pick_events), 0), 2) AS "WMS FEFO %",
                round(100 - 100.0 * sum(fefo_violations_recomputed) / nullif(sum(pick_events), 0), 2) AS "Recomputed FEFO %",
                sum(packs_picked) AS "Packs picked"
         FROM bi.ier_fefo_daily WHERE {F_FILTER} GROUP BY 1 ORDER BY "Recomputed FEFO %\"""", 24, 8, {}),
]

# ------------------------------------------------------------------ IER 0: data engineering
IER0 = [
    ("Newest snapshot day loaded", "stat",
     "SELECT to_char(max(snapshot_to), 'DD Mon YYYY') AS d FROM ops.ier_extract_log WHERE status = 'LOADED'", 5, 4,
     dict(color=GREY, fields="/^d$/", desc="Freshness of the IER mart.")),
    ("Snapshot rows extracted (last run)", "stat",
     "SELECT rows_extracted FROM ops.ier_extract_log WHERE source_key = 'warehouse' ORDER BY extract_id DESC LIMIT 1",
     5, 4, dict(decimals=0)),
    ("SnapshotDate partitions written (last run)", "stat",
     "SELECT partitions FROM ops.ier_extract_log WHERE source_key = 'warehouse' ORDER BY extract_id DESC LIMIT 1",
     5, 4, dict(decimals=0)),
    ("Pending extracts", "stat", "SELECT count(*) AS n FROM ops.ier_extract_log WHERE status = 'PENDING'", 4, 4,
     dict(decimals=0, thresholds=[{"color": GREEN, "value": None}, {"color": ORANGE, "value": 1}],
          desc="Extracted but not yet loaded into the mart. Should be 0 after a refresh.")),
    ("DQ checks passed (last run)", "stat",
     """SELECT 100.0 * count(*) FILTER (WHERE passed) / nullif(count(*), 0) AS pct FROM ops.ier_dq_check
        WHERE checked_at = (SELECT max(checked_at) FROM ops.ier_dq_check)""", 5, 4,
     dict(unit="percent", decimals=0, thresholds=[{"color": RED, "value": None}, {"color": GREEN, "value": 100}])),
    ("Rows extracted per run and source", "barchart",
     """SELECT 'Extract ' || extract_id || ' (R' || coalesce(refresh_id::text, '-') || ')' AS run,
               sum(rows_extracted) FILTER (WHERE source_key = 'warehouse') AS "Warehouse snapshots",
               sum(rows_extracted) FILTER (WHERE source_key = 'delivery') AS "Shipment lines",
               sum(rows_extracted) FILTER (WHERE source_key = 'manufacturing') AS "Production batches"
        FROM ops.ier_extract_log GROUP BY extract_id, refresh_id ORDER BY extract_id""",
     12, 9, dict(orientation="horizontal", stacking="normal", show_value="never",
                 colors={"Warehouse snapshots": BLUE, "Shipment lines": ORANGE, "Production batches": GREEN})),
    ("IER step run time per refresh (s)", "barchart",
     """SELECT 'R' || coalesce(e.refresh_id::text, '-') AS refresh, sum(e.duration_s) AS "Extraction",
               max((r.details->>'duration_s')::numeric) AS "Transform"
        FROM ops.ier_extract_log e LEFT JOIN ops.pipeline_run r ON r.step = 'transform_ier_mart' AND r.refresh_id = e.refresh_id
        GROUP BY e.refresh_id ORDER BY e.refresh_id""",
     12, 9, dict(unit="s", decimals=2, show_value="always", colors={"Extraction": BLUE, "Transform": ORANGE})),
    ("Daily snapshot volume (rows per SnapshotDate partition)", "timeseries",
     """SELECT "SnapshotDate"::timestamp AS time, count(*) AS "Snapshot rows"
        FROM staging.stg_warehouse WHERE $__timeFilter("SnapshotDate") GROUP BY 1 ORDER BY 1""",
     24, 8, dict(format="time_series", bars=True, colors={"Snapshot rows": BLUE},
                 desc="One bar per daily partition: the number of lots that reported that day.")),
    ("Data-quality checks (latest result per check)", "table",
     """SELECT DISTINCT ON (check_name) check_name AS "Check", refresh_id AS "Refresh", rows_checked AS "Rows checked",
               rows_failed AS "Rows failed", CASE WHEN passed THEN 'PASS' ELSE 'FAIL' END AS "Result", details AS "Details"
        FROM ops.ier_dq_check ORDER BY check_name, checked_at DESC""", 14, 9, {}),
    ("Extraction log", "table",
     """SELECT extract_id AS "Extract", refresh_id AS "Refresh", source_key AS "Source", rows_extracted AS "Rows",
               snapshot_from AS "Snapshots from", snapshot_to AS "to", partitions AS "Partitions", duration_s AS "Seconds",
               status AS "Status" FROM ops.ier_extract_log ORDER BY extract_id DESC, source_key""", 10, 9, {}),
]

DASHBOARDS = {
    "ier_00_pipeline_data_quality": ("IER 0 | Pipeline & Data Quality (data engineering)", IER0, [], ["observability", "ier"]),
    "ier_01_stockout_overstock": ("IER 1 | Regional Warehouse Stockout vs Overstock Monitor", IER1, ["warehouse", "tclass"], ["bi", "ier"]),
    "ier_02_near_expiry_risk": ("IER 2 | Near-Expiry Risk Matrix (30/60/90 days)", IER2, ["warehouse", "tclass"], ["bi", "ier"]),
    "ier_03_fefo_compliance": ("IER 3 | FEFO Compliance Score per Warehouse", IER3, ["warehouse_f"], ["bi", "ier"]),
}


def build():
    OUT.mkdir(parents=True, exist_ok=True)
    for uid, (title, panels, var_keys, tags) in DASHBOARDS.items():
        dash = {"uid": uid, "title": title, "tags": ["pharma", "phase2"] + tags, "timezone": "browser",
                "schemaVersion": 39, "version": 1, "editable": True, "refresh": "30s",
                "time": {"from": "2025-01-01T00:00:00.000Z", "to": "now"},
                "templating": {"list": [VARS[k] for k in var_keys]},
                "links": [{"title": "IER dashboards", "type": "dashboards", "tags": ["ier"], "asDropdown": True},
                          {"title": "SDI BI dashboards", "type": "dashboards", "tags": ["bi"], "asDropdown": True}],
                "panels": layout(panels)}
        for p in dash["panels"]:
            if p["title"].endswith("(value at risk)"):          # heat-map style matrix cells
                p["fieldConfig"]["defaults"]["custom"]["cellOptions"] = {"type": "color-background", "mode": "basic"}
                p["fieldConfig"]["defaults"]["unit"] = "currencyUSD"
                p["fieldConfig"]["overrides"] = [
                    {"matcher": {"id": "byRegexp", "options": "^(Warehouse|Therapeutic class|Packs <= 90 days)$"},
                     "properties": [{"id": "custom.cellOptions", "value": {"type": "auto"}}, {"id": "unit", "value": "short"}]}]
        (OUT / f"{uid}.json").write_text(json.dumps(dash, indent=2))
        print("wrote", uid)


if __name__ == "__main__":
    build()

"""Builds the two Milestone 3 (IER) Excel deliverables from the LIVE warehouse.

  docs/Milestone.3.IER.DWH.Excel.xlsx  - star schema, data dictionary, rules, partitions, refresh log, DQ checks, samples
  docs/Milestone.3.IER.BI.Excel.xlsx   - dashboard catalog, KPIs per refresh, stock position, expiry matrix, FEFO scorecard

Run after refresh 2 (inside the Airflow container, so it reads your own run):
  docker compose exec airflow-scheduler pip install --user openpyxl matplotlib
  docker compose exec airflow-scheduler python /opt/pipeline/scripts/build_m3_excels.py
"""
import sys
from pathlib import Path

from openpyxl import Workbook
from openpyxl.drawing.image import Image
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "grafana"))
from pipeline.db import duck_conn, pg_query_df  # noqa: E402
from pipeline import ier_transform as T  # noqa: E402

DOCS = ROOT / "docs"
F = "Arial"
HEAD = PatternFill("solid", fgColor="1F3A5F")
SUB = PatternFill("solid", fgColor="E8EEF5")
INPUT = Font(name=F, size=10, color="0000FF")
THIN = Border(*(Side(style="thin", color="D0D0D0"),) * 4)
GROUP = "Group: Qadrain Qadir, Muhammad Alam"
STATUSES = ["Stockout", "Below safety stock", "Reorder now", "Healthy", "Overstock", "Inactive"]


def sheet(wb, name, title, note=None):
    ws = wb.create_sheet(name)
    ws["A1"] = title
    ws["A1"].font = Font(name=F, size=14, bold=True, color="1F3A5F")
    if note:
        ws["A2"] = note
        ws["A2"].font = Font(name=F, size=9, italic=True, color="595959")
    return ws


def table(ws, r0, headers, rows, widths=None, fmt=None):
    """Write a header row + rows starting at row r0. Strings starting with '=' are formulas."""
    for j, h in enumerate(headers, 1):
        c = ws.cell(r0, j, h)
        c.font, c.fill, c.border = Font(name=F, size=10, bold=True, color="FFFFFF"), HEAD, THIN
        c.alignment = Alignment(wrap_text=True, vertical="center")
    for i, row in enumerate(rows, r0 + 1):
        for j, v in enumerate(row, 1):
            if hasattr(v, "item"):
                v = v.item()
            if v != v:          # NaN
                v = None
            c = ws.cell(i, j, v)
            c.font, c.border = Font(name=F, size=10), THIN
            if fmt and headers[j - 1] in fmt:
                c.number_format = fmt[headers[j - 1]]
    for j, h in enumerate(headers, 1):
        w = (widths or {}).get(h) or min(max(len(str(h)), *(len(str(r[j - 1])) for r in rows[:200]) if rows else 0) + 2, 60)
        ws.column_dimensions[get_column_letter(j)].width = max(w, 9)
    ws.freeze_panes = ws.cell(r0 + 1, 1)
    return r0 + len(rows)


def df_rows(df):
    return [list(r) for r in df.itertuples(index=False)]


# ============================================================================ DWH workbook
TABLE_INFO = {
    "dim_date": ("Dimension (conformed, role-playing)", "one calendar day", "date_key (yyyymmdd)", "static", "generated 2020-2030; shared with SDI mart"),
    "dim_medicine": ("Dimension (conformed, SCD Type 2)", "one version of a medicine", "medicine_key", "Type 2 on price/cost/safety stock/status", "01_master_data (built by SDI transform)"),
    "dim_warehouse": ("Dimension (Type 1)", "one warehouse", "warehouse_key", "Type 1", "04_warehouse_data + city/state from 03"),
    "dim_storage_zone": ("Dimension (Type 1, outrigger)", "one storage zone", "zone_key", "Type 1", "04_warehouse_data"),
    "dim_lot": ("Dimension (Type 1)", "one warehouse lot + its batch and inbound shipment", "lot_key", "Type 1 (refreshed when late data arrives)", "04 + 02_manufacturing + 03_delivery"),
    "dim_inventory_status": ("Junk dimension", "one combination of status flags", "status_key", "insert-only", "04_warehouse_data"),
    "fact_inventory_snapshot": ("Fact - periodic snapshot", "one lot on one day", "inventory_snapshot_id; FKs to all dims", "append (incremental)", "04_warehouse_data via daily extract"),
    "fact_replenishment_daily": ("Fact - daily position (derived)", "one warehouse x medicine x day", "(snapshot_date_key, warehouse_key, medicine_key)", "rebuilt for the new dates each refresh", "fact_inventory_snapshot + dim_lot + dim_medicine"),
}

COLUMN_NOTES = {
    "days_remaining_shelf_life": "Days until the lot's expiry date (DaysToExpiry)",
    "pct_shelf_life_remaining": "Days left / (shelf life months x 30.44) x 100",
    "value_at_wholesale_usd": "closing packs x wholesale price of the SCD2 version valid on that day",
    "value_at_cost_usd": "closing packs x unit manufacturing cost",
    "fefo_violation_source": "1 when the lot was picked and the WMS FEFOComplianceFlag = N",
    "fefo_violation_derived": "1 when the lot was picked while an earlier-expiring lot of the same medicine in the same warehouse still had available stock that day",
    "pick_event": "1 when shipped packs > 0",
    "closing_packs": "semi-additive: sum across lots, never across days",
    "avg_daily_outflow_30d": "average packs shipped per day over the last 30 days (days without shipments count as 0)",
    "days_of_cover": "available packs / avg daily outflow",
    "safety_stock_packs": "avg daily outflow x safety stock days (from dim_medicine)",
    "reorder_point_packs": "avg daily outflow x (lead time days + safety stock days)",
    "max_stock_packs": "reorder point + 60 days of demand (overstock threshold)",
    "lead_time_days": "average order-to-receipt days of this medicine's lots (manufacturing order date -> warehouse receipt)",
    "stockout_risk_score": "0 = available above reorder point, 100 = stocked out; linear in between",
    "stock_status": "Stockout / Below safety stock / Reorder now / Healthy / Overstock / Inactive",
    "order_to_receipt_days": "manufacturing order date -> delivery at the warehouse",
    "shelf_life_at_receipt_days": "days of shelf life left when the lot arrived",
    "expiry_bucket": "Expired / 0-30 / 31-60 / 61-90 / 91-180 / >180 days",
    "load_extract_id": "which daily extract loaded the row (lineage)",
}

RULES = [
    ("Days Remaining Shelf Life", "BatchExpiryDate - SnapshotDate (DaysToExpiry)", "fact_inventory_snapshot.days_remaining_shelf_life"),
    ("% shelf life remaining", "days left / (ShelfLifeMonths x 30.44) x 100", "fact_inventory_snapshot.pct_shelf_life_remaining"),
    ("Expiry bucket", "Expired (<=0), 0-30, 31-60, 61-90, 91-180, >180 days", "dim_inventory_status.expiry_bucket"),
    ("Value at risk", "closing packs x wholesale price valid on the snapshot day (SCD2 lookup)", "value_at_wholesale_usd"),
    ("FEFO compliance % (recomputed)", "1 - picks where an earlier-expiring lot of the same medicine in the same warehouse still had available, unexpired stock / all picks", "fefo_violation_derived"),
    ("FEFO compliance % (WMS)", "1 - picks with FEFOComplianceFlag = N / all picks", "fefo_violation_source"),
    ("Demand rate", f"average packs shipped per day over the last {T.OUTFLOW_WINDOW_DAYS} days", "avg_daily_outflow_30d"),
    ("Lead time", f"average order-to-receipt days of the medicine's lots (default {T.DEFAULT_LEAD_TIME_DAYS} if none)", "lead_time_days"),
    ("Safety stock", "demand rate x SafetyStockDays from the medicine master", "safety_stock_packs"),
    ("Reorder point", "demand rate x (lead time + safety stock days)", "reorder_point_packs"),
    ("Overstock threshold (max stock)", f"reorder point + {T.REVIEW_PERIOD_DAYS} days of demand", "max_stock_packs"),
    ("Stockout", "available = 0 while demand rate > 0", "stock_status"),
    ("Inactive", "available = 0 and no shipments for 30 days (not monitored)", "stock_status"),
    ("Below safety stock / Reorder now / Healthy / Overstock", "available < safety stock / < reorder point / <= max stock / > max stock", "stock_status"),
    ("Stockout risk score", "100 x (1 - available / reorder point), clipped to 0-100; 100 when stocked out", "stockout_risk_score"),
    ("Still stocked", f"a warehouse x medicine with no lot for {T.DELIST_AFTER_DAYS} days is no longer tracked", "fact_replenishment_daily"),
    ("Partitioning", "bronze extract: one folder per SnapshotDate; gold parquet: snapshot_year / snapshot_month", "data/warehouse"),
]


def build_dwh(con):
    wb = Workbook()
    ws = wb.active
    ws.title = "Overview"
    lines = [
        ("Milestone 3 - Inventory, Expiry & Replenishment (IER) Data Warehouse", True),
        (GROUP, False), ("Course: Intelligent Data Architectures (Fall 2026), IBA Karachi", False), ("", False),
        ("Sources: 02_manufacturing_data, 03_manufacturer_delivery_data, 04_warehouse_data + conformed Dim_Medicine", False),
        ("Pipeline: staging -> ier_01_daily_snapshot (parquet per SnapshotDate) -> ier_02_transform_mart (DuckDB) -> ier_03_publish_bi (Postgres bi)", False),
        ("All numbers in this workbook are read from the warehouse by scripts/build_m3_excels.py after refresh 2.", False), ("", False),
        ("Sheets", True),
        ("Star_Schema - tables, grain, keys, row counts", False), ("Data_Dictionary - every IER column with type and meaning", False),
        ("Business_Rules - metric definitions and thresholds (assumptions)", False),
        ("Refresh_Log - what each refresh extracted and loaded", False), ("Partitions - snapshot rows per SnapshotDate partition", False),
        ("DQ_Checks - data-quality results per refresh", False), ("Replenishment_Latest - newest day, with Excel formulas re-checking the metrics", False),
        ("Snapshot_Sample - 300 lot-day rows of the newest day, readable", False),
    ]
    for i, (t, b) in enumerate(lines, 1):
        ws.cell(i, 1, t).font = Font(name=F, size=14 if i == 1 else 10, bold=b, color="1F3A5F" if b else "000000")
    ws.column_dimensions["A"].width = 120

    ws = sheet(wb, "Star_Schema", "IER star schema (fact constellation with the SDI mart)",
               "dim_date and dim_medicine are shared with the Milestone 1 SDI mart.")
    rows = []
    for t, (kind, grain, keys, scd, src) in TABLE_INFO.items():
        n = con.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
        rows.append([t, kind, grain, keys, scd, src, n])
    table(ws, 4, ["Table", "Type", "Grain", "Keys", "Load / history", "Source", "Rows"], rows,
          widths={"Grain": 40, "Source": 42, "Keys": 34, "Load / history": 32}, fmt={"Rows": "#,##0"})

    ws = sheet(wb, "Data_Dictionary", "Data dictionary - IER tables")
    cols = con.execute(f"""SELECT table_name, column_name, data_type FROM information_schema.columns
                           WHERE table_name IN ({",".join(f"'{t}'" for t in TABLE_INFO if t not in ('dim_date', 'dim_medicine'))})
                           ORDER BY table_name, ordinal_position""").fetchall()
    table(ws, 4, ["Table", "Column", "Type", "Meaning"], [[t, c, d, COLUMN_NOTES.get(c, "")] for t, c, d in cols],
          widths={"Meaning": 90})

    ws = sheet(wb, "Business_Rules", "Metric definitions and thresholds (assumptions)",
               "Thresholds are constants at the top of src/pipeline/ier_transform.py and can be changed in one place.")
    table(ws, 4, ["Metric / rule", "Definition", "Where stored"], [list(r) for r in RULES],
          widths={"Definition": 95, "Metric / rule": 34, "Where stored": 36})

    ws = sheet(wb, "Refresh_Log", "What each refresh extracted (ops.ier_extract_log) and the mart size after it")
    ex = pg_query_df("""SELECT refresh_id, extract_id, source_key, rows_extracted, snapshot_from, snapshot_to, partitions,
                               duration_s::float, status FROM ops.ier_extract_log ORDER BY extract_id, source_key""")
    end = table(ws, 4, ["Refresh", "Extract", "Source", "Rows extracted", "Snapshots from", "Snapshots to", "Partitions",
                        "Seconds", "Status"], df_rows(ex), fmt={"Rows extracted": "#,##0", "Seconds": "0.00"})
    pr = pg_query_df("""SELECT refresh_id, (details->>'new_snapshot_rows')::int new_rows, (details->>'fact_snapshot_total')::int fact_total,
                               (details->>'fact_replenishment_total')::int pos_total, (details->>'dim_lot_rows')::int lots,
                               (details->>'duration_s')::float secs, status
                        FROM ops.pipeline_run WHERE step = 'transform_ier_mart' AND (details->>'new_snapshot_rows')::int > 0
                        ORDER BY run_id""")
    r = end + 3
    ws.cell(r - 1, 1, "Transform results per refresh (ops.pipeline_run)").font = Font(name=F, bold=True)
    table(ws, r, ["Refresh", "New snapshot rows", "fact_inventory_snapshot rows", "fact_replenishment_daily rows",
                  "dim_lot rows", "Seconds", "Status"], df_rows(pr), fmt={c: "#,##0" for c in
          ["New snapshot rows", "fact_inventory_snapshot rows", "fact_replenishment_daily rows", "dim_lot rows"]})
    ws.freeze_panes = None

    ws = sheet(wb, "Partitions", "Snapshot rows per SnapshotDate partition (newest 120 days) and per month",
               "The bronze extract writes one folder per SnapshotDate: ier_extract/warehouse/snapshot_date=YYYY-MM-DD/")
    p = con.execute("""SELECT d.full_date, count(*) n, sum(closing_packs) packs FROM fact_inventory_snapshot f
                       JOIN dim_date d ON d.date_key = f.snapshot_date_key GROUP BY 1 ORDER BY 1 DESC LIMIT 120""").fetchall()
    end = table(ws, 4, ["SnapshotDate partition", "Lot rows", "Packs on hand"], [list(x) for x in p],
                fmt={"SnapshotDate partition": "yyyy-mm-dd", "Lot rows": "#,##0", "Packs on hand": "#,##0"})
    m = con.execute("""SELECT d.year_month, count(DISTINCT d.full_date) n_days, count(*) n FROM fact_inventory_snapshot f
                       JOIN dim_date d ON d.date_key = f.snapshot_date_key GROUP BY 1 ORDER BY 1""").fetchall()
    for j, h in enumerate(["Month (gold partition)", "Daily partitions", "Rows"], 5):
        c = ws.cell(4, j, h)
        c.font, c.fill = Font(name=F, bold=True, color="FFFFFF"), HEAD
    for i, (ym, dd, n) in enumerate(m, 5):
        ws.cell(i, 5, ym).font = Font(name=F)
        ws.cell(i, 6, dd).font = Font(name=F)
        ws.cell(i, 7, n).font = Font(name=F)
        ws.cell(i, 7).number_format = "#,##0"
    tr = 5 + len(m)
    ws.cell(tr, 5, "Total").font = Font(name=F, bold=True)
    ws.cell(tr, 6, f"=SUM(F5:F{tr - 1})").font = Font(name=F, bold=True)
    ws.cell(tr, 7, f"=SUM(G5:G{tr - 1})").font = Font(name=F, bold=True)
    ws.cell(tr, 7).number_format = "#,##0"
    for col, w in (("E", 22), ("F", 16), ("G", 12)):
        ws.column_dimensions[col].width = w

    ws = sheet(wb, "DQ_Checks", "Data-quality checks run by ier_02_transform_mart (ops.ier_dq_check)")
    dq = pg_query_df("""SELECT refresh_id, check_name, rows_checked, rows_failed, CASE WHEN passed THEN 'PASS' ELSE 'FAIL' END,
                               coalesce(details, '') FROM ops.ier_dq_check ORDER BY checked_at, check_name""")
    table(ws, 4, ["Refresh", "Check", "Rows checked", "Rows failed", "Result", "Details"], df_rows(dq),
          widths={"Details": 80, "Check": 36}, fmt={"Rows checked": "#,##0", "Rows failed": "#,##0"})

    ws = sheet(wb, "Replenishment_Latest", "Warehouse x medicine position on the newest snapshot day",
               "Columns M-O are Excel formulas that re-compute days of cover, reorder point and status from the stored inputs.")
    rp = con.execute("""
        SELECT d.full_date, w.warehouse_id, m.medicine_id, m.generic_name, r.available_packs, r.on_hand_packs,
               r.avg_daily_outflow_30d, r.safety_stock_days, r.lead_time_days, r.reorder_point_packs, r.max_stock_packs,
               r.stock_status
        FROM fact_replenishment_daily r JOIN dim_date d ON d.date_key = r.snapshot_date_key
        JOIN dim_warehouse w USING (warehouse_key) JOIN dim_medicine m USING (medicine_key)
        WHERE r.snapshot_date_key = (SELECT max(snapshot_date_key) FROM fact_replenishment_daily)
        ORDER BY w.warehouse_id, m.medicine_id""").fetchall()
    rows = []
    for i, x in enumerate(rp, 5):
        rows.append(list(x) + [f'=IF(G{i}>0,ROUND(E{i}/G{i},1),"-")',
                               f"=ROUND(G{i}*(I{i}+H{i}),0)",
                               f'=IF(AND(E{i}<=0,G{i}=0),"Inactive",IF(E{i}<=0,"Stockout",IF(E{i}<G{i}*H{i},"Below safety stock",'
                               f'IF(E{i}<N{i},"Reorder now",IF(E{i}>N{i}+G{i}*{T.REVIEW_PERIOD_DAYS},"Overstock","Healthy")))))',
                               f'=IF(O{i}=L{i},"match","CHECK")'])
    table(ws, 4, ["Snapshot date", "Warehouse", "Medicine ID", "Medicine", "Available", "On hand", "Avg daily outflow",
                  "Safety stock days", "Lead time days", "Reorder point (stored)", "Max stock (stored)", "Status (stored)",
                  "Days of cover (formula)", "Reorder point (formula)", "Status (formula)", "Check"], rows,
          fmt={"Snapshot date": "yyyy-mm-dd", "Available": "#,##0", "On hand": "#,##0", "Avg daily outflow": "0.00",
               "Reorder point (stored)": "#,##0", "Max stock (stored)": "#,##0", "Reorder point (formula)": "#,##0"},
          widths={"Status (formula)": 20, "Status (stored)": 20})
    n = len(rows)
    ws.cell(n + 6, 15, "Rows matching:").font = Font(name=F, bold=True)
    ws.cell(n + 6, 16, f'=COUNTIF(P5:P{n + 4},"match")&" / "&COUNTA(P5:P{n + 4})').font = Font(name=F, bold=True)

    ws = sheet(wb, "Snapshot_Sample", "fact_inventory_snapshot joined to its dimensions - newest day (first 300 lots)")
    s = con.execute("""
        SELECT d.full_date, w.warehouse_id, z.zone_id, l.lot_id, l.production_batch_id, m.generic_name, s.inventory_status,
               s.expiry_bucket, f.days_remaining_shelf_life, f.pct_shelf_life_remaining, f.opening_packs, f.received_packs,
               f.shipped_packs, f.closing_packs, f.available_packs, f.value_at_wholesale_usd, f.fefo_violation_source,
               f.fefo_violation_derived
        FROM fact_inventory_snapshot f JOIN dim_date d ON d.date_key = f.snapshot_date_key
        JOIN dim_warehouse w USING (warehouse_key) JOIN dim_storage_zone z USING (zone_key) JOIN dim_lot l USING (lot_key)
        JOIN dim_medicine m USING (medicine_key) JOIN dim_inventory_status s USING (status_key)
        WHERE f.snapshot_date_key = (SELECT max(snapshot_date_key) FROM fact_inventory_snapshot)
        ORDER BY w.warehouse_id, f.days_remaining_shelf_life LIMIT 300""").fetchall()
    table(ws, 4, ["Snapshot date", "Warehouse", "Zone", "Lot", "Batch", "Medicine", "Status", "Expiry bucket", "Days left",
                  "% shelf life left", "Opening", "Received", "Shipped", "Closing", "Available", "Value (USD)",
                  "FEFO miss (WMS)", "FEFO miss (recomputed)"], [list(x) for x in s],
          fmt={"Snapshot date": "yyyy-mm-dd", "Value (USD)": "$#,##0", "Closing": "#,##0", "Available": "#,##0"})
    out = DOCS / "Milestone.3.IER.DWH.Excel.xlsx"
    wb.save(out)
    return out


# ============================================================================ BI workbook
def build_bi():
    from build_ier_dashboards import DASHBOARDS
    wb = Workbook()
    ws = wb.active
    ws.title = "Overview"
    lines = [("Milestone 3 - IER BI layer (Grafana)", True), (GROUP, False), ("", False),
             ("BI tool: Grafana 11 reading the Postgres 'bi' schema (published from the DuckDB IER mart after every refresh).", False),
             ("Grafana folder: 'Pharma IER - Phase 2' with 4 dashboards (IER 0-3).", False),
             ("Values below are read from the bi tables by scripts/build_m3_excels.py.", False), ("", False),
             ("Sheets", True), ("Dashboard_Catalog - every panel, its type and the SQL behind it", False),
             ("KPIs_by_Refresh - headline numbers on the last day of each refresh (proves the dashboards changed)", False),
             ("Expiry_Matrix - warehouse x expiry window value at risk (SUMIFS formulas over Expiry_Data)", False),
             ("FEFO_Scorecard - picks and violations per warehouse; % columns are formulas", False),
             ("Stock_Position_Latest - newest day status per warehouse x medicine", False),
             ("Dashboard_Previews - pictures of the 4 dashboards", False)]
    for i, (t, b) in enumerate(lines, 1):
        ws.cell(i, 1, t).font = Font(name=F, size=14 if i == 1 else 10, bold=b, color="1F3A5F" if b else "000000")
    ws.column_dimensions["A"].width = 120

    ws = sheet(wb, "Dashboard_Catalog", "Dashboard catalog (generated from grafana/build_ier_dashboards.py)")
    rows = []
    for uid, (title, panels, _v, _t) in DASHBOARDS.items():
        for p in panels:
            rows.append([title, p[0], p[1], p[5].get("desc", ""), " ".join(p[2].split())[:3000]])
    table(ws, 4, ["Dashboard", "Panel", "Type", "What it tells", "SQL"], rows,
          widths={"Dashboard": 44, "Panel": 46, "What it tells": 50, "SQL": 90})

    # ---- KPIs on the last snapshot day of each refresh
    rs = pg_query_df("SELECT DISTINCT ON (refresh_id) refresh_id, snapshot_to FROM bi.ier_refresh_status ORDER BY refresh_id, published_at DESC")
    rs = rs.sort_values("refresh_id")
    days = [str(d) for d in rs["snapshot_to"]]
    ids = [int(x) for x in rs["refresh_id"]]
    ws = sheet(wb, "KPIs_by_Refresh", "Headline KPIs on the last snapshot day of each refresh",
               "Black = values from the bi tables; change columns and FEFO % are formulas.")
    hdr = ["KPI"] + [f"Refresh {i} ({d})" for i, d in zip(ids, days)] + ["Change R0 -> last"]
    kp = []
    for st in STATUSES:
        v = [int(pg_query_df("SELECT count(*) n FROM bi.ier_stock_position WHERE snapshot_date=%(d)s AND stock_status=%(s)s",
                             {"d": d, "s": st})["n"][0]) for d in days]
        kp.append([f"Medicines in status: {st}"] + v)
    for b in ("0-30 days", "31-60 days", "61-90 days", "91-180 days"):
        v = [float(pg_query_df("SELECT coalesce(sum(value_wholesale_usd),0) v FROM bi.ier_expiry_daily WHERE snapshot_date=%(d)s AND expiry_bucket=%(b)s",
                               {"d": d, "b": b})["v"][0]) for d in days]
        kp.append([f"Value expiring in {b} (USD)"] + v)
    for c in ("pick_events", "fefo_violations_recomputed", "fefo_violations_wms"):
        v = [int(pg_query_df(f"SELECT coalesce(sum({c}),0) v FROM bi.ier_fefo_daily WHERE snapshot_date <= %(d)s", {"d": d})["v"][0]) for d in days]
        kp.append([f"Cumulative {c.replace('_', ' ')}"] + v)
    k = len(days)
    first_row = 5
    for r_i, row in enumerate(kp, first_row):
        last = get_column_letter(1 + k)
        row.append(f"={last}{r_i}-B{r_i}")
    pe, rec, wms = first_row + len(kp) - 3, first_row + len(kp) - 2, first_row + len(kp) - 1
    kp.append(["FEFO compliance % (recomputed, cumulative)"] + [f"=1-{get_column_letter(j)}{rec}/{get_column_letter(j)}{pe}" for j in range(2, 2 + k)]
              + [f"={get_column_letter(1 + k)}{first_row + len(kp)}-B{first_row + len(kp)}"])
    kp.append(["FEFO compliance % (WMS, cumulative)"] + [f"=1-{get_column_letter(j)}{wms}/{get_column_letter(j)}{pe}" for j in range(2, 2 + k)]
              + [f"={get_column_letter(1 + k)}{first_row + len(kp)}-B{first_row + len(kp)}"])
    table(ws, 4, hdr, kp, widths={"KPI": 46})
    for r_i, row in enumerate(kp, first_row):
        for j in range(2, 3 + k):
            c = ws.cell(r_i, j)
            c.number_format = "0.00%" if "FEFO compliance" in row[0] else ("$#,##0" if "USD" in row[0] else "#,##0")
    for j in range(2, 3 + k):
        ws.column_dimensions[get_column_letter(j)].width = 24

    # ---- expiry matrix with SUMIFS
    ex = pg_query_df("""SELECT warehouse_name, generic_name, expiry_bucket, lots, packs, value_wholesale_usd::float v
                        FROM bi.ier_expiry_daily WHERE snapshot_date = (SELECT max(snapshot_date) FROM bi.ier_expiry_daily)
                        ORDER BY bucket_order, warehouse_name""")
    wsd = sheet(wb, "Expiry_Data", "Stock by expiry window on the newest day (input to Expiry_Matrix)")
    table(wsd, 4, ["Warehouse", "Medicine", "Expiry window", "Lots", "Packs", "Value (USD)"], df_rows(ex),
          fmt={"Value (USD)": "$#,##0", "Packs": "#,##0"})
    last = 4 + len(ex)
    ws = sheet(wb, "Expiry_Matrix", "Near-expiry risk matrix - value at wholesale price, newest day",
               "Every cell is a SUMIFS over Expiry_Data, so it updates if that sheet changes.")
    buckets = ["0-30 days", "31-60 days", "61-90 days", "91-180 days"]
    whs = sorted(ex["warehouse_name"].unique())
    rows = []
    for i, w in enumerate(whs, 5):
        rows.append([w] + [f"=SUMIFS(Expiry_Data!$F$5:$F${last},Expiry_Data!$A$5:$A${last},$A{i},Expiry_Data!$C$5:$C${last},\"{b}\")"
                           for b in buckets] + [f"=SUM(B{i}:D{i})", f"=IFERROR(F{i}/SUMIFS(Expiry_Data!$F$5:$F${last},Expiry_Data!$A$5:$A${last},$A{i}),0)"])
    t = 5 + len(whs)
    rows.append(["Total"] + [f"=SUM({c}5:{c}{t - 1})" for c in "BCDEF"] + [f"=IFERROR(F{t}/SUM(Expiry_Data!$F$5:$F${last}),0)"])
    table(ws, 4, ["Warehouse"] + [f"{b} (USD)" for b in buckets] + ["Total <= 90 days (USD)", "Share of warehouse stock value"], rows,
          widths={"Warehouse": 32})
    for r_i in range(5, t + 1):
        for j in range(2, 7):
            ws.cell(r_i, j).number_format = "$#,##0;($#,##0);-"
        ws.cell(r_i, 7).number_format = "0.00%"
    for j in range(1, 8):
        ws.cell(t, j).font = Font(name=F, bold=True)

    # ---- FEFO scorecard
    fe = pg_query_df("""SELECT warehouse_name, max(region) region, sum(pick_events) picks, sum(fefo_violations_wms) wms,
                               sum(fefo_violations_recomputed) rec FROM bi.ier_fefo_daily GROUP BY 1 ORDER BY 1""")
    ws = sheet(wb, "FEFO_Scorecard", "FEFO compliance score per warehouse (all history in the mart)")
    rows = [list(r) + [f"=1-D{i}/C{i}", f"=1-E{i}/C{i}", f"=G{i}-F{i}"] for i, r in enumerate(df_rows(fe), 5)]
    t = 5 + len(rows)
    rows.append(["All warehouses", "", f"=SUM(C5:C{t - 1})", f"=SUM(D5:D{t - 1})", f"=SUM(E5:E{t - 1})",
                 f"=1-D{t}/C{t}", f"=1-E{t}/C{t}", f"=G{t}-F{t}"])
    table(ws, 4, ["Warehouse", "Region", "Picks", "WMS violations", "Recomputed violations", "WMS FEFO %",
                  "Recomputed FEFO %", "Gap (recomputed - WMS)"], rows, widths={"Warehouse": 32})
    for r_i in range(5, t + 1):
        for j, f_ in ((3, "#,##0"), (4, "#,##0"), (5, "#,##0"), (6, "0.00%"), (7, "0.00%"), (8, "0.00%")):
            ws.cell(r_i, j).number_format = f_
    for j in range(1, 9):
        ws.cell(t, j).font = Font(name=F, bold=True)

    sp = pg_query_df("""SELECT warehouse_name, generic_name, therapeutic_class, available_packs, on_hand_packs, avg_daily_outflow::float,
                               days_of_cover::float, reorder_point_packs::float, max_stock_packs::float, stockout_risk_score::float, stock_status
                        FROM bi.ier_stock_position WHERE snapshot_date = (SELECT max(snapshot_date) FROM bi.ier_stock_position)
                        ORDER BY stockout_risk_score DESC, warehouse_name""")
    ws = sheet(wb, "Stock_Position_Latest", "Stock position on the newest day (input of dashboard IER 1)")
    table(ws, 4, ["Warehouse", "Medicine", "Therapeutic class", "Available", "On hand", "Avg daily outflow", "Days of cover",
                  "Reorder point", "Max stock", "Risk score", "Status"], df_rows(sp),
          fmt={"Available": "#,##0", "On hand": "#,##0", "Reorder point": "#,##0", "Max stock": "#,##0"})
    r = 6 + len(sp)
    ws.cell(r, 1, "Status count").font = Font(name=F, bold=True)
    for i, st in enumerate(STATUSES, r + 1):
        ws.cell(i, 1, st).font = Font(name=F)
        ws.cell(i, 2, f'=COUNTIF($K$5:$K${4 + len(sp)},A{i})').font = Font(name=F)

    ws = sheet(wb, "Dashboard_Previews", "Dashboard previews (same SQL as Grafana; live versions are in Grafana)")
    row = 3
    for uid in DASHBOARDS:
        png = DOCS / "dashboards" / f"{uid}.png"
        if png.exists():
            img = Image(str(png))
            img.width, img.height = img.width * 0.55, img.height * 0.55
            ws.add_image(img, f"A{row}")
            row += int(img.height / 20) + 3
    out = DOCS / "Milestone.3.IER.BI.Excel.xlsx"
    wb.save(out)
    return out


if __name__ == "__main__":
    con = duck_conn(read_only=True)
    try:
        print(build_dwh(con))
    finally:
        con.close()
    print(build_bi())

"""Phase 2 (IER) - transformation: PENDING bronze extracts -> DuckDB IER star schema.

Order of work
  1. read the PENDING extracts (snapshot partitions are pruned by SnapshotDate)
  2. reference copies of production batches (02) and shipment lines (03)
  3. dimensions: dim_warehouse, dim_storage_zone, dim_lot (Type 1), dim_inventory_status (junk)
  4. fact_inventory_snapshot (lot x day): SCD2 medicine lookup by snapshot date,
     shelf-life %, value at risk, derived FEFO check
  5. fact_replenishment_daily (warehouse x medicine x day) for the new dates:
     30-day outflow, days of cover, safety stock, reorder point, stock status
  6. gold parquet partitioned by snapshot year/month, data-quality checks
  7. mark extracts LOADED

dim_date and dim_medicine are the conformed dimensions built by the SDI
transform, so this step runs after it.
"""
from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from pathlib import Path

from .db import duck_conn, pg_conn
from .ier_extract import EXTRACT_DIR
from .config import WAREHOUSE_DIR

SQL_DIR = Path(__file__).parent / "sql"

# ---- business rules (assumptions, also written in the report) ---------------
OUTFLOW_WINDOW_DAYS = 30      # demand rate = average packs shipped per day over the last 30 days
REVIEW_PERIOD_DAYS = 60       # max stock = reorder point + 60 days of demand; above it = overstock
DELIST_AFTER_DAYS = 60        # a warehouse x medicine with no lot for 60 days is treated as no longer stocked
DEFAULT_LEAD_TIME_DAYS = 30   # used only if a medicine has no received lot yet


def _pending() -> dict[str, list]:
    with pg_conn() as conn, conn.cursor() as cur:
        cur.execute("""SELECT source_key, extract_id, snapshot_from, snapshot_to FROM ops.ier_extract_log
                       WHERE status = 'PENDING' ORDER BY extract_id""")
        out: dict[str, list] = {}
        for src, eid, f, t in cur.fetchall():
            out.setdefault(src, []).append((eid, f, t))
        return out


def _load_extracts(con, pending) -> dict:
    stats = {}
    for src in ("manufacturing", "delivery"):
        ids = [e for e, *_ in pending.get(src, [])]
        if ids:
            files = [f"'{(EXTRACT_DIR / src / f'extract_id={i}').as_posix()}/*.parquet'" for i in ids]
            con.execute(f"CREATE OR REPLACE TEMP TABLE new_{src} AS SELECT * FROM read_parquet([{','.join(files)}], hive_partitioning=true)")
        stats[f"new_{src}_rows"] = con.execute(f"SELECT count(*) FROM new_{src}").fetchone()[0] if ids else 0
    wh = pending.get("warehouse", [])
    if wh:
        ids = ",".join(str(e) for e, *_ in wh)
        lo, hi = min(f for _, f, _ in wh), max(t for _, _, t in wh)
        # partition pruning: only the SnapshotDate folders of the pending extracts are opened
        con.execute(f"""CREATE OR REPLACE TEMP TABLE new_wh AS
                        SELECT * FROM read_parquet('{(EXTRACT_DIR / 'warehouse').as_posix()}/*/*.parquet', hive_partitioning=true)
                        WHERE snapshot_date BETWEEN DATE '{lo}' AND DATE '{hi}' AND extract_id IN ({ids})""")
        stats["new_snapshot_rows"] = con.execute("SELECT count(*) FROM new_wh").fetchone()[0]
        stats["snapshot_from"], stats["snapshot_to"] = str(lo), str(hi)
    else:
        stats["new_snapshot_rows"] = 0
    return stats


def _exists(con, table) -> bool:
    return con.execute("SELECT count(*) FROM information_schema.tables WHERE table_name = ?", [table]).fetchone()[0] > 0


# ----------------------------------------------------------------------------- reference + dimensions
def load_reference(con, stats):
    if stats.get("new_manufacturing_rows"):
        if not _exists(con, "ref_batch"):
            con.execute("CREATE TABLE ref_batch AS SELECT * EXCLUDE (_load_id, extract_id) FROM new_manufacturing WHERE FALSE")
        con.execute("""DELETE FROM ref_batch WHERE "ProductionBatchID" IN (SELECT "ProductionBatchID" FROM new_manufacturing)""")
        con.execute("""INSERT INTO ref_batch SELECT * EXCLUDE (_load_id, extract_id) FROM new_manufacturing
                       QUALIFY row_number() OVER (PARTITION BY "ProductionBatchID" ORDER BY _load_id DESC) = 1""")
    if stats.get("new_delivery_rows"):
        if not _exists(con, "ref_shipment_line"):
            con.execute("CREATE TABLE ref_shipment_line AS SELECT * EXCLUDE (_load_id, extract_id) FROM new_delivery WHERE FALSE")
        con.execute("""DELETE FROM ref_shipment_line r USING new_delivery n
                       WHERE r."ShipmentID" = n."ShipmentID" AND r."ShipmentLineNumber" = n."ShipmentLineNumber" """)
        con.execute("""INSERT INTO ref_shipment_line SELECT * EXCLUDE (_load_id, extract_id) FROM new_delivery
                       QUALIFY row_number() OVER (PARTITION BY "ShipmentID", "ShipmentLineNumber" ORDER BY _load_id DESC) = 1""")


def load_dim_warehouse(con):
    city = ("""LEFT JOIN (SELECT DISTINCT ON ("DestinationWarehouseID") "DestinationWarehouseID" wid,
                          "DestinationCity" city, "DestinationState" state FROM ref_shipment_line) c ON c.wid = s.warehouse_id"""
            if _exists(con, "ref_shipment_line") else "LEFT JOIN (SELECT NULL wid, NULL city, NULL state) c ON FALSE")
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE src_wh AS
        SELECT s.*, c.city, c.state FROM (
            SELECT DISTINCT ON ("WarehouseID") "WarehouseID" warehouse_id, "WarehouseGLN" warehouse_gln,
                   "WarehouseName" warehouse_name,
                   CASE WHEN "WarehouseName" ILIKE '%cold chain%' THEN regexp_extract("WarehouseName", '^(.*) Cold', 1)
                        ELSE regexp_extract("WarehouseName", '^(\\S+)', 1) END region,
                   "WarehouseTotalCapacityPacks" total_capacity_packs
            FROM new_wh ORDER BY "WarehouseID", "SnapshotDate" DESC) s {city}""")
    con.execute("""UPDATE dim_warehouse SET warehouse_name = s.warehouse_name, total_capacity_packs = s.total_capacity_packs,
                   city = coalesce(s.city, dim_warehouse.city), state = coalesce(s.state, dim_warehouse.state)
                   FROM src_wh s WHERE dim_warehouse.warehouse_id = s.warehouse_id""")
    con.execute("""INSERT INTO dim_warehouse
                   SELECT (SELECT coalesce(max(warehouse_key), 0) FROM dim_warehouse) + row_number() OVER (ORDER BY warehouse_id),
                          warehouse_id, warehouse_gln, warehouse_name, region, city, state, total_capacity_packs
                   FROM src_wh s WHERE NOT EXISTS (SELECT 1 FROM dim_warehouse d WHERE d.warehouse_id = s.warehouse_id)""")


def load_dim_zone(con):
    con.execute("""
        INSERT INTO dim_storage_zone
        SELECT (SELECT coalesce(max(zone_key), 0) FROM dim_storage_zone) + row_number() OVER (ORDER BY zone_id), *
        FROM (SELECT DISTINCT "StorageZoneID" zone_id, "WarehouseID" warehouse_id, "StorageCondition" storage_condition,
                     CASE WHEN "StorageCondition" = '2-8 C' THEN 'Cold room' ELSE 'Ambient' END zone_type
              FROM new_wh) s
        WHERE NOT EXISTS (SELECT 1 FROM dim_storage_zone d WHERE d.zone_id = s.zone_id)""")


LOT_ENRICH = """
    SELECT l.lot_id, b."ProductionBatchID" production_batch_id, b."ManufacturingOrderID" manufacturing_order_id,
           b."PlantID" plant_id, b."ActualCompletionDate"::DATE batch_completion_date,
           b."BatchReleaseDate"::DATE batch_release_date, l.batch_expiry_date, b."YieldPct" batch_yield_pct,
           b."CostPerReleasedPackUSD" cost_per_pack_usd, b."ManufacturingLeadTimeDays" mfg_lead_time_days,
           l.inbound_shipment_id, l.inbound_line_no, sl."CarrierName" carrier_name, sl."TransportMode" transport_mode,
           sl."DispatchDate"::DATE dispatch_date, sl."ActualDeliveryDate"::DATE delivery_date,
           datediff('day', sl."DispatchDate"::DATE, sl."ActualDeliveryDate"::DATE) transit_days,
           datediff('day', b."OrderDate"::DATE, coalesce(sl."ActualDeliveryDate"::DATE, l.first_seen)) order_to_receipt_days,
           datediff('day', coalesce(sl."ActualDeliveryDate"::DATE, l.first_seen), l.batch_expiry_date) shelf_life_at_receipt_days
    FROM lots l
    LEFT JOIN ref_batch b ON b."ProductionBatchID" = l.production_batch_id
    LEFT JOIN ref_shipment_line sl ON sl."ShipmentID" = l.inbound_shipment_id AND sl."ShipmentLineNumber" = l.inbound_line_no"""


def load_dim_lot(con):
    con.execute("""
        CREATE OR REPLACE TEMP TABLE lots AS
        SELECT "WarehouseLotID" lot_id, any_value("ProductionBatchID") production_batch_id,
               any_value("InboundShipmentID") inbound_shipment_id, any_value("InboundShipmentLineNumber")::INTEGER inbound_line_no,
               max("BatchExpiryDate"::DATE) batch_expiry_date, min("SnapshotDate"::DATE) first_seen
        FROM new_wh GROUP BY 1""")
    for t in ("ref_batch", "ref_shipment_line"):     # empty stand-ins on a first run without them
        if not _exists(con, t):
            cols = ('"ProductionBatchID" VARCHAR, "ManufacturingOrderID" VARCHAR, "PlantID" VARCHAR, "ActualCompletionDate" DATE, '
                    '"BatchReleaseDate" DATE, "YieldPct" DOUBLE, "CostPerReleasedPackUSD" DOUBLE, "ManufacturingLeadTimeDays" INT, "OrderDate" DATE'
                    if t == "ref_batch" else
                    '"ShipmentID" VARCHAR, "ShipmentLineNumber" BIGINT, "CarrierName" VARCHAR, "TransportMode" VARCHAR, '
                    '"DispatchDate" DATE, "ActualDeliveryDate" DATE, "DestinationWarehouseID" VARCHAR, "DestinationCity" VARCHAR, "DestinationState" VARCHAR')
            con.execute(f"CREATE TABLE {t} ({cols})")
    con.execute(f"CREATE OR REPLACE TEMP TABLE src_lot AS {LOT_ENRICH}")
    # Type 1: existing lots are refreshed (e.g. their shipment line arrived later)
    con.execute("DELETE FROM src_lot s WHERE EXISTS (SELECT 1 FROM dim_lot d WHERE d.lot_id = s.lot_id AND d.delivery_date IS NOT NULL AND d.production_batch_id IS NOT NULL)")
    con.execute("""INSERT INTO dim_lot
                   SELECT coalesce(d.lot_key, (SELECT coalesce(max(lot_key), 0) FROM dim_lot)
                                   + row_number() OVER (PARTITION BY d.lot_key IS NULL ORDER BY s.lot_id)), s.*
                   FROM src_lot s LEFT JOIN dim_lot d USING (lot_id)
                   ON CONFLICT (lot_key) DO UPDATE SET
                       manufacturing_order_id = excluded.manufacturing_order_id, plant_id = excluded.plant_id,
                       batch_completion_date = excluded.batch_completion_date, batch_release_date = excluded.batch_release_date,
                       batch_yield_pct = excluded.batch_yield_pct, cost_per_pack_usd = excluded.cost_per_pack_usd,
                       mfg_lead_time_days = excluded.mfg_lead_time_days, carrier_name = excluded.carrier_name,
                       transport_mode = excluded.transport_mode, dispatch_date = excluded.dispatch_date,
                       delivery_date = excluded.delivery_date, transit_days = excluded.transit_days,
                       order_to_receipt_days = excluded.order_to_receipt_days,
                       shelf_life_at_receipt_days = excluded.shelf_life_at_receipt_days""")


BUCKET = """CASE WHEN "DaysToExpiry" <= 0 THEN 'Expired' WHEN "DaysToExpiry" <= 30 THEN '0-30 days'
                 WHEN "DaysToExpiry" <= 60 THEN '31-60 days' WHEN "DaysToExpiry" <= 90 THEN '61-90 days'
                 WHEN "DaysToExpiry" <= 180 THEN '91-180 days' ELSE '>180 days' END"""
STATUS_HASH = f"""md5(concat_ws('|', "InventoryStatus", {BUCKET}, "NearExpiryFlag", "StockoutFlag", "FEFOComplianceFlag"))"""
STATUS_HASH_W = STATUS_HASH.replace('"InventoryStatus"', 'w."InventoryStatus"').replace('"DaysToExpiry"', 'w."DaysToExpiry"') \
    .replace('"NearExpiryFlag"', 'w."NearExpiryFlag"').replace('"StockoutFlag"', 'w."StockoutFlag"') \
    .replace('"FEFOComplianceFlag"', 'w."FEFOComplianceFlag"')


def load_dim_status(con):
    con.execute(f"""
        INSERT INTO dim_inventory_status
        SELECT (SELECT coalesce(max(status_key), 0) FROM dim_inventory_status) + row_number() OVER (), *
        FROM (SELECT DISTINCT "InventoryStatus", {BUCKET} b, "NearExpiryFlag", "StockoutFlag", "FEFOComplianceFlag", {STATUS_HASH} h
              FROM new_wh) s
        WHERE s.h NOT IN (SELECT status_hash FROM dim_inventory_status)""")


# ----------------------------------------------------------------------------- facts
def load_fact_snapshot(con) -> int:
    before = con.execute("SELECT count(*) FROM fact_inventory_snapshot").fetchone()[0]
    con.execute(f"""
        INSERT OR IGNORE INTO fact_inventory_snapshot
        WITH w AS (
            SELECT *,
                   -- earliest expiry among lots of the same medicine in the same warehouse that still had
                   -- unreserved, released, unexpired stock at the end of the day
                   min("BatchExpiryDate"::DATE) FILTER (WHERE "AvailableQuantityPacks" > 0 AND "DaysToExpiry" > 0)
                       OVER (PARTITION BY "WarehouseID", "MedicineID", "SnapshotDate") earliest_pickable_expiry
            FROM new_wh)
        SELECT w."InventorySnapshotID",
               CAST(strftime(w."SnapshotDate"::DATE, '%Y%m%d') AS INTEGER),
               CAST(strftime(w."BatchExpiryDate"::DATE, '%Y%m%d') AS INTEGER),
               m.medicine_key, wh.warehouse_key, z.zone_key, l.lot_key, st.status_key,
               w."OpeningQuantityPacks", w."ReceivedQuantityPacks", w."ShippedQuantityPacks",
               w."TransferInQuantityPacks", w."TransferOutQuantityPacks", w."DamagedQuantityPacks",
               w."ExpiredQuantityPacks", w."AdjustmentQuantityPacks", w."ClosingQuantityPacks",
               w."QuarantineQuantityPacks", w."ReservedQuantityPacks", w."AvailableQuantityPacks",
               w."AllocatedBinCapacityPacks", w."DaysToExpiry",
               round(100.0 * greatest(w."DaysToExpiry", 0) / (m.shelf_life_months * 30.4375), 2),
               round(w."ClosingQuantityPacks" * m.unit_mfg_cost_usd, 2),
               round(w."ClosingQuantityPacks" * m.wholesale_price_usd, 2),
               (w."ShippedQuantityPacks" > 0)::SMALLINT,
               (w."ShippedQuantityPacks" > 0 AND w."FEFOComplianceFlag" = 'N')::SMALLINT,
               (w."ShippedQuantityPacks" > 0 AND w."BatchExpiryDate"::DATE > w.earliest_pickable_expiry)::SMALLINT,
               w.extract_id
        FROM w
        JOIN dim_medicine m ON m.medicine_id = w."MedicineID"
                           AND w."SnapshotDate"::DATE BETWEEN m.valid_from AND m.valid_to     -- SCD2 lookup
        JOIN dim_warehouse wh ON wh.warehouse_id = w."WarehouseID"
        JOIN dim_storage_zone z ON z.zone_id = w."StorageZoneID"
        JOIN dim_lot l ON l.lot_id = w."WarehouseLotID"
        JOIN dim_inventory_status st ON st.status_hash = {STATUS_HASH_W}
        ORDER BY 2   -- physically sorted by snapshot date -> zone maps skip old days""")
    return con.execute("SELECT count(*) FROM fact_inventory_snapshot").fetchone()[0] - before


def build_replenishment(con, date_from: str, date_to: str) -> int:
    """(Re)build the warehouse x medicine x day position for the new snapshot dates."""
    con.execute(f"DELETE FROM fact_replenishment_daily WHERE snapshot_date_key BETWEEN "
                f"CAST(strftime(DATE '{date_from}', '%Y%m%d') AS INTEGER) AND CAST(strftime(DATE '{date_to}', '%Y%m%d') AS INTEGER)")
    con.execute(f"""
        INSERT INTO fact_replenishment_daily
        WITH day_pos AS (                 -- lot rows rolled up to warehouse x medicine x day
            SELECT d.full_date, f.warehouse_key, m.medicine_id,
                   count(*) FILTER (WHERE f.closing_packs > 0) lots_on_hand,
                   sum(f.closing_packs) on_hand, sum(f.available_packs) available, sum(f.quarantine_packs) quarantine,
                   sum(f.closing_packs) FILTER (WHERE f.days_remaining_shelf_life <= 90) near_expiry,
                   sum(f.shipped_packs) shipped, sum(f.bin_capacity_packs) FILTER (WHERE f.closing_packs > 0) bin_cap
            FROM fact_inventory_snapshot f
            JOIN dim_date d ON d.date_key = f.snapshot_date_key
            JOIN dim_medicine m USING (medicine_key)
            WHERE d.full_date BETWEEN DATE '{date_from}' - INTERVAL {OUTFLOW_WINDOW_DAYS + DELIST_AFTER_DAYS} DAY AND DATE '{date_to}'
            GROUP BY ALL),
        pairs AS (SELECT DISTINCT warehouse_key, medicine_id FROM day_pos),
        cal AS (                          -- every pair x every day, so days with no lot at all appear as stockouts
            SELECT c.d::DATE full_date, p.* FROM pairs p,
                   range(DATE '{date_from}' - INTERVAL {max(OUTFLOW_WINDOW_DAYS, DELIST_AFTER_DAYS)} DAY, DATE '{date_to}' + INTERVAL 1 DAY, INTERVAL 1 DAY) c(d)),
        filled AS (
            SELECT c.full_date, c.warehouse_key, c.medicine_id,
                   coalesce(p.lots_on_hand, 0) lots_on_hand, coalesce(p.on_hand, 0) on_hand, coalesce(p.available, 0) available,
                   coalesce(p.quarantine, 0) quarantine, coalesce(p.near_expiry, 0) near_expiry, coalesce(p.shipped, 0) shipped,
                   coalesce(p.bin_cap, 0) bin_cap,
                   max(CASE WHEN p.full_date IS NOT NULL THEN c.full_date END) OVER w_hist last_seen,
                   avg(coalesce(p.shipped, 0)) OVER (PARTITION BY c.warehouse_key, c.medicine_id ORDER BY c.full_date
                                                     ROWS BETWEEN {OUTFLOW_WINDOW_DAYS - 1} PRECEDING AND CURRENT ROW) avg_out
            FROM cal c LEFT JOIN day_pos p USING (full_date, warehouse_key, medicine_id)
            WINDOW w_hist AS (PARTITION BY c.warehouse_key, c.medicine_id ORDER BY c.full_date
                              ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)),
        lead AS (SELECT m.medicine_id, avg(l.order_to_receipt_days) lead_days
                 FROM dim_lot l JOIN (SELECT DISTINCT lot_key, medicine_key FROM fact_inventory_snapshot) f USING (lot_key)
                 JOIN dim_medicine m USING (medicine_key) WHERE l.order_to_receipt_days > 0 GROUP BY 1),
        calc AS (
            SELECT f.*, m.medicine_key, m.safety_stock_days,
                   coalesce(ld.lead_days, {DEFAULT_LEAD_TIME_DAYS}) lead_days,
                   f.avg_out * m.safety_stock_days ss_packs,
                   f.avg_out * (m.safety_stock_days + coalesce(ld.lead_days, {DEFAULT_LEAD_TIME_DAYS})) rop,
                   f.avg_out * (m.safety_stock_days + coalesce(ld.lead_days, {DEFAULT_LEAD_TIME_DAYS}) + {REVIEW_PERIOD_DAYS}) max_stock
            FROM filled f
            JOIN dim_medicine m ON m.medicine_id = f.medicine_id AND f.full_date BETWEEN m.valid_from AND m.valid_to
            LEFT JOIN lead ld ON ld.medicine_id = f.medicine_id
            WHERE f.full_date BETWEEN DATE '{date_from}' AND DATE '{date_to}'
              AND f.last_seen >= f.full_date - INTERVAL {DELIST_AFTER_DAYS} DAY)    -- still stocked here
        SELECT CAST(strftime(full_date, '%Y%m%d') AS INTEGER), warehouse_key, medicine_key,
               lots_on_hand, on_hand, available, quarantine, near_expiry, shipped,
               round(avg_out, 2),
               CASE WHEN avg_out > 0 THEN round(available / avg_out, 1) END,
               safety_stock_days, round(lead_days, 1), round(ss_packs, 0), round(rop, 0), round(max_stock, 0),
               bin_cap, CASE WHEN bin_cap > 0 THEN round(100.0 * on_hand / bin_cap, 1) END,
               CASE WHEN avg_out = 0 THEN 0.0
                    WHEN available <= 0 THEN 100.0
                    ELSE round(greatest(0, least(100, 100.0 * (1 - available / rop))), 1) END,
               CASE WHEN available <= 0 AND avg_out = 0 THEN 'Inactive'   -- no stock and no demand for 30 days
                    WHEN available <= 0 THEN 'Stockout'
                    WHEN available < ss_packs THEN 'Below safety stock'
                    WHEN available < rop THEN 'Reorder now'
                    WHEN available > max_stock THEN 'Overstock'
                    ELSE 'Healthy' END
        FROM calc""")
    return con.execute(f"SELECT count(*) FROM fact_replenishment_daily WHERE snapshot_date_key BETWEEN "
                       f"CAST(strftime(DATE '{date_from}', '%Y%m%d') AS INTEGER) AND "
                       f"CAST(strftime(DATE '{date_to}', '%Y%m%d') AS INTEGER)").fetchone()[0]


def build_gold(con):
    for c in ("snapshot_date_key", "medicine_key", "warehouse_key"):
        con.execute(f"CREATE INDEX IF NOT EXISTS ix_fis_{c} ON fact_inventory_snapshot ({c})")
    pq = WAREHOUSE_DIR / "parquet" / "fact_inventory_snapshot"
    pq.parent.mkdir(parents=True, exist_ok=True)
    con.execute(f"""COPY (SELECT f.*, d.year_num snapshot_year, d.month_num snapshot_month
                          FROM fact_inventory_snapshot f JOIN dim_date d ON d.date_key = f.snapshot_date_key)
                    TO '{pq.as_posix()}' (FORMAT PARQUET, PARTITION_BY (snapshot_year, snapshot_month), OVERWRITE_OR_IGNORE)""")


# ----------------------------------------------------------------------------- data quality
DQ_CHECKS = {
    "closing_balance_identity": """SELECT count(*), count(*) FILTER (WHERE closing_packs <> opening_packs + received_packs
                                   + transfer_in_packs - shipped_packs - transfer_out_packs - damaged_packs - expired_packs
                                   + adjustment_packs) FROM fact_inventory_snapshot""",
    "available_identity": """SELECT count(*), count(*) FILTER (WHERE available_packs <> closing_packs - quarantine_packs - reserved_packs)
                             FROM fact_inventory_snapshot""",
    "no_negative_stock": "SELECT count(*), count(*) FILTER (WHERE closing_packs < 0 OR available_packs < 0) FROM fact_inventory_snapshot",
    # only consecutive days are compared: a day missing because its row was rejected at ingestion is a gap, not an error
    "opening_equals_previous_closing": """SELECT count(*), count(*) FILTER (WHERE opening_packs <> prev) FROM (
                             SELECT opening_packs, lag(closing_packs) OVER w prev, lag(d) OVER w prev_d, d FROM (
                                 SELECT *, strptime(snapshot_date_key::VARCHAR, '%Y%m%d')::DATE d FROM fact_inventory_snapshot)
                             WINDOW w AS (PARTITION BY lot_key ORDER BY snapshot_date_key)) WHERE prev_d = d - 1""",
    "one_row_per_lot_per_day": """SELECT count(*), count(*) - count(DISTINCT (lot_key, snapshot_date_key)) FROM fact_inventory_snapshot""",
    "replenishment_one_row_per_pair_day": """SELECT count(*), count(*) - count(DISTINCT (snapshot_date_key, warehouse_key, medicine_key))
                                             FROM fact_replenishment_daily""",
}


def run_dq(con, refresh_id, stats) -> list[dict]:
    res = []
    for name, sql in DQ_CHECKS.items():
        n, bad = con.execute(sql).fetchone()
        res.append({"check_name": name, "rows_checked": n, "rows_failed": bad, "passed": bad == 0, "details": None})
    dropped = stats.get("new_snapshot_rows", 0) - stats.get("fact_snapshot_inserted", 0)
    res.append({"check_name": "all_new_snapshot_rows_loaded", "rows_checked": stats.get("new_snapshot_rows", 0),
                "rows_failed": max(dropped, 0), "passed": dropped <= 0,
                "details": "rows that found no dimension match or were duplicates"})
    gaps = con.execute("""SELECT count(*) FROM (SELECT snapshot_date_key, lag(snapshot_date_key) OVER (PARTITION BY lot_key
                          ORDER BY snapshot_date_key) p FROM fact_inventory_snapshot)
                          WHERE p IS NOT NULL AND strptime(snapshot_date_key::VARCHAR, '%Y%m%d')::DATE
                                - strptime(p::VARCHAR, '%Y%m%d')::DATE > 1""").fetchone()[0]
    res.append({"check_name": "lot_day_gaps (info)", "rows_checked": stats.get("fact_snapshot_total", 0), "rows_failed": gaps,
                "passed": True, "details": "missing lot-days, expected where a malformed row was rejected at ingestion"})
    picks, src, der, both = con.execute("""SELECT sum(pick_event), sum(fefo_violation_source), sum(fefo_violation_derived),
                                           sum((fefo_violation_source = 1 AND fefo_violation_derived = 1)::INT)
                                           FROM fact_inventory_snapshot""").fetchone()
    res.append({"check_name": "fefo_flag_vs_recomputed (info)", "rows_checked": int(picks or 0),
                "rows_failed": int(abs((src or 0) - (der or 0))), "passed": True,
                "details": f"WMS flagged {src} FEFO misses, recomputed rule finds {der}, both agree on {both}"})
    with pg_conn() as conn, conn.cursor() as cur:
        for r in res:
            cur.execute("INSERT INTO ops.ier_dq_check (refresh_id, check_name, rows_checked, rows_failed, passed, details)"
                        " VALUES (%s,%s,%s,%s,%s,%s)", (refresh_id, r["check_name"], r["rows_checked"], r["rows_failed"],
                                                        r["passed"], r["details"]))
    return res


# ----------------------------------------------------------------------------- driver
def run_transform(refresh_id: int | None = None) -> dict:
    started = datetime.now(timezone.utc)
    t0 = time.perf_counter()
    pending = _pending()
    con = duck_conn()
    stats: dict = {"pending_extracts": sorted({e for v in pending.values() for e, *_ in v})}
    try:
        con.execute((SQL_DIR / "40_ier_mart_ddl.sql").read_text())
        if not _exists(con, "dim_medicine") or con.execute("SELECT count(*) FROM dim_medicine").fetchone()[0] == 0:
            raise RuntimeError("dim_medicine is empty - run the SDI transform (sdi_03_transform_mart) first")
        stats.update(_load_extracts(con, pending))
        con.execute("BEGIN TRANSACTION")
        load_reference(con, stats)
        if stats["new_snapshot_rows"]:
            load_dim_warehouse(con)
            load_dim_zone(con)
            load_dim_lot(con)
            load_dim_status(con)
            stats["fact_snapshot_inserted"] = load_fact_snapshot(con)
            stats["replenishment_rows"] = build_replenishment(con, stats["snapshot_from"], stats["snapshot_to"])
        con.execute("COMMIT")
        if stats["new_snapshot_rows"]:
            build_gold(con)
        stats["fact_snapshot_total"] = con.execute("SELECT count(*) FROM fact_inventory_snapshot").fetchone()[0]
        stats["fact_replenishment_total"] = con.execute("SELECT count(*) FROM fact_replenishment_daily").fetchone()[0]
        stats["dim_lot_rows"] = con.execute("SELECT count(*) FROM dim_lot").fetchone()[0]
        dq = run_dq(con, refresh_id, stats)
        stats["dq_failed"] = [r["check_name"] for r in dq if not r["passed"]]
    finally:
        con.close()
    with pg_conn() as conn, conn.cursor() as cur:
        if stats["pending_extracts"]:
            cur.execute("UPDATE ops.ier_extract_log SET status='LOADED', loaded_at=now() WHERE extract_id = ANY(%s)",
                        (stats["pending_extracts"],))
        stats["duration_s"] = round(time.perf_counter() - t0, 2)
        cur.execute("INSERT INTO ops.pipeline_run (refresh_id, step, started_at, ended_at, status, details)"
                    " VALUES (%s,'transform_ier_mart',%s,now(),%s,%s)",
                    (refresh_id, started, "FAILED" if stats["dq_failed"] else "SUCCESS", json.dumps(stats, default=str)))
    return stats


if __name__ == "__main__":
    print(run_transform())

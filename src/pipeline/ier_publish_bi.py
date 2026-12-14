"""BI layer for Phase 2 (IER): publish the IER mart's BI tables from DuckDB to Postgres (schema "bi").

Same pattern as publish_bi.py: Grafana reads Postgres, so after every refresh
the pre-aggregated IER tables are copied there as one transaction (full replace).
Daily position and expiry tables keep the last 365 days; FEFO keeps full history.
"""
from __future__ import annotations

import time
from datetime import datetime, timezone
from pathlib import Path

from .db import copy_df_to_pg, duck_conn, pg_conn
from .publish_bi import _grant_reader

SQL_DIR = Path(__file__).parent / "sql"
KEEP_DAYS = 365
TABLES = ["ier_stock_position", "ier_expiry_daily", "ier_lot_latest", "ier_fefo_daily"]

WINDOW = f"d.full_date > (SELECT max(full_date) FROM dim_date dd JOIN fact_inventory_snapshot f ON f.snapshot_date_key = dd.date_key) - INTERVAL {KEEP_DAYS} DAY"

SQL = {
    "ier_stock_position": f"""
        SELECT d.full_date snapshot_date, w.warehouse_id, w.warehouse_name, w.region, m.medicine_id, m.generic_name,
               m.therapeutic_class, m.cold_chain_flag, r.lots_on_hand, r.on_hand_packs::BIGINT on_hand_packs, r.available_packs::BIGINT available_packs,
               r.quarantine_packs::BIGINT quarantine_packs, r.avg_daily_outflow_30d avg_daily_outflow, r.days_of_cover,
               r.safety_stock_packs, r.reorder_point_packs, r.max_stock_packs, r.bin_capacity_packs::BIGINT bin_capacity_packs,
               r.bin_utilization_pct, r.stockout_risk_score, r.stock_status
        FROM fact_replenishment_daily r JOIN dim_date d ON d.date_key = r.snapshot_date_key
        JOIN dim_warehouse w USING (warehouse_key) JOIN dim_medicine m USING (medicine_key)
        WHERE {WINDOW} ORDER BY 1""",
    "ier_expiry_daily": f"""
        SELECT d.full_date snapshot_date, w.warehouse_id, w.warehouse_name, w.region, m.medicine_id, m.generic_name,
               m.therapeutic_class, m.cold_chain_flag, s.expiry_bucket,
               CASE s.expiry_bucket WHEN 'Expired' THEN 0 WHEN '0-30 days' THEN 1 WHEN '31-60 days' THEN 2
                    WHEN '61-90 days' THEN 3 WHEN '91-180 days' THEN 4 ELSE 5 END bucket_order,
               count(*) FILTER (WHERE f.closing_packs > 0) lots, sum(f.closing_packs)::BIGINT packs,
               round(sum(f.value_at_cost_usd), 2) value_at_cost_usd, round(sum(f.value_at_wholesale_usd), 2) value_wholesale_usd
        FROM fact_inventory_snapshot f JOIN dim_date d ON d.date_key = f.snapshot_date_key
        JOIN dim_warehouse w USING (warehouse_key) JOIN dim_medicine m USING (medicine_key)
        JOIN dim_inventory_status s USING (status_key)
        WHERE {WINDOW} AND f.closing_packs > 0 GROUP BY ALL ORDER BY 1""",
    "ier_lot_latest": """
        SELECT d.full_date snapshot_date, l.lot_id, w.warehouse_id, w.warehouse_name, z.zone_id, z.zone_type,
               m.medicine_id, m.generic_name, m.therapeutic_class, l.production_batch_id, l.plant_id, l.carrier_name,
               l.batch_expiry_date, f.days_remaining_shelf_life days_to_expiry, f.pct_shelf_life_remaining pct_shelf_life_left,
               s.expiry_bucket, s.inventory_status, f.closing_packs::BIGINT closing_packs, f.available_packs::BIGINT available_packs,
               f.value_at_wholesale_usd value_wholesale_usd
        FROM fact_inventory_snapshot f JOIN dim_date d ON d.date_key = f.snapshot_date_key
        JOIN dim_warehouse w USING (warehouse_key) JOIN dim_medicine m USING (medicine_key)
        JOIN dim_storage_zone z USING (zone_key) JOIN dim_lot l USING (lot_key) JOIN dim_inventory_status s USING (status_key)
        WHERE f.snapshot_date_key = (SELECT max(snapshot_date_key) FROM fact_inventory_snapshot) AND f.closing_packs > 0
        ORDER BY f.days_remaining_shelf_life""",
    "ier_fefo_daily": """
        SELECT d.full_date snapshot_date, w.warehouse_id, w.warehouse_name, w.region, z.zone_type,
               sum(f.pick_event)::BIGINT pick_events, sum(f.fefo_violation_source)::BIGINT fefo_violations_wms,
               sum(f.fefo_violation_derived)::BIGINT fefo_violations_recomputed, sum(f.shipped_packs)::BIGINT packs_picked
        FROM fact_inventory_snapshot f JOIN dim_date d ON d.date_key = f.snapshot_date_key
        JOIN dim_warehouse w USING (warehouse_key) JOIN dim_storage_zone z USING (zone_key)
        GROUP BY ALL HAVING sum(f.pick_event) > 0 ORDER BY 1""",
}


def publish(refresh_id: int | None = None) -> dict:
    t0 = time.perf_counter()
    con = duck_conn(read_only=True)
    try:
        frames = {t: con.execute(SQL[t]).df() for t in TABLES}
        snap_from, snap_to, n_fact, lots, packs = con.execute("""
            SELECT min(d.full_date), max(d.full_date), count(*),
                   count(*) FILTER (WHERE f.snapshot_date_key = (SELECT max(snapshot_date_key) FROM fact_inventory_snapshot) AND closing_packs > 0),
                   sum(closing_packs) FILTER (WHERE f.snapshot_date_key = (SELECT max(snapshot_date_key) FROM fact_inventory_snapshot))
            FROM fact_inventory_snapshot f JOIN dim_date d ON d.date_key = f.snapshot_date_key""").fetchone()
        n_pos = con.execute("SELECT count(*) FROM fact_replenishment_daily").fetchone()[0]
    finally:
        con.close()
    with pg_conn() as conn, conn.cursor() as cur:
        cur.execute((SQL_DIR / "31_ier_bi_ddl.sql").read_text())
        cur.execute("TRUNCATE " + ", ".join(f"bi.{t}" for t in TABLES))
        for t in TABLES:
            copy_df_to_pg(conn, frames[t], f"bi.{t}")
        cur.execute("INSERT INTO bi.ier_refresh_status VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
                    (refresh_id, datetime.now(timezone.utc), snap_from, snap_to, n_fact, n_pos, lots, int(packs or 0)))
        _grant_reader(cur)
    return {"refresh_id": refresh_id, "snapshot_to": str(snap_to), **{t: len(f) for t, f in frames.items()},
            "duration_s": round(time.perf_counter() - t0, 2)}


if __name__ == "__main__":
    print(publish())

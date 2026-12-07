"""BI layer: publish the mart's BI tables from DuckDB to Postgres (schema "bi").

Grafana has no built-in DuckDB connector, so after every refresh we copy the
small pre-aggregated tables (a few thousand rows) into Postgres, where the
Grafana BI dashboards read them. The copy is a full replace inside one
transaction, so a dashboard never sees half-published data.
"""
from __future__ import annotations

import time
from datetime import datetime, timezone
from pathlib import Path

from .db import copy_df_to_pg, duck_conn, pg_conn

SQL_DIR = Path(__file__).parent / "sql"

SALES_SQL = """
    SELECT strptime(year_month || '-01', '%Y-%m-%d')::DATE AS month_date, year_month, medicine_id, generic_name,
           therapeutic_class, disease_category, cold_chain_flag, channel_group, txn_count::BIGINT txn_count,
           qty_packs::BIGINT qty_packs,
           round(gross_sales_usd, 2) gross_sales_usd, round(net_sales_usd, 2) net_sales_usd,
           round(cogs_usd, 2) cogs_usd, round(gross_margin_usd, 2) gross_margin_usd, returned_packs::BIGINT returned_packs
    FROM agg_sales_monthly ORDER BY year_month"""

DEMAND_SQL = """
    SELECT strptime(a.year_month || '-01', '%Y-%m-%d')::DATE AS month_date, a.year_month, a.hospital_id,
           a.hospital_name, h.bed_size_band, a.therapeutic_class, a.disease_category, a.forecast_packs::BIGINT forecast_packs,
           a.consumed_packs::BIGINT consumed_packs, a.dispensed_packs::BIGINT dispensed_packs,
           a.unfulfilled_packs::BIGINT unfulfilled_packs, a.stockout_days::BIGINT stockout_days,
           round(a.avg_service_level_pct, 2) avg_service_level_pct
    FROM agg_demand_monthly a LEFT JOIN dim_hospital h USING (hospital_id) ORDER BY a.year_month"""


def _grant_reader(cur):
    """Let Grafana's read-only user see the bi schema (also on databases created before this layer existed)."""
    cur.execute("SELECT 1 FROM pg_roles WHERE rolname = 'grafana_reader'")
    if cur.fetchone():
        cur.execute("GRANT USAGE ON SCHEMA bi TO grafana_reader")
        cur.execute("GRANT SELECT ON ALL TABLES IN SCHEMA bi TO grafana_reader")


def publish(refresh_id: int | None = None) -> dict:
    t0 = time.perf_counter()
    con = duck_conn(read_only=True)
    try:
        sales = con.execute(SALES_SQL).df()
        demand = con.execute(DEMAND_SQL).df()
        n_fs = con.execute("SELECT count(*) FROM fact_sales").fetchone()[0]
        n_fd = con.execute("SELECT count(*) FROM fact_hospital_demand").fetchone()[0]
    finally:
        con.close()
    with pg_conn() as conn, conn.cursor() as cur:
        cur.execute((SQL_DIR / "30_bi_ddl.sql").read_text())
        cur.execute("TRUNCATE bi.sales_monthly, bi.demand_monthly")
        copy_df_to_pg(conn, sales, "bi.sales_monthly")
        copy_df_to_pg(conn, demand, "bi.demand_monthly")
        cur.execute(
            "INSERT INTO bi.refresh_status VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            (refresh_id, datetime.now(timezone.utc), sales["month_date"].min(), sales["month_date"].max(),
             demand["month_date"].max(), n_fs, n_fd, len(sales), len(demand)),
        )
        _grant_reader(cur)
    return {"refresh_id": refresh_id, "sales_rows": len(sales), "demand_rows": len(demand),
            "sales_to": str(sales["month_date"].max())[:10], "fact_sales_rows": n_fs,
            "duration_s": round(time.perf_counter() - t0, 2)}


if __name__ == "__main__":
    print(publish())

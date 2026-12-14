"""Phase 2 (IER) - daily snapshot extraction: Postgres staging -> bronze parquet.

Runs every day (Airflow @daily) and inside every master refresh. Each run takes
only the staging rows that arrived since the last run (watermark per source)
and writes them as parquet:

  ier_extract/warehouse/snapshot_date=YYYY-MM-DD/extract_<id>_0.parquet   <- one folder per SnapshotDate
  ier_extract/delivery/extract_id=<id>/...      ier_extract/manufacturing/extract_id=<id>/...

Every extract is logged in ops.ier_extract_log as PENDING. The IER transform
loads PENDING extracts and marks them LOADED, so extraction and loading can
fail and be retried independently, and nothing is ever loaded twice.
"""
from __future__ import annotations

import tempfile
import time
from pathlib import Path

import duckdb

from .config import SOURCES, WAREHOUSE_DIR
from .db import pg_conn

IER_SOURCES = ("manufacturing", "delivery", "warehouse")
EXTRACT_DIR = WAREHOUSE_DIR / "ier_extract"
TEXT_COLS = ["GTIN14", "WarehouseGLN", "OriginPlantGLN", "DestinationWarehouseGLN", "SSCC18"]


def _wm_key(source: str) -> str:
    return f"ier_{source}"          # separate from the SDI watermarks


def extract(refresh_id: int | None = None) -> dict:
    from .batch_ingest import init_postgres
    init_postgres()          # the @daily run can fire before the first batch load created the tables
    with pg_conn() as conn, conn.cursor() as cur:
        cur.execute("SELECT coalesce(max(extract_id), 0) + 1 FROM ops.ier_extract_log")
        extract_id = cur.fetchone()[0]
        for s in IER_SOURCES:
            cur.execute("INSERT INTO ops.etl_watermark (source_key) VALUES (%s) ON CONFLICT DO NOTHING", (_wm_key(s),))
    out = {"extract_id": extract_id}
    for s in IER_SOURCES:
        out[s] = _extract_one(s, extract_id, refresh_id)
    return out


def _extract_one(source: str, extract_id: int, refresh_id) -> dict:
    t0 = time.perf_counter()
    table = SOURCES[source][1]
    with pg_conn() as conn, conn.cursor() as cur:
        cur.execute("SELECT last_load_id FROM ops.etl_watermark WHERE source_key=%s", (_wm_key(source),))
        since = cur.fetchone()[0] or 0
        cur.execute(f"SELECT max(_load_id), count(*) FROM staging.{table} WHERE _load_id > %s", (since,))
        to_id, n = cur.fetchone()
        if not n:
            return {"rows": 0}
        with tempfile.TemporaryDirectory() as td:
            csv = Path(td) / f"{source}.csv"
            with csv.open("w") as fh:
                cur.copy_expert(f"COPY (SELECT * FROM staging.{table} WHERE _load_id > {int(since)} "
                                f"AND _load_id <= {int(to_id)}) TO STDOUT WITH CSV HEADER", fh)
            dk = duckdb.connect()
            header = csv.open().readline().strip().split(",")
            types = ", ".join(f"'{c}': 'VARCHAR'" for c in TEXT_COLS if c in header)
            dk.execute(f"CREATE TABLE x AS SELECT *, {extract_id}::BIGINT AS extract_id "
                       f"FROM read_csv('{csv.as_posix()}', header=true, types={{{types}}})")
            dest = EXTRACT_DIR / source
            dest.mkdir(parents=True, exist_ok=True)
            snap_from = snap_to = None
            parts = 1
            if source == "warehouse":
                snap_from, snap_to, parts = dk.execute(
                    'SELECT min("SnapshotDate"), max("SnapshotDate"), count(DISTINCT "SnapshotDate") FROM x').fetchone()
                dk.execute(f"""COPY (SELECT *, "SnapshotDate"::DATE AS snapshot_date FROM x ORDER BY "SnapshotDate")
                               TO '{dest.as_posix()}' (FORMAT PARQUET, PARTITION_BY (snapshot_date),
                               FILENAME_PATTERN 'extract_{extract_id}_{{i}}', OVERWRITE_OR_IGNORE)""")
            else:
                dk.execute(f"""COPY x TO '{dest.as_posix()}' (FORMAT PARQUET, PARTITION_BY (extract_id),
                               FILENAME_PATTERN 'part_{{i}}', OVERWRITE_OR_IGNORE)""")
            dk.close()
        cur.execute("""INSERT INTO ops.ier_extract_log (extract_id, source_key, refresh_id, from_load_id, to_load_id,
                       rows_extracted, snapshot_from, snapshot_to, partitions, path, duration_s, status)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'PENDING')""",
                    (extract_id, source, refresh_id, since, to_id, n, snap_from, snap_to, parts,
                     str(dest), round(time.perf_counter() - t0, 3)))
        cur.execute("UPDATE ops.etl_watermark SET last_load_id=%s, updated_at=now() WHERE source_key=%s",
                    (to_id, _wm_key(source)))
    return {"rows": n, "snapshot_from": str(snap_from) if snap_from else None,
            "snapshot_to": str(snap_to) if snap_to else None, "partitions": parts}


if __name__ == "__main__":
    print(extract())

"""Phase 3 (EET) - IoT micro-batch ingestion with dynamic range validation and excursion alerting.

The generator drops each refresh's sensor logs into data/iot_feed/. The Airflow DAG
eet_01_iot_microbatch runs every 5 minutes and drains that feed in micro-batches,
one window of sensor EVENT time per batch (6 hours by default):

  feed file --(6h event windows)--> schema validation --> staging.stg_iot (Postgres ODS)
                                                     \\--> range check vs MEDICINE limits --> ops.eet_alert

* Scheduled run (every 5 min) : at most MAX_BATCHES_PER_TICK windows, then stops, so a month of
                                 readings trickles in over ~2.5 hours like a live feed.
* Refresh run (master DAG)     : drains everything that is left, so a refresh finishes in one go.
Progress is stored per file (ops.eet_feed_file.rows_done), so runs can stop and resume safely.

Dynamic range validation: the allowed temperature/humidity range of a reading is NOT the value the
device was configured with, but the strictest range of the medicines it is protecting:
  * warehouse zone  -> medicines whose lots are stored in that zone   (04 warehouse + 01 master);
                       a monitored zone that holds no lot uses the range of its medicine class (cold / ambient)
  * shipment logger -> medicines on the shipment's lines                (03 delivery  + 01 master)
The limits table is rebuilt at the start of every run, so new lots, shipments and SCD2 master
versions are picked up automatically. Shipments also breach on shock >= 2.5 g.
"""
from __future__ import annotations

import shutil
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from psycopg2.extras import execute_values

from .config import ARCHIVE_DIR, IOT_FEED_DIR, LANDING_DIR, SOURCES
from .db import copy_df_to_pg, pg_conn
from .validation import rejected_to_rows, validate

WINDOW_HOURS = 6              # event-time width of one micro-batch
MAX_BATCHES_PER_TICK = 12     # scheduled runs: 12 x 6 h = 3 days of readings per 5-minute tick
SHOCK_LIMIT_G = 2.5           # shipment readings: shock at or above this is a breach (source rule)
CRITICAL_DEVIATION_C = 3.0    # >= 3 C outside the range -> Critical, otherwise Warning (source uses the same split)
CRITICAL_SHOCK_G = 3.5

_FNAME, TABLE, PK, _ = SOURCES["iot"]

LIMITS_SQL = """
DROP TABLE IF EXISTS staging.iot_location_limits;
CREATE TABLE staging.iot_location_limits AS
WITH med AS (                         -- latest master version per medicine (SCD2 source rows)
    SELECT DISTINCT ON ("MedicineID") "MedicineID", "StorageMinTempC" mn, "StorageMaxTempC" mx, "MaxHumidityPct" mh
    FROM staging.stg_master ORDER BY "MedicineID", "EffectiveFromDate" DESC, _load_id DESC),
zone_meds AS (SELECT DISTINCT "StorageZoneID" loc, "MedicineID" FROM staging.stg_warehouse WHERE "StorageZoneID" IS NOT NULL),
ship_meds AS (SELECT DISTINCT "ShipmentID" loc, "MedicineID" FROM staging.stg_delivery WHERE "ShipmentID" IS NOT NULL),
zone_lim AS (
    SELECT z.loc, max(m.mn) mn, min(m.mx) mx, min(m.mh) mh, count(*) n
    FROM zone_meds z JOIN med m USING ("MedicineID") GROUP BY z.loc),
class_lim AS (                        -- zones with a logger but no lot yet: range of their medicine class
    SELECT CASE WHEN m."ColdChainFlag" = 'Y' THEN 'COLD' ELSE 'AMB' END cls, max(m."StorageMinTempC") mn,
           min(m."StorageMaxTempC") mx, min(m."MaxHumidityPct") mh, count(*) n
    FROM (SELECT DISTINCT ON ("MedicineID") * FROM staging.stg_master ORDER BY "MedicineID", "EffectiveFromDate" DESC, _load_id DESC) m
    GROUP BY 1),
iot_zones AS (SELECT DISTINCT "StorageZoneID" loc FROM staging.stg_iot WHERE "StorageZoneID" IS NOT NULL)
SELECT 'WarehouseZone'::text asset_type, loc location_id, mn limit_min_c, mx limit_max_c, mh limit_max_humidity, n medicines
FROM zone_lim
UNION ALL
SELECT 'WarehouseZone', i.loc, c.mn, c.mx, c.mh, c.n
FROM iot_zones i JOIN class_lim c ON c.cls = CASE WHEN i.loc LIKE '%-COLD-%' THEN 'COLD' ELSE 'AMB' END
WHERE i.loc NOT IN (SELECT loc FROM zone_lim)
UNION ALL
SELECT 'Shipment', s.loc, max(m.mn), min(m.mx), min(m.mh), count(*)
FROM ship_meds s JOIN med m USING ("MedicineID") GROUP BY s.loc;
CREATE UNIQUE INDEX ON staging.iot_location_limits (asset_type, location_id);
"""

# range check of one micro-batch (rows of one load_id) -> alerts
ALERT_SQL = f"""
WITH r AS (
    SELECT i.*, CASE WHEN i."AssetType" = 'Shipment' THEN i."ShipmentID" ELSE i."StorageZoneID" END loc
    FROM staging.stg_iot i WHERE i._load_id = %(bid)s),
c AS (
    SELECT r.*, coalesce(l.limit_min_c, r."StorageMinTempC") lo, coalesce(l.limit_max_c, r."StorageMaxTempC") hi,
           coalesce(l.limit_max_humidity, r."MaxHumidityPct") hmax,
           CASE WHEN l.location_id IS NULL THEN 'device setting' ELSE 'medicine master' END src
    FROM r LEFT JOIN staging.iot_location_limits l ON l.asset_type = r."AssetType" AND l.location_id = r.loc),
b AS (
    SELECT c.*, ("TemperatureC" < lo OR "TemperatureC" > hi) tb, ("RelativeHumidityPct" > hmax) hb,
           ("AssetType" = 'Shipment' AND "ShockG" >= {SHOCK_LIMIT_G}) sb,
           greatest(lo - "TemperatureC", "TemperatureC" - hi, 0) dev
    FROM c)
INSERT INTO ops.eet_alert (batch_id, sensor_reading_id, event_ts, asset_type, device_id, location_id, breach_type,
                           temperature_c, humidity_pct, shock_g, limit_min_c, limit_max_c, limit_max_humidity,
                           limit_source, deviation_c, severity)
SELECT %(bid)s, "SensorReadingID", "EventTimestampUTC", "AssetType", "DeviceID", loc,
       concat_ws(', ', CASE WHEN tb THEN 'Temperature' END, CASE WHEN hb THEN 'Humidity' END, CASE WHEN sb THEN 'Shock' END),
       "TemperatureC", "RelativeHumidityPct", "ShockG", lo, hi, hmax, src, round(dev, 2),
       CASE WHEN dev >= {CRITICAL_DEVIATION_C} OR (sb AND "ShockG" >= {CRITICAL_SHOCK_G}) THEN 'Critical' ELSE 'Warning' END
FROM b WHERE tb OR hb OR sb
RETURNING severity
"""


def refresh_limits():
    with pg_conn() as conn, conn.cursor() as cur:
        cur.execute(LIMITS_SQL)
        cur.execute("SELECT count(*) FROM staging.iot_location_limits")
        return cur.fetchone()[0]


def _refresh_from_name(name: str):
    return int(name.split("__r")[1].split("_")[0]) if "__r" in name else None


def feed_files() -> list[Path]:
    return sorted(p for p in IOT_FEED_DIR.glob("07_*.csv"))


def _register(cur, path: Path, n_rows: int) -> int:
    cur.execute("""INSERT INTO ops.eet_feed_file (file_name, refresh_id, rows_total, status) VALUES (%s,%s,%s,'OPEN')
                   ON CONFLICT (file_name) DO NOTHING""", (path.name, _refresh_from_name(path.name), n_rows))
    cur.execute("SELECT rows_done FROM ops.eet_feed_file WHERE file_name = %s", (path.name,))
    return cur.fetchone()[0]


def _windows(df: pd.DataFrame) -> list[tuple]:
    """Split a time-ordered frame into consecutive event-time windows (rows with a bad timestamp
    stay in the window of their neighbours, so they reach validation and are rejected there)."""
    ts = pd.to_datetime(df["EventTimestampUTC"], utc=True, errors="coerce").ffill().bfill()
    win = ts.dt.floor(f"{WINDOW_HOURS}h")
    out, start = [], 0
    for _, g in df.groupby(win.values, sort=True):
        out.append((start, start + len(g)))
        start += len(g)
    return out


def process_batch(chunk: pd.DataFrame, file_name: str, refresh_id, run_mode: str) -> dict:
    started = datetime.now(timezone.utc)
    t0 = time.perf_counter()
    with pg_conn() as conn, conn.cursor() as cur:
        cur.execute("SELECT nextval('ops.load_id_seq')")
        bid = cur.fetchone()[0]
        ts = pd.to_datetime(chunk["EventTimestampUTC"], utc=True, errors="coerce")
        cur.execute("""INSERT INTO ops.eet_microbatch_log (batch_id, refresh_id, run_mode, file_name, event_from, event_to,
                       readings_read, started_at, status) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,'RUNNING')""",
                    (bid, refresh_id, run_mode, file_name, ts.min(), ts.max(), len(chunk), started))
    try:
        clean, rejected = validate(chunk, "iot", TABLE, PK)
        clean = clean.assign(_load_id=bid, _source_file=file_name)
        with pg_conn() as conn, conn.cursor() as cur:
            copy_df_to_pg(conn, clean, f"staging.{TABLE}")
            if len(rejected):
                execute_values(cur, "INSERT INTO staging.rejected_rows (load_id, source_key, record_key, reason, raw_record) VALUES %s",
                               rejected_to_rows(rejected, bid, "iot", PK))
            cur.execute(ALERT_SQL, {"bid": bid})
            sev = [r[0] for r in cur.fetchall()]
        lat = pd.to_numeric(clean["DataLatencySeconds"], errors="coerce")
        dur = time.perf_counter() - t0
        res = {"batch_id": bid, "loaded": len(clean), "rejected": len(rejected), "breaches": len(sev),
               "critical": sev.count("Critical"), "late": int((clean["LateArrivalFlag"] == "Y").sum()),
               "avg_lat": round(float(lat.mean()), 2) if len(lat) else None,
               "max_lat": round(float(lat.max()), 2) if len(lat) else None, "duration_s": round(dur, 3)}
        with pg_conn() as conn, conn.cursor() as cur:
            cur.execute("""UPDATE ops.eet_microbatch_log SET readings_loaded=%s, readings_rejected=%s, breach_readings=%s,
                           critical_alerts=%s, late_arrivals=%s, avg_gateway_latency_s=%s, max_gateway_latency_s=%s,
                           ended_at=%s, duration_s=%s, throughput_rps=%s, status='SUCCESS' WHERE batch_id=%s""",
                        (res["loaded"], res["rejected"], res["breaches"], res["critical"], res["late"], res["avg_lat"],
                         res["max_lat"], datetime.now(timezone.utc), res["duration_s"],
                         round(res["loaded"] / dur, 1) if dur > 0 else None, bid))
        return res
    except Exception as exc:
        with pg_conn() as conn, conn.cursor() as cur:
            cur.execute("""UPDATE ops.eet_microbatch_log SET ended_at=%s, duration_s=%s, status='FAILED', error_message=%s
                           WHERE batch_id=%s""", (datetime.now(timezone.utc), round(time.perf_counter() - t0, 3), str(exc)[:500], bid))
        raise


def run(refresh_id: int | None = None, max_batches: int | None = None) -> dict:
    """Drain the IoT feed. max_batches=None -> drain everything (refresh run)."""
    from .batch_ingest import init_postgres
    init_postgres()
    run_mode = "scheduled" if max_batches else "refresh"
    files = feed_files()
    summary = {"run_mode": run_mode, "files": [], "batches": 0, "loaded": 0, "rejected": 0, "breaches": 0, "critical": 0}
    if run_mode == "scheduled" and any(LANDING_DIR.glob("*.csv")):
        # batch files (e.g. this month's shipments) are still waiting to be loaded: their medicine
        # limits are not known yet, so the 5-minute tick waits for the batch ingestion to finish
        summary["skipped"] = "batch files still in landing"
        return summary
    if not files and run_mode == "scheduled":
        return summary
    summary["limit_locations"] = refresh_limits()      # refresh runs always rebuild limits (the transform uses them)
    if not files:
        return summary
    budget = max_batches
    for path in files:
        df = pd.read_csv(path, dtype=str, keep_default_na=False, na_values=[""])
        df = df.assign(_ts=pd.to_datetime(df["EventTimestampUTC"], utc=True, errors="coerce")) \
               .sort_values("_ts", kind="stable").drop(columns="_ts").reset_index(drop=True)
        with pg_conn() as conn, conn.cursor() as cur:
            done = _register(cur, path, len(df))
        rid = refresh_id if refresh_id is not None else _refresh_from_name(path.name)
        for a, b in _windows(df):
            if b <= done:
                continue
            if budget is not None and budget <= 0:
                break
            r = process_batch(df.iloc[max(a, done):b], path.name, rid, run_mode)
            done = b
            with pg_conn() as conn, conn.cursor() as cur:
                cur.execute("UPDATE ops.eet_feed_file SET rows_done=%s, batches_done=batches_done+1 WHERE file_name=%s",
                            (done, path.name))
            summary["batches"] += 1
            for k in ("loaded", "rejected", "breaches", "critical"):
                summary[k] += r[k]
            if budget is not None:
                budget -= 1
        finished = done >= len(df)
        if finished:
            with pg_conn() as conn, conn.cursor() as cur:
                cur.execute("UPDATE ops.eet_feed_file SET status='DONE', finished_at=now() WHERE file_name=%s", (path.name,))
            shutil.move(str(path), ARCHIVE_DIR / path.name)
        summary["files"].append({"file": path.name, "rows": len(df), "rows_done": done, "finished": finished})
        if budget is not None and budget <= 0:
            break
    summary["feed_empty"] = not feed_files()
    return summary


if __name__ == "__main__":
    print(run())

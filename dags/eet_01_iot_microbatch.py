"""EET DAG 1 - IoT micro-batch ingestion (Phase 3: End-to-End Traceability & cold chain).

Runs every 5 minutes (high-frequency micro-batch) and is also called by the master refresh.
Drains data/iot_feed/ in windows of 6 hours of sensor event time:
schema validation -> staging.stg_iot, then DYNAMIC RANGE VALIDATION: every reading is checked
against the allowed range of the medicines it protects (zone -> lots stored there, shipment ->
lines on board; from the medicine master), and every breach raises an alert in ops.eet_alert.

* scheduled 5-minute tick : up to 12 windows (3 days of readings), then stops - a live trickle
* refresh run (master)     : drains the whole feed so the refresh can continue
"""
from datetime import timedelta

from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context

from sdi_common import DEFAULT_ARGS, START, refresh_id_from_context

EET_TAGS = ["phase3", "eet"]


@dag(dag_id="eet_01_iot_microbatch", start_date=START, schedule="*/5 * * * *", catchup=False,
     default_args={**DEFAULT_ARGS, "owner": "team-eet", "retry_delay": timedelta(seconds=20)},
     tags=EET_TAGS + ["ingestion", "micro-batch"], max_active_runs=1, dagrun_timeout=timedelta(minutes=30),
     params={"refresh_id": Param(1, type="integer", minimum=0)}, doc_md=__doc__)
def iot_microbatch():

    @task
    def drain_feed() -> dict:
        from pipeline.eet_microbatch import MAX_BATCHES_PER_TICK, run
        ctx = get_current_context()
        if ctx["dag_run"].run_type == "scheduled":          # 5-minute tick: not part of a numbered refresh
            return run(None, max_batches=MAX_BATCHES_PER_TICK)
        return run(refresh_id_from_context(ctx))

    @task
    def raise_alerts(summary: dict) -> dict:
        """Excursion alerting: surface this run's critical breaches in the task log (Grafana shows all alerts)."""
        import logging
        from pipeline.db import pg_query_df
        if not summary.get("batches"):
            return summary
        crit = pg_query_df("""SELECT event_ts, asset_type, location_id, breach_type, temperature_c, limit_min_c, limit_max_c, shock_g
                              FROM ops.eet_alert WHERE severity = 'Critical'
                                AND batch_id IN (SELECT batch_id FROM ops.eet_microbatch_log ORDER BY batch_id DESC LIMIT %s)
                              ORDER BY event_ts""", (summary["batches"],))
        for r in crit.itertuples():
            logging.warning("CRITICAL excursion %s %s %s: %s, temp %s C (allowed %s-%s), shock %s g", r.event_ts, r.asset_type,
                            r.location_id, r.breach_type, r.temperature_c, r.limit_min_c, r.limit_max_c, r.shock_g)
        logging.info("micro-batches: %s, readings loaded: %s, rejected: %s, breaches: %s, critical: %s",
                     summary["batches"], summary["loaded"], summary["rejected"], summary["breaches"], summary["critical"])
        return summary

    @task
    def check_drained(summary: dict):
        """Gate for refresh runs: the feed must be empty, otherwise the mart would miss readings."""
        if summary["run_mode"] == "refresh" and not summary.get("feed_empty", True):
            raise ValueError(f"IoT feed not fully drained: {summary['files']}")
        return summary

    check_drained(raise_alerts(drain_feed()))


iot_microbatch()

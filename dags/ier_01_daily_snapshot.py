"""IER DAG 1 - daily inventory snapshot extraction (Phase 2).

Scheduled @daily, and also called by the master refresh. Takes only the new
warehouse snapshot, shipment and production-batch rows from staging (watermark
per source) and writes them to parquet partitioned by SnapshotDate
(one folder per day). Each extract is logged as PENDING in ops.ier_extract_log.
"""
from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context

from sdi_common import DEFAULT_ARGS, START, refresh_id_from_context

IER_TAGS = ["phase2", "ier"]


@dag(dag_id="ier_01_daily_snapshot", start_date=START, schedule="@daily", catchup=False,
     default_args={**DEFAULT_ARGS, "owner": "team-ier"}, tags=IER_TAGS + ["extraction"], max_active_runs=1,
     params={"refresh_id": Param(1, type="integer", minimum=0)}, doc_md=__doc__)
def daily_snapshot():

    @task
    def extract_new_snapshots() -> dict:
        from pipeline.ier_extract import extract
        ctx = get_current_context()
        scheduled = ctx["dag_run"].run_type == "scheduled"     # daily run: not part of a numbered refresh
        return extract(None if scheduled else refresh_id_from_context(ctx))

    @task
    def check_extract(stats: dict) -> dict:
        """Gate: every snapshot day in the extract must have its own partition folder."""
        from pipeline.ier_extract import EXTRACT_DIR
        wh = stats.get("warehouse", {})
        if wh.get("rows"):
            eid = stats["extract_id"]
            days = {p.parent.name for p in (EXTRACT_DIR / "warehouse").glob(f"snapshot_date=*/extract_{eid}_*.parquet")}
            if len(days) != wh["partitions"]:
                raise ValueError(f"extract {eid}: {len(days)} partition folders, expected {wh['partitions']}")
        return stats

    check_extract(extract_new_snapshots())


daily_snapshot()

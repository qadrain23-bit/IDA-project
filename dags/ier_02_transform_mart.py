"""IER DAG 2 - transformation into the Inventory, Expiry & Replenishment star schema.

Loads every PENDING extract: dimensions (warehouse, storage zone, lot, status
junk dim), the lot x day snapshot fact (shelf life left, value at risk, FEFO
check) and the warehouse x medicine x day replenishment fact (days of cover,
safety stock, reorder point, stockout/overstock status). Runs data-quality
checks and fails the run if any hard check fails.
"""
from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context

from sdi_common import DEFAULT_ARGS, START, refresh_id_from_context


@dag(dag_id="ier_02_transform_mart", start_date=START, schedule=None, catchup=False,
     default_args={**DEFAULT_ARGS, "owner": "team-ier"}, tags=["phase2", "ier", "transformation"], max_active_runs=1,
     params={"refresh_id": Param(1, type="integer", minimum=0)}, doc_md=__doc__)
def ier_transform():

    @task
    def build_ier_star_schema() -> dict:
        from pipeline.ier_transform import run_transform
        return run_transform(refresh_id_from_context(get_current_context()))

    @task
    def data_quality_gate(stats: dict):
        if stats.get("dq_failed"):
            raise ValueError(f"IER data-quality checks failed: {stats['dq_failed']} (see ops.ier_dq_check)")
        return stats

    data_quality_gate(build_ier_star_schema())


ier_transform()

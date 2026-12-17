"""EET DAG 2 - End-to-End Traceability & cold-chain star schema (Phase 3).

extract_to_bronze : new stg_iot rows -> parquet, one folder per sensor event date (partition pruning)
build_star_schema : dims (device, vehicle, carrier, hour, reading profile) + facts:
                    sensor readings (breach flags vs medicine limits), hourly thermal exposure
                    (excursion minutes, mean kinetic temperature), shipment delivery (OTIF, freight cost)
                    and batch traceability (batch -> shipment -> lot -> zone -> sales)
data_quality_gate : fails the run if any hard data-quality check fails (see ops.eet_dq_check)
"""
from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context

from sdi_common import DEFAULT_ARGS, START, refresh_id_from_context


@dag(dag_id="eet_02_transform_mart", start_date=START, schedule=None, catchup=False,
     default_args={**DEFAULT_ARGS, "owner": "team-eet"}, tags=["phase3", "eet", "transformation"], max_active_runs=1,
     params={"refresh_id": Param(1, type="integer", minimum=0)}, doc_md=__doc__)
def eet_transform():

    @task
    def extract_to_bronze() -> dict:
        from pipeline.eet_transform import extract
        return extract(refresh_id_from_context(get_current_context()))

    @task
    def build_star_schema(_extract: dict) -> dict:
        from pipeline.eet_transform import run_transform
        return run_transform(refresh_id_from_context(get_current_context()))

    @task
    def data_quality_gate(stats: dict):
        if stats.get("dq_failed"):
            raise ValueError(f"EET data-quality checks failed: {stats['dq_failed']} (see ops.eet_dq_check)")
        return stats

    data_quality_gate(build_star_schema(extract_to_bronze()))


eet_transform()

"""MASTER DAG - one full refresh of all three marts (SDI + IER + EET), end to end.

generate data -> batch ingestion -> stream ingestion -> SDI transform
  -> IER daily snapshot extraction -> IER transform
  -> EET IoT micro-batch drain -> EET transform
  -> query layer -> SDI BI publish -> IER BI publish -> EET BI publish

Trigger it with {"refresh_id": 0} for the initial historical load, then
{"refresh_id": 1} and {"refresh_id": 2} for the two refreshes (Jan and Feb 2026).
Each child DAG keeps its own tasks, logs and retries (modular design).
"""
from airflow.decorators import dag
from airflow.models.param import Param
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from sdi_common import DEFAULT_ARGS, START, TAGS

STEPS = ["sdi_00_generate_data", "sdi_01_batch_ingestion", "sdi_02_stream_ingestion",
         "sdi_03_transform_mart",                       # builds the conformed dim_medicine the IER mart needs
         "ier_01_daily_snapshot", "ier_02_transform_mart",
         "eet_01_iot_microbatch", "eet_02_transform_mart",   # EET reuses the IER lots and shipment lines
         "sdi_04_query_layer", "sdi_05_publish_bi", "ier_03_publish_bi", "eet_03_publish_bi"]


@dag(dag_id="sdi_99_master_refresh", start_date=START, schedule=None, catchup=False,
     default_args={**DEFAULT_ARGS, "retries": 0}, tags=TAGS + ["master"], max_active_runs=1,
     params={"refresh_id": Param(1, type="integer", minimum=0)}, doc_md=__doc__,
     render_template_as_native_obj=True)   # pass refresh_id to child DAGs as a number, not text
def master_refresh():
    prev = None
    for dag_id in STEPS:
        t = TriggerDagRunOperator(
            task_id=f"run_{dag_id}",
            trigger_dag_id=dag_id,
            conf={"refresh_id": "{{ params.refresh_id }}"},
            wait_for_completion=True,
            poke_interval=10,
            reset_dag_run=True,
        )
        if prev:
            prev >> t
        prev = t


master_refresh()

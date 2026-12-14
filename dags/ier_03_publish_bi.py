"""IER DAG 3 - publish the IER BI tables to Postgres for the Grafana IER dashboards."""
from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context

from sdi_common import DEFAULT_ARGS, START, refresh_id_from_context


@dag(dag_id="ier_03_publish_bi", start_date=START, schedule=None, catchup=False,
     default_args={**DEFAULT_ARGS, "owner": "team-ier"}, tags=["phase2", "ier", "bi"], max_active_runs=1,
     params={"refresh_id": Param(1, type="integer", minimum=0)}, doc_md=__doc__)
def ier_publish():

    @task
    def publish_ier_tables() -> dict:
        from pipeline.ier_publish_bi import publish
        return publish(refresh_id_from_context(get_current_context()))

    @task
    def check_freshness(stats: dict):
        """Gate: the BI tables must end on the newest snapshot day of the mart."""
        from pipeline.db import pg_query_df
        bi_to = str(pg_query_df("SELECT max(snapshot_date) AS d FROM bi.ier_stock_position")["d"][0])
        if bi_to != stats["snapshot_to"]:
            raise ValueError(f"IER BI tables are stale: bi={bi_to}, mart={stats['snapshot_to']}")
        return stats

    check_freshness(publish_ier_tables())


ier_publish()

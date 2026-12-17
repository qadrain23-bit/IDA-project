"""EET DAG 3 - publish the EET BI tables to Postgres for the Grafana EET dashboards (Phase 3)."""
from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context

from sdi_common import DEFAULT_ARGS, START, refresh_id_from_context


@dag(dag_id="eet_03_publish_bi", start_date=START, schedule=None, catchup=False,
     default_args={**DEFAULT_ARGS, "owner": "team-eet"}, tags=["phase3", "eet", "bi"], max_active_runs=1,
     params={"refresh_id": Param(1, type="integer", minimum=0)}, doc_md=__doc__)
def eet_publish():

    @task
    def publish_eet_tables() -> dict:
        from pipeline.eet_publish_bi import publish
        return publish(refresh_id_from_context(get_current_context()))

    @task
    def check_freshness(stats: dict):
        """Gate: the BI zone heatmap must reach the newest zone-reading day of the mart (a last reading's
        interval may spill into the next day, so the heatmap can end one day later)."""
        from pipeline.db import pg_query_df
        bi_to = str(pg_query_df("SELECT max(day) AS d FROM bi.eet_zone_daily")["d"][0])
        if bi_to < stats["zone_readings_to"][:10]:
            raise ValueError(f"EET BI tables are stale: bi={bi_to}, mart={stats['zone_readings_to']}")
        return stats

    check_freshness(publish_eet_tables())


eet_publish()

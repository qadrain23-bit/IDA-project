"""DAG 5 - BI layer: publish the mart's BI tables to Postgres (schema "bi").

The Grafana BI dashboards read these tables. Runs after the transform and the
query layer, so the dashboards change as soon as a refresh finishes.
"""
from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context

from sdi_common import DEFAULT_ARGS, START, TAGS, refresh_id_from_context


@dag(dag_id="sdi_05_publish_bi", start_date=START, schedule=None, catchup=False,
     default_args=DEFAULT_ARGS, tags=TAGS + ["bi"], max_active_runs=1,
     params={"refresh_id": Param(1, type="integer", minimum=0)}, doc_md=__doc__)
def publish_bi():

    @task
    def publish_bi_tables() -> dict:
        from pipeline.publish_bi import publish
        return publish(refresh_id_from_context(get_current_context()))

    @task
    def check_bi(stats: dict):
        """Gate: the BI tables must cover the newest month of the mart."""
        from pipeline.db import duck_conn, pg_query_df
        con = duck_conn(read_only=True)
        try:
            mart_to = con.execute("SELECT max(year_month) FROM agg_sales_monthly").fetchone()[0]
        finally:
            con.close()
        bi_to = pg_query_df("SELECT max(year_month) AS m FROM bi.sales_monthly")["m"][0]
        if bi_to != mart_to:
            raise ValueError(f"BI tables are stale: bi={bi_to}, mart={mart_to}")
        return stats

    check_bi(publish_bi_tables())


publish_bi()

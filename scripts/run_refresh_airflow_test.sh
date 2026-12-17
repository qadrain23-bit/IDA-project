#!/usr/bin/env bash
# Runs one full refresh by executing each child DAG with `airflow dags test`, in the same order as
# the master DAG (useful without a scheduler; inside docker use sdi_99_master_refresh instead).
# usage: scripts/run_refresh_airflow_test.sh <refresh_id>
set -euo pipefail
RID=${1:?refresh id}
for DAG in sdi_00_generate_data sdi_01_batch_ingestion sdi_02_stream_ingestion sdi_03_transform_mart \
           ier_01_daily_snapshot ier_02_transform_mart eet_01_iot_microbatch eet_02_transform_mart \
           sdi_04_query_layer sdi_05_publish_bi ier_03_publish_bi eet_03_publish_bi; do
  echo "=== refresh $RID : $DAG"
  airflow dags test "$DAG" -c "{\"refresh_id\": $RID}" 2>&1 | grep -E "Marking task as|Dag run|ERROR|Traceback" | grep -v "^$" || true
done

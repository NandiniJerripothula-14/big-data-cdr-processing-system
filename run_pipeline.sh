#!/usr/bin/env bash
set -euo pipefail

if [ "$#" -ne 1 ]; then
  echo "Usage: $0 {top_callers|tower_heatmap|anomalous_calls|revenue_recon}"
  exit 1
fi

LOGICAL_QUERY="$1"
RUN_ID="$(date -u +%Y%m%d_%H%M%S)"

case "$LOGICAL_QUERY" in
  top_callers)
    DAG_ID="top_callers_by_spend_dag"
    ;;
  tower_heatmap)
    DAG_ID="tower_utilization_heatmap_dag"
    ;;
  anomalous_calls)
    DAG_ID="anomalous_call_detection_dag"
    ;;
  revenue_recon)
    DAG_ID="revenue_reconciliation_dag"
    ;;
  *)
    echo "Unsupported logical query: $LOGICAL_QUERY"
    exit 1
    ;;
esac

echo "Starting containers..."
docker compose up --build -d

echo "Waiting for Airflow to become healthy..."
until docker compose exec -T airflow curl -sf http://localhost:8080/health > /dev/null; do
  echo "Airflow is not healthy yet, retrying..."
  sleep 5
done

echo "Triggering DAG $DAG_ID with run_id=$RUN_ID"
docker compose exec -T airflow airflow dags trigger -r "$RUN_ID" --conf "{\"run_id\":\"$RUN_ID\"}" "$DAG_ID"

echo "DAG triggered successfully."
echo "Run ID: $RUN_ID"

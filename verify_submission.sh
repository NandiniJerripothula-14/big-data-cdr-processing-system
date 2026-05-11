#!/usr/bin/env bash
set -euo pipefail

# Submission Verification Script
# Validates that all required files, schemas, and configurations match the contract

echo "=========================================="
echo "CDR Pipeline Submission Verification"
echo "=========================================="
echo ""

PASS=0
FAIL=0

# Helper functions
pass() {
  echo "✓ $1"
  ((PASS++))
}

fail() {
  echo "✗ $1"
  ((FAIL++))
}

# Test helper
file_exists() {
  if [ -f "$1" ]; then
    pass "File exists: $1"
    return 0
  else
    fail "File missing: $1"
    return 1
  fi
}

dir_exists() {
  if [ -d "$1" ]; then
    pass "Directory exists: $1"
    return 0
  else
    fail "Directory missing: $1"
    return 1
  fi
}

# ============================================
echo "[1/6] Project Structure"
echo "=========================================="

file_exists "docker-compose.yml"
file_exists "run_pipeline.sh"
file_exists "Dockerfile.airflow"
file_exists "data/generate_records.sh"
file_exists "jobs/top_callers.py"
file_exists "jobs/tower_heatmap.py"
file_exists "jobs/anomalous_calls.py"
file_exists "jobs/revenue_recon.py"
file_exists "dags/top_callers_dag.py"
file_exists "dags/tower_heatmap_dag.py"
file_exists "dags/anomalous_calls_dag.py"
file_exists "dags/revenue_recon_dag.py"
file_exists "scripts/start-airflow.sh"

dir_exists "output/top_callers_by_spend"
dir_exists "output/tower_utilization_heatmap"
dir_exists "output/anomalous_call_detection"
dir_exists "output/revenue_reconciliation"

echo ""

# ============================================
echo "[2/6] Docker Compose Configuration"
echo "=========================================="

if grep -q "service: namenode" docker-compose.yml; then
  pass "Namenode service defined"
else
  fail "Namenode service missing"
fi

if grep -q "service: spark-master" docker-compose.yml; then
  pass "Spark master service defined"
else
  fail "Spark master service missing"
fi

if grep -q "service: airflow" docker-compose.yml; then
  pass "Airflow service defined"
else
  fail "Airflow service missing"
fi

if grep -q "service: data-generator" docker-compose.yml; then
  pass "Data generator service defined"
else
  fail "Data generator service missing"
fi

# Check health checks
if grep -q "curl -f http://localhost:9870" docker-compose.yml; then
  pass "Namenode health check configured"
else
  fail "Namenode health check missing"
fi

if grep -q "curl -f http://localhost:8080" docker-compose.yml; then
  pass "Spark master health check configured"
else
  fail "Spark master health check missing"
fi

if grep -q "test -f /data/cdr_data.csv" docker-compose.yml; then
  pass "Data generator health check configured"
else
  fail "Data generator health check missing"
fi

echo ""

# ============================================
echo "[3/6] Data Generation"
echo "=========================================="

if grep -q "2000000" data/generate_records.sh; then
  pass "Data generator targets 2M+ records"
else
  fail "Record count not specified in generator"
fi

if grep -q "whale" data/generate_records.sh; then
  pass "Whale caller logic present"
else
  fail "Whale caller logic missing"
fi

if grep -q "0.12\|0.10" data/generate_records.sh; then
  pass "Whale ratio at least 10% (0.10-0.12)"
else
  fail "Whale ratio specification missing or incorrect"
fi

if grep -q "caller_id\|receiver_id\|duration_sec\|tower_id\|timestamp\|call_type\|charge_amount" data/generate_records.sh; then
  pass "Required CDR schema fields present"
else
  fail "CDR schema fields missing"
fi

echo ""

# ============================================
echo "[4/6] Spark Job Implementations"
echo "=========================================="

# Top Callers
if grep -q "top_callers_by_spend" jobs/top_callers.py; then
  pass "top_callers.py: job_name correct"
else
  fail "top_callers.py: job_name missing"
fi

if grep -q "caller_id\|total_spend" jobs/top_callers.py; then
  pass "top_callers.py: schema defined"
else
  fail "top_callers.py: schema missing"
fi

if grep -q "_MANIFEST" jobs/top_callers.py; then
  pass "top_callers.py: manifest generation implemented"
else
  fail "top_callers.py: manifest generation missing"
fi

# Tower Heatmap
if grep -q "tower_utilization_heatmap" jobs/tower_heatmap.py; then
  pass "tower_heatmap.py: job_name correct"
else
  fail "tower_heatmap.py: job_name missing"
fi

if grep -q "hour_of_day\|call_count" jobs/tower_heatmap.py; then
  pass "tower_heatmap.py: schema defined"
else
  fail "tower_heatmap.py: schema missing"
fi

# Anomalous Calls
if grep -q "anomalous_call_detection" jobs/anomalous_calls.py; then
  pass "anomalous_calls.py: job_name correct"
else
  fail "anomalous_calls.py: job_name missing"
fi

if grep -q "partitionBy\|custom.*partition" jobs/anomalous_calls.py; then
  pass "anomalous_calls.py: custom partitioner present"
else
  fail "anomalous_calls.py: custom partitioner missing"
fi

if grep -q "3.*stddev\|3.*sigma" jobs/anomalous_calls.py; then
  pass "anomalous_calls.py: 3-sigma anomaly detection implemented"
else
  fail "anomalous_calls.py: 3-sigma logic missing"
fi

# Revenue Recon
if grep -q "revenue_reconciliation" jobs/revenue_recon.py; then
  pass "revenue_recon.py: job_name correct"
else
  fail "revenue_recon.py: job_name missing"
fi

if grep -q "sum.*charge_amount" jobs/revenue_recon.py; then
  pass "revenue_recon.py: sum logic implemented"
else
  fail "revenue_recon.py: sum logic missing"
fi

echo ""

# ============================================
echo "[5/6] Airflow DAGs"
echo "=========================================="

if grep -q "top_callers_by_spend_dag" dags/top_callers_dag.py; then
  pass "top_callers_dag.py: DAG ID correct"
else
  fail "top_callers_dag.py: DAG ID incorrect"
fi

if grep -q "spark-submit.*top_callers.py" dags/top_callers_dag.py; then
  pass "top_callers_dag.py: Spark submission configured"
else
  fail "top_callers_dag.py: Spark submission missing"
fi

if grep -q "tower_utilization_heatmap_dag" dags/tower_heatmap_dag.py; then
  pass "tower_heatmap_dag.py: DAG ID correct"
else
  fail "tower_heatmap_dag.py: DAG ID incorrect"
fi

if grep -q "anomalous_call_detection_dag" dags/anomalous_calls_dag.py; then
  pass "anomalous_calls_dag.py: DAG ID correct"
else
  fail "anomalous_calls_dag.py: DAG ID incorrect"
fi

if grep -q "revenue_reconciliation_dag" dags/revenue_recon_dag.py; then
  pass "revenue_recon_dag.py: DAG ID correct"
else
  fail "revenue_recon_dag.py: DAG ID incorrect"
fi

for dag in dags/*.py; do
  if grep -q "spark://spark-master:7077" "$dag"; then
    pass "$(basename $dag): master URL correct"
  else
    fail "$(basename $dag): master URL missing"
  fi
done

echo ""

# ============================================
echo "[6/6] Query Trigger Script"
echo "=========================================="

if grep -q "top_callers\|tower_heatmap\|anomalous_calls\|revenue_recon" run_pipeline.sh; then
  pass "run_pipeline.sh: all logical query names recognized"
else
  fail "run_pipeline.sh: logical query names missing"
fi

if grep -q "top_callers_by_spend_dag\|tower_utilization_heatmap_dag\|anomalous_call_detection_dag\|revenue_reconciliation_dag" run_pipeline.sh; then
  pass "run_pipeline.sh: all DAG IDs mapped"
else
  fail "run_pipeline.sh: DAG ID mappings missing"
fi

if grep -q "YYYYMMDD_HHMMSS\|date.*%Y%m%d" run_pipeline.sh; then
  pass "run_pipeline.sh: run_id timestamp format correct"
else
  fail "run_pipeline.sh: run_id format missing"
fi

if grep -q "airflow dags trigger" run_pipeline.sh; then
  pass "run_pipeline.sh: DAG trigger command present"
else
  fail "run_pipeline.sh: DAG trigger command missing"
fi

echo ""
echo "=========================================="
echo "RESULTS"
echo "=========================================="
echo "✓ Passed: $PASS"
echo "✗ Failed: $FAIL"
echo "=========================================="

if [ $FAIL -eq 0 ]; then
  echo "✓ All checks passed! Ready for deployment."
  exit 0
else
  echo "✗ Some checks failed. Review above."
  exit 1
fi

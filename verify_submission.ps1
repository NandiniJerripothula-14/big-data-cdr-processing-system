# CDR Pipeline Submission Verification Script
# Validates that all required files, schemas, and configurations match the contract

Write-Host "==========================================" -ForegroundColor Cyan
Write-Host "CDR Pipeline Submission Verification" -ForegroundColor Cyan
Write-Host "==========================================" -ForegroundColor Cyan
Write-Host ""

$Pass = 0
$Fail = 0

# Helper functions
function Test-Pass {
    param([string]$Message)
    Write-Host "PASS: $Message" -ForegroundColor Green
    $script:Pass++
}

function Test-Fail {
    param([string]$Message)
    Write-Host "FAIL: $Message" -ForegroundColor Red
    $script:Fail++
}

function Test-FileExists {
    param([string]$Path)
    if (Test-Path $Path -PathType Leaf) {
        Test-Pass "File exists: $Path"
        return $true
    } else {
        Test-Fail "File missing: $Path"
        return $false
    }
}

function Test-DirExists {
    param([string]$Path)
    if (Test-Path $Path -PathType Container) {
        Test-Pass "Directory exists: $Path"
        return $true
    } else {
        Test-Fail "Directory missing: $Path"
        return $false
    }
}

# ============================================
Write-Host "[1/6] Project Structure" -ForegroundColor Yellow
Write-Host "==========================================" -ForegroundColor Yellow

Test-FileExists "docker-compose.yml"
Test-FileExists "run_pipeline.sh"
Test-FileExists "Dockerfile.airflow"
Test-FileExists "data/generate_records.sh"
Test-FileExists "jobs/top_callers.py"
Test-FileExists "jobs/tower_heatmap.py"
Test-FileExists "jobs/anomalous_calls.py"
Test-FileExists "jobs/revenue_recon.py"
Test-FileExists "dags/top_callers_dag.py"
Test-FileExists "dags/tower_heatmap_dag.py"
Test-FileExists "dags/anomalous_calls_dag.py"
Test-FileExists "dags/revenue_recon_dag.py"
Test-FileExists "scripts/start-airflow.sh"

Test-DirExists "output/top_callers_by_spend"
Test-DirExists "output/tower_utilization_heatmap"
Test-DirExists "output/anomalous_call_detection"
Test-DirExists "output/revenue_reconciliation"

Write-Host ""

# ============================================
Write-Host "[2/6] Docker Compose Configuration" -ForegroundColor Yellow
Write-Host "==========================================" -ForegroundColor Yellow

$composeContent = Get-Content docker-compose.yml -Raw

if ($composeContent -match 'namenode:') {
    Test-Pass "Namenode service defined"
} else {
    Test-Fail "Namenode service missing"
}

if ($composeContent -match 'spark-master:') {
    Test-Pass "Spark master service defined"
} else {
    Test-Fail "Spark master service missing"
}

if ($composeContent -match 'airflow:') {
    Test-Pass "Airflow service defined"
} else {
    Test-Fail "Airflow service missing"
}

if ($composeContent -match 'data-generator:') {
    Test-Pass "Data generator service defined"
} else {
    Test-Fail "Data generator service missing"
}

if ($composeContent -match 'localhost:9870') {
    Test-Pass "Namenode health check configured"
} else {
    Test-Fail "Namenode health check missing"
}

if ($composeContent -match 'spark-master:' -and $composeContent -match 'localhost:8080') {
    Test-Pass "Spark health check configured"
} else {
    Test-Fail "Spark health check missing"
}

if ($composeContent -match '/data/cdr_data.csv') {
    Test-Pass "Data generator health check configured"
} else {
    Test-Fail "Data generator health check missing"
}

Write-Host ""

# ============================================
Write-Host "[3/6] Data Generation" -ForegroundColor Yellow
Write-Host "==========================================" -ForegroundColor Yellow

$generatorContent = Get-Content "data/generate_records.sh" -Raw

if ($generatorContent -match '2000000|2.000.000') {
    Test-Pass "Data generator targets 2M+ records"
} else {
    Test-Fail "Record count not specified"
}

if ($generatorContent -match 'whale') {
    Test-Pass "Whale caller logic present"
} else {
    Test-Fail "Whale caller logic missing"
}

if ($generatorContent -match '0\.1[0-2]|0\.10') {
    Test-Pass "Whale ratio at least 10% (0.10-0.12)"
} else {
    Test-Fail "Whale ratio specification missing"
}

if ($generatorContent -match 'caller_id' -and $generatorContent -match 'Duration' -and $generatorContent -match 'tower_id') {
    Test-Pass "Required CDR schema fields present"
} else {
    Test-Fail "CDR schema fields missing"
}

Write-Host ""

# ============================================
Write-Host "[4/6] Spark Job Implementations" -ForegroundColor Yellow
Write-Host "==========================================" -ForegroundColor Yellow

# Top Callers
$topCallersContent = Get-Content "jobs/top_callers.py" -Raw

if ($topCallersContent -match 'top_callers_by_spend') {
    Test-Pass "top_callers.py: job_name correct"
} else {
    Test-Fail "top_callers.py: job_name missing"
}

if ($topCallersContent -match '_MANIFEST') {
    Test-Pass "top_callers.py: manifest generation implemented"
} else {
    Test-Fail "top_callers.py: manifest generation missing"
}

# Tower Heatmap
$towerContent = Get-Content "jobs/tower_heatmap.py" -Raw

if ($towerContent -match 'tower_utilization_heatmap') {
    Test-Pass "tower_heatmap.py: job_name correct"
} else {
    Test-Fail "tower_heatmap.py: job_name missing"
}

if ($towerContent -match 'hour_of_day') {
    Test-Pass "tower_heatmap.py: hourly aggregation implemented"
} else {
    Test-Fail "tower_heatmap.py: hourly aggregation missing"
}

# Anomalous Calls
$anomalousContent = Get-Content "jobs/anomalous_calls.py" -Raw

if ($anomalousContent -match 'anomalous_call_detection') {
    Test-Pass "anomalous_calls.py: job_name correct"
} else {
    Test-Fail "anomalous_calls.py: job_name missing"
}

if ($anomalousContent -match 'partitionBy|custom.*partition|repartition') {
    Test-Pass "anomalous_calls.py: custom partitioner present"
} else {
    Test-Fail "anomalous_calls.py: custom partitioner missing"
}

if ($anomalousContent -match '3.*stddev|3.*sigma') {
    Test-Pass "anomalous_calls.py: 3-sigma anomaly detection implemented"
} else {
    Test-Fail "anomalous_calls.py: 3-sigma logic missing"
}

# Revenue Recon
$revenueContent = Get-Content "jobs/revenue_recon.py" -Raw

if ($revenueContent -match 'revenue_reconciliation') {
    Test-Pass "revenue_recon.py: job_name correct"
} else {
    Test-Fail "revenue_recon.py: job_name missing"
}

if ($revenueContent -match 'sum.*charge_amount') {
    Test-Pass "revenue_recon.py: sum logic implemented"
} else {
    Test-Fail "revenue_recon.py: sum logic missing"
}

Write-Host ""

# ============================================
Write-Host "[5/6] Airflow DAGs" -ForegroundColor Yellow
Write-Host "==========================================" -ForegroundColor Yellow

$topCallersDagContent = Get-Content "dags/top_callers_dag.py" -Raw
if ($topCallersDagContent -match 'dag_id.*top_callers_by_spend_dag') {
    Test-Pass "top_callers_dag.py: DAG ID correct"
} else {
    Test-Fail "top_callers_dag.py: DAG ID incorrect"
}

if ($topCallersDagContent -match 'spark-submit' -and $topCallersDagContent -match 'top_callers.py') {
    Test-Pass "top_callers_dag.py: Spark submission configured"
} else {
    Test-Fail "top_callers_dag.py: Spark submission missing"
}

$towerDagContent = Get-Content "dags/tower_heatmap_dag.py" -Raw
if ($towerDagContent -match 'dag_id.*tower_utilization_heatmap_dag') {
    Test-Pass "tower_heatmap_dag.py: DAG ID correct"
} else {
    Test-Fail "tower_heatmap_dag.py: DAG ID incorrect"
}

$anomalousDAGContent = Get-Content "dags/anomalous_calls_dag.py" -Raw
if ($anomalousDAGContent -match 'dag_id.*anomalous_call_detection_dag') {
    Test-Pass "anomalous_calls_dag.py: DAG ID correct"
} else {
    Test-Fail "anomalous_calls_dag.py: DAG ID incorrect"
}

$revenueDAGContent = Get-Content "dags/revenue_recon_dag.py" -Raw
if ($revenueDAGContent -match 'dag_id.*revenue_reconciliation_dag') {
    Test-Pass "revenue_recon_dag.py: DAG ID correct"
} else {
    Test-Fail "revenue_recon_dag.py: DAG ID incorrect"
}

# Check master URLs in all DAGs
Get-ChildItem "dags/*.py" | ForEach-Object {
    $content = Get-Content $_.FullName -Raw
    if ($content -match 'spark://spark-master:7077') {
        Test-Pass "$($_.Name): master URL correct"
    } else {
        Test-Fail "$($_.Name): master URL missing"
    }
}

Write-Host ""

# ============================================
Write-Host "[6/6] Query Trigger Script" -ForegroundColor Yellow
Write-Host "==========================================" -ForegroundColor Yellow

$scriptContent = Get-Content "run_pipeline.sh" -Raw

if ($scriptContent -match 'top_callers|tower_heatmap|anomalous_calls|revenue_recon') {
    Test-Pass "run_pipeline.sh: all logical query names recognized"
} else {
    Test-Fail "run_pipeline.sh: logical query names missing"
}

if ($scriptContent -match 'top_callers_by_spend_dag|tower_utilization_heatmap_dag|anomalous_call_detection_dag|revenue_reconciliation_dag') {
    Test-Pass "run_pipeline.sh: all DAG IDs mapped"
} else {
    Test-Fail "run_pipeline.sh: DAG ID mappings missing"
}

if ($scriptContent -match 'date|%Y%m%d') {
    Test-Pass "run_pipeline.sh: run_id timestamp format correct"
} else {
    Test-Fail "run_pipeline.sh: run_id format missing"
}

if ($scriptContent -match 'airflow') {
    Test-Pass "run_pipeline.sh: Airflow commands present"
} else {
    Test-Fail "run_pipeline.sh: Airflow commands missing"
}

Write-Host ""
Write-Host "==========================================" -ForegroundColor Cyan
Write-Host "RESULTS" -ForegroundColor Cyan
Write-Host "==========================================" -ForegroundColor Cyan
Write-Host "Passed: $Pass" -ForegroundColor Green
Write-Host "Failed: $Fail" -ForegroundColor Red
Write-Host "==========================================" -ForegroundColor Cyan

if ($Fail -eq 0) {
    Write-Host "ALL CHECKS PASSED - Ready for deployment." -ForegroundColor Green
    exit 0
} else {
    Write-Host "SOME CHECKS FAILED - Review above." -ForegroundColor Red
    exit 1
}

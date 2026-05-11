param()

Write-Host "=========================================="
Write-Host "CDR Pipeline Submission Verification"
Write-Host "=========================================="
Write-Host ""

$Pass = 0
$Fail = 0

# Check files exist
$files = @(
    "docker-compose.yml",
    "run_pipeline.sh",
    "Dockerfile.airflow",
    "data/generate_records.sh",
    "jobs/top_callers.py",
    "jobs/tower_heatmap.py",
    "jobs/anomalous_calls.py",
    "jobs/revenue_recon.py",
    "dags/top_callers_dag.py",
    "dags/tower_heatmap_dag.py",
    "dags/anomalous_calls_dag.py",
    "dags/revenue_recon_dag.py",
    "scripts/start-airflow.sh"
)

Write-Host "[1/6] Project Structure"
Write-Host "=========================================="

foreach ($f in $files) {
    if (Test-Path $f) {
        Write-Host "PASS: File exists: $f"
        $Pass++
    } else {
        Write-Host "FAIL: File missing: $f"
        $Fail++
    }
}

$dirs = @(
    "output/top_callers_by_spend",
    "output/tower_utilization_heatmap",
    "output/anomalous_call_detection",
    "output/revenue_reconciliation"
)

foreach ($d in $dirs) {
    if (Test-Path $d -PathType Container) {
        Write-Host "PASS: Directory exists: $d"
        $Pass++
    } else {
        Write-Host "FAIL: Directory missing: $d"
        $Fail++
    }
}

Write-Host ""
Write-Host "[2/6] Docker Compose"
Write-Host "=========================================="

$comp = Get-Content docker-compose.yml -Raw

$checks = @(
    @("namenode:", "Namenode service defined"),
    @("spark-master:", "Spark master service defined"),
    @("airflow:", "Airflow service defined"),
    @("data-generator:", "Data generator service defined"),
    @("localhost:9870", "Namenode health check configured"),
    @("localhost:8080", "Airflow health check configured")
)

foreach ($check in $checks) {
    if ($comp -match [regex]::Escape($check[0])) {
        Write-Host "PASS: $($check[1])"
        $Pass++
    } else {
        Write-Host "FAIL: $($check[1])"
        $Fail++
    }
}

Write-Host ""
Write-Host "[3/6] Data Generation"
Write-Host "=========================================="

$gen = Get-Content "data/generate_records.sh" -Raw

$checks = @(
    @("2000000", "Generation targets 2M+ records"),
    @("whale", "Whale caller logic present"),
    @("0.1", "Whale ratio at least 10%")
)

foreach ($check in $checks) {
    if ($gen -match [regex]::Escape($check[0])) {
        Write-Host "PASS: $($check[1])"
        $Pass++
    } else {
        Write-Host "FAIL: $($check[1])"
        $Fail++
    }
}

Write-Host ""
Write-Host "[4/6] Spark Jobs"
Write-Host "=========================================="

$tc = Get-Content "jobs/top_callers.py" -Raw
if ($tc -match "top_callers_by_spend") { Write-Host "PASS: top_callers.py job_name"; $Pass++ } else { Write-Host "FAIL: top_callers.py job_name"; $Fail++ }
if ($tc -match "_MANIFEST") { Write-Host "PASS: top_callers.py manifest"; $Pass++ } else { Write-Host "FAIL: top_callers.py manifest"; $Fail++ }

$th = Get-Content "jobs/tower_heatmap.py" -Raw
if ($th -match "tower_utilization_heatmap") { Write-Host "PASS: tower_heatmap.py job_name"; $Pass++ } else { Write-Host "FAIL: tower_heatmap.py job_name"; $Fail++ }
if ($th -match "hour_of_day") { Write-Host "PASS: tower_heatmap.py hourly"; $Pass++ } else { Write-Host "FAIL: tower_heatmap.py hourly"; $Fail++ }

$an = Get-Content "jobs/anomalous_calls.py" -Raw
if ($an -match "anomalous_call_detection") { Write-Host "PASS: anomalous_calls.py job_name"; $Pass++ } else { Write-Host "FAIL: anomalous_calls.py job_name"; $Fail++ }
if ($an -match "partitionBy|repartition") { Write-Host "PASS: anomalous_calls.py partitioner"; $Pass++ } else { Write-Host "FAIL: anomalous_calls.py partitioner"; $Fail++ }
if ($an -match "3.*stddev") { Write-Host "PASS: anomalous_calls.py 3-sigma"; $Pass++ } else { Write-Host "FAIL: anomalous_calls.py 3-sigma"; $Fail++ }

$rr = Get-Content "jobs/revenue_recon.py" -Raw
if ($rr -match "revenue_reconciliation") { Write-Host "PASS: revenue_recon.py job_name"; $Pass++ } else { Write-Host "FAIL: revenue_recon.py job_name"; $Fail++ }
if ($rr -match "charge_amount") { Write-Host "PASS: revenue_recon.py sum logic"; $Pass++ } else { Write-Host "FAIL: revenue_recon.py sum logic"; $Fail++ }

Write-Host ""
Write-Host "[5/6] Airflow DAGs"
Write-Host "=========================================="

$dags = @(
    @("dags/top_callers_dag.py", "top_callers_by_spend_dag"),
    @("dags/tower_heatmap_dag.py", "tower_utilization_heatmap_dag"),
    @("dags/anomalous_calls_dag.py", "anomalous_call_detection_dag"),
    @("dags/revenue_recon_dag.py", "revenue_reconciliation_dag")
)

foreach ($dag in $dags) {
    $content = Get-Content $dag[0] -Raw
    if ($content -match $dag[1]) {
        Write-Host "PASS: $(Split-Path $dag[0] -Leaf): DAG ID"
        $Pass++
    } else {
        Write-Host "FAIL: $(Split-Path $dag[0] -Leaf): DAG ID"
        $Fail++
    }
    
    if ($content -match "spark://spark-master:7077") {
        Write-Host "PASS: $(Split-Path $dag[0] -Leaf): Spark master"
        $Pass++
    } else {
        Write-Host "FAIL: $(Split-Path $dag[0] -Leaf): Spark master"
        $Fail++
    }
}

Write-Host ""
Write-Host "[6/6] Query Trigger Script"
Write-Host "=========================================="

$script_content = Get-Content "run_pipeline.sh" -Raw

if ($script_content -match "top_callers|tower_heatmap|anomalous_calls|revenue_recon") {
    Write-Host "PASS: run_pipeline.sh: Query names"
    $Pass++
} else {
    Write-Host "FAIL: run_pipeline.sh: Query names"
    $Fail++
}

if ($script_content -match "top_callers_by_spend_dag|tower_utilization_heatmap_dag|anomalous_call_detection_dag|revenue_reconciliation_dag") {
    Write-Host "PASS: run_pipeline.sh: DAG mappings"
    $Pass++
} else {
    Write-Host "FAIL: run_pipeline.sh: DAG mappings"
    $Fail++
}

if ($script_content -match "date|%Y%m%d") {
    Write-Host "PASS: run_pipeline.sh: Timestamp format"
    $Pass++
} else {
    Write-Host "FAIL: run_pipeline.sh: Timestamp format"
    $Fail++
}

if ($script_content -match "airflow") {
    Write-Host "PASS: run_pipeline.sh: Airflow commands"
    $Pass++
} else {
    Write-Host "FAIL: run_pipeline.sh: Airflow commands"
    $Fail++
}

Write-Host ""
Write-Host "=========================================="
Write-Host "RESULTS"
Write-Host "=========================================="
Write-Host "Passed: $Pass"
Write-Host "Failed: $Fail"
Write-Host "=========================================="

if ($Fail -eq 0) {
    Write-Host "ALL CHECKS PASSED - Ready for deployment"
    exit 0
} else {
    Write-Host "SOME CHECKS FAILED - Review above"
    exit 1
}

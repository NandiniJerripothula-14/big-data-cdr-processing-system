param(
    [switch]$SkipBuild,
    [int]$DockerReadyTimeoutSec = 180,
    [int]$CommandTimeoutSec = 60
)

$ErrorActionPreference = 'Stop'

$repo = 'C:\Users\jerri\big-data-cdr-processing-system'
Set-Location $repo

$runStamp = (Get-Date).ToUniversalTime().ToString('yyyyMMdd_HHmmss')
$artifactDir = Join-Path $repo ("output\automation_logs\$runStamp")
New-Item -ItemType Directory -Path $artifactDir -Force | Out-Null
$runLog = Join-Path $artifactDir 'run.log'

function Write-Log {
    param(
        [string]$Message,
        [string]$Level = 'INFO'
    )
    $line = "[{0}] [{1}] {2}" -f (Get-Date -Format o), $Level, $Message
    Add-Content -Path $runLog -Value $line
    if ($Level -eq 'ERROR') {
        Write-Host $line -ForegroundColor Red
    } elseif ($Level -eq 'WARN') {
        Write-Host $line -ForegroundColor Yellow
    } else {
        Write-Host $line
    }
}

function Invoke-ExternalTimeout {
    param(
        [string]$Command,
        [int]$TimeoutSec = 60,
        [switch]$IgnoreExitCode
    )

    $psi = New-Object System.Diagnostics.ProcessStartInfo
    $psi.FileName = 'powershell.exe'
    $psi.Arguments = "-NoProfile -Command $Command"
    $psi.RedirectStandardOutput = $true
    $psi.RedirectStandardError = $true
    $psi.UseShellExecute = $false
    $psi.CreateNoWindow = $true

    $proc = New-Object System.Diagnostics.Process
    $proc.StartInfo = $psi
    [void]$proc.Start()

    $finished = $proc.WaitForExit($TimeoutSec * 1000)
    if (-not $finished) {
        try { $proc.Kill() } catch {}
        throw "Timed out after ${TimeoutSec}s: $Command"
    }

    $stdout = $proc.StandardOutput.ReadToEnd().Trim()
    $stderr = $proc.StandardError.ReadToEnd().Trim()
    $exitCode = $proc.ExitCode

    if ($stdout) { Write-Log "stdout($Command): $stdout" }
    if ($stderr) { Write-Log "stderr($Command): $stderr" 'WARN' }

    if (-not $IgnoreExitCode -and $exitCode -ne 0) {
        throw "Command failed (exit $exitCode): $Command"
    }

    return [PSCustomObject]@{
        ExitCode = $exitCode
        StdOut = $stdout
        StdErr = $stderr
    }
}

function Save-Diagnostics {
    Write-Log 'Collecting diagnostics snapshot' 'WARN'

    $diagCommands = @{
        'docker_version.txt' = 'docker version'
        'docker_context.txt' = 'docker context ls'
        'wsl_list.txt' = 'wsl -l -v'
        'compose_ps.txt' = 'docker compose ps'
        'docker_ps.txt' = 'docker ps -a'
        'docker_images.txt' = "docker images --format 'table {{.Repository}}`t{{.Tag}}`t{{.Size}}'"
        'compose_logs_tail.txt' = 'docker compose logs --tail 200'
    }

    foreach ($name in $diagCommands.Keys) {
        $outFile = Join-Path $artifactDir $name
        $cmd = $diagCommands[$name]
        try {
            $res = Invoke-ExternalTimeout -Command $cmd -TimeoutSec 30 -IgnoreExitCode
            @(
                "# COMMAND: $cmd"
                "# EXIT: $($res.ExitCode)"
                ''
                $res.StdOut
                ''
                '# STDERR'
                $res.StdErr
            ) | Set-Content -Path $outFile
        } catch {
            "Failed to capture '$cmd': $($_.Exception.Message)" | Set-Content -Path $outFile
        }
    }

    Write-Log "Diagnostics written to $artifactDir" 'WARN'
}

function Write-Step {
    param([string]$msg)
    Write-Host "`n==== $msg ====" -ForegroundColor Cyan
    Write-Log "STEP: $msg"
}

function Wait-Docker {
    param([int]$maxSeconds = 180)

    $attempt = 0
    $start = Get-Date
    $lastError = ''
    while (((Get-Date) - $start).TotalSeconds -lt $maxSeconds) {
        $attempt++
        try {
            $res = Invoke-ExternalTimeout -Command 'docker version' -TimeoutSec ([Math]::Max($CommandTimeoutSec, 10)) -IgnoreExitCode
            if ($res.ExitCode -eq 0) {
                Write-Log "Docker became ready on attempt $attempt"
                return $true
            }
            $lastError = $res.StdErr
        } catch {
            $lastError = $_.Exception.Message
        }
        Start-Sleep -Seconds 5
    }
    Write-Log "Docker not ready within ${maxSeconds}s. Last error: $lastError" 'ERROR'
    return $false
}

function Wait-ServiceHealthy {
    param(
        [string]$service,
        [int]$maxSeconds = 600
    )

    $start = Get-Date
    while (((Get-Date) - $start).TotalSeconds -lt $maxSeconds) {
        $result = Invoke-ExternalTimeout -Command "docker inspect $service --format '{{json .State.Health}}'" -TimeoutSec ([Math]::Max($CommandTimeoutSec, 10)) -IgnoreExitCode
        $json = $result.StdOut
        if ($result.ExitCode -eq 0 -and $json -and $json -ne '<nil>') {
            if ($json -match '"Status":"healthy"') {
                return $true
            }
        }
        Start-Sleep -Seconds 5
    }
    return $false
}

function Start-AndWaitDag {
    param(
        [string]$logicalQuery,
        [string]$dagId,
        [int]$maxSeconds = 900
    )

    $runId = (Get-Date).ToUniversalTime().ToString('yyyyMMdd_HHmmss')

    Write-Host "Triggering $dagId with run_id=$runId" -ForegroundColor Yellow
    $trigger = Invoke-ExternalTimeout -Command "docker compose exec -T airflow airflow dags trigger -r $runId $dagId" -TimeoutSec ([Math]::Max($CommandTimeoutSec * 2, 60)) -IgnoreExitCode
    if ($trigger.ExitCode -ne 0) {
        throw "Failed to trigger DAG $dagId"
    }

    $start = Get-Date
    while (((Get-Date) - $start).TotalSeconds -lt $maxSeconds) {
        $stateRes = Invoke-ExternalTimeout -Command "docker compose exec -T airflow airflow dags state $dagId $runId" -TimeoutSec ([Math]::Max($CommandTimeoutSec * 2, 60)) -IgnoreExitCode
        if ($stateRes.ExitCode -eq 0) {
            $state = $stateRes.StdOut.Trim().ToLower()
            if ($state -eq 'success') {
                Write-Host "DAG $dagId completed successfully" -ForegroundColor Green
                return $runId
            }
            if ($state -eq 'failed') {
                throw "DAG $dagId failed for run_id=$runId"
            }
        }
        Start-Sleep -Seconds 10
    }

    throw "Timed out waiting for DAG $dagId run_id=$runId"
}

function Test-RunOutput {
    param(
        [string]$outputDir,
        [string]$runId
    )

    $full = Join-Path $outputDir $runId
    if (-not (Test-Path $full)) {
        throw "Output run directory missing: $full"
    }

    $manifest = Join-Path $full '_MANIFEST.json'
    if (-not (Test-Path $manifest)) {
        throw "Manifest missing: $manifest"
    }

    $json = Get-Content $manifest -Raw | ConvertFrom-Json
    if ($json.status -ne 'SUCCESS') {
        throw "Manifest status not SUCCESS in $manifest"
    }

    Write-Host "Verified output and manifest: $full" -ForegroundColor Green
}

try {
    Write-Step 'Check Docker readiness'
    if (-not (Wait-Docker -maxSeconds $DockerReadyTimeoutSec)) {
        throw 'Docker daemon is not ready. Start Docker Desktop and retry.'
    }

    Write-Step 'Build Airflow image (controlled)'
    if (-not $SkipBuild) {
        [void](Invoke-ExternalTimeout -Command 'docker compose build airflow' -TimeoutSec 2400)
    } else {
        Write-Host 'Skipping image build as requested.' -ForegroundColor Yellow
        Write-Log 'Skipping image build as requested' 'WARN'
    }

    Write-Step 'Start stack without rebuild'
    [void](Invoke-ExternalTimeout -Command 'docker compose up -d data-generator airflow' -TimeoutSec 900)

    Write-Step 'Wait for critical health checks'
    $critical = @('data-generator', 'airflow')
    foreach ($s in $critical) {
        if (-not (Wait-ServiceHealthy -service $s -maxSeconds 600)) {
            throw "Service did not become healthy: $s"
        }
        Write-Host "Healthy: $s" -ForegroundColor Green
    }

    Write-Step 'Run all four logical queries via Airflow DAGs'
    $runMap = @{}
    $runMap['top_callers'] = Start-AndWaitDag -logicalQuery 'top_callers' -dagId 'top_callers_by_spend_dag'
    $runMap['tower_heatmap'] = Start-AndWaitDag -logicalQuery 'tower_heatmap' -dagId 'tower_utilization_heatmap_dag'
    $runMap['anomalous_calls'] = Start-AndWaitDag -logicalQuery 'anomalous_calls' -dagId 'anomalous_call_detection_dag'
    $runMap['revenue_recon'] = Start-AndWaitDag -logicalQuery 'revenue_recon' -dagId 'revenue_reconciliation_dag'

    Write-Step 'Verify output directories and manifests'
    Test-RunOutput -outputDir (Join-Path $repo 'output\top_callers_by_spend') -runId $runMap['top_callers']
    Test-RunOutput -outputDir (Join-Path $repo 'output\tower_utilization_heatmap') -runId $runMap['tower_heatmap']
    Test-RunOutput -outputDir (Join-Path $repo 'output\anomalous_call_detection') -runId $runMap['anomalous_calls']
    Test-RunOutput -outputDir (Join-Path $repo 'output\revenue_reconciliation') -runId $runMap['revenue_recon']

    Write-Step 'Done'
    Write-Host 'All queries completed and outputs verified.' -ForegroundColor Green
    Write-Log 'All queries completed and outputs verified.'
    $runMap.GetEnumerator() | Sort-Object Name | ForEach-Object {
        Write-Host ("{0} -> {1}" -f $_.Name, $_.Value)
        Write-Log ("{0} -> {1}" -f $_.Name, $_.Value)
    }
} catch {
    Write-Log $_.Exception.Message 'ERROR'
    Save-Diagnostics
    throw
}

$ErrorActionPreference = 'Continue'
$log = 'C:\Users\jerri\big-data-cdr-processing-system\deploy_elevated.log'

"[$(Get-Date -Format o)] Starting elevated repair+deploy" | Out-File -FilePath $log -Append -Encoding utf8

# Stop Docker desktop processes if any
Get-Process -Name 'Docker Desktop','com.docker.backend','com.docker.proxy','vpnkit' -ErrorAction SilentlyContinue |
    Stop-Process -Force -ErrorAction SilentlyContinue
"[$(Get-Date -Format o)] Stopped Docker desktop processes" | Out-File -FilePath $log -Append -Encoding utf8

# Restart service
try {
    Restart-Service com.docker.service -ErrorAction Stop
    "[$(Get-Date -Format o)] Restarted com.docker.service" | Out-File -FilePath $log -Append -Encoding utf8
} catch {
    try {
        Start-Service com.docker.service -ErrorAction Stop
        "[$(Get-Date -Format o)] Started com.docker.service" | Out-File -FilePath $log -Append -Encoding utf8
    } catch {
        "[$(Get-Date -Format o)] Service start failed: $($_.Exception.Message)" | Out-File -FilePath $log -Append -Encoding utf8
    }
}

# Start Docker Desktop UI/backend
$desktopExe = 'C:\Program Files\Docker\Docker\Docker Desktop.exe'
if (Test-Path $desktopExe) {
    Start-Process -FilePath $desktopExe
    "[$(Get-Date -Format o)] Launched Docker Desktop" | Out-File -FilePath $log -Append -Encoding utf8
} else {
    "[$(Get-Date -Format o)] Docker Desktop exe not found" | Out-File -FilePath $log -Append -Encoding utf8
}

# Wait for engine readiness
$ready = $false
for ($i = 1; $i -le 18; $i++) {
    $null = docker info 2>$null
    if ($LASTEXITCODE -eq 0) {
        $ready = $true
        "[$(Get-Date -Format o)] Docker engine ready after $($i*5)s" | Out-File -FilePath $log -Append -Encoding utf8
        break
    }
    Start-Sleep -Seconds 5
}

if (-not $ready) {
    "[$(Get-Date -Format o)] Docker engine NOT ready after wait" | Out-File -FilePath $log -Append -Encoding utf8
    exit 1
}

Set-Location 'C:\Users\jerri\big-data-cdr-processing-system'
"[$(Get-Date -Format o)] Running docker compose up --build -d" | Out-File -FilePath $log -Append -Encoding utf8
docker compose up --build -d 2>&1 | Out-File -FilePath $log -Append -Encoding utf8
"[$(Get-Date -Format o)] docker compose up exit code: $LASTEXITCODE" | Out-File -FilePath $log -Append -Encoding utf8

"[$(Get-Date -Format o)] Running docker compose ps" | Out-File -FilePath $log -Append -Encoding utf8
docker compose ps 2>&1 | Out-File -FilePath $log -Append -Encoding utf8
"[$(Get-Date -Format o)] repair+deploy script finished" | Out-File -FilePath $log -Append -Encoding utf8

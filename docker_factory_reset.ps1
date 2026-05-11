$ErrorActionPreference = 'Continue'
$log = 'C:\Users\jerri\big-data-cdr-processing-system\docker_factory_reset.log'

"[$(Get-Date -Format o)] Starting Docker factory-style reset" | Out-File -FilePath $log -Encoding utf8

# Stop Docker Desktop processes
Get-Process -Name 'Docker Desktop','com.docker.backend','com.docker.proxy','vpnkit','docker' -ErrorAction SilentlyContinue |
  Stop-Process -Force -ErrorAction SilentlyContinue
"[$(Get-Date -Format o)] Stopped Docker processes" | Out-File -FilePath $log -Append -Encoding utf8

# Stop service if present
try {
  Stop-Service com.docker.service -Force -ErrorAction SilentlyContinue
  "[$(Get-Date -Format o)] Stopped com.docker.service" | Out-File -FilePath $log -Append -Encoding utf8
} catch {}

# WSL reset
wsl --shutdown 2>&1 | Out-File -FilePath $log -Append -Encoding utf8
"[$(Get-Date -Format o)] WSL shutdown complete" | Out-File -FilePath $log -Append -Encoding utf8

# Remove Docker Desktop distros if they exist
wsl --unregister docker-desktop 2>&1 | Out-File -FilePath $log -Append -Encoding utf8
wsl --unregister docker-desktop-data 2>&1 | Out-File -FilePath $log -Append -Encoding utf8
"[$(Get-Date -Format o)] Unregister attempts complete" | Out-File -FilePath $log -Append -Encoding utf8

# Purge Docker Desktop state directories
$paths = @(
  "$env:LOCALAPPDATA\Docker",
  "$env:APPDATA\Docker",
  "C:\ProgramData\DockerDesktop",
  "C:\ProgramData\Docker"
)

foreach ($p in $paths) {
  try {
    if (Test-Path $p) {
      Remove-Item -Path $p -Recurse -Force -ErrorAction Stop
      "[$(Get-Date -Format o)] Removed: $p" | Out-File -FilePath $log -Append -Encoding utf8
    } else {
      "[$(Get-Date -Format o)] Not found: $p" | Out-File -FilePath $log -Append -Encoding utf8
    }
  } catch {
    "[$(Get-Date -Format o)] Failed to remove $p :: $($_.Exception.Message)" | Out-File -FilePath $log -Append -Encoding utf8
  }
}

# Relaunch Docker Desktop
$desktopExe = 'C:\Program Files\Docker\Docker\Docker Desktop.exe'
if (Test-Path $desktopExe) {
  Start-Process -FilePath $desktopExe
  "[$(Get-Date -Format o)] Docker Desktop launched" | Out-File -FilePath $log -Append -Encoding utf8
} else {
  "[$(Get-Date -Format o)] Docker Desktop executable not found" | Out-File -FilePath $log -Append -Encoding utf8
  exit 1
}

# Wait for daemon readiness
$ready = $false
for ($i = 1; $i -le 24; $i++) {
  docker version 2>&1 | Out-File -FilePath $log -Append -Encoding utf8
  if ($LASTEXITCODE -eq 0) {
    $ready = $true
    "[$(Get-Date -Format o)] Docker engine ready after $($i*5)s" | Out-File -FilePath $log -Append -Encoding utf8
    break
  }
  Start-Sleep -Seconds 5
}

if (-not $ready) {
  "[$(Get-Date -Format o)] Docker engine not ready after wait" | Out-File -FilePath $log -Append -Encoding utf8
  exit 1
}

# Retry deployment
Set-Location 'C:\Users\jerri\big-data-cdr-processing-system'
docker compose up --build -d 2>&1 | Out-File -FilePath $log -Append -Encoding utf8
"[$(Get-Date -Format o)] docker compose up exit code: $LASTEXITCODE" | Out-File -FilePath $log -Append -Encoding utf8

docker compose ps 2>&1 | Out-File -FilePath $log -Append -Encoding utf8
"[$(Get-Date -Format o)] Reset+deploy complete" | Out-File -FilePath $log -Append -Encoding utf8

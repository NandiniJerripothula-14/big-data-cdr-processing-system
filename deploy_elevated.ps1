$ErrorActionPreference = 'Continue'
$log = 'C:\Users\jerri\big-data-cdr-processing-system\deploy_elevated.log'

"[$(Get-Date -Format o)] Starting elevated deployment" | Out-File -FilePath $log -Encoding utf8

try {
    Start-Service com.docker.service -ErrorAction Stop
    "[$(Get-Date -Format o)] Docker service started" | Out-File -FilePath $log -Append -Encoding utf8
} catch {
    "[$(Get-Date -Format o)] Failed to start Docker service: $($_.Exception.Message)" | Out-File -FilePath $log -Append -Encoding utf8
}

Set-Location 'C:\Users\jerri\big-data-cdr-processing-system'
"[$(Get-Date -Format o)] Running docker compose up" | Out-File -FilePath $log -Append -Encoding utf8

docker compose up --build -d 2>&1 | Out-File -FilePath $log -Append -Encoding utf8
"[$(Get-Date -Format o)] docker compose up completed with code $LASTEXITCODE" | Out-File -FilePath $log -Append -Encoding utf8

"[$(Get-Date -Format o)] docker compose ps" | Out-File -FilePath $log -Append -Encoding utf8
docker compose ps 2>&1 | Out-File -FilePath $log -Append -Encoding utf8
"[$(Get-Date -Format o)] Script finished" | Out-File -FilePath $log -Append -Encoding utf8

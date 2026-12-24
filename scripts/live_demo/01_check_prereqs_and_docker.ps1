# Prerequisites & Docker/Services Health Check (Read-Only, Non-Destructive)
$ErrorActionPreference = "Stop"

$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
Set-Location $ProjectRoot

$EnvFile = if (Test-Path ".env") { ".env" } else { ".env.example" }
Write-Host "=== [1/4] Environment & Disk Check ===" -ForegroundColor Cyan
Write-Host "Project root : $ProjectRoot"
Write-Host "Compose env  : $EnvFile (secrets not printed)"

$VenvPython = Join-Path $ProjectRoot ".venv\Scripts\python.exe"
if (-not (Test-Path $VenvPython)) {
    Write-Error "Missing Python virtual environment at $VenvPython"
    exit 1
}

& $VenvPython -c "import shutil; du = shutil.disk_usage('.'); print(f'Disk free: {du.free/1e9:.2f} GB / {du.total/1e9:.2f} GB')"
if ($LASTEXITCODE -ne 0) { exit 1 }

Write-Host "`n=== [2/4] Docker & Compose Status ===" -ForegroundColor Cyan
docker version --format "Docker Client={{.Client.Version}} | Server={{.Server.Version}}"
if ($LASTEXITCODE -ne 0) {
    Write-Error "Docker Desktop is not running or unreachable."
    exit 1
}

docker compose --env-file $EnvFile ps
if ($LASTEXITCODE -ne 0) { exit 1 }

$RunningServices = docker compose --env-file $EnvFile ps --services --filter "status=running"
foreach ($svc in @("kafka", "postgres", "connect")) {
    if ($RunningServices -notcontains $svc) {
        Write-Error "Expected service '$svc' is not running. Start with: docker compose --env-file $EnvFile up -d"
        exit 1
    }
}

Write-Host "`n=== [3/4] Host Ports Connectivity (127.0.0.1) ===" -ForegroundColor Cyan
& $VenvPython -c "
import socket
for name, port in [('Kafka', 19092), ('Postgres', 15432), ('Connect', 18083)]:
    s = socket.create_connection(('127.0.0.1', port), timeout=3)
    s.close()
    print(f'{name} port {port}: REACHABLE')
"
if ($LASTEXITCODE -ne 0) { exit 1 }

Write-Host "`n=== [4/4] Kafka Connect REST API ===" -ForegroundColor Cyan
$RootInfo = Invoke-RestMethod -Uri "http://127.0.0.1:18083/" -TimeoutSec 5
$Connectors = Invoke-RestMethod -Uri "http://127.0.0.1:18083/connectors" -TimeoutSec 5
$Plugins = Invoke-RestMethod -Uri "http://127.0.0.1:18083/connector-plugins" -TimeoutSec 5
$PgPlugin = $Plugins | Where-Object { $_.'class' -eq 'io.debezium.connector.postgresql.PostgresConnector' }

Write-Host "Connect version    : $($RootInfo.version) (cluster $($RootInfo.kafka_cluster_id))"
Write-Host "Active connectors  : $(@($Connectors).Count)"
if ($PgPlugin) {
    Write-Host "Postgres plugin    : $($PgPlugin.'class') v$($PgPlugin.version)"
} else {
    Write-Warning "PostgresConnector plugin not found!"
}

Write-Host "`n[PASS] All Sprint 1 prerequisites and services are healthy." -ForegroundColor Green
exit 0

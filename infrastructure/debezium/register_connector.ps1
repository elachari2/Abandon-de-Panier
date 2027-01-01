# Register and verify the Debezium PostgreSQL CDC connector for `public.products` (B2 -> Hardened B11 / ACT-A01)
# Strictly uses the least-privilege replication role `PG_DEBEZIUM_USER` (never superuser `POSTGRES_USER`)
# and `publication.autocreate.mode=disabled` so Debezium never attempts DDL on `debezium_products_pub`.
$ErrorActionPreference = "Stop"

$EnvFile = ".env"
if (-not (Test-Path $EnvFile)) {
    throw "Missing untracked .env file. Refusing to register Debezium connector with example placeholders."
}

$EnvMap = @{}
Get-Content $EnvFile | ForEach-Object {
    if ($_ -match '^\s*([^#][^=]+)=(.*)$') {
        $EnvMap[$matches[1].Trim()] = $matches[2].Trim()
    }
}

$DebUser = $EnvMap["PG_DEBEZIUM_USER"]
$DebPass = $EnvMap["PG_DEBEZIUM_PASSWORD"]
$PgDb    = if ($EnvMap["POSTGRES_DB"]) { $EnvMap["POSTGRES_DB"] } else { "ecommerce" }

if ([string]::IsNullOrWhiteSpace($DebUser) -or [string]::IsNullOrWhiteSpace($DebPass)) {
    throw "Missing PG_DEBEZIUM_USER or PG_DEBEZIUM_PASSWORD in .env."
}
if ($DebUser -eq $EnvMap["POSTGRES_USER"] -or $DebUser -eq "ecommerce" -or $DebUser -eq "postgres") {
    throw "Refusing to configure Debezium with superuser '$DebUser'. Use least-privilege role 'debezium_cdc'."
}
if ($DebPass -match '^change-me') {
    throw "Refusing to use placeholder PG_DEBEZIUM_PASSWORD."
}

$ConnectPort = if ($EnvMap["CONNECT_PORT"]) { $EnvMap["CONNECT_PORT"] } else { "18083" }
$BaseUrl = "http://127.0.0.1:$ConnectPort"
$ConnectorName = "postgres-products-cdc"

$Template = Get-Content "infrastructure\debezium\postgres-products-connector.json" -Raw
$Payload = $Template.Replace('${PG_DEBEZIUM_USER}', $DebUser).Replace('${PG_DEBEZIUM_PASSWORD}', $DebPass).Replace('${POSTGRES_DB}', $PgDb)

$Existing = Invoke-RestMethod -Uri "$BaseUrl/connectors" -Method Get
if ($Existing -contains $ConnectorName) {
    Write-Host "Connector '$ConnectorName' already registered. Updating config with least-privilege role '$DebUser'..." -ForegroundColor Yellow
    $CfgObj = ($Payload | ConvertFrom-Json).config | ConvertTo-Json -Depth 10
    Invoke-RestMethod -Uri "$BaseUrl/connectors/$ConnectorName/config" -Method Put -ContentType "application/json" -Body $CfgObj | Out-Null
} else {
    Write-Host "Registering connector '$ConnectorName' with least-privilege role '$DebUser'..." -ForegroundColor Cyan
    Invoke-RestMethod -Uri "$BaseUrl/connectors" -Method Post -ContentType "application/json" -Body $Payload | Out-Null
}

Start-Sleep -Seconds 3
$Status = Invoke-RestMethod -Uri "$BaseUrl/connectors/$ConnectorName/status" -Method Get
Write-Host ($Status | ConvertTo-Json -Depth 5)

if ($Status.connector.state -ne "RUNNING" -or $Status.tasks[0].state -ne "RUNNING") {
    throw "Connector '$ConnectorName' is not RUNNING!"
}
Write-Host "`nDebezium connector '$ConnectorName' is RUNNING (role=$DebUser, publication.autocreate.mode=disabled)." -ForegroundColor Green

# Register and verify the Debezium PostgreSQL CDC connector for `public.products` (B2)
$ErrorActionPreference = "Stop"

$EnvFile = if (Test-Path ".env") { ".env" } else { ".env.example" }
$EnvMap = @{}
Get-Content $EnvFile | ForEach-Object {
    if ($_ -match '^\s*([^#][^=]+)=(.*)$') {
        $EnvMap[$matches[1].Trim()] = $matches[2].Trim()
    }
}

$ConnectPort = if ($EnvMap["CONNECT_PORT"]) { $EnvMap["CONNECT_PORT"] } else { "18083" }
$BaseUrl = "http://localhost:$ConnectPort"
$ConnectorName = "postgres-products-cdc"

$Template = Get-Content "infrastructure\debezium\postgres-products-connector.json" -Raw
$Payload = $Template.Replace('${POSTGRES_USER}', $EnvMap["POSTGRES_USER"]).Replace('${POSTGRES_PASSWORD}', $EnvMap["POSTGRES_PASSWORD"]).Replace('${POSTGRES_DB}', $EnvMap["POSTGRES_DB"])

$Existing = Invoke-RestMethod -Uri "$BaseUrl/connectors" -Method Get
if ($Existing -contains $ConnectorName) {
    Write-Host "Connector '$ConnectorName' already registered. Updating config..." -ForegroundColor Yellow
    $CfgObj = ($Payload | ConvertFrom-Json).config | ConvertTo-Json -Depth 10
    Invoke-RestMethod -Uri "$BaseUrl/connectors/$ConnectorName/config" -Method Put -ContentType "application/json" -Body $CfgObj | Out-Null
} else {
    Write-Host "Registering connector '$ConnectorName'..." -ForegroundColor Cyan
    Invoke-RestMethod -Uri "$BaseUrl/connectors" -Method Post -ContentType "application/json" -Body $Payload | Out-Null
}

Start-Sleep -Seconds 3
$Status = Invoke-RestMethod -Uri "$BaseUrl/connectors/$ConnectorName/status" -Method Get
Write-Host ($Status | ConvertTo-Json -Depth 5)

if ($Status.connector.state -ne "RUNNING" -or $Status.tasks[0].state -ne "RUNNING") {
    throw "Connector '$ConnectorName' is not RUNNING!"
}
Write-Host "`nDebezium connector '$ConnectorName' is RUNNING." -ForegroundColor Green

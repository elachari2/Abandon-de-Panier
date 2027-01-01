# Reusable CDC verification script for Ticket B2 (non-destructive)
param(
    [switch]$RunCrudTest
)
$ErrorActionPreference = "Stop"

$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
Set-Location $ProjectRoot
$ConnectorName = "postgres-products-cdc"
$ConnectUrl = "http://127.0.0.1:18083"

Write-Host "=== [1/4] Kafka Connect & Connector Status ===" -ForegroundColor Cyan
$Status = Invoke-RestMethod "$ConnectUrl/connectors/$ConnectorName/status"
Write-Host ($Status | ConvertTo-Json -Depth 4)
if ($Status.connector.state -ne "RUNNING" -or $Status.tasks[0].state -ne "RUNNING") {
    throw "Connector '$ConnectorName' is not RUNNING!"
}

Write-Host "`n=== [2/4] PostgreSQL WAL, Publication & Replication Slot ===" -ForegroundColor Cyan
docker compose exec -T postgres psql -U ecommerce -d ecommerce -v ON_ERROR_STOP=1 `
    -c "SHOW wal_level;" `
    -c "SELECT pubname, schemaname, tablename FROM pg_publication_tables WHERE pubname = 'debezium_products_pub';" `
    -c "SELECT slot_name, plugin, slot_type, active, restart_lsn FROM pg_replication_slots WHERE slot_name = 'debezium_products_slot';"
if ($LASTEXITCODE -ne 0) { exit 1 }

Write-Host "`n=== [3/4] Kafka CDC Topic Offset ===" -ForegroundColor Cyan
docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic cdc.public.products
if ($LASTEXITCODE -ne 0) { exit 1 }

if ($RunCrudTest) {
    $TestId = 999000000 + (Get-Random -Minimum 100 -Maximum 99999)
    Write-Host "`n=== [4/4] Live CRUD Capture Test (product_id=$TestId) ===" -ForegroundColor Cyan
    try {
        docker compose exec -T postgres psql -U ecommerce -d ecommerce -v ON_ERROR_STOP=1 -c "INSERT INTO products (product_id, category_id, category_code, brand, price, currency) VALUES ($TestId, 2053013555631882655, 'electronics.smartphone', 'b2-verify', 99.90, 'EUR');"
        Start-Sleep -Seconds 2
        docker compose exec -T postgres psql -U ecommerce -d ecommerce -v ON_ERROR_STOP=1 -c "UPDATE products SET price = 119.90 WHERE product_id = $TestId;"
        Start-Sleep -Seconds 2
    } finally {
        docker compose exec -T postgres psql -U ecommerce -d ecommerce -c "DELETE FROM products WHERE product_id = $TestId;" | Out-Null
    }
    Start-Sleep -Seconds 2
    docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic cdc.public.products
} else {
    Write-Host "`n=== [4/4] Skipped CRUD mutation (pass -RunCrudTest to execute) ===" -ForegroundColor Yellow
}

Write-Host "`n[PASS] B2 CDC verification succeeded." -ForegroundColor Green
exit 0

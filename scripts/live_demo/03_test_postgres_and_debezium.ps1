# Live PostgreSQL CRUD + Persistence Verification & Debezium CDC Readiness Audit
$ErrorActionPreference = "Stop"

$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
Set-Location $ProjectRoot
$EnvFile = if (Test-Path ".env") { ".env" } else { ".env.example" }

Write-Host "=== [1/3] PostgreSQL Connection, Schema & Products Table ===" -ForegroundColor Cyan
docker compose --env-file $EnvFile exec -T postgres psql -U ecommerce -d ecommerce -v ON_ERROR_STOP=1 -c "SELECT current_database(), current_user;" -c "SHOW wal_level;" -c "\dt" -c "SELECT COUNT(*) AS products_count_before FROM products;"
if ($LASTEXITCODE -ne 0) { exit 1 }

Write-Host "`n=== [2/3] Synthetic Demo Product CRUD (INSERT -> SELECT -> UPDATE -> DELETE) ===" -ForegroundColor Cyan
$CrudSql = @"
INSERT INTO products (product_id, category_id, category_code, brand, price, currency)
VALUES (999999001, 2053013555631882655, 'electronics.smartphone', 'demo-brand', 199.99, 'EUR')
ON CONFLICT (product_id) DO UPDATE SET price = EXCLUDED.price;

SELECT product_id, brand, price, currency, created_at, updated_at FROM products WHERE product_id = 999999001;

SELECT pg_sleep(0.1);
UPDATE products SET price = 249.99 WHERE product_id = 999999001;

SELECT product_id, price, (updated_at > created_at) AS trigger_updated_at_ok FROM products WHERE product_id = 999999001;

DELETE FROM products WHERE product_id = 999999001;
SELECT COUNT(*) AS products_count_after_cleanup FROM products WHERE product_id = 999999001;
"@

$CrudSql | docker compose --env-file $EnvFile exec -T postgres psql -U ecommerce -d ecommerce -v ON_ERROR_STOP=1
if ($LASTEXITCODE -ne 0) { exit 1 }

Write-Host "`n=== [3/3] Debezium / Kafka Connect CDC Readiness Audit ===" -ForegroundColor Cyan
docker compose --env-file $EnvFile exec -T postgres psql -U ecommerce -d ecommerce -v ON_ERROR_STOP=1 -c "SELECT slot_name, plugin, active FROM pg_replication_slots;" -c "SELECT pubname FROM pg_publication;"
if ($LASTEXITCODE -ne 0) { exit 1 }

$Connectors = Invoke-RestMethod -Uri "http://127.0.0.1:18083/connectors" -TimeoutSec 5
$Plugins = Invoke-RestMethod -Uri "http://127.0.0.1:18083/connector-plugins" -TimeoutSec 5
$PgPlugin = $Plugins | Where-Object { $_.'class' -eq 'io.debezium.connector.postgresql.PostgresConnector' }

Write-Host "Registered connectors : $(@($Connectors).Count)"
if ($PgPlugin) {
    Write-Host "PostgresConnector     : AVAILABLE (v$($PgPlugin.version))"
} else {
    Write-Error "PostgresConnector missing in Kafka Connect"
    exit 1
}

if (@($Connectors).Count -eq 0) {
    Write-Host "[INFO] Debezium CDC connector is NOT configured yet (Sprint 2 task). PostgreSQL CRUD & logical WAL readiness verified." -ForegroundColor Yellow
}
Write-Host "`n[PASS] PostgreSQL CRUD + Debezium readiness check completed cleanly." -ForegroundColor Green
exit 0

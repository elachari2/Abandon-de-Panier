# Master Live Demo Runner (Non-Destructive)
$ErrorActionPreference = "Stop"

$Steps = @(
    @{ Name = "01 Prerequisites & Docker"; Script = "01_check_prereqs_and_docker.ps1" },
    @{ Name = "02 Kafka Live Producer/Consumer"; Script = "02_test_kafka_live.ps1" },
    @{ Name = "03 PostgreSQL CRUD & Debezium Audit"; Script = "03_test_postgres_and_debezium.ps1" },
    @{ Name = "04 Analytics Quality, Features & Pytest"; Script = "04_test_analytics_live.ps1" }
)

foreach ($step in $Steps) {
    Write-Host "`n============================================================" -ForegroundColor Magenta
    Write-Host "RUNNING: $($step.Name)" -ForegroundColor Magenta
    Write-Host "============================================================" -ForegroundColor Magenta
    & (Join-Path $PSScriptRoot $step.Script)
    if ($LASTEXITCODE -ne 0) {
        Write-Error "Step '$($step.Name)' failed with exit code $LASTEXITCODE"
        exit $LASTEXITCODE
    }
}

Write-Host "`n[ALL LIVE DEMO CHECKS PASSED]" -ForegroundColor Green
exit 0

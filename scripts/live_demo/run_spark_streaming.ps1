# Live demonstration script for Spark Structured Streaming (Ticket B3)
# Uses the official Spark 3.5.3 Linux container (`docker-compose.spark.yml`)
# for genuine POSIX persistent checkpoints against the existing Kafka broker.
param(
    [ValidateSet("events", "cdc", "both")]
    [string]$Stream = "both",
    [ValidateSet("microbatch", "continuous")]
    [string]$Mode = "microbatch",
    [int]$MaxOffsets = 1000,
    [int]$TimeoutSec = 20,
    [switch]$PublishDlq
)
$ErrorActionPreference = "Stop"

$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
Set-Location $ProjectRoot
$DockerExe = if (Get-Command docker -ErrorAction SilentlyContinue) { "docker" } else { "C:\Users\LAPTOP\AppData\Local\Programs\DockerDesktop\resources\bin\docker.exe" }

Write-Host "=== [1/4] Checking Kafka broker and required topics ===" -ForegroundColor Cyan
$Topics = & $DockerExe compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
foreach ($t in @("ecommerce.raw.events", "cdc.public.products")) {
    if ($Topics -notcontains $t) {
        throw "Required Kafka topic '$t' not found!"
    }
    Write-Host "  [OK] Topic '$t' present" -ForegroundColor Green
}

Write-Host "`n=== [2/4] Ensuring Spark 3.5.3 container is running ===" -ForegroundColor Cyan
& $DockerExe compose -f docker-compose.spark.yml up -d
if ($LASTEXITCODE -ne 0) { exit 1 }

Write-Host "`n=== [3/4] Running Spark Structured Streaming (stream=$Stream mode=$Mode) ===" -ForegroundColor Cyan
$ArgsList = @("-m", "streaming.spark", "--stream", $Stream, "--mode", $Mode, "--max-offsets-per-trigger", "$MaxOffsets")
if ($Mode -eq "continuous") { $ArgsList += @("--timeout-sec", "$TimeoutSec") }
if ($PublishDlq) { $ArgsList += "--publish-dlq" }

& $DockerExe exec panier-abandon-spark-b3 python3 @ArgsList
if ($LASTEXITCODE -ne 0) { exit 1 }

Write-Host "`n=== [4/4] Persistent Checkpoints Status ===" -ForegroundColor Cyan
& $DockerExe exec panier-abandon-spark-b3 ls -la /opt/project/checkpoints/spark/raw_events/offsets /opt/project/checkpoints/spark/products_cdc/offsets 2>$null
Write-Host "`n[PASS] Spark Structured Streaming demo completed cleanly." -ForegroundColor Green
exit 0

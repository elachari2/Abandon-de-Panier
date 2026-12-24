# Live Kafka Producer -> Topic -> Consumer Demo
$ErrorActionPreference = "Stop"
$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
Set-Location $ProjectRoot

$VenvPython = Join-Path $ProjectRoot ".venv\Scripts\python.exe"
& $VenvPython (Join-Path $PSScriptRoot "02_test_kafka_live.py")
exit $LASTEXITCODE

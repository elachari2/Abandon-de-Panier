# Live Analytics Data Quality & Feature Engineering Demo
$ErrorActionPreference = "Stop"
$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
Set-Location $ProjectRoot

$VenvPython = Join-Path $ProjectRoot ".venv\Scripts\python.exe"
& $VenvPython (Join-Path $PSScriptRoot "04_test_data_quality_and_features_live.py")
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Host "`n=== Running Sprint 1 Analytics Pytest Suite ===" -ForegroundColor Cyan
& $VenvPython -m pytest analytics/tests -v
exit $LASTEXITCODE

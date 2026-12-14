# Experiment Observability API (Port 8002 -> data/experiment_lakehouse.db)
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot
$env:DATA_PIPELINE_TEST_MODE = "0"
$env:DATA_PIPELINE_DB_PATH = "D:\Data_pipeline_failure\data\experiment_lakehouse.db"
Write-Host "Starting Experiment Observability API on http://127.0.0.1:8002 (DB: $env:DATA_PIPELINE_DB_PATH, TEST_MODE=$env:DATA_PIPELINE_TEST_MODE)"
& "D:\Data_pipeline_failure\.venv\Scripts\uvicorn.exe" backend.main:app --host 127.0.0.1 --port 8002

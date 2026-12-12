$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

if (-not (Test-Path "artifacts\nasa_logs.db")) {
    Write-Host "SQLite index not found. Building PySpark analytics index for available datasets..." -ForegroundColor Cyan
    python -u scripts\build_analytics.py
}

if (-not (Test-Path "frontend\dist\index.html")) {
    Write-Host "Building React frontend bundle..." -ForegroundColor Cyan
    Push-Location frontend
    npm install
    npm run build
    Pop-Location
}

Write-Host "Starting NASA Web Log Analysis UI at http://127.0.0.1:8000" -ForegroundColor Green
uvicorn backend.app:app --host 127.0.0.1 --port 8000

$ErrorActionPreference = 'Stop'
$projectDirectory = Split-Path -Parent $PSScriptRoot
Set-Location -LiteralPath $projectDirectory
if (-not (Test-Path -LiteralPath '.venv\Scripts\python.exe')) { throw 'Run scripts\install-local.ps1 first.' }
& '.\.venv\Scripts\python.exe' -m src.dashboard.launcher
if ($LASTEXITCODE -ne 0) { throw 'Local dashboard stopped with an error. Check the message above.' }

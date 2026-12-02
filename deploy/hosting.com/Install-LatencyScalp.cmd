@echo off
powershell.exe -NoProfile -STA -ExecutionPolicy RemoteSigned -File "%~dp0Install-LatencyScalp.ps1"
if errorlevel 1 pause

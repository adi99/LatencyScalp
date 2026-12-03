@echo off
node "%~dp0deploy.mjs"
set "deploy_status=%errorlevel%"
pause
exit /b %deploy_status%

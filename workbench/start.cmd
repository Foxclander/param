@echo off
chcp 65001 >nul
cd /d "%~dp0"
echo Param workbench: http://127.0.0.1:18765/
echo Press Ctrl+C to stop.

set "PGBIN=%~dp0pg-env\Library\bin"
set "PGDATA=%~dp0param-pgdata"
rem 兼容仓库布局：workbench\start.cmd 旁边是框架根，PG 环境可能在上一级
if not exist "%PGBIN%\pg_ctl.exe" if exist "%~dp0..\pg-env\Library\bin\pg_ctl.exe" set "PGBIN=%~dp0..\pg-env\Library\bin"
if not exist "%PGDATA%\PG_VERSION" if exist "%~dp0..\param-pgdata\PG_VERSION" set "PGDATA=%~dp0..\param-pgdata"
if not exist "%PGBIN%\pg_ctl.exe" (
  echo [workbench] Local PostgreSQL runtime not found; skip auto-start.
  echo [workbench] Make sure PGHOST/PGPORT in .env point to a running PostgreSQL.
  goto run_server
)
"%PGBIN%\pg_ctl.exe" -D "%PGDATA%" status >nul 2>&1
if errorlevel 1 (
  echo Starting local PostgreSQL...
  "%PGBIN%\pg_ctl.exe" -D "%PGDATA%" -l "%PGDATA%\pg-workbench.log" start
)

:run_server
node server.mjs
pause

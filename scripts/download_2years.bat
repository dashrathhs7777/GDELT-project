@echo off
rem Phase 1.1: download GDELT daily files 2024-01-01 to 2025-12-31 (about 6 GB), then stage them as .gz.
rem Resumable: run it again and it fetches only what is missing.
cd /d "%~dp0\.."
set PY=python
where py >nul 2>nul && set PY=py -3
echo Using: %PY%
%PY% -c "import requests" 2>nul || %PY% -m pip install --user requests
%PY% scripts\pilot_download.py --start 2024-01-01 --end 2025-12-31 --workers 6
if errorlevel 1 (
  echo.
  echo Some days failed. Run this file again to retry only those.
  pause
  exit /b 1
)
%PY% scripts\stage.py
echo.
echo Done. Tell Claude: "download finished".
pause

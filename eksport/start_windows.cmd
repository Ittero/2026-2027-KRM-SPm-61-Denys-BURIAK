@echo off
cd /d "%~dp0"
where py >nul 2>nul
if errorlevel 1 goto fallback
py -3 demo.py
goto end
:fallback
python demo.py
:end
if errorlevel 1 pause

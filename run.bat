@echo off
setlocal
cd /d "%~dp0"
if exist ".venv\Scripts\python.exe" goto ready
where py >nul 2>nul
if errorlevel 1 (
    python -c "import sys; assert sys.version_info >= (3,10)"
    if errorlevel 1 goto failed
    python -m venv .venv
) else (
    py -3 -c "import sys; assert sys.version_info >= (3,10)"
    if errorlevel 1 goto failed
    py -3 -m venv .venv
)
if errorlevel 1 goto failed
:ready
".venv\Scripts\python.exe" -c "import sys; assert sys.version_info >= (3,10)"
if errorlevel 1 goto failed
".venv\Scripts\python.exe" -c "import confluent_kafka; import PySide6.QtWidgets; from PySide6.QtCore import qVersion; assert qVersion() == '6.10.3'" >nul 2>nul
if errorlevel 1 (
    ".venv\Scripts\python.exe" -m pip install -r requirements.txt
    if errorlevel 1 goto failed
)
".venv\Scripts\python.exe" launcher.py
if errorlevel 1 goto failed
exit /b 0
:failed
echo.
echo Kafka Workbench could not start. Install Python 3.10+, and check the messages above.
pause
exit /b 1

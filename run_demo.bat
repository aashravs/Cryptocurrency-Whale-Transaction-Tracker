@echo off
setlocal

cd /d "%~dp0"

echo [INFO] Activating virtual environment...
call venv\Scripts\activate.bat
if errorlevel 1 (
  echo [ERROR] Failed to activate venv.
  exit /b 1
)

echo [INFO] Running whale tracker in full mode...
python main.py --mode run
if errorlevel 1 (
  echo [ERROR] Pipeline execution failed.
  exit /b 1
)

echo.
echo [INFO] Demo complete.
echo [INFO] Check generated artifacts:
echo        - plots\
echo        - outputs\

endlocal

@echo off
rem Запуск LabBridge. Интерфейс: http://localhost:8000 (порт задаётся LABBRIDGE_PORT)
rem set LABBRIDGE_UI_PASSWORD=придумайте_пароль
cd /d "%~dp0"
if not defined LABBRIDGE_PORT set LABBRIDGE_PORT=8000
if not exist .venv (
  py -3 -m venv .venv
  .venv\Scripts\pip install -r requirements.txt
)
if not exist data\logs mkdir data\logs
:loop
echo [%date% %time%] запуск run.py >> data\logs\runner.log
.venv\Scripts\python run.py
echo [%date% %time%] run.py завершился, код %errorlevel% >> data\logs\runner.log
rem Ctrl+C даёт код -1073741510 (0xC000013A) — тогда не перезапускаем
if "%errorlevel%"=="-1073741510" goto end
if "%errorlevel%"=="0" goto end
timeout /t 5 /nobreak >nul
goto loop
:end

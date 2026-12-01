@echo off
rem Установка службы Windows через NSSM (https://nssm.cc). Запускать от администратора.
rem Предварительно один раз запустите run.bat, чтобы создалось окружение .venv
cd /d "%~dp0"
nssm install LabBridge "%CD%\.venv\Scripts\python.exe" run.py
nssm set LabBridge AppDirectory "%CD%"
nssm set LabBridge AppEnvironmentExtra LABBRIDGE_UI_PASSWORD=ЗАМЕНИТЕ_ПАРОЛЬ
nssm set LabBridge Start SERVICE_AUTO_START
nssm set LabBridge AppStdout "%CD%\data\service.log"
nssm set LabBridge AppStderr "%CD%\data\service.log"
nssm start LabBridge

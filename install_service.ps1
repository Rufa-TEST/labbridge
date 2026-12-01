# Установка LabBridge как службы Windows (через NSSM). Запускать от администратора.
# Служба создаётся с ручным запуском: Start-Service LabBridge / Stop-Service LabBridge (или services.msc).
$ErrorActionPreference = 'Stop'
$d   = $PSScriptRoot
$py  = Join-Path $d '.venv\Scripts\python.exe'
$nssm = Join-Path $d 'tools\nssm.exe'
$logs = Join-Path $d 'data\logs'
if (-not (Test-Path $py)) { throw "Нет $py - сначала должно быть создано окружение .venv (его создаёт run.bat)" }
if (Get-Service LabBridge -ErrorAction SilentlyContinue) { throw "Служба LabBridge уже есть. Удалить: $nssm remove LabBridge confirm" }

if (-not (Test-Path $nssm)) {
  New-Item -ItemType Directory -Force (Join-Path $d 'tools') | Out-Null
  $zip = Join-Path $env:TEMP 'nssm.zip'; $x = Join-Path $env:TEMP 'nssm-x'
  [Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12
  try { Invoke-WebRequest 'https://nssm.cc/release/nssm-2.24.zip' -OutFile $zip -UseBasicParsing }
  catch { throw "Не скачался NSSM. Скачайте nssm-2.24.zip в браузере, возьмите win64\nssm.exe, положите в $d\tools\nssm.exe и запустите скрипт снова." }
  Expand-Archive $zip $x -Force
  Copy-Item (Join-Path $x 'nssm-2.24\win64\nssm.exe') $nssm
}

# запуск через планировщик больше не нужен (иначе два экземпляра будут драться за порты)
Stop-ScheduledTask -TaskName LabBridge -ErrorAction SilentlyContinue
Disable-ScheduledTask -TaskName LabBridge -ErrorAction SilentlyContinue | Out-Null
Start-Sleep 3
Get-CimInstance Win32_Process | Where-Object { $_.CommandLine -match 'run\.py|run\.bat' } |
  ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }
Start-Sleep 2
if (Get-NetTCPConnection -State Listen -LocalPort 8000 -ErrorAction SilentlyContinue) { throw "Порт 8000 всё ещё занят - выясните, кто, и повторите" }

New-Item -ItemType Directory -Force $logs | Out-Null
& $nssm install LabBridge $py run.py | Out-Null
& $nssm set LabBridge AppDirectory $d | Out-Null
& $nssm set LabBridge DisplayName 'LabBridge' | Out-Null
& $nssm set LabBridge Description 'LabBridge: analyzers to Alpaca (replacement for DriversManager)' | Out-Null
& $nssm set LabBridge Start SERVICE_DEMAND_START | Out-Null
& $nssm set LabBridge AppEnvironmentExtra 'LABBRIDGE_PORT=8000' | Out-Null
& $nssm set LabBridge AppExit Default Restart | Out-Null
& $nssm set LabBridge AppRestartDelay 5000 | Out-Null
& $nssm set LabBridge AppStdout (Join-Path $logs 'service.log') | Out-Null
& $nssm set LabBridge AppStderr (Join-Path $logs 'service.log') | Out-Null
& $nssm set LabBridge AppRotateFiles 1 | Out-Null
& $nssm set LabBridge AppRotateBytes 5000000 | Out-Null

Get-Service LabBridge | Select-Object Name, Status, StartType | Format-Table -Auto
"Готово. Включить: Start-Service LabBridge   Выключить: Stop-Service LabBridge   (или services.msc)"
"Сейчас служба ОСТАНОВЛЕНА и не стартует сама после перезагрузки."

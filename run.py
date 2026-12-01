"""Запуск LabBridge: python run.py  (веб-интерфейс на http://<сервер>:8080).

Диагностика пишется в data/logs/ (см. labbridge/diag.py)."""
import os

import uvicorn

from labbridge import diag
from labbridge.app import create_app

if __name__ == "__main__":
    diag.setup()
    host = os.environ.get("LABBRIDGE_HOST", "0.0.0.0")
    port = int(os.environ.get("LABBRIDGE_PORT", "8080"))
    # log_config=None: uvicorn не перенастраивает логирование, всё идёт в наш файл + консоль
    uvicorn.run(create_app(), host=host, port=port, log_level="info", log_config=None,
                timeout_keep_alive=120)  # держим соединения: браузер не открывает новые на каждый опрос

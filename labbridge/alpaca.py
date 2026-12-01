"""Клиент REST API Alpaca (/api/laboratory/...). Контракт восстановлен из DataAccessWeb.dll.

ВАЖНО: имена методов, пути и поля запросов взяты из строк/типов DLL. Точный JSON ответов
в логах DM не сохранялся, поэтому разбор ответов терпимый (регистр ключей, обёртки),
а тела запросов/ответов при settings.log_bodies=1 пишутся в журнал — для первой сверки.
"""
from __future__ import annotations

import json
from typing import Any

import httpx

from .db import DB


class AlpacaError(Exception):
    pass


def jget(obj: Any, *names: str, default: Any = None) -> Any:
    """Регистронезависимое чтение ключа; заходит в обёртки вида {'XxxResponse1': {...}}."""
    if isinstance(obj, dict):
        low = {str(k).lower(): v for k, v in obj.items()}
        for n in names:
            if n.lower() in low:
                return low[n.lower()]
        for v in obj.values():  # один уровень вложенности (WCF-обёртки)
            if isinstance(v, dict):
                r = jget(v, *names, default=None)
                if r is not None:
                    return r
    return default


class AlpacaClient:
    def __init__(self, db: DB, transport: httpx.AsyncBaseTransport | None = None):
        self.db = db
        self._transport = transport
        self._token: str | None = None
        self.last_error: str = ""
        self.online: bool | None = None

    # ------------------------------------------------------------ http
    def _client(self) -> httpx.AsyncClient:
        s = self.db.settings()
        return httpx.AsyncClient(timeout=30, verify=s["verify_tls"] == "1", transport=self._transport)

    def _url(self, path_key: str, method: str = "") -> str:
        s = self.db.settings()
        base = s["alpaca_url"].rstrip("/")
        p = s[path_key]
        return f"{base}{p}{method}"

    def _log(self, what: str, body: Any, resp: str = "") -> None:
        if self.db.settings()["log_bodies"] == "1":
            self.db.event("debug", "alpaca", f"{what}\n→ {json.dumps(body, ensure_ascii=False)[:1500]}"
                          + (f"\n← {resp[:1500]}" if resp else ""))

    async def _sign_in(self) -> str:
        s = self.db.settings()
        if s["static_token"]:
            return s["static_token"]
        if not s["username"]:
            raise AlpacaError("Не заданы логин/пароль Alpaca (Настройки)")
        body = {"userName": s["username"], "password": s["password"]}
        async with self._client() as c:
            try:
                r = await c.post(self._url("path_signin"), json=body)
            except httpx.HTTPError as e:
                raise AlpacaError(f"Нет связи с Alpaca: {e}") from e
        if r.status_code >= 400:
            raise AlpacaError(f"signIn: HTTP {r.status_code}: {r.text[:200]}")
        token = ""
        try:
            data = r.json()
            if isinstance(data, str):
                token = data
            else:
                token = str(jget(data, "token", "accessToken", "access_token", "jwt", default="") or "")
        except ValueError:
            token = r.text.strip().strip('"')
        if not token:
            raise AlpacaError(f"signIn: токен не найден в ответе: {r.text[:200]}")
        return token

    async def _post(self, path_key: str, method: str, body: dict) -> Any:
        url = self._url(path_key, method)
        for attempt in (1, 2):
            if self._token is None:
                self._token = await self._sign_in()
            try:
                async with self._client() as c:
                    r = await c.post(url, json=body, headers={"Authorization": f"Bearer {self._token}"})
            except httpx.HTTPError as e:
                self.online = False
                self.last_error = f"{type(e).__name__}: {e}"
                raise AlpacaError(f"Нет связи с Alpaca ({method}): {e}") from e
            if r.status_code == 401 and attempt == 1:
                self._token = None  # протух — перелогиниваемся один раз
                continue
            self._log(f"POST {method}", body, f"HTTP {r.status_code} {r.text}")
            if r.status_code >= 400:
                self.online = True
                self.last_error = f"{method}: HTTP {r.status_code}"
                raise AlpacaError(f"{method}: HTTP {r.status_code}: {r.text[:300]}")
            self.online = True
            self.last_error = ""
            if not r.content:
                return None
            try:
                return r.json()
            except ValueError:
                return r.text
        raise AlpacaError(f"{method}: авторизация не удалась")

    # ------------------------------------------------------------ API
    async def check(self) -> str:
        """Проверка логина. Возвращает короткое описание результата."""
        self._token = None
        self._token = await self._sign_in()
        self.online = True
        return "Авторизация успешна"

    async def lines_by_barcode(self, device_system_name: str, barcode: str) -> list[dict]:
        """Строки направлений по штрихкоду пробы (Orders/GetDriverDirectiveLinesByBarcodes)."""
        body = {"DeviceSystemName": device_system_name, "Barcodes": [barcode],
                "AutoSuggestBarcode": "false", "Department": "null"}
        data = await self._post("path_orders", "GetDriverDirectiveLinesByBarcodes", body)
        orders = data if isinstance(data, list) else [data]
        lines: list[dict] = []
        for o in orders:
            ls = jget(o, "lines", default=[]) or []
            lines += [x for x in ls if isinstance(x, dict)]
        return lines

    async def save_results(self, device_system_name: str, lines: list[dict]) -> Any:
        """Results/SaveDeviceResult. lines: [{id, tests:[{testid,muid,value,resulttypedata?}], ...}]"""
        body = {"DeviceSystemName": device_system_name, "DirectiveLines": lines}
        return await self._post("path_results", "SaveDeviceResult", body)

    async def save_directive(self, directive: dict) -> Any:
        """Results/SaveDirective — создание направления под пришедший результат (экспериментально)."""
        return await self._post("path_results", "SaveDirective", {"DirectiveToSave": directive})

    async def fetch_collations(self, kind: str, driver_system_name: str) -> list[dict]:
        method = {"test": "GetDriverTestCollations", "mu": "GetDriverMUCollations",
                  "biomaterial": "GetDriverBiomaterialCollations"}[kind]
        data = await self._post("path_drivers", method, {"DriverSystemName": driver_system_name})
        items = data if isinstance(data, list) else (jget(data, "data", default=[]) or [])
        return [i for i in items if isinstance(i, dict)]

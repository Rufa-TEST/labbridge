"""Очередь результатов: сопоставление кодов -> отправка в Alpaca с повторами.

Статусы результата:
  new         — принят от прибора, ещё не обработан
  sent        — доставлен в Alpaca
  unmapped    — нет привязки кода теста (Справочники -> добавить; потом «Повторить»)
  no_order    — в Alpaca нет направления/нужного теста на этот штрихкод
  error       — ошибка связи/сервера, будут автоповторы (backoff), результат не теряется
  failed      — исчерпаны попытки (settings.max_attempts); «Повторить» вручную
"""
from __future__ import annotations

import asyncio
import re
import time
from collections import defaultdict

from .alpaca import AlpacaClient, AlpacaError, jget
from .db import DB


_NUM = re.compile(r"^[+-]?\d+(?:[.,]\d+)?$")


def to_value(v: str) -> str:
    v = v.strip()
    return v.replace(",", ".") if _NUM.match(v) else v


class Pipeline:
    def __init__(self, db: DB, alpaca: AlpacaClient):
        self.db, self.alpaca = db, alpaca
        self.wake = asyncio.Event()
        self._task: asyncio.Task | None = None

    def start(self) -> None:
        self._task = asyncio.create_task(self._loop(), name="pipeline")

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except (asyncio.CancelledError, Exception):
                pass

    def ingest(self, device_id: int, items: list[dict]) -> int:
        n = self.db.add_results(device_id, items)
        if n:
            self.wake.set()
        return n

    async def _loop(self) -> None:
        last_purge = 0.0
        while True:
            try:
                await asyncio.wait_for(self.wake.wait(), timeout=5)
            except asyncio.TimeoutError:
                pass
            self.wake.clear()
            try:
                await self.process_due()
                if time.time() - last_purge > 3600:
                    self.db.purge()
                    last_purge = time.time()
            except asyncio.CancelledError:
                raise
            except Exception as e:  # цикл не должен умирать
                self.db.event("error", "pipeline", f"Сбой обработки очереди: {type(e).__name__}: {e}")
                await asyncio.sleep(5)

    async def process_due(self) -> None:
        rows = self.db.q("SELECT * FROM results WHERE status IN ('new','error') AND next_try<=? "
                         "ORDER BY id LIMIT 500", (time.time(),))
        groups: dict[tuple, list[dict]] = defaultdict(list)
        for r in rows:
            groups[(r["device_id"], r["barcode"])].append(r)
        for (dev_id, barcode), rs in groups.items():
            dev = self.db.device(dev_id)
            if not dev:
                continue
            try:
                await self._process_group(dev, barcode, rs)
            except asyncio.CancelledError:
                raise
            except Exception as e:  # «ядовитая» группа не должна блокировать остальные
                self._mark([r["id"] for r in rs], "error", f"{type(e).__name__}: {e}")
                self.db.event("error", "pipeline", f"Сбой обработки {barcode}: {type(e).__name__}: {e}", dev_id)

    def _mark(self, ids: list[int], status: str, err: str = "", retry: bool = False) -> None:
        try:
            mx = max(1, int(self.db.settings()["max_attempts"]))
        except (TypeError, ValueError):
            mx = 50
        for i in ids:
            r = self.db.one("SELECT attempts FROM results WHERE id=?", (i,))
            att = (r["attempts"] if r else 0) + (1 if status == "error" else 0)
            st = status
            nxt = 0.0
            if status == "error":
                if att >= mx:
                    st = "failed"
                else:
                    nxt = time.time() + min(15 * 2 ** min(att, 6), 900)  # 30с … 15 мин
            self.db.x("UPDATE results SET status=?, last_error=?, attempts=?, next_try=?, "
                      "sent_at=CASE WHEN ?='sent' THEN ? ELSE sent_at END WHERE id=?",
                      (st, err[:500], att, nxt, st, time.time(), i))

    async def _process_group(self, dev: dict, barcode: str, rs: list[dict]) -> None:
        dsn, drv = dev["device_system_name"], dev["driver_system_name"]
        ids_all = [r["id"] for r in rs]
        if not dsn:
            self._mark(ids_all, "unmapped", "У прибора не задан SystemName устройства (Alpaca)")
            return
        # 1) код -> testid, единица -> muid
        mapped: list[tuple[dict, int, int | None]] = []
        for r in rs:
            tid = self.db.lookup("test", r["code"], dsn, drv)
            if tid is None:
                self._mark([r["id"]], "unmapped", f"Нет привязки теста «{r['code']}»")
                self.db.event("warn", "mapping", f"Нет привязки теста «{r['code']}» ({dev['name']})", dev["id"])
                continue
            muid = self.db.lookup("mu", r["unit"], dsn, drv) if r["unit"] else None
            mapped.append((r, tid, muid))
        if not mapped:
            return
        # 2) направления по штрихкоду
        try:
            lines = await self.alpaca.lines_by_barcode(dsn, barcode)
            if not lines and dev["auto_department"]:
                lines = await self._auto_create(dev, barcode, mapped)
        except AlpacaError as e:
            self._mark([m[0]["id"] for m in mapped], "error", str(e))
            return
        if not lines:
            self._mark([m[0]["id"] for m in mapped], "no_order", f"В Alpaca нет направления на штрихкод {barcode}")
            return
        # 3) раскладываем результаты по строкам направлений
        by_test: dict[int, list[dict]] = defaultdict(list)
        for ln in lines:
            for t in (jget(ln, "tests", default=[]) or []):
                tid = jget(t, "testid")
                if tid is not None:
                    by_test[int(tid)].append(ln)
        payload: dict[int, dict] = {}
        placed: list[int] = []
        missing: list[dict] = []
        for r, tid, muid in mapped:
            ln_list = by_test.get(tid)
            if not ln_list:
                missing.append(r)
                continue
            ln = ln_list[0]
            lid = jget(ln, "id")
            item = payload.setdefault(lid, {"id": lid, "tests": []})
            t = {"testid": tid, "value": to_value(r["value"]), "comments": ""}
            if muid is not None:
                t["muid"] = muid
            item["tests"].append(t)
            placed.append(r["id"])
        for r in missing:
            self._mark([r["id"]], "no_order", f"Тест «{r['code']}» не заказан в направлении на {barcode}")
        if not payload:
            return
        try:
            await self.alpaca.save_results(dsn, list(payload.values()))
        except AlpacaError as e:
            self._mark(placed, "error", str(e))
            self.db.event("error", "alpaca", f"Не удалось отправить {barcode}: {e}", dev["id"])
            return
        self._mark(placed, "sent")
        self.db.event("info", "sent", f"Штрихкод {barcode}: отправлено {len(placed)} рез.", dev["id"])

    async def _auto_create(self, dev: dict, barcode: str, mapped) -> list[dict]:
        """Экспериментально: направления нет — создаём (AutoCreateDirectiveIdDepartment из DM)."""
        try:
            dep = int(dev["auto_department"])
        except ValueError:
            return []
        directive = {"samplebarcode": barcode, "directivebarcode": barcode, "department": dep,
                     "autosuggestbarcode": False}
        self.db.event("warn", "auto_directive", f"Создаю направление на {barcode} (отделение {dep}) — экспериментально",
                      dev["id"])
        await self.alpaca.save_directive(directive)
        return await self.alpaca.lines_by_barcode(dev["device_system_name"], barcode)

    # ------------------------------------------------------------ ручное управление
    def retry(self, ids: list[int] | None = None, statuses: tuple = ("unmapped", "no_order", "failed", "error")) -> int:
        if ids:
            q = ",".join("?" * len(ids))
            n = self.db.x(f"UPDATE results SET status='new', next_try=0, attempts=0 WHERE id IN ({q}) "
                          "AND status<>'sent'", ids)
        else:
            q = ",".join("?" * len(statuses))
            n = self.db.x(f"UPDATE results SET status='new', next_try=0, attempts=0 WHERE status IN ({q})", statuses)
        self.wake.set()
        return n

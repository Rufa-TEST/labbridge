"""SQLite-хранилище: приборы, очередь результатов, справочники, журнал, настройки."""
from __future__ import annotations

import json
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any, Iterable

SCHEMA = """
CREATE TABLE IF NOT EXISTS devices(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  name TEXT NOT NULL,
  protocol TEXT NOT NULL CHECK(protocol IN ('astm','hl7')),
  mode TEXT NOT NULL CHECK(mode IN ('server','client')),
  host TEXT NOT NULL DEFAULT '',
  port INTEGER NOT NULL,
  encoding TEXT NOT NULL DEFAULT 'utf-8',
  sender_id TEXT NOT NULL DEFAULT 'Lis',
  receiver_id TEXT NOT NULL DEFAULT '',
  workmode TEXT NOT NULL DEFAULT 'request' CHECK(workmode IN ('request','only_send')),
  device_system_name TEXT NOT NULL DEFAULT '',
  driver_system_name TEXT NOT NULL DEFAULT '',
  auto_department TEXT NOT NULL DEFAULT '',
  enabled INTEGER NOT NULL DEFAULT 1,
  notes TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS results(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  received_at REAL NOT NULL,
  device_id INTEGER NOT NULL,
  barcode TEXT NOT NULL,
  code TEXT NOT NULL,
  value TEXT NOT NULL,
  unit TEXT NOT NULL DEFAULT '',
  ref_range TEXT NOT NULL DEFAULT '',
  flags TEXT NOT NULL DEFAULT '',
  measured_at TEXT NOT NULL DEFAULT '',
  status TEXT NOT NULL DEFAULT 'new',
  attempts INTEGER NOT NULL DEFAULT 0,
  next_try REAL NOT NULL DEFAULT 0,
  last_error TEXT NOT NULL DEFAULT '',
  sent_at REAL
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_results_dedup
  ON results(device_id, barcode, code, measured_at, value) WHERE measured_at <> '';
CREATE INDEX IF NOT EXISTS ix_results_status ON results(status, next_try);
CREATE INDEX IF NOT EXISTS ix_results_barcode ON results(barcode);
CREATE INDEX IF NOT EXISTS ix_results_recv ON results(received_at);
CREATE TABLE IF NOT EXISTS collations(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  kind TEXT NOT NULL CHECK(kind IN ('test','mu','biomaterial')),
  driver_system_name TEXT NOT NULL DEFAULT '',
  device_system_name TEXT NOT NULL DEFAULT '',
  code TEXT NOT NULL,
  norm TEXT NOT NULL,
  entity_id INTEGER NOT NULL,
  UNIQUE(kind, driver_system_name, device_system_name, norm)
);
CREATE INDEX IF NOT EXISTS ix_coll_entity ON collations(kind, entity_id);
CREATE TABLE IF NOT EXISTS events(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ts REAL NOT NULL,
  device_id INTEGER,
  level TEXT NOT NULL,
  kind TEXT NOT NULL,
  message TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_events_ts ON events(id DESC);
CREATE TABLE IF NOT EXISTS raw(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ts REAL NOT NULL,
  device_id INTEGER NOT NULL,
  direction TEXT NOT NULL,
  data TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_raw_dev ON raw(device_id, id DESC);
CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS ix_raw_ts ON raw(ts);
CREATE INDEX IF NOT EXISTS ix_events_time ON events(ts);
"""

DEFAULT_SETTINGS = {
    "alpaca_url": "https://alpaca.example.com",
    "org_id": "",
    "username": "",
    "password": "",
    "static_token": "",
    "path_signin": "/api/laboratory/authentication/signIn",
    "path_drivers": "/api/laboratory/Drivers/",
    "path_orders": "/api/laboratory/Orders/",
    "path_results": "/api/laboratory/SaveResults/",
    "verify_tls": "1",
    "log_bodies": "1",
    "max_attempts": "50",
    "raw_keep_days": "7",
    "events_keep_days": "30",
}

SECRET_KEYS = {"password", "static_token"}


def norm_code(s: str) -> str:
    """Нормализация кода/единицы для сопоставления: регистр, пробелы, µ/μ/?, '*' в степенях."""
    s = (s or "").strip().lower()
    for a in ("µ", "μ", "?"):
        s = s.replace(a, "u")
    return s.replace("*", "").replace(" ", "")


class DB:
    def __init__(self, path: str | Path):
        self.path = str(path)
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(self.path, check_same_thread=False, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        with self._lock:
            self.conn.execute("PRAGMA journal_mode=WAL")
            self.conn.execute("PRAGMA synchronous=NORMAL")
            self.conn.execute("PRAGMA busy_timeout=5000")
            self.conn.executescript(SCHEMA)
            for k, v in DEFAULT_SETTINGS.items():
                self.conn.execute("INSERT OR IGNORE INTO settings(key,value) VALUES(?,?)", (k, v))

    # ---- низкий уровень
    def q(self, sql: str, args: Iterable = ()) -> list[dict]:
        with self._lock:
            return [dict(r) for r in self.conn.execute(sql, tuple(args)).fetchall()]

    def one(self, sql: str, args: Iterable = ()) -> dict | None:
        r = self.q(sql, args)
        return r[0] if r else None

    def x(self, sql: str, args: Iterable = ()) -> int:
        with self._lock:
            cur = self.conn.execute(sql, tuple(args))
            return cur.lastrowid or cur.rowcount

    def many(self, sql: str, rows: list[tuple]) -> None:
        with self._lock:
            self.conn.execute("BEGIN")
            try:
                self.conn.executemany(sql, rows)
                self.conn.execute("COMMIT")
            except Exception:
                self.conn.execute("ROLLBACK")
                raise

    # ---- настройки
    def settings(self, mask: bool = False) -> dict[str, str]:
        d = {r["key"]: r["value"] for r in self.q("SELECT key,value FROM settings")}
        if mask:
            for k in SECRET_KEYS:
                if d.get(k):
                    d[k] = "********"
        return d

    def set_settings(self, values: dict[str, Any]) -> None:
        for k in ("max_attempts", "raw_keep_days", "events_keep_days"):
            if k in values:
                try:
                    if float(values[k]) < 1:
                        raise ValueError
                except (TypeError, ValueError):
                    raise ValueError(f"Настройка «{k}» должна быть числом не меньше 1")
        for k, v in values.items():
            if k not in DEFAULT_SETTINGS:
                continue
            if k in SECRET_KEYS and v == "********":
                continue  # UI вернул маску — не затираем
            self.x("INSERT INTO settings(key,value) VALUES(?,?) "
                   "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (k, str(v)))

    # ---- приборы
    DEVICE_FIELDS = ("name", "protocol", "mode", "host", "port", "encoding", "sender_id",
                     "receiver_id", "workmode", "device_system_name", "driver_system_name",
                     "auto_department", "enabled", "notes")

    def devices(self) -> list[dict]:
        return self.q("SELECT * FROM devices ORDER BY id")

    def device(self, did: int) -> dict | None:
        return self.one("SELECT * FROM devices WHERE id=?", (did,))

    def save_device(self, data: dict, did: int | None = None) -> int:
        vals = {k: data[k] for k in self.DEVICE_FIELDS if k in data}
        if did is None:
            cols = ",".join(vals)
            self.x(f"INSERT INTO devices({cols}) VALUES({','.join('?' * len(vals))})", vals.values())
            return self.one("SELECT max(id) m FROM devices")["m"]
        sets = ",".join(f"{k}=?" for k in vals)
        self.x(f"UPDATE devices SET {sets} WHERE id=?", (*vals.values(), did))
        return did

    def delete_device(self, did: int) -> None:
        self.x("DELETE FROM devices WHERE id=?", (did,))

    # ---- журнал
    def event(self, level: str, kind: str, message: str, device_id: int | None = None) -> None:
        self.x("INSERT INTO events(ts,device_id,level,kind,message) VALUES(?,?,?,?,?)",
               (time.time(), device_id, level, kind, message[:4000]))

    def raw(self, device_id: int, direction: str, data: str) -> None:
        self.x("INSERT INTO raw(ts,device_id,direction,data) VALUES(?,?,?,?)",
               (time.time(), device_id, direction, data[:8000]))

    def purge(self) -> None:
        s = self.settings()
        now = time.time()
        def days(k: str, dflt: float) -> float:
            try:
                return max(1.0, float(s[k]))
            except (TypeError, ValueError):
                return dflt
        self.x("DELETE FROM raw WHERE ts<?", (now - days("raw_keep_days", 7) * 86400,))
        self.x("DELETE FROM events WHERE ts<?", (now - days("events_keep_days", 30) * 86400,))

    # ---- справочники
    def put_collation(self, kind: str, code: str, entity_id: int, driver: str = "", device: str = "") -> None:
        self.x("INSERT INTO collations(kind,driver_system_name,device_system_name,code,norm,entity_id) "
               "VALUES(?,?,?,?,?,?) ON CONFLICT(kind,driver_system_name,device_system_name,norm) "
               "DO UPDATE SET entity_id=excluded.entity_id, code=excluded.code",
               (kind, driver or "", device or "", code, norm_code(code), int(entity_id)))

    def lookup(self, kind: str, code: str, device: str = "", driver: str = "") -> int | None:
        """Сначала привязка к конкретному прибору, затем к драйверу, затем общая."""
        n = norm_code(code)
        steps = []
        if device:
            steps.append(("device_system_name=?", device))
        if driver:
            steps.append(("device_system_name='' AND driver_system_name=?", driver))
        steps.append(("device_system_name='' AND driver_system_name=''", None))
        for cond, arg in steps:
            args = (kind, n) + ((arg,) if arg is not None else ())
            r = self.one(f"SELECT entity_id FROM collations WHERE kind=? AND norm=? AND {cond}", args)
            if r:
                return r["entity_id"]
        return None

    def reverse_test_codes(self, entity_id: int, device: str, driver: str = "") -> list[str]:
        rows = self.q("SELECT code FROM collations WHERE kind='test' AND entity_id=? "
                      "AND (device_system_name=? OR (device_system_name='' AND driver_system_name=?))",
                      (entity_id, device, driver))
        return [r["code"] for r in rows]

    # ---- очередь результатов
    def add_results(self, device_id: int, items: list[dict]) -> int:
        n = 0
        now = time.time()
        for it in items:
            try:
                self.x("INSERT INTO results(received_at,device_id,barcode,code,value,unit,ref_range,flags,measured_at) "
                       "VALUES(?,?,?,?,?,?,?,?,?)",
                       (now, device_id, it["barcode"], it["code"], it["value"], it.get("unit", ""),
                        it.get("ref_range", ""), it.get("flags", ""), it.get("measured_at", "")))
                n += 1
            except sqlite3.IntegrityError:
                pass  # повтор того же результата (прибор не получил ACK и прислал снова)
        return n

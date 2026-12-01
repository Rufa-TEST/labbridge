"""FastAPI: REST для интерфейса + раздача статической страницы."""
from __future__ import annotations

import base64
import json
import os
import secrets
import time
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
from fastapi import Depends, FastAPI, File, HTTPException, UploadFile, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, HTMLResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from pydantic import BaseModel, Field

from . import diag, importer
from .alpaca import AlpacaClient, AlpacaError
from .db import DB
from .devices import Manager
from .pipeline import Pipeline

STATIC = Path(__file__).parent / "static"
security = HTTPBasic(auto_error=False)


class DeviceIn(BaseModel):
    name: str = Field(min_length=1)
    protocol: str = Field(pattern="^(astm|hl7)$")
    mode: str = Field(pattern="^(server|client)$")
    host: str = ""
    port: int = Field(ge=1, le=65535)
    encoding: str = "utf-8"
    sender_id: str = "Lis"
    receiver_id: str = ""
    workmode: str = Field(default="request", pattern="^(request|only_send)$")
    device_system_name: str = ""
    driver_system_name: str = ""
    auto_department: str = ""
    enabled: int = 1
    notes: str = ""


class CollationIn(BaseModel):
    kind: str = Field(pattern="^(test|mu|biomaterial)$")
    code: str = Field(min_length=1)
    entity_id: int
    device_system_name: str = ""
    driver_system_name: str = ""


def create_app(db_path: str | None = None, transport=None, autostart: bool = True) -> FastAPI:
    db = DB(db_path or os.environ.get("LABBRIDGE_DB", "data/labbridge.db"))
    alpaca = AlpacaClient(db, transport=transport)
    pipeline = Pipeline(db, alpaca)
    manager = Manager(db, pipeline, alpaca)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        import asyncio
        diag.attach_loop(asyncio.get_running_loop())
        pipeline.start()
        if autostart:
            await manager.start_all()
        db.event("info", "app", "LabBridge запущен")
        pipeline.retry(statuses=("new", "error"))  # после перезапуска дообрабатываем хвост очереди
        yield
        await manager.stop_all()
        await pipeline.stop()

    app = FastAPI(title="LabBridge", lifespan=lifespan)
    app.state.db, app.state.manager, app.state.pipeline, app.state.alpaca = db, manager, pipeline, alpaca

    ui_password = os.environ.get("LABBRIDGE_UI_PASSWORD", "")

    def auth(cred: HTTPBasicCredentials | None = Depends(security)):
        if not ui_password:
            return
        user = os.environ.get("LABBRIDGE_UI_USER", "admin")
        if not cred or not (secrets.compare_digest(cred.username, user)
                            and secrets.compare_digest(cred.password, ui_password)):
            raise HTTPException(401, "Нужен вход", headers={"WWW-Authenticate": "Basic"})

    dep = [Depends(auth)]

    @app.get("/", include_in_schema=False, dependencies=dep)
    def index():
        # состояние вшито в страницу: загрузка = один HTTP-запрос (у VPN-шлюза бывает лимит запросов в секунду)
        html = (STATIC / "index.html").read_text(encoding="utf-8")
        boot = json.dumps(_status_data(), ensure_ascii=False).replace("</", "<\\/")
        html = html.replace("<!--BOOT-->", f"<script>window.__BOOT__={boot};</script>", 1)
        return HTMLResponse(html, headers={"Cache-Control": "no-store"})

    # ------------------------------------------------------------ WebSocket-канал для интерфейса
    # Всё общение страницы с сервером идёт по ОДНОМУ постоянному соединению: после загрузки страница
    # не создаёт новых HTTP-запросов (у VPN-шлюза бывает лимит на число запросов/соединений).
    # Каждое сообщение — тот же REST API, вызванный внутри процесса, с теми же проверками входа.
    @app.websocket("/ws")
    async def ws_channel(websocket: WebSocket):
        hdr = websocket.headers.get("authorization", "")
        if ui_password:
            ok = False
            if hdr.lower().startswith("basic "):
                try:
                    u, _, pw = base64.b64decode(hdr[6:]).decode("utf-8").partition(":")
                    ok = (secrets.compare_digest(u, os.environ.get("LABBRIDGE_UI_USER", "admin"))
                          and secrets.compare_digest(pw, ui_password))
                except Exception:
                    ok = False
            if not ok:
                await websocket.close(code=1008)
                return
        await websocket.accept()
        fwd = {"authorization": hdr} if hdr else {}
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://ws.internal") as c:
            while True:
                try:
                    msg = await websocket.receive_json()
                except WebSocketDisconnect:
                    break
                except Exception:
                    break
                rid = msg.get("id")
                path = str(msg.get("p", ""))
                if not path.startswith("/api/") or msg.get("m", "GET").upper() not in ("GET", "POST", "PUT", "DELETE"):
                    await websocket.send_json({"id": rid, "s": 400, "d": {"detail": "bad request"}})
                    continue
                try:
                    kw = {"json": msg["b"]} if msg.get("b") is not None else {}
                    r = await c.request(msg.get("m", "GET").upper(), path, headers=fwd, **kw)
                    try:
                        data = r.json()
                    except Exception:
                        data = {"detail": r.text}
                    await websocket.send_json({"id": rid, "s": r.status_code, "d": data})
                except WebSocketDisconnect:
                    break
                except Exception as e:  # ошибка одного вызова не рвёт канал
                    await websocket.send_json({"id": rid, "s": 500, "d": {"detail": str(e)}})

    # ------------------------------------------------------------ состояние
    def _status_data():
        infos = manager.infos()
        devs = []
        for d in db.devices():
            i = infos.get(d["id"], {"status": "stopped" if d["enabled"] else "disabled"})
            cnt = db.q("SELECT status, count(*) n FROM results WHERE device_id=? GROUP BY status", (d["id"],))
            devs.append({**d, "runtime": i, "counts": {c["status"]: c["n"] for c in cnt}})
        totals = {r["status"]: r["n"] for r in db.q("SELECT status, count(*) n FROM results GROUP BY status")}
        return {"now": time.time(), "devices": devs, "totals": totals,
                "alpaca": {"online": alpaca.online, "error": alpaca.last_error,
                           "configured": bool(db.settings()["username"] or db.settings()["static_token"])}}

    @app.get("/api/status", dependencies=dep)
    def status():
        return _status_data()

    @app.get("/api/dashboard", dependencies=dep)
    def dashboard(since: float = 0, tz: int = 0, bucket: int = 3600):
        """Сводка для дашборда за период [since, сейчас]. tz — getTimezoneOffset() браузера (минуты),
        чтобы столбики по дням/часам совпадали с местным временем."""
        now = time.time()
        if not (0 < since < now):
            since = now - 86400
        size = 86400 if bucket >= 86400 else 3600
        offs = int(tz) * 60
        PROBLEM = ("unmapped", "no_order", "failed")
        PENDING = ("new", "error")

        win = {r["status"]: r["n"] for r in
               db.q("SELECT status, count(*) n FROM results WHERE received_at>=? GROUP BY status", (since,))}
        received = sum(win.values())
        samples = (db.one("SELECT count(DISTINCT barcode) n FROM results WHERE received_at>=?", (since,)) or {}).get("n", 0)

        lags = sorted(r["l"] for r in db.q(
            "SELECT sent_at-received_at l FROM results WHERE status='sent' AND sent_at IS NOT NULL "
            "AND received_at>=? ORDER BY id DESC LIMIT 20000", (since,)) if r["l"] is not None)
        lag = {"n": len(lags),
               "median": lags[len(lags) // 2] if lags else None,
               "p95": lags[min(len(lags) - 1, int(len(lags) * 0.95))] if lags else None}

        # столбики: число принятых результатов по часам/дням, пустые интервалы заполняем нулями
        raw = db.q("SELECT CAST((received_at-?)/? AS INTEGER) i, status, count(*) n FROM results "
                   "WHERE received_at>=? GROUP BY i, status", (offs, size, since))
        by = {}
        for r in raw:
            b = by.setdefault(r["i"], {"received": 0, "sent": 0, "pending": 0, "problem": 0})
            b["received"] += r["n"]
            if r["status"] == "sent":
                b["sent"] += r["n"]
            elif r["status"] in PENDING:
                b["pending"] += r["n"]
            elif r["status"] in PROBLEM:
                b["problem"] += r["n"]
        i0, i1 = int((since - offs) // size), int((now - offs) // size)
        series = [{"t": i * size + offs, **by.get(i, {"received": 0, "sent": 0, "pending": 0, "problem": 0})}
                  for i in range(i0, i1 + 1)][-200:]

        infos = manager.infos()
        per = {}
        for r in db.q("SELECT device_id, status, count(*) n, max(received_at) last FROM results "
                      "WHERE received_at>=? GROUP BY device_id, status", (since,)):
            d = per.setdefault(r["device_id"], {"received": 0, "sent": 0, "pending": 0, "problem": 0, "last": 0})
            d["received"] += r["n"]
            d["last"] = max(d["last"], r["last"] or 0)
            key = "sent" if r["status"] == "sent" else "pending" if r["status"] in PENDING else \
                  "problem" if r["status"] in PROBLEM else None
            if key:
                d[key] += r["n"]
        devs = []
        for d in db.devices():
            i = infos.get(d["id"], {"status": "stopped" if d["enabled"] else "disabled"})
            devs.append({"id": d["id"], "name": d["name"], "protocol": d["protocol"], "status": i.get("status"),
                         "last_rx": i.get("last_rx"), "last_error": i.get("last_error") or "",
                         **per.get(d["id"], {"received": 0, "sent": 0, "pending": 0, "problem": 0, "last": 0})})

        tests = db.q("SELECT code, count(*) n FROM results WHERE received_at>=? GROUP BY code "
                     "ORDER BY n DESC, code LIMIT 8", (since,))
        q_all = db.one("SELECT count(*) n, min(received_at) oldest FROM results WHERE status IN ('new','error')") or {}
        backlog = {r["status"]: r["n"] for r in
                   db.q("SELECT status, count(*) n FROM results WHERE status IN ('unmapped','no_order','failed') GROUP BY status")}
        events = db.q("SELECT e.ts, e.level, e.kind, e.message, d.name device FROM events e "
                      "LEFT JOIN devices d ON d.id=e.device_id WHERE e.level IN ('error','warn') "
                      "ORDER BY e.id DESC LIMIT 8")
        for e in events:
            e["message"] = e["message"][:300]
        return {"now": now, "since": since, "bucket": size,
                "window": {"received": received, "samples": samples, "sent": win.get("sent", 0),
                           "pending": sum(win.get(k, 0) for k in PENDING),
                           "problem": sum(win.get(k, 0) for k in PROBLEM)},
                "queue": {"pending": q_all.get("n", 0), "oldest": q_all.get("oldest")},
                "backlog": {"total": sum(backlog.values()), **backlog},
                "lag": lag, "series": series, "devices": devs, "tests": tests, "events": events,
                "alpaca": {"online": alpaca.online, "error": alpaca.last_error,
                           "configured": bool(db.settings()["username"] or db.settings()["static_token"])}}

    # ------------------------------------------------------------ приборы
    @app.get("/api/devices", dependencies=dep)
    def devices():
        return db.devices()

    @app.post("/api/devices", dependencies=dep)
    async def device_add(d: DeviceIn):
        did = db.save_device(d.model_dump())
        await manager.start(did)
        return {"id": did}

    @app.put("/api/devices/{did}", dependencies=dep)
    async def device_upd(did: int, d: DeviceIn):
        if not db.device(did):
            raise HTTPException(404)
        db.save_device(d.model_dump(), did)
        await manager.start(did) if d.enabled else await manager.stop(did)
        return {"ok": True}

    @app.delete("/api/devices/{did}", dependencies=dep)
    async def device_del(did: int):
        await manager.stop(did)
        db.delete_device(did)
        return {"ok": True}

    @app.post("/api/devices/{did}/restart", dependencies=dep)
    async def device_restart(did: int):
        if not db.device(did):
            raise HTTPException(404)
        await manager.start(did)
        return {"ok": True}

    @app.post("/api/devices/{did}/check", dependencies=dep)
    async def device_check(did: int):
        r = await manager.check(did)
        if r is None:
            raise HTTPException(404)
        return r

    # ------------------------------------------------------------ результаты
    @app.get("/api/results", dependencies=dep)
    def results(status: str = "", q: str = "", device_id: int = 0, limit: int = 200):
        sql, args = "SELECT r.*, d.name device FROM results r LEFT JOIN devices d ON d.id=r.device_id WHERE 1=1", []
        if status:
            sql += " AND r.status=?"; args.append(status)
        if device_id:
            sql += " AND r.device_id=?"; args.append(device_id)
        if q:
            sql += " AND (r.barcode LIKE ? OR r.code LIKE ?)"; args += [f"%{q}%", f"%{q}%"]
        sql += " ORDER BY r.id DESC LIMIT ?"
        args.append(min(limit, 1000))
        return db.q(sql, args)

    class Ids(BaseModel):
        ids: list[int] | None = None

    @app.post("/api/results/retry", dependencies=dep)
    def results_retry(b: Ids):
        return {"queued": pipeline.retry(b.ids)}

    # ------------------------------------------------------------ справочники
    @app.get("/api/collations", dependencies=dep)
    def coll_list(kind: str = "test", q: str = "", limit: int = 500):
        sql, args = "SELECT * FROM collations WHERE kind=?", [kind]
        if q:
            sql += " AND (code LIKE ? OR CAST(entity_id AS TEXT)=?)"; args += [f"%{q}%", q]
        sql += " ORDER BY device_system_name, code LIMIT ?"
        args.append(min(limit, 2000))
        return db.q(sql, args)

    @app.post("/api/collations", dependencies=dep)
    def coll_add(c: CollationIn):
        db.put_collation(c.kind, c.code, c.entity_id, c.driver_system_name, c.device_system_name)
        pipeline.retry(statuses=("unmapped",))
        return {"ok": True}

    @app.delete("/api/collations/{cid}", dependencies=dep)
    def coll_del(cid: int):
        db.x("DELETE FROM collations WHERE id=?", (cid,))
        return {"ok": True}

    @app.get("/api/unmapped", dependencies=dep)
    def unmapped():
        """Коды тестов, которые прибор присылает, а привязки нет — чтобы добавить в пару кликов."""
        return db.q("SELECT d.id device_id, d.name device, d.device_system_name, d.driver_system_name, "
                    "r.code, count(*) n, max(r.unit) unit FROM results r JOIN devices d ON d.id=r.device_id "
                    "WHERE r.status='unmapped' GROUP BY r.device_id, r.code ORDER BY n DESC")

    # ------------------------------------------------------------ импорт
    @app.post("/api/import/registry", dependencies=dep)
    async def import_registry(file: UploadFile = File(...)):
        text = (await file.read()).decode("utf-8-sig", errors="replace")
        try:
            res = importer.import_registry(db, text)
        except Exception as e:
            raise HTTPException(400, f"Не удалось разобрать XML: {e}")
        for d in db.devices():
            if d["enabled"] and d["id"] not in manager.runners:
                await manager.start(d["id"])
        return res

    @app.post("/api/import/default", dependencies=dep)
    async def import_default(files: list[UploadFile] = File(...)):
        out = {}
        for f in files:
            text = (await f.read()).decode("utf-8-sig", errors="replace")
            try:
                r = importer.import_default_file(db, f.filename or "", text)
            except Exception as e:
                raise HTTPException(400, f"{f.filename}: {e}")
            out[f.filename] = r[1] if r else "пропущен (ожидаются tests.json, mu.json, biomaterials.json)"
        pipeline.retry(statuses=("unmapped",))
        return out

    # ------------------------------------------------------------ журнал
    @app.get("/api/diag", dependencies=dep)
    def diag_tail(n: int = 200):
        """Хвост файла data/logs/labbridge.log (старты, нештатные завершения, зависания, ошибки)."""
        return {"dir": str(diag.logs_dir()), "lines": diag.tail(min(max(n, 1), 2000))}

    @app.get("/api/events", dependencies=dep)
    def events(level: str = "", device_id: int = 0, limit: int = 200):
        sql, args = "SELECT e.*, d.name device FROM events e LEFT JOIN devices d ON d.id=e.device_id WHERE 1=1", []
        if level:
            sql += " AND e.level=?"; args.append(level)
        else:
            sql += " AND e.level<>'debug'"
        if device_id:
            sql += " AND e.device_id=?"; args.append(device_id)
        sql += " ORDER BY e.id DESC LIMIT ?"
        args.append(min(limit, 1000))
        return db.q(sql, args)

    @app.get("/api/raw", dependencies=dep)
    def raw(device_id: int, limit: int = 200):
        return db.q("SELECT * FROM raw WHERE device_id=? ORDER BY id DESC LIMIT ?", (device_id, min(limit, 1000)))

    # ------------------------------------------------------------ настройки / Alpaca
    @app.get("/api/settings", dependencies=dep)
    def settings_get():
        return db.settings(mask=True)

    @app.put("/api/settings", dependencies=dep)
    def settings_put(values: dict):
        try:
            db.set_settings(values)
        except ValueError as e:
            raise HTTPException(400, str(e))
        alpaca._token = None
        return {"ok": True}

    @app.post("/api/alpaca/test", dependencies=dep)
    async def alpaca_test():
        try:
            return {"ok": True, "message": await alpaca.check()}
        except AlpacaError as e:
            return {"ok": False, "message": str(e)}

    @app.post("/api/alpaca/sync", dependencies=dep)
    async def alpaca_sync():
        """Скачать справочники из Alpaca для всех известных драйверов (экспериментально)."""
        drivers = sorted({d["driver_system_name"] for d in db.devices() if d["driver_system_name"]})
        done, errors = 0, []
        for drv in drivers:
            for kind in ("test", "mu", "biomaterial"):
                try:
                    for it in await alpaca.fetch_collations(kind, drv):
                        code = it.get("code") or it.get("Code")
                        eid = it.get("systementityid") or it.get("SystemEntityId")
                        if code and eid is not None:
                            db.put_collation(kind, str(code), int(eid), drv,
                                             it.get("devicesystemname") or it.get("DeviceSystemName") or "")
                            done += 1
                except AlpacaError as e:
                    errors.append(f"{kind}/{drv[:8]}: {e}")
        return {"imported": done, "errors": errors}

    return app

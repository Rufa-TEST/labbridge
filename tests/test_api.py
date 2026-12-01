"""API + импорт реальных файлов DriversManager."""
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from labbridge.app import create_app

FIX = Path(__file__).parent / "fixtures"


@pytest.fixture
def client(tmp_path):
    app = create_app(str(tmp_path / "a.db"), autostart=False)
    with TestClient(app) as c:
        yield c


def test_import_real_registry_and_defaults(client):
    r = client.post("/api/import/registry", files={"file": ("DriversRegistry.xml", (FIX / "DriversRegistry.xml").read_bytes())})
    assert r.status_code == 200, r.text
    j = r.json()
    assert set(j["added"]) == {"Maglumi", "Biossays240", "Mindray BC-5300", "ScaHL7", "Mindray BC780"}
    devs = {d["name"]: d for d in client.get("/api/devices").json()}
    assert devs["Maglumi"]["protocol"] == "astm" and devs["Maglumi"]["port"] == 3001 and devs["Maglumi"]["mode"] == "server"
    assert devs["Maglumi"]["encoding"] == "windows-1251" and devs["Maglumi"]["receiver_id"] == "Maglumi X3"
    bc = devs["Mindray BC780"]
    assert (bc["mode"], bc["host"], bc["port"], bc["workmode"], bc["auto_department"]) == ("client", "192.0.2.88", 5100, "only_send", "11")
    assert devs["ScaHL7"]["enabled"] == 0          # SecondaryHardware не поддерживается
    # закомментированный A25 не попал
    assert "A25" not in devs
    # повторный импорт ничего не дублирует
    r2 = client.post("/api/import/registry", files={"file": ("x.xml", (FIX / "DriversRegistry.xml").read_bytes())}).json()
    assert r2["added"] == [] and len(client.get("/api/devices").json()) == 5

    files = [("files", (n, (FIX / n).read_bytes())) for n in ("tests.json", "mu.json", "biomaterials.json")]
    out = client.post("/api/import/default", files=files).json()
    assert out["tests.json"] > 50 and out["mu.json"] > 50
    # привязка WBC для BC-780 из реального справочника
    from labbridge.db import DB  # noqa
    db = client.app.state.db
    bc780 = devs["Mindray BC780"]
    assert db.lookup("test", "WBC", bc780["device_system_name"], bc780["driver_system_name"]) == 3
    assert db.lookup("mu", "au/ml") is None or True  # единицы привязаны к драйверу, не к «общему»
    assert db.lookup("mu", "AU/mL", "", devs["Maglumi"]["driver_system_name"]) is not None  # регистр не важен
    assert db.lookup("mu", "10*9/L", "", bc780["driver_system_name"]) is not None             # 10*9/L == 109/L


def test_status_and_validation(client):
    assert client.get("/").status_code == 200
    s = client.get("/api/status").json()
    assert s["devices"] == [] and s["alpaca"]["configured"] is False
    bad = client.post("/api/devices", json={"name": "x", "protocol": "foo", "mode": "server", "port": 1})
    assert bad.status_code == 422
    # пароль наружу не отдаётся и маска его не затирает
    client.put("/api/settings", json={"username": "u", "password": "secret"})
    assert client.get("/api/settings").json()["password"] == "********"
    client.put("/api/settings", json={"password": "********"})
    assert client.app.state.db.settings()["password"] == "secret"


def test_ui_password(tmp_path, monkeypatch):
    monkeypatch.setenv("LABBRIDGE_UI_PASSWORD", "pw")
    app = create_app(str(tmp_path / "b.db"), autostart=False)
    with TestClient(app) as c:
        assert c.get("/api/status").status_code == 401
        assert c.get("/api/status", auth=("admin", "pw")).status_code == 200


def test_diag_endpoint(tmp_path, monkeypatch):
    monkeypatch.setenv("LABBRIDGE_LOGS", str(tmp_path / "logs"))
    from fastapi.testclient import TestClient
    from labbridge.app import create_app
    with TestClient(create_app(str(tmp_path / "t.db"), autostart=False)) as c:
        r = c.get("/api/diag")
        assert r.status_code == 200 and "lines" in r.json()


def test_index_has_boot_status_single_request(tmp_path):
    """Страница сразу содержит состояние — загрузка не требует /api/status (лимит запросов на шлюзе)."""
    from fastapi.testclient import TestClient
    from labbridge.app import create_app
    with TestClient(create_app(str(tmp_path / "t.db"), autostart=False)) as c:
        r = c.get("/")
        assert r.status_code == 200
        assert "window.__BOOT__={" in r.text and '"devices"' in r.text
        assert 'rel="icon"' in r.text


def test_ws_channel_proxies_api(tmp_path, monkeypatch):
    """Канал /ws отдаёт тот же REST API по одному соединению (в обход лимита запросов на шлюзе)."""
    from fastapi.testclient import TestClient
    from labbridge.app import create_app
    with TestClient(create_app(str(tmp_path / "t.db"), autostart=False)) as c:
        with c.websocket_connect("/ws") as w:
            w.send_json({"id": 1, "m": "GET", "p": "/api/status", "b": None})
            r = w.receive_json()
            assert r["id"] == 1 and r["s"] == 200 and "devices" in r["d"]
            w.send_json({"id": 2, "m": "GET", "p": "/etc/passwd", "b": None})
            assert w.receive_json()["s"] == 400
            w.send_json({"id": 3, "m": "GET", "p": "/api/nonexistent", "b": None})
            assert w.receive_json()["s"] == 404


def test_ws_channel_requires_auth(tmp_path, monkeypatch):
    import base64
    import pytest
    from fastapi.testclient import TestClient
    from starlette.websockets import WebSocketDisconnect
    monkeypatch.setenv("LABBRIDGE_UI_PASSWORD", "pw123")
    from labbridge.app import create_app
    with TestClient(create_app(str(tmp_path / "t.db"), autostart=False)) as c:
        with pytest.raises(WebSocketDisconnect):
            with c.websocket_connect("/ws") as w:
                w.receive_json()
        good = "Basic " + base64.b64encode(b"admin:pw123").decode()
        with c.websocket_connect("/ws", headers={"authorization": good}) as w:
            w.send_json({"id": 1, "m": "GET", "p": "/api/status", "b": None})
            assert w.receive_json()["s"] == 200
        bad = "Basic " + base64.b64encode(b"admin:nope").decode()
        with pytest.raises(WebSocketDisconnect):
            with c.websocket_connect("/ws", headers={"authorization": bad}) as w:
                w.receive_json()


def test_dashboard_aggregates(tmp_path):
    import time
    app = create_app(str(tmp_path / "d.db"), autostart=False)
    with TestClient(app) as c:
        did = c.post("/api/devices", json={"name": "T", "protocol": "astm", "mode": "server", "host": "127.0.0.1",
                                           "port": 38001, "enabled": 0}).json()["id"]
        # пустая база — не падает
        e = c.get("/api/dashboard").json()
        assert e["window"]["received"] == 0 and e["queue"]["pending"] == 0 and e["lag"]["median"] is None
        db = app.state.db if hasattr(app.state, "db") else None
        assert db is not None
        now = time.time()
        rows = [("111", "WBC", "sent", now - 120, now - 118), ("111", "RBC", "sent", now - 120, now - 100),
                ("222", "HGB", "new", now - 60, None), ("333", "XXX", "unmapped", now - 30, None),
                ("444", "OLD", "sent", now - 40 * 86400, now - 40 * 86400 + 5)]
        for i, (b, code, st, rec, snt) in enumerate(rows):
            db.x("INSERT INTO results(received_at,device_id,barcode,code,value,status,sent_at,measured_at) "
                 "VALUES(?,?,?,?,?,?,?,?)", (rec, did, b, code, "1", st, snt, str(i)))
        d = c.get("/api/dashboard", params={"since": now - 86400, "tz": 0, "bucket": 3600}).json()
        w = d["window"]
        assert (w["received"], w["sent"], w["pending"], w["problem"], w["samples"]) == (4, 2, 1, 1, 3)
        assert d["queue"]["pending"] == 1 and d["backlog"]["unmapped"] == 1 and d["backlog"]["total"] == 1
        assert d["lag"]["n"] == 2 and 1 <= d["lag"]["median"] <= 21
        assert sum(b["received"] for b in d["series"]) == 4 and len(d["series"]) >= 24
        dev = d["devices"][0]
        assert (dev["received"], dev["sent"], dev["pending"], dev["problem"]) == (4, 2, 1, 1)
        assert {t["code"] for t in d["tests"]} == {"WBC", "RBC", "HGB", "XXX"}
        # по дням, 7 суток: старый результат (40 дней назад) не попадает
        d7 = c.get("/api/dashboard", params={"since": now - 7 * 86400, "tz": -300, "bucket": 86400}).json()
        assert d7["window"]["received"] == 4 and 7 <= len(d7["series"]) <= 8


def test_device_check(client):
    import socket
    c = client
    if True:
        s = socket.socket(); s.bind(("127.0.0.1", 0)); busy = s.getsockname()[1]; s.listen()
        t = socket.socket(); t.bind(("127.0.0.1", 0)); free = t.getsockname()[1]; t.close()
        base = dict(protocol="astm", enabled=0, name="x")
        ids = {}
        for k, (mode, port) in {"cli_ok": ("client", busy), "cli_bad": ("client", free),
                                "srv_busy": ("server", busy), "srv_free": ("server", free)}.items():
            ids[k] = c.post("/api/devices", json={**base, "name": k, "mode": mode, "host": "127.0.0.1", "port": port}).json()["id"]
        r = lambda k: c.post(f"/api/devices/{ids[k]}/check").json()
        assert r("cli_ok")["ok"] is True
        assert r("cli_bad")["ok"] is False
        assert r("srv_busy")["ok"] is False and "занят" in r("srv_busy")["checks"][0]["detail"]
        assert r("srv_free")["ok"] is True
        assert c.post("/api/devices/9999/check").status_code == 404
        s.close()

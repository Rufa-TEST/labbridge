"""Сквозная проверка: эмулятор прибора по TCP → LabBridge → «Alpaca» (httpx.MockTransport)."""
import asyncio
import json

import httpx
import pytest

from labbridge import sim
from labbridge.app import create_app

pytestmark = pytest.mark.asyncio

DEV_SN, DRV_SN = "dev-1", "drv-1"


class FakeAlpaca:
    def __init__(self):
        self.saved: list[dict] = []
        self.orders = {"10093944": [{"id": 501, "tests": [{"testid": 43}, {"testid": 81}]}]}
        self.down = False
        self.logins = 0

    def handler(self, req: httpx.Request) -> httpx.Response:
        if self.down:
            raise httpx.ConnectError("down", request=req)
        path = req.url.path
        if path.endswith("/signIn"):
            self.logins += 1
            return httpx.Response(200, json={"token": "T1"})
        assert req.headers["authorization"] == "Bearer T1"
        body = json.loads(req.content or b"{}")
        if path.endswith("GetDriverDirectiveLinesByBarcodes"):
            lines = self.orders.get(body["Barcodes"][0], [])
            return httpx.Response(200, json={"lines": lines})
        if path.endswith("SaveDeviceResult"):
            self.saved.append(body)
            return httpx.Response(200, json={})
        return httpx.Response(404)


async def wait_for(cond, timeout=6):
    end = asyncio.get_event_loop().time() + timeout
    while asyncio.get_event_loop().time() < end:
        if cond():
            return True
        await asyncio.sleep(0.05)
    return False


@pytest.fixture
async def env(tmp_path):
    fake = FakeAlpaca()
    app = create_app(str(tmp_path / "t.db"), transport=httpx.MockTransport(fake.handler), autostart=False)
    db = app.state.db
    db.set_settings({"alpaca_url": "http://alpaca.test", "username": "u", "password": "p"})
    db.put_collation("test", "FSH II", 43, DRV_SN, DEV_SN)
    db.put_collation("test", "TEST II", 81, DRV_SN, DEV_SN)
    db.put_collation("mu", "ng/ml", 7, DRV_SN)
    async with app.router.lifespan_context(app):
        yield app, fake


def add_device(app, **kw):
    d = {"name": "Maglumi", "protocol": "astm", "mode": "server", "host": "127.0.0.1", "port": 0,
         "encoding": "windows-1251", "sender_id": "Lis", "receiver_id": "Maglumi X3", "workmode": "request",
         "device_system_name": DEV_SN, "driver_system_name": DRV_SN, "auto_department": "", "enabled": 1, "notes": ""}
    d.update(kw)
    return d


async def free_port():
    import socket
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p


async def test_astm_result_reaches_alpaca(env):
    app, fake = env
    port = await free_port()
    did = app.state.db.save_device(add_device(app, port=port))
    await app.state.manager.start(did)
    await wait_for(lambda: app.state.manager.runners[did].status == "listening")
    await sim.astm_send("127.0.0.1", port, sim.astm_result_records("10093944", [("TEST II", "1.73", "ng/mL")]), "maglumi")
    assert await wait_for(lambda: fake.saved)
    line = fake.saved[0]["DirectiveLines"][0]
    assert line["id"] == 501
    t = line["tests"][0]
    assert (t["testid"], t["value"], t["muid"]) == (81, "1.73", 7)
    row = app.state.db.q("SELECT status FROM results")[0]
    assert row["status"] == "sent"


async def test_raw_dialect_and_dedup(env):
    app, fake = env
    port = await free_port()
    did = app.state.db.save_device(add_device(app, port=port))
    await app.state.manager.start(did)
    await wait_for(lambda: app.state.manager.runners[did].status == "listening")
    recs = sim.astm_result_records("10093944", [("FSH II", "7,5", "mIU/mL")])
    await sim.astm_send("127.0.0.1", port, recs, "raw")
    await sim.astm_send("127.0.0.1", port, recs, "raw")  # повтор того же результата
    assert await wait_for(lambda: fake.saved)
    await asyncio.sleep(0.3)
    assert app.state.db.one("SELECT count(*) n FROM results")["n"] == 1
    assert fake.saved[0]["DirectiveLines"][0]["tests"][0]["value"] == "7.5"  # запятая → точка
    assert app.state.manager.runners[did].flavor == "raw"


async def test_unmapped_then_mapped_then_sent(env):
    app, fake = env
    port = await free_port()
    did = app.state.db.save_device(add_device(app, port=port))
    await app.state.manager.start(did)
    await wait_for(lambda: app.state.manager.runners[did].status == "listening")
    await sim.astm_send("127.0.0.1", port, sim.astm_result_records("10093944", [("HSV-1/2 IgG", "2.2", "")]), "maglumi")
    assert await wait_for(lambda: app.state.db.q("SELECT 1 FROM results WHERE status='unmapped'"))
    assert not fake.saved
    app.state.db.put_collation("test", "HSV-1/2 IgG", 81, DRV_SN, DEV_SN)
    app.state.pipeline.retry(statuses=("unmapped",))
    assert await wait_for(lambda: fake.saved)


async def test_no_order_is_kept(env):
    app, fake = env
    port = await free_port()
    did = app.state.db.save_device(add_device(app, port=port))
    await app.state.manager.start(did)
    await wait_for(lambda: app.state.manager.runners[did].status == "listening")
    await sim.astm_send("127.0.0.1", port, sim.astm_result_records("99999999", [("FSH II", "1", "")]), "maglumi")
    assert await wait_for(lambda: app.state.db.q("SELECT 1 FROM results WHERE status='no_order'"))


async def test_alpaca_down_queue_survives(env):
    app, fake = env
    fake.down = True
    port = await free_port()
    did = app.state.db.save_device(add_device(app, port=port))
    await app.state.manager.start(did)
    await wait_for(lambda: app.state.manager.runners[did].status == "listening")
    await sim.astm_send("127.0.0.1", port, sim.astm_result_records("10093944", [("FSH II", "7", "")]), "maglumi")
    assert await wait_for(lambda: app.state.db.q("SELECT 1 FROM results WHERE status='error'"))
    assert not fake.saved
    fake.down = False
    app.state.pipeline.retry()           # «Повторить» (или сработает backoff)
    assert await wait_for(lambda: fake.saved)
    assert app.state.db.one("SELECT status FROM results")["status"] == "sent"


async def test_order_query_reply(env):
    app, fake = env
    port = await free_port()
    did = app.state.db.save_device(add_device(app, port=port))
    await app.state.manager.start(did)
    await wait_for(lambda: app.state.manager.runners[did].status == "listening")
    got = await sim.astm_send("127.0.0.1", port, ["H|\\^&", "Q|1|^10093944||ALL||||||||O", "L|1|N"], "maglumi", wait_reply=3)
    text = b"".join(got).decode("windows-1251")
    assert "O|1|10093944" in text and "^^^FSH II" in text and "^^^TEST II" in text
    got = await sim.astm_send("127.0.0.1", port, ["H|\\^&", "Q|1|^55555555||ALL||||||||O", "L|1|N"], "maglumi", wait_reply=3)
    assert "L|1|I" in b"".join(got).decode("windows-1251")


async def test_hl7_client_mode_with_reconnect(env):
    """BC-780: LabBridge сам подключается к прибору (client) — и переживает его отсутствие."""
    app, fake = env
    port = await free_port()
    db = app.state.db
    db.put_collation("test", "WBC", 43, DRV_SN, DEV_SN)
    fake.orders["10000001"] = [{"id": 700, "tests": [{"testid": 43}]}]
    did = db.save_device(add_device(app, name="BC780", protocol="hl7", mode="client", port=port,
                                    workmode="only_send", encoding="utf-8", receiver_id="Mindray"))
    await app.state.manager.start(did)               # прибора ещё нет — не должно падать
    await wait_for(lambda: app.state.manager.runners[did].status == "error")
    acks: list[str] = []

    async def analyzer(reader, writer):  # поднимаем «прибор» позже
        from labbridge.protocols import hl7
        writer.write(hl7.wrap(sim.hl7_oru("10000001", [("WBC", "7.70", "10*9/L")])))
        await writer.drain()
        dec = hl7.MllpDecoder()
        data = await asyncio.wait_for(reader.read(4096), 5)
        acks.extend(b.decode() for b in dec.feed(data))
        writer.close()

    srv = await asyncio.start_server(analyzer, "127.0.0.1", port)
    assert await wait_for(lambda: fake.saved, timeout=10)
    assert acks and "MSA|AA|1" in acks[0]
    srv.close()
    # журнал не засорён повторами ошибок подключения
    errs = db.q("SELECT count(*) n FROM events WHERE level='error' AND kind='state'")[0]["n"]
    assert errs <= 2


async def test_session_survives_keepalive_failure(env, monkeypatch):
    """Регрессия: неожиданный сбой в сессии (на Windows был AttributeError: ioctl) не должен
    убивать прибор — сессия закрывается, раннер остаётся и принимает следующее подключение."""
    from labbridge import devices

    def boom(sock):
        raise AttributeError("'TransportSocket' object has no attribute 'ioctl'")
    app, fake = env
    port = await free_port()
    did = app.state.db.save_device(add_device(app, port=port))
    await app.state.manager.start(did)
    await wait_for(lambda: app.state.manager.runners[did].status == "listening")
    monkeypatch.setattr(devices, "set_keepalive", boom)
    try:
        await sim.astm_send("127.0.0.1", port, sim.astm_result_records("10093944", [("TEST II", "1.7", "")]), "maglumi")
    except (ConnectionError, OSError, asyncio.TimeoutError, asyncio.IncompleteReadError):
        pass                                             # сессия закрыта из-за сбоя — это нормально
    assert await wait_for(lambda: app.state.db.q("SELECT 1 FROM events WHERE kind='session'"))
    assert app.state.manager.runners[did].status in ("listening", "connected")   # раннер жив
    monkeypatch.undo()                                   # «починили» — данные снова идут
    await sim.astm_send("127.0.0.1", port, sim.astm_result_records("10093944", [("TEST II", "1.73", "ng/mL")]), "maglumi")
    assert await wait_for(lambda: fake.saved)


async def test_real_keepalive_does_not_break_connection(env):
    """Настоящий set_keepalive на живом asyncio-сокете: соединение остаётся рабочим."""
    app, fake = env
    port = await free_port()
    did = app.state.db.save_device(add_device(app, port=port))
    await app.state.manager.start(did)
    await wait_for(lambda: app.state.manager.runners[did].status == "listening")
    await sim.astm_send("127.0.0.1", port, sim.astm_result_records("10093944", [("TEST II", "1.73", "ng/mL")]), "maglumi")
    assert await wait_for(lambda: fake.saved)
    assert not app.state.db.q("SELECT 1 FROM events WHERE kind='session'")


async def test_result_saved_when_instrument_closes_right_after_eot(env):
    """EOT и конец соединения приходят в одном чтении — результат не должен пропасть."""
    from labbridge.protocols import astm
    app, fake = env
    did = app.state.db.save_device(add_device(app, port=0, enabled=0))
    runner = app.state.manager.runners.get(did) or __import__("labbridge.devices", fromlist=["x"]).DeviceRunner(
        app.state.db.device(did), app.state.db, app.state.pipeline, app.state.alpaca)
    recs = sim.astm_result_records("10093944", [("TEST II", "1.73", "ng/mL")])
    blob = bytes([astm.ENQ]) + b"".join(astm.build_frames(recs, "windows-1251", "maglumi")) + bytes([astm.EOT])
    reader = asyncio.StreamReader()
    reader.feed_data(blob)
    reader.feed_eof()

    class W:
        def write(self, d): pass
        async def drain(self): pass
        def close(self): pass
        def is_closing(self): return False
    W.get_extra_info = lambda self, k: None
    await runner._session(reader, W())
    await asyncio.sleep(0.05)
    assert app.state.db.q("SELECT id FROM results")


async def test_poison_barcode_does_not_block_queue(env, monkeypatch):
    app, fake = env
    pl = app.state.pipeline
    db = app.state.db
    did = db.save_device(add_device(app, port=0, enabled=0))
    db.add_results(did, [{"barcode": "BAD", "code": "TEST II", "value": "1"},
                         {"barcode": "10093944", "code": "TEST II", "value": "2"}])
    orig = pl._process_group

    async def boom(dev, barcode, rs):
        if barcode == "BAD":
            raise KeyError("id")
        return await orig(dev, barcode, rs)
    monkeypatch.setattr(pl, "_process_group", boom)
    await pl.process_due()
    st = {r["barcode"]: r["status"] for r in db.q("SELECT barcode,status FROM results")}
    assert st["10093944"] == "sent" and st["BAD"] == "error"


async def test_settings_validation_and_retry_keeps_sent(env):
    app, fake = env
    db, pl = app.state.db, app.state.pipeline
    with pytest.raises(ValueError):
        db.set_settings({"max_attempts": "abc"})
    with pytest.raises(ValueError):
        db.set_settings({"raw_keep_days": "0"})
    did = db.save_device(add_device(app, port=0, enabled=0))
    db.add_results(did, [{"barcode": "1", "code": "A", "value": "1"}])
    rid = db.q("SELECT id FROM results")[0]["id"]
    db.x("UPDATE results SET status='sent' WHERE id=?", (rid,))
    pl.retry([rid])
    assert db.q("SELECT status FROM results")[0]["status"] == "sent"

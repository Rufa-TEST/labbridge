"""Менеджер приборов: TCP-сервер/клиент, автопереподключение, сессии ASTM и HL7/MLLP."""
from __future__ import annotations

import asyncio
import socket
import sys
import time
from typing import Callable

from .alpaca import AlpacaClient, AlpacaError, jget
from .db import DB
from .pipeline import Pipeline
from .protocols import astm, hl7

CTRL = {0x02: "<STX>", 0x03: "<ETX>", 0x04: "<EOT>", 0x05: "<ENQ>", 0x06: "<ACK>",
        0x15: "<NAK>", 0x17: "<ETB>", 0x0B: "<VT>", 0x1C: "<FS>", 0x0D: "<CR>\n", 0x0A: ""}


def printable(data: bytes, enc: str) -> str:
    try:
        txt = data.decode(enc, errors="replace")
    except LookupError:
        txt = data.decode("utf-8", errors="replace")
    return "".join(CTRL.get(ord(c), c) if ord(c) < 32 else c for c in txt)


def set_keepalive(sock) -> None:
    """Обнаружение «мёртвых» соединений без ping-кадров (вместо RedCorona Ping в DM).

    asyncio отдаёт обёртку TransportSocket (без ioctl) — поэтому оборачиваем тот же дескриптор
    настоящим socket.socket и отцепляем (detach), чтобы не закрыть соединение. Ошибки не фатальны.
    """
    if sock is None:
        return
    raw = None
    try:
        raw = socket.socket(fileno=sock.fileno())
        raw.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        if sys.platform == "win32":
            raw.ioctl(socket.SIO_KEEPALIVE_VALS, (1, 30_000, 10_000))  # вкл, 30с простоя, 10с интервал
        else:
            for name, val in (("TCP_KEEPIDLE", 30), ("TCP_KEEPINTVL", 10), ("TCP_KEEPCNT", 3)):
                if hasattr(socket, name):
                    raw.setsockopt(socket.IPPROTO_TCP, getattr(socket, name), val)
    except Exception:  # keepalive — оптимизация, не причина ронять связь с прибором
        pass
    finally:
        if raw is not None:
            raw.detach()


class DeviceRunner:
    def __init__(self, cfg: dict, db: DB, pipeline: Pipeline, alpaca: AlpacaClient):
        self.cfg, self.db, self.pipeline, self.alpaca = cfg, db, pipeline, alpaca
        self.id = cfg["id"]
        self.status = "stopped"       # stopped | listening | connecting | connected | error
        self.peer = ""
        self.since = time.time()
        self.last_rx: float | None = None
        self.rx_msgs = 0
        self.results_in = 0
        self.reconnects = 0
        self.last_error = ""
        self.flavor = "standard"      # диалект ASTM, в котором прибор с нами говорит
        self._task: asyncio.Task | None = None
        self._server: asyncio.AbstractServer | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._acks: asyncio.Queue = asyncio.Queue()
        self._tasks: set[asyncio.Task] = set()

    # ---------------------------------------------------------- жизненный цикл
    def _set(self, status: str, err: str = "", log: bool = True) -> None:
        if status != self.status:
            self.since = time.time()
            if log:
                lvl = "error" if status == "error" else "info"
                self.db.event(lvl, "state", f"{self.cfg['name']}: {self.status} → {status}"
                              + (f" ({err})" if err else ""), self.id)
        self.status = status
        if err:
            self.last_error = err

    def start(self) -> None:
        if self._task and not self._task.done():
            return
        self._task = asyncio.create_task(self._run(), name=f"dev-{self.id}")

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
        if self._server:
            self._server.close()
        if self._writer:
            self._writer.close()
        for t in list(self._tasks):
            t.cancel()
        if self._task:
            try:
                await self._task
            except (asyncio.CancelledError, Exception):
                pass
        self._set("stopped", log=False)
        self._task = self._server = self._writer = None

    async def _run(self) -> None:
        try:
            if self.cfg["mode"] == "server":
                await self._run_server()
            else:
                await self._run_client()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self._set("error", f"{type(e).__name__}: {e}")

    async def _run_server(self) -> None:
        host = self.cfg["host"] or "0.0.0.0"
        if host.lower() == "localhost":
            host = "127.0.0.1"
        while True:
            try:
                self._server = await asyncio.start_server(self._on_client, host, int(self.cfg["port"]))
                break
            except OSError as e:  # порт занят (старый DM ещё работает?) — пробуем снова, не падаем
                self._set("error", f"Порт {self.cfg['port']} недоступен: {e}")
                await asyncio.sleep(10)
        self._set("listening")
        await self._server.serve_forever()

    async def _on_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if self._writer and not self._writer.is_closing():  # новое подключение вытесняет старое
            self._writer.close()
        self.peer = ":".join(map(str, writer.get_extra_info("peername")[:2]))
        self._set("connected")
        try:
            await self._session(reader, writer)
        finally:
            if self._writer is None:        # вытесненная сессия не сбрасывает статус новой
                if self.status == "connected":
                    self._set("listening")
                self.peer = ""

    async def _run_client(self) -> None:
        delay = 2.0
        first_fail = True
        while True:
            self._set("connecting", log=first_fail)
            try:
                reader, writer = await asyncio.wait_for(
                    asyncio.open_connection(self.cfg["host"], int(self.cfg["port"])), timeout=10)
            except (OSError, asyncio.TimeoutError) as e:
                # В журнал — только первая неудача подряд, а не каждые 4 секунды как у DM
                if first_fail:
                    self._set("error", f"Нет соединения с {self.cfg['host']}:{self.cfg['port']}: {e or 'таймаут'}")
                    first_fail = False
                else:
                    self.last_error = f"{e or 'таймаут'}"
                self.status = "error"
                self.reconnects += 1
                await asyncio.sleep(delay)
                delay = min(delay * 1.7, 60)
                continue
            delay, first_fail = 2.0, True
            self.peer = f"{self.cfg['host']}:{self.cfg['port']}"
            self._set("connected")
            try:
                await self._session(reader, writer)
            finally:
                self.peer = ""
            self.reconnects += 1
            await asyncio.sleep(2)

    # ---------------------------------------------------------- сессия
    async def _session(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._writer = writer
        try:
            set_keepalive(writer.get_extra_info("socket"))
            if self.cfg["protocol"] == "astm":
                await self._astm_loop(reader, writer)
            else:
                await self._hl7_loop(reader, writer)
        except (ConnectionError, asyncio.IncompleteReadError, OSError) as e:
            self.db.event("warn", "conn", f"{self.cfg['name']}: соединение разорвано: {e}", self.id)
        except asyncio.CancelledError:
            raise
        except Exception as e:  # неожиданный сбой — в журнал и дальше работаем (раннер не умирает)
            self.db.event("error", "session", f"{self.cfg['name']}: сбой сессии: {type(e).__name__}: {e}", self.id)
        finally:
            if self._writer is writer:      # новая сессия могла уже вытеснить нас — её не трогаем
                for t in list(self._tasks):
                    t.cancel()
                self._writer = None
            try:
                writer.close()
            except Exception:
                pass

    def _rx(self, data: bytes) -> None:
        self.last_rx = time.time()
        self.db.raw(self.id, "rx", printable(data, self.cfg["encoding"]))

    async def _tx(self, writer: asyncio.StreamWriter, data: bytes) -> None:
        self.db.raw(self.id, "tx", printable(data, self.cfg["encoding"]))
        writer.write(data)
        await writer.drain()

    def _spawn(self, coro) -> None:
        t = asyncio.create_task(coro)
        self._tasks.add(t)
        t.add_done_callback(self._tasks.discard)

    # ---- ASTM
    async def _astm_loop(self, reader, writer) -> None:
        dec, asm = astm.FrameDecoder(), astm.MessageAssembler()
        bad_warned = False
        last_num, last_final = None, None
        while True:
            try:
                data = await asyncio.wait_for(reader.read(4096), timeout=0.25 if dec.pending else None)
            except asyncio.TimeoutError:
                events = dec.flush()
                data = None
            else:
                if not data:
                    return
                self._rx(data)
                events = dec.feed(data)
            for ev in events:
                kind = ev[0]
                if kind == "enq":
                    asm, last_num = astm.MessageAssembler(), None   # новая передача — чистое состояние
                    await self._tx(writer, bytes([astm.ACK]))
                elif kind == "frame":
                    fr: astm.Frame = ev[1]
                    self.flavor = fr.flavor if fr.ok else self.flavor
                    if not fr.ok and not bad_warned:
                        bad_warned = True
                        self.db.event("warn", "checksum", f"{self.cfg['name']}: неверная контрольная сумма кадра "
                                      "(принимаем, ACK отправлен)", self.id)
                    if fr.number == last_num and fr.number != 0 and fr.final is last_final:
                        pass  # повтор кадра (наш ACK опоздал) — подтверждаем, но не добавляем второй раз
                    else:
                        asm.add(fr)
                    last_num, last_final = fr.number, fr.final
                    await self._tx(writer, bytes([astm.ACK]))
                elif kind == "eot":
                    text = asm.take(self.cfg["encoding"])
                    if text.strip():
                        self.rx_msgs += 1
                        # сохраняем результаты СРАЗУ (синхронно): прибор мог закрыть соединение
                        # сразу после EOT, и фоновая задача была бы отменена вместе с сессией
                        queries = self._astm_ingest(text)
                        if queries:
                            self._spawn(self._astm_answer(writer, queries))
                elif kind in ("ack", "nak"):
                    self._acks.put_nowait(kind)

    def _astm_ingest(self, text: str) -> list[str]:
        """Разбор и сохранение результатов (синхронно). Возвращает штрихкоды из запросов прибора."""
        try:
            msg = astm.interpret(astm.parse_records(text))
            if msg.results:
                items = [{"barcode": r.barcode, "code": r.code, "value": r.value, "unit": r.unit,
                          "ref_range": r.ref_range, "flags": r.flags, "measured_at": r.timestamp}
                         for r in msg.results if r.barcode]
                skipped = [r for r in msg.results if not r.barcode]
                if skipped:
                    self.db.event("warn", "no_barcode", f"{self.cfg['name']}: {len(skipped)} рез. без штрихкода "
                                  f"пропущено (первый: {skipped[0].code}={skipped[0].value})", self.id)
                self.results_in += self.pipeline.ingest(self.id, items)
            return [bc for q in msg.queries for bc in q.barcodes]
        except Exception as e:
            self.db.event("error", "astm", f"{self.cfg['name']}: ошибка обработки сообщения: {type(e).__name__}: {e}",
                          self.id)
            return []

    async def _astm_answer(self, writer, barcodes: list[str]) -> None:
        try:
            for bc in barcodes:
                await self._astm_answer_query(writer, bc)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self.db.event("error", "astm", f"{self.cfg['name']}: ошибка ответа на запрос: {type(e).__name__}: {e}",
                          self.id)

    async def _astm_answer_query(self, writer, barcode: str) -> None:
        cfg = self.cfg
        sender, receiver = cfg["sender_id"] or "Lis", cfg["receiver_id"] or cfg["name"]
        codes: list[str] = []
        if cfg["workmode"] == "request" and cfg["device_system_name"]:
            try:
                lines = await self.alpaca.lines_by_barcode(cfg["device_system_name"], barcode)
                for ln in lines:
                    for t in jget(ln, "tests", default=[]) or []:
                        tid = jget(t, "testid")
                        if tid is not None:
                            codes += self.db.reverse_test_codes(int(tid), cfg["device_system_name"],
                                                                 cfg["driver_system_name"])[:1]
            except AlpacaError as e:
                self.db.event("error", "order", f"{cfg['name']}: заказ {barcode} не получен: {e}", self.id)
                return  # не отвечаем ложным «нет заказа» при сбое связи — прибор повторит запрос
        codes = list(dict.fromkeys(codes))
        recs = (astm.build_order_reply(sender, receiver, barcode, codes) if codes
                else astm.build_no_order_reply(sender, receiver))
        self.db.event("info", "order", f"{cfg['name']}: запрос {barcode} → "
                      + (f"тестов: {len(codes)}" if codes else "заказа нет"), self.id)
        await self._astm_send(writer, recs)

    async def _astm_send(self, writer, records: list[str]) -> None:
        while not self._acks.empty():
            self._acks.get_nowait()
        await self._tx(writer, bytes([astm.ENQ]))
        if not await self._wait_ack():
            self.db.event("warn", "tx", f"{self.cfg['name']}: прибор не ответил на ENQ", self.id)
            return
        for fr in astm.build_frames(records, self.cfg["encoding"], self.flavor):
            await self._tx(writer, fr)
            if not await self._wait_ack():
                self.db.event("warn", "tx", f"{self.cfg['name']}: нет ACK на кадр", self.id)
                break
        await self._tx(writer, bytes([astm.EOT]))

    async def _wait_ack(self, timeout: float = 15) -> bool:
        try:
            return (await asyncio.wait_for(self._acks.get(), timeout)) == "ack"
        except asyncio.TimeoutError:
            return False

    # ---- HL7 / MLLP
    async def _hl7_loop(self, reader, writer) -> None:
        dec = hl7.MllpDecoder()
        enc = self.cfg["encoding"]
        while True:
            data = await reader.read(8192)
            if not data:
                return
            self._rx(data)
            for blob in dec.feed(data):
                self.rx_msgs += 1
                try:
                    msg = hl7.parse(blob.decode(enc, errors="replace"))
                    mtype = msg.type
                    code, text = "AA", "Message accepted"
                    if mtype.startswith("ORU"):
                        items = [{"barcode": r.barcode, "code": r.code, "value": r.value, "unit": r.unit,
                                  "ref_range": r.ref_range, "flags": r.flags, "measured_at": r.timestamp}
                                 for r in hl7.extract_results(msg) if r.barcode]
                        self.results_in += self.pipeline.ingest(self.id, items)
                    elif mtype.startswith("QRY") or mtype.startswith("QBP"):
                        self.db.event("warn", "hl7", f"{self.cfg['name']}: запрос заказов по HL7 ({mtype}) "
                                      "пока не поддерживается", self.id)
                        code, text = "AR", "Query not supported"
                    ack = hl7.build_ack(msg, self.cfg["sender_id"] or "LIS",
                                        self.cfg["receiver_id"] or "LIS", code, text)
                    await self._tx(writer, hl7.wrap(ack, enc))
                except Exception as e:
                    self.db.event("error", "hl7", f"{self.cfg['name']}: ошибка разбора: {type(e).__name__}: {e}", self.id)

    def info(self) -> dict:
        return {"id": self.id, "status": self.status, "peer": self.peer, "since": self.since,
                "last_rx": self.last_rx, "rx_msgs": self.rx_msgs, "results_in": self.results_in,
                "reconnects": self.reconnects, "last_error": self.last_error, "flavor": self.flavor}


class Manager:
    def __init__(self, db: DB, pipeline: Pipeline, alpaca: AlpacaClient):
        self.db, self.pipeline, self.alpaca = db, pipeline, alpaca
        self.runners: dict[int, DeviceRunner] = {}

    async def start_all(self) -> None:
        for d in self.db.devices():
            if d["enabled"]:
                await self.start(d["id"])

    async def start(self, did: int) -> None:
        await self.stop(did)
        d = self.db.device(did)
        if d and d["enabled"]:
            r = DeviceRunner(d, self.db, self.pipeline, self.alpaca)
            self.runners[did] = r
            r.start()

    async def stop(self, did: int) -> None:
        r = self.runners.pop(did, None)
        if r:
            await r.stop()

    async def stop_all(self) -> None:
        for did in list(self.runners):
            await self.stop(did)

    def infos(self) -> dict[int, dict]:
        return {i: r.info() for i, r in self.runners.items()}

    async def check(self, did: int) -> dict | None:
        d = self.db.device(did)
        return await check_device(d, self.runners.get(did)) if d else None


async def check_device(cfg: dict, runner: "DeviceRunner | None") -> dict:
    """Проверка связи. Ничего не отправляет прибору и не трогает рабочую сессию:
    клиентский режим — короткое TCP-подключение и сразу закрытие (если сессия уже
    открыта — просто сообщаем об этом); серверный — смотрим, слушает ли порт и есть ли
    прибор на линии; если драйвер выключен — пробуем занять порт и тут же освобождаем."""
    t0 = time.time()
    port = int(cfg["port"])
    checks: list[dict] = []

    def add(name: str, ok: bool | None, detail: str = "") -> None:
        checks.append({"name": name, "ok": ok, "detail": detail})

    if cfg["mode"] == "client":
        host = cfg["host"]
        if runner and runner.status == "connected":
            add("Сессия", True, f"установлена с {runner.peer}, данные: "
                + (f"{int(time.time() - runner.last_rx)} с назад" if runner.last_rx else "ещё не было"))
        else:
            try:
                t1 = time.time()
                _, w = await asyncio.wait_for(asyncio.open_connection(host, port), timeout=5)
                ms = int((time.time() - t1) * 1000)
                w.close()
                try:
                    await w.wait_closed()
                except Exception:
                    pass
                add("TCP-подключение", True, f"{host}:{port} отвечает за {ms} мс")
            except asyncio.TimeoutError:
                add("TCP-подключение", False, f"{host}:{port}: таймаут 5 с (прибор выключен или нет маршрута)")
            except OSError as e:
                add("TCP-подключение", False, f"{host}:{port}: {e.strerror or e}")
    else:
        if runner and runner.status in ("listening", "connected"):
            add("Порт", True, f"слушаем {cfg['host'] or '0.0.0.0'}:{port}")
            if runner.status == "connected":
                add("Прибор на линии", True, f"{runner.peer}, данные: "
                    + (f"{int(time.time() - runner.last_rx)} с назад" if runner.last_rx else "ещё не было"))
            else:
                add("Прибор на линии", None, "не подключён — ждём подключения прибора")
        else:
            host = cfg["host"] or "0.0.0.0"
            if host.lower() == "localhost":
                host = "127.0.0.1"
            try:
                srv = await asyncio.start_server(lambda r, w: w.close(), host, port)
                srv.close()
                await srv.wait_closed()
                add("Порт", True, f"{host}:{port} свободен (драйвер выключен или остановлен)")
            except OSError as e:
                add("Порт", False, f"{host}:{port} занят: {e.strerror or e} — возможно, работает старый DM")
    ok = all(c["ok"] is not False for c in checks)
    return {"ok": ok, "mode": cfg["mode"], "ms": int((time.time() - t0) * 1000), "checks": checks}

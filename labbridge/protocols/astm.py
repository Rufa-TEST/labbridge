"""ASTM E1394 / LIS2-A2: кадрирование, разбор записей, сборка ответов.

Контрольная сумма: сумма байт от номера кадра до ETX/ETB включительно, mod 256, 2 hex-символа.
Парсер терпимо относится к реальным приборам: CR перед ETX может отсутствовать,
регистр hex в checksum любой.
"""
from __future__ import annotations

from dataclasses import dataclass, field

STX, ETX, EOT, ENQ, ACK, NAK, ETB, CR, LF = 0x02, 0x03, 0x04, 0x05, 0x06, 0x15, 0x17, 0x0D, 0x0A
MAX_FRAME_TEXT = 240


HEX = b"0123456789ABCDEFabcdef"
ALT_OFFSET = 0x30  # Maglumi X3: checksum = (сумма + 0x30) mod 256 — подтверждено по 3404 кадрам из логов

FLAVORS = ("standard", "maglumi", "raw")


def checksum(data: bytes, offset: int = 0) -> bytes:
    return b"%02X" % ((sum(data) + offset) & 0xFF)


def build_frame(num: int, text: bytes, last: bool = True, flavor: str = "standard") -> bytes:
    end = bytes([ETX if last else ETB])
    if flavor == "raw":  # Biossays 240: STX текст ETX, без номера и суммы
        return bytes([STX]) + text + end
    body = bytes([ord(str(num % 8))]) + text + end
    off = ALT_OFFSET if flavor == "maglumi" else 0
    return bytes([STX]) + body + checksum(body, off) + b"\r\n"


def build_frames(records: list[str], encoding: str = "utf-8", flavor: str = "standard") -> list[bytes]:
    """Список записей -> список кадров (длинные записи режутся на ETB-кадры)."""
    text = ("\r".join(records) + "\r").encode(encoding, errors="replace")
    if flavor == "raw":
        return [build_frame(1, text, True, "raw")]
    chunks = [text[i:i + MAX_FRAME_TEXT] for i in range(0, len(text), MAX_FRAME_TEXT)] or [b""]
    return [build_frame(i + 1, ch, i == len(chunks) - 1, flavor) for i, ch in enumerate(chunks)]


@dataclass
class Frame:
    number: int
    text: bytes
    final: bool
    checksum: str  # std | alt | none | bad

    @property
    def ok(self) -> bool:
        return self.checksum != "bad"

    @property
    def flavor(self) -> str:
        return {"std": "standard", "alt": "maglumi", "none": "raw"}.get(self.checksum, "standard")


class FrameDecoder:
    """Потоковый разборщик: подаём байты -> получаем события.

    События: ("enq",), ("eot",), ("ack",), ("nak",), ("frame", Frame), ("junk", bytes)
    Кадр без контрольной суммы (ETX сразу за текстом) распознаётся либо по следующему
    байту (не hex), либо по flush() после паузы в потоке — прибор в этот момент ждёт ACK.
    """

    def __init__(self) -> None:
        self.buf = bytearray()

    @property
    def pending(self) -> bool:
        return bool(self.buf)

    MAX_BUF = 64 * 1024

    def feed(self, data: bytes) -> list[tuple]:
        self.buf.extend(data)
        events = self._drain(flush=False)
        if len(self.buf) > self.MAX_BUF:      # незавершённый «кадр» без конца — мусор, не копим бесконечно
            self.buf.clear()
        return events

    def flush(self) -> list[tuple]:
        return self._drain(flush=True)

    def _drain(self, flush: bool) -> list[tuple]:
        events: list[tuple] = []
        while self.buf:
            b = self.buf[0]
            if b in (ENQ, EOT, ACK, NAK):
                del self.buf[0]
                events.append(({ENQ: "enq", EOT: "eot", ACK: "ack", NAK: "nak"}[b],))
            elif b == STX:
                end = -1
                for i in range(1, len(self.buf)):
                    if self.buf[i] in (ETX, ETB):
                        end = i
                        break
                if end < 0:
                    break  # кадр ещё не закончился
                after = bytes(self.buf[end + 1:end + 3])
                body = bytes(self.buf[1:end + 1])
                if len(after) == 2 and all(c in HEX for c in after):
                    cks = after.upper()
                    if cks == checksum(body):
                        kind = "std"
                    elif cks == checksum(body, ALT_OFFSET):
                        kind = "alt"
                    else:
                        kind = "bad"
                    consumed = end + 3
                elif (after and after[0] not in HEX) or flush or (len(after) == 2):
                    kind, consumed = "none", end + 1
                else:
                    break  # возможно, checksum ещё в пути
                while consumed < len(self.buf) and self.buf[consumed] in (CR, LF):
                    consumed += 1
                del self.buf[:consumed]
                text = body[:-1]
                num = 0
                if text and 0x30 <= text[0] <= 0x39:  # номер кадра (записи начинаются с буквы)
                    num, text = text[0] - 0x30, text[1:]
                events.append(("frame", Frame(num, text, body[-1] == ETX, kind)))
            else:
                del self.buf[0]
                if b not in (CR, LF):
                    events.append(("junk", bytes([b])))
        return events


class MessageAssembler:
    """Склеивает кадры сессии (ENQ..EOT) в текст записей.

    Кадр с ETB продолжается в следующем; после финального кадра (ETX) ставим CR,
    если прибор его не прислал (Maglumi шлёт по одной записи на кадр без CR).
    """

    def __init__(self) -> None:
        self.parts: list[bytes] = []
        self.cur = bytearray()

    def add(self, fr: Frame) -> None:
        self.cur.extend(fr.text)
        if fr.final:
            if not self.cur.endswith(b"\r"):
                self.cur.extend(b"\r")
            self.parts.append(bytes(self.cur))
            self.cur = bytearray()

    def take(self, encoding: str = "utf-8") -> str:
        if self.cur:  # оборванный ETB-хвост не теряем
            self.parts.append(bytes(self.cur) + b"\r")
            self.cur = bytearray()
        data, self.parts = b"".join(self.parts), []
        try:
            return data.decode(encoding)
        except UnicodeDecodeError:
            return data.decode(encoding, errors="replace")


# ---------------------------------------------------------------- записи

@dataclass
class Record:
    type: str
    fields: list[str]          # fields[0] — тип записи, как в стандарте (H, P, O...)
    raw: str = ""

    def get(self, n: int, default: str = "") -> str:
        """n — номер поля по стандарту (1-based, как «O.3»)."""
        return self.fields[n - 1] if 0 < n <= len(self.fields) else default


def parse_records(text: str, field_delim: str = "|") -> list[Record]:
    recs = []
    for line in text.replace("\n", "\r").split("\r"):
        line = line.strip("\x00 ")
        if not line:
            continue
        if line[0].isdigit() and len(line) > 1 and line[1].isalpha() and line[1].isupper():
            line = line[1:]  # номер кадра попал в текст (бывает у слепленных логов)
        if line[0] == "H" and len(line) > 1:
            field_delim = line[1]
        recs.append(Record(line[0], line.split(field_delim), line))
    return recs


def comp(value: str, n: int, delim: str = "^") -> str:
    parts = value.split(delim)
    return parts[n - 1] if 0 < n <= len(parts) else ""


@dataclass
class AstmResult:
    barcode: str
    code: str
    value: str
    unit: str = ""
    ref_range: str = ""
    flags: str = ""
    timestamp: str = ""
    patient_id: str = ""


@dataclass
class AstmQuery:
    barcodes: list[str] = field(default_factory=list)


@dataclass
class AstmMessage:
    results: list[AstmResult] = field(default_factory=list)
    queries: list[AstmQuery] = field(default_factory=list)


def interpret(records: list[Record]) -> AstmMessage:
    """Records -> результаты (R) и запросы заказов (Q).

    Штрихкод пробы берём из O.3 (SpecimenId) — так же настроен DM
    (BiomaterialIDField/SpecimenIDField = SpecimenId). Если пусто — O.4.
    """
    msg = AstmMessage()
    barcode = patient = ""
    for r in records:
        if r.type == "P":
            patient = r.get(4) or r.get(3)
        elif r.type == "O":
            barcode = (r.get(3) or r.get(4)).split("^")[0].strip()
        elif r.type == "R":
            test_id = r.get(3)
            code = comp(test_id, 4) or comp(test_id, 1) or test_id
            value = r.get(4).strip()
            if not code or value == "":
                continue
            msg.results.append(AstmResult(
                barcode=barcode, code=code.strip(), value=value, unit=r.get(5).strip(),
                ref_range=r.get(6).strip(), flags=r.get(7).strip(),
                timestamp=(r.get(13) or r.get(12)).strip(), patient_id=patient))
        elif r.type == "Q":
            rng = r.get(3)
            ids = [comp(x, 2) or comp(x, 1) for x in rng.split("\\") if x]
            ids = [i.strip() for i in ids if i.strip() and i.strip().upper() != "ALL"]
            if ids:
                msg.queries.append(AstmQuery(ids))
    return msg


# --------------------------------------------------------------- ответы

def _ts() -> str:
    from datetime import datetime
    return datetime.now().strftime("%Y%m%d%H%M%S")


def build_order_reply(sender: str, receiver: str, barcode: str, tests: list[str],
                      patient_name: str = "", patient_id: str = "") -> list[str]:
    """Ответ на запрос: H, P, O(тесты), L. tests — коды прибора."""
    univ = "\\".join(f"^^^{t}" for t in tests)
    return [
        f"H|\\^&||{sender}|{receiver}|||||{receiver}||P|E1394-97|{_ts()}",
        f"P|1||{patient_id}||{patient_name}",
        f"O|1|{barcode}||{univ}|R|{_ts()}||||A||||||||||||||O",
        "L|1|N",
    ]


def build_no_order_reply(sender: str, receiver: str) -> list[str]:
    """Заказа нет: стандартный ответ — H + L с кодом I (no information available)."""
    return [f"H|\\^&||{sender}|{receiver}|||||{receiver}||P|E1394-97|{_ts()}", "L|1|I"]

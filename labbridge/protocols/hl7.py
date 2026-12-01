"""HL7 v2.x поверх MLLP (0x0B ... 0x1C 0x0D): разбор ORU^R01 и сборка ACK.

Разбор рассчитан на реальные кадры Mindray BC-780:
  OBR.3 = штрихкод пробы; OBX|n|NM|6690-2^WBC^LN||7.70|10*9/L|4.00-10.00|N
Служебные OBX (08001^Take Mode^99MRC и т.п.) и не числовые типы пропускаем.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime

SB, EB, CR = 0x0B, 0x1C, 0x0D
_SEGMENT_RE = re.compile(r"(?=(?:MSH|PID|PV1|ORC|OBR|OBX|NTE|QRD|QRF|QPD|RCP|MSA|QAK)\|)")


class MllpDecoder:
    """Потоковый разбор MLLP. Без обёртки (сырой текст, как в логах) — не поддерживаем."""

    def __init__(self) -> None:
        self.buf = bytearray()

    def feed(self, data: bytes) -> list[bytes]:
        self.buf.extend(data)
        out = []
        while True:
            s = self.buf.find(bytes([SB]))
            if s < 0:
                # мусор до начала блока выбрасываем, но не копим бесконечно
                if len(self.buf) > 1_000_000:
                    self.buf.clear()
                break
            e = self.buf.find(bytes([EB, CR]), s + 1)
            if e < 0:
                if s > 0:
                    del self.buf[:s]
                break
            out.append(bytes(self.buf[s + 1:e]))
            del self.buf[:e + 2]
        return out


def wrap(message: str, encoding: str = "utf-8") -> bytes:
    return bytes([SB]) + message.encode(encoding, errors="replace") + bytes([EB, CR])


@dataclass
class Hl7Message:
    segments: list[list[str]]
    enc: str = "^~\\&"

    @property
    def type(self) -> str:
        return self.field("MSH", 9)

    @property
    def control_id(self) -> str:
        return self.field("MSH", 10)

    def field(self, seg: str, n: int, idx: int = 0) -> str:
        """Номер поля как в стандарте. У MSH нумерация сдвинута (MSH.1 = разделитель)."""
        hits = [s for s in self.segments if s[0] == seg]
        if idx >= len(hits):
            return ""
        s = hits[idx]
        if seg == "MSH":  # s = ["MSH", MSH.2, MSH.3, ...] => MSH.n лежит в s[n-1]
            return s[n - 1] if n >= 2 and n - 1 < len(s) else ""
        return s[n] if n < len(s) else ""


def parse(text: str) -> Hl7Message:
    text = text.strip("\x0b\x1c\r\n ")
    parts = [p for p in re.split(r"[\r\n]+", text) if p]
    if len(parts) <= 1:  # слепленные сегменты (так выглядит лог DM)
        parts = [p for p in _SEGMENT_RE.split(text) if p]
    segs = []
    for p in parts:
        if p.startswith("MSH"):
            f = p.split("|")
            # MSH|^~\&|...: f[0]='MSH', f[1]=энкод-символы; приводим к виду f[1]='|'
            segs.append(["MSH"] + f[1:])
        else:
            segs.append(p.split("|"))
    return Hl7Message(segs)


@dataclass
class Hl7Result:
    barcode: str
    code: str
    name: str
    value: str
    unit: str = ""
    ref_range: str = ""
    flags: str = ""
    timestamp: str = ""


def extract_results(msg: Hl7Message, numeric_only: bool = True) -> list[Hl7Result]:
    barcode = ""
    ts = ""
    out: list[Hl7Result] = []
    for s in msg.segments:
        if s[0] == "OBR":
            barcode = (s[3] if len(s) > 3 else "") or (s[2] if len(s) > 2 else "")
            barcode = barcode.split("^")[0].strip()
            ts = s[7] if len(s) > 7 else ""
        elif s[0] == "OBX":
            vtype = s[2] if len(s) > 2 else ""
            ident = s[3] if len(s) > 3 else ""
            value = (s[5] if len(s) > 5 else "").strip()
            if numeric_only and vtype != "NM":
                continue
            if vtype in ("ED", "RP", "SN") or value == "":
                continue
            comps = ident.split("^")
            code = comps[1] if len(comps) > 1 and comps[1] else comps[0]
            out.append(Hl7Result(
                barcode=barcode, code=code.strip(), name=comps[1] if len(comps) > 1 else "",
                value=value, unit=(s[6] if len(s) > 6 else "").strip(),
                ref_range=(s[7] if len(s) > 7 else "").strip(),
                flags=(s[8] if len(s) > 8 else "").strip(), timestamp=ts))
    return out


def build_ack(msg: Hl7Message, sender_app: str, sender_fac: str, code: str = "AA",
              text: str = "Message accepted") -> str:
    ts = datetime.now().strftime("%Y%m%d%H%M%S")
    app, fac = msg.field("MSH", 3), msg.field("MSH", 4)
    trig = msg.type.split("^")[1] if "^" in msg.type else "R01"
    cid = msg.control_id
    ver = msg.field("MSH", 12) or "2.3.1"
    return (f"MSH|^~\\&|{sender_app}|{sender_fac}|{app}|{fac}|{ts}||ACK^{trig}|{cid}|P|{ver}\r"
            f"MSA|{code}|{cid}|{text}\r")

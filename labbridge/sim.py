"""Эмулятор анализатора для проверки без железа.

  python -m labbridge.sim astm 127.0.0.1 3001 --flavor maglumi --barcode 10093944 --code "TEST II" --value 1.73 --unit ng/mL
  python -m labbridge.sim hl7  127.0.0.1 5100 --barcode 10000001
"""
from __future__ import annotations

import argparse
import asyncio

from .protocols import astm, hl7


async def astm_send(host: str, port: int, records: list[str], flavor: str = "standard",
                    encoding: str = "windows-1251", wait_reply: float = 0.0) -> list[bytes]:
    """Отправить ASTM-сообщение как прибор (ENQ → кадры → EOT). Возвращает ответы LIS."""
    reader, writer = await asyncio.open_connection(host, port)
    got: list[bytes] = []

    async def expect_ack():
        b = await asyncio.wait_for(reader.readexactly(1), 5)
        if b[0] != astm.ACK:
            raise RuntimeError(f"ожидался ACK, пришло {b!r}")

    writer.write(bytes([astm.ENQ])); await writer.drain(); await expect_ack()
    for fr in astm.build_frames(records, encoding, flavor):
        writer.write(fr); await writer.drain(); await expect_ack()
    writer.write(bytes([astm.EOT])); await writer.drain()
    if wait_reply:
        # LIS может ответить своей сессией: ENQ → мы ACK → кадры → EOT
        dec = astm.FrameDecoder()
        end = asyncio.get_event_loop().time() + wait_reply
        while asyncio.get_event_loop().time() < end:
            try:
                data = await asyncio.wait_for(reader.read(4096), 0.3)
            except asyncio.TimeoutError:
                for ev in dec.flush():
                    if ev[0] == "frame":
                        got.append(ev[1].text); writer.write(bytes([astm.ACK])); await writer.drain()
                continue
            if not data:
                break
            for ev in dec.feed(data):
                if ev[0] == "enq":
                    writer.write(bytes([astm.ACK])); await writer.drain()
                elif ev[0] == "frame":
                    got.append(ev[1].text); writer.write(bytes([astm.ACK])); await writer.drain()
                elif ev[0] == "eot":
                    end = 0
    writer.close()
    return got


def astm_result_records(barcode: str, results: list[tuple[str, str, str]], sender: str = "Maglumi X3") -> list[str]:
    ts = "20261127081500"
    recs = [f"H|\\^&||PSWD|{sender}|||||Lis||P|E1394-97|{ts[:8]}", "P|1", f"O|1|{barcode}||^^^{results[0][0]}"]
    for i, (code, val, unit) in enumerate(results, 1):
        recs.append(f"R|{i}|^^^{code}|{val}|{unit}|0.00 - 10.00|N||||||{ts}")
    recs.append("L|1|N")
    return recs


async def hl7_send(host: str, port: int, message: str, encoding: str = "utf-8") -> str:
    reader, writer = await asyncio.open_connection(host, port)
    writer.write(hl7.wrap(message, encoding)); await writer.drain()
    dec = hl7.MllpDecoder()
    ack = ""
    try:
        while not ack:
            data = await asyncio.wait_for(reader.read(4096), 5)
            if not data:
                break
            for b in dec.feed(data):
                ack = b.decode(encoding, errors="replace")
    finally:
        writer.close()
    return ack


def hl7_oru(barcode: str, results: list[tuple[str, str, str]]) -> str:
    segs = ["MSH|^~\\&|BC-780[R]|Mindray|||20261127081500||ORU^R01|1|P|2.3.1||||||UNICODE",
            "PID|1||^^^^MR", "PV1|1", f"OBR|1||{barcode}|00001^Automated Count^99MRC|||20261127081400"]
    for i, (code, val, unit) in enumerate(results, 1):
        segs.append(f"OBX|{i}|NM|0000-0^{code}^LN||{val}|{unit}|0-10|N|||F")
    return "\r".join(segs) + "\r"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("proto", choices=["astm", "hl7"])
    ap.add_argument("host"); ap.add_argument("port", type=int)
    ap.add_argument("--flavor", default="standard", choices=astm.FLAVORS)
    ap.add_argument("--barcode", default="10000001")
    ap.add_argument("--code", default="WBC"); ap.add_argument("--value", default="5.1"); ap.add_argument("--unit", default="10*9/L")
    a = ap.parse_args()
    res = [(a.code, a.value, a.unit)]
    if a.proto == "astm":
        asyncio.run(astm_send(a.host, a.port, astm_result_records(a.barcode, res), a.flavor))
        print("отправлено")
    else:
        print(asyncio.run(hl7_send(a.host, a.port, hl7_oru(a.barcode, res))))


if __name__ == "__main__":
    main()

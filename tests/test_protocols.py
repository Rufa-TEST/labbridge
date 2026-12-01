"""Проверка парсеров на реальных кадрах из логов DriversManager (каталог tests/fixtures)."""
import re
from pathlib import Path

import pytest

from labbridge.protocols import astm, hl7

FIX = Path(__file__).parent / "fixtures"


def _frames_from_log(name):
    """Из SESSION_BYTES лога собираем исходный поток байт."""
    if not (FIX / name).exists():
        pytest.skip(f"нет {name}: положите лог DriversManager в tests/fixtures (в архив не включён — штрихкоды проб)")
    txt = (FIX / name).read_text(encoding="utf-8", errors="replace")
    stream = bytearray()
    for m in re.finditer(r"SESSION_BYTES\s+([\d,]+)", txt):
        stream.extend(int(x) for x in m.group(1).split(",") if x)
    return bytes(stream)


def test_astm_checksums_real_maglumi():
    stream = _frames_from_log("maglumi.log")
    dec = astm.FrameDecoder()
    ev = dec.feed(stream)
    frames = [e[1] for e in ev if e[0] == "frame"]
    assert len(frames) > 50
    assert all(f.checksum == "alt" for f in frames), "Maglumi: ожидается сдвиг checksum +0x30"


def test_astm_results_real_maglumi():
    stream = _frames_from_log("maglumi.log")
    dec = astm.FrameDecoder()
    asm = astm.MessageAssembler()
    for e in dec.feed(stream):
        if e[0] == "frame":
            asm.add(e[1])
    msg = astm.interpret(astm.parse_records(asm.take("windows-1251")))
    assert len(msg.results) > 100 and msg.queries
    r = msg.results[0]
    assert r.barcode.isdigit() and r.value and r.code


def test_astm_known_record():
    recs = astm.parse_records(
        "H|\\^&||PSWD|Maglumi X3|||||Lis||P|E1394-97|20261122\r"
        "P|1\rO|1|10093944||^^^TEST II\r"
        "R|1|^^^TEST II|1.73|ng/mL|0.00 - 7.89|N||||||20261122093845\rL|1|N\r")
    m = astm.interpret(recs)
    assert len(m.results) == 1
    r = m.results[0]
    assert (r.barcode, r.code, r.value, r.unit) == ("10093944", "TEST II", "1.73", "ng/mL")


def test_astm_query():
    m = astm.interpret(astm.parse_records("H|\\^&\rQ|1|^10093103||ALL||||||||O\rL|1|N\r"))
    assert m.queries and m.queries[0].barcodes == ["10093103"]


def test_astm_build_roundtrip():
    frames = astm.build_frames(astm.build_no_order_reply("Lis", "Maglumi X3"))
    dec = astm.FrameDecoder()
    ev = dec.feed(b"".join(frames))
    fr = [e[1] for e in ev if e[0] == "frame"]
    assert fr and all(f.ok for f in fr)
    assert b"L|1|I" in b"".join(f.text for f in fr)


def test_astm_long_record_split():
    long = ["H|\\^&", "O|1|X||" + "\\".join(f"^^^T{i}" for i in range(200)), "L|1|N"]
    frames = astm.build_frames(long)
    assert len(frames) > 1
    dec = astm.FrameDecoder()
    fr = [e[1] for e in dec.feed(b"".join(frames)) if e[0] == "frame"]
    assert all(f.ok for f in fr) and fr[-1].final and not fr[0].final


def test_hl7_real_bc780():
    raw = (FIX / "bc780.txt").read_text(encoding="utf-8").strip()
    msg = hl7.parse(raw)
    assert msg.type == "ORU^R01"
    assert msg.control_id
    res = hl7.extract_results(msg)
    codes = {r.code for r in res}
    assert {"WBC", "NEU%", "LYM%"} <= codes
    assert all(r.barcode == "10000001" for r in res)
    wbc = next(r for r in res if r.code == "WBC")
    assert (wbc.value, wbc.unit) == ("7.70", "10*9/L")
    assert "Take Mode" not in codes  # служебные OBX отфильтрованы


def test_hl7_ack_and_mllp():
    raw = (FIX / "bc780.txt").read_text(encoding="utf-8").strip()
    msg = hl7.parse(raw)
    ack = hl7.build_ack(msg, "LIS", "Mindray")
    assert "MSA|AA|" in ack and ack.startswith("MSH|^~\\&|LIS|Mindray|BC-780[R]|Mindray|")
    dec = hl7.MllpDecoder()
    wrapped = hl7.wrap(raw.replace("OBX|", "\rOBX|").replace("OBR|", "\rOBR|"))
    out = []
    for i in range(0, len(wrapped), 7):  # режем на мелкие куски — потоковая сборка
        out += dec.feed(wrapped[i:i + 7])
    assert len(out) == 1
    assert hl7.extract_results(hl7.parse(out[0].decode()))


def test_astm_biossays_raw_variant():
    """Biossays 240: STX + записи через CR + ETX, без номера кадра и checksum; потом EOT."""
    stream = _frames_from_log("biossays.log")
    dec = astm.FrameDecoder()
    ev = dec.feed(stream) + dec.flush()
    frames = [e[1] for e in ev if e[0] == "frame"]
    assert frames and all(f.checksum == "none" for f in frames)
    asm = astm.MessageAssembler()
    for f in frames:
        asm.add(f)
    msg = astm.interpret(astm.parse_records(asm.take("windows-1251")))
    assert msg.results and msg.results[0].barcode.isdigit()


def test_astm_flush_when_etx_is_last_byte():
    dec = astm.FrameDecoder()
    ev = dec.feed(b"\x02H|\\^&\rL|1|N\r\x03")
    assert not ev and dec.pending          # ждём: вдруг приедет checksum
    ev = dec.flush()
    assert ev and ev[0][0] == "frame" and ev[0][1].checksum == "none"


def test_astm_flavors_roundtrip():
    for fl in astm.FLAVORS:
        fr = astm.build_frames(["H|\\^&", "L|1|N"], flavor=fl)
        dec = astm.FrameDecoder()
        ev = dec.feed(b"".join(fr)) + dec.flush()
        got = [e[1] for e in ev if e[0] == "frame"]
        assert got and all(f.ok for f in got), fl
        assert b"L|1|N" in b"".join(f.text for f in got), fl

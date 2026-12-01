"""Импорт настроек из DriversManager: DriversRegistry.xml и Default/*.json."""
from __future__ import annotations

import json
import re
import xml.etree.ElementTree as ET

from .db import DB

ASTM_DLLS = {"MAGLUMI", "BIOSSAYS240", "A25"}
HL7_DLLS = {"BC5300", "BC780", "SCAHL7"}


def _inner(settings_xml: str) -> ET.Element | None:
    s = re.sub(r"^\s*<\?xml[^>]*\?>", "", settings_xml.strip())
    try:
        return ET.fromstring(s)
    except ET.ParseError:
        return None


def import_registry(db: DB, xml_text: str) -> dict:
    """Возвращает {'added': [...], 'skipped': [...]}. Существующие (по SystemName) не дублируются."""
    xml_text = re.sub(r"^﻿", "", xml_text)
    root = ET.fromstring(xml_text.encode("utf-8") if xml_text.lstrip().startswith("<?xml") and "encoding" in xml_text[:100]
                         else xml_text)
    added, skipped = [], []
    known = {d["device_system_name"] for d in db.devices() if d["device_system_name"]}
    for drv in root.iter("DriverRegistrationData"):
        dll = (drv.get("DriverDll") or "").upper()
        drv_sn = drv.get("SystemName") or ""
        for dd in drv.iter("DeviceData"):
            name = dd.get("Name") or dll
            sn = dd.get("SystemName") or ""
            if sn in known:
                skipped.append(f"{name}: уже есть")
                continue
            st = _inner(dd.findtext("SettingsData") or "")
            if st is None:
                skipped.append(f"{name}: не удалось прочитать SettingsData")
                continue
            hw = st.find("HardwareSettings")
            if hw is None or hw.get("HardwareType") != "TcpIp":
                skipped.append(f"{name}: тип подключения {hw.get('HardwareType') if hw is not None else '?'} не поддерживается")
                continue
            protocol = "astm" if dll in ASTM_DLLS else "hl7" if dll in HL7_DLLS else None
            if not protocol:
                skipped.append(f"{name}: драйвер {dll} не поддерживается")
                continue
            mode = (hw.get("Mode") or "Server").lower()
            mode = "client" if mode == "client" else "server"
            host = hw.get("Host") or ""
            notes = []
            if mode == "server":
                if host not in ("", "0.0.0.0"):
                    notes.append(f"в DM адрес привязки был {host}")
                host = "0.0.0.0"
            if st.find("SecondaryHardware") is not None:
                notes.append("в DM был SecondaryHardware (не поддерживается) — прибор отключён")
            sender = st.get("SenderId") or st.get("ApplicationId") or "Lis"
            receiver = st.get("ReceiverId") or st.get("FacilityId") or ""
            enc = (st.get("Encoding") or "utf-8").lower()
            d = {"name": name, "protocol": protocol, "mode": mode, "host": host, "port": int(hw.get("Port") or 0),
                 "encoding": enc, "sender_id": sender, "receiver_id": receiver,
                 "workmode": "only_send" if (dd.get("WorkMode") or "") == "OnlySendResults" else "request",
                 "device_system_name": sn, "driver_system_name": drv_sn,
                 "auto_department": dd.get("AutoCreateDirectiveIdDepartment") or "",
                 "enabled": 0 if st.find("SecondaryHardware") is not None else 1,
                 "notes": "; ".join(notes)}
            db.save_device(d)
            added.append(name)
            known.add(sn)
    return {"added": added, "skipped": skipped}


def import_collations(db: DB, kind: str, json_text: str) -> int:
    data = json.loads(json_text.lstrip("﻿"))
    n = 0
    for it in data:
        code, eid = it.get("Code"), it.get("SystemEntityId")
        if code in (None, "") or eid is None:
            continue
        db.put_collation(kind, str(code), int(eid), it.get("DriverSystemName") or "", it.get("DeviceSystemName") or "")
        n += 1
    return n


def import_default_file(db: DB, filename: str, json_text: str) -> tuple[str, int] | None:
    kind = {"tests.json": "test", "mu.json": "mu", "biomaterials.json": "biomaterial"}.get(filename.lower().split("/")[-1])
    if not kind:
        return None
    return kind, import_collations(db, kind, json_text)

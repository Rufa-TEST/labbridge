"""Диагностика: почему процесс упал/завис. Всё пишется в data/logs/.

Файлы:
  labbridge.log  — основной лог (ротация 5×5 МБ): старт/стоп, ошибки, heartbeat, access-лог без опроса /api/status
  fault.log      — аварийный дамп стеков (падение интерпретатора, зависание по таймеру)
  last_run.json  — маркер «процесс работает»; если при старте он есть — прошлый запуск закончился не штатно

Включается из run.py (setup). В тестах не вызывается — модуль ничего не делает без setup().
"""
from __future__ import annotations

import atexit
import faulthandler
import json
import logging
import logging.handlers
import os
import signal
import sys
import threading
import time
import traceback
from pathlib import Path

log = logging.getLogger("labbridge.diag")

_state: dict = {"dir": None, "t0": time.time(), "fault": None, "clean": False,
                "loop": None, "last_pong": time.time(), "ctrl_ref": None}

HEARTBEAT_SEC = 30
STALL_SEC = 15  # цикл событий не отвечает дольше — дамп стеков всех потоков


def logs_dir() -> Path:
    return _state["dir"] or Path(os.environ.get("LABBRIDGE_LOGS", "data/logs"))


def _rss_mb() -> float | None:
    try:
        if sys.platform == "win32":
            import ctypes
            from ctypes import wintypes

            class PMC(ctypes.Structure):
                _fields_ = [("cb", wintypes.DWORD), ("PageFaultCount", wintypes.DWORD),
                            ("PeakWorkingSetSize", ctypes.c_size_t), ("WorkingSetSize", ctypes.c_size_t),
                            ("QuotaPeakPagedPoolUsage", ctypes.c_size_t), ("QuotaPagedPoolUsage", ctypes.c_size_t),
                            ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                            ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                            ("PagefileUsage", ctypes.c_size_t), ("PeakPagefileUsage", ctypes.c_size_t)]
            pmc = PMC()
            pmc.cb = ctypes.sizeof(PMC)
            h = ctypes.windll.kernel32.GetCurrentProcess()
            if ctypes.windll.psapi.GetProcessMemoryInfo(h, ctypes.byref(pmc), pmc.cb):
                return round(pmc.WorkingSetSize / 1048576, 1)
            return None
        with open("/proc/self/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return round(int(line.split()[1]) / 1024, 1)
    except Exception:
        return None
    return None


class _SkipPolling(logging.Filter):
    """Не засоряем лог успешным опросом интерфейса; ошибки и всё остальное остаётся."""
    def filter(self, record: logging.LogRecord) -> bool:
        msg = record.getMessage()
        if ("GET /api/status" in msg or "GET /api/events" in msg) and '" 200' in msg:
            return False
        return True


def setup(app_version: str = "0.1") -> logging.Logger:
    d = Path(os.environ.get("LABBRIDGE_LOGS", "data/logs"))
    d.mkdir(parents=True, exist_ok=True)
    _state["dir"] = d

    fmt = logging.Formatter("%(asctime)s %(levelname)-7s %(name)s: %(message)s")
    fh = logging.handlers.RotatingFileHandler(d / "labbridge.log", maxBytes=5_000_000, backupCount=5,
                                              encoding="utf-8")
    fh.setFormatter(fmt)
    sh = logging.StreamHandler(sys.stderr)
    sh.setFormatter(fmt)
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    for h in list(root.handlers):
        root.removeHandler(h)
    root.addHandler(fh)
    root.addHandler(sh)
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access", "asyncio"):
        lg = logging.getLogger(name)
        lg.handlers = []
        lg.propagate = True
    logging.getLogger("uvicorn.access").addFilter(_SkipPolling())

    # маркер прошлого запуска
    marker = d / "last_run.json"
    if marker.exists():
        try:
            prev = json.loads(marker.read_text(encoding="utf-8"))
            log.warning("ПРОШЛЫЙ ЗАПУСК ЗАВЕРШИЛСЯ НЕШТАТНО: pid=%s, старт %s, последний heartbeat %s "
                        "(ничего не писало о причине: kill/закрыт хост/питание/падение без Python-ошибки)",
                        prev.get("pid"), prev.get("started"), prev.get("alive"))
        except Exception:
            log.warning("прошлый запуск завершился нештатно (маркер нечитаем)")
    _write_marker()

    # аварийные дампы (segfault, зависание)
    try:
        _state["fault"] = open(d / "fault.log", "a", buffering=1, encoding="utf-8")
        _state["fault"].write(f"\n=== старт {time.strftime('%Y-%m-%d %H:%M:%S')} pid={os.getpid()} ===\n")
        faulthandler.enable(file=_state["fault"], all_threads=True)
    except Exception as e:
        log.warning("faulthandler не включён: %s", e)

    def _excepthook(tp, val, tb):
        log.critical("НЕПЕРЕХВАЧЕННОЕ ИСКЛЮЧЕНИЕ в главном потоке:\n%s",
                     "".join(traceback.format_exception(tp, val, tb)))
    sys.excepthook = _excepthook

    def _thread_hook(args):
        log.critical("НЕПЕРЕХВАЧЕННОЕ ИСКЛЮЧЕНИЕ в потоке %s:\n%s", args.thread.name if args.thread else "?",
                     "".join(traceback.format_exception(args.exc_type, args.exc_value, args.exc_traceback)))
    threading.excepthook = _thread_hook

    # сигналы
    def _sig(signum, frame):
        try:
            name = signal.Signals(signum).name
        except Exception:
            name = str(signum)
        log.warning("ПОЛУЧЕН СИГНАЛ %s — процесс будет остановлен (Ctrl+C / закрытие окна / kill)", name)
        _state["clean"] = True
        prev = _prev_handlers.get(signum)
        if callable(prev):
            prev(signum, frame)
        else:
            raise KeyboardInterrupt
    _prev_handlers: dict = {}
    for s in ("SIGINT", "SIGTERM", "SIGBREAK"):
        sig = getattr(signal, s, None)
        if sig is not None:
            try:
                _prev_handlers[sig] = signal.getsignal(sig)
                signal.signal(sig, _sig)
            except Exception:
                pass

    _install_win_ctrl_handler()
    atexit.register(_on_exit)

    log.info("=== LabBridge %s старт: pid=%s python=%s платформа=%s cwd=%s ===",
             app_version, os.getpid(), sys.version.split()[0], sys.platform, os.getcwd())
    threading.Thread(target=_heartbeat, name="diag-heartbeat", daemon=True).start()
    threading.Thread(target=_watchdog, name="diag-watchdog", daemon=True).start()
    return log


def _write_marker() -> None:
    try:
        (logs_dir() / "last_run.json").write_text(json.dumps({
            "pid": os.getpid(),
            "started": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(_state["t0"])),
            "alive": time.strftime("%Y-%m-%d %H:%M:%S"),
        }), encoding="utf-8")
    except Exception:
        pass


def _on_exit() -> None:
    up = int(time.time() - _state["t0"])
    log.info("процесс завершается (atexit), аптайм %d с, штатно=%s", up, _state["clean"])
    try:
        (logs_dir() / "last_run.json").unlink(missing_ok=True)  # штатный выход — маркер снимаем
    except Exception:
        pass


def _install_win_ctrl_handler() -> None:
    """Windows: логируем КАКОЕ событие консоли убивает процесс (закрытие окна, выход из сеанса, выключение)."""
    if sys.platform != "win32":
        return
    try:
        import ctypes
        from ctypes import wintypes

        names = {0: "CTRL_C_EVENT", 1: "CTRL_BREAK_EVENT", 2: "CTRL_CLOSE_EVENT (закрыто окно консоли)",
                 5: "CTRL_LOGOFF_EVENT (выход пользователя из сеанса)", 6: "CTRL_SHUTDOWN_EVENT (выключение/перезагрузка)"}
        HANDLER = ctypes.WINFUNCTYPE(wintypes.BOOL, wintypes.DWORD)

        def handler(ev):
            try:
                log.warning("СОБЫТИЕ КОНСОЛИ WINDOWS: %s", names.get(ev, ev))
                for h in logging.getLogger().handlers:
                    h.flush()
            except Exception:
                pass
            return False  # стандартная обработка продолжается

        _state["ctrl_ref"] = HANDLER(handler)  # держим ссылку, иначе соберёт GC
        ctypes.windll.kernel32.SetConsoleCtrlHandler(_state["ctrl_ref"], True)
    except Exception as e:
        log.warning("не удалось поставить обработчик событий консоли: %s", e)


def attach_loop(loop) -> None:
    """Вызывается из lifespan: ловим необработанные ошибки задач asyncio и следим, что цикл жив."""
    _state["loop"] = loop
    if _state["dir"] is None:  # setup() не вызывали (тесты)
        return

    def _handler(lp, ctx):
        exc = ctx.get("exception")
        log.error("asyncio: %s%s", ctx.get("message"),
                  ("\n" + "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))) if exc else "")
    loop.set_exception_handler(_handler)


def _heartbeat() -> None:
    n = 0
    while True:
        time.sleep(HEARTBEAT_SEC)
        n += 1
        _write_marker()
        lp = _state["loop"]
        tasks = "?"
        try:
            import asyncio
            if lp is not None and not lp.is_closed():
                tasks = len(asyncio.all_tasks(lp))
        except Exception:
            pass
        # в лог — раз в 5 минут, чтобы файл не пух; маркер обновляется каждые 30 с
        if n % 10 == 1:
            log.info("heartbeat: аптайм=%dс потоков=%d задач_asyncio=%s память=%sМБ",
                     int(time.time() - _state["t0"]), threading.active_count(), tasks, _rss_mb())


def _watchdog() -> None:
    """Если цикл событий не отвечает >STALL_SEC (интерфейс «висит») — дамп стеков всех потоков в лог."""
    dumped = False
    while True:
        time.sleep(5)
        lp = _state["loop"]
        if lp is None or lp.is_closed():
            continue
        ev = threading.Event()
        try:
            lp.call_soon_threadsafe(ev.set)
        except Exception:
            continue
        if ev.wait(STALL_SEC):
            if dumped:
                log.warning("цикл событий снова отвечает")
            dumped = False
            continue
        if not dumped:
            dumped = True
            log.error("ЦИКЛ СОБЫТИЙ НЕ ОТВЕЧАЕТ больше %d с (интерфейс завис). Стеки потоков — в fault.log", STALL_SEC)
            f = _state["fault"]
            if f:
                f.write(f"\n--- зависание {time.strftime('%Y-%m-%d %H:%M:%S')} ---\n")
                faulthandler.dump_traceback(file=f, all_threads=True)


def tail(n: int = 200) -> list[str]:
    p = logs_dir() / "labbridge.log"
    if not p.exists():
        return []
    try:
        with open(p, "rb") as f:
            f.seek(0, 2)
            size = f.tell()
            f.seek(max(0, size - 200_000))
            data = f.read().decode("utf-8", "replace")
        return data.splitlines()[-n:]
    except Exception:
        return []

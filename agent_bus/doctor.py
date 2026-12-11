"""bus doctor: a first health check of this device's bus (DESIGN.md 9.8 phase 0, 7.16).

It changes nothing, except what opening the bus always does (the folder, bus.db and its schema). The
folder checks run before the bus is opened, because opening it sets the folder mode again.

Each check has ok = True (passed), False (failed: exit 1) or None (information only, for example a CLI
that is not installed on this device, or no OS timer: both are optional).
"""
import os
import subprocess
import time
from pathlib import Path

from . import oslayer, timer
from .store import Bus, Settings, bus_dir

CLIS = ("claude", "codex", "agy")
VERSION_TIMEOUT = 15  # seconds; a CLI that starts slowly (agy, the first run after an update)


def run_cmd(cmd: list[str], timeout: float = VERSION_TIMEOUT) -> tuple[int, str]:
    r = subprocess.run(cmd, capture_output=True, encoding="utf-8", errors="replace", timeout=timeout,
                       stdin=subprocess.DEVNULL)
    return r.returncode, (r.stdout or "") + (r.stderr or "")


def check(name: str, ok: bool | None, detail: str) -> dict:
    return {"check": name, "ok": ok, "detail": detail}


def first_line(text: str) -> str:
    return next((x.strip() for x in text.splitlines() if x.strip()), "")[:200]


def check_cli(name: str, runner) -> dict:
    path = oslayer.which(name)
    if not os.path.isabs(path):  # which() gives the bare name when it finds nothing
        return check(f"cli {name}", None, "not installed (not on PATH or in the usual folders)")
    try:
        code, output = runner(oslayer.command(name, oslayer.which) + ["--version"])
    except subprocess.TimeoutExpired:
        return check(f"cli {name}", False, f"{path}: no answer to --version in {VERSION_TIMEOUT} s")
    except OSError as e:
        return check(f"cli {name}", False, f"{path}: cannot start: {e}"[:300])
    if code:
        return check(f"cli {name}", False, f"{path}: --version exit {code}: {first_line(output)}")
    return check(f"cli {name}", True, f"{path}: {first_line(output) or '(no version text)'}")


def check_folder(root: Path) -> list[dict]:
    if not root.exists():
        return [check("bus folder", None, f"{root} does not exist yet: the first bus command makes it")]
    out = []
    for p in (root, root / "tasks", root / "bus.db"):
        if p.exists():
            ok, how = oslayer.private_state(p, top=p == root)
            out.append(check(f"private {p.name if p != root else 'bus folder'}", ok, f"{p}: {how}"))
    return out


def check_timer(runner, platform: str | None = None) -> dict:
    p = timer.plan("status", platform=platform)
    hint = "optional: the MCP servers sweep while sessions are open"
    if not p["commands"]:  # no automatic timer on this system: `bus timer install` only prints the steps
        return check("os timer", None, f"{p['platform']}: no automatic timer on this system; {hint} "
                                       "(bus timer install prints the cron or Task Scheduler steps)")
    hint += " (bus timer install --apply)"
    try:
        code, output = runner(p["commands"][0])
    except (OSError, subprocess.TimeoutExpired) as e:
        return check("os timer", None, f"{p['platform']}: status check failed ({e}); {hint}"[:300])
    if code:
        return check("os timer", None, f"{p['platform']}: not installed or not loaded; {hint}")
    return check("os timer", True, f"{p['platform']}: loaded")


def check_bus(bus: Bus) -> list[dict]:
    out = []
    mode = bus.db.execute("PRAGMA journal_mode").fetchone()[0]
    out.append(check("bus.db", mode == "wal", f"journal_mode {mode}; " + ", ".join(
        f"{table} {sum(v['count'] for v in counts.values())}" for table, counts in bus.status().items())))
    last = bus.meta_get("last_sweep")
    age = None if last is None else bus.now() - float(last)
    late = age is None or age > 10 * bus.settings.sweep_every
    out.append(check("last sweep", None,
                     "never" if age is None else f"{round(age)} s ago" +
                     ("; no session or timer swept for a while" if late and age is not None else "")))
    return out


def run(root: Path | None = None, runner=None, now=time.time) -> dict:
    """All checks. runner(cmd) -> (returncode, output) can be replaced in tests."""
    root = Path(root or bus_dir())
    runner = runner or run_cmd
    checks = check_folder(root)
    device = None
    try:
        settings = Settings.load(root)
        device = settings.device_id
        checks.append(check("settings", True, f"device_id {device}, argv_text {settings.argv_text}, "
                                              f"sweep_every {settings.sweep_every} s"))
    except (ValueError, OSError) as e:
        checks.append(check("settings", False, str(e)[:300]))
        settings = None
    if settings is not None:
        try:
            bus = Bus(root=root, settings=settings, now=now)
        except Exception as e:  # report it; doctor must not crash
            checks.append(check("bus.db", False, f"cannot open: {e}"[:300]))
        else:
            try:
                checks += check_bus(bus)
            finally:
                bus.close()
    checks.append(check_timer(runner))
    checks += [check_cli(name, runner) for name in CLIS]
    return {"device": device, "bus_dir": str(root), "ok": all(c["ok"] is not False for c in checks),
            "checks": checks}

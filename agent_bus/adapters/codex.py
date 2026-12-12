"""Codex CLI: codex:<thread-id|name>, sent with `codex queue --thread ... --message ...` (DESIGN.md 3.4)."""
import os
import subprocess

from .. import oslayer
from ..store import DELIVERY_TIMEOUT, Bus, BusError

KIND = "codex"
ARGV_TEXT = True  # the text is a command argument


def send_codex(thread: str, text: str, sender: str) -> str:
    r = subprocess.run(oslayer.command("codex", oslayer.which) + ["queue", "--thread", thread, "--message", text],
                       capture_output=True, encoding="utf-8", errors="replace", timeout=DELIVERY_TIMEOUT)
    if r.returncode:
        raise BusError(f"codex queue failed ({r.returncode}): {(r.stderr or r.stdout).strip()[:300]}")
    return r.stdout.strip() or f"queued for Codex thread {thread}"


def send(bus: Bus, target: str, text: str, sender: str) -> str:
    return send_codex(target, text, sender)


def liveness(bus: Bus, target: str) -> None:
    """Unknown: Codex has no per-thread process or registry that the bus can read."""
    return None


# ---------- nodes: the native id is the thread id (DESIGN.md 11) ----------

THREAD_VAR = "CODEX_THREAD_ID"  # set by Codex in its shell tool's environment (unverified: live test 1)


def send_native(bus: Bus, native_id: str, text: str, sender: str) -> str:
    return send_codex(native_id, text, sender)


def liveness_native(bus: Bus, native_id: str) -> None:
    return None


def state_native(bus: Bus, native_id: str) -> None:
    return None


def native_of(bus: Bus, target: str) -> str:
    return target  # a thread id, or a session name that `codex queue` accepts


def shell_identity(bus: Bus, pid: int, env=None, allow_subagent: bool = False) -> dict:
    from ..address import TARGET_RE
    env = os.environ if env is None else env
    thread = env.get(THREAD_VAR) or ""
    if not TARGET_RE["codex"].fullmatch(thread):
        raise BusError(f"{THREAD_VAR} is not set: run this from the Codex agent's shell tool "
                       f"(or pass the thread id with --as codex:<thread> on the tools)")
    return {"kind": KIND, "native_id": thread, "cwd": os.getcwd(), "raw": [f"codex:{thread}"], "display": thread}


def identity(bus: Bus | None = None) -> None:
    """Unknown: MCP servers run under the shared app-server (DESIGN.md 7.1 test 4). Workers pass `me`."""
    return None


# ---------- the model of a session (bus ls; DESIGN.md 11.12) ----------

def model_native(bus: Bus, native_id: str) -> str | None:
    """'<model> <reasoning effort>' of the thread, from Codex's own state database (read only), or None."""
    import glob
    import sqlite3
    from pathlib import Path
    home = Path(os.environ.get("CODEX_HOME") or Path.home() / ".codex")
    dbs = sorted(glob.glob(str(home / "state_*.sqlite")), key=lambda p: int("".join(filter(str.isdigit, Path(p).stem)) or 0))
    if not dbs:
        return None
    try:
        con = sqlite3.connect(f"{Path(dbs[-1]).as_uri()}?mode=ro", uri=True, timeout=1)
        try:
            row = con.execute("SELECT model, reasoning_effort FROM threads WHERE id = ?", (native_id,)).fetchone()
        finally:
            con.close()
    except sqlite3.Error:
        return None
    if not row or not row[0]:
        return None
    return f"{row[0]} {row[1]}" if row[1] else row[0]

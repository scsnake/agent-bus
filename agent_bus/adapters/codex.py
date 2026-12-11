"""Codex CLI: codex:<thread-id|name>, sent with `codex queue --thread ... --message ...` (DESIGN.md 3.4)."""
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


def identity(bus: Bus | None = None) -> None:
    """Unknown: MCP servers run under the shared app-server (DESIGN.md 7.1 test 4). Workers pass `me`."""
    return None

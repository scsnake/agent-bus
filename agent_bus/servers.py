"""The agent-bus MCP servers that run on this device, and which of them run old code.

A server process keeps the code that it loaded at its start. After an upgrade, a session's server is old until
the session reconnects it (Claude: /mcp, then Reconnect; Codex and agy: restart and resume). An old server
does not know @name addresses: a group must not join or be adopted while one of its servers is old
(DESIGN.md 11.11).
"""
import os
import time
from pathlib import Path

from . import oslayer
from .adapters import claude

CODE_DIR = Path(__file__).resolve().parent
SLACK = 2  # seconds: a server that started in the same second as the install is new


def code_time() -> float:
    """When the code that this process runs was installed (or, in a source tree, last changed)."""
    return max(p.stat().st_mtime for p in CODE_DIR.rglob("*.py"))


def _base(word: str) -> str:
    return word.replace("\\", "/").rsplit("/", 1)[-1].lower()


def is_server(args: str) -> bool:
    """The program is agent-bus-mcp, or a Python interpreter runs it (the uv tool entry point script). Not a
    command that only names it (`pgrep -f agent-bus-mcp`)."""
    w = args.split()
    run = w[:1] + (w[1:2] if w and _base(w[0]).startswith("python") else [])
    return any(_base(x) in ("agent-bus-mcp", "agent-bus-mcp.exe") for x in run)


def _agent(args: str) -> str:
    w = args.split()
    return w[w.index("--agent") + 1] if "--agent" in w[:-1] else "?"


def _session(ppid: int, procs: dict) -> str:
    e = claude.entry_for_pid(ppid)
    if e:
        return f"Claude session {e.get('name') or e.get('sessionId', '?')[:8]} (pid {ppid})"
    p = procs.get(ppid)
    name = os.path.basename(p[3].split()[0]) if p and p[3] else "?"
    return f"{name} pid {ppid}"


def mcp_servers(now=time.time) -> list[dict] | None:
    """Each agent-bus MCP server process: pid, agent, start time, its session, and old (started before the
    installed code). None when this system cannot list processes (Windows, for now)."""
    procs = oslayer.process_list()
    if procs is None:
        return None
    by = {p[0]: p for p in procs}
    installed, t = code_time(), now()
    out = []
    for pid, ppid, age, args in procs:
        if pid == os.getpid() or not is_server(args):
            continue
        started = t - age
        out.append({"pid": pid, "agent": _agent(args), "started": started, "session": _session(ppid, by),
                    "old": started < installed - SLACK})
    return out


def old_servers(now=time.time) -> list[dict] | None:
    s = mcp_servers(now)
    return None if s is None else [x for x in s if x["old"]]


RECONNECT = ("reconnect them: Claude: /mcp, then agent-bus, then Reconnect (or exit and `claude --resume`); "
             "Codex: exit and `codex resume`; agy: exit and `agy --resume <conversation id>`")

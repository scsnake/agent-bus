"""The agent-bus MCP servers that run on this device, and which of them run old code.

After an upgrade, a server takes over the new code by itself (refresh.py). One that cannot (Windows, a version
before 0.3.1, new code that does not start) is old until the session reconnects it (RECONNECT). An old server
can be one that does not know @name addresses: a group must not join or be adopted while one of its servers is
old (DESIGN.md 11.11).
"""
import importlib.util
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


def fingerprint() -> tuple | None:
    """Changes with each install (or edit) of the code. None while an install replaces the files."""
    try:
        return tuple(sorted((str(p.relative_to(CODE_DIR)), s.st_mtime_ns, s.st_size)
                            for p in CODE_DIR.rglob("*.py") for s in (p.stat(),)))
    except OSError:
        return None


def drop_stale_bytecode() -> None:
    """Remove each .pyc that is older than its source. Python compares only whole seconds and the size, so after
    a quick edit it could load the old code again."""
    for p in CODE_DIR.rglob("*.py"):
        try:
            pyc = Path(importlib.util.cache_from_source(str(p)))
            if pyc.stat().st_mtime_ns < p.stat().st_mtime_ns:
                pyc.unlink()
        except (OSError, NotImplementedError):
            continue


def _base(word: str) -> str:
    return word.replace("\\", "/").rsplit("/", 1)[-1].lower()


def _split_args(args: str) -> list[str]:
    """Split a POSIX or Windows command line into tokens, preserving Windows backslashes inside/outside quotes."""
    if not args:
        return []
    out: list[str] = []
    cur: list[str] = []
    in_quote: str | None = None
    in_token = False
    i = 0
    n = len(args)
    while i < n:
        ch = args[i]
        if in_quote is not None:
            if ch == "\\" and in_quote == '"' and i + 1 < n and args[i + 1] == '"':
                cur.append('"')
                i += 2
                continue
            if ch == in_quote:
                in_quote = None
            else:
                cur.append(ch)
            i += 1
            continue
        if ch in ('"', "'"):
            in_quote = ch
            in_token = True
            i += 1
            continue
        if ch.isspace():
            if in_token:
                out.append("".join(cur))
                cur.clear()
                in_token = False
            i += 1
            continue
        cur.append(ch)
        in_token = True
        i += 1
    if in_token:
        out.append("".join(cur))
    return out


def is_server(args: str) -> bool:
    """The program is agent-bus-mcp, or a Python interpreter runs it (the uv tool entry point script). Not a
    command that only names it (`pgrep -f agent-bus-mcp`)."""
    w = _split_args(args)
    run = w[:1] + (w[1:2] if w and _base(w[0]).startswith("python") else [])
    if any(_base(x) in ("agent-bus-mcp", "agent-bus-mcp.exe") for x in run):
        return "--check" not in w
    if w and _base(w[0]).startswith("python"):
        for i, tok in enumerate(w[1:], start=1):
            if tok == "-m" and i + 1 < len(w) and w[i + 1] == "agent_bus.mcp_server":
                return "--check" not in w
    return False


def _cli_subtokens(args: str) -> list[str] | None:
    """Remaining CLI tokens when `args` launches the `bus` CLI (or `python -m agent_bus[.cli]`), else None."""
    w = _split_args(args)
    if not w:
        return None
    b0 = _base(w[0])
    if b0 in ("bus", "bus.exe"):
        rest = w[1:]
    elif b0.startswith("python"):
        idx = 1
        while idx < len(w):
            tok = w[idx]
            if tok == "-m" and idx + 1 < len(w):
                if w[idx + 1] in ("agent_bus.cli", "agent_bus"):
                    rest = w[idx + 2:]
                    break
                return None
            if not tok.startswith("-"):
                if _base(tok) in ("bus", "bus.exe"):
                    rest = w[idx + 1:]
                    break
                return None
            idx += 1
        else:
            return None
    else:
        return None
    # Strip leading global flags such as `--as ADDR` or `--json`.
    i = 0
    while i < len(rest):
        if rest[i] == "--as" and i + 1 < len(rest):
            i += 2
        elif rest[i].startswith("--as="):
            i += 1
        elif rest[i] == "--json":
            i += 1
        else:
            break
    return rest[i:]


def is_daemon(args: str) -> bool:
    """True when `args` is a long-running `bus daemon [run]` process (excluding `--once` and admin subcommands)."""
    if not getattr(args, "has_args", True):
        return False
    sub = _cli_subtokens(args)
    if not sub or sub[0] != "daemon" or "--once" in sub:
        return False
    non_flags = [t for t in sub[1:] if not t.startswith("-")]
    if not non_flags:
        return True
    return non_flags[0] == "run"


def is_hub(args: str) -> bool:
    """True when `args` is a long-running `bus hub serve` process."""
    if not getattr(args, "has_args", True):
        return False
    sub = _cli_subtokens(args)
    if not sub or sub[0] != "hub":
        return False
    non_flags = [t for t in sub[1:] if not t.startswith("-")]
    return bool(non_flags) and non_flags[0] == "serve"


def _agent(args: str) -> str:
    w = _split_args(args)
    return w[w.index("--agent") + 1] if "--agent" in w[:-1] else "?"


def _refreshed(args: str) -> int:
    """When a server took over new code (refresh.py). The start time from `ps` is that of the process: it stays."""
    w = _split_args(args)
    v = w[w.index("--refreshed") + 1] if "--refreshed" in w[:-1] else ""
    return int(v) if v.isdecimal() else 0


def _session(ppid: int, procs: dict) -> str:
    e = claude.entry_for_pid(ppid)
    if e:
        return f"Claude session {e.get('name') or e.get('sessionId', '?')[:8]} (pid {ppid})"
    p = procs.get(ppid)
    toks = _split_args(p[3]) if p and p[3] else []
    name = _base(toks[0]) if toks else "?"
    return f"{name} pid {ppid}"


def _effective_start(t: float, age: int, args: str) -> float:
    return max(t - age, _refreshed(args)) if getattr(args, "has_args", True) else (t - age)


def _unreadable_python_or_bus(procs: list[tuple[int, int, int, str]], prefixes: tuple[str, ...]) -> bool:
    my_pid = os.getpid()
    for pid, _ppid, _age, args in procs:
        if pid == my_pid or getattr(args, "has_args", True):
            continue
        b = _base(args.strip().strip('"'))
        if any(b.startswith(p) for p in prefixes):
            return True
    return False


def mcp_servers(now=time.time) -> list[dict] | None:
    """Each agent-bus MCP server process: pid, agent, start time, its session, and old (started before the
    installed code). None when this system cannot list processes or inspect Python/MCP command lines."""
    procs = oslayer.process_list()
    if procs is None or _unreadable_python_or_bus(procs, ("python", "agent-bus-mcp", "uv")):
        return None
    by = {p[0]: p for p in procs}
    all_servers = {
        pid: (pid, ppid, age, args)
        for pid, ppid, age, args in procs
        if getattr(args, "has_args", True) and is_server(args)
    }
    # Windows stdio reload proxy (`win_proxy_serve`): group parent proxy P with its live `--worker` child W
    # so P is not falsely reported as an outdated server after W hot-reloaded!
    proxy_pids = {
        ppid
        for _pid, ppid, _age, args in all_servers.values()
        if "--worker" in _split_args(args) and ppid in all_servers
    }
    my_pid = os.getpid()
    installed, t = code_time(), now()
    out = []
    for pid, ppid, age, args in all_servers.values():
        if pid == my_pid or pid in proxy_pids:
            continue
        host_ppid = all_servers[ppid][1] if ("--worker" in _split_args(args) and ppid in proxy_pids) else ppid
        started = _effective_start(t, age, args)
        out.append({"pid": pid, "agent": _agent(args), "started": started, "session": _session(host_ppid, by),
                    "old": started < installed - SLACK})
    return out


def old_servers(now=time.time) -> list[dict] | None:
    s = mcp_servers(now)
    return None if s is None else [x for x in s if x["old"]]


def service_processes(now=time.time) -> list[dict] | None:
    """Running `bus daemon run` and `bus hub serve` processes, with `old` set when started before `code_time()`."""
    procs = oslayer.process_list()
    if procs is None or _unreadable_python_or_bus(procs, ("python", "bus", "uv")):
        return None
    installed, t = code_time(), now()
    out = []
    for pid, _ppid, age, args in procs:
        if pid == os.getpid() or not getattr(args, "has_args", True):
            continue
        kind = "daemon" if is_daemon(args) else ("hub" if is_hub(args) else None)
        if kind is None:
            continue
        started = _effective_start(t, age, args)
        out.append({"pid": pid, "kind": kind, "started": started, "old": started < installed - SLACK, "args": args})
    return out


def old_services(now=time.time) -> list[dict] | None:
    s = service_processes(now)
    return None if s is None else [x for x in s if x["old"]]


_ORIG_MCP_SERVERS = mcp_servers
_ORIG_SERVICE_PROCESSES = service_processes


RECONNECT = ("reconnect them: Claude: /mcp, then agent-bus, then Reconnect; agy: /mcp, then agent-bus, then Restart; "
             "Codex: exit and `codex resume`")

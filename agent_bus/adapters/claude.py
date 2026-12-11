"""Claude Code: claude:<session-name>, sent to the session's inbox socket (DESIGN.md 3.4, 10.2 W4).

The socket and its auth line are documented. The registry (~/.claude/sessions/<pid>.json) and the message
format are internal, from agent-intercom docs/live-push.md.
"""
import glob
import hashlib
import json
import os
from pathlib import Path

from .. import oslayer
from ..store import Bus, BusError

KIND = "claude"
ARGV_TEXT = False  # a socket or named pipe: the text is never in a process argument


def claude_sessions_dir() -> Path:
    return Path(os.environ.get("CLAUDE_CONFIG_DIR") or Path.home() / ".claude") / "sessions"


def entry_alive(e: dict) -> bool:
    """A Claude registry entry whose process still runs. A stale entry for a reused PID has another start time."""
    if not oslayer.pid_alive(e.get("pid")):
        return False
    want, now = e.get("procStart"), oslayer.proc_start(e.get("pid"))
    if want is None or now is None:
        return True
    return " ".join(str(want).split()) == " ".join(now.split())  # same text; macOS pads the day with a space


def find_entries(match) -> list[dict]:
    """The live registry entries for which match(entry) is true. match runs first, so only matching
    entries cost a process check. Files that are not JSON objects are skipped."""
    out = []
    for path in glob.glob(str(claude_sessions_dir() / "*.json")):
        try:
            with open(path, encoding="utf-8") as f:  # with: Windows cannot replace a file that is open
                e = json.load(f)
        except (OSError, ValueError):
            continue
        if not isinstance(e, dict):
            continue
        if match(e) and entry_alive(e):
            out.append(e)
    return out


def claude_entry(name: str) -> dict | None:
    hits = find_entries(lambda e: e.get("name") == name and e.get("messagingSocketPath"))
    if len(hits) > 1:
        raise BusError(f"{len(hits)} live Claude sessions are named {name!r}: rename one")
    return hits[0] if hits else None


def claude_key_file(pid, sock: str) -> Path:
    """<pid>.<sha256 of the endpoint>.key. Windows paths are case-insensitive: there, Claude Code hashes
    the lowercase pipe path (checked with 2.1.337). The exact path is tried first."""
    names = [f"{pid}.{hashlib.sha256(p.encode('utf-8')).hexdigest()}.key" for p in dict.fromkeys((sock, sock.lower()))]
    for n in names:
        if (claude_sessions_dir() / n).exists():
            return claude_sessions_dir() / n
    return claude_sessions_dir() / names[0]  # the error names the exact-path file


def send_claude(name: str, text: str, sender: str) -> str:
    e = claude_entry(name)
    if e is None:
        raise BusError(f"no live Claude session named {name!r}")
    sock = e["messagingSocketPath"]
    key = claude_key_file(e["pid"], sock)
    with open(key, encoding="utf-8") as f:
        token = json.load(f)["peerToken"]
    lines = [{"type": "auth", "token": token},
             {"type": "user", "message": {"role": "user", "content": text}, "from": f"agent-bus:{sender}"}]
    # A Unix socket on macOS and Linux, a named pipe on Windows (DESIGN.md 10.2 W4).
    oslayer.post_local(sock, "".join(json.dumps(x) + "\n" for x in lines).encode("utf-8"), timeout=10)
    return f"posted to Claude session {name}"


def send(bus: Bus, target: str, text: str, sender: str) -> str:
    return send_claude(target, text, sender)


def liveness(bus: Bus, target: str) -> bool:
    return claude_entry(target) is not None


# ---------- identity (G10) ----------

def claude_session_name(pid) -> str | None:
    """The current name of the live Claude session with this PID, or None. Read again on each call:
    a session can be renamed (/rename) after its MCP server started."""
    f = claude_sessions_dir() / f"{pid}.json"
    if not f.exists():
        return None
    try:
        with open(f, encoding="utf-8") as fh:
            e = json.load(fh)
        return e.get("name") if isinstance(e, dict) and entry_alive(e) else None
    except (OSError, ValueError):
        return None


def claude_session_pid() -> int | None:
    """The PID of the Claude session that this process runs under, or None."""
    return next((pid for pid, _ in oslayer.parent_chain() if claude_session_name(pid)), None)


def identity(bus: Bus | None = None) -> str | None:
    """claude:<name> of the registry entry of a parent claude process."""
    pid = claude_session_pid()
    name = claude_session_name(pid) if pid else None  # read again: the file can go between the two reads
    return f"claude:{name}" if name else None

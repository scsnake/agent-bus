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
    return Path(os.environ.get("CLAUDE_CONFIG_DIR") or oslayer.user_home() / ".claude") / "sessions"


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
    if hits:
        return hits[0]
    return entry_by_session(name)


def claude_key_file(pid, sock: str) -> Path:
    """<pid>.<sha256 of the endpoint>.key. Windows paths are case-insensitive: there, Claude Code hashes
    the lowercase pipe path (checked with 2.1.337). The exact path is tried first."""
    names = [f"{pid}.{hashlib.sha256(p.encode('utf-8')).hexdigest()}.key" for p in dict.fromkeys((sock, sock.lower()))]
    for n in names:
        if (claude_sessions_dir() / n).exists():
            return claude_sessions_dir() / n
    return claude_sessions_dir() / names[0]  # the error names the exact-path file


def entry_by_session(session_id: str) -> dict | None:
    """The live registry entry with this sessionId (a node binds it: stable over /rename)."""
    hits = find_entries(lambda e: e.get("sessionId") == session_id and e.get("messagingSocketPath"))
    return hits[0] if hits else None


def send_claude(name: str, text: str, sender: str) -> str:
    e = claude_entry(name)
    if e is None:
        raise BusError(f"no live Claude session named {name!r}")
    return post_entry(e, text, sender, f"Claude session {name}")


def post_entry(e: dict, text: str, sender: str, what: str) -> str:
    sock = e["messagingSocketPath"]
    key = claude_key_file(e["pid"], sock)
    with open(key, encoding="utf-8") as f:
        token = json.load(f)["peerToken"]
    lines = [{"type": "auth", "token": token},
             {"type": "user", "message": {"role": "user", "content": text}, "from": f"agent-bus:{sender}"}]
    # A Unix socket on macOS and Linux, a named pipe on Windows (DESIGN.md 10.2 W4).
    oslayer.post_local(sock, "".join(json.dumps(x) + "\n" for x in lines).encode("utf-8"), timeout=10)
    return f"posted to {what}"


def send(bus: Bus, target: str, text: str, sender: str) -> str:
    return send_claude(target, text, sender)


def liveness(bus: Bus, target: str) -> bool:
    return claude_entry(target) is not None


# ---------- nodes: the native id is the registry sessionId (DESIGN.md 11) ----------

def send_native(bus: Bus, native_id: str, text: str, sender: str) -> str:
    e = entry_by_session(native_id)
    if e is None:
        raise BusError(f"no live Claude session with session id {native_id}")
    return post_entry(e, text, sender, f"Claude session {e.get('name') or native_id}")


def liveness_native(bus: Bus, native_id: str) -> bool:
    return entry_by_session(native_id) is not None


def state_native(bus: Bus, native_id: str) -> str | None:
    """The registry status (idle, busy, shell) of a live session, or None."""
    e = entry_by_session(native_id)
    return (e.get("status") or "live") if e else None


def native_of(bus: Bus, target: str) -> str | None:
    """The sessionId of the live session that claude:<target> names, or None."""
    e = claude_entry(target)
    return e.get("sessionId") if e else None


def entry_for_pid(pid) -> dict | None:
    """The live registry entry of this Claude process (its start time checked), or None."""
    try:
        with open(claude_sessions_dir() / f"{pid}.json", encoding="utf-8") as fh:
            e = json.load(fh)
    except (OSError, ValueError):
        return None
    return e if isinstance(e, dict) and entry_alive(e) else None


def shell_identity(bus: Bus, pid: int, env=None, allow_subagent: bool = False) -> dict:
    """The Claude session whose process (pid, from the parent chain) runs this shell command."""
    e = entry_for_pid(pid)
    if not e or not e.get("sessionId"):
        raise BusError(f"no live Claude registry entry with a session id for process {pid}")
    raw = [f"claude:{e['name']}"] if e.get("name") else []
    return {"kind": KIND, "native_id": e["sessionId"], "cwd": e.get("cwd"), "raw": raw,
            "display": e.get("name") or e["sessionId"]}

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
    """The PID of the nearest Claude session that this process runs under (a live registry entry, with a
    name or not: an unnamed session can join the bus as a node), or None."""
    return next((pid for pid, _ in oslayer.parent_chain() if entry_for_pid(pid)), None)


def identity(bus: Bus | None = None) -> str | None:
    """claude:<name> of the registry entry of a parent claude process."""
    pid = claude_session_pid()
    name = claude_session_name(pid) if pid else None  # read again: the file can go between the two reads
    return f"claude:{name}" if name else None


# ---------- the model of a session (bus ls; DESIGN.md 11.12) ----------

# The last assistant entry is near the end of the transcript, but large attachment entries (hook output, pasted
# files) can come after it: read further back in steps.
TAIL_STEPS = (256 * 1024, 2 * 1024 * 1024, 16 * 1024 * 1024)


def transcript_of(session_id: str) -> Path | None:
    """projects/<folder>/<sessionId>.jsonl under the Claude config folder, or None."""
    root = claude_sessions_dir().parent / "projects"
    found = glob.glob(str(root / "*" / f"{glob.escape(session_id)}.jsonl"))
    return Path(found[0]) if found else None


def cwd_native(bus: Bus, native_id: str) -> str | None:
    e = entry_by_session(native_id)
    return e.get("cwd") if e else None


def title_native(bus: Bus, native_id: str) -> str | None:
    """The Claude session's current /rename name, or None."""
    e = entry_by_session(native_id)
    name = (e.get("name") or "").strip() if e else ""
    return name or None


def model_native(bus: Bus, native_id: str) -> str | None:
    """'<model> <effort>' of the last assistant entry in the session's transcript, or None."""
    f = transcript_of(native_id)
    if f is None:
        return None
    try:
        with open(f, "rb") as fh:
            size = fh.seek(0, 2)
            for step in TAIL_STEPS:
                fh.seek(max(0, size - step))
                found = _last_model(fh.read().decode("utf-8", errors="replace").splitlines())
                if found or step >= size:
                    return found
    except OSError:
        return None
    return None


def _last_model(lines: list[str]) -> str | None:
    for line in reversed(lines):
        if '"assistant"' not in line or '"model"' not in line:
            continue
        try:
            e = json.loads(line)
        except ValueError:
            continue
        m = (e.get("message") or {}).get("model") if e.get("type") == "assistant" else None
        if isinstance(m, str) and m and not m.startswith("<"):  # "<synthetic>": a message made by Claude Code
            effort = e.get("effort")
            return f"{m} {effort}" if isinstance(effort, str) and effort else m
    return None

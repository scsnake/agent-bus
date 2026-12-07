"""Claude Code hooks for bus workers (DESIGN.md 7.12): a worker must not wait on the user.

Run as `bus hook pretool` (PreToolUse, matcher AskUserQuestion) and `bus hook stop` (Stop). Both read the
hook JSON on stdin. Neither may break the session: any error is logged and the hook exits 0 with no output.

- pretool: when this session owns an open bus task, deny AskUserQuestion and tell the model to ask the
  task giver with task_update(id, "blocked", question). Nobody answers a dialog in an unattended session.
- stop: when the turn ends while this session owns a claimed or running task, the turn's last tool call
  was not a task_update for that task, and the turn's last text asks a question, set the task to blocked
  with that text as the note. So a question that the worker wrote as plain text still reaches the task
  giver. A turn that ends without a question, or while the session has background work in flight
  (Stop input `background_tasks`, which wakes the session again), is left alone: the sweep's silent
  notice covers a worker that then says nothing. The text comes from the Stop input
  `last_assistant_message`; the transcript is read for it only when the field is missing (seen
  2026-12-07: at Stop time the transcript did not yet hold the turn's last message).
"""
import glob
import json
import re
import traceback
from pathlib import Path

from .deliver import claude_sessions_dir, entry_alive
from .ops import routable, update_task
from .store import MAX_MESSAGE_CHARS, Bus, BusError

ASK_TOOLS = ("AskUserQuestion",)
UPDATE_TOOL_SUFFIX = "task_update"  # mcp__agent-bus__task_update; the CLI form is `bus ... task update N`
QUESTION_TAIL = 400  # a question in the last 400 characters of the turn's text
# A ? in a URL or in inline code is no question. The URL match stops before closing punctuation, so the
# ? of "Should I use https://example.org?" stays.
NOT_PROSE = re.compile(r"https?://\S+?(?=[?\uff1f.,!)\]]*(?:\s|$))|`[^`\n]*`")
AUTO_PREFIX = "(auto: the worker's turn ended with no task update; its last message follows) "


def session_address(session_id: str | None) -> str | None:
    """claude:<name> of the live registry entry with this session id, or None."""
    if not session_id:
        return None
    for path in glob.glob(str(claude_sessions_dir() / "*.json")):
        try:
            e = json.load(open(path))
        except (OSError, ValueError):
            continue
        if e.get("sessionId") == session_id and e.get("name") and entry_alive(e):
            address = f"claude:{e['name']}"
            return address if routable(address) else None
    return None


def owned_tasks(bus: Bus, address: str, states: tuple) -> list[dict]:
    marks = ",".join("?" * len(states))
    return [dict(r) for r in bus.db.execute(
        f"SELECT * FROM tasks WHERE owner=? AND state IN ({marks}) ORDER BY id", (address, *states))]


def pretool(bus: Bus, data: dict) -> dict | None:
    if data.get("tool_name") not in ASK_TOOLS:
        return None
    address = session_address(data.get("session_id"))
    tasks = owned_tasks(bus, address, ("claimed", "running", "blocked")) if address else []
    if not tasks:
        return None
    t = tasks[0]
    reason = (f"You are working on agent-bus task {t['id']} for {t['creator']}, and nobody watches this session. "
              f"Do not ask the user. Ask the task giver instead: task_update({t['id']}, \"blocked\", "
              f"\"<your question and the options>\"), then end your turn. The answer comes back as a bus message.")
    return {"hookSpecificOutput": {"hookEventName": "PreToolUse", "permissionDecision": "deny",
                                   "permissionDecisionReason": reason}}


def read_transcript(path: str | None) -> list[dict]:
    out = []
    try:
        with open(path) as f:
            for line in f:
                try:
                    out.append(json.loads(line))
                except ValueError:
                    continue
    except (OSError, TypeError):
        pass
    return out


def _parts(rec: dict) -> list:
    content = (rec.get("message") or {}).get("content")
    return content if isinstance(content, list) else []


def turn_start(rec: dict) -> bool:
    """A user record that is a prompt (a bus message included), not a tool result."""
    if rec.get("type") != "user":
        return False
    content = (rec.get("message") or {}).get("content")
    if isinstance(content, str):
        return True
    return any(isinstance(p, dict) and p.get("type") != "tool_result" for p in content or [])


def last_tool_use(records: list[dict]) -> dict | None:
    """The last tool call of the current turn: an update in an earlier turn does not count."""
    for rec in reversed(records):
        if turn_start(rec):
            return None
        if rec.get("type") == "assistant":
            for part in reversed(_parts(rec)):
                if isinstance(part, dict) and part.get("type") == "tool_use":
                    return part
    return None


def asks(text: str) -> bool:
    tail = NOT_PROSE.sub(" ", text)[-QUESTION_TAIL:]
    return "?" in tail or "\uff1f" in tail


def last_text(records: list[dict]) -> str:
    """The last assistant text of the current turn."""
    for rec in reversed(records):
        if turn_start(rec):
            return ""
        if rec.get("type") == "assistant":
            text = "\n".join(p.get("text", "") for p in _parts(rec) if isinstance(p, dict) and p.get("type") == "text")
            if text.strip():
                return text.strip()
    return ""


def reported(tool: dict | None, task_id: int) -> bool:
    """The turn's last tool call was a task update for this task (MCP tool or the bus CLI)."""
    if not tool:
        return False
    name, args = tool.get("name", ""), tool.get("input") or {}
    if name.endswith(UPDATE_TOOL_SUFFIX):
        try:
            return int(args.get("task_id")) == int(task_id)
        except (TypeError, ValueError):
            return False
    command = " ".join(str(args.get("command", "")).split()) if name == "Bash" else ""
    # `bus [--as X] task update N ...` with exactly this N (not 10 for 1); bus may be a path.
    return re.search(rf"(?:^|[\s/;&|])bus\b[^;&|]*\btask update {int(task_id)}(?![\w.])", command) is not None


def stop(bus: Bus, data: dict, deliver=None) -> list[int]:
    """Block each open task of this session that the turn left without a report. Returns the task ids."""
    address = session_address(data.get("session_id"))
    tasks = owned_tasks(bus, address, ("claimed", "running")) if address else []
    if not tasks:
        return []
    if data.get("background_tasks"):  # background work wakes the session again: it is not waiting on anyone
        return []
    records = read_transcript(data.get("transcript_path"))
    tool = last_tool_use(records)
    given = data.get("last_assistant_message")
    text = given if isinstance(given, str) and given.strip() else last_text(records)
    if not asks(text):
        return []
    blocked = []
    for t in tasks:
        if reported(tool, t["id"]):
            continue
        room = MAX_MESSAGE_CHARS - len(AUTO_PREFIX) - 300  # 300: notice header and prefix
        note = AUTO_PREFIX + (text if len(text) <= room else text[:room] + " [... cut]")
        try:
            update_task(bus, address, t["id"], "blocked", note, deliver=deliver, if_updated_at=t["updated_at"])
            blocked.append(t["id"])
        except BusError as e:  # changed meanwhile: the worker or the creator acted first
            bus.log("hook_stop_skip", task=t["id"], error=str(e)[:200])
    if blocked:
        bus.log("hook_stop_blocked", owner=address, tasks=blocked)
    return blocked


def run(kind: str, stdin, stdout, bus: Bus | None = None, deliver=None) -> int:
    """Entry for `bus hook <kind>`. Always exit 0: a hook error must never stop the session."""
    b = bus
    try:
        data = json.loads(stdin.read() or "{}")
        b = b or Bus()
        if kind == "pretool":
            out = pretool(b, data)
            if out:
                stdout.write(json.dumps(out) + "\n")
        elif kind == "stop":
            stop(b, data, deliver=deliver)
    except Exception as e:  # never break the session
        try:
            where = traceback.extract_tb(e.__traceback__)[-1]
            (b or Bus()).log("hook_error", kind=kind, error=str(e)[:300], at=f"{Path(where.filename).name}:{where.lineno}")
        except Exception:
            pass
    return 0

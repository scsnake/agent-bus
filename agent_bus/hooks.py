"""Claude Code hooks for bus workers (DESIGN.md 7.12): a worker must not wait on the user.

Run as `bus hook pretool` (PreToolUse, matcher AskUserQuestion) and `bus hook stop` (Stop). Both read the
hook JSON on stdin. Neither may break the session: any error is logged and the hook exits 0 with no output.
Both run in every Claude Code session on the host, so each checks the cheap things first (its tool, its
session address, the question) and opens the bus only when it may act.

- pretool: when this session owns an open bus task, deny AskUserQuestion and tell the model to ask the
  task giver with task_update(id, "blocked", question). Nobody answers a dialog in an unattended session.
- stop: when the turn's last text asks a question and this session owns a claimed or running task, set
  the task to blocked with that text as the note. With several such tasks, only the task that the
  question is about is blocked (question_tasks): the tasks the text names ("task 17", "#17"), else the
  one updated last. So a question that the worker wrote as plain text still
  reaches the task giver. A successful blocked/done/failed update already took the task out of that set;
  a `running` update does not tell the task giver anything, so it does not stop the hook. A turn that ends
  without a question, or while the session has background work in flight (Stop input `background_tasks`,
  which wakes the session again), is left alone: the sweep's silent notice covers a worker that then says
  nothing. The text comes from the Stop input `last_assistant_message`; the transcript is read for it only
  when the field is missing (seen 2026-12-07: at Stop time the transcript did not yet hold the turn's last
  message).
"""
import json
import re
import sqlite3
import traceback
from pathlib import Path

from .adapters import claude
from .address import routable
from .ops import update_task
from .store import MAX_MESSAGE_CHARS, Bus, BusError, bus_dir

ASK_TOOLS = ("AskUserQuestion",)
QUESTION_TAIL = 400  # a question in the last 400 characters of the turn's text
# A ? in code or in a URL is no question: fenced blocks (an unclosed one runs to the end), inline code,
# and URLs. The URL match stops before closing punctuation, so the ? of "Use https://example.org?" stays.
NOT_PROSE = re.compile(r"(?s:```.*?(?:```|\Z))|`[^`\n]*`|https?://\S+?(?=[?？.,!)\]]*(?:\s|$))")
AUTO_PREFIX = "(auto: the worker's turn ended with this question, and the task is still open) "
CUT = "[... cut] "
TASK_REF = re.compile(r"(?i)\btask\s*#?\s*(\d+)\b|#(\d+)\b")


def session_address(session_id: str | None) -> str | None:
    """claude:<name> of the live registry entry with this session id, or None."""
    if not session_id:
        return None
    for e in claude.find_entries(lambda e: e.get("sessionId") == session_id and e.get("name")):
        address = f"claude:{e['name']}"
        return address if routable(address) else None
    return None


def question_tasks(tasks: list[dict], text: str) -> list[dict]:
    """The open tasks that a question is about. One task: that task. Several: the ones the text names
    ("task 17", "#17"); when it names none of them, the task updated last (claimed or sent `running`
    last), which is most likely the one the worker works on now."""
    if len(tasks) <= 1:
        return tasks
    ids = {int(a or b) for a, b in TASK_REF.findall(text)}
    named = [t for t in tasks if t["id"] in ids]
    return named or [max(tasks, key=lambda t: (t["updated_at"], t["id"]))]


def joined_node(session_id: str | None) -> bool:
    """True when this Claude session joined the bus as a node. A read-only query, not a Bus: the hooks run in
    every session, and only a possible action may open the bus (agy review W4)."""
    if not session_id:
        return False
    db = bus_dir() / "bus.db"
    if not db.exists():
        return False
    try:
        con = sqlite3.connect(f"{db.as_uri()}?mode=ro", uri=True, timeout=1)
        try:
            return con.execute("SELECT 1 FROM nodes WHERE kind = 'claude' AND native_id = ?",
                               (session_id,)).fetchone() is not None
        finally:
            con.close()
    except sqlite3.Error:  # no nodes table yet, or locked: no node
        return False


def pretool_address(data: dict) -> str | None:
    """The session address when the hook may act (the tool is a question dialog), else None. No bus.
    "": no native name, but the session joined as a node (pretool looks the node up)."""
    if data.get("tool_name") not in ASK_TOOLS:
        return None
    sid = data.get("session_id")
    return session_address(sid) or ("" if joined_node(sid) else None)


def node_or(bus: Bus, session_id: str | None, address: str | None) -> str | None:
    """@name when this Claude session joined as a node (its tasks name the node), else the address."""
    node = bus.node_by_native("claude", session_id) if session_id else None
    return f"@{node['name']}" if node else address


def pretool(bus: Bus, data: dict, address: str | None = None) -> dict | None:
    if data.get("tool_name") not in ASK_TOOLS:
        return None
    address = node_or(bus, data.get("session_id"), address or session_address(data.get("session_id")) or None)
    tasks = bus.owned_tasks(address, ("claimed", "running", "blocked")) if address else []
    if not tasks:
        return None
    t = tasks[0]
    others = [x["id"] for x in tasks[1:]]
    also = f" (you also own open tasks {', '.join(map(str, others))})" if others else ""
    reason = (f"You are working on agent-bus task {t['id']} for {t['creator']}{also}, and nobody watches this "
              f"session. Do not ask the user. Ask the task giver instead: task_update({t['id']}, \"blocked\", "
              f"\"<your question and the options>\"), then end your turn. The answer comes back as a bus message.")
    return {"hookSpecificOutput": {"hookEventName": "PreToolUse", "permissionDecision": "deny",
                                   "permissionDecisionReason": reason}}


def read_transcript(path: str | None) -> list[dict]:
    out = []
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            for line in f:
                try:
                    rec = json.loads(line)
                except ValueError:
                    continue
                if isinstance(rec, dict):
                    out.append(rec)
    except (OSError, TypeError):
        pass
    return out


def _parts(rec: dict) -> list:
    message = rec.get("message")
    content = message.get("content") if isinstance(message, dict) else None
    return content if isinstance(content, list) else []


def turn_start(rec: dict) -> bool:
    """A user record that is a prompt (a bus message included), not a tool result."""
    if rec.get("type") != "user":
        return False
    message = rec.get("message")
    content = message.get("content") if isinstance(message, dict) else None
    if isinstance(content, str):
        return True
    return any(isinstance(p, dict) and p.get("type") != "tool_result" for p in content or [])


def asks(text: str) -> bool:
    tail = NOT_PROSE.sub(" ", text)[-QUESTION_TAIL:]
    return "?" in tail or "？" in tail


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


def stop_plan(data: dict) -> tuple[str, str] | None:
    """(address, question text) when the Stop hook may act, else None. Needs no bus."""
    sid = data.get("session_id")
    address = session_address(sid) or ("" if joined_node(sid) else None)  # "": a node with no native name
    if address is None:
        return None
    if data.get("background_tasks"):  # background work wakes the session again: it is not waiting on anyone
        return None
    given = data.get("last_assistant_message")
    text = given if isinstance(given, str) and given.strip() else last_text(read_transcript(data.get("transcript_path")))
    if not asks(text):
        return None
    return address, text


def stop(bus: Bus, data: dict, deliver=None, plan: tuple[str, str] | None = None) -> list[int]:
    """Block the claimed or running task of this session that the question is about (question_tasks)
    when its turn ended with a question."""
    plan = plan or stop_plan(data)
    if not plan:
        return []
    address, text = plan
    address = node_or(bus, data.get("session_id"), address or None)
    if not address:
        return []
    tasks = question_tasks(bus.owned_tasks(address, ("claimed", "running")), text)
    room = MAX_MESSAGE_CHARS - len(AUTO_PREFIX) - len(CUT) - 300  # 300: notice header and prefix
    # Keep the end: the question is there.
    note = AUTO_PREFIX + (text if len(text) <= room else CUT + text[-room:])
    blocked = []
    for t in tasks:
        try:
            update_task(bus, address, t["id"], "blocked", note, deliver=deliver, if_updated_at=t["updated_at"])
            blocked.append(t["id"])
        except BusError as e:  # changed meanwhile: the worker or the creator acted first
            bus.log("hook_stop_skip", task=t["id"], error=str(e)[:200])
    if blocked:
        bus.log("hook_stop_blocked", owner=address, tasks=blocked)
    return blocked


def run(kind: str, stdin, stdout, bus: Bus | None = None, deliver=None) -> int:
    """Entry for `bus hook <kind>`. Always exit 0: a hook error must never stop the session.
    A Bus that this function opens, it closes (also after an error); the caller closes its own."""
    b = bus
    try:
        data = json.loads(stdin.read() or "{}")
        if not isinstance(data, dict):
            return 0
        if kind == "pretool":
            address = pretool_address(data)
            if address is not None:
                b = b or Bus()
                out = pretool(b, data, address)
                if out:
                    stdout.write(json.dumps(out) + "\n")
        elif kind == "stop":
            plan = stop_plan(data)
            if plan:
                b = b or Bus()
                stop(b, data, deliver=deliver, plan=plan)
    except Exception as e:  # never break the session
        try:
            where = traceback.extract_tb(e.__traceback__)[-1]
            b = b or Bus()
            b.log("hook_error", kind=kind, error=str(e)[:300], at=f"{Path(where.filename).name}:{where.lineno}")
        except Exception:
            pass
    finally:
        if b is not None and b is not bus:
            try:
                b.close()
            except Exception:
                pass
    return 0

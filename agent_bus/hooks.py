"""Claude Code hooks for bus workers (DESIGN.md 7.12): a worker must not wait on the user.
Also `agy-pre` (12.2), `agy-pretool` (PreToolUse ask_question guardrail for agy 1.6.4+), and
`prompt` (15.1: `$device/name` in a prompt, for Codex and Claude Code).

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
import os
import re
import sqlite3
import time
import traceback
from pathlib import Path

from . import complete, oslayer
from .adapters import agy, claude
from .address import TARGET_RE, routable
from .ops import deliver_hook, update_task
from .store import FINAL_TASK_STATES, MAX_MESSAGE_CHARS, Bus, BusError, bus_dir

ASK_TOOLS = ("AskUserQuestion",)
AGY_ASK_TOOLS = ("ask_question",)
OPEN_WORKER_STATES = ("claimed", "running", "blocked")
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


def _deny_ask_reason(tasks: list[dict]) -> str:
    t = tasks[0]
    others = [x["id"] for x in tasks[1:]]
    also = f" (you also own open tasks {', '.join(map(str, others))})" if others else ""
    return (f"You are working on agent-bus task {t['id']} for {t['creator']}{also}, and nobody watches this "
            f"session. Do not ask the user. Ask the task giver instead: task_update({t['id']}, \"blocked\", "
            f"\"<your question and the options>\"), then end your turn. The answer comes back as a bus message.")


def pretool(bus: Bus, data: dict, address: str | None = None) -> dict | None:
    if data.get("tool_name") not in ASK_TOOLS:
        return None
    address = node_or(bus, data.get("session_id"), address or session_address(data.get("session_id")) or None)
    tasks = bus.owned_tasks(address, OPEN_WORKER_STATES) if address else []
    if not tasks:
        return None
    reason = _deny_ask_reason(tasks)
    return {"hookSpecificOutput": {"hookEventName": "PreToolUse", "permissionDecision": "deny",
                                   "permissionDecisionReason": reason}}


TRANSCRIPT_TAIL_BYTES = 262_144


def _parse_transcript_lines(lines) -> list[dict]:
    out: list[dict] = []
    for raw in lines:
        try:
            line = raw.decode("utf-8", errors="replace") if isinstance(raw, (bytes, bytearray)) else raw
            rec = json.loads(line)
        except ValueError:
            continue
        if isinstance(rec, dict):
            out.append(rec)
    return out


def _tail_has_turn_signal(records: list[dict]) -> bool:
    for rec in reversed(records):
        if turn_start(rec):
            return True
        if rec.get("type") == "assistant":
            text = "\n".join(p.get("text", "") for p in _parts(rec) if isinstance(p, dict) and p.get("type") == "text")
            if text.strip():
                return True
    return False


def read_transcript(path: str | None, tail_bytes: int = TRANSCRIPT_TAIL_BYTES) -> list[dict]:
    if not path:
        return []
    try:
        with open(path, "rb") as f:
            size = f.seek(0, os.SEEK_END)
            if tail_bytes and size > tail_bytes:
                f.seek(max(0, size - tail_bytes), os.SEEK_SET)
                f.readline()  # discard partial first line
                tail = _parse_transcript_lines(f)
                if _tail_has_turn_signal(tail):
                    return tail
            f.seek(0, os.SEEK_SET)
            return _parse_transcript_lines(f)
    except (OSError, TypeError):
        return []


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


# ---------- agy PreInvocation hook (DESIGN.md 12.2) ----------

def agy_hook_target(conv: str | None, root: Path | None = None, now: float | None = None,
                    check_token: bool = True) -> tuple[str | None, bool, bool]:
    """Read-only fast gate for `bus hook agy-pre`: (node_name, has_queued, needs_token).

    Opens no writable Bus and creates no files for normal non-bus agy conversations.
    """
    if not isinstance(conv, str) or not TARGET_RE["agy"].fullmatch(conv):
        return None, False, False
    root = Path(root or bus_dir())
    db = root / "bus.db"
    if not db.exists():
        return None, False, False
    t_now = time.time() if now is None else now
    try:
        con = sqlite3.connect(f"{db.as_uri()}?mode=ro", uri=True, timeout=1)
        try:
            try:
                nr = con.execute("SELECT name FROM nodes WHERE kind='agy' AND native_id=?", (conv,)).fetchone()
            except sqlite3.Error:
                nr = None
            node_name = nr[0] if nr else None
            raw = f"agy:{conv}"
            recs = [raw] + ([f"@{node_name}"] if node_name else [])
            marks = ",".join("?" * len(recs))
            has_queued = con.execute(
                f"SELECT 1 FROM messages WHERE recipient IN ({marks})"
                " AND state IN ('queued','passive','bound_queued','bound_passive') AND expires_at >= ? LIMIT 1",
                (*recs, t_now),
            ).fetchone() is not None
            is_bus = node_name is not None
            if not is_bus:
                final = ",".join("?" * len(FINAL_TASK_STATES))
                is_bus = con.execute(
                    f"SELECT 1 FROM tasks WHERE (creator=? OR assignee=? OR owner=?) AND state NOT IN ({final}) LIMIT 1",
                    (raw, raw, raw, *FINAL_TASK_STATES),
                ).fetchone() is not None
        finally:
            con.close()
    except sqlite3.Error:
        return None, False, False
    needs_token = False
    if is_bus and check_token:
        # require_lock: the hook runs inside a turn, so RUN_STATE_RUNNING is true now but not when idle.
        needs_token = agy.resolve_token(root, conv, require_lock=True) is None
        if needs_token and oslayer.IS_WINDOWS:
            try:
                if agy.auto_capture_from_ancestors(root, conv) is not None:
                    needs_token = False
            except Exception:
                pass
    return node_name, has_queued, needs_token


def agy_pre_plan(data: dict, bus: Bus | None = None) -> tuple[str, str | None, bool, bool] | None:
    """(conv, node_name, has_queued, warn_token) when `agy-pre` must act, else None. Opens no writable Bus."""
    conv = data.get("conversationId")
    if not isinstance(conv, str) or not TARGET_RE["agy"].fullmatch(conv):
        return None
    root = bus.root if bus is not None else bus_dir()
    now = bus.now() if bus is not None else None
    inv = data.get("invocationNum", 0)
    node_name, has_queued, needs_token = agy_hook_target(conv, root=root, now=now, check_token=inv == 0)
    warn_token = (inv == 0) and needs_token
    if not has_queued and not warn_token:
        return None
    return conv, node_name, has_queued, warn_token


def agy_pre(bus: Bus | None, data: dict, plan=None) -> tuple[dict, Bus | None]:
    """Build PreInvocationHookResult (`{}` or `{"injectSteps": [{"systemMessage": ...}]}`) for agy."""
    plan = plan if plan is not None else agy_pre_plan(data, bus)
    if not plan:
        return {}, bus
    conv, node_name, has_queued, warn_token = plan
    parts = []
    addr = f"@{node_name}" if node_name else f"agy:{conv}"
    if warn_token:
        parts.append(f"[agent-bus] Wake token missing or expired for {addr}: run `bus agy-capture` in your "
                     f"shell tool so other sessions can wake you while idle.")
    if has_queued:
        bus = bus or Bus()
        # Independently verify the calling agy process via kernel executable + kernel-held presence lock
        # (never `.env` token files written by agy_capture or stdin JSON `conversationId`); ordinary unbound
        # messages still deliver across shared agy processes while bound messages stay protected.
        from . import mcp_server
        from .delivery import old_server_hint, pointer_kind, pointer_text
        verified = mcp_server._verified_agy_session_id(max_hops=4)
        expected = f"agy:{conv}"
        claim_native = verified if verified == expected else None
        recs = [expected] + ([f"@{node_name}"] if node_name else [])
        for m in deliver_hook(bus, recs, verified_native=claim_native, require_verified=True, planned_native=expected):
            tref = m.get("task_ref") or m["task_id"]
            if m["expected_native"]:
                # Only the notice: a shell command of agy can run this hook too, and nothing proves who wrote its
                # stdin (agy can close it before we look). The MCP server checks its host before it shows the text.
                parts.append(pointer_text(m["sender"], m["recipient"], m["id"], tref,
                                          action=pointer_kind(m["body"], tref), bound=True) + old_server_hint())
                continue
            parts.append(f"{m['body']} Your bus address is {m['recipient']}.")
    if not parts:
        return {}, bus
    return {"injectSteps": [{"systemMessage": {"systemMessage": "\n\n".join(parts)}}]}, bus


def agy_pretool_tasks(convs: list[str], root: Path | None = None, bus: Bus | None = None) -> list[dict]:
    """Open worker tasks owned by any of these agy conversation IDs (or their @node names).

    Read-only fast path when `bus` is None: opens no writable Bus and creates no files for
    non-bus conversations.
    """
    valid = list(dict.fromkeys(c for c in convs if isinstance(c, str) and TARGET_RE["agy"].fullmatch(c)))
    if not valid:
        return []
    if bus is not None:
        owners = []
        for conv in valid:
            owners.append(f"agy:{conv}")
            node = bus.node_by_native("agy", conv)
            if node:
                owners.append(f"@{node['name']}")
        seen: dict[int, dict] = {}
        for owner in dict.fromkeys(owners):
            for t in bus.owned_tasks(owner, OPEN_WORKER_STATES):
                seen[t["id"]] = t
        return sorted(seen.values(), key=lambda t: (1 if t["state"] == "blocked" else 0, t["id"]))
    db = (Path(root or bus_dir()) / "bus.db").resolve()
    if not db.exists():
        return []
    try:
        con = sqlite3.connect(f"{db.as_uri()}?mode=ro", uri=True, timeout=1)
        try:
            owners = [f"agy:{c}" for c in valid]
            c_marks = ",".join("?" * len(valid))
            try:
                for (name,) in con.execute(
                        f"SELECT name FROM nodes WHERE kind='agy' AND native_id IN ({c_marks})", valid):
                    owners.append(f"@{name}")
            except sqlite3.Error:
                pass
            owners = list(dict.fromkeys(owners))
            o_marks = ",".join("?" * len(owners))
            s_marks = ",".join("?" * len(OPEN_WORKER_STATES))
            rows = con.execute(
                f"SELECT id, creator, state FROM tasks WHERE owner IN ({o_marks}) AND state IN ({s_marks}) "
                "ORDER BY CASE state WHEN 'blocked' THEN 1 ELSE 0 END, id",
                (*owners, *OPEN_WORKER_STATES),
            ).fetchall()
            return [{"id": r[0], "creator": r[1], "state": r[2]} for r in rows]
        finally:
            con.close()
    except sqlite3.Error:
        return []


def agy_pretool(bus: Bus | None, data: dict) -> dict:
    """Build agy PreToolUse hook decision (`allow`, or `deny` for ask_question during an open bus task)."""
    tool_call = data.get("toolCall")
    tool_name = tool_call.get("name") if isinstance(tool_call, dict) else ""
    if tool_name not in AGY_ASK_TOOLS:
        return {"decision": "allow"}
    convs = [c for c in (data.get("conversationId"), data.get("rootConversationId"))
             if isinstance(c, str) and TARGET_RE["agy"].fullmatch(c)]
    if not convs:
        return {"decision": "allow"}
    tasks = agy_pretool_tasks(convs, root=bus.root if bus is not None else None, bus=bus)
    if not tasks:
        return {"decision": "allow"}
    return {"decision": "deny", "reason": _deny_ask_reason(tasks)}


def mention_text(bus: Bus | None, prompt) -> tuple[str, Bus | None]:
    """The explanation of `$device/name` in a prompt, or "". Opens the bus only when the prompt has such a token."""
    tokens = complete.mentions(prompt)
    if not tokens or (bus is None and not (bus_dir() / "bus.db").exists()):
        return "", bus
    bus = bus or Bus()
    return complete.explain(bus, tokens), bus


def _hook_auto_join(bus: Bus | None, kind: str, data: dict, deliver=None) -> tuple[str, Bus | None]:
    """Handle `AGENT_BUS_AUTO_JOIN` inside a hook when the session has not auto-joined yet.

    Always catches errors internally so callers keep the opened `bus` (for clean close) and never
    lose `$device/name` mention expansion.
    """
    from . import delivery, ops as _ops
    from .adapters import codex as _codex
    spec = os.environ.get(_ops.AUTO_JOIN_ENV, "").strip()
    if not spec:
        return "", bus
    tok = os.environ.get(_ops.AUTO_JOIN_TOKEN_ENV, "").strip()
    tok_kind = tok.split(":", 1)[0] if ":" in tok else ""

    def _safe_log(**kw) -> None:
        if bus is not None:
            try:
                bus.log("hook_auto_join_error", **kw)
            except Exception:
                pass

    try:
        if kind == "agy-pre":
            if tok_kind and tok_kind != "agy":
                return "", bus
            conv = data.get("conversationId")
            root_conv = data.get("rootConversationId")
            if not isinstance(conv, str) or not TARGET_RE["agy"].fullmatch(conv):
                return "", bus
            if isinstance(root_conv, str) and root_conv and root_conv != conv:
                return "", bus  # do not auto-join subagent conversations
            bus = bus or Bus()
            if _ops.auto_join_already_handled(bus, "agy", conv, token=tok):
                return "", bus
            # Use require_lock=True so Windows captures a durable `.env` token instead of transient RUN_STATE_RUNNING.
            if not agy.resolve_token(bus.root, conv, require_lock=True):
                agy.auto_capture_from_ancestors(bus.root, conv)
            ident = delivery.attach_term_slot_safe({
                "kind": "agy", "native_id": conv, "cwd": os.getcwd(),
                "raw": [f"agy:{conv}"], "display": conv,
            })
            res = _ops.auto_join_from_env(bus, ident, spec=spec, deliver=deliver, token=tok)
            if res and res.get("warning"):
                return f"[agent-bus] Auto-joined as {res['address']} (unassigned: {res['warning']}).", bus
            return "", bus
        if kind in ("prompt", "session-start"):
            if data.get("agent_id"):
                return "", bus  # do not auto-join Codex subagent hooks
            sid = data.get("session_id")
            ev_tid = data.get("thread_id") if isinstance(data.get("thread_id"), str) and data.get("thread_id") else None
            tpath = data.get("transcript_path") if isinstance(data.get("transcript_path"), str) else ""
            is_claude_tpath = bool(tpath and "/.claude/" in tpath.replace("\\", "/"))
            rollout_tid = _codex.rollout_thread_id(tpath) if tpath else None
            # Claude path: verified live Claude registry entry.
            if isinstance(sid, str) and sid and not rollout_tid and not ev_tid:
                e = claude.entry_by_session(sid)
                if e is not None:
                    if tok_kind and tok_kind != "claude":
                        return "", bus
                    bus = bus or Bus()
                    if _ops.auto_join_already_handled(bus, "claude", sid, token=tok):
                        return "", bus
                    ident = delivery.attach_term_slot_safe({
                        "kind": "claude", "native_id": sid, "cwd": e.get("cwd") or os.getcwd(),
                        "raw": [f"claude:{e['name']}"] if e.get("name") else [],
                        "display": e.get("name") or sid,
                    }, pid=e.get("pid"))
                    res = _ops.auto_join_from_env(bus, ident, spec=spec, deliver=deliver, token=tok)
                    if res and res.get("warning"):
                        return f"[agent-bus] Auto-joined as {res['address']} (unassigned: {res['warning']}).", bus
                    return "", bus
            if is_claude_tpath or tok_kind == "claude":
                return "", bus  # Claude session whose socket/entry is unavailable: never register as Codex
            # Positive Codex evidence only: prefer event thread_id -> rollout transcript -> codex-scoped session_id ->
            # inherited CODEX_THREAD_ID env var last (so nested Codex does not bind to parent's thread).
            env_tid = os.environ.get("CODEX_THREAD_ID") or None
            codex_tid = (
                ev_tid
                or rollout_tid
                or (sid if (tok_kind == "codex" and isinstance(sid, str) and sid) else None)
                or env_tid
            )
            if codex_tid and TARGET_RE["codex"].fullmatch(codex_tid):
                if tok_kind and tok_kind != "codex":
                    return "", bus
                bus = bus or Bus()
                if _ops.auto_join_already_handled(bus, "codex", codex_tid, token=tok):
                    return "", bus
                cwd = data.get("cwd") if isinstance(data.get("cwd"), str) and data.get("cwd") else os.getcwd()
                ident = delivery.attach_term_slot_safe({
                    "kind": "codex", "native_id": codex_tid, "cwd": cwd,
                    "raw": [f"codex:{codex_tid}"], "display": codex_tid,
                })
                res = _ops.auto_join_from_env(bus, ident, spec=spec, deliver=deliver, token=tok)
                if res and res.get("warning"):
                    return f"[agent-bus] Auto-joined as {res['address']} (unassigned: {res['warning']}).", bus
                return "", bus
            if kind == "session-start":
                return "", bus  # wait for prompt or first MCP call if SessionStart had no thread id
            # Fallback for Codex prompt hooks when no thread ID is exposed yet (only for codex token or unknown token).
            if tok_kind and tok_kind != "codex":
                return "", bus
            if tok and (bus is not None or (bus_dir() / "bus.db").exists()):
                bus = bus or Bus()
                if bus.meta_get(f"auto_join_token:{tok}") is not None:
                    return "", bus
            parsed = _ops.parse_auto_join_spec(spec)
            if parsed["role"] == "orchestrator":
                cmd = f"bus lead {parsed['name']}" if parsed["name"] else "bus lead"
            else:
                parts = ["bus join"]
                if parsed["name"]:
                    parts.append(parsed["name"])
                if parsed["lead"]:
                    parts.extend(["--lead", parsed["lead"]])
                cmd = " ".join(parts)
            return (f"[agent-bus] This session was launched with --bus {spec!r}. "
                    f"Run `{cmd}` in your shell tool (or call `bus_join`) if not joined yet."), bus
        return "", bus
    except BusError as e:
        _safe_log(kind=kind, spec=spec[:80], error=str(e)[:200])
        return f"[agent-bus] Auto-join (--bus {spec!r}) skipped: {e}", bus
    except Exception as e:
        _safe_log(kind=kind, spec=spec[:80], error=str(e)[:200])
        return "", bus


def run(kind: str, stdin, stdout, bus: Bus | None = None, deliver=None) -> int:
    """Entry for `bus hook <kind>`. Always exit 0: a hook error must never stop the session.
    A Bus that this function opens, it closes (also after an error); the caller closes its own."""
    b = bus
    try:
        data = json.loads(stdin.read() or "{}")
        if not isinstance(data, dict):
            if kind == "agy-pre":
                stdout.write("{}\n")
            elif kind == "agy-pretool":
                stdout.write('{"decision": "allow"}\n')
            return 0
        if kind == "pretool":
            address = pretool_address(data)
            if address is not None:
                b = b or Bus()
                out = pretool(b, data, address)
                if out:
                    stdout.write(json.dumps(out) + "\n")
        elif kind == "agy-pretool":
            out = agy_pretool(b, data)
            stdout.write(json.dumps(out, ensure_ascii=False) + "\n")
        elif kind == "stop":
            plan = stop_plan(data)
            if plan:
                b = b or Bus()
                stop(b, data, deliver=deliver, plan=plan)
        elif kind == "session-start":
            aj_text, b = _hook_auto_join(b, kind, data, deliver=deliver)
            if aj_text:
                stdout.write(json.dumps({"hookSpecificOutput": {"hookEventName": "SessionStart",
                                                                "additionalContext": aj_text}},
                                        ensure_ascii=False) + "\n")
        elif kind == "prompt":
            parts: list[str] = []
            aj_text, b = _hook_auto_join(b, kind, data, deliver=deliver)
            if aj_text:
                parts.append(aj_text)
            text, b = mention_text(b, data.get("prompt"))
            if text:
                parts.append(text)
            if parts:
                stdout.write(json.dumps({"hookSpecificOutput": {"hookEventName": "UserPromptSubmit",
                                                                "additionalContext": " ".join(parts)}},
                                        ensure_ascii=False) + "\n")
        elif kind == "agy-pre":
            plan = agy_pre_plan(data, b)
            out, b = agy_pre(b, data, plan=plan) if plan else ({}, b)
            if data.get("invocationNum", 0) == 0:  # the first model call of a turn
                try:
                    aj_text, b = _hook_auto_join(b, kind, data, deliver=deliver)
                except Exception as e:
                    aj_text = ""
                    b.log("hook_error", kind=kind, error=str(e)[:300]) if b else None
                if aj_text:
                    out = {"injectSteps": [*out.get("injectSteps", ()), {"systemMessage": {"systemMessage": aj_text}}]}
                try:
                    text, b = mention_text(b, data.get("lastUserInput"))
                except Exception as e:  # `out` can hold messages that are marked as delivered: always write it
                    text = ""
                    b.log("hook_error", kind=kind, error=str(e)[:300]) if b else None
                if text:
                    out = {"injectSteps": [*out.get("injectSteps", ()), {"systemMessage": {"systemMessage": text}}]}
            stdout.write(json.dumps(out, ensure_ascii=False) + "\n")
    except Exception as e:  # never break the session
        if kind == "agy-pre":
            stdout.write("{}\n")
        elif kind == "agy-pretool":
            stdout.write('{"decision": "allow"}\n')
            if b is None:  # stay strictly read-only: never create bus.db on malformed input
                return 0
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

"""Message delivery: queue, one attempt, pointer mode, liveness and identity (DESIGN.md 3.4, 7.6).

The CLI-specific parts are in adapters/ (one module per CLI). This module only picks the adapter for an
address kind, so it does not change when a CLI is added.
"""
import sqlite3
import time

from . import adapters, oslayer, servers
from .address import check_address, header, is_node, split_address
from .store import MAX_MESSAGE_CHARS, Bus, BusError

CUT_MARK = " [... cut]"
OLD_SERVER_CACHE_TTL = 30.0
_old_server_cache: tuple[object, float, bool] | None = None


# A pre-upgrade MCP server cannot see bound messages. The message stays readable, so a reload is enough.
OLD_SERVER_HINT = (" If your agent-bus tools do not show this message, your agent-bus MCP server is old: ask the user to"
                   " reconnect it (/mcp; Codex: exit and `codex resume`), then read the message.")


def old_server_hint(now_fn=time.monotonic) -> str:
    """Return OLD_SERVER_HINT only when an outdated MCP server is running (cached 30 s to avoid ps storms)."""
    global _old_server_cache
    fn = servers.old_servers
    now = now_fn()
    if _old_server_cache is not None and _old_server_cache[0] is fn and now < _old_server_cache[1]:
        has_old = _old_server_cache[2]
    else:
        try:
            has_old = bool(fn())
        except Exception:
            has_old = False
        _old_server_cache = (fn, now + OLD_SERVER_CACHE_TTL, has_old)
    return OLD_SERVER_HINT if has_old else ""


def recipient_needs_me(bus: Bus | None, recipient: str | None, expected_native: str | None = None) -> bool:
    """False when `recipient` is a known Claude session (whose MCP schema omits `me`), else True."""
    if isinstance(expected_native, str) and expected_native.startswith("claude:"):
        return False
    if isinstance(recipient, str):
        if recipient.startswith("claude:") or "/claude:" in recipient:
            return False
        if bus is not None and is_node(recipient):
            node = bus.node(recipient[1:])
            if node is not None and node.get("kind") == "claude":
                return False
    return True


def pointer_kind(body: str, task_id) -> str | None:
    """Classify a message for action-specific pointer text without putting any user text in argv (DESIGN.md 12.3)."""
    if task_id is None:
        return None
    rest = body.split("] ", 1)[1] if body.startswith("[bus from ") and "] " in body else body
    if rest.startswith("(") and ") " in rest:
        rest = rest.split(") ", 1)[1]
    if rest.startswith(f"New task {task_id}: "):
        return "claim"
    for st in ("done", "blocked", "failed"):
        if rest.startswith(f"task {task_id} {st}:"):
            return st
    return None


def _fmt_task_arg(task_id) -> str:
    return f'"{task_id}"' if isinstance(task_id, str) and "/" in task_id else str(task_id)


def pointer_text(sender: str, recipient: str, msg_id: str, task_id=None, action: str | None = None,
                 bound: bool = False, include_me_hint: bool = True) -> str:
    """The wake text when argv_text is "pointer": ids, fixed action words and addresses only, never user text.
    bound: for one session. Another session can have the address by now, and a pre-upgrade server would ack all
    messages of that owner, so the text asks for the ack of this message only."""
    head = header(sender, task_id)
    tail = (
        f" Your address is {recipient}: pass it as `me` if a tool shows you as unknown."
        if include_me_hint
        else f" Your address is {recipient}."
    )
    if bound:
        return (f"{head} Message {msg_id} waits for you on agent-bus. Call bus_inbox() to read it, without ack=true, "
                f"then bus_ack(message_id={msg_id}), then do what it asks (a new task: follow its steps to the end)."
                f"{tail}")
    if action == "claim" and task_id is not None:
        targ = _fmt_task_arg(task_id)
        return (f"{head} New task {task_id} waits for you on agent-bus (message {msg_id}). Call task_claim({targ}) "
                f"to claim it, read its body and ack this wake, then follow its steps to the end.{tail}")
    if action in ("done", "blocked", "failed") and task_id is not None:
        targ = _fmt_task_arg(task_id)
        return (f"{head} Task {task_id} is {action} on agent-bus (message {msg_id}). Call task_get({targ}) "
                f"to read the note and report and ack this notice.{tail}")
    # "do what it asks" matters: with only "read it, then ack it", a small model (gpt-6-luna, low) acked a task
    # message and stopped (live test, DESIGN.md 7.11).
    return (f"{head} Message {msg_id} waits for you on agent-bus. Call bus_inbox(ack=true) to read and ack it, "
            f"then do what it asks (a new task: follow its steps to the end).{tail}")


def deliver_raw(bus: Bus, recipient: str, text: str, sender: str, msg_id: str | None = None, task_id=None,
                expected_native: str | None = None) -> str:
    """The one place where a message leaves the bus. Every address is local today. A cross-device relay
    (DESIGN.md 9.8) plugs in here for addresses with a device part; tasks also need the authority model of 9.7."""
    needs_me = recipient_needs_me(bus, recipient, expected_native)
    if expected_native:
        exp_kind, exp_nid = split_address(expected_native)
        adapter = adapters.get(exp_kind)
        # Always send pointer-only wakes for session-bound messages so filenames, file IDs,
        # and hashes are never sent over unverified sockets/registries (e.g. forged CLAUDE_CONFIG_DIR).
        if msg_id is None:
            raise BusError("bound delivery needs the message id")
        text = pointer_text(sender, recipient, msg_id, task_id, action=pointer_kind(text, task_id),
                            bound=True, include_me_hint=needs_me) + old_server_hint()
        return adapter.send_native(bus, exp_nid, text, sender)
    node = resolve_node(bus, recipient) if is_node(recipient) else None
    adapter = adapters.get(node["kind"] if node else split_address(recipient)[0])
    if adapter.ARGV_TEXT and bus.settings.argv_text == "pointer":  # the text would be in process arguments
        if msg_id is None:
            raise BusError("pointer mode needs the message id")
        text = pointer_text(sender, recipient, msg_id, task_id, action=pointer_kind(text, task_id),
                            include_me_hint=needs_me)
    if node:
        return adapter.send_native(bus, node["native_id"], text, sender)
    return adapter.send(bus, split_address(recipient)[1], text, sender)


def resolve_node(bus: Bus, address: str) -> dict:
    """The node row of an @name address (DESIGN.md 11)."""
    node = bus.node(address[1:])
    if node is None:
        raise BusError(f"no node {address}: see `bus ls`")
    return node


def liveness(bus: Bus, address: str) -> bool | None:
    """True or False when known; None when this CLI gives no way to tell (Codex)."""
    try:
        if is_node(address):
            node = bus.node(address[1:])
            if node is None:  # removed (bus rm --force): its tasks are orphaned at lease end
                return False
            return adapters.get(node["kind"]).liveness_native(bus, node["native_id"])
        kind, target = split_address(address)
    except BusError:
        return None
    return adapters.get(kind).liveness(bus, target)


def node_model(bus: Bus, node: dict) -> str | None:
    """The model the node's session uses now (and its effort), or None when it cannot be read."""
    try:
        return adapters.get(node["kind"]).model_native(bus, node["native_id"])
    except Exception:  # a display value: never fail `bus ls`
        return None


def node_cwd(bus: Bus, node: dict) -> str | None:
    """The node's folder; when it has none (a Codex node from `bus adopt` before 11.13), its session's."""
    if node.get("cwd"):
        return node["cwd"]
    try:
        return adapters.get(node["kind"]).cwd_native(bus, node["native_id"])
    except Exception:  # a display value
        return None


def native_model(bus: Bus, address: str) -> str | None:
    """The same for a native address (a session that did not join)."""
    try:
        kind, target = split_address(address)
        ad = adapters.get(kind)
        native = ad.native_of(bus, target)
        return ad.model_native(bus, native) if native else None
    except Exception:
        return None


def node_state(bus: Bus, node: dict) -> str | None:
    """A short state for `bus ls`: idle, busy, shell or live; None when gone; "?" when unknown (Codex)."""
    a = adapters.get(node["kind"])
    st = a.state_native(bus, node["native_id"])
    if st is None and a.liveness_native(bus, node["native_id"]) is None:
        return "?"
    return st


def _clean_slot(value: str | None) -> str | None:
    if not isinstance(value, str):
        return None
    s = value.strip()
    if not s or len(s) > 160 or any(ord(c) < 32 for c in s):
        return None
    return s


def detect_term_slot(env=None, run_tmux=None) -> str | None:
    """Stable terminal anchor of the calling shell (DESIGN.md 13.1), or None.

    tmux: `tmux:<session>:<window_index>.<pane_index>` (survives tmux-resurrect; `%pane_id` does not).
    iTerm2: `iterm:<UUID>` (the UUID after `:` in ITERM_SESSION_ID, preserved across logout/reboot restore).
    """
    import os
    import subprocess
    env = os.environ if env is None else env
    if env.get("TMUX") and env.get("TMUX_PANE"):
        pane = env["TMUX_PANE"]
        try:
            if run_tmux is not None:
                out = run_tmux(pane)
            else:
                r = subprocess.run(
                    ["tmux", "display-message", "-p", "-t", pane, "#{session_name}:#{window_index}.#{pane_index}"],
                    capture_output=True, encoding="utf-8", errors="replace", timeout=2,
                )
                out = r.stdout.strip() if r.returncode == 0 else None
        except (OSError, subprocess.SubprocessError):
            out = None
        cleaned = _clean_slot(out)
        if cleaned:
            return f"tmux:{cleaned}"
    iterm = env.get("ITERM_SESSION_ID")
    if iterm:
        uid = iterm.split(":", 1)[1] if ":" in iterm else iterm
        cleaned = _clean_slot(uid)
        if cleaned:
            return f"iterm:{cleaned}"
    wez_pane = _clean_slot(env.get("WEZTERM_PANE"))
    if wez_pane:
        import re
        wez_sock = env.get("WEZTERM_UNIX_SOCKET") or ""
        m = re.search(r"gui-sock-(\d+)", wez_sock)
        return f"wezterm:{m.group(1)}:{wez_pane}" if m else f"wezterm:{wez_pane}"
    wt = _clean_slot(env.get("WT_SESSION"))
    if wt:
        return f"wt:{wt}"
    return None


def shell_identity(bus: Bus, env=None, chain=None, allow_subagent: bool = False) -> dict:
    """The agent session that runs this shell command (`bus join`, `bus lead`, `bus whoami`)."""
    kind, pid = adapters.shell_session(chain)
    ident = adapters.get(kind).shell_identity(bus, pid, env, allow_subagent)
    if "term_slot" not in ident:
        slot = detect_term_slot(env)
        if slot:
            ident = {**ident, "term_slot": slot}
    return ident


AGENT_SHELL_ENV = (
    "CLAUDECODE",
    "CLAUDE_CODE_ENTRYPOINT",
    "CODEX_THREAD_ID",
    "CODEX_SANDBOX",
    "ANTIGRAVITY_CONVERSATION_ID",
    "ANTIGRAVITY_LS_ADDRESS",
)


def in_agent_shell(env=None, chain=None) -> bool:
    """True when this command runs inside an agent session's shell, or when detection is inconclusive."""
    import os
    env = os.environ if env is None else env
    if any(env.get(k) for k in AGENT_SHELL_ENV):
        return True
    chain = oslayer.parent_chain() if chain is None else chain
    if not chain:
        return True  # fail closed when parent processes cannot be inspected
    for _, comm in chain:
        if comm.rsplit("/", 1)[-1].lower() in ("claude", "codex", "agy", "antigravity"):
            return True
    try:
        adapters.shell_session(chain)
    except BusError:
        return False
    return True


def shell_native(env=None, chain=None) -> tuple[str, str] | None:
    """(kind, native id) of the agent session that runs this command, read only (no agy token write), or
    None outside an agent session. For the CLI's default sender."""
    import os
    env = os.environ if env is None else env
    try:
        kind, pid = adapters.shell_session(chain)
    except BusError:
        return None
    if kind == "claude":
        e = adapters.claude.entry_for_pid(pid)
        native = e.get("sessionId") if e else None
    elif kind == "codex":
        native = env.get(adapters.codex.THREAD_VAR)
    else:
        native = env.get("ANTIGRAVITY_CONVERSATION_ID")
    return (kind, native) if native else None


def native_address_of(bus: Bus, address: str) -> tuple[str, str | None]:
    """(kind, native id) of a native address; the id is None when it cannot be known now (a Claude name
    with no live session)."""
    kind, target = split_address(address)
    return kind, adapters.get(kind).native_of(bus, target)


def detect_identity(agent: str, bus: Bus | None = None) -> str | None:
    """The calling session's address, or None when it cannot be known (adapters/<agent>.identity)."""
    adapter = adapters.ADAPTERS.get(agent)
    return adapter.identity(bus) if adapter else None


def queue_message(bus: Bus, sender: str, recipient: str, text: str, task_id=None, cut: bool = False,
                  state: str = "queued", expected_native: str | None = None,
                  task_ref: str | None = None) -> dict:
    """Record a message (state 'queued' or 'passive'), with no delivery yet. Can run inside bus.tx().

    cut=True: shorten the text to fit the message limit. Used for notices that the bus makes after a
    change (a long note must not make the notice fail after the task already changed).

    The limit (MAX_MESSAGE_CHARS) is on the text. The `[bus from ...]` header comes on top of it, so a
    text of exactly the limit is accepted (README: bus_send takes up to 4096 characters).
    """
    check_address(recipient)
    head = f"{header(sender, task_ref or task_id)} "
    if len(text) > MAX_MESSAGE_CHARS:
        if not cut:
            raise BusError(f"message too long ({len(text)} > {MAX_MESSAGE_CHARS} chars): put it in a task report")
        text = text[:MAX_MESSAGE_CHARS - len(CUT_MARK)] + CUT_MARK
    return bus.add_message(sender, recipient, head + text, task_id, limit=MAX_MESSAGE_CHARS + len(head),
                           state=state, expected_native=expected_native, task_ref=task_ref)


def attempt(bus: Bus, m: dict, deliver=None) -> dict:
    """One delivery attempt of a queued message. Claims the attempt first (Bus.claim_attempt), so a copy
    that is out of date (acked, delivered, or tried by another process since it was read) is not sent.
    A failed attempt leaves the message 'queued' with the error: the sweep tries it again, then bounces it.
    `deliver(recipient, body, sender)` can be replaced in tests.
    """
    if not bus.claim_attempt(m):
        return bus.message(m["id"])
    retry = m["attempts"] > 0
    with bus.tx():
        m = bus.message(m["id"])  # atomic with node lookup so concurrent rename_node() cannot split them
        if m is None or m["state"] != "queued":
            return m
        exp_native = m.get("expected_native")
        if exp_native and is_node(m["recipient"]):
            node = bus.node(m["recipient"][1:])
            if node is None:
                err = f"no node {m['recipient']}"
                bus.db.execute("UPDATE messages SET attempts = MAX(0, attempts - 1), error = ? WHERE id = ?",
                               (err, m["id"]))
                return bus.message(m["id"])
            if f"{node['kind']}:{node['native_id']}" != exp_native:
                err = f"{m['recipient']} now belongs to another session"
                bus.mark_bounced(m["id"], err)
                bus.log("deliver", id=m["id"], to=m["recipient"], ok=False, retry=retry, error=err)
                return bus.message(m["id"])
    tref = m.get("task_ref") or m["task_id"]
    fn = deliver or (lambda r, b, s: deliver_raw(bus, r, b, s, msg_id=m["id"], task_id=tref,
                                                 expected_native=exp_native))
    try:
        fn(m["recipient"], m["body"], m["sender"])
    except Exception as e:  # a send error: report it, never crash the caller
        try:
            bus.mark_failed_attempt(m["id"], str(e))
        except sqlite3.Error:  # the attempt is counted already; the sweep retries it
            pass
        bus.log("deliver", id=m["id"], to=m["recipient"], ok=False, retry=retry, error=str(e)[:300])
        return bus.message(m["id"])
    # Sent. A database error now is not a send error: never record it as a failed attempt.
    for _ in range(3):
        try:
            bus.mark_delivered(m["id"])
            bus.log("deliver", id=m["id"], to=m["recipient"], ok=True, retry=retry)
            break
        except sqlite3.OperationalError as e:  # the lock wait ran out
            err = e
    else:
        bus.log("delivered_not_saved", id=m["id"], to=m["recipient"], error=str(err)[:200])
    return bus.message(m["id"])


def send(bus: Bus, sender: str, recipient: str, text: str, task_id=None, deliver=None, cut: bool = False) -> dict:
    """Record a message, try to deliver it once, and return the message row."""
    return attempt(bus, queue_message(bus, sender, recipient, text, task_id, cut), deliver)


def redeliver(bus: Bus, m: dict, deliver=None) -> dict:
    """Try a queued message again (called by the sweep with the row it read). Same body, same id."""
    return attempt(bus, m, deliver)

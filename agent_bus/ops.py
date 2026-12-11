"""The service layer: every bus operation of the CLI and the MCP server (DESIGN.md 9.8, 7.16), and the task
operations with their wake messages and notices (also used by the sweep and the hooks). cli.py and
mcp_server.py only parse their input, find the caller's address and call one function here, so both give
the same result for the same operation.

Pattern for every change that sends a message (DESIGN.md 7.6):
1. One write transaction: the conditional state change, plus the message row (state 'queued').
2. After the commit: one delivery attempt.
A crash between 1 and 2 loses nothing: the sweep tries queued messages again, and start_ready finds
queued tasks whose start was never handled.
"""
from .address import routable, split_address
from .delivery import CUT_MARK, attempt, queue_message, send
from .store import FINAL_TASK_STATES, MAX_MESSAGE_CHARS, Bus

NOTIFY_STATES = ("blocked", "done", "failed")
INBOX_FIELDS = ("id", "sender", "task_id", "body", "state", "created_at", "expires_at")


def status(bus: Bus) -> dict:
    return bus.status()


def send_message(bus: Bus, who: str, to: str, text: str, task_id: int | None = None, deliver=None) -> dict:
    m = send(bus, who, to, text, task_id=task_id, deliver=deliver)
    return {"id": m["id"], "state": m["state"], "error": m["error"]}


def inbox(bus: Bus, who: str) -> list[dict]:
    """The unacknowledged messages to who, with the same fields for the CLI and the MCP server."""
    return [{k: m[k] for k in INBOX_FIELDS} for m in bus.inbox(who)]


def ack(bus: Bus, who: str, message_id: str) -> dict:
    return {"id": message_id, "state": bus.ack(message_id, who)["state"]}


def wake_text(t: dict) -> str:
    i, to = t["id"], t["assignee"]
    return (f"New task {i}: {t['title']}. Call task_get({i}) for the details, task_claim({i}) to start, "
            f"and task_update({i}, state, note, report) to report (state: running, blocked, done or failed). "
            f"Your bus address is {to}: pass it as `me` if a tool shows you as unknown.")


def _start(bus: Bus, d: dict) -> tuple[str, int, dict | None] | None:
    """Handle the start of one queued task, at most once. Returns (kind, task id, queued message or None)."""
    state, ids = bus.deps_state(d)
    if state == "ready" and d["woken_at"] is None and routable(d["assignee"]):
        with bus.tx():
            if not bus.reserve_wake(d["id"]):
                return None  # another process woke it
            m = queue_message(bus, d["creator"], d["assignee"], wake_text(d), task_id=d["id"], cut=True)
        return "wake", d["id"], m
    if state == "broken" and d["stuck_at"] is None:
        with bus.tx():
            if not bus.reserve_stuck(d["id"]):
                return None
            m = None
            if routable(d["creator"]):
                why = ", ".join(f"task {i} is {bus.task_state(i)}" for i in ids)
                m = queue_message(bus, "bus", d["creator"], f"task {d['id']} cannot start: {why}. "
                                  f"Cancel task {d['id']} or re-plan.", task_id=d["id"], cut=True)
        return "stuck", d["id"], m
    return None


def start_ready(bus: Bus, only_after: int | None = None) -> list[tuple[str, int, dict | None]]:
    """Queued tasks whose start was not handled: wake the ready ones, tell the creator about the broken ones.

    only_after: only the dependents of this task (called when it ends). The sweep calls it with None, which
    also recovers a start that a crash lost.
    """
    events = []
    for task_id in bus.unstarted_task_ids():
        d = bus.task(task_id)
        if only_after is not None and only_after not in d["after"]:
            continue
        ev = _start(bus, d)
        if ev:
            events.append(ev)
    return events


def deliver_events(bus: Bus, events, deliver=None, gate=None) -> list[dict]:
    """Attempt the queued messages of events. gate() -> False stops (the sweep lost its lock)."""
    out = []
    for _, _, m in events:
        if m is None:
            continue
        if gate is not None and not gate():
            bus.log("sweep_stopped", why="lock lost", at="start events")
            break
        out.append(attempt(bus, m, deliver))
    return out


def create_task(bus: Bus, creator: str, to: str, title: str, body: str = "", after=(), deliver=None) -> dict:
    """The insert and the start (the reserved wake and its queued message, or the stuck mark) are one
    transaction: a crash or an error between them leaves no task that waits for the sweep to wake it.
    The delivery attempt comes after the commit, as for every change (DESIGN.md 7.6)."""
    split_address(to)
    ev = None
    with bus.tx():  # the insert and the start commit together
        t = bus.create_task(creator, to, title, body, after)
        state, ids = bus.deps_state(t)
        if state == "ready":
            ev = _start(bus, t)
        elif state == "broken":
            bus.reserve_stuck(t["id"])  # the caller gets the warning here, so no notice later
    if state == "ready":
        m = attempt(bus, ev[2], deliver) if ev and ev[2] else None
        return {"task": bus.task(t["id"]),
                "message": {"id": m["id"], "state": m["state"], "error": m["error"]} if m else None}
    if state == "broken":
        bus.log("task_blocked_by_deps", task=t["id"], deps=ids)
        return {"task": bus.task(t["id"]), "message": None, "waiting_for": ids,
                "warning": f"task(s) {ids} already ended without done: this task will not start. Cancel it or re-plan."}
    return {"task": t, "message": None, "waiting_for": ids}


def after_final(bus: Bus, task_id: int, deliver=None) -> list[int]:
    """A task ended: wake its dependents that are now ready; tell the creator about those that cannot start."""
    events = start_ready(bus, only_after=int(task_id))
    deliver_events(bus, events, deliver)
    return [i for kind, i, _ in events if kind == "wake"]


def claim_task(bus: Bus, who: str, task_id: int) -> dict:
    return bus.claim_task(task_id, who)


def update_task(bus: Bus, who: str, task_id: int, state: str, note: str = "", report: str | None = None,
                deliver=None, if_updated_at: float | None = None) -> dict:
    notice = None
    with bus.tx():  # the state change and the notice row commit together
        t = bus.update_task(task_id, who, state, note, report, if_updated_at)
        if state in NOTIFY_STATES:
            if routable(t["creator"]):
                tail = f" Report: {t['report_path']}" if t["report_path"] else ""
                room = MAX_MESSAGE_CHARS - 200 - len(tail)  # 200: header and prefix; the report path is never cut
                short = note if len(note) <= room else note[:room] + CUT_MARK
                text = f"task {task_id} {state}: {short or '(no note)'}{tail}"
                notice = queue_message(bus, who, t["creator"], text, task_id=task_id, cut=True)
            else:
                bus.log("notice_skipped", task=task_id, creator=t["creator"], why="creator not routable")
    out = {"task": t, "notice": None, "woken": []}
    if notice:
        m = attempt(bus, notice, deliver)
        out["notice"] = {"to": t["creator"], "state": m["state"], "error": m["error"]}
    if state in FINAL_TASK_STATES:
        out["woken"] = after_final(bus, task_id, deliver)
    return out


def cancel_task(bus: Bus, who: str, task_id: int, note: str = "", deliver=None) -> dict:
    notice = None
    with bus.tx():
        t = bus.cancel_task(task_id, who, note)
        if t["owner"] and routable(t["owner"]):
            notice = queue_message(bus, who, t["owner"], f"task {task_id} cancelled by {who}: {note or '(no note)'}. "
                                                         f"Stop work on it.", task_id=task_id, cut=True)
    if notice:
        attempt(bus, notice, deliver)
    after_final(bus, task_id, deliver)
    return t


def read_task(bus: Bus, who: str, task_id: int) -> dict:
    """task_get: the creator reading a task acks the reports about it (Rule 5).

    The read and the ack are one transaction: a report that arrives after the read stays unacked.
    """
    with bus.tx():
        t = bus.task(task_id)
        if t["creator"] == who:
            bus.ack_creator_messages([t["id"]], who)
        t["deps"] = bus.deps_state(t)[0]
    return t


def list_tasks(bus: Bus, who: str, state: str | None = None, mine: bool = False) -> list[dict]:
    if not mine:  # a plain read acks nothing: no write lock
        return bus.list_tasks(state)
    with bus.tx():  # the read and the ack are one transaction (as in read_task)
        rows = bus.list_tasks(state, who)
        bus.ack_creator_messages([t["id"] for t in rows if t["creator"] == who], who)
    return rows

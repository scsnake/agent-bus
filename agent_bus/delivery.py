"""Message delivery: queue, one attempt, pointer mode, liveness and identity (DESIGN.md 3.4, 7.6).

The CLI-specific parts are in adapters/ (one module per CLI). This module only picks the adapter for an
address kind, so it does not change when a CLI is added.
"""
import sqlite3

from . import adapters
from .address import header, split_address
from .store import MAX_MESSAGE_CHARS, Bus, BusError

CUT_MARK = " [... cut]"


def pointer_text(sender: str, recipient: str, msg_id: str, task_id=None) -> str:
    """The wake text when argv_text is "pointer": ids and addresses only, never the message text."""
    # "do what it asks" matters: with only "read it, then ack it", a small model (gpt-6-luna, low) acked a task
    # message and stopped (live test, DESIGN.md 7.11).
    return (f"{header(sender, task_id)} Message {msg_id} waits for you on agent-bus. Call bus_inbox to read it, "
            f"then do what it asks (a new task: follow its steps to the end) and bus_ack it. Your address is "
            f"{recipient}: pass it as `me` if a tool shows you as unknown.")


def deliver_raw(bus: Bus, recipient: str, text: str, sender: str, msg_id: str | None = None, task_id=None) -> str:
    """The one place where a message leaves the bus. Every address is local today. A cross-device relay
    (DESIGN.md 9.8) plugs in here for addresses with a device part; tasks also need the authority model of 9.7."""
    kind, target = split_address(recipient)
    adapter = adapters.get(kind)
    if adapter.ARGV_TEXT and bus.settings.argv_text == "pointer":  # the text would be in process arguments
        if msg_id is None:
            raise BusError("pointer mode needs the message id")
        text = pointer_text(sender, recipient, msg_id, task_id)
    return adapter.send(bus, target, text, sender)


def liveness(bus: Bus, address: str) -> bool | None:
    """True or False when known; None when this CLI gives no way to tell (Codex)."""
    try:
        kind, target = split_address(address)
    except BusError:
        return None
    return adapters.get(kind).liveness(bus, target)


def detect_identity(agent: str, bus: Bus | None = None) -> str | None:
    """The calling session's address, or None when it cannot be known (adapters/<agent>.identity)."""
    adapter = adapters.ADAPTERS.get(agent)
    return adapter.identity(bus) if adapter else None


def queue_message(bus: Bus, sender: str, recipient: str, text: str, task_id=None, cut: bool = False) -> dict:
    """Record a message (state 'queued'), with no delivery yet. Can run inside bus.tx().

    cut=True: shorten the text to fit the message limit. Used for notices that the bus makes after a
    change (a long note must not make the notice fail after the task already changed).

    The limit (MAX_MESSAGE_CHARS) is on the text. The `[bus from ...]` header comes on top of it, so a
    text of exactly the limit is accepted (README: bus_send takes up to 4096 characters).
    """
    split_address(recipient)
    head = f"{header(sender, task_id)} "
    if len(text) > MAX_MESSAGE_CHARS:
        if not cut:
            raise BusError(f"message too long ({len(text)} > {MAX_MESSAGE_CHARS} chars): put it in a task report")
        text = text[:MAX_MESSAGE_CHARS - len(CUT_MARK)] + CUT_MARK
    return bus.add_message(sender, recipient, head + text, task_id, limit=MAX_MESSAGE_CHARS + len(head))


def attempt(bus: Bus, m: dict, deliver=None) -> dict:
    """One delivery attempt of a queued message. Claims the attempt first (Bus.claim_attempt), so a copy
    that is out of date (acked, delivered, or tried by another process since it was read) is not sent.
    A failed attempt leaves the message 'queued' with the error: the sweep tries it again, then bounces it.
    `deliver(recipient, body, sender)` can be replaced in tests.
    """
    if not bus.claim_attempt(m):
        return bus.message(m["id"])
    fn = deliver or (lambda r, b, s: deliver_raw(bus, r, b, s, msg_id=m["id"], task_id=m["task_id"]))
    retry = m["attempts"] > 0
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

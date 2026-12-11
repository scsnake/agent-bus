"""Bus addresses: <kind>:<target> (DESIGN.md 3.4). The one place that knows the address rules.

  claude:<session-name>   a Claude Code session, by its name
  codex:<thread-id|name>  a Codex thread
  agy:<conversation-id>   an agy conversation

<device>/<kind>:<target> is reserved for cross-device delivery (DESIGN.md 9.1, 9.8) and refused today.
"""
import re

from .store import BusError

KINDS = ("claude", "codex", "agy")

# Targets go into file names (agy token files) and command arguments, so they are checked before
# anything is stored. No path parts, no control characters, no leading '-' (an option) or '.'.
TARGET_RE = {
    "claude": re.compile(r"\w[\w .@+-]{0,127}"),  # \w: Unicode letters too (session names in any language)
    "codex": re.compile(r"\w[\w .@+-]{0,127}"),
    "agy": re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}"),
}


DEVICE_SEP = "/"  # reserved: <device>/<kind>:<target> for cross-device delivery (DESIGN.md 9, 10.6)
# The device part (Settings.device_id): no DEVICE_SEP, no ':', no leading '-'; it can go into file names.
DEVICE_RE = re.compile(r"[a-z0-9][a-z0-9-]{0,31}")


def split_address(address: str) -> tuple[str, str]:
    head = (address or "").partition(":")[0]
    if DEVICE_SEP in head:
        raise BusError(f"bad address {address!r}: addresses with a device part are reserved for cross-device "
                       f"delivery, which this version does not have")
    kind, _, target = (address or "").partition(":")
    if kind not in KINDS or not TARGET_RE[kind].fullmatch(target or ""):
        raise BusError(f"bad address {address!r}: use claude:<name>, codex:<thread> or agy:<conversation>"
                       f" (letters, digits and _ . @ + - space; agy: ASCII letters, digits, _ and -)")
    return kind, target


def routable(address: str | None) -> bool:
    """The bus can deliver to this address (a user:* or bus sender cannot be reached)."""
    try:
        split_address(address or "")
        return True
    except BusError:
        return False


def header(sender: str, task_id=None) -> str:
    """The first line part of every message: who sent it, and for which task."""
    return f"[bus from {sender}, task {task_id}]" if task_id is not None else f"[bus from {sender}]"

"""Bus addresses: <kind>:<target> (DESIGN.md 3.4). The one place that knows the address rules.

  claude:<session-name>   a Claude Code session, by its name
  codex:<thread-id|name>  a Codex thread
  agy:<conversation-id>   an agy conversation

  @<name>                 a node: a session that joined the bus with `bus join` or `bus lead` (DESIGN.md 11).
                          The bus resolves it to the session's stable native id at send time.

<device>/<kind>:<target> and <device>/@<name> are reserved for cross-device delivery (DESIGN.md 9.1, 9.8)
and refused today.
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


NODE_PREFIX = "@"
USER_TARGET_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
# Node names: ASCII lowercase, so they are safe in file names and later in <device>/@<name>.
NODE_RE = re.compile(r"[a-z0-9][a-z0-9_-]{0,31}")
# Kept free for relative addresses (@workers: the caller's workers, @lead: its orchestrator) and for words
# the commands and the bus use.
RESERVED_NODE_NAMES = frozenset({"all", "workers", "lead", "bus", "user", "me", "self", "none"})


def check_node_name(name: str) -> str:
    if not isinstance(name, str) or not NODE_RE.fullmatch(name):
        raise BusError(f"bad bus name {name!r}: 1 to 32 of a-z, 0-9, '-' and '_', starting with a letter or digit")
    if name in RESERVED_NODE_NAMES:
        raise BusError(f"bus name {name!r} is reserved: pick another ({', '.join(sorted(RESERVED_NODE_NAMES))})")
    return name


def is_node(address: str | None) -> bool:
    """@<name> with a valid name (reserved names included: they never resolve to a node)."""
    return bool(address) and address.startswith(NODE_PREFIX) and bool(NODE_RE.fullmatch(address[1:]))


def check_address(address: str) -> str:
    """A node address (@name) or a native address (kind:target). Raises BusError for anything else."""
    if (address or "").startswith(NODE_PREFIX):
        if not is_node(address):
            raise BusError(f"bad address {address!r}: a node address is @<name> (a-z, 0-9, '-', '_')")
        return address
    split_address(address)
    return address


def split_address(address: str) -> tuple[str, str]:
    """(kind, target) of a native address. A node address (@name) is not native: resolve it first."""
    head = (address or "").partition(":")[0]
    if DEVICE_SEP in head:  # also <device>/@<name>: it has no ':', so all of it is the head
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
        check_address(address or "")
        return True
    except BusError:
        return False


def header(sender: str, task_id=None) -> str:
    """The first line part of every message: who sent it, and for which task."""
    return f"[bus from {sender}, task {task_id}]" if task_id is not None else f"[bus from {sender}]"


# ---------- cross-device addresses and global task refs (DESIGN.md 9.1, 9.7, 9.8 Phase 1) ----------

def check_device_id(device: str) -> str:
    if not isinstance(device, str) or not DEVICE_RE.fullmatch(device):
        raise BusError(f"bad device id {device!r}: 1 to 32 of a-z, 0-9 and '-', not '-' first")
    return device


def parse_address(address: str, allow_device: bool = False) -> tuple[str | None, str]:
    """Return (device_or_None, local_address). Refuses `<device>/...` unless allow_device=True."""
    if not allow_device:
        return None, check_address(address)
    raw = address or ""
    if DEVICE_SEP in raw.partition(":")[0]:
        dev, local = raw.split(DEVICE_SEP, 1)
        check_device_id(dev)
        check_address(local)
        return dev, local
    return None, check_address(raw)


def parse_peer_address(address: str, allow_user: bool = False) -> tuple[str | None, str]:
    """Like `parse_address(..., allow_device=True)`, optionally allowing `user:<tag>` and `<device>/user:<tag>`."""
    raw = address or ""
    if allow_user:
        if raw.startswith("user:") and USER_TARGET_RE.fullmatch(raw[5:]):
            return None, raw
        if DEVICE_SEP in raw.partition(":")[0]:
            dev, local = raw.split(DEVICE_SEP, 1)
            if local.startswith("user:") and USER_TARGET_RE.fullmatch(local[5:]):
                check_device_id(dev)
                return dev, local
    return parse_address(raw, allow_device=True)


def format_address(device: str | None, local_addr: str) -> str:
    """Format a local or cross-device address (`<device>/<local>`)."""
    check_address(local_addr)
    if device is None:
        return local_addr
    check_device_id(device)
    return f"{device}{DEVICE_SEP}{local_addr}"


def is_remote_address(address: str | None, my_device: str) -> bool:
    """True when `address` names a device other than `my_device`."""
    if not address:
        return False
    try:
        dev, _ = parse_address(address, allow_device=True)
    except BusError:
        return False
    return dev is not None and dev != my_device


def parse_task_ref(ref: str | int) -> tuple[str | None, int]:
    """Parse a local task id (`42`, `'42'`) or global task id (`'laptop/42'`) into `(authority_or_None, num)`."""
    if isinstance(ref, int) and not isinstance(ref, bool):
        if ref <= 0:
            raise BusError(f"bad task id {ref!r}")
        return None, ref
    if not isinstance(ref, str) or not ref.strip():
        raise BusError(f"bad task id {ref!r}")
    s = ref.strip()
    if DEVICE_SEP in s:
        dev, num_s = s.split(DEVICE_SEP, 1)
        check_device_id(dev)
        if not num_s.isdigit() or int(num_s) <= 0:
            raise BusError(f"bad global task id {ref!r}")
        return dev, int(num_s)
    if not s.isdigit() or int(s) <= 0:
        raise BusError(f"bad task id {ref!r}")
    return None, int(s)

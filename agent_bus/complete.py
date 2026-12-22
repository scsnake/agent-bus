"""Session name suggestions for `$name` and `$device/name` (`bus complete`, DESIGN.md 15.1).

Read only: no sweep, no liveness write, no wake. A CLI integration calls it while the user types.
"""
import re

from . import ops
from .address import NODE_PREFIX, format_address
from .store import Bus

TRIGGER = "$"
LIMIT = 20
# Lowercase only, as the names are: $HOME and $PATH never match a session.
QUERY_RE = re.compile(r"(?:(?P<device>[a-z0-9][a-z0-9-]*)/)?@?(?P<name>[a-z0-9_-]*)")
# In a sent prompt (Codex and agy have no popup for it). The device is required: Codex uses `$name` for skills.
MENTION_RE = re.compile(r"(?<![\w$/])\$([a-z0-9][a-z0-9-]{0,31}/@?[a-z0-9_-]+)(?![\w/-]|\.\w)")
MAX_MENTIONS = 5
GONE = "gone"
# Sessions that the bus can wake now come first (rank 0), then an unknown state (Codex), then an agy session
# with no token, then a gone session.
STATE_RANK = {"?": 1, "no token": 2, GONE: 3}


def _rows(bus: Bus) -> list[dict]:
    """Every node of this device and every remote session with fresh presence, with the address to send to."""
    my_dev = bus.settings.device_id if bus.settings.cross_device else None
    out = []
    for n in bus.nodes():
        out.append({"address": format_address(my_dev, NODE_PREFIX + n["name"]), "device": my_dev, "name": n["name"],
                    "kind": n["kind"], "role": n["role"], "state": ops.node_state(bus, n) or GONE,
                    "cwd": ops.node_cwd(bus, n)})
    if my_dev is not None:
        for r in ops.list_remote_sessions(bus):
            if not r["address"].startswith(NODE_PREFIX) or r["device"] == my_dev:
                continue
            out.append({"address": format_address(r["device"], r["address"]), "device": r["device"],
                        "name": r["address"][1:], "kind": r["kind"], "role": r["role"], "state": r["state"] or "?",
                        "cwd": r["cwd"]})
    return out


def _match(row: dict, device: str | None, name: str) -> int | None:
    """0: the name starts with the query, 1: a later part of the name does, 2: the device does. None: no match."""
    if device is not None and row["device"] != device:
        return None
    if row["name"].startswith(name):
        return 0
    if any(p.startswith(name) for p in re.split(r"[-_]", row["name"])):
        return 1
    if device is None and row["device"] and row["device"].startswith(name):
        return 2
    return None


def complete(bus: Bus, token: str, limit: int = LIMIT) -> list[dict]:
    """The sessions that `token` can mean: `$phd-`, `$cthgpu/`, `$cthgpu/phd-` or `$cthgpu/@phd-`."""
    m = QUERY_RE.fullmatch(token.removeprefix(TRIGGER))
    if m is None:
        return []
    found = []
    for row in _rows(bus):
        rank = _match(row, m["device"], m["name"])
        if rank is not None:
            found.append((STATE_RANK.get(row["state"], 0), rank, row["address"], row))
    return [f[-1] for f in sorted(found, key=lambda f: f[:3])[:max(0, limit)]]


def describe(row: dict) -> str:
    """The dim text beside a suggestion."""
    return " · ".join(str(x) for x in (row["kind"], row["role"], row["state"], row["cwd"]) if x)


def mentions(text) -> list[str]:
    """The `$device/name` tokens of a prompt, in order, each once. No bus: most prompts have none."""
    return list(dict.fromkeys(MENTION_RE.findall(text)))[:MAX_MENTIONS] if isinstance(text, str) else []


def explain(bus: Bus, tokens: list[str]) -> str:
    """What the tokens mean, for the agent. A token whose device the bus does not know is left alone: it can be a
    shell variable."""
    out = []
    known = {r["device"] for r in _rows(bus)}
    for tok in tokens:
        dev, _, name = tok.partition("/")
        if dev not in known:
            continue
        found = complete(bus, tok)
        exact = [r for r in found if r["name"] == name.lstrip("@")]
        if exact or len(found) == 1:
            r = (exact or found)[0]
            out.append(f"${tok} is the bus session {r['address']} ({r['kind']}, {r['state']}).")
        elif found:
            out.append(f"${tok} matches these bus sessions: {', '.join(r['address'] for r in found)}. "
                       f"Ask the user which one, if the prompt does not say it.")
        else:
            out.append(f"${tok}: no bus session has this name.")
    return "[agent-bus] " + " ".join(out) if out else ""

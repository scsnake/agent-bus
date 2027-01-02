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
import inspect
import os
import re
from pathlib import Path

from . import adapters, delivery, files, oslayer, servers
from .address import (NODE_PREFIX, NODE_RE, RESERVED_NODE_NAMES, check_address, check_device_id, check_node_name,
                      is_node, is_remote_address, parse_address, parse_peer_address, parse_task_ref, routable,
                      split_address)
from .delivery import (CUT_MARK, attempt, native_address_of, native_model, node_cwd, node_model, node_state,
                       queue_message, send)
from .store import (ACTIVE_TASK_STATES, FINAL_TASK_STATES, INLINE_REPORT_CHARS, MAX_MESSAGE_CHARS,
                    MAX_TASK_BODY_CHARS, MAX_TEAM_NAME_CHARS, Bus, BusError)

MAX_FILE_NOTE = 3500  # a task note with a file list: the creator's notice must not cut the file ids at its end
NOTIFY_STATES = ("blocked", "done", "failed")
INBOX_FIELDS = ("id", "sender", "task_id", "body", "state", "created_at", "expires_at")


# ---------- addresses of nodes (DESIGN.md 11) ----------

def canonical(bus: Bus, address: str | None) -> str | None:
    """The address to store: @name when the address is a session that joined as a node, else the address
    as given. A node address must name a node. user:* and bus stay as they are."""
    if not address:
        return address
    if is_node(address):
        if bus.node(address[1:]) is None:
            raise BusError(f"no node {address}: see `bus ls`")
        return address
    if not routable(address):
        return address  # user:cli, bus: senders only
    try:
        kind, native = native_address_of(bus, address)
    except BusError:  # for example two live Claude sessions with this name: delivery reports it
        return address
    node = bus.node_by_native(kind, native) if native else None
    return NODE_PREFIX + node["name"] if node else address


def caller(bus: Bus, who: str) -> str:
    """The caller's canonical address; a node's seen_at is its last bus call (Codex liveness for `bus ls`)."""
    who = canonical(bus, who)
    if is_node(who):
        bus.touch_node(who[1:])
    return who


def status(bus: Bus) -> dict:
    return bus.status()


def strict_session_binding(bus: Bus) -> bool:
    return bus.strict_session_binding()


def unread_count(bus: Bus, who: str) -> int:
    return bus.unread_count(caller(bus, who))


def unread_passive_count(bus: Bus, who: str) -> int:
    return bus.unread_passive_count(who)


def has_bound_records(bus: Bus) -> bool:
    return bus.has_bound_records()


def daemon_lock_active(bus: Bus) -> bool:
    return bus.daemon_lock_active()


def list_remote_sessions(bus: Bus, include_unjoined: bool = False) -> list[dict]:
    """Live remote sessions reported by peer devices through a cross-device relay."""
    return bus.remote_sessions_list(include_unjoined=include_unjoined)


def search_sessions(bus: Bus, query: str | None = None, device: str | None = None,
                    kind: str | None = None, include_unjoined: bool = False,
                    live_fn=None) -> list[dict]:
    """Search local and (when cross_device is on) remote sessions by query, device, and kind."""
    from . import sync as _sync_mod
    my_dev = bus.settings.device_id
    cross = bool(bus.settings.cross_device)
    q = (query or "").strip().lower()
    dev_f = (device or "").strip() or None
    kind_f = (kind or "").strip().lower() or None
    if kind_f and kind_f not in ("claude", "codex", "agy"):
        raise BusError(f"bad kind {kind!r}: pick claude, codex, or agy")

    rows: list[dict] = []
    bound_keys: set[tuple[str, str]] = set()

    # Local joined nodes.
    if dev_f is None or dev_f == my_dev:
        node_map = {n["name"]: n for n in bus.nodes()}
        for n in list_nodes(bus):
            raw_n = node_map.get(n["name"])
            if raw_n:
                bound_keys.add((raw_n["kind"], raw_n["native_id"]))
            if kind_f and n["kind"] != kind_f:
                continue
            addr = n["address"]
            full = f"{my_dev}/{addr}" if cross else addr
            title = _sync_mod._adapter_title(bus, raw_n["kind"], raw_n["native_id"]) if raw_n else None
            rows.append({
                "device": my_dev,
                "address": addr,
                "full_address": full,
                "kind": n["kind"],
                "role": n["role"],
                "lead": n.get("lead"),
                "label": n.get("label") or "",
                "team_name": n.get("team_name"),
                "state": n.get("state") or "gone",
                "model": n.get("model"),
                "cwd": n.get("cwd"),
                "title": title,
                "joined": True,
                "wakeable": n.get("state") not in (None, "gone", "no token"),
                "open_tasks": n.get("open_tasks", []),
                "_native_id": raw_n["native_id"] if raw_n else "",
            })
        if include_unjoined:
            local_ex = None if (Path(bus.root) / "config.json").exists() else ([], True)
            for u in _sync_mod._unjoined_presence_entries(
                bus, bound_keys, live_fn=live_fn, include_native_id=True, exclude_info=local_ex,
            ):
                if kind_f and u["kind"] != kind_f:
                    continue
                addr = u["address"]
                full = f"{my_dev}/{addr}" if cross else addr
                rows.append({
                    "device": my_dev,
                    "address": addr,
                    "full_address": full,
                    "kind": u["kind"],
                    "role": "",
                    "lead": None,
                    "label": "",
                    "team_name": None,
                    "state": u.get("state") or "live",
                    "model": u.get("model"),
                    "cwd": u.get("cwd"),
                    "title": u.get("title"),
                    "joined": False,
                    "wakeable": bool(u.get("wakeable", True)),
                    "open_tasks": [],
                    "_native_id": u.get("_native_id") or "",
                })

    # Remote sessions from presence cache.
    if cross:
        for r in bus.remote_sessions_list(include_unjoined=include_unjoined):
            rdev = r["device"]
            if rdev == my_dev:
                continue
            if dev_f and rdev != dev_f:
                continue
            if kind_f and (r.get("kind") or "") != kind_f:
                continue
            addr = r["address"]
            full = f"{rdev}/{addr}"
            rows.append({
                "device": rdev,
                "address": addr,
                "full_address": full,
                "kind": r.get("kind") or "",
                "role": r.get("role") or "",
                "lead": r.get("lead"),
                "label": "",
                "team_name": r.get("team_name"),
                "state": r.get("state") or "",
                "model": r.get("model"),
                "cwd": r.get("cwd"),
                "title": r.get("title"),
                "joined": bool(r.get("joined", 1)),
                "wakeable": bool(r.get("wakeable", 1)),
                "open_tasks": [],
            })

    def _match_rank(row: dict) -> int | None:
        if not q:
            return 0
        addr_l = (row["address"] or "").lower()
        full_l = (row["full_address"] or "").lower()
        bare = addr_l.lstrip("@").split(":", 1)[-1]
        title_l = (row.get("title") or "").lower()
        label_l = (row.get("label") or "").lower()
        team_l = (row.get("team_name") or "").lower()
        cwd_l = (row.get("cwd") or "").lower()
        cwd_base = Path(row["cwd"]).name.lower() if row.get("cwd") else ""
        nid_l = (row.get("_native_id") or "").lower()
        if bare == q or addr_l == q or full_l == q or (nid_l and nid_l == q):
            return 0
        if bare.startswith(q) or addr_l.startswith(q) or full_l.startswith(q) or title_l.startswith(q) or (nid_l and nid_l.startswith(q)):
            return 1
        hay = (addr_l, full_l, title_l, label_l, team_l, cwd_base, cwd_l, nid_l, (row["device"] or "").lower())
        if any(q in h for h in hay if h):
            return 2
        return None

    matched: list[tuple[tuple, dict]] = []
    for row in rows:
        rank = _match_rank(row)
        if rank is None:
            continue
        clean = {k: v for k, v in row.items() if not k.startswith("_")}
        key = (rank, 0 if clean["joined"] else 1, 0 if clean["wakeable"] else 1, clean["full_address"])
        matched.append((key, clean))
    matched.sort(key=lambda x: x[0])
    return [row for _, row in matched]


def _hub_authority(bus: Bus) -> str | None:
    """When configured for hub relay, return the hub's authority device_id (default 'hub'), else None."""
    from . import remote
    try:
        rcfg = remote.load_config(bus.root).get("relay")
    except (OSError, ValueError):
        return None
    if isinstance(rcfg, dict) and rcfg.get("pathway") == "hub":
        hdev = rcfg.get("hub_device")
        return hdev if isinstance(hdev, str) and hdev else "hub"
    return None


CODEX_THREAD_UUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)


def _check_expected_binding(bus: Bus, to: str, expected_binding: tuple[str | None, str] | None) -> None:
    if expected_binding is None:
        return
    exp_kind, exp_native = expected_binding
    if not is_node(to):
        raise BusError(f"expected local node binding for {to!r}")
    node = bus.node(to[1:])
    if node is None:
        raise BusError(f"{to} is no longer on agent-bus")
    if node.get("kind") == "codex" and not CODEX_THREAD_UUID_RE.fullmatch(node.get("native_id") or ""):
        raise BusError(f"{to} is bound to a Codex name alias rather than a thread UUID; re-run `bus join` in that session")
    if node.get("native_id") != exp_native or (exp_kind and node.get("kind") != exp_kind):
        raise BusError(f"{to} now belongs to another session")
    if node.get("gone_at") is not None:
        raise BusError(f"the session of {to} has ended")


def _check_expected_remote(bus: Bus, to: str, expected_remote: dict | None) -> None:
    """Best-effort presence check before queuing a remote message (remote delivery routes by address)."""
    if expected_remote is None:
        return
    dev, local = parse_address(to, allow_device=True)
    if not dev or dev == bus.settings.device_id:
        raise BusError(f"expected remote recipient for {to!r}")
    cur = bus.remote_session(dev, local)
    if cur is None:
        raise BusError(f"remote session {to} expired or is no longer present")
    for field in ("kind", "role", "lead", "cwd"):
        if field in expected_remote and (cur.get(field) or "") != (expected_remote.get(field) or ""):
            raise BusError(f"remote session {to} changed after confirmation")


def send_message(bus: Bus, who: str, to: str, text: str, task_id=None, deliver=None, wake: bool = True,
                 paths=None, expected_binding: tuple[str | None, str] | None = None,
                 expected_remote: dict | None = None, urgent: bool | None = None) -> dict:
    """paths: files to send with the message (DESIGN.md 15.2)."""
    who = caller(bus, who)
    if expected_binding is not None:
        addr = canonical(bus, check_address(to))
        _check_expected_binding(bus, addr, expected_binding)
        _check_expected_live(bus, addr, to, expected_binding=expected_binding)
    if expected_remote is not None:
        _check_expected_remote(bus, to, expected_remote)
    staged_task = None
    if task_id is not None and paths:
        t_dev, t_num = parse_task_ref(task_id)
        if t_dev is not None:
            staged_task = f"{t_dev}/{t_num}"
        else:
            try:
                staged_task = files.canonical_task_key(bus, bus.task(t_num))
            except BusError:
                staged_task = f"local/{t_num}"
    with files.staged(bus, who, _file_target(bus, to) if paths else to, paths, text, MAX_MESSAGE_CHARS,
                      task=staged_task, bound=expected_binding is not None) as (text, batch):
        return {**_send_message(bus, who, to, text, task_id, deliver, wake, batch,
                                expected_binding=expected_binding,
                                expected_remote=expected_remote, urgent=urgent), **batch.result()}


def _record_message_task_files(bus: Bus, who: str, task_id, batch) -> None:
    if not batch.items or task_id is None or batch.bound:
        return
    try:
        t_msg, _ = _resolve_task_ref(bus, task_id)
    except BusError:
        return
    aliases = set(bus.actor_aliases(who))
    holders = {t_msg.get("creator"), t_msg.get("assignee"), t_msg.get("owner")}
    if who.startswith("user:") or "/user:" in who or (aliases & holders):
        bus.add_task_files(t_msg["id"], [item["id"] for item in batch.items])


def _send_message(bus: Bus, who: str, to: str, text: str, task_id, deliver, wake: bool, batch,
                  expected_binding: tuple[str | None, str] | None = None,
                  expected_remote: dict | None = None, urgent: bool | None = None) -> dict:
    is_human = who.startswith("user:") or "/user:" in who
    eff_urgent = is_human if urgent is None else bool(urgent)
    if bus.settings.cross_device and "/" in (to or "").partition(":")[0]:
        dev, local = parse_address(to, allow_device=True)
        if dev is not None and dev != bus.settings.device_id:
            from . import sync
            gtask = None
            if task_id is not None:
                t_dev, t_num = parse_task_ref(task_id)
                gtask = f"{t_dev}/{t_num}" if t_dev is not None else bus.task_global_id(bus.task(t_num))
            with bus.tx():  # the file offers go before the message (outbox_due order)
                _check_expected_remote(bus, to, expected_remote)
                batch.commit()
                _record_message_task_files(bus, who, task_id, batch)
                row = sync.send_remote_message(bus, who, to, text, task=gtask, wake=wake, urgent=urgent)
            return {"id": row["id"], "state": row["state"], "error": row["error"]}
        to = local
    to = canonical(bus, check_address(to))
    if expected_binding is not None:
        _check_expected_live(bus, to, to, expected_binding=expected_binding)  # again: a slow copy can outlast the session
    batched = False
    with bus.tx():
        _check_expected_binding(bus, to, expected_binding)
        exp_native_tag = None
        if expected_binding is not None:
            node = bus.node(to[1:])
            exp_native_tag = f"{node['kind']}:{node['native_id']}"
        batch.commit(expected_native=exp_native_tag)
        _record_message_task_files(bus, who, task_id, batch)
        wake_after = None
        if wake and not eff_urgent and exp_native_tag is None:
            batched, wake_after = bus.should_batch_wake(to)
        m = queue_message(bus, who, to, text, task_id=task_id, state="queued" if wake else "passive",
                          expected_native=exp_native_tag, urgent=(eff_urgent or exp_native_tag is not None),
                          wake_after=wake_after)
    if wake and not batched:
        m = attempt(bus, m, deliver)
    return {"id": m["id"], "state": m["state"], "error": m["error"]}


def _check_expected_live(bus: Bus, addr: str, to: str,
                         expected_binding: tuple[str | None, str] | None = None) -> None:
    """Refuse a session that ended (before a sweep marked gone_at) or an agy host that became shared."""
    from .delivery import liveness
    if liveness(bus, addr) is False:
        raise BusError(f"the session of {to} has ended")
    if (expected_binding is not None and bus.strict_session_binding()
            and expected_binding[0] == "agy" and expected_binding[1]):
        from . import mcp_server
        if mcp_server.agy_host_is_shared(bus, expected_binding[1]):
            raise BusError("cannot send bound files to a shared agy host running multiple conversations")


def _file_target(bus: Bus, to: str) -> str:
    """Refuse a bad or unknown local address before a file is copied. A remote one is checked by its device."""
    if bus.settings.cross_device and "/" in (to or "").partition(":")[0]:
        dev, local = parse_peer_address(to, allow_user=True)
        if dev != bus.settings.device_id:
            return to
        if local.startswith("user:"):
            return local
        to = local
    return canonical(bus, check_address(to))


def inbox(bus: Bus, who: str, ack: bool = False, verified_native: str | None = None,
          require_verified: bool = False) -> list[dict]:
    """The unacknowledged messages to who, with the same fields for the CLI and the MCP server.
    ack=True reads and acknowledges the returned rows in one transaction (DESIGN.md 12.3)."""
    who = caller(bus, who)
    strict = require_verified or verified_native is not None

    def _read() -> list[dict]:
        if not strict:
            return bus.inbox(who)
        if (getattr(bus.inbox, "__func__", None) is Bus.inbox
                or "caller_native" in inspect.signature(bus.inbox).parameters):
            return bus.inbox(who, caller_native=verified_native, require_verified=require_verified)
        return [
            m for m in bus.inbox(who)
            if bus._message_matches_recipient(m, caller_native=verified_native, require_verified=require_verified)
        ]

    if not ack:
        if verified_native is None:
            return [{k: m[k] for k in INBOX_FIELDS} for m in _read()]
        with bus.tx():
            rows = _read()
            surfaced = bus.mark_bound_delivered([m["id"] for m in rows], verified_native)
        return [{k: ("delivered" if (k == "state" and m["id"] in surfaced) else m[k]) for k in INBOX_FIELDS}
                for m in rows]
    with bus.tx():
        rows = _read()
        if strict:
            bus.ack_messages([m["id"] for m in rows], who, caller_native=verified_native,
                             require_verified=require_verified)
        else:
            bus.ack_messages([m["id"] for m in rows], who)
    return [{k: ("acked" if k == "state" else m[k]) for k in INBOX_FIELDS} for m in rows]


def ack(bus: Bus, who: str, message_id: str, verified_native: str | None = None,
        require_verified: bool = False) -> dict:
    who = caller(bus, who)
    if require_verified or verified_native is not None:
        m = bus.ack(message_id, who, caller_native=verified_native, require_verified=require_verified)
    else:
        m = bus.ack(message_id, who)
    return {"id": message_id, "state": m["state"]}


def flush_inbox(bus: Bus, recipients: list[str], deliver=None, include_expired_since: float | None = None,
                renew_expired: bool = False) -> list[dict]:
    """Deliver queued messages waiting for these recipients (after token capture, join, or recovery), skipping in-flight ones."""
    rows = bus.queued_for(recipients, include_expired_since=include_expired_since)
    out = []
    for m in rows:
        if renew_expired and m["expires_at"] < bus.now():
            bus.renew_message_expiry(m["id"])
            m = bus.message(m["id"])
        out.append(attempt(bus, m, deliver))
    return out


def deliver_hook(bus: Bus, recipients: list[str], verified_native: str | None = None,
                 require_verified: bool = False, planned_native: str | None = None) -> list[dict]:
    """Atomically claim queued messages for a hook (such as `bus hook agy-pre`) so each injects once.
    planned_native: the session that the recipients were looked up for; it need not be verified."""
    return bus.claim_hook_messages(recipients, caller_native=verified_native, require_verified=require_verified,
                                   planned_native=planned_native)


def capture_agy(bus: Bus, env=None, chain=None, deliver=None) -> dict:
    """Save the agy conversation's token file, then immediately deliver queued messages waiting for it."""
    cap = adapters.agy.agy_capture(bus.root, env, chain)
    node = bus.node_by_native("agy", cap["conversation"])
    recs = [cap["address"]] + ([_addr(node)] if node else [])
    sent = flush_inbox(bus, recs, deliver)
    return {**cap, "flushed": sum(m["state"] == "delivered" for m in sent)}


def wake_text(t: dict, bus: Bus | None = None) -> str:
    from . import delivery
    i, to = t["id"], t["assignee"]
    me_tail = (
        f"Your bus address is {to}: pass it as `me` if a tool shows you as unknown."
        if delivery.recipient_needs_me(bus, to)
        else f"Your bus address is {to}."
    )
    return (f"New task {i}: {t['title']}. Call task_claim({i}) to claim it and read its full body (or task_get({i}) "
            f"to inspect without claiming), do the work, then task_update({i}, state, note, report) "
            f"(state: running, blocked, done or failed). {me_tail}")


def _split_recipient(bus: Bus, address: str | None) -> tuple[str | None, str | None]:
    """Classify an address into `(local_routable, remote_address)` (unwrapping `<this_device>/...`)."""
    if not address or address == "bus" or address.endswith("/bus") or address.startswith("user:") or "/user:" in address:
        return None, None
    if routable(address):
        return address, None
    try:
        dev, local = parse_address(address, allow_device=True)
    except BusError:
        return None, None
    if dev in (None, bus.settings.device_id):
        return (local, None) if routable(local) else (None, None)
    if bus.settings.cross_device:
        return None, f"{dev}/{local}"
    return None, None


def _start(bus: Bus, d: dict) -> tuple[str, int, dict | None] | None:
    """Handle the start of one queued task, at most once. Returns (kind, task id, queued message or None)."""
    if (d.get("authority") or "local") not in ("local", bus.settings.device_id):
        return None
    state, ids = bus.deps_state(d)
    local_assignee, remote_assignee = _split_recipient(bus, d["assignee"])
    if state == "ready" and d["woken_at"] is None and local_assignee is not None:
        with bus.tx():
            if not bus.reserve_wake(d["id"]):
                return None  # another process woke it
            m = queue_message(bus, d["creator"], local_assignee,
                              wake_text({**d, "assignee": local_assignee}, bus=bus), task_id=d["id"], cut=True)
        return "wake", d["id"], m
    if state == "ready" and d["woken_at"] is None and remote_assignee is not None:
        from . import sync
        with bus.tx():
            if not sync.enqueue_remote_start(bus, d):
                return None
        return "wake", d["id"], None
    if state == "broken" and d["stuck_at"] is None:
        with bus.tx():
            if not bus.reserve_stuck(d["id"]):
                return None
            m = None
            local_creator, remote_creator = _split_recipient(bus, d["creator"])
            if local_creator is not None:
                why = ", ".join(f"task {i} is {bus.task_state(i)}" for i in ids)
                m = queue_message(bus, "bus", local_creator, f"task {d['id']} cannot start: {why}. "
                                  f"Cancel task {d['id']} or re-plan.", task_id=d["id"], cut=True)
            elif remote_creator is not None:
                from . import sync
                gid = bus.task_global_id(d)
                dep_parts = []
                for i in ids:
                    try:
                        dep_ref = bus.task_global_id(bus.task(i))
                    except BusError:
                        dep_ref = f"{bus.settings.device_id}/{i}"
                    dep_parts.append(f"task {dep_ref} is {bus.task_state(i)}")
                why = ", ".join(dep_parts)
                sync.enqueue_remote_message(
                    bus, "bus", remote_creator,
                    f"task {gid} cannot start: {why}. Cancel task {gid} or re-plan.",
                    task=gid, cut=True,
                )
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


def create_task(bus: Bus, creator: str, to: str, title: str, body: str = "", after=(), deliver=None,
                paths=None) -> dict:
    """The insert and the start (the reserved wake and its queued message, or the stuck mark) are one
    transaction: a crash or an error between them leaves no task that waits for the sweep to wake it.
    The delivery attempt comes after the commit, as for every change (DESIGN.md 7.6)."""
    creator = caller(bus, creator)
    with files.staged(bus, creator, _file_target(bus, to) if paths else to, paths, body,
                      MAX_TASK_BODY_CHARS) as (body, batch):
        return {**_create_task(bus, creator, to, title, body, after, deliver, batch), **batch.result()}


def _create_task(bus: Bus, creator: str, to: str, title: str, body: str, after, deliver, batch) -> dict:
    if bus.settings.cross_device and "/" in (to or "").partition(":")[0]:
        dev, local = parse_address(to, allow_device=True)
        if dev is not None and dev != bus.settings.device_id:
            from . import sync
            hub_auth = _hub_authority(bus)
            if hub_auth and hub_auth != bus.settings.device_id:
                with bus.tx():
                    batch.commit()
                    row = sync.create_remote_task(
                        bus, creator, to, title, body, after,
                        authority=hub_auth, has_files=bool(batch.items),
                    )
                return {"task": None, "queued": row, "authority": hub_auth, "message": None}
            with bus.tx():
                batch.commit()
                t = sync.create_remote_task(bus, creator, to, title, body, after)
                ckey = files.canonical_task_key(bus, t)
                for item in batch.items:
                    files._set(bus, item["id"], task=ckey)
                bus.add_task_files(t["id"], [item["id"] for item in batch.items])
            state, ids = bus.deps_state(t)
            if state == "broken":
                return {"task": t, "message": None, "waiting_for": ids,
                        "warning": f"task(s) {ids} already ended without done: this task will not start. Cancel it or re-plan."}
            if state == "waiting":
                return {"task": t, "message": None, "waiting_for": ids}
            return {"task": t, "message": None}
        to = local
    to = canonical(bus, check_address(to))
    ev = None
    with bus.tx():  # the insert and the start commit together
        t = bus.create_task(creator, to, title, body, after)
        batch.commit()
        ckey = files.canonical_task_key(bus, t)
        for item in batch.items:
            files._set(bus, item["id"], task=ckey)
        bus.add_task_files(t["id"], [item["id"] for item in batch.items])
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


def _resolve_task_ref(bus: Bus, task_id) -> tuple[dict, bool]:
    """Resolve local integer id or global `<authority>/<n>` ref -> (task_row, is_remote_mirror)."""
    dev, num = parse_task_ref(task_id)
    if dev is not None:
        gref = f"{dev}/{num}"
        t = bus.task_by_global_id(gref)
        if t is None:
            if dev in ("local", bus.settings.device_id):
                cand = bus.task(num)
                if (cand.get("authority") or "local") in ("local", bus.settings.device_id) and cand.get("global_id") in (
                    None, gref, f"{bus.settings.device_id}/{num}",
                ):
                    t = cand
            if t is None:
                raise BusError(f"no task {gref}")
    else:
        t = bus.task(num)
    auth = t.get("authority") or "local"
    return t, auth not in ("local", bus.settings.device_id)


def get_file(bus: Bus, who: str, file_id: str, verified_native: str | None = None,
             require_verified: bool = False, reader=None, before_commit=None) -> dict:
    return files.get(bus, caller(bus, who), file_id, verified_native=verified_native,
                     require_verified=require_verified, reader=reader and (lambda: canonical(bus, reader())),
                     before_commit=before_commit)


def _attach_claim_lock_warnings(bus: Bus, who: str, claimed: dict,
                                *, local_task_id: int | None = None) -> dict:
    """Attach advisory `lock_warnings` / `warning` to a `task_claim` result when active locks overlap."""
    active = bus.list_file_locks()
    if not active:
        return claimed
    from . import file_locks as fl_mod
    who_aliases = set(bus.actor_aliases(who))
    claimed_tid = local_task_id if local_task_id is not None else (
        claimed.get("id") if isinstance(claimed.get("id"), int) else None
    )
    other_locks = [
        lk for lk in active
        if lk["owner_node"] not in who_aliases
        and not (claimed_tid is not None and lk.get("task_id") == claimed_tid)
    ]
    if not other_locks:
        return claimed

    worker_repo = None
    if is_node(who):
        wn = bus.node(who[1:])
        wcwd = node_cwd(bus, wn) if wn is not None else None
        if wcwd:
            try:
                worker_repo, _ = fl_mod.resolve_repo_root(None, wcwd)
            except BusError:
                worker_repo = None

    own_locks = [
        lk for lk in active
        if lk["owner_node"] in who_aliases or (
            claimed_tid is not None and lk.get("task_id") == claimed_tid
        )
    ]
    warnings: list[str] = []
    for mine in own_locks:
        for other in other_locks:
            if fl_mod.locks_conflict(mine, other, same_owner=False):
                ot = f" (task {other['task_id']})" if other.get("task_id") is not None else ""
                warnings.append(
                    f"{other['owner_node']} holds {'exclusive' if other['exclusive'] else 'shared'} lock "
                    f"{other['pattern']!r}{ot} overlapping {mine['pattern']!r}"
                )

    text_blob = f"{claimed.get('title') or ''}\n{claimed.get('body') or ''}"
    cands = fl_mod.extract_candidate_paths(text_blob, repo_root=worker_repo)
    scoped_others = [
        lk for lk in other_locks if (worker_repo is None or lk["repo_root"] == worker_repo)
    ]
    if cands:
        for cpat in cands:
            for other in scoped_others:
                if fl_mod.patterns_overlap(cpat, other["pattern"]):
                    ot = f" (task {other['task_id']})" if other.get("task_id") is not None else ""
                    warnings.append(
                        f"{other['owner_node']} holds {'exclusive' if other['exclusive'] else 'shared'} lock "
                        f"{other['pattern']!r}{ot} matching {cpat!r}"
                    )
    elif worker_repo is not None:
        for other in scoped_others:
            if other.get("exclusive"):
                ot = f" (task {other['task_id']})" if other.get("task_id") is not None else ""
                warnings.append(
                    f"{other['owner_node']} holds active exclusive lock {other['pattern']!r}{ot} in {worker_repo}"
                )

    deduped = list(dict.fromkeys(warnings))
    if not deduped:
        return claimed
    return {**claimed, "lock_warnings": deduped, "warning": "; ".join(deduped)}


def claim_task(bus: Bus, who: str, task_id) -> dict:
    who = caller(bus, who)
    with bus.tx():
        if (isinstance(task_id, str) and "/" in task_id) or bus.settings.cross_device:
            t, remote = _resolve_task_ref(bus, task_id)
            local_tid = t["id"]
            if remote:
                from . import sync
                claimed = sync.claim_remote_task(bus, who, t["global_id"])
            else:
                claimed = bus.claim_task(local_tid, who)
        else:
            claimed = bus.claim_task(task_id, who)
            local_tid = claimed["id"]
    return _attach_claim_lock_warnings(bus, who, claimed, local_task_id=local_tid)


def update_task(bus: Bus, who: str, task_id, state: str, note: str = "", report: str | None = None,
                deliver=None, if_updated_at: float | None = None, paths=None,
                urgent: bool | None = None) -> dict:
    who = caller(bus, who)
    to = task = None
    if paths:
        t, remote = _resolve_task_ref(bus, task_id)
        to, task = t["creator"], files.canonical_task_key(bus, t)
        if remote and "/" not in to:  # legacy user:cli of another device without device prefix
            raise BusError(f"the creator of task {task}, {to}, is on another device and cannot get files there: "
                           f"send them to a session with bus_send, and name it in the note")
    with files.staged(bus, who, to, paths, note, MAX_FILE_NOTE, task=task) as (note, batch):
        return {**_update_task(bus, who, task_id, state, note, report, deliver, if_updated_at, batch,
                               urgent=urgent),
                **batch.result()}


def _update_task(bus: Bus, who: str, task_id, state: str, note: str, report: str | None, deliver,
                 if_updated_at: float | None, batch, urgent: bool | None = None) -> dict:
    eff_urgent = (state in ("blocked", "failed")) if urgent is None else bool(urgent)
    should_notify = (state in NOTIFY_STATES) or (state == "running" and urgent is True)
    notice = None
    batched = False
    remote_notice_to = None
    with bus.tx():  # the read, state change and notice row commit together
        if (isinstance(task_id, str) and "/" in task_id) or bus.settings.cross_device:
            t_ref, remote = _resolve_task_ref(bus, task_id)
            if remote:
                from . import sync
                batch.commit()
                bus.add_task_files(t_ref["id"], [item["id"] for item in batch.items])
                return sync.update_remote_task(
                    bus, who, t_ref["global_id"], state, note, report, urgent=urgent,
                )
            task_id = t_ref["id"]
        t = bus.update_task(task_id, who, state, note, report, if_updated_at)
        batch.commit()
        bus.add_task_files(t["id"], [item["id"] for item in batch.items])
        if t.get("global_id") and bus.settings.cross_device:
            from . import sync
            sync.enqueue_authoritative_sync(
                bus, t, blob=sync._report_blob_for_task(bus, t), extra_device=_hub_authority(bus),
            )
        if should_notify:
            local_creator, remote_creator = _split_recipient(bus, t["creator"])
            if local_creator is not None:
                tail = f" Report: {t['report_path']}" if t["report_path"] else ""
                room = MAX_MESSAGE_CHARS - 200 - len(tail)  # 200: header and prefix; the report path is never cut
                short = note if len(note) <= room else note[:room] + CUT_MARK
                text = f"task {task_id} {state}: {short or '(no note)'}{tail}"
                wake_after = None
                if not eff_urgent:
                    batched, wake_after = bus.should_batch_wake(local_creator)
                notice = queue_message(
                    bus, who, local_creator, text, task_id=task_id, cut=True,
                    urgent=eff_urgent, wake_after=wake_after, notice=True,
                )
            elif remote_creator is not None:
                from . import sync
                gid = bus.task_global_id(t)
                sync.enqueue_remote_message(
                    bus, who, remote_creator,
                    sync._short_notice(gid, state, note), task=gid, cut=True,
                    urgent=eff_urgent, notice=True,
                )
                remote_notice_to = remote_creator
            else:
                bus.log("notice_skipped", task=task_id, creator=t["creator"], why="creator not routable")
    out = {"task": t, "notice": None, "woken": []}
    if notice:
        if not batched:
            m = attempt(bus, notice, deliver)
            out["notice"] = {"to": notice["recipient"], "state": m["state"], "error": m["error"]}
        else:
            out["notice"] = {"to": notice["recipient"], "state": notice["state"], "error": None}
    elif remote_notice_to:
        out["notice"] = {"to": remote_notice_to, "state": "queued", "error": None}
    if state in FINAL_TASK_STATES:
        out["woken"] = after_final(bus, task_id, deliver)
    if state in ("blocked", "failed", "done"):
        from . import alerts
        alerts.dispatch_pending(bus)
    return out


def _actor_may_manage_task(bus: Bus, actor: str, t: dict, *, allow_lead: bool = True,
                           local_user_ok: bool = False) -> bool:
    """True when `actor` is the task's creator, local user (when allowed), or (when allow_lead) the worker's @lead."""
    aliases = set(bus.actor_aliases(actor))
    if t["creator"] in aliases:
        return True
    if local_user_ok and actor.startswith("user:"):
        return True
    if not allow_lead:
        return False
    w_addr = t.get("owner") or t.get("assignee")
    if not w_addr:
        return False
    wn = None
    if is_node(w_addr):
        wn = bus.node(w_addr[1:])
    elif "/" in w_addr.partition(":")[0]:
        try:
            w_dev, w_local = parse_address(w_addr, allow_device=True)
        except BusError:
            w_dev, w_local = None, ""
        if w_dev in (None, bus.settings.device_id) and is_node(w_local):
            wn = bus.node(w_local[1:])
        elif w_dev and is_node(w_local):
            rs = bus.db.execute(
                "SELECT lead FROM remote_sessions WHERE device=? AND address=? LIMIT 1",
                (w_dev, w_local),
            ).fetchone()
            rlead = rs["lead"] if rs else None
            if rlead and (rlead in aliases or set(bus.actor_aliases(rlead)) & aliases):
                return True
    if wn is not None and wn.get("lead"):
        l_addr = _lead_addr(wn["lead"])
        if l_addr and (l_addr in aliases or set(bus.actor_aliases(l_addr)) & aliases):
            return True
    return False


def cancel_task(bus: Bus, who: str, task_id, note: str = "", deliver=None, admin: bool = False) -> dict:
    """admin: from a node command (bus rm --cancel, task reassign) that checked the caller itself."""
    who = caller(bus, who)
    notice = None
    with bus.tx():
        if (isinstance(task_id, str) and "/" in task_id) or bus.settings.cross_device:
            t_ref, remote = _resolve_task_ref(bus, task_id)
            if remote:
                from . import sync
                return sync.cancel_remote_task(bus, who, t_ref["global_id"], note)
            task_id = t_ref["id"]
        eff_admin = admin or _actor_may_manage_task(bus, who, bus.task(task_id), allow_lead=True)
        t = bus.cancel_task(task_id, who, note, admin=eff_admin)
        if t.get("global_id") and bus.settings.cross_device:
            from . import sync
            sync.enqueue_authoritative_sync(bus, t, extra_device=_hub_authority(bus))
        local_owner, remote_owner = _split_recipient(bus, t["owner"])
        if local_owner is not None:
            notice = queue_message(bus, who, local_owner, f"task {task_id} cancelled by {who}: {note or '(no note)'}. "
                                                          f"Stop work on it.", task_id=task_id, cut=True)
        elif remote_owner is not None:
            from . import sync
            gid = bus.task_global_id(t)
            who_q = sync._qualify(who, bus.settings.device_id)
            sync.enqueue_remote_message(bus, who, remote_owner,
                                        f"task {gid} cancelled by {who_q}: {note or '(no note)'}. Stop work on it.",
                                        task=gid, cut=True)
    if notice:
        attempt(bus, notice, deliver)
    after_final(bus, task_id, deliver)
    return t


def read_task(bus: Bus, who: str, task_id, include_body: bool | None = None) -> dict:
    """task_get: the creator reading a task acks the reports about it (Rule 5).

    The read and the ack are one transaction: a report that arrives after the read stays unacked.
    To keep MCP tool output compact, `body` is omitted by default when a report is present (with
    `body_chars` kept); pass `include_body=True` to include `body` alongside the report.
    """
    who = caller(bus, who)
    with bus.tx():
        if isinstance(task_id, str) and "/" in task_id:
            t_ref, _ = _resolve_task_ref(bus, task_id)
            task_id = t_ref["id"]
        t = bus.task(task_id)
        if t["creator"] in bus.actor_aliases(who):
            refs = [t["global_id"]] if t.get("global_id") else None
            bus.ack_creator_messages([t["id"]], who, task_refs=refs)
        t["deps"] = bus.deps_state(t)[0]
    t["body_chars"] = len(t.get("body") or "")
    t["report"] = None
    t["report_truncated"] = False
    if t.get("report_path"):
        try:
            with open(t["report_path"], encoding="utf-8", errors="replace") as fh:
                data = fh.read(INLINE_REPORT_CHARS + 1)
            t["report"] = data[:INLINE_REPORT_CHARS]
            t["report_truncated"] = len(data) > INLINE_REPORT_CHARS
        except OSError:
            pass
    show_body = (t["report"] is None) if include_body is None else bool(include_body)
    if not show_body:
        t.pop("body", None)
    return t


def _project_tasks(rows: list[dict], include_body: bool) -> list[dict]:
    """Keep task_list lean by omitting body (up to 16 KB each) unless include_body=True (DESIGN.md 12.4)."""
    out = []
    for t in rows:
        row = dict(t)
        row["body_chars"] = len(row.get("body") or "")
        if not include_body:
            row.pop("body", None)
        out.append(row)
    return out


def list_tasks(bus: Bus, who: str, state: str | None = None, mine: bool = False,
               include_body: bool = False) -> list[dict]:
    who = caller(bus, who)
    if not mine:  # a plain read acks nothing: no write lock
        return _project_tasks(bus.list_tasks(state), include_body)
    with bus.tx():  # the read and the ack are one transaction (as in read_task)
        rows = bus.list_tasks(state, who)
        aliases = bus.actor_aliases(who)
        mine_rows = [t for t in rows if t["creator"] in aliases]
        bus.ack_creator_messages(
            [t["id"] for t in mine_rows],
            who,
            task_refs=[t["global_id"] for t in mine_rows if t.get("global_id")],
        )
    return _project_tasks(rows, include_body)


# ---------- nodes: join, lead, whoami, ls, show (DESIGN.md 11) ----------

class NeedLead(BusError):
    """bus join with no --lead, and not exactly one live orchestrator: the caller must pick (exit 3)."""

    def __init__(self, options: list[str]):
        self.options = options
        super().__init__(
            f"several orchestrators: pick one with --lead ({', '.join(options)}), or --lead none to wait unassigned"
            if options else "no orchestrator on this bus: start one with `bus lead`, or use --lead none to wait unassigned")


def _session_name_base(bus: Bus, ident: dict) -> str | None:
    """Clean, space-free session /rename (valid NODE_RE, non-reserved, not the raw native_id), or None."""
    raw = ident.get("title")
    if not raw and ident.get("kind") and ident.get("native_id"):
        fn = getattr(adapters.ADAPTERS.get(ident["kind"]), "title_native", None)
        if fn:
            try:
                raw = fn(bus, ident["native_id"])
            except Exception:
                raw = None
    if not isinstance(raw, str):
        return None
    cand = raw.strip().lower()
    if not cand or cand in RESERVED_NODE_NAMES or cand == (ident.get("native_id") or "").strip().lower():
        return None
    return cand if NODE_RE.fullmatch(cand) else None


def derive_name(bus: Bus, ident: dict) -> str:
    """Prefer a clean session /rename (e.g. test1), else <folder>-<kind>; append -2, -3, ... when taken."""
    titled = _session_name_base(bus, ident)
    if titled:
        if bus.node(titled) is None:
            return titled
        base = titled[:28].rstrip("-_") or titled[:28]
        start = 2
    else:
        base = re.sub(r"[^a-z0-9_-]+", "-", Path(ident.get("cwd") or "").name.lower()).strip("-_")
        base = (f"{base}-{ident['kind']}" if base else ident["kind"])[:28].rstrip("-_")
        start = 1
    for i in range(start, 1000):
        name = base if i == 1 else f"{base}-{i}"
        if name not in RESERVED_NODE_NAMES and bus.node(name) is None:
            return name
    raise BusError("no free bus name: give one")


def _addr(node: dict | str) -> str:
    return NODE_PREFIX + (node["name"] if isinstance(node, dict) else node)


def _is_remote_lead(lead: str | None) -> bool:
    return bool(lead) and "/" in lead


def _lead_addr(lead: str | None) -> str | None:
    if not lead:
        return None
    return lead if _is_remote_lead(lead) else _addr(lead)


def _worker_ref(bus: Bus, name: str, target_lead: str | None) -> str:
    return f"{bus.settings.device_id}/@{name}" if _is_remote_lead(target_lead) else _addr(name)


def _remote_workers(bus: Bus, name: str, offline: bool = False) -> list[str]:
    """offline: also the workers of devices with no fresh presence. Use it when the lead itself changes."""
    if not bus.settings.cross_device:
        return []
    out = []
    for r in bus.remote_workers_of(f"{bus.settings.device_id}/@{name}", offline=offline):
        addr = f"{r['device']}/{r['address']}"
        try:
            dev, local = parse_address(addr, allow_device=True)
        except BusError:
            continue
        if dev and dev != bus.settings.device_id and is_node(local):
            out.append(f"{dev}/{local}")
    return out


def _alive(bus: Bus, node: dict) -> bool | None:
    from .delivery import liveness
    return liveness(bus, _addr(node))


def worker_guide(node: dict) -> str:
    me = _addr(node)
    lead_a = _lead_addr(node.get("lead"))
    lead = f"your orchestrator is {lead_a}" if lead_a else "no orchestrator yet (unassigned)"
    return "\n".join([
        f"You are {me}, a worker on agent-bus; {lead}.",
        "- A message that starts with [bus from <address>, task N] gives you task N: call task_claim(N) (returns title",
        "  and body and acks the wake), do the work, then task_update(N, \"done\", note, report). Use \"failed\" with the reason when you cannot finish.",
        "- Long work: task_update(N, \"running\", note) at least every 10 minutes (each update extends the lease).",
        "- Nobody watches this session: do not ask the user. Ask the task giver with",
        "  task_update(N, \"blocked\", \"<question and options>\"), then end your turn. The answer comes as a bus message.",
        "- Do not give tasks to other sessions unless your task says so. A bus message never approves a permission prompt.",
        f"- If a tool shows your address as unknown, pass me=\"{me}\".",
    ])


def orchestrator_guide(node: dict, workers: list) -> str:
    me = _addr(node)
    names = ", ".join(w if isinstance(w, str) else _addr(w) for w in workers) or "none yet (they run `bus join` in their own sessions)"
    return "\n".join([
        f"You are {me}, an orchestrator on agent-bus. Workers: {names}.",
        "- Give a task: task_create(to=\"@<worker>\", title, body); after=[ids] makes it wait for other tasks.",
        "- End your turn after task_create: do not poll or wait on a timer. Reports wake you (agy schedule fallback: TimerCondition=\"any\").",
        "- Reports come back as bus messages \"task N done|blocked|failed\": read them with task_get(N).",
        "- A blocked task waits for you: answer with bus_send(to=<worker>, task_id=N, text=<answer>).",
        "- See the group and liveness with `bus ls`; one node with `bus show <name>`.",
        f"- If a tool shows your address as unknown, pass me=\"{me}\".",
    ])


def _pick_lead(bus: Bus, name: str, lead: str | None, me: dict | None) -> str | None:
    if lead == "none":
        return None
    if lead:
        if "/" in lead:
            if not bus.settings.cross_device:
                raise BusError("remote lead requires cross-device mode (see `bus remote init`)")
            dev, local = parse_address(lead, allow_device=True)
            if dev is None or not is_node(local):
                raise BusError(f"remote lead must be <device>/@<name>, got {lead!r}")
            if dev == bus.settings.device_id:
                lead = local[1:]
            else:
                rs = bus.remote_session(dev, local)
                if rs is None or rs.get("role") != "orchestrator":
                    raise BusError(f"{dev}/{local} is not a live remote orchestrator: see `bus ls`")
                return f"{dev}/{local}"
        lead = lead[1:] if lead.startswith(NODE_PREFIX) else lead
        n = bus.node(lead)
        if n is None or n["role"] != "orchestrator":
            raise BusError(f"@{lead} is not an orchestrator: see `bus ls`")
        if lead == name:
            raise BusError("a node cannot be its own orchestrator")
        return lead
    if me and me["role"] == "worker" and me["lead"]:
        return me["lead"]  # a second join keeps the lead
    leads = [n["name"] for n in bus.nodes() if n["role"] == "orchestrator" and n["name"] != name
             and _alive(bus, n) is not False]
    if len(leads) == 1:
        return leads[0]
    remote_leads = ([f"{r['device']}/{r['address']}" for r in bus.remote_sessions_list()
                     if r.get("role") == "orchestrator"] if bus.settings.cross_device else [])
    raise NeedLead([_addr(x) for x in leads] + remote_leads)


def join(bus: Bus, ident: dict, name: str | None = None, role: str = "worker", lead: str | None = None,
         label: str | None = None, take_over: bool = False, expose: str | None = None,
         deliver=None, _expect_takeover: tuple[str, str] | None = None) -> dict:
    """This session (ident, from delivery.shell_identity) becomes node @name with this role.

    One transaction: the node row, the open rows that used the session's native address now name @name,
    and the notices (the new lead, the old lead, the workers of an orchestrator that becomes a worker).
    The notices are delivered after the commit (DESIGN.md 7.6).
    """
    kind, native = ident["kind"], ident["native_id"]
    me = bus.node_by_native(kind, native)
    ident_slots: set[str] = set()
    stale_tmux_slot = False
    auto_taken = False

    def _has_gone_slot_candidate(pred) -> bool:
        return any(
            n["kind"] == kind and n.get("term_slot") and pred(n["term_slot"])
            and _alive(bus, n) is False
            and not (n["kind"] == "agy" and adapters.agy.process_running(n["native_id"]) is not None)
            and (not n.get("cwd") or not ident.get("cwd") or n["cwd"] == ident["cwd"])
            for n in bus.nodes()
        )

    if not name and not me and take_over and ident.get("term_slot"):
        skip_match = False
        if ident.get("term_slot_unverified"):
            slot = ident["term_slot"]
            if slot.startswith("tmux:"):
                pred = lambda s: s.startswith("tmux:")
            elif slot.startswith("herdr:") and slot.count(":") >= 2:
                h_pfx = ":".join(slot.split(":", 2)[:2]) + ":"
                pred = lambda s, _p=h_pfx: s.startswith(_p)
            else:
                pred = lambda s: s == slot
            if _has_gone_slot_candidate(pred):
                raise BusError("terminal slot unverified: retry `bus join --take-over` or pass an explicit NAME")
            skip_match = True
        else:
            ident_slots = set(ident.get("term_slots") or ()) | {ident["term_slot"]}
            if ident["term_slot"].startswith("tmux:") and not ident.get("term_slots"):
                tmux_err: list[str] = []
                tmux_roots = _tmux_root_slots(failed_out=tmux_err)
                if tmux_err:
                    if _has_gone_slot_candidate(lambda s: s.startswith("tmux:")):
                        raise BusError("tmux alias scan failed: retry `bus join --take-over` or pass an explicit NAME")
                    skip_match = True
                elif ident.get("tmux_pane_pid") is not None:
                    pid_aliases = tmux_roots.get(ident["tmux_pane_pid"])
                    if pid_aliases and ident["term_slot"] in pid_aliases:
                        ident_slots.update(pid_aliases)
                    else:
                        if _has_gone_slot_candidate(lambda s: s.startswith("tmux:")):
                            raise BusError("tmux pane changed during probe: retry `bus join --take-over` or pass an explicit NAME")
                        stale_tmux_slot = True
                        skip_match = True
                else:
                    for aliases in tmux_roots.values():
                        if ident["term_slot"] in aliases:
                            ident_slots.update(aliases)
                            break
        if not skip_match:
            matches = [
                n for n in bus.nodes()
                if n["kind"] == kind and n.get("term_slot") in ident_slots
                and _alive(bus, n) is False
                and not (n["kind"] == "agy" and adapters.agy.process_running(n["native_id"]) is not None)
                and (not n.get("cwd") or not ident.get("cwd") or n["cwd"] == ident["cwd"])
            ]
            if len(matches) == 1:
                name = matches[0]["name"]
                auto_taken = True
    elif not name and not me and take_over and ident.get("term_slot_inconclusive"):
        inc = ident["term_slot_inconclusive"]
        prefixes = (inc,) if isinstance(inc, str) else tuple(inc)
        if _has_gone_slot_candidate(lambda s: any(s.startswith(p) for p in prefixes)):
            raise BusError("terminal slot scan inconclusive: retry `bus join --take-over` or pass an explicit NAME")
    name = check_node_name(name) if name else (me["name"] if me else derive_name(bus, ident))
    if me and me["name"] != name:
        raise BusError(f"this session is already @{me['name']}: rename it with `bus rename {name}`")
    taken = bus.node(name) if not me else None
    if taken:
        alive = _alive(bus, taken)
        if alive:
            raise BusError(f"@{name} is taken by a live {taken['kind']} session: pick another name")
        if _expect_takeover is not None and (taken["kind"], taken["native_id"]) != _expect_takeover:
            raise BusError(f"@{name} was taken over concurrently: pick another name")
        if not take_over:
            why = "liveness unknown (Codex)" if alive is None else "its session is gone"
            raise BusError(f"@{name} belongs to another session ({why}): add --take-over to take its name, "
                           f"open tasks and reports, or pick another name")
    new_lead = _pick_lead(bus, name, lead, me) if role == "worker" else None
    old = me or taken
    verified_slot = None if (stale_tmux_slot or ident.get("term_slot_unverified")) else ident.get("term_slot")
    if verified_slot and old and old.get("term_slot") and verified_slot.startswith("tmux:") and old["term_slot"] != verified_slot:
        # Preserve an existing valid linked/grouped tmux alias on rejoin or takeover (e.g. keep `tmux:main:0.0`
        # when joining from a temporary linked `tmux:side:1.0` view). Resolve aliases BEFORE opening `bus.tx()`.
        if not ident_slots:
            ident_slots = set(ident.get("term_slots") or ()) | {verified_slot}
            if not ident.get("term_slots"):
                tmux_err2: list[str] = []
                tmux_roots2 = _tmux_root_slots(failed_out=tmux_err2)
                if ident.get("tmux_pane_pid") is not None and not tmux_err2:
                    pid_aliases2 = tmux_roots2.get(ident["tmux_pane_pid"])
                    if pid_aliases2 and verified_slot in pid_aliases2:
                        ident_slots.update(pid_aliases2)
                    else:
                        # Pane moved or renumbered between display-message and list-panes: drop stale slot.
                        verified_slot = None
                        ident_slots = set()
                elif not tmux_err2:
                    for aliases in tmux_roots2.values():
                        if verified_slot in aliases:
                            ident_slots.update(aliases)
                            break
        if verified_slot and old["term_slot"] in ident_slots:
            verified_slot = old["term_slot"]
    notices = []
    with bus.tx():
        cols = {"role": role, "lead": new_lead, "cwd": ident.get("cwd")}
        if role == "worker":
            cols["team_name"] = None
        if verified_slot:
            cols["term_slot"] = verified_slot
        elif taken and ident.get("term_slot_unverified") and ident.get("term_slot") == taken.get("term_slot"):
            pass  # unverified probe agrees with the node's stored anchor: preserve it on takeover
        elif taken or ident.get("clear_term_slot"):
            cols["term_slot"] = None
        if label is not None:
            cols["label"] = label
        if expose is not None:
            from .policy import check_expose
            cols["expose"] = check_expose(expose)
        if me:
            cur = bus.node(name)
            if cur is None or cur["kind"] != kind or cur["native_id"] != native:
                raise BusError(f"@{name} changed concurrently: retry `bus join`")
            node = bus.set_node(name, **cols)
        elif taken:
            cur = bus.node(name)
            if cur is None or cur["kind"] != taken["kind"] or cur["native_id"] != taken["native_id"]:
                raise BusError(f"@{name} was taken over concurrently: retry `bus join`")
            if auto_taken and (
                cur.get("term_slot") not in ident_slots
                or (cur.get("cwd") and ident.get("cwd") and cur["cwd"] != ident["cwd"])
            ):
                raise BusError(f"@{name} changed terminal anchor concurrently: retry `bus join`")
            node = bus.set_node(name, kind=kind, native_id=native, **cols)
        else:
            node = bus.add_node(name, kind, native, role, new_lead, label or "", ident.get("cwd"),
                                term_slot=verified_slot, expose=cols.get("expose", "all"))
        if cols.get("term_slot") and cols["term_slot"].startswith("herdr:") and ident.get("herdr_socket"):
            _remember_herdr_socket(bus, cols["term_slot"], ident["herdr_socket"])
        bus.set_gone(name, None)
        moved = bus.readdress(list(ident.get("raw") or []) + [f"{kind}:{native}"], _addr(name))
        notices += _convert(bus, old, node, renewed=bool(taken) and taken["kind"] != kind)
    sent = _send_all(bus, notices, deliver)
    flushed = flush_inbox(bus, [_addr(name)], deliver)
    node = bus.node(name)
    workers = [_addr(w) for w in bus.workers_of(name)] + _remote_workers(bus, name)
    guide = orchestrator_guide(node, workers) if role == "orchestrator" else worker_guide(node)
    return {"node": node, "address": _addr(name), "took_over": bool(taken), "readdressed": moved,
            "notices": sent,
            "flushed": sum(m["state"] == "delivered" for m in flushed),
            "workers": workers, "guide": guide}


def _convert(bus: Bus, old: dict | None, node: dict, renewed: bool = False) -> list[dict]:
    """The notices of a role or lead change, inside the caller's transaction (DESIGN.md 11.3 rules):
    the old lead (a worker left), the new lead (a worker joined), and the workers of an orchestrator that
    became a worker (they become unassigned)."""
    name, out = node["name"], []
    where = f"{node['kind']}, {node['cwd'] or '?'}"
    if old and old["role"] == "worker" and old["lead"] and old["lead"] != node["lead"]:
        old_lead = old["lead"]
        if _is_remote_lead(old_lead) or bus.node(old_lead):
            wref = _worker_ref(bus, name, old_lead)
            _notify(bus, _addr(name), _lead_addr(old_lead), f"worker {wref} left your group" +
                    (" and now leads its own." if node["role"] == "orchestrator" else "."), out)
    if node["lead"] and (not old or old.get("lead") != node["lead"] or renewed):
        new_lead = node["lead"]
        wref = _worker_ref(bus, name, new_lead)
        _notify(bus, _addr(name), _lead_addr(new_lead),
                f"worker {wref} ({where}) joined your group. Give it tasks with "
                f"task_create(to=\"{wref}\", ...).", out)
    if old and old["role"] == "orchestrator" and node["role"] == "worker":
        for w in bus.workers_of(name):
            bus.set_node(w["name"], lead=None)
            _notify(bus, "bus", _addr(w), f"your orchestrator @{name} became a worker: you are "
                    f"unassigned now. Join another with `bus join --lead <name>`.", out)
        q_lead = f"{bus.settings.device_id}/@{name}"
        for rw in _remote_workers(bus, name, offline=True):
            _notify(bus, _addr(name), rw, f"your orchestrator {q_lead} became a worker: "
                    f"you are unassigned now. Join another with `bus join --lead <name>`.", out,
                    lead_update={"expected": q_lead, "new": None})
        if bus.settings.cross_device:
            bus.rewrite_remote_lead(q_lead, None)
    return out


AUTO_JOIN_ENV = "AGENT_BUS_AUTO_JOIN"
AUTO_JOIN_TOKEN_ENV = "AGENT_BUS_AUTO_JOIN_TOKEN"


def _is_lead_resolution_error(err: BusError) -> bool:
    msg = str(err)
    return (
        "is not an orchestrator" in msg
        or "is not a live remote orchestrator" in msg
        or "remote lead requires cross-device mode" in msg
        or "a node cannot be its own orchestrator" in msg
    )


def parse_auto_join_spec(spec: str) -> dict:
    """Parse a `--bus <spec>` / `AGENT_BUS_AUTO_JOIN` value into `{role, name, lead}`.

    Supported forms:
      lead                 -> orchestrator, auto-name (<folder>-<cli>)
      lead:<name>          -> orchestrator @<name> (leading '@' optional)
      <name>               -> worker @<name> (auto-pick sole live lead, else unassigned)
      <name>:<lead>        -> worker @<name> under <lead> (boss, @boss, dev/@boss, dev/boss, or none)
      :<lead>              -> worker, auto-name, under <lead>
      :                    -> worker, auto-name, auto-pick sole live lead else unassigned
    """
    if not isinstance(spec, str) or not spec.strip():
        raise BusError("empty --bus spec: use lead[:name], <name>[:<lead>], or :<lead>")
    raw = spec.strip()
    if raw == "lead":
        return {"role": "orchestrator", "name": None, "lead": None}
    if ":" in raw:
        left, right = raw.split(":", 1)
        left = left.strip()
        right = right.strip()
        if left == "lead":
            if not right:
                return {"role": "orchestrator", "name": None, "lead": None}
            name = check_node_name(right.lstrip(NODE_PREFIX))
            return {"role": "orchestrator", "name": name, "lead": None}
        name = check_node_name(left.lstrip(NODE_PREFIX)) if left else None
        if not right:
            return {"role": "worker", "name": name, "lead": None}
        if right == "none":
            return {"role": "worker", "name": name, "lead": "none"}
        if "/" in right:
            dev, lpart = right.split("/", 1)
            check_device_id(dev)
            lname = check_node_name(lpart.lstrip(NODE_PREFIX))
            return {"role": "worker", "name": name, "lead": f"{dev}/@{lname}"}
        lname = check_node_name(right.lstrip(NODE_PREFIX))
        return {"role": "worker", "name": name, "lead": lname}
    name = check_node_name(raw.lstrip(NODE_PREFIX))
    return {"role": "worker", "name": name, "lead": None}


def _claim_meta_once(bus: Bus, key: str, value: str) -> bool:
    """Atomically claim `meta[key]` if unset; return True iff this caller inserted it."""
    with bus.tx():
        cur = bus.db.execute("INSERT OR IGNORE INTO meta (key, value) VALUES (?, ?)", (key, value))
        return cur.rowcount == 1


def auto_join_already_handled(bus: Bus, kind: str, native: str, token: str | None = None) -> bool:
    """Fast read check: True if this session or launch token has already been handled.

    When the session itself was already handled in an earlier launch, also consumes any fresh launch
    token so child processes cannot claim it.
    """
    tok = (os.environ.get(AUTO_JOIN_TOKEN_ENV, "") if token is None else token).strip()
    if tok and bus.meta_get(f"auto_join_token:{tok}") is not None:
        return True
    if bus.meta_get(f"auto_joined:{kind}:{native}") is not None:
        if tok:
            _claim_meta_once(bus, f"auto_join_token:{tok}", f"reused:{kind}:{native}")
        return True
    return False


def auto_join_from_env(bus: Bus, ident: dict, spec: str | None = None, deliver=None,
                       auto_rename: bool = True, token: str | None = None) -> dict | None:
    """Idempotently auto-join a session from `AGENT_BUS_AUTO_JOIN` (at most once per `(kind, native_id)`)."""
    raw = (os.environ.get(AUTO_JOIN_ENV, "") if spec is None else spec).strip()
    if not raw:
        return None
    kind = ident.get("kind")
    native = ident.get("native_id")
    if not kind or not native:
        return None
    # Launch token `<kind>:<unique>` prevents nested/child agents from claiming the parent wrapper's --bus.
    tok = (os.environ.get(AUTO_JOIN_TOKEN_ENV, "") if token is None else token).strip()
    tok_key = None
    if tok:
        if ":" in tok:
            t_kind, t_id = tok.split(":", 1)
            if t_kind and t_kind != kind:
                return None
            if t_id:
                tok_key = f"auto_join_token:{tok}"
        else:
            tok_key = f"auto_join_token:{tok}"
    meta_key = f"auto_joined:{kind}:{native}"
    if bus.meta_get(meta_key) is not None:
        # Relaunched session already handled previously: still consume any new launch token so children cannot steal it.
        if tok_key:
            _claim_meta_once(bus, tok_key, f"reused:{kind}:{native}")
        return None
    existing_self = bus.node_by_native(kind, native)
    if existing_self is not None:
        # Mark handled so a later `bus leave` is never undone by stale AGENT_BUS_AUTO_JOIN.
        bus.meta_set(meta_key, existing_self["name"])
        if tok_key:
            _claim_meta_once(bus, tok_key, existing_self["name"])
        return None
    # Atomically claim the launch token (and session auto_joined marker) before registration so two concurrent
    # same-kind sessions cannot both register under one `--bus` launch.
    if tok_key and not _claim_meta_once(bus, tok_key, f"claiming:{kind}:{native}"):
        return None
    if not _claim_meta_once(bus, meta_key, "claiming"):
        return None
    try:
        parsed = parse_auto_join_spec(raw)
        # Only allow automatic takeover when the existing node is confirmed dead (`_alive is False` and, for agy,
        # no process holds its lock), and bind takeover to that exact `(kind, native_id)` inside `join()`'s tx.
        allow_takeover = False
        expect_takeover = None
        if parsed["name"]:
            taken = bus.node(parsed["name"])
            if taken is not None and _alive(bus, taken) is False:
                if taken["kind"] != "agy" or adapters.agy.process_running(taken["native_id"]) is None:
                    allow_takeover = True
                    expect_takeover = (taken["kind"], taken["native_id"])
        warning = None
        if parsed["role"] == "orchestrator":
            res = join(bus, ident, name=parsed["name"], role="orchestrator", take_over=allow_takeover,
                       deliver=deliver, _expect_takeover=expect_takeover)
        else:
            try:
                res = join(bus, ident, name=parsed["name"], lead=parsed["lead"], take_over=allow_takeover,
                           deliver=deliver, _expect_takeover=expect_takeover)
            except NeedLead as e:
                if bus.node_by_native(kind, native) is not None:
                    return None
                warning = f"{e} (choices: {', '.join(e.options) or 'none'})"
                res = join(bus, ident, name=parsed["name"], lead="none", take_over=allow_takeover,
                           deliver=deliver, _expect_takeover=expect_takeover)
            except BusError as e:
                if bus.node_by_native(kind, native) is not None:
                    return None
                if parsed["lead"] and parsed["lead"] != "none" and _is_lead_resolution_error(e):
                    warning = str(e)
                    bus.log("auto_join_lead_fallback", kind=kind, native=native, lead=parsed["lead"], error=warning[:200])
                    res = join(bus, ident, name=parsed["name"], lead="none", take_over=allow_takeover,
                               deliver=deliver, _expect_takeover=expect_takeover)
                else:
                    raise
    except BusError as e:
        # Leave meta_key / tok_key claimed with failure marker so hooks/MCP do not retry forever or steal later.
        bus.meta_set(meta_key, f"failed:{e}"[:120])
        if tok_key:
            bus.meta_set(tok_key, f"failed:{e}"[:120])
        raise
    except Exception:
        # Release transient 'claiming' markers if no node was created so a later retry can succeed.
        try:
            if bus.node_by_native(kind, native) is None:
                with bus.tx():
                    bus.db.execute("DELETE FROM meta WHERE key = ? AND value LIKE 'claiming%'", (meta_key,))
                    if tok_key:
                        bus.db.execute("DELETE FROM meta WHERE key = ? AND value LIKE 'claiming%'", (tok_key,))
        except Exception:
            pass
        raise
    joined_name = res.get("name") or (res.get("address") or "").lstrip(NODE_PREFIX)
    if joined_name:
        bus.meta_set(meta_key, joined_name)
        if tok_key:
            bus.meta_set(tok_key, joined_name)
    renamed = False
    if auto_rename and joined_name and kind == "agy":
        try:
            renamed = adapters.agy.rename_native(bus, native, joined_name)
        except Exception:
            renamed = False
    out = dict(res)
    out["auto_renamed"] = renamed
    if warning:
        out["warning"] = warning
    return out


def lead(bus: Bus, ident: dict, name: str | None = None, label: str | None = None, take_over: bool = False,
         expose: str | None = None, deliver=None) -> dict:
    return join(bus, ident, name, role="orchestrator", label=label, take_over=take_over,
                expose=expose, deliver=deliver)


def set_expose(bus: Bus, actor: str, name: str | None, expose: str) -> dict:
    """Change a node's cross-device `expose` policy ('all', 'team', 'local', 'bot')."""
    from .policy import check_expose
    actor = caller(bus, actor)
    node = _target(bus, actor, name)
    _may_manage(actor, node)
    exp_val = check_expose(expose)
    with bus.tx():
        updated = bus.set_node(node["name"], expose=exp_val)
    bus.log("node_expose", node=node["name"], expose=exp_val, by=actor)
    return {"node": updated, "address": _addr(updated), "expose": updated["expose"]}


def whoami(bus: Bus, ident: dict) -> dict:
    node = bus.node_by_native(ident["kind"], ident["native_id"])
    return {"address": _addr(node) if node else (ident.get("raw") or [f"{ident['kind']}:{ident['native_id']}"])[0],
            "node": node, "kind": ident["kind"], "native_id": ident["native_id"], "session": ident.get("display"),
            "bus_dir": str(bus.root), "device": bus.settings.device_id}


def _node_view(bus: Bus, node: dict) -> dict:
    a = _addr(node)
    tasks = [t for t in bus.list_tasks(None, a) if t["state"] not in FINAL_TASK_STATES]
    return {**node, "address": a, "state": node_state(bus, node), "model": node_model(bus, node),
            "cwd": node_cwd(bus, node),
            "open_tasks": [{"id": t["id"], "state": t["state"], "title": t["title"],
                            "as": "worker" if a in (t["owner"], t["assignee"]) else "creator",
                            "updated_at": t["updated_at"]} for t in tasks]}


def list_nodes(bus: Bus) -> list[dict]:
    """Every node with its state now (this is the refresh) and its open tasks."""
    return [_node_view(bus, n) for n in bus.nodes()]


def show_node(bus: Bus, name: str) -> dict:
    name = name[1:] if name.startswith(NODE_PREFIX) else name
    node = bus.node(name)
    if node is None:
        raise BusError(f"no node @{name}: see `bus ls`")
    v = _node_view(bus, node)
    v["unread"] = bus.unread_count(v["address"])
    v["last_delivery_error"] = bus.last_delivery_error(v["address"])
    v["workers"] = [_addr(w) for w in bus.workers_of(name)] + _remote_workers(bus, name)
    v["active_tasks"] = [t for t in v["open_tasks"] if t["state"] in ACTIVE_TASK_STATES]
    return v


# ---------- change and remove nodes (DESIGN.md 11.8, plan phase B) ----------

def _bare(name: str) -> str:
    return name[1:] if name.startswith(NODE_PREFIX) else name


def _target(bus: Bus, actor: str, name: str | None) -> dict:
    """The node a command is about: NAME, or with no name the caller's own node."""
    if not name:
        if not is_node(actor):
            raise BusError("give a node name: this session did not join the bus (see `bus ls`)")
        name = actor
    node = bus.node(_bare(name))
    if node is None:
        raise BusError(f"no node @{_bare(name)}: see `bus ls`")
    return node


def _may_manage(actor: str, node: dict, lead_may: bool = True):
    """The node itself, its orchestrator (lead_may) or the user (user:*, a terminal) may change a node."""
    lead_a = _lead_addr(node.get("lead"))
    if actor.startswith("user:") or actor == _addr(node) or (lead_may and lead_a and actor == lead_a):
        return
    who = "the node itself, its orchestrator" if lead_may else "the node itself"
    raise BusError(f"{actor} may not change @{node['name']}: only {who} or the user (from a terminal)")


def _notify(bus: Bus, sender: str, to: str, text: str, out: list, lead_update: dict | None = None):
    if not to or to == sender:
        return
    if _is_remote_lead(to):
        if not bus.settings.cross_device:
            return
        from . import sync
        ttl = None if lead_update is None else max(bus.settings.message_ttl, bus.settings.keep_remote_sessions)
        row = sync.send_remote_message(bus, sender, to, text, cut=True, lead_update=lead_update, ttl_sec=ttl)
        out.append({"_remote": True, "recipient": to, "state": row["state"], "error": row["error"]})
        return
    out.append(queue_message(bus, sender, to, text, cut=True))


def _send_all(bus: Bus, notices: list, deliver) -> list[dict]:
    out = []
    for m in notices:
        if m.get("_remote"):
            out.append({"to": m["recipient"], "state": m["state"], "error": m["error"]})
        else:
            r = attempt(bus, m, deliver)
            out.append({"to": r["recipient"], "state": r["state"], "error": r["error"]})
    return out


def rename(bus: Bus, actor: str, name: str | None, new: str, deliver=None) -> dict:
    """New bus name. One transaction: the node, its workers' lead and the open rows that name it."""
    actor = caller(bus, actor)
    node = _target(bus, actor, name)
    _may_manage(actor, node)
    old, new = node["name"], check_node_name(_bare(new))
    if new == old:
        raise BusError(f"@{old} already has this name")
    notices = []
    with bus.tx():
        r = bus.rename_node(old, new)
        me = actor if actor != _addr(old) else _addr(new)
        if node["lead"]:
            old_ref = _worker_ref(bus, old, node["lead"])
            new_ref = _worker_ref(bus, new, node["lead"])
            _notify(bus, me, _lead_addr(node["lead"]), f"worker {old_ref} is now {new_ref}.", notices)
        for w in bus.workers_of(new):
            _notify(bus, me, _addr(w), f"your orchestrator @{old} is now @{new}.", notices)
        q_old, q_new = f"{bus.settings.device_id}/@{old}", f"{bus.settings.device_id}/@{new}"
        for rw in _remote_workers(bus, old, offline=True):
            _notify(bus, me, rw, f"your orchestrator {q_old} is now {q_new}.", notices,
                    lead_update={"expected": q_old, "new": q_new})
        if bus.settings.cross_device:
            bus.rewrite_remote_lead(q_old, q_new)
        if actor != _addr(old):
            _notify(bus, actor, _addr(new), f"you are now @{new} on agent-bus (was @{old}): pass me=\"@{new}\" "
                                            f"if a tool shows you as unknown.", notices)
    return {**r, "notices": _send_all(bus, notices, deliver)}


def move(bus: Bus, actor: str, worker: str | None, lead: str, deliver=None) -> dict:
    """Put a worker under another orchestrator, or make it unassigned (lead "none")."""
    actor = caller(bus, actor)
    node = _target(bus, actor, worker)
    _may_manage(actor, node)
    if node["role"] != "worker":
        raise BusError(f"@{node['name']} is an orchestrator: use `bus role` or `bus join --lead` to convert it")
    new_lead = _pick_lead(bus, node["name"], lead or "none", node)
    if new_lead == node["lead"]:
        raise BusError(f"@{node['name']} already has this lead")
    notices = []
    with bus.tx():
        new = bus.set_node(node["name"], lead=new_lead)
        notices += _convert(bus, node, new)
        if actor != _addr(node):
            _notify(bus, actor, _addr(node), f"you now work for {_lead_addr(new_lead)}." if new_lead else
                    "you are unassigned now: join a group with `bus join --lead <name>`.", notices)
    return {"node": bus.node(node["name"]), "notices": _send_all(bus, notices, deliver)}


def set_role(bus: Bus, actor: str, name: str, role: str, lead: str | None = None, deliver=None) -> dict:
    """The user converts another node (a session converts itself with `bus lead` or `bus join`)."""
    actor = caller(bus, actor)
    if not actor.startswith("user:"):
        raise BusError("only the user (from a terminal) converts another node; a session uses `bus lead` or `bus join`")
    node = _target(bus, actor, name)
    if role not in bus.NODE_ROLES:
        raise BusError(f"bad role {role!r}: orchestrator or worker")
    new_lead = _pick_lead(bus, node["name"], lead or "none", None) if role == "worker" else None
    notices = []
    with bus.tx():
        cols = {"role": role, "lead": new_lead}
        if role == "worker":
            cols["team_name"] = None
        new = bus.set_node(node["name"], **cols)
        notices += _convert(bus, node, new)
        _notify(bus, actor, _addr(node), f"you are now {'an orchestrator' if role == 'orchestrator' else 'a worker'}"
                + (f" of {_lead_addr(new_lead)}" if new_lead else "") + " on agent-bus.", notices)
    return {"node": bus.node(node["name"]), "notices": _send_all(bus, notices, deliver)}


def check_team_name(value: str | None) -> str | None:
    """Validate an optional custom team name (max 64 chars, no control chars; empty/None clears to default)."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise BusError(f"team name must be text, not {value!r}")
    s = value.strip()
    if not s:
        return None
    if len(s) > MAX_TEAM_NAME_CHARS:
        raise BusError(f"team name too long ({len(s)} > {MAX_TEAM_NAME_CHARS} chars)")
    if any(ord(c) < 32 or ord(c) == 127 for c in s):
        raise BusError("team name cannot contain control characters")
    return s


def set_team_name(bus: Bus, actor: str, lead: str | None = None, team_name: str | None = None) -> dict:
    """Set or clear a custom team display name on an orchestrator node (default: leader's @name).

    The user (user:*), the orchestrator itself, or a worker of that team may change it.
    """
    actor = caller(bus, actor)
    if lead:
        node = bus.node(_bare(lead))
        if node is None:
            raise BusError(f"no node @{_bare(lead)}: see `bus ls`")
    else:
        if not is_node(actor):
            raise BusError("give an orchestrator name: `bus team LEAD NAME` (or `--clear`)")
        me_node = bus.node(actor[1:])
        if me_node is None:
            raise BusError(f"no node {actor}: see `bus ls`")
        if me_node["role"] == "orchestrator":
            node = me_node
        elif me_node.get("lead"):
            if _is_remote_lead(me_node["lead"]):
                raise BusError(f"your orchestrator {me_node['lead']} is on a remote device: run `bus team` there")
            node = bus.node(me_node["lead"])
            if node is None:
                raise BusError(f"no orchestrator @{me_node['lead']}: see `bus ls`")
        else:
            raise BusError(f"{actor} is unassigned: join a group or give an orchestrator name")
    if node["role"] != "orchestrator":
        raise BusError(f"@{node['name']} is a {node['role']}, not an orchestrator")
    actor_node = bus.node(actor[1:]) if is_node(actor) else None
    if not (actor.startswith("user:") or actor == _addr(node)
            or (actor_node is not None and actor_node.get("lead") == node["name"])):
        raise BusError(f"{actor} may not name @{node['name']}'s team: only the orchestrator, its workers, or the user")
    cleaned = check_team_name(team_name)
    with bus.tx():
        updated = bus.set_node(node["name"], team_name=cleaned)
    bus.log("team_name", lead=node["name"], team_name=cleaned, by=actor)
    return {"lead": _addr(node), "team_name": updated["team_name"],
            "display": updated["team_name"] or _addr(node), "node": updated}


def _cancel_tx(bus: Bus, actor: str, task_id: int, note: str, pending: list) -> dict:
    """Cancel inside the caller's transaction; the owner's stop notice goes to pending (sent after the commit)."""
    t = bus.cancel_task(task_id, actor, note, admin=True)
    if t.get("global_id") and bus.settings.cross_device:
        from . import sync
        sync.enqueue_authoritative_sync(bus, t, extra_device=_hub_authority(bus))
    local_owner, remote_owner = _split_recipient(bus, t["owner"])
    if local_owner is not None:
        pending.append(queue_message(bus, actor, local_owner, f"task {task_id} cancelled by {actor}: {note}. "
                                                              f"Stop work on it.", task_id=task_id, cut=True))
    elif remote_owner is not None:
        from . import sync
        gid = bus.task_global_id(t)
        who_q = sync._qualify(actor, bus.settings.device_id)
        sync.enqueue_remote_message(bus, actor, remote_owner,
                                    f"task {gid} cancelled by {who_q}: {note}. Stop work on it.",
                                    task=gid, cut=True)
    return t


def _normalize_reassign_to(bus: Bus, to: str) -> tuple[str, bool]:
    """Normalize local or remote reassign target -> (stored_assignee, is_remote)."""
    if bus.settings.cross_device and "/" in (to or "").partition(":")[0]:
        dev, local = parse_address(to, allow_device=True)
        if dev is not None and dev != bus.settings.device_id:
            return f"{dev}/{local}", True
        to = local
    return canonical(bus, check_address(to)), False


def _reassign_tx(bus: Bus, actor: str, t: dict, to: str, pending: list, finals: list) -> dict:
    """Inside the caller's transaction. Queued: a new assignee, and its wake. Claimed or later: cancelled (its
    owner is told), and a copy for TO. The cancel and the copy commit together: a copy that cannot be made
    (a body over the limit) leaves the task as it was."""
    _, to_remote = _normalize_reassign_to(bus, to)
    if t["state"] == "queued":
        if to_remote:
            if not t.get("global_id"):
                gid = f"{bus.settings.device_id}/{t['id']}"
                t = bus.set_task_global_id(t["id"], gid, bus.settings.device_id)
            if bus.settings.cross_device and "/" not in (t.get("creator") or "").partition(":")[0]:
                from . import sync
                q_cr = sync._qualify(t["creator"], bus.settings.device_id)
                bus.db.execute("UPDATE tasks SET creator = ? WHERE id = ?", (q_cr, t["id"]))
                t = bus.task(t["id"])
        updated = bus.reassign_queued(t["id"], to)
        files.reassign_task_files(bus, t, to)
        if updated.get("global_id") and bus.settings.cross_device:
            from . import sync
            old_dev = None
            if t.get("assignee") and is_remote_address(t["assignee"], bus.settings.device_id):
                old_dev, _ = parse_address(t["assignee"], allow_device=True)
            sync.enqueue_authoritative_sync(bus, updated, extra_device=old_dev or _hub_authority(bus))
        ev = _start(bus, updated)
        if ev and ev[2]:
            pending.append(ev[2])
        return {"task": t["id"], "to": to, "how": "assignee changed"}
    _cancel_tx(bus, actor, t["id"], f"reassigned to {to} by {actor}", pending)
    finals.append(t["id"])
    creator_val = t["creator"]
    if (to_remote or t.get("global_id")) and bus.settings.cross_device:
        from . import sync
        creator_val = sync._qualify(creator_val, bus.settings.device_id)
    copy = bus.create_task(creator_val, to, t["title"], (t["body"] + "\n\n").lstrip() +
                           f"(Reassigned from task {t['id']}, which was {t['state']}.)", ())
    if (to_remote or t.get("global_id")) and bus.settings.cross_device:
        from . import sync
        copy_gid = f"{bus.settings.device_id}/{copy['id']}"
        copy = bus.set_task_global_id(copy["id"], copy_gid, bus.settings.device_id)
    files.reassign_task_files(bus, t, to, new_task_id=copy["id"])
    if (to_remote or t.get("global_id")) and bus.settings.cross_device:
        from . import sync
        sync.enqueue_authoritative_sync(bus, copy, extra_device=_hub_authority(bus))
    ev = _start(bus, copy)
    if ev and ev[2]:
        pending.append(ev[2])
    return {"task": t["id"], "to": to, "how": "cancelled; copy", "copy": copy["id"]}


def _after_commit(bus: Bus, pending: list, finals: list, deliver) -> list[dict]:
    """After the commit: deliver the queued notices and wakes, then wake the dependents of cancelled tasks."""
    sent = _send_all(bus, pending, deliver)
    for i in finals:
        after_final(bus, i, deliver)
    return sent


def reassign_task(bus: Bus, actor: str, task_id, to: str, force: bool = False, deliver=None) -> dict:
    """Give a task to another session. The creator, the worker's @lead, or the user may do it. A started task needs force."""
    actor = caller(bus, actor)
    to_norm, _ = _normalize_reassign_to(bus, to)
    t_ref, remote = _resolve_task_ref(bus, task_id)
    if remote:
        from . import sync
        if t_ref["state"] in FINAL_TASK_STATES:
            raise BusError(f"task {t_ref['global_id']} is already {t_ref['state']}")
        if t_ref["state"] != "queued" and not force:
            raise BusError(f"task {t_ref['global_id']} is {t_ref['state']}: add --force to reassign")
        with bus.tx():
            t_cur = bus.task(t_ref["id"])
            old_holders = {x for x in (t_cur.get("assignee"), t_cur.get("owner")) if x}
            for h in list(old_holders):
                old_holders.update(bus.actor_aliases(h))
            has_worker_att = (bus.meta_get(f"task_has_files:{t_cur['id']}") == "1") or any(
                (files.row(bus, fid) is None) or (not old_holders) or (files.row(bus, fid)["recipient"] in old_holders)
                for fid in bus.task_file_ids(t_cur["id"])
            )
            if has_worker_att:
                raise BusError(
                    f"cannot reassign remote task {t_cur['global_id']} with attachments: "
                    "cancel it and create a new task with files=[...]"
                )
            return sync.reassign_remote_task(bus, actor, t_cur["global_id"], to_norm, force=force)
    pending, finals = [], []
    with bus.tx():
        t = bus.task(t_ref["id"])
        if not _actor_may_manage_task(bus, actor, t, allow_lead=True, local_user_ok=True):
            raise BusError(f"only the creator ({t['creator']}), the worker's orchestrator, or the user can reassign task {t['id']}")
        if t["state"] in FINAL_TASK_STATES:
            raise BusError(f"task {t['id']} is already {t['state']}")
        if t["state"] != "queued" and not force:
            raise BusError(f"task {t['id']} is {t['state']}: add --force to cancel it (its worker is told) and "
                           f"give a copy to {to_norm}")
        r = _reassign_tx(bus, actor, t, to_norm, pending, finals)
    _after_commit(bus, pending, finals, deliver)
    return r


def remove(bus: Bus, actor: str, name: str | None = None, reassign_to: str | None = None, cancel: bool = False,
           force: bool = False, deliver=None) -> dict:
    """Remove a node (`bus rm`; `bus leave` with no name). Its open work blocks the removal, unless
    --reassign TO, --cancel or --force says what to do with it. Its workers become unassigned.
    One transaction: the task changes, the notices and the removal commit together or not at all."""
    actor = caller(bus, actor)
    if sum(map(bool, (reassign_to, cancel, force))) > 1:
        raise BusError("use one of --reassign, --cancel and --force")
    to = _normalize_reassign_to(bus, reassign_to)[0] if reassign_to else None
    done, pending, finals = [], [], []
    with bus.tx():
        node = _target(bus, actor, name)
        _may_manage(actor, node)
        a = _addr(node)
        if to == a:
            raise BusError("cannot reassign to the node that is removed")
        work = bus.open_tasks_naming(a, as_worker_only=True)
        if work and not (to or cancel or force):
            raise BusError(f"{a} has open tasks {[t['id'] for t in work]}: add --reassign TO (give them to another "
                           f"session), --cancel (cancel them) or --force (remove anyway; the sweep orphans its "
                           f"claimed tasks at lease end and tells their creators)")
        for t in work if (to or cancel) else []:
            if to:
                done.append(_reassign_tx(bus, actor, t, to, pending, finals))
            else:
                _cancel_tx(bus, actor, t["id"], f"its worker {a} was removed by {actor}", pending)
                finals.append(t["id"])
                done.append({"task": t["id"], "how": "cancelled"})
        if node["lead"] and actor != _lead_addr(node["lead"]):
            wref = _worker_ref(bus, node["name"], node["lead"])
            _notify(bus, actor, _lead_addr(node["lead"]), f"worker {wref} left the bus" +
                    ("." if actor == a else f" (removed by {actor})."), pending)
        for w in bus.workers_of(node["name"]):
            _notify(bus, actor, _addr(w), f"your orchestrator {a} left the bus: you are unassigned now.", pending)
        q_lead = f"{bus.settings.device_id}/{a}"
        for rw in _remote_workers(bus, node["name"], offline=True):
            _notify(bus, actor, rw, f"your orchestrator {q_lead} left the bus: "
                    f"you are unassigned now.", pending, lead_update={"expected": q_lead, "new": None})
        if bus.settings.cross_device:
            bus.rewrite_remote_lead(q_lead, None)
        bus.delete_node(node["name"], why=f"removed by {actor}")
    return {"removed": a, "tasks": done, "notices": _after_commit(bus, pending, finals, deliver)}


def end_group(bus: Bus, actor: str, name: str | None = None, cancel_open: bool = False, deliver=None) -> dict:
    """The orchestrator ends its group: its workers become unassigned and are told. Its open tasks stay,
    or are cancelled with cancel_open. One transaction."""
    actor = caller(bus, actor)
    pending, finals = [], []
    with bus.tx():
        node = _target(bus, actor, name)
        _may_manage(actor, node, lead_may=False)
        if node["role"] != "orchestrator":
            raise BusError(f"@{node['name']} is not an orchestrator")
        a = _addr(node)
        if cancel_open:
            for t in bus.open_tasks_naming(a):
                if t["creator"] == a:
                    _cancel_tx(bus, a, t["id"], f"group of {a} ended", pending)
                    finals.append(t["id"])
        workers = bus.workers_of(node["name"])
        for w in workers:
            bus.set_node(w["name"], lead=None)
            _notify(bus, a, _addr(w), f"the group of {a} ended: you are unassigned now.", pending)
        remote_ws = _remote_workers(bus, node["name"], offline=True)
        q_lead = f"{bus.settings.device_id}/{a}"
        for rw in remote_ws:
            _notify(bus, a, rw, f"the group of {q_lead} ended: you are unassigned now.", pending,
                    lead_update={"expected": q_lead, "new": None})
        if bus.settings.cross_device:
            bus.rewrite_remote_lead(q_lead, None)
    return {"ended": a, "workers": [_addr(w) for w in workers] + remote_ws, "cancelled": finals,
            "notices": _after_commit(bus, pending, finals, deliver)}


def gone_nodes(bus: Bus, alive=None) -> list[dict]:
    """Nodes to remove: gone longer than keep_gone_nodes (Codex: no bus call that long), with no open task
    that names them. alive(node) -> True / False / None."""
    alive = alive or (lambda n: _alive(bus, n))
    now, keep, out = bus.now(), bus.settings.keep_gone_nodes, []
    for n in bus.nodes():
        state = alive(n)
        since = n["gone_at"] if state is False else (n["seen_at"] or n["joined_at"]) if state is None else None
        if state is False and since is None:
            since = now  # first seen gone now
        if since is not None and now - since > keep and not bus.open_tasks_naming(_addr(n)):
            out.append(n)
    return out


def prune(bus: Bus, actor: str, apply: bool = False, deliver=None) -> dict:
    """Remove gone nodes with no open tasks. Dry run unless apply. Only the user (a terminal) runs it."""
    actor = caller(bus, actor)
    if not actor.startswith("user:"):
        raise BusError("only the user (from a terminal) prunes nodes")
    gone = gone_nodes(bus)
    removed = [remove(bus, actor, n["name"], deliver=deliver)["removed"] for n in gone] if apply else []
    return {"apply": apply, "gone": [_addr(n) for n in gone], "removed": removed}


# ---------- sessions that did not join, and `bus adopt` (DESIGN.md 11.11) ----------

def _live_word(state: bool | None) -> str:
    return {True: "live", False: "gone", None: "?"}[state]


def unjoined(bus: Bus) -> list[dict]:
    """Native addresses (claude:, codex:, agy:) that open tasks name and that are not nodes: the sessions of
    the old address system. Each with its state now, the open tasks it gave and those it works on."""
    from . import delivery
    rows = {}
    for t in bus.list_tasks(open_only=True):
        for role, addr in (("gives", t["creator"]), ("works", t["owner"] or t["assignee"])):
            if not addr or is_node(addr) or addr.startswith("user:") or not routable(addr):
                continue
            if canonical(bus, addr) != addr:  # a node now, under its native address
                continue
            r = rows.setdefault(addr, {"address": addr, "kind": split_address(addr)[0], "gives": [], "works": []})
            r[role].append({"id": t["id"], "state": t["state"], "title": t["title"], "creator": t["creator"],
                            "updated_at": t["updated_at"]})
    for r in rows.values():
        st = delivery.liveness(bus, r["address"])
        r["state"] = adapters.agy.NO_TOKEN if st is None and r["kind"] == "agy" else _live_word(st)
        r["model"] = native_model(bus, r["address"]) if r["state"] != "gone" else None
    return sorted(rows.values(), key=lambda r: (not r["gives"], r["address"]))


def _slug(text: str) -> str:
    return re.sub(r"[^a-z0-9_-]+", "-", text.lower()).strip("-_")[:28].rstrip("-_")


def adopt_plan(bus: Bus, names: dict | None = None) -> dict:
    """What `bus adopt` would do. A session that gave open tasks to other sessions becomes an orchestrator.
    A session that only works on tasks becomes a worker of the creator of its newest open task (no lead when
    that creator is the user or cannot be adopted). names: {native address: bus name}."""
    names = {k: _bare(v) for k, v in (names or {}).items()}
    for v in names.values():
        check_node_name(v)
    plan, skipped, used = [], [], {n["name"] for n in bus.nodes()}
    for r in unjoined(bus):
        kind, target = split_address(r["address"])
        if r["state"] == "gone":
            skipped.append({"address": r["address"], "why": "its session is gone"})
            continue
        if r["state"] == adapters.agy.NO_TOKEN:
            skipped.append({"address": r["address"], "why": "no agy token: run `bus join` in that conversation"})
            continue
        native = adapters.get(kind).native_of(bus, target)
        if not native:
            skipped.append({"address": r["address"], "why": f"no live {kind} session with this name"})
            continue
        if bus.node_by_native(kind, native):
            skipped.append({"address": r["address"], "why": "this session is already a node"})
            continue
        cwd = adapters.get(kind).cwd_native(bus, native)
        base = _slug(target if kind == "claude" else f"{kind}-{target[:8]}") or kind
        name = names.get(r["address"])
        if not name:
            name = next(n for n in (base if i == 1 else f"{base}-{i}" for i in range(1, 1000))
                        if n not in used and n not in RESERVED_NODE_NAMES and NODE_RE.fullmatch(n))
        if name in used:
            raise BusError(f"bus name @{name} is taken: give another with --name {r['address']}=NAME")
        used.add(name)
        plan.append({"address": r["address"], "name": name, "kind": kind, "native_id": native, "cwd": cwd,
                     "role": "orchestrator" if r["gives"] else "worker", "lead": None, "row": r})
    by_addr = {p["address"]: p for p in plan}
    for p in plan:
        if p["role"] == "worker" and p["row"]["works"]:
            creator = max(p["row"]["works"], key=lambda t: t["updated_at"])["creator"]
            lead = by_addr.get(creator)
            if lead:
                p["lead"] = lead["name"]
            elif is_node(creator) and bus.node(creator[1:]) and bus.node(creator[1:])["role"] == "orchestrator":
                p["lead"] = creator[1:]
        p["tasks"] = [t["id"] for t in p["row"]["gives"] + p["row"]["works"]]
        del p["row"]
    return {"plan": sorted(plan, key=lambda p: p["role"] != "orchestrator"), "skipped": skipped}


def adopt(bus: Bus, actor: str, apply: bool = False, names: dict | None = None, force: bool = False,
          deliver=None) -> dict:
    """Make nodes of the sessions that did not join (adopt_plan). Only the user (a terminal) runs it. Dry run
    unless apply. Refused while an MCP server runs old code (it cannot send to an @name), unless force."""
    actor = caller(bus, actor)
    if not actor.startswith("user:"):
        raise BusError("only the user (from a terminal) runs `bus adopt`")
    r = adopt_plan(bus, names)
    old = servers.old_servers()
    r["old_servers"] = old
    r["apply"] = apply
    if not apply or not r["plan"]:
        r["adopted"] = []
        return r
    if old and not force:
        raise BusError(f"{len(old)} agent-bus MCP server(s) run old code and cannot send to an @name: "
                       f"{'; '.join(s['session'] for s in old)}. First {servers.RECONNECT}. Or add --force")
    if old is None and not force:
        raise BusError("this system cannot list the MCP servers: reconnect every session that uses agent-bus, "
                       "then add --force")
    adopted = []
    for p in r["plan"]:
        ident = {"kind": p["kind"], "native_id": p["native_id"], "cwd": p["cwd"], "raw": [p["address"]],
                 "display": p["address"]}
        if p["role"] == "orchestrator":
            lead(bus, ident, p["name"], deliver=deliver)
            what = "an orchestrator"
        else:
            join(bus, ident, p["name"], lead=p["lead"] or "none", deliver=deliver)
            what = f"a worker of @{p['lead']}" if p["lead"] else "an unassigned worker"
        m = queue_message(bus, "bus", _addr(p["name"]),
                          f"agent-bus: you were adopted into the node system as @{p['name']}, {what} (by {actor}). "
                          f"Your open tasks {p['tasks']} keep their ids and now name @{p['name']}. Pass "
                          f"me=\"@{p['name']}\" if a tool shows you as unknown. `bus whoami` and `bus ls` show "
                          f"the group.", cut=True)
        attempt(bus, m, deliver)
        adopted.append(_addr(p["name"]))
    r["adopted"] = adopted
    return r


# ---------- post-reboot recovery (DESIGN.md 13.4) ----------

AGY_CAPTURE_PROMPT = "Run `bus agy-capture` so agent-bus can reach this session, then wait."


def resume_command(node: dict) -> str:
    """Copy-pasteable command to resume a missing node's session (DESIGN.md 13.4)."""
    import shlex
    kind, nid, cwd = node["kind"], node["native_id"], node.get("cwd")
    if kind == "claude":
        cmd = shlex.join(["claude", "--resume", nid])
    elif kind == "codex":
        cmd = shlex.join(["codex", "resume", nid])
    elif kind == "agy":
        cmd = shlex.join(["agy", "--resume", nid, "-i", AGY_CAPTURE_PROMPT])
    else:
        cmd = f"{kind} {nid}"
    return f"cd {shlex.quote(cwd)} && {cmd}" if cwd else cmd


_MUX_EXE_RE = re.compile(
    r"(?:^|[/\\])(?:herdr(?:-[^/\s\\]+)?(?:\.exe)?|tmux(?:\.exe)?)(?:\s|$|:)",
    re.IGNORECASE,
)
_NON_MUX_RUNNERS = frozenset({
    "sh", "bash", "zsh", "fish", "dash", "ksh", "csh", "tcsh",
    "python", "python3", "node", "ruby", "perl", "env", "sudo", "ssh",
    "uv", "uvx", "npx", "bun", "deno", "mise", "asdf", "direnv",
    "timeout", "gtimeout", "caffeinate", "nohup", "nice", "ionice", "setsid",
    "claude", "codex", "agy",
})
_VERSIONED_RUNNER_RE = re.compile(r"^(?:python|ruby|perl|node|php|lua|bash|zsh)\d*(?:\.\d+)*$")


def _mux_boundary_kind(cmdline: str, pid: int | None = None) -> str | None:
    """Return `'herdr'`, `'tmux'`, or None when `cmdline` is a multiplexer executable (handles spaces, quotes, `tmux: server`)."""
    if not isinstance(cmdline, str):
        return None
    s = cmdline.strip()
    if not s:
        return None

    def _kind_from_base(b: str) -> str | None:
        if b in ("herdr", "herdr.exe") or b.startswith("herdr-"):
            return "herdr"
        if b in ("tmux", "tmux.exe"):
            return "tmux"
        return None

    from .servers import _split_args
    toks = _split_args(s)
    if toks:
        qbase = toks[0].replace("\\", "/").rsplit("/", 1)[-1].split(":", 1)[0].lower()
        k = _kind_from_base(qbase)
        if k:
            return k
        if qbase in _NON_MUX_RUNNERS or _VERSIONED_RUNNER_RE.match(qbase):
            return None
    # Split off arguments that start with `-`, `/`, `\`, `./`, or `../`.
    exe_part = re.split(r"\s+(?=\.{0,2}[/\\]|-)", s, maxsplit=1)[0]
    first = exe_part.split(None, 1)[0]
    base = first.replace("\\", "/").rsplit("/", 1)[-1].split(":", 1)[0].lower()
    k = _kind_from_base(base)
    if k:
        return k
    if base in _NON_MUX_RUNNERS or _VERSIONED_RUNNER_RE.match(base):
        return None
    # Paths containing spaces (e.g. `/Users/Some Body/bin/herdr server`) start with `/`, `./`, `../`, or `C:\`.
    if exe_part.startswith(("/", "./", "../")) or (len(exe_part) >= 3 and exe_part[1] == ":" and exe_part[2] in ("/", "\\")):
        m = _MUX_EXE_RE.search(exe_part)
        if not m:
            return None
        # Disambiguate relative args (e.g. `/opt/bin/launch projects/herdr`) using exact kernel argv when available.
        if pid and pid > 1:
            argv = delivery._read_proc_argv(pid)
            if argv and argv[0] and argv[0].startswith(first):
                abase = argv[0].replace("\\", "/").rsplit("/", 1)[-1].split(":", 1)[0].lower()
                return _kind_from_base(abase)
        return "tmux" if "tmux" in m.group(0).lower() else "herdr"
    return None


def _is_mux_boundary(cmdline: str, pid: int | None = None) -> bool:
    """True when `cmdline` is a tmux or Herdr multiplexer executable (handles spaces, quotes, and `tmux: server`)."""
    return _mux_boundary_kind(cmdline, pid=pid) is not None


def _propagate_pane_slots(pane_slot: dict[int, str], procs=None,
                          stop_at_mux: bool = False,
                          blocked_kinds_out: dict[int, str] | None = None) -> tuple[dict[int, str], set[int]] | dict[int, str]:
    """Propagate root pane PID -> term_slot mappings down to descendant processes.

    When `stop_at_mux=True`, stops walking past any unresolved tmux/Herdr multiplexer process so a
    timed-out or unreachable inner multiplexer never inherits an outer multiplexer's slot; returns
    `(resolved, mux_blocked)` where `mux_blocked` lists PIDs beneath an unresolved multiplexer.
    """
    procs = oslayer.process_list() if procs is None else procs
    if not procs:
        return (dict(pane_slot), set()) if stop_at_mux else dict(pane_slot)
    ppid_of = {pid: ppid for pid, ppid, _, _ in procs}
    cmd_of = {pid: cmd for pid, _, _, cmd in procs}
    resolved = dict(pane_slot)
    blocked: set[int] = set()
    boundary_cache: dict[int, str | None] = {}
    for pid in ppid_of:
        if pid in pane_slot:
            continue
        cur, seen = pid, set()
        while cur and cur > 1 and cur not in seen:
            if stop_at_mux and cur != pid:
                if cur not in boundary_cache:
                    boundary_cache[cur] = _mux_boundary_kind(cmd_of.get(cur, ""), pid=cur)
                bkind = boundary_cache[cur]
                if bkind is not None:
                    blocked.add(pid)
                    if blocked_kinds_out is not None:
                        blocked_kinds_out[pid] = bkind
                    break
            if cur in pane_slot:
                resolved[pid] = pane_slot[cur]
                break
            seen.add(cur)
            cur = ppid_of.get(cur, 0)
    return (resolved, blocked) if stop_at_mux else resolved


def _tmux_root_slots(run_tmux=None, failed_out: list[str] | None = None) -> dict[int, list[str]]:
    """Map live (non-dead) tmux root pane PIDs to all `tmux:<session>:<window>.<pane>` aliases."""
    import subprocess
    try:
        if run_tmux is not None:
            raw = run_tmux()
        else:
            tmux_bin = oslayer.which("tmux") or "tmux"
            r = subprocess.run(
                [tmux_bin, "-u", "list-panes", "-a", "-F",
                 "#{pane_dead} #{pane_pid} #{session_name}:#{window_index}.#{pane_index}"],
                capture_output=True, encoding="utf-8", errors="replace", timeout=2,
            )
            if r.returncode != 0:
                if failed_out is not None:
                    detail = (r.stderr or "").strip() or f"exit {r.returncode}"
                    failed_out.append(detail)
                raw = ""
            else:
                raw = r.stdout
    except (OSError, subprocess.SubprocessError) as exc:
        if failed_out is not None:
            failed_out.append(str(exc) or type(exc).__name__)
        return {}
    pane_slots: dict[int, list[str]] = {}
    for line in (raw or "").splitlines():
        parts3 = line.split(None, 2)
        if len(parts3) == 3 and parts3[0] in ("0", "1") and parts3[1].isdigit() and parts3[2].strip():
            if parts3[0] == "1":
                continue  # remain-on-exit dead pane: PID may be reused by an unrelated process
            pid, body = int(parts3[1]), parts3[2].strip()
        else:
            parts2 = line.split(None, 1)
            if len(parts2) == 2 and parts2[0].isdigit() and parts2[1].strip():
                pid, body = int(parts2[0]), parts2[1].strip()
            else:
                continue
        slot = f"tmux:{body}"
        aliases = pane_slots.setdefault(pid, [])
        if slot not in aliases:
            aliases.append(slot)
    return pane_slots


def _tmux_pane_map(procs=None, run_tmux=None) -> dict[int, str]:
    """Map live process PIDs to `tmux:<session>:<window_index>.<pane_index>` via ancestor pane PIDs."""
    roots = {pid: slots[0] for pid, slots in _tmux_root_slots(run_tmux=run_tmux).items() if slots}
    return _propagate_pane_slots(roots, procs=procs)


def _remember_herdr_socket(bus: Bus, term_slot: str, socket_path: str) -> None:
    """Persist custom Herdr socket path keyed by server_id (LRU, capped at 32) so `bus recover` discovers it."""
    import json
    parts = term_slot.split(":", 2)
    if len(parts) < 3 or parts[0] != "herdr" or not parts[1]:
        return
    server_id = parts[1]
    raw = bus.meta_get("herdr_sockets")
    try:
        saved = json.loads(raw) if raw else {}
    except (TypeError, ValueError):
        saved = {}
    if not isinstance(saved, dict):
        saved = {}
    # Move to newest end (insertion order = LRU recency); keep temporarily absent paths (e.g. rebooting servers).
    saved.pop(server_id, None)
    for k, v in list(saved.items()):
        if not isinstance(v, str) or not v.strip():
            saved.pop(k, None)
    saved[server_id] = str(socket_path)
    if len(saved) > 32:
        for k in list(saved.keys())[:-32]:
            saved.pop(k, None)
    bus.meta_set("herdr_sockets", json.dumps(saved))


def _saved_herdr_sockets(bus: Bus) -> list[Path]:
    """Return previously recorded custom Herdr socket paths from `bus` metadata."""
    import json
    raw = bus.meta_get("herdr_sockets")
    if not raw:
        return []
    try:
        saved = json.loads(raw)
    except (TypeError, ValueError):
        return []
    if not isinstance(saved, dict):
        return []
    return [Path(v) for v in saved.values() if isinstance(v, str) and v.strip()]


def _herdr_socket_candidates(herdr_dir: Path | None = None, env=None,
                             extra_sockets: list[Path] | None = None,
                             *, win_acl_fn=None, deadline: float | None = None,
                             incomplete_out: list[str] | None = None) -> list[Path]:
    """Candidate local Herdr sockets/markers owned by the current user (POSIX AF_UNIX or Windows marker)."""
    import os
    import time
    if not hasattr(os, "getuid") and os.name != "nt" and win_acl_fn is None:
        return []
    env = os.environ if env is None else env
    dirs: list[Path] = []
    env_override = (env.get("AGENT_BUS_HERDR_DIR") or "").strip() if herdr_dir is None else ""
    if herdr_dir is not None:
        dirs.append(Path(herdr_dir))
    elif env_override:
        dirs.append(Path(env_override))
    else:
        xdg = (env.get("XDG_CONFIG_HOME") or "").strip()
        if xdg:
            dirs.append(Path(xdg) / "herdr")
        appdata = (env.get("APPDATA") or "").strip()
        if appdata and (os.name == "nt" or win_acl_fn is not None):
            dirs.append(Path(appdata) / "herdr")
        dirs.append(oslayer.user_home() / ".config" / "herdr")
    raw: list[Path] = []
    allow_env_sock = (herdr_dir is None and not env_override) or (env is not os.environ)
    env_sock = (env.get("HERDR_SOCKET_PATH") or "").strip() if allow_env_sock else ""
    if env_sock:
        raw.append(Path(env_sock))
    if extra_sockets:
        raw.extend(Path(p) for p in extra_sockets)
    for d in dirs:
        raw.append(d / "herdr.sock")
        sess_dir = d / "sessions"
        try:
            if sess_dir.is_dir():
                for child in sorted(sess_dir.iterdir()):
                    raw.append(child / "herdr.sock")
        except OSError:
            pass
    # Deduplicate by canonical path BEFORE running Windows ACL checks so one marker is verified at most once.
    win_mode = os.name == "nt" or win_acl_fn is not None
    deduped: list[Path] = []
    seen: set[str] = set()
    for p in raw:
        p_str = str(p)
        try:
            if win_mode and os.path.islink(p_str):
                continue
            os.lstat(p_str) if win_mode else os.stat(p_str)
        except OSError:
            continue
        real = delivery._canonical_herdr_socket(p_str) or os.path.realpath(p_str)
        if real not in seen:
            seen.add(real)
            deduped.append(p)
    out: list[Path] = []
    for p in deduped:
        rem = 1.0 if deadline is None else (deadline - time.monotonic())
        if rem <= 0:
            if incomplete_out is not None:
                incomplete_out.append(str(p))
            continue
        st = delivery._herdr_owned_socket(
            p, win_acl_fn=win_acl_fn, timeout=min(1.0, rem), return_status=True,
        )
        if st == "ok":
            out.append(p)
        elif st == "timeout" and incomplete_out is not None:
            incomplete_out.append(str(p))
    return out


def _query_one_herdr_socket(sock_path: Path, per_sock: float, total_deadline: float,
                            return_incomplete: bool = False):
    """Query one Herdr socket for all pane root/foreground PIDs within its own capped deadline."""
    import time
    now = time.monotonic()
    if now >= total_deadline:
        return ({}, True) if return_incomplete else {}
    sock_deadline = min(total_deadline, now + per_sock)
    snap_res = delivery.herdr_socket_rpc(
        sock_path, "session.snapshot", {}, timeout=min(0.6, sock_deadline - now),
        return_error=True, owned_checked=True,
    )
    if isinstance(snap_res, dict) and snap_res.get("_not_running"):
        # Dead/stale socket file left by a stopped Herdr server (ECONNREFUSED/ENOENT): not an incomplete scan.
        return ({}, False) if return_incomplete else {}
    snap = snap_res.get("snapshot") if isinstance(snap_res, dict) else None
    panes = snap.get("panes") if isinstance(snap, dict) else None
    if not isinstance(panes, list):
        return ({}, True) if return_incomplete else {}
    # Healthy server responded to snapshot: scale its deadline gently with pane count (still capped by total_deadline).
    sock_deadline = min(total_deadline, max(sock_deadline, time.monotonic() + min(total_deadline - now, 0.1 * len(panes) + 0.6)))
    out: dict[int, str] = {}
    incomplete = False
    for p in panes:
        if not isinstance(p, dict):
            incomplete = True
            continue
        pane_id = p.get("pane_id")
        if not delivery._clean_slot(pane_id):
            incomplete = True
            continue
        rem = sock_deadline - time.monotonic()
        if rem <= 0:
            incomplete = True
            break
        pi_res = delivery.herdr_socket_rpc(sock_path, "pane.process_info", {"pane_id": pane_id},
                                           timeout=min(0.4, rem), owned_checked=True)
        info = pi_res.get("process_info") if isinstance(pi_res, dict) else None
        if not isinstance(info, dict):
            incomplete = True
            continue
        ret_pane = delivery._clean_slot(info.get("pane_id"))
        actual_pane = ret_pane if (ret_pane and not any(c.isspace() for c in ret_pane)) else pane_id
        slot = delivery.format_herdr_slot(actual_pane, socket_path=str(sock_path))
        if not slot:
            incomplete = True
            continue
        pids = delivery._herdr_info_pids(info)
        bad_shell = info.get("shell_pid") is not None and delivery._valid_pid(info.get("shell_pid")) is None
        bad_fg = info.get("foreground_processes") is not None and not isinstance(info.get("foreground_processes"), list)
        if not pids or bad_shell or bad_fg:
            incomplete = True
        for pid in pids:
            out[pid] = slot
    return (out, incomplete) if return_incomplete else out


def _herdr_root_slots(query_herdr=None, herdr_dir: Path | None = None, env=None,
                      per_socket_timeout: float = 1.0, total_timeout: float = 3.0,
                      extra_sockets: list[Path] | None = None,
                      incomplete_out: list[str] | None = None,
                      sockets_out: dict[str, str] | None = None) -> dict[int, str]:
    """Map Herdr pane shell/foreground PIDs to `herdr:<server_id>:<pane_id>` (without descendant propagation)."""
    from concurrent.futures import ThreadPoolExecutor
    import os
    import time
    pane_slot: dict[int, str] = {}
    if query_herdr is not None:
        try:
            entries = query_herdr() or ()
        except Exception:
            return {}
        for pid, slot in entries:
            cleaned = delivery._clean_slot(slot)
            vpid = delivery._valid_pid(pid)
            if vpid is not None and cleaned and cleaned.startswith("herdr:"):
                pane_slot[vpid] = cleaned
        return pane_slot

    total_deadline = time.monotonic() + max(0.1, float(total_timeout))
    per_sock = max(0.05, float(per_socket_timeout))
    cands = _herdr_socket_candidates(
        herdr_dir=herdr_dir, env=env, extra_sockets=extra_sockets,
        deadline=total_deadline, incomplete_out=incomplete_out,
    )
    if not cands:
        return {}

    def _record_sock(sp: Path, res: dict[int, str]) -> None:
        if sockets_out is not None and res:
            sid = delivery.herdr_server_id(str(sp))
            if sid:
                sockets_out[sid] = os.path.abspath(sp)

    if len(cands) == 1:
        res, inc = _query_one_herdr_socket(cands[0], per_sock, total_deadline, return_incomplete=True)
        _record_sock(cands[0], res)
        if inc and incomplete_out is not None:
            incomplete_out.append(str(cands[0]))
        return res
    with ThreadPoolExecutor(max_workers=min(len(cands), 8)) as pool:
        futs = [(sp, pool.submit(_query_one_herdr_socket, sp, per_sock, total_deadline, True)) for sp in cands]
        for sp, fut in futs:
            try:
                res, inc = fut.result()
                pane_slot.update(res)
                _record_sock(sp, res)
                if inc and incomplete_out is not None:
                    incomplete_out.append(str(sp))
            except Exception:
                if incomplete_out is not None:
                    incomplete_out.append(str(sp))
                continue
    return pane_slot


def _herdr_pane_map(procs=None, query_herdr=None, herdr_dir: Path | None = None, env=None,
                    per_socket_timeout: float = 1.0, total_timeout: float = 3.0) -> dict[int, str]:
    """Map live process PIDs to `herdr:<server_id>:<pane_id>` via Herdr's local Unix socket API."""
    roots = _herdr_root_slots(query_herdr=query_herdr, herdr_dir=herdr_dir, env=env,
                              per_socket_timeout=per_socket_timeout, total_timeout=total_timeout)
    return _propagate_pane_slots(roots, procs=procs)


def _hover_slot_map(hover_dir: Path | None = None) -> dict[tuple[str, str], dict]:
    """Optional read-only hint from ~/.agent-hover/state/*.json: {(kind, native_id): {'term_slot', 'cwd'}}."""
    import json
    state_dir = (hover_dir or (oslayer.user_home() / ".agent-hover")) / "state"
    if not state_dir.is_dir():
        return {}
    out: dict[tuple[str, str], dict] = {}
    for path in sorted(state_dir.glob("*.json")):
        try:
            rec = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if not isinstance(rec, dict) or rec.get("state") == "ended":
            continue
        kind, sid, iterm = rec.get("agent"), rec.get("agent_session"), rec.get("iterm")
        if kind in ("claude", "codex", "agy") and isinstance(sid, str) and sid and isinstance(iterm, str) and iterm:
            uid = iterm.split(":", 1)[1] if ":" in iterm else iterm
            out[(kind, sid)] = {"term_slot": f"iterm:{uid.strip()}", "cwd": rec.get("cwd") or None}
    return out


def _mux_slot_map(procs=None, herdr_dir: Path | None = None, run_tmux=None, query_herdr=None,
                  return_blocked: bool = False, extra_herdr_sockets: list[Path] | None = None,
                  herdr_incomplete: list[str] | None = None,
                  herdr_sockets_out: dict[str, str] | None = None,
                  tmux_failed_out: list[str] | None = None,
                  blocked_kinds_out: dict[int, str] | None = None):
    """Merge tmux and herdr root pane PIDs before propagation so the nearest ancestor multiplexer wins.

    Stops walking past any unresolved inner tmux/Herdr process so a failed inner scan never assigns an
    outer multiplexer's slot. Preserves all aliases for linked/grouped tmux windows when `return_blocked="aliases"`.
    """
    tmux_roots = _tmux_root_slots(run_tmux=run_tmux, failed_out=tmux_failed_out) if tmux_failed_out is not None else _tmux_root_slots(run_tmux=run_tmux)
    herdr_roots = _herdr_root_slots(query_herdr=query_herdr, herdr_dir=herdr_dir,
                                    extra_sockets=extra_herdr_sockets, incomplete_out=herdr_incomplete,
                                    sockets_out=herdr_sockets_out)
    mux_aliases: dict[int, list[str]] = {pid: list(slots) for pid, slots in tmux_roots.items() if slots}
    for pid, slot in herdr_roots.items():
        mux_aliases[pid] = [slot]
    resolved_aliases, blocked = _propagate_pane_slots(
        mux_aliases, procs=procs, stop_at_mux=True, blocked_kinds_out=blocked_kinds_out
    )
    if return_blocked == "aliases":
        return resolved_aliases, blocked
    resolved = {pid: slots[0] for pid, slots in resolved_aliases.items() if slots}
    return (resolved, blocked) if return_blocked else resolved


def discover_live_sessions(bus: Bus, procs=None, files_of=None, hover_dir: Path | None = None,
                           herdr_dir: Path | None = None,
                           warnings_out: list[str] | None = None,
                           herdr_sockets_out: dict[str, str] | None = None) -> list[dict]:
    """Read-only inventory of live local sessions across Claude, Codex, and agy (DESIGN.md 13.4)."""
    procs = oslayer.process_list() if procs is None else procs
    procs_unknown = procs is None
    cmd_by_pid = {p: cmd for p, _ppid, _age, cmd in (procs or ())}
    herdr_incomplete: list[str] = []
    tmux_failed: list[str] = []
    blocked_kinds: dict[int, str] = {}
    mux_aliases, mux_blocked = _mux_slot_map(
        procs=procs, herdr_dir=herdr_dir, return_blocked="aliases",
        extra_herdr_sockets=_saved_herdr_sockets(bus), herdr_incomplete=herdr_incomplete,
        herdr_sockets_out=herdr_sockets_out, tmux_failed_out=tmux_failed,
        blocked_kinds_out=blocked_kinds,
    )
    if herdr_incomplete and warnings_out is not None:
        warnings_out.append(
            f"herdr scan incomplete for {len(herdr_incomplete)} socket(s): {', '.join(herdr_incomplete)}"
        )
    if tmux_failed and any(k == "tmux" for k in blocked_kinds.values()) and warnings_out is not None:
        warnings_out.append(f"tmux scan failed ({tmux_failed[0]})")
    hover_slots = _hover_slot_map(hover_dir=hover_dir)
    found: dict[tuple[str, str], dict] = {}

    def slot_fields(kind: str, native_id: str, pid: int | None, shared_server: bool = False,
                    confirmed_shared: bool = False) -> dict:
        if confirmed_shared:
            return {"term_slot": None, "clear_term_slot": True}  # confirmed shared process: clear any stale anchor
        if shared_server:
            return {"term_slot": None}  # unverified server state: omit slot without clearing stored anchor
        if pid and pid in mux_aliases:
            aliases = mux_aliases[pid]
            out = {"term_slot": aliases[0]}
            if len(aliases) > 1:
                out["term_slots"] = list(aliases)
            return out
        if pid and pid in mux_blocked:
            return {"term_slot": None}  # inside an unresolved tmux/Herdr server: skip shared outer iTerm tab
        if pid and (procs_unknown or pid not in cmd_by_pid):
            return {"term_slot": None}  # cannot classify multiplexer ancestry when process_list failed or PID started after snapshot
        h = hover_slots.get((kind, native_id))
        return {"term_slot": h["term_slot"] if h else None}

    for e in adapters.claude.find_entries(lambda x: bool(x.get("sessionId") and x.get("messagingSocketPath"))):
        sid, pid = e["sessionId"], e.get("pid")
        sf = slot_fields("claude", sid, pid)
        prev = found.get(("claude", sid))
        if prev is not None:
            if prev.get("term_slot") != sf.get("term_slot") or prev.get("term_slots") != sf.get("term_slots"):
                prev["term_slot"] = None
                prev.pop("term_slots", None)
            continue
        found[("claude", sid)] = {
            "kind": "claude", "native_id": sid, "cwd": e.get("cwd"), "pid": pid,
            "name": e.get("name"), "state": e.get("status") or "live",
            "has_token": True, **sf,
        }

    # Collect live agy conversations. Identify shared `agy server` / `agy --hub` PIDs by command line
    # (even with 1 chat) OR by holding >1 active presence lock in `running_conversations` (not stale `.env` files).
    agy_raw: dict[str, tuple[int | None, bool, str | None]] = {}
    agy_dir = bus.root / "agy"
    for f in sorted(agy_dir.glob("*.env")) if agy_dir.is_dir() else []:
        try:
            vals = adapters.agy.read_env_file(f)
        except OSError:
            continue
        if not adapters.agy.token_alive(vals):
            continue
        try:
            pid = int(vals.get("PID") or 0) or None
        except ValueError:
            pid = None
        h = hover_slots.get(("agy", f.stem))
        agy_raw[f.stem] = (pid, True, h["cwd"] if h else None)

    files_fn = oslayer.open_files if files_of is None else files_of
    locks_by_pid: dict[int, set[str]] = {}
    running_convs = adapters.agy.running_conversations(procs=procs, files_of=files_of, pid_convs_out=locks_by_pid)
    for conv, pid in running_convs.items():
        if conv not in agy_raw:
            h = hover_slots.get(("agy", conv))
            has_tok = adapters.agy.daemon_for_pid(pid) is not None
            agy_raw[conv] = (pid, has_tok, h["cwd"] if h else None)
        else:
            # Active lock owner supersedes a stale `.env` PID unless the `.env` PID also holds the lock.
            # `adapters.agy.resolve_token` intentionally prefers any live `.env` first (tested contract), so mark
            # `has_tok=False` here to route to `needs_token` rather than sending to the stale `.env` daemon.
            env_pid, _env_tok, env_cwd = agy_raw[conv]
            if pid and env_pid != pid and not any(
                adapters.agy._path_matches_lock(p, conv) for p in files_fn(env_pid)
            ):
                h = hover_slots.get(("agy", conv))
                agy_raw[conv] = (pid, False, env_cwd or (h["cwd"] if h else None))

    if not locks_by_pid:
        for conv, pid in running_convs.items():
            if pid:
                locks_by_pid.setdefault(pid, set()).add(conv)

    agy_pid_counts: dict[int, int] = {}
    for _conv, (pid, _has_tok, _cwd) in agy_raw.items():
        if pid:
            agy_pid_counts[pid] = agy_pid_counts.get(pid, 0) + 1

    agy_st_by_pid: dict[int, tuple[str, bool]] = {}
    for p in set(locks_by_pid) | {pid for pid, _ht, _cwd in agy_raw.values() if pid}:
        if p and not procs_unknown and p in cmd_by_pid:
            agy_st_by_pid[p] = delivery._classify_pid_cmd(p, cmd_by_pid.get(p), delivery._classify_agy_cmd, return_exact=True)
        else:
            agy_st_by_pid[p] = ("unknown", False)

    for conv, (pid, has_tok, cwd) in agy_raw.items():
        agy_st, agy_exact = agy_st_by_pid.get(pid, ("unknown", False)) if pid else ("unknown", False)
        pid_locks = locks_by_pid.get(pid, set()) if pid else set()
        other_conv_locked = bool(pid_locks and (len(pid_locks) > 1 or conv not in pid_locks))
        ambiguous_multi_env = bool(pid and not pid_locks and agy_pid_counts.get(pid, 0) > 1)
        # If multiple non-shared agy processes hold the same conversation lock in different panes, omit the ambiguous slot.
        non_shared_holders = [
            p for p, convs in locks_by_pid.items()
            if conv in convs and agy_st_by_pid.get(p, ("unknown", False))[0] != "shared"
        ]
        holder_slots = {
            tuple(mux_aliases[p]) if p in mux_aliases else (None,)
            for p in non_shared_holders
        }
        ambiguous_holders = len(non_shared_holders) > 1 and len(holder_slots) > 1
        # Clear an existing anchor only when exact argv or an unambiguous flattened command proves a dedicated server.
        confirmed_shared_agy = bool(
            pid and agy_st == "shared"
            and not non_shared_holders
            and (agy_exact or delivery._is_unambiguous_flat_server_cmd(cmd_by_pid.get(pid), "agy"))
        )
        shared_server = bool(
            confirmed_shared_agy
            or ambiguous_holders
            or (pid and (procs_unknown or pid not in cmd_by_pid or other_conv_locked or ambiguous_multi_env or agy_st != "single"))
        )
        found[("agy", conv)] = {
            "kind": "agy", "native_id": conv, "cwd": cwd, "pid": pid,
            "has_token": has_tok,
            **slot_fields("agy", conv, pid, shared_server=shared_server, confirmed_shared=confirmed_shared_agy),
        }

    codex_by_pid: dict[int, set[str]] = {}
    codex_threads = adapters.codex.running_threads(
        procs=procs, files_of=files_of, include_shared=True, pid_tids_out=codex_by_pid,
    )
    if not codex_by_pid:
        for tid, pid in codex_threads.items():
            if pid:
                codex_by_pid.setdefault(pid, set()).add(tid)
    codex_st_by_pid: dict[int, tuple[str, bool]] = {}
    for pid in codex_by_pid:
        if pid and not procs_unknown and pid in cmd_by_pid:
            codex_st_by_pid[pid] = delivery._classify_pid_cmd(pid, cmd_by_pid.get(pid), delivery._classify_codex_cmd, return_exact=True)
        else:
            codex_st_by_pid[pid] = ("unknown", False)
    for tid, pid in codex_threads.items():
        h = hover_slots.get(("codex", tid))
        codex_st, codex_exact = codex_st_by_pid.get(pid, ("unknown", False)) if pid else ("unknown", False)
        pid_tids = codex_by_pid.get(pid, set()) if pid else set()
        multi_codex = bool(pid_tids and (len(pid_tids) > 1 or tid not in pid_tids))
        # If multiple non-shared Codex TUIs hold the same rollout in different panes, omit the ambiguous slot.
        non_shared_holders = [
            p for p, tids in codex_by_pid.items()
            if tid in tids and codex_st_by_pid.get(p, ("unknown", False))[0] != "shared"
        ]
        holder_slots = {
            tuple(mux_aliases[p]) if p in mux_aliases else (None,)
            for p in non_shared_holders
        }
        ambiguous_holders = len(non_shared_holders) > 1 and len(holder_slots) > 1
        # Clear an existing anchor only when exact argv or an unambiguous flattened command proves `codex app-server`.
        confirmed_shared_codex = bool(
            pid and codex_st == "shared"
            and not non_shared_holders
            and (codex_exact or delivery._is_unambiguous_flat_server_cmd(cmd_by_pid.get(pid), "codex"))
        )
        shared_codex = bool(confirmed_shared_codex or ambiguous_holders or (pid and (multi_codex or codex_st != "single")))
        found[("codex", tid)] = {
            "kind": "codex", "native_id": tid,
            "cwd": (h["cwd"] if h else None) or adapters.codex.cwd_native(bus, tid),
            "pid": pid, "has_token": True,
            **slot_fields("codex", tid, pid, shared_server=shared_codex, confirmed_shared=confirmed_shared_codex),
        }

    if warnings_out is not None and mux_blocked:
        blocked_agents_by_kind: dict[str, list[int]] = {}
        for s in found.values():
            spid = s.get("pid")
            if spid and spid in mux_blocked:
                bkind = blocked_kinds.get(spid, "mux")
                if bkind == "tmux" and tmux_failed:
                    continue  # already warned via `tmux scan failed`
                if bkind == "herdr" and herdr_incomplete:
                    continue  # already warned via `herdr scan incomplete`
                blocked_agents_by_kind.setdefault(bkind, []).append(spid)
        for bkind, pids in sorted(blocked_agents_by_kind.items()):
            warnings_out.append(
                f"{bkind} pane unresolved for live agent pid(s) {', '.join(str(p) for p in sorted(set(pids)))}"
            )

    return list(found.values())


def _reboot_info(bus: Bus, boot_id: str | None = None, record: bool = False) -> dict:
    from .sweep import reboot_grace_active
    now = bus.now()
    in_grace = reboot_grace_active(bus, now, boot=boot_id, dry_run=not record)
    raw_at = bus.meta_get("reboot_at")
    try:
        reboot_at = float(raw_at) if raw_at is not None else None
    except (TypeError, ValueError):
        reboot_at = None
    return {"boot_id": bus.meta_get("boot_id"), "reboot_at": reboot_at, "in_grace": in_grace}


def recover(bus: Bus, actor: str, apply: bool = False, wake_active: bool = True, rebind: bool = True,
            live_sessions: list[dict] | None = None, boot_id: str | None = None, deliver=None) -> dict:
    """Inspect or execute post-reboot recovery for joined nodes (DESIGN.md 13.4).

    Dry run unless apply=True. Only the user (user:*) runs it.
    """
    actor = caller(bus, actor)
    if not actor.startswith("user:"):
        raise BusError("only the user (from a terminal or restore hook) runs `bus recover`")

    rb = _reboot_info(bus, boot_id=boot_id, record=apply)
    # During reboot grace, any unbounced queued message held across downtime is eligible for recovery.
    expired_since = 0.0 if rb["in_grace"] else None

    # Snapshot node bindings BEFORE live discovery so a concurrent `bus join` that updates a node's
    # `term_slot`, `seen_at`, `cwd`, or `gone_at` during discovery is never overwritten by an older observation.
    pre_slots = {
        n["name"]: (n["native_id"], n.get("term_slot"), n.get("seen_at"), n.get("cwd"), n.get("gone_at"))
        for n in bus.nodes()
    }
    scan_warnings: list[str] = []
    discovered_herdr_sockets: dict[str, str] = {}
    if live_sessions is None:
        live = discover_live_sessions(bus, warnings_out=scan_warnings, herdr_sockets_out=discovered_herdr_sockets)
    else:
        live = list(live_sessions)
    by_key = {(s["kind"], s["native_id"]): s for s in live}
    nodes = bus.nodes()
    bound_keys = {(n["kind"], n["native_id"]) for n in nodes}
    unjoined_live = [s for s in live if (s["kind"], s["native_id"]) not in bound_keys and s.get("has_token", True)]

    reconnected, needs_token, rebindable, missing = [], [], [], []
    reconnected_live_slots: dict[str, tuple[str | None, list[str]]] = {}  # name -> (orig_slot, fresh_live_aliases)
    unmatched_nodes = []

    def _live_aliases(hit: dict) -> list[str]:
        raw_list = hit.get("term_slots")
        if isinstance(raw_list, list) and raw_list:
            return [s for s in raw_list if isinstance(s, str) and s]
        one = hit.get("term_slot")
        return [one] if isinstance(one, str) and one else []

    for n in nodes:
        addr = _addr(n)
        key = (n["kind"], n["native_id"])
        live_hit = by_key.get(key)
        from_fallback = False
        # Fallback liveness check (e.g., unit tests that fake liveness or live Claude/agy without live_sessions).
        if live_hit is None and live_sessions is None:
            al = _alive(bus, n)
            if al is True:
                live_hit = {"kind": n["kind"], "native_id": n["native_id"], "cwd": n.get("cwd"),
                            "pid": None, "term_slot": n.get("term_slot"), "has_token": True}
                from_fallback = True
        # Codex seen after reboot counts as live even without open_files detection (e.g. Windows).
        if live_hit is None and n["kind"] == "codex" and rb["reboot_at"] and (n.get("seen_at") or 0) >= rb["reboot_at"]:
            live_hit = {"kind": "codex", "native_id": n["native_id"], "cwd": n.get("cwd"),
                        "pid": None, "term_slot": n.get("term_slot"), "has_token": True}
            from_fallback = True

        active_tasks = [t for t in bus.owned_tasks(addr, ("claimed", "running"))]
        queued_msgs = bus.queued_for([addr], include_expired_since=expired_since)

        if live_hit is not None:
            if n["kind"] == "agy" and not live_hit.get("has_token", True):
                clear_nt = bool(not from_fallback and live_hit.get("clear_term_slot"))
                nt_aliases = [] if from_fallback else _live_aliases(live_hit)
                nt_stored = n.get("term_slot")
                nt_target = (nt_stored if nt_stored in nt_aliases
                             else (sorted(nt_aliases)[0] if len(nt_aliases) > 1
                                   else (nt_aliases[0] if nt_aliases else None)))
                pre_nt = pre_slots.get(n["name"])
                if clear_nt:
                    if nt_stored is not None and pre_nt is not None and pre_nt[0] == n["native_id"]:
                        reconnected_live_slots[n["name"]] = (pre_nt[1], [], None)
                    nt_slot = None
                elif nt_aliases and nt_target and nt_target.startswith(("tmux:", "herdr:")):
                    if pre_nt is not None and pre_nt[0] == n["native_id"]:
                        reconnected_live_slots[n["name"]] = (pre_nt[1], nt_aliases, nt_target)
                    nt_slot = nt_target
                else:
                    nt_slot = nt_stored
                needs_token.append({
                    "address": addr, "name": n["name"], "native_id": n["native_id"], "pid": live_hit.get("pid"),
                    "term_slot": nt_slot,
                    "queued": len(queued_msgs), "active_tasks": [t["id"] for t in active_tasks],
                    "hint": "run `bus agy-capture` inside this agy conversation",
                })
                continue
            live_aliases = [] if from_fallback else _live_aliases(live_hit)
            cur_stored = n.get("term_slot")
            clear_confirmed = bool(not from_fallback and live_hit.get("clear_term_slot"))
            chosen_target = (cur_stored if cur_stored in live_aliases
                             else (sorted(live_aliases)[0] if len(live_aliases) > 1
                                   else (live_aliases[0] if live_aliases else None)))
            can_apply_target = bool(
                chosen_target and (
                    chosen_target == cur_stored
                    or chosen_target.startswith(("tmux:", "herdr:"))
                )
            )
            pre = pre_slots.get(n["name"])
            if clear_confirmed and cur_stored is not None:
                if pre is not None and pre[0] == n["native_id"]:
                    reconnected_live_slots[n["name"]] = (pre[1], [], None)
                report_slot = None
            else:
                if live_aliases and chosen_target and chosen_target.startswith(("tmux:", "herdr:")):
                    if pre is not None and pre[0] == n["native_id"]:
                        reconnected_live_slots[n["name"]] = (pre[1], live_aliases, chosen_target)
                report_slot = chosen_target if can_apply_target else cur_stored
            reconnected.append({
                "address": addr, "name": n["name"], "kind": n["kind"], "native_id": n["native_id"],
                "was_gone": n.get("gone_at") is not None,
                "term_slot": report_slot,
                "queued": len(queued_msgs), "active_tasks": [t["id"] for t in active_tasks],
                "flushed": 0, "leases_extended": [], "woken": False,
            })
            continue

        unmatched_nodes.append((n, addr, active_tasks, queued_msgs))

    # Bidirectional 1-to-1 matching by term_slot (including all aliases of linked/grouped tmux windows):
    # require uniqueness in both directions so two gone nodes matching the same pane never steal a session.
    node_cands: dict[str, list[dict]] = {}
    cand_nodes: dict[tuple[str, str], list[str]] = {}
    for n, _addr_n, _active, _queued in unmatched_nodes:
        slot = n.get("term_slot")
        if not slot:
            node_cands[n["name"]] = []
            continue
        cands = [
            s for s in unjoined_live
            if s["kind"] == n["kind"]
            and slot in _live_aliases(s)
            and (not n.get("cwd") or not s.get("cwd") or n["cwd"] == s["cwd"])
        ]
        node_cands[n["name"]] = cands
        for s in cands:
            cand_nodes.setdefault((s["kind"], s["native_id"]), []).append(n["name"])

    for n, addr, active_tasks, queued_msgs in unmatched_nodes:
        slot = n.get("term_slot")
        cands = node_cands.get(n["name"], [])
        if len(cands) == 1 and len(cand_nodes.get((cands[0]["kind"], cands[0]["native_id"]), [])) == 1:
            cand = cands[0]
            rebindable.append({
                "address": addr, "name": n["name"], "kind": n["kind"],
                "old_native_id": n["native_id"], "new_native_id": cand["native_id"],
                "term_slot": slot, "cwd": cand.get("cwd") or n.get("cwd"),
                "queued": len(queued_msgs), "active_tasks": [t["id"] for t in active_tasks],
                "rebound": False, "flushed": 0, "leases_extended": [], "woken": False,
            })
        else:
            missing.append({
                "address": addr, "name": n["name"], "kind": n["kind"], "role": n["role"],
                "native_id": n["native_id"], "cwd": n.get("cwd"), "term_slot": slot,
                "liveness_unknown": n["kind"] == "codex",
                "queued": len(queued_msgs), "active_tasks": [t["id"] for t in active_tasks],
                "resume_cmd": resume_command(n),
            })

    if apply:
        def _recover_ready(entry: dict, name: str, addr: str, active_ids: list[int], is_rebound: bool):
            bus.set_gone(name, None)
            if active_ids:
                entry["leases_extended"] = bus.extend_task_leases(addr)
                if bus.settings.cross_device:
                    from . import sync
                    rem_extended: list[str] = []
                    for tid in active_ids:
                        try:
                            t_row = bus.task(tid)
                        except BusError:
                            continue
                        if (t_row.get("authority") or "local") not in ("local", bus.settings.device_id) and t_row.get("global_id"):
                            sync.update_remote_task(
                                bus, addr, t_row["global_id"], "running", note="(recovered)", ack_messages=False,
                            )
                            rem_extended.append(t_row["global_id"])
                    if rem_extended:
                        entry["remote_leases_extended"] = rem_extended
            flushed = flush_inbox(bus, [addr], deliver=deliver, include_expired_since=expired_since,
                                  renew_expired=rb["in_grace"])
            entry["flushed"] = sum(m["state"] == "delivered" for m in flushed)
            if wake_active and active_ids:
                marker = f"{rb['reboot_at'] or 0}:{','.join(map(str, active_ids))}"
                meta_key = f"recover_wake:{name}"
                if rb["reboot_at"] is not None:
                    already = bus.meta_get(meta_key) == marker
                else:
                    already = (bus.meta_get(meta_key) == marker) or any(
                        m.get("sender") == "bus" and m.get("task_id") == active_ids[0]
                        and "] Recovery: " in (m.get("body") or "")
                        for m in bus.inbox(addr)
                    )
                if not already:
                    kind_word = "rebound after reboot" if is_rebound else "reconnected after reboot"
                    msg = (f"Recovery: host rebooted and {addr} {kind_word}. You still own active task(s) "
                           f"{active_ids}. Continue work or call task_update. Pass me=\"{addr}\" if unknown.")
                    m = send(bus, "bus", addr, msg, task_id=active_ids[0], deliver=deliver, cut=True)
                    if m["state"] == "delivered":
                        bus.meta_set(meta_key, marker)
                        entry["woken"] = True

        def _apply_slot_update(entry: dict) -> None:
            slot_info = reconnected_live_slots.get(entry["name"])
            if slot_info is None:
                return
            orig_slot, live_aliases, target_slot = slot_info
            with bus.tx():
                cur = bus.node(entry["name"])
                pre = pre_slots.get(entry["name"])
                cur_slot = cur.get("term_slot") if cur is not None else None
                # Refresh or clear stored term_slot only when:
                # 1) No concurrent join changed `native_id`, `term_slot`, `seen_at`, `cwd`, or cleared `gone_at` since before discovery,
                # 2) For confirmed shared server (`target_slot is None`), clear stale anchor to NULL,
                # 3) For verified multiplexer anchor (`tmux:` or `herdr:`), update if not already one of `live_aliases`,
                # 4) Update `term_slot` directly without touching `seen_at` (which Codex liveness uses).
                if (cur is not None and pre is not None
                        and cur["native_id"] == entry["native_id"] == pre[0]
                        and cur_slot == orig_slot == pre[1]
                        and cur.get("seen_at") == pre[2]
                        and cur.get("cwd") == pre[3]
                        and not (pre[4] is not None and cur.get("gone_at") is None)):
                    if target_slot is None:
                        bus.db.execute("UPDATE nodes SET term_slot=NULL WHERE name=?", (entry["name"],))
                        entry["term_slot"] = None
                    else:
                        live_pfx = target_slot.split(":", 1)[0] if ":" in target_slot else ""
                        if live_pfx in ("tmux", "herdr"):
                            if cur_slot not in live_aliases:
                                bus.db.execute("UPDATE nodes SET term_slot=? WHERE name=?", (target_slot, entry["name"]))
                                entry["term_slot"] = target_slot
                            else:
                                entry["term_slot"] = cur_slot
                            if live_pfx == "herdr":
                                sid = target_slot.split(":", 2)[1] if ":" in target_slot else ""
                                if sid in discovered_herdr_sockets:
                                    _remember_herdr_socket(bus, target_slot, discovered_herdr_sockets[sid])
                elif cur is not None:
                    entry["term_slot"] = cur_slot

        for nt in needs_token:
            _apply_slot_update(nt)

        for r in reconnected:
            _apply_slot_update(r)
            _recover_ready(r, r["name"], r["address"], r["active_tasks"], is_rebound=False)

        if rebind:
            for r in rebindable:
                cols = {"native_id": r["new_native_id"], "term_slot": r["term_slot"]}
                if r.get("cwd"):
                    cols["cwd"] = r["cwd"]
                notice = None
                with bus.tx():
                    cur = bus.node(r["name"])
                    pre = pre_slots.get(r["name"])
                    if (cur is None or pre is None
                            or cur["native_id"] != r["old_native_id"]
                            or cur["native_id"] != pre[0]
                            or cur.get("term_slot") != pre[1]
                            or cur.get("seen_at") != pre[2]
                            or cur.get("cwd") != pre[3]
                            or (pre[4] is not None and cur.get("gone_at") is None)):
                        r["skipped"] = "changed concurrently"
                        continue  # node changed, rejoined, moved, or was taken over concurrently
                    if bus.node_by_native(r["kind"], r["new_native_id"]) is not None:
                        r["skipped"] = "changed concurrently"
                        continue  # candidate session joined another node concurrently
                    node = bus.set_node(r["name"], **cols)
                    if r["term_slot"] and r["term_slot"].startswith("herdr:"):
                        sid = r["term_slot"].split(":", 2)[1]
                        if sid in discovered_herdr_sockets:
                            _remember_herdr_socket(bus, r["term_slot"], discovered_herdr_sockets[sid])
                    bus.set_gone(r["name"], None)
                    role_info = "orchestrator" if node["role"] == "orchestrator" else (
                        f"worker of {_lead_addr(node['lead'])}" if node["lead"] else "unassigned worker"
                    )
                    notice = queue_message(
                        bus, "bus", r["address"],
                        f"Rebound: this session is now {r['address']} ({role_info}, slot {r['term_slot']}). "
                        f"Pass me=\"{r['address']}\" if unknown.",
                        cut=True,
                    )
                r["rebound"] = True
                if notice is not None:
                    attempt(bus, notice, deliver)
                _recover_ready(r, r["name"], r["address"], r["active_tasks"], is_rebound=True)

        bus.log("recover", reconnected=len(reconnected), needs_token=len(needs_token),
                rebindable=len(rebindable), missing=len(missing),
                rebound=sum(1 for r in rebindable if r["rebound"]))

    res = {
        "apply": apply,
        "reboot": rb,
        "reconnected": reconnected,
        "needs_token": needs_token,
        "rebindable": rebindable,
        "missing": missing,
    }
    if scan_warnings:
        res["warnings"] = scan_warnings
    return res


# ---------- Stage 4: wake batching helpers, advisory file locks, and cross-CLI handoff ----------

def next_wake_batch_due(bus: Bus) -> float | None:
    return bus.next_wake_batch_due()


def flush_wake_batches(bus: Bus, deliver=None, *, recipient: str | None = None,
                       force: bool = False) -> list[dict]:
    return delivery.flush_wake_batches(bus, deliver=deliver, recipient=recipient, force=force)


def _caller_default_cwd(bus: Bus, who: str, caller_cwd: str | Path | None = None) -> str | None:
    if caller_cwd is not None and str(caller_cwd).strip():
        return str(caller_cwd)
    if is_node(who):
        n = bus.node(who[1:])
        if n is not None:
            return node_cwd(bus, n)
    return None


def _actor_is_lead_of(bus: Bus, actor: str, owner_addr: str) -> bool:
    aliases = set(bus.actor_aliases(actor))
    if owner_addr in aliases:
        return True
    onode = None
    if is_node(owner_addr):
        onode = bus.node(owner_addr[1:])
    elif "/" in owner_addr.partition(":")[0]:
        try:
            d_part, loc_part = parse_address(owner_addr, allow_device=True)
        except BusError:
            d_part, loc_part = None, ""
        if d_part in (None, bus.settings.device_id) and is_node(loc_part):
            onode = bus.node(loc_part[1:])
    if onode is not None and onode.get("lead"):
        l_addr = _lead_addr(onode["lead"])
        if l_addr and (l_addr in aliases or (set(bus.actor_aliases(l_addr)) & aliases)):
            return True
    return False


def _require_identified_caller(who: str) -> None:
    if not who or who.endswith(":?"):
        raise BusError("caller identity is unknown: pass me='@your-node' or run `bus join` first")


def reserve_files(bus: Bus, who: str, patterns, repo_root: str | Path | None = None,
                  task_id=None, exclusive: bool = True, ttl_sec: float | None = None,
                  strict: bool = False, caller_cwd: str | Path | None = None) -> dict:
    """Reserve advisory repo-relative file globs with a TTL in `bus.db`."""
    from . import file_locks as fl_mod
    who = caller(bus, who)
    _require_identified_caller(who)
    if isinstance(patterns, str):
        raw_list = [patterns]
    elif isinstance(patterns, (list, tuple)):
        raw_list = list(patterns)
    else:
        raise BusError("patterns must be a non-empty list of glob strings")
    if not raw_list:
        raise BusError("patterns must be a non-empty list of glob strings")
    if len(raw_list) > fl_mod.MAX_PATTERNS_PER_CALL:
        raise BusError(f"too many patterns ({len(raw_list)} > {fl_mod.MAX_PATTERNS_PER_CALL})")

    norm_repo, norm_cwd = fl_mod.resolve_repo_root(
        repo_root, _caller_default_cwd(bus, who, caller_cwd),
    )
    norm_patterns = list(dict.fromkeys(
        fl_mod.normalize_pattern(p, repo_root=norm_repo, caller_cwd=norm_cwd)
        for p in raw_list
    ))
    local_tid: int | None = None
    if task_id is not None:
        t_row, _ = _resolve_task_ref(bus, task_id)
        aliases = set(bus.actor_aliases(who))
        holders = {t_row.get("creator"), t_row.get("assignee"), t_row.get("owner")}
        if not who.startswith("user:") and not (aliases & holders) and not _actor_may_manage_task(
            bus, who, t_row, allow_lead=True,
        ):
            raise BusError(f"{who} does not own or manage task {task_id}")
        local_tid = t_row["id"]
    return bus.reserve_file_locks(
        who, norm_repo, norm_patterns,
        task_id=local_tid, exclusive=bool(exclusive), ttl_sec=ttl_sec, strict=bool(strict),
    )


def release_files(bus: Bus, who: str, patterns=None, repo_root: str | Path | None = None,
                  task_id=None, lock_id: int | None = None, target_owner: str | None = None,
                  release_all: bool = False, force: bool = False,
                  caller_cwd: str | Path | None = None) -> dict:
    """Release matching advisory file reservations."""
    from . import file_locks as fl_mod
    who = caller(bus, who)
    _require_identified_caller(who)
    has_patterns = bool(patterns and (isinstance(patterns, str) or len(patterns) > 0))
    if not has_patterns and task_id is None and lock_id is None and not release_all and target_owner is None:
        raise BusError("specify patterns, task_id, lock_id, or all=true to release file locks")

    norm_repo: str | None = None
    norm_patterns: list[str] | None = None
    if has_patterns or (repo_root is not None and str(repo_root).strip()):
        norm_repo, norm_cwd = fl_mod.resolve_repo_root(
            repo_root, _caller_default_cwd(bus, who, caller_cwd),
        )
        if has_patterns:
            raw_list = [patterns] if isinstance(patterns, str) else list(patterns)
            norm_patterns = list(dict.fromkeys(
                fl_mod.normalize_pattern(p, repo_root=norm_repo, caller_cwd=norm_cwd)
                for p in raw_list
            ))

    local_tid: int | None = None
    if task_id is not None:
        t_row, _ = _resolve_task_ref(bus, task_id)
        local_tid = t_row["id"]

    owner_filter: tuple[str, ...] | None
    if target_owner is not None:
        t_owner = target_owner if target_owner.startswith("user:") else canonical(bus, check_address(target_owner))
        if t_owner not in bus.actor_aliases(who):
            if not (who.startswith("user:") or (force and _actor_is_lead_of(bus, who, t_owner))):
                raise BusError(
                    f"cannot release file locks of {t_owner} without --force as its orchestrator or user CLI"
                )
        owner_filter = bus.actor_aliases(t_owner)
    elif lock_id is not None:
        owner_filter = None
    elif force and who.startswith("user:"):
        owner_filter = None
    else:
        owner_filter = bus.actor_aliases(who)

    if lock_id is not None:
        if isinstance(lock_id, bool) or not isinstance(lock_id, int) or lock_id <= 0:
            raise BusError(f"bad lock_id {lock_id!r}")
        row = bus.db.execute("SELECT * FROM file_locks WHERE id = ?", (int(lock_id),)).fetchone()
        if row is None:
            return {"released": [], "count": 0}
        owner = row["owner_node"]
        if owner not in bus.actor_aliases(who):
            if not (who.startswith("user:") or (force and _actor_is_lead_of(bus, who, owner))):
                raise BusError(
                    f"file lock {lock_id} is owned by {owner}, not {who} "
                    f"(pass force=true as its orchestrator or run from user CLI)"
                )
        released = bus.release_file_locks(
            owner_nodes=owner_filter, repo_root=norm_repo, patterns=norm_patterns,
            task_id=local_tid, lock_id=int(lock_id),
        )
        return {"released": released, "count": len(released)}

    released = bus.release_file_locks(
        owner_nodes=owner_filter, repo_root=norm_repo, patterns=norm_patterns, task_id=local_tid,
    )
    return {"released": released, "count": len(released)}


def list_file_locks(bus: Bus, repo_root: str | Path | None = None, owner: str | None = None,
                    task_id=None, caller_cwd: str | Path | None = None) -> list[dict]:
    """List active advisory file reservations, optionally filtered by repo_root, owner, or task_id."""
    from . import file_locks as fl_mod
    norm_repo = None
    if repo_root is not None and str(repo_root).strip():
        norm_repo, _ = fl_mod.resolve_repo_root(repo_root, caller_cwd)
    owner_c = None
    if owner is not None and str(owner).strip():
        raw_o = str(owner).strip()
        owner_c = raw_o if raw_o.startswith("user:") else canonical(bus, check_address(raw_o))
    local_tid = None
    if task_id is not None:
        t_row, _ = _resolve_task_ref(bus, task_id)
        local_tid = t_row["id"]
    return bus.list_file_locks(repo_root=norm_repo, owner_node=owner_c, task_id=local_tid)


def _git_snapshot_for_handoff(cwd: str, max_chars: int = 1400) -> str:
    """Best-effort read-only git status + diff stat for `cwd` (uses GIT_OPTIONAL_LOCKS=0)."""
    import os
    import subprocess
    from . import file_locks as fl_mod
    if not cwd or not os.path.isdir(cwd):
        return ""
    try:
        if fl_mod.find_git_root(cwd) is None:
            return ""
    except BusError:
        return ""
    env = {**os.environ, "GIT_OPTIONAL_LOCKS": "0", "GIT_TERMINAL_PROMPT": "0"}
    chunks: list[str] = []
    for args in (
        ["git", "-C", cwd, "status", "-sb", "--untracked-files=normal"],
        ["git", "-C", cwd, "diff", "--stat", "HEAD"],
    ):
        try:
            r = subprocess.run(
                args, stdin=subprocess.DEVNULL, capture_output=True,
                encoding="utf-8", errors="replace", timeout=3.0, env=env,
            )
            txt = (r.stdout or "").strip()
            if r.returncode == 0 and txt:
                chunks.append(txt)
        except (OSError, subprocess.SubprocessError):
            break
    if not chunks:
        return ""
    combined = "\n\n".join(chunks)
    if len(combined) > max_chars:
        combined = combined[: max_chars - len(CUT_MARK)] + CUT_MARK
    return combined


def handoff(bus: Bus, who: str, to: str, title: str | None = None, summary: str = "",
            context: str = "", cwd: str | Path | None = None, from_task_id=None,
            paths=None, include_git: bool = True, release_locks: bool = False,
            deliver=None) -> dict:
    """Package session summary, workspace/git snapshot, and optional prior task context into a queued task
    for another CLI session (Claude Code <-> Codex CLI <-> agy)."""
    import os
    who_c = caller(bus, who)
    src_node = bus.node(who_c[1:]) if is_node(who_c) else None
    src_cli = src_node["kind"] if src_node is not None else (
        who_c.split(":", 1)[0] if ":" in who_c and not who_c.startswith("user:") else "cli"
    )
    src_model = node_model(bus, src_node) if src_node is not None else None

    eff_cwd = (
        str(Path(cwd).expanduser().resolve())
        if (cwd is not None and str(cwd).strip())
        else (_caller_default_cwd(bus, who_c) or os.getcwd())
    )

    src_task = None
    prior_report_excerpt = ""
    if from_task_id is not None:
        src_task, _ = _resolve_task_ref(bus, from_task_id)
        rp = src_task.get("report_path")
        if rp and Path(rp).parent == bus.task_dir(src_task["id"]):
            try:
                raw_rep = Path(rp).read_text(encoding="utf-8", errors="replace").strip()
                prior_report_excerpt = (
                    raw_rep if len(raw_rep) <= 1800 else raw_rep[: 1800 - len(CUT_MARK)] + CUT_MARK
                )
            except OSError:
                prior_report_excerpt = ""

    clean_title = (title or "").strip()
    clean_summary = (summary or "").strip()
    clean_context = (context or "").strip()
    if not clean_title and not clean_summary and not clean_context and src_task is None:
        raise BusError("handoff requires a title, --summary, --context, or --task")

    fallback_line = (clean_summary or clean_context).splitlines()[0] if (clean_summary or clean_context) else ""
    eff_title = (
        clean_title
        or (f"Handoff: {src_task['title']}" if src_task is not None else f"Handoff from {who_c}: {fallback_line}")
    )[:200].strip()

    meta_lines = [
        "## Handoff Metadata",
        f"- From: `{who_c}` ({src_cli}{f', {src_model}' if src_model else ''})",
        f"- Device: `{bus.settings.device_id}`",
        f"- Working Directory: `{eff_cwd}`",
    ]
    if src_task is not None:
        tref_lbl = src_task.get("global_id") or str(src_task["id"])
        meta_lines.append(f"- Prior Task: `{tref_lbl}` ({src_task['state']} — {src_task['title']})")

    sections: list[str] = ["\n".join(meta_lines)]
    if clean_summary:
        sections.append(f"## Summary\n{clean_summary}")
    if clean_context:
        sections.append(f"## Next Steps / Context\n{clean_context}")
    if src_task is not None:
        pt_lines = [f"## Prior Task Details", f"- State: `{src_task['state']}`"]
        if src_task.get("note"):
            pt_lines.append(f"- Note: {src_task['note'][:800]}")
        if prior_report_excerpt:
            pt_lines.append(f"\n### Prior Report Excerpt\n{prior_report_excerpt}")
        sections.append("\n".join(pt_lines))
    if include_git:
        git_snap = _git_snapshot_for_handoff(eff_cwd)
        if git_snap:
            sections.append(f"## Git Workspace Snapshot\n```text\n{git_snap}\n```")

    body = "\n\n".join(sections)
    body_cap = MAX_TASK_BODY_CHARS - 1024
    if len(body) > body_cap:
        body = body[: body_cap - len(CUT_MARK)] + CUT_MARK

    created = create_task(bus, who_c, to, eff_title, body, deliver=deliver, paths=paths)
    released_count = 0
    if release_locks:
        from . import file_locks as fl_mod
        owner_aliases = bus.actor_aliases(who_c)
        released_ids: set[int] = set()
        try:
            h_repo, _ = fl_mod.resolve_repo_root(None, eff_cwd)
        except BusError:
            h_repo = None
        if h_repo:
            for r_lk in bus.release_file_locks(owner_nodes=owner_aliases, repo_root=h_repo):
                released_ids.add(r_lk["id"])
        if src_task is not None:
            for r_lk in bus.release_file_locks(owner_nodes=owner_aliases, task_id=src_task["id"]):
                released_ids.add(r_lk["id"])
        released_count = len(released_ids)
    assignee_out = created["task"]["assignee"] if isinstance(created.get("task"), dict) else to
    return {
        **created,
        "handoff": {
            "from": who_c,
            "source_cli": src_cli,
            "to": assignee_out,
            "cwd": eff_cwd,
            "from_task_id": src_task["id"] if src_task is not None else None,
            "released_locks": released_count,
        },
    }

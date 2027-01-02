"""Cross-device Phase 1 sync engine: authority/mirror tasks, outbox, blobs, and presence (DESIGN.md 9.7, 9.8).

All cross-device traffic stays off unless `settings.cross_device` is True. Local session tokens never leave
their device; only validated v1 envelopes and sha256-verified report blobs cross a `Relay`.
"""
import json
import os
import uuid
from pathlib import Path

from . import delivery, files, oslayer, policy
from .address import (format_address, header, is_node, is_remote_address, parse_address,
                      parse_peer_address, parse_task_ref, routable)
from .delivery import CUT_MARK
from .envelope import blob_meta, make_envelope, validate_envelope, verify_blob
from .relay.base import Relay, RelayOffline
from .store import FINAL_TASK_STATES, MAX_MESSAGE_CHARS, WORKER_MOVES, Bus, BusError

NOTIFY_STATES = ("blocked", "done", "failed")


def _require_enabled(bus: Bus) -> str:
    if not bus.settings.cross_device:
        raise BusError("cross-device mode is disabled (set settings.cross_device = true)")
    return bus.settings.device_id


def _blob_path(bus: Bus, sha256: str) -> Path:
    return bus.root / "blobs" / f"{sha256}.bin"


def _save_blob(bus: Bus, data: bytes) -> dict:
    meta = blob_meta(data)
    d = bus.root / "blobs"
    d.mkdir(exist_ok=True)
    oslayer.private_dir(d)
    p = _blob_path(bus, meta["sha256"])
    if not p.exists():
        tmp = d / f".{meta['sha256']}.tmp.{uuid.uuid4().hex[:8]}"
        tmp.write_bytes(data)
        try:
            if not oslayer.IS_WINDOWS:
                os.chmod(tmp, 0o600)
        except OSError:
            pass
        oslayer.replace(tmp, p)
    return meta


def _qualify(addr: str, device: str) -> str:
    if not addr:
        return addr
    if addr == "bus" or addr == f"{device}/bus":
        return f"{device}/bus"
    if addr.startswith("user:"):
        return f"{device}/{addr}"
    dev, local = parse_peer_address(addr, allow_user=True)
    return f"{dev or device}/{local}"


def _check_actor_origin(actor: str, env: dict, label: str) -> str:
    """Bind a request's actor (worker/creator/actor) to the envelope's sender and originating device,
    and return a device-qualified actor string (never bare 'user:*')."""
    if actor != env["from"]:
        raise BusError(f"{label} {actor!r} does not match envelope sender {env['from']!r}")
    if actor == "bus":
        raise BusError(f"remote {label} cannot be bare 'bus'")
    if actor.startswith("user:"):
        return f"{env['from_device']}/{actor}"
    dev, _ = parse_peer_address(actor, allow_user=True)
    if dev != env["from_device"]:
        raise BusError(f"{label} {actor!r} does not belong to originating device {env['from_device']!r}")
    return actor


def _apply_lead_update(bus: Bus, from_device: str, local_to: str, lu: dict) -> bool:
    """Conditionally update/clear a local worker's remote `lead` when authoritative `from_device` owns both.
    Returns True if the local worker matched `expected` and was updated; False when stale/no-op."""
    exp_dev, exp_local = parse_address(lu["expected"], allow_device=True)
    if exp_dev != from_device or not is_node(exp_local):
        raise BusError(f"lead_update expected {lu['expected']!r} does not belong to {from_device!r}")
    new_val = lu["new"]
    if new_val is not None:
        new_dev, new_local = parse_address(new_val, allow_device=True)
        if new_dev != from_device or not is_node(new_local):
            raise BusError(f"lead_update new {new_val!r} does not belong to {from_device!r}")
        new_val = f"{new_dev}/{new_local}"
    if not is_node(local_to):
        return False
    cur = bus.db.execute(
        "UPDATE nodes SET lead = ?, updated_at = ? WHERE name = ? AND role = 'worker' AND lead = ?",
        (new_val, bus.now(), local_to[1:], f"{exp_dev}/{exp_local}"),
    )
    return cur.rowcount == 1


def _check_message_origin(env: dict) -> None:
    """Bind an inbound message's `from` address to its authenticated `from_device`."""
    sender = env["from"]
    if sender == f"{env['from_device']}/bus" or sender.startswith("user:"):
        return
    dev, _ = parse_peer_address(sender, allow_user=True)
    if dev != env["from_device"]:
        raise BusError(f"message sender {sender!r} does not belong to originating device {env['from_device']!r}")


def _envelope_sender(addr: str | None, my_dev: str) -> str:
    """Return `addr` when it belongs to `my_dev` or is `user:*`, else `f'{my_dev}/bus'`."""
    if not addr or addr == "bus" or addr == f"{my_dev}/bus":
        return f"{my_dev}/bus"
    if addr.startswith("user:"):
        return f"{my_dev}/{addr}"
    dev, _ = parse_peer_address(addr, allow_user=True)
    return addr if dev == my_dev else f"{my_dev}/bus"


def _task_snapshot(bus: Bus, t: dict) -> dict:
    after_out = []
    for d_id in (t.get("after") or []):
        if isinstance(d_id, int) and not isinstance(d_id, bool):
            try:
                d_row = bus.task(d_id)
                after_out.append(bus.task_global_id(d_row))
            except BusError:
                auth_dev = t.get("authority")
                eff_dev = auth_dev if (isinstance(auth_dev, str) and auth_dev and auth_dev != "local") else bus.settings.device_id
                after_out.append(f"{eff_dev}/{d_id}")
        else:
            after_out.append(d_id)
    out = {
        "global_id": bus.task_global_id(t),
        "authority": t.get("authority") or bus.settings.device_id,
        "version": int(t.get("version") or 1),
        "title": t["title"],
        "body": t.get("body") or "",
        "creator": t["creator"],
        "assignee": t.get("assignee"),
        "owner": t.get("owner"),
        "state": t["state"],
        "note": t.get("note") or "",
        "after": after_out,
    }
    fids = bus.task_file_ids(t["id"])
    if fids or bus.meta_get(f"task_has_files:{t['id']}") == "1":
        out["has_files"] = True
    return out


def _report_blob_for_task(bus: Bus, t: dict) -> dict | None:
    rp = t.get("report_path")
    if not rp:
        return None
    try:
        data = Path(rp).read_bytes()
    except OSError:
        return None
    return _save_blob(bus, data)


def _short_notice(gid: str, state: str, note: str, report_path: str | None = None) -> str:
    tail = f" Report: {report_path}" if report_path else ""
    prefix = f"task {gid} {state}: "
    room = MAX_MESSAGE_CHARS - 200 - len(prefix) - len(tail)
    raw = note or "(no note)"
    short = raw if len(raw) <= room else raw[:max(0, room - len(CUT_MARK))] + CUT_MARK
    return f"{prefix}{short}{tail}"


def _remote_wake_text(gid: str, title: str) -> str:
    return (f"New task {gid}: {title}. Call task_claim(\"{gid}\") to claim it, do the work, "
            f"then task_update(\"{gid}\", state, note, report).")


def enqueue_remote_start(bus: Bus, t: dict) -> bool:
    """Inside an active tx: if `t` is assigned to a remote device and ready, reserve wake and queue sync + wake."""
    my_dev = bus.settings.device_id
    assignee = t.get("assignee")
    if not bus.settings.cross_device or not assignee or not is_remote_address(assignee, my_dev):
        return False
    state, _ = bus.deps_state(t)
    if state != "ready" or t.get("woken_at") is not None:
        return False
    if not bus.reserve_wake(t["id"]):
        return False
    to_dev, _ = parse_address(assignee, allow_device=True)
    gid = bus.task_global_id(t)
    t_fresh = bus.task(t["id"])
    env_sender = _envelope_sender(t_fresh["creator"], my_dev)
    wake_txt = _remote_wake_text(gid, t_fresh["title"])
    if env_sender != t_fresh["creator"]:
        wake_txt = f"(requested by {t_fresh['creator']}) {wake_txt}"
    bus.enqueue_outbox(make_envelope(
        kind="task_sync", from_device=my_dev, to_device=to_dev,
        sender=env_sender, recipient=assignee,
        payload=_task_snapshot(bus, t_fresh), task=gid,
        ttl_sec=bus.settings.message_ttl,
    ))
    bus.enqueue_outbox(make_envelope(
        kind="message", from_device=my_dev, to_device=to_dev,
        sender=env_sender, recipient=assignee,
        payload={"text": wake_txt}, task=gid,
        ttl_sec=bus.settings.message_ttl,
    ))
    return True


def enqueue_authoritative_sync(bus: Bus, t: dict, blob: dict | None = None, extra_device: str | None = None) -> None:
    """Inside an active tx: push a `task_sync` snapshot of authoritative task `t` to all relevant remote peers."""
    if not bus.settings.cross_device:
        return
    my_dev = bus.settings.device_id
    if t.get("authority") not in ("local", my_dev):
        return
    if not t.get("global_id"):
        return
    snap = _task_snapshot(bus, t)
    gid = snap["global_id"]
    targets: dict[str, str] = {}
    if extra_device and extra_device != my_dev:
        targets[extra_device] = f"{extra_device}/bus"
    from . import ops as _ops
    hub_auth = _ops._hub_authority(bus)
    if hub_auth and hub_auth != my_dev:
        targets[hub_auth] = f"{hub_auth}/bus"
    for field in ("assignee", "owner", "creator"):
        addr = t.get(field)
        if not addr or addr == "bus" or addr.endswith("/bus") or addr.startswith("user:"):
            continue
        try:
            dev, local = parse_peer_address(addr, allow_user=True)
        except BusError:
            continue
        if dev and dev != my_dev:
            targets[dev] = f"{dev}/bus" if local.startswith("user:") else f"{dev}/{local}"
        if field in ("assignee", "owner") and local and is_node(local):
            w_dev = dev or my_dev
            if w_dev == my_dev:
                wn = bus.node(local[1:])
                w_lead = wn.get("lead") if wn else None
            else:
                rs = bus.db.execute(
                    "SELECT lead FROM remote_sessions WHERE device=? AND address=? LIMIT 1",
                    (w_dev, local),
                ).fetchone()
                w_lead = rs["lead"] if rs else None
            if isinstance(w_lead, str) and "/" in w_lead:
                try:
                    l_dev, l_loc = parse_peer_address(w_lead, allow_user=True)
                except BusError:
                    l_dev, l_loc = None, ""
                if l_dev and l_dev != my_dev:
                    targets.setdefault(l_dev, f"{l_dev}/{l_loc}")
    for dev, rcpt in targets.items():
        bus.enqueue_outbox(make_envelope(
            kind="task_sync", from_device=my_dev, to_device=dev,
            sender=f"{my_dev}/bus", recipient=rcpt,
            payload=snap, task=gid, ttl_sec=bus.settings.message_ttl, blob=blob,
        ))


# ---------- outbound cross-device operations ----------

def enqueue_remote_message(bus: Bus, sender: str, to: str, text: str, task: str | None = None,
                           ttl_sec: float | None = None, wake: bool = True, cut: bool = True,
                           lead_update: dict | None = None, urgent: bool | None = None,
                           notice: bool = False) -> dict:
    """Inside an active tx (or autocommit): build and enqueue a cross-device message envelope in `outbox`."""
    my_dev = _require_enabled(bus)
    to_dev, _ = parse_address(to, allow_device=True)
    if to_dev is None or to_dev == my_dev:
        raise BusError(f"address {to!r} is not on a remote device (this device is {my_dev!r})")
    if len(text) > MAX_MESSAGE_CHARS:
        if not cut:
            raise BusError(f"message too long ({len(text)} > {MAX_MESSAGE_CHARS} chars): put it in a task report")
        text = text[:MAX_MESSAGE_CHARS - len(delivery.CUT_MARK)] + delivery.CUT_MARK
    payload: dict = {"text": text}
    if not wake:
        payload["wake"] = False
    if urgent is not None:
        payload["urgent"] = bool(urgent)
    if notice:
        payload["notice"] = True
    if lead_update is not None:
        payload["lead_update"] = dict(lead_update)
    env = make_envelope(
        kind="message",
        from_device=my_dev,
        to_device=to_dev,
        sender=_qualify(sender, my_dev),
        recipient=to,
        payload=payload,
        task=task,
        ttl_sec=bus.settings.message_ttl if ttl_sec is None else ttl_sec,
    )
    return bus.enqueue_outbox(env)


def send_remote_message(bus: Bus, sender: str, to: str, text: str, task: str | None = None,
                        ttl_sec: float | None = None, wake: bool = True, cut: bool = False,
                        lead_update: dict | None = None, urgent: bool | None = None) -> dict:
    """Queue a cross-device message envelope in `outbox`."""
    with bus.tx():
        return enqueue_remote_message(bus, sender, to, text, task=task, ttl_sec=ttl_sec,
                                      wake=wake, cut=cut, lead_update=lead_update, urgent=urgent)


def create_remote_task(bus: Bus, creator: str, to: str, title: str, body: str = "", after=(),
                       authority: str | None = None, op_id: str | None = None,
                       has_files: bool = False) -> dict:
    """Create a cross-device task.

    When `authority` is None or this device: create the authoritative row locally, sync its mirror to
    the assignee device, and send a wake only if dependencies are already ready.
    When `authority` is another device (hub mode): enqueue a `task_create_req` to `authority`.
    """
    my_dev = _require_enabled(bus)
    to_dev, to_local = parse_address(to, allow_device=True)
    if to_dev is None:
        to = format_address(my_dev, to_local)
        to_dev = my_dev
    creator_q = _qualify(creator, my_dev)
    auth = authority or my_dev

    if auth != my_dev:
        with bus.tx():
            remote_after: list[str] = []
            for item in (after or ()):
                d_dev, d_num = parse_task_ref(item)
                if d_dev is not None:
                    gref = f"{d_dev}/{d_num}"
                    t_dep = bus.task_by_global_id(gref)
                    if t_dep is None and d_dev in ("local", my_dev):
                        t_dep = bus.task(d_num)
                        if (t_dep.get("authority") or "local") not in ("local", my_dev) or (
                            t_dep.get("global_id") and t_dep["global_id"] != gref
                        ):
                            raise BusError(f"no task {gref}")
                        gref = f"{my_dev}/{t_dep['id']}"
                        t_dep = bus.set_task_global_id(t_dep["id"], gref, my_dev)
                        enqueue_authoritative_sync(bus, t_dep, extra_device=auth)
                    elif t_dep is not None and (t_dep.get("authority") or "local") in ("local", my_dev):
                        enqueue_authoritative_sync(bus, t_dep, extra_device=auth)
                    remote_after.append(gref)
                else:
                    t_dep = bus.task(d_num)
                    if t_dep.get("global_id"):
                        if (t_dep.get("authority") or "local") in ("local", my_dev):
                            enqueue_authoritative_sync(bus, t_dep, extra_device=auth)
                        remote_after.append(t_dep["global_id"])
                    else:
                        if (t_dep.get("authority") or "local") not in ("local", my_dev):
                            raise BusError(f"mirror task {d_num} has no global_id")
                        gref = f"{my_dev}/{t_dep['id']}"
                        t_dep = bus.set_task_global_id(t_dep["id"], gref, my_dev)
                        enqueue_authoritative_sync(bus, t_dep, extra_device=auth)
                        remote_after.append(gref)
            req_payload: dict = {
                "creator": creator_q, "to": to, "title": title, "body": body, "after": remote_after,
            }
            if has_files:
                req_payload["has_files"] = True
            env = make_envelope(
                kind="task_create_req",
                from_device=my_dev,
                to_device=auth,
                sender=creator_q,
                recipient=f"{auth}/bus",
                payload=req_payload,
                ttl_sec=bus.settings.message_ttl,
                op_id=op_id or str(uuid.uuid4()),
            )
            return bus.enqueue_outbox(env)

    with bus.tx():
        t = bus._create_task(creator_q, to, title, body, after)
        gid = f"{my_dev}/{t['id']}"
        t = bus.set_task_global_id(t["id"], gid, my_dev)
        if to_dev != my_dev:
            state, _ = bus.deps_state(t)
            if state == "ready":
                enqueue_remote_start(bus, t)
            else:
                # Waiting or broken dependencies: mirror the task now, defer wake until deps finish.
                enqueue_authoritative_sync(bus, t)
    return bus.task(t["id"])


def _worker_aliases_on_device(bus: Bus, my_dev: str, worker: str) -> set[str]:
    """All local and device-qualified aliases of `worker` on `my_dev` (@node, kind:native_id, and Claude session name)."""
    worker_q = _qualify(worker, my_dev)
    aliases = {worker, worker_q, *bus.actor_aliases(worker)}
    wnode = None
    if is_node(worker):
        wnode = bus.node(worker[1:])
    elif ":" in worker and not worker.startswith("user:"):
        k_p, n_p = worker.split(":", 1)
        wnode = bus.node_by_native(k_p, n_p)
        if wnode is None:
            try:
                res_nid = delivery.adapters.get(k_p).native_of(bus, n_p)
            except Exception:
                res_nid = None
            if res_nid:
                aliases.update({f"{k_p}:{res_nid}", _qualify(f"{k_p}:{res_nid}", my_dev)})
                wnode = bus.node_by_native(k_p, res_nid)
    if wnode is not None:
        naddr = f"@{wnode['name']}"
        nat = f"{wnode['kind']}:{wnode['native_id']}"
        aliases.update({naddr, _qualify(naddr, my_dev), nat, _qualify(nat, my_dev)})
        if wnode["kind"] == "claude":
            try:
                e = delivery.adapters.claude.entry_by_session(wnode["native_id"])
            except Exception:
                e = None
            cname = e.get("name") if isinstance(e, dict) else None
            if isinstance(cname, str) and cname:
                aliases.update({f"claude:{cname}", _qualify(f"claude:{cname}", my_dev)})
    return aliases


def _pending_claim_worker(bus: Bus, global_id: str, allowed_workers: set[str]) -> str | None:
    """Return the sent/queued `worker` string from local `outbox` if `allowed_workers` already claimed `global_id`."""
    rows = bus.db.execute(
        "SELECT envelope FROM outbox"
        " WHERE json_extract(envelope, '$.kind') = 'task_claim_req'"
        " AND json_extract(envelope, '$.task') = ?"
        " ORDER BY created_at DESC LIMIT 5",
        (global_id,),
    ).fetchall()
    for r in rows:
        try:
            e = json.loads(r["envelope"])
        except ValueError:
            continue
        w = (e.get("payload") or {}).get("worker")
        if isinstance(w, str) and w in allowed_workers:
            return w
    return None


def claim_remote_task(bus: Bus, worker: str, global_id: str, op_id: str | None = None) -> dict:
    """Queue a `task_claim_req` to the task's authority device, ack local wakes, and return mirror title/body."""
    my_dev = _require_enabled(bus)
    t = bus.task_by_global_id(global_id)
    if t is None:
        raise BusError(f"no mirror task {global_id}")
    auth = t["authority"]
    if auth in ("local", my_dev):
        raise BusError(f"task {global_id} is local to this device: claim it directly")
    worker_q = _qualify(worker, my_dev)
    if t["state"] != "queued":
        raise BusError(f"task {global_id} is {t['state']} (owner {t.get('owner')}), not queued")
    allowed_assignees = _worker_aliases_on_device(bus, my_dev, worker)
    if t.get("assignee") is not None and t["assignee"] not in allowed_assignees:
        raise BusError(f"task {global_id} is assigned to {t['assignee']}, not {worker_q}")
    claim_worker = _qualify(t["assignee"], my_dev) if t.get("assignee") else worker_q
    env = make_envelope(
        kind="task_claim_req", from_device=my_dev, to_device=auth,
        sender=claim_worker, recipient=f"{auth}/bus",
        payload={"worker": claim_worker}, task=global_id,
        ttl_sec=bus.settings.message_ttl, op_id=op_id or str(uuid.uuid4()),
    )
    with bus.tx():
        bus.ack_task_messages(t["id"], worker, task_ref=global_id)
        row = bus.enqueue_outbox(env)
    return {
        **row,
        "task_id": global_id,
        "global_id": global_id,
        "title": t["title"],
        "body": t["body"],
        "creator": t["creator"],
        "assignee": t["assignee"],
        "task_state": t["state"],
    }


def update_remote_task(bus: Bus, worker: str, global_id: str, state: str, note: str = "",
                       report: str | None = None, op_id: str | None = None,
                       *, ack_messages: bool = True, urgent: bool | None = None) -> dict:
    """Queue a `task_update_req` (and local report blob if given) to the task's authority device."""
    my_dev = _require_enabled(bus)
    t = bus.task_by_global_id(global_id)
    if t is None:
        raise BusError(f"no mirror task {global_id}")
    auth = t["authority"]
    if auth in ("local", my_dev):
        raise BusError(f"task {global_id} is local to this device: update it directly")
    worker_q = _qualify(worker, my_dev)
    allowed_owners = _worker_aliases_on_device(bus, my_dev, worker)
    cur_state = t["state"]
    if cur_state in ("claimed", "running", "blocked"):
        if t.get("owner") not in allowed_owners:
            raise BusError(f"task {global_id} is owned by {t.get('owner')}, not {worker_q}")
        allowed_moves = WORKER_MOVES.get(cur_state, ())
        if state not in allowed_moves:
            raise BusError(
                f"task {global_id}: cannot go from {cur_state} to {state} (allowed: {', '.join(allowed_moves) or 'none'})"
            )
        upd_worker = _qualify(t["owner"], my_dev) if t.get("owner") else worker_q
    elif cur_state == "queued":
        # Same-turn `task_claim(gid)` followed immediately by `task_update(gid, ...)` before the daemon syncs
        # `task_claim_req` to the authority: permit only when this worker actually queued `task_claim_req` locally!
        pending_w = _pending_claim_worker(bus, global_id, allowed_owners)
        if pending_w is None or (t.get("assignee") is not None and t["assignee"] not in allowed_owners):
            raise BusError(f"task {global_id} is queued, not claimed: call task_claim first")
        allowed_moves = WORKER_MOVES.get("claimed", ())
        if state not in allowed_moves:
            raise BusError(f"task {global_id}: cannot go from claimed to {state}")
        upd_worker = pending_w
    else:
        raise BusError(f"task {global_id} is {cur_state}, not an active claimed/running/blocked task")

    bm = _save_blob(bus, report.encode("utf-8")) if report is not None else None
    upd_payload: dict = {"worker": upd_worker, "state": state, "note": note}
    if urgent is not None:
        upd_payload["urgent"] = bool(urgent)
    env = make_envelope(
        kind="task_update_req", from_device=my_dev, to_device=auth,
        sender=upd_worker, recipient=f"{auth}/bus",
        payload=upd_payload,
        task=global_id, ttl_sec=bus.settings.message_ttl,
        op_id=op_id or str(uuid.uuid4()), blob=bm,
    )
    with bus.tx():
        if ack_messages:
            bus.ack_task_messages(t["id"], worker, task_ref=global_id)
        return bus.enqueue_outbox(env)


def cancel_remote_task(bus: Bus, actor: str, global_id: str, note: str = "", op_id: str | None = None) -> dict:
    """Queue a `task_cancel_req` to the task's authority device."""
    my_dev = _require_enabled(bus)
    t = bus.task_by_global_id(global_id)
    if t is None:
        raise BusError(f"no mirror task {global_id}")
    auth = t["authority"]
    if auth in ("local", my_dev):
        raise BusError(f"task {global_id} is local to this device: cancel it directly")
    actor_q = _qualify(actor, my_dev)
    env = make_envelope(
        kind="task_cancel_req", from_device=my_dev, to_device=auth,
        sender=actor_q, recipient=f"{auth}/bus",
        payload={"actor": actor_q, "note": note},
        task=global_id, ttl_sec=bus.settings.message_ttl,
        op_id=op_id or str(uuid.uuid4()),
    )
    with bus.tx():
        return bus.enqueue_outbox(env)


def reassign_remote_task(bus: Bus, actor: str, global_id: str, to: str,
                         force: bool = False, op_id: str | None = None) -> dict:
    """Queue a `task_reassign_req` to the task's authority device."""
    my_dev = _require_enabled(bus)
    t = bus.task_by_global_id(global_id)
    if t is None:
        raise BusError(f"no mirror task {global_id}")
    auth = t["authority"]
    if auth in ("local", my_dev):
        raise BusError(f"task {global_id} is local to this device: reassign it directly")
    actor_q = _qualify(actor, my_dev)
    to_q = _qualify(to, my_dev)
    env = make_envelope(
        kind="task_reassign_req", from_device=my_dev, to_device=auth,
        sender=actor_q, recipient=f"{auth}/bus",
        payload={"actor": actor_q, "to": to_q, "force": bool(force)},
        task=global_id, ttl_sec=bus.settings.message_ttl,
        op_id=op_id or str(uuid.uuid4()),
    )
    with bus.tx():
        return bus.enqueue_outbox(env)


# ---------- relay pump: flush outbox, pull & apply inbound, presence ----------

def flush_outbox(bus: Bus, relay: Relay, limit: int = 50, renew=None, budget=None) -> dict:
    """Push due outbox envelopes (uploading referenced report blobs first). Never crashes on offline relay."""
    _require_enabled(bus)
    sent = failed = 0
    budget = budget or files.Budget()
    for row in bus.outbox_due(limit=limit):
        if renew is not None and not renew():
            bus.log("flush_outbox_stopped", why="lock lost")
            break
        env = row["envelope"]
        try:
            if env.get("blob"):
                sha = env["blob"]["sha256"]
                bp = _blob_path(bus, sha)
                if bp.is_file():
                    relay.put_blob(sha, bp.read_bytes())
            relay.push(env)
        except (RelayOffline, OSError, BusError) as e:
            bus.mark_outbox_failed(env["id"], str(e))
            failed += 1
            continue
        bus.mark_outbox_sent(env["id"])
        sent += 1
        if env["kind"] == "file":  # its chunks now, so that a small file is there before the message about it
            files.upload(bus, relay, budget, renew=renew, only=env["payload"]["file"]["id"])
    return {"sent": sent, "failed": failed}


def _fetch_blob(relay: Relay, meta: dict | None) -> bytes | None:
    if not meta:
        return None
    data = relay.get_blob(meta["sha256"])
    if data is None:
        raise RelayOffline(f"blob {meta['sha256'][:12]} not available yet")
    verify_blob(data, meta)
    return data


def _replay_seen(bus: Bus, my_dev: str, env: dict, seen: dict) -> str:
    """Inside an active tx: handle an already-seen env id or op_id. Returns 'duplicate' or 'replayed'."""
    if seen["id"] == env["id"]:
        return "duplicate"
    res = seen.get("result") or {}
    bus.record_seen_envelope(env["id"], None, None, ttl_sec=env["ttl_sec"])
    if res.get("snapshot"):
        bus.enqueue_outbox(make_envelope(
            kind="task_sync", from_device=my_dev, to_device=env["from_device"],
            sender=f"{my_dev}/bus", recipient=env["from"],
            payload=res["snapshot"], task=res["snapshot"]["global_id"],
            ttl_sec=bus.settings.message_ttl, blob=res.get("blob"),
        ))
    elif res.get("error"):
        bus.enqueue_outbox(make_envelope(
            kind="ack", from_device=my_dev, to_device=env["from_device"],
            sender=f"{my_dev}/bus", recipient=env["from"],
            payload={"ok": False, "op_id": env.get("op_id"), "error": res["error"]},
            task=env.get("task"), ttl_sec=bus.settings.message_ttl,
        ))
    return "replayed"


def _rejected_ack_recipient(bus: Bus, my_dev: str, env: dict) -> tuple[bool, str | None, int | None]:
    """Correlate a rejection `ack` against a real local `outbox` request (`op_id` + `to_device`).
    Returns `(matched_outbox, local_routable_sender, local_mirror_task_id)`; never trusts remote recipient fields."""
    p = env.get("payload") or {}
    op_id = p.get("op_id")
    if not isinstance(op_id, str) or not op_id.strip():
        return False, None, None

    row = bus.db.execute(
        "SELECT envelope FROM outbox WHERE to_device = ? AND json_extract(envelope, '$.op_id') = ?"
        " ORDER BY created_at DESC LIMIT 1",
        (env["from_device"], op_id),
    ).fetchone()
    if row is None:
        return False, None, None

    try:
        out_env = json.loads(row["envelope"])
    except ValueError:
        return False, None, None

    local_tid = None
    out_task = out_env.get("task")
    if isinstance(out_task, str) and out_task:
        mir = bus.task_by_global_id(out_task)
        if mir is not None:
            local_tid = mir["id"]

    def _local_routable(cand) -> str | None:
        if not isinstance(cand, str) or not cand or cand == "bus" or cand.endswith("/bus") or cand.startswith("user:"):
            return None
        if routable(cand):
            return cand
        try:
            dev, local = parse_peer_address(cand, allow_user=True)
        except BusError:
            return None
        if local.startswith("user:"):
            return None
        return local if (dev in (None, my_dev) and routable(local)) else None

    out_payload = out_env.get("payload") if isinstance(out_env.get("payload"), dict) else {}
    for raw_cand in (
        out_env.get("from"),
        out_payload.get("worker"),
        out_payload.get("creator"),
        out_payload.get("actor"),
    ):
        hit = _local_routable(raw_cand)
        if hit is not None:
            return True, hit, local_tid
    return True, None, local_tid


def _apply_file(bus: Bus, relay: Relay, env: dict, budget, renew, local_deliveries: list) -> str | None:
    """One `file` envelope: 'applied', 'duplicate', 'rejected', 'pending' (recorded in DB for chunk resume),
    or None when no DB row could be recorded yet."""
    if bus.seen_envelope(env["id"], None) is not None:
        return "duplicate"
    fid = env["payload"]["file"]["id"]
    try:
        _check_message_origin(env)
        complete, messages = files.receive(bus, relay, env, budget, renew=renew)
    except (RelayOffline, OSError) as e:
        files.download_failed(bus, env, str(e))
        files.record_pending_env(bus, env)
        bus.log("file_waits", id=fid, error=str(e)[:200])
        return "pending" if files.row(bus, fid) is not None else None
    except BusError as e:
        bus.log("file_refused", id=fid, error=str(e)[:200])
        with bus.tx():
            local_deliveries += files.refuse(bus, env, str(e))
            bus.record_seen_envelope(env["id"], None, None, ttl_sec=env["ttl_sec"])
            files.clear_pending_env(bus, fid)
        return "rejected"
    if not complete:
        files.record_pending_env(bus, env)
        return "pending" if files.row(bus, fid) is not None else None
    local_deliveries += messages
    with bus.tx():
        bus.record_seen_envelope(env["id"], None, None, ttl_sec=env["ttl_sec"])
        files.clear_pending_env(bus, fid)
    return "applied"


def _confirmed_local_team(bus: Bus, my_dev: str, tnode: dict, remote_dev: str, remote_actor: str) -> bool:
    """True when `tnode` on `my_dev` has a recipient-confirmed team relationship with `remote_actor` on `remote_dev`."""
    n_lead = tnode.get("lead") or ""
    if n_lead and (
        n_lead == remote_actor
        or (remote_actor == f"{remote_dev}/bus" and n_lead.startswith(f"{remote_dev}/"))
    ):
        return True
    if tnode["role"] == "orchestrator":
        q_lead = f"{my_dev}/@{tnode['name']}"
        if bus.db.execute(
            "SELECT 1 FROM remote_sessions WHERE device=? AND lead=? LIMIT 1",
            (remote_dev, q_lead),
        ).fetchone() is not None:
            return True
    rcpt_aliases = set(bus.actor_aliases(f"@{tnode['name']}"))
    for r in bus.db.execute(
        "SELECT creator, assignee, owner FROM tasks WHERE assignee LIKE ? OR owner LIKE ? OR creator LIKE ?",
        (f"{remote_dev}/%", f"{remote_dev}/%", f"{remote_dev}/%"),
    ).fetchall():
        cr, asg, own = r["creator"] or "", r["assignee"] or "", r["owner"] or ""
        if (asg.startswith(f"{remote_dev}/") or own.startswith(f"{remote_dev}/")) and cr in rcpt_aliases:
            return True
        if cr.startswith(f"{remote_dev}/") and (asg in rcpt_aliases or own in rcpt_aliases):
            return True
    return False


def _enforce_local_peer_policy(bus: Bus, my_dev: str, peer_policies: dict[str, dict],
                               env: dict) -> tuple[dict, str]:
    """Enforce `relay.peers` 5-tier rules and local node `expose` policies on inbound `env`."""
    from . import ops as _ops_mod
    from_dev = env["from_device"]
    pinfo = peer_policies.get(from_dev)
    tier = (pinfo or {}).get("tier") or "owner"
    targets = (pinfo or {}).get("allow_targets") or []

    # Check recipient node's `expose` policy (local `nodes`, or `remote_sessions` when running on Hub board).
    target_expose = "all"
    target_in_team = False
    kind = env["kind"]
    payload = env.get("payload") or {}
    if kind in ("task_create_req", "task_reassign_req") and isinstance(payload.get("to"), str) and payload["to"]:
        raw_target = payload["to"]
    elif kind == "task_sync":
        cur_mir = bus.task_by_global_id(payload.get("global_id") or env.get("task") or "")
        asg_val = payload.get("assignee")
        if (
            isinstance(asg_val, str)
            and asg_val
            and policy._addr_belongs_to_device(asg_val, my_dev, my_dev)
            and (cur_mir is None or cur_mir.get("assignee") != asg_val)
        ):
            raw_target = asg_val
        else:
            raw_target = env.get("to")
    else:
        raw_target = env.get("to")

    t_dev = None
    rcpt_local = None
    if isinstance(raw_target, str) and raw_target and not raw_target.endswith("/bus"):
        try:
            t_dev, rcpt_local = parse_peer_address(raw_target, allow_user=True)
        except BusError:
            t_dev, rcpt_local = None, None

    tnode = None
    if t_dev in (None, my_dev) and rcpt_local:
        if is_node(rcpt_local):
            tnode = bus.node(rcpt_local[1:])
        elif ":" in rcpt_local and not rcpt_local.startswith("user:"):
            k_part, n_part = rcpt_local.split(":", 1)
            tnode = bus.node_by_native(k_part, n_part)
            if tnode is None:
                try:
                    resolved_nid = delivery.adapters.get(k_part).native_of(bus, n_part)
                except Exception:
                    resolved_nid = None
                if resolved_nid and resolved_nid != n_part:
                    tnode = bus.node_by_native(k_part, resolved_nid)
        if tnode is not None:
            rcpt_local = f"@{tnode['name']}"
            target_expose = tnode.get("expose") or "all"
            target_in_team = _confirmed_local_team(bus, my_dev, tnode, from_dev, env.get("from") or "")
    elif t_dev not in (None, my_dev) and rcpt_local:
        rs = bus.db.execute(
            "SELECT role, lead, expose FROM remote_sessions WHERE device=? AND address=? LIMIT 1",
            (t_dev, rcpt_local),
        ).fetchone()
        if rs is not None:
            target_expose = rs["expose"] or "all"
            rs_lead = rs["lead"] or ""
            env_from = env.get("from") or ""
            if rs_lead and (
                rs_lead == env_from
                or (env_from == f"{from_dev}/bus" and rs_lead.startswith(f"{from_dev}/"))
            ):
                target_in_team = True
            elif rs["role"] == "orchestrator":
                if bus.db.execute(
                    "SELECT 1 FROM remote_sessions WHERE device=? AND lead=? LIMIT 1",
                    (from_dev, f"{t_dev}/{rcpt_local}"),
                ).fetchone() is not None:
                    target_in_team = True

    # For Hub-relayed task_sync / task wake messages to a local restricted @node, also verify the true task creator's tier.
    if tnode is not None and tier == "owner" and target_expose in ("local", "team"):
        hub_auth = _ops_mod._hub_authority(bus)
        if hub_auth and from_dev == hub_auth:
            cr_str = None
            if kind == "task_sync":
                cr_str = payload.get("creator")
            elif kind == "message" and env.get("task"):
                mir = bus.task_by_global_id(env["task"])
                if mir is not None:
                    cr_str = mir.get("creator")
            if isinstance(cr_str, str) and "/" in cr_str.partition(":")[0]:
                try:
                    cr_dev, _ = parse_peer_address(cr_str, allow_user=True)
                except BusError:
                    cr_dev = None
                if cr_dev and cr_dev != my_dev:
                    cr_tier = ((peer_policies.get(cr_dev) or {}).get("tier") or "owner")
                    if cr_tier != "owner":
                        if target_expose == "local":
                            raise policy.PolicyError(
                                f"target '@{tnode['name']}' has expose='local' and refuses non-owner remote creator {cr_str!r}"
                            )
                        if target_expose == "team" and (
                            cr_tier == "bot" or not _confirmed_local_team(bus, my_dev, tnode, cr_dev, cr_str)
                        ):
                            raise policy.PolicyError(
                                f"target '@{tnode['name']}' has expose='team' and refuses unrelated {cr_tier!r} creator {cr_str!r}"
                            )

    if tier == "owner" and target_expose == "all":
        return env, tier

    sender_leads: set[str] = set()
    for r in bus.db.execute(
        "SELECT lead FROM remote_sessions WHERE device=? AND lead IS NOT NULL", (from_dev,)
    ).fetchall():
        ld = r["lead"]
        if isinstance(ld, str) and ld:
            sender_leads.add(ld)
            if ld.startswith(f"{my_dev}/"):
                sender_leads.add(ld[len(my_dev) + 1:])

    allowed_creators: set[str] = set()
    full_target = f"{t_dev or my_dev}/{rcpt_local}" if rcpt_local else ""
    for r in bus.db.execute(
        "SELECT creator, assignee, owner FROM tasks WHERE assignee LIKE ? OR owner LIKE ? OR creator LIKE ?",
        (f"{from_dev}/%", f"{from_dev}/%", f"{from_dev}/%"),
    ).fetchall():
        cr, asg, own = r["creator"] or "", r["assignee"] or "", r["owner"] or ""
        if asg.startswith(f"{from_dev}/") or own.startswith(f"{from_dev}/"):
            for al in bus.actor_aliases(cr):
                allowed_creators.add(al)
            if full_target and (cr == full_target or (t_dev in (None, my_dev) and rcpt_local in bus.actor_aliases(cr))):
                target_in_team = True
        if cr.startswith(f"{from_dev}/") and full_target and (
            asg == full_target or own == full_target
            or (t_dev in (None, my_dev) and (rcpt_local in bus.actor_aliases(asg) or rcpt_local in bus.actor_aliases(own)))
        ):
            target_in_team = True

    def _task_lookup(gid: str | None) -> dict | None:
        if not gid:
            return None
        hit = bus.task_by_global_id(gid)
        if hit is not None:
            return hit
        try:
            d, n = parse_task_ref(gid)
            if d == my_dev:
                cand = bus.task(n)
                if (cand.get("authority") or "local") in ("local", my_dev) and cand.get("global_id") in (None, gid):
                    return cand
        except BusError:
            pass
        return None

    sanitized = policy.enforce_envelope_policy(
        tier, targets, env,
        my_device=my_dev,
        task_lookup=_task_lookup,
        sender_leads=sender_leads,
        allowed_creators=allowed_creators,
        target_expose=target_expose,
        target_in_team=target_in_team,
    )
    return sanitized, tier


def pull_and_apply(bus: Bus, relay: Relay, deliver=None, relay_name: str = "default",
                   allow_devices: set[str] | list[str] | None = None, renew=None,
                   peer_policies: dict[str, dict] | None = None) -> dict:
    """Pull inbound envelopes from `relay`, deduplicate atomically inside each tx, apply, and ack."""
    my_dev = _require_enabled(bus)
    allowed = set(allow_devices) if allow_devices else None
    peer_pols = policy.load_peer_policies(bus.root) if peer_policies is None else peer_policies
    from . import ops as _ops_top
    hub_cfg_auth = _ops_top._hub_authority(bus)
    is_task_auth_node = (relay_name == "hub-local") or (hub_cfg_auth is None) or (hub_cfg_auth == my_dev)
    cursor = bus.relay_cursor_get(relay_name)
    try:
        envs, new_cursor = relay.pull(cursor)
    except RelayOffline:
        return {"applied": 0, "duplicates": 0, "replayed": 0, "rejected": 0, "skipped": 0, "offline": True}

    applied = duplicates = replayed = rejected = skipped = 0
    retry_envs: list[dict] = []
    seen_file_ids: set[str] = set()
    acked: list[str] = []
    local_deliveries: list[dict] = []
    budget = files.Budget()
    ordered = files.failed_last(bus, envs)
    refreshed_presence = False

    for idx, raw in enumerate(ordered):
        if renew is not None and not renew():
            retry_envs.extend(ordered[idx:])
            bus.log("pull_stopped", why="lock lost")
            break
        try:
            env = validate_envelope(raw)
        except (BusError, KeyError, TypeError, ValueError) as e:
            bus.log("bad_envelope", error=str(e)[:200])
            if isinstance(raw, dict) and isinstance(raw.get("id"), str) and raw["id"]:
                acked.append(raw["id"])
            rejected += 1
            continue
        if env["to_device"] != my_dev:
            skipped += 1
            continue
        if allowed is not None and env["from_device"] not in allowed:
            bus.log("envelope_untrusted_device", id=env["id"], from_device=env["from_device"], kind=env["kind"])
            acked.append(env["id"])
            rejected += 1
            continue
        try:
            policy.check_envelope_recipient_device(env, allow_authority_task_to=is_task_auth_node)
        except BusError as e:
            bus.log("bad_envelope", id=env["id"], error=str(e)[:200])
            acked.append(env["id"])
            rejected += 1
            continue

        kind = env["kind"]
        try:
            env, peer_tier = _enforce_local_peer_policy(bus, my_dev, peer_pols, env)
        except policy.PolicyError as e:
            if not refreshed_presence and "expose='team'" in str(e) and relay_name != "hub-local":
                refreshed_presence = True
                try:
                    sync_remote_presence(bus, relay, allow_devices=allowed)
                    env, peer_tier = _enforce_local_peer_policy(bus, my_dev, peer_pols, env)
                except (RelayOffline, policy.PolicyError) as e2:
                    if isinstance(e2, policy.PolicyError):
                        e = e2
                else:
                    e = None
            if e is not None:
                err_msg = str(e)[:300]
                bus.log("envelope_policy_denied", id=env["id"], from_device=env["from_device"],
                        kind=kind, error=err_msg)
                with bus.tx():
                    if bus.seen_envelope(env["id"], env.get("op_id")) is None:
                        if kind == "file":
                            local_deliveries += files.refuse(bus, env, err_msg)
                            bus.record_seen_envelope(env["id"], None, None, ttl_sec=env["ttl_sec"])
                            files.clear_pending_env(bus, env["payload"]["file"]["id"])
                        elif kind in ("task_create_req", "task_claim_req", "task_update_req",
                                      "task_cancel_req", "task_reassign_req"):
                            bus.record_seen_envelope(env["id"], env.get("op_id"),
                                                     result={"error": err_msg}, ttl_sec=env["ttl_sec"])
                            bus.enqueue_outbox(make_envelope(
                                kind="ack", from_device=my_dev, to_device=env["from_device"],
                                sender=f"{my_dev}/bus", recipient=env["from"],
                                payload={"ok": False, "op_id": env.get("op_id"), "error": err_msg},
                                task=env.get("task"), ttl_sec=bus.settings.message_ttl,
                            ))
                        else:
                            bus.record_seen_envelope(env["id"], env.get("op_id"), None, ttl_sec=env["ttl_sec"])
                acked.append(env["id"])
                rejected += 1
                continue
        if kind == "file":
            seen_file_ids.add(env["payload"]["file"]["id"])
            done = _apply_file(bus, relay, env, budget, renew, local_deliveries)
            if done is None:
                retry_envs.append(raw)
                skipped += 1
                continue
            if done == "pending":
                skipped += 1
                continue
            acked.append(env["id"])
            applied += done == "applied"
            duplicates += done == "duplicate"
            rejected += done == "rejected"
            continue
        try:
            # Fetch & verify any blob outside the SQLite write transaction.
            blob_bytes = _fetch_blob(relay, env.get("blob")) if kind in (
                "task_sync", "task_update_req"
            ) else None
        except RelayOffline:
            retry_envs.append(raw)
            skipped += 1
            continue
        except BusError as e:
            bus.log("bad_blob", id=env["id"], kind=kind, error=str(e)[:200])
            acked.append(env["id"])
            rejected += 1
            continue

        try:
            if kind == "message":
                _check_message_origin(env)
                _, local_to = parse_peer_address(env["to"], allow_user=True)
                tref = env.get("task")
                head = f"{header(env['from'], tref)} "
                text = env["payload"]["text"]
                want_wake = env["payload"].get("wake", True)
                raw_urg = env["payload"].get("urgent")
                is_notice = bool(env["payload"].get("notice", False))
                lead_update = env["payload"].get("lead_update")
                is_urg = True if (raw_urg is None or lead_update is not None) else bool(raw_urg)
                body = head + text
                m = None
                batched = False
                with bus.tx():
                    seen = bus.seen_envelope(env["id"], env.get("op_id"))
                    if seen is not None:
                        status = _replay_seen(bus, my_dev, env, seen)
                    else:
                        deliver_msg = True
                        if lead_update is not None:
                            deliver_msg = _apply_lead_update(bus, env["from_device"], local_to, lead_update)
                        if deliver_msg and not local_to.startswith("user:"):
                            # A lead change travels for days (an offline device); its local notice does not.
                            ttl = env["ttl_sec"] if lead_update is None else min(env["ttl_sec"], bus.settings.message_ttl)
                            mir = bus.task_by_global_id(tref) if tref else None
                            wake_after = None
                            if want_wake and not is_urg:
                                # Only defer behind an ALREADY delivered wake or an older batch outside this pull;
                                # multiple fresh messages in the same pull_and_apply batch coalesce immediately below!
                                window = float(bus.settings.wake_batch_s)
                                if window > 0:
                                    t_now = bus.now()
                                    already_ids = [x["id"] for x in local_deliveries if x["recipient"] == local_to]
                                    if not already_ids:
                                        batched, wake_after = bus.should_batch_wake(local_to, now=t_now)
                            m = bus.add_message(env["from"], local_to, body,
                                                task_id=mir["id"] if mir else None,
                                                limit=MAX_MESSAGE_CHARS + len(head), ttl_sec=ttl,
                                                state="queued" if want_wake else "passive",
                                                task_ref=tref, urgent=is_urg, wake_after=wake_after,
                                                notice=is_notice)
                        bus.record_seen_envelope(env["id"], None, None, ttl_sec=env["ttl_sec"])
                        status = "applied"
                if status == "duplicate":
                    duplicates += 1
                elif status == "replayed":
                    replayed += 1
                else:
                    if m is not None and want_wake and not batched:
                        local_deliveries.append(m)
                    applied += 1
                acked.append(env["id"])

            elif kind == "task_sync":
                snap = env["payload"]
                gid_dev, _ = parse_task_ref(snap["global_id"])
                if snap["authority"] != env["from_device"] or gid_dev != env["from_device"]:
                    raise BusError(f"task_sync authority {snap['authority']!r} / id {snap['global_id']!r} "
                                   f"does not match sender device {env['from_device']!r}")
                dep_msgs: list[dict] = []
                with bus.tx():
                    seen = bus.seen_envelope(env["id"], env.get("op_id"))
                    if seen is not None:
                        status = _replay_seen(bus, my_dev, env, seen)
                    else:
                        t_mir, did_apply = bus.upsert_mirror_task(snap, report_data=blob_bytes)
                        bus.record_seen_envelope(env["id"], env.get("op_id"), None, ttl_sec=env["ttl_sec"])
                        if did_apply and t_mir["state"] in FINAL_TASK_STATES:
                            from . import ops as _ops
                            for dep_id in bus.unstarted_task_ids():
                                dep = bus.task(dep_id)
                                if t_mir["id"] in dep["after"] or (
                                    t_mir.get("global_id") and t_mir["global_id"] in dep["after"]
                                ):
                                    ev = _ops._start(bus, dep)
                                    if ev and ev[2]:
                                        dep_msgs.append(ev[2])
                        status = "applied"
                if status == "duplicate":
                    duplicates += 1
                elif status == "replayed":
                    replayed += 1
                else:
                    local_deliveries.extend(dep_msgs)
                    applied += 1
                acked.append(env["id"])

            elif kind in ("task_create_req", "task_claim_req", "task_update_req",
                          "task_cancel_req", "task_reassign_req"):
                report_text = blob_bytes.decode("utf-8", errors="replace") if blob_bytes is not None else None
                local_notices: list[dict] = []
                try:
                    with bus.tx():
                        seen = bus.seen_envelope(env["id"], env.get("op_id"))
                        if seen is not None:
                            status = _replay_seen(bus, my_dev, env, seen)
                        else:
                            from . import ops as _ops
                            notify_update = False
                            if kind == "task_create_req":
                                p = env["payload"]
                                creator_actor = _check_actor_origin(p["creator"], env, "creator")
                                t = bus._create_task(creator_actor, p.get("to"), p["title"],
                                                     p.get("body", ""), p.get("after", ()))
                                gid = f"{my_dev}/{t['id']}"
                                t = bus.set_task_global_id(t["id"], gid, my_dev)
                                if p.get("has_files"):
                                    bus.meta_set(f"task_has_files:{t['id']}", "1")
                                # Wake assignee if dependencies are already ready, or report broken deps.
                                dstate, _ = bus.deps_state(t)
                                if t.get("assignee") and dstate == "ready":
                                    if is_remote_address(t["assignee"], my_dev):
                                        enqueue_remote_start(bus, t)
                                    else:
                                        a_loc, _ = _ops._split_recipient(bus, t["assignee"])
                                        if a_loc is not None and bus.reserve_wake(t["id"]):
                                            head = f"{header(t['creator'], gid)} "
                                            local_notices.append(bus.add_message(
                                                t["creator"], a_loc,
                                                head + _remote_wake_text(gid, t["title"]),
                                                task_id=t["id"], limit=MAX_MESSAGE_CHARS + len(head),
                                                task_ref=gid,
                                            ))
                                elif dstate == "broken":
                                    ev = _ops._start(bus, t)
                                    if ev and ev[2]:
                                        local_notices.append(ev[2])
                            else:
                                gid = env["task"]
                                t_row = bus.task_by_global_id(gid)
                                if t_row is None:
                                    auth_dev, num = parse_task_ref(gid)
                                    if auth_dev != my_dev:
                                        raise BusError(f"task {gid} authority is {auth_dev}, not {my_dev}")
                                    t_row = bus.task(num)
                                if (t_row.get("authority") or "local") not in ("local", my_dev):
                                    raise BusError(f"task {gid} authority is {t_row.get('authority')}, not {my_dev}")
                                if kind == "task_claim_req":
                                    worker_actor = _check_actor_origin(env["payload"]["worker"], env, "worker")
                                    t = bus._claim_task(t_row["id"], worker_actor)
                                elif kind == "task_update_req":
                                    worker_actor = _check_actor_origin(env["payload"]["worker"], env, "worker")
                                    upd_state = env["payload"]["state"]
                                    upd_urg_raw = env["payload"].get("urgent")
                                    upd_urg = (
                                        (upd_state in ("blocked", "failed"))
                                        if upd_urg_raw is None else bool(upd_urg_raw)
                                    )
                                    t = bus._update_task(
                                        t_row["id"], worker_actor, upd_state,
                                        env["payload"].get("note", ""), report=report_text,
                                    )
                                    notify_update = (upd_state in NOTIFY_STATES) or (
                                        upd_state == "running" and upd_urg_raw is True
                                    )
                                elif kind == "task_cancel_req":
                                    actor = _check_actor_origin(env["payload"]["actor"], env, "actor")
                                    note_txt = env["payload"].get("note", "")
                                    can_admin = _ops._actor_may_manage_task(
                                        bus, actor, t_row, allow_lead=(peer_tier == "owner"),
                                    )
                                    t = bus.cancel_task(t_row["id"], actor, note_txt, admin=can_admin)
                                    loc_own, rem_own = _ops._split_recipient(bus, t_row.get("owner"))
                                    if loc_own is not None:
                                        local_notices.append(delivery.queue_message(
                                            bus, actor, loc_own,
                                            f"task {gid} cancelled by {actor}: {note_txt or '(no note)'}. Stop work on it.",
                                            task_id=t["id"], cut=True, task_ref=gid,
                                        ))
                                    elif rem_own is not None:
                                        nsender = _envelope_sender(actor, my_dev)
                                        enqueue_remote_message(
                                            bus, nsender, rem_own,
                                            f"task {gid} cancelled by {actor}: {note_txt or '(no note)'}. Stop work on it.",
                                            task=gid, cut=True,
                                        )
                                else:  # task_reassign_req
                                    p = env["payload"]
                                    actor = _check_actor_origin(p["actor"], env, "actor")
                                    if not _ops._actor_may_manage_task(
                                        bus, actor, t_row, allow_lead=(peer_tier == "owner"),
                                    ):
                                        raise BusError(f"only the creator ({t_row['creator']}) or worker lead can reassign task {gid}")
                                    if t_row["state"] in FINAL_TASK_STATES:
                                        raise BusError(f"task {gid} is already {t_row['state']}")
                                    if t_row["state"] != "queued" and not p.get("force"):
                                        raise BusError(f"task {gid} is {t_row['state']}: add --force to reassign")
                                    to_norm, to_rem = _ops._normalize_reassign_to(bus, p["to"])
                                    att_fids = bus.task_file_ids(t_row["id"])
                                    has_att = bool(att_fids or bus.meta_get(f"task_has_files:{t_row['id']}") == "1")
                                    local_copies_ok = bool(att_fids) and all(files.has_valid_copy(bus, fid) for fid in att_fids)
                                    if has_att and not local_copies_ok:
                                        raise BusError(
                                            f"cannot reassign task {gid} with attachments from {my_dev} without local file copies: "
                                            "cancel it and create a new task with files=[...]"
                                        )
                                    if t_row["state"] == "queued":
                                        t = bus.reassign_queued(t_row["id"], to_norm)
                                        if local_copies_ok:
                                            files.reassign_task_files(bus, t_row, to_norm)
                                        if t_row.get("assignee") and is_remote_address(t_row["assignee"], my_dev):
                                            old_dev, _ = parse_address(t_row["assignee"], allow_device=True)
                                            enqueue_authoritative_sync(bus, t, extra_device=old_dev)
                                        if bus.deps_state(t)[0] == "ready":
                                            if to_rem:
                                                enqueue_remote_start(bus, t)
                                            else:
                                                a_loc, _ = _ops._split_recipient(bus, to_norm)
                                                if a_loc is not None and bus.reserve_wake(t["id"]):
                                                    head = f"{header(t['creator'], gid)} "
                                                    local_notices.append(bus.add_message(
                                                        t["creator"], a_loc,
                                                        head + _remote_wake_text(gid, t["title"]),
                                                        task_id=t["id"], limit=MAX_MESSAGE_CHARS + len(head),
                                                        task_ref=gid,
                                                    ))
                                    else:
                                        cancel_note = f"reassigned to {p['to']} by {actor}"
                                        t_canc = bus.cancel_task(t_row["id"], actor, cancel_note, admin=True)
                                        loc_own, rem_own = _ops._split_recipient(bus, t_row.get("owner"))
                                        if loc_own is not None:
                                            local_notices.append(delivery.queue_message(
                                                bus, actor, loc_own,
                                                f"task {gid} cancelled by {actor}: {cancel_note}. Stop work on it.",
                                                task_id=t_canc["id"], cut=True, task_ref=gid,
                                            ))
                                        elif rem_own is not None:
                                            enqueue_remote_message(
                                                bus, _envelope_sender(actor, my_dev), rem_own,
                                                f"task {gid} cancelled by {actor}: {cancel_note}. Stop work on it.",
                                                task=gid, cut=True,
                                            )
                                        enqueue_authoritative_sync(bus, t_canc, extra_device=env["from_device"])
                                        for dep_id in bus.unstarted_task_ids():
                                            dep = bus.task(dep_id)
                                            if t_canc["id"] in dep["after"]:
                                                ev_d = _ops._start(bus, dep)
                                                if ev_d and ev_d[2]:
                                                    local_notices.append(ev_d[2])
                                        copy = bus._create_task(
                                            t_row["creator"], to_norm, t_row["title"],
                                            (t_row["body"] + "\n\n").lstrip()
                                            + f"(Reassigned from task {gid}, which was {t_row['state']}.)",
                                            (),
                                        )
                                        copy_gid = f"{my_dev}/{copy['id']}"
                                        t = bus.set_task_global_id(copy["id"], copy_gid, my_dev)
                                        if local_copies_ok:
                                            files.reassign_task_files(bus, t_row, to_norm, new_task_id=t["id"])
                                        elif has_att:
                                            bus.meta_set(f"task_has_files:{t['id']}", "1")
                                        gid = copy_gid
                                        if to_rem:
                                            enqueue_remote_start(bus, t)
                                        else:
                                            a_loc, _ = _ops._split_recipient(bus, to_norm)
                                            if a_loc is not None and bus.reserve_wake(t["id"]):
                                                head = f"{header(t['creator'], gid)} "
                                                local_notices.append(bus.add_message(
                                                    t["creator"], a_loc,
                                                    head + _remote_wake_text(gid, t["title"]),
                                                    task_id=t["id"], limit=MAX_MESSAGE_CHARS + len(head),
                                                    task_ref=gid,
                                                ))

                            resp_blob = _report_blob_for_task(bus, t)
                            snap = _task_snapshot(bus, t)
                            bus.record_seen_envelope(
                                env["id"], env.get("op_id"),
                                result={"snapshot": snap, "blob": resp_blob},
                                ttl_sec=env["ttl_sec"],
                            )
                            # Enqueue authoritative task_sync + report blob BEFORE any completion wake message.
                            enqueue_authoritative_sync(bus, t, blob=resp_blob, extra_device=env["from_device"])

                            if notify_update:
                                loc_cr, rem_cr = _ops._split_recipient(bus, t["creator"])
                                ntext = _short_notice(gid, t["state"], t.get("note") or "", t.get("report_path"))
                                eff_upd_urg = (
                                    upd_urg if kind == "task_update_req"
                                    else (t["state"] in ("blocked", "failed"))
                                )
                                if loc_cr is not None:
                                    head = f"{header(t['owner'], gid)} "
                                    n_batched = False
                                    n_wake_after = None
                                    if not eff_upd_urg:
                                        n_batched, n_wake_after = bus.should_batch_wake(loc_cr)
                                    n_msg = bus.add_message(
                                        t["owner"], loc_cr, head + ntext, task_id=t["id"],
                                        limit=MAX_MESSAGE_CHARS + len(head), task_ref=gid,
                                        urgent=eff_upd_urg, wake_after=n_wake_after, notice=True,
                                    )
                                    if not n_batched:
                                        local_notices.append(n_msg)
                                elif rem_cr is not None:
                                    nsender = _envelope_sender(t["owner"], my_dev)
                                    ntext_r = _short_notice(gid, t["state"], t.get("note") or "")
                                    if nsender != t["owner"]:
                                        ntext_r = f"(by {t['owner']}) {ntext_r}"
                                    bus.enqueue_outbox(make_envelope(
                                        kind="message", from_device=my_dev, to_device=rem_cr.split("/", 1)[0],
                                        sender=nsender, recipient=rem_cr,
                                        payload={"text": ntext_r, "urgent": eff_upd_urg, "notice": True},
                                        task=gid, ttl_sec=bus.settings.message_ttl,
                                    ))

                            # Wake or report stuck dependent tasks if this task ended.
                            if t["state"] in FINAL_TASK_STATES:
                                for dep_id in bus.unstarted_task_ids():
                                    dep = bus.task(dep_id)
                                    if t["id"] in dep["after"]:
                                        ev_dep = _ops._start(bus, dep)
                                        if ev_dep and ev_dep[2]:
                                            local_notices.append(ev_dep[2])
                            status = "applied"
                except BusError as e:
                    # Permanent request rejection: record in seen_envelopes, send rejection ack, stop retrying.
                    err_msg = str(e)[:300]
                    with bus.tx():
                        bus.record_seen_envelope(env["id"], env.get("op_id"),
                                                 result={"error": err_msg}, ttl_sec=env["ttl_sec"])
                        bus.enqueue_outbox(make_envelope(
                            kind="ack", from_device=my_dev, to_device=env["from_device"],
                            sender=f"{my_dev}/bus", recipient=env["from"],
                            payload={"ok": False, "op_id": env.get("op_id"), "error": err_msg},
                            task=env.get("task"), ttl_sec=bus.settings.message_ttl,
                        ))
                    bus.log("envelope_rejected", id=env["id"], kind=kind, error=err_msg)
                    rejected += 1
                    acked.append(env["id"])
                    continue

                if status == "duplicate":
                    duplicates += 1
                elif status == "replayed":
                    replayed += 1
                else:
                    local_deliveries.extend(local_notices)
                    applied += 1
                acked.append(env["id"])

            elif kind == "ack":
                p = env.get("payload") or {}
                log_rejected = False
                with bus.tx():
                    seen = bus.seen_envelope(env["id"], None)
                    if seen is not None:
                        duplicates += 1
                    else:
                        bus.record_seen_envelope(env["id"], None, p, ttl_sec=env["ttl_sec"])
                        applied += 1
                        bad = files.apply_receipt(bus, env)
                        if bad and routable(bad["sender"]):
                            local_deliveries.append(delivery.queue_message(
                                bus, "bus", bad["sender"], f"file {bad['id']} {bad['name']} for {bad['recipient']} "
                                f"was refused by {env['from_device']}: {bad['error']}", cut=True))
                        elif not bad and p.get("ok") is False and not p.get("file"):
                            matched, rcpt, local_tid = _rejected_ack_recipient(bus, my_dev, env)
                            if matched:
                                log_rejected = True
                                if rcpt is not None:
                                    err_txt = str(p.get("error") or "request rejected")[:300]
                                    t_label = f" {env['task']}" if env.get("task") else ""
                                    local_deliveries.append(delivery.queue_message(
                                        bus, "bus", rcpt,
                                        f"remote task{t_label} request rejected by {env['from_device']}: {err_txt}",
                                        task_id=local_tid, cut=True,
                                    ))
                if log_rejected:
                    bus.log(
                        "remote_task_rejected",
                        id=env["id"],
                        from_device=env["from_device"],
                        task=env.get("task"),
                        op_id=p.get("op_id"),
                        error=str(p.get("error") or "")[:300],
                    )
                acked.append(env["id"])

        except BusError as e:
            bus.log("envelope_error", id=env["id"], kind=kind, error=str(e)[:200])
            acked.append(env["id"])
            rejected += 1
            continue

    if not retry_envs or (renew is None or renew()):
        r_acks, r_app, r_rej, r_msgs = files.resume_receiving(
            bus, relay, budget, renew=renew, skip_ids=seen_file_ids,
            allow_devices=allowed, peer_policies=peer_pols,
        )
        acked.extend(r_acks)
        applied += r_app
        rejected += r_rej
        local_deliveries.extend(r_msgs)

    if acked:
        try:
            relay.ack(acked)
        except RelayOffline:
            pass
    adjust = getattr(relay, "adjust_cursor", None)
    if adjust is not None:
        safe_cursor = adjust(new_cursor, retry_envs)
    else:
        safe_cursor = None if retry_envs else new_cursor
    if safe_cursor is not None:
        bus.relay_cursor_set(relay_name, safe_cursor)

    delivery.deliver_coalesced_list(bus, local_deliveries, deliver=deliver, gate=renew)

    return {"applied": applied, "duplicates": duplicates, "replayed": replayed,
            "rejected": rejected, "skipped": skipped, "offline": False}


_FILE_LIMIT_TTL = 300.0


def _cached_relay_file_limit(bus: Bus, relay: Relay) -> int | None:
    now = bus.now()
    fn = getattr(relay, "file_limit", None)
    if fn is None:
        return None
    fn_key = getattr(fn, "__func__", fn)
    cached = getattr(relay, "_bus_file_limit_cache", None)
    if isinstance(cached, tuple) and len(cached) == 3 and cached[0] == fn_key and now < cached[1]:
        return cached[2]
    limit = relay.file_limit()
    try:
        relay._bus_file_limit_cache = (fn_key, now + _FILE_LIMIT_TTL, limit)
    except AttributeError:
        pass
    return limit


MAX_TITLE_CHARS = 120


def _presence_exclude_dirs(bus: Bus) -> tuple[list[Path], bool]:
    """Return `(exclude_dirs, ok)` from `<bus_dir>/config.json`. Fails closed (`ok=False`) on missing/invalid config."""
    cfg_file = Path(bus.root) / "config.json"
    if not cfg_file.is_file():
        return [], False
    try:
        cfg = json.loads(cfg_file.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return [], False
    if not isinstance(cfg, dict):
        return [], False
    if "presence" not in cfg:
        return [], True
    pcfg = cfg.get("presence")
    if not isinstance(pcfg, dict) or set(pcfg) - {"exclude_dirs"}:
        return [], False
    raw = pcfg.get("exclude_dirs", [])
    if not isinstance(raw, list):
        return [], False
    out: list[Path] = []
    for item in raw:
        if not isinstance(item, str) or not item.strip():
            return [], False
        p = Path(item).expanduser()
        if not p.is_absolute():
            return [], False
        try:
            out.append(p.resolve())
        except OSError:
            out.append(p)
    return out, True


def _cwd_excluded(cwd: str | None, exclude_dirs: list[Path]) -> bool:
    if not exclude_dirs:
        return False
    if not cwd or not isinstance(cwd, str):
        return True  # fail closed: withhold unknown-cwd sessions when exclusions are configured
    p = Path(cwd).expanduser()
    if not p.is_absolute():
        return True  # fail closed: never resolve relative paths against the daemon's cwd
    try:
        cpath = p.resolve()
    except OSError:
        return True
    for ex in exclude_dirs:
        if cpath == ex or ex in cpath.parents:
            return True
    return False


def _adapter_title(bus: Bus, kind: str, native_id: str) -> str | None:
    try:
        ad = delivery.adapters.get(kind)
    except BusError:
        return None
    fn = getattr(ad, "title_native", None)
    if callable(fn):
        try:
            t = fn(bus, native_id)
            return t.strip()[:MAX_TITLE_CHARS] if isinstance(t, str) and t.strip() else None
        except Exception:
            return None
    if kind == "codex":
        try:
            row = ad.thread_row(native_id) or {}
            t = row.get("title")
            return t.strip()[:MAX_TITLE_CHARS] if isinstance(t, str) and t.strip() else None
        except Exception:
            return None
    return None


def _unjoined_presence_entries(bus: Bus, bound_keys: set[tuple[str, str]],
                               live_fn=None, *, include_native_id: bool = False,
                               exclude_info: tuple[list[Path], bool] | None = None) -> list[dict]:
    """Collect unjoined live local sessions for owner-visible cross-device search (opt-in)."""
    from . import ops as _ops_mod
    from .address import TARGET_RE
    exclude_dirs, cfg_ok = _presence_exclude_dirs(bus) if exclude_info is None else exclude_info
    if not cfg_ok:
        bus.log("presence_config_error", detail="skipping unjoined presence due to unreadable or invalid config")
        return []
    live = live_fn() if live_fn is not None else _ops_mod.discover_live_sessions(bus)
    if not isinstance(live, list):
        return []
    # Count live Claude session names so duplicate names fall back to unambiguous sessionId.
    claude_name_counts: dict[str, int] = {}
    for s in live:
        if isinstance(s, dict) and s.get("kind") == "claude":
            nm = s.get("name")
            if isinstance(nm, str) and nm:
                claude_name_counts[nm] = claude_name_counts.get(nm, 0) + 1
    out: list[dict] = []
    seen_addr: set[str] = set()
    for s in live:
        if not isinstance(s, dict):
            continue
        kind = s.get("kind")
        native_id = s.get("native_id")
        if not isinstance(kind, str) or not isinstance(native_id, str) or not native_id:
            continue
        if (kind, native_id) in bound_keys:
            continue
        cwd = s.get("cwd") if isinstance(s.get("cwd"), str) else None
        if _cwd_excluded(cwd, exclude_dirs):
            continue
        wakeable = bool(s.get("has_token", True))
        title = None
        state = None
        model = None
        if kind == "claude":
            nm = s.get("name") if isinstance(s.get("name"), str) and s.get("name").strip() else None
            if nm and claude_name_counts.get(nm, 0) == 1 and TARGET_RE["claude"].fullmatch(nm):
                target = nm
            elif TARGET_RE["claude"].fullmatch(native_id):
                target = native_id
            else:
                continue
            title = nm[:MAX_TITLE_CHARS] if nm else None
            state = s.get("state") if isinstance(s.get("state"), str) and s.get("state") else "live"
            try:
                model = delivery.adapters.claude.model_native(bus, native_id)
            except Exception:
                model = None
        elif kind == "codex":
            if not TARGET_RE["codex"].fullmatch(native_id):
                continue
            target = native_id
            title = _adapter_title(bus, "codex", native_id)
            state = "?"
            try:
                model = delivery.adapters.codex.model_native(bus, native_id)
            except Exception:
                model = None
        elif kind == "agy":
            if not TARGET_RE["agy"].fullmatch(native_id):
                continue
            target = native_id
            title = _adapter_title(bus, "agy", native_id)
            try:
                state = delivery.adapters.agy.state_native(bus, native_id)
            except Exception:
                state = None
            if not state:
                state = "live" if wakeable else "no token"
            try:
                model = delivery.adapters.agy.model_native(bus, native_id)
            except Exception:
                model = None
        else:
            continue
        addr = f"{kind}:{target}"
        if addr in seen_addr:
            continue
        seen_addr.add(addr)
        entry = {
            "address": addr,
            "kind": kind,
            "role": "",
            "lead": None,
            "cwd": cwd,
            "state": state,
            "model": model,
            "team_name": None,
            "expose": "local",  # defense-in-depth: older hubs also hide expose='local' from non-owner viewers
            "joined": False,
            "wakeable": wakeable,
            "title": title,
        }
        if include_native_id:
            entry["_native_id"] = native_id
        out.append(entry)
    return out


def publish_local_presence(bus: Bus, relay: Relay, state_fn=None, live_fn=None) -> dict:
    """Publish live local nodes to `relay` with a fresh `pub_id` so unchanged records do not renew TTL."""
    my_dev = _require_enabled(bus)
    tier_filtered_relay = bool(getattr(relay, "filters_presence_by_tier", False))
    allow_owner_metadata = bool(bus.settings.publish_unjoined and tier_filtered_relay)
    exclude_info = _presence_exclude_dirs(bus) if allow_owner_metadata else ([], False)
    exclude_dirs, cfg_ok = exclude_info
    sessions = []
    node_exposures: dict[str, dict] = {}
    bound_keys: set[tuple[str, str]] = set()
    for n in bus.nodes():
        bound_keys.add((n["kind"], n["native_id"]))
        raw_lead = n.get("lead")
        lead_val = (raw_lead if "/" in raw_lead else f"{my_dev}/@{raw_lead}") if raw_lead else None
        exp_val = n.get("expose") or "all"
        node_exposures[f"@{n['name']}"] = {"expose": exp_val, "role": n["role"], "lead": lead_val}
        st = state_fn(n) if state_fn is not None else delivery.node_state(bus, n)
        if st is None:
            continue
        team_val = n.get("team_name")
        if not team_val and raw_lead and "/" not in raw_lead:
            lnode = bus.node(raw_lead)
            if lnode is not None:
                team_val = lnode.get("team_name")
        pub_title = (
            _adapter_title(bus, n["kind"], n["native_id"])
            if (allow_owner_metadata and cfg_ok and not _cwd_excluded(n.get("cwd"), exclude_dirs))
            else None
        )
        sessions.append({
            "address": f"@{n['name']}",
            "kind": n["kind"],
            "role": n["role"],
            "lead": lead_val,
            "cwd": n.get("cwd"),
            "state": st,
            "model": delivery.node_model(bus, n),
            "team_name": team_val,
            "expose": exp_val,
            "joined": True,
            "wakeable": st != "no token",
            "title": pub_title,
        })
    if allow_owner_metadata:
        sessions.extend(_unjoined_presence_entries(bus, bound_keys, live_fn=live_fn, exclude_info=exclude_info))
    rec = {
        "device": my_dev,
        "pub_id": str(uuid.uuid4()),
        "sessions": sessions,
        "node_exposures": node_exposures,
        "caps": [files.CAP],
    }
    relay.publish_presence(rec)
    limit = _cached_relay_file_limit(bus, relay)
    want_max = str(-1 if limit is None else int(limit))
    if bus.meta_get("relay_file_max") != want_max:
        bus.meta_set("relay_file_max", want_max)
    return rec


def sync_remote_presence(bus: Bus, relay: Relay, allow_devices: set[str] | list[str] | None = None) -> int:
    """Pull peer presence snapshots from `relay`. Only refreshes `expires_at` when `pub_id` is new."""
    my_dev = _require_enabled(bus)
    allowed = set(allow_devices) if allow_devices else None
    peers = relay.list_presence()
    if not isinstance(peers, dict):
        return 0
    count = 0
    for dev, rec in peers.items():
        if dev == my_dev or not isinstance(rec, dict):
            continue
        if allowed is not None and dev not in allowed:
            continue
        pub_id = rec.get("pub_id")
        meta_key = f"presence_pub:{dev}"
        if pub_id is not None and bus.meta_get(meta_key) == str(pub_id):
            continue  # unchanged record: do not extend stale presence indefinitely
        raw_sessions = rec.get("sessions")
        if raw_sessions is None:
            raw_sessions = []
        if not isinstance(raw_sessions, list):
            bus.log("bad_presence", device=dev, error="sessions is not a list")
            continue
        valid_sessions = [
            s for s in raw_sessions
            if isinstance(s, dict) and isinstance(s.get("address"), str) and s["address"].strip()
        ]
        if len(valid_sessions) != len(raw_sessions):
            bus.log("bad_presence_session", device=dev, dropped=len(raw_sessions) - len(valid_sessions))
        bus.upsert_remote_presence(dev, valid_sessions)
        caps = rec.get("caps")
        bus.meta_set(f"device_caps:{dev}", json.dumps([c for c in caps if isinstance(c, str)][:20]
                                                      if isinstance(caps, list) else []))
        if pub_id is not None:
            bus.meta_set(meta_key, str(pub_id))
        count += len(valid_sessions)
    return count

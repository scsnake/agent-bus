"""Cross-device Phase 1 sync engine: authority/mirror tasks, outbox, blobs, and presence (DESIGN.md 9.7, 9.8).

All cross-device traffic stays off unless `settings.cross_device` is True. Local session tokens never leave
their device; only validated v1 envelopes and sha256-verified report blobs cross a `Relay`.
"""
import json
import os
import uuid
from pathlib import Path

from . import delivery, files, oslayer
from .address import format_address, header, is_node, is_remote_address, parse_address, parse_task_ref, routable
from .delivery import CUT_MARK
from .envelope import blob_meta, make_envelope, validate_envelope, verify_blob
from .relay.base import Relay, RelayOffline
from .store import MAX_MESSAGE_CHARS, Bus, BusError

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
    if not addr or addr == "bus" or addr.startswith("user:"):
        return addr
    dev, local = parse_address(addr, allow_device=True)
    return format_address(dev or device, local)


def _check_actor_origin(actor: str, env: dict, label: str) -> None:
    """Bind a request's actor (worker/creator/actor) to the envelope's sender and originating device."""
    if actor != env["from"]:
        raise BusError(f"{label} {actor!r} does not match envelope sender {env['from']!r}")
    if actor == "bus" or actor.startswith("user:"):
        return
    dev, _ = parse_address(actor, allow_device=True)
    if dev != env["from_device"]:
        raise BusError(f"{label} {actor!r} does not belong to originating device {env['from_device']!r}")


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
    dev, _ = parse_address(sender, allow_device=True)
    if dev != env["from_device"]:
        raise BusError(f"message sender {sender!r} does not belong to originating device {env['from_device']!r}")


def _envelope_sender(addr: str | None, my_dev: str) -> str:
    """Return `addr` when it belongs to `my_dev` or is `user:*`, else `f'{my_dev}/bus'`."""
    if not addr or addr == "bus" or addr == f"{my_dev}/bus":
        return f"{my_dev}/bus"
    if addr.startswith("user:"):
        return addr
    dev, _ = parse_address(addr, allow_device=True)
    return addr if dev == my_dev else f"{my_dev}/bus"


def _task_snapshot(bus: Bus, t: dict) -> dict:
    return {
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
        "after": list(t.get("after") or []),
    }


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
    for field in ("assignee", "owner", "creator"):
        addr = t.get(field)
        if addr and is_remote_address(addr, my_dev):
            dev, _ = parse_address(addr, allow_device=True)
            if dev and dev != my_dev:
                targets[dev] = addr
    for dev, rcpt in targets.items():
        bus.enqueue_outbox(make_envelope(
            kind="task_sync", from_device=my_dev, to_device=dev,
            sender=f"{my_dev}/bus", recipient=rcpt,
            payload=snap, task=gid, ttl_sec=bus.settings.message_ttl, blob=blob,
        ))


# ---------- outbound cross-device operations ----------

def send_remote_message(bus: Bus, sender: str, to: str, text: str, task: str | None = None,
                        ttl_sec: float | None = None, wake: bool = True, cut: bool = False,
                        lead_update: dict | None = None) -> dict:
    """Queue a cross-device message envelope in `outbox`."""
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
    with bus.tx():
        return bus.enqueue_outbox(env)


def create_remote_task(bus: Bus, creator: str, to: str, title: str, body: str = "", after=(),
                       authority: str | None = None, op_id: str | None = None) -> dict:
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
        env = make_envelope(
            kind="task_create_req",
            from_device=my_dev,
            to_device=auth,
            sender=creator_q,
            recipient=f"{auth}/bus",
            payload={"creator": creator_q, "to": to, "title": title, "body": body, "after": list(after or ())},
            ttl_sec=bus.settings.message_ttl,
            op_id=op_id or str(uuid.uuid4()),
        )
        with bus.tx():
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


def claim_remote_task(bus: Bus, worker: str, global_id: str, op_id: str | None = None) -> dict:
    """Queue a `task_claim_req` to the task's authority device (idempotent via `op_id`)."""
    my_dev = _require_enabled(bus)
    t = bus.task_by_global_id(global_id)
    if t is None:
        raise BusError(f"no mirror task {global_id}")
    auth = t["authority"]
    if auth in ("local", my_dev):
        raise BusError(f"task {global_id} is local to this device: claim it directly")
    worker_q = _qualify(worker, my_dev)
    env = make_envelope(
        kind="task_claim_req", from_device=my_dev, to_device=auth,
        sender=worker_q, recipient=f"{auth}/bus",
        payload={"worker": worker_q}, task=global_id,
        ttl_sec=bus.settings.message_ttl, op_id=op_id or str(uuid.uuid4()),
    )
    with bus.tx():
        return bus.enqueue_outbox(env)


def update_remote_task(bus: Bus, worker: str, global_id: str, state: str, note: str = "",
                       report: str | None = None, op_id: str | None = None) -> dict:
    """Queue a `task_update_req` (and local report blob if given) to the task's authority device."""
    my_dev = _require_enabled(bus)
    t = bus.task_by_global_id(global_id)
    if t is None:
        raise BusError(f"no mirror task {global_id}")
    auth = t["authority"]
    if auth in ("local", my_dev):
        raise BusError(f"task {global_id} is local to this device: update it directly")
    worker_q = _qualify(worker, my_dev)
    bm = _save_blob(bus, report.encode("utf-8")) if report is not None else None
    env = make_envelope(
        kind="task_update_req", from_device=my_dev, to_device=auth,
        sender=worker_q, recipient=f"{auth}/bus",
        payload={"worker": worker_q, "state": state, "note": note},
        task=global_id, ttl_sec=bus.settings.message_ttl,
        op_id=op_id or str(uuid.uuid4()), blob=bm,
    )
    with bus.tx():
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


# ---------- relay pump: flush outbox, pull & apply inbound, presence ----------

def flush_outbox(bus: Bus, relay: Relay, limit: int = 50, renew=None) -> dict:
    """Push due outbox envelopes (uploading referenced report blobs first). Never crashes on offline relay."""
    _require_enabled(bus)
    sent = failed = 0
    file_end = files.deadline()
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
            files.upload(bus, relay, file_end, renew=renew, only=env["payload"]["file"]["id"])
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


def _apply_file(bus: Bus, relay: Relay, env: dict, end: float, renew, local_deliveries: list) -> str | None:
    """One `file` envelope: 'applied', 'duplicate', 'rejected', or None to try again in the next cycle (the
    envelope stays unacknowledged, so the relay keeps the chunks)."""
    if bus.seen_envelope(env["id"], None) is not None:
        return "duplicate"
    try:
        _check_message_origin(env)
        complete, wake = files.receive(bus, relay, env, end, renew=renew)
    except (RelayOffline, OSError) as e:
        bus.log("file_waits", id=env["payload"]["file"]["id"], error=str(e)[:200])
        return None
    except BusError as e:
        bus.log("file_refused", id=env["payload"]["file"]["id"], error=str(e)[:200])
        with bus.tx():
            files.refuse(bus, env, str(e))
            bus.record_seen_envelope(env["id"], None, None, ttl_sec=env["ttl_sec"])
        return "rejected"
    if not complete:
        return None
    with bus.tx():
        bus.record_seen_envelope(env["id"], None, None, ttl_sec=env["ttl_sec"])
        for who, text in wake:
            if routable(who):
                local_deliveries.append(delivery.queue_message(bus, "bus", who, text, cut=True))
    return "applied"


def pull_and_apply(bus: Bus, relay: Relay, deliver=None, relay_name: str = "default",
                   allow_devices: set[str] | list[str] | None = None, renew=None) -> dict:
    """Pull inbound envelopes from `relay`, deduplicate atomically inside each tx, apply, and ack."""
    my_dev = _require_enabled(bus)
    allowed = set(allow_devices) if allow_devices else None
    cursor = bus.relay_cursor_get(relay_name)
    try:
        envs, new_cursor = relay.pull(cursor)
    except RelayOffline:
        return {"applied": 0, "duplicates": 0, "replayed": 0, "rejected": 0, "skipped": 0, "offline": True}

    applied = duplicates = replayed = rejected = skipped = 0
    had_retryable = False
    acked: list[str] = []
    local_deliveries: list[dict] = []
    file_end = files.deadline()

    for raw in envs:
        if renew is not None and not renew():
            had_retryable = True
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

        kind = env["kind"]
        if kind == "file":
            done = _apply_file(bus, relay, env, file_end, renew, local_deliveries)
            if done is None:
                had_retryable = True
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
            had_retryable = True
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
                _, local_to = parse_address(env["to"], allow_device=True)
                head = f"{header(env['from'], env['task'])} "
                text = env["payload"]["text"]
                want_wake = env["payload"].get("wake", True)
                lead_update = env["payload"].get("lead_update")
                body = head + text
                m = None
                with bus.tx():
                    seen = bus.seen_envelope(env["id"], env.get("op_id"))
                    if seen is not None:
                        status = _replay_seen(bus, my_dev, env, seen)
                    else:
                        deliver_msg = True
                        if lead_update is not None:
                            deliver_msg = _apply_lead_update(bus, env["from_device"], local_to, lead_update)
                        if deliver_msg:
                            # A lead change travels for days (an offline device); its local notice does not.
                            ttl = env["ttl_sec"] if lead_update is None else min(env["ttl_sec"], bus.settings.message_ttl)
                            m = bus.add_message(env["from"], local_to, body, task_id=None,
                                                limit=MAX_MESSAGE_CHARS + len(head), ttl_sec=ttl,
                                                state="queued" if want_wake else "passive")
                        bus.record_seen_envelope(env["id"], None, None, ttl_sec=env["ttl_sec"])
                        status = "applied"
                if status == "duplicate":
                    duplicates += 1
                elif status == "replayed":
                    replayed += 1
                else:
                    if m is not None and want_wake:
                        local_deliveries.append(m)
                    applied += 1
                acked.append(env["id"])

            elif kind == "task_sync":
                snap = env["payload"]
                gid_dev, _ = parse_task_ref(snap["global_id"])
                if snap["authority"] != env["from_device"] or gid_dev != env["from_device"]:
                    raise BusError(f"task_sync authority {snap['authority']!r} / id {snap['global_id']!r} "
                                   f"does not match sender device {env['from_device']!r}")
                with bus.tx():
                    seen = bus.seen_envelope(env["id"], env.get("op_id"))
                    if seen is not None:
                        status = _replay_seen(bus, my_dev, env, seen)
                    else:
                        bus.upsert_mirror_task(snap, report_data=blob_bytes)
                        bus.record_seen_envelope(env["id"], env.get("op_id"), None, ttl_sec=env["ttl_sec"])
                        status = "applied"
                if status == "duplicate":
                    duplicates += 1
                elif status == "replayed":
                    replayed += 1
                else:
                    applied += 1
                acked.append(env["id"])

            elif kind in ("task_create_req", "task_claim_req", "task_update_req", "task_cancel_req"):
                report_text = blob_bytes.decode("utf-8", errors="replace") if blob_bytes is not None else None
                local_notice = None
                try:
                    with bus.tx():
                        seen = bus.seen_envelope(env["id"], env.get("op_id"))
                        if seen is not None:
                            status = _replay_seen(bus, my_dev, env, seen)
                        else:
                            if kind == "task_create_req":
                                p = env["payload"]
                                _check_actor_origin(p["creator"], env, "creator")
                                t = bus._create_task(p["creator"], p.get("to"), p["title"],
                                                     p.get("body", ""), p.get("after", ()))
                                gid = f"{my_dev}/{t['id']}"
                                t = bus.set_task_global_id(t["id"], gid, my_dev)
                                # Wake assignee if dependencies are already ready.
                                if t.get("assignee"):
                                    if is_remote_address(t["assignee"], my_dev):
                                        if bus.deps_state(t)[0] == "ready":
                                            enqueue_remote_start(bus, t)
                                    elif routable(t["assignee"]) and bus.deps_state(t)[0] == "ready":
                                        if bus.reserve_wake(t["id"]):
                                            head = f"{header(t['creator'], gid)} "
                                            local_notice = bus.add_message(
                                                t["creator"], t["assignee"],
                                                head + _remote_wake_text(gid, t["title"]),
                                                task_id=t["id"], limit=MAX_MESSAGE_CHARS + len(head),
                                            )
                            else:
                                gid = env["task"]
                                t_row = bus.task_by_global_id(gid)
                                if t_row is None:
                                    auth_dev, num = parse_task_ref(gid)
                                    if auth_dev != my_dev:
                                        raise BusError(f"task {gid} authority is {auth_dev}, not {my_dev}")
                                    t_row = bus.task(num)
                                if kind == "task_claim_req":
                                    _check_actor_origin(env["payload"]["worker"], env, "worker")
                                    t = bus._claim_task(t_row["id"], env["payload"]["worker"])
                                elif kind == "task_update_req":
                                    _check_actor_origin(env["payload"]["worker"], env, "worker")
                                    t = bus._update_task(
                                        t_row["id"], env["payload"]["worker"], env["payload"]["state"],
                                        env["payload"].get("note", ""), report=report_text,
                                    )
                                    if env["payload"]["state"] in NOTIFY_STATES:
                                        c_dev, c_local = parse_address(t["creator"], allow_device=True) if (
                                            not t["creator"].startswith("user:") and t["creator"] != "bus"
                                        ) else (None, t["creator"])
                                        ntext = _short_notice(gid, t["state"], t.get("note") or "", t.get("report_path"))
                                        if c_dev in (None, my_dev) and routable(c_local):
                                            head = f"{header(t['owner'], gid)} "
                                            local_notice = bus.add_message(
                                                t["owner"], c_local, head + ntext, task_id=t["id"],
                                                limit=MAX_MESSAGE_CHARS + len(head),
                                            )
                                        elif c_dev and c_dev != my_dev:
                                            nsender = _envelope_sender(t["owner"], my_dev)
                                            ntext_r = _short_notice(gid, t["state"], t.get("note") or "")
                                            if nsender != t["owner"]:
                                                ntext_r = f"(by {t['owner']}) {ntext_r}"
                                            bus.enqueue_outbox(make_envelope(
                                                kind="message", from_device=my_dev, to_device=c_dev,
                                                sender=nsender, recipient=t["creator"],
                                                payload={"text": ntext_r},
                                                task=gid, ttl_sec=bus.settings.message_ttl,
                                            ))
                                else:  # task_cancel_req
                                    _check_actor_origin(env["payload"]["actor"], env, "actor")
                                    t = bus.cancel_task(t_row["id"], env["payload"]["actor"], env["payload"].get("note", ""))

                            # Wake any dependent remote tasks if this task ended.
                            if t["state"] in ("done", "failed", "cancelled", "orphaned"):
                                for dep_id in bus.unstarted_task_ids():
                                    dep = bus.task(dep_id)
                                    if t["id"] in dep["after"]:
                                        enqueue_remote_start(bus, dep)

                            resp_blob = _report_blob_for_task(bus, t)
                            snap = _task_snapshot(bus, t)
                            bus.record_seen_envelope(
                                env["id"], env.get("op_id"),
                                result={"snapshot": snap, "blob": resp_blob},
                                ttl_sec=env["ttl_sec"],
                            )
                            enqueue_authoritative_sync(bus, t, blob=resp_blob, extra_device=env["from_device"])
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
                    if local_notice is not None:
                        local_deliveries.append(local_notice)
                    applied += 1
                acked.append(env["id"])

            elif kind == "ack":
                with bus.tx():
                    seen = bus.seen_envelope(env["id"], None)
                    if seen is not None:
                        duplicates += 1
                    else:
                        bus.record_seen_envelope(env["id"], None, env.get("payload"), ttl_sec=env["ttl_sec"])
                        applied += 1
                        bad = files.apply_receipt(bus, env)
                        if bad and routable(bad["sender"]):
                            local_deliveries.append(delivery.queue_message(
                                bus, "bus", bad["sender"], f"file {bad['id']} {bad['name']} for {bad['recipient']} "
                                f"was refused by {env['from_device']}: {bad['error']}", cut=True))
                acked.append(env["id"])

        except BusError as e:
            bus.log("envelope_error", id=env["id"], kind=kind, error=str(e)[:200])
            acked.append(env["id"])
            rejected += 1
            continue

    for m in local_deliveries:
        delivery.attempt(bus, m, deliver)

    if acked:
        try:
            relay.ack(acked)
        except RelayOffline:
            pass
    if new_cursor is not None and not had_retryable:
        bus.relay_cursor_set(relay_name, new_cursor)

    return {"applied": applied, "duplicates": duplicates, "replayed": replayed,
            "rejected": rejected, "skipped": skipped, "offline": False}


def publish_local_presence(bus: Bus, relay: Relay, state_fn=None) -> dict:
    """Publish live local nodes to `relay` with a fresh `pub_id` so unchanged records do not renew TTL."""
    my_dev = _require_enabled(bus)
    sessions = []
    for n in bus.nodes():
        st = state_fn(n) if state_fn is not None else delivery.node_state(bus, n)
        if st is None:
            continue
        raw_lead = n.get("lead")
        lead_val = (raw_lead if "/" in raw_lead else f"{my_dev}/@{raw_lead}") if raw_lead else None
        sessions.append({
            "address": f"@{n['name']}",
            "kind": n["kind"],
            "role": n["role"],
            "lead": lead_val,
            "cwd": n.get("cwd"),
            "state": st,
        })
    rec = {"device": my_dev, "pub_id": str(uuid.uuid4()), "sessions": sessions, "caps": [files.CAP]}
    relay.publish_presence(rec)
    limit = relay.file_limit()
    bus.meta_set("relay_file_max", str(-1 if limit is None else int(limit)))
    return rec


def sync_remote_presence(bus: Bus, relay: Relay, allow_devices: set[str] | list[str] | None = None) -> int:
    """Pull peer presence snapshots from `relay`. Only refreshes `expires_at` when `pub_id` is new."""
    my_dev = _require_enabled(bus)
    allowed = set(allow_devices) if allow_devices else None
    peers = relay.list_presence()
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
        sessions = rec.get("sessions") or []
        bus.upsert_remote_presence(dev, sessions)
        caps = rec.get("caps")
        bus.meta_set(f"device_caps:{dev}", json.dumps([c for c in caps if isinstance(c, str)][:20]
                                                      if isinstance(caps, list) else []))
        if pub_id is not None:
            bus.meta_set(meta_key, str(pub_id))
        count += len(sessions)
    return count

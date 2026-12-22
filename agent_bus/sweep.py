"""The sweep: DESIGN.md section 6 (file lifecycle rules).

Automatic sweep (`sweep`): deletes or ends only bus records past their end time.
Manual cleanup (`gc`): anything else (report folders with no task); dry run unless apply=True (Rule 7).
Neither touches files of other tools (Rule 8).
"""
import json
import os
import shutil
import threading
import uuid
from pathlib import Path

from . import files, oslayer
from .store import ACTIVE_TASK_STATES, FINAL_TASK_STATES, Bus

TMP_MARK = ".tmp"


def _rotate(bus: Bus, path: Path, actions: list, dry_run: bool):
    # Two sweeps can overlap when one outlived its lock: a file that just went is not an error.
    try:
        if path.stat().st_size <= bus.settings.log_max_bytes:
            return
        if not dry_run:
            oslayer.replace(path, path.with_name(path.name + ".1"))
        actions.append(("rotate", path.name))
    except FileNotFoundError:
        pass
    except PermissionError:  # Windows: a writer kept the file open past the retries; the next sweep rotates it
        bus.log("rotate_later", file=path.name)


def _unlink(path: Path):
    """Windows cannot delete a file that another process has open: the next sweep deletes it."""
    try:
        path.unlink(missing_ok=True)
    except PermissionError:
        pass


def reboot_grace_active(bus: Bus, now: float, boot: str | None = None, dry_run: bool = False) -> bool:
    """True while the bus is inside its post-reboot grace window (DESIGN.md 13.2).

    Compares the current OS boot ID with meta['boot_id']. First observation initializes meta['boot_id']
    with no grace; a changed boot ID records reboot_at = now and activates grace for settings.reboot_grace.
    """
    cur = oslayer.boot_id() if boot is None else boot
    if not cur:
        return False
    prev = bus.meta_get("boot_id")
    if prev is None:
        if not dry_run:
            bus.meta_set("boot_id", cur)
        return False
    if prev != cur:
        if not dry_run:
            bus.meta_set("boot_id", cur)
            bus.meta_set("reboot_at", now)
            bus.log("reboot_detected", old_boot=prev, new_boot=cur, grace_s=bus.settings.reboot_grace)
        return True
    raw_at = bus.meta_get("reboot_at")
    if raw_at is None:
        return False
    try:
        return (now - float(raw_at)) < bus.settings.reboot_grace
    except (TypeError, ValueError):
        return False


def sweep(bus: Bus, liveness=None, deliver=None, dry_run: bool = False, gate=None, boot_id: str | None = None) -> list[tuple]:
    """Run once. Returns the actions as (kind, id) tuples. Safe to run again: a second run finds nothing.

    liveness(address) -> True / False / None (unknown). deliver(recipient, body, sender) for notices.
    gate() -> False stops the deliveries (the caller lost the sweep lock). Use run_sweep or maybe_sweep,
    which hold the lock; call sweep directly only in tests or with dry_run.

    Every change is conditional on the row as it was read (a worker can update a task while the sweep
    runs), and its notice row is stored in the same transaction. Deliveries come last.
    """
    from .adapters.agy import read_env_file, token_alive
    from .delivery import attempt, liveness as real_liveness, queue_message
    from .address import is_remote_address, parse_address, routable
    from .ops import deliver_events, start_ready  # late import: they import store

    def default_live(address):
        if is_remote_address(address, bus.settings.device_id):
            dev, local = parse_address(address, allow_device=True)
            return bus.remote_session_alive(dev, local)
        return real_liveness(bus, address)

    live = liveness or default_live
    now, s, db = bus.now(), bus.settings, bus.db
    in_grace = reboot_grace_active(bus, now, boot=boot_id, dry_run=dry_run)
    actions: list[tuple] = []
    outbox: list[dict] = []  # queued notice rows, delivered after the changes

    def alive_of(address):
        try:
            return live(address)
        except Exception as e:  # one bad record must not stop the sweep
            bus.log("liveness_error", owner=address, error=str(e)[:200])
            return None

    def notify(recipient, text, task_id):
        if recipient and not routable(recipient):
            try:
                dev, local = parse_address(recipient, allow_device=True)
                if dev == bus.settings.device_id:
                    recipient = local
            except Exception:
                pass
        if routable(recipient):
            outbox.append(queue_message(bus, "bus", recipient, text, task_id=task_id, cut=True))

    # Delivery retry: a queued message that is not past its end, tried again after retry_after.
    retry = [dict(m) for m in db.execute(
        "SELECT * FROM messages WHERE state='queued' AND expires_at >= ? AND attempts < ? AND updated_at < ?",
        (now, s.max_attempts, now - s.retry_after))]
    actions += [("retry", m["id"]) for m in retry]

    # Rule 2, messages: an undelivered message past its end is bounced (the sender is told);
    # a delivered one that nobody acked is expired. During post-reboot grace, hold queued messages
    # so `bus recover --apply` can flush them once sessions restore (DESIGN.md 13.2).
    for m in db.execute("SELECT * FROM messages WHERE state IN ('queued','delivered','passive') AND expires_at < ?",
                        (now,)).fetchall():
        if in_grace and m["state"] == "queued":
            continue
        new = "bounced" if m["state"] == "queued" else "expired"
        kind = "bounce" if new == "bounced" else "expire"
        if dry_run:
            actions.append((kind, m["id"]))
            continue
        with bus.tx():
            cur = db.execute("UPDATE messages SET state=?, updated_at=? WHERE id=? AND state=?",
                             (new, now, m["id"], m["state"]))
            if cur.rowcount != 1:
                continue  # acked or delivered meanwhile
            actions.append((kind, m["id"]))
            if new == "bounced" and m["sender"] != "bus" and not m["sender"].startswith("user:"):
                notify(m["sender"], f"undeliverable to {m['recipient']}: {m['error'] or 'expired'}"
                                    f" (message {m['id'][:8]})", m["task_id"])

    # Rule 2, tasks: lease over and the owner gone; or lease far over when liveness is unknown.
    # A worker that is known to be alive is never orphaned by time alone. During post-reboot grace,
    # pause orphaning and silent notices while sessions restore (DESIGN.md 13.2).
    for t in ([] if in_grace else db.execute(f"SELECT * FROM tasks WHERE state IN {ACTIVE_TASK_STATES} AND lease_until < ?",
                         (now,)).fetchall()):
        if t["authority"] not in ("local", bus.settings.device_id):
            continue  # mirror task: only the authority runs lease/orphan transitions
        alive = alive_of(t["owner"])
        if not (alive is False or (alive is None and now - t["lease_until"] > s.orphan_hard)):
            # Silent worker (DESIGN.md 7.12): alive or unknown, still claimed/running, lease over. Tell the
            # creator once per lapsed lease (silent_at = that lease end); the task stays open. A blocked
            # worker waits for the creator, so it is not silent.
            if t["state"] in ("claimed", "running") and t["silent_at"] != t["lease_until"]:
                if dry_run:
                    actions.append(("silent", t["id"]))
                    continue
                with bus.tx():
                    cur = db.execute("UPDATE tasks SET silent_at=lease_until WHERE id=? AND state=? AND lease_until=?"
                                     " AND (silent_at IS NULL OR silent_at != lease_until)",
                                     (t["id"], t["state"], t["lease_until"]))
                    if cur.rowcount != 1:
                        continue  # reported, extended or noticed meanwhile
                    actions.append(("silent", t["id"]))
                    mins = round((now - t["updated_at"]) / 60)
                    notify(t["creator"], f"task {t['id']} silent: worker {t['owner']} "
                                         f"({'alive' if alive else 'liveness unknown'}) sent no update for {mins} min "
                                         f"(state {t['state']}). It may wait for an answer. Send it a short nudge with "
                                         f"bus_send, cancel the task, or ask the user.", t["id"])
            continue
        if dry_run:
            actions.append(("orphan", t["id"]))
            continue
        with bus.tx():
            cur = db.execute("UPDATE tasks SET state='orphaned', ended_at=?, updated_at=?, lease_until=NULL,"
                             " version=version+1"
                             " WHERE id=? AND state=? AND lease_until=?", (now, now, t["id"], t["state"], t["lease_until"]))
            if cur.rowcount != 1:
                continue  # the worker reported or extended its lease meanwhile
            actions.append(("orphan", t["id"]))
            if t["global_id"] and bus.settings.cross_device:
                from . import sync
                sync.enqueue_authoritative_sync(bus, bus.task(t["id"]))
            notify(t["creator"], f"task {t['id']} orphaned: lease over and worker {t['owner']} "
                                 f"{'ended' if alive is False else 'silent'}", t["id"])

    # Rule 2: a task that nobody claimed in keep_queued ends as cancelled (authoritative tasks only).
    for t in db.execute("SELECT * FROM tasks WHERE state='queued' AND created_at < ?", (now - s.keep_queued,)).fetchall():
        if t["authority"] not in ("local", bus.settings.device_id):
            continue  # mirror task: authority decides expiry
        if dry_run:
            actions.append(("expire_task", t["id"]))
            continue
        with bus.tx():
            cur = db.execute("UPDATE tasks SET state='cancelled', note='expired in queue', ended_at=?, updated_at=?,"
                             " version=version+1"
                             " WHERE id=? AND state='queued'", (now, now, t["id"]))
            if cur.rowcount != 1:
                continue  # claimed meanwhile
            actions.append(("expire_task", t["id"]))
            if t["global_id"] and bus.settings.cross_device:
                from . import sync
                sync.enqueue_authoritative_sync(bus, bus.task(t["id"]))
            notify(t["creator"], f"task {t['id']} cancelled: nobody claimed it in "
                                 f"{round(s.keep_queued / 86400, 1)} days", t["id"])

    # Rule 3, keep times: delete old final messages.
    for state, keep, col in (("acked", s.keep_acked, "acked_at"), ("expired", s.keep_expired, "updated_at"),
                             ("bounced", s.keep_expired, "updated_at")):
        for m in db.execute(f"SELECT id FROM messages WHERE state=? AND {col} < ?", (state, now - keep)).fetchall():
            actions.append(("delete_message", m["id"]))
            if not dry_run:
                db.execute("DELETE FROM messages WHERE id=? AND state=?", (m["id"], state))

    # Rule 3: final tasks -> one line to archive.jsonl, then delete the row, its messages and its folder.
    # Not while a task that is not final lists it in `after`: its result is still needed.
    for t in db.execute(f"SELECT * FROM tasks WHERE state IN {FINAL_TASK_STATES} AND ended_at < ?",
                        (now - s.keep_final_tasks,)).fetchall():
        def needed():
            return db.execute(f"SELECT 1 FROM tasks d, json_each(d.after) j WHERE d.state NOT IN {FINAL_TASK_STATES}"
                              " AND j.value = ? LIMIT 1", (t["id"],)).fetchone()
        if dry_run:
            if not needed():
                actions.append(("archive_task", t["id"]))
            continue
        with bus.tx():  # the check and the delete together: task_create cannot add a dependent between them
            if needed():
                continue
            cur = db.execute("DELETE FROM tasks WHERE id=? AND state=?", (t["id"], t["state"]))
            if cur.rowcount != 1:
                continue
            db.execute("DELETE FROM messages WHERE task_id=?", (t["id"],))
            rec = {k: t[k] for k in t.keys() if k != "body"} | {"archived_at": now}
            with open(bus.root / "archive.jsonl", "a", encoding="utf-8") as f:
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        actions.append(("archive_task", t["id"]))
        shutil.rmtree(bus.task_dir(t["id"]), ignore_errors=True)

    # Rule 2: agy token files of agy processes that ended. Kept while that conversation owns an active
    # task: the file is the proof that the worker ended, so the orphan step above can act at lease end.
    agy_dir = bus.root / "agy"
    for f in sorted(agy_dir.glob("*.env")) if agy_dir.is_dir() else []:
        try:
            vals = read_env_file(f)
        except OSError:
            continue
        if token_alive(vals):
            continue
        node = bus.node_by_native("agy", f.stem)  # a node's tasks name @name (DESIGN.md 11)
        owners = (f"agy:{f.stem}", f"@{node['name']}" if node else f"agy:{f.stem}")
        if db.execute(f"SELECT 1 FROM tasks WHERE owner IN (?, ?) AND state IN {ACTIVE_TASK_STATES} LIMIT 1",
                      owners).fetchone():
            continue
        actions.append(("delete_token", f.name))
        if not dry_run:
            _unlink(f)

    # Rule 2, nodes (DESIGN.md 11.8): mark a node gone when its session ends (clear the mark when it is back);
    # remove it after keep_gone_nodes (Codex: no bus call that long) when no open task names it.
    from .ops import gone_nodes
    for n in bus.nodes():
        st = alive_of(f"@{n['name']}")
        if not dry_run and (st is False) != (n["gone_at"] is not None) and st is not None:
            bus.set_gone(n["name"], now if st is False else None)
    for n in gone_nodes(bus, alive=lambda n: alive_of(f"@{n['name']}")):
        actions.append(("remove_node", n["name"]))
        if dry_run:
            continue
        with bus.tx():
            for w in bus.workers_of(n["name"]):
                notify(f"@{w['name']}", f"your orchestrator @{n['name']} is gone: you are unassigned now. "
                                        f"Join another with `bus join --lead <name>`.", None)
            bus.delete_node(n["name"], why="gone")

    # Rule 2, cross-device Phase 1 (DESIGN.md 9.8): expire old outbox rows and delete expired outbox,
    # seen_envelopes and remote_sessions records. An expired remote session stays for keep_remote_sessions
    # (every reader but remote_workers_of(offline=True) skips it): its lead can change while it is offline.
    for row in db.execute("SELECT id FROM outbox WHERE state='queued' AND expires_at < ?", (now,)).fetchall():
        actions.append(("expire_outbox", row["id"]))
        if not dry_run:
            db.execute("UPDATE outbox SET state='expired', updated_at=? WHERE id=? AND state='queued'", (now, row["id"]))
    for row in db.execute("SELECT id FROM outbox WHERE state IN ('sent','expired') AND updated_at < ?",
                          (now - s.keep_expired,)).fetchall():
        actions.append(("delete_outbox", row["id"]))
        if not dry_run:
            db.execute("DELETE FROM outbox WHERE id=? AND state IN ('sent','expired')", (row["id"],))
    for row in db.execute("SELECT id FROM seen_envelopes WHERE expires_at < ?", (now,)).fetchall():
        actions.append(("delete_seen", row["id"]))
        if not dry_run:
            db.execute("DELETE FROM seen_envelopes WHERE id=?", (row["id"],))
    for row in db.execute("SELECT device, address FROM remote_sessions WHERE expires_at < ?",
                          (now - s.keep_remote_sessions,)).fetchall():
        actions.append(("delete_presence", f"{row['device']}/{row['address']}"))
        if not dry_run:
            db.execute("DELETE FROM remote_sessions WHERE device=? AND address=?", (row["device"], row["address"]))

    # Rule 3: cross-device report blobs no longer referenced by queued outbox or unexpired seen_envelopes.
    blobs_dir = bus.root / "blobs"
    if blobs_dir.is_dir():
        ref_shas: set[str] = set()
        for r in db.execute("SELECT envelope FROM outbox WHERE state='queued'").fetchall():
            try:
                b = json.loads(r["envelope"]).get("blob")
                if isinstance(b, dict) and b.get("sha256"):
                    ref_shas.add(b["sha256"])
            except ValueError:
                pass
        for r in db.execute("SELECT result FROM seen_envelopes WHERE expires_at >= ? AND result IS NOT NULL", (now,)).fetchall():
            try:
                b = json.loads(r["result"]).get("blob")
                if isinstance(b, dict) and b.get("sha256"):
                    ref_shas.add(b["sha256"])
            except ValueError:
                pass
        for f in sorted(blobs_dir.glob("*.bin")):
            if f.stem in ref_shas:
                continue
            try:
                if now - f.stat().st_mtime <= s.keep_tmp:
                    continue
            except FileNotFoundError:
                continue
            actions.append(("delete_blob", f.name))
            if not dry_run:
                _unlink(f)

    acts, waits = files.sweep(bus, dry_run)
    actions += acts
    outbox += waits  # sent and received files (DESIGN.md 15.2)

    # Rule 6: tmp files older than keep_tmp, anywhere under the bus dir.
    for f in bus.root.rglob(f"*{TMP_MARK}*"):
        try:
            if not (f.name.startswith(".") and f.is_file() and now - f.stat().st_mtime > s.keep_tmp):
                continue
        except FileNotFoundError:  # another sweep (or its writer) removed it
            continue
        actions.append(("delete_tmp", f.relative_to(bus.root).as_posix()))
        if not dry_run:
            _unlink(f)

    # Rule 3: logs with a size limit, one old file kept.
    for name in ("bus.log", "archive.jsonl", "timer.log"):
        _rotate(bus, bus.root / name, actions, dry_run)

    if not dry_run:
        bus.meta_set("last_sweep", now)
        # Starts of queued tasks: after the tasks this sweep ended, and any start that a crash lost.
        events = start_ready(bus)
        actions += [(kind, i) for kind, i, _ in events]
        # Deliveries last, each one only while this sweep still holds the lock.
        for m in retry:
            if gate is not None and not gate():
                bus.log("sweep_stopped", why="lock lost", at="retries")
                break
            attempt(bus, m, deliver)
        for m in outbox:
            if gate is not None and not gate():
                bus.log("sweep_stopped", why="lock lost", at="notices")
                break
            attempt(bus, m, deliver)
        deliver_events(bus, events, deliver, gate)
        if actions:
            bus.log("sweep", actions=len(actions))
    return actions


LOCK = "sweep"


def claim_sweep(bus: Bus) -> bool:
    """Atomic: of all processes that share bus.db, only one wins each sweep_every window.

    One UPDATE checks and moves last_sweep. This only spaces the automatic sweeps; the sweep lock
    (run_sweep) makes sure that two sweeps never run at the same time.
    """
    now = bus.now()
    bus.db.execute("INSERT OR IGNORE INTO meta (key, value) VALUES ('last_sweep', '0')")
    cur = bus.db.execute("UPDATE meta SET value=? WHERE key='last_sweep' AND CAST(value AS REAL) <= ?",
                         (str(now), now - bus.settings.sweep_every))
    return cur.rowcount == 1


def run_sweep(bus: Bus, dry_run: bool = False, **kw) -> list[tuple] | None:
    """Sweep under the sweep lock. None when another process is sweeping now (nothing done).

    The lock ends lock_ttl after its last renewal; it is renewed before each delivery, so a slow sweep
    keeps it, and a sweep that lost it stops. Used by `bus sweep` (and so the OS timer) and maybe_sweep.
    """
    if dry_run:
        return sweep(bus, dry_run=True, **kw)
    owner = f"{os.getpid()}:{threading.get_ident()}:{uuid.uuid4().hex[:8]}"
    if not bus.lock_acquire(LOCK, owner):
        return None
    try:
        return sweep(bus, gate=lambda: bus.lock_renew(LOCK, owner), **kw)
    finally:
        bus.lock_release(LOCK, owner)


def maybe_sweep(bus: Bus, **kw) -> list[tuple]:
    """Automatic sweep, at most once per settings.sweep_every across all processes.

    Called on CLI and MCP calls, and by the MCP server's timer thread (DESIGN.md 7.5, option A).
    """
    if not claim_sweep(bus):
        return []
    return run_sweep(bus, **kw) or []


def gc(bus: Bus, apply: bool = False) -> list[tuple]:
    """Manual cleanup of what the sweep leaves: report folders whose task row is gone, and sync-folder
    conflict copies (Phase 3: lists all conflict copies; with --apply deletes only this device's own copies).
    Dry run by default."""
    actions = []
    ids = {r["id"] for r in bus.db.execute("SELECT id FROM tasks")}
    for d in sorted((bus.root / "tasks").iterdir()) if (bus.root / "tasks").is_dir() else []:
        if d.is_dir() and (not d.name.isdigit() or int(d.name) not in ids):
            actions.append(("delete_folder", f"tasks/{d.name}"))
            if apply:
                shutil.rmtree(d, ignore_errors=True)
    if bus.settings.cross_device:
        from . import remote
        from .relay.folder import find_conflict_copies
        try:
            rcfg = remote.load_config(bus.root).get("relay") or {}
        except (OSError, ValueError):
            rcfg = {}
        if rcfg.get("pathway") == "folder" and rcfg.get("folder"):
            for c in find_conflict_copies(Path(rcfg["folder"]), my_device=bus.settings.device_id):
                if c["mine"]:
                    actions.append(("delete_conflict_copy", c["rel"]))
                    if apply:
                        _unlink(Path(c["path"]))
                else:
                    actions.append(("conflict_copy_peer", c["rel"]))
    return actions

"""Hub SQLite store: per-device envelope queues, content-addressed blobs, presence, and hub task authority (DESIGN.md 9.7, 9.8 Phase 2)."""
import hashlib
import json
import os
import sqlite3
import threading
import time
import uuid
from pathlib import Path

from .. import oslayer, policy, sweep, sync
from ..address import check_device_id, parse_address, parse_peer_address
from ..envelope import SHA256_RE, validate_envelope
from ..relay.base import Relay
from ..store import BUSY_TIMEOUT, MAX_REPORT_CHARS, Bus, BusError, Settings
from .auth import HubAuth

HUB_SCHEMA = """
CREATE TABLE IF NOT EXISTS hub_envelopes (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT UNIQUE NOT NULL,
    from_device TEXT NOT NULL,
    to_device TEXT NOT NULL,
    envelope TEXT NOT NULL,
    created_at REAL NOT NULL,
    expires_at REAL NOT NULL,
    acked_at REAL
);
CREATE INDEX IF NOT EXISTS hub_env_to ON hub_envelopes(to_device, acked_at, seq);
CREATE TABLE IF NOT EXISTS hub_presence (
    device TEXT PRIMARY KEY,
    record TEXT NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS hub_blobs (
    sha256 TEXT PRIMARY KEY,
    bytes INTEGER NOT NULL,
    created_at REAL NOT NULL,
    owner_device TEXT
);
CREATE TABLE IF NOT EXISTS hub_blob_acl (
    sha256 TEXT NOT NULL,
    device_id TEXT NOT NULL,
    PRIMARY KEY (sha256, device_id)
);
CREATE TABLE IF NOT EXISTS hub_pending_blob_acl (
    sha256 TEXT NOT NULL,
    uploader_device TEXT NOT NULL,
    recipient_device TEXT NOT NULL,
    created_at REAL NOT NULL,
    PRIMARY KEY (sha256, uploader_device, recipient_device)
);
CREATE TABLE IF NOT EXISTS hub_node_exposure (
    device TEXT NOT NULL,
    address TEXT NOT NULL,
    role TEXT NOT NULL DEFAULT '',
    lead TEXT,
    expose TEXT NOT NULL DEFAULT 'all',
    updated_at REAL NOT NULL,
    PRIMARY KEY (device, address)
);
"""


def _check_sender_device(auth_device: str, env: dict) -> None:
    """Ensure both `from_device` and the `from` address belong to `auth_device`."""
    if env["from_device"] != auth_device:
        raise BusError(f"envelope from_device {env['from_device']!r} != authenticated device {auth_device!r}")
    sender = env["from"]
    if sender == f"{auth_device}/bus" or sender.startswith("user:"):
        return
    dev, _ = parse_peer_address(sender, allow_user=True)
    if dev != auth_device:
        raise BusError(f"envelope sender {sender!r} does not belong to authenticated device {auth_device!r}")


MAX_BLOB_BYTES = 4 * 1024 ** 3  # all blobs of the hub: file chunks and reports


class HubFull(BusError):
    """The hub has no room for one more blob now."""


class HubForbidden(policy.PolicyError):
    """The authenticated device's permission tier or blob ACL forbids this hub operation."""


class _HubInternalRelay(Relay):
    """In-process Relay adapter used by the hub's own authoritative task board."""

    def __init__(self, store: "HubStore"):
        self.store = store

    def push(self, envelope: dict) -> None:
        self.store._insert_envelope(self.store.device_id, envelope)

    def pull(self, cursor: str | None = None) -> tuple[list[dict], str | None]:
        return self.store.pull(self.store.device_id, cursor=cursor, _cleanup=False)

    def ack(self, ids: list[str]) -> None:
        self.store.ack(self.store.device_id, ids)

    def put_blob(self, sha256: str, data: bytes) -> None:
        self.store.put_blob(sha256, data)

    def get_blob(self, sha256: str) -> bytes | None:
        return self.store.get_blob(sha256)

    def publish_presence(self, record: dict) -> None:
        pass

    def list_presence(self) -> dict[str, dict]:
        return self.store.list_presence()

    def adjust_cursor(self, new_cursor: str | None, retry_envs: list[dict]) -> str | None:
        return new_cursor


class HubStore:
    """Thread-safe persistent hub database (`<hub_dir>/hub.db`, WAL mode, 0600), blob dir, and task authority."""

    def __init__(self, root: Path, now=time.time, device_id: str = "hub",
                 cleanup_interval: float = 60.0, presence_ttl: float = 300.0):
        self.root = Path(root)
        self.now = now
        self.device_id = check_device_id(device_id)
        self.cleanup_interval = float(cleanup_interval)
        self.presence_ttl = float(presence_ttl)
        self.max_blob_bytes = MAX_BLOB_BYTES
        self.root.mkdir(parents=True, exist_ok=True)
        oslayer.private_dir(self.root, top=True)
        (self.root / "blobs").mkdir(exist_ok=True)
        oslayer.private_dir(self.root / "blobs")
        db_path = self.root / "hub.db"
        new = not db_path.exists()
        self.db = sqlite3.connect(db_path, timeout=BUSY_TIMEOUT, isolation_level=None, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        if new and not oslayer.IS_WINDOWS:
            os.chmod(db_path, 0o600)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute(f"PRAGMA busy_timeout={BUSY_TIMEOUT * 1000}")
        self._lock = threading.Lock()
        self._board_lock = threading.Lock()
        self._alert_threads: list[threading.Thread] = []
        self._board: Bus | None = None
        self._closed = False
        self._last_cleanup = self.now()
        self.log_max_bytes = Settings.log_max_bytes
        self.db.executescript(HUB_SCHEMA)
        blob_cols = {r[1] for r in self.db.execute("PRAGMA table_info(hub_blobs)").fetchall()}
        if "owner_device" not in blob_cols:
            self.db.execute("ALTER TABLE hub_blobs ADD COLUMN owner_device TEXT")
        self.auth = HubAuth(self.db, now=self.now, lock=self._lock, reserved_ids=(self.device_id,))

    def _get_board_locked(self, create: bool) -> Bus | None:
        """Caller must hold `self._board_lock` (never `self._lock`)."""
        if self._closed:
            return None
        if self._board is None:
            board_root = self.root / "board"
            if not create and not (board_root / "bus.db").exists():
                return None
            self._board = Bus(
                root=board_root,
                settings=Settings(
                    device_id=self.device_id,
                    cross_device=True,
                    presence_ttl=max(1.0, self.presence_ttl),
                    sweep_every=min(60.0, max(1.0, self.cleanup_interval)),
                ),
                now=self.now,
                check_same_thread=False,
            )
        return self._board

    def _grant_envelope_blobs_locked(self, auth_device: str, env: dict, *, auth_tier: str = "owner") -> None:
        shas: list[str] = []
        blob = env.get("blob")
        if isinstance(blob, dict) and isinstance(blob.get("sha256"), str):
            shas.append(blob["sha256"])
        for c in env.get("chunks") or ():
            if isinstance(c, str):
                shas.append(c)
        if not shas:
            return
        rcpt_devs = {env["to_device"]} if env.get("to_device") and env["to_device"] != self.device_id else set()
        is_owner_sender = (auth_device == self.device_id) or (auth_tier == "owner")
        now = self.now()
        for sha in shas:
            if is_owner_sender:
                for d in ({auth_device} | rcpt_devs):
                    if d and d != self.device_id:
                        self.db.execute(
                            "INSERT OR IGNORE INTO hub_blob_acl (sha256, device_id) VALUES (?, ?)",
                            (sha, d),
                        )
                continue
            has_acl = self.db.execute(
                "SELECT 1 FROM hub_blob_acl WHERE sha256=? AND device_id=? LIMIT 1",
                (sha, auth_device),
            ).fetchone() is not None
            if has_acl:
                for d in rcpt_devs:
                    self.db.execute(
                        "INSERT OR IGNORE INTO hub_blob_acl (sha256, device_id) VALUES (?, ?)",
                        (sha, d),
                    )
            else:
                # Blob not yet uploaded by `auth_device` (or belongs to another device): record pending
                # recipient grant that activates ONLY when `auth_device` proves possession via `put_blob()`.
                for d in rcpt_devs:
                    self.db.execute(
                        "INSERT OR REPLACE INTO hub_pending_blob_acl"
                        " (sha256, uploader_device, recipient_device, created_at) VALUES (?, ?, ?, ?)",
                        (sha, auth_device, d, now),
                    )

    def _sender_context_for_policy(self, auth_device: str, env: dict, *, tier: str = "peer") -> tuple[set[str], set[str], str, bool, callable]:
        """Collect (sender_leads, allowed_creators, target_expose, target_in_team, task_lookup) for non-owner tier checks."""
        pres = self.list_presence()
        sender_leads: set[str] = set()
        if auth_device in pres:
            own_rec = pres.get(auth_device) or {}
            for s in (own_rec.get("sessions") or ()) if isinstance(own_rec, dict) else ():
                if isinstance(s, dict) and isinstance(s.get("lead"), str) and s["lead"]:
                    sender_leads.add(s["lead"])
        else:
            with self._lock:
                lead_rows = self.db.execute(
                    "SELECT lead FROM hub_node_exposure WHERE device=? AND lead IS NOT NULL",
                    (auth_device,),
                ).fetchall()
            for r in lead_rows:
                if isinstance(r["lead"], str) and r["lead"]:
                    sender_leads.add(r["lead"])

        target_expose = "all"
        target_role = ""
        target_lead = None
        target_in_team = False
        kind = env.get("kind")
        payload = env.get("payload") or {}
        if kind in ("task_create_req", "task_reassign_req") and isinstance(payload.get("to"), str) and payload["to"].strip():
            eff_to = payload["to"].strip()
            try:
                p_dev, p_loc = parse_peer_address(eff_to, allow_user=True)
            except BusError:
                p_dev, p_loc = None, eff_to
            to_dev = p_dev or (env.get("to_device") or "")
            rcpt_local = p_loc
        elif kind == "task_sync" and isinstance(payload.get("assignee"), str) and payload["assignee"].strip():
            eff_to = payload["assignee"].strip()
            try:
                p_dev, p_loc = parse_peer_address(eff_to, allow_user=True)
            except BusError:
                p_dev, p_loc = None, eff_to
            to_dev = env.get("to_device") or ""
            if p_dev in (None, to_dev):
                rcpt_local = p_loc
            else:
                rcpt = env.get("to") or ""
                rcpt_local = rcpt.split("/", 1)[1] if "/" in rcpt.partition(":")[0] else rcpt
        else:
            rcpt = env.get("to") or ""
            to_dev = env.get("to_device") or ""
            rcpt_local = rcpt.split("/", 1)[1] if "/" in rcpt.partition(":")[0] else rcpt

        found_target = False
        if to_dev in pres:
            to_rec = pres.get(to_dev) or {}
            for s in (to_rec.get("sessions") or ()) if isinstance(to_rec, dict) else ():
                if isinstance(s, dict) and s.get("address") == rcpt_local:
                    target_expose = s.get("expose") or "all"
                    target_role = s.get("role") if isinstance(s.get("role"), str) else ""
                    target_lead = s.get("lead") if isinstance(s.get("lead"), str) else None
                    found_target = True
                    break
        if not found_target and to_dev and rcpt_local:
            with self._lock:
                exp_row = self.db.execute(
                    "SELECT e.role, e.lead, e.expose FROM hub_node_exposure e"
                    " LEFT JOIN hub_devices d ON d.device_id = e.device"
                    " WHERE e.device=? AND e.address=? AND (d.revoked_at IS NULL)",
                    (to_dev, rcpt_local),
                ).fetchone()
            if exp_row is not None:
                target_expose = exp_row["expose"] or "all"
                target_role = exp_row["role"] or ""
                target_lead = exp_row["lead"]
                found_target = True

        if found_target:
            env_from = env.get("from") or ""
            if isinstance(target_lead, str) and (
                target_lead == env_from
                or (env_from == f"{auth_device}/bus" and target_lead.startswith(f"{auth_device}/"))
            ):
                target_in_team = True
            elif target_role == "orchestrator" and f"{to_dev}/{rcpt_local}" in sender_leads:
                target_in_team = True

        allowed_creators: set[str] = set()
        tasks_by_gid: dict[str, dict] = {}
        target_full = f"{to_dev}/{rcpt_local}"
        want_gid = (payload.get("global_id") if kind == "task_sync" else None) or env.get("task")
        if not isinstance(want_gid, str) or not want_gid:
            want_gid = None
        need_rel_scan = (tier == "segmented" and kind in ("message", "file")) or (
            target_expose == "team" and not target_in_team
        )

        if want_gid is not None or need_rel_scan:
            with self._board_lock:
                board = self._get_board_locked(create=False)
                if board is not None:
                    if want_gid is not None:
                        one = board.db.execute(
                            "SELECT global_id, creator, assignee, owner, state FROM tasks WHERE global_id = ? LIMIT 1",
                            (want_gid,),
                        ).fetchone()
                        if one is not None:
                            tasks_by_gid[want_gid] = dict(one)
                    if need_rel_scan:
                        prefix_like = f"{auth_device}/%"
                        rel_rows = board.db.execute(
                            "SELECT creator, assignee, owner FROM tasks"
                            " WHERE state != 'cancelled' AND (assignee LIKE ? OR owner LIKE ? OR creator LIKE ?)",
                            (prefix_like, prefix_like, prefix_like),
                        ).fetchall()
                        for trow in rel_rows:
                            cr = trow["creator"] if isinstance(trow["creator"], str) else ""
                            asg_s = trow["assignee"] if isinstance(trow["assignee"], str) else ""
                            own_s = trow["owner"] if isinstance(trow["owner"], str) else ""
                            if (asg_s.startswith(f"{auth_device}/") or own_s.startswith(f"{auth_device}/")) and cr:
                                allowed_creators.add(cr)
                            if (asg_s == target_full or own_s == target_full) and cr.startswith(f"{auth_device}/"):
                                target_in_team = True
                            if cr == target_full and (
                                asg_s.startswith(f"{auth_device}/") or own_s.startswith(f"{auth_device}/")
                            ):
                                target_in_team = True

        need_env_gid = want_gid is not None and want_gid not in tasks_by_gid
        need_env_rel = (tier == "segmented" and kind in ("message", "file")) or (
            target_expose == "team" and not target_in_team
        )
        if need_env_gid or need_env_rel:
            now = self.now()
            env_rows = []
            with self._lock:
                if need_env_gid:
                    hit_row = self.db.execute(
                        "SELECT envelope FROM hub_envelopes"
                        " WHERE acked_at IS NULL AND expires_at >= ?"
                        " AND json_extract(envelope, '$.kind') = 'task_sync'"
                        " AND json_extract(envelope, '$.task') = ? ORDER BY seq DESC LIMIT 1",
                        (now, want_gid),
                    ).fetchone()
                    if hit_row is not None:
                        env_rows.append(hit_row)
                if need_env_rel:
                    env_rows.extend(self.db.execute(
                        "SELECT envelope FROM hub_envelopes"
                        " WHERE to_device = ? AND acked_at IS NULL AND expires_at >= ?"
                        " AND COALESCE(json_extract(envelope, '$.kind'), '') IN ('task_sync', 'message')"
                        " ORDER BY seq DESC LIMIT 200",
                        (auth_device, now),
                    ).fetchall())
            for r in env_rows:
                try:
                    e = json.loads(r["envelope"])
                except ValueError:
                    continue
                k = e.get("kind")
                p = e.get("payload") or {}
                if not isinstance(p, dict):
                    continue
                if k == "task_sync":
                    gid = p.get("global_id")
                    e_from_dev = e.get("from_device")
                    p_auth = p.get("authority")
                    if not isinstance(e_from_dev, str) or p_auth != e_from_dev:
                        continue
                    if isinstance(gid, str) and gid not in tasks_by_gid:
                        tasks_by_gid[gid] = p
                    p_asg = p.get("assignee") if isinstance(p.get("assignee"), str) else ""
                    p_own = p.get("owner") if isinstance(p.get("owner"), str) else ""
                    p_cr = p.get("creator") if isinstance(p.get("creator"), str) else ""
                    if e_from_dev != auth_device:
                        if p_asg.startswith(f"{auth_device}/") or p_own.startswith(f"{auth_device}/"):
                            if p_cr:
                                allowed_creators.add(p_cr)
                            if p_cr == target_full:
                                target_in_team = True
                elif k == "message" and e.get("to_device") == auth_device and e.get("task"):
                    frm = e.get("from")
                    if isinstance(frm, str) and frm and not frm.endswith("/bus"):
                        allowed_creators.add(frm)

        return sender_leads, allowed_creators, target_expose, target_in_team, tasks_by_gid.get

    def _insert_envelope(self, auth_device: str, raw_env: dict) -> dict:
        env = validate_envelope(raw_env)
        _check_sender_device(auth_device, env)
        policy.check_envelope_recipient_device(
            env, allow_authority_task_to=(env["to_device"] == self.device_id),
        )
        tier = "owner"
        if auth_device != self.device_id:
            dev_info = self.auth.get_device(auth_device)
            tier = (dev_info or {}).get("tier") or "owner"
            targets = (dev_info or {}).get("allow_targets") or []
            if tier != "owner":
                try:
                    if tier == "readonly" or env["kind"] == "ack":
                        env = policy.enforce_envelope_policy(tier, targets, env)
                    else:
                        leads, creators, t_exp, in_team, t_lookup = self._sender_context_for_policy(
                            auth_device, env, tier=tier,
                        )
                        env = policy.enforce_envelope_policy(
                            tier, targets, env,
                            task_lookup=t_lookup,
                            sender_leads=leads,
                            allowed_creators=creators,
                            target_expose=t_exp,
                            target_in_team=in_team,
                        )
                except policy.PolicyError as e:
                    raise HubForbidden(str(e)) from None
                # If a non-owner references an already-uploaded blob in a non-chunked `blob` field,
                # verify `auth_device` already holds `hub_blob_acl` on that blob before accepting the envelope!
                bmeta = env.get("blob")
                if isinstance(bmeta, dict) and isinstance(bmeta.get("sha256"), str):
                    bsha = bmeta["sha256"]
                    with self._lock:
                        exists_b = self.db.execute("SELECT 1 FROM hub_blobs WHERE sha256=? LIMIT 1", (bsha,)).fetchone()
                        has_b = self.db.execute(
                            "SELECT 1 FROM hub_blob_acl WHERE sha256=? AND device_id=? LIMIT 1",
                            (bsha, auth_device),
                        ).fetchone()
                    if exists_b is not None and has_b is None:
                        raise HubForbidden(f"device {auth_device!r} is not authorized to attach blob {bsha[:12]}")
        now = self.now()
        exp = now + float(env["ttl_sec"])
        body = json.dumps(env, ensure_ascii=False)
        with self._lock:
            self.db.execute(
                "INSERT OR IGNORE INTO hub_envelopes (id, from_device, to_device, envelope, created_at, expires_at)"
                " VALUES (?, ?, ?, ?, ?, ?)",
                (env["id"], env["from_device"], env["to_device"], body, now, exp),
            )
            self._grant_envelope_blobs_locked(auth_device, env, auth_tier=tier)
            row = self.db.execute("SELECT seq, id FROM hub_envelopes WHERE id=?", (env["id"],)).fetchone()
        return {"seq": row["seq"], "id": row["id"]}

    def _hub_peer_policies(self) -> dict[str, dict]:
        return {
            d["device_id"]: {"tier": d["tier"], "allow_targets": d["allow_targets"]}
            for d in self.auth.list_devices()
            if d.get("revoked_at") is None
        }

    def _sync_board_exposure_locked(self, board: Bus, relay: Relay) -> None:
        """Sync live presence and offline/closed `hub_node_exposure` rows into `board.remote_sessions`."""
        live = self.list_presence()
        sync.sync_remote_presence(board, relay)
        live_pairs: set[tuple[str, str]] = set()
        for dev, rec in live.items():
            for s in (rec.get("sessions") or ()) if isinstance(rec, dict) else ():
                if isinstance(s, dict) and isinstance(s.get("address"), str):
                    live_pairs.add((dev, s["address"].strip()))
        with self._lock:
            exp_rows = self.db.execute(
                "SELECT e.device, e.address, e.role, e.lead, e.expose, e.updated_at FROM hub_node_exposure e"
                " JOIN hub_devices d ON d.device_id = e.device"
                " WHERE d.revoked_at IS NULL"
            ).fetchall()
        missing_rows = [r for r in exp_rows if (r["device"], r["address"]) not in live_pairs]
        if missing_rows:
            now = self.now()
            offline_devs = {r["device"] for r in missing_rows if r["device"] not in live}
            with board.tx():
                for dev in offline_devs:
                    board.db.execute("DELETE FROM remote_sessions WHERE device = ?", (dev,))
                for r in missing_rows:
                    board.db.execute(
                        "INSERT OR REPLACE INTO remote_sessions"
                        " (device, address, kind, role, lead, cwd, state, model, team_name, expose, updated_at, expires_at)"
                        " VALUES (?, ?, '', ?, ?, NULL, NULL, NULL, NULL, ?, ?, ?)",
                        (r["device"], r["address"], r["role"] or "", r["lead"], r["expose"] or "all",
                         r["updated_at"], now - 1.0),
                    )

    MAX_ALERT_THREADS = 4

    def _has_alert_thread_slot(self) -> bool:
        with self._lock:
            live = [th for th in self._alert_threads if th.is_alive()]
            self._alert_threads = live
            return len(live) < self.MAX_ALERT_THREADS

    def _unclaim_hub_alerts(self, alert_items: list) -> None:
        ids = [it[0]["id"] for it in alert_items if isinstance(it, tuple) and it and isinstance(it[0], dict)]
        if not ids:
            return
        with self._board_lock:
            board = self._get_board_locked(create=False)
            if board is None:
                return
            marks = ",".join("?" * len(ids))
            with board.tx():
                board.db.execute(f"DELETE FROM task_alerts WHERE task_id IN ({marks})", ids)

    def _spawn_hub_alerts(self, alert_cfg: dict | None, alert_items: list, log_fn=None) -> None:
        if not alert_cfg or not alert_items:
            return
        from .. import alerts
        started = False
        with self._lock:
            live = [th for th in self._alert_threads if th.is_alive()]
            self._alert_threads = live
            if len(live) < self.MAX_ALERT_THREADS:
                t = threading.Thread(
                    target=alerts.send_claimed_alerts,
                    args=(alert_cfg, alert_items),
                    kwargs={"log_fn": log_fn},
                    name="agent-bus-hub-alert",
                    daemon=True,
                )
                try:
                    t.start()
                    self._alert_threads.append(t)
                    started = True
                except RuntimeError as e:
                    if callable(log_fn):
                        try:
                            log_fn("alert_error", channel="hub", error=str(e)[:200])
                        except Exception:
                            pass
        if not started:
            self._unclaim_hub_alerts(alert_items)

    def wait_alerts(self, timeout: float = 5.0) -> None:
        with self._lock:
            threads = list(self._alert_threads)
        deadline = time.monotonic() + float(timeout)
        for th in threads:
            rem = max(0.0, deadline - time.monotonic())
            th.join(timeout=rem)

    def _process_hub_requests(self) -> None:
        """Apply envelopes addressed to this hub's authoritative task board and enqueue peer syncs."""
        from .. import alerts
        peer_pols = self._hub_peer_policies()
        alert_cfg, alert_items, board_log = None, [], None
        with self._board_lock:
            board = self._get_board_locked(create=True)
            if board is None:
                return
            board_log = board.log
            relay = _HubInternalRelay(self)
            self._sync_board_exposure_locked(board, relay)
            sync.pull_and_apply(board, relay, relay_name="hub-local", peer_policies=peer_pols)
            sync.flush_outbox(board, relay)
            if self._has_alert_thread_slot():
                try:
                    alert_cfg, alert_items = alerts.claim_pending_alerts(board, config_path=self.root / "hub.json")
                except Exception as e:
                    try:
                        board.log("alert_error", channel="hub", error=str(e)[:200])
                    except Exception:
                        pass
                    alert_cfg, alert_items = None, []
        self._spawn_hub_alerts(alert_cfg, alert_items, log_fn=board_log)

    def push(self, auth_device: str, raw_env: dict) -> dict:
        res = self._insert_envelope(auth_device, raw_env)
        if raw_env.get("to_device") == self.device_id:
            self._process_hub_requests()
        self.maybe_cleanup()
        return res

    def pull(self, device: str, cursor: str | None = None, limit: int = 100,
             _cleanup: bool = True) -> tuple[list[dict], str | None]:
        """Return unacknowledged non-expired envelopes for `device` without starving behind stalled files."""
        if _cleanup:
            self.maybe_cleanup()
        now = self.now()
        lim = max(1, int(limit))
        after_seq = int(cursor) if (isinstance(cursor, str) and cursor.isdigit()) else 0
        with self._lock:
            rows_after = self.db.execute(
                "SELECT seq, envelope FROM hub_envelopes"
                " WHERE to_device=? AND acked_at IS NULL AND expires_at >= ? AND seq > ?"
                " ORDER BY seq LIMIT ?",
                (device, now, after_seq, lim),
            ).fetchall()
            rows_wrap = []
            if after_seq > 0 and len(rows_after) < lim:
                rows_wrap = self.db.execute(
                    "SELECT seq, envelope FROM hub_envelopes"
                    " WHERE to_device=? AND acked_at IS NULL AND expires_at >= ? AND seq <= ?"
                    " ORDER BY seq LIMIT ?",
                    (device, now, after_seq, lim - len(rows_after)),
                ).fetchall()
            rows = list(rows_after) + list(rows_wrap)
            cursor_seq = rows_after[-1]["seq"] if rows_after else (rows_wrap[-1]["seq"] if rows_wrap else None)
            envs = [json.loads(r["envelope"]) for r in rows]
            if len(rows) >= lim and all(isinstance(e, dict) and e.get("kind") == "file" for e in envs):
                nf_cap = max(1, lim // 2)
                nf_rows = self.db.execute(
                    "SELECT seq, envelope FROM hub_envelopes"
                    " WHERE to_device=? AND acked_at IS NULL AND expires_at >= ?"
                    " AND COALESCE(json_extract(envelope, '$.kind'), '') != 'file'"
                    " ORDER BY seq LIMIT ?",
                    (device, now, nf_cap),
                ).fetchall()
                if nf_rows:
                    keep_n = lim - len(nf_rows)
                    kept = rows[:keep_n]
                    cursor_seq = kept[-1]["seq"] if kept else nf_rows[-1]["seq"]
                    rows = kept + list(nf_rows)
                    envs = [json.loads(r["envelope"]) for r in rows]
        new_cursor = str(cursor_seq) if cursor_seq is not None else cursor
        return envs, new_cursor

    def ack(self, device: str, ids: list[str]) -> int:
        clean = [x for x in dict.fromkeys(ids or ()) if isinstance(x, str) and x]
        if not clean:
            return 0
        now = self.now()
        marks = ",".join("?" * len(clean))
        with self._lock:
            cur = self.db.execute(
                f"UPDATE hub_envelopes SET acked_at=? WHERE to_device=? AND acked_at IS NULL AND id IN ({marks})",
                (now, device, *clean),
            )
        return cur.rowcount

    def put_blob(self, sha256: str, data: bytes, auth_device: str | None = None) -> dict:
        if not isinstance(sha256, str) or not SHA256_RE.fullmatch(sha256):
            raise BusError(f"bad blob sha256 {sha256!r}")
        if len(data) > MAX_REPORT_CHARS:
            raise BusError(f"blob too large ({len(data)} > {MAX_REPORT_CHARS})")
        actual = hashlib.sha256(data).hexdigest()
        if actual != sha256:
            raise BusError("blob sha256 mismatch")
        dev_quota: int | None = None
        if auth_device is not None and auth_device != self.device_id:
            dev_info = self.auth.get_device(auth_device)
            tier = (dev_info or {}).get("tier") or "owner"
            if tier == "readonly":
                raise HubForbidden(f"device {auth_device!r} has tier 'readonly' and cannot upload blobs")
            dev_quota = policy.effective_quota_bytes(tier, (dev_info or {}).get("quota_bytes"))
        dst = self.root / "blobs" / f"{sha256}.bin"
        with self._lock:  # the room check, the file and its record are one step for the other request threads
            existing = self.db.execute("SELECT bytes, owner_device FROM hub_blobs WHERE sha256=?", (sha256,)).fetchone()
            if dev_quota is not None and (existing is None or existing["owner_device"] != auth_device):
                dev_used = self.db.execute(
                    "SELECT COALESCE(SUM(bytes), 0) FROM hub_blobs WHERE owner_device=?",
                    (auth_device,),
                ).fetchone()[0]
                if dev_used + len(data) > dev_quota:
                    raise HubForbidden(
                        f"device {auth_device!r} blob quota exceeded ({dev_used + len(data)} > {dev_quota} bytes)"
                    )
            if not dst.exists():
                used = self.db.execute("SELECT COALESCE(SUM(bytes), 0) FROM hub_blobs").fetchone()[0]
                if used + len(data) > self.max_blob_bytes:
                    raise HubFull(f"hub is full ({used} of {self.max_blob_bytes} bytes)")
                tmp = dst.with_name(f".{sha256}.tmp.{uuid.uuid4().hex[:8]}")
                tmp.write_bytes(data)
                if not oslayer.IS_WINDOWS:
                    os.chmod(tmp, 0o600)
                oslayer.replace(tmp, dst)
            self.db.execute(
                "INSERT INTO hub_blobs (sha256, bytes, created_at, owner_device) VALUES (?, ?, ?, ?)"
                " ON CONFLICT(sha256) DO UPDATE SET created_at=excluded.created_at,"
                " owner_device=COALESCE(hub_blobs.owner_device, excluded.owner_device)",
                (sha256, len(data), self.now(), auth_device),
            )
            if auth_device:
                self.db.execute(
                    "INSERT OR IGNORE INTO hub_blob_acl (sha256, device_id) VALUES (?, ?)",
                    (sha256, auth_device),
                )
                pending_rcpts = [
                    r["recipient_device"]
                    for r in self.db.execute(
                        "SELECT recipient_device FROM hub_pending_blob_acl WHERE sha256=? AND uploader_device=?",
                        (sha256, auth_device),
                    ).fetchall()
                ]
                for rcpt_dev in pending_rcpts:
                    self.db.execute(
                        "INSERT OR IGNORE INTO hub_blob_acl (sha256, device_id) VALUES (?, ?)",
                        (sha256, rcpt_dev),
                    )
                if pending_rcpts:
                    self.db.execute(
                        "DELETE FROM hub_pending_blob_acl WHERE sha256=? AND uploader_device=?",
                        (sha256, auth_device),
                    )
        return {"sha256": sha256, "bytes": len(data)}

    def get_blob(self, sha256: str, auth_device: str | None = None) -> bytes | None:
        if not isinstance(sha256, str) or not SHA256_RE.fullmatch(sha256):
            return None
        p = self.root / "blobs" / f"{sha256}.bin"
        if not p.is_file():
            return None
        if auth_device is not None and auth_device != self.device_id:
            dev_info = self.auth.get_device(auth_device)
            tier = (dev_info or {}).get("tier") or "owner"
            if tier != "owner":
                now = self.now()
                with self._lock:
                    exists = self.db.execute("SELECT 1 FROM hub_blobs WHERE sha256=? LIMIT 1", (sha256,)).fetchone()
                    if exists is None or not p.is_file():
                        return None
                    allowed = self.db.execute(
                        "SELECT 1 FROM hub_blob_acl WHERE sha256=? AND device_id=? LIMIT 1",
                        (sha256, auth_device),
                    ).fetchone()
                    if allowed is None:
                        pending = self.db.execute(
                            "SELECT 1 FROM hub_pending_blob_acl"
                            " WHERE sha256=? AND recipient_device=? AND created_at >= ? LIMIT 1",
                            (sha256, auth_device, now - 86400.0),
                        ).fetchone()
                        if pending is not None:
                            return None
                if allowed is None:
                    raise HubForbidden(f"device {auth_device!r} is not authorized to read blob {sha256[:12]}")
        return p.read_bytes() if p.is_file() else None

    def publish_presence(self, auth_device: str, record: dict) -> None:
        if not isinstance(record, dict):
            raise BusError("presence record must be a JSON object")
        if auth_device != self.device_id:
            dev_info = self.auth.get_device(auth_device)
            if ((dev_info or {}).get("tier") or "owner") == "readonly":
                raise HubForbidden(f"device {auth_device!r} has tier 'readonly' and cannot publish presence")
        sessions = record.get("sessions")
        if sessions is not None:
            if not isinstance(sessions, list):
                raise BusError("presence sessions must be a JSON array")
            for s in sessions:
                if not isinstance(s, dict) or not isinstance(s.get("address"), str) or not s["address"].strip():
                    raise BusError("each presence session must be an object with a non-empty string 'address'")
        node_exposures = record.get("node_exposures")
        if node_exposures is not None:
            if not isinstance(node_exposures, dict):
                raise BusError("presence node_exposures must be a JSON object")
            for k, v in node_exposures.items():
                if not isinstance(k, str) or not k.strip() or not isinstance(v, dict):
                    raise BusError("presence node_exposures entries must map non-empty address strings to objects")
        rec = {k: v for k, v in record.items() if k != "node_exposures"}
        rec["device"] = auth_device
        now = self.now()
        with self._lock:
            self.db.execute(
                "INSERT INTO hub_presence (device, record, updated_at) VALUES (?, ?, ?)"
                " ON CONFLICT(device) DO UPDATE SET record=excluded.record, updated_at=excluded.updated_at",
                (auth_device, json.dumps(rec, ensure_ascii=False), now),
            )
            if node_exposures is not None:
                # Authoritative table of all registered `nodes` on `auth_device` (including temporarily closed sessions):
                # prune only nodes actually removed from `nodes`.
                self.db.execute("DELETE FROM hub_node_exposure WHERE device=?", (auth_device,))
                for addr_k, meta in node_exposures.items():
                    s_role = meta.get("role") if isinstance(meta.get("role"), str) else ""
                    s_lead = meta.get("lead") if isinstance(meta.get("lead"), str) and meta.get("lead") else None
                    s_exp = meta.get("expose") if isinstance(meta.get("expose"), str) and meta.get("expose") in policy.VALID_EXPOSE else "all"
                    self.db.execute(
                        "INSERT OR REPLACE INTO hub_node_exposure (device, address, role, lead, expose, updated_at)"
                        " VALUES (?, ?, ?, ?, ?, ?)",
                        (auth_device, addr_k.strip(), s_role, s_lead, s_exp, now),
                    )
            if sessions is not None:
                for s in sessions:
                    s_role = s.get("role") if isinstance(s.get("role"), str) else ""
                    s_lead = s.get("lead") if isinstance(s.get("lead"), str) and s.get("lead") else None
                    s_exp = s.get("expose") if isinstance(s.get("expose"), str) and s.get("expose") in policy.VALID_EXPOSE else "all"
                    self.db.execute(
                        "INSERT OR REPLACE INTO hub_node_exposure (device, address, role, lead, expose, updated_at)"
                        " VALUES (?, ?, ?, ?, ?, ?)",
                        (auth_device, s["address"].strip(), s_role, s_lead, s_exp, now),
                    )

    def list_presence(self, max_age: float | None = None, viewer_device: str | None = None) -> dict[str, dict]:
        """Return fresh presence records for non-revoked devices (filtered by `viewer_device`'s tier when given)."""
        cutoff = self.now() - (self.presence_ttl if max_age is None else float(max_age))
        with self._lock:
            rows = self.db.execute(
                "SELECT p.device, p.record FROM hub_presence p"
                " JOIN hub_devices d ON d.device_id = p.device"
                " WHERE d.revoked_at IS NULL AND p.updated_at >= ?"
                " ORDER BY p.device",
                (cutoff,),
            ).fetchall()
        raw = {r["device"]: json.loads(r["record"]) for r in rows}
        if viewer_device is None or viewer_device == self.device_id:
            return raw
        dev_info = self.auth.get_device(viewer_device)
        tier = (dev_info or {}).get("tier") or "owner"
        if tier == "owner":
            return raw
        targets = (dev_info or {}).get("allow_targets") or []
        viewer_leads: set[str] = set()
        own_rec = raw.get(viewer_device) or {}
        for s in (own_rec.get("sessions") or ()) if isinstance(own_rec, dict) else ():
            if isinstance(s, dict) and isinstance(s.get("lead"), str) and s["lead"]:
                viewer_leads.add(s["lead"])
        creators: set[str] = set()
        with self._board_lock:
            board = self._get_board_locked(create=False)
            if board is not None:
                for trow in board.list_tasks():
                    asg_s = trow.get("assignee") if isinstance(trow.get("assignee"), str) else ""
                    own_s = trow.get("owner") if isinstance(trow.get("owner"), str) else ""
                    if asg_s.startswith(f"{viewer_device}/") or own_s.startswith(f"{viewer_device}/"):
                        cr = trow.get("creator")
                        if isinstance(cr, str) and cr:
                            creators.add(cr)
        return policy.filter_presence_for_viewer(
            raw, viewer_device, tier, targets,
            viewer_leads=viewer_leads, allowed_creators=creators,
        )

    def maybe_cleanup(self, keep_acked: float = 86400.0, blob_grace: float = 3600.0) -> dict | None:
        """Run periodic cleanup at most once per `cleanup_interval` during normal hub operation."""
        now = self.now()
        with self._lock:
            if self._closed or (now - self._last_cleanup) < self.cleanup_interval:
                return None
            self._last_cleanup = now
        return self.cleanup(keep_acked=keep_acked, blob_grace=blob_grace)

    def cleanup(self, keep_acked: float = 86400.0, blob_grace: float = 3600.0) -> dict:
        """Delete expired envelopes, old acked envelopes, stale presence, and unreferenced blobs."""
        now = self.now()
        with self._lock:
            if self._closed:
                return {"expired": 0, "acked": 0, "blobs": 0, "presence": 0}
            c1 = self.db.execute("DELETE FROM hub_envelopes WHERE expires_at < ?", (now,)).rowcount
            c2 = self.db.execute(
                "DELETE FROM hub_envelopes WHERE acked_at IS NOT NULL AND acked_at < ?",
                (now - float(keep_acked),),
            ).rowcount
            self.db.execute(
                "DELETE FROM hub_pending_blob_acl WHERE created_at < ?",
                (now - float(keep_acked),),
            )
            c_pres = self.db.execute(
                "DELETE FROM hub_presence WHERE updated_at < ? OR device IN "
                "(SELECT device_id FROM hub_devices WHERE revoked_at IS NOT NULL)",
                (now - self.presence_ttl,),
            ).rowcount
            self.db.execute(
                "DELETE FROM hub_node_exposure WHERE device IN "
                "(SELECT device_id FROM hub_devices WHERE revoked_at IS NOT NULL)"
            )
            rows = self.db.execute("SELECT envelope, acked_at FROM hub_envelopes").fetchall()
            blob_rows = {r["sha256"]: r["created_at"] for r in self.db.execute("SELECT sha256, created_at FROM hub_blobs").fetchall()}
        keep_shas: set[str] = set()
        for r in rows:
            try:
                env = json.loads(r["envelope"])
                blob = env.get("blob")
                if isinstance(blob, dict) and isinstance(blob.get("sha256"), str):
                    keep_shas.add(blob["sha256"])
                if r["acked_at"] is None:  # the receiver acks a file when it has all of it
                    keep_shas.update(env.get("chunks") or ())
            except ValueError:
                pass
        deleted_blobs = 0
        blobs_dir = self.root / "blobs"
        if blobs_dir.is_dir():
            for f in blobs_dir.iterdir():
                if not f.is_file() or not f.name.endswith(".bin"):
                    continue
                sha = f.name[:-4]
                if sha in keep_shas:
                    continue
                created = blob_rows.get(sha)
                age = (now - created) if created is not None else (time.time() - f.stat().st_mtime)
                if age >= blob_grace:
                    try:
                        with self._lock:
                            if self._closed:
                                break
                            r = self.db.execute("SELECT created_at FROM hub_blobs WHERE sha256=?", (sha,)).fetchone()
                            if r is not None and r["created_at"] != created:
                                continue  # sent again since the check above: its envelope is on the way
                            f.unlink(missing_ok=True)
                            self.db.execute("DELETE FROM hub_blobs WHERE sha256=?", (sha,))
                            self.db.execute("DELETE FROM hub_blob_acl WHERE sha256=?", (sha,))
                            self.db.execute("DELETE FROM hub_pending_blob_acl WHERE sha256=?", (sha,))
                        deleted_blobs += 1
                    except OSError:
                        pass
        try:
            sweep.rotate_open_log_file(self.root / "hub.log", self.log_max_bytes)
        except OSError:
            pass
        wal_path = self.root / "hub.db-wal"
        try:
            wal_bytes = wal_path.stat().st_size if wal_path.exists() else 0
        except OSError:
            wal_bytes = 0
        if (c1 + c2 + c_pres + deleted_blobs) > 0 or wal_bytes > 1_048_576:
            mode = "TRUNCATE" if wal_bytes > 4_194_304 else "PASSIVE"
            with self._lock:
                if not self._closed:
                    try:
                        self.db.execute(f"PRAGMA wal_checkpoint({mode})")
                    except sqlite3.Error:
                        pass
        self._sweep_board()
        return {"expired": c1, "acked": c2, "blobs": deleted_blobs, "presence": c_pres}

    def _sweep_board(self) -> None:
        """Sync hub presence into the authoritative board, sweep lapsed leases/queued tasks, and flush notices."""
        with self._board_lock:
            board = self._get_board_locked(create=False)
            if board is None:
                return
            relay = _HubInternalRelay(self)
            fresh_peers = self.list_presence()
            sync.sync_remote_presence(board, relay)
            now = self.now()
            if fresh_peers:
                marks = ",".join("?" * len(fresh_peers))
                board.db.execute(
                    f"UPDATE remote_sessions SET expires_at = ? WHERE expires_at >= ? AND device NOT IN ({marks})",
                    (now - 1.0, now, *fresh_peers.keys()),
                )
            else:
                board.db.execute("UPDATE remote_sessions SET expires_at = ? WHERE expires_at >= ?", (now - 1.0, now))

            live_map = {(r["device"], r["address"]): r for r in board.remote_sessions_list()}

            def board_liveness(address: str) -> bool | None:
                if not address or address == "bus" or address.startswith("user:"):
                    return None
                try:
                    dev, local = parse_address(address, allow_device=True)
                except BusError:
                    return None
                if not dev or dev == self.device_id:
                    return False
                if dev not in fresh_peers:
                    return False
                if not local.startswith("@"):
                    # publish_local_presence only includes joined @name nodes; native session IDs have unknown liveness.
                    return None
                rec = live_map.get((dev, local))
                if rec is None:
                    return False
                st = rec.get("state")
                if st == "gone":
                    return False
                if st in ("?", "no token") or (rec.get("kind") == "codex" and not st):
                    return None
                return True

            from .. import alerts
            board_log = board.log
            sweep.maybe_sweep(board, liveness=board_liveness, dispatch_alerts=False)
            sync.flush_outbox(board, relay)
            if self._has_alert_thread_slot():
                try:
                    alert_cfg, alert_items = alerts.claim_pending_alerts(board, config_path=self.root / "hub.json")
                except Exception as e:
                    try:
                        board.log("alert_error", channel="hub", error=str(e)[:200])
                    except Exception:
                        pass
                    alert_cfg, alert_items = None, []
        self._spawn_hub_alerts(alert_cfg, alert_items, log_fn=board_log)

    def status_snapshot(self, viewer_device: str) -> dict:
        """Return a read-only, tier-filtered status snapshot for `viewer_device` (`/api/status` and `/ui`)."""
        from .ui import build_status_snapshot
        return build_status_snapshot(self, viewer_device)

    def close(self) -> None:
        self.wait_alerts(timeout=1.0)
        with self._board_lock:
            board, self._board = self._board, None
            with self._lock:
                if not self._closed:
                    self._closed = True
                    self.db.close()
            if board is not None:
                board.close()

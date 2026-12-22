"""Hub SQLite store: per-device envelope queues, content-addressed blobs, presence, and hub task authority (DESIGN.md 9.7, 9.8 Phase 2)."""
import hashlib
import json
import os
import sqlite3
import threading
import time
import uuid
from pathlib import Path

from .. import oslayer, sync
from ..address import check_device_id, parse_address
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
    created_at REAL NOT NULL
);
"""


def _check_sender_device(auth_device: str, env: dict) -> None:
    """Ensure both `from_device` and the `from` address belong to `auth_device`."""
    if env["from_device"] != auth_device:
        raise BusError(f"envelope from_device {env['from_device']!r} != authenticated device {auth_device!r}")
    sender = env["from"]
    if sender == f"{auth_device}/bus" or sender.startswith("user:"):
        return
    dev, _ = parse_address(sender, allow_device=True)
    if dev != auth_device:
        raise BusError(f"envelope sender {sender!r} does not belong to authenticated device {auth_device!r}")


MAX_BLOB_BYTES = 4 * 1024 ** 3  # all blobs of the hub: file chunks and reports


class HubFull(BusError):
    """The hub has no room for one more blob now."""


class _HubInternalRelay(Relay):
    """In-process Relay adapter used by the hub's own authoritative task board."""

    def __init__(self, store: "HubStore"):
        self.store = store

    def push(self, envelope: dict) -> None:
        self.store._insert_envelope(self.store.device_id, envelope)

    def pull(self, cursor: str | None = None) -> tuple[list[dict], str | None]:
        return self.store.pull(self.store.device_id, cursor=cursor)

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
        self._closed = False
        self._last_cleanup = self.now()
        self.db.executescript(HUB_SCHEMA)
        self.auth = HubAuth(self.db, now=self.now, lock=self._lock, reserved_ids=(self.device_id,))

    def _insert_envelope(self, auth_device: str, raw_env: dict) -> dict:
        env = validate_envelope(raw_env)
        _check_sender_device(auth_device, env)
        now = self.now()
        exp = now + float(env["ttl_sec"])
        body = json.dumps(env, ensure_ascii=False)
        with self._lock:
            self.db.execute(
                "INSERT OR IGNORE INTO hub_envelopes (id, from_device, to_device, envelope, created_at, expires_at)"
                " VALUES (?, ?, ?, ?, ?, ?)",
                (env["id"], env["from_device"], env["to_device"], body, now, exp),
            )
            row = self.db.execute("SELECT seq, id FROM hub_envelopes WHERE id=?", (env["id"],)).fetchone()
        return {"seq": row["seq"], "id": row["id"]}

    def _process_hub_requests(self) -> None:
        """Apply envelopes addressed to this hub's authoritative task board and enqueue peer syncs."""
        with self._board_lock:
            if self._closed:
                return
            relay = _HubInternalRelay(self)
            board = Bus(
                root=self.root / "board",
                settings=Settings(device_id=self.device_id, cross_device=True),
                now=self.now,
            )
            try:
                sync.pull_and_apply(board, relay, relay_name="hub-local")
                sync.flush_outbox(board, relay)
            finally:
                board.close()

    def push(self, auth_device: str, raw_env: dict) -> dict:
        res = self._insert_envelope(auth_device, raw_env)
        if raw_env.get("to_device") == self.device_id:
            self._process_hub_requests()
        self.maybe_cleanup()
        return res

    def pull(self, device: str, cursor: str | None = None, limit: int = 100) -> tuple[list[dict], str | None]:
        """Return unacknowledged non-expired envelopes for `device` in arrival order."""
        self.maybe_cleanup()
        now = self.now()
        with self._lock:
            rows = self.db.execute(
                "SELECT seq, envelope FROM hub_envelopes WHERE to_device=? AND acked_at IS NULL AND expires_at >= ?"
                " ORDER BY seq LIMIT ?",
                (device, now, int(limit)),
            ).fetchall()
        envs = [json.loads(r["envelope"]) for r in rows]
        new_cursor = str(rows[-1]["seq"]) if rows else cursor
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

    def put_blob(self, sha256: str, data: bytes) -> dict:
        if not isinstance(sha256, str) or not SHA256_RE.fullmatch(sha256):
            raise BusError(f"bad blob sha256 {sha256!r}")
        if len(data) > MAX_REPORT_CHARS:
            raise BusError(f"blob too large ({len(data)} > {MAX_REPORT_CHARS})")
        actual = hashlib.sha256(data).hexdigest()
        if actual != sha256:
            raise BusError("blob sha256 mismatch")
        dst = self.root / "blobs" / f"{sha256}.bin"
        with self._lock:  # the room check, the file and its record are one step for the other request threads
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
                "INSERT INTO hub_blobs (sha256, bytes, created_at) VALUES (?, ?, ?)"
                " ON CONFLICT(sha256) DO UPDATE SET created_at=excluded.created_at",  # a new grace time
                (sha256, len(data), self.now()),
            )
        return {"sha256": sha256, "bytes": len(data)}

    def get_blob(self, sha256: str) -> bytes | None:
        if not isinstance(sha256, str) or not SHA256_RE.fullmatch(sha256):
            return None
        p = self.root / "blobs" / f"{sha256}.bin"
        return p.read_bytes() if p.is_file() else None

    def publish_presence(self, auth_device: str, record: dict) -> None:
        if not isinstance(record, dict):
            raise BusError("presence record must be a JSON object")
        rec = {**record, "device": auth_device}
        now = self.now()
        with self._lock:
            self.db.execute(
                "INSERT INTO hub_presence (device, record, updated_at) VALUES (?, ?, ?)"
                " ON CONFLICT(device) DO UPDATE SET record=excluded.record, updated_at=excluded.updated_at",
                (auth_device, json.dumps(rec, ensure_ascii=False), now),
            )

    def list_presence(self, max_age: float | None = None) -> dict[str, dict]:
        """Return fresh presence records for non-revoked devices only."""
        cutoff = self.now() - (self.presence_ttl if max_age is None else float(max_age))
        with self._lock:
            rows = self.db.execute(
                "SELECT p.device, p.record FROM hub_presence p"
                " JOIN hub_devices d ON d.device_id = p.device"
                " WHERE d.revoked_at IS NULL AND p.updated_at >= ?"
                " ORDER BY p.device",
                (cutoff,),
            ).fetchall()
        return {r["device"]: json.loads(r["record"]) for r in rows}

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
            c_pres = self.db.execute(
                "DELETE FROM hub_presence WHERE updated_at < ? OR device IN "
                "(SELECT device_id FROM hub_devices WHERE revoked_at IS NOT NULL)",
                (now - self.presence_ttl,),
            ).rowcount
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
                        deleted_blobs += 1
                    except OSError:
                        pass
        return {"expired": c1, "acked": c2, "blobs": deleted_blobs, "presence": c_pres}

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._closed = True
                self.db.close()

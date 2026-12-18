"""Hub device authentication: per-device bearer tokens stored as SHA-256 hashes (DESIGN.md 9.5, 9.8)."""
import hashlib
import hmac
import secrets
import sqlite3
import threading
import time

from ..address import check_device_id
from ..store import BusError

AUTH_SCHEMA = """
CREATE TABLE IF NOT EXISTS hub_devices (
    device_id TEXT PRIMARY KEY,
    token_hash TEXT NOT NULL,
    created_at REAL NOT NULL,
    revoked_at REAL
);
"""


def hash_token(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


class HubAuth:
    """Device registry and bearer-token verifier backed by `hub.db`."""

    def __init__(self, db: sqlite3.Connection, now=time.time, lock=None, reserved_ids=()):
        self.db = db
        self.now = now
        self._lock = lock or threading.Lock()
        self._reserved = frozenset(reserved_ids or ())
        with self._lock:
            self.db.executescript(AUTH_SCHEMA)

    def add_device(self, device_id: str) -> dict:
        """Register or rotate a device token. Returns plaintext token once; stores only SHA-256."""
        check_device_id(device_id)
        if device_id in self._reserved:
            raise BusError(f"device_id {device_id!r} is reserved for the hub itself")
        token = secrets.token_urlsafe(32)
        h = hash_token(token)
        now = self.now()
        with self._lock:
            self.db.execute(
                "INSERT INTO hub_devices (device_id, token_hash, created_at, revoked_at) VALUES (?, ?, ?, NULL)"
                " ON CONFLICT(device_id) DO UPDATE SET token_hash=excluded.token_hash,"
                " created_at=excluded.created_at, revoked_at=NULL",
                (device_id, h, now),
            )
        return {"device_id": device_id, "token": token, "created_at": now}

    def revoke_device(self, device_id: str) -> bool:
        check_device_id(device_id)
        with self._lock:
            cur = self.db.execute(
                "UPDATE hub_devices SET revoked_at=? WHERE device_id=? AND revoked_at IS NULL",
                (self.now(), device_id),
            )
        return cur.rowcount == 1

    def list_devices(self) -> list[dict]:
        with self._lock:
            rows = self.db.execute(
                "SELECT device_id, created_at, revoked_at FROM hub_devices ORDER BY device_id"
            ).fetchall()
        return [dict(r) for r in rows]

    def verify(self, token: str | None) -> str | None:
        """Return `device_id` for a valid active bearer token, else None."""
        if not isinstance(token, str) or len(token) < 16:
            return None
        want = hash_token(token)
        with self._lock:
            rows = self.db.execute(
                "SELECT device_id, token_hash FROM hub_devices WHERE revoked_at IS NULL"
            ).fetchall()
        for r in rows:
            if hmac.compare_digest(r["token_hash"], want):
                return r["device_id"]
        return None

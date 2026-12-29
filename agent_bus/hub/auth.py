"""Hub device authentication and 5-tier device policy backed by `hub.db` (DESIGN.md 9.5, 9.8)."""
import hashlib
import hmac
import json
import secrets
import sqlite3
import threading
import time

from .. import policy
from ..address import check_device_id
from ..store import BusError

AUTH_SCHEMA = """
CREATE TABLE IF NOT EXISTS hub_devices (
    device_id TEXT PRIMARY KEY,
    token_hash TEXT NOT NULL,
    created_at REAL NOT NULL,
    revoked_at REAL,
    tier TEXT NOT NULL DEFAULT 'owner',
    allow_targets TEXT,
    quota_bytes INTEGER
);
"""

_UNSET = object()


def hash_token(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def _decode_device_row(r) -> dict:
    d = dict(r)
    raw_t = d.get("allow_targets")
    try:
        parsed = json.loads(raw_t) if raw_t else []
    except (TypeError, ValueError):
        parsed = []
    d["allow_targets"] = parsed if isinstance(parsed, list) else []
    d["tier"] = d.get("tier") or "owner"
    return d


class HubAuth:
    """Device registry, 5-tier policy store, and bearer-token verifier backed by `hub.db`."""

    def __init__(self, db: sqlite3.Connection, now=time.time, lock=None, reserved_ids=()):
        self.db = db
        self.now = now
        self._lock = lock or threading.Lock()
        self._reserved = frozenset(reserved_ids or ())
        with self._lock:
            self.db.executescript(AUTH_SCHEMA)
            cols = {r[1] for r in self.db.execute("PRAGMA table_info(hub_devices)").fetchall()}
            for name, decl in (
                ("tier", "TEXT NOT NULL DEFAULT 'owner'"),
                ("allow_targets", "TEXT"),
                ("quota_bytes", "INTEGER"),
            ):
                if name not in cols:
                    self.db.execute(f"ALTER TABLE hub_devices ADD COLUMN {name} {decl}")

    def add_device(self, device_id: str, *, tier: str | None = None,
                   allow_targets: list[str] | None = None, quota_bytes=_UNSET) -> dict:
        """Register or rotate a device token (and optionally set its tier, allow_targets, and blob quota)."""
        check_device_id(device_id)
        if device_id in self._reserved:
            raise BusError(f"device_id {device_id!r} is reserved for the hub itself")
        checked_tier = policy.check_tier(tier) if tier is not None else None
        checked_targets = policy.normalize_allow_targets(allow_targets) if allow_targets is not None else None
        if quota_bytes is not _UNSET and quota_bytes is not None:
            if isinstance(quota_bytes, bool) or not isinstance(quota_bytes, int) or quota_bytes < 0:
                raise BusError(f"bad quota_bytes {quota_bytes!r}")
        token = secrets.token_urlsafe(32)
        h = hash_token(token)
        now = self.now()
        with self._lock:
            existing = self.db.execute(
                "SELECT tier, allow_targets, quota_bytes FROM hub_devices WHERE device_id=?",
                (device_id,),
            ).fetchone()
            eff_tier = checked_tier or (existing["tier"] if existing else "owner")
            if checked_targets is not None:
                eff_targets_json = json.dumps(checked_targets, ensure_ascii=False)
            else:
                eff_targets_json = existing["allow_targets"] if existing else None
            if quota_bytes is not _UNSET:
                eff_quota = quota_bytes
            else:
                eff_quota = existing["quota_bytes"] if existing else None
            self.db.execute(
                "INSERT INTO hub_devices (device_id, token_hash, created_at, revoked_at, tier, allow_targets, quota_bytes)"
                " VALUES (?, ?, ?, NULL, ?, ?, ?)"
                " ON CONFLICT(device_id) DO UPDATE SET token_hash=excluded.token_hash,"
                " created_at=excluded.created_at, revoked_at=NULL,"
                " tier=excluded.tier, allow_targets=excluded.allow_targets, quota_bytes=excluded.quota_bytes",
                (device_id, h, now, eff_tier, eff_targets_json, eff_quota),
            )
            row = self.db.execute(
                "SELECT device_id, created_at, revoked_at, tier, allow_targets, quota_bytes"
                " FROM hub_devices WHERE device_id=?",
                (device_id,),
            ).fetchone()
        info = _decode_device_row(row)
        return {
            "device_id": device_id,
            "token": token,
            "created_at": now,
            "tier": info["tier"],
            "allow_targets": info["allow_targets"],
            "quota_bytes": info["quota_bytes"],
        }

    def set_device_policy(self, device_id: str, *, tier: str | None = None,
                          allow_targets: list[str] | None = None, quota_bytes=_UNSET) -> dict:
        check_device_id(device_id)
        checked_tier = policy.check_tier(tier) if tier is not None else None
        checked_targets = policy.normalize_allow_targets(allow_targets) if allow_targets is not None else None
        if quota_bytes is not _UNSET and quota_bytes is not None:
            if isinstance(quota_bytes, bool) or not isinstance(quota_bytes, int) or quota_bytes < 0:
                raise BusError(f"bad quota_bytes {quota_bytes!r}")
        with self._lock:
            existing = self.db.execute(
                "SELECT * FROM hub_devices WHERE device_id=?", (device_id,)
            ).fetchone()
            if existing is None:
                raise BusError(f"unknown hub device {device_id!r}")
            eff_tier = checked_tier or existing["tier"] or "owner"
            eff_targets = (
                json.dumps(checked_targets, ensure_ascii=False)
                if checked_targets is not None else existing["allow_targets"]
            )
            eff_quota = quota_bytes if quota_bytes is not _UNSET else existing["quota_bytes"]
            self.db.execute(
                "UPDATE hub_devices SET tier=?, allow_targets=?, quota_bytes=? WHERE device_id=?",
                (eff_tier, eff_targets, eff_quota, device_id),
            )
            row = self.db.execute(
                "SELECT device_id, created_at, revoked_at, tier, allow_targets, quota_bytes"
                " FROM hub_devices WHERE device_id=?",
                (device_id,),
            ).fetchone()
        return _decode_device_row(row)

    def get_device(self, device_id: str) -> dict | None:
        with self._lock:
            row = self.db.execute(
                "SELECT device_id, created_at, revoked_at, tier, allow_targets, quota_bytes"
                " FROM hub_devices WHERE device_id=?",
                (device_id,),
            ).fetchone()
        return _decode_device_row(row) if row is not None else None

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
                "SELECT device_id, created_at, revoked_at, tier, allow_targets, quota_bytes"
                " FROM hub_devices ORDER BY device_id"
            ).fetchall()
        return [_decode_device_row(r) for r in rows]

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

"""Pathway C: Sync-folder relay (DESIGN.md 9.4, 9.8 Phase 3).

Works over any shared/synced folder (Syncthing, Dropbox, Google Drive, OneDrive, iCloud Drive, SMB/NFS)
with zero server and zero open ports. Rules enforced here:
- One writer per file: each device writes only `outbox/<dev>/<yyyymmdd>.jsonl`, `acks/<dev>/<yyyymmdd>.jsonl`,
  `presence/<dev>.json`, and `blobs/<dev>/<sha256>.bin`.
- Readers keep per-file byte-offset cursors in local `bus.db` (`relay_cursors`), never in the shared folder.
- Partial lines without a trailing newline are skipped until the next pull.
- Day files arriving out of order are read independently via per-file offsets.
- Optional `age` encryption (`Cipher`) encrypts `payload`, report blobs, and presence sessions while keeping
  routing headers plain text.
- A device deletes only its own closed day files (when all peers acked every line, or after `retain_days`),
  own old ack files, and unreferenced own blobs. It never deletes another device's files.
"""
import base64
import datetime
import hashlib
import json
import os
import re
import time
from pathlib import Path

from .. import oslayer
from ..address import DEVICE_RE, check_device_id, parse_address, parse_peer_address
from ..envelope import SHA256_RE, validate_envelope
from ..store import MAX_REPORT_CHARS, BusError, tmp_name
from .base import Relay, RelayOffline

DAY_FILE_RE = re.compile(r"^\d{8}\.jsonl$")
BLOB_FILE_RE = re.compile(r"^[0-9a-f]{64}\.bin$")
CONFLICT_RE = re.compile(r"(conflicted copy|sync-conflict-|-conflict-|\bconflict\b|\(\d+\))", re.IGNORECASE)
PRESENCE_CONFLICT_PATTERNS = (
    re.compile(r"^(?P<dev>[a-z0-9][a-z0-9-]{0,31})\.sync-conflict-[^/]+\.json$", re.IGNORECASE),
    re.compile(r"^(?P<dev>[a-z0-9][a-z0-9-]{0,31}) \((?:[^)]*conflicted copy[^)]*|\d+)\)\.json$", re.IGNORECASE),
    re.compile(r"^(?P<dev>[a-z0-9][a-z0-9-]{0,31})-(?:conflict|conflicted)[^/]*\.json$", re.IGNORECASE),
    re.compile(r"^(?P<dev>[a-z0-9][a-z0-9-]{0,31}) conflict[^/]*\.json$", re.IGNORECASE),
)
SECTIONS = ("outbox", "acks", "presence", "blobs")


def _presence_conflict_owner(filename: str) -> str | None:
    """Extract the exact originating device_id from a recognized presence conflict filename, else None."""
    for pat in PRESENCE_CONFLICT_PATTERNS:
        m = pat.fullmatch(filename)
        if m:
            dev = m.group("dev")
            if DEVICE_RE.fullmatch(dev):
                return dev
    return None


def _utc_day(ts: float) -> str:
    return datetime.datetime.fromtimestamp(ts, tz=datetime.timezone.utc).strftime("%Y%m%d")


def _check_sender_device(device_id: str, env: dict) -> None:
    if env["from_device"] != device_id:
        raise BusError(f"envelope from_device {env['from_device']!r} != local device {device_id!r}")
    sender = env["from"]
    if sender == f"{device_id}/bus" or sender.startswith("user:"):
        return
    dev, _ = parse_peer_address(sender, allow_user=True)
    if dev != device_id:
        raise BusError(f"envelope sender {sender!r} does not belong to local device {device_id!r}")


def _parse_cursor(cursor: str | None) -> dict[str, int]:
    if not cursor:
        return {}
    try:
        data = json.loads(cursor)
    except ValueError:
        return {}
    offs = data.get("offsets") if isinstance(data, dict) else None
    if not isinstance(offs, dict):
        return {}
    return {k: int(v) for k, v in offs.items() if isinstance(k, str) and isinstance(v, int) and v >= 0}


def _format_cursor(offsets: dict[str, int]) -> str:
    return json.dumps({"offsets": offsets}, sort_keys=True, separators=(",", ":"))


def find_conflict_copies(folder: Path, my_device: str | None = None) -> list[dict]:
    """List conflict copies and stray non-canonical files inside a sync-folder relay."""
    root = Path(folder)
    if not root.is_dir():
        return []
    found: list[dict] = []
    for section in SECTIONS:
        base = root / section
        if not base.is_dir():
            continue
        if section == "presence":
            for f in sorted(base.iterdir()):
                if not f.is_file() or f.name.startswith("."):
                    continue
                canonical = f.suffix == ".json" and bool(DEVICE_RE.fullmatch(f.stem)) and not CONFLICT_RE.search(f.name)
                if not canonical:
                    owner = _presence_conflict_owner(f.name)
                    mine = bool(my_device and owner == my_device)
                    found.append({"rel": f.relative_to(root).as_posix(), "path": str(f), "mine": mine})
            continue

        file_re = DAY_FILE_RE if section in ("outbox", "acks") else BLOB_FILE_RE
        for dev_dir in sorted(base.iterdir()):
            if not dev_dir.is_dir() or dev_dir.name.startswith("."):
                continue
            dev_name = dev_dir.name
            for f in sorted(dev_dir.iterdir()):
                if not f.is_file() or f.name.startswith("."):
                    continue
                canonical = bool(file_re.fullmatch(f.name)) and not CONFLICT_RE.search(f.name)
                if not canonical:
                    found.append({
                        "rel": f.relative_to(root).as_posix(),
                        "path": str(f),
                        "mine": bool(my_device and dev_name == my_device),
                    })
    return found


class FolderRelay(Relay):
    """Per-device handle to a shared sync folder (`outbox/`, `acks/`, `presence/`, `blobs/`)."""

    def __init__(self, folder: str | Path, device_id: str, cipher=None,
                 now=time.time, retain_days: int = 7, presence_ttl: float = 1800.0,
                 cleanup_interval: float = 300.0):
        self.root = Path(folder).expanduser()
        self.device_id = check_device_id(device_id)
        self.cipher = cipher
        self.now = now
        self.retain_days = max(1, int(retain_days))
        self.presence_ttl = float(presence_ttl)
        self.cleanup_interval = float(cleanup_interval)
        self._last_cleanup = self.now()
        self._pull_line_starts: dict[int, tuple[str, int]] = {}
        self._pull_end_offsets: dict[str, int] = {}

    def _ensure_root(self) -> None:
        if not self.root.is_dir():
            raise RelayOffline(f"sync folder not available: {self.root}")

    def _append_jsonl(self, path: Path, obj: dict) -> None:
        line = (json.dumps(obj, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            fd = os.open(str(path), os.O_RDWR | os.O_CREAT | getattr(os, "O_BINARY", 0), 0o600)
            try:
                start_size = os.lseek(fd, 0, os.SEEK_END)
                if start_size > 0:
                    os.lseek(fd, start_size - 1, os.SEEK_SET)
                    if os.read(fd, 1) != b"\n":
                        # Recover any incomplete trailing line from a prior interrupted write.
                        os.lseek(fd, 0, os.SEEK_SET)
                        chunks = []
                        rem = start_size
                        while rem > 0:
                            buf = os.read(fd, min(65536, rem))
                            if not buf:
                                break
                            chunks.append(buf)
                            rem -= len(buf)
                        tail_pos = b"".join(chunks).rfind(b"\n") + 1
                        os.ftruncate(fd, tail_pos)
                        start_size = os.lseek(fd, tail_pos, os.SEEK_SET)
                view = memoryview(line)
                written = 0
                try:
                    while written < len(line):
                        n = os.write(fd, view[written:])
                        if n <= 0:
                            raise OSError("short write to sync folder file")
                        written += n
                    os.fsync(fd)
                except OSError:
                    try:
                        os.ftruncate(fd, start_size)
                        os.fsync(fd)
                    except OSError:
                        pass
                    raise
            finally:
                os.close(fd)
        except OSError as e:
            raise RelayOffline(f"cannot write sync folder file {path}: {e}") from None

    def _write_atomic_bytes(self, path: Path, data: bytes) -> None:
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp = path.with_name(tmp_name(path.name))
            tmp.write_bytes(data)
            if not oslayer.IS_WINDOWS:
                try:
                    os.chmod(tmp, 0o600)
                except OSError:
                    pass
            oslayer.replace(tmp, path)
        except OSError as e:
            raise RelayOffline(f"cannot write sync folder file {path}: {e}") from None

    def push(self, envelope: dict) -> None:
        self._ensure_root()
        env = validate_envelope(envelope)
        _check_sender_device(self.device_id, env)
        wire = self.cipher.encrypt_envelope(env) if self.cipher is not None else env
        day = _utc_day(self.now())
        dst = self.root / "outbox" / self.device_id / f"{day}.jsonl"
        self._append_jsonl(dst, wire)
        self.maybe_cleanup()

    def pull(self, cursor: str | None = None) -> tuple[list[dict], str | None]:
        self._ensure_root()
        self.maybe_cleanup()
        offsets = _parse_cursor(cursor)
        new_offsets = dict(offsets)
        self._pull_line_starts = {}
        self._pull_end_offsets = {}
        outbox_root = self.root / "outbox"
        if not outbox_root.is_dir():
            return [], _format_cursor(new_offsets)

        envs: list[dict] = []
        existing_keys: set[str] = set()
        try:
            peer_dirs = sorted(d for d in outbox_root.iterdir()
                               if d.is_dir() and DEVICE_RE.fullmatch(d.name) and d.name != self.device_id)
        except OSError as e:
            raise RelayOffline(f"cannot scan outbox folder: {e}") from None

        for peer_dir in peer_dirs:
            peer = peer_dir.name
            try:
                day_files = sorted(f for f in peer_dir.iterdir()
                                   if f.is_file() and DAY_FILE_RE.fullmatch(f.name))
            except OSError:
                continue
            for df in day_files:
                key = f"{peer}/{df.name}"
                existing_keys.add(key)
                try:
                    size = df.stat().st_size
                except OSError:
                    continue
                off = new_offsets.get(key, 0)
                if size < off:
                    off = 0  # file was truncated/recreated; seen_envelopes drops any duplicates
                if size == off:
                    continue
                try:
                    with open(df, "rb") as fh:
                        fh.seek(off)
                        chunk = fh.read()
                except OSError:
                    continue
                if not chunk:
                    continue
                # Rule 4: skip any trailing partial line that lacks a newline.
                last_nl = chunk.rfind(b"\n")
                if last_nl < 0:
                    continue
                complete = chunk[:last_nl + 1]
                new_offsets[key] = off + len(complete)
                pos = 0
                for full_line in complete.splitlines(keepends=True):
                    line_start = off + pos
                    pos += len(full_line)
                    raw_line = full_line.rstrip(b"\r\n")
                    if not raw_line.strip():
                        continue
                    try:
                        raw = json.loads(raw_line.decode("utf-8"))
                    except (ValueError, UnicodeDecodeError):
                        bad_obj = {"v": 0, "error": "malformed jsonl line"}
                        self._pull_line_starts[id(bad_obj)] = (key, line_start)
                        envs.append(bad_obj)
                        continue
                    if not isinstance(raw, dict):
                        bad_obj = {"v": 0, "error": "non-object jsonl line"}
                        self._pull_line_starts[id(bad_obj)] = (key, line_start)
                        envs.append(bad_obj)
                        continue
                    if raw.get("to_device") != self.device_id:
                        continue
                    if raw.get("from_device") != peer:
                        bad_obj = {"id": raw.get("id"), "v": 0,
                                   "error": f"from_device {raw.get('from_device')!r} != peer dir {peer!r}"}
                        self._pull_line_starts[id(bad_obj)] = (key, line_start)
                        envs.append(bad_obj)
                        continue
                    if self.cipher is not None:
                        try:
                            raw = self.cipher.decrypt_envelope(raw)
                        except BusError as e:
                            bad_obj = {"id": raw.get("id"), "v": 0, "error": str(e)[:200]}
                            self._pull_line_starts[id(bad_obj)] = (key, line_start)
                            envs.append(bad_obj)
                            continue
                    self._pull_line_starts[id(raw)] = (key, line_start)
                    envs.append(raw)

        # Prune cursor entries for peer day files that have been cleaned up.
        for k in list(new_offsets):
            if k not in existing_keys:
                del new_offsets[k]
        self._pull_end_offsets = dict(new_offsets)
        return envs, _format_cursor(new_offsets)

    def adjust_cursor(self, new_cursor: str | None, retry_envs: list[dict]) -> str | None:
        if new_cursor is None:
            return None
        if not retry_envs:
            return new_cursor
        safe = dict(self._pull_end_offsets)
        for raw in retry_envs:
            info = self._pull_line_starts.get(id(raw))
            if info is not None:
                key, line_start = info
                safe[key] = min(safe[key], line_start) if key in safe else line_start
        return _format_cursor(safe)

    def ack(self, ids: list[str]) -> None:
        self._ensure_root()
        clean = [x for x in dict.fromkeys(ids or ()) if isinstance(x, str) and x]
        if not clean:
            return
        now = self.now()
        dst = self.root / "acks" / self.device_id / f"{_utc_day(now)}.jsonl"
        for env_id in clean:
            self._append_jsonl(dst, {"id": env_id, "acked_at": now})

    def put_blob(self, sha256: str, data: bytes) -> None:
        self._ensure_root()
        if not isinstance(sha256, str) or not SHA256_RE.fullmatch(sha256):
            raise BusError(f"bad blob sha256 {sha256!r}")
        if len(data) > MAX_REPORT_CHARS:
            raise BusError(f"blob too large ({len(data)} > {MAX_REPORT_CHARS})")
        if hashlib.sha256(data).hexdigest() != sha256:
            raise BusError("blob sha256 mismatch")
        dst = self.root / "blobs" / self.device_id / f"{sha256}.bin"
        if dst.is_file():
            return
        wire = self.cipher.encrypt_bytes(data) if self.cipher is not None else data
        self._write_atomic_bytes(dst, wire)

    def get_blob(self, sha256: str) -> bytes | None:
        self._ensure_root()
        if not isinstance(sha256, str) or not SHA256_RE.fullmatch(sha256):
            return None
        blobs_root = self.root / "blobs"
        if not blobs_root.is_dir():
            return None
        try:
            dev_dirs = sorted(d for d in blobs_root.iterdir() if d.is_dir() and DEVICE_RE.fullmatch(d.name))
        except OSError as e:
            raise RelayOffline(f"cannot scan blobs folder: {e}") from None
        for d in dev_dirs:
            p = d / f"{sha256}.bin"
            if not p.is_file():
                continue
            try:
                raw = p.read_bytes()
            except OSError as e:
                raise RelayOffline(f"cannot read blob {p}: {e}") from None
            plain = self.cipher.decrypt_bytes(raw) if self.cipher is not None else raw
            if hashlib.sha256(plain).hexdigest() != sha256:
                raise BusError(f"blob {sha256[:12]} sha256 mismatch")
            return plain
        return None

    def publish_presence(self, record: dict) -> None:
        self._ensure_root()
        if not isinstance(record, dict):
            raise BusError("presence record must be a JSON object")
        now = self.now()
        rec: dict = {"device": self.device_id, "pub_id": record.get("pub_id"), "updated_at": now,
                     "caps": list(record.get("caps") or [])}
        sessions = list(record.get("sessions") or [])
        if self.cipher is not None:
            raw_s = json.dumps(sessions, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            rec["sessions_enc"] = {
                "_enc": self.cipher.scheme,
                "ciphertext": base64.b64encode(self.cipher.encrypt_bytes(raw_s)).decode("ascii"),
            }
        else:
            rec["sessions"] = sessions
        dst = self.root / "presence" / f"{self.device_id}.json"
        self._write_atomic_bytes(dst, (json.dumps(rec, ensure_ascii=False) + "\n").encode("utf-8"))

    def list_presence(self) -> dict[str, dict]:
        self._ensure_root()
        pdir = self.root / "presence"
        if not pdir.is_dir():
            return {}
        cutoff = self.now() - self.presence_ttl
        out: dict[str, dict] = {}
        try:
            files = sorted(f for f in pdir.iterdir()
                           if f.is_file() and f.suffix == ".json" and DEVICE_RE.fullmatch(f.stem)
                           and not CONFLICT_RE.search(f.name))
        except OSError as e:
            raise RelayOffline(f"cannot scan presence folder: {e}") from None
        for f in files:
            dev = f.stem
            try:
                rec = json.loads(f.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue
            if not isinstance(rec, dict) or rec.get("device") != dev:
                continue
            upd = rec.get("updated_at")
            if isinstance(upd, (int, float)) and upd < cutoff:
                continue
            if self.cipher is not None:
                enc = rec.get("sessions_enc")
                if not isinstance(enc, dict) or enc.get("_enc") != self.cipher.scheme:
                    continue  # refuse unencrypted presence when encryption is enabled
                try:
                    ct = base64.b64decode(str(enc.get("ciphertext") or "").encode("ascii"), validate=True)
                    sessions = json.loads(self.cipher.decrypt_bytes(ct).decode("utf-8"))
                except (ValueError, UnicodeDecodeError, BusError):
                    continue
                if not isinstance(sessions, list):
                    continue
                rec = {"device": dev, "pub_id": rec.get("pub_id"), "updated_at": upd, "sessions": sessions,
                       "caps": rec.get("caps")}
            out[dev] = rec
        return out

    # ---------- own-file lifecycle cleanup (DESIGN.md 9.4) ----------

    def _peer_acks(self) -> dict[str, set[str]]:
        acks_root = self.root / "acks"
        acked: dict[str, set[str]] = {}
        if not acks_root.is_dir():
            return acked
        for peer_dir in sorted(acks_root.iterdir()):
            if not peer_dir.is_dir() or not DEVICE_RE.fullmatch(peer_dir.name) or peer_dir.name == self.device_id:
                continue
            ids: set[str] = set()
            for df in sorted(peer_dir.iterdir()):
                if not df.is_file() or not DAY_FILE_RE.fullmatch(df.name):
                    continue
                try:
                    raw = df.read_bytes()
                except OSError:
                    continue
                last_nl = raw.rfind(b"\n")
                if last_nl < 0:
                    continue
                for line in raw[:last_nl + 1].splitlines():
                    try:
                        obj = json.loads(line.decode("utf-8"))
                    except (ValueError, UnicodeDecodeError):
                        continue
                    if isinstance(obj, dict) and isinstance(obj.get("id"), str):
                        ids.add(obj["id"])
            acked[peer_dir.name] = ids
        return acked

    def maybe_cleanup(self, blob_grace: float = 3600.0) -> dict | None:
        now = self.now()
        if (now - self._last_cleanup) < self.cleanup_interval:
            return None
        self._last_cleanup = now
        return self.cleanup_own_files(blob_grace=blob_grace)

    def cleanup_own_files(self, blob_grace: float = 3600.0) -> dict:
        """Delete ONLY this device's closed day files (all-acked or older than retain_days), old ack files,
        and unreferenced own blobs. Never deletes another device's files."""
        now = self.now()
        today = _utc_day(now)
        cutoff = _utc_day(now - self.retain_days * 86400.0)
        acked_by = self._peer_acks()
        del_outbox = del_acks = del_blobs = 0

        # 1. Own outbox day files (closed days only: day < today)
        own_outbox = self.root / "outbox" / self.device_id
        keep_shas: set[str] = set()
        refs_complete = True
        if own_outbox.is_dir():
            for df in sorted(own_outbox.iterdir()):
                if not df.is_file() or not DAY_FILE_RE.fullmatch(df.name):
                    continue
                day = df.stem
                rows = []
                try:
                    raw = df.read_bytes()
                except OSError:
                    refs_complete = False
                    continue
                last_nl = raw.rfind(b"\n")
                complete = raw[:last_nl + 1] if last_nl >= 0 else b""
                parseable = (last_nl == len(raw) - 1) if raw else True
                for line in complete.splitlines():
                    if not line.strip():
                        continue
                    try:
                        obj = json.loads(line.decode("utf-8"))
                    except (ValueError, UnicodeDecodeError):
                        parseable = False
                        continue
                    if isinstance(obj, dict):
                        rows.append(obj)
                expired = day < cutoff
                all_acked = (
                    day < today and parseable and bool(rows)
                    and all(
                        isinstance(r.get("id"), str) and isinstance(r.get("to_device"), str)
                        and r["id"] in acked_by.get(r["to_device"], ())
                        for r in rows
                    )
                )
                if expired or all_acked:
                    try:
                        df.unlink(missing_ok=True)
                        del_outbox += 1
                        continue
                    except OSError:
                        refs_complete = False
                        pass
                if not parseable:
                    refs_complete = False
                # Still kept: preserve any blobs referenced by its envelopes
                for r in rows:
                    b = r.get("blob")
                    if isinstance(b, dict) and isinstance(b.get("sha256"), str):
                        keep_shas.add(b["sha256"])
                    if isinstance(r.get("chunks"), list):
                        keep_shas.update(c for c in r["chunks"] if isinstance(c, str))

        # 2. Own ack day files older than retain_days
        own_acks = self.root / "acks" / self.device_id
        if own_acks.is_dir():
            for df in sorted(own_acks.iterdir()):
                if not df.is_file() or not DAY_FILE_RE.fullmatch(df.name):
                    continue
                if df.stem < cutoff:
                    try:
                        df.unlink(missing_ok=True)
                        del_acks += 1
                    except OSError:
                        pass

        # 3. Own unreferenced blobs (only when every retained outbox file was read cleanly)
        own_blobs = self.root / "blobs" / self.device_id
        if refs_complete and own_blobs.is_dir():
            wall_now = time.time()
            for bf in sorted(own_blobs.iterdir()):
                if not bf.is_file() or not BLOB_FILE_RE.fullmatch(bf.name):
                    continue
                if bf.stem in keep_shas:
                    continue
                try:
                    if blob_grace > 0 and (wall_now - bf.stat().st_mtime) < blob_grace:
                        continue
                    bf.unlink(missing_ok=True)
                    del_blobs += 1
                except OSError:
                    pass

        return {"outbox": del_outbox, "acks": del_acks, "blobs": del_blobs}

"""Cross-device envelope version 1 and blob verification (DESIGN.md 9.7, 9.8 Phase 1).

Every cross-device operation travels as one JSON envelope with:
- `id`: unique UUID for at-least-once deduplication
- `op_id`: optional UUID for idempotent retries of mutating task requests
- `ttl_sec`: relative lifetime in seconds (immune to clock skew between devices)
- `blob`: optional sha256 + byte length metadata for report files (up to MAX_REPORT_CHARS)
- `chunks`: only with kind `file`: the sha256 of each chunk, in order. Plain text even when `payload` is encrypted,
  so that a relay keeps the chunks while the envelope waits (DESIGN.md 15.2)
"""
import hashlib
import math
import re
import uuid

from .address import check_device_id, parse_task_ref
from .store import MAX_MESSAGE_CHARS, MAX_REPORT_CHARS, BusError

ENVELOPE_VERSION = 1
ENVELOPE_KINDS = (
    "message",
    "task_create_req",
    "task_claim_req",
    "task_update_req",
    "task_cancel_req",
    "task_reassign_req",
    "task_sync",
    "ack",
    "file",
)
UPDATE_STATES = ("running", "blocked", "done", "failed")
SHA256_RE = re.compile(r"[0-9a-f]{64}")
FILE_ID_RE = re.compile(r"[0-9a-f]{12}")
FILE_CHUNK = MAX_REPORT_CHARS  # a chunk is a normal relay blob
MAX_CHUNKS = 2048  # 1 GB; the list stays below the hub's 256 KB limit for one envelope


def blob_meta(data: bytes) -> dict:
    """Build verified blob metadata for report bytes (enforces MAX_REPORT_CHARS limit)."""
    if not isinstance(data, (bytes, bytearray)):
        raise BusError("blob data must be bytes")
    if len(data) > MAX_REPORT_CHARS:
        raise BusError(f"report blob too large ({len(data)} > {MAX_REPORT_CHARS} bytes)")
    return {"sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data)}


def verify_blob(data: bytes, meta: dict) -> None:
    """Verify fetched blob bytes match envelope metadata and size bounds."""
    if not isinstance(meta, dict):
        raise BusError("bad blob metadata")
    sha = meta.get("sha256")
    size = meta.get("bytes")
    if not isinstance(sha, str) or not SHA256_RE.fullmatch(sha):
        raise BusError(f"bad blob sha256 {sha!r}")
    if isinstance(size, bool) or not isinstance(size, int) or size < 0 or size > MAX_REPORT_CHARS:
        raise BusError(f"bad blob size {size!r}")
    if not isinstance(data, (bytes, bytearray)) or len(data) != size:
        raise BusError(f"blob size mismatch: got {len(data) if isinstance(data, (bytes, bytearray)) else 'non-bytes'}, want {size}")
    actual = hashlib.sha256(data).hexdigest()
    if actual != sha:
        raise BusError(f"blob sha256 mismatch: got {actual[:12]}, want {sha[:12]}")


def make_envelope(kind: str, from_device: str, to_device: str, sender: str, recipient: str,
                  payload: dict | None = None, task: str | None = None, ttl_sec: float = 3600.0,
                  op_id: str | None = None, blob: dict | None = None, env_id: str | None = None,
                  chunks: list[str] | None = None) -> dict:
    """Create and validate a version 1 cross-device envelope."""
    env = {
        "v": ENVELOPE_VERSION,
        "id": env_id or str(uuid.uuid4()),
        "op_id": op_id,
        "from_device": from_device,
        "to_device": to_device,
        "from": sender,
        "to": recipient,
        "task": task,
        "ttl_sec": float(ttl_sec),
        "kind": kind,
        "payload": dict(payload or {}),
        "blob": dict(blob) if blob is not None else None,
    }
    if chunks is not None:
        env["chunks"] = list(chunks)
    return validate_envelope(env)


def validate_envelope(env: dict) -> dict:
    """Validate an envelope dict; raise BusError on any schema or safety violation."""
    if not isinstance(env, dict):
        raise BusError("envelope must be a JSON object")
    if env.get("v") != ENVELOPE_VERSION:
        raise BusError(f"unsupported envelope version {env.get('v')!r}")
    eid = env.get("id")
    if not isinstance(eid, str) or not eid.strip() or len(eid) > 128:
        raise BusError(f"bad envelope id {eid!r}")
    op_id = env.get("op_id")
    if op_id is not None and (not isinstance(op_id, str) or not op_id.strip() or len(op_id) > 128):
        raise BusError(f"bad envelope op_id {op_id!r}")
    check_device_id(env.get("from_device"))
    check_device_id(env.get("to_device"))
    for k in ("from", "to"):
        v = env.get(k)
        if not isinstance(v, str) or not v.strip() or len(v) > 256:
            raise BusError(f"bad envelope {k} {v!r}")
    kind = env.get("kind")
    if kind not in ENVELOPE_KINDS:
        raise BusError(f"bad envelope kind {kind!r}")
    ttl = env.get("ttl_sec")
    if isinstance(ttl, bool) or not isinstance(ttl, (int, float)) or not math.isfinite(ttl) or ttl <= 0:
        raise BusError(f"bad envelope ttl_sec {ttl!r}")
    task = env.get("task")
    if task is not None:
        if not isinstance(task, str):
            raise BusError(f"bad envelope task {task!r}")
        dev, _ = parse_task_ref(task)
        if dev is None:
            raise BusError(f"envelope task must be a global id '<authority>/<n>', not {task!r}")
    payload = env.get("payload")
    if not isinstance(payload, dict):
        raise BusError("envelope payload must be a JSON object")
    _validate_payload(kind, task, op_id, payload)
    if kind == "file":
        _validate_file(payload, env.get("chunks"))
    elif env.get("chunks") is not None:  # the relays read this field when they clean up
        raise BusError(f"envelope kind {kind!r} takes no chunks")
    blob = env.get("blob")
    if blob is not None:
        if not isinstance(blob, dict):
            raise BusError("envelope blob must be a JSON object or null")
        sha, size = blob.get("sha256"), blob.get("bytes")
        if not isinstance(sha, str) or not SHA256_RE.fullmatch(sha):
            raise BusError(f"bad envelope blob sha256 {sha!r}")
        if isinstance(size, bool) or not isinstance(size, int) or size < 0 or size > MAX_REPORT_CHARS:
            raise BusError(f"bad envelope blob size {size!r}")
    return env


def _validate_file(payload: dict, chunks) -> None:
    f = payload.get("file")
    if not isinstance(f, dict):
        raise BusError("file payload requires object 'file'")
    if not isinstance(f.get("id"), str) or not FILE_ID_RE.fullmatch(f["id"]):
        raise BusError(f"bad file id {f.get('id')!r}")
    if not isinstance(f.get("name"), str) or not f["name"] or len(f["name"]) > 255:
        raise BusError("bad file name")
    if not isinstance(f.get("sha256"), str) or not SHA256_RE.fullmatch(f["sha256"]):
        raise BusError(f"bad file sha256 {f.get('sha256')!r}")
    if f.get("task") is not None and (not isinstance(f["task"], str) or len(f["task"]) > 128):
        raise BusError("bad file task")
    if not isinstance(chunks, list) or len(chunks) > MAX_CHUNKS or \
            not all(isinstance(c, str) and SHA256_RE.fullmatch(c) for c in chunks):
        raise BusError("bad file chunks")
    size = f.get("bytes")
    if isinstance(size, bool) or not isinstance(size, int) or size < 0 or \
            len(chunks) != (size + FILE_CHUNK - 1) // FILE_CHUNK:
        raise BusError(f"file size {size!r} does not match its {len(chunks)} chunks")


def _req_str(payload: dict, key: str, kind: str) -> str:
    val = payload.get(key)
    if not isinstance(val, str) or not val.strip():
        raise BusError(f"{kind} payload requires non-empty string {key!r}")
    return val


MAX_AFTER_DEPS = 64


def _validate_after(payload: dict, kind: str) -> None:
    if "after" not in payload or payload["after"] is None:
        return
    after = payload["after"]
    if not isinstance(after, list) or len(after) > MAX_AFTER_DEPS:
        raise BusError(f"{kind} payload 'after' must be a list of at most {MAX_AFTER_DEPS} task refs")
    for item in after:
        if isinstance(item, bool):
            raise BusError(f"{kind} payload 'after' item {item!r} cannot be a boolean")
        if isinstance(item, int):
            if item <= 0:
                raise BusError(f"{kind} payload 'after' integer id must be > 0 (got {item})")
        elif isinstance(item, str):
            dev, _ = parse_task_ref(item)
            if dev is None or item != item.strip():
                raise BusError(f"{kind} payload 'after' string ref {item!r} must be '<device>/<id>'")
        else:
            raise BusError(f"{kind} payload 'after' item {item!r} must be a positive int or '<device>/<id>'")


def _validate_payload(kind: str, task: str | None, op_id: str | None, payload: dict) -> None:
    if kind == "message":
        text = payload.get("text")
        if not isinstance(text, str):
            raise BusError("message payload requires string 'text'")
        if len(text) > MAX_MESSAGE_CHARS:
            raise BusError(f"message payload text too long ({len(text)} > {MAX_MESSAGE_CHARS})")
        if "wake" in payload and not isinstance(payload["wake"], bool):
            raise BusError("message payload 'wake' must be a boolean")
        if "urgent" in payload and not isinstance(payload["urgent"], bool):
            raise BusError("message payload 'urgent' must be a boolean")
        if "notice" in payload and not isinstance(payload["notice"], bool):
            raise BusError("message payload 'notice' must be a boolean")
        if "lead_update" in payload:
            lu = payload["lead_update"]
            if not isinstance(lu, dict) or not isinstance(lu.get("expected"), str) or not lu["expected"]:
                raise BusError("message payload 'lead_update' requires non-empty string 'expected'")
            if "new" not in lu or (lu["new"] is not None and (not isinstance(lu["new"], str) or not lu["new"])):
                raise BusError("message payload 'lead_update' requires 'new' as string or null")
    elif kind == "task_create_req":
        if not op_id:
            raise BusError("task_create_req requires op_id")
        _req_str(payload, "creator", kind)
        _req_str(payload, "title", kind)
        if payload.get("to") is not None and (not isinstance(payload["to"], str) or not payload["to"].strip()):
            raise BusError("task_create_req payload 'to' must be a non-empty string or null")
        _validate_after(payload, kind)
        if "has_files" in payload and not isinstance(payload["has_files"], bool):
            raise BusError("task_create_req payload 'has_files' must be a boolean")
    elif kind == "task_claim_req":
        if not task or not op_id:
            raise BusError("task_claim_req requires task and op_id")
        _req_str(payload, "worker", kind)
    elif kind == "task_update_req":
        if not task or not op_id:
            raise BusError("task_update_req requires task and op_id")
        _req_str(payload, "worker", kind)
        if payload.get("state") not in UPDATE_STATES:
            raise BusError(f"task_update_req bad state {payload.get('state')!r}")
        if "urgent" in payload and not isinstance(payload["urgent"], bool):
            raise BusError("task_update_req payload 'urgent' must be a boolean")
    elif kind == "task_cancel_req":
        if not task or not op_id:
            raise BusError("task_cancel_req requires task and op_id")
        _req_str(payload, "actor", kind)
    elif kind == "task_reassign_req":
        if not task or not op_id:
            raise BusError("task_reassign_req requires task and op_id")
        _req_str(payload, "actor", kind)
        _req_str(payload, "to", kind)
        if "force" in payload and not isinstance(payload["force"], bool):
            raise BusError("task_reassign_req payload 'force' must be a boolean")
    elif kind == "task_sync":
        if not task:
            raise BusError("task_sync requires task")
        gid = _req_str(payload, "global_id", kind)
        if gid != task:
            raise BusError(f"task_sync payload global_id {gid!r} != envelope task {task!r}")
        check_device_id(payload.get("authority"))
        ver = payload.get("version")
        if isinstance(ver, bool) or not isinstance(ver, int) or ver < 1:
            raise BusError(f"task_sync bad version {ver!r}")
        _req_str(payload, "title", kind)
        _req_str(payload, "creator", kind)
        _req_str(payload, "state", kind)
        for opt_actor in ("assignee", "owner"):
            val = payload.get(opt_actor)
            if val is not None and (not isinstance(val, str) or not val.strip()):
                raise BusError(f"task_sync payload {opt_actor!r} must be a non-empty string or null")
        for opt_txt in ("body", "note"):
            val = payload.get(opt_txt)
            if val is not None and not isinstance(val, str):
                raise BusError(f"task_sync payload {opt_txt!r} must be a string")
        _validate_after(payload, kind)
        if "has_files" in payload and not isinstance(payload["has_files"], bool):
            raise BusError("task_sync payload 'has_files' must be a boolean")

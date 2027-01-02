"""Streamable HTTP Remote MCP endpoint (`/mcp`) for `agent-bus` Hub (Stage 5, DESKTOP_AND_REMOTE_EVAL.md).

Implements MCP Streamable HTTP (`2025-06-18` and `2025-03-26`, plus `2024-11-05` negotiation) using
pure Python stdlib only. All calls require an active `HubAuth` Bearer token and pass through the Hub's
5-tier device policy (`owner`, `segmented`, `peer`, `bot`, `readonly`). Never touches host files outside `hub_dir`.
"""
from collections import OrderedDict
import ipaddress
import json
from pathlib import Path
import secrets
import sqlite3
import threading
import urllib.parse
import uuid
from typing import TYPE_CHECKING

from .. import policy
from ..address import format_address, header, is_node, parse_address, parse_peer_address, parse_task_ref
from ..envelope import blob_meta, make_envelope
from ..store import INLINE_REPORT_CHARS, MAX_MESSAGE_CHARS, MAX_REPORT_CHARS, WORKER_MOVES, BusError
from .ui import (
    OPEN_STATES,
    _safe_nonneg_int,
    qualify_hub_addr,
    resolve_board_after,
    task_default_device,
    task_visible_to_viewer,
    viewer_exposure_context,
    viewer_may_read_task_payload,
)

if TYPE_CHECKING:
    from .board import HubStore

SUPPORTED_MCP_VERSIONS = ("2025-06-18", "2025-03-26", "2024-11-05")
LATEST_MCP_VERSION = "2025-06-18"
FALLBACK_HEADERLESS_VERSION = "2025-03-26"
MAX_SESSIONS = 256
SESSION_TTL_S = 86400.0
DEFAULT_REMOTE_NODE = "@mcp"

REMOTE_INSTRUCTIONS = (
    "agent-bus Remote MCP (Hub):\n"
    "- Inspect devices and live sessions first with bus_list.\n"
    "- Delegate work to a device session with task_create(to='<device>/@node', title=..., body=...).\n"
    "- Check task progress or read reports with task_get(task_id='hub/<N>') or task_list(mine=true).\n"
    "- Send or poll messages with bus_send(to='<device>/@node', text=...) and bus_inbox(ack=true).\n"
    "- Optional `me` selects your node name on your authenticated device (default '@mcp')."
)

_ME_PROP = {"me": {"type": "string", "description": "Caller @node on your authenticated device (default '@mcp')."}}
_TASK_ID_PROP = {"task_id": {"type": ["integer", "string"], "description": "Task id such as 'hub/1' or 1."}}

_REMOTE_TOOL_SPECS = (
    ("bus_whoami", "Show authenticated device, tier, allow_targets, and active bus address.",
     {**_ME_PROP}, (), True),
    ("bus_list", "List or search visible devices and sessions across the hub.",
     {"query": {"type": "string"}, "device": {"type": "string"},
      "kind": {"type": "string", "enum": ["claude", "codex", "agy"]},
      "include_unjoined": {"type": "boolean"}, **_ME_PROP}, (), True),
    ("bus_send", "Send message (<=4 KB) to '<device>/@node' (wake=false: passive FYI).",
     {"to": {"type": "string"}, "text": {"type": "string"}, **_TASK_ID_PROP,
      "wake": {"type": "boolean"}, "urgent": {"type": "boolean"}, **_ME_PROP},
     ("to", "text"), False),
    ("bus_inbox", "List unread messages for this device/@node (ack=true marks returned messages read).",
     {"ack": {"type": "boolean"}, "all": {"type": "boolean"},
      "limit": {"type": "integer", "minimum": 1, "maximum": 200}, **_ME_PROP},
     (), False),
    ("bus_ack", "Mark one message envelope read by id.",
     {"message_id": {"type": "string"}, **_ME_PROP}, ("message_id",), False),
    ("task_create", "Create authoritative hub task for '<device>/@node' and queue worker wake.",
     {"to": {"type": "string"}, "title": {"type": "string"}, "body": {"type": "string"},
      "after": {"type": "array", "items": {"type": ["integer", "string"]}}, **_ME_PROP},
     ("to", "title"), False),
    ("task_get", "Read task state, note, and paginated inline report (never exposes host paths).",
     {**_TASK_ID_PROP, "include_body": {"type": "boolean"},
      "max_report_chars": {"type": "integer", "minimum": 1, "maximum": 65536},
      "report_offset": {"type": "integer", "minimum": 0}, **_ME_PROP},
     ("task_id",), False),
    ("task_list", "List visible tasks on the hub with pagination (mine=true filters to your tasks).",
     {"state": {"type": "string"}, "mine": {"type": "boolean"}, "include_body": {"type": "boolean"},
      "limit": {"type": "integer", "minimum": 1, "maximum": 200},
      "offset": {"type": "integer", "minimum": 0}, **_ME_PROP},
     (), False),
    ("task_claim", "Claim a queued task assigned to your device/@node and return its body.",
     {**_TASK_ID_PROP, **_ME_PROP}, ("task_id",), False),
    ("task_update", "Update a claimed task: state=running|blocked|done|failed, note, optional report.",
     {**_TASK_ID_PROP, "state": {"type": "string", "enum": ["running", "blocked", "done", "failed"]},
      "note": {"type": "string"}, "report": {"type": "string"}, "urgent": {"type": "boolean"}, **_ME_PROP},
     ("task_id", "state"), False),
    ("task_cancel", "Cancel a task you created and notify the worker.",
     {**_TASK_ID_PROP, "note": {"type": "string"}, **_ME_PROP}, ("task_id",), False),
)


def remote_tools() -> list[dict]:
    out = []
    for name, desc, props, req, ro in _REMOTE_TOOL_SPECS:
        out.append({
            "name": name,
            "description": desc,
            "inputSchema": {"type": "object", "properties": props, "required": list(req)},
            "annotations": {
                "readOnlyHint": bool(ro),
                "destructiveHint": False,
                "idempotentHint": bool(ro),
                "openWorldHint": False,
            },
        })
    return out


REMOTE_TOOLS = remote_tools()


class McpHttpError(Exception):
    """HTTP-layer rejection before or outside JSON-RPC framing."""

    def __init__(self, status: int, message: str, *, headers: dict[str, str] | None = None,
                 jsonrpc_code: int | None = None):
        super().__init__(message)
        self.status = int(status)
        self.message = message
        self.headers = dict(headers or {})
        self.jsonrpc_code = jsonrpc_code


class _MissingArg(KeyError):
    """A required tool argument omitted by the MCP client."""


def _opt_bool(args: dict, key: str, default: bool | None = False) -> bool | None:
    if key not in args:
        return default
    val = args[key]
    if not isinstance(val, bool):
        raise BusError(f"'{key}' must be a boolean")
    return val


def _normalize_origin(raw: str, label: str = "allowed_origins") -> str:
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError(f"{label}: origin must be a non-empty http(s)://host[:port] string")
    s = raw.strip()
    try:
        p = urllib.parse.urlsplit(s)
        _ = p.port
    except ValueError:
        raise ValueError(f"{label}: invalid origin {raw!r} (expected 'https://host[:port]')") from None
    if (
        p.scheme not in ("http", "https")
        or not p.netloc
        or not p.hostname
        or p.path not in ("", "/")
        or p.query
        or p.fragment
        or p.username is not None
        or p.password is not None
    ):
        raise ValueError(f"{label}: invalid origin {raw!r} (expected 'https://host[:port]')")
    return f"{p.scheme}://{p.netloc.lower()}"


def _normalize_allowed_host(raw: str, label: str = "allowed_hosts") -> str:
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError(f"{label}: host must be a non-empty hostname or IP string")
    s = raw.strip()
    unbracketed = s[1:-1] if (s.startswith("[") and s.endswith("]")) else s
    try:
        return str(ipaddress.ip_address(unbracketed)).lower()
    except ValueError:
        pass
    try:
        p = urllib.parse.urlsplit(f"//{s}")
        port = p.port
    except ValueError:
        raise ValueError(f"{label}: invalid host {raw!r}") from None
    if (
        not p.hostname
        or port is not None
        or p.path
        or p.query
        or p.fragment
        or p.username is not None
        or p.password is not None
    ):
        raise ValueError(f"{label}: invalid host {raw!r} (expected bare hostname or IP without port)")
    return p.hostname.lower()


def validate_mcp_config(raw, label: str = "hub.json") -> dict:
    """Validate optional `mcp` block in `hub.json` (fail-closed on unknown keys or invalid types)."""
    if raw is None:
        return {"enabled": True, "allowed_origins": [], "allowed_hosts": [], "require_session": False}
    if not isinstance(raw, dict):
        raise ValueError(f"{label}: 'mcp' must be a JSON object")
    allowed_keys = {"enabled", "allowed_origins", "allowed_hosts", "require_session"}
    extra = set(raw) - allowed_keys
    if extra:
        raise ValueError(f"{label}: 'mcp' has unknown key(s) {sorted(extra)}")
    enabled = raw.get("enabled", True)
    if not isinstance(enabled, bool):
        raise ValueError(f"{label}: mcp.enabled must be a boolean")
    req_sess = raw.get("require_session", False)
    if not isinstance(req_sess, bool):
        raise ValueError(f"{label}: mcp.require_session must be a boolean")
    raw_origins = raw.get("allowed_origins")
    origins: list[str] = []
    if raw_origins is not None:
        if not isinstance(raw_origins, list):
            raise ValueError(f"{label}: mcp.allowed_origins must be a list of origin strings")
        for item in raw_origins:
            norm = _normalize_origin(item, f"{label}: mcp.allowed_origins")
            if norm not in origins:
                origins.append(norm)
    raw_hosts = raw.get("allowed_hosts")
    hosts: list[str] = []
    if raw_hosts is not None:
        if not isinstance(raw_hosts, list):
            raise ValueError(f"{label}: mcp.allowed_hosts must be a list of host strings")
        for item in raw_hosts:
            nh = _normalize_allowed_host(item, f"{label}: mcp.allowed_hosts")
            if nh not in hosts:
                hosts.append(nh)
    return {"enabled": enabled, "allowed_origins": origins, "allowed_hosts": hosts, "require_session": req_sess}


def _split_host_header(host_hdr: str) -> tuple[str, int | None]:
    h = (host_hdr or "").strip()
    if not h:
        return "", None
    try:
        parsed = urllib.parse.urlsplit(f"//{h}")
        port = parsed.port
    except ValueError:
        raise McpHttpError(403, "invalid Host header") from None
    if parsed.username is not None or parsed.password is not None or parsed.path or parsed.query or parsed.fragment:
        raise McpHttpError(403, "invalid Host header")
    hostname = (parsed.hostname or "").lower()
    if not hostname:
        raise McpHttpError(403, "invalid Host header")
    return hostname, port


def _is_loopback_host(h: str) -> bool:
    low = (h or "").strip("[]").lower()
    if low == "localhost":
        return True
    try:
        return ipaddress.ip_address(low).is_loopback
    except ValueError:
        return False


def _accept_allows_json(accept_hdr: str | None) -> bool:
    """RFC 9110 Accept check: require `application/json` (or `application/*` / `*/*`) with `q > 0`."""
    if accept_hdr is None or not accept_hdr.strip():
        return True
    exact_q: float | None = None
    type_q: float | None = None
    wild_q: float | None = None
    for part in accept_hdr.split(","):
        segs = [x.strip() for x in part.split(";") if x.strip()]
        if not segs:
            continue
        media = segs[0].lower()
        q = 1.0
        for param in segs[1:]:
            if "=" not in param:
                continue
            pk, pv = param.split("=", 1)
            if pk.strip().lower() == "q":
                try:
                    qf = float(pv.strip())
                except ValueError:
                    qf = 0.0
                q = qf if (0.0 <= qf <= 1.0) else 0.0
        if media == "application/json":
            exact_q = q if exact_q is None else max(exact_q, q)
        elif media == "application/*":
            type_q = q if type_q is None else max(type_q, q)
        elif media == "*/*":
            wild_q = q if wild_q is None else max(wild_q, q)
    if exact_q is not None:
        return exact_q > 0.0
    if type_q is not None:
        return type_q > 0.0
    if wild_q is not None:
        return wild_q > 0.0
    return False


def _is_daemon_control_envelope(auth_device: str, env: dict) -> bool:
    """True for `<device>/bus` internal records (`lead_update`, file receipts) meant only for the sync daemon."""
    if env.get("to") == f"{auth_device}/bus":
        return True
    payload = env.get("payload")
    if not isinstance(payload, dict):
        return False
    if payload.get("lead_update") is not None:
        return True
    if env.get("kind") == "ack" and "file" in payload:
        return True
    return False


class HubRemoteMcp:
    """Thread-safe Streamable HTTP MCP dispatcher backed by `HubStore`."""

    def __init__(self, store: "HubStore", config: dict | None = None):
        self.store = store
        self.config = validate_mcp_config(config)
        self._sessions: OrderedDict[str, dict] = OrderedDict()
        self._sess_lock = threading.Lock()

    @property
    def enabled(self) -> bool:
        return bool(self.config.get("enabled", True))

    def _prune_sessions_locked(self, now: float) -> None:
        expired = [sid for sid, meta in self._sessions.items() if now - meta["last_seen"] > SESSION_TTL_S]
        for sid in expired:
            self._sessions.pop(sid, None)
        while len(self._sessions) > MAX_SESSIONS:
            self._sessions.popitem(last=False)

    def _create_session(self, auth_device: str, protocol_version: str) -> str:
        now = self.store.now()
        sid = secrets.token_urlsafe(24)
        with self._sess_lock:
            self._prune_sessions_locked(now)
            self._sessions[sid] = {
                "device_id": auth_device,
                "protocol_version": protocol_version,
                "created_at": now,
                "last_seen": now,
            }
        return sid

    def _validate_session(self, sid: str, auth_device: str) -> dict:
        now = self.store.now()
        with self._sess_lock:
            self._prune_sessions_locked(now)
            meta = self._sessions.get(sid)
            if meta is None:
                raise McpHttpError(404, "unknown or expired Mcp-Session-Id")
            if meta["device_id"] != auth_device:
                raise McpHttpError(403, "Mcp-Session-Id belongs to another device")
            meta["last_seen"] = now
            self._sessions.move_to_end(sid)
            return dict(meta)

    def check_origin_and_host(self, headers, *, server_host: str, server_port: int, is_tls: bool,
                              allow_cors_origins: bool = True) -> dict[str, str]:
        """Enforce DNS-rebinding Host checks and Origin validation; return optional CORS response headers."""
        host_hdr = headers.get("Host") or ""
        req_hostname = ""
        req_port = None
        allowed_hosts = set(self.config.get("allowed_hosts") or ())
        if host_hdr:
            req_hostname, req_port = _split_host_header(host_hdr)
            if _is_loopback_host(server_host) and not (
                _is_loopback_host(req_hostname) or req_hostname in allowed_hosts
            ):
                raise McpHttpError(403, "Host header rejected (loopback DNS-rebinding guard)")

        origin_raw = headers.get("Origin")
        if origin_raw is None:
            return {}
        try:
            norm_origin = _normalize_origin(origin_raw, "Origin")
        except ValueError:
            raise McpHttpError(403, "Origin header rejected") from None

        if allow_cors_origins and norm_origin in self.config.get("allowed_origins", ()):
            return {
                "Access-Control-Allow-Origin": norm_origin,
                "Access-Control-Expose-Headers": "Mcp-Session-Id",
                "Vary": "Origin",
            }

        if not req_hostname:
            raise McpHttpError(403, "Origin requires matching Host header")
        scheme = "https" if is_tls else "http"
        default_port = 443 if is_tls else 80
        eff_port = req_port if req_port is not None else server_port
        host_fmt = f"[{req_hostname}]" if ":" in req_hostname and not req_hostname.startswith("[") else req_hostname
        expected_candidates = {f"{scheme}://{host_fmt}:{eff_port}"}
        if eff_port == default_port:
            expected_candidates.add(f"{scheme}://{host_fmt}")

        bound_low = (server_host or "").strip("[]").lower()
        in_allowed_hosts = req_hostname in allowed_hosts
        if in_allowed_hosts:
            if req_port is not None:
                expected_candidates.add(f"https://{host_fmt}:{req_port}")
                if req_port == 443:
                    expected_candidates.add(f"https://{host_fmt}")
            else:
                expected_candidates.add(f"https://{host_fmt}")
                if not is_tls:
                    expected_candidates.add(f"http://{host_fmt}")
        host_matches_server = (
            (_is_loopback_host(bound_low) and _is_loopback_host(req_hostname))
            or in_allowed_hosts
            or (bound_low not in ("", "0.0.0.0", "::") and req_hostname == bound_low)
        )
        port_matches = (eff_port == server_port) or in_allowed_hosts
        if host_matches_server and norm_origin in expected_candidates and port_matches:
            return {}
        raise McpHttpError(403, "Origin header not allowed")

    def handle_options(self, headers, *, server_host: str, server_port: int,
                       is_tls: bool) -> tuple[int, dict[str, str], bytes]:
        """Handle browser CORS preflight for explicitly configured `mcp.allowed_origins`."""
        cors_hdrs = self.check_origin_and_host(
            headers, server_host=server_host, server_port=server_port, is_tls=is_tls,
        )
        if not cors_hdrs:
            raise McpHttpError(403, "CORS preflight requires an explicitly configured mcp.allowed_origins entry")
        return 204, {
            **cors_hdrs,
            "Access-Control-Allow-Methods": "POST, GET, DELETE, OPTIONS",
            "Access-Control-Allow-Headers": "Authorization, Content-Type, Accept, MCP-Protocol-Version, Mcp-Session-Id",
            "Access-Control-Max-Age": "600",
        }, b""

    def handle_get(self, auth_device: str, headers, *, server_host: str, server_port: int,
                   is_tls: bool) -> tuple[int, dict[str, str], bytes]:
        cors_hdrs = self.check_origin_and_host(
            headers, server_host=server_host, server_port=server_port, is_tls=is_tls,
        )
        sid = (headers.get("Mcp-Session-Id") or "").strip()
        if sid:
            try:
                self._validate_session(sid, auth_device)
            except McpHttpError as e:
                e.headers.update(cors_hdrs)
                raise
        body = json.dumps({"error": "SSE stream not offered; send JSON-RPC requests via POST /mcp"}).encode("utf-8")
        return 405, {**cors_hdrs, "Allow": "POST, DELETE, OPTIONS", "Content-Type": "application/json; charset=utf-8"}, body

    def handle_delete(self, auth_device: str, headers, *, server_host: str, server_port: int,
                      is_tls: bool) -> tuple[int, dict[str, str], bytes]:
        cors_hdrs = self.check_origin_and_host(
            headers, server_host=server_host, server_port=server_port, is_tls=is_tls,
        )
        sid = (headers.get("Mcp-Session-Id") or "").strip()
        if not sid:
            raise McpHttpError(400, "Mcp-Session-Id header required for DELETE /mcp", headers=cors_hdrs)
        now = self.store.now()
        with self._sess_lock:
            self._prune_sessions_locked(now)
            meta = self._sessions.get(sid)
            if meta is None:
                raise McpHttpError(404, "unknown or expired Mcp-Session-Id", headers=cors_hdrs)
            if meta["device_id"] != auth_device:
                raise McpHttpError(403, "Mcp-Session-Id belongs to another device", headers=cors_hdrs)
            self._sessions.pop(sid, None)
        return 200, {**cors_hdrs, "Content-Type": "application/json; charset=utf-8"}, b'{"ok": true}'

    def handle_post(self, auth_device: str, headers, raw_body: bytes, *, server_host: str,
                    server_port: int, is_tls: bool) -> tuple[int, dict[str, str], bytes]:
        cors_hdrs = self.check_origin_and_host(
            headers, server_host=server_host, server_port=server_port, is_tls=is_tls,
        )
        ctype = (headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
        if ctype != "application/json":
            raise McpHttpError(415, "Content-Type must be application/json", headers=cors_hdrs)
        all_accepts = headers.get_all("Accept") if hasattr(headers, "get_all") else (
            [headers["Accept"]] if headers.get("Accept") is not None else []
        )
        combined_accept = ", ".join(all_accepts) if all_accepts else None
        if not _accept_allows_json(combined_accept):
            raise McpHttpError(406, "Accept must allow application/json", headers=cors_hdrs)

        hdr_ver = (headers.get("MCP-Protocol-Version") or "").strip()
        if hdr_ver and hdr_ver not in SUPPORTED_MCP_VERSIONS:
            raise McpHttpError(
                400,
                f"unsupported MCP-Protocol-Version {hdr_ver!r} (supported: {', '.join(SUPPORTED_MCP_VERSIONS)})",
                headers=cors_hdrs,
                jsonrpc_code=-32600,
            )

        try:
            payload = json.loads(raw_body.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            err = {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Parse error"}}
            return 400, {**cors_hdrs, "Content-Type": "application/json; charset=utf-8"}, json.dumps(err).encode("utf-8")

        is_init = isinstance(payload, dict) and payload.get("method") == "initialize"
        sid = (headers.get("Mcp-Session-Id") or "").strip()
        sess_meta = None
        if sid and not is_init:
            try:
                sess_meta = self._validate_session(sid, auth_device)
            except McpHttpError as e:
                e.headers.update(cors_hdrs)
                raise
        elif not sid and not is_init and self.config.get("require_session"):
            raise McpHttpError(
                400, "Mcp-Session-Id header required (initialize first)",
                headers=cors_hdrs, jsonrpc_code=-32600,
            )

        eff_ver = hdr_ver or (sess_meta["protocol_version"] if sess_meta else FALLBACK_HEADERLESS_VERSION)
        resp_headers: dict[str, str] = dict(cors_hdrs)

        if isinstance(payload, list):
            if eff_ver == "2025-06-18":
                err = {"jsonrpc": "2.0", "id": None,
                       "error": {"code": -32600, "message": "JSON-RPC batching is not supported in MCP 2025-06-18"}}
                return 400, {**resp_headers, "Content-Type": "application/json; charset=utf-8"}, json.dumps(err).encode("utf-8")
            if not payload:
                err = {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "Invalid Request"}}
                return 400, {**resp_headers, "Content-Type": "application/json; charset=utf-8"}, json.dumps(err).encode("utf-8")
            responses = []
            for item in payload:
                r_obj, new_sid = self._dispatch_one(auth_device, item)
                if new_sid:
                    resp_headers["Mcp-Session-Id"] = new_sid
                if r_obj is not None:
                    responses.append(r_obj)
            if sid and "Mcp-Session-Id" not in resp_headers:
                resp_headers["Mcp-Session-Id"] = sid
            if not responses:
                return 202, resp_headers, b""
            resp_headers["Content-Type"] = "application/json; charset=utf-8"
            return 200, resp_headers, json.dumps(responses, ensure_ascii=False).encode("utf-8")

        r_obj, new_sid = self._dispatch_one(auth_device, payload)
        if new_sid:
            resp_headers["Mcp-Session-Id"] = new_sid
        elif sid:
            resp_headers["Mcp-Session-Id"] = sid
        if r_obj is None:
            return 202, resp_headers, b""
        resp_headers["Content-Type"] = "application/json; charset=utf-8"
        status = 400 if (isinstance(r_obj.get("error"), dict) and r_obj.get("id") is None) else 200
        return status, resp_headers, json.dumps(r_obj, ensure_ascii=False).encode("utf-8")

    def _dispatch_one(self, auth_device: str, msg) -> tuple[dict | None, str | None]:
        if not isinstance(msg, dict) or msg.get("jsonrpc") != "2.0":
            req_id = msg.get("id") if isinstance(msg, dict) and "id" in msg else None
            return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32600, "message": "Invalid Request"}}, None

        has_id = "id" in msg
        method = msg.get("method")
        if method is None and has_id and ("result" in msg or "error" in msg):
            return None, None
        if not isinstance(method, str) or not method:
            req_id = msg.get("id") if has_id else None
            return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32600, "message": "Invalid Request"}}, None

        params = msg.get("params")
        if params is not None and not isinstance(params, dict):
            if not has_id:
                return None, None
            return {"jsonrpc": "2.0", "id": msg["id"],
                    "error": {"code": -32602, "message": "params must be an object"}}, None
        params_d = params or {}

        if not has_id:
            return None, None

        req_id = msg["id"]
        if method == "initialize":
            req_ver = params_d.get("protocolVersion")
            neg_ver = req_ver if (isinstance(req_ver, str) and req_ver in SUPPORTED_MCP_VERSIONS) else LATEST_MCP_VERSION
            new_sid = self._create_session(auth_device, neg_ver)
            res = {
                "protocolVersion": neg_ver,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "agent-bus-hub", "version": "0.3.1"},
                "instructions": REMOTE_INSTRUCTIONS,
            }
            return {"jsonrpc": "2.0", "id": req_id, "result": res}, new_sid

        if method == "ping":
            return {"jsonrpc": "2.0", "id": req_id, "result": {}}, None

        if method == "tools/list":
            return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": REMOTE_TOOLS}}, None

        if method == "tools/call":
            t_name = params_d.get("name")
            t_args = params_d.get("arguments")
            if not isinstance(t_name, str) or not t_name:
                return {"jsonrpc": "2.0", "id": req_id,
                        "error": {"code": -32602, "message": "tools/call requires string 'name'"}}, None
            if t_args is not None and not isinstance(t_args, dict):
                return {"jsonrpc": "2.0", "id": req_id,
                        "error": {"code": -32602, "message": "tools/call 'arguments' must be an object"}}, None
            result = self.call_tool_envelope(auth_device, t_name, t_args or {})
            return {"jsonrpc": "2.0", "id": req_id, "result": result}, None

        return {"jsonrpc": "2.0", "id": req_id,
                "error": {"code": -32601, "message": f"method not found: {method}"}}, None

    def call_tool_envelope(self, auth_device: str, name: str, args: dict) -> dict:
        try:
            out = self.call_tool(auth_device, name, args)
            return {
                "content": [{"type": "text", "text": json.dumps(out, ensure_ascii=False, default=str)}],
                "isError": False,
            }
        except _MissingArg as e:
            return {
                "content": [{"type": "text", "text": f"error: missing required argument {e}"}],
                "isError": True,
            }
        except (BusError, ValueError, TypeError) as e:
            return {
                "content": [{"type": "text", "text": f"error: {e}"}],
                "isError": True,
            }
        except sqlite3.Error as e:
            return {
                "content": [{"type": "text", "text": f"error: hub database busy or failed ({e}); retry"}],
                "isError": True,
            }

    # ---------- identity & envelope helpers ----------

    def _device_policy(self, auth_device: str) -> tuple[str, list[str]]:
        if auth_device == self.store.device_id:
            return "owner", []
        info = self.store.auth.get_device(auth_device)
        if info is None or info.get("revoked_at") is not None:
            from .board import HubForbidden
            raise HubForbidden(f"unknown or revoked hub device {auth_device!r}")
        return info.get("tier") or "owner", list(info.get("allow_targets") or ())

    def _resolve_caller(self, auth_device: str, args: dict, *, tier: str) -> tuple[str, str]:
        """Return `(local_me, qualified_me)` strictly bound to `auth_device`."""
        raw_me = args.get("me")
        if raw_me is None or (isinstance(raw_me, str) and not raw_me.strip()):
            return DEFAULT_REMOTE_NODE, f"{auth_device}/{DEFAULT_REMOTE_NODE}"
        if not isinstance(raw_me, str):
            raise BusError("'me' must be a string such as '@bot'")
        s = raw_me.strip()
        if s == "bus" or s.endswith("/bus"):
            raise BusError("'me' cannot be 'bus'")
        dev, local = parse_peer_address(s, allow_user=True)
        if dev is not None and dev != auth_device:
            raise BusError(f"me={s!r} does not belong to authenticated device {auth_device!r}")
        if local.startswith("user:"):
            if tier != "owner":
                from .board import HubForbidden
                raise HubForbidden(f"device {auth_device!r} (tier {tier!r}) cannot declare user:* sender identity")
            return local, f"{auth_device}/{local}"
        if not is_node(local):
            raise BusError(f"me={s!r} must be an @node name on {auth_device!r} (for example '@mcp')")
        return local, f"{auth_device}/{local}"

    def _resolve_remote_target(self, auth_device: str, raw_to) -> tuple[str, str, str]:
        if not isinstance(raw_to, str) or not raw_to.strip():
            raise _MissingArg("to")
        s = raw_to.strip()
        dev, local = parse_address(s, allow_device=True)
        if dev is None:
            pres = self.store.list_presence(viewer_device=auth_device)
            own_sessions = (pres.get(auth_device) or {}).get("sessions") or ()
            if any(isinstance(x, dict) and x.get("address") == local for x in own_sessions):
                return auth_device, local, format_address(auth_device, local)
            matches = [
                f"{d}/{local}"
                for d, rec in sorted(pres.items())
                for x in ((rec.get("sessions") or ()) if isinstance(rec, dict) else ())
                if isinstance(x, dict) and x.get("address") == local
            ]
            if matches:
                hint = ", ".join(matches)
                raise BusError(f"target {s!r} must include its device prefix (matching live session(s): {hint})")
            raise BusError(f"target {s!r} must include its device prefix ('<device>/@node'); call bus_list first")
        if dev == self.store.device_id:
            raise BusError(
                f"cannot target hub authority {self.store.device_id!r} directly; pick '<device>/@node' from bus_list"
            )
        return dev, local, format_address(dev, local)

    def _normalize_task_ref(self, raw_tid) -> tuple[str, int, str]:
        if raw_tid is None or (isinstance(raw_tid, str) and not raw_tid.strip()):
            raise _MissingArg("task_id")
        if isinstance(raw_tid, bool):
            raise BusError(f"bad task_id {raw_tid!r}")
        dev, num = parse_task_ref(raw_tid)
        eff_dev = dev or self.store.device_id
        return eff_dev, num, f"{eff_dev}/{num}"

    def _current_max_seq(self, auth_device: str) -> int:
        with self.store._lock:
            row = self.store.db.execute(
                "SELECT COALESCE(MAX(seq), 0) FROM hub_envelopes WHERE to_device = ?",
                (auth_device,),
            ).fetchone()
        return int(row[0]) if row is not None else 0

    def _consume_hub_op_result(self, auth_device: str, env_id: str, op_id: str) -> dict:
        seen = None
        with self.store._board_lock:
            board = self.store._get_board_locked(create=False)
            if board is not None:
                seen = board.seen_envelope(env_id, op_id)
        if seen is None:
            raise BusError("hub board did not record operation result; retry")
        res = seen.get("result") or {}
        if res.get("error"):
            self._ack_rejection_by_op_id(auth_device, op_id)
            raise BusError(str(res["error"]))
        snap = res.get("snapshot")
        if not isinstance(snap, dict):
            raise BusError("hub board returned no task snapshot")
        return snap

    def _ack_rejection_by_op_id(self, auth_device: str, op_id: str) -> None:
        now = self.store.now()
        with self.store._lock:
            self.store.db.execute(
                "UPDATE hub_envelopes SET acked_at = ?"
                " WHERE to_device = ? AND acked_at IS NULL"
                " AND json_extract(envelope, '$.kind') = 'ack'"
                " AND json_extract(envelope, '$.payload.op_id') = ?",
                (now, auth_device, op_id),
            )

    def _ack_matching_task_notices(self, auth_device: str, local_me: str, qualified_me: str,
                                   task_gids: set[str], *, notices_only: bool,
                                   max_seq: int | None = None) -> int:
        """Acknowledge eligible task wake/report notices up to `max_seq`, skipping passive and plain messages."""
        if not task_gids:
            return 0
        now = self.store.now()
        marks = ",".join("?" * len(task_gids))
        seq_sql = " AND seq <= ?" if max_seq is not None else ""
        params = [auth_device, now, *task_gids, *([max_seq] if max_seq is not None else [])]
        rcpts = (qualified_me, local_me)
        with self.store._lock:
            rows = self.store.db.execute(
                f"SELECT id, envelope FROM hub_envelopes"
                f" WHERE to_device = ? AND acked_at IS NULL AND expires_at >= ?"
                f" AND json_extract(envelope, '$.kind') = 'message'"
                f" AND json_extract(envelope, '$.task') IN ({marks}){seq_sql}",
                params,
            ).fetchall()
        to_ack: list[str] = []
        for r in rows:
            try:
                e = json.loads(r["envelope"])
            except ValueError:
                continue
            if _is_daemon_control_envelope(auth_device, e):
                continue
            if e.get("to") not in rcpts:
                continue
            p = e.get("payload") or {}
            if p.get("wake") is False:
                continue
            if notices_only:
                if not p.get("notice"):
                    continue
            else:
                txt = p.get("text") or ""
                wake_prefix = f"New task {e.get('task')}: "
                is_worker_wake = "Call task_claim(" in txt and (
                    txt.startswith(wake_prefix)
                    or (txt.startswith("(requested by ") and f") {wake_prefix}" in txt)
                )
                if not is_worker_wake:
                    continue
            to_ack.append(r["id"])
        return self.store.ack(auth_device, to_ack) if to_ack else 0

    def _stored_wake_flag(self, seq: int, default: bool) -> bool:
        with self.store._lock:
            row = self.store.db.execute(
                "SELECT envelope FROM hub_envelopes WHERE seq = ? LIMIT 1", (seq,),
            ).fetchone()
        if row is None:
            return default
        try:
            e = json.loads(row["envelope"])
            return bool((e.get("payload") or {}).get("wake", True))
        except (TypeError, ValueError):
            return default

    # ---------- tool implementations ----------

    def call_tool(self, auth_device: str, name: str, args: dict) -> dict:
        tier, allow_targets = self._device_policy(auth_device)
        local_me, qualified_me = self._resolve_caller(auth_device, args, tier=tier)

        if name == "bus_whoami":
            return {
                "address": qualified_me,
                "local_address": local_me,
                "device": auth_device,
                "hub_device": self.store.device_id,
                "tier": tier,
                "allow_targets": allow_targets,
            }

        if name == "bus_list":
            raw_pres = self.store.list_presence()
            ctx = viewer_exposure_context(self.store, auth_device, raw_presence=raw_pres)
            if tier == "owner":
                pres = raw_pres
            else:
                pres = policy.filter_presence_for_viewer(
                    raw_pres, auth_device, tier, ctx["allow_targets"],
                    viewer_leads=ctx["viewer_leads"], allowed_creators=ctx["allowed_creators"],
                )
            q = (args.get("query") or "").strip().lower() if isinstance(args.get("query"), str) else ""
            dev_f = (args.get("device") or "").strip() if isinstance(args.get("device"), str) else ""
            kind_f = (args.get("kind") or "").strip().lower() if isinstance(args.get("kind"), str) else ""
            inc_raw = args.get("include_unjoined")
            inc_unjoined = bool(inc_raw) if inc_raw is not None else bool(q)
            if tier != "owner":
                inc_unjoined = False
            open_by_addr: dict[str, int] = {}
            with self.store._board_lock:
                board = self.store._get_board_locked(create=False)
                raw_tasks = board.list_tasks() if board is not None else []
            for t in raw_tasks:
                if t.get("state") not in OPEN_STATES:
                    continue
                if not task_visible_to_viewer(
                    t, hub_device=self.store.device_id, viewer_device=auth_device, ctx=ctx,
                ):
                    continue
                t_def = task_default_device(t, self.store.device_id)
                q_h = qualify_hub_addr(t.get("owner") or t.get("assignee"), t_def)
                if q_h:
                    open_by_addr[q_h] = open_by_addr.get(q_h, 0) + 1

            remote_sessions: list[dict] = []
            devices: list[dict] = []
            for dev in sorted(pres):
                if dev_f and dev != dev_f:
                    continue
                rec = pres.get(dev) or {}
                sess_list = rec.get("sessions") if isinstance(rec, dict) else ()
                dev_sessions = 0
                for s in (sess_list or ()):
                    if not isinstance(s, dict) or not isinstance(s.get("address"), str):
                        continue
                    is_joined = s.get("joined") is not False
                    if not is_joined and not inc_unjoined:
                        continue
                    skind = s.get("kind") or ""
                    if kind_f and skind != kind_f:
                        continue
                    addr = s["address"].strip()
                    full = f"{dev}/{addr}"
                    title = s.get("title") if isinstance(s.get("title"), str) else None
                    team_str = s.get("team_name") if isinstance(s.get("team_name"), str) else ""
                    cwd_str = s.get("cwd") if isinstance(s.get("cwd"), str) else ""
                    if q:
                        hay = (addr.lower(), full.lower(), (title or "").lower(),
                               team_str.lower(), cwd_str.lower(), dev.lower())
                        if not any(q in h for h in hay if h):
                            continue
                    dev_sessions += 1
                    remote_sessions.append({
                        "device": dev,
                        "address": addr,
                        "full_address": full,
                        "kind": skind,
                        "role": s.get("role") or "",
                        "lead": s.get("lead"),
                        "team_name": s.get("team_name"),
                        "state": s.get("state") or "",
                        "model": s.get("model"),
                        "cwd": s.get("cwd"),
                        "title": title,
                        "joined": is_joined,
                        "wakeable": s.get("wakeable") is not False,
                        "expose": s.get("expose") or "all",
                        "open_tasks": max(_safe_nonneg_int(s.get("open_tasks")), open_by_addr.get(full, 0)),
                    })
                devices.append({"device_id": dev, "online": True, "session_count": dev_sessions})
            return {
                "hub_device": self.store.device_id,
                "device": auth_device,
                "tier": tier,
                "devices": devices,
                "remote_sessions": remote_sessions,
            }

        if name == "bus_send":
            if "to" not in args:
                raise _MissingArg("to")
            if "text" not in args:
                raise _MissingArg("text")
            text = args["text"]
            if not isinstance(text, str):
                raise BusError("'text' must be a string")
            if len(text) > MAX_MESSAGE_CHARS:
                raise BusError(f"message too long ({len(text)} > {MAX_MESSAGE_CHARS} chars): put it in a task report")
            want_wake = _opt_bool(args, "wake", True)
            urg_val = _opt_bool(args, "urgent", None)
            to_dev, _, target_to = self._resolve_remote_target(auth_device, args["to"])
            task_ref = None
            if args.get("task_id") is not None:
                _, _, task_ref = self._normalize_task_ref(args["task_id"])
            msg_payload: dict = {"text": text}
            if not want_wake:
                msg_payload["wake"] = False
            if urg_val is not None:
                msg_payload["urgent"] = urg_val
            env = make_envelope(
                kind="message",
                from_device=auth_device,
                to_device=to_dev,
                sender=qualified_me,
                recipient=target_to,
                payload=msg_payload,
                task=task_ref,
            )
            pushed = self.store.push(auth_device, env)
            eff_wake = self._stored_wake_flag(pushed["seq"], bool(want_wake))
            return {
                "id": pushed["id"],
                "seq": pushed["seq"],
                "from": qualified_me,
                "to": target_to,
                "task": task_ref,
                "state": "queued" if eff_wake else "passive",
            }

        if name == "bus_inbox":
            ack = bool(_opt_bool(args, "ack", False))
            if ack and tier == "readonly":
                from .board import HubForbidden
                raise HubForbidden(f"device {auth_device!r} has tier 'readonly' and cannot ack inbox messages")
            read_all = bool(_opt_bool(args, "all", False))
            raw_lim = args.get("limit", 50)
            if isinstance(raw_lim, bool) or not isinstance(raw_lim, int) or not (1 <= raw_lim <= 200):
                raise BusError("'limit' must be an integer in 1..200")
            now = self.store.now()
            with self.store._lock:
                rows = self.store.db.execute(
                    "SELECT seq, id, envelope, created_at FROM hub_envelopes"
                    " WHERE to_device = ? AND acked_at IS NULL AND expires_at >= ?"
                    " AND COALESCE(json_extract(envelope, '$.kind'), '') IN ('message', 'ack')"
                    " ORDER BY seq",
                    (auth_device, now),
                ).fetchall()
            matched: list[dict] = []
            rcpt_set = {qualified_me, local_me}
            for r in rows:
                try:
                    e = json.loads(r["envelope"])
                except ValueError:
                    continue
                if _is_daemon_control_envelope(auth_device, e):
                    continue
                k = e.get("kind")
                p = e.get("payload") or {}
                if k == "ack" and p.get("ok") is not False:
                    continue
                rcpt = e.get("to") or ""
                if not read_all and rcpt not in rcpt_set:
                    continue
                if k == "ack":
                    txt = f"request rejected ({p.get('op_id') or 'op'}): {p.get('error') or 'unknown error'}"
                else:
                    txt = p.get("text") or ""
                tref = e.get("task")
                matched.append({
                    "id": r["id"],
                    "seq": r["seq"],
                    "sender": e.get("from") or "",
                    "recipient": rcpt,
                    "task": tref,
                    "body": f"{header(e.get('from') or auth_device, tref)} {txt}",
                    "wake": bool(p.get("wake", True)) if k == "message" else True,
                    "urgent": bool(p.get("urgent", True)) if k == "message" else True,
                    "created_at": r["created_at"],
                })
            page = matched[:raw_lim]
            has_more = len(matched) > raw_lim
            if ack and page:
                self.store.ack(auth_device, [m["id"] for m in page])
            return {"messages": page, "count": len(page), "total": len(matched), "has_more": has_more}

        if name == "bus_ack":
            if tier == "readonly":
                from .board import HubForbidden
                raise HubForbidden(f"device {auth_device!r} has tier 'readonly' and cannot ack messages")
            mid = args.get("message_id")
            if not isinstance(mid, str) or not mid.strip():
                raise _MissingArg("message_id")
            mid = mid.strip()
            now = self.store.now()
            with self.store._lock:
                row = self.store.db.execute(
                    "SELECT envelope, acked_at FROM hub_envelopes"
                    " WHERE to_device = ? AND id = ? AND expires_at >= ? LIMIT 1",
                    (auth_device, mid, now),
                ).fetchone()
            if row is None:
                raise BusError(f"no message {mid!r} for device {auth_device!r}")
            try:
                e = json.loads(row["envelope"])
            except ValueError:
                raise BusError(f"corrupt envelope {mid!r}") from None
            if e.get("kind") not in ("message", "ack") or _is_daemon_control_envelope(auth_device, e):
                raise BusError(f"envelope {mid!r} is not an inbox message")
            if "me" in args and args.get("me") and e.get("to") not in (qualified_me, local_me):
                raise BusError(f"message {mid!r} is addressed to {e.get('to')!r}, not {qualified_me!r}")
            if row["acked_at"] is None:
                self.store.ack(auth_device, [mid])
            return {"id": mid, "state": "acked"}

        if name == "task_create":
            if "to" not in args:
                raise _MissingArg("to")
            if "title" not in args:
                raise _MissingArg("title")
            title = args["title"]
            body = args.get("body", "")
            if not isinstance(title, str) or not title.strip():
                raise BusError("'title' must be a non-empty string")
            if not isinstance(body, str):
                raise BusError("'body' must be a string")
            _, _, target_to = self._resolve_remote_target(auth_device, args["to"])
            raw_after = args.get("after")
            if raw_after is None:
                raw_after = []
            elif not isinstance(raw_after, list):
                raise BusError("'after' must be an array of task IDs")
            norm_after = [self._normalize_task_ref(item)[2] for item in raw_after]
            op_id = str(uuid.uuid4())
            env = make_envelope(
                kind="task_create_req",
                from_device=auth_device,
                to_device=self.store.device_id,
                sender=qualified_me,
                recipient=f"{self.store.device_id}/bus",
                payload={
                    "creator": qualified_me,
                    "to": target_to,
                    "title": title,
                    "body": body,
                    "after": norm_after,
                },
                op_id=op_id,
            )
            self.store.push(auth_device, env)
            snap = self._consume_hub_op_result(auth_device, env["id"], op_id)
            return {
                "id": snap["global_id"],
                "global_id": snap["global_id"],
                "authority": snap["authority"],
                "title": snap["title"],
                "state": snap["state"],
                "creator": snap["creator"],
                "assignee": snap.get("assignee"),
                "owner": snap.get("owner"),
                "after": snap.get("after") or [],
            }

        if name == "task_get":
            if "task_id" not in args:
                raise _MissingArg("task_id")
            auth_dev, num, gid = self._normalize_task_ref(args["task_id"])
            raw_inc = _opt_bool(args, "include_body", None)
            max_rep = args.get("max_report_chars", INLINE_REPORT_CHARS)
            rep_off = args.get("report_offset", 0)
            if isinstance(max_rep, bool) or not isinstance(max_rep, int) or not (1 <= max_rep <= 65536):
                raise BusError("'max_report_chars' must be an integer in 1..65536")
            if isinstance(rep_off, bool) or not isinstance(rep_off, int) or rep_off < 0:
                raise BusError("'report_offset' must be a non-negative integer")

            ctx = viewer_exposure_context(self.store, auth_device)
            pre_seq = self._current_max_seq(auth_device) if tier != "readonly" else 0
            trow = None
            resolved_after: list = []
            report_path_str: str | None = None
            with self.store._board_lock:
                board = self.store._get_board_locked(create=False)
                if board is not None:
                    trow = board.task_by_global_id(gid)
                    if trow is None and auth_dev == self.store.device_id:
                        try:
                            cand = board.task(num)
                            if (cand.get("authority") or "local") in ("local", self.store.device_id):
                                trow = cand
                        except BusError:
                            trow = None
                    if trow is not None:
                        resolved_after = resolve_board_after(board, trow, self.store.device_id)
                        if isinstance(trow.get("report_path"), str) and trow["report_path"]:
                            report_path_str = trow["report_path"]

            if trow is None or not task_visible_to_viewer(
                trow, hub_device=self.store.device_id, viewer_device=auth_device, ctx=ctx,
            ):
                raise BusError(f"no task {gid}")

            t_def = task_default_device(trow, self.store.device_id)
            can_read_payload = viewer_may_read_task_payload(
                trow, hub_device=self.store.device_id, viewer_device=auth_device, viewer_tier=tier,
            )
            report_full: str | None = None
            if can_read_payload and report_path_str:
                try:
                    report_full = Path(report_path_str).read_text(encoding="utf-8", errors="replace")
                except OSError:
                    report_full = None

            eff_gid = trow.get("global_id") or f"{t_def}/{trow['id']}"
            q_creator = qualify_hub_addr(trow.get("creator"), t_def) or ""
            out: dict = {
                "id": eff_gid,
                "global_id": eff_gid,
                "authority": t_def,
                "title": trow["title"],
                "state": trow["state"],
                "creator": q_creator,
                "assignee": qualify_hub_addr(trow.get("assignee"), t_def),
                "owner": qualify_hub_addr(trow.get("owner"), t_def),
                "note": trow.get("note") or "",
                "after": resolved_after,
                "has_report": bool(report_path_str),
                "created_at": trow.get("created_at"),
                "updated_at": trow.get("updated_at"),
            }
            want_body = can_read_payload and ((report_full is None) if raw_inc is None else raw_inc)
            if want_body:
                out["body"] = trow.get("body") or ""
            else:
                out["body_chars"] = len(trow.get("body") or "")

            if can_read_payload and report_full is not None:
                total_c = len(report_full)
                chunk = report_full[rep_off:rep_off + max_rep]
                has_more = (rep_off + len(chunk)) < total_c
                out["report"] = chunk
                out["report_total_chars"] = total_c
                out["report_offset"] = rep_off
                out["report_has_more"] = has_more
                if has_more:
                    out["next_report_offset"] = rep_off + len(chunk)
            else:
                out["report"] = None

            if tier != "readonly" and q_creator == qualified_me:
                self._ack_matching_task_notices(
                    auth_device, local_me, qualified_me, {eff_gid},
                    notices_only=True, max_seq=pre_seq,
                )
            return out

        if name == "task_list":
            state_f = args.get("state")
            if state_f is not None and not isinstance(state_f, str):
                raise BusError("'state' must be a string")
            mine = bool(_opt_bool(args, "mine", False))
            inc_body = bool(_opt_bool(args, "include_body", False))
            lim = args.get("limit", 50)
            off = args.get("offset", 0)
            if isinstance(lim, bool) or not isinstance(lim, int) or not (1 <= lim <= 200):
                raise BusError("'limit' must be an integer in 1..200")
            if isinstance(off, bool) or not isinstance(off, int) or off < 0:
                raise BusError("'offset' must be a non-negative integer")

            ctx = viewer_exposure_context(self.store, auth_device)
            pre_seq = self._current_max_seq(auth_device) if (mine and tier != "readonly") else 0
            with self.store._board_lock:
                board = self.store._get_board_locked(create=False)
                raw_with_after = [
                    (t, resolve_board_after(board, t, self.store.device_id))
                    for t in (board.list_tasks(state_f) if board is not None else ())
                ]

            explicit_me = bool("me" in args and isinstance(args.get("me"), str) and args["me"].strip())
            filtered: list[dict] = []
            for t, r_after in raw_with_after:
                if not task_visible_to_viewer(
                    t, hub_device=self.store.device_id, viewer_device=auth_device, ctx=ctx,
                ):
                    continue
                t_def = task_default_device(t, self.store.device_id)
                q_cr = qualify_hub_addr(t.get("creator"), t_def) or ""
                q_asg = qualify_hub_addr(t.get("assignee"), t_def)
                q_own = qualify_hub_addr(t.get("owner"), t_def)
                if mine:
                    if explicit_me:
                        is_mine = qualified_me in (q_cr, q_asg, q_own)
                    else:
                        is_mine = any(
                            policy._addr_belongs_to_device(x, auth_device, t_def)
                            for x in (q_cr, q_asg, q_own)
                        )
                    if not is_mine:
                        continue
                eff_gid = t.get("global_id") or f"{t_def}/{t['id']}"
                item = {
                    "id": eff_gid,
                    "global_id": eff_gid,
                    "authority": t_def,
                    "title": t["title"],
                    "state": t["state"],
                    "creator": q_cr,
                    "assignee": q_asg,
                    "owner": q_own,
                    "note": t.get("note") or "",
                    "after": r_after,
                    "has_report": bool(t.get("report_path")),
                    "created_at": t.get("created_at"),
                    "updated_at": t.get("updated_at"),
                }
                can_read_payload = viewer_may_read_task_payload(
                    t, hub_device=self.store.device_id, viewer_device=auth_device, viewer_tier=tier,
                )
                if inc_body and can_read_payload:
                    item["body"] = t.get("body") or ""
                else:
                    item["body_chars"] = len(t.get("body") or "")
                filtered.append(item)

            page = filtered[off:off + lim]
            has_more = (off + len(page)) < len(filtered)
            if mine and tier != "readonly" and page:
                page_creator_gids = {
                    it["global_id"] for it in page if it["creator"] == qualified_me
                }
                if page_creator_gids:
                    self._ack_matching_task_notices(
                        auth_device, local_me, qualified_me, page_creator_gids,
                        notices_only=True, max_seq=pre_seq,
                    )
            out_list: dict = {
                "tasks": page,
                "total": len(filtered),
                "count": len(page),
                "offset": off,
                "has_more": has_more,
            }
            if has_more:
                out_list["next_offset"] = off + len(page)
            return out_list

        if name == "task_claim":
            if "task_id" not in args:
                raise _MissingArg("task_id")
            auth_dev, num, gid = self._normalize_task_ref(args["task_id"])
            ctx = viewer_exposure_context(self.store, auth_device)
            trow = self._lookup_board_task(auth_dev, num, gid)
            if trow is not None and not task_visible_to_viewer(
                trow, hub_device=self.store.device_id, viewer_device=auth_device, ctx=ctx,
            ):
                raise BusError(f"no task {gid}")
            target_auth = task_default_device(trow, auth_dev) if trow is not None else auth_dev
            if trow is not None and target_auth != self.store.device_id:
                if trow.get("state") != "queued":
                    q_own = qualify_hub_addr(trow.get("owner"), target_auth)
                    raise BusError(f"task {gid} is {trow.get('state')} (owner {q_own}), not queued")
                q_asg = qualify_hub_addr(trow.get("assignee"), target_auth)
                if q_asg is not None and q_asg != qualified_me:
                    raise BusError(f"task {gid} is assigned to {q_asg}, not {qualified_me}")

            pre_seq = self._current_max_seq(auth_device)
            op_id = str(uuid.uuid4())
            env = make_envelope(
                kind="task_claim_req",
                from_device=auth_device,
                to_device=target_auth,
                sender=qualified_me,
                recipient=f"{target_auth}/bus",
                payload={"worker": qualified_me},
                task=gid,
                op_id=op_id,
            )
            self.store.push(auth_device, env)
            if target_auth == self.store.device_id:
                snap = self._consume_hub_op_result(auth_device, env["id"], op_id)
                self._ack_matching_task_notices(
                    auth_device, local_me, qualified_me, {gid},
                    notices_only=False, max_seq=pre_seq,
                )
                return {
                    "id": snap["global_id"],
                    "global_id": snap["global_id"],
                    "title": snap["title"],
                    "body": snap.get("body") or "",
                    "state": snap["state"],
                    "creator": snap["creator"],
                    "assignee": snap.get("assignee"),
                    "owner": snap.get("owner"),
                }
            can_read_body = trow is not None and viewer_may_read_task_payload(
                trow, hub_device=self.store.device_id, viewer_device=auth_device, viewer_tier=tier,
            )
            return {
                "id": gid,
                "global_id": gid,
                "queued_to": target_auth,
                "title": trow["title"] if trow else "",
                "body": (trow.get("body") or "") if can_read_body else "",
                "state": "claim_requested",
            }

        if name == "task_update":
            if "task_id" not in args:
                raise _MissingArg("task_id")
            if "state" not in args:
                raise _MissingArg("state")
            new_state = args["state"]
            if not isinstance(new_state, str) or new_state not in ("running", "blocked", "done", "failed"):
                raise BusError("state must be one of: running, blocked, done, failed")
            note = args.get("note", "")
            if not isinstance(note, str):
                raise BusError("'note' must be a string")
            urg_val = _opt_bool(args, "urgent", None)
            report = args.get("report")
            if report is not None and not isinstance(report, str):
                raise BusError("'report' must be a string")
            report_bytes = report.encode("utf-8") if report is not None else None
            if report_bytes is not None and len(report_bytes) > MAX_REPORT_CHARS:
                raise BusError(f"report too large ({len(report_bytes)} > {MAX_REPORT_CHARS} bytes)")

            auth_dev, num, gid = self._normalize_task_ref(args["task_id"])
            ctx = viewer_exposure_context(self.store, auth_device)
            trow = self._lookup_board_task(auth_dev, num, gid)
            if trow is not None and not task_visible_to_viewer(
                trow, hub_device=self.store.device_id, viewer_device=auth_device, ctx=ctx,
            ):
                raise BusError(f"no task {gid}")
            target_auth = task_default_device(trow, auth_dev) if trow is not None else auth_dev
            if trow is not None and target_auth != self.store.device_id:
                q_own = qualify_hub_addr(trow.get("owner"), target_auth)
                if q_own != qualified_me:
                    raise BusError(f"task {gid} is owned by {q_own}, not {qualified_me}")
                cur_st = trow.get("state")
                if cur_st in WORKER_MOVES:
                    if new_state not in WORKER_MOVES[cur_st]:
                        raise BusError(f"task {gid}: cannot go from {cur_st} to {new_state}")
                else:
                    raise BusError(f"task {gid} is {cur_st}, not an active claimed/running/blocked task")

            bm = None
            if report_bytes is not None:
                bm = blob_meta(report_bytes)
                self.store.put_blob(bm["sha256"], report_bytes, auth_device=auth_device)

            upd_payload: dict = {"worker": qualified_me, "state": new_state, "note": note}
            if urg_val is not None:
                upd_payload["urgent"] = urg_val
            pre_seq = self._current_max_seq(auth_device)
            op_id = str(uuid.uuid4())
            env = make_envelope(
                kind="task_update_req",
                from_device=auth_device,
                to_device=target_auth,
                sender=qualified_me,
                recipient=f"{target_auth}/bus",
                payload=upd_payload,
                task=gid,
                op_id=op_id,
                blob=bm,
            )
            self.store.push(auth_device, env)
            if target_auth == self.store.device_id:
                snap = self._consume_hub_op_result(auth_device, env["id"], op_id)
                self._ack_matching_task_notices(
                    auth_device, local_me, qualified_me, {gid},
                    notices_only=False, max_seq=pre_seq,
                )
                return {
                    "id": snap["global_id"],
                    "global_id": snap["global_id"],
                    "title": snap["title"],
                    "state": snap["state"],
                    "owner": snap.get("owner"),
                    "note": snap.get("note") or "",
                }
            return {"id": gid, "global_id": gid, "queued_to": target_auth, "state": new_state}

        if name == "task_cancel":
            if "task_id" not in args:
                raise _MissingArg("task_id")
            note = args.get("note", "")
            if not isinstance(note, str):
                raise BusError("'note' must be a string")
            auth_dev, num, gid = self._normalize_task_ref(args["task_id"])
            ctx = viewer_exposure_context(self.store, auth_device)
            trow = self._lookup_board_task(auth_dev, num, gid)
            if trow is not None and not task_visible_to_viewer(
                trow, hub_device=self.store.device_id, viewer_device=auth_device, ctx=ctx,
            ):
                raise BusError(f"no task {gid}")
            target_auth = task_default_device(trow, auth_dev) if trow is not None else auth_dev
            op_id = str(uuid.uuid4())
            env = make_envelope(
                kind="task_cancel_req",
                from_device=auth_device,
                to_device=target_auth,
                sender=qualified_me,
                recipient=f"{target_auth}/bus",
                payload={"actor": qualified_me, "note": note},
                task=gid,
                op_id=op_id,
            )
            self.store.push(auth_device, env)
            if target_auth == self.store.device_id:
                snap = self._consume_hub_op_result(auth_device, env["id"], op_id)
                return {
                    "id": snap["global_id"],
                    "global_id": snap["global_id"],
                    "state": snap["state"],
                    "note": snap.get("note") or "",
                }
            return {"id": gid, "global_id": gid, "queued_to": target_auth, "state": "cancel_requested"}

        raise BusError(f"unknown tool {name!r}")

    def _lookup_board_task(self, auth_dev: str, num: int, gid: str) -> dict | None:
        with self.store._board_lock:
            board = self.store._get_board_locked(create=False)
            if board is None:
                return None
            trow = board.task_by_global_id(gid)
            if trow is None and auth_dev == self.store.device_id:
                try:
                    cand = board.task(num)
                    if (cand.get("authority") or "local") in ("local", self.store.device_id):
                        return cand
                except BusError:
                    return None
            return trow

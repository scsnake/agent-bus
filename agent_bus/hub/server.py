"""Pure-stdlib HTTPS hub server for agent-bus (DESIGN.md 9.5, 9.8 Phase 2).

Listens only on a private/loopback/CGNAT IP unless explicitly overridden with allow_public=True.
TLS handshakes run inside per-connection worker threads with a finite timeout so a stalled client
cannot block other devices. Plain HTTP is refused unless allow_http=True on loopback.
"""
import base64
import binascii
import ipaddress
import json
import os
import socket
import sqlite3
import ssl
import subprocess
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from .. import oslayer, refresh
from ..address import check_device_id
from ..envelope import SHA256_RE
from ..store import MAX_REPORT_CHARS, BusError
from .board import HubForbidden, HubFull, HubStore
from .remote_mcp import HubRemoteMcp, McpHttpError, validate_mcp_config
from .ui import UI_CSP, build_status_snapshot, execute_ui_action, render_status_html

# 256 KiB comfortably holds a 16,384-char Unicode task body + JSON escaping + envelope metadata.
MAX_JSON_BODY = 256 * 1024
# Remote MCP `task_update` accepts up to MAX_REPORT_CHARS (512 KiB) UTF-8 report + worst-case `\uXXXX` JSON escaping.
MAX_MCP_BODY = MAX_REPORT_CHARS * 6 + 64 * 1024
LOOPBACK_HOSTS = ("127.0.0.1", "localhost", "::1")
PUBLIC_BINDS = ("0.0.0.0", "::", "")
CGNAT_NET = ipaddress.ip_network("100.64.0.0/10")  # RFC 6598 (Tailscale / private mesh)


def _is_private_ip(ip) -> bool:
    if ip.is_unspecified or ip.is_multicast:
        return False
    if ip.is_loopback or ip.is_private or ip.is_link_local:
        return True
    return isinstance(ip, ipaddress.IPv4Address) and ip in CGNAT_NET


def check_bind_host(host: str, allow_public: bool = False) -> str:
    h = (host or "").strip()
    if h in PUBLIC_BINDS and not allow_public:
        raise BusError(f"refusing to bind hub to public address {host!r}: pass a private-network IP or "
                       f"127.0.0.1, or add --allow-public to override")
    if allow_public:
        return h
    try:
        ip = ipaddress.ip_address(h)
        ips = [ip]
    except ValueError:
        try:
            infos = socket.getaddrinfo(h, None, type=socket.SOCK_STREAM)
        except OSError as e:
            raise BusError(f"cannot resolve hub bind host {host!r}: {e}") from None
        ips = [ipaddress.ip_address(info[4][0]) for info in infos]
        if not ips:
            raise BusError(f"cannot resolve hub bind host {host!r}")
    for ip in ips:
        if not _is_private_ip(ip):
            raise BusError(f"refusing to bind hub to non-private address {host!r} ({ip}): "
                           f"use a private/Tailscale/loopback IP or add --allow-public to override")
    return h


def generate_self_signed_cert(cert_path: Path, key_path: Path, host: str = "127.0.0.1") -> None:
    """Create a self-signed TLS certificate + private key using openssl (stdlib-only, no extra deps)."""
    san = ["DNS:localhost", "IP:127.0.0.1"]
    try:
        ipaddress.ip_address(host)
        if f"IP:{host}" not in san:
            san.append(f"IP:{host}")
    except ValueError:
        if host and host not in ("localhost", "") and f"DNS:{host}" not in san:
            san.append(f"DNS:{host}")
    cmd = [
        "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
        "-keyout", str(key_path), "-out", str(cert_path),
        "-days", "825", "-subj", "/CN=agent-bus-hub",
        "-addext", f"subjectAltName={','.join(san)}",
    ]
    r = subprocess.run(cmd, capture_output=True, encoding="utf-8", errors="replace", timeout=30)
    if r.returncode != 0:
        raise BusError(f"openssl cert generation failed: {(r.stderr or r.stdout).strip()[:300]}")
    if not oslayer.IS_WINDOWS:
        os.chmod(key_path, 0o600)
        os.chmod(cert_path, 0o600)


def init_hub(hub_dir: Path, host: str = "127.0.0.1", port: int = 8765,
             allow_public: bool = False, device_id: str = "hub", apply: bool = False) -> dict:
    """Plan or initialize a hub folder with hub.db, TLS cert/key, and hub.json (dry run unless apply)."""
    host = check_bind_host(host, allow_public=allow_public)
    device_id = check_device_id(device_id)
    if not isinstance(port, int) or isinstance(port, bool) or not (0 <= port <= 65535):
        raise BusError(f"bad hub port {port!r}")
    root = Path(hub_dir).expanduser().resolve()
    cfg = {
        "device_id": device_id,
        "host": host, "port": port, "allow_public": bool(allow_public),
        "cert": str(root / "hub.crt"), "key": str(root / "hub.key"),
    }
    plan = {"hub_dir": str(root), "apply": apply, "config": cfg,
            "warnings": (["binding to a public address exposes the hub port"] if allow_public else [])}
    if not apply:
        plan["dry_run"] = "nothing changed: add --apply to initialize the hub"
        return plan
    store = HubStore(root, device_id=device_id)
    try:
        cert, key = Path(cfg["cert"]), Path(cfg["key"])
        if not cert.exists() or not key.exists():
            generate_self_signed_cert(cert, key, host=host)
        oslayer.write_private(root / "hub.json", json.dumps(cfg, indent=2) + "\n")
    finally:
        store.close()
    return plan


class HubServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, server_address, store: HubStore, ssl_context: ssl.SSLContext | None = None,
                 handshake_timeout: float = 15.0, cleanup_every: float = 60.0,
                 auto_refresh: bool = False, refresh_every: float = 15.0, watcher=None,
                 mcp_config: dict | None = None):
        self.store = store
        self.bind_host = str(server_address[0])
        self.remote_mcp = HubRemoteMcp(store, config=mcp_config)
        self.ssl_context = ssl_context
        self.handshake_timeout = float(handshake_timeout)
        self.refresh_requested = False
        self._watcher = watcher if watcher is not None else (
            refresh.CodeWatcher(check_interval=refresh_every, check_cmd=refresh.service_check_cmd("hub"))
            if (auto_refresh and refresh.available()) else None
        )
        self._stop_cleanup = threading.Event()
        super().__init__(server_address, HubRequestHandler)
        tick = min(float(cleanup_every), float(refresh_every)) if self._watcher is not None else float(cleanup_every)
        self._cleanup_thread = threading.Thread(
            target=self._cleanup_loop, args=(tick,), name="hub-cleanup", daemon=True,
        )
        self._cleanup_thread.start()

    def _cleanup_loop(self, every: float) -> None:
        while not self._stop_cleanup.wait(max(0.2, every)):
            try:
                self.store.maybe_cleanup()
            except Exception:
                pass
            if self._watcher is not None and not self.refresh_requested:
                try:
                    if self._watcher.poll():
                        self.refresh_requested = True
                        threading.Thread(target=self.shutdown, daemon=True).start()
                        return
                except Exception:
                    pass

    def process_request_thread(self, request, client_address):
        """Perform the TLS handshake inside the worker thread with a finite timeout."""
        try:
            request.settimeout(self.handshake_timeout)
            if self.ssl_context is not None:
                request = self.ssl_context.wrap_socket(request, server_side=True)
            request.settimeout(HubRequestHandler.timeout)
        except (ssl.SSLError, TimeoutError, BrokenPipeError, ConnectionResetError, OSError):
            try:
                self.shutdown_request(request)
            except OSError:
                pass
            return
        super().process_request_thread(request, client_address)

    def server_close(self) -> None:
        self._stop_cleanup.set()
        try:
            super().server_close()
        finally:
            self.store.close()


class HubRequestHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    timeout = 30.0

    def log_message(self, fmt, *args):  # quiet stderr in daemon and tests
        pass

    def handle(self) -> None:
        try:
            super().handle()
        except (BrokenPipeError, ConnectionResetError, TimeoutError, ssl.SSLError, OSError):
            self.close_connection = True

    def _should_keep_alive(self) -> bool:
        conn_hdr = (self.headers.get("Connection") or "").lower()
        if "close" in conn_hdr:
            return False
        if getattr(self, "request_version", "") >= "HTTP/1.1":
            return True
        return "keep-alive" in conn_hdr

    def _send_bytes(self, code: int, raw: bytes, *, content_type: str | None = "application/json; charset=utf-8",
                    extra_headers: dict[str, str] | None = None, force_close: bool = False) -> None:
        keep = (not force_close) and self._should_keep_alive()
        self.close_connection = not keep
        try:
            self.send_response(code)
            if content_type:
                self.send_header("Content-Type", content_type)
            for hk, hv in (extra_headers or {}).items():
                if hk.lower() not in ("content-type", "content-length", "connection"):
                    self.send_header(hk, hv)
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Connection", "keep-alive" if keep else "close")
            self.end_headers()
            if raw:
                self.wfile.write(raw)
        except (BrokenPipeError, ConnectionResetError, ssl.SSLError, OSError):
            self.close_connection = True

    def _send_json(self, code: int, obj: dict, *, extra_headers: dict[str, str] | None = None,
                   force_close: bool = False) -> None:
        raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self._send_bytes(code, raw, content_type="application/json; charset=utf-8",
                         extra_headers=extra_headers, force_close=force_close)

    def _read_body(self, limit: int) -> bytes:
        try:
            length = int(self.headers.get("Content-Length") or "0")
        except ValueError:
            raise BusError("bad Content-Length") from None
        if length < 0 or length > limit:
            raise BusError(f"request body too large ({length} > {limit})")
        return self.rfile.read(length) if length else b""

    def _auth_device(self) -> str | None:
        hdr = self.headers.get("Authorization") or ""
        if not hdr.startswith("Bearer "):
            return None
        return self.server.store.auth.verify(hdr[7:].strip())

    def _auth_read_viewer(self) -> str | None:
        """Authenticate read-only `/ui` and `/api/status` via `Bearer <token>` or HTTP `Basic <user>:<token>`."""
        dev = self._auth_device()
        if dev:
            return dev
        hdr = self.headers.get("Authorization") or ""
        if not hdr.startswith("Basic "):
            return None
        try:
            decoded = base64.b64decode(hdr[6:].strip(), validate=True).decode("utf-8")
        except (binascii.Error, UnicodeDecodeError, ValueError):
            return None
        if ":" not in decoded:
            return None
        _, token = decoded.split(":", 1)
        return self.server.store.auth.verify(token.strip())

    @staticmethod
    def _security_headers(*, is_html: bool = False) -> dict[str, str]:
        hdrs = {
            "Cache-Control": "no-store",
            "X-Content-Type-Options": "nosniff",
            "Referrer-Policy": "no-referrer",
            "X-Frame-Options": "DENY",
        }
        if is_html:
            hdrs["Content-Security-Policy"] = UI_CSP
        return hdrs

    def _has_unread_request_body(self) -> bool:
        if self.headers.get("Transfer-Encoding"):
            return True
        cl = (self.headers.get("Content-Length") or "").strip()
        return bool(cl and cl != "0")

    def _mcp_auth_or_reject(self, *, force_close: bool) -> tuple[str | None, dict[str, str] | None]:
        try:
            cors_hdrs = self.server.remote_mcp.check_origin_and_host(
                self.headers,
                server_host=self.server.bind_host,
                server_port=int(self.server.server_address[1]),
                is_tls=(self.server.ssl_context is not None),
            )
        except McpHttpError as e:
            self._send_mcp_http_error(e, force_close=force_close)
            return None, None
        dev = self._auth_device()
        if not dev:
            self._send_json(
                401, {"error": "unauthorized"},
                extra_headers={**self._security_headers(), **cors_hdrs, "WWW-Authenticate": 'Bearer realm="agent-bus-hub"'},
                force_close=force_close,
            )
            return None, None
        return dev, cors_hdrs

    def _send_mcp_http_error(self, err: McpHttpError, *, force_close: bool = False) -> None:
        if err.jsonrpc_code is not None:
            payload = {"jsonrpc": "2.0", "id": None, "error": {"code": err.jsonrpc_code, "message": err.message}}
        else:
            payload = {"error": err.message}
        self._send_json(err.status, payload, extra_headers=err.headers, force_close=force_close)

    def do_GET(self):
        parsed = urllib.parse.urlsplit(self.path)
        if parsed.path == "/health":
            return self._send_json(200, {"ok": True, "device_id": self.server.store.device_id,
                                         "files": True})
        if parsed.path == "/ui/":
            return self._send_bytes(
                302, b"",
                content_type=None,
                extra_headers={**self._security_headers(), "Location": "/ui"},
            )
        if parsed.path == "/ui":
            viewer = self._auth_read_viewer()
            if not viewer:
                hdrs = {
                    **self._security_headers(),
                    "WWW-Authenticate": 'Basic realm="agent-bus-hub", charset="UTF-8"',
                }
                return self._send_json(401, {"error": "unauthorized"}, extra_headers=hdrs)
            try:
                snap = build_status_snapshot(self.server.store, viewer)
                html = render_status_html(snap)
            except HubForbidden as e:
                return self._send_json(403, {"error": str(e)[:300]}, extra_headers=self._security_headers())
            return self._send_bytes(
                200, html,
                content_type="text/html; charset=utf-8",
                extra_headers=self._security_headers(is_html=True),
            )
        if parsed.path == "/api/status":
            viewer = self._auth_read_viewer()
            if not viewer:
                return self._send_json(401, {"error": "unauthorized"}, extra_headers=self._security_headers())
            try:
                snap = build_status_snapshot(self.server.store, viewer)
            except HubForbidden as e:
                return self._send_json(403, {"error": str(e)[:300]}, extra_headers=self._security_headers())
            return self._send_json(200, snap, extra_headers=self._security_headers())
        if parsed.path == "/mcp":
            if not self.server.remote_mcp.enabled:
                return self._send_json(404, {"error": "not found"})
            dev, _ = self._mcp_auth_or_reject(force_close=self._has_unread_request_body())
            if not dev:
                return
            try:
                code, hdrs, raw = self.server.remote_mcp.handle_get(
                    dev, self.headers,
                    server_host=self.server.bind_host,
                    server_port=int(self.server.server_address[1]),
                    is_tls=(self.server.ssl_context is not None),
                )
                return self._send_bytes(code, raw, content_type=hdrs.get("Content-Type"),
                                        extra_headers=hdrs, force_close=self._has_unread_request_body())
            except McpHttpError as e:
                return self._send_mcp_http_error(e, force_close=self._has_unread_request_body())
        dev = self._auth_device()
        if not dev:
            return self._send_json(401, {"error": "unauthorized"})
        if parsed.path == "/v1/envelopes":
            qs = urllib.parse.parse_qs(parsed.query)
            cursor = (qs.get("cursor") or [None])[0]
            envs, new_cursor = self.server.store.pull(dev, cursor=cursor)
            return self._send_json(200, {"envelopes": envs, "cursor": new_cursor})
        if parsed.path == "/v1/presence":
            return self._send_json(200, {"presence": self.server.store.list_presence(viewer_device=dev)})
        if parsed.path.startswith("/v1/blobs/"):
            sha = parsed.path[len("/v1/blobs/"):]
            if not SHA256_RE.fullmatch(sha):
                return self._send_json(400, {"error": "bad sha256"})
            try:
                data = self.server.store.get_blob(sha, auth_device=dev)
            except HubForbidden as e:
                return self._send_json(403, {"error": str(e)[:300]})
            if data is None:
                return self._send_json(404, {"error": "not found"})
            keep = self._should_keep_alive()
            self.close_connection = not keep
            try:
                self.send_response(200)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("Content-Length", str(len(data)))
                self.send_header("Connection", "keep-alive" if keep else "close")
                self.end_headers()
                self.wfile.write(data)
            except (BrokenPipeError, ConnectionResetError, ssl.SSLError, OSError):
                self.close_connection = True
            return
        return self._send_json(404, {"error": "not found"})

    def do_POST(self):
        parsed = urllib.parse.urlsplit(self.path)
        if parsed.path == "/api/ui/action":
            read_done = False
            if (self.headers.get("X-Agent-Bus-UI") or "").strip() != "1":
                return self._send_json(
                    403, {"error": "missing X-Agent-Bus-UI header"},
                    extra_headers=self._security_headers(), force_close=True,
                )
            try:
                self.server.remote_mcp.check_origin_and_host(
                    self.headers,
                    server_host=self.server.bind_host,
                    server_port=int(self.server.server_address[1]),
                    is_tls=(self.server.ssl_context is not None),
                    allow_cors_origins=False,
                )
            except McpHttpError as e:
                return self._send_json(
                    e.status, {"error": e.message},
                    extra_headers=self._security_headers(), force_close=True,
                )
            try:
                viewer = self._auth_read_viewer()
            except sqlite3.Error as e:
                return self._send_json(
                    503, {"error": f"hub database busy; retry ({str(e)[:120]})"},
                    extra_headers=self._security_headers(), force_close=True,
                )
            if not viewer:
                return self._send_json(
                    401, {"error": "unauthorized"},
                    extra_headers=self._security_headers(), force_close=True,
                )
            ctype = (self.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
            if ctype != "application/json":
                return self._send_json(
                    415, {"error": "Content-Type must be application/json"},
                    extra_headers=self._security_headers(), force_close=True,
                )
            try:
                raw_body = self._read_body(MAX_JSON_BODY)
                read_done = True
                body = json.loads(raw_body.decode("utf-8") or "{}")
                out = execute_ui_action(self.server.remote_mcp, viewer, body)
                return self._send_json(200, out, extra_headers=self._security_headers())
            except HubForbidden as e:
                return self._send_json(
                    403, {"error": str(e)[:300]},
                    extra_headers=self._security_headers(), force_close=not read_done,
                )
            except (BusError, ValueError) as e:
                return self._send_json(
                    400, {"error": str(e)[:300]},
                    extra_headers=self._security_headers(), force_close=not read_done,
                )
            except sqlite3.Error as e:
                return self._send_json(
                    503, {"error": f"hub database busy; the action may already have been queued ({str(e)[:120]})"},
                    extra_headers=self._security_headers(), force_close=not read_done,
                )
        if parsed.path == "/mcp":
            if not self.server.remote_mcp.enabled:
                return self._send_json(404, {"error": "not found"}, force_close=True)
            dev, _ = self._mcp_auth_or_reject(force_close=True)
            if not dev:
                return
            read_done = False
            try:
                raw_body = self._read_body(MAX_MCP_BODY)
                read_done = True
                code, hdrs, raw = self.server.remote_mcp.handle_post(
                    dev, self.headers, raw_body,
                    server_host=self.server.bind_host,
                    server_port=int(self.server.server_address[1]),
                    is_tls=(self.server.ssl_context is not None),
                )
                return self._send_bytes(
                    code, raw,
                    content_type=hdrs.get("Content-Type"),
                    extra_headers={**self._security_headers(), **hdrs},
                )
            except McpHttpError as e:
                return self._send_mcp_http_error(e, force_close=not read_done)
            except BusError as e:
                return self._send_json(400, {"error": str(e)[:300]}, force_close=not read_done)
        dev = self._auth_device()
        if not dev:
            return self._send_json(401, {"error": "unauthorized"}, force_close=True)
        read_done = False
        try:
            raw_body = self._read_body(MAX_JSON_BODY)
            read_done = True
            body = json.loads(raw_body.decode("utf-8") or "{}")
            if parsed.path == "/v1/envelopes":
                return self._send_json(200, self.server.store.push(dev, body))
            if parsed.path == "/v1/ack":
                ids = body.get("ids") if isinstance(body, dict) else None
                if not isinstance(ids, list):
                    raise BusError("ack requires {'ids': [...]}")
                return self._send_json(200, {"acked": self.server.store.ack(dev, ids)})
        except HubForbidden as e:
            return self._send_json(403, {"error": str(e)[:300]}, force_close=not read_done)
        except (BusError, ValueError) as e:
            return self._send_json(400, {"error": str(e)[:300]}, force_close=not read_done)
        return self._send_json(404, {"error": "not found"}, force_close=not read_done)

    def do_PUT(self):
        parsed = urllib.parse.urlsplit(self.path)
        dev = self._auth_device()
        if not dev:
            return self._send_json(401, {"error": "unauthorized"}, force_close=True)
        read_done = False
        try:
            if parsed.path.startswith("/v1/blobs/"):
                sha = parsed.path[len("/v1/blobs/"):]
                data = self._read_body(MAX_REPORT_CHARS)
                read_done = True
                return self._send_json(200, self.server.store.put_blob(sha, data, auth_device=dev))
            if parsed.path == "/v1/presence":
                raw_body = self._read_body(MAX_JSON_BODY)
                read_done = True
                rec = json.loads(raw_body.decode("utf-8") or "{}")
                self.server.store.publish_presence(dev, rec)
                return self._send_json(200, {"ok": True})
        except HubForbidden as e:
            return self._send_json(403, {"error": str(e)[:300]}, force_close=not read_done)
        except HubFull as e:  # 5xx: the device tries again later
            return self._send_json(507, {"error": str(e)[:300]}, force_close=not read_done)
        except (BusError, ValueError) as e:
            return self._send_json(400, {"error": str(e)[:300]}, force_close=not read_done)
        return self._send_json(404, {"error": "not found"}, force_close=True)


    def do_OPTIONS(self):
        close_unread = self._has_unread_request_body()
        parsed = urllib.parse.urlsplit(self.path)
        if parsed.path == "/mcp" and self.server.remote_mcp.enabled:
            try:
                code, hdrs, raw = self.server.remote_mcp.handle_options(
                    self.headers,
                    server_host=self.server.bind_host,
                    server_port=int(self.server.server_address[1]),
                    is_tls=(self.server.ssl_context is not None),
                )
                return self._send_bytes(
                    code, raw,
                    content_type=hdrs.get("Content-Type"),
                    extra_headers={**self._security_headers(), **hdrs},
                    force_close=close_unread,
                )
            except McpHttpError as e:
                return self._send_mcp_http_error(e, force_close=close_unread)
        return self._send_json(404, {"error": "not found"}, force_close=close_unread)

    def do_DELETE(self):
        close_unread = self._has_unread_request_body()
        parsed = urllib.parse.urlsplit(self.path)
        if parsed.path == "/mcp":
            if not self.server.remote_mcp.enabled:
                return self._send_json(404, {"error": "not found"}, force_close=True)
            dev, _ = self._mcp_auth_or_reject(force_close=True)
            if not dev:
                return
            try:
                code, hdrs, raw = self.server.remote_mcp.handle_delete(
                    dev, self.headers,
                    server_host=self.server.bind_host,
                    server_port=int(self.server.server_address[1]),
                    is_tls=(self.server.ssl_context is not None),
                )
                return self._send_bytes(
                    code, raw,
                    content_type=hdrs.get("Content-Type"),
                    extra_headers={**self._security_headers(), **hdrs},
                    force_close=close_unread,
                )
            except McpHttpError as e:
                return self._send_mcp_http_error(e, force_close=close_unread)
        return self._send_json(404, {"error": "not found"}, force_close=True)


def make_hub_server(hub_dir: Path, host: str | None = None, port: int | None = None,
                    allow_public: bool = False, allow_http: bool = False, now=None,
                    handshake_timeout: float = 15.0, cleanup_interval: float = 60.0,
                    auto_refresh: bool = False, refresh_every: float = 15.0) -> HubServer:
    """Create a configured HTTPS (or loopback-only HTTP) HubServer ready for serve_forever()."""
    root = Path(hub_dir)
    cfg = json.loads((root / "hub.json").read_text(encoding="utf-8")) if (root / "hub.json").exists() else {}
    if not isinstance(cfg, dict):
        raise ValueError(f"{root / 'hub.json'}: hub.json must be a JSON object")
    if "alerts" in cfg:
        from .. import alerts
        alerts.validate_alerts_config(cfg.get("alerts"), str(root / "hub.json"))
    mcp_cfg = validate_mcp_config(cfg.get("mcp"), str(root / "hub.json"))
    bind_host = check_bind_host(host if host is not None else cfg.get("host", "127.0.0.1"),
                                allow_public=allow_public or bool(cfg.get("allow_public")))
    bind_port = int(port if port is not None else cfg.get("port", 8765))
    device_id = cfg.get("device_id", "hub")
    ctx = None
    if allow_http:
        if bind_host not in LOOPBACK_HOSTS:
            raise BusError("--allow-http is only allowed on loopback (127.0.0.1 / localhost / ::1)")
    else:
        cert = Path(cfg.get("cert") or (root / "hub.crt"))
        key = Path(cfg.get("key") or (root / "hub.key"))
        if not cert.is_absolute():
            cert = root / cert
        if not key.is_absolute():
            key = root / key
        if not cert.is_file() or not key.is_file():
            raise BusError(f"hub TLS cert/key missing in {root}: run `bus hub init --apply` first")
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(certfile=str(cert), keyfile=str(key))
    store = HubStore(root, now=now or time.time, device_id=device_id, cleanup_interval=cleanup_interval)
    try:
        return HubServer((bind_host, bind_port), store, ssl_context=ctx,
                         handshake_timeout=handshake_timeout, cleanup_every=cleanup_interval,
                         auto_refresh=auto_refresh, refresh_every=refresh_every,
                         mcp_config=mcp_cfg)
    except BaseException:
        store.close()
        raise

"""Stdlib HTTPS relay client for the self-hosted agent-bus hub (DESIGN.md 9.5, 9.8 Phase 2).

Uses only Python stdlib (`http.client`, `ssl`, `email.utils`). Pools a persistent HTTP/1.1 keep-alive
connection directly to the configured hub host/port (never proxies or follows redirects) so bearer tokens
never leak and 2 s sync loops do not repeat TLS handshakes every request.
"""
import email.utils
import http.client
import json
import ssl
import threading
import time
import urllib.parse
from pathlib import Path

from ..envelope import SHA256_RE, validate_envelope
from ..store import MAX_REPORT_CHARS, BusError
from .base import Relay, RelayOffline

LOOPBACK_HOSTS = ("127.0.0.1", "localhost", "::1")
REDIRECT_CODES = (301, 302, 303, 307, 308)
FILE_LIMIT_TTL = 300.0


class HubRelay(Relay):
    """Per-device HTTPS client handle to an agent-bus hub with HTTP/1.1 keep-alive connection pooling."""

    filters_presence_by_tier: bool = True

    def __init__(self, url: str, token: str, cafile: str | Path | None = None,
                 timeout: float = 15.0, allow_http: bool = False):
        if not isinstance(url, str) or not url.strip():
            raise BusError("hub url is required")
        parsed = urllib.parse.urlsplit(url.strip())
        if parsed.scheme not in ("https", "http") or not parsed.hostname:
            raise BusError(f"bad hub url {url!r}: expected https://<host>:<port>")
        try:
            port = parsed.port
        except ValueError as e:
            raise BusError(f"bad hub url {url!r}: {e}") from None
        if parsed.scheme == "http":
            if not allow_http or parsed.hostname not in LOOPBACK_HOSTS:
                raise BusError(f"plain http:// hub url refused ({url!r}): use https:// "
                               f"(or allow_http=True on loopback only)")
        tok = (token or "").strip() if isinstance(token, str) else ""
        if not tok:
            raise BusError("hub bearer token is empty")

        self.base_url = url.strip().rstrip("/")
        self._scheme = parsed.scheme
        self._host = parsed.hostname
        self._port = port or (443 if parsed.scheme == "https" else 80)
        self._base_path = (parsed.path or "").rstrip("/")
        self._token = tok
        self.timeout = float(timeout)
        self._ssl_context: ssl.SSLContext | None = None
        if parsed.scheme == "https":
            ca = str(Path(cafile).expanduser()) if cafile else None
            if ca and not Path(ca).is_file():
                raise BusError(f"hub CA file not found: {ca}")
            self._ssl_context = ssl.create_default_context(cafile=ca)
        self._lock = threading.Lock()
        self._conn: http.client.HTTPConnection | None = None
        self._file_limit_cache: tuple[float, int | None] | None = None

    def _new_connection(self) -> http.client.HTTPConnection:
        if self._scheme == "https":
            return http.client.HTTPSConnection(
                self._host, self._port, timeout=self.timeout, context=self._ssl_context,
            )
        return http.client.HTTPConnection(self._host, self._port, timeout=self.timeout)

    def _drop_conn_locked(self) -> None:
        conn, self._conn = self._conn, None
        if conn is not None:
            try:
                conn.close()
            except OSError:
                pass

    def close(self) -> None:
        with self._lock:
            self._drop_conn_locked()

    def _req(self, method: str, path: str, body: bytes | None = None,
             content_type: str | None = None, auth: bool = True,
             allow_404: bool = False) -> tuple[int, dict[str, str], bytes]:
        headers = {"Connection": "keep-alive"}
        if auth:
            headers["Authorization"] = f"Bearer {self._token}"
        if content_type:
            headers["Content-Type"] = content_type
        if body is not None:
            headers["Content-Length"] = str(len(body))
        full_path = (self._base_path + path) or "/"

        with self._lock:
            code = 0
            hdrs: dict[str, str] = {}
            raw = b""
            reason = ""
            for attempt in range(2):
                reused = self._conn is not None
                conn = self._conn if reused else self._new_connection()
                self._conn = conn
                try:
                    conn.request(method, full_path, body=body, headers=headers)
                    resp = conn.getresponse()
                    code = resp.status
                    reason = resp.reason or ""
                    hdrs = {k.lower(): v for k, v in resp.getheaders()}
                    raw = resp.read()
                    if resp.will_close or "close" in hdrs.get("connection", "").lower():
                        self._drop_conn_locked()
                    break
                except ssl.SSLCertVerificationError as e:
                    self._drop_conn_locked()
                    raise BusError(f"hub TLS verification failed: {e}") from None
                except (
                    http.client.RemoteDisconnected,
                    http.client.CannotSendRequest,
                    http.client.ResponseNotReady,
                    BrokenPipeError,
                    ConnectionResetError,
                    TimeoutError,
                    ssl.SSLError,
                    http.client.HTTPException,
                    OSError,
                ) as e:
                    self._drop_conn_locked()
                    if reused and attempt == 0:
                        continue
                    raise RelayOffline(f"hub unreachable: {e}") from None

        if code in REDIRECT_CODES:
            loc = hdrs.get("location", "")
            raise BusError(f"hub returned unexpected redirect ({code}) to {loc!r}: refused")
        if 200 <= code < 300:
            return code, hdrs, raw
        if allow_404 and code == 404:
            return 404, {}, raw
        msg = raw.decode("utf-8", errors="replace").strip()[:200] or reason
        if code in (401, 403):
            raise BusError(f"hub authentication failed ({code}): {msg}")
        if code in (408, 429) or code >= 500:
            raise RelayOffline(f"hub temporary error ({code}): {msg}")
        raise BusError(f"hub rejected request ({code}): {msg}")

    def _json_req(self, method: str, path: str, obj: dict | None = None, auth: bool = True) -> tuple[dict, dict[str, str]]:
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8") if obj is not None else None
        ct = "application/json; charset=utf-8" if body is not None else None
        _, hdrs, raw = self._req(method, path, body=body, content_type=ct, auth=auth)
        try:
            data = json.loads(raw.decode("utf-8") or "{}")
        except ValueError as e:
            raise RelayOffline(f"hub returned bad JSON: {e}") from None
        if not isinstance(data, dict):
            raise RelayOffline("hub returned non-object JSON")
        return data, hdrs

    def health(self, now=None) -> dict:
        """Check `GET /health` and measure clock skew from the hub's HTTP `Date` header."""
        clock = now or time.time
        local_before = clock()
        data, hdrs = self._json_req("GET", "/health", auth=False)
        local_after = clock()
        local_mid = (local_before + local_after) / 2.0
        date_hdr = hdrs.get("date")
        skew = None
        if date_hdr:
            try:
                dt = email.utils.parsedate_to_datetime(date_hdr)
                skew = round(local_mid - dt.timestamp(), 1)
            except (TypeError, ValueError, OverflowError):
                skew = None
        return {"ok": bool(data.get("ok")), "url": self.base_url, "clock_skew_s": skew, "date": date_hdr}

    def push(self, envelope: dict) -> None:
        env = validate_envelope(envelope)
        self._json_req("POST", "/v1/envelopes", obj=env)

    def pull(self, cursor: str | None = None) -> tuple[list[dict], str | None]:
        path = "/v1/envelopes"
        if cursor is not None:
            path += "?" + urllib.parse.urlencode({"cursor": str(cursor)})
        data, _ = self._json_req("GET", path)
        envs = data.get("envelopes")
        if not isinstance(envs, list):
            raise RelayOffline("hub pull response missing envelopes list")
        return envs, data.get("cursor")

    def ack(self, ids: list[str]) -> None:
        clean = [x for x in dict.fromkeys(ids or ()) if isinstance(x, str) and x]
        if not clean:
            return
        self._json_req("POST", "/v1/ack", obj={"ids": clean})

    def put_blob(self, sha256: str, data: bytes) -> None:
        if not isinstance(sha256, str) or not SHA256_RE.fullmatch(sha256):
            raise BusError(f"bad blob sha256 {sha256!r}")
        if len(data) > MAX_REPORT_CHARS:
            raise BusError(f"blob too large ({len(data)} > {MAX_REPORT_CHARS})")
        self._req("PUT", f"/v1/blobs/{sha256}", body=data, content_type="application/octet-stream")

    def get_blob(self, sha256: str) -> bytes | None:
        if not isinstance(sha256, str) or not SHA256_RE.fullmatch(sha256):
            return None
        code, _, raw = self._req("GET", f"/v1/blobs/{sha256}", allow_404=True)
        return None if code == 404 else raw

    def file_limit(self) -> int | None:
        """A hub older than 0.3.0 deletes the chunks of a waiting file after an hour: it cannot keep files."""
        now = time.monotonic()
        req_fn = self._json_req
        cached = getattr(self, "_file_limit_cache", None)
        if isinstance(cached, tuple) and len(cached) == 3 and cached[0] == req_fn and now < cached[1]:
            return cached[2]
        data, _ = req_fn("GET", "/health", auth=False)
        val = None if data.get("files") is True else 0
        self._file_limit_cache = (req_fn, now + FILE_LIMIT_TTL, val)
        return val

    def publish_presence(self, record: dict) -> None:
        self._json_req("PUT", "/v1/presence", obj=record)

    def list_presence(self) -> dict[str, dict]:
        data, _ = self._json_req("GET", "/v1/presence")
        pres = data.get("presence")
        return pres if isinstance(pres, dict) else {}

    def adjust_cursor(self, new_cursor: str | None, retry_envs: list[dict]) -> str | None:
        return new_cursor

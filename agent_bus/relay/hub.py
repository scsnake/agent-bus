"""Stdlib HTTPS relay client for the self-hosted agent-bus hub (DESIGN.md 9.5, 9.8 Phase 2).

Uses only Python stdlib (`urllib.request`, `ssl`, `email.utils`). Disables HTTP proxies and
redirects so bearer tokens never leak off the configured hub endpoint.
"""
import email.utils
import http.client
import json
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from ..envelope import SHA256_RE, validate_envelope
from ..store import MAX_REPORT_CHARS, BusError
from .base import Relay, RelayOffline

LOOPBACK_HOSTS = ("127.0.0.1", "localhost", "::1")


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise BusError(f"hub returned unexpected redirect ({code}) to {newurl!r}: refused")


class HubRelay(Relay):
    """Per-device HTTPS client handle to an agent-bus hub."""

    def __init__(self, url: str, token: str, cafile: str | Path | None = None,
                 timeout: float = 15.0, allow_http: bool = False):
        if not isinstance(url, str) or not url.strip():
            raise BusError("hub url is required")
        parsed = urllib.parse.urlsplit(url.strip())
        if parsed.scheme not in ("https", "http") or not parsed.hostname:
            raise BusError(f"bad hub url {url!r}: expected https://<host>:<port>")
        if parsed.scheme == "http":
            if not allow_http or parsed.hostname not in LOOPBACK_HOSTS:
                raise BusError(f"plain http:// hub url refused ({url!r}): use https:// "
                               f"(or allow_http=True on loopback only)")
        tok = (token or "").strip() if isinstance(token, str) else ""
        if not tok:
            raise BusError("hub bearer token is empty")

        self.base_url = url.strip().rstrip("/")
        self._token = tok
        self.timeout = float(timeout)
        handlers: list[urllib.request.BaseHandler] = [
            urllib.request.ProxyHandler({}),
            _NoRedirect(),
        ]
        if parsed.scheme == "https":
            ca = str(Path(cafile).expanduser()) if cafile else None
            if ca and not Path(ca).is_file():
                raise BusError(f"hub CA file not found: {ca}")
            ctx = ssl.create_default_context(cafile=ca)
            handlers.append(urllib.request.HTTPSHandler(context=ctx))
        self._opener = urllib.request.build_opener(*handlers)

    def _req(self, method: str, path: str, body: bytes | None = None,
             content_type: str | None = None, auth: bool = True,
             allow_404: bool = False) -> tuple[int, dict[str, str], bytes]:
        headers = {"Connection": "close"}
        if auth:
            headers["Authorization"] = f"Bearer {self._token}"
        if content_type:
            headers["Content-Type"] = content_type
        req = urllib.request.Request(self.base_url + path, data=body, headers=headers, method=method)
        try:
            with self._opener.open(req, timeout=self.timeout) as resp:
                hdrs = {k.lower(): v for k, v in resp.headers.items()}
                return resp.status, hdrs, resp.read()
        except urllib.error.HTTPError as e:
            raw = b""
            try:
                raw = e.read()
            except OSError:
                pass
            if allow_404 and e.code == 404:
                return 404, {}, raw
            msg = raw.decode("utf-8", errors="replace").strip()[:200] or str(e.reason)
            if e.code in (401, 403):
                raise BusError(f"hub authentication failed ({e.code}): {msg}") from None
            if e.code in (408, 429) or e.code >= 500:
                raise RelayOffline(f"hub temporary error ({e.code}): {msg}") from None
            raise BusError(f"hub rejected request ({e.code}): {msg}") from None
        except urllib.error.URLError as e:
            if isinstance(e.reason, ssl.SSLCertVerificationError):
                raise BusError(f"hub TLS verification failed: {e.reason}") from None
            raise RelayOffline(f"hub unreachable: {e.reason}") from None
        except ssl.SSLCertVerificationError as e:
            raise BusError(f"hub TLS verification failed: {e}") from None
        except (TimeoutError, OSError, http.client.HTTPException) as e:
            raise RelayOffline(f"hub unreachable: {e}") from None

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
        data, _ = self._json_req("GET", "/health", auth=False)
        return None if data.get("files") is True else 0

    def publish_presence(self, record: dict) -> None:
        self._json_req("PUT", "/v1/presence", obj=record)

    def list_presence(self) -> dict[str, dict]:
        data, _ = self._json_req("GET", "/v1/presence")
        pres = data.get("presence")
        return pres if isinstance(pres, dict) else {}

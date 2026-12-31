"""Stage 5 tests: Hub read-only mobile status UI (`/ui`, `/api/status`) and Streamable HTTP Remote MCP (`/mcp`)."""
import base64
import json
import threading
import urllib.error
import urllib.request
from pathlib import Path

import pytest

from agent_bus import daemon, ops, sync
from agent_bus.hub.server import init_hub, make_hub_server
from agent_bus.relay import HubRelay
from agent_bus.store import Bus


class Clock:
    def __init__(self, t: float = 1_767_180_000.0):
        self.t = float(t)

    def __call__(self) -> float:
        return self.t

    def advance(self, dt: float) -> float:
        self.t += float(dt)
        return self.t


@pytest.fixture
def live_hub(tmp_path):
    clk = Clock()
    hub_dir = tmp_path / "hub"
    init_hub(hub_dir, host="127.0.0.1", port=0, device_id="hub", apply=True)
    srv = make_hub_server(hub_dir, host="127.0.0.1", port=0, allow_http=True, now=clk)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
    th.start()
    try:
        yield {
            "srv": srv,
            "store": srv.store,
            "url": f"http://127.0.0.1:{port}",
            "port": port,
            "clock": clk,
            "dir": hub_dir,
        }
    finally:
        srv.shutdown()
        th.join(timeout=5.0)
        srv.server_close()


def _http_call(url: str, *, method: str = "GET", headers: dict | None = None, body: bytes | None = None):
    req = urllib.request.Request(url, data=body, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, dict(resp.headers.items()), resp.read()
    except urllib.error.HTTPError as e:
        try:
            err_body = e.read()
        finally:
            e.close()
        return e.code, dict(e.headers.items()), err_body


def _basic_header(user: str, token: str) -> str:
    raw = f"{user}:{token}".encode("utf-8")
    return "Basic " + base64.b64encode(raw).decode("ascii")


def _mcp_post(base_url: str, token: str, payload, *, extra_headers: dict | None = None):
    hdrs = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream",
        **(extra_headers or {}),
    }
    raw = payload if isinstance(payload, bytes) else json.dumps(payload).encode("utf-8")
    return _http_call(f"{base_url}/mcp", method="POST", headers=hdrs, body=raw)


def _make_peer_bus(tmp_path: Path, device_id: str, hub_url: str, token: str, clk: Clock) -> tuple[Bus, HubRelay]:
    root = tmp_path / f"bus-{device_id}"
    root.mkdir()
    (root / "config.json").write_text(json.dumps({
        "settings": {"device_id": device_id, "cross_device": True, "wake_batch_s": 0},
        "relay": {"pathway": "hub", "hub_url": hub_url, "allow_http": True, "hub_device": "hub"},
    }), encoding="utf-8")
    bus = Bus(root=root, now=clk)
    relay = HubRelay(hub_url, token=token, allow_http=True)
    return bus, relay


# ---------------------------------------------------------------------------
# 1. /ui and /api/status authentication, XSS safety, and 5-tier visibility
# ---------------------------------------------------------------------------

def test_stage5_ui_and_status_auth_headers_and_xss_escaping(live_hub):
    store = live_hub["store"]
    url = live_hub["url"]
    owner_tok = store.auth.add_device("macbook", tier="owner")["token"]
    revoked_tok = store.auth.add_device("old-phone", tier="readonly")["token"]
    store.auth.revoke_device("old-phone")

    # Unauthenticated /ui prompts HTTP Basic; /api/status returns JSON 401 without WWW-Authenticate modal.
    code_ui, hdr_ui, _ = _http_call(f"{url}/ui")
    assert code_ui == 401
    assert 'Basic realm="agent-bus-hub"' in (hdr_ui.get("WWW-Authenticate") or "")

    code_st, hdr_st, _ = _http_call(f"{url}/api/status")
    assert code_st == 401
    assert "WWW-Authenticate" not in hdr_st

    # Malformed or revoked Basic / Bearer tokens are rejected.
    for bad_auth in ("Basic !!!not-base64!!!", "Basic " + base64.b64encode(b"nocolon").decode(),
                     _basic_header("phone", revoked_tok), f"Bearer {revoked_tok}"):
        c1, _, _ = _http_call(f"{url}/ui", headers={"Authorization": bad_auth})
        c2, _, _ = _http_call(f"{url}/api/status", headers={"Authorization": bad_auth})
        assert c1 == 401 and c2 == 401

    # Basic auth is strictly forbidden on /v1/* and /mcp (CSRF protection).
    basic_ok = _basic_header("phone", owner_tok)
    for path, method, body in (
        ("/v1/presence", "GET", None),
        ("/v1/envelopes", "GET", None),
        ("/mcp", "POST", b'{"jsonrpc":"2.0","id":1,"method":"ping"}'),
    ):
        c_forb, _, _ = _http_call(
            f"{url}{path}", method=method,
            headers={"Authorization": basic_ok, "Content-Type": "application/json"},
            body=body,
        )
        assert c_forb == 401

    # Inject a hostile XSS task title via Remote MCP and verify /ui escapes </script> and HTML brackets.
    store.publish_presence("macbook", {
        "sessions": [{"address": "@lead", "kind": "agy", "role": "orchestrator", "team_name": "<team>"}],
    })
    xss_title = "</script><script>alert('xss')</script> & \u2028 end"
    c_tc, _, b_tc = _mcp_post(url, owner_tok, {
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": {"name": "task_create", "arguments": {"to": "macbook/@lead", "title": xss_title, "body": "SECRET_BODY"}},
    })
    assert c_tc == 200 and not json.loads(b_tc)["result"]["isError"]

    # /ui/ redirects 302 -> /ui before Basic challenge so browser credential scope '/' covers /api/status.
    class _NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, req, fp, code, msg, headers, newurl):
            return None

    opener = urllib.request.build_opener(_NoRedirect)
    try:
        opener.open(urllib.request.Request(f"{url}/ui/"), timeout=5)
        raise AssertionError("expected 302 redirect")
    except urllib.error.HTTPError as e:
        assert e.code == 302 and e.headers.get("Location") == "/ui"
        e.close()

    # /ui (and /ui/ following redirect) returns CSP + Modern Web Guidance structure.
    for ui_path in ("/ui", "/ui/"):
        c_ok, h_ok, html_bytes = _http_call(f"{url}{ui_path}", headers={"Authorization": basic_ok})
        assert c_ok == 200
        assert "text/html" in (h_ok.get("Content-Type") or "")
        assert "default-src 'none'" in (h_ok.get("Content-Security-Policy") or "")
        assert h_ok.get("X-Frame-Options") == "DENY"
        assert h_ok.get("X-Content-Type-Options") == "nosniff"
        assert h_ok.get("Cache-Control") == "no-store"
        html = html_bytes.decode("utf-8")
        assert '<meta name="color-scheme" content="light dark">' in html
        assert "@container (width < 600px)" in html
        assert "</script><script>alert" not in html
        assert "\\u003c/script\\u003e\\u003cscript\\u003ealert" in html
        assert "SECRET_BODY" not in html

    # /api/status works with both Basic and Bearer auth and omits task bodies and token hashes.
    for auth_hdr in (basic_ok, f"Bearer {owner_tok}"):
        c_api, _, raw_api = _http_call(f"{url}/api/status", headers={"Authorization": auth_hdr})
        assert c_api == 200
        snap = json.loads(raw_api)
        assert snap["ok"] is True and snap["viewer_device"] == "macbook"
        assert "SECRET_BODY" not in raw_api.decode("utf-8")
        assert "token_hash" not in raw_api.decode("utf-8")
        assert snap["counts"]["tasks_open"] == 1
        assert snap["tasks"]["open"][0]["title"] == xss_title


def test_stage5_status_snapshot_enforces_five_tier_visibility(live_hub):
    store = live_hub["store"]
    url = live_hub["url"]
    mac_tok = store.auth.add_device("macbook", tier="owner")["token"]
    gpu_tok = store.auth.add_device("cthgpu", tier="owner")["token"]
    ro_tok = store.auth.add_device("phone", tier="readonly")["token"]
    seg_tok = store.auth.add_device("segdev", tier="segmented", allow_targets=["cthgpu/@worker"])["token"]
    bot_tok = store.auth.add_device("cloudbot", tier="bot", allow_targets=["cthgpu/@botbox"])["token"]

    store.publish_presence("macbook", {
        "sessions": [
            {"address": "@lead", "kind": "agy", "role": "orchestrator", "team_name": "core",
             "state": "idle", "cwd": "/Users/scsnake/proj", "expose": "all"},
        ],
    })
    store.publish_presence("cthgpu", {
        "sessions": [
            {"address": "@worker", "kind": "codex", "role": "worker", "lead": "macbook/@lead",
             "state": "working", "cwd": "/data/proj", "expose": "all"},
            {"address": "@private", "kind": "claude", "role": "worker",
             "state": "idle", "cwd": "/data/secret", "expose": "local"},
            {"address": "@botbox", "kind": "codex", "role": "worker",
             "state": "idle", "cwd": "/data/bot", "expose": "bot"},
        ],
        "node_exposures": {
            "@worker": {"role": "worker", "lead": "macbook/@lead", "expose": "all"},
            "@private": {"role": "worker", "lead": None, "expose": "local"},
            "@botbox": {"role": "worker", "lead": None, "expose": "bot"},
        },
    })
    store.publish_presence("segdev", {
        "sessions": [{"address": "@segw", "kind": "claude", "role": "worker", "state": "idle"}],
    })

    # Task 1: macbook/@lead -> cthgpu/@worker (public team task, then marked blocked by cthgpu/@worker).
    _, _, b1 = _mcp_post(url, mac_tok, {
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": {"name": "task_create", "arguments": {"me": "@lead", "to": "cthgpu/@worker", "title": "Team GPU job"}},
    })
    t1_gid = json.loads(json.loads(b1)["result"]["content"][0]["text"])["id"]
    _mcp_post(url, gpu_tok, {
        "jsonrpc": "2.0", "id": 2, "method": "tools/call",
        "params": {"name": "task_claim", "arguments": {"me": "@worker", "task_id": t1_gid}},
    })
    _mcp_post(url, gpu_tok, {
        "jsonrpc": "2.0", "id": 3, "method": "tools/call",
        "params": {"name": "task_update", "arguments": {"me": "@worker", "task_id": t1_gid, "state": "blocked", "note": "Need dataset path"}},
    })

    # Task 2: macbook/@lead -> cthgpu/@private (expose='local': hidden from non-owners!).
    _, _, b2 = _mcp_post(url, mac_tok, {
        "jsonrpc": "2.0", "id": 4, "method": "tools/call",
        "params": {"name": "task_create", "arguments": {"me": "@lead", "to": "cthgpu/@private", "title": "Local-only secret job"}},
    })
    t2_gid = json.loads(json.loads(b2)["result"]["content"][0]["text"])["id"]

    # Task 3: macbook/@lead -> segdev/@segw (assigned to segmented device).
    _, _, b3 = _mcp_post(url, mac_tok, {
        "jsonrpc": "2.0", "id": 5, "method": "tools/call",
        "params": {"name": "task_create", "arguments": {"me": "@lead", "to": "segdev/@segw", "title": "Segmented assignment"}},
    })
    t3_gid = json.loads(json.loads(b3)["result"]["content"][0]["text"])["id"]

    # Task 4: cloudbot/@mcp -> cthgpu/@botbox (expose='bot').
    _, _, b4 = _mcp_post(url, bot_tok, {
        "jsonrpc": "2.0", "id": 6, "method": "tools/call",
        "params": {"name": "task_create", "arguments": {"to": "cthgpu/@botbox", "title": "Bot triage"}},
    })
    t4_gid = json.loads(json.loads(b4)["result"]["content"][0]["text"])["id"]

    # Owner sees all 4 tasks, attention includes blocked t1_gid, and teams includes macbook/@lead ("core").
    _, _, raw_owner = _http_call(f"{url}/api/status", headers={"Authorization": f"Bearer {mac_tok}"})
    s_owner = json.loads(raw_owner)
    assert {t["id"] for t in s_owner["tasks"]["open"]} == {t1_gid, t2_gid, t3_gid, t4_gid}
    assert [t["id"] for t in s_owner["tasks"]["attention"]] == [t1_gid]
    assert any(tm["lead"] == "macbook/@lead" and tm["team_name"] == "core" and tm["blocked_tasks"] == 1
               for tm in s_owner["teams"])

    # Readonly phone sees t1, t3, t4, but NOT expose='local' t2 or @private session, and cwd is stripped!
    _, _, raw_ro = _http_call(f"{url}/api/status", headers={"Authorization": _basic_header("phone", ro_tok)})
    s_ro = json.loads(raw_ro)
    assert s_ro["viewer_tier"] == "readonly"
    assert {t["id"] for t in s_ro["tasks"]["open"]} == {t1_gid, t3_gid, t4_gid}
    ro_addrs = {s["full_address"] for d in s_ro["devices"] for s in d["sessions"]}
    assert "cthgpu/@private" not in ro_addrs
    assert all(s["cwd"] is None for d in s_ro["devices"] for s in d["sessions"])

    # Segmented device sees ONLY t3_gid (assigned to segdev/@segw).
    _, _, raw_seg = _http_call(f"{url}/api/status", headers={"Authorization": f"Bearer {seg_tok}"})
    s_seg = json.loads(raw_seg)
    assert {t["id"] for t in s_seg["tasks"]["open"]} == {t3_gid}

    # Bot device sees ONLY t4_gid (created by cloudbot/@mcp), with [UNTRUSTED bot cloudbot] prefix.
    _, _, raw_bot = _http_call(f"{url}/api/status", headers={"Authorization": f"Bearer {bot_tok}"})
    s_bot = json.loads(raw_bot)
    assert [t["id"] for t in s_bot["tasks"]["open"]] == [t4_gid]
    assert s_bot["tasks"]["open"][0]["title"].startswith("[UNTRUSTED bot cloudbot] ")


# ---------------------------------------------------------------------------
# 2. Streamable HTTP protocol, Origin/Host checks, sessions, and hub.json config
# ---------------------------------------------------------------------------

def test_stage5_remote_mcp_protocol_sessions_and_origin_guards(live_hub, tmp_path):
    store = live_hub["store"]
    url = live_hub["url"]
    port = live_hub["port"]
    tok_a = store.auth.add_device("dev-a", tier="owner")["token"]
    tok_b = store.auth.add_device("dev-b", tier="peer")["token"]

    # Origin & Host DNS-rebinding guards.
    c_rebind, _, _ = _mcp_post(
        url, tok_a, {"jsonrpc": "2.0", "id": 1, "method": "ping"},
        extra_headers={"Host": f"rebind.attacker.example:{port}"},
    )
    assert c_rebind == 403

    for bad_origin in ("https://evil.example", "null", "http://127.0.0.1:9999"):
        c_orig, _, _ = _mcp_post(
            url, tok_a, {"jsonrpc": "2.0", "id": 1, "method": "ping"},
            extra_headers={"Origin": bad_origin},
        )
        assert c_orig == 403

    # Exact same-origin on bound loopback host:port succeeds.
    c_same, _, _ = _mcp_post(
        url, tok_a, {"jsonrpc": "2.0", "id": 1, "method": "ping"},
        extra_headers={"Origin": f"http://127.0.0.1:{port}"},
    )
    assert c_same == 200

    # Content-Type 415, Accept 406, bad MCP-Protocol-Version 400, bad JSON -32700.
    c_415, _, _ = _http_call(
        f"{url}/mcp", method="POST",
        headers={"Authorization": f"Bearer {tok_a}", "Content-Type": "text/plain"},
        body=b'{"jsonrpc":"2.0","id":1,"method":"ping"}',
    )
    assert c_415 == 415

    c_406, _, _ = _mcp_post(url, tok_a, {"jsonrpc": "2.0", "id": 1, "method": "ping"},
                            extra_headers={"Accept": "text/html"})
    assert c_406 == 406

    c_ver, _, _ = _mcp_post(url, tok_a, {"jsonrpc": "2.0", "id": 1, "method": "ping"},
                            extra_headers={"MCP-Protocol-Version": "2099-01-01"})
    assert c_ver == 400

    c_parse, _, b_parse = _mcp_post(url, tok_a, b"{not-json")
    assert c_parse == 400 and json.loads(b_parse)["error"]["code"] == -32700

    # Full stateful MCP 2025-06-18 lifecycle: initialize -> Mcp-Session-Id -> notification 202 -> GET 405 -> DELETE 200 -> 404.
    c_init, h_init, b_init = _mcp_post(url, tok_a, {
        "jsonrpc": "2.0", "id": 1, "method": "initialize",
        "params": {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "test", "version": "1"}},
    })
    assert c_init == 200
    sid = h_init.get("Mcp-Session-Id")
    assert sid and all(0x21 <= ord(ch) <= 0x7E for ch in sid)
    assert json.loads(b_init)["result"]["protocolVersion"] == "2025-06-18"

    # Notification returns 202 Accepted with empty body.
    c_notif, _, b_notif = _mcp_post(
        url, tok_a, {"jsonrpc": "2.0", "method": "notifications/initialized"},
        extra_headers={"Mcp-Session-Id": sid, "MCP-Protocol-Version": "2025-06-18"},
    )
    assert c_notif == 202 and b_notif == b""

    # 2025-06-18 rejects JSON-RPC batch arrays, whereas 2025-03-26 supports them.
    c_batch_618, _, _ = _mcp_post(
        url, tok_a, [{"jsonrpc": "2.0", "id": 1, "method": "ping"}],
        extra_headers={"Mcp-Session-Id": sid, "MCP-Protocol-Version": "2025-06-18"},
    )
    assert c_batch_618 == 400

    c_batch_326, _, b_batch_326 = _mcp_post(
        url, tok_a, [
            {"jsonrpc": "2.0", "method": "notifications/initialized"},
            {"jsonrpc": "2.0", "id": 7, "method": "ping"},
        ],
        extra_headers={"MCP-Protocol-Version": "2025-03-26"},
    )
    assert c_batch_326 == 200
    parsed_batch = json.loads(b_batch_326)
    assert isinstance(parsed_batch, list) and len(parsed_batch) == 1 and parsed_batch[0]["id"] == 7

    # GET /mcp returns 405 Method Not Allowed per spec.
    c_get, h_get, _ = _http_call(f"{url}/mcp", headers={"Authorization": f"Bearer {tok_a}", "Mcp-Session-Id": sid})
    assert c_get == 405 and "POST" in (h_get.get("Allow") or "")

    # Device B cannot hijack or delete Device A's Mcp-Session-Id.
    c_hijack, _, _ = _mcp_post(url, tok_b, {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
                               extra_headers={"Mcp-Session-Id": sid})
    assert c_hijack == 403
    c_del_hijack, _, _ = _http_call(f"{url}/mcp", method="DELETE",
                                    headers={"Authorization": f"Bearer {tok_b}", "Mcp-Session-Id": sid})
    assert c_del_hijack == 403

    # Device A terminates session via DELETE /mcp; next call with sid returns 404 Not Found.
    c_del, _, _ = _http_call(f"{url}/mcp", method="DELETE",
                             headers={"Authorization": f"Bearer {tok_a}", "Mcp-Session-Id": sid})
    assert c_del == 200
    c_after_del, _, _ = _mcp_post(url, tok_a, {"jsonrpc": "2.0", "id": 3, "method": "ping"},
                                  extra_headers={"Mcp-Session-Id": sid})
    assert c_after_del == 404

    # hub.json validation fails closed on bad mcp config.
    bad_dir = tmp_path / "bad-hub"
    init_hub(bad_dir, host="127.0.0.1", port=0, apply=True)
    cfg = json.loads((bad_dir / "hub.json").read_text(encoding="utf-8"))
    cfg["mcp"] = {"unknown_option": True}
    (bad_dir / "hub.json").write_text(json.dumps(cfg), encoding="utf-8")
    with pytest.raises(ValueError, match="unknown key"):
        make_hub_server(bad_dir, allow_http=True)


# ---------------------------------------------------------------------------
# 3. End-to-End Gate: Remote MCP client <-> HubServer <-> Peer Worker Daemon
# ---------------------------------------------------------------------------

def test_stage5_end_to_end_remote_mcp_with_live_worker_daemon(live_hub, tmp_path):
    store = live_hub["store"]
    url = live_hub["url"]
    clk = live_hub["clock"]

    desktop_tok = store.auth.add_device("desktop", tier="peer")["token"]
    gpu_tok = store.auth.add_device("cthgpu", tier="owner")["token"]
    bot_tok = store.auth.add_device("duet", tier="bot", allow_targets=["cthgpu/@worker"])["token"]
    ro_tok = store.auth.add_device("viewer", tier="readonly")["token"]

    gpu_bus, gpu_relay = _make_peer_bus(tmp_path, "cthgpu", url, gpu_tok, clk)
    gpu_wakes: list[tuple[str, str]] = []
    try:
        gpu_bus.add_node("worker", "codex", "00000000-0000-4000-8000-000000000101",
                         "worker", None, cwd=str(tmp_path))
        sync.publish_local_presence(gpu_bus, gpu_relay)

        # 1. Remote MCP client lists tools and calls bus_list -> discovers cthgpu/@worker.
        _, h_init, _ = _mcp_post(url, desktop_tok, {
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": {"protocolVersion": "2025-06-18"},
        })
        sid = h_init["Mcp-Session-Id"]
        hdrs = {"Mcp-Session-Id": sid, "MCP-Protocol-Version": "2025-06-18"}

        _, _, b_tools = _mcp_post(url, desktop_tok, {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
                                  extra_headers=hdrs)
        tool_names = {t["name"] for t in json.loads(b_tools)["result"]["tools"]}
        assert {"bus_whoami", "bus_list", "bus_send", "bus_inbox", "bus_ack",
                "task_create", "task_get", "task_list", "task_claim", "task_update", "task_cancel"} <= tool_names

        _, _, b_list = _mcp_post(url, desktop_tok, {
            "jsonrpc": "2.0", "id": 3, "method": "tools/call",
            "params": {"name": "bus_list", "arguments": {"me": "@desk"}},
        }, extra_headers=hdrs)
        listed = json.loads(json.loads(b_list)["result"]["content"][0]["text"])
        assert any(s["full_address"] == "cthgpu/@worker" for s in listed["remote_sessions"])

        # Bare "@worker" gives an actionable hint naming "cthgpu/@worker".
        _, _, b_hint = _mcp_post(url, desktop_tok, {
            "jsonrpc": "2.0", "id": 4, "method": "tools/call",
            "params": {"name": "task_create", "arguments": {"me": "@desk", "to": "@worker", "title": "Check"}},
        }, extra_headers=hdrs)
        res_hint = json.loads(b_hint)["result"]
        assert res_hint["isError"] is True and "cthgpu/@worker" in res_hint["content"][0]["text"]

        # 2. Bot device cannot create tasks for expose='all' worker, and peer cannot spoof me="user:admin".
        _, _, b_bot_deny = _mcp_post(url, bot_tok, {
            "jsonrpc": "2.0", "id": 5, "method": "tools/call",
            "params": {"name": "task_create", "arguments": {"to": "cthgpu/@worker", "title": "Bot task"}},
        })
        assert json.loads(b_bot_deny)["result"]["isError"] is True
        assert "expose='bot'" in json.loads(b_bot_deny)["result"]["content"][0]["text"]

        _, _, b_spoof = _mcp_post(url, desktop_tok, {
            "jsonrpc": "2.0", "id": 6, "method": "tools/call",
            "params": {"name": "bus_whoami", "arguments": {"me": "user:admin"}},
        }, extra_headers=hdrs)
        assert json.loads(b_spoof)["result"]["isError"] is True

        # Readonly device cannot call task_create or bus_send.
        _, _, b_ro_deny = _mcp_post(url, ro_tok, {
            "jsonrpc": "2.0", "id": 7, "method": "tools/call",
            "params": {"name": "task_create", "arguments": {"to": "cthgpu/@worker", "title": "Nope"}},
        })
        assert json.loads(b_ro_deny)["result"]["isError"] is True

        # 3. Remote MCP client creates authoritative task hub/1 for cthgpu/@worker.
        _, _, b_create = _mcp_post(url, desktop_tok, {
            "jsonrpc": "2.0", "id": 8, "method": "tools/call",
            "params": {
                "name": "task_create",
                "arguments": {
                    "me": "@desk",
                    "to": "cthgpu/@worker",
                    "title": "Run Stage 5 verification",
                    "body": "Execute test suite and return full report.",
                },
            },
        }, extra_headers=hdrs)
        created = json.loads(json.loads(b_create)["result"]["content"][0]["text"])
        gid = created["id"]
        assert gid == "hub/1" and created["creator"] == "desktop/@desk" and created["assignee"] == "cthgpu/@worker"

        # 4. cthgpu sync daemon pulls hub/1, wakes @worker, claims, completes with a >4 KB report, and syncs back.
        daemon.run_once(
            gpu_bus, gpu_relay,
            deliver=lambda to, body, frm: gpu_wakes.append((to, body)) or "ok",
            allow_devices={"hub", "desktop"},
        )
        assert any("New task hub/1" in body for _, body in gpu_wakes)

        claimed = ops.claim_task(gpu_bus, "@worker", gid)
        assert claimed["body"] == "Execute test suite and return full report."
        long_report = "STAGE5_HEADER\n" + ("line-of-report-data\n" * 260) + "STAGE5_FOOTER"
        ops.update_task(gpu_bus, "@worker", gid, "done", note="682 passed", report=long_report)
        daemon.run_once(
            gpu_bus, gpu_relay,
            deliver=lambda to, body, frm: gpu_wakes.append((to, body)) or "ok",
            allow_devices={"hub", "desktop"},
        )

        # 5. Remote MCP client checks bus_inbox (sees completion notice) and reads paginated report via task_get.
        _, _, b_inb = _mcp_post(url, desktop_tok, {
            "jsonrpc": "2.0", "id": 9, "method": "tools/call",
            "params": {"name": "bus_inbox", "arguments": {"me": "@desk", "ack": False}},
        }, extra_headers=hdrs)
        inb = json.loads(json.loads(b_inb)["result"]["content"][0]["text"])
        assert inb["count"] == 1 and "task hub/1 done: 682 passed" in inb["messages"][0]["body"]

        _, _, b_get1 = _mcp_post(url, desktop_tok, {
            "jsonrpc": "2.0", "id": 10, "method": "tools/call",
            "params": {"name": "task_get", "arguments": {"me": "@desk", "task_id": gid, "max_report_chars": 2000}},
        }, extra_headers=hdrs)
        got1 = json.loads(json.loads(b_get1)["result"]["content"][0]["text"])
        assert got1["state"] == "done" and got1["note"] == "682 passed"
        assert "report_path" not in got1
        assert got1["report"].startswith("STAGE5_HEADER\n")
        assert got1["report_has_more"] is True

        # Fetch remaining report pages and verify exact reconstruction.
        chunks = [got1["report"]]
        offset = got1["next_report_offset"]
        while offset is not None:
            _, _, b_page = _mcp_post(url, desktop_tok, {
                "jsonrpc": "2.0", "id": 11, "method": "tools/call",
                "params": {
                    "name": "task_get",
                    "arguments": {"me": "@desk", "task_id": gid, "report_offset": offset, "max_report_chars": 2000},
                },
            }, extra_headers=hdrs)
            g_page = json.loads(json.loads(b_page)["result"]["content"][0]["text"])
            chunks.append(g_page["report"])
            offset = g_page.get("next_report_offset") if g_page["report_has_more"] else None
        assert "".join(chunks) == long_report

        # Creator's task_get automatically acknowledged the completion report notice in bus_inbox!
        _, _, b_inb2 = _mcp_post(url, desktop_tok, {
            "jsonrpc": "2.0", "id": 12, "method": "tools/call",
            "params": {"name": "bus_inbox", "arguments": {"me": "@desk"}},
        }, extra_headers=hdrs)
        assert json.loads(json.loads(b_inb2)["result"]["content"][0]["text"])["count"] == 0

        # 6. Direct bus_send from cthgpu/@worker -> desktop/@desk and from desktop/@desk -> cthgpu/@worker.
        ops.send_message(gpu_bus, "@worker", "desktop/@desk", "Ping from GPU worker")
        daemon.run_once(gpu_bus, gpu_relay, allow_devices={"hub", "desktop"})

        _, _, b_inb3 = _mcp_post(url, desktop_tok, {
            "jsonrpc": "2.0", "id": 13, "method": "tools/call",
            "params": {"name": "bus_inbox", "arguments": {"me": "@desk", "ack": True}},
        }, extra_headers=hdrs)
        inb3 = json.loads(json.loads(b_inb3)["result"]["content"][0]["text"])
        assert inb3["count"] == 1 and "Ping from GPU worker" in inb3["messages"][0]["body"]

        _, _, b_send = _mcp_post(url, desktop_tok, {
            "jsonrpc": "2.0", "id": 14, "method": "tools/call",
            "params": {"name": "bus_send", "arguments": {"me": "@desk", "to": "cthgpu/@worker", "text": "Reply from Remote MCP"}},
        }, extra_headers=hdrs)
        assert not json.loads(b_send)["result"]["isError"]

        daemon.run_once(
            gpu_bus, gpu_relay,
            deliver=lambda to, body, frm: gpu_wakes.append((to, body)) or "ok",
            allow_devices={"hub", "desktop"},
        )
        worker_msgs = ops.inbox(gpu_bus, "@worker", ack=True)
        assert any("Reply from Remote MCP" in m["body"] for m in worker_msgs)
    finally:
        gpu_relay.close()
        gpu_bus.close()


# ---------------------------------------------------------------------------
# 4. Round-1 Dual-Review Security, Ack, and Protocol Regression Tests
# ---------------------------------------------------------------------------

def test_stage5_mirror_bare_actors_revocation_report_acl_and_ack_invariants(live_hub, tmp_path):
    from agent_bus.envelope import make_envelope

    store = live_hub["store"]
    url = live_hub["url"]
    port = live_hub["port"]

    lap_tok = store.auth.add_device("laptop", tier="owner")["token"]
    gpu_tok = store.auth.add_device("cthgpu", tier="owner")["token"]
    peer_tok = store.auth.add_device("peerdev", tier="peer")["token"]
    ro_tok = store.auth.add_device("phone", tier="readonly")["token"]
    bot_tok = store.auth.add_device("botdev", tier="bot", allow_targets=["cthgpu/@worker"])["token"]

    # Publish presence including a malformed open_tasks="n/a" value and an expose='local' bare @priv node on laptop.
    store.publish_presence("laptop", {
        "sessions": [
            {"address": "@priv", "kind": "claude", "role": "worker", "expose": "local", "open_tasks": "n/a"},
            {"address": "@lead", "kind": "agy", "role": "orchestrator", "expose": "all", "open_tasks": -5},
        ],
        "node_exposures": {
            "@priv": {"role": "worker", "lead": None, "expose": "local"},
            "@lead": {"role": "orchestrator", "lead": None, "expose": "all"},
        },
    })
    store.publish_presence("cthgpu", {
        "sessions": [{"address": "@worker", "kind": "codex", "role": "worker", "expose": "all", "open_tasks": "bad"}],
    })

    # Sync a bare-actor mirror task `laptop/7` assigned to `@priv` (`expose='local'`) onto Hub's board!
    store.push("laptop", make_envelope(
        kind="task_sync",
        from_device="laptop",
        to_device="hub",
        sender="laptop/bus",
        recipient="hub/bus",
        task="laptop/7",
        payload={
            "global_id": "laptop/7",
            "authority": "laptop",
            "version": 1,
            "title": "Private laptop prerequisite",
            "body": "TOP_SECRET_MIRROR_BODY",
            "creator": "@lead",
            "assignee": "@priv",
            "owner": None,
            "state": "queued",
            "note": "",
            "after": [],
        },
    ))

    # Create a public hub task `hub/1` that depends on `laptop/7` (`after=["laptop/7"]`).
    _, _, b_pub = _mcp_post(url, lap_tok, {
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": {
            "name": "task_create",
            "arguments": {
                "me": "@lead",
                "to": "cthgpu/@worker",
                "title": "Public downstream task",
                "body": "CONFIDENTIAL_TASK_BODY",
                "after": ["laptop/7"],
            },
        },
    })
    pub_created = json.loads(json.loads(b_pub)["result"]["content"][0]["text"])
    pub_gid = pub_created["id"]
    assert pub_gid == "hub/2" and pub_created["after"] == ["laptop/7"]

    # Non-owner peer & readonly viewers MUST NOT see `laptop/7` via /api/status, task_list, task_get, task_claim, or task_update!
    _, _, raw_st_peer = _http_call(f"{url}/api/status", headers={"Authorization": f"Bearer {peer_tok}"})
    st_peer = json.loads(raw_st_peer)
    assert [t["id"] for t in st_peer["tasks"]["open"]] == [pub_gid]
    assert st_peer["tasks"]["open"][0]["after"] == ["laptop/7"]

    for tool_name, extra in (
        ("task_get", {}),
        ("task_claim", {}),
        ("task_update", {"state": "running", "note": "probe"}),
    ):
        _, _, b_probe = _mcp_post(url, peer_tok, {
            "jsonrpc": "2.0", "id": 2, "method": "tools/call",
            "params": {"name": tool_name, "arguments": {"task_id": "laptop/7", **extra}},
        })
        res_p = json.loads(b_probe)["result"]
        assert res_p["isError"] is True
        assert "no task laptop/7" in res_p["content"][0]["text"]
        assert "TOP_SECRET_MIRROR_BODY" not in res_p["content"][0]["text"]

    # Finish `laptop/7` on laptop so `pub_gid` can be claimed, then complete `pub_gid` with a >300 KiB report via /mcp!
    store.push("laptop", make_envelope(
        kind="task_sync",
        from_device="laptop",
        to_device="hub",
        sender="laptop/bus",
        recipient="hub/bus",
        task="laptop/7",
        payload={
            "global_id": "laptop/7",
            "authority": "laptop",
            "version": 2,
            "title": "Private laptop prerequisite",
            "body": "TOP_SECRET_MIRROR_BODY",
            "creator": "@lead",
            "assignee": "@priv",
            "owner": "@priv",
            "state": "done",
            "note": "prereq done",
            "after": [],
        },
    ))

    # Send a passive FYI (wake=False) to cthgpu/@worker on pub_gid; task_claim & task_update must NOT ack passive FYIs!
    _mcp_post(url, lap_tok, {
        "jsonrpc": "2.0", "id": 3, "method": "tools/call",
        "params": {
            "name": "bus_send",
            "arguments": {"me": "@lead", "to": "cthgpu/@worker", "task_id": pub_gid, "wake": False, "text": "PASSIVE_FYI"},
        },
    })

    # Rejected claim by wrong worker does NOT consume cthgpu/@worker's task wake!
    _, _, b_bad_claim = _mcp_post(url, gpu_tok, {
        "jsonrpc": "2.0", "id": 4, "method": "tools/call",
        "params": {"name": "task_claim", "arguments": {"me": "@other", "task_id": pub_gid}},
    })
    assert json.loads(b_bad_claim)["result"]["isError"] is True

    # Valid claim + 320 KiB report via POST /mcp (exceeding old 256 KiB MAX_JSON_BODY!).
    _, _, b_claim = _mcp_post(url, gpu_tok, {
        "jsonrpc": "2.0", "id": 5, "method": "tools/call",
        "params": {"name": "task_claim", "arguments": {"me": "@worker", "task_id": pub_gid}},
    })
    assert not json.loads(b_claim)["result"]["isError"]

    big_report = "BIG_REPORT_START\n" + ("R" * (320 * 1024)) + "\nBIG_REPORT_END"
    _, _, b_upd = _mcp_post(url, gpu_tok, {
        "jsonrpc": "2.0", "id": 6, "method": "tools/call",
        "params": {
            "name": "task_update",
            "arguments": {"me": "@worker", "task_id": pub_gid, "state": "done", "note": "big ok", "report": big_report},
        },
    })
    assert not json.loads(b_upd)["result"]["isError"]

    # Passive FYI is STILL unread in cthgpu/@worker's inbox!
    _, _, b_w_inb = _mcp_post(url, gpu_tok, {
        "jsonrpc": "2.0", "id": 7, "method": "tools/call",
        "params": {"name": "bus_inbox", "arguments": {"me": "@worker", "ack": False}},
    })
    w_msgs = json.loads(json.loads(b_w_inb)["result"]["content"][0]["text"])["messages"]
    assert any("PASSIVE_FYI" in m["body"] for m in w_msgs)

    # Unrelated peer / readonly can view pub_gid status, but CANNOT read its report or body!
    for viewer_t in (peer_tok, ro_tok):
        _, _, b_tg = _mcp_post(url, viewer_t, {
            "jsonrpc": "2.0", "id": 8, "method": "tools/call",
            "params": {"name": "task_get", "arguments": {"task_id": pub_gid, "include_body": True}},
        })
        tg = json.loads(json.loads(b_tg)["result"]["content"][0]["text"])
        assert tg["state"] == "done" and tg["has_report"] is True and tg["after"] == ["laptop/7"]
        assert tg["report"] is None and "body" not in tg and tg["body_chars"] == len("CONFIDENTIAL_TASK_BODY")

    # Owner with explicit include_body=False gets body_chars (not body) even on a reportless task.
    _, _, b_t2 = _mcp_post(url, lap_tok, {
        "jsonrpc": "2.0", "id": 9, "method": "tools/call",
        "params": {"name": "task_create", "arguments": {"me": "@lead", "to": "cthgpu/@worker", "title": "T2", "body": "BODY2"}},
    })
    t2_gid = json.loads(json.loads(b_t2)["result"]["content"][0]["text"])["id"]
    _, _, b_t2_get = _mcp_post(url, lap_tok, {
        "jsonrpc": "2.0", "id": 10, "method": "tools/call",
        "params": {"name": "task_get", "arguments": {"me": "@lead", "task_id": t2_gid, "include_body": False}},
    })
    t2_got = json.loads(json.loads(b_t2_get)["result"]["content"][0]["text"])
    assert "body" not in t2_got and t2_got["body_chars"] == 5

    # Complete T2 so laptop/@lead has 2 completion notices (hub/1 and hub/2); task_list(mine=True, limit=1) acks ONLY 1!
    _mcp_post(url, gpu_tok, {
        "jsonrpc": "2.0", "id": 11, "method": "tools/call",
        "params": {"name": "task_claim", "arguments": {"me": "@worker", "task_id": t2_gid}},
    })
    _mcp_post(url, gpu_tok, {
        "jsonrpc": "2.0", "id": 12, "method": "tools/call",
        "params": {"name": "task_update", "arguments": {"me": "@worker", "task_id": t2_gid, "state": "done", "note": "t2 ok"}},
    })
    # offset=0, limit=1 returns row 1 (laptop/7), so NEITHER hub/2 nor hub/3 notice is acked (count == 2);
    # offset=1, limit=1 returns row 2 (hub/2), acking ONLY hub/2's notice and leaving hub/3 unread (count == 1)!
    _, _, b_tl0 = _mcp_post(url, lap_tok, {
        "jsonrpc": "2.0", "id": 13, "method": "tools/call",
        "params": {"name": "task_list", "arguments": {"me": "@lead", "mine": True, "limit": 1, "offset": 0}},
    })
    tl0 = json.loads(json.loads(b_tl0)["result"]["content"][0]["text"])
    assert tl0["count"] == 1 and tl0["tasks"][0]["id"] == "laptop/7" and tl0["has_more"] is True
    _, _, b_lead_inb0 = _mcp_post(url, lap_tok, {
        "jsonrpc": "2.0", "id": 14, "method": "tools/call",
        "params": {"name": "bus_inbox", "arguments": {"me": "@lead", "ack": False}},
    })
    assert json.loads(json.loads(b_lead_inb0)["result"]["content"][0]["text"])["count"] == 2

    _, _, b_tl1 = _mcp_post(url, lap_tok, {
        "jsonrpc": "2.0", "id": 141, "method": "tools/call",
        "params": {"name": "task_list", "arguments": {"me": "@lead", "mine": True, "limit": 1, "offset": 1}},
    })
    tl1 = json.loads(json.loads(b_tl1)["result"]["content"][0]["text"])
    assert tl1["count"] == 1 and tl1["tasks"][0]["id"] == pub_gid
    _, _, b_lead_inb = _mcp_post(url, lap_tok, {
        "jsonrpc": "2.0", "id": 142, "method": "tools/call",
        "params": {"name": "bus_inbox", "arguments": {"me": "@lead", "ack": False}},
    })
    assert json.loads(json.loads(b_lead_inb)["result"]["content"][0]["text"])["count"] == 1

    # Daemon control envelopes (file rejection ack to `<dev>/bus`, lead_update) stay invisible to bus_inbox(all=True, ack=True)!
    ctrl_ack = make_envelope(
        kind="ack", from_device="cthgpu", to_device="laptop",
        sender="cthgpu/bus", recipient="laptop/bus",
        payload={"ok": False, "file": "f123", "error": "refused"},
    )
    store.push("cthgpu", ctrl_ack)
    _, _, b_all_inb = _mcp_post(url, lap_tok, {
        "jsonrpc": "2.0", "id": 15, "method": "tools/call",
        "params": {"name": "bus_inbox", "arguments": {"all": True, "ack": True}},
    })
    all_msgs = json.loads(json.loads(b_all_inb)["result"]["content"][0]["text"])["messages"]
    assert all(m["id"] != ctrl_ack["id"] for m in all_msgs)
    pulled_envs, _ = store.pull("laptop")
    assert any(e["id"] == ctrl_ack["id"] for e in pulled_envs)

    # Boolean validation rejects string "false"; bot bus_send(wake=True) to expose='all' reports state="passive".
    _, _, b_bad_bool = _mcp_post(url, lap_tok, {
        "jsonrpc": "2.0", "id": 16, "method": "tools/call",
        "params": {"name": "bus_inbox", "arguments": {"ack": "false"}},
    })
    assert json.loads(b_bad_bool)["result"]["isError"] is True

    _, _, b_bot_msg = _mcp_post(url, bot_tok, {
        "jsonrpc": "2.0", "id": 17, "method": "tools/call",
        "params": {"name": "bus_send", "arguments": {"to": "cthgpu/@worker", "text": "hello", "wake": True}},
    })
    bot_sent = json.loads(json.loads(b_bot_msg)["result"]["content"][0]["text"])
    assert bot_sent["state"] == "passive"

    # Revoking `laptop` does NOT expose `laptop/7` (`expose='local'`) to `peer` or `readonly`!
    store.auth.revoke_device("laptop")
    store.cleanup()
    _, _, raw_after_rev = _http_call(f"{url}/api/status", headers={"Authorization": f"Bearer {ro_tok}"})
    st_after_rev = json.loads(raw_after_rev)
    all_vis_ids = {
        t["id"]
        for group in st_after_rev["tasks"].values()
        for t in group
    }
    assert "laptop/7" not in all_vis_ids

    # Malformed Host (`[::1`), Accept: text/event-stream-only, and Accept: application/json;q=0 are rejected cleanly.
    c_bad_host, _, _ = _mcp_post(url, gpu_tok, {"jsonrpc": "2.0", "id": 1, "method": "ping"},
                                 extra_headers={"Host": f"[::1:{port}"})
    assert c_bad_host == 403
    for bad_acc in ("text/event-stream", "application/json;q=0, */*;q=0.8", "application/*;q=0"):
        c_acc, _, _ = _mcp_post(url, gpu_tok, {"jsonrpc": "2.0", "id": 1, "method": "ping"},
                                extra_headers={"Accept": bad_acc})
        assert c_acc == 406

    # CORS preflight + allowed_origins + allowed_hosts work end-to-end when configured in hub.json.
    cors_dir = tmp_path / "cors-hub"
    init_hub(cors_dir, host="127.0.0.1", port=0, apply=True)
    cors_cfg = json.loads((cors_dir / "hub.json").read_text(encoding="utf-8"))
    cors_cfg["mcp"] = {
        "enabled": True,
        "allowed_origins": ["https://inspector.example"],
        "allowed_hosts": ["cthgpu.tailf518cf.ts.net"],
    }
    (cors_dir / "hub.json").write_text(json.dumps(cors_cfg), encoding="utf-8")
    cors_srv = make_hub_server(cors_dir, host="127.0.0.1", port=0, allow_http=True)
    cors_port = cors_srv.server_address[1]
    cors_th = threading.Thread(target=cors_srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
    cors_th.start()
    try:
        c_tok = cors_srv.store.auth.add_device("macbook", tier="owner")["token"]
        cors_url = f"http://127.0.0.1:{cors_port}"
        c_opt, h_opt, _ = _http_call(
            f"{cors_url}/mcp", method="OPTIONS",
            headers={"Origin": "https://inspector.example", "Host": f"cthgpu.tailf518cf.ts.net:{cors_port}"},
        )
        assert c_opt == 204
        assert h_opt.get("Access-Control-Allow-Origin") == "https://inspector.example"
        c_p, h_p, _ = _mcp_post(
            cors_url, c_tok, {"jsonrpc": "2.0", "id": 1, "method": "ping"},
            extra_headers={"Origin": "https://inspector.example", "Host": f"cthgpu.tailf518cf.ts.net:{cors_port}"},
        )
        assert c_p == 200 and h_p.get("Access-Control-Allow-Origin") == "https://inspector.example"
    finally:
        cors_srv.shutdown()
        cors_th.join(timeout=5.0)
        cors_srv.server_close()


def test_stage5_round2_regressions_mirror_int_deps_cors_401_and_wake_matching(live_hub, tmp_path):
    from agent_bus.envelope import make_envelope

    store = live_hub["store"]
    url = live_hub["url"]

    lap_tok = store.auth.add_device("laptop", tier="owner")["token"]
    gpu_tok = store.auth.add_device("cthgpu", tier="owner")["token"]
    seg_tok = store.auth.add_device("segdev", tier="segmented")["token"]

    store.publish_presence("laptop", {
        "sessions": [{"address": "@lead", "kind": "agy", "role": "orchestrator", "expose": "all"}],
    })
    store.publish_presence("cthgpu", {
        "sessions": [{"address": "@worker", "kind": "codex", "role": "worker", "expose": "all"}],
    })
    store.publish_presence("segdev", {
        "sessions": [{"address": "@segw", "kind": "claude", "role": "worker", "expose": "all"}],
    })

    # Create hub/1 first so row 1 on Hub's board is hub/1.
    _, _, b_h1 = _mcp_post(url, lap_tok, {
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": {"name": "task_create", "arguments": {"me": "@lead", "to": "cthgpu/@worker", "title": "Hub row 1"}},
    })
    assert json.loads(json.loads(b_h1)["result"]["content"][0]["text"])["id"] == "hub/1"

    # Now push mirror `laptop/8` with bare creator `@lead`, assignee `segdev/@segw`, and raw integer `after=[1]`:
    # `after=[1]` must resolve to `laptop/1` (NOT `hub/1`!), and `segdev` must see `laptop/@lead` in `bus_list`!
    store.push("laptop", make_envelope(
        kind="task_sync",
        from_device="laptop",
        to_device="hub",
        sender="laptop/bus",
        recipient="hub/bus",
        task="laptop/8",
        payload={
            "global_id": "laptop/8",
            "authority": "laptop",
            "version": 1,
            "title": "Laptop mirror with bare int dep",
            "body": "mirror body",
            "creator": "@lead",
            "assignee": "segdev/@segw",
            "owner": None,
            "state": "queued",
            "note": "",
            "after": [1],
        },
    ))

    _, _, b_tg = _mcp_post(url, seg_tok, {
        "jsonrpc": "2.0", "id": 2, "method": "tools/call",
        "params": {"name": "task_get", "arguments": {"me": "@segw", "task_id": "laptop/8"}},
    })
    got_mir = json.loads(json.loads(b_tg)["result"]["content"][0]["text"])
    assert got_mir["after"] == ["laptop/1"]

    _, _, b_seg_list = _mcp_post(url, seg_tok, {
        "jsonrpc": "2.0", "id": 3, "method": "tools/call",
        "params": {"name": "bus_list", "arguments": {"me": "@segw"}},
    })
    seg_listed = json.loads(json.loads(b_seg_list)["result"]["content"][0]["text"])
    assert any(s["full_address"] == "laptop/@lead" for s in seg_listed["remote_sessions"])

    # Ordinary chat starting with "New task ..." on hub/1 is NOT acked when cthgpu/@worker claims hub/1!
    _mcp_post(url, lap_tok, {
        "jsonrpc": "2.0", "id": 4, "method": "tools/call",
        "params": {
            "name": "bus_send",
            "arguments": {"me": "@lead", "to": "cthgpu/@worker", "task_id": "hub/1", "text": "New task requirements changed!"},
        },
    })
    _mcp_post(url, gpu_tok, {
        "jsonrpc": "2.0", "id": 5, "method": "tools/call",
        "params": {"name": "task_claim", "arguments": {"me": "@worker", "task_id": "hub/1"}},
    })
    _, _, b_w_inb = _mcp_post(url, gpu_tok, {
        "jsonrpc": "2.0", "id": 6, "method": "tools/call",
        "params": {"name": "bus_inbox", "arguments": {"me": "@worker", "ack": False}},
    })
    w_inb = json.loads(json.loads(b_w_inb)["result"]["content"][0]["text"])["messages"]
    assert any("New task requirements changed!" in m["body"] for m in w_inb)

    # Explicit JSON null for boolean arg (`wake: null`) is rejected, and 450 KiB UTF-8 non-ASCII report (>1.3 MiB ASCII JSON) succeeds!
    _, _, b_null_bool = _mcp_post(url, lap_tok, {
        "jsonrpc": "2.0", "id": 7, "method": "tools/call",
        "params": {"name": "bus_send", "arguments": {"to": "cthgpu/@worker", "text": "hi", "wake": None}},
    })
    assert json.loads(b_null_bool)["result"]["isError"] is True

    unicode_report = "繁體中文報告\n" + ("測試資料" * 35000)  # ~420 KiB UTF-8, >1.6 MiB with ensure_ascii=True
    _, _, b_uni = _mcp_post(url, gpu_tok, {
        "jsonrpc": "2.0", "id": 8, "method": "tools/call",
        "params": {
            "name": "task_update",
            "arguments": {"me": "@worker", "task_id": "hub/1", "state": "done", "note": "unicode ok", "report": unicode_report},
        },
    })
    assert not json.loads(b_uni)["result"]["isError"]

    # IPv6 `[::1]` in allowed_hosts + `tailscale serve` HTTPS Origin without allowed_origins + CORS header on 401!
    ts_dir = tmp_path / "ts-serve-hub"
    init_hub(ts_dir, host="127.0.0.1", port=0, apply=True)
    ts_cfg = json.loads((ts_dir / "hub.json").read_text(encoding="utf-8"))
    ts_cfg["mcp"] = {
        "enabled": True,
        "allowed_origins": ["https://inspector.example"],
        "allowed_hosts": ["[::1]", "cthgpu.tailf518cf.ts.net"],
    }
    (ts_dir / "hub.json").write_text(json.dumps(ts_cfg), encoding="utf-8")
    ts_srv = make_hub_server(ts_dir, host="127.0.0.1", port=0, allow_http=True)
    ts_port = ts_srv.server_address[1]
    ts_th = threading.Thread(target=ts_srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
    ts_th.start()
    try:
        ts_tok = ts_srv.store.auth.add_device("macbook", tier="owner")["token"]
        ts_url = f"http://127.0.0.1:{ts_port}"
        # Same-origin HTTPS via tailscale serve (`allowed_hosts`, NOT in `allowed_origins`) passes!
        c_ts, _, _ = _mcp_post(
            ts_url, ts_tok, {"jsonrpc": "2.0", "id": 1, "method": "ping"},
            extra_headers={"Host": "cthgpu.tailf518cf.ts.net:8795", "Origin": "https://cthgpu.tailf518cf.ts.net:8795"},
        )
        assert c_ts == 200
        # 401 auth failure for an approved `allowed_origins` entry preserves Access-Control-Allow-Origin!
        c_401, h_401, _ = _mcp_post(
            ts_url, "invalid-token", {"jsonrpc": "2.0", "id": 2, "method": "ping"},
            extra_headers={"Origin": "https://inspector.example"},
        )
        assert c_401 == 401 and h_401.get("Access-Control-Allow-Origin") == "https://inspector.example"
    finally:
        ts_srv.shutdown()
        ts_th.join(timeout=5.0)
        ts_srv.server_close()


def test_stage5_ui_preserves_scroll_position_and_valid_js(live_hub):
    import re
    import shutil
    import subprocess
    from agent_bus.hub.ui import render_status_html

    seed = {
        "ok": True,
        "hub_device": "hub",
        "viewer_device": "phone",
        "viewer_tier": "readonly",
        "generated_at": 1000,
        "counts": {"devices_online": 1, "devices_total": 1, "sessions": 1, "teams": 0, "tasks_open": 1, "tasks_blocked": 0, "tasks_orphaned": 0, "tasks_done_recent": 0},
        "teams": [],
        "devices": [{"device_id": "cthgpu", "tier": "owner", "online": True, "updated_at": 990, "sessions": []}],
        "tasks": {
            "attention": [],
            "open": [{"id": 1, "global_id": "hub/1", "state": "running", "title": "train", "owner": "cthgpu/@w1", "note": "step 1", "updated_at": 980}],
            "recent_closed": [],
        },
    }
    html = render_status_html(seed).decode("utf-8")
    assert "replaceChildren()" not in html
    assert "replaceChildren(frag)" in html
    assert "overflow-anchor: auto" in html

    scripts = re.findall(r"<script>(.*?)</script>", html, flags=re.S)
    assert len(scripts) == 1
    if not shutil.which("node"):
        pytest.skip("node not available")

    proc = subprocess.run(["node", "--check", "-"], input=scripts[0], text=True, capture_output=True)
    assert proc.returncode == 0, proc.stderr

    # Behavioral JS harness: proves unchanged data preserves DOM nodes, timestamps update in place,
    # multi-touch / scroll defer swaps until gesture end, and panel-anchored scroll restoration works!
    harness = r"""
const assert = require("assert");
const seedJson = __SEED_JSON__;
const uiCode = __UI_CODE__;

class FakeNode {
  constructor(tag, id = "") {
    this.tagName = tag.toUpperCase();
    this.id = id;
    this.className = "";
    this.textContent = "";
    this.dataset = {};
    this.style = {};
    this.hidden = false;
    this.children = [];
    this.attrs = {};
    this.scrollLeft = 0;
    this.scrollTop = 0;
    this._rect = { top: 0, bottom: 200, height: 200 };
    this.listeners = {};
  }
  append(...nodes) {
    for (const n of nodes) {
      if (n && n.tagName === "#FRAGMENT") this.children.push(...n.children);
      else this.children.push(n);
    }
  }
  replaceChildren(...nodes) {
    this.children = [];
    this.append(...nodes);
  }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  addEventListener(ev, fn) { (this.listeners[ev] ||= []).push(fn); }
  getBoundingClientRect() { return { ...this._rect }; }
}

const byId = {};
function reg(tag, id, cls = "", group = "") {
  const n = new FakeNode(tag, id);
  if (cls) n.className = cls;
  if (group) n.dataset.group = group;
  if (id) byId[id] = n;
  return n;
}
reg("h1", "hub-heading");
reg("div", "hub-meta");
reg("div", "error-banner", "banner").hidden = true;
reg("div", "kpi-grid", "kpi-grid");
const secAtt = reg("section", "sec-attention", "panel", "attention");
const secTeams = reg("section", "sec-teams", "panel", "teams");
const secDev = reg("section", "sec-devices", "panel", "devices");
const secOpen = reg("section", "sec-tasks", "panel", "tasks");
const secClosed = reg("section", "sec-closed", "panel", "tasks");
secAtt._rect = { top: 0, bottom: 0, height: 0 };
secTeams._rect = { top: -200, bottom: -50, height: 150 };
secDev._rect = { top: -40, bottom: 100, height: 140 };
secOpen._rect = { top: 120, bottom: 420, height: 300 };
secClosed._rect = { top: 440, bottom: 600, height: 160 };
const panels = [secAtt, secTeams, secDev, secOpen, secClosed];

reg("span", "count-attention", "badge");
reg("span", "count-teams", "badge");
reg("span", "count-devices", "badge");
reg("span", "count-open", "badge");
reg("span", "count-closed", "badge");
const wraps = [
  reg("div", "wrap-attention", "table-wrapper"),
  reg("div", "wrap-open", "table-wrapper"),
  reg("div", "wrap-closed", "table-wrapper"),
];
reg("div", "grid-teams", "card-grid");
reg("div", "grid-devices", "card-grid");
const refreshBtn = reg("button", "refresh-btn", "btn");
const initNode = reg("script", "initial-status");
initNode.textContent = JSON.stringify(seedJson);
const mainEl = new FakeNode("main");
mainEl._rect = { top: 60, bottom: 1460, height: 1400 };
const topbarEl = new FakeNode("header");
topbarEl._rect = { top: 0, bottom: 60, height: 60 };

function collectDataTs(root, out) {
  if (!root) return;
  if (root.dataset && root.dataset.ts !== undefined) out.push(root);
  for (const c of (root.children || [])) collectDataTs(c, out);
}

const docListeners = {};
const winListeners = {};
let pollFn = null;
let rafQueue = [];
let fetchPayload = null;
let selectionActive = false;

global.document = {
  hidden: false,
  getElementById: (id) => byId[id] || null,
  createElement: (tag) => new FakeNode(tag),
  createTextNode: (t) => ({ tagName: "#TEXT", textContent: String(t) }),
  createDocumentFragment: () => new FakeNode("#FRAGMENT"),
  querySelector: (sel) => (sel === "main" ? mainEl : sel === ".topbar" ? topbarEl : null),
  querySelectorAll: (sel) => {
    if (sel === ".filter-btn") return [];
    if (sel === "section.panel") return panels;
    if (sel === ".table-wrapper") return wraps;
    if (sel === "[data-ts]") {
      const out = [];
      for (const n of [...wraps, byId["grid-devices"]]) collectDataTs(n, out);
      return out;
    }
    return [];
  },
  addEventListener: (ev, fn) => { (docListeners[ev] ||= []).push(fn); },
};

const scrollCalls = [];
function shiftPanelRects(dy) {
  for (const p of panels) {
    p._rect = { top: p._rect.top - dy, bottom: p._rect.bottom - dy, height: p._rect.height };
  }
}
global.window = {
  scrollX: 0,
  scrollY: 0,
  scrollTo: (arg1, arg2) => {
    const x = typeof arg1 === "object" ? arg1.left : arg1;
    const y = typeof arg1 === "object" ? arg1.top : arg2;
    const dy = y - global.window.scrollY;
    global.window.scrollX = x;
    global.window.scrollY = y;
    shiftPanelRects(dy);
    scrollCalls.push([x, y]);
  },
  getSelection: () => selectionActive ? { type: "Range", toString: () => "train", containsNode: (n) => n === byId["hub-meta"] } : { type: "None", toString: () => "" },
  addEventListener: (ev, fn) => { (winListeners[ev] ||= []).push(fn); },
};
global.setInterval = (fn) => { pollFn = fn; return 1; };
global.requestAnimationFrame = (fn) => { rafQueue.push(fn); return rafQueue.length; };
global.cancelAnimationFrame = () => {};
global.fetch = async () => ({ ok: true, status: 200, json: async () => fetchPayload });

eval(uiCode);

(async () => {
  const settle = async () => { for (let i = 0; i < 8; i++) await Promise.resolve(); };
  const openTableBefore = byId["wrap-open"].children[0];
  const devCardBefore = byId["grid-devices"].children[0];
  assert(openTableBefore && devCardBefore, "initial render populated DOM");

  // 1. Poll with only timestamp updates (device + task updated_at + generated_at) keeps exact DOM nodes!
  fetchPayload = JSON.parse(JSON.stringify(seedJson));
  fetchPayload.generated_at = 1060;
  fetchPayload.devices[0].updated_at = 1045;
  fetchPayload.tasks.open[0].updated_at = 1000;
  pollFn();
  await settle();
  assert.strictEqual(byId["wrap-open"].children[0], openTableBefore, "open table DOM must not be rebuilt on timestamp-only update");
  assert.strictEqual(byId["grid-devices"].children[0], devCardBefore, "device card DOM must not be rebuilt on heartbeat update");
  const tsNodes = document.querySelectorAll("[data-ts]");
  assert(tsNodes.some((n) => n.textContent === "seen 15s ago"), "device relative time updated in place");
  assert(tsNodes.some((n) => n.textContent === "1m ago"), "task relative time updated in place");

  // 2. Multi-touch & scrolling defer structural DOM replacement until gesture finishes:
  for (const fn of (winListeners.touchstart || [])) fn({ touches: [{}, {}] });
  fetchPayload = JSON.parse(JSON.stringify(seedJson));
  fetchPayload.generated_at = 1070;
  fetchPayload.counts.tasks_blocked = 1;
  fetchPayload.tasks.attention = [{ id: 2, global_id: "hub/2", state: "blocked", title: "need input", owner: "cthgpu/@w1", note: "q?", updated_at: 1069 }];
  pollFn();
  await settle();
  assert.strictEqual(byId["count-attention"].textContent, "0", "structural update must defer while touching");

  // Lifting 1 of 2 fingers still defers:
  for (const fn of (winListeners.touchend || [])) fn({ touches: [{}] });
  assert.strictEqual(byId["count-attention"].textContent, "0", "must stay deferred while 1 finger remains");

  // Scroll at y=500 where secDev is anchor (top=-40, bottom=100 > topbarBottom=60);
  // simulate sec-attention unhiding (+180px shift downward of secDev) when final touch ends:
  window.scrollY = 500;
  const origReplace = byId["wrap-attention"].replaceChildren.bind(byId["wrap-attention"]);
  byId["wrap-attention"].replaceChildren = (...a) => {
    origReplace(...a);
    const firstChild = byId["wrap-attention"].children[0];
    const hasTasks = Boolean(firstChild && firstChild.tagName === "TABLE");
    if (hasTasks && secAtt._rect.height === 0) {
      secAtt._rect = { top: -180, bottom: 0, height: 180 };
      secDev._rect = { top: secDev._rect.top + 180, bottom: secDev._rect.bottom + 180, height: 140 };
    } else if (!hasTasks && secAtt._rect.height > 0) {
      secAtt._rect = { top: 0, bottom: 0, height: 0 };
      secDev._rect = { top: secDev._rect.top - 180, bottom: secDev._rect.bottom - 180, height: 140 };
    }
  };
  for (const fn of (winListeners.touchend || [])) fn({ touches: [] });
  assert.strictEqual(byId["count-attention"].textContent, "1", "deferred snapshot flushed when last finger lifted");
  assert.strictEqual(window.scrollY, 680, "anchor scroll preserved visual viewport (+180px for new attention panel above)");
  while (rafQueue.length) rafQueue.shift()();
  assert.strictEqual(window.scrollY, 680, "scrollY must stay 680 after rAF releases minBlockSize");
  assert.strictEqual(mainEl.style.minBlockSize, "", "minBlockSize released after rAF");

  // 3. Overlapping scroll targets (document + table-wrapper) stay deferred until BOTH finish;
  //    forced Refresh during scroll + active selection preserves force flag and header selection:
  selectionActive = true;
  const prevMeta = byId["hub-meta"].textContent;
  window.scrollY = 690;
  for (const fn of (docListeners.scroll || [])) fn({ target: document });
  for (const fn of (docListeners.scroll || [])) fn({ target: wraps[1] });
  fetchPayload = JSON.parse(JSON.stringify(seedJson));
  fetchPayload.generated_at = 1100;
  // Attention resolves (1 -> 0) while sec-attention was visible at top and secDev is surviving anchor below:
  secAtt._rect = { top: -100, bottom: 80, height: 180 };
  secDev._rect = { top: 90, bottom: 230, height: 140 };
  for (const fn of (refreshBtn.listeners.click || [])) fn();
  await settle();
  // Table wrapper finishes scrolling while document is still scrolling -> must remain deferred!
  for (const fn of (docListeners.scrollend || [])) fn({ target: wraps[1] });
  assert.strictEqual(byId["count-attention"].textContent, "1", "must stay deferred while document still scrolls");
  assert.strictEqual(byId["hub-meta"].textContent, prevMeta, "selected header node must not be overwritten");
  // Document finishes scrolling -> forced refresh flushes despite active selection, and surviving anchor secDev shifts -180px!
  for (const fn of (docListeners.scrollend || [])) fn({ target: document });
  assert.strictEqual(byId["count-attention"].textContent, "0", "forced refresh flushed after document scrollend");
  while (rafQueue.length) rafQueue.shift()();
  assert.strictEqual(window.scrollY, 510, "surviving secDev anchor restored scrollY to 510 (690-180) after sec-attention hid");
  console.log("UI_HARNESS_OK");
})().catch((e) => { console.error(e); process.exit(1); });
"""
    harness_js = harness.replace("__SEED_JSON__", json.dumps(seed)).replace("__UI_CODE__", json.dumps(scripts[0]))
    run_proc = subprocess.run(["node"], input=harness_js, encoding="utf-8", capture_output=True)
    assert run_proc.returncode == 0, run_proc.stderr
    assert "UI_HARNESS_OK" in run_proc.stdout


def test_hub_ui_interactive_actions_auth_csrf_and_tiers(tmp_path):
    """POST /api/ui/action enforces peer/owner tiers, X-Agent-Bus-UI, same-origin, and dispatches reply/message/cancel."""
    clk = Clock()
    hub_dir = tmp_path / "hub-act"
    init_hub(hub_dir, host="127.0.0.1", port=0, device_id="hub", apply=True)
    cfg = json.loads((hub_dir / "hub.json").read_text(encoding="utf-8"))
    cfg["mcp"] = {"allowed_origins": ["https://thirdparty.example"]}
    (hub_dir / "hub.json").write_text(json.dumps(cfg), encoding="utf-8")
    srv = make_hub_server(hub_dir, host="127.0.0.1", port=0, allow_http=True, now=clk)
    port = srv.server_address[1]
    base = f"http://127.0.0.1:{port}"
    # Also include hub's own origin in mcp.allowed_origins to prove same-origin UI actions still succeed!
    srv.remote_mcp.config["allowed_origins"].append(base)
    th = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
    th.start()
    store = srv.store
    tokens = {
        dev: store.auth.add_device(dev, tier=tier)["token"]
        for dev, tier in [("mac", "owner"), ("worker", "peer"), ("phone-ro", "readonly"), ("phone-peer", "peer")]
    }
    try:
        # Register worker presence (one public @w1, one unrelated team-only @secret) + blocked task.
        store.publish_presence("worker", {
            "device": "worker",
            "sessions": [
                {"address": "@w1", "kind": "claude", "role": "worker", "state": "live", "expose": "all"},
                {"address": "@secret", "kind": "claude", "role": "worker", "state": "live", "expose": "team", "lead": "worker/@boss"},
            ],
        })
        code, _, raw_create = _mcp_post(
            base, tokens["phone-peer"],
            {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
             "params": {"name": "task_create", "arguments": {"to": "worker/@w1", "title": "Fix bug", "me": "@ui"}}},
        )
        assert code == 200
        created = json.loads(json.loads(raw_create.decode("utf-8"))["result"]["content"][0]["text"])
        gid = created["global_id"]

        # Worker claims and marks task blocked.
        for call_id, t_name, t_args in [
            (2, "task_claim", {"task_id": gid, "me": "@w1"}),
            (3, "task_update", {"task_id": gid, "state": "blocked", "note": "Approve deploy?", "me": "@w1"}),
        ]:
            c, _, raw_r = _mcp_post(base, tokens["worker"],
                                    {"jsonrpc": "2.0", "id": call_id, "method": "tools/call",
                                     "params": {"name": t_name, "arguments": t_args}})
            assert c == 200 and not json.loads(raw_r.decode("utf-8"))["result"]["isError"]

        # 1) readonly snapshot reports can_act=False, can_reply=False, can_cancel=False, can_message=False.
        c_ro, _, b_ro = _http_call(f"{base}/api/status", headers={"Authorization": f"Bearer {tokens['phone-ro']}"})
        assert c_ro == 200
        snap_ro = json.loads(b_ro.decode("utf-8"))
        assert snap_ro["can_act"] is False
        assert snap_ro["tasks"]["attention"][0]["can_reply"] is False
        assert snap_ro["tasks"]["attention"][0]["can_cancel"] is False
        assert all(not s["can_message"] for d in snap_ro["devices"] for s in d["sessions"])

        # 2) peer snapshot reports can_act=True, can_reply=True, can_cancel=True (creator is phone-peer/@ui),
        #    and can_message=True for @w1 (expose='all') while False for unrelated @secret (expose='team').
        c_p, _, b_p = _http_call(f"{base}/api/status", headers={"Authorization": f"Bearer {tokens['phone-peer']}"})
        assert c_p == 200
        snap_p = json.loads(b_p.decode("utf-8"))
        assert snap_p["can_act"] is True
        assert snap_p["tasks"]["attention"][0]["can_reply"] is True
        assert snap_p["tasks"]["attention"][0]["can_cancel"] is True
        by_addr = {s["full_address"]: s for d in snap_p["devices"] for s in d["sessions"]}
        assert by_addr["worker/@w1"]["can_message"] is True
        if "worker/@secret" in by_addr:
            assert by_addr["worker/@secret"]["can_message"] is False

        def _act(token, payload, extra_hdrs=None, use_basic=False):
            auth = _basic_header("user", token) if use_basic else f"Bearer {token}"
            hdrs = {
                "Authorization": auth,
                "Content-Type": "application/json",
                "X-Agent-Bus-UI": "1",
            }
            if extra_hdrs:
                hdrs.update(extra_hdrs)
            return _http_call(
                f"{base}/api/ui/action",
                method="POST",
                headers=hdrs,
                body=json.dumps(payload).encode("utf-8"),
            )

        # 3) CSRF / header / tier rejections:
        c_nohdr, _, _ = _http_call(
            f"{base}/api/ui/action", method="POST",
            headers={"Authorization": f"Bearer {tokens['phone-peer']}", "Content-Type": "application/json"},
            body=b'{"action":"message","to":"worker/@w1","text":"hi"}',
        )
        assert c_nohdr == 403
        # Cross-origin Origin (even if in mcp.allowed_origins!) -> 403
        c_xorig, _, _ = _act(tokens["phone-peer"], {"action": "message", "to": "worker/@w1", "text": "hi"},
                             extra_hdrs={"Origin": "https://thirdparty.example"})
        assert c_xorig == 403
        # readonly token -> 403
        c_ro_act, _, _ = _act(tokens["phone-ro"], {"action": "reply", "task_id": gid, "text": "yes"})
        assert c_ro_act == 403
        # Wrong Content-Type -> 415
        c_ct, _, _ = _act(tokens["phone-peer"], {"action": "message", "to": "worker/@w1", "text": "hi"},
                          extra_hdrs={"Content-Type": "text/plain"})
        assert c_ct == 415

        # 4) Peer reply to blocked task via HTTP Basic auth + same-origin Origin succeeds and queues wake for worker/@w1!
        c_rep, _, b_rep = _act(
            tokens["phone-peer"],
            {"action": "reply", "task_id": gid, "to": "worker/@w1", "text": "Yes, go ahead"},
            extra_hdrs={"Origin": base},
            use_basic=True,
        )
        assert c_rep == 200, b_rep
        rep_out = json.loads(b_rep.decode("utf-8"))
        assert rep_out["ok"] is True and rep_out["result"]["to"] == "worker/@w1"
        assert rep_out["result"]["from"] == "phone-peer/@ui"
        assert rep_out["result"]["task"] == gid

        # 5) Peer message to live session succeeds.
        c_msg, _, b_msg = _act(tokens["phone-peer"], {"action": "message", "to": "worker/@w1", "text": "Ping"})
        assert c_msg == 200, b_msg
        assert json.loads(b_msg.decode("utf-8"))["result"]["to"] == "worker/@w1"

        # 6) Mismatched reply target rejected with 400.
        c_bad_to, _, _ = _act(tokens["phone-peer"], {"action": "reply", "task_id": gid, "to": "mac/@other", "text": "x"})
        assert c_bad_to == 400

        # 7) Peer cancel succeeds for task created by phone-peer/@ui.
        c_can, _, b_can = _act(tokens["phone-peer"], {"action": "cancel", "task_id": gid, "note": "no longer needed"})
        assert c_can == 200, b_can
        assert json.loads(b_can.decode("utf-8"))["result"]["state"] == "cancelled"
    finally:
        srv.shutdown()
        th.join(timeout=5.0)
        srv.server_close()


def test_hub_ui_interactive_dialog_js_harness():
    """Verify via Node that readonly hides action buttons, peer dialog submits IME-safely, and polling defers while open."""
    import re
    import shutil
    import subprocess
    from agent_bus.hub.ui import render_status_html

    if not shutil.which("node"):
        pytest.skip("node not installed")
    peer_seed = {
        "ok": True, "hub_device": "cthgpu", "viewer_device": "phone-peer", "viewer_tier": "peer",
        "can_act": True, "generated_at": 1000,
        "counts": {"devices_online": 1, "devices_total": 1, "sessions": 1, "teams": 0,
                   "tasks_open": 1, "tasks_blocked": 1, "tasks_orphaned": 0, "tasks_done_recent": 0},
        "devices": [{"device_id": "cthgpu", "online": True, "updated_at": 995, "session_count": 1,
                     "sessions": [{"address": "@w1", "full_address": "cthgpu/@w1", "kind": "claude",
                                   "role": "worker", "state": "live", "open_tasks": 1, "can_message": True}]}],
        "teams": [],
        "tasks": {
            "attention": [{"id": "hub/1", "global_id": "hub/1", "state": "blocked", "title": "Deploy?",
                           "owner": "cthgpu/@w1", "note": "Proceed?", "can_reply": True, "can_cancel": True, "updated_at": 990}],
            "open": [{"id": "hub/1", "global_id": "hub/1", "state": "blocked", "title": "Deploy?",
                      "owner": "cthgpu/@w1", "note": "Proceed?", "can_reply": True, "can_cancel": True, "updated_at": 990}],
            "recent_closed": [],
        },
    }
    html_text = render_status_html(peer_seed).decode("utf-8")
    scripts = re.findall(r"<script>(.*?)</script>", html_text, flags=re.S)
    assert len(scripts) == 1

    harness = r"""
const assert = require("assert");
const seedJson = __SEED_JSON__;
const uiCode = __UI_CODE__;

class FakeNode {
  constructor(tag, id = "") {
    this.tagName = tag.toUpperCase();
    this.id = id;
    this.className = "";
    this.textContent = "";
    this.value = "";
    this.placeholder = "";
    this.disabled = false;
    this.open = false;
    this.returnValue = "";
    this.dataset = {};
    this.style = {};
    this.hidden = false;
    this.children = [];
    this.attrs = {};
    this.scrollLeft = 0;
    this.scrollTop = 0;
    this._rect = { top: 0, bottom: 200, height: 200 };
    this.listeners = {};
  }
  append(...nodes) {
    for (const n of nodes) {
      if (n && n.tagName === "#FRAGMENT") this.children.push(...n.children);
      else this.children.push(n);
    }
  }
  replaceChildren(...nodes) { this.children = []; this.append(...nodes); }
  get childNodes() { return this.children; }
  setAttribute(k, v) { this.attrs[k] = String(v); if (k === "open") this.open = true; }
  removeAttribute(k) { delete this.attrs[k]; if (k === "open") this.open = false; }
  addEventListener(ev, fn) { (this.listeners[ev] ||= []).push(fn); }
  dispatchEvent(ev) { for (const fn of (this.listeners[ev.type] || [])) fn(ev); }
  focus() { this._focused = true; }
  showModal() { this.open = true; }
  close(rv = "") { this.open = false; this.returnValue = rv; this.dispatchEvent({ type: "close" }); }
  requestSubmit() { this.dispatchEvent({ type: "submit", preventDefault() {} }); }
  getBoundingClientRect() { return { ...this._rect }; }
}

const byId = {};
function reg(tag, id, cls = "", group = "") {
  const n = new FakeNode(tag, id);
  if (cls) n.className = cls;
  if (group) n.dataset.group = group;
  if (id) byId[id] = n;
  return n;
}
reg("h1", "hub-heading");
reg("div", "hub-meta");
reg("div", "error-banner", "banner").hidden = true;
reg("div", "status-notice", "banner ok").hidden = true;
reg("div", "kpi-grid", "kpi-grid");
const panels = [
  reg("section", "sec-attention", "panel", "attention"),
  reg("section", "sec-teams", "panel", "teams"),
  reg("section", "sec-devices", "panel", "devices"),
  reg("section", "sec-tasks", "panel", "tasks"),
  reg("section", "sec-closed", "panel", "tasks"),
];
for (const id of ["count-attention", "count-teams", "count-devices", "count-open", "count-closed"]) reg("span", id, "badge");
const wraps = [reg("div", "wrap-attention", "table-wrapper"), reg("div", "wrap-open", "table-wrapper"), reg("div", "wrap-closed", "table-wrapper")];
reg("div", "grid-teams", "card-grid");
reg("div", "grid-devices", "card-grid");
reg("button", "refresh-btn", "btn");
reg("dialog", "action-dialog");
reg("h1", "action-dialog-title");
reg("div", "action-dialog-desc");
reg("form", "action-form");
reg("div", "action-field-group");
reg("label", "action-text-label");
reg("textarea", "action-text");
reg("div", "action-dialog-error", "banner").hidden = true;
reg("button", "action-cancel-btn", "btn");
reg("button", "action-submit-btn", "btn btn-primary");
byId["initial-status"] = reg("script", "initial-status");
byId["initial-status"].textContent = JSON.stringify(seedJson);

function findNodes(root, pred, out = []) {
  if (!root) return out;
  if (pred(root)) out.push(root);
  for (const c of (root.children || [])) findNodes(c, pred, out);
  return out;
}

let pollFn = null;
const fetchCalls = [];
let nextStatus = JSON.parse(JSON.stringify(seedJson));

global.document = {
  hidden: false,
  getElementById: (id) => byId[id] || null,
  createElement: (tag) => new FakeNode(tag),
  createTextNode: (t) => ({ tagName: "#TEXT", textContent: String(t) }),
  createDocumentFragment: () => new FakeNode("#FRAGMENT"),
  querySelector: (sel) => (sel === "main" ? new FakeNode("main") : sel === ".topbar" ? new FakeNode("header") : null),
  querySelectorAll: (sel) => sel === "section.panel" ? panels : sel === ".table-wrapper" ? wraps : [],
  addEventListener: () => {},
};
global.window = { scrollX: 0, scrollY: 0, scrollTo: () => {}, getSelection: () => ({ type: "None", toString: () => "" }), addEventListener: () => {} };
global.setInterval = (fn) => { pollFn = fn; return 1; };
global.requestAnimationFrame = (fn) => { fn(); return 1; };
global.cancelAnimationFrame = () => {};
global.fetch = async (url, opts) => {
  fetchCalls.push({ url, opts });
  if (url === "/api/ui/action") {
    return { ok: true, status: 200, json: async () => ({ ok: true, action: "reply", result: { to: "cthgpu/@w1" } }) };
  }
  return { ok: true, status: 200, json: async () => nextStatus };
};

eval(uiCode);

(async () => {
  const settle = async () => { for (let i = 0; i < 8; i++) await Promise.resolve(); };
  const replyBtns = findNodes(byId["wrap-attention"], (n) => n.tagName === "BUTTON" && n.dataset.action === "reply");
  const msgBtns = findNodes(byId["grid-devices"], (n) => n.tagName === "BUTTON" && n.dataset.action === "message");
  assert.strictEqual(replyBtns.length, 1, "peer renders Reply button");
  assert.strictEqual(msgBtns.length, 1, "peer renders Msg button");

  // Open Reply dialog -> verify modal opens and polling defers while open!
  replyBtns[0].dispatchEvent({ type: "click" });
  assert.strictEqual(byId["action-dialog"].open, true, "dialog opened");
  nextStatus = JSON.parse(JSON.stringify(seedJson));
  nextStatus.counts.tasks_blocked = 0;
  nextStatus.tasks.attention = [];
  pollFn();
  await settle();
  assert.strictEqual(byId["count-attention"].textContent, "1", "polling deferred while dialog open");

  // IME-composing Ctrl+Enter must NOT submit!
  byId["action-text"].value = "核准";
  for (const fn of (byId["action-text"].listeners.keydown || [])) {
    fn({ key: "Enter", ctrlKey: true, isComposing: true, keyCode: 229, preventDefault() {} });
  }
  await settle();
  assert.strictEqual(fetchCalls.filter((c) => c.url === "/api/ui/action").length, 0, "IME composing must not submit");

  // Non-composing Ctrl+Enter submits POST /api/ui/action with X-Agent-Bus-UI: 1 and closes dialog!
  for (const fn of (byId["action-text"].listeners.keydown || [])) {
    fn({ key: "Enter", ctrlKey: true, isComposing: false, keyCode: 13, preventDefault() {} });
  }
  await settle();
  const actCalls = fetchCalls.filter((c) => c.url === "/api/ui/action");
  assert.strictEqual(actCalls.length, 1, "action submitted once");
  assert.strictEqual(actCalls[0].opts.headers["X-Agent-Bus-UI"], "1");
  assert.deepStrictEqual(JSON.parse(actCalls[0].opts.body), {
    action: "reply", task_id: "hub/1", to: "cthgpu/@w1", text: "核准",
  });
  assert.strictEqual(byId["action-dialog"].open, false, "dialog closed on success");
  assert.strictEqual(byId["action-dialog"].returnValue, "", "returnValue reset on close");
  assert.strictEqual(byId["status-notice"].hidden, false, "status notice displayed");

  // Readonly snapshot renders ZERO action buttons:
  nextStatus = JSON.parse(JSON.stringify(seedJson));
  nextStatus.can_act = false;
  nextStatus.viewer_tier = "readonly";
  nextStatus.devices[0].sessions[0].can_message = false;
  nextStatus.tasks.attention[0].can_reply = false;
  nextStatus.tasks.attention[0].can_cancel = false;
  nextStatus.tasks.open[0].can_reply = false;
  nextStatus.tasks.open[0].can_cancel = false;
  pollFn();
  await settle();
  assert.strictEqual(findNodes(byId["wrap-attention"], (n) => n.tagName === "BUTTON").length, 0, "readonly has zero task buttons");
  assert.strictEqual(findNodes(byId["grid-devices"], (n) => n.tagName === "BUTTON").length, 0, "readonly has zero device buttons");
  // Verify dialog event listeners were registered exactly once even after multiple renders!
  assert.strictEqual((byId["action-form"].listeners.submit || []).length, 1, "action-form has single submit listener");
  assert.strictEqual((byId["action-text"].listeners.keydown || []).length, 1, "action-text has single keydown listener");
  console.log("UI_DIALOG_HARNESS_OK");
})().catch((e) => { console.error(e); process.exit(1); });
"""
    harness_js = harness.replace("__SEED_JSON__", json.dumps(peer_seed)).replace("__UI_CODE__", json.dumps(scripts[0]))
    run_proc = subprocess.run(["node"], input=harness_js, encoding="utf-8", capture_output=True)
    assert run_proc.returncode == 0, run_proc.stderr
    assert "UI_DIALOG_HARNESS_OK" in run_proc.stdout





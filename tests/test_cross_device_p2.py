"""Cross-device Phase 2 tests (DESIGN.md 9.6, 9.7, 9.8 Phase 2):
- `bus remote init|status|disable` (5-question recommender, dry run, unsupported pathway rejection, absolute CA path, mode-600 token)
- Self-hosted HTTPS hub (`agent_bus/hub/`) security (refuses 0.0.0.0 & public IPv4, allows Tailscale CGNAT, SHA-256 tokens,
  revocation, spoofed from_device AND spoofed sender address, stalled TLS handshake isolation, automatic cleanup, presence expiry)
- Real loopback HTTPS end-to-end on 127.0.0.1 (hub as task authority while creator sleeps, 512 KB report blob, creator permissions,
  numeric task_id resolution, 16 KB multibyte UTF-8 task body, offline catch-up across hub restart, revoked token,
  TLS verification failure, allow_devices enforcement, clock skew + doctor checks, daemon lock renewal & disable stop & OS plans).
"""
import hashlib
import json
import os
import socket
import stat
import threading
import time
from pathlib import Path

import pytest

from agent_bus import cli, daemon, doctor, hub, ops, oslayer, remote, sync
from agent_bus.envelope import make_envelope
from agent_bus.mcp_server import Server
from agent_bus.relay.hub import HubRelay
from agent_bus.store import Bus, BusError, Settings


class FakeClock:
    def __init__(self, t: float = 1_700_000_000.0):
        self.t = t

    def __call__(self) -> float:
        return self.t

    def advance(self, dt: float) -> float:
        self.t += dt
        return self.t


class DeliveryRecorder:
    def __init__(self):
        self.sent: list[tuple[str, str]] = []

    def __call__(self, recipient, body, sender):
        self.sent.append((recipient, body))
        return "recorded"


def _start_hub(hub_dir: Path, port: int = 0, now=None, handshake_timeout: float = 15.0, cleanup_interval: float = 60.0):
    srv = hub.make_hub_server(
        hub_dir, host="127.0.0.1", port=port, now=now,
        handshake_timeout=handshake_timeout, cleanup_interval=cleanup_interval,
    )
    actual_port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
    t.start()
    return srv, t, actual_port


def _stop_hub(srv, t):
    srv.shutdown()
    t.join(timeout=5)
    srv.server_close()


def _make_bus(root: Path, device_id: str, url: str, token: str, cafile: Path,
              clock: FakeClock, allow_devices=None) -> tuple[Bus, HubRelay]:
    plan = remote.plan_init(
        root, pathway="hub", device_id=device_id, hub_url=url, token=token,
        cafile=str(cafile), allow_devices=allow_devices,
    )
    remote.apply_init(plan)
    b = Bus(root=root, settings=Settings.load(root), now=clock)
    relay, _ = daemon.relay_from_config(root)
    return b, relay


# ---------- 1. bus remote init|status|disable (DESIGN.md 9.6) ----------

def test_p2_recommend_pathway_branches():
    r1 = remote.recommend_pathway(always_on_host=True)
    assert r1["pathway"] == "hub" and r1["tier"] == "primary" and r1["encrypt"] is False

    r2 = remote.recommend_pathway(always_on_host=False, shared_folder=True, third_party_cloud=False)
    assert r2["pathway"] == "folder" and r2["tier"] == "primary" and r2["encrypt"] is False

    r3 = remote.recommend_pathway(always_on_host=False, shared_folder=True, third_party_cloud=True)
    assert r3["pathway"] == "folder" and r3["encrypt"] is True and r3["warnings"]

    r4 = remote.recommend_pathway(always_on_host=False, private_git=True)
    assert r4["pathway"] == "git" and r4["tier"] == "secondary" and r4["encrypt"] is True

    r5 = remote.recommend_pathway(always_on_host=False, claude_account=True)
    assert r5["pathway"] == "claude-rc" and r5["tier"] == "experimental" and len(r5["warnings"]) >= 2

    r6 = remote.recommend_pathway(always_on_host=False)
    assert r6["pathway"] is None


def test_p2_remote_init_dry_run_apply_and_disable(tmp_path, monkeypatch, capsys):
    root = tmp_path / "bus"
    # Default off
    st0 = remote.remote_status(root)
    assert st0["cross_device"] is False and st0["relay"] is None

    # Refuses device_id 'local', unimplemented pathways, and non-HTTPS URLs
    with pytest.raises(BusError, match="local"):
        remote.plan_init(root, pathway="hub", device_id="local", hub_url="https://127.0.0.1:8765")
    for unimpl in ("git", "claude-rc"):
        with pytest.raises(BusError, match="not implemented"):
            remote.plan_init(root, pathway=unimpl, device_id="laptop", folder_path="/tmp/x")
    with pytest.raises(BusError, match="http://"):
        remote.plan_init(root, pathway="hub", device_id="laptop", hub_url="http://127.0.0.1:8765")
    with pytest.raises(BusError, match="loopback"):
        remote.plan_init(root, pathway="hub", device_id="laptop", hub_url="http://example.com:8765", allow_http=True)

    # Dry run changes nothing
    capsys.readouterr()
    b_tmp = Bus(root=root)
    try:
        assert cli.run(["remote", "init", "--pathway", "hub", "--device", "laptop",
                        "--hub-url", "https://127.0.0.1:8765", "--token", "secret-token-value-123456"],
                       bus=b_tmp) == 0
    finally:
        b_tmp.close()
    dry = json.loads(capsys.readouterr().out)
    assert "dry_run" in dry and "_token" not in dry
    assert not (root / "config.json").exists()
    assert not (root / "relay.token").exists()

    # Relative cafile is resolved to an absolute path before saving
    monkeypatch.chdir(tmp_path)
    (tmp_path / "hub.crt").write_text("dummy-cert", encoding="utf-8")
    plan = remote.plan_init(root, pathway="hub", device_id="laptop",
                            hub_url="https://127.0.0.1:8765", token="secret-token-value-123456",
                            cafile="hub.crt")
    assert Path(plan["config"]["relay"]["cafile"]).is_absolute()
    assert plan["config"]["relay"]["cafile"] == str((tmp_path / "hub.crt").resolve())

    # Apply writes config.json (without token) and mode-600 relay.token
    res = remote.apply_init(plan)
    assert res["applied"] is True and "_token" not in res
    cfg_text = (root / "config.json").read_text(encoding="utf-8")
    assert "secret-token-value-123456" not in cfg_text
    tok_path = root / "relay.token"
    assert tok_path.read_text(encoding="utf-8").strip() == "secret-token-value-123456"
    if not oslayer.IS_WINDOWS:
        assert stat.S_IMODE(tok_path.stat().st_mode) == 0o600

    st1 = remote.remote_status(root)
    assert st1["cross_device"] is True and st1["device_id"] == "laptop" and st1["relay"]["pathway"] == "hub"

    # Disable dry run keeps enabled; --apply turns off cleanly
    assert "dry_run" in remote.disable_remote(root, apply=False)
    assert remote.remote_status(root)["cross_device"] is True
    remote.disable_remote(root, apply=True)
    st2 = remote.remote_status(root)
    assert st2["cross_device"] is False and st2["relay"] is None


# ---------- 2. Hub security, public IP rejection, sender binding, presence expiry, automatic cleanup ----------

def test_p2_hub_security_and_cleanup(tmp_path):
    hdir = tmp_path / "hub"
    # Refuses 0.0.0.0, ::, and public IPv4 without allow_public
    for bad_host in ("0.0.0.0", "::", "8.8.8.8", "1.1.1.1"):
        with pytest.raises(BusError, match="public|non-private"):
            hub.init_hub(hdir, host=bad_host, port=8765, apply=False)
    # Allows private RFC1918, loopback, and Tailscale CGNAT 100.64.0.0/10
    for ok_host in ("127.0.0.1", "10.0.0.5", "192.168.1.5", "100.64.10.2"):
        p = hub.init_hub(hdir, host=ok_host, port=8765, apply=False)
        assert p["config"]["host"] == ok_host
    # Allows public with allow_public + warning
    plan = hub.init_hub(hdir, host="0.0.0.0", port=8765, allow_public=True, apply=False)
    assert plan["warnings"] and "dry_run" in plan

    # Refuses plain http on non-loopback host
    with pytest.raises(BusError, match="loopback"):
        hub.make_hub_server(hdir, host="192.168.1.5", port=8765, allow_http=True)

    clk = FakeClock()
    store = hub.HubStore(hdir, now=clk, cleanup_interval=10.0, presence_ttl=60.0)
    try:
        # Hub's own reserved device_id cannot be registered as a client
        with pytest.raises(BusError, match="reserved"):
            store.auth.add_device("hub")

        reg = store.auth.add_device("laptop")
        tok = reg["token"]
        assert store.auth.verify(tok) == "laptop"
        # Raw DB contains SHA-256 hash only, never plaintext token
        row = store.db.execute("SELECT token_hash FROM hub_devices WHERE device_id='laptop'").fetchone()
        assert row["token_hash"] != tok and len(row["token_hash"]) == 64
        assert all("token" not in d for d in store.auth.list_devices())

        # Spoofed from_device rejected (even with a device-neutral user:cli sender)
        bad_dev_env = make_envelope(
            kind="message", from_device="other", to_device="server",
            sender="user:cli", recipient="server/@b", payload={"text": "spoof"}, ttl_sec=60,
        )
        with pytest.raises(BusError, match="authenticated device"):
            store.push("laptop", bad_dev_env)

        # Spoofed `from` sender address (mismatching authenticated device) rejected!
        bad_sender_env = make_envelope(
            kind="message", from_device="laptop", to_device="server",
            sender="other/@a", recipient="server/@b", payload={"text": "spoof-sender"}, ttl_sec=60,
        )
        with pytest.raises(BusError, match="sender"):
            store.push("laptop", bad_sender_env)

        # Fresh presence visible; stale presence expires; revoked device vanishes immediately
        store.publish_presence("laptop", {"pub_id": "p1", "sessions": [{"address": "@a"}]})
        assert "laptop" in store.list_presence()
        clk.advance(65)
        assert "laptop" not in store.list_presence()
        store.publish_presence("laptop", {"pub_id": "p2", "sessions": [{"address": "@a"}]})
        assert "laptop" in store.list_presence()
        assert store.auth.revoke_device("laptop") is True
        assert store.auth.verify(tok) is None
        assert "laptop" not in store.list_presence()

        # Automatic periodic cleanup via normal pull() removes expired envelopes & stale unreferenced blobs
        store.auth.add_device("laptop")
        good_env = make_envelope(
            kind="message", from_device="laptop", to_device="server",
            sender="laptop/@a", recipient="server/@b", payload={"text": "hi"}, ttl_sec=30,
        )
        store.push("laptop", good_env)
        blob_bytes = b"orphan-blob-data"
        sha = hashlib.sha256(blob_bytes).hexdigest()
        store.put_blob(sha, blob_bytes)
        clk.advance(4000)  # past ttl (30 s), cleanup_interval (10 s), and blob_grace (3600 s)
        envs, _ = store.pull("server")  # triggers maybe_cleanup() automatically!
        assert envs == []
        assert store.db.execute("SELECT COUNT(*) FROM hub_envelopes").fetchone()[0] == 0
        assert store.get_blob(sha) is None
    finally:
        store.close()


# ---------- 3. Real loopback HTTPS end-to-end: hub authority while creator sleeps, 512 KB blob, Unicode body ----------

def test_p2_loopback_https_hub_authority_sleeping_creator_and_512kb_blob(tmp_path, capsys):
    hdir = tmp_path / "hub"
    hub.init_hub(hdir, host="127.0.0.1", port=0, apply=True)
    store = hub.HubStore(hdir)
    tok_laptop = store.auth.add_device("laptop")["token"]
    tok_server = store.auth.add_device("server")["token"]
    store.close()

    srv, thread, port = _start_hub(hdir, port=0)
    url = f"https://127.0.0.1:{port}"
    ca = hdir / "hub.crt"
    clk = FakeClock(time.time())
    del_l, del_s = DeliveryRecorder(), DeliveryRecorder()
    bus_l = bus_s = None
    try:
        bus_l, rel_l = _make_bus(tmp_path / "laptop", "laptop", url, tok_laptop, ca, clk)
        bus_s, rel_s = _make_bus(tmp_path / "server", "server", url, tok_server, ca, clk)

        bus_l.add_node("lead", "claude", "sid-lead", "orchestrator", None, cwd="/work/app")
        bus_s.add_node("worker", "codex", "tid-worker", "worker", None, cwd="/srv/train")

        # 1. Laptop creates cross-device task in hub mode with a full 16,384-char multibyte Unicode body
        big_unicode_body = "測" * 16_384  # 49,152 UTF-8 bytes; tests MAX_JSON_BODY alignment
        created = ops.create_task(bus_l, "@lead", "server/@worker", "train model", body=big_unicode_body, deliver=del_l)
        assert created["authority"] == "hub" and created["queued"] is not None

        # 2. Laptop flushes task_create_req to hub, then LAPTOP GOES TO SLEEP (does NOT run again until step 5!)
        r_l1 = daemon.run_once(bus_l, rel_l, deliver=del_l, state_fn=lambda n: "live")
        assert r_l1["offline"] is False and r_l1["flushed"]["sent"] == 1

        # 3. While laptop is asleep, server pulls hub/1 + wake message, claims hub/1, and finishes with 512 KB report!
        r_s1 = daemon.run_once(bus_s, rel_s, deliver=del_s, state_fn=lambda n: "live")
        assert r_s1["offline"] is False
        assert any("@worker" == addr and "hub/1" in txt for addr, txt in del_s.sent)
        mirror_s = bus_s.task_by_global_id("hub/1")
        assert mirror_s is not None and mirror_s["authority"] == "hub" and mirror_s["body"] == big_unicode_body

        ops.claim_task(bus_s, "@worker", "hub/1")
        daemon.run_once(bus_s, rel_s, deliver=del_s, state_fn=lambda n: "live")
        # Server pulls authoritative claim confirmation directly from hub without laptop waking!
        daemon.run_once(bus_s, rel_s, deliver=del_s, state_fn=lambda n: "live")
        assert bus_s.task_by_global_id("hub/1")["state"] == "claimed"

        big_report = "LINE-0123456789\n" * 32_000  # 512,000 bytes
        ops.update_task(bus_s, "@worker", "hub/1", "done", note="trained ok", report=big_report)
        r_s2 = daemon.run_once(bus_s, rel_s, deliver=del_s, state_fn=lambda n: "live")
        assert r_s2["flushed"]["sent"] == 1

        # 4. Laptop wakes up later: pulls hub/1 final snapshot + 512 KB report blob + done notice + presence!
        r_l2 = daemon.run_once(bus_l, rel_l, deliver=del_l, state_fn=lambda n: "live")
        assert r_l2["offline"] is False
        t_done = bus_l.task_by_global_id("hub/1")
        assert t_done is not None and t_done["state"] == "done" and t_done["note"] == "trained ok"
        assert t_done["report_path"] and Path(t_done["report_path"]).read_text(encoding="utf-8") == big_report
        assert any("@lead" == addr and "trained ok" in txt for addr, txt in del_l.sent)

        # 5. Creator permissions work with local @lead alias (list --mine, read_task, numeric --task resolution)
        mine = ops.list_tasks(bus_l, "@lead", mine=True)
        assert any(t["global_id"] == "hub/1" for t in mine)
        got = ops.read_task(bus_l, "@lead", "hub/1")
        assert got["global_id"] == "hub/1"
        # Numeric local task id in ops.send_message resolves to global id `hub/1`
        sent_msg = ops.send_message(bus_l, "@lead", "server/@worker", "follow-up", task_id=t_done["id"])
        assert sent_msg["state"] == "queued"
        outbox_row = bus_l.outbox_row(sent_msg["id"])
        assert outbox_row["envelope"]["task"] == "hub/1"

        # 6. Creator can cancel an active hub task and a local-authority remote task with `@lead`
        ops.create_task(bus_l, "@lead", "server/@worker", "second task")
        daemon.run_once(bus_l, rel_l, deliver=del_l, state_fn=lambda n: "live")
        daemon.run_once(bus_l, rel_l, deliver=del_l, state_fn=lambda n: "live")
        assert bus_l.task_by_global_id("hub/2") is not None
        ops.cancel_task(bus_l, "@lead", "hub/2", note="no longer needed")
        daemon.run_once(bus_l, rel_l, deliver=del_l, state_fn=lambda n: "live")
        daemon.run_once(bus_l, rel_l, deliver=del_l, state_fn=lambda n: "live")
        assert bus_l.task_by_global_id("hub/2")["state"] == "cancelled"

        # Local-authority task created with qualified creator is also cancellable by `@lead`
        t_local_auth = sync.create_remote_task(bus_l, "@lead", "server/@worker", "local auth")
        cancelled_local = ops.cancel_task(bus_l, "@lead", t_local_auth["id"], note="stop")
        assert cancelled_local["state"] == "cancelled"

        # 7. Laptop sees server/@worker in remote_sessions via bus_list MCP & bus ls
        srv_mcp = Server(bus=bus_l, agent="claude", deliver=del_l)
        listed = srv_mcp.call("bus_list", {"me": "@lead"})
        assert any(r["device"] == "server" and r["address"] == "@worker" for r in listed["remote_sessions"])
        capsys.readouterr()
        assert cli.run(["ls"], bus=bus_l, deliver=del_l) == 0
        assert "server/@worker" in capsys.readouterr().out

        # 8. Stalled TCP client that never sends TLS ClientHello does NOT block another client!
        stalled = socket.create_connection(("127.0.0.1", port), timeout=5.0)
        try:
            health = rel_l.health()
            assert health["ok"] is True and health["clock_skew_s"] is not None
        finally:
            stalled.close()

        # 9. TLS verification fails without cafile (self-signed cert must not be blindly trusted)
        bad_relay = HubRelay(url=url, token=tok_laptop, cafile=None)
        with pytest.raises(BusError, match="TLS"):
            bad_relay.health()
    finally:
        if bus_l:
            bus_l.close()
        if bus_s:
            bus_s.close()
        _stop_hub(srv, thread)


def test_p2_offline_catchup_hub_restart_and_revoked_token(tmp_path):
    hdir = tmp_path / "hub"
    hub.init_hub(hdir, host="127.0.0.1", port=0, apply=True)
    store = hub.HubStore(hdir)
    tok_l = store.auth.add_device("laptop")["token"]
    tok_s = store.auth.add_device("server")["token"]
    store.close()

    srv, thread, port = _start_hub(hdir, port=0)
    url = f"https://127.0.0.1:{port}"
    ca = hdir / "hub.crt"
    clk = FakeClock(time.time())
    del_l, del_s = DeliveryRecorder(), DeliveryRecorder()
    bus_l, rel_l = _make_bus(tmp_path / "laptop", "laptop", url, tok_l, ca, clk)
    bus_s, rel_s = _make_bus(tmp_path / "server", "server", url, tok_s, ca, clk)
    try:
        bus_l.add_node("lead", "claude", "sid-l", "orchestrator", None)
        bus_s.add_node("worker", "codex", "tid-s", "worker", None)

        # Queue one envelope while hub is UP, then stop hub BEFORE server pulls it -> tests hub SQLite persistence!
        ops.send_message(bus_l, "@lead", "server/@worker", "before-restart")
        assert daemon.run_once(bus_l, rel_l, deliver=del_l, publish_presence=False)["flushed"]["sent"] == 1

        # Stop hub completely
        _stop_hub(srv, thread)
        srv = None

        # Laptop sends another message while hub is DOWN -> stays queued in outbox, no crash
        ops.send_message(bus_l, "@lead", "server/@worker", "during-outage")
        r_off = daemon.run_once(bus_l, rel_l, deliver=del_l, publish_presence=False)
        assert r_off["offline"] is True and r_off["flushed"]["failed"] == 1

        # Restart hub on SAME dir and SAME port
        srv, thread, _ = _start_hub(hdir, port=port)

        # Advance laptop clock past retry window so outbox flushes
        clk.advance(bus_l.settings.outbox_retry_after + 5)
        r_back = daemon.run_once(bus_l, rel_l, deliver=del_l, publish_presence=False)
        assert r_back["offline"] is False and r_back["flushed"]["sent"] == 1

        # Server pulls BOTH envelopes: the pre-restart one persisted in hub.db AND the post-restart catch-up one!
        r_s = daemon.run_once(bus_s, rel_s, deliver=del_s, publish_presence=False)
        assert r_s["pulled"]["applied"] == 2
        texts = [t for _, t in del_s.sent]
        assert any("before-restart" in t for t in texts)
        assert any("during-outage" in t for t in texts)

        # Revoke server token -> 401 BusError immediately
        assert srv.store.auth.revoke_device("server") is True
        with pytest.raises(BusError, match="401"):
            rel_s.pull()
    finally:
        bus_l.close()
        bus_s.close()
        if srv is not None:
            _stop_hub(srv, thread)


def test_p2_allow_devices_rejects_unlisted_peer(tmp_path):
    hdir = tmp_path / "hub"
    hub.init_hub(hdir, host="127.0.0.1", port=0, apply=True)
    store = hub.HubStore(hdir)
    tok_l = store.auth.add_device("laptop")["token"]
    tok_s = store.auth.add_device("server")["token"]
    tok_x = store.auth.add_device("intruder")["token"]
    store.close()

    srv, thread, port = _start_hub(hdir, port=0)
    url = f"https://127.0.0.1:{port}"
    ca = hdir / "hub.crt"
    clk = FakeClock(time.time())
    del_s = DeliveryRecorder()
    bus_l, rel_l = _make_bus(tmp_path / "laptop", "laptop", url, tok_l, ca, clk)
    bus_s, rel_s = _make_bus(tmp_path / "server", "server", url, tok_s, ca, clk, allow_devices=["laptop"])
    bus_x, rel_x = _make_bus(tmp_path / "intruder", "intruder", url, tok_x, ca, clk)
    try:
        bus_l.add_node("lead", "claude", "sid-l", "orchestrator", None)
        bus_s.add_node("worker", "codex", "tid-s", "worker", None)
        bus_x.add_node("bad", "claude", "sid-x", "worker", None)

        ops.send_message(bus_x, "@bad", "server/@worker", "sneaky")
        ops.send_message(bus_l, "@lead", "server/@worker", "trusted")
        daemon.run_once(bus_x, rel_x, state_fn=lambda n: "live")
        daemon.run_once(bus_l, rel_l, state_fn=lambda n: "live")

        r_s = daemon.run_once(bus_s, rel_s, deliver=del_s, allow_devices=["laptop"], state_fn=lambda n: "live")
        assert r_s["pulled"]["applied"] == 1 and r_s["pulled"]["rejected"] == 1
        assert len(del_s.sent) == 1 and "trusted" in del_s.sent[0][1]
        assert "envelope_untrusted_device" in (bus_s.root / "bus.log").read_text(encoding="utf-8")
        # Presence also filters out intruder
        rem = bus_s.remote_sessions_list()
        assert {r["device"] for r in rem} == {"laptop"}

        # Defense-in-depth in sync.pull_and_apply: spoofed message sender rejected even on a raw FakeRelay
        from agent_bus.relay.fake import FakeHub
        fh = FakeHub()
        fh.relay("laptop").push(make_envelope(
            kind="message", from_device="laptop", to_device="server",
            sender="other/@spoof", recipient="server/@worker", payload={"text": "forged"}, ttl_sec=60,
        ))
        r_spoof = sync.pull_and_apply(bus_s, fh.relay("server"), deliver=del_s, relay_name="spoof-test")
        assert r_spoof["rejected"] == 1 and len(del_s.sent) == 1
    finally:
        bus_l.close()
        bus_s.close()
        bus_x.close()
        _stop_hub(srv, thread)


# ---------- 4. Doctor cross-device checks (reachability, token mode, clock skew, auth) ----------

def test_p2_doctor_checks_hub_skew_token_mode_and_auth(tmp_path, monkeypatch):
    hdir = tmp_path / "hub"
    hub.init_hub(hdir, host="127.0.0.1", port=0, apply=True)
    store = hub.HubStore(hdir)
    tok = store.auth.add_device("laptop")["token"]
    store.close()

    srv, thread, port = _start_hub(hdir, port=0)
    url = f"https://127.0.0.1:{port}"
    ca = hdir / "hub.crt"
    root = tmp_path / "bus"
    monkeypatch.setattr(oslayer, "which", lambda name: name)
    from agent_bus import servers as mod_servers
    monkeypatch.setattr(mod_servers, "mcp_servers", lambda now=None: [])
    fake_runner = lambda cmd, timeout=15: (1, "")

    try:
        plan = remote.plan_init(root, pathway="hub", device_id="laptop", hub_url=url, token=tok, cafile=str(ca))
        remote.apply_init(plan)
        Bus(root=root).close()

        # 1. All healthy
        r_ok = doctor.run(root, runner=fake_runner, now=time.time, home=tmp_path / "home")
        by = {c["check"]: c for c in r_ok["checks"]}
        assert r_ok["ok"] is True
        assert by["cross-device"]["ok"] is True
        assert by["relay token"]["ok"] is True
        assert by["hub"]["ok"] is True
        assert by["hub clock skew"]["ok"] is True
        assert by["hub auth"]["ok"] is True

        # 2. Clock skew > 60 s fails check
        r_skew = doctor.run(root, runner=fake_runner, now=lambda: time.time() + 180.0, home=tmp_path / "home")
        by_s = {c["check"]: c for c in r_skew["checks"]}
        assert by_s["hub clock skew"]["ok"] is False and not r_skew["ok"]

        # 3. Loose relay.token permissions fail on POSIX
        if not oslayer.IS_WINDOWS:
            os.chmod(root / "relay.token", 0o644)
            r_perm = doctor.run(root, runner=fake_runner, now=time.time, home=tmp_path / "home")
            assert {c["check"]: c for c in r_perm["checks"]}["relay token"]["ok"] is False
            os.chmod(root / "relay.token", 0o600)

        # 4. Revoked token fails hub auth
        srv.store.auth.revoke_device("laptop")
        r_rev = doctor.run(root, runner=fake_runner, now=time.time, home=tmp_path / "home")
        assert {c["check"]: c for c in r_rev["checks"]}["hub auth"]["ok"] is False and not r_rev["ok"]
    finally:
        _stop_hub(srv, thread)


# ---------- 5. Daemon lock, disable stop, lock renewal, & OS service plans ----------

def test_p2_daemon_lock_disable_and_service_plans(tmp_path):
    clk = FakeClock()
    root = tmp_path / "bus"
    plan = remote.plan_init(root, pathway="hub", device_id="laptop",
                            hub_url="https://127.0.0.1:8765", token="tok-1234567890123456")
    remote.apply_init(plan)
    b = Bus(root=root, settings=Settings.load(root), now=clk)
    from agent_bus.relay.fake import FakeHub
    fh = FakeHub()
    rel = fh.relay("laptop")
    try:
        # Single cycle acquires and releases daemon lock
        res = daemon.run_loop(b, rel, interval=0.01, max_cycles=1)
        assert res["cycles"] == 1 and res["stopped"] is None
        # Lock is released afterwards
        assert b.lock_acquire("daemon", "other-owner") is True
        # Second daemon refuses while lock is held
        with pytest.raises(BusError, match="already running"):
            daemon.run_loop(b, rel, interval=0.01, max_cycles=1)
        b.lock_release("daemon", "other-owner")

        # Disabling remote mode stops the running daemon before syncing any further cycles!
        remote.disable_remote(root, apply=True)
        res_dis = daemon.run_loop(b, rel, interval=0.01, max_cycles=5)
        assert res_dis["cycles"] == 0 and res_dis["stopped"] == "disabled"
    finally:
        b.close()

    # Service plans across platforms (daemon)
    p_mac = daemon.plan("install", home=tmp_path, platform="darwin", uid=501)
    assert p_mac["platform"] == "launchd" and any("KeepAlive" in v for v in p_mac["write"].values())
    p_lin = daemon.plan("install", home=tmp_path, platform="linux", uid=1000)
    assert p_lin["platform"] == "systemd" and any("Restart=always" in v for v in p_lin["write"].values())
    p_win = daemon.plan("install", home=tmp_path, platform="win32", uid=0)
    assert p_win["platform"] == "schtasks" and any("LogonTrigger" in v for v in p_win["write"].values())


def test_p2_hub_service_install_plans_and_guards(tmp_path, monkeypatch, capsys):
    hdir = tmp_path / "hub with space"
    # Refuses install before `bus hub init --apply`
    with pytest.raises(BusError, match="not initialized"):
        hub.plan_service("install", hdir, home=tmp_path, platform="linux", uid=1000)

    # Relative hub_dir in init_hub still stores absolute TLS cert/key paths in hub.json
    monkeypatch.chdir(tmp_path)
    init_res = hub.init_hub(Path("hub with space"), host="100.64.10.2", port=8795, apply=True)
    assert Path(init_res["config"]["cert"]).is_absolute() and Path(init_res["config"]["key"]).is_absolute()

    # Refuses --allow-http when hub.json host is non-loopback
    with pytest.raises(BusError, match="loopback"):
        hub.plan_service("install", hdir, allow_http=True, home=tmp_path, platform="linux", uid=1000)

    # Valid plans across macOS, Linux (restarts active unit), and Windows (quotes spaces)
    p_mac = hub.plan_service("install", hdir, home=tmp_path, platform="darwin", uid=501)
    assert p_mac["platform"] == "launchd" and any("io.github.agent-bus.hub" in v and "KeepAlive" in v for v in p_mac["write"].values())
    p_lin = hub.plan_service("install", hdir, home=tmp_path, platform="linux", uid=1000)
    assert p_lin["platform"] == "systemd" and any("agent-bus-hub.service" in k for k in p_lin["write"])
    assert any("Restart=always" in v and "hub serve" in v for v in p_lin["write"].values())
    assert ["systemctl", "--user", "restart", "agent-bus-hub.service"] in p_lin["commands"]
    p_win = hub.plan_service("install", hdir, home=tmp_path, platform="win32", uid=0)
    assert p_win["platform"] == "manual" and any("agent-bus-hub" in n and "ONLOGON" in n and '\\"' in n for n in p_win["notes"])

    # CLI dry run does not modify OS service files
    capsys.readouterr()
    assert cli.run(["hub", "install", "--dir", str(hdir)]) == 0
    dry = json.loads(capsys.readouterr().out)
    assert "dry_run" in dry and dry["action"] == "install"

    # CLI returns non-zero when required service command fails
    monkeypatch.setattr(hub, "apply_service", lambda p, runner=None: [{"ran": ["systemctl", "--user", "restart", "agent-bus-hub.service"], "code": 1, "output": "failed"}])
    assert cli.run(["hub", "install", "--dir", str(hdir), "--apply"]) == 1

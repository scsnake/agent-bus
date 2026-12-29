"""Phase 2 tests: token cuts, zero-idle-token reflectiveness, resource diet, HTTP/1.1 keep-alive, and live reload."""
import io
import json
import os
import queue
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from agent_bus import cli, daemon, delivery, doctor, hooks, mcp_server, ops, oslayer, refresh, servers, sweep, sync
from agent_bus.envelope import make_envelope
from agent_bus.hub import init_hub, make_hub_server
from agent_bus.relay.fake import FakeHub
from agent_bus.relay.hub import HubRelay
from agent_bus.store import Bus, Settings


class Clock:
    def __init__(self, t: float = 1_700_000_000.0):
        self.t = float(t)

    def __call__(self) -> float:
        return self.t

    def advance(self, seconds: float) -> float:
        self.t += float(seconds)
        return self.t


# ---------------------------------------------------------------------------
# 1. Token cuts & zero-idle-token "_bus" delta piggybacking
# ---------------------------------------------------------------------------

def test_p2_01_token_cuts_and_delta_piggybacking(tmp_path, monkeypatch):
    bus = Bus(root=tmp_path / "bus")
    deliver = lambda *a: "ok"
    try:
        # 1) ME property has no repeated description string across all 15 tools.
        assert mcp_server.ME == {"me": {"type": "string"}}
        codex_tools = mcp_server.tools_for("codex")
        assert len(codex_tools) == 15
        for t in codex_tools:
            assert t["inputSchema"]["properties"]["me"] == {"type": "string"}
        assert len(json.dumps(codex_tools)) < 4650  # down by >1,200 bytes from ~5,850 bytes

        # 2) OLD_SERVER_HINT is omitted when no old servers exist, included when old servers exist, and cached 30s!
        calls = 0
        has_old = False

        def fake_old_servers(*a, **k):
            nonlocal calls
            calls += 1
            return [{"pid": 99, "old": True}] if has_old else []

        monkeypatch.setattr(servers, "old_servers", fake_old_servers)
        delivery._old_server_cache = None
        for _ in range(5):
            assert delivery.old_server_hint() == ""
        assert calls == 1  # cached!

        has_old = True
        delivery._old_server_cache = None
        for _ in range(5):
            assert "reconnect it" in delivery.old_server_hint()
        assert calls == 2

        # 3) Known Claude recipients omit "pass it as `me` if a tool shows you as unknown", while Codex/agy keep it.
        bus.add_node("cl_worker", "claude", "11111111-1111-4111-8111-111111111111", "worker", None, cwd="/cl")
        bus.add_node("cx_worker", "codex", "22222222-2222-4222-8222-222222222222", "worker", None, cwd="/cx")
        t_cl = bus.create_task("user:cli", "@cl_worker", "claude task", "body")
        t_cx = bus.create_task("user:cli", "@cx_worker", "codex task", "body")
        wt_cl = ops.wake_text(t_cl, bus=bus)
        wt_cx = ops.wake_text(t_cx, bus=bus)
        assert "Your bus address is @cl_worker." in wt_cl and "pass it as `me`" not in wt_cl
        assert "pass it as `me`" in wt_cx

        pt_cl = delivery.pointer_text("user:cli", "@cl_worker", "m1", include_me_hint=delivery.recipient_needs_me(bus, "@cl_worker"))
        pt_cx = delivery.pointer_text("user:cli", "@cx_worker", "m2", include_me_hint=delivery.recipient_needs_me(bus, "@cx_worker"))
        assert "Your address is @cl_worker." in pt_cl and "pass it as `me`" not in pt_cl
        assert "pass it as `me`" in pt_cx

        # 4) Zero-idle-token "_bus" delta piggybacking:
        #    - "reloaded": True once on the very first dict-returning call after refresh;
        #    - "unread_passive": n when passive messages wait for `me` on task_*/bus_send;
        #    - omitted completely when empty, and never mutates list-returning tools (`task_list`).
        srv = mcp_server.Server(bus=bus, agent="codex", deliver=deliver, refreshed=True)
        w1 = srv.call("bus_whoami", {"me": "@cx_worker"})
        assert w1["_bus"] == {"reloaded": True}
        w2 = srv.call("bus_whoami", {"me": "@cx_worker"})
        assert "_bus" not in w2

        ops.send_message(bus, "@cl_worker", "@cx_worker", "passive fyi 1", deliver=deliver, wake=False)
        ops.send_message(bus, "@cl_worker", "@cx_worker", "passive fyi 2", deliver=deliver, wake=False)

        lst = srv.call("task_list", {"me": "@cx_worker"})
        assert isinstance(lst, list)
        claimed = srv.call("task_claim", {"me": "@cx_worker", "task_id": t_cx["id"]})
        assert claimed["_bus"] == {"unread_passive": 2}

        # Reading & acking inbox clears unread_passive so subsequent calls have no "_bus" overhead!
        assert len(srv.call("bus_inbox", {"me": "@cx_worker", "ack": True})) >= 2
        upd = srv.call("task_update", {"me": "@cx_worker", "task_id": t_cx["id"], "state": "running", "note": "on it"})
        assert "_bus" not in upd
    finally:
        bus.close()


# ---------------------------------------------------------------------------
# 2. Zero-subprocess read fast path & _stdin_from cache
# ---------------------------------------------------------------------------

def test_p2_02_zero_subprocess_read_fast_path_and_stdin_cache(tmp_path, monkeypatch):
    bus = Bus(root=tmp_path / "bus")
    conv = "11111111-1111-4111-8111-111111111111"
    try:
        bus.add_node("g1", "agy", conv, "worker", None, cwd="/proj")
        ops.send_message(bus, "user:cli", "@g1", "normal unbound msg", deliver=lambda *a: "ok")
        assert bus.has_bound_records() is False

        srv = mcp_server.Server(bus=bus, agent="agy", deliver=lambda *a: "ok")
        monkeypatch.setattr(mcp_server, "detect_identity", lambda agent, b: f"agy:{conv}")
        # If verified_native() / _verified_agy_session_id() ran when no bound records exist, this would fail!
        verify_calls = 0

        def spy_verify(**kw):
            nonlocal verify_calls
            verify_calls += 1
            return f"agy:{conv}"

        monkeypatch.setattr(mcp_server, "_verified_agy_session_id", spy_verify)
        got = srv.call("bus_inbox", {"ack": True})
        assert len(got) == 1 and verify_calls == 0

        # Once a bound record exists, Server.call("bus_inbox") DOES run full host verification!
        bus.add_message("user:macos", "@g1", "[bus from user:macos] bound msg", state="queued",
                        expected_native=f"agy:{conv}")
        assert bus.has_bound_records() is True
        got_bound = srv.call("bus_inbox", {"ack": False})
        assert len(got_bound) == 1 and verify_calls >= 2

        # Verify _stdin_from caches True results per (pid, fd0_dev, fd0_ino, host_pid).
        if sys.platform == "darwin":
            mcp_server._STDIN_FROM_CACHE.clear()
            d_calls = 0

            def fake_darwin_stdin(hpid):
                nonlocal d_calls
                d_calls += 1
                return True

            monkeypatch.setattr(oslayer.posix, "darwin_stdin_from", fake_darwin_stdin)
            monkeypatch.setattr(oslayer, "pid_alive", lambda p: True)
            assert mcp_server._stdin_from(os.getpid()) is True
            assert mcp_server._stdin_from(os.getpid()) is True
            assert d_calls == 1
            mcp_server._STDIN_FROM_CACHE.clear()
    finally:
        bus.close()


# ---------------------------------------------------------------------------
# 3. Daemon lock_renew & config.json throttling, WAL checkpoint, MCP timer skip
# ---------------------------------------------------------------------------

def test_p2_03_daemon_throttle_wal_checkpoint_and_mcp_timer_skip(tmp_path, monkeypatch):
    clk = Clock()
    hub = FakeHub()
    root = tmp_path / "bus"
    root.mkdir()
    cfg_path = root / "config.json"
    cfg_path.write_text(json.dumps({
        "settings": {"device_id": "macbook", "cross_device": True, "lease": 900},
        "relay": {"pathway": "folder", "folder": str(tmp_path / "f"), "allow_devices": ["gpubox"]},
    }), encoding="utf-8")

    bus = Bus(root=root, now=clk)
    try:
        renew_calls = 0
        orig_renew = bus.lock_renew

        def spy_renew(name, owner):
            nonlocal renew_calls
            if name == "daemon":
                renew_calls += 1
            return orig_renew(name, owner)

        bus.lock_renew = spy_renew

        load_calls = 0
        orig_load = Settings.load

        def spy_load(r):
            nonlocal load_calls
            load_calls += 1
            return orig_load(r)

        monkeypatch.setattr(Settings, "load", spy_load)

        orig_run_once = daemon.run_once
        cycle_n = 0

        def step_run_once(*a, **kw):
            nonlocal cycle_n
            cycle_n += 1
            out = orig_run_once(*a, **kw)
            clk.advance(5.0)  # 5s per cycle -> 10 cycles = 50s (crosses 40s lock_renew threshold once!)
            if cycle_n == 5:
                # Modify config.json on disk at cycle 5 -> live reload updates bus.settings.lease!
                cfg_path.write_text(json.dumps({
                    "settings": {"device_id": "macbook", "cross_device": True, "lease": 1200},
                    "relay": {"pathway": "folder", "folder": str(tmp_path / "f"), "allow_devices": ["gpubox"]},
                }), encoding="utf-8")
            return out

        monkeypatch.setattr(daemon, "run_once", step_run_once)
        daemon.run_loop(bus, hub.relay("macbook"), interval=0.0, max_cycles=10, deliver=lambda *a: "ok")

        # 10 cycles (50s elapsed): lock_renew wrote to SQLite only twice (cycle 0 at t=0, cycle 8 at t=40s), NOT 10+ times!
        assert renew_calls == 2
        # Settings.load ran once before loop + once when config.json changed at cycle 5 = 2 times, NOT 11 times!
        assert load_calls == 2
        assert bus.settings.lease == 1200

        # MCP timer thread skips maybe_sweep while a live daemon lock is held!
        swept = threading.Event()
        monkeypatch.setattr(mcp_server, "maybe_sweep", lambda *a, **k: swept.set())
        assert bus.lock_acquire("daemon", "live-daemon") is True
        srv = mcp_server.Server(bus=bus, agent="codex", timer=True)
        t = srv.start_timer()
        time.sleep(0.15)
        assert not swept.is_set()
        srv.stop.set()
        t.join(timeout=5.0)
        bus.lock_release("daemon", "live-daemon")

        # Once daemon lock is released, MCP timer thread runs maybe_sweep!
        srv2 = mcp_server.Server(bus=bus, agent="codex", timer=True)
        t2 = srv2.start_timer()
        assert swept.wait(timeout=3.0)
        srv2.stop.set()
        t2.join(timeout=5.0)

        # WAL checkpoint runs at end of sweep without error even when WAL exceeds 1 MB threshold.
        wal = bus.root / "bus.db-wal"
        if wal.exists():
            sweep.sweep(bus, liveness=lambda a: True, deliver=lambda *a: "ok")
    finally:
        bus.close()


# ---------------------------------------------------------------------------
# 4. HTTP/1.1 Keep-Alive TLS pooling & /health file_limit caching
# ---------------------------------------------------------------------------

def test_p2_04_hub_keep_alive_tls_pooling_and_health_cache(tmp_path):
    hub_dir = tmp_path / "hub"
    init_hub(hub_dir, host="127.0.0.1", port=0, apply=True)
    srv = make_hub_server(hub_dir, host="127.0.0.1", port=0)
    port = srv.server_address[1]
    tok_mac = srv.store.auth.add_device("macbook")["token"]
    srv.store.auth.add_device("gpubox")
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()

    relay = HubRelay(f"https://127.0.0.1:{port}", token=tok_mac, cafile=hub_dir / "hub.crt", timeout=5.0)
    new_conns = 0
    orig_new_conn = relay._new_connection

    def spy_new_conn():
        nonlocal new_conns
        new_conns += 1
        return orig_new_conn()

    relay._new_connection = spy_new_conn
    bus = Bus(root=tmp_path / "mac-bus", settings=Settings(device_id="macbook", cross_device=True))
    try:
        # 8 sequential HTTPS calls all reuse 1 single TLS handshake / TCP socket!
        assert relay.health()["ok"] is True
        env = make_envelope(
            kind="message", from_device="macbook", to_device="gpubox",
            sender="macbook/@boss", recipient="gpubox/@w1", payload={"text": "keep-alive"},
        )
        relay.push(env)
        pulled, _ = relay.pull()
        assert pulled == []
        blob = b"hello keep-alive blob"
        import hashlib
        sha = hashlib.sha256(blob).hexdigest()
        relay.put_blob(sha, blob)
        assert relay.get_blob(sha) == blob
        relay.publish_presence({"sessions": []})
        assert "macbook" in relay.list_presence()
        assert relay.file_limit() is None
        assert new_conns == 1

        # Simulate server closing idle keep-alive socket: next request transparently reconnects and succeeds!
        assert relay._conn is not None and relay._conn.sock is not None
        relay._conn.sock.close()
        assert relay.list_presence() is not None
        assert new_conns == 2

        # Repeated publish_local_presence calls use cached file_limit (0 extra /health calls, 0 redundant meta writes).
        health_calls = 0
        orig_json_req = relay._json_req

        def spy_json_req(method, path, *a, **kw):
            nonlocal health_calls
            if path == "/health":
                health_calls += 1
            return orig_json_req(method, path, *a, **kw)

        meta_writes = 0
        orig_meta_set = bus.meta_set

        def spy_meta_set(k, v):
            nonlocal meta_writes
            if k == "relay_file_max":
                meta_writes += 1
            return orig_meta_set(k, v)

        bus.meta_set = spy_meta_set
        relay._json_req = spy_json_req
        for _ in range(4):
            sync.publish_local_presence(bus, relay)
        assert health_calls == 1  # 1 probe across 4 presence cycles (cached for 300 s)!
        assert meta_writes == 1   # meta["relay_file_max"] written only when value changed!
    finally:
        relay.close()
        bus.close()
        srv.shutdown()
        srv.server_close()
        th.join(timeout=5.0)


# ---------------------------------------------------------------------------
# 5. Fast `bus hook` CLI, O(1) tail-seek read_transcript, SQL unjoined, 30s idle refresh
# ---------------------------------------------------------------------------

def test_p2_05_fast_hook_cli_tail_transcript_unjoined_and_idle_refresh(tmp_path, monkeypatch):
    # 1) Fast `bus hook <kind>` bypasses build_parser() completely!
    monkeypatch.setattr(cli, "build_parser", lambda: (_ for _ in ()).throw(AssertionError("build_parser called!")))
    called_hooks = []
    monkeypatch.setattr(hooks, "run", lambda kind, *a, **k: (called_hooks.append(kind), 0)[1])
    assert cli.run(["hook", "pretool"]) == 0
    assert cli.run(["hook", "agy-pre"]) == 0
    assert called_hooks == ["pretool", "agy-pre"]

    # 2) O(1) 256 KB tail-seek read_transcript skips megabytes of history when final turn is in the tail!
    tfile = tmp_path / "huge_transcript.jsonl"
    filler_line = json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "x" * 400}]}}) + "\n"
    with open(tfile, "w", encoding="utf-8") as f:
        for _ in range(2500):  # > 1 MB
            f.write(filler_line)
        f.write(json.dumps({"type": "user", "message": {"content": "Start task"}}) + "\n")
        f.write(json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "Which branch should I target?"}]}}) + "\n")
    assert tfile.stat().st_size > 1_000_000
    recs = hooks.read_transcript(str(tfile))
    assert len(recs) < 700  # read only ~256 KB tail, NOT all 2,502 lines!
    assert hooks.last_text(recs) == "Which branch should I target?"

    # Fallback to full scan works when > tail_bytes of tool_result lines follow the assistant's text!
    tfile2 = tmp_path / "tool_heavy.jsonl"
    with open(tfile2, "w", encoding="utf-8") as f:
        f.write(json.dumps({"type": "user", "message": {"content": "Go"}}) + "\n")
        f.write(json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "Need confirmation?"}]}}) + "\n")
        tool_res = json.dumps({"type": "user", "message": {"content": [{"type": "tool_result", "content": "y" * 500}]}}) + "\n"
        for _ in range(20):
            f.write(tool_res)
    recs2 = hooks.read_transcript(str(tfile2), tail_bytes=2048)
    assert hooks.last_text(recs2) == "Need confirmation?"

    # 3) SQL-filtered Bus.list_tasks(open_only=True) and ops.unjoined(bus).
    bus = Bus(root=tmp_path / "sql-bus")
    try:
        t_open = bus.create_task("codex:u1", "codex:u2", "open task", "body")
        t_done = bus.create_task("codex:old1", "codex:old2", "done task", "body")
        bus.claim_task(t_done["id"], "codex:old2")
        bus.update_task(t_done["id"], "codex:old2", "done", "ok")
        open_rows = bus.list_tasks(open_only=True)
        assert [r["id"] for r in open_rows] == [t_open["id"]]
        unj = {r["address"] for r in ops.unjoined(bus)}
        assert unj == {"codex:u1", "codex:u2"}

        # 4) Idle Refresher select timeout is 30 s (IDLE * 2) when IDLE == 15.
        if not oslayer.IS_WINDOWS and refresh.select is not None:
            seen_waits = []

            def fake_select(rlist, wlist, xlist, timeout):
                seen_waits.append(timeout)
                return ([], [], [])

            srv = mcp_server.Server(bus=bus, agent="codex")
            ref = refresh.Refresher(srv, refresh.read_state(None))
            monkeypatch.setattr(refresh.select, "select", fake_select)
            monkeypatch.setattr(refresh.os, "getppid", lambda: 1)
            assert list(ref.lines()) == []
            assert seen_waits == [30]
    finally:
        bus.close()


# ---------------------------------------------------------------------------
# 6. Dynamic repo update adaptation: daemon, HubServer, doctor, and win_proxy_serve
# ---------------------------------------------------------------------------

def test_p2_06_dynamic_reload_daemon_hub_doctor_and_win_proxy(tmp_path, monkeypatch):
    # 1) servers.service_processes() & doctor.check_servers() inspect daemon and hub processes (+ --refreshed)!
    monkeypatch.setattr(servers, "code_time", lambda: 1000.0)
    monkeypatch.setattr(oslayer, "process_list", lambda: [
        (101, 1, 500, "/u/python3 -m agent_bus.cli daemon run"),
        (102, 1, 500, "/u/bus hub serve --dir /tmp/h --refreshed 1050"),
        (103, 1, 500, "/u/bus daemon run --once"),  # one-shot: NOT a long-running service
        (104, 1, 500, "/u/bus daemon status"),      # status check: NOT a long-running service
    ])
    svcs = servers.service_processes(now=lambda: 1100.0)
    assert [(x["pid"], x["kind"], x["old"]) for x in svcs] == [(101, "daemon", True), (102, "hub", False)]

    monkeypatch.setattr(servers, "code_time", lambda: time.time() - 100.0)
    chk_bad = doctor.check_servers()
    assert chk_bad["ok"] is False and "daemon pid 101" in chk_bad["detail"]

    now_ep = int(time.time()) + 5
    monkeypatch.setattr(oslayer, "process_list", lambda: [
        (101, 1, 500, f"/u/python3 -m agent_bus.cli daemon run --refreshed {now_ep}"),
        (102, 1, 500, f"/u/bus hub serve --dir /tmp/h --refreshed {now_ep}"),
    ])
    chk_ok = doctor.check_servers()
    assert chk_ok["ok"] is True and "background services current" in chk_ok["detail"]
    monkeypatch.undo()

    # 2) daemon.run_loop auto-refresh releases daemon lock, closes relay, and calls exec_fn with --refreshed!
    clk = Clock()
    d_root = tmp_path / "d-bus"
    d_root.mkdir()
    (d_root / "config.json").write_text(json.dumps({
        "settings": {"device_id": "macbook", "cross_device": True},
        "relay": {"pathway": "folder", "folder": str(tmp_path / "f")},
    }), encoding="utf-8")
    d_bus = Bus(root=d_root, now=clk)
    f_hub = FakeHub()
    d_relay = f_hub.relay("macbook")
    closed_relay = []
    d_relay.close = lambda: closed_relay.append(True)
    exec_cmds: list[list[str]] = []

    class ReadyWatcher:
        def poll(self):
            return True

    try:
        monkeypatch.setattr(sys, "argv", ["bus", "daemon", "run", "--refreshed", "111"])
        res = daemon.run_loop(
            d_bus, d_relay, interval=0.0, deliver=lambda *a: "ok",
            auto_refresh=True, watcher=ReadyWatcher(), exec_fn=lambda cmd: exec_cmds.append(cmd),
        )
        assert res["stopped"] == "refreshed"
        assert closed_relay == [True]
        assert not d_bus.daemon_lock_active()  # lock was cleanly released before exec!
        assert exec_cmds and "--refreshed" in exec_cmds[0] and "111" not in exec_cmds[0]
    finally:
        d_bus.close()

    # 3) HubServer auto-refresh triggers clean shutdown with refresh_requested=True!
    h_dir = tmp_path / "auto-hub"
    init_hub(h_dir, host="127.0.0.1", port=0, apply=True)
    hsrv = make_hub_server(h_dir, host="127.0.0.1", port=0, cleanup_interval=0.2, refresh_every=0.2)
    hsrv._watcher = ReadyWatcher()
    # Run serve_forever: _cleanup_loop polls ReadyWatcher and shuts down automatically!
    hth = threading.Thread(target=hsrv.serve_forever, daemon=True)
    hth.start()
    hth.join(timeout=5.0)
    assert not hth.is_alive()
    assert hsrv.refresh_requested is True
    hsrv.server_close()

    # 4) End-to-end live reload test of cross-platform Windows stdio supervisor (`refresh.win_proxy_serve`)!
    pkg = tmp_path / "src" / "agent_bus"
    bus_w = tmp_path / "win-proxy-bus"
    shutil.copytree(Path(refresh.__file__).parent, pkg, ignore=shutil.ignore_patterns("__pycache__"))
    env = {
        **os.environ,
        "PYTHONPATH": str(pkg.parent),
        "AGENT_BUS_DIR": str(bus_w),
        "PYTHONDONTWRITEBYTECODE": "1",
        "AGENT_BUS_TIMER": "0",
    }
    in_r, in_w = os.pipe()
    out_r, out_w = os.pipe()

    # Point servers.CODE_DIR at the copied package so the in-process proxy watcher tracks edits in `pkg`!
    monkeypatch.setattr(servers, "CODE_DIR", pkg)

    proxy_exc: list[BaseException] = []

    def _run_proxy():
        try:
            with os.fdopen(in_r, "rb", buffering=0) as sin, os.fdopen(out_w, "wb", buffering=0) as sout:
                refresh.win_proxy_serve(
                    ["--agent", "codex"],
                    stdin=sin, stdout=sout,
                    idle=0.1, settle=0.2,
                    check_cmd=[sys.executable, "-m", "agent_bus.mcp_server", "--agent", "codex", "--check"],
                    worker_cmd=[sys.executable, "-m", "agent_bus.mcp_server", "--agent", "codex", "--worker"],
                    cwd=pkg.parent, env=env,
                )
        except BaseException as e:
            proxy_exc.append(e)

    pth = threading.Thread(target=_run_proxy, daemon=True)
    pth.start()

    out_q: queue.Queue[dict] = queue.Queue()

    def _read_stdout():
        with os.fdopen(out_r, "rb") as f:
            for raw in f:
                line = raw.strip()
                if line:
                    out_q.put(json.loads(line.decode("utf-8")))

    rth = threading.Thread(target=_read_stdout, daemon=True)
    rth.start()

    try:
        def send_req(obj: dict):
            os.write(in_w, (json.dumps(obj) + "\n").encode("utf-8"))

        send_req({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}})
        init_resp = out_q.get(timeout=10.0)
        assert init_resp["result"]["capabilities"] == {"tools": {"listChanged": True}}
        send_req({"jsonrpc": "2.0", "method": "notifications/initialized"})

        send_req({"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
        tools1 = {t["name"]: t["description"] for t in out_q.get(timeout=10.0)["result"]["tools"]}
        old_desc = "Show this session's bus address and node."
        new_desc = "Show hot-reloaded Windows worker address."
        assert tools1["bus_whoami"] == old_desc

        # Edit mcp_server.py in copied package -> idle proxy detects change, checks new code, swaps worker, and notifies!
        mcp_py = pkg / "mcp_server.py"
        txt = mcp_py.read_text(encoding="utf-8")
        assert old_desc in txt
        mcp_py.write_text(txt.replace(old_desc, new_desc, 1), encoding="utf-8")

        notif = out_q.get(timeout=15.0)
        assert notif == {"jsonrpc": "2.0", "method": "notifications/tools/list_changed"}

        send_req({"jsonrpc": "2.0", "id": 3, "method": "tools/list"})
        tools2 = {t["name"]: t["description"] for t in out_q.get(timeout=10.0)["result"]["tools"]}
        assert tools2["bus_whoami"] == new_desc

        # First dict-returning tool call to the newly swapped worker includes "_bus": {"reloaded": True}!
        send_req({"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "bus_whoami", "arguments": {}}})
        who_resp = out_q.get(timeout=10.0)
        who_data = json.loads(who_resp["result"]["content"][0]["text"])
        assert who_data.get("_bus") == {"reloaded": True}
    finally:
        try:
            os.close(in_w)
        except OSError:
            pass
        pth.join(timeout=10.0)
        rth.join(timeout=5.0)
    assert proxy_exc == []

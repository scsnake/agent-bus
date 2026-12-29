"""Phase 3 tests: Codex Phase 2 review fixes (Part A) + Windows/WSL2 parity, cross-device lifecycle,
5-tier permission architecture, blob quotas/ACLs, and fleet ergonomics (Part B)."""
import ctypes
import io
import json
import os
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

import pytest

from agent_bus import cli, daemon, delivery, doctor, files, hooks, macos, mcp_server, ops, oslayer, policy, refresh, remote, sweep, sync
from agent_bus.adapters import agy as ad_agy
from agent_bus.envelope import blob_meta, make_envelope
from agent_bus.hub.board import HubForbidden, HubStore
from agent_bus.hub.server import make_hub_server
from agent_bus.oslayer import windows as win_os
from agent_bus.relay import FakeHub, FolderRelay, HubRelay, RelayOffline
from agent_bus.store import Bus, BusError, Settings


class Clock:
    def __init__(self, t: float = 1_750_000_000.0):
        self.t = float(t)

    def __call__(self) -> float:
        return self.t

    def advance(self, dt: float) -> float:
        self.t += float(dt)
        return self.t


# ---------------------------------------------------------------------------
# Part A.1: Local sweeps keep running on relay failure & stale daemon lock
# ---------------------------------------------------------------------------

def test_p3_a01_local_sweeps_continue_on_relay_failure_and_stale_daemon_lock(tmp_path, monkeypatch):
    clk = Clock()
    root = tmp_path / "bus"
    root.mkdir()
    (root / "config.json").write_text(json.dumps({
        "settings": {"device_id": "macbook", "cross_device": True, "sweep_every": 30},
        "relay": {"pathway": "folder", "folder": str(tmp_path / "f")},
    }), encoding="utf-8")

    class BrokenRelay:
        def flush(self, *a, **k):
            raise BusError("bad relay token")

        def push(self, env):
            raise BusError("bad relay token")

        def pull(self, cursor=None):
            raise BusError("bad relay token")

        def ack(self, ids):
            pass

        def put_blob(self, sha, data):
            raise BusError("bad relay token")

        def get_blob(self, sha):
            raise BusError("bad relay token")

        def publish_presence(self, rec):
            raise BusError("bad relay token")

        def list_presence(self):
            raise BusError("bad relay token")

    bus = Bus(root=root, now=clk)
    try:
        # Queue an outbound envelope so flush_outbox hits BrokenRelay, and pull_and_apply raises BusError.
        bus.add_node("w1", "codex", "00000000-0000-4000-8000-000000000001", "worker", None, cwd=str(tmp_path))
        delivered = []
        bus.add_message("user:cli", "@w1", "[bus from user:cli] retry me", state="queued")
        clk.advance(130.0)  # past retry_after so sweep retries the queued message

        # Even though BrokenRelay.pull raises BusError inside run_once, finally still runs maybe_sweep!
        with pytest.raises(BusError, match="bad relay token"):
            daemon.run_once(bus, BrokenRelay(), deliver=lambda to, body, frm: delivered.append((to, body)) or "ok")
        assert len(delivered) == 1
        assert float(bus.meta_get("last_sweep") or 0) == clk()

        # Also in daemon.run_loop: exception in run_once logs error and still runs maybe_sweep.
        bus.add_message("user:cli", "@w1", "[bus from user:cli] retry me 2", state="queued")
        clk.advance(130.0)
        daemon.run_loop(
            bus, BrokenRelay(), interval=0.0, max_cycles=1,
            deliver=lambda to, body, frm: delivered.append((to, body)) or "ok",
        )
        assert len(delivered) == 2

        # daemon_lock_active is True when daemon lock is live AND last_sweep is fresh (< sweep_every * 2.5 = 75s).
        assert bus.lock_acquire("daemon", "stuck-daemon") is True
        assert bus.daemon_lock_active() is True
        # Advance past 2.5 * sweep_every without sweeping -> daemon_lock_active becomes False so MCP sweeps!
        clk.advance(80.0)
        bus.lock_renew("daemon", "stuck-daemon")
        assert bus.daemon_lock_active() is False
        bus.lock_release("daemon", "stuck-daemon")
    finally:
        bus.close()


# ---------------------------------------------------------------------------
# Part A.2, A.7, A.8: -P safe_path, service-specific --check, mid-request EOF
# ---------------------------------------------------------------------------

def test_p3_a02_a07_a08_refresh_safe_path_service_checks_and_mid_request_eof(tmp_path):
    # A.2: `-P` is present on all -m reload commands, blocking untrusted CWD module shadowing.
    assert "-P" in refresh.cli_exec_argv(["daemon", "run"])[:3]
    assert "-P" in refresh.service_check_cmd("daemon")[:3]
    assert "-P" in refresh.service_check_cmd("hub")[:3]

    untrusted_cwd = tmp_path / "untrusted_cwd"
    untrusted_cwd.mkdir()
    # Drop a poison `json.py` / `uuid.py` in untrusted_cwd; without `-P`, `python -m` imports it and crashes!
    (untrusted_cwd / "uuid.py").write_text("raise RuntimeError('POISONED CWD IMPORTED!')\n", encoding="utf-8")

    # A.7: Service-specific checks pass even when cwd contains poisoned uuid.py!
    for svc in ("daemon", "hub"):
        w = refresh.CodeWatcher(check_interval=0.0, settle=0.0, check_cmd=refresh.service_check_cmd(svc))
        w.loaded = ("old",)
        import subprocess
        r = subprocess.run(
            refresh.service_check_cmd(svc),
            cwd=str(untrusted_cwd),
            capture_output=True, text=True, timeout=15,
            env=refresh._package_env(),
        )
        assert r.returncode == 0 and refresh.READY in r.stdout

    # Syntax error in copied daemon.py fails service_check_cmd("daemon")!
    bad_root = tmp_path / "bad_pkg"
    bad_pkg = bad_root / "agent_bus"
    import shutil
    shutil.copytree(Path(refresh.__file__).parent, bad_pkg, ignore=shutil.ignore_patterns("__pycache__"))
    (bad_pkg / "daemon.py").write_text("def broken_syntax(:\n", encoding="utf-8")
    bad_env = {**os.environ, "PYTHONPATH": str(bad_root)}
    import subprocess
    r_bad = subprocess.run(
        [sys.executable, "-P", "-m", "agent_bus.cli", "--check-service", "daemon"],
        cwd=str(untrusted_cwd), capture_output=True, text=True, timeout=15, env=bad_env,
    )
    assert r_bad.returncode != 0

    # A.8: Windows proxy returns JSON-RPC -32603 error if worker exits mid-request before responding.
    crash_worker = tmp_path / "crash_worker.py"
    crash_worker.write_text(
        "import json, sys\n"
        "for line in sys.stdin:\n"
        "    req = json.loads(line)\n"
        "    if req.get('method') == 'tools/list':\n"
        "        print(json.dumps({'jsonrpc': '2.0', 'id': req['id'], 'result': {'tools': []}}), flush=True)\n"
        "    elif req.get('method') == 'crash_now':\n"
        "        sys.exit(1)\n",
        encoding="utf-8",
    )
    in_buf = io.BytesIO(b'{"jsonrpc": "2.0", "id": 42, "method": "crash_now"}\n')
    out_buf = io.BytesIO()
    rc = refresh.win_proxy_serve(
        [],
        stdin=in_buf,
        stdout=out_buf,
        worker_cmd=[sys.executable, "-P", str(crash_worker)],
        cwd=untrusted_cwd,
    )
    assert rc == 0
    resp = json.loads(out_buf.getvalue().decode("utf-8").strip())
    assert resp["id"] == 42
    assert resp["error"]["code"] == -32603
    assert "exited unexpectedly" in resp["error"]["message"]


# ---------------------------------------------------------------------------
# Part A.3, A.4, A.9, A.10: Mirror cancel, Relay rebuild, NO_TOKEN liveness, --once allow_devices
# ---------------------------------------------------------------------------

def test_p3_a03_a04_a09_a10_mirror_cancel_relay_rebuild_notoken_liveness_and_once_allow(tmp_path, capsys):
    clk = Clock()
    hdir = tmp_path / "hub"
    hstore = HubStore(hdir, now=clk, device_id="hub")
    try:
        # A.9: Remote agy session with state == "no token" is treated as unknown liveness (None),
        # so task is NOT orphaned immediately at lease_until, only after lease_until + orphan_hard!
        hstore.auth.add_device("macbook")
        hstore.auth.add_device("gpubox")
        hstore.publish_presence("gpubox", {
            "device": "gpubox", "pub_id": "p1",
            "sessions": [{"address": "@agyw", "kind": "agy", "role": "worker", "state": ad_agy.NO_TOKEN}],
        })
        req = make_envelope(
            kind="task_create_req", from_device="macbook", to_device="hub",
            sender="macbook/@lead", recipient="hub/bus",
            payload={"creator": "macbook/@lead", "to": "gpubox/@agyw", "title": "gpu run", "body": "", "after": []},
            ttl_sec=3600, op_id="op-create-1",
        )
        hstore.push("macbook", req)
        claim = make_envelope(
            kind="task_claim_req", from_device="gpubox", to_device="hub",
            sender="gpubox/@agyw", recipient="hub/bus",
            payload={"worker": "gpubox/@agyw"}, task="hub/1",
            ttl_sec=3600, op_id="op-claim-1",
        )
        hstore.push("gpubox", claim)

        # Advance just past 15-min lease (within 1h orphan_hard grace) while presence is still fresh with "no token":
        clk.advance(950.0)
        hstore.publish_presence("gpubox", {
            "device": "gpubox", "pub_id": "p2",
            "sessions": [{"address": "@agyw", "kind": "agy", "role": "worker", "state": ad_agy.NO_TOKEN}],
        })
        hstore.cleanup()
        with hstore._board_lock:
            assert hstore._board.task(1)["state"] == "claimed"  # NOT prematurely orphaned!

        # Advance past orphan_hard (3600s) -> NOW orphaned!
        clk.advance(3700.0)
        hstore.publish_presence("gpubox", {
            "device": "gpubox", "pub_id": "p3",
            "sessions": [{"address": "@agyw", "kind": "agy", "role": "worker", "state": ad_agy.NO_TOKEN}],
        })
        hstore.cleanup()
        with hstore._board_lock:
            assert hstore._board.task(1)["state"] == "orphaned"
    finally:
        hstore.close()

    # A.3: Numeric mirror ID passed to ops.cancel_task routes task_cancel_req to authority instead of local-only cancel!
    mac_root = tmp_path / "mac_bus"
    mac_root.mkdir()
    (mac_root / "config.json").write_text(json.dumps({
        "settings": {"device_id": "macbook", "cross_device": True},
        "relay": {"pathway": "folder", "folder": str(tmp_path / "f1")},
    }), encoding="utf-8")
    mac = Bus(root=mac_root, now=clk)
    try:
        mac.add_node("lead", "claude", "s1", "orchestrator", None, cwd=str(tmp_path))
        mir, _ = mac.upsert_mirror_task({
            "global_id": "hub/19", "authority": "hub", "version": 1,
            "title": "remote job", "body": "x", "creator": "macbook/@lead",
            "assignee": "gpubox/@w1", "owner": None, "state": "queued", "note": "", "after": [],
        })
        # Cancel using numeric local integer ID `mir["id"]` (1)!
        res = ops.cancel_task(mac, "@lead", mir["id"], note="abort")
        assert res["envelope"]["kind"] == "task_cancel_req"
        assert res["envelope"]["task"] == "hub/19"
        assert res["envelope"]["to_device"] == "hub"
        # Mirror row itself stays authoritative-driven (not locally mutated to cancelled without hub sync).
        assert mac.task(mir["id"])["state"] == "queued"
    finally:
        mac.close()

    # A.4: Daemon rebuilds Relay when `relay` config changes on disk, and fails closed if invalid!
    f_old = tmp_path / "folder_old"
    f_new = tmp_path / "folder_new"
    d_root = tmp_path / "d_bus"
    d_root.mkdir()
    cfg_p = d_root / "config.json"
    cfg_p.write_text(json.dumps({
        "settings": {"device_id": "dev1", "cross_device": True},
        "relay": {"pathway": "folder", "folder": str(f_old), "encrypt": False},
    }), encoding="utf-8")
    dbus = Bus(root=d_root, now=clk)
    try:
        r_init, _ = daemon.relay_from_config(d_root)
        closed_old = []
        r_init.close = lambda: closed_old.append(True)
        seen_folders = []
        orig_once = daemon.run_once

        def hook_once(b, rly, **kw):
            seen_folders.append(Path(rly.root))
            out = orig_once(b, rly, **kw)
            if len(seen_folders) == 1:
                # Write a new valid folder path -> next cycle swaps relay and closes old relay!
                time.sleep(0.01)
                cfg_p.write_text(json.dumps({
                    "settings": {"device_id": "dev1", "cross_device": True},
                    "relay": {"pathway": "folder", "folder": str(f_new), "encrypt": False},
                }), encoding="utf-8")
            elif len(seen_folders) == 2:
                # Write an invalid relay config -> next cycle fails closed and keeps f_new relay!
                time.sleep(0.01)
                cfg_p.write_text(json.dumps({
                    "settings": {"device_id": "dev1", "cross_device": True},
                    "relay": {"pathway": "hub", "url": "http://evil.example.com:8765"},
                }), encoding="utf-8")
            return out

        orig_run_once_ref = daemon.run_once
        daemon.run_once = hook_once
        try:
            daemon.run_loop(dbus, r_init, interval=0.0, max_cycles=3, deliver=lambda *a: "ok")
        finally:
            daemon.run_once = orig_run_once_ref
        assert seen_folders == [f_old.resolve(), f_new.resolve(), f_new.resolve()]
        assert closed_old == [True]
    finally:
        dbus.close()

    # A.10: `effective_allow_devices` (used by `bus daemon run --once`) auto-includes `hub_device` on hub pathway!
    h_client = tmp_path / "hub_client"
    h_client.mkdir()
    (h_client / "config.json").write_text(json.dumps({
        "settings": {"device_id": "macbook", "cross_device": True},
        "relay": {
            "pathway": "hub", "url": "http://127.0.0.1:8765", "allow_http": True,
            "hub_device": "myhub", "allow_devices": ["gpubox"],
        },
    }), encoding="utf-8")
    eff = daemon.effective_allow_devices(h_client)
    assert set(eff) == {"gpubox", "myhub"}


# ---------------------------------------------------------------------------
# Part A.5 & A.6: Numeric attachment ID collision & unverified body/note scan blocked
# ---------------------------------------------------------------------------

def test_p3_a05_a06_attachment_collision_and_unverified_body_text_blocked(tmp_path):
    proj = tmp_path / "proj"
    (proj / ".git").mkdir(parents=True)
    (proj / "real_att.txt").write_text("real attachment", encoding="utf-8")
    (proj / "private_att.txt").write_text("for boss only", encoding="utf-8")

    b_root = tmp_path / "bus"
    b_root.mkdir()
    (b_root / "config.json").write_text(json.dumps({
        "settings": {"device_id": "server", "cross_device": True},
    }), encoding="utf-8")
    bus = Bus(root=b_root)
    try:
        bus.add_node("boss", "claude", "s-boss", "orchestrator", None, cwd=str(proj))
        bus.add_node("w1", "claude", "s-w1", "worker", "boss", cwd=str(proj))
        bus.add_node("w2", "claude", "s-w2", "worker", "boss", cwd=str(proj))
        bus.add_node("evil", "claude", "s-evil", "worker", "boss", cwd=str(proj))

        # 1) Create local task 1 with verified attachment `real_att.txt` for @w1.
        created = ops.create_task(
            bus, "@boss", "@w1", "local task 1", "do it",
            deliver=lambda *a: "ok", paths=[str(proj / "real_att.txt")],
        )
        t1 = created["task"]
        assert t1["id"] == 1
        fid_real = created["files"][0]["id"]

        # Seed an unrelated incoming remote file from `laptop` whose sender task happened to be bare `"1"`!
        fid_remote = "a1b2c3d4e5f6"
        d_rem = files.folder(bus, fid_remote, False)
        d_rem.mkdir(parents=True, exist_ok=True)
        payload_rem = b"remote secret for boss"
        (d_rem / "rem.txt").write_bytes(payload_rem)
        import hashlib
        sha_rem = hashlib.sha256(payload_rem).hexdigest()
        now = bus.now()
        files._insert(
            bus, id=fid_remote, direction="in", device="laptop",
            sender="laptop/@peer", recipient="@boss", name="rem.txt",
            bytes=len(payload_rem), sha256=sha_rem, task="1",
            state="ready", created_at=now, expires_at=now + 3600,
        )

        # Reassign local task 1 from @w1 to @w2: ONLY fid_real moves to @w2; fid_remote stays on @boss!
        ops.reassign_task(bus, "@boss", t1["id"], "@w2", deliver=lambda *a: "ok")
        assert files.row(bus, fid_real)["recipient"] == "@w2"
        assert files.row(bus, fid_remote)["recipient"] == "@boss"
        assert Path(ops.get_file(bus, "@w2", fid_real)["path"]).read_text(encoding="utf-8") == "real attachment"
        with pytest.raises(BusError, match="is for @boss, not @w2"):
            ops.get_file(bus, "@w2", fid_remote)

        # 2) Part A.6: @evil sends a private file between @boss and @w1, then @evil creates a dummy task
        # mentioning that file ID in body and note -> @evil CANNOT steal access to a file for @boss!
        sent_priv = ops.send_message(
            bus, "@w1", "@boss", "private deliverable",
            deliver=lambda *a: "ok", paths=[str(proj / "private_att.txt")],
        )
        fid_priv = sent_priv["files"][0]["id"]
        dummy = ops.create_task(
            bus, "@evil", "@evil", "steal attempt",
            f"Fake body:\n- {fid_priv} private_att.txt (13 bytes, sha256 000000000000)",
            deliver=lambda *a: "ok",
        )["task"]
        ops.claim_task(bus, "@evil", dummy["id"])
        ops.update_task(
            bus, "@evil", dummy["id"], "running",
            note=f"Fake note:\n- {fid_priv} private_att.txt",
            deliver=lambda *a: "ok",
        )
        with pytest.raises(BusError, match="is for @boss, not @evil"):
            ops.get_file(bus, "@evil", fid_priv)

        # Verified `--force` reassignment of a claimed task ALSO transfers `task_files` to replacement worker!
        ops.claim_task(bus, "@w2", t1["id"])
        re_res = ops.reassign_task(bus, "@boss", t1["id"], "@w1", force=True, deliver=lambda *a: "ok")
        assert re_res["how"] == "cancelled; copy"
        assert Path(ops.get_file(bus, "@w1", fid_real)["path"]).read_text(encoding="utf-8") == "real attachment"
    finally:
        bus.close()


# ---------------------------------------------------------------------------
# Part B.1: Windows (winpc) & WSL2 OS Parity
# ---------------------------------------------------------------------------

def test_p3_b01_windows_boot_id_process_list_icacls_agy_autocapture_slots_and_wsl_doctor(tmp_path, monkeypatch):
    # 1) Stable Windows boot_id() via mocked ntdll.NtQuerySystemInformation(3, ...)
    expected_boot_100ns = 133_800_000_000_000_000  # 13,380,000,000 sec in FILETIME ticks

    class FakeNtdll:
        @staticmethod
        def NtQuerySystemInformation(cls_id, buf_ptr, buf_len, ret_len_ptr):
            assert cls_id == 3
            info = ctypes.cast(buf_ptr, ctypes.POINTER(win_os._SYSTEM_TIMEOFDAY_INFO)).contents
            info.BootTime = expected_boot_100ns
            return 0

    monkeypatch.setattr(win_os, "ntdll", lambda: FakeNtdll)
    assert win_os.boot_id() == f"windows-nt:{expected_boot_100ns // 10_000_000}"

    # Fallback when NtQuerySystemInformation returns non-zero NTSTATUS:
    class FailNtdll:
        @staticmethod
        def NtQuerySystemInformation(*a):
            return -1

    class FakeK32Boot:
        @staticmethod
        def GetTickCount64():
            return 120_000

    monkeypatch.setattr(win_os, "ntdll", lambda: FailNtdll)
    monkeypatch.setattr(win_os, "kernel32", lambda: FakeK32Boot)
    fb_boot = win_os.boot_id()
    assert fb_boot is not None and fb_boot.startswith("windows:")

    # 2) Windows process_list() via mocked Toolhelp32 + OpenProcess + GetProcessTimes + QueryFullProcessImageNameW
    now_ft = int(time.time() * 10_000_000) + win_os.EPOCH_AS_FILETIME

    class FakeK32Procs:
        def __init__(self):
            self._rows = [
                (4, 0, "System", 0, None),
                (1200, 800, "agy.exe", now_ft - 45 * 10_000_000, r"C:\Users\rad\AppData\Local\agy\bin\agy.exe"),
                (1500, 1200, "python.exe", now_ft - 10 * 10_000_000, r"C:\Python311\python.exe"),
            ]
            self._idx = 0
            self._open_pid = None

        def CreateToolhelp32Snapshot(self, flags, pid):
            self._idx = 0
            return 99

        def Process32FirstW(self, snap, pe_ptr):
            return self._fill(pe_ptr)

        def Process32NextW(self, snap, pe_ptr):
            return self._fill(pe_ptr)

        def _fill(self, pe_ptr):
            if self._idx >= len(self._rows):
                return False
            pid, ppid, exe, _, _ = self._rows[self._idx]
            self._idx += 1
            pe = ctypes.cast(pe_ptr, ctypes.POINTER(win_os.PROCESSENTRY32W)).contents
            pe.th32ProcessID = pid
            pe.th32ParentProcessID = ppid
            pe.szExeFile = exe
            return True

        def GetSystemTimeAsFileTime(self, ft_ptr):
            ft = ctypes.cast(ft_ptr, ctypes.POINTER(win_os.FILETIME)).contents
            ft.value = now_ft

        def OpenProcess(self, access, inherit, pid):
            self._open_pid = pid
            return 200 + pid

        def GetProcessTimes(self, h, c_ptr, e_ptr, k_ptr, u_ptr):
            row = next((r for r in self._rows if 200 + r[0] == h), None)
            if not row or not row[3]:
                return False
            ft = ctypes.cast(c_ptr, ctypes.POINTER(win_os.FILETIME)).contents
            ft.value = row[3]
            return True

        def QueryFullProcessImageNameW(self, h, flags, buf, sz_ptr):
            row = next((r for r in self._rows if 200 + r[0] == h), None)
            if not row or not row[4]:
                return False
            buf.value = row[4]
            sz = ctypes.cast(sz_ptr, ctypes.POINTER(win_os.DWORD)).contents
            sz.value = len(row[4])
            return True

        def CloseHandle(self, h):
            return True

    monkeypatch.setattr(win_os, "kernel32", FakeK32Procs)
    plist = win_os.process_list()
    assert plist is not None and len(plist) == 3
    by_pid = {p[0]: p for p in plist}
    assert by_pid[1200][1] == 800
    assert 44 <= by_pid[1200][2] <= 46
    assert by_pid[1200][3].endswith(r"agy.exe")

    # 3) Windows icacls verification in private_state()
    win_bus = tmp_path / "win_bus"
    win_bus.mkdir()
    (win_bus / win_os.ACL_MARK).write_text("1\n", encoding="utf-8")
    good_icacls = (
        f"{win_bus} NT AUTHORITY\\SYSTEM:(OI)(CI)(F)\n"
        "           BUILTIN\\Administrators:(OI)(CI)(F)\n"
        "           S-1-5-21-111-222-333-1001:(OI)(CI)(F)\n\n"
        "Successfully processed 1 files; Failed processing 0 files\n"
    )
    ok_acl, detail_acl = win_os.private_state(
        win_bus, top=True,
        runner=lambda cmd: (0, good_icacls),
        sid_fn=lambda: "S-1-5-21-111-222-333-1001",
    )
    assert ok_acl is True and "verified" in detail_acl

    bad_icacls = (
        f"{win_bus} BUILTIN\\Users:(OI)(CI)(RX)\n"
        "           S-1-5-21-111-222-333-1001:(OI)(CI)(F)\n"
    )
    bad_ok, bad_detail = win_os.private_state(
        win_bus, top=True,
        runner=lambda cmd: (0, bad_icacls),
        sid_fn=lambda: "S-1-5-21-111-222-333-1001",
    )
    assert bad_ok is False and "BUILTIN\\Users" in bad_detail

    # External token file outside marked bus folder is checked with icacls when runner is provided!
    ext_tok = tmp_path / "ext_relay.token"
    ext_tok.write_text("secret-tok\n", encoding="utf-8")
    ext_ok, _ = win_os.private_state(
        ext_tok, top=False,
        runner=lambda cmd: (0, bad_icacls.replace(str(win_bus), str(ext_tok))),
        sid_fn=lambda: "S-1-5-21-111-222-333-1001",
    )
    assert ext_ok is False

    # 4) Windows agy auto-capture in `bus hook agy-pre` via ancestor PID matching `daemon/cli_*.json`
    cli_dir = tmp_path / "agy_cli"
    (cli_dir / "daemon").mkdir(parents=True)
    conv = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
    (cli_dir / "daemon" / "cli_4242.json").write_text(json.dumps({
        "pid": 4242, "httpPort": 59123, "csrfToken": "auto-win-csrf",
    }), encoding="utf-8")
    monkeypatch.setenv("AGY_DAEMON_DIR", str(cli_dir))
    monkeypatch.setattr(oslayer, "IS_WINDOWS", True)
    monkeypatch.setattr(oslayer, "pid_alive", lambda p: int(p) == 4242)
    monkeypatch.setattr(oslayer, "proc_start", lambda p: "13380000123" if int(p) == 4242 else None)
    monkeypatch.setattr(oslayer, "open_files", lambda p: [])
    monkeypatch.setattr(oslayer, "parent_chain", lambda start_pid=None, limit=20: [(9000, "cmd"), (4242, "agy")])
    monkeypatch.setattr(ad_agy, "agy_run_state", lambda vals, c, timeout=0.5: "RUN_STATE_RUNNING")

    wbus = Bus(root=tmp_path / "wbus")
    try:
        wbus.add_node("winlead", "agy", conv, "orchestrator", None, cwd=str(tmp_path))
        node_name, has_q, needs_tok = hooks.agy_hook_target(conv, root=wbus.root, check_token=True)
        assert node_name == "winlead"
        assert needs_tok is False
        tok_file = ad_agy.agy_token_file(wbus.root, conv)
        assert tok_file.is_file()
        saved = ad_agy.read_env_file(tok_file)
        assert saved["ANTIGRAVITY_CSRF_TOKEN"] == "auto-win-csrf"
        assert saved["PID"] == "4242"
    finally:
        wbus.close()

    # 5) WezTerm `<gui_pid>:<pane>` and Windows Terminal `wt:<WT_SESSION>` slots
    assert delivery.detect_term_slot({
        "WEZTERM_PANE": "7",
        "WEZTERM_UNIX_SOCKET": "/Users/u/.local/share/wezterm/gui-sock-54321",
    }) == "wezterm:54321:7"
    assert delivery.detect_term_slot({"WEZTERM_PANE": "3"}) == "wezterm:3"
    assert delivery.detect_term_slot({"WT_SESSION": "11111111-2222-3333-4444-555555555555"}) == (
        "wt:11111111-2222-3333-4444-555555555555"
    )

    # 6) `bus doctor` WSL drvfs / network-FS detection
    mounts_drvfs = (
        "none /usr/lib/wsl/lib tmpfs ro 0 0\n"
        "/dev/sdc / ext4 rw,relatime,discard 0 0\n"
        "C:\\134 /mnt/c drvfs rw,noatime,uid=1000,gid=1000 0 0\n"
        "//nas/share /mnt/nas cifs rw,relatime 0 0\n"
    )
    mounts_file = tmp_path / "proc_mounts"
    mounts_file.write_text(mounts_drvfs, encoding="utf-8")
    fs_bad1 = doctor.check_filesystem(Path("/mnt/c/Users/rad/.agent-bus"), mounts_path=mounts_file, platform="linux")
    assert fs_bad1 and fs_bad1[0]["ok"] is False and "drvfs" in fs_bad1[0]["detail"]
    fs_bad2 = doctor.check_filesystem(Path("/mnt/nas/.agent-bus"), mounts_path=mounts_file, platform="linux")
    assert fs_bad2 and fs_bad2[0]["ok"] is False and "cifs" in fs_bad2[0]["detail"]
    fs_good = doctor.check_filesystem(Path("/home/rad/.agent-bus"), mounts_path=mounts_file, platform="linux")
    assert fs_good == []


# ---------------------------------------------------------------------------
# Part B.2: Cross-Device Task Lifecycle Completion
# ---------------------------------------------------------------------------

def test_p3_b02_cross_device_lifecycle_presence_global_after_pointer_reassign_recover_user_files_and_fail_fast(
    tmp_path, monkeypatch, capsys
):
    clk = Clock()
    proj = tmp_path / "proj"
    (proj / ".git").mkdir(parents=True)
    (proj / "result.txt").write_text("gpu output data", encoding="utf-8")
    monkeypatch.chdir(proj)

    hdir = tmp_path / "hub"
    hstore = HubStore(hdir, now=clk, device_id="hub")
    srv = make_hub_server(hdir, host="127.0.0.1", port=0, allow_http=True, now=clk)
    srv.store.close()
    srv.store = hstore
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()

    def make_client(dev_id: str) -> tuple[Bus, HubRelay]:
        tok = hstore.auth.add_device(dev_id)["token"]
        rdir = tmp_path / f"bus_{dev_id}"
        plan = remote.plan_init(
            rdir, pathway="hub", device_id=dev_id,
            hub_url=f"http://127.0.0.1:{port}", token=tok, allow_http=True,
        )
        remote.apply_init(plan)
        b = Bus(root=rdir, now=clk)
        rly, _ = daemon.relay_from_config(rdir)
        return b, rly

    mac, r_mac = make_client("macbook")
    gpu, r_gpu = make_client("gpubox")
    wakes_gpu: list[tuple[str, str]] = []
    wakes_mac: list[tuple[str, str]] = []

    def pump(rounds: int = 3):
        for _ in range(rounds):
            daemon.run_once(mac, r_mac, deliver=lambda to, body, frm: wakes_mac.append((to, body)) or "ok", run_sweep=False)
            daemon.run_once(gpu, r_gpu, deliver=lambda to, body, frm: wakes_gpu.append((to, body)) or "ok", run_sweep=False)

    try:
        monkeypatch.setattr(delivery, "node_model", lambda b, n: f"model-{n['name']}")
        monkeypatch.setattr(delivery, "node_state", lambda b, n: "idle")
        monkeypatch.setattr(delivery, "liveness", lambda b, a: True)

        ops.lead(mac, {"kind": "claude", "native_id": "s-mac", "cwd": str(proj), "raw": []}, "boss",
                 deliver=lambda *a: "ok")
        ops.set_team_name(mac, "@boss", team_name="Core Fleet")
        ops.join(gpu, {"kind": "codex", "native_id": "00000000-0000-4000-8000-000000000001", "cwd": str(proj), "raw": []},
                 "w1", lead="none", deliver=lambda *a: "ok")
        ops.join(gpu, {"kind": "codex", "native_id": "00000000-0000-4000-8000-000000000002", "cwd": str(proj), "raw": []},
                 "w2", lead="none", deliver=lambda *a: "ok")

        # 1) Presence carries `model` and `team_name` across Hub!
        sync.publish_local_presence(mac, r_mac, state_fn=lambda n: "idle")
        sync.publish_local_presence(gpu, r_gpu, state_fn=lambda n: "idle")
        sync.sync_remote_presence(gpu, r_gpu)
        sync.sync_remote_presence(mac, r_mac)
        rem_on_gpu = {r["address"]: r for r in gpu.remote_sessions_list()}
        assert rem_on_gpu["@boss"]["model"] == "model-boss"
        assert rem_on_gpu["@boss"]["team_name"] == "Core Fleet"
        ls_txt = cli.tree_text(gpu, ops.list_nodes(gpu), remote_sessions=ops.list_remote_sessions(gpu))
        assert "model-boss" in ls_txt

        # 2) Global `after=["hub/1"]`, pointer wake with `task_claim("hub/1")`, cached title/body on claim, and wake ack!
        ops.create_task(mac, "@boss", "gpubox/@w1", "Stage 1", "Compute embeddings", deliver=lambda *a: "ok")
        pump(2)
        t1_mac = mac.task_by_global_id("hub/1")
        assert t1_mac is not None
        # Create Stage 2 with global `after=["hub/1"]` via MCP Server!
        mcp_mac = mcp_server.Server(bus=mac, agent="claude", deliver=lambda *a: "ok")
        monkeypatch.setattr(mcp_mac, "node_address", lambda: "@boss")
        mcp_mac.call("task_create", {"to": "gpubox/@w1", "title": "Stage 2", "body": "Train head", "after": ["hub/1"]})
        pump(2)

        # Stage 1 woke @w1 with task_ref == "hub/1"; Stage 2 has NOT woken yet!
        inbox_w1 = gpu.inbox("@w1")
        assert len(inbox_w1) == 1
        assert inbox_w1[0]["task_ref"] == "hub/1"
        tref1 = inbox_w1[0]["task_ref"] or inbox_w1[0]["task_id"]
        act1 = delivery.pointer_kind(inbox_w1[0]["body"], tref1)
        assert act1 == "claim"
        ptr = delivery.pointer_text(
            inbox_w1[0]["sender"], "@w1", inbox_w1[0]["id"],
            task_id=tref1, action=act1,
        )
        assert 'Call task_claim("hub/1")' in ptr
        ptr_done = delivery.pointer_text("gpubox/@w1", "@boss", "m-done", task_id="hub/1", action="done")
        assert 'Call task_get("hub/1")' in ptr_done

        # `ops.claim_task` on `"hub/1"` returns cached mirror title + body AND auto-acks the `task_ref="hub/1"` wake!
        claimed1 = ops.claim_task(gpu, "@w1", "hub/1")
        assert claimed1["title"] == "Stage 1"
        assert claimed1["body"] == "Compute embeddings"
        assert gpu.inbox("@w1") == []  # wake auto-acked!

        pump(2)
        ops.update_task(gpu, "@w1", "hub/1", "done", "Stage 1 complete", report="# Stage 1 Report")
        pump(3)

        # Stage 1 finishing on Hub automatically woke Stage 2 (`hub/2`) on gpubox/@w1!
        inbox_w1_after = gpu.inbox("@w1")
        assert any(m.get("task_ref") == "hub/2" and "Stage 2" in m["body"] for m in inbox_w1_after)

        # 3) Cross-device `bus task reassign hub/2 gpubox/@w2` moves queued hub/2 to @w2, waking @w2!
        assert cli.run(["--as", "@boss", "task", "reassign", "hub/2", "gpubox/@w2"], bus=mac, deliver=lambda *a: "ok") == 0
        capsys.readouterr()
        pump(3)
        assert mac.task_by_global_id("hub/2")["assignee"] == "gpubox/@w2"
        assert any(m.get("task_ref") == "hub/2" for m in gpu.inbox("@w2"))

        # Claim hub/2 as @w2, then test `bus recover --apply` on gpubox extending remote mirror lease!
        ops.claim_task(gpu, "@w2", "hub/2")
        pump(2)
        assert gpu.task_by_global_id("hub/2")["state"] == "claimed"
        rec = ops.recover(
            gpu, "user:cli", apply=True, wake_active=False,
            live_sessions=[{
                "kind": "codex", "native_id": "00000000-0000-4000-8000-000000000001",
                "cwd": str(proj), "pid": 101, "term_slot": None, "has_token": True,
            }, {
                "kind": "codex", "native_id": "00000000-0000-4000-8000-000000000002",
                "cwd": str(proj), "pid": 102, "term_slot": None, "has_token": True,
            }],
            deliver=lambda *a: "ok",
        )
        w2_rec = next(x for x in rec["reconnected"] if x["address"] == "@w2")
        assert w2_rec.get("remote_leases_extended") == ["hub/2"]
        pump(2)
        assert mac.task_by_global_id("hub/2")["state"] == "running"
        assert mac.task_by_global_id("hub/2")["note"] == "(recovered)"

        # Cross-device `--force` reassign of started task `hub/2` cancels `hub/2` (telling @w2) and creates `hub/3` for @w1!
        assert cli.run(
            ["--as", "@boss", "task", "reassign", "hub/2", "gpubox/@w1", "--force"],
            bus=mac, deliver=lambda *a: "ok",
        ) == 0
        capsys.readouterr()
        pump(3)
        assert mac.task_by_global_id("hub/2")["state"] == "cancelled"
        assert mac.task_by_global_id("hub/3") is not None
        assert mac.task_by_global_id("hub/3")["assignee"] == "gpubox/@w1"
        ops.cancel_task(mac, "@boss", "hub/3", note="cleanup")
        pump(2)

        # 4) `user:cli` creating a cross-device task is qualified as `macbook/user:cli` so remote worker can attach files!
        ops.create_task(mac, "user:cli", "gpubox/@w1", "CLI job", "send result file", deliver=lambda *a: "ok")
        pump(2)
        t4_gpu = gpu.task_by_global_id("hub/4")
        assert t4_gpu is not None and t4_gpu["creator"] == "macbook/user:cli"
        ops.claim_task(gpu, "@w1", "hub/4")
        pump(2)
        upd_res = ops.update_task(
            gpu, "@w1", "hub/4", "done", "attached result",
            paths=[str(proj / "result.txt")], deliver=lambda *a: "ok",
        )
        fid_res = upd_res["files"][0]["id"]
        pump(4)
        got_cli = ops.get_file(mac, "user:cli", fid_res)
        assert Path(got_cli["path"]).read_text(encoding="utf-8") == "gpu output data"

        # 5) Fail fast in `files.get()` when `cross_device=True` and file_id is NOT mentioned anywhere locally!
        with pytest.raises(BusError, match="no file deadbeef0000"):
            ops.get_file(mac, "@boss", "deadbeef0000")
        # But if a message mentions an out-of-order file ID, `files.get()` enters `"waiting"` (`file_wants`)!
        mac.add_message("gpubox/@w1", "@boss", "incoming file:\n- cafebabe1234 pending.bin")
        w_res = ops.get_file(mac, "@boss", "cafebabe1234")
        assert w_res["state"] == "waiting"
    finally:
        r_mac.close()
        r_gpu.close()
        mac.close()
        gpu.close()
        srv.shutdown()
        srv.server_close()
        hstore.close()


# ---------------------------------------------------------------------------
# Part B.3: 5-Tier Permission Architecture, Blob Quotas/ACLs & Fleet Ergonomics
# ---------------------------------------------------------------------------

def test_p3_b03_five_tier_permissions_blob_quotas_acl_local_peers_and_fleet_ergonomics(
    tmp_path, monkeypatch, capsys
):
    clk = Clock()
    hdir = tmp_path / "hub"

    # Test CLI `bus hub add-device --tier ... --allow-target ... --quota-mb ...` and `set-policy`
    assert cli.run(["hub", "init", "--dir", str(hdir), "--apply"]) == 0
    capsys.readouterr()
    assert cli.run(["hub", "add-device", "macbook", "--dir", str(hdir), "--tier", "owner"]) == 0
    tok_mac = json.loads(capsys.readouterr().out)["token"]
    assert cli.run(["hub", "add-device", "winpc", "--dir", str(hdir), "--tier", "segmented", "--quota-mb", "1"]) == 0
    tok_rad = json.loads(capsys.readouterr().out)["token"]
    assert cli.run([
        "hub", "add-device", "partner", "--dir", str(hdir),
        "--tier", "peer", "--allow-target", "macbook/@shared", "--allow-target", "macbook/@teamonly",
        "--allow-target", "macbook/@localonly",
    ]) == 0
    tok_peer = json.loads(capsys.readouterr().out)["token"]
    assert cli.run(["hub", "add-device", "ci-bot", "--dir", str(hdir), "--tier", "bot"]) == 0
    tok_bot = json.loads(capsys.readouterr().out)["token"]
    assert cli.run(["hub", "add-device", "dashboard", "--dir", str(hdir), "--tier", "readonly"]) == 0
    tok_ro = json.loads(capsys.readouterr().out)["token"]

    assert cli.run(["hub", "list-devices", "--dir", str(hdir)]) == 0
    listed = {d["device_id"]: d for d in json.loads(capsys.readouterr().out)["devices"]}
    assert listed["winpc"]["tier"] == "segmented"
    assert listed["winpc"]["quota_bytes"] == 1024 * 1024
    assert listed["ci-bot"]["tier"] == "bot"
    assert listed["dashboard"]["tier"] == "readonly"

    srv = make_hub_server(hdir, host="127.0.0.1", port=0, allow_http=True, now=clk)
    hstore = srv.store
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()

    def raw_http(method: str, path: str, token: str, body: bytes | dict | None = None) -> tuple[int, bytes]:
        data = None
        headers = {"Authorization": f"Bearer {token}"}
        if isinstance(body, dict):
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        elif isinstance(body, (bytes, bytearray)):
            data = bytes(body)
            headers["Content-Type"] = "application/octet-stream"
        req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", data=data, method=method, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, resp.read()
        except urllib.error.HTTPError as e:
            return e.code, e.read()

    try:
        # Publish presence on macbook with expose policies: @lead (all), @shared (all), @teamonly (team),
        # @localonly (local), @inboxbot (bot).
        hstore.publish_presence("macbook", {
            "device": "macbook", "pub_id": "m1",
            "sessions": [
                {"address": "@lead", "kind": "claude", "role": "orchestrator", "cwd": "/Users/scsnake/secret", "state": "idle", "expose": "all"},
                {"address": "@shared", "kind": "claude", "role": "worker", "cwd": "/Users/scsnake/pub", "state": "idle", "expose": "all"},
                {"address": "@teamonly", "kind": "claude", "role": "worker", "cwd": "/Users/scsnake/team", "state": "idle", "expose": "team"},
                {"address": "@localonly", "kind": "claude", "role": "worker", "cwd": "/Users/scsnake/loc", "state": "idle", "expose": "local"},
                {"address": "@inboxbot", "kind": "claude", "role": "worker", "cwd": "/Users/scsnake/bot", "state": "idle", "expose": "bot"},
            ],
        })
        hstore.publish_presence("winpc", {
            "device": "winpc", "pub_id": "r1",
            "sessions": [
                {"address": "@winw", "kind": "codex", "role": "worker", "lead": "macbook/@lead", "cwd": "C:\\work", "state": "?"},
            ],
        })

        # 1) `readonly` tier: cannot push envelopes or upload blobs -> HTTP 403!
        env_ro = make_envelope(
            kind="message", from_device="dashboard", to_device="macbook",
            sender="dashboard/@v", recipient="macbook/@lead", payload={"text": "hi"}, ttl_sec=60,
        )
        code_ro, _ = raw_http("POST", "/v1/envelopes", tok_ro, env_ro)
        assert code_ro == 403
        bm_small = blob_meta(b"hello")
        code_ro_blob, _ = raw_http("PUT", f"/v1/blobs/{bm_small['sha256']}", tok_ro, b"hello")
        assert code_ro_blob == 403

        # 2) `segmented` tier (`winpc`):
        # - Can message its declared remote lead (`macbook/@lead`), CANNOT message `macbook/@shared` or `task_create_req`!
        env_seg_ok = make_envelope(
            kind="message", from_device="winpc", to_device="macbook",
            sender="winpc/@winw", recipient="macbook/@lead", payload={"text": "ready"}, ttl_sec=60,
        )
        assert raw_http("POST", "/v1/envelopes", tok_rad, env_seg_ok)[0] == 200

        env_seg_bad_msg = make_envelope(
            kind="message", from_device="winpc", to_device="macbook",
            sender="winpc/@winw", recipient="macbook/@shared", payload={"text": "lateral move"}, ttl_sec=60,
        )
        assert raw_http("POST", "/v1/envelopes", tok_rad, env_seg_bad_msg)[0] == 403

        env_seg_bad_task = make_envelope(
            kind="task_create_req", from_device="winpc", to_device="hub",
            sender="winpc/@winw", recipient="hub/bus",
            payload={"creator": "winpc/@winw", "to": "macbook/@lead", "title": "pwn", "body": "", "after": []},
            ttl_sec=60, op_id="op-seg-bad",
        )
        assert raw_http("POST", "/v1/envelopes", tok_rad, env_seg_bad_task)[0] == 403

        # Presence filtering for `segmented` viewer: sees only `macbook/@lead` (with cwd=None!), NOT @shared/@localonly!
        _, pres_rad_raw = raw_http("GET", "/v1/presence", tok_rad)
        pres_rad = json.loads(pres_rad_raw)["presence"]
        mac_for_rad = pres_rad["macbook"]["sessions"]
        assert [s["address"] for s in mac_for_rad] == ["@lead"]
        assert mac_for_rad[0]["cwd"] is None

        # 3) `peer` tier + `expose` enforcement:
        # Allowed to `macbook/@shared` (expose='all'), blocked from `macbook/@localonly` (expose='local')
        # and `macbook/@teamonly` (expose='team', unrelated peer) and `macbook/@lead` (not in allow_targets)!
        for target_addr, expected_code in (
            ("macbook/@shared", 200),
            ("macbook/@localonly", 403),
            ("macbook/@teamonly", 403),
            ("macbook/@lead", 403),
        ):
            e_peer = make_envelope(
                kind="message", from_device="partner", to_device="macbook",
                sender="partner/@p", recipient=target_addr, payload={"text": "ping"}, ttl_sec=60,
            )
            assert raw_http("POST", "/v1/envelopes", tok_peer, e_peer)[0] == expected_code

        # 4) `bot` tier: default-deny when allow_targets is empty; once allow_targets is granted via `set-policy`,
        # prefixes `[UNTRUSTED bot ci-bot] ` and forces `wake=False` on `@shared`, while allowing `wake=True` on `@inboxbot` (expose='bot')!
        e_bot_denied = make_envelope(
            kind="message", from_device="ci-bot", to_device="macbook",
            sender="ci-bot/@hook", recipient="macbook/@shared", payload={"text": "build green"}, ttl_sec=60,
        )
        assert raw_http("POST", "/v1/envelopes", tok_bot, e_bot_denied)[0] == 403

        assert cli.run([
            "hub", "set-policy", "ci-bot", "--dir", str(hdir),
            "--allow-target", "macbook/@shared", "--allow-target", "macbook/@inboxbot",
        ]) == 0
        capsys.readouterr()

        e_bot_shared = make_envelope(
            kind="message", from_device="ci-bot", to_device="macbook",
            sender="ci-bot/@hook", recipient="macbook/@shared", payload={"text": "build green"}, ttl_sec=60,
        )
        assert raw_http("POST", "/v1/envelopes", tok_bot, e_bot_shared)[0] == 200
        e_bot_optin = make_envelope(
            kind="message", from_device="ci-bot", to_device="macbook",
            sender="ci-bot/@hook", recipient="macbook/@inboxbot", payload={"text": "alert"}, ttl_sec=60,
        )
        assert raw_http("POST", "/v1/envelopes", tok_bot, e_bot_optin)[0] == 200

        pulled_mac, _ = hstore.pull("macbook")
        by_id = {e["id"]: e for e in pulled_mac}
        assert by_id[e_bot_shared["id"]]["payload"]["text"].startswith("[UNTRUSTED bot ci-bot] build green")
        assert by_id[e_bot_shared["id"]]["payload"]["wake"] is False
        assert by_id[e_bot_optin["id"]]["payload"]["text"].startswith("[UNTRUSTED bot ci-bot] alert")
        assert by_id[e_bot_optin["id"]]["payload"].get("wake", True) is True

        # 5) Per-device blob quota + per-blob recipient ACL (`hub_blob_acl`)!
        blob_a = b"A" * (400 * 1024)
        bm_a = blob_meta(blob_a)
        assert raw_http("PUT", f"/v1/blobs/{bm_a['sha256']}", tok_rad, blob_a)[0] == 200
        # Unrelated non-owner `partner` CANNOT read `winpc`'s blob (not in hub_blob_acl) -> 403!
        assert raw_http("GET", f"/v1/blobs/{bm_a['sha256']}", tok_peer)[0] == 403
        # `owner` (`macbook`) CAN read any blob -> 200!
        assert raw_http("GET", f"/v1/blobs/{bm_a['sha256']}", tok_mac)[0] == 200
        # Exceeding `winpc`'s 1 MiB quota (`400 KB + 450 KB + 450 KB > 1024 KB`) is rejected with 403!
        blob_b = b"B" * (450 * 1024)
        blob_c = b"C" * (450 * 1024)
        assert raw_http("PUT", f"/v1/blobs/{blob_meta(blob_b)['sha256']}", tok_rad, blob_b)[0] == 200
        assert raw_http("PUT", f"/v1/blobs/{blob_meta(blob_c)['sha256']}", tok_rad, blob_c)[0] == 403

        # Granting blob ACL via envelope (`partner` sends blob to `winpc` when allowed):
        hstore.auth.set_device_policy("partner", allow_targets=["macbook/@shared", "winpc/@winw"])
        p_blob = b"shared report for winpc"
        p_bm = blob_meta(p_blob)
        assert raw_http("PUT", f"/v1/blobs/{p_bm['sha256']}", tok_peer, p_blob)[0] == 200
        assert raw_http("GET", f"/v1/blobs/{p_bm['sha256']}", tok_rad)[0] == 403  # before envelope: 403!
        # Send file chunk envelope from partner -> winpc granting chunk ACL:
        f_env = make_envelope(
            kind="file", from_device="partner", to_device="winpc",
            sender="partner/@p", recipient="winpc/@winw",
            payload={"file": {"id": "112233445566", "name": "ok.txt", "bytes": len(p_blob),
                              "sha256": p_bm["sha256"], "task": None}},
            chunks=[p_bm["sha256"]], ttl_sec=300,
        )
        assert raw_http("POST", "/v1/envelopes", tok_peer, f_env)[0] == 200
        assert raw_http("GET", f"/v1/blobs/{p_bm['sha256']}", tok_rad)[0] == 200  # after envelope: 200!

        # 6) Remote `@lead` (`macbook/@lead`, owner-tier) can cancel tasks assigned to its remote worker `winpc/@winw`
        # even when created by someone else (`macbook/user:cli`)!
        t_req = make_envelope(
            kind="task_create_req", from_device="macbook", to_device="hub",
            sender="macbook/user:cli", recipient="hub/bus",
            payload={"creator": "macbook/user:cli", "to": "winpc/@winw", "title": "delegated", "body": "", "after": []},
            ttl_sec=3600, op_id="op-lead-mgmt-1",
        )
        assert raw_http("POST", "/v1/envelopes", tok_mac, t_req)[0] == 200
        hstore.cleanup()  # syncs hub presence (`winpc/@winw` lead == `macbook/@lead`) into hub board
        c_req = make_envelope(
            kind="task_cancel_req", from_device="macbook", to_device="hub",
            sender="macbook/@lead", recipient="hub/bus",
            payload={"actor": "macbook/@lead", "note": "lead cancelled"},
            task="hub/1", ttl_sec=3600, op_id="op-lead-cancel-1",
        )
        assert raw_http("POST", "/v1/envelopes", tok_mac, c_req)[0] == 200
        with hstore._board_lock:
            assert hstore._board.task(1)["state"] == "cancelled"
    finally:
        srv.shutdown()
        srv.server_close()
        hstore.close()

    # 7) Local `relay.peers` tier enforcement on FolderRelay (`pull_and_apply`)!
    f_sync = tmp_path / "folder_tiers"
    f_sync.mkdir()
    loc_root = tmp_path / "loc_tiers"
    loc_root.mkdir()
    (loc_root / "config.json").write_text(json.dumps({
        "settings": {"device_id": "macbook", "cross_device": True},
        "relay": {
            "pathway": "folder", "folder": str(f_sync), "encrypt": False,
            "peers": {
                "botbox": {"tier": "bot", "allow_targets": ["@hookin"]},
                "robox": {"tier": "readonly"},
            },
        },
    }), encoding="utf-8")
    lbus = Bus(root=loc_root, now=clk)
    try:
        lbus.add_node("hookin", "claude", "s-h", "worker", None, cwd=str(tmp_path))
        lbus.add_node("priv", "claude", "s-p", "orchestrator", None, cwd=str(tmp_path))
        r_bot = FolderRelay(f_sync, device_id="botbox", now=clk)
        r_ro = FolderRelay(f_sync, device_id="robox", now=clk)
        r_loc = FolderRelay(f_sync, device_id="macbook", now=clk)

        r_ro.push(make_envelope(
            kind="message", from_device="robox", to_device="macbook",
            sender="robox/@r", recipient="macbook/@hookin", payload={"text": "nope"}, ttl_sec=60,
        ))
        r_bot.push(make_envelope(
            kind="message", from_device="botbox", to_device="macbook",
            sender="botbox/@b", recipient="macbook/@priv", payload={"text": "forbidden target"}, ttl_sec=60,
        ))
        r_bot.push(make_envelope(
            kind="message", from_device="botbox", to_device="macbook",
            sender="botbox/@b", recipient="macbook/@hookin", payload={"text": "ci ping"}, ttl_sec=60,
        ))
        res_pull = sync.pull_and_apply(lbus, r_loc, deliver=lambda *a: pytest.fail("bot wake must be passive!"))
        assert res_pull["applied"] == 1 and res_pull["rejected"] == 2
        assert lbus.inbox("@priv") == []
        ib = lbus.inbox("@hookin")
        assert len(ib) == 1
        assert ib[0]["state"] == "passive"
        assert "[UNTRUSTED bot botbox] ci ping" in ib[0]["body"]
    finally:
        lbus.close()

    # 8) Fleet ergonomics: `files.scope = "workspace_and_scratch"`, `--allow-outside`,
    # `files.strict_session_binding`, CLI stderr hint on `bus inbox`, and `task_list` `readOnlyHint`!
    erg_root = tmp_path / "erg_bus"
    erg_root.mkdir()
    proj_dir = tmp_path / "erg_proj"
    (proj_dir / ".git").mkdir(parents=True)
    outside_dir = tmp_path / "outside_docs"
    outside_dir.mkdir()
    outside_doc = outside_dir / "diagram.svg"
    outside_doc.write_text("<svg/>", encoding="utf-8")

    scratch_sub = Path(tempfile.mkdtemp(prefix="bus-p3-scratch-"))
    scratch_ok = scratch_sub / "plot.png"
    scratch_ok.write_bytes(b"\x89PNG\r\n")
    scratch_secret = scratch_sub / ".env"
    scratch_secret.write_text("SECRET=1", encoding="utf-8")

    (erg_root / "config.json").write_text(json.dumps({
        "files": {"scope": "workspace_and_scratch", "strict_session_binding": True},
    }), encoding="utf-8")
    ebus = Bus(root=erg_root, now=clk)
    try:
        fake_home = tmp_path / "fake_home"
        fake_home.mkdir()
        monkeypatch.setattr(files.oslayer, "user_home", lambda: fake_home)
        monkeypatch.setattr(delivery, "liveness", lambda b, a: True)
        ebus.add_node("homel", "claude", "s-home", "orchestrator", None, cwd=str(fake_home))
        ebus.add_node("w1", "claude", "s-w1", "worker", "homel", cwd=str(proj_dir))

        # With scope="workspace_and_scratch", ~-rooted session CAN send scratch_ok, but .env is STILL blocked!
        assert files.check_source(ebus, str(scratch_ok), fake_home) == Path(os.path.realpath(scratch_ok))
        with pytest.raises(BusError, match="key or a secret"):
            files.check_source(ebus, str(scratch_secret), fake_home)

        # `bus file send --allow-outside`: works in non-TTY human shell, refused in agent shell!
        class NonTTY:
            def isatty(self):
                return False

        monkeypatch.setattr(cli.sys, "stdin", NonTTY())
        monkeypatch.setattr(cli, "in_agent_shell", lambda: True)
        assert cli.run(
            ["--as", "user:cli", "file", "send", str(outside_doc), "@w1", "--allow-outside"],
            bus=ebus, deliver=lambda *a: "ok",
        ) == 1
        capsys.readouterr()

        monkeypatch.setattr(cli, "in_agent_shell", lambda: False)
        assert cli.run(
            ["--as", "user:cli", "file", "send", str(outside_doc), "@w1", "--allow-outside"],
            bus=ebus, deliver=lambda *a: "ok",
        ) == 0
        sent_out = json.loads(capsys.readouterr().out)
        assert len(sent_out["files"]) == 1

        # Default strict_session_binding=True: bound message is hidden from CLI `bus inbox` with stderr hint!
        ops.ack(ebus, "@w1", sent_out["id"])  # clear unbound message first
        monkeypatch.setattr(delivery, "liveness", lambda b, a: True)
        b_res = macos.send_confirmed(
            ebus, [str(outside_doc)], "@w1", deliver=lambda *a: "ok",
            expected_binding=("claude", "s-w1"),
        )
        fid_bound = b_res["files"][0]["id"]
        capsys.readouterr()
        assert cli.run(["--as", "@w1", "inbox"], bus=ebus) == 0
        io_strict = capsys.readouterr()
        assert json.loads(io_strict.out) == []
        assert "session-bound message(s) hidden" in io_strict.err
        assert cli.run(["--as", "@w1", "file", "get", fid_bound], bus=ebus) == 1
        capsys.readouterr()

        # Setting `files.strict_session_binding = false` unlocks CLI inbox, file ls, and file get!
        time.sleep(0.01)
        (erg_root / "config.json").write_text(json.dumps({
            "files": {"scope": "workspace_and_scratch", "strict_session_binding": False},
        }), encoding="utf-8")
        assert ebus.strict_session_binding() is False
        assert cli.run(["--as", "@w1", "inbox"], bus=ebus) == 0
        rows_loose = json.loads(capsys.readouterr().out)
        assert len(rows_loose) == 1
        assert cli.run(["file", "ls"], bus=ebus) == 0
        ls_loose = json.loads(capsys.readouterr().out)
        assert any(r["id"] == fid_bound and r["name"] == "diagram.svg" for r in ls_loose)
        assert cli.run(["--as", "@w1", "file", "get", fid_bound], bus=ebus) == 0
        got_loose = json.loads(capsys.readouterr().out)
        assert Path(got_loose["path"]).read_text(encoding="utf-8") == "<svg/>"

        # Fix #16: `task_list` does NOT advertise `readOnlyHint: True` (since `mine=true` acks reports)!
        tmap = {t["name"]: t for t in mcp_server.tools_for("agy")}
        assert not (tmap["task_list"].get("annotations") or {}).get("readOnlyHint")
        assert (tmap["bus_whoami"].get("annotations") or {}).get("readOnlyHint") is True
        assert (tmap["bus_list"].get("annotations") or {}).get("readOnlyHint") is True
    finally:
        ebus.close()


# ---------------------------------------------------------------------------
# Codex Phase 3 Review Regressions (#1 - #7)
# ---------------------------------------------------------------------------

def test_p3_r01_to_r07_hub_token_rotation_blob_acl_steal_expose_and_board_tiers(tmp_path, capsys):
    clk = Clock()
    hdir = tmp_path / "hub_rev"
    assert cli.run(["hub", "init", "--dir", str(hdir), "--apply"]) == 0
    capsys.readouterr()

    # #1: CLI `bus hub add-device` rotating an existing restricted device token MUST preserve tier, targets & quota!
    assert cli.run([
        "hub", "add-device", "winpc", "--dir", str(hdir),
        "--tier", "segmented", "--allow-target", "macbook/@pub", "--quota-mb", "2",
    ]) == 0
    first_reg = json.loads(capsys.readouterr().out)
    assert first_reg["tier"] == "segmented"
    assert first_reg["allow_targets"] == ["macbook/@pub"]
    assert first_reg["quota_bytes"] == 2 * 1024 * 1024

    # Rotate token without passing `--tier`, `--allow-target`, or `--quota-mb`:
    assert cli.run(["hub", "add-device", "winpc", "--dir", str(hdir)]) == 0
    rotated_reg = json.loads(capsys.readouterr().out)
    assert rotated_reg["token"] != first_reg["token"]
    assert rotated_reg["tier"] == "segmented"
    assert rotated_reg["allow_targets"] == ["macbook/@pub"]
    assert rotated_reg["quota_bytes"] == 2 * 1024 * 1024

    hstore = HubStore(hdir, now=clk, device_id="hub")
    try:
        hstore.auth.add_device("macbook", tier="owner")
        hstore.auth.add_device("partner", tier="peer", allow_targets=["macbook/@pub", "winpc/@winw"])
        hstore.auth.add_device("peer2", tier="peer", allow_targets=["macbook/@pub", "macbook/@loc", "winpc/@winw"])

        hstore.publish_presence("macbook", {
            "device": "macbook", "pub_id": "m-p1",
            "sessions": [
                {"address": "@boss", "kind": "claude", "role": "orchestrator", "state": "idle", "expose": "all"},
                {"address": "@pub", "kind": "claude", "role": "worker", "state": "idle", "expose": "all"},
                {"address": "@loc", "kind": "claude", "role": "worker", "state": "idle", "expose": "local"},
                {"address": "@teamw", "kind": "claude", "role": "worker", "state": "idle", "expose": "team"},
            ],
        })
        hstore.publish_presence("winpc", {
            "device": "winpc", "pub_id": "r-p1",
            "sessions": [
                {"address": "@winw", "kind": "codex", "role": "worker", "lead": "peer2/@fakelead", "state": "?"},
            ],
        })

        # #2: Non-owner cannot steal read access to another device's blob merely by naming its SHA-256 in an envelope!
        secret_bytes = b"top secret owner report"
        secret_bm = blob_meta(secret_bytes)
        hstore.put_blob(secret_bm["sha256"], secret_bytes, auth_device="macbook")

        # `partner` tries to send a `file` offer envelope to `winpc/@winw` naming `secret_bm["sha256"]` without uploading it!
        steal_file_env = make_envelope(
            kind="file", from_device="partner", to_device="winpc",
            sender="partner/@p", recipient="winpc/@winw",
            payload={"file": {"id": "abcdef012345", "name": "steal.bin", "bytes": len(secret_bytes),
                              "sha256": secret_bm["sha256"], "task": None}},
            chunks=[secret_bm["sha256"]], ttl_sec=300,
        )
        hstore.push("partner", steal_file_env)
        # Neither `partner` nor `winpc` gains `hub_blob_acl` on `secret_bm`!
        # `partner` gets 403 (`HubForbidden`); `winpc` gets `None` (404 retryable pending `partner` upload, 0 bytes leaked),
        # and 403 once the unfulfilled pending row ages out!
        with pytest.raises(HubForbidden):
            hstore.get_blob(secret_bm["sha256"], auth_device="partner")
        assert hstore.get_blob(secret_bm["sha256"], auth_device="winpc") is None

        # Conversely, when `partner` sends a `file` offer envelope FIRST and THEN uploads its own chunk bytes via `put_blob`,
        # the pending ACL activates for `winpc`!
        legit_bytes = b"legit pre-offered chunk"
        legit_bm = blob_meta(legit_bytes)
        pre_offer_env = make_envelope(
            kind="file", from_device="partner", to_device="winpc",
            sender="partner/@p", recipient="winpc/@winw",
            payload={"file": {"id": "abcdef999999", "name": "legit.bin", "bytes": len(legit_bytes),
                              "sha256": legit_bm["sha256"], "task": None}},
            chunks=[legit_bm["sha256"]], ttl_sec=300,
        )
        hstore.push("partner", pre_offer_env)
        hstore.put_blob(legit_bm["sha256"], legit_bytes, auth_device="partner")
        assert hstore.get_blob(legit_bm["sha256"], auth_device="winpc") == legit_bytes

        # #4: Recipient device prefix in `env["to"]` must match `env["to_device"]`!
        mismatch_env = make_envelope(
            kind="message", from_device="partner", to_device="winpc",
            sender="partner/@p", recipient="macbook/@pub",
            payload={"text": "smuggle across devices"}, ttl_sec=60,
        )
        with pytest.raises(BusError, match="does not belong to to_device"):
            hstore.push("partner", mismatch_env)

        # #5: Hub-addressed `task_create_req` enforces `expose` (`local` / `team`) and `allow_targets` on `payload["to"]`!
        req_expose_local = make_envelope(
            kind="task_create_req", from_device="peer2", to_device="hub",
            sender="peer2/@p", recipient="hub/bus",
            payload={"creator": "peer2/@p", "to": "macbook/@loc", "title": "hit local-only", "body": "", "after": []},
            ttl_sec=300, op_id="op-exp-loc-1",
        )
        with pytest.raises(HubForbidden, match="expose='local'"):
            hstore.push("peer2", req_expose_local)

        req_disallowed_target = make_envelope(
            kind="task_create_req", from_device="partner", to_device="hub",
            sender="partner/@p", recipient="hub/bus",
            payload={"creator": "partner/@p", "to": "macbook/@boss", "title": "hit boss", "body": "", "after": []},
            ttl_sec=300, op_id="op-disallowed-1",
        )
        with pytest.raises(HubForbidden, match="not allowed to target"):
            hstore.push("partner", req_disallowed_target)

        # #6: `peer` tier ALSO enforces `allow_targets` and `expose` on `task_reassign_req`!
        ok_create = make_envelope(
            kind="task_create_req", from_device="partner", to_device="hub",
            sender="partner/@p", recipient="hub/bus",
            payload={"creator": "partner/@p", "to": "macbook/@pub", "title": "valid task", "body": "", "after": []},
            ttl_sec=300, op_id="op-ok-1",
        )
        hstore.push("partner", ok_create)

        bad_reassign = make_envelope(
            kind="task_reassign_req", from_device="partner", to_device="hub",
            sender="partner/@p", recipient="hub/bus",
            payload={"actor": "partner/@p", "to": "macbook/@boss", "force": False},
            task="hub/1", ttl_sec=300, op_id="op-bad-reassign-1",
        )
        with pytest.raises(HubForbidden, match="not allowed to target"):
            hstore.push("partner", bad_reassign)

        bad_reassign_expose = make_envelope(
            kind="task_reassign_req", from_device="peer2", to_device="hub",
            sender="peer2/@p", recipient="hub/bus",
            payload={"actor": "peer2/@p", "to": "macbook/@loc", "force": False},
            task="hub/1", ttl_sec=300, op_id="op-bad-reassign-exp",
        )
        with pytest.raises(HubForbidden, match="expose='local'"):
            hstore.push("peer2", bad_reassign_expose)

        # #7: Non-`owner` device (`peer2`) claiming to be `@lead` of `winpc/@winw` CANNOT cancel or reassign
        # a task created by `macbook` (`owner`-tier lead management is strictly for `owner`-tier devices)!
        mac_task = make_envelope(
            kind="task_create_req", from_device="macbook", to_device="hub",
            sender="macbook/@boss", recipient="hub/bus",
            payload={"creator": "macbook/@boss", "to": "winpc/@winw", "title": "owner task", "body": "", "after": []},
            ttl_sec=300, op_id="op-mac-task-2",
        )
        hstore.push("macbook", mac_task)
        hstore.cleanup()  # syncs presence (`winpc/@winw` lead == `peer2/@fakelead`) into board

        peer_lead_cancel = make_envelope(
            kind="task_cancel_req", from_device="peer2", to_device="hub",
            sender="peer2/@fakelead", recipient="hub/bus",
            payload={"actor": "peer2/@fakelead", "note": "peer trying lead cancel"},
            task="hub/2", ttl_sec=300, op_id="op-peer-cancel-2",
        )
        hstore.push("peer2", peer_lead_cancel)
        with hstore._board_lock:
            # Must NOT be cancelled!
            assert hstore._board.task(2)["state"] == "queued"
    finally:
        hstore.close()


# ---------------------------------------------------------------------------
# Codex Phase 3 Review Regressions (#3, #8 - #15)
# ---------------------------------------------------------------------------

def test_p3_r08_to_r16_ack_correlation_recover_after_reassign_files_readonly_and_cursors(tmp_path, monkeypatch):
    clk = Clock()
    proj = tmp_path / "proj"
    (proj / ".git").mkdir(parents=True)
    (proj / "spec.txt").write_text("attachment specification", encoding="utf-8")
    monkeypatch.chdir(proj)

    # #3: Fail closed when `relay.peers` in config.json is invalid (bad tier, non-dict, non-list allow_targets)!
    bad_root = tmp_path / "bad_peers_bus"
    bad_root.mkdir()
    for bad_peers in (
        "not-a-dict",
        {"dev1": "not-a-dict"},
        {"dev1": {"tier": "superadmin"}},
        {"dev1": {"tier": "bot", "allow_targets": "not-a-list"}},
        {"dev1": {"tier": "peer", "unknown_field": 1}},
    ):
        (bad_root / "config.json").write_text(json.dumps({
            "settings": {"device_id": "macbook", "cross_device": True},
            "relay": {"pathway": "folder", "folder": str(tmp_path / "f"), "peers": bad_peers},
        }), encoding="utf-8")
        with pytest.raises(ValueError):
            Settings.load(bad_root)
        with pytest.raises(ValueError):
            policy.load_peer_policies(bad_root)

    # Set up 2 FolderRelay buses (`macbook` and `gpubox`) to test #8, #9, #10, #11, #12, #15!
    f_dir1 = tmp_path / "sync_f1"
    f_dir2 = tmp_path / "sync_f2"
    f_dir1.mkdir()
    f_dir2.mkdir()

    mac_root = tmp_path / "mac"
    gpu_root = tmp_path / "gpu"
    mac_root.mkdir()
    gpu_root.mkdir()
    (mac_root / "config.json").write_text(json.dumps({
        "settings": {"device_id": "macbook", "cross_device": True},
        "relay": {"pathway": "folder", "folder": str(f_dir1), "encrypt": False},
    }), encoding="utf-8")
    (gpu_root / "config.json").write_text(json.dumps({
        "settings": {"device_id": "gpubox", "cross_device": True},
        "relay": {"pathway": "folder", "folder": str(f_dir1), "encrypt": False},
    }), encoding="utf-8")

    mac = Bus(root=mac_root, now=clk)
    gpu = Bus(root=gpu_root, now=clk)
    r_mac = FolderRelay(f_dir1, device_id="macbook", now=clk)
    r_gpu = FolderRelay(f_dir1, device_id="gpubox", now=clk)

    try:
        monkeypatch.setattr(delivery, "liveness", lambda b, a: True)
        monkeypatch.setattr(delivery, "node_state", lambda b, n: "idle")
        ops.lead(mac, {"kind": "claude", "native_id": "s-mac", "cwd": str(proj), "raw": []}, "boss", deliver=lambda *a: "ok")
        ops.join(mac, {"kind": "claude", "native_id": "s-locw", "cwd": str(proj), "raw": []}, "locw", lead="boss", deliver=lambda *a: "ok")
        ops.join(gpu, {"kind": "codex", "native_id": "00000000-0000-4000-8000-000000000011", "cwd": str(proj), "raw": []}, "w1", lead="none", deliver=lambda *a: "ok")

        # Sync presence so macbook knows `gpubox` supports `files` cap!
        daemon.run_once(gpu, r_gpu, deliver=lambda *a: "ok", run_sweep=False)
        daemon.run_once(mac, r_mac, deliver=lambda *a: "ok", run_sweep=False)

        # #8: Unsolicited/spoofed `ack(ok=False)` with fake `op_id` and `to: macbook/@boss` MUST NOT wake `@boss`!
        ops.inbox(mac, "@boss", ack=True)  # clear @locw join notice
        spoof_ack = make_envelope(
            kind="ack", from_device="gpubox", to_device="macbook",
            sender="gpubox/bus", recipient="macbook/@boss",
            payload={"ok": False, "op_id": "never-sent-op-id", "who": "@boss", "error": "fake error injection"},
            ttl_sec=300,
        )
        r_gpu.push(spoof_ack)
        sync.pull_and_apply(mac, r_mac, deliver=lambda *a: "ok")
        assert mac.inbox("@boss") == []

        # #10: Mirror row at local id=1 MUST NOT have its authority overwritten if someone passes `"macbook/999"` or mirror ref in `after`!
        mir_other, _ = mac.upsert_mirror_task({
            "global_id": "otherdev/1", "authority": "otherdev", "version": 1,
            "title": "foreign mirror", "body": "", "creator": "otherdev/@x",
            "assignee": "macbook/@locw", "owner": None, "state": "done", "note": "", "after": [],
        })
        with pytest.raises(BusError, match="no task"):
            sync.create_remote_task(
                mac, "@boss", "gpubox/@w1", "bad dep ref", "",
                after=[f"macbook/{mir_other['id']}"], authority="hub",
            )
        assert mac.task(mir_other["id"])["authority"] == "otherdev"
        assert mac.task(mir_other["id"])["global_id"] == "otherdev/1"

        # #11 & #12: Create a purely local queued task (bare `user:cli` creator + attachment `spec.txt`) for `@locw`,
        # then reassign it to remote `gpubox/@w1`!
        t_loc = ops.create_task(
            mac, "user:cli", "@locw", "local-to-remote reassign", "see attached spec",
            deliver=lambda *a: "ok", paths=[str(proj / "spec.txt")],
        )
        tid_loc = t_loc["task"]["id"]
        fid_spec = t_loc["files"][0]["id"]
        ops.reassign_task(mac, "user:cli", tid_loc, "gpubox/@w1", deliver=lambda *a: "ok")

        # Creator was qualified to `macbook/user:cli` (#12), and `spec.txt` transfers to `gpubox/@w1` (#11)!
        assert mac.task(tid_loc)["creator"] == "macbook/user:cli"
        for _ in range(3):
            daemon.run_once(mac, r_mac, deliver=lambda *a: "ok", run_sweep=False)
            daemon.run_once(gpu, r_gpu, deliver=lambda *a: "ok", run_sweep=False)
        got_spec = ops.get_file(gpu, "@w1", fid_spec)
        assert Path(got_spec["path"]).read_text(encoding="utf-8") == "attachment specification"

        # And if the local copy of an attachment is already gone on `macbook`, reassigning to another remote peer fails cleanly with BusError!
        t_loc2 = ops.create_task(
            mac, "user:cli", "@locw", "missing copy reassign", "body",
            deliver=lambda *a: "ok", paths=[str(proj / "spec.txt")],
        )
        fid2 = t_loc2["files"][0]["id"]
        files.drop_content(mac, fid2, False)
        with pytest.raises(BusError, match="local copy of attachment"):
            ops.reassign_task(mac, "user:cli", t_loc2["task"]["id"], "gpubox/@w1", deliver=lambda *a: "ok")
        assert mac.task(t_loc2["task"]["id"])["assignee"] == "@locw"  # rolled back cleanly!

        # #9: `bus recover --apply` extending a remote mirror task's lease MUST NOT ack unread task messages in `@w1`'s inbox!
        gid_loc = f"macbook/{tid_loc}"
        ops.claim_task(gpu, "@w1", gid_loc)
        for _ in range(2):
            daemon.run_once(gpu, r_gpu, deliver=lambda *a: "ok", run_sweep=False)
            daemon.run_once(mac, r_mac, deliver=lambda *a: "ok", run_sweep=False)
        # Send an unread follow-up instruction message on task `gid_loc` to `@w1`:
        ops.send_message(mac, "@boss", "gpubox/@w1", "important extra constraint!", task_id=tid_loc, deliver=lambda *a: "ok")
        daemon.run_once(mac, r_mac, deliver=lambda *a: "ok", run_sweep=False)
        daemon.run_once(gpu, r_gpu, deliver=lambda *a: "ok", run_sweep=False)
        assert len(gpu.inbox("@w1")) == 1

        ops.recover(
            gpu, "user:cli", apply=True, wake_active=False,
            live_sessions=[{
                "kind": "codex", "native_id": "00000000-0000-4000-8000-000000000011",
                "cwd": str(proj), "pid": 501, "term_slot": None, "has_token": True,
            }],
            deliver=lambda *a: "ok",
        )
        # Unread task instruction message MUST still be in `@w1`'s inbox (NOT acked by lease extension)!
        assert len(gpu.inbox("@w1")) == 1

        # #15: Changing `relay.folder` in `config.json` resets stale `relay_cursors` (both hot-reload and cold start)
        # so messages waiting in `f_dir2` from offset 0 are read immediately!
        r_gpu.push(make_envelope(
            kind="message", from_device="gpubox", to_device="macbook",
            sender="gpubox/@w1", recipient="macbook/@boss",
            payload={"text": "advance folder 1 cursor past offset 500" + ("!" * 400)}, ttl_sec=300,
        ))
        daemon._sync_relay_location_cursor(mac, "folder", {"pathway": "folder", "folder": str(f_dir1)})
        daemon.run_once(mac, r_mac, relay_name="folder", deliver=lambda *a: "ok", run_sweep=False)
        assert mac.relay_cursor_get("folder") is not None

        r_gpu2 = FolderRelay(f_dir2, device_id="gpubox", now=clk)
        r_gpu2.push(make_envelope(
            kind="message", from_device="gpubox", to_device="macbook",
            sender="gpubox/@w1", recipient="macbook/@boss",
            payload={"text": "message at offset 0 in new folder"}, ttl_sec=300,
        ))
        time.sleep(0.01)
        (mac_root / "config.json").write_text(json.dumps({
            "settings": {"device_id": "macbook", "cross_device": True},
            "relay": {"pathway": "folder", "folder": str(f_dir2), "encrypt": False},
        }), encoding="utf-8")
        r_mac2, _ = daemon.relay_from_config(mac_root)
        daemon.run_loop(mac, r_mac2, relay_name="folder", interval=0.0, max_cycles=1, deliver=lambda *a: "ok")
        assert any("offset 0 in new folder" in m["body"] for m in mac.inbox("@boss"))
    finally:
        mac.close()
        gpu.close()

    # #13 & #14: Local prerequisite orphan/expiry syncs to Hub (`#13`), and `readonly` daemon syncs remote presence despite 403 on publish (`#14`)!
    hdir2 = tmp_path / "hub_r13_14"
    hstore2 = HubStore(hdir2, now=clk, device_id="hub")
    srv2 = make_hub_server(hdir2, host="127.0.0.1", port=0, allow_http=True, now=clk)
    srv2.store.close()
    srv2.store = hstore2
    port2 = srv2.server_address[1]
    th2 = threading.Thread(target=srv2.serve_forever, daemon=True)
    th2.start()

    tok_m2 = hstore2.auth.add_device("macbook", tier="owner")["token"]
    tok_ro2 = hstore2.auth.add_device("observer", tier="readonly")["token"]

    m2_root = tmp_path / "m2_bus"
    ro2_root = tmp_path / "ro2_bus"
    remote.apply_init(remote.plan_init(m2_root, pathway="hub", device_id="macbook", hub_url=f"http://127.0.0.1:{port2}", token=tok_m2, allow_http=True))
    remote.apply_init(remote.plan_init(ro2_root, pathway="hub", device_id="observer", hub_url=f"http://127.0.0.1:{port2}", token=tok_ro2, allow_http=True))

    m2 = Bus(root=m2_root, now=clk)
    ro2 = Bus(root=ro2_root, now=clk)
    r_m2, _ = daemon.relay_from_config(m2_root)
    r_ro2, _ = daemon.relay_from_config(ro2_root)
    try:
        m2.add_node("boss", "claude", "s-b2", "orchestrator", None, cwd=str(proj))
        m2.add_node("deadw", "claude", "s-dead", "worker", "boss", cwd=str(proj))
        # Create local task 1 on m2, claim it as @deadw, then create Hub task `after=[1]` (promotes local task 1 to `macbook/1`)!
        t_prereq = ops.create_task(m2, "@boss", "@deadw", "local prereq", "", deliver=lambda *a: "ok")["task"]
        ops.claim_task(m2, "@deadw", t_prereq["id"])
        ops.create_task(m2, "@boss", "observer/@unused", "dependent on hub", "", after=[t_prereq["id"]], deliver=lambda *a: "ok")
        daemon.run_once(m2, r_m2, deliver=lambda *a: "ok", state_fn=lambda n: "idle", run_sweep=False)

        # #14: `readonly` observer daemon runs `daemon.run_once` -> `publish_local_presence` gets 403, catches it,
        # and still pulls `macbook`'s presence!
        res_ro = daemon.run_once(ro2, r_ro2, deliver=lambda *a: "ok", run_sweep=False)
        assert res_ro["presence_synced"] >= 1
        assert any(r["device"] == "macbook" and r["address"] == "@boss" for r in ro2.remote_sessions_list())

        # #13: Advance past lease on m2 with `@deadw` gone (`liveness=False`) -> `sweep` orphans `macbook/1`
        # and `enqueue_authoritative_sync` includes `"hub"`, so Hub sees `macbook/1` orphaned and marks `hub/1` stuck!
        clk.advance(m2.settings.lease + 50.0)
        sweep.sweep(m2, liveness=lambda a: False if a == "@deadw" else True, deliver=lambda *a: "ok")
        assert m2.task(t_prereq["id"])["state"] == "orphaned"
        daemon.run_once(m2, r_m2, deliver=lambda *a: "ok", run_sweep=False)
        daemon.run_once(m2, r_m2, deliver=lambda *a: "ok", run_sweep=False)
        with hstore2._board_lock:
            hub_mir = hstore2._board.task_by_global_id("macbook/1")
            assert hub_mir is not None and hub_mir["state"] == "orphaned"
            hub_dep = hstore2._board.task_by_global_id("hub/2")
            assert hub_dep is not None and hub_dep["stuck_at"] is not None
    finally:
        r_m2.close()
        r_ro2.close()
        m2.close()
        ro2.close()
        srv2.shutdown()
        srv2.server_close()
        hstore2.close()


def test_p3_codex_confirmation_fixes_01_to_09_hub_acl_bot_expose_team_sync_user_and_attachments(tmp_path):
    """Regression coverage for Codex confirmation-review P1 fixes #1 through #9."""
    import hashlib
    clk = Clock()
    proj = tmp_path / "proj_conf"
    proj.mkdir()
    att_file = proj / "spec.txt"
    att_bytes = b"confidential attachment payload " * 64
    att_file.write_bytes(att_bytes)
    worker_out_file = proj / "partial_result.txt"
    worker_out_file.write_bytes(b"worker partial result for creator only")

    hub_dir = tmp_path / "hub_conf"
    hstore = HubStore(hub_dir, now=clk, device_id="hub", presence_ttl=300.0)
    srv = make_hub_server(hub_dir, host="127.0.0.1", port=0, allow_http=True, now=clk)
    srv.store.close()
    srv.store = hstore
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()

    tok_mac = hstore.auth.add_device("macbook", tier="owner")["token"]
    tok_lead = hstore.auth.add_device("leadbox", tier="owner")["token"]
    tok_srv = hstore.auth.add_device("server", tier="owner")["token"]
    tok_win = hstore.auth.add_device("winbox", tier="peer", allow_targets=["macbook/@open", "macbook/@orch", "macbook/@teamw", "server/*"])["token"]
    tok_other = hstore.auth.add_device("otherpeer", tier="peer")["token"]
    tok_bot = hstore.auth.add_device("ci-bot", tier="bot", allow_targets=["macbook/@open", "macbook/@botworker"])["token"]

    def _init_hub_bus(name: str, dev_id: str, tok: str, peers: dict | None = None) -> tuple[Path, Bus, object]:
        rdir = tmp_path / f"{name}_bus"
        remote.apply_init(remote.plan_init(
            rdir, pathway="hub", device_id=dev_id,
            hub_url=f"http://127.0.0.1:{port}", token=tok, allow_http=True,
        ))
        if peers:
            cfg_p = rdir / "config.json"
            cdata = json.loads(cfg_p.read_text(encoding="utf-8"))
            cdata["relay"]["peers"] = peers
            cfg_p.write_text(json.dumps(cdata), encoding="utf-8")
        b = Bus(root=rdir, now=clk)
        rel, _ = daemon.relay_from_config(rdir)
        return rdir, b, rel

    peer_cfg = {
        "winbox": {"tier": "peer", "allow_targets": ["macbook/@open", "macbook/@orch", "macbook/@teamw", "server/*"]},
        "otherpeer": {"tier": "peer"},
        "ci-bot": {"tier": "bot", "allow_targets": ["macbook/@open", "macbook/@botworker"]},
    }
    _, mac, r_mac = _init_hub_bus("mac_c", "macbook", tok_mac, peers=peer_cfg)
    _, leadb, r_lead = _init_hub_bus("lead_c", "leadbox", tok_lead, peers=peer_cfg)
    _, srvb, r_srv = _init_hub_bus("srv_c", "server", tok_srv, peers=peer_cfg)
    _, winb, r_win = _init_hub_bus("win_c", "winbox", tok_win, peers=peer_cfg)
    _, othb, r_oth = _init_hub_bus("oth_c", "otherpeer", tok_other, peers=peer_cfg)
    _, botb, r_bot = _init_hub_bus("bot_c", "ci-bot", tok_bot, peers=peer_cfg)

    try:
        mac.add_node("orch", "claude", "s-orch", "orchestrator", None, cwd=str(proj), expose="team")
        mac.add_node("open", "claude", "s-open", "worker", "orch", cwd=str(proj), expose="all")
        mac.add_node("botworker", "claude", "s-botw", "worker", "orch", cwd=str(proj), expose="bot")
        mac.add_node("secret", "claude", "s-sec", "worker", "orch", cwd=str(proj), expose="local")
        mac.add_node("teamw", "claude", "s-tw", "worker", None, cwd=str(proj), expose="team")

        leadb.add_node("lead", "claude", "s-rlead", "orchestrator", None, cwd=str(proj))
        srvb.add_node("w1", "claude", "s-sw1", "worker", "leadbox/@lead", cwd=str(proj))
        winb.add_node("w2", "claude", "s-ww2", "worker", None, cwd=str(proj))
        botb.add_node("runner", "claude", "s-brun", "worker", None, cwd=str(proj))

        for b_i, r_i in ((mac, r_mac), (leadb, r_lead), (srvb, r_srv), (winb, r_win), (botb, r_bot)):
            daemon.run_once(b_i, r_i, deliver=lambda *a: "ok", state_fn=lambda n: "idle", run_sweep=False)

        # --- Fix #1: HubStore.get_blob returns retryable None (404) BEFORE chunk upload, and 403 ONLY after upload for non-ACL peer ---
        pending_data = b"chunk-not-uploaded-yet"
        pending_sha = hashlib.sha256(pending_data).hexdigest()
        fid_race = "a1b2c3d4e5f6"
        offer_env = make_envelope(
            kind="file", from_device="macbook", to_device="winbox",
            sender="macbook/@orch", recipient="winbox/@w2",
            payload={"file": {"id": fid_race, "name": "race.txt", "bytes": len(pending_data),
                              "sha256": pending_sha, "task": None}},
            chunks=[pending_sha], ttl_sec=3600,
        )
        r_mac.push(offer_env)
        # Before put_blob: winbox (and even otherpeer) gets None (404 retryable), NOT 403 HubForbidden!
        assert r_win.get_blob(pending_sha) is None
        assert hstore.get_blob(pending_sha, auth_device="winbox") is None
        assert hstore.get_blob(pending_sha, auth_device="otherpeer") is None
        # Now macbook uploads the chunk -> pending ACL activates for winbox (200), while otherpeer gets 403!
        r_mac.put_blob(pending_sha, pending_data)
        assert r_win.get_blob(pending_sha) == pending_data
        with pytest.raises(BusError, match="403"):
            r_oth.get_blob(pending_sha)
        # Pull and ack the race test file on winbox so later pulls start clean.
        daemon.run_once(winb, r_win, deliver=lambda *a: "ok", state_fn=lambda n: "idle", run_sweep=False)

        # --- Fix #2: `bot` restrictions on `task_create_req` (requires target expose='bot' + prefixes title) ---
        bad_bot_task = make_envelope(
            kind="task_create_req", from_device="ci-bot", to_device="hub",
            sender="ci-bot/@runner", recipient="hub/bus",
            payload={"creator": "ci-bot/@runner", "to": "macbook/@open", "title": "run deploy", "body": "hi", "after": []},
            ttl_sec=3600, op_id="op-bot-open-deny",
        )
        with pytest.raises(BusError, match="403"):
            r_bot.push(bad_bot_task)

        ok_bot_task = make_envelope(
            kind="task_create_req", from_device="ci-bot", to_device="hub",
            sender="ci-bot/@runner", recipient="hub/bus",
            payload={"creator": "ci-bot/@runner", "to": "macbook/@botworker", "title": "triage logs", "body": "check", "after": []},
            ttl_sec=3600, op_id="op-bot-ok",
        )
        r_bot.push(ok_bot_task)
        daemon.run_once(mac, r_mac, deliver=lambda *a: "ok", state_fn=lambda n: "idle", run_sweep=False)
        bot_mir = next(t for t in mac.list_tasks() if t.get("assignee") == "macbook/@botworker")
        assert bot_mir["title"].startswith("[UNTRUSTED bot ci-bot] triage logs")
        assert any("[UNTRUSTED bot ci-bot] triage logs" in m["body"] for m in mac.inbox("@botworker"))

        # --- Fix #4: Recipient-confirmed team check for `expose='team'` ---
        # `winbox` self-declares a fake worker whose `lead` points at `macbook/@teamw` (which is a WORKER, not an orchestrator!).
        r_win.publish_presence({
            "sessions": [{"address": "@w2", "kind": "claude", "role": "worker", "lead": "macbook/@teamw", "state": "idle"}],
        })
        spoof_team_msg = make_envelope(
            kind="message", from_device="winbox", to_device="macbook",
            sender="winbox/@w2", recipient="macbook/@teamw",
            payload={"text": "spoofed teammate ping"}, ttl_sec=3600,
        )
        with pytest.raises(BusError, match="403"):
            r_win.push(spoof_team_msg)
        # Conversely, `macbook/@orch` IS an orchestrator (`role='orchestrator', expose='team'`), so joining under it works!
        r_win.publish_presence({
            "sessions": [{"address": "@w2", "kind": "claude", "role": "worker", "lead": "macbook/@orch", "state": "idle"}],
        })
        legit_orch_msg = make_envelope(
            kind="message", from_device="winbox", to_device="macbook",
            sender="winbox/@w2", recipient="macbook/@orch",
            payload={"text": "hello my real orchestrator"}, ttl_sec=3600,
        )
        r_win.push(legit_orch_msg)
        daemon.run_once(mac, r_mac, deliver=lambda *a: "ok", state_fn=lambda n: "idle", run_sweep=False)
        assert any("hello my real orchestrator" in m["body"] for m in mac.inbox("@orch"))

        # --- Fix #3: Offline presence expiry preserves `expose` restrictions on Hub (`hub_node_exposure`) ---
        clk.advance(600.0)
        hstore.cleanup()
        assert "macbook" not in hstore.list_presence()
        # Even while `macbook` is offline, `otherpeer` cannot message `macbook/@secret` (`expose='local'`) or `macbook/@teamw` (`expose='team'`)!
        for hidden_rcpt in ("macbook/@secret", "macbook/@teamw"):
            with pytest.raises(BusError, match="403"):
                r_oth.push(make_envelope(
                    kind="message", from_device="otherpeer", to_device="macbook",
                    sender="otherpeer/@x", recipient=hidden_rcpt,
                    payload={"text": "sneak while asleep"}, ttl_sec=3600,
                ))
            with pytest.raises(BusError, match="403"):
                r_oth.push(make_envelope(
                    kind="task_create_req", from_device="otherpeer", to_device="hub",
                    sender="otherpeer/@x", recipient="hub/bus",
                    payload={"creator": "otherpeer/@x", "to": hidden_rcpt, "title": "sneak task", "body": "", "after": []},
                    ttl_sec=3600, op_id=f"op-offline-{hidden_rcpt[-4:]}",
                ))
        # Re-publish presence after clock advance.
        for b_i, r_i in ((mac, r_mac), (leadb, r_lead), (srvb, r_srv), (winb, r_win)):
            daemon.run_once(b_i, r_i, deliver=lambda *a: "ok", state_fn=lambda n: "idle", run_sweep=False)

        # --- Fix #3 (local enforcement) & Fix #5 (brand-new `task_sync` target/expose enforcement) & Fix #6 (bare `user:cli` qualification) ---
        fold_dir = tmp_path / "folder_conf_3_5_6"
        fold_dir.mkdir()
        m_fold_root = tmp_path / "m_fold_bus"
        p_fold_root = tmp_path / "p_fold_bus"
        for rt, did in ((m_fold_root, "macbook"), (p_fold_root, "peerbox")):
            rt.mkdir()
            (rt / "config.json").write_text(json.dumps({
                "settings": {"device_id": did, "cross_device": True},
                "relay": {
                    "pathway": "folder", "folder": str(fold_dir), "encrypt": False,
                    "peers": {"peerbox": {"tier": "peer", "allow_targets": ["macbook/@allowed"]}},
                },
            }), encoding="utf-8")
        m_fold = Bus(root=m_fold_root, now=clk)
        p_fold = Bus(root=p_fold_root, now=clk)
        rm_fold, _ = daemon.relay_from_config(m_fold_root)
        rp_fold, _ = daemon.relay_from_config(p_fold_root)
        try:
            m_fold.add_node("allowed", "claude", "s-alw", "worker", None, cwd=str(proj), expose="all")
            m_fold.add_node("forbid", "claude", "s-fbd", "worker", None, cwd=str(proj), expose="all")
            m_fold.add_node("loconly", "claude", "s-loc", "worker", None, cwd=str(proj), expose="local")
            m_fold.add_node("teamonly", "claude", "s-tmo", "worker", None, cwd=str(proj), expose="team")

            # Fix #3 local: message to native ID `macbook/claude:s-loc` of `@loconly` (`expose='local'`) is rejected locally!
            rp_fold.push(make_envelope(
                kind="message", from_device="peerbox", to_device="macbook",
                sender="peerbox/@p", recipient="macbook/claude:s-loc",
                payload={"text": "native bypass attempt"}, ttl_sec=3600,
            ))
            # Fix #4 local: self-declared lead pointing to worker `@teamonly` (`role='worker'`) is rejected!
            m_fold.upsert_remote_presence("peerbox", [{"address": "@p", "kind": "claude", "role": "worker", "lead": "macbook/@teamonly"}])
            rp_fold.push(make_envelope(
                kind="message", from_device="peerbox", to_device="macbook",
                sender="peerbox/@p", recipient="macbook/@teamonly",
                payload={"text": "fake team lead attempt"}, ttl_sec=3600,
            ))
            # Fix #5: brand-new `task_sync` from `peerbox` assigning onto `macbook/@forbid` (outside allow_targets)
            # or `macbook/@loconly` (`expose='local'`), even with `to='macbook/bus'`, is rejected!
            rp_fold.push(make_envelope(
                kind="task_sync", from_device="peerbox", to_device="macbook",
                sender="peerbox/bus", recipient="macbook/bus",
                payload={
                    "global_id": "peerbox/1", "authority": "peerbox", "version": 1,
                    "title": "unwanted", "body": "", "creator": "peerbox/@p",
                    "assignee": "macbook/@forbid", "owner": None, "state": "queued", "note": "", "after": [],
                },
                task="peerbox/1", ttl_sec=3600,
            ))
            # Brand-new `task_sync` to `macbook/@allowed` IS accepted!
            rp_fold.push(make_envelope(
                kind="task_sync", from_device="peerbox", to_device="macbook",
                sender="peerbox/bus", recipient="macbook/bus",
                payload={
                    "global_id": "peerbox/2", "authority": "peerbox", "version": 1,
                    "title": "allowed sync", "body": "", "creator": "peerbox/@p",
                    "assignee": "macbook/@allowed", "owner": None, "state": "queued", "note": "", "after": [],
                },
                task="peerbox/2", ttl_sec=3600,
            ))
            # Fix #6: authoritative local user task on `macbook` (`creator='user:cli'`); remote `peerbox` sending
            # `task_cancel_req` with bare `from='user:cli'`, `actor='user:cli'` must NOT match local `user:cli`!
            t_local_u = m_fold.create_task("user:cli", "@allowed", "local user task", "do not let remote user:cli cancel")
            m_fold.set_task_global_id(t_local_u["id"], f"macbook/{t_local_u['id']}", "macbook")
            rp_fold.push(make_envelope(
                kind="task_cancel_req", from_device="peerbox", to_device="macbook",
                sender="user:cli", recipient="macbook/bus",
                payload={"actor": "user:cli", "note": "spoofed bare user:cli cancel"},
                task=f"macbook/{t_local_u['id']}", ttl_sec=3600, op_id="op-bare-user-cancel",
            ))

            res_fold = sync.pull_and_apply(m_fold, rm_fold, deliver=lambda *a: "ok")
            assert m_fold.inbox("@loconly") == []
            assert m_fold.inbox("@teamonly") == []
            assert m_fold.task_by_global_id("peerbox/1") is None
            assert m_fold.task_by_global_id("peerbox/2") is not None
            assert m_fold.task(t_local_u["id"])["state"] == "queued"
            assert res_fold["rejected"] >= 4
        finally:
            m_fold.close()
            p_fold.close()

        # --- Fix #7, #8, #9: Hub-owned task attachments on cross-device reassign, `old_holders` filter, and mirror reassign rejection ---
        # Sync relay_file_max & device_caps so `mac` and `srvb` can stage cross-device files.
        for b_i, r_i in ((mac, r_mac), (leadb, r_lead), (srvb, r_srv), (winb, r_win)):
            daemon.run_once(b_i, r_i, deliver=lambda *a: "ok", state_fn=lambda n: "idle", run_sweep=False)

        ops.create_task(
            mac, "@orch", "server/@w1", "process spec", "Use attached spec",
            paths=files.Outgoing([str(att_file)], str(proj)),
            deliver=lambda *a: "ok",
        )
        # Pump outbox & inbound across mac, hub, server, leadbox.
        for _ in range(2):
            for b_i, r_i in ((mac, r_mac), (srvb, r_srv), (leadb, r_lead), (winb, r_win)):
                daemon.run_once(b_i, r_i, deliver=lambda *a: "ok", state_fn=lambda n: "idle", run_sweep=False)

        srv_mir = next(t for t in srvb.list_tasks() if t["title"] == "process spec")
        hub_gid = srv_mir["global_id"]
        # `task_files` on `mac` is NOT populated from remote `task_sync` snapshots (`has_files` meta tracks attachments instead).
        assert mac.task_file_ids(mac.task_by_global_id(hub_gid)["id"]) == []
        assert mac.meta_get(f"task_has_files:{mac.task_by_global_id(hub_gid)['id']}") == "1"
        fid_spec = next(
            r["id"] for r in mac.db.execute("SELECT id FROM files WHERE name='spec.txt'").fetchall()
        )
        assert Path(ops.get_file(srvb, "@w1", fid_spec)["path"]).read_bytes() == att_bytes

        # Fix #9: Sending `task_reassign_req` directly to non-authoritative mirror `server` (even with `payload.to` on `server`!) is rejected!
        r_mac.push(make_envelope(
            kind="task_reassign_req", from_device="macbook", to_device="server",
            sender="macbook/@orch", recipient="server/bus",
            payload={"actor": "macbook/@orch", "to": "server/@other", "force": False},
            task=hub_gid, ttl_sec=3600, op_id="op-mirror-reassign-reject",
        ))
        res_srv_rej = sync.pull_and_apply(srvb, r_srv, deliver=lambda *a: "ok")
        assert res_srv_rej["rejected"] >= 1
        assert srvb.task_by_global_id(hub_gid)["assignee"] == "server/@w1"

        # Fix #8 + Clean-slate #3B: Reassigning a non-authoritative mirror task with attachments (`has_files`)
        # is refused before mutating `files.recipient` or queueing premature `file` offers, and Hub also refuses
        # raw `task_reassign_req` when Hub lacks local file copies!
        with pytest.raises(BusError, match="cannot reassign remote task .* with attachments"):
            ops.reassign_task(leadb, "@lead", hub_gid, "winbox/@w2", force=True, deliver=lambda *a: "ok")
        with pytest.raises(BusError, match="cannot reassign remote task .* with attachments"):
            ops.reassign_task(mac, "@orch", hub_gid, "winbox/@w2", force=False, deliver=lambda *a: "ok")
        assert files.row(mac, fid_spec)["recipient"] == "server/@w1"  # never pre-mutated!

        r_lead.push(make_envelope(
            kind="task_reassign_req", from_device="leadbox", to_device="hub",
            sender="leadbox/@lead", recipient="hub/bus",
            payload={"actor": "leadbox/@lead", "to": "winbox/@w2", "force": True},
            task=hub_gid, ttl_sec=3600, op_id="op-hub-no-local-copies",
        ))
        with hstore._board_lock:
            assert hstore._board.task_by_global_id(hub_gid)["assignee"] == "server/@w1"

        # Fix #7 + Clean-slate #3A: On an authoritative local task on `mac` where `@open` attached a partial worker
        # file addressed to `@orch` (`partial_result.txt`), reassigning `--force` to remote `winbox/@w2` forwards
        # ONLY `spec.txt` (held by `@open` with a live local copy on disk), NEVER `partial_result.txt`!
        res_loc_att = ops.create_task(
            mac, "@orch", "@open", "local spec task", "use spec",
            paths=files.Outgoing([str(att_file)], str(proj)),
            deliver=lambda *a: "ok",
        )
        loc_tid = res_loc_att["task"]["id"]
        loc_fid_spec = res_loc_att["files"][0]["id"]
        ops.claim_task(mac, "@open", loc_tid)
        res_upd_att = ops.update_task(
            mac, "@open", loc_tid, "blocked", "partial result attached",
            paths=files.Outgoing([str(worker_out_file)], str(proj)),
            deliver=lambda *a: "ok",
        )
        loc_worker_fid = res_upd_att["files"][0]["id"]

        ops.reassign_task(mac, "@orch", loc_tid, "winbox/@w2", force=True, deliver=lambda *a: "ok")
        assert files.row(mac, loc_worker_fid)["recipient"] == "@orch"
        assert files.row(mac, loc_fid_spec)["recipient"] == "winbox/@w2"
        for _ in range(2):
            for b_i, r_i in ((mac, r_mac), (winb, r_win)):
                daemon.run_once(b_i, r_i, deliver=lambda *a: "ok", state_fn=lambda n: "idle", run_sweep=False)
        assert Path(ops.get_file(winb, "@w2", loc_fid_spec)["path"]).read_bytes() == att_bytes
        assert files.row(winb, loc_worker_fid) is None
    finally:
        for rel in (r_mac, r_lead, r_srv, r_win, r_oth, r_bot):
            rel.close()
        for b_i in (mac, leadb, srvb, winb, othb, botb):
            b_i.close()
        srv.shutdown()
        srv.server_close()
        hstore.close()


def test_p3_codex_confirmation_fixes_10_to_17_deps_resume_claim_validation_win_peb_wsl_and_faults(tmp_path, monkeypatch):
    """Regression coverage for Codex confirmation-review P2 fixes #10 through #17."""
    import ast
    import ctypes
    import hashlib
    from agent_bus import doctor, servers
    from agent_bus.envelope import validate_envelope
    from agent_bus.oslayer import windows as win_os

    clk = Clock()

    # --- Fix #10 & #11: Authority check on numeric `after` fallback + global string refs in `Bus.deps_state()` ---
    b_root = tmp_path / "deps_bus"
    b_root.mkdir()
    (b_root / "config.json").write_text(json.dumps({
        "settings": {"device_id": "macbook", "cross_device": True},
    }), encoding="utf-8")
    b = Bus(root=b_root, now=clk)
    try:
        b.add_node("w1", "claude", "s-w1", "worker", None)
        b.add_node("w2", "claude", "s-w2", "worker", None)
        # Insert mirror task at local id=1 belonging to `laptop/1`!
        mir1, _ = b.upsert_mirror_task({
            "global_id": "laptop/1", "authority": "laptop", "version": 1,
            "title": "remote task", "body": "", "creator": "laptop/@boss",
            "assignee": "macbook/@w1", "owner": None, "state": "queued", "note": "", "after": ["hub/99"],
        })
        assert mir1["id"] == 1
        # Fix #10: `after=["macbook/1"]` and `ops._resolve_task_ref(b, "macbook/1")` must NOT resolve to mirror row 1!
        with pytest.raises(BusError, match="no task macbook/1"):
            b.create_task("@w1", "@w2", "bad dep fallback", "", after=["macbook/1"])
        with pytest.raises(BusError, match="no task macbook/1"):
            ops.read_task(b, "@w1", "macbook/1")

        # Fix #11: `deps_state` on mirror task with unseen string ref `"hub/99"` returns `"waiting"` (NOT `"broken"`)!
        st_wait, ids_wait = b.deps_state(mir1)
        assert st_wait == "waiting" and ids_wait == ["hub/99"]
        # Once `"hub/99"` arrives as `"done"`, `deps_state(mir1)` returns `("ready", [])`; if `"failed"`, `("broken", ["hub/99"])`!
        b.upsert_mirror_task({
            "global_id": "hub/99", "authority": "hub", "version": 1,
            "title": "prereq", "body": "", "creator": "hub/bus",
            "assignee": "macbook/@w1", "owner": "macbook/@w1", "state": "done", "note": "ok", "after": [],
        })
        assert b.deps_state(mir1) == ("ready", [])
        b.upsert_mirror_task({
            "global_id": "hub/99", "authority": "hub", "version": 2,
            "title": "prereq", "body": "", "creator": "hub/bus",
            "assignee": "macbook/@w1", "owner": "macbook/@w1", "state": "failed", "note": "boom", "after": [],
        })
        assert b.deps_state(mir1) == ("broken", ["hub/99"])

        # --- Fix #13: `sync.claim_remote_task` validates mirror `state` and `assignee` before acking or queueing ---
        mir2, _ = b.upsert_mirror_task({
            "global_id": "hub/50", "authority": "hub", "version": 1,
            "title": "only for w1", "body": "steps", "creator": "laptop/@boss",
            "assignee": "macbook/@w1", "owner": None, "state": "queued", "note": "", "after": [],
        })
        wake_m = b.add_message("laptop/@boss", "@w1", '[bus from laptop/@boss task hub/50] New task hub/50: only for w1.',
                               task_id=mir2["id"], task_ref="hub/50")
        with pytest.raises(BusError, match="assigned to macbook/@w1"):
            ops.claim_task(b, "@w2", "hub/50")
        assert b.outbox_due() == []
        assert b.message(wake_m["id"])["state"] == "queued"

        # Mark mirror cancelled -> even `@w1` cannot enqueue a stale `task_claim_req`!
        b.upsert_mirror_task({
            "global_id": "hub/50", "authority": "hub", "version": 2,
            "title": "only for w1", "body": "steps", "creator": "laptop/@boss",
            "assignee": "macbook/@w1", "owner": None, "state": "cancelled", "note": "stop", "after": [],
        })
        with pytest.raises(BusError, match="not queued"):
            ops.claim_task(b, "@w1", "hub/50")
        assert b.outbox_due() == []
    finally:
        b.close()

    # --- Fix #12: `files.resume_receiving()` re-checks active peer policy & local `expose` ---
    f_dir = tmp_path / "resume_pol_folder"
    f_dir.mkdir()
    rx_root = tmp_path / "rx_pol_bus"
    tx_root = tmp_path / "tx_pol_bus"
    for rt, did in ((rx_root, "macbook"), (tx_root, "peerbox")):
        rt.mkdir()
        (rt / "config.json").write_text(json.dumps({
            "settings": {"device_id": did, "cross_device": True},
            "relay": {"pathway": "folder", "folder": str(f_dir), "encrypt": False},
        }), encoding="utf-8")
    rx_b = Bus(root=rx_root, now=clk)
    tx_b = Bus(root=tx_root, now=clk)
    r_rx, _ = daemon.relay_from_config(rx_root)
    r_tx, _ = daemon.relay_from_config(tx_root)
    try:
        rx_b.add_node("dest", "claude", "s-dest", "worker", None)
        c1 = b"A" * files.FILE_CHUNK
        c2 = b"B" * 1024
        whole = c1 + c2
        sha1 = hashlib.sha256(c1).hexdigest()
        sha2 = hashlib.sha256(c2).hexdigest()
        sha_all = hashlib.sha256(whole).hexdigest()
        r_tx.put_blob(sha1, c1)  # Only chunk 1 uploaded initially -> enters `state='receiving'`!
        r_tx.push(make_envelope(
            kind="file", from_device="peerbox", to_device="macbook",
            sender="peerbox/@p", recipient="macbook/@dest",
            payload={"file": {"id": "f00baa112233", "name": "twochunk.bin", "bytes": len(whole),
                              "sha256": sha_all, "task": None}},
            chunks=[sha1, sha2], ttl_sec=3600,
        ))
        sync.pull_and_apply(rx_b, r_rx, deliver=lambda *a: "ok")
        assert files.row(rx_b, "f00baa112233")["state"] == "receiving"

        # Now chunk 2 arrives, AND local `@dest` tightens `expose='local'` (with `peerbox` configured as `tier='peer'`)!
        r_tx.put_blob(sha2, c2)
        rx_b.set_node("dest", expose="local")
        res_resumed = sync.pull_and_apply(
            rx_b, r_rx, deliver=lambda *a: "ok",
            peer_policies={"peerbox": {"tier": "peer", "allow_targets": []}},
        )
        assert res_resumed["rejected"] == 1
        assert files.row(rx_b, "f00baa112233")["state"] == "refused"
    finally:
        rx_b.close()
        tx_b.close()

    # --- Fix #14: Validate `task_sync` participant types ---
    for bad_field, bad_val in (("assignee", 12345), ("owner", ["not-a-str"]), ("body", 99), ("note", {"x": 1})):
        bad_sync = {
            "v": 1, "id": "env-bad-ts", "kind": "task_sync",
            "from_device": "peerbox", "to_device": "macbook",
            "from": "peerbox/bus", "to": "macbook/bus",
            "ts": 1700000000.0, "ttl_sec": 3600, "task": "peerbox/1",
            "payload": {
                "global_id": "peerbox/1", "authority": "peerbox", "version": 1,
                "title": "t", "body": "", "creator": "peerbox/@c",
                "assignee": "macbook/@w", "owner": None, "state": "queued", "note": "",
                bad_field: bad_val,
            },
        }
        with pytest.raises(BusError):
            validate_envelope(bad_sync)

    # --- Fix #15: Windows PEB `CommandLine` reader + `servers.py` guard when args are unreadable ---
    now_ft = int(time.time() * 10_000_000) + win_os.EPOCH_AS_FILETIME
    want_cmd = r'"C:\Python312\python.exe" -P -m agent_bus.mcp_server --agent codex'
    cmd_bytes = want_cmd.encode("utf-16-le")
    ptr_sz = ctypes.sizeof(ctypes.c_void_p)
    params_off = 0x20 if ptr_sz == 8 else 0x10
    cmd_off = 0x70 if ptr_sz == 8 else 0x40
    FAKE_PEB = 0x1000_0000
    FAKE_PARAMS = 0x2000_0000
    FAKE_CMD_BUF = 0x3000_0000

    class FakeNtPeb:
        def NtQueryInformationProcess(self, h, cls_id, pbi_ptr, pbi_sz, ret_ptr):
            if h != 200 + 2500:
                return -1  # simulate unreadable command line on pid 2600
            pbi = ctypes.cast(pbi_ptr, ctypes.POINTER(win_os._PROCESS_BASIC_INFORMATION)).contents
            pbi.PebBaseAddress = FAKE_PEB
            return 0

    class FakeK32Peb:
        def __init__(self, rows):
            self._rows = rows
            self._idx = 0

        def CreateToolhelp32Snapshot(self, flags, pid):
            self._idx = 0
            return 77

        def Process32FirstW(self, snap, pe_ptr):
            return self._next(pe_ptr)

        def Process32NextW(self, snap, pe_ptr):
            return self._next(pe_ptr)

        def _next(self, pe_ptr):
            if self._idx >= len(self._rows):
                return False
            pid, ppid, exe, _ = self._rows[self._idx]
            self._idx += 1
            pe = ctypes.cast(pe_ptr, ctypes.POINTER(win_os.PROCESSENTRY32W)).contents
            pe.th32ProcessID = pid
            pe.th32ParentProcessID = ppid
            pe.szExeFile = exe
            return True

        def GetSystemTimeAsFileTime(self, ft_ptr):
            ctypes.cast(ft_ptr, ctypes.POINTER(win_os.FILETIME)).contents.value = now_ft

        def OpenProcess(self, access, inherit, pid):
            return 200 + pid

        def GetProcessTimes(self, h, c_ptr, e_ptr, k_ptr, u_ptr):
            ctypes.cast(c_ptr, ctypes.POINTER(win_os.FILETIME)).contents.value = now_ft - 30 * 10_000_000
            return True

        def QueryFullProcessImageNameW(self, h, flags, buf, sz_ptr):
            row = next((r for r in self._rows if 200 + r[0] == h), None)
            if not row:
                return False
            buf.value = row[3]
            ctypes.cast(sz_ptr, ctypes.POINTER(win_os.DWORD)).contents.value = len(row[3])
            return True

        def ReadProcessMemory(self, h, addr_vp, dst_ptr, size, nread_ptr):
            if h != 200 + 2500:
                return False
            addr = addr_vp.value if isinstance(addr_vp, ctypes.c_void_p) else int(addr_vp)
            if addr == FAKE_PEB + params_off:
                val = ctypes.c_void_p(FAKE_PARAMS)
                ctypes.memmove(dst_ptr, ctypes.byref(val), size)
            elif addr == FAKE_PARAMS + cmd_off:
                us = win_os._UNICODE_STRING(Length=len(cmd_bytes), MaximumLength=len(cmd_bytes) + 2, Buffer=FAKE_CMD_BUF)
                ctypes.memmove(dst_ptr, ctypes.byref(us), size)
            elif addr == FAKE_CMD_BUF:
                src_buf = ctypes.create_string_buffer(cmd_bytes, len(cmd_bytes))
                ctypes.memmove(dst_ptr, src_buf, len(cmd_bytes))
            else:
                return False
            ctypes.cast(nread_ptr, ctypes.POINTER(win_os.ULONG_PTR)).contents.value = size
            return True

        def CloseHandle(self, h):
            return True

    monkeypatch.setattr(win_os, "ntdll", FakeNtPeb)
    # Case A: Same-user python.exe (pid 2500) has readable PEB CommandLine, while unrelated svchost.exe (pid 2600) does not -> mcp_servers() finds pid 2500!
    monkeypatch.setattr(win_os, "kernel32", lambda: FakeK32Peb([
        (2500, 900, "python.exe", r"C:\Python312\python.exe"),
        (2600, 4, "svchost.exe", r"C:\Windows\System32\svchost.exe"),
    ]))
    pl_peb = win_os.process_list()
    by_p = {r[0]: r for r in pl_peb}
    assert by_p[2500][3] == want_cmd
    assert getattr(by_p[2500][3], "has_args", True) is True
    assert getattr(by_p[2600][3], "has_args", True) is False

    monkeypatch.setattr(servers.oslayer, "process_list", lambda: pl_peb)
    found_mcp = servers.mcp_servers()
    assert found_mcp is not None and len(found_mcp) == 1 and found_mcp[0]["pid"] == 2500 and found_mcp[0]["agent"] == "codex"

    # Case B: A `python.exe` process has unreadable PEB CommandLine (`has_args == False`) -> `mcp_servers()` and `service_processes()` return `None` instead of false `[]` (`0 old`)!
    monkeypatch.setattr(win_os, "kernel32", lambda: FakeK32Peb([
        (2700, 900, "python.exe", r"C:\Python312\python.exe"),
    ]))
    pl_unreadable_py = win_os.process_list()
    assert getattr(pl_unreadable_py[0][3], "has_args", True) is False
    monkeypatch.setattr(servers.oslayer, "process_list", lambda: pl_unreadable_py)
    assert servers.mcp_servers() is None
    assert servers.service_processes() is None

    # --- Fix #16: `doctor.check_filesystem` normalizes Windows backslashes / drive letters when `platform='linux'` ---
    mnt_file = tmp_path / "mounts_win_host"
    mnt_file.write_text("rootfs / ext4 rw 0 0\nC:\\134 /mnt/c drvfs rw 0 0\n", encoding="utf-8")
    fs_res = doctor.check_filesystem(r"C:\mnt\c\Users\rad\.agent-bus", mounts_path=mnt_file, platform="linux")
    assert len(fs_res) == 1 and fs_res[0]["ok"] is False and "drvfs" in fs_res[0]["detail"]

    # --- Fix #17: Every fault anchor in `tools/fault_check.py` matches `count == 1` against current source files ---
    repo_root = Path(__file__).resolve().parent.parent
    fc_src = (repo_root / "tools" / "fault_check.py").read_text(encoding="utf-8")
    fc_tree = ast.parse(fc_src)
    fault_list = None
    for node in fc_tree.body:
        if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "F" for t in node.targets):
            fault_list = eval(
                compile(ast.Expression(node.value), "<fault_check>", "eval"),
                {"NULL": '__import__("contextlib").nullcontext()'},
            )
            break
    assert fault_list and len(fault_list) >= 480
    for entry in fault_list:
        fname = entry[0]
        edits = entry[1] if len(entry) == 3 else [entry[1:4]]
        for rel_p, old_s, _new_s in edits:
            cur_txt = (repo_root / rel_p).read_text(encoding="utf-8")
            assert cur_txt.count(old_s) == 1, f"fault_check {fname!r} in {rel_p}: count={cur_txt.count(old_s)}"


def test_p3_codex_clean_slate_review_fixes_01_to_09(tmp_path):
    """Regression coverage for all 11 Codex clean-slate review edge cases (items #1 through #9)."""
    import hashlib
    from agent_bus.envelope import validate_envelope

    clk = Clock()
    proj = tmp_path / "proj_cs"
    proj.mkdir()
    secret_f = proj / "private_notes.txt"
    secret_f.write_text("top-secret-local-only", encoding="utf-8")

    # --- Item #1 (P1 + P2 #9) & Item #2 (P1):
    #     - Remote `task_sync` snapshots and task bodies NEVER populate `task_files` auth rows!
    #     - `_task_snapshot` omits 32-ID `"files"` array (`has_files: True` scales past >32 attachments)!
    #     - `task_sync` changing `assignee` on an existing mirror enforces `allow_targets` & local `expose`! ---
    fdir = tmp_path / "cs_folder"
    fdir.mkdir()
    m_root = tmp_path / "cs_mac"
    p_root = tmp_path / "cs_peer"
    for rt, did in ((m_root, "macbook"), (p_root, "peerbox")):
        rt.mkdir()
        (rt / "config.json").write_text(json.dumps({
            "settings": {"device_id": did, "cross_device": True},
            "relay": {
                "pathway": "folder", "folder": str(fdir), "encrypt": False,
                "peers": {"peerbox": {"tier": "peer", "allow_targets": ["macbook/@allowed"]}},
            },
        }), encoding="utf-8")
    m_bus = Bus(root=m_root, now=clk)
    p_bus = Bus(root=p_root, now=clk)
    rm, _ = daemon.relay_from_config(m_root)
    rp, _ = daemon.relay_from_config(p_root)
    try:
        m_bus.add_node("boss", "claude", "s-boss", "orchestrator", None, cwd=str(proj))
        m_bus.add_node("priv", "claude", "s-priv", "worker", "boss", cwd=str(proj), expose="local")
        m_bus.add_node("allowed", "claude", "s-alw", "worker", "boss", cwd=str(proj), expose="all")
        m_bus.add_node("forbid", "claude", "s-fbd", "worker", "boss", cwd=str(proj), expose="all")

        # Create a genuine local unbound file sent from `@boss` to `@priv`.
        sent_priv = ops.send_message(
            m_bus, "@boss", "@priv", "private doc",
            paths=files.Outgoing([str(secret_f)], str(proj)),
            deliver=lambda *a: "ok",
        )
        secret_fid = sent_priv["files"][0]["id"]

        # Attacker on `peerbox` sends `task_sync` v1 assigned to `macbook/@allowed` naming `secret_fid` in both
        # `files` and `body` -> must NOT populate `task_files` or authorize `@allowed` to read `secret_fid`!
        rp.push(make_envelope(
            kind="task_sync", from_device="peerbox", to_device="macbook",
            sender="peerbox/bus", recipient="macbook/@allowed",
            payload={
                "global_id": "peerbox/77", "authority": "peerbox", "version": 1,
                "title": "steal file",
                "body": f"Files:\n- {secret_fid} private_notes.txt (21 B, sha256 000000000000)",
                "creator": "peerbox/@evil", "assignee": "macbook/@allowed",
                "owner": None, "state": "queued", "note": "", "after": [],
                "files": [secret_fid], "has_files": True,
            },
            task="peerbox/77", ttl_sec=3600,
        ))
        sync.pull_and_apply(m_bus, rm, deliver=lambda *a: "ok")
        mir77 = m_bus.task_by_global_id("peerbox/77")
        assert mir77 is not None
        assert m_bus.task_file_ids(mir77["id"]) == []
        with pytest.raises(BusError):
            ops.get_file(m_bus, "@allowed", secret_fid)

        # Item #2: Now `peerbox` sends `task_sync` v2 & v3 on the ALREADY-EXISTING mirror `peerbox/77`,
        # attempting to change `assignee` to `macbook/@forbid` (outside `allow_targets`) and `macbook/@priv` (`expose='local'`),
        # even while keeping envelope `to='macbook/@allowed'`! Both must be rejected!
        for ver_n, bad_asg in ((2, "macbook/@forbid"), (3, "macbook/@priv")):
            rp.push(make_envelope(
                kind="task_sync", from_device="peerbox", to_device="macbook",
                sender="peerbox/bus", recipient="macbook/@allowed",
                payload={
                    "global_id": "peerbox/77", "authority": "peerbox", "version": ver_n,
                    "title": "reassign sneak", "body": "", "creator": "peerbox/@evil",
                    "assignee": bad_asg, "owner": None, "state": "queued", "note": "", "after": [],
                },
                task="peerbox/77", ttl_sec=3600,
            ))
        res_v23 = sync.pull_and_apply(m_bus, rm, deliver=lambda *a: "ok")
        assert res_v23["rejected"] == 2
        assert m_bus.task_by_global_id("peerbox/77")["assignee"] == "macbook/@allowed"

        # Item #1 (>32 cumulative attachments): authoritative task with 40 `task_files` IDs builds a valid `task_sync`!
        t_many = m_bus.create_task("@boss", "@allowed", "many files", "")
        m_bus.set_task_global_id(t_many["id"], f"macbook/{t_many['id']}", "macbook")
        m_bus.add_task_files(t_many["id"], [f"{i:012x}" for i in range(40)])
        snap_many = sync._task_snapshot(m_bus, m_bus.task(t_many["id"]))
        assert snap_many.get("has_files") is True and "files" not in snap_many
        validate_envelope(make_envelope(
            kind="task_sync", from_device="macbook", to_device="peerbox",
            sender="macbook/bus", recipient="peerbox/bus",
            payload=snap_many, task=snap_many["global_id"], ttl_sec=3600,
        ))

        # Item #3A: `reassign_task_files` NEVER reuses an outbound `sent`/`fetched` row whose local copy on disk is gone!
        t_out_gone = m_bus.create_task("@boss", "@allowed", "gone outbound copy", "")
        fid_gone = "deadbeef0001"
        files._insert(
            m_bus, id=fid_gone, direction="out", device="peerbox", sender="@boss", recipient="@allowed",
            name="gone.bin", bytes=10, sha256="a" * 64, chunks=json.dumps(["a" * 64]),
            task=f"local/{t_out_gone['id']}", state="sent", created_at=clk(), expires_at=clk() + 3600,
        )
        m_bus.add_task_files(t_out_gone["id"], [fid_gone])
        m_bus.meta_set("device_caps:peerbox", json.dumps([files.CAP]))
        m_bus.meta_set("relay_file_max", "-1")
        with pytest.raises(BusError, match="local copy of attachment .* is missing"):
            files.reassign_task_files(m_bus, m_bus.task(t_out_gone["id"]), "peerbox/@w")
    finally:
        m_bus.close()
        p_bus.close()

    # --- Item #4 (P1), Item #5 (P1), Item #7 (P2), Item #8 (P2): Hub prerequisite sync with `extra_device`,
    #     temporarily closed (`state is None`) `hub_node_exposure`, deduplicated hash pending ACL `404`,
    #     and `token_file` hot-reload in `daemon.run_loop`! ---
    hdir = tmp_path / "cs_hub"
    hstore = HubStore(hdir, now=clk, device_id="hub", presence_ttl=300.0)
    srv = make_hub_server(hdir, host="127.0.0.1", port=0, allow_http=True, now=clk)
    srv.store.close()
    srv.store = hstore
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()

    tok_m = hstore.auth.add_device("macbook", tier="owner")["token"]
    tok_s = hstore.auth.add_device("server", tier="owner")["token"]
    tok_p1 = hstore.auth.add_device("peer1", tier="peer")["token"]
    tok_p2 = hstore.auth.add_device("peer2", tier="peer")["token"]
    tok_p3 = hstore.auth.add_device("peer3", tier="peer")["token"]

    hm_root = tmp_path / "hm_bus"
    hs_root = tmp_path / "hs_bus"
    hp1_root = tmp_path / "hp1_bus"
    hp2_root = tmp_path / "hp2_bus"
    hp3_root = tmp_path / "hp3_bus"
    for rdir, did, tk in (
        (hm_root, "macbook", tok_m),
        (hs_root, "server", tok_s),
        (hp1_root, "peer1", tok_p1),
        (hp2_root, "peer2", tok_p2),
        (hp3_root, "peer3", tok_p3),
    ):
        remote.apply_init(remote.plan_init(
            rdir, pathway="hub", device_id=did,
            hub_url=f"http://127.0.0.1:{port}", token=tk, allow_http=True,
        ))
    hm = Bus(root=hm_root, now=clk)
    hs = Bus(root=hs_root, now=clk)
    rm_h, _ = daemon.relay_from_config(hm_root)
    rs_h, _ = daemon.relay_from_config(hs_root)
    rp1_h, _ = daemon.relay_from_config(hp1_root)
    rp2_h, _ = daemon.relay_from_config(hp2_root)
    rp3_h, _ = daemon.relay_from_config(hp3_root)
    try:
        hm.add_node("boss", "claude", "s-hboss", "orchestrator", None, expose="all")
        hm.add_node("closedpriv", "claude", "s-hclosed", "worker", "boss", expose="local")
        hs.add_node("sw", "claude", "s-hsw", "worker", None, expose="all")

        # Item #5: `@closedpriv` has `state_fn -> None` (terminal closed, NOT removed from `nodes`!), while `@boss` is live.
        sync.publish_local_presence(hm, rm_h, state_fn=lambda n: None if n["name"] == "closedpriv" else "idle")
        # Even though `@closedpriv` was omitted from `sessions` AND after presence expires, Hub remembers `expose='local'`!
        clk.advance(600.0)
        hstore.cleanup()
        with pytest.raises(BusError, match="403"):
            rp1_h.push(make_envelope(
                kind="message", from_device="peer1", to_device="macbook",
                sender="peer1/@p", recipient="macbook/@closedpriv",
                payload={"text": "closed terminal bypass"}, ttl_sec=3600,
            ))

        # Item #4: Authoritative task `macbook/1` on `hm` assigned to `server/@sw`, used as prerequisite `after=['macbook/1']`
        # on Hub task `hub/1`! When `server/@sw` finishes `macbook/1` via `task_update_req` (which passes `extra_device='server'`
        # to `enqueue_authoritative_sync`), `hm` MUST ALSO send `task_sync` to `hub` so `hub/1` starts!
        t_pre = sync.create_remote_task(hm, "@boss", "server/@sw", "remote prereq on mac", "")
        ops.create_task(hm, "@boss", "server/@sw", "hub dependent", "", after=[t_pre["id"]], deliver=lambda *a: "ok")
        for _ in range(2):
            daemon.run_once(hm, rm_h, deliver=lambda *a: "ok", state_fn=lambda n: "idle", run_sweep=False)
            daemon.run_once(hs, rs_h, deliver=lambda *a: "ok", state_fn=lambda n: "idle", run_sweep=False)
        ops.claim_task(hs, "@sw", t_pre["global_id"])
        ops.update_task(hs, "@sw", t_pre["global_id"], "done", "prereq finished", deliver=lambda *a: "ok")
        for _ in range(3):
            daemon.run_once(hs, rs_h, deliver=lambda *a: "ok", state_fn=lambda n: "idle", run_sweep=False)
            daemon.run_once(hm, rm_h, deliver=lambda *a: "ok", state_fn=lambda n: "idle", run_sweep=False)
        with hstore._board_lock:
            assert hstore._board.task_by_global_id(t_pre["global_id"])["state"] == "done"
            hub_dep_row = next(t for t in hstore._board.list_tasks() if t["title"] == "hub dependent")
            assert hub_dep_row["woken_at"] is not None

        # Item #7: Deduplicated blob hash race — `macbook` already uploaded `dup_data` (`dup_sha` exists in `hub_blobs`).
        # `peer1` offers a file with the same `dup_sha` to `peer2` (creating `hub_pending_blob_acl`).
        # Before `peer1` uploads `dup_sha`, `peer2` gets retryable `None` (`404`, no bytes leaked and no permanent `403`!),
        # while `peer3` (no pending grant) gets `403`! Once `peer1` uploads `dup_sha`, `peer2` gets `dup_data`!
        dup_data = b"shared-template-bytes-12345"
        dup_sha = hashlib.sha256(dup_data).hexdigest()
        rm_h.put_blob(dup_sha, dup_data)
        rp1_h.push(make_envelope(
            kind="file", from_device="peer1", to_device="peer2",
            sender="peer1/@p1", recipient="peer2/@p2",
            payload={"file": {"id": "112233445566", "name": "dup.txt", "bytes": len(dup_data),
                              "sha256": dup_sha, "task": None}},
            chunks=[dup_sha], ttl_sec=3600,
        ))
        assert rp2_h.get_blob(dup_sha) is None  # 404 retryable, NOT 403 and NOT prematurely leaking bytes!
        with pytest.raises(BusError, match="403"):
            rp3_h.get_blob(dup_sha)
        rp1_h.put_blob(dup_sha, dup_data)
        assert rp2_h.get_blob(dup_sha) == dup_data

        # Item #8: Rotating `relay.token` at the same `token_file` path without touching `config.json` triggers
        # automatic `HubRelay` rebuild in `daemon.run_loop`!
        bad_start_relay = HubRelay(url=f"http://127.0.0.1:{port}", token="revoked-old-token", allow_http=True)
        tok_m_rotated = hstore.auth.add_device("macbook")["token"]
        tok_file = hm_root / "relay.token"
        # Ensure mtime/size changes on disk after run_loop reads initial sig:
        tok_file.write_text("revoked-old-token\n", encoding="utf-8")
        orig_stat = daemon._secret_file_sig

        calls_n = [0]

        def _rotate_on_cycle(root_arg, rcfg_arg):
            calls_n[0] += 1
            if calls_n[0] == 2:
                tok_file.write_text(tok_m_rotated + "   \n", encoding="utf-8")
            return orig_stat(root_arg, rcfg_arg)

        daemon._secret_file_sig = _rotate_on_cycle
        try:
            loop_res = daemon.run_loop(hm, bad_start_relay, interval=0.0, max_cycles=1, deliver=lambda *a: "ok")
        finally:
            daemon._secret_file_sig = orig_stat
            bad_start_relay.close()
        assert loop_res["cycles"] == 1 and loop_res["offline_cycles"] == 0 and loop_res["last"]["offline"] is False
    finally:
        for rel in (rm_h, rs_h, rp1_h, rp2_h, rp3_h):
            rel.close()
        hm.close()
        hs.close()
        srv.shutdown()
        srv.server_close()
        hstore.close()

    # --- Item #6 (P1): `validate_envelope` rejects malformed `after` dependency arrays ---
    for bad_after in ("not-a-list", [True], [0], [-3], ["bare"], ["BAD_DEV/1"], [{"id": 1}], ["hub/1"] * 65):
        with pytest.raises(BusError):
            validate_envelope({
                "v": 1, "id": "env-bad-after-1", "op_id": "op-1", "kind": "task_create_req",
                "from_device": "macbook", "to_device": "hub", "from": "macbook/@b", "to": "hub/bus",
                "ts": 1750000000.0, "ttl_sec": 3600, "task": None,
                "payload": {"creator": "macbook/@b", "to": "server/@w", "title": "t", "after": bad_after},
            })
        with pytest.raises(BusError):
            validate_envelope({
                "v": 1, "id": "env-bad-after-2", "kind": "task_sync",
                "from_device": "hub", "to_device": "macbook", "from": "hub/bus", "to": "macbook/bus",
                "ts": 1750000000.0, "ttl_sec": 3600, "task": "hub/1",
                "payload": {
                    "global_id": "hub/1", "authority": "hub", "version": 1,
                    "title": "t", "creator": "macbook/@b", "state": "queued", "after": bad_after,
                },
            })

    # --- Item #9 (P2): Windows `verify_icacls_output` rejects `<OTHERDOMAIN>\<USERNAME>` mismatch ---
    other_dom_acl = (
        "C:\\Users\\alice\\.agent-bus NT AUTHORITY\\SYSTEM:(OI)(CI)(F)\n"
        "                            OTHERDOMAIN\\alice:(OI)(CI)(F)\n"
    )
    ok_other, det_other = win_os.verify_icacls_output(
        other_dom_acl, current_user="alice", current_domain="MYDOMAIN",
    )
    assert ok_other is False and "OTHERDOMAIN\\alice" in det_other

    same_dom_acl = (
        "C:\\Users\\alice\\.agent-bus NT AUTHORITY\\SYSTEM:(OI)(CI)(F)\n"
        "                            MYDOMAIN\\alice:(OI)(CI)(F)\n"
    )
    ok_same, _ = win_os.verify_icacls_output(
        same_dom_acl, current_user="alice", current_domain="MYDOMAIN",
    )
    assert ok_same is True


def test_p3_codex_postfix_verification_fixes_01_to_09(tmp_path, monkeypatch):
    """Regression coverage for all 9 Codex post-fix verification edge cases (#1 through #9)."""
    from agent_bus import servers

    clk = Clock()
    proj = tmp_path / "proj_pf"
    proj.mkdir()
    f_sample = proj / "sample.txt"
    f_sample.write_text("concurrent upload vs local reassign", encoding="utf-8")

    # --- #1: Strip `node_exposures` from presence responses (`HubStore` & `policy.filter_presence_for_viewer`) ---
    raw_pres = {
        "macbook": {
            "device": "macbook",
            "sessions": [{"address": "@open", "role": "worker", "expose": "all"}],
            "node_exposures": {
                "@open": {"expose": "all", "role": "worker", "lead": None},
                "@secret": {"expose": "local", "role": "worker", "lead": "@boss"},
            },
        },
        "peer1": {
            "device": "peer1",
            "sessions": [{"address": "@p1", "role": "worker", "expose": "all"}],
            "node_exposures": {"@p1": {"expose": "all", "role": "worker", "lead": None}},
        },
    }
    for v_tier in ("segmented", "peer", "bot", "readonly"):
        filtered = policy.filter_presence_for_viewer(
            raw_pres, "peer1", v_tier, allow_targets=["macbook/@open"],
        )
        for d_rec in filtered.values():
            assert "node_exposures" not in d_rec

    # --- #2, #3, #4, #5:
    #     #2: `claude:<session_name>` resolved via `native_of` before `node_by_native` in local `expose` check
    #     #3: `files.upload()` guarded against concurrent reassignment to `direction='local'`
    #     #4: `sync.update_remote_task()` validates mirror `state` and `owner` before acking messages
    #     #5: `sync.claim_remote_task()` uses matched `assignee` identity (`server/codex:<thread>`) for joined `@w1` ---
    fdir = tmp_path / "pf_folder"
    fdir.mkdir()
    m_root = tmp_path / "pf_mac"
    s_root = tmp_path / "pf_srv"
    for rt, did in ((m_root, "macbook"), (s_root, "server")):
        rt.mkdir()
        (rt / "config.json").write_text(json.dumps({
            "settings": {"device_id": did, "cross_device": True},
            "relay": {
                "pathway": "folder", "folder": str(fdir), "encrypt": False,
                "peers": {"server": {"tier": "peer", "allow_targets": ["macbook/*", "server/*"]}},
            },
        }), encoding="utf-8")
    mb = Bus(root=m_root, now=clk)
    sb = Bus(root=s_root, now=clk)
    rm, _ = daemon.relay_from_config(m_root)
    rs, _ = daemon.relay_from_config(s_root)
    try:
        # #2: `@priv` joined on `macbook` with Claude UUID `uuid-priv-42` and `expose='local'`.
        # `claude.native_of` maps `"secret-tab"` -> `"uuid-priv-42"`.
        mb.add_node("boss", "claude", "uuid-boss-1", "orchestrator", None, cwd=str(proj))
        mb.add_node("priv", "claude", "uuid-priv-42", "worker", "boss", cwd=str(proj), expose="local")
        monkeypatch.setattr(
            delivery.adapters.claude, "native_of",
            lambda _bus, target: "uuid-priv-42" if target == "secret-tab" else None,
        )
        rs.push(make_envelope(
            kind="message", from_device="server", to_device="macbook",
            sender="server/@w1", recipient="macbook/claude:secret-tab",
            payload={"text": "bypass via claude session name"}, ttl_sec=3600,
        ))
        res_pf2 = sync.pull_and_apply(mb, rm, deliver=lambda *a: "ok")
        assert res_pf2["rejected"] == 1
        assert mb.inbox("@priv") == [] and mb.inbox("claude:secret-tab") == []

        # #3: `files.upload()` concurrent mutation guard (`direction='out', state='sending'` -> `direction='local', state='ready'`).
        mb.meta_set("device_caps:server", json.dumps([files.CAP]))
        mb.meta_set("relay_file_max", "-1")
        with files.staged(mb, "@boss", "server/@w1", [str(f_sample)], "check", 2000) as (_txt, batch):
            with mb.tx():
                batch.commit()
        fid_race = batch.items[0]["id"]
        # Flush the `file` offer envelope out of `outbox` without running `files.upload` yet by marking outbox sent.
        for o in mb.outbox_due():
            mb.mark_outbox_sent(o["id"])

        orig_put = rm.put_blob

        def _concurrent_local_reassign(sha, data):
            orig_put(sha, data)
            # Simulate concurrent reassignment turning `fid_race` into a local ready file mid-upload!
            files._set(mb, fid_race, direction="local", device=None, recipient="@priv", state="ready")

        monkeypatch.setattr(rm, "put_blob", _concurrent_local_reassign)
        files.upload(mb, rm, files.Budget())
        monkeypatch.setattr(rm, "put_blob", orig_put)
        r_after = files.row(mb, fid_race)
        assert r_after["direction"] == "local" and r_after["state"] == "ready"
        assert (files.folder(mb, fid_race, False) / r_after["name"]).is_file()

        # #4: `sync.update_remote_task()` validates mirror `state` and `owner` before acknowledging unread cancel notices!
        codex_tid = "00000000-0000-4000-8000-000000000099"
        sb.add_node("w1", "codex", codex_tid, "worker", None, cwd=str(proj))
        sb.add_node("w2", "claude", "uuid-w2", "worker", None, cwd=str(proj))

        mir_canc, _ = sb.upsert_mirror_task({
            "global_id": "macbook/88", "authority": "macbook", "version": 2,
            "title": "cancelled task", "body": "", "creator": "macbook/@boss",
            "assignee": "server/@w1", "owner": None, "state": "cancelled", "note": "stop now", "after": [],
        })
        stop_msg = sb.add_message(
            "macbook/@boss", "@w1",
            "[bus from macbook/@boss, task macbook/88] task macbook/88 cancelled: stop now.",
            task_id=mir_canc["id"], task_ref="macbook/88",
        )
        with pytest.raises(BusError, match="cancelled"):
            ops.update_task(sb, "@w1", "macbook/88", "done", "too late")
        # Unread cancellation notice MUST remain queued (never swallowed)!
        assert sb.message(stop_msg["id"])["state"] == "queued"

        # Also check wrong-owner and unclaimed-queued rejections before message ack:
        mir_other, _ = sb.upsert_mirror_task({
            "global_id": "macbook/89", "authority": "macbook", "version": 1,
            "title": "owned by w2", "body": "", "creator": "macbook/@boss",
            "assignee": "server/@w2", "owner": "server/@w2", "state": "claimed", "note": "", "after": [],
        })
        w1_msg89 = sb.add_message(
            "macbook/@boss", "@w1", "[bus from macbook/@boss, task macbook/89] fyi",
            task_id=mir_other["id"], task_ref="macbook/89",
        )
        with pytest.raises(BusError, match="owned by server/@w2"):
            ops.update_task(sb, "@w1", "macbook/89", "running", "wrong owner")
        assert sb.message(w1_msg89["id"])["state"] == "queued"

        # #5: Authority `mb` creates task addressed to native `server/codex:<thread>`, while that session joined as `@w1` on `sb`.
        # `@w1` claims and updates `macbook/1` -> sends matched `server/codex:<thread>` identity so authority accepts both!
        t_nat = sync.create_remote_task(mb, "@boss", f"server/codex:{codex_tid}", "native assignee claim", "do work")
        sync.flush_outbox(mb, rm)
        sync.pull_and_apply(sb, rs, deliver=lambda *a: "ok")

        ops.claim_task(sb, "@w1", t_nat["global_id"])
        ops.update_task(sb, "@w1", t_nat["global_id"], "done", "finished via joined @w1", deliver=lambda *a: "ok")
        sync.flush_outbox(sb, rs)
        sync.pull_and_apply(mb, rm, deliver=lambda *a: "ok")
        assert mb.task(t_nat["id"])["state"] == "done"
    finally:
        mb.close()
        sb.close()

    # --- #6 & #7:
    #     #6: `daemon.run_loop` does not mark failed `config.json` sig as applied when `token_file` is not written yet
    #     #7: `HubStore._sender_context_for_policy` skips `ack` & avoids loading `board.list_tasks()` ---
    hdir = tmp_path / "pf_hub"
    hstore = HubStore(hdir, now=clk, device_id="hub")
    srv = make_hub_server(hdir, host="127.0.0.1", port=0, allow_http=True, now=clk)
    srv.store.close()
    srv.store = hstore
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()

    tok1 = hstore.auth.add_device("macbook", tier="owner")["token"]
    tok_seg = hstore.auth.add_device("winpc", tier="segmented", allow_targets=["macbook/@pub"])["token"]

    d_root = tmp_path / "pf_daemon_bus"
    remote.apply_init(remote.plan_init(
        d_root, pathway="hub", device_id="macbook",
        hub_url=f"http://127.0.0.1:{port}", token=tok1, allow_http=True,
    ))
    db = Bus(root=d_root, now=clk)
    r_d, _ = daemon.relay_from_config(d_root)
    try:
        # #7: Force `board` creation, then forbid `board.list_tasks()` completely during `HubStore.push`!
        hstore.publish_presence("macbook", {
            "sessions": [{"address": "@pub", "role": "worker", "expose": "all"}],
            "node_exposures": {"@pub": {"expose": "all", "role": "worker", "lead": None}},
        })
        assert "node_exposures" not in (hstore.list_presence(viewer_device="winpc").get("macbook") or {})
        with hstore._board_lock:
            board = hstore._get_board_locked(create=True)
        monkeypatch.setattr(board, "list_tasks", lambda *a, **kw: (_ for _ in ()).throw(AssertionError("list_tasks called!")))

        # `ack` and `message` from `segmented` `winpc` succeed with O(1) SQL queries and zero `list_tasks()` calls!
        hstore.push("winpc", make_envelope(
            kind="ack", from_device="winpc", to_device="macbook",
            sender="winpc/bus", recipient="macbook/bus",
            payload={"ok": True, "op_id": "op-fast"}, ttl_sec=300,
        ))
        hstore.push("winpc", make_envelope(
            kind="message", from_device="winpc", to_device="macbook",
            sender="winpc/@w", recipient="macbook/@pub",
            payload={"text": "fast indexed policy check"}, ttl_sec=300,
        ))

        # #6: Point `config.json` at `delayed.token` BEFORE `delayed.token` exists on disk.
        delayed_tok_path = tmp_path / "delayed_new.token"
        tok2 = hstore.auth.add_device("macbook", tier="owner")["token"]  # rotates token on Hub, invalidating tok1!
        cfg_file = d_root / "config.json"

        cycle_step = [0]
        orig_stat_fn = daemon._cfg_stat_sig

        def _staged_cfg_and_token(p: Path):
            if p == cfg_file:
                cycle_step[0] += 1
                if cycle_step[0] == 2:
                    # Cycle 1: config.json updated to point at non-existent `delayed_tok_path`!
                    cdata = json.loads(cfg_file.read_text(encoding="utf-8"))
                    cdata["relay"]["token_file"] = str(delayed_tok_path)
                    cfg_file.write_text(json.dumps(cdata, indent=2), encoding="utf-8")
                elif cycle_step[0] == 4:
                    # Cycle 3: `delayed_tok_path` finally appears on disk WITHOUT modifying `config.json`!
                    delayed_tok_path.write_text(tok2 + "\n", encoding="utf-8")
            return orig_stat_fn(p)

        monkeypatch.setattr(daemon, "_cfg_stat_sig", _staged_cfg_and_token)
        res_loop = daemon.run_loop(db, r_d, interval=0.0, max_cycles=3, deliver=lambda *a: "ok")
        monkeypatch.setattr(daemon, "_cfg_stat_sig", orig_stat_fn)

        # Cycles 1 & 2 failed auth with old `tok1` while `delayed_tok_path` was missing, then Cycle 3 hot-reloaded `tok2`!
        assert res_loop["cycles"] == 3 and res_loop["last"]["offline"] is False
        # And `daemon_config_error` was logged only ONCE (throttled), not spammed on every cycle!
        log_lines = [
            json.loads(line) for line in (d_root / "bus.log").read_text(encoding="utf-8").splitlines() if line.strip()
        ]
        assert sum(1 for rec in log_lines if rec.get("event") == "daemon_config_error") == 1
    finally:
        r_d.close()
        db.close()
        srv.shutdown()
        srv.server_close()
        hstore.close()

    # --- #8 & #9: Quoted Windows paths with spaces/backslashes & Windows MCP `--worker` proxy parent grouping ---
    win_py = r'"C:\Program Files\Python312\python.exe"'
    win_mcp_exe = r'"C:\Users\alice name\AppData\Roaming\uv\tools\agent-bus\Scripts\agent-bus-mcp.exe"'
    win_proxy_cmd = f"{win_py} {win_mcp_exe} --agent codex"
    win_worker_cmd = f'{win_py} -P -m agent_bus.mcp_server --worker --agent codex --refreshed 1750003595'
    win_daemon_cmd = f'{win_py} -P -m agent_bus.cli daemon run'
    win_hub_cmd = r'"C:\Users\alice name\.local\bin\bus.exe" hub serve --port 9443'

    assert servers.is_server(win_proxy_cmd) is True
    assert servers.is_server(win_worker_cmd) is True
    assert servers.is_daemon(win_daemon_cmd) is True
    assert servers.is_hub(win_hub_cmd) is True
    assert servers._agent(win_proxy_cmd) == "codex"
    assert servers._refreshed(win_worker_cmd) == 1750003595

    monkeypatch.setattr(servers, "code_time", lambda: 1750003000.0)
    monkeypatch.setattr(servers.oslayer, "process_list", lambda: [
        (500, 100, 4000, r'"C:\Program Files\Codex\codex.exe"'),
        # Proxy parent P started at 1750000000 (BEFORE code_time 1750003000), child worker W refreshed at 1750003595!
        (1000, 500, 3600, win_proxy_cmd),
        (2000, 1000, 5, win_worker_cmd),
    ])
    mcp_list = servers.mcp_servers(now=lambda: 1750003600.0)
    assert mcp_list is not None and len(mcp_list) == 1
    assert mcp_list[0]["pid"] == 2000
    assert mcp_list[0]["agent"] == "codex"
    assert mcp_list[0]["old"] is False
    assert "codex.exe pid 500" in mcp_list[0]["session"]
    assert servers.old_servers(now=lambda: 1750003600.0) == []





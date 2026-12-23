"""bus agy-capture: the agy token file, written by Python in place of scripts/agy_capture.sh (DESIGN.md 7.10)."""
import json
import os
import shutil
import subprocess
import sys

import pytest

from agent_bus import cli, oslayer
from agent_bus.adapters import agy as ad_agy
from agent_bus.adapters.agy import agy_capture
from agent_bus.store import Bus, BusError

ENV = {"ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:1", "ANTIGRAVITY_CSRF_TOKEN": "secret-token",
       "ANTIGRAVITY_CONVERSATION_ID": "conv-1"}
AGY = [(4242, "zsh"), (4243, "agy"), (1, "launchd")]


@pytest.mark.skipif(os.name == "nt", reason="file modes: Windows uses the folder ACL (test_windows.py)")
def test_cap1_writes_private_token_file(tmp_path, monkeypatch):
    monkeypatch.setattr(oslayer, "proc_start", lambda pid: None)  # no start time: no START line
    root = tmp_path / "bus"
    root.mkdir()
    r = agy_capture(root, env=ENV, chain=AGY)
    f = root / "agy" / "conv-1.env"
    assert r == {"conversation": "conv-1", "address": "agy:conv-1", "pid": 4243, "file": str(f)}
    assert f.read_text() == "ANTIGRAVITY_LS_ADDRESS=127.0.0.1:1\nANTIGRAVITY_CSRF_TOKEN=secret-token\nPID=4243\n"
    assert f.stat().st_mode & 0o777 == 0o600
    assert (root / "agy").stat().st_mode & 0o777 == 0o700
    assert root.stat().st_mode & 0o777 == 0o700
    assert [p.name for p in (root / "agy").iterdir()] == ["conv-1.env"]  # no temp file left


def test_cap1_result_has_no_token(tmp_path):
    assert "secret-token" not in json.dumps(agy_capture(tmp_path, env=ENV, chain=AGY))


def test_cap1_second_capture_replaces(tmp_path, monkeypatch):
    monkeypatch.setattr(oslayer, "proc_start", lambda pid: None)  # PID 9 is real on Linux (a kernel thread)
    agy_capture(tmp_path, env=ENV, chain=AGY)
    agy_capture(tmp_path, env={**ENV, "ANTIGRAVITY_CSRF_TOKEN": "new"}, chain=[(9, "agy")])
    assert ad_agy.read_env_file(tmp_path / "agy" / "conv-1.env") == {
        "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:1", "ANTIGRAVITY_CSRF_TOKEN": "new", "PID": "9"}


@pytest.mark.parametrize("var", sorted(ENV))
def test_cap2_missing_variable(tmp_path, var):
    with pytest.raises(BusError, match=f"{var} not set"):
        agy_capture(tmp_path, env={k: v for k, v in ENV.items() if k != var}, chain=AGY)
    assert not (tmp_path / "agy").exists()


@pytest.mark.parametrize("conv", ["../x", ".hidden", "a/b", "-x"])
def test_cap2_bad_conversation_id(tmp_path, conv):
    with pytest.raises(BusError, match="bad agy conversation id"):
        agy_capture(tmp_path, env={**ENV, "ANTIGRAVITY_CONVERSATION_ID": conv}, chain=AGY)
    assert not (tmp_path / "agy").exists()


def test_cap2_no_agy_parent(tmp_path):
    with pytest.raises(BusError, match="no agy parent"):
        agy_capture(tmp_path, env=ENV, chain=[(4242, "zsh"), (1, "launchd")])
    assert not (tmp_path / "agy").exists()


def test_cap3_cli_prints_no_token(tmp_path, monkeypatch, capsys):
    for k, v in ENV.items():
        monkeypatch.setenv(k, v)
    monkeypatch.setattr(oslayer, "parent_chain", lambda *a, **k: AGY)
    assert cli.run(["agy-capture"], bus=Bus(root=tmp_path / "bus")) == 0
    out = capsys.readouterr().out
    assert json.loads(out)["address"] == "agy:conv-1"
    assert "secret-token" not in out
    assert (tmp_path / "bus" / "agy" / "conv-1.env").exists()


def test_cap3_cli_error_exit(tmp_path, monkeypatch, capsys):
    for k in ENV:
        monkeypatch.delenv(k, raising=False)
    assert cli.run(["agy-capture"], bus=Bus(root=tmp_path / "bus")) == 1
    assert "not set" in capsys.readouterr().err


def test_cap4_real_parent_chain(tmp_path):
    """A real process tree: a shell started as `agy` runs `bus agy-capture`; the PID in the file is that shell.

    A symlink, not a copy: macOS kills a copied /bin/sh (code signature), and ps shows the link name on both systems.
    """
    agy = tmp_path / "bin" / "agy"
    agy.parent.mkdir()
    agy.symlink_to(shutil.which("sh") or "/bin/sh")
    env = {"PATH": "/usr/bin:/bin", "HOME": str(tmp_path), "AGENT_BUS_DIR": str(tmp_path / "bus"),
           "PYTHONPATH": os.pathsep.join(sys.path), **ENV}
    code = f'"{sys.executable}" -c "from agent_bus.cli import main; main()" agy-capture; echo "shell=$$"'
    r = subprocess.run([str(agy), "-c", code], env=env, capture_output=True, text=True)
    if r.returncode != 0 or "no agy parent" in r.stderr:
        pytest.skip(f"this ps does not show the copied shell as agy: {r.stderr.strip()[:100]}")
    shell = r.stdout.strip().splitlines()[-1].split("=")[1]
    vals = ad_agy.read_env_file(tmp_path / "bus" / "agy" / "conv-1.env")
    assert vals["PID"] == shell
    assert "secret-token" not in r.stdout


def test_send_agy_strips_caller_antigravity_env(tmp_path, monkeypatch):
    """send_agy must not leak caller ANTIGRAVITY_* vars (conversation id, profile dir, metadata) to target LS."""
    target_env = {
        "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:54321",
        "ANTIGRAVITY_CSRF_TOKEN": "target-tok",
        "ANTIGRAVITY_CONVERSATION_ID": "target-conv",
    }
    monkeypatch.setattr(oslayer, "proc_start", lambda pid: None)
    agy_capture(tmp_path, env=target_env, chain=[(os.getpid(), "agy")])

    for k, v in {
        "ANTIGRAVITY_CONVERSATION_ID": "caller-conv",
        "ANTIGRAVITY_ROOT_CONVERSATION_ID": "caller-root",
        "ANTIGRAVITY_TRAJECTORY_ID": "caller-traj",
        "ANTIGRAVITY_APP_DATA_DIR": "/tmp/other-profile",
        "ANTIGRAVITY_SOURCE_METADATA": '{"tool":{"conversationId":"caller-conv"}}',
        "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:9999",
        "ANTIGRAVITY_CSRF_TOKEN": "caller-tok",
        "AGENT_BUS_TEST_KEEP": "yes",
    }.items():
        monkeypatch.setenv(k, v)

    seen = {}

    def fake_run(cmd, **kw):
        seen["cmd"] = cmd
        seen["env"] = kw["env"]
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(oslayer, "command", lambda name, which=None: [name])
    monkeypatch.setattr(ad_agy.subprocess, "run", fake_run)

    out = ad_agy.send_agy("target-conv", "hello", "@caller", tmp_path)
    assert out == "sent to agy conversation target-conv"
    sent_env = seen["env"]
    assert sent_env["ANTIGRAVITY_LS_ADDRESS"] == "127.0.0.1:54321"
    assert sent_env["ANTIGRAVITY_CSRF_TOKEN"] == "target-tok"
    assert sent_env["AGENT_BUS_TEST_KEEP"] == "yes"
    agy_keys = {k.upper() for k in sent_env if k.upper().startswith("ANTIGRAVITY_")}
    assert agy_keys == {"ANTIGRAVITY_LS_ADDRESS", "ANTIGRAVITY_CSRF_TOKEN"}


# ---------- daemon/cli_*.json auto-discovery with .env fallback ----------

def _make_cli_profile(tmp_path, name="prof"):
    cli_dir = tmp_path / name / ".gemini" / "antigravity-cli"
    (cli_dir / "daemon").mkdir(parents=True)
    (cli_dir / "conversations").mkdir(parents=True)
    (cli_dir / "presence").mkdir(parents=True)
    return cli_dir


def _write_cli_daemon(cli_dir, port: int, pid: int, token: str = "cli-csrf-tok", filename: str | None = None):
    p = cli_dir / "daemon" / (filename or f"cli_{port}.json")
    p.write_text(json.dumps({
        "pid": pid, "httpsPort": 0, "httpPort": port,
        "lsVersion": "1.6.1", "csrfToken": token, "subclientType": "cli",
    }), encoding="utf-8")
    return p


def test_daemon_discovery_parses_valid_and_skips_invalid(tmp_path, monkeypatch):
    cli_dir = _make_cli_profile(tmp_path)
    live_pids = {4758}
    monkeypatch.setattr(oslayer, "pid_alive", lambda pid: int(pid) in live_pids)

    # Invalid entries: dead pid, bad json, non-dict, port=0, bool port/pid, empty token.
    _write_cli_daemon(cli_dir, 50001, 9999, "dead-tok")
    (cli_dir / "daemon" / "cli_bad.json").write_text("{not-json", encoding="utf-8")
    (cli_dir / "daemon" / "cli_list.json").write_text("[]", encoding="utf-8")
    (cli_dir / "daemon" / "cli_zero.json").write_text(
        json.dumps({"pid": 4758, "httpPort": 0, "csrfToken": "tok"}), encoding="utf-8")
    (cli_dir / "daemon" / "cli_bool.json").write_text(
        json.dumps({"pid": True, "httpPort": 50002, "csrfToken": "tok"}), encoding="utf-8")
    (cli_dir / "daemon" / "cli_empty.json").write_text(
        json.dumps({"pid": 4758, "httpPort": 50003, "csrfToken": "   "}), encoding="utf-8")
    # Valid live entry.
    _write_cli_daemon(cli_dir, 55377, 4758, "live-csrf-tok")

    entries = ad_agy._daemon_entries_in(cli_dir)
    assert len(entries) == 1
    assert entries[0]["pid"] == 4758
    assert entries[0]["vals"] == {
        "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:55377",
        "ANTIGRAVITY_CSRF_TOKEN": "live-csrf-tok",
        "PID": "4758",
    }
    assert ad_agy.daemon_for_pid(4758, cli_dirs=[cli_dir]) == entries[0]["vals"]
    assert ad_agy.daemon_for_pid(9999, cli_dirs=[cli_dir]) is None
    assert ad_agy.daemon_for_pid(True, cli_dirs=[cli_dir]) is None


def test_daemon_discovery_multi_daemon_matches_presence_lock_and_rejects_closed(tmp_path, monkeypatch):
    cli_dir = _make_cli_profile(tmp_path)
    monkeypatch.setattr(oslayer, "pid_alive", lambda pid: int(pid) in (1001, 1002))
    _write_cli_daemon(cli_dir, 50001, 1001, "tok-1")
    _write_cli_daemon(cli_dir, 50002, 1002, "tok-2")

    conv_open = "11111111-2222-3333-4444-555555555555"
    conv_closed = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
    for c in (conv_open, conv_closed):
        (cli_dir / "conversations" / f"{c}.db").write_bytes(b"")
        (cli_dir / "presence" / f"{c}.lock").write_bytes(b"")

    open_map = {
        1001: [str(cli_dir / "presence" / "99999999-9999-9999-9999-999999999999.lock")],
        1002: [str(cli_dir / "presence" / f"{conv_open}.lock")],
    }
    vals = ad_agy.discover_daemon(conv_open, cli_dirs=[cli_dir], files_of=lambda p: open_map.get(p, []))
    assert vals == {
        "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:50002",
        "ANTIGRAVITY_CSRF_TOKEN": "tok-2",
        "PID": "1002",
    }
    # Closed conversation has db + stale lock on disk, but no live PID holds it open: must not match.
    assert ad_agy.discover_daemon(conv_closed, cli_dirs=[cli_dir], files_of=lambda p: open_map.get(p, [])) is None


def test_daemon_file_that_vanishes_does_not_hide_the_others(tmp_path, monkeypatch):
    cli_dir = _make_cli_profile(tmp_path)
    monkeypatch.setattr(oslayer, "pid_alive", lambda pid: int(pid) == 1001)
    _write_cli_daemon(cli_dir, 50001, 1001, "tok-1")
    gone = _write_cli_daemon(cli_dir, 50002, 1002, "tok-2")
    real_stat = ad_agy.Path.stat

    def stat(self, **kw):
        if self.name == gone.name:  # listed by glob, deleted before stat()
            raise FileNotFoundError(self)
        return real_stat(self, **kw)

    monkeypatch.setattr(ad_agy.Path, "stat", stat)
    assert [e["pid"] for e in ad_agy._daemon_entries_in(cli_dir)] == [1001]


def test_send_agy_auto_discovers_without_env_and_after_stale_env(tmp_path, monkeypatch):
    cli_dir = _make_cli_profile(tmp_path)
    conv = "22222222-3333-4444-5555-666666666666"
    (cli_dir / "conversations" / f"{conv}.db").write_bytes(b"")
    lock_path = str(cli_dir / "presence" / f"{conv}.lock")
    (cli_dir / "presence" / f"{conv}.lock").write_bytes(b"")
    _write_cli_daemon(cli_dir, 55377, 4758, "discovered-tok")

    live_pids = {4758}
    monkeypatch.setattr(oslayer, "pid_alive", lambda pid: int(pid) in live_pids)
    monkeypatch.setattr(oslayer, "proc_start", lambda pid: None)
    monkeypatch.setenv("AGY_DAEMON_DIR", str(cli_dir))
    monkeypatch.setattr(oslayer, "open_files", lambda pid: [lock_path] if pid == 4758 else [])
    monkeypatch.setattr(oslayer, "command", lambda name, which=None: [name])
    monkeypatch.setenv("ANTIGRAVITY_CONVERSATION_ID", "caller-conv")
    monkeypatch.setenv("ANTIGRAVITY_CSRF_TOKEN", "caller-tok")

    seen = []
    real_run = subprocess.run

    def fake_run(cmd, **kw):
        if "agentapi" not in cmd:  # Windows: agy_capture runs icacls through the same subprocess module
            return real_run(cmd, **kw)
        seen.append(kw["env"])
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(ad_agy.subprocess, "run", fake_run)

    # 1) No .env file at all: auto-discovers cli_55377.json.
    root = tmp_path / "bus"
    assert ad_agy.send_agy(conv, "hello", "@lead", root) == f"sent to agy conversation {conv}"
    assert seen[-1]["ANTIGRAVITY_LS_ADDRESS"] == "127.0.0.1:55377"
    assert seen[-1]["ANTIGRAVITY_CSRF_TOKEN"] == "discovered-tok"
    assert "ANTIGRAVITY_CONVERSATION_ID" not in seen[-1]

    # 2) Stale .env file (dead PID 9999): falls back to live cli_55377.json.
    agy_capture(root, env={"ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:11111", "ANTIGRAVITY_CSRF_TOKEN": "stale-tok",
                           "ANTIGRAVITY_CONVERSATION_ID": conv}, chain=[(9999, "agy")])
    assert ad_agy.send_agy(conv, "after-resume", "@lead", root) == f"sent to agy conversation {conv}"
    assert seen[-1]["ANTIGRAVITY_LS_ADDRESS"] == "127.0.0.1:55377"
    assert seen[-1]["ANTIGRAVITY_CSRF_TOKEN"] == "discovered-tok"

    # 3) Live .env file (PID 4242): .env takes precedence over cli_*.json.
    live_pids.add(4242)
    agy_capture(root, env={"ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:12345", "ANTIGRAVITY_CSRF_TOKEN": "env-tok",
                           "ANTIGRAVITY_CONVERSATION_ID": conv}, chain=[(4242, "agy")])
    assert ad_agy.send_agy(conv, "via-env", "@lead", root) == f"sent to agy conversation {conv}"
    assert seen[-1]["ANTIGRAVITY_LS_ADDRESS"] == "127.0.0.1:12345"
    assert seen[-1]["ANTIGRAVITY_CSRF_TOKEN"] == "env-tok"


def test_daemon_discovery_windows_no_open_files(tmp_path, monkeypatch):
    from agent_bus import hooks, ops

    cli_dir = _make_cli_profile(tmp_path)
    conv = "33333333-4444-5555-6666-777777777777"
    (cli_dir / "conversations" / f"{conv}.db").write_bytes(b"")
    _write_cli_daemon(cli_dir, 55001, 2001, "win-tok-1")

    live_pids = {2001}
    monkeypatch.setattr(oslayer, "pid_alive", lambda pid: int(pid) in live_pids)
    monkeypatch.setenv("AGY_DAEMON_DIR", str(cli_dir))
    monkeypatch.setattr(oslayer, "open_files", lambda pid: [])  # Windows behavior

    # Single live idle daemon: no proof that it serves conv, so send_agy refuses (the message stays queued).
    states = {"127.0.0.1:55001": "RUN_STATE_IDLE"}
    monkeypatch.setattr(ad_agy, "agy_run_state", lambda vals, c, timeout=0.5: states.get(vals["ANTIGRAVITY_LS_ADDRESS"]))
    b = Bus(root=tmp_path / "bus")
    try:
        assert ad_agy.liveness(b, conv) is None
        assert ad_agy.state_native(b, conv) == ad_agy.NO_TOKEN
        monkeypatch.setattr(ad_agy.subprocess, "run", lambda *a, **k: pytest.fail("sent to an unproven daemon"))
        with pytest.raises(BusError, match="no token"):
            ad_agy.send_agy(conv, "hello", "@lead", b.root)

        # When actively running, liveness and state_native detect it even without open_files.
        states["127.0.0.1:55001"] = "RUN_STATE_RUNNING"
        assert ad_agy.liveness(b, conv) is True
        assert ad_agy.state_native(b, conv) == "busy"
        # The agy-pre hook runs inside that turn: it must still remind, because idle has no proof.
        ops.lead(b, {"kind": "agy", "native_id": conv, "cwd": "/work", "raw": [f"agy:{conv}"]}, "boss")
        assert hooks.agy_hook_target(conv, root=b.root)[2] is True
        assert hooks.agy_hook_target(conv, root=b.root, check_token=False)[2] is False

        # Two live idle daemons: never guess which one owns conv.
        live_pids.add(2002)
        _write_cli_daemon(cli_dir, 55002, 2002, "win-tok-2")
        states["127.0.0.1:55001"] = "RUN_STATE_IDLE"
        states["127.0.0.1:55002"] = "RUN_STATE_IDLE"
        assert ad_agy.discover_daemon(conv) is None

        # Two live daemons where exactly one is RUN_STATE_RUNNING: matches uniquely.
        states["127.0.0.1:55002"] = "RUN_STATE_RUNNING"
        hit = ad_agy.discover_daemon(conv)
        assert hit is not None and hit["ANTIGRAVITY_LS_ADDRESS"] == "127.0.0.1:55002"
    finally:
        b.close()


def test_liveness_state_identity_hooks_and_recover_via_daemon(tmp_path, monkeypatch):
    import io
    from agent_bus import hooks, ops

    cli_dir = _make_cli_profile(tmp_path)
    conv = "44444444-5555-6666-7777-888888888888"
    (cli_dir / "conversations" / f"{conv}.db").write_bytes(b"")
    lock_path = str(cli_dir / "presence" / f"{conv}.lock")
    (cli_dir / "presence" / f"{conv}.lock").write_bytes(b"")
    _write_cli_daemon(cli_dir, 55377, 4758, "auto-tok")

    monkeypatch.setattr(oslayer, "pid_alive", lambda pid: int(pid) == 4758)
    monkeypatch.setenv("AGY_DAEMON_DIR", str(cli_dir))
    monkeypatch.setattr(oslayer, "open_files", lambda pid: [lock_path] if pid == 4758 else [])
    monkeypatch.setattr(oslayer, "parent_chain", lambda *a, **k: [(9999, "python"), (4758, "agy"), (1, "launchd")])
    monkeypatch.setattr(ad_agy, "agy_run_state", lambda vals, c, timeout=0.5: "RUN_STATE_IDLE")

    b = Bus(root=tmp_path / "bus")
    try:
        # Liveness, state_native, and MCP identity work without any .env file.
        assert ad_agy.liveness(b, conv) is True
        assert ad_agy.state_native(b, conv) == "idle"
        assert ad_agy.identity(b) == f"agy:{conv}"

        # Joined node with no .env gets no missing-token warning in agy-pre hook.
        ops.lead(b, {"kind": "agy", "native_id": conv, "cwd": "/work", "raw": [f"agy:{conv}"]}, "boss")
        out = io.StringIO()
        assert hooks.run("agy-pre", io.StringIO(json.dumps({"conversationId": conv, "invocationNum": 0})),
                         out, bus=b) == 0
        assert json.loads(out.getvalue()) == {}

        # discover_live_sessions marks has_token=True when cli_*.json matches the running agy PID.
        procs = [(4758, 1, 30, "/usr/local/bin/agy --resume " + conv)]
        live = ops.discover_live_sessions(b, procs=procs, files_of=lambda p: [lock_path] if p == 4758 else [])
        hit = next(s for s in live if s["kind"] == "agy" and s["native_id"] == conv)
        assert hit["has_token"] is True
        assert hit["pid"] == 4758
    finally:
        b.close()


def test_shared_agy_server_identity_merges_env_and_daemon_locks(tmp_path, monkeypatch):
    """Under shared `agy server`, one server PID holds locks for several conversations.

    If only conv1 has a captured `.env` file while conv2 relies on zero-capture daemon discovery,
    identity() must merge both sets and disambiguate via RUN_STATE_RUNNING instead of misidentifying
    conv2 as conv1.
    """
    cli_dir = _make_cli_profile(tmp_path)
    conv1 = "55555555-1111-2222-3333-444444444444"
    conv2 = "66666666-1111-2222-3333-444444444444"
    lock1 = str(cli_dir / "presence" / f"{conv1}.lock")
    lock2 = str(cli_dir / "presence" / f"{conv2}.lock")
    for c in (conv1, conv2):
        (cli_dir / "conversations" / f"{c}.db").write_bytes(b"")
        (cli_dir / "presence" / f"{c}.lock").write_bytes(b"")
    _write_cli_daemon(cli_dir, 52094, 6482, "srv-tok")

    open_locks = [lock1, lock2]
    monkeypatch.setattr(oslayer, "pid_alive", lambda pid: int(pid) == 6482)
    monkeypatch.setattr(oslayer, "proc_start", lambda pid: None)
    monkeypatch.setenv("AGY_DAEMON_DIR", str(cli_dir))
    monkeypatch.setattr(oslayer, "open_files", lambda pid: list(open_locks) if pid == 6482 else [])
    monkeypatch.setattr(oslayer, "parent_chain", lambda *a, **k: [(9999, "python"), (6482, "agy"), (1, "launchd")])

    run_states = {conv1: "RUN_STATE_IDLE", conv2: "RUN_STATE_RUNNING"}
    probed = []

    def fake_run_state(vals, conv, timeout=0.5):
        probed.append(conv)
        return run_states.get(conv)

    monkeypatch.setattr(ad_agy, "agy_run_state", fake_run_state)

    b = Bus(root=tmp_path / "bus")
    try:
        # Only conv1 has a .env file on the shared server PID; conv2 has no .env file.
        agy_capture(b.root, env={
            "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:52094",
            "ANTIGRAVITY_CSRF_TOKEN": "env-tok-1",
            "ANTIGRAVITY_CONVERSATION_ID": conv1,
        }, chain=[(6482, "agy")])

        # conv2 is running, conv1 is idle -> must return conv2, not conv1.
        assert ad_agy.identity(b) == f"agy:{conv2}"
        # conv1 is running, conv2 is idle -> returns conv1.
        run_states[conv1], run_states[conv2] = "RUN_STATE_RUNNING", "RUN_STATE_IDLE"
        assert ad_agy.identity(b) == f"agy:{conv1}"
        # Both running (concurrent turns on shared server) -> ambiguous, returns None.
        run_states[conv2] = "RUN_STATE_RUNNING"
        assert ad_agy.identity(b) is None
        # Both idle -> returns None.
        run_states[conv1], run_states[conv2] = "RUN_STATE_IDLE", "RUN_STATE_IDLE"
        assert ad_agy.identity(b) is None
        # Partial probe failure (one returns None, sibling returns RUNNING) -> fail closed (None).
        run_states[conv1], run_states[conv2] = None, "RUN_STATE_RUNNING"
        assert ad_agy.identity(b) is None
        run_states[conv1], run_states[conv2] = "RUN_STATE_RUNNING", None
        assert ad_agy.identity(b) is None

        # Single conversation (conv2 closed, only conv1 lock + conv1 .env) -> deduped to 1 hit, no HTTP call.
        open_locks[:] = [lock1]
        probed.clear()
        assert ad_agy.identity(b) == f"agy:{conv1}"
        assert probed == []
    finally:
        b.close()

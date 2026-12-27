"""Cross-device Phase 4A tests: Windows logon schtasks daemon, `bus daemon stop`, and Windows `bus doctor` checks."""
import json
import signal
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest

from agent_bus import cli, daemon, doctor, oslayer, remote
from agent_bus.store import Bus, Settings


def test_p4w_schtasks_install_uninstall_status_stop_plans_and_apply(tmp_path, monkeypatch):
    home = tmp_path / "Alice & Bob"
    bus_root = home / ".agent-bus"
    py_dir = tmp_path / "Python 311"
    py_dir.mkdir(parents=True)
    py_exe = py_dir / "python.exe"
    pyw_exe = py_dir / "pythonw.exe"
    py_exe.write_text("", encoding="utf-8")
    pyw_exe.write_text("", encoding="utf-8")
    monkeypatch.setenv("AGENT_BUS_DIR", str(bus_root))

    p = daemon.plan("install", home=home, platform="win32", root=bus_root, exe=str(py_exe))
    assert p["platform"] == "schtasks"
    xml_key = str(bus_root / f"{daemon.TASK_NAME}.xml")
    launcher_key = str(bus_root / "daemon-launch.py")
    assert set(p["write"]) == {xml_key, launcher_key}

    # XML parses cleanly even with '&' and spaces in paths, runs in interactive user session with no 72 h kill.
    xml_text = p["write"][xml_key]
    root_el = ET.fromstring(xml_text)
    ns = {"t": "http://schemas.microsoft.com/windows/2004/02/mit/task"}
    assert root_el.find(".//t:LogonTrigger/t:Enabled", ns).text == "true"
    assert root_el.find(".//t:Principal/t:LogonType", ns).text == "InteractiveToken"
    assert root_el.find(".//t:Principal/t:RunLevel", ns).text == "LeastPrivilege"
    assert root_el.find(".//t:Settings/t:ExecutionTimeLimit", ns).text == "PT0S"
    assert root_el.find(".//t:Settings/t:Hidden", ns).text == "true"
    assert root_el.find(".//t:Exec/t:Command", ns).text == str(pyw_exe)
    assert root_el.find(".//t:Exec/t:Arguments", ns).text == f'"{launcher_key}"'

    # Launcher compiles AND runs cleanly (calling cli.run(['daemon', 'run']), not 0-arg cli.main()).
    launcher_src = p["write"][launcher_key]
    assert "AGENT_BUS_DIR" in launcher_src and "daemon.log" in launcher_src
    bus_root.mkdir(parents=True, exist_ok=True)
    seen_argv = []
    monkeypatch.setattr(cli, "run", lambda argv=None: (seen_argv.append(argv) or 0))
    import sys as _sys
    old_out, old_err = _sys.stdout, _sys.stderr
    try:
        try:
            exec(compile(launcher_src, launcher_key, "exec"), {})
        except SystemExit as ex:
            assert ex.code == 0
    finally:
        if _sys.stdout is not old_out:
            _sys.stdout.close()
        _sys.stdout, _sys.stderr = old_out, old_err
    assert seen_argv == [["daemon", "run"]]
    assert (bus_root / "daemon.log").is_file()

    assert p["commands"] == [
        ["schtasks", "/Create", "/TN", daemon.TASK_NAME, "/XML", xml_key, "/F"],
        ["schtasks", "/Run", "/TN", daemon.TASK_NAME],
    ]

    # Apply writes both files and runs commands; uninstall cleans both up.
    ran = []
    res = daemon.apply(p, runner=lambda cmd: (ran.append(cmd) or (0, "SUCCESS")))
    assert Path(xml_key).is_file() and Path(launcher_key).is_file()
    assert ran == p["commands"] and len(res) == 4

    p_st = daemon.plan("status", home=home, platform="win32", root=bus_root)
    assert p_st["commands"] == [["schtasks", "/Query", "/TN", daemon.TASK_NAME, "/FO", "LIST", "/V"]]
    assert any("exists" in n for n in p_st["notes"])

    p_un = daemon.plan("uninstall", home=home, platform="win32", root=bus_root)
    assert p_un["commands"] == [
        ["schtasks", "/End", "/TN", daemon.TASK_NAME],
        ["schtasks", "/Delete", "/TN", daemon.TASK_NAME, "/F"],
    ]
    assert set(p_un["delete"]) == {xml_key, launcher_key}
    daemon.apply(p_un, runner=lambda cmd: (0, "OK"))
    assert not Path(xml_key).exists() and not Path(launcher_key).exists()

    # Relative root path still produces absolute XML and launcher paths (Task Scheduler has no caller cwd).
    monkeypatch.chdir(tmp_path)
    p_rel = daemon.plan("install", home=home, platform="win32", root=Path("rel-bus"), exe=str(py_exe))
    rel_xml_key = str((tmp_path / "rel-bus" / f"{daemon.TASK_NAME}.xml").resolve())
    rel_launcher_key = str((tmp_path / "rel-bus" / "daemon-launch.py").resolve())
    assert set(p_rel["write"]) == {rel_xml_key, rel_launcher_key}
    assert repr(str((tmp_path / "rel-bus").resolve())) in p_rel["write"][rel_launcher_key]

    # Unknown OS falls back to manual.
    p_other = daemon.plan("install", home=home, platform="freebsd14", root=bus_root)
    assert p_other["platform"] == "manual" and not p_other["commands"]


def test_p4w_task_xml_is_utf16_on_disk(tmp_path):
    """schtasks refused the UTF-8 file on a real Windows 10 host: the bytes must be UTF-16 with a BOM, as declared."""
    root = tmp_path / "使用者" / ".agent-bus"
    p = daemon.plan("install", home=tmp_path, platform="win32", root=root)
    daemon.apply(p, runner=lambda cmd: (0, "SUCCESS"))
    raw = (root / f"{daemon.TASK_NAME}.xml").read_bytes()
    assert raw[:2] in (b"\xff\xfe", b"\xfe\xff")
    assert raw.decode("utf-16").startswith('<?xml version="1.0" encoding="UTF-16"?>')
    ns = {"t": "http://schemas.microsoft.com/windows/2004/02/mit/task"}
    launcher = root / "daemon-launch.py"
    assert ET.fromstring(raw).find(".//t:Exec/t:Arguments", ns).text == f'"{launcher}"'
    # The launcher is Python source and stays UTF-8 without a BOM.
    assert launcher.read_bytes().replace(b"\r\n", b"\n") == p["write"][str(launcher)].encode("utf-8")


def test_p4w_daemon_stop_lock_pid_verification_and_cli(tmp_path, monkeypatch, capsys):
    # parse_daemon_owner preserves colons in macOS proc_start strings and rejects bad owners.
    assert daemon.parse_daemon_owner("pid:4242") == (4242, None)
    assert daemon.parse_daemon_owner("pid:4242:Fri Dec 18 11:45:00 2026") == (4242, "Fri Dec 18 11:45:00 2026")
    assert daemon.parse_daemon_owner("pid:4242:13350000000") == (4242, "13350000000")
    assert daemon.parse_daemon_owner("pid:0") is None
    assert daemon.parse_daemon_owner("other:42") is None
    assert daemon.parse_daemon_owner(None) is None

    bus_root = tmp_path / "bus"
    b = Bus(root=bus_root, settings=Settings(cross_device=True, device_id="winbox"))
    try:
        assert b.lock_acquire("daemon", "pid:98765:13350000000") is True

        # Reused PID with mismatched proc_start OR missing/unreadable proc_start must NEVER be terminated.
        monkeypatch.setattr(oslayer, "pid_alive", lambda pid: int(pid) == 98765)
        monkeypatch.setattr(oslayer, "proc_start", lambda pid: "99999999999")
        r_mismatch = daemon.stop_daemon(root=bus_root, platform="win32", apply_changes=True,
                                        runner=lambda cmd: (0, "OK"))
        assert r_mismatch["lock_pid"] is None and r_mismatch.get("unverified_lock_pid") == 98765
        assert "stopped_pid" not in r_mismatch

        monkeypatch.setattr(oslayer, "proc_start", lambda pid: None)
        r_nostart = daemon.stop_daemon(root=bus_root, platform="win32", apply_changes=True,
                                       runner=lambda cmd: (0, "OK"))
        assert r_nostart["lock_pid"] is None and r_nostart.get("unverified_lock_pid") == 98765
        assert "stopped_pid" not in r_nostart

        # Relative root path must resolve cleanly before SQLite URI construction.
        monkeypatch.chdir(tmp_path)
        monkeypatch.setattr(oslayer, "proc_start", lambda pid: "13350000000")
        r_rel = daemon.stop_daemon(root=Path("bus"), platform="win32", apply_changes=False)
        assert r_rel["lock_pid"] == 98765 and "dry_run" in r_rel

        # Matching PID + proc_start: dry run touches nothing.
        monkeypatch.setattr(oslayer, "proc_start", lambda pid: "13350000000")
        ran = []
        r_dry = daemon.stop_daemon(root=bus_root, platform="win32", apply_changes=False,
                                   runner=lambda cmd: (ran.append(cmd) or (0, "OK")))
        assert r_dry["lock_pid"] == 98765 and "dry_run" in r_dry and ran == []

        # Windows apply: failed taskkill returns ok=False and leaves lock intact.
        killed_posix = []
        monkeypatch.setattr(daemon.os, "kill", lambda pid, sig: killed_posix.append((pid, sig)))
        r_fail = daemon.stop_daemon(root=bus_root, platform="win32", apply_changes=True,
                                    runner=lambda cmd: (1, "ACCESS DENIED"))
        assert r_fail["ok"] is False and "stopped_pid" not in r_fail
        assert daemon._daemon_lock_owner(bus_root) == "pid:98765:13350000000"

        # Windows apply: runs schtasks /End and taskkill (NEVER os.kill), and releases lock immediately.
        r_win = daemon.stop_daemon(root=bus_root, platform="win32", apply_changes=True,
                                   runner=lambda cmd: (ran.append(cmd) or (0, "SUCCESS")))
        assert ["schtasks", "/End", "/TN", daemon.TASK_NAME] in ran
        assert ["taskkill", "/PID", "98765", "/T", "/F"] in ran
        assert r_win["ok"] is True and r_win["stopped_pid"] == 98765 and killed_posix == []
        assert daemon._daemon_lock_owner(bus_root) is None
        assert b.lock_acquire("daemon", "pid:98765:13350000000") is True  # immediate re-acquire works!

        # Linux apply: runs systemctl stop and sends SIGTERM when PID still alive.
        ran_lin = []
        r_lin = daemon.stop_daemon(root=bus_root, platform="linux", apply_changes=True,
                                   runner=lambda cmd: (ran_lin.append(cmd) or (0, "")))
        assert ["systemctl", "--user", "stop", f"{daemon.UNIT}.service"] in ran_lin
        assert r_lin["ok"] is True and killed_posix == [(98765, signal.SIGTERM)] and r_lin["stopped_pid"] == 98765

        # CLI `bus daemon stop` dry-run works end to end; unverified apply returns exit 1.
        assert cli.run(["daemon", "stop"], bus=b) == 0
        out = json.loads(capsys.readouterr().out)
        assert out["action"] == "stop" and out["lock_pid"] == 98765 and "dry_run" in out

        monkeypatch.setattr(oslayer, "proc_start", lambda pid: None)
        monkeypatch.setattr(daemon, "apply", lambda p, runner=None: [])
        assert cli.run(["daemon", "stop", "--apply"], bus=b) == 1
        assert json.loads(capsys.readouterr().out)["ok"] is False
    finally:
        b.close()


def test_p4w_doctor_schtasks_status_and_public_network_profile(tmp_path):
    root = tmp_path / "bus"
    sync_dir = tmp_path / "sync"
    sync_dir.mkdir()
    remote.apply_init(remote.plan_init(
        root, pathway="folder", device_id="winbox", folder_path=str(sync_dir), encrypt=False,
    ))
    settings = Settings.load(root)

    # Locale-independent PowerShell Get-ScheduledTask states + legacy schtasks + unknown output (never ok=True).
    cases = [
        ((0, "Running\n"), True, "running"),
        ((0, "Ready\n"), None, "ready"),
        ((0, "Queued\n"), None, "queued"),
        ((0, "Disabled\n"), False, "disabled"),
        ((0, "??? garbled locale output\n"), None, "could not be parsed"),
        ((1, "No MSFT_ScheduledTask objects found"), None, "not installed"),
    ]
    for ret, want_ok, want_word in cases:
        checks = {c["check"]: c for c in doctor.check_remote(root, settings, lambda cmd, r=ret: r, platform="win32")}
        assert checks["sync daemon"]["ok"] is want_ok
        assert want_word in checks["sync daemon"]["detail"].lower()

    # Windows active-listener network profile check for local hub.
    assert doctor.check_windows_network(root, lambda cmd: (0, "NO_LISTENER"), platform="win32") == []
    hdir = root / "hub"
    hdir.mkdir()
    # Even when hub.json says 127.0.0.1, doctor queries active listeners on port 8795.
    (hdir / "hub.json").write_text(json.dumps({"host": "127.0.0.1", "port": 8795}), encoding="utf-8")
    ps_cmds = []
    c_none = doctor.check_windows_network(root, lambda cmd: (ps_cmds.append(cmd) or (0, "NO_LISTENER\n")), platform="win32")
    assert len(c_none) == 1 and c_none[0]["ok"] is True and "Get-NetTCPConnection" in ps_cmds[-1][-1]

    c_loop = doctor.check_windows_network(root, lambda cmd: (0, "LOOPBACK:127.0.0.1\n"), platform="win32")
    assert len(c_loop) == 1 and c_loop[0]["ok"] is True

    # Live wildcard listener on Public profile -> ok=False (even if hub.json had loopback!).
    c_pub = doctor.check_windows_network(root, lambda cmd: (0, "WILDCARD:0.0.0.0:Private,Public\n"), platform="win32")
    assert len(c_pub) == 1 and c_pub[0]["ok"] is False and "0.0.0.0:8795" in c_pub[0]["detail"]

    # Live specific-IP listener on Private profile -> ok=True; on Public profile -> ok=False.
    c_priv = doctor.check_windows_network(root, lambda cmd: (0, "ADDR:100.68.55.39:Private\n"), platform="win32")
    assert len(c_priv) == 1 and c_priv[0]["ok"] is True
    c_pub_ip = doctor.check_windows_network(root, lambda cmd: (0, "ADDR:192.168.1.50:Public\n"), platform="win32")
    assert len(c_pub_ip) == 1 and c_pub_ip[0]["ok"] is False and "192.168.1.50:8795" in c_pub_ip[0]["detail"]

    # Non-Windows hosts skip Windows network profile check.
    assert doctor.check_windows_network(root, lambda cmd: (0, "WILDCARD:0.0.0.0:Public\n"), platform="linux") == []


@pytest.mark.parametrize("dies_at", ["schtasks", "taskkill"])
def test_p4w_daemon_stop_when_the_daemon_ends_first(tmp_path, monkeypatch, dies_at):
    """schtasks /End can kill the daemon, at once or just before taskkill (which then finds no process)."""
    root = tmp_path / "bus"
    b = Bus(root=root, settings=Settings(cross_device=True, device_id="winbox"))
    try:
        assert b.lock_acquire("daemon", "pid:98765:13350000000") is True
        up = [True]
        monkeypatch.setattr(oslayer, "pid_alive", lambda pid: up[0])
        monkeypatch.setattr(oslayer, "proc_start", lambda pid: "13350000000")

        def runner(cmd):
            if cmd[0] == dies_at:
                up[0] = False
            return (128, "not found") if cmd[0] == "taskkill" else (0, "OK")

        r = daemon.stop_daemon(root=root, platform="win32", apply_changes=True, runner=runner)
        assert r["ok"] is True and r["stopped_pid"] == 98765
        assert b.lock_acquire("daemon", "pid:5:2") is True  # a restart does not wait for lock_ttl
    finally:
        b.close()

"""Windows OS layer (DESIGN.md 10), run on every system with a fake kernel32.

The fake keeps a process table and named pipes. It fills the ctypes out-parameters as kernel32 does,
so these tests run agent_bus/oslayer/windows.py itself, not a copy. A live test on Windows is still needed
(DESIGN.md 10.4): the fake cannot prove the real structure layout or the pipe protocol.
"""
import ctypes
import io
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from agent_bus import address, cli, delivery, mcp_server, oslayer, sweep as sweep_mod
from agent_bus.adapters import agy as ad_agy, claude as ad_claude, codex as ad_codex
from agent_bus.oslayer import posix, windows as win
from agent_bus.store import Bus, BusError


class FakeK32:
    def __init__(self, procs=None):
        # pid -> {"ppid", "exe", "start", "alive", "other_user", "elevated"}
        self.procs = procs or {}
        self.handles, self.next, self.err = {}, 100, 0
        self.pipes, self.busy, self.written, self.chunk = {}, {}, {}, None

    def _h(self, obj):
        self.next += 1
        self.handles[self.next] = obj
        return self.next

    def OpenProcess(self, access, inherit, pid):
        p = self.procs.get(pid)
        if p is None:
            self.err = 87  # ERROR_INVALID_PARAMETER: no such process
            return None
        if p.get("protected") or (p.get("elevated") and access & win.SYNCHRONIZE):
            self.err = win.ERROR_ACCESS_DENIED
            return None
        return self._h(("proc", pid))

    def CloseHandle(self, h):
        assert h in self.handles, "closed a handle twice or a bad handle"
        del self.handles[h]
        return 1

    def WaitForSingleObject(self, h, ms):
        return win.WAIT_TIMEOUT if self.procs[self.handles[h][1]].get("alive", True) else 0

    def GetExitCodeProcess(self, h, ref):
        ref._obj.value = win.STILL_ACTIVE if self.procs[self.handles[h][1]].get("alive", True) else 1
        return 1

    def GetProcessTimes(self, h, c, e, k, u):
        c._obj.value = self.procs[self.handles[h][1]]["start"]
        return 1

    def CreateToolhelp32Snapshot(self, flags, pid):
        assert flags == win.TH32CS_SNAPPROCESS
        return self._h(("snap", iter(sorted(self.procs.items()))))

    def _fill(self, h, ref):
        try:
            pid, p = next(self.handles[h][1])
        except StopIteration:
            return 0
        assert ref._obj.dwSize == ctypes.sizeof(win.PROCESSENTRY32W)
        ref._obj.th32ProcessID, ref._obj.th32ParentProcessID, ref._obj.szExeFile = pid, p["ppid"], p["exe"]
        return 1

    Process32FirstW = _fill
    Process32NextW = _fill

    def CreateFileW(self, path, access, share, sec, disp, flags, tmpl):
        if path not in self.pipes:
            self.err = 2
            return win.INVALID_HANDLE_VALUE
        if self.busy.get(path):
            self.err = win.ERROR_PIPE_BUSY
            return win.INVALID_HANDLE_VALUE
        return self._h(("pipe", path))

    def WaitNamedPipeW(self, path, ms):
        self.busy[path] -= 1
        return 1

    def WriteFile(self, h, data, n, ref, ov):
        part = data[:n][:self.chunk] if self.chunk else data[:n]
        self.written.setdefault(self.handles[h][1], bytearray()).extend(part)
        ref._obj.value = len(part)
        return 1


@pytest.fixture
def k32(monkeypatch):
    """Windows code with the fake kernel32. os.kill must never run (it would send CTRL_C_EVENT)."""
    fake = FakeK32()
    monkeypatch.setattr(win, "kernel32", lambda: fake)
    monkeypatch.setattr(win, "last_error", lambda: fake.err)
    monkeypatch.setattr(oslayer, "impl", win)
    monkeypatch.setattr(os, "kill", lambda *a: pytest.fail("os.kill ran in the Windows code"))
    yield fake
    assert fake.handles == {}, f"handles not closed: {fake.handles}"


# ---------- processes ----------

def test_win_pid_alive(k32):
    k32.procs = {10: {"start": 1}, 11: {"start": 1, "alive": False}, 12: {"start": 1, "protected": True}}
    assert oslayer.pid_alive(10) is True
    assert oslayer.pid_alive("10") is True
    assert oslayer.pid_alive(11) is False  # ended: a handle can outlive the process
    assert oslayer.pid_alive(12) is False  # a protected process refuses every query: not our session
    assert oslayer.pid_alive(13) is False
    for bad in (None, "x", 0, -1, 2 ** 40):
        assert oslayer.pid_alive(bad) is False


def test_win_pid_alive_elevated(k32):
    """An elevated process may refuse SYNCHRONIZE: its exit code tells."""
    k32.procs = {20: {"start": 1, "elevated": True}, 21: {"start": 1, "elevated": True, "alive": False}}
    assert oslayer.pid_alive(20) is True
    assert oslayer.pid_alive(21) is False


def test_win_proc_start_is_filetime(k32):
    k32.procs = {30: {"start": 134411281512813746}}
    assert oslayer.proc_start(30) == "134411281512813746"  # the procStart value Claude Code writes
    assert oslayer.proc_start(31) is None
    assert oslayer.proc_start("x") is None


def test_win_short_name():
    assert win.short_name("Agy.EXE") == "agy"
    assert win.short_name(r"C:\Program Files\nodejs\node.exe") == "node"
    assert win.short_name("bash") == "bash"


def test_win_parent_chain(k32, monkeypatch):
    k32.procs = {
        500: {"ppid": 400, "exe": "python.exe", "start": 50},
        400: {"ppid": 300, "exe": "agent-bus-mcp.exe", "start": 40},
        300: {"ppid": 200, "exe": "Claude.exe", "start": 30},
        200: {"ppid": 4, "exe": "explorer.exe", "start": 20},
        4: {"ppid": 0, "exe": "System", "start": 1},
    }
    monkeypatch.setattr(os, "getpid", lambda: 600)
    monkeypatch.setattr(os, "getppid", lambda: 500)
    k32.procs[600] = {"ppid": 500, "exe": "python.exe", "start": 60}
    assert oslayer.parent_chain() == [(500, "python"), (400, "agent-bus-mcp"), (300, "claude"), (200, "explorer")]
    assert oslayer.parent_chain(400, limit=2) == [(400, "agent-bus-mcp"), (300, "claude")]


def test_win_parent_chain_stops_at_reused_pid(k32, monkeypatch):
    """The real parent 300 ended and a newer process got PID 300: it started after its "child"."""
    k32.procs = {
        600: {"ppid": 500, "exe": "python.exe", "start": 60},
        500: {"ppid": 300, "exe": "python.exe", "start": 50},
        300: {"ppid": 1, "exe": "agy.exe", "start": 99},
    }
    monkeypatch.setattr(os, "getpid", lambda: 600)
    monkeypatch.setattr(os, "getppid", lambda: 500)
    assert oslayer.parent_chain() == [(500, "python")]


def test_win_parent_chain_bound_kept_past_unreadable_process(k32, monkeypatch):
    """500 refuses the query (no start time): 300 must still be older than 600 (agy review)."""
    k32.procs = {
        600: {"ppid": 500, "exe": "python.exe", "start": 60},
        500: {"ppid": 300, "exe": "python.exe", "start": 50, "protected": True},
        300: {"ppid": 1, "exe": "agy.exe", "start": 99},
    }
    monkeypatch.setattr(os, "getpid", lambda: 600)
    monkeypatch.setattr(os, "getppid", lambda: 500)
    assert oslayer.parent_chain() == [(500, "python")]


# ---------- named pipe ----------

PIPE = r"\\.\pipe\LOCAL\cc-msg-abc"  # upper-case LOCAL: the key file hashes the lowercase path


def test_win_pipe_post_writes_all(k32):
    k32.pipes[PIPE] = True
    k32.chunk = 7  # a short write each time
    data = ('{"type":"auth","token":"t"}\n{"type":"user","text":"中文 ok"}\n').encode("utf-8")
    oslayer.post_local(PIPE, data, timeout=1)
    assert bytes(k32.written[PIPE]) == data


def test_win_pipe_busy_is_tried_again(k32):
    k32.pipes[PIPE] = True
    k32.busy[PIPE] = 2
    oslayer.post_local(PIPE, b"x\n", timeout=5)
    assert bytes(k32.written[PIPE]) == b"x\n"


def test_win_pipe_zero_byte_write_raises(k32, monkeypatch):
    k32.pipes[PIPE] = True

    calls = []

    def write_nothing(h, data, n, ref, ov):
        calls.append(1)
        assert len(calls) < 100, "post_local loops on a 0-byte write"
        ref._obj.value = 0
        return 1
    monkeypatch.setattr(k32, "WriteFile", write_nothing)
    with pytest.raises(OSError, match="0 bytes written"):  # not an endless loop
        oslayer.post_local(PIPE, b"x\n", timeout=1)
    assert not k32.handles  # closed


def test_win_pipe_missing_raises(k32):
    with pytest.raises(OSError, match="cannot open pipe"):
        oslayer.post_local(PIPE, b"x", timeout=1)


# ---------- programs ----------

def npm_shim(tmp_path, name="codex", js=True, node=False):
    d = tmp_path / "npm"
    entry = d / "node_modules" / "@openai" / name / "bin" / f"{name}.js"
    entry.parent.mkdir(parents=True)
    if js:
        entry.write_text("// js")
    (d / f"{name}.cmd").write_text(
        '@ECHO off\r\nGOTO start\r\n:find_dp0\r\nSET dp0=%~dp0\r\nEXIT /b\r\n:start\r\n'
        f'endLocal & goto #_undefined_# 2>NUL || title %COMSPEC% & "%_prog%"  "%dp0%\\node_modules\\@openai\\{name}\\bin\\{name}.js" %*\r\n')
    (d / f"{name}.ps1").write_text("# ps1 shim")
    if node:
        (d / "node.exe").write_text("")
    return d, entry


def test_win_command_npm_shim_runs_node(tmp_path):
    d, entry = npm_shim(tmp_path)
    which = {"codex": str(d / "codex.CMD"), "node": r"C:\nodejs\node.exe"}.get
    assert win.command("codex", which) == [r"C:\nodejs\node.exe", str(d / "node_modules/@openai/codex/bin/codex.js")]
    which = {"codex": str(d / "codex.ps1"), "node": "node"}.get
    assert win.command("codex", which)[1].endswith("codex.js")


def test_win_command_prefers_node_next_to_shim(tmp_path):
    d, _ = npm_shim(tmp_path, node=True)
    assert win.command("codex", {"codex": str(d / "codex.cmd")}.get)[0] == str(d / "node.exe")


def test_win_command_refuses_batch_files(tmp_path):
    d, _ = npm_shim(tmp_path, js=False)
    with pytest.raises(OSError, match="starts only programs"):
        win.command("codex", {"codex": str(d / "codex.cmd")}.get)
    bat = tmp_path / "agy.bat"
    bat.write_text("@echo off")
    with pytest.raises(OSError, match="starts only programs"):
        win.command("agy", {"agy": str(bat)}.get)


def test_win_command_refuses_node_shim(tmp_path):
    d, _ = npm_shim(tmp_path)
    with pytest.raises(OSError, match="node resolves to the script"):
        win.command("codex", {"codex": str(d / "codex.cmd"), "node": r"C:\nvm\node.cmd"}.get)


def test_win_command_program_as_is():
    assert win.command("agy", {"agy": r"C:\agy\bin\agy.exe"}.get) == [r"C:\agy\bin\agy.exe"]


def test_win_codex_send_never_starts_the_shim(tmp_path, monkeypatch, k32):
    d, entry = npm_shim(tmp_path, node=True)
    monkeypatch.setattr(oslayer, "which", {"codex": str(d / "codex.cmd")}.get)
    seen = []
    monkeypatch.setattr(subprocess, "run", lambda argv, **k: seen.append(argv) or subprocess.CompletedProcess(argv, 0, "ok", ""))
    ad_codex.send_codex("th 1", "text with \" and %PATH% & | <>", "claude:a")
    assert seen[0][:2] == [str(d / "node.exe"), str(entry)]
    assert seen[0][2:] == ["queue", "--thread", "th 1", "--message", "text with \" and %PATH% & | <>"]


# ---------- files ----------

def test_win_private_dir_sets_acl_once(tmp_path, monkeypatch):
    calls = []

    def run(argv, **k):
        calls.append(argv)
        out = '"host\\\\me","S-1-5-21-1-2-3-1001"\r\n' if argv[0].endswith("whoami.exe") else "processed"
        return subprocess.CompletedProcess(argv, 0, out, "")

    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setenv("SystemRoot", r"C:\Windows")
    win.private_dir(tmp_path, top=False)
    assert calls == []  # a folder inside the bus folder inherits its ACL
    win.private_dir(tmp_path, top=True)
    assert calls[0][0] == str(Path(r"C:\Windows") / "System32" / "whoami.exe")
    assert calls[1] == [str(Path(r"C:\Windows") / "System32" / "icacls.exe"), str(tmp_path), "/inheritance:r",
                        "/grant:r", "*S-1-5-21-1-2-3-1001:(OI)(CI)F", "*S-1-5-18:(OI)(CI)F"]


def test_win_private_dir_failure_raises(tmp_path, monkeypatch):
    def run(argv, **k):
        if argv[0].endswith("whoami.exe"):
            return subprocess.CompletedProcess(argv, 0, '"me","S-1-5-21-9"', "")
        return subprocess.CompletedProcess(argv, 5, "", "Access is denied.")
    monkeypatch.setattr(subprocess, "run", run)
    with pytest.raises(OSError, match="icacls could not make"):
        win.private_dir(tmp_path, top=True)
    assert not (tmp_path / win.ACL_MARK).exists()  # the next start tries again


def test_win_bus_dir_acl_once_then_mark(tmp_path, monkeypatch):
    """An old bus folder (from before Windows support, or a failed icacls) gets the ACL at the next start;
    after that, the mark file stops the icacls call (agy review)."""
    calls = []

    def run(argv, **k):
        calls.append(Path(argv[0]).name)
        return subprocess.CompletedProcess(argv, 0, '"me","S-1-5-21-9"' if "whoami" in argv[0] else "", "")
    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setattr(oslayer, "impl", win)
    (tmp_path / "bus").mkdir()  # already there
    for _ in range(2):
        Bus(tmp_path / "bus").close()
    assert calls == ["whoami.exe", "icacls.exe"]
    assert (tmp_path / "bus" / win.ACL_MARK).is_file()


def test_win_replace_retries_while_open(tmp_path, monkeypatch):
    real, fails = os.replace, [3]

    def flaky(src, dst):
        if fails[0]:
            fails[0] -= 1
            raise PermissionError(13, "in use")
        real(src, dst)

    monkeypatch.setattr(os, "replace", flaky)
    monkeypatch.setattr(win, "REPLACE_WAIT", 0)
    a, b = tmp_path / "a", tmp_path / "b"
    a.write_text("new")
    win.replace(a, b)
    assert b.read_text() == "new"
    fails[0] = 10 ** 6
    a.write_text("x")
    with pytest.raises(PermissionError):
        win.replace(a, b)


def test_win_write_private_utf8(tmp_path):
    win.write_private(tmp_path / "f.env", "A=中\nB=2\n")
    assert (tmp_path / "f.env").read_bytes() == "A=中\nB=2\n".encode("utf-8")


def test_sweep_unlink_in_use_is_left(tmp_path, monkeypatch):
    f = tmp_path / "t.env"
    f.write_text("x")
    monkeypatch.setattr(Path, "unlink", lambda self, missing_ok=False: (_ for _ in ()).throw(PermissionError(13, "in use")))
    sweep_mod._unlink(f)  # no error: the next sweep deletes it


def test_sweep_rotate_in_use_is_left(bus, monkeypatch):
    log = bus.root / "bus.log"
    log.write_text("x" * (bus.settings.log_max_bytes + 1))

    def busy(*a):
        raise PermissionError(13, "in use")

    monkeypatch.setattr(oslayer, "replace", busy)
    acts = []
    sweep_mod._rotate(bus, log, acts, dry_run=False)
    assert acts == [] and log.exists()
    assert '"rotate_later"' in log.read_text()


# ---------- Claude, agy and identity through the Windows layer ----------

def claude_entry(sessions: Path, pid: int, start, name="w1", pipe=PIPE):
    sessions.mkdir(parents=True, exist_ok=True)
    (sessions / f"{pid}.json").write_text(json.dumps(
        {"pid": pid, "procStart": str(start), "name": name, "sessionId": "s", "messagingSocketPath": pipe,
         "pidDomain": "win32:host"}), encoding="utf-8")
    key = sessions / f"{pid}.{__import__('hashlib').sha256(pipe.lower().encode()).hexdigest()}.key"  # as Claude on Windows
    key.write_text(json.dumps({"peerToken": "tok"}))


def test_win_claude_send_posts_to_pipe(tmp_path, monkeypatch, k32):
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path))
    k32.procs = {300: {"ppid": 1, "exe": "claude.exe", "start": 134411281512813746}}
    k32.pipes[PIPE] = True
    claude_entry(tmp_path / "sessions", 300, 134411281512813746)
    assert ad_claude.send_claude("w1", "hello 中文", "agy:c1") == "posted to Claude session w1"
    lines = [json.loads(x) for x in bytes(k32.written[PIPE]).decode("utf-8").splitlines()]
    assert lines[0] == {"type": "auth", "token": "tok"}
    assert lines[1]["message"]["content"] == "hello 中文" and lines[1]["from"] == "agent-bus:agy:c1"


def test_win_claude_entry_with_reused_pid_is_not_live(tmp_path, monkeypatch, k32):
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path))
    k32.procs = {300: {"ppid": 1, "exe": "notepad.exe", "start": 999}}  # PID 300 now names another process
    claude_entry(tmp_path / "sessions", 300, 134411281512813746)
    assert ad_claude.claude_entry("w1") is None


def test_win_identity_and_agy_capture(tmp_path, monkeypatch, k32):
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path))
    k32.procs = {
        600: {"ppid": 500, "exe": "python.exe", "start": 60},
        500: {"ppid": 300, "exe": "agent-bus-mcp.exe", "start": 50},
        300: {"ppid": 1, "exe": "claude.exe", "start": 30},
        700: {"ppid": 1, "exe": "Agy.exe", "start": 30},
    }
    monkeypatch.setattr(os, "getpid", lambda: 600)
    monkeypatch.setattr(os, "getppid", lambda: 500)
    claude_entry(tmp_path / "sessions", 300, 30)
    assert delivery.detect_identity("claude") == "claude:w1"
    # agy: the shell tool runs under agy.exe
    k32.procs[500]["ppid"] = 700
    monkeypatch.setattr(win, "private_dir", lambda p, top=False: None)
    env = {"ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:1", "ANTIGRAVITY_CSRF_TOKEN": "secret", "ANTIGRAVITY_CONVERSATION_ID": "c-1"}
    r = ad_agy.agy_capture(tmp_path / "bus", env=env)
    assert r["pid"] == 700 and "secret" not in json.dumps(r)
    vals = ad_agy.read_env_file(tmp_path / "bus" / "agy" / "c-1.env")
    assert vals["PID"] == "700" and vals["START"] == "30"
    assert ad_agy.token_alive(vals)
    k32.procs[700]["start"] = 31  # agy ended and a newer process got PID 700
    assert not ad_agy.token_alive(vals)
    assert ad_agy.token_alive({"PID": "700"})  # an old file without START: PID only


# ---------- platform and addresses ----------

def test_platform_supported():
    assert oslayer.supported() is None
    assert oslayer.IS_WINDOWS is (os.name == "nt")
    assert oslayer.impl is (win if os.name == "nt" else posix)


def test_platform_check_sets_utf8(monkeypatch):
    raw = io.BytesIO("{\"a\": \"中文\"}\n".encode("utf-8"))
    monkeypatch.setattr(sys, "stdin", io.TextIOWrapper(raw, encoding="cp1252"))
    out = io.TextIOWrapper(io.BytesIO(), encoding="cp1252")
    monkeypatch.setattr(sys, "stdout", out)
    oslayer.check_platform()
    assert sys.stdin.encoding == "utf-8" and json.loads(sys.stdin.readline())["a"] == "中文"
    sys.stdout.write("中\n")
    sys.stdout.flush()
    assert out.buffer.getvalue() == "中\n".encode("utf-8")


def test_platform_check_exits_on_unknown_system(monkeypatch, tmp_path):
    monkeypatch.setattr(oslayer, "supported", lambda: "agent-bus runs on macOS, Linux and Windows 10/11, not on 'java'")
    # With the check removed (a fault row), these must fail here, not start on the real bus folder.
    monkeypatch.setenv("AGENT_BUS_DIR", str(tmp_path / "bus"))
    monkeypatch.setattr(cli, "run", lambda *a, **k: pytest.fail("cli.run ran on an unsupported system"))
    monkeypatch.setattr(mcp_server, "Server", lambda *a, **k: pytest.fail("Server started on an unsupported system"))
    with pytest.raises(SystemExit, match="Windows 10/11"):
        cli.main()
    with pytest.raises(SystemExit, match="Windows 10/11"):
        mcp_server.main()


def test_address_device_part_is_reserved():
    with pytest.raises(BusError, match="reserved for cross-device"):
        address.split_address("laptop/claude:w1")
    with pytest.raises(BusError):
        address.split_address("claude:a/b")  # '/' was never valid in a target

"""The MCP server that takes over newly installed code by itself (DESIGN.md 16)."""
import json
import os
import select
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from agent_bus import mcp_server, oslayer, refresh, servers
from agent_bus.mcp_server import Server
from agent_bus.store import Bus

posix = pytest.mark.skipif(os.name == "nt", reason="no refresh on Windows: execv starts a second process there")


class Live:
    """A real server process that runs a copy of the package. `edit` is an install."""

    def __init__(self, tmp_path):
        self.pkg, self.root, self.buf = tmp_path / "src" / "agent_bus", tmp_path / "bus", b""
        shutil.copytree(Path(refresh.__file__).parent, self.pkg, ignore=shutil.ignore_patterns("__pycache__"))
        self.edit("refresh.py", "IDLE = 15", "IDLE = 0.1")
        self.edit("refresh.py", "SETTLE = 2", "SETTLE = 0.3")
        env = {**os.environ, "AGENT_BUS_DIR": str(self.root), "PYTHONDONTWRITEBYTECODE": "1", "AGENT_BUS_REFRESH": "1",
               "AGENT_BUS_TIMER": "1"}
        self.p = subprocess.Popen([sys.executable, "-m", "agent_bus.mcp_server", "--agent", "codex"],
                                  cwd=self.pkg.parent, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    def edit(self, name, old, new):
        f = self.pkg / name
        s = f.read_text(encoding="utf-8")
        assert s.count(old) == 1
        f.write_text(s.replace(old, new), encoding="utf-8")

    def send(self, *reqs):
        self.p.stdin.write(b"".join(json.dumps(r).encode() + b"\n" for r in reqs))
        self.p.stdin.flush()

    def read(self, timeout=20):
        end = time.monotonic() + timeout
        while b"\n" not in self.buf:
            assert select.select([self.p.stdout], [], [], max(0, end - time.monotonic()))[0], "no answer"
            data = os.read(self.p.stdout.fileno(), 65536)
            assert data, "the server ended"
            self.buf += data
        line, self.buf = self.buf.split(b"\n", 1)
        return json.loads(line)

    def tools(self, rid):
        self.send({"id": rid, "method": "tools/list"})
        r = self.read()
        assert r["id"] == rid
        return {t["name"]: t["description"] for t in r["result"]["tools"]}

    def events(self, name):
        log = self.root / "bus.log"
        rows = [json.loads(x) for x in log.read_text(encoding="utf-8").splitlines()] if log.exists() else []
        return [r for r in rows if r["event"] == name]

    def wait(self, name, n=1, timeout=20):
        end = time.monotonic() + timeout
        while len(self.events(name)) < n:
            assert time.monotonic() < end, f"no {name}"
            time.sleep(0.05)


@pytest.fixture
def live(tmp_path):
    s = Live(tmp_path)
    yield s
    s.p.stdin.close()
    try:
        assert s.p.wait(10) == 0  # it ends with its stdin, also after a refresh
    finally:
        s.p.kill()
        s.p.stdout.close()


OLD, NEW = "Show this session's bus address and node.", "Show the new code."


@posix
def test_r_a_session_gets_new_code_without_a_reconnect(live):
    live.send({"id": 1, "method": "initialize", "params": {}}, {"method": "notifications/initialized"})
    assert live.read()["result"]["capabilities"] == {"tools": {"listChanged": True}}
    assert live.tools(2)["bus_whoami"] == OLD
    live.edit("mcp_server.py", OLD, NEW)
    assert live.read() == {"jsonrpc": "2.0", "method": "notifications/tools/list_changed"}  # idle: no request needed
    assert live.tools(3)["bus_whoami"] == NEW
    assert {e["pid"] for e in live.events("mcp_start")} == {live.p.pid} and len(live.events("mcp_start")) == 2
    # The same tools: new code again, and nothing to tell the client. The handed-over state holds.
    live.edit("mcp_server.py", '"version": "0.1.0"', '"version": "9"')
    live.wait("mcp_start", 3)
    live.send({"id": 4, "method": "initialize", "params": {}}, {"id": 5, "method": "ping"})
    a, b = live.read(), live.read()
    assert (a["id"], a["result"]["serverInfo"]["version"], b) == (4, "9", {"jsonrpc": "2.0", "id": 5, "result": {}})
    assert live.events("mcp_refresh_failed") == []


@posix
def test_r_new_code_that_does_not_start_changes_nothing(live):
    assert live.tools(1)["bus_whoami"] == OLD
    live.edit("mcp_server.py", OLD, NEW)
    (live.pkg / "sweep.py").write_text("def broken(:\n", encoding="utf-8")
    live.wait("mcp_refresh_failed")
    assert "SyntaxError" in live.events("mcp_refresh_failed")[0]["error"]
    assert live.tools(2)["bus_whoami"] == OLD
    time.sleep(1)
    assert len(live.events("mcp_refresh_failed")) == 1  # not again and again
    shutil.copy(Path(refresh.__file__).with_name("sweep.py"), live.pkg / "sweep.py")
    live.wait("mcp_start", 2)
    assert live.tools(3)["bus_whoami"] == NEW


@posix
@pytest.mark.parametrize("name, old, new", [
    ("mcp_server.py", None, ""),  # an interrupted install: this module ends with code 0
    ("mcp_server.py", "        self.stop = threading.Event()\n", "        raise RuntimeError('init')\n"),
    ("refresh.py", "        state = state or {}\n", "        raise RuntimeError('init')\n")])
def test_r_new_code_must_make_a_server(live, name, old, new):
    live.send({"id": 1, "method": "ping"})
    live.read()
    live.edit(name, old, new) if old else (live.pkg / name).write_text(new)
    live.wait("mcp_refresh_failed")
    assert live.tools(2)["bus_whoami"] == OLD


class FakeBus:
    def __init__(self):
        self.events = []

    def log(self, event, **fields):
        self.events.append((event, fields))


class FakeServer:
    agent = "codex"

    def __init__(self):
        self.bus, self.sweeping = FakeBus(), threading.Lock()

    def tools(self):
        return [{"name": "a"}]


@pytest.fixture
def ref(monkeypatch):
    now = {"t": 100.0, "print": ("a",)}
    monkeypatch.setattr(servers, "fingerprint", lambda: now["print"])
    r = refresh.Refresher(FakeServer(), clock=lambda: now["t"])
    r.now = now
    return r


def test_r_waits_until_the_install_is_complete(ref):
    now = ref.now
    assert ref.due() is False
    now["print"] = ("b",)
    assert ref.due() is False
    now["t"] += refresh.SETTLE - 0.1
    now["print"] = ("b", "c")  # still at work: the wait starts again
    assert ref.due() is False
    now["t"] += refresh.SETTLE - 0.1
    assert ref.due() is False
    now["print"] = None  # a file went away during the look
    assert ref.due() is False and ref.seen is None
    now["print"] = ("b", "c")
    assert ref.due() is False
    now["t"] += refresh.SETTLE
    assert ref.due() is True
    now["print"] = ("a",)  # the old version is back
    assert ref.due() is False and ref.seen is None


def test_r_failed_code_is_tried_again_later(ref, monkeypatch):
    tries = []

    def switch():
        tries.append(1)
        raise OSError("no")
    monkeypatch.setattr(ref, "switch", switch)

    def steps():
        ref.step()
        ref.now["t"] += refresh.SETTLE
        ref.step()
        return len(tries)
    ref.now["print"] = ("b",)
    assert steps() == 1 and ref.server.bus.events[0][0] == "mcp_refresh_failed"
    assert steps() == 1 and not ref.server.sweeping.locked()
    ref.now["print"] = ("c",)
    assert steps() == 2  # other code: at once
    ref.now["t"] += refresh.RETRY
    assert steps() == 3


def test_r_no_refresh_during_a_sweep(ref, monkeypatch):
    done = []
    monkeypatch.setattr(ref, "switch", lambda: done.append(ref.server.sweeping.locked()))
    ref.now["print"] = ("b",)
    ref.step()
    ref.now["t"] += refresh.SETTLE
    with ref.server.sweeping:
        ref.step()
        assert done == []
    ref.step()
    assert done == [True]  # and no sweep starts during the switch


def test_r_the_timer_thread_holds_the_lock_in_a_sweep(bus, monkeypatch):
    s, seen, ran = Server(bus=bus, agent="codex", timer=True), [], threading.Event()

    def sweep(b, deliver=None):
        seen.append(s.sweeping.locked())
        ran.set()
    monkeypatch.setattr(mcp_server, "maybe_sweep", sweep)
    t = s.start_timer()
    assert ran.wait(10)
    s.stop.set()
    t.join(10)
    assert seen[0] is True and not s.sweeping.locked()


@posix
def test_r_unread_requests_go_to_the_new_code(ref, monkeypatch):
    rd, wr = os.pipe()
    ref.fd, ref.initialized = rd, True
    os.write(wr, b'{"id": 1}\n{"id": 2}\n{"id"')
    lines = ref.lines()
    assert next(lines) == b'{"id": 1}'
    got = {}

    class Gone(BaseException):
        """execv does not return."""

    def execv(path, argv):
        got.update(path=path, argv=argv, inherit=os.get_inheritable(int(argv[-1])),
                   state=refresh.read_state(os.dup(int(argv[-1]))))
        raise Gone
    monkeypatch.setattr(refresh.os, "execv", execv)
    monkeypatch.setattr(refresh, "program", lambda: ["/py", "/bin/agent-bus-mcp"])
    monkeypatch.setattr(servers, "drop_stale_bytecode", lambda: got.update(dropped="check" not in got))
    monkeypatch.setattr(refresh.subprocess, "run", lambda cmd, **k: got.update(check=cmd)
                        or subprocess.CompletedProcess(cmd, 0, refresh.READY + "\n", ""))
    ref.now["print"] = ("b",)
    ref.due()
    ref.now["t"] += refresh.SETTLE
    with pytest.raises(Gone):
        next(lines)
    os.close(rd)
    os.close(wr)
    assert got["state"] == {"rest": b'{"id": 2}\n{"id"', "initialized": True,
                            "tools": refresh.tools_hash([{"name": "a"}])}
    assert got["dropped"] is True  # before the check
    assert got["path"] == "/py" and got["inherit"] is True
    assert got["argv"][:5] == ["/py", "/bin/agent-bus-mcp", "--agent", "codex", "--refreshed"]
    assert got["check"] == [*got["argv"][:6], "--check"]


def test_r_an_install_that_goes_on_during_the_check(ref, monkeypatch):
    def run(cmd, **k):
        ref.now["print"] = ("b", "half")
        return subprocess.CompletedProcess(cmd, 0, refresh.READY + "\n", "")
    monkeypatch.setattr(refresh.subprocess, "run", run)
    monkeypatch.setattr(refresh.os, "execv", lambda *a: pytest.fail("replaced by untested code"))
    ref.now["print"] = ("b",)
    ref.step()
    ref.now["t"] += refresh.SETTLE
    ref.step()
    assert ref.failed is None and ref.server.bus.events == []
    assert ref.due() is False and ref.seen == (("b", "half"), ref.now["t"])


def test_r_a_full_disk_does_not_end_the_server(ref, monkeypatch):
    def full(*a, **k):
        raise OSError(28, "No space left on device")
    ref.server.bus.log = full
    monkeypatch.setattr(refresh.subprocess, "run",
                        lambda cmd, **k: subprocess.CompletedProcess(cmd, 0, refresh.READY + "\n", ""))
    monkeypatch.setattr(refresh.tempfile, "TemporaryFile", full)
    ref.now["print"] = ("b",)
    ref.step()
    ref.now["t"] += refresh.SETTLE
    ref.step()
    assert ref.failed[0] == ("b",) and not ref.server.sweeping.locked()


def test_r_the_command_is_one_that_the_server_takes(ref, monkeypatch):
    cmds = []
    monkeypatch.setattr(refresh, "program", lambda: [])
    monkeypatch.setattr(refresh.subprocess, "run", lambda cmd, **k: cmds.append(cmd)
                        or subprocess.CompletedProcess(cmd, 1, "", ""))
    for agent in ("unknown", "claude"):
        ref.server.agent = agent
        with pytest.raises(OSError, match="does not start"):
            ref.switch()
        a = mcp_server.parse_args(cmds[-1])
        assert a.agent == agent and a.check and a.refreshed > 0


def test_r_stale_bytecode(tmp_path, monkeypatch):
    import importlib.util
    monkeypatch.setattr(servers, "CODE_DIR", tmp_path)
    pyc = {}
    for name, t in (("old.py", 1), ("good.py", 3), ("none.py", None)):
        f = tmp_path / name
        f.write_text("1")
        os.utime(f, ns=(2, 2) if os.name != "nt" else (2000, 2000))
        pyc[name] = Path(importlib.util.cache_from_source(str(f)))
        if t:
            pyc[name].parent.mkdir(parents=True, exist_ok=True)
            pyc[name].write_bytes(b"x")
            os.utime(pyc[name], ns=(t, t) if os.name != "nt" else (t * 1000, t * 1000))
    servers.drop_stale_bytecode()
    assert [n for n in pyc if pyc[n].exists()] == ["good.py"]


@posix
def test_r_last_line_without_a_newline_and_the_end(ref):
    rd, wr = os.pipe()
    ref.fd, ref.buf = rd, b'{"id": 0}\n{"id"'
    os.write(wr, b': 1}')
    os.close(wr)
    assert list(ref.lines()) == [b'{"id": 0}', b'{"id": 1}']
    os.close(rd)


def test_r_state_and_news(ref, tmp_path):
    assert refresh.read_state(None) == {}
    for bad in (b"", b"[]", b"{", b'{"rest": 5}', b'{"rest": "x"}'):
        f = tmp_path / "s"
        f.write_bytes(bad)
        assert refresh.read_state(os.open(f, os.O_RDONLY)) == {}
    a, b = [{"name": "a"}], [{"name": "b"}]
    for initialized, before, told in ((True, a, True), (True, b, False), (False, a, False), (True, None, False)):
        r = refresh.Refresher(ref.server, {"initialized": initialized, "tools": before and refresh.tools_hash(before)})
        assert bool(r.news(b)) is told


def test_r_main_check_and_when_it_is_off(bus, monkeypatch, capsys):
    seen = []
    monkeypatch.setattr(mcp_server, "check_platform", lambda: None)
    monkeypatch.setattr(mcp_server, "Bus", lambda: bus)
    monkeypatch.setattr(Server, "serve", lambda self: seen.append(self.refresher))
    monkeypatch.setenv("AGENT_BUS_TIMER", "0")
    monkeypatch.setenv("AGENT_BUS_REFRESH", "1")
    mcp_server.main(["--agent", "codex", "--refreshed", "5", "--check"])
    assert seen == [] and capsys.readouterr().out == refresh.READY + "\n"
    monkeypatch.setattr(mcp_server, "Bus", lambda: Bus(root=bus.root))  # --check closed the first one
    monkeypatch.setattr(refresh, "available", lambda: False)
    mcp_server.main(["--agent", "codex"])
    assert seen == [None]
    init = Server(bus=Bus(root=bus.root), agent="codex").handle({"method": "initialize"})
    assert init["capabilities"] == {"tools": {}}  # it never sends list_changed, so it does not say so
    monkeypatch.undo()
    monkeypatch.setenv("AGENT_BUS_REFRESH", "0")
    assert refresh.available() is False
    monkeypatch.setenv("AGENT_BUS_REFRESH", "1")
    assert refresh.available() is (os.name == "posix")


def test_r_a_refreshed_server_is_not_old(monkeypatch):
    """`ps` shows the start of the process, not of its code."""
    monkeypatch.setattr(servers, "code_time", lambda: 1000.0)
    monkeypatch.setattr(servers, "_session", lambda ppid, procs: "?")
    cmd = "/u/python3 /u/bin/agent-bus-mcp --agent claude"
    monkeypatch.setattr(oslayer, "process_list", lambda: [
        (10, 2, 500, f"{cmd} --refreshed 1050 --state-fd 5"), (11, 2, 500, f"{cmd} --refreshed 900 --state-fd 5"),
        (12, 2, 500, f"{cmd} --refreshed x"), (13, 2, 500, f"{cmd} --refreshed"), (14, 2, 10, f"{cmd} --refreshed 5")])
    s = servers.mcp_servers(now=lambda: 1100.0)
    assert [(x["pid"], x["old"]) for x in s] == [(10, False), (11, True), (12, True), (13, True), (14, False)]


def test_r_fingerprint(tmp_path, monkeypatch):
    monkeypatch.setattr(servers, "CODE_DIR", tmp_path)
    assert servers.fingerprint() == ()
    f = tmp_path / "a.py"
    f.write_text("1")
    one = servers.fingerprint()
    (tmp_path / "a.pyc").write_text("x")
    assert servers.fingerprint() == one and one[0][0] == "a.py"
    os.utime(f, ns=(1, 1))  # an install of an older version can have older times
    assert servers.fingerprint() != one
    monkeypatch.setattr(Path, "stat", lambda self, **k: (_ for _ in ()).throw(FileNotFoundError()))
    monkeypatch.setattr(Path, "rglob", lambda self, pat: iter([f]))
    assert servers.fingerprint() is None

"""Sweep runners: the atomic claim, delivery retry, the MCP timer thread (option A), the OS timer (option B)."""
import os
import plistlib
import threading
import time

import pytest

from conftest import HOUR

from agent_bus import ops, timer
from agent_bus.delivery import send
from agent_bus.mcp_server import Server
from agent_bus.store import Bus, Settings
from agent_bus.sweep import claim_sweep, maybe_sweep, sweep

ORCH, W1 = "claude:orch", "codex:w1"


# ---------- atomic claim ----------

def test_claim_once_per_window(bus, clock):
    assert claim_sweep(bus) is True
    assert claim_sweep(bus) is False
    clock.advance(59)
    assert claim_sweep(bus) is False
    clock.advance(2)
    assert claim_sweep(bus) is True


def test_two_processes_one_sweep(tmp_path, clock, outbox):
    """Two MCP servers (two open sessions) share bus.db: an orphan notice is sent once, not twice."""
    a = Bus(root=tmp_path / "b", settings=Settings(), now=clock)
    b = Bus(root=tmp_path / "b", settings=Settings(), now=clock)
    tid = ops.create_task(a, ORCH, W1, "x", deliver=outbox)["task"]["id"]
    a.claim_task(tid, W1)
    clock.advance(16 * 60)
    first = maybe_sweep(a, liveness=lambda x: False, deliver=outbox)
    second = maybe_sweep(b, liveness=lambda x: False, deliver=outbox)
    assert ("orphan", tid) in first and second == []
    assert sum(1 for to, body, _ in outbox.sent if "orphaned" in body) == 1
    a.close()
    b.close()


def test_claim_race_threads(tmp_path, clock):
    """Many threads, each with its own connection, claim at the same moment: exactly one wins."""
    root = tmp_path / "b"
    Bus(root=root, settings=Settings(), now=clock).close()
    wins, start = [], threading.Barrier(8)

    def worker():
        b = Bus(root=root, settings=Settings(), now=clock)
        start.wait()
        wins.append(claim_sweep(b))
        b.close()

    ts = [threading.Thread(target=worker) for _ in range(8)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    assert wins.count(True) == 1


# ---------- delivery retry ----------

def test_failed_delivery_retried_by_sweep(bus, clock, outbox):
    outbox.fail = True
    m = send(bus, ORCH, W1, "hi", deliver=outbox)
    assert m["state"] == "queued" and m["attempts"] == 1
    outbox.fail = False
    clock.advance(bus.settings.retry_after / 2)
    assert ("retry", m["id"]) not in sweep(bus, liveness=lambda a: True, deliver=outbox)  # too soon
    clock.advance(bus.settings.retry_after / 2 + 1)
    assert ("retry", m["id"]) in sweep(bus, liveness=lambda a: True, deliver=outbox)
    m = bus.message(m["id"])
    assert m["state"] == "delivered" and m["attempts"] == 2 and m["error"] is None
    assert outbox.sent[-1] == (W1, m["body"], ORCH)  # same body, same sender


def test_retry_stops_after_max_attempts_then_bounces(bus, clock, outbox):
    outbox.fail = True
    m = send(bus, ORCH, W1, "hi", deliver=outbox)
    for _ in range(8):
        clock.advance(bus.settings.retry_after + 1)
        sweep(bus, liveness=lambda a: True, deliver=outbox)
    assert bus.message(m["id"])["attempts"] == bus.settings.max_attempts
    clock.advance(HOUR)
    sweep(bus, liveness=lambda a: True, deliver=outbox)
    assert bus.message(m["id"])["state"] == "bounced"


def test_dry_run_does_not_retry(bus, clock, outbox):
    outbox.fail = True
    m = send(bus, ORCH, W1, "hi", deliver=outbox)
    outbox.fail = False
    clock.advance(bus.settings.retry_after + 1)
    assert ("retry", m["id"]) in sweep(bus, liveness=lambda a: True, deliver=outbox, dry_run=True)
    assert bus.message(m["id"])["state"] == "queued" and outbox.sent == []


# ---------- option A: the MCP timer thread ----------

def test_mcp_timer_sweeps_and_stops(tmp_path, outbox):
    """Finding 16: check a real sweep effect, not only last_sweep (which the claim sets before the sweep)."""
    b = Bus(root=tmp_path / "b", settings=Settings(sweep_every=0.05, message_ttl=0.01))  # real clock
    outbox.fail = True
    m = send(b, ORCH, W1, "hi", deliver=outbox)  # undeliverable, past its end in 10 ms
    s = Server(b, agent="claude", deliver=outbox, timer=True)
    s.detected = ORCH
    t = s.start_timer()
    deadline = time.time() + 3
    while b.message(m["id"])["state"] == "queued" and time.time() < deadline:
        time.sleep(0.02)
    assert b.message(m["id"])["state"] == "bounced"
    s.stop.set()
    t.join(2)
    assert not t.is_alive()
    b.close()


def test_mcp_timer_off_by_default_in_tests(bus, outbox):
    assert Server(bus, agent="claude", deliver=outbox).timer is False


# ---------- option B: the OS timer ----------

@pytest.mark.skipif(os.name == "nt", reason="launchd and systemd files are built on those systems")
def test_launchd_plan_install(tmp_path):
    p = timer.plan("install", home=tmp_path, platform="darwin", uid=501)
    (path, text), = p["write"].items()
    assert path.endswith("Library/LaunchAgents/io.github.agent-bus.sweep.plist")
    d = plistlib.loads(text.encode())
    assert d["Label"] == timer.LABEL and d["StartInterval"] == 60
    assert d["ProgramArguments"][-3:] == ["agent_bus.cli", "sweep", "--quiet"]
    assert p["commands"][-1] == ["launchctl", "bootstrap", "gui/501", path]


def test_launchd_plan_uninstall_and_apply(tmp_path):
    inst = timer.plan("install", home=tmp_path, platform="darwin", uid=501)
    ran = []
    timer.apply(inst, runner=lambda cmd: (ran.append(cmd), (0, ""))[1])
    f = tmp_path / "Library/LaunchAgents/io.github.agent-bus.sweep.plist"
    assert f.exists() and ran[-1][1] == "bootstrap"
    un = timer.plan("uninstall", home=tmp_path, platform="darwin", uid=501)
    timer.apply(un, runner=lambda cmd: (ran.append(cmd), (3, "not loaded"))[1])
    assert not f.exists() and ran[-1] == ["launchctl", "bootout", "gui/501/io.github.agent-bus.sweep"]


@pytest.mark.skipif(os.name == "nt", reason="launchd and systemd files are built on those systems")
def test_systemd_plan(tmp_path):
    p = timer.plan("install", home=tmp_path, platform="linux")
    files = {k.rsplit("/", 1)[-1]: v for k, v in p["write"].items()}
    assert set(files) == {"agent-bus-sweep.service", "agent-bus-sweep.timer"}
    assert "ExecStart=" in files["agent-bus-sweep.service"] and "sweep --quiet" in files["agent-bus-sweep.service"]
    assert "OnUnitActiveSec=60s" in files["agent-bus-sweep.timer"]
    assert ["systemctl", "--user", "enable", "--now", "agent-bus-sweep.timer"] in p["commands"]
    un = timer.plan("uninstall", home=tmp_path, platform="linux")
    assert len(un["delete"]) == 2


def test_other_platform_prints_steps_only(tmp_path):
    p = timer.plan("install", home=tmp_path, platform="win32")
    assert p["platform"] == "manual" and not p["write"] and not p["commands"]
    assert any("schtasks" in n for n in p["notes"]) and any("cron" in n for n in p["notes"])


def test_timer_log_rotated(bus, outbox):
    bus.settings.log_max_bytes = 10
    (bus.root / "timer.log").write_text("x" * 50)
    assert ("rotate", "timer.log") in sweep(bus, liveness=lambda a: True, deliver=outbox)


# ---------- phase 0 (DESIGN.md 9.8): the timer thread does the sweeps ----------

def test_p0_no_sweep_in_call_while_timer_runs(tmp_path, outbox, monkeypatch):
    """A tool call does not sweep while the timer thread runs: a slow delivery in a sweep cannot delay it.
    With no timer, or a timer that died, the call sweeps as before."""
    from agent_bus import mcp_server
    b = Bus(root=tmp_path / "b", settings=Settings(sweep_every=3600))
    calls = []
    monkeypatch.setattr(mcp_server, "maybe_sweep", lambda bus, **k: calls.append(threading.current_thread().name))
    s = Server(b, agent="claude", deliver=outbox, timer=True)
    s.detected = ORCH
    s.call("bus_whoami", {})
    assert calls == ["MainThread"]  # no timer yet: the call sweeps
    calls.clear()
    t = s.start_timer()
    deadline = time.time() + 3
    while "agent-bus-sweep" not in calls and time.time() < deadline:
        time.sleep(0.01)
    s.call("bus_whoami", {})
    assert calls == ["agent-bus-sweep"]  # one sweep at start, by the timer; none by the call
    s.stop.set()
    t.join(2)
    s.call("bus_whoami", {})
    assert calls[-1] == "MainThread"  # the timer ended: the call sweeps again
    b.close()


def test_p0_timer_sweeps_at_start(tmp_path, outbox):
    """Crash recovery (Rule 3) needs a sweep soon after start, not only after the first sweep_every."""
    b = Bus(root=tmp_path / "b", settings=Settings(sweep_every=3600, message_ttl=0.01))  # real clock
    outbox.fail = True
    m = send(b, ORCH, W1, "hi", deliver=outbox)
    time.sleep(0.05)  # past its end
    s = Server(b, agent="claude", deliver=outbox, timer=True)
    t = s.start_timer()
    deadline = time.time() + 3
    while b.message(m["id"])["state"] == "queued" and time.time() < deadline:
        time.sleep(0.02)
    assert b.message(m["id"])["state"] == "bounced"
    s.stop.set()
    t.join(2)
    b.close()


# ---------- phase 0: --agent is read in main(), not at import ----------

def test_p0_agent_read_in_main_not_at_import(capsys):
    import subprocess
    import sys
    from agent_bus import mcp_server
    # The old import-time parse raised IndexError for a trailing --agent. A new process: no module reload here.
    code = "import sys; sys.argv = ['agent-bus-mcp', '--agent']; import agent_bus.mcp_server"
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
    assert mcp_server.parse_args(["--agent", "codex"]).agent == "codex"
    assert mcp_server.parse_args([]).agent == "unknown"
    for bad in (["--agent"], ["--agent", "gemini"]):
        with pytest.raises(SystemExit):
            mcp_server.parse_args(bad)
    assert "invalid choice" in capsys.readouterr().err


def test_p0_main_passes_agent(monkeypatch):
    from agent_bus import mcp_server
    seen = {}

    class Fake:
        def __init__(self, agent, timer):
            seen.update(agent=agent, timer=timer)

        def serve(self):
            seen["served"] = True

    monkeypatch.setattr(mcp_server, "Server", Fake)
    monkeypatch.setattr(mcp_server, "check_platform", lambda: None)
    monkeypatch.setenv("AGENT_BUS_TIMER", "0")
    mcp_server.main(["--agent", "agy"])
    assert seen == {"agent": "agy", "timer": False, "served": True}

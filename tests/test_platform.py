"""Windows guard (DESIGN.md 7.9): agent-bus 0.1 must stop before any code can call os.kill(pid, 0) there.

On Windows, signal 0 is CTRL_C_EVENT: os.kill(pid, 0) would interrupt the target's console process group.
The tests patch deliver.IS_WINDOWS, not os.name, because pathlib also reads os.name.
"""
import os

import pytest

from agent_bus import cli, deliver, mcp_server
from agent_bus.store import BusError


@pytest.fixture
def windows(monkeypatch):
    monkeypatch.setattr(deliver, "IS_WINDOWS", True)
    calls = []
    monkeypatch.setattr(os, "kill", lambda *a: calls.append(a))
    return calls


def test_w1_pid_alive_refuses_on_windows(windows):
    with pytest.raises(BusError, match="Windows is not supported"):
        deliver.pid_alive(os.getpid())
    assert windows == []  # os.kill was never called


def test_w1_entry_alive_refuses_on_windows(windows):
    with pytest.raises(BusError, match="Windows is not supported"):
        deliver.entry_alive({"pid": os.getpid()})
    assert windows == []


def test_w2_cli_exits_first_on_windows(windows, monkeypatch):
    monkeypatch.setattr(cli, "run", lambda *a, **k: pytest.fail("cli.run ran on Windows"))
    with pytest.raises(SystemExit, match="macOS and Linux only"):
        cli.main()
    assert windows == []


def test_w2_mcp_server_exits_first_on_windows(windows, monkeypatch):
    monkeypatch.setattr(mcp_server, "Server", lambda *a, **k: pytest.fail("Server started on Windows"))
    with pytest.raises(SystemExit, match="macOS and Linux only"):
        mcp_server.main()
    assert windows == []


def test_w3_not_windows_here():
    assert deliver.IS_WINDOWS is (os.name == "nt")
    assert deliver.pid_alive(os.getpid()) is True

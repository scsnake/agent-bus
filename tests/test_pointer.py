"""Pointer mode (DESIGN.md 7.10): Codex and agy sends must not put the message text in process arguments.

Fake codex and agy commands write their real argv to a file, so these tests see what `ps` would show.
"""
import json
import os
import sys

import pytest

from agent_bus import delivery, ops, oslayer
from agent_bus.adapters import claude as ad_claude
from agent_bus.delivery import send
from agent_bus.mcp_server import Server
from agent_bus.store import Bus, Settings

SECRET = "SECRET-BODY-7f3a"


@pytest.fixture
def fake_clis(tmp_path, monkeypatch):
    """codex and agy programs that record their arguments, one per line. A Python file, not a shell
    script, so the same test runs on Windows; oslayer.command gives the argv prefix on every system."""
    log = tmp_path / "argv.txt"
    fake = tmp_path / "fake_cli.py"
    fake.write_text("import sys\n"
                    f"with open({str(log)!r}, 'a', encoding='utf-8') as f:\n"
                    "    f.write(''.join(a + '\\n' for a in sys.argv[1:]))\n")
    monkeypatch.setattr(oslayer, "command", lambda name, which: [sys.executable, str(fake), name])
    return log


def make_bus(tmp_path, argv_text="pointer"):
    b = Bus(root=tmp_path / "bus", settings=Settings(argv_text=argv_text))
    (b.root / "agy").mkdir(exist_ok=True)
    (b.root / "agy" / "conv1.env").write_text(
        f"ANTIGRAVITY_LS_ADDRESS=127.0.0.1:1\nANTIGRAVITY_CSRF_TOKEN=t\nPID={os.getpid()}\n")
    return b


@pytest.mark.parametrize("to", ["codex:t1", "agy:conv1"])
def test_p1_pointer_keeps_text_out_of_argv(tmp_path, fake_clis, to):
    b = make_bus(tmp_path)
    m = send(b, "claude:lead", to, f"please do {SECRET}", task_id=7)
    assert m["state"] == "delivered", m["error"]
    argv = fake_clis.read_text()
    assert SECRET not in argv
    assert f"[bus from claude:lead, task 7] Message {m['id']} waits for you on agent-bus" in argv
    assert to in argv  # the recipient learns its own address (Codex cannot detect it)
    assert "then do what it asks" in argv  # not only "read and ack": a small model stopped after the ack


@pytest.mark.parametrize("to", ["codex:t1", "agy:conv1"])
def test_p1_full_mode_sends_text(tmp_path, fake_clis, to):
    b = make_bus(tmp_path, argv_text="full")
    assert send(b, "claude:lead", to, f"please do {SECRET}")["state"] == "delivered"
    assert SECRET in fake_clis.read_text()


def test_p2_task_title_not_in_argv(tmp_path, fake_clis):
    b = make_bus(tmp_path)
    ops.create_task(b, "claude:lead", "codex:t1", f"title {SECRET}", f"body {SECRET}")
    argv = fake_clis.read_text()
    assert "waits for you on agent-bus" in argv
    assert SECRET not in argv


def test_p2_inbox_gives_full_text(tmp_path, fake_clis):
    b = make_bus(tmp_path)
    m = send(b, "claude:lead", "codex:t1", f"please do {SECRET}")
    srv = Server(bus=b, agent="codex")
    got = srv.call("bus_inbox", {"me": "codex:t1"})
    assert [x["id"] for x in got] == [m["id"]]
    assert SECRET in got[0]["body"]
    assert srv.call("bus_ack", {"me": "codex:t1", "message_id": m["id"]})["state"] == "acked"


def test_p3_claude_gets_full_text_in_pointer_mode(tmp_path, monkeypatch):
    b = make_bus(tmp_path)
    seen = []
    monkeypatch.setattr(ad_claude, "send_claude", lambda target, text, sender: seen.append(text) or "ok")
    assert send(b, "codex:t1", "claude:lead", f"result {SECRET}")["state"] == "delivered"
    assert SECRET in seen[0]


def test_p3_retry_is_also_a_pointer(tmp_path, fake_clis, monkeypatch):
    """The sweep's retry goes through the same path: still no text in argv."""
    b = make_bus(tmp_path)
    real = oslayer.command
    monkeypatch.setattr(oslayer, "command", lambda n, w: [str(tmp_path / "nonexistent" / n)])
    m = send(b, "claude:lead", "codex:t1", f"please do {SECRET}")
    assert m["state"] == "queued"
    monkeypatch.setattr(oslayer, "command", real)
    assert delivery.redeliver(b, b.message(m["id"]))["state"] == "delivered"
    assert SECRET not in fake_clis.read_text()


def test_p4_setting_values(tmp_path):
    assert Settings().argv_text == "pointer"
    root = tmp_path / "bus"
    root.mkdir()
    (root / "config.json").write_text(json.dumps({"settings": {"argv_text": "full"}}))
    assert Settings.load(root).argv_text == "full"
    (root / "config.json").write_text(json.dumps({"settings": {"argv_text": "Full"}}))
    with pytest.raises(ValueError, match="argv_text"):
        Settings.load(root)

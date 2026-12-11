"""Task states, claims, notices, the MCP server and the CLI (no real delivery)."""
import io
import os
import json

import pytest

from agent_bus import ops
from agent_bus.cli import run
from agent_bus.mcp_server import Server
from agent_bus.store import BusError

ORCH, W1, W2 = "claude:orch", "codex:w1", "agy:conv-2"


def test_create_wakes_assignee_with_header(bus, outbox):
    r = ops.create_task(bus, ORCH, W1, "fix tests", "details", deliver=outbox)
    assert r["task"]["state"] == "queued" and r["message"]["state"] == "delivered"
    (to, body, sender), = outbox.sent
    assert to == W1 and body.startswith(f"[bus from {ORCH}, task {r['task']['id']}] New task")


def test_claim_is_atomic_and_only_for_assignee(bus, outbox):
    tid = ops.create_task(bus, ORCH, W1, "x", deliver=outbox)["task"]["id"]
    with pytest.raises(BusError, match="assigned to codex:w1"):
        bus.claim_task(tid, W2)
    assert bus.claim_task(tid, W1)["owner"] == W1
    with pytest.raises(BusError, match="is claimed"):
        bus.claim_task(tid, W1)


def test_claim_acks_the_wake_message(bus, outbox):
    tid = ops.create_task(bus, ORCH, W1, "x", deliver=outbox)["task"]["id"]
    assert len(bus.inbox(W1)) == 1
    bus.claim_task(tid, W1)
    assert bus.inbox(W1) == []


def test_state_moves(bus, outbox):
    tid = ops.create_task(bus, ORCH, W1, "x", deliver=outbox)["task"]["id"]
    with pytest.raises(BusError, match="owned by None"):
        bus.update_task(tid, W1, "running")
    bus.claim_task(tid, W1)
    with pytest.raises(BusError, match="owned by codex:w1"):
        bus.update_task(tid, W2, "running")
    with pytest.raises(BusError, match="cannot go from claimed to queued"):
        bus.update_task(tid, W1, "queued")
    bus.update_task(tid, W1, "blocked", "need input")
    bus.update_task(tid, W1, "running")
    t = bus.update_task(tid, W1, "done", "ok")
    assert t["ended_at"] is not None and t["lease_until"] is None
    with pytest.raises(BusError, match="cannot go from done"):
        bus.update_task(tid, W1, "running")


def test_done_blocked_failed_notify_creator(bus, outbox):
    tid = ops.create_task(bus, ORCH, W1, "x", deliver=outbox)["task"]["id"]
    bus.claim_task(tid, W1)
    ops.update_task(bus, W1, tid, "running", "started", deliver=outbox)
    assert len(outbox.sent) == 1  # running: no notice
    r = ops.update_task(bus, W1, tid, "done", "all green", report="long text", deliver=outbox)
    to, body, sender = outbox.sent[-1]
    assert to == ORCH and sender == W1 and f"task {tid} done: all green" in body and f"{os.sep}report-" in body
    assert r["notice"]["state"] == "delivered"


def test_no_notice_to_unroutable_creator(bus, outbox):
    tid = ops.create_task(bus, "user:cli", W1, "x", deliver=outbox)["task"]["id"]
    bus.claim_task(tid, W1)
    r = ops.update_task(bus, W1, tid, "done", deliver=outbox)
    assert r["notice"] is None and len(outbox.sent) == 1


def test_cancel_only_by_creator_and_tells_owner(bus, outbox):
    tid = ops.create_task(bus, ORCH, W1, "x", deliver=outbox)["task"]["id"]
    bus.claim_task(tid, W1)
    with pytest.raises(BusError, match="only the creator"):
        ops.cancel_task(bus, W1, tid, deliver=outbox)
    assert ops.cancel_task(bus, ORCH, tid, "not needed", deliver=outbox)["state"] == "cancelled"
    assert outbox.sent[-1][0] == W1 and "cancelled" in outbox.sent[-1][1]


def test_size_limits(bus, outbox):
    with pytest.raises(BusError, match="message too long"):
        bus.add_message(ORCH, W1, "x" * 5000)
    with pytest.raises(BusError, match="task body too long"):
        bus.create_task(ORCH, W1, "t", "x" * 20000)


def test_bad_address_refused(bus, outbox):
    with pytest.raises(BusError, match="bad address"):
        ops.create_task(bus, ORCH, "codex:?", "x", deliver=outbox)
    with pytest.raises(BusError, match="bad address"):
        ops.create_task(bus, ORCH, "slack:x", "x", deliver=outbox)


@pytest.mark.skipif(os.name == "nt", reason="file modes: Windows uses the folder ACL (test_windows.py)")
def test_files_are_private(bus):
    assert oct(bus.root.stat().st_mode & 0o777) == "0o700"
    assert oct((bus.root / "bus.db").stat().st_mode & 0o777) == "0o600"


# ---------- MCP server ----------

def rpc(server, *reqs):
    out = io.StringIO()
    server.serve(io.StringIO("".join(json.dumps(r) + "\n" for r in reqs)), out)
    return [json.loads(line) for line in out.getvalue().splitlines()]


def call(server, rid, name, **args):
    return {"jsonrpc": "2.0", "id": rid, "method": "tools/call", "params": {"name": name, "arguments": args}}


def test_mcp_round_trip(bus, outbox):
    orch = Server(bus, agent="claude", deliver=outbox)
    orch.detected = ORCH
    worker = Server(bus, agent="codex", deliver=outbox)  # Codex: identity not detected
    worker.detected = None
    init, tools = rpc(orch, {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "x"}},
                      {"jsonrpc": "2.0", "method": "notifications/initialized"},
                      {"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
    names = {t["name"] for t in tools["result"]["tools"]}
    assert {"task_create", "task_claim", "task_update", "bus_send"} <= names
    created, = rpc(orch, call(orch, 3, "task_create", to=W1, title="add tests"))
    tid = json.loads(created["result"]["content"][0]["text"])["task"]["id"]
    unknown, = rpc(worker, call(worker, 4, "task_claim", task_id=tid))
    assert unknown["result"]["isError"] and "assigned to codex:w1, not codex:?" in unknown["result"]["content"][0]["text"]
    claimed, done = rpc(worker, call(worker, 5, "task_claim", task_id=tid, me=W1),
                        call(worker, 6, "task_update", task_id=tid, state="done", note="added 3", me=W1))
    assert not claimed["result"]["isError"] and not done["result"]["isError"]
    assert outbox.sent[-1][0] == ORCH and "done: added 3" in outbox.sent[-1][1]
    spoof, = rpc(worker, call(worker, 7, "bus_whoami", me="claude:orch"))
    assert spoof["result"]["isError"]  # a Codex server cannot claim a Claude address


def test_mcp_detected_identity_ignores_me(bus, outbox):
    s = Server(bus, agent="claude", deliver=outbox)
    s.detected = ORCH
    r, = rpc(s, call(s, 1, "bus_whoami", me="claude:someone-else"))
    assert json.loads(r["result"]["content"][0]["text"])["address"] == ORCH


# ---------- CLI ----------

def test_cli_flow(bus, outbox, capsys):
    assert run(["--as", ORCH, "task", "create", W1, "lint"], bus=bus, deliver=outbox) == 0
    tid = json.loads(capsys.readouterr().out)["task"]["id"]
    assert run(["--as", W1, "task", "claim", str(tid)], bus=bus, deliver=outbox) == 0
    assert run(["--as", W2, "task", "claim", str(tid)], bus=bus, deliver=outbox) == 1
    assert "not queued" in capsys.readouterr().err
    assert run(["status"], bus=bus, deliver=outbox) == 0
    st = json.loads(capsys.readouterr().out)
    assert st["tasks"]["claimed"]["count"] == 1
    assert run(["sweep", "--dry-run"], bus=bus, deliver=outbox) == 0
    assert run(["gc"], bus=bus, deliver=outbox) == 0


# ---------- phase 0 (DESIGN.md 9.8): create_task is one transaction ----------

def test_p0_create_task_failure_leaves_no_task(bus, outbox, monkeypatch):
    """An error after the insert, before the wake is queued (here: the queue step fails), rolls the
    insert back. Before, a queued task stayed with no wake until the sweep's start_ready found it."""
    def broken(*a, **k):
        raise RuntimeError("disk full")
    monkeypatch.setattr(ops, "queue_message", broken)
    with pytest.raises(RuntimeError, match="disk full"):
        ops.create_task(bus, ORCH, W1, "t", deliver=outbox)
    assert bus.list_tasks() == [] and outbox.sent == []
    assert not bus.db.in_transaction


def test_p0_create_task_delivers_after_the_commit(bus):
    """The wake is sent after the commit: a slow send must not hold the write lock, and the worker must
    find the task when it reads it."""
    seen = []

    def deliver(to, body, sender):
        seen.append((bus.db.in_transaction, len(bus.list_tasks())))
    r = ops.create_task(bus, ORCH, W1, "t", deliver=deliver)
    assert seen == [(False, 1)] and r["message"]["state"] == "delivered"
    assert bus.task(r["task"]["id"])["woken_at"] is not None

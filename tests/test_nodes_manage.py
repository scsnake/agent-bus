"""Nodes, plan phases B and C (DESIGN.md 11.8, 11.9): rename, move, role, rm/leave, prune, end, task reassign,
the node lifecycle in the sweep, the doctor node and setup checks, the CLI auto sender and the MCP node tools."""
import json
import sqlite3

import pytest

from agent_bus import cli, delivery, doctor, ops
from agent_bus.mcp_server import Server
from agent_bus.store import Bus, BusError, Settings
from agent_bus.sweep import sweep


def ident(kind, native, cwd="/work/repo"):
    return {"kind": kind, "native_id": native, "cwd": cwd, "raw": [f"{kind}:{native}"], "display": native}


BOSS, BOSS2 = ident("claude", "sid-boss"), ident("claude", "sid-boss2")
API, DOCS = ident("codex", "thread-api"), ident("agy", "conv-docs")


@pytest.fixture
def alive(monkeypatch):
    """Liveness by node name ({name: True/False/None}, default True), for ops and the sweep."""
    table = {}

    def live(bus, address):
        n = bus.node(address[1:]) if address.startswith("@") else None
        return table.get(address[1:], True) if n else (False if address.startswith("@") else True)
    monkeypatch.setattr(ops, "_alive", lambda bus, node: table.get(node["name"], True))
    monkeypatch.setattr(delivery, "liveness", live)
    return table


@pytest.fixture
def group(bus, outbox, alive):
    """@boss leads @api (codex) and @docs (agy); @boss2 leads nobody."""
    ops.lead(bus, BOSS, "boss", deliver=outbox)
    ops.join(bus, API, "api", deliver=outbox)
    ops.join(bus, DOCS, "docs", deliver=outbox)
    ops.lead(bus, BOSS2, "boss2", deliver=outbox)
    outbox.sent.clear()
    return bus


def to(outbox, addr):
    return [b for r, b, s in outbox.sent if r == addr]


# --- rename ---

def test_b_rename_moves_open_rows_and_tells_the_lead(group, outbox):
    bus = group
    tid = ops.create_task(bus, "@boss", "@api", "t", deliver=outbox)["task"]["id"]
    r = ops.rename(bus, "@api", None, "builder", deliver=outbox)
    assert r["node"]["name"] == "builder" and bus.task(tid)["assignee"] == "@builder"
    assert any("worker @api is now @builder" in b for b in to(outbox, "@boss"))
    assert bus.node("api") is None
    with pytest.raises(BusError, match="no node @api"):
        ops.inbox(bus, "@api")  # the old name is gone at once


def test_b_rename_an_orchestrator_updates_its_workers(group, outbox):
    ops.rename(group, "user:cli", "boss", "chief", deliver=outbox)
    assert group.node("api")["lead"] == "chief" and group.node("docs")["lead"] == "chief"
    assert any("your orchestrator @boss is now @chief" in b for b in to(outbox, "@api"))


def test_b_rename_rules(group, outbox):
    with pytest.raises(BusError, match="may not change"):
        ops.rename(group, "@docs", "api", "x", deliver=outbox)  # another worker
    with pytest.raises(BusError, match="taken"):
        ops.rename(group, "@api", None, "docs", deliver=outbox)
    with pytest.raises(BusError, match="reserved"):
        ops.rename(group, "@api", None, "lead", deliver=outbox)
    assert ops.rename(group, "@boss", "api", "api2", deliver=outbox)["node"]["name"] == "api2"  # its lead may


# --- move and role ---

def test_b_move_tells_old_lead_new_lead_and_worker(group, outbox):
    r = ops.move(group, "@boss", "api", "boss2", deliver=outbox)
    assert r["node"]["lead"] == "boss2"
    assert any("worker @api left your group" in b for b in to(outbox, "@boss"))
    assert any("worker @api" in b and "joined your group" in b for b in to(outbox, "@boss2"))
    assert any("you now work for @boss2" in b for b in to(outbox, "@api"))
    assert ops.move(group, "@api", None, "none", deliver=outbox)["node"]["lead"] is None
    with pytest.raises(BusError, match="is an orchestrator"):
        ops.move(group, "user:cli", "boss", "boss2", deliver=outbox)


def test_b_role_only_by_the_user(group, outbox):
    with pytest.raises(BusError, match="only the user"):
        ops.set_role(group, "@boss", "api", "orchestrator", deliver=outbox)
    r = ops.set_role(group, "user:cli", "boss", "worker", lead="boss2", deliver=outbox)
    assert r["node"]["role"] == "worker" and r["node"]["lead"] == "boss2"
    assert group.node("api")["lead"] is None and any("became a worker" in b for b in to(outbox, "@api"))


# --- rm, leave, end ---

def test_b_rm_with_open_work_needs_a_choice(group, outbox):
    tid = ops.create_task(group, "@boss", "@api", "t", deliver=outbox)["task"]["id"]
    with pytest.raises(BusError, match=rf"open tasks \[{tid}\].*--reassign"):
        ops.remove(group, "@boss", "api", deliver=outbox)
    with pytest.raises(BusError, match="one of"):
        ops.remove(group, "@boss", "api", cancel=True, force=True, deliver=outbox)
    with pytest.raises(BusError, match="may not change"):
        ops.remove(group, "@docs", "api", force=True, deliver=outbox)


def test_b_rm_reassign_queued_and_started(group, outbox):
    bus = group
    q = ops.create_task(bus, "@boss", "@api", "queued", deliver=outbox)["task"]["id"]
    c = ops.create_task(bus, "@boss", "@api", "claimed", body="do x", deliver=outbox)["task"]["id"]
    ops.claim_task(bus, "@api", c)
    outbox.sent.clear()
    r = ops.remove(bus, "@boss", "api", reassign_to="@docs", deliver=outbox)
    assert bus.task(q)["assignee"] == "@docs" and any(f"New task {q}" in b for b in to(outbox, "@docs"))
    copy = next(x["copy"] for x in r["tasks"] if x["task"] == c)
    assert bus.task(c)["state"] == "cancelled" and bus.task(copy)["assignee"] == "@docs"
    assert "Reassigned from task" in bus.task(copy)["body"] and bus.task(copy)["creator"] == "@boss"
    assert bus.node("api") is None and any("worker @api left the bus (removed by @boss)" in b
                                           for b in to(outbox, "@boss")) is False  # the lead did it: no notice
    line = (bus.root / "archive.jsonl").read_text(encoding="utf-8").strip().splitlines()[-1]
    assert json.loads(line)["node"]["name"] == "api"


def test_b_rm_cancel_and_force(group, outbox):
    bus = group
    a = ops.create_task(bus, "@boss", "@api", "a", deliver=outbox)["task"]["id"]
    ops.remove(bus, "user:cli", "api", cancel=True, deliver=outbox)
    assert bus.task(a)["state"] == "cancelled"
    assert any("worker @api left the bus (removed by user:cli)" in b for b in to(outbox, "@boss"))
    d = ops.create_task(bus, "@boss", "@docs", "d", deliver=outbox)["task"]["id"]
    ops.claim_task(bus, "@docs", d)
    ops.remove(bus, "@docs", None, force=True, deliver=outbox)  # bus leave --force
    assert bus.task(d)["state"] == "claimed" and bus.node("docs") is None


def test_b_rm_orchestrator_unassigns_its_workers(group, outbox):
    ops.remove(group, "@boss", None, deliver=outbox)
    assert group.node("api")["lead"] is None
    assert any("your orchestrator @boss left the bus" in b for b in to(outbox, "@api"))


def test_b_removed_owner_is_orphaned_at_lease_end(group, outbox, clock):
    bus = group
    t = ops.create_task(bus, "@boss", "@api", "t", deliver=outbox)["task"]["id"]
    ops.claim_task(bus, "@api", t)
    ops.remove(bus, "user:cli", "api", force=True, deliver=outbox)
    clock.advance(bus.settings.lease + 1)
    sweep(bus, deliver=outbox)  # real liveness of the patched module: a missing node is False
    assert bus.task(t)["state"] == "orphaned"



def test_b_removed_node_is_gone_with_real_liveness(bus, outbox, clock):
    """No alive fixture: delivery.liveness itself must call a removed node gone (False), so its claimed task
    is orphaned at lease end, not 1 hour later as for an unknown (Codex) owner."""
    bus.add_node("api", "codex", "thread-api", "worker", None)
    t = ops.create_task(bus, "user:cli", "@api", "t", deliver=outbox)["task"]["id"]
    ops.claim_task(bus, "@api", t)
    with bus.tx():
        bus.delete_node("api", why="test")
    assert delivery.liveness(bus, "@api") is False
    clock.advance(bus.settings.lease + 1)
    sweep(bus, deliver=outbox)
    assert bus.task(t)["state"] == "orphaned"


def test_b_end_group(group, outbox):
    bus = group
    t = ops.create_task(bus, "@boss", "@api", "t", deliver=outbox)["task"]["id"]
    with pytest.raises(BusError, match="may not change"):
        ops.end_group(bus, "@api", "boss", deliver=outbox)  # a worker cannot end its lead's group
    r = ops.end_group(bus, "@boss", None, cancel_open=True, deliver=outbox)
    assert set(r["workers"]) == {"@api", "@docs"} and r["cancelled"] == [t]
    assert bus.node("api")["lead"] is None and any("group of @boss ended" in b for b in to(outbox, "@docs"))
    with pytest.raises(BusError, match="not an orchestrator"):
        ops.end_group(bus, "user:cli", "api", deliver=outbox)


# --- task reassign ---

def test_b_task_reassign(group, outbox):
    bus = group
    t = ops.create_task(bus, "@boss", "@api", "t", deliver=outbox)["task"]["id"]
    with pytest.raises(BusError, match="only the creator"):
        ops.reassign_task(bus, "@docs", t, "@docs", deliver=outbox)
    ops.reassign_task(bus, "@boss", t, "@docs", deliver=outbox)
    assert bus.task(t)["assignee"] == "@docs" and bus.task(t)["woken_at"]
    ops.claim_task(bus, "@docs", t)
    with pytest.raises(BusError, match="--force"):
        ops.reassign_task(bus, "@boss", t, "@api", deliver=outbox)
    r = ops.reassign_task(bus, "user:cli", t, "codex:thread-api", force=True, deliver=outbox)
    assert bus.task(t)["state"] == "cancelled" and bus.task(r["copy"])["assignee"] == "@api"
    assert any(f"task {t} cancelled" in b for b in to(outbox, "@docs"))


# --- sweep lifecycle and prune ---

def test_b_sweep_marks_and_removes_gone_nodes(group, outbox, alive, clock):
    bus = group
    t = ops.create_task(bus, "@boss2", "@docs", "keeps docs", deliver=outbox)["task"]["id"]
    alive.update(boss=False, docs=False)
    sweep(bus, deliver=outbox)
    assert bus.node("boss")["gone_at"] == clock() and bus.node("docs")["gone_at"] == clock()
    alive["boss"] = True
    sweep(bus, deliver=outbox)
    assert bus.node("boss")["gone_at"] is None  # back: the mark goes
    alive["boss"] = False
    sweep(bus, deliver=outbox)
    clock.advance(bus.settings.keep_gone_nodes + 1)
    acts = sweep(bus, deliver=outbox)
    assert ("remove_node", "boss") in acts and bus.node("boss") is None
    assert bus.node("docs") is not None and bus.task(t)["state"] == "queued"  # an open task keeps the node
    assert bus.node("api")["lead"] is None and any("@boss is gone" in b for b in to(outbox, "@api"))


def test_b_codex_node_with_no_call_is_removed(group, outbox, alive, clock):
    alive["api"] = None
    clock.advance(group.settings.keep_gone_nodes - 10)
    assert ("remove_node", "api") not in sweep(group, deliver=outbox)
    ops.inbox(group, "@api")  # a bus call: seen now
    clock.advance(20)
    assert ("remove_node", "api") not in sweep(group, deliver=outbox)
    clock.advance(group.settings.keep_gone_nodes)
    assert ("remove_node", "api") in sweep(group, deliver=outbox)


def test_b_prune(group, outbox, alive, clock):
    alive["docs"] = False
    assert ops.prune(group, "user:cli")["gone"] == []  # gone time counts from the first sweep that sees it
    sweep(group, deliver=outbox)
    clock.advance(group.settings.keep_gone_nodes + 1)
    with pytest.raises(BusError, match="only the user"):
        ops.prune(group, "@boss", apply=True)
    assert ops.prune(group, "user:cli") == {"apply": False, "gone": ["@docs"], "removed": []}
    assert group.node("docs") is not None
    assert ops.prune(group, "user:cli", apply=True, deliver=outbox)["removed"] == ["@docs"]


def test_b_old_nodes_table_gets_gone_at(tmp_path, clock):
    root = tmp_path / "bus"
    root.mkdir()
    db = sqlite3.connect(root / "bus.db")
    db.execute("CREATE TABLE nodes (name TEXT PRIMARY KEY, device TEXT NOT NULL DEFAULT 'local', kind TEXT NOT NULL,"
               " native_id TEXT NOT NULL, role TEXT NOT NULL, lead TEXT, label TEXT NOT NULL DEFAULT '', cwd TEXT,"
               " joined_at REAL NOT NULL, updated_at REAL NOT NULL, seen_at REAL)")
    db.commit()
    db.close()
    b = Bus(root=root, settings=Settings(), now=clock)
    try:
        assert "gone_at" in b._columns("nodes")
    finally:
        b.close()


# --- doctor ---

def test_b_doctor_node_checks_and_apply(group, outbox, alive, clock, tmp_path, monkeypatch):
    bus = group
    monkeypatch.setattr(doctor, "check_setup", lambda *a: [])
    alive.update(boss2=False, boss=False)
    t = ops.create_task(bus, "@boss", "@api", "t", deliver=outbox)["task"]["id"]
    ops.claim_task(bus, "@api", t)
    alive["api"] = False
    sweep(bus, deliver=outbox)  # marks them gone
    clock.advance(bus.settings.keep_gone_nodes + 1)
    c = {x["check"]: x for x in doctor.check_nodes(bus)}
    assert "@boss2" in c["gone nodes"]["detail"] and "@boss" not in c["gone nodes"]["detail"].split(";")[0].replace(
        "@boss2", "")  # @boss created an open task: kept
    assert c["stuck work"]["ok"] is False and f"@api owns [{t}]" in c["stuck work"]["detail"]
    assert "@api" in c["headless workers"]["detail"] and "@docs" in c["headless workers"]["detail"]
    doctor.check_nodes(bus, apply=True)
    assert bus.node("boss2") is None and bus.node("docs")["lead"] is None and bus.node("boss") is not None


def test_b_doctor_setup_checks(tmp_path, monkeypatch):
    home, root = tmp_path / "home", tmp_path / "bus"
    monkeypatch.delenv("CLAUDE_CONFIG_DIR", raising=False)
    monkeypatch.delenv("CODEX_HOME", raising=False)
    (home / ".claude").mkdir(parents=True)
    (home / ".codex").mkdir()
    (home / ".claude.json").write_text(json.dumps({"mcpServers": {"agent-bus": {
        "command": "x", "env": {"AGENT_BUS_DIR": str(tmp_path / "other")}}}}), encoding="utf-8")
    (home / ".claude" / "settings.json").write_text(json.dumps({"hooks": {"Stop": [{"hooks": [
        {"command": "bus hook stop"}]}]}}), encoding="utf-8")
    (home / ".codex" / "config.toml").write_text('sandbox_mode = "workspace-write"\n[mcp_servers.agent-bus]\n'
                                                 'command = "x"\n', encoding="utf-8")
    c = {x["check"]: x for x in doctor.check_setup(root, home, {"claude", "codex", "agy"})}
    assert c["mcp claude"]["ok"] is False and "another bus" in c["mcp claude"]["detail"]
    assert c["mcp codex"]["ok"] is True and c["mcp agy"]["ok"] is None
    assert c["claude worker hooks"]["ok"] is None and "pretool" in c["claude worker hooks"]["detail"]
    assert c["codex sandbox"]["ok"] is False
    (home / ".codex" / "config.toml").write_text(
        f'sandbox_mode = "workspace-write"\n[sandbox_workspace_write]\nwritable_roots = [{json.dumps(str(root))}]\n',
        encoding="utf-8")
    c = {x["check"]: x for x in doctor.check_setup(root, home, {"codex"})}
    assert c["codex sandbox"]["ok"] is None and "mcp claude" not in c


# --- CLI auto sender ---

def test_c_cli_sender_is_the_node_of_this_session(group, outbox, monkeypatch, capsys):
    bus = group
    monkeypatch.setattr(cli, "shell_native", lambda: ("codex", "thread-api"))
    assert cli.run(["send", "@boss", "hi"], bus=bus, deliver=outbox) == 0
    assert outbox.sent[-1][2] == "@api"
    assert cli.run(["--as", "user:me", "send", "@boss", "hi"], bus=bus, deliver=outbox) == 0
    assert outbox.sent[-1][2] == "user:me"
    monkeypatch.setattr(cli, "shell_native", lambda: None)  # a terminal
    assert cli.run(["send", "@boss", "x"], bus=bus, deliver=outbox) == 0 and outbox.sent[-1][2] == "user:cli"
    monkeypatch.setattr(cli, "shell_native", lambda: ("codex", "not-joined"))
    assert cli.run(["send", "@boss", "y"], bus=bus, deliver=outbox) == 0 and outbox.sent[-1][2] == "user:cli"


def test_c_cli_node_commands(group, outbox, monkeypatch, capsys):
    bus = group
    monkeypatch.setattr(cli, "shell_native", lambda: ("codex", "thread-api"))
    assert cli.run(["rename", "builder"], bus=bus, deliver=outbox) == 0
    assert cli.run(["move", "boss2"], bus=bus, deliver=outbox) == 0
    assert bus.node("builder")["lead"] == "boss2"
    monkeypatch.setattr(cli, "shell_native", lambda: None)
    assert cli.run(["role", "builder", "orchestrator"], bus=bus, deliver=outbox) == 0
    assert cli.run(["end", "builder"], bus=bus, deliver=outbox) == 0
    t = ops.create_task(bus, "@boss", "@docs", "t", deliver=outbox)["task"]["id"]
    assert cli.run(["task", "reassign", str(t), "@builder"], bus=bus, deliver=outbox) == 0
    assert cli.run(["rm", "docs"], bus=bus, deliver=outbox) == 0
    assert cli.run(["prune"], bus=bus, deliver=outbox) == 0
    assert cli.run(["rename", "a", "b", "c"], bus=bus) == 1
    monkeypatch.setattr(cli, "shell_native", lambda: ("codex", "thread-api"))
    assert cli.run(["leave"], bus=bus, deliver=outbox) == 1  # its open task blocks it
    assert cli.run(["leave", "--cancel"], bus=bus, deliver=outbox) == 0 and bus.node("builder") is None


# --- MCP node tools ---

def test_c_mcp_node_tools(bus, outbox, alive):
    ops.lead(bus, BOSS, "boss", deliver=outbox)
    srv = Server(bus=bus, agent="codex", deliver=outbox)
    with pytest.raises(BusError, match="unknown"):
        srv.call("bus_join", {})
    r = srv.call("bus_join", {"me": "codex:thread-api", "name": "api", "label": "tester"})
    assert r["address"] == "@api" and r["node"]["lead"] == "boss"
    rows = srv.call("bus_list", {"me": "@api"})
    assert {x["address"] for x in rows["nodes"]} == {"@boss", "@api"} and rows["not_joined"] == []
    assert srv.call("bus_node", {"me": "@api", "action": "show"})["label"] == "tester"
    srv.call("bus_node", {"me": "@api", "action": "rename", "value": "builder"})
    with pytest.raises(BusError, match="needs value"):
        srv.call("bus_node", {"me": "@builder", "action": "move"})
    srv.call("bus_node", {"me": "@builder", "action": "move", "value": "none"})
    assert bus.node("builder")["lead"] is None
    srv.call("bus_leave", {"me": "@builder"})
    assert bus.node("builder") is None


def test_c_mcp_join_lead_choice_is_an_error_with_the_choices(bus, outbox, alive):
    ops.lead(bus, BOSS, "boss", deliver=outbox)
    ops.lead(bus, BOSS2, "boss2", deliver=outbox)
    srv = Server(bus=bus, agent="codex", deliver=outbox)
    with pytest.raises(BusError, match="Choices: @boss, @boss2"):
        srv.call("bus_join", {"me": "codex:t1"})
    r = srv.call("bus_join", {"me": "codex:t1", "role": "orchestrator", "name": "boss3"})
    assert r["node"]["role"] == "orchestrator"


def test_c_mcp_join_from_claude_uses_the_registry(bus, outbox, alive, monkeypatch):
    from agent_bus.adapters import claude
    monkeypatch.setattr(claude, "claude_session_pid", lambda: 4242)
    monkeypatch.setattr(claude, "claude_session_name", lambda pid: "boss-tab")
    monkeypatch.setattr(claude, "entry_for_pid", lambda pid: {"sessionId": "sid-boss", "name": "boss-tab",
                                                              "cwd": "/work/repo"} if pid == 4242 else None)
    srv = Server(bus=bus, agent="claude", deliver=outbox)
    r = srv.call("bus_join", {"role": "orchestrator", "name": "boss"})
    assert r["node"]["kind"] == "claude" and r["node"]["native_id"] == "sid-boss"
    assert srv.call("bus_whoami", {})["address"] == "@boss"


# --- Codex review fixes (2026-12-12) ---

def test_r_reassign_of_a_started_task_is_all_or_nothing(group, outbox):
    """Codex P2: the cancel committed before the copy failed (body over the limit), so no copy existed."""
    from agent_bus.store import MAX_TASK_BODY_CHARS
    bus = group
    t = ops.create_task(bus, "@boss", "@api", "big", body="x" * (MAX_TASK_BODY_CHARS - 5), deliver=outbox)["task"]["id"]
    ops.claim_task(bus, "@api", t)
    outbox.sent.clear()
    with pytest.raises(BusError, match="too long"):
        ops.reassign_task(bus, "@boss", t, "@docs", force=True, deliver=outbox)
    assert bus.task(t)["state"] == "claimed" and outbox.sent == []
    with pytest.raises(BusError, match="too long"):
        ops.remove(bus, "@boss", "api", reassign_to="@docs", deliver=outbox)
    assert bus.task(t)["state"] == "claimed" and bus.node("api") is not None and outbox.sent == []


def test_r_doctor_apply_after_pruning_a_lead(group, outbox, alive, clock, monkeypatch):
    """Codex P2: the prune cleared the workers' lead, then the stale list moved them again and failed."""
    bus = group
    alive["boss"] = False
    sweep(bus, deliver=outbox)
    clock.advance(bus.settings.keep_gone_nodes + 1)
    out = {c["check"]: c for c in doctor.check_nodes(bus, apply=True)}
    assert bus.node("boss") is None and bus.node("api")["lead"] is None and bus.node("docs")["lead"] is None
    assert "headless workers" not in out


def test_r_unnamed_claude_session_is_found(bus, outbox, alive, monkeypatch):
    """Codex P2: an unnamed Claude session can join; the MCP server must find it by its registry entry."""
    from agent_bus import oslayer
    from agent_bus.adapters import claude
    monkeypatch.setattr(oslayer, "parent_chain", lambda: [(111, "zsh"), (4242, "claude"), (1, "launchd")])
    monkeypatch.setattr(claude, "entry_for_pid", lambda pid: {"sessionId": "sid-x", "cwd": "/w"} if pid == 4242 else None)
    assert claude.claude_session_pid() == 4242
    ops.lead(bus, ident("claude", "sid-x"), "boss", deliver=outbox)
    srv = Server(bus=bus, agent="claude", deliver=outbox)
    assert srv.call("bus_whoami", {})["address"] == "@boss"


def test_r_hooks_act_for_an_unnamed_node(bus, outbox, alive, monkeypatch):
    """Codex P2: the hooks needed a native name; a node with none could ask the user. A session that did
    not join still opens no bus (agy review W4)."""
    import io
    from agent_bus import hooks
    monkeypatch.setenv("AGENT_BUS_DIR", str(bus.root))
    monkeypatch.setattr(hooks, "session_address", lambda sid: None)
    ops.lead(bus, BOSS, "boss", deliver=outbox)
    ops.join(bus, ident("claude", "sid-w"), "w", deliver=outbox)
    t = ops.create_task(bus, "@boss", "@w", "t", deliver=outbox)["task"]["id"]
    ops.claim_task(bus, "@w", t)
    assert not hooks.joined_node("sid-other") and hooks.joined_node("sid-w")
    out = io.StringIO()
    hooks.run("pretool", io.StringIO(json.dumps({"session_id": "sid-w", "tool_name": "AskUserQuestion"})), out, bus=bus)
    assert "deny" in out.getvalue()
    hooks.run("stop", io.StringIO(json.dumps({"session_id": "sid-w", "last_assistant_message": "Which one?"})),
              io.StringIO(), bus=bus, deliver=outbox)
    assert bus.task(t)["state"] == "blocked"


# --- not joined, and bus adopt (DESIGN.md 11.11) ---

@pytest.fixture
def old_group(bus, outbox, alive, monkeypatch):
    """Sessions of the old address system: claude:lead x gives tasks to two Codex threads; the user gives one."""
    from agent_bus import servers
    from agent_bus.adapters import claude as cl
    monkeypatch.setattr(cl, "native_of", lambda bus, t: {"lead x": "sid-lx"}.get(t))
    monkeypatch.setattr(cl, "entry_by_session", lambda sid: {"cwd": "/w/lx", "name": "lead x"} if sid == "sid-lx" else None)
    monkeypatch.setattr(servers, "old_servers", lambda now=None: [])
    ids = {k: ops.create_task(bus, by, to, k, deliver=outbox)["task"]["id"] for k, by, to in (
        ("a", "claude:lead x", "codex:thread-one"), ("b", "claude:lead x", "codex:thread-two"),
        ("c", "user:cli", "codex:thread-three"))}
    ops.claim_task(bus, "codex:thread-one", ids["a"])
    outbox.sent.clear()
    return ids


def test_a_unjoined_list_and_ls(bus, old_group, capsys):
    ops.lead(bus, BOSS, "boss")
    rows = {r["address"]: r for r in ops.unjoined(bus)}
    assert set(rows) == {"claude:lead x", "codex:thread-one", "codex:thread-two", "codex:thread-three"}
    assert [t["id"] for t in rows["claude:lead x"]["gives"]] == [old_group["a"], old_group["b"]]
    assert [t["id"] for t in rows["codex:thread-one"]["works"]] == [old_group["a"]]
    assert cli.run(["ls"], bus=bus) == 0
    out = capsys.readouterr().out
    assert "@boss" in out and "not joined" in out and f"works on task {old_group['a']} claimed" in out
    assert cli.run(["ls", "--json"], bus=bus) == 0
    assert len(json.loads(capsys.readouterr().out)["not_joined"]) == 4


def test_a_adopt_dry_run_plan(bus, old_group):
    r = ops.adopt(bus, "user:cli")
    plan = {p["address"]: p for p in r["plan"]}
    assert plan["claude:lead x"]["role"] == "orchestrator" and plan["claude:lead x"]["name"] == "lead-x"
    assert plan["claude:lead x"]["cwd"] == "/w/lx" and r["plan"][0]["address"] == "claude:lead x"
    assert plan["codex:thread-one"] == {**plan["codex:thread-one"], "role": "worker", "lead": "lead-x",
                                        "name": "codex-thread-o"}
    assert plan["codex:thread-three"]["lead"] is None  # its task came from the user
    assert r["adopted"] == [] and bus.nodes() == []


def test_a_adopt_apply(bus, outbox, old_group):
    r = ops.adopt(bus, "user:cli", apply=True, names={"codex:thread-two": "@two"}, deliver=outbox)
    assert r["adopted"][0] == "@lead-x" and set(r["adopted"]) == {"@lead-x", "@codex-thread-o", "@two",
                                                                  "@codex-thread-t"}
    a = bus.task(old_group["a"])
    assert a["creator"] == "@lead-x" and a["owner"] == "@codex-thread-o" and a["state"] == "claimed"
    assert bus.node("two")["lead"] == "lead-x" and bus.node("codex-thread-t")["lead"] is None
    assert bus.node("lead-x")["native_id"] == "sid-lx" and bus.node("lead-x")["cwd"] == "/w/lx"
    assert any("adopted into the node system as @two, a worker of @lead-x" in b for b in to(outbox, "@two"))
    assert any("worker @two" in b and "joined your group" in b for b in to(outbox, "@lead-x"))
    assert ops.unjoined(bus) == [] and ops.adopt(bus, "user:cli")["plan"] == []
    ops.claim_task(bus, "@two", old_group["b"])  # the worker goes on under its @name


def test_a_adopt_refusals(bus, outbox, old_group, monkeypatch):
    from agent_bus import servers
    with pytest.raises(BusError, match="only the user"):
        ops.adopt(bus, "codex:thread-one", apply=True)
    monkeypatch.setattr(servers, "old_servers", lambda now=None: [{"session": "Claude session api tests (pid 7)"}])
    assert ops.adopt(bus, "user:cli")["old_servers"]  # the dry run shows them
    with pytest.raises(BusError, match=r"old code .*Claude session api tests \(pid 7\).*Reconnect"):
        ops.adopt(bus, "user:cli", apply=True, deliver=outbox)
    assert bus.nodes() == []
    monkeypatch.setattr(servers, "old_servers", lambda now=None: None)
    with pytest.raises(BusError, match="cannot list"):
        ops.adopt(bus, "user:cli", apply=True, deliver=outbox)
    with pytest.raises(BusError, match="taken"):
        ops.adopt(bus, "user:cli", names={"codex:thread-one": "lead-x"})
    assert ops.adopt(bus, "user:cli", apply=True, force=True, deliver=outbox)["adopted"]


def test_a_adopt_skips_gone_and_tokenless(bus, outbox, old_group, monkeypatch):
    live = delivery.liveness
    monkeypatch.setattr(delivery, "liveness", lambda b, a: False if a == "codex:thread-two" else live(b, a))
    ops.create_task(bus, "user:cli", "agy:conv-x", "d", deliver=outbox)
    monkeypatch.setattr(delivery, "liveness", lambda b, a: {"codex:thread-two": False, "agy:conv-x": None}.get(a, True))
    r = ops.adopt(bus, "user:cli")
    why = {s["address"]: s["why"] for s in r["skipped"]}
    assert why == {"codex:thread-two": "its session is gone",
                   "agy:conv-x": "no agy token: run `bus join` in that conversation"}


def test_a_cli_adopt(bus, outbox, old_group, monkeypatch, capsys):
    monkeypatch.setattr(cli, "shell_native", lambda: None)
    assert cli.run(["adopt"], bus=bus, deliver=outbox) == 0
    out = capsys.readouterr().out
    assert "claude:lead x" in out and "-> @lead-x" in out and "dry run" in out
    assert cli.run(["adopt", "--name", "bad"], bus=bus) == 1
    assert cli.run(["adopt", "--apply", "--name", "codex:thread-one=one"], bus=bus, deliver=outbox) == 0
    assert "adopted:" in capsys.readouterr().out and bus.node("one")["lead"] == "lead-x"


def test_a_servers_old_and_new(monkeypatch):
    from agent_bus import oslayer, servers
    from agent_bus.oslayer import posix
    assert (posix.etime_seconds("1-02:03:04"), posix.etime_seconds("02:03:04"), posix.etime_seconds("03:04")) \
        == (93784, 7384, 184)
    monkeypatch.setattr(servers, "code_time", lambda: 1000.0)
    monkeypatch.setattr(servers, "_session", lambda ppid, procs: f"pid {ppid}")
    monkeypatch.setattr(oslayer, "process_list", lambda: [
        (10, 2, 500, "/u/python3 /u/bin/agent-bus-mcp --agent claude"), (11, 3, 10, "/u/agent-bus-mcp --agent agy"),
        (12, 4, 5, "grep agent-bus-mcp-x"), (13, 4, 5, "pgrep -f bin/agent-bus-mcp")])
    s = servers.mcp_servers(now=lambda: 1100.0)
    assert [(x["pid"], x["agent"], x["old"]) for x in s] == [(10, "claude", True), (11, "agy", False)]
    assert [x["pid"] for x in servers.old_servers(now=lambda: 1100.0)] == [10]
    import time
    monkeypatch.setattr(servers, "code_time", lambda: time.time() - 100)  # doctor uses the real clock
    c = doctor.check_servers()
    assert c["ok"] is False and "1 of 2" in c["detail"] and "pid 2" in c["detail"]
    assert "agy: /mcp, then agent-bus, then Restart" in c["detail"] and "by itself" in c["detail"]
    monkeypatch.setattr(oslayer, "process_list", lambda: None)
    assert servers.mcp_servers() is None and doctor.check_servers()["ok"] is None


# --- the model of each session in bus ls (DESIGN.md 11.12) ---

def test_m_model_readers(tmp_path, monkeypatch, bus):
    import sqlite3
    from agent_bus.adapters import agy, claude, codex
    cfg = tmp_path / "claude"
    (cfg / "projects" / "-w-repo").mkdir(parents=True)
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(cfg))
    lines = [{"type": "assistant", "message": {"model": "claude-opus-5-5"}, "effort": "high"},
             {"type": "user", "message": {"content": "hi"}},
             {"type": "assistant", "message": {"model": "<synthetic>"}}]
    (cfg / "projects" / "-w-repo" / "sid-1.jsonl").write_text("\n".join(json.dumps(x) for x in lines) + "\n")
    assert claude.model_native(bus, "sid-1") == "claude-opus-5-5 high"
    with open(cfg / "projects" / "-w-repo" / "sid-1.jsonl", "a") as fh:  # large entries after the last answer
        for _ in range(4):
            fh.write(json.dumps({"type": "attachment", "content": "x" * 100_000}) + "\n")
    assert claude.model_native(bus, "sid-1") == "claude-opus-5-5 high"
    assert claude.model_native(bus, "sid-none") is None

    home = tmp_path / "codex"
    home.mkdir()
    monkeypatch.setenv("CODEX_HOME", str(home))
    for n, model in ((4, "old-model"), (5, "gpt-6.1-sol")):
        con = sqlite3.connect(home / f"state_{n}.sqlite")
        con.execute("CREATE TABLE threads (id TEXT, model TEXT, reasoning_effort TEXT, cwd TEXT)")
        con.execute("INSERT INTO threads VALUES ('t-1', ?, 'medium', ?)", (model, f"/w/state{n}"))
        con.commit()
        con.close()
    assert codex.model_native(bus, "t-1") == "gpt-6.1-sol medium" and codex.model_native(bus, "t-2") is None
    assert codex.cwd_native(bus, "t-1") == "/w/state5" and codex.cwd_native(bus, "t-2") is None

    for var in ("HOME", "USERPROFILE"):  # Path.home() on POSIX and on Windows
        monkeypatch.setenv(var, str(tmp_path))
    conv = tmp_path / ".gemini" / "antigravity-cli" / "conversations"
    conv.mkdir(parents=True)
    con = sqlite3.connect(conv / "c-1.db")
    con.execute("CREATE TABLE gen_metadata (idx INTEGER, data BLOB, size INTEGER)")
    con.execute("CREATE TABLE executor_metadata (idx INTEGER, data BLOB)")
    con.execute("INSERT INTO gen_metadata VALUES (0, ?, 0)",  # conversation text: it names other models
                (b"review with gemini-4-argon-high and gpt-6.1-sol",))
    con.execute("INSERT INTO executor_metadata VALUES (0, ?)", (b"\x0agemini-3.5-flash-lite\x12gemini-4-hydrogen-tiered-high"
                                                                b"\x1agemini-4-neon-low\x22gemini-4-carbon-high",))
    con.commit()
    con.close()
    assert agy.model_native(bus, "c-1") == "~gemini-4-neon-low" and agy.model_native(bus, "c-2") is None

    for cid, payload, expected in (
        ("c-helium", b"\x0agemini-3.5-flash-lite\x12gemini-helium-tiered-xhigh\x1agemini-helium-high", "~gemini-helium-high"),
        ("c-claude", b"\x0agemini-4-hydrogen-tiered-high\x12claude-opus-5-5-high", "~claude-opus-5-5-high"),
        ("c-sonnet", b"\x0agemini-helium-tiered-xhigh\x12claude-sonnet-5-5-medium", "~claude-sonnet-5-5-medium"),
        ("c-orch-neon", b"\x0agemini-helium-tiered-xhigh\x12gemini-pro-orchestrator-neon", "~gemini-pro-orchestrator-neon"),
        ("c-orch-carb", b"\x0agemini-4-hydrogen-tiered-high\x12gemini-pro-orchestrator", "~gemini-pro-orchestrator"),
        ("c-tiered-only", b"\x0agemini-tiered-high\x12gemini-helium-tiered-xhigh", None),
    ):
        con = sqlite3.connect(conv / f"{cid}.db")
        con.execute("CREATE TABLE executor_metadata (idx INTEGER, data BLOB)")
        con.execute("INSERT INTO executor_metadata VALUES (0, ?)", (payload,))
        con.commit()
        con.close()
        assert agy.model_native(bus, cid) == expected


def test_m_ls_shows_the_model(group, outbox, monkeypatch, capsys):
    monkeypatch.setattr(delivery, "node_model", lambda bus, n: {"boss": "claude-opus-5-5 high"}.get(n["name"]))
    from agent_bus import ops as ops_mod
    monkeypatch.setattr(ops_mod, "node_model", delivery.node_model)
    assert cli.run(["ls"], bus=group) == 0
    out = capsys.readouterr().out
    assert "claude-opus-5-5 high" in out and ops.show_node(group, "boss")["model"] == "claude-opus-5-5 high"


# --- Codex folder and agy "no token" (DESIGN.md 11.13) ---

def test_t_codex_folder_in_ls_and_adopt(bus, outbox, old_group, monkeypatch, capsys):
    from agent_bus.adapters import codex
    monkeypatch.setattr(codex, "cwd_native", lambda bus, n: f"/w/{n}")
    r = ops.adopt(bus, "user:cli")
    assert {p["address"]: p["cwd"] for p in r["plan"]}["codex:thread-one"] == "/w/thread-one"
    ops.adopt(bus, "user:cli", apply=True, deliver=outbox)
    assert bus.node("codex-thread-o")["cwd"] == "/w/thread-one"  # adopt stores it
    ops.join(bus, ident("codex", "thread-z", cwd=None), "z", lead="none", deliver=outbox)
    assert bus.node("z")["cwd"] is None and ops.show_node(bus, "z")["cwd"] == "/w/thread-z"  # ls shows it
    assert cli.run(["ls"], bus=bus) == 0 and "/w/thread-z" in capsys.readouterr().out


def test_t_agy_no_token_state(bus, outbox, monkeypatch, capsys):
    from agent_bus.adapters import agy
    bus.add_node("docs", "agy", "conv-a", "worker", None)
    assert delivery.node_state(bus, bus.node("docs")) == "no token"
    f = agy.agy_token_file(bus.root, "conv-a")
    f.parent.mkdir(parents=True, exist_ok=True)
    f.write_text("PID=999999999\n", encoding="utf-8")  # its agy process ended
    assert delivery.node_state(bus, bus.node("docs")) is None
    monkeypatch.setattr(agy, "token_alive", lambda vals: True)
    assert delivery.node_state(bus, bus.node("docs")) == "live"
    f.unlink()
    assert cli.run(["ls"], bus=bus) == 0 and "no token" in capsys.readouterr().out
    ops.create_task(bus, "user:cli", "agy:conv-b", "t", deliver=outbox)
    assert {r["address"]: r["state"] for r in ops.unjoined(bus)}["agy:conv-b"] == "no token"

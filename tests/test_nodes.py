"""Nodes (DESIGN.md 11, plan phase A): bus names (@name), bus lead / join / whoami / ls / show, and delivery by
the stable native id."""
import json
import os

import pytest

from agent_bus import adapters, cli, delivery, hooks, ops
from agent_bus.adapters import agy as ad_agy
from agent_bus.adapters import claude as ad_claude
from agent_bus.adapters import codex as ad_codex
from agent_bus.address import check_address, check_node_name, is_node, routable
from agent_bus.mcp_server import Server
from agent_bus.store import BusError
from agent_bus.sweep import sweep


def ident(kind, native, cwd="/work/repo", raw=None):
    return {"kind": kind, "native_id": native, "cwd": cwd, "raw": raw if raw is not None else [f"{kind}:{native}"],
            "display": native}


LEAD = ident("claude", "sid-lead", raw=["claude:lead-session"])
API = ident("codex", "thread-api")
DOCS = ident("agy", "conv-docs")


@pytest.fixture
def alive(monkeypatch):
    """Liveness by node name: {name: True/False/None}; default True."""
    table = {}
    monkeypatch.setattr(ops, "_alive", lambda bus, node: table.get(node["name"], True))
    monkeypatch.setattr(delivery, "node_state", lambda bus, node: {True: "idle", False: None, None: "?"}[
        table.get(node["name"], True)])
    monkeypatch.setattr(ops, "node_state", delivery.node_state)
    return table


def bodies(outbox, to):
    return [b for r, b, s in outbox.sent if r == to]


# --- address rules ---

@pytest.mark.parametrize("name", ["api", "a", "0x", "my_repo-codex", "x" * 32])
def test_n_good_names(name):
    assert check_node_name(name) == name and is_node("@" + name) and routable("@" + name)


@pytest.mark.parametrize("name", ["", "Api", "-x", "_x", "a b", "a/b", "a:b", "x" * 33, "café", None, 5])
def test_n_bad_names(name):
    with pytest.raises(BusError, match="bad bus name"):
        check_node_name(name)


@pytest.mark.parametrize("name", ["all", "workers", "lead", "bus", "user", "me", "self", "none"])
def test_n_reserved_names(name):
    with pytest.raises(BusError, match="reserved"):
        check_node_name(name)


@pytest.mark.parametrize("addr", ["@Api", "@", "@a b", "laptop/@api", "laptop/claude:x"])
def test_n_bad_addresses(addr):
    with pytest.raises(BusError):
        check_address(addr)
    assert not routable(addr)


# --- lead and join ---

def test_n_lead_then_worker_joins_and_lead_is_told(bus, outbox, alive):
    r = ops.lead(bus, LEAD, "boss", deliver=outbox)
    assert r["address"] == "@boss" and r["node"]["role"] == "orchestrator" and "orchestrator" in r["guide"]
    w = ops.join(bus, API, "api", deliver=outbox)  # the only live orchestrator
    assert w["node"]["lead"] == "boss" and w["notices"][0]["to"] == "@boss"
    assert "task_claim" in w["guide"] and 'me="@api"' in w["guide"]
    assert any("worker @api (codex, /work/repo) joined" in b for b in bodies(outbox, "@boss"))
    assert ops.lead(bus, LEAD, deliver=outbox)["workers"] == ["@api"]  # a second lead keeps the name


def test_n_join_needs_a_lead_choice(bus, outbox, alive):
    with pytest.raises(ops.NeedLead) as e:
        ops.join(bus, API, "api", deliver=outbox)
    assert e.value.options == [] and "--lead none" in str(e.value)
    ops.lead(bus, LEAD, "boss", deliver=outbox)
    ops.lead(bus, ident("claude", "sid-2"), "boss2", deliver=outbox)
    with pytest.raises(ops.NeedLead) as e:
        ops.join(bus, API, "api", deliver=outbox)
    assert e.value.options == ["@boss", "@boss2"]
    alive["boss2"] = False  # a gone orchestrator is no choice
    assert ops.join(bus, API, "api", deliver=outbox)["node"]["lead"] == "boss"


def test_n_join_lead_none_and_bad_lead(bus, outbox, alive):
    assert ops.join(bus, API, "api", lead="none", deliver=outbox)["node"]["lead"] is None
    with pytest.raises(BusError, match="not an orchestrator"):
        ops.join(bus, DOCS, "docs", lead="api", deliver=outbox)
    with pytest.raises(BusError, match="not an orchestrator"):
        ops.join(bus, DOCS, "docs", lead="@nobody", deliver=outbox)


def test_n_default_name(bus, outbox, alive):
    a = ops.join(bus, ident("codex", "t1", cwd="/x/My Repo"), lead="none", deliver=outbox)
    b = ops.join(bus, ident("codex", "t2", cwd="/x/My Repo"), lead="none", deliver=outbox)
    c = ops.join(bus, ident("agy", "c1", cwd="/"), lead="none", deliver=outbox)
    assert (a["address"], b["address"], c["address"]) == ("@my-repo-codex", "@my-repo-codex-2", "@agy")


def test_n_one_name_per_session(bus, outbox, alive):
    ops.join(bus, API, "api", lead="none", deliver=outbox)
    with pytest.raises(BusError, match="already @api"):
        ops.join(bus, API, "other", lead="none", deliver=outbox)


def test_n_name_of_a_live_session_is_never_taken(bus, outbox, alive):
    ops.join(bus, API, "api", lead="none", deliver=outbox)
    with pytest.raises(BusError, match="taken by a live"):
        ops.join(bus, ident("codex", "t9"), "api", lead="none", take_over=True, deliver=outbox)


def test_n_take_over_a_gone_node_keeps_its_tasks(bus, outbox, alive):
    ops.lead(bus, LEAD, "boss", deliver=outbox)
    ops.join(bus, API, "api", deliver=outbox)
    tid = ops.create_task(bus, "@boss", "@api", "build", deliver=outbox)["task"]["id"]
    ops.claim_task(bus, "@api", tid)
    alive["api"] = None  # Codex: unknown
    new = ident("codex", "thread-new")
    with pytest.raises(BusError, match="--take-over"):
        ops.join(bus, new, "api", deliver=outbox)
    r = ops.join(bus, new, "api", take_over=True, deliver=outbox)
    assert r["took_over"] and r["node"]["native_id"] == "thread-new" and r["node"]["lead"] == "boss"
    assert bus.task(tid)["owner"] == "@api"
    ops.update_task(bus, "codex:thread-new", tid, "done", "ok", deliver=outbox)  # the raw address maps to @api
    assert bus.task(tid)["state"] == "done"


def test_n_join_moves_open_rows_to_the_name(bus, outbox, alive):
    open_t = ops.create_task(bus, "user:cli", "codex:thread-api", "open", deliver=outbox)["task"]["id"]
    done_t = ops.create_task(bus, "user:cli", "codex:thread-api", "old", deliver=outbox)["task"]["id"]
    ops.claim_task(bus, "codex:thread-api", done_t)
    ops.update_task(bus, "codex:thread-api", done_t, "done", "x", deliver=outbox)
    r = ops.join(bus, API, "api", lead="none", deliver=outbox)
    assert r["readdressed"]["tasks"] == 1 and r["readdressed"]["messages"] >= 1
    assert bus.task(open_t)["assignee"] == "@api"
    assert bus.task(done_t)["owner"] == "codex:thread-api"  # history keeps the old address
    assert [m["task_id"] for m in bus.inbox("@api")] == [open_t]


def test_n_raw_addresses_of_a_node_are_stored_as_the_name(bus, outbox, alive):
    ops.join(bus, API, "api", lead="none", deliver=outbox)
    t = ops.create_task(bus, "user:cli", "codex:thread-api", "x", deliver=outbox)["task"]
    assert t["assignee"] == "@api"
    m = ops.send_message(bus, "codex:thread-api", "@api", "hi", deliver=outbox)
    assert bus.message(m["id"])["sender"] == "@api"
    with pytest.raises(BusError, match="no node @ghost"):
        ops.create_task(bus, "user:cli", "@ghost", "x", deliver=outbox)


def test_n_seen_at_is_the_last_call(bus, outbox, alive, clock):
    ops.join(bus, API, "api", lead="none", deliver=outbox)
    t0 = bus.node("api")["seen_at"]
    clock.advance(30)
    ops.inbox(bus, "@api")
    assert bus.node("api")["seen_at"] == t0  # at most once a minute
    clock.advance(31)
    ops.inbox(bus, "codex:thread-api")
    assert bus.node("api")["seen_at"] == t0 + 61


def test_n_worker_becomes_lead_and_old_lead_is_told(bus, outbox, alive):
    ops.lead(bus, LEAD, "boss", deliver=outbox)
    ops.join(bus, API, "api", deliver=outbox)
    r = ops.lead(bus, API, deliver=outbox)
    assert r["node"]["role"] == "orchestrator" and r["node"]["lead"] is None
    assert any("worker @api left your group and now leads its own" in b for b in bodies(outbox, "@boss"))


def test_n_lead_becomes_worker_and_its_workers_are_unassigned(bus, outbox, alive):
    ops.lead(bus, LEAD, "boss", deliver=outbox)
    ops.lead(bus, ident("claude", "sid-2"), "boss2", deliver=outbox)
    ops.join(bus, API, "api", lead="boss", deliver=outbox)
    ops.join(bus, LEAD, lead="boss2", deliver=outbox)
    assert bus.node("boss")["role"] == "worker" and bus.node("api")["lead"] is None
    assert any("became a worker" in b for b in bodies(outbox, "@api"))
    assert any("worker @boss" in b and "joined" in b for b in bodies(outbox, "@boss2"))


# --- delivery by the native id ---

def test_n_codex_node_is_sent_by_thread_id(bus, alive, monkeypatch):
    sent = []
    monkeypatch.setattr(ad_codex, "send_codex", lambda thread, text, sender: sent.append((thread, text)) or "ok")
    ops.join(bus, API, "api", lead="none")
    m = ops.send_message(bus, "user:cli", "@api", "hello")
    assert m["state"] == "delivered" and sent[0][0] == "thread-api"
    assert "Your address is @api" in sent[0][1]  # pointer mode names the node


@pytest.fixture
def registry(tmp_path, monkeypatch):
    """A fake Claude registry: one live entry (this test process)."""
    d = tmp_path / "claude"
    (d / "sessions").mkdir(parents=True)
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(d))

    def write(name, sid, pid=os.getpid()):
        (d / "sessions" / f"{pid}.json").write_text(json.dumps(
            {"pid": pid, "sessionId": sid, "name": name, "messagingSocketPath": "/tmp/x.sock", "status": "idle",
             "cwd": "/work/repo"}), encoding="utf-8")
    return write


def test_n_claude_node_is_sent_by_session_id_after_rename(bus, registry, monkeypatch):
    posted = []
    monkeypatch.setattr(ad_claude, "post_entry", lambda e, text, sender, what: posted.append(e["name"]) or "ok")
    registry("first-name", "sid-lead")
    ops.lead(bus, ad_claude.shell_identity(bus, os.getpid()), "boss")
    registry("renamed", "sid-lead")  # /rename: same sessionId
    # Another live session whose /rename name equals sid-lead: send_native must still select by sessionId, not name.
    registry("sid-lead", "sid-impostor", pid=os.getppid())
    assert ops.send_message(bus, "user:cli", "@boss", "hi")["state"] == "delivered" and posted == ["renamed"]
    assert ops.canonical(bus, "claude:renamed") == "@boss"
    assert delivery.node_state(bus, bus.node("boss")) == "idle"


def test_n_node_liveness_for_the_sweep(bus, registry):
    registry("s", "sid-lead")
    ops.lead(bus, ident("claude", "sid-lead"), "boss")
    ops.join(bus, API, "api", lead="none")
    assert delivery.liveness(bus, "@boss") is True and delivery.liveness(bus, "@api") is None
    registry("s", "sid-other")
    assert delivery.liveness(bus, "@boss") is False and delivery.node_state(bus, bus.node("boss")) is None
    assert delivery.node_state(bus, bus.node("api")) == "?"
    assert delivery.liveness(bus, "@ghost") is False  # removed: its tasks are orphaned at lease end


# --- shell identity ---

def test_n_nearest_agent_process_decides(registry, monkeypatch):
    registry("s", "sid", pid=os.getpid())
    me = os.getpid()
    assert adapters.shell_session([(5, "zsh"), (6, "codex"), (me, "claude")]) == ("codex", 6)
    assert adapters.shell_session([(5, "zsh"), (me, "node"), (6, "codex")]) == ("claude", me)
    assert adapters.shell_session([(5, "bash"), (7, "/usr/local/bin/agy")]) == ("agy", 7)
    with pytest.raises(BusError, match="no agent session"):
        adapters.shell_session([(5, "zsh"), (8, "launchd")])


def test_n_codex_identity_from_the_thread_variable(bus):
    with pytest.raises(BusError, match="CODEX_THREAD_ID"):
        ad_codex.shell_identity(bus, 1, env={})
    with pytest.raises(BusError, match="CODEX_THREAD_ID"):
        ad_codex.shell_identity(bus, 1, env={"CODEX_THREAD_ID": "-bad"})
    r = ad_codex.shell_identity(bus, 1, env={"CODEX_THREAD_ID": "019b-abc"})
    assert (r["kind"], r["native_id"], r["raw"]) == ("codex", "019b-abc", ["codex:019b-abc"])


def test_n_agy_subagent_is_refused(bus, monkeypatch):
    env = {"ANTIGRAVITY_CONVERSATION_ID": "sub1", "ANTIGRAVITY_ROOT_CONVERSATION_ID": "root1"}
    with pytest.raises(BusError, match="subagent"):
        ad_agy.shell_identity(bus, 1, env=env)
    monkeypatch.setattr(ad_agy, "agy_capture", lambda root, env: {"conversation": "sub1", "address": "agy:sub1"})
    assert ad_agy.shell_identity(bus, 1, env=env, allow_subagent=True)["native_id"] == "sub1"
    same = {"ANTIGRAVITY_CONVERSATION_ID": "root1", "ANTIGRAVITY_ROOT_CONVERSATION_ID": "root1"}
    monkeypatch.setattr(ad_agy, "agy_capture", lambda root, env: {"conversation": "root1", "address": "agy:root1"})
    assert ad_agy.shell_identity(bus, 1, env=same)["native_id"] == "root1"


# --- MCP server, hooks, sweep ---

def test_n_codex_passes_its_name_as_me(bus, alive):
    ops.join(bus, API, "api", lead="none")
    ops.lead(bus, LEAD, "boss")
    srv = Server(bus=bus, agent="codex")
    assert srv.call("bus_whoami", {"me": "@api"})["node"]["name"] == "api"
    with pytest.raises(BusError, match="not a codex node"):
        srv.call("bus_whoami", {"me": "@boss"})
    assert srv.call("bus_whoami", {"me": "codex:thread-api"})["address"] == "codex:thread-api"
    t = srv.call("task_create", {"me": "codex:thread-api", "to": "@boss", "title": "t"})["task"]
    assert t["creator"] == "@api"  # stored as the node


def test_n_claude_mcp_server_maps_its_session_to_the_node(bus, registry, alive):
    registry("first", "sid-lead")
    ops.lead(bus, ident("claude", "sid-lead"), "boss")
    srv = Server(bus=bus, agent="codex")  # no detection at start; set the Claude fields by hand
    srv.agent, srv.claude_pid, srv.detected = "claude", os.getpid(), "claude:first"
    assert srv.call("bus_whoami", {})["address"] == "@boss"


def test_n_hook_finds_the_tasks_of_the_node(bus, outbox, alive, monkeypatch):
    ops.lead(bus, LEAD, "boss")
    ops.lead(bus, ident("claude", "sid-w"), "wk")
    ops.join(bus, ident("claude", "sid-w"), lead="boss")
    tid = ops.create_task(bus, "@boss", "@wk", "x", deliver=outbox)["task"]["id"]
    ops.claim_task(bus, "@wk", tid)
    out = hooks.pretool(bus, {"tool_name": "AskUserQuestion", "session_id": "sid-w"}, "claude:old-name")
    assert out and f"task {tid}" in out["hookSpecificOutput"]["permissionDecisionReason"]


def test_n_agy_token_kept_while_its_node_owns_a_task(bus, outbox, alive):
    ops.join(bus, DOCS, "docs", lead="none")
    tid = ops.create_task(bus, "user:cli", "@docs", "x", deliver=outbox)["task"]["id"]
    ops.claim_task(bus, "@docs", tid)
    (bus.root / "agy").mkdir(exist_ok=True)
    (bus.root / "agy" / "conv-docs.env").write_text("PID=999999999\n", encoding="utf-8")  # its agy ended
    acts = sweep(bus, liveness=lambda a: True, deliver=outbox)
    assert ("delete_token", "conv-docs.env") not in acts


def test_n_status_counts_nodes(bus, alive):
    ops.lead(bus, LEAD, "boss")
    ops.join(bus, API, "api")
    assert bus.status()["nodes"] == {"orchestrator": 1, "worker": 1}


# --- CLI ---

@pytest.fixture
def cli_as(monkeypatch):
    who = {}
    monkeypatch.setattr(cli, "shell_identity", lambda b, allow_subagent=False, **_kw: who["id"])
    return who


def test_n_cli_lead_join_ls_show(bus, outbox, alive, cli_as, capsys):
    cli_as["id"] = LEAD
    assert cli.run(["lead", "boss"], bus=bus, deliver=outbox) == 0
    assert "@boss: orchestrator" in capsys.readouterr().out
    cli_as["id"] = API
    assert cli.run(["join", "api", "--label", "tester"], bus=bus, deliver=outbox) == 0
    text = capsys.readouterr().out
    assert "@api: worker" in text and "lead @boss" in text and "notice to @boss: delivered" in text
    assert cli.run(["ls"], bus=bus) == 0
    tree = capsys.readouterr().out
    assert "@boss" in tree and "└─ @api" in tree and "[tester]" in tree
    assert cli.run(["show", "api"], bus=bus) == 0
    assert json.loads(capsys.readouterr().out)["lead"] == "boss"
    assert cli.run(["whoami"], bus=bus) == 0
    assert json.loads(capsys.readouterr().out)["address"] == "@api"


def test_n_cli_join_lists_choices_with_exit_3(bus, outbox, alive, cli_as, capsys):
    cli_as["id"] = LEAD
    cli.run(["lead", "boss"], bus=bus, deliver=outbox)
    cli_as["id"] = ident("claude", "sid-2")
    cli.run(["lead", "boss2"], bus=bus, deliver=outbox)
    capsys.readouterr()
    cli_as["id"] = API
    assert cli.run(["join", "api"], bus=bus, deliver=outbox) == cli.NEED_LEAD == 3
    o = capsys.readouterr()
    assert o.out.split() == ["@boss", "@boss2"] and "several orchestrators" in o.err


def test_n_cli_ls_unassigned_and_empty(bus, alive, cli_as, capsys):
    assert cli.run(["ls"], bus=bus) == 0
    assert "no nodes" in capsys.readouterr().out
    cli_as["id"] = API
    cli.run(["join", "api", "--lead", "none"], bus=bus)
    capsys.readouterr()
    cli.run(["ls"], bus=bus)
    assert "unassigned:" in capsys.readouterr().out

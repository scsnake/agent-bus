"""`bus complete`: session suggestions for $name and $device/name (DESIGN.md 15.1)."""
import io
import json

import pytest

from agent_bus import cli, complete, hooks, ops
from agent_bus.adapters import agy as ad_agy
from agent_bus.store import Bus, Settings

from test_nodes import alive, ident  # noqa: F401  (alive is a fixture)


@pytest.fixture
def xbus(tmp_path, clock, alive):  # noqa: F811
    """The laptop with two local nodes, and the server's three sessions."""
    b = Bus(root=tmp_path / "bus", settings=Settings(device_id="laptop", cross_device=True), now=clock)
    ops.lead(b, ident("claude", "s1", cwd="/w/api"), "api-lead", deliver=lambda *a: None)
    ops.join(b, ident("codex", "t1", cwd="/w/phd"), "phd-notes", lead="none", deliver=lambda *a: None)
    b.upsert_remote_presence("server", [
        {"address": "@phd-lead", "kind": "agy", "role": "orchestrator", "cwd": "/d/phd", "state": "busy"},
        {"address": "@phd-opus-1", "kind": "claude", "role": "worker", "cwd": "/d/phd", "state": "idle"},
        {"address": "@old-phd", "kind": "agy", "role": "worker", "cwd": None, "state": "no token"},
    ])
    yield b
    b.close()


def addrs(bus, token, **kw):
    return [r["address"] for r in complete.complete(bus, token, **kw)]


def test_cp_device_and_name_prefix(xbus):
    want = ["server/@phd-lead", "server/@phd-opus-1", "server/@old-phd"]
    assert addrs(xbus, "$server/phd-") == want[:2]
    assert addrs(xbus, "$server/@phd-") == want[:2]
    assert addrs(xbus, "server/phd-") == want[:2]
    assert addrs(xbus, "$server/") == want
    assert addrs(xbus, "$serv/phd-") == []  # a device part is exact


def test_cp_short_name_searches_every_device_and_name_parts(xbus):
    assert addrs(xbus, "$phd") == ["laptop/@phd-notes", "server/@phd-lead", "server/@phd-opus-1", "server/@old-phd"]
    assert addrs(xbus, "$opus") == ["server/@phd-opus-1"]
    assert addrs(xbus, "$hd-") == []  # not inside a word
    assert addrs(xbus, "$serv") == ["server/@phd-lead", "server/@phd-opus-1", "server/@old-phd"]


@pytest.mark.parametrize("token", ["$HOME", "$PATH/x", "$phd lead", "$a/b/c", "$phd;x", "$(id)"])
def test_cp_other_dollar_words_match_nothing(xbus, token):
    assert addrs(xbus, token) == []


def test_cp_order_by_state_then_match(xbus, alive):  # noqa: F811
    alive["phd-notes"] = None
    assert addrs(xbus, "$phd") == ["server/@phd-lead", "server/@phd-opus-1", "laptop/@phd-notes", "server/@old-phd"]
    alive["phd-notes"] = False
    rows = complete.complete(xbus, "$phd")
    assert (rows[-1]["address"], rows[-1]["state"]) == ("laptop/@phd-notes", "gone")
    assert ad_agy.NO_TOKEN in complete.STATE_RANK


def test_cp_expired_presence_and_limit(xbus, clock):
    assert len(addrs(xbus, "$", limit=2)) == 2 and addrs(xbus, "$", limit=0) == []
    clock.advance(xbus.settings.presence_ttl + 1)
    assert addrs(xbus, "$") == ["laptop/@api-lead", "laptop/@phd-notes"]


def test_cp_one_device_gives_the_short_address(bus, alive):  # noqa: F811
    ops.lead(bus, ident("claude", "s1"), "api-lead", deliver=lambda *a: None)
    assert addrs(bus, "$api") == ["@api-lead"]
    assert addrs(bus, "$local/api") == []


def test_cp_every_suggestion_is_an_address_that_send_accepts(xbus):
    for a in addrs(xbus, "$"):
        assert ops.send_message(xbus, "user:cli", a, "hi", deliver=lambda *x: None)["state"] in ("delivered", "queued")


def test_cp_cli_reads_only(xbus, capsys, monkeypatch):
    monkeypatch.setattr(cli, "maybe_sweep", lambda *a, **k: pytest.fail("sweep ran"))
    monkeypatch.setattr(cli, "auto_sender", lambda *a, **k: pytest.fail("identity lookup ran"))
    before = xbus.db.total_changes
    assert cli.run(["complete", "$server/phd-"], bus=xbus) == 0
    assert capsys.readouterr().out.split() == ["server/@phd-lead", "server/@phd-opus-1"]
    assert cli.run(["complete", "$opus", "--json"], bus=xbus) == 0
    row, = json.loads(capsys.readouterr().out)
    assert row["description"] == "claude · worker · idle · /d/phd"
    assert xbus.db.total_changes == before


# --- the prompt hook (Codex, Claude Code) and agy-pre ---

@pytest.mark.parametrize("text,want", [
    ("ask $server/phd-lead.", ["server/phd-lead"]), ("$server/@phd-lead, $server/@phd-lead", ["server/@phd-lead"]),
    ("$server/phd- please", ["server/phd-"]), ("cd $server/phd.txt", []), ("$server/a/b", []), ("x$server/a", []),
    ("$HOME/scripts $skill", []), (None, []), ("$a/1 $a/2 $a/3 $a/4 $a/5 $a/6", [f"a/{i}" for i in range(1, 6)])])
def test_cp_mentions(text, want):
    assert complete.mentions(text) == want


def hook(kind, data, bus=None):
    out = io.StringIO()
    assert hooks.run(kind, io.StringIO(json.dumps(data)), out, bus=bus) == 0
    return out.getvalue()


def test_cp_prompt_hook_explains(xbus):
    def ctx(prompt):
        o = hook("prompt", {"hook_event_name": "UserPromptSubmit", "prompt": prompt}, xbus)
        return json.loads(o)["hookSpecificOutput"]["additionalContext"] if o else None
    assert ctx("tell $server/phd-lead to stop") == \
        "[agent-bus] $server/phd-lead is the bus session server/@phd-lead (agy, busy)."
    assert "server/@phd-lead, server/@phd-opus-1. Ask the user" in ctx("tell $server/phd- to stop")
    assert "server/@phd-opus-1 (claude" in ctx("$server/phd-o")  # only one can be meant
    assert "no bus session" in ctx("$server/nobody")
    assert ctx("$build/out and $HOME") is None and ctx("hello") is None


def test_cp_agy_pre_explains_in_the_first_call_only(xbus):
    d = {"conversationId": "plain-conv", "invocationNum": 0, "lastUserInput": "ask $server/phd-lead"}
    step, = json.loads(hook("agy-pre", d, xbus))["injectSteps"]
    assert "server/@phd-lead" in step["systemMessage"]["systemMessage"]
    assert json.loads(hook("agy-pre", {**d, "invocationNum": 1}, xbus)) == {}
    assert json.loads(hook("agy-pre", {**d, "lastUserInput": "hi"}, xbus)) == {}


def test_cp_agy_pre_keeps_the_messages_when_the_explanation_fails(xbus, monkeypatch):
    conv = "0f0e0d0c-1111-2222-3333-444455556666"
    ops.send_message(xbus, "@api-lead", f"agy:{conv}", "hello agy", deliver=lambda *a: None, wake=False)
    monkeypatch.setattr(complete, "explain", lambda *a: 1 / 0)
    out = json.loads(hook("agy-pre", {"conversationId": conv, "invocationNum": 0, "lastUserInput": "$server/a"}, xbus))
    assert "hello agy" in out["injectSteps"][0]["systemMessage"]["systemMessage"]


def test_cp_hook_opens_no_bus_without_a_mention(tmp_path, monkeypatch):
    monkeypatch.setattr(hooks, "Bus", lambda *a: 1 / 0)
    monkeypatch.setattr(hooks, "bus_dir", lambda: tmp_path)
    assert hook("prompt", {"prompt": "echo $HOME"}) == "" and hook("prompt", {"prompt": "$server/a"}) == ""


def test_cp_a_key_press_makes_no_bus(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("AGENT_BUS_DIR", str(tmp_path / "none"))
    assert cli.run(["complete", "$x", "--json"]) == 0 and json.loads(capsys.readouterr().out) == []
    assert cli.run(["complete", "$x"]) == 0 and capsys.readouterr().out == ""
    assert not (tmp_path / "none").exists()

"""`bus complete`: session suggestions for $name and $device/name (DESIGN.md 15.1)."""
import json

import pytest

from agent_bus import cli, complete, ops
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

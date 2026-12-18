"""Custom team display names (`nodes.team_name`, `bus team`, `bus_node(action='team')`)."""
import json
import sqlite3

import pytest

from agent_bus import cli, ops
from agent_bus.mcp_server import Server
from agent_bus.store import MAX_TEAM_NAME_CHARS, Bus, BusError

U1 = "11111111-1111-4111-8111-111111111111"
U2 = "22222222-2222-4222-8222-222222222222"
U3 = "33333333-3333-4333-8333-333333333333"
U4 = "44444444-4444-4444-8444-444444444444"


def test_tm1_migration_and_default_is_none(tmp_path, clock, capsys, outbox):
    b0 = Bus(root=tmp_path, now=clock)
    b0.close()
    con = sqlite3.connect(tmp_path / "bus.db")
    con.execute("ALTER TABLE nodes DROP COLUMN team_name")
    con.commit()
    con.close()

    b = Bus(root=tmp_path, now=clock)
    try:
        assert "team_name" in b._columns("nodes")
        b.add_node("boss", "claude", U1, "orchestrator", None, cwd="/proj")
        assert b.node("boss")["team_name"] is None
        capsys.readouterr()
        assert cli.run(["ls"], bus=b, deliver=outbox) == 0
        assert "team:" not in capsys.readouterr().out
    finally:
        b.close()


def test_tm2_set_clear_cli_mcp_and_ls_header(bus, outbox, capsys):
    bus.add_node("boss", "claude", U1, "orchestrator", None, cwd="/proj")
    bus.add_node("w1", "codex", U2, "worker", "boss", cwd="/proj")

    # User (e.g. agent-hover) names the team via CLI.
    capsys.readouterr()
    assert cli.run(["--as", "user:hover", "team", "boss", "PhD Gabor DDPM"], bus=bus, deliver=outbox) == 0
    r = json.loads(capsys.readouterr().out)
    assert r["lead"] == "@boss" and r["team_name"] == "PhD Gabor DDPM" and r["display"] == "PhD Gabor DDPM"
    assert bus.node("boss")["team_name"] == "PhD Gabor DDPM"

    # `bus ls` shows the custom team header when set.
    assert cli.run(["ls"], bus=bus, deliver=outbox) == 0
    ls_out = capsys.readouterr().out
    assert "team: PhD Gabor DDPM" in ls_out

    # A worker in the same team can rename its own team without naming the lead.
    assert cli.run(["--as", "@w1", "team", "Gabor v2"], bus=bus, deliver=outbox) == 0
    assert bus.node("boss")["team_name"] == "Gabor v2"

    # MCP `bus_node(action='team', value='')` clears it back to default (None).
    srv = Server(bus=bus, agent="codex", deliver=outbox)
    cleared = srv.call("bus_node", {"me": "@w1", "action": "team", "value": ""})
    assert cleared["team_name"] is None and cleared["display"] == "@boss"
    assert bus.node("boss")["team_name"] is None

    # Set via MCP, then clear via CLI `--clear`.
    srv.call("bus_node", {"me": "@w1", "action": "team", "value": "Night Run"})
    assert bus.node("boss")["team_name"] == "Night Run"
    capsys.readouterr()
    assert cli.run(["--as", "user:hover", "team", "boss", "--clear"], bus=bus, deliver=outbox) == 0
    assert bus.node("boss")["team_name"] is None


def test_tm3_validation_and_permissions(bus, outbox):
    bus.add_node("boss1", "claude", U1, "orchestrator", None, cwd="/p1")
    bus.add_node("w1", "codex", U2, "worker", "boss1", cwd="/p1")
    bus.add_node("boss2", "claude", U3, "orchestrator", None, cwd="/p2")
    bus.add_node("w2", "codex", U4, "worker", "boss2", cwd="/p2")

    # Too long or control characters rejected.
    with pytest.raises(BusError, match="too long"):
        ops.set_team_name(bus, "user:cli", "boss1", "x" * (MAX_TEAM_NAME_CHARS + 1))
    with pytest.raises(BusError, match="control characters"):
        ops.set_team_name(bus, "user:cli", "boss1", "bad\nname")

    # Cannot name a worker node.
    with pytest.raises(BusError, match="not an orchestrator"):
        ops.set_team_name(bus, "user:cli", "w1", "Alpha")

    # Worker or lead of another team is refused.
    with pytest.raises(BusError, match="may not name"):
        ops.set_team_name(bus, "@w2", "boss1", "Hijack")
    with pytest.raises(BusError, match="may not name"):
        ops.set_team_name(bus, "@boss2", "boss1", "Hijack")

    # Terminal caller must pass the orchestrator name.
    with pytest.raises(BusError, match="give an orchestrator name"):
        ops.set_team_name(bus, "user:cli", None, "NoLead")


def test_tm4_demoting_orchestrator_clears_team_name(bus, outbox):
    bus.add_node("boss", "claude", U1, "orchestrator", None, cwd="/proj")
    ops.set_team_name(bus, "user:cli", "boss", "Core Team")
    assert bus.node("boss")["team_name"] == "Core Team"

    ops.set_role(bus, "user:cli", "boss", "worker", lead="none", deliver=outbox)
    assert bus.node("boss")["role"] == "worker"
    assert bus.node("boss")["team_name"] is None

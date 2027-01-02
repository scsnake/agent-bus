"""Tests for owner cross-device session search, unjoined presence, --bus auto-join, agy rename, and wrappers."""
import http.server
import io
import json
import os
import stat
import subprocess
import threading
from pathlib import Path

import pytest

from agent_bus import cli, hooks, mcp_server, ops, policy, sync
from agent_bus.adapters import agy as agy_ad
from agent_bus.adapters import claude as claude_ad
from agent_bus.hub.board import HubStore
from agent_bus.hub.remote_mcp import HubRemoteMcp
from agent_bus.relay.fake import FakeHub
from agent_bus.store import Bus, BusError, Settings


def _make_bus(tmp_path: Path, device_id: str = "laptop", cross: bool = True,
              publish_unjoined: bool = False, extra_cfg: dict | None = None) -> Bus:
    root = tmp_path / device_id
    root.mkdir(parents=True, exist_ok=True)
    cfg = {
        "settings": {
            "device_id": device_id,
            "cross_device": cross,
            "publish_unjoined": publish_unjoined,
        }
    }
    if extra_cfg:
        cfg.update(extra_cfg)
    (root / "config.json").write_text(json.dumps(cfg), encoding="utf-8")
    return Bus(root=root, settings=Settings.load(root))


def test_publish_unjoined_opt_in_and_exclude_dirs(tmp_path):
    secret_dir = (tmp_path / "patients").resolve()
    work_dir = (tmp_path / "repo-a").resolve()
    secret_dir.mkdir()
    work_dir.mkdir()

    # Default off: unjoined sessions are NOT published.
    b_off = _make_bus(tmp_path, "dev-off", publish_unjoined=False)
    fhub = FakeHub()
    live = [
        {"kind": "claude", "native_id": "sid-1", "name": "auth-work", "cwd": str(work_dir), "has_token": True, "state": "idle"},
        {"kind": "agy", "native_id": "conv-1", "cwd": str(secret_dir), "has_token": False},
    ]
    rec_off = sync.publish_local_presence(b_off, fhub.relay("dev-off"), live_fn=lambda: live)
    assert rec_off["sessions"] == []
    b_off.close()

    # Opt-in on + exclude_dirs: only non-excluded unjoined sessions publish, with joined=False & expose='local'.
    b_on = _make_bus(
        tmp_path, "dev-on", publish_unjoined=True,
        extra_cfg={"presence": {"exclude_dirs": [str(secret_dir)]}},
    )
    # Join one node so it is deduplicated from unjoined list.
    ops.lead(b_on, {"kind": "claude", "native_id": "sid-joined", "cwd": str(work_dir), "raw": []}, name="boss")
    live2 = [
        {"kind": "claude", "native_id": "sid-joined", "name": "boss", "cwd": str(work_dir), "has_token": True, "state": "idle"},
        {"kind": "claude", "native_id": "sid-1", "name": "auth-work", "cwd": str(work_dir), "has_token": True, "state": "idle"},
        {"kind": "claude", "native_id": "sid-unnamed", "name": None, "cwd": str(work_dir), "has_token": True, "state": "busy"},
        {"kind": "agy", "native_id": "conv-secret", "cwd": str(secret_dir / "sub"), "has_token": True},
        {"kind": "agy", "native_id": "conv-notok", "cwd": str(work_dir), "has_token": False},
    ]
    rec = sync.publish_local_presence(
        b_on, fhub.relay("dev-on"), state_fn=lambda n: "idle", live_fn=lambda: live2,
    )
    addrs = {s["address"]: s for s in rec["sessions"]}
    assert "@boss" in addrs and addrs["@boss"]["joined"] is True
    assert "claude:auth-work" in addrs
    assert addrs["claude:auth-work"]["joined"] is False
    assert addrs["claude:auth-work"]["expose"] == "local"
    assert addrs["claude:auth-work"]["wakeable"] is True
    assert "claude:sid-unnamed" in addrs
    assert addrs["claude:sid-unnamed"]["joined"] is False
    assert "agy:conv-notok" in addrs
    assert addrs["agy:conv-notok"]["wakeable"] is False
    assert "agy:conv-secret" not in addrs
    b_on.close()


def test_unjoined_sessions_strictly_owner_only_in_policy_and_remote_mcp(tmp_path):
    hub = HubStore(tmp_path / "hub")
    try:
        hub.auth.add_device("mac", tier="owner")
        hub.auth.add_device("gpu", tier="owner")
        hub.auth.add_device("peer-dev", tier="peer")
        hub.auth.add_device("seg-dev", tier="segmented")
        hub.auth.add_device("bot-dev", tier="bot", allow_targets=["*"])
        hub.auth.add_device("ro-dev", tier="readonly")

        hub.publish_presence("gpu", {
            "device": "gpu",
            "pub_id": "p1",
            "sessions": [
                {"address": "@train", "kind": "claude", "role": "worker", "state": "idle",
                 "cwd": "/work/train", "expose": "all", "joined": True, "wakeable": True},
                {"address": "claude:scratch-chat", "kind": "claude", "role": "", "state": "idle",
                 "cwd": "/work/scratch", "expose": "local", "joined": False, "wakeable": True,
                 "title": "scratch-chat"},
            ],
        })

        # Policy filter hides unjoined sessions from all non-owner tiers.
        raw = hub.list_presence()
        for tier in ("peer", "segmented", "bot", "readonly"):
            filtered = policy.filter_presence_for_viewer(raw, "viewer", tier, allow_targets=["*"])
            seen = [s["address"] for rec in filtered.values() for s in rec.get("sessions", [])]
            assert "claude:scratch-chat" not in seen, f"tier {tier} must not see unjoined sessions"

        # Remote MCP: owner default bus_list stays joined-only; query/include_unjoined returns unjoined.
        rmcp = HubRemoteMcp(hub)
        res_default = rmcp.call_tool("mac", "bus_list", {})
        assert [s["address"] for s in res_default["remote_sessions"]] == ["@train"]

        res_search = rmcp.call_tool("mac", "bus_list", {"query": "scratch"})
        assert [s["full_address"] for s in res_search["remote_sessions"]] == ["gpu/claude:scratch-chat"]
        assert res_search["remote_sessions"][0]["joined"] is False

        # Non-owner Remote MCP cannot see unjoined even with include_unjoined=True or query.
        for dev in ("peer-dev", "seg-dev", "bot-dev", "ro-dev"):
            r = rmcp.call_tool(dev, "bus_list", {"query": "scratch", "include_unjoined": True})
            assert r["remote_sessions"] == []
    finally:
        hub.close()


    # Non-owner own-device shortcut in filter_presence_for_viewer also strips unjoined sessions and titles.
    filtered_own = policy.filter_presence_for_viewer(raw, "gpu", "peer", allow_targets=["*"])
    own_sessions = filtered_own["gpu"]["sessions"]
    assert [s["address"] for s in own_sessions] == ["@train"]
    assert all(s.get("title") is None for s in own_sessions)

    # FolderRelay (non-tier-filtering relay) never publishes unjoined sessions even when publish_unjoined=True.
    from agent_bus.relay.folder import FolderRelay
    sync_folder = tmp_path / "sync_folder"
    sync_folder.mkdir()
    b_folder = _make_bus(tmp_path, "fold", publish_unjoined=True)
    try:
        f_relay = FolderRelay(sync_folder, "fold")
        rec_f = sync.publish_local_presence(
            b_folder, f_relay,
            live_fn=lambda: [{"kind": "claude", "native_id": "sid-f", "name": "secret", "cwd": str(tmp_path), "has_token": True}],
        )
        assert rec_f["sessions"] == []
    finally:
        b_folder.close()

    # exclude_dirs fails closed on unknown cwd AND on malformed config.json.
    ex_dir = (tmp_path / "private").resolve()
    ex_dir.mkdir()
    b_fc = _make_bus(tmp_path, "fc", publish_unjoined=True, extra_cfg={"presence": {"exclude_dirs": [str(ex_dir)]}})
    try:
        fhub_fc = FakeHub()
        rec_unknown = sync.publish_local_presence(
            b_fc, fhub_fc.relay("fc"),
            live_fn=lambda: [{"kind": "agy", "native_id": "conv-nocwd", "cwd": None, "has_token": True}],
        )
        assert rec_unknown["sessions"] == []
        # Corrupt config.json after Settings loaded: must fail closed and publish zero unjoined sessions.
        (tmp_path / "fc" / "config.json").write_text("{broken json", encoding="utf-8")
        rec_bad = sync.publish_local_presence(
            b_fc, fhub_fc.relay("fc"),
            live_fn=lambda: [{"kind": "claude", "native_id": "sid-ok", "name": "ok", "cwd": str(tmp_path), "has_token": True}],
        )
        assert rec_bad["sessions"] == []

        # Non-object JSON (`[]`) or relative cwd also fail closed.
        (tmp_path / "fc" / "config.json").write_text("[]", encoding="utf-8")
        rec_arr = sync.publish_local_presence(
            b_fc, fhub_fc.relay("fc"),
            live_fn=lambda: [{"kind": "claude", "native_id": "sid-ok", "name": "ok", "cwd": str(tmp_path), "has_token": True}],
        )
        assert rec_arr["sessions"] == []
        (tmp_path / "fc" / "config.json").write_text(json.dumps({
            "settings": {"device_id": "fc", "cross_device": True, "publish_unjoined": True},
            "presence": {"exclude_dirs": [str(ex_dir)]},
        }), encoding="utf-8")
        rec_rel = sync.publish_local_presence(
            b_fc, fhub_fc.relay("fc"),
            live_fn=lambda: [{"kind": "claude", "native_id": "sid-rel", "name": "rel", "cwd": ".", "has_token": True}],
        )
        assert rec_rel["sessions"] == []
        # Explicit `"presence": null` fails closed (matches Settings.load).
        (tmp_path / "fc" / "config.json").write_text(json.dumps({
            "settings": {"device_id": "fc", "cross_device": True, "publish_unjoined": True},
            "presence": None,
        }), encoding="utf-8")
        rec_null = sync.publish_local_presence(
            b_fc, fhub_fc.relay("fc"),
            live_fn=lambda: [{"kind": "claude", "native_id": "sid-ok", "name": "ok", "cwd": str(tmp_path), "has_token": True}],
        )
        assert rec_null["sessions"] == []

        # Default single-device install with NO config.json still finds local unjoined sessions in search_sessions.
        b_noconf = Bus(root=tmp_path / "noconf")
        try:
            found_local = ops.search_sessions(
                b_noconf, query="solo", include_unjoined=True,
                live_fn=lambda: [{"kind": "claude", "native_id": "sid-solo", "name": "solo-session",
                                  "cwd": str(tmp_path), "has_token": True}],
            )
            assert [m["address"] for m in found_local] == ["claude:solo-session"]
        finally:
            b_noconf.close()
    finally:
        b_fc.close()


def test_remote_mcp_search_handles_non_string_metadata(tmp_path):
    hub = HubStore(tmp_path / "hub2")
    try:
        hub.auth.add_device("mac", tier="owner")
        hub.publish_presence("mac", {
            "device": "mac",
            "pub_id": "p2",
            "sessions": [
                {"address": "@a", "kind": "claude", "role": "worker", "state": "idle",
                 "cwd": 12345, "team_name": ["bad"], "joined": True},
            ],
        })
        rmcp = HubRemoteMcp(hub)
        res = rmcp.call_tool("mac", "bus_list", {"query": "a"})
        assert len(res["remote_sessions"]) == 1
    finally:
        hub.close()


def test_auto_join_safety_no_codex_steal_launch_token_and_leave_persistence(tmp_path):
    b = _make_bus(tmp_path, "mac", cross=False)
    try:
        # 1) Never steal a live/unknown-liveness Codex node during auto-join.
        ops.join(b, {"kind": "codex", "native_id": "tid-live-1", "cwd": "/w", "raw": []}, name="review", lead="none")
        with pytest.raises(BusError):
            ops.auto_join_from_env(
                b, {"kind": "codex", "native_id": "tid-live-2", "cwd": "/w", "raw": []},
                spec="review:none",
            )
        assert b.node("review")["native_id"] == "tid-live-1"

        # 2) Launch token scopes to matching kind and single claim (prevents nested child agent inheritance).
        res_p = ops.auto_join_from_env(
            b, {"kind": "claude", "native_id": "sid-p1", "cwd": "/w", "raw": []},
            spec="lead:boss", token="claude:launch-99",
        )
        assert res_p is not None and res_p["address"] == "@boss"
        # Nested agy child with same token is ignored.
        assert ops.auto_join_from_env(
            b, {"kind": "agy", "native_id": "conv-child", "cwd": "/w", "raw": []},
            spec="lead:boss", token="claude:launch-99",
        ) is None
        # Nested second claude child with same token is ignored.
        assert ops.auto_join_from_env(
            b, {"kind": "claude", "native_id": "sid-p2", "cwd": "/w", "raw": []},
            spec="lead:boss2", token="claude:launch-99",
        ) is None

        # 3) Already-joined session marks auto_joined so a later `bus leave` is never undone.
        ident_m = {"kind": "claude", "native_id": "sid-manual", "cwd": "/w", "raw": []}
        ops.join(b, ident_m, name="manual", lead="none")
        assert ops.auto_join_from_env(b, ident_m, spec="manual:none") is None
        ops.remove(b, "@manual", None)
        assert b.node("manual") is None
        # 4) Early hook check consumes fresh launch token on already-handled session.
        assert ops.auto_join_already_handled(b, "claude", "sid-manual", token="claude:fresh-tok-7") is True
        assert b.meta_get("auto_join_token:claude:fresh-tok-7") is not None
    finally:
        b.close()


def test_hooks_auto_join_safety_guards(tmp_path, monkeypatch):
    b = _make_bus(tmp_path, "mac", cross=False)
    try:
        # Subagent agy-pre is skipped.
        monkeypatch.setenv(ops.AUTO_JOIN_ENV, "sub1:none")
        monkeypatch.delenv(ops.AUTO_JOIN_TOKEN_ENV, raising=False)
        out_sub = io.StringIO()
        hooks.run("agy-pre", io.StringIO(json.dumps({
            "conversationId": "conv-child", "rootConversationId": "conv-root", "invocationNum": 0,
        })), out_sub, bus=b)
        assert b.node("sub1") is None

        # Unknown Claude session_id (with .claude transcript_path) must NOT register as Codex.
        monkeypatch.setenv(ops.AUTO_JOIN_ENV, "c1:none")
        monkeypatch.delenv("CODEX_THREAD_ID", raising=False)
        monkeypatch.setattr(claude_ad, "entry_by_session", lambda sid: None)
        out_c = io.StringIO()
        hooks.run("prompt", io.StringIO(json.dumps({
            "session_id": "11111111-2222-3333-4444-555555555555",
            "transcript_path": "/Users/me/.claude/projects/x/sess.jsonl",
            "prompt": "hello",
        })), out_c, bus=b)
        assert b.node("c1") is None

        # Auto-join error in prompt hook must not suppress $device/name mention expansion.
        b2 = _make_bus(tmp_path, "mac2", cross=True)
        try:
            b2.upsert_remote_presence("gpu", [{"address": "@worker", "kind": "claude", "role": "worker", "state": "idle"}])
            monkeypatch.setenv(ops.AUTO_JOIN_ENV, "bad name!!!")
            out_m = io.StringIO()
            hooks.run("prompt", io.StringIO(json.dumps({"prompt": "ask $gpu/worker"})), out_m, bus=b2)
            ctx = json.loads(out_m.getvalue())["hookSpecificOutput"]["additionalContext"]
            assert "gpu/@worker" in ctx
            assert "Auto-join" in ctx
        finally:
            b2.close()
        # Rollout transcript thread ID beats inherited CODEX_THREAD_ID env var in nested Codex launches.
        monkeypatch.setenv(ops.AUTO_JOIN_ENV, "nested:none")
        monkeypatch.setenv(ops.AUTO_JOIN_TOKEN_ENV, "codex:child-tok-1")
        monkeypatch.setenv("CODEX_THREAD_ID", "00000000-0000-0000-0000-000000000001")
        child_tid = "00000000-0000-0000-0000-000000000002"
        out_cdx = io.StringIO()
        hooks.run("prompt", io.StringIO(json.dumps({
            "transcript_path": f"/Users/me/.codex/sessions/2027/01/01/rollout-2027-{child_tid}.jsonl",
            "prompt": "hi",
        })), out_cdx, bus=b)
        assert b.node("nested") is not None and b.node("nested")["native_id"] == child_tid

        # Codex subagent event (`agent_id` set) must NOT auto-join or claim the launch token.
        monkeypatch.setenv(ops.AUTO_JOIN_ENV, "subagent-cdx:none")
        monkeypatch.setenv(ops.AUTO_JOIN_TOKEN_ENV, "codex:sub-tok-1")
        out_sub_cdx = io.StringIO()
        hooks.run("prompt", io.StringIO(json.dumps({
            "session_id": "00000000-0000-0000-0000-000000000003",
            "agent_id": "sub-1",
            "prompt": "subtask",
        })), out_sub_cdx, bus=b)
        assert b.node("subagent-cdx") is None
        assert b.meta_get("auto_join_token:codex:sub-tok-1") is None

        # Codex `session-start` hook auto-joins immediately on launch with zero prompts.
        start_tid = "00000000-0000-0000-0000-000000000004"
        monkeypatch.setenv(ops.AUTO_JOIN_ENV, "idle-cdx:none")
        monkeypatch.setenv(ops.AUTO_JOIN_TOKEN_ENV, "codex:start-tok-1")
        out_ss = io.StringIO()
        hooks.run("session-start", io.StringIO(json.dumps({
            "hook_event_name": "SessionStart",
            "session_id": start_tid,
            "transcript_path": f"/Users/me/.codex/sessions/2027/01/01/rollout-2027-{start_tid}.jsonl",
            "cwd": "/work/codex",
        })), out_ss, bus=b)
        assert b.node("idle-cdx") is not None and b.node("idle-cdx")["native_id"] == start_tid
        assert b.node("idle-cdx")["cwd"] == "/work/codex"
    finally:
        b.close()


def test_local_mcp_bus_list_filters_and_backwards_compat(tmp_path):
    fhub = FakeHub()
    b_gpu = _make_bus(tmp_path, "gpu", publish_unjoined=True)
    b_mac = _make_bus(tmp_path, "mac", publish_unjoined=True)
    try:
        ops.lead(b_gpu, {"kind": "claude", "native_id": "sid-g1", "cwd": "/srv/vision", "raw": []}, name="vision-lead")
        sync.publish_local_presence(
            b_gpu, fhub.relay("gpu"), state_fn=lambda n: "idle",
            live_fn=lambda: [
                {"kind": "claude", "native_id": "sid-g1", "name": "vision-lead", "cwd": "/srv/vision", "has_token": True},
                {"kind": "agy", "native_id": "conv-exp9", "cwd": "/srv/exp9", "has_token": True},
            ],
        )
        sync.sync_remote_presence(b_mac, fhub.relay("mac"), allow_devices={"gpu"})
        ops.lead(b_mac, {"kind": "claude", "native_id": "sid-m1", "cwd": "/Users/me/notes", "raw": []}, name="mac-lead")

        srv = mcp_server.Server(bus=b_mac, agent="claude", timer=False)
        try:
            # No args -> original compact shape, joined remote_sessions only.
            plain = srv.call("bus_list", {})
            assert "nodes" in plain and "remote_sessions" in plain
            assert [r["address"] for r in plain["remote_sessions"]] == ["@vision-lead"]

            # Query arg -> searches joined + unjoined across devices.
            found = srv.call("bus_list", {"query": "exp9"})
            assert found["count"] == 1
            assert found["matches"][0]["full_address"] == "gpu/agy:conv-exp9"
            assert found["matches"][0]["joined"] is False

            # Explicit include_unjoined=False excludes unjoined even with query.
            none_joined = srv.call("bus_list", {"query": "exp9", "include_unjoined": False})
            assert none_joined["count"] == 0

            # Device + kind filter.
            by_dev = srv.call("bus_list", {"device": "gpu", "kind": "claude", "include_unjoined": True})
            assert [m["full_address"] for m in by_dev["matches"]] == ["gpu/@vision-lead"]
        finally:
            srv.close()
    finally:
        b_gpu.close()
        b_mac.close()


def test_cli_find_and_ls_all(tmp_path, capsys):
    fhub = FakeHub()
    b_gpu = _make_bus(tmp_path, "gpu", publish_unjoined=True)
    b_mac = _make_bus(tmp_path, "mac", publish_unjoined=False)
    try:
        sync.publish_local_presence(
            b_gpu, fhub.relay("gpu"), state_fn=lambda n: "idle",
            live_fn=lambda: [
                {"kind": "claude", "native_id": "sid-z", "name": "gpu-debugger", "cwd": "/srv/dbg", "has_token": True},
            ],
        )
        sync.sync_remote_presence(b_mac, fhub.relay("mac"), allow_devices={"gpu"})

        rc = cli.run(["find", "debugger", "--json"], bus=b_mac)
        assert rc == 0
        payload = json.loads(capsys.readouterr().out)
        assert payload["count"] == 1
        assert payload["matches"][0]["full_address"] == "gpu/claude:gpu-debugger"

        rc2 = cli.run(["ls", "--all", "--json"], bus=b_mac)
        assert rc2 == 0
        payload2 = json.loads(capsys.readouterr().out)
        assert any(r["address"] == "claude:gpu-debugger" for r in payload2["remote_sessions"])
    finally:
        b_mac.close()
        b_gpu.close()


def test_claude_entry_falls_back_to_session_id(monkeypatch):
    entries = [{"sessionId": "11111111-2222-3333-4444-555555555555", "name": None, "messagingSocketPath": "/tmp/s.sock"}]
    monkeypatch.setattr(claude_ad, "find_entries", lambda pred: [e for e in entries if pred(e)])
    hit = claude_ad.claude_entry("11111111-2222-3333-4444-555555555555")
    assert hit is not None and hit["sessionId"] == "11111111-2222-3333-4444-555555555555"


def test_agy_identity_uses_nearest_ancestor_only(tmp_path, monkeypatch):
    from agent_bus import oslayer
    b = _make_bus(tmp_path, "mac", cross=False)
    try:
        # Child agy (pid 200) inside outer grandparent agy (pid 100): must NOT inherit grandparent's conv!
        monkeypatch.setattr(oslayer, "parent_chain", lambda *a, **k: [(300, "python"), (200, "agy"), (150, "zsh"), (100, "agy"), (1, "launchd")])
        monkeypatch.setattr(agy_ad, "_daemon_identity_hits", lambda pids: [("conv-grandparent", {})] if "100" in pids else [])
        assert agy_ad.identity(b) is None
    finally:
        b.close()


def test_codex_mcp_auto_join_and_bus_whoami_from_meta_thread_id(tmp_path, monkeypatch):
    b = _make_bus(tmp_path, "mac", cross=False)
    tid = "00000000-0000-4000-8000-000000000042"
    try:
        monkeypatch.setenv(ops.AUTO_JOIN_ENV, "smoke-x:none")
        monkeypatch.setenv(ops.AUTO_JOIN_TOKEN_ENV, "codex:tok-42")
        srv = mcp_server.Server(bus=b, agent="codex", timer=False)
        try:
            # First MCP call carries _meta.threadId: auto-joins AND bus_whoami resolves @smoke-x (not codex:?).
            resp = srv.handle({
                "method": "tools/call",
                "params": {"name": "bus_whoami", "arguments": {}, "_meta": {"threadId": tid}},
            })
            assert resp["isError"] is False
            data = json.loads(resp["content"][0]["text"])
            assert data["address"] == "@smoke-x"
            assert data["detected"] is True
            assert data["node"]["name"] == "smoke-x"

            # Explicit invalid `me` still raises rather than silently acting on @smoke-x.
            resp_bad = srv.handle({
                "method": "tools/call",
                "params": {"name": "bus_leave", "arguments": {"me": "@other"}, "_meta": {"threadId": tid}},
            })
            assert resp_bad["isError"] is True
            assert b.node("smoke-x") is not None

            # Unjoined verified Codex session resolves codex:<tid> instead of codex:?.
            tid2 = "00000000-0000-4000-8000-000000000099"
            srv.codex_host_verified = True
            resp2 = srv.handle({
                "method": "tools/call",
                "params": {"name": "bus_whoami", "arguments": {}, "_meta": {"threadId": tid2}},
            })
            assert resp2["isError"] is False
            data2 = json.loads(resp2["content"][0]["text"])
            assert data2["address"] == f"codex:{tid2}"
            assert data2["detected"] is True
            assert data2["node"] is None
        finally:
            srv.close()
    finally:
        b.close()


@pytest.mark.parametrize("spec,expected", [
    ("lead", {"role": "orchestrator", "name": None, "lead": None}),
    ("lead:", {"role": "orchestrator", "name": None, "lead": None}),
    ("lead:boss", {"role": "orchestrator", "name": "boss", "lead": None}),
    ("lead:@boss", {"role": "orchestrator", "name": "boss", "lead": None}),
    ("api", {"role": "worker", "name": "api", "lead": None}),
    ("@api", {"role": "worker", "name": "api", "lead": None}),
    ("api:boss", {"role": "worker", "name": "api", "lead": "boss"}),
    ("api:@boss", {"role": "worker", "name": "api", "lead": "boss"}),
    ("api:cthgpu/@boss", {"role": "worker", "name": "api", "lead": "cthgpu/@boss"}),
    ("api:cthgpu/boss", {"role": "worker", "name": "api", "lead": "cthgpu/@boss"}),
    ("api:none", {"role": "worker", "name": "api", "lead": "none"}),
    (":boss", {"role": "worker", "name": None, "lead": "boss"}),
    (":cthgpu/boss", {"role": "worker", "name": None, "lead": "cthgpu/@boss"}),
    (":", {"role": "worker", "name": None, "lead": None}),
])
def test_parse_auto_join_spec(spec, expected):
    assert ops.parse_auto_join_spec(spec) == expected


def test_parse_auto_join_spec_rejects_bad():
    for bad in ("", "   ", "lead:all", "bad name", "api:bad/dev/boss"):
        with pytest.raises(BusError):
            ops.parse_auto_join_spec(bad)


def test_auto_join_idempotent_and_agy_update_conversation(tmp_path, monkeypatch):
    # Spin up a tiny loopback Connect HTTP server to capture UpdateConversation.
    received = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            received.append((self.path, self.headers.get("x-antigravity-csrf-token"), body))
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b"{}")

        def log_message(self, *args):
            pass

    srv = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        b = _make_bus(tmp_path, "mac", cross=False)
        try:
            ops.lead(b, {"kind": "claude", "native_id": "sid-boss", "cwd": "/w", "raw": []}, name="boss")
            monkeypatch.setattr(
                agy_ad, "resolve_token",
                lambda root, conv, **kw: {
                    "ANTIGRAVITY_LS_ADDRESS": f"127.0.0.1:{port}",
                    "ANTIGRAVITY_CSRF_TOKEN": "tok-123",
                    "PID": str(os.getpid()),
                },
            )
            ident = {"kind": "agy", "native_id": "conv-auto-1", "cwd": "/w", "raw": ["agy:conv-auto-1"]}
            res = ops.auto_join_from_env(b, ident, spec="api:boss")
            assert res is not None
            assert res["address"] == "@api"
            assert res["node"]["lead"] == "boss"
            assert res["auto_renamed"] is True
            assert len(received) == 1
            assert received[0][0] == "/product.v1.ConversationService/UpdateConversation"
            assert received[0][1] == "tok-123"
            assert received[0][2] == {"conversationId": "conv-auto-1", "annotations": {"title": "api"}}

            # Idempotent: after user leaves, auto_join_from_env does NOT re-join the same conversation.
            ops.remove(b, "@api", None)
            assert b.node("api") is None
            assert ops.auto_join_from_env(b, ident, spec="api:boss") is None
            assert b.node("api") is None
        finally:
            b.close()
    finally:
        srv.shutdown()
        srv.server_close()


def test_hooks_auto_join_agy_pre_and_prompt(tmp_path, monkeypatch):
    b = _make_bus(tmp_path, "mac", cross=False)
    try:
        monkeypatch.setenv(ops.AUTO_JOIN_ENV, "worker1:none")
        monkeypatch.setattr(agy_ad, "resolve_token", lambda *a, **kw: None)
        monkeypatch.setattr(agy_ad, "auto_capture_from_ancestors", lambda *a, **kw: None)
        out_buf = io.StringIO()
        hooks.run("agy-pre", io.StringIO(json.dumps({"conversationId": "conv-hook-1", "invocationNum": 0})), out_buf, bus=b)
        n = b.node("worker1")
        assert n is not None and n["kind"] == "agy" and n["native_id"] == "conv-hook-1"

        # Codex prompt hook without thread id returns one-line fallback instruction.
        monkeypatch.setenv(ops.AUTO_JOIN_ENV, "cdx1:boss")
        monkeypatch.delenv("CODEX_THREAD_ID", raising=False)
        out_buf2 = io.StringIO()
        hooks.run("prompt", io.StringIO(json.dumps({"prompt": "hi"})), out_buf2, bus=b)
        parsed = json.loads(out_buf2.getvalue())
        assert "bus join cdx1 --lead boss" in parsed["hookSpecificOutput"]["additionalContext"]
    finally:
        b.close()


@pytest.mark.skipif(os.name == "nt", reason="bash wrapper tests run on POSIX")
def test_bash_wrappers_bus_flag_and_rename(tmp_path):
    ai_bin = Path(__file__).resolve().parents[3] / "ai-skills" / "bin"
    if not (ai_bin / "cld").is_file():
        ai_bin = Path.home() / "ai-skills" / "bin"
    if not (ai_bin / "cld").is_file():
        pytest.skip("ai-skills wrappers not present")
    stub_dir = tmp_path / "stub_bin"
    stub_dir.mkdir()
    log_file = tmp_path / "invocations.log"
    for cmd in ("claude", "codex", "agy", "herdr"):
        p = stub_dir / cmd
        p.write_text(
            "#!/usr/bin/env bash\n"
            f"printf '%s|ENV=%s|ARGS=%s\\n' '{cmd}' \"${{AGENT_BUS_AUTO_JOIN:-}}\" \"$*\" >> '{log_file}'\n",
            encoding="utf-8",
        )
        p.chmod(p.stat().st_mode | stat.S_IEXEC)

    env = {
        **os.environ,
        "PATH": f"{stub_dir}:{os.environ.get('PATH', '')}",
        "HERDR_PANE_ID": "pane-42",
        "AGI_PROFILE": "",
    }
    for wrapper, args in (
        ("cld", ["--bus", "api:cthgpu/@boss", "--", "--bus", "literal"]),
        ("cdx", ["--bus=review:none", "hello"]),
        ("agi", ["--bus", "lead:boss", "-p", "--bus=docs"]),
    ):
        r = subprocess.run([str(ai_bin / wrapper), *args], cwd=tmp_path, env=env, capture_output=True, text=True)
        assert r.returncode == 0, f"{wrapper} failed: {r.stderr}"

    # Empty, whitespace-only, flag-like, reserved, and invalid --bus names are rejected with exit 2.
    for wrapper, bad_args in (
        ("cld", ["--bus="]),
        ("cld", ["--bus", "   "]),
        ("cld", ["--bus", "Bad Name:boss"]),
        ("cld", ["--bus", "lead:lead"]),
        ("cdx", ["--bus", "--"]),
        ("cdx", ["--bus", "all:none"]),
        ("agi", ["--bus", "--hub"]),
        ("agi", ["--bus", "lead:none"]),
    ):
        r_bad = subprocess.run([str(ai_bin / wrapper), *bad_args], cwd=tmp_path, env=env, capture_output=True, text=True)
        assert r_bad.returncode == 2, f"{wrapper} {bad_args} should fail with 2, got {r_bad.returncode}"

    # Zero-arg calls (Bash 3.2 set -u empty array safety), repeated @, spaces around ':', subcommands, flag values.
    for wrapper, ok_args in (
        ("cld", []),
        ("cdx", []),
        ("cld", ["--bus", "@@multi", "--append-system-prompt", "--name", "prompt"]),
        ("cld", ["--bus", "lead: foo", "hi"]),
        ("cld", ["--bus", "api : boss", "hi"]),
        ("cld", ["--bus", "subskip", "mcp", "list"]),
        ("cdx", ["-m", "--bus=notbus", "hi"]),
        ("cdx", ["--bus", "subskip", "mcp", "list"]),
        ("cdx", ["--bus", "idlejoin:boss"]),
        ("cdx", ["--bus", "flagjoin:boss", "--enable", "foo"]),
        ("cdx", ["--bus", "execjoin:boss", "exec", "hi"]),
    ):
        r_ok = subprocess.run([str(ai_bin / wrapper), *ok_args], cwd=tmp_path, env=env, capture_output=True, text=True)
        assert r_ok.returncode == 0, f"{wrapper} {ok_args} failed: {r_ok.stderr}"

    # Nested wrapper without --bus clears inherited AGENT_BUS_AUTO_JOIN, and agi --version skips bus setup/rename.
    inherited_env = {**env, "AGENT_BUS_AUTO_JOIN": "lead:parent", "AGENT_BUS_AUTO_JOIN_TOKEN": "claude:p1"}
    r_nest = subprocess.run([str(ai_bin / "cld"), "hi"], cwd=tmp_path, env=inherited_env, capture_output=True, text=True)
    assert r_nest.returncode == 0
    r_ver = subprocess.run([str(ai_bin / "agi"), "--bus", "lead:ignored", "--version"], cwd=tmp_path, env=env, capture_output=True, text=True)
    assert r_ver.returncode == 0

    lines = log_file.read_text(encoding="utf-8").splitlines()
    # cld: renamed herdr pane to 'api', passed -n api, stripped --bus before --, preserved literal --bus after --.
    assert any(l.startswith("herdr|ENV=api:cthgpu/@boss|ARGS=pane rename pane-42 api") for l in lines)
    assert any(l.startswith("claude|ENV=api:cthgpu/@boss|ARGS=") and " -n api " in l and " -- --bus literal" in l for l in lines)
    # Repeated @ stripped completely; --append-system-prompt --name did not suppress -n multi.
    assert any(l.startswith("herdr|ENV=@@multi|ARGS=pane rename pane-42 multi") for l in lines)
    assert any(l.startswith("claude|ENV=@@multi|ARGS=") and " -n multi " in l for l in lines)
    # Spaces around ':' trimmed for session and pane name.
    assert any(l.startswith("herdr|ENV=lead: foo|ARGS=pane rename pane-42 foo") for l in lines)
    assert any(l.startswith("herdr|ENV=api : boss|ARGS=pane rename pane-42 api") for l in lines)
    # Subcommands skip bus setup/rename; -m --bus=notbus kept verbatim.
    assert not any("subskip" in l for l in lines)
    assert any(l.startswith("codex|ENV=|ARGS=") and " -m --bus=notbus hi" in l for l in lines)
    # Nested cld without --bus cleared inherited env.
    assert any(l.startswith("claude|ENV=|ARGS=") and l.endswith(" hi") for l in lines)
    # agi --version did not rename pane or export AGENT_BUS_AUTO_JOIN.
    assert not any("lead:ignored" in l for l in lines)
    assert any(l.startswith("agy|ENV=|ARGS=") and "--version" in l for l in lines)
    # cdx: renamed herdr pane to 'review', exported AGENT_BUS_AUTO_JOIN=review:none, no added prompt when prompt given.
    assert any(l.startswith("herdr|ENV=review:none|ARGS=pane rename pane-42 review") for l in lines)
    assert any(
        l.startswith("codex|ENV=review:none|ARGS=") and l.endswith(" hello") and "Wait for tasks." not in l
        for l in lines
    )
    # cdx --bus without prompt/subcommand adds "Wait for tasks." before caller flags; exec does not.
    assert any(l.startswith("codex|ENV=idlejoin:boss|ARGS=") and l.endswith(" Wait for tasks.") for l in lines)
    assert any(
        l.startswith("codex|ENV=flagjoin:boss|ARGS=") and " Wait for tasks. --enable foo" in l
        for l in lines
    )
    assert any(
        l.startswith("codex|ENV=execjoin:boss|ARGS=") and l.endswith(" exec hi") and "Wait for tasks." not in l
        for l in lines
    )
    # agi: renamed herdr pane to 'boss', kept -p '--bus=docs' verbatim instead of consuming it as --bus!
    assert any(l.startswith("herdr|ENV=lead:boss|ARGS=pane rename pane-42 boss") for l in lines)
    assert any(l.startswith("agy|ENV=lead:boss|ARGS=") and " -p --bus=docs" in l for l in lines)

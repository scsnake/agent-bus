"""Reboot recovery, terminal anchors (term_slot), boot grace window, and `bus recover` (DESIGN.md 13)."""
import json
from pathlib import Path
import sqlite3
import sys

import pytest

from agent_bus import cli, delivery, ops, oslayer
from agent_bus.adapters import agy, codex
from agent_bus.store import Bus, BusError, Settings
from agent_bus.sweep import reboot_grace_active, sweep

UUID1 = "11111111-1111-4111-8111-111111111111"
UUID2 = "22222222-2222-4222-8222-222222222222"
UUID3 = "33333333-3333-4333-8333-333333333333"
UUID4 = "44444444-4444-4444-8444-444444444444"
UUID5 = "55555555-5555-4555-8555-555555555555"


def _ident(kind, native_id, cwd="/work/app", term_slot=None):
    d = {"kind": kind, "native_id": native_id, "cwd": cwd, "raw": [f"{kind}:{native_id}"], "display": native_id}
    if term_slot is not None:
        d["term_slot"] = term_slot
    return d


# --- 13.1: term_slot detection, migration, and auto-takeover ---

def test_rb1_detect_term_slot_tmux_and_iterm():
    # tmux takes priority over ITERM_SESSION_ID and uses session:window.pane (not %pane_id).
    seen = []
    slot = delivery.detect_term_slot(
        env={"TMUX": "/tmp/tmux-501/default,123,0", "TMUX_PANE": "%7", "ITERM_SESSION_ID": "w0t1p0:ABC-123"},
        run_tmux=lambda pane: (seen.append(pane), "work:2.1")[1],
    )
    assert seen == ["%7"]
    assert slot == "tmux:work:2.1"

    # iTerm2 strips the w0t1p0: prefix so the persistent UUID survives logout/reboot restore.
    assert delivery.detect_term_slot(env={"ITERM_SESSION_ID": "w0t2p0:DEAD-BEEF"}) == "iterm:DEAD-BEEF"
    assert delivery.detect_term_slot(env={"ITERM_SESSION_ID": "ONLY-UUID"}) == "iterm:ONLY-UUID"
    assert delivery.detect_term_slot(env={}) is None
    # Control chars rejected.
    assert delivery.detect_term_slot(env={"ITERM_SESSION_ID": "w0t0p0:bad\nline"}) is None


def test_rb1_join_stores_term_slot_migration_and_auto_takeover(tmp_path, clock, outbox, monkeypatch):
    # Create an older database missing the `term_slot` column and verify Bus.migrate() adds it.
    db_path = tmp_path / "bus.db"
    b0 = Bus(root=tmp_path, now=clock)
    b0.close()
    con = sqlite3.connect(db_path)
    con.execute("ALTER TABLE nodes DROP COLUMN term_slot")
    con.commit()
    con.close()

    b = Bus(root=tmp_path, now=clock)
    try:
        assert "term_slot" in b._columns("nodes")
        live = {UUID1: True, UUID2: True}
        monkeypatch.setattr(ops, "_alive", lambda _bus, n: live.get(n["native_id"], False))

        ops.lead(b, _ident("claude", UUID1, cwd="/proj", term_slot="tmux:dev:0.0"), "boss", deliver=outbox)
        ops.join(b, _ident("claude", UUID2, cwd="/proj/api", term_slot="tmux:dev:1.0"), "api",
                 lead="boss", deliver=outbox)
        assert b.node("api")["term_slot"] == "tmux:dev:1.0"

        # Old worker dies; fresh session starts in the exact same tmux pane and cwd.
        live[UUID2] = False
        live[UUID3] = True
        r = ops.join(b, _ident("claude", UUID3, cwd="/proj/api", term_slot="tmux:dev:1.0"),
                     name=None, take_over=True, deliver=outbox)
        assert r["address"] == "@api"
        assert r["took_over"] is True
        assert b.node("api")["native_id"] == UUID3
        assert b.node("api")["term_slot"] == "tmux:dev:1.0"
    finally:
        b.close()


# --- 13.2: boot_id and sweep reboot grace window ---

def test_rb2_boot_id_and_settings(tmp_path):
    if sys.platform in ("darwin", "linux"):
        bid = oslayer.boot_id()
        assert isinstance(bid, str) and ":" in bid
    assert Settings().reboot_grace == 15 * 60
    (tmp_path / "config.json").write_text(json.dumps({"settings": {"reboot_grace": 300}}), encoding="utf-8")
    assert Settings.load(tmp_path).reboot_grace == 300


def test_rb2_sweep_reboot_grace_pauses_orphan_and_queued_bounce(bus, clock, outbox):
    # Initialize boot_id on first sweep (no grace triggered on init).
    assert reboot_grace_active(bus, clock(), boot="boot-1") is False
    assert bus.meta_get("boot_id") == "boot-1"

    bus.add_node("boss", "claude", UUID1, "orchestrator", None, cwd="/proj")
    bus.add_node("w1", "claude", UUID2, "worker", "boss", cwd="/proj")
    t = bus.create_task("@boss", "@w1", "long task", "body")
    bus.claim_task(t["id"], "@w1")
    m_q = bus.add_message("@boss", "@w1", "[bus from @boss] queued msg")
    m_d = bus.add_message("@boss", "@w1", "[bus from @boss] delivered msg")
    bus.mark_delivered(m_d["id"])

    # Host sleeps / shuts down for 2 hours, then reboots (boot-2) with workers still offline.
    clock.advance(7200)
    acts = sweep(bus, liveness=lambda _: False, deliver=outbox, boot_id="boot-2")
    assert bus.meta_get("boot_id") == "boot-2"
    assert float(bus.meta_get("reboot_at")) == clock()
    # Active task is NOT orphaned and queued message is NOT bounced during grace.
    assert bus.task(t["id"])["state"] == "claimed"
    assert bus.message(m_q["id"])["state"] == "queued"
    # Delivered message still expires normally, and gone_at is still tracked.
    assert bus.message(m_d["id"])["state"] == "expired"
    assert bus.node("w1")["gone_at"] is not None
    assert ("orphan", t["id"]) not in acts
    assert ("bounce", m_q["id"]) not in acts

    # Still inside grace (10 min later): still protected.
    clock.advance(600)
    acts2 = sweep(bus, liveness=lambda _: False, deliver=outbox, boot_id="boot-2")
    assert bus.task(t["id"])["state"] == "claimed"
    assert bus.message(m_q["id"])["state"] == "queued"
    assert ("orphan", t["id"]) not in acts2

    # Past reboot_grace (another 10 min -> 20 min > 15 min): normal rules resume.
    clock.advance(600)
    acts3 = sweep(bus, liveness=lambda _: False, deliver=outbox, boot_id="boot-2")
    assert ("orphan", t["id"]) in acts3
    assert ("bounce", m_q["id"]) in acts3
    assert bus.task(t["id"])["state"] == "orphaned"
    assert bus.message(m_q["id"])["state"] == "bounced"


def test_rb2_sweep_dry_run_does_not_write_boot_id(bus, clock, outbox):
    bus.meta_set("boot_id", "boot-old")
    assert reboot_grace_active(bus, clock(), boot="boot-new", dry_run=True) is True
    assert bus.meta_get("boot_id") == "boot-old"
    assert bus.meta_get("reboot_at") is None


# --- 13.3: running agy and codex process detection ---

def test_rb3_running_agy_and_codex_detection():
    procs = [
        (101, 1, 50, "/usr/local/bin/agy --resume " + UUID1),
        (102, 1, 50, "/usr/local/bin/codex resume " + UUID2),
        (103, 1, 50, "codex app-server"),
        (104, 1, 50, "python3 worker.py"),
        (105, 1, 50, "codex --enable multi_agent app-server"),
        (106, 1, 50, "/Users/Some Body/bin/agy"),
        (107, 1, 50, "codex -m gpt-6.3 why does app-server crash"),
    ]
    files = {
        101: [f"/Users/u/.gemini/antigravity-cli/presence/{UUID1}.lock"],
        102: [f"/Users/u/.codex/sessions/2026/12/18/rollout-2026-12-18T07-00-00-{UUID2}.jsonl"],
        103: [f"/Users/u/.codex/sessions/2026/12/18/rollout-2026-12-18T07-00-00-{UUID3}.jsonl"],
        104: [],
        105: [f"/Users/u/.codex/sessions/2026/12/18/rollout-2026-12-18T07-00-00-{UUID4}.jsonl"],
        106: [f"/Users/u/.gemini/antigravity-cli/presence/{UUID5}.lock"],
        107: [f"/Users/u/.codex/sessions/2026/12/18/rollout-2026-12-18T07-00-00-aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee.jsonl"],
    }
    assert agy.running_conversations(procs=procs, files_of=lambda p: files[p]) == {UUID1: 101, UUID5: 106}
    assert agy.process_running(UUID1, procs=procs, files_of=lambda p: files[p]) == 101
    assert agy.process_running(UUID2, procs=procs, files_of=lambda p: files[p]) is None
    assert codex.running_threads(procs=procs, files_of=lambda p: files[p]) == {
        UUID2: 102,
        "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee": 107,
    }


# --- 13.4: bus recover (dry run, --apply, idempotency, CLI, slot discovery) ---

def test_rb4_recover_dry_run_classifies_all_four_buckets_without_mutating(bus, clock, outbox):
    bus.add_node("lead", "claude", UUID1, "orchestrator", None, cwd="/proj", term_slot="tmux:work:0.0")
    bus.add_node("agy-w", "agy", UUID2, "worker", "lead", cwd="/proj", term_slot="iterm:TAB-2")
    bus.add_node("pane-w", "claude", UUID3, "worker", "lead", cwd="/proj/api", term_slot="tmux:work:1.0")
    bus.add_node("away", "agy", UUID4, "worker", "lead", cwd="/proj/web", term_slot="tmux:work:2.0")
    bus.set_gone("lead", clock() - 10)
    bus.set_gone("pane-w", clock() - 10)
    bus.set_gone("away", clock() - 10)

    t = bus.create_task("@lead", "@lead", "coordinate", "plan")
    bus.claim_task(t["id"], "@lead")
    m = bus.add_message("@away", "@lead", "[bus from @away] hello")

    live = [
        {"kind": "claude", "native_id": UUID1, "cwd": "/proj", "pid": 500, "term_slot": "tmux:work:0.0", "has_token": True},
        {"kind": "agy", "native_id": UUID2, "cwd": "/proj", "pid": 501, "term_slot": "iterm:TAB-2", "has_token": False},
        {"kind": "claude", "native_id": UUID5, "cwd": "/proj/api", "pid": 502, "term_slot": "tmux:work:1.0", "has_token": True},
    ]
    r = ops.recover(bus, "user:cli", apply=False, live_sessions=live, deliver=outbox)
    assert r["apply"] is False
    assert [x["address"] for x in r["reconnected"]] == ["@lead"]
    assert r["reconnected"][0]["queued"] == 1
    assert r["reconnected"][0]["active_tasks"] == [t["id"]]
    assert [x["address"] for x in r["needs_token"]] == ["@agy-w"]
    assert r["needs_token"][0]["pid"] == 501
    assert [x["address"] for x in r["rebindable"]] == ["@pane-w"]
    assert r["rebindable"][0]["new_native_id"] == UUID5
    assert [x["address"] for x in r["missing"]] == ["@away"]
    assert f"agy --resume {UUID4} -i" in r["missing"][0]["resume_cmd"]
    # Dry run mutated nothing and delivered nothing.
    assert outbox.sent == []
    assert bus.node("lead")["gone_at"] is not None
    assert bus.node("pane-w")["native_id"] == UUID3
    assert bus.message(m["id"])["state"] == "queued"


def test_rb4_recover_apply_flushes_extends_leases_wakes_once_and_rebinds(bus, clock, outbox):
    bus.meta_set("boot_id", "boot-1")
    bus.add_node("lead", "claude", UUID1, "orchestrator", None, cwd="/proj", term_slot="tmux:work:0.0")
    bus.add_node("w1", "claude", UUID2, "worker", "lead", cwd="/proj/api", term_slot="tmux:work:1.0")
    bus.add_node("w2", "claude", UUID3, "worker", "lead", cwd="/proj/web", term_slot="tmux:work:2.0")

    t1 = bus.create_task("@lead", "@w1", "fix api", "body")
    bus.claim_task(t1["id"], "@w1")
    t2 = bus.create_task("@lead", "@w2", "fix web", "body")
    bus.claim_task(t2["id"], "@w2")
    # Queued message with normal TTL, will expire while host is down for 90 min (TTL=60 min).
    m1 = bus.add_message("@lead", "@w1", "[bus from @lead] check logs")

    # Simulate 90-minute downtime + reboot.
    clock.advance(5400)
    sweep(bus, liveness=lambda _: False, deliver=outbox, boot_id="boot-2")
    assert bus.task(t1["id"])["state"] == "claimed"
    assert bus.message(m1["id"])["state"] == "queued"

    # w1 resumes with same UUID; w2 gets a fresh session UUID5 in the same tmux pane.
    live = [
        {"kind": "claude", "native_id": UUID1, "cwd": "/proj", "pid": 600, "term_slot": "tmux:work:0.0", "has_token": True},
        {"kind": "claude", "native_id": UUID2, "cwd": "/proj/api", "pid": 601, "term_slot": "tmux:work:1.0", "has_token": True},
        {"kind": "claude", "native_id": UUID5, "cwd": "/proj/web", "pid": 602, "term_slot": "tmux:work:2.0", "has_token": True},
    ]
    r = ops.recover(bus, "user:cli", apply=True, live_sessions=live, boot_id="boot-2", deliver=outbox)
    by_rec = {x["address"]: x for x in r["reconnected"]}
    assert by_rec["@w1"]["flushed"] == 1
    assert by_rec["@w1"]["leases_extended"] == [t1["id"]]
    assert by_rec["@w1"]["woken"] is True
    assert bus.node("w1")["gone_at"] is None
    assert bus.message(m1["id"])["state"] == "delivered"
    assert bus.task(t1["id"])["lease_until"] == clock() + bus.settings.lease

    assert len(r["rebindable"]) == 1
    rb_w2 = r["rebindable"][0]
    assert rb_w2["rebound"] is True and rb_w2["woken"] is True
    assert bus.node("w2")["native_id"] == UUID5
    assert bus.node("w2")["gone_at"] is None
    assert bus.task(t2["id"])["lease_until"] == clock() + bus.settings.lease

    # Running apply a second time is idempotent: no duplicate recovery wakes.
    sent_before = len(outbox.sent)
    r2 = ops.recover(bus, "user:cli", apply=True, live_sessions=live, boot_id="boot-2", deliver=outbox)
    assert len(outbox.sent) == sent_before
    assert all(not x["woken"] for x in r2["reconnected"])


def test_rb4_recover_cli_flags_and_user_only(bus, clock, outbox, capsys, monkeypatch):
    bus.add_node("lead", "claude", UUID1, "orchestrator", None, cwd="/proj", term_slot="tmux:work:0.0")
    bus.add_node("w1", "claude", UUID2, "worker", "lead", cwd="/proj/api", term_slot="tmux:work:1.0")
    t1 = bus.create_task("@lead", "@w1", "work", "body")
    bus.claim_task(t1["id"], "@w1")

    with pytest.raises(BusError, match="only the user"):
        ops.recover(bus, "@lead", apply=False, live_sessions=[], deliver=outbox)

    live = [
        {"kind": "claude", "native_id": UUID1, "cwd": "/proj", "pid": 700, "term_slot": "tmux:work:0.0", "has_token": True},
        {"kind": "claude", "native_id": UUID5, "cwd": "/proj/api", "pid": 701, "term_slot": "tmux:work:1.0", "has_token": True},
    ]
    monkeypatch.setattr(ops, "discover_live_sessions", lambda _b, **_kw: live)

    # Dry run via CLI
    capsys.readouterr()
    assert cli.run(["recover"], bus=bus, deliver=outbox) == 0
    txt = capsys.readouterr().out
    assert "reconnected:" in txt and "rebindable" in txt and "dry run" in txt
    assert bus.node("w1")["native_id"] == UUID2

    # --apply --no-rebind --no-wake via CLI --json
    assert cli.run(["recover", "--apply", "--no-rebind", "--no-wake", "--json"], bus=bus, deliver=outbox) == 0
    data = json.loads(capsys.readouterr().out)
    assert data["apply"] is True
    assert data["rebindable"][0]["rebound"] is False
    assert bus.node("w1")["native_id"] == UUID2


def test_rb4_tmux_pane_map_and_hover_slot_map(tmp_path):
    procs = [(10, 1, 100, "zsh"), (20, 10, 80, "claude"), (30, 20, 10, "python")]
    pmap = ops._tmux_pane_map(procs=procs, run_tmux=lambda: "10\tdev:1.2\n")
    assert pmap[10] == "tmux:dev:1.2"
    assert pmap[20] == "tmux:dev:1.2"
    assert pmap[30] == "tmux:dev:1.2"

    st = tmp_path / "state"
    st.mkdir()
    (st / "a.json").write_text(json.dumps({"iterm": "w0t0p0:TAB-A", "agent": "claude", "agent_session": UUID1,
                                           "cwd": "/proj", "state": "idle"}), encoding="utf-8")
    (st / "b.json").write_text(json.dumps({"iterm": "w0t1p0:TAB-B", "agent": "codex", "agent_session": UUID2,
                                           "cwd": "/proj", "state": "ended"}), encoding="utf-8")
    hmap = ops._hover_slot_map(hover_dir=tmp_path)
    assert hmap == {("claude", UUID1): {"term_slot": "iterm:TAB-A", "cwd": "/proj"}}


# --- Regression tests for review findings ---

def test_rb5_cli_recover_dry_run_skips_due_sweep(bus, clock, outbox, capsys, monkeypatch):
    bus.meta_set("last_sweep", "0")
    bus.add_node("w1", "claude", UUID1, "worker", None, cwd="/proj")
    t = bus.create_task("user:cli", "@w1", "work", "body")
    bus.claim_task(t["id"], "@w1")
    m = bus.add_message("user:cli", "@w1", "[bus from user:cli] ping")
    clock.advance(7200)

    monkeypatch.setattr(ops, "discover_live_sessions", lambda _b, **_kw: [])
    monkeypatch.setattr(ops, "_alive", lambda _b, _n: False)
    capsys.readouterr()
    assert cli.run(["recover"], bus=bus, deliver=outbox) == 0
    assert bus.task(t["id"])["state"] == "claimed"
    assert bus.message(m["id"])["state"] == "queued"
    assert bus.node("w1")["gone_at"] is None


def test_rb5_bidirectional_term_slot_ambiguity_and_stale_hover(bus, clock, outbox, tmp_path, monkeypatch):
    # Two gone nodes share the same (kind, term_slot, cwd): neither may steal one fresh session.
    bus.add_node("w1", "claude", UUID1, "worker", None, cwd="/proj/api", term_slot="tmux:work:1.0")
    bus.add_node("w2", "claude", UUID2, "worker", None, cwd="/proj/api", term_slot="tmux:work:1.0")
    live = [
        {"kind": "claude", "native_id": UUID3, "cwd": "/proj/api", "pid": 800,
         "term_slot": "tmux:work:1.0", "has_token": True},
    ]
    r = ops.recover(bus, "user:cli", apply=True, live_sessions=live, deliver=outbox)
    assert r["rebindable"] == []
    assert {x["address"] for x in r["missing"]} == {"@w1", "@w2"}
    assert bus.node("w1")["native_id"] == UUID1
    assert bus.node("w2")["native_id"] == UUID2

    # Stale hover record for a Codex session with no running Codex process is NOT treated as live.
    st = tmp_path / "state"
    st.mkdir()
    (st / "c.json").write_text(json.dumps({"iterm": "w0t0p0:TAB-C", "agent": "codex", "agent_session": UUID4,
                                           "cwd": "/proj", "state": "idle"}), encoding="utf-8")
    monkeypatch.setattr(ops.adapters.claude, "find_entries", lambda _m: [])
    monkeypatch.setattr(ops.adapters.agy, "running_conversations", lambda **_kw: {})
    monkeypatch.setattr(ops.adapters.codex, "running_threads", lambda **_kw: {})
    monkeypatch.setattr(ops, "_tmux_root_slots", lambda **_kw: {})
    discovered = ops.discover_live_sessions(bus, procs=[], files_of=lambda _p: [], hover_dir=tmp_path)
    assert discovered == []


def test_rb5_overnight_downtime_renews_expiry_and_healthy_lease_untouched(bus, clock, outbox):
    bus.meta_set("boot_id", "boot-1")
    bus.add_node("w1", "claude", UUID1, "worker", None, cwd="/proj")
    t_lapsed = bus.create_task("user:cli", "@w1", "old", "body")
    bus.claim_task(t_lapsed["id"], "@w1")
    m = bus.add_message("user:cli", "@w1", "[bus from user:cli] overnight msg")

    # Simulate 12h downtime (> 2 * message_ttl) + reboot.
    clock.advance(12 * 3600)
    sweep(bus, liveness=lambda _: False, deliver=outbox, boot_id="boot-2")
    assert bus.message(m["id"])["state"] == "queued"

    # Also add a task whose lease is still healthy (> now), slightly older than now + lease.
    t_fresh = bus.create_task("user:cli", "@w1", "fresh", "body")
    bus.claim_task(t_fresh["id"], "@w1")
    fresh_lease = bus.task(t_fresh["id"])["lease_until"]
    fresh_upd = bus.task(t_fresh["id"])["updated_at"]
    clock.advance(10)

    live = [{"kind": "claude", "native_id": UUID1, "cwd": "/proj", "pid": 900, "term_slot": None, "has_token": True}]
    r = ops.recover(bus, "user:cli", apply=True, live_sessions=live, boot_id="boot-2", deliver=outbox)
    assert r["reconnected"][0]["flushed"] == 1
    assert r["reconnected"][0]["leases_extended"] == [t_lapsed["id"]]
    # Healthy task lease and updated_at are unchanged.
    assert bus.task(t_fresh["id"])["lease_until"] == fresh_lease
    assert bus.task(t_fresh["id"])["updated_at"] == fresh_upd
    # Delivered recovered message had its expires_at renewed so the next sweep does not expire it.
    assert bus.message(m["id"])["expires_at"] == clock() + bus.settings.message_ttl
    sweep(bus, liveness=lambda _: True, deliver=outbox, boot_id="boot-2")
    assert bus.message(m["id"])["state"] == "delivered"


def test_rb5_no_wake_rebind_and_second_reboot_wake_and_record_boot(bus, clock, outbox):
    bus.meta_set("boot_id", "boot-1")
    bus.add_node("w1", "claude", UUID1, "worker", None, cwd="/proj/api", term_slot="tmux:work:1.0")
    t1 = bus.create_task("user:cli", "@w1", "work", "body")
    bus.claim_task(t1["id"], "@w1")

    # Apply recovery BEFORE any sweep ran on boot-2, with --no-wake.
    clock.advance(7200)
    live = [{"kind": "claude", "native_id": UUID2, "cwd": "/proj/api", "pid": 901,
             "term_slot": "tmux:work:1.0", "has_token": True}]
    r1 = ops.recover(bus, "user:cli", apply=True, wake_active=False, live_sessions=live, boot_id="boot-2", deliver=outbox)
    assert r1["reboot"]["boot_id"] == "boot-2" and r1["reboot"]["in_grace"] is True
    assert r1["rebindable"][0]["rebound"] is True
    assert r1["rebindable"][0]["woken"] is False
    # Rebound identity notice was sent, NOT a task recovery wake.
    assert any("Rebound:" in body for _, body, _ in outbox.sent)
    assert not any("Recovery:" in body for _, body, _ in outbox.sent)

    # Now wake_active=True DOES send the recovery wake (even though Rebound notice is unacked in inbox).
    r2 = ops.recover(bus, "user:cli", apply=True, wake_active=True, live_sessions=live, boot_id="boot-2", deliver=outbox)
    assert r2["reconnected"][0]["woken"] is True
    assert sum(1 for _, body, _ in outbox.sent if "Recovery:" in body) == 1

    # Second reboot (boot-3) with the first Recovery message still unacked MUST wake again.
    clock.advance(3600)
    r3 = ops.recover(bus, "user:cli", apply=True, wake_active=True, live_sessions=live, boot_id="boot-3", deliver=outbox)
    assert r3["reconnected"][0]["woken"] is True
    assert sum(1 for _, body, _ in outbox.sent if "Recovery:" in body) == 2


def test_rb5_concurrent_rebind_skips_when_binding_changed(bus, clock, outbox, monkeypatch):
    bus.add_node("w1", "claude", UUID1, "worker", None, cwd="/proj/api", term_slot="tmux:work:1.0")
    live = [{"kind": "claude", "native_id": UUID2, "cwd": "/proj/api", "pid": 902,
             "term_slot": "tmux:work:1.0", "has_token": True}]

    orig_set_gone = bus.set_gone
    flipped = []

    def race_once(name, at):
        if not flipped and name == "w1":
            flipped.append(True)
            bus.set_node("w1", native_id=UUID3)  # concurrent join took over @w1
        return orig_set_gone(name, at)

    # Rebind runs in the loop after reconnected (none here); trigger race right inside node() lookup on rebind:
    orig_node = bus.node

    def node_with_race(name):
        if not flipped and name == "w1":
            flipped.append(True)
            bus.db.execute("UPDATE nodes SET native_id=? WHERE name=?", (UUID3, "w1"))
        return orig_node(name)

    monkeypatch.setattr(bus, "node", node_with_race)
    r = ops.recover(bus, "user:cli", apply=True, live_sessions=live, deliver=outbox)
    assert r["rebindable"][0]["rebound"] is False
    assert bus.db.execute("SELECT native_id FROM nodes WHERE name='w1'").fetchone()[0] == UUID3


# --- Herdr terminal anchor (`herdr:<server_id>:<pane_id>`) and recovery discovery ---

def test_herdr_detect_term_slot_precedence_sessions_and_nesting():
    sock_home = "/Users/u/.config/herdr/herdr.sock"
    sock_xdg = "/tmp/xdg-config/herdr/herdr.sock"
    sock_work = "/Users/u/.config/herdr/sessions/work/herdr.sock"
    sock_custom = "/tmp/custom-a.sock"
    sock_bad_sess = "/Users/u/.config/herdr/sessions/bad:name/herdr.sock"

    # Server IDs include canonical-path hash so distinct roots/custom sockets/bad names never collide.
    slot_home = delivery.detect_term_slot(env={
        "HERDR_PANE_ID": "w1:p2",
        "HERDR_SOCKET_PATH": sock_home,
        "ITERM_SESSION_ID": "w0t1p0:SHARED-ITERM-UUID",
        "WEZTERM_PANE": "9",
        "WT_SESSION": "wt-uuid",
    })
    slot_xdg = delivery.detect_term_slot(env={"HERDR_PANE_ID": "w1:p2", "HERDR_SOCKET_PATH": sock_xdg})
    slot_work = delivery.detect_term_slot(env={"HERDR_PANE_ID": "w2:p3", "HERDR_SOCKET_PATH": sock_work})
    slot_custom = delivery.detect_term_slot(env={"HERDR_PANE_ID": "w1:p2", "HERDR_SOCKET_PATH": sock_custom})
    slot_bad_sess = delivery.detect_term_slot(env={"HERDR_PANE_ID": "w1:p2", "HERDR_SOCKET_PATH": sock_bad_sess})

    assert slot_home == delivery.format_herdr_slot("w1:p2", socket_path=sock_home)
    assert slot_home.startswith("herdr:default-") and slot_home.endswith(":w1:p2")
    assert slot_xdg.startswith("herdr:default-") and slot_xdg != slot_home
    assert slot_work.startswith("herdr:work-") and slot_work.endswith(":w2:p3")
    assert slot_custom.startswith("herdr:custom-") and slot_custom != slot_home
    assert slot_bad_sess.startswith("herdr:custom-") and slot_bad_sess != slot_home

    # Windows paths & named pipes normalize cleanly without colliding.
    slot_win = delivery.detect_term_slot(env={
        "HERDR_PANE": "w1:p1",
        "HERDR_SOCKET_PATH": r"C:\Users\u\AppData\Roaming\herdr\sessions\gpu\herdr.sock",
    })
    assert slot_win.startswith("herdr:gpu-") and slot_win.endswith(":w1:p1")
    slot_pipe = delivery.detect_term_slot(env={
        "HERDR_PANE_ID": "w1:p1",
        "HERDR_SOCKET_PATH": r"\\.\pipe\herdr-work",
    })
    assert slot_pipe.startswith("herdr:custom-") and slot_pipe.endswith(":w1:p1")

    # Missing HERDR_SOCKET_PATH refuses to emit an ambiguous server-less slot.
    assert delivery.detect_term_slot(env={"HERDR_PANE_ID": "w1:p1"}) is None

    # Moved pane: resolve_herdr re-resolves stale HERDR_PANE_ID -> new workspace pane ID.
    moved = delivery.detect_term_slot(
        env={"HERDR_PANE_ID": "w1:p1", "HERDR_SOCKET_PATH": sock_home},
        resolve_herdr=lambda _s, _p: ("w2:p4", 500),
    )
    assert moved == delivery.format_herdr_slot("w2:p4", socket_path=sock_home)

    # Nesting: nearest multiplexer in process ancestry wins in BOTH directions.
    # 1) tmux inside herdr: tmux pane PID 400 is closer than herdr pane PID 200 -> tmux wins.
    assert delivery.detect_term_slot(
        env={"TMUX": "/tmp/tmux/default,1,0", "TMUX_PANE": "%4", "HERDR_PANE_ID": "w1:p1", "HERDR_SOCKET_PATH": sock_home},
        run_tmux=lambda _pane: (400, "dev:0.1"),
        resolve_herdr=lambda _s, _p: ("w1:p1", 200),
        chain=[(500, "claude"), (400, "zsh"), (300, "tmux"), (200, "zsh")],
    ) == "tmux:dev:0.1"
    # 2) herdr inside tmux: herdr pane PID 400 is closer than tmux pane PID 200 -> herdr wins.
    assert delivery.detect_term_slot(
        env={"TMUX": "/tmp/tmux/default,1,0", "TMUX_PANE": "%4", "HERDR_PANE_ID": "w1:p1", "HERDR_SOCKET_PATH": sock_home},
        run_tmux=lambda _pane: (200, "dev:0.1"),
        resolve_herdr=lambda _s, _p: ("w1:p1", 400),
        chain=[(500, "claude"), (400, "zsh"), (300, "herdr"), (200, "zsh")],
    ) == delivery.format_herdr_slot("w1:p1", socket_path=sock_home)
    # 3) detached herdr server started from tmux: tmux PID 200 not in ancestry, herdr PID 400 is -> herdr wins.
    assert delivery.detect_term_slot(
        env={"TMUX": "/tmp/tmux/default,1,0", "TMUX_PANE": "%4", "HERDR_PANE_ID": "w1:p1", "HERDR_SOCKET_PATH": sock_home},
        run_tmux=lambda _pane: (200, "dev:0.1"),
        resolve_herdr=lambda _s, _p: ("w1:p1", 400),
        chain=[(500, "claude"), (400, "zsh"), (300, "herdr")],
    ) == delivery.format_herdr_slot("w1:p1", socket_path=sock_home)
    # 4) detached herdr server started from tmux, herdr RPC timed out (herdr_pid=None), tmux PID NOT in ancestry:
    #    contradicted tmux slot is rejected so herdr env fallback wins instead of wrong outer tmux pane.
    assert delivery.detect_term_slot(
        env={"TMUX": "/tmp/tmux/default,1,0", "TMUX_PANE": "%4", "HERDR_PANE_ID": "w1:p1", "HERDR_SOCKET_PATH": sock_home},
        run_tmux=lambda _pane: (200, "dev:0.1"),
        resolve_herdr=lambda _s, _p: ("w1:p1", None),
        chain=[(500, "claude"), (400, "zsh"), (300, "herdr")],
    ) == delivery.format_herdr_slot("w1:p1", socket_path=sock_home)
    # 4b) herdr inside tmux (server still under tmux pane PID 200), herdr RPC timed out ("unverifiable") or
    #     moved-pane scan incomplete ("unknown"): Herdr sits between caller and tmux -> do NOT return shared outer tmux!
    assert delivery.detect_term_slot(
        env={"TMUX": "/tmp/tmux/default,1,0", "TMUX_PANE": "%4", "HERDR_PANE_ID": "w1:p1", "HERDR_SOCKET_PATH": sock_home},
        run_tmux=lambda _pane: (200, "dev:0.1"),
        resolve_herdr=lambda _s, _p: ("unverifiable", "w1:p1", None),
        chain=[(500, "claude"), (400, "zsh"), (300, "herdr"), (200, "zsh")],
    ) == delivery.format_herdr_slot("w1:p1", socket_path=sock_home)
    assert delivery.detect_term_slot(
        env={"TMUX": "/tmp/tmux/default,1,0", "TMUX_PANE": "%4", "HERDR_PANE_ID": "w1:p1", "HERDR_SOCKET_PATH": sock_home},
        run_tmux=lambda _pane: (200, "dev:0.1"),
        resolve_herdr=lambda _s, _p: ("unknown", None, None),
        chain=[(500, "claude"), (400, "zsh"), (300, "herdr"), (200, "zsh")],
    ) is None
    # 4c) truncated ancestry saw `herdr` before reaching outer tmux PID 200 -> still treats Herdr as inner!
    assert delivery.detect_term_slot(
        env={"TMUX": "/tmp/tmux/default,1,0", "TMUX_PANE": "%4", "HERDR_PANE_ID": "w1:p1", "HERDR_SOCKET_PATH": sock_home},
        run_tmux=lambda _pane: (200, "dev:0.1"),
        resolve_herdr=lambda _s, _p: ("unverifiable", "w1:p1", None),
        chain=[(500, "claude"), (400, "zsh"), (300, "herdr")],
    ) == delivery.format_herdr_slot("w1:p1", socket_path=sock_home)
    # 4d) `tmux new-window 'herdr server'`: outer tmux pane root PID 200 IS itself `herdr`!
    assert delivery.detect_term_slot(
        env={"TMUX": "/tmp/tmux/default,1,0", "TMUX_PANE": "%4", "HERDR_PANE_ID": "w1:p1", "HERDR_SOCKET_PATH": sock_home},
        run_tmux=lambda _pane: (200, "dev:0.1"),
        resolve_herdr=lambda _s, _p: ("unverifiable", "w1:p1", None),
        chain=[(500, "claude"), (400, "zsh"), (200, "herdr")],
    ) == delivery.format_herdr_slot("w1:p1", socket_path=sock_home)
    assert delivery.detect_term_slot(
        env={"TMUX": "/tmp/tmux/default,1,0", "TMUX_PANE": "%4", "HERDR_PANE_ID": "w1:p1", "HERDR_SOCKET_PATH": sock_home},
        run_tmux=lambda _pane: (200, "dev:0.1"),
        resolve_herdr=lambda _s, _p: ("unknown", None, None),
        chain=[(500, "claude"), (400, "zsh"), (200, "herdr")],
    ) is None
    # 4e) failed inner tmux query inside Herdr (including Linux `tmux: server` comm) must NOT fall back to outer Herdr or iTerm2!
    assert delivery.detect_term_slot(
        env={"TMUX": "/tmp/tmux/default,1,0", "TMUX_PANE": "%4", "HERDR_PANE_ID": "w1:p1",
             "HERDR_SOCKET_PATH": sock_home, "ITERM_SESSION_ID": "w0t0p0:SHARED"},
        run_tmux=lambda _pane: None,
        resolve_herdr=lambda _s, _p: ("unverifiable", "w1:p1", None),
        chain=[(500, "claude"), (400, "zsh"), (300, "tmux: server"), (200, "zsh"), (100, "herdr")],
    ) is None
    # 4f) Herdr inside outer tmux when BOTH tmux query and Herdr RPC fail: Herdr sits closer than tmux -> keep Herdr fallback!
    assert delivery.detect_term_slot(
        env={"TMUX": "/tmp/tmux/default,1,0", "TMUX_PANE": "%4", "HERDR_PANE_ID": "w1:p1",
             "HERDR_SOCKET_PATH": sock_home},
        run_tmux=lambda _pane: None,
        resolve_herdr=lambda _s, _p: ("unverifiable", "w1:p1", None),
        chain=[(500, "claude"), (400, "zsh"), (300, "herdr"), (200, "zsh"), (100, "tmux: server")],
    ) == delivery.format_herdr_slot("w1:p1", socket_path=sock_home)
    # 4g) Contradicted TMUX_PANE while caller IS beneath an inner `tmux: server` inside Herdr:
    #     must NOT fall back to the shared outer Herdr slot!
    assert delivery.detect_term_slot(
        env={"TMUX": "/tmp/tmux/default,1,0", "TMUX_PANE": "%4", "HERDR_PANE_ID": "w1:p1",
             "HERDR_SOCKET_PATH": sock_home},
        run_tmux=lambda _pane: (999, "other:0.0"),
        resolve_herdr=lambda _s, _p: ("unverifiable", "w1:p1", None),
        chain=[(500, "claude"), (400, "zsh"), (300, "tmux: server"), (200, "zsh"), (100, "herdr")],
    ) is None
    # 4h) Inner `tmux: server` in ancestry when `TMUX` env was cleared (only `TMUX_PANE` + outer Herdr/iTerm remain):
    #     must NOT return shared outer Herdr OR shared outer iTerm2 slot (even if Herdr socket is unavailable or returns miss)!
    assert delivery.detect_term_slot(
        env={"TMUX_PANE": "%4", "HERDR_PANE_ID": "w1:p1", "HERDR_SOCKET_PATH": "/tmp/missing-herdr.sock"},
        chain=[(500, "claude"), (400, "zsh"), (300, "tmux: server"), (200, "zsh"), (100, "herdr")],
    ) is None
    assert delivery.detect_term_slot(
        env={"HERDR_PANE_ID": "w1:p1", "HERDR_SOCKET_PATH": sock_home, "ITERM_SESSION_ID": "w0t0p0:SHARED-TAB"},
        resolve_herdr=lambda _s, _p: ("miss", None, None),
        chain=[(500, "claude"), (400, "zsh"), (300, "tmux: server")],
    ) is None
    # Disproved Herdr env must NOT fall through to an equally inherited GUI terminal ID.
    assert delivery.detect_term_slot(
        env={"HERDR_PANE_ID": "w1:p1", "HERDR_SOCKET_PATH": sock_home, "ITERM_SESSION_ID": "w0t0p0:GUI-UUID"},
        resolve_herdr=lambda _s, _p: ("miss", None, None),
        chain=[(500, "claude"), (400, "zsh")],
    ) is None
    # 4i) Closed TMUX_PANE returning `" :.\n"` (exit 0) must NOT become `tmux::.` AND must NOT fall through
    #     to an equally inherited `ITERM_SESSION_ID`!
    import subprocess
    orig_sub_run = subprocess.run
    try:
        subprocess.run = lambda *a, **kw: subprocess.CompletedProcess(a[0], 0, stdout=" :.\n", stderr="")
        assert delivery.detect_term_slot(
            env={"TMUX": "/tmp/tmux/default,1,0", "TMUX_PANE": "%999", "ITERM_SESSION_ID": "w0t0p0:GUI-FALLBACK"},
            chain=[(500, "claude"), (400, "zsh")],
        ) is None
        # Same closed/failed tmux with truncated ancestry (`chain=[]`) must NOT fall through to shared iTerm2!
        assert delivery.detect_term_slot(
            env={"TMUX": "/tmp/tmux/default,1,0", "TMUX_PANE": "%999", "ITERM_SESSION_ID": "w0t0p0:SHARED"},
            chain=[],
        ) is None
    finally:
        subprocess.run = orig_sub_run
    # 5) verified miss from Herdr (e.g. detached daemon started from Herdr inside iTerm2) must NOT fall through
    #    to equally inherited `ITERM_SESSION_ID`.
    assert delivery.detect_term_slot(
        env={"HERDR_PANE_ID": "w1:p1", "HERDR_SOCKET_PATH": sock_home, "ITERM_SESSION_ID": "w0t0p0:GUI-UUID"},
        resolve_herdr=lambda _s, _p: ("miss", None, None),
    ) is None
    # 6) contradicted env_pane with incomplete moved-pane scan ("unknown"): returns None (does NOT fall through to shared iTerm2).
    assert delivery.detect_term_slot(
        env={"HERDR_PANE_ID": "w1:p1", "HERDR_SOCKET_PATH": sock_home, "ITERM_SESSION_ID": "w0t0p0:SHARED-UUID"},
        resolve_herdr=lambda _s, _p: ("unknown", None, None),
    ) is None
    # 6b) Outer tmux + inner Herdr in ancestry when HERDR_SOCKET_PATH is missing OR resolve_herdr returns "miss":
    #     must NOT fall back to the shared outer tmux pane!
    assert delivery.detect_term_slot(
        env={"TMUX": "/tmp/tmux/default,1,0", "TMUX_PANE": "%1", "HERDR_PANE_ID": "w1:p1"},
        run_tmux=lambda _pane: (100, "outer:0.0"),
        chain=[(201, "claude"), (200, "zsh"), (150, "herdr"), (100, "zsh")],
    ) is None
    assert delivery.detect_term_slot(
        env={"TMUX": "/tmp/tmux/default,1,0", "TMUX_PANE": "%1",
             "HERDR_PANE_ID": "w1:p1", "HERDR_SOCKET_PATH": sock_home},
        run_tmux=lambda _pane: (100, "outer:0.0"),
        resolve_herdr=lambda _s, _p: ("miss", None, None),
        chain=[(201, "claude"), (200, "zsh"), (150, "herdr"), (100, "zsh")],
    ) is None
    # 6c) 3-level nesting: outer tmux -> Herdr (matched) -> unresolved inner tmux -> caller:
    #     must NOT return the matched Herdr slot behind an unresolved inner tmux!
    assert delivery.detect_term_slot(
        env={"TMUX": "/tmp/tmux/default,1,0", "TMUX_PANE": "%1",
             "HERDR_PANE_ID": "w1:p1", "HERDR_SOCKET_PATH": sock_home},
        run_tmux=lambda _pane: (100, "outer:0.0"),
        resolve_herdr=lambda _s, _p: ("matched", "w1:p1", 210),
        chain=[(400, "claude"), (310, "zsh"), (300, "tmux: server"), (210, "zsh"), (200, "herdr"), (100, "zsh")],
    ) is None
    # 6d) Nested Herdr: outer Herdr (matched) -> unresolved inner Herdr -> caller:
    #     must NOT return the outer Herdr slot behind an inner Herdr server!
    assert delivery.detect_term_slot(
        env={"HERDR_PANE_ID": "w1:p1", "HERDR_SOCKET_PATH": sock_home},
        resolve_herdr=lambda _s, _p: ("matched", "w1:p1", 110),
        chain=[(300, "claude"), (210, "zsh"), (200, "herdr"), (110, "zsh"), (100, "herdr")],
    ) is None
    # 7) truncated/empty ancestry (e.g. `ps` failure) must NOT reject a valid tmux slot.
    assert delivery.detect_term_slot(
        env={"TMUX": "/tmp/tmux/default,1,0", "TMUX_PANE": "%4"},
        run_tmux=lambda _pane: (200, "dev:0.1"),
        chain=[],
    ) == "tmux:dev:0.1"
    # 7b) On Windows, `_caller_ancestry()` returns complete=False (never falsely disproves MSYS/Cygwin tmux PIDs).
    real_anc = getattr(delivery._caller_ancestry, "__wrapped__", delivery._caller_ancestry)
    import os as _os
    orig_os_name = _os.name
    orig_pchain = delivery.oslayer.parent_chain
    try:
        _os.name = "nt"
        delivery.oslayer.parent_chain = lambda limit=40: [(500, "bash.exe"), (400, "mintty.exe")]
        win_entries, win_complete = real_anc()
        assert win_complete is False and len(win_entries) == 3
    finally:
        _os.name = orig_os_name
        delivery.oslayer.parent_chain = orig_pchain

    # Incomplete scan inside `_resolve_herdr_caller_pane`:
    # (a) `env_pane` process_info timed out (returns None) but snapshot still lists `env_pane` -> unverifiable (keep env_pane).
    def rpc_env_timeout(_s, method, params, timeout=0.4):
        if method == "session.snapshot":
            return {"snapshot": {"panes": [{"pane_id": "w1:p1"}, {"pane_id": "w1:p2"}]}}
        if params.get("pane_id") == "w1:p1":
            return None
        return {"process_info": {"pane_id": "w1:p2", "shell_pid": 888}}

    st_to, pane_to, pid_to = delivery._resolve_herdr_caller_pane(
        sock_home, "w1:p1", ancestors=[501, 500], anc_complete=True, rpc=rpc_env_timeout
    )
    assert (st_to, pane_to, pid_to) == ("unverifiable", "w1:p1", None)

    # (b) `env_pane` contradicted (belongs to shell 777), other pane w1:p2 timed out -> "unknown" (neither stale env nor miss).
    def rpc_other_timeout(_s, method, params, timeout=0.4):
        if method == "session.snapshot":
            return {"snapshot": {"panes": [{"pane_id": "w1:p1"}, {"pane_id": "w1:p2"}]}}
        if params.get("pane_id") == "w1:p1":
            return {"process_info": {"pane_id": "w1:p1", "shell_pid": 777}}
        return None

    st_unk, pane_unk, pid_unk = delivery._resolve_herdr_caller_pane(
        sock_home, "w1:p1", ancestors=[501, 500], anc_complete=True, rpc=rpc_other_timeout
    )
    assert (st_unk, pane_unk, pid_unk) == ("unknown", None, None)

    # (c) Empty PIDs (`shell_pid: None, foreground_processes: []`) is inconclusive, never a verified miss.
    def rpc_empty_pids(_s, method, params, timeout=0.4):
        if method == "session.snapshot":
            return {"snapshot": {"panes": [{"pane_id": "w1:p1"}, {"pane_id": "w1:p2"}]}}
        if params.get("pane_id") == "w1:p1":
            return {"process_info": {"pane_id": "w1:p1", "shell_pid": None, "foreground_processes": []}}
        return {"process_info": {"pane_id": "w1:p2", "shell_pid": 888, "foreground_processes": []}}

    assert delivery._resolve_herdr_caller_pane(
        sock_home, "w1:p1", ancestors=[501, 500], anc_complete=True, rpc=rpc_empty_pids
    ) == ("unverifiable", "w1:p1", None)

    def rpc_other_empty_pids(_s, method, params, timeout=0.4):
        if method == "session.snapshot":
            return {"snapshot": {"panes": [{"pane_id": "w1:p1"}, {"pane_id": "w1:p2"}]}}
        if params.get("pane_id") == "w1:p1":
            return {"process_info": {"pane_id": "w1:p1", "shell_pid": 777}}
        return {"process_info": {"pane_id": "w1:p2", "shell_pid": None, "foreground_processes": []}}

    assert delivery._resolve_herdr_caller_pane(
        sock_home, "w1:p1", ancestors=[501, 500], anc_complete=True, rpc=rpc_other_empty_pids
    ) == ("unknown", None, None)

    # (d) Truncated ancestry (`anc_complete=False`) with `env_pane` still in snapshot -> unverifiable, NOT unknown/miss.
    def rpc_valid_other(_s, method, params, timeout=0.4):
        if method == "session.snapshot":
            return {"snapshot": {"panes": [{"pane_id": "w1:p1"}]}}
        return {"process_info": {"pane_id": "w1:p1", "shell_pid": 500}}

    assert delivery._resolve_herdr_caller_pane(
        sock_home, "w1:p1", ancestors=[501], anc_complete=False, rpc=rpc_valid_other
    ) == ("unverifiable", "w1:p1", None)

    # (e) `process_info.pane_id` returned after move overrides stale requested `env_pane`.
    def rpc_returned_moved(_s, method, params, timeout=0.4):
        return {"process_info": {"pane_id": "w2:p4", "shell_pid": 500, "foreground_processes": [{"pid": 501}]}}

    assert delivery._resolve_herdr_caller_pane(
        sock_home, "w1:p1", ancestors=[501, 500], anc_complete=True, rpc=rpc_returned_moved
    ) == ("matched", "w2:p4", 501)

    # (f) `shell_pid: None` with unrelated foreground PID is inconclusive (background agent could live there).
    def rpc_null_shell_fg(_s, method, params, timeout=0.4):
        if method == "session.snapshot":
            return {"snapshot": {"panes": [{"pane_id": "w1:p1"}]}}
        return {"process_info": {"pane_id": "w1:p1", "shell_pid": None, "foreground_processes": [{"pid": 888}]}}

    assert delivery._resolve_herdr_caller_pane(
        sock_home, "w1:p1", ancestors=[501, 500], anc_complete=True, rpc=rpc_null_shell_fg
    ) == ("unverifiable", "w1:p1", None)

    # (g) Malformed entry in `session.snapshot` panes list makes scan incomplete ("unknown", never "miss").
    def rpc_bad_snap_entry(_s, method, params, timeout=0.4):
        if method == "session.snapshot":
            return {"snapshot": {"panes": [{"pane_id": "w1:p1"}, {"pane_id": None}]}}
        return {"process_info": {"pane_id": "w1:p1", "shell_pid": 777}}

    assert delivery._resolve_herdr_caller_pane(
        sock_home, "w1:p1", ancestors=[501, 500], anc_complete=True, rpc=rpc_bad_snap_entry
    ) == ("unknown", None, None)

    # (h) Explicit `pane_not_found` error + snapshot timeout -> "unknown" (never stores stale `env_pane`).
    def rpc_pane_not_found_then_timeout(_s, method, params, timeout=0.4):
        if method == "pane.process_info":
            return {"_error": {"code": "pane_not_found", "message": "pane not found"}}
        return None  # session.snapshot timed out

    assert delivery._resolve_herdr_caller_pane(
        sock_home, "w1:p1", ancestors=[501, 500], anc_complete=True, rpc=rpc_pane_not_found_then_timeout
    ) == ("unknown", None, None)

    # (i) Snapshot lists `w2:p4`, which disappears (`pane_not_found`) before queried -> incomplete ("unknown", never "miss").
    def rpc_snapshot_pane_disappeared(_s, method, params, timeout=0.4):
        if method == "session.snapshot":
            return {"snapshot": {"panes": [{"pane_id": "w1:p1"}, {"pane_id": "w2:p4"}]}}
        if params.get("pane_id") == "w1:p1":
            return {"process_info": {"pane_id": "w1:p1", "shell_pid": 777}}
        return {"_error": {"code": "pane_not_found", "message": "pane not found"}}

    assert delivery._resolve_herdr_caller_pane(
        sock_home, "w1:p1", ancestors=[501, 500], anc_complete=True, rpc=rpc_snapshot_pane_disappeared
    ) == ("unknown", None, None)

    # Relative vs absolute Unix socket paths hash identically, and Windows relative resolution normalizes case/slashes.
    import os
    rel_sock = ".config/herdr/herdr.sock"
    assert delivery.format_herdr_slot("w1:p1", socket_path=rel_sock) == delivery.format_herdr_slot(
        "w1:p1", socket_path=os.path.abspath(rel_sock)
    )
    orig_realpath = os.path.realpath
    try:
        os.path.realpath = lambda p: r"C:\Users\u\.config\herdr\herdr.sock" if p == rel_sock else orig_realpath(p)
        assert delivery.format_herdr_slot("w1:p1", socket_path=rel_sock) == delivery.format_herdr_slot(
            "w1:p1", socket_path=r"C:\Users\u\.config\herdr\herdr.sock"
        )
    finally:
        os.path.realpath = orig_realpath

    # Non-UTF-8 surrogate bytes in socket path (both outside and inside sessions/<name>) produce strict UTF-8 slots.
    surr_slot = delivery.format_herdr_slot("w1:p1", socket_path="/tmp/bad-\udcff/herdr.sock")
    assert surr_slot is not None and surr_slot.startswith("herdr:default-") and surr_slot.endswith(":w1:p1")
    surr_sess_slot = delivery.format_herdr_slot("w1:p1", socket_path="/tmp/herdr/sessions/bad-\udcff/herdr.sock")
    assert surr_sess_slot is not None and surr_sess_slot.startswith("herdr:custom-") and surr_sess_slot.endswith(":w1:p1")
    surr_sess_slot.encode("utf-8")  # strictly UTF-8 encodable for SQLite
    assert delivery.format_herdr_slot("w1:\ud800", socket_path=sock_home) is None

    # Malformed pane IDs (whitespace / control chars) fall through cleanly.
    assert delivery.detect_term_slot(env={
        "HERDR_PANE_ID": "w1:p1 bad",
        "HERDR_SOCKET_PATH": sock_home,
        "ITERM_SESSION_ID": "w0t0p0:FALLBACK-UUID",
    }) == "iterm:FALLBACK-UUID"
    assert delivery.detect_term_slot(env={"HERDR_PANE_ID": "w1:p1\nbad", "HERDR_SOCKET_PATH": sock_home}) is None


def test_herdr_mux_slot_map_nesting_both_directions():
    sock = "/Users/u/.config/herdr/herdr.sock"
    hslot = delivery.format_herdr_slot("w1:p1", socket_path=sock)
    # 1) herdr inside tmux: tmux root 100 -> herdr-server 150 -> herdr pane shell 200 -> claude 201
    procs_herdr_in_tmux = [
        (100, 1, 100, "-zsh"),
        (150, 100, 95, "herdr server"),
        (200, 150, 90, "-zsh"),
        (201, 200, 80, "claude"),
    ]
    m1 = ops._mux_slot_map(procs=procs_herdr_in_tmux, run_tmux=lambda: "100\touter:0.0\n",
                           query_herdr=lambda: [(200, hslot)])
    assert m1[201] == hslot
    assert m1[100] == "tmux:outer:0.0"

    # 2) tmux inside herdr: herdr root 100 -> tmux-server 150 -> tmux pane shell 200 -> claude 201
    procs_tmux_in_herdr = [
        (100, 1, 100, "-zsh"),
        (150, 100, 95, "tmux"),
        (200, 150, 90, "-zsh"),
        (201, 200, 80, "claude"),
    ]
    m2 = ops._mux_slot_map(procs=procs_tmux_in_herdr, run_tmux=lambda: "200\tinner:0.0\n",
                           query_herdr=lambda: [(100, hslot)])
    assert m2[201] == "tmux:inner:0.0"
    assert m2[100] == hslot

    # 3) Unresolved inner Herdr inside tmux (Herdr scan timed out/empty): stop at `herdr server` boundary!
    m3, b3 = ops._mux_slot_map(procs=procs_herdr_in_tmux, run_tmux=lambda: "100\touter:0.0\n",
                               query_herdr=lambda: [], return_blocked=True)
    assert 201 not in m3 and 201 in b3
    assert m3[100] == "tmux:outer:0.0"

    # 4) Unresolved inner tmux inside Herdr (tmux query failed): stop at `tmux` boundary!
    m4, b4 = ops._mux_slot_map(procs=procs_tmux_in_herdr, run_tmux=lambda: "",
                               query_herdr=lambda: [(100, hslot)], return_blocked=True)
    assert 201 not in m4 and 201 in b4
    assert m4[100] == hslot

    # 5) `tmux new-window 'herdr server'` where outer tmux root PID 100 IS itself `herdr`:
    #    unresolved inner Herdr MUST stop at 100 before assigning outer tmux slot!
    procs_exec_herdr = [
        (100, 1, 100, "/opt/homebrew/bin/herdr server"),
        (200, 100, 90, "-zsh"),
        (201, 200, 80, "claude"),
    ]
    m5, b5 = ops._mux_slot_map(procs=procs_exec_herdr, run_tmux=lambda: "100\touter:0.0\n",
                               query_herdr=lambda: [], return_blocked=True)
    assert 201 not in m5 and 201 in b5

    # 5b) Executable path containing spaces (`/Users/Some Body/bin/herdr server`) is recognised as a mux boundary,
    #     while wrappers/scripts taking relative or absolute herdr/tmux arguments are NOT.
    assert ops._is_mux_boundary("/Users/Some Body/bin/herdr server") is True
    assert ops._is_mux_boundary("/usr/bin/claude /tmp/herdr") is False
    assert ops._is_mux_boundary("/bin/bash ./herdr-launch.sh") is False
    assert ops._is_mux_boundary("/bin/zsh scripts/tmux") is False
    assert ops._is_mux_boundary("/opt/homebrew/bin/python3.12 tools/herdr-launch") is False
    assert ops._is_mux_boundary("/opt/homebrew/bin/uv run tools/herdr") is False
    procs_space_herdr = [
        (100, 1, 100, "-zsh"),
        (150, 100, 95, "/Users/Some Body/bin/herdr server"),
        (200, 150, 90, "-zsh"),
        (201, 200, 80, "claude"),
    ]
    m5b, b5b = ops._mux_slot_map(procs=procs_space_herdr, run_tmux=lambda: "100\touter:0.0\n",
                                 query_herdr=lambda: [], return_blocked=True)
    assert 201 not in m5b and 201 in b5b

    # 6) Linked/grouped tmux window (one pane PID reported under two sessions) keeps ALL aliases;
    #    remain-on-exit dead panes (`pane_dead == 1`) are filtered out.
    m6, _b6 = ops._mux_slot_map(
        procs=[(100, 1, 50, "-zsh"), (101, 100, 40, "claude"), (200, 1, 50, "-zsh"), (201, 200, 40, "claude")],
        run_tmux=lambda: "0 100 main:0.0\n0 100 linked:1.0\n1 200 dead:0.0\n",
        query_herdr=lambda: [],
        return_blocked="aliases",
    )
    assert m6[101] == ["tmux:main:0.0", "tmux:linked:1.0"]
    assert 200 not in m6 and 201 not in m6


def test_herdr_pane_map_query_and_unix_socket_recovery(bus, clock, outbox, tmp_path, monkeypatch):
    import os
    import shutil
    import socket
    import tempfile
    import threading
    import time

    if not hasattr(socket, "AF_UNIX"):
        pytest.skip("AF_UNIX not available on this platform")

    short_root = Path(tempfile.mkdtemp(prefix="hb_", dir="/tmp"))
    servers_to_close = []
    threads = []
    stop_flag = threading.Event()

    def start_custom_server(sock_path: Path, handler):
        sock_path.parent.mkdir(parents=True, exist_ok=True)
        srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        srv.bind(str(sock_path))
        srv.listen(16)
        srv.settimeout(0.05)
        servers_to_close.append(srv)

        def loop():
            while not stop_flag.is_set():
                try:
                    conn, _ = srv.accept()
                except socket.timeout:
                    continue
                except OSError:
                    break
                t_conn = threading.Thread(target=handler, args=(conn, stop_flag), daemon=True)
                t_conn.start()
                threads.append(t_conn)

        t = threading.Thread(target=loop, daemon=True)
        t.start()
        threads.append(t)

    def make_herdr_handler(panes_spec: dict[str, tuple[int, object]]):
        def handle(conn, _stop):
            with conn:
                conn.settimeout(1.0)
                raw = b""
                while b"\n" not in raw:
                    chunk = conn.recv(4096)
                    if not chunk:
                        break
                    raw += chunk
                if not raw:
                    return
                req = json.loads(raw.decode("utf-8"))
                method = req.get("method")
                if method == "session.snapshot":
                    resp = {
                        "id": req.get("id"),
                        "result": {
                            "type": "session_snapshot",
                            "snapshot": {"panes": [{"pane_id": pid} for pid in panes_spec]},
                        },
                    }
                elif method == "pane.process_info":
                    pid = req.get("params", {}).get("pane_id")
                    if pid not in panes_spec:
                        resp = {"id": req.get("id"), "error": {"message": "not found"}}
                    else:
                        sh_pid, fg_val = panes_spec[pid]
                        resp = {
                            "id": req.get("id"),
                            "result": {
                                "type": "pane_process_info",
                                "process_info": {
                                    "pane_id": pid,
                                    "shell_pid": sh_pid,
                                    "foreground_processes": fg_val,
                                },
                            },
                        }
                else:
                    resp = {"id": req.get("id"), "error": {"message": "unknown"}}
                conn.sendall((json.dumps(resp) + "\n").encode("utf-8"))
        return handle

    def silent_handler(conn, stop):
        with conn:
            stop.wait(timeout=2.0)

    def trickle_handler(conn, stop):
        with conn:
            conn.settimeout(0.5)
            try:
                conn.recv(4096)
                for _ in range(40):
                    if stop.is_set():
                        break
                    conn.sendall(b" ")
                    time.sleep(0.03)
            except OSError:
                pass

    def malformed_json_handler(conn, _stop):
        with conn:
            try:
                conn.recv(4096)
                conn.sendall(b"{not-valid-json\n")
            except OSError:
                pass

    def oversized_handler(conn, _stop):
        with conn:
            try:
                conn.recv(4096)
                conn.sendall((b"x" * 4096) + b"\n")
            except OSError:
                pass

    def deep_json_handler(conn, _stop):
        with conn:
            try:
                conn.recv(4096)
                depth = 2000
                conn.sendall((b"[" * depth) + b"0" + (b"]" * depth) + b"\n")
            except OSError:
                pass

    try:
        default_sock = short_root / "herdr.sock"
        work_sock = short_root / "sessions" / "work" / "herdr.sock"
        silent_sock = short_root / "sessions" / "a_silent" / "herdr.sock"
        trickle_sock = short_root / "sessions" / "b_trickle" / "herdr.sock"
        badjson_sock = short_root / "sessions" / "c_badjson" / "herdr.sock"
        badfields_sock = short_root / "sessions" / "d_badfields" / "herdr.sock"
        oversized_sock = short_root / "sessions" / "e_oversized" / "herdr.sock"
        deep_sock = short_root / "sessions" / "e2_deepjson" / "herdr.sock"
        dead_sock = short_root / "sessions" / "f_dead" / "herdr.sock"

        # Default server has w1:p1 (shell 300, claude 301) AND moved pane w2:p4 (shell 500, caller 501).
        start_custom_server(default_sock, make_herdr_handler({
            "w1:p1": (300, [{"pid": 300, "name": "zsh"}, {"pid": 301, "name": "claude"}]),
            "w2:p4": (500, [{"pid": 500, "name": "zsh"}, {"pid": 501, "name": "claude"}]),
        }))
        start_custom_server(work_sock, make_herdr_handler({
            "w1:p2": (400, [{"pid": 400, "name": "zsh"}]),
        }))
        start_custom_server(silent_sock, silent_handler)
        start_custom_server(trickle_sock, trickle_handler)
        start_custom_server(badjson_sock, malformed_json_handler)
        # Malformed foreground_processes=5 and bool shell_pid=True must not crash recovery.
        start_custom_server(badfields_sock, make_herdr_handler({
            "w1:p9": (True, 5),
            "w1:p10": (600, True),
        }))
        start_custom_server(oversized_sock, oversized_handler)
        start_custom_server(deep_sock, deep_json_handler)
        dead_sock.parent.mkdir(parents=True, exist_ok=True)
        ds = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        ds.bind(str(dead_sock))
        ds.close()

        # 1) Strict total RPC deadline aborts trickling server promptly (not 40 * 30ms = 1.2s).
        t0 = time.monotonic()
        assert delivery.herdr_socket_rpc(trickle_sock, "session.snapshot", {}, timeout=0.15) is None
        assert time.monotonic() - t0 < 0.6

        # 2) Oversized response over max_bytes and deeply nested JSON (RecursionError) return None cleanly.
        assert delivery.herdr_socket_rpc(oversized_sock, "session.snapshot", {}, timeout=1.0, max_bytes=1024) is None
        assert delivery.herdr_socket_rpc(deep_sock, "session.snapshot", {}, timeout=1.0) is None

        # 3) Socket owned by another UID is refused before connect.
        orig_stat = os.stat
        def fake_stat_other_uid(path, *a, **kw):
            st = orig_stat(path, *a, **kw)
            if str(path) == str(default_sock):
                return os.stat_result((st.st_mode, st.st_ino, st.st_dev, st.st_nlink,
                                       st.st_uid + 1, st.st_gid, st.st_size, st.st_atime, st.st_mtime, st.st_ctime))
            return st
        monkeypatch.setattr(os, "stat", fake_stat_other_uid)
        assert delivery.herdr_socket_rpc(default_sock, "session.snapshot", {}, timeout=0.5) is None
        monkeypatch.setattr(os, "stat", orig_stat)

        # 4) Moved-pane live resolution via Unix socket: env says stale w1:p1, caller PID 501 is in w2:p4.
        st_mv, pane_resolved, matched_pid = delivery._resolve_herdr_caller_pane(
            str(default_sock), "w1:p1", ancestors=[501, 500, 1], anc_complete=True, timeout=1.0
        )
        assert st_mv == "matched" and pane_resolved == "w2:p4" and matched_pid == 501
        # Verified miss: caller PID 9999 is not in ANY pane -> returns ("miss", None, None), NOT stale w1:p1!
        st_ms, miss_pane, miss_pid = delivery._resolve_herdr_caller_pane(
            str(default_sock), "w1:p1", ancestors=[9999, 9998, 1], anc_complete=True, timeout=1.0
        )
        assert (st_ms, miss_pane, miss_pid) == ("miss", None, None)

        # 5) _herdr_pane_map survives silent, trickling, bad-JSON, bad-field-type, and dead sockets
        #    and still discovers the healthy default and `work` sockets within per-socket budgets.
        fake_procs = [
            (300, 1, 50, "-zsh"),
            (301, 300, 40, "claude"),
            (400, 1, 50, "-zsh"),
            (401, 400, 40, "codex"),
            (600, 1, 50, "-zsh"),
        ]
        res = ops._herdr_pane_map(procs=fake_procs, herdr_dir=short_root,
                                  per_socket_timeout=0.2, total_timeout=3.0)
        want_default = delivery.format_herdr_slot("w1:p1", socket_path=str(default_sock))
        want_work = delivery.format_herdr_slot("w1:p2", socket_path=str(work_sock))
        want_badfields = delivery.format_herdr_slot("w1:p10", socket_path=str(badfields_sock))
        assert res[300] == want_default
        assert res[301] == want_default
        assert res[400] == want_work
        assert res[401] == want_work
        assert res[600] == want_badfields

        # 6) End-to-end discover_live_sessions + recover --apply rebinds gone node in herdr pane.
        monkeypatch.setattr(ops, "_tmux_root_slots", lambda run_tmux=None, **_kw: {})
        monkeypatch.setattr(ops.adapters.claude, "find_entries", lambda pred=None: [
            {"sessionId": UUID2, "pid": 301, "cwd": "/proj/api", "messagingSocketPath": "/tmp/fake.sock"},
        ])
        monkeypatch.setattr(ops.adapters.agy, "running_conversations", lambda procs=None, files_of=None, **_kw: {})
        monkeypatch.setattr(ops.adapters.codex, "running_threads", lambda procs=None, files_of=None, **_kw: {})

        live = ops.discover_live_sessions(bus, procs=fake_procs, hover_dir=tmp_path / "no-hover", herdr_dir=short_root)
        assert len(live) == 1
        assert live[0]["term_slot"] == want_default

        bus.add_node("api", "claude", UUID1, "worker", None, cwd="/proj/api", term_slot=want_default)
        r = ops.recover(bus, "user:cli", apply=True, live_sessions=live, deliver=outbox)
        assert r["rebindable"][0]["rebound"] is True
        assert bus.node("api")["native_id"] == UUID2
        # 7) Reconnected node whose pane moved updates its stored term_slot on recover --apply
        #    WITHOUT bumping `seen_at` (which Codex post-reboot liveness relies on).
        want_moved = delivery.format_herdr_slot("w2:p4", socket_path=str(default_sock))
        seen_before = bus.node("api")["seen_at"]
        clock.advance(120)
        live_moved = [{"kind": "claude", "native_id": UUID2, "cwd": "/proj/api", "pid": 501,
                       "term_slot": want_moved, "has_token": True}]
        r2 = ops.recover(bus, "user:cli", apply=True, live_sessions=live_moved, deliver=outbox)
        assert r2["reconnected"][0]["term_slot"] == want_moved
        assert "_live_term_slot" not in r2["reconnected"][0]
        assert bus.node("api")["term_slot"] == want_moved
        assert bus.node("api")["seen_at"] == seen_before

        # Also verify `_query_one_herdr_socket` adopts `process_info.pane_id` if pane moved after snapshot.
        moved_mid_sock = short_root / "sessions" / "g_movedmid" / "herdr.sock"
        def moved_mid_handler(conn, _stop):
            with conn:
                conn.settimeout(1.0)
                raw = b""
                while b"\n" not in raw:
                    chunk = conn.recv(4096)
                    if not chunk:
                        break
                    raw += chunk
                if not raw:
                    return
                req = json.loads(raw.decode("utf-8"))
                if req.get("method") == "session.snapshot":
                    resp = {"id": req.get("id"), "result": {"snapshot": {"panes": [{"pane_id": "w1:p1"}]}}}
                else:
                    resp = {"id": req.get("id"), "result": {"process_info": {"pane_id": "w9:p9", "shell_pid": 777}}}
                conn.sendall((json.dumps(resp) + "\n").encode("utf-8"))
        start_custom_server(moved_mid_sock, moved_mid_handler)
        mid_map = ops._query_one_herdr_socket(moved_mid_sock, per_sock=1.0, total_deadline=time.monotonic() + 2.0)
        assert mid_map == {777: delivery.format_herdr_slot("w9:p9", socket_path=str(moved_mid_sock))}

        # 8) Reconnected node with stored `herdr:` anchor is NEVER downgraded to hover `iterm:` (and reports stored slot),
        #    while a verified move to a plain tmux pane refreshes cleanly.
        live_hover_only = [{"kind": "claude", "native_id": UUID2, "cwd": "/proj/api", "pid": 501,
                            "term_slot": "iterm:SHARED-OUTER-TAB", "has_token": True}]
        r_hov = ops.recover(bus, "user:cli", apply=True, live_sessions=live_hover_only, deliver=outbox)
        assert bus.node("api")["term_slot"] == want_moved
        assert r_hov["reconnected"][0]["term_slot"] == want_moved

        live_verified_tmux = [{"kind": "claude", "native_id": UUID2, "cwd": "/proj/api", "pid": 501,
                               "term_slot": "tmux:moved:0.1", "has_token": True}]
        ops.recover(bus, "user:cli", apply=True, live_sessions=live_verified_tmux, deliver=outbox)
        assert bus.node("api")["term_slot"] == "tmux:moved:0.1"
        # Restore want_moved before concurrent CAS test.
        bus.db.execute("UPDATE nodes SET term_slot=? WHERE name='api'", (want_moved,))
        bus.db.commit()

        # 8b) Concurrent join updating OR clearing `term_slot` between planning and apply is NOT overwritten by recover,
        #     and `r["term_slot"]` reflects the DB value even when cleared to `None`.
        want_concurrent = delivery.format_herdr_slot("w3:p9", socket_path=str(default_sock))
        want_stale_obs = delivery.format_herdr_slot("w1:p1", socket_path=str(default_sock))
        orig_node_fn = bus.node
        raced = []
        def node_concurrent_slot_move(name):
            if not raced and name == "api":
                raced.append(True)
                bus.db.execute("UPDATE nodes SET term_slot=? WHERE name=?", (want_concurrent, "api"))
            return orig_node_fn(name)
        monkeypatch.setattr(bus, "node", node_concurrent_slot_move)
        live_stale = [{"kind": "claude", "native_id": UUID2, "cwd": "/proj/api", "pid": 501,
                       "term_slot": want_stale_obs, "has_token": True}]
        ops.recover(bus, "user:cli", apply=True, live_sessions=live_stale, deliver=outbox)
        monkeypatch.setattr(bus, "node", orig_node_fn)
        assert bus.node("api")["term_slot"] == want_concurrent

        raced_clear = []
        def node_concurrent_slot_clear(name):
            if not raced_clear and name == "api":
                raced_clear.append(True)
                bus.db.execute("UPDATE nodes SET term_slot=NULL WHERE name=?", ("api",))
            return orig_node_fn(name)
        monkeypatch.setattr(bus, "node", node_concurrent_slot_clear)
        r_clr = ops.recover(bus, "user:cli", apply=True, live_sessions=live_stale, deliver=outbox)
        monkeypatch.setattr(bus, "node", orig_node_fn)
        assert bus.node("api")["term_slot"] is None
        assert r_clr["reconnected"][0]["term_slot"] is None
        bus.db.execute("UPDATE nodes SET term_slot=? WHERE name='api'", (want_concurrent,))
        bus.db.commit()
        # Concurrent slot move on a gone node between planning and rebind skips the stale rebind!
        bus.add_node("rbrec", "claude", "cccccccc-cccc-4ccc-8ccc-ccccccccccc1", "worker", None,
                     cwd="/proj/rb", term_slot=want_stale_obs)
        raced_rb = []
        def node_concurrent_rebind_slot(name):
            if not raced_rb and name == "rbrec":
                raced_rb.append(True)
                bus.db.execute("UPDATE nodes SET term_slot=? WHERE name=?", (want_concurrent, "rbrec"))
            return orig_node_fn(name)
        monkeypatch.setattr(bus, "node", node_concurrent_rebind_slot)
        r_rbr = ops.recover(bus, "user:cli", apply=True, live_sessions=[
            {"kind": "claude", "native_id": "cccccccc-cccc-4ccc-8ccc-ccccccccccc2", "cwd": "/proj/rb",
             "pid": 599, "term_slot": want_stale_obs, "has_token": True},
        ], deliver=outbox)
        monkeypatch.setattr(bus, "node", orig_node_fn)
        assert bus.node("rbrec")["native_id"] == "cccccccc-cccc-4ccc-8ccc-ccccccccccc1"
        assert bus.node("rbrec")["term_slot"] == want_concurrent
        assert r_rbr["rebindable"][0]["rebound"] is False

        # 8c) Reconnected node stored as `tmux:` CAN upgrade to verified `herdr:`, while `iterm:` is NOT overwritten by stale `iterm:`.
        bus.add_node("t2h", "claude", UUID3, "worker", None, cwd="/proj/api", term_slot="tmux:old:0.0")
        bus.add_node("itkeep", "claude", UUID4, "worker", None, cwd="/proj/api", term_slot="iterm:NEW-TAB")
        live_mix = [
            {"kind": "claude", "native_id": UUID3, "cwd": "/proj/api", "pid": 502, "term_slot": want_moved, "has_token": True},
            {"kind": "claude", "native_id": UUID4, "cwd": "/proj/api", "pid": 503, "term_slot": "iterm:STALE-HOVER", "has_token": True},
        ]
        ops.recover(bus, "user:cli", apply=True, live_sessions=live_mix, deliver=outbox)
        assert bus.node("t2h")["term_slot"] == want_moved
        assert bus.node("itkeep")["term_slot"] == "iterm:NEW-TAB"

        # 8d) Linked/grouped tmux window:
        #     - Reconnected node keeps its valid alias (`tmux:main:0.0`) instead of switching to `tmux:side:1.0`.
        #     - Rebind matches a single gone node stored under ANY alias (`tmux:main:0.0`), while two gone nodes
        #       stored under different aliases of the same linked pane are rejected as ambiguous!
        bus.add_node("linked", "claude", UUID5, "worker", None, cwd="/proj/api", term_slot="tmux:main:0.0")
        live_linked = [{"kind": "claude", "native_id": UUID5, "cwd": "/proj/api", "pid": 504,
                        "term_slot": "tmux:side:1.0", "term_slots": ["tmux:main:0.0", "tmux:side:1.0"], "has_token": True}]
        ops.recover(bus, "user:cli", apply=True, live_sessions=live_linked, deliver=outbox)
        assert bus.node("linked")["term_slot"] == "tmux:main:0.0"

        # Single gone node stored as first alias rebinds cleanly to a fresh session in the linked pane.
        uuid_fresh_link = "77777777-7777-4777-8777-777777777777"
        live_rebind_link = [{"kind": "claude", "native_id": uuid_fresh_link, "cwd": "/proj/api", "pid": 505,
                             "term_slot": "tmux:side:1.0", "term_slots": ["tmux:main:0.0", "tmux:side:1.0"], "has_token": True}]
        r_link = ops.recover(bus, "user:cli", apply=True, live_sessions=live_rebind_link, deliver=outbox)
        assert len(r_link["rebindable"]) == 1 and r_link["rebindable"][0]["rebound"] is True
        assert bus.node("linked")["native_id"] == uuid_fresh_link

        # Two gone nodes matching two aliases of the same linked pane -> ambiguous, NEITHER steals the fresh session!
        bus.add_node("link_a", "claude", "88888888-8888-4888-8888-888888888881", "worker", None,
                     cwd="/proj/link", term_slot="tmux:grpA:0.0")
        bus.add_node("link_b", "claude", "88888888-8888-4888-8888-888888888882", "worker", None,
                     cwd="/proj/link", term_slot="tmux:grpB:0.0")
        live_two_gone = [{"kind": "claude", "native_id": "88888888-8888-4888-8888-888888888883", "cwd": "/proj/link",
                          "pid": 506, "term_slot": "tmux:grpB:0.0",
                          "term_slots": ["tmux:grpA:0.0", "tmux:grpB:0.0"], "has_token": True}]
        r_amb = ops.recover(bus, "user:cli", apply=True, live_sessions=live_two_gone, deliver=outbox)
        assert r_amb["rebindable"] == []
        assert bus.node("link_a")["native_id"] == "88888888-8888-4888-8888-888888888881"
        assert bus.node("link_b")["native_id"] == "88888888-8888-4888-8888-888888888882"

        # 8e) Dedicated `agy server start` (even with 1 conversation!), quoted/spaced paths, `_ExeOnlyStr`,
        #     `codex app-server`, AND multi-lock agy PIDs are excluded from mux slots.
        #     Prompt text containing "server" or "--hub" is NOT misclassified as a shared server.
        from agent_bus.oslayer.windows import _ExeOnlyStr
        assert delivery.is_shared_agy_server_cmd("/usr/local/bin/agy server start") is True
        assert delivery.is_shared_agy_server_cmd("/Users/Some Body/bin/agy server start") is True
        assert delivery.is_shared_agy_server_cmd(r'"C:\Program Files\agy.exe" server run') is True
        assert delivery.is_shared_agy_server_cmd("agy --profile default server run") is True
        assert delivery.is_shared_agy_server_cmd("node /usr/local/bin/agy server start") is True
        assert delivery.is_shared_agy_server_cmd("agy --hub") is True
        assert delivery.is_shared_agy_server_cmd("agy -hub") is True
        assert delivery.is_shared_agy_server_cmd(["agy", "-i", "hello", "--hub"]) is True
        assert delivery.is_shared_agy_server_cmd(["agy", "-i", "hello", "-hub"]) is True
        assert delivery.is_shared_agy_server_cmd(["agy", "-i", "", "--hub"]) is True
        assert delivery.is_shared_agy_server_cmd(["agy", "-r", "--hub"]) is True
        assert delivery.is_shared_agy_server_cmd(["agy", "-p", "check --hub status"]) is False
        assert delivery._classify_agy_cmd("agy -i hello --hub") == "unknown"
        assert delivery._classify_agy_cmd("/Users/Some Body/bin/agy -i don't stop") == "single"
        assert delivery._classify_agy_cmd("/Users/O'Brien/bin/agy --resume " + UUID1) == "single"
        assert delivery._classify_codex_cmd("/Users/Some Body/bin/codex fix the user's bug") == "single"
        assert delivery._classify_codex_cmd(["codex", "--env", "work", "app-server"]) == "shared"
        assert delivery._classify_codex_cmd(["codex", "--remote", "ws://127.0.0.1:9", "app-server"]) == "shared"
        assert delivery.is_shared_agy_server_cmd("agy --model gemini --hub=true") is True
        assert delivery.is_shared_agy_server_cmd("agy --hub=false") is False
        assert delivery.is_shared_agy_server_cmd("agy --resume " + UUID1) is False
        assert delivery.is_shared_agy_server_cmd("agy -i fix the server tests") is False
        assert delivery.is_shared_agy_server_cmd("agy -p check --hub status") is False
        assert delivery.is_shared_agy_server_cmd("agy --agent server") is False
        assert delivery.is_shared_agy_server_cmd("agy fix the server") is False
        assert delivery.is_shared_agy_server_cmd("claude -p agy server start") is False
        assert delivery._classify_agy_cmd("/Users/Some Body/bin/claude /tmp/agy server start") == "unknown"
        assert delivery._classify_agy_cmd(_ExeOnlyStr(r"C:\Program Files\agy.exe")) == "unknown"
        assert delivery._is_shared_agy_pid(303, procs=[(303, 1, 10, _ExeOnlyStr(r"C:\Program Files\agy.exe"))]) is True
        assert delivery.is_shared_codex_server_cmd("codex app-server --listen stdio://") is True
        assert delivery.is_shared_codex_server_cmd("codex -m gpt-6.3-astra app-server") is True
        assert delivery.is_shared_codex_server_cmd("codex --enable multi_agent app-server") is True
        assert delivery.is_shared_codex_server_cmd("codex -m gpt-6.3-astra exec test") is False
        assert delivery._classify_codex_cmd(_ExeOnlyStr(r"C:\Program Files\codex.exe")) == "unknown"
        # Flattened `ps` output with spaces inside value-flag args is classified as `unknown` (never `single`),
        # while exact argv list classifies precisely!
        assert delivery._classify_codex_cmd("codex -C /Users/Some Body app-server") == "unknown"
        assert delivery._classify_codex_cmd(["codex", "-C", "/Users/Some Body", "app-server"]) == "shared"
        assert delivery._classify_codex_cmd("codex -C /Users/Some Body exec test") == "single"
        assert delivery._classify_agy_cmd("agy --project Some Project --hub") == "unknown"
        assert delivery._classify_agy_cmd(["agy", "--project", "Some Project", "--hub"]) == "shared"
        assert delivery._classify_agy_cmd("agy --model gemini -i fix the server tests") == "single"
        # Multi-conversation agy TUI holding >1 presence lock is classified as `multi` (omits slot without clearing)!
        assert delivery._agy_pid_server_state(
            304, procs=[(304, 1, 10, "agy")],
            files_of=lambda _p: [f"/u/.gemini/antigravity-cli/presence/{UUID1}.lock",
                                 f"/u/.gemini/antigravity-cli/presence/{UUID2}.lock"],
        ) == "multi"
        assert delivery._agy_pid_server_state(
            304, procs=[(304, 1, 10, "agy")],
            files_of=lambda _p: [f"/u/.gemini/antigravity-cli/presence/{UUID1}.lock"],
        ) == "single"
        # `_detect_term_slot_status` distinguishes clearable (plain terminal / disproved mux), transient tmux failure,
        # and unverified Herdr env fallback (which must NOT overwrite a conflicting verified anchor on re-join).
        assert delivery._detect_term_slot_status(env={}) == (None, True, False)
        assert delivery._detect_term_slot_status(
            env={"HERDR_PANE_ID": "w1:p1", "HERDR_SOCKET_PATH": str(default_sock)},
            resolve_herdr=lambda _s, _p: ("miss", None, None),
        ) == (None, True, False)
        # Disproved outer Herdr env while running inside an unresolved inner tmux (stripped TMUX) must NOT clear anchor!
        assert delivery._detect_term_slot_status(
            env={"HERDR_PANE_ID": "w1:p1", "HERDR_SOCKET_PATH": str(default_sock)},
            resolve_herdr=lambda _s, _p: ("miss", None, None),
            chain=[(500, "claude"), (400, "zsh"), (300, "tmux: server")],
        ) == (None, False, False)
        # Incomplete ancestry with unknown tmux_pid on POSIX returns unverified=True.
        assert delivery._detect_term_slot_status(
            env={"TMUX": "/tmp/tmux/default,1,0", "TMUX_PANE": "%4"},
            run_tmux=lambda _p: (200, "dev:0.1"),
            chain=[],
        ) == ("tmux:dev:0.1", False, True)
        assert delivery._detect_term_slot_status(
            env={"HERDR_PANE_ID": "w1:p1", "HERDR_SOCKET_PATH": str(default_sock)},
            resolve_herdr=lambda _s, _p: ("unverifiable", "w1:p1", None),
        ) == (want_default, False, True)
        # Incomplete moved-pane scan ("unknown") — even alongside a disproved outer TMUX_PANE —
        # and stripped env inside tmux/iTerm2 must NOT clear a verified anchor!
        assert delivery._detect_term_slot_status(
            env={"HERDR_PANE_ID": "w1:p1", "HERDR_SOCKET_PATH": str(default_sock)},
            resolve_herdr=lambda _s, _p: ("unknown", None, None),
        ) == (None, False, False)
        assert delivery._detect_term_slot_status(
            env={"TMUX": "/tmp/tmux/default,1,0", "TMUX_PANE": "%1",
                 "HERDR_PANE_ID": "w1:p1", "HERDR_SOCKET_PATH": str(default_sock)},
            run_tmux=lambda _p: (999, "outer:0.0"),
            resolve_herdr=lambda _s, _p: ("unknown", None, None),
            chain=[(500, "claude"), (400, "zsh")],
        ) == (None, False, False)
        assert delivery._detect_term_slot_status(
            env={}, chain=[(400, "codex"), (300, "zsh"), (200, "tmux: server")],
        ) == (None, False, False)
        assert delivery._detect_term_slot_status(
            env={}, chain=[(400, "codex"), (300, "zsh"), (200, "iTerm2")],
        ) == (None, False, False)
        assert delivery._detect_term_slot_status(
            env={"ITERM_SESSION_ID": "w0t0p0:OUTER"}, chain=[(400, "codex"), (300, "zsh"), (200, "tmux: server")],
        ) == (None, False, False)
        # Exact kernel argv (`_classify_pid_cmd`) corrects flattened `ps` false positives like
        # `codex -m gpt-5 "app-server fails"` and `agy --add-dir "/Users/me/web server"`.
        orig_proc_argv_c = delivery._read_proc_argv
        try:
            monkeypatch.setattr(
                delivery, "_read_proc_argv",
                lambda p: ["codex", "-m", "gpt-5", "app-server fails on startup"] if p == 8801 else (
                    ["agy", "--add-dir", "/Users/me/web server"] if p == 8802 else None
                ),
            )
            assert delivery._classify_pid_cmd(8801, "codex -m gpt-5 app-server fails on startup", delivery._classify_codex_cmd) == "single"
            assert delivery._classify_pid_cmd(8802, "agy --add-dir /Users/me/web server", delivery._classify_agy_cmd) == "single"
        finally:
            monkeypatch.setattr(delivery, "_read_proc_argv", orig_proc_argv_c)
        # Malformed `pane.process_info` PID fields (like `badfields_sock`) flag `incomplete=True` so recovery warns!
        bf_res, bf_inc = ops._query_one_herdr_socket(badfields_sock, 0.5, time.monotonic() + 1.0, return_incomplete=True)
        assert 600 in bf_res and bf_inc is True
        assert delivery._detect_term_slot_status(
            env={"TMUX": "/tmp/tmux/default,1,0", "TMUX_PANE": "%1"},
            run_tmux=lambda _p: None,
            chain=[(500, "claude"), (400, "zsh")],
        ) == (None, False, False)
        assert delivery._detect_term_slot_status(
            env={"TMUX": "/tmp/tmux/default,1,0", "TMUX_PANE": "%1"},
            run_tmux=lambda _p: (999, "other:0.0"),
            chain=[(500, "claude"), (400, "zsh")],
        ) == (None, True, False)
        # Re-join with `term_slot_unverified=True` preserves a conflicting verified anchor stored on `me`,
        # AND automatic `--take-over` (without NAME) skips unverified slots!
        bus.add_node("keepver", "claude", "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbb1", "worker", None,
                     cwd="/proj/v", term_slot=want_moved)
        ops.join(bus, {**_ident("claude", "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbb1", cwd="/proj/v",
                                term_slot=want_default), "term_slot_unverified": True},
                 name="keepver", lead="none", deliver=outbox)
        assert bus.node("keepver")["term_slot"] == want_moved
        orig_alive = ops._alive
        monkeypatch.setattr(ops, "_alive", lambda _b, n: False if n["name"] == "keepver" else orig_alive(_b, n))
        with pytest.raises(BusError, match="terminal slot unverified"):
            ops.join(
                bus, {**_ident("claude", "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbb9", cwd="/proj/v",
                               term_slot=want_moved), "term_slot_unverified": True},
                name=None, lead="none", take_over=True, deliver=outbox,
            )
        monkeypatch.setattr(ops, "_alive", orig_alive)
        assert bus.node_by_native("claude", "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbb9") is None
        # Fresh normal join (without `--take-over`) with `term_slot_unverified=True` does NOT store the unverified slot.
        r_unv_new = ops.join(
            bus, {**_ident("claude", "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbb9", cwd="/proj/v",
                           term_slot=want_moved), "term_slot_unverified": True},
            name=None, lead="none", take_over=False, deliver=outbox,
        )
        assert bus.node(r_unv_new["node"]["name"])["term_slot"] is None
        # Reconnected node with stored `term_slot=None` and only a hover `iterm:` hint reports `term_slot=None` (matches DB).
        bus.add_node("nullslot", "claude", "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbb2", "worker", None,
                     cwd="/proj/v", term_slot=None)
        r_null = ops.recover(bus, "user:cli", apply=True, live_sessions=[
            {"kind": "claude", "native_id": "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbb2", "cwd": "/proj/v",
             "pid": 888, "term_slot": "iterm:UNSAVED-HOVER", "has_token": True},
        ], deliver=outbox)
        null_rec = [x for x in r_null["reconnected"] if x["name"] == "nullslot"][0]
        assert null_rec["term_slot"] is None and bus.node("nullslot")["term_slot"] is None
        # Dead socket (ECONNREFUSED) is NOT reported as an incomplete scan!
        dead_only_dir = tmp_path / "dead_herdr"
        dead_only_dir.mkdir()
        ds_only = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        ds_only_path = short_root / "dead_only.sock"
        ds_only.bind(str(ds_only_path))
        ds_only.close()
        dead_res, dead_inc = ops._query_one_herdr_socket(ds_only_path, 0.5, time.monotonic() + 1.0, return_incomplete=True)
        assert dead_res == {} and dead_inc is False
        # LRU eviction keeps most recently joined socket AND retains temporarily absent sockets across staggered reboots!
        lru_bus = Bus(root=tmp_path / "lru_bus", settings=Settings(), now=clock)
        try:
            sock_a = short_root / "stagger_a.sock"
            sock_b = short_root / "stagger_b.sock"
            sock_a.write_text("", encoding="utf-8")
            sock_b.write_text("", encoding="utf-8")
            ops._remember_herdr_socket(lru_bus, "herdr:srvA:w1:p1", str(sock_a))
            ops._remember_herdr_socket(lru_bus, "herdr:srvB:w1:p1", str(sock_b))
            sock_b.unlink()  # B has not started yet after reboot
            ops._remember_herdr_socket(lru_bus, "herdr:srvA:w1:p1", str(sock_a))  # A joins first
            assert str(sock_b) in [str(p) for p in ops._saved_herdr_sockets(lru_bus)]
            # Now test 32-entry LRU cap.
            for idx in range(1, 32):
                ops._remember_herdr_socket(lru_bus, f"herdr:z{idx:02d}:w1:p1", str(tmp_path / f"s_{idx:02d}.sock"))
            ops._remember_herdr_socket(lru_bus, "herdr:srvA:w1:p1", str(sock_a))
            ops._remember_herdr_socket(lru_bus, "herdr:z32:w1:p1", str(tmp_path / "s_32.sock"))
            saved_lru = json.loads(lru_bus.meta_get("herdr_sockets"))
            assert len(saved_lru) == 32 and "srvA" in saved_lru and "srvB" not in saved_lru
        finally:
            lru_bus.close()
        assert ops._is_mux_boundary(r'"C:\Program Files\herdr\herdr.exe" server') is True
        # `_is_shared_agy_pid` falls back to `oslayer.process_list()` when `ps` is unavailable,
        # and conservatively treats uninspectable PIDs (`process_list()` -> None) as shared/unverified.
        assert delivery._is_shared_agy_pid(301, procs=[(301, 1, 10, "/usr/local/bin/agy server start")]) is True
        assert delivery._is_shared_agy_pid(302, procs=[(302, 1, 10, "/usr/local/bin/agy -i fix the server")]) is False
        assert delivery._is_shared_agy_pid(999, procs=[]) is True
        orig_ps_bin = delivery.oslayer.posix._ps_bin
        orig_plist = delivery.oslayer.process_list
        orig_proc_argv = delivery._read_proc_argv
        try:
            monkeypatch.setattr(delivery, "_read_proc_argv", lambda _pid: None)
            monkeypatch.setattr(delivery.oslayer.posix, "_ps_bin", lambda: "/nonexistent/ps")
            monkeypatch.setattr(delivery.oslayer, "process_list",
                                lambda: [(302, 1, 10, "agy --resume abc"), (301, 1, 10, "agy server run")])
            assert delivery._is_shared_agy_pid(301) is True
            assert delivery._is_shared_agy_pid(302) is False
            monkeypatch.setattr(delivery.oslayer, "process_list", lambda: None)
            assert delivery._is_shared_agy_pid(302) is True
        finally:
            monkeypatch.setattr(delivery, "_read_proc_argv", orig_proc_argv)
            monkeypatch.setattr(delivery.oslayer.posix, "_ps_bin", orig_ps_bin)
            monkeypatch.setattr(delivery.oslayer, "process_list", orig_plist)

        monkeypatch.setattr(ops.adapters.claude, "find_entries", lambda pred=None: [])
        monkeypatch.setattr(ops.adapters.agy, "running_conversations", lambda procs=None, files_of=None, **_kw: {
            UUID1: 301,  # single chat on dedicated `agy server start` PID 301 in herdr pane w1:p1
        })
        monkeypatch.setattr(ops.adapters.agy, "daemon_for_pid", lambda _pid: {"httpPort": 12345})
        procs_agy_srv = [(300, 1, 50, "-zsh"), (301, 300, 40, "/usr/local/bin/agy server start")]
        live_srv_agy = ops.discover_live_sessions(bus, procs=procs_agy_srv, hover_dir=tmp_path / "no-hover", herdr_dir=short_root)
        assert len(live_srv_agy) == 1 and live_srv_agy[0]["term_slot"] is None
        # Also when `oslayer.process_list()` fails (`procs=None`), an unverified `agy` PID matching a Herdr
        # foreground PID must NOT receive the Herdr pane slot!
        monkeypatch.setattr(ops.oslayer, "process_list", lambda: None)
        live_unk_agy = ops.discover_live_sessions(bus, procs=None, hover_dir=tmp_path / "no-hover", herdr_dir=short_root)
        assert len(live_unk_agy) == 1 and live_unk_agy[0]["term_slot"] is None
        monkeypatch.setattr(ops.oslayer, "process_list", orig_plist)

        # Stale agy `.env` PID superseded by active lock owner PID; AND Claude PID absent from `procs` snapshot
        # must NOT receive hover `iterm:` fallback!
        stale_env = bus.root / "agy" / f"{UUID1}.env"
        stale_env.parent.mkdir(parents=True, exist_ok=True)
        stale_env.write_text("PID=301\nHTTP_PORT=12345\nCSRF=tok\n", encoding="utf-8")
        monkeypatch.setattr(ops.adapters.agy, "token_alive", lambda _v: True)
        monkeypatch.setattr(ops.adapters.agy, "running_conversations", lambda procs=None, files_of=None, **_kw: {
            UUID1: 401,  # actively locked by PID 401 (in work_sock w1:p2), NOT stale `.env` PID 301!
        })
        procs_resumed_agy = [(300, 1, 50, "-zsh"), (301, 300, 40, "agy"), (400, 1, 50, "-zsh"), (401, 400, 40, "agy")]
        live_res_agy = ops.discover_live_sessions(
            bus, procs=procs_resumed_agy,
            files_of=lambda p: [f"/u/.gemini/antigravity-cli/presence/{UUID1}.lock"] if p == 401 else [],
            hover_dir=tmp_path / "no-hover", herdr_dir=short_root,
        )
        # Active lock owner 401 supersedes stale `.env` PID 301 for slot discovery AND marks has_token=False so
        # recovery routes to `needs_token` rather than delivering to stale PID 301!
        assert len(live_res_agy) == 1 and live_res_agy[0]["pid"] == 401
        assert live_res_agy[0]["term_slot"] == want_work and live_res_agy[0]["has_token"] is False
        # Inactive conversation A (`UUID1.env` with PID 301) while PID 301 holds a lock ONLY for conversation B (`UUID2`)
        # must NOT receive PID 301's Herdr pane slot!
        monkeypatch.setattr(ops.adapters.agy, "running_conversations", lambda procs=None, files_of=None, **_kw: {
            UUID2: 301,  # PID 301 switched from UUID1 to UUID2
        })
        live_switched = ops.discover_live_sessions(
            bus, procs=procs_resumed_agy,
            files_of=lambda p: [f"/u/.gemini/antigravity-cli/presence/{UUID2}.lock"] if p == 301 else [],
            hover_dir=tmp_path / "no-hover", herdr_dir=short_root,
        )
        by_agy = {s["native_id"]: s for s in live_switched}
        assert by_agy[UUID1]["term_slot"] is None and by_agy[UUID2]["term_slot"] == want_default
        stale_env.unlink()

        # Claude session started after `procs` snapshot (PID 9876 absent from `procs`) skips hover fallback.
        hov_dir = tmp_path / "hov_race"
        (hov_dir / "state").mkdir(parents=True)
        (hov_dir / "state" / "tab.json").write_text(
            json.dumps({"agent": "claude", "agent_session": UUID5, "iterm": "w0t0p0:OUTER-TAB", "cwd": "/proj", "state": "idle"}),
            encoding="utf-8",
        )
        monkeypatch.setattr(ops.adapters.agy, "running_conversations", lambda procs=None, files_of=None, **_kw: {})
        monkeypatch.setattr(ops.adapters.claude, "find_entries", lambda pred=None: [
            {"sessionId": UUID5, "pid": 9876, "cwd": "/proj", "messagingSocketPath": "/tmp/c.sock"},
        ])
        live_raced = ops.discover_live_sessions(bus, procs=[(300, 1, 50, "-zsh")], hover_dir=hov_dir, herdr_dir=short_root)
        assert len(live_raced) == 1 and live_raced[0]["term_slot"] is None
        monkeypatch.setattr(ops.adapters.claude, "find_entries", lambda pred=None: [])

        # Custom Herdr socket path saved on join is rediscovered by `discover_live_sessions` even without HERDR_SOCKET_PATH!
        custom_sock = short_root / "custom_dir" / "custom.sock"
        start_custom_server(custom_sock, make_herdr_handler({
            "w5:p1": (700, [{"pid": 700, "name": "zsh"}, {"pid": 701, "name": "claude"}]),
        }))
        want_custom = delivery.format_herdr_slot("w5:p1", socket_path=str(custom_sock))
        ops._remember_herdr_socket(bus, want_custom, str(custom_sock))
        monkeypatch.setattr(ops.adapters.claude, "find_entries", lambda pred=None: [
            {"sessionId": UUID5, "pid": 701, "cwd": "/proj", "messagingSocketPath": "/tmp/c.sock"},
        ])
        # Use an empty herdr_dir so custom_sock can ONLY be found via saved bus metadata!
        empty_hdir = tmp_path / "empty_herdr"
        empty_hdir.mkdir()
        warns: list[str] = []
        live_cust = ops.discover_live_sessions(
            bus, procs=[(700, 1, 50, "-zsh"), (701, 700, 40, "claude")],
            hover_dir=tmp_path / "no-hover", herdr_dir=empty_hdir, warnings_out=warns,
        )
        assert len(live_cust) == 1 and live_cust[0]["term_slot"] == want_custom and warns == []
        # Partial/incomplete Herdr scan (silent_sock in short_root) surfaces a warning instead of silent truncation!
        warns_inc: list[str] = []
        ops.discover_live_sessions(bus, procs=[(700, 1, 50, "-zsh")], hover_dir=tmp_path / "no-hover",
                                   herdr_dir=short_root, warnings_out=warns_inc)
        assert len(warns_inc) == 1 and "herdr scan incomplete" in warns_inc[0]
        monkeypatch.setattr(ops.adapters.claude, "find_entries", lambda pred=None: [])

        # 8g) `ops.join --take-over` matches linked tmux aliases (preserving stored alias on BOTH takeover and rejoin;
        #     2 gone nodes under different aliases ambiguous), and clears dead node's stale `term_slot` when none detected.
        monkeypatch.setattr(ops, "_tmux_root_slots", lambda run_tmux=None, **_kw: {999: ["tmux:grp1:0.0", "tmux:grp2:1.0"]})
        monkeypatch.setattr(ops, "_alive", lambda _b, n: False)
        bus.add_node("grpnode", "claude", "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa1", "worker", None,
                     cwd="/proj/grp", term_slot="tmux:grp1:0.0")
        rj = ops.join(bus, _ident("claude", "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa2", cwd="/proj/grp",
                                  term_slot="tmux:grp2:1.0"), name=None, lead="none", take_over=True, deliver=outbox)
        assert rj["address"] == "@grpnode" and rj["took_over"] is True
        # Linked-window takeover preserves the surviving `tmux:grp1:0.0` alias instead of replacing with `tmux:grp2:1.0`.
        assert bus.node("grpnode")["term_slot"] == "tmux:grp1:0.0"
        # Same-session rejoin through a linked window (`me`) also preserves `tmux:grp1:0.0`.
        ops.join(bus, _ident("claude", "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa2", cwd="/proj/grp",
                             term_slot="tmux:grp2:1.0"), name="grpnode", lead="none", deliver=outbox)
        assert bus.node("grpnode")["term_slot"] == "tmux:grp1:0.0"
        # Explicit take-over with no term_slot clears the dead node's stale term_slot.
        rj_clr = ops.join(bus, _ident("claude", "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa9", cwd="/proj/grp",
                                      term_slot=None), name="grpnode", lead="none", take_over=True, deliver=outbox)
        assert rj_clr["took_over"] is True and bus.node("grpnode")["term_slot"] is None
        # Re-join of `me` with `clear_term_slot=True` (shared agy server) clears a stale slot.
        bus.db.execute("UPDATE nodes SET term_slot=? WHERE name='grpnode'", ("herdr:default-abc:w1:p1",))
        bus.db.commit()
        ops.join(bus, {**_ident("claude", "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa9", cwd="/proj/grp"),
                       "clear_term_slot": True}, name="grpnode", lead="none", deliver=outbox)
        assert bus.node("grpnode")["term_slot"] is None
        # Restore grpnode slot for the 2-gone-nodes ambiguity check.
        bus.db.execute("UPDATE nodes SET term_slot=? WHERE name='grpnode'", ("tmux:grp1:0.0",))
        bus.db.commit()
        bus.add_node("grpnode2", "claude", "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa3", "worker", None,
                     cwd="/proj/grp", term_slot="tmux:grp2:1.0")
        rj2 = ops.join(bus, _ident("claude", "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa4", cwd="/proj/grp",
                                   term_slot="tmux:grp1:0.0"), name=None, lead="none", take_over=True, deliver=outbox)
        assert rj2["took_over"] is False and rj2["address"] not in ("@grpnode", "@grpnode2")
        monkeypatch.setattr(ops, "_tmux_root_slots", lambda run_tmux=None, **_kw: {})

        # 8f) Dry-run and apply select the exact same deterministic alias (`sorted(live_aliases)[0]`) when moving into a linked pane.
        bus.add_node("linkmove", "claude", "99999999-9999-4999-8999-999999999991", "worker", None,
                     cwd="/proj/link", term_slot="tmux:old:0.0")
        live_linkmove = [{"kind": "claude", "native_id": "99999999-9999-4999-8999-999999999991", "cwd": "/proj/link",
                          "pid": 507, "term_slot": "tmux:side:1.0",
                          "term_slots": ["tmux:side:1.0", "tmux:main:0.0"], "has_token": True}]
        r_dry = ops.recover(bus, "user:cli", apply=False, live_sessions=live_linkmove, deliver=outbox)
        r_app = ops.recover(bus, "user:cli", apply=True, live_sessions=live_linkmove, deliver=outbox)
        dry_slot = [x for x in r_dry["reconnected"] if x["name"] == "linkmove"][0]["term_slot"]
        app_slot = [x for x in r_app["reconnected"] if x["name"] == "linkmove"][0]["term_slot"]
        assert dry_slot == app_slot == "tmux:main:0.0"
        assert bus.node("linkmove")["term_slot"] == "tmux:main:0.0"

        # 9) Surrogate-session slot inserts cleanly into SQLite without UnicodeEncodeError.
        surr_slot = delivery.format_herdr_slot("w1:p1", socket_path="/tmp/herdr/sessions/bad-\udcff/herdr.sock")
        bus.add_node("surr", "claude", "66666666-6666-4666-8666-666666666666", "worker", None,
                     cwd="/proj/api", term_slot=surr_slot)
        assert bus.node("surr")["term_slot"] == surr_slot
    finally:
        stop_flag.set()
        for srv in servers_to_close:
            srv.close()
        for t in threads:
            t.join(timeout=1.0)
        shutil.rmtree(short_root, ignore_errors=True)


def test_platform_independent_classifiers_join_and_recovery(bus, clock, outbox, tmp_path, monkeypatch):
    """Platform-independent (no AF_UNIX required) coverage for CLI classifiers, join aliases, and recovery races."""
    from agent_bus.oslayer.windows import _ExeOnlyStr

    # 1) Shared server classification across Windows quoted paths, POSIX spaces/apostrophes, `_ExeOnlyStr`,
    #    exact argv vs flattened `ps`, Go single-dash flags, optional `-r`, and Codex global value flags.
    assert delivery.is_shared_agy_server_cmd("/usr/local/bin/agy server start") is True
    assert delivery.is_shared_agy_server_cmd("/Users/Some Body/bin/agy server start") is True
    assert delivery.is_shared_agy_server_cmd(r'"C:\Program Files\agy.exe" server run') is True
    assert delivery.is_shared_agy_server_cmd("agy --profile default server run") is True
    assert delivery.is_shared_agy_server_cmd("agy -hub") is True
    assert delivery.is_shared_agy_server_cmd(["agy", "-i", "hello", "--hub"]) is True
    assert delivery.is_shared_agy_server_cmd(["agy", "-i", "", "--hub"]) is True
    assert delivery.is_shared_agy_server_cmd(["agy", "-r", "--hub"]) is True
    assert delivery.is_shared_agy_server_cmd(["agy", "-p", "check --hub status"]) is False
    assert delivery._classify_agy_cmd("agy -i hello --hub") == "unknown"
    assert delivery._classify_agy_cmd("/Users/Some Body/bin/agy -i don't stop") == "single"
    assert delivery._classify_agy_cmd("/Users/O'Brien/bin/agy --resume " + UUID1) == "single"
    assert delivery._classify_agy_cmd(_ExeOnlyStr(r"C:\Program Files\agy.exe")) == "unknown"
    assert delivery._classify_codex_cmd("/Users/Some Body/bin/codex fix the user's bug") == "single"
    assert delivery._classify_codex_cmd(["node", "usage.js", "codex"]) == "unknown"
    assert delivery._classify_codex_cmd("node usage.js codex") == "unknown"
    assert delivery._classify_agy_cmd(["node", "usage.js", "agy", "server"]) == "unknown"
    assert delivery._classify_agy_cmd(["env", "FOO=1", "/usr/local/bin/agy", "--hub"]) == "shared"
    assert delivery._classify_codex_cmd(["codex", "--env", "work", "app-server"]) == "shared"
    assert delivery._classify_codex_cmd(["codex", "--remote", "ws://127.0.0.1:9", "app-server"]) == "shared"
    assert delivery._classify_codex_cmd("codex -C /Users/Some Body app-server") == "unknown"
    assert delivery._classify_codex_cmd(["codex", "-C", "/Users/Some Body", "app-server"]) == "shared"
    assert delivery._classify_codex_cmd(_ExeOnlyStr(r"C:\Program Files\codex.exe")) == "unknown"
    # Switched agy TUI holding lock ONLY for another conversation is rejected as `multi`.
    assert delivery._agy_pid_server_state(
        304, procs=[(304, 1, 10, "agy")],
        files_of=lambda _p: [f"/u/.gemini/antigravity-cli/presence/{UUID2}.lock"],
        native_id=UUID1,
    ) == "multi"
    assert delivery._agy_pid_server_state(
        304, procs=[(304, 1, 10, "agy")],
        files_of=lambda _p: [f"/u/.gemini/antigravity-cli/presence/{UUID1}.lock"],
        native_id=UUID1,
    ) == "single"

    # 2) Shared `agy server` running OUTSIDE a multiplexer with a hover `iterm:` hint still gets `term_slot=None`
    #    (never rebound via hover!).
    hov_dir = tmp_path / "hov_shared"
    (hov_dir / "state").mkdir(parents=True)
    (hov_dir / "state" / "tab.json").write_text(
        json.dumps({"agent": "agy", "agent_session": UUID1, "iterm": "w0t0p0:SHARED-HOVER",
                    "cwd": "/proj/s", "state": "idle"}),
        encoding="utf-8",
    )
    orig_codex_rt = codex.running_threads
    orig_agy_rc = agy.running_conversations
    monkeypatch.setattr(ops.adapters.claude, "find_entries", lambda pred=None: [])
    monkeypatch.setattr(ops.adapters.codex, "running_threads", lambda procs=None, files_of=None, **_kw: {})
    monkeypatch.setattr(ops.adapters.agy, "running_conversations", lambda procs=None, files_of=None, **_kw: {UUID1: 901})
    monkeypatch.setattr(ops.adapters.agy, "daemon_for_pid", lambda _pid: {"httpPort": 12345})
    live_shared_hov = ops.discover_live_sessions(
        bus, procs=[(901, 1, 40, "/usr/local/bin/agy server start")],
        files_of=lambda _p: [], hover_dir=hov_dir, herdr_dir=tmp_path / "no-h",
    )
    assert len(live_shared_hov) == 1 and live_shared_hov[0]["term_slot"] is None

    # 3) `tmux scan failed` warning appears ONLY when a PID is blocked by tmux, NOT on a Herdr-only host!
    def fake_tmux_fail(run_tmux=None, failed_out=None):
        if failed_out is not None:
            failed_out.append("[Errno 2] No such file or directory: 'tmux'")
        return {}

    monkeypatch.setattr(ops, "_tmux_root_slots", fake_tmux_fail)
    monkeypatch.setattr(ops.adapters.agy, "running_conversations", lambda procs=None, files_of=None, **_kw: {})
    w_herdr_only: list[str] = []
    ops.discover_live_sessions(
        bus, procs=[(100, 1, 50, "herdr server"), (101, 100, 40, "claude")],
        files_of=lambda _p: [], hover_dir=tmp_path / "no-hov", herdr_dir=tmp_path / "no-h",
        warnings_out=w_herdr_only,
    )
    assert w_herdr_only == []
    w_tmux_blocked: list[str] = []
    ops.discover_live_sessions(
        bus, procs=[(100, 1, 50, "tmux: server"), (101, 100, 40, "claude")],
        files_of=lambda _p: [], hover_dir=tmp_path / "no-hov", herdr_dir=tmp_path / "no-h",
        warnings_out=w_tmux_blocked,
    )
    assert len(w_tmux_blocked) == 1 and "tmux scan failed" in w_tmux_blocked[0]

    # 4) Unnamed tmux `--take-over` fails cleanly (retryable, no stray node created) when `_tmux_root_slots` fails;
    #    explicit `--take-over` with matching unverified slot preserves the stored anchor, mismatched clears it.
    monkeypatch.setattr(ops, "_alive", lambda _b, _n: False)
    bus.add_node("tfail", "claude", "dddddddd-dddd-4ddd-8ddd-ddddddddddd1", "worker", None,
                 cwd="/proj/tf", term_slot="tmux:main:0.0")
    with pytest.raises(BusError, match="tmux alias scan failed"):
        ops.join(bus, _ident("claude", "dddddddd-dddd-4ddd-8ddd-ddddddddddd2", cwd="/proj/tf",
                             term_slot="tmux:main:0.0"), name=None, lead="none", take_over=True, deliver=outbox)
    assert bus.node_by_native("claude", "dddddddd-dddd-4ddd-8ddd-ddddddddddd2") is None
    # Matching unverified slot preserves anchor on explicit takeover.
    bus.add_node("hkeep", "claude", "dddddddd-dddd-4ddd-8ddd-ddddddddddd3", "worker", None,
                 cwd="/proj/tf", term_slot="herdr:default-abc:w1:p1")
    ops.join(bus, {**_ident("claude", "dddddddd-dddd-4ddd-8ddd-ddddddddddd4", cwd="/proj/tf",
                            term_slot="herdr:default-abc:w1:p1"), "term_slot_unverified": True},
             name="hkeep", lead="none", take_over=True, deliver=outbox)
    assert bus.node("hkeep")["term_slot"] == "herdr:default-abc:w1:p1"
    # Mismatched unverified slot clears anchor on explicit takeover.
    ops.join(bus, {**_ident("claude", "dddddddd-dddd-4ddd-8ddd-ddddddddddd5", cwd="/proj/tf",
                            term_slot="herdr:default-abc:w2:p9"), "term_slot_unverified": True},
             name="hkeep", lead="none", take_over=True, deliver=outbox)
    assert bus.node("hkeep")["term_slot"] is None

    # 5) Two previously gone nodes swapping tmux panes on `recover --apply` BOTH get their new verified anchors.
    bus.add_node("swap_a", "claude", "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeee1", "worker", None,
                 cwd="/proj/sw", term_slot="tmux:m:0.0")
    bus.add_node("swap_b", "claude", "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeee2", "worker", None,
                 cwd="/proj/sw", term_slot="tmux:m:1.0")
    bus.set_gone("swap_a", clock() - 60)
    bus.set_gone("swap_b", clock() - 60)
    r_swap = ops.recover(bus, "user:cli", apply=True, live_sessions=[
        {"kind": "claude", "native_id": "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeee1", "cwd": "/proj/sw",
         "pid": 601, "term_slot": "tmux:m:1.0", "has_token": True},
        {"kind": "claude", "native_id": "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeee2", "cwd": "/proj/sw",
         "pid": 602, "term_slot": "tmux:m:0.0", "has_token": True},
    ], deliver=outbox)
    assert bus.node("swap_a")["term_slot"] == "tmux:m:1.0"
    assert bus.node("swap_b")["term_slot"] == "tmux:m:0.0"
    by_sw = {x["name"]: x["term_slot"] for x in r_swap["reconnected"]}
    assert by_sw["swap_a"] == "tmux:m:1.0" and by_sw["swap_b"] == "tmux:m:0.0"

    # 6) Round-21/22 regressions:
    #    (a) Valid rebind candidate in a different cwd sharing a pane with a reconnected node is NOT erased!
    bus.add_node("rec_a", "claude", "ffffffff-ffff-4fff-8fff-fffffffffff1", "worker", None,
                 cwd="/proj/a", term_slot="tmux:sh:0.0")
    bus.add_node("reb_b", "claude", "ffffffff-ffff-4fff-8fff-fffffffffff2", "worker", None,
                 cwd="/proj/b", term_slot="tmux:sh:0.0")
    bus.set_gone("reb_b", clock() - 30)
    r_sh = ops.recover(bus, "user:cli", apply=True, live_sessions=[
        {"kind": "claude", "native_id": "ffffffff-ffff-4fff-8fff-fffffffffff1", "cwd": "/proj/a",
         "pid": 610, "term_slot": "tmux:sh:0.0", "has_token": True},
        {"kind": "claude", "native_id": "ffffffff-ffff-4fff-8fff-fffffffffff3", "cwd": "/proj/b",
         "pid": 611, "term_slot": "tmux:sh:0.0", "has_token": True},
    ], deliver=outbox)
    assert len(r_sh["rebindable"]) == 1 and r_sh["rebindable"][0]["rebound"] is True
    assert bus.node("reb_b")["native_id"] == "ffffffff-ffff-4fff-8fff-fffffffffff3"

    #    (b) Confirmed shared `agy server` clears a previously stored tmux anchor on `recover --apply`
    #        BOTH when wakeable (`reconnected`) AND when token is missing (`needs_token`).
    bus.add_node("sh_agy", "agy", "ffffffff-ffff-4fff-8fff-fffffffffff4", "worker", None,
                 cwd="/proj/s", term_slot="tmux:old:0.0")
    bus.add_node("sh_agy_nt", "agy", "ffffffff-ffff-4fff-8fff-fffffffffff7", "worker", None,
                 cwd="/proj/s", term_slot="tmux:old:0.1")
    r_clr_sh = ops.recover(bus, "user:cli", apply=True, live_sessions=[
        {"kind": "agy", "native_id": "ffffffff-ffff-4fff-8fff-fffffffffff4", "cwd": "/proj/s",
         "pid": 612, "term_slot": None, "clear_term_slot": True, "has_token": True},
        {"kind": "agy", "native_id": "ffffffff-ffff-4fff-8fff-fffffffffff7", "cwd": "/proj/s",
         "pid": 612, "term_slot": None, "clear_term_slot": True, "has_token": False},
    ], deliver=outbox)
    assert bus.node("sh_agy")["term_slot"] is None
    assert [x for x in r_clr_sh["reconnected"] if x["name"] == "sh_agy"][0]["term_slot"] is None
    assert bus.node("sh_agy_nt")["term_slot"] is None
    assert [x for x in r_clr_sh["needs_token"] if x["name"] == "sh_agy_nt"][0]["term_slot"] is None

    #    (c) Multi-thread Codex PID is classified as `multi` (honoring `CODEX_HOME`), omitting slot without clearing.
    assert delivery._codex_pid_server_state(
        620, procs=[(620, 1, 10, "codex")],
        files_of=lambda _p: [
            f"/custom/cdx/sessions/2026/12/31/rollout-2026-{UUID1}.jsonl",
            f"/custom/cdx/sessions/2026/12/31/rollout-2026-{UUID2}.jsonl",
        ],
        native_id=UUID1, env={"CODEX_HOME": "/custom/cdx"},
    ) == "multi"
    #    (d) Linux 15-char truncated `wezterm-mux-ser` preserves anchor; VS Code inheriting `ITERM_SESSION_ID` is rejected;
    #        WezTerm launched from iTerm2 (both `ITERM_SESSION_ID` and `WEZTERM_PANE` with `TERM_PROGRAM=WezTerm`) keeps WezTerm!
    assert delivery._detect_term_slot_status(
        env={}, chain=[(400, "codex"), (300, "zsh"), (200, "wezterm-mux-ser")],
    ) == (None, False, False)
    assert delivery._detect_term_slot_status(
        env={"ITERM_SESSION_ID": "w0t0p0:INHERITED-TAB", "TERM_PROGRAM": "vscode"},
    ) == (None, True, False)
    assert delivery._detect_term_slot_status(
        env={"ITERM_SESSION_ID": "w0t0p0:OLD-ITERM", "TERM_PROGRAM": "WezTerm", "WEZTERM_PANE": "3"},
    ) == ("wezterm:3", False, False)
    #    (d2) Symlinked `CODEX_HOME` matches kernel-resolved rollout paths.
    real_cdx = tmp_path / "real_codex_home"
    (real_cdx / "sessions").mkdir(parents=True)
    link_cdx = tmp_path / "link_codex_home"
    try:
        link_cdx.symlink_to(real_cdx)
        resolved_rollout = str(real_cdx.resolve() / "sessions" / f"rollout-2026-{UUID1}.jsonl")
        assert codex.rollout_thread_id(resolved_rollout, env={"CODEX_HOME": str(link_cdx)}) == UUID1
    except OSError:
        pass
    #    (d3) `running_threads(include_shared=True)` prefers non-shared TUI over app-server AND counts all rollouts per PID!
    pid_tids: dict[int, set[str]] = {}
    rt_pref = orig_codex_rt(
        procs=[(710, 1, 50, "codex app-server"), (711, 1, 50, "codex")],
        files_of=lambda p: (
            [f"/u/.codex/sessions/rollout-2026-{UUID1}.jsonl"] if p == 710
            else [f"/u/.codex/sessions/rollout-2026-{UUID1}.jsonl", f"/u/.codex/sessions/rollout-2026-{UUID2}.jsonl"]
        ),
        include_shared=True, pid_tids_out=pid_tids,
    )
    assert rt_pref[UUID1] == 711 and rt_pref[UUID2] == 711 and pid_tids[711] == {UUID1, UUID2}
    #    (d4) Ambiguous flattened `agy`/`codex` strings with value flags or trailing prompt words do NOT confirm server clear.
    assert delivery._is_unambiguous_flat_server_cmd("agy server start", "agy") is True
    assert delivery._is_unambiguous_flat_server_cmd("agy --add-dir /Users/me/web server", "agy") is False
    assert delivery._is_unambiguous_flat_server_cmd("agy --add-dir=/Users/me/web server", "agy") is False
    assert delivery._is_unambiguous_flat_server_cmd("codex app-server --listen stdio://", "codex") is True
    assert delivery._is_unambiguous_flat_server_cmd("codex --cd=/tmp/my app-server", "codex") is False
    assert delivery._is_unambiguous_flat_server_cmd("codex app-server --listen fails on startup", "codex") is False
    assert delivery._is_unambiguous_flat_server_cmd("codex app-server fails on startup", "codex") is False
    # VS Code extension host inheriting BOTH `ITERM_SESSION_ID` and `TERM_PROGRAM=iTerm.app` (with `VSCODE_PID`) is rejected.
    assert delivery._detect_term_slot_status(
        env={"ITERM_SESSION_ID": "w0t0p0:INHERITED", "TERM_PROGRAM": "iTerm.app", "VSCODE_PID": "9999"},
        chain=[(500, "claude"), (400, "Electron")],
    ) == (None, True, False)
    # Partial mux env (`TMUX_PANE` without `TMUX`) with truncated ancestry (`chain=[]`) blocks GUI fallback.
    assert delivery._detect_term_slot_status(
        env={"TMUX_PANE": "%1", "ITERM_SESSION_ID": "w0t0p0:SHARED"},
        chain=[],
    ) == (None, False, False)
    # Ambiguous flattened `codex app-server fails on startup` returns `unknown` in `_codex_pid_server_state` (never clears anchor).
    assert delivery._codex_pid_server_state(720, procs=[(720, 1, 10, "codex app-server fails on startup")]) == "unknown"
    # `running_conversations` collects ALL locks per PID before deduplicating conversation IDs.
    pid_convs: dict[int, set[str]] = {}
    rc_all = orig_agy_rc(
        procs=[(730, 1, 50, "agy"), (731, 1, 50, "agy")],
        files_of=lambda p: (
            [f"/u/.gemini/antigravity-cli/presence/{UUID1}.lock"] if p == 730
            else [f"/u/.gemini/antigravity-cli/presence/{UUID1}.lock", f"/u/.gemini/antigravity-cli/presence/{UUID2}.lock"]
        ),
        pid_convs_out=pid_convs,
    )
    assert rc_all[UUID1] == 730 and rc_all[UUID2] == 731 and pid_convs[731] == {UUID1, UUID2}
    #    (e) Unnamed tmux takeover fails cleanly (no stray node, no stale slot saved) when `tmux_pane_pid` mismatches.
    monkeypatch.setattr(ops, "_tmux_root_slots", lambda run_tmux=None, **_kw: {999: ["tmux:renum:0.0"]})
    bus.add_node("renum", "claude", "ffffffff-ffff-4fff-8fff-fffffffffff5", "worker", None,
                 cwd="/proj/rn", term_slot="tmux:renum:0.0")
    with pytest.raises(BusError, match="tmux pane changed"):
        ops.join(bus, {**_ident("claude", "ffffffff-ffff-4fff-8fff-fffffffffff6", cwd="/proj/rn",
                                term_slot="tmux:renum:0.0"), "tmux_pane_pid": 888},
                 name=None, lead="none", take_over=True, deliver=outbox)
    assert bus.node_by_native("claude", "ffffffff-ffff-4fff-8fff-fffffffffff6") is None
    #    (f) `codex app-server` threads are discovered as live (`clear_term_slot=True`, `term_slot=None`) so existing
    #        workers running under app-server are NOT classified as `missing` and stolen by fresh sessions.
    monkeypatch.setattr(ops.adapters.codex, "running_threads",
                        lambda procs=None, files_of=None, include_shared=False, pid_tids_out=None: ({UUID3: 630} if include_shared else {}))
    live_cdx_app = ops.discover_live_sessions(
        bus, procs=[(630, 1, 50, "codex app-server --listen stdio://")],
        files_of=lambda _p: [], hover_dir=tmp_path / "no-hov", herdr_dir=tmp_path / "no-h",
    )
    assert len(live_cdx_app) == 1 and live_cdx_app[0]["native_id"] == UUID3
    assert live_cdx_app[0]["term_slot"] is None and live_cdx_app[0].get("clear_term_slot") is True

    #    (g) Unverified Herdr slot on unnamed `--take-over` succeeds via `derive_name` when NO gone node matches
    #        (e.g. Windows Herdr or unreachable socket with no matching anchor), while still raising when a gone node matches.
    r_win_to = ops.join(
        bus, {**_ident("claude", "eeeeeeee-eeee-4eee-8eee-eeeeeeeeee01", cwd="/proj/win-ok",
                       term_slot="herdr:default-win000000000:w1:p1"), "term_slot_unverified": True},
        name=None, lead="none", take_over=True, deliver=outbox,
    )
    assert r_win_to["node"]["name"] == "win-ok-claude" and bus.node("win-ok-claude")["term_slot"] is None
    # Moved Herdr pane (`w1:p1` in env vs saved `w2:p4` on same server) raises when socket is temporarily unreachable.
    bus.add_node("moved_gone", "claude", "eeeeeeee-eeee-4eee-8eee-eeeeeeeeee05", "worker", None,
                 cwd="/proj/win-moved", term_slot="herdr:default-win000000000:w2:p4")
    with pytest.raises(BusError, match="unverified"):
        ops.join(
            bus, {**_ident("claude", "eeeeeeee-eeee-4eee-8eee-eeeeeeeeee06", cwd="/proj/win-moved",
                           term_slot="herdr:default-win000000000:w1:p1"), "term_slot_unverified": True},
            name=None, lead="none", take_over=True, deliver=outbox,
        )
    assert bus.node_by_native("claude", "eeeeeeee-eeee-4eee-8eee-eeeeeeeeee06") is None

    #    (h) Inconclusive Herdr scan (`herdr_status="unknown"`, e.g. rejected pane + snapshot timeout) preserves
    #        `term_slot_inconclusive` through `attach_term_slot` and raises on unnamed `--take-over` when a gone node
    #        in that Herdr server could match, while falling through to `derive_name` when none matches.
    inc_sock = str(tmp_path / "inc-herdr.sock")
    inc_sid = delivery.herdr_server_id(inc_sock)
    inc_meta: dict = {}
    assert delivery._detect_term_slot_status(
        env={"HERDR_PANE_ID": "w1:p1", "HERDR_SOCKET_PATH": inc_sock},
        resolve_herdr=lambda _s, _p: ("unknown", None, None),
        meta_out=inc_meta,
    ) == (None, False, False)
    assert inc_meta.get("term_slot_inconclusive") == [f"herdr:{inc_sid}:"]
    monkeypatch.setattr(delivery, "_detect_term_slot_status",
                        lambda env=None, chain=None, meta_out=None, **_kw: (
                            meta_out.__setitem__("term_slot_inconclusive", [f"herdr:{inc_sid}:"])
                            if meta_out is not None else None
                        ) or (None, False, False))
    inc_ident = delivery.attach_term_slot(
        _ident("claude", "eeeeeeee-eeee-4eee-8eee-eeeeeeeeee02", cwd="/proj/inc-herdr"),
        env={"HERDR_PANE_ID": "w1:p1", "HERDR_SOCKET_PATH": inc_sock},
    )
    assert inc_ident.get("term_slot_inconclusive") == [f"herdr:{inc_sid}:"]
    # No matching gone node -> falls through cleanly to derive_name.
    r_inc_ok = ops.join(bus, inc_ident, name=None, lead="none", take_over=True, deliver=outbox)
    assert r_inc_ok["node"]["name"] == "inc-herdr-claude"
    # With a matching gone node in the same Herdr server + cwd -> raises so retry works without creating a stray node.
    bus.add_node("inc_gone", "claude", "eeeeeeee-eeee-4eee-8eee-eeeeeeeeee03", "worker", None,
                 cwd="/proj/inc-hit", term_slot=f"herdr:{inc_sid}:w2:p1")
    with pytest.raises(BusError, match="inconclusive"):
        ops.join(bus, {**inc_ident, "native_id": "eeeeeeee-eeee-4eee-8eee-eeeeeeeeee04", "cwd": "/proj/inc-hit"},
                 name=None, lead="none", take_over=True, deliver=outbox)
    assert bus.node_by_native("claude", "eeeeeeee-eeee-4eee-8eee-eeeeeeeeee04") is None

    #    (i) Ambiguous `agy` lock holders in two different panes omit `term_slot` deterministically in either PID order.
    monkeypatch.setattr(ops.adapters.codex, "running_threads", lambda **_kw: {})
    monkeypatch.setattr(ops.adapters.agy, "running_conversations", orig_agy_rc)
    monkeypatch.setattr(ops.adapters.agy, "daemon_for_pid", lambda _p: None)
    monkeypatch.setattr(ops, "_tmux_root_slots", lambda run_tmux=None, **_kw: {
        801: ["tmux:ag1:0.0"], 802: ["tmux:ag2:0.0"],
    })
    amb_files = lambda p: [f"/u/.gemini/antigravity-cli/presence/{UUID1}.lock"] if p in (801, 802) else []
    for order in ([(801, 1, 50, "agy"), (802, 1, 50, "agy")], [(802, 1, 50, "agy"), (801, 1, 50, "agy")]):
        live_amb_agy = ops.discover_live_sessions(
            bus, procs=order, files_of=amb_files,
            hover_dir=tmp_path / "no-hov", herdr_dir=tmp_path / "no-h",
        )
        assert len(live_amb_agy) == 1 and live_amb_agy[0]["native_id"] == UUID1
        assert live_amb_agy[0]["term_slot"] is None and not live_amb_agy[0].get("clear_term_slot")

    #    (j) `recover --apply` snapshot CAS:
    #        - concurrent sweep setting `gone_at` (`None -> ts`) still ALLOWS rebind;
    #        - concurrent rejoin clearing `gone_at` (`ts -> None`) skips rebind and prints `[skipped: changed concurrently]`;
    #        - concurrent `bus join` bumping `seen_at` or `cwd` skips `_apply_slot_update`.
    from agent_bus.cli import recover_text
    bus.add_node("cas_sweep", "claude", "eeeeeeee-eeee-4eee-8eee-eeeeeeeeee10", "worker", None,
                 cwd="/proj/cas", term_slot="tmux:cas:0.0")
    bus.add_node("cas_back", "claude", "eeeeeeee-eeee-4eee-8eee-eeeeeeeeee11", "worker", None,
                 cwd="/proj/cas", term_slot="tmux:cas:0.1")
    bus.set_gone("cas_back", bus.now() - 5)
    bus.add_node("cas_slot", "claude", "eeeeeeee-eeee-4eee-8eee-eeeeeeeeee12", "worker", None,
                 cwd="/proj/cas", term_slot="tmux:cas:0.2")

    def _racy_discover(_bus, **_kw):
        # 1) Sweep marks `cas_sweep` gone (`None -> ts`) during discovery -> rebind must still succeed!
        _bus.set_gone("cas_sweep", _bus.now())
        # 2) Concurrent recovery clears `cas_back`'s `gone_at` (`ts -> None`) -> rebind must skip!
        _bus.set_gone("cas_back", None)
        # 3) Concurrent `bus join` updates `cas_slot`'s `cwd` while keeping `native_id` and `term_slot` -> slot update must skip!
        _bus.set_node("cas_slot", cwd="/proj/cas-moved")
        return [
            {"kind": "claude", "native_id": "eeeeeeee-eeee-4eee-8eee-eeeeeeeeee20", "cwd": "/proj/cas",
             "pid": 901, "term_slot": "tmux:cas:0.0", "has_token": True},
            {"kind": "claude", "native_id": "eeeeeeee-eeee-4eee-8eee-eeeeeeeeee21", "cwd": "/proj/cas",
             "pid": 902, "term_slot": "tmux:cas:0.1", "has_token": True},
            {"kind": "claude", "native_id": "eeeeeeee-eeee-4eee-8eee-eeeeeeeeee12", "cwd": "/proj/cas",
             "pid": 903, "term_slot": "tmux:cas:9.9", "has_token": True},
        ]

    monkeypatch.setattr(ops, "discover_live_sessions", _racy_discover)
    monkeypatch.setattr(ops, "_alive", lambda _b, _n: False)
    r_cas = ops.recover(bus, "user:cli", apply=True, deliver=outbox)
    rb_by = {x["name"]: x for x in r_cas["rebindable"]}
    assert rb_by["cas_sweep"]["rebound"] is True
    assert bus.node("cas_sweep")["native_id"] == "eeeeeeee-eeee-4eee-8eee-eeeeeeeeee20"
    assert rb_by["cas_back"]["rebound"] is False and rb_by["cas_back"].get("skipped") == "changed concurrently"
    assert bus.node("cas_back")["native_id"] == "eeeeeeee-eeee-4eee-8eee-eeeeeeeeee11"
    assert "[skipped: changed concurrently]" in recover_text(r_cas)
    assert bus.node("cas_slot")["term_slot"] == "tmux:cas:0.2"
    assert [x for x in r_cas["reconnected"] if x["name"] == "cas_slot"][0]["term_slot"] == "tmux:cas:0.2"
    #    (k) `recover --apply` refreshes saved Herdr socket path even when stored `herdr:` anchor already matches.
    canon_sock = str((tmp_path / "canon-herdr.sock").resolve())
    canon_slot = delivery.format_herdr_slot("w2:p4", canon_sock)
    canon_sid = delivery.herdr_server_id(canon_sock)
    bus.add_node("same_h", "claude", "eeeeeeee-eeee-4eee-8eee-eeeeeeeeee30", "worker", None,
                 cwd="/proj/sh", term_slot=canon_slot)
    monkeypatch.setattr(ops, "discover_live_sessions",
                        lambda _b, warnings_out=None, herdr_sockets_out=None: (
                            herdr_sockets_out.__setitem__(canon_sid, canon_sock) if herdr_sockets_out is not None else None
                        ) or [{"kind": "claude", "native_id": "eeeeeeee-eeee-4eee-8eee-eeeeeeeeee30",
                               "cwd": "/proj/sh", "pid": 910, "term_slot": canon_slot, "has_token": True}])
    ops.recover(bus, "user:cli", apply=True, deliver=outbox)
    assert Path(canon_sock) in ops._saved_herdr_sockets(bus)


def test_windows_herdr_marker_acl_and_cli_rpc(tmp_path):
    """Windows Herdr uses a small regular marker file + `herdr.exe` CLI RPC honoring `HERDR_SOCKET_PATH`."""
    import json

    appdata = tmp_path / "AppData" / "Roaming"
    herdr_dir = appdata / "herdr"
    herdr_dir.mkdir(parents=True)
    sock = herdr_dir / "herdr.sock"
    sock.write_text("68456:1798703215704147900", encoding="utf-8")

    # 1) `_herdr_owned_socket` Windows path: regular small marker + private ACL -> True; oversized / symlink / bad ACL -> False.
    assert delivery._herdr_owned_socket(sock, win_acl_fn=lambda _p: True) is True
    assert delivery._herdr_owned_socket(sock, win_acl_fn=lambda _p: False) is False
    big = herdr_dir / "big.sock"
    big.write_bytes(b"x" * 512)
    assert delivery._herdr_owned_socket(big, win_acl_fn=lambda _p: True) is False
    empty = herdr_dir / "empty.sock"
    empty.write_bytes(b"")
    assert delivery._herdr_owned_socket(empty, win_acl_fn=lambda _p: True) is False
    link = herdr_dir / "link.sock"
    try:
        link.symlink_to(sock)
    except OSError:
        pass
    else:
        assert delivery._herdr_owned_socket(link, win_acl_fn=lambda _p: True) is False

    # 2) `_herdr_socket_candidates` discovers `%APPDATA%/herdr/herdr.sock` and `sessions/<name>/herdr.sock`.
    sess_sock = herdr_dir / "sessions" / "work" / "herdr.sock"
    sess_sock.parent.mkdir(parents=True)
    sess_sock.write_text("70000:1798703215704147999", encoding="utf-8")
    cands = ops._herdr_socket_candidates(env={"APPDATA": str(appdata)}, win_acl_fn=lambda _p: True)
    assert sock in cands and sess_sock in cands

    # 3) `_herdr_windows_cli_rpc` strips `HERDR_MACHINE`/`HERDR_SESSION`, pins `HERDR_SOCKET_PATH`,
    #    rejects script shims and leading-dash pane IDs, and maps `server_not_running` + `pane_not_found`.
    seen_calls: list[tuple[list[str], dict[str, str]]] = []
    fake_exe = tmp_path / "herdr.exe"
    fake_exe.write_bytes(b"MZ")

    def fake_runner(argv, env, timeout):
        seen_calls.append((argv, dict(env)))
        if argv[1:] == ["pane", "process-info", "--pane", "w7:p1"]:
            return 0, json.dumps({"id": "cli:pane:process_info", "result": {
                "process_info": {"pane_id": "w7:p1", "shell_pid": 72848,
                                 "foreground_processes": [{"pid": 74688, "name": "claude.exe"}]}
            }}), ""
        if argv[1:] == ["pane", "process-info", "--pane", "w99:p99"]:
            return 1, "", json.dumps({"error": {"code": "pane_not_found", "message": "pane not found"}})
        if argv[1:] == ["api", "snapshot"]:
            return 0, json.dumps({"id": "cli:api:snapshot", "result": {
                "snapshot": {"panes": [{"pane_id": "w7:p1"}, {"pane_id": "w8:p1"}]}
            }}), ""
        return 1, "", json.dumps({"error": {"code": "server_not_running", "message": "stopped"}})

    base_env = {"HERDR_BIN_PATH": str(fake_exe), "HERDR_MACHINE": "remote-box", "HERDR_SESSION": "other"}
    res_pi = delivery._herdr_windows_cli_rpc(
        sock, "pane.process_info", {"pane_id": "w7:p1"}, runner=fake_runner, env=base_env,
    )
    assert res_pi is not None and res_pi["process_info"]["shell_pid"] == 72848
    assert seen_calls[-1][0] == [str(fake_exe), "pane", "process-info", "--pane", "w7:p1"]
    assert seen_calls[-1][1]["HERDR_SOCKET_PATH"] == str(sock)
    assert "HERDR_MACHINE" not in seen_calls[-1][1] and "HERDR_SESSION" not in seen_calls[-1][1]

    res_miss = delivery._herdr_windows_cli_rpc(
        sock, "pane.process_info", {"pane_id": "w99:p99"}, return_error=True, runner=fake_runner, env=base_env,
    )
    assert res_miss == {"_error": {"code": "pane_not_found", "message": "pane not found"}}

    res_down = delivery._herdr_windows_cli_rpc(
        sock, "pane.process_info", {"pane_id": "w1:p9"}, return_error=True, runner=fake_runner, env=base_env,
    )
    assert res_down == {"_not_running": True}

    res_snap = delivery._herdr_windows_cli_rpc(
        sock, "session.snapshot", {}, runner=fake_runner, env=base_env,
    )
    assert res_snap is not None and len(res_snap["snapshot"]["panes"]) == 2

    # Leading-dash pane_id and `.cmd`/`.ps1` shims are refused without spawning a subprocess.
    assert delivery._herdr_windows_cli_rpc(
        sock, "pane.process_info", {"pane_id": "--help"}, runner=fake_runner, env=base_env,
    ) is None
    bad_shim = tmp_path / "herdr.cmd"
    bad_shim.write_text("@echo off\n", encoding="utf-8")
    assert delivery._herdr_windows_cli_rpc(
        sock, "session.snapshot", {}, bin_path=str(bad_shim), runner=fake_runner,
    ) is None
    exe_link = tmp_path / "herdr-link.exe"
    try:
        exe_link.symlink_to(fake_exe)
    except OSError:
        pass
    else:
        assert delivery._herdr_windows_cli_rpc(
            sock, "session.snapshot", {}, bin_path=str(exe_link), runner=fake_runner,
        ) is None
        assert delivery._find_windows_herdr_bin(env={"HERDR_BIN_PATH": str(exe_link)}) != str(exe_link)

    # 4) Moved pane resolution works end-to-end via the Windows CLI RPC callback.
    def win_rpc(sp, method, params, timeout=0.8):
        return delivery._herdr_windows_cli_rpc(
            sp, method, params, timeout=timeout, return_error=True, runner=fake_runner, env=base_env,
        )

    assert delivery._resolve_herdr_caller_pane(
        str(sock), "w99:p99", ancestors=[74688, 72848], anc_complete=False, rpc=win_rpc,
    ) == ("matched", "w7:p1", 74688)

"""Reboot recovery, terminal anchors (term_slot), boot grace window, and `bus recover` (DESIGN.md 13)."""
import json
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
    ]
    files = {
        101: [f"/Users/u/.gemini/antigravity-cli/presence/{UUID1}.lock"],
        102: [f"/Users/u/.codex/sessions/2026/12/18/rollout-2026-12-18T07-00-00-{UUID2}.jsonl"],
        103: [f"/Users/u/.codex/sessions/2026/12/18/rollout-2026-12-18T07-00-00-{UUID3}.jsonl"],
        104: [],
    }
    assert agy.running_conversations(procs=procs, files_of=lambda p: files[p]) == {UUID1: 101}
    assert agy.process_running(UUID1, procs=procs, files_of=lambda p: files[p]) == 101
    assert agy.process_running(UUID2, procs=procs, files_of=lambda p: files[p]) is None
    assert codex.running_threads(procs=procs, files_of=lambda p: files[p]) == {UUID2: 102}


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
    monkeypatch.setattr(ops, "discover_live_sessions", lambda _b: live)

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

    monkeypatch.setattr(ops, "discover_live_sessions", lambda _b: [])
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
    monkeypatch.setattr(ops, "_tmux_pane_map", lambda **_kw: {})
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

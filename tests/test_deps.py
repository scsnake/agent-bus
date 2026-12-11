"""Ack on read, `after` dependencies, queued-task end time, config.json settings, schema migration."""
import json
import sqlite3

import pytest
from conftest import DAY

from agent_bus import ops
from agent_bus.store import Bus, BusError, Settings
from agent_bus.sweep import sweep

ORCH, W1, W2 = "claude:orch", "codex:w1", "agy:conv-2"


def finish(bus, outbox, tid, who, state="done"):
    bus.claim_task(tid, who)
    return ops.update_task(bus, who, tid, state, "n", deliver=outbox)


# ---------- ack on read ----------

def test_creator_task_get_acks_reports(bus, outbox):
    tid = ops.create_task(bus, ORCH, W1, "x", deliver=outbox)["task"]["id"]
    finish(bus, outbox, tid, W1)
    assert [m["state"] for m in bus.inbox(ORCH)] == ["delivered"]
    ops.read_task(bus, W1, tid)  # not the creator: no change
    assert len(bus.inbox(ORCH)) == 1
    ops.read_task(bus, ORCH, tid)
    assert bus.inbox(ORCH) == []


def test_creator_task_list_mine_acks_reports(bus, outbox):
    a = ops.create_task(bus, ORCH, W1, "a", deliver=outbox)["task"]["id"]
    b = ops.create_task(bus, ORCH, W2, "b", deliver=outbox)["task"]["id"]
    finish(bus, outbox, a, W1)
    finish(bus, outbox, b, W2)
    ops.list_tasks(bus, ORCH)  # without mine: no change
    assert len(bus.inbox(ORCH)) == 2
    assert {t["id"] for t in ops.list_tasks(bus, ORCH, mine=True)} == {a, b}
    assert bus.inbox(ORCH) == []


def test_acked_reports_are_not_expired_later(bus, clock, outbox):
    tid = ops.create_task(bus, ORCH, W1, "x", deliver=outbox)["task"]["id"]
    finish(bus, outbox, tid, W1)
    ops.read_task(bus, ORCH, tid)
    clock.advance(2 * 3600)
    assert not [a for a in sweep(bus, liveness=lambda a: True, deliver=outbox) if a[0] == "expire"]


# ---------- after ----------

def test_after_waits_then_wakes(bus, outbox):
    t1 = ops.create_task(bus, ORCH, W1, "code", deliver=outbox)["task"]["id"]
    r = ops.create_task(bus, ORCH, W2, "docs", after=[t1], deliver=outbox)
    t2 = r["task"]["id"]
    assert r["message"] is None and r["waiting_for"] == [t1]
    assert [to for to, _, _ in outbox.sent] == [W1]  # only T1 woken
    with pytest.raises(BusError, match=f"waits for task\\(s\\) {t1}"):
        bus.claim_task(t2, W2)
    out = finish(bus, outbox, t1, W1)
    assert out["woken"] == [t2]
    assert outbox.sent[-1][0] == W2 and f"New task {t2}" in outbox.sent[-1][1]
    assert bus.claim_task(t2, W2)["state"] == "claimed"


def test_after_needs_all_dependencies(bus, outbox):
    a = ops.create_task(bus, ORCH, W1, "a", deliver=outbox)["task"]["id"]
    b = ops.create_task(bus, ORCH, W1, "b", deliver=outbox)["task"]["id"]
    c = ops.create_task(bus, ORCH, W2, "c", after=[a, b], deliver=outbox)["task"]["id"]
    assert finish(bus, outbox, a, W1)["woken"] == []
    assert finish(bus, outbox, b, W1)["woken"] == [c]


def test_after_wakes_once(bus, outbox):
    a = ops.create_task(bus, ORCH, W1, "a", deliver=outbox)["task"]["id"]
    c = ops.create_task(bus, ORCH, W2, "c", after=[a], deliver=outbox)["task"]["id"]
    finish(bus, outbox, a, W1)
    assert ops.after_final(bus, a, outbox) == []  # already woken
    assert sum(1 for to, body, _ in outbox.sent if to == W2) == 1 and bus.task(c)["woken_at"]


def test_failed_dependency_tells_creator(bus, outbox):
    a = ops.create_task(bus, ORCH, W1, "a", deliver=outbox)["task"]["id"]
    c = ops.create_task(bus, ORCH, W2, "c", after=[a], deliver=outbox)["task"]["id"]
    finish(bus, outbox, a, W1, state="failed")
    to, body, sender = outbox.sent[-1]
    assert to == ORCH and sender == "bus" and f"task {c} cannot start: task {a} is failed" in body
    assert bus.task(c)["state"] == "queued" and bus.task(c)["woken_at"] is None


def test_cancelled_dependency_tells_creator(bus, outbox):
    a = ops.create_task(bus, ORCH, W1, "a", deliver=outbox)["task"]["id"]
    c = ops.create_task(bus, ORCH, W2, "c", after=[a], deliver=outbox)["task"]["id"]
    ops.cancel_task(bus, ORCH, a, deliver=outbox)
    assert f"task {c} cannot start: task {a} is cancelled" in outbox.sent[-1][1]


def test_orphaned_dependency_tells_creator(bus, clock, outbox):
    a = ops.create_task(bus, ORCH, W1, "a", deliver=outbox)["task"]["id"]
    c = ops.create_task(bus, ORCH, W2, "c", after=[a], deliver=outbox)["task"]["id"]
    bus.claim_task(a, W1)
    clock.advance(16 * 60)
    sweep(bus, liveness=lambda x: False, deliver=outbox)
    bodies = [body for to, body, _ in outbox.sent if to == ORCH]
    assert any(f"task {a} orphaned" in b for b in bodies)
    assert any(f"task {c} cannot start: task {a} is orphaned" in b for b in bodies)


def test_after_unknown_task_refused(bus, outbox):
    with pytest.raises(BusError, match="no task 99"):
        ops.create_task(bus, ORCH, W1, "x", after=[99], deliver=outbox)


def test_after_already_failed_warns_at_create(bus, outbox):
    a = ops.create_task(bus, ORCH, W1, "a", deliver=outbox)["task"]["id"]
    finish(bus, outbox, a, W1, state="failed")
    r = ops.create_task(bus, ORCH, W2, "c", after=[a], deliver=outbox)
    assert r["message"] is None and "will not start" in r["warning"]


def test_after_already_done_wakes_at_once(bus, outbox):
    a = ops.create_task(bus, ORCH, W1, "a", deliver=outbox)["task"]["id"]
    finish(bus, outbox, a, W1)
    assert ops.create_task(bus, ORCH, W2, "c", after=[a], deliver=outbox)["message"]["state"] == "delivered"


# ---------- Rule 2: a queued task ends ----------

def test_unclaimed_task_cancelled_after_7_days(bus, clock, outbox):
    tid = ops.create_task(bus, ORCH, W1, "x", deliver=outbox)["task"]["id"]
    clock.advance(7 * DAY - 60)
    assert ("expire_task", tid) not in sweep(bus, liveness=lambda a: True, deliver=outbox)
    clock.advance(120)
    assert ("expire_task", tid) in sweep(bus, liveness=lambda a: True, deliver=outbox)
    t = bus.task(tid)
    assert t["state"] == "cancelled" and t["note"] == "expired in queue" and t["ended_at"]
    assert "nobody claimed it" in outbox.sent[-1][1]


# ---------- settings and migration ----------

def test_settings_from_config_json(tmp_path):
    root = tmp_path / "b"
    root.mkdir()
    (root / "config.json").write_text(json.dumps({"settings": {"lease": 60, "orphan_hard": 120}}))
    b = Bus(root=root)
    assert b.settings.lease == 60.0 and b.settings.orphan_hard == 120.0 and b.settings.keep_acked == 7 * DAY
    b.close()
    (root / "config.json").write_text(json.dumps({"settings": {"lese": 1}}))
    with pytest.raises(ValueError, match="unknown setting 'lese'"):
        Bus(root=root)


@pytest.mark.parametrize("text, why", [
    ('{"settings": {"lease": 0}}', "lease must be a finite number above 0"),
    ('{"settings": {"lease": -60}}', "lease must be a finite number above 0"),
    ('{"settings": {"message_ttl": NaN}}', "message_ttl must be a finite number above 0"),
    ('{"settings": {"keep_acked": "inf"}}', "keep_acked must be a finite number above 0"),
    ('{"settings": {"sweep_every": Infinity}}', "sweep_every must be a finite number above 0"),
    ('{"settings": {"max_attempts": 0}}', "max_attempts must be a finite number above 0"),
    ('{"settings": {"max_attempts": 2.5}}', "'max_attempts' must be a int, not 2.5"),
    ('{"settings": {"max_attempts": true}}', "'max_attempts' must be a int, not True"),
    ('{"settings": {"lease": "soon"}}', "'lease' must be a float, not 'soon'"),
    ('{"settings": {"lease": [60]}}', "'lease' must be a float, not \\[60\\]"),
])
def test_p0_bad_settings_are_refused(tmp_path, text, why):
    """Phase 0 (DESIGN.md 9.8): NaN, inf, 0, negative or wrong-type values in config.json are refused at start."""
    root = tmp_path / "b"
    root.mkdir()
    (root / "config.json").write_text(text)
    with pytest.raises(ValueError, match=why):
        Bus(root=root)


def test_p0_good_settings_still_load(tmp_path):
    root = tmp_path / "b"
    root.mkdir()
    (root / "config.json").write_text('{"settings": {"max_attempts": 3.0, "lease": "90", "message_ttl": 0.5}}')
    b = Bus(root=root)
    assert (b.settings.max_attempts, b.settings.lease, b.settings.message_ttl) == (3, 90.0, 0.5)
    b.close()


def test_old_database_gets_new_columns(tmp_path, clock):
    root = tmp_path / "b"
    root.mkdir()
    db = sqlite3.connect(root / "bus.db")
    db.execute("CREATE TABLE tasks (id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT NOT NULL, body TEXT NOT NULL "
               "DEFAULT '', creator TEXT NOT NULL, assignee TEXT, owner TEXT, state TEXT NOT NULL, note TEXT NOT NULL "
               "DEFAULT '', report_path TEXT, created_at REAL NOT NULL, updated_at REAL NOT NULL, lease_until REAL, "
               "ended_at REAL)")
    db.execute("INSERT INTO tasks (title, creator, assignee, state, created_at, updated_at) "
               "VALUES ('old', 'claude:o', 'codex:w', 'queued', 1, 1)")
    db.commit()
    db.close()
    b = Bus(root=root, settings=Settings(), now=clock)
    t = b.task(1)
    assert t["after"] == [] and t["woken_at"] is None
    assert b.deps_state(t) == ("ready", [])
    b.close()

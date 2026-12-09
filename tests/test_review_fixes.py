"""One or more tests for each finding of the Codex review of 2026-12-07 (DESIGN.md 7.6).

Race tests use two Bus objects (two connections, as two processes would have) on one bus.db, and force
the bad interleaving with a hook between the read and the write, so they do not depend on timing.
"""
import os
import sqlite3
import threading
from contextlib import contextmanager

import pytest
from conftest import DAY, HOUR

from agent_bus import ops, timer
from agent_bus.cli import run
from agent_bus.deliver import CUT_MARK, attempt, liveness, send, split_address
from agent_bus.mcp_server import Server
from agent_bus.store import DELIVERY_TIMEOUT, MAX_MESSAGE_CHARS, Bus, BusError, Settings, tmp_name
from agent_bus.sweep import LOCK, run_sweep, sweep

ORCH, W1, W2 = "claude:orch", "codex:w1", "codex:w2"


@pytest.fixture
def two(tmp_path, clock):
    """Two connections to one bus.db: a = the worker's process, b = another process."""
    root = tmp_path / "bus"
    a, b = Bus(root=root, settings=Settings(), now=clock), Bus(root=root, settings=Settings(), now=clock)
    yield a, b
    a.close()
    b.close()


def after_first_read(bus, fn):
    """Run fn() once, right after bus.task() reads a row: the other process acts between read and write."""
    real, done = bus.task, []

    def task(i):
        row = real(i)
        if not done:
            done.append(1)
            fn()
        return row
    bus.task = task


def before_first_tx(bus, fn):
    """Run fn() once, just before bus opens its next write transaction."""
    real, done = bus.tx, []

    @contextmanager
    def tx():
        if not done:
            done.append(1)
            fn()
        with real():
            yield
    bus.tx = tx


def claimed(bus, outbox, to=W1, **kw):
    tid = ops.create_task(bus, ORCH, to, "x", deliver=outbox, **kw)["task"]["id"]
    bus.claim_task(tid, to)
    return tid


# ---------- 1 [P1] task transitions conditional on the state that was checked ----------

# ops.update_task and ops.cancel_task read inside their write transaction, so there no other process can
# act between the read and the write (test_1_ops_read_is_locked). These tests check the store layer
# below them, where the read and the write are separate statements.

def test_1_update_loses_to_cancel(two, outbox):
    a, b = two
    tid = claimed(a, outbox)
    after_first_read(a, lambda: b.cancel_task(tid, ORCH, "stop"))
    with pytest.raises(BusError, match="changed meanwhile"):
        a._update_task(tid, W1, "done", "ok", report="text")  # the layer under the transaction
    t = b.task(tid)
    assert t["state"] == "cancelled" and t["report_path"] is None
    folder = a.task_dir(tid)
    assert not list(folder.glob("report-*")) and not list(folder.glob(".*tmp*"))  # the refused report is removed


def test_1_cancel_loses_to_done(two, outbox):
    a, b = two
    tid = claimed(a, outbox)
    after_first_read(b, lambda: a.update_task(tid, W1, "done", "ok"))
    with pytest.raises(BusError, match="changed meanwhile"):
        b.cancel_task(tid, ORCH)
    assert a.task(tid)["state"] == "done"


def test_1_ops_read_is_locked(two, outbox):
    """Inside ops.update_task, another process cannot write between the read and the write."""
    a, b = two
    tid = claimed(a, outbox)
    b.db.execute("PRAGMA busy_timeout=50")
    errors = []

    def cancel_now():
        try:
            b.cancel_task(tid, ORCH)
        except sqlite3.OperationalError as e:
            errors.append(str(e))
    after_first_read(a, cancel_now)
    ops.update_task(a, W1, tid, "done", "ok", deliver=outbox)
    assert errors and "locked" in errors[0] and a.task(tid)["state"] == "done"


# ---------- 2 [P1] sweep transitions conditional on the state and lease that were read ----------

def test_2_orphan_loses_to_worker_report(two, clock, outbox):
    a, b = two
    tid = claimed(a, outbox)
    clock.advance(16 * 60)

    def gone_but_reports(addr):  # the sweep asks liveness between its read and its write
        b.update_task(tid, W1, "done", "finished just now")
        return False
    acts = sweep(a, liveness=gone_but_reports, deliver=outbox)
    assert ("orphan", tid) not in acts
    assert a.task(tid)["state"] == "done"
    assert not any("orphaned" in body for _, body, _ in outbox.sent)


def test_2_queue_expiry_loses_to_claim(two, clock, outbox):
    a, b = two
    r = ops.create_task(a, ORCH, W1, "x", deliver=outbox)
    tid = r["task"]["id"]
    a.ack(r["message"]["id"], W1)  # so the sweep's first transaction is the queue expiry, after its read
    clock.advance(8 * DAY)
    before_first_tx(a, lambda: b.claim_task(tid, W1))
    acts = sweep(a, liveness=lambda x: True, deliver=outbox)
    assert ("expire_task", tid) not in acts and a.task(tid)["state"] == "claimed"


def test_2_bounce_loses_to_ack(two, clock, outbox):
    a, b = two
    outbox.fail = True
    m = send(a, ORCH, W1, "hi", deliver=outbox)
    clock.advance(2 * HOUR)
    before_first_tx(a, lambda: b.ack(m["id"], W1))
    assert ("bounce", m["id"]) not in sweep(a, liveness=lambda x: True, deliver=outbox)
    assert a.message(m["id"])["state"] == "acked"


# ---------- 3 [P1] the hard orphan limit only when liveness is unknown ----------

def test_3_live_worker_never_orphaned_by_time(bus, clock, outbox):
    tid = claimed(bus, outbox)
    clock.advance(15 * 60 + 2 * HOUR)  # far past lease + orphan_hard
    assert ("orphan", tid) not in sweep(bus, liveness=lambda a: True, deliver=outbox)
    assert bus.task(tid)["state"] == "claimed"


def test_3_unknown_worker_orphaned_after_hard_limit(bus, clock, outbox):
    tid = claimed(bus, outbox)
    clock.advance(15 * 60 + 30 * 60)
    assert ("orphan", tid) not in sweep(bus, liveness=lambda a: None, deliver=outbox)
    clock.advance(HOUR)
    assert ("orphan", tid) in sweep(bus, liveness=lambda a: None, deliver=outbox)


# ---------- 4 [P1] a start lost in a crash is recovered by the sweep ----------

def test_4_crash_after_final_update_recovered(bus, clock, outbox):
    a = claimed(bus, outbox)
    c = ops.create_task(bus, ORCH, W2, "c", after=[a], deliver=outbox)["task"]["id"]
    bus.update_task(a, W1, "done", "ok")  # store only: the process "crashed" before after_final
    assert bus.task(c)["woken_at"] is None
    acts = sweep(bus, liveness=lambda x: True, deliver=outbox)
    assert ("wake", c) in acts and outbox.sent[-1][0] == W2 and f"New task {c}" in outbox.sent[-1][1]
    assert ("wake", c) not in sweep(bus, liveness=lambda x: True, deliver=outbox)  # once


def test_4_crash_after_create_recovered(bus, outbox):
    t = bus.create_task(ORCH, W1, "x")  # store only: no wake was queued
    assert ("wake", t["id"]) in sweep(bus, liveness=lambda x: True, deliver=outbox)
    assert outbox.sent[-1][0] == W1


def test_4_crash_before_cannot_start_notice_recovered(bus, outbox):
    a = claimed(bus, outbox)
    c = ops.create_task(bus, ORCH, W2, "c", after=[a], deliver=outbox)["task"]["id"]
    bus.update_task(a, W1, "failed", "no")
    acts = sweep(bus, liveness=lambda x: True, deliver=outbox)
    assert ("stuck", c) in acts and f"task {c} cannot start: task {a} is failed" in outbox.sent[-1][1]
    n = len(outbox.sent)
    sweep(bus, liveness=lambda x: True, deliver=outbox)
    assert len(outbox.sent) == n  # told once


# ---------- 5 [P1] ack on read acks only what the read saw ----------

def test_5_report_after_read_stays_unacked(two, outbox):
    a, b = two  # a = the creator's process, b = the worker's process
    tid = claimed(a, outbox)
    root, now = b.root, b.now

    def report():  # its own connection: SQLite connections stay in their thread
        w = Bus(root=root, settings=Settings(), now=now)
        ops.update_task(w, W1, tid, "done", "late", deliver=outbox)
        w.close()
    worker = threading.Thread(target=report)

    def worker_reports_now():
        worker.start()
        worker.join(0.5)  # with the fix it waits for the creator's transaction; without it, it finishes here

    after_first_read(a, worker_reports_now)
    seen = ops.read_task(a, ORCH, tid)
    worker.join(15)
    assert not worker.is_alive()
    assert seen["state"] == "claimed"  # the creator saw the old state ...
    notice = [m for m in a.inbox(ORCH) if m["task_id"] == tid]
    assert len(notice) == 1 and "late" in notice[0]["body"]  # ... so the report is not acked


# ---------- 6 [P2] a dependent is woken once when its dependencies end together ----------

def test_6_two_dependencies_end_together(two, outbox):
    a, b = two
    d1, d2 = claimed(a, outbox), claimed(a, outbox, to=W2)
    c = ops.create_task(a, ORCH, "codex:w3", "c", after=[d1, d2], deliver=outbox)["task"]["id"]
    a.update_task(d1, W1, "done", "")
    b.update_task(d2, W2, "done", "")
    real = a.deps_state
    hit = []

    def deps_state(t):  # a has read c as "not woken"; b handles its own end first
        out = real(t)
        if not hit:
            hit.append(1)
            ops.after_final(b, d2, outbox)
        return out
    a.deps_state = deps_state
    ops.after_final(a, d1, outbox)
    assert sum(1 for to, body, _ in outbox.sent if to == "codex:w3") == 1
    assert len(a.inbox("codex:w3")) == 1 and a.task(c)["woken_at"]


def test_6_many_processes_wake_once(tmp_path, clock, outbox):
    root = tmp_path / "bus"
    a = Bus(root=root, settings=Settings(), now=clock)
    d = claimed(a, outbox)
    c = ops.create_task(a, ORCH, W2, "c", after=[d], deliver=outbox)["task"]["id"]
    a.update_task(d, W1, "done", "")
    gate, errors = threading.Barrier(8), []

    def one():
        b = Bus(root=root, settings=Settings(), now=clock)
        try:
            gate.wait()
            ops.after_final(b, d, outbox)
        except Exception as e:
            errors.append(e)
        finally:
            b.close()
    ts = [threading.Thread(target=one) for _ in range(8)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    assert not errors and len(a.inbox(W2)) == 1 and a.task(c)["woken_at"]
    a.close()


# ---------- 7 [P2] generated notices fit the message limit ----------

def test_7_full_length_note_is_cut_not_lost(bus, outbox):
    a = claimed(bus, outbox)
    c = ops.create_task(bus, ORCH, W2, "c", after=[a], deliver=outbox)["task"]["id"]
    r = ops.update_task(bus, W1, a, "done", "n" * MAX_MESSAGE_CHARS, report="r", deliver=outbox)
    assert r["notice"]["state"] == "delivered" and r["woken"] == [c]
    body = [b for to, b, _ in outbox.sent if to == ORCH][-1]
    assert len(body) <= MAX_MESSAGE_CHARS and CUT_MARK in body and f"{os.sep}report-" in body


def test_7_full_length_cancel_note_is_cut(bus, outbox):
    """The cut in queue_message itself: the cancel notice adds text around a full-length note."""
    tid = claimed(bus, outbox)
    t = ops.cancel_task(bus, ORCH, tid, "n" * MAX_MESSAGE_CHARS, deliver=outbox)
    assert t["state"] == "cancelled"
    to, body, _ = outbox.sent[-1]
    text = body.split("] ", 1)[1]  # the limit is on the text; the [bus from ...] header comes on top
    assert to == W1 and len(text) == MAX_MESSAGE_CHARS and body.endswith(CUT_MARK)


def test_7_long_title_refused_before_anything_is_stored(bus, outbox):
    with pytest.raises(BusError, match="title too long"):
        ops.create_task(bus, ORCH, W1, "t" * 201, deliver=outbox)
    assert bus.list_tasks() == [] and outbox.sent == []


def test_7_wake_with_max_title_fits(bus, outbox):
    r = ops.create_task(bus, ORCH, W1, "t" * 200, body="b", deliver=outbox)
    assert r["message"]["state"] == "delivered"


# ---------- 8 [P2] a retry is never sent from an old copy ----------

def test_8_acked_message_not_retried_from_stale_copy(two, clock, outbox):
    a, b = two
    outbox.fail = True
    m = send(a, ORCH, W1, "hi", deliver=outbox)
    outbox.fail = False
    stale = a.message(m["id"])
    b.ack(m["id"], W1)
    assert attempt(a, stale, outbox)["state"] == "acked" and outbox.sent == []


def test_8_two_processes_retry_once(two, clock, outbox):
    a, b = two
    outbox.fail = True
    m = send(a, ORCH, W1, "hi", deliver=outbox)
    outbox.fail = False
    copy_a, copy_b = a.message(m["id"]), b.message(m["id"])
    attempt(a, copy_a, outbox)
    attempt(b, copy_b, outbox)
    assert len(outbox.sent) == 1 and a.message(m["id"])["attempts"] == 2


# ---------- 9 [P2] explicit sweeps use the same lock ----------

def test_9_explicit_sweep_waits_for_running_sweep(two, clock, outbox, capsys):
    a, b = two
    tid = claimed(a, outbox)
    clock.advance(16 * 60)
    seen = []

    def deliver(to, body, sender):  # while a delivers, b (the OS timer) starts `bus sweep`
        if not seen:
            seen.append(run_sweep(b, liveness=lambda x: False, deliver=outbox))
            seen.append(run(["sweep"], bus=b, deliver=outbox))
        outbox(to, body, sender)
    acts = run_sweep(a, liveness=lambda x: False, deliver=deliver)
    assert ("orphan", tid) in acts and seen == [None, 0]
    assert "another sweep is running" in capsys.readouterr().out
    assert sum(1 for _, body, _ in outbox.sent if "orphaned" in body) == 1
    assert a.db.execute("SELECT COUNT(*) n FROM locks").fetchone()["n"] == 0  # released


# ---------- 10 [P2] a slow sweep keeps its lock; one that lost it stops ----------

def test_10_lock_renewed_during_slow_deliveries(two, clock, outbox):
    a, b = two
    for _ in range(3):
        claimed(a, outbox)
    clock.advance(16 * 60)
    blocked = []

    def slow(to, body, sender):  # each delivery takes 100 s: more than lock_ttl in total
        clock.advance(100)
        blocked.append(b.lock_acquire(LOCK, "other"))
        outbox(to, body, sender)
    run_sweep(a, liveness=lambda x: False, deliver=slow)
    assert blocked and not any(blocked)


def test_10_sweep_that_lost_its_lock_stops_delivering(two, clock, outbox):
    a, b = two
    ids = [claimed(a, outbox) for _ in range(3)]
    clock.advance(16 * 60)
    n0 = len(outbox.sent)

    def stuck(to, body, sender):  # one delivery hangs past lock_ttl; another process takes the lock
        clock.advance(a.settings.lock_ttl + 1)
        assert b.lock_acquire(LOCK, "other")
        outbox(to, body, sender)
    run_sweep(a, liveness=lambda x: False, deliver=stuck)
    assert len(outbox.sent) - n0 == 1  # it stopped after the first
    queued = [m for m in a.inbox(ORCH) if m["state"] == "queued"]
    assert len(queued) == 2 and {m["task_id"] for m in queued} <= set(ids)  # kept for the next sweep


# ---------- 11 [P2] an agy worker's end is not forgotten when its token is deleted ----------

def test_11_agy_worker_end_kept_until_orphan(bus, clock, outbox):
    conv = "conv-1"
    (bus.root / "agy").mkdir()
    (bus.root / "agy" / f"{conv}.env").write_text("ANTIGRAVITY_CSRF_TOKEN=x\nPID=999999\n")  # a dead PID
    tid = claimed(bus, outbox, to=f"agy:{conv}")
    clock.advance(5 * 60)  # lease not over yet
    acts = sweep(bus, deliver=outbox)  # real liveness
    assert ("delete_token", f"{conv}.env") not in acts  # kept: it proves the worker ended
    clock.advance(11 * 60)  # lease over, well before orphan_hard
    acts = sweep(bus, deliver=outbox)
    assert ("orphan", tid) in acts and ("delete_token", f"{conv}.env") in acts
    assert any(f"task {tid} orphaned" in b and "ended" in b for _, b, _ in outbox.sent)


# ---------- 12 [P2] a dependency is not archived while a dependent waits ----------

def test_12_referenced_done_task_kept(bus, clock, outbox):
    a = claimed(bus, outbox)
    bus.update_task(a, W1, "done", "ok")
    clock.advance(13 * DAY)
    b = claimed(bus, outbox, to=W2)
    c = ops.create_task(bus, ORCH, "codex:w3", "c", after=[a, b], deliver=outbox)["task"]["id"]
    clock.advance(2 * DAY)  # a is past keep_final_tasks
    assert ("archive_task", a) not in sweep(bus, liveness=lambda x: True, deliver=outbox)
    ops.update_task(bus, W2, b, "done", "", deliver=outbox)
    assert bus.task(c)["woken_at"]  # both dependencies done: c started
    bus.claim_task(c, "codex:w3")
    ops.update_task(bus, "codex:w3", c, "done", "", deliver=outbox)
    assert ("archive_task", a) in sweep(bus, liveness=lambda x: True, deliver=outbox)


# ---------- 13 [P2] migration from an old database by many processes at once ----------

OLD_TASKS = """CREATE TABLE tasks (id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT NOT NULL, body TEXT NOT NULL
DEFAULT '', creator TEXT NOT NULL, assignee TEXT, owner TEXT, state TEXT NOT NULL, note TEXT NOT NULL DEFAULT '',
report_path TEXT, created_at REAL NOT NULL, updated_at REAL NOT NULL, lease_until REAL, ended_at REAL)"""


def old_db(root):
    root.mkdir()
    con = sqlite3.connect(root / "bus.db")
    con.execute("PRAGMA journal_mode=WAL")  # as every bus.db since POC 1
    con.execute(OLD_TASKS)
    con.execute("INSERT INTO tasks (title, creator, state, created_at, updated_at) VALUES ('old', 'x', 'done', 1, 1)")
    con.commit()
    con.close()


def test_13_other_process_migrates_between_check_and_alter(tmp_path, clock):
    """Fixed point: another process opens the old database right after this one read the columns
    under its write lock. It must wait, then find the columns there and add nothing."""
    root = tmp_path / "bus"
    old_db(root)
    other, errors = [], []

    def open_other():
        try:
            Bus(root=root, settings=Settings(), now=clock).close()
        except Exception as e:
            errors.append(e)

    class Racy(Bus):
        reads = 0

        def _columns(self):
            cols = super()._columns()
            self.reads += 1
            if self.reads == 2 and not other:  # the read just before the ALTER
                other.append(threading.Thread(target=open_other))
                other[0].start()
                other[0].join(0.5)  # without the lock it migrates now, and our ALTER then fails
            return cols

    Racy(root=root, settings=Settings(), now=clock).close()
    other[0].join(15)
    assert other and not errors


def test_13_concurrent_migration(tmp_path, clock):
    root = tmp_path / "bus"
    old_db(root)
    gate, errors = threading.Barrier(8), []

    def one():
        try:
            gate.wait()
            Bus(root=root, settings=Settings(), now=clock).close()
        except Exception as e:
            errors.append(e)
    ts = [threading.Thread(target=one) for _ in range(8)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    assert not errors
    b = Bus(root=root, settings=Settings(), now=clock)
    assert {"after", "woken_at", "stuck_at"} <= {r["name"] for r in b.db.execute("PRAGMA table_info(tasks)")}
    assert b.task(1)["after"] == []
    b.close()


# ---------- 14 [P2] bad targets refused; one bad record cannot stop the sweep ----------

@pytest.mark.parametrize("addr", ["agy:../bad", "agy:-x", "agy:a.b", "claude:a/b", "codex:-h", "claude:.x",
                                  "codex:a\nb", "claude:", "claude:?", "x:y"])
def test_14_bad_addresses(addr):
    with pytest.raises(BusError):
        split_address(addr)


def test_14_good_addresses():
    for addr in ("claude:poc2-orch", "claude:審查 1", "codex:019b2c4e-7f1a-7c3d-9e2f-0a1b2c3d4e5f",
                 "agy:2561e596-1b2c-4d5e-8f90-123456789abc"):
        split_address(addr)


def test_14_bad_target_refused_everywhere(bus, outbox):
    with pytest.raises(BusError):
        ops.create_task(bus, ORCH, "agy:../bad", "x", deliver=outbox)
    s = Server(bus, agent="agy", deliver=outbox)
    s.detected = None
    with pytest.raises(BusError):
        s.me({"me": "agy:../bad"})


def test_14_liveness_error_does_not_stop_sweep(bus, clock, outbox):
    t1, t2 = claimed(bus, outbox), claimed(bus, outbox, to=W2)
    clock.advance(16 * 60)

    def live(addr):
        if addr == W1:
            raise OSError("broken registry")
        return False
    acts = sweep(bus, liveness=live, deliver=outbox)
    assert ("orphan", t2) in acts and bus.task(t1)["state"] == "claimed"  # t1: unknown, waits for orphan_hard


def test_14_real_liveness_survives_unreadable_token(bus):
    (bus.root / "agy").mkdir()
    (bus.root / "agy" / "c1.env").mkdir()  # a folder where a file should be
    assert liveness(bus, "agy:c1") is None


# ---------- 15 [P2] the OS timer sees the same agent folders as the sessions ----------

def test_15_timer_passes_agent_dirs(tmp_path, monkeypatch):
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", "/x/claude-cfg")
    monkeypatch.setenv("CODEX_HOME", "/x/codex-home")
    monkeypatch.setenv("AGENT_BUS_DIR", "/x/bus")
    import plistlib
    p = timer.plan("install", home=tmp_path, platform="darwin", uid=501)
    env = plistlib.loads(next(iter(p["write"].values())).encode())["EnvironmentVariables"]
    assert env["CLAUDE_CONFIG_DIR"] == "/x/claude-cfg" and env["CODEX_HOME"] == "/x/codex-home"
    service = timer.plan("install", home=tmp_path, platform="linux")["write"]
    text = next(v for k, v in service.items() if k.endswith(".service"))
    assert 'Environment="CLAUDE_CONFIG_DIR=/x/claude-cfg"' in text and 'Environment="CODEX_HOME=/x/codex-home"' in text


def test_15_timer_leaves_unset_dirs_out(tmp_path, monkeypatch):
    for k in timer.PASS_ENV:
        monkeypatch.delenv(k, raising=False)
    import plistlib
    p = timer.plan("install", home=tmp_path, platform="darwin", uid=501)
    env = plistlib.loads(next(iter(p["write"].values())).encode())["EnvironmentVariables"]
    assert set(env) == {"PATH"}


# ---------- second review (agy, 2026-12-07; DESIGN.md 7.7) ----------

def test_a1_in_flight_attempt_not_claimed_twice(two, outbox):
    """The clock gives the same time twice (frozen here): the second claim of one copy must still fail."""
    a, b = two
    outbox.fail = True
    m = send(a, ORCH, W1, "hi", deliver=outbox)
    outbox.fail = False
    copy = a.message(m["id"])
    inner = []

    def slow(to, body, sender):  # while a delivers, b retries the same copy
        if not inner:
            inner.append(attempt(b, dict(copy), outbox))
        outbox(to, body, sender)
    attempt(a, dict(copy), slow)
    assert len(outbox.sent) == 1 and a.message(m["id"])["attempts"] == 2


def test_a2_claim_does_not_ack_a_cancel_notice(two, outbox):
    """A cancel between the claim and its ack: the cancel notice must stay unacked."""
    a, b = two  # a = the creator's process, b = the worker's process
    tid = ops.create_task(a, ORCH, W1, "x", deliver=outbox)["task"]["id"]
    a.db.execute("PRAGMA busy_timeout=50")
    real, tried = b.ack_task_messages, []

    def ack(task_id, who):
        if not tried:
            tried.append(1)
            try:
                ops.cancel_task(a, ORCH, tid, "stop", deliver=outbox)
            except sqlite3.OperationalError:  # locked out: the fix
                pass
        real(task_id, who)
    b.ack_task_messages = ack
    b.claim_task(tid, W1)
    if a.task(tid)["state"] != "cancelled":
        a.db.execute("PRAGMA busy_timeout=10000")
        ops.cancel_task(a, ORCH, tid, "stop", deliver=outbox)
    notes = a.db.execute("SELECT state FROM messages WHERE task_id=? AND recipient=? AND body LIKE '%cancelled by%'",
                         (tid, W1)).fetchall()
    assert len(notes) == 1 and notes[0]["state"] == "delivered"


def test_a3_archive_cannot_slip_between_create_check_and_insert(two, clock, outbox):
    a, b = two
    d = claimed(a, outbox)
    a.update_task(d, W1, "done", "")
    clock.advance(15 * DAY)
    a.db.execute("PRAGMA busy_timeout=50")

    def sweep_now():
        try:
            sweep(a, liveness=lambda x: True, deliver=outbox)
        except sqlite3.OperationalError:  # locked out: the fix
            pass
    after_first_read(b, sweep_now)  # b has checked that d exists
    c = b.create_task(ORCH, W2, "c", after=[d])
    assert b.deps_state(c)[0] == "ready"  # d is still there, and done


def test_a3_update_and_notice_commit_together(bus, outbox, monkeypatch):
    """A failure while the notice is stored rolls the update back: no done task without its notice."""
    tid = claimed(bus, outbox)

    def broken(*a, **k):
        raise sqlite3.OperationalError("disk I/O error")
    monkeypatch.setattr(ops, "queue_message", broken)
    with pytest.raises(sqlite3.OperationalError):
        ops.update_task(bus, W1, tid, "done", "ok", deliver=outbox)
    assert bus.task(tid)["state"] == "claimed"


def test_a4_retry_waits_longer_than_one_delivery(tmp_path):
    assert Settings().retry_after > DELIVERY_TIMEOUT and Settings().lock_ttl > DELIVERY_TIMEOUT
    (tmp_path / "config.json").write_text('{"settings": {"retry_after": 30}}')
    with pytest.raises(ValueError, match="retry_after"):
        Settings.load(tmp_path)


def test_a5_orphan_loses_to_lease_extension(two, clock, outbox):
    a, b = two
    tid = claimed(a, outbox)
    clock.advance(16 * 60)

    def gone_but_heartbeat(addr):  # between the sweep's read and its write, the worker extends its lease
        b.heartbeat(tid, W1)
        return False
    assert ("orphan", tid) not in sweep(a, liveness=gone_but_heartbeat, deliver=outbox)
    assert a.task(tid)["state"] == "claimed"


def test_a6_list_mine_acks_only_what_it_read(two, outbox):
    a, b = two
    tid = claimed(a, outbox)
    root, now = b.root, b.now

    def report():
        w = Bus(root=root, settings=Settings(), now=now)
        ops.update_task(w, W1, tid, "done", "late", deliver=outbox)
        w.close()
    worker = threading.Thread(target=report)
    real = a.list_tasks

    def list_tasks(state=None, who=None):
        rows = real(state, who)
        if not worker.is_alive() and worker.ident is None:
            worker.start()
            worker.join(0.5)
        return rows
    a.list_tasks = list_tasks
    rows = ops.list_tasks(a, ORCH, mine=True)
    worker.join(15)
    assert [t["state"] for t in rows if t["id"] == tid] == ["claimed"]
    assert any("late" in m["body"] for m in a.inbox(ORCH))  # not acked


def test_a8_plain_list_takes_no_write_lock(two, outbox):
    a, b = two
    claimed(a, outbox)
    a.db.execute("PRAGMA busy_timeout=50")
    b.db.execute("BEGIN IMMEDIATE")  # another process holds the write lock
    try:
        assert len(ops.list_tasks(a, ORCH)) == 1
    finally:
        b.db.execute("ROLLBACK")


def test_a7_tmp_names_unique_between_threads():
    names = set()

    def one():
        names.add(tmp_name("report.md"))
    ts = [threading.Thread(target=one) for _ in range(4)] + [threading.Thread(target=one)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    names.add(tmp_name("report.md"))
    assert len(names) == 6 and all(n.startswith(".report.md.tmp") for n in names)


# ---------- third review (Codex, 2026-12-07; DESIGN.md 7.8) ----------

def _hold_write_lock(root, clock, seconds=9):
    """Another process holds the write lock; while it does, the clock moves on `seconds`."""
    import time as _time
    held = threading.Event()

    def run():
        con = sqlite3.connect(root / "bus.db", isolation_level=None)
        con.execute("BEGIN IMMEDIATE")
        held.set()
        _time.sleep(0.3)
        clock.advance(seconds)
        con.execute("COMMIT")
        con.close()
    t = threading.Thread(target=run)
    t.start()
    held.wait(5)
    return t


def test_c1_sent_but_save_waited_is_not_a_failed_attempt(bus, outbox):
    from agent_bus.deliver import queue_message
    m = queue_message(bus, ORCH, W1, "hi")
    real, calls = bus.mark_delivered, []

    def save_waits_once(mid):
        calls.append(1)
        if len(calls) == 1:
            raise sqlite3.OperationalError("database is locked")
        real(mid)
    bus.mark_delivered = save_waits_once
    r = attempt(bus, bus.message(m["id"]), outbox)
    assert r["state"] == "delivered" and r["error"] is None and len(outbox.sent) == 1


def test_c1_save_never_possible_is_logged_not_failed(bus, outbox):
    from agent_bus.deliver import queue_message
    m = queue_message(bus, ORCH, W1, "hi")

    def locked(mid):
        raise sqlite3.OperationalError("database is locked")
    bus.mark_delivered = locked
    r = attempt(bus, bus.message(m["id"]), outbox)
    assert r["state"] == "queued" and r["error"] is None  # not recorded as a send error
    assert "delivered_not_saved" in (bus.root / "bus.log").read_text()


def test_c2_attempt_time_is_taken_after_the_lock_wait(two, clock):
    from agent_bus.deliver import queue_message
    a, _ = two
    m = queue_message(a, ORCH, W1, "hi")
    t0 = clock()
    holder = _hold_write_lock(a.root, clock)
    assert a.claim_attempt(a.message(m["id"]))
    holder.join(5)
    assert a.message(m["id"])["updated_at"] == t0 + 9


def test_c2_lock_renewal_time_is_taken_after_the_lock_wait(two, clock):
    a, _ = two
    assert a.lock_acquire(LOCK, "me")
    t0 = clock()
    holder = _hold_write_lock(a.root, clock)
    assert a.lock_renew(LOCK, "me")
    holder.join(5)
    until = a.db.execute("SELECT until FROM locks WHERE name=?", (LOCK,)).fetchone()["until"]
    assert until == t0 + 9 + a.settings.lock_ttl


def test_c2_retry_after_covers_delivery_and_lock_wait(tmp_path):
    (tmp_path / "config.json").write_text('{"settings": {"retry_after": 75}}')
    with pytest.raises(ValueError, match="retry_after"):
        Settings.load(tmp_path)
    (tmp_path / "config.json").write_text('{"settings": {"retry_after": 80, "lock_ttl": 80}}')
    assert Settings.load(tmp_path).retry_after == 80


def test_c3_database_lock_is_a_tool_error_not_a_crash(bus, outbox):
    s = Server(bus, agent="claude", deliver=outbox)
    s.detected = ORCH

    def locked(name, args):
        raise sqlite3.OperationalError("database is locked")
    s.call = locked
    r = s.handle({"method": "tools/call", "params": {"name": "task_list", "arguments": {}}})
    assert r["isError"] is True and "database busy" in r["content"][0]["text"]


def test_c4_rollback_keeps_the_committed_report(bus, outbox, monkeypatch):
    tid = claimed(bus, outbox)
    ops.update_task(bus, W1, tid, "running", "", report="A", deliver=outbox)
    path_a = bus.task(tid)["report_path"]

    def broken(*a, **k):
        raise sqlite3.OperationalError("disk I/O error")
    monkeypatch.setattr(ops, "queue_message", broken)
    with pytest.raises(sqlite3.OperationalError):
        ops.update_task(bus, W1, tid, "done", "", report="B", deliver=outbox)
    t = bus.task(tid)
    assert t["state"] == "running" and t["report_path"] == path_a and open(path_a).read() == "A"
    assert [p.name for p in bus.task_dir(tid).glob("report-*")] == [os.path.basename(path_a)]  # B removed


def test_c4_new_report_replaces_the_old_file(bus, outbox):
    tid = claimed(bus, outbox)
    ops.update_task(bus, W1, tid, "running", "", report="A", deliver=outbox)
    ops.update_task(bus, W1, tid, "done", "", report="C", deliver=outbox)
    path = bus.task(tid)["report_path"]
    assert open(path).read() == "C" and [p.name for p in bus.task_dir(tid).glob("report-*")] == [os.path.basename(path)]


def test_c5_log_that_vanishes_during_rotation(bus, outbox, monkeypatch):
    bus.settings.log_max_bytes = 10
    (bus.root / "timer.log").write_text("x" * 50)
    real = os.replace

    def gone(src, dst):  # another sweep rotated it first
        if str(src).endswith("timer.log"):
            raise FileNotFoundError(src)
        return real(src, dst)
    monkeypatch.setattr(os, "replace", gone)
    sweep(bus, liveness=lambda a: True, deliver=outbox)  # no error


def test_c5_tmp_file_that_vanishes_during_cleanup(bus, clock, outbox, monkeypatch):
    import pathlib
    f = bus.root / "tasks" / ".x.tmp1"
    f.write_text("x")
    real, seen = pathlib.Path.stat, []

    def stat(self, *a, **k):
        if self.name == ".x.tmp1":
            seen.append(1)
            if len(seen) > 1:  # it is gone after the existence check
                raise FileNotFoundError(str(self))
        return real(self, *a, **k)
    monkeypatch.setattr(pathlib.Path, "stat", stat)
    sweep(bus, liveness=lambda a: True, deliver=outbox)  # no error
    assert len(seen) == 2


# ---------- Linux test on Ubuntu (2026-12-07): modes under a default ACL, timer PATH ----------

ROOT = __import__("pathlib").Path(__file__).resolve().parent.parent


def acl_dir(tmp_path):
    """A folder with a default ACL that gives the group rwx, as some shared data folders have.

    With a default ACL, Linux ignores the umask for new files. Skip where setfacl or ACLs are missing.
    """
    import shutil
    import subprocess
    if not shutil.which("setfacl"):
        pytest.skip("setfacl is not installed")
    d = tmp_path / "acl"
    d.mkdir()
    r = subprocess.run(["setfacl", "-d", "-m", "u::rwx,g::rwx,o::---", str(d)], capture_output=True)
    old = os.umask(0o077)
    try:
        probe = d / "probe"
        probe.mkdir()
        inherited = probe.stat().st_mode & 0o070
    finally:
        os.umask(old)
    if r.returncode != 0 or not inherited:
        pytest.skip("no default ACL support here")
    return d


def private_modes(root):
    """Paths under root (root included) that give any access to group or others."""
    return [(str(p), oct(p.stat().st_mode & 0o777)) for p in [root, *root.rglob("*")] if p.stat().st_mode & 0o077]


def test_l1_bus_modes_under_default_acl(tmp_path):
    b = Bus(root=acl_dir(tmp_path) / "bus")
    b.db.execute("PRAGMA wal_checkpoint")
    assert private_modes(b.root) == []


def test_l1_agy_token_mode_under_default_acl(tmp_path):
    from agent_bus.deliver import agy_capture
    root = acl_dir(tmp_path) / "bus"
    env = {"ANTIGRAVITY_CSRF_TOKEN": "test-token", "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:1",
           "ANTIGRAVITY_CONVERSATION_ID": "c1"}
    agy_capture(root, env=env, chain=[(os.getpid(), "agy")])
    assert "ANTIGRAVITY_CSRF_TOKEN=test-token" in (root / "agy" / "c1.env").read_text()
    assert private_modes(root) == []


@pytest.mark.skipif(os.name == "nt", reason="launchd and systemd files are built on those systems")
def test_l4_timer_path_without_tool_dir_on_path(tmp_path, monkeypatch):
    """The install shell lacks ~/.local/bin on PATH: the unit still gets the folder that delivery uses."""
    from agent_bus import deliver
    tools = tmp_path / "tools"
    tools.mkdir()
    (tools / "codex").write_text("#!/bin/sh\n")
    (tools / "codex").chmod(0o755)
    monkeypatch.setenv("PATH", str(tmp_path / "empty"))
    monkeypatch.setattr(deliver, "EXTRA_PATH", [str(tools)])
    service = timer.plan("install", home=tmp_path, platform="linux")["write"]
    text = next(v for k, v in service.items() if k.endswith(".service"))
    assert f'Environment="PATH={tools}:/usr/bin:/bin:/usr/sbin:/sbin"' in text


# ---------- Claude registry entry for a reused PID (procStart check) ----------

def claude_registry(tmp_path, monkeypatch, **fields):
    """One registry entry for this test process, named w1, in a private CLAUDE_CONFIG_DIR."""
    import json
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path / "claude"))
    d = tmp_path / "claude" / "sessions"
    d.mkdir(parents=True, exist_ok=True)
    e = {"pid": os.getpid(), "name": "w1", "messagingSocketPath": str(tmp_path / "w1.sock"), **fields}
    (d / f"{os.getpid()}.json").write_text(json.dumps(e))


def needs_proc():
    from agent_bus.deliver import proc_start
    if proc_start(os.getpid()) is None:
        pytest.skip("proc_start(os.getpid()) is None: no start-time check on this system")
    return proc_start(os.getpid())


def other_start(start):
    """A start time in the same format as start, but a different one (Linux: ticks; macOS: a UTC date)."""
    return str(int(start) + 1) if start.isdigit() else "Thu Jan  1 00:00:00 1970"


def test_l2_stale_entry_for_reused_pid_is_not_live(bus, tmp_path, monkeypatch):
    start = needs_proc()
    claude_registry(tmp_path, monkeypatch, procStart=other_start(start))  # the PID now runs another process
    assert liveness(bus, "claude:w1") is False
    claude_registry(tmp_path, monkeypatch, procStart=start)
    assert liveness(bus, "claude:w1") is True


def test_l2_entry_without_start_time_uses_pid_only(bus, tmp_path, monkeypatch):
    from agent_bus import deliver
    claude_registry(tmp_path, monkeypatch)  # no procStart field
    assert liveness(bus, "claude:w1") is True
    claude_registry(tmp_path, monkeypatch, procStart="999")
    monkeypatch.setattr(deliver, "proc_start", lambda pid: None)  # a system without /proc: no check
    assert liveness(bus, "claude:w1") is True


def test_l2_identity_skips_stale_entry(tmp_path, monkeypatch):
    from agent_bus import deliver
    start = needs_proc()
    monkeypatch.setattr(deliver, "parent_chain", lambda: [(os.getpid(), "claude")])
    claude_registry(tmp_path, monkeypatch, procStart=other_start(start))
    assert deliver.detect_identity("claude") is None
    claude_registry(tmp_path, monkeypatch, procStart=start)
    assert deliver.detect_identity("claude") == "claude:w1"


@pytest.mark.skipif(not os.path.exists("/proc/uptime"), reason="Linux /proc only")
def test_l2_proc_start_is_the_start_time(tmp_path):
    """Checked against the uptime, not against proc_start itself. The program name holds ') ' (comm parsing)."""
    import shutil
    import subprocess
    import time
    from agent_bus.deliver import proc_start
    needs_proc()
    prog = tmp_path / "a) b c"
    shutil.copy(shutil.which("sleep"), prog)
    p = subprocess.Popen([str(prog), "5"])
    try:
        up = float(open("/proc/uptime").read().split()[0])
        tick = os.sysconf("SC_CLK_TCK")
        start = proc_start(p.pid)
        assert start is not None and start.isdigit()
        assert abs(int(start) - up * tick) < 2 * tick  # the child started less than 2 s ago
    finally:
        p.kill()
        p.wait()


def test_l2_start_compare_ignores_space_padding(bus, tmp_path, monkeypatch):
    from agent_bus import deliver
    monkeypatch.setattr(deliver, "proc_start", lambda pid: "Sat Dec 5 15:50:41 2026")
    claude_registry(tmp_path, monkeypatch, procStart="Sat Dec  5 15:50:41 2026")  # the day padded with a space
    assert liveness(bus, "claude:w1") is True
    claude_registry(tmp_path, monkeypatch, procStart="Sat Dec  5 15:50:42 2026")  # one second later: another process
    assert liveness(bus, "claude:w1") is False


def test_l2_darwin_start_from_sysctl(monkeypatch):
    """The macOS branch with a fake libc, so it runs on every system. The time zone is not UTC on purpose."""
    import ctypes
    import struct
    import time
    from agent_bus.oslayer import posix
    zone = hasattr(time, "tzset")  # Windows has no tzset: the test runs, but in the local time zone
    if zone:
        monkeypatch.setenv("TZ", "Asia/Taipei")
        time.tzset()
    calls, sec = [], 1796485841  # Sat Dec  5 15:50:41 2026 UTC

    class Libc:
        def sysctl(self, mib, n, buf, size_ref, newp, newlen):
            calls.append(list(mib)[:n])
            if mib[3] == 404:  # a dead PID: no entry
                size_ref._obj.value = 0
                return 0
            ctypes.memmove(buf, struct.pack("qi", sec, 81324), 12)
            size_ref._obj.value = 648
            return 0
    monkeypatch.setattr(ctypes, "CDLL", lambda *a, **k: Libc())
    try:
        assert posix.darwin_start(11595) == "Sat Dec  5 15:50:41 2026"
        assert calls == [[1, 14, 1, 11595]]  # CTL_KERN, KERN_PROC, KERN_PROC_PID, pid
        assert posix.darwin_start(404) is None
        assert posix.darwin_start("x") is None
    finally:
        monkeypatch.undo()
        if zone:
            time.tzset()


@pytest.mark.skipif(__import__("sys").platform != "darwin", reason="macOS only")
def test_l2_darwin_start_matches_ps():
    """Checked against ps, not against proc_start itself."""
    import subprocess
    from agent_bus.deliver import proc_start
    p = subprocess.Popen(["sleep", "5"])
    try:
        env = dict(os.environ, TZ="UTC", LC_ALL="C")
        ps = subprocess.run(["ps", "-o", "lstart=", "-p", str(p.pid)], env=env, capture_output=True, text=True).stdout
        assert " ".join(proc_start(p.pid).split()) == " ".join(ps.split())
    finally:
        p.kill()
        p.wait()

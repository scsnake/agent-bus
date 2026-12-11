"""The sweep and the file lifecycle rules (DESIGN.md section 6)."""
import json
import os
import subprocess

from conftest import DAY, HOUR

from agent_bus import ops
from agent_bus.delivery import send
from agent_bus.sweep import gc, maybe_sweep, sweep

ORCH, WORKER = "claude:orch", "codex:w1"


def dead_pid():
    p = subprocess.Popen(["true"])
    p.wait()
    return p.pid


def kinds(actions):
    return sorted(k for k, _ in actions)


def done_task(bus, outbox, report=None):
    t = ops.create_task(bus, ORCH, WORKER, "build it", deliver=outbox)["task"]
    bus.claim_task(t["id"], WORKER)
    ops.update_task(bus, WORKER, t["id"], "done", "ok", report=report, deliver=outbox)
    return t["id"]


# ---------- Rule 2 and 3: messages ----------

def test_acked_message_deleted_after_7_days(bus, clock, outbox):
    m = send(bus, ORCH, WORKER, "hi", deliver=outbox)
    bus.ack(m["id"], WORKER)
    clock.advance(7 * DAY - 60)
    assert sweep(bus, liveness=lambda a: True, deliver=outbox) == []
    clock.advance(120)
    assert ("delete_message", m["id"]) in sweep(bus, liveness=lambda a: True, deliver=outbox)
    assert bus.db.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 0


def test_undelivered_message_bounces_and_tells_sender(bus, clock, outbox):
    outbox.fail = True
    m = send(bus, ORCH, WORKER, "hi", deliver=outbox)
    assert m["state"] == "queued" and "not reachable" in m["error"]
    outbox.fail = False
    clock.advance(HOUR + 1)
    assert ("bounce", m["id"]) in sweep(bus, liveness=lambda a: True, deliver=outbox)
    assert bus.message(m["id"])["state"] == "bounced"
    (to, body, sender), = outbox.sent
    assert to == ORCH and sender == "bus" and "undeliverable to codex:w1" in body


def test_delivered_unacked_message_expires_without_notice(bus, clock, outbox):
    m = send(bus, ORCH, WORKER, "hi", deliver=outbox)
    clock.advance(HOUR + 1)
    assert ("expire", m["id"]) in sweep(bus, liveness=lambda a: True, deliver=outbox)
    assert bus.message(m["id"])["state"] == "expired"
    assert len(outbox.sent) == 1  # only the original message


def test_expired_and_bounced_deleted_after_1_day(bus, clock, outbox):
    m = send(bus, ORCH, WORKER, "hi", deliver=outbox)
    clock.advance(HOUR + 1)
    sweep(bus, liveness=lambda a: True, deliver=outbox)
    clock.advance(DAY + 1)
    assert ("delete_message", m["id"]) in sweep(bus, liveness=lambda a: True, deliver=outbox)


def test_bounce_notice_never_bounces_again(bus, clock, outbox):
    outbox.fail = True
    send(bus, ORCH, WORKER, "hi", deliver=outbox)
    for _ in range(4):  # the notices also fail and expire: there must be no endless chain
        clock.advance(HOUR + 1)
        sweep(bus, liveness=lambda a: True, deliver=outbox)
    clock.advance(2 * DAY)
    sweep(bus, liveness=lambda a: True, deliver=outbox)
    assert bus.db.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 0


# ---------- Rule 2: task leases ----------

def test_lease_over_and_owner_gone_is_orphaned(bus, clock, outbox):
    t = ops.create_task(bus, ORCH, WORKER, "x", deliver=outbox)["task"]
    bus.claim_task(t["id"], WORKER)
    clock.advance(15 * 60 + 1)
    assert ("orphan", t["id"]) in sweep(bus, liveness=lambda a: False, deliver=outbox)
    assert bus.task(t["id"])["state"] == "orphaned"
    assert outbox.sent[-1][0] == ORCH and "orphaned" in outbox.sent[-1][1]


def test_lease_over_but_owner_alive_is_kept(bus, clock, outbox):
    t = ops.create_task(bus, ORCH, WORKER, "x", deliver=outbox)["task"]
    bus.claim_task(t["id"], WORKER)
    clock.advance(30 * 60)
    assert ("orphan", t["id"]) not in sweep(bus, liveness=lambda a: True, deliver=outbox)
    assert bus.task(t["id"])["state"] == "claimed"


def test_unknown_liveness_orphaned_after_hard_limit(bus, clock, outbox):
    t = ops.create_task(bus, ORCH, WORKER, "x", deliver=outbox)["task"]
    bus.claim_task(t["id"], WORKER)
    clock.advance(15 * 60 + 30 * 60)  # lease over by 30 min: still inside orphan_hard (1 h)
    assert ("orphan", t["id"]) not in sweep(bus, liveness=lambda a: None, deliver=outbox)
    clock.advance(HOUR)
    assert ("orphan", t["id"]) in sweep(bus, liveness=lambda a: None, deliver=outbox)


def test_worker_update_extends_lease(bus, clock, outbox):
    t = ops.create_task(bus, ORCH, WORKER, "x", deliver=outbox)["task"]
    bus.claim_task(t["id"], WORKER)
    clock.advance(10 * 60)
    ops.update_task(bus, WORKER, t["id"], "running", "half way", deliver=outbox)
    clock.advance(10 * 60)  # 20 min after the claim, 10 min after the update
    sweep(bus, liveness=lambda a: False, deliver=outbox)
    assert bus.task(t["id"])["state"] == "running"


# ---------- Rule 3 and 4: final tasks ----------

def test_final_task_archived_after_14_days_with_folder_and_messages(bus, clock, outbox):
    tid = done_task(bus, outbox, report="# result\nall good")
    folder = bus.task_dir(tid)
    path = bus.task(tid)["report_path"]
    assert path.startswith(str(folder)) and open(path).read().startswith("# result")
    clock.advance(14 * DAY - 60)
    assert ("archive_task", tid) not in sweep(bus, liveness=lambda a: True, deliver=outbox)
    clock.advance(120)
    assert ("archive_task", tid) in sweep(bus, liveness=lambda a: True, deliver=outbox)
    assert not folder.exists()
    assert bus.db.execute("SELECT COUNT(*) FROM tasks").fetchone()[0] == 0
    assert bus.db.execute("SELECT COUNT(*) FROM messages WHERE task_id=?", (tid,)).fetchone()[0] == 0
    line = json.loads((bus.root / "archive.jsonl").read_text().splitlines()[-1])
    assert line["id"] == tid and line["state"] == "done" and "body" not in line


def test_report_stays_inside_bus_dir(bus, outbox):
    tid = done_task(bus, outbox, report="r")
    path = bus.task(tid)["report_path"]
    assert path.startswith(str(bus.root / "tasks"))


# ---------- Rule 2: agy token files ----------

def test_agy_token_of_ended_process_deleted(bus, outbox):
    d = bus.root / "agy"
    d.mkdir()
    (d / "dead.env").write_text(f"ANTIGRAVITY_CSRF_TOKEN=x\nPID={dead_pid()}\n")
    (d / "live.env").write_text(f"ANTIGRAVITY_CSRF_TOKEN=x\nPID={os.getpid()}\n")
    acts = sweep(bus, liveness=lambda a: True, deliver=outbox)
    assert ("delete_token", "dead.env") in acts and ("delete_token", "live.env") not in acts
    assert not (d / "dead.env").exists() and (d / "live.env").exists()


# ---------- Rule 6: tmp files ----------

def test_old_tmp_files_deleted_new_kept(bus, clock, outbox):
    old = bus.root / "tasks" / ".report.md.tmp123"
    new = bus.root / ".x.tmp456"
    for f in (old, new):
        f.write_text("partial")
    os.utime(old, (clock() - 2 * HOUR, clock() - 2 * HOUR))
    os.utime(new, (clock(), clock()))
    acts = sweep(bus, liveness=lambda a: True, deliver=outbox)
    assert ("delete_tmp", "tasks/.report.md.tmp123") in acts
    assert not old.exists() and new.exists()


# ---------- Rule 3: log size ----------

def test_log_rotated_over_limit_one_old_file_kept(bus, outbox):
    bus.settings.log_max_bytes = 100
    log = bus.root / "bus.log"
    log.write_text("x" * 200)
    (bus.root / "bus.log.1").write_text("older")
    assert ("rotate", "bus.log") in sweep(bus, liveness=lambda a: True, deliver=outbox)
    assert (bus.root / "bus.log.1").read_text().startswith("xxx")  # the older .1 was replaced
    assert sorted(p.name for p in bus.root.glob("bus.log*")) in (["bus.log", "bus.log.1"], ["bus.log.1"])


# ---------- general ----------

def test_dry_run_changes_nothing(bus, clock, outbox):
    tid = done_task(bus, outbox, report="r")
    outbox.fail = True
    m = send(bus, ORCH, WORKER, "hi", deliver=outbox)
    clock.advance(30 * DAY)
    before = (bus.db.execute("SELECT COUNT(*) FROM tasks").fetchone()[0],
              bus.db.execute("SELECT COUNT(*) FROM messages").fetchone()[0])
    acts = sweep(bus, liveness=lambda a: False, deliver=outbox, dry_run=True)
    assert ("archive_task", tid) in acts and ("bounce", m["id"]) in acts
    after = (bus.db.execute("SELECT COUNT(*) FROM tasks").fetchone()[0],
             bus.db.execute("SELECT COUNT(*) FROM messages").fetchone()[0])
    assert before == after and bus.task_dir(tid).exists()
    assert bus.message(m["id"])["state"] == "queued"


def test_sweep_twice_second_finds_nothing(bus, clock, outbox):
    done_task(bus, outbox, report="r")
    send(bus, ORCH, WORKER, "hi", deliver=outbox)
    clock.advance(30 * DAY)
    assert sweep(bus, liveness=lambda a: False, deliver=outbox)
    # notices from the first run are new records with their own end times: run past them too
    clock.advance(30 * DAY)
    sweep(bus, liveness=lambda a: False, deliver=outbox)
    assert sweep(bus, liveness=lambda a: False, deliver=outbox) == []
    assert bus.db.execute("SELECT COUNT(*) FROM tasks").fetchone()[0] == 0
    assert bus.db.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 0


def test_maybe_sweep_runs_at_most_once_a_minute(bus, clock, outbox):
    send(bus, ORCH, WORKER, "hi", deliver=outbox)
    clock.advance(HOUR + 1)
    assert maybe_sweep(bus, liveness=lambda a: True, deliver=outbox)  # expires the message
    clock.advance(2 * DAY)
    assert maybe_sweep(bus, liveness=lambda a: True, deliver=outbox)  # a new run is due
    assert maybe_sweep(bus, liveness=lambda a: True, deliver=outbox) == []  # same minute: skipped


def test_gc_is_dry_run_by_default(bus, outbox):
    stray = bus.root / "tasks" / "999"
    stray.mkdir()
    (stray / "report.md").write_text("left over")
    assert gc(bus) == [("delete_folder", "tasks/999")] and stray.exists()
    assert gc(bus, apply=True) == [("delete_folder", "tasks/999")] and not stray.exists()


def test_gc_keeps_folders_of_existing_tasks(bus, outbox):
    tid = done_task(bus, outbox, report="r")
    assert gc(bus, apply=True) == [] and bus.task_dir(tid).exists()


def test_sweep_never_touches_files_outside_bus_dir(bus, clock, outbox, tmp_path):
    outside = tmp_path / ".other.tmp1"
    outside.write_text("not ours")
    os.utime(outside, (clock() - DAY, clock() - DAY))
    sweep(bus, liveness=lambda a: True, deliver=outbox)
    assert outside.exists()

"""bus.db: tasks and messages (DESIGN.md sections 3.3 and 6).

One SQLite file in WAL mode is the only store (Rule 1). Every record has a final state and an end
time (Rule 2). Only the sweep deletes (Rule 3). Times are Unix seconds (float).
"""
import json
import math
import os
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field, fields
from pathlib import Path

from . import oslayer

TASK_STATES = ("queued", "claimed", "running", "blocked", "done", "failed", "cancelled", "orphaned")
FINAL_TASK_STATES = ("done", "failed", "cancelled", "orphaned")
ACTIVE_TASK_STATES = ("claimed", "running", "blocked")
# Worker updates: from -> allowed new states (section 3.3)
WORKER_MOVES = {
    "claimed": ("running", "blocked", "done", "failed"),
    "running": ("running", "blocked", "done", "failed"),
    "blocked": ("running", "blocked", "done", "failed"),
}
MESSAGE_STATES = ("queued", "delivered", "acked", "expired", "bounced")

MAX_MESSAGE_CHARS = 4096  # Rule 4
MAX_TITLE_CHARS = 200
DELIVERY_TIMEOUT = 60  # seconds: the longest one delivery can take (codex queue, agy agentapi)
BUSY_TIMEOUT = 10  # seconds: the longest one statement waits for another process's write lock
# A retry or a new sweep must not start while one delivery can still run, waits for the lock included.
MIN_RETRY_AFTER = DELIVERY_TIMEOUT + BUSY_TIMEOUT + 10
MAX_TASK_BODY_CHARS = 16384
MAX_REPORT_CHARS = 512 * 1024


@dataclass
class Settings:
    """Keep times from DESIGN.md section 6, Rule 3. All in seconds."""
    message_ttl: float = 3600  # expires_at of a new message
    lease: float = 15 * 60  # task claim lease, extended by each worker update
    orphan_hard: float = 3600  # a lease this long past its end is orphaned even if liveness is unknown
    keep_acked: float = 7 * 86400
    keep_expired: float = 86400
    keep_final_tasks: float = 14 * 86400
    keep_queued: float = 7 * 86400  # a task nobody claimed in this time is cancelled (Rule 2)
    keep_tmp: float = 3600
    log_max_bytes: int = 5 * 1024 * 1024
    sweep_every: float = 60  # automatic sweep at most this often
    retry_after: float = 120  # a failed delivery is tried again after this long (> DELIVERY_TIMEOUT)
    max_attempts: int = 5  # then it waits for its end time and bounces
    lock_ttl: float = 120  # the sweep lock ends this long after its last renewal (> one delivery timeout)
    # Codex and agy sends put the text in process arguments, which other users of a shared host can read
    # with ps. "pointer": send only the sender, the ids and the recipient's address; the agent reads the
    # text with bus_inbox. "full": send the text itself. Claude sends use a socket, never arguments.
    argv_text: str = "pointer"
    # This device's name in cross-device addresses (<device>/<kind>:<target>, DESIGN.md 9.1). Not used for
    # delivery yet (9.8 phase 0); "local" until the device joins a relay.
    device_id: str = "local"

    @classmethod
    def load(cls, root: Path) -> "Settings":
        """Defaults, changed by <bus dir>/config.json: {"settings": {"lease": 60, ...}}. Unknown keys are refused."""
        f = Path(root) / "config.json"
        s = cls()
        # The declared type, not type(default): `message_ttl: float = 3600` has an int default, and int(0.5) is 0.
        types = {x.name: x.type for x in fields(cls)}
        if f.exists():
            data = json.loads(f.read_text(encoding="utf-8")).get("settings", {})
            for k, v in data.items():
                if k not in types:
                    raise ValueError(f"{f}: unknown setting {k!r}")
                want = types[k]
                # bool is an int in Python, and int(2.5) is 2: refuse both, do not round. A text setting
                # takes only text: str(5) would make a number into a device name.
                if isinstance(v, bool) or (want is int and isinstance(v, float) and not v.is_integer()) \
                        or (want is str and not isinstance(v, str)):
                    raise ValueError(f"{f}: setting {k!r} must be a {want.__name__}, not {v!r}")
                try:
                    setattr(s, k, want(v))
                except (TypeError, ValueError):
                    raise ValueError(f"{f}: setting {k!r} must be a {want.__name__}, not {v!r}") from None
        s.check()
        return s

    def check(self):
        """Every time and count is a finite number above 0: NaN, inf, 0 or a negative value would make records
        end at once or never, and the sweep run never or all the time. A retry or a new sweep must never
        start while one delivery can still be running."""
        for f in fields(self):
            if f.type not in (int, float):
                continue
            k, v = f.name, getattr(self, f.name)
            if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v) or v <= 0:
                raise ValueError(f"setting {k} must be a finite number above 0, not {v!r}")
        if self.argv_text not in ("pointer", "full"):
            raise ValueError(f"setting argv_text must be 'pointer' or 'full', not {self.argv_text!r}")
        from .address import DEVICE_RE  # address imports store
        if not isinstance(self.device_id, str) or not DEVICE_RE.fullmatch(self.device_id):
            raise ValueError(f"setting device_id must be 1-32 of a-z, 0-9 and '-' (not first), not {self.device_id!r}")
        for k in ("retry_after", "lock_ttl"):
            if getattr(self, k) < MIN_RETRY_AFTER:
                raise ValueError(f"setting {k} must be at least {MIN_RETRY_AFTER} s (delivery timeout "
                                 f"{DELIVERY_TIMEOUT} s + lock wait {BUSY_TIMEOUT} s + 10 s)")


def tmp_name(name: str) -> str:
    """Rule 6: unique between processes and threads; the sweep deletes old ones (".<name>.tmp...")."""
    return f".{name}.tmp{os.getpid()}.{threading.get_ident()}.{uuid.uuid4().hex[:8]}"


def bus_dir() -> Path:
    return Path(os.environ.get("AGENT_BUS_DIR") or Path.home() / ".agent-bus")


class BusError(Exception):
    """A refused request: shown to the caller, never a crash."""


@dataclass
class Bus:
    root: Path = field(default_factory=bus_dir)
    settings: Settings | None = None
    now: callable = time.time

    def __post_init__(self):
        self.root = Path(self.root)
        self.root.mkdir(parents=True, exist_ok=True)
        oslayer.private_dir(self.root, top=True)  # before any data goes in (Windows: the ACL, once)
        if self.settings is None:
            self.settings = Settings.load(self.root)
        (self.root / "tasks").mkdir(exist_ok=True)
        oslayer.private_dir(self.root / "tasks")  # POSIX: a default ACL on a parent folder replaces the umask
        db = self.root / "bus.db"
        new = not db.exists()
        self.db = sqlite3.connect(db, timeout=BUSY_TIMEOUT, isolation_level=None)  # autocommit; explicit BEGIN when needed
        self.db.row_factory = sqlite3.Row
        if new:
            os.chmod(db, 0o600)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute(f"PRAGMA busy_timeout={BUSY_TIMEOUT * 1000}")
        self._after_tx = {"commit": [], "rollback": []}
        self.db.executescript(SCHEMA)
        self.migrate()

    MIGRATIONS = (("after", "TEXT NOT NULL DEFAULT '[]'"), ("woken_at", "REAL"), ("stuck_at", "REAL"), ("silent_at", "REAL"))

    def migrate(self):
        """Add columns that databases made by older versions lack.

        The check and the ALTER run in one write transaction, so processes that open an old database at
        the same moment do not both add a column.
        """
        if all(n in self._columns() for n, _ in self.MIGRATIONS):
            return
        with self.tx():
            cols = self._columns()  # again, under the write lock: another process may have migrated
            for name, decl in self.MIGRATIONS:
                if name not in cols:
                    self.db.execute(f"ALTER TABLE tasks ADD COLUMN {name} {decl}")

    def _columns(self) -> set[str]:
        return {r["name"] for r in self.db.execute("PRAGMA table_info(tasks)")}

    @contextmanager
    def tx(self):
        """One write transaction (BEGIN IMMEDIATE takes the write lock at once). Nested use joins the outer one."""
        if self.db.in_transaction:
            yield
            return
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
        except BaseException:
            if self.db.in_transaction:  # SQLite may have rolled back already; keep the first error
                self.db.execute("ROLLBACK")
            self._run_after("rollback")
            raise
        self.db.execute("COMMIT")
        self._run_after("commit")

    def after_tx(self, commit=None, rollback=None):
        """File work that must follow the outermost transaction's result (report files)."""
        if not self.db.in_transaction:
            if commit:
                commit()
            return
        if commit:
            self._after_tx["commit"].append(commit)
        if rollback:
            self._after_tx["rollback"].append(rollback)

    def _run_after(self, outcome: str):
        fns, self._after_tx = self._after_tx[outcome], {"commit": [], "rollback": []}
        for fn in fns:
            try:
                fn()
            except OSError as e:  # best effort: a left-over file is deleted with its task folder
                self.log("after_tx_error", outcome=outcome, error=str(e)[:200])

    # ---------- files ----------

    def task_dir(self, task_id: int) -> Path:
        return self.root / "tasks" / str(int(task_id))

    def write_atomic(self, path: Path, text: str):
        """Rule 6: tmp file with the PID in its name, then os.replace."""
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(tmp_name(path.name))
        oslayer.write_private(tmp, text)
        oslayer.replace(tmp, path)

    def log(self, event: str, **fields):
        rec = {"ts": round(self.now(), 3), "event": event, **fields}
        with open(self.root / "bus.log", "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")

    # ---------- messages ----------

    def add_message(self, sender: str, recipient: str, body: str, task_id=None, limit: int = MAX_MESSAGE_CHARS) -> dict:
        """limit: deliver.queue_message passes the text limit plus the length of its header."""
        if len(body) > limit:
            raise BusError(f"message too long ({len(body)} > {limit} chars): put it in a task report")
        now = self.now()
        mid = str(uuid.uuid4())
        self.db.execute(
            "INSERT INTO messages (id, sender, recipient, task_id, body, state, attempts, created_at, updated_at,"
            " expires_at) VALUES (?, ?, ?, ?, ?, 'queued', 0, ?, ?, ?)",
            (mid, sender, recipient, task_id, body, now, now, now + self.settings.message_ttl))
        return self.message(mid)

    def message(self, mid: str) -> dict:
        row = self.db.execute("SELECT * FROM messages WHERE id = ?", (mid,)).fetchone()
        if row is None:
            raise BusError(f"no message {mid}")
        return dict(row)

    def mark_delivered(self, mid: str):
        now = self.now()
        self.db.execute("UPDATE messages SET state='delivered', delivered_at=?, updated_at=?,"
                        " error=NULL WHERE id=? AND state='queued'", (now, now, mid))

    def mark_failed_attempt(self, mid: str, error: str):
        self.db.execute("UPDATE messages SET error=?, updated_at=? WHERE id=? AND state='queued'",
                        (error[:500], self.now(), mid))

    def claim_attempt(self, m: dict) -> bool:
        """Atomic: take one delivery attempt of a queued message, checked against the row as it was read.

        Fails when the message was delivered, acked or tried again since then, so a stale copy is never sent.
        The attempt is counted here: attempts always changes, so a second claim of the same copy fails even
        when the clock gives the same time twice.
        """
        with self.tx():
            now = self.now()  # after BEGIN IMMEDIATE, which can wait: the time the attempt really starts
            cur = self.db.execute("UPDATE messages SET updated_at=?, attempts=attempts+1 WHERE id=? AND state='queued'"
                                  " AND attempts=? AND updated_at=?", (now, m["id"], m["attempts"], m["updated_at"]))
        return cur.rowcount == 1

    def ack(self, mid: str, who: str) -> dict:
        m = self.message(mid)
        if m["recipient"] != who:
            raise BusError(f"message {mid} is for {m['recipient']}, not {who}")
        now = self.now()
        self.db.execute("UPDATE messages SET state='acked', acked_at=?, updated_at=? WHERE id=?"
                        " AND state IN ('queued','delivered')", (now, now, mid))
        return self.message(mid)

    def ack_task_messages(self, task_id: int, who: str):
        """Rule 5: a task_claim or task_update counts as reading the task's messages to that worker."""
        now = self.now()
        self.db.execute("UPDATE messages SET state='acked', acked_at=?, updated_at=? WHERE task_id=? AND recipient=?"
                        " AND state IN ('queued','delivered')", (now, now, task_id, who))

    def ack_creator_messages(self, task_ids, who: str):
        """Rule 5: the creator reading a task counts as reading the reports about it.

        Call it inside the same tx() as the read of the tasks (ops.read_task), so a report that arrives
        after the read is not acked.
        """
        ids = [int(i) for i in task_ids]
        if not ids:
            return
        now = self.now()
        marks = ",".join("?" * len(ids))
        self.db.execute(f"UPDATE messages SET state='acked', acked_at=?, updated_at=? WHERE recipient=? AND task_id IN"
                        f" ({marks}) AND state IN ('queued','delivered')", (now, now, who, *ids))

    def inbox(self, who: str) -> list[dict]:
        rows = self.db.execute("SELECT * FROM messages WHERE recipient=? AND state IN ('queued','delivered')"
                               " ORDER BY created_at", (who,)).fetchall()
        return [dict(r) for r in rows]

    # ---------- tasks ----------

    def task(self, task_id: int) -> dict:
        row = self.db.execute("SELECT * FROM tasks WHERE id = ?", (int(task_id),)).fetchone()
        if row is None:
            raise BusError(f"no task {task_id}")
        t = dict(row)
        t["after"] = json.loads(t.get("after") or "[]")
        return t

    def task_state(self, task_id: int) -> str:
        """The state of a task, or "gone" when the sweep deleted it."""
        row = self.db.execute("SELECT state FROM tasks WHERE id=?", (int(task_id),)).fetchone()
        return row["state"] if row else "gone"

    def unstarted_task_ids(self) -> list[int]:
        """Queued tasks whose start was not handled yet: neither woken nor reported stuck (ops.start_ready).
        A woken task's dependencies are all done, and a stuck one's can never be: both are handled for good."""
        return [r["id"] for r in self.db.execute("SELECT id FROM tasks WHERE state='queued' AND woken_at IS NULL"
                                                 " AND stuck_at IS NULL ORDER BY id")]

    def owned_tasks(self, owner: str, states: tuple) -> list[dict]:
        """Open tasks of this owner in these states: claimed and running ones first, then blocked; oldest
        first in each (hooks.py)."""
        marks = ",".join("?" * len(states))
        return [dict(r) for r in self.db.execute(
            f"SELECT * FROM tasks WHERE owner=? AND state IN ({marks}) "
            "ORDER BY CASE state WHEN 'blocked' THEN 1 ELSE 0 END, id", (owner, *states))]

    def create_task(self, creator: str, assignee: str | None, title: str, body: str = "", after=()) -> dict:
        """The dependency check and the insert are one transaction: the sweep cannot archive a dependency between."""
        with self.tx():
            return self._create_task(creator, assignee, title, body, after)

    def _create_task(self, creator, assignee, title, body, after) -> dict:
        if not title.strip():
            raise BusError("a task needs a title")
        if len(title.strip()) > MAX_TITLE_CHARS:
            raise BusError(f"title too long ({len(title.strip())} > {MAX_TITLE_CHARS} chars): put details in the body")
        if len(body) > MAX_TASK_BODY_CHARS:
            raise BusError(f"task body too long ({len(body)} > {MAX_TASK_BODY_CHARS} chars)")
        deps = sorted({int(i) for i in after or ()})
        for d in deps:  # each dependency must exist already, so there can be no cycle
            self.task(d)
        now = self.now()
        cur = self.db.execute(
            "INSERT INTO tasks (title, body, creator, assignee, state, created_at, updated_at, after)"
            " VALUES (?, ?, ?, ?, 'queued', ?, ?, ?)", (title.strip(), body, creator, assignee, now, now, json.dumps(deps)))
        self.log("task_create", task=cur.lastrowid, creator=creator, assignee=assignee, after=deps)
        return self.task(cur.lastrowid)

    def deps_state(self, t: dict) -> tuple[str, list[int]]:
        """('ready', []) when every dependency is done; ('broken', ids) when one ended another way;
        else ('waiting', ids not done yet)."""
        ids = t["after"] if isinstance(t["after"], list) else json.loads(t["after"] or "[]")
        if not ids:
            return "ready", []
        marks = ",".join("?" * len(ids))
        rows = {r["id"]: r["state"] for r in self.db.execute(f"SELECT id, state FROM tasks WHERE id IN ({marks})", ids)}
        broken = [i for i in ids if rows.get(i) in ("failed", "cancelled", "orphaned") or i not in rows]
        if broken:
            return "broken", broken
        waiting = [i for i in ids if rows.get(i) != "done"]
        return ("waiting", waiting) if waiting else ("ready", [])

    def reserve_wake(self, task_id: int) -> bool:
        """Atomic: only one caller wakes a queued task (two dependencies can end at the same time)."""
        cur = self.db.execute("UPDATE tasks SET woken_at=? WHERE id=? AND state='queued' AND woken_at IS NULL",
                              (self.now(), int(task_id)))
        return cur.rowcount == 1

    def reserve_stuck(self, task_id: int) -> bool:
        """Atomic: the creator is told once that a task cannot start."""
        cur = self.db.execute("UPDATE tasks SET stuck_at=? WHERE id=? AND state='queued' AND stuck_at IS NULL",
                              (self.now(), int(task_id)))
        return cur.rowcount == 1

    def claim_task(self, task_id: int, who: str) -> dict:
        """Atomic: only one claimer wins (Rule 1). The claim and its ack are one transaction, so a cancel
        notice that comes right after the claim is not acked with the wake."""
        with self.tx():
            return self._claim_task(task_id, who)

    def _claim_task(self, task_id: int, who: str) -> dict:
        state, ids = self.deps_state(self.task(task_id))
        if state != "ready":
            raise BusError(f"task {task_id} waits for task(s) {', '.join(map(str, ids))} ({state})")
        now = self.now()
        cur = self.db.execute(
            "UPDATE tasks SET state='claimed', owner=?, lease_until=?, updated_at=? WHERE id=? AND state='queued'"
            " AND (assignee IS NULL OR assignee = ?)", (who, now + self.settings.lease, now, int(task_id), who))
        if cur.rowcount != 1:
            t = self.task(task_id)
            if t["state"] != "queued":
                raise BusError(f"task {task_id} is {t['state']} (owner {t['owner']}), not queued")
            raise BusError(f"task {task_id} is assigned to {t['assignee']}, not {who}")
        self.ack_task_messages(int(task_id), who)
        self.log("task_claim", task=int(task_id), owner=who)
        return self.task(task_id)

    def update_task(self, task_id: int, who: str, state: str, note: str = "", report: str | None = None,
                    if_updated_at: float | None = None) -> dict:
        """Conditional on the state that was read; the update and its ack are one transaction.

        if_updated_at: change the task only if it was not updated since that time (a caller that acts on an
        earlier read, such as the Stop hook)."""
        with self.tx():
            return self._update_task(task_id, who, state, note, report, if_updated_at)

    def _update_task(self, task_id: int, who: str, state: str, note: str = "", report: str | None = None,
                     if_updated_at: float | None = None) -> dict:
        t = self.task(task_id)
        if if_updated_at is not None and t["updated_at"] != if_updated_at:
            raise BusError(f"task {task_id} changed meanwhile (now {t['state']}): read it again")
        if t["owner"] != who:
            raise BusError(f"task {task_id} is owned by {t['owner']}, not {who}")
        allowed = WORKER_MOVES.get(t["state"], ())
        if state not in allowed:
            raise BusError(f"task {task_id}: cannot go from {t['state']} to {state} (allowed: {', '.join(allowed) or 'none'})")
        if len(note) > MAX_MESSAGE_CHARS:
            raise BusError(f"note too long ({len(note)} > {MAX_MESSAGE_CHARS} chars): use report")
        old_path = report_path = t["report_path"]
        new = None
        if report is not None:
            if len(report) > MAX_REPORT_CHARS:
                raise BusError(f"report too long ({len(report)} > {MAX_REPORT_CHARS} chars)")
            # Rule 4: inside the bus dir, never the repo. A new name for each report: the row points to it
            # only when the transaction commits, so a rollback never changes a report that was committed.
            new = self.task_dir(task_id) / f"report-{uuid.uuid4().hex[:12]}.md"
            self.write_atomic(new, report)
            report_path = str(new)
        now = self.now()
        ended = now if state in FINAL_TASK_STATES else None
        # Conditional on the state and owner that were checked above: a cancel or a sweep that ran in
        # between wins, and this update is refused (no move back out of a final state).
        cur = self.db.execute(
            "UPDATE tasks SET state=?, note=?, report_path=?, lease_until=?, updated_at=?, ended_at=?"
            " WHERE id=? AND state=? AND owner=?", (state, note, report_path, None if ended else now + self.settings.lease,
                                                   now, ended, int(task_id), t["state"], who))
        if cur.rowcount != 1:
            if new:
                new.unlink(missing_ok=True)
            raise BusError(f"task {task_id} changed meanwhile (now {self.task(task_id)['state']}): read it again")
        if new:
            self.after_tx(commit=lambda: self._drop_report(task_id, old_path),
                          rollback=lambda: new.unlink(missing_ok=True))
        self.ack_task_messages(int(task_id), who)
        self.log("task_update", task=int(task_id), owner=who, state=state)
        return self.task(task_id)

    def _drop_report(self, task_id: int, path: str | None):
        """Delete a report that a newer one replaced. Only a file in this task's own folder."""
        if path and Path(path).parent == self.task_dir(task_id):
            Path(path).unlink(missing_ok=True)

    def heartbeat(self, task_id: int, who: str):
        """Extend the lease (for hooks). Silently ignores tasks that are not active or not owned."""
        self.db.execute("UPDATE tasks SET lease_until=? WHERE id=? AND owner=? AND state IN ('claimed','running','blocked')",
                        (self.now() + self.settings.lease, int(task_id), who))

    def cancel_task(self, task_id: int, who: str, note: str = "") -> dict:
        t = self.task(task_id)
        if t["creator"] != who:
            raise BusError(f"only the creator ({t['creator']}) can cancel task {task_id}")
        if t["state"] in FINAL_TASK_STATES:
            raise BusError(f"task {task_id} is already {t['state']}")
        if len(note) > MAX_MESSAGE_CHARS:
            raise BusError(f"note too long ({len(note)} > {MAX_MESSAGE_CHARS} chars)")
        now = self.now()
        cur = self.db.execute("UPDATE tasks SET state='cancelled', note=?, ended_at=?, updated_at=?, lease_until=NULL"
                              " WHERE id=? AND state=?", (note, now, now, int(task_id), t["state"]))
        if cur.rowcount != 1:
            raise BusError(f"task {task_id} changed meanwhile (now {self.task(task_id)['state']}): read it again")
        self.log("task_cancel", task=int(task_id), by=who)
        return self.task(task_id)

    def list_tasks(self, state: str | None = None, who: str | None = None) -> list[dict]:
        q, args = "SELECT * FROM tasks WHERE 1=1", []
        if state:
            q += " AND state = ?"
            args.append(state)
        if who:
            q += " AND (creator = ? OR assignee = ? OR owner = ?)"
            args += [who, who, who]
        rows = [dict(r) for r in self.db.execute(q + " ORDER BY id", args).fetchall()]
        for t in rows:
            t["after"] = json.loads(t.get("after") or "[]")
        return rows

    def status(self) -> dict:
        """Rule 7: counts by state and the oldest record of each state."""
        out = {}
        for table, col in (("tasks", "updated_at"), ("messages", "updated_at")):
            rows = self.db.execute(f"SELECT state, COUNT(*) n, MIN({col}) oldest FROM {table} GROUP BY state").fetchall()
            out[table] = {r["state"]: {"count": r["n"], "oldest_age_s": round(self.now() - r["oldest"])} for r in rows}
        return out

    # ---------- meta ----------

    def meta_get(self, key: str, default=None):
        row = self.db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return default if row is None else row["value"]

    def meta_set(self, key: str, value):
        self.db.execute("INSERT INTO meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                        (key, str(value)))

    # ---------- the sweep lock ----------

    def lock_acquire(self, name: str, owner: str) -> bool:
        """Atomic: take the named lock when it is free or past its end. Ends lock_ttl after the last renewal."""
        with self.tx():
            now = self.now()  # after BEGIN IMMEDIATE, which can wait
            row = self.db.execute("SELECT owner, until FROM locks WHERE name=?", (name,)).fetchone()
            if row is not None and row["until"] >= now and row["owner"] != owner:
                return False
            self.db.execute("INSERT INTO locks (name, owner, until) VALUES (?, ?, ?) ON CONFLICT(name) DO UPDATE"
                            " SET owner=excluded.owner, until=excluded.until", (name, owner, now + self.settings.lock_ttl))
        return True

    def lock_renew(self, name: str, owner: str) -> bool:
        """False when the lock ended and another process took it: then stop the locked work."""
        with self.tx():
            now = self.now()  # after the wait for the write lock
            cur = self.db.execute("UPDATE locks SET until=? WHERE name=? AND owner=? AND until >= ?",
                                  (now + self.settings.lock_ttl, name, owner, now))
        return cur.rowcount == 1

    def lock_release(self, name: str, owner: str):
        self.db.execute("DELETE FROM locks WHERE name=? AND owner=?", (name, owner))

    def close(self):
        self.db.close()


SCHEMA = """
CREATE TABLE IF NOT EXISTS tasks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    title TEXT NOT NULL,
    body TEXT NOT NULL DEFAULT '',
    creator TEXT NOT NULL,
    assignee TEXT,
    owner TEXT,
    state TEXT NOT NULL,
    note TEXT NOT NULL DEFAULT '',
    report_path TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    lease_until REAL,
    ended_at REAL,
    after TEXT NOT NULL DEFAULT '[]',
    woken_at REAL,
    stuck_at REAL,
    silent_at REAL
);
CREATE INDEX IF NOT EXISTS tasks_state ON tasks(state);
CREATE TABLE IF NOT EXISTS messages (
    id TEXT PRIMARY KEY,
    sender TEXT NOT NULL,
    recipient TEXT NOT NULL,
    task_id INTEGER,
    body TEXT NOT NULL,
    state TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    error TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    expires_at REAL NOT NULL,
    delivered_at REAL,
    acked_at REAL
);
CREATE INDEX IF NOT EXISTS messages_recipient_state ON messages(recipient, state);
CREATE INDEX IF NOT EXISTS messages_task ON messages(task_id);
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS locks (name TEXT PRIMARY KEY, owner TEXT NOT NULL, until REAL NOT NULL);
"""

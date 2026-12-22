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
MESSAGE_STATES = ("queued", "passive", "delivered", "acked", "expired", "bounced")

MAX_MESSAGE_CHARS = 4096  # Rule 4
MAX_TITLE_CHARS = 200
MAX_TEAM_NAME_CHARS = 64
DELIVERY_TIMEOUT = 60  # seconds: the longest one delivery can take (codex queue, agy agentapi)
BUSY_TIMEOUT = 10  # seconds: the longest one statement waits for another process's write lock
# A retry or a new sweep must not start while one delivery can still run, waits for the lock included.
MIN_RETRY_AFTER = DELIVERY_TIMEOUT + BUSY_TIMEOUT + 10
MAX_TASK_BODY_CHARS = 16384
MAX_REPORT_CHARS = 512 * 1024
INLINE_REPORT_CHARS = 4096  # ops.read_task inlines up to 4 KB of report_path (DESIGN.md 12.3)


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
    keep_gone_nodes: float = 2 * 86400  # a gone node (or a Codex node with no bus call) is removed after this
    reboot_grace: float = 15 * 60  # after a host reboot, pause task orphaning and queued-message bounces this long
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
    cross_device: bool = False  # default off (DESIGN.md 9.6): single-device until enabled
    keep_seen_envelopes: float = 7 * 86400
    presence_ttl: float = 5 * 60
    # Keep the last record of an offline device's sessions this long, and a lead change for its workers.
    keep_remote_sessions: float = 7 * 86400
    outbox_retry_after: float = 120
    # File sending (DESIGN.md 15.2): one file, all kept copies on this device, and how long a copy is kept.
    file_max_bytes: int = 100 * 1024 * 1024
    file_total_bytes: int = 1024 ** 3
    keep_files: float = 7 * 86400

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
                if want is bool:
                    if not isinstance(v, bool):
                        raise ValueError(f"{f}: setting {k!r} must be a bool, not {v!r}")
                elif isinstance(v, bool) or (want is int and isinstance(v, float) and not v.is_integer()) \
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
            if f.type is bool:
                if not isinstance(getattr(self, f.name), bool):
                    raise ValueError(f"setting {f.name} must be a bool, not {getattr(self, f.name)!r}")
                continue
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
    return Path(os.environ.get("AGENT_BUS_DIR") or oslayer.user_home() / ".agent-bus")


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
        self.db.execute("CREATE UNIQUE INDEX IF NOT EXISTS tasks_global_id ON tasks(global_id) WHERE global_id IS NOT NULL")

    MIGRATIONS = (("tasks", "after", "TEXT NOT NULL DEFAULT '[]'"), ("tasks", "woken_at", "REAL"),
                  ("tasks", "stuck_at", "REAL"), ("tasks", "silent_at", "REAL"),
                  ("tasks", "global_id", "TEXT"), ("tasks", "authority", "TEXT NOT NULL DEFAULT 'local'"),
                  ("tasks", "version", "INTEGER NOT NULL DEFAULT 1"),
                  ("nodes", "term_slot", "TEXT"), ("nodes", "team_name", "TEXT"), ("nodes", "gone_at", "REAL"),
                  ("remote_sessions", "lead", "TEXT"))

    def migrate(self):
        """Add columns that databases made by older versions lack.

        The check and the ALTER run in one write transaction, so processes that open an old database at
        the same moment do not both add a column.
        """
        def missing():
            cols = {t: self._columns(t) for t in dict.fromkeys(t for t, _, _ in self.MIGRATIONS)}
            return [(t, n, d) for t, n, d in self.MIGRATIONS if n not in cols[t]]

        if not missing():
            return
        with self.tx():
            for table, name, decl in missing():  # again, under the write lock: another process may have migrated
                self.db.execute(f"ALTER TABLE {table} ADD COLUMN {name} {decl}")

    def _columns(self, table: str = "tasks") -> set[str]:
        return {r["name"] for r in self.db.execute(f"PRAGMA table_info({table})")}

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

    def add_message(self, sender: str, recipient: str, body: str, task_id=None, limit: int = MAX_MESSAGE_CHARS,
                    ttl_sec: float | None = None, state: str = "queued") -> dict:
        """limit: deliver.queue_message passes the text limit plus the length of its header.
        ttl_sec: relative lifetime (overrides settings.message_ttl for inbound cross-device envelopes).
        state: 'queued' (wake recipient) or 'passive' (FYI; sit in inbox without waking)."""
        if state not in ("queued", "passive"):
            raise BusError(f"bad initial message state {state!r}")
        if len(body) > limit:
            raise BusError(f"message too long ({len(body)} > {limit} chars): put it in a task report")
        now = self.now()
        mid = str(uuid.uuid4())
        ttl = self.settings.message_ttl if ttl_sec is None else float(ttl_sec)
        self.db.execute(
            "INSERT INTO messages (id, sender, recipient, task_id, body, state, attempts, created_at, updated_at,"
            " expires_at) VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?, ?)",
            (mid, sender, recipient, task_id, body, state, now, now, now + ttl))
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
                        " AND state IN ('queued','passive','delivered')", (now, now, mid))
        return self.message(mid)

    def ack_messages(self, mids: list[str], who: str):
        """Acknowledge specific message ids to who (used by ops.inbox(ack=True) inside a tx; DESIGN.md 12.3)."""
        ids = [m for m in dict.fromkeys(mids) if m]
        if not ids:
            return
        now = self.now()
        marks = ",".join("?" * len(ids))
        self.db.execute(
            f"UPDATE messages SET state='acked', acked_at=?, updated_at=? WHERE recipient=? AND id IN ({marks})"
            " AND state IN ('queued','passive','delivered')",
            (now, now, who, *ids),
        )

    def ack_task_messages(self, task_id: int, who: str):
        """Rule 5: a task_claim or task_update counts as reading the task's wake notices to that worker.
        Passive FYIs (state='passive') stay unread until the worker reads its inbox explicitly."""
        now = self.now()
        self.db.execute("UPDATE messages SET state='acked', acked_at=?, updated_at=? WHERE task_id=? AND recipient=?"
                        " AND state IN ('queued','delivered')", (now, now, task_id, who))

    def ack_creator_messages(self, task_ids, who: str):
        """Rule 5: the creator reading a task counts as reading the reports about it.

        Call it inside the same tx() as the read of the tasks (ops.read_task), so a report that arrives
        after the read is not acked. Passive FYIs (state='passive') stay unread until read via inbox.
        """
        ids = [int(i) for i in task_ids]
        if not ids:
            return
        now = self.now()
        marks = ",".join("?" * len(ids))
        self.db.execute(f"UPDATE messages SET state='acked', acked_at=?, updated_at=? WHERE recipient=? AND task_id IN"
                        f" ({marks}) AND state IN ('queued','delivered')", (now, now, who, *ids))

    def inbox(self, who: str) -> list[dict]:
        rows = self.db.execute("SELECT * FROM messages WHERE recipient=? AND state IN ('queued','passive','delivered')"
                               " ORDER BY created_at", (who,)).fetchall()
        return [dict(r) for r in rows]

    def queued_for(self, recipients: list[str], include_expired_since: float | None = None) -> list[dict]:
        """Queued messages to these recipients that are not expired (or expired during a reboot grace window
        when include_expired_since is set), below max_attempts, and not in flight
        (attempts == 0 or the last attempt already finished with an error; DESIGN.md 12.1, 13.4)."""
        recs = [r for r in dict.fromkeys(recipients) if r]
        if not recs:
            return []
        cutoff = self.now() if include_expired_since is None else min(self.now(), include_expired_since)
        marks = ",".join("?" * len(recs))
        rows = self.db.execute(
            f"SELECT * FROM messages WHERE recipient IN ({marks}) AND state='queued' AND expires_at >= ?"
            " AND attempts < ? AND (attempts = 0 OR error IS NOT NULL) ORDER BY created_at",
            (*recs, cutoff, self.settings.max_attempts),
        ).fetchall()
        return [dict(r) for r in rows]

    def renew_message_expiry(self, mid: str) -> None:
        """Give a recovered queued message a fresh message_ttl window before delivery (DESIGN.md 13.4)."""
        now = self.now()
        self.db.execute(
            "UPDATE messages SET expires_at=?, updated_at=? WHERE id=? AND state='queued' AND expires_at < ?",
            (now + self.settings.message_ttl, now, mid, now),
        )

    def extend_task_leases(self, owner: str) -> list[int]:
        """Extend lapsed leases on claimed/running tasks owned by `owner` after a reboot recovery (DESIGN.md 13.4)."""
        with self.tx():
            now = self.now()
            new_lease = now + self.settings.lease
            rows = self.db.execute(
                "SELECT id FROM tasks WHERE owner=? AND state IN ('claimed','running')"
                " AND (lease_until IS NULL OR lease_until < ?) ORDER BY id",
                (owner, now),
            ).fetchall()
            ids = [r["id"] for r in rows]
            if ids:
                marks = ",".join("?" * len(ids))
                self.db.execute(
                    f"UPDATE tasks SET lease_until=?, updated_at=? WHERE id IN ({marks})"
                    " AND owner=? AND state IN ('claimed','running')",
                    (new_lease, now, *ids, owner),
                )
        return ids

    def claim_hook_messages(self, recipients: list[str]) -> list[dict]:
        """Atomically mark queued (undelivered) messages to these recipients as delivered so a hook injects
        each message at most once (DESIGN.md 12.2)."""
        recs = [r for r in dict.fromkeys(recipients) if r]
        if not recs:
            return []
        claimed = []
        with self.tx():
            now = self.now()
            marks = ",".join("?" * len(recs))
            rows = self.db.execute(
                f"SELECT * FROM messages WHERE recipient IN ({marks}) AND state IN ('queued','passive') AND expires_at >= ?"
                " ORDER BY created_at",
                (*recs, now),
            ).fetchall()
            for r in rows:
                cur = self.db.execute(
                    "UPDATE messages SET state='delivered', delivered_at=?, updated_at=?, error=NULL"
                    " WHERE id=? AND state IN ('queued','passive')",
                    (now, now, r["id"]),
                )
                if cur.rowcount == 1:
                    m = dict(r)
                    m["state"] = "delivered"
                    m["delivered_at"] = now
                    m["updated_at"] = now
                    m["error"] = None
                    claimed.append(m)
        for m in claimed:
            self.log("deliver", id=m["id"], to=m["recipient"], ok=True, via="agy_hook")
        return claimed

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
            "UPDATE tasks SET state='claimed', owner=?, lease_until=?, updated_at=?, version=version+1"
            " WHERE id=? AND state='queued'"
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
            "UPDATE tasks SET state=?, note=?, report_path=?, lease_until=?, updated_at=?, ended_at=?, version=version+1"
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

    def actor_aliases(self, who: str) -> tuple[str, ...]:
        """Local and device-qualified forms of `who` on this device (for creator/owner checks in cross-device mode)."""
        if not self.settings.cross_device or not who or who == "bus" or who.startswith("user:"):
            return (who,)
        prefix = f"{self.settings.device_id}/"
        if who.startswith(prefix):
            return (who, who[len(prefix):])
        if "/" in who.partition(":")[0]:
            return (who,)
        return (who, prefix + who)

    def cancel_task(self, task_id: int, who: str, note: str = "", admin: bool = False) -> dict:
        """admin: the bus's own node commands (bus rm --cancel, task reassign), whose caller was checked there."""
        t = self.task(task_id)
        if t["creator"] not in self.actor_aliases(who) and not admin:
            raise BusError(f"only the creator ({t['creator']}) can cancel task {task_id}")
        if t["state"] in FINAL_TASK_STATES:
            raise BusError(f"task {task_id} is already {t['state']}")
        if len(note) > MAX_MESSAGE_CHARS:
            raise BusError(f"note too long ({len(note)} > {MAX_MESSAGE_CHARS} chars)")
        now = self.now()
        cur = self.db.execute("UPDATE tasks SET state='cancelled', note=?, ended_at=?, updated_at=?, lease_until=NULL,"
                              " version=version+1"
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
            aliases = self.actor_aliases(who)
            marks = ",".join("?" * len(aliases))
            q += f" AND (creator IN ({marks}) OR assignee IN ({marks}) OR owner IN ({marks}))"
            args += list(aliases) * 3
        rows = [dict(r) for r in self.db.execute(q + " ORDER BY id", args).fetchall()]
        for t in rows:
            t["after"] = json.loads(t.get("after") or "[]")
        return rows

    # ---------- nodes (DESIGN.md 11) ----------

    NODE_ROLES = ("orchestrator", "worker")
    SEEN_EVERY = 60  # seconds: seen_at is written at most this often per node

    def node(self, name: str) -> dict | None:
        row = self.db.execute("SELECT * FROM nodes WHERE name = ?", (name,)).fetchone()
        return dict(row) if row else None

    def node_by_native(self, kind: str, native_id: str) -> dict | None:
        row = self.db.execute("SELECT * FROM nodes WHERE kind = ? AND native_id = ?", (kind, native_id)).fetchone()
        return dict(row) if row else None

    def nodes(self) -> list[dict]:
        return [dict(r) for r in self.db.execute("SELECT * FROM nodes ORDER BY name")]

    def add_node(self, name: str, kind: str, native_id: str, role: str, lead: str | None, label: str = "",
                 cwd: str | None = None, term_slot: str | None = None) -> dict:
        if role not in self.NODE_ROLES:
            raise BusError(f"bad role {role!r}")
        now = self.now()
        try:
            self.db.execute("INSERT INTO nodes (name, device, kind, native_id, role, lead, label, cwd, term_slot,"
                            " joined_at, updated_at, seen_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                            (name, self.settings.device_id, kind, native_id, role, lead, label, cwd, term_slot,
                             now, now, now))
        except sqlite3.IntegrityError:  # the primary key or nodes_bind decides a race
            raise BusError(f"bus name @{name} is taken, or this session joined meanwhile: try again") from None
        return self.node(name)

    def set_node(self, name: str, **cols) -> dict:
        """Change some columns of a node (role, lead, label, cwd, kind, native_id, term_slot, team_name)."""
        allowed = {"role", "lead", "label", "cwd", "kind", "native_id", "term_slot", "team_name"}
        if not cols or set(cols) - allowed:
            raise BusError(f"cannot set node columns {sorted(set(cols) - allowed)}")
        if cols.get("role", "worker") not in self.NODE_ROLES:
            raise BusError(f"bad role {cols['role']!r}")
        sets = ", ".join(f"{k} = ?" for k in cols)
        cur = self.db.execute(f"UPDATE nodes SET {sets}, updated_at = ?, seen_at = ? WHERE name = ?",
                              (*cols.values(), self.now(), self.now(), name))
        if cur.rowcount != 1:
            raise BusError(f"no node @{name}")
        return self.node(name)

    def workers_of(self, lead: str) -> list[dict]:
        return [dict(r) for r in self.db.execute("SELECT * FROM nodes WHERE lead = ? ORDER BY name", (lead,))]

    def touch_node(self, name: str):
        """seen_at: the last bus call of this node (Codex has no other liveness). At most once a minute."""
        now = self.now()
        self.db.execute("UPDATE nodes SET seen_at = ? WHERE name = ? AND (seen_at IS NULL OR seen_at < ?)",
                        (now, name, now - self.SEEN_EVERY))

    def readdress(self, old: list[str], new: str) -> dict:
        """Open rows that name one of the old addresses now name `new` (a session joined as a node). Final
        tasks and acked, expired or bounced messages keep the old address: they are history."""
        old = [a for a in dict.fromkeys(old) if a and a != new]
        if not old:
            return {"tasks": 0, "messages": 0}
        marks = ",".join("?" * len(old))
        final = ",".join("?" * len(FINAL_TASK_STATES))
        n_tasks = n_msgs = 0
        with self.tx():
            for col in ("creator", "assignee", "owner"):
                n_tasks += self.db.execute(f"UPDATE tasks SET {col} = ? WHERE {col} IN ({marks}) AND state NOT IN"
                                           f" ({final})", (new, *old, *FINAL_TASK_STATES)).rowcount
            for col in ("sender", "recipient"):
                n_msgs += self.db.execute(f"UPDATE messages SET {col} = ? WHERE {col} IN ({marks}) AND state IN"
                                          " ('queued', 'passive', 'delivered')", (new, *old)).rowcount
        return {"tasks": n_tasks, "messages": n_msgs}

    def rename_node(self, old: str, new: str) -> dict:
        """The node, its workers' lead and the open rows that name it, in one transaction."""
        with self.tx():
            try:
                cur = self.db.execute("UPDATE nodes SET name = ?, updated_at = ? WHERE name = ?", (new, self.now(), old))
            except sqlite3.IntegrityError:
                raise BusError(f"bus name @{new} is taken") from None
            if cur.rowcount != 1:
                raise BusError(f"no node @{old}")
            self.db.execute("UPDATE nodes SET lead = ? WHERE lead = ?", (new, old))
            moved = self.readdress([f"@{old}"], f"@{new}")
        return {"node": self.node(new), "readdressed": moved}

    def delete_node(self, name: str, why: str) -> dict:
        """Remove a node: its workers become unassigned; one line goes to archive.jsonl after the commit."""
        with self.tx():
            node = self.node(name)
            if node is None:
                raise BusError(f"no node @{name}")
            self.db.execute("UPDATE nodes SET lead = NULL WHERE lead = ?", (name,))
            self.db.execute("DELETE FROM nodes WHERE name = ?", (name,))
            rec = {"node": node, "removed_at": self.now(), "why": why}
            self.after_tx(commit=lambda: self._archive_line(rec))
        self.log("node_removed", node=name, why=why)
        return node

    def _archive_line(self, rec: dict):
        with open(self.root / "archive.jsonl", "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")

    def set_gone(self, name: str, at: float | None):
        self.db.execute("UPDATE nodes SET gone_at = ? WHERE name = ? AND gone_at IS NOT ?", (at, name, at))

    def open_tasks_naming(self, address: str, as_worker_only: bool = False) -> list[dict]:
        """Tasks that are not final and name this address: as assignee or owner, and (unless as_worker_only)
        as creator."""
        final = ",".join("?" * len(FINAL_TASK_STATES))
        cols = "assignee = ? OR owner = ?" + ("" if as_worker_only else " OR creator = ?")
        args = (address,) * (2 if as_worker_only else 3)
        return [dict(r) for r in self.db.execute(f"SELECT * FROM tasks WHERE ({cols}) AND state NOT IN ({final})"
                                                 " ORDER BY id", (*args, *FINAL_TASK_STATES))]

    def reassign_queued(self, task_id: int, to: str) -> dict:
        """A queued task gets a new assignee; the start (wake) runs again for it."""
        cur = self.db.execute("UPDATE tasks SET assignee = ?, woken_at = NULL, stuck_at = NULL, updated_at = ?"
                              " WHERE id = ? AND state = 'queued'", (to, self.now(), int(task_id)))
        if cur.rowcount != 1:
            raise BusError(f"task {task_id} is not queued now (it is {self.task(task_id)['state']}): use --force")
        return self.task(task_id)

    def unread_count(self, who: str) -> int:
        return self.db.execute("SELECT COUNT(*) FROM messages WHERE recipient = ? AND state IN ('queued', 'passive', 'delivered')",
                               (who,)).fetchone()[0]

    def last_delivery_error(self, who: str) -> dict | None:
        row = self.db.execute("SELECT id, error, updated_at, state FROM messages WHERE recipient = ? AND error IS NOT"
                              " NULL ORDER BY updated_at DESC LIMIT 1", (who,)).fetchone()
        return dict(row) if row else None

    def status(self) -> dict:
        """Rule 7: counts by state and the oldest record of each state."""
        out = {}
        for table, col in (("tasks", "updated_at"), ("messages", "updated_at")):
            rows = self.db.execute(f"SELECT state, COUNT(*) n, MIN({col}) oldest FROM {table} GROUP BY state").fetchall()
            out[table] = {r["state"]: {"count": r["n"], "oldest_age_s": round(self.now() - r["oldest"])} for r in rows}
        out["nodes"] = {r["role"]: r["n"] for r in self.db.execute("SELECT role, COUNT(*) n FROM nodes GROUP BY role")}
        if self.settings.cross_device:
            now = self.now()
            peers: dict[str, dict] = {}
            for r in self.db.execute(
                "SELECT to_device, SUM(CASE WHEN state='queued' THEN 1 ELSE 0 END) queued,"
                " MIN(CASE WHEN state='queued' THEN created_at END) oldest_queued,"
                " MAX(CASE WHEN state='sent' THEN updated_at END) last_sent"
                " FROM outbox GROUP BY to_device"
            ).fetchall():
                peers[r["to_device"]] = {
                    "queued": r["queued"],
                    "oldest_queued_age_s": round(now - r["oldest_queued"]) if r["oldest_queued"] is not None else None,
                    "last_sent_age_s": round(now - r["last_sent"]) if r["last_sent"] is not None else None,
                }
            for r in self.db.execute("SELECT device, MAX(updated_at) last_pres FROM remote_sessions GROUP BY device").fetchall():
                entry = peers.setdefault(r["device"], {"queued": 0, "oldest_queued_age_s": None, "last_sent_age_s": None})
                entry["last_presence_age_s"] = round(now - r["last_pres"])
            out["peers"] = peers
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

    # ---------- cross-device Phase 1: mirrors, outbox, seen envelopes, presence, cursors (DESIGN.md 9.8) ----------

    def task_global_id(self, t: dict) -> str:
        """Canonical `<authority>/<n>` id for a task row."""
        return t.get("global_id") or f"{self.settings.device_id}/{t['id']}"

    def set_task_global_id(self, task_id: int, global_id: str, authority: str) -> dict:
        self.db.execute("UPDATE tasks SET global_id=?, authority=? WHERE id=?", (global_id, authority, int(task_id)))
        return self.task(task_id)

    def task_by_global_id(self, global_id: str) -> dict | None:
        row = self.db.execute("SELECT * FROM tasks WHERE global_id = ?", (global_id,)).fetchone()
        if row is None:
            return None
        t = dict(row)
        t["after"] = json.loads(t.get("after") or "[]")
        return t

    def upsert_mirror_task(self, snap: dict, report_data: bytes | None = None) -> tuple[dict, bool]:
        """Insert or update a mirror task row only when `snap['version']` is strictly newer (DESIGN.md 9.8).

        Returns `(task_row, applied)` where `applied` is False for stale or equal-version snapshots.
        """
        gid = snap["global_id"]
        ver = int(snap["version"])
        with self.tx():
            cur = self.task_by_global_id(gid)
            if cur is not None:
                if cur.get("authority") in ("local", self.settings.device_id):
                    raise BusError(f"cannot overwrite authoritative task {gid} with remote mirror snapshot")
                if int(cur.get("version") or 1) >= ver:
                    return cur, False
            now = self.now()
            after_json = json.dumps(snap.get("after") or [])
            if cur is None:
                c = self.db.execute(
                    "INSERT INTO tasks (title, body, creator, assignee, owner, state, note, report_path,"
                    " created_at, updated_at, lease_until, ended_at, after, global_id, authority, version)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, NULL, ?, ?, NULL, ?, ?, ?, ?, ?)",
                    (snap["title"], snap.get("body", ""), snap["creator"], snap.get("assignee"),
                     snap.get("owner"), snap["state"], snap.get("note", ""),
                     now, now, now if snap["state"] in FINAL_TASK_STATES else None,
                     after_json, gid, snap["authority"], ver),
                )
                local_id = c.lastrowid
                old_path = None
            else:
                local_id = cur["id"]
                old_path = cur.get("report_path")
                self.db.execute(
                    "UPDATE tasks SET title=?, body=?, creator=?, assignee=?, owner=?, state=?, note=?,"
                    " updated_at=?, ended_at=?, after=?, authority=?, version=? WHERE id=?",
                    (snap["title"], snap.get("body", ""), snap["creator"], snap.get("assignee"),
                     snap.get("owner"), snap["state"], snap.get("note", ""),
                     now, now if snap["state"] in FINAL_TASK_STATES else None,
                     after_json, snap["authority"], ver, local_id),
                )
            if report_data is not None:
                new = self.task_dir(local_id) / f"report-{uuid.uuid4().hex[:12]}.md"
                self.write_atomic(new, report_data.decode("utf-8", errors="replace"))
                self.db.execute("UPDATE tasks SET report_path=? WHERE id=?", (str(new), local_id))
                self.after_tx(commit=lambda: self._drop_report(local_id, old_path),
                              rollback=lambda p=new: p.unlink(missing_ok=True))
            return self.task(local_id), True

    def enqueue_outbox(self, env: dict) -> dict:
        """Queue a validated cross-device envelope in `outbox`."""
        now = self.now()
        exp = now + float(env["ttl_sec"])
        raw = json.dumps(env, ensure_ascii=False)
        self.db.execute(
            "INSERT INTO outbox (id, to_device, envelope, state, attempts, error, created_at, updated_at,"
            " next_try_at, expires_at) VALUES (?, ?, ?, 'queued', 0, NULL, ?, ?, ?, ?)",
            (env["id"], env["to_device"], raw, now, now, now, exp),
        )
        return self.outbox_row(env["id"])

    def outbox_row(self, env_id: str) -> dict | None:
        row = self.db.execute("SELECT * FROM outbox WHERE id = ?", (env_id,)).fetchone()
        if row is None:
            return None
        d = dict(row)
        d["envelope"] = json.loads(d["envelope"])
        return d

    def outbox_due(self, limit: int = 50) -> list[dict]:
        now = self.now()
        rows = self.db.execute(
            "SELECT * FROM outbox WHERE state='queued' AND next_try_at <= ? AND expires_at >= ?"
            " ORDER BY created_at, rowid LIMIT ?",  # rowid: a file goes before the message that names it
            (now, now, int(limit)),
        ).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            d["envelope"] = json.loads(d["envelope"])
            out.append(d)
        return out

    def mark_outbox_sent(self, env_id: str) -> None:
        now = self.now()
        self.db.execute(
            "UPDATE outbox SET state='sent', attempts=attempts+1, error=NULL, updated_at=? WHERE id=? AND state='queued'",
            (now, env_id),
        )

    def mark_outbox_failed(self, env_id: str, error: str) -> None:
        now = self.now()
        self.db.execute(
            "UPDATE outbox SET attempts=attempts+1, error=?, updated_at=?, next_try_at=? WHERE id=? AND state='queued'",
            (error[:500], now, now + self.settings.outbox_retry_after, env_id),
        )

    def seen_envelope(self, env_id: str, op_id: str | None = None) -> dict | None:
        """Return existing seen_envelopes row matching `env_id` or `op_id` (for dedup & idempotent retries)."""
        row = self.db.execute("SELECT * FROM seen_envelopes WHERE id = ?", (env_id,)).fetchone()
        if row is None and op_id is not None:
            row = self.db.execute("SELECT * FROM seen_envelopes WHERE op_id = ?", (op_id,)).fetchone()
        if row is None:
            return None
        d = dict(row)
        d["result"] = json.loads(d["result"]) if d.get("result") else None
        return d

    def record_seen_envelope(self, env_id: str, op_id: str | None = None, result: dict | None = None,
                             ttl_sec: float | None = None) -> None:
        now = self.now()
        keep = self.settings.keep_seen_envelopes if ttl_sec is None else max(float(ttl_sec), self.settings.keep_seen_envelopes)
        res_json = json.dumps(result, ensure_ascii=False) if result is not None else None
        self.db.execute(
            "INSERT OR IGNORE INTO seen_envelopes (id, op_id, result, seen_at, expires_at) VALUES (?, ?, ?, ?, ?)",
            (env_id, op_id, res_json, now, now + keep),
        )

    def upsert_remote_presence(self, device: str, sessions: list[dict], ttl_sec: float | None = None) -> None:
        """Replace remote presence snapshot for `device` using local clock + relative presence_ttl."""
        now = self.now()
        exp = now + (self.settings.presence_ttl if ttl_sec is None else float(ttl_sec))
        with self.tx():
            self.db.execute("DELETE FROM remote_sessions WHERE device = ?", (device,))
            for s in sessions:
                lead = s.get("lead") if isinstance(s.get("lead"), str) and s.get("lead") else None
                self.db.execute(
                    "INSERT INTO remote_sessions (device, address, kind, role, lead, cwd, state, updated_at, expires_at)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (device, s["address"], s.get("kind", ""), s.get("role", ""), lead,
                     s.get("cwd"), s.get("state"), now, exp),
                )

    def remote_sessions_list(self) -> list[dict]:
        now = self.now()
        return [dict(r) for r in self.db.execute(
            "SELECT * FROM remote_sessions WHERE expires_at >= ? ORDER BY device, address", (now,)
        ).fetchall()]

    def remote_session(self, device: str, address: str) -> dict | None:
        now = self.now()
        row = self.db.execute(
            "SELECT * FROM remote_sessions WHERE device=? AND address=? AND expires_at >= ? LIMIT 1",
            (device, address, now),
        ).fetchone()
        return dict(row) if row else None

    def remote_workers_of(self, lead_addr: str, offline: bool = False) -> list[dict]:
        """Remote workers of a local lead with fresh presence; offline: also those last seen before that."""
        now = float("-inf") if offline else self.now()
        return [dict(r) for r in self.db.execute(
            "SELECT * FROM remote_sessions WHERE lead=? AND role='worker' AND expires_at >= ? ORDER BY device, address",
            (lead_addr, now),
        ).fetchall()]

    def rewrite_remote_lead(self, old_lead: str, new_lead: str | None) -> int:
        """Keep cached remote_sessions.lead in sync across rapid local rename/end/remove before next presence push."""
        return self.db.execute(
            "UPDATE remote_sessions SET lead = ? WHERE lead = ? AND role = 'worker'",
            (new_lead, old_lead),
        ).rowcount

    def remote_session_alive(self, device: str, address: str) -> bool:
        return self.remote_session(device, address) is not None

    def relay_cursor_get(self, relay: str) -> str | None:
        row = self.db.execute("SELECT cursor FROM relay_cursors WHERE relay = ?", (relay,)).fetchone()
        return row["cursor"] if row else None

    def relay_cursor_set(self, relay: str, cursor: str | None) -> None:
        self.db.execute(
            "INSERT INTO relay_cursors (relay, cursor, updated_at) VALUES (?, ?, ?)"
            " ON CONFLICT(relay) DO UPDATE SET cursor=excluded.cursor, updated_at=excluded.updated_at",
            (relay, cursor, self.now()),
        )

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
    silent_at REAL,
    global_id TEXT,
    authority TEXT NOT NULL DEFAULT 'local',
    version INTEGER NOT NULL DEFAULT 1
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
CREATE TABLE IF NOT EXISTS nodes (
    name TEXT PRIMARY KEY,
    device TEXT NOT NULL DEFAULT 'local',
    kind TEXT NOT NULL,
    native_id TEXT NOT NULL,
    role TEXT NOT NULL,
    lead TEXT,
    label TEXT NOT NULL DEFAULT '',
    cwd TEXT,
    term_slot TEXT,
    team_name TEXT,
    joined_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    seen_at REAL
);
CREATE UNIQUE INDEX IF NOT EXISTS nodes_bind ON nodes(kind, native_id);
CREATE INDEX IF NOT EXISTS nodes_lead ON nodes(lead);
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS locks (name TEXT PRIMARY KEY, owner TEXT NOT NULL, until REAL NOT NULL);
CREATE TABLE IF NOT EXISTS outbox (
    id TEXT PRIMARY KEY,
    to_device TEXT NOT NULL,
    envelope TEXT NOT NULL,
    state TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    error TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    next_try_at REAL NOT NULL,
    expires_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS outbox_state ON outbox(state, next_try_at);
CREATE TABLE IF NOT EXISTS seen_envelopes (
    id TEXT PRIMARY KEY,
    op_id TEXT,
    result TEXT,
    seen_at REAL NOT NULL,
    expires_at REAL NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS seen_op_id ON seen_envelopes(op_id) WHERE op_id IS NOT NULL;
CREATE TABLE IF NOT EXISTS remote_sessions (
    device TEXT NOT NULL,
    address TEXT NOT NULL,
    kind TEXT NOT NULL,
    role TEXT NOT NULL DEFAULT '',
    lead TEXT,
    cwd TEXT,
    state TEXT,
    updated_at REAL NOT NULL,
    expires_at REAL NOT NULL,
    PRIMARY KEY (device, address)
);
CREATE TABLE IF NOT EXISTS files (
    id TEXT PRIMARY KEY,
    direction TEXT NOT NULL,
    device TEXT,
    sender TEXT NOT NULL,
    recipient TEXT NOT NULL,
    name TEXT NOT NULL,
    bytes INTEGER NOT NULL,
    sha256 TEXT NOT NULL,
    chunks TEXT NOT NULL DEFAULT '[]',
    done INTEGER NOT NULL DEFAULT 0,
    task TEXT,
    state TEXT NOT NULL,
    error TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    expires_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS file_wants (
    id TEXT NOT NULL,
    who TEXT NOT NULL,
    created_at REAL NOT NULL,
    PRIMARY KEY (id, who)
);
CREATE TABLE IF NOT EXISTS relay_cursors (
    relay TEXT PRIMARY KEY,
    cursor TEXT,
    updated_at REAL NOT NULL
);
"""

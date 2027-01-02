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
    strict_session_binding: bool = True
    file_lock_ttl: float = 3600  # advisory file reservation TTL in seconds
    wake_batch_s: float = 5.0  # quiet window to coalesce non-urgent wakes (0 disables batching)
    publish_unjoined: bool = False  # opt-in: include unjoined live local sessions in owner-visible presence

    @classmethod
    def load(cls, root: Path) -> "Settings":
        """Defaults, changed by <bus dir>/config.json: {"settings": {"lease": 60, ...}}. Unknown keys are refused."""
        f = Path(root) / "config.json"
        s = cls()
        # The declared type, not type(default): `message_ttl: float = 3600` has an int default, and int(0.5) is 0.
        types = {x.name: x.type for x in fields(cls)}
        if f.exists():
            raw_cfg = json.loads(f.read_text(encoding="utf-8"))
            if not isinstance(raw_cfg, dict):
                raise ValueError(f"{f}: config.json must be a JSON object")
            rcfg = raw_cfg.get("relay")
            if isinstance(rcfg, dict) and "peers" in rcfg:
                from . import policy
                policy.validate_peers_config(rcfg.get("peers"), str(f))
            if "alerts" in raw_cfg:
                from . import alerts
                alerts.validate_alerts_config(raw_cfg.get("alerts"), str(f))
            if "presence" in raw_cfg:
                pcfg = raw_cfg.get("presence")
                if not isinstance(pcfg, dict) or set(pcfg) - {"exclude_dirs"}:
                    raise ValueError(f"{f}: 'presence' takes only 'exclude_dirs'")
                ex = pcfg.get("exclude_dirs", [])
                if not isinstance(ex, list) or not all(isinstance(x, str) and x.strip() for x in ex):
                    raise ValueError(f"{f}: presence.exclude_dirs must be a list of folder paths")
                if not all(Path(x).expanduser().is_absolute() for x in ex):
                    raise ValueError(f"{f}: presence.exclude_dirs needs full paths")
            data = raw_cfg.get("settings", {})
            if not isinstance(data, dict):
                raise ValueError(f"{f}: 'settings' must be a JSON object")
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
            if k == "wake_batch_s":
                if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v) or v < 0:
                    raise ValueError(f"setting {k} must be a finite number >= 0, not {v!r}")
                continue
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


# A pre-upgrade process on the same bus.db does not know the bound_* states and `bound_files`. SQLite runs
# these triggers for its writes too:
# - a rename or a join moves the open bound messages of that session to its new address;
# - a retry clears the error of the attempt before it, as claim_attempt does: an error with attempts > 0 says that
#   the last attempt ended, and then a hook can claim the message while the old process still delivers it;
# - one id is never in both file tables: a remote offer with the id of a bound file would hide its owner check;
# - one `files` row holds the size of all bound copies, so its storage limit counts them. The id is not a
#   valid file id: no client can fetch it. The row never ends by time.
BOUND_RESERVE_ID = "bound-files"
_OPEN_BOUND = "state IN ('bound_queued', 'bound_passive', 'bound_delivered')"
_BOUND_RESERVE = f"""BEGIN
    DELETE FROM files WHERE id = '{BOUND_RESERVE_ID}';
    INSERT INTO files (id, direction, sender, recipient, name, bytes, sha256, state, created_at, updated_at, expires_at)
        SELECT '{BOUND_RESERVE_ID}', 'local', '', '', '(files for one session)', SUM(bytes), '', 'ready',
               MIN(created_at), MAX(updated_at), 1e12
        FROM bound_files WHERE state IN ('bound_ready', 'bound_fetched') HAVING COUNT(*) > 0;
END"""
BOUND_TRIGGERS = (
    ("bound_messages_rename", f"""CREATE TRIGGER bound_messages_rename AFTER UPDATE OF name ON nodes WHEN NEW.name <> OLD.name BEGIN
    UPDATE messages SET recipient = '@' || NEW.name WHERE recipient = '@' || OLD.name AND {_OPEN_BOUND}
        AND expected_native = NEW.kind || ':' || NEW.native_id;
    UPDATE messages SET sender = '@' || NEW.name WHERE sender = '@' || OLD.name AND {_OPEN_BOUND};
END"""),
    ("bound_messages_join", f"""CREATE TRIGGER bound_messages_join AFTER INSERT ON nodes BEGIN
    UPDATE messages SET recipient = '@' || NEW.name,
        attempts = CASE WHEN state = 'bound_queued' AND error IS NOT NULL THEN 0 ELSE attempts END,
        error = CASE WHEN state = 'bound_queued' AND error IS NOT NULL THEN NULL ELSE error END
        WHERE {_OPEN_BOUND} AND expected_native = NEW.kind || ':' || NEW.native_id
        AND (recipient <> '@' || NEW.name OR (state = 'bound_queued' AND error IS NOT NULL));
END"""),
    ("bound_messages_takeover", f"""CREATE TRIGGER bound_messages_takeover AFTER UPDATE OF kind, native_id ON nodes BEGIN
    UPDATE messages SET recipient = '@' || NEW.name,
        attempts = CASE WHEN state = 'bound_queued' AND error IS NOT NULL THEN 0 ELSE attempts END,
        error = CASE WHEN state = 'bound_queued' AND error IS NOT NULL THEN NULL ELSE error END
        WHERE {_OPEN_BOUND} AND expected_native = NEW.kind || ':' || NEW.native_id
        AND (recipient <> '@' || NEW.name OR (state = 'bound_queued' AND error IS NOT NULL));
END"""),
    ("files_id_not_bound", """CREATE TRIGGER files_id_not_bound BEFORE INSERT ON files
    WHEN EXISTS (SELECT 1 FROM bound_files WHERE id = NEW.id) BEGIN SELECT RAISE(ABORT, 'file id is in use'); END"""),
    ("bound_files_id_not_plain", """CREATE TRIGGER bound_files_id_not_plain BEFORE INSERT ON bound_files
    WHEN EXISTS (SELECT 1 FROM files WHERE id = NEW.id) BEGIN SELECT RAISE(ABORT, 'file id is in use'); END"""),
    ("messages_retry_clears_error", """CREATE TRIGGER messages_retry_clears_error AFTER UPDATE OF attempts ON messages
    WHEN NEW.attempts > OLD.attempts AND NEW.error IS NOT NULL AND NEW.error IS OLD.error BEGIN
    UPDATE messages SET error = NULL WHERE id = NEW.id; END"""),
    ("bound_files_reserve_insert", f"CREATE TRIGGER bound_files_reserve_insert AFTER INSERT ON bound_files {_BOUND_RESERVE}"),
    ("bound_files_reserve_update", f"CREATE TRIGGER bound_files_reserve_update AFTER UPDATE OF state, bytes ON bound_files {_BOUND_RESERVE}"),
    ("bound_files_reserve_delete", f"CREATE TRIGGER bound_files_reserve_delete AFTER DELETE ON bound_files {_BOUND_RESERVE}"),
)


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
    check_same_thread: bool = True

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
        self.db = sqlite3.connect(
            db, timeout=BUSY_TIMEOUT, isolation_level=None, check_same_thread=self.check_same_thread
        )  # autocommit; explicit BEGIN when needed
        self.db.row_factory = sqlite3.Row
        if new:
            os.chmod(db, 0o600)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute(f"PRAGMA busy_timeout={BUSY_TIMEOUT * 1000}")
        self._after_tx = {"commit": [], "rollback": []}
        self._strict_bind_cache: tuple[tuple[int, int] | None, bool] | None = None
        self.db.executescript(SCHEMA)
        self.migrate()
        self.db.execute("CREATE UNIQUE INDEX IF NOT EXISTS tasks_global_id ON tasks(global_id) WHERE global_id IS NOT NULL")
        self.db.execute("CREATE INDEX IF NOT EXISTS messages_bound ON messages(state) WHERE expected_native IS NOT NULL")
        self.db.execute("CREATE INDEX IF NOT EXISTS messages_task_ref ON messages(task_ref) WHERE task_ref IS NOT NULL")
        self.db.execute(
            "CREATE INDEX IF NOT EXISTS messages_wake_after ON messages(recipient, wake_after)"
            " WHERE state = 'queued' AND wake_after IS NOT NULL"
        )
        self.ensure_triggers()  # after migrate(): they use expected_native

    def ensure_triggers(self):
        """Create or replace BOUND_TRIGGERS atomically when missing or outdated, without taking a write lock otherwise."""
        def stale():
            cur = {r["name"]: r["sql"] for r in self.db.execute("SELECT name, sql FROM sqlite_master WHERE type='trigger'")}
            return [(name, sql) for name, sql in BOUND_TRIGGERS if cur.get(name) != sql]

        if not stale():
            return
        with self.tx():
            for name, sql in stale():
                self.db.execute(f"DROP TRIGGER IF EXISTS {name}")
                self.db.execute(sql)

    MIGRATIONS = (("tasks", "after", "TEXT NOT NULL DEFAULT '[]'"), ("tasks", "woken_at", "REAL"),
                  ("tasks", "stuck_at", "REAL"), ("tasks", "silent_at", "REAL"),
                  ("tasks", "global_id", "TEXT"), ("tasks", "authority", "TEXT NOT NULL DEFAULT 'local'"),
                  ("tasks", "version", "INTEGER NOT NULL DEFAULT 1"),
                  ("nodes", "term_slot", "TEXT"), ("nodes", "team_name", "TEXT"), ("nodes", "gone_at", "REAL"),
                  ("nodes", "expose", "TEXT NOT NULL DEFAULT 'all'"),
                  ("remote_sessions", "lead", "TEXT"), ("remote_sessions", "model", "TEXT"),
                  ("remote_sessions", "team_name", "TEXT"),
                  ("remote_sessions", "expose", "TEXT NOT NULL DEFAULT 'all'"),
                  ("remote_sessions", "joined", "INTEGER NOT NULL DEFAULT 1"),
                  ("remote_sessions", "wakeable", "INTEGER NOT NULL DEFAULT 1"),
                  ("remote_sessions", "title", "TEXT"),
                  ("messages", "expected_native", "TEXT"), ("messages", "task_ref", "TEXT"),
                  ("messages", "urgent", "INTEGER NOT NULL DEFAULT 1"),
                  ("messages", "wake_after", "REAL"),
                  ("messages", "notice", "INTEGER NOT NULL DEFAULT 0"),
                  ("files", "expected_native", "TEXT"))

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

    @staticmethod
    def _pub_msg(row) -> dict:
        d = dict(row)
        if isinstance(d.get("state"), str) and d["state"].startswith("bound_"):
            d["state"] = d["state"][6:]
        return d

    def strict_session_binding(self) -> bool:
        """True unless explicitly disabled in settings.strict_session_binding or files.strict_session_binding."""
        if not self.settings.strict_session_binding:
            return False
        cfg_file = self.root / "config.json"
        try:
            st = cfg_file.stat()
            sig: tuple[int, int] | None = (st.st_mtime_ns, st.st_size)
        except OSError:
            sig = None
        if self._strict_bind_cache is not None and self._strict_bind_cache[0] == sig:
            return self._strict_bind_cache[1]
        val = True
        if sig is not None:
            try:
                raw = json.loads(cfg_file.read_text(encoding="utf-8"))
                fcfg = raw.get("files") if isinstance(raw, dict) else None
                if isinstance(fcfg, dict) and isinstance(fcfg.get("strict_session_binding"), bool):
                    val = fcfg["strict_session_binding"]
            except (OSError, ValueError):
                val = True
        self._strict_bind_cache = (sig, val)
        return val

    def add_message(self, sender: str, recipient: str, body: str, task_id=None, limit: int = MAX_MESSAGE_CHARS,
                    ttl_sec: float | None = None, state: str = "queued",
                    expected_native: str | None = None, task_ref: str | None = None,
                    urgent: bool = True, wake_after: float | None = None,
                    notice: bool = False) -> dict:
        """limit: deliver.queue_message passes the text limit plus the length of its header.
        ttl_sec: relative lifetime (overrides settings.message_ttl for inbound cross-device envelopes).
        state: 'queued' (wake recipient) or 'passive' (FYI; sit in inbox without waking).
        Session-bound records use 'bound_*' states in SQLite so older clients cannot read or deliver them."""
        if state not in ("queued", "passive"):
            raise BusError(f"bad initial message state {state!r}")
        if len(body) > limit:
            raise BusError(f"message too long ({len(body)} > {limit} chars): put it in a task report")
        now = self.now()
        mid = str(uuid.uuid4())
        ttl = self.settings.message_ttl if ttl_sec is None else float(ttl_sec)
        db_state = f"bound_{state}" if expected_native else state
        eff_wake_after = wake_after if (state == "queued" and not expected_native and not urgent) else None
        self.db.execute(
            "INSERT INTO messages (id, sender, recipient, task_id, task_ref, body, state, attempts, created_at,"
            " updated_at, expires_at, expected_native, urgent, wake_after, notice)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?)",
            (mid, sender, recipient, task_id, task_ref, body, db_state, now, now, now + ttl,
             expected_native, 1 if urgent else 0, eff_wake_after, 1 if notice else 0))
        return self.message(mid)

    def should_batch_wake(self, recipient: str, now: float | None = None) -> tuple[bool, float | None]:
        """Inside an active tx: return `(True, wake_after)` when a non-urgent wake to `recipient` should coalesce
        with a recent or pending non-urgent wake within `settings.wake_batch_s` (sliding up to `3 * wake_batch_s`)."""
        window = float(self.settings.wake_batch_s)
        if window <= 0:
            return False, None
        t_now = self.now() if now is None else float(now)
        cutoff = t_now - window
        hit = self.db.execute(
            "SELECT 1 FROM messages WHERE recipient = ? AND expected_native IS NULL AND urgent = 0"
            " AND ("
            "   (state = 'delivered' AND delivered_at IS NOT NULL AND delivered_at > ?)"
            "   OR (state = 'queued' AND expires_at >= ? AND ("
            "       wake_after IS NOT NULL OR (attempts = 0 AND created_at > ?)"
            "       OR (attempts = 1 AND error IS NULL AND updated_at > ?)"
            "   ))"
            " ) LIMIT 1",
            (recipient, cutoff, t_now, cutoff, cutoff),
        ).fetchone()
        if hit is None:
            return False, None
        due = t_now + window
        max_cap = 3.0 * window
        self.db.execute(
            "UPDATE messages SET wake_after = MIN(created_at + ?, ?)"
            " WHERE recipient = ? AND state = 'queued' AND expected_native IS NULL"
            " AND urgent = 0 AND wake_after IS NOT NULL AND attempts = 0",
            (max_cap, due, recipient),
        )
        return True, due

    def has_due_wake_batches(self) -> bool:
        now = self.now()
        return self.db.execute(
            "SELECT 1 FROM messages WHERE state = 'queued' AND expected_native IS NULL"
            " AND wake_after IS NOT NULL AND wake_after <= ? AND expires_at >= ?"
            " AND attempts < ? AND (error IS NOT NULL OR attempts = 0) LIMIT 1",
            (now, now, self.settings.max_attempts),
        ).fetchone() is not None

    def next_wake_batch_due(self) -> float | None:
        now = self.now()
        row = self.db.execute(
            "SELECT MIN(wake_after) AS next_due FROM messages"
            " WHERE state = 'queued' AND expected_native IS NULL AND wake_after IS NOT NULL AND expires_at >= ?"
            " AND attempts < ? AND (error IS NOT NULL OR attempts = 0)",
            (now, self.settings.max_attempts),
        ).fetchone()
        val = row["next_due"] if row else None
        return float(val) if val is not None else None

    def due_wake_batches(self, recipient: str | None = None, *, force: bool = False) -> dict[str, list[dict]]:
        """Return `{recipient: [msg, ...]}` for recipients whose quiet-window wake batch is due (or forced)."""
        now = self.now()
        if recipient is not None:
            due_rcpts = [recipient]
        elif force:
            due_rcpts = [
                r["recipient"]
                for r in self.db.execute(
                    "SELECT DISTINCT recipient FROM messages"
                    " WHERE state = 'queued' AND expected_native IS NULL AND wake_after IS NOT NULL"
                    " AND expires_at >= ? AND attempts < ? AND (error IS NOT NULL OR attempts = 0)",
                    (now, self.settings.max_attempts),
                ).fetchall()
            ]
        else:
            due_rcpts = [
                r["recipient"]
                for r in self.db.execute(
                    "SELECT DISTINCT recipient FROM messages"
                    " WHERE state = 'queued' AND expected_native IS NULL AND wake_after IS NOT NULL"
                    " AND wake_after <= ? AND expires_at >= ?"
                    " AND attempts < ? AND (error IS NOT NULL OR attempts = 0)",
                    (now, now, self.settings.max_attempts),
                ).fetchall()
            ]
        if not due_rcpts:
            return {}
        marks = ",".join("?" * len(due_rcpts))
        extra = "" if force else " AND (wake_after IS NOT NULL)"
        rows = self.db.execute(
            f"SELECT * FROM messages WHERE recipient IN ({marks}) AND state = 'queued'"
            f" AND expected_native IS NULL{extra} AND expires_at >= ?"
            " AND attempts < ? AND (error IS NOT NULL OR attempts = 0)"
            " ORDER BY created_at, rowid",
            (*due_rcpts, now, self.settings.max_attempts),
        ).fetchall()
        grouped: dict[str, list[dict]] = {}
        for r in rows:
            d = self._pub_msg(r)
            grouped.setdefault(d["recipient"], []).append(d)
        return grouped

    def claim_batch_attempts(self, msgs: list[dict], *, with_target: bool = False):
        """Atomically claim one delivery attempt for each still-queued message in `msgs`.

        When `with_target=True`, returns `(claimed_msgs, resolved_native_tuple_or_None)` so node renames
        after commit cannot route the batch to a new owner of the old `@name`.
        """
        if not msgs:
            return ([], None) if with_target else []
        claimed: list[dict] = []
        target_native: tuple[str, str] | None = None
        missing_node = False
        with self.tx():
            rcpt0 = msgs[0]["recipient"]
            if rcpt0.startswith("@"):
                node = self.node(rcpt0[1:])
                if node is None:
                    missing_node = True
                else:
                    target_native = (node["kind"], node["native_id"])
            now = self.now()
            if missing_node:
                err = f"no node {rcpt0}"
                for m in msgs:
                    self.db.execute(
                        "UPDATE messages SET wake_after=NULL, error=?, updated_at=?"
                        " WHERE id=? AND recipient=? AND state='queued' AND expected_native IS NULL"
                        " AND attempts=? AND updated_at=?",
                        (err, now, m["id"], m["recipient"], m["attempts"], m["updated_at"]),
                    )
            else:
                for m in msgs:
                    cur = self.db.execute(
                        "UPDATE messages SET updated_at=?, attempts=attempts+1, error=NULL, wake_after=NULL"
                        " WHERE id=? AND recipient=? AND state='queued' AND expected_native IS NULL"
                        " AND attempts=? AND updated_at=?",
                        (now, m["id"], m["recipient"], m["attempts"], m["updated_at"]),
                    )
                    if cur.rowcount == 1:
                        fresh = self.message(m["id"])
                        if fresh["state"] == "queued":
                            claimed.append(fresh)
        return (claimed, target_native) if with_target else claimed

    def mark_delivered_many(self, mids: list[str]) -> None:
        ids = [m for m in dict.fromkeys(mids) if m]
        if not ids:
            return
        now = self.now()
        marks = ",".join("?" * len(ids))
        self.db.execute(
            f"UPDATE messages SET state=CASE WHEN expected_native IS NOT NULL THEN 'bound_delivered' ELSE 'delivered' END,"
            f" delivered_at=?, updated_at=?, error=NULL, wake_after=NULL"
            f" WHERE id IN ({marks}) AND state IN ('queued','bound_queued')",
            (now, now, *ids),
        )

    def mark_failed_many(self, mids: list[str], error: str) -> None:
        ids = [m for m in dict.fromkeys(mids) if m]
        if not ids:
            return
        now = self.now()
        marks = ",".join("?" * len(ids))
        self.db.execute(
            f"UPDATE messages SET error=?, updated_at=? WHERE id IN ({marks}) AND state IN ('queued','bound_queued')",
            (error[:500], now, *ids),
        )

    def message(self, mid: str) -> dict:
        row = self.db.execute("SELECT * FROM messages WHERE id = ?", (mid,)).fetchone()
        if row is None:
            raise BusError(f"no message {mid}")
        return self._pub_msg(row)

    def mark_delivered(self, mid: str):
        now = self.now()
        self.db.execute(
            "UPDATE messages SET state=CASE WHEN expected_native IS NOT NULL THEN 'bound_delivered' ELSE 'delivered' END,"
            " delivered_at=?, updated_at=?, error=NULL, wake_after=NULL WHERE id=? AND state IN ('queued','bound_queued')",
            (now, now, mid),
        )

    def mark_failed_attempt(self, mid: str, error: str):
        self.db.execute("UPDATE messages SET error=?, updated_at=? WHERE id=? AND state IN ('queued','bound_queued')",
                        (error[:500], self.now(), mid))

    def mark_bounced(self, mid: str, error: str):
        self.db.execute("UPDATE messages SET state='bounced', error=?, updated_at=?"
                        " WHERE id=? AND state IN ('queued','bound_queued')",
                        (error[:500], self.now(), mid))

    def claim_attempt(self, m: dict) -> bool:
        """Atomic: take one delivery attempt of a queued message, checked against the row as it was read.

        Fails when the message was delivered, acked or tried again since then, so a stale copy is never sent.
        The attempt is counted here: attempts always changes, so a second claim of the same copy fails even
        when the clock gives the same time twice.
        """
        with self.tx():
            now = self.now()  # after BEGIN IMMEDIATE, which can wait: the time the attempt really starts
            cur = self.db.execute(
                "UPDATE messages SET wake_after=NULL, updated_at=?, attempts=attempts+1, error=NULL"
                " WHERE id=? AND state IN ('queued','bound_queued') AND attempts=? AND updated_at=?",
                (now, m["id"], m["attempts"], m["updated_at"]),
            )
        return cur.rowcount == 1

    def ack(self, mid: str, who: str, caller_native: str | None = None,
            require_verified: bool = False) -> dict:
        with self.tx():
            m = self.message(mid)
            mine = caller_native is not None and m.get("expected_native") == caller_native  # as in inbox()
            if m["recipient"] != who and not mine:
                raise BusError(f"message {mid} is for {m['recipient']}, not {who}")
            if not self._message_matches_recipient(m, caller_native=caller_native,
                                                   require_verified=require_verified):
                raise BusError(f"message {mid} was bound to a previous session of {who}")
            now = self.now()
            self.db.execute(
                "UPDATE messages SET state=CASE WHEN expected_native IS NOT NULL THEN 'bound_acked' ELSE 'acked' END,"
                " acked_at=?, updated_at=? WHERE id=?"
                " AND state IN ('queued','passive','delivered','bound_queued','bound_passive','bound_delivered')",
                (now, now, mid),
            )
        return self.message(mid)

    def mark_bound_delivered(self, mids: list[str], caller_native: str | None) -> set[str]:
        """Mark bound_queued / bound_passive messages read via verified inbox as bound_delivered."""
        if not caller_native:
            return set()
        ids = [m for m in dict.fromkeys(mids) if m]
        if not ids:
            return set()
        marks = ",".join("?" * len(ids))
        rows = self.db.execute(
            f"SELECT id FROM messages WHERE id IN ({marks}) AND expected_native = ?"
            " AND state IN ('bound_queued', 'bound_passive')",
            (*ids, caller_native),
        ).fetchall()
        hit_ids = [r["id"] for r in rows]
        if not hit_ids:
            return set()
        now = self.now()
        hmarks = ",".join("?" * len(hit_ids))
        self.db.execute(
            f"UPDATE messages SET state='bound_delivered', delivered_at=COALESCE(delivered_at, ?),"
            f" updated_at=?, error=NULL WHERE id IN ({hmarks}) AND expected_native = ?"
            " AND state IN ('bound_queued', 'bound_passive')",
            (now, now, *hit_ids, caller_native),
        )
        return set(hit_ids)

    def ack_messages(self, mids: list[str], who: str, caller_native: str | None = None,
                     require_verified: bool = False):
        """Acknowledge specific message ids to who (used by ops.inbox(ack=True) inside a tx; DESIGN.md 12.3)."""
        ids = [m for m in dict.fromkeys(mids) if m]
        if not ids:
            return
        now = self.now()
        marks = ",".join("?" * len(ids))
        rows = self.db.execute(
            f"SELECT * FROM messages WHERE (recipient=? OR expected_native=?) AND id IN ({marks})"
            " AND state IN ('queued','passive','delivered','bound_queued','bound_passive','bound_delivered')",
            (who, caller_native, *ids),
        ).fetchall()
        allowed_ids = [
            r["id"] for r in rows
            if self._message_matches_recipient(dict(r), caller_native=caller_native,
                                               require_verified=require_verified)
        ]
        if not allowed_ids:
            return
        amarks = ",".join("?" * len(allowed_ids))
        self.db.execute(
            f"UPDATE messages SET state=CASE WHEN expected_native IS NOT NULL THEN 'bound_acked' ELSE 'acked' END,"
            f" acked_at=?, updated_at=? WHERE id IN ({amarks})"
            " AND state IN ('queued','passive','delivered','bound_queued','bound_passive','bound_delivered')",
            (now, now, *allowed_ids),
        )

    def ack_task_messages(self, task_id: int | None, who: str, task_ref: str | None = None):
        """Rule 5: a task_claim or task_update counts as reading the task's wake notices to that worker.
        Passive FYIs (state='passive') and undelivered quiet-window deferred messages stay unread."""
        now = self.now()
        aliases = self.actor_aliases(who)
        wmarks = ",".join("?" * len(aliases))
        if task_id is not None and task_ref:
            self.db.execute(
                f"UPDATE messages SET state='acked', acked_at=?, updated_at=? WHERE recipient IN ({wmarks})"
                " AND (task_id=? OR task_ref=?) AND state IN ('queued','delivered')"
                " AND NOT (state = 'queued' AND urgent = 0)",
                (now, now, *aliases, int(task_id), str(task_ref)),
            )
        elif task_id is not None:
            self.db.execute(
                f"UPDATE messages SET state='acked', acked_at=?, updated_at=? WHERE task_id=? AND recipient IN ({wmarks})"
                " AND state IN ('queued','delivered')"
                " AND NOT (state = 'queued' AND urgent = 0)",
                (now, now, int(task_id), *aliases),
            )
        elif task_ref:
            self.db.execute(
                f"UPDATE messages SET state='acked', acked_at=?, updated_at=? WHERE task_ref=? AND recipient IN ({wmarks})"
                " AND state IN ('queued','delivered')"
                " AND NOT (state = 'queued' AND urgent = 0)",
                (now, now, str(task_ref), *aliases),
            )

    def ack_creator_messages(self, task_ids, who: str, task_refs: list[str] | tuple[str, ...] | None = None):
        """Rule 5: the creator reading a task counts as reading the reports about it.

        Call it inside the same tx() as the read of the tasks (ops.read_task), so a report that arrives
        after the read is not acked. Passive FYIs (state='passive') and undelivered non-urgent plain
        messages stay unread until delivered or read via inbox.
        """
        ids = [int(i) for i in (task_ids or ()) if i is not None]
        refs = [str(r) for r in (task_refs or ()) if r]
        if not ids and not refs:
            return
        now = self.now()
        aliases = self.actor_aliases(who)
        wmarks = ",".join("?" * len(aliases))
        clauses = []
        params: list[object] = [now, now, *aliases]
        if ids:
            clauses.append(f"task_id IN ({','.join('?' * len(ids))})")
            params.extend(ids)
        if refs:
            clauses.append(f"task_ref IN ({','.join('?' * len(refs))})")
            params.extend(refs)
        where_task = " OR ".join(clauses)
        self.db.execute(
            f"UPDATE messages SET state='acked', acked_at=?, updated_at=? WHERE recipient IN ({wmarks})"
            f" AND ({where_task}) AND state IN ('queued','delivered')"
            " AND NOT (state = 'queued' AND urgent = 0 AND notice = 0)",
            params,
        )

    def _message_matches_recipient(self, row: dict, caller_native: str | None = None,
                                   require_verified: bool = False) -> bool:
        exp = row.get("expected_native")
        if not exp:
            return True
        eff_require = require_verified and self.strict_session_binding()
        if eff_require or caller_native is not None:
            return caller_native == exp
        rec = row.get("recipient") or ""
        if not rec.startswith("@"):
            return True
        node = self.node(rec[1:])
        return node is not None and f"{node['kind']}:{node['native_id']}" == exp

    def inbox(self, who: str, caller_native: str | None = None,
              require_verified: bool = False) -> list[dict]:
        """caller_native also selects the messages bound to that session: another session can have its old name."""
        rows = self.db.execute(
            "SELECT * FROM messages WHERE (recipient=? OR expected_native=?)"
            " AND state IN ('queued','passive','delivered','bound_queued','bound_passive','bound_delivered')"
            " ORDER BY created_at",
            (who, caller_native),
        ).fetchall()
        return [
            self._pub_msg(d) for r in rows
            if self._message_matches_recipient(d := dict(r), caller_native=caller_native,
                                               require_verified=require_verified)
        ]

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
            f"SELECT * FROM messages WHERE recipient IN ({marks}) AND state IN ('queued','bound_queued')"
            " AND expires_at >= ? AND attempts < ? AND (attempts = 0 OR error IS NOT NULL)"
            " AND NOT (expected_native IS NOT NULL AND recipient LIKE '@%'"
            " AND NOT EXISTS (SELECT 1 FROM nodes n WHERE '@' || n.name = messages.recipient))"
            " ORDER BY created_at",
            (*recs, cutoff, self.settings.max_attempts),
        ).fetchall()
        return [self._pub_msg(r) for r in rows]

    def renew_message_expiry(self, mid: str) -> None:
        """Give a recovered queued message a fresh message_ttl window before delivery (DESIGN.md 13.4)."""
        now = self.now()
        self.db.execute(
            "UPDATE messages SET expires_at=?, updated_at=? WHERE id=? AND state IN ('queued','bound_queued')"
            " AND expires_at < ?",
            (now + self.settings.message_ttl, now, mid, now),
        )

    def extend_task_leases(self, owner: str) -> list[int]:
        """Extend lapsed leases on local authoritative claimed/running tasks owned by `owner` after reboot recovery."""
        aliases = self.actor_aliases(owner)
        omarks = ",".join("?" * len(aliases))
        with self.tx():
            now = self.now()
            new_lease = now + self.settings.lease
            rows = self.db.execute(
                f"SELECT id FROM tasks WHERE owner IN ({omarks}) AND state IN ('claimed','running')"
                " AND authority IN ('local', ?) AND (lease_until IS NULL OR lease_until < ?) ORDER BY id",
                (*aliases, self.settings.device_id, now),
            ).fetchall()
            ids = [r["id"] for r in rows]
            if ids:
                marks = ",".join("?" * len(ids))
                self.db.execute(
                    f"UPDATE tasks SET lease_until=?, updated_at=? WHERE id IN ({marks})"
                    f" AND owner IN ({omarks}) AND state IN ('claimed','running')",
                    (new_lease, now, *ids, *aliases),
                )
        return ids

    def claim_hook_messages(self, recipients: list[str], caller_native: str | None = None,
                            require_verified: bool = False, planned_native: str | None = None) -> list[dict]:
        """Atomically mark queued (undelivered) messages to these recipients as delivered so a hook injects
        each message at most once (DESIGN.md 12.2). planned_native: see ops.deliver_hook.
        A bound message is returned but stays queued: see below."""
        recs = [r for r in dict.fromkeys(recipients) if r]
        if not recs:
            return []
        claimed = []
        with self.tx():
            now = self.now()
            marks = ",".join("?" * len(recs))
            # Skip queued messages with an active in-flight delivery attempt (attempts > 0, error IS NULL,
            # within retry_after lease) so hooks and adapter attempts never deliver the same message twice.
            # If an adapter attempt crashes, hooks and sweeps recover it once the lease expires.
            rows = self.db.execute(
                f"SELECT * FROM messages WHERE recipient IN ({marks})"
                " AND state IN ('queued','passive','bound_queued','bound_passive') AND expires_at >= ?"
                " AND NOT (state IN ('queued','bound_queued') AND attempts > 0 AND error IS NULL AND updated_at > ?)"
                " ORDER BY created_at",
                (*recs, now, now - self.settings.retry_after),
            ).fetchall()
            for r in rows:
                d = dict(r)
                rec = d.get("recipient") or ""
                if d.get("expected_native") and rec.startswith("@") and self.node(rec[1:]) is None:
                    # Node temporarily absent (for example between `bus leave` and rejoining under a new name):
                    # keep queued until rejoin or expiry rather than permanently bouncing.
                    continue
                # Bounce only when the recipient node's current binding belongs to a different session.
                if not self._message_matches_recipient(d):
                    err = f"{d['recipient']} now belongs to another session"
                    self.db.execute(
                        "UPDATE messages SET state='bounced', error=?, updated_at=?"
                        " WHERE id=? AND state IN ('queued','passive','bound_queued','bound_passive')",
                        (err[:500], now, d["id"]),
                    )
                    continue
                # If a hook caller lost ownership of a @node between plan and claim, skip without bouncing
                # so the new owner's messages remain queued for the new owner.
                rec = d.get("recipient") or ""
                owner = planned_native or caller_native
                if owner is not None and rec.startswith("@"):
                    node = self.node(rec[1:])
                    if node is None or f"{node['kind']}:{node['native_id']}" != owner:
                        continue
                if not self._message_matches_recipient(d, caller_native=caller_native,
                                                       require_verified=require_verified):
                    continue
                if d["expected_native"]:
                    # Shown, not claimed: a shell command of the agent can run the hook too and drop its output. A claim
                    # would end the wake retries, so only the session's own ack ends a bound message.
                    claimed.append(self._pub_msg(d))
                    continue
                cur = self.db.execute(
                    "UPDATE messages SET state=CASE WHEN expected_native IS NOT NULL THEN 'bound_delivered' ELSE 'delivered' END,"
                    " delivered_at=?, updated_at=?, error=NULL, wake_after=NULL"
                    " WHERE id=? AND state IN ('queued','passive','bound_queued','bound_passive')",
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
            if not m["expected_native"]:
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
        """Authoritative queued tasks whose start was not handled yet: neither woken nor reported stuck (ops.start_ready).
        A woken task's dependencies are all done, and a stuck one's can never be: both are handled for good."""
        return [
            r["id"]
            for r in self.db.execute(
                "SELECT id FROM tasks WHERE state='queued' AND woken_at IS NULL AND stuck_at IS NULL"
                " AND authority IN ('local', ?) ORDER BY id",
                (self.settings.device_id,),
            )
        ]

    def owned_tasks(self, owner: str, states: tuple) -> list[dict]:
        """Open tasks of this owner in these states: claimed and running ones first, then blocked; oldest
        first in each (hooks.py)."""
        aliases = self.actor_aliases(owner)
        omarks = ",".join("?" * len(aliases))
        marks = ",".join("?" * len(states))
        return [dict(r) for r in self.db.execute(
            f"SELECT * FROM tasks WHERE owner IN ({omarks}) AND state IN ({marks}) "
            "ORDER BY CASE state WHEN 'blocked' THEN 1 ELSE 0 END, id", (*aliases, *states))]

    def add_task_files(self, task_id: int, file_ids: list[str] | tuple[str, ...]) -> None:
        for fid in file_ids:
            if fid:
                self.db.execute(
                    "INSERT OR IGNORE INTO task_files (task_id, file_id) VALUES (?, ?)",
                    (int(task_id), str(fid)),
                )

    def task_file_ids(self, task_id: int) -> list[str]:
        return [
            r["file_id"]
            for r in self.db.execute(
                "SELECT file_id FROM task_files WHERE task_id = ? ORDER BY file_id",
                (int(task_id),),
            ).fetchall()
        ]

    def _resolve_dep_id(self, item) -> int:
        from .address import parse_task_ref
        dev, num = parse_task_ref(item)
        if dev is None:
            return self.task(num)["id"]
        gref = f"{dev}/{num}"
        t_dep = self.task_by_global_id(gref)
        if t_dep is not None:
            return t_dep["id"]
        if dev in ("local", self.settings.device_id):
            row = self.task(num)
            if (row.get("authority") or "local") in ("local", self.settings.device_id) and row.get("global_id") in (
                None, gref, f"{self.settings.device_id}/{num}",
            ):
                return row["id"]
        raise BusError(f"no task {gref}")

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
        deps = sorted({self._resolve_dep_id(i) for i in after or ()})
        now = self.now()
        cur = self.db.execute(
            "INSERT INTO tasks (title, body, creator, assignee, state, created_at, updated_at, after)"
            " VALUES (?, ?, ?, ?, 'queued', ?, ?, ?)", (title.strip(), body, creator, assignee, now, now, json.dumps(deps)))
        self.log("task_create", task=cur.lastrowid, creator=creator, assignee=assignee, after=deps)
        return self.task(cur.lastrowid)

    def deps_state(self, t: dict) -> tuple[str, list]:
        """('ready', []) when every dependency is done; ('broken', ids) when one ended another way;
        else ('waiting', ids not done yet)."""
        deps = t["after"] if isinstance(t["after"], list) else json.loads(t["after"] or "[]")
        if not deps:
            return "ready", []
        is_mirror = (t.get("authority") or "local") not in ("local", self.settings.device_id)
        int_ids = [d for d in deps if isinstance(d, int)]
        rows: dict[int, str] = {}
        if int_ids:
            marks = ",".join("?" * len(int_ids))
            rows = {r["id"]: r["state"] for r in self.db.execute(f"SELECT id, state FROM tasks WHERE id IN ({marks})", int_ids)}
        broken = []
        waiting = []
        for d in deps:
            if isinstance(d, int):
                st = rows.get(d)
                if st is None or st in ("failed", "cancelled", "orphaned"):
                    broken.append(d)
                elif st != "done":
                    waiting.append(d)
            elif isinstance(d, str) and "/" in d:
                dep_row = self.task_by_global_id(d)
                if dep_row is None:
                    dev_part, _, num_part = d.partition("/")
                    if dev_part in ("local", self.settings.device_id) and num_part.isdigit():
                        cand = self.db.execute("SELECT * FROM tasks WHERE id = ?", (int(num_part),)).fetchone()
                        if cand is not None and (cand["authority"] or "local") in ("local", self.settings.device_id) and (
                            cand["global_id"] in (None, d, f"{self.settings.device_id}/{int(num_part)}")
                        ):
                            dep_row = dict(cand)
                if dep_row is None:
                    if is_mirror:
                        waiting.append(d)
                    else:
                        broken.append(d)
                else:
                    st = dep_row["state"]
                    if st in ("failed", "cancelled", "orphaned"):
                        broken.append(d)
                    elif st != "done":
                        waiting.append(d)
            else:
                broken.append(d)
        if broken:
            return "broken", broken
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
        self.db.execute("DELETE FROM task_alerts WHERE task_id = ? AND last_state != ?", (int(task_id), state))
        if state in FINAL_TASK_STATES:
            self.release_task_locks(int(task_id))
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
        if not self.settings.cross_device or not who or who == "bus":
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
        self.db.execute("DELETE FROM task_alerts WHERE task_id = ? AND last_state != 'cancelled'", (int(task_id),))
        self.release_task_locks(int(task_id))
        self.log("task_cancel", task=int(task_id), by=who)
        return self.task(task_id)

    def list_tasks(self, state: str | None = None, who: str | None = None, *, open_only: bool = False) -> list[dict]:
        q, args = "SELECT * FROM tasks WHERE 1=1", []
        if state:
            q += " AND state = ?"
            args.append(state)
        elif open_only:
            marks = ",".join("?" * len(FINAL_TASK_STATES))
            q += f" AND state NOT IN ({marks})"
            args.extend(FINAL_TASK_STATES)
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
                 cwd: str | None = None, term_slot: str | None = None, expose: str = "all") -> dict:
        if role not in self.NODE_ROLES:
            raise BusError(f"bad role {role!r}")
        from .policy import check_expose
        exp_val = check_expose(expose)
        now = self.now()
        try:
            self.db.execute("INSERT INTO nodes (name, device, kind, native_id, role, lead, label, cwd, term_slot,"
                            " expose, joined_at, updated_at, seen_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                            (name, self.settings.device_id, kind, native_id, role, lead, label, cwd, term_slot,
                             exp_val, now, now, now))
        except sqlite3.IntegrityError:  # the primary key or nodes_bind decides a race
            raise BusError(f"bus name @{name} is taken, or this session joined meanwhile: try again") from None
        return self.node(name)

    def set_node(self, name: str, **cols) -> dict:
        """Change some columns of a node (role, lead, label, cwd, kind, native_id, term_slot, team_name, expose)."""
        allowed = {"role", "lead", "label", "cwd", "kind", "native_id", "term_slot", "team_name", "expose"}
        if not cols or set(cols) - allowed:
            raise BusError(f"cannot set node columns {sorted(set(cols) - allowed)}")
        if cols.get("role", "worker") not in self.NODE_ROLES:
            raise BusError(f"bad role {cols['role']!r}")
        if "expose" in cols:
            from .policy import check_expose
            cols["expose"] = check_expose(cols["expose"])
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
        tasks and acked, expired or bounced messages keep the old address: they are history. A bound message
        or bound file moves only with its own session: one for an earlier session of a name stays at the old address."""
        old = [a for a in dict.fromkeys(old) if a and a != new]
        if not old:
            return {"tasks": 0, "messages": 0, "files": 0}
        marks = ",".join("?" * len(old))
        final = ",".join("?" * len(FINAL_TASK_STATES))
        n_tasks = n_msgs = n_files = 0
        with self.tx():
            for col in ("creator", "assignee", "owner"):
                n_tasks += self.db.execute(f"UPDATE tasks SET {col} = ? WHERE {col} IN ({marks}) AND state NOT IN"
                                           f" ({final})", (new, *old, *FINAL_TASK_STATES)).rowcount
            node = self.node(new[1:]) if new.startswith("@") else None
            native = f"{node['kind']}:{node['native_id']}" if node else new
            for col, own, args in (("sender", "", ()), ("recipient", " AND expected_native = ?", (native,))):
                n_msgs += self.db.execute(
                    f"UPDATE messages SET {col} = ? WHERE {col} IN ({marks})"
                    f" AND (state IN ('queued', 'passive', 'delivered') OR ({_OPEN_BOUND}{own}))",
                    (new, *old, *args),
                ).rowcount
            n_files += self.db.execute(
                f"UPDATE files SET sender = ? WHERE id <> ? AND sender IN ({marks})"
                " AND state NOT IN ('expired', 'refused')",
                (new, BOUND_RESERVE_ID, *old),
            ).rowcount
            n_files += self.db.execute(
                f"UPDATE files SET recipient = ? WHERE id <> ? AND recipient IN ({marks})"
                " AND state NOT IN ('expired', 'refused') AND (expected_native IS NULL OR expected_native = ?)",
                (new, BOUND_RESERVE_ID, *old, native),
            ).rowcount
            n_files += self.db.execute(
                f"UPDATE bound_files SET sender = ? WHERE sender IN ({marks})"
                " AND state IN ('bound_ready', 'bound_fetched')",
                (new, *old),
            ).rowcount
            if node is not None:
                n_files += self.db.execute(
                    "UPDATE bound_files SET recipient = ? WHERE state IN ('bound_ready', 'bound_fetched')"
                    " AND expected_native = ? AND recipient <> ?",
                    (new, native, new),
                ).rowcount
            else:
                n_files += self.db.execute(
                    f"UPDATE bound_files SET recipient = ? WHERE recipient IN ({marks})"
                    " AND state IN ('bound_ready', 'bound_fetched') AND expected_native = ?",
                    (new, *old, native),
                ).rowcount
            self.db.execute(f"UPDATE OR IGNORE file_wants SET who = ? WHERE who IN ({marks})", (new, *old))
            self.db.execute(f"DELETE FROM file_wants WHERE who IN ({marks})", (*old,))
            now_r = self.now()
            old_locks = self.db.execute(
                f"SELECT * FROM file_locks WHERE owner_node IN ({marks})", (*old,)
            ).fetchall()
            for rl in old_locks:
                existing_new = self.db.execute(
                    "SELECT id, expires_at FROM file_locks WHERE repo_root=? AND pattern=? AND owner_node=?",
                    (rl["repo_root"], rl["pattern"], new),
                ).fetchone()
                if existing_new is not None:
                    self.db.execute(
                        "UPDATE file_locks SET expires_at=MAX(expires_at, ?), updated_at=? WHERE id=?",
                        (rl["expires_at"], now_r, existing_new["id"]),
                    )
                    self.db.execute("DELETE FROM file_locks WHERE id=?", (rl["id"],))
                else:
                    self.db.execute(
                        "UPDATE file_locks SET owner_node=?, updated_at=? WHERE id=?",
                        (new, now_r, rl["id"]),
                    )
        return {"tasks": n_tasks, "messages": n_msgs, "files": n_files}

    def rename_node(self, old: str, new: str) -> dict:
        """The node, its workers' lead and the open rows that name it, in one transaction."""
        with self.tx():
            before = self.db.total_changes
            try:
                cur = self.db.execute("UPDATE nodes SET name = ?, updated_at = ? WHERE name = ?", (new, self.now(), old))
            except sqlite3.IntegrityError:
                raise BusError(f"bus name @{new} is taken") from None
            if cur.rowcount != 1:
                raise BusError(f"no node @{old}")
            by_trigger = self.db.total_changes - before - 1  # bound_messages_rename moved these
            self.db.execute("UPDATE nodes SET lead = ? WHERE lead = ?", (new, old))
            moved = self.readdress([f"@{old}"], f"@{new}")
            moved["messages"] += by_trigger
        return {"node": self.node(new), "readdressed": moved}

    def delete_node(self, name: str, why: str) -> dict:
        """Remove a node: its workers become unassigned; one line goes to archive.jsonl after the commit."""
        with self.tx():
            node = self.node(name)
            if node is None:
                raise BusError(f"no node @{name}")
            self.db.execute("UPDATE nodes SET lead = NULL WHERE lead = ?", (name,))
            for alias in self.actor_aliases(f"@{name}"):
                self.db.execute("DELETE FROM file_locks WHERE owner_node = ?", (alias,))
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
        cur = self.db.execute("UPDATE tasks SET assignee = ?, woken_at = NULL, stuck_at = NULL, updated_at = ?,"
                              " version = version + 1"
                              " WHERE id = ? AND state = 'queued'", (to, self.now(), int(task_id)))
        if cur.rowcount != 1:
            raise BusError(f"task {task_id} is not queued now (it is {self.task(task_id)['state']}): use --force")
        return self.task(task_id)

    def unread_count(self, who: str) -> int:
        unread = "('queued', 'passive', 'delivered', 'bound_queued', 'bound_passive', 'bound_delivered')"
        if who.startswith("@"):
            node = self.node(who[1:])
            cur_native = f"{node['kind']}:{node['native_id']}" if node is not None else None
            if cur_native is not None:
                return self.db.execute(
                    f"SELECT COUNT(*) FROM messages WHERE recipient = ? AND state IN {unread}"
                    " AND (expected_native IS NULL OR expected_native = ?)",
                    (who, cur_native),
                ).fetchone()[0]
            return self.db.execute(
                f"SELECT COUNT(*) FROM messages WHERE recipient = ? AND state IN {unread}"
                " AND expected_native IS NULL",
                (who,),
            ).fetchone()[0]
        return self.db.execute(
            f"SELECT COUNT(*) FROM messages WHERE recipient = ? AND state IN {unread}",
            (who,),
        ).fetchone()[0]

    def unread_passive_count(self, who: str) -> int:
        if not who or who.endswith(":?"):
            return 0
        now = self.now()
        if who.startswith("@"):
            node = self.node(who[1:])
            cur_native = f"{node['kind']}:{node['native_id']}" if node is not None else None
            if cur_native is not None:
                return self.db.execute(
                    "SELECT COUNT(*) FROM messages WHERE recipient = ? AND state IN ('passive', 'bound_passive')"
                    " AND expires_at >= ? AND (expected_native IS NULL OR expected_native = ?)",
                    (who, now, cur_native),
                ).fetchone()[0]
            return self.db.execute(
                "SELECT COUNT(*) FROM messages WHERE recipient = ? AND state = 'passive' AND expires_at >= ?"
                " AND expected_native IS NULL",
                (who, now),
            ).fetchone()[0]
        return self.db.execute(
            "SELECT COUNT(*) FROM messages WHERE recipient = ? AND state IN ('passive', 'bound_passive')"
            " AND expires_at >= ?",
            (who, now),
        ).fetchone()[0]

    def has_bound_records(self) -> bool:
        return (
            self.db.execute("SELECT 1 FROM messages WHERE expected_native IS NOT NULL LIMIT 1").fetchone() is not None
            or self.db.execute("SELECT 1 FROM bound_files LIMIT 1").fetchone() is not None
        )

    def daemon_lock_active(self) -> bool:
        now = self.now()
        if self.db.execute("SELECT 1 FROM locks WHERE name='daemon' AND until >= ? LIMIT 1", (now,)).fetchone() is None:
            return False
        try:
            last_sweep = float(self.meta_get("last_sweep", 0) or 0)
        except (TypeError, ValueError):
            last_sweep = 0.0
        return last_sweep > 0 and (now - last_sweep) < self.settings.sweep_every * 2.5

    def last_delivery_error(self, who: str) -> dict | None:
        row = self.db.execute("SELECT id, error, updated_at, state FROM messages WHERE recipient = ? AND error IS NOT"
                              " NULL ORDER BY updated_at DESC LIMIT 1", (who,)).fetchone()
        return self._pub_msg(row) if row else None

    def status(self) -> dict:
        """Rule 7: counts by state and the oldest record of each state."""
        out = {}
        for table, col in (("tasks", "updated_at"), ("messages", "updated_at")):
            rows = self.db.execute(f"SELECT state, COUNT(*) n, MIN({col}) oldest FROM {table} GROUP BY state").fetchall()
            agg: dict[str, dict] = {}
            for r in rows:
                st = r["state"][6:] if table == "messages" and r["state"].startswith("bound_") else r["state"]
                age = round(self.now() - r["oldest"])
                if st in agg:
                    agg[st]["count"] += r["n"]
                    agg[st]["oldest_age_s"] = max(agg[st]["oldest_age_s"], age)
                else:
                    agg[st] = {"count": r["n"], "oldest_age_s": age}
            out[table] = agg
        out["nodes"] = {r["role"]: r["n"] for r in self.db.execute("SELECT role, COUNT(*) n FROM nodes GROUP BY role")}
        active_locks = self.list_file_locks()
        if active_locks:
            conflicts = self.active_lock_conflicts(active_locks)
            fl_summary: dict = {"active": len(active_locks), "conflicts": len(conflicts)}
            if conflicts:
                fl_summary["warnings"] = [c["warning"] for c in conflicts]
            out["file_locks"] = fl_summary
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
            cur = self.db.execute("UPDATE locks SET until=? WHERE name=? AND owner=?",
                                  (now + self.settings.lock_ttl, name, owner))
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
            from .address import parse_task_ref
            raw_after = snap.get("after")
            if raw_after is not None and not isinstance(raw_after, (list, tuple)):
                raise BusError("task_sync 'after' must be a list")
            norm_after = []
            snap_auth = snap["authority"]
            for item in (raw_after or ()):
                if isinstance(item, bool) or not isinstance(item, (int, str)):
                    raise BusError(f"bad task_sync 'after' item {item!r}")
                if isinstance(item, int):
                    if item <= 0:
                        raise BusError(f"bad task_sync 'after' id {item!r}")
                    gref_item = f"{snap_auth}/{item}"
                else:
                    dev_p, num_p = parse_task_ref(item)
                    gref_item = f"{dev_p or snap_auth}/{num_p}"
                dep_mir = self.task_by_global_id(gref_item)
                norm_after.append(dep_mir["id"] if dep_mir is not None else gref_item)
            after_json = json.dumps(norm_after)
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
            if snap.get("has_files"):
                self.meta_set(f"task_has_files:{local_id}", "1")
            self.db.execute(
                "DELETE FROM task_alerts WHERE task_id = ? AND last_state != ?",
                (local_id, snap["state"]),
            )
            if snap["state"] in FINAL_TASK_STATES:
                self.release_task_locks(local_id)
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
        if not isinstance(sessions, list):
            return
        now = self.now()
        exp = now + (self.settings.presence_ttl if ttl_sec is None else float(ttl_sec))
        with self.tx():
            self.db.execute("DELETE FROM remote_sessions WHERE device = ?", (device,))
            for s in sessions:
                if not isinstance(s, dict):
                    continue
                addr = s.get("address")
                if not isinstance(addr, str) or not addr.strip():
                    continue
                lead = s.get("lead") if isinstance(s.get("lead"), str) and s.get("lead") else None
                kind = s.get("kind") if isinstance(s.get("kind"), str) else ""
                role = s.get("role") if isinstance(s.get("role"), str) else ""
                cwd = s.get("cwd") if isinstance(s.get("cwd"), str) else None
                state = s.get("state") if isinstance(s.get("state"), str) else None
                model = s.get("model") if isinstance(s.get("model"), str) and s.get("model") else None
                team_name = s.get("team_name") if isinstance(s.get("team_name"), str) and s.get("team_name") else None
                expose = s.get("expose") if isinstance(s.get("expose"), str) and s.get("expose") in ("all", "team", "local", "bot") else "all"
                joined = 0 if s.get("joined") is False else 1
                wakeable = 0 if s.get("wakeable") is False else 1
                title = s.get("title") if isinstance(s.get("title"), str) and s.get("title").strip() else None
                self.db.execute(
                    "INSERT OR REPLACE INTO remote_sessions"
                    " (device, address, kind, role, lead, cwd, state, model, team_name, expose, joined, wakeable, title, updated_at, expires_at)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (device, addr.strip(), kind, role, lead, cwd, state, model, team_name, expose, joined, wakeable, title, now, exp),
                )

    def remote_sessions_list(self, include_unjoined: bool = False) -> list[dict]:
        now = self.now()
        if include_unjoined:
            sql = "SELECT * FROM remote_sessions WHERE expires_at >= ? ORDER BY device, address"
        else:
            sql = "SELECT * FROM remote_sessions WHERE expires_at >= ? AND joined != 0 ORDER BY device, address"
        return [dict(r) for r in self.db.execute(sql, (now,)).fetchall()]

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

    # ---------- advisory file reservations (locks) ----------

    @staticmethod
    def _pub_file_lock(row, now: float) -> dict:
        d = dict(row)
        d["exclusive"] = bool(d.get("exclusive", 1))
        d["ttl_remaining_s"] = max(0.0, round(float(d["expires_at"]) - now, 1))
        return d

    def list_file_locks(self, repo_root: str | None = None, owner_node: str | None = None,
                        task_id: int | None = None) -> list[dict]:
        """List active (unexpired) advisory file reservations."""
        now = self.now()
        q = "SELECT * FROM file_locks WHERE expires_at >= ?"
        args: list[object] = [now]
        if repo_root is not None:
            q += " AND repo_root = ?"
            args.append(repo_root)
        if owner_node is not None:
            aliases = self.actor_aliases(owner_node)
            marks = ",".join("?" * len(aliases))
            q += f" AND owner_node IN ({marks})"
            args.extend(aliases)
        if task_id is not None:
            q += " AND task_id = ?"
            args.append(int(task_id))
        q += " ORDER BY repo_root, pattern, owner_node, id"
        return [self._pub_file_lock(r, now) for r in self.db.execute(q, args).fetchall()]

    def active_lock_conflicts(self, locks: list[dict] | None = None) -> list[dict]:
        """Return overlapping active lock pairs held by distinct owners in the same `repo_root`."""
        from . import file_locks as fl_mod
        rows = self.list_file_locks() if locks is None else locks
        out: list[dict] = []
        n = len(rows)
        for i in range(n):
            a = rows[i]
            a_aliases = set(self.actor_aliases(a["owner_node"]))
            for j in range(i + 1, n):
                b = rows[j]
                if a["repo_root"] != b["repo_root"]:
                    continue
                same_owner = b["owner_node"] in a_aliases
                if fl_mod.locks_conflict(a, b, same_owner=same_owner):
                    ta = f" (task {a['task_id']})" if a.get("task_id") is not None else ""
                    tb = f" (task {b['task_id']})" if b.get("task_id") is not None else ""
                    out.append({
                        "repo_root": a["repo_root"],
                        "a": {"id": a["id"], "owner_node": a["owner_node"], "pattern": a["pattern"],
                              "task_id": a["task_id"], "exclusive": a["exclusive"]},
                        "b": {"id": b["id"], "owner_node": b["owner_node"], "pattern": b["pattern"],
                              "task_id": b["task_id"], "exclusive": b["exclusive"]},
                        "warning": (
                            f"overlapping file locks in {a['repo_root']}: "
                            f"{a['owner_node']} holds {a['pattern']!r}{ta} vs "
                            f"{b['owner_node']} holds {b['pattern']!r}{tb}"
                        ),
                    })
        return out

    def reserve_file_locks(self, owner_node: str, repo_root: str, patterns: list[str],
                           *, task_id: int | None = None, exclusive: bool = True,
                           ttl_sec: float | None = None, strict: bool = False) -> dict:
        """Create or renew advisory file reservations in `repo_root`, checking active conflicts atomically."""
        from . import file_locks as fl_mod
        ttl = self.settings.file_lock_ttl if ttl_sec is None else float(ttl_sec)
        if not math.isfinite(ttl) or ttl <= 0:
            raise BusError(f"file lock ttl_sec must be a finite number > 0, got {ttl_sec!r}")
        excl_int = 1 if exclusive else 0
        owner_aliases = set(self.actor_aliases(owner_node))
        with self.tx():
            if task_id is not None:
                t = self.task(int(task_id))
                if t["state"] in FINAL_TASK_STATES:
                    raise BusError(f"cannot attach file lock to {t['state']} task {task_id}")
            now = self.now()
            exp = now + ttl
            existing = self.list_file_locks(repo_root=repo_root)
            conflicts: list[dict] = []
            for pat in patterns:
                cand = {"repo_root": repo_root, "pattern": pat, "owner_node": owner_node,
                        "task_id": task_id, "exclusive": bool(exclusive)}
                for other in existing:
                    if fl_mod.locks_conflict(cand, other, same_owner=(other["owner_node"] in owner_aliases)):
                        ot = f" (task {other['task_id']})" if other.get("task_id") is not None else ""
                        conflicts.append({
                            "pattern": pat,
                            "conflicting_lock_id": other["id"],
                            "conflicting_owner": other["owner_node"],
                            "conflicting_pattern": other["pattern"],
                            "conflicting_task_id": other["task_id"],
                            "conflicting_exclusive": other["exclusive"],
                            "expires_at": other["expires_at"],
                            "warning": (
                                f"{other['owner_node']} already holds "
                                f"{'exclusive' if other['exclusive'] else 'shared'} lock "
                                f"{other['pattern']!r}{ot} overlapping {pat!r}"
                            ),
                        })
            if strict and conflicts:
                first_w = conflicts[0]["warning"]
                raise BusError(f"file lock conflict in {repo_root}: {first_w}")
            saved: list[dict] = []
            for pat in patterns:
                self.db.execute(
                    "INSERT INTO file_locks"
                    " (repo_root, pattern, owner_node, task_id, exclusive, created_at, updated_at, expires_at)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
                    " ON CONFLICT(repo_root, pattern, owner_node) DO UPDATE SET"
                    " task_id=CASE"
                    "   WHEN excluded.task_id IS NOT NULL THEN excluded.task_id"
                    "   WHEN file_locks.expires_at >= excluded.updated_at THEN file_locks.task_id"
                    "   ELSE NULL"
                    " END,"
                    " exclusive=excluded.exclusive, updated_at=excluded.updated_at,"
                    " expires_at=excluded.expires_at",
                    (repo_root, pat, owner_node, int(task_id) if task_id is not None else None,
                     excl_int, now, now, exp),
                )
                row = self.db.execute(
                    "SELECT * FROM file_locks WHERE repo_root=? AND pattern=? AND owner_node=?",
                    (repo_root, pat, owner_node),
                ).fetchone()
                saved.append(self._pub_file_lock(row, now))
        self.log("file_reserve", owner=owner_node, repo=repo_root, patterns=patterns,
                 task=task_id, exclusive=bool(exclusive), conflicts=len(conflicts))
        res: dict = {"repo_root": repo_root, "locks": saved, "conflicts": conflicts}
        if conflicts:
            res["warning"] = "; ".join(dict.fromkeys(c["warning"] for c in conflicts))
        return res

    def release_file_locks(self, *, owner_nodes: tuple[str, ...] | None = None,
                           repo_root: str | None = None, patterns: list[str] | None = None,
                           task_id: int | None = None, lock_id: int | None = None) -> list[dict]:
        """Delete matching file locks and return the released lock dicts."""
        with self.tx():
            now = self.now()
            q = "SELECT * FROM file_locks WHERE 1=1"
            args: list[object] = []
            if lock_id is not None:
                q += " AND id = ?"
                args.append(int(lock_id))
            if owner_nodes:
                marks = ",".join("?" * len(owner_nodes))
                q += f" AND owner_node IN ({marks})"
                args.extend(owner_nodes)
            if repo_root is not None:
                q += " AND repo_root = ?"
                args.append(repo_root)
            if patterns:
                pmarks = ",".join("?" * len(patterns))
                q += f" AND pattern IN ({pmarks})"
                args.extend(patterns)
            if task_id is not None:
                q += " AND task_id = ?"
                args.append(int(task_id))
            rows = self.db.execute(q + " ORDER BY id", args).fetchall()
            if not rows:
                return []
            ids = [r["id"] for r in rows]
            imarks = ",".join("?" * len(ids))
            self.db.execute(f"DELETE FROM file_locks WHERE id IN ({imarks})", ids)
            released = [self._pub_file_lock(r, now) for r in rows]
        self.log("file_release", count=len(released), ids=[r["id"] for r in released])
        return released

    def release_task_locks(self, task_id: int) -> int:
        """Auto-release all advisory file locks linked to `task_id`."""
        cur = self.db.execute("DELETE FROM file_locks WHERE task_id = ?", (int(task_id),))
        if cur.rowcount > 0:
            self.log("file_release_task", task=int(task_id), count=cur.rowcount)
        return cur.rowcount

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
    task_ref TEXT,
    body TEXT NOT NULL,
    state TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    error TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    expires_at REAL NOT NULL,
    delivered_at REAL,
    acked_at REAL,
    expected_native TEXT,
    urgent INTEGER NOT NULL DEFAULT 1,
    wake_after REAL,
    notice INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS messages_recipient_state ON messages(recipient, state);
CREATE INDEX IF NOT EXISTS messages_task ON messages(task_id);
CREATE TABLE IF NOT EXISTS task_files (
    task_id INTEGER NOT NULL,
    file_id TEXT NOT NULL,
    PRIMARY KEY (task_id, file_id)
);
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
    expose TEXT NOT NULL DEFAULT 'all',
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
    model TEXT,
    team_name TEXT,
    expose TEXT NOT NULL DEFAULT 'all',
    joined INTEGER NOT NULL DEFAULT 1,
    wakeable INTEGER NOT NULL DEFAULT 1,
    title TEXT,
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
    expires_at REAL NOT NULL,
    expected_native TEXT
);
CREATE TABLE IF NOT EXISTS bound_files (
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
    expires_at REAL NOT NULL,
    expected_native TEXT NOT NULL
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
CREATE TABLE IF NOT EXISTS file_locks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    repo_root TEXT NOT NULL,
    pattern TEXT NOT NULL,
    owner_node TEXT NOT NULL,
    task_id INTEGER,
    exclusive INTEGER NOT NULL DEFAULT 1,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    expires_at REAL NOT NULL,
    UNIQUE (repo_root, pattern, owner_node)
);
CREATE INDEX IF NOT EXISTS file_locks_owner ON file_locks(owner_node);
CREATE INDEX IF NOT EXISTS file_locks_task ON file_locks(task_id) WHERE task_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS file_locks_expires ON file_locks(expires_at);
CREATE TABLE IF NOT EXISTS task_alerts (
    task_id INTEGER PRIMARY KEY,
    last_state TEXT NOT NULL,
    last_version INTEGER NOT NULL DEFAULT 1,
    alerted_at REAL NOT NULL
);
"""

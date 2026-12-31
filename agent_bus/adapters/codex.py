"""Codex CLI: codex:<thread-id|name>, sent with `codex queue --thread ... --message ...` (DESIGN.md 3.4)."""
import os
import subprocess

from .. import oslayer
from ..store import DELIVERY_TIMEOUT, Bus, BusError

KIND = "codex"
ARGV_TEXT = True  # the text is a command argument


def send_codex(thread: str, text: str, sender: str) -> str:
    r = oslayer.run_isolated(
        oslayer.command("codex", oslayer.which) + ["queue", "--thread", thread, "--message", text],
        timeout=DELIVERY_TIMEOUT,
    )
    if r.returncode:
        raise BusError(f"codex queue failed ({r.returncode}): {(r.stderr or r.stdout).strip()[:300]}")
    return r.stdout.strip() or f"queued for Codex thread {thread}"


def send(bus: Bus, target: str, text: str, sender: str) -> str:
    return send_codex(target, text, sender)


def liveness(bus: Bus, target: str) -> None:
    """Unknown: Codex has no per-thread process or registry that the bus can read."""
    return None


# ---------- nodes: the native id is the thread id (DESIGN.md 11) ----------

THREAD_VAR = "CODEX_THREAD_ID"  # set by Codex in its shell tool's environment (unverified: live test 1)


def send_native(bus: Bus, native_id: str, text: str, sender: str) -> str:
    return send_codex(native_id, text, sender)


def liveness_native(bus: Bus, native_id: str) -> None:
    return None


def state_native(bus: Bus, native_id: str) -> None:
    return None


def native_of(bus: Bus, target: str) -> str:
    return target  # a thread id, or a session name that `codex queue` accepts


def shell_identity(bus: Bus, pid: int, env=None, allow_subagent: bool = False) -> dict:
    from ..address import TARGET_RE
    env = os.environ if env is None else env
    thread = env.get(THREAD_VAR) or ""
    if not TARGET_RE["codex"].fullmatch(thread):
        raise BusError(f"{THREAD_VAR} is not set: run this from the Codex agent's shell tool "
                       f"(or pass the thread id with --as codex:<thread> on the tools)")
    return {"kind": KIND, "native_id": thread, "cwd": os.getcwd(), "raw": [f"codex:{thread}"], "display": thread}


def identity(bus: Bus | None = None) -> None:
    """Unknown: MCP servers run under the shared app-server (DESIGN.md 7.1 test 4). Workers pass `me`."""
    return None


# ---------- the model of a session (bus ls; DESIGN.md 11.12) ----------

def thread_row(native_id: str) -> dict | None:
    """The thread's row in Codex's own state database (the newest state_<n>.sqlite; read only), or None."""
    import glob
    import sqlite3
    from pathlib import Path
    home = Path(os.environ.get("CODEX_HOME") or oslayer.user_home() / ".codex").resolve()
    dbs = sorted(glob.glob(str(home / "state_*.sqlite")), key=lambda p: int("".join(filter(str.isdigit, Path(p).stem)) or 0))
    if not dbs:
        return None
    try:
        con = sqlite3.connect(f"{Path(dbs[-1]).as_uri()}?mode=ro", uri=True, timeout=1)
        con.row_factory = sqlite3.Row
        try:
            row = con.execute("SELECT * FROM threads WHERE id = ?", (native_id,)).fetchone()
        finally:
            con.close()
    except sqlite3.Error:
        return None
    return dict(row) if row else None


def model_native(bus: Bus, native_id: str) -> str | None:
    """'<model> <reasoning effort>' of the thread, or None."""
    row = thread_row(native_id) or {}
    if not row.get("model"):
        return None
    return f"{row['model']} {row['reasoning_effort']}" if row.get("reasoning_effort") else row["model"]


def cwd_native(bus: Bus, native_id: str) -> str | None:
    """The thread's working folder (Codex cannot be asked; its state database knows it), or None."""
    return (thread_row(native_id) or {}).get("cwd") or None


# ---------- running Codex process detection (DESIGN.md 13.4) ----------

CODEX_ROLLOUT_RE = None


def rollout_thread_id(path: str, env=None) -> str | None:
    """Extract Codex thread UUID from a rollout file path under `$CODEX_HOME/sessions` or `.codex/sessions`."""
    import re
    from pathlib import Path
    global CODEX_ROLLOUT_RE
    if CODEX_ROLLOUT_RE is None:
        CODEX_ROLLOUT_RE = re.compile(r"[/\\]\.codex[/\\]sessions[/\\].*rollout-.*-([0-9a-fA-F-]{36})\.jsonl$")
    m = CODEX_ROLLOUT_RE.search(path)
    if m:
        return m.group(1)
    env_map = os.environ if env is None else env
    codex_home = (env_map.get("CODEX_HOME") or "").strip() or str(oslayer.user_home() / ".codex")
    norm = path.replace("\\", "/")
    candidates = {str(Path(codex_home) / "sessions").replace("\\", "/").rstrip("/") + "/"}
    try:
        real_home = os.path.realpath(codex_home)
        if real_home:
            candidates.add(str(Path(real_home) / "sessions").replace("\\", "/").rstrip("/") + "/")
        real_sess = os.path.realpath(str(Path(codex_home) / "sessions"))
        if real_sess:
            candidates.add(real_sess.replace("\\", "/").rstrip("/") + "/")
    except OSError:
        pass
    for sess_prefix in candidates:
        matched = norm.startswith(sess_prefix) or (os.name == "nt" and norm.lower().startswith(sess_prefix.lower()))
        if matched:
            m2 = re.search(r"rollout-.*-([0-9a-fA-F-]{36})\.jsonl$", norm[len(sess_prefix):])
            if m2:
                return m2.group(1)
    return None


def running_threads(procs=None, files_of=None, include_shared: bool = False,
                    pid_tids_out: dict[int, set[str]] | None = None) -> dict[str, int]:
    """{thread_id: pid} for live codex processes holding a rollout session file open.

    Best-effort: returns {} on Windows or when process listing / open_files is unavailable.
    By default excludes shared `codex app-server` processes; pass `include_shared=True` to include them
    (preferring non-shared TUI holders over shared `app-server` holders when both hold the same rollout).
    """
    procs = oslayer.process_list() if procs is None else procs
    if not procs:
        return {}
    files_of = oslayer.open_files if files_of is None else files_of
    from ..delivery import _classify_codex_cmd, _classify_pid_cmd, _extract_cli_args, _read_proc_argv
    found: dict[str, int] = {}
    shared_found: dict[str, int] = {}
    for pid, _ppid, _age, cmd in procs:
        if "codex" not in cmd.lower():
            continue
        if _extract_cli_args(cmd, ("codex", "codex.exe")) is None:
            argv = _read_proc_argv(pid)
            if not argv or _extract_cli_args(argv, ("codex", "codex.exe")) is None:
                continue
        st = _classify_pid_cmd(pid, cmd, _classify_codex_cmd)
        if st == "shared":
            if not include_shared:
                continue
        target_map = shared_found if st == "shared" else found
        for path in files_of(pid):
            tid = rollout_thread_id(path)
            if tid:
                if pid_tids_out is not None:
                    pid_tids_out.setdefault(pid, set()).add(tid)
                target_map.setdefault(tid, pid)
    if include_shared:
        for tid, pid in shared_found.items():
            found.setdefault(tid, pid)
    return found

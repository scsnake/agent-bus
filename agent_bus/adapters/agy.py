"""agy (Antigravity CLI): agy:<conversation-id>, sent with the hidden `agy agentapi send-message`.

Credentials come from a live captured token file (`bus agy-capture`, DESIGN.md 3.4, 7.10) or, when
missing or stale (e.g. after `agy -r` resume), auto-discovered from `daemon/cli_*.json` matched to the
live `agy` process holding `presence/<conv>.lock`.
"""
import http.client
import json
import os
import subprocess
import urllib.parse
import urllib.request
from pathlib import Path

from .. import oslayer
from ..address import TARGET_RE
from ..store import DELIVERY_TIMEOUT, Bus, BusError, tmp_name

KIND = "agy"
ARGV_TEXT = True  # the text is a command argument
AGY_VARS = ("ANTIGRAVITY_LS_ADDRESS", "ANTIGRAVITY_CSRF_TOKEN", "ANTIGRAVITY_CONVERSATION_ID")
LOOPBACK_HOSTS = ("127.0.0.1", "localhost", "::1")
RUN_STATE_MAP = {
    "RUN_STATE_IDLE": "idle",
    "RUN_STATE_RUNNING": "busy",
    "RUN_STATE_CANCELLING": "busy",
}


def _loopback_ls_endpoint(vals: dict) -> tuple[str, str] | None:
    """Return validated loopback `(addr, token)` from agy connection vals, or None."""
    addr = (vals.get("ANTIGRAVITY_LS_ADDRESS") or "").strip()
    token = (vals.get("ANTIGRAVITY_CSRF_TOKEN") or "").strip()
    if not addr or not token:
        return None
    try:
        u = urllib.parse.urlsplit(f"http://{addr}")
        port = u.port
    except ValueError:
        return None
    if u.scheme != "http" or u.hostname not in LOOPBACK_HOSTS or port is None \
            or u.path or u.query or u.fragment or u.username is not None or u.password is not None:
        return None
    return addr, token


def agy_run_state(vals: dict, conv: str, timeout: float = 0.5) -> str | None:
    """Query the local agy language server for a conversation's runState (DESIGN.md 12.1).

    Only loopback addresses are accepted and proxies are bypassed, so the CSRF token never leaves the host.
    Returns RUN_STATE_RUNNING, RUN_STATE_IDLE, RUN_STATE_CANCELLING, or None when unreachable.
    """
    if not conv:
        return None
    ep = _loopback_ls_endpoint(vals)
    if ep is None:
        return None
    addr, token = ep
    req = urllib.request.Request(
        f"http://{addr}/product.v1.ConversationService/GetConversation",
        data=json.dumps({"conversationId": conv}).encode("utf-8"),
        headers={"Content-Type": "application/json", "Connect-Protocol-Version": "1",
                 "x-antigravity-csrf-token": token},
        method="POST",
    )
    try:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(req, timeout=timeout) as resp:
            data = json.loads(resp.read().decode("utf-8", errors="replace"))
    except (OSError, ValueError, http.client.HTTPException):
        return None
    state = (data.get("state") or {}).get("runState") if isinstance(data, dict) else None
    return state if isinstance(state, str) else None


def rename_conversation(vals: dict, conv: str, title: str, timeout: float = 1.5) -> bool:
    """Set a custom title on an agy conversation via local Connect HTTP+JSON UpdateConversation."""
    t = (title or "").strip()
    if not conv or not t or not TARGET_RE["agy"].fullmatch(conv):
        return False
    ep = _loopback_ls_endpoint(vals)
    if ep is None:
        return False
    addr, token = ep
    req = urllib.request.Request(
        f"http://{addr}/product.v1.ConversationService/UpdateConversation",
        data=json.dumps({"conversationId": conv, "annotations": {"title": t}}).encode("utf-8"),
        headers={"Content-Type": "application/json", "Connect-Protocol-Version": "1",
                 "x-antigravity-csrf-token": token},
        method="POST",
    )
    try:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(req, timeout=timeout) as resp:
            return 200 <= getattr(resp, "status", 200) < 300
    except (OSError, ValueError, http.client.HTTPException):
        return False


def rename_native(bus: Bus, native_id: str, title: str, timeout: float = 1.5) -> bool:
    """Best-effort rename of an agy conversation using its captured or discovered local daemon."""
    if not TARGET_RE["agy"].fullmatch(native_id or ""):
        return False
    vals = resolve_token(bus.root, native_id)
    if not vals:
        return False
    return rename_conversation(vals, native_id, title, timeout=timeout)


def agy_token_file(root: Path, conv: str) -> Path:
    if not TARGET_RE["agy"].fullmatch(conv or ""):
        raise BusError(f"bad agy conversation id {conv!r}")
    return Path(root) / "agy" / f"{conv}.env"


def token_alive(vals: dict) -> bool:
    """The agy process of a token file still runs. START, when the file has it, rules out a reused PID
    (Windows reuses PIDs soon; DESIGN.md 10.2 W1)."""
    if not oslayer.pid_alive(vals.get("PID")):
        return False
    want, now = vals.get("START"), oslayer.proc_start(vals.get("PID"))
    return not want or now is None or want == now


def read_env_file(path: Path) -> dict:
    out = {}
    for line in Path(path).read_text(encoding="utf-8").splitlines():
        k, _, v = line.partition("=")
        out[k] = v
    return out


def agy_capture(root: Path, env=None, chain=None) -> dict:
    """Write the agy token file for the calling conversation: $root/agy/<conversation>.env, mode 600.

    Run by the agy agent itself (`bus agy-capture` from its shell tool): agy exports the ANTIGRAVITY_*
    variables only there. The file holds the PID of the agy process, so the sweep deletes it when that
    agy ends (DESIGN.md Rule 2). The token is never printed.
    """
    env = os.environ if env is None else env
    missing = [k for k in AGY_VARS if not env.get(k)]
    if missing:
        raise BusError(f"{', '.join(missing)} not set: run `bus agy-capture` from the agy agent's shell tool")
    conv = env["ANTIGRAVITY_CONVERSATION_ID"]
    f = agy_token_file(root, conv)  # checks the conversation id: it becomes a file name
    chain = oslayer.parent_chain() if chain is None else chain
    agy_pid = next((pid for pid, comm in chain if comm.endswith("agy")), None)
    if agy_pid is None:
        raise BusError("no agy parent process found: run `bus agy-capture` from the agy agent's shell tool")
    Path(root).mkdir(parents=True, exist_ok=True)
    oslayer.private_dir(root, top=True)  # before the agy folder is made in it
    f.parent.mkdir(exist_ok=True)
    oslayer.private_dir(f.parent)
    tmp = f.parent / tmp_name(f.name)
    start = oslayer.proc_start(agy_pid)
    text = "".join(f"{k}={env[k]}\n" for k in AGY_VARS[:2]) + f"PID={agy_pid}\n" + (f"START={start}\n" if start else "")
    oslayer.write_private(tmp, text)
    oslayer.replace(tmp, f)
    return {"conversation": conv, "address": f"agy:{conv}", "pid": agy_pid, "file": str(f)}


def _read_daemon_file(path: Path) -> dict | None:
    """Parse one `daemon/cli_*.json` file into `{"pid": int, "vals": dict}`, or None if invalid/dead."""
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict):
        return None
    pid = data.get("pid")
    port = data.get("httpPort")
    token = data.get("csrfToken")
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        return None
    if isinstance(port, bool) or not isinstance(port, int) or not (1 <= port <= 65535):
        return None
    if not isinstance(token, str) or not token.strip():
        return None
    if not oslayer.pid_alive(pid):
        return None
    vals = {
        "ANTIGRAVITY_LS_ADDRESS": f"127.0.0.1:{port}",
        "ANTIGRAVITY_CSRF_TOKEN": token.strip(),
        "PID": str(pid),
    }
    return {"pid": pid, "vals": vals, "file": path}


def _daemon_entries_in(cli_dir: Path) -> list[dict]:
    """Live `daemon/cli_*.json` entries in one agy-cli dir, newest mtime first."""
    d = Path(cli_dir) / "daemon"
    if not d.is_dir():
        return []
    def mtime(p: Path) -> float:
        try:
            return p.stat().st_mtime
        except OSError:  # an agy that ends deletes its file: do not lose the others
            return 0.0

    out = []
    for p in sorted(d.glob("cli_*.json"), key=mtime, reverse=True):
        entry = _read_daemon_file(p)
        if entry is not None:
            out.append(entry)
    return out


def _path_matches_lock(path: str, conv: str) -> bool:
    return path.replace("\\", "/").endswith(f"/presence/{conv}.lock")


def _lock_conv_from_path(path: str) -> str | None:
    norm = path.replace("\\", "/")
    marker = "/presence/"
    idx = norm.rfind(marker)
    if idx < 0 or not norm.endswith(".lock"):
        return None
    conv = norm[idx + len(marker):-len(".lock")]
    return conv if "/" not in conv and TARGET_RE["agy"].fullmatch(conv) else None


def _daemon_cli_dirs() -> list[Path]:
    """Candidate agy-cli dirs for `daemon/cli_*.json` lookup.

    Honors `AGY_DAEMON_DIR` when set (empty string disables daemon auto-discovery; a path scopes to that dir).
    """
    override = os.environ.get("AGY_DAEMON_DIR")
    if override is not None:
        return [Path(override)] if override.strip() else []
    return _agy_cli_dirs()


def daemon_for_pid(pid: int, cli_dirs=None) -> dict | None:
    """Live `daemon/cli_*.json` vals for one agy PID across profile dirs, or None."""
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        return None
    dirs = _daemon_cli_dirs() if cli_dirs is None else list(cli_dirs)
    for d in dirs:
        for entry in _daemon_entries_in(d):
            if entry["pid"] == pid:
                return entry["vals"]
    return None


def auto_capture_from_ancestors(root: Path, conv: str, chain=None, cli_dirs=None, files_of=None) -> dict | None:
    """Auto-save `<root>/agy/<conv>.env` from a direct ancestor `agy` daemon (used by `agy-pre` on Windows)."""
    if not TARGET_RE["agy"].fullmatch(conv or ""):
        return None
    chain = oslayer.parent_chain() if chain is None else chain
    if not chain:
        return None
    files_fn = oslayer.open_files if files_of is None else files_of
    for pid, comm in chain:
        base = comm.replace("\\", "/").rsplit("/", 1)[-1].lower()
        if base not in ("agy", "antigravity"):
            continue
        vals = daemon_for_pid(pid, cli_dirs=cli_dirs)
        if vals is None:
            continue
        paths = files_fn(pid)
        if paths:
            # On POSIX, open_files is available: require this PID to hold `presence/<conv>.lock` and no other conv lock.
            lock_convs = {c for p in paths for c in (_lock_conv_from_path(p),) if c}
            if lock_convs != {conv}:
                continue
        f = agy_token_file(root, conv)
        Path(root).mkdir(parents=True, exist_ok=True)
        oslayer.private_dir(root, top=True)
        f.parent.mkdir(exist_ok=True)
        oslayer.private_dir(f.parent)
        tmp = f.parent / tmp_name(f.name)
        start = oslayer.proc_start(pid)
        saved = dict(vals)
        if start:
            saved["START"] = start
        text = (
            f"ANTIGRAVITY_LS_ADDRESS={saved['ANTIGRAVITY_LS_ADDRESS']}\n"
            f"ANTIGRAVITY_CSRF_TOKEN={saved['ANTIGRAVITY_CSRF_TOKEN']}\n"
            f"PID={pid}\n"
            + (f"START={start}\n" if start else "")
        )
        oslayer.write_private(tmp, text)
        oslayer.replace(tmp, f)
        return saved
    return None


def discover_daemon(conv: str, *, require_lock: bool = False, cli_dirs=None, files_of=None) -> dict | None:
    """Auto-discover a live `daemon/cli_*.json` owning `conv`, or None.

    Scopes to profile dirs containing `conversations/<conv>.db` or `presence/<conv>.lock`.
    Proof of ownership is a live daemon PID holding `presence/<conv>.lock` open. When no PID shows open files
    (Windows, or lsof failed), the only other proof is a single `RUN_STATE_RUNNING` daemon; `require_lock=True`
    refuses that one, because it ends with the turn. Never pick a daemon without proof, not even the only one:
    `agentapi send-message` returns 0 for a conversation that the daemon does not serve, so the wake is lost
    but recorded as delivered.
    """
    if not TARGET_RE["agy"].fullmatch(conv or ""):
        return None
    dirs = _daemon_cli_dirs() if cli_dirs is None else list(cli_dirs)
    files_fn = oslayer.open_files if files_of is None else files_of
    for d in dirs:
        if not ((d / "conversations" / f"{conv}.db").exists() or (d / "presence" / f"{conv}.lock").exists()):
            continue
        live = _daemon_entries_in(d)
        if not live:
            continue
        any_open_files = False
        for entry in live:
            paths = files_fn(entry["pid"])
            if paths:
                any_open_files = True
                if any(_path_matches_lock(p, conv) for p in paths):
                    return entry["vals"]
        if any_open_files or require_lock:
            continue
        running = [e["vals"] for e in live if agy_run_state(e["vals"], conv) == "RUN_STATE_RUNNING"]
        if len(running) == 1:
            return running[0]
    return None


def resolve_token(root: Path, conv: str, *, require_lock: bool = False, cli_dirs=None,
                  files_of=None) -> dict | None:
    """Live agy connection vals for `conv`: captured `.env` first, then `daemon/cli_*.json` discovery."""
    f = agy_token_file(root, conv)
    if f.exists():
        try:
            vals = read_env_file(f)
        except OSError:
            vals = None
        if vals and token_alive(vals):
            return vals
    return discover_daemon(conv, require_lock=require_lock, cli_dirs=cli_dirs, files_of=files_of)


def _daemon_identity_hits(pids: set[str], cli_dirs=None, files_of=None) -> list[tuple[str, dict]]:
    """(conv, vals) for live conversations held open by parent `agy` PIDs via `daemon/cli_*.json`."""
    dirs = _daemon_cli_dirs() if cli_dirs is None else list(cli_dirs)
    files_fn = oslayer.open_files if files_of is None else files_of
    seen_pids: set[int] = set()
    hits: list[tuple[str, dict]] = []
    seen_convs: set[str] = set()
    for d in dirs:
        for entry in _daemon_entries_in(d):
            pid = entry["pid"]
            if str(pid) not in pids or pid in seen_pids:
                continue
            seen_pids.add(pid)
            for path in files_fn(pid):
                conv = _lock_conv_from_path(path)
                if conv and conv not in seen_convs:
                    seen_convs.add(conv)
                    hits.append((conv, entry["vals"]))
    return hits


def send_agy(conv: str, text: str, sender: str, root: Path) -> str:
    f = agy_token_file(root, conv)
    vals = resolve_token(root, conv)
    if vals is None:
        if f.exists():
            raise BusError(f"agy conversation {conv}: its agy process ended")
        raise BusError(f"no token for agy conversation {conv}: the agy agent must run `bus agy-capture` once")
    # Drop caller ANTIGRAVITY_* vars (conversation/profile/metadata) so another agy session's LS
    # never validates the sender's conversation ID against its own store.
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("ANTIGRAVITY_")}
    env.update({k: v for k, v in vals.items() if k.startswith("ANTIGRAVITY_")})
    r = oslayer.run_isolated(
        oslayer.command("agy", oslayer.which) + ["agentapi", "send-message", "--title",
                                                 f"agent-bus from {sender}", conv, text],
        timeout=DELIVERY_TIMEOUT,
        env=env,
    )
    if r.returncode:
        raise BusError(f"agy agentapi failed ({r.returncode}): {(r.stderr or r.stdout).strip()[:300]}")
    return f"sent to agy conversation {conv}"


def send(bus: Bus, target: str, text: str, sender: str) -> str:
    return send_agy(target, text, sender, bus.root)


NO_TOKEN = "no token"


def liveness(bus: Bus, target: str) -> bool | None:
    f = agy_token_file(bus.root, target)
    try:
        if f.exists():
            if token_alive(read_env_file(f)):
                return True
            return discover_daemon(target) is not None
        return True if discover_daemon(target) is not None else None
    except OSError:
        return None


# ---------- nodes: the native id is the conversation id (DESIGN.md 11) ----------

def send_native(bus: Bus, native_id: str, text: str, sender: str) -> str:
    return send_agy(native_id, text, sender, bus.root)


def liveness_native(bus: Bus, native_id: str) -> bool | None:
    return liveness(bus, native_id)


def state_native(bus: Bus, native_id: str) -> str | None:
    """idle, busy, or live; "no token" when no captured token or live daemon exists; None (gone) when
    a captured token's agy process ended and no live daemon owns the conversation."""
    f = agy_token_file(bus.root, native_id)
    vals = None
    if f.exists():
        try:
            cand = read_env_file(f)
        except OSError:
            return None
        if token_alive(cand):
            vals = cand
    if vals is None:
        vals = discover_daemon(native_id)
    if vals is None and not f.exists():
        return NO_TOKEN
    if vals is None:
        return None
    return RUN_STATE_MAP.get(agy_run_state(vals, native_id), "live")


def cwd_native(bus: Bus, native_id: str) -> str | None:
    return None


def native_of(bus: Bus, target: str) -> str:
    return target


def shell_identity(bus: Bus, pid: int, env=None, allow_subagent: bool = False) -> dict:
    """agy: save the token file first (the old `bus agy-capture`), then bind the conversation. A subagent has
    its own conversation id; it joins only with allow_subagent (a join there binds the subagent)."""
    env = os.environ if env is None else env
    root_conv = env.get("ANTIGRAVITY_ROOT_CONVERSATION_ID")
    conv = env.get("ANTIGRAVITY_CONVERSATION_ID")
    if root_conv and conv and root_conv != conv and not allow_subagent:
        raise BusError("this is an agy subagent (its conversation is not the root conversation): run the "
                       "command in the main conversation, or add --subagent to bind this subagent")
    cap = agy_capture(bus.root, env)
    return {"kind": KIND, "native_id": cap["conversation"], "cwd": os.getcwd(), "raw": [cap["address"]],
            "display": cap["conversation"]}


def identity(bus: Bus | None = None) -> str | None:
    """agy:<conversation> of a live token file or daemon lock whose PID is a parent agy process.

    One agy process can serve several conversations (TUI /new, /conversations, agy --hub, or shared
    `agy server`): merge live `.env` files and `daemon/cli_*.json` lock hits for the parent PID so an
    unjoined or zero-capture conversation is never misidentified as a sibling `.env` conversation. When
    more than one conversation shares the parent PID, query GetConversation for the single
    RUN_STATE_RUNNING conversation. If zero or several are running, return None so the caller passes
    `me` (DESIGN.md 12.1, 13.6).
    """
    if bus is None:
        return None
    # Use only the nearest agy ancestor so a nested agy session never inherits a grandparent agy conversation.
    nearest = next((str(p) for p, comm in oslayer.parent_chain() if comm.endswith("agy")), None)
    pids = {nearest} if nearest else set()
    hits: list[tuple[str, dict]] = []
    seen: set[str] = set()
    for f in sorted((bus.root / "agy").glob("*.env")) if (bus.root / "agy").is_dir() else []:
        try:
            vals = read_env_file(f)
            if vals.get("PID") in pids and token_alive(vals):
                hits.append((f.stem, vals))
                seen.add(f.stem)
        except OSError:
            continue
    if pids:
        for conv, vals in _daemon_identity_hits(pids):
            if conv not in seen:
                seen.add(conv)
                hits.append((conv, vals))
    if not hits:
        return None
    if len(hits) == 1:
        return f"agy:{hits[0][0]}"
    states = [(conv, agy_run_state(vals, conv)) for conv, vals in hits]
    if any(st is None for _, st in states):
        return None
    running = [conv for conv, st in states if st == "RUN_STATE_RUNNING"]
    return f"agy:{running[0]}" if len(running) == 1 else None


# ---------- running agy process detection (DESIGN.md 13.3) ----------

AGY_LOCK_RE = None  # compiled lazily below


def running_conversations(procs=None, files_of=None,
                          pid_convs_out: dict[int, set[str]] | None = None) -> dict[str, int]:
    """{conversation_id: pid} for live agy processes holding presence/<uuid>.lock open.

    Best-effort: returns {} on Windows or when process listing / open_files is unavailable.
    """
    import re
    global AGY_LOCK_RE
    if AGY_LOCK_RE is None:
        AGY_LOCK_RE = re.compile(r"[/\\]presence[/\\]([0-9a-fA-F-]{36})\.lock$")
    procs = oslayer.process_list() if procs is None else procs
    if not procs:
        return {}
    files_of = oslayer.open_files if files_of is None else files_of
    from ..delivery import _classify_agy_cmd, _classify_pid_cmd, _extract_cli_args, _read_proc_argv
    found: dict[str, int] = {}
    shared_found: dict[str, int] = {}
    for pid, _ppid, _age, cmd in procs:
        if "agy" not in cmd.lower():
            continue
        if _extract_cli_args(cmd, ("agy", "agy.exe")) is None:
            argv = _read_proc_argv(pid)
            if not argv or _extract_cli_args(argv, ("agy", "agy.exe")) is None:
                continue
        target_map = shared_found if _classify_pid_cmd(pid, cmd, _classify_agy_cmd) == "shared" else found
        for path in files_of(pid):
            m = AGY_LOCK_RE.search(path)
            if m and TARGET_RE["agy"].fullmatch(m.group(1)):
                if pid_convs_out is not None:
                    pid_convs_out.setdefault(pid, set()).add(m.group(1))
                target_map.setdefault(m.group(1), pid)
    for conv, pid in shared_found.items():
        found.setdefault(conv, pid)
    return found


def process_running(native_id: str, procs=None, files_of=None) -> int | None:
    """PID of a live agy process holding presence/<native_id>.lock, or None."""
    if not TARGET_RE["agy"].fullmatch(native_id or ""):
        return None
    return running_conversations(procs=procs, files_of=files_of).get(native_id)


# ---------- the model of a session (bus ls; DESIGN.md 11.12) ----------

# The conversation database keeps the model only inside protobuf blobs. executor_metadata lists a fixed set of
# internal tiers (e.g. gemini-3.5-flash-lite, gemini-4-hydrogen-tiered-high, gemini-helium-tiered-xhigh) and the
# selected model: the first id with a plain effort suffix (gemini-4-neon-low, gemini-helium-high,
# claude-opus-5-5-high) or orchestrator id. gen_metadata is not used: it also holds the conversation text, which
# can name any model. Not documented: best effort, shown with a "~".
AGY_MODEL_RE = (
    rb"(?:gemini-(?:[0-9.]+-)?(?!tiered\b)[a-z]+-(?:low|medium|high|xhigh)"
    rb"|gemini-pro-orchestrator(?:-neon)?"
    rb"|claude-[a-z]+-[0-9]+(?:-[0-9]+)*-(?:low|medium|high|xhigh))\b"
)


def _agy_cli_dirs() -> list[Path]:
    """Candidate .gemini/antigravity-cli dirs: active HOME first, real user home, then agy-profiles/*."""
    rel = Path(".gemini") / "antigravity-cli"
    dirs = [h / rel for h in dict.fromkeys((Path.home(), oslayer.user_home()))]
    profiles = oslayer.user_home() / ".local" / "share" / "agy-profiles"
    if profiles.is_dir():
        try:
            for p in sorted(profiles.iterdir()):
                if p.is_dir():
                    dirs.append(p / rel)
        except OSError:
            pass
    return list(dict.fromkeys(dirs))


def title_native(bus: Bus, native_id: str) -> str | None:
    """Conversation title from agy's conversation_summaries.db (/rename or auto-summary), read-only."""
    import sqlite3
    if not TARGET_RE["agy"].fullmatch(native_id or ""):
        return None
    for d in _agy_cli_dirs():
        db = d / "conversation_summaries.db"
        if not db.exists():
            continue
        try:
            con = sqlite3.connect(f"{db.as_uri()}?mode=ro", uri=True, timeout=0.5)
            try:
                row = con.execute("SELECT title FROM conversation_summaries WHERE conversation_id = ?",
                                  (native_id,)).fetchone()
            finally:
                con.close()
        except sqlite3.Error:
            continue
        title = (row[0] if row and isinstance(row[0], str) else "").strip()
        if title:
            return title
    return None


def model_native(bus: Bus, native_id: str) -> str | None:
    import re
    import sqlite3
    if not TARGET_RE["agy"].fullmatch(native_id or ""):
        return None
    # Active profile home first (agy-profile stores conversations per profile), then real user home and profiles.
    f = next((d / "conversations" / f"{native_id}.db" for d in _agy_cli_dirs()
              if (d / "conversations" / f"{native_id}.db").exists()), None)
    if f is None:
        return None
    try:
        con = sqlite3.connect(f"{f.as_uri()}?mode=ro", uri=True, timeout=1)
        try:
            row = con.execute("SELECT data FROM executor_metadata ORDER BY idx DESC LIMIT 1").fetchone()
            b = row[0] if row and isinstance(row[0], bytes) else b""
            m = re.search(AGY_MODEL_RE, b)  # the tiers (-tiered-high) do not match
            if m:
                return "~" + m.group().decode()
        finally:
            con.close()
    except sqlite3.Error:
        return None
    return None

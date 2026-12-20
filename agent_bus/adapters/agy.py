"""agy (Antigravity CLI): agy:<conversation-id>, sent with the hidden `agy agentapi send-message`.

It needs a token file that the agy agent writes once per conversation with `bus agy-capture`
(DESIGN.md 3.4, 7.10).
"""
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


def agy_run_state(vals: dict, conv: str, timeout: float = 0.5) -> str | None:
    """Query the local agy language server for a conversation's runState (DESIGN.md 12.1).

    Only loopback addresses are accepted and proxies are bypassed, so the CSRF token never leaves the host.
    Returns RUN_STATE_RUNNING, RUN_STATE_IDLE, RUN_STATE_CANCELLING, or None when unreachable.
    """
    addr = (vals.get("ANTIGRAVITY_LS_ADDRESS") or "").strip()
    token = (vals.get("ANTIGRAVITY_CSRF_TOKEN") or "").strip()
    if not addr or not token or not conv:
        return None
    try:
        u = urllib.parse.urlsplit(f"http://{addr}")
        port = u.port
    except ValueError:
        return None
    if u.scheme != "http" or u.hostname not in LOOPBACK_HOSTS or port is None \
            or u.path or u.query or u.fragment or u.username is not None or u.password is not None:
        return None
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
    except (OSError, ValueError):
        return None
    state = (data.get("state") or {}).get("runState") if isinstance(data, dict) else None
    return state if isinstance(state, str) else None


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


def send_agy(conv: str, text: str, sender: str, root: Path) -> str:
    f = agy_token_file(root, conv)
    if not f.exists():
        raise BusError(f"no token for agy conversation {conv}: the agy agent must run `bus agy-capture` once")
    vals = read_env_file(f)
    if not token_alive(vals):
        raise BusError(f"agy conversation {conv}: its agy process ended")
    # Drop caller ANTIGRAVITY_* vars (conversation/profile/metadata) so another agy session's LS
    # never validates the sender's conversation ID against its own store.
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("ANTIGRAVITY_")}
    env.update({k: v for k, v in vals.items() if k.startswith("ANTIGRAVITY_")})
    r = subprocess.run(oslayer.command("agy", oslayer.which) + ["agentapi", "send-message", "--title",
                                                                f"agent-bus from {sender}", conv, text],
                       capture_output=True, encoding="utf-8", errors="replace", timeout=DELIVERY_TIMEOUT, env=env)
    if r.returncode:
        raise BusError(f"agy agentapi failed ({r.returncode}): {(r.stderr or r.stdout).strip()[:300]}")
    return f"sent to agy conversation {conv}"


def send(bus: Bus, target: str, text: str, sender: str) -> str:
    return send_agy(target, text, sender, bus.root)


NO_TOKEN = "no token"


def liveness(bus: Bus, target: str) -> bool | None:
    f = agy_token_file(bus.root, target)
    try:
        return token_alive(read_env_file(f)) if f.exists() else None
    except OSError:
        return None


# ---------- nodes: the native id is the conversation id (DESIGN.md 11) ----------

def send_native(bus: Bus, native_id: str, text: str, sender: str) -> str:
    return send_agy(native_id, text, sender, bus.root)


def liveness_native(bus: Bus, native_id: str) -> bool | None:
    return liveness(bus, native_id)


def state_native(bus: Bus, native_id: str) -> str | None:
    """idle, busy, or live; "no token" when the conversation never saved one (or was resumed in a new agy
    process: run `bus join` there again); None (gone) when the agy process of its token ended."""
    f = agy_token_file(bus.root, native_id)
    if not f.exists():
        return NO_TOKEN
    try:
        vals = read_env_file(f)
    except OSError:
        return None
    if not token_alive(vals):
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
    """agy:<conversation> of a live token file whose PID is a parent agy process (and whose START matches).

    One agy process can serve several conversations (TUI /new, /conversations, or agy --hub): when more
    than one live token file shares the parent PID, query GetConversation for the single RUN_STATE_RUNNING
    conversation. If zero or several are running, return None so the caller passes `me` (DESIGN.md 12.1).
    """
    if bus is None:
        return None
    pids = {str(p) for p, comm in oslayer.parent_chain() if comm.endswith("agy")}
    hits = []
    for f in sorted((bus.root / "agy").glob("*.env")) if (bus.root / "agy").is_dir() else []:
        try:
            vals = read_env_file(f)
            if vals.get("PID") in pids and token_alive(vals):
                hits.append((f.stem, vals))
        except OSError:
            continue
    if not hits:
        return None
    if len(hits) == 1:
        return f"agy:{hits[0][0]}"
    running = [conv for conv, vals in hits if agy_run_state(vals, conv) == "RUN_STATE_RUNNING"]
    return f"agy:{running[0]}" if len(running) == 1 else None


# ---------- running agy process detection (DESIGN.md 13.3) ----------

AGY_LOCK_RE = None  # compiled lazily below


def running_conversations(procs=None, files_of=None) -> dict[str, int]:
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
    found: dict[str, int] = {}
    for pid, _ppid, _age, cmd in procs:
        parts = cmd.split()
        exe = os.path.basename(parts[0]).lower() if parts else ""
        if exe not in ("agy", "agy.exe"):
            continue
        for path in files_of(pid):
            m = AGY_LOCK_RE.search(path)
            if m and TARGET_RE["agy"].fullmatch(m.group(1)):
                found.setdefault(m.group(1), pid)
    return found


def process_running(native_id: str, procs=None, files_of=None) -> int | None:
    """PID of a live agy process holding presence/<native_id>.lock, or None."""
    if not TARGET_RE["agy"].fullmatch(native_id or ""):
        return None
    return running_conversations(procs=procs, files_of=files_of).get(native_id)


# ---------- the model of a session (bus ls; DESIGN.md 11.12) ----------

# The conversation database keeps the model only inside protobuf blobs. executor_metadata lists a fixed set of
# internal tiers and the selected model: the first id with a plain effort suffix (gemini-4-neon-low).
# gen_metadata is not used: it also holds the conversation text, which can name any model. Not documented:
# best effort, shown with a "~".
AGY_MODEL_RE = rb"gemini-[0-9.]+-[a-z]+-(?:low|medium|high|xhigh)\b"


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

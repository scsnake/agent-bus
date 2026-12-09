"""Send methods, liveness and identity for each agent CLI (DESIGN.md 3.4, 7.1 tests 1-4).

Addresses:
  claude:<session-name>   Claude Code inbox socket (documented socket + auth line; registry and
                          message format are internal, from agent-intercom docs/live-push.md)
  codex:<thread-id|name>  codex queue --thread ... --message ...
  agy:<conversation-id>   agy agentapi send-message (hidden subcommand; needs a token file that the
                          agy agent writes with `bus agy-capture`)
"""
import glob
import hashlib
import json
import os
import re
import shutil
import sqlite3
import subprocess
from pathlib import Path

from . import oslayer
from .oslayer import parent_chain, pid_alive, proc_start  # module names: the tests replace them here
from .store import DELIVERY_TIMEOUT, MAX_MESSAGE_CHARS, Bus, BusError

HOME = Path.home()
EXTRA_PATH = oslayer.extra_path()
KINDS = ("claude", "codex", "agy")


def claude_sessions_dir() -> Path:
    return Path(os.environ.get("CLAUDE_CONFIG_DIR") or HOME / ".claude") / "sessions"


def which(name: str) -> str:
    return shutil.which(name) or shutil.which(name, path=os.pathsep.join(EXTRA_PATH)) or name


def check_platform() -> None:
    """Exit at once on an unsupported system, and read and write UTF-8 on stdin and stdout.
    Called first by every entry point."""
    why = oslayer.supported()
    if why:
        raise SystemExit(why)
    utf8_stdio()


def utf8_stdio() -> None:
    """MCP, hooks and JSON output are UTF-8 with "\n" line ends. Windows Python uses the ANSI code page
    (for example cp950) for pipes, and "\r\n" for text output."""
    import sys
    for stream in (sys.stdin, sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace", newline="\n" if stream is not sys.stdin else None)
        except (AttributeError, ValueError, OSError):  # not a text stream (tests), or already read from
            pass


def entry_alive(e: dict) -> bool:
    """A Claude registry entry whose process still runs. A stale entry for a reused PID has another start time."""
    if not pid_alive(e.get("pid")):
        return False
    want, now = e.get("procStart"), proc_start(e.get("pid"))
    if want is None or now is None:
        return True
    return " ".join(str(want).split()) == " ".join(now.split())  # same text; macOS pads the day with a space


# Targets go into file names (agy token files) and command arguments, so they are checked before
# anything is stored. No path parts, no control characters, no leading '-' (an option) or '.'.
TARGET_RE = {
    "claude": re.compile(r"\w[\w .@+-]{0,127}"),  # \w: Unicode letters too (session names in any language)
    "codex": re.compile(r"\w[\w .@+-]{0,127}"),
    "agy": re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}"),
}


DEVICE_SEP = "/"  # reserved: <device>/<kind>:<target> for cross-device delivery (DESIGN.md 9, 10.6)


def split_address(address: str) -> tuple[str, str]:
    head = (address or "").partition(":")[0]
    if DEVICE_SEP in head:
        raise BusError(f"bad address {address!r}: addresses with a device part are reserved for cross-device "
                       f"delivery, which this version does not have")
    kind, _, target = (address or "").partition(":")
    if kind not in KINDS or not TARGET_RE[kind].fullmatch(target or ""):
        raise BusError(f"bad address {address!r}: use claude:<name>, codex:<thread> or agy:<conversation>"
                       f" (letters, digits and _ . @ + - space; agy: ASCII letters, digits, _ and -)")
    return kind, target


# ---------- Claude ----------

def claude_entry(name: str) -> dict | None:
    hits = []
    for path in glob.glob(str(claude_sessions_dir() / "*.json")):
        try:
            with open(path, encoding="utf-8") as f:  # with: Windows cannot replace a file that is open
                e = json.load(f)
        except (OSError, ValueError):
            continue
        if not isinstance(e, dict):
            continue
        if e.get("name") == name and entry_alive(e) and e.get("messagingSocketPath"):
            hits.append(e)
    if len(hits) > 1:
        raise BusError(f"{len(hits)} live Claude sessions are named {name!r}: rename one")
    return hits[0] if hits else None


def claude_key_file(pid, sock: str) -> Path:
    """<pid>.<sha256 of the endpoint>.key. Windows paths are case-insensitive: there, Claude Code hashes
    the lowercase pipe path (checked with 2.1.337). The exact path is tried first."""
    names = [f"{pid}.{hashlib.sha256(p.encode('utf-8')).hexdigest()}.key" for p in dict.fromkeys((sock, sock.lower()))]
    for n in names:
        if (claude_sessions_dir() / n).exists():
            return claude_sessions_dir() / n
    return claude_sessions_dir() / names[0]  # the error names the exact-path file


def send_claude(name: str, text: str, sender: str) -> str:
    e = claude_entry(name)
    if e is None:
        raise BusError(f"no live Claude session named {name!r}")
    sock = e["messagingSocketPath"]
    key = claude_key_file(e["pid"], sock)
    with open(key, encoding="utf-8") as f:
        token = json.load(f)["peerToken"]
    lines = [{"type": "auth", "token": token},
             {"type": "user", "message": {"role": "user", "content": text}, "from": f"agent-bus:{sender}"}]
    # A Unix socket on macOS and Linux, a named pipe on Windows (DESIGN.md 10.2 W4).
    oslayer.post_local(sock, "".join(json.dumps(x) + "\n" for x in lines).encode("utf-8"), timeout=10)
    return f"posted to Claude session {name}"


# ---------- Codex ----------

def send_codex(thread: str, text: str, sender: str) -> str:
    r = subprocess.run(oslayer.command("codex", which) + ["queue", "--thread", thread, "--message", text],
                       capture_output=True, encoding="utf-8", errors="replace", timeout=DELIVERY_TIMEOUT)
    if r.returncode:
        raise BusError(f"codex queue failed ({r.returncode}): {(r.stderr or r.stdout).strip()[:300]}")
    return r.stdout.strip() or f"queued for Codex thread {thread}"


# ---------- agy ----------

def agy_token_file(root: Path, conv: str) -> Path:
    if not TARGET_RE["agy"].fullmatch(conv or ""):
        raise BusError(f"bad agy conversation id {conv!r}")
    return Path(root) / "agy" / f"{conv}.env"


def token_alive(vals: dict) -> bool:
    """The agy process of a token file still runs. START, when the file has it, rules out a reused PID
    (Windows reuses PIDs soon; DESIGN.md 10.2 W1)."""
    if not pid_alive(vals.get("PID")):
        return False
    want, now = vals.get("START"), proc_start(vals.get("PID"))
    return not want or now is None or want == now


def read_env_file(path: Path) -> dict:
    out = {}
    for line in Path(path).read_text(encoding="utf-8").splitlines():
        k, _, v = line.partition("=")
        out[k] = v
    return out


AGY_VARS = ("ANTIGRAVITY_LS_ADDRESS", "ANTIGRAVITY_CSRF_TOKEN", "ANTIGRAVITY_CONVERSATION_ID")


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
    chain = parent_chain() if chain is None else chain
    agy_pid = next((pid for pid, comm in chain if comm.endswith("agy")), None)
    if agy_pid is None:
        raise BusError("no agy parent process found: run `bus agy-capture` from the agy agent's shell tool")
    Path(root).mkdir(parents=True, exist_ok=True)
    oslayer.private_dir(root, top=True)  # before the agy folder is made in it
    f.parent.mkdir(exist_ok=True)
    oslayer.private_dir(f.parent)
    tmp = f.parent / f".{conv}.env.tmp{os.getpid()}"
    start = proc_start(agy_pid)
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
    env = dict(os.environ, **{k: v for k, v in vals.items() if k.startswith("ANTIGRAVITY_")})
    r = subprocess.run(oslayer.command("agy", which) + ["agentapi", "send-message", "--title",
                                                         f"agent-bus from {sender}", conv, text],
                       capture_output=True, encoding="utf-8", errors="replace", timeout=DELIVERY_TIMEOUT, env=env)
    if r.returncode:
        raise BusError(f"agy agentapi failed ({r.returncode}): {(r.stderr or r.stdout).strip()[:300]}")
    return f"sent to agy conversation {conv}"


# ---------- common ----------

def pointer_text(sender: str, recipient: str, msg_id: str, task_id=None) -> str:
    """The wake text when argv_text is "pointer": ids and addresses only, never the message text."""
    # "do what it asks" matters: with only "read it, then ack it", a small model (gpt-6-luna, low) acked a task
    # message and stopped (live test, DESIGN.md 7.11).
    return (f"{header(sender, task_id)} Message {msg_id} waits for you on agent-bus. Call bus_inbox to read it, "
            f"then do what it asks (a new task: follow its steps to the end) and bus_ack it. Your address is "
            f"{recipient}: pass it as `me` if a tool shows you as unknown.")


def deliver_raw(bus: Bus, recipient: str, text: str, sender: str, msg_id: str | None = None, task_id=None) -> str:
    """The one place where a message leaves the bus. Every address is local today. A cross-device relay
    (DESIGN.md 9) plugs in here for addresses with a device part; the board and the other callers stay the same."""
    kind, target = split_address(recipient)
    if kind == "claude":
        return send_claude(target, text, sender)
    if bus.settings.argv_text == "pointer":  # codex and agy: the text would be in process arguments
        if msg_id is None:
            raise BusError("pointer mode needs the message id")
        text = pointer_text(sender, recipient, msg_id, task_id)
    if kind == "codex":
        return send_codex(target, text, sender)
    return send_agy(target, text, sender, bus.root)


def liveness(bus: Bus, address: str) -> bool | None:
    """True or False when known; None when this CLI gives no way to tell (Codex)."""
    try:
        kind, target = split_address(address)
    except BusError:
        return None
    if kind == "claude":
        return claude_entry(target) is not None
    if kind == "agy":
        f = agy_token_file(bus.root, target)
        try:
            return token_alive(read_env_file(f)) if f.exists() else None
        except OSError:
            return None
    return None


def header(sender: str, task_id=None) -> str:
    return f"[bus from {sender}, task {task_id}]" if task_id is not None else f"[bus from {sender}]"


CUT_MARK = " [... cut]"


def queue_message(bus: Bus, sender: str, recipient: str, text: str, task_id=None, cut: bool = False) -> dict:
    """Record a message (state 'queued'), with no delivery yet. Can run inside bus.tx().

    cut=True: shorten the text to fit the message limit. Used for notices that the bus makes after a
    change (a long note must not make the notice fail after the task already changed).

    The limit (MAX_MESSAGE_CHARS) is on the text. The `[bus from ...]` header comes on top of it, so a
    text of exactly the limit is accepted (README: bus_send takes up to 4096 characters).
    """
    split_address(recipient)
    head = f"{header(sender, task_id)} "
    if len(text) > MAX_MESSAGE_CHARS:
        if not cut:
            raise BusError(f"message too long ({len(text)} > {MAX_MESSAGE_CHARS} chars): put it in a task report")
        text = text[:MAX_MESSAGE_CHARS - len(CUT_MARK)] + CUT_MARK
    return bus.add_message(sender, recipient, head + text, task_id, limit=MAX_MESSAGE_CHARS + len(head))


def attempt(bus: Bus, m: dict, deliver=None) -> dict:
    """One delivery attempt of a queued message. Claims the attempt first (Bus.claim_attempt), so a copy
    that is out of date (acked, delivered, or tried by another process since it was read) is not sent.
    A failed attempt leaves the message 'queued' with the error: the sweep tries it again, then bounces it.
    `deliver(recipient, body, sender)` can be replaced in tests.
    """
    if not bus.claim_attempt(m):
        return bus.message(m["id"])
    fn = deliver or (lambda r, b, s: deliver_raw(bus, r, b, s, msg_id=m["id"], task_id=m["task_id"]))
    retry = m["attempts"] > 0
    try:
        fn(m["recipient"], m["body"], m["sender"])
    except Exception as e:  # a send error: report it, never crash the caller
        try:
            bus.mark_failed_attempt(m["id"], str(e))
        except sqlite3.Error:  # the attempt is counted already; the sweep retries it
            pass
        bus.log("deliver", id=m["id"], to=m["recipient"], ok=False, retry=retry, error=str(e)[:300])
        return bus.message(m["id"])
    # Sent. A database error now is not a send error: never record it as a failed attempt.
    for _ in range(3):
        try:
            bus.mark_delivered(m["id"])
            bus.log("deliver", id=m["id"], to=m["recipient"], ok=True, retry=retry)
            break
        except sqlite3.OperationalError as e:  # the lock wait ran out
            err = e
    else:
        bus.log("delivered_not_saved", id=m["id"], to=m["recipient"], error=str(err)[:200])
    return bus.message(m["id"])


def send(bus: Bus, sender: str, recipient: str, text: str, task_id=None, deliver=None, cut: bool = False) -> dict:
    """Record a message, try to deliver it once, and return the message row."""
    return attempt(bus, queue_message(bus, sender, recipient, text, task_id, cut), deliver)


def redeliver(bus: Bus, m: dict, deliver=None) -> dict:
    """Try a queued message again (called by the sweep with the row it read). Same body, same id."""
    return attempt(bus, m, deliver)


# ---------- identity (G10) ----------

def claude_session_name(pid) -> str | None:
    """The current name of the live Claude session with this PID, or None. Read again on each call:
    a session can be renamed (/rename) after its MCP server started."""
    f = claude_sessions_dir() / f"{pid}.json"
    if not f.exists():
        return None
    try:
        with open(f, encoding="utf-8") as fh:
            e = json.load(fh)
        return e.get("name") if isinstance(e, dict) and entry_alive(e) else None
    except (OSError, ValueError):
        return None


def claude_session_pid() -> int | None:
    """The PID of the Claude session that this process runs under, or None."""
    return next((pid for pid, _ in parent_chain() if claude_session_name(pid)), None)


def detect_identity(agent: str, bus: Bus | None = None) -> str | None:
    """The calling session's address, or None when it cannot be known.

    Claude: the registry entry of a parent claude process. agy: a token file whose PID is a parent agy
    process and whose START (when the file has it) is that process's start time, so a file left by an
    old agy whose PID came back does not name the new one (Windows reuses PIDs soon; DESIGN.md 10.2 W13).
    Codex: None, because MCP servers run under the shared app-server (DESIGN.md 7.1 test 4).
    """
    if agent == "claude":
        pid = claude_session_pid()
        name = claude_session_name(pid) if pid else None  # read again: the file can go between the two reads
        return f"claude:{name}" if name else None
    chain = parent_chain()
    if agent == "agy" and bus is not None:
        pids = {str(p) for p, comm in chain if comm.endswith("agy")}
        for f in (bus.root / "agy").glob("*.env") if (bus.root / "agy").is_dir() else []:
            try:
                vals = read_env_file(f)
                if vals.get("PID") in pids and token_alive(vals):
                    return f"agy:{f.stem}"
            except OSError:
                continue
    return None

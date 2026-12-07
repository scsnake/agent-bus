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
import socket
import sqlite3
import subprocess
from pathlib import Path

from .store import DELIVERY_TIMEOUT, MAX_MESSAGE_CHARS, Bus, BusError

HOME = Path.home()
EXTRA_PATH = ["/opt/homebrew/bin", "/usr/local/bin", str(HOME / ".local" / "bin")]
KINDS = ("claude", "codex", "agy")


def claude_sessions_dir() -> Path:
    return Path(os.environ.get("CLAUDE_CONFIG_DIR") or HOME / ".claude") / "sessions"


def which(name: str) -> str:
    return shutil.which(name) or shutil.which(name, path=os.pathsep.join(EXTRA_PATH)) or name


# Windows is not supported yet. There, os.kill(pid, 0) is not a liveness probe: signal 0 is CTRL_C_EVENT,
# which interrupts the target's whole console process group. Stop before any code can reach it.
IS_WINDOWS = os.name == "nt"
UNSUPPORTED = "agent-bus 0.1 runs on macOS and Linux only; Windows is not supported yet"


def check_platform() -> None:
    """Exit at once on an unsupported system. Called first by every entry point."""
    if IS_WINDOWS:
        raise SystemExit(UNSUPPORTED)


def pid_alive(pid) -> bool:
    if IS_WINDOWS:
        raise BusError(UNSUPPORTED)
    try:
        os.kill(int(pid), 0)
        return True
    except (OSError, ValueError, TypeError):
        return False


def proc_start(pid) -> str | None:
    """The process start time as Claude Code writes it in procStart, or None when it cannot be read.

    Linux: field 22 of /proc/<pid>/stat (clock ticks after boot). Other systems: None (no check).
    """
    try:
        stat = Path(f"/proc/{int(pid)}/stat").read_text()
        return stat[stat.rindex(")") + 2:].split()[19]  # comm can hold spaces and ')': split after the last ')'
    except (OSError, ValueError, TypeError, IndexError):
        return None


def entry_alive(e: dict) -> bool:
    """A Claude registry entry whose process still runs. A stale entry for a reused PID has another start time."""
    if not pid_alive(e.get("pid")):
        return False
    want, now = e.get("procStart"), proc_start(e.get("pid"))
    return want is None or now is None or str(want) == now


# Targets go into file names (agy token files) and command arguments, so they are checked before
# anything is stored. No path parts, no control characters, no leading '-' (an option) or '.'.
TARGET_RE = {
    "claude": re.compile(r"\w[\w .@+-]{0,127}"),  # \w: Unicode letters too (session names in any language)
    "codex": re.compile(r"\w[\w .@+-]{0,127}"),
    "agy": re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}"),
}


def split_address(address: str) -> tuple[str, str]:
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
            e = json.load(open(path))
        except (OSError, ValueError):
            continue
        if e.get("name") == name and entry_alive(e) and e.get("messagingSocketPath"):
            hits.append(e)
    if len(hits) > 1:
        raise BusError(f"{len(hits)} live Claude sessions are named {name!r}: rename one")
    return hits[0] if hits else None


def send_claude(name: str, text: str, sender: str) -> str:
    e = claude_entry(name)
    if e is None:
        raise BusError(f"no live Claude session named {name!r}")
    sock = e["messagingSocketPath"]
    key = claude_sessions_dir() / f"{e['pid']}.{hashlib.sha256(sock.encode()).hexdigest()}.key"
    token = json.load(open(key))["peerToken"]
    lines = [{"type": "auth", "token": token},
             {"type": "user", "message": {"role": "user", "content": text}, "from": f"agent-bus:{sender}"}]
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
        s.settimeout(10)
        s.connect(sock)
        s.sendall("".join(json.dumps(x) + "\n" for x in lines).encode())
    return f"posted to Claude session {name}"


# ---------- Codex ----------

def send_codex(thread: str, text: str, sender: str) -> str:
    r = subprocess.run([which("codex"), "queue", "--thread", thread, "--message", text],
                       capture_output=True, text=True, timeout=DELIVERY_TIMEOUT)
    if r.returncode:
        raise BusError(f"codex queue failed ({r.returncode}): {(r.stderr or r.stdout).strip()[:300]}")
    return r.stdout.strip() or f"queued for Codex thread {thread}"


# ---------- agy ----------

def agy_token_file(root: Path, conv: str) -> Path:
    if not TARGET_RE["agy"].fullmatch(conv or ""):
        raise BusError(f"bad agy conversation id {conv!r}")
    return Path(root) / "agy" / f"{conv}.env"


def read_env_file(path: Path) -> dict:
    out = {}
    for line in Path(path).read_text().splitlines():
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
    f.parent.mkdir(parents=True, exist_ok=True)
    os.chmod(root, 0o700)
    os.chmod(f.parent, 0o700)
    tmp = f.parent / f".{conv}.env.tmp{os.getpid()}"
    text = "".join(f"{k}={env[k]}\n" for k in AGY_VARS[:2]) + f"PID={agy_pid}\n"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.fchmod(fd, 0o600)  # before the token goes in: a default ACL on a parent folder replaces the mode
        os.write(fd, text.encode())
    finally:
        os.close(fd)
    os.replace(tmp, f)
    return {"conversation": conv, "address": f"agy:{conv}", "pid": agy_pid, "file": str(f)}


def send_agy(conv: str, text: str, sender: str, root: Path) -> str:
    f = agy_token_file(root, conv)
    if not f.exists():
        raise BusError(f"no token for agy conversation {conv}: the agy agent must run `bus agy-capture` once")
    vals = read_env_file(f)
    if not pid_alive(vals.get("PID")):
        raise BusError(f"agy conversation {conv}: its agy process ended")
    env = dict(os.environ, **{k: v for k, v in vals.items() if k.startswith("ANTIGRAVITY_")})
    r = subprocess.run([which("agy"), "agentapi", "send-message", "--title", f"agent-bus from {sender}", conv, text],
                       capture_output=True, text=True, timeout=DELIVERY_TIMEOUT, env=env)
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
            return pid_alive(read_env_file(f).get("PID")) if f.exists() else None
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
    """
    split_address(recipient)
    head = f"{header(sender, task_id)} "
    if cut and len(head) + len(text) > MAX_MESSAGE_CHARS:
        text = text[:MAX_MESSAGE_CHARS - len(head) - len(CUT_MARK)] + CUT_MARK
    return bus.add_message(sender, recipient, head + text, task_id)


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

def parent_chain(start_pid: int | None = None, limit: int = 20) -> list[tuple[int, str]]:
    pid, out = start_pid or os.getppid(), []
    while pid and pid > 1 and len(out) < limit:
        r = subprocess.run(["ps", "-o", "ppid=,comm=", "-p", str(pid)], capture_output=True, text=True)
        line = r.stdout.strip()
        if not line:
            break
        ppid, comm = line.split(None, 1)
        out.append((pid, os.path.basename(comm)))
        pid = int(ppid)
    return out


def detect_identity(agent: str, bus: Bus | None = None) -> str | None:
    """The calling session's address, or None when it cannot be known.

    Claude: the registry entry of a parent claude process. agy: a token file whose PID is a parent agy
    process. Codex: None, because MCP servers run under the shared app-server (DESIGN.md 7.1 test 4).
    """
    chain = parent_chain()
    if agent == "claude":
        for pid, _ in chain:
            f = claude_sessions_dir() / f"{pid}.json"
            if f.exists():
                try:
                    e = json.load(open(f))
                    name = e.get("name") if entry_alive(e) else None
                except (OSError, ValueError):
                    name = None
                if name:
                    return f"claude:{name}"
    if agent == "agy" and bus is not None:
        pids = {str(p) for p, comm in chain if comm.endswith("agy")}
        for f in (bus.root / "agy").glob("*.env") if (bus.root / "agy").is_dir() else []:
            try:
                if read_env_file(f).get("PID") in pids:
                    return f"agy:{f.stem}"
            except OSError:
                continue
    return None

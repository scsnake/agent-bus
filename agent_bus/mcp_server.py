"""stdio MCP server for agent-bus. Extends POC 0's poc0/bus_mcp.py with the task board.

Run by each CLI as: agent-bus-mcp --agent claude|codex|agy   (or python -m agent_bus.mcp_server ...)
Standard library only. Newline-delimited JSON-RPC 2.0 on stdin/stdout.

Identity (G10): detected from the parent processes (Claude, agy). When it cannot be detected (Codex),
a tool call may pass `me`; it is used only then, and the log marks it as self-declared.
"""
import argparse
import ctypes
import hashlib
import json
import os
import sqlite3
import stat
import subprocess
import sys
import threading
from pathlib import Path

try:
    import fcntl
except ImportError:
    fcntl = None  # Windows

from . import files, ops, oslayer, refresh
from .address import NODE_PREFIX, TARGET_RE, is_node, split_address
from .adapters import agy, claude
from .delivery import detect_identity
from .oslayer import check_platform
from .store import Bus, BusError
from .sweep import maybe_sweep

ME = {"me": {"type": "string"}}
FILES = {"files": {"type": "array", "items": {"type": "string"}}}  # INSTRUCTIONS says what it takes
TASK_ID = {"task_id": {"type": ["integer", "string"]}}
CLAUDE_OMIT_TOOLS = frozenset(("bus_join", "bus_leave", "bus_node"))
# Strictly read-only tools (zero DB writes or acks under any arguments) for agy 1.6.0+ auto-mode approval.
# bus_inbox (ack=true), task_get (acks creator reports), and task_list (mine=true acks reports) mutate state.
READ_ONLY_TOOLS = frozenset(("bus_whoami", "bus_list"))

INSTRUCTIONS = (
    "agent-bus local task board:\n"
    "- New task wake: call task_claim(task_id) (returns title+body and acks wake), do work, then "
    "task_update(task_id, state='done'|'blocked'|'failed'|'running', note, report?).\n"
    "- Report wake: call task_get(task_id) (returns state, note, inline report up to 4 KB, report_path; omits body when report exists; acks notices).\n"
    "- Plain message wake: call bus_inbox(ack=true) to read and ack in one call; reply with bus_send(to, text, task_id?, wake?). Pass wake=false for passive FYIs.\n"
    "- Orchestrator: call task_create(to, title, body, after?), then end your turn immediately; reports wake you.\n"
    "- Files: pass files=[paths in your project] to send; file_get(id) gives the local path of one sent to you.\n"
    "- Locks: file_reserve(patterns, task_id?) before parallel edits; file_release when done.\n"
    "- Pass me='@your-node' only when identity is unknown (Codex or multi-conversation agy)."
)

_TOOL_SPECS = [
    ("bus_whoami", "Show this session's bus address and node.", None, ()),
    ("bus_send", "Send message (<=4 KB) to @name or address (wake=false: passive).",
     {"to": {"type": "string"}, "text": {"type": "string"}, **TASK_ID, "wake": {"type": "boolean"},
      "urgent": {"type": "boolean"}, **FILES},
     ("to", "text")),
    ("file_get", "Local path of a received file by id.", {"id": {"type": "string"}}, ("id",)),
    ("file_reserve", "Reserve advisory file globs (TTL).",
     {"patterns": {"type": "array", "items": {"type": "string"}}, "repo_root": {"type": "string"},
      **TASK_ID, "exclusive": {"type": "boolean"}, "ttl_sec": {"type": "number"}, "strict": {"type": "boolean"}},
     ("patterns",)),
    ("file_release", "Release advisory file locks.",
     {"patterns": {"type": "array", "items": {"type": "string"}}, "repo_root": {"type": "string"},
      **TASK_ID, "lock_id": {"type": "integer"}, "all": {"type": "boolean"}, "force": {"type": "boolean"}},
     ()),
    ("bus_inbox", "List unread messages (ack=true reads+acks).", {"ack": {"type": "boolean"}}, ()),
    ("bus_ack", "Mark one message read.", {"message_id": {"type": "string"}}, ("message_id",)),
    ("task_create", "Create task and wake worker (after: dep task ids).",
     {"to": {"type": "string"}, "title": {"type": "string"}, "body": {"type": "string"},
      "after": {"type": "array", "items": {"type": ["integer", "string"]}}, **FILES}, ("to", "title")),
    ("task_get", "Read task + report (<=4 KB) and ack reports.",
     {**TASK_ID, "include_body": {"type": "boolean"}}, ("task_id",)),
    ("task_list", "List tasks (include_body for bodies; mine=true acks).",
     {"state": {"type": "string"}, "mine": {"type": "boolean"}, "include_body": {"type": "boolean"}}, ()),
    ("task_claim", "Claim queued task, return body, and ack wake.", TASK_ID, ("task_id",)),
    ("task_update", "Update task: state=running|blocked|done|failed, note, report.",
     {**TASK_ID, "state": {"type": "string"}, "note": {"type": "string"}, "report": {"type": "string"},
      "urgent": {"type": "boolean"}, **FILES},
     ("task_id", "state")),
    ("task_cancel", "Cancel task you created and notify worker.", {**TASK_ID, "note": {"type": "string"}},
     ("task_id",)),
    ("bus_list", "List or search nodes and sessions.",
     {"query": {"type": "string"}, "device": {"type": "string"}, "kind": {"type": "string"},
      "include_unjoined": {"type": "boolean"}}, ()),
    ("bus_join", "Join as @name (role: worker|orchestrator, lead: @name|dev/@name|none).",
     {"name": {"type": "string"}, "role": {"type": "string", "enum": ["worker", "orchestrator"]},
      "lead": {"type": "string"}, "label": {"type": "string"}, "expose": {"type": "string"},
      "take_over": {"type": "boolean"}}, ()),
    ("bus_leave", "Leave bus (open tasks need reassign, cancel or force).",
     {"reassign": {"type": "string"}, "cancel": {"type": "boolean"}, "force": {"type": "boolean"}}, ()),
    ("bus_node", "Manage node: action=show|rename|move|team|expose|end|rm.",
     {"action": {"type": "string", "enum": ["show", "rename", "move", "team", "expose", "end", "rm"]},
      "name": {"type": "string"},
      "value": {"type": "string"}, "reassign": {"type": "string"}, "cancel": {"type": "boolean"},
      "force": {"type": "boolean"}}, ("action",)),
]


def tool(name, description, props=None, required=(), include_me: bool = True):
    p = {**(props or {}), **(ME if include_me else {})}
    spec = {"name": name, "description": description,
            "inputSchema": {"type": "object", "properties": p, "required": list(required)}}
    if name in READ_ONLY_TOOLS:
        spec["annotations"] = {"readOnlyHint": True, "destructiveHint": False}
    return spec


def tools_for(agent: str) -> list[dict]:
    """Per-agent MCP tool list (DESIGN.md 12.4): Claude omits `me` and shell-fallback node tools."""
    is_claude = agent == "claude"
    return [tool(n, d, p, r, include_me=not is_claude) for n, d, p, r in _TOOL_SPECS
            if not (is_claude and n in CLAUDE_OMIT_TOOLS)]


TOOLS = tools_for("unknown")



class MissingArgument(KeyError):
    """A tool argument the call did not give (not any other KeyError in the code)."""


class Args(dict):
    def __missing__(self, key):
        raise MissingArgument(key)

def _pid_exe(pid: int) -> str | None:
    """Kernel-verified executable realpath for `pid`, or None when unavailable."""
    try:
        pid_i = int(pid)
    except (TypeError, ValueError):
        return None
    if pid_i <= 0:
        return None
    if sys.platform == "darwin":
        try:
            lib = ctypes.CDLL("/usr/lib/libSystem.B.dylib")
            buf = ctypes.create_string_buffer(4096)
            n = lib.proc_pidpath(pid_i, buf, len(buf))
            if n > 0:
                return os.path.realpath(buf.value.decode("utf-8", "surrogateescape"))
        except OSError:
            return None
        return None
    if sys.platform.startswith("linux"):
        try:
            return os.path.realpath(os.readlink(f"/proc/{pid_i}/exe"))
        except OSError:
            return None
    return None


def _pid_ppid(pid: int) -> int | None:
    """Trusted OS parent PID lookup for `pid` (never runs `ps` from caller PATH)."""
    try:
        pid_i = int(pid)
    except (TypeError, ValueError):
        return None
    if pid_i <= 1:
        return None
    if sys.platform == "darwin":
        try:
            r = subprocess.run(["/bin/ps", "-o", "ppid=", "-p", str(pid_i)],
                               capture_output=True, text=True, timeout=2)
            if r.returncode == 0:
                val = int(r.stdout.strip())
                return val if val > 0 else None
        except (OSError, ValueError, subprocess.SubprocessError):
            return None
        return None
    if sys.platform.startswith("linux"):
        try:
            stat_txt = Path(f"/proc/{pid_i}/stat").read_text(encoding="utf-8", errors="replace")
            after_comm = stat_txt.rsplit(")", 1)[1].split()
            val = int(after_comm[1])
            return val if val > 0 else None
        except (OSError, ValueError, IndexError):
            return None
    return None


def _passwd_home() -> Path | None:
    """OS passwd-db home directory for the current UID, immune to HOME / AGY_PROFILE_REAL_HOME."""
    try:
        import pwd
        return Path(pwd.getpwuid(os.getuid()).pw_dir)
    except (ImportError, KeyError, OSError):
        return None


def _safe_user_dir(p: Path, allow_root: bool = True) -> bool:
    """True when `p` is an existing directory not world-writable (nor pointing to a world-writable/foreign dir)."""
    try:
        st_l = os.lstat(p)
        st_r = os.stat(p)
    except OSError:
        return False
    if not stat.S_ISDIR(st_r.st_mode):
        return False
    if (st_l.st_mode & stat.S_IWOTH) or (st_r.st_mode & stat.S_IWOTH):
        return False
    if hasattr(os, "getuid"):
        uid = os.getuid()
        allowed = (uid, 0) if allow_root else (uid,)
        if st_l.st_uid not in allowed or st_r.st_uid not in allowed:
            return False
    return True


def _fixed_bin_dirs() -> list[Path]:
    dirs = [Path("/opt/homebrew/bin"), Path("/usr/local/bin"), Path("/usr/bin")]
    home = _passwd_home()
    if home is not None:
        dirs += [
            home / ".local/bin",
            home / ".gemini/bin",
            home / ".claude/local",
            home / ".npm-global/bin",
            home / ".volta/bin",
            home / ".bun/bin",
            home / ".cargo/bin",
        ]
        if _safe_user_dir(home):
            for pat in (
                ".nvm/versions/node/*/bin",
                ".local/share/fnm/node-versions/*/installation/bin",
                ".local/share/mise/installs/*/*/bin",
                ".asdf/installs/*/*/bin",
            ):
                try:
                    for cand_dir in sorted(home.glob(pat)):
                        if _safe_user_dir(cand_dir):
                            dirs.append(cand_dir)
                except OSError:
                    continue
    return list(dict.fromkeys(dirs))


def _add_if_exec(out: set[str], cand: Path, check_parent_mode: bool = False) -> None:
    try:
        if not (cand.is_file() and os.access(cand, os.X_OK)):
            return
        real = Path(os.path.realpath(cand))
        if check_parent_mode and (os.stat(real.parent).st_mode & stat.S_IWOTH):
            return
        out.add(str(real))
    except OSError:
        pass


def _add_codex_launcher_and_vendors(out: set[str], cand: Path, check_parent_mode: bool = False) -> None:
    try:
        if not (cand.is_file() and os.access(cand, os.X_OK)):
            return
        real = Path(os.path.realpath(cand))
        if check_parent_mode and (os.stat(real.parent).st_mode & stat.S_IWOTH):
            return
        out.add(str(real))
        # npm installs @openai/codex as a JS launcher (bin/codex.js) that spawns the native
        # vendor binary under vendor/, sibling @openai/codex-*/, or nested node_modules/@openai/codex-*/.
        if real.suffix == ".js" or real.parent.name == "bin":
            pkg_root = real.parent.parent
            for pat in ("vendor/*/codex/codex", "node_modules/@openai/codex-*/vendor/*/codex/codex"):
                for vendor_bin in pkg_root.glob(pat):
                    _add_if_exec(out, vendor_bin, check_parent_mode=check_parent_mode)
            if pkg_root.parent.name == "@openai":
                for sib_bin in pkg_root.parent.glob("codex-*/vendor/*/codex/codex"):
                    _add_if_exec(out, sib_bin, check_parent_mode=check_parent_mode)
    except OSError:
        pass


def _trusted_exe_realpaths(names: tuple[str, ...], bin_dirs: list[Path] | None = None) -> set[str]:
    """Resolved paths of installed host binaries from fixed locations (never caller PATH or HOME env)."""
    strict_modes = bin_dirs is None
    dirs = _fixed_bin_dirs() if bin_dirs is None else bin_dirs
    out: set[str] = set()
    for d in dirs:
        if strict_modes and not _safe_user_dir(d):
            continue
        for name in names:
            cand = d / name
            if name == "codex":
                _add_codex_launcher_and_vendors(out, cand, check_parent_mode=strict_modes)
            else:
                _add_if_exec(out, cand, check_parent_mode=strict_modes)
    if bin_dirs is None:
        home = _passwd_home()
        if "claude" in names and home is not None:
            # Accept older versioned Claude binaries still running after auto-update.
            vdir = home / ".local/share/claude/versions"
            if vdir.is_dir() and not vdir.is_symlink() and _safe_user_dir(vdir):
                try:
                    for entry in vdir.iterdir():
                        _add_if_exec(out, entry, check_parent_mode=True)
                    for bun in vdir.glob("bundles/*/claude.app/Contents/MacOS/claude"):
                        _add_if_exec(out, bun, check_parent_mode=True)
                except OSError:
                    pass
        if "agy" in names:
            # Accept Antigravity desktop language_server and self-updated rotated agy.<ts>.old binaries.
            _add_if_exec(out, Path("/Applications/Antigravity.app/Contents/Resources/bin/language_server"))
            if home is not None:
                _add_if_exec(out, home / "Applications/Antigravity.app/Contents/Resources/bin/language_server")
                for bdir in (home / ".local/bin", home / ".gemini/bin"):
                    if bdir.is_dir() and not bdir.is_symlink() and _safe_user_dir(bdir):
                        try:
                            for old_bin in bdir.glob("agy.*.old"):
                                mid = old_bin.name[4:-4]
                                if mid.isdigit():
                                    _add_if_exec(out, old_bin, check_parent_mode=True)
                        except OSError:
                            pass
        if "codex" in names:
            for brew_root in (Path("/opt/homebrew"), Path("/usr/local")):
                for pat in ("Caskroom/codex/*/bin/codex", "Caskroom/codex/*/codex", "Cellar/codex/*/bin/codex"):
                    try:
                        for cbin in brew_root.glob(pat):
                            _add_codex_launcher_and_vendors(out, cbin, check_parent_mode=True)
                    except OSError:
                        pass
            if home is not None:
                # Accept Codex app-server-daemon managed releases.
                pdir = home / ".codex/packages/app-server-daemon"
                if pdir.is_dir() and not pdir.is_symlink() and _safe_user_dir(pdir):
                    try:
                        _add_if_exec(out, pdir / "current/codex", check_parent_mode=True)
                        for rel_bin in pdir.glob("releases/*/codex"):
                            _add_if_exec(out, rel_bin, check_parent_mode=True)
                        for rel_bin in pdir.glob("releases/*/bin/codex"):
                            _add_if_exec(out, rel_bin, check_parent_mode=True)
                    except OSError:
                        pass
    return out


def _direct_host_pid(trusted_hosts: set[str], ppid: int | None = None,
                     pid_exe=None, pid_ppid=None, trusted_uv: set[str] | None = None) -> int | None:
    """Return the trusted host PID when this process was spawned directly by it (or via trusted uv/uvx)."""
    if not trusted_hosts:
        return None
    p0 = os.getppid() if ppid is None else ppid
    if not p0 or p0 <= 1:
        return None
    exe_fn = _pid_exe if pid_exe is None else pid_exe
    exe0 = exe_fn(p0)
    if not exe0:
        return None
    real0 = os.path.realpath(exe0)
    if real0 in trusted_hosts:
        return p0
    uv_set = _trusted_exe_realpaths(("uv", "uvx")) if trusted_uv is None else trusted_uv
    if real0 in uv_set:
        ppid_fn = _pid_ppid if pid_ppid is None else pid_ppid
        p1 = ppid_fn(p0)
        if not p1 or p1 <= 1:
            return None
        exe1 = exe_fn(p1)
        if exe1 and os.path.realpath(exe1) in trusted_hosts:
            return p1
    return None


def _pid_args_and_env(pid: int) -> tuple[list[str], dict[str, str]]:
    """Kernel-verified argv and initial environment of `pid` (no subprocesses)."""
    try:
        pid_i = int(pid)
    except (TypeError, ValueError):
        return [], {}
    if pid_i <= 1:
        return [], {}
    if sys.platform == "darwin":
        return oslayer.posix.darwin_proc_args_env(pid_i)
    if sys.platform.startswith("linux"):
        argv: list[str] = []
        env: dict[str, str] = {}
        try:
            raw_cmd = Path(f"/proc/{pid_i}/cmdline").read_bytes()
            if raw_cmd:
                argv = [x.decode("utf-8", "surrogateescape") for x in raw_cmd.rstrip(b"\x00").split(b"\x00")]
        except OSError:
            pass
        try:
            raw_env = Path(f"/proc/{pid_i}/environ").read_bytes()
            for part in raw_env.split(b"\x00"):
                if b"=" in part:
                    k, v = part.decode("utf-8", "surrogateescape").split("=", 1)
                    env[k] = v
        except OSError:
            pass
        return argv, env
    return [], {}


_STDIN_FROM_CACHE: dict[tuple[int, int, int, int], bool] = {}


def _stdin_from(host_pid: int) -> bool:
    """True when the other end of this process's stdin is open in `host_pid`: the requests come from that process,
    not from a command that it runs and that writes its own input."""
    try:
        hpid = int(host_pid)
    except (TypeError, ValueError):
        return False
    if hpid <= 1:
        return False
    cache_key: tuple[int, int, int, int] | None = None
    try:
        st0 = os.fstat(0)
        cache_key = (os.getpid(), st0.st_dev, st0.st_ino, hpid)
        if _STDIN_FROM_CACHE.get(cache_key) and oslayer.pid_alive(hpid):
            return True
    except OSError:
        cache_key = None
    ok = False
    if sys.platform == "darwin":
        ok = oslayer.posix.darwin_stdin_from(hpid)
    elif sys.platform.startswith("linux"):
        try:
            mine = os.readlink("/proc/self/fd/0")
        except OSError:
            return False
        ok = mine.startswith("pipe:") and _holds_write_end(Path(f"/proc/{hpid}"), mine)
    if ok and cache_key is not None:
        if len(_STDIN_FROM_CACHE) >= 64:
            _STDIN_FROM_CACHE.clear()
        _STDIN_FROM_CACHE[cache_key] = True
    return ok


def _holds_write_end(proc: Path, pipe: str) -> bool:
    """Linux: both ends of a pipe have the same name, so the open mode of the descriptor tells them apart."""
    try:
        for fd in (proc / "fd").iterdir():
            try:
                if os.readlink(fd) != pipe:
                    continue
                info = (proc / "fdinfo" / fd.name).read_text(encoding="ascii")
                flags = next(line.split()[1] for line in info.splitlines() if line.startswith("flags:"))
                if int(flags, 8) & 0o3 in (1, 2):  # O_WRONLY, O_RDWR
                    return True
            except (OSError, ValueError, IndexError, StopIteration):  # closed since the list was read
                continue
    except OSError:
        pass
    return False


def _codex_mcp_host_verified(ppid: int | None = None, env=None, pid_exe=None, pid_ppid=None,
                             trusted_codex: set[str] | None = None,
                             trusted_uv: set[str] | None = None, stdin_from=None) -> bool:
    """True only when this MCP server was spawned directly by an installed Codex executable that also writes its
    stdin: a shell command of Codex is its child too, and could send another session's thread id.

    Uses kernel parent PIDs (os.getppid / _pid_ppid) and kernel executable paths against fixed install
    locations rather than trusting process basename, caller PATH, or HOME env.
    """
    env = os.environ if env is None else env
    if any(env.get(k) for k in ("CLAUDECODE", "CLAUDE_CODE_ENTRYPOINT", "CODEX_THREAD_ID",
                                "CODEX_SANDBOX", "ANTIGRAVITY_CONVERSATION_ID")):
        return False
    codex_set = _trusted_exe_realpaths(("codex",)) if trusted_codex is None else trusted_codex
    host_pid = _direct_host_pid(codex_set, ppid=ppid, pid_exe=pid_exe, pid_ppid=pid_ppid, trusted_uv=trusted_uv)
    return host_pid is not None and (_stdin_from if stdin_from is None else stdin_from)(host_pid)


def _pid_open_files(pid: int) -> list[str]:
    """Trusted OS open-file paths for `pid` (uses XNU libproc on macOS, /proc on Linux; never PATH)."""
    try:
        pid_i = int(pid)
    except (TypeError, ValueError):
        return []
    if pid_i <= 1:
        return []
    if sys.platform == "darwin":
        return oslayer.posix.darwin_open_vnode_paths(pid_i)
    if sys.platform.startswith("linux"):
        fd_dir = Path(f"/proc/{pid_i}/fd")
        out: list[str] = []
        try:
            for entry in fd_dir.iterdir():
                try:
                    out.append(os.readlink(entry))
                except OSError:
                    continue
        except OSError:
            return []
        return out
    return []


def _darwin_iter_vnode_fds(pid: int) -> list[tuple[int, str]]:
    """Return [(fi_openflags, vip_path), ...] for all vnode fds of `pid` via XNU libproc (no subprocesses)."""
    return oslayer.posix.darwin_iter_vnode_fds(pid)


def _darwin_open_vnode_paths(pid: int) -> list[str]:
    """Fast subprocess-free open vnode file paths for `pid` on macOS."""
    return oslayer.posix.darwin_open_vnode_paths(pid)


def _darwin_fd_has_flock(pid: int, lock_path: Path) -> bool:
    """True when macOS kernel proc_pidfdinfo proves `pid` has a vnode fd for `lock_path` with FHASLOCK (0x4000).

    Reads both `fi_openflags` and `vip_path` from the same kernel `vnode_fdinfowithpath` struct in one
    atomic observation, so an unlocked descriptor can never pass even if another lock owner exits concurrently.
    """
    if sys.platform != "darwin":
        return False
    try:
        want = os.path.realpath(lock_path)
    except OSError:
        return False
    FHASLOCK = 0x4000
    for openflags, fd_path in _darwin_iter_vnode_fds(pid):
        if not (openflags & FHASLOCK):
            continue
        try:
            if fd_path == want or os.path.realpath(fd_path) == want:
                return True
        except OSError:
            continue
    return False


def _pid_owns_lock(pid: int, lock_path: Path, proc_locks: Path = Path("/proc/locks")) -> bool:
    """True only when OS kernel state proves `pid` owns a lock on `lock_path`."""
    try:
        pid_i = int(pid)
    except (TypeError, ValueError):
        return False
    if pid_i <= 1:
        return False
    try:
        st = os.lstat(lock_path)
    except OSError:
        return False
    if not stat.S_ISREG(st.st_mode):
        return False
    if sys.platform.startswith("linux"):
        want_maj, want_min, want_ino = os.major(st.st_dev), os.minor(st.st_dev), st.st_ino
        try:
            lines = proc_locks.read_text(encoding="utf-8", errors="replace").splitlines()
        except OSError:
            return False
        for line in lines:
            parts = line.split()
            # Format: <id>: <FLOCK|POSIX> <ADVISORY|MANDATORY> <WRITE|READ> <pid> <maj>:<min>:<ino> ...
            if len(parts) < 6:
                continue
            if parts[4] != str(pid_i):
                continue
            dev_ino = parts[5].split(":")
            if len(dev_ino) != 3:
                continue
            try:
                maj, minor, ino = int(dev_ino[0], 16), int(dev_ino[1], 16), int(dev_ino[2])
            except ValueError:
                continue
            if (maj, minor, ino) == (want_maj, want_min, want_ino):
                return True
        return False
    if sys.platform == "darwin" and fcntl is not None:
        # 1) Atomic kernel check: pid_i's own vnode fd for lock_path must carry FHASLOCK (0x4000).
        if not _darwin_fd_has_flock(pid_i, lock_path):
            return False
        # 2) Confirm an exclusive flock is still actively held right now (not released via LOCK_UN).
        locked = False
        try:
            fd = os.open(lock_path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0))
        except OSError:
            return False
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                locked = True
            else:
                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                except OSError:
                    pass
        finally:
            os.close(fd)
        if not locked:
            return False
        # 3) Confirm pid_i is the sole process holding an open descriptor to lock_path.
        lsof = Path("/usr/sbin/lsof")
        if not lsof.is_file():
            return False
        try:
            r = subprocess.run([str(lsof), "-nP", "-Fp", "--", str(lock_path)],
                               capture_output=True, text=True, timeout=2)
        except (OSError, subprocess.SubprocessError):
            return False
        if r.returncode != 0:
            return False
        holders: set[int] = set()
        for line in r.stdout.splitlines():
            if line.startswith("p") and line[1:].isdigit():
                holders.add(int(line[1:]))
        return holders == {pid_i}
    return False


def _owned_by_current_uid(p: Path) -> bool:
    """True when `p` is a real directory owned by `os.getuid()` and not world-writable."""
    if not hasattr(os, "getuid"):
        return False
    try:
        if p.is_symlink():
            return False
        st = os.lstat(p)
    except OSError:
        return False
    return stat.S_ISDIR(st.st_mode) and st.st_uid == os.getuid() and not (st.st_mode & stat.S_IWOTH)


def _trusted_agy_cli_dirs(host_pid: int | None = None, pid_args_env=None) -> list[Path]:
    """Trusted passwd-home `.gemini/antigravity-cli` dirs plus uid-owned AGY_DAEMON_DIR / --app_data_dir."""
    out: list[Path] = []
    rel = Path(".gemini/antigravity-cli")
    home = _passwd_home()
    if home is not None:
        out.append(home / rel)
        profiles = home / ".local/share/agy-profiles"
        if profiles.is_dir() and not profiles.is_symlink():
            try:
                for p in sorted(profiles.iterdir()):
                    if p.is_dir() and not p.is_symlink():
                        out.append(p / rel)
            except OSError:
                pass

    def _add_custom(raw: str | None) -> None:
        if not raw or not raw.strip():
            return
        cand = Path(raw.strip()).expanduser()
        if _owned_by_current_uid(cand) and cand not in out:
            out.append(cand)

    _add_custom(os.environ.get("AGY_DAEMON_DIR"))
    if host_pid is not None:
        argv, henv = (_pid_args_and_env if pid_args_env is None else pid_args_env)(host_pid)
        _add_custom(henv.get("AGY_DAEMON_DIR"))
        h_home = henv.get("HOME")
        if h_home and h_home.strip():
            _add_custom(str(Path(h_home.strip()).expanduser() / rel))
        for i, arg in enumerate(argv):
            if arg.startswith(("--app_data_dir=", "--app-data-dir=")):
                _add_custom(arg.split("=", 1)[1])
            elif arg in ("--app_data_dir", "--app-data-dir") and i + 1 < len(argv):
                _add_custom(argv[i + 1])
    return out


def _claude_session_from_host(host_pid: int, sdir: Path) -> str | None:
    """Read and validate the current Claude sessionId from a trusted sessions directory."""
    if sdir.is_symlink() or not sdir.is_dir():
        return None
    reg = sdir / f"{host_pid}.json"
    if reg.is_symlink() or not reg.is_file():
        return None
    try:
        entry = json.loads(reg.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(entry, dict) or entry.get("pid") != host_pid or not entry.get("sessionId"):
        return None
    # Stricter than claude.entry_alive(), which accepts a missing start time: without two equal start
    # times, a stale entry of a reused PID could open files bound to its old session.
    want, now = entry.get("procStart"), oslayer.proc_start(host_pid)
    if not (isinstance(want, str) and isinstance(now, str)) or not want.split() or want.split() != now.split():
        return None
    if not oslayer.pid_alive(host_pid):
        return None
    return f"claude:{entry['sessionId']}"


def _verified_claude_host(ppid: int | None = None, pid_exe=None, pid_ppid=None,
                          trusted_claude: set[str] | None = None,
                          trusted_uv: set[str] | None = None,
                          sessions_dir: Path | None = None,
                          stdin_from=None, pid_args_env=None) -> tuple[int, str | None, Path, str] | None:
    """Independently verify a Claude MCP host and return (host_pid, proc_start, sdir, native).

    Uses OS passwd-home `~/.claude/sessions` by default, or `CLAUDE_CONFIG_DIR` read directly from
    `host_pid`'s own kernel environment (never caller-controlled `os.environ`) when owned by `os.getuid()`.
    The host must also write this server's stdin.
    """
    claude_set = _trusted_exe_realpaths(("claude",)) if trusted_claude is None else trusted_claude
    host_pid = _direct_host_pid(claude_set, ppid=ppid, pid_exe=pid_exe, pid_ppid=pid_ppid,
                                trusted_uv=trusted_uv)
    if host_pid is None or not (_stdin_from if stdin_from is None else stdin_from)(host_pid):
        return None
    if sessions_dir is not None:
        sdir = sessions_dir
    else:
        sdir = None
        _, henv = (_pid_args_and_env if pid_args_env is None else pid_args_env)(host_pid)
        custom_cfg = (henv.get("CLAUDE_CONFIG_DIR") or "").strip()
        if custom_cfg:
            cfg_dir = Path(custom_cfg).expanduser()
            cand_sdir = cfg_dir / "sessions"
            if _owned_by_current_uid(cfg_dir) and _owned_by_current_uid(cand_sdir):
                sdir = cand_sdir
            else:
                return None
        if sdir is None:
            home = _passwd_home()
            if home is None:
                return None
            sdir = home / ".claude/sessions"
    native = _claude_session_from_host(host_pid, sdir)
    return (host_pid, oslayer.proc_start(host_pid), sdir, native) if native else None


def _verified_claude_session_id(ppid: int | None = None, pid_exe=None, pid_ppid=None,
                                trusted_claude: set[str] | None = None,
                                trusted_uv: set[str] | None = None,
                                sessions_dir: Path | None = None, stdin_from=None,
                                pid_args_env=None) -> str | None:
    res = _verified_claude_host(
        ppid=ppid, pid_exe=pid_exe, pid_ppid=pid_ppid,
        trusted_claude=trusted_claude, trusted_uv=trusted_uv, sessions_dir=sessions_dir,
        stdin_from=stdin_from, pid_args_env=pid_args_env,
    )
    return res[3] if res else None


def _agy_presence_candidates(host_pid: int, open_fn=None,
                             trusted_agy_dirs: list[Path] | None = None,
                             pid_args_env=None) -> list[tuple[str, Path, bool]]:
    """Distinct (conversation_id, resolved_lock_path, trusted) presence locks open by `host_pid`. trusted: the
    lock is in a trusted agy dir. The others (a custom profile) count too: they show that the host is shared."""
    dirs = (_trusted_agy_cli_dirs(host_pid=host_pid, pid_args_env=pid_args_env)
            if trusted_agy_dirs is None else list(trusted_agy_dirs))
    pres_dirs: list[Path] = []
    for d in dirs:
        try:
            pres = d / "presence"
            if pres.is_dir() and not pres.is_symlink():
                pres_dirs.append(Path(os.path.realpath(pres)))
        except OSError:
            continue
    ofn = _pid_open_files if open_fn is None else open_fn
    found: dict[str, tuple[str, Path, bool]] = {}
    for path_str in ofn(host_pid):
        try:
            rp = Path(os.path.realpath(path_str))
        except OSError:
            continue
        if not rp.name.endswith(".lock"):
            continue
        conv = rp.name[:-5]
        if not TARGET_RE["agy"].fullmatch(conv):
            continue
        trusted = rp.parent in pres_dirs
        if not trusted and "presence" not in (rp.parent.name, Path(path_str).parent.name):
            continue
        if conv not in found or (trusted and not found[conv][2]):
            found[conv] = (conv, rp, trusted)
    return list(found.values())


def agy_host_is_shared(bus: Bus, conv_id: str, open_fn=None,
                       trusted_agy_dirs: list[Path] | None = None) -> bool:
    """True when the effective live agy host (captured token or discovered daemon) holds >1 presence locks."""
    pids: set[int] = set()
    try:
        vals = agy.read_env_file(agy.agy_token_file(bus.root, conv_id))
        if vals.get("PID"):
            pids.add(int(vals["PID"]))
    except (OSError, ValueError):
        pass
    try:
        resolved = agy.resolve_token(bus.root, conv_id)
        if resolved and resolved.get("PID"):
            pids.add(int(resolved["PID"]))
    except (OSError, ValueError):
        pass
    for host_pid in pids:
        if host_pid > 1 and oslayer.pid_alive(host_pid):
            if len(_agy_presence_candidates(host_pid, open_fn=open_fn, trusted_agy_dirs=trusted_agy_dirs)) > 1:
                return True
    return False


def _verified_agy_session_id(ppid: int | None = None, pid_exe=None, pid_ppid=None,
                             pid_open_files=None,
                             trusted_agy: set[str] | None = None,
                             trusted_uv: set[str] | None = None,
                             trusted_agy_dirs: list[Path] | None = None,
                             max_hops: int = 1,
                             lock_owner_fn=None, stdin_from=None) -> str | None:
    """Independently verify an agy conversation via kernel ancestor executable and sole kernel-owned presence lock.

    Never trusts `.env` token files written by `agy_capture()`, caller environment variables, arbitrary
    open descriptors without kernel lock ownership, or shared daemon run state across sibling conversations.
    Fails closed immediately whenever `host_pid` has more than one presence lock open (even if lock
    ownership cannot be verified on one of them). `max_hops=1` requires a direct agy (or uv->agy) parent
    for MCP, which must also write this server's stdin; hooks may pass `max_hops=4` for shell hops.
    """
    agy_set = _trusted_exe_realpaths(("agy",)) if trusted_agy is None else trusted_agy
    if not agy_set:
        return None
    exe_fn = _pid_exe if pid_exe is None else pid_exe
    ppid_fn = _pid_ppid if pid_ppid is None else pid_ppid
    uv_set = _trusted_exe_realpaths(("uv", "uvx")) if trusted_uv is None else trusted_uv

    # Find trusted agy ancestor within allowed hops.
    host_pid: int | None = None
    if max_hops <= 1:
        host_pid = _direct_host_pid(agy_set, ppid=ppid, pid_exe=exe_fn, pid_ppid=ppid_fn, trusted_uv=uv_set)
        if host_pid is not None and not (_stdin_from if stdin_from is None else stdin_from)(host_pid):
            return None
    else:
        cur = os.getppid() if ppid is None else ppid
        for _ in range(max_hops):
            if not cur or cur <= 1:
                break
            exe = exe_fn(cur)
            if exe and os.path.realpath(exe) in agy_set:
                host_pid = cur
                break
            cur = ppid_fn(cur)
    if host_pid is None:
        return None

    candidates = _agy_presence_candidates(host_pid, open_fn=pid_open_files, trusted_agy_dirs=trusted_agy_dirs)
    # Fail closed on ambiguous hosts before checking lock ownership so another process opening one lock
    # can never collapse a 2-conversation shared agy host into a single apparent conversation.
    if len(candidates) != 1 or not candidates[0][2]:
        return None
    conv, lock_path, _ = candidates[0]
    owns_fn = _pid_owns_lock if lock_owner_fn is None else lock_owner_fn
    return f"agy:{conv}" if owns_fn(host_pid, lock_path) else None


class Server:
    def __init__(self, bus: Bus | None = None, agent: str = "unknown", deliver=None, timer: bool = False,
                 refreshed: bool = False, list_changed: bool = False):
        self._owns_bus = bus is None
        self._closed = False
        self._announce_reload = bool(refreshed)
        self._list_changed = bool(list_changed)
        self.bus = bus or Bus()
        self.agent = agent
        self.deliver = deliver
        self.timer = timer
        self.timer_thread: threading.Thread | None = None
        self.stop = threading.Event()
        self.sweeping = threading.Lock()  # held by the timer thread in a sweep: no refresh then
        self.refresher: refresh.Refresher | None = None  # main() sets it (DESIGN.md 16)
        # Claude: keep the session PID, and read its name again on each call (me): a /rename after the
        # server started must not leave the session on its old address (live test on Windows, DESIGN.md 10).
        self.claude_pid = claude.claude_session_pid() if agent == "claude" else None
        # Cache only the verified Claude host process (pid, proc_start, sessions_dir),
        # never the sessionId: verified_native() always re-reads the current sessionId from the
        # registry so /clear or /resume in the same PID cannot inherit the previous session's binding.
        _ch = _verified_claude_host() if agent == "claude" else None
        self._claude_host: tuple[int, str | None, Path] | None = _ch[:3] if _ch is not None else None
        self.detected = detect_identity(agent, self.bus)
        self.codex_host_verified = _codex_mcp_host_verified() if agent == "codex" else False
        self.codex_thread: str | None = None  # of the current call
        self._auto_joined_keys: set[str] = set()

    def _maybe_auto_join(self, bus: Bus | None = None) -> None:
        """Auto-join this session once when launched with `--bus` (`AGENT_BUS_AUTO_JOIN`)."""
        spec = os.environ.get(ops.AUTO_JOIN_ENV, "").strip()
        if not spec:
            return
        tok = os.environ.get(ops.AUTO_JOIN_TOKEN_ENV, "").strip()
        if tok and ":" in tok and tok.split(":", 1)[0] not in ("", self.agent):
            return
        b = bus or self.bus
        key = None
        ident = None
        if self.agent == "claude":
            if not self.claude_pid:
                self.claude_pid = claude.claude_session_pid()
            if self.claude_pid:
                e = claude.entry_for_pid(self.claude_pid)
                if e and e.get("sessionId"):
                    key = f"claude:{e['sessionId']}"
                    if key in self._auto_joined_keys:
                        return
                    from . import delivery
                    d = {"kind": "claude", "native_id": e["sessionId"], "cwd": e.get("cwd"),
                         "raw": [f"claude:{e['name']}"] if e.get("name") else [], "display": e.get("name")}
                    ident = delivery.attach_term_slot_safe(d, pid=self.claude_pid)
        elif self.agent == "agy":
            det = self.verified_native() or detect_identity("agy", b)
            if det and det.startswith("agy:"):
                conv = det[4:]
                key = f"agy:{conv}"
                if key in self._auto_joined_keys:
                    return
                from . import delivery
                ident = delivery.attach_term_slot_safe(
                    {"kind": "agy", "native_id": conv, "cwd": os.getcwd(), "raw": [det], "display": conv}
                )
        elif self.agent == "codex" and self.codex_thread:
            key = f"codex:{self.codex_thread}"
            if key in self._auto_joined_keys:
                return
            from . import delivery
            cwd = ops.adapters.codex.cwd_native(b, self.codex_thread) or os.getcwd()
            ident = delivery.attach_term_slot_safe(
                {"kind": "codex", "native_id": self.codex_thread, "cwd": cwd,
                 "raw": [f"codex:{self.codex_thread}"], "display": self.codex_thread}
            )
        if not ident or not key:
            return
        try:
            res = ops.auto_join_from_env(b, ident, spec=spec, deliver=self.deliver, token=tok)
            if res and res.get("warning"):
                b.log("auto_join_warning", agent=self.agent, address=res.get("address"), warning=res["warning"][:200])
            self._auto_joined_keys.add(key)
        except BusError as e:
            # Record permanent failures (bad spec, occupied live name) so the timer does not retry forever.
            self._auto_joined_keys.add(key)
            b.log("auto_join_error", agent=self.agent, spec=spec[:80], error=str(e)[:200])
        except Exception as e:
            b.log("auto_join_error", agent=self.agent, spec=spec[:80], error=str(e)[:200])

    def start_timer(self) -> threading.Thread:
        """Option A (DESIGN.md 7.5): sweep at start, then every sweep_every while this session is open.

        Its own Bus (own SQLite connection: connections are not shared between threads). maybe_sweep
        claims each window atomically, so many open sessions still sweep only once a window. The first
        sweep at start is the crash recovery that the first call did before (Rule 3): while this thread
        runs, tool calls do not sweep (call), so a slow delivery in a sweep never delays a call.
        """
        root, settings, now = self.bus.root, self.bus.settings, self.bus.now

        def loop():
            bus = Bus(root=root, settings=settings, now=now)
            try:
                while True:
                    try:
                        wait_s = settings.sweep_every
                        if settings.wake_batch_s > 0:
                            wait_s = min(wait_s, max(1.0, float(settings.wake_batch_s)))
                        with self.sweeping:
                            self._maybe_auto_join(bus)
                            if not ops.daemon_lock_active(bus):
                                maybe_sweep(bus, deliver=self.deliver)
                            else:
                                ops.flush_wake_batches(bus, deliver=self.deliver)
                            next_due = ops.next_wake_batch_due(bus)
                            if next_due is not None:
                                wait_s = min(wait_s, max(0.2, next_due - bus.now()))
                    except Exception as e:  # never stop the timer
                        wait_s = (
                            min(settings.sweep_every, max(1.0, float(settings.wake_batch_s)))
                            if settings.wake_batch_s > 0 else settings.sweep_every
                        )
                        bus.log("timer_error", agent=self.agent, error=str(e)[:300])
                    if self.stop.wait(wait_s):
                        break
            finally:
                bus.close()

        self.stop.clear()
        t = threading.Thread(target=loop, name="agent-bus-sweep", daemon=True)
        t.start()
        self.timer_thread = t
        return t

    def close(self) -> None:
        self.stop.set()
        if self.timer_thread is not None and self.timer_thread.is_alive():
            self.timer_thread.join(timeout=5.0)
        if not self._closed:
            self._closed = True
            self.bus.close()

    READS = ("bus_inbox", "bus_ack", "file_get")  # tools that a session can use for its bound messages and files

    def me(self, args, reading: bool = False) -> str:
        """reading: a verified Codex session can lose its name and still read (reader). Tools that change nodes or
        tasks need the correct name."""
        self._maybe_auto_join()
        if self.agent == "claude" and not self.claude_pid:  # the session file can appear after the server starts
            self.claude_pid = claude.claude_session_pid()
            self.detected = self.detected or detect_identity(self.agent, self.bus)
        if self.claude_pid:
            name = claude.claude_session_name(self.claude_pid)
            if name and f"claude:{name}" != self.detected:
                self.bus.log("renamed", agent=self.agent, old=self.detected, new=f"claude:{name}")
                self.detected = f"claude:{name}"
        if self.agent == "agy":
            # One agy process can serve several conversations (and its token can appear later): detect each call.
            self.detected = detect_identity(self.agent, self.bus)
        node = self.node_address()  # first: an unnamed Claude session that joined has a node but no native name
        if node or self.detected:
            return node or self.detected
        declared = (args.get("me") or "").strip()
        if declared:
            if is_node(declared):  # a Codex worker passes its bus name (DESIGN.md 11)
                node = self.bus.node(declared[1:])
                if node is None or node["kind"] != self.agent:
                    native = self.verified_native() if reading and self.agent == "codex" else None
                    if native:  # another session took the name
                        return self.reader(declared, native)
                    raise BusError(f"me={declared} is not a {self.agent} node: see `bus ls`")
            elif not declared.startswith(f"{self.agent}:"):
                raise BusError(f"me must start with '{self.agent}:' or be your @name")
            else:
                split_address(declared)  # same target rules as any address
            self.bus.log("self_declared", agent=self.agent, me=declared)
            return declared
        if self.agent == "codex" and self.codex_thread and TARGET_RE["codex"].fullmatch(self.codex_thread):
            # Codex sends the current thread id in MCP `_meta.threadId`. Honor explicit `me` above first
            # (so mutating calls with an explicit invalid `me` still fail rather than acting on another node),
            # then fall back to the thread's joined @node (or native address for a non-shell Codex host).
            # Bound-record reads still require `verified_native()` (`self.codex_host_verified`).
            cnode = self.bus.node_by_native("codex", self.codex_thread)
            if cnode is not None:
                return NODE_PREFIX + cnode["name"]
            if self.codex_host_verified or (os.name == "nt" and not os.environ.get("CODEX_THREAD_ID")):
                return f"codex:{self.codex_thread}"
        return f"{self.agent}:?"

    def reader(self, me: str, native: str | None) -> str:
        """The address whose messages this call can read. native: verified_native(). Another session can have the
        name `me` now: then the verified session decides, so nobody acks the new owner's messages. Call it in the
        transaction that reads the messages."""
        if native is None:
            return me
        if me.endswith(":?"):
            own = self.bus.node_by_native(*split_address(native))
            return NODE_PREFIX + own["name"] if own else native
        if not is_node(me):
            return me
        node = self.bus.node(me[1:])
        if node and f"{node['kind']}:{node['native_id']}" == native:
            return me
        if node and node["kind"] == self.agent == "codex" and not ops.CODEX_THREAD_UUID_RE.fullmatch(node["native_id"]):
            return me  # adopted by a name alias: its thread is unknown, so nothing shows another owner
        own = self.bus.node_by_native(*split_address(native))
        return NODE_PREFIX + own["name"] if own else native

    def node_address(self) -> str | None:
        """@name when the detected session joined as a node: Claude by its sessionId (stable over /rename),
        agy by its conversation id."""
        if self.claude_pid:
            e = claude.entry_for_pid(self.claude_pid)
            node = self.bus.node_by_native("claude", e["sessionId"]) if e and e.get("sessionId") else None
        elif self.detected and self.detected.startswith("agy:"):
            node = self.bus.node_by_native("agy", self.detected[4:])
        else:
            node = None
        return NODE_PREFIX + node["name"] if node else None

    def verified_native(self) -> str | None:
        """Independently verified native identity (`kind:native_id`), never from self-declared `me`."""
        if self.agent == "claude":
            if self._claude_host is not None:
                host_pid, cached_start, sdir = self._claude_host
                if cached_start is not None and oslayer.pid_alive(host_pid):
                    cur_start = oslayer.proc_start(host_pid)
                    if cur_start is not None and " ".join(cached_start.split()) == " ".join(cur_start.split()):
                        return _claude_session_from_host(host_pid, sdir)
                self._claude_host = None
            info = _verified_claude_host()
            if info is not None:
                self._claude_host = info[:3]
                return info[3]
            return None
        if self.agent == "codex":
            return f"codex:{self.codex_thread}" if (self.codex_host_verified and self.codex_thread) else None
        if self.agent == "agy":
            return _verified_agy_session_id(max_hops=1)
        return None

    def _agy_parent_owns_conv(self, conv_id: str) -> bool:
        if self.detected == f"agy:{conv_id}" or self.verified_native() == f"agy:{conv_id}":
            return True
        pids = {p for p, comm in oslayer.parent_chain() if comm.endswith("agy")}
        if not pids:
            return False
        pid_strs = {str(p) for p in pids}
        try:
            vals = agy.read_env_file(agy.agy_token_file(self.bus.root, conv_id))
            if vals.get("PID") in pid_strs and agy.token_alive(vals):
                return True
        except OSError:
            pass
        for conv, _ in agy._daemon_identity_hits(pid_strs):
            if conv == conv_id:
                return True
        for p in pids:
            if any(c == conv_id for c, _, _ in _agy_presence_candidates(p)):
                return True
        return False

    def _agy_server_is_shared(self, conv_id: str | None) -> bool:
        if conv_id and agy_host_is_shared(self.bus, conv_id):
            return True
        pids = {p for p, comm in oslayer.parent_chain() if comm.endswith("agy")}
        if not pids:
            return False
        convs: set[str] = set()
        pid_strs = {str(p) for p in pids}
        agy_dir = self.bus.root / "agy"
        for f in sorted(agy_dir.glob("*.env")) if agy_dir.is_dir() else ():
            try:
                vals = agy.read_env_file(f)
                if vals.get("PID") in pid_strs and agy.token_alive(vals):
                    convs.add(f.stem)
            except OSError:
                continue
        for conv, _ in agy._daemon_identity_hits(pid_strs):
            convs.add(conv)
        for p in pids:
            for c, _, _ in _agy_presence_candidates(p):
                convs.add(c)
        return len(convs) > 1

    def outgoing(self, paths, me: str | None = None) -> files.Outgoing | None:
        """The files of a call with the project of the session that makes it. `me` only counts when matched to
        this host process; Codex itself puts the thread id in `_meta`."""
        if not paths:
            return None
        if self.agent == "codex":
            node = self.bus.node_by_native("codex", self.codex_thread) if self.codex_thread else None
            cwd = (node.get("cwd") if node else None) or (
                ops.adapters.codex.cwd_native(self.bus, self.codex_thread) if self.codex_thread else None
            )
            return files.Outgoing(paths, cwd)
        if self.agent == "agy":
            strict_bind = ops.strict_session_binding(self.bus)
            # Never trust model-supplied `me` on a shared agy host when strict_session_binding is True:
            # require independently verified conversation identity, or a single non-shared detected conversation.
            eff_native = self.verified_native()
            if eff_native is None and self.detected and self.detected.startswith("agy:"):
                if not strict_bind or not self._agy_server_is_shared(self.detected[4:]):
                    eff_native = self.detected
            if eff_native is None and not strict_bind and me and is_node(me):
                cand = self.bus.node(me[1:])
                if cand is not None and cand["kind"] == "agy" and self._agy_parent_owns_conv(cand["native_id"]):
                    eff_native = f"agy:{cand['native_id']}"
            if eff_native and eff_native.startswith("agy:"):
                node = self.bus.node_by_native("agy", eff_native[4:])
                if node and node.get("cwd"):
                    return files.Outgoing(paths, node["cwd"])
                return files.Outgoing(paths, os.getcwd())
            return files.Outgoing(paths, None)
        address = self.node_address()
        node = self.bus.node(address[1:]) if address else None
        if node is None and me and is_node(me):
            cand = self.bus.node(me[1:])
            if cand is not None and cand["kind"] == self.agent == "claude" and self.claude_pid:
                e = claude.entry_for_pid(self.claude_pid)
                if e and e.get("sessionId") == cand["native_id"]:
                    node = cand
        if node and node.get("cwd"):
            return files.Outgoing(paths, node["cwd"])
        if self.agent == "claude":
            return files.Outgoing(paths, os.getcwd())
        return files.Outgoing(paths, None)

    def ident(self, me: str) -> dict:
        """The calling session as `bus join` sees it: kind, native id, cwd, native addresses."""
        if self.claude_pid:
            e = claude.entry_for_pid(self.claude_pid)
            if e and e.get("sessionId"):
                from . import delivery
                d = {"kind": "claude", "native_id": e["sessionId"], "cwd": e.get("cwd"),
                     "raw": [f"claude:{e['name']}"] if e.get("name") else [], "display": e.get("name")}
                return delivery.attach_term_slot(d)
        if is_node(me):
            n = self.bus.node(me[1:])
            return {"kind": n["kind"], "native_id": n["native_id"], "cwd": n["cwd"], "raw": [], "display": me}
        if ":" in me and not me.endswith(":?"):
            kind, target = split_address(me)
            return {"kind": kind, "native_id": target, "cwd": None, "raw": [me], "display": target}
        raise BusError("this session's address is unknown: Codex passes me=\"codex:<thread id>\" "
                       "(echo $CODEX_THREAD_ID); agy runs `bus agy-capture` first")

    def _verified_native_in_tx(self) -> str | None:
        """Fast subprocess-free revalidation inside BEGIN IMMEDIATE (full check with lsof already ran before tx)."""
        if (self.agent == "agy" and sys.platform == "darwin"
                and getattr(self.verified_native, "__func__", None) is Server.verified_native):
            return _verified_agy_session_id(
                max_hops=1,
                pid_open_files=_darwin_open_vnode_paths,
                lock_owner_fn=_darwin_fd_has_flock,
                stdin_from=lambda _p: True,
            )
        return self.verified_native()

    def _ensure_same_session_in_tx(self, expected_native: str | None) -> None:
        if expected_native is None:
            return
        if self._verified_native_in_tx() != expected_native:
            raise BusError("the host session changed during this call: retry in the active session")

    DELTA_TOOLS = ("task_claim", "task_update", "task_create", "task_get", "task_list", "bus_send", "bus_whoami")
    PASSIVE_DELTA_TOOLS = ("task_claim", "task_update", "task_create", "task_get", "bus_send")

    def _attach_delta(self, name: str, me: str, res: object) -> object:
        if name not in self.DELTA_TOOLS or not isinstance(res, dict):
            return res
        delta: dict[str, object] = {}
        if self._announce_reload:
            delta["reloaded"] = True
            self._announce_reload = False
        if name in self.PASSIVE_DELTA_TOOLS and me and not me.endswith(":?"):
            n_passive = ops.unread_passive_count(self.bus, me)
            if n_passive > 0:
                delta["unread_passive"] = n_passive
        return {**res, "_bus": delta} if delta else res

    def _needs_verified_read(self) -> bool:
        if self.agent == "codex":
            return True  # O(1) in-memory check; also protects unbound takeover reads
        if getattr(self.verified_native, "__func__", None) is not Server.verified_native:
            return True  # monkeypatched in tests
        if not ops.strict_session_binding(self.bus):
            return False
        return ops.has_bound_records(self.bus)

    def call(self, name, args) -> object:
        is_read = name in self.READS
        verify_read = is_read and self._needs_verified_read()
        pre_native = self.verified_native() if verify_read else None
        b, me, d = self.bus, self.me(args, is_read), self.deliver
        if self.timer_thread is None or not self.timer_thread.is_alive():  # no timer (AGENT_BUS_TIMER=0, tests)
            maybe_sweep(b, deliver=d)
        native = None
        if is_read:
            if not verify_read and self._needs_verified_read():
                # Bound record arrived between pre-check and sweep: run full verification now.
                verify_read = True
                pre_native = self.verified_native()
            if verify_read:
                native = self.verified_native()  # full check (including lsof on macOS) outside the SQLite write lock
                if native != pre_native:
                    raise BusError("the host session changed during this call: retry in the active session")
        strict_bind = ops.strict_session_binding(b)

        def _tx_guard():
            if strict_bind and not verify_read and ops.has_bound_records(b):
                raise BusError("bound message arrived during this call: retry in the active session")
            self._ensure_same_session_in_tx(native)

        res = self._dispatch_tool(name, args, b, me, d, native, _tx_guard, strict_bind=strict_bind)
        return self._attach_delta(name, me, res)

    def _dispatch_tool(self, name, args, b: Bus, me: str, d, native: str | None, tx_guard,
                       strict_bind: bool = True) -> object:
        if name == "bus_whoami":
            node = b.node(me[1:]) if is_node(me) else None
            codex_det = bool(
                self.agent == "codex" and self.codex_thread and not me.endswith(":?")
                and not (args.get("me") or "").strip()
            )
            return {"address": me, "detected": bool(self.detected or codex_det), "agent": self.agent, "bus_dir": str(b.root),
                    "device": b.settings.device_id,
                    "node": {k: node[k] for k in ("name", "role", "lead", "label")} if node else None}
        if name == "bus_send":
            wake = True if args.get("wake") is None else bool(args["wake"])
            urg = None if args.get("urgent") is None else bool(args["urgent"])
            return ops.send_message(b, me, args["to"], args["text"], task_id=args.get("task_id"), deliver=d, wake=wake,
                                    paths=self.outgoing(args.get("files"), me=me), urgent=urg)
        if name == "file_get":
            return ops.get_file(b, self.reader(me, native), args["id"], native, strict_bind,
                                lambda: (tx_guard(), self.reader(me, native))[1],
                                tx_guard)
        if name == "file_reserve":
            excl = True if args.get("exclusive") is None else bool(args["exclusive"])
            return ops.reserve_files(
                b, me, args["patterns"], repo_root=args.get("repo_root"),
                task_id=args.get("task_id"), exclusive=excl,
                ttl_sec=args.get("ttl_sec"), strict=bool(args.get("strict")),
            )
        if name == "file_release":
            return ops.release_files(
                b, me, patterns=args.get("patterns"), repo_root=args.get("repo_root"),
                task_id=args.get("task_id"), lock_id=args.get("lock_id"),
                release_all=bool(args.get("all")), force=bool(args.get("force")),
            )
        if name == "bus_inbox":
            with b.tx():
                tx_guard()
                res = ops.inbox(b, self.reader(me, native), bool(args.get("ack")), native, strict_bind)
                tx_guard()
                return res
        if name == "bus_ack":
            with b.tx():
                tx_guard()
                res = ops.ack(b, self.reader(me, native), args["message_id"], native, strict_bind)
                tx_guard()
                return res
        if name == "task_create":
            return ops.create_task(b, me, args["to"], args["title"], args.get("body", ""), args.get("after") or (),
                                   deliver=d, paths=self.outgoing(args.get("files"), me=me))
        if name == "task_get":
            return ops.read_task(b, me, args["task_id"], include_body=args.get("include_body"))
        if name == "task_list":
            return ops.list_tasks(b, me, args.get("state"), bool(args.get("mine")),
                                  include_body=bool(args.get("include_body")))
        if name == "task_claim":
            return ops.claim_task(b, me, args["task_id"])
        if name == "task_update":
            urg = None if args.get("urgent") is None else bool(args["urgent"])
            return ops.update_task(b, me, args["task_id"], args["state"], args.get("note", ""), args.get("report"), deliver=d,
                                   paths=self.outgoing(args.get("files"), me=me), urgent=urg)
        if name == "task_cancel":
            return ops.cancel_task(b, me, args["task_id"], args.get("note", ""), deliver=d)
        if name == "bus_list":
            q = args.get("query")
            dev = args.get("device")
            kind = args.get("kind")
            inc_raw = args.get("include_unjoined")
            has_filter = bool(
                (isinstance(q, str) and q.strip())
                or (isinstance(dev, str) and dev.strip())
                or (isinstance(kind, str) and kind.strip())
                or inc_raw is not None
            )
            if has_filter:
                inc = bool(inc_raw) if inc_raw is not None else bool(isinstance(q, str) and q.strip())
                matches = ops.search_sessions(b, query=q, device=dev, kind=kind, include_unjoined=inc)
                return {"matches": matches, "count": len(matches)}
            out = {"nodes": [{k: n[k] for k in ("address", "kind", "role", "lead", "label", "state", "model",
                                                "cwd", "open_tasks")} for n in ops.list_nodes(b)],
                   "not_joined": ops.unjoined(b)}
            active_locks = ops.list_file_locks(b)
            if active_locks:
                out["file_locks"] = active_locks
            if b.settings.cross_device:
                out["remote_sessions"] = ops.list_remote_sessions(b)
            return out
        if name == "bus_join":
            ident = self.ident(me)
            try:
                if args.get("role") == "orchestrator":
                    r = ops.lead(b, ident, args.get("name"), args.get("label"), bool(args.get("take_over")),
                                 expose=args.get("expose"), deliver=d)
                else:
                    r = ops.join(b, ident, args.get("name"), lead=args.get("lead"), label=args.get("label"),
                                 take_over=bool(args.get("take_over")), expose=args.get("expose"), deliver=d)
            except ops.NeedLead as e:
                raise BusError(f"{e}. Choices: {', '.join(e.options) or 'none'}") from None
            return r
        if name == "bus_leave":
            return ops.remove(b, me, None, args.get("reassign"), bool(args.get("cancel")), bool(args.get("force")),
                              deliver=d)
        if name == "bus_node":
            act, node, value = args["action"], args.get("name"), args.get("value")
            if act == "show":
                return ops.show_node(b, node or me)
            if act in ("rename", "move", "expose") and not value:
                raise BusError(f"bus_node {act} needs value")
            if act == "rename":
                return ops.rename(b, me, node, value, deliver=d)
            if act == "move":
                return ops.move(b, me, node, value, deliver=d)
            if act == "team":
                return ops.set_team_name(b, me, node, value)
            if act == "expose":
                return ops.set_expose(b, me, node, value)
            if act == "end":
                return ops.end_group(b, me, node, deliver=d)
            if act == "rm":
                return ops.remove(b, me, node, args.get("reassign"), bool(args.get("cancel")), bool(args.get("force")),
                                  deliver=d)
            raise BusError(f"unknown bus_node action {act!r}")
        raise BusError(f"unknown tool {name}")

    def tools(self) -> list[dict]:
        return tools_for(self.agent)

    def handle(self, req):
        method, params = req.get("method"), req.get("params") or {}
        if method == "initialize":
            can_reload = bool(self.refresher or self._list_changed)
            return {"protocolVersion": params.get("protocolVersion", "2025-06-18"),
                    "capabilities": {"tools": {"listChanged": True} if can_reload else {}},
                    "serverInfo": {"name": "agent-bus", "version": "0.1.0"}, "instructions": INSTRUCTIONS}
        if method == "ping":
            return {}
        if method == "tools/list":
            return {"tools": self.tools()}
        if method == "tools/call":
            name, args = params.get("name"), Args(params.get("arguments") or {})
            meta = params.get("_meta")
            thread = meta.get("threadId") if isinstance(meta, dict) else None
            self.codex_thread = thread if isinstance(thread, str) and thread else None
            try:
                result = self.call(name, args)
                return {"content": [{"type": "text", "text": json.dumps(result, ensure_ascii=False, default=str)}],
                        "isError": False}
            except (BusError, KeyError, ValueError, TypeError, OSError) as e:  # Codex shares this server: it must stay
                # str(KeyError) alone is only "'message_id'" (live test on Windows).
                msg = f"missing argument {e}: see the tool's input schema" if isinstance(e, MissingArgument) else str(e)
                self.bus.log("tool_error", agent=self.agent, tool=name, error=msg[:300])
                return {"content": [{"type": "text", "text": f"error: {msg}"}], "isError": True}
            except sqlite3.Error as e:  # for example "database is locked": this call fails, the server stays
                self.bus.log("tool_error", agent=self.agent, tool=name, error=f"sqlite: {e}"[:300])
                return {"content": [{"type": "text", "text": f"error: bus database busy or failed ({e}); "
                                                             "try the call again"}], "isError": True}
        raise LookupError(method)

    def serve(self, stdin=sys.stdin, stdout=sys.stdout):
        self.bus.log("mcp_start", agent=self.agent, pid=os.getpid(), detected=self.detected, timer=self.timer)
        try:
            if self.timer:
                self.start_timer()
            r = self.refresher
            if r and (news := r.news(self.tools())):
                stdout.write(json.dumps(news) + "\n")
                stdout.flush()
            for line in r.lines() if r else stdin:
                line = line.strip()
                if not line:
                    continue
                try:
                    req = json.loads(line)
                except ValueError:
                    continue
                if "id" not in req:
                    if r and req.get("method") == "notifications/initialized":
                        r.initialized = True
                    continue  # notification
                try:
                    resp = {"jsonrpc": "2.0", "id": req["id"], "result": self.handle(req)}
                except LookupError:
                    resp = {"jsonrpc": "2.0", "id": req["id"], "error": {"code": -32601, "message": "method not found"}}
                stdout.write(json.dumps(resp) + "\n")
                stdout.flush()
        finally:
            self.stop.set()  # stdin closed: the session ended
            if self.timer_thread is not None and self.timer_thread.is_alive():
                self.timer_thread.join(timeout=5.0)
            if self._owns_bus and not self._closed:
                self._closed = True
                self.bus.close()


def parse_args(argv=None) -> argparse.Namespace:
    """The command line of agent-bus-mcp. Read in main(), not at import, so importing this module never
    depends on sys.argv. A missing --agent gives "unknown" (no identity detection); a wrong one exits."""
    p = argparse.ArgumentParser(prog="agent-bus-mcp", description="agent-bus MCP server (stdio)")
    p.add_argument("--agent", choices=("claude", "codex", "agy"), default="unknown",
                   help="the CLI that runs this server; used to detect the session's address")
    # Only a server that refreshes itself passes these (refresh.py).
    p.add_argument("--refreshed", type=int, help=argparse.SUPPRESS)  # when: `ps` shows it to bus doctor
    p.add_argument("--state-fd", type=int, help=argparse.SUPPRESS)
    p.add_argument("--check", action="store_true", help=argparse.SUPPRESS)  # can this code start? then exit
    p.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)  # Windows stdio proxy child worker
    return p.parse_args(argv)


def main(argv=None):
    check_platform()
    a = parse_args(argv)
    if a.check:  # all that a refreshed server does before its first request, but no timer
        s = Server(agent=a.agent)
        try:
            s.refresher = refresh.Refresher(s, refresh.read_state(None))
            s.refresher.news(s.tools())
            s.handle({"method": "initialize"})
            print(refresh.READY)
            return
        finally:
            if hasattr(s, "close"):
                s.close()
            elif hasattr(s, "bus"):
                s.bus.close()
    if refresh.win_proxy_enabled(is_worker=bool(a.worker)):
        refresh.win_proxy_serve(argv)
        return
    state = refresh.read_state(a.state_fd) if a.state_fd is not None else {}
    was_refreshed = bool(a.refreshed or state)
    timer_on = os.environ.get("AGENT_BUS_TIMER", "1") != "0"
    if was_refreshed or a.worker:
        s = Server(agent=a.agent, timer=timer_on, refreshed=was_refreshed, list_changed=bool(a.worker))
    else:
        # Keep 2-keyword call `(agent=..., timer=...)` when unrefreshed so minimal test doubles (`Fake(agent, timer)`) pass.
        s = Server(agent=a.agent, timer=timer_on)
    try:
        if refresh.available() and not a.worker:
            s.refresher = refresh.Refresher(s, state)
        s.serve()
    finally:
        if hasattr(s, "close"):
            s.close()


if __name__ == "__main__":
    main()

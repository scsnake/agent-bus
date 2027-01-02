"""Message delivery: queue, one attempt, pointer mode, liveness and identity (DESIGN.md 3.4, 7.6).

The CLI-specific parts are in adapters/ (one module per CLI). This module only picks the adapter for an
address kind, so it does not change when a CLI is added.
"""
from pathlib import Path
import sqlite3
import time

from . import adapters, oslayer, servers
from .address import check_address, header, is_node, split_address
from .store import MAX_MESSAGE_CHARS, Bus, BusError

CUT_MARK = " [... cut]"
OLD_SERVER_CACHE_TTL = 30.0
_old_server_cache: tuple[object, float, bool] | None = None


# A pre-upgrade MCP server cannot see bound messages. The message stays readable, so a reload is enough.
OLD_SERVER_HINT = (" If your agent-bus tools do not show this message, your agent-bus MCP server is old: ask the user to"
                   " reconnect it (/mcp; Codex: exit and `codex resume`), then read the message.")


def old_server_hint(now_fn=time.monotonic) -> str:
    """Return OLD_SERVER_HINT only when an outdated MCP server is running (cached 30 s to avoid ps storms)."""
    global _old_server_cache
    fn = servers.old_servers
    now = now_fn()
    if _old_server_cache is not None and _old_server_cache[0] is fn and now < _old_server_cache[1]:
        has_old = _old_server_cache[2]
    else:
        try:
            has_old = bool(fn())
        except Exception:
            has_old = False
        _old_server_cache = (fn, now + OLD_SERVER_CACHE_TTL, has_old)
    return OLD_SERVER_HINT if has_old else ""


def recipient_needs_me(bus: Bus | None, recipient: str | None, expected_native: str | None = None) -> bool:
    """False when `recipient` is a known Claude session (whose MCP schema omits `me`), else True."""
    if isinstance(expected_native, str) and expected_native.startswith("claude:"):
        return False
    if isinstance(recipient, str):
        if recipient.startswith("claude:") or "/claude:" in recipient:
            return False
        if bus is not None and is_node(recipient):
            node = bus.node(recipient[1:])
            if node is not None and node.get("kind") == "claude":
                return False
    return True


def pointer_kind(body: str, task_id) -> str | None:
    """Classify a message for action-specific pointer text without putting any user text in argv (DESIGN.md 12.3)."""
    if task_id is None:
        return None
    rest = body.split("] ", 1)[1] if body.startswith("[bus from ") and "] " in body else body
    if rest.startswith("(") and ") " in rest:
        rest = rest.split(") ", 1)[1]
    if rest.startswith(f"New task {task_id}: "):
        return "claim"
    for st in ("done", "blocked", "failed"):
        if rest.startswith(f"task {task_id} {st}:"):
            return st
    return None


def _fmt_task_arg(task_id) -> str:
    return f'"{task_id}"' if isinstance(task_id, str) and "/" in task_id else str(task_id)


def pointer_text(sender: str, recipient: str, msg_id: str, task_id=None, action: str | None = None,
                 bound: bool = False, include_me_hint: bool = True) -> str:
    """The wake text when argv_text is "pointer": ids, fixed action words and addresses only, never user text.
    bound: for one session. Another session can have the address by now, and a pre-upgrade server would ack all
    messages of that owner, so the text asks for the ack of this message only."""
    head = header(sender, task_id)
    tail = (
        f" Your address is {recipient}: pass it as `me` if a tool shows you as unknown."
        if include_me_hint
        else f" Your address is {recipient}."
    )
    if bound:
        return (f"{head} Message {msg_id} waits for you on agent-bus. Call bus_inbox() to read it, without ack=true, "
                f"then bus_ack(message_id={msg_id}), then do what it asks (a new task: follow its steps to the end)."
                f"{tail}")
    if action == "claim" and task_id is not None:
        targ = _fmt_task_arg(task_id)
        return (f"{head} New task {task_id} waits for you on agent-bus (message {msg_id}). Call task_claim({targ}) "
                f"to claim it, read its body and ack this wake, then follow its steps to the end.{tail}")
    if action in ("done", "blocked", "failed") and task_id is not None:
        targ = _fmt_task_arg(task_id)
        return (f"{head} Task {task_id} is {action} on agent-bus (message {msg_id}). Call task_get({targ}) "
                f"to read the note and report and ack this notice.{tail}")
    # "do what it asks" matters: with only "read it, then ack it", a small model (gpt-6-luna, low) acked a task
    # message and stopped (live test, DESIGN.md 7.11).
    return (f"{head} Message {msg_id} waits for you on agent-bus. Call bus_inbox(ack=true) to read and ack it, "
            f"then do what it asks (a new task: follow its steps to the end).{tail}")


def deliver_raw(bus: Bus, recipient: str, text: str, sender: str, msg_id: str | None = None, task_id=None,
                expected_native: str | None = None) -> str:
    """The one place where a message leaves the bus. Every address is local today. A cross-device relay
    (DESIGN.md 9.8) plugs in here for addresses with a device part; tasks also need the authority model of 9.7."""
    needs_me = recipient_needs_me(bus, recipient, expected_native)
    if expected_native:
        exp_kind, exp_nid = split_address(expected_native)
        adapter = adapters.get(exp_kind)
        # Always send pointer-only wakes for session-bound messages so filenames, file IDs,
        # and hashes are never sent over unverified sockets/registries (e.g. forged CLAUDE_CONFIG_DIR).
        if msg_id is None:
            raise BusError("bound delivery needs the message id")
        text = pointer_text(sender, recipient, msg_id, task_id, action=pointer_kind(text, task_id),
                            bound=True, include_me_hint=needs_me) + old_server_hint()
        return adapter.send_native(bus, exp_nid, text, sender)
    node = resolve_node(bus, recipient) if is_node(recipient) else None
    adapter = adapters.get(node["kind"] if node else split_address(recipient)[0])
    if adapter.ARGV_TEXT and bus.settings.argv_text == "pointer":  # the text would be in process arguments
        if msg_id is None:
            raise BusError("pointer mode needs the message id")
        text = pointer_text(sender, recipient, msg_id, task_id, action=pointer_kind(text, task_id),
                            include_me_hint=needs_me)
    if node:
        return adapter.send_native(bus, node["native_id"], text, sender)
    return adapter.send(bus, split_address(recipient)[1], text, sender)


def resolve_node(bus: Bus, address: str) -> dict:
    """The node row of an @name address (DESIGN.md 11)."""
    node = bus.node(address[1:])
    if node is None:
        raise BusError(f"no node {address}: see `bus ls`")
    return node


def liveness(bus: Bus, address: str) -> bool | None:
    """True or False when known; None when this CLI gives no way to tell (Codex)."""
    try:
        if is_node(address):
            node = bus.node(address[1:])
            if node is None:  # removed (bus rm --force): its tasks are orphaned at lease end
                return False
            return adapters.get(node["kind"]).liveness_native(bus, node["native_id"])
        kind, target = split_address(address)
    except BusError:
        return None
    return adapters.get(kind).liveness(bus, target)


def node_model(bus: Bus, node: dict) -> str | None:
    """The model the node's session uses now (and its effort), or None when it cannot be read."""
    try:
        return adapters.get(node["kind"]).model_native(bus, node["native_id"])
    except Exception:  # a display value: never fail `bus ls`
        return None


def node_cwd(bus: Bus, node: dict) -> str | None:
    """The node's folder; when it has none (a Codex node from `bus adopt` before 11.13), its session's."""
    if node.get("cwd"):
        return node["cwd"]
    try:
        return adapters.get(node["kind"]).cwd_native(bus, node["native_id"])
    except Exception:  # a display value
        return None


def native_model(bus: Bus, address: str) -> str | None:
    """The same for a native address (a session that did not join)."""
    try:
        kind, target = split_address(address)
        ad = adapters.get(kind)
        native = ad.native_of(bus, target)
        return ad.model_native(bus, native) if native else None
    except Exception:
        return None


def node_state(bus: Bus, node: dict) -> str | None:
    """A short state for `bus ls`: idle, busy, shell or live; None when gone; "?" when unknown (Codex)."""
    a = adapters.get(node["kind"])
    st = a.state_native(bus, node["native_id"])
    if st is None and a.liveness_native(bus, node["native_id"]) is None:
        return "?"
    return st


def _clean_slot(value: str | None) -> str | None:
    if not isinstance(value, str):
        return None
    s = value.strip()
    if not s or len(s) > 160 or any(ord(c) < 32 for c in s):
        return None
    try:
        s.encode("utf-8")
    except UnicodeEncodeError:
        return None
    return s


def _normalize_win_path(path: str) -> str | None:
    """Return lowercase forward-slash form if `path` is a Windows pipe or drive path, else None."""
    norm = path.replace("\\", "/").rstrip("/")
    if norm.startswith("//./pipe/") or (len(norm) >= 2 and norm[1] == ":" and norm[0].isalpha()):
        return norm.lower()
    return None


def _canonical_herdr_socket(socket_path: str | None) -> str | None:
    """Canonical string for a Herdr socket/pipe path so relative paths, symlinks, and separators hash identically."""
    import os
    if not isinstance(socket_path, str):
        return None
    s = socket_path.strip()
    if not s or any(ord(c) < 32 for c in s):
        return None
    win = _normalize_win_path(s)
    if win is not None:
        if win.startswith("//./pipe/") or os.name != "nt":
            return win
    try:
        resolved = os.path.realpath(s)
    except OSError:
        resolved = os.path.abspath(s)
    win_resolved = _normalize_win_path(resolved)
    return win_resolved if win_resolved is not None else resolved


def herdr_server_id(socket_path: str | None) -> str | None:
    """Collision-free `<label>-<sha256[:12]>` identifier for a Herdr server socket path."""
    import hashlib
    canon = _canonical_herdr_socket(socket_path)
    if not canon:
        return None
    digest = hashlib.sha256(canon.encode("utf-8", errors="surrogateescape")).hexdigest()[:12]
    parts = [p for p in canon.replace("\\", "/").split("/") if p]
    label = "custom"
    if len(parts) >= 3 and parts[-3] == "sessions" and parts[-1] == "herdr.sock":
        cand = _clean_slot(parts[-2])
        if cand and cand not in (".", "..") and ":" not in cand and not any(c.isspace() for c in cand):
            label = cand
    elif parts and parts[-1] == "herdr.sock":
        label = "default"
    return f"{label}-{digest}"


def format_herdr_slot(pane_id: str | None, socket_path: str | None = None) -> str | None:
    """Format a validated `herdr:<server_id>:<pane_id>` terminal slot, or None if invalid/ambiguous."""
    pane = _clean_slot(pane_id)
    if not pane or any(c.isspace() for c in pane):
        return None
    sid = herdr_server_id(socket_path)
    if not sid:
        return None
    return _clean_slot(f"herdr:{sid}:{pane}")


_HERDR_RPC_MAX_BYTES = 4 * 1024 * 1024
_HERDR_WIN_MARKER_MAX_BYTES = 256
_HERDR_WIN_SCRIPT_EXTS = (".cmd", ".bat", ".ps1", ".vbs", ".js", ".jse", ".wsf", ".wsh")


def _is_regular_non_symlink(path_str: str) -> bool:
    import os
    import stat
    try:
        if os.path.islink(path_str):
            return False
        st = os.lstat(path_str)
    except OSError:
        return False
    return stat.S_ISREG(st.st_mode)


def _herdr_owned_socket(sock_path: str | Path, *, win_acl_fn=None, timeout: float = 1.0,
                        return_status: bool = False):
    """True when `sock_path` is an existing local Herdr socket/marker owned by the current user.

    On POSIX, verifies an `AF_UNIX` socket owned by `os.getuid()`.
    On Windows, verifies a non-symlink regular marker file (`<= 256` bytes) with a private Windows ACL
    (current user / SYSTEM / Administrators only) via `oslayer.windows.private_state`.
    When `return_status=True`, returns `'ok'`, `'denied'`, or `'timeout'` (ACL check inconclusive/timed out).
    """
    import os
    import stat

    def _ret(status: str):
        return status if return_status else (status == "ok")

    if hasattr(os, "getuid") and win_acl_fn is None:
        try:
            st = os.stat(str(sock_path))
        except OSError:
            return _ret("denied")
        return _ret("ok" if (stat.S_ISSOCK(st.st_mode) and st.st_uid == os.getuid()) else "denied")
    if os.name != "nt" and win_acl_fn is None:
        return _ret("denied")
    p_str = str(sock_path)
    try:
        if os.path.islink(p_str):
            return _ret("denied")
        st = os.lstat(p_str)
    except OSError:
        return _ret("denied")
    if not stat.S_ISREG(st.st_mode) or st.st_size <= 0 or st.st_size > _HERDR_WIN_MARKER_MAX_BYTES:
        return _ret("denied")
    if timeout <= 0:
        return _ret("timeout")
    try:
        if win_acl_fn is not None:
            res = win_acl_fn(p_str)
            if res is None:
                return _ret("timeout")
            return _ret("ok" if res else "denied")
        ok_state, _ = oslayer.windows.private_state(p_str, top=False, timeout=float(timeout))
        if ok_state is True:
            return _ret("ok")
        if ok_state is None:
            return _ret("timeout")
        return _ret("denied")
    except Exception:
        return _ret("timeout")


def _find_windows_herdr_bin(env=None) -> str | None:
    """Resolve a native, non-symlink `herdr.exe` executable on Windows (rejects scripts and symlinks)."""
    import os
    env = os.environ if env is None else env
    cand = (env.get("HERDR_BIN_PATH") or "").strip()
    if cand and not cand.lower().endswith(_HERDR_WIN_SCRIPT_EXTS) and _is_regular_non_symlink(cand):
        return cand
    found = oslayer.which("herdr")
    if found and not found.lower().endswith(_HERDR_WIN_SCRIPT_EXTS) and _is_regular_non_symlink(found):
        return found
    return None


def _herdr_windows_cli_rpc(sock_path: str | Path, method: str, params: dict, timeout: float = 1.0,
                           max_bytes: int = _HERDR_RPC_MAX_BYTES, return_error: bool = False,
                           *, runner=None, bin_path: str | None = None, env=None) -> dict | None:
    """Execute a read-only Herdr RPC on native Windows via `herdr.exe` honoring `HERDR_SOCKET_PATH`."""
    import json
    import os
    import subprocess
    if timeout <= 0 or max_bytes <= 0:
        return None
    if method == "pane.process_info":
        pane_id = _clean_slot(params.get("pane_id") if isinstance(params, dict) else None)
        if not pane_id or pane_id.startswith("-") or any(c.isspace() for c in pane_id):
            return None
        subcmd = ["pane", "process-info", "--pane", pane_id]
    elif method == "session.snapshot":
        subcmd = ["api", "snapshot"]
    else:
        return None
    herdr_bin = bin_path or _find_windows_herdr_bin(env=env)
    if not herdr_bin or herdr_bin.lower().endswith(_HERDR_WIN_SCRIPT_EXTS) or not _is_regular_non_symlink(herdr_bin):
        return None
    base_env = dict(os.environ if env is None else env)
    base_env["HERDR_SOCKET_PATH"] = str(sock_path)
    base_env.pop("HERDR_MACHINE", None)
    base_env.pop("HERDR_SESSION", None)
    argv = [herdr_bin, *subcmd]
    try:
        if runner is not None:
            rc, out_b, err_b = runner(argv, base_env, float(timeout))
            if isinstance(out_b, str):
                out_b = out_b.encode("utf-8", errors="replace")
            if isinstance(err_b, str):
                err_b = err_b.encode("utf-8", errors="replace")
        else:
            r = subprocess.run(argv, env=base_env, capture_output=True, timeout=float(timeout))
            rc, out_b, err_b = r.returncode, (r.stdout or b""), (r.stderr or b"")
    except (OSError, subprocess.SubprocessError):
        return None
    raw_b = out_b if (rc == 0 and out_b) else (err_b or out_b)
    if not raw_b or len(raw_b) > max_bytes:
        return None
    try:
        resp = json.loads(raw_b.decode("utf-8", errors="replace"))
    except (ValueError, RecursionError):
        return None
    if not isinstance(resp, dict):
        return None
    res = resp.get("result")
    if isinstance(res, dict):
        return res
    err = resp.get("error")
    if return_error and isinstance(err, dict):
        code = str(err.get("code") or "").lower()
        if code == "server_not_running":
            return {"_not_running": True}
        return {"_error": err}
    return None


def herdr_socket_rpc(sock_path: str | Path, method: str, params: dict, timeout: float = 1.0,
                     max_bytes: int = _HERDR_RPC_MAX_BYTES, return_error: bool = False,
                     *, owned_checked: bool = False) -> dict | None:
    """Send one JSON-lines RPC request to a local Herdr server with a strict total deadline.

    Uses `AF_UNIX` directly on POSIX and `herdr.exe` (with `HERDR_SOCKET_PATH` + Windows ACL check)
    on native Windows where `herdr.sock` is a marker file for Herdr's named pipe.
    Returns the response's `result` dict, or `None` on I/O/timeout/error. When `return_error=True`
    and the server sends a structured JSON error reply, returns `{"_error": resp["error"]}`.
    """
    import json
    import os
    import socket
    import time
    if timeout <= 0 or max_bytes <= 0:
        return None
    deadline = time.monotonic() + float(timeout)
    if not owned_checked and not _herdr_owned_socket(sock_path, timeout=float(timeout)):
        return None
    rem_after_acl = deadline - time.monotonic()
    if rem_after_acl <= 0:
        return None
    if os.name == "nt" or not hasattr(socket, "AF_UNIX"):
        return _herdr_windows_cli_rpc(
            sock_path, method, params, timeout=rem_after_acl, max_bytes=max_bytes, return_error=return_error,
        )
    deadline = time.monotonic() + float(timeout)
    payload = (json.dumps({"id": "bus", "method": method, "params": params}) + "\n").encode("utf-8")
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
            rem = deadline - time.monotonic()
            if rem <= 0:
                return None
            s.settimeout(rem)
            try:
                s.connect(str(sock_path))
            except (ConnectionRefusedError, FileNotFoundError):
                return {"_not_running": True} if return_error else None
            view = memoryview(payload)
            sent = 0
            while sent < len(payload):
                rem = deadline - time.monotonic()
                if rem <= 0:
                    return None
                s.settimeout(rem)
                n = s.send(view[sent:])
                if n <= 0:
                    return None
                sent += n
            buf = bytearray()
            while True:
                rem = deadline - time.monotonic()
                if rem <= 0:
                    return None
                s.settimeout(rem)
                chunk = s.recv(min(65536, max_bytes - len(buf) + 1))
                if not chunk:
                    break
                nl = chunk.find(b"\n")
                if nl != -1:
                    if len(buf) + nl > max_bytes:
                        return None
                    buf.extend(chunk[:nl])
                    break
                if len(buf) + len(chunk) > max_bytes:
                    return None
                buf.extend(chunk)
        if not buf:
            return None
        resp = json.loads(buf.decode("utf-8", errors="replace"))
        if not isinstance(resp, dict):
            return None
        res = resp.get("result")
        if isinstance(res, dict):
            return res
        if return_error and isinstance(resp.get("error"), dict):
            return {"_error": resp["error"]}
        return None
    except (OSError, ValueError, RecursionError):
        return None


def _valid_pid(value) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) and value > 1 else None


def _herdr_info_pids(info: dict) -> list[int]:
    """Extract validated PIDs (shell_pid and foreground_processes) from a `pane.process_info` dict."""
    pids: list[int] = []
    seen: set[int] = set()
    sp = _valid_pid(info.get("shell_pid"))
    if sp is not None:
        pids.append(sp)
        seen.add(sp)
    fg = info.get("foreground_processes")
    if isinstance(fg, list):
        for fp in fg:
            if isinstance(fp, dict):
                fpid = _valid_pid(fp.get("pid"))
                if fpid is not None and fpid not in seen:
                    pids.append(fpid)
                    seen.add(fpid)
    return pids


def _caller_ancestry(chain=None, limit: int = 40) -> tuple[list[tuple[int, str]], bool]:
    """Return `([(pid, comm), ...], complete)` from current PID upward. `complete` is True only when we can trust a miss."""
    import os
    if chain is not None:
        entries = [(os.getpid(), "")] + [(p, str(c)) for p, c in chain]
        return entries, len(chain) > 0
    raw = oslayer.parent_chain(limit=limit)
    entries = [(os.getpid(), "")] + [(p, str(c)) for p, c in raw]
    if not raw or len(raw) >= limit:
        return entries, False
    # On POSIX, `parent_chain` stops early if `ps` fails; confirm the top PID actually reaches PID <= 1.
    top_pid = raw[-1][0]
    if os.name == "posix":
        import subprocess
        try:
            r = subprocess.run([oslayer.posix._ps_bin(), "-o", "ppid=", "-p", str(top_pid)],
                               capture_output=True, encoding="utf-8", errors="replace", timeout=1)
            ppid_s = r.stdout.strip() if r.returncode == 0 else ""
            complete = ppid_s.isdigit() and int(ppid_s) <= 1
        except (OSError, subprocess.SubprocessError, AttributeError):
            complete = False
        return entries, complete
    # On Windows, `parent_chain` stops early if an intermediate parent exited, was reused, or uses MSYS/Cygwin PIDs.
    return entries, False


_AGY_VALUE_FLAGS = frozenset({
    "--add-dir", "--agent", "--conversation", "-r", "--resume", "--effort", "--hub-port",
    "--input-format", "--json-schema", "--log-file", "--mode", "--model", "-m",
    "--output-format", "--print-timeout", "--project", "--profile", "--settings",
})
_AGY_PROMPT_FLAGS = frozenset({"-i", "--prompt-interactive", "-p", "--print", "--prompt"})
_CODEX_VALUE_FLAGS = frozenset({
    "-c", "--config", "-m", "--model", "-p", "--profile", "-C", "--cd",
    "-s", "--sandbox", "-a", "--ask-for-approval", "--effort", "--add-dir",
    "--color", "--output-schema", "-o", "--output-last-message",
    "--enable", "--disable", "--local-provider", "-i", "--image",
    "--env", "--remote", "--remote-auth-token-env",
})
_AGY_OPTIONAL_VALUE_FLAGS = frozenset({"-r", "--resume", "--conversation"})
_CLI_WRAPPERS = frozenset({"node", "node.exe", "env", "bun", "bun.exe", "deno", "deno.exe", "sh", "bash", "zsh"})


def _wrapper_target_idx(wrapper: str, toks: list[str], names: tuple[str, ...]) -> int | None:
    """Return index of the wrapped CLI executable in `toks[1:]`, skipping only wrapper flags (and `env` VAR=VAL)."""
    i = 1
    while i < len(toks):
        tok = toks[i]
        if tok == "--":
            i += 1
            break
        if wrapper == "env" and "=" in tok and not tok.startswith("-"):
            i += 1
            continue
        if tok.startswith("-"):
            i += 1
            continue
        break
    if i < len(toks):
        base = toks[i].replace("\\", "/").rsplit("/", 1)[-1].lower()
        if base in names:
            return i
    return None


def _extract_cli_args(cmdline: str | list[str], names: tuple[str, ...]) -> tuple[list[str], bool] | None:
    """Return `(args, exact_argv)` after a matching CLI executable (`names`), or None if not that CLI."""
    import re
    from .servers import _split_args

    def _base(tok: str) -> str:
        return tok.replace("\\", "/").rsplit("/", 1)[-1].lower()

    if isinstance(cmdline, list):
        toks = [t for t in cmdline if isinstance(t, str)]
        if not toks or not toks[0]:
            return None
        first = _base(toks[0])
        if first in names:
            return toks[1:], True
        if first in _CLI_WRAPPERS:
            idx = _wrapper_target_idx(first, toks, names)
            if idx is not None:
                return toks[idx + 1:], True
        return None

    stripped = cmdline.strip()
    if not stripped:
        return None
    # Check raw whitespace tokens first for unquoted POSIX paths containing literal apostrophes (e.g. `/Users/O'Brien/bin/agy`).
    if stripped[0] not in ('"', "'"):
        raw_parts = stripped.split()
        if raw_parts:
            rfirst = _base(raw_parts[0])
            if rfirst in names:
                return raw_parts[1:], False
            if rfirst in _CLI_WRAPPERS:
                idx = _wrapper_target_idx(rfirst, raw_parts, names)
                if idx is not None:
                    return raw_parts[idx + 1:], False
    toks = _split_args(stripped)
    if not toks:
        return None
    first = _base(toks[0])
    if first in names:
        return toks[1:], False
    if first in _CLI_WRAPPERS:
        idx = _wrapper_target_idx(first, toks, names)
        if idx is not None:
            return toks[idx + 1:], False
        # Handle wrapper + unquoted path with spaces (e.g. `node /Users/Some Body/bin/agy -i don't stop`)
        if len(toks) > 1 and stripped[0] not in ('"', "'"):
            rest = stripped[len(toks[0]):].lstrip()
            if rest and rest[0] not in ('"', "'"):
                exe_part = re.split(r"\s+(?=\.{0,2}[/\\]|-)", rest, maxsplit=1)[0]
                if exe_part.startswith(("/", "./", "../", "~/")) or (len(exe_part) >= 3 and exe_part[1] == ":" and exe_part[2] in ("/", "\\")):
                    pat = r"(?:^|[/\\])(?:" + "|".join(re.escape(n) for n in names) + r")(?=\s|$)"
                    m = re.search(pat, exe_part, re.IGNORECASE)
                    if m and '"' not in exe_part[:m.start()]:
                        return _split_args(rest[m.end():]), False
        return None
    # Handle unquoted path with spaces (e.g. `/Users/Some Body/bin/agy -i don't stop`)
    if stripped[0] not in ('"', "'"):
        exe_part = re.split(r"\s+(?=\.{0,2}[/\\]|-)", stripped, maxsplit=1)[0]
        if exe_part.startswith(("/", "./", "../", "~/")) or (len(exe_part) >= 3 and exe_part[1] == ":" and exe_part[2] in ("/", "\\")):
            pat = r"[/\\](?:" + "|".join(re.escape(n) for n in names) + r")(?=\s|$)"
            m = re.search(pat, exe_part, re.IGNORECASE)
            if m and '"' not in exe_part[:m.start()]:
                return _split_args(stripped[m.end():]), False
    return None


def _is_agy_hub_flag(tok: str) -> bool:
    if tok in ("--hub", "-hub"):
        return True
    if tok.startswith(("--hub=", "-hub=")):
        val = tok.split("=", 1)[1].strip().lower()
        return val not in ("0", "false", "no", "off")
    return False


def _norm_go_flag(tok: str) -> str:
    """Normalize Go `flag` single-dash long options (`-profile`, `-hub`) to `--...`."""
    if tok.startswith("-") and not tok.startswith("--") and len(tok) > 2:
        return "-" + tok
    return tok


def _has_agy_server_marker(tokens: list[str]) -> bool:
    for tok in tokens:
        if tok == "--":
            return False
        if tok == "server" or _is_agy_hub_flag(tok):
            return True
    return False


def _classify_agy_cmd(cmdline: str | list[str] | None) -> str:
    """Classify an `agy` command line as `'shared'` (`agy server` / `agy --hub`), `'single'`, or `'unknown'`."""
    if isinstance(cmdline, list):
        extracted = _extract_cli_args(cmdline, ("agy", "agy.exe"))
    else:
        if not isinstance(cmdline, str) or not cmdline.strip() or not getattr(cmdline, "has_args", True):
            return "unknown"
        extracted = _extract_cli_args(cmdline, ("agy", "agy.exe"))
    if extracted is None:
        return "unknown"
    args, exact_argv = extracted
    i = 0
    saw_value_flag = False
    first_pos: str | None = None
    while i < len(args):
        tok = args[i]
        if tok == "--":
            return "single"
        if _is_agy_hub_flag(tok):
            return "shared"
        norm = _norm_go_flag(tok)
        if norm in _AGY_PROMPT_FLAGS or any(norm.startswith(f + "=") for f in _AGY_PROMPT_FLAGS if f.startswith("--")):
            if exact_argv:
                # Exact argv preserves boundaries: `-i hello --hub` still activates `--hub` in agy.
                i += 2 if norm in _AGY_PROMPT_FLAGS else 1
                continue
            # Flattened `ps` output cannot distinguish `agy -i "check --hub"` from `agy -i hello --hub`.
            return "unknown" if any(_is_agy_hub_flag(t) for t in args[i + 1:]) else "single"
        if norm in _AGY_OPTIONAL_VALUE_FLAGS:
            saw_value_flag = True
            if i + 1 < len(args) and not args[i + 1].startswith("-"):
                i += 2
            else:
                i += 1
            continue
        if norm in _AGY_VALUE_FLAGS:
            saw_value_flag = True
            i += 2
            continue
        if norm.startswith("-"):
            if "=" in norm and norm.split("=", 1)[0] in _AGY_VALUE_FLAGS:
                saw_value_flag = True
            i += 1
            continue
        if exact_argv:
            if first_pos is None:
                first_pos = tok
                if tok == "server":
                    return "shared"
            i += 1
            continue
        if tok == "server":
            return "shared"
        # Flattened `ps` output loses quotes inside value-flag args (e.g. `agy --project Some Project --hub`).
        if saw_value_flag and _has_agy_server_marker(args[i + 1:]):
            return "unknown"
        return "single"
    return "single"


def _classify_codex_cmd(cmdline: str | list[str] | None) -> str:
    """Classify a `codex` command line as `'shared'` (`codex app-server`), `'single'`, or `'unknown'`."""
    if isinstance(cmdline, list):
        extracted = _extract_cli_args(cmdline, ("codex", "codex.exe"))
    else:
        if not isinstance(cmdline, str) or not cmdline.strip() or not getattr(cmdline, "has_args", True):
            return "unknown"
        extracted = _extract_cli_args(cmdline, ("codex", "codex.exe"))
    if extracted is None:
        return "unknown"
    args, exact_argv = extracted
    i = 0
    saw_value_flag = False
    while i < len(args):
        tok = args[i]
        if tok == "--":
            return "single"
        if tok in _CODEX_VALUE_FLAGS:
            saw_value_flag = True
            i += 2
            continue
        if tok.startswith("-"):
            if "=" in tok and tok.split("=", 1)[0] in _CODEX_VALUE_FLAGS:
                saw_value_flag = True
            i += 1
            continue
        if tok == "app-server":
            return "shared"
        # Flattened `ps` output loses quotes inside value-flag args (e.g. `codex -C /Users/Some Body app-server`).
        if not exact_argv and saw_value_flag:
            for rem in args[i + 1:]:
                if rem == "--":
                    break
                if rem == "app-server":
                    return "unknown"
        return "single"
    return "single"


def is_shared_agy_server_cmd(cmdline: str | list[str] | None) -> bool:
    """True when `cmdline` is a shared `agy server` or `agy --hub` process serving multiple chats."""
    return _classify_agy_cmd(cmdline) == "shared"


def is_shared_codex_server_cmd(cmdline: str | list[str] | None) -> bool:
    """True when `cmdline` is a shared `codex app-server` process."""
    return _classify_codex_cmd(cmdline) == "shared"


def _read_proc_argv(pid: int) -> list[str] | None:
    """Read exact argv for `pid` without spawning subprocesses (`/proc/<pid>/cmdline` on Linux, `sysctl` on macOS)."""
    import sys
    if not pid or pid <= 1:
        return None
    if sys.platform == "darwin":
        try:
            argv, _env = oslayer.posix.darwin_proc_args_env(pid)
            return argv or None
        except Exception:
            return None
    try:
        raw = Path(f"/proc/{pid}/cmdline").read_bytes()
    except OSError:
        return None
    if not raw:
        return None
    if raw.endswith(b"\x00"):
        raw = raw[:-1]
    return [p.decode("utf-8", errors="replace") for p in raw.split(b"\x00")]


def _classify_pid_cmd(pid: int | None, cmd: str | None, classifier,
                      return_exact: bool = False):
    """Classify `pid` using exact kernel argv when available, falling back to flattened `cmd`."""
    if pid and pid > 1:
        argv = _read_proc_argv(pid)
        if argv:
            res = classifier(argv)
            if res != "unknown":
                return (res, True) if return_exact else res
    res = classifier(cmd)
    return (res, False) if return_exact else res


def _is_unambiguous_flat_server_cmd(cmdline: str | None, kind: str) -> bool:
    """True when a flattened `ps` string proves a dedicated server without preceding value flags or trailing prompt text."""
    if not isinstance(cmdline, str) or not cmdline.strip() or not getattr(cmdline, "has_args", True):
        return False
    names = ("agy", "agy.exe") if kind == "agy" else ("codex", "codex.exe")
    extracted = _extract_cli_args(cmdline, names)
    if extracted is None:
        return False
    args, _exact = extracted
    if kind == "agy":
        # Safe flattened forms: `agy server ...` or `agy --hub` / `agy -hub` with no preceding value flags (including `--flag=...`).
        for tok in args:
            if tok == "--":
                return False
            if _is_agy_hub_flag(tok):
                return True
            norm = _norm_go_flag(tok)
            flag_name = norm.split("=", 1)[0]
            if flag_name in _AGY_VALUE_FLAGS or flag_name in _AGY_OPTIONAL_VALUE_FLAGS or flag_name in _AGY_PROMPT_FLAGS:
                return False
            if tok.startswith("-"):
                continue
            return tok == "server"
        return False
    # Codex: `codex app-server [--flag ...]` with no preceding value flags (including `--flag=...`) and no non-option prompt words after `app-server`.
    for i, tok in enumerate(args):
        if tok == "--":
            return False
        if tok.split("=", 1)[0] in _CODEX_VALUE_FLAGS:
            return False
        if tok.startswith("-"):
            continue
        if tok != "app-server":
            return False
        # Verify trailing tokens are only known `app-server` options (reject e.g. `codex app-server --listen fails on startup`).
        rest = args[i + 1:]
        j = 0
        while j < len(rest):
            t = rest[j]
            if t in ("--listen", "-c", "--config"):
                if j + 1 >= len(rest):
                    return False
                j += 2
            elif t.startswith(("--listen=", "-c=", "--config=")) or t == "--analytics-default-enabled":
                j += 1
            else:
                return False
        return True
    return False


def _pid_cli_server_state(pid: int | None, classifier, procs=None, kind: str | None = None) -> str:
    """Inspect `pid`'s command line with `classifier`, returning `'shared'`, `'single'`, or `'unknown'`.

    When exact kernel argv is unavailable and `kind` is set (`'agy'` or `'codex'`), ambiguous flattened `ps`
    commands that could be prompt text or spaced flag values return `'unknown'` instead of `'shared'`.
    """
    def _from_flat(cmd) -> str:
        res = classifier(cmd)
        if res == "shared" and kind in ("agy", "codex") and not _is_unambiguous_flat_server_cmd(cmd, kind):
            return "unknown"
        return res

    if not pid or pid <= 1:
        return "unknown"
    if procs is not None:
        for p, _ppid, _age, cmd in procs:
            if p == pid:
                return _from_flat(cmd)
        return "unknown"
    import os
    import subprocess
    if os.name == "posix":
        argv = _read_proc_argv(pid)
        if argv:
            return classifier(argv)
        try:
            r = subprocess.run([oslayer.posix._ps_bin(), "-o", "args=", "-p", str(pid)],
                               capture_output=True, encoding="utf-8", errors="replace", timeout=1)
            if r.returncode == 0 and r.stdout.strip():
                return _from_flat(r.stdout)
        except (OSError, subprocess.SubprocessError, AttributeError):
            pass
    try:
        plist = oslayer.process_list()
    except Exception:
        plist = None
    if plist is not None:
        for p, _ppid, _age, cmd in plist:
            if p == pid:
                return _from_flat(cmd)
    return "unknown"


def _agy_pid_server_state(pid: int | None, procs=None, files_of=None, native_id: str | None = None) -> str:
    """Classify an `agy` PID as `'shared'` (dedicated server/hub), `'multi'` (multi-lock/switched TUI), `'single'`, or `'unknown'`."""
    state = _pid_cli_server_state(pid, _classify_agy_cmd, procs=procs, kind="agy")
    if state != "single" or not pid or pid <= 1:
        return state
    files_fn = oslayer.open_files if files_of is None else files_of
    try:
        paths = files_fn(pid)
    except Exception:
        paths = []
    if paths:
        lock_convs = {c for p in paths for c in (adapters.agy._lock_conv_from_path(p),) if c}
        if len(lock_convs) > 1 or (native_id and lock_convs and native_id not in lock_convs):
            return "multi"
    return "single"


def _codex_pid_server_state(pid: int | None, procs=None, files_of=None, native_id: str | None = None,
                            env=None) -> str:
    """Classify a `codex` PID as `'shared'` (`codex app-server`), `'multi'` (multi-thread/switched TUI), `'single'`, or `'unknown'`."""
    state = _pid_cli_server_state(pid, _classify_codex_cmd, procs=procs, kind="codex")
    if state != "single" or not pid or pid <= 1:
        return state
    files_fn = oslayer.open_files if files_of is None else files_of
    try:
        paths = files_fn(pid)
    except Exception:
        paths = []
    if paths:
        tids = {t for p in paths for t in (adapters.codex.rollout_thread_id(p, env=env),) if t}
        if len(tids) > 1 or (native_id and tids and native_id not in tids):
            return "multi"
    return "single"


def _is_shared_agy_pid(pid: int | None, procs=None) -> bool:
    """True when `pid` is a shared `agy server` / `agy --hub` process, or cannot be verified as single-chat."""
    return _agy_pid_server_state(pid, procs=procs) != "single"
def _is_herdr_comm(comm: str) -> bool:
    name = comm.lower()
    return name == "herdr" or name.startswith("herdr-") or name == "herdr.exe"


def _is_tmux_comm(comm: str) -> bool:
    name = comm.split(":", 1)[0].strip().lower()
    return name in ("tmux", "tmux.exe")


def _is_gui_term_comm(comm: str) -> bool:
    name = comm.replace("\\", "/").rsplit("/", 1)[-1].split(":", 1)[0].strip().lower()
    return (
        name == "iterm2"
        or name.startswith(("itermserver", "wezterm-mux-ser", "windowsterminal"))
        or name in ("wezterm", "wezterm-gui", "wezterm-gui.exe")
    )


def _mux_between_caller_and(anc_entries: list[tuple[int, str]], outer_pid: int | None, pred,
                            stop_pred=None) -> bool:
    """True when an ancestor matching `pred(comm)` sits at or closer to the caller than `outer_pid`."""
    saw = False
    for pid, comm in anc_entries:
        if stop_pred is not None and stop_pred(comm) and not pred(comm):
            return saw
        if pred(comm):
            saw = True
        if outer_pid is not None and pid == outer_pid:
            return saw
    return saw


def _herdr_between_caller_and(anc_entries: list[tuple[int, str]], outer_pid: int | None,
                              stop_at_tmux: bool = False) -> bool:
    """True when a Herdr ancestor sits at or closer to the caller than `outer_pid` (stopping at tmux if requested)."""
    return _mux_between_caller_and(
        anc_entries, outer_pid, _is_herdr_comm, stop_pred=_is_tmux_comm if stop_at_tmux else None
    )


def _tmux_between_caller_and(anc_entries: list[tuple[int, str]], outer_pid: int | None,
                             stop_at_herdr: bool = False) -> bool:
    """True when a tmux ancestor sits at or closer to the caller than `outer_pid` (stopping at Herdr if requested)."""
    return _mux_between_caller_and(
        anc_entries, outer_pid, _is_tmux_comm, stop_pred=_is_herdr_comm if stop_at_herdr else None
    )


def _resolve_herdr_caller_pane(sock_path: str, env_pane: str, ancestors: list[int] | None = None,
                               anc_complete: bool = True, rpc=None,
                               timeout: float | None = None,
                               *, owned_checked: bool = False) -> tuple[str, str | None, int | None]:
    """Verify or re-resolve the caller's current Herdr pane ID (handles moved, stale, and slow panes).

    Returns `(status, pane_id, matched_pid)`:
    - `("matched", pane_id, pid)`: live Herdr server confirmed the caller runs in `pane_id`.
    - `("unverifiable", env_pane, None)`: server unreachable, non-local, truncated ancestry, or
      `env_pane` returned no conclusive `shell_pid` while still listed in snapshot -> env fallback is safe.
    - `("miss", None, None)`: complete ancestry + complete server scan proved the caller is in NO pane
      of this Herdr server -> caller returns no slot (refuses equally inherited GUI terminal env) and
      clears a stale stored anchor when complete ancestry confirms no unresolved multiplexer ancestor.
    - `("unknown", None, None)`: `env_pane` was contradicted (another shell owns it or it is absent),
      but the scan for the moved pane was incomplete -> caller must NOT store stale `env_pane` AND
      must NOT fall through to a shared outer terminal slot.
    """
    import os
    import time
    is_win_cli = os.name == "nt"
    if timeout is None:
        timeout = 1.6 if is_win_cli else 0.8
    per_call_cap = 0.8 if is_win_cli else 0.4
    deadline = time.monotonic() + max(0.05, float(timeout))
    use_default_rpc = rpc is None
    if use_default_rpc:
        if not owned_checked:
            rem_acl = deadline - time.monotonic()
            if rem_acl <= 0 or not _herdr_owned_socket(sock_path, timeout=min(per_call_cap, rem_acl)):
                return "unverifiable", env_pane, None
        rpc = lambda sp, m, p, timeout=per_call_cap: herdr_socket_rpc(
            sp, m, p, timeout=timeout, return_error=True, owned_checked=True,
        )
    if ancestors is None:
        anc_entries, anc_complete = _caller_ancestry()
        ancestors = [p for p, _ in anc_entries]
    anc_index = {pid: idx for idx, pid in enumerate(ancestors)}
    if not anc_index:
        return "unverifiable", env_pane, None

    def _is_not_found_error(res: object) -> bool:
        if not isinstance(res, dict):
            return False
        err = res.get("_error") if isinstance(res.get("_error"), dict) else (
            res.get("error") if isinstance(res.get("error"), dict) else None
        )
        if not isinstance(err, dict):
            return False
        code = str(err.get("code") or "").lower()
        return code in ("pane_not_found", "workspace_not_found", "tab_not_found", "not_found")

    def _query_pane(pid_str: str) -> tuple[bool, bool, str, int | None]:
        """Return `(conclusive, not_found, actual_pane_id, matched_pid)`.

        Foreground PID matches are accepted, but a non-match is conclusive only when `shell_pid`
        is present (so a background agent with `shell_pid: null` is never treated as a verified miss).
        An explicit `pane_not_found` error from Herdr sets `not_found=True`.
        """
        rem = deadline - time.monotonic()
        if rem <= 0:
            return False, False, pid_str, None
        res = rpc(sock_path, "pane.process_info", {"pane_id": pid_str}, timeout=min(per_call_cap, rem))
        if _is_not_found_error(res):
            return True, True, pid_str, None
        info = res.get("process_info") if isinstance(res, dict) else None
        if not isinstance(info, dict):
            return False, False, pid_str, None
        ret_pane = _clean_slot(info.get("pane_id"))
        actual_pane = ret_pane if (ret_pane and not any(c.isspace() for c in ret_pane)) else pid_str
        pids = _herdr_info_pids(info)
        hits = [p for p in pids if p in anc_index]
        if hits:
            return True, False, actual_pane, min(hits, key=lambda p: anc_index[p])
        has_shell = _valid_pid(info.get("shell_pid")) is not None
        return has_shell, False, actual_pane, None

    env_conclusive, env_not_found, env_actual, hit = _query_pane(env_pane)
    if hit is not None:
        return "matched", env_actual, hit
    env_contradicted = env_not_found or (env_conclusive and anc_complete)

    rem = deadline - time.monotonic()
    if rem <= 0:
        return ("unknown", None, None) if env_contradicted else ("unverifiable", env_pane, None)
    snap_res = rpc(sock_path, "session.snapshot", {}, timeout=min(per_call_cap, rem))
    snap = snap_res.get("snapshot") if isinstance(snap_res, dict) else None
    panes = snap.get("panes") if isinstance(snap, dict) else None
    if not isinstance(panes, list):
        return ("unknown", None, None) if env_contradicted else ("unverifiable", env_pane, None)

    pane_ids: list[str] = []
    all_others_conclusive = True
    for p in panes:
        if not isinstance(p, dict):
            all_others_conclusive = False
            continue
        cand = _clean_slot(p.get("pane_id"))
        if not cand or any(c.isspace() for c in cand):
            all_others_conclusive = False
            continue
        pane_ids.append(cand)

    env_in_snapshot = (not env_not_found) and (env_pane in pane_ids)
    for cand in pane_ids:
        if cand == env_pane:
            continue
        ok, nf, actual_cand, hit = _query_pane(cand)
        if hit is not None:
            return "matched", actual_cand, hit
        if not ok or nf:
            all_others_conclusive = False

    if (not env_conclusive or not anc_complete) and env_in_snapshot:
        # `env_pane` still exists in Herdr and could not be conclusively disproven: keep env fallback.
        return "unverifiable", env_pane, None
    if anc_complete and all_others_conclusive and (env_conclusive or not env_in_snapshot):
        return "miss", None, None
    return "unknown", None, None


def _detect_term_slot_status(env=None, run_tmux=None, resolve_herdr=None, chain=None,
                             meta_out: dict | None = None) -> tuple[str | None, bool, bool]:
    """Detect `(term_slot, clear_anchor, unverified)` for the calling shell.

    `clear_anchor` is True when `term_slot` is None because the caller is provably not in a tracked terminal
    (plain untracked terminal or conclusively disproved tmux/Herdr env), so a re-joining session should clear any
    stale anchor. It is False when a multiplexer probe transiently failed, a moved-pane scan was incomplete,
    environment variables were stripped inside a tracked terminal, or the caller sits inside an unresolved inner
    multiplexer.
    `unverified` is True when `term_slot` comes from an unverified Herdr env fallback (RPC timeout/unreachable),
    so re-joining must not overwrite a conflicting verified anchor already saved on the node.
    """
    import os
    import subprocess
    env = os.environ if env is None else env

    anc_cache: tuple[list[tuple[int, str]], bool] | None = None

    def _ancestry() -> tuple[list[tuple[int, str]], bool]:
        nonlocal anc_cache
        if anc_cache is None:
            anc_cache = _caller_ancestry(chain=chain)
        return anc_cache

    tmux_slot, tmux_pid, tmux_failed, tmux_disproved = None, None, False, False
    if env.get("TMUX") and env.get("TMUX_PANE"):
        pane = env["TMUX_PANE"]
        try:
            if run_tmux is not None:
                out = run_tmux(pane)
                if isinstance(out, tuple) and len(out) == 2:
                    tmux_pid, out = _valid_pid(out[0]), out[1]
            else:
                tmux_bin = oslayer.which("tmux") or "tmux"
                r = subprocess.run(
                    [tmux_bin, "-u", "display-message", "-p", "-t", pane,
                     "#{pane_pid} #{session_name}:#{window_index}.#{pane_index}"],
                    capture_output=True, encoding="utf-8", errors="replace", timeout=2,
                )
                raw = r.stdout.strip() if r.returncode == 0 else ""
                parts = raw.split(None, 1)
                if len(parts) == 2 and parts[0].isdigit():
                    tmux_pid, out = int(parts[0]), parts[1]
                else:
                    out = None  # missing target (e.g. closed pane -> " :.") or malformed output
        except (OSError, subprocess.SubprocessError):
            out = None
        cleaned = _clean_slot(out)
        if not cleaned:
            tmux_failed = True
        else:
            if tmux_pid is not None:
                anc_entries, complete = _ancestry()
                if complete and not any(p == tmux_pid for p, _ in anc_entries):
                    # Complete ancestry proves TMUX_PANE is not our pane. Mark `tmux_failed=True` so
                    # the inner-tmux boundary check below still blocks shared outer slots if the caller
                    # actually sits beneath an inner tmux server, while allowing detached Herdr panes.
                    cleaned = None
                    tmux_failed = True
                    tmux_disproved = True
            if cleaned:
                tmux_slot = f"tmux:{cleaned}"

    herdr_slot, herdr_pid, herdr_status = None, None, "miss"
    herdr_pane = _clean_slot(env.get("HERDR_PANE_ID") or env.get("HERDR_PANE"))
    herdr_sock = env.get("HERDR_SOCKET_PATH")
    herdr_env_present = bool(herdr_pane and not any(c.isspace() for c in herdr_pane))
    if herdr_env_present and herdr_sock:
        resolved_pane: str | None = herdr_pane
        herdr_status = "unverifiable"
        if resolve_herdr is not None:
            resolved = resolve_herdr(herdr_sock, herdr_pane)
            if resolved is None:
                herdr_status, resolved_pane = "miss", None
            elif isinstance(resolved, tuple) and len(resolved) == 3:
                herdr_status = str(resolved[0])
                resolved_pane = _clean_slot(resolved[1]) if resolved[1] is not None else None
                herdr_pid = _valid_pid(resolved[2])
            elif isinstance(resolved, tuple) and len(resolved) == 2:
                resolved_pane = _clean_slot(resolved[0]) if resolved[0] is not None else None
                herdr_pid = _valid_pid(resolved[1])
                herdr_status = "matched" if (resolved_pane and herdr_pid is not None) else (
                    "unverifiable" if resolved_pane else "miss"
                )
            elif isinstance(resolved, str):
                resolved_pane = _clean_slot(resolved)
                herdr_status = "unverifiable" if resolved_pane else "miss"
        else:
            herdr_sock_owned = _herdr_owned_socket(herdr_sock, timeout=0.8 if os.name == "nt" else 0.4)
            if meta_out is not None:
                meta_out["herdr_socket_owned"] = herdr_sock_owned
            if herdr_sock_owned:
                anc_entries, complete = _ancestry()
                herdr_status, resolved_pane, herdr_pid = _resolve_herdr_caller_pane(
                    herdr_sock, herdr_pane, ancestors=[p for p, _ in anc_entries],
                    anc_complete=complete, owned_checked=True,
                )
            else:
                herdr_status, resolved_pane, herdr_pid = "unverifiable", herdr_pane, None
        if resolved_pane:
            herdr_slot = format_herdr_slot(resolved_pane, socket_path=herdr_sock)

    def _record_inconclusive() -> None:
        if meta_out is None:
            return
        inc: list[str] = []
        if herdr_status == "unknown" and herdr_sock:
            hsid = herdr_server_id(herdr_sock)
            if hsid:
                inc.append(f"herdr:{hsid}:")
        if tmux_failed and not tmux_disproved:
            inc.append("tmux:")
        if inc:
            meta_out["term_slot_inconclusive"] = inc

    if tmux_slot:
        anc_entries, complete = _ancestry()
        if herdr_status in ("matched", "unverifiable", "unknown"):
            anc_idx = {pid: idx for idx, (pid, _c) in enumerate(anc_entries)}
            t_idx = anc_idx.get(tmux_pid) if tmux_pid is not None else None
            h_idx = anc_idx.get(herdr_pid) if herdr_pid is not None else None
            if herdr_slot and h_idx is not None and (t_idx is None or h_idx < t_idx):
                if _tmux_between_caller_and(anc_entries, herdr_pid) or _herdr_between_caller_and(anc_entries, herdr_pid):
                    # Unresolved inner tmux or inner Herdr sits between caller and matched Herdr pane.
                    return None, False, False
                return herdr_slot, False, False
        if _herdr_between_caller_and(anc_entries, tmux_pid, stop_at_tmux=(tmux_pid is None)):
            # Herdr is the inner multiplexer inside tmux: do not fall back to the shared outer tmux pane.
            if (herdr_status == "unverifiable" and herdr_slot
                    and not _tmux_between_caller_and(anc_entries, herdr_pid, stop_at_herdr=(herdr_pid is None))):
                return herdr_slot, False, True
            _record_inconclusive()
            return None, False, False
        if tmux_pid is not None and (complete or any(p == tmux_pid for p, _ in anc_entries)):
            if _tmux_between_caller_and(anc_entries, tmux_pid):
                # Unresolved inner tmux sits between caller and outer tmux pane.
                return None, False, False
        tmux_unverified = bool(
            os.name == "posix"
            and tmux_pid is not None
            and not complete
            and not any(p == tmux_pid for p, _ in anc_entries)
        )
        if meta_out is not None and tmux_pid is not None:
            meta_out["tmux_pane_pid"] = tmux_pid
        return tmux_slot, False, tmux_unverified
    if tmux_failed:
        anc_entries, complete = _ancestry()
        if _tmux_between_caller_and(anc_entries, herdr_pid, stop_at_herdr=(herdr_slot is not None and herdr_pid is None)):
            # Unresolved inner tmux sits closer than any Herdr/outer terminal: do not fall back to a shared outer slot.
            _record_inconclusive()
            return None, False, False
        if not complete and herdr_pid is None:
            # Cannot prove no inner tmux when ancestry is incomplete and Herdr was not PID-matched.
            _record_inconclusive()
            return None, False, False
    if herdr_slot:
        anc_entries, complete = _ancestry()
        if _tmux_between_caller_and(anc_entries, herdr_pid, stop_at_herdr=(herdr_pid is None)):
            # Caller sits beneath an inner tmux server even when TMUX env was cleared or Herdr socket is down.
            return None, False, False
        if herdr_pid is not None and (complete or any(p == herdr_pid for p, _ in anc_entries)):
            if _herdr_between_caller_and(anc_entries, herdr_pid):
                # Unresolved inner Herdr server sits between caller and matched outer Herdr pane.
                return None, False, False
        return herdr_slot, False, (herdr_status == "unverifiable")
    if herdr_status == "unknown" or tmux_failed or herdr_env_present:
        # A multiplexer variable was present and failed, was disproved, or had an incomplete moved-pane scan:
        # do not fall through to an equally inherited GUI terminal ID (`ITERM_SESSION_ID` / `WEZTERM_PANE` / `WT_SESSION`).
        # Clear any stale stored anchor only when the mux env was conclusively disproved and no unresolved mux
        # ancestor sits above the caller (e.g. stripped TMUX inside tmux alongside inherited Herdr vars).
        herdr_disproved = bool(herdr_env_present and herdr_sock and herdr_status == "miss")
        clear = bool(herdr_disproved or (tmux_disproved and not herdr_env_present))
        if clear:
            anc_entries, complete = _ancestry()
            if not complete or any(_is_tmux_comm(c) or _is_herdr_comm(c) for _p, c in anc_entries):
                clear = False
        if not clear:
            _record_inconclusive()
        return None, clear, False

    iterm = env.get("ITERM_SESSION_ID")
    wez_pane = _clean_slot(env.get("WEZTERM_PANE"))
    wt = _clean_slot(env.get("WT_SESSION"))
    partial_mux_env = bool(env.get("TMUX") or env.get("TMUX_PANE") or env.get("HERDR_SOCKET_PATH") or env.get("HERDR_ENV"))
    anc_for_gui: list[tuple[int, str]] | None = None
    if iterm or wez_pane or wt:
        # Before falling back to a GUI terminal tab/window, verify caller does not sit inside an unresolved
        # tmux or Herdr multiplexer (or partial mux env with truncated ancestry).
        anc_for_gui, complete = _ancestry()
        if any(_is_tmux_comm(c) or _is_herdr_comm(c) for _p, c in anc_for_gui):
            return None, False, False
        if partial_mux_env and not complete:
            return None, False, False
    term_prog = (env.get("TERM_PROGRAM") or "").strip().lower()
    in_ide_env = bool(env.get("VSCODE_PID") or env.get("VSCODE_IPC_HOOK_CLI") or env.get("CURSOR_TRACE_ID"))
    gui_in_anc = bool(anc_for_gui and any(_is_gui_term_comm(c) for _p, c in anc_for_gui))
    gui_contradicted = False
    if iterm:
        if (term_prog and term_prog != "iterm.app") or (in_ide_env and not gui_in_anc):
            gui_contradicted = True
        else:
            uid = iterm.split(":", 1)[1] if ":" in iterm else iterm
            cleaned = _clean_slot(uid)
            if cleaned:
                return f"iterm:{cleaned}", False, False
    if wez_pane:
        if (term_prog and term_prog != "wezterm") or (in_ide_env and not gui_in_anc):
            gui_contradicted = True
        else:
            import re
            wez_sock = env.get("WEZTERM_UNIX_SOCKET") or ""
            m = re.search(r"gui-sock-(\d+)", wez_sock)
            return (f"wezterm:{m.group(1)}:{wez_pane}" if m else f"wezterm:{wez_pane}"), False, False
    if wt:
        if (in_ide_env and not gui_in_anc) or (term_prog and term_prog not in ("windows terminal", "windowsterminal")):
            gui_contradicted = True
        else:
            return f"wt:{wt}", False, False
    if gui_contradicted:
        anc_entries, complete = _ancestry()
        in_tracked_term = any(
            _is_tmux_comm(c) or _is_herdr_comm(c) or _is_gui_term_comm(c)
            for _p, c in anc_entries
        )
        return None, bool(complete and not in_tracked_term), False
    # No tracked terminal env vars: clear a stale anchor only when complete ancestry confirms no tracked terminal
    # (so stripped env vars inside tmux/Herdr/iTerm2/WezTerm/WT, e.g. Codex shell_environment_policy, keep their anchor).
    anc_entries, complete = _ancestry()
    in_tracked_term = any(
        _is_tmux_comm(c) or _is_herdr_comm(c) or _is_gui_term_comm(c)
        for _p, c in anc_entries
    )
    return None, bool(complete and not in_tracked_term), False


def detect_term_slot(env=None, run_tmux=None, resolve_herdr=None, chain=None) -> str | None:
    """Stable terminal anchor of the calling shell (DESIGN.md 13.1), or None.

    tmux: `tmux:<session>:<window_index>.<pane_index>` (survives tmux-resurrect; `%pane_id` does not).
    herdr: `herdr:<server_id>:<pane_id>` (pane IDs like `w1:p1` survive herdr server restarts).
    iTerm2: `iterm:<UUID>` (the UUID after `:` in ITERM_SESSION_ID, preserved across logout/reboot restore).
    When both tmux and herdr are present, chooses the nearest multiplexer in process ancestry.
    """
    slot, _clear, _unv = _detect_term_slot_status(env=env, run_tmux=run_tmux, resolve_herdr=resolve_herdr, chain=chain)
    return slot


def attach_term_slot(ident: dict, env=None, chain=None) -> dict:
    """Attach detected `term_slot` (or `clear_term_slot` / `term_slot_unverified` / `herdr_socket`) to `ident`."""
    import os
    meta: dict = {}
    slot, clear_anchor, unverified = _detect_term_slot_status(env, chain=chain, meta_out=meta)
    if slot:
        out = {**ident, "term_slot": slot}
        if unverified:
            out["term_slot_unverified"] = True
        if slot.startswith("tmux:") and "tmux_pane_pid" in meta:
            out["tmux_pane_pid"] = meta["tmux_pane_pid"]
        if slot.startswith("herdr:"):
            e = os.environ if env is None else env
            hsock = (e.get("HERDR_SOCKET_PATH") or "").strip()
            if hsock:
                owned = meta["herdr_socket_owned"] if "herdr_socket_owned" in meta else _herdr_owned_socket(hsock)
                if owned:
                    out["herdr_socket"] = os.path.abspath(hsock)
        return out
    if clear_anchor:
        return {**ident, "clear_term_slot": True}
    if meta.get("term_slot_inconclusive"):
        return {**ident, "term_slot_inconclusive": meta["term_slot_inconclusive"]}
    return ident


def attach_term_slot_safe(ident: dict, pid: int | None = None, env=None, chain=None) -> dict:
    """Attach `term_slot` with the same shared-host agy/codex guards as `shell_identity`."""
    if "term_slot" in ident:
        return ident
    kind = ident.get("kind")
    if pid is None:
        try:
            _, pid = adapters.shell_session(chain)
        except Exception:
            pid = None
    if kind == "agy":
        if not pid:
            return ident
        agy_state = _agy_pid_server_state(pid, native_id=ident.get("native_id"))
        if agy_state == "shared":
            return {**ident, "clear_term_slot": True}
        if agy_state != "single":
            return ident
    elif kind == "codex":
        if not pid:
            return ident
        codex_state = _codex_pid_server_state(pid, native_id=ident.get("native_id"), env=env)
        if codex_state == "shared":
            return {**ident, "clear_term_slot": True}
        if codex_state != "single":
            return ident
    return attach_term_slot(ident, env=env, chain=chain)


def shell_identity(bus: Bus, env=None, chain=None, allow_subagent: bool = False,
                   with_slot: bool = True) -> dict:
    """The agent session that runs this shell command (`bus join`, `bus lead`, `bus whoami`)."""
    kind, pid = adapters.shell_session(chain)
    ident = adapters.get(kind).shell_identity(bus, pid, env, allow_subagent)
    if with_slot and "term_slot" not in ident:
        if kind == "agy":
            agy_state = _agy_pid_server_state(pid, native_id=ident.get("native_id"))
            if agy_state == "shared":
                return {**ident, "clear_term_slot": True}
            if agy_state != "single":
                return ident
        elif kind == "codex":
            codex_state = _codex_pid_server_state(pid, native_id=ident.get("native_id"), env=env)
            if codex_state == "shared":
                return {**ident, "clear_term_slot": True}
            if codex_state != "single":
                return ident
        ident = attach_term_slot(ident, env=env, chain=chain)
    return ident


AGENT_SHELL_ENV = (
    "CLAUDECODE",
    "CLAUDE_CODE_ENTRYPOINT",
    "CODEX_THREAD_ID",
    "CODEX_SANDBOX",
    "ANTIGRAVITY_CONVERSATION_ID",
    "ANTIGRAVITY_LS_ADDRESS",
)


def in_agent_shell(env=None, chain=None) -> bool:
    """True when this command runs inside an agent session's shell, or when detection is inconclusive."""
    import os
    env = os.environ if env is None else env
    if any(env.get(k) for k in AGENT_SHELL_ENV):
        return True
    chain = oslayer.parent_chain() if chain is None else chain
    if not chain:
        return True  # fail closed when parent processes cannot be inspected
    for _, comm in chain:
        if comm.rsplit("/", 1)[-1].lower() in ("claude", "codex", "agy", "antigravity"):
            return True
    try:
        adapters.shell_session(chain)
    except BusError:
        return False
    return True


def shell_native(env=None, chain=None) -> tuple[str, str] | None:
    """(kind, native id) of the agent session that runs this command, read only (no agy token write), or
    None outside an agent session. For the CLI's default sender."""
    import os
    env = os.environ if env is None else env
    try:
        kind, pid = adapters.shell_session(chain)
    except BusError:
        return None
    if kind == "claude":
        e = adapters.claude.entry_for_pid(pid)
        native = e.get("sessionId") if e else None
    elif kind == "codex":
        native = env.get(adapters.codex.THREAD_VAR)
    else:
        native = env.get("ANTIGRAVITY_CONVERSATION_ID")
    return (kind, native) if native else None


def native_address_of(bus: Bus, address: str) -> tuple[str, str | None]:
    """(kind, native id) of a native address; the id is None when it cannot be known now (a Claude name
    with no live session)."""
    kind, target = split_address(address)
    return kind, adapters.get(kind).native_of(bus, target)


def detect_identity(agent: str, bus: Bus | None = None) -> str | None:
    """The calling session's address, or None when it cannot be known (adapters/<agent>.identity)."""
    adapter = adapters.ADAPTERS.get(agent)
    return adapter.identity(bus) if adapter else None


def queue_message(bus: Bus, sender: str, recipient: str, text: str, task_id=None, cut: bool = False,
                  state: str = "queued", expected_native: str | None = None,
                  task_ref: str | None = None, urgent: bool = True,
                  wake_after: float | None = None, notice: bool = False) -> dict:
    """Record a message (state 'queued' or 'passive'), with no delivery yet. Can run inside bus.tx().

    cut=True: shorten the text to fit the message limit. Used for notices that the bus makes after a
    change (a long note must not make the notice fail after the task already changed).

    The limit (MAX_MESSAGE_CHARS) is on the text. The `[bus from ...]` header comes on top of it, so a
    text of exactly the limit is accepted (README: bus_send takes up to 4096 characters).
    """
    check_address(recipient)
    head = f"{header(sender, task_ref or task_id)} "
    if len(text) > MAX_MESSAGE_CHARS:
        if not cut:
            raise BusError(f"message too long ({len(text)} > {MAX_MESSAGE_CHARS} chars): put it in a task report")
        text = text[:MAX_MESSAGE_CHARS - len(CUT_MARK)] + CUT_MARK
    return bus.add_message(sender, recipient, head + text, task_id, limit=MAX_MESSAGE_CHARS + len(head),
                           state=state, expected_native=expected_native, task_ref=task_ref,
                           urgent=urgent, wake_after=wake_after, notice=notice)


def attempt(bus: Bus, m: dict, deliver=None) -> dict:
    """One delivery attempt of a queued message. Claims the attempt first (Bus.claim_attempt), so a copy
    that is out of date (acked, delivered, or tried by another process since it was read) is not sent.
    A failed attempt leaves the message 'queued' with the error: the sweep tries it again, then bounces it.
    `deliver(recipient, body, sender)` can be replaced in tests.
    """
    if not bus.claim_attempt(m):
        return bus.message(m["id"])
    retry = m["attempts"] > 0
    with bus.tx():
        m = bus.message(m["id"])  # atomic with node lookup so concurrent rename_node() cannot split them
        if m is None or m["state"] != "queued":
            return m
        exp_native = m.get("expected_native")
        if exp_native and is_node(m["recipient"]):
            node = bus.node(m["recipient"][1:])
            if node is None:
                err = f"no node {m['recipient']}"
                bus.db.execute("UPDATE messages SET attempts = MAX(0, attempts - 1), error = ? WHERE id = ?",
                               (err, m["id"]))
                return bus.message(m["id"])
            if f"{node['kind']}:{node['native_id']}" != exp_native:
                err = f"{m['recipient']} now belongs to another session"
                bus.mark_bounced(m["id"], err)
                bus.log("deliver", id=m["id"], to=m["recipient"], ok=False, retry=retry, error=err)
                return bus.message(m["id"])
    tref = m.get("task_ref") or m["task_id"]
    fn = deliver or (lambda r, b, s: deliver_raw(bus, r, b, s, msg_id=m["id"], task_id=tref,
                                                 expected_native=exp_native))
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


def batch_pointer_text(senders: list[str], recipient: str, msg_ids: list[str],
                       task_refs: list[str], *, include_me_hint: bool = True) -> str:
    """Pointer-mode coalesced wake text: contains only counts, IDs, and addresses (never user text)."""
    sender_lbl = senders[0] if len(senders) == 1 else "bus"
    head = header(sender_lbl, task_refs[0] if len(task_refs) == 1 else None)
    t_part = f" (tasks {', '.join(task_refs[:6])})" if len(task_refs) > 1 else ""
    tail = (
        f" Your address is {recipient}: pass it as `me` if a tool shows you as unknown."
        if include_me_hint
        else f" Your address is {recipient}."
    )
    return (
        f"{head} {len(msg_ids)} messages wait for you on agent-bus{t_part}. "
        f"Call bus_inbox(ack=true) to read and ack them, then do what they ask.{tail}"
    )


def coalesced_wake_body(msgs: list[dict], recipient: str, *, include_me_hint: bool = True) -> tuple[str, str]:
    """Build `(combined_body, batch_sender)` for a coalesced wake of 2+ messages to `recipient`."""
    senders = list(dict.fromkeys(m["sender"] for m in msgs))
    batch_sender = senders[0] if len(senders) == 1 else "bus"
    trefs = list(dict.fromkeys(
        str(m.get("task_ref") or m["task_id"])
        for m in msgs
        if (m.get("task_ref") or m["task_id"]) is not None
    ))
    prefix = (
        f"[bus from {batch_sender}] {len(msgs)} coalesced messages wait in your inbox "
        f"(call bus_inbox(ack=true) to ack all):\n"
    )
    joined = "\n---\n".join(m["body"] for m in msgs)
    if len(prefix) + len(joined) <= MAX_MESSAGE_CHARS:
        return prefix + joined, batch_sender
    return (
        batch_pointer_text(
            senders, recipient, [m["id"] for m in msgs], trefs, include_me_hint=include_me_hint,
        ),
        batch_sender,
    )


def deliver_batch_raw(bus: Bus, recipient: str, msgs: list[dict],
                      resolved_target: tuple[str, str] | None = None) -> str:
    """Deliver a coalesced wake of 2+ unbound messages to `recipient` via its CLI adapter."""
    if resolved_target is not None:
        t_kind, t_native = resolved_target
        needs_me = t_kind != "claude"
        adapter = adapters.get(t_kind)
    else:
        needs_me = recipient_needs_me(bus, recipient)
        node = resolve_node(bus, recipient) if is_node(recipient) else None
        t_native = node["native_id"] if node else None
        adapter = adapters.get(node["kind"] if node else split_address(recipient)[0])
    senders = list(dict.fromkeys(m["sender"] for m in msgs))
    trefs = list(dict.fromkeys(
        str(m.get("task_ref") or m["task_id"])
        for m in msgs
        if (m.get("task_ref") or m["task_id"]) is not None
    ))
    pointer_mode = bool(adapter.ARGV_TEXT and (bus.settings.argv_text == "pointer"))
    if pointer_mode:
        text = batch_pointer_text(
            senders, recipient, [m["id"] for m in msgs], trefs, include_me_hint=needs_me,
        )
        batch_sender = senders[0] if len(senders) == 1 else "bus"
    else:
        text, batch_sender = coalesced_wake_body(msgs, recipient, include_me_hint=needs_me)
    if t_native is not None:
        return adapter.send_native(bus, t_native, text, batch_sender)
    return adapter.send(bus, split_address(recipient)[1], text, batch_sender)


def deliver_coalesced_list(bus: Bus, msgs: list[dict], deliver=None, gate=None) -> list[dict]:
    """Deliver a list of newly-queued messages, coalescing 2+ unbound non-urgent messages per recipient."""
    out: list[dict] = []
    batch_enabled = float(bus.settings.wake_batch_s) > 0
    grouped_nonurgent: dict[str, list[dict]] = {}
    ordered_items: list[tuple[str, object]] = []
    for m in msgs:
        if batch_enabled and not m.get("expected_native") and not m.get("urgent", 1):
            rcpt = m["recipient"]
            if rcpt not in grouped_nonurgent:
                grouped_nonurgent[rcpt] = []
                ordered_items.append(("batch", rcpt))
            grouped_nonurgent[rcpt].append(m)
        else:
            ordered_items.append(("single", m))
    for kind, item in ordered_items:
        if gate is not None and not gate():
            bus.log("pull_deliver_stopped", why="lock lost")
            break
        if kind == "single":
            out.append(attempt(bus, item, deliver))
        else:
            rcpt = item
            group = grouped_nonurgent[rcpt]
            if len(group) == 1:
                out.append(attempt(bus, group[0], deliver))
                continue
            claimed, target_native = bus.claim_batch_attempts(group, with_target=True)
            if not claimed:
                continue
            if len(claimed) == 1:
                out.append(_deliver_already_claimed_single(bus, claimed[0], deliver, resolved_target=target_native))
                continue
            mids = [x["id"] for x in claimed]
            try:
                if deliver is not None:
                    include_me = (target_native[0] != "claude") if target_native else recipient_needs_me(bus, rcpt)
                    body, batch_sender = coalesced_wake_body(
                        claimed, rcpt, include_me_hint=include_me,
                    )
                    deliver(rcpt, body, batch_sender)
                else:
                    deliver_batch_raw(bus, rcpt, claimed, resolved_target=target_native)
            except Exception as e:
                try:
                    bus.mark_failed_many(mids, str(e))
                except sqlite3.Error:
                    pass
                bus.log("deliver_batch", ids=mids, to=rcpt, count=len(mids), ok=False, error=str(e)[:300])
                continue
            for _ in range(3):
                try:
                    bus.mark_delivered_many(mids)
                    bus.log("deliver_batch", ids=mids, to=rcpt, count=len(mids), ok=True)
                    break
                except sqlite3.OperationalError as e:
                    err = e
            else:
                bus.log("delivered_not_saved", ids=mids, to=rcpt, error=str(err)[:200])
            out.extend(bus.message(mid) for mid in mids)
    return out


def _deliver_already_claimed_single(bus: Bus, row: dict, deliver=None,
                                    resolved_target: tuple[str, str] | None = None) -> dict:
    """Deliver a single message whose attempt counter was already claimed by `claim_batch_attempts`."""
    tref = row.get("task_ref") or row["task_id"]
    if deliver is not None:
        fn = deliver
    elif resolved_target is not None:
        t_kind, t_native = resolved_target
        adapter = adapters.get(t_kind)
        use_ptr = bool(adapter.ARGV_TEXT and (bus.settings.argv_text == "pointer"))
        txt = (
            pointer_text(row["sender"], row["recipient"], row["id"], tref,
                         action=pointer_kind(row["body"], tref), include_me_hint=(t_kind != "claude"))
            if use_ptr else row["body"]
        )
        fn = lambda _rcpt, _body, snd: adapter.send_native(bus, t_native, txt, snd)
    else:
        fn = (
            lambda rcpt, body, snd: deliver_raw(
                bus, rcpt, body, snd, msg_id=row["id"], task_id=tref,
                expected_native=row.get("expected_native"),
            )
        )
    try:
        fn(row["recipient"], row["body"], row["sender"])
    except Exception as e:
        try:
            bus.mark_failed_attempt(row["id"], str(e))
        except sqlite3.Error:
            pass
        bus.log("deliver", id=row["id"], to=row["recipient"], ok=False, retry=row["attempts"] > 1, error=str(e)[:300])
        return bus.message(row["id"])
    for _ in range(3):
        try:
            bus.mark_delivered(row["id"])
            bus.log("deliver", id=row["id"], to=row["recipient"], ok=True, retry=row["attempts"] > 1)
            break
        except sqlite3.OperationalError as e:
            err = e
    else:
        bus.log("delivered_not_saved", id=row["id"], to=row["recipient"], error=str(err)[:200])
    return bus.message(row["id"])


def flush_wake_batches(bus: Bus, deliver=None, *, recipient: str | None = None,
                       force: bool = False, gate=None) -> list[dict]:
    """Flush due quiet-window wake batches, coalescing 2+ queued messages per recipient into one wake."""
    batches = bus.due_wake_batches(recipient=recipient, force=force)
    results: list[dict] = []
    for rcpt, msgs in batches.items():
        if gate is not None and not gate():
            bus.log("wake_batch_stopped", why="lock lost", to=rcpt)
            break
        if len(msgs) == 1:
            r = attempt(bus, msgs[0], deliver)
            results.append({"recipient": rcpt, "count": 1, "ids": [msgs[0]["id"]], "state": r["state"]})
            continue
        claimed, target_native = bus.claim_batch_attempts(msgs, with_target=True)
        if not claimed:
            continue
        if len(claimed) == 1:
            r = _deliver_already_claimed_single(bus, claimed[0], deliver, resolved_target=target_native)
            results.append({"recipient": rcpt, "count": 1, "ids": [claimed[0]["id"]], "state": r["state"]})
            continue
        mids = [m["id"] for m in claimed]
        try:
            if deliver is not None:
                include_me = (target_native[0] != "claude") if target_native else recipient_needs_me(bus, rcpt)
                body, batch_sender = coalesced_wake_body(
                    claimed, rcpt, include_me_hint=include_me,
                )
                deliver(rcpt, body, batch_sender)
            else:
                deliver_batch_raw(bus, rcpt, claimed, resolved_target=target_native)
        except Exception as e:
            try:
                bus.mark_failed_many(mids, str(e))
            except sqlite3.Error:
                pass
            bus.log("deliver_batch", ids=mids, to=rcpt, count=len(mids), ok=False, error=str(e)[:300])
            results.append({"recipient": rcpt, "count": len(mids), "ids": mids, "state": "queued"})
            continue
        for _ in range(3):
            try:
                bus.mark_delivered_many(mids)
                bus.log("deliver_batch", ids=mids, to=rcpt, count=len(mids), ok=True)
                break
            except sqlite3.OperationalError as e:
                err = e
        else:
            bus.log("delivered_not_saved", ids=mids, to=rcpt, error=str(err)[:200])
        results.append({"recipient": rcpt, "count": len(mids), "ids": mids, "state": "delivered"})
    return results

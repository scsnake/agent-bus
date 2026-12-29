"""An MCP server that takes over newly installed code by itself (DESIGN.md 16).

The server replaces its own process (`execv`): the process id, stdin and stdout stay, so the CLI that started
it sees no break and the session needs no reconnect. Only between two requests, and only when:

  1. the installed files differ from the ones this server started with, and did not change for SETTLE seconds
     (an install replaces them one by one);
  2. the new code starts: `<the same command> --refreshed T --check` makes a server and prints READY, and the
     files are still the same after it. An older version does not know these options, so a downgrade keeps the
     running code;
  3. no sweep runs in the timer thread.

What the new process must know goes through an unlinked temporary file: the bytes read from stdin that no
request used yet, and what the client knows. `--refreshed` is in the command line because the start time that
`ps` shows does not change (servers.mcp_servers reads it). Not on Windows: execv starts a second process there.
"""
import base64
import hashlib
import json
import os
import queue
import select
import subprocess
import sys
import tempfile
import threading
import time

from . import servers

IDLE = 15  # seconds (x2 = 30 s idle select poll in production)
SETTLE = 2
RETRY = 600  # seconds until the same new code is tried again after it failed to start
CHECK_TIMEOUT = 15
READY = "agent-bus-mcp: ready"  # exit code 0 alone is no proof: an empty module also ends with 0


def available() -> bool:
    return os.name == "posix" and os.environ.get("AGENT_BUS_REFRESH", "1") != "0"


def tools_hash(tools: list[dict]) -> str:
    return hashlib.sha256(json.dumps(tools, sort_keys=True).encode()).hexdigest()


def _package_parent() -> str:
    from pathlib import Path
    return str(Path(__file__).resolve().parent.parent)


def _package_env(base_env: dict | None = None) -> dict:
    """Ensure `-P` child checks/reloads still resolve this `agent_bus` package root without importing CWD."""
    env_out = dict(os.environ if base_env is None else base_env)
    pkg_parent = _package_parent()
    cur_pp = env_out.get("PYTHONPATH", "")
    parts = [p for p in cur_pp.split(os.pathsep) if p and p != pkg_parent]
    ordered = [pkg_parent, *parts] if base_env is None else [*parts, pkg_parent]
    env_out["PYTHONPATH"] = os.pathsep.join(ordered)
    return env_out


def prepare_exec_env() -> None:
    """Set `PYTHONPATH` in the current process immediately before `os.execv` with `-P`."""
    os.environ["PYTHONPATH"] = _package_env()["PYTHONPATH"]


def program() -> list[str]:
    """The command of this process without the arguments of agent-bus-mcp: the interpreter, its options, and the
    entry point script or `-m agent_bus.mcp_server` (inserting `-P` when `-m` is used so CWD cannot shadow stdlib)."""
    prog = [sys.executable, *sys.orig_argv[1:len(sys.orig_argv) - len(sys.argv) + 1]]
    if "-m" in prog[1:4] and "-P" not in prog[1:4]:
        prog.insert(1, "-P")
    return prog


def read_state(fd: int | None) -> dict:
    """What the process before the refresh left. Never raises: a server without it still works."""
    if fd is None:
        return {}
    try:
        with os.fdopen(fd, "rb") as f:
            d = json.loads(f.read())
        return {"rest": base64.b64decode(d.get("rest") or ""), "tools": d.get("tools"),
                "initialized": d.get("initialized") is True}
    except (OSError, ValueError, TypeError, AttributeError):
        return {}


class Refresher:
    def __init__(self, server, state: dict | None = None, fd: int = 0, clock=time.monotonic):
        state = state or {}
        self.server, self.fd, self.clock = server, fd, clock
        self.buf: bytes = state.get("rest") or b""
        self.initialized = bool(state.get("initialized"))
        self.client_tools = state.get("tools")  # the tool list before the refresh
        self.loaded = servers.fingerprint()
        self.seen: tuple | None = None  # (new fingerprint, when it was first seen)
        self.failed: tuple | None = None  # (fingerprint that did not start, when)

    def news(self, tools: list[dict]) -> dict | None:
        """The notification for the client after a refresh, when the tool list is another one now."""
        if self.initialized and self.client_tools and self.client_tools != tools_hash(tools):
            return {"jsonrpc": "2.0", "method": "notifications/tools/list_changed"}
        return None

    def lines(self):
        """The lines of stdin. Reads the descriptor itself: a Python stream can hide lines that it read ahead,
        and they would be lost in a refresh."""
        while True:
            while b"\n" not in self.buf:
                idle_wait = (IDLE * 2) if IDLE >= 1 else IDLE
                if not select.select([self.fd], [], [], SETTLE if self.seen else idle_wait)[0]:
                    if os.name == "posix" and os.getppid() == 1:
                        return
                    self.step()
                    continue
                data = os.read(self.fd, 65536)
                if not data:
                    if self.buf.strip():
                        yield self.buf
                    return
                self.buf += data
            self.step()  # the request is still in buf: the new code answers it
            line, self.buf = self.buf.split(b"\n", 1)
            yield line

    def due(self) -> bool:
        now, new = self.clock(), servers.fingerprint()
        if new is None or new == self.loaded or (self.failed and self.failed[0] == new
                                                 and now - self.failed[1] < RETRY):
            self.seen = None
            return False
        if self.seen is None or self.seen[0] != new:
            self.seen = (new, now)
        return now - self.seen[1] >= SETTLE

    def step(self) -> None:
        """Refresh when it is time. Returns when this process goes on with its old code."""
        if not self.due() or not self.server.sweeping.acquire(blocking=False):
            return
        try:
            self.switch()
        except Exception as e:  # whatever it is: the session keeps its working server
            self.failed, self.seen = (self.seen[0], self.clock()), None
            self.log("mcp_refresh_failed", error=str(e)[:300])
        finally:
            self.server.sweeping.release()

    def log(self, event: str, **fields) -> None:
        try:
            self.server.bus.log(event, agent=self.server.agent, pid=os.getpid(), **fields)
        except OSError:  # a full disk
            pass

    def switch(self) -> None:
        agent = [] if self.server.agent == "unknown" else ["--agent", self.server.agent]
        cmd = [*program(), *agent, "--refreshed", str(int(time.time()))]
        servers.drop_stale_bytecode()
        pkg_env = _package_env()
        r = subprocess.run([*cmd, "--check"], stdin=subprocess.DEVNULL, capture_output=True, encoding="utf-8",
                           errors="replace", timeout=CHECK_TIMEOUT, env=pkg_env)
        if r.returncode != 0 or READY not in r.stdout.splitlines():
            raise OSError(f"the new code does not start (exit {r.returncode}): {r.stderr.strip()[-200:]}")
        if servers.fingerprint() != self.seen[0]:
            return  # the install went on during the check: due() waits again
        with tempfile.TemporaryFile() as f:
            f.write(json.dumps({"rest": base64.b64encode(self.buf).decode(), "initialized": self.initialized,
                                "tools": tools_hash(self.server.tools())}).encode())
            f.flush()
            f.seek(0)
            os.set_inheritable(f.fileno(), True)
            self.log("mcp_refresh")
            os.environ["PYTHONPATH"] = pkg_env["PYTHONPATH"]
            os.execv(cmd[0], [*cmd, "--state-fd", str(f.fileno())])


def strip_flag_with_value(argv: list[str], flag: str) -> list[str]:
    out: list[str] = []
    skip = False
    for tok in argv:
        if skip:
            skip = False
            continue
        if tok == flag:
            skip = True
            continue
        if tok.startswith(flag + "="):
            continue
        out.append(tok)
    return out


def cli_exec_argv(argv: list[str] | None = None, now: int | None = None) -> list[str]:
    """Build a fresh `[sys.executable, "-P", "-m", "agent_bus.cli", ..., "--refreshed", "<epoch>"]` command for `os.execv`."""
    raw = list(sys.argv[1:] if argv is None else argv)
    cleaned = strip_flag_with_value(raw, "--refreshed")
    ts = str(int(time.time()) if now is None else int(now))
    return [sys.executable, "-P", "-m", "agent_bus.cli", *cleaned, "--refreshed", ts]


def service_check_cmd(service: str) -> list[str]:
    """Service-specific `--check` command so syntax errors in `daemon.py` or `hub/server.py` block reload."""
    return [sys.executable, "-P", "-m", "agent_bus.cli", "--check-service", service]


class CodeWatcher:
    """Reusable settled-fingerprint watcher for `daemon`, `HubServer`, and Windows stdio proxy reload."""

    def __init__(self, check_interval: float = 20.0, settle: float | None = None, retry: float | None = None,
                 clock=time.monotonic, check_cmd: list[str] | None = None, on_error=None):
        self.check_interval = float(check_interval)
        self.settle = settle
        self.retry = retry
        self.clock = clock
        self.check_cmd = check_cmd
        self.on_error = on_error
        self.loaded = servers.fingerprint()
        self.last_poll = self.clock()
        self.seen: tuple | None = None
        self.failed: tuple | None = None

    def _settle_s(self) -> float:
        return SETTLE if self.settle is None else float(self.settle)

    def _retry_s(self) -> float:
        return RETRY if self.retry is None else float(self.retry)

    def due(self) -> bool:
        now, new = self.clock(), servers.fingerprint()
        if new is None or new == self.loaded or (
            self.failed and self.failed[0] == new and now - self.failed[1] < self._retry_s()
        ):
            self.seen = None
            return False
        if self.seen is None or self.seen[0] != new:
            self.seen = (new, now)
        return (now - self.seen[1]) >= self._settle_s()

    def poll(self, force: bool = False) -> bool:
        now = self.clock()
        wait = self._settle_s() if self.seen is not None else self.check_interval
        if not force and (now - self.last_poll) < wait:
            return False
        self.last_poll = now
        if not self.due():
            return False
        target_fp = self.seen[0]
        try:
            servers.drop_stale_bytecode()
            cmd = list(self.check_cmd or [sys.executable, "-P", "-m", "agent_bus.mcp_server", "--check"])
            r = subprocess.run(
                cmd, stdin=subprocess.DEVNULL, capture_output=True,
                encoding="utf-8", errors="replace", timeout=CHECK_TIMEOUT,
                env=_package_env(),
            )
            if r.returncode != 0 or READY not in (r.stdout or "").splitlines():
                raise OSError(f"the new code does not start (exit {r.returncode}): {(r.stderr or '').strip()[-200:]}")
            if servers.fingerprint() != target_fp:
                return False  # install still writing files; wait for next settle window
            return True
        except Exception as e:
            self.failed, self.seen = (target_fp, self.clock()), None
            if self.on_error is not None:
                try:
                    self.on_error(str(e)[:300])
                except Exception:
                    pass
            return False


def win_proxy_enabled(is_worker: bool = False) -> bool:
    return os.name == "nt" and not is_worker and os.environ.get("AGENT_BUS_REFRESH", "1") != "0"


def _stop_worker_proc(proc: subprocess.Popen, timeout: float = 6.0) -> None:
    try:
        if proc.stdin is not None and not proc.stdin.closed:
            proc.stdin.close()
    except OSError:
        pass
    try:
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        try:
            proc.terminate()
            proc.wait(timeout=2.0)
        except (OSError, subprocess.TimeoutExpired):
            try:
                proc.kill()
                proc.wait(timeout=2.0)
            except (OSError, subprocess.TimeoutExpired):
                pass
    try:
        if proc.stdout is not None and not proc.stdout.closed:
            proc.stdout.close()
    except OSError:
        pass


def _probe_worker_tools_hash(proc: subprocess.Popen) -> str | None:
    probe = b'{"jsonrpc":"2.0","id":"_bus_proxy_tools","method":"tools/list"}\n'
    try:
        proc.stdin.write(probe)
        proc.stdin.flush()
        raw = proc.stdout.readline()
        if not raw:
            return None
        resp = json.loads(raw.decode("utf-8", errors="replace"))
        tools = (resp.get("result") or {}).get("tools")
        return tools_hash(tools) if isinstance(tools, list) else None
    except (OSError, ValueError, TypeError):
        return None


def win_proxy_serve(argv: list[str] | None = None, *, stdin=None, stdout=None,
                    idle: float | None = None, settle: float | None = None,
                    check_cmd: list[str] | None = None, worker_cmd: list[str] | None = None,
                    cwd: str | os.PathLike | None = None, env: dict | None = None) -> int:
    """Supervisor proxy for Windows MCP stdio live reload (also unit-testable on POSIX)."""
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    clean_args = [x for x in strip_flag_with_value(raw_argv, "--refreshed") if x != "--worker"]
    base_worker = list(worker_cmd or [sys.executable, "-P", "-m", "agent_bus.mcp_server", *clean_args, "--worker"])
    in_stream = sys.stdin.buffer if stdin is None and hasattr(sys.stdin, "buffer") else (sys.stdin if stdin is None else stdin)
    out_stream = sys.stdout.buffer if stdout is None and hasattr(sys.stdout, "buffer") else (sys.stdout if stdout is None else stdout)

    def _write_out(raw_line: bytes) -> None:
        if isinstance(out_stream, (io.TextIOBase, io.StringIO)) or not hasattr(out_stream, "mode") and hasattr(out_stream, "encoding"):
            out_stream.write(raw_line.decode("utf-8", errors="replace"))
        else:
            try:
                out_stream.write(raw_line)
            except TypeError:
                out_stream.write(raw_line.decode("utf-8", errors="replace"))
        out_stream.flush()

    idle_s = ((IDLE * 2) if IDLE >= 1 else IDLE) if idle is None else float(idle)
    settle_s = SETTLE if settle is None else float(settle)
    watcher = CodeWatcher(check_interval=idle_s, settle=settle_s, check_cmd=check_cmd)

    child_env = _package_env(env)

    def _spawn(refreshed: bool) -> subprocess.Popen:
        cmd = list(base_worker)
        if refreshed:
            cmd += ["--refreshed", str(int(time.time()))]
        return subprocess.Popen(
            cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            cwd=str(cwd) if cwd is not None else None, env=child_env,
        )

    import io
    worker = _spawn(refreshed=False)
    cur_tools_hash = _probe_worker_tools_hash(worker)
    initialized = False

    q: queue.Queue[bytes | None] = queue.Queue()

    def _reader() -> None:
        try:
            while True:
                line = in_stream.readline()
                if not line:
                    q.put(None)
                    return
                q.put(line.encode("utf-8") if isinstance(line, str) else bytes(line))
        except (OSError, ValueError):
            q.put(None)

    t = threading.Thread(target=_reader, name="agent-bus-win-proxy-in", daemon=True)
    t.start()

    def _swap_worker() -> None:
        nonlocal worker, cur_tools_hash
        _stop_worker_proc(worker)
        worker = _spawn(refreshed=True)
        watcher.loaded = servers.fingerprint()
        watcher.seen = None
        new_hash = _probe_worker_tools_hash(worker)
        if initialized and cur_tools_hash and new_hash and new_hash != cur_tools_hash:
            _write_out(b'{"jsonrpc": "2.0", "method": "notifications/tools/list_changed"}\n')
        if new_hash:
            cur_tools_hash = new_hash

    try:
        while True:
            wait_t = settle_s if watcher.seen is not None else idle_s
            try:
                item = q.get(timeout=max(0.02, wait_t))
            except queue.Empty:
                if watcher.poll(force=True):
                    _swap_worker()
                continue
            if item is None:
                break
            stripped = item.strip()
            if not stripped:
                continue
            if watcher.poll(force=True):
                _swap_worker()
            try:
                req = json.loads(stripped.decode("utf-8", errors="replace"))
            except ValueError:
                continue
            if not isinstance(req, dict):
                continue
            has_id = "id" in req
            if not has_id and req.get("method") == "notifications/initialized":
                initialized = True
            payload = stripped + b"\n"
            if worker.poll() is not None:
                worker = _spawn(refreshed=False)
            wrote_ok = False
            try:
                worker.stdin.write(payload)
                worker.stdin.flush()
                wrote_ok = True
            except OSError:
                wrote_ok = False
            if not has_id:
                continue
            got_response = False
            if wrote_ok:
                while True:
                    resp_line = worker.stdout.readline()
                    if not resp_line:
                        break
                    _write_out(resp_line)
                    try:
                        resp_obj = json.loads(resp_line.decode("utf-8", errors="replace"))
                    except ValueError:
                        got_response = True
                        break
                    if isinstance(resp_obj, dict) and "id" in resp_obj:
                        got_response = True
                        break
            if not got_response:
                err_resp = json.dumps({
                    "jsonrpc": "2.0",
                    "id": req["id"],
                    "error": {"code": -32603, "message": "agent-bus worker exited unexpectedly"},
                }).encode("utf-8") + b"\n"
                _write_out(err_resp)
    finally:
        _stop_worker_proc(worker)
    return 0

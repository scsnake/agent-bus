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
import select
import subprocess
import sys
import tempfile
import time

from . import servers

IDLE = 15  # seconds between two looks at the installed files while no request comes
SETTLE = 2
RETRY = 600  # seconds until the same new code is tried again after it failed to start
CHECK_TIMEOUT = 15
READY = "agent-bus-mcp: ready"  # exit code 0 alone is no proof: an empty module also ends with 0


def available() -> bool:
    return os.name == "posix" and os.environ.get("AGENT_BUS_REFRESH", "1") != "0"


def tools_hash(tools: list[dict]) -> str:
    return hashlib.sha256(json.dumps(tools, sort_keys=True).encode()).hexdigest()


def program() -> list[str]:
    """The command of this process without the arguments of agent-bus-mcp: the interpreter, its options, and the
    entry point script or `-m agent_bus.mcp_server`."""
    return [sys.executable, *sys.orig_argv[1:len(sys.orig_argv) - len(sys.argv) + 1]]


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
                if not select.select([self.fd], [], [], SETTLE if self.seen else IDLE)[0]:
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
        r = subprocess.run([*cmd, "--check"], stdin=subprocess.DEVNULL, capture_output=True, encoding="utf-8",
                           errors="replace", timeout=CHECK_TIMEOUT)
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
            os.execv(cmd[0], [*cmd, "--state-fd", str(f.fileno())])

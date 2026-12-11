"""stdio MCP server for agent-bus. Extends POC 0's poc0/bus_mcp.py with the task board.

Run by each CLI as: agent-bus-mcp --agent claude|codex|agy   (or python -m agent_bus.mcp_server ...)
Standard library only. Newline-delimited JSON-RPC 2.0 on stdin/stdout.

Identity (G10): detected from the parent processes (Claude, agy). When it cannot be detected (Codex),
a tool call may pass `me`; it is used only then, and the log marks it as self-declared.
"""
import argparse
import json
import os
import sqlite3
import sys
import threading

from . import ops
from .address import split_address
from .adapters import claude
from .delivery import detect_identity, send
from .oslayer import check_platform
from .store import Bus, BusError
from .sweep import maybe_sweep

ME = {"me": {"type": "string", "description": "Your own address. Only used when the server cannot detect it "
                                             "(Codex). Example: codex:<your thread id>."}}
TASK_ID = {"task_id": {"type": "integer"}}


def tool(name, description, props=None, required=()):
    return {"name": name, "description": description,
            "inputSchema": {"type": "object", "properties": {**(props or {}), **ME}, "required": list(required)}}


TOOLS = [
    tool("bus_whoami", "Show the address agent-bus uses for this session."),
    tool("bus_send", "Send a short message (max 4 KB) to another agent session. "
                     "to: claude:<session-name>, codex:<thread-id> or agy:<conversation-id>.",
         {"to": {"type": "string"}, "text": {"type": "string"}, **{"task_id": {"type": "integer"}}}, ("to", "text")),
    tool("bus_inbox", "List messages to this session that are not acknowledged yet."),
    tool("bus_ack", "Mark a message as read.", {"message_id": {"type": "string"}}, ("message_id",)),
    tool("task_create", "Create a task for another agent session and wake it. The worker reports back to you. "
                        "after: optional task ids that must be done first; the worker is woken only then.",
         {"to": {"type": "string"}, "title": {"type": "string"}, "body": {"type": "string"},
          "after": {"type": "array", "items": {"type": "integer"}}}, ("to", "title")),
    tool("task_get", "Read one task: title, body, state, owner, note, report path, dependencies. "
                     "Reading your own task marks its reports as read.", TASK_ID, ("task_id",)),
    tool("task_list", "List tasks. mine=true: only tasks you created, were given or own.",
         {"state": {"type": "string"}, "mine": {"type": "boolean"}}),
    tool("task_claim", "Claim a queued task that was given to you, before you start work on it.", TASK_ID, ("task_id",)),
    tool("task_update", "Report progress or the result of a task you claimed. state: running, blocked, done or "
                        "failed. note: short text (max 4 KB). report: optional long text, saved as a file.",
         {**TASK_ID, "state": {"type": "string"}, "note": {"type": "string"}, "report": {"type": "string"}},
         ("task_id", "state")),
    tool("task_cancel", "Cancel a task that you created. Its worker is told to stop.",
         {**TASK_ID, "note": {"type": "string"}}, ("task_id",)),
]



class MissingArgument(KeyError):
    """A tool argument the call did not give (not any other KeyError in the code)."""


class Args(dict):
    def __missing__(self, key):
        raise MissingArgument(key)

class Server:
    def __init__(self, bus: Bus | None = None, agent: str = "unknown", deliver=None, timer: bool = False):
        self.bus = bus or Bus()
        self.agent = agent
        self.deliver = deliver
        self.timer = timer
        self.timer_thread: threading.Thread | None = None
        self.stop = threading.Event()
        # Claude: keep the session PID, and read its name again on each call (me): a /rename after the
        # server started must not leave the session on its old address (live test on Windows, DESIGN.md 10).
        self.claude_pid = claude.claude_session_pid() if agent == "claude" else None
        self.detected = detect_identity(agent, self.bus)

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
                        maybe_sweep(bus, deliver=self.deliver)
                    except Exception as e:  # never stop the timer
                        bus.log("timer_error", agent=self.agent, error=str(e)[:300])
                    if self.stop.wait(settings.sweep_every):
                        break
            finally:
                bus.close()

        t = threading.Thread(target=loop, name="agent-bus-sweep", daemon=True)
        t.start()
        self.timer_thread = t
        return t

    def me(self, args) -> str:
        if self.agent == "claude" and not self.claude_pid:  # the session file can appear after the server starts
            self.claude_pid = claude.claude_session_pid()
            self.detected = self.detected or detect_identity(self.agent, self.bus)
        if self.claude_pid:
            name = claude.claude_session_name(self.claude_pid)
            if name and f"claude:{name}" != self.detected:
                self.bus.log("renamed", agent=self.agent, old=self.detected, new=f"claude:{name}")
                self.detected = f"claude:{name}"
        if not self.detected and self.agent == "agy":
            # The agy token file can appear after the server starts (`bus agy-capture` runs later): try again.
            self.detected = detect_identity(self.agent, self.bus)
        if self.detected:
            return self.detected
        declared = (args.get("me") or "").strip()
        if declared:
            if not declared.startswith(f"{self.agent}:"):
                raise BusError(f"me must start with '{self.agent}:'")
            split_address(declared)  # same target rules as any address
            self.bus.log("self_declared", agent=self.agent, me=declared)
            return declared
        return f"{self.agent}:?"

    def call(self, name, args) -> object:
        b, me, d = self.bus, self.me(args), self.deliver
        if self.timer_thread is None or not self.timer_thread.is_alive():  # no timer (AGENT_BUS_TIMER=0, tests)
            maybe_sweep(b, deliver=d)
        if name == "bus_whoami":
            return {"address": me, "detected": bool(self.detected), "agent": self.agent, "bus_dir": str(b.root)}
        if name == "bus_send":
            m = send(b, me, args["to"], args["text"], task_id=args.get("task_id"), deliver=d)
            return {"id": m["id"], "state": m["state"], "error": m["error"]}
        if name == "bus_inbox":
            return [{k: m[k] for k in ("id", "sender", "task_id", "body", "state")} for m in b.inbox(me)]
        if name == "bus_ack":
            return {"id": args["message_id"], "state": b.ack(args["message_id"], me)["state"]}
        if name == "task_create":
            return ops.create_task(b, me, args["to"], args["title"], args.get("body", ""), args.get("after") or (),
                                   deliver=d)
        if name == "task_get":
            return ops.read_task(b, me, args["task_id"])
        if name == "task_list":
            return ops.list_tasks(b, me, args.get("state"), bool(args.get("mine")))
        if name == "task_claim":
            return ops.claim_task(b, me, args["task_id"])
        if name == "task_update":
            return ops.update_task(b, me, args["task_id"], args["state"], args.get("note", ""), args.get("report"), deliver=d)
        if name == "task_cancel":
            return ops.cancel_task(b, me, args["task_id"], args.get("note", ""), deliver=d)
        raise BusError(f"unknown tool {name}")

    def handle(self, req):
        method, params = req.get("method"), req.get("params") or {}
        if method == "initialize":
            return {"protocolVersion": params.get("protocolVersion", "2025-06-18"), "capabilities": {"tools": {}},
                    "serverInfo": {"name": "agent-bus", "version": "0.1.0"}}
        if method == "ping":
            return {}
        if method == "tools/list":
            return {"tools": TOOLS}
        if method == "tools/call":
            name, args = params.get("name"), Args(params.get("arguments") or {})
            try:
                result = self.call(name, args)
                return {"content": [{"type": "text", "text": json.dumps(result, ensure_ascii=False, default=str)}],
                        "isError": False}
            except (BusError, KeyError, ValueError, TypeError) as e:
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
        if self.timer:
            self.start_timer()
        for line in stdin:
            line = line.strip()
            if not line:
                continue
            try:
                req = json.loads(line)
            except ValueError:
                continue
            if "id" not in req:
                continue  # notification
            try:
                resp = {"jsonrpc": "2.0", "id": req["id"], "result": self.handle(req)}
            except LookupError:
                resp = {"jsonrpc": "2.0", "id": req["id"], "error": {"code": -32601, "message": "method not found"}}
            stdout.write(json.dumps(resp) + "\n")
            stdout.flush()
        self.stop.set()  # stdin closed: the session ended


def parse_args(argv=None) -> argparse.Namespace:
    """The command line of agent-bus-mcp. Read in main(), not at import, so importing this module never
    depends on sys.argv. A missing --agent gives "unknown" (no identity detection); a wrong one exits."""
    p = argparse.ArgumentParser(prog="agent-bus-mcp", description="agent-bus MCP server (stdio)")
    p.add_argument("--agent", choices=("claude", "codex", "agy"), default="unknown",
                   help="the CLI that runs this server; used to detect the session's address")
    return p.parse_args(argv)


def main(argv=None):
    check_platform()
    a = parse_args(argv)
    Server(agent=a.agent, timer=os.environ.get("AGENT_BUS_TIMER", "1") != "0").serve()


if __name__ == "__main__":
    main()

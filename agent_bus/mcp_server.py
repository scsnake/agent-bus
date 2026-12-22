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

from . import files, ops, refresh
from .address import NODE_PREFIX, is_node, split_address
from .adapters import claude
from .delivery import detect_identity
from .oslayer import check_platform
from .store import Bus, BusError
from .sweep import maybe_sweep

ME = {"me": {"type": "string", "description": "Own address when undetected (Codex / multi-conv agy)."}}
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
    "- Pass me='@your-node' only when identity is unknown (Codex or multi-conversation agy)."
)

_TOOL_SPECS = [
    ("bus_whoami", "Show this session's bus address and node.", None, ()),
    ("bus_send", "Send message (<=4 KB) to @name or address (wake=false: passive FYI).",
     {"to": {"type": "string"}, "text": {"type": "string"}, **TASK_ID, "wake": {"type": "boolean"}, **FILES},
     ("to", "text")),
    ("file_get", "Local path of a file that a message or task names by id.", {"id": {"type": "string"}}, ("id",)),
    ("bus_inbox", "List unread messages; ack=true reads and acks atomically.", {"ack": {"type": "boolean"}}, ()),
    ("bus_ack", "Mark one message read.", {"message_id": {"type": "string"}}, ("message_id",)),
    ("task_create", "Create a task and wake the worker (after: dependency task ids).",
     {"to": {"type": "string"}, "title": {"type": "string"}, "body": {"type": "string"},
      "after": {"type": "array", "items": {"type": "integer"}}, **FILES}, ("to", "title")),
    ("task_get", "Read task + report (<=4 KB), ack reports (include_body overrides).",
     {**TASK_ID, "include_body": {"type": "boolean"}}, ("task_id",)),
    ("task_list", "List tasks (summary; include_body for bodies; mine=true acks reports).",
     {"state": {"type": "string"}, "mine": {"type": "boolean"}, "include_body": {"type": "boolean"}}, ()),
    ("task_claim", "Claim a queued task, return its full body, and ack its wake.", TASK_ID, ("task_id",)),
    ("task_update", "Update a claimed task: state=running|blocked|done|failed, note, optional report.",
     {**TASK_ID, "state": {"type": "string"}, "note": {"type": "string"}, "report": {"type": "string"}, **FILES},
     ("task_id", "state")),
    ("task_cancel", "Cancel a task you created and notify its worker.", {**TASK_ID, "note": {"type": "string"}},
     ("task_id",)),
    ("bus_list", "List joined nodes and unjoined sessions with open tasks.", None, ()),
    ("bus_join", "Join as @name (role: worker|orchestrator, lead: @name|dev/@name|none).",
     {"name": {"type": "string"}, "role": {"type": "string", "enum": ["worker", "orchestrator"]},
      "lead": {"type": "string"}, "label": {"type": "string"}, "take_over": {"type": "boolean"}}, ()),
    ("bus_leave", "Leave the bus (open tasks need reassign, cancel or force).",
     {"reassign": {"type": "string"}, "cancel": {"type": "boolean"}, "force": {"type": "boolean"}}, ()),
    ("bus_node", "Manage a node: action=show|rename|move|team|end|rm.",
     {"action": {"type": "string", "enum": ["show", "rename", "move", "team", "end", "rm"]}, "name": {"type": "string"},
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

class Server:
    def __init__(self, bus: Bus | None = None, agent: str = "unknown", deliver=None, timer: bool = False):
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
        self.detected = detect_identity(agent, self.bus)
        self.codex_thread: str | None = None  # of the current call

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
                        with self.sweeping:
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
                    raise BusError(f"me={declared} is not a {self.agent} node: see `bus ls`")
            elif not declared.startswith(f"{self.agent}:"):
                raise BusError(f"me must start with '{self.agent}:' or be your @name")
            else:
                split_address(declared)  # same target rules as any address
            self.bus.log("self_declared", agent=self.agent, me=declared)
            return declared
        return f"{self.agent}:?"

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

    def outgoing(self, paths) -> files.Outgoing | None:
        """The files of a call with the project of the session that makes it. `me` does not count here: a model
        writes it, and it could name a session of another project. Codex itself puts the thread id in `_meta`."""
        if not paths:
            return None
        if self.agent == "codex":
            node = self.bus.node_by_native("codex", self.codex_thread) if self.codex_thread else None
            return files.Outgoing(paths, node["cwd"] if node else None)
        address = self.node_address()
        node = self.bus.node(address[1:]) if address else None
        own = self.agent == "claude" or bool(self.detected)  # Claude: one server for each session, in its folder
        return files.Outgoing(paths, (node or {}).get("cwd") or (os.getcwd() if own else None))

    def ident(self, me: str) -> dict:
        """The calling session as `bus join` sees it: kind, native id, cwd, native addresses."""
        if self.claude_pid:
            e = claude.entry_for_pid(self.claude_pid)
            if e and e.get("sessionId"):
                return {"kind": "claude", "native_id": e["sessionId"], "cwd": e.get("cwd"),
                        "raw": [f"claude:{e['name']}"] if e.get("name") else [], "display": e.get("name")}
        if is_node(me):
            n = self.bus.node(me[1:])
            return {"kind": n["kind"], "native_id": n["native_id"], "cwd": n["cwd"], "raw": [], "display": me}
        if ":" in me and not me.endswith(":?"):
            kind, target = split_address(me)
            return {"kind": kind, "native_id": target, "cwd": None, "raw": [me], "display": target}
        raise BusError("this session's address is unknown: Codex passes me=\"codex:<thread id>\" "
                       "(echo $CODEX_THREAD_ID); agy runs `bus agy-capture` first")

    def call(self, name, args) -> object:
        b, me, d = self.bus, self.me(args), self.deliver
        if self.timer_thread is None or not self.timer_thread.is_alive():  # no timer (AGENT_BUS_TIMER=0, tests)
            maybe_sweep(b, deliver=d)
        if name == "bus_whoami":
            node = b.node(me[1:]) if is_node(me) else None
            return {"address": me, "detected": bool(self.detected), "agent": self.agent, "bus_dir": str(b.root),
                    "device": b.settings.device_id,
                    "node": {k: node[k] for k in ("name", "role", "lead", "label")} if node else None}
        if name == "bus_send":
            wake = True if args.get("wake") is None else bool(args["wake"])
            return ops.send_message(b, me, args["to"], args["text"], task_id=args.get("task_id"), deliver=d, wake=wake,
                                    paths=self.outgoing(args.get("files")))
        if name == "file_get":
            return ops.get_file(b, me, args["id"])
        if name == "bus_inbox":
            return ops.inbox(b, me, ack=bool(args.get("ack")))
        if name == "bus_ack":
            return ops.ack(b, me, args["message_id"])
        if name == "task_create":
            return ops.create_task(b, me, args["to"], args["title"], args.get("body", ""), args.get("after") or (),
                                   deliver=d, paths=self.outgoing(args.get("files")))
        if name == "task_get":
            return ops.read_task(b, me, args["task_id"], include_body=args.get("include_body"))
        if name == "task_list":
            return ops.list_tasks(b, me, args.get("state"), bool(args.get("mine")),
                                  include_body=bool(args.get("include_body")))
        if name == "task_claim":
            return ops.claim_task(b, me, args["task_id"])
        if name == "task_update":
            return ops.update_task(b, me, args["task_id"], args["state"], args.get("note", ""), args.get("report"), deliver=d,
                                   paths=self.outgoing(args.get("files")))
        if name == "task_cancel":
            return ops.cancel_task(b, me, args["task_id"], args.get("note", ""), deliver=d)
        if name == "bus_list":
            out = {"nodes": [{k: n[k] for k in ("address", "kind", "role", "lead", "label", "state", "model",
                                                "cwd", "open_tasks")} for n in ops.list_nodes(b)],
                   "not_joined": ops.unjoined(b)}
            if b.settings.cross_device:
                out["remote_sessions"] = ops.list_remote_sessions(b)
            return out
        if name == "bus_join":
            ident = self.ident(me)
            try:
                if args.get("role") == "orchestrator":
                    r = ops.lead(b, ident, args.get("name"), args.get("label"), bool(args.get("take_over")), deliver=d)
                else:
                    r = ops.join(b, ident, args.get("name"), lead=args.get("lead"), label=args.get("label"),
                                 take_over=bool(args.get("take_over")), deliver=d)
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
            if act in ("rename", "move") and not value:
                raise BusError(f"bus_node {act} needs value")
            if act == "rename":
                return ops.rename(b, me, node, value, deliver=d)
            if act == "move":
                return ops.move(b, me, node, value, deliver=d)
            if act == "team":
                return ops.set_team_name(b, me, node, value)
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
            return {"protocolVersion": params.get("protocolVersion", "2025-06-18"),
                    "capabilities": {"tools": {"listChanged": True} if self.refresher else {}},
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
        self.stop.set()  # stdin closed: the session ended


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
    return p.parse_args(argv)


def main(argv=None):
    check_platform()
    a = parse_args(argv)
    if a.check:  # all that a refreshed server does before its first request, but no timer
        s = Server(agent=a.agent)
        s.refresher = refresh.Refresher(s, refresh.read_state(None))
        s.refresher.news(s.tools())
        s.handle({"method": "initialize"})
        s.bus.close()
        print(refresh.READY)
        return
    s = Server(agent=a.agent, timer=os.environ.get("AGENT_BUS_TIMER", "1") != "0")
    if refresh.available():
        s.refresher = refresh.Refresher(s, refresh.read_state(a.state_fd))
    s.serve()


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""POC 0, test 4: a tiny stdio MCP server with one real tool, bus_send.

Run by each CLI as: python3 -I bus_mcp.py --agent claude|codex|agy
Standard library only. Newline-delimited JSON-RPC 2.0 on stdin/stdout (MCP stdio transport).

Targets:
  claude:<session-name>   post to the Claude session inbox socket
  codex:<thread-id|name>  codex queue --thread ... --message ...
  agy:<conversation-id>   agy agentapi send-message (needs ~/.agent-bus/poc0/agy.env from agy_capture.sh)

Log: ~/.agent-bus/poc0/mcp.log (JSON lines). Env var NAMES only (never values) for the G10 identity research.
"""
import glob
import hashlib
import json
import os
import shutil
import socket
import subprocess
import sys
import time

HOME = os.path.expanduser("~")
DIR = os.path.join(HOME, ".agent-bus", "poc0")
LOG = os.path.join(DIR, "mcp.log")
CLAUDE_SESSIONS = os.path.join(os.environ.get("CLAUDE_CONFIG_DIR", os.path.join(HOME, ".claude")), "sessions")
AGENT = sys.argv[sys.argv.index("--agent") + 1] if "--agent" in sys.argv else "unknown"
EXTRA_PATH = ["/opt/homebrew/bin", "/usr/local/bin", os.path.join(HOME, ".local", "bin")]


def log(**rec):
    os.makedirs(DIR, mode=0o700, exist_ok=True)
    rec["ts"] = time.strftime("%Y-%m-%dT%H:%M:%S")
    with open(LOG, "a") as f:
        f.write(json.dumps(rec) + "\n")


def which(name):
    return shutil.which(name) or shutil.which(name, path=os.pathsep.join(EXTRA_PATH)) or name


def parents():
    pid = os.getppid()
    seen = []
    while pid and pid > 1 and len(seen) < 20:
        try:
            out = subprocess.run(["ps", "-o", "ppid=,comm=", "-p", str(pid)], capture_output=True, text=True).stdout.strip()
        except OSError:
            break
        if not out:
            break
        ppid, comm = out.split(None, 1)
        seen.append((pid, os.path.basename(comm)))
        pid = int(ppid)
    return seen


def whoami():
    chain = parents()
    me = {"agent": AGENT, "chain": [f"{p}:{c}" for p, c in chain]}
    if AGENT == "claude":
        for pid, _ in chain:
            path = os.path.join(CLAUDE_SESSIONS, f"{pid}.json")
            if os.path.exists(path):
                entry = json.load(open(path))
                me["name"] = f"claude:{entry.get('name')}"
                break
    elif AGENT == "codex":
        tid = os.environ.get("CODEX_THREAD_ID") or os.environ.get("CODEX_SESSION_ID")
        me["name"] = f"codex:{tid}" if tid else "codex:?"
    elif AGENT == "agy":
        cid = os.environ.get("ANTIGRAVITY_CONVERSATION_ID")
        me["name"] = f"agy:{cid}" if cid else "agy:?"
    return me


def alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def send_claude(name, text, sender):
    hits = []
    for path in glob.glob(os.path.join(CLAUDE_SESSIONS, "*.json")):
        try:
            e = json.load(open(path))
        except (OSError, ValueError):
            continue
        if e.get("name") == name and alive(e.get("pid", 0)) and e.get("messagingSocketPath"):
            hits.append(e)
    if len(hits) != 1:
        raise RuntimeError(f"want 1 live Claude session named {name!r}, found {len(hits)}")
    e = hits[0]
    sock = e["messagingSocketPath"]
    key = os.path.join(CLAUDE_SESSIONS, f"{e['pid']}.{hashlib.sha256(sock.encode()).hexdigest()}.key")
    token = json.load(open(key))["peerToken"]
    lines = [{"type": "auth", "token": token},
             {"type": "user", "message": {"role": "user", "content": text}, "from": f"agent-bus:{sender}"}]
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
        s.settimeout(10)
        s.connect(sock)
        s.sendall("".join(json.dumps(x) + "\n" for x in lines).encode())
    return f"posted to Claude session {name} (status was {e.get('status')})"


def send_codex(thread, text, sender):
    r = subprocess.run([which("codex"), "queue", "--thread", thread, "--message", text],
                       capture_output=True, text=True, timeout=60)
    if r.returncode:
        raise RuntimeError(f"codex queue failed ({r.returncode}): {(r.stderr or r.stdout).strip()[:300]}")
    return r.stdout.strip()


def send_agy(conv, text, sender):
    f = os.path.join(DIR, "agy.env")
    if not os.path.exists(f):
        raise RuntimeError("no agy token file: run agy_capture.sh in the agy session first")
    env = dict(os.environ)
    for line in open(f):
        k, _, v = line.rstrip("\n").partition("=")
        if k.startswith("ANTIGRAVITY_"):
            env[k] = v
    r = subprocess.run([which("agy"), "agentapi", "send-message", "--title", f"agent-bus from {sender}", conv, text],
                       capture_output=True, text=True, timeout=60, env=env)
    if r.returncode:
        raise RuntimeError(f"agy agentapi failed ({r.returncode}): {(r.stderr or r.stdout).strip()[:300]}")
    return f"sent to agy conversation {conv}"


def bus_send(args):
    to, text = args.get("to", ""), args.get("text", "")
    kind, _, target = to.partition(":")
    me = whoami()
    sender = me.get("name") or AGENT
    body = f"[bus from {sender}] {text}"
    fn = {"claude": send_claude, "codex": send_codex, "agy": send_agy}.get(kind)
    if not fn or not target or not text:
        raise RuntimeError("use to='claude:<name>', 'codex:<thread>' or 'agy:<conversation>', and a non-empty text")
    result = fn(target, body, sender)
    log(event="send", agent=AGENT, sender=sender, to=to, ok=True, chars=len(body))
    return result


TOOLS = [
    {"name": "bus_send",
     "description": "Send a short message to another local agent session through agent-bus (POC). "
                    "to: 'claude:<session-name>', 'codex:<thread-id>' or 'agy:<conversation-id>'.",
     "inputSchema": {"type": "object", "properties": {"to": {"type": "string"}, "text": {"type": "string"}},
                     "required": ["to", "text"]}},
    {"name": "bus_whoami",
     "description": "Show which agent and session this agent-bus server thinks it serves (POC debug).",
     "inputSchema": {"type": "object", "properties": {}}},
]


def handle(req):
    method, params = req.get("method"), req.get("params") or {}
    if method == "initialize":
        return {"protocolVersion": params.get("protocolVersion", "2025-06-18"),
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "agent-bus-poc", "version": "0.0.1"}}
    if method == "ping":
        return {}
    if method == "tools/list":
        return {"tools": TOOLS}
    if method == "tools/call":
        name, args = params.get("name"), params.get("arguments") or {}
        try:
            text = bus_send(args) if name == "bus_send" else json.dumps(whoami()) if name == "bus_whoami" else None
            if text is None:
                raise RuntimeError(f"unknown tool {name}")
            return {"content": [{"type": "text", "text": text}], "isError": False}
        except Exception as e:  # report to the model, never crash the server
            log(event="error", agent=AGENT, tool=name, to=args.get("to"), error=str(e)[:300])
            return {"content": [{"type": "text", "text": f"error: {e}"}], "isError": True}
    raise KeyError(method)


def main():
    log(event="start", agent=AGENT, pid=os.getpid(),
        env_names=sorted(k for k in os.environ if k.startswith(("ANTIGRAVITY_", "CODEX_", "CLAUDE"))),
        chain=whoami()["chain"])
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            req = json.loads(line)
        except ValueError:
            continue
        if "id" not in req:
            continue  # a notification: no reply
        try:
            resp = {"jsonrpc": "2.0", "id": req["id"], "result": handle(req)}
        except KeyError:
            resp = {"jsonrpc": "2.0", "id": req["id"], "error": {"code": -32601, "message": "method not found"}}
        sys.stdout.write(json.dumps(resp) + "\n")
        sys.stdout.flush()


if __name__ == "__main__":
    main()

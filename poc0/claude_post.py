#!/usr/bin/env python3
"""POC 0, test 3: post one message into a local Claude Code session through its inbox socket.

Usage: claude_post.py <session-name> "text"     (dry run: claude_post.py --find <session-name>)

The socket and the auth line are documented (code.claude.com/docs/en/cross-session-messaging).
The registry (~/.claude/sessions/<pid>.json), the key file and the "user" line format are not:
they follow agent-intercom docs/live-push.md (v0.2.6).
"""
import glob
import hashlib
import json
import os
import socket
import sys

SESSIONS = os.path.expanduser(os.environ.get("CLAUDE_CONFIG_DIR", "~/.claude")) + "/sessions"


def alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def find(name):
    hits = []
    for path in glob.glob(f"{SESSIONS}/*.json"):
        try:
            entry = json.load(open(path))
        except (OSError, ValueError):
            continue
        if entry.get("name") == name and alive(entry.get("pid", 0)) and entry.get("messagingSocketPath"):
            hits.append(entry)
    if len(hits) != 1:
        sys.exit(f"want exactly 1 live session named {name!r}, found {len(hits)}")
    return hits[0]


def token(entry):
    sock = entry["messagingSocketPath"]
    key = f"{SESSIONS}/{entry['pid']}.{hashlib.sha256(sock.encode()).hexdigest()}.key"
    return json.load(open(key))["peerToken"]


def main():
    if len(sys.argv) == 3 and sys.argv[1] == "--find":
        e = find(sys.argv[2])
        token(e)  # check that the key file can be read; never print it
        print(json.dumps({k: e.get(k) for k in ("pid", "name", "status", "cwd", "messagingSocketPath", "peerProtocol")}))
        return
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    e = find(sys.argv[1])
    lines = [
        {"type": "auth", "token": token(e)},
        {"type": "user", "message": {"role": "user", "content": sys.argv[2]}, "from": "agent-bus:poc0"},
    ]
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
        s.settimeout(10)
        s.connect(e["messagingSocketPath"])
        s.sendall("".join(json.dumps(x) + "\n" for x in lines).encode())
    print(f"posted to {e['name']} (pid {e['pid']}, status was {e.get('status')})")


if __name__ == "__main__":
    main()

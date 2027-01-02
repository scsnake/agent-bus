"""bus: command line for agent-bus (DESIGN.md 3.1).

Every command that changes the board takes --as <address>. The default is the @name of the agent session
that runs the command when it joined the bus (DESIGN.md 11), else user:cli. A user:* sender
gets no notices back, because it has no session to deliver to. Each bus operation is one call to the
service layer (ops), the same call as in the MCP server.
"""
import argparse
import json
import os
import sys
from pathlib import Path

from . import files, ops
from .servers import RECONNECT
from .delivery import in_agent_shell, shell_identity, shell_native
from .oslayer import check_platform
from .store import Bus, BusError
from .sweep import gc, maybe_sweep, run_sweep


def out(obj):
    print(json.dumps(obj, indent=1, ensure_ascii=False, default=str))


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="bus", description="agent-bus: tasks and messages between local agent sessions")
    p.add_argument("--as", dest="who", help="sender address (default: this session's @name when it joined the bus, "
                                            "else user:cli)")
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("status", help="counts by state and the oldest record of each state")
    s = sub.add_parser("send", help="send a short message")
    s.add_argument("to")
    s.add_argument("text")
    s.add_argument("--task")
    s.add_argument("--no-wake", dest="wake", action="store_false", default=True,
                   help="store as passive FYI in recipient inbox without waking an idle session")
    s_urg = s.add_mutually_exclusive_group()
    s_urg.add_argument("--urgent", dest="urgent", action="store_const", const=True, default=None,
                       help="bypass wake batching and wake recipient immediately")
    s_urg.add_argument("--no-urgent", dest="urgent", action="store_const", const=False,
                       help="coalesce non-urgent wakes within settings.wake_batch_s")
    s.add_argument("--file", action="append", default=[], metavar="PATH", help="send this file too (repeat for more)")
    s = sub.add_parser("inbox", help="unacknowledged messages to --as")
    s.add_argument("--ack", action="store_true", help="mark the returned messages as read")
    s = sub.add_parser("ack", help="acknowledge a message to --as (after you acted on it)")
    s.add_argument("message_id")

    # Nodes (DESIGN.md 11): run these from the agent's own shell tool; they act on that session.
    for cmd, what in (("lead", "this session becomes orchestrator @NAME (prints the orchestrator guide)"),
                      ("join", "this session becomes worker @NAME (prints the worker rules; its lead gets a notice)")):
        n = sub.add_parser(cmd, help=what)
        n.add_argument("name", nargs="?", help="bus name: 1-32 of a-z, 0-9, - and _ (default: <folder>-<cli>)")
        if cmd == "join":
            n.add_argument("--lead", help="the orchestrator's name, or none (default: the only live one)")
        n.add_argument("--label", help="free text, for example tester or reviewer")
        n.add_argument("--expose", choices=("all", "team", "local", "bot"), default=None,
                       help="cross-device visibility policy (default: all)")
        n.add_argument("--take-over", action="store_true", help="take the name of a node whose session is gone")
        n.add_argument("--subagent", action="store_true", help="agy: bind this subagent, not refuse")
        n.add_argument("--json", action="store_true")
    sub.add_parser("whoami", help="this session's address and node")
    s = sub.add_parser("ls", help="the nodes as a tree of groups, with their state now; then the sessions that "
                                  "did not join but have open tasks")
    s.add_argument("--all", dest="include_unjoined", action="store_true",
                   help="also show unjoined live local and remote sessions")
    s.add_argument("--json", action="store_true")
    s = sub.add_parser("find", help="search local and remote sessions by name, id, title, or folder")
    s.add_argument("query", nargs="?", default="", help="substring to match (name, id, title, cwd, device)")
    s.add_argument("--device", help="limit to one device id")
    s.add_argument("--kind", choices=("claude", "codex", "agy"), help="limit to one CLI kind")
    s.add_argument("--joined-only", action="store_true", help="only search joined @node sessions")
    s.add_argument("--json", action="store_true")
    s = sub.add_parser("complete", help="sessions whose name matches a `$name` or `$device/name` token (read only; "
                                        "quote the $ in a shell)")
    s.add_argument("token")
    s.add_argument("--limit", type=int, default=20)
    s.add_argument("--json", action="store_true")
    s = sub.add_parser("adopt", help="the user makes nodes of the sessions that did not join, from their open "
                                     "tasks (creators lead, assignees work). Dry run unless --apply")
    s.add_argument("--apply", action="store_true")
    s.add_argument("--name", action="append", default=[], metavar="ADDRESS=NAME",
                   help="the bus name for one session, for example --name 'claude:api tests=api'")
    s.add_argument("--force", action="store_true", help="adopt even while old MCP servers run")
    s.add_argument("--json", action="store_true")
    s = sub.add_parser("show", help="one node: binding, state, open tasks, unread messages, last delivery error")
    s.add_argument("name", nargs="?", help="default: this session")
    s = sub.add_parser("rename", help="new bus name: `bus rename NEW` (this session) or `bus rename NAME NEW`")
    s.add_argument("names", nargs="+", metavar="NAME")
    s = sub.add_parser("move", help="put a worker under another orchestrator: `bus move [WORKER] LEAD|none`")
    s.add_argument("names", nargs="+", metavar="NAME")
    s = sub.add_parser("role", help="the user converts another node: `bus role NAME orchestrator|worker [--lead L]`")
    s.add_argument("name")
    s.add_argument("role", choices=("orchestrator", "worker"))
    s.add_argument("--lead")
    s = sub.add_parser("team", help="set or clear a custom team name on an orchestrator (default: leader's @name): "
                                    "`bus team [LEAD] NAME` or `bus team [LEAD] --clear`")
    s.add_argument("args", nargs="*", metavar="ARG")
    s.add_argument("--clear", action="store_true", help="reset team name to default (leader's @name)")
    for cmd, what in (("rm", "remove a node (default: this session)"), ("leave", "this session leaves the bus")):
        s = sub.add_parser(cmd, help=what + "; open tasks need --reassign TO, --cancel or --force")
        if cmd == "rm":
            s.add_argument("name", nargs="?")
        s.add_argument("--reassign", metavar="TO")
        s.add_argument("--cancel", action="store_true")
        s.add_argument("--force", action="store_true")
    s = sub.add_parser("prune", help="remove gone nodes with no open tasks. Dry run unless --apply")
    s.add_argument("--apply", action="store_true")
    s = sub.add_parser("recover", help="post-reboot recovery: reconnect live nodes, flush queued messages, wake "
                                       "active tasks, and rebind matching terminal slots. Dry run unless --apply")
    s.add_argument("--apply", action="store_true")
    s.add_argument("--no-wake", action="store_true", help="do not send recovery wakes to active tasks")
    s.add_argument("--no-rebind", action="store_true", help="do not rebind gone nodes by matching term_slot")
    s.add_argument("--json", action="store_true")
    s = sub.add_parser("end", help="an orchestrator ends its group: its workers become unassigned")
    s.add_argument("name", nargs="?")
    s.add_argument("--cancel-open", action="store_true", help="also cancel the open tasks it created")

    t = sub.add_parser("task", help="task board").add_subparsers(dest="tcmd", required=True)
    c = t.add_parser("create")
    c.add_argument("to")
    c.add_argument("title")
    c.add_argument("--body", default="")
    c.add_argument("--body-file", type=Path)
    c.add_argument("--after", type=_task_ref, nargs="+", default=[], help="task ids (or <device>/<id>) that must be done first")
    c.add_argument("--file", action="append", default=[], metavar="PATH", help="send this file too (repeat for more)")
    g = t.add_parser("get")
    g.add_argument("id")
    g.add_argument("--full", dest="include_body", action="store_true", default=None,
                   help="include full task body even when a report is present")
    ls = t.add_parser("list")
    ls.add_argument("--state")
    ls.add_argument("--mine", action="store_true", help="only tasks of --as (acks their reports)")
    ls.add_argument("--full", dest="include_body", action="store_true", help="include full task body")
    cl = t.add_parser("claim")
    cl.add_argument("id")
    u = t.add_parser("update")
    u.add_argument("id")
    u.add_argument("state", choices=("running", "blocked", "done", "failed"))
    u.add_argument("--note", default="")
    u.add_argument("--report-file", type=Path)
    u_urg = u.add_mutually_exclusive_group()
    u_urg.add_argument("--urgent", dest="urgent", action="store_const", const=True, default=None,
                       help="wake task creator immediately (also sends progress wake for running state)")
    u_urg.add_argument("--no-urgent", dest="urgent", action="store_const", const=False,
                       help="coalesce notice within settings.wake_batch_s")
    u.add_argument("--file", action="append", default=[], metavar="PATH", help="send this file too (repeat for more)")
    x = t.add_parser("cancel")
    x.add_argument("id")
    x.add_argument("--note", default="")
    x = t.add_parser("reassign", help="give a task to another session; a started task needs --force")
    x.add_argument("id", type=_task_ref)
    x.add_argument("to")
    x.add_argument("--force", action="store_true")

    f = sub.add_parser("file", help="send a file to a session, get one, or list them").add_subparsers(dest="fcmd",
                                                                                                     required=True)
    x = f.add_parser("send", help="copy a file of this project to a session and wake it")
    x.add_argument("path")
    x.add_argument("to")
    x.add_argument("--note", default="")
    x.add_argument("--task")
    x.add_argument("--allow-outside", action="store_true",
                   help="allow sending a file outside the project folder and files.send_dirs (human shell only)")
    x = f.add_parser("get", help="the local path of a file that was sent; --to copies it into a folder")
    x.add_argument("id")
    x.add_argument("--to", metavar="DIR", help="an existing folder; a file with the same name there is never replaced")
    f.add_parser("ls", help="files sent and received, newest first")

    lk = sub.add_parser("lock", help="advisory repo file reservations (locks): ls, add, rm").add_subparsers(
        dest="lcmd", required=True)
    l_ls = lk.add_parser("ls", help="list active advisory file reservations")
    l_ls.add_argument("--repo", help="filter by repository root path")
    l_ls.add_argument("--owner", help="filter by owner node/address")
    l_ls.add_argument("--task", help="filter by task id")
    l_add = lk.add_parser("add", help="reserve repo-relative file globs with a TTL")
    l_add.add_argument("patterns", nargs="+", metavar="PATTERN")
    l_add.add_argument("--repo", help="repository root path (default: enclosing git root or cwd)")
    l_add.add_argument("--task", help="associate lock with task id (auto-releases when task ends)")
    l_add.add_argument("--shared", dest="exclusive", action="store_false", default=True,
                       help="shared read reservation (default: exclusive)")
    l_add.add_argument("--ttl", type=float, dest="ttl_sec", help="TTL in seconds (default: settings.file_lock_ttl)")
    l_add.add_argument("--strict", action="store_true", help="fail instead of warning when an overlapping lock exists")
    l_rm = lk.add_parser("rm", help="release advisory file reservations")
    l_rm.add_argument("patterns", nargs="*", metavar="PATTERN")
    l_rm.add_argument("--id", type=int, dest="lock_id", help="release one lock by numeric id")
    l_rm.add_argument("--repo", help="repository root path")
    l_rm.add_argument("--task", help="release locks for this task id")
    l_rm.add_argument("--owner", help="target owner node/address (requires user CLI or --force as lead)")
    l_rm.add_argument("--all", dest="release_all", action="store_true", help="release all matching locks")
    l_rm.add_argument("--force", action="store_true", help="release another worker's lock (orchestrator or user CLI)")

    ho = sub.add_parser("handoff", help="package context, git status, and files into a queued task for another CLI")
    ho.add_argument("to", help="target @node or <device>/@node (Claude, Codex, or agy)")
    ho.add_argument("title", nargs="?", help="handoff task title (optional when --summary or --task is given)")
    ho.add_argument("--summary", default="", help="summary of progress and current state")
    ho.add_argument("--summary-file", type=Path, help="read summary from a file")
    ho.add_argument("--context", default="", help="next steps, constraints, or remaining items")
    ho.add_argument("--cwd", help="workspace directory (default: current directory)")
    ho.add_argument("--task", dest="from_task", help="link prior task id and include its status/report excerpt")
    ho.add_argument("--file", action="append", default=[], metavar="PATH", help="attach file(s) to the handoff task")
    ho.add_argument("--no-git", dest="include_git", action="store_false", default=True,
                    help="omit git status / diff stat snapshot")
    ho.add_argument("--release-locks", action="store_true",
                    help="release caller's active advisory file locks as part of the handoff")
    w = sub.add_parser("sweep", help="run the automatic sweep now (end and delete records past their end time)")
    w.add_argument("--dry-run", action="store_true")
    w.add_argument("--quiet", action="store_true", help="print nothing (for an OS timer)")
    tm = sub.add_parser("timer", help="optional OS timer that runs the sweep every minute. Dry run unless --apply")
    tm.add_argument("action", choices=("install", "uninstall", "status"))
    tm.add_argument("--apply", action="store_true")
    hk = sub.add_parser("hook", help="hooks for bus sessions (Claude Code pretool/stop, agy agy-pre/agy-pretool, Codex session-start/prompt): reads JSON on stdin; always exits 0")
    hk.add_argument("kind", choices=("pretool", "stop", "agy-pre", "agy-pretool", "prompt", "session-start"))
    sub.add_parser("agy-capture", help="agy only: register this agy conversation (run from the agy agent's shell tool)")
    s = sub.add_parser("doctor", help="check this device's bus: settings, folder access, bus.db, nodes, timer, the "
                                      "CLIs and their bus setup. Exit 1 when a check fails")
    s.add_argument("--apply", action="store_true", help="do the safe fixes: prune gone nodes, unassign headless workers")
    k = sub.add_parser("gc", help="manual cleanup: report folders with no task. Dry run unless --apply")
    k.add_argument("--apply", action="store_true")

    # Cross-device (DESIGN.md 9.6, 9.8 Phase 2): default off.
    rm = sub.add_parser("remote", help="cross-device relay setup (default off): init, status, disable").add_subparsers(
        dest="rcmd", required=True)
    ri = rm.add_parser("init", help="guided cross-device setup (dry run unless --apply)")
    ri.add_argument("--pathway", choices=("hub", "folder", "git", "claude-rc"))
    ri.add_argument("--device", help="unique device id (a-z, 0-9, '-', not 'local')")
    ri.add_argument("--hub-url", help="HTTPS hub URL (https://<host>:<port>)")
    ri.add_argument("--token", help="device bearer token from `bus hub add-device`")
    ri.add_argument("--token-file", type=Path, help="read bearer token from file instead of argv")
    ri.add_argument("--cafile", help="hub TLS certificate or CA bundle path")
    ri.add_argument("--folder", help="shared synced folder path (folder pathway)")
    ri.add_argument("--repo", help="private Git remote URL or path (git pathway)")
    ri.add_argument("--branch", default="main", help="Git branch for git pathway (default: main)")
    ri.add_argument("--workdir", help="local Git working tree for git pathway (default: <bus_dir>/git-relay)")
    ri.add_argument("--age-key", help="path to shared age identity key file (default: <bus_dir>/relay.age.key)")
    ri.add_argument("--encrypt", dest="encrypt", action="store_true", default=None)
    ri.add_argument("--no-encrypt", dest="encrypt", action="store_false")
    ri.add_argument("--allow-device", action="append", default=[], dest="allow_devices",
                    help="restrict inbound envelopes to listed device IDs (repeatable)")
    ri.add_argument("--allow-http", action="store_true", help="allow plain http:// on loopback only (testing)")
    ri.add_argument("--always-on-host", action="store_true", help="Q1: always-on host on private network")
    ri.add_argument("--shared-folder", action="store_true", help="Q2: shared synced folder available")
    ri.add_argument("--third-party-cloud", action="store_true", help="Q3: synced by third-party cloud")
    ri.add_argument("--private-git", action="store_true", help="Q4: private Git repo available")
    ri.add_argument("--claude-account", action="store_true", help="Q5: Claude Remote Control available")
    ri.add_argument("--apply", action="store_true")
    rm.add_parser("status", help="show current cross-device mode and relay config")
    rd = rm.add_parser("disable", help="turn cross-device mode off cleanly (dry run unless --apply)")
    rd.add_argument("--apply", action="store_true")

    hb = sub.add_parser("hub", help="self-hosted HTTPS hub server (Pathway A)").add_subparsers(dest="hcmd", required=True)
    hi = hb.add_parser("init", help="initialize hub.db, TLS cert/key, and hub.json (dry run unless --apply)")
    hi.add_argument("--dir", type=Path, dest="hub_dir")
    hi.add_argument("--host", default="127.0.0.1")
    hi.add_argument("--port", type=int, default=8765)
    hi.add_argument("--allow-public", action="store_true")
    hi.add_argument("--apply", action="store_true")
    ha = hb.add_parser("add-device", help="register or rotate a device bearer token (printed once)")
    ha.add_argument("device_id")
    ha.add_argument("--dir", type=Path, dest="hub_dir")
    ha.add_argument("--tier", choices=("owner", "segmented", "peer", "bot", "readonly"), default=None,
                    help="device permission tier (default: owner for new devices; preserved on token rotation)")
    ha.add_argument("--allow-target", action="append", default=None, dest="allow_targets",
                    help="allowed target pattern for non-owner tiers (repeatable)")
    ha.add_argument("--quota-mb", type=float, default=None,
                    help="optional per-device blob storage quota in MiB")
    hp = hb.add_parser("set-policy", help="update a registered hub device's tier, allow_targets, or quota")
    hp.add_argument("device_id")
    hp.add_argument("--dir", type=Path, dest="hub_dir")
    hp.add_argument("--tier", choices=("owner", "segmented", "peer", "bot", "readonly"), default=None)
    hp.add_argument("--allow-target", action="append", default=None, dest="allow_targets")
    hp.add_argument("--clear-targets", action="store_true")
    hp.add_argument("--quota-mb", type=float, default=None)
    hr = hb.add_parser("revoke-device", help="revoke a device bearer token")
    hr.add_argument("device_id")
    hr.add_argument("--dir", type=Path, dest="hub_dir")
    hl = hb.add_parser("list-devices", help="list registered hub devices")
    hl.add_argument("--dir", type=Path, dest="hub_dir")
    hs = hb.add_parser("serve", help="run the HTTPS hub server")
    hs.add_argument("--dir", type=Path, dest="hub_dir")
    hs.add_argument("--host")
    hs.add_argument("--port", type=int)
    hs.add_argument("--allow-public", action="store_true")
    hs.add_argument("--allow-http", action="store_true")
    hs.add_argument("--refreshed", type=int, help=argparse.SUPPRESS)
    for act in ("install", "uninstall", "status"):
        hsvc = hb.add_parser(act, help=f"{act} OS service for the HTTPS hub (dry run unless --apply)")
        hsvc.add_argument("--dir", type=Path, dest="hub_dir")
        if act == "install":
            hsvc.add_argument("--allow-http", action="store_true",
                              help="pass --allow-http to `bus hub serve` (loopback only, e.g. behind tailscale serve)")
        hsvc.add_argument("--apply", action="store_true")

    dm = sub.add_parser("daemon", help="cross-device sync daemon: run, install, uninstall, stop, status").add_subparsers(
        dest="dcmd", required=True)
    dr = dm.add_parser("run", help="run the sync daemon in the foreground")
    dr.add_argument("--interval", type=float, help="seconds between polls (default: 2; git pathway: 15)")
    dr.add_argument("--presence-every", type=float,
                    help="seconds between presence records (default: 30; git pathway: 120)")
    dr.add_argument("--once", action="store_true", help="run one sync cycle and exit")
    dr.add_argument("--refreshed", type=int, help=argparse.SUPPRESS)
    for act in ("install", "uninstall", "stop", "status"):
        da = dm.add_parser(act, help=f"{act} OS service for the sync daemon (dry run unless --apply)")
        da.add_argument("--apply", action="store_true")

    mc = sub.add_parser("macos", help="macOS Finder Quick Action to send files via agent-bus").add_subparsers(
        dest="mcmd", required=True)
    for act in ("install-quick-action", "uninstall-quick-action", "status"):
        ma = mc.add_parser(act, help=f"{act} for Finder right-click menu (dry run unless --apply)")
        if act != "status":
            ma.add_argument("--apply", action="store_true")
        if act == "install-quick-action":
            ma.add_argument("--bus-bin", help="explicit path to the `bus` binary")
    mf = mc.add_parser("finder-send", help="pick a session and send file(s) from Finder (interactive macOS dialog)")
    mf.add_argument("--null-stdin", action="store_true",
                    help="read NUL-delimited file paths from stdin so filenames with newlines are preserved and paths never stay in argv")
    mf.add_argument("paths", nargs="*")
    return p


NEED_LEAD = 3  # bus join: several orchestrators or none; stdout lists them (argparse uses 2 for usage errors)


def short_path(p: str | None) -> str:
    from . import oslayer
    home = str(oslayer.user_home())
    return "?" if not p else "~" + p[len(home):] if p == home or p.startswith(home + os.sep) else p


def _fmt_lead(lead: str) -> str:
    return lead if "/" in lead else f"@{lead}"


def join_text(r: dict) -> str:
    n = r["node"]
    lines = [f"{r['address']}: {n['role']} ({n['kind']}, {short_path(n['cwd'])})"
             + (f", lead {_fmt_lead(n['lead'])}" if n["lead"] else "") + (" [took over the name]" if r["took_over"] else "")]
    moved = r["readdressed"]
    if moved["tasks"] or moved["messages"]:
        lines.append(f"open rows moved to {r['address']}: {moved['tasks']} task fields, {moved['messages']} messages")
    lines += [f"notice to {x['to']}: {x['state']}" + (f" ({x['error']})" if x["error"] else "") for x in r["notices"]]
    return "\n".join(lines + ["", r["guide"]])


def unjoined_text(loose: list[dict]) -> list[str]:
    if not loose:
        return []
    out = ["not joined (old addresses with open tasks; `bus adopt` makes nodes of them):"]
    for r in loose:
        what = "; ".join(x for x in (
            ("gives " + ", ".join(f"task {t['id']} {t['state']}" for t in r["gives"])) if r["gives"] else "",
            ("works on " + ", ".join(f"task {t['id']} {t['state']}" for t in r["works"])) if r["works"] else "") if x)
        out.append(f"   {r['address']:<24} {r['state']:<8} {r.get('model') or '-':<24} {what}")
    return out


def adopt_text(r: dict) -> str:
    out = []
    for p in r["plan"]:
        role = "orchestrator" if p["role"] == "orchestrator" else \
            (f"worker of @{p['lead']}" if p["lead"] else "worker, no lead")
        out.append(f"{p['address']:<24} -> @{p['name']:<16} {role:<22} tasks {p['tasks']}")
    out += [f"{s['address']:<24}    skipped: {s['why']}" for s in r["skipped"]]
    if not out:
        out.append("nothing to adopt: no session of the old address system has open tasks")
    old = r.get("old_servers")
    if old:
        out.append(f"old MCP servers ({len(old)}): " + "; ".join(s["session"] for s in old))
        out.append("  " + RECONNECT + "; `bus adopt --apply` refuses until then")
    elif old is None:
        out.append("this system cannot list the MCP servers: reconnect every session that uses agent-bus first")
    if r.get("adopted"):
        out.append("adopted: " + ", ".join(r["adopted"]) + ". Each session got a message with its @name.")
    elif r["plan"] and not r.get("apply"):
        out.append("dry run: add --apply to adopt")
    return "\n".join(out)


def recover_text(r: dict) -> str:
    out = []
    rb = r.get("reboot") or {}
    if rb.get("in_grace"):
        out.append("reboot grace window is active (orphaning and queued-message bounces paused)")
    for w in r.get("warnings") or ():
        out.append(f"warning: {w}")
    if r["reconnected"]:
        out.append("reconnected:")
        for x in r["reconnected"]:
            parts = []
            if r["apply"]:
                if x["flushed"]:
                    parts.append(f"flushed {x['flushed']}")
                if x["leases_extended"]:
                    parts.append(f"extended leases {x['leases_extended']}")
                if x["woken"]:
                    parts.append("woke active tasks")
            else:
                if x["queued"]:
                    parts.append(f"{x['queued']} queued")
                if x["active_tasks"]:
                    parts.append(f"active tasks {x['active_tasks']}")
            tail = f"  ({', '.join(parts)})" if parts else ""
            out.append(f"  {x['address']:<16} {x['kind']:<6} {x.get('term_slot') or '-'}{tail}")
    if r["needs_token"]:
        out.append("needs agy token:")
        for x in r["needs_token"]:
            out.append(f"  {x['address']:<16} pid={x.get('pid') or '?'}  {x['hint']}"
                       + (f" ({x['queued']} queued)" if x["queued"] else ""))
    if r["rebindable"]:
        out.append("rebindable (same term_slot):")
        for x in r["rebindable"]:
            status = "rebound" if x["rebound"] else (
                f"skipped: {x['skipped']}" if x.get("skipped") else "would rebind"
            )
            out.append(f"  {x['address']:<16} {x['kind']:<6} {x['term_slot']}  "
                       f"{x['old_native_id'][:8]} -> {x['new_native_id'][:8]}  [{status}]")
    if r["missing"]:
        out.append("missing:")
        for x in r["missing"]:
            slot = f"  [{x['term_slot']}]" if x.get("term_slot") else ""
            unk = " (?)" if x.get("liveness_unknown") else ""
            out.append(f"  {x['address']:<16} {x['kind']:<6}{unk}{slot}")
            out.append(f"    {x['resume_cmd']}")
    if not any((r["reconnected"], r["needs_token"], r["rebindable"], r["missing"])):
        out.append("nothing to recover: no joined nodes")
    elif not r["apply"]:
        out.append("dry run: add --apply to flush messages, extend leases, wake active tasks and rebind matching slots")
    return "\n".join(out)


def tree_text(b: Bus, nodes: list[dict], not_joined: list[dict] = (),
              remote_sessions: list[dict] = ()) -> str:
    """The groups: each orchestrator with its local and remote workers, remote-led local workers, then unassigned."""
    by = {n["name"]: n for n in nodes}
    rem_list = list(remote_sessions)
    rem_by_addr = {f"{r['device']}/{r['address']}": r for r in rem_list}
    used_remote: set[str] = set()

    def line(n, prefix=""):
        tasks = ", ".join(f"task {t['id']} {t['state']}" for t in n["open_tasks"] if t["as"] == "worker")
        made = sum(t["as"] == "creator" for t in n["open_tasks"])
        extra = "; ".join(x for x in (tasks, f"{made} open tasks created" if made else "") if x)
        return (f"{prefix}{n['address']:<14} {n['kind']:<6} {n['role']:<12} {n['state'] or 'gone':<8} "
                f"{n.get('model') or '-':<24} {short_path(n['cwd'])}" + (f"  [{n['label']}]" if n["label"] else "")
                + (f"  {extra}" if extra else ""))

    def rline(r, prefix="", show_lead: bool = False):
        addr = f"{r['device']}/{r['address']}"
        tail = f"  [lead: {r['lead']}]" if show_lead and r.get("lead") else ""
        return (f"{prefix}{addr:<24} {r.get('kind') or '-':<6} {r.get('role') or '-':<12} "
                f"{r.get('state') or '-':<8} {r.get('model') or '-':<24} {short_path(r.get('cwd'))}{tail}")

    out = [f"bus: {short_path(str(b.root))}  device: {b.settings.device_id}"]
    for n in nodes:
        if n["role"] == "orchestrator":
            if n.get("team_name"):
                out.append(f"team: {n['team_name']}")
            out.append(line(n))
            local_ws = [w for w in nodes if w["lead"] == n["name"]]
            lead_key = f"{b.settings.device_id}/@{n['name']}"
            remote_ws = [r for r in rem_list if r.get("lead") == lead_key]
            children = [("local", w) for w in local_ws] + [("remote", r) for r in remote_ws]
            for i, (ckind, item) in enumerate(children):
                pfx = "└─ " if i == len(children) - 1 else "├─ "
                if ckind == "local":
                    out.append(line(item, pfx))
                else:
                    out.append(rline(item, pfx))
                    used_remote.add(f"{item['device']}/{item['address']}")
    remote_groups: dict[str, list[dict]] = {}
    for n in nodes:
        if n["role"] == "worker" and n.get("lead") and "/" in n["lead"]:
            remote_groups.setdefault(n["lead"], []).append(n)
    for rlead, ws in remote_groups.items():
        if rlead in rem_by_addr:
            if rem_by_addr[rlead].get("team_name"):
                out.append(f"team: {rem_by_addr[rlead]['team_name']}")
            out.append(rline(rem_by_addr[rlead]))
            used_remote.add(rlead)
        else:
            out.append(f"{rlead:<24} (remote lead offline)")
        out += [line(w, "└─ " if i == len(ws) - 1 else "├─ ") for i, w in enumerate(ws)]
    loose = [n for n in nodes if n["role"] == "worker"
             and (not n["lead"] or ("/" not in n["lead"] and n["lead"] not in by))]
    if loose:
        out.append("unassigned:")
        out += [line(n, "   ") for n in loose]
    if not nodes:
        out.append("no nodes: run `bus lead` or `bus join` in an agent session")
    out += unjoined_text(list(not_joined))
    rem_left = [r for r in rem_list if f"{r['device']}/{r['address']}" not in used_remote]
    if rem_left:
        out.append("remote sessions:")
        for r in rem_left:
            out.append(rline(r, "   ", show_lead=True))
    return "\n".join(out)


def _task_ref(val: str | int | None):
    if val is None:
        return None
    if isinstance(val, int):
        return val
    return int(val) if val.isdigit() else val


def _ask_yes_no(prompt: str) -> bool:
    ans = input(f"{prompt} [y/N]: ").strip().lower()
    return ans in ("y", "yes")


def _run_remote(a, root: Path) -> int:
    from . import remote
    if a.rcmd == "status":
        out(remote.remote_status(root))
        return 0
    if a.rcmd == "disable":
        out(remote.disable_remote(root, apply=a.apply))
        return 0
    # init
    if not a.pathway:
        if sys.stdin.isatty() and not any((a.always_on_host, a.shared_folder, a.third_party_cloud,
                                           a.private_git, a.claude_account)):
            q1 = _ask_yes_no("Q1. Do you have an always-on host on a private network (Tailscale/WireGuard/LAN)?")
            q2 = False if q1 else _ask_yes_no("Q2. Do your devices share a synced folder (Syncthing/Dropbox/Drive/OneDrive/iCloud)?")
            q3 = _ask_yes_no("Q3. Is that folder synced by a third-party cloud service?") if q2 else False
            q4 = False if (q1 or q2) else _ask_yes_no("Q4. Can all devices push/pull a private Git repo?")
            q5 = False if (q1 or q2 or q4) else _ask_yes_no("Q5. Do all devices run Claude Code on the same account with Remote Control?")
            rec = remote.recommend_pathway(q1, q2, q3, q4, q5)
        else:
            rec = remote.recommend_pathway(a.always_on_host, a.shared_folder, a.third_party_cloud,
                                           a.private_git, a.claude_account)
        out({"recommendation": rec, "next": "run `bus remote init --pathway <choice> ... --apply`"})
        return 0
    if a.token and a.token_file:
        raise BusError("pass either --token or --token-file, not both")
    tok = a.token
    if a.token_file:
        tok = a.token_file.expanduser().read_text(encoding="utf-8").strip()
    plan = remote.plan_init(
        root, pathway=a.pathway, device_id=a.device, hub_url=a.hub_url, token=tok,
        cafile=a.cafile, folder_path=a.folder, encrypt=a.encrypt,
        allow_devices=a.allow_devices, allow_http=a.allow_http, age_key=a.age_key,
        git_repo=a.repo, git_branch=a.branch, git_workdir=a.workdir,
    )
    if a.apply:
        out(remote.apply_init(plan))
    else:
        shown = {k: v for k, v in plan.items() if k != "_token"}
        shown["dry_run"] = "nothing changed: add --apply to write config.json"
        out(shown)
    return 0


def _run_hub(a, root: Path) -> int:
    from . import hub
    hdir = Path(a.hub_dir).expanduser() if a.hub_dir else (root / "hub")
    if a.hcmd == "init":
        out(hub.init_hub(hdir, host=a.host, port=a.port, allow_public=a.allow_public, apply=a.apply))
        return 0
    if a.hcmd in ("add-device", "set-policy", "revoke-device", "list-devices"):
        store = hub.HubStore(hdir)
        try:
            if a.hcmd == "add-device":
                kw_add = {}
                if getattr(a, "quota_mb", None) is not None:
                    kw_add["quota_bytes"] = int(a.quota_mb * 1024 * 1024)
                res = store.auth.add_device(
                    a.device_id,
                    tier=getattr(a, "tier", None),
                    allow_targets=getattr(a, "allow_targets", None),
                    **kw_add,
                )
                res["note"] = "save this token once; the hub stores only its SHA-256 hash"
                out(res)
            elif a.hcmd == "set-policy":
                targets = [] if a.clear_targets else a.allow_targets
                kw = {}
                if a.quota_mb is not None:
                    kw["quota_bytes"] = int(a.quota_mb * 1024 * 1024)
                out(store.auth.set_device_policy(a.device_id, tier=a.tier, allow_targets=targets, **kw))
            elif a.hcmd == "revoke-device":
                out({"device_id": a.device_id, "revoked": store.auth.revoke_device(a.device_id)})
            else:
                out({"devices": store.auth.list_devices()})
        finally:
            store.close()
        return 0
    if a.hcmd in ("install", "uninstall", "status"):
        p = hub.plan_service(a.hcmd, hdir, allow_http=bool(getattr(a, "allow_http", False)))
        failed = False
        if a.apply or a.hcmd == "status":
            res = hub.apply_service({**p, "write": {}, "delete": []} if a.hcmd == "status" else p)
            p["results"] = res
            for item in res:
                ran = item.get("ran") or []
                if "code" in item and item["code"] != 0:
                    # launchctl bootout of an unloaded job before install/uninstall is expected
                    if a.hcmd in ("install", "uninstall") and ran[:2] == ["launchctl", "bootout"]:
                        continue
                    failed = True
        else:
            p["dry_run"] = "nothing changed: add --apply to do this"
        out(p)
        return 1 if failed else 0
    # serve
    import signal
    import threading
    from . import refresh
    srv = hub.make_hub_server(
        hdir, host=a.host, port=a.port, allow_public=a.allow_public,
        allow_http=a.allow_http, auto_refresh=True,
    )
    prev_term = None
    if threading.current_thread() is threading.main_thread():
        def _on_term(signum, frame):
            threading.Thread(target=srv.shutdown, daemon=True).start()
        try:
            prev_term = signal.signal(signal.SIGTERM, _on_term)
        except (ValueError, OSError):
            pass
    try:
        try:
            srv.serve_forever()
        except KeyboardInterrupt:
            pass
    finally:
        if prev_term is not None:
            try:
                signal.signal(signal.SIGTERM, prev_term)
            except (ValueError, OSError):
                pass
        srv.server_close()
    if getattr(srv, "refresh_requested", False):
        refresh.prepare_exec_env()
        cmd = refresh.cli_exec_argv()
        os.execv(cmd[0], cmd)
    return 0


def auto_sender(b: Bus) -> str:
    """The default sender: the @name of the agent session that runs this command, when it joined the bus;
    else user:cli (a terminal, or a session that did not join). Read only (DESIGN.md 11.5 decision 3)."""
    found = shell_native()
    node = b.node_by_native(*found) if found else None
    return f"@{node['name']}" if node else "user:cli"


def _here(paths) -> list[str]:
    """Paths as the shell means them: from its folder, not from the folder where the session started."""
    return [os.path.abspath(os.path.expanduser(p)) for p in paths]


def _can_prompt_outside() -> bool:
    """True only when a human runs `bus` on a real terminal, not inside an agent shell or pipe."""
    return not in_agent_shell() and sys.stdin.isatty() and sys.stderr.isatty()


def _confirm_outside(real: Path, to: str) -> bool:
    size = files.size_text(real.stat().st_size)
    target = f" to {to}" if to else ""
    print(f"bus: {str(real)!r} is outside the project folder and files.send_dirs.", file=sys.stderr)
    print(f"Send {real.name!r} ({size}){target}? [y/N] ", end="", file=sys.stderr, flush=True)
    try:
        ans = sys.stdin.readline()
    except (EOFError, KeyboardInterrupt):
        print(file=sys.stderr)
        return False
    return ans.strip().casefold() in ("y", "yes")


def _cli_files(raw_paths: list[str], allow_outside: bool = False):
    if not raw_paths:
        return []
    if allow_outside:
        if in_agent_shell():
            raise BusError("--allow-outside cannot be used from an agent shell")
        confirm = lambda _real, _to: True  # noqa: E731
    else:
        confirm = _confirm_outside if _can_prompt_outside() else None
    return files.Outgoing(_here(raw_paths), None, confirm_outside=confirm, use_caller_cwd=True)


_FAST_HOOK_KINDS = ("pretool", "stop", "agy-pre", "agy-pretool", "prompt", "session-start")


def run(argv=None, bus: Bus | None = None, deliver=None) -> int:
    raw_args = sys.argv[1:] if argv is None else list(argv)
    if len(raw_args) == 2 and raw_args[0] == "--check-service" and raw_args[1] in ("daemon", "hub"):
        from . import daemon, hub, refresh
        build_parser()
        if raw_args[1] == "hub":
            from .hub import server as _hub_srv  # noqa: F401
            _ = hub.HubStore
        else:
            _ = daemon.run_loop
        print(refresh.READY)
        return 0
    if len(raw_args) == 2 and raw_args[0] == "hook" and raw_args[1] in _FAST_HOOK_KINDS:
        from . import hooks
        return hooks.run(raw_args[1], sys.stdin, sys.stdout, bus=bus, deliver=deliver)
    a = build_parser().parse_args(argv)
    if a.cmd == "hook":  # before Bus(): the hook handles its own errors and must never fail the session
        from . import hooks
        return hooks.run(a.kind, sys.stdin, sys.stdout, bus=bus, deliver=deliver)
    if a.cmd == "doctor":  # before Bus(): a bad config.json is one of its findings, not a crash
        from . import doctor
        r = doctor.run(bus.root if bus else None, apply=a.apply)
        out(r)
        return 0 if r["ok"] else 1
    if a.cmd in ("remote", "hub") or (a.cmd == "daemon" and a.dcmd != "run"):
        from .store import bus_dir
        root = bus.root if bus else bus_dir()
        try:
            if a.cmd == "remote":
                return _run_remote(a, root)
            if a.cmd == "hub":
                return _run_hub(a, root)
            from . import daemon
            if a.dcmd == "stop":
                r = daemon.stop_daemon(root=root, apply_changes=a.apply)
                out(r)
                return 0 if r.get("ok", True) else 1
            p = daemon.plan(a.dcmd, root=root)
            if a.apply or a.dcmd == "status":
                p["results"] = daemon.apply({**p, "write": {}, "delete": []} if a.dcmd == "status" else p)
            else:
                p["dry_run"] = "nothing changed: add --apply to do this"
            out(p)
            return 0
        except (BusError, OSError) as e:
            print(f"bus: {e}", file=sys.stderr)
            return 1
    if a.cmd == "macos":
        from . import macos
        try:
            if a.mcmd == "finder-send":
                if in_agent_shell():
                    raise BusError("finder-send cannot be run from an agent shell")
                paths = list(a.paths or [])
                if a.null_stdin:
                    if hasattr(sys.stdin, "buffer"):
                        raw_in = sys.stdin.buffer.read().decode("utf-8", "surrogateescape")
                    else:
                        raw_in = sys.stdin.read()
                    paths += [p for p in raw_in.split("\0") if p]
                r = macos.finder_send(paths, bus=bus, deliver=deliver)
                # Redact bound file IDs, filenames, hashes, and message body from CLI stdout.
                pub = {k: v for k, v in r.items() if k != "result"}
                if isinstance(r.get("result"), dict):
                    res_pub = {k: v for k, v in r["result"].items() if k not in ("body", "files")}
                    if isinstance(r["result"].get("files"), list):
                        res_pub["file_count"] = len(r["result"]["files"])
                    pub["result"] = res_pub
                out(pub)
                return 0 if r.get("ok") or r.get("cancelled") or r.get("alerted") else 1
            act_map = {"install-quick-action": "install", "uninstall-quick-action": "uninstall", "status": "status"}
            if a.mcmd in ("install-quick-action", "uninstall-quick-action") and getattr(a, "apply", False) and in_agent_shell():
                raise BusError("Quick Action install/uninstall cannot be applied from an agent shell")
            p = macos.plan_quick_action(act_map[a.mcmd], bus_bin=getattr(a, "bus_bin", None))
            pub = {k: v for k, v in p.items() if not k.startswith("_")}
            if getattr(a, "apply", False) or a.mcmd == "status":
                pub["results"] = macos.apply_quick_action(p)
            else:
                pub["dry_run"] = "nothing changed: add --apply to do this"
            out(pub)
            return 0
        except (BusError, OSError) as e:
            print(f"bus: {e}", file=sys.stderr)
            return 1
    if a.cmd == "complete" and bus is None:  # it changes nothing: no bus folder for a key press either
        from .store import bus_dir
        if not (bus_dir() / "bus.db").exists():
            if a.json:
                out([])
            return 0
    b = bus or Bus()  # a Bus that run() opened, run() closes (the caller closes its own)
    try:
        if a.cmd == "complete":  # before the sweep and the sender: it runs on each key press and changes nothing
            from . import complete
            rows = complete.complete(b, a.token, a.limit)
            if a.json:
                out([{**r, "description": complete.describe(r)} for r in rows])
            else:
                for r in rows:
                    print(r["address"])
            return 0
        if a.cmd not in ("sweep", "gc", "agy-capture", "whoami") and not (a.cmd == "recover" and not a.apply):
            maybe_sweep(b, deliver=deliver)
        who = a.who or auto_sender(b)
        if a.cmd == "agy-capture":
            out(ops.capture_agy(b, deliver=deliver))
        elif a.cmd in ("lead", "join"):
            me = shell_identity(b, allow_subagent=a.subagent)
            try:
                r = (ops.lead(b, me, a.name, a.label, a.take_over, expose=a.expose, deliver=deliver) if a.cmd == "lead"
                     else ops.join(b, me, a.name, lead=a.lead, label=a.label, take_over=a.take_over,
                                   expose=a.expose, deliver=deliver))
            except ops.NeedLead as e:
                print(f"bus: {e}", file=sys.stderr)
                for o in e.options:
                    print(o)
                return NEED_LEAD
            out(r) if a.json else print(join_text(r))
        elif a.cmd == "whoami":
            out(ops.whoami(b, shell_identity(b, with_slot=False)))
        elif a.cmd == "ls":
            nodes, other = ops.list_nodes(b), ops.unjoined(b)
            rem = ops.list_remote_sessions(b, include_unjoined=bool(a.include_unjoined)) if b.settings.cross_device else []
            if a.json:
                res = {"nodes": nodes, "not_joined": other}
                if b.settings.cross_device:
                    res["remote_sessions"] = rem
                if a.include_unjoined:
                    res["unjoined_local"] = [
                        r for r in ops.search_sessions(b, device=b.settings.device_id, include_unjoined=True)
                        if not r["joined"]
                    ]
                out(res)
            else:
                text = tree_text(b, nodes, other, rem)
                if a.include_unjoined:
                    unjoined_local = [
                        r for r in ops.search_sessions(b, device=b.settings.device_id, include_unjoined=True)
                        if not r["joined"]
                    ]
                    if unjoined_local:
                        lines = [text, "", "live unjoined (local):"]
                        for r in unjoined_local:
                            title = f"  [{r['title']}]" if r.get("title") else ""
                            wake = "" if r.get("wakeable", True) else "  [no wake]"
                            lines.append(
                                f"  {r['full_address']:<28} {r['kind']:<6} {r['state'] or '-':<8} "
                                f"{r.get('model') or '-':<24} {short_path(r.get('cwd'))}{title}{wake}"
                            )
                        text = "\n".join(lines)
                print(text)
        elif a.cmd == "find":
            matches = ops.search_sessions(
                b, query=a.query or None, device=a.device, kind=a.kind,
                include_unjoined=not a.joined_only,
            )
            if a.json:
                out({"matches": matches, "count": len(matches)})
            elif not matches:
                print("(no matching sessions)")
            else:
                for r in matches:
                    tag = r["role"] or ("unjoined" if not r["joined"] else "-")
                    title = f"  [{r['title']}]" if r.get("title") else ""
                    wake = "" if r.get("wakeable", True) else "  [no wake]"
                    print(
                        f"{r['full_address']:<28} {r['kind']:<6} {tag:<12} {r['state'] or '-':<8} "
                        f"{r.get('model') or '-':<24} {short_path(r.get('cwd'))}{title}{wake}"
                    )
        elif a.cmd == "adopt":
            names = {}
            for x in a.name:
                addr, sep, name = x.rpartition("=")
                if not sep or not addr:
                    raise BusError(f"--name {x!r}: use ADDRESS=NAME")
                names[addr] = name
            r = ops.adopt(b, who, a.apply, names, a.force, deliver=deliver)
            out(r) if a.json else print(adopt_text(r))
        elif a.cmd == "show":
            out(ops.show_node(b, a.name or ops.whoami(b, shell_identity(b, with_slot=False))["address"]))
        elif a.cmd == "rename":
            if len(a.names) > 2:
                raise BusError("bus rename [NAME] NEW")
            out(ops.rename(b, who, *([None] + a.names)[-2:], deliver=deliver))
        elif a.cmd == "move":
            if len(a.names) > 2:
                raise BusError("bus move [WORKER] LEAD|none")
            out(ops.move(b, who, *([None] + a.names)[-2:], deliver=deliver))
        elif a.cmd == "role":
            out(ops.set_role(b, who, a.name, a.role, a.lead, deliver=deliver))
        elif a.cmd == "team":
            if a.clear:
                if len(a.args) > 1:
                    raise BusError("usage: bus team [LEAD] --clear")
                out(ops.set_team_name(b, who, a.args[0] if a.args else None, None))
            else:
                if len(a.args) == 1:
                    out(ops.set_team_name(b, who, None, a.args[0]))
                elif len(a.args) == 2:
                    out(ops.set_team_name(b, who, a.args[0], a.args[1]))
                else:
                    raise BusError("usage: bus team [LEAD] NAME (or --clear)")
        elif a.cmd in ("rm", "leave"):
            out(ops.remove(b, who, getattr(a, "name", None), a.reassign, a.cancel, a.force, deliver=deliver))
        elif a.cmd == "prune":
            out(ops.prune(b, who, a.apply, deliver=deliver))
        elif a.cmd == "recover":
            r = ops.recover(b, who, apply=a.apply, wake_active=not a.no_wake, rebind=not a.no_rebind, deliver=deliver)
            out(r) if a.json else print(recover_text(r))
        elif a.cmd == "end":
            out(ops.end_group(b, who, a.name, a.cancel_open, deliver=deliver))
        elif a.cmd == "status":
            out(ops.status(b))
        elif a.cmd == "send":
            out(ops.send_message(b, who, a.to, a.text, task_id=_task_ref(a.task), deliver=deliver, wake=a.wake,
                                 paths=_cli_files(a.file), urgent=a.urgent))
        elif a.cmd == "lock":
            if a.lcmd == "ls":
                out(ops.list_file_locks(
                    b, repo_root=a.repo, owner=a.owner, task_id=_task_ref(a.task), caller_cwd=os.getcwd(),
                ))
            elif a.lcmd == "add":
                out(ops.reserve_files(
                    b, who, a.patterns, repo_root=a.repo, task_id=_task_ref(a.task),
                    exclusive=a.exclusive, ttl_sec=a.ttl_sec, strict=a.strict, caller_cwd=os.getcwd(),
                ))
            elif a.lcmd == "rm":
                out(ops.release_files(
                    b, who, patterns=a.patterns, repo_root=a.repo, task_id=_task_ref(a.task),
                    lock_id=a.lock_id, target_owner=a.owner, release_all=a.release_all,
                    force=a.force, caller_cwd=os.getcwd(),
                ))
        elif a.cmd == "handoff":
            summary_txt = a.summary_file.read_text(encoding="utf-8") if a.summary_file else a.summary
            out(ops.handoff(
                b, who, a.to, title=a.title, summary=summary_txt, context=a.context,
                cwd=a.cwd or os.getcwd(), from_task_id=_task_ref(a.from_task),
                paths=_cli_files(a.file), include_git=a.include_git,
                release_locks=a.release_locks, deliver=deliver,
            ))
        elif a.cmd == "file":
            strict_bind = ops.strict_session_binding(b)
            if a.fcmd == "send":
                out(ops.send_message(
                    b, who, a.to, a.note or "I send you a file.", task_id=_task_ref(a.task),
                    deliver=deliver, paths=_cli_files([a.path], allow_outside=bool(getattr(a, "allow_outside", False))),
                ))
            elif a.fcmd == "ls":
                out(files.rows(b, include_bound=not strict_bind, redact_bound=strict_bind))
            else:
                r = ops.get_file(b, who, a.id, None, strict_bind)
                if a.to:
                    if "path" not in r:
                        raise BusError(f"file {a.id} is not here: its state is {r['state']}")
                    r["copied_to"] = str(files.copy_to(r, a.to))
                out(r)
        elif a.cmd == "inbox":
            strict_bind = ops.strict_session_binding(b)
            rows = ops.inbox(b, who, ack=a.ack, verified_native=None, require_verified=strict_bind)
            if strict_bind and not rows and ops.unread_count(b, who) > 0:
                print(
                    f"bus: {who} has session-bound message(s) hidden from unverified CLI reads; "
                    "read them via `bus_inbox` inside that agent session (or set files.strict_session_binding=false).",
                    file=sys.stderr,
                )
            out(rows)
        elif a.cmd == "ack":
            out(ops.ack(b, who, a.message_id, verified_native=None, require_verified=ops.strict_session_binding(b)))
        elif a.cmd == "task":
            if a.tcmd == "create":
                body = a.body_file.read_text(encoding="utf-8") if a.body_file else a.body
                out(ops.create_task(b, who, a.to, a.title, body, a.after, deliver=deliver,
                                    paths=_cli_files(a.file)))
            elif a.tcmd == "get":
                out(ops.read_task(b, who, _task_ref(a.id), include_body=a.include_body))
            elif a.tcmd == "list":
                out(ops.list_tasks(b, who, a.state, a.mine, include_body=a.include_body))
            elif a.tcmd == "claim":
                out(ops.claim_task(b, who, _task_ref(a.id)))
            elif a.tcmd == "update":
                report = a.report_file.read_text(encoding="utf-8") if a.report_file else None
                out(ops.update_task(b, who, _task_ref(a.id), a.state, a.note, report, deliver=deliver,
                                    paths=_cli_files(a.file), urgent=a.urgent))
            elif a.tcmd == "cancel":
                out(ops.cancel_task(b, who, _task_ref(a.id), a.note, deliver=deliver))
            elif a.tcmd == "reassign":
                out(ops.reassign_task(b, who, a.id, a.to, a.force, deliver=deliver))
        elif a.cmd == "daemon":
            from . import daemon
            relay, rcfg = daemon.relay_from_config(b.root)
            try:
                allow = daemon.effective_allow_devices(b.root, rcfg)
                rname = rcfg.get("pathway") or "hub"
                if a.once:
                    daemon._sync_relay_location_cursor(b, rname, rcfg)
                    out(daemon.run_once(b, relay, deliver=deliver, relay_name=rname, allow_devices=allow))
                else:
                    every, presence = daemon.pace(rname, a.interval, a.presence_every)
                    out(daemon.run_loop(b, relay, interval=every, presence_every=presence,
                                        deliver=deliver, relay_name=rname, allow_devices=None, install_signals=True))
            finally:
                close_relay = getattr(relay, "close", None)
                if callable(close_relay):
                    close_relay()
        elif a.cmd == "sweep":
            acts = run_sweep(b, deliver=deliver, dry_run=a.dry_run)
            if not a.quiet:
                out({"dry_run": a.dry_run, "skipped": "another sweep is running"} if acts is None else
                    {"dry_run": a.dry_run, "actions": [list(x) for x in acts]})
        elif a.cmd == "timer":
            from . import timer
            p = timer.plan(a.action)
            if a.apply or a.action == "status":
                p["results"] = timer.apply({**p, "write": {}, "delete": []} if a.action == "status" else p)
            else:
                p["dry_run"] = "nothing changed: add --apply to do this"
            out(p)
        elif a.cmd == "gc":
            acts = gc(b, apply=a.apply)
            out({"apply": a.apply, "actions": [list(x) for x in acts]})
        return 0
    except BusError as e:
        print(f"bus: {e}", file=sys.stderr)
        return 1
    finally:
        if bus is None:
            b.close()


def main():
    check_platform()
    sys.exit(run())


if __name__ == "__main__":
    main()

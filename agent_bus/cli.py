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

from . import ops
from .servers import RECONNECT
from .delivery import shell_identity, shell_native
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
    s.add_argument("--task", type=int)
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
        n.add_argument("--take-over", action="store_true", help="take the name of a node whose session is gone")
        n.add_argument("--subagent", action="store_true", help="agy: bind this subagent, not refuse")
        n.add_argument("--json", action="store_true")
    sub.add_parser("whoami", help="this session's address and node")
    s = sub.add_parser("ls", help="the nodes as a tree of groups, with their state now; then the sessions that "
                                  "did not join but have open tasks")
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
    c.add_argument("--after", type=int, nargs="+", default=[], help="task ids that must be done first")
    g = t.add_parser("get")
    g.add_argument("id", type=int)
    ls = t.add_parser("list")
    ls.add_argument("--state")
    ls.add_argument("--mine", action="store_true", help="only tasks of --as (acks their reports)")
    ls.add_argument("--full", dest="include_body", action="store_true", help="include full task body")
    cl = t.add_parser("claim")
    cl.add_argument("id", type=int)
    u = t.add_parser("update")
    u.add_argument("id", type=int)
    u.add_argument("state", choices=("running", "blocked", "done", "failed"))
    u.add_argument("--note", default="")
    u.add_argument("--report-file", type=Path)
    x = t.add_parser("cancel")
    x.add_argument("id", type=int)
    x.add_argument("--note", default="")
    x = t.add_parser("reassign", help="give a task to another session; a started task needs --force")
    x.add_argument("id", type=int)
    x.add_argument("to")
    x.add_argument("--force", action="store_true")

    w = sub.add_parser("sweep", help="run the automatic sweep now (end and delete records past their end time)")
    w.add_argument("--dry-run", action="store_true")
    w.add_argument("--quiet", action="store_true", help="print nothing (for an OS timer)")
    tm = sub.add_parser("timer", help="optional OS timer that runs the sweep every minute. Dry run unless --apply")
    tm.add_argument("action", choices=("install", "uninstall", "status"))
    tm.add_argument("--apply", action="store_true")
    hk = sub.add_parser("hook", help="hooks for bus sessions (Claude Code pretool/stop, agy agy-pre): reads JSON on stdin; always exits 0")
    hk.add_argument("kind", choices=("pretool", "stop", "agy-pre"))
    sub.add_parser("agy-capture", help="agy only: register this agy conversation (run from the agy agent's shell tool)")
    s = sub.add_parser("doctor", help="check this device's bus: settings, folder access, bus.db, nodes, timer, the "
                                      "CLIs and their bus setup. Exit 1 when a check fails")
    s.add_argument("--apply", action="store_true", help="do the safe fixes: prune gone nodes, unassign headless workers")
    k = sub.add_parser("gc", help="manual cleanup: report folders with no task. Dry run unless --apply")
    k.add_argument("--apply", action="store_true")
    return p


NEED_LEAD = 3  # bus join: several orchestrators or none; stdout lists them (argparse uses 2 for usage errors)


def short_path(p: str | None) -> str:
    home = str(Path.home())
    return "?" if not p else "~" + p[len(home):] if p == home or p.startswith(home + os.sep) else p


def join_text(r: dict) -> str:
    n = r["node"]
    lines = [f"{r['address']}: {n['role']} ({n['kind']}, {short_path(n['cwd'])})"
             + (f", lead @{n['lead']}" if n["lead"] else "") + (" [took over the name]" if r["took_over"] else "")]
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
            status = "rebound" if x["rebound"] else "would rebind"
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


def tree_text(b: Bus, nodes: list[dict], not_joined: list[dict] = ()) -> str:
    """The groups: each orchestrator with its workers, then the unassigned workers."""
    by = {n["name"]: n for n in nodes}

    def line(n, prefix=""):
        tasks = ", ".join(f"task {t['id']} {t['state']}" for t in n["open_tasks"] if t["as"] == "worker")
        made = sum(t["as"] == "creator" for t in n["open_tasks"])
        extra = "; ".join(x for x in (tasks, f"{made} open tasks created" if made else "") if x)
        return (f"{prefix}{n['address']:<14} {n['kind']:<6} {n['role']:<12} {n['state'] or 'gone':<8} "
                f"{n.get('model') or '-':<24} {short_path(n['cwd'])}" + (f"  [{n['label']}]" if n["label"] else "")
                + (f"  {extra}" if extra else ""))

    out = [f"bus: {short_path(str(b.root))}  device: {b.settings.device_id}"]
    for n in nodes:
        if n["role"] == "orchestrator":
            if n.get("team_name"):
                out.append(f"team: {n['team_name']}")
            out.append(line(n))
            ws = [w for w in nodes if w["lead"] == n["name"]]
            out += [line(w, "└─ " if i == len(ws) - 1 else "├─ ") for i, w in enumerate(ws)]
    loose = [n for n in nodes if n["role"] == "worker" and n["lead"] not in by]
    if loose:
        out.append("unassigned:")
        out += [line(n, "   ") for n in loose]
    if not nodes:
        out.append("no nodes: run `bus lead` or `bus join` in an agent session")
    out += unjoined_text(list(not_joined))
    return "\n".join(out)


def auto_sender(b: Bus) -> str:
    """The default sender: the @name of the agent session that runs this command, when it joined the bus;
    else user:cli (a terminal, or a session that did not join). Read only (DESIGN.md 11.5 decision 3)."""
    found = shell_native()
    node = b.node_by_native(*found) if found else None
    return f"@{node['name']}" if node else "user:cli"


def run(argv=None, bus: Bus | None = None, deliver=None) -> int:
    a = build_parser().parse_args(argv)
    if a.cmd == "hook":  # before Bus(): the hook handles its own errors and must never fail the session
        from . import hooks
        return hooks.run(a.kind, sys.stdin, sys.stdout, bus=bus, deliver=deliver)
    if a.cmd == "doctor":  # before Bus(): a bad config.json is one of its findings, not a crash
        from . import doctor
        r = doctor.run(bus.root if bus else None, apply=a.apply)
        out(r)
        return 0 if r["ok"] else 1
    b = bus or Bus()  # a Bus that run() opened, run() closes (the caller closes its own)
    try:
        if a.cmd not in ("sweep", "gc", "agy-capture", "whoami") and not (a.cmd == "recover" and not a.apply):
            maybe_sweep(b, deliver=deliver)
        who = a.who or auto_sender(b)
        if a.cmd == "agy-capture":
            out(ops.capture_agy(b, deliver=deliver))
        elif a.cmd in ("lead", "join"):
            me = shell_identity(b, allow_subagent=a.subagent)
            try:
                r = (ops.lead(b, me, a.name, a.label, a.take_over, deliver=deliver) if a.cmd == "lead" else
                     ops.join(b, me, a.name, lead=a.lead, label=a.label, take_over=a.take_over, deliver=deliver))
            except ops.NeedLead as e:
                print(f"bus: {e}", file=sys.stderr)
                for o in e.options:
                    print(o)
                return NEED_LEAD
            out(r) if a.json else print(join_text(r))
        elif a.cmd == "whoami":
            out(ops.whoami(b, shell_identity(b)))
        elif a.cmd == "ls":
            nodes, other = ops.list_nodes(b), ops.unjoined(b)
            out({"nodes": nodes, "not_joined": other}) if a.json else print(tree_text(b, nodes, other))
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
            out(ops.show_node(b, a.name or ops.whoami(b, shell_identity(b))["address"]))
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
            out(ops.send_message(b, who, a.to, a.text, task_id=a.task, deliver=deliver))
        elif a.cmd == "inbox":
            out(ops.inbox(b, who, ack=a.ack))
        elif a.cmd == "ack":
            out(ops.ack(b, who, a.message_id))
        elif a.cmd == "task":
            if a.tcmd == "create":
                body = a.body_file.read_text(encoding="utf-8") if a.body_file else a.body
                out(ops.create_task(b, who, a.to, a.title, body, a.after, deliver=deliver))
            elif a.tcmd == "get":
                out(ops.read_task(b, who, a.id))
            elif a.tcmd == "list":
                out(ops.list_tasks(b, who, a.state, a.mine, include_body=a.include_body))
            elif a.tcmd == "claim":
                out(ops.claim_task(b, who, a.id))
            elif a.tcmd == "update":
                report = a.report_file.read_text(encoding="utf-8") if a.report_file else None
                out(ops.update_task(b, who, a.id, a.state, a.note, report, deliver=deliver))
            elif a.tcmd == "cancel":
                out(ops.cancel_task(b, who, a.id, a.note, deliver=deliver))
            elif a.tcmd == "reassign":
                out(ops.reassign_task(b, who, a.id, a.to, a.force, deliver=deliver))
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

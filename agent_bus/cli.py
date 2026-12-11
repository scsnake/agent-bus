"""bus: command line for agent-bus (DESIGN.md 3.1).

Every command that changes the board takes --as <address> (default user:cli). A user:* sender
gets no notices back, because it has no session to deliver to. Each bus operation is one call to the
service layer (ops), the same call as in the MCP server.
"""
import argparse
import json
import sys
from pathlib import Path

from . import ops
from .adapters.agy import agy_capture
from .oslayer import check_platform
from .store import Bus, BusError
from .sweep import gc, maybe_sweep, run_sweep


def out(obj):
    print(json.dumps(obj, indent=1, ensure_ascii=False, default=str))


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="bus", description="agent-bus: tasks and messages between local agent sessions")
    p.add_argument("--as", dest="who", default="user:cli", help="sender address (default user:cli)")
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("status", help="counts by state and the oldest record of each state")
    s = sub.add_parser("send", help="send a short message")
    s.add_argument("to")
    s.add_argument("text")
    s.add_argument("--task", type=int)
    s = sub.add_parser("inbox", help="unacknowledged messages to --as")
    s = sub.add_parser("ack", help="acknowledge a message to --as (after you acted on it)")
    s.add_argument("message_id")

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

    w = sub.add_parser("sweep", help="run the automatic sweep now (end and delete records past their end time)")
    w.add_argument("--dry-run", action="store_true")
    w.add_argument("--quiet", action="store_true", help="print nothing (for an OS timer)")
    tm = sub.add_parser("timer", help="optional OS timer that runs the sweep every minute. Dry run unless --apply")
    tm.add_argument("action", choices=("install", "uninstall", "status"))
    tm.add_argument("--apply", action="store_true")
    hk = sub.add_parser("hook", help="Claude Code hooks for bus workers: reads the hook JSON on stdin; always exits 0")
    hk.add_argument("kind", choices=("pretool", "stop"))
    sub.add_parser("agy-capture", help="agy only: register this agy conversation (run from the agy agent's shell tool)")
    sub.add_parser("doctor", help="check this device's bus: settings, folder access, bus.db, timer and the CLIs. "
                                  "Exit 1 when a check fails")
    k = sub.add_parser("gc", help="manual cleanup: report folders with no task. Dry run unless --apply")
    k.add_argument("--apply", action="store_true")
    return p


def run(argv=None, bus: Bus | None = None, deliver=None) -> int:
    a = build_parser().parse_args(argv)
    if a.cmd == "hook":  # before Bus(): the hook handles its own errors and must never fail the session
        from . import hooks
        return hooks.run(a.kind, sys.stdin, sys.stdout, bus=bus, deliver=deliver)
    if a.cmd == "doctor":  # before Bus(): a bad config.json is one of its findings, not a crash
        from . import doctor
        r = doctor.run(bus.root if bus else None)
        out(r)
        return 0 if r["ok"] else 1
    b = bus or Bus()  # a Bus that run() opened, run() closes (the caller closes its own)
    try:
        if a.cmd not in ("sweep", "gc", "agy-capture"):
            maybe_sweep(b, deliver=deliver)
        if a.cmd == "agy-capture":
            out(agy_capture(b.root))
        elif a.cmd == "status":
            out(ops.status(b))
        elif a.cmd == "send":
            out(ops.send_message(b, a.who, a.to, a.text, task_id=a.task, deliver=deliver))
        elif a.cmd == "inbox":
            out(ops.inbox(b, a.who))
        elif a.cmd == "ack":
            out(ops.ack(b, a.who, a.message_id))
        elif a.cmd == "task":
            if a.tcmd == "create":
                body = a.body_file.read_text(encoding="utf-8") if a.body_file else a.body
                out(ops.create_task(b, a.who, a.to, a.title, body, a.after, deliver=deliver))
            elif a.tcmd == "get":
                out(ops.read_task(b, a.who, a.id))
            elif a.tcmd == "list":
                out(ops.list_tasks(b, a.who, a.state, a.mine))
            elif a.tcmd == "claim":
                out(ops.claim_task(b, a.who, a.id))
            elif a.tcmd == "update":
                report = a.report_file.read_text(encoding="utf-8") if a.report_file else None
                out(ops.update_task(b, a.who, a.id, a.state, a.note, report, deliver=deliver))
            elif a.tcmd == "cancel":
                out(ops.cancel_task(b, a.who, a.id, a.note, deliver=deliver))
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

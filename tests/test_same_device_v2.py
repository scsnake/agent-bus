"""Same-device improvements (DESIGN.md section 12): agy wakes, hooks, one-call tasks and compact MCP."""
import http.server
import io
import json
import os
import sys
import threading
from pathlib import Path

import pytest

from agent_bus import cli, delivery, doctor, hooks, ops, oslayer
from agent_bus.adapters import agy as ad_agy
from agent_bus.delivery import queue_message, send
from agent_bus.mcp_server import Server
from agent_bus.store import INLINE_REPORT_CHARS, Bus, Settings


def _write_agy_env(bus: Bus, conv: str, pid: int, addr: str = "127.0.0.1:1", token: str = "tok"):
    d = bus.root / "agy"
    d.mkdir(exist_ok=True)
    (d / f"{conv}.env").write_text(
        f"ANTIGRAVITY_LS_ADDRESS={addr}\nANTIGRAVITY_CSRF_TOKEN={token}\nPID={pid}\n",
        encoding="utf-8",
    )


# ---------- 12.1 Part 1: agy multi-conversation identity and instant wake flush ----------

def test_v1_agy_mcp_switches_conversation_on_same_pid(bus, monkeypatch):
    monkeypatch.setattr(oslayer, "parent_chain", lambda *a, **k: [(9999, "python"), (4243, "agy"), (1, "launchd")])
    monkeypatch.setattr(oslayer, "pid_alive", lambda pid: str(pid) == "4243")
    monkeypatch.setattr(oslayer, "proc_start", lambda pid: None)
    _write_agy_env(bus, "conv-a", 4243)
    _write_agy_env(bus, "conv-b", 4243)
    ops.lead(bus, {"kind": "agy", "native_id": "conv-b", "cwd": "/work", "raw": ["agy:conv-b"]}, "boss-b")

    states = {"conv-a": "RUN_STATE_IDLE", "conv-b": "RUN_STATE_RUNNING"}
    monkeypatch.setattr(ad_agy, "agy_run_state", lambda vals, conv, timeout=0.5: states.get(conv))

    srv = Server(bus=bus, agent="agy")
    assert srv.me({}) == "@boss-b"

    # Switch active conversation on the same agy PID: must not keep stale self.detected.
    states["conv-a"] = "RUN_STATE_RUNNING"
    states["conv-b"] = "RUN_STATE_IDLE"
    assert srv.me({}) == "agy:conv-a"

    # Ambiguous (both running, or neither running): return agy:? unless caller passes `me`.
    states["conv-b"] = "RUN_STATE_RUNNING"
    assert srv.me({}) == "agy:?"
    assert srv.me({"me": "@boss-b"}) == "@boss-b"
    assert srv.me({"me": "agy:conv-a"}) == "agy:conv-a"

    states["conv-a"] = "RUN_STATE_IDLE"
    states["conv-b"] = "RUN_STATE_IDLE"
    assert srv.me({}) == "agy:?"


def test_v1_agy_run_state_refuses_non_loopback_and_maps_states(bus, monkeypatch):
    def boom(*a, **k):
        raise AssertionError("non-loopback address must never open a socket")

    monkeypatch.setattr(ad_agy.urllib.request, "build_opener", boom)
    for bad in ("evil.example:8080", "10.0.0.1:1234", "127.0.0.1:8080/path", "user@127.0.0.1:8080", "127.0.0.1:bad"):
        assert ad_agy.agy_run_state({"ANTIGRAVITY_LS_ADDRESS": bad, "ANTIGRAVITY_CSRF_TOKEN": "tok"}, "c1") is None
    monkeypatch.undo()

    seen = []
    reply = {"state": {"runState": "RUN_STATE_IDLE"}}

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))).decode("utf-8"))
            seen.append((self.path, self.headers.get("x-antigravity-csrf-token"),
                         self.headers.get("Connect-Protocol-Version"), body))
            raw = json.dumps({"id": body["conversationId"], **reply}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, *a):
            pass

    srv = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        monkeypatch.setattr(oslayer, "pid_alive", lambda pid: str(pid) == "4243")
        monkeypatch.setattr(oslayer, "proc_start", lambda pid: None)
        _write_agy_env(bus, "conv-live", 4243, addr=f"127.0.0.1:{port}", token="csrf-xyz")

        assert ad_agy.state_native(bus, "conv-live") == "idle"
        assert seen[-1] == ("/product.v1.ConversationService/GetConversation", "csrf-xyz", "1",
                            {"conversationId": "conv-live"})

        reply["state"]["runState"] = "RUN_STATE_RUNNING"
        assert ad_agy.state_native(bus, "conv-live") == "busy"

        reply["state"]["runState"] = "RUN_STATE_CANCELLING"
        assert ad_agy.state_native(bus, "conv-live") == "busy"
    finally:
        srv.shutdown()
        srv.server_close()

    # Unreachable loopback port falls back to "live".
    _write_agy_env(bus, "conv-down", 4243, addr=f"127.0.0.1:{port}", token="csrf-xyz")
    assert ad_agy.state_native(bus, "conv-down") == "live"


def test_v1_capture_and_join_flush_failed_wakes_but_skip_inflight(bus, clock, outbox, monkeypatch):
    monkeypatch.setattr(oslayer, "proc_start", lambda pid: None)
    env = {"ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:1", "ANTIGRAVITY_CSRF_TOKEN": "sec",
           "ANTIGRAVITY_CONVERSATION_ID": "conv-lead"}
    chain = [(5000, "zsh"), (4243, "agy"), (1, "launchd")]

    # Lead node exists (resumed after restart, so token is missing).
    r_lead = ops.lead(bus, {"kind": "agy", "native_id": "conv-lead", "cwd": "/work", "raw": ["agy:conv-lead"]},
                      "boss", deliver=outbox)
    assert "End your turn after task_create" in r_lead["guide"]
    assert "TimerCondition" in r_lead["guide"]

    def fail_deliver(*a):
        raise RuntimeError("no token for agy conversation conv-lead")

    # 1) Failed delivery (attempts=1, error set): must be flushed at once on capture_agy.
    m_failed = send(bus, "claude:w1", "@boss", "task 1 done: ok", task_id=1, deliver=fail_deliver)
    assert m_failed["state"] == "queued" and m_failed["attempts"] == 1 and m_failed["error"]

    # 2) In-flight delivery (attempts=1, error=None): must NOT be retried by flush.
    m_inflight = queue_message(bus, "claude:w1", "@boss", "in flight msg")
    assert bus.claim_attempt(m_inflight)

    # 3) Expired message: must NOT be flushed.
    m_exp = send(bus, "claude:w1", "@boss", "old msg", deliver=fail_deliver)
    bus.db.execute("UPDATE messages SET expires_at=? WHERE id=?", (clock() - 10, m_exp["id"]))

    res = ops.capture_agy(bus, env=env, chain=chain, deliver=outbox)
    assert res["flushed"] == 1
    assert "sec" not in json.dumps(res)
    assert bus.message(m_failed["id"])["state"] == "delivered"
    assert bus.message(m_inflight["id"])["state"] == "queued"
    assert bus.message(m_inflight["id"])["attempts"] == 1
    assert bus.message(m_exp["id"])["state"] == "queued"

    # Also test ops.join / ops.lead flushing a failed wake addressed to the node.
    m_failed2 = send(bus, "claude:w1", "@boss", "task 2 done: ok", task_id=2, deliver=fail_deliver)
    assert m_failed2["state"] == "queued"
    r2 = ops.lead(bus, {"kind": "agy", "native_id": "conv-lead", "cwd": "/work", "raw": ["agy:conv-lead"]},
                  "boss", deliver=outbox)
    assert r2["flushed"] == 1
    assert bus.message(m_failed2["id"])["state"] == "delivered"


# ---------- 12.2 Part 2: agy PreInvocation hook and doctor check ----------

def test_v2_agy_pre_non_bus_session_opens_no_bus(tmp_path, monkeypatch):
    root = tmp_path / "never-created-bus"
    monkeypatch.setenv("AGENT_BUS_DIR", str(root))
    opened = []

    def fail_open(*a, **k):
        opened.append(1)
        raise RuntimeError("agy-pre must not open Bus() for a non-bus conversation")

    monkeypatch.setattr(hooks, "Bus", fail_open)
    out = io.StringIO()
    assert hooks.run("agy-pre", io.StringIO(json.dumps({"conversationId": "plain-conv", "invocationNum": 0})), out) == 0
    assert json.loads(out.getvalue()) == {}
    assert opened == [] and not root.exists()

    # Even when bus.db exists, an unrelated conversation must not open Bus().
    monkeypatch.undo()
    b = Bus(root=root)
    b.close()
    monkeypatch.setenv("AGENT_BUS_DIR", str(root))
    monkeypatch.setattr(hooks, "Bus", fail_open)
    out2 = io.StringIO()
    assert hooks.run("agy-pre", io.StringIO(json.dumps({"conversationId": "plain-conv", "invocationNum": 0})), out2) == 0
    assert json.loads(out2.getvalue()) == {}
    assert opened == []

    # Malformed stdin still outputs valid empty JSON object `{}` and exits 0.
    monkeypatch.undo()
    monkeypatch.setenv("AGENT_BUS_DIR", str(root))
    out3 = io.StringIO()
    assert hooks.run("agy-pre", io.StringIO("not-json"), out3) == 0
    assert json.loads(out3.getvalue()) == {}


def test_v2_agy_pre_warns_missing_token_only_on_invocation_zero(bus, monkeypatch):
    ops.lead(bus, {"kind": "agy", "native_id": "conv-lead", "cwd": "/work", "raw": ["agy:conv-lead"]}, "boss")

    out0 = io.StringIO()
    assert hooks.run("agy-pre", io.StringIO(json.dumps({"conversationId": "conv-lead", "invocationNum": 0})),
                     out0, bus=bus) == 0
    d0 = json.loads(out0.getvalue())
    assert set(d0) == {"injectSteps"} and len(d0["injectSteps"]) == 1
    msg = d0["injectSteps"][0]["systemMessage"]["systemMessage"]
    assert "bus agy-capture" in msg and "@boss" in msg

    # invocationNum > 0: debounced (no repeated token warning).
    out1 = io.StringIO()
    assert hooks.run("agy-pre", io.StringIO(json.dumps({"conversationId": "conv-lead", "invocationNum": 1})),
                     out1, bus=bus) == 0
    assert json.loads(out1.getvalue()) == {}

    # Once a live token file exists, invocationNum == 0 warns nothing.
    monkeypatch.setattr(oslayer, "pid_alive", lambda pid: str(pid) == "4243")
    monkeypatch.setattr(oslayer, "proc_start", lambda pid: None)
    _write_agy_env(bus, "conv-lead", 4243)
    out2 = io.StringIO()
    assert hooks.run("agy-pre", io.StringIO(json.dumps({"conversationId": "conv-lead", "invocationNum": 0})),
                     out2, bus=bus) == 0
    assert json.loads(out2.getvalue()) == {}


def test_v2_agy_pre_delivers_queued_once_and_skips_delivered(bus, outbox, monkeypatch, capsys):
    monkeypatch.setattr(oslayer, "pid_alive", lambda pid: str(pid) == "4243")
    monkeypatch.setattr(oslayer, "proc_start", lambda pid: None)
    _write_agy_env(bus, "conv-lead", 4243)
    ops.lead(bus, {"kind": "agy", "native_id": "conv-lead", "cwd": "/work", "raw": ["agy:conv-lead"]},
             "boss", deliver=outbox)

    # Already delivered message: must NOT be re-injected by the hook.
    m_del = send(bus, "claude:w1", "@boss", "already delivered text", deliver=outbox)
    assert m_del["state"] == "delivered"

    # Queued (undelivered) message: must be injected mid-turn (even at invocationNum=3) and marked delivered.
    m_q = queue_message(bus, "claude:w1", "@boss", "queued secret report")
    assert m_q["state"] == "queued"

    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps({"conversationId": "conv-lead", "invocationNum": 3})))
    assert cli.run(["hook", "agy-pre"], bus=bus) == 0
    d = json.loads(capsys.readouterr().out)
    assert set(d) == {"injectSteps"} and len(d["injectSteps"]) == 1
    assert set(d["injectSteps"][0]) == {"systemMessage"}
    assert set(d["injectSteps"][0]["systemMessage"]) == {"systemMessage"}
    text = d["injectSteps"][0]["systemMessage"]["systemMessage"]
    assert "queued secret report" in text and "already delivered text" not in text
    assert bus.message(m_q["id"])["state"] == "delivered"

    # Second call injects nothing.
    out2 = io.StringIO()
    assert hooks.run("agy-pre", io.StringIO(json.dumps({"conversationId": "conv-lead", "invocationNum": 4})),
                     out2, bus=bus) == 0
    assert json.loads(out2.getvalue()) == {}


def test_v2_doctor_checks_agy_hook(tmp_path, monkeypatch):
    from agent_bus import servers
    root = tmp_path / "bus"
    home = tmp_path / "home"
    monkeypatch.setenv("AGENT_BUS_DIR", str(root))
    monkeypatch.delenv("GEMINI_CONFIG_DIR", raising=False)
    monkeypatch.setattr(servers, "mcp_servers", lambda now=None: [])
    monkeypatch.setattr(oslayer, "which", lambda name: str(tmp_path / name))
    Bus(root=root).close()

    r1 = doctor.run(root=root, runner=lambda cmd, timeout=15: (0, "1.0.0\n"), home=home)
    by1 = {c["check"]: c for c in r1["checks"]}
    assert r1["ok"] is True
    assert by1["agy hooks"]["ok"] is None

    hooks_file = home / ".gemini" / "config" / "hooks.json"
    hooks_file.parent.mkdir(parents=True)
    # agy-pretool alone must not match agy-pre via substring.
    hooks_file.write_text(json.dumps({"agent-bus": {"PreToolUse": [{"matcher": "ask_question",
                                                                    "hooks": [{"command": "bus hook agy-pretool"}]}]}}),
                          encoding="utf-8")
    r_only_pretool = doctor.run(root=root, runner=lambda cmd, timeout=15: (0, "1.0.0\n"), home=home)
    by_only = {c["check"]: c for c in r_only_pretool["checks"]}
    assert by_only["agy hooks"]["ok"] is None

    hooks_file.write_text(json.dumps({"agent-bus": {"PreInvocation": [{"command": "bus hook agy-pre"}]}}),
                          encoding="utf-8")
    r2 = doctor.run(root=root, runner=lambda cmd, timeout=15: (0, "1.0.0\n"), home=home)
    by2 = {c["check"]: c for c in r2["checks"]}
    assert by2["agy hooks"]["ok"] is True
    assert "agy-pretool" in by2["agy hooks"]["detail"]

    # Wrong matcher (run_command) or disabled group must not report agy-pretool as installed.
    hooks_file.write_text(json.dumps({
        "agent-bus": {
            "PreInvocation": [{"command": "bus hook agy-pre"}],
            "PreToolUse": [{"matcher": "run_command", "hooks": [{"command": "bus hook agy-pretool"}]}],
        },
        "disabled-bus": {
            "enabled": False,
            "PreToolUse": [{"matcher": "ask_question", "hooks": [{"command": "bus hook agy-pretool"}]}],
        },
    }), encoding="utf-8")
    r_bad_matcher = doctor.run(root=root, runner=lambda cmd, timeout=15: (0, "1.0.0\n"), home=home)
    by_bm = {c["check"]: c for c in r_bad_matcher["checks"]}
    assert by_bm["agy hooks"]["ok"] is True
    assert "agy-pre and agy-pretool found" not in by_bm["agy hooks"]["detail"]

    hooks_file.write_text(json.dumps({
        "agent-bus": {
            "PreInvocation": [{"command": "bus hook agy-pre"}],
            "PreToolUse": [{"matcher": "ask_question", "hooks": [{"command": "bus hook agy-pretool"}]}],
        }
    }), encoding="utf-8")
    r3 = doctor.run(root=root, runner=lambda cmd, timeout=15: (0, "1.0.0\n"), home=home)
    by3 = {c["check"]: c for c in r3["checks"]}
    assert by3["agy hooks"]["ok"] is True
    assert "agy-pre and agy-pretool found" in by3["agy hooks"]["detail"]


def test_v2_agy_pretool_non_bus_session_opens_no_bus(tmp_path, monkeypatch):
    root = tmp_path / "never-created-bus"
    monkeypatch.setenv("AGENT_BUS_DIR", str(root))
    opened = []

    def fail_open(*a, **k):
        opened.append(1)
        raise RuntimeError("agy-pretool must not open Bus() for a non-bus conversation")

    monkeypatch.setattr(hooks, "Bus", fail_open)
    payload = {"conversationId": "plain-conv", "rootConversationId": "plain-conv",
               "toolCall": {"name": "ask_question", "args": {"questions": []}}}
    out = io.StringIO()
    assert hooks.run("agy-pretool", io.StringIO(json.dumps(payload)), out) == 0
    assert json.loads(out.getvalue()) == {"decision": "allow"}
    assert opened == [] and not root.exists()

    # Malformed stdin and non-dict JSON still allow, exit 0, and stay strictly read-only.
    for raw in ("not-json", "[]"):
        o = io.StringIO()
        assert hooks.run("agy-pretool", io.StringIO(raw), o) == 0
        assert json.loads(o.getvalue()) == {"decision": "allow"}
        assert opened == [] and not root.exists()


def test_v2_agy_pretool_denies_ask_question_during_open_task(tmp_path, monkeypatch, capsys):
    root = tmp_path / "bus"
    monkeypatch.setenv("AGENT_BUS_DIR", str(root))
    b = Bus(root=root)
    try:
        ops.lead(b, {"kind": "claude", "native_id": "lead-1", "cwd": "/work", "raw": ["claude:boss"]}, "boss")
        ops.join(b, {"kind": "agy", "native_id": "conv-w1", "cwd": "/work", "raw": ["agy:conv-w1"]}, "w1", lead="@boss")
        t = ops.create_task(b, "@boss", "@w1", "do work", "body")["task"]
        ops.claim_task(b, "@w1", t["id"])

        # Non-ask tool is always allowed.
        out_cmd = io.StringIO()
        assert hooks.run("agy-pretool", io.StringIO(json.dumps({
            "conversationId": "conv-w1", "toolCall": {"name": "run_command"},
        })), out_cmd) == 0
        assert json.loads(out_cmd.getvalue()) == {"decision": "allow"}

        # Main worker calling ask_question is denied via read-only path (bus=None), including relative AGENT_BUS_DIR.
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("AGENT_BUS_DIR", "bus")
        monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps({
            "conversationId": "conv-w1", "rootConversationId": "conv-w1",
            "toolCall": {"name": "ask_question"},
        })))
        assert cli.run(["hook", "agy-pretool"]) == 0
        res = json.loads(capsys.readouterr().out)
        assert res["decision"] == "deny"
        assert f'task_update({t["id"]}, "blocked"' in res["reason"]
        monkeypatch.setenv("AGENT_BUS_DIR", str(root))

        # Subagent spawned by the worker is also denied via rootConversationId.
        out_sub = io.StringIO()
        assert hooks.run("agy-pretool", io.StringIO(json.dumps({
            "conversationId": "sub-conv-99", "rootConversationId": "conv-w1",
            "toolCall": {"name": "ask_question"},
        })), out_sub, bus=b) == 0
        sub_res = json.loads(out_sub.getvalue())
        assert sub_res["decision"] == "deny" and f"task {t['id']}" in sub_res["reason"]

        # Once the task finishes, ask_question is allowed again.
        ops.update_task(b, "@w1", t["id"], "done", "finished")
        out_done = io.StringIO()
        assert hooks.run("agy-pretool", io.StringIO(json.dumps({
            "conversationId": "conv-w1", "rootConversationId": "conv-w1",
            "toolCall": {"name": "ask_question"},
        })), out_done) == 0
        assert json.loads(out_done.getvalue()) == {"decision": "allow"}
    finally:
        b.close()


# ---------- 12.3 Part 3: one-call task start, inline reports and auto-ack inbox ----------

def _fake_argv_clis(tmp_path, monkeypatch):
    log = tmp_path / "argv.jsonl"
    fake = tmp_path / "fake_cli.py"
    fake.write_text(
        "import json, sys\n"
        f"with open({str(log)!r}, 'a', encoding='utf-8') as f:\n"
        "    f.write(json.dumps(sys.argv[1:]) + '\\n')\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(oslayer, "command", lambda name, which: [sys.executable, str(fake), name])
    return log


def test_v3_pointer_routes_claim_get_and_inbox_without_leaking_secrets(tmp_path, monkeypatch):
    secret = "TOP-SECRET-991a"
    log = _fake_argv_clis(tmp_path, monkeypatch)
    b = Bus(root=tmp_path / "bus", settings=Settings(argv_text="pointer"))
    try:
        _write_agy_env(b, "lead1", os.getpid())
        # 1) New task wake -> points directly to task_claim(id), zero secret in argv.
        t = ops.create_task(b, "agy:lead1", "codex:w1", f"title {secret}", f"body {secret}")["task"]
        rows = [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()]
        wake_argv = " ".join(rows[-1])
        assert f"task_claim({t['id']})" in wake_argv and secret not in wake_argv
        assert "bus_inbox" not in wake_argv

        # 2) Worker claims and finishes with done/blocked/failed -> points creator to task_get(id), zero secret.
        claimed = ops.claim_task(b, "codex:w1", t["id"])
        assert claimed["body"] == f"body {secret}"
        ops.update_task(b, "codex:w1", t["id"], "blocked", note=f"q {secret}")
        rows = [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()]
        blocked_argv = " ".join(rows[-1])
        assert f"Task {t['id']} is blocked" in blocked_argv and f"task_get({t['id']})" in blocked_argv
        assert secret not in blocked_argv

        ops.update_task(b, "codex:w1", t["id"], "done", note=f"done {secret}", report=f"rep {secret}")
        rows = [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()]
        done_argv = " ".join(rows[-1])
        assert f"Task {t['id']} is done" in done_argv and f"task_get({t['id']})" in done_argv
        assert secret not in done_argv

        # 3) Plain bus_send (with task_id) and cancel -> must point to bus_inbox(ack=true), NOT task_get.
        ops.send_message(b, "agy:lead1", "codex:w1", f"answer {secret}", task_id=t["id"])
        rows = [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()]
        send_argv = " ".join(rows[-1])
        assert "bus_inbox(ack=true)" in send_argv and "task_get" not in send_argv and secret not in send_argv

        t2 = ops.create_task(b, "agy:lead1", "codex:w1", "second", "body")["task"]
        ops.claim_task(b, "codex:w1", t2["id"])
        ops.cancel_task(b, "agy:lead1", t2["id"], note=f"stop {secret}")
        rows = [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()]
        cancel_argv = " ".join(rows[-1])
        assert "bus_inbox(ack=true)" in cancel_argv and "task_get" not in cancel_argv and secret not in cancel_argv
    finally:
        b.close()


def test_v3_read_task_inlines_report_and_truncates_over_limit(bus, outbox):
    t = ops.create_task(bus, "claude:lead", "codex:w1", "work", "do it", deliver=outbox)["task"]
    ops.claim_task(bus, "codex:w1", t["id"])

    r0 = ops.read_task(bus, "claude:lead", t["id"])
    assert r0["report"] is None and r0["report_truncated"] is False

    short_rep = "A" * 2048
    ops.update_task(bus, "codex:w1", t["id"], "running", "part 1", report=short_rep, deliver=outbox)
    r1 = ops.read_task(bus, "claude:lead", t["id"])
    assert r1["report"] == short_rep and r1["report_truncated"] is False

    long_rep = "B" * (INLINE_REPORT_CHARS + 500)
    ops.update_task(bus, "codex:w1", t["id"], "done", "all done", report=long_rep, deliver=outbox)
    r2 = ops.read_task(bus, "claude:lead", t["id"])
    assert len(r2["report"]) == INLINE_REPORT_CHARS and r2["report"] == long_rep[:INLINE_REPORT_CHARS]
    assert r2["report_truncated"] is True
    assert Path(r2["report_path"]).read_text(encoding="utf-8") == long_rep


def test_v3_inbox_ack_is_atomic_and_optional(bus, outbox, capsys):
    m1 = send(bus, "claude:lead", "codex:w1", "first", deliver=outbox)
    # Default ack=False: unlocked peek, message stays delivered.
    seen_tx = []
    real_inbox = bus.inbox

    def spy_inbox(who):
        seen_tx.append(bus.db.in_transaction)
        return real_inbox(who)

    bus.inbox = spy_inbox
    peek = ops.inbox(bus, "codex:w1")
    assert [m["id"] for m in peek] == [m1["id"]] and peek[0]["state"] == "delivered"
    assert seen_tx[-1] is False
    assert bus.message(m1["id"])["state"] == "delivered"

    # ack=True: reads and acks in one transaction; a message added later is untouched.
    got = ops.inbox(bus, "codex:w1", ack=True)
    assert seen_tx[-1] is True
    assert [m["id"] for m in got] == [m1["id"]] and got[0]["state"] == "acked"
    assert bus.message(m1["id"])["state"] == "acked"
    assert ops.inbox(bus, "codex:w1") == []

    # Verify CLI --ack and MCP ack=True.
    m2 = send(bus, "claude:lead", "codex:w1", "second", deliver=outbox)
    assert cli.run(["--as", "codex:w1", "inbox", "--ack"], bus=bus, deliver=outbox) == 0
    cli_rows = json.loads(capsys.readouterr().out)
    assert [m["id"] for m in cli_rows] == [m2["id"]] and cli_rows[0]["state"] == "acked"
    assert bus.message(m2["id"])["state"] == "acked"

    m3 = send(bus, "claude:lead", "codex:w1", "third", deliver=outbox)
    srv = Server(bus=bus, agent="codex", deliver=outbox)
    mcp_rows = srv.call("bus_inbox", {"me": "codex:w1", "ack": True})
    assert [m["id"] for m in mcp_rows] == [m3["id"]] and mcp_rows[0]["state"] == "acked"
    assert bus.message(m3["id"])["state"] == "acked"


# ---------- 12.4 Part 4: lean task_list and compact per-agent MCP surface ----------

def test_v4_task_list_strips_body_unless_requested(bus, outbox, capsys):
    big_body = "Z" * 5120
    t = ops.create_task(bus, "claude:lead", "codex:w1", "big task", big_body, deliver=outbox)["task"]

    # Default: body omitted, body_chars present (both mine=False and mine=True).
    for mine in (False, True):
        rows = ops.list_tasks(bus, "claude:lead", mine=mine)
        assert len(rows) == 1 and rows[0]["id"] == t["id"]
        assert "body" not in rows[0] and rows[0]["body_chars"] == 5120

    # CLI default vs --full
    assert cli.run(["--as", "claude:lead", "task", "list"], bus=bus, deliver=outbox) == 0
    cli_lean = json.loads(capsys.readouterr().out)
    assert "body" not in cli_lean[0] and cli_lean[0]["body_chars"] == 5120

    assert cli.run(["--as", "claude:lead", "task", "list", "--full"], bus=bus, deliver=outbox) == 0
    cli_full = json.loads(capsys.readouterr().out)
    assert cli_full[0]["body"] == big_body and cli_full[0]["body_chars"] == 5120

    # MCP default vs include_body=True
    srv = Server(bus=bus, agent="codex", deliver=outbox)
    mcp_lean = srv.call("task_list", {"me": "codex:w1", "mine": True})
    assert "body" not in mcp_lean[0] and mcp_lean[0]["body_chars"] == 5120
    mcp_full = srv.call("task_list", {"me": "codex:w1", "mine": True, "include_body": True})
    assert mcp_full[0]["body"] == big_body


def test_v4_tools_for_claude_omits_me_and_shell_only_node_tools(bus, outbox, monkeypatch):
    from agent_bus.adapters import claude as ad_claude
    s_claude = Server(bus=bus, agent="claude", deliver=outbox)
    c_tools = s_claude.handle({"method": "tools/list"})["tools"]
    c_names = {t["name"] for t in c_tools}
    assert len(c_tools) == 14
    assert not (c_names & {"bus_join", "bus_leave", "bus_node"})
    assert all("me" not in t["inputSchema"]["properties"] for t in c_tools)
    assert len(json.dumps(c_tools)) < 4000

    # Direct Server.call("bus_join", ...) still works for Claude.
    monkeypatch.setattr(ad_claude, "claude_session_pid", lambda: 4242)
    monkeypatch.setattr(ad_claude, "claude_session_name", lambda pid: "boss-tab")
    monkeypatch.setattr(ad_claude, "entry_for_pid", lambda pid: {"sessionId": "sid-b", "name": "boss-tab",
                                                                 "cwd": "/work"} if pid == 4242 else None)
    s_claude2 = Server(bus=bus, agent="claude", deliver=outbox)
    assert s_claude2.call("bus_join", {"role": "orchestrator", "name": "boss"})["address"] == "@boss"

    for kind in ("codex", "agy"):
        tools = Server(bus=bus, agent=kind, deliver=outbox).handle({"method": "tools/list"})["tools"]
        assert len(tools) == 17
        assert all("me" in t["inputSchema"]["properties"] for t in tools)
        assert len(json.dumps(tools)) < 5700


def test_v4_initialize_returns_instructions(bus):
    init = Server(bus=bus, agent="agy").handle({"method": "initialize", "params": {"protocolVersion": "2025-06-18"}})
    ins = init.get("instructions") or ""
    assert 100 < len(ins) < 900
    for word in ("task_claim", "task_get", "bus_inbox", "task_create"):
        assert word in ins


def test_agy160_mcp_readonly_hints_only_on_pure_reads(bus, outbox):
    """agy 1.6.0 auto mode auto-approves readOnlyHint:true tools; only strictly write-free tools get it."""
    for kind in ("agy", "claude", "codex"):
        tools = {t["name"]: t for t in Server(bus=bus, agent=kind, deliver=outbox).handle({"method": "tools/list"})["tools"]}
        for ro in ("bus_whoami", "bus_list"):
            ann = tools[ro].get("annotations") or {}
            assert ann.get("readOnlyHint") is True and ann.get("destructiveHint") is False
        # Conditionally mutating / write tools MUST NOT advertise readOnlyHint=True
        for mut in ("bus_inbox", "task_get", "task_list", "task_claim", "task_update",
                    "task_create", "task_cancel", "bus_send", "bus_ack",
                    "file_reserve", "file_release"):
            ann = tools[mut].get("annotations") or {}
            assert not ann.get("readOnlyHint"), f"{mut} mutates DB and must not advertise readOnlyHint"


def test_agy160_profile_real_home_resolution(tmp_path, monkeypatch):
    """Inside agy-profile (HOME=profile, AGY_PROFILE_REAL_HOME=real), bus uses real home for shared state
    and active profile first (with real-home fallback) for agy conversation model DBs."""
    import sqlite3
    from agent_bus import daemon, hub, oslayer, store, timer
    from agent_bus.adapters import agy as ad_agy, claude as ad_claude

    prof = tmp_path / "profile-home"
    real = tmp_path / "real-home"
    prof.mkdir()
    real.mkdir()
    monkeypatch.setenv("HOME", str(prof))
    monkeypatch.setenv("USERPROFILE", str(prof))
    monkeypatch.setenv("AGY_PROFILE_REAL_HOME", str(real))
    monkeypatch.delenv("AGENT_BUS_DIR", raising=False)
    monkeypatch.delenv("CLAUDE_CONFIG_DIR", raising=False)

    assert oslayer.user_home() == real
    assert store.bus_dir() == real / ".agent-bus"
    assert ad_claude.claude_sessions_dir() == real / ".claude" / "sessions"
    assert str(real / ".local" / "bin") in oslayer.extra_path()

    # Service installers target real home, never the profile sandbox
    p_timer = timer.plan("install", platform="darwin", uid=501)
    assert all(str(real) in k for k in p_timer["write"])
    p_daemon = daemon.plan("install", platform="linux", uid=1000)
    assert all(str(real) in k for k in p_daemon["write"])
    hdir = real / ".agent-bus" / "hub"
    hub.init_hub(hdir, host="127.0.0.1", port=8795, apply=True)
    p_hub = hub.plan_service("install", hdir, platform="linux", uid=1000)
    assert all(str(real) in k for k in p_hub["write"])

    # agy model_native checks active profile home first, then falls back to real home
    cid = "11111111-2222-3333-4444-555555555555"
    for base, model_bytes in ((real, b"gemini-4-neon-low"), (prof, b"gemini-4-neon-high")):
        db = base / ".gemini" / "antigravity-cli" / "conversations" / f"{cid}.db"
        db.parent.mkdir(parents=True, exist_ok=True)
        con = sqlite3.connect(db)
        con.execute("CREATE TABLE executor_metadata (idx INTEGER, data BLOB)")
        con.execute("INSERT INTO executor_metadata VALUES (1, ?)", (model_bytes,))
        con.commit()
        con.close()
        if base == real:
            assert ad_agy.model_native(None, cid) == "~gemini-4-neon-low"
        else:
            assert ad_agy.model_native(None, cid) == "~gemini-4-neon-high"

    # Non-existent AGY_PROFILE_REAL_HOME falls back safely to Path.home()
    monkeypatch.setenv("AGY_PROFILE_REAL_HOME", str(tmp_path / "does-not-exist"))
    assert oslayer.user_home() == prof


# ---------- Dogfooding fixes: 4 KB inline report + smart body omission + passive FYI (wake=False) ----------

def test_v5_read_task_omits_body_when_report_present_and_4kb_inline(bus, outbox, capsys):
    assert INLINE_REPORT_CHARS == 4096
    big_body = "P" * 5120
    t = ops.create_task(bus, "claude:lead", "codex:w1", "audit", big_body, deliver=outbox)["task"]
    ops.claim_task(bus, "codex:w1", t["id"])

    # Before a report exists: default includes body + body_chars; explicit include_body=False omits it.
    r0 = ops.read_task(bus, "claude:lead", t["id"])
    assert r0["body"] == big_body and r0["body_chars"] == 5120 and r0["report"] is None
    r0_lean = ops.read_task(bus, "claude:lead", t["id"], include_body=False)
    assert "body" not in r0_lean and r0_lean["body_chars"] == 5120

    # Once a report exists (>4 KB): default omits body (keeping body_chars) and truncates inline report to 4 KB.
    long_rep = "R" * (INLINE_REPORT_CHARS + 500)
    ops.update_task(bus, "codex:w1", t["id"], "done", "finished", report=long_rep, deliver=outbox)

    r1 = ops.read_task(bus, "claude:lead", t["id"])
    assert "body" not in r1 and r1["body_chars"] == 5120
    assert len(r1["report"]) == 4096 and r1["report_truncated"] is True

    # Explicit include_body=True restores body alongside the report (ops, CLI --full, MCP).
    r1_full = ops.read_task(bus, "claude:lead", t["id"], include_body=True)
    assert r1_full["body"] == big_body and r1_full["report"] == long_rep[:4096]

    assert cli.run(["--as", "claude:lead", "task", "get", str(t["id"])], bus=bus, deliver=outbox) == 0
    cli_default = json.loads(capsys.readouterr().out)
    assert "body" not in cli_default and cli_default["body_chars"] == 5120

    assert cli.run(["--as", "claude:lead", "task", "get", str(t["id"]), "--full"], bus=bus, deliver=outbox) == 0
    cli_full = json.loads(capsys.readouterr().out)
    assert cli_full["body"] == big_body

    srv = Server(bus=bus, agent="claude", deliver=outbox)
    mcp_default = srv.call("task_get", {"me": "claude:lead", "task_id": t["id"]})
    assert "body" not in mcp_default and mcp_default["body_chars"] == 5120
    mcp_full = srv.call("task_get", {"me": "claude:lead", "task_id": t["id"], "include_body": True})
    assert mcp_full["body"] == big_body


def test_v5_send_passive_fyi_no_wake_local(bus, outbox, clock, capsys):
    from agent_bus import sweep as sw

    # ops, CLI --no-wake, and MCP wake=False all store state='passive' and never call deliver.
    m1 = ops.send_message(bus, "claude:lead", "codex:w1", "fyi 1", deliver=outbox, wake=False)
    assert m1["state"] == "passive" and outbox.sent == []

    assert cli.run(["--as", "claude:lead", "send", "codex:w1", "fyi 2", "--no-wake"], bus=bus, deliver=outbox) == 0
    m2 = json.loads(capsys.readouterr().out)
    assert m2["state"] == "passive" and outbox.sent == []

    srv = Server(bus=bus, agent="claude", deliver=outbox)
    m3 = srv.call("bus_send", {"me": "claude:lead", "to": "codex:w1", "text": "fyi 3", "wake": False})
    assert m3["state"] == "passive" and outbox.sent == []

    # Visible to unread_count and inbox, invisible to queued_for / flush_inbox.
    assert bus.unread_count("codex:w1") == 3
    assert bus.queued_for(["codex:w1"]) == []
    assert ops.flush_inbox(bus, ["codex:w1"], deliver=outbox) == []
    assert outbox.sent == []

    # Readdress (join / rename) carries open passive messages along.
    bus.add_node("w1", "codex", "w1", "worker", None, cwd="/work")
    moved = bus.readdress(["codex:w1"], "@w1")
    assert moved["messages"] == 3
    assert bus.unread_count("@w1") == 3

    # Ack via bus.ack and ops.inbox(ack=True) both work on passive messages.
    assert bus.ack(m1["id"], "@w1")["state"] == "acked"
    got = ops.inbox(bus, "@w1", ack=True)
    assert {m["id"] for m in got} == {m2["id"], m3["id"]}
    assert all(m["state"] == "acked" for m in got)
    assert bus.unread_count("@w1") == 0

    # Automatic task acks (task_claim / task_update / task_get) MUST NOT swallow passive FYIs.
    t = ops.create_task(bus, "claude:lead", "codex:w3", "work", "body", deliver=outbox)["task"]
    outbox.sent.clear()
    fyi_worker = ops.send_message(bus, "claude:lead", "codex:w3", "worker fyi", task_id=t["id"],
                                  deliver=outbox, wake=False)
    fyi_lead = ops.send_message(bus, "codex:w3", "claude:lead", "lead fyi", task_id=t["id"],
                                deliver=outbox, wake=False)
    assert outbox.sent == []
    ops.claim_task(bus, "codex:w3", t["id"])
    assert bus.message(fyi_worker["id"])["state"] == "passive"
    ops.update_task(bus, "codex:w3", t["id"], "done", "all set", deliver=outbox)
    assert bus.message(fyi_worker["id"])["state"] == "passive"
    ops.read_task(bus, "claude:lead", t["id"])
    assert bus.message(fyi_lead["id"])["state"] == "passive"
    assert [m["id"] for m in ops.inbox(bus, "codex:w3", ack=True)] == [fyi_worker["id"]]
    assert [m["id"] for m in ops.inbox(bus, "claude:lead", ack=True)] == [fyi_lead["id"]]
    outbox.sent.clear()

    # Sweep: never retries passive messages; when expired, marks 'expired' (NEVER 'bounced', no bounce notice).
    m4 = ops.send_message(bus, "claude:lead", "codex:w2", "fyi expire", deliver=outbox, wake=False)
    clock.advance(bus.settings.retry_after + 10)
    res1 = sw.sweep(bus, liveness=lambda _: True, deliver=outbox)
    assert res1 == [] and bus.message(m4["id"])["state"] == "passive" and outbox.sent == []

    clock.advance(bus.settings.message_ttl + 10)
    res2 = sw.sweep(bus, liveness=lambda _: True, deliver=outbox)
    assert ("expire", m4["id"]) in res2
    assert bus.message(m4["id"])["state"] == "expired"
    assert outbox.sent == [] and ops.inbox(bus, "claude:lead") == []

    # agy-pre hook injects passive messages on the next real user turn, once only.
    cid = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
    m5 = ops.send_message(bus, "claude:lead", f"agy:{cid}", "fyi for next turn", deliver=outbox, wake=False)
    assert m5["state"] == "passive" and outbox.sent == []
    assert hooks.agy_hook_target(cid, root=bus.root, now=clock())[1] is True

    buf = io.StringIO()
    assert hooks.run("agy-pre", io.StringIO(json.dumps({"conversationId": cid, "invocationNum": 1})),
                     buf, bus=bus) == 0
    first = json.loads(buf.getvalue())
    assert "fyi for next turn" in first["injectSteps"][0]["systemMessage"]["systemMessage"]
    assert bus.message(m5["id"])["state"] == "delivered"

    buf2 = io.StringIO()
    assert hooks.run("agy-pre", io.StringIO(json.dumps({"conversationId": cid, "invocationNum": 1})),
                     buf2, bus=bus) == 0
    assert json.loads(buf2.getvalue()) == {}


def test_v5_send_passive_fyi_cross_device(tmp_path, clock, outbox):
    from agent_bus import envelope, sync
    from agent_bus.relay.fake import FakeHub
    from agent_bus.store import BusError, Settings

    hub = FakeHub()
    r_mac, r_gpu = hub.relay("mac"), hub.relay("gpu")
    mac = Bus(root=tmp_path / "mac",
              settings=Settings(cross_device=True, device_id="mac"), now=clock)
    gpu = Bus(root=tmp_path / "gpu",
              settings=Settings(cross_device=True, device_id="gpu"), now=clock)
    try:
        mac.add_node("lead", "claude", "lead", "orchestrator", None, cwd="/work")
        gpu.add_node("worker", "codex", "worker", "worker", None, cwd="/work")
        # Envelope validation rejects non-boolean wake.
        bad = envelope.make_envelope("message", "mac", "gpu", "mac/@lead", "gpu/@w", {"text": "hi"})
        bad["payload"]["wake"] = "false"
        with pytest.raises(BusError, match="wake"):
            envelope.validate_envelope(bad)

        # Passive FYI crosses the relay and lands as state='passive' with 0 deliver calls.
        ops.send_message(mac, "@lead", "gpu/@worker", "cross-host fyi", wake=False)
        assert sync.flush_outbox(mac, r_mac)["sent"] == 1
        res = sync.pull_and_apply(gpu, r_gpu, deliver=outbox)
        assert res["applied"] == 1 and outbox.sent == []
        inbox = ops.inbox(gpu, "@worker")
        assert len(inbox) == 1 and inbox[0]["state"] == "passive" and "cross-host fyi" in inbox[0]["body"]

        # Normal wake=True still wakes the recipient.
        ops.send_message(mac, "@lead", "gpu/@worker", "wake me", wake=True)
        assert sync.flush_outbox(mac, r_mac)["sent"] == 1
        res2 = sync.pull_and_apply(gpu, r_gpu, deliver=outbox)
        assert res2["applied"] == 1 and len(outbox.sent) == 1
    finally:
        mac.close()
        gpu.close()


def test_v5_derive_name_uses_agy_and_claude_rename_titles(bus, outbox, tmp_path, monkeypatch):
    """bus lead / bus join (and agent-hover Make lead / Join) default to a clean session /rename title."""
    import sqlite3
    from agent_bus.adapters import agy as ad_agy

    real = tmp_path / "real-home"
    prof = real / ".local" / "share" / "agy-profiles" / "default"
    cli_dir = prof / ".gemini" / "antigravity-cli"
    cli_dir.mkdir(parents=True)
    monkeypatch.setenv("HOME", str(real))
    monkeypatch.setenv("USERPROFILE", str(real))
    monkeypatch.delenv("AGY_PROFILE_REAL_HOME", raising=False)

    cid1 = "11111111-1111-1111-1111-111111111111"
    cid2 = "22222222-2222-2222-2222-222222222222"
    cid3 = "33333333-3333-3333-3333-333333333333"
    cid4 = "44444444-4444-4444-4444-444444444444"
    cid5 = "55555555-5555-5555-5555-555555555555"
    cid6 = "66666666-6666-6666-6666-666666666666"
    con = sqlite3.connect(cli_dir / "conversation_summaries.db")
    con.execute("CREATE TABLE conversation_summaries (conversation_id TEXT PRIMARY KEY, title TEXT)")
    con.executemany("INSERT INTO conversation_summaries VALUES (?, ?)", [
        (cid1, "test1"),
        (cid2, "test2"),
        (cid3, "test2"),                         # duplicate -> test2-2
        (cid4, "Execute Agy Capture Script"),    # auto-summary with spaces -> folder fallback
        (cid5, "lead"),                          # reserved word -> folder fallback
        (cid6, "My_Worker"),                     # mixed case -> my_worker
    ])
    con.commit()
    con.close()

    # model_native also finds profile DBs when called from outside agy-profile (e.g. agent-hover).
    conv_dir = cli_dir / "conversations"
    conv_dir.mkdir()
    cdb = sqlite3.connect(conv_dir / f"{cid1}.db")
    cdb.execute("CREATE TABLE executor_metadata (idx INTEGER, data BLOB)")
    cdb.execute("INSERT INTO executor_metadata VALUES (1, ?)", (b"gemini-4-neon-high",))
    cdb.commit()
    cdb.close()
    assert ad_agy.model_native(bus, cid1) == "~gemini-4-neon-high"

    def agy_id(cid, cwd="/work/repo"):
        return {"kind": "agy", "native_id": cid, "cwd": cwd, "raw": [f"agy:{cid}"], "display": cid}

    r1 = ops.lead(bus, agy_id(cid1), deliver=outbox)
    assert r1["address"] == "@test1"
    r2 = ops.join(bus, agy_id(cid2), lead="test1", deliver=outbox)
    assert r2["address"] == "@test2" and r2["node"]["lead"] == "test1"
    r3 = ops.join(bus, agy_id(cid3), lead="test1", deliver=outbox)
    assert r3["address"] == "@test2-2"
    r4 = ops.join(bus, agy_id(cid4), lead="test1", deliver=outbox)
    assert r4["address"] == "@repo-agy"
    r5 = ops.join(bus, agy_id(cid5), lead="test1", deliver=outbox)
    assert r5["address"] == "@repo-agy-2"
    r6 = ops.join(bus, agy_id(cid6), lead="test1", deliver=outbox)
    assert r6["address"] == "@my_worker"

    # Claude /rename name works too; multi-word titles fall back to <folder>-claude.
    cdir = tmp_path / "claude-cfg"
    sdir = cdir / "sessions"
    sdir.mkdir(parents=True)
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(cdir))
    monkeypatch.setattr(oslayer, "pid_alive", lambda pid: str(pid) in ("9101", "9102"))
    monkeypatch.setattr(oslayer, "proc_start", lambda pid: None)
    (sdir / "9101.json").write_text(json.dumps({
        "pid": 9101, "sessionId": "sid-clean", "name": "api-boss",
        "cwd": "/work/proj", "messagingSocketPath": "/tmp/s1.sock",
    }), encoding="utf-8")
    (sdir / "9102.json").write_text(json.dumps({
        "pid": 9102, "sessionId": "sid-spaced", "name": "Sprint Planning",
        "cwd": "/work/proj", "messagingSocketPath": "/tmp/s2.sock",
    }), encoding="utf-8")
    c1 = ops.join(bus, {"kind": "claude", "native_id": "sid-clean", "cwd": "/work/proj",
                        "raw": ["claude:api-boss"], "display": "api-boss"}, lead="test1", deliver=outbox)
    c2 = ops.join(bus, {"kind": "claude", "native_id": "sid-spaced", "cwd": "/work/proj",
                        "raw": ["claude:Sprint Planning"], "display": "Sprint Planning"}, lead="test1", deliver=outbox)
    assert c1["address"] == "@api-boss"
    assert c2["address"] == "@proj-claude"







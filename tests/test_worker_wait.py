"""A worker that waits on the user (DESIGN.md 7.12): silent-worker notice, and the Claude Code hooks."""
import io
import json
import os

import pytest
from conftest import HOUR

from agent_bus import cli, hooks, ops
from agent_bus.sweep import sweep

ORCH, WORKER = "agy:orch-1", "claude:coder"
LEASE = 15 * 60


def claimed(bus, outbox, state="claimed"):
    t = ops.create_task(bus, ORCH, WORKER, "x", deliver=outbox)["task"]
    bus.claim_task(t["id"], WORKER)
    if state != "claimed":
        ops.update_task(bus, WORKER, t["id"], state, "note", deliver=outbox)
    outbox.sent.clear()
    return t["id"]


def silent_notices(outbox):
    return [s for s in outbox.sent if s[0] == ORCH and " silent: " in s[1]]


# ---------- silent-worker notice (sweep) ----------

def test_s1_alive_worker_lease_over_gets_one_notice(bus, clock, outbox):
    tid = claimed(bus, outbox, "running")
    clock.advance(LEASE + 1)
    assert ("silent", tid) in sweep(bus, liveness=lambda a: True, deliver=outbox)
    assert bus.task(tid)["state"] == "running"  # the task stays open
    [(to, body, sender)] = silent_notices(outbox)
    assert sender == "bus" and f"task {tid} silent: worker {WORKER} (alive)" in body
    clock.advance(10 * 60)
    assert ("silent", tid) not in sweep(bus, liveness=lambda a: True, deliver=outbox)
    assert len(silent_notices(outbox)) == 1


def test_s1_new_lease_new_notice(bus, clock, outbox):
    tid = claimed(bus, outbox, "running")
    clock.advance(LEASE + 1)
    sweep(bus, liveness=lambda a: True, deliver=outbox)
    ops.update_task(bus, WORKER, tid, "running", "back again", deliver=outbox)  # extends the lease
    clock.advance(LEASE + 1)
    assert ("silent", tid) in sweep(bus, liveness=lambda a: True, deliver=outbox)
    assert len(silent_notices(outbox)) == 2


def test_s1_claimed_only_is_also_silent(bus, clock, outbox):
    tid = claimed(bus, outbox)
    clock.advance(LEASE + 1)
    assert ("silent", tid) in sweep(bus, liveness=lambda a: True, deliver=outbox)


def test_s2_blocked_worker_is_not_silent(bus, clock, outbox):
    tid = claimed(bus, outbox, "blocked")
    clock.advance(LEASE + 1)
    assert ("silent", tid) not in sweep(bus, liveness=lambda a: True, deliver=outbox)
    assert silent_notices(outbox) == []


def test_s3_unknown_liveness_silent_then_orphaned(bus, clock, outbox):
    tid = claimed(bus, outbox, "running")
    clock.advance(LEASE + 1)
    assert ("silent", tid) in sweep(bus, liveness=lambda a: None, deliver=outbox)
    assert "liveness unknown" in silent_notices(outbox)[0][1]
    clock.advance(HOUR)
    assert ("orphan", tid) in sweep(bus, liveness=lambda a: None, deliver=outbox)


def test_s4_gone_worker_is_orphaned_not_silent(bus, clock, outbox):
    tid = claimed(bus, outbox, "running")
    clock.advance(LEASE + 1)
    acts = sweep(bus, liveness=lambda a: False, deliver=outbox)
    assert ("orphan", tid) in acts and ("silent", tid) not in acts


def test_s5_dry_run_changes_nothing(bus, clock, outbox):
    tid = claimed(bus, outbox, "running")
    clock.advance(LEASE + 1)
    assert ("silent", tid) in sweep(bus, liveness=lambda a: True, deliver=outbox, dry_run=True)
    assert bus.task(tid)["silent_at"] is None and outbox.sent == []
    assert ("silent", tid) in sweep(bus, liveness=lambda a: True, deliver=outbox)


def test_s6_worker_reports_between_read_and_write(bus, clock, outbox):
    """The liveness call runs after the read: a report made there must stop the notice."""
    tid = claimed(bus, outbox, "running")
    clock.advance(LEASE + 1)

    def live_and_report(address):
        ops.update_task(bus, WORKER, tid, "running", "still here", deliver=outbox)
        return True

    assert ("silent", tid) not in sweep(bus, liveness=live_and_report, deliver=outbox)
    assert silent_notices(outbox) == []


# ---------- hooks ----------

@pytest.fixture
def session(tmp_path, monkeypatch):
    """A live Claude registry entry for this process, named coder, session id s-1."""
    d = tmp_path / "claude" / "sessions"
    d.mkdir(parents=True)
    (d / f"{os.getpid()}.json").write_text(json.dumps({"pid": os.getpid(), "sessionId": "s-1", "name": "coder"}))
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path / "claude"))
    return "s-1"


def transcript(tmp_path, *records):
    f = tmp_path / "t.jsonl"
    f.write_text("".join(json.dumps(r) + "\n" for r in records))
    return str(f)


def assistant(*parts):
    return {"type": "assistant", "message": {"content": list(parts)}}


QUESTION = assistant({"type": "text", "text": "Should I use JSON or YAML for the config?"})


def test_h1_pretool_denies_ask_during_task(bus, outbox, session):
    tid = claimed(bus, outbox, "running")
    out = hooks.pretool(bus, {"session_id": session, "tool_name": "AskUserQuestion"})
    spec = out["hookSpecificOutput"]
    assert spec["hookEventName"] == "PreToolUse" and spec["permissionDecision"] == "deny"
    assert f'task_update({tid}, "blocked"' in spec["permissionDecisionReason"]


def test_h1_pretool_allows_without_task(bus, session):
    assert hooks.pretool(bus, {"session_id": session, "tool_name": "AskUserQuestion"}) is None


def test_h1_pretool_ignores_other_tools_and_sessions(bus, outbox, session):
    claimed(bus, outbox, "running")
    assert hooks.pretool(bus, {"session_id": session, "tool_name": "Bash"}) is None
    assert hooks.pretool(bus, {"session_id": "other", "tool_name": "AskUserQuestion"}) is None


def test_h2_stop_blocks_task_with_last_text(bus, outbox, session, tmp_path):
    tid = claimed(bus, outbox, "running")
    data = {"session_id": session, "transcript_path": transcript(tmp_path, QUESTION)}
    assert hooks.stop(bus, data, deliver=outbox) == [tid]
    t = bus.task(tid)
    assert t["state"] == "blocked" and t["note"].startswith(hooks.AUTO_PREFIX)
    assert "JSON or YAML" in t["note"]
    assert outbox.sent[-1][0] == ORCH and f"task {tid} blocked" in outbox.sent[-1][1]


def test_h8_running_update_then_question_blocks(bus, outbox, session, tmp_path):
    """agy review W3: a running update tells the task giver nothing, so a question after it still blocks."""
    tid = claimed(bus, outbox, "running")
    update = assistant({"type": "tool_use", "name": "mcp__agent-bus__task_update",
                        "input": {"task_id": tid, "state": "running", "note": "waiting for the build"}})
    result = {"type": "user", "message": {"content": [{"type": "tool_result", "content": "ok"}]}}
    data = {"session_id": session, "transcript_path": transcript(tmp_path, update, result, QUESTION)}
    assert hooks.stop(bus, data, deliver=outbox) == [tid]


def test_h8_question_before_a_tool_result_in_same_turn(bus, outbox, session, tmp_path):
    """A tool result is not a turn start: the question before it in the same turn still counts."""
    tid = claimed(bus, outbox, "running")
    prompt = {"type": "user", "message": {"content": "go"}}
    ask_then_tool = assistant({"type": "text", "text": "Should I use JSON or YAML?"},
                              {"type": "tool_use", "name": "Bash", "input": {"command": "ls"}})
    result = {"type": "user", "message": {"content": [{"type": "tool_result", "content": "ok"}]}}
    data = {"session_id": session, "transcript_path": transcript(tmp_path, prompt, ask_then_tool, result)}
    assert hooks.stop(bus, data, deliver=outbox) == [tid]


def test_h8_fenced_code_is_no_question(bus):
    """agy review W1: a ? inside a fenced block (SQL, ternary, TypeScript) is code, not a question."""
    assert not hooks.asks("Done. The query is:\n```sql\nSELECT * FROM t WHERE id = ?\n```")
    assert not hooks.asks("Patched:\n```ts\nconst x = a ? b : c;\nlet y?: number;\n")  # unclosed fence
    assert hooks.asks("```\ncode\n```\nShould I keep this?")


def test_h8_pretool_prefers_open_work_over_blocked(bus, outbox, session):
    """agy review S1: name the running task, not an older blocked one, and list the others."""
    old = claimed(bus, outbox, "blocked")
    new = claimed(bus, outbox, "running")
    reason = hooks.pretool(bus, {"session_id": session, "tool_name": "AskUserQuestion"})[
        "hookSpecificOutput"]["permissionDecisionReason"]
    assert f'task_update({new}, "blocked"' in reason and f"open tasks {old}" in reason


def test_h8_non_object_json_is_skipped(bus, outbox, session, tmp_path):
    """agy review S2: a registry file or a transcript line that is valid JSON but no object."""
    (tmp_path / "claude" / "sessions" / "1.json").write_text("null")
    (tmp_path / "claude" / "sessions" / "2.json").write_text("[]")
    tid = claimed(bus, outbox, "running")
    f = tmp_path / "t.jsonl"
    f.write_text(json.dumps(QUESTION) + "\nnull\n[1]\n")  # read from the end: the bad lines come first
    assert hooks.session_address(session) == WORKER
    assert hooks.session_address("no-such-session") is None  # this scan reads every registry file
    assert hooks.stop(bus, {"session_id": session, "transcript_path": str(f)}, deliver=outbox) == [tid]


def test_h8_hook_opens_no_bus_when_it_cannot_act(monkeypatch, session, tmp_path, capsys):
    """agy review W4: every Claude session runs the hooks; only a possible action opens the bus."""
    opened = []
    monkeypatch.setattr(hooks, "Bus", lambda *a, **k: opened.append(1) or (_ for _ in ()).throw(RuntimeError("opened")))
    status = {"session_id": session, "last_assistant_message": "Now I wait for the build."}
    cases = [("stop", {"session_id": "other-session", "last_assistant_message": "Which one?"}),
             ("stop", status),
             ("stop", {**status, "last_assistant_message": "Which one?", "background_tasks": [{"id": "b"}]}),
             ("pretool", {"session_id": "other-session", "tool_name": "AskUserQuestion"}),
             ("pretool", {"session_id": session, "tool_name": "Bash"})]
    for kind, data in cases:
        assert hooks.run(kind, io.StringIO(json.dumps(data)), io.StringIO()) == 0
    assert opened == []
    hooks.run("stop", io.StringIO(json.dumps({**status, "last_assistant_message": "Which one?"})), io.StringIO())
    assert opened  # a question in a known session: now it opens the bus


def test_h5_stop_no_question_leaves_task(bus, outbox, session, tmp_path):
    tid = claimed(bus, outbox, "running")
    status = assistant({"type": "text", "text": "Probe outputs are set aside. Now I wait for the smoke test and the reviews."})
    assert hooks.stop(bus, {"session_id": session, "transcript_path": transcript(tmp_path, status)}, deliver=outbox) == []
    assert bus.task(tid)["state"] == "running"


def test_h5_question_mark_in_url_or_code_is_no_question(bus, outbox, session, tmp_path):
    tid = claimed(bus, outbox, "running")
    text = "Fetched https://example.org/a?b=1 and ran `test -f x?`. Now I wait for the build."
    status = assistant({"type": "text", "text": text})
    assert hooks.stop(bus, {"session_id": session, "transcript_path": transcript(tmp_path, status)}, deliver=outbox) == []
    assert hooks.asks("Use JSON or YAML\uff1f") and hooks.asks("Which one?\n\n1. JSON\n2. YAML")
    assert not hooks.asks("Is it? " + "x" * 500)  # a ? far before the end of the text
    assert bus.task(tid)["state"] == "running"


def test_h5_question_in_earlier_turn_does_not_count(bus, outbox, session, tmp_path):
    tid = claimed(bus, outbox, "running")
    prompt = {"type": "user", "message": {"content": "[bus from agy:orch-1, task 1] use JSON"}}
    tool = assistant({"type": "tool_use", "name": "Bash", "input": {"command": "make"}})
    data = {"session_id": session, "transcript_path": transcript(tmp_path, QUESTION, prompt, tool)}
    assert hooks.stop(bus, data, deliver=outbox) == []
    assert bus.task(tid)["state"] == "running"


def test_h6_stop_uses_last_assistant_message(bus, outbox, session, tmp_path):
    """The transcript may not hold the last message yet at Stop time: the input field wins."""
    tid = claimed(bus, outbox, "running")
    prompt = {"type": "user", "message": {"content": "ask it in plain text"}}
    data = {"session_id": session, "transcript_path": transcript(tmp_path, prompt),
            "last_assistant_message": "Task 10: which port should I use, 8443 or 9443?"}
    assert hooks.stop(bus, data, deliver=outbox) == [tid]
    assert "8443 or 9443" in bus.task(tid)["note"]


def test_h6_stop_with_background_work_leaves_task(bus, outbox, session, tmp_path):
    tid = claimed(bus, outbox, "running")
    data = {"session_id": session, "transcript_path": transcript(tmp_path, QUESTION),
            "last_assistant_message": "Should I wait for the build?", "background_tasks": [{"id": "b1", "status": "running"}]}
    assert hooks.stop(bus, data, deliver=outbox) == []
    assert hooks.stop(bus, {**data, "background_tasks": []}, deliver=outbox) == [tid]


def test_h7_stop_does_not_overwrite_a_newer_update(bus, outbox, session, tmp_path, monkeypatch, clock):
    """A worker update between the hook's read and its write wins (review finding 1)."""
    tid = claimed(bus, outbox, "running")
    real = hooks.owned_tasks

    def read_and_update(*args):
        rows = real(*args)
        clock.advance(1)
        ops.update_task(bus, WORKER, tid, "running", "build started in the background", deliver=outbox)
        return rows

    monkeypatch.setattr(hooks, "owned_tasks", read_and_update)
    assert hooks.stop(bus, {"session_id": session, "transcript_path": transcript(tmp_path, QUESTION)}, deliver=outbox) == []
    t = bus.task(tid)
    assert t["state"] == "running" and t["note"] == "build started in the background"


def test_h7_question_after_url(bus):
    """Review finding 3: the ? that ends a sentence after a URL is a question."""
    assert hooks.asks("Should I use https://example.org?")
    assert hooks.asks("Use https://example.org/a\uff1f")
    assert hooks.asks("Is (https://example.org/x) right?")
    assert not hooks.asks("See https://example.org/a?b=1 for the log.")


def test_h2_stop_other_tool_last_still_blocks(bus, outbox, session, tmp_path):
    tid = claimed(bus, outbox, "running")
    other = assistant({"type": "tool_use", "name": "mcp__agent-bus__task_update", "input": {"task_id": tid + 99}})
    data = {"session_id": session, "transcript_path": transcript(tmp_path, other, QUESTION)}
    assert hooks.stop(bus, data, deliver=outbox) == [tid]


def test_h2_stop_ignores_blocked_and_unknown_session(bus, outbox, session, tmp_path):
    claimed(bus, outbox, "blocked")
    data = {"session_id": session, "transcript_path": transcript(tmp_path, QUESTION)}
    assert hooks.stop(bus, data, deliver=outbox) == []
    claimed(bus, outbox, "running")
    assert hooks.stop(bus, {**data, "session_id": "nobody"}, deliver=outbox) == []


def test_h2_stop_long_text_is_cut(bus, outbox, session, tmp_path):
    tid = claimed(bus, outbox, "running")
    long = assistant({"type": "text", "text": "q" * 10_000 + "?"})
    hooks.stop(bus, {"session_id": session, "transcript_path": transcript(tmp_path, long)}, deliver=outbox)
    note = bus.task(tid)["note"]
    assert bus.task(tid)["state"] == "blocked" and note.startswith(hooks.AUTO_PREFIX + hooks.CUT)
    assert note.endswith("q?") and len(note) <= 4096  # agy review W2: the end, with the question, is kept


def test_h3_cli_hook_never_fails(bus, monkeypatch, capsys):
    monkeypatch.setattr("sys.stdin", io.StringIO("not json"))
    assert cli.run(["hook", "stop"], bus=bus) == 0
    assert capsys.readouterr().out == ""
    err = [json.loads(line) for line in open(bus.root / "bus.log") if '"hook_error"' in line][-1]
    assert err["at"].startswith("__init__.py:") or err["at"].startswith("decoder.py:")


def test_h3_cli_pretool_prints_decision(bus, outbox, session, monkeypatch, capsys):
    claimed(bus, outbox, "running")
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps({"session_id": session, "tool_name": "AskUserQuestion"})))
    assert cli.run(["hook", "pretool"], bus=bus) == 0
    assert json.loads(capsys.readouterr().out)["hookSpecificOutput"]["permissionDecision"] == "deny"


def test_h4_ended_session_has_no_address(bus, outbox, session, tmp_path):
    d = tmp_path / "claude" / "sessions"
    (d / f"{os.getpid()}.json").unlink()
    (d / "999999.json").write_text(json.dumps({"pid": 999999, "sessionId": "s-1", "name": "coder"}))
    claimed(bus, outbox, "running")
    assert hooks.session_address("s-1") is None
    assert hooks.pretool(bus, {"session_id": "s-1", "tool_name": "AskUserQuestion"}) is None


# ---------- r1: a Claude session renamed after its MCP server started (live test on Windows) ----------

def test_r1_rename_after_start_is_seen(bus, tmp_path, monkeypatch):
    from agent_bus import deliver
    from agent_bus.mcp_server import Server
    sessions = tmp_path / "claude" / "sessions"
    sessions.mkdir(parents=True)
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path / "claude"))
    monkeypatch.setattr(deliver, "parent_chain", lambda *a, **k: [(4242, "python"), (4243, "claude")])
    monkeypatch.setattr(deliver, "pid_alive", lambda pid: str(pid) == "4243")
    monkeypatch.setattr(deliver, "proc_start", lambda pid: None)
    entry = sessions / "4243.json"
    entry.write_text(json.dumps({"pid": 4243, "name": "documents-86", "sessionId": "s1"}), encoding="utf-8")
    s = Server(bus, agent="claude")
    assert s.call("bus_whoami", {})["address"] == "claude:documents-86"
    entry.write_text(json.dumps({"pid": 4243, "name": "bus-worker", "sessionId": "s1"}), encoding="utf-8")  # /rename
    assert s.call("bus_whoami", {})["address"] == "claude:bus-worker"
    assert '"renamed"' in (bus.root / "bus.log").read_text(encoding="utf-8")
    entry.unlink()  # the session file went away: keep the last known name
    assert s.call("bus_whoami", {})["address"] == "claude:bus-worker"


def test_r2_missing_argument_is_named(bus):
    from agent_bus.mcp_server import Server
    s = Server(bus, agent="codex")
    r = s.handle({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "bus_ack", "arguments": {"me": "codex:t1"}}})
    assert r["isError"] and "missing argument 'message_id'" in r["content"][0]["text"]


def test_r2_other_key_error_is_not_an_argument(bus, monkeypatch):
    from agent_bus.mcp_server import Server
    s = Server(bus, agent="codex")

    def broken(*a, **k):
        return {}["peerToken"]  # an internal miss, not a tool argument
    monkeypatch.setattr(s, "call", broken)
    r = s.handle({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "bus_whoami", "arguments": {}}})
    assert r["isError"] and "missing argument" not in r["content"][0]["text"]


def _claude_registry(tmp_path, monkeypatch):
    from agent_bus import deliver
    sessions = tmp_path / "claude" / "sessions"
    sessions.mkdir(parents=True)
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path / "claude"))
    monkeypatch.setattr(deliver, "parent_chain", lambda *a, **k: [(4242, "python"), (4243, "claude")])
    monkeypatch.setattr(deliver, "pid_alive", lambda pid: str(pid) == "4243")
    monkeypatch.setattr(deliver, "proc_start", lambda pid: None)
    return sessions / "4243.json"


def test_r3_session_file_after_server_start(bus, tmp_path, monkeypatch):
    from agent_bus.mcp_server import Server
    entry = _claude_registry(tmp_path, monkeypatch)
    s = Server(bus, agent="claude")
    assert s.claude_pid is None
    entry.write_text(json.dumps({"pid": 4243, "name": "late", "sessionId": "s1"}), encoding="utf-8")
    assert s.call("bus_whoami", {})["address"] == "claude:late"


def test_r3_session_file_gone_between_reads(tmp_path, monkeypatch):
    from agent_bus import deliver
    monkeypatch.setattr(deliver, "claude_session_pid", lambda: 4243)
    monkeypatch.setattr(deliver, "claude_session_name", lambda pid: None)
    assert deliver.detect_identity("claude") is None  # never "claude:None"


# ---------- structure review by agy (2026-12-10) ----------

def test_h9_stop_blocks_only_the_named_task(bus, outbox, session, clock):
    """Several open tasks: block the task the question names, not every task of the session."""
    a = claimed(bus, outbox, "running")
    clock.advance(1)
    b = claimed(bus, outbox, "running")
    data = {"session_id": session, "last_assistant_message": f"For task {a}: should I keep the old API?"}
    assert hooks.stop(bus, data, deliver=outbox) == [a]
    assert bus.task(a)["state"] == "blocked" and bus.task(b)["state"] == "running"
    clock.advance(1)
    c = claimed(bus, outbox, "running")
    assert hooks.stop(bus, {**data, "last_assistant_message": f"#{c} JSON or YAML?"}, deliver=outbox) == [c]
    assert bus.task(b)["state"] == "running"


def test_h9_stop_without_a_task_id_blocks_the_last_updated(bus, outbox, session, clock):
    a = claimed(bus, outbox, "running")
    clock.advance(1)
    b = claimed(bus, outbox, "running")
    clock.advance(1)
    ops.update_task(bus, WORKER, a, "running", "back on this one", deliver=outbox)
    data = {"session_id": session, "last_assistant_message": "Which port, 8443 or 9443?"}
    assert hooks.stop(bus, data, deliver=outbox) == [a]
    assert bus.task(b)["state"] == "running"
    # an id that the session does not own counts as no id
    data["last_assistant_message"] = "Is task 999 the same as this?"
    assert hooks.stop(bus, data, deliver=outbox) == [b]


def test_r4_full_length_message_fits(bus, outbox):
    """The 4096 limit is on the text: the [bus from ...] header comes on top of it."""
    from agent_bus.deliver import send
    from agent_bus.store import MAX_MESSAGE_CHARS, BusError
    m = send(bus, ORCH, WORKER, "x" * MAX_MESSAGE_CHARS, task_id=7, deliver=outbox)
    assert m["state"] == "delivered" and outbox.sent[-1][1].endswith("x" * MAX_MESSAGE_CHARS)
    with pytest.raises(BusError, match="message too long"):
        send(bus, ORCH, WORKER, "x" * (MAX_MESSAGE_CHARS + 1), deliver=outbox)


def test_r5_cli_ack(bus, outbox, capsys):
    from agent_bus.deliver import send
    mid = send(bus, ORCH, WORKER, "hello", deliver=outbox)["id"]
    assert cli.run(["--as", ORCH, "ack", mid], bus=bus) == 1  # not the recipient
    assert "is for claude:coder" in capsys.readouterr().err
    assert cli.run(["--as", WORKER, "ack", mid], bus=bus, deliver=outbox) == 0
    assert json.loads(capsys.readouterr().out) == {"id": mid, "state": "acked"}
    assert bus.inbox(WORKER) == []


def test_r6_agy_identity_checks_start(bus, monkeypatch):
    """A token file left by an old agy whose PID came back must not name the new agy (W13)."""
    from agent_bus import deliver
    d = bus.root / "agy"
    d.mkdir(parents=True, exist_ok=True)
    (d / "c-old.env").write_text("PID=700\nSTART=30\n", encoding="utf-8")
    monkeypatch.setattr(deliver, "parent_chain", lambda: [(os.getpid(), "python"), (700, "agy")])
    monkeypatch.setattr(deliver, "pid_alive", lambda pid: str(pid) == "700")
    monkeypatch.setattr(deliver, "proc_start", lambda pid: "31")  # a newer process got PID 700
    assert deliver.detect_identity("agy", bus) is None
    monkeypatch.setattr(deliver, "proc_start", lambda pid: "30")
    assert deliver.detect_identity("agy", bus) == "agy:c-old"
    (d / "c-old.env").write_text("PID=700\n", encoding="utf-8")  # an old file without START: PID only
    monkeypatch.setattr(deliver, "proc_start", lambda pid: "31")
    assert deliver.detect_identity("agy", bus) == "agy:c-old"

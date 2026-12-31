"""Stage 4 tests: advisory file reservations (locks), wake batching + --urgent, cross-CLI handoff, and webhook alerts."""
from __future__ import annotations

import io
import json
import os
import subprocess
import urllib.error
from pathlib import Path

import pytest

from agent_bus import alerts, cli, daemon, delivery, file_locks, hub, ops, sweep, sync
from agent_bus.mcp_server import Server
from agent_bus.relay.hub import HubRelay
from agent_bus.store import Bus, BusError, Settings
from conftest import Clock, Outbox


# ---------------------------------------------------------------------------
# Stage 4a: Advisory file reservations (locks)
# ---------------------------------------------------------------------------

def test_s4a_glob_normalization_and_exact_overlap(tmp_path):
    repo = tmp_path / "repo"
    (repo / ".git").mkdir(parents=True)
    sub = repo / "src" / "api"
    sub.mkdir(parents=True)

    root, cwd = file_locks.resolve_repo_root(None, sub)
    assert root == os.path.realpath(str(repo))
    assert file_locks.normalize_pattern("./routes.py", repo_root=root, caller_cwd=cwd) == "src/api/routes.py"
    assert file_locks.normalize_pattern(str(sub / "*.py"), repo_root=root, caller_cwd=cwd) == "src/api/*.py"
    assert file_locks.normalize_pattern("agent_bus/", repo_root=root) == "agent_bus/**"
    assert file_locks.normalize_pattern("a//b/**/**/c.py", repo_root=root) == "a/b/**/c.py"

    with pytest.raises(BusError, match="cannot contain '\\.\\.'"):
        file_locks.normalize_pattern("../secret.py", repo_root=root)
    with pytest.raises(BusError, match="outside repo_root"):
        file_locks.normalize_pattern(str(tmp_path / "outside.py"), repo_root=root)

    # Exact glob overlap cases
    assert file_locks.patterns_overlap("*.py", "test_*.py") is True
    assert file_locks.patterns_overlap("*_test.py", "auth_*.py") is True
    assert file_locks.patterns_overlap("*.py", "*.ts") is False
    assert file_locks.patterns_overlap("src/**/auth.py", "src/a/b/*.py") is True
    assert file_locks.patterns_overlap("src/**/auth.py", "src/a/b/*.ts") is False
    assert file_locks.patterns_overlap("agent_bus", "agent_bus/ops.py") is True
    assert file_locks.patterns_overlap("foo", "foobar") is False
    assert file_locks.patterns_overlap("[a-c]*.py", "c_mod.py") is True
    assert file_locks.patterns_overlap("[a-b]*.py", "c_mod.py") is False
    assert file_locks.patterns_overlap("[!a].py", "a.py") is False
    assert file_locks.patterns_overlap("[!a].py", "b.py") is True


def test_s4a_file_locks_mcp_cli_conflicts_claim_warnings_and_lifecycle(tmp_path, capsys):
    clk = Clock()
    repo = tmp_path / "proj"
    (repo / ".git").mkdir(parents=True)
    b = Bus(root=tmp_path / "bus", settings=Settings(file_lock_ttl=300), now=clk)
    out = Outbox()
    try:
        b.add_node("lead", "claude", "sid-lead", "orchestrator", None, cwd=str(repo))
        b.add_node("w1", "codex", "tid-w1", "worker", "lead", cwd=str(repo))
        b.add_node("w2", "agy", "cid-w2", "worker", "lead", cwd=str(repo))

        t1 = ops.create_task(b, "@lead", "@w1", "refactor store", "edit agent_bus/store.py", deliver=out)["task"]
        ops.claim_task(b, "@w1", t1["id"])

        srv_w1 = Server(bus=b, agent="codex", deliver=out)
        srv_w2 = Server(bus=b, agent="agy", deliver=out)

        # Worker 1 reserves `agent_bus/*.py` linked to task 1
        r1 = srv_w1.call("file_reserve", {
            "me": "@w1", "patterns": ["agent_bus/*.py"], "repo_root": str(repo), "task_id": t1["id"],
        })
        assert len(r1["locks"]) == 1 and r1["conflicts"] == [] and "warning" not in r1

        # Shared read locks between two workers do NOT conflict with each other
        s1 = srv_w1.call("file_reserve", {
            "me": "@w1", "patterns": ["docs/*.md"], "repo_root": str(repo), "exclusive": False,
        })
        s2 = srv_w2.call("file_reserve", {
            "me": "@w2", "patterns": ["docs/README.md"], "repo_root": str(repo), "exclusive": False,
        })
        assert s1["conflicts"] == [] and s2["conflicts"] == []

        # Strict reservation by Worker 2 on overlapping `agent_bus/ops.py` refuses without inserting
        with pytest.raises(BusError, match="file lock conflict"):
            ops.reserve_files(b, "@w2", ["agent_bus/ops.py"], repo_root=repo, strict=True)
        assert len(ops.list_file_locks(b, owner="@w2")) == 1  # only docs/README.md

        # Advisory reservation by Worker 2 records lock AND returns clear conflict warning
        r2 = srv_w2.call("file_reserve", {
            "me": "@w2", "patterns": ["agent_bus/ops.py"], "repo_root": str(repo),
        })
        assert len(r2["conflicts"]) == 1
        assert "@w1" in r2["warning"] and "agent_bus/*.py" in r2["warning"]

        # `bus status` surfaces active lock count, conflict count, and warning
        st = ops.status(b)
        assert st["file_locks"]["active"] == 4
        assert st["file_locks"]["conflicts"] == 1
        assert any("overlapping file locks" in w for w in st["file_locks"]["warnings"])

        # `bus_list` surfaces active `file_locks`
        bl = srv_w1.call("bus_list", {"me": "@w1"})
        assert len(bl["file_locks"]) == 4

        # `task_claim` surfaces `lock_warnings` when task mentions an overlapping locked file
        t2 = ops.create_task(b, "@lead", "@w2", "update agent_bus/store.py", "touch agent_bus/store.py", deliver=out)["task"]
        claimed2 = ops.claim_task(b, "@w2", t2["id"])
        assert "lock_warnings" in claimed2 and any("@w1" in w for w in claimed2["lock_warnings"])

        # Worker 2 cannot release Worker 1's lock; orchestrator `@lead` with `force=True` CAN!
        w1_doc_lock_id = s1["locks"][0]["id"]
        with pytest.raises(BusError, match="owned by @w1"):
            srv_w2.call("file_release", {"me": "@w2", "lock_id": w1_doc_lock_id})
        rel_lead = ops.release_files(b, "@lead", lock_id=w1_doc_lock_id, force=True)
        assert rel_lead["count"] == 1

        # Completing task 1 (`done`) auto-releases task 1's file lock!
        ops.update_task(b, "@w1", t1["id"], "done", "finished", deliver=out)
        rem_w1 = ops.list_file_locks(b, owner="@w1")
        assert rem_w1 == []

        # CLI `bus lock ls / add / rm` round-trip and TTL expiry in `sweep`
        assert cli.run(["--as", "@w1", "lock", "add", "tests/*.py", "--repo", str(repo), "--ttl", "30"], bus=b) == 0
        capsys.readouterr()
        assert cli.run(["lock", "ls", "--owner", "@w1"], bus=b) == 0
        ls_out = json.loads(capsys.readouterr().out)
        assert len(ls_out) == 1 and ls_out[0]["pattern"] == "tests/*.py"

        clk.advance(35)
        acts = sweep.sweep(b, liveness=lambda _: True, deliver=out)
        assert any(k == "expire_file_lock" for k, _ in acts)
        assert ops.list_file_locks(b, owner="@w1") == []

        # Clean up w2 locks via CLI
        assert cli.run(["--as", "@w2", "lock", "rm", "--all"], bus=b) == 0
        capsys.readouterr()
        assert ops.list_file_locks(b) == []
    finally:
        b.close()


# ---------------------------------------------------------------------------
# Stage 4b: Wake batching + --urgent
# ---------------------------------------------------------------------------

def test_s4b_wake_batching_coalescing_and_urgent_bypass(tmp_path, monkeypatch):
    clk = Clock()
    b = Bus(root=tmp_path / "bus", settings=Settings(wake_batch_s=5.0), now=clk)
    out = Outbox()
    try:
        b.add_node("lead", "claude", "sid-lead", "orchestrator", None)
        b.add_node("w1", "codex", "tid-1", "worker", "lead")
        b.add_node("w2", "codex", "tid-2", "worker", "lead")
        b.add_node("w3", "agy", "cid-3", "worker", "lead")

        # 1. First non-urgent send to @lead delivers immediately (leading edge)
        m1 = ops.send_message(b, "@w1", "@lead", "progress 1", deliver=out)
        assert m1["state"] == "delivered" and len(out.sent) == 1

        # 2. Bursty non-urgent sends within 5s quiet window stay queued instead of waking @lead 3 more times
        clk.advance(1.0)
        m2 = ops.send_message(b, "@w2", "@lead", "progress 2", deliver=out)
        clk.advance(1.0)
        m3 = ops.send_message(b, "@w3", "@lead", "progress 3", deliver=out)
        assert m2["state"] == "queued" and m3["state"] == "queued"
        assert len(out.sent) == 1  # still only 1 wake!

        # 3. Urgent message (`urgent=True`) bypasses quiet window immediately without losing batched m2/m3
        clk.advance(0.5)
        m_urg = ops.send_message(b, "@w1", "@lead", "critical question!", deliver=out, urgent=True)
        assert m_urg["state"] == "delivered" and len(out.sent) == 2
        assert "critical question!" in out.sent[-1][1]

        # 4. Quiet window expires -> `flush_wake_batches` coalesces m2 + m3 into ONE single wake!
        clk.advance(5.5)
        flushed = ops.flush_wake_batches(b, deliver=out)
        assert len(flushed) == 1 and flushed[0]["count"] == 2 and flushed[0]["state"] == "delivered"
        assert len(out.sent) == 3  # 1 (m1) + 1 (m_urg) + 1 (coalesced m2+m3) = 3 wakes for 4 messages!
        coalesced_body = out.sent[-1][1]
        assert "2 coalesced messages" in coalesced_body
        assert "progress 2" in coalesced_body and "progress 3" in coalesced_body
        assert b.message(m2["id"])["state"] == "delivered" and b.message(m3["id"])["state"] == "delivered"

        # 5. Task updates: `done` coalesces within window, while `blocked` and `failed` wake immediately!
        clk.advance(20.0)
        ta = ops.create_task(b, "@lead", "@w1", "job a", deliver=out)["task"]
        tb = ops.create_task(b, "@lead", "@w2", "job b", deliver=out)["task"]
        tc = ops.create_task(b, "@lead", "@w3", "job c", deliver=out)["task"]
        td = ops.create_task(b, "@lead", "@w1", "job d", deliver=out)["task"]
        for w, t in (("@w1", ta), ("@w2", tb), ("@w3", tc), ("@w1", td)):
            ops.claim_task(b, w, t["id"])
        n_before = len(out.sent)

        # First `done` wakes @lead immediately; second & third `done` within 5s batch; `blocked` wakes immediately!
        r_a = ops.update_task(b, "@w1", ta["id"], "done", "a ok", deliver=out)
        assert r_a["notice"]["state"] == "delivered" and len(out.sent) == n_before + 1

        clk.advance(1.0)
        r_b = ops.update_task(b, "@w2", tb["id"], "done", "b ok", deliver=out)
        r_c = ops.update_task(b, "@w3", tc["id"], "done", "c ok", deliver=out)
        assert r_b["notice"]["state"] == "queued" and r_c["notice"]["state"] == "queued"
        assert len(out.sent) == n_before + 1

        r_d = ops.update_task(b, "@w1", td["id"], "blocked", "need API key?", deliver=out)
        assert r_d["notice"]["state"] == "delivered" and len(out.sent) == n_before + 2

        clk.advance(5.5)
        sweep.maybe_sweep(b, deliver=out)
        assert len(out.sent) == n_before + 3
        assert "b ok" in out.sent[-1][1] and "c ok" in out.sent[-1][1]
    finally:
        b.close()


def test_s4b_pointer_mode_coalesced_wake_hides_secrets(tmp_path, monkeypatch):
    from agent_bus.adapters import codex as ad_codex
    clk = Clock()
    b = Bus(root=tmp_path / "bus", settings=Settings(argv_text="pointer", wake_batch_s=5.0), now=clk)
    sent_argvs: list[str] = []
    monkeypatch.setattr(ad_codex, "send_codex", lambda thread, text, sender: sent_argvs.append(text) or "ok")
    try:
        b.add_node("lead", "codex", "11111111-1111-4111-8111-111111111111", "orchestrator", None)
        b.add_node("w1", "claude", "sid-1", "worker", "lead")
        b.add_node("w2", "claude", "sid-2", "worker", "lead")

        secret = "ULTRA_SECRET_TOKEN_992"
        ops.send_message(b, "@w1", "@lead", f"first {secret}")
        assert len(sent_argvs) == 1 and secret not in sent_argvs[0]

        clk.advance(1.0)
        ops.send_message(b, "@w1", "@lead", f"second {secret}")
        ops.send_message(b, "@w2", "@lead", f"third {secret}")
        assert len(sent_argvs) == 1  # batched!

        clk.advance(5.5)
        ops.flush_wake_batches(b)
        assert len(sent_argvs) == 2
        assert "2 messages wait for you on agent-bus" in sent_argvs[-1]
        assert "bus_inbox(ack=true)" in sent_argvs[-1]
        assert secret not in sent_argvs[-1]
    finally:
        b.close()


# ---------------------------------------------------------------------------
# Stage 4c: Cross-CLI handoff + Discord/Telegram webhook alerts
# ---------------------------------------------------------------------------

def test_s4c_cross_cli_handoff_packages_git_prior_task_files_and_releases_locks(tmp_path, capsys):
    clk = Clock()
    repo = tmp_path / "app"
    repo.mkdir()
    subprocess.run(["git", "-C", str(repo), "init", "-q"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@example.com"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "Tester"], check=True)
    (repo / "main.py").write_text("print('v1')\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "main.py"], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-qm", "init"], check=True)
    (repo / "main.py").write_text("print('v2 dirty')\n", encoding="utf-8")
    (repo / "notes.md").write_text("design notes\n", encoding="utf-8")

    b = Bus(root=tmp_path / "bus", now=clk)
    out = Outbox()
    try:
        b.add_node("cl-dev", "claude", "sid-cl", "worker", None, cwd=str(repo))
        b.add_node("cx-dev", "codex", "22222222-2222-4222-8222-222222222222", "worker", None, cwd=str(repo))

        t_prev = ops.create_task(b, "@cl-dev", "@cl-dev", "implement parser", "step 1", deliver=out)["task"]
        ops.claim_task(b, "@cl-dev", t_prev["id"])
        ops.update_task(b, "@cl-dev", t_prev["id"], "running", "parser 80% done", report="Parsed AST nodes A and B.", deliver=out)
        ops.reserve_files(b, "@cl-dev", ["main.py"], repo_root=repo, task_id=t_prev["id"])
        assert len(ops.list_file_locks(b, owner="@cl-dev")) == 1

        assert cli.run([
            "--as", "@cl-dev", "handoff", "@cx-dev",
            "--summary", "Hit Claude 5h quota; AST parser is 80% complete.",
            "--context", "Finish visitor for node C and run pytest.",
            "--cwd", str(repo),
            "--task", str(t_prev["id"]),
            "--file", str(repo / "notes.md"),
            "--release-locks",
        ], bus=b, deliver=out) == 0
        res = json.loads(capsys.readouterr().out)
        htask = b.task(res["task"]["id"])
        assert htask["title"] == "Handoff: implement parser"
        assert htask["assignee"] == "@cx-dev"
        assert "## Handoff Metadata" in htask["body"]
        assert "From: `@cl-dev` (claude" in htask["body"]
        assert "Hit Claude 5h quota" in htask["body"]
        assert "Finish visitor for node C" in htask["body"]
        assert "Parsed AST nodes A and B." in htask["body"]
        assert "## Git Workspace Snapshot" in htask["body"] and "main.py" in htask["body"]
        assert len(res["files"]) == 1
        assert res["handoff"]["released_locks"] == 1
        assert ops.list_file_locks(b, owner="@cl-dev") == []
    finally:
        b.close()


def test_s4c_webhook_alerts_discord_telegram_dedup_429_retry_and_hub(tmp_path, monkeypatch):
    clk = Clock()
    root = tmp_path / "bus"
    root.mkdir()
    (root / "config.json").write_text(json.dumps({
        "alerts": {
            "enabled": True,
            "allow_http": True,
            "events": ["blocked", "orphaned"],
            "discord_webhook_url": "http://127.0.0.1:9999/discord",
            "telegram_api_base": "http://127.0.0.1:9999",
            "telegram_bot_token": "123456:ABCDEF",
            "telegram_chat_id": "-100998877",
        }
    }), encoding="utf-8")
    alerts._cfg_cache.clear()

    posts: list[tuple[str, dict]] = []
    fail_429_once = {"discord": True}

    class FakeResp:
        status = 204
        def __enter__(self): return self
        def __exit__(self, *a): return False

    def fake_opener(req, timeout=5.0):
        payload = json.loads(req.data.decode("utf-8"))
        if "discord" in req.full_url and fail_429_once["discord"]:
            fail_429_once["discord"] = False
            fp = io.BytesIO(b'{"retry_after": 0.05}')
            raise urllib.error.HTTPError(req.full_url, 429, "Too Many Requests", {}, fp)
        posts.append((req.full_url, payload))
        return FakeResp()

    monkeypatch.setattr(alerts.urllib.request, "urlopen", fake_opener)

    b = Bus(root=root, now=clk)
    out = Outbox()
    try:
        b.add_node("lead", "claude", "sid-l", "orchestrator", None)
        b.add_node("w1", "codex", "tid-1", "worker", "lead")
        t1 = ops.create_task(b, "@lead", "@w1", "deploy pipeline", "steps", deliver=out)["task"]
        ops.claim_task(b, "@w1", t1["id"])

        # 1. Transition to `blocked` fires 1 Discord alert (after 429 retry!) + 1 Telegram alert
        ops.update_task(b, "@w1", t1["id"], "blocked", "Which GPU slot should I use?", deliver=out)
        assert len(posts) == 2
        d_url, d_body = posts[0]
        t_url, t_body = posts[1]
        assert d_url.endswith("/discord") and "BLOCKED" in d_body["content"] and len(d_body["content"]) <= 2000
        assert "/bot123456:ABCDEF/sendMessage" in t_url and t_body["chat_id"] == "-100998877"

        # 2. Repeated dispatch / sweep while still `blocked` sends ZERO duplicate alerts
        assert alerts.dispatch_pending(b) == 0
        assert len(posts) == 2

        # 3. Task resumes (`running`), then blocks again -> fires a fresh alert without manual dispatch!
        ops.update_task(b, "@w1", t1["id"], "running", "resumed on GPU 0", deliver=out)
        ops.update_task(b, "@w1", t1["id"], "blocked", "Disk full on /data?", deliver=out)
        assert len(posts) == 4 and "Disk full" in posts[-2][1]["content"]
        assert posts[-2][1]["allowed_mentions"] == {"parse": []}

        # 4. Orphaned task in `sweep.sweep` fires `ORPHANED` alert
        ops.update_task(b, "@w1", t1["id"], "running", "continuing", deliver=out)
        clk.advance(b.settings.lease + 60)
        acts = sweep.sweep(b, liveness=lambda _: False, deliver=out)
        assert ("orphan", t1["id"]) in acts
        assert len(posts) == 6 and "ORPHANED" in posts[-2][1]["content"]

        # 5. Outage safety: broken webhook never crashes task updates
        def broken_opener(req, timeout=5.0):
            raise urllib.error.URLError("network unreachable")

        monkeypatch.setattr(alerts.urllib.request, "urlopen", broken_opener)
        t2 = ops.create_task(b, "@lead", "@w1", "second task", deliver=out)["task"]
        ops.claim_task(b, "@w1", t2["id"])
        ops.update_task(b, "@w1", t2["id"], "blocked", "still works during Discord outage", deliver=out)
        assert b.task(t2["id"])["state"] == "blocked"
    finally:
        b.close()

    # 6. Hub authoritative board (`hub.json` alerts) fires alert when remote worker blocks a hub task
    posts.clear()
    monkeypatch.setattr(alerts.urllib.request, "urlopen", fake_opener)
    hdir = tmp_path / "hub"
    hub.init_hub(hdir, host="127.0.0.1", port=0, apply=True)
    hcfg = json.loads((hdir / "hub.json").read_text(encoding="utf-8"))
    hcfg["alerts"] = {
        "enabled": True,
        "allow_http": True,
        "events": ["blocked", "orphaned"],
        "discord_webhook_url": "http://127.0.0.1:9999/hub-discord",
    }
    (hdir / "hub.json").write_text(json.dumps(hcfg), encoding="utf-8")
    alerts._cfg_cache.clear()

    hstore = hub.HubStore(hdir, now=clk)
    try:
        tok_m = hstore.auth.add_device("macbook")["token"]
        tok_g = hstore.auth.add_device("cthgpu")["token"]
        env_create = sync.make_envelope(
            kind="task_create_req", from_device="macbook", to_device="hub",
            sender="macbook/@lead", recipient="hub/bus",
            payload={"creator": "macbook/@lead", "to": "cthgpu/@w1", "title": "train model", "body": "", "after": []},
            op_id="op-c1",
        )
        hstore.push("macbook", env_create)
        hstore.push("cthgpu", sync.make_envelope(
            kind="task_claim_req", from_device="cthgpu", to_device="hub",
            sender="cthgpu/@w1", recipient="hub/bus",
            payload={"worker": "cthgpu/@w1"}, task="hub/1", op_id="op-cl1",
        ))
        hstore.push("cthgpu", sync.make_envelope(
            kind="task_update_req", from_device="cthgpu", to_device="hub",
            sender="cthgpu/@w1", recipient="hub/bus",
            payload={"worker": "cthgpu/@w1", "state": "blocked", "note": "CUDA OOM on batch 64"},
            task="hub/1", op_id="op-u1",
        ))
        hstore.wait_alerts(timeout=2.0)
        assert len(posts) == 1
        assert posts[0][0].endswith("/hub-discord")
        assert "hub/1 is BLOCKED" in posts[0][1]["content"] and "CUDA OOM" in posts[0][1]["content"]
    finally:
        _ = (tok_m, tok_g, HubRelay)
        hstore.close()


def test_s4_round1_review_regressions(tmp_path):
    clk = Clock()
    repo = tmp_path / "repo"
    (repo / ".git").mkdir(parents=True)
    b = Bus(root=tmp_path / "bus", settings=Settings(wake_batch_s=5.0, file_lock_ttl=60), now=clk)
    out = Outbox()
    try:
        b.add_node("lead", "claude", "sid-l", "orchestrator", None, cwd=str(repo))
        b.add_node("w1", "codex", "tid-1", "worker", "lead", cwd=str(repo))
        b.add_node("w2", "codex", "tid-2", "worker", "lead", cwd=str(repo))

        # R1-1: Single batched message whose delivery fails clears wake_after and respects retry_after
        ops.send_message(b, "@w1", "@lead", "first", deliver=out)
        clk.advance(1.0)
        m_lone = ops.send_message(b, "@w2", "@lead", "lone batched", deliver=out)
        assert m_lone["state"] == "queued"
        clk.advance(5.0)
        out.fail = True
        flushed = ops.flush_wake_batches(b, deliver=out)
        out.fail = False
        assert flushed[0]["state"] == "queued"
        row_after = b.db.execute("SELECT wake_after, attempts, error FROM messages WHERE id=?", (m_lone["id"],)).fetchone()
        assert row_after["wake_after"] is None and row_after["attempts"] == 1 and row_after["error"]
        assert b.has_due_wake_batches() is False and b.next_wake_batch_due() is None

        # R1-2 + R2-1: Failed deferred message still survives worker `task_update`, AND creator `task_get`
        # does not swallow a deferred plain `bus_send` from worker!
        clk.advance(20.0)
        t_inst = ops.create_task(b, "@lead", "@w1", "build", "step 1", deliver=out)["task"]
        ops.claim_task(b, "@w1", t_inst["id"])
        ops.send_message(b, "@lead", "@w1", "hint 1", task_id=t_inst["id"], deliver=out)
        clk.advance(1.0)
        m_def = ops.send_message(b, "@lead", "@w1", "important constraint 2", task_id=t_inst["id"], deliver=out)
        assert m_def["state"] == "queued"
        clk.advance(5.0)
        out.fail = True
        ops.flush_wake_batches(b, deliver=out)  # fails -> wake_after is now NULL, state is still queued!
        out.fail = False
        ops.update_task(b, "@w1", t_inst["id"], "running", "halfway", deliver=out)
        assert b.message(m_def["id"])["state"] == "queued"  # STILL not swallowed even after failed flush!

        # Creator direction: worker finishes task (waking @lead), then sends deferred caveat via bus_send
        # (even shaped like `task <id> caveat: ...` or `task <id> done: ...`)
        ops.update_task(b, "@w1", t_inst["id"], "done", "shipped", deliver=out)
        clk.advance(1.0)
        m_caveat = ops.send_message(
            b, "@w1", "@lead", f"task {t_inst['id']} caveat: migration not run",
            task_id=t_inst["id"], deliver=out,
        )
        assert m_caveat["state"] == "queued"
        ops.read_task(b, "@lead", t_inst["id"])  # creator reads report inside 5s window
        assert b.message(m_caveat["id"])["state"] == "queued"  # caveat NOT swallowed by task_get!
        clk.advance(5.0)
        ops.flush_wake_batches(b, deliver=out)
        assert b.message(m_caveat["id"])["state"] == "delivered"

        # R1-3: claim_batch_attempts rechecks recipient after rename_node
        clk.advance(20.0)
        ops.send_message(b, "@w1", "@w2", "m-a", deliver=out)
        clk.advance(1.0)
        mb1 = ops.send_message(b, "@w1", "@w2", "m-b1", deliver=out)
        mb2 = ops.send_message(b, "@w1", "@w2", "m-b2", deliver=out)
        clk.advance(5.0)
        stale_batches = b.due_wake_batches()
        assert "@w2" in stale_batches
        b.rename_node("w2", "w2-new")
        assert b.claim_batch_attempts(stale_batches["@w2"]) == []
        b.rename_node("w2-new", "w2")
        assert b.message(mb1["id"])["state"] == "queued" and b.message(mb2["id"])["state"] == "queued"

        # R1-10: Reject unknown `codex:?`, do not inherit expired lock task_id, honor combined lock_id filters,
        # and exclude same-task lock from task_claim warnings
        srv_unid = Server(bus=b, agent="codex", deliver=out)
        with pytest.raises(BusError, match="caller identity is unknown"):
            srv_unid.call("file_reserve", {"patterns": ["a.py"], "repo_root": str(repo)})

        t_exp = ops.create_task(b, "@lead", "@w1", "old task", deliver=out)["task"]
        ops.claim_task(b, "@w1", t_exp["id"])
        ops.reserve_files(b, "@w1", ["exp.py"], repo_root=repo, task_id=t_exp["id"], ttl_sec=5)
        clk.advance(10.0)  # exp.py lock is now expired in SQLite (before sweep)
        renewed = ops.reserve_files(b, "@w1", ["exp.py"], repo_root=repo, ttl_sec=120)
        assert renewed["locks"][0]["task_id"] is None
        ops.update_task(b, "@w1", t_exp["id"], "done", "done old", deliver=out)
        assert len(ops.list_file_locks(b, owner="@w1")) == 1  # NOT deleted by old task completion!

        lk_id = renewed["locks"][0]["id"]
        assert ops.release_files(b, "@w1", lock_id=lk_id, task_id=t_exp["id"])["count"] == 0
        assert ops.release_files(b, "@w1", lock_id=lk_id)["count"] == 1

        t_pre = ops.create_task(b, "@lead", "@w1", "edit pre.py", "touch pre.py", deliver=out)["task"]
        ops.reserve_files(b, "@lead", ["pre.py"], repo_root=repo, task_id=t_pre["id"])
        claimed_pre = ops.claim_task(b, "@w1", t_pre["id"])
        assert "lock_warnings" not in claimed_pre

        # R1-6: Failed handoff keeps caller locks; context-only handoff works and releases untagged repo locks
        ops.reserve_files(b, "@w1", ["keep_me.py"], repo_root=repo)
        with pytest.raises(BusError, match="no node @nonexistent"):
            ops.handoff(b, "@w1", "@nonexistent", context="next step", cwd=repo, release_locks=True, deliver=out)
        assert len(ops.list_file_locks(b, owner="@w1")) == 1

        ho_ok = ops.handoff(
            b, "@w1", "@w2", context="Finish context-only step\ndetails",
            cwd=repo, from_task_id=t_pre["id"], release_locks=True, deliver=out,
        )
        assert ho_ok["handoff"]["released_locks"] == 1
        assert ops.list_file_locks(b, owner="@w1") == []

        # R1-8 + R2-7: Explicit `"events": []` disables alerts, and historical (>1h old) tasks are not flooded
        (b.root / "config.json").write_text(json.dumps({
            "alerts": {
                "enabled": True, "allow_http": True, "events": [],
                "discord_webhook_url": "http://127.0.0.1:9999/d",
            }
        }), encoding="utf-8")
        alerts._cfg_cache.clear()
        assert alerts.load_alerts_config(b.root) is None

        t_old = ops.create_task(b, "@lead", "@w1", "ancient task", deliver=out)["task"]
        ops.claim_task(b, "@w1", t_old["id"])
        ops.update_task(b, "@w1", t_old["id"], "blocked", "old blocker", deliver=out)
        clk.advance(7200.0)  # 2 hours pass before alerts are enabled
        t_fresh = ops.create_task(b, "@lead", "@w2", "fresh task", deliver=out)["task"]
        ops.claim_task(b, "@w2", t_fresh["id"])
        ops.update_task(b, "@w2", t_fresh["id"], "blocked", "new blocker", deliver=out)
        (b.root / "config.json").write_text(json.dumps({
            "alerts": {
                "enabled": True, "allow_http": True, "events": ["blocked"],
                "discord_webhook_url": "http://127.0.0.1:9999/d2",
            }
        }), encoding="utf-8")
        alerts._cfg_cache.clear()
        _, claimed_items = alerts.claim_pending_alerts(b)
        assert [it[0]["id"] for it in claimed_items] == [t_fresh["id"]]
    finally:
        b.close()

    # R1-9: wake_batch_s=0 disables deliver_coalesced_list grouping
    b0 = Bus(root=tmp_path / "bus0", settings=Settings(wake_batch_s=0), now=clk)
    out0 = Outbox()
    try:
        b0.add_node("w", "claude", "sid-w", "worker", None)
        m_a = b0.add_message("bus", "@w", "[bus] one", urgent=False)
        m_b = b0.add_message("bus", "@w", "[bus] two", urgent=False)
        delivery.deliver_coalesced_list(b0, [m_a, m_b], deliver=out0)
        assert len(out0.sent) == 2
    finally:
        b0.close()

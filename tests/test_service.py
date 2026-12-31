"""Phase 0, last items (DESIGN.md 9.8, 7.16): the service layer, device_id, bus doctor, and the Bus closed by
cli.run and hooks.run."""
import ast
import json
import os
import subprocess
from pathlib import Path

import pytest

from agent_bus import cli, doctor, hooks, ops, oslayer
from agent_bus.mcp_server import Server
from agent_bus.oslayer import windows as os_win
from agent_bus.store import Bus, Settings

PKG = Path(cli.__file__).parent
A, B = "codex:svc-a", "codex:svc-b"


def cli_json(capsys, argv, bus, deliver):
    capsys.readouterr()
    assert cli.run(argv, bus=bus, deliver=deliver) == 0
    return json.loads(capsys.readouterr().out)


# --- step 1: one service layer for the CLI and the MCP server ---

def test_svc_cli_and_mcp_give_the_same_results(bus, outbox, capsys):
    srv = Server(bus=bus, agent="codex", deliver=outbox)
    by_cli = cli_json(capsys, ["--as", A, "send", B, "one"], bus, outbox)
    by_mcp = srv.call("bus_send", {"me": A, "to": B, "text": "two"})
    assert by_cli.keys() == by_mcp.keys() == {"id", "state", "error"}

    via_cli = cli_json(capsys, ["--as", B, "inbox"], bus, outbox)
    via_mcp = json.loads(json.dumps(srv.call("bus_inbox", {"me": B}), default=str))
    assert via_cli == via_mcp == json.loads(json.dumps(ops.inbox(bus, B), default=str))
    assert [m["body"].rsplit("] ", 1)[-1] for m in via_cli] == ["one", "two"]
    assert set(via_cli[0]) == set(ops.INBOX_FIELDS)

    acked_cli = cli_json(capsys, ["--as", B, "ack", by_cli["id"]], bus, outbox)
    acked_mcp = srv.call("bus_ack", {"me": B, "message_id": by_mcp["id"]})
    assert acked_cli == {"id": by_cli["id"], "state": "acked"}
    assert acked_mcp == {"id": by_mcp["id"], "state": "acked"}
    assert cli_json(capsys, ["status"], bus, outbox) == json.loads(json.dumps(ops.status(bus), default=str))


# Bus methods and delivery functions that change or read the board: only ops may call them.
BOARD_CALLS = {"inbox", "ack", "status", "send", "queue_message", "attempt", "add_message", "create_task",
               "claim_task", "update_task", "cancel_task", "list_tasks", "task", "ack_creator_messages",
               "queued_for", "claim_hook_messages", "ack_messages", "extend_task_leases",
               "renew_message_expiry", "upsert_mirror_task", "enqueue_outbox", "outbox_due",
               "mark_outbox_sent", "mark_outbox_failed", "seen_envelope", "record_seen_envelope",
               "upsert_remote_presence", "remote_sessions_list", "remote_session_alive",
               "relay_cursor_get", "relay_cursor_set",
               "reserve_file_locks", "release_file_locks", "should_batch_wake",
               "due_wake_batches", "claim_batch_attempts"}


def test_svc_front_ends_call_only_ops():
    for name in ("cli.py", "mcp_server.py"):
        tree = ast.parse((PKG / name).read_text(encoding="utf-8"))
        bad = []
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr in BOARD_CALLS:
                owner = node.func.value
                if not (isinstance(owner, ast.Name) and owner.id == "ops"):
                    bad.append(f"{node.func.attr} (line {node.lineno})")
            if isinstance(node, ast.ImportFrom) and node.module in ("delivery", "store") and node.level == 1:
                bad += [a.name for a in node.names if a.name in BOARD_CALLS]
        assert not bad, f"{name} calls the board outside the service layer: {bad}"


# --- step 2: device_id ---

def load(tmp_path, settings: dict) -> Settings:
    (tmp_path / "config.json").write_text(json.dumps({"settings": settings}), encoding="utf-8")
    return Settings.load(tmp_path)


def test_dev_default_is_local(tmp_path):
    assert Settings().device_id == "local" and Settings.load(tmp_path).device_id == "local"


@pytest.mark.parametrize("name", ["laptop", "server-2", "a", "0", "x" * 32])
def test_dev_good_names_load(tmp_path, name):
    assert load(tmp_path, {"device_id": name}).device_id == name


@pytest.mark.parametrize("name", ["", "Laptop", "my laptop", "a/b", "a:b", "-x", "x" * 33, "dev.1", "café", 5, None, True])
def test_dev_bad_names_are_refused(tmp_path, name):
    with pytest.raises(ValueError, match="device_id"):
        load(tmp_path, {"device_id": name})


def test_dev_check_refuses_a_bad_name_set_in_code():
    s = Settings()
    s.device_id = "a/b"
    with pytest.raises(ValueError, match="device_id"):
        s.check()


def test_dev_whoami_shows_the_device(tmp_path):
    (tmp_path / "bus").mkdir()
    (tmp_path / "bus" / "config.json").write_text('{"settings": {"device_id": "server"}}', encoding="utf-8")
    b = Bus(root=tmp_path / "bus")
    try:
        got = Server(bus=b, agent="codex").call("bus_whoami", {"me": "codex:t1"})
    finally:
        b.close()
    assert got["device"] == "server" and got["address"] == "codex:t1"


# --- step 3: bus doctor ---

class FakeRunner:
    """--version prints "<name> 1.2.3"; the timer status command passes. answers[name] overrides a CLI."""

    def __init__(self, answers=None):
        self.answers = answers or {}
        self.ran = []

    def __call__(self, cmd, timeout=doctor.VERSION_TIMEOUT):
        self.ran.append(cmd)
        name = Path(cmd[0]).name
        if cmd[-1] != "--version":
            return 0, "loaded"
        a = self.answers.get(name, (0, f"{name} 1.2.3\n"))
        if isinstance(a, BaseException):
            raise a
        return a


@pytest.fixture
def doc_env(tmp_path, monkeypatch):
    """A bus folder in AGENT_BUS_DIR, every CLI found in tmp_path, and no real command run."""
    root = tmp_path / "bus"
    monkeypatch.setenv("AGENT_BUS_DIR", str(root))
    for var in ("HOME", "USERPROFILE"):  # the CLIs' config files: none (never the real ones)
        monkeypatch.setenv(var, str(tmp_path / "home"))
    monkeypatch.delenv("CODEX_HOME", raising=False)
    from agent_bus import servers
    monkeypatch.setattr(servers, "mcp_servers", lambda now=None: [])  # never the real processes
    monkeypatch.setattr(oslayer, "which", lambda name: str(tmp_path / name))
    runner = FakeRunner()
    monkeypatch.setattr(doctor, "run_cmd", runner)
    return root, runner


def by_name(r):
    return {c["check"]: c for c in r["checks"]}


def test_doc_all_good(doc_env, capsys):
    root, runner = doc_env
    Bus(root=root).close()
    capsys.readouterr()
    assert cli.run(["doctor"]) == 0
    r = json.loads(capsys.readouterr().out)
    c = by_name(r)
    assert r["ok"] and r["device"] == "local" and r["bus_dir"] == str(root)
    assert c["settings"]["ok"] and "device_id local" in c["settings"]["detail"]
    assert c["bus.db"]["ok"] and "journal_mode wal" in c["bus.db"]["detail"]
    assert c["private bus folder"]["ok"] and c["last sweep"]["detail"] == "never"
    for name in doctor.CLIS:
        assert c[f"cli {name}"]["ok"] and f"{name} 1.2.3" in c[f"cli {name}"]["detail"]
    assert "os timer" in c


def test_doc_bad_settings_is_a_finding_not_a_crash(doc_env, capsys):
    root, _ = doc_env
    root.mkdir()
    (root / "config.json").write_text('{"settings": {"lease": -1}}', encoding="utf-8")
    capsys.readouterr()
    assert cli.run(["doctor"]) == 1
    r = json.loads(capsys.readouterr().out)
    c = by_name(r)
    assert c["settings"]["ok"] is False and "lease" in c["settings"]["detail"]
    assert "bus.db" not in c and not r["ok"] and r["device"] is None


@pytest.mark.skipif(os.name == "nt", reason="POSIX file modes")
def test_doc_open_folder_fails(doc_env):
    root, runner = doc_env
    Bus(root=root).close()
    os.chmod(root / "bus.db", 0o644)
    r = doctor.run(root, runner)
    c = by_name(r)
    assert c["private bus.db"]["ok"] is False and "644" in c["private bus.db"]["detail"]
    assert c["private bus folder"]["ok"] and not r["ok"]


def test_doc_windows_acl_mark(tmp_path):
    ok, how = os_win.private_state(tmp_path, top=True)
    assert ok is False and "mark" in how
    if os.name == "nt":
        os_win.private_dir(tmp_path, top=True)
        ok, how = os_win.private_state(tmp_path, top=True)
        assert ok is True and "verified" in how and "only this user" not in how
    else:
        (tmp_path / os_win.ACL_MARK).write_text("x", encoding="utf-8")
        ok, how = os_win.private_state(tmp_path, top=True)
        assert ok is True and "not read" in how and "only this user" not in how


def test_doc_windows_inherited_items_are_not_checked(doc_env, monkeypatch):
    """Windows: only the mark on the top folder is checked, so tasks and bus.db must not say "only this user"."""
    root, runner = doc_env
    Bus(root=root).close()
    (root / os_win.ACL_MARK).write_text("x", encoding="utf-8")
    monkeypatch.setattr(oslayer, "private_state", os_win.private_state)
    r = doctor.run(root, runner)
    c = by_name(r)
    for name in ("private tasks", "private bus.db"):
        assert c[name]["ok"] is None and "not checked" in c[name]["detail"]
        assert "only this user" not in c[name]["detail"]
    assert c["private bus folder"]["ok"] is True and r["ok"]


@pytest.mark.parametrize("platform, code, ok, has, lacks", [
    ("win32", None, None, "prints the cron or Task Scheduler steps", "--apply"),
    ("darwin", 1, None, "bus timer install --apply", "prints the"),
    ("linux", 1, None, "bus timer install --apply", "prints the"),
    ("linux", 0, True, "loaded", "--apply"),
])
def test_doc_timer_hint_fits_the_platform(platform, code, ok, has, lacks):
    ran = []
    c = doctor.check_timer(lambda cmd: ran.append(cmd) or (code, ""), platform=platform)
    assert c["ok"] is ok and has in c["detail"] and lacks not in c["detail"]
    assert bool(ran) == (code is not None)  # no status command where there is no automatic timer


def test_doc_missing_cli_is_information(doc_env, monkeypatch):
    root, runner = doc_env
    monkeypatch.setattr(oslayer, "which", lambda name: name)  # found nowhere
    r = doctor.run(root, runner)
    c = by_name(r)
    assert all(c[f"cli {n}"]["ok"] is None for n in doctor.CLIS) and r["ok"]
    assert not [cmd for cmd in runner.ran if cmd[-1] == "--version"]


def test_doc_cli_error_and_timeout_fail(doc_env):
    root, _ = doc_env
    runner = FakeRunner({"codex": (2, "error: bad config\n"), "agy": subprocess.TimeoutExpired("agy", 15)})
    r = doctor.run(root, runner)
    c = by_name(r)
    assert c["cli claude"]["ok"] and not r["ok"]
    assert c["cli codex"]["ok"] is False and "exit 2: error: bad config" in c["cli codex"]["detail"]
    assert c["cli agy"]["ok"] is False and "no answer" in c["cli agy"]["detail"]


def test_doc_last_sweep_age(doc_env, clock):
    root, runner = doc_env
    b = Bus(root=root, now=clock)
    b.meta_set("last_sweep", clock() - 30)
    b.close()
    assert by_name(doctor.run(root, runner, now=clock))["last sweep"]["detail"] == "30 s ago"


# --- step 4: cli.run and hooks.run close the Bus they opened ---

class CountingBus(Bus):
    opened = closed = 0

    def __post_init__(self):
        super().__post_init__()
        CountingBus.opened += 1

    def close(self):
        CountingBus.closed += 1
        super().close()


@pytest.fixture
def counting(tmp_path, monkeypatch):
    monkeypatch.setenv("AGENT_BUS_DIR", str(tmp_path / "bus"))
    CountingBus.opened = CountingBus.closed = 0
    for mod in (cli, hooks):
        monkeypatch.setattr(mod, "Bus", CountingBus)
    return CountingBus


@pytest.mark.parametrize("argv, code", [(["status"], 0), (["task", "claim", "99"], 1), (["--as", A, "inbox"], 0)])
def test_close_cli_run_closes_its_bus(counting, capsys, argv, code):
    assert cli.run(argv) == code
    assert counting.opened == counting.closed == 1


def test_close_cli_run_keeps_a_given_bus(bus, counting):
    assert cli.run(["status"], bus=bus) == 0
    assert bus.status() is not None  # still open: the caller closes it


def test_close_cli_run_closes_after_an_unexpected_error(counting, monkeypatch):
    monkeypatch.setattr(ops, "status", lambda b: 1 / 0)
    with pytest.raises(ZeroDivisionError):
        cli.run(["status"])
    assert counting.opened == counting.closed == 1


class Stdin:
    def __init__(self, data):
        self.text = json.dumps(data)

    def read(self):
        return self.text


ASK = {"tool_name": "AskUserQuestion", "session_id": "s1"}


def test_close_hook_closes_its_bus(counting, monkeypatch):
    monkeypatch.setattr(hooks, "pretool_address", lambda data: "claude:w1")  # opens the bus; no tasks
    out = []
    assert hooks.run("pretool", Stdin(ASK), type("O", (), {"write": lambda self, t: out.append(t)})()) == 0
    assert counting.opened == counting.closed == 1 and out == []


def test_close_hook_closes_the_bus_after_an_error(counting, monkeypatch):
    monkeypatch.setattr(hooks, "pretool_address", lambda data: "claude:w1")
    monkeypatch.setattr(hooks, "pretool", lambda b, data, address: 1 / 0)
    assert hooks.run("pretool", Stdin(ASK), None) == 0
    assert counting.opened == counting.closed == 1


def test_close_hook_closes_the_bus_it_opened_only_to_log(counting, monkeypatch, tmp_path):
    monkeypatch.setattr(hooks, "pretool_address", lambda data: 1 / 0)  # fails before the bus is open
    assert hooks.run("pretool", Stdin(ASK), None) == 0
    assert counting.opened == counting.closed == 1
    assert "hook_error" in (tmp_path / "bus" / "bus.log").read_text(encoding="utf-8")


def test_close_hook_keeps_a_given_bus(bus, counting, monkeypatch):
    monkeypatch.setattr(hooks, "pretool_address", lambda data: 1 / 0)
    assert hooks.run("pretool", Stdin(ASK), None, bus=bus) == 0
    assert bus.status() is not None and counting.closed == 0

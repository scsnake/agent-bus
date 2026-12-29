"""File sending between sessions (DESIGN.md 15.2)."""
import json
import os
import random
import sys
from pathlib import Path

import pytest

from agent_bus import cli, daemon, files, ops, sync
from agent_bus.envelope import FILE_CHUNK, make_envelope, validate_envelope
from agent_bus.hub import board as hub_board
from agent_bus.mcp_server import Server
from agent_bus.relay import FakeHub, RelayOffline
from agent_bus.relay.folder import FolderRelay
from agent_bus.relay.git import GitRelay
from agent_bus.store import Bus, BusError, Settings
from agent_bus.sweep import sweep

from test_nodes import alive, ident  # noqa: F401  (alive is a fixture)

posix_only = pytest.mark.skipif(sys.platform == "win32", reason="POSIX links and pipes")


def blob(n, seed=1):
    return random.Random(seed).randbytes(n)


@pytest.fixture
def proj(tmp_path, monkeypatch):
    d = tmp_path / "proj"
    (d / ".git").mkdir(parents=True)
    (d / "sub").mkdir()
    (d / "report.pdf").write_bytes(b"%PDF report")
    monkeypatch.chdir(d)
    return d


@pytest.fixture
def pair(bus, alive, proj):  # noqa: F811
    ops.lead(bus, ident("claude", "s1", cwd=str(proj)), "boss", deliver=lambda *a: None)
    ops.join(bus, ident("codex", "t1", cwd=str(proj)), "w1", lead="none", deliver=lambda *a: None)
    return bus


def write_config(bus, **cfg):
    f = bus.root / "config.json"
    old = json.loads(f.read_text(encoding="utf-8")) if f.exists() else {}
    f.write_text(json.dumps({**old, "files": cfg}), encoding="utf-8")


# --- one device ---

def test_f_message_task_and_update_carry_files(pair, outbox, proj):
    r = ops.send_message(pair, "@boss", "@w1", "look", deliver=outbox, paths=["report.pdf"])
    f, = r["files"]
    body = pair.inbox("@w1")[-1]["body"]
    assert body.startswith("[bus from @boss] look") and f"- {f['id']} report.pdf (11 bytes" in body
    (proj / "report.pdf").write_bytes(b"changed later")
    got = ops.get_file(pair, "@w1", f["id"])
    assert Path(got["path"]).read_bytes() == b"%PDF report" and got["state"] == "fetched"
    assert files.rows(pair)[0]["state"] == "fetched"

    t = ops.create_task(pair, "@boss", "@w1", "check", "read it", deliver=outbox, paths=[str(proj / "report.pdf")])
    tid = t["task"]["id"]
    assert t["files"][0]["id"] in ops.claim_task(pair, "@w1", tid)["body"]
    u = ops.update_task(pair, "@w1", tid, "done", "ok", deliver=outbox, paths=["report.pdf"])
    assert u["files"][0]["id"] in pair.inbox("@boss")[-1]["body"]
    assert files.row(pair, u["files"][0]["id"])["recipient"] == "@boss"


def test_f_refused_message_or_task_takes_the_files_back(pair, outbox, proj):
    for call in (lambda: ops.send_message(pair, "@boss", "@nobody", "x", deliver=outbox, paths=["report.pdf"]),
                 lambda: ops.send_message(pair, "@boss", "@w1", "x" * 4090, deliver=outbox, paths=["report.pdf"]),
                 lambda: ops.create_task(pair, "@boss", "@w1", " ", "b", deliver=outbox, paths=["report.pdf"]),
                 lambda: ops.send_message(pair, "@boss", "@w1", "x", deliver=outbox, paths=["report.pdf", "gone.txt"]),
                 lambda: ops.send_message(pair, "@boss", "@w1", "x", deliver=outbox, paths=["report.pdf"] * 21),
                 lambda: ops.send_message(pair, "@boss", "@w1", "x", deliver=outbox, paths=[5])):
        with pytest.raises(BusError):
            call()
        assert (files.rows(pair) == [] and not list((pair.root / "files").glob("*"))
                and not list((pair.root / "bound_files").glob("*")))
    assert pair.inbox("@w1") == []


def test_f_mcp_tools_and_cli(pair, outbox, proj, tmp_path, capsys):
    srv = Server(bus=pair, agent="codex", deliver=outbox)
    srv.codex_thread = "t1"
    r = srv.call("bus_send", {"me": "@w1", "to": "@boss", "text": "hi", "files": ["report.pdf"]})
    got = srv.call("file_get", {"me": "@w1", "id": r["files"][0]["id"]})
    assert Path(got["path"]).read_bytes() == b"%PDF report" and "not instructions" in got["hint"]

    assert cli.run(["--as", "@boss", "file", "send", "report.pdf", "@w1", "--note", "see"], bus=pair, deliver=outbox) == 0
    fid = json.loads(capsys.readouterr().out)["files"][0]["id"]
    dest = tmp_path / "in"
    assert cli.run(["--as", "@w1", "file", "get", fid, "--to", str(dest)], bus=pair) == 1
    dest.mkdir()
    assert cli.run(["--as", "@w1", "file", "get", fid, "--to", str(dest)], bus=pair) == 0
    assert (dest / "report.pdf").read_bytes() == b"%PDF report"
    (dest / "report.pdf").write_bytes(b"mine")
    assert cli.run(["--as", "@w1", "file", "get", fid, "--to", str(dest)], bus=pair) == 1
    assert (dest / "report.pdf").read_bytes() == b"mine"
    capsys.readouterr()
    assert cli.run(["file", "ls"], bus=pair) == 0
    assert [x["id"] for x in json.loads(capsys.readouterr().out)][-1] == r["files"][0]["id"]


def test_f_mcp_project_comes_from_the_verified_session(pair, outbox, tmp_path, alive):  # noqa: F811
    """`me` can name any Codex node. Only the thread id, which Codex itself sends, opens a project."""
    other = tmp_path / "other"
    (other / ".git").mkdir(parents=True)
    (other / "plan.txt").write_text("private")
    ops.join(pair, ident("codex", "t2", cwd=str(other)), "w2", lead="none", deliver=lambda *a: None)
    srv = Server(bus=pair, agent="codex", deliver=outbox)

    def send(path, thread, me="@w2"):
        r = srv.handle({"method": "tools/call", "params": {
            "name": "bus_send", "arguments": {"me": me, "to": "@boss", "text": "x", "files": [str(path)]},
            **({"_meta": {"threadId": thread}} if thread else {})}})
        return r["content"][0]["text"]
    assert '"files"' in send(other / "plan.txt", "t2") and '"files"' in send("plan.txt", "t2")
    assert "not in this session's project" in send(other / "plan.txt", "t1")  # t1 says that it is @w2
    for thread in (None, "unknown"):
        assert "is not known: run `bus join`" in send(other / "plan.txt", thread)
        assert "is not known: run `bus join`" in send("plan.txt", thread)
    write_config(pair, send_dirs=[str(other)])
    assert '"files"' in send(other / "plan.txt", None)


def test_f_mcp_project_of_agy_and_claude(pair, proj, monkeypatch):
    agy = Server(bus=pair, agent="agy")
    monkeypatch.setattr(agy, "detected", None)
    assert agy.outgoing(["a"]).cwd is None and agy.outgoing([]) is None
    pair.add_node("g1", "agy", "conv-1", "worker", None, cwd="/w/g1")
    monkeypatch.setattr(agy, "detected", "agy:conv-1")
    assert agy.outgoing(["a"]).cwd == "/w/g1"
    claude = Server(bus=pair, agent="claude")
    monkeypatch.setattr(claude, "claude_pid", None)
    assert claude.outgoing(["a"]).cwd == os.getcwd()


def test_f_relative_paths(pair, outbox, proj, tmp_path, monkeypatch):
    """MCP: from the session's folder. CLI: from the shell's folder."""
    monkeypatch.chdir(tmp_path)
    assert ops.send_message(pair, "@w1", "@boss", "x", deliver=outbox, paths=["report.pdf"])["files"]
    (proj / "sub" / "a.txt").write_text("x")
    monkeypatch.chdir(proj / "sub")
    for cmd in (["file", "send", "a.txt", "@w1"], ["send", "@w1", "hi", "--file", "a.txt"],
                ["task", "create", "@w1", "t", "--file", "a.txt"]):
        assert cli.run(["--as", "@boss", *cmd], bus=pair, deliver=outbox) == 0


def test_f_an_unreadable_file_does_not_end_the_server(pair, outbox, proj, tmp_path, monkeypatch):
    """Codex shares one MCP server between sessions."""
    real = os.open

    def deny(path, *a, **k):
        if str(path).endswith("report.pdf"):
            raise PermissionError(13, "Permission denied")
        return real(path, *a, **k)
    monkeypatch.setattr(files.os, "open", deny)
    with pytest.raises(BusError, match="cannot copy a file to send.*Permission denied"):
        ops.send_message(pair, "@boss", "@w1", "x", deliver=outbox, paths=["report.pdf"])
    monkeypatch.undo()
    monkeypatch.chdir(proj)
    for bad in (7, {"a": 1}, True):
        with pytest.raises(BusError, match="list of paths"):
            ops.send_message(pair, "@boss", "@w1", "x", deliver=outbox, paths=bad)
    assert files.rows(pair) == [] and pair.inbox("@w1") == []
    f = ops.send_message(pair, "@boss", "@w1", "x", deliver=outbox, paths=["report.pdf"])["files"][0]
    srv = Server(bus=pair, agent="codex", deliver=outbox)
    with monkeypatch.context() as m:
        m.setattr(files, "_hash", lambda p: (_ for _ in ()).throw(PermissionError(13, "Permission denied")))
        with pytest.raises(BusError, match="cannot read file"):
            ops.get_file(pair, "@w1", f["id"])
        m.setattr(ops, "get_file", lambda *a: (_ for _ in ()).throw(OSError(28, "No space left on device")))
        r = srv.handle({"method": "tools/call", "params": {"name": "file_get", "arguments": {"me": "@w1", "id": f["id"]}}})
        assert r["isError"] and "No space left" in r["content"][0]["text"]


def test_f_copy_to_leaves_no_half_file(pair, outbox, tmp_path, monkeypatch):
    f = ops.send_message(pair, "@boss", "@w1", "x", deliver=outbox, paths=["report.pdf"])["files"][0]
    got = ops.get_file(pair, "@w1", f["id"])
    dest = tmp_path / "in"
    dest.mkdir()

    class Full:
        def __init__(self, fh):
            self.fh = fh

        def __enter__(self):
            return self

        def __exit__(self, *a):
            self.fh.close()

        def close(self):
            self.fh.close()

        def write(self, data):
            self.fh.write(data[:3])
            raise OSError(28, "No space left on device")
    monkeypatch.setattr(files, "open", lambda p, mode: Full(open(p, mode)) if "x" in mode else open(p, mode), raising=False)
    with pytest.raises(BusError, match="No space left"):
        files.copy_to(got, dest)
    assert list(dest.iterdir()) == []


def test_f_the_sender_does_not_mark_its_file_fetched(pair, outbox):
    f = ops.send_message(pair, "@boss", "@w1", "x", deliver=outbox, paths=["report.pdf"])["files"][0]
    assert ops.get_file(pair, "@boss", f["id"])["state"] == "ready" == files.row(pair, f["id"])["state"]
    assert ops.get_file(pair, "@w1", f["id"])["state"] == "fetched" == files.row(pair, f["id"])["state"]


def test_f_changed_missing_and_unknown_copies(pair, outbox):
    f = ops.send_message(pair, "@boss", "@w1", "x", deliver=outbox, paths=["report.pdf"])["files"][0]
    p = pair.root / "files" / f["id"] / "report.pdf"
    p.write_bytes(b"evil")
    with pytest.raises(BusError, match="changed on this device"):
        ops.get_file(pair, "@w1", f["id"])
    p.unlink()
    with pytest.raises(BusError, match="missing"):
        ops.get_file(pair, "@w1", f["id"])
    with pytest.raises(BusError, match="no file"):
        ops.get_file(pair, "@w1", "0" * 12)
    for bad in ("../../tasks", "", "ABCDEF012345", None):
        with pytest.raises(BusError, match="bad file id"):
            ops.get_file(pair, "@w1", bad)


# --- what may be sent ---

@pytest.mark.parametrize("name", [".env", ".env.local", "server.pem", "id_ed25519", "My-Secret.txt", "app.KEY",
                                  "aws_credentials", ".netrc"])
def test_f_secret_names_are_refused(pair, proj, name):
    (proj / name).write_text("x")
    with pytest.raises(BusError, match="key or a secret"):
        files.check_source(pair, name, proj)


def test_f_secret_folder_and_git_folder_are_refused(pair, proj):
    for d in ("secrets", ".ssh", ".git"):
        (proj / d).mkdir(exist_ok=True)
        (proj / d / "a.txt").write_text("x")
        with pytest.raises(BusError, match="key or a secret"):
            files.check_source(pair, f"{d}/a.txt", proj)


def test_f_only_the_project_or_listed_folders(pair, proj, tmp_path, monkeypatch):
    out = tmp_path / "other"
    out.mkdir()
    (out / "a.txt").write_text("x")
    for p in (str(out / "a.txt"), "../other/a.txt"):
        with pytest.raises(BusError, match="not in this session's project"):
            files.check_source(pair, p, proj)
    assert files.check_source(pair, "../report.pdf", proj / "sub")
    write_config(pair, send_dirs=[str(out)])
    assert files.check_source(pair, str(out / "a.txt"), proj).name == "a.txt"
    assert Settings.load(pair.root).keep_files == 7 * 86400  # the bus settings accept the "files" part
    write_config(pair, send_dirs=[str(out)], never_send=[str(out), str(proj / "sub")])
    (proj / "sub" / "scan.dcm").write_text("x")
    for p in (str(out / "a.txt"), "sub/scan.dcm"):
        with pytest.raises(BusError, match="must never be sent"):
            files.check_source(pair, p, proj)
    for bad in ({"never_send": "x"}, {"never_send": ["relative"]}, {"nver_send": []}):
        write_config(pair, **bad)
        with pytest.raises(BusError, match="files"):
            files.check_source(pair, "report.pdf", proj)


def test_f_home_is_not_a_project(pair, tmp_path, monkeypatch):
    home = tmp_path / "home"
    (home / "work").mkdir(parents=True)
    (home / ".git").mkdir()  # a dotfiles repository in the home folder
    (home / "note.txt").write_text("hi")
    monkeypatch.setattr(files.oslayer, "user_home", lambda: home)
    assert files.project_root(home) is None and files.project_root(tmp_path) is None
    assert files.project_root(home / "work") == Path(os.path.realpath(home / "work"))
    # Error message explains home is not a project instead of asking to run `bus join`.
    with pytest.raises(BusError, match="home folder is not a project folder"):
        files.check_source(pair, str(home / "note.txt"), home)


def test_f_cli_tty_interactive_outside_override(pair, outbox, proj, tmp_path, monkeypatch, capsys):
    outside = tmp_path / "outside"
    outside.mkdir()
    doc = outside / "ballot.json"
    doc.write_text('{"ok": true}')
    secret = outside / ".env"
    secret.write_text("API_KEY=123")
    blocked_dir = tmp_path / "private"
    blocked_dir.mkdir()
    blocked_file = blocked_dir / "patient.txt"
    blocked_file.write_text("phi")
    write_config(pair, never_send=[str(blocked_dir)])

    class FakeTTY:
        def __init__(self, answer="", tty=True):
            self._answer, self._tty, self.buf = answer, tty, []

        def isatty(self):
            return self._tty

        def readline(self):
            return self._answer

        def write(self, s):
            self.buf.append(s)
            return len(s)

        def flush(self):
            pass

    # Non-TTY CLI refuses without prompting.
    monkeypatch.setattr(cli, "in_agent_shell", lambda: False)
    monkeypatch.setattr(cli.sys, "stdin", FakeTTY("y\n", tty=False))
    monkeypatch.setattr(cli.sys, "stderr", FakeTTY(tty=False))
    assert cli.run(["file", "send", str(doc), "@w1"], bus=pair, deliver=outbox) == 1
    assert files.rows(pair) == []

    # Agent shell refuses even on a TTY and even when session ID is missing (shell_native() is None).
    from agent_bus import delivery
    monkeypatch.setattr(cli, "shell_native", lambda: None)
    assert delivery.in_agent_shell(env={}, chain=[]) is True  # inconclusive parent chain fails closed
    assert delivery.in_agent_shell(env={"CLAUDECODE": "1"}, chain=[(10, "zsh")]) is True
    assert delivery.in_agent_shell(env={}, chain=[(10, "zsh"), (20, "/usr/bin/claude")]) is True
    assert delivery.in_agent_shell(env={}, chain=[(10, "zsh"), (20, "codex")]) is True
    assert delivery.in_agent_shell(env={}, chain=[(10, "zsh"), (1, "launchd")]) is False
    monkeypatch.setattr(delivery.oslayer, "parent_chain", lambda: [(10, "zsh"), (20, "codex")])
    monkeypatch.setattr(cli, "in_agent_shell", lambda: delivery.in_agent_shell(env={}))
    monkeypatch.setattr(cli.sys, "stdin", FakeTTY("y\n", tty=True))
    monkeypatch.setattr(cli.sys, "stderr", FakeTTY(tty=True))
    assert cli.run(["file", "send", str(doc), "@w1"], bus=pair, deliver=outbox) == 1
    assert files.rows(pair) == []

    # Human on TTY declining ('n' or empty Enter) refuses.
    monkeypatch.setattr(cli, "in_agent_shell", lambda: False)
    for ans in ("n\n", "\n"):
        monkeypatch.setattr(cli.sys, "stdin", FakeTTY(ans, tty=True))
        monkeypatch.setattr(cli.sys, "stderr", FakeTTY(tty=True))
        assert cli.run(["file", "send", str(doc), "@w1"], bus=pair, deliver=outbox) == 1
    assert files.rows(pair) == []

    # Human on TTY confirming ('y') succeeds for normal outside file.
    capsys.readouterr()
    monkeypatch.setattr(cli.sys, "stdin", FakeTTY("y\n", tty=True))
    monkeypatch.setattr(cli.sys, "stderr", FakeTTY(tty=True))
    assert cli.run(["file", "send", str(doc), "@w1"], bus=pair, deliver=outbox) == 0
    sent = json.loads(capsys.readouterr().out)["files"]
    assert len(sent) == 1 and sent[0]["name"] == "ballot.json"

    # Secrets and never_send are still refused without prompting even on a human TTY.
    prompted = []
    monkeypatch.setattr(cli, "_confirm_outside", lambda *a: prompted.append(a) or True)
    monkeypatch.setattr(cli.sys, "stdin", FakeTTY("y\n", tty=True))
    monkeypatch.setattr(cli.sys, "stderr", FakeTTY(tty=True))
    assert cli.run(["file", "send", str(secret), "@w1"], bus=pair, deliver=outbox) == 1
    assert cli.run(["file", "send", str(blocked_file), "@w1"], bus=pair, deliver=outbox) == 1
    assert prompted == []

    # MCP never sets confirm_outside even if stdin/stderr are TTY.
    srv = Server(bus=pair, agent="claude", deliver=outbox)
    assert srv.outgoing([str(doc)]).confirm_outside is None
    assert srv.outgoing([str(doc)]).use_caller_cwd is False
    r = srv.handle({"method": "tools/call", "params": {
        "name": "bus_send", "arguments": {"to": "@w1", "text": "x", "files": [str(doc)]}}})
    assert r["isError"] and "not in this session's project" in r["content"][0]["text"]


def test_f_cli_native_sender_uses_registered_project(pair, outbox, proj, tmp_path, monkeypatch):
    """--as codex:<id> resolves to @w1 before selecting the project folder, not os.getcwd()."""
    other = tmp_path / "other_proj"
    (other / ".git").mkdir(parents=True)
    (other / "foreign.txt").write_text("secret-ish")
    monkeypatch.chdir(other)
    monkeypatch.setattr(cli, "in_agent_shell", lambda: True)
    # File in the current directory (other_proj) is rejected because @w1's project is `proj`.
    assert cli.run(["--as", "codex:t1", "file", "send", "foreign.txt", "@boss"], bus=pair, deliver=outbox) == 1
    # File in @w1's registered project (`proj`) succeeds without prompting.
    assert cli.run(["--as", "codex:t1", "file", "send", str(proj / "report.pdf"), "@boss"],
                   bus=pair, deliver=outbox) == 0


@posix_only
def test_f_links_folders_and_pipes(pair, proj, tmp_path):
    (tmp_path / "outside.txt").write_text("x")
    (proj / "link.txt").symlink_to(tmp_path / "outside.txt")
    (proj / ".env").write_text("k")
    (proj / "notes.txt").symlink_to(proj / ".env")
    (proj / "ok.txt").symlink_to(proj / "report.pdf")
    os.mkfifo(proj / "pipe")
    for name, why in (("link.txt", "not in this session"), ("notes.txt", "secret"), ("pipe", "not a normal file"),
                      ("sub", "a folder")):
        with pytest.raises(BusError, match=why):
            files.check_source(pair, name, proj)
    assert files.check_source(pair, "ok.txt", proj).name == "report.pdf"


def test_f_the_bus_folder_is_never_sent(pair, proj):
    write_config(pair, send_dirs=[str(pair.root)])
    with pytest.raises(BusError, match="must never be sent"):
        files.check_source(pair, str(pair.root / "bus.db"), proj)


@pytest.mark.parametrize("name,want", [
    ("../../etc/passwd", "passwd"), ("..\\..\\x.exe", "x.exe"), (".bashrc", "bashrc"), ("...", "file"), ("", "file"),
    ("a\u202egpj.exe", "agpj.exe"), ("a\nb\x00c.txt", "abc.txt"), ("CON.txt", "_CON.txt"), ("a:b?.txt", "a_b_.txt"),
    ("end. ", "end"), ("報告.pdf", "報告.pdf")])
def test_f_safe_name(name, want):
    assert files.safe_name(name) == want


def test_f_safe_name_length():
    s = files.safe_name("報" * 200 + ".pdf")
    assert s.endswith(".pdf") and len(s.encode()) <= files.MAX_NAME
    for tail in (" bcd", ".bcdefghijklmnopqrstu"):  # the cut comes right after the space or the dot
        assert files.safe_name("a" * (files.MAX_NAME - 1) + tail) == "a" * (files.MAX_NAME - 1)


def test_f_limits_and_expiry(pair, outbox, proj, clock):
    pair.settings.file_max_bytes = 20
    pair.settings.file_total_bytes = 25
    (proj / "big.bin").write_bytes(b"x" * 21)
    with pytest.raises(BusError, match="too large"):
        ops.send_message(pair, "@boss", "@w1", "x", deliver=outbox, paths=["big.bin"])
    send = lambda: ops.send_message(pair, "@boss", "@w1", "x", deliver=outbox, paths=["report.pdf"])["files"][0]["id"]
    a, b = send(), send()
    with pytest.raises(BusError, match="no room"):
        send()
    clock.advance(pair.settings.keep_files + 1)
    assert ("expire_file", a) in sweep(pair, deliver=outbox, dry_run=True) and files.row(pair, a)["state"] == "ready"
    sweep(pair, deliver=outbox)
    assert not list((pair.root / "files").glob("*")) and files.row(pair, b)["state"] == "expired"
    with pytest.raises(BusError, match="expired"):  # the user: the sessions ended in the same sweep
        ops.get_file(pair, "user:me", a)
    clock.advance(pair.settings.keep_expired + 1)
    sweep(pair, deliver=outbox)
    assert files.rows(pair) == [] and files.used_bytes(pair) == 0


def test_f_sweep_deletes_only_old_copies_with_no_record(pair, outbox, clock):
    base = pair.root / "files"
    for name in ("0123456789ab", "not-an-id"):
        (base / name).mkdir(parents=True)
        (base / name / "x").write_text("x")
        os.utime(base / name, (clock() - 7200,) * 2)
    sweep(pair, deliver=outbox)
    assert sorted(d.name for d in base.iterdir()) == ["not-an-id"]


# --- two devices ---

class Two:
    def __init__(self, tmp_path, clock, proj, relays):
        self.clock, self.woken = clock, []
        self.a, self.b = (Bus(root=tmp_path / n, settings=Settings(device_id=n, cross_device=True), now=clock)
                          for n in ("laptop", "server"))
        self.ra, self.rb = relays
        ops.lead(self.a, ident("claude", "s1", cwd=str(proj)), "boss", deliver=lambda *x: None)
        ops.join(self.b, ident("claude", "s2", cwd=str(proj)), "w1", lead="none", deliver=lambda *x: None)
        self.presence()

    def presence(self):
        for _ in range(2):
            self.cycle(self.a, self.ra, True), self.cycle(self.b, self.rb, True)

    def cycle(self, bus, relay, presence=False):
        return daemon.run_once(bus, relay, deliver=lambda to, body, frm: self.woken.append((to, body)), relay_name="t",
                               publish_presence=presence, run_sweep=False)

    def both(self, n=1):
        for _ in range(n):
            self.cycle(self.a, self.ra), self.cycle(self.b, self.rb)

    def send(self, *paths, text="see"):
        return ops.send_message(self.a, "@boss", "server/@w1", text, deliver=lambda *x: None, paths=list(paths))["files"]


@pytest.fixture
def two(tmp_path, clock, alive, proj):  # noqa: F811
    hub = FakeHub()
    t = Two(tmp_path, clock, proj, (hub.relay("laptop"), hub.relay("server")))
    t.hub = hub
    yield t
    t.a.close()
    t.b.close()


def test_f_x_file_is_there_when_the_message_wakes(two, proj):
    data = blob(FILE_CHUNK * 2 + 77)
    (proj / "scan.bin").write_bytes(data)
    f, = two.send("scan.bin")
    two.both()
    (to, body), = two.woken
    assert to == "@w1" and body.startswith("[bus from laptop/@boss] see") and f["id"] in body
    got = ops.get_file(two.b, "@w1", f["id"])
    assert got["state"] == "fetched" and Path(got["path"]).read_bytes() == data
    assert (files.row(two.a, f["id"])["state"], (two.a.root / "files" / f["id"]).exists()) == ("sent", False)
    two.cycle(two.b, two.rb), two.cycle(two.a, two.ra)
    assert files.row(two.a, f["id"])["state"] == "fetched" and len(two.woken) == 1


def test_f_x_empty_file_and_task_with_files(two, proj):
    (proj / "empty.txt").write_bytes(b"")
    r = ops.create_task(two.a, "@boss", "server/@w1", "t", "b", deliver=lambda *x: None, paths=["empty.txt"])
    two.both()
    assert Path(ops.get_file(two.b, "@w1", r["files"][0]["id"])["path"]).read_bytes() == b""
    gid = r["task"]["global_id"]
    ops.claim_task(two.b, "@w1", gid)
    u = ops.update_task(two.b, "@w1", gid, "done", "ok", paths=["report.pdf"])
    assert files.row(two.b, u["files"][0]["id"])["recipient"] == "laptop/@boss"
    for _ in range(3):
        two.cycle(two.b, two.rb), two.cycle(two.a, two.ra)
    assert Path(ops.get_file(two.a, "@boss", u["files"][0]["id"])["path"]).read_bytes() == b"%PDF report"
    assert any(u["files"][0]["id"] in b for to, b in two.woken if to == "@boss")


def test_f_x_large_file_goes_in_parts_and_wakes_who_asked(two, proj, monkeypatch):
    monkeypatch.setattr(files, "BUDGET", -1)
    data = blob(FILE_CHUNK * 3 + 5)
    (proj / "big.bin").write_bytes(data)
    f, = two.send("big.bin")
    two.both()
    assert [b for _, b in two.woken][0].startswith("[bus from laptop/@boss]")  # the message did not wait
    g = ops.get_file(two.b, "@w1", f["id"])
    assert g["state"] == "receiving" and 0 < g["percent"] < 100 and "path" not in g
    ops.get_file(two.b, "@w1", f["id"])
    two.both(6)
    assert [b for to, b in two.woken if "is here" in b] == [f"[bus from bus] file {f['id']} big.bin (1.5 MB) is here: "
                                                           f"call file_get('{f['id']}')."]
    assert Path(ops.get_file(two.b, "@w1", f["id"])["path"]).read_bytes() == data


def test_f_x_asked_before_the_offer_came(two):
    f, = two.send("report.pdf")
    two.b.add_message("laptop/@boss", "@w1", f"out-of-order message mentioning - {f['id']} report.pdf")
    assert ops.get_file(two.b, "@w1", f["id"])["state"] == "waiting"
    two.both()
    assert any("is here" in b for _, b in two.woken)


def test_f_x_offline_and_crash_continue(two, proj, monkeypatch, clock):
    data = blob(FILE_CHUNK * 3)
    (proj / "big.bin").write_bytes(data)
    f, = two.send("big.bin")
    real, calls = two.hub.put_blob, []

    def flaky(sha, d):
        calls.append(sha)
        if len(calls) == 2:
            raise RelayOffline("cut")
        real(sha, d)
    monkeypatch.setattr(two.hub, "put_blob", flaky)
    two.both()
    r = files.row(two.a, f["id"])
    assert (r["state"], r["done"], r["error"]) == ("sending", 1, "cut")
    assert files.row(two.b, f["id"])["done"] == 1
    two.b.db.execute("UPDATE files SET done=0 WHERE id=?", (f["id"],))  # a crash after the write, before the mark
    two.both()
    assert len(calls) == 2  # it waits before it tries again
    clock.advance(two.a.settings.outbox_retry_after + 1)
    two.both(2)
    assert calls[2:] == files.row(two.b, f["id"])["chunks"][1:]  # no chunk twice
    assert Path(ops.get_file(two.b, "@w1", f["id"])["path"]).read_bytes() == data


def test_f_x_one_budget_for_all_files_of_a_cycle(two, proj, monkeypatch):
    monkeypatch.setattr(files, "BUDGET", -1)
    for i in range(3):
        (proj / f"{i}.bin").write_bytes(blob(FILE_CHUNK * 2, i))
    two.send("0.bin", "1.bin", "2.bin")
    calls = {"put_blob": 0, "get_blob": 0}
    for name in calls:
        def count(*a, _real=getattr(two.hub, name), _name=name):
            calls[_name] += 1
            return _real(*a)
        monkeypatch.setattr(two.hub, name, count)
    two.both()
    assert calls == {"put_blob": 1, "get_blob": 1}
    two.both(8)
    assert {r["state"] for r in files.rows(two.b)} == {"ready"}


def test_f_x_a_slow_missing_chunk_does_not_block_other_files(two, proj, monkeypatch, clock):
    monkeypatch.setattr(files, "BUDGET", -1)  # the first lookup of a cycle uses all of it
    ids = []
    for i in range(3):
        (proj / f"{i}.bin").write_bytes(b"content %d" % i)
        ids.append(two.send(f"{i}.bin")[0]["id"])
    for _ in range(4):
        two.cycle(two.a, two.ra)
    lost = {files.row(two.a, f)["chunks"][0] for f in ids[:2]}
    real, asked = two.hub.get_blob, []
    monkeypatch.setattr(two.hub, "get_blob", lambda sha: (asked.append(sha), None if sha in lost else real(sha))[1])
    for _ in range(5):
        clock.advance(1)
        two.cycle(two.b, two.rb)
    assert [files.row(two.b, f)["state"] for f in ids] == ["receiving", "receiving", "ready"]
    assert set(asked[-2:]) == lost  # the two bad ones take turns
    assert "not there yet" in files.row(two.b, ids[0])["error"]
    lost.clear()
    for _ in range(2):
        clock.advance(1)
        two.cycle(two.b, two.rb)
    assert {(r["state"], r["error"]) for r in files.rows(two.b)} == {("ready", None)}


def test_f_the_total_limit_counts_the_copies_of_the_same_batch(pair, outbox, monkeypatch):
    pair.settings.file_total_bytes = 25  # each file has 11 bytes
    real, n = files._snapshot, []
    monkeypatch.setattr(files, "_snapshot", lambda *a: (n.append(1), real(*a))[1])
    with pytest.raises(BusError, match="no room"):
        ops.send_message(pair, "@boss", "@w1", "x", deliver=outbox, paths=["report.pdf"] * 5)
    assert len(n) == 2 and not list((pair.root / "files").glob("*"))  # stopped before the third copy


def test_f_x_only_the_overdue_wait_ends(two, clock, monkeypatch):
    fid, ttl = "e" * 12, two.b.settings.message_ttl
    two.b.add_message("laptop/@boss", "@w1", f"out-of-order ref - {fid} lost.bin")
    waits = lambda: [w["who"] for w in two.b.db.execute("SELECT who FROM file_wants ORDER BY who")]
    for who in ("user:old", "user:again"):
        ops.get_file(two.b, who, fid)
    clock.advance(ttl - 10)
    for who in ("user:again", "user:new"):
        ops.get_file(two.b, who, fid)
    clock.advance(20)
    with monkeypatch.context() as m:  # the offer comes between the sweep's query and its transaction
        m.setattr(files, "row", lambda bus, i: {"id": i})
        files.sweep(two.b)
    assert waits() == ["user:again", "user:new", "user:old"]
    files.sweep(two.b)
    assert waits() == ["user:again", "user:new"]


def test_f_x_no_offer_leaves_before_the_message_is_stored(two, proj, monkeypatch):
    (proj / "b.txt").write_text("b")
    real, n = files._snapshot, []

    def snap(*a):
        n.append(1)
        if len(n) == 2:  # the daemon runs between the two copies, then the second copy fails
            two.cycle(two.a, two.ra)
            raise BusError("disk full")
        return real(*a)
    monkeypatch.setattr(files, "_snapshot", snap)
    with pytest.raises(BusError, match="disk full"):
        two.send("report.pdf", "b.txt")
    assert two.hub.pull("server")[0] == [] and not two.a.outbox_due()
    assert files.rows(two.a) == [] and not list((two.a.root / "files").glob("*"))


def test_f_a_delivery_error_keeps_the_files(pair, monkeypatch):
    """The message is stored and the sweep delivers it later, so its files must stay."""
    monkeypatch.setattr(ops, "attempt", lambda *a: 1 / 0)
    with pytest.raises(ZeroDivisionError):
        ops.send_message(pair, "@boss", "@w1", "x", paths=["report.pdf"])
    r, = files.rows(pair)
    assert (pair.root / "files" / r["id"] / "report.pdf").exists() and r["id"] in pair.inbox("@w1")[0]["body"]


def test_f_x_the_wait_is_one_step_with_the_state_check(two, monkeypatch):
    f, = two.send("report.pdf")
    two.b.add_message("laptop/@boss", "@w1", f"out-of-order ref - {f['id']} report.pdf")
    real, seen = files.row, []
    monkeypatch.setattr(files, "row", lambda bus, i: (seen.append(bus.db.in_transaction), real(bus, i))[1])
    ops.get_file(two.b, "@w1", f["id"])
    assert seen == [True]


def test_f_x_a_crash_after_the_last_chunk_loses_no_wake(two, monkeypatch):
    f, = two.send("report.pdf")
    two.b.add_message("laptop/@boss", "@w1", f"out-of-order ref - {f['id']} report.pdf")
    ops.get_file(two.b, "@w1", f["id"])
    two.cycle(two.a, two.ra)
    real = Bus.record_seen_envelope
    monkeypatch.setattr(Bus, "record_seen_envelope", lambda *a, **k: 1 / 0)
    with pytest.raises(ZeroDivisionError):
        two.cycle(two.b, two.rb)
    monkeypatch.setattr(Bus, "record_seen_envelope", real)
    two.cycle(two.b, two.rb)
    assert len([m for m in two.b.inbox("@w1") if "is here" in m["body"]]) == 1


def test_f_x_waiting_sessions_learn_that_a_file_failed(two, proj, clock, monkeypatch):
    two.b.settings.file_max_bytes = 5
    f, = two.send("report.pdf")
    two.b.add_message("laptop/@boss", "@w1", f"out-of-order ref - {f['id']} report.pdf and - {'e' * 12} lost.txt")
    ops.get_file(two.b, "@w1", f["id"])
    two.both()
    assert any(to == "@w1" and "was refused here" in b and "too large" in b for to, b in two.woken)

    two.b.settings.file_max_bytes = 1000
    monkeypatch.setattr(two.hub, "put_blob", lambda *a: (_ for _ in ()).throw(RelayOffline("down")))
    (proj / "new.txt").write_text("not on the hub yet")
    g, = two.send("new.txt")
    two.both()
    assert ops.get_file(two.b, "@w1", g["id"])["state"] == "receiving"
    ops.get_file(two.b, "@w1", "e" * 12)  # a wrong id
    sent = []
    clock.advance(two.b.settings.message_ttl + 1)
    sweep(two.b, liveness=lambda a: True, deliver=lambda to, body, frm: sent.append(body))
    assert [b for b in sent if "file" in b] == [f"[bus from bus] file {'e' * 12} did not arrive. Check the id, or ask "
                                                f"for it again."]
    clock.advance(two.b.settings.keep_files)
    sweep(two.b, liveness=lambda a: True, deliver=lambda to, body, frm: sent.append(body))
    assert any(g["id"] in b and "end time" in b for b in sent)
    assert not two.b.db.execute("SELECT 1 FROM file_wants").fetchone()


def test_f_x_no_files_for_a_remote_creator_without_a_device(two):
    t = ops.create_task(two.a, "user:cli", "server/@w1", "t", "b", deliver=lambda *x: None)["task"]
    two.both()
    # Simulate a legacy pre-upgrade mirror row whose creator lacked a device prefix (`user:cli`).
    two.b.db.execute("UPDATE tasks SET creator='user:cli' WHERE global_id=?", (t["global_id"],))
    ops.claim_task(two.b, "@w1", t["global_id"])
    with pytest.raises(BusError, match="on another device"):
        ops.update_task(two.b, "@w1", t["global_id"], "done", "ok", paths=["report.pdf"])
    assert files.rows(two.b) == [] and two.b.task_by_global_id(t["global_id"])["state"] != "done"


def test_f_x_refused_offers_tell_the_sender(two, proj):
    two.b.settings.file_max_bytes = 5
    f, = two.send("report.pdf")
    two.both(3)
    assert files.row(two.a, f["id"])["state"] == "refused"
    note, = [b for to, b in two.woken if to == "@boss"]
    assert "refused by server" in note and "too large" in note
    with pytest.raises(BusError, match="refused"):
        ops.get_file(two.b, "@w1", f["id"])
    two.b.settings.file_max_bytes = 1000
    g = ops.send_message(two.a, "@boss", "server/@ghost", "x", deliver=lambda *x: None, paths=["report.pdf"])["files"][0]
    two.both(3)
    assert "no session @ghost" in files.row(two.a, g["id"])["error"]


def offer(fid="a" * 12, data=b"evil", name="x.txt", frm="laptop", sender=None, **over):
    import hashlib
    sha = hashlib.sha256(data).hexdigest()
    return make_envelope(kind="file", from_device=frm, to_device="server", sender=sender or f"{frm}/@boss",
                         recipient="server/@w1", chunks=[sha],
                         payload={"file": {"id": fid, "name": name, "bytes": len(data), "sha256": sha, **over}})


def test_f_x_hostile_offers(two, proj, tmp_path):
    f, = two.send("report.pdf")
    two.both()
    mine = two.b.root / "files" / f["id"] / "report.pdf"
    for data in (b"evil", b"evil!"):
        import hashlib
        two.hub.put_blob(hashlib.sha256(data).hexdigest(), data)
    two.hub.push(offer(fid=f["id"]))  # an id that is in use, other content
    two.hub.push(offer(fid="b" * 12, name="../../../pwn.txt"))
    two.hub.push(offer(fid="c" * 12, sha256="0" * 64))  # the chunks are right, the whole file is not
    two.hub.push(offer(fid="d" * 12, sender="other/@boss"))
    pulled = two.cycle(two.b, two.rb)["pulled"]
    assert (pulled["applied"], pulled["rejected"]) == (1, 3)
    assert mine.read_bytes() == b"%PDF report"
    assert ops.get_file(two.b, "@w1", "b" * 12)["path"] == str(two.b.root / "files" / ("b" * 12) / "pwn.txt")
    assert not list(tmp_path.rglob("pwn.txt"))[1:]
    assert files.row(two.b, "c" * 12)["state"] == "refused" and not (two.b.root / "files" / ("c" * 12)).exists()
    assert files.row(two.b, "d" * 12)["state"] == "refused"
    if os.name == "posix":
        assert mine.stat().st_mode & 0o777 == 0o600


@pytest.mark.parametrize("over", [{"id": "../x"}, {"id": None}, {"name": ""}, {"name": 5}, {"bytes": -1}, {"bytes": True},
                                  {"bytes": FILE_CHUNK * 9}, {"sha256": "zz"}, {"task": 7}])
def test_f_x_bad_envelopes(over):
    with pytest.raises(BusError):
        offer(**over)
    env = offer()
    for chunks in (None, "x", ["zz"], [env["chunks"][0]] * 2):
        with pytest.raises(BusError):
            validate_envelope({**env, "chunks": chunks})


def test_f_x_only_file_envelopes_have_chunks(tmp_path, clock):
    """The relays read `chunks` when they clean up: a bad value must not get there."""
    env = make_envelope(kind="message", from_device="laptop", to_device="server", sender="laptop/@boss",
                        recipient="server/@w1", payload={"text": "x"})
    for chunks in (1, [{}], ["0" * 64]):
        with pytest.raises(BusError, match="takes no chunks"):
            validate_envelope({**env, "chunks": chunks})
    (tmp_path / "shared").mkdir()
    relay = FolderRelay(tmp_path / "shared", "laptop", now=clock)
    relay.push(env)
    day, = (tmp_path / "shared" / "outbox" / "laptop").iterdir()
    day.write_bytes(day.read_bytes() + b'{"chunks": 1}\n{"chunks": [{}]}\n')  # any program can write a synced folder
    assert relay.cleanup_own_files(blob_grace=0)["blobs"] == 0


def test_f_x_a_receipt_changes_only_a_file_of_that_device(two):
    f, = two.send("report.pdf")
    two.both()
    env = {"payload": {"file": f["id"], "file_state": "refused", "error": "x"}, "from_device": "other"}
    assert files.apply_receipt(two.a, env) is None and files.row(two.a, f["id"])["state"] == "sent"
    for p in ({"file": 5, "file_state": "fetched"}, {"file": f["id"], "file_state": "ready"}, {}):
        assert files.apply_receipt(two.a, {"payload": p, "from_device": "server"}) is None


def test_f_x_old_peer_old_hub_and_relay_limit(two):
    def send(why):
        with pytest.raises(BusError, match=why):
            two.send("report.pdf")
        assert files.rows(two.a) == [] and not two.a.outbox_due()
    two.a.meta_set("relay_file_max", "0")
    send("upgrade agent-bus on the hub")
    two.a.meta_set("relay_file_max", "5")
    send("too large for this relay")
    two.a.db.execute("DELETE FROM meta WHERE key='relay_file_max'")
    send("did not check the relay")
    two.a.meta_set("relay_file_max", "-1")
    two.hub.publish_presence("server", {"device": "server", "pub_id": "old", "sessions": []})  # version 0.2.2
    sync.sync_remote_presence(two.a, two.ra)
    send("cannot receive files")


def test_f_x_message_that_fails_takes_the_offer_back(two):
    with pytest.raises(BusError, match="too long"):
        two.send("report.pdf", text="x" * 4090)
    assert not two.a.outbox_due() and files.rows(two.a) == []


def test_f_x_never_complete_file_ends(two, clock, monkeypatch):
    monkeypatch.setattr(two.hub, "put_blob", lambda *a: (_ for _ in ()).throw(RelayOffline("down")))
    f, = two.send("report.pdf")
    two.both()
    assert files.row(two.b, f["id"])["state"] == "receiving"
    clock.advance(two.b.settings.keep_files + 1)
    sweep(two.b, deliver=lambda *a: None), sweep(two.a, deliver=lambda *a: None)
    assert {files.row(x, f["id"])["state"] for x in (two.a, two.b)} == {"expired"}
    assert not (two.b.root / "files" / f["id"]).exists()


# --- the hub and the other relays keep the chunks ---

def test_f_hub_keeps_chunks_until_the_receiver_acks(tmp_path, clock):
    h = hub_board.HubStore(tmp_path / "hub", now=clock)
    try:
        env = offer()
        h.put_blob(env["chunks"][0], b"evil")
        h.push("laptop", env)
        clock.advance(5 * 3600 - 0)
        h.cleanup()
        assert h.get_blob(env["chunks"][0]) is None  # its envelope ended after 1 hour
        env2 = make_envelope(kind="file", from_device="laptop", to_device="server", sender="laptop/@boss",
                             recipient="server/@w1", chunks=env["chunks"], payload=env["payload"], ttl_sec=7 * 86400)
        h.put_blob(env["chunks"][0], b"evil")
        h.push("laptop", env2)
        clock.advance(3 * 86400)
        h.cleanup()
        assert h.get_blob(env["chunks"][0]) == b"evil"
        h.ack("server", [env2["id"]])
        h.cleanup()
        assert h.get_blob(env["chunks"][0]) is None
    finally:
        h.close()


def test_f_hub_new_upload_of_old_content_and_full_hub(tmp_path, clock):
    h = hub_board.HubStore(tmp_path / "hub", now=clock)
    try:
        sha = offer()["chunks"][0]
        h.put_blob(sha, b"evil")
        clock.advance(7200)
        h.put_blob(sha, b"evil")  # sent again: a new grace time
        h.cleanup()
        assert h.get_blob(sha) == b"evil"
        h.max_blob_bytes = 6
        with pytest.raises(hub_board.HubFull):
            h.put_blob(offer(data=b"more")["chunks"][0], b"more")
        h.put_blob(sha, b"evil")
    finally:
        h.close()


def test_f_https_hub_end_to_end(tmp_path, clock, alive, proj, monkeypatch):  # noqa: F811
    """The real server and client: 3 MB while the receiver sleeps, a full hub, an old hub, and size limits."""
    import time

    from agent_bus import hub
    from test_cross_device_p2 import _make_bus, _start_hub, _stop_hub
    hdir = tmp_path / "hub"
    hub.init_hub(hdir, host="127.0.0.1", port=0, apply=True)
    store = hub.HubStore(hdir)
    toks = {d: store.auth.add_device(d)["token"] for d in ("laptop", "server")}
    store.close()
    srv, thread, port = _start_hub(hdir)
    clock.t = time.time()
    buses = []
    try:
        for d in toks:
            buses.append(_make_bus(tmp_path / d, d, f"https://127.0.0.1:{port}", toks[d], hdir / "hub.crt", clock))
        (a, ra), (b, rb) = buses
        ops.lead(a, ident("claude", "s1", cwd=str(proj)), "boss", deliver=lambda *x: None)
        ops.join(b, ident("claude", "s2", cwd=str(proj)), "w1", lead="none", deliver=lambda *x: None)
        woken = []
        run = lambda bus, relay: daemon.run_once(bus, relay, deliver=lambda to, body, frm: woken.append(body))
        run(a, ra), run(b, rb), run(a, ra)
        assert a.meta_get("relay_file_max") == "-1"
        data = blob(3 * 1024 ** 2 + 1)
        (proj / "model.bin").write_bytes(data)
        send = lambda: ops.send_message(a, "@boss", "server/@w1", "m", paths=["model.bin"])["files"][0]["id"]
        srv.store.max_blob_bytes = FILE_CHUNK  # full after one chunk: it waits, then goes on
        fid = send()
        assert not run(a, ra)["offline"] and files.row(a, fid)["done"] == 1
        assert "full" in files.row(a, fid)["error"]
        srv.store.max_blob_bytes = hub_board.MAX_BLOB_BYTES
        clock.advance(a.settings.outbox_retry_after + 1)
        run(a, ra)
        assert files.row(a, fid)["state"] == "sent"
        run(b, rb)
        assert any(fid in w for w in woken)
        assert Path(ops.get_file(b, "@w1", fid)["path"]).read_bytes() == data
        run(b, rb), run(a, ra)
        assert files.row(a, fid)["state"] == "fetched"

        monkeypatch.setattr(ra, "_json_req", lambda *x, **k: ({"ok": True}, {}))  # the /health of 0.2.2
        assert ra.file_limit() == 0
    finally:
        for bus, _ in buses:
            bus.close()
        _stop_hub(srv, thread)


def test_f_hub_room_check_with_parallel_uploads(tmp_path, clock, monkeypatch):
    import threading
    import time
    h = hub_board.HubStore(tmp_path / "hub", now=clock)
    real = Path.write_bytes
    monkeypatch.setattr(Path, "write_bytes", lambda p, d: (time.sleep(0.05), real(p, d))[1])
    try:
        h.max_blob_bytes = 8
        full = []

        def put(i):
            data = b"chk%d" % i
            try:
                h.put_blob(offer(data=data)["chunks"][0], data)
            except hub_board.HubFull:
                full.append(i)
        ts = [threading.Thread(target=put, args=(i,)) for i in range(6)]
        [t.start() for t in ts], [t.join() for t in ts]
        assert len(full) == 4 and len(list((h.root / "blobs").glob("*.bin"))) == 2
    finally:
        h.close()


def test_f_hub_cleanup_keeps_a_chunk_that_is_sent_again(tmp_path, clock):
    h = hub_board.HubStore(tmp_path / "hub", now=clock)
    try:
        sha = offer()["chunks"][0]
        h.put_blob(sha, b"evil")
        clock.advance(7200)
        lock, n = h._lock, []

        class Between:  # a new upload after cleanup read the records, before it deletes
            def __enter__(self):
                n.append(1)
                if len(n) == 2:
                    h._lock = lock
                    h.put_blob(sha, b"evil")
                    h._lock = self
                return lock.__enter__()

            def __exit__(self, *a):
                return lock.__exit__(*a)
        h._lock = Between()
        h.cleanup()
        h._lock = lock
        assert len(n) == 2 and h.get_blob(sha) == b"evil"
    finally:
        h.close()


class Reverse:
    """A stand-in for age: the tests need no age program."""
    scheme = "age-v1"

    def encrypt_bytes(self, b):
        return b"E" + b[::-1]

    def decrypt_bytes(self, b):
        return b[1:][::-1]


def test_f_folder_relay_encrypted(tmp_path, clock, alive, proj):  # noqa: F811
    from agent_bus.crypto import Cipher
    cipher = type("C", (Reverse, Cipher), {})()
    shared = tmp_path / "shared"
    shared.mkdir()
    t = Two(tmp_path, clock, proj, [FolderRelay(shared, d, cipher=cipher, now=clock) for d in ("laptop", "server")])
    try:
        data = blob(FILE_CHUNK + 9)
        (proj / "private-name.bin").write_bytes(data)
        f, = t.send("private-name.bin")
        t.cycle(t.a, t.ra)
        t.ra.cleanup_own_files(blob_grace=0)
        raw = b"".join(p.read_bytes() for p in shared.rglob("*") if p.is_file())
        assert b"private-name" not in raw
        t.cycle(t.b, t.rb)
        assert Path(ops.get_file(t.b, "@w1", f["id"])["path"]).read_bytes() == data
    finally:
        t.a.close(), t.b.close()


def test_f_relay_limits():
    assert GitRelay.file_limit(None) == 5 * 1024 * 1024 and FolderRelay.file_limit(None) is None

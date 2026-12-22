"""Cross-device Phase 4B tests: Pathway E private Git outbox relay (`agent_bus/relay/git.py`)."""
import base64
import json
import subprocess
from pathlib import Path

import pytest

from agent_bus import cli, crypto, daemon, doctor, oslayer, remote, sync
from agent_bus.relay import GitRelay, RelayOffline
from agent_bus.relay.git import check_branch, check_repo_url, git_available, normalize_repo_url
from agent_bus.store import Bus, BusError, Settings

pytestmark = pytest.mark.skipif(not git_available()[0], reason="git CLI not installed")


class Clock:
    def __init__(self, t=1_735_000_000.0):
        self.t = float(t)

    def __call__(self):
        return self.t

    def advance(self, seconds: float):
        self.t += seconds


class FakeCipher(crypto.Cipher):
    """Deterministic reversible test cipher (proves no plaintext enters Git commits without requiring `age`)."""

    scheme = "fake-v1"

    def encrypt_bytes(self, data: bytes) -> bytes:
        return b"ENC:" + base64.b64encode(data[::-1])

    def decrypt_bytes(self, data: bytes) -> bytes:
        if not data.startswith(b"ENC:"):
            raise BusError("expected encrypted payload")
        return base64.b64decode(data[4:])[::-1]


def _init_bare(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    subprocess.run(oslayer.command("git", oslayer.which) + ["init", "--bare", str(path)],
                   check=True, capture_output=True)
    return path


def _make_bus(root: Path, device_id: str, clock: Clock) -> Bus:
    root.mkdir(parents=True, exist_ok=True)
    return Bus(root=root, settings=Settings(cross_device=True, device_id=device_id), now=clock)


def test_p4g_git_relay_validation_and_remote_init_guards(tmp_path, monkeypatch):
    # git_available returns False when oslayer.which falls back to bare 'git'.
    monkeypatch.setattr(oslayer, "which", lambda name: name)
    assert git_available()[0] is False
    monkeypatch.undo()

    # Option-injection, embedded credentials, and bad branch guards.
    with pytest.raises(BusError, match="cannot start with '-'"):
        check_repo_url("--upload-pack=evil")
    with pytest.raises(BusError, match="requires --repo"):
        check_repo_url("   ")
    for cred_url in ("https://ghp_secret@github.com/org/repo.git", "https://user:pass@example.com/repo.git"):
        with pytest.raises(BusError, match="credentials"):
            check_repo_url(cred_url)
    assert normalize_repo_url("git@github.com:org/repo.git") == "git@github.com:org/repo.git"
    assert normalize_repo_url("ssh://git@github.com/org/repo.git") == "ssh://git@github.com/org/repo.git"
    for bad_branch in ("-main", "a..b", "a//b", "main.lock", "bad name"):
        with pytest.raises(BusError, match="bad git branch"):
            check_branch(bad_branch)

    bus_root = tmp_path / "bus"
    bare = _init_bare(tmp_path / "remote.git")

    # Relative local repo path is resolved to absolute during plan_init.
    monkeypatch.chdir(tmp_path)
    p_rel = remote.plan_init(bus_root, pathway="git", device_id="laptop", git_repo="remote.git", encrypt=False)
    assert p_rel["config"]["relay"]["repo"] == str(bare.resolve())

    # Reject workdir containing bus_dir and age_key inside workdir.
    with pytest.raises(BusError, match="must not contain bus_dir"):
        remote.plan_init(bus_root, pathway="git", device_id="laptop", git_repo=str(bare),
                         git_workdir=str(bus_root), encrypt=False)
    with pytest.raises(BusError, match="must not contain bus_dir"):
        remote.plan_init(bus_root, pathway="git", device_id="laptop", git_repo=str(bare),
                         git_workdir=str(tmp_path), encrypt=False)
    wdir = bus_root / "git-relay"
    with pytest.raises(BusError, match="inside the git workdir"):
        remote.plan_init(bus_root, pathway="git", device_id="laptop", git_repo=str(bare),
                         git_workdir=str(wdir), encrypt=True, age_key=str(wdir / "relay.age.key"))

    # Default encrypt=True for git pathway.
    p_def = remote.plan_init(bus_root, pathway="git", device_id="laptop", git_repo=str(bare))
    assert p_def["config"]["relay"]["encrypt"] is True and p_def["age_key"]

    # Apply with --no-encrypt and verify daemon.relay_from_config builds GitRelay cleanly.
    p = remote.plan_init(bus_root, pathway="git", device_id="laptop", git_repo=str(bare), encrypt=False)
    remote.apply_init(p)
    rel, rcfg = daemon.relay_from_config(bus_root)
    assert isinstance(rel, GitRelay) and rcfg["pathway"] == "git" and rel.branch == "main"


def test_p4g_git_relay_empty_repo_concurrent_push_rebase_blobs_and_presence(tmp_path, monkeypatch):
    # Prove commits and rebases succeed with zero global/system Git user.name/user.email config.
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", "/dev/null" if not oslayer.IS_WINDOWS else "NUL")
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    clk = Clock()
    bare = _init_bare(tmp_path / "outbox.git")
    cipher = FakeCipher()

    lap_bus = _make_bus(tmp_path / "lap-bus", "laptop", clk)
    srv_bus = _make_bus(tmp_path / "srv-bus", "server", clk)
    r_lap = GitRelay(str(bare), tmp_path / "lap-git", "laptop", cipher=cipher, now=clk)
    r_srv = GitRelay(str(bare), tmp_path / "srv-git", "server", cipher=cipher, now=clk)
    rec_lap, rec_srv = [], []
    del_lap = lambda to, body, sender: rec_lap.append((to, body, sender))
    del_srv = lambda to, body, sender: rec_srv.append((to, body, sender))
    try:
        lap_bus.add_node("lead", "claude", "11111111-1111-4111-8111-111111111111", "orchestrator", None)
        srv_bus.add_node("w1", "codex", "22222222-2222-4222-8222-222222222222", "worker", None)

        # 1. Pull on a brand-new empty bare repo returns cleanly (0 envelopes).
        assert sync.pull_and_apply(lap_bus, r_lap, deliver=del_lap)["applied"] == 0

        # 2. First push from laptop creates remote branch; server clones/pulls and receives it.
        secret_msg = "TOP_SECRET_GIT_PAYLOAD_42"
        sync.send_remote_message(lap_bus, "@lead", "server/@w1", secret_msg)
        assert sync.flush_outbox(lap_bus, r_lap)["sent"] == 1
        assert sync.pull_and_apply(srv_bus, r_srv, deliver=del_srv)["applied"] == 1
        assert len(rec_srv) == 1 and secret_msg in rec_srv[0][1]

        # Prove plaintext never landed inside the Git clone outbox files.
        raw_outbox = b"".join(p.read_bytes() for p in (tmp_path / "lap-git" / "outbox" / "laptop").glob("*.jsonl"))
        assert secret_msg.encode() not in raw_outbox

        # 3. Concurrent pushes (push race): laptop pushes first, server pushes without pulling first -> auto-rebase!
        sync.send_remote_message(lap_bus, "@lead", "server/@w1", "from laptop concurrent")
        assert sync.flush_outbox(lap_bus, r_lap)["sent"] == 1

        sync.send_remote_message(srv_bus, "@w1", "laptop/@lead", "from server concurrent")
        assert sync.flush_outbox(srv_bus, r_srv)["sent"] == 1  # hits non-ff, rebases cleanly, pushes!

        assert sync.pull_and_apply(lap_bus, r_lap, deliver=del_lap)["applied"] == 1
        assert sync.pull_and_apply(srv_bus, r_srv, deliver=del_srv)["applied"] == 1
        assert "from server concurrent" in rec_lap[-1][1]
        assert "from laptop concurrent" in rec_srv[-1][1]

        # 4. Encrypted 512 KB report blob crosses Git relay intact.
        big_report = "G" * (512 * 1024 - 1024) + "\nSECRET_BLOB_TAIL"
        t = sync.create_remote_task(lap_bus, "@lead", "server/@w1", "big git task", "body")
        assert sync.flush_outbox(lap_bus, r_lap)["sent"] >= 1
        assert sync.pull_and_apply(srv_bus, r_srv, deliver=del_srv)["applied"] >= 1
        srv_t = srv_bus.task_by_global_id(t["global_id"])
        assert srv_t is not None
        sync.claim_remote_task(srv_bus, "@w1", t["global_id"])
        sync.flush_outbox(srv_bus, r_srv)
        sync.pull_and_apply(lap_bus, r_lap, deliver=del_lap)
        sync.flush_outbox(lap_bus, r_lap)
        sync.pull_and_apply(srv_bus, r_srv, deliver=del_srv)

        sync.update_remote_task(srv_bus, "@w1", t["global_id"], "done", "done with blob", report=big_report)
        sync.flush_outbox(srv_bus, r_srv)
        sync.pull_and_apply(lap_bus, r_lap, deliver=del_lap)
        done_t = lap_bus.task(t["id"])
        assert done_t["state"] == "done" and done_t["report_path"]
        assert Path(done_t["report_path"]).read_text(encoding="utf-8") == big_report
        # Blob file stored in Git is ciphertext.
        blob_files = list((tmp_path / "srv-git" / "blobs" / "server").glob("*.bin"))
        assert blob_files and b"SECRET_BLOB_TAIL" not in blob_files[0].read_bytes()

        # 5. Presence sync works across Git relay.
        sync.publish_local_presence(lap_bus, r_lap, state_fn=lambda _: "idle")
        sync.publish_local_presence(srv_bus, r_srv, state_fn=lambda _: "busy")
        assert sync.sync_remote_presence(lap_bus, r_lap) == 1
        assert sync.sync_remote_presence(srv_bus, r_srv) == 1
        assert lap_bus.remote_session_alive("server", "@w1") is True
        assert srv_bus.remote_session_alive("laptop", "@lead") is True

        # 6. Automatic cleanup during pull deletes closed acked day files AND commits cleanly (no dirty worktree).
        clk.advance(2 * 86400)
        r_lap.pull()
        st = subprocess.run(oslayer.command("git", oslayer.which) + ["status", "--porcelain"],
                            cwd=str(tmp_path / "lap-git"), capture_output=True, text=True, check=True)
        assert st.stdout.strip() == ""
        assert list((tmp_path / "lap-git" / "outbox" / "laptop").glob("*.jsonl")) == []

        # 7. Existing worktree verification rejects mismatched fetch URL, pushurl, branch, foreign staged edits, and symlinks,
        #    while recovering cleanly from own interrupted staged changes and resisting .gitignore rules.
        other_bare = _init_bare(tmp_path / "other.git")
        r_wrong = GitRelay(str(other_bare), tmp_path / "lap-git", "laptop", cipher=cipher, now=clk)
        with pytest.raises(BusError, match="points to"):
            r_wrong.pull()
        r_wrong_br = GitRelay(str(bare), tmp_path / "lap-git", "laptop", branch="other", cipher=cipher, now=clk)
        with pytest.raises(BusError, match="expected branch"):
            r_wrong_br.pull()

        # Override remote.origin.pushurl -> must be rejected!
        subprocess.run(oslayer.command("git", oslayer.which) + ["remote", "set-url", "--push", "origin", str(other_bare)],
                       cwd=str(tmp_path / "lap-git"), check=True)
        try:
            with pytest.raises(BusError, match="push URLs"):
                r_lap.pull()
        finally:
            subprocess.run(oslayer.command("git", oslayer.which) + ["config", "--unset-all", "remote.origin.pushurl"],
                           cwd=str(tmp_path / "lap-git"), check=True)

        # Own interrupted staged file recovers cleanly; unrelated staged file is refused.
        own_staged = tmp_path / "lap-git" / "presence" / "laptop.json"
        own_staged.write_text('{"interrupted":true}\n', encoding="utf-8")
        subprocess.run(oslayer.command("git", oslayer.which) + ["add", "-f", "presence/laptop.json"],
                       cwd=str(tmp_path / "lap-git"), check=True)
        sync.publish_local_presence(lap_bus, r_lap, state_fn=lambda _: "idle")  # recovers & commits!

        stray = tmp_path / "lap-git" / "README.md"
        stray.write_text("unrelated\n", encoding="utf-8")
        subprocess.run(oslayer.command("git", oslayer.which) + ["add", "README.md"],
                       cwd=str(tmp_path / "lap-git"), check=True)
        try:
            with pytest.raises(BusError, match="unexpected staged change"):
                r_lap.pull()
        finally:
            subprocess.run(oslayer.command("git", oslayer.which) + ["reset", "HEAD", "README.md"],
                           cwd=str(tmp_path / "lap-git"), check=True)
            stray.unlink(missing_ok=True)

        # Global/repo .gitignore matching *.jsonl and *.bin must NOT drop relay files.
        (tmp_path / "lap-git" / ".gitignore").write_text("*.jsonl\n*.bin\n", encoding="utf-8")
        try:
            sync.send_remote_message(lap_bus, "@lead", "server/@w1", "ignores resisted")
            assert sync.flush_outbox(lap_bus, r_lap)["sent"] == 1
            assert sync.pull_and_apply(srv_bus, r_srv, deliver=del_srv)["applied"] == 1
            assert "ignores resisted" in rec_srv[-1][1]
        finally:
            (tmp_path / "lap-git" / ".gitignore").unlink(missing_ok=True)

        if not oslayer.IS_WINDOWS:
            esc = tmp_path / "outside.txt"
            esc.write_text("do not touch", encoding="utf-8")
            link = tmp_path / "lap-git" / "outbox" / "laptop" / "escape.jsonl"
            link.parent.mkdir(parents=True, exist_ok=True)
            link.symlink_to(esc)
            try:
                with pytest.raises(BusError, match="symlink refused"):
                    r_lap.pull()
            finally:
                link.unlink(missing_ok=True)
    finally:
        lap_bus.close()
        srv_bus.close()


def test_p4g_git_relay_offline_cli_and_doctor(tmp_path, capsys):
    bare = _init_bare(tmp_path / "ok.git")
    bus_root = tmp_path / "bus"

    # Unreachable repo raises RelayOffline cleanly.
    r_bad = GitRelay(str(tmp_path / "missing-remote.git"), tmp_path / "bad-work", "laptop")
    with pytest.raises(RelayOffline):
        r_bad.pull()

    # CLI `bus remote init --pathway git ... --apply` works end-to-end.
    assert cli.run([
        "remote", "init", "--pathway", "git", "--device", "laptop",
        "--repo", str(bare), "--branch", "main", "--no-encrypt", "--apply",
    ], bus=Bus(root=bus_root)) == 0
    res = json.loads(capsys.readouterr().out)
    assert res["applied"] is True and res["pathway"] == "git"

    settings = Settings.load(bus_root)
    checks_ok = {c["check"]: c for c in doctor.check_remote(bus_root, settings, doctor.run_cmd)}
    assert checks_ok["git cli"]["ok"] is True
    assert checks_ok["git workdir"]["ok"] is True
    assert checks_ok["git remote"]["ok"] is True

    # Doctor reports unreachable remote as ok=False.
    cfg = remote.load_config(bus_root)
    cfg["relay"]["repo"] = str(tmp_path / "does-not-exist.git")
    remote.save_config(bus_root, cfg)
    checks_bad = {c["check"]: c for c in doctor.check_remote(bus_root, settings, doctor.run_cmd)}
    assert checks_bad["git remote"]["ok"] is False


def test_p4g_url_rewrite_rule_does_not_break_the_worktree_check(tmp_path, monkeypatch):
    bare = _init_bare(tmp_path / "outbox.git")
    cfg = tmp_path / "gitconfig"
    cfg.write_text(f'[url "{tmp_path.as_posix()}/"]\n\tinsteadOf = https://git.invalid/\n', encoding="utf-8")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(cfg))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    r = GitRelay("https://git.invalid/outbox.git", tmp_path / "work", "laptop")
    r.publish_presence({"pub_id": "1", "sessions": []})  # the first call makes the worktree
    r.publish_presence({"pub_id": "2", "sessions": []})  # later calls verify it
    r.pull()
    n = subprocess.run(oslayer.command("git", oslayer.which) + ["-C", str(bare), "rev-list", "--count", "main"],
                       capture_output=True, text=True, check=True)
    assert n.stdout.strip() == "2"
    # A second fetch URL is still refused.
    subprocess.run(oslayer.command("git", oslayer.which) + ["remote", "set-url", "--add", "origin", "https://other.invalid/x.git"],
                   cwd=str(tmp_path / "work"), check=True)
    with pytest.raises(BusError, match="points to"):
        r.pull()


@pytest.mark.parametrize("pathway,args,want", [
    ("git", [], (15.0, 120.0)),
    ("git", ["--interval", "5", "--presence-every", "60"], (5.0, 60.0)),
    ("hub", [], (2.0, 30.0)),
])
def test_p4g_daemon_pace_follows_the_pathway(tmp_path, monkeypatch, capsys, pathway, args, want):
    seen = []
    monkeypatch.setattr(daemon, "relay_from_config", lambda root: (object(), {"pathway": pathway}))
    monkeypatch.setattr(daemon, "run_loop", lambda b, r, **kw: seen.append((kw["interval"], kw["presence_every"])) or {})
    b = _make_bus(tmp_path / "bus", "laptop", Clock())
    try:
        assert cli.run(["daemon", "run", *args], bus=b) == 0
    finally:
        b.close()
    capsys.readouterr()
    assert seen == [want]
    assert all(p * 2 < Settings().presence_ttl for _, p in (daemon.DEFAULT_PACE, *daemon.PACE.values()))

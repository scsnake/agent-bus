"""bus agy-capture: the agy token file, written by Python in place of scripts/agy_capture.sh (DESIGN.md 7.10)."""
import json
import os
import shutil
import subprocess
import sys

import pytest

from agent_bus import cli, oslayer
from agent_bus.adapters import agy as ad_agy
from agent_bus.adapters.agy import agy_capture
from agent_bus.store import Bus, BusError

ENV = {"ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:1", "ANTIGRAVITY_CSRF_TOKEN": "secret-token",
       "ANTIGRAVITY_CONVERSATION_ID": "conv-1"}
AGY = [(4242, "zsh"), (4243, "agy"), (1, "launchd")]


@pytest.mark.skipif(os.name == "nt", reason="file modes: Windows uses the folder ACL (test_windows.py)")
def test_cap1_writes_private_token_file(tmp_path, monkeypatch):
    monkeypatch.setattr(oslayer, "proc_start", lambda pid: None)  # no start time: no START line
    root = tmp_path / "bus"
    root.mkdir()
    r = agy_capture(root, env=ENV, chain=AGY)
    f = root / "agy" / "conv-1.env"
    assert r == {"conversation": "conv-1", "address": "agy:conv-1", "pid": 4243, "file": str(f)}
    assert f.read_text() == "ANTIGRAVITY_LS_ADDRESS=127.0.0.1:1\nANTIGRAVITY_CSRF_TOKEN=secret-token\nPID=4243\n"
    assert f.stat().st_mode & 0o777 == 0o600
    assert (root / "agy").stat().st_mode & 0o777 == 0o700
    assert root.stat().st_mode & 0o777 == 0o700
    assert [p.name for p in (root / "agy").iterdir()] == ["conv-1.env"]  # no temp file left


def test_cap1_result_has_no_token(tmp_path):
    assert "secret-token" not in json.dumps(agy_capture(tmp_path, env=ENV, chain=AGY))


def test_cap1_second_capture_replaces(tmp_path, monkeypatch):
    monkeypatch.setattr(oslayer, "proc_start", lambda pid: None)  # PID 9 is real on Linux (a kernel thread)
    agy_capture(tmp_path, env=ENV, chain=AGY)
    agy_capture(tmp_path, env={**ENV, "ANTIGRAVITY_CSRF_TOKEN": "new"}, chain=[(9, "agy")])
    assert ad_agy.read_env_file(tmp_path / "agy" / "conv-1.env") == {
        "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:1", "ANTIGRAVITY_CSRF_TOKEN": "new", "PID": "9"}


@pytest.mark.parametrize("var", sorted(ENV))
def test_cap2_missing_variable(tmp_path, var):
    with pytest.raises(BusError, match=f"{var} not set"):
        agy_capture(tmp_path, env={k: v for k, v in ENV.items() if k != var}, chain=AGY)
    assert not (tmp_path / "agy").exists()


@pytest.mark.parametrize("conv", ["../x", ".hidden", "a/b", "-x"])
def test_cap2_bad_conversation_id(tmp_path, conv):
    with pytest.raises(BusError, match="bad agy conversation id"):
        agy_capture(tmp_path, env={**ENV, "ANTIGRAVITY_CONVERSATION_ID": conv}, chain=AGY)
    assert not (tmp_path / "agy").exists()


def test_cap2_no_agy_parent(tmp_path):
    with pytest.raises(BusError, match="no agy parent"):
        agy_capture(tmp_path, env=ENV, chain=[(4242, "zsh"), (1, "launchd")])
    assert not (tmp_path / "agy").exists()


def test_cap3_cli_prints_no_token(tmp_path, monkeypatch, capsys):
    for k, v in ENV.items():
        monkeypatch.setenv(k, v)
    monkeypatch.setattr(oslayer, "parent_chain", lambda *a, **k: AGY)
    assert cli.run(["agy-capture"], bus=Bus(root=tmp_path / "bus")) == 0
    out = capsys.readouterr().out
    assert json.loads(out)["address"] == "agy:conv-1"
    assert "secret-token" not in out
    assert (tmp_path / "bus" / "agy" / "conv-1.env").exists()


def test_cap3_cli_error_exit(tmp_path, monkeypatch, capsys):
    for k in ENV:
        monkeypatch.delenv(k, raising=False)
    assert cli.run(["agy-capture"], bus=Bus(root=tmp_path / "bus")) == 1
    assert "not set" in capsys.readouterr().err


def test_cap4_real_parent_chain(tmp_path):
    """A real process tree: a shell started as `agy` runs `bus agy-capture`; the PID in the file is that shell.

    A symlink, not a copy: macOS kills a copied /bin/sh (code signature), and ps shows the link name on both systems.
    """
    agy = tmp_path / "bin" / "agy"
    agy.parent.mkdir()
    agy.symlink_to(shutil.which("sh") or "/bin/sh")
    env = {"PATH": "/usr/bin:/bin", "HOME": str(tmp_path), "AGENT_BUS_DIR": str(tmp_path / "bus"),
           "PYTHONPATH": os.pathsep.join(sys.path), **ENV}
    code = f'"{sys.executable}" -c "from agent_bus.cli import main; main()" agy-capture; echo "shell=$$"'
    r = subprocess.run([str(agy), "-c", code], env=env, capture_output=True, text=True)
    if r.returncode != 0 or "no agy parent" in r.stderr:
        pytest.skip(f"this ps does not show the copied shell as agy: {r.stderr.strip()[:100]}")
    shell = r.stdout.strip().splitlines()[-1].split("=")[1]
    vals = ad_agy.read_env_file(tmp_path / "bus" / "agy" / "conv-1.env")
    assert vals["PID"] == shell
    assert "secret-token" not in r.stdout


def test_send_agy_strips_caller_antigravity_env(tmp_path, monkeypatch):
    """send_agy must not leak caller ANTIGRAVITY_* vars (conversation id, profile dir, metadata) to target LS."""
    target_env = {
        "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:54321",
        "ANTIGRAVITY_CSRF_TOKEN": "target-tok",
        "ANTIGRAVITY_CONVERSATION_ID": "target-conv",
    }
    monkeypatch.setattr(oslayer, "proc_start", lambda pid: None)
    agy_capture(tmp_path, env=target_env, chain=[(os.getpid(), "agy")])

    for k, v in {
        "ANTIGRAVITY_CONVERSATION_ID": "caller-conv",
        "ANTIGRAVITY_ROOT_CONVERSATION_ID": "caller-root",
        "ANTIGRAVITY_TRAJECTORY_ID": "caller-traj",
        "ANTIGRAVITY_APP_DATA_DIR": "/tmp/other-profile",
        "ANTIGRAVITY_SOURCE_METADATA": '{"tool":{"conversationId":"caller-conv"}}',
        "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:9999",
        "ANTIGRAVITY_CSRF_TOKEN": "caller-tok",
        "AGENT_BUS_TEST_KEEP": "yes",
    }.items():
        monkeypatch.setenv(k, v)

    seen = {}

    def fake_run(cmd, **kw):
        seen["cmd"] = cmd
        seen["env"] = kw["env"]
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(oslayer, "command", lambda name, which=None: [name])
    monkeypatch.setattr(ad_agy.subprocess, "run", fake_run)

    out = ad_agy.send_agy("target-conv", "hello", "@caller", tmp_path)
    assert out == "sent to agy conversation target-conv"
    sent_env = seen["env"]
    assert sent_env["ANTIGRAVITY_LS_ADDRESS"] == "127.0.0.1:54321"
    assert sent_env["ANTIGRAVITY_CSRF_TOKEN"] == "target-tok"
    assert sent_env["AGENT_BUS_TEST_KEEP"] == "yes"
    agy_keys = {k.upper() for k in sent_env if k.upper().startswith("ANTIGRAVITY_")}
    assert agy_keys == {"ANTIGRAVITY_LS_ADDRESS", "ANTIGRAVITY_CSRF_TOKEN"}

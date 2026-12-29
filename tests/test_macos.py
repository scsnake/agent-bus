"""Tests for macOS Finder Quick Action and GUI-confirmed file sending."""
import json
import os
import plistlib
import stat
import sys
from pathlib import Path

import pytest

from agent_bus import cli, macos, ops
from agent_bus.store import BusError
from test_nodes import alive, ident  # noqa: F401

posix_only = pytest.mark.skipif(sys.platform == "win32", reason="POSIX permissions and symlinks")

T1 = "019d8e02-52e3-74d1-a21d-38f05204198c"
T_OTHER = "019d8e02-52e3-74d1-a21d-38f052041999"
T_HIJACK = "019d8e02-52e3-74d1-a21d-38f0520419aa"
T_NEW1 = "019d8e02-52e3-74d1-a21d-38f0520419bb"
T_NEW2 = "019d8e02-52e3-74d1-a21d-38f0520419cc"
T_NEW3 = "019d8e02-52e3-74d1-a21d-38f0520419dd"
T_POST = "019d8e02-52e3-74d1-a21d-38f0520419ee"
T_CONC = "019d8e02-52e3-74d1-a21d-38f0520419ff"


@pytest.fixture
def bus_with_sessions(bus, alive, tmp_path):  # noqa: F811
    proj = tmp_path / "proj"
    (proj / ".git").mkdir(parents=True)
    ops.lead(bus, ident("claude", "s1", cwd=str(proj)), "boss", deliver=lambda *a: None)
    ops.join(bus, ident("codex", T1, cwd=str(proj)), "w1", lead="boss", deliver=lambda *a: None)
    # Add a gone local node (must not appear in list_targets).
    ops.join(bus, ident("agy", "a-gone", cwd=str(proj)), "old", lead="none", deliver=lambda *a: None)
    bus.db.execute("UPDATE nodes SET gone_at=? WHERE name='old'", (bus.now() - 10,))
    bus.db.commit()
    return bus


def test_list_targets_checks_live_state_and_remote_only(bus_with_sessions, alive):  # noqa: F811
    b = bus_with_sessions
    # Add a dead session whose gone_at is still NULL (between sweeps): must be excluded.
    # Also add a Codex node adopted from a name alias (not a thread UUID): must be excluded.
    # Also mark Codex node w1 with unknown liveness (None -> "?"): must show explicit "state unknown".
    proj = Path(b.node("boss")["cwd"])
    ops.join(b, ident("claude", "s-dead", cwd=str(proj)), "dead", lead="boss", deliver=lambda *a: None)
    ops.join(b, ident("codex", "codex-alias-name", cwd=str(proj)), "aliasw", lead="boss", deliver=lambda *a: None)
    alive["dead"] = False
    alive["w1"] = None
    alive["aliasw"] = None

    b.settings.cross_device = True
    b.settings.device_id = "macbook"
    now = b.now()
    b.db.execute(
        "INSERT INTO remote_sessions (device, address, kind, role, lead, cwd, state, updated_at, expires_at)"
        " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        ("gpubox", "@phd-lead", "agy", "orchestrator", None, "/data/model_proj", "idle", now, now + 600),
    )
    b.db.execute(
        "INSERT INTO remote_sessions (device, address, kind, role, lead, cwd, state, updated_at, expires_at)"
        " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        ("gpubox", "@expired", "claude", "worker", "@phd-lead", "/data/model_proj", "idle", now - 900, now - 10),
    )
    b.db.commit()

    targets = macos.list_targets(b)
    addrs = [t["address"] for t in targets]
    assert addrs == ["@boss", "@w1", "gpubox/@phd-lead"]
    assert "state unknown" in targets[1]["label"]
    assert "model_proj" in targets[2]["label"]
    assert "lead" in targets[0]["label"]

    # Control chars in local and remote session cwd metadata must be escaped in picker labels.
    b.db.execute("UPDATE nodes SET cwd=? WHERE name='boss'", ("/work/proj\n\u202ebad",))
    b.db.execute("UPDATE remote_sessions SET cwd=? WHERE address='@phd-lead'", ("/data/dir\n\u202erem",))
    b.db.commit()
    escaped_targets = {t["address"]: t["label"] for t in macos.list_targets(b)}
    for addr in ("@boss", "gpubox/@phd-lead"):
        lbl = escaped_targets[addr]
        assert "\n" not in lbl and "\u202e" not in lbl
        assert "\\n" in lbl and "\\u202e" in lbl


def test_send_confirmed_allows_outside_folder_but_blocks_secrets_and_never_send(bus_with_sessions, outbox, tmp_path):
    b = bus_with_sessions
    outside = tmp_path / "Downloads"
    outside.mkdir()
    doc = outside / "ballot.json"
    doc.write_text('{"ok": true}', encoding="utf-8")
    doc2 = outside / "notes.txt"
    doc2.write_text("hello", encoding="utf-8")

    # Outside folder succeeds via send_confirmed.
    res = macos.send_confirmed(b, [str(doc), str(doc2)], "@w1", note="from finder", deliver=outbox)
    assert len(res["files"]) == 2
    assert {f["name"] for f in res["files"]} == {"ballot.json", "notes.txt"}

    # Secret filenames remain blocked.
    secret = outside / ".env"
    secret.write_text("SECRET=1", encoding="utf-8")
    with pytest.raises(BusError, match="key or a secret"):
        macos.send_confirmed(b, [str(secret)], "@w1", deliver=outbox)

    # Folders remain blocked.
    with pytest.raises(BusError, match="folder"):
        macos.send_confirmed(b, [str(outside)], "@w1", deliver=outbox)

    # never_send remains blocked.
    blocked_dir = tmp_path / "patients"
    blocked_dir.mkdir()
    phi = blocked_dir / "scan.json"
    phi.write_text("{}", encoding="utf-8")
    (b.root / "config.json").write_text(json.dumps({"files": {"never_send": [str(blocked_dir)]}}), encoding="utf-8")
    with pytest.raises(BusError, match="must never be sent"):
        macos.send_confirmed(b, [str(phi)], "@w1", deliver=outbox)

    # Bus internal folder remains blocked.
    with pytest.raises(BusError, match="must never be sent"):
        macos.send_confirmed(b, [str(b.root / "config.json")], "@w1", deliver=outbox)


def test_finder_send_prompt_shows_all_resolved_paths_and_escapes_controls(bus_with_sessions, outbox, tmp_path):
    b = bus_with_sessions
    d1, d2 = tmp_path / "dir_a", tmp_path / "dir_b"
    d1.mkdir()
    d2.mkdir()
    f1 = d1 / "same.txt"
    f2 = d2 / "same.txt"
    f1.write_text("one", encoding="utf-8")
    f2.write_text("two", encoding="utf-8")

    # Multiple files with identical basenames must both show full resolved paths in the picker prompt.
    seen_prompts = []
    notified, alerted = [], []
    r_ok = macos.finder_send(
        [str(f1), str(f2)], bus=b, deliver=outbox,
        picker=lambda title, prompt, labels: (seen_prompts.append(prompt), next(l for l in labels if l.startswith("@w1")))[1],
        notifier=lambda t, m: notified.append((t, m)),
        alerter=lambda t, m: alerted.append((t, m)),
    )
    assert r_ok["ok"] is True
    assert macos._escape_display(macos._short_home(f1.resolve())) in seen_prompts[0]
    assert macos._escape_display(macos._short_home(f2.resolve())) in seen_prompts[0]
    assert len(notified) == 1 and "Sent" in notified[0][1]
    assert not alerted

    # Control chars, Unicode bidi RLO, Unicode line/paragraph separators, and backslashes must be escaped unambiguously.
    if sys.platform != "win32":
        tricky = d1 / "bad\nname\u202e\u2028\u2029\\ntxt.json"
        tricky.write_text("x", encoding="utf-8")
        prompt = macos._format_picker_prompt([tricky.resolve()])
        assert "\\n" in prompt and "\\u202e" in prompt and "\\u2028" in prompt and "\\u2029" in prompt
        assert "\\\\ntxt.json" in prompt
        assert "\u202e" not in prompt and "\u2028" not in prompt and "\u2029" not in prompt
        assert len(prompt.splitlines()) == 2  # header + 1 bullet line only


@posix_only
def test_finder_send_blocks_symlink_swap_outside_and_inside_send_dirs(bus_with_sessions, outbox, tmp_path):
    b = bus_with_sessions
    drop = tmp_path / "drop"
    drop.mkdir()
    in_drop = drop / "allowed_other.txt"
    in_drop.write_text("from drop", encoding="utf-8")
    (b.root / "config.json").write_text(json.dumps({"files": {"send_dirs": [str(drop)]}}), encoding="utf-8")

    d1 = tmp_path / "dir_a"
    d1.mkdir()
    other = tmp_path / "other"
    other.mkdir()
    outside_victim = other / "unapproved.txt"
    outside_victim.write_text("sensitive", encoding="utf-8")

    # Test swapping to (1) an outside file and (2) a file inside send_dirs.
    for idx, victim in enumerate((outside_victim, in_drop)):
        f = d1 / f"doc_{idx}.txt"
        f.write_text("original", encoding="utf-8")
        alerted = []

        def swap_during_pick(title, prompt, labels, target=f, dest=victim):
            target.unlink()
            target.symlink_to(dest)
            return next(l for l in labels if l.startswith("@w1"))

        r_swap = macos.finder_send(
            [str(f)], bus=b, deliver=outbox,
            picker=swap_during_pick,
            notifier=lambda *a: None,
            alerter=lambda t, m: alerted.append((t, m)),
        )
        assert r_swap["ok"] is False and "changed after confirmation" in r_swap["error"]
        assert len(alerted) == 1

    # Also test a swap happening right during staging (inside files.check_source), into send_dirs.
    late = d1 / "late.txt"
    late.write_text("before", encoding="utf-8")
    approved = [late.resolve()]
    orig_check = macos.files.check_source
    swapped = {"done": False}

    def swap_at_stage(*args, **kwargs):
        if not swapped["done"]:
            swapped["done"] = True
            late.unlink()
            late.symlink_to(in_drop)
        return orig_check(*args, **kwargs)

    macos.files.check_source = swap_at_stage
    try:
        with pytest.raises(BusError, match="changed after confirmation"):
            macos.send_confirmed(b, [str(late)], "@w1", deliver=outbox, approved_real=approved)
    finally:
        macos.files.check_source = orig_check

    # Same-path regular file replacement while picker is open must be rejected by (st_dev, st_ino).
    same_path = d1 / "replaced.txt"
    same_path.write_text("approved content", encoding="utf-8")
    alerted_rep = []

    def replace_same_path(title, prompt, labels):
        tmp = d1 / "replacement.tmp"
        tmp.write_text("unapproved replacement", encoding="utf-8")
        os.replace(tmp, same_path)
        return next(l for l in labels if l.startswith("@w1"))

    r_rep = macos.finder_send(
        [str(same_path)], bus=b, deliver=outbox,
        picker=replace_same_path,
        notifier=lambda *a: None,
        alerter=lambda t, m: alerted_rep.append((t, m)),
    )
    assert r_rep["ok"] is False and "replaced after confirmation" in r_rep["error"]
    assert len(alerted_rep) == 1

    # Local node takeover while picker is open must be rejected without committing files or messages.
    safe_doc = d1 / "safe.txt"
    safe_doc.write_text("safe", encoding="utf-8")
    before_files = len(macos.files.rows(b))
    before_inbox = len(b.inbox("@w1"))
    alerted_bind = []

    def hijack_node(title, prompt, labels):
        b.db.execute("UPDATE nodes SET native_id=? WHERE name='w1'", (T_HIJACK,))
        b.db.commit()
        return next(l for l in labels if l.startswith("@w1"))

    r_bind = macos.finder_send(
        [str(safe_doc)], bus=b, deliver=outbox,
        picker=hijack_node,
        notifier=lambda *a: None,
        alerter=lambda t, m: alerted_bind.append((t, m)),
    )
    assert r_bind["ok"] is False and "belongs to another session" in r_bind["error"]
    assert len(macos.files.rows(b)) == before_files
    assert len(b.inbox("@w1")) == before_inbox
    assert len(alerted_bind) == 1

    # In-place modification of the same inode while picker is open must be rejected.
    inplace = d1 / "inplace.txt"
    inplace.write_text("original bytes", encoding="utf-8")
    alerted_mod = []

    def modify_inplace(title, prompt, labels):
        with open(inplace, "wb") as fh:
            fh.write(b"different longer payload written in place")
        return next(l for l in labels if l.startswith("@w1"))

    r_mod = macos.finder_send(
        [str(inplace)], bus=b, deliver=outbox,
        picker=modify_inplace,
        notifier=lambda *a: None,
        alerter=lambda t, m: alerted_mod.append((t, m)),
    )
    assert r_mod["ok"] is False and "modified after confirmation" in r_mod["error"]
    assert len(alerted_mod) == 1

    # Equal-length in-place edit that restores original mtime must still be rejected via st_ctime_ns.
    same_len = d1 / "same_len.txt"
    same_len.write_bytes(b"AAAA1111")
    st_orig = os.lstat(same_len)
    alerted_ctime = []

    def rewrite_same_len_and_mtime(title, prompt, labels):
        with open(same_len, "wb") as fh:
            fh.write(b"BBBB2222")
        os.utime(same_len, ns=(st_orig.st_atime_ns, st_orig.st_mtime_ns))
        return next(l for l in labels if l.startswith("@w1"))

    r_ct = macos.finder_send(
        [str(same_len)], bus=b, deliver=outbox,
        picker=rewrite_same_len_and_mtime,
        notifier=lambda *a: None,
        alerter=lambda t, m: alerted_ctime.append((t, m)),
    )
    assert r_ct["ok"] is False and "modified after confirmation" in r_ct["error"]
    assert len(alerted_ctime) == 1

    # Symlink + '..' path traversal must follow the symlink before resolving '..' (not os.path.abspath).
    real_parent = tmp_path / "real_parent"
    real_sub = real_parent / "sub"
    real_sub.mkdir(parents=True)
    target_via_link = real_parent / "report.txt"
    target_via_link.write_text("from real_parent", encoding="utf-8")
    decoy_parent = tmp_path / "decoy_parent"
    decoy_parent.mkdir()
    (decoy_parent / "report.txt").write_text("wrong decoy", encoding="utf-8")
    link = decoy_parent / "link"
    link.symlink_to(real_sub)
    tricky_path = str(link) + "/../report.txt"
    checked = macos.precheck_paths(b, [tricky_path])
    assert checked == [target_via_link.resolve()]

    # Failed delivery followed by local node takeover must bounce on retry instead of delivering to replacement.
    b.db.execute("UPDATE nodes SET native_id=? WHERE name='w1'", (T1,))
    b.db.commit()
    # Codex name aliases (not thread UUIDs) must be rejected by expected_binding too.
    b.add_node("alias_codex", "codex", "some-alias-name", "worker", lead="boss", cwd=str(tmp_path))
    with pytest.raises(BusError, match="Codex name alias"):
        ops.send_message(b, "user:finder", "@alias_codex", "nope", deliver=outbox,
                         expected_binding=("codex", "some-alias-name"))

    retry_doc = d1 / "retry.txt"
    retry_doc.write_text("for original w1 only", encoding="utf-8")
    delivered_to = []

    def fail_once(*_a):
        raise RuntimeError("transient socket error")

    r_q = macos.finder_send(
        [str(retry_doc)], bus=b, deliver=fail_once,
        picker=lambda t, p, labels: next(l for l in labels if l.startswith("@w1")),
        notifier=lambda *a: None, alerter=lambda *a: None,
    )
    assert r_q["queued"] is True
    msg_id = r_q["result"]["id"]
    b.db.execute("UPDATE nodes SET native_id=? WHERE name='w1'", (T_NEW1,))
    b.db.commit()
    # Replacement session must NOT see the message in its inbox, unread_count, direct ack, hook claim, retry, or file_get.
    fid_q = r_q["result"]["files"][0]["id"]
    assert all(m["id"] != msg_id for m in b.inbox("@w1"))
    assert b.unread_count("@w1") == 0
    with pytest.raises(BusError, match="previous session"):
        ops.ack(b, "@w1", msg_id)
    assert ops.deliver_hook(b, ["@w1"]) == []
    assert b.message(msg_id)["state"] == "bounced"
    with pytest.raises(BusError, match="not available to this session") as exc_q:
        ops.get_file(b, "@w1", fid_q)
    assert "retry.txt" not in str(exc_q.value) and "@w1" not in str(exc_q.value)

    # Even before any takeover, another live session (@boss) must NOT fetch a bound file or learn its filename/state
    # (for both ready and expired bound records).
    b.db.execute("UPDATE nodes SET native_id=? WHERE name='w1'", (T1,))
    b.db.commit()
    r_bound = macos.finder_send(
        [str(retry_doc)], bus=b, deliver=outbox,
        picker=lambda t, p, labels: next(l for l in labels if l.startswith("@w1")),
        notifier=lambda *a: None, alerter=lambda *a: None,
    )
    fid_bound = r_bound["result"]["files"][0]["id"]
    with pytest.raises(BusError, match="not available to this session") as exc_ready:
        ops.get_file(b, "@boss", fid_bound)
    assert "retry.txt" not in str(exc_ready.value) and "@w1" not in str(exc_ready.value)
    # Expired bound file must also hide its filename and state from unauthorized callers.
    assert b.db.execute("UPDATE bound_files SET state='expired' WHERE id=?", (fid_bound,)).rowcount == 1
    b.db.commit()
    with pytest.raises(BusError, match="not available to this session") as exc_exp:
        ops.get_file(b, "@boss", fid_bound)
    assert "retry.txt" not in str(exc_exp.value) and "expired" not in str(exc_exp.value)
    assert b.db.execute("UPDATE bound_files SET state='bound_ready' WHERE id=?", (fid_bound,)).rowcount == 1
    b.db.commit()
    assert Path(ops.get_file(b, "@w1", fid_bound)["path"]).is_file()

    # MCP file_get, bus_inbox, and bus_ack all require independently verified MCP host + session identity
    # (tested through Server.handle(), not by setting codex_thread directly).
    from agent_bus import mcp_server
    from agent_bus.mcp_server import Server
    msg_bound = r_bound["result"]["id"]

    def mcp_call(srv, tool_name, arguments, thread_id=None):
        params = {"name": tool_name, "arguments": arguments}
        if thread_id is not None:
            params["_meta"] = {"threadId": thread_id}
        return srv.handle({"method": "tools/call", "params": params})

    fake_trusted_codex = tmp_path / "trusted_bin" / "codex"
    fake_trusted_codex.parent.mkdir()
    fake_trusted_codex.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_trusted_codex.chmod(fake_trusted_codex.stat().st_mode | stat.S_IXUSR)
    spoof_codex = tmp_path / "evil_bin" / "codex"
    spoof_codex.parent.mkdir()
    spoof_codex.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    spoof_codex.chmod(spoof_codex.stat().st_mode | stat.S_IXUSR)
    trusted_set = {os.path.realpath(fake_trusted_codex)}

    # Caller-controlled HOME / AGY_PROFILE_REAL_HOME must NOT poison trusted Codex executable paths.
    evil_home = tmp_path / "attacker_home"
    evil_codex = evil_home / ".local/bin/codex"
    evil_codex.parent.mkdir(parents=True)
    evil_codex.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    evil_codex.chmod(evil_codex.stat().st_mode | stat.S_IXUSR)
    orig_home = os.environ.get("HOME")
    orig_real_home = os.environ.get("AGY_PROFILE_REAL_HOME")
    os.environ["HOME"] = str(evil_home)
    os.environ["AGY_PROFILE_REAL_HOME"] = str(evil_home)
    try:
        assert os.path.realpath(evil_codex) not in mcp_server._trusted_exe_realpaths(("codex",))
    finally:
        if orig_home is None:
            os.environ.pop("HOME", None)
        else:
            os.environ["HOME"] = orig_home
        if orig_real_home is None:
            os.environ.pop("AGY_PROFILE_REAL_HOME", None)
        else:
            os.environ["AGY_PROFILE_REAL_HOME"] = orig_real_home

    # npm @openai/codex installation layouts: JS launcher bin/codex.js -> native vendor binary in
    # pkg/vendor/, sibling @openai/codex-*/, or nested pkg/node_modules/@openai/codex-*/.
    npm_bin = tmp_path / "npm_prefix/bin"
    npm_pkg = tmp_path / "npm_prefix/lib/node_modules/@openai/codex"
    npm_js = npm_pkg / "bin/codex.js"
    npm_vendor = npm_pkg / "vendor/aarch64-apple-darwin/codex/codex"
    npm_sib = tmp_path / "npm_prefix/lib/node_modules/@openai/codex-darwin-arm64/vendor/aarch64-apple-darwin/codex/codex"
    npm_nested = npm_pkg / "node_modules/@openai/codex-darwin-arm64/vendor/aarch64-apple-darwin/codex/codex"
    for p in (npm_js, npm_vendor, npm_sib, npm_nested):
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        p.chmod(p.stat().st_mode | stat.S_IXUSR)
    npm_bin.mkdir(parents=True, exist_ok=True)
    (npm_bin / "codex").symlink_to(npm_js)
    npm_trusted = mcp_server._trusted_exe_realpaths(("codex",), bin_dirs=[npm_bin])
    assert os.path.realpath(npm_vendor) in npm_trusted
    assert os.path.realpath(npm_sib) in npm_trusted
    assert os.path.realpath(npm_nested) in npm_trusted
    for cand_bin in (npm_vendor, npm_sib, npm_nested):
        assert mcp_server._codex_mcp_host_verified(
            ppid=1001,
            env={},
            pid_exe=lambda pid, bpath=cand_bin: str(bpath) if pid == 1001 else None,
            trusted_codex=npm_trusted,
            trusted_uv=set(),
            stdin_from=lambda pid: pid == 1001,
        ) is True

    # uv-launched Codex server: trusted uv parent MUST have a trusted codex grandparent via OS pid_ppid
    # (mismatched ancestry pointing to a shell is rejected even if a codex binary exists).
    fake_uv = tmp_path / "trusted_bin/uv"
    fake_uv.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_uv.chmod(fake_uv.stat().st_mode | stat.S_IXUSR)
    uv_set = {os.path.realpath(fake_uv)}
    assert mcp_server._codex_mcp_host_verified(
        ppid=2001, env={},
        pid_exe=lambda pid: {2001: str(fake_uv), 2002: "/bin/zsh"}.get(pid),
        pid_ppid=lambda pid: 2002 if pid == 2001 else None,
        trusted_codex=trusted_set, trusted_uv=uv_set,
    ) is False
    assert mcp_server._codex_mcp_host_verified(
        ppid=2001, env={},
        pid_exe=lambda pid: {2001: str(fake_uv), 2002: str(fake_trusted_codex)}.get(pid),
        pid_ppid=lambda pid: 2002 if pid == 2001 else None,
        trusted_codex=trusted_set, trusted_uv=uv_set, stdin_from=lambda pid: pid == 2002,
    ) is True

    # Claude host verification: an untrusted host (e.g. spawned via shell with forged CLAUDE_CONFIG_DIR)
    # must NOT be trusted to read bound files/messages even when a matching registry JSON exists.
    fake_claude = tmp_path / "trusted_bin/claude"
    fake_claude.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_claude.chmod(fake_claude.stat().st_mode | stat.S_IXUSR)
    claude_sessions = tmp_path / "claude_sessions"
    claude_sessions.mkdir()
    c_start = "Mon Dec 24 10:00:00 2026"
    (claude_sessions / "3001.json").write_text(
        json.dumps({"pid": 3001, "sessionId": "s1", "procStart": c_start}), encoding="utf-8")
    real_pid_alive, real_proc_start = mcp_server.oslayer.pid_alive, mcp_server.oslayer.proc_start
    mcp_server.oslayer.pid_alive = lambda pid: pid in (3001, 3002)
    mcp_server.oslayer.proc_start = lambda pid: c_start if pid in (3001, 3002) else None
    try:
        assert mcp_server._verified_claude_session_id(
            ppid=3001, pid_exe=lambda pid: "/bin/zsh", trusted_claude={os.path.realpath(fake_claude)},
            trusted_uv=set(), sessions_dir=claude_sessions,
        ) is None
        assert mcp_server._verified_claude_session_id(
            ppid=3001, pid_exe=lambda pid: str(fake_claude) if pid == 3001 else None,
            trusted_claude={os.path.realpath(fake_claude)}, trusted_uv=set(), sessions_dir=claude_sessions,
            stdin_from=lambda pid: pid == 3001,
        ) == "claude:s1"
        # A shell command of Claude that became the MCP server writes its own stdin.
        assert mcp_server._verified_claude_session_id(
            ppid=3001, pid_exe=lambda pid: str(fake_claude) if pid == 3001 else None,
            trusted_claude={os.path.realpath(fake_claude)}, trusted_uv=set(), sessions_dir=claude_sessions,
            stdin_from=lambda pid: False,
        ) is None
        # Nondefault CLAUDE_CONFIG_DIR is NEVER trusted for bound session verification (a forged
        # profile could name a real socket with a fabricated sessionId); only passwd-home default counts.
        alt_claude_cfg = tmp_path / "claude_alt_profile"
        (alt_claude_cfg / "sessions").mkdir(parents=True)
        (alt_claude_cfg / "sessions/3002.json").write_text(
            json.dumps({"pid": 3002, "sessionId": "s-forged", "procStart": c_start}),
            encoding="utf-8",
        )
        orig_cfg_env = os.environ.get("CLAUDE_CONFIG_DIR")
        os.environ["CLAUDE_CONFIG_DIR"] = str(alt_claude_cfg)
        try:
            assert mcp_server._verified_claude_session_id(
                ppid=3002, pid_exe=lambda pid: str(fake_claude) if pid == 3002 else None,
                trusted_claude={os.path.realpath(fake_claude)}, trusted_uv=set(), stdin_from=lambda pid: True,
            ) is None
        finally:
            if orig_cfg_env is None:
                os.environ.pop("CLAUDE_CONFIG_DIR", None)
            else:
                os.environ["CLAUDE_CONFIG_DIR"] = orig_cfg_env

        # End-to-end Claude MCP server with unverified host cannot read a bound message/file.
        orig_ver_claude = mcp_server._verified_claude_host
        mcp_server._verified_claude_host = lambda *a, **k: None
        try:
            srv_claude_untrusted = Server(bus=b, agent="claude", deliver=outbox)
            srv_claude_untrusted.claude_pid = 3001
            assert mcp_call(srv_claude_untrusted, "file_get", {"id": fid_bound})["isError"] is True
        finally:
            mcp_server._verified_claude_host = orig_ver_claude

        # Claude startup host cache survives executable upgrade while re-reading live sessionId on each call
        # (so /clear or /resume in the same PID cannot inherit the previous session's authorization).
        orig_pid_alive = mcp_server.oslayer.pid_alive
        orig_proc_start = mcp_server.oslayer.proc_start
        mcp_server._verified_claude_host = lambda *a, **k: (
            3001, "Mon Dec 24 10:00:00 2026", claude_sessions, "claude:s1"
        )
        mcp_server.oslayer.pid_alive = lambda pid: pid == 3001
        mcp_server.oslayer.proc_start = lambda pid: "Mon Dec 24 10:00:00 2026" if pid == 3001 else None
        try:
            srv_claude_up = Server(bus=b, agent="claude", deliver=outbox)
            # Simulate Claude auto-updating its install symlink so fresh re-verification returns None.
            mcp_server._verified_claude_host = lambda *a, **k: None
            assert srv_claude_up.verified_native() == "claude:s1"
            # If the same Claude PID switches sessions (/clear or /resume), verified_native() must switch at once.
            (claude_sessions / "3001.json").write_text(
                json.dumps({"pid": 3001, "sessionId": "s2", "procStart": c_start}), encoding="utf-8")
            assert srv_claude_up.verified_native() == "claude:s2"
            # If the PID is later reused with a different proc_start, cached host verification is dropped.
            mcp_server.oslayer.proc_start = lambda pid: "Tue Dec 25 11:00:00 2026"
            assert srv_claude_up.verified_native() is None
        finally:
            mcp_server._verified_claude_host = orig_ver_claude
            mcp_server.oslayer.pid_alive = orig_pid_alive
            mcp_server.oslayer.proc_start = orig_proc_start
    finally:
        mcp_server.oslayer.pid_alive, mcp_server.oslayer.proc_start = real_pid_alive, real_proc_start

    # agy independent verification: relies on kernel-held presence/<uuid>.lock in trusted agy dirs,
    # NEVER on .env token files written by agy_capture().
    fake_agy = tmp_path / "trusted_bin/agy"
    fake_agy.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_agy.chmod(fake_agy.stat().st_mode | stat.S_IXUSR)
    agy_cli_dir = tmp_path / "trusted_agy_cli"
    (agy_cli_dir / "presence").mkdir(parents=True)
    agy_conv_ok = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
    agy_lock = agy_cli_dir / "presence" / f"{agy_conv_ok}.lock"
    agy_lock.write_text("", encoding="utf-8")
    untrusted_lock = tmp_path / "evil_presence" / f"{agy_conv_ok}.lock"
    untrusted_lock.parent.mkdir()
    untrusted_lock.write_text("", encoding="utf-8")
    # Forged .env token file without a kernel-held presence lock must return None.
    (b.root / "agy").mkdir(exist_ok=True)
    (b.root / "agy" / f"{agy_conv_ok}.env").write_text("PID=4001\n", encoding="utf-8")
    assert mcp_server._verified_agy_session_id(
        ppid=4001, pid_exe=lambda pid: str(fake_agy) if pid == 4001 else None,
        pid_open_files=lambda pid: [str(untrusted_lock)],  # outside trusted_agy_dirs -> rejected
        trusted_agy={os.path.realpath(fake_agy)}, trusted_uv=set(), trusted_agy_dirs=[agy_cli_dir],
        lock_owner_fn=lambda pid, p: True, stdin_from=lambda pid: True,
    ) is None
    # Open descriptor WITHOUT kernel lock ownership must be rejected.
    assert mcp_server._verified_agy_session_id(
        ppid=4001, pid_exe=lambda pid: str(fake_agy) if pid == 4001 else None,
        pid_open_files=lambda pid: [str(agy_lock)],
        trusted_agy={os.path.realpath(fake_agy)}, trusted_uv=set(), trusted_agy_dirs=[agy_cli_dir],
        lock_owner_fn=lambda pid, p: False, stdin_from=lambda pid: True,
    ) is None
    assert mcp_server._verified_agy_session_id(
        ppid=4001, pid_exe=lambda pid: str(fake_agy) if pid == 4001 else None,
        pid_open_files=lambda pid: [str(agy_lock)],  # kernel-owned lock in trusted dir -> verified
        trusted_agy={os.path.realpath(fake_agy)}, trusted_uv=set(), trusted_agy_dirs=[agy_cli_dir],
        lock_owner_fn=lambda pid, p: pid == 4001 and p == Path(os.path.realpath(agy_lock)),
        stdin_from=lambda pid: pid == 4001,
    ) == f"agy:{agy_conv_ok}"
    assert mcp_server._verified_agy_session_id(  # a shell command of agy that became the MCP server
        ppid=4001, pid_exe=lambda pid: str(fake_agy) if pid == 4001 else None,
        pid_open_files=lambda pid: [str(agy_lock)],
        trusted_agy={os.path.realpath(fake_agy)}, trusted_uv=set(), trusted_agy_dirs=[agy_cli_dir],
        lock_owner_fn=lambda pid, p: True, stdin_from=lambda pid: False,
    ) is None
    # Shared agy process holding 2 presence locks must fail closed EVEN IF lock verification fails on one
    # of them (e.g. another process opened one lock file on macOS).
    agy_conv_2 = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
    agy_lock_2 = agy_cli_dir / "presence" / f"{agy_conv_2}.lock"
    agy_lock_2.write_text("", encoding="utf-8")
    assert mcp_server._verified_agy_session_id(
        ppid=4001, pid_exe=lambda pid: str(fake_agy) if pid == 4001 else None,
        pid_open_files=lambda pid: [str(agy_lock), str(agy_lock_2)],
        trusted_agy={os.path.realpath(fake_agy)}, trusted_uv=set(), trusted_agy_dirs=[agy_cli_dir],
        lock_owner_fn=lambda pid, p: p == Path(os.path.realpath(agy_lock)),  # second lock fails check -> STILL None!
        stdin_from=lambda pid: True,
    ) is None
    # Live kernel flock check on macOS: unlocked fd fails _darwin_fd_has_flock AND _pid_owns_lock;
    # flock'd fd passes only for the sole lock holder.
    if sys.platform == "darwin" and mcp_server.fcntl is not None:
        live_lock = tmp_path / "live_flock.lock"
        live_lock.write_text("", encoding="utf-8")
        assert mcp_server._pid_owns_lock(os.getpid(), live_lock) is False
        lfd = os.open(live_lock, os.O_RDWR)
        try:
            # Open descriptor without flock must fail atomic FHASLOCK check.
            assert mcp_server._darwin_fd_has_flock(os.getpid(), live_lock) is False
            assert mcp_server._pid_owns_lock(os.getpid(), live_lock) is False
            mcp_server.fcntl.flock(lfd, mcp_server.fcntl.LOCK_EX | mcp_server.fcntl.LOCK_NB)
            assert mcp_server._darwin_fd_has_flock(os.getpid(), live_lock) is True
            assert mcp_server._pid_owns_lock(os.getpid(), live_lock) is True
            assert mcp_server._pid_owns_lock(os.getpid() + 1, live_lock) is False
        finally:
            os.close(lfd)

    # A rogue `agent-bus-mcp --agent codex` started from an agent shell OR from an unrelated executable
    # that happens to share the basename "codex" must NOT be trusted even with a matching _meta.threadId.
    orig_host_check = mcp_server._codex_mcp_host_verified
    mcp_server._codex_mcp_host_verified = lambda *a, **k: orig_host_check(
        ppid=999,
        env={},
        pid_exe=lambda pid: str(spoof_codex) if pid == 999 else None,
        trusted_codex=trusted_set,
        trusted_uv=set(),
    )
    try:
        srv_rogue = Server(bus=b, agent="codex", deliver=outbox)
        assert srv_rogue.codex_host_verified is False
        rogue_file = mcp_call(srv_rogue, "file_get", {"me": "@w1", "id": fid_bound}, thread_id=T1)
        assert rogue_file["isError"] is True and "retry.txt" not in rogue_file["content"][0]["text"]
        rogue_inbox = json.loads(mcp_call(srv_rogue, "bus_inbox", {"me": "@w1", "ack": True}, thread_id=T1)["content"][0]["text"])
        assert all(m["id"] != msg_bound for m in rogue_inbox)
        assert mcp_call(srv_rogue, "bus_ack", {"me": "@w1", "message_id": msg_bound}, thread_id=T1)["isError"] is True

        # A real Codex MCP server (direct parent PID's kernel exe matches a trusted codex install,
        # no agent-shell env) trusts _meta.threadId: missing/mismatched rejected, matching succeeds.
        mcp_server._codex_mcp_host_verified = lambda *a, **k: orig_host_check(
            ppid=1000,
            env={},
            pid_exe=lambda pid: str(fake_trusted_codex) if pid == 1000 else None,
            trusted_codex=trusted_set,
            stdin_from=lambda pid: True,
            trusted_uv=set(),
        )
        srv_real = Server(bus=b, agent="codex", deliver=outbox)
        assert srv_real.codex_host_verified is True
        assert mcp_call(srv_real, "file_get", {"me": "@w1", "id": fid_bound}, thread_id=None)["isError"] is True
        assert mcp_call(srv_real, "file_get", {"me": "@w1", "id": fid_bound}, thread_id=T_OTHER)["isError"] is True
        wrong_inbox = json.loads(mcp_call(srv_real, "bus_inbox", {"me": "@w1", "ack": True}, thread_id=T_OTHER)["content"][0]["text"])
        assert all(m["id"] != msg_bound for m in wrong_inbox)
        assert mcp_call(srv_real, "bus_ack", {"me": "@w1", "message_id": msg_bound}, thread_id=T_OTHER)["isError"] is True

        ok_file = mcp_call(srv_real, "file_get", {"me": "@w1", "id": fid_bound}, thread_id=T1)
        assert ok_file["isError"] is False and Path(json.loads(ok_file["content"][0]["text"])["path"]).is_file()
        ok_inbox = json.loads(mcp_call(srv_real, "bus_inbox", {"me": "@w1"}, thread_id=T1)["content"][0]["text"])
        assert any(m["id"] == msg_bound for m in ok_inbox)
        ok_ack = mcp_call(srv_real, "bus_ack", {"me": "@w1", "message_id": msg_bound}, thread_id=T1)
        assert ok_ack["isError"] is False and json.loads(ok_ack["content"][0]["text"])["state"] == "acked"
    finally:
        mcp_server._codex_mcp_host_verified = orig_host_check

    # CLI cannot bypass session bindings even when in_agent_shell() returns False (shell detection is NOT an auth check).
    r_bound2 = macos.finder_send(
        [str(retry_doc)], bus=b, deliver=outbox,
        picker=lambda t, p, labels: next(l for l in labels if l.startswith("@w1")),
        notifier=lambda *a: None, alerter=lambda *a: None,
    )
    msg_bound2 = r_bound2["result"]["id"]
    fid_bound2 = r_bound2["result"]["files"][0]["id"]
    orig_in_agent_cli = cli.in_agent_shell
    cli.in_agent_shell = lambda: False  # simulate false negative in shell detector
    try:
        assert cli.run(["--as", "@w1", "file", "get", fid_bound2], bus=b) == 1
        assert cli.run(["--as", "user:finder", "file", "get", fid_bound2], bus=b) == 1
        assert cli.run(["--as", "@w1", "ack", msg_bound2], bus=b) == 1
        out_inbox = []
        out_files = []
        orig_out = cli.out
        cli.out = lambda obj: out_inbox.append(obj)
        try:
            assert cli.run(["--as", "@w1", "inbox"], bus=b) == 0
            cli.out = lambda obj: out_files.append(obj)
            assert cli.run(["file", "ls"], bus=b) == 0
        finally:
            cli.out = orig_out
        assert all(m["id"] != msg_bound2 for m in out_inbox[0])
        assert all(f["id"] != fid_bound2 for f in out_files[0])
        # Redacted bound row still appears in `bus file ls` so humans can verify status without leaking id/name.
        redacted = [f for f in out_files[0] if f["id"] == "<bound>"]
        assert redacted and all(f["name"] == "<redacted>" and f["sha256"] == "" for f in redacted)
        assert any(f["recipient"] == "@w1" and f["sender"] == "user:finder" for f in redacted)
    finally:
        cli.in_agent_shell = orig_in_agent_cli

    # Bus.status() normalizes and aggregates bound + unbound message states without exposing 'bound_*' keys.
    m_plain = ops.send_message(b, "@boss", "@w1", "ordinary message", deliver=outbox)
    st_summary = b.status()["messages"]
    assert not any(k.startswith("bound_") for k in st_summary)
    assert st_summary["delivered"]["count"] >= 2
    assert m_plain["state"] == "delivered"

    # Hook conversation verification (using independent kernel lock verifier, NOT agy.identity):
    from agent_bus import delivery, hooks
    conv1 = "11111111-1111-1111-1111-111111111111"
    conv2 = "22222222-2222-2222-2222-222222222222"
    conv_evil = "33333333-3333-3333-3333-333333333333"
    b.add_node("agy1", "agy", conv1, "worker", lead="boss", cwd=str(tmp_path))
    m_old_agy = delivery.queue_message(b, "user:finder", "@agy1", "for conv1 only", expected_native=f"agy:{conv1}")
    orig_agy_ver = mcp_server._verified_agy_session_id
    try:
        # Forged hook call (unverified shell -> _verified_agy_session_id is None) must not claim bound message.
        mcp_server._verified_agy_session_id = lambda *a, **k: None
        res_forged_none, _ = hooks.agy_pre(b, {"conversationId": conv1, "invocationNum": 1})
        assert res_forged_none == {}
        assert b.message(m_old_agy["id"])["state"] == "queued"

        # Shared agy process: when verifier resolves a different running sibling conversation,
        # ordinary unbound messages STILL deliver to conv1, while bound messages stay protected.
        m_unbound_agy = delivery.queue_message(b, "@boss", "@agy1", "ordinary unbound hello")
        mcp_server._verified_agy_session_id = lambda *a, **k: f"agy:{conv_evil}"
        res_shared, _ = hooks.agy_pre(b, {"conversationId": conv1, "invocationNum": 1})
        injected_shared = res_shared["injectSteps"][0]["systemMessage"]["systemMessage"]
        assert "ordinary unbound hello" in injected_shared
        assert "for conv1 only" not in injected_shared
        assert b.message(m_unbound_agy["id"])["state"] == "delivered"
        assert b.message(m_old_agy["id"])["state"] == "queued"

        # Ownership changes to conv2 between agy_pre_plan() and agy_pre().
        plan_old = hooks.agy_pre_plan({"conversationId": conv1, "invocationNum": 1}, b)
        assert plan_old is not None and plan_old[1] == "agy1" and plan_old[2] is True
        b.db.execute("UPDATE nodes SET native_id=? WHERE name='agy1'", (conv2,))
        b.db.commit()
        m_new_agy = delivery.queue_message(b, "user:finder", "@agy1", "for conv2 only", expected_native=f"agy:{conv2}")
        mcp_server._verified_agy_session_id = lambda *a, **k: f"agy:{conv1}"
        res_old_hook, _ = hooks.agy_pre(b, {"conversationId": conv1, "invocationNum": 1}, plan=plan_old)
        assert res_old_hook == {}  # conv1 receives nothing
        assert b.message(m_old_agy["id"])["state"] == "bounced"  # orphaned message for old owner bounced
        assert b.message(m_new_agy["id"])["state"] == "queued"   # new owner's message preserved

        # Verified conv2 sees the pointer notice without consuming the bound message if stdout were discarded;
        # once conv2 acks via verified inbox, state transitions to acked and hooks stop reminding.
        mcp_server._verified_agy_session_id = lambda *a, **k: f"agy:{conv2}"
        res_new_hook, _ = hooks.agy_pre(b, {"conversationId": conv2, "invocationNum": 1})
        # Only the notice: a shell command of agy can run the hook too. The MCP server shows the text.
        injected_new = res_new_hook["injectSteps"][0]["systemMessage"]["systemMessage"]
        assert m_new_agy["id"] in injected_new and "for conv2 only" not in injected_new
        assert b.message(m_new_agy["id"])["state"] == "queued"
        res_repeat_hook, _ = hooks.agy_pre(b, {"conversationId": conv2, "invocationNum": 2})
        assert m_new_agy["id"] in res_repeat_hook["injectSteps"][0]["systemMessage"]["systemMessage"]
        assert [m["body"] for m in ops.inbox(b, "@agy1", ack=True, verified_native=f"agy:{conv2}", require_verified=True)
                if m["id"] == m_new_agy["id"]] == [m_new_agy["body"]]
        assert b.message(m_new_agy["id"])["state"] == "acked"
        assert hooks.agy_pre(b, {"conversationId": conv2, "invocationNum": 3})[0] == {}
    finally:
        mcp_server._verified_agy_session_id = orig_agy_ver

    # Takeover between commit and first delivery attempt: attempt() bounces and finder_send must NOT report queued.
    orig_attempt = ops.attempt
    alerted_bounce = []

    def takeover_before_attempt(bus_arg, m_arg, deliver_arg=None):
        bus_arg.db.execute("UPDATE nodes SET native_id=? WHERE name='w1'", (T_POST,))
        bus_arg.db.commit()
        return orig_attempt(bus_arg, m_arg, deliver_arg)

    ops.attempt = takeover_before_attempt
    try:
        r_bounced = macos.finder_send(
            [str(retry_doc)], bus=b, deliver=outbox,
            picker=lambda t, p, labels: next(l for l in labels if l.startswith("@w1")),
            notifier=lambda *a: None, alerter=lambda t, m: alerted_bounce.append((t, m)),
        )
    finally:
        ops.attempt = orig_attempt
    assert r_bounced["ok"] is False and r_bounced["state"] == "bounced" and "queued" not in r_bounced
    assert len(alerted_bounce) == 1

    # Concurrent rename_node() after message read must not cause attempt() to bounce the bound message.
    b.db.execute("UPDATE nodes SET native_id=? WHERE name='w1'", (T1,))
    b.db.commit()
    from agent_bus import adapters, delivery
    m_ren = delivery.queue_message(b, "user:finder", "@w1", "survives rename", expected_native=f"codex:{T1}")
    ops.rename(b, "@w1", "w1", "w1-ren", deliver=lambda *a: None)
    ren_delivered = []
    res_ren = delivery.attempt(b, m_ren, deliver=lambda r, body, s: ren_delivered.append((r, body)))
    assert res_ren["state"] == "delivered" and ren_delivered and ren_delivered[0][0] == "@w1-ren"
    ops.rename(b, "@w1-ren", "w1-ren", "w1", deliver=lambda *a: None)

    # Also test: failed delivery -> takeover -> direct redeliver() bounces without calling deliver().
    b.db.execute("UPDATE nodes SET native_id=? WHERE name='w1'", (T1,))
    b.db.commit()
    r_q2 = macos.finder_send(
        [str(retry_doc)], bus=b, deliver=fail_once,
        picker=lambda t, p, labels: next(l for l in labels if l.startswith("@w1")),
        notifier=lambda *a: None, alerter=lambda *a: None,
    )
    msg_id2 = r_q2["result"]["id"]
    b.db.execute("UPDATE nodes SET native_id=? WHERE name='w1'", (T_NEW2,))
    b.db.commit()
    from agent_bus import adapters, delivery
    retried = delivery.redeliver(b, b.message(msg_id2), deliver=lambda r, body, s: delivered_to.append((r, body)))
    assert retried["state"] == "bounced" and not delivered_to

    # Successful delivery followed by takeover: unread_count must exclude the hidden delivered message.
    b.db.execute("UPDATE nodes SET native_id=? WHERE name='w1'", (T1,))
    b.db.commit()
    r_ok2 = macos.finder_send(
        [str(retry_doc)], bus=b, deliver=outbox,
        picker=lambda t, p, labels: next(l for l in labels if l.startswith("@w1")),
        notifier=lambda *a: None, alerter=lambda *a: None,
    )
    assert r_ok2["ok"] is True and b.unread_count("@w1") >= 1
    b.db.execute("UPDATE nodes SET native_id=? WHERE name='w1'", (T_NEW3,))
    b.db.commit()
    assert b.unread_count("@w1") == 1  # only the ordinary unbound m_plain remains visible, bound messages hidden

    # Concurrent takeover between attempt() check and deliver_raw() dispatch: must still send to original native_id.
    b.db.execute("UPDATE nodes SET native_id=? WHERE name='w1'", (T1,))
    b.db.commit()
    sent_natives = []
    codex_adapter = adapters.get("codex")
    orig_send_native = codex_adapter.send_native
    orig_deliver_raw = delivery.deliver_raw

    def hijack_before_raw(bus_arg, recipient, text, sender, **kw):
        bus_arg.db.execute("UPDATE nodes SET native_id=? WHERE name='w1'", (T_CONC,))
        bus_arg.db.commit()
        return orig_deliver_raw(bus_arg, recipient, text, sender, **kw)

    delivery.deliver_raw = hijack_before_raw
    codex_adapter.send_native = lambda bus_arg, nid, text, sender: (sent_natives.append(nid), "ok")[1]
    try:
        m_conc = delivery.queue_message(b, "user:finder", "@w1", "bound body", expected_native=f"codex:{T1}")
        delivery.attempt(b, m_conc)
    finally:
        delivery.deliver_raw = orig_deliver_raw
        codex_adapter.send_native = orig_send_native
    assert sent_natives == [T1]
    # Mixed-version upgrade safety: bound messages use 'bound_*' states, and bound files live in the
    # separate `bound_files` table so legacy pre-upgrade clients querying `files` see ZERO bound rows
    # (no IDs, no filenames, no hashes) and cannot fetch, list, or redeliver bound records.
    raw_msg_state = b.db.execute("SELECT state FROM messages WHERE id=?", (msg_bound2,)).fetchone()[0]
    assert b.db.execute("SELECT * FROM files WHERE id=?", (fid_bound2,)).fetchone() is None
    raw_file_state = b.db.execute("SELECT state FROM bound_files WHERE id=?", (fid_bound2,)).fetchone()[0]
    assert raw_msg_state == "bound_delivered"
    assert raw_file_state == "bound_ready"
    legacy_inbox = b.db.execute(
        "SELECT id FROM messages WHERE recipient='@w1' AND state IN ('queued','passive','delivered')"
    ).fetchall()
    assert all(r[0] != msg_bound2 for r in legacy_inbox)
    assert raw_file_state not in ("ready", "fetched")

    # Even after @w1 was concurrently hijacked, the verified original session (codex:T1) can still read and ack
    # its delivered pointer message via MCP, while the hijacker cannot.
    mcp_server._codex_mcp_host_verified = lambda *a, **k: orig_host_check(
        ppid=1000,
        env={},
        pid_exe=lambda pid: str(fake_trusted_codex) if pid == 1000 else None,
        trusted_codex=trusted_set,
        stdin_from=lambda pid: True,
        trusted_uv=set(),
    )
    try:
        srv_post = Server(bus=b, agent="codex", deliver=outbox)
        hijack_inbox = json.loads(mcp_call(srv_post, "bus_inbox", {"me": "@w1"}, thread_id=T_CONC)["content"][0]["text"])
        assert all(m["id"] != m_conc["id"] for m in hijack_inbox)
        assert mcp_call(srv_post, "bus_ack", {"me": "@w1", "message_id": m_conc["id"]}, thread_id=T_CONC)["isError"] is True
        orig_inbox = json.loads(mcp_call(srv_post, "bus_inbox", {"me": "@w1"}, thread_id=T1)["content"][0]["text"])
        assert any(m["id"] == m_conc["id"] for m in orig_inbox)
        orig_ack = mcp_call(srv_post, "bus_ack", {"me": "@w1", "message_id": m_conc["id"]}, thread_id=T1)
        assert orig_ack["isError"] is False and json.loads(orig_ack["content"][0]["text"])["state"] == "acked"
    finally:
        mcp_server._codex_mcp_host_verified = orig_host_check


def test_finder_send_revalidates_remote_recipient(bus_with_sessions, outbox, tmp_path):
    b = bus_with_sessions
    b.settings.cross_device = True
    b.settings.device_id = "macbook"
    b.meta_set("device_caps:gpubox", json.dumps(["files"]))
    b.meta_set("relay_file_max", str(10 * 1024 * 1024))
    now = b.now()
    b.db.execute(
        "INSERT INTO remote_sessions (device, address, kind, role, lead, cwd, state, updated_at, expires_at)"
        " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        ("gpubox", "@phd-lead", "agy", "orchestrator", None, "/data/model_proj", "idle", now, now + 600),
    )
    b.db.commit()

    doc = tmp_path / "ballot.json"
    doc.write_text("{}", encoding="utf-8")

    # Case 1: remote session expires while picker is open.
    def expire_remote(title, prompt, labels):
        b.db.execute("UPDATE remote_sessions SET expires_at=? WHERE device='gpubox'", (now - 1,))
        b.db.commit()
        return next(l for l in labels if l.startswith("gpubox/@phd-lead"))

    r_exp = macos.finder_send(
        [str(doc)], bus=b, deliver=outbox,
        picker=expire_remote, notifier=lambda *a: None, alerter=lambda *a: None,
    )
    assert r_exp["ok"] is False and "expired or is no longer present" in r_exp["error"]

    # Case 2: remote session metadata (cwd or worker lead) changes while picker is open.
    b.db.execute("UPDATE remote_sessions SET expires_at=? WHERE device='gpubox'", (now + 600,))
    b.db.commit()

    def mutate_remote(title, prompt, labels):
        b.db.execute("UPDATE remote_sessions SET cwd='/data/other_project' WHERE device='gpubox'")
        b.db.commit()
        return next(l for l in labels if l.startswith("gpubox/@phd-lead"))

    r_mut = macos.finder_send(
        [str(doc)], bus=b, deliver=outbox,
        picker=mutate_remote, notifier=lambda *a: None, alerter=lambda *a: None,
    )
    assert r_mut["ok"] is False and "changed after confirmation" in r_mut["error"]
    assert macos.files.rows(b) == []

    # Case 3: remote worker's lead changes while picker is open.
    b.db.execute(
        "INSERT INTO remote_sessions (device, address, kind, role, lead, cwd, state, updated_at, expires_at)"
        " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        ("gpubox", "@phd-w1", "claude", "worker", "@phd-lead", "/data/model_proj", "idle", now, now + 600),
    )
    b.db.commit()

    def mutate_lead(title, prompt, labels):
        b.db.execute("UPDATE remote_sessions SET lead='@other-lead' WHERE address='@phd-w1'")
        b.db.commit()
        return next(l for l in labels if l.startswith("gpubox/@phd-w1"))

    r_lead = macos.finder_send(
        [str(doc)], bus=b, deliver=outbox,
        picker=mutate_lead, notifier=lambda *a: None, alerter=lambda *a: None,
    )
    assert r_lead["ok"] is False and "changed after confirmation" in r_lead["error"]
    assert macos.files.rows(b) == []


def test_finder_send_cancel_error_and_delivery_failure(bus_with_sessions, outbox, tmp_path):
    b = bus_with_sessions
    outside = tmp_path / "Downloads"
    outside.mkdir()
    doc = outside / "report.csv"
    doc.write_text("a,b\n1,2\n", encoding="utf-8")

    notified, alerted = [], []

    # Cancel flow.
    r_cancel = macos.finder_send(
        [str(doc)], bus=b, deliver=outbox,
        picker=lambda title, prompt, labels: None,
        notifier=lambda t, m: notified.append((t, m)),
        alerter=lambda t, m: alerted.append((t, m)),
    )
    assert r_cancel == {"ok": False, "cancelled": True}
    assert not notified and not alerted

    # Error flow (folder): alerts before picker is called.
    called_picker = []
    r_err = macos.finder_send(
        [str(outside)], bus=b, deliver=outbox,
        picker=lambda *a: called_picker.append(a),
        notifier=lambda t, m: notified.append((t, m)),
        alerter=lambda t, m: alerted.append((t, m)),
    )
    assert r_err["ok"] is False and "folder" in r_err["error"]
    assert not called_picker
    assert len(alerted) == 1

    # Delivery failure: ops.send_message returns state='queued' with error; must alert instead of saying Sent.
    notified.clear()
    alerted.clear()

    def failing_deliver(*_a):
        raise RuntimeError("socket refused")

    r_fail = macos.finder_send(
        [str(doc)], bus=b, deliver=failing_deliver,
        picker=lambda title, prompt, labels: next(l for l in labels if l.startswith("@w1")),
        notifier=lambda t, m: notified.append((t, m)),
        alerter=lambda t, m: alerted.append((t, m)),
    )
    assert r_fail["ok"] is False and r_fail["queued"] is True and "socket refused" in r_fail["error"]
    assert not notified
    assert len(alerted) == 1 and "socket refused" in alerted[0][1]


def test_osascript_pick_preserves_trailing_spaces_and_distinguishes_failure(monkeypatch):
    class _Res:
        def __init__(self, rc, stdout="", stderr=""):
            self.returncode, self.stdout, self.stderr = rc, stdout, stderr

    seen_cmds = []

    def fake_run(cmd, *a, **k):
        seen_cmds.append(cmd)
        return _Res(0, stdout="")

    monkeypatch.setattr(macos.subprocess, "run", fake_run)
    secret_prompt = "Send /Users/me/private_patient_file.json to:"
    assert macos._osascript_pick("t", secret_prompt, ["@boss"]) is None
    assert seen_cmds[-1][0] == "/usr/bin/osascript"
    # Sensitive file paths and session labels must never appear in process argv.
    assert not any("private_patient_file" in arg or "@boss" in arg for arg in seen_cmds[-1])

    # Trailing space in a session's folder name must be preserved (only line terminator stripped).
    lbl = "@boss  —  claude · lead · folder_space "
    monkeypatch.setattr(macos.subprocess, "run", lambda *a, **k: _Res(0, stdout=lbl + "\n"))
    assert macos._osascript_pick("t", "p", [lbl]) == lbl

    monkeypatch.setattr(macos.subprocess, "run", lambda *a, **k: _Res(1, stderr="syntax error"))
    with pytest.raises(BusError, match="syntax error"):
        macos._osascript_pick("t", "p", ["a"])


def test_finder_send_rejects_non_macos_and_agent_shell_in_cli(bus_with_sessions, tmp_path, monkeypatch, capsys):
    doc = tmp_path / "a.txt"
    doc.write_text("hi", encoding="utf-8")

    # Agent shell must be rejected before opening any GUI picker or applying Quick Action install.
    monkeypatch.setenv("CLAUDECODE", "1")
    rc_agent = cli.run(["macos", "finder-send", str(doc)], bus=bus_with_sessions)
    assert rc_agent == 1
    assert "agent shell" in capsys.readouterr().err
    rc_install = cli.run(["macos", "install-quick-action", "--apply"], bus=bus_with_sessions)
    assert rc_install == 1
    assert "agent shell" in capsys.readouterr().err
    monkeypatch.delenv("CLAUDECODE", raising=False)

    monkeypatch.setattr(cli, "in_agent_shell", lambda: False)
    monkeypatch.setattr(macos.sys, "platform", "linux")
    rc = cli.run(["macos", "finder-send", str(doc)], bus=bus_with_sessions)
    assert rc == 1
    assert "only supported on macOS" in capsys.readouterr().err


@pytest.mark.skipif(sys.platform != "darwin", reason="macOS osacompile check")
def test_applescripts_compile_cleanly_on_macos(tmp_path):
    import subprocess
    if not Path("/usr/bin/osacompile").is_file():
        pytest.skip("osacompile not available")
    for name, src in (("pick", macos._PICK_SCRIPT), ("alert", macos._ALERT_SCRIPT), ("notify", macos._NOTIFY_SCRIPT)):
        out = tmp_path / f"{name}.scpt"
        r = subprocess.run(["/usr/bin/osacompile", "-o", str(out), "-"], input=src, capture_output=True, text=True)
        assert r.returncode == 0, f"{name} AppleScript failed to compile: {r.stderr}"


def test_quick_action_plan_install_status_uninstall_and_safety(tmp_path, monkeypatch):
    svc = tmp_path / "Services"
    fake_bus = tmp_path / "fake-bus"
    fake_bus.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_bus.chmod(fake_bus.stat().st_mode | stat.S_IXUSR)

    # Nonexistent, empty, control-char, or non-executable --bus-bin is rejected; trailing spaces are preserved verbatim.
    with pytest.raises(BusError, match="cannot be empty"):
        macos.plan_quick_action("install", services_dir=svc, bus_bin="")
    if sys.platform != "win32":
        for bad_name in ("fake-bus\rctrl", "fake-bus\x07bell"):
            bad_exe = tmp_path / bad_name
            bad_exe.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            bad_exe.chmod(bad_exe.stat().st_mode | stat.S_IXUSR)
            with pytest.raises(BusError, match="control characters"):
                macos.plan_quick_action("install", services_dir=svc, bus_bin=str(bad_exe))
    fake_bus_space = tmp_path / "fake-bus "
    fake_bus_space.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_bus_space.chmod(fake_bus_space.stat().st_mode | stat.S_IXUSR)
    plan_space = macos.plan_quick_action("install", services_dir=svc, bus_bin=str(fake_bus_space))
    assert plan_space["bus_bin"] == str(fake_bus_space)
    assert plan_space["bus_bin"] != str(fake_bus)
    # Trailing-space path survives XML plist round trip verbatim.
    roundtrip_doc = plistlib.loads(plan_space["_bytes"][svc / macos.WORKFLOW_NAME / "Contents/document.wflow"])
    assert json.dumps(str(fake_bus_space), ensure_ascii=True) in roundtrip_doc["actions"][0]["action"]["ActionParameters"]["source"]

    with pytest.raises(BusError, match="not found or not executable"):
        macos.plan_quick_action("install", services_dir=svc, bus_bin=str(tmp_path / "missing-bus"))
    non_exec = tmp_path / "not-exec"
    non_exec.write_text("hi", encoding="utf-8")
    real_access = os.access
    monkeypatch.setattr(macos.os, "access", lambda p, m: False if Path(p) == non_exec else real_access(p, m))
    with pytest.raises(BusError, match="not found or not executable"):
        macos.plan_quick_action("install", services_dir=svc, bus_bin=str(non_exec))
    monkeypatch.setattr(macos.os, "access", real_access)

    # Relative --bus-bin resolves to an absolute path.
    old_cwd = os.getcwd()
    try:
        os.chdir(tmp_path)
        plan = macos.plan_quick_action("install", services_dir=svc, bus_bin="./fake-bus")
    finally:
        os.chdir(old_cwd)
    assert plan["action"] == "install"
    assert plan["bus_bin"] == str(fake_bus)
    assert not svc.exists()  # dry run does not write

    res = macos.apply_quick_action(plan, refresh_services=False)
    assert res["ok"] is True

    # Write failure recovery:
    # 1) Failure on fresh install before Info.plist is written leaves no empty bundle that blocks retry.
    svc_fail = tmp_path / "Services_fail"
    plan_fresh = macos.plan_quick_action("install", services_dir=svc_fail, bus_bin=str(fake_bus))
    orig_atomic = macos._atomic_write_bytes

    def fail_on_doc(dest, raw):
        if dest.name == "document.wflow":
            raise OSError("disk full on document.wflow")
        return orig_atomic(dest, raw)

    monkeypatch.setattr(macos, "_atomic_write_bytes", fail_on_doc)
    with pytest.raises(OSError, match="disk full on document.wflow"):
        macos.apply_quick_action(plan_fresh, refresh_services=False)
    assert not (svc_fail / macos.WORKFLOW_NAME).exists()
    monkeypatch.setattr(macos, "_atomic_write_bytes", orig_atomic)
    assert macos.apply_quick_action(macos.plan_quick_action("install", services_dir=svc_fail, bus_bin=str(fake_bus)),
                                    refresh_services=False)["ok"] is True

    # 2) Failure writing Info.plist during upgrade rolls back document.wflow to previous valid version.
    fake_bus_new = tmp_path / "fake-bus-upgrade"
    fake_bus_new.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_bus_new.chmod(fake_bus_new.stat().st_mode | stat.S_IXUSR)
    prev_status = macos.quick_action_status(services_dir=svc_fail)
    plan_up = macos.plan_quick_action("install", services_dir=svc_fail, bus_bin=str(fake_bus_new))
    fail_once_info = {"done": False}

    def fail_on_info(dest, raw):
        if dest.name == "Info.plist" and not fail_once_info["done"]:
            fail_once_info["done"] = True
            raise OSError("disk full on Info.plist")
        return orig_atomic(dest, raw)

    monkeypatch.setattr(macos, "_atomic_write_bytes", fail_on_info)
    with pytest.raises(OSError, match="disk full on Info.plist"):
        macos.apply_quick_action(plan_up, refresh_services=False)
    monkeypatch.setattr(macos, "_atomic_write_bytes", orig_atomic)
    assert macos.quick_action_status(services_dir=svc_fail) == prev_status

    wf = svc / macos.WORKFLOW_NAME
    info = plistlib.loads((wf / "Contents/Info.plist").read_bytes())
    doc = plistlib.loads((wf / "Contents/document.wflow").read_bytes())
    assert info["NSServices"][0]["NSMenuItem"]["default"] == macos.MENU_TITLE
    assert info["NSServices"][0]["NSIconName"] == "NSActionTemplate"
    assert info["NSServices"][0]["NSBackgroundColorName"] == "background"
    assert info["NSServices"][0]["NSSendFileTypes"] == ["public.item"]

    # Legacy Info.plist missing NSIconName/NSBackgroundColorName (classified as Services-only by AppKit)
    # must report installed=False so users know to upgrade via install-quick-action --apply.
    legacy_info = plistlib.loads((wf / "Contents/Info.plist").read_bytes())
    del legacy_info["NSServices"][0]["NSIconName"]
    (wf / "Contents/Info.plist").write_bytes(plistlib.dumps(legacy_info, fmt=plistlib.FMT_XML))
    assert macos.quick_action_status(services_dir=svc)["installed"] is False
    (wf / "Contents/Info.plist").write_bytes(macos._info_plist_bytes())
    action = doc["actions"][0]["action"]
    assert action["BundleIdentifier"] == "com.apple.Automator.RunJavaScript"
    src = action["ActionParameters"]["source"]
    assert json.dumps(str(fake_bus), ensure_ascii=True) in src
    assert '"--null-stdin"' in src and "/opt/homebrew/bin" in src and "/usr/local/bin" in src

    st = macos.quick_action_status(services_dir=svc)
    assert st["installed"] is True and st["command"] == src

    # Uninstall with an extra file preserves Info.plist ownership WITHOUT NSServices so reinstall still succeeds.
    extra = wf / "Contents/extra.txt"
    extra.write_text("keep", encoding="utf-8")
    un_extra = macos.plan_quick_action("uninstall", services_dir=svc)
    r_un = macos.apply_quick_action(un_extra, refresh_services=False)
    assert r_un["ok"] is True and r_un.get("kept_extra_files") is True
    assert extra.is_file() and (wf / "Contents/Info.plist").is_file()
    preserved_info = plistlib.loads((wf / "Contents/Info.plist").read_bytes())
    assert preserved_info["CFBundleIdentifier"] == macos.BUNDLE_ID
    assert "NSServices" not in preserved_info
    assert macos.quick_action_status(services_dir=svc)["installed"] is False

    # Reinstalling over the owned folder works cleanly and restores NSServices.
    plan2 = macos.plan_quick_action("install", services_dir=svc, bus_bin=str(fake_bus))
    macos.apply_quick_action(plan2, refresh_services=False)
    assert macos.quick_action_status(services_dir=svc)["installed"] is True
    assert "NSServices" in plistlib.loads((wf / "Contents/Info.plist").read_bytes())
    extra.unlink()

    # Reinstalling atomically replaces workflow files without truncating an existing hard link.
    if sys.platform != "win32":
        hardlink = tmp_path / "hardlinked_wflow"
        doc_path = wf / "Contents/document.wflow"
        orig_bytes = doc_path.read_bytes()
        os.link(doc_path, hardlink)
        fake_bus2 = tmp_path / "fake-bus-2"
        fake_bus2.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        fake_bus2.chmod(fake_bus2.stat().st_mode | stat.S_IXUSR)
        plan3 = macos.plan_quick_action("install", services_dir=svc, bus_bin=str(fake_bus2))
        macos.apply_quick_action(plan3, refresh_services=False)
        assert hardlink.read_bytes() == orig_bytes
        assert str(fake_bus2) in doc_path.read_text(encoding="utf-8")

    # Clean uninstall removes .DS_Store and deletes the workflow folder completely.
    (wf / ".DS_Store").write_bytes(b"ds")
    un = macos.plan_quick_action("uninstall", services_dir=svc)
    r_clean = macos.apply_quick_action(un, refresh_services=False)
    assert r_clean["ok"] is True and not r_clean.get("kept_extra_files")
    assert not wf.exists()
    assert macos.quick_action_status(services_dir=svc)["installed"] is False

    # Unrelated workflow with same name must not be overwritten or deleted.
    (wf / "Contents").mkdir(parents=True)
    (wf / "Contents/Info.plist").write_bytes(plistlib.dumps({"CFBundleIdentifier": "com.other.app"}))
    (wf / "Contents/document.wflow").write_text("keep-me", encoding="utf-8")
    assert macos.quick_action_status(services_dir=svc)["installed"] is False
    with pytest.raises(BusError, match="belongs to another workflow"):
        macos.plan_quick_action("install", services_dir=svc, bus_bin=str(fake_bus))
    with pytest.raises(BusError, match="belongs to another workflow"):
        macos.plan_quick_action("uninstall", services_dir=svc)
    assert (wf / "Contents/document.wflow").read_text(encoding="utf-8") == "keep-me"

    # Truncated / malformed XML Info.plist must not raise an unhandled ExpatError.
    (wf / "Contents/Info.plist").write_text("<?xml version='1.0'?><plist><dict>", encoding="utf-8")
    assert macos.quick_action_status(services_dir=svc)["installed"] is False
    with pytest.raises(BusError, match="cannot read"):
        macos.plan_quick_action("install", services_dir=svc, bus_bin=str(fake_bus))

    # Ownership-only Info.plist (no NSServices) with document.wflow must report installed=False.
    (wf / "Contents/Info.plist").write_bytes(macos._ownership_only_info_plist_bytes())
    (wf / "Contents/document.wflow").write_bytes(macos._document_wflow_bytes(str(fake_bus)))
    assert macos.quick_action_status(services_dir=svc)["installed"] is False

    # Valid Info.plist with truncated/malformed document.wflow, wrong-typed ActionParameters,
    # or an unrelated action/script must report installed=False.
    (wf / "Contents/Info.plist").write_bytes(macos._info_plist_bytes())
    (wf / "Contents/document.wflow").write_text("<?xml version='1.0'?><plist><dict>", encoding="utf-8")
    assert macos.quick_action_status(services_dir=svc)["installed"] is False
    (wf / "Contents/document.wflow").write_bytes(plistlib.dumps({
        "actions": [{"action": {"ActionParameters": ["not", "a", "dict"]}}]
    }, fmt=plistlib.FMT_XML))
    assert macos.quick_action_status(services_dir=svc)["installed"] is False
    (wf / "Contents/document.wflow").write_bytes(plistlib.dumps({"actions": "not-a-list"}, fmt=plistlib.FMT_XML))
    assert macos.quick_action_status(services_dir=svc)["installed"] is False
    (wf / "Contents/document.wflow").write_bytes(plistlib.dumps({
        "actions": [{"action": {
            "BundleIdentifier": "com.apple.Automator.RunJavaScript",
            "ActionParameters": {"source": "function run(input) { return input; }"},
        }}]
    }, fmt=plistlib.FMT_XML))
    assert macos.quick_action_status(services_dir=svc)["installed"] is False
    (wf / "Contents/document.wflow").write_bytes(plistlib.dumps({
        "actions": [{"action": {
            "BundleIdentifier": "com.apple.RunShellScript",
            "ActionParameters": {"source": '"finder-send" "--null-stdin"'},
        }}]
    }, fmt=plistlib.FMT_XML))
    assert macos.quick_action_status(services_dir=svc)["installed"] is False

    # Default --bus-bin resolution must ignore an arbitrary `bus` placed first on PATH.
    decoy_path_dir = tmp_path / "decoy_path"
    decoy_path_dir.mkdir()
    decoy_path_bus = decoy_path_dir / "bus"
    decoy_path_bus.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    decoy_path_bus.chmod(decoy_path_bus.stat().st_mode | stat.S_IXUSR)
    monkeypatch.setenv("PATH", f"{decoy_path_dir}:{os.environ.get('PATH', '')}")
    real_sibling = tmp_path / "venv_bin"
    real_sibling.mkdir()
    real_py = real_sibling / "python"
    real_py.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    real_sibling_bus = real_sibling / "bus"
    real_sibling_bus.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    real_sibling_bus.chmod(real_sibling_bus.stat().st_mode | stat.S_IXUSR)
    monkeypatch.setattr(macos.sys, "executable", str(real_py))
    resolved_default = macos._resolve_bus_bin(None)
    assert resolved_default == str(real_sibling_bus)
    assert resolved_default != str(decoy_path_bus)


@posix_only
def test_quick_action_rejects_symlinks(tmp_path):
    fake_bus = tmp_path / "fake-bus"
    fake_bus.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_bus.chmod(fake_bus.stat().st_mode | stat.S_IXUSR)

    # Symlink + '..' in --bus-bin must resolve symlink before '..' (not os.path.abspath).
    real_bin_parent = tmp_path / "real_bin_parent"
    real_bin_sub = real_bin_parent / "sub"
    real_bin_sub.mkdir(parents=True)
    real_bus = real_bin_parent / "bus-real"
    real_bus.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    real_bus.chmod(real_bus.stat().st_mode | stat.S_IXUSR)
    decoy_bin_parent = tmp_path / "decoy_bin_parent"
    decoy_bin_parent.mkdir()
    decoy_bus = decoy_bin_parent / "bus-real"
    decoy_bus.write_text("#!/bin/sh\nexit 1\n", encoding="utf-8")
    decoy_bus.chmod(decoy_bus.stat().st_mode | stat.S_IXUSR)
    (decoy_bin_parent / "link").symlink_to(real_bin_sub)
    plan_link = macos.plan_quick_action("install", services_dir=tmp_path / "Services3",
                                        bus_bin=str(decoy_bin_parent / "link") + "/../bus-real")
    assert plan_link["bus_bin"] == str(real_bus.resolve())

    other_dir = tmp_path / "victim_wf"
    other_dir.mkdir()
    svc2 = tmp_path / "Services2"
    svc2.mkdir()
    (svc2 / macos.WORKFLOW_NAME).symlink_to(other_dir)
    with pytest.raises(BusError, match="symlink"):
        macos.plan_quick_action("install", services_dir=svc2, bus_bin=str(fake_bus))


@posix_only
def test_finder_send_null_stdin_preserves_newlines_and_unicode_separators(bus_with_sessions, outbox, tmp_path,
                                                                          monkeypatch):
    import io
    import subprocess

    b = bus_with_sessions
    f_nl = tmp_path / "line1\nline2.txt"
    f_cr = tmp_path / "cr\rname.txt"
    f_ls = tmp_path / "uni\u2028sep.txt"
    f_sp = tmp_path / "trailing "
    for f, content in ((f_nl, "a"), (f_cr, "b"), (f_ls, "c"), (f_sp, "d")):
        f.write_text(content, encoding="utf-8")

    # End-to-end CLI --null-stdin reads binary NUL-delimited stdin without universal-newline corruption.
    raw_bytes = ("\0".join([str(f_nl), str(f_cr), str(f_ls), str(f_sp)]) + "\0").encode("utf-8")
    monkeypatch.setattr(cli, "in_agent_shell", lambda: False)
    monkeypatch.setattr(macos.sys, "platform", "darwin")
    monkeypatch.setattr(macos, "_osascript_pick",
                        lambda t, p, labels: next(l for l in labels if l.startswith("@w1")))
    monkeypatch.setattr(macos, "_osascript_notify", lambda *a: None)
    monkeypatch.setattr(macos, "_osascript_alert", lambda *a: None)
    monkeypatch.setattr(cli.sys, "stdin", io.TextIOWrapper(io.BytesIO(raw_bytes), encoding="utf-8",
                                                           errors="surrogateescape"))
    cli_printed = []
    monkeypatch.setattr(cli, "out", lambda obj: cli_printed.append(obj))
    rc = cli.run(["macos", "finder-send", "--null-stdin"], bus=b, deliver=outbox)
    assert rc == 0
    rows = macos.files.rows(b)
    assert len(rows) == 4
    # CLI stdout must redact bound file IDs, filenames, hashes, and message body.
    assert len(cli_printed) == 1
    dumped = json.dumps(cli_printed[0])
    assert cli_printed[0]["result"]["file_count"] == 4
    assert "files" not in cli_printed[0]["result"] and "body" not in cli_printed[0]["result"]
    for fr in rows:
        assert fr["id"] not in dumped and fr["name"] not in dumped and fr["sha256"] not in dumped

    # On macOS, verify the generated Automator Run JavaScript action compiles cleanly and streams all
    # tricky filenames over NUL-delimited NSPipe with no shell spawned and no file paths in argv.
    if sys.platform == "darwin" and Path("/usr/bin/osascript").is_file():
        out_json = tmp_path / "captured.json"
        probe_bus = tmp_path / "probe-bus "  # also exercises trailing space through plist round trip
        probe_bus.write_text(
            f"#!{sys.executable}\n"
            "import json, sys\n"
            "data = sys.stdin.buffer.read().decode('utf-8', 'surrogateescape')\n"
            f"open({str(out_json)!r}, 'w', encoding='utf-8').write(json.dumps({{'argv': sys.argv[1:], 'paths': [p for p in data.split('\\0') if p]}}))\n",
            encoding="utf-8",
        )
        probe_bus.chmod(probe_bus.stat().st_mode | stat.S_IXUSR)
        wflow = plistlib.loads(macos._document_wflow_bytes(str(probe_bus)))
        jxa_src = wflow["actions"][0]["action"]["ActionParameters"]["source"]
        if Path("/usr/bin/osacompile").is_file():
            rc_c = subprocess.run(["/usr/bin/osacompile", "-l", "JavaScript", "-o", str(tmp_path / "wf.scpt"), "-"],
                                  input=jxa_src, capture_output=True, text=True)
            assert rc_c.returncode == 0, rc_c.stderr
        # Invoke the exact generated `run(input, parameters)` function in JXA with Path objects.
        test_driver = (
            jxa_src.replace("function run(", "function workflowRun(", 1)
            + "\nworkflowRun("
            + "[" + ", ".join(f"Path({json.dumps(str(p))})" for p in (f_nl, f_cr, f_ls, f_sp)) + "]"
            + ", {});\n"
        )
        r = subprocess.run(["/usr/bin/osascript", "-l", "JavaScript", "-"],
                           input=test_driver, capture_output=True, text=True)
        assert r.returncode == 0, r.stderr
        cap = json.loads(out_json.read_text(encoding="utf-8"))
        assert cap["argv"] == ["macos", "finder-send", "--null-stdin"]
        assert cap["paths"] == [str(f_nl), str(f_cr), str(f_ls), str(f_sp)]

        # Failed bus exit must propagate as a JXA error without leaking selected file paths.
        fail_bus = tmp_path / "fail-bus"
        fail_bus.write_text("#!/bin/sh\nexit 2\n", encoding="utf-8")
        fail_bus.chmod(fail_bus.stat().st_mode | stat.S_IXUSR)
        wflow_fail = plistlib.loads(macos._document_wflow_bytes(str(fail_bus)))
        jxa_fail = wflow_fail["actions"][0]["action"]["ActionParameters"]["source"]
        fail_driver = (
            jxa_fail.replace("function run(", "function workflowRun(", 1)
            + f"\nworkflowRun([Path({json.dumps(str(f_nl))})], {{}});\n"
        )
        r_fail = subprocess.run(["/usr/bin/osascript", "-l", "JavaScript", "-"],
                                input=fail_driver, capture_output=True, text=True)
        assert r_fail.returncode != 0
        assert "exit 2" in r_fail.stderr
        assert "line1" not in r_fail.stderr and "line2" not in r_fail.stderr


@posix_only
def test_round19_and_cc_review_regressions(bus_with_sessions, outbox, tmp_path, monkeypatch):
    from agent_bus import delivery, files, mcp_server, ops

    b = bus_with_sessions

    # 1) Hard-linked files pointing into never_send are rejected in precheck_paths AND files._snapshot.
    secret_dir = tmp_path / "never_here"
    secret_dir.mkdir()
    secret_file = secret_dir / "private.txt"
    secret_file.write_text("top-secret", encoding="utf-8")
    outside_link = tmp_path / "innocent_hardlink.txt"
    os.link(secret_file, outside_link)
    (b.root / "config.json").write_text(json.dumps({"files": {"never_send": [str(secret_dir)]}}), encoding="utf-8")
    with pytest.raises(BusError, match="hard-linked"):
        macos.precheck_paths(b, [str(outside_link)])
    st_hl = os.lstat(outside_link)
    with pytest.raises(BusError, match="hard-linked"):
        files._snapshot(b, outside_link, "111122223333", "innocent_hardlink.txt", False,
                        expected_id=(st_hl.st_dev, st_hl.st_ino, st_hl.st_size, st_hl.st_mtime_ns, st_hl.st_ctime_ns))
    # Interactive CLI sends inside an allowed project/send_dir still allow hard-linked files.
    proj_dir = tmp_path / "allowed_proj"
    proj_dir.mkdir()
    proj_f1 = proj_dir / "orig.txt"
    proj_f1.write_text("ok", encoding="utf-8")
    proj_hl = proj_dir / "hardcopy.txt"
    os.link(proj_f1, proj_hl)
    assert files.check_source(b, str(proj_hl), str(proj_dir), confirm_outside=lambda _r, _t: True) == Path(os.path.realpath(proj_hl))
    (b.root / "config.json").unlink()

    # 2) Active delivery attempt and hook claim are mutually exclusive (no duplicate delivery),
    # with automatic lease recovery after retry_after if an adapter attempt crashes mid-flight.
    m_race = delivery.queue_message(b, "@boss", "@w1", "race-body")
    hook_during_send = []

    def deliver_while_hook_races(recipient, body, sender):
        hook_during_send.extend(b.claim_hook_messages([recipient]))
        return "sent-once"

    res_race = delivery.attempt(b, m_race, deliver=deliver_while_hook_races)
    assert hook_during_send == []
    assert res_race["state"] == "delivered"

    # Crashed attempt: claim_attempt() leaves attempts=1, error=None; hook waits during retry_after lease
    # and recovers the message cleanly once the lease expires.
    m_crash = delivery.queue_message(b, "@boss", "@w1", "crashed-attempt-body")
    assert b.claim_attempt(m_crash) is True
    assert b.claim_hook_messages(["@w1"]) == []
    b.now.t += b.settings.retry_after + 1
    recovered = b.claim_hook_messages(["@w1"])
    assert len(recovered) == 1 and recovered[0]["id"] == m_crash["id"]

    # 2b) Bound Claude deliveries ALWAYS use pointer-only text so filenames/file IDs/hashes are never
    # sent over an unverified Claude socket/registry (e.g. a caller-controlled CLAUDE_CONFIG_DIR).
    from agent_bus import adapters
    claude_sent = []
    claude_ad = adapters.get("claude")
    monkeypatch.setattr(claude_ad, "send_native", lambda bus_arg, nid, text, sender: (claude_sent.append((nid, text)), "ok")[1])
    delivery.deliver_raw(
        b, "@boss", "[bus from user:finder] secret-report.pdf file_id=abcdef123456 sha256=deadbeef",
        "user:finder", msg_id="msg-bound-ptr", expected_native="claude:s-bound",
    )
    assert len(claude_sent) == 1 and claude_sent[0][0] == "s-bound"
    assert "msg-bound-ptr" in claude_sent[0][1] and "bus_inbox" in claude_sent[0][1]
    assert "secret-report.pdf" not in claude_sent[0][1] and "abcdef123456" not in claude_sent[0][1]

    # 3) _trusted_exe_realpaths accepts versioned Claude bundles, rotated agy.*.old, ~/.gemini/bin/agy, and codex packages.
    fake_home = tmp_path / "fake_home"
    cl_bun = fake_home / ".local/share/claude/versions/bundles/2.1.354@abc/claude.app/Contents/MacOS/claude"
    agy_old = fake_home / ".local/bin/agy.1797944199707683000.old"
    agy_gem = fake_home / ".gemini/bin/agy"
    cdx_pkg = fake_home / ".codex/packages/app-server-daemon/releases/0.180.0-aarch64-apple-darwin/codex"
    for p in (cl_bun, agy_old, agy_gem, cdx_pkg):
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        p.chmod(p.stat().st_mode | stat.S_IXUSR)
    monkeypatch.setattr(mcp_server, "_passwd_home", lambda: fake_home)
    assert os.path.realpath(cl_bun) in mcp_server._trusted_exe_realpaths(("claude",))
    agy_trusted = mcp_server._trusted_exe_realpaths(("agy",))
    assert os.path.realpath(agy_old) in agy_trusted and os.path.realpath(agy_gem) in agy_trusted
    assert os.path.realpath(cdx_pkg) in mcp_server._trusted_exe_realpaths(("codex",))

    # 4) finder-send CLI exits 0 when alert succeeded, and exits 1 when _osascript_alert fails
    # (so Automator does not silently swallow errors if macOS could not show the alert).
    alerts = []
    with monkeypatch.context() as m:  # sys is shared: the real platform must be back for step 6
        m.setattr(cli, "in_agent_shell", lambda: False)
        m.setattr(macos.sys, "platform", "darwin")
        m.setattr(macos, "_osascript_alert", lambda t, msg: (alerts.append((t, msg)), True)[1])
        rc_alerted = cli.run(["macos", "finder-send", str(tmp_path / "does_not_exist.txt")], bus=b, deliver=outbox)
        assert rc_alerted == 0 and len(alerts) == 1
        m.setattr(macos, "_osascript_alert", lambda t, msg: False)
        rc_alert_fail = cli.run(["macos", "finder-send", str(tmp_path / "does_not_exist.txt")], bus=b, deliver=outbox)
        assert rc_alert_fail == 1

    # 5) ops.inbox does NOT swallow a real TypeError raised inside bus.inbox.
    def broken_inbox(who, caller_native=None, require_verified=False):
        raise TypeError("real bug inside inbox")

    monkeypatch.setattr(b, "inbox", broken_inbox)
    with pytest.raises(TypeError, match="real bug inside inbox"):
        ops.inbox(b, "@w1", ack=False, verified_native="codex:x", require_verified=True)

    # 6) files.check_source allows NFC/NFD or case-equivalent expected_real pointing to the same file.
    if sys.platform == "darwin":
        cafe_nfc = tmp_path / "caf\u00e9.txt"
        cafe_nfd = tmp_path / "cafe\u0301.txt"
        cafe_nfc.write_text("espresso", encoding="utf-8")
        res_nfc = files.check_source(b, str(cafe_nfd), None,
                                     confirm_outside=lambda _r, _t: True,
                                     expected_real=Path(os.path.realpath(cafe_nfc)))
        assert os.path.samefile(res_nfc, cafe_nfc)

    # 7) files.sweep() redacts bound file IDs in dry-run and real expire_file / delete_file actions.
    sweep_doc = tmp_path / "sweep_bound.txt"
    sweep_doc.write_text("sweep-me", encoding="utf-8")
    w1_node = b.node("w1")
    r_sw = macos.send_confirmed(b, [str(sweep_doc)], "@w1", deliver=outbox,
                                approved_real=[Path(os.path.realpath(sweep_doc))],
                                expected_binding=(w1_node["kind"], w1_node["native_id"]))
    fid_sw = r_sw["files"][0]["id"]
    b.now.t += b.settings.keep_files + 10
    dry_acts, _ = files.sweep(b, dry_run=True)
    assert ("expire_file", "<bound>") in dry_acts
    assert all(fid_sw != aid for _, aid in dry_acts)
    real_acts, _ = files.sweep(b, dry_run=False)
    assert ("expire_file", "<bound>") in real_acts
    assert all(fid_sw != aid for _, aid in real_acts)
    b.now.t += b.settings.keep_expired + 10
    del_acts, _ = files.sweep(b, dry_run=True)
    assert ("delete_file", "<bound>") in del_acts
    assert all(fid_sw != aid for _, aid in del_acts)

    # 8) Shared agy hosts (both captured .env AND discovered daemon fallback) are detected,
    # excluded from list_targets, and rejected in send_confirmed.
    conv_shared = "cccccccc-cccc-cccc-cccc-cccccccccccc"
    conv_shared2 = "dddddddd-dddd-dddd-dddd-dddddddddddd"
    shared_cli = tmp_path / "shared_agy_cli"
    (shared_cli / "presence").mkdir(parents=True)
    lk_a = shared_cli / "presence" / f"{conv_shared}.lock"
    lk_b = shared_cli / "presence" / f"{conv_shared2}.lock"
    lk_a.write_text("", encoding="utf-8")
    lk_b.write_text("", encoding="utf-8")
    # No captured .env file, discovered via resolve_token() fallback -> still detected as shared!
    monkeypatch.setattr(mcp_server.agy, "resolve_token", lambda root, cid: {"PID": str(os.getpid())} if cid == conv_shared else None)
    assert mcp_server.agy_host_is_shared(
        b, conv_shared,
        open_fn=lambda pid: [str(lk_a), str(lk_b)] if pid == os.getpid() else [],
        trusted_agy_dirs=[shared_cli],
    ) is True
    b.add_node("agy-shared", "agy", conv_shared, "worker", lead="boss", cwd=str(tmp_path))
    monkeypatch.setattr(macos, "_is_shared_agy_target", lambda bus_arg, k, nid: k == "agy" and nid == conv_shared)
    assert all(t["address"] != "@agy-shared" for t in macos.list_targets(b))
    with pytest.raises(BusError, match="shared agy host"):
        macos.send_confirmed(b, [str(sweep_doc)], "@agy-shared", deliver=outbox,
                             approved_real=[Path(os.path.realpath(sweep_doc))],
                             expected_binding=("agy", conv_shared))



def _legacy_files_sweep(b):
    """The orphan step of files.sweep() before bound_files: it knows only the `files` table and folder."""
    from agent_bus import files
    known = {r["id"] for r in b.db.execute("SELECT id FROM files").fetchall()}
    base = b.root / "files"
    for d in sorted(base.iterdir()) if base.is_dir() else ():
        if d.name in known or not files.FILE_ID_RE.fullmatch(d.name) or b.now() - d.stat().st_mtime <= b.settings.keep_tmp:
            continue
        for f in d.iterdir():
            f.unlink()
        d.rmdir()


def test_bound_snapshots_survive_a_legacy_sweeper(bus_with_sessions, outbox, tmp_path):
    from agent_bus import files, ops
    b = bus_with_sessions
    doc = tmp_path / "bound.txt"
    doc.write_text("bound", encoding="utf-8")
    w1 = b.node("w1")
    native = f"{w1['kind']}:{w1['native_id']}"
    send = lambda **kw: macos.send_confirmed(b, [str(doc)], "@w1", deliver=outbox, **kw)["files"][0]["id"]  # noqa: E731
    fid = send(expected_binding=(w1["kind"], w1["native_id"]))
    plain = send()
    copy = b.root / "bound_files" / fid / "bound.txt"
    assert copy.is_file() and not (b.root / "files" / fid).exists()
    assert (b.root / "files" / plain / "bound.txt").is_file()

    # An orphan in the old folder shows that the simulated sweeper deletes; the bound copy stays.
    orphans = {base: b.root / base / ("a" * 12) for base in ("files", "bound_files")}
    for d in orphans.values():
        d.mkdir()
        (d / "x.txt").write_text("x", encoding="utf-8")
    old = b.now() - b.settings.keep_tmp - 100
    for d in (copy.parent, *orphans.values()):
        os.utime(d, (old, old))
    _legacy_files_sweep(b)
    assert not orphans["files"].exists() and copy.is_file()

    # The current sweep deletes only the orphan of the new folder, and does not log its id.
    acts, _ = files.sweep(b)
    assert ("delete_file_copy", "<bound>") in acts and all(i != "a" * 12 for _, i in acts)
    assert not orphans["bound_files"].exists() and copy.is_file()
    assert ops.get_file(b, "@w1", fid, native, True)["path"] == str(copy)

    # At its end time the copy goes, with its folder.
    b.now.t += b.settings.keep_files + 10
    files.sweep(b)
    assert not copy.parent.exists()


def test_failed_bound_send_leaves_no_copy(bus_with_sessions, outbox, tmp_path, monkeypatch):
    from agent_bus import ops
    b = bus_with_sessions
    doc = tmp_path / "bound.txt"
    doc.write_text("bound", encoding="utf-8")
    w1 = b.node("w1")

    def fail(*a, **k):
        raise BusError("stop")
    monkeypatch.setattr(ops, "queue_message", fail)
    with pytest.raises(BusError, match="stop"):
        macos.send_confirmed(b, [str(doc)], "@w1", deliver=outbox, expected_binding=(w1["kind"], w1["native_id"]))
    assert b.db.execute("SELECT COUNT(*) FROM bound_files").fetchone()[0] == 0
    assert not list((b.root / "bound_files").iterdir())


def test_bound_claude_access_needs_two_equal_start_times(tmp_path, monkeypatch):
    from agent_bus import mcp_server
    start = "Sat Dec 5 15:50:41 2026"
    alive = [True]
    monkeypatch.setattr(mcp_server.oslayer, "pid_alive", lambda pid: alive[0])

    def native(want, now):
        entry = {"pid": 3001, "sessionId": "s1"} | ({} if want is None else {"procStart": want})
        (tmp_path / "3001.json").write_text(json.dumps(entry), encoding="utf-8")
        monkeypatch.setattr(mcp_server.oslayer, "proc_start", lambda pid: now)
        return mcp_server._claude_session_from_host(3001, tmp_path)

    assert native("Sat Dec  5 15:50:41 2026", start) == "claude:s1"  # macOS pads the day
    for want, now in ((None, start), (start, None), (None, None), ("", ""), (" ", " "), (5, "5"),
                      ("Sat Dec 5 15:50:42 2026", start)):
        assert native(want, now) is None, (want, now)
    alive[0] = False
    assert native(start, start) is None


def test_legacy_rename_and_join_keep_bound_messages(bus_with_sessions, outbox):
    """A pre-upgrade process renames or joins with its own SQL, which does not know the bound_* states."""
    b = bus_with_sessions
    w1 = b.node("w1")
    native = f"{w1['kind']}:{w1['native_id']}"
    to_w1 = b.add_message("user:finder", "@w1", "x", expected_native=native)["id"]
    from_w1 = b.add_message("@w1", "claude:other", "y", expected_native="claude:other")["id"]
    stale = b.add_message("user:finder", "@w1", "z", expected_native="codex:previous")["id"]
    b.db.execute("UPDATE nodes SET name='w8' WHERE name='w1'")
    assert b.message(to_w1)["recipient"] == "@w8" and b.message(from_w1)["sender"] == "@w8"
    assert b.message(stale)["recipient"] == "@w1"  # it was for an earlier session of that name
    # The current rename does the same.
    stale8 = b.add_message("user:finder", "@w8", "z", expected_native="codex:previous")["id"]
    plain8 = b.add_message("user:finder", "@w8", "p")["id"]
    assert b.rename_node("w8", "w9")["readdressed"]["messages"] == 3  # to_w1, from_w1, plain8
    assert b.message(to_w1)["recipient"] == b.message(plain8)["recipient"] == "@w9"
    assert b.message(from_w1)["sender"] == "@w9" and b.message(stale8)["recipient"] == "@w8"
    assert to_w1 in [m["id"] for m in b.inbox("@w9", caller_native=native, require_verified=True)]
    b.db.execute("INSERT INTO nodes (name, kind, native_id, role, joined_at, updated_at)"
                 " VALUES ('new', 'claude', 'other', 'worker', 1, 1)")
    assert b.message(from_w1)["recipient"] == "@new"


def test_legacy_sweeper_does_not_starve_the_bound_sweep(bus_with_sessions, monkeypatch):
    from agent_bus import sweep
    b = bus_with_sessions
    runs = []
    monkeypatch.setattr(sweep, "run_sweep", lambda bus, **kw: runs.append(bus.now()) or [])
    b.now.t += 1000
    sweep.maybe_sweep(b)
    sweep.maybe_sweep(b)
    assert len(runs) == 1  # one sweep in each window
    for _ in range(4):  # a pre-upgrade timer wins each window first
        b.now.t += b.settings.sweep_every / 2 + 1
        b.meta_set("last_sweep", b.now())
        sweep.maybe_sweep(b)
    assert len(runs) == 3
    # A sweep that found the lock taken does not use up the window.
    b.now.t += b.settings.sweep_every + 1
    monkeypatch.setattr(sweep, "run_sweep", lambda bus, **kw: None)
    assert sweep.maybe_sweep(b) == []
    assert sweep.claim_sweep(b)


def test_legacy_storage_limit_counts_bound_copies(bus_with_sessions, outbox, tmp_path):
    from agent_bus import files
    b = bus_with_sessions

    def legacy_used():
        return b.db.execute("SELECT COALESCE(SUM(bytes), 0) FROM files WHERE state IN ('ready', 'receiving', 'sending')"
                            " OR (state='fetched' AND direction != 'out')").fetchone()[0]
    doc = tmp_path / "a.txt"
    doc.write_text("12345", encoding="utf-8")
    w1 = b.node("w1")
    kw = {"deliver": outbox, "expected_binding": (w1["kind"], w1["native_id"])}
    fid = macos.send_confirmed(b, [str(doc)], "@w1", **kw)["files"][0]["id"]
    macos.send_confirmed(b, [str(doc)], "@w1", **kw)
    macos.send_confirmed(b, [str(doc)], "@w1", deliver=outbox)
    assert legacy_used() == files.used_bytes(b) == 15
    # The reserve row is only for the limit: no list shows it, and nobody can fetch it.
    assert len(files.rows(b)) == len(files.rows(b, include_bound=False, redact_bound=True)) == 3
    assert len(files.rows(b, include_bound=False)) == 1
    with pytest.raises(BusError, match="bad file id"):
        files.get(b, "@w1", "bound-files")
    b.db.execute("UPDATE bound_files SET state='bound_fetched' WHERE id=?", (fid,))
    assert legacy_used() == 15
    b.db.execute("UPDATE bound_files SET state='expired' WHERE id=?", (fid,))
    assert legacy_used() == files.used_bytes(b) == 10
    b.db.execute("DELETE FROM bound_files")
    assert legacy_used() == files.used_bytes(b) == 5
    assert b.db.execute("SELECT COUNT(*) FROM files").fetchone()[0] == 1


def test_file_id_is_never_in_both_tables(bus_with_sessions, outbox, tmp_path):
    """A pre-upgrade daemon checks only `files` before it accepts an offer."""
    import sqlite3
    from agent_bus import files
    b = bus_with_sessions
    doc = tmp_path / "a.txt"
    doc.write_text("secret", encoding="utf-8")
    w1 = b.node("w1")
    binding = (w1["kind"], w1["native_id"])
    fid = macos.send_confirmed(b, [str(doc)], "@w1", deliver=outbox, expected_binding=binding)["files"][0]["id"]
    plain = macos.send_confirmed(b, [str(doc)], "@w1", deliver=outbox)["files"][0]["id"]
    for src, dst, i in (("bound_files", "files", fid), ("files", "bound_files", plain)):
        r = dict(b.db.execute(f"SELECT * FROM {src} WHERE id=?", (i,)).fetchone()) | {"expected_native": "codex:x"}
        with pytest.raises(sqlite3.IntegrityError, match="in use"):
            b.db.execute(f"INSERT INTO {dst} ({', '.join(r)}) VALUES ({', '.join('?' * len(r))})", tuple(r.values()))
    # The owner check wins, also for a row that is there from before the triggers.
    b.db.execute("DROP TRIGGER files_id_not_bound")
    r = dict(b.db.execute("SELECT * FROM bound_files WHERE id=?", (fid,)).fetchone())
    r |= {"direction": "in", "state": "ready", "expected_native": None}
    b.db.execute(f"INSERT INTO files ({', '.join(r)}) VALUES ({', '.join('?' * len(r))})", tuple(r.values()))
    with pytest.raises(BusError, match="not available to this session"):
        files.get(b, "@boss", fid, "codex:other", True)


def test_bound_wake_tells_how_to_reload_an_old_server(bus_with_sessions, monkeypatch):
    from agent_bus import delivery
    b = bus_with_sessions
    sent = []

    class Adapter:
        def send_native(self, bus, native_id, text, sender):
            sent.append(text)
    monkeypatch.setattr(delivery.adapters, "get", lambda kind: Adapter())
    monkeypatch.setattr(delivery.servers, "old_servers", lambda *a: [{"pid": 1, "old": True}])
    delivery.deliver_raw(b, "@w1", "private name.txt", "user:finder", msg_id="m1", expected_native="codex:x")
    assert "reconnect it" in sent[0] and "bus_inbox" in sent[0] and "private" not in sent[0]


def test_agy_host_with_a_lock_in_another_profile_is_ambiguous(tmp_path):
    from agent_bus import mcp_server
    default, custom = tmp_path / "default", tmp_path / "custom"
    locks = []
    for d, conv in ((default, "conv-a"), (custom, "conv-b")):
        (d / "presence").mkdir(parents=True)
        locks.append(d / "presence" / f"{conv}.lock")
        locks[-1].touch()
    other = tmp_path / "daemon.lock"
    other.touch()
    exe = tmp_path / "agy"

    def verify(*open_files):
        return mcp_server._verified_agy_session_id(
            ppid=500, pid_exe=lambda pid: str(exe), pid_ppid=lambda pid: 1, trusted_agy={os.path.realpath(exe)},
            trusted_uv=set(), pid_open_files=lambda pid: [str(p) for p in open_files], trusted_agy_dirs=[default],
            lock_owner_fn=lambda pid, path: True, stdin_from=lambda pid: True)
    assert verify(locks[0], other) == "agy:conv-a"
    assert verify(*locks) is None and verify(*reversed(locks)) is None
    assert verify(locks[1]) is None  # not a trusted folder


def test_hook_plan_does_not_claim_messages_of_a_new_owner(bus_with_sessions, monkeypatch):
    from agent_bus import hooks, mcp_server
    b = bus_with_sessions
    b.add_node("a1", "agy", "conv-old", "worker", None)
    b.add_message("@boss", "@a1", "plain text")
    data = {"conversationId": "conv-old", "invocationNum": 1}
    plan = hooks.agy_pre_plan(data, b)
    assert plan is not None and plan[1] == "a1"
    monkeypatch.setattr(mcp_server, "_verified_agy_session_id", lambda *a, **k: None)
    b.set_node("a1", native_id="conv-new")  # between the plan and the claim
    assert hooks.agy_pre(b, data, plan)[0] == {}
    data = {"conversationId": "conv-new", "invocationNum": 1}
    assert "plain text" in json.dumps(hooks.agy_pre(b, data)[0])


def test_get_does_not_restore_a_file_that_expires_during_the_hash(bus_with_sessions, outbox, tmp_path, monkeypatch):
    from agent_bus import files
    b = bus_with_sessions
    doc = tmp_path / "a.txt"
    doc.write_text("x", encoding="utf-8")
    w1 = b.node("w1")
    native = f"{w1['kind']}:{w1['native_id']}"
    fid = macos.send_confirmed(b, [str(doc)], "@w1", deliver=outbox,
                               expected_binding=(w1["kind"], w1["native_id"]))["files"][0]["id"]
    real_hash = files._hash

    def slow_hash(path):
        digest = real_hash(path)
        b.now.t += b.settings.keep_files + 10
        files.sweep(b)
        return digest
    monkeypatch.setattr(files, "_hash", slow_hash)
    with pytest.raises(BusError, match="is bound_expired|is expired"):
        files.get(b, "@w1", fid, native, True)
    assert files.row(b, fid)["state"] == "expired" and files.used_bytes(b) == 0


def test_bound_inbox_survives_a_takeover_of_the_name(bus_with_sessions):
    from agent_bus import ops
    from agent_bus.mcp_server import Server
    b = bus_with_sessions
    old, new = "00000000-0000-4000-8000-00000000000a", "00000000-0000-4000-8000-00000000000b"
    b.add_node("x1", "codex", old, "worker", None)
    ids = [b.add_message("user:finder", "@x1", f"bound {i}", expected_native=f"codex:{old}")["id"] for i in (1, 2)]
    for i in ids:
        b.mark_delivered(i)
    b.set_node("x1", kind="claude", native_id="new-session")
    plain = b.add_message("@boss", "@x1", "for the new owner")["id"]

    s = Server(b, agent="codex")
    s.codex_host_verified, s.codex_thread = True, old
    assert s.me({"me": "@x1"}, reading=True) == f"codex:{old}"
    # Only reads: a tool that changes nodes must not act on another node than the one that the call names.
    b.add_node("cur", "codex", "00000000-0000-4000-8000-00000000000c", "worker", None)
    s.codex_thread = "00000000-0000-4000-8000-00000000000c"
    for name in ("@x1", "@gone"):
        with pytest.raises(BusError, match="is not a codex node"):
            s.call("bus_leave", {"me": name})
    assert b.node("cur") is not None
    s.codex_thread = old
    assert s.call("bus_ack", {"me": "@x1", "message_id": ids[0]})["state"] == "acked"
    assert [m["id"] for m in s.call("bus_inbox", {"me": "@x1", "ack": True})] == [ids[1]]
    assert {b.message(i)["state"] for i in ids} == {"acked"} and b.message(plain)["state"] == "queued"
    # No other session gets them: not the new owner, and not an unverified caller.
    b.db.execute("UPDATE messages SET state='bound_delivered' WHERE id=?", (ids[0],))
    assert [m["id"] for m in ops.inbox(b, "@x1", False, "claude:new-session", True)] == [plain]
    with pytest.raises(BusError):
        ops.ack(b, f"codex:{old}", ids[0], None, True)
    s.codex_host_verified = False
    with pytest.raises(BusError, match="is not a codex node"):
        s.me({"me": "@x1"}, reading=True)

    # The new owner can be a Codex session too: its messages stay unread.
    b.set_node("x1", kind="codex", native_id=new)
    s.codex_host_verified = True
    assert [m["id"] for m in s.call("bus_inbox", {"me": "@x1", "ack": True})] == [ids[0]]
    with pytest.raises(BusError, match=f"not codex:{old}"):
        s.call("bus_ack", {"me": "@x1", "message_id": plain})
    assert b.message(plain)["state"] == "queued"
    s.codex_thread = new
    assert [m["id"] for m in s.call("bus_inbox", {"me": "@x1", "ack": True})] == [plain]

    # A takeover between the address lookup of the call and the read: the old session gets nothing of the new owner.
    b.set_node("x1", native_id=old)
    s.codex_thread = old
    late = []
    real_me = s.me

    def me_then_takeover(args, reading=False):
        address = real_me(args, reading)
        b.set_node("x1", native_id=new)
        late.append(b.add_message("@boss", "@x1", "late")["id"])
        return address
    s.me = me_then_takeover
    assert s.call("bus_inbox", {"me": "@x1", "ack": True}) == []
    assert b.message(late[0])["state"] == "queued"


def test_adopted_codex_alias_reads_its_ordinary_inbox(bus_with_sessions):
    from agent_bus.mcp_server import Server
    b = bus_with_sessions
    b.add_node("al", "codex", "some-alias", "worker", None)
    mids = [b.add_message("@boss", "@al", f"plain {i}")["id"] for i in (1, 2)]
    s = Server(b, agent="codex")
    s.codex_host_verified, s.codex_thread = True, "00000000-0000-4000-8000-00000000000a"
    assert s.call("bus_ack", {"me": "@al", "message_id": mids[0]})["state"] == "acked"
    assert [m["id"] for m in s.call("bus_inbox", {"me": "@al", "ack": True})] == [mids[1]]


def test_every_confirmed_send_refuses_hard_links(bus_with_sessions, outbox, tmp_path):
    b = bus_with_sessions
    allowed, private = tmp_path / "allowed", tmp_path / "private"
    allowed.mkdir()
    private.mkdir()
    (private / "x.txt").write_text("secret", encoding="utf-8")
    os.link(private / "x.txt", allowed / "notes.txt")
    (b.root / "config.json").write_text(json.dumps(
        {"files": {"send_dirs": [str(allowed)], "never_send": [str(private)]}}), encoding="utf-8")
    for kw in ({}, {"approved_real": [Path(os.path.realpath(allowed / "notes.txt"))]}):
        with pytest.raises(BusError, match="hard-linked"):
            macos.send_confirmed(b, [str(allowed / "notes.txt")], "@w1", deliver=outbox, **kw)
    (allowed / "plain.txt").write_text("ok", encoding="utf-8")
    assert macos.send_confirmed(b, [str(allowed / "plain.txt")], "@w1", deliver=outbox)["files"]


@pytest.mark.skipif(os.name == "nt", reason="symlinks need a special right on Windows")
def test_a_folder_that_becomes_a_symlink_is_not_followed(bus_with_sessions, tmp_path, monkeypatch):
    from agent_bus import files
    b = bus_with_sessions
    base = Path(os.path.realpath(tmp_path))
    ok_dir, private = base / "ok", base / "private"
    for d, text in ((ok_dir, "open"), (private, "secret")):
        d.mkdir()
        (d / "doc.txt").write_text(text, encoding="utf-8")
    (b.root / "config.json").write_text(json.dumps({"files": {"never_send": [str(private)]}}), encoding="utf-8")
    doc = ok_dir / "doc.txt"
    fd = files.open_real(doc)
    assert os.read(fd, 10) == b"open"
    os.close(fd)

    def swap():
        ok_dir.rename(base / "moved")
        ok_dir.symlink_to(private)

    def restore():
        ok_dir.unlink()
        (base / "moved").rename(ok_dir)

    real = macos.precheck_paths(b, [str(doc)])
    swap()
    with pytest.raises(BusError, match="cannot send"):
        macos._file_ids(real)
    secret_id = os.stat(doc)
    restore()
    # The identity of the private file was approved, and the folder is swapped again after the checks.
    ids = [(secret_id.st_dev, secret_id.st_ino, secret_id.st_size, secret_id.st_mtime_ns, secret_id.st_ctime_ns)]
    real_snapshot = files._snapshot

    def snapshot(*a):
        swap()
        return real_snapshot(*a)
    monkeypatch.setattr(files, "_snapshot", snapshot)
    with pytest.raises(BusError, match="cannot"):
        macos.send_confirmed(b, [str(doc)], "@w1", deliver=lambda *a: None, approved_real=real, approved_ids=ids)
    assert files.rows(b) == []


def test_slow_batch_does_not_send_a_copy_that_a_sweep_deleted(bus_with_sessions, outbox, tmp_path, monkeypatch):
    from agent_bus import files
    b = bus_with_sessions
    docs = [tmp_path / "a.txt", tmp_path / "b.txt"]
    for d in docs:
        d.write_text(d.name, encoding="utf-8")
    w1 = b.node("w1")
    real_snapshot, n = files._snapshot, []

    def snapshot(*a):
        if n:  # the second file takes longer than keep_tmp
            first = next((b.root / "bound_files").iterdir())
            old = b.now() - b.settings.keep_tmp - 100
            os.utime(first, (old, old))
            files.sweep(b)
        n.append(1)
        return real_snapshot(*a)
    monkeypatch.setattr(files, "_snapshot", snapshot)
    with pytest.raises(BusError, match="send the files again"):
        macos.send_confirmed(b, [str(d) for d in docs], "@w1", deliver=outbox,
                             expected_binding=(w1["kind"], w1["native_id"]))
    assert files.rows(b) == [] and b.inbox("@w1") == []
    assert not list((b.root / "bound_files").iterdir())


@pytest.mark.skipif(os.name == "nt", reason="no host check on Windows")
def test_codex_host_must_hold_the_other_end_of_stdin(tmp_path):
    """A shell command of Codex can exec the MCP server: its parent is Codex too, but it writes its own stdin."""
    import subprocess
    from agent_bus import mcp_server
    root = Path(mcp_server.__file__).parents[1]
    code = "import os; from agent_bus import mcp_server as m; print(m._stdin_from(os.getppid()))"
    kw = {"capture_output": True, "text": True, "cwd": root}
    asks = [sys.executable, "-c", code]
    p = subprocess.Popen(asks, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, cwd=root)
    assert p.stdout.read().strip() == "True"  # this process holds the other end
    p.stdin.close()
    p.stdout.close()
    p.wait()
    (tmp_path / "forged.json").write_text("{}", encoding="utf-8")
    assert subprocess.run(asks, stdin=subprocess.DEVNULL, **kw).stdout.strip() == "False"
    with open(tmp_path / "forged.json", encoding="utf-8") as f:
        assert subprocess.run(asks, stdin=f, **kw).stdout.strip() == "False"
    feeder = subprocess.Popen([sys.executable, "-c", "import time; print('{}', flush=True); time.sleep(30)"],
                              stdout=subprocess.PIPE)
    try:  # a pipe from another command: this process holds the read end, or nothing
        for close in (False, True):
            q = subprocess.Popen(asks, stdin=feeder.stdout, stdout=subprocess.PIPE, text=True, cwd=root)
            if close:
                feeder.stdout.close()
            assert q.communicate(timeout=30)[0].strip() == "False"
    finally:
        feeder.kill()
        feeder.wait()
    exe = tmp_path / "codex"
    for held in (True, False):
        assert mcp_server._codex_mcp_host_verified(
            ppid=7, env={}, pid_exe=lambda pid: str(exe), trusted_codex={os.path.realpath(exe)}, trusted_uv=set(),
            stdin_from=lambda pid: held) is held


def test_plain_copies_wait_outside_the_folder_of_legacy_sweeps(bus_with_sessions, outbox, tmp_path, monkeypatch):
    """A pre-upgrade sweep takes no lock: a copy without a row must not be in files/ until the commit, and then new."""
    from agent_bus import files
    b = bus_with_sessions
    docs = [tmp_path / "a.txt", tmp_path / "b.txt"]
    for d in docs:
        d.write_text(d.name, encoding="utf-8")
    real_check, seen = files._check_room, []
    before: set[str] = set()

    def check_room(bus, size, what, staged=0):
        base = b.root / "files"
        if not b.db.in_transaction:
            assert not base.is_dir() or {d.name for d in base.iterdir()} == before
            for d in (b.root / "bound_files").iterdir() if (b.root / "bound_files").is_dir() else ():
                os.utime(d, (1, 1))  # older than keep_tmp
        return real_check(bus, size, what, staged)
    real_keep = files._keep

    def keep(bus, ids):
        ids = list(ids)
        real_keep(bus, ids)
        seen.append((len(ids), all((b.root / "bound_files" / i).stat().st_mtime > 1000 for i in ids)))
    monkeypatch.setattr(files, "_check_room", check_room)
    monkeypatch.setattr(files, "_keep", keep)
    res = macos.send_confirmed(b, [str(d) for d in docs], "@w1", deliver=outbox)
    assert seen == [(1, True), (2, True), (2, True)]  # each copy step, then the commit
    for f in res["files"]:
        assert (b.root / "files" / f["id"] / f["name"]).is_file()
        assert (b.root / "files" / f["id"]).stat().st_mtime > 1000
    assert not list((b.root / "bound_files").iterdir())

    # A failure after the move of the first copy leaves nothing in either folder.
    before.update(d.name for d in (b.root / "files").iterdir())
    real_insert, n = files._insert, []

    def insert(bus, **r):
        n.append(1)
        if len(n) == 2:
            raise BusError("stop")
        real_insert(bus, **r)
    monkeypatch.setattr(files, "_insert", insert)
    with pytest.raises(BusError, match="stop"):
        macos.send_confirmed(b, [str(d) for d in docs], "@w1", deliver=outbox)
    assert {d.name for d in (b.root / "files").iterdir()} == before and not list((b.root / "bound_files").iterdir())


def test_file_wait_belongs_to_the_verified_session_after_a_takeover(bus_with_sessions):
    from agent_bus.mcp_server import Server
    b = bus_with_sessions
    old, new = "00000000-0000-4000-8000-00000000000a", "00000000-0000-4000-8000-00000000000b"
    b.add_node("x1", "codex", new, "worker", None)
    s = Server(b, agent="codex")
    s.codex_host_verified, s.codex_thread = True, old
    fid = "b" * 12
    b.db.execute("INSERT INTO files (id, name, bytes, sha256, chunks, done, direction, state, sender, recipient, device,"
                 " created_at, updated_at, expires_at) VALUES (?, 'r.txt', 1, '', '[]', 0, 'in', 'receiving', 'd2/@z',"
                 " '@x1', 'd2', ?, ?, ?)", (fid, b.now(), b.now(), b.now() + 1000))
    assert s.call("file_get", {"me": "@x1", "id": fid})["state"] == "receiving"
    assert [w["who"] for w in b.db.execute("SELECT who FROM file_wants")] == [f"codex:{old}"]
    # A joined session that gives its native address waits as its node: its inbox reads that address.
    b.db.execute("DELETE FROM file_wants")
    s.codex_thread = new
    assert s.call("file_get", {"me": f"codex:{new}", "id": fid})["state"] == "receiving"
    assert [w["who"] for w in b.db.execute("SELECT who FROM file_wants")] == ["@x1"]


@pytest.mark.skipif(os.name == "nt", reason="symlinks")
def test_linux_pipe_check_needs_the_write_end(tmp_path):
    from agent_bus import mcp_server
    (tmp_path / "fd").mkdir()
    (tmp_path / "fdinfo").mkdir()
    for fd, target, flags in (("4", "pipe:[7]", "0100000"), ("5", "pipe:[8]", "0100001"), ("6", "pipe:[9]", "02")):
        (tmp_path / "fd" / fd).symlink_to(target)
        (tmp_path / "fdinfo" / fd).write_text(f"pos:\t0\nflags:\t{flags}\nmnt_id:\t1\n", encoding="ascii")
    got = [mcp_server._holds_write_end(tmp_path, f"pipe:[{i}]") for i in (7, 8, 9, 10)]
    assert got == [False, True, True, False]  # only the read end, the write end, both, not open


def test_hook_does_not_claim_a_message_that_a_legacy_process_retries(bus_with_sessions):
    b = bus_with_sessions
    m = b.add_message("@boss", "@w1", "text")
    assert b.claim_attempt(m)
    b.mark_failed_attempt(m["id"], "socket closed")
    m = b.message(m["id"])
    assert m["error"] == "socket closed"
    # The claim of a pre-upgrade process: it does not clear the error.
    cur = b.db.execute("UPDATE messages SET updated_at=?, attempts=attempts+1 WHERE id=? AND state='queued'"
                       " AND attempts=? AND updated_at=?", (b.now(), m["id"], m["attempts"], m["updated_at"]))
    assert cur.rowcount == 1 and b.message(m["id"])["error"] is None
    assert b.claim_hook_messages(["@w1"]) == [] and b.queued_for(["@w1"]) == []
    b.mark_failed_attempt(m["id"], "socket closed")
    assert b.message(m["id"])["error"] == "socket closed"
    assert [x["id"] for x in b.claim_hook_messages(["@w1"])] == [m["id"]]


def test_bound_wake_asks_for_the_ack_of_its_message_only(bus_with_sessions, monkeypatch):
    """A pre-upgrade server acks each message of the address, which another session can have by then."""
    from agent_bus import adapters, delivery
    b, sent = bus_with_sessions, []

    class Adapter:
        def send_native(self, bus, native, text, sender):
            sent.append((native, text))
            return "ok"
    monkeypatch.setattr(adapters, "get", lambda kind: Adapter())
    delivery.deliver_raw(b, "@w1", "secret.txt", "user:finder", msg_id="m123", expected_native="codex:t1")
    native, text = sent[0]
    assert native == "t1" and "secret.txt" not in text
    assert "bus_inbox(ack=true)" not in text and "bus_ack(message_id=m123)" in text


def test_bound_send_refuses_a_session_that_ended(bus_with_sessions, outbox, tmp_path, monkeypatch):
    from agent_bus import delivery
    b = bus_with_sessions
    doc = tmp_path / "a.txt"
    doc.write_text("x", encoding="utf-8")
    w1 = b.node("w1")

    def send():
        return macos.send_confirmed(b, [str(doc)], "@w1", deliver=outbox,
                                    expected_binding=(w1["kind"], w1["native_id"]))
    with monkeypatch.context() as m:  # known dead, before a sweep wrote it
        m.setattr(delivery, "liveness", lambda bus, address: False)
        with pytest.raises(BusError, match="has ended"):
            send()
    b.set_gone("w1", b.now())
    with pytest.raises(BusError, match="has ended"):
        send()
    assert b.db.execute("SELECT COUNT(*) FROM bound_files").fetchone()[0] == 0
    b.set_gone("w1", None)
    assert send()["files"]


def test_rejoin_under_new_name_or_takeover_recovers_queued_bound_messages(bus_with_sessions, alive, outbox, tmp_path):  # noqa: F811
    from agent_bus import delivery
    from agent_bus.store import Bus
    b = bus_with_sessions
    doc = tmp_path / "rejoin.txt"
    doc.write_text("rejoin payload", encoding="utf-8")

    # Simulate an existing DB with the older bound_messages_join trigger to verify Bus() upgrades it automatically.
    b.db.execute("DROP TRIGGER IF EXISTS bound_messages_join")
    b.db.execute(
        "CREATE TRIGGER bound_messages_join AFTER INSERT ON nodes BEGIN "
        "UPDATE messages SET recipient = '@' || NEW.name WHERE recipient = NEW.kind || ':' || NEW.native_id "
        "AND state IN ('bound_queued', 'bound_passive', 'bound_delivered') AND expected_native = recipient; END"
    )
    b2 = Bus(b.root)
    b2.close()

    w1 = b.node("w1")
    w1_native = w1["native_id"]

    def fail_once(bus_arg, recipient, text, sender, **kw):
        raise RuntimeError("transient wake failure")

    r_fail = macos.send_confirmed(b, [str(doc)], "@w1", deliver=fail_once,
                                  expected_binding=(w1["kind"], w1_native))
    mid1 = r_fail["id"]
    assert b.message(mid1)["state"] == "queued"

    # Recipient leaves @w1, multiple sweeps/retries fire while @w1 is absent (must stay queued AND not burn retry budget),
    # and then rejoins as @w1_new.
    b.delete_node("w1", "left")
    for _ in range(b.settings.max_attempts + 2):
        b.db.execute("UPDATE messages SET updated_at=? WHERE id=?", (b.now() - b.settings.retry_after - 5, mid1))
        assert b.queued_for(["@w1"]) == []
        delivery.redeliver(b, b.message(mid1), outbox)
    assert b.message(mid1)["state"] == "queued" and b.message(mid1)["attempts"] == 1
    joined = ops.join(b, {"kind": "codex", "native_id": w1_native, "cwd": str(tmp_path)},
                      name="w1_new", lead="boss", deliver=outbox)
    assert joined["node"]["name"] == "w1_new"
    assert b.message(mid1)["recipient"] == "@w1_new"
    assert b.message(mid1)["state"] == "delivered"

    # Also test takeover (`UPDATE nodes SET kind, native_id`) AND that an active in-flight attempt lease
    # (attempts > 0, error IS NULL) is NOT reset on rejoin, while symlinked bound_files storage is rejected.
    m_inflight = delivery.queue_message(b, "user:finder", "@w1_new", "in flight", expected_native=f"codex:{w1_native}")
    assert b.claim_attempt(m_inflight)
    r_fail2 = macos.send_confirmed(b, [str(doc)], "@w1_new", deliver=fail_once,
                                   expected_binding=("codex", w1_native))
    mid2 = r_fail2["id"]
    assert b.message(mid2)["state"] == "queued"
    b.delete_node("w1_new", "left")
    b.add_node("stale_slot", "claude", "00000000-0000-4000-8000-00000000dead", "worker", "boss")
    alive["stale_slot"] = False
    took = ops.join(b, {"kind": "codex", "native_id": w1_native, "cwd": str(tmp_path)},
                    name="stale_slot", lead="boss", take_over=True, deliver=outbox)
    assert took["took_over"] is True
    assert b.message(mid2)["recipient"] == "@stale_slot"
    assert b.message(mid2)["state"] == "delivered"
    # Active in-flight attempt kept attempts==1 and error is None (not double-delivered by flush_inbox!).
    assert b.message(m_inflight["id"])["recipient"] == "@stale_slot"
    assert b.message(m_inflight["id"])["attempts"] == 1 and b.message(m_inflight["id"])["error"] is None
    assert b.message(m_inflight["id"])["state"] == "queued"

    if os.name != "nt":
        from agent_bus import files
        ext = tmp_path / "ext_victim"
        victim_hex = ext / ("a" * 12)
        victim_hex.mkdir(parents=True)
        victim_file = victim_hex / "keep.txt"
        victim_file.write_text("keep", encoding="utf-8")
        old_ts = b.now() - b.settings.keep_tmp - 100
        os.utime(victim_hex, (old_ts, old_ts))
        bf_dir = b.root / files.BOUND_DIR
        moved_bf = tmp_path / "orig_bound_files"
        bf_dir.rename(moved_bf)
        bf_dir.symlink_to(ext)
        try:
            files.sweep(b)
            assert victim_file.exists()  # sweep never followed symlinked bound_files
            with pytest.raises(BusError, match="symlinked"):
                macos.send_confirmed(b, [str(doc)], "@stale_slot", deliver=outbox, expected_binding=("codex", w1_native))
        finally:
            bf_dir.unlink()
            moved_bf.rename(bf_dir)


def test_file_get_rejects_row_replacement_during_hash(bus_with_sessions, outbox, tmp_path, monkeypatch):
    from agent_bus import files
    b = bus_with_sessions
    doc = tmp_path / "swap_during_hash.txt"
    doc.write_text("original content", encoding="utf-8")
    w1 = b.node("w1")
    macos.send_confirmed(b, [str(doc)], "@w1", deliver=outbox, expected_binding=(w1["kind"], w1["native_id"]))
    frow = b.db.execute("SELECT * FROM bound_files").fetchone()
    fid = frow["id"]

    real_hash = files._hash

    def replace_row_during_hash(path):
        digest = real_hash(path)
        now = b.now()
        # Simulate sweep deleting the expired bound row and an inbound remote offer reusing the same file_id.
        b.db.execute("DELETE FROM bound_files WHERE id=?", (fid,))
        b.db.execute(
            "INSERT INTO files (id, name, bytes, sha256, chunks, done, direction, state, sender, recipient, device,"
            " created_at, updated_at, expires_at) VALUES (?, 'replacement.txt', 5, ?, '[]', 1, 'in', 'ready',"
            " 'd2/@other', '@w1', 'd2', ?, ?, ?)",
            (fid, "f" * 64, now + 1, now + 1, now + 1000),
        )
        return digest

    monkeypatch.setattr(files, "_hash", replace_row_during_hash)
    with pytest.raises(BusError, match="was replaced while reading"):
        files.get(b, "@w1", fid, verified_native=f"{w1['kind']}:{w1['native_id']}", require_verified=True)
    # Replacement row must NOT be marked fetched and must NOT send a false receipt.
    assert files.row(b, fid)["state"] == "ready"
    assert b.db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0] == 0


def test_mcp_read_rejects_host_session_switch_during_sweep(bus_with_sessions, outbox, tmp_path, monkeypatch):
    from agent_bus import delivery, mcp_server
    from agent_bus.mcp_server import Server
    b = bus_with_sessions
    monkeypatch.setattr(delivery, "liveness", lambda bus_arg, addr: True)
    proj = Path(b.node("boss")["cwd"])
    ops.join(b, ident("claude", "sid-old", cwd=str(proj)), "c_old", lead="boss", deliver=lambda *a: None)
    doc = tmp_path / "for_boss.txt"
    doc.write_text("secret for boss session", encoding="utf-8")
    r_new = macos.send_confirmed(b, [str(doc)], "@boss", deliver=outbox, expected_binding=("claude", "s1"))

    s = Server(b, agent="claude")
    cur_native = ["claude:sid-old"]
    monkeypatch.setattr(s, "verified_native", lambda: cur_native[0])
    monkeypatch.setattr(s, "me", lambda args, reading=False: "@c_old")
    monkeypatch.setattr(mcp_server, "maybe_sweep", lambda *a, **k: cur_native.__setitem__(0, "claude:s1"))

    with pytest.raises(BusError, match="host session changed"):
        s.call("bus_inbox", {"ack": True})
    # @boss's bound message must remain unacked!
    assert b.message(r_new["id"])["state"] != "acked"

    # Also test a session switch occurring AFTER maybe_sweep (inside lock acquisition / before commit)
    # and during file_get hashing before fetched receipt commit.
    cur_native[0] = "claude:sid-old"
    monkeypatch.setattr(mcp_server, "maybe_sweep", lambda *a, **k: None)
    orig_inbox = ops.inbox
    monkeypatch.setattr(ops, "inbox", lambda *a, **k: (cur_native.__setitem__(0, "claude:s1"), orig_inbox(*a, **k))[1])
    with pytest.raises(BusError, match="host session changed"):
        s.call("bus_inbox", {"ack": True})
    assert b.message(r_new["id"])["state"] != "acked"
    monkeypatch.setattr(ops, "inbox", orig_inbox)

    # Incoming remote file: session switch during hash must NOT mark fetched or enqueue a fetched receipt.
    from agent_bus import files
    in_id = "c" * 12
    in_dir = files.folder(b, in_id)
    in_dir.mkdir(parents=True, exist_ok=True)
    in_file = in_dir / "remote.txt"
    in_file.write_text("remote bytes", encoding="utf-8")
    digest = files._hash(in_file)
    now = b.now()
    b.db.execute(
        "INSERT INTO files (id, name, bytes, sha256, chunks, done, direction, state, sender, recipient, device,"
        " created_at, updated_at, expires_at) VALUES (?, 'remote.txt', 12, ?, '[]', 1, 'in', 'ready',"
        " 'd2/@peer', '@c_old', 'd2', ?, ?, ?)",
        (in_id, digest, now, now, now + 1000),
    )
    cur_native[0] = "claude:sid-old"
    real_hash = files._hash
    monkeypatch.setattr(files, "_hash", lambda p: (cur_native.__setitem__(0, "claude:s1"), real_hash(p))[1])
    with pytest.raises(BusError, match="host session changed"):
        s.call("file_get", {"id": in_id})
    assert files.row(b, in_id)["state"] == "ready"
    assert b.db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0] == 0

    # When full verification outside tx returns None (e.g. another process opened an agy lock without flock),
    # ordinary unbound reads must still succeed even if the fast in-tx check sees a lock holder, while bound
    # messages stay hidden.
    s_agy = Server(b, agent="agy")
    monkeypatch.setattr(s_agy, "verified_native", lambda: None)
    monkeypatch.setattr(s_agy, "_verified_native_in_tx", lambda: "agy:11111111-2222-4333-8444-555555555555")
    monkeypatch.setattr(s_agy, "me", lambda args, reading=False: "@boss")
    b.add_message("@w1", "@boss", "unbound ordinary ping")
    got_unbound = s_agy.call("bus_inbox", {"ack": False})
    assert any("unbound ordinary ping" in m["body"] for m in got_unbound)
    assert all(m["id"] != r_new["id"] for m in got_unbound)


def test_bound_send_rejects_agy_host_becoming_shared_during_staging(bus_with_sessions, outbox, tmp_path, monkeypatch):
    from agent_bus import files, mcp_server
    b = bus_with_sessions
    proj = Path(b.node("boss")["cwd"])
    conv = "11111111-2222-4333-8444-555555555555"
    ops.join(b, ident("agy", conv, cwd=str(proj)), "agy_solo", lead="boss", deliver=lambda *a: None)
    doc = tmp_path / "big.txt"
    doc.write_text("payload", encoding="utf-8")

    shared = [False]
    monkeypatch.setattr(mcp_server, "agy_host_is_shared", lambda bus_arg, c: shared[0])
    real_snapshot = files._snapshot

    def snapshot_then_share(*a, **k):
        res = real_snapshot(*a, **k)
        shared[0] = True  # second conversation opens on the same agy host during file copy
        return res

    monkeypatch.setattr(files, "_snapshot", snapshot_then_share)
    with pytest.raises(BusError, match="shared agy host"):
        macos.send_confirmed(b, [str(doc)], "@agy_solo", deliver=outbox, expected_binding=("agy", conv))
    assert b.db.execute("SELECT COUNT(*) FROM bound_files").fetchone()[0] == 0

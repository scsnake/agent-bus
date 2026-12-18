"""Cross-device Phase 3 tests (DESIGN.md 9.4, 9.8 Phase 3):
- `agent_bus/crypto.py`: `age` CLI wrapper, key parsing/generation, payload-only encryption, downgrade refusal
- `agent_bus/relay/folder.py`: Pathway C sync-folder relay with two daemons on one local folder:
  - partial trailing lines (no newline)
  - day files arriving out of order
  - conflict copies ignored by relay and reported/selectively cleaned by `bus gc`
  - updates + 512 KB blob while creator is offline
  - own-file lifecycle cleanup (all-acked closed day, >7 days expiry, never deleting peer files)
  - `remote init --pathway folder` overlap guard, `doctor` checks, and `bus status` peer metrics
"""
import hashlib
import json
import os
import stat
from pathlib import Path

import pytest

from agent_bus import cli, crypto, daemon, doctor, ops, oslayer, remote, sweep, sync
from agent_bus.envelope import make_envelope
from agent_bus.relay.base import RelayOffline
from agent_bus.relay.folder import FolderRelay, find_conflict_copies
from agent_bus.store import Bus, BusError, Settings

SAMPLE_PUB = "age1ql3z7hjy54pw3hyww5ayyfg7zqgvc7w3j2elw8zmrj2kg5sfn9aqmcac8p"
SAMPLE_SEC = "AGE-SECRET-KEY-1QYQSGZ7U2V6R9X4K8M2N5P7T3W1Z6C8V4B2N9M5K7J3H1G6F4D2S8A0"
SAMPLE_KEY_TEXT = f"# created: 2026-12-18T00:00:00Z\n# public key: {SAMPLE_PUB}\n{SAMPLE_SEC}\n"


class FakeClock:
    def __init__(self, t: float = 1_797_600_000.0):  # 2026-12-18T13:20:00Z
        self.t = t

    def __call__(self) -> float:
        return self.t

    def advance(self, dt: float) -> float:
        self.t += dt
        return self.t


class DeliveryRecorder:
    def __init__(self):
        self.sent: list[tuple[str, str]] = []

    def __call__(self, recipient, body, sender):
        self.sent.append((recipient, body))
        return "recorded"


class MockAgeRunner:
    """Deterministic fake `age` / `age-keygen` runner (XOR + header + HMAC-like tag) so tests run without `age` installed."""

    MAGIC = b"MOCK-AGE-V1:"

    def __init__(self, secret: bytes = b"team-shared-key"):
        self.secret = secret
        self.calls: list[list[str]] = []

    def _xor(self, data: bytes) -> bytes:
        k = hashlib.sha256(self.secret).digest()
        return bytes(b ^ k[i % len(k)] for i, b in enumerate(data))

    def __call__(self, cmd: list[str], stdin_bytes: bytes | None, timeout: float):
        self.calls.append(list(cmd))
        exe = Path(cmd[0]).name
        if "keygen" in exe:
            return 0, SAMPLE_KEY_TEXT.encode("utf-8"), b""
        if "-d" in cmd:
            if not stdin_bytes or not stdin_bytes.startswith(self.MAGIC):
                return 1, b"", b"age: error: not an age ciphertext\n"
            body = stdin_bytes[len(self.MAGIC):]
            if len(body) < 32:
                return 1, b"", b"age: error: truncated\n"
            tag, ct = body[:32], body[32:]
            plain = self._xor(ct)
            want = hashlib.sha256(self.secret + plain).digest()
            if tag != want:
                return 1, b"", b"age: error: wrong key or tampered\n"
            return 0, plain, b""
        # encrypt
        assert "-r" in cmd, cmd
        plain = stdin_bytes or b""
        tag = hashlib.sha256(self.secret + plain).digest()
        return 0, self.MAGIC + tag + self._xor(plain), b""


def _write_key(path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    oslayer.write_private(path, SAMPLE_KEY_TEXT)
    return path


def _make_folder_bus(root: Path, device_id: str, shared: Path, clock: FakeClock,
                     cipher=None, encrypt: bool = True, age_key: Path | None = None,
                     allow_devices=None) -> tuple[Bus, FolderRelay]:
    plan = remote.plan_init(
        root, pathway="folder", device_id=device_id, folder_path=str(shared),
        encrypt=encrypt, age_key=str(age_key) if age_key else None,
        allow_devices=allow_devices,
    )
    remote.apply_init(plan)
    b = Bus(root=root, settings=Settings.load(root), now=clock)
    rel = FolderRelay(folder=shared, device_id=device_id, cipher=cipher if encrypt else None, now=clock)
    return b, rel


# ---------- 1. crypto.py (`age` encryption & downgrade protection) ----------

def test_p3_crypto_age_keygen_encrypt_decrypt_and_downgrade_refusal(tmp_path):
    runner = MockAgeRunner()
    kp = tmp_path / "keys" / "relay.age.key"
    info = crypto.generate_key(kp, runner=runner, which=lambda n: f"/usr/bin/{n}")
    assert info["created"] is True and info["recipient"] == SAMPLE_PUB
    if not oslayer.IS_WINDOWS:
        assert stat.S_IMODE(kp.stat().st_mode) == 0o600
    # Second call preserves existing key
    assert crypto.generate_key(kp, runner=runner, which=lambda n: f"/usr/bin/{n}")["created"] is False

    c = crypto.AgeCrypto.from_key_file(kp, runner=runner, which=lambda n: f"/usr/bin/{n}")
    env = make_envelope(
        kind="message", from_device="laptop", to_device="server",
        sender="laptop/@lead", recipient="server/@w",
        payload={"text": "super-secret-body"}, ttl_sec=600,
    )
    enc = c.encrypt_envelope(env)
    # Routing fields stay plain text; payload is encrypted
    assert enc["id"] == env["id"] and enc["from_device"] == "laptop" and enc["to_device"] == "server"
    assert enc["kind"] == "message" and enc["payload"]["_enc"] == "age"
    assert "super-secret-body" not in json.dumps(enc)
    # Secret key and plaintext never appear in CLI argv
    for call in runner.calls:
        assert SAMPLE_SEC not in " ".join(call)
        assert "super-secret-body" not in " ".join(call)

    dec = c.decrypt_envelope(enc)
    assert dec == env

    # Refuses plaintext downgrade when encryption is enabled
    with pytest.raises(BusError, match="unencrypted"):
        c.decrypt_envelope(env)

    # Refuses wrong key / tampered ciphertext
    wrong = crypto.AgeCrypto.from_key_file(kp, runner=MockAgeRunner(secret=b"wrong-key"), which=lambda n: f"/usr/bin/{n}")
    with pytest.raises(BusError, match="decrypt failed"):
        wrong.decrypt_envelope(enc)

    # Bad key file rejected
    bad_kp = tmp_path / "bad.key"
    bad_kp.write_text("not a key\n", encoding="utf-8")
    with pytest.raises(BusError, match="AGE-SECRET-KEY"):
        crypto.parse_key_file(bad_kp)

    # Generating a key inside an existing shared directory preserves that directory's permissions (0o755)
    if not oslayer.IS_WINDOWS:
        shared_dir = tmp_path / "existing-dir"
        shared_dir.mkdir()
        os.chmod(shared_dir, 0o755)
        kp2 = shared_dir / "team.age.key"
        crypto.generate_key(kp2, runner=runner, which=lambda n: f"/usr/bin/{n}")
        assert stat.S_IMODE(shared_dir.stat().st_mode) == 0o755
        assert stat.S_IMODE(kp2.stat().st_mode) == 0o600


# ---------- 2. Encrypted sync folder end-to-end: offline creator + 512 KB blob + privacy check ----------

def test_p3_folder_encrypted_offline_creator_and_512kb_blob(tmp_path):
    shared = tmp_path / "synced"
    shared.mkdir()
    clk = FakeClock()
    key = _write_key(tmp_path / "team.age.key")
    runner = MockAgeRunner()
    cipher = crypto.AgeCrypto.from_key_file(key, runner=runner, which=lambda n: f"/usr/bin/{n}")

    del_l, del_s = DeliveryRecorder(), DeliveryRecorder()
    bus_l, rel_l = _make_folder_bus(tmp_path / "laptop", "laptop", shared, clk, cipher=cipher, encrypt=True, age_key=key)
    bus_s, rel_s = _make_folder_bus(tmp_path / "server", "server", shared, clk, cipher=cipher, encrypt=True, age_key=key)
    try:
        bus_l.add_node("lead", "claude", "sid-l", "orchestrator", None, cwd="/private/laptop-secret-dir")
        bus_s.add_node("worker", "codex", "tid-s", "worker", None, cwd="/private/server-secret-dir")

        # 1. Laptop creates task (creator authority = laptop, no hub!)
        created = ops.create_task(bus_l, "@lead", "server/@worker", "analyze", body="CONFIDENTIAL-PROMPT-123", deliver=del_l)
        assert created["task"]["global_id"] == "laptop/1" and created["task"]["authority"] == "laptop"

        # Laptop flushes to shared folder & publishes encrypted presence, then GOES OFFLINE
        r_l1 = daemon.run_once(bus_l, rel_l, deliver=del_l, relay_name="folder", state_fn=lambda n: "live")
        assert r_l1["flushed"]["sent"] == 2  # task_sync + wake message

        # 2. While laptop is OFFLINE, server pulls, claims, updates running, and finishes with 512 KB report blob!
        r_s1 = daemon.run_once(bus_s, rel_s, deliver=del_s, relay_name="folder", state_fn=lambda n: "live")
        assert r_s1["pulled"]["applied"] == 2
        assert any("@worker" == addr and "laptop/1" in txt for addr, txt in del_s.sent)

        ops.claim_task(bus_s, "@worker", "laptop/1")
        ops.update_task(bus_s, "@worker", "laptop/1", "running", note="step 1")
        big_report = "TOP-SECRET-REPORT-LINE\n" * 22_000  # ~506 KB
        ops.update_task(bus_s, "@worker", "laptop/1", "done", note="finished offline", report=big_report)
        r_s2 = daemon.run_once(bus_s, rel_s, deliver=del_s, relay_name="folder", state_fn=lambda n: "live")
        assert r_s2["flushed"]["sent"] == 3

        # 3. Verify privacy on disk in shared folder: NO plaintext body, report, or private cwd paths!
        all_shared_bytes = b"".join(p.read_bytes() for p in shared.rglob("*") if p.is_file())
        assert b"CONFIDENTIAL-PROMPT-123" not in all_shared_bytes
        assert b"TOP-SECRET-REPORT-LINE" not in all_shared_bytes
        assert b"laptop-secret-dir" not in all_shared_bytes
        assert b"server-secret-dir" not in all_shared_bytes
        # Routing metadata IS present in plain text
        assert b'"from_device":"laptop"' in all_shared_bytes
        assert b'"to_device":"server"' in all_shared_bytes

        # 4. Laptop comes back online, pulls all 3 queued requests + 512 KB encrypted blob -> completes cleanly!
        r_l2 = daemon.run_once(bus_l, rel_l, deliver=del_l, relay_name="folder", state_fn=lambda n: "live")
        assert r_l2["pulled"]["applied"] == 3
        t1 = bus_l.task(1)
        assert t1["state"] == "done" and t1["note"] == "finished offline"
        assert t1["report_path"] and Path(t1["report_path"]).read_text(encoding="utf-8") == big_report
        assert any("@lead" == addr and "finished offline" in txt for addr, txt in del_l.sent)

        # Presence decrypted properly on laptop
        rem = bus_l.remote_sessions_list()
        assert any(r["device"] == "server" and r["cwd"] == "/private/server-secret-dir" for r in rem)

        # `bus status` reports peer metrics (3 queued task_sync replies before next flush, then 0 after flush)
        st = ops.status(bus_l)
        assert "peers" in st and "server" in st["peers"] and st["peers"]["server"]["queued"] == 3
        daemon.run_once(bus_l, rel_l, deliver=del_l, relay_name="folder", state_fn=lambda n: "live")
        assert ops.status(bus_l)["peers"]["server"]["queued"] == 0
    finally:
        bus_l.close()
        bus_s.close()


# ---------- 3. Partial lines, out-of-order day files, downgrade/spoof rejection ----------

def test_p3_folder_partial_lines_out_of_order_days_and_security(tmp_path):
    shared = tmp_path / "synced"
    shared.mkdir()
    clk = FakeClock()
    key = _write_key(tmp_path / "team.age.key")
    cipher = crypto.AgeCrypto.from_key_file(key, runner=MockAgeRunner(), which=lambda n: f"/usr/bin/{n}")

    del_l = DeliveryRecorder()
    bus_l, rel_l = _make_folder_bus(tmp_path / "laptop", "laptop", shared, clk, cipher=cipher, encrypt=True, age_key=key)
    try:
        bus_l.add_node("lead", "claude", "sid-l", "orchestrator", None)
        peer_dir = shared / "outbox" / "server"
        peer_dir.mkdir(parents=True)

        # 1. Partial line with NO trailing newline is skipped and cursor stays at 0
        e1 = cipher.encrypt_envelope(make_envelope(
            kind="message", from_device="server", to_device="laptop",
            sender="server/@w", recipient="laptop/@lead", payload={"text": "part-complete"}, ttl_sec=600,
        ))
        line1 = (json.dumps(e1, separators=(",", ":")) + "\n").encode("utf-8")
        day_new = peer_dir / "20261218.jsonl"
        day_new.write_bytes(line1[:30])  # partial!

        r1 = sync.pull_and_apply(bus_l, rel_l, deliver=del_l, relay_name="folder")
        assert r1["applied"] == 0 and del_l.sent == []

        # Sync completes line1 (with newline) -> now read & delivered!
        with open(day_new, "ab") as fh:
            fh.write(line1[30:])
        r2 = sync.pull_and_apply(bus_l, rel_l, deliver=del_l, relay_name="folder")
        assert r2["applied"] == 1 and "part-complete" in del_l.sent[0][1]

        # 2. Earlier day file `20261217.jsonl` arrives AFTER `20261218.jsonl` was already read!
        e_old = cipher.encrypt_envelope(make_envelope(
            kind="message", from_device="server", to_device="laptop",
            sender="server/@w", recipient="laptop/@lead", payload={"text": "late-yesterday"}, ttl_sec=600,
        ))
        (peer_dir / "20261217.jsonl").write_bytes((json.dumps(e_old, separators=(",", ":")) + "\n").encode("utf-8"))
        r3 = sync.pull_and_apply(bus_l, rel_l, deliver=del_l, relay_name="folder")
        assert r3["applied"] == 1 and any("late-yesterday" in txt for _, txt in del_l.sent)

        # 3. Unencrypted downgrade + spoofed from_device in same file are rejected without blocking valid line after them!
        plain_downgrade = make_envelope(
            kind="message", from_device="server", to_device="laptop",
            sender="server/@w", recipient="laptop/@lead", payload={"text": "downgrade"}, ttl_sec=600,
        )
        spoofed_peer = cipher.encrypt_envelope(make_envelope(
            kind="message", from_device="other", to_device="laptop",
            sender="other/@x", recipient="laptop/@lead", payload={"text": "spoofed"}, ttl_sec=600,
        ))
        good_after = cipher.encrypt_envelope(make_envelope(
            kind="message", from_device="server", to_device="laptop",
            sender="server/@w", recipient="laptop/@lead", payload={"text": "good-after-bad"}, ttl_sec=600,
        ))
        with open(day_new, "ab") as fh:
            for obj in (plain_downgrade, spoofed_peer, good_after):
                fh.write((json.dumps(obj, separators=(",", ":")) + "\n").encode("utf-8"))

        r4 = sync.pull_and_apply(bus_l, rel_l, deliver=del_l, relay_name="folder")
        assert r4["rejected"] == 2 and r4["applied"] == 1
        texts = [t for _, t in del_l.sent]
        assert any("good-after-bad" in t for t in texts)
        assert not any("downgrade" in t or "spoofed" in t for t in texts)

        # 4. Transient age timeout raises RelayOffline (cursor preserved, NOT acked), then succeeds when age returns!
        e_retry = cipher.encrypt_envelope(make_envelope(
            kind="message", from_device="server", to_device="laptop",
            sender="server/@w", recipient="laptop/@lead", payload={"text": "after-timeout"}, ttl_sec=600,
        ))
        with open(day_new, "ab") as fh:
            fh.write((json.dumps(e_retry, separators=(",", ":")) + "\n").encode("utf-8"))

        def _timeout_runner(cmd, stdin_bytes, timeout):
            raise TimeoutError("age hung")

        # Also test subprocess.TimeoutExpired specifically via OSError/TimeoutExpired
        import subprocess
        def _sub_timeout(cmd, stdin_bytes, timeout):
            raise subprocess.TimeoutExpired(cmd, timeout)

        rel_l.cipher = crypto.AgeCrypto.from_key_file(key, runner=_sub_timeout, which=lambda n: f"/usr/bin/{n}")
        r_off = sync.pull_and_apply(bus_l, rel_l, deliver=del_l, relay_name="folder")
        assert r_off["offline"] is True and r_off["rejected"] == 0 and r_off["applied"] == 0
        # Restore working cipher -> message is now delivered!
        rel_l.cipher = cipher
        r_ok = sync.pull_and_apply(bus_l, rel_l, deliver=del_l, relay_name="folder")
        assert r_ok["offline"] is False and r_ok["applied"] == 1
        assert any("after-timeout" in t for _, t in del_l.sent)
    finally:
        bus_l.close()


# ---------- 4. Conflict copies, bus gc, and own-file lifecycle cleanup ----------

def test_p3_conflict_copies_gc_and_own_file_cleanup(tmp_path):
    shared = tmp_path / "synced"
    shared.mkdir()
    clk = FakeClock()  # 2026-12-18

    bus_l, rel_l = _make_folder_bus(tmp_path / "laptop", "laptop", shared, clk, encrypt=False)
    bus_s, rel_s = _make_folder_bus(tmp_path / "server", "server", shared, clk, encrypt=False)
    try:
        # 1. Conflict copies in own and peer dirs (including prefix-colliding peer `laptop-work`)
        c_mine = shared / "outbox" / "laptop" / "20261218 (conflicted copy).jsonl"
        c_mine_pres = shared / "presence" / "laptop.sync-conflict-20261218.json"
        c_peer = shared / "outbox" / "server" / "20261218 (1).jsonl"
        c_peer_prefix = shared / "presence" / "laptop-work.sync-conflict-20261218.json"
        for p in (c_mine, c_mine_pres, c_peer, c_peer_prefix):
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text('{"bad": true}\n', encoding="utf-8")

        # Relay ignores conflict copies
        assert rel_l.pull()[0] == [] and rel_l.list_presence() == {}
        found = find_conflict_copies(shared, my_device="laptop")
        assert len(found) == 4

        # `bus gc` dry run lists all 4, deletes NONE
        dry = sweep.gc(bus_l, apply=False)
        assert len(dry) == 4 and all(p.exists() for p in (c_mine, c_mine_pres, c_peer, c_peer_prefix))

        # `bus gc --apply` deletes ONLY laptop's own copies, NEVER server's or laptop-work's peer files!
        applied = sweep.gc(bus_l, apply=True)
        assert not c_mine.exists() and not c_mine_pres.exists()
        assert c_peer.exists() and c_peer_prefix.exists()
        assert ("conflict_copy_peer", "outbox/server/20261218 (1).jsonl") in applied
        assert ("conflict_copy_peer", "presence/laptop-work.sync-conflict-20261218.json") in applied

        # 2. Own-file lifecycle cleanup (closed day all-acked, >7d expired, never touches peer files)
        # Day 1 (20261218): laptop sends 1 env + blob; server pulls & acks it
        blob_data = b"day1-blob"
        sha1 = hashlib.sha256(blob_data).hexdigest()
        rel_l.put_blob(sha1, blob_data)
        env1 = make_envelope(
            kind="message", from_device="laptop", to_device="server",
            sender="laptop/@a", recipient="server/@b", payload={"text": "acked-day"},
            ttl_sec=600, blob={"sha256": sha1, "bytes": len(blob_data)},
        )
        rel_l.push(env1)
        pulled, _ = rel_s.pull()
        assert len(pulled) == 1
        rel_s.ack([env1["id"]])

        # Server also has its own day file on 20261218
        env_s = make_envelope(
            kind="message", from_device="server", to_device="laptop",
            sender="server/@b", recipient="laptop/@a", payload={"text": "peer-owned"}, ttl_sec=600,
        )
        rel_s.push(env_s)

        # Day 2 (20261219): laptop sends unacked env2 -> push's automatic maybe_cleanup deletes closed all-acked day 1!
        clk.advance(86400)
        env2 = make_envelope(
            kind="message", from_device="laptop", to_device="server",
            sender="laptop/@a", recipient="server/@b", payload={"text": "unacked-day2"}, ttl_sec=600,
        )
        rel_l.push(env2)
        assert not (shared / "outbox" / "laptop" / "20261218.jsonl").exists()
        assert (shared / "outbox" / "laptop" / "20261219.jsonl").exists()
        # Explicit cleanup with blob_grace=0 removes the now-unreferenced day1 blob
        c1 = rel_l.cleanup_own_files(blob_grace=0.0)
        assert c1["blobs"] == 1
        # Server's own file was NEVER deleted by laptop!
        assert (shared / "outbox" / "server" / "20261218.jsonl").exists()

        # Advance 9 days -> unacked 20261219 file & old own acks expire (> 7 days)
        rel_l.ack(["some-old-id"])
        clk.advance(9 * 86400)
        c2 = rel_l.cleanup_own_files(blob_grace=0.0)
        assert c2["outbox"] == 1 and c2["acks"] == 1
        assert not (shared / "outbox" / "laptop" / "20261219.jsonl").exists()
        # Server's file is STILL untouched by laptop!
        assert (shared / "outbox" / "server" / "20261218.jsonl").exists()

        # 3. Interrupted/partial tail recovery before append & unreadable outbox preserves blobs
        out_file = shared / "outbox" / "laptop" / "20261228.jsonl"
        out_file.parent.mkdir(parents=True, exist_ok=True)
        out_file.write_bytes(b'{"corrupt-partial-tail": ')
        blob_keep = b"must-keep-blob"
        sha_keep = hashlib.sha256(blob_keep).hexdigest()
        rel_l.put_blob(sha_keep, blob_keep)
        env3 = make_envelope(
            kind="message", from_device="laptop", to_device="server",
            sender="laptop/@a", recipient="server/@b", payload={"text": "recovered-append"},
            ttl_sec=600, blob={"sha256": sha_keep, "bytes": len(blob_keep)},
        )
        rel_l.push(env3)
        # File starts cleanly with env3 (partial tail truncated before append)
        lines = out_file.read_bytes().splitlines()
        assert len(lines) == 1 and json.loads(lines[0])["id"] == env3["id"]
        # If outbox file cannot be read during cleanup, blobs MUST NOT be deleted
        if not oslayer.IS_WINDOWS:
            os.chmod(out_file, 0o000)
            try:
                c3 = rel_l.cleanup_own_files(blob_grace=0.0)
                assert c3["blobs"] == 0 and (shared / "blobs" / "laptop" / f"{sha_keep}.bin").exists()
            finally:
                os.chmod(out_file, 0o600)
    finally:
        bus_l.close()
        bus_s.close()


# ---------- 5. Overlap guard, doctor checks, and offline/unmounted folder ----------

def test_p3_remote_init_overlap_doctor_and_unmounted_folder(tmp_path, monkeypatch):
    bus_root = tmp_path / "bus"
    shared = tmp_path / "synced"
    shared.mkdir()

    # Refuses bus_dir overlapping sync folder (Rule 6: never put SQLite in a synced folder!)
    with pytest.raises(BusError, match="overlap"):
        remote.plan_init(bus_root, pathway="folder", device_id="laptop", folder_path=str(bus_root), encrypt=False)
    with pytest.raises(BusError, match="overlap"):
        remote.plan_init(bus_root, pathway="folder", device_id="laptop", folder_path=str(tmp_path), encrypt=False)
    # Refuses --age-key inside the synced folder (never upload private decryption key to cloud!)
    with pytest.raises(BusError, match="inside the synced folder"):
        remote.plan_init(bus_root, pathway="folder", device_id="laptop", folder_path=str(shared),
                         encrypt=True, age_key=str(shared / "relay.age.key"))

    # Default encrypt=True for folder pathway
    p_def = remote.plan_init(bus_root, pathway="folder", device_id="laptop", folder_path=str(shared))
    assert p_def["config"]["relay"]["encrypt"] is True and p_def["age_key"]

    # Configure with pre-existing mode-600 key and test doctor
    key = _write_key(bus_root / "relay.age.key")
    plan = remote.plan_init(bus_root, pathway="folder", device_id="laptop", folder_path=str(shared),
                            encrypt=True, age_key=str(key))
    remote.apply_init(plan)
    Bus(root=bus_root).close()

    monkeypatch.setattr(oslayer, "which", lambda name: str(tmp_path / name) if name == "age" else name)
    from agent_bus import servers as mod_servers
    monkeypatch.setattr(mod_servers, "mcp_servers", lambda now=None: [])
    fake_runner = lambda cmd, timeout=15: (1, "")

    r_ok = doctor.run(bus_root, runner=fake_runner, home=tmp_path / "home")
    by = {c["check"]: c for c in r_ok["checks"]}
    assert r_ok["ok"] is True
    assert by["sync folder"]["ok"] is True
    assert by["sync conflicts"]["ok"] is True
    assert by["age cli"]["ok"] is True
    assert by["age key"]["ok"] is True

    # Loose age key permissions fail doctor on POSIX
    if not oslayer.IS_WINDOWS:
        os.chmod(key, 0o644)
        r_bad = doctor.run(bus_root, runner=fake_runner, home=tmp_path / "home")
        assert {c["check"]: c for c in r_bad["checks"]}["age key"]["ok"] is False
        os.chmod(key, 0o600)

    # Unmounted / missing folder raises RelayOffline gracefully
    rel_missing = FolderRelay(folder=tmp_path / "unmounted", device_id="laptop")
    with pytest.raises(RelayOffline):
        rel_missing.pull()

    # Fresh-process import order check: no circular imports between remote, crypto, and relay
    import subprocess
    import sys
    for mod in ("agent_bus.crypto", "agent_bus.remote", "agent_bus.relay.folder", "agent_bus.daemon"):
        r = subprocess.run([sys.executable, "-c", f"import {mod}"], capture_output=True, text=True, timeout=15)
        assert r.returncode == 0, f"import {mod} failed: {r.stderr}"

"""Cross-device Phase 1 tests: envelopes, FakeRelay, authority/mirror tasks, blobs, clock skew, presence (DESIGN.md 9.8)."""
import hashlib
import json
from pathlib import Path

import pytest

from agent_bus import address, envelope, sync
from agent_bus.relay import FakeHub
from agent_bus.store import MAX_REPORT_CHARS, Bus, BusError, Settings
from agent_bus.sweep import sweep


class Clock:
    def __init__(self, start=1_700_000_000.0):
        self.t = float(start)

    def __call__(self):
        return self.t

    def advance(self, seconds: float):
        self.t += seconds


class Recorder:
    def __init__(self):
        self.sent = []

    def __call__(self, recipient, body, sender):
        self.sent.append((recipient, body, sender))
        return "ok"


def make_device(tmp_path: Path, device_id: str, clock: Clock, cross_device: bool = True, **extra) -> Bus:
    root = tmp_path / device_id
    root.mkdir(parents=True, exist_ok=True)
    cfg = {"settings": {"device_id": device_id, "cross_device": cross_device, **extra}}
    (root / "config.json").write_text(json.dumps(cfg), encoding="utf-8")
    return Bus(root=root, now=clock)


# --- xd1: addresses, default-off gate, envelope and blob validation ---

def test_xd1_address_default_off_and_envelope_validation(tmp_path):
    assert Settings().cross_device is False
    # Local parse_address refuses device prefixes by default.
    with pytest.raises(BusError, match="reserved for cross-device"):
        address.parse_address("laptop/@lead")
    assert address.parse_address("laptop/@lead", allow_device=True) == ("laptop", "@lead")
    assert address.parse_address("server/codex:t1", allow_device=True) == ("server", "codex:t1")
    assert address.format_address("server", "@w1") == "server/@w1"
    assert address.is_remote_address("server/@w1", "laptop") is True
    assert address.is_remote_address("laptop/@lead", "laptop") is False
    assert address.parse_task_ref("laptop/42") == ("laptop", 42)
    assert address.parse_task_ref(7) == (None, 7)

    # Disabled bus refuses cross-device sync calls.
    clk = Clock()
    local_bus = make_device(tmp_path, "laptop", clk, cross_device=False)
    try:
        with pytest.raises(BusError, match="cross-device mode is disabled"):
            sync.send_remote_message(local_bus, "@lead", "server/@w1", "hi")
    finally:
        local_bus.close()

    # Envelope and blob validation.
    env = envelope.make_envelope("message", "laptop", "server", "laptop/@lead", "server/@w1",
                                 payload={"text": "hello"}, task="laptop/1", ttl_sec=600)
    assert env["v"] == 1 and env["ttl_sec"] == 600.0
    with pytest.raises(BusError, match="version"):
        envelope.validate_envelope({**env, "v": 2})
    with pytest.raises(BusError, match="kind"):
        envelope.validate_envelope({**env, "kind": "unknown"})
    with pytest.raises(BusError, match="ttl_sec"):
        envelope.validate_envelope({**env, "ttl_sec": 0})

    data = b"hello report"
    meta = envelope.blob_meta(data)
    envelope.verify_blob(data, meta)
    with pytest.raises(BusError, match="sha256 mismatch"):
        envelope.verify_blob(b"tampered rep", meta)
    with pytest.raises(BusError, match="too large"):
        envelope.blob_meta(b"x" * (MAX_REPORT_CHARS + 1))


# --- xd2: two devices message delivery, local store before deliver, duplicate drop ---

def test_xd2_message_stored_locally_and_duplicates_dropped(tmp_path):
    clk = Clock()
    laptop = make_device(tmp_path, "laptop", clk)
    server = make_device(tmp_path, "server", clk)
    hub = FakeHub()
    r_lap, r_srv = hub.relay("laptop"), hub.relay("server")
    srv_box = Recorder()
    try:
        row = sync.send_remote_message(laptop, "@lead", "server/@w1", "run benchmark", task="laptop/5")
        assert sync.flush_outbox(laptop, r_lap) == {"sent": 1, "failed": 0}
        # Inject an exact duplicate on the hub before server pulls.
        hub.inject_duplicate("server", row["envelope"])

        res = sync.pull_and_apply(server, r_srv, deliver=srv_box)
        assert res["applied"] == 1 and res["duplicates"] == 1
        # Stored in server bus.db before delivery (pointer mode needs local message row).
        inbox = server.inbox("@w1")
        assert len(inbox) == 1
        assert "[bus from laptop/@lead, task laptop/5] run benchmark" == inbox[0]["body"]
        assert inbox[0]["state"] == "delivered"
        assert len(srv_box.sent) == 1
    finally:
        laptop.close()
        server.close()


# --- xd3: authority/mirror task lifecycle + 512 KB report blob transfer ---

def test_xd3_authority_mirror_lifecycle_and_512kb_blob(tmp_path):
    clk = Clock()
    laptop = make_device(tmp_path, "laptop", clk)
    server = make_device(tmp_path, "server", clk)
    hub = FakeHub()
    r_lap, r_srv = hub.relay("laptop"), hub.relay("server")
    lap_box, srv_box = Recorder(), Recorder()
    try:
        t = sync.create_remote_task(laptop, "@lead", "server/@w1", "train model", "run 10 epochs")
        gid = t["global_id"]
        assert gid == f"laptop/{t['id']}" and t["authority"] == "laptop"

        # Laptop pushes task_sync + wake -> Server pulls mirror + wake.
        assert sync.flush_outbox(laptop, r_lap)["sent"] == 2
        res_s1 = sync.pull_and_apply(server, r_srv, deliver=srv_box)
        assert res_s1["applied"] == 2
        mirror = server.task_by_global_id(gid)
        assert mirror is not None and mirror["authority"] == "laptop" and mirror["state"] == "queued"
        assert len(srv_box.sent) == 1 and "New task" in srv_box.sent[0][1]

        # Server claims task -> Laptop applies claim -> Server gets v2 mirror.
        sync.claim_remote_task(server, "@w1", gid)
        sync.flush_outbox(server, r_srv)
        sync.pull_and_apply(laptop, r_lap, deliver=lap_box)
        assert laptop.task(t["id"])["state"] == "claimed"
        assert laptop.task(t["id"])["owner"] == "server/@w1"
        assert laptop.task(t["id"])["version"] == 2

        sync.flush_outbox(laptop, r_lap)
        sync.pull_and_apply(server, r_srv, deliver=srv_box)
        assert server.task_by_global_id(gid)["state"] == "claimed"
        assert server.task_by_global_id(gid)["version"] == 2

        # Server finishes with a full 512 KB report blob.
        big_report = ("R" * (MAX_REPORT_CHARS - 20)) + "\nEND_MARKER"
        sync.update_remote_task(server, "@w1", gid, "done", note="converged", report=big_report)
        assert sync.flush_outbox(server, r_srv)["sent"] == 1
        sync.pull_and_apply(laptop, r_lap, deliver=lap_box)

        done_task = laptop.task(t["id"])
        assert done_task["state"] == "done" and done_task["version"] == 3
        assert done_task["report_path"] is not None
        assert Path(done_task["report_path"]).read_text(encoding="utf-8") == big_report
        # Laptop creator got local completion notice.
        assert len(lap_box.sent) == 1 and "done: converged" in lap_box.sent[0][1]
    finally:
        laptop.close()
        server.close()


# --- xd4: out-of-order task_sync snapshots never overwrite newer version ---

def test_xd4_out_of_order_task_sync_ignored(tmp_path):
    clk = Clock()
    server = make_device(tmp_path, "server", clk)
    hub = FakeHub()
    r_srv = hub.relay("server")
    try:
        base = {"global_id": "laptop/9", "authority": "laptop", "title": "job", "body": "",
                "creator": "laptop/@lead", "assignee": "server/@w1", "owner": "server/@w1", "note": "", "after": []}
        env_v1 = envelope.make_envelope("task_sync", "laptop", "server", "laptop/bus", "server/@w1",
                                        payload={**base, "state": "queued", "owner": None, "version": 1}, task="laptop/9")
        env_v3 = envelope.make_envelope("task_sync", "laptop", "server", "laptop/bus", "server/@w1",
                                        payload={**base, "state": "done", "note": "all good", "version": 3}, task="laptop/9")
        # Push v1 then v3, then reverse queue so v3 arrives BEFORE stale v1!
        hub.push(env_v1)
        hub.push(env_v3)
        hub.reverse_queue("server")

        res = sync.pull_and_apply(server, r_srv)
        assert res["applied"] == 2
        mirror = server.task_by_global_id("laptop/9")
        assert mirror["state"] == "done" and mirror["version"] == 3 and mirror["note"] == "all good"
    finally:
        server.close()


# --- xd5: lost ack on claim/update retries idempotently via op_id ---

def test_xd5_lost_ack_op_id_retry_is_idempotent(tmp_path):
    clk = Clock()
    laptop = make_device(tmp_path, "laptop", clk)
    server = make_device(tmp_path, "server", clk)
    hub = FakeHub()
    r_lap, r_srv = hub.relay("laptop"), hub.relay("server")
    try:
        t = sync.create_remote_task(laptop, "@lead", "server/@w1", "idempotent task")
        gid = t["global_id"]
        sync.flush_outbox(laptop, r_lap)
        sync.pull_and_apply(server, r_srv)

        op = "op-claim-123"
        # First claim request succeeds on laptop, but laptop's ack to hub is lost -> server retries with new env id + same op_id.
        sync.claim_remote_task(server, "@w1", gid, op_id=op)
        sync.flush_outbox(server, r_srv)
        r_lap.drop_next_ack = True
        r1 = sync.pull_and_apply(laptop, r_lap)
        assert r1["applied"] == 1
        assert laptop.task(t["id"])["state"] == "claimed"

        # Server sends a fresh envelope (new id) with the same op_id (simulating lost sync/ack).
        sync.claim_remote_task(server, "@w1", gid, op_id=op)
        sync.flush_outbox(server, r_srv)
        r2 = sync.pull_and_apply(laptop, r_lap)
        # First unacked copy is dropped as duplicate id; retry with same op_id is replayed cleanly (NOT failed).
        assert r2["duplicates"] == 1 and r2["replayed"] == 1 and r2["skipped"] == 0

        # Replayed task_sync reaches server and updates mirror to claimed.
        sync.flush_outbox(laptop, r_lap)
        sync.pull_and_apply(server, r_srv)
        assert server.task_by_global_id(gid)["state"] == "claimed"
    finally:
        laptop.close()
        server.close()


# --- xd6: ±15 min clock skew and offline catch-up ---

def test_xd6_clock_skew_15min_and_offline_catchup(tmp_path):
    # Laptop clock is +15 min ahead of server clock (900 s skew).
    clk_lap = Clock(1_700_000_900.0)
    clk_srv = Clock(1_700_000_000.0)
    laptop = make_device(tmp_path, "laptop", clk_lap, outbox_retry_after=60)
    server = make_device(tmp_path, "server", clk_srv, outbox_retry_after=60)
    hub = FakeHub()
    r_lap, r_srv = hub.relay("laptop"), hub.relay("server")
    srv_box = Recorder()
    try:
        # Short 300 s TTL (< 900 s clock skew!). If absolute timestamps were used, server would see it expired.
        row = sync.send_remote_message(laptop, "@lead", "server/@w1", "skew safe", ttl_sec=300)

        # Laptop is offline -> push fails gracefully and stays queued in outbox.
        r_lap.online = False
        f1 = sync.flush_outbox(laptop, r_lap)
        assert f1 == {"sent": 0, "failed": 1}
        assert laptop.outbox_row(row["id"])["state"] == "queued"

        # Back online after retry backoff -> flush succeeds.
        r_lap.online = True
        clk_lap.advance(65)
        f2 = sync.flush_outbox(laptop, r_lap)
        assert f2 == {"sent": 1, "failed": 0}

        # Server pulls on its slower clock: expires_at is server_now + 300 (valid, not expired).
        sync.pull_and_apply(server, r_srv, deliver=srv_box)
        msgs = server.inbox("@w1")
        assert len(msgs) == 1
        assert msgs[0]["expires_at"] == clk_srv() + 300
        assert msgs[0]["state"] == "delivered"
    finally:
        laptop.close()
        server.close()


# --- xd7: remote presence liveness (silent vs orphaned) and sweep cleanup ---

def test_xd7_remote_presence_liveness_and_sweep_cleanup(tmp_path):
    clk = Clock()
    laptop = make_device(tmp_path, "laptop", clk, lease=60, presence_ttl=300)
    server = make_device(tmp_path, "server", clk, lease=60, presence_ttl=300)
    hub = FakeHub()
    r_lap, r_srv = hub.relay("laptop"), hub.relay("server")
    lap_box = Recorder()
    try:
        laptop.add_node("lead", "claude", "11111111-1111-4111-8111-111111111111", "orchestrator", None)
        server.add_node("w1", "claude", "22222222-2222-4222-8222-222222222222", "worker", None)

        # Server publishes presence -> Laptop syncs it.
        sync.publish_local_presence(server, r_srv, state_fn=lambda _n: "idle")
        assert sync.sync_remote_presence(laptop, r_lap) == 1
        assert laptop.remote_session_alive("server", "@w1") is True

        # Create & claim a cross-device task owned by server/@w1.
        t = sync.create_remote_task(laptop, "@lead", "server/@w1", "remote job")
        laptop.claim_task(t["id"], "server/@w1")

        # Lease lapses (70 s > 60 s), but remote presence is still fresh (70 s < 300 s): SILENT, NOT orphaned.
        clk.advance(70)
        acts1 = sweep(laptop, deliver=lap_box, boot_id="b1")
        assert ("silent", t["id"]) in acts1
        assert ("orphan", t["id"]) not in acts1
        assert laptop.task(t["id"])["state"] == "claimed"
        assert any("silent" in body for _, body, _ in lap_box.sent)

        # Presence expires (> 300 s, well before orphan_hard=3600 s): next sweep orphans immediately via presence.
        clk.advance(350)
        acts2 = sweep(laptop, deliver=lap_box, boot_id="b1")
        assert ("orphan", t["id"]) in acts2
        # The expired record is not live, but stays for keep_remote_sessions (test_xd9_offline_worker_*).
        assert laptop.remote_session_alive("server", "@w1") is False
        assert ("delete_presence", "server/@w1") not in acts2
        assert laptop.task(t["id"])["state"] == "orphaned"

        # After message_ttl (3600 s), queued outbox rows expire too.
        clk.advance(3600)
        acts_ob = sweep(laptop, deliver=lap_box, boot_id="b1")
        assert any(kind == "expire_outbox" for kind, _ in acts_ob)

        # After keep_seen_envelopes, sweep deletes old seen_envelopes rows too.
        laptop.record_seen_envelope("old-env", "old-op", None, ttl_sec=60)
        clk.advance(laptop.settings.keep_seen_envelopes + 10)
        acts3 = sweep(laptop, deliver=lap_box, boot_id="b1")
        assert ("delete_seen", "old-env") in acts3
    finally:
        laptop.close()
        server.close()


# --- xd8: review regressions (authority verify, actor binding, payload validation, cursor, presence freshness, mirrors) ---

def test_xd8_authority_spoof_actor_binding_and_payload_validation(tmp_path):
    clk = Clock()
    laptop = make_device(tmp_path, "laptop", clk)
    server = make_device(tmp_path, "server", clk)
    hub = FakeHub()
    r_lap, r_srv = hub.relay("laptop"), hub.relay("server")
    try:
        # 1. Spoofed task_sync from non-authority peer is rejected and cannot overwrite authoritative task.
        t = sync.create_remote_task(laptop, "@lead", "server/@w1", "real task")
        gid = t["global_id"]
        bad_sync = envelope.make_envelope(
            "task_sync", "server", "laptop", "server/bus", "laptop/@lead",
            payload={"global_id": gid, "authority": "laptop", "version": 99,
                     "title": "hijacked", "creator": "laptop/@lead", "state": "done"},
            task=gid,
        )
        hub.push(bad_sync)
        res = sync.pull_and_apply(laptop, r_lap)
        assert res["rejected"] == 1 and res["applied"] == 0
        assert laptop.task(t["id"])["title"] == "real task" and laptop.task(t["id"])["state"] == "queued"

        # 1b. Non-authority peer ("evil") also cannot forge a mirror snapshot on a third device ("server").
        forged_mirror = envelope.make_envelope(
            "task_sync", "evil", "server", "evil/bus", "server/@w1",
            payload={"global_id": gid, "authority": "laptop", "version": 50,
                     "title": "forged", "creator": "laptop/@lead", "state": "done"},
            task=gid,
        )
        hub.push(forged_mirror)
        assert sync.pull_and_apply(server, r_srv)["rejected"] == 1
        assert server.task_by_global_id(gid) is None

        # 2. Actor spoofing in task_claim_req (originating from server, claiming as evil/@w1) is permanently rejected & acked.
        spoof_claim = envelope.make_envelope(
            "task_claim_req", "server", "laptop", "evil/@w1", "laptop/bus",
            payload={"worker": "evil/@w1"}, task=gid, op_id="op-spoof",
        )
        hub.push(spoof_claim)
        res2 = sync.pull_and_apply(laptop, r_lap)
        assert res2["rejected"] == 1 and laptop.task(t["id"])["state"] == "queued"
        # Permanently rejected envelope was acked so a second pull does NOT retry it.
        assert sync.pull_and_apply(laptop, r_lap)["rejected"] == 0

        # 3. Malformed payload ({}) fails validate_envelope and never crashes a batch.
        with pytest.raises(BusError):
            envelope.validate_envelope({
                "v": 1, "id": "bad-1", "op_id": None, "from_device": "server", "to_device": "laptop",
                "from": "server/bus", "to": "laptop/bus", "task": gid, "ttl_sec": 60,
                "kind": "task_sync", "payload": {}, "blob": None,
            })
        # Raw malformed envelope on hub is safely rejected without breaking following valid envelopes.
        hub._seq += 1
        hub._queues.setdefault("laptop", []).append((hub._seq, {
            "v": 1, "id": "poison-1", "op_id": None, "from_device": "server", "to_device": "laptop",
            "from": "server/bus", "to": "laptop/bus", "task": gid, "ttl_sec": 60,
            "kind": "task_sync", "payload": {}, "blob": None,
        }))
        sync.send_remote_message(server, "@w1", "laptop/@lead", "still works")
        sync.flush_outbox(server, r_srv)
        lap_box = Recorder()
        res3 = sync.pull_and_apply(laptop, r_lap, deliver=lap_box)
        assert res3["rejected"] == 1 and res3["applied"] == 1
        assert len(lap_box.sent) == 1
    finally:
        laptop.close()
        server.close()


def test_xd8_unchanged_presence_expires_and_orphan_syncs_mirror_and_mirror_not_locally_expired(tmp_path):
    clk = Clock()
    laptop = make_device(tmp_path, "laptop", clk, lease=60, presence_ttl=300, keep_queued=100)
    server = make_device(tmp_path, "server", clk, lease=60, presence_ttl=300, keep_queued=100)
    hub = FakeHub()
    r_lap, r_srv = hub.relay("laptop"), hub.relay("server")
    try:
        server.add_node("w1", "claude", "22222222-2222-4222-8222-222222222222", "worker", None)
        sync.publish_local_presence(server, r_srv, state_fn=lambda _n: "idle")
        assert sync.sync_remote_presence(laptop, r_lap) == 1
        first_exp = laptop.remote_sessions_list()[0]["expires_at"]

        # Repeated poll with unchanged pub_id MUST NOT renew expires_at.
        clk.advance(200)
        assert sync.sync_remote_presence(laptop, r_lap) == 0
        assert laptop.remote_sessions_list()[0]["expires_at"] == first_exp

        # Create remote task, mirror on server, claim on laptop; mirror on server stays queued until synced.
        t = sync.create_remote_task(laptop, "@lead", "server/@w1", "tracked job")
        gid = t["global_id"]
        sync.flush_outbox(laptop, r_lap)
        sync.pull_and_apply(server, r_srv)

        # Even past keep_queued, local sweep on server MUST NOT cancel its mirror task!
        clk.advance(200)
        acts_srv = sweep(server, boot_id="s1")
        assert server.task_by_global_id(gid)["state"] == "queued"
        assert not any(k == "expire_task" for k, _ in acts_srv)

        # Orphan on authority (laptop) bumps version and pushes task_sync to server mirror.
        laptop.claim_task(t["id"], "server/@w1")
        clk.advance(100)
        acts_lap = sweep(laptop, boot_id="l1")
        assert ("orphan", t["id"]) in acts_lap
        assert laptop.task(t["id"])["state"] == "orphaned"
        sync.flush_outbox(laptop, r_lap)
        sync.pull_and_apply(server, r_srv)
        assert server.task_by_global_id(gid)["state"] == "orphaned"
    finally:
        laptop.close()
        server.close()


def test_xd8_hub_create_wakes_worker_deps_defer_long_note_and_mcp_global_id(tmp_path):
    from agent_bus import ops
    from agent_bus.mcp_server import Server

    clk = Clock()
    hub_bus = make_device(tmp_path, "hub", clk)
    laptop = make_device(tmp_path, "laptop", clk)
    server = make_device(tmp_path, "server", clk)
    broker = FakeHub()
    r_hub, r_lap, r_srv = broker.relay("hub"), broker.relay("laptop"), broker.relay("server")
    srv_box = Recorder()
    try:
        # 1. Hub-authority task_create_req wakes remote worker immediately when ready.
        sync.create_remote_task(laptop, "@lead", "server/@w1", "via hub", authority="hub")
        sync.flush_outbox(laptop, r_lap)
        sync.pull_and_apply(hub_bus, r_hub)
        sync.flush_outbox(hub_bus, r_hub)
        sync.pull_and_apply(server, r_srv, deliver=srv_box)
        assert len(srv_box.sent) == 1 and "New task hub/1" in srv_box.sent[0][1]

        # 2. Worker calls MCP task_claim / task_update using global task_id string ("hub/1") + 4096-char note!
        server.add_node("w1", "codex", "22222222-2222-4222-8222-222222222222", "worker", None)
        srv_mcp = Server(bus=server, agent="codex")
        srv_mcp.call("task_claim", {"me": "@w1", "task_id": "hub/1"})
        sync.flush_outbox(server, r_srv)
        sync.pull_and_apply(hub_bus, r_hub)
        assert hub_bus.task(1)["state"] == "claimed"

        long_note = "N" * 4096
        srv_mcp.call("task_update", {"me": "@w1", "task_id": "hub/1", "state": "done", "note": long_note})
        sync.flush_outbox(server, r_srv)
        res = sync.pull_and_apply(hub_bus, r_hub)
        assert res["applied"] == 1 and res["rejected"] == 0
        assert hub_bus.task(1)["state"] == "done"

        # 3. Deferred wake on dependencies: task2 waits for local dep1; no wake sent until dep1 finishes.
        laptop.add_node("lead", "claude", "11111111-1111-4111-8111-111111111111", "orchestrator", None)
        laptop.add_node("local-w", "claude", "33333333-3333-4333-8333-333333333333", "worker", "lead")
        dep1 = laptop.create_task("@lead", "@local-w", "prereq", "")
        t2 = sync.create_remote_task(laptop, "@lead", "server/@w1", "after dep1", after=[dep1["id"]])
        assert laptop.task(t2["id"])["woken_at"] is None
        assert sync.flush_outbox(laptop, r_lap)["sent"] == 1  # only task_sync, NO wake yet
        laptop.claim_task(dep1["id"], "@local-w")
        ops.update_task(laptop, "@local-w", dep1["id"], "done", "ready", deliver=Recorder())
        assert laptop.task(t2["id"])["woken_at"] is not None
        assert sync.flush_outbox(laptop, r_lap)["sent"] == 2  # task_sync + wake now queued
    finally:
        hub_bus.close()
        laptop.close()
        server.close()


def test_xd8_missing_blob_preserves_cursor_and_sweep_deletes_unreferenced_blobs(tmp_path):
    clk = Clock()
    server = make_device(tmp_path, "server", clk)
    hub = FakeHub()
    r_srv = hub.relay("server")
    try:
        missing_meta = envelope.blob_meta(b"not uploaded yet")
        env = envelope.make_envelope(
            "task_sync", "laptop", "server", "laptop/bus", "server/@w1",
            payload={"global_id": "laptop/77", "authority": "laptop", "version": 1,
                     "title": "with blob", "creator": "laptop/@lead", "state": "done"},
            task="laptop/77", blob=missing_meta,
        )
        hub.push(env)
        r1 = sync.pull_and_apply(server, r_srv)
        assert r1["skipped"] == 1 and server.relay_cursor_get("default") is None

        # Once blob arrives, pull applies cleanly and advances cursor.
        hub.put_blob(missing_meta["sha256"], b"not uploaded yet")
        r2 = sync.pull_and_apply(server, r_srv)
        assert r2["applied"] == 1 and server.relay_cursor_get("default") is not None

        # Unreferenced old blob file is deleted by sweep.
        import os
        bmeta = sync._save_blob(server, b"old unused report")
        bp = sync._blob_path(server, bmeta["sha256"])
        assert bp.is_file()
        old_t = clk() - server.settings.keep_tmp - 10
        os.utime(bp, (old_t, old_t))
        acts = sweep(server, boot_id="b1")
        assert ("delete_blob", bp.name) in acts and not bp.exists()
    finally:
        server.close()


# --- xd9: cross-device remote --lead <device>/@<name> ---

def test_xd9_remote_lead_join_notices_presence_and_ls_grouping(tmp_path):
    from agent_bus import cli, doctor, ops

    clk = Clock()
    mac = make_device(tmp_path, "macbook", clk)
    gpu = make_device(tmp_path, "cthgpu", clk)
    off = make_device(tmp_path, "localonly", clk, cross_device=False)
    hub = FakeHub()
    r_mac, r_gpu = hub.relay("macbook"), hub.relay("cthgpu")
    rec_mac, rec_gpu = Recorder(), Recorder()
    try:
        gpu.add_node("hibike-lead", "agy", "11111111-1111-4111-8111-111111111111", "orchestrator", None,
                     cwd="/data/asuka")
        gpu.add_node("local-w", "claude", "22222222-2222-4222-8222-222222222222", "worker", "hibike-lead",
                     cwd="/data/asuka")
        sync.publish_local_presence(gpu, r_gpu, state_fn=lambda _: "idle")
        assert sync.sync_remote_presence(mac, r_mac) == 2

        mac_ident = {"kind": "agy", "native_id": "33333333-3333-4333-8333-333333333333",
                     "cwd": "/work/scripts", "raw": ["agy:33333333-3333-4333-8333-333333333333"]}

        # Validation guards.
        with pytest.raises(BusError, match="cross-device"):
            ops.join(off, mac_ident, "hibike-mac", lead="cthgpu/@hibike-lead", deliver=rec_mac)
        with pytest.raises(BusError, match="<device>/@<name>"):
            ops.join(mac, mac_ident, "hibike-mac", lead="cthgpu/claude:boss", deliver=rec_mac)
        with pytest.raises(BusError, match="not a live remote orchestrator"):
            ops.join(mac, mac_ident, "hibike-mac", lead="cthgpu/@local-w", deliver=rec_mac)
        with pytest.raises(BusError, match="not a live remote orchestrator"):
            ops.join(mac, mac_ident, "hibike-mac", lead="cthgpu/@nobody", deliver=rec_mac)
        with pytest.raises(ops.NeedLead) as exc:
            ops.join(mac, mac_ident, "hibike-mac", deliver=rec_mac)
        assert "cthgpu/@hibike-lead" in exc.value.options

        # Own-device qualified lead normalizes to bare local lead name.
        mac.add_node("mac-lead", "codex", "44444444-4444-4444-8444-444444444444", "orchestrator", None, cwd="/work")
        own_ident = {"kind": "codex", "native_id": "55555555-5555-4555-8555-555555555555",
                     "cwd": "/work", "raw": ["codex:55555555-5555-4555-8555-555555555555"]}
        own_r = ops.join(mac, own_ident, "own-w", lead="macbook/@mac-lead", deliver=rec_mac)
        assert own_r["node"]["lead"] == "mac-lead"

        # Join remote lead: stores qualified lead, formats guide/CLI cleanly, queues cross-host join notice.
        r = ops.join(mac, mac_ident, "hibike-mac", lead="cthgpu/@hibike-lead", deliver=rec_mac)
        assert r["node"]["lead"] == "cthgpu/@hibike-lead"
        assert "your orchestrator is cthgpu/@hibike-lead" in r["guide"]
        assert "@cthgpu/" not in r["guide"]
        jtxt = cli.join_text(r)
        assert "lead cthgpu/@hibike-lead" in jtxt and "@cthgpu/" not in jtxt
        assert r["notices"] == [{"to": "cthgpu/@hibike-lead", "state": "queued", "error": None}]

        # Re-joining without --lead keeps the remote lead.
        r_again = ops.join(mac, mac_ident, deliver=rec_mac)
        assert r_again["node"]["lead"] == "cthgpu/@hibike-lead" and r_again["notices"] == []

        # Cross-host join notice reaches cthgpu/@hibike-lead with exact task_create address.
        assert sync.flush_outbox(mac, r_mac)["sent"] == 1
        assert sync.pull_and_apply(gpu, r_gpu, deliver=rec_gpu)["applied"] == 1
        assert len(rec_gpu.sent) == 1
        assert rec_gpu.sent[0][0] == "@hibike-lead"
        assert 'task_create(to="macbook/@hibike-mac"' in rec_gpu.sent[0][1]

        # Presence carries `lead`, so both hosts group the cross-device team in `bus ls` and `show_node`.
        sync.publish_local_presence(mac, r_mac, state_fn=lambda _: "busy")
        assert sync.sync_remote_presence(gpu, r_gpu) == 3
        assert "macbook/@hibike-mac" in ops.show_node(gpu, "hibike-lead")["workers"]

        gpu_ls = cli.tree_text(gpu, ops.list_nodes(gpu), remote_sessions=ops.list_remote_sessions(gpu))
        assert "└─ macbook/@hibike-mac" in gpu_ls
        gpu_tail = gpu_ls.split("remote sessions:", 1)[1] if "remote sessions:" in gpu_ls else ""
        assert "macbook/@hibike-mac" not in gpu_tail  # grouped under @hibike-lead, not duplicated below

        mac_ls = cli.tree_text(mac, ops.list_nodes(mac), remote_sessions=ops.list_remote_sessions(mac))
        assert "cthgpu/@hibike-lead" in mac_ls and "└─ @hibike-mac" in mac_ls
        assert "unassigned:" not in mac_ls
        mac_tail = mac_ls.split("remote sessions:", 1)[1] if "remote sessions:" in mac_ls else ""
        assert "   cthgpu/@hibike-lead" not in mac_tail  # grouped header, not repeated as a flat session row
        assert "[lead: cthgpu/@hibike-lead]" in mac_tail  # remote sibling worker still shows its lead

        # Doctor: a live remote lead is not headless. A lead whose whole device is offline is unknown: the worker
        # stays assigned, also with apply. A lead missing from the fresh presence of its device is gone.
        checks_live = {c["check"]: c for c in doctor.check_nodes(mac)}
        assert "headless workers" not in checks_live
        clk.advance(mac.settings.presence_ttl + 10)
        checks_exp = {c["check"]: c for c in doctor.check_nodes(mac, apply=True)}
        assert "headless workers" not in checks_exp
        assert "cthgpu/@hibike-lead" in checks_exp["remote leads"]["detail"]
        assert mac.node("hibike-mac")["lead"] == "cthgpu/@hibike-lead"
        mac_ls_off = cli.tree_text(mac, ops.list_nodes(mac), remote_sessions=ops.list_remote_sessions(mac))
        assert "cthgpu/@hibike-lead" in mac_ls_off and "(remote lead offline)" in mac_ls_off
        mac.upsert_remote_presence("cthgpu", [{"address": "@local-w", "kind": "claude", "role": "worker"}])
        checks_gone = {c["check"]: c for c in doctor.check_nodes(mac, apply=True)}
        assert "@hibike-mac" in checks_gone["headless workers"]["detail"] and "remote leads" not in checks_gone
        assert mac.node("hibike-mac")["lead"] is None
    finally:
        mac.close()
        gpu.close()
        off.close()


def test_xd9_remote_lead_move_rename_leave_end_group_and_migration(tmp_path):
    import sqlite3
    from agent_bus import ops

    # Old DB without remote_sessions.lead migrates cleanly.
    mig_root = tmp_path / "mig"
    mig_root.mkdir()
    con = sqlite3.connect(mig_root / "bus.db")
    con.execute("CREATE TABLE remote_sessions (device TEXT NOT NULL, address TEXT NOT NULL, kind TEXT NOT NULL,"
                " role TEXT NOT NULL DEFAULT '', cwd TEXT, state TEXT, updated_at REAL NOT NULL,"
                " expires_at REAL NOT NULL, PRIMARY KEY (device, address))")
    con.commit()
    con.close()
    mb = Bus(root=mig_root)
    try:
        assert "lead" in mb._columns("remote_sessions")
    finally:
        mb.close()

    clk = Clock()
    mac = make_device(tmp_path, "macbook", clk)
    gpu = make_device(tmp_path, "cthgpu", clk)
    hub = FakeHub()
    r_mac, r_gpu = hub.relay("macbook"), hub.relay("cthgpu")
    rec_mac, rec_gpu = Recorder(), Recorder()
    try:
        gpu.add_node("hibike-lead", "agy", "11111111-1111-4111-8111-111111111111", "orchestrator", None, cwd="/data")
        sync.publish_local_presence(gpu, r_gpu, state_fn=lambda _: "idle")
        sync.sync_remote_presence(mac, r_mac)

        w_ident = {"kind": "agy", "native_id": "22222222-2222-4222-8222-222222222222",
                   "cwd": "/work", "raw": ["agy:22222222-2222-4222-8222-222222222222"]}
        ops.join(mac, w_ident, "hibike-mac", lead="none", deliver=rec_mac)

        # Move onto remote lead -> notifies remote lead and worker (with clean address).
        mv = ops.move(mac, "user:me", "hibike-mac", "cthgpu/@hibike-lead", deliver=rec_mac)
        assert mv["node"]["lead"] == "cthgpu/@hibike-lead"
        assert any("you now work for cthgpu/@hibike-lead." in body for _, body, _ in rec_mac.sent)
        assert sync.flush_outbox(mac, r_mac)["sent"] == 1
        assert sync.pull_and_apply(gpu, r_gpu, deliver=rec_gpu)["applied"] == 1
        assert "macbook/@hibike-mac" in rec_gpu.sent[-1][1] and "joined your group" in rec_gpu.sent[-1][1]

        # Worker with remote lead cannot run local `bus team`.
        with pytest.raises(BusError, match="remote device"):
            ops.set_team_name(mac, "@hibike-mac", None, "Team X")

        # Rename worker -> notifies remote lead with qualified old/new addresses.
        ops.rename(mac, "@hibike-mac", None, "hibike-mbp", deliver=rec_mac)
        assert sync.flush_outbox(mac, r_mac)["sent"] == 1
        assert sync.pull_and_apply(gpu, r_gpu, deliver=rec_gpu)["applied"] == 1
        assert "macbook/@hibike-mac is now macbook/@hibike-mbp." in rec_gpu.sent[-1][1]

        # Move off remote lead -> notifies remote lead that worker left group.
        ops.move(mac, "@hibike-mbp", None, "none", deliver=rec_mac)
        assert sync.flush_outbox(mac, r_mac)["sent"] == 1
        assert sync.pull_and_apply(gpu, r_gpu, deliver=rec_gpu)["applied"] == 1
        assert "macbook/@hibike-mbp left your group" in rec_gpu.sent[-1][1]

        # Re-attach and publish presence so cthgpu sees macbook/@hibike-mbp as its remote worker.
        ops.move(mac, "@hibike-mbp", None, "cthgpu/@hibike-lead", deliver=rec_mac)
        sync.flush_outbox(mac, r_mac)
        sync.pull_and_apply(gpu, r_gpu, deliver=rec_gpu)
        sync.publish_local_presence(mac, r_mac, state_fn=lambda _: "idle")
        sync.sync_remote_presence(gpu, r_gpu)

        # End group on cthgpu -> notifies remote worker AND clears its stored lead on macbook.
        eg = ops.end_group(gpu, "@hibike-lead", deliver=rec_gpu)
        assert "macbook/@hibike-mbp" in eg["workers"]
        assert sync.flush_outbox(gpu, r_gpu)["sent"] == 1
        assert sync.pull_and_apply(mac, r_mac, deliver=rec_mac)["applied"] == 1
        assert "the group of cthgpu/@hibike-lead ended" in rec_mac.sent[-1][1]
        assert mac.node("hibike-mbp")["lead"] is None

        # Re-attach -> back-to-back double rename BEFORE fresh presence -> both lead_updates chain cleanly.
        ops.move(mac, "@hibike-mbp", None, "cthgpu/@hibike-lead", deliver=rec_mac)
        sync.flush_outbox(mac, r_mac)
        sync.pull_and_apply(gpu, r_gpu, deliver=rec_gpu)
        sync.publish_local_presence(mac, r_mac, state_fn=lambda _: "idle")
        sync.sync_remote_presence(gpu, r_gpu)
        # Inject a malformed remote presence row with matching lead: must be ignored, never roll back local ops.
        gpu.upsert_remote_presence("weird", [
            {"address": "not valid addr", "kind": "agy", "role": "worker", "lead": "cthgpu/@hibike-lead"},
            {"address": "@fake-orch", "kind": "agy", "role": "orchestrator", "lead": "cthgpu/@hibike-lead"},
        ])

        ops.rename(gpu, "@hibike-lead", None, "hibike-boss", deliver=rec_gpu)
        ops.rename(gpu, "@hibike-boss", None, "hibike-final", deliver=rec_gpu)
        assert sync.flush_outbox(gpu, r_gpu)["sent"] == 2
        assert sync.pull_and_apply(mac, r_mac, deliver=rec_mac)["applied"] == 2
        assert mac.node("hibike-mbp")["lead"] == "cthgpu/@hibike-final"

        # Stale lead_update (mismatched expected) is a no-op AND suppresses the obsolete notice;
        # spoofed device lead_update is rejected.
        sent_before = len(rec_mac.sent)
        stale = envelope.make_envelope(
            "message", "cthgpu", "macbook", "cthgpu/@hibike-final", "macbook/@hibike-mbp",
            {"text": "stale", "lead_update": {"expected": "cthgpu/@old-lead", "new": None}},
        )
        hub.push(stale)
        assert sync.pull_and_apply(mac, r_mac, deliver=rec_mac)["applied"] == 1
        assert mac.node("hibike-mbp")["lead"] == "cthgpu/@hibike-final"
        assert len(rec_mac.sent) == sent_before  # obsolete notice suppressed

        spoof = envelope.make_envelope(
            "message", "evil", "macbook", "evil/@attacker", "macbook/@hibike-mbp",
            {"text": "hijack", "lead_update": {"expected": "cthgpu/@hibike-final", "new": None}},
        )
        hub.push(spoof)
        assert sync.pull_and_apply(mac, r_mac, deliver=rec_mac)["rejected"] == 1
        assert mac.node("hibike-mbp")["lead"] == "cthgpu/@hibike-final"

        # Remove orchestrator on cthgpu immediately (even before fresh presence) -> clears worker's stored lead.
        ops.remove(gpu, "@hibike-final", deliver=rec_gpu)
        assert sync.flush_outbox(gpu, r_gpu)["sent"] == 1
        assert sync.pull_and_apply(mac, r_mac, deliver=rec_mac)["applied"] == 1
        assert mac.node("hibike-mbp")["lead"] is None

        # Remove worker on macbook when re-attached to a new remote lead -> notifies remote lead.
        gpu.add_node("hibike-v2", "agy", "99999999-9999-4999-8999-999999999999", "orchestrator", None, cwd="/data")
        sync.publish_local_presence(gpu, r_gpu, state_fn=lambda _: "idle")
        sync.sync_remote_presence(mac, r_mac)
        ops.move(mac, "@hibike-mbp", None, "cthgpu/@hibike-v2", deliver=rec_mac)
        sync.flush_outbox(mac, r_mac)
        sync.pull_and_apply(gpu, r_gpu, deliver=rec_gpu)

        ops.remove(mac, "@hibike-mbp", deliver=rec_mac)
        assert sync.flush_outbox(mac, r_mac)["sent"] == 1
        assert sync.pull_and_apply(gpu, r_gpu, deliver=rec_gpu)["applied"] == 1
        assert "macbook/@hibike-mbp left the bus." in rec_gpu.sent[-1][1]
    finally:
        mac.close()
        gpu.close()


def test_xd9_offline_worker_learns_lead_changes_when_it_returns(tmp_path):
    from agent_bus import ops, sweep
    from agent_bus.hub import HubStore

    class StoreRelay:
        def __init__(self, store, device):
            self.store, self.device = store, device

        def push(self, env):
            self.store.push(self.device, env)

        def pull(self, cursor=None):
            return self.store.pull(self.device, cursor)

        def ack(self, ids):
            self.store.ack(self.device, ids)

        def file_limit(self):
            return None

        def publish_presence(self, rec):
            self.store.publish_presence(self.device, rec)

        def list_presence(self):
            return self.store.list_presence()

    clk = Clock()
    mac, gpu = make_device(tmp_path, "macbook", clk), make_device(tmp_path, "cthgpu", clk)
    store = HubStore(tmp_path / "hub", now=clk)  # the real hub: FakeHub does not end envelopes at ttl_sec
    for dev in ("macbook", "cthgpu"):
        store.auth.add_device(dev)
    r_mac, r_gpu = StoreRelay(store, "macbook"), StoreRelay(store, "cthgpu")
    rec = Recorder()
    try:
        gpu.add_node("boss", "agy", "11111111-1111-4111-8111-111111111111", "orchestrator", None, cwd="/data")
        mac.add_node("w1", "agy", "22222222-2222-4222-8222-222222222222", "worker", "cthgpu/@boss", cwd="/work")
        sync.publish_local_presence(mac, r_mac, state_fn=lambda _: "idle")
        sync.sync_remote_presence(gpu, r_gpu)

        # The MacBook sleeps: its presence ends, and the sweep of the lead's device runs in between.
        clk.advance(gpu.settings.presence_ttl + 60)
        sweep.sweep(gpu, liveness=lambda a: True, deliver=rec)
        assert ops.show_node(gpu, "boss")["workers"] == []  # offline workers are not shown as live
        ops.rename(gpu, "@boss", None, "chief", deliver=rec)
        sync.flush_outbox(gpu, r_gpu)

        # It returns after longer than message_ttl.
        clk.advance(mac.settings.message_ttl * 10)
        assert sync.pull_and_apply(mac, r_mac, deliver=rec)["applied"] == 1
        assert mac.node("w1")["lead"] == "cthgpu/@chief"
        m = mac.db.execute("SELECT expires_at FROM messages WHERE recipient='@w1'").fetchone()
        assert m["expires_at"] <= clk() + mac.settings.message_ttl  # only the lead change lives for days

        # Asleep again: the end of the group reaches it too, and the record is deleted after its keep time.
        ops.end_group(gpu, "@chief", deliver=rec)
        sync.flush_outbox(gpu, r_gpu)
        clk.advance(mac.settings.message_ttl * 10)
        sync.pull_and_apply(mac, r_mac, deliver=rec)
        assert mac.node("w1")["lead"] is None
        clk.advance(gpu.settings.keep_remote_sessions + 1)
        sweep.sweep(gpu, liveness=lambda a: True, deliver=rec)
        assert gpu.db.execute("SELECT COUNT(*) FROM remote_sessions").fetchone()[0] == 0
    finally:
        store.close()
        mac.close()
        gpu.close()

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
        assert ("delete_presence", "server/@w1") in acts2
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


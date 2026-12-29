"""Focused regression tests for Phase 1 critical fixes, macOS/bound edge cases, and hung/orphan process guards."""
import ctypes
import hashlib
import http.client
import io
import json
import os
import socket
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

import pytest

from agent_bus import cli, daemon, files, hooks, macos, mcp_server, ops, oslayer, refresh, remote, sweep, sync, timer
from agent_bus.adapters import agy as agy_adapter
from agent_bus.envelope import make_envelope
from agent_bus.hub import HubStore
from agent_bus.relay.fake import FakeHub
from agent_bus.relay.folder import FolderRelay
from agent_bus.relay.git import GitRelay
from agent_bus.relay.hub import HubRelay
from agent_bus.store import Bus, BusError, Settings


class Clock:
    def __init__(self, t: float = 1_700_000_000.0):
        self.t = float(t)

    def __call__(self) -> float:
        return self.t

    def advance(self, seconds: float) -> float:
        self.t += float(seconds)
        return self.t


class StoreRelay(HubRelay):
    """In-process HubStore relay wrapper preserving HubRelay cursor semantics without sockets."""

    def __init__(self, store: HubStore, device: str):  # noqa: super-init-not-called
        self.store = store
        self.device = device

    def push(self, envelope: dict) -> None:
        self.store.push(self.device, envelope)

    def pull(self, cursor: str | None = None) -> tuple[list[dict], str | None]:
        return self.store.pull(self.device, cursor=cursor)

    def ack(self, ids: list[str]) -> None:
        self.store.ack(self.device, ids)

    def put_blob(self, sha256: str, data: bytes) -> None:
        self.store.put_blob(sha256, data)

    def get_blob(self, sha256: str) -> bytes | None:
        return self.store.get_blob(sha256)

    def file_limit(self) -> int | None:
        return None

    def publish_presence(self, record: dict) -> None:
        self.store.publish_presence(self.device, record)

    def list_presence(self) -> dict[str, dict]:
        return self.store.list_presence()


def _make_xd_bus(tmp_path: Path, device_id: str, clk: Clock, *, hub_pathway: bool = False, **overrides) -> Bus:
    kw = dict(device_id=device_id, cross_device=True)
    kw.update(overrides)
    root = tmp_path / f"bus-{device_id}"
    root.mkdir(parents=True, exist_ok=True)
    if hub_pathway:
        (root / "config.json").write_text(
            json.dumps({"settings": {"device_id": device_id, "cross_device": True},
                        "relay": {"pathway": "hub", "hub_device": "hub"}}),
            encoding="utf-8",
        )
    return Bus(root=root, settings=Settings(**kw), now=clk)


# ---------------------------------------------------------------------------
# 1. Hub authoritative board sweep, presence sync & persistent Bus connection
# ---------------------------------------------------------------------------

def test_p1_01_hub_persistent_board_and_cleanup_sweep(tmp_path):
    clk = Clock()
    store = HubStore(tmp_path / "hub", now=clk, cleanup_interval=10.0, presence_ttl=120.0)
    for dev in ("macbook", "gpubox"):
        store.auth.add_device(dev)
    r_mac = StoreRelay(store, "macbook")
    r_gpu = StoreRelay(store, "gpubox")
    mac = _make_xd_bus(tmp_path, "macbook", clk, hub_pathway=True)
    gpu = _make_xd_bus(tmp_path, "gpubox", clk, hub_pathway=True)
    deliver = lambda *a: "ok"

    try:
        mac.add_node("boss", "agy", "11111111-1111-4111-8111-111111111111", "orchestrator", None, cwd="/mac")
        gpu.add_node("w1", "agy", "22222222-2222-4222-8222-222222222222", "worker", "macbook/@boss", cwd="/gpu")
        gpu.add_node("cw", "codex", "33333333-3333-4333-8333-333333333333", "worker", "macbook/@boss", cwd="/gpu")

        # Create 3 hub-authoritative tasks from macbook -> gpubox.
        ops.create_task(mac, "@boss", "gpubox/@w1", "agy worker task", "body1", deliver=deliver)
        ops.create_task(mac, "@boss", "gpubox/@cw", "codex worker task", "body2", deliver=deliver)
        ops.create_task(mac, "@boss", "gpubox/@w1", "unclaimed task", "body3", deliver=deliver)
        sync.flush_outbox(mac, r_mac)

        # Persistent HubStore._board is created once and reused across subsequent hub pushes.
        board1 = store._board
        assert board1 is not None
        sync.pull_and_apply(mac, r_mac, deliver=deliver)
        sync.pull_and_apply(gpu, r_gpu, deliver=deliver)
        assert store._board is board1

        by_title = {t["title"]: t["global_id"] for t in mac.list_tasks()}
        gid1 = by_title["agy worker task"]
        gid2 = by_title["codex worker task"]
        gid3 = by_title["unclaimed task"]

        # Claim gid1 (@w1) and gid2 (@cw) on gpubox -> hub processes claims on persistent board1.
        ops.claim_task(gpu, "@w1", gid1)
        ops.claim_task(gpu, "@cw", gid2)
        sync.flush_outbox(gpu, r_gpu)
        assert store._board is board1
        sync.pull_and_apply(gpu, r_gpu, deliver=deliver)
        sync.pull_and_apply(mac, r_mac, deliver=deliver)

        # Advance past lease_ttl (900s), publish fresh presence ("working" for @w1, "?" for @cw).
        clk.advance(950.0)
        sync.publish_local_presence(gpu, r_gpu, state_fn=lambda n: "?" if n["kind"] == "codex" else "working")
        store.cleanup()

        # Neither task is orphaned while @w1 is alive and @cw is fresh "?" (< orphan_hard); both send silent notices!
        sync.pull_and_apply(mac, r_mac, deliver=deliver)
        assert mac.task_by_global_id(gid1)["state"] == "claimed"
        assert mac.task_by_global_id(gid2)["state"] == "claimed"
        mac_msgs = [m["body"] for m in ops.inbox(mac, "@boss", ack=True)]
        assert any(f"task {gid1} silent" in b and "(alive)" in b for b in mac_msgs)
        assert any(f"task {gid2} silent" in b and "(liveness unknown)" in b for b in mac_msgs)

        # Advance past orphan_hard (7200s) while keeping gpubox presence fresh: @w1 stays claimed, @cw ("?") orphans!
        for _ in range(8):
            clk.advance(1000.0)
            sync.publish_local_presence(gpu, r_gpu, state_fn=lambda n: "?" if n["kind"] == "codex" else "working")
        store.cleanup()
        sync.pull_and_apply(mac, r_mac, deliver=deliver)
        assert mac.task_by_global_id(gid1)["state"] == "claimed"
        assert mac.task_by_global_id(gid2)["state"] == "orphaned"

        # Now gpubox goes offline (presence expires > 120s): hub sweep orphans gid1 and flushes sync + notice!
        clk.advance(200.0)
        store.cleanup()
        sync.pull_and_apply(mac, r_mac, deliver=deliver)
        assert mac.task_by_global_id(gid1)["state"] == "orphaned"
        mac_msgs2 = [m["body"] for m in ops.inbox(mac, "@boss", ack=True)]
        assert any(f"task {gid1} orphaned" in b for b in mac_msgs2)

        # Advance past keep_queued (7 days): hub sweep cancels queued gid3 and flushes sync + notice!
        clk.advance(mac.settings.keep_queued + 120.0)
        store.cleanup()
        sync.pull_and_apply(mac, r_mac, deliver=deliver)
        assert mac.task_by_global_id(gid3)["state"] == "cancelled"
        mac_msgs3 = [m["body"] for m in ops.inbox(mac, "@boss", ack=True)]
        assert any(f"task {gid3} cancelled" in b for b in mac_msgs3)
    finally:
        mac.close()
        gpu.close()
        store.close()
    assert store._board is None
    with pytest.raises(sqlite3.ProgrammingError):
        board1.db.execute("SELECT 1")


# ---------------------------------------------------------------------------
# 2. Remote task creator notices & broken-dependency notices (sweep.py, ops.py)
# ---------------------------------------------------------------------------

def test_p1_02_remote_creator_sweep_and_broken_dep_notices(tmp_path):
    clk = Clock()
    hub = FakeHub()
    mac = _make_xd_bus(tmp_path, "macbook", clk)
    gpu = _make_xd_bus(tmp_path, "gpubox", clk)
    r_mac, r_gpu = hub.relay("macbook"), hub.relay("gpubox")
    deliver = lambda *a: "ok"

    try:
        mac.add_node("lead", "agy", "11111111-1111-4111-8111-111111111111", "orchestrator", None, cwd="/mac")
        gpu.add_node("w1", "agy", "22222222-2222-4222-8222-222222222222", "worker", "macbook/@lead", cwd="/gpu")

        # Authoritative task t1 on macbook created by macbook/@lead, plus authoritative task on gpubox with remote creator.
        with gpu.tx():
            t1_raw = gpu._create_task("macbook/@lead", "@w1", "step 1", "do step 1", ())
            t1 = gpu.set_task_global_id(t1_raw["id"], f"gpubox/{t1_raw['id']}", "gpubox")
            t2_raw = gpu._create_task("macbook/@lead", "@w1", "step 2", "depends on step 1", (t1["id"],))
            t2 = gpu.set_task_global_id(t2_raw["id"], f"gpubox/{t2_raw['id']}", "gpubox")
        gid1 = t1["global_id"]

        # Worker claims t1, goes silent while alive -> remote creator gets silent notice with global ID!
        ops.claim_task(gpu, "@w1", t1["id"])
        clk.advance(gpu.settings.lease + 30.0)
        sweep.sweep(gpu, liveness=lambda a: True, deliver=deliver)
        sync.flush_outbox(gpu, r_gpu)
        sync.pull_and_apply(mac, r_mac, deliver=deliver)
        msgs = [m["body"] for m in ops.inbox(mac, "@lead", ack=True)]
        assert any(f"task {gid1} silent" in b for b in msgs)

        # Now worker fails t1 -> ops._start sends broken-dependency notice for t2 to remote macbook/@lead!
        ops.update_task(gpu, "@w1", t1["id"], "failed", note="boom", deliver=deliver)
        sync.flush_outbox(gpu, r_gpu)
        sync.pull_and_apply(mac, r_mac, deliver=deliver)
        msgs2 = [m["body"] for m in ops.inbox(mac, "@lead", ack=True)]
        assert any(
            f"task {t2['global_id']} cannot start" in b and f"task {gid1} is failed" in b
            for b in msgs2
        )

        # Test remote orphan notice with global ID.
        with gpu.tx():
            t3_raw = gpu._create_task("macbook/@lead", "@w1", "orphan me", "body", ())
            t3 = gpu.set_task_global_id(t3_raw["id"], f"gpubox/{t3_raw['id']}", "gpubox")
        ops.claim_task(gpu, "@w1", t3["id"])
        clk.advance(gpu.settings.lease + 30.0)
        sweep.sweep(gpu, liveness=lambda a: False, deliver=deliver)
        sync.flush_outbox(gpu, r_gpu)
        sync.pull_and_apply(mac, r_mac, deliver=deliver)
        msgs3 = [m["body"] for m in ops.inbox(mac, "@lead", ack=True)]
        assert any(f"task {t3['global_id']} orphaned" in b for b in msgs3)
    finally:
        mac.close()
        gpu.close()


# ---------------------------------------------------------------------------
# 3. Sync ordering, rejected remote task ack, hub_device allowlist, non-starvation
# ---------------------------------------------------------------------------

def test_p1_03a_task_update_req_enqueues_sync_before_creator_wake(tmp_path):
    clk = Clock()
    store = HubStore(tmp_path / "hub", now=clk)
    for d in ("macbook", "gpubox"):
        store.auth.add_device(d)
    hr_mac, hr_gpu = StoreRelay(store, "macbook"), StoreRelay(store, "gpubox")
    mac = _make_xd_bus(tmp_path, "macbook", clk, hub_pathway=True)
    gpu = _make_xd_bus(tmp_path, "gpubox", clk, hub_pathway=True)
    deliver = lambda *a: "ok"

    try:
        mac.add_node("boss", "agy", "11111111-1111-4111-8111-111111111111", "orchestrator", None, cwd="/mac")
        gpu.add_node("w1", "agy", "22222222-2222-4222-8222-222222222222", "worker", "macbook/@boss", cwd="/gpu")

        ops.create_task(mac, "@boss", "gpubox/@w1", "hub task", "body", deliver=deliver)
        sync.flush_outbox(mac, hr_mac)
        sync.pull_and_apply(gpu, hr_gpu, deliver=deliver)
        sync.pull_and_apply(mac, hr_mac, deliver=deliver)
        gid = mac.list_tasks()[0]["global_id"]

        ops.claim_task(gpu, "@w1", gid)
        sync.flush_outbox(gpu, hr_gpu)
        sync.pull_and_apply(gpu, hr_gpu, deliver=deliver)
        sync.pull_and_apply(mac, hr_mac, deliver=deliver)

        ops.update_task(gpu, "@w1", gid, "done", note="ok", report="full report", deliver=deliver)
        sync.flush_outbox(gpu, hr_gpu)

        # Inspect envelopes queued on the hub for macbook: task_sync MUST precede completion wake message!
        envs, _ = store.pull("macbook")
        kinds = [e["kind"] for e in envs]
        assert "task_sync" in kinds and "message" in kinds
        assert kinds.index("task_sync") < kinds.index("message")
    finally:
        mac.close()
        gpu.close()
        store.close()


def test_p1_03b_rejected_task_ack_logs_and_notifies_local_sender(tmp_path):
    clk = Clock()
    hub = FakeHub()
    mac = _make_xd_bus(tmp_path, "macbook", clk)
    gpu = _make_xd_bus(tmp_path, "gpubox", clk)
    r_mac, r_gpu = hub.relay("macbook"), hub.relay("gpubox")
    deliver = lambda *a: "ok"

    try:
        mac.add_node("boss", "agy", "11111111-1111-4111-8111-111111111111", "orchestrator", None, cwd="/mac")
        gpu.add_node("w1", "agy", "22222222-2222-4222-8222-222222222222", "worker", "macbook/@boss", cwd="/gpu")
        gpu.add_node("intruder", "agy", "33333333-3333-4333-8333-333333333333", "worker", None, cwd="/gpu")

        # Authoritative task on macbook, claimed by gpubox/@w1.
        created = ops.create_task(mac, "@boss", "gpubox/@w1", "mac auth task", "body", deliver=deliver)["task"]
        gid = created["global_id"]
        sync.flush_outbox(mac, r_mac)
        sync.pull_and_apply(gpu, r_gpu, deliver=deliver)

        ops.claim_task(gpu, "@w1", gid)
        sync.flush_outbox(gpu, r_gpu)
        sync.pull_and_apply(mac, r_mac, deliver=deliver)
        sync.flush_outbox(mac, r_mac)
        sync.pull_and_apply(gpu, r_gpu, deliver=deliver)

        # Enqueue an unauthorized task_update_req from gpubox/@intruder -> macbook rejects with ack(ok=False).
        bad_env = make_envelope(
            kind="task_update_req",
            from_device="gpubox",
            to_device="macbook",
            sender="gpubox/@intruder",
            recipient="macbook/bus",
            task=gid,
            op_id="op-bad-update-1",
            payload={"worker": "gpubox/@intruder", "state": "done", "note": "spoof"},
        )
        gpu.enqueue_outbox(bad_env)
        sync.flush_outbox(gpu, r_gpu)
        res_mac = sync.pull_and_apply(mac, r_mac, deliver=deliver)
        assert res_mac["rejected"] == 1
        sync.flush_outbox(mac, r_mac)

        res_gpu = sync.pull_and_apply(gpu, r_gpu, deliver=deliver)
        assert res_gpu["applied"] == 1
        log_txt = (gpu.root / "bus.log").read_text(encoding="utf-8")
        assert '"event": "remote_task_rejected"' in log_txt
        intruder_msgs = [m["body"] for m in ops.inbox(gpu, "@intruder", ack=True)]
        assert any("rejected by macbook" in b for b in intruder_msgs)
    finally:
        mac.close()
        gpu.close()


def test_p1_03c_plan_init_hub_auto_includes_hub_device_in_allow_devices(tmp_path):
    plan = remote.plan_init(
        tmp_path / "bus",
        pathway="hub",
        device_id="macbook",
        hub_url="https://10.0.0.1:8765",
        allow_devices=["gpubox"],
    )
    assert plan["config"]["relay"]["allow_devices"] == ["gpubox", "hub"]

    plan_custom = remote.plan_init(
        tmp_path / "bus2",
        pathway="hub",
        device_id="macbook",
        hub_url="https://10.0.0.1:8765",
        hub_device="central",
        allow_devices=["gpubox"],
    )
    assert plan_custom["config"]["relay"]["allow_devices"] == ["gpubox", "central"]

    # Also verify daemon._load_allow_devices adds hub_device on existing pre-fix hub config.json files.
    bdir = tmp_path / "existing"
    bdir.mkdir()
    (bdir / "config.json").write_text(json.dumps({
        "settings": {"device_id": "macbook", "cross_device": True},
        "relay": {"pathway": "hub", "url": "https://10.0.0.1:8765", "allow_devices": ["gpubox"]},
    }), encoding="utf-8")
    assert daemon._load_allow_devices(bdir) == ["gpubox", "hub"]


def test_p1_03d_hub_pull_stalled_files_do_not_starve_messages_or_later_files(tmp_path):
    clk = Clock()
    store = HubStore(tmp_path / "hub", now=clk)
    for d in ("macbook", "gpubox"):
        store.auth.add_device(d)
    r_mac = StoreRelay(store, "macbook")
    r_gpu = StoreRelay(store, "gpubox")
    gpu = _make_xd_bus(tmp_path, "gpubox", clk)
    deliver = lambda *a: "ok"

    try:
        gpu.add_node("w1", "agy", "22222222-2222-4222-8222-222222222222", "worker", None, cwd="/gpu")
        missing_sha = "a" * 64

        # Push 105 stalled file envelopes (missing chunk blob) ahead of 1 message and 1 ready file envelope.
        for i in range(105):
            fid = f"a{i:011x}"
            r_mac.push(make_envelope(
                kind="file",
                from_device="macbook",
                to_device="gpubox",
                sender="macbook/@boss",
                recipient="gpubox/@w1",
                chunks=[missing_sha],
                payload={"file": {"id": fid, "name": f"f{i}.txt", "bytes": 5, "sha256": missing_sha}},
            ))

        r_mac.push(make_envelope(
            kind="message",
            from_device="macbook",
            to_device="gpubox",
            sender="macbook/@boss",
            recipient="gpubox/@w1",
            payload={"text": "urgent wake behind 105 stalled files"},
        ))

        good_data = b"ready file content"
        good_sha = hashlib.sha256(good_data).hexdigest()
        ready_fid = "b00000000001"
        r_mac.put_blob(good_sha, good_data)
        r_mac.push(make_envelope(
            kind="file",
            from_device="macbook",
            to_device="gpubox",
            sender="macbook/@boss",
            recipient="gpubox/@w1",
            chunks=[good_sha],
            payload={"file": {"id": ready_fid, "name": "ok.txt", "bytes": len(good_data), "sha256": good_sha}},
        ))

        # Cycle 1: non-file message is injected alongside stalled files and delivered immediately!
        sync.pull_and_apply(gpu, r_gpu, deliver=deliver)
        inbox1 = [m["body"] for m in ops.inbox(gpu, "@w1", ack=True)]
        assert any("urgent wake behind 105 stalled files" in b for b in inbox1)

        # Cycle 2: cursor rotated past the first batch of stalled files so ready_fid (seq 107) arrives & completes!
        sync.pull_and_apply(gpu, r_gpu, deliver=deliver)
        got = files.get(gpu, "@w1", ready_fid)
        assert Path(got["path"]).read_bytes() == good_data

        # Meanwhile all 105 stalled file envelopes remain unacked on the hub for retry!
        unacked_cnt = store.db.execute(
            "SELECT COUNT(*) FROM hub_envelopes WHERE to_device='gpubox' AND acked_at IS NULL"
        ).fetchone()[0]
        assert unacked_cnt == 105
    finally:
        gpu.close()
        store.close()


def test_p1_03e_folder_relay_missing_blob_and_pending_file_cursor_advance(tmp_path):
    clk = Clock()
    folder = tmp_path / "sync-folder"
    folder.mkdir()
    r_a = FolderRelay(folder, "deva", cipher=None, now=clk)
    r_b = FolderRelay(folder, "devb", cipher=None, now=clk)
    r_c = FolderRelay(folder, "devc", cipher=None, now=clk)
    bus_c = _make_xd_bus(tmp_path, "devc", clk)
    deliver = lambda *a: "ok"

    try:
        bus_c.add_node("w1", "agy", "22222222-2222-4222-8222-222222222222", "worker", None, cwd="/c")

        # 1) Missing report blob on deva line 2 must NOT block deva line 1 cursor or devb cursor!
        r_a.push(make_envelope(
            kind="message", from_device="deva", to_device="devc",
            sender="deva/@boss", recipient="devc/@w1", payload={"text": "from deva line 1"},
        ))
        rep_bytes = b"report body from deva"
        rep_sha = hashlib.sha256(rep_bytes).hexdigest()
        r_a.push(make_envelope(
            kind="task_sync", from_device="deva", to_device="devc",
            sender="deva/bus", recipient="devc/bus", task="deva/1",
            blob={"sha256": rep_sha, "bytes": len(rep_bytes)},
            payload={
                "global_id": "deva/1", "authority": "deva", "version": 2,
                "creator": "deva/@boss", "assignee": "devc/@w1", "owner": "devc/@w1",
                "title": "t", "body": "b", "state": "done", "note": "ok",
                "created_at": clk(), "updated_at": clk(), "ended_at": clk(),
                "lease_until": None, "after": [],
            },
        ))
        r_b.push(make_envelope(
            kind="message", from_device="devb", to_device="devc",
            sender="devb/@boss", recipient="devc/@w1", payload={"text": "from devb line 1"},
        ))

        res1 = sync.pull_and_apply(bus_c, r_c, deliver=deliver, relay_name="folder")
        assert res1["applied"] == 2 and res1["skipped"] == 1
        cur1 = json.loads(bus_c.relay_cursor_get("folder"))["offsets"]
        assert any(k.startswith("devb/") and v > 0 for k, v in cur1.items())
        assert any(k.startswith("deva/") and v > 0 for k, v in cur1.items())

        # Next pull before blob arrives only reads 1 line (deva line 2), NOT deva line 1 or devb line 1!
        pulled_mid, _ = r_c.pull(bus_c.relay_cursor_get("folder"))
        assert len(pulled_mid) == 1 and pulled_mid[0]["kind"] == "task_sync"

        # Now deva uploads the report blob -> deva line 2 applies and cursor advances to EOF!
        r_a.put_blob(rep_sha, rep_bytes)
        res2 = sync.pull_and_apply(bus_c, r_c, deliver=deliver, relay_name="folder")
        assert res2["applied"] == 1
        assert bus_c.task_by_global_id("deva/1")["state"] == "done"

        # 2) Pending multi-chunk file envelope records in DB and advances FolderRelay cursor immediately!
        c1, c2 = b"x" * files.FILE_CHUNK, b"chunk-two!"
        s1, s2 = hashlib.sha256(c1).hexdigest(), hashlib.sha256(c2).hexdigest()
        full_sha = hashlib.sha256(c1 + c2).hexdigest()
        pend_fid = "c00000000001"
        r_a.put_blob(s1, c1)  # s2 not uploaded yet!
        r_a.push(make_envelope(
            kind="file", from_device="deva", to_device="devc",
            sender="deva/@boss", recipient="devc/@w1",
            chunks=[s1, s2],
            payload={"file": {"id": pend_fid, "name": "two.bin", "bytes": len(c1) + len(c2), "sha256": full_sha}},
        ))

        sync.pull_and_apply(bus_c, r_c, deliver=deliver, relay_name="folder")
        assert files.row(bus_c, pend_fid)["state"] == "receiving"

        # Subsequent pull reads ZERO envelopes from JSONL inbox (cursor already past the file envelope)!
        pulled_after, _ = r_c.pull(bus_c.relay_cursor_get("folder"))
        assert pulled_after == []

        # Upload chunk 2 and advance past outbox_retry_after -> resume_receiving completes & acks the file!
        r_a.put_blob(s2, c2)
        clk.advance(bus_c.settings.outbox_retry_after + 1.0)
        res3 = sync.pull_and_apply(bus_c, r_c, deliver=deliver, relay_name="folder")
        assert res3["applied"] == 1
        got = files.get(bus_c, "@w1", pend_fid)
        assert Path(got["path"]).read_bytes() == c1 + c2
    finally:
        bus_c.close()


# ---------------------------------------------------------------------------
# 4. Sleep-safe Bus.lock_renew
# ---------------------------------------------------------------------------

def test_p1_04_lock_renew_survives_host_sleep_past_ttl(tmp_path):
    clk = Clock()
    bus = Bus(root=tmp_path / "bus", now=clk)
    try:
        assert bus.lock_acquire("daemon", "owner-1") is True
        # Simulate macOS sleep for 1 hour (>> lock_ttl = 120s) with no competing process.
        clk.advance(3600.0)
        assert bus.lock_renew("daemon", "owner-1") is True

        # If lock expires again and owner-2 legitimately acquires it, owner-1 can no longer renew.
        clk.advance(3600.0)
        assert bus.lock_acquire("daemon", "owner-2") is True
        assert bus.lock_renew("daemon", "owner-1") is False
        assert bus.lock_renew("daemon", "owner-2") is True
    finally:
        bus.close()


# ---------------------------------------------------------------------------
# 5. Fail-closed allow_devices reload in daemon.run_loop
# ---------------------------------------------------------------------------

def test_p1_05_daemon_allow_devices_fail_closed(tmp_path):
    clk = Clock()
    hub = FakeHub()

    # 1) Invalid initial config.json raises BusError immediately instead of running with allow_devices=None.
    bad_root = tmp_path / "bad-bus"
    bad_bus = Bus(root=bad_root, settings=Settings(device_id="macbook", cross_device=True), now=clk)
    (bad_root / "config.json").write_text("{broken json", encoding="utf-8")
    try:
        with pytest.raises(BusError, match="invalid config.json"):
            daemon.run_loop(bad_bus, hub.relay("macbook"), interval=0.01, max_cycles=1)
    finally:
        bad_bus.close()

    # 2) Mid-loop corrupted config.json preserves previous last_allow (fail-closed!).
    good_root = tmp_path / "good-bus"
    good_root.mkdir()
    cfg_path = good_root / "config.json"
    cfg_path.write_text(json.dumps({
        "settings": {"device_id": "macbook", "cross_device": True},
        "relay": {"pathway": "folder", "folder": str(tmp_path / "f"), "allow_devices": ["trusted"]},
    }), encoding="utf-8")
    bus = Bus(root=good_root, now=clk)
    bus.add_node("boss", "agy", "11111111-1111-4111-8111-111111111111", "orchestrator", None, cwd="/mac")
    r_mac = hub.relay("macbook")
    r_evil = hub.relay("intruder")
    try:
        orig_run_once = daemon.run_once
        seen_allows = []

        def spy_run_once(*args, **kwargs):
            seen_allows.append(kwargs.get("allow_devices"))
            out = orig_run_once(*args, **kwargs)
            if len(seen_allows) == 1:
                cfg_path.write_text(
                    '{"settings":{"device_id":"macbook","cross_device":true},"relay":"not-a-dict"}',
                    encoding="utf-8",
                )
                r_evil.push(make_envelope(
                    kind="message", from_device="intruder", to_device="macbook",
                    sender="intruder/@spy", recipient="macbook/@boss", payload={"text": "sneak"},
                ))
            return out

        daemon.run_once = spy_run_once
        try:
            daemon.run_loop(bus, r_mac, interval=0.0, max_cycles=2, deliver=lambda *a: "ok")
        finally:
            daemon.run_once = orig_run_once

        assert seen_allows == [["trusted"], ["trusted"]]
        assert ops.inbox(bus, "@boss", ack=False) == []
        log_txt = (good_root / "bus.log").read_text(encoding="utf-8")
        assert '"daemon_config_error"' in log_txt
        assert '"envelope_untrusted_device"' in log_txt
    finally:
        bus.close()


# ---------------------------------------------------------------------------
# 6. Catch http.client.HTTPException in agy_run_state
# ---------------------------------------------------------------------------

def test_p1_06_agy_run_state_catches_http_exception(monkeypatch):
    vals = {"ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:54321", "ANTIGRAVITY_CSRF_TOKEN": "secret"}
    conv = "11111111-1111-4111-8111-111111111111"

    for exc in (http.client.BadStatusLine("garbage"), http.client.RemoteDisconnected("closed")):
        class BrokenOpener:
            def open(self, req, timeout=None, _exc=exc):
                raise _exc

        monkeypatch.setattr(agy_adapter.urllib.request, "build_opener", lambda *a, **k: BrokenOpener())
        assert agy_adapter.agy_run_state(vals, conv) is None


# ---------------------------------------------------------------------------
# 7. Stop agy-pre re-injecting bound_* wakes on every tool step after bus_inbox
# ---------------------------------------------------------------------------

def test_p1_07_agy_pre_stops_reinjecting_bound_after_verified_inbox_read(tmp_path, monkeypatch):
    bus = Bus(root=tmp_path / "bus")
    conv = "11111111-1111-4111-8111-111111111111"
    try:
        bus.add_node("g1", "agy", conv, "worker", None, cwd="/proj")
        m1 = bus.add_message("user:macos", "@g1", "[bus from user:macos] secret doc", state="queued",
                             expected_native=f"agy:{conv}")
        m2 = bus.add_message("user:macos", "@g1", "[bus from user:macos] passive doc", state="passive",
                             expected_native=f"agy:{conv}")
        raw_state = lambda mid: bus.db.execute("SELECT state FROM messages WHERE id=?", (mid,)).fetchone()[0]
        assert raw_state(m1["id"]) == "bound_queued" and raw_state(m2["id"]) == "bound_passive"

        monkeypatch.setattr(mcp_server, "_verified_agy_session_id", lambda **k: f"agy:{conv}")

        # Step 0: agy_pre injects wake pointer naming bus_ack(message_id=...), NOT bus_inbox(ack=true).
        out0, _ = hooks.agy_pre(bus, {"conversationId": conv, "invocationNum": 0})
        ctx0 = out0["injectSteps"][0]["systemMessage"]["systemMessage"]
        assert f"bus_ack(message_id={m1['id']})" in ctx0 and "bus_inbox(ack=true)" not in ctx0

        # Unverified MCP inbox read hides bound messages and leaves them bound_queued / bound_passive.
        assert ops.inbox(bus, "@g1", ack=False, verified_native=None, require_verified=True) == []
        assert raw_state(m1["id"]) == "bound_queued"

        # Verified bus_inbox(ack=False) surfaces both messages and transitions them to bound_delivered!
        got = ops.inbox(bus, "@g1", ack=False, verified_native=f"agy:{conv}", require_verified=True)
        assert {m["id"] for m in got} == {m1["id"], m2["id"]}
        assert raw_state(m1["id"]) == "bound_delivered"
        assert raw_state(m2["id"]) == "bound_delivered"

        # Subsequent tool steps (invocationNum=1, 2) do NOT re-inject the wake pointer!
        for step in (1, 2):
            out_next, _ = hooks.agy_pre(bus, {"conversationId": conv, "invocationNum": step})
            assert out_next == {}
    finally:
        bus.close()


# ---------------------------------------------------------------------------
# 8. Host executable & custom profile verification (mcp_server.py)
# ---------------------------------------------------------------------------

@pytest.mark.skipif(oslayer.IS_WINDOWS, reason="POSIX uid/mode verification test")
def test_p1_08_trusted_exes_and_custom_profile_dirs(tmp_path, monkeypatch):
    fake_home = tmp_path / "real_home"
    fake_home.mkdir(mode=0o700)
    monkeypatch.setattr(mcp_server, "_passwd_home", lambda: fake_home)

    # Attacker env vars must be ignored in favor of _passwd_home().
    evil_home = tmp_path / "evil_home"
    (evil_home / ".volta/bin").mkdir(parents=True)
    evil_bin = evil_home / ".volta/bin/codex"
    evil_bin.write_text("#!/bin/sh\n", encoding="utf-8")
    evil_bin.chmod(0o755)
    monkeypatch.setenv("HOME", str(evil_home))
    monkeypatch.setenv("AGY_PROFILE_REAL_HOME", str(evil_home))

    # Populate version-manager & agy.*.old binaries under _passwd_home().
    nvm_bin = fake_home / ".nvm/versions/node/v22.2.0/bin"
    nvm_pkg_vendor = fake_home / ".nvm/versions/node/v22.2.0/lib/node_modules/@openai/codex/vendor/arm64/codex"
    nvm_bin.mkdir(parents=True, mode=0o755)
    nvm_pkg_vendor.mkdir(parents=True, mode=0o755)
    codex_js = nvm_pkg_vendor.parent.parent.parent / "bin/codex.js"
    codex_js.parent.mkdir(parents=True, exist_ok=True)
    codex_js.write_text("#!/usr/bin/env node\n", encoding="utf-8")
    codex_js.chmod(0o755)
    codex_native = nvm_pkg_vendor / "codex"
    codex_native.write_text("#!/bin/sh\n", encoding="utf-8")
    codex_native.chmod(0o755)
    (nvm_bin / "codex").symlink_to(codex_js)

    agy_dir = fake_home / ".gemini/bin"
    agy_dir.mkdir(parents=True, mode=0o755)
    agy_old = agy_dir / "agy.1700000000.old"
    agy_old.write_text("#!/bin/sh\n", encoding="utf-8")
    agy_old.chmod(0o755)

    # World-writable version-manager dir must be rejected.
    ww_bin = fake_home / ".nvm/versions/node/v_world_writable/bin"
    ww_bin.mkdir(parents=True)
    ww_bin.chmod(0o777)
    ww_codex = ww_bin / "codex"
    ww_codex.write_text("#!/bin/sh\n", encoding="utf-8")
    ww_codex.chmod(0o755)

    codex_trusted = mcp_server._trusted_exe_realpaths(("codex",))
    assert os.path.realpath(codex_js) in codex_trusted
    assert os.path.realpath(codex_native) in codex_trusted
    assert os.path.realpath(evil_bin) not in codex_trusted
    assert os.path.realpath(ww_codex) not in codex_trusted

    agy_trusted = mcp_server._trusted_exe_realpaths(("agy",))
    assert os.path.realpath(agy_old) in agy_trusted

    # Custom CLAUDE_CONFIG_DIR from host_pid's kernel env is accepted when owned by uid!
    custom_claude_cfg = tmp_path / "claude-profile"
    sdir = custom_claude_cfg / "sessions"
    sdir.mkdir(parents=True, mode=0o700)
    sid = "11111111-1111-4111-8111-111111111111"
    fake_claude_exe = fake_home / ".local/bin/claude"
    fake_claude_exe.parent.mkdir(parents=True, exist_ok=True)
    fake_claude_exe.write_text("#!/bin/sh\n", encoding="utf-8")
    fake_claude_exe.chmod(0o755)
    pstart = "Mon Dec 29 00:00:00 2026"
    (sdir / "4242.json").write_text(
        json.dumps({"pid": 4242, "sessionId": sid, "procStart": pstart}),
        encoding="utf-8",
    )

    monkeypatch.setattr(mcp_server.oslayer, "proc_start", lambda pid: pstart)
    monkeypatch.setattr(mcp_server.oslayer, "pid_alive", lambda pid: pid == 4242)
    host = mcp_server._verified_claude_host(
        ppid=4242,
        pid_exe=lambda pid: os.path.realpath(fake_claude_exe) if pid == 4242 else None,
        pid_ppid=lambda pid: 1,
        trusted_claude={os.path.realpath(fake_claude_exe)},
        trusted_uv=set(),
        stdin_from=lambda pid: pid == 4242,
        pid_args_env=lambda pid: (["claude"], {"CLAUDE_CONFIG_DIR": str(custom_claude_cfg)}) if pid == 4242 else ([], {}),
    )
    assert host is not None and host[3] == f"claude:{sid}"

    # Custom AGY_DAEMON_DIR and --app_data_dir from agy_pid's kernel argv/env are accepted!
    custom_daemon = tmp_path / "agy-daemon"
    custom_appdata = tmp_path / "agy-appdata"
    custom_daemon.mkdir(mode=0o700)
    (custom_appdata / "daemon").mkdir(parents=True, mode=0o700)
    custom_appdata.chmod(0o700)
    monkeypatch.setattr(
        mcp_server, "_pid_args_and_env",
        lambda pid: (["agy", f"--app_data_dir={custom_appdata}"], {"AGY_DAEMON_DIR": str(custom_daemon)}),
    )
    cli_dirs = [os.path.realpath(d) for d in mcp_server._trusted_agy_cli_dirs(9999)]
    assert os.path.realpath(custom_daemon) in cli_dirs
    assert os.path.realpath(custom_appdata) in cli_dirs


# ---------------------------------------------------------------------------
# 9. Server.outgoing on shared agy hosts & unjoined Codex
# ---------------------------------------------------------------------------

def test_p1_09_server_outgoing_shared_agy_and_unjoined_codex(tmp_path, monkeypatch):
    bus = Bus(root=tmp_path / "bus")
    c1 = "11111111-1111-4111-8111-111111111111"
    c2 = "22222222-2222-4222-8222-222222222222"
    try:
        # Shared agy host: two conversations share one parent agy process.
        srv_agy = mcp_server.Server(bus=bus, agent="agy")
        monkeypatch.setattr(srv_agy, "detected", f"agy:{c1}")
        monkeypatch.setattr(srv_agy, "_agy_server_is_shared", lambda conv: True)
        monkeypatch.setattr(srv_agy, "verified_native", lambda: None)
        # Unjoined on shared agy host MUST NOT fall back to MCP server process os.getcwd()!
        assert srv_agy.outgoing(["secret.txt"]).cwd is None

        # On a shared agy host where verified_native() is None, model-supplied me="@g2" MUST NOT select @g2's cwd!
        bus.add_node("g1", "agy", c1, "worker", None, cwd="/proj/g1")
        bus.add_node("g2", "agy", c2, "worker", None, cwd="/proj/g2")
        monkeypatch.setattr(srv_agy, "detected", None)
        monkeypatch.setattr(srv_agy, "_agy_parent_owns_conv", lambda conv: conv in (c1, c2))
        assert srv_agy.outgoing(["ok.txt"], me="@g2").cwd is None

        # When verified_native() proves c1, outgoing() selects @g1's cwd (and refuses @g2's cwd even if me="@g2"!).
        monkeypatch.setattr(srv_agy, "verified_native", lambda: f"agy:{c1}")
        assert srv_agy.outgoing(["ok.txt"], me="@g1").cwd == "/proj/g1"
        assert srv_agy.outgoing(["ok.txt"], me="@g2").cwd == "/proj/g1"

        # Unjoined Codex with codex_thread falls back to adapters.codex.cwd_native!
        codex_home = tmp_path / "codex_home"
        codex_home.mkdir()
        tid = "33333333-3333-4333-8333-333333333333"
        db_con = sqlite3.connect(codex_home / "state_1.sqlite")
        db_con.execute("CREATE TABLE threads (id TEXT PRIMARY KEY, cwd TEXT, model TEXT, reasoning_effort TEXT)")
        db_con.execute("INSERT INTO threads VALUES (?, ?, ?, ?)", (tid, "/proj/codex-unjoined", "gpt-5", "high"))
        db_con.commit()
        db_con.close()
        monkeypatch.setenv("CODEX_HOME", str(codex_home))

        srv_codex = mcp_server.Server(bus=bus, agent="codex")
        srv_codex.codex_thread = tid
        assert srv_codex.outgoing(["a.txt"]).cwd == "/proj/codex-unjoined"
    finally:
        bus.close()


# ---------------------------------------------------------------------------
# 10. Finder Quick Action skips maybe_sweep & alerts on bad config.json
# ---------------------------------------------------------------------------

def test_p1_10_finder_send_skips_sweep_and_alerts_on_bad_config(tmp_path, monkeypatch):
    bad_dir = tmp_path / "bad-bus"
    bad_dir.mkdir()
    (bad_dir / "config.json").write_text("{corrupt json", encoding="utf-8")
    sample = tmp_path / "doc.txt"
    sample.write_text("hello", encoding="utf-8")

    monkeypatch.setenv("AGENT_BUS_DIR", str(bad_dir))
    monkeypatch.setattr(macos.sys, "platform", "darwin")
    monkeypatch.setattr(cli, "in_agent_shell", lambda: False)
    monkeypatch.setattr(cli, "maybe_sweep", lambda *a, **k: (_ for _ in ()).throw(AssertionError("maybe_sweep called!")))
    alerts: list[tuple[str, str]] = []
    monkeypatch.setattr(macos, "_osascript_alert", lambda title, msg: (alerts.append((title, msg)), True)[1])

    rc = cli.run(["macos", "finder-send", str(sample)])
    assert rc == 0  # alerted=True returns 0 after displaying user alert instead of silent crash
    assert len(alerts) == 1 and "Expecting property name" in alerts[0][1]


# ---------------------------------------------------------------------------
# 11. File & bound edge cases (readdress, same-name rejoin, unbound get, gc/sweep)
# ---------------------------------------------------------------------------

def test_p1_11_file_and_bound_edge_cases(tmp_path):
    clk = Clock()
    bus = Bus(root=tmp_path / "bus", now=clk)
    proj = tmp_path / "proj"
    (proj / ".git").mkdir(parents=True)
    doc = proj / "note.txt"
    doc.write_text("confidential payload", encoding="utf-8")
    deliver = lambda *a: "ok"

    try:
        conv1 = "11111111-1111-4111-8111-111111111111"
        conv2 = "22222222-2222-4222-8222-222222222222"
        conv3 = "33333333-3333-4333-8333-333333333333"
        bus.add_node("sender", "agy", conv1, "orchestrator", None, cwd=str(proj))
        bus.add_node("other", "agy", conv3, "worker", None, cwd=str(proj))

        # 1) Send unbound file to unjoined agy:conv2 -> unrelated @other CANNOT fetch it; join & rename move files!
        sent = ops.send_message(bus, "@sender", f"agy:{conv2}", "here", deliver=deliver, paths=[str(doc)])
        fid = sent["files"][0]["id"]
        with pytest.raises(BusError, match="not @other"):
            files.get(bus, "@other", fid)

        # Join agy:conv2 as @worker -> readdress moves files.recipient to @worker; rename @worker -> @w_new moves too!
        ops.join(bus, {"kind": "agy", "native_id": conv2, "cwd": str(proj), "raw": [f"agy:{conv2}"], "display": conv2},
                 name="worker", role="worker", lead="none", deliver=deliver)
        assert files.row(bus, fid)["recipient"] == "@worker"
        ops.rename(bus, "@worker", None, "w_new", deliver=deliver)
        assert files.row(bus, fid)["recipient"] == "@w_new"
        got = files.get(bus, "@w_new", fid)
        assert got["state"] == "fetched"

        # 2) Same-name rejoin resets failed bound_queued retry count/error!
        bf = files.Outgoing([str(doc)], None, confirm_outside=lambda *a: True, use_caller_cwd=False)
        sent_b = ops.send_message(
            bus, "user:macos", "@w_new", "bound msg",
            deliver=lambda *a: (_ for _ in ()).throw(BusError("temp fail")),
            paths=bf, expected_binding=("agy", conv2),
        )
        bmid = sent_b["id"]
        bfid = sent_b["files"][0]["id"]
        raw_bstate = lambda mid: bus.db.execute("SELECT state FROM messages WHERE id=?", (mid,)).fetchone()[0]
        assert bus.message(bmid)["error"] == "temp fail" and bus.message(bmid)["attempts"] == 1
        bus.delete_node("w_new", why="test")

        # While @w_new is absent from nodes, sweep MUST NOT waste retries on bound_queued @w_new!
        clk.advance(bus.settings.retry_after + 5.0)
        acts_missing = sweep.sweep(bus, liveness=lambda a: True, deliver=deliver)
        assert ("retry", bmid) not in acts_missing

        # Rejoin under the EXACT SAME name @w_new -> trigger resets error=NULL, attempts=0!
        bus.add_node("w_new", "agy", conv2, "worker", None, cwd=str(proj))
        rejoined_msg = bus.message(bmid)
        assert raw_bstate(bmid) == "bound_queued"
        assert rejoined_msg["error"] is None and rejoined_msg["attempts"] == 0

        # 3) Orphaned bound_ready file whose bound message bounces is expired by sweep (and gc)!
        clk.advance(bus.settings.message_ttl + 10.0)
        sweep.sweep(bus, liveness=lambda a: True, deliver=deliver)
        assert bus.message(bmid)["state"] == "bounced"
        assert files.row(bus, bfid)["state"] == "expired"
    finally:
        bus.close()


# ---------------------------------------------------------------------------
# 12. Subprocess timeouts & /bin/ps path
# ---------------------------------------------------------------------------

def test_p1_12_subprocess_timeouts_and_ps_path(monkeypatch):
    # 1) macos osascript timeouts (300 / 120 / 10).
    seen_timeouts: list[tuple[str, float | None]] = []

    def fake_osascript(script, fields, timeout=30.0):
        tag = "pick" if script == macos._PICK_SCRIPT else ("alert" if script == macos._ALERT_SCRIPT else "notify")
        seen_timeouts.append((tag, timeout))
        return subprocess.CompletedProcess(args=["osascript"], returncode=0, stdout="1. target\n", stderr="")

    monkeypatch.setattr(macos, "_run_osascript_private", fake_osascript)
    macos._osascript_pick("Send to agent-bus", "prompt", ["1. target"])
    macos._osascript_alert("Send to agent-bus", "err")
    macos._osascript_notify("agent-bus", "ok")
    assert seen_timeouts == [("pick", 300), ("alert", 120), ("notify", 10)]

    # 2) posix.parent_chain uses /bin/ps (when executable) with timeout=2 and handles TimeoutExpired cleanly.
    from agent_bus.oslayer import posix as posix_os
    ps_calls = []

    def fake_ps_run(cmd, **kw):
        ps_calls.append((cmd, kw.get("timeout")))
        raise subprocess.TimeoutExpired(cmd, kw.get("timeout", 2))

    monkeypatch.setattr(posix_os.subprocess, "run", fake_ps_run)
    assert posix_os.parent_chain(12345) == []
    assert ps_calls[0][1] == 2
    if os.path.isfile("/bin/ps"):
        assert ps_calls[0][0][0] == "/bin/ps"

    # 3) timer._default_runner passes timeout=15 and converts TimeoutExpired to rc=124.
    timer_calls = []

    def fake_timer_run(cmd, **kw):
        timer_calls.append((cmd, kw.get("timeout")))
        raise subprocess.TimeoutExpired(cmd, kw.get("timeout", 15))

    monkeypatch.setattr(timer.subprocess, "run", fake_timer_run)
    plan = {"write": {}, "delete": [], "commands": [["launchctl", "list"]]}
    res = timer.apply(plan)
    assert timer_calls[0][1] == 15
    assert res[0]["code"] == 124


# ---------------------------------------------------------------------------
# 13. Eliminate macOS lsof hangs via subprocess-free XNU libproc
# ---------------------------------------------------------------------------

@pytest.mark.skipif(sys.platform != "darwin", reason="macOS libproc test")
def test_p1_13_macos_libproc_no_lsof(tmp_path, monkeypatch):
    from agent_bus.oslayer import posix as posix_os

    lock_file = tmp_path / "ide.lock"
    lock_file.write_text("lock", encoding="utf-8")
    real_lock = os.path.realpath(lock_file)

    orig_run = subprocess.run
    orig_popen = subprocess.Popen

    def forbid_lsof(cmd, *a, **k):
        prog = cmd[0] if isinstance(cmd, (list, tuple)) and cmd else str(cmd)
        if "lsof" in str(prog):
            raise AssertionError(f"lsof must never be spawned on macOS: {cmd}")
        return orig_run(cmd, *a, **k)

    class ForbidLsofPopen(orig_popen):
        def __init__(self, cmd, *a, **k):
            prog = cmd[0] if isinstance(cmd, (list, tuple)) and cmd else str(cmd)
            if "lsof" in str(prog):
                raise AssertionError(f"lsof must never be spawned on macOS: {cmd}")
            super().__init__(cmd, *a, **k)

    monkeypatch.setattr(subprocess, "run", forbid_lsof)
    monkeypatch.setattr(subprocess, "Popen", ForbidLsofPopen)

    with open(lock_file, "rb") as fh:
        assert fh.fileno() >= 0
        opened = posix_os.open_files(os.getpid())
        assert real_lock in {os.path.realpath(p) for p in opened}
        assert real_lock in mcp_server._pid_open_files(os.getpid())

    # Verify pipe peer detection via PROC_PIDFDPIPEINFO without lsof.
    r_fd, w_fd = os.pipe()
    child = orig_popen([sys.executable, "-c", "import sys; sys.stdin.read()"], stdin=r_fd)
    os.close(r_fd)
    try:
        assert posix_os.darwin_stdin_from(os.getpid(), self_pid=child.pid) is True
        assert posix_os.darwin_stdin_from(1, self_pid=child.pid) is False
    finally:
        os.close(w_fd)
        child.wait(timeout=5)

    # Verify AF_UNIX socketpair peer detection via PROC_PIDFDSOCKETINFO without lsof.
    s_child, s_parent = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    child2 = orig_popen([sys.executable, "-c", "import sys; sys.stdin.read()"], stdin=s_child.fileno())
    s_child.close()
    try:
        assert posix_os.darwin_stdin_from(os.getpid(), self_pid=child2.pid) is True
    finally:
        s_parent.close()
        child2.wait(timeout=5)


# ---------------------------------------------------------------------------
# 14. Process-tree kill on timeout (oslayer.run_isolated) & GitRelay._git_env
# ---------------------------------------------------------------------------

def test_p1_14_run_isolated_kills_grandchild_and_git_env(tmp_path, monkeypatch):
    gpid_file = tmp_path / "grandchild.pid"
    script = (
        "import pathlib, subprocess, sys, time\n"
        "g = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])\n"
        f"pathlib.Path({str(gpid_file)!r}).write_text(str(g.pid))\n"
        "time.sleep(30)\n"
    )
    t0 = time.monotonic()
    with pytest.raises(subprocess.TimeoutExpired):
        oslayer.run_isolated([sys.executable, "-c", script], timeout=0.6)
    elapsed = time.monotonic() - t0
    assert elapsed < 5.0  # communicate() must NOT block 30s waiting on grandchild stdout!

    assert gpid_file.is_file()
    gpid = int(gpid_file.read_text().strip())
    deadline = time.monotonic() + 2.0
    while time.monotonic() < deadline and oslayer.pid_alive(gpid):
        time.sleep(0.05)
    assert not oslayer.pid_alive(gpid)

    # Verify GitRelay._git_env sets batch non-interactive SSH/credential guards, while preserving custom SSH config.
    monkeypatch.delenv("GIT_SSH_COMMAND", raising=False)
    monkeypatch.delenv("GIT_SSH", raising=False)
    gr = object.__new__(GitRelay)
    gr.workdir = tmp_path / "no-git-dir"
    gr._custom_ssh_configured = (False, False)
    env = gr._git_env()
    assert env["GIT_TERMINAL_PROMPT"] == "0"
    assert env["SSH_ASKPASS_REQUIRE"] == "never"
    assert env["GCM_INTERACTIVE"] == "never"
    assert "BatchMode=yes" in env["GIT_SSH_COMMAND"]

    # When GIT_SSH or git config core.sshCommand is set, _git_env must NOT clobber it with fallback GIT_SSH_COMMAND!
    monkeypatch.setenv("GIT_SSH", "/custom/ssh-wrapper")
    env_custom_var = gr._git_env()
    assert "GIT_SSH_COMMAND" not in env_custom_var
    monkeypatch.delenv("GIT_SSH", raising=False)
    gr._custom_ssh_configured = (False, True)
    assert "GIT_SSH_COMMAND" not in gr._git_env()


# ---------------------------------------------------------------------------
# 15. Windows Named Pipe overlapped WriteFile timeout
# ---------------------------------------------------------------------------

def test_p1_15_windows_overlapped_pipe_write_timeout(monkeypatch):
    from agent_bus.oslayer import windows as win_os

    class OverlappedFakeK32:
        def __init__(self, wait_rc: int):
            self.wait_rc = wait_rc
            self.err = 0
            self.closed: list[int] = []
            self.cancelled = False

        def CreateFileW(self, name, access, share, sa, disp, flags, tpl):
            assert flags & win_os.FILE_FLAG_OVERLAPPED
            return 101

        def CreateEventW(self, sa, manual, initial, name):
            return 202

        def ResetEvent(self, h):
            return 1

        def WriteFile(self, h, data, size, written_ptr, ov_ptr):
            self.last_size = size
            self.err = win_os.ERROR_IO_PENDING
            return 0

        def WaitForSingleObject(self, h, ms):
            return self.wait_rc

        def CancelIoEx(self, h, ov_ptr):
            self.cancelled = True
            return 1

        def GetOverlappedResult(self, h, ov_ptr, transferred_ptr, wait):
            if self.cancelled:
                self.err = 995  # ERROR_OPERATION_ABORTED
                return 0
            cnt = ctypes.cast(transferred_ptr, ctypes.POINTER(win_os.DWORD))
            cnt[0] = self.last_size
            return 1

        def FlushFileBuffers(self, h):
            return 1

        def CloseHandle(self, h):
            self.closed.append(h)
            return 1

    # Case A: overlapped write completes inside timeout.
    k_ok = OverlappedFakeK32(win_os.WAIT_OBJECT_0)
    monkeypatch.setattr(win_os, "kernel32", lambda: k_ok)
    monkeypatch.setattr(win_os, "last_error", lambda: k_ok.err)
    assert win_os.post_local(r"\\.\pipe\test", b"hello\n", timeout=1.0) is None
    assert sorted(k_ok.closed) == [101, 202]
    assert k_ok.cancelled is False

    # Case B: stalled pipe times out -> CancelIoEx + handle cleanup + TimeoutError!
    k_to = OverlappedFakeK32(0x00000102)  # WAIT_TIMEOUT
    monkeypatch.setattr(win_os, "kernel32", lambda: k_to)
    monkeypatch.setattr(win_os, "last_error", lambda: k_to.err)
    with pytest.raises(TimeoutError, match="timed out writing to pipe"):
        win_os.post_local(r"\\.\pipe\test", b"hello\n", timeout=0.5)
    assert k_to.cancelled is True
    assert sorted(k_to.closed) == [101, 202]


# ---------------------------------------------------------------------------
# 16. Clean MCP shutdown, Refresher orphan exit, pull_and_apply ack/renew, open log rotation
# ---------------------------------------------------------------------------

def test_p1_16_mcp_shutdown_refresher_orphan_ack_order_and_open_log_rotation(tmp_path, monkeypatch):
    # 1) Server(timer=True).serve() stops timer_thread and closes owned Bus on EOF.
    bdir = tmp_path / "mcp-bus"
    monkeypatch.setenv("AGENT_BUS_DIR", str(bdir))
    srv = mcp_server.Server(agent="codex", timer=True)
    out = io.StringIO()
    srv.serve(stdin=io.StringIO(""), stdout=out)
    assert srv.stop.is_set()
    assert srv.timer_thread is not None and not srv.timer_thread.is_alive()
    with pytest.raises(sqlite3.ProgrammingError):
        srv.bus.db.execute("SELECT 1")

    # 2) Refresher.lines() exits cleanly on POSIX when parent died (os.getppid() == 1) during select timeout.
    if not oslayer.IS_WINDOWS and refresh.select is not None:
        bus_r = Bus(root=tmp_path / "ref-bus")
        try:
            srv_r = mcp_server.Server(bus=bus_r, agent="codex")
            ref = refresh.Refresher(srv_r, refresh.read_state(None))
            monkeypatch.setattr(refresh.select, "select", lambda *a, **k: ([], [], []))
            monkeypatch.setattr(refresh.os, "getppid", lambda: 1)
            assert list(ref.lines()) == []
        finally:
            bus_r.close()

    # 3) sync.pull_and_apply acks relay BEFORE local deliveries and stops delivering when renew() fails!
    clk = Clock()
    hub = FakeHub()
    mac = _make_xd_bus(tmp_path, "macbook", clk)
    gpu = _make_xd_bus(tmp_path, "gpubox", clk)
    r_mac, r_gpu = hub.relay("macbook"), hub.relay("gpubox")
    try:
        mac.add_node("boss", "agy", "11111111-1111-4111-8111-111111111111", "orchestrator", None, cwd="/mac")
        gpu.add_node("w1", "agy", "22222222-2222-4222-8222-222222222222", "worker", None, cwd="/gpu")

        ops.send_message(mac, "@boss", "gpubox/@w1", "msg 1", deliver=lambda *a: "ok")
        ops.send_message(mac, "@boss", "gpubox/@w1", "msg 2", deliver=lambda *a: "ok")
        sync.flush_outbox(mac, r_mac)

        events: list[str] = []
        orig_ack = r_gpu.ack
        r_gpu.ack = lambda ids: (events.append(f"ack:{len(ids)}"), orig_ack(ids))[1]

        deliver_calls = 0

        def slow_deliver(to, body, sender):
            nonlocal deliver_calls
            deliver_calls += 1
            events.append(f"deliver:{deliver_calls}")
            return "ok"

        # Envelopes (2) + first delivery (1) = 3 True returns, 4th returns False before second delivery.
        renew_seq = iter([True, True, True, False])
        sync.pull_and_apply(gpu, r_gpu, deliver=slow_deliver, renew=lambda: next(renew_seq, False))
        assert events == ["ack:2", "deliver:1"]
        # Second message is already safely persisted in local SQLite as 'queued' for sweep retry!
        states = [r["state"] for r in gpu.db.execute("SELECT state FROM messages ORDER BY created_at").fetchall()]
        assert states == ["delivered", "queued"]

        # 4) Copy-truncate open daemon.log and hub.log preserves inode while creating .1 backup!
        gpu.settings = Settings(device_id="gpubox", cross_device=True, log_max_bytes=64)
        dlog = gpu.root / "daemon.log"
        with open(dlog, "ab") as open_fd:
            open_fd.write(b"x" * 200)
            open_fd.flush()
            ino_before = dlog.stat().st_ino
            acts = sweep.sweep(gpu, liveness=lambda a: True, deliver=lambda *a: "ok")
            assert ("rotate", "daemon.log") in acts
            assert dlog.stat().st_ino == ino_before
            assert dlog.stat().st_size == 0
            assert (gpu.root / "daemon.log.1").read_bytes() == b"x" * 200

        store = HubStore(tmp_path / "rot-hub", now=clk)
        store.log_max_bytes = 64
        try:
            hlog = store.root / "hub.log"
            with open(hlog, "ab") as open_hfd:
                open_hfd.write(b"y" * 180)
                open_hfd.flush()
                h_ino = hlog.stat().st_ino
                store.cleanup()
                assert hlog.stat().st_ino == h_ino
                assert hlog.stat().st_size == 0
                assert (store.root / "hub.log.1").read_bytes() == b"y" * 180
        finally:
            store.close()
    finally:
        mac.close()
        gpu.close()


# ---------------------------------------------------------------------------
# 17. Codex Review Part A regressions (mirror wakes, allow_devices resume,
#     task attachment reassign, hub native liveness & malformed presence,
#     expired resume guard, concurrent bound file_get vs sweep)
# ---------------------------------------------------------------------------

def test_p1_17_codex_review_regressions(tmp_path):
    clk = Clock()

    # A.2: Mirrored tasks (`authority != local/device_id`) must NEVER emit duplicate local wakes during local sweep!
    mac = _make_xd_bus(tmp_path, "macbook", clk, hub_pathway=True)
    wakes: list[tuple[str, str, str]] = []
    deliver = lambda to, body, sender: (wakes.append((to, body, sender)) or "ok")
    try:
        mac.add_node("w1", "agy", "11111111-1111-4111-8111-111111111111", "worker", None, cwd="/mac")
        mac.upsert_mirror_task({
            "global_id": "hub/7", "authority": "hub", "version": 1,
            "creator": "gpubox/@lead", "assignee": "macbook/@w1", "owner": None,
            "title": "remote hub task", "body": "do it", "state": "queued", "note": "",
            "created_at": clk(), "updated_at": clk(), "ended_at": None, "lease_until": None, "after": [],
        })
        assert mac.unstarted_task_ids() == []
        sweep.sweep(mac, liveness=lambda a: True, deliver=deliver)
        assert wakes == []
    finally:
        mac.close()

    # A.3 & A.8: resume_receiving enforces allow_devices and skips expired receiving files!
    folder = tmp_path / "folder-a3"
    folder.mkdir()
    r_evil = FolderRelay(folder, "intruder", cipher=None, now=clk)
    r_exp = FolderRelay(folder, "friend", cipher=None, now=clk)
    r_dst = FolderRelay(folder, "target", cipher=None, now=clk)
    bus_dst = _make_xd_bus(tmp_path, "target", clk)
    try:
        bus_dst.add_node("w1", "agy", "22222222-2222-4222-8222-222222222222", "worker", None, cwd="/dst")
        c1, c2 = b"a" * files.FILE_CHUNK, b"tail"
        s1, s2 = hashlib.sha256(c1).hexdigest(), hashlib.sha256(c2).hexdigest()
        full_sha = hashlib.sha256(c1 + c2).hexdigest()
        r_evil.put_blob(s1, c1)
        r_evil.push(make_envelope(
            kind="file", from_device="intruder", to_device="target",
            sender="intruder/@spy", recipient="target/@w1", chunks=[s1, s2],
            payload={"file": {"id": "d00000000001", "name": "evil.bin", "bytes": len(c1) + len(c2), "sha256": full_sha}},
        ))
        r_exp.put_blob(s1, c1)
        r_exp.push(make_envelope(
            kind="file", from_device="friend", to_device="target",
            sender="friend/@ally", recipient="target/@w1", chunks=[s1, s2],
            payload={"file": {"id": "d00000000002", "name": "late.bin", "bytes": len(c1) + len(c2), "sha256": full_sha}},
        ))
        # First pull without allowlist records both in `receiving`.
        sync.pull_and_apply(bus_dst, r_dst, deliver=lambda *a: "ok", relay_name="f")
        assert files.row(bus_dst, "d00000000001")["state"] == "receiving"
        assert files.row(bus_dst, "d00000000002")["state"] == "receiving"

        # Upload remaining chunk s2, expire d00000000002, and enable allow_devices=["friend"]!
        r_evil.put_blob(s2, c2)
        r_exp.put_blob(s2, c2)
        bus_dst.db.execute("UPDATE files SET expires_at = ? WHERE id = 'd00000000002'", (clk() - 10.0,))
        clk.advance(bus_dst.settings.outbox_retry_after + 1.0)
        res = sync.pull_and_apply(bus_dst, r_dst, deliver=lambda *a: "ok", relay_name="f", allow_devices=["friend"])
        assert res["rejected"] == 1 and res["applied"] == 0
        assert files.row(bus_dst, "d00000000001")["state"] == "refused"
        assert files.row(bus_dst, "d00000000002")["state"] == "receiving"  # expired: left to sweep, NOT completed!
    finally:
        bus_dst.close()

    # A.5: Reassigning a task (queued or --force copy) preserves attachment access for the replacement worker!
    bus_att = Bus(root=tmp_path / "att-bus", now=clk)
    proj = tmp_path / "att-proj"
    (proj / ".git").mkdir(parents=True)
    spec = proj / "spec.txt"
    spec.write_text("task spec attachment", encoding="utf-8")
    try:
        bus_att.add_node("lead", "agy", "11111111-1111-4111-8111-111111111111", "orchestrator", None, cwd=str(proj))
        bus_att.add_node("w1", "agy", "22222222-2222-4222-8222-222222222222", "worker", "lead", cwd=str(proj))
        bus_att.add_node("w2", "agy", "33333333-3333-4333-8333-333333333333", "worker", "lead", cwd=str(proj))
        bus_att.add_node("w3", "agy", "44444444-4444-4444-8444-444444444444", "worker", "lead", cwd=str(proj))

        created = ops.create_task(bus_att, "@lead", "@w1", "with file", "read attached spec",
                                  deliver=lambda *a: "ok", paths=[str(spec)])
        tid = created["task"]["id"]
        fid = created["files"][0]["id"]

        # Queued reassign @w1 -> @w2: @w2 can fetch fid!
        ops.reassign_task(bus_att, "@lead", tid, "@w2", deliver=lambda *a: "ok")
        got_w2 = files.get(bus_att, "@w2", fid)
        assert Path(got_w2["path"]).read_bytes() == b"task spec attachment"

        # Claimed --force copy reassign @w2 -> @w3: @w3 can ALSO fetch fid!
        ops.claim_task(bus_att, "@w2", tid)
        ops.reassign_task(bus_att, "@lead", tid, "@w3", force=True, deliver=lambda *a: "ok")
        got_w3 = files.get(bus_att, "@w3", fid)
        assert Path(got_w3["path"]).read_bytes() == b"task spec attachment"
    finally:
        bus_att.close()

    # A.6 & A.7: Hub sweep treats native worker IDs on fresh devices as unknown (None, not immediate orphan)
    # and survives malformed peer presence records!
    store = HubStore(tmp_path / "hub-a6", now=clk, presence_ttl=120.0)
    for dev in ("macbook", "gpubox", "brokenpeer"):
        store.auth.add_device(dev)
    hr_mac, hr_gpu = StoreRelay(store, "macbook"), StoreRelay(store, "gpubox")
    mac2 = _make_xd_bus(tmp_path / "a6", "macbook", clk, hub_pathway=True)
    gpu2 = _make_xd_bus(tmp_path / "a6", "gpubox", clk, hub_pathway=True)
    try:
        mac2.add_node("boss", "agy", "11111111-1111-4111-8111-111111111111", "orchestrator", None, cwd="/mac")
        ops.create_task(mac2, "@boss", "gpubox/codex:raw-thread-1", "native worker task", "body", deliver=lambda *a: "ok")
        sync.flush_outbox(mac2, hr_mac)
        sync.pull_and_apply(mac2, hr_mac, deliver=lambda *a: "ok")
        sync.pull_and_apply(gpu2, hr_gpu, deliver=lambda *a: "ok")
        gid = mac2.list_tasks()[0]["global_id"]
        ops.claim_task(gpu2, "codex:raw-thread-1", gid)
        sync.flush_outbox(gpu2, hr_gpu)
        sync.pull_and_apply(mac2, hr_mac, deliver=lambda *a: "ok")

        # publish_presence rejects malformed sessions at API boundary, AND direct corrupt DB row does not crash cleanup()!
        with pytest.raises(BusError, match="address"):
            store.publish_presence("brokenpeer", {"sessions": [{}]})
        store.db.execute(
            "INSERT INTO hub_presence (device, record, updated_at) VALUES (?, ?, ?)",
            ("brokenpeer", json.dumps({"device": "brokenpeer", "pub_id": "p1", "sessions": [{}, "bad"]}), clk()),
        )

        # Advance past lease (900s) while gpubox publishes fresh presence (with 0 @nodes): native worker stays claimed (silent, NOT orphaned)!
        clk.advance(950.0)
        sync.publish_local_presence(gpu2, hr_gpu)
        store.cleanup()
        sync.pull_and_apply(mac2, hr_mac, deliver=lambda *a: "ok")
        assert mac2.task_by_global_id(gid)["state"] == "claimed"
    finally:
        mac2.close()
        gpu2.close()
        store.close()

    # A.9: Concurrent bound_fetched transition prevents gc_orphaned_bound from deleting file content on disk!
    bus_b = Bus(root=tmp_path / "bound-race", now=clk)
    bproj = tmp_path / "bproj"
    (bproj / ".git").mkdir(parents=True)
    bdoc = bproj / "race.txt"
    bdoc.write_text("do not delete me", encoding="utf-8")
    try:
        conv = "55555555-5555-4555-8555-555555555555"
        bus_b.add_node("g1", "agy", conv, "worker", None, cwd=str(bproj))
        bf = files.Outgoing([str(bdoc)], None, confirm_outside=lambda *a: True, use_caller_cwd=False)
        sent = ops.send_message(bus_b, "user:macos", "@g1", "hi", deliver=lambda *a: "ok",
                                paths=bf, expected_binding=("agy", conv))
        bfid = sent["files"][0]["id"]
        got_b = files.get(bus_b, "@g1", bfid, verified_native=f"agy:{conv}", require_verified=True)
        assert got_b["state"] == "fetched"
        # Even if the bound message is deleted afterwards, bound_fetched copy stays intact until expires_at!
        bus_b.db.execute("DELETE FROM messages WHERE id = ?", (sent["id"],))
        files.gc_orphaned_bound(bus_b, apply=True)
        assert Path(got_b["path"]).read_bytes() == b"do not delete me"
    finally:
        bus_b.close()

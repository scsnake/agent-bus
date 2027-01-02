"""In-memory FakeHub and FakeRelay for Phase 1 tests (DESIGN.md 9.8 Phase 1).

Supports fault injection: offline partitions (`online=False`), dropped acks (`drop_next_ack=True`),
duplicate envelopes (`inject_duplicate`), and out-of-order delivery (`reverse_queue`).
"""
import copy
import hashlib

from ..envelope import validate_envelope
from ..store import MAX_REPORT_CHARS, BusError
from .base import Relay, RelayOffline


class FakeHub:
    """Shared in-memory relay broker joining two or more `Bus` instances in one process."""

    def __init__(self):
        self._seq = 0
        self._queues: dict[str, list[tuple[int, dict]]] = {}
        self._acked: dict[str, set[str]] = {}
        self._blobs: dict[str, bytes] = {}
        self._presence: dict[str, dict] = {}

    def relay(self, device: str) -> "FakeRelay":
        return FakeRelay(self, device)

    def push(self, envelope: dict) -> None:
        env = validate_envelope(copy.deepcopy(envelope))
        self._seq += 1
        self._queues.setdefault(env["to_device"], []).append((self._seq, env))

    def inject_duplicate(self, to_device: str, envelope: dict) -> None:
        """Append an exact copy of an envelope to simulate at-least-once redelivery."""
        self._seq += 1
        self._queues.setdefault(to_device, []).append((self._seq, copy.deepcopy(envelope)))

    def reverse_queue(self, to_device: str) -> None:
        """Reverse pending envelopes for `to_device` to simulate out-of-order delivery."""
        q = self._queues.get(to_device)
        if q:
            q.reverse()

    def pull(self, device: str, cursor: str | None = None) -> tuple[list[dict], str | None]:
        after = int(cursor) if cursor is not None else 0
        acked = self._acked.get(device, set())
        items = [(seq, env) for seq, env in self._queues.get(device, []) if env["id"] not in acked]
        # Deliver unacked items with seq > after, OR any unacked item whose seq <= after (lost ack replay)
        unacked = [env for _seq, env in items]
        new_cursor = str(max((seq for seq, _ in items), default=after)) if items else cursor
        return [copy.deepcopy(e) for e in unacked], new_cursor

    def ack(self, device: str, ids: list[str]) -> None:
        self._acked.setdefault(device, set()).update(ids)

    def put_blob(self, sha256: str, data: bytes) -> None:
        if len(data) > MAX_REPORT_CHARS:
            raise BusError(f"blob too large ({len(data)} > {MAX_REPORT_CHARS})")
        if hashlib.sha256(data).hexdigest() != sha256:
            raise BusError("blob sha256 mismatch on put_blob")
        self._blobs[sha256] = bytes(data)

    def get_blob(self, sha256: str) -> bytes | None:
        data = self._blobs.get(sha256)
        return bytes(data) if data is not None else None

    def publish_presence(self, device: str, record: dict) -> None:
        self._presence[device] = copy.deepcopy(record)

    def list_presence(self) -> dict[str, dict]:
        return copy.deepcopy(self._presence)


class FakeRelay(Relay):
    """Per-device client handle onto a `FakeHub`, with offline and dropped-ack toggles."""

    filters_presence_by_tier: bool = True

    def __init__(self, hub: FakeHub, device: str):
        self.hub = hub
        self.device = device
        self.online = True
        self.drop_next_ack = False
        self.pushed = 0
        self.pulled = 0

    def _require_online(self):
        if not self.online:
            raise RelayOffline(f"device {self.device} relay is offline")

    def push(self, envelope: dict) -> None:
        self._require_online()
        self.hub.push(envelope)
        self.pushed += 1

    def pull(self, cursor: str | None = None) -> tuple[list[dict], str | None]:
        self._require_online()
        self.pulled += 1
        return self.hub.pull(self.device, cursor)

    def ack(self, ids: list[str]) -> None:
        self._require_online()
        if self.drop_next_ack:
            self.drop_next_ack = False
            return
        self.hub.ack(self.device, ids)

    def put_blob(self, sha256: str, data: bytes) -> None:
        self._require_online()
        self.hub.put_blob(sha256, data)

    def get_blob(self, sha256: str) -> bytes | None:
        self._require_online()
        return self.hub.get_blob(sha256)

    def publish_presence(self, record: dict) -> None:
        self._require_online()
        self.hub.publish_presence(self.device, record)

    def list_presence(self) -> dict[str, dict]:
        self._require_online()
        return self.hub.list_presence()

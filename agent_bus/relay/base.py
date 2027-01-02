"""Relay interface: every cross-device transport implements these 7 methods (DESIGN.md 9.8 Phase 1)."""
from abc import ABC, abstractmethod


class RelayOffline(Exception):
    """Temporary transport failure: the caller keeps envelopes in outbox and retries later."""


class Relay(ABC):
    """Per-device client handle to a cross-device relay transport."""

    filters_presence_by_tier: bool = False

    @abstractmethod
    def push(self, envelope: dict) -> None:
        """Send one validated envelope to the relay for `envelope['to_device']`."""

    @abstractmethod
    def pull(self, cursor: str | None = None) -> tuple[list[dict], str | None]:
        """Fetch inbound envelopes for this device after `cursor`. Returns `(envelopes, new_cursor)`."""

    @abstractmethod
    def ack(self, ids: list[str]) -> None:
        """Acknowledge processed inbound envelope IDs so the relay stops redelivering them."""

    @abstractmethod
    def put_blob(self, sha256: str, data: bytes) -> None:
        """Store a content-addressed report blob (up to MAX_REPORT_CHARS)."""

    @abstractmethod
    def get_blob(self, sha256: str) -> bytes | None:
        """Retrieve a report blob by sha256, or None when missing."""

    def file_limit(self) -> int | None:
        """The largest file this relay takes, in bytes. None: no limit of its own. 0: it cannot keep files."""
        return None

    @abstractmethod
    def publish_presence(self, record: dict) -> None:
        """Publish this device's live session snapshot."""

    @abstractmethod
    def list_presence(self) -> dict[str, dict]:
        """Return `{device_id: presence_record}` for all devices on this relay."""

    def adjust_cursor(self, new_cursor: str | None, retry_envs: list[dict]) -> str | None:
        """Return the safe cursor to persist when `retry_envs` could not be applied yet."""
        return None if retry_envs else new_cursor

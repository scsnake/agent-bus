"""Optional `age` encryption for cross-device envelope payloads and report blobs (DESIGN.md 9.4, 9.8 Phase 3).

Routing fields (`v`, `id`, `op_id`, `from_device`, `to_device`, `from`, `to`, `task`, `ttl_sec`, `kind`, `blob`)
stay plain text so relays can route and deduplicate envelopes without holding decryption keys. Only `payload`
and report blob bytes are encrypted.

Uses the external `age` / `age-keygen` CLIs (zero Python dependencies) via stdin/stdout pipes so keys and
plaintext never appear in process arguments.
"""
import base64
import json
import os
import re
import subprocess
from abc import ABC, abstractmethod
from pathlib import Path

from . import oslayer
from .relay.base import RelayOffline
from .store import BusError, tmp_name

ENC_SCHEME = "age"
RECIPIENT_RE = re.compile(r"age1[0-9a-z]{20,}")
SECRET_RE = re.compile(r"AGE-SECRET-KEY-1[0-9A-Z]{20,}")
AGE_TIMEOUT = 30


class CryptoUnavailable(RelayOffline):
    """Temporary crypto tool error (missing `age`, OS error, or timeout): retry later without acking."""


class Cipher(ABC):
    """Symmetric or asymmetric byte cipher for envelope payloads and report blobs."""

    scheme: str = ENC_SCHEME

    @abstractmethod
    def encrypt_bytes(self, plaintext: bytes) -> bytes:
        """Encrypt raw bytes."""

    @abstractmethod
    def decrypt_bytes(self, ciphertext: bytes) -> bytes:
        """Decrypt raw bytes. Raises BusError on corrupt, wrong-key, or unencrypted data."""

    def encrypt_envelope(self, env: dict) -> dict:
        """Return a copy of `env` with `payload` encrypted and all routing fields kept plain text."""
        raw_payload = json.dumps(env["payload"], ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        ct = self.encrypt_bytes(raw_payload)
        out = dict(env)
        out["payload"] = {"_enc": self.scheme, "ciphertext": base64.b64encode(ct).decode("ascii")}
        return out

    def decrypt_envelope(self, raw_env: dict) -> dict:
        """Decrypt an envelope's `payload`. Refuses plaintext payloads to prevent downgrade attacks."""
        if not isinstance(raw_env, dict):
            raise BusError("envelope must be a JSON object")
        payload = raw_env.get("payload")
        if not isinstance(payload, dict) or payload.get("_enc") != self.scheme:
            raise BusError(f"unencrypted or unexpected envelope payload refused (expected _enc={self.scheme!r})")
        ct_b64 = payload.get("ciphertext")
        if not isinstance(ct_b64, str) or not ct_b64:
            raise BusError("encrypted envelope missing ciphertext")
        try:
            ct = base64.b64decode(ct_b64.encode("ascii"), validate=True)
        except (ValueError, UnicodeEncodeError) as e:
            raise BusError(f"bad base64 ciphertext: {e}") from None
        plain = self.decrypt_bytes(ct)
        try:
            dec_payload = json.loads(plain.decode("utf-8"))
        except (ValueError, UnicodeDecodeError) as e:
            raise BusError(f"decrypted payload is not valid JSON: {e}") from None
        if not isinstance(dec_payload, dict):
            raise BusError("decrypted payload must be a JSON object")
        out = dict(raw_env)
        out["payload"] = dec_payload
        return out


def _run_bin(cmd: list[str], stdin_bytes: bytes | None = None, timeout: float = AGE_TIMEOUT) -> tuple[int, bytes, bytes]:
    r = subprocess.run(cmd, input=stdin_bytes, capture_output=True, timeout=timeout)
    return r.returncode, r.stdout, r.stderr


def age_available(which=None) -> tuple[bool, str]:
    """Check whether the `age` binary is installed."""
    p = (which or oslayer.which)("age")
    if os.path.isabs(p):
        return True, p
    return False, "age CLI not found (install `age` from https://age-encryption.org or `brew install age`)"


def parse_key_file(path: Path) -> tuple[str, str]:
    """Extract `(recipient_pubkey, secret_key)` from an `age-keygen` identity file."""
    p = Path(path).expanduser()
    if not p.is_file():
        raise BusError(f"age key file not found: {p}")
    text = p.read_text(encoding="utf-8", errors="replace")
    pub = None
    sec = None
    for line in text.splitlines():
        s = line.strip()
        if not s:
            continue
        if s.startswith("#"):
            m = RECIPIENT_RE.search(s)
            if m and pub is None:
                pub = m.group(0)
        elif SECRET_RE.fullmatch(s):
            sec = s
    if not sec:
        raise BusError(f"age key file {p} contains no AGE-SECRET-KEY-1... identity")
    if not pub:
        raise BusError(f"age key file {p} is missing its `# public key: age1...` line")
    return pub, sec


def generate_key(path: Path, runner=None, which=None) -> dict:
    """Generate a new `age` team identity file with mode 0600 (never prints the secret key)."""
    p = Path(path).expanduser().resolve()
    if p.exists():
        pub, _ = parse_key_file(p)
        return {"path": str(p), "recipient": pub, "created": False}
    keygen = (which or oslayer.which)("age-keygen")
    if runner is None and not os.path.isabs(keygen):
        raise BusError("age-keygen not found: install `age` (e.g. `brew install age` or `apt install age`)")
    run = runner or _run_bin
    try:
        code, stdout, stderr = run([keygen], None, AGE_TIMEOUT)
    except (OSError, subprocess.TimeoutExpired) as e:
        raise BusError(f"age-keygen failed: {e}") from None
    if code != 0:
        raise BusError(f"age-keygen exited {code}: {stderr.decode('utf-8', errors='replace').strip()[:200]}")
    text = stdout.decode("utf-8", errors="replace")
    parent_existed = p.parent.exists()
    p.parent.mkdir(parents=True, exist_ok=True)
    if not parent_existed:
        oslayer.private_dir(p.parent)
    tmp = p.with_name(tmp_name(p.name))
    oslayer.write_private(tmp, text)
    oslayer.replace(tmp, p)
    pub, _ = parse_key_file(p)
    return {"path": str(p), "recipient": pub, "created": True}


class AgeCrypto(Cipher):
    """`age` CLI cipher backed by a local identity file and one or more recipients."""

    scheme = ENC_SCHEME

    def __init__(self, key_file: str | Path, recipients: list[str] | None = None,
                 runner=None, which=None):
        self.key_file = Path(key_file).expanduser().resolve()
        pub, _ = parse_key_file(self.key_file)
        recs = list(recipients) if recipients else [pub]
        for r in recs:
            if not isinstance(r, str) or not RECIPIENT_RE.fullmatch(r):
                raise BusError(f"bad age recipient {r!r}")
        self.recipients = recs
        self._runner = runner or _run_bin
        self._which = which

    @classmethod
    def from_key_file(cls, key_file: str | Path, recipients: list[str] | None = None,
                      runner=None, which=None) -> "AgeCrypto":
        return cls(key_file=key_file, recipients=recipients, runner=runner, which=which)

    def _age_bin(self) -> str:
        b = (self._which or oslayer.which)("age")
        if self._runner is _run_bin and not os.path.isabs(b):
            raise CryptoUnavailable("age CLI not found: install `age` (e.g. `brew install age` or `apt install age`)")
        return b

    def encrypt_bytes(self, plaintext: bytes) -> bytes:
        cmd = [self._age_bin()]
        for r in self.recipients:
            cmd += ["-r", r]
        try:
            code, out, err = self._runner(cmd, plaintext, AGE_TIMEOUT)
        except (OSError, subprocess.TimeoutExpired) as e:
            raise CryptoUnavailable(f"age encrypt temporarily failed: {e}") from None
        if code != 0:
            raise BusError(f"age encrypt failed (exit {code}): {err.decode('utf-8', errors='replace').strip()[:200]}")
        return out

    def decrypt_bytes(self, ciphertext: bytes) -> bytes:
        cmd = [self._age_bin(), "-d", "-i", str(self.key_file)]
        try:
            code, out, err = self._runner(cmd, ciphertext, AGE_TIMEOUT)
        except (OSError, subprocess.TimeoutExpired) as e:
            raise CryptoUnavailable(f"age decrypt temporarily failed: {e}") from None
        if code != 0:
            raise BusError(f"age decrypt failed (exit {code}): {err.decode('utf-8', errors='replace').strip()[:200]}")
        return out

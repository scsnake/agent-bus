"""Guided cross-device onboarding (`bus remote init|status|disable`; DESIGN.md 9.6).

Cross-device mode is off by default. `recommend_pathway` maps 5 simple questions to one relay tier,
`plan_init` builds a dry-run preview without modifying files, and `apply_init` writes `config.json`
and mode-600 `relay.token` atomically.
"""
import json
import os
import re
import socket
import urllib.parse
from pathlib import Path

from . import crypto, oslayer
from .address import check_device_id
from .relay import git as git_relay
from .store import BusError, Settings, bus_dir, tmp_name

LOOPBACK_HOSTS = ("127.0.0.1", "localhost", "::1")

PATHWAYS = ("hub", "folder", "git", "claude-rc")
SUPPORTED_PATHWAYS = ("hub", "folder", "git")
SUPPORT_TIERS = {
    "hub": "primary",
    "folder": "primary",
    "git": "secondary",
    "claude-rc": "experimental",
}


def default_device_id(hostname: str | None = None) -> str:
    """Sanitized lowercase short hostname matching DEVICE_RE (fallback: 'device')."""
    raw = (hostname or socket.gethostname() or "device").split(".", 1)[0].lower()
    cleaned = re.sub(r"[^a-z0-9-]+", "-", raw).strip("-")[:32].rstrip("-")
    return cleaned if cleaned else "device"


def recommend_pathway(always_on_host: bool, shared_folder: bool = False, third_party_cloud: bool = False,
                      private_git: bool = False, claude_account: bool = False) -> dict:
    """5-question decision tree from DESIGN.md 9.6 -> recommended pathway, tier, and warnings."""
    if always_on_host:
        return {
            "pathway": "hub", "tier": "primary", "encrypt": False,
            "reason": "An always-on host on a private network gives <1 s delivery, atomic task claims, offline queues, and 512 KB blobs.",
            "warnings": [],
        }
    if shared_folder:
        return {
            "pathway": "folder", "tier": "primary", "encrypt": bool(third_party_cloud),
            "reason": "A shared synced folder needs no server and no open port."
                      + (" Third-party cloud sync enables `age` encryption by default." if third_party_cloud else ""),
            "warnings": (["Install `age` to encrypt bodies stored in a third-party cloud folder."] if third_party_cloud else []),
        }
    if private_git:
        return {
            "pathway": "git", "tier": "secondary", "encrypt": True,
            "reason": "A private Git outbox works through outbound-only firewalls and keeps audit history (10-30 s polling).",
            "warnings": ["Enable `age` encryption for hosted repos."],
        }
    if claude_account:
        return {
            "pathway": "claude-rc", "tier": "experimental", "encrypt": False,
            "reason": "Claude Remote Control can relay short control text across NATs without a hub or sync folder.",
            "warnings": [
                "Experimental fallback only: adds LLM latency and burns rate-limit quota.",
                "Short text only (no 512 KB report blobs); sessions time out after ~4 h idle.",
                "Lock the port session down with `claude --bare` and a relay-only tool allowlist.",
            ],
        }
    return {
        "pathway": None, "tier": None, "encrypt": False,
        "reason": "No shared transport available yet. Set up either Tailscale + self-hosted Hub (Pathway A) or Syncthing + Sync Folder (Pathway C).",
        "warnings": [],
    }


def load_config(root: Path) -> dict:
    f = Path(root) / "config.json"
    if not f.exists():
        return {}
    data = json.loads(f.read_text(encoding="utf-8"))
    return data if isinstance(data, dict) else {}


def save_config(root: Path, data: dict) -> None:
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    oslayer.private_dir(root, top=True)
    f = root / "config.json"
    tmp = f.with_name(tmp_name(f.name))
    oslayer.write_private(tmp, json.dumps(data, indent=2, ensure_ascii=False) + "\n")
    oslayer.replace(tmp, f)


def _paths_overlap(a: Path, b: Path) -> bool:
    ra, rb = a.resolve(), b.resolve()
    return ra == rb or ra.is_relative_to(rb) or rb.is_relative_to(ra)


def plan_init(root: Path | None, pathway: str, device_id: str | None = None, hub_url: str | None = None,
              token: str | None = None, cafile: str | None = None, folder_path: str | None = None,
              encrypt: bool | None = None, allow_devices: list[str] | None = None,
              allow_http: bool = False, hub_device: str = "hub", age_key: str | None = None,
              git_repo: str | None = None, git_branch: str = "main", git_workdir: str | None = None) -> dict:
    """Build a validated dry-run plan for `bus remote init` without writing any files."""
    if pathway not in PATHWAYS:
        raise BusError(f"unknown pathway {pathway!r}: pick one of {', '.join(PATHWAYS)}")
    if pathway not in SUPPORTED_PATHWAYS:
        raise BusError(f"pathway {pathway!r} is not implemented yet (supported now: {', '.join(SUPPORTED_PATHWAYS)})")
    dev = check_device_id(device_id or default_device_id())
    if dev == "local":
        raise BusError("choose a unique device_id other than 'local' for cross-device mode")
    allow = list(dict.fromkeys(check_device_id(d) for d in (allow_devices or [])))

    root_p = Path(root or bus_dir()).expanduser().resolve()
    relay_cfg: dict = {"pathway": pathway, "tier": SUPPORT_TIERS[pathway]}
    token_write = None
    age_key_path = None
    generate_age = False
    warnings = []
    if pathway == "hub":
        hdev = check_device_id(hub_device)
        if hdev == dev:
            raise BusError(f"device_id {dev!r} cannot equal hub_device {hdev!r}")
        if allow and hdev not in allow:
            allow.append(hdev)
        parsed = urllib.parse.urlsplit((hub_url or "").strip())
        if parsed.scheme not in ("https", "http") or not parsed.hostname:
            raise BusError("hub pathway requires --hub-url https://<host>:<port>")
        if parsed.scheme == "http":
            if not allow_http or parsed.hostname not in LOOPBACK_HOSTS:
                raise BusError("plain http:// hub URL refused: use https:// (or --allow-http on loopback only)")
        relay_cfg["url"] = hub_url.strip().rstrip("/")
        relay_cfg["hub_device"] = hdev
        if cafile:
            relay_cfg["cafile"] = str(Path(cafile).expanduser().resolve())
        if allow_http:
            relay_cfg["allow_http"] = True
        if token:
            token_write = token.strip()
            relay_cfg["token_file"] = str(root_p / "relay.token")
    elif pathway == "folder":
        if not folder_path:
            raise BusError("folder pathway requires --folder PATH")
        fdir = Path(folder_path).expanduser().resolve()
        if _paths_overlap(root_p, fdir):
            raise BusError("sync folder must not overlap bus_dir: never put bus.db inside a synced folder")
        enc = True if encrypt is None else bool(encrypt)
        relay_cfg["folder"] = str(fdir)
        relay_cfg["encrypt"] = enc
        if enc:
            kp = Path(age_key).expanduser().resolve() if age_key else (root_p / "relay.age.key")
            if _paths_overlap(kp, fdir):
                raise BusError("age key file must not be inside the synced folder")
            relay_cfg["age_key"] = str(kp)
            age_key_path = str(kp)
            generate_age = not kp.exists()
            ok_age, msg_age = crypto.age_available()
            if not ok_age:
                warnings.append(msg_age)
        else:
            warnings.append("Encryption is disabled: only use --no-encrypt on a private sync (Syncthing or local SMB).")
    elif pathway == "git":
        repo = git_relay.normalize_repo_url(git_repo or "")
        branch = git_relay.check_branch(git_branch or "main")
        wdir = Path(git_workdir).expanduser().resolve() if git_workdir else (root_p / "git-relay")
        if root_p == wdir or root_p.is_relative_to(wdir):
            raise BusError("git workdir must not contain bus_dir: use a dedicated subfolder or external directory")
        enc = True if encrypt is None else bool(encrypt)
        relay_cfg["repo"] = repo
        relay_cfg["branch"] = branch
        relay_cfg["workdir"] = str(wdir)
        relay_cfg["encrypt"] = enc
        ok_git, msg_git = git_relay.git_available()
        if not ok_git:
            warnings.append(msg_git)
        if enc:
            kp = Path(age_key).expanduser().resolve() if age_key else (root_p / "relay.age.key")
            if kp == wdir or kp.is_relative_to(wdir):
                raise BusError("age key file must not be inside the git workdir")
            relay_cfg["age_key"] = str(kp)
            age_key_path = str(kp)
            generate_age = not kp.exists()
            ok_age, msg_age = crypto.age_available()
            if not ok_age:
                warnings.append(msg_age)
        else:
            warnings.append("Encryption is disabled: only use --no-encrypt on a self-hosted private Git server.")
    if allow:
        relay_cfg["allow_devices"] = allow

    cur = load_config(root_p)
    new_cfg = dict(cur)
    settings = dict(cur.get("settings") or {})
    settings["device_id"] = dev
    settings["cross_device"] = True
    new_cfg["settings"] = settings
    new_cfg["relay"] = relay_cfg

    return {
        "root": str(root_p),
        "pathway": pathway,
        "tier": SUPPORT_TIERS[pathway],
        "device_id": dev,
        "config": new_cfg,
        "write_token_file": str(root_p / "relay.token") if token_write else None,
        "age_key": age_key_path,
        "generate_age_key": generate_age,
        "_token": token_write,
        "warnings": warnings,
    }


def apply_init(plan: dict) -> dict:
    """Apply a validated `plan_init` result atomically."""
    root = Path(plan["root"])
    root.mkdir(parents=True, exist_ok=True)
    oslayer.private_dir(root, top=True)
    if plan.get("_token"):
        tok_path = Path(plan["write_token_file"])
        tmp = tok_path.with_name(tmp_name(tok_path.name))
        oslayer.write_private(tmp, plan["_token"] + "\n")
        oslayer.replace(tmp, tok_path)
    if plan.get("pathway") == "folder":
        fdir = Path(plan["config"]["relay"]["folder"])
        fdir.mkdir(parents=True, exist_ok=True)
        if plan.get("generate_age_key") and plan.get("age_key"):
            crypto.generate_key(Path(plan["age_key"]))
    elif plan.get("pathway") == "git":
        if plan.get("generate_age_key") and plan.get("age_key"):
            crypto.generate_key(Path(plan["age_key"]))
    save_config(root, plan["config"])
    # Validate via Settings.load to guarantee config.json parses cleanly.
    Settings.load(root)
    return {k: v for k, v in plan.items() if k != "_token"} | {"applied": True}


def remote_status(root: Path | None = None) -> dict:
    root_p = Path(root or bus_dir())
    cfg = load_config(root_p)
    s = Settings.load(root_p)
    relay = cfg.get("relay") or {}
    return {
        "bus_dir": str(root_p),
        "cross_device": s.cross_device,
        "device_id": s.device_id,
        "relay": relay if s.cross_device else None,
    }


def disable_remote(root: Path | None = None, apply: bool = False) -> dict:
    """Turn cross-device mode off cleanly while preserving all local tasks and nodes."""
    root_p = Path(root or bus_dir())
    cur = load_config(root_p)
    new_cfg = dict(cur)
    settings = dict(cur.get("settings") or {})
    settings["cross_device"] = False
    new_cfg["settings"] = settings
    new_cfg.pop("relay", None)
    out = {"bus_dir": str(root_p), "apply": apply, "cross_device": False,
           "device_id": settings.get("device_id", "local")}
    if not apply:
        out["dry_run"] = "nothing changed: add --apply to disable cross-device mode"
        return out
    save_config(root_p, new_cfg)
    Settings.load(root_p)
    return out

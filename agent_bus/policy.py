"""5-tier cross-device permission model: owner, segmented, peer, bot, readonly."""
import copy
import json
from pathlib import Path

from .address import check_device_id, parse_peer_address
from .store import MAX_MESSAGE_CHARS, MAX_TITLE_CHARS, BusError
from .delivery import CUT_MARK

VALID_TIERS = ("owner", "segmented", "peer", "bot", "readonly")
VALID_EXPOSE = ("all", "team", "local", "bot")

DEFAULT_QUOTAS: dict[str, int | None] = {
    "owner": None,                 # shares global hub MAX_BLOB_BYTES pool
    "segmented": 512 * 1024 ** 2,  # 512 MiB
    "peer": 512 * 1024 ** 2,       # 512 MiB
    "bot": 64 * 1024 ** 2,         # 64 MiB
    "readonly": 0,                 # cannot upload blobs
}


class PolicyError(BusError):
    """Raised when a device's configured permission tier forbids an operation."""


def check_tier(tier: str | None) -> str:
    t = (tier or "owner").strip().lower() if isinstance(tier, str) else ""
    if t not in VALID_TIERS:
        raise BusError(f"bad device tier {tier!r}: pick one of {', '.join(VALID_TIERS)}")
    return t


def check_expose(expose: str | None) -> str:
    e = (expose or "all").strip().lower() if isinstance(expose, str) else ""
    if e not in VALID_EXPOSE:
        raise BusError(f"bad node expose policy {expose!r}: pick one of {', '.join(VALID_EXPOSE)}")
    return e


def normalize_allow_targets(targets: list[str] | tuple[str, ...] | None) -> list[str]:
    if targets is None:
        return []
    if not isinstance(targets, (list, tuple)):
        raise BusError("allow_targets must be a list of target strings")
    out: list[str] = []
    for raw in targets:
        if not isinstance(raw, str) or not raw.strip():
            raise BusError(f"bad allow_target entry {raw!r}")
        s = raw.strip()
        if s not in out:
            out.append(s)
    return out


def effective_quota_bytes(tier: str, quota_bytes: int | None) -> int | None:
    t = check_tier(tier)
    if t == "readonly":
        return 0
    if quota_bytes is not None:
        return max(0, int(quota_bytes))
    return DEFAULT_QUOTAS[t]


def target_matches(address: str | None, allow_targets: list[str] | tuple[str, ...] | None,
                   my_device: str | None = None) -> bool:
    """True when `address` matches at least one pattern in `allow_targets`."""
    if not address or not allow_targets:
        return False
    addr = address.strip()
    dev = None
    local = addr
    if "/" in addr.partition(":")[0]:
        dev, local = addr.split("/", 1)
    elif my_device:
        dev = my_device
    full = f"{dev}/{local}" if dev else local
    for pat in allow_targets:
        p = pat.strip()
        if not p:
            continue
        if p == "*":
            return True
        if p.endswith("/*") and dev and p[:-2] == dev:
            return True
        if dev and p == dev:
            return True
        if p == full or p == addr or (local and p == local):
            return True
    return False


def validate_peers_config(peers, label: str = "config.json") -> dict[str, dict]:
    """Strictly validate `relay.peers` (`{device_id: {'tier': ..., 'allow_targets': [...]}}`); fail closed on error."""
    if peers is None:
        return {}
    if not isinstance(peers, dict):
        raise ValueError(f"{label}: relay.peers must be a JSON object")
    out: dict[str, dict] = {}
    allowed_keys = {"tier", "allow_targets"}
    for dev, entry in peers.items():
        if not isinstance(dev, str) or not isinstance(entry, dict):
            raise ValueError(f"{label}: relay.peers[{dev!r}] must be a JSON object")
        extra = set(entry) - allowed_keys
        if extra:
            raise ValueError(f"{label}: relay.peers[{dev!r}] has unknown key(s) {sorted(extra)}")
        try:
            cdev = check_device_id(dev)
            raw_tier = entry.get("tier", "owner")
            if not isinstance(raw_tier, str) or raw_tier.strip().lower() not in VALID_TIERS:
                raise BusError(f"bad device tier {raw_tier!r}: pick one of {', '.join(VALID_TIERS)}")
            tier = check_tier(raw_tier)
            raw_targets = entry.get("allow_targets")
            targets = normalize_allow_targets(raw_targets) if raw_targets is not None else []
        except BusError as e:
            raise ValueError(f"{label}: relay.peers[{dev!r}]: {e}") from None
        out[cdev] = {"tier": tier, "allow_targets": targets}
    return out


def load_peer_policies(root: Path) -> dict[str, dict]:
    """Load and strictly validate optional `relay.peers` map from `<root>/config.json` (fail-closed)."""
    cfg_file = Path(root) / "config.json"
    if not cfg_file.is_file():
        return {}
    raw = json.loads(cfg_file.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"{cfg_file}: config.json must be a JSON object")
    rcfg = raw.get("relay")
    if rcfg is None:
        return {}
    if not isinstance(rcfg, dict):
        raise ValueError(f"{cfg_file}: 'relay' must be a JSON object")
    return validate_peers_config(rcfg.get("peers"), str(cfg_file))


def check_envelope_recipient_device(env: dict, *, allow_authority_task_to: bool = False) -> None:
    """Ensure `env['to']` (and `payload['to']` when not an authority-addressed task request) matches `env['to_device']`."""
    to_dev = env["to_device"]
    rcpt = env["to"]
    if rcpt != f"{to_dev}/bus":
        if rcpt.endswith("/bus"):
            raise BusError(f"envelope recipient {rcpt!r} does not belong to to_device {to_dev!r}")
        if "/" in rcpt.partition(":")[0]:
            r_dev, _ = parse_peer_address(rcpt, allow_user=True)
            if r_dev is not None and r_dev != to_dev:
                raise BusError(f"envelope recipient {rcpt!r} does not belong to to_device {to_dev!r}")

    kind = env["kind"]
    payload = env.get("payload") or {}
    p_to = payload.get("to")
    if isinstance(p_to, str) and p_to.strip():
        is_auth_task_req = (
            allow_authority_task_to
            and kind in ("task_create_req", "task_reassign_req")
            and rcpt == f"{to_dev}/bus"
        )
        if not is_auth_task_req:
            if p_to.endswith("/bus"):
                if p_to != f"{to_dev}/bus":
                    raise BusError(f"envelope payload.to {p_to!r} does not belong to to_device {to_dev!r}")
            elif "/" in p_to.partition(":")[0]:
                p_dev, _ = parse_peer_address(p_to, allow_user=True)
                if p_dev is not None and p_dev != to_dev:
                    raise BusError(f"envelope payload.to {p_to!r} does not belong to to_device {to_dev!r}")


def _addr_belongs_to_device(addr: str | None, device: str, default_device: str | None = None) -> bool:
    if not addr:
        return False
    if addr == f"{device}/bus":
        return True
    try:
        dev, _ = parse_peer_address(addr, allow_user=True)
    except BusError:
        return False
    eff_dev = dev or default_device
    return eff_dev == device


def enforce_envelope_policy(
    tier: str,
    allow_targets: list[str] | tuple[str, ...] | None,
    env: dict,
    *,
    my_device: str | None = None,
    task_lookup=None,
    sender_leads: set[str] | None = None,
    allowed_creators: set[str] | None = None,
    target_expose: str = "all",
    target_in_team: bool = False,
) -> dict:
    """Validate `env` against sender's `tier` and target `expose`; return (possibly sanitized) envelope copy."""
    t = check_tier(tier)
    targets = list(allow_targets or ())
    from_dev = env["from_device"]
    to_dev = env["to_device"]
    kind = env["kind"]
    payload = env.get("payload") or {}

    if t == "readonly":
        raise PolicyError(f"device {from_dev!r} has tier 'readonly' and cannot send {kind!r} envelopes")

    if t == "owner":
        return env

    # Non-owner devices can never push lead_update control messages for leads on other devices
    # or emit task_sync snapshots unless they are the task's authority (checked in task_sync).
    if kind == "message" and payload.get("lead_update") is not None:
        raise PolicyError(f"device {from_dev!r} (tier {t!r}) cannot send lead_update control messages")

    is_new_task_sync = False
    if kind == "task_sync":
        gid = payload.get("global_id") or env.get("task")
        existing = task_lookup(gid) if (callable(task_lookup) and gid) else None
        asg = payload.get("assignee")
        check_dev = my_device or to_dev
        if (
            isinstance(asg, str)
            and _addr_belongs_to_device(asg, check_dev, my_device)
            and (existing is None or existing.get("assignee") != asg)
        ):
            is_new_task_sync = True

    # Check recipient node `expose` policy when known.
    if kind in ("task_create_req", "task_reassign_req") and payload.get("to"):
        shown_target = payload.get("to")
    elif is_new_task_sync:
        shown_target = payload.get("assignee")
    else:
        shown_target = env.get("to")
    exp = target_expose if target_expose in VALID_EXPOSE else "all"
    if exp == "local":
        raise PolicyError(f"target {shown_target!r} has expose='local' and refuses non-owner remote traffic")
    if exp == "team":
        if t == "bot" or not target_in_team:
            raise PolicyError(f"target {shown_target!r} has expose='team' and refuses unrelated {t!r} device {from_dev!r}")

    if t == "segmented":
        if kind == "ack":
            return env
        if kind in ("task_claim_req", "task_update_req"):
            t_row = task_lookup(env.get("task")) if (callable(task_lookup) and env.get("task")) else None
            if t_row is not None:
                ok_worker = (
                    _addr_belongs_to_device(t_row.get("assignee"), from_dev, my_device)
                    or _addr_belongs_to_device(t_row.get("owner"), from_dev, my_device)
                    or _addr_belongs_to_device(t_row.get("creator"), from_dev, my_device)
                )
                if not ok_worker:
                    raise PolicyError(
                        f"segmented device {from_dev!r} cannot {kind} task {env.get('task')} not assigned to it"
                    )
            return env
        if kind in ("task_create_req", "task_cancel_req", "task_reassign_req", "task_sync"):
            if kind in ("task_cancel_req", "task_reassign_req") and callable(task_lookup) and env.get("task"):
                t_row = task_lookup(env["task"])
                if t_row is not None and _addr_belongs_to_device(t_row.get("creator"), from_dev, my_device):
                    if kind == "task_cancel_req":
                        return env
            raise PolicyError(f"segmented device {from_dev!r} cannot perform {kind!r}")
        # kind in ("message", "file"): allowed only to explicit allow_targets, declared remote leads of
        # workers on `from_dev`, or creators of tasks assigned to `from_dev`.
        rcpt = env.get("to") or ""
        leads = sender_leads or set()
        creators = allowed_creators or set()
        full_rcpt = rcpt
        if my_device and "/" not in rcpt.partition(":")[0]:
            full_rcpt = f"{my_device}/{rcpt}"
        ok_rcpt = (
            target_matches(full_rcpt, targets, my_device=to_dev)
            or full_rcpt in leads
            or rcpt in leads
            or full_rcpt in creators
            or rcpt in creators
            or to_dev in {c.split("/", 1)[0] for c in creators if "/" in c and full_rcpt.endswith("/bus")}
        )
        if not ok_rcpt:
            raise PolicyError(
                f"segmented device {from_dev!r} cannot send {kind!r} to {rcpt!r} "
                f"(allowed only to task creators, declared remote leads, or allow_targets)"
            )
        return env

    if t == "peer":
        if kind == "ack":
            return env
        if kind == "task_sync":
            if is_new_task_sync:
                asg = payload.get("assignee")
                eff_dev = None if "/" in (asg or "") else (my_device or to_dev)
                if targets and not target_matches(asg, targets, my_device=eff_dev):
                    raise PolicyError(f"peer device {from_dev!r} is not allowed to assign tasks to {asg!r}")
            return env
        if kind in ("task_claim_req", "task_update_req", "task_cancel_req"):
            return env
        check_addr = payload.get("to") if kind in ("task_create_req", "task_reassign_req") else env.get("to")
        eff_dev = None if kind in ("task_create_req", "task_reassign_req") and "/" in (check_addr or "") else (my_device or to_dev)
        if targets and not target_matches(check_addr, targets, my_device=eff_dev):
            raise PolicyError(f"peer device {from_dev!r} is not allowed to target {check_addr!r}")
        return env

    if t == "bot":
        if kind in ("task_sync", "task_cancel_req", "task_reassign_req"):
            raise PolicyError(f"bot device {from_dev!r} cannot send {kind!r}")
        if kind == "ack":
            return env
        if not targets:
            raise PolicyError(f"bot device {from_dev!r} has empty allow_targets (default-deny)")
        if kind in ("task_claim_req", "task_update_req"):
            t_row = task_lookup(env.get("task")) if (callable(task_lookup) and env.get("task")) else None
            if t_row is not None:
                ok_worker = (
                    _addr_belongs_to_device(t_row.get("assignee"), from_dev, my_device)
                    or _addr_belongs_to_device(t_row.get("owner"), from_dev, my_device)
                )
                if not ok_worker:
                    raise PolicyError(f"bot device {from_dev!r} cannot {kind} task {env.get('task')}")
            return env
        check_addr = payload.get("to") if kind in ("task_create_req", "task_reassign_req") else env.get("to")
        eff_dev = None if kind in ("task_create_req", "task_reassign_req") and "/" in (check_addr or "") else (my_device or to_dev)
        if not target_matches(check_addr, targets, my_device=eff_dev):
            raise PolicyError(f"bot device {from_dev!r} is not allowed to target {check_addr!r}")
        if kind == "task_create_req":
            if exp != "bot":
                raise PolicyError(
                    f"bot device {from_dev!r} cannot create tasks for {check_addr!r} (target requires expose='bot')"
                )
            out_env = copy.deepcopy(env)
            p = out_env["payload"]
            prefix = f"[UNTRUSTED bot {from_dev}] "
            title = (p.get("title") or "").strip()
            if not title.startswith(prefix.strip()):
                combined = prefix + title
                if len(combined) > MAX_TITLE_CHARS:
                    combined = combined[:MAX_TITLE_CHARS - len(CUT_MARK)] + CUT_MARK
                p["title"] = combined
            return out_env
        if kind == "message":
            out_env = copy.deepcopy(env)
            p = out_env["payload"]
            prefix = f"[UNTRUSTED bot {from_dev}] "
            txt = p.get("text") or ""
            if not txt.startswith(prefix):
                combined = prefix + txt
                if len(combined) > MAX_MESSAGE_CHARS:
                    combined = combined[:MAX_MESSAGE_CHARS - len(CUT_MARK)] + CUT_MARK
                p["text"] = combined
            if exp != "bot":
                p["wake"] = False
            return out_env
        return env

    return env


def filter_presence_for_viewer(
    presence: dict[str, dict],
    viewer_device: str | None,
    viewer_tier: str = "owner",
    allow_targets: list[str] | tuple[str, ...] | None = None,
    *,
    viewer_leads: set[str] | None = None,
    allowed_creators: set[str] | None = None,
) -> dict[str, dict]:
    """Filter hub presence snapshot according to `viewer_device`'s permission tier."""
    t = check_tier(viewer_tier)
    if viewer_device is None or t == "owner":
        return presence
    targets = list(allow_targets or ())
    leads = viewer_leads or set()
    creators = allowed_creators or set()
    out: dict[str, dict] = {}
    for dev, rec in presence.items():
        if not isinstance(rec, dict):
            continue
        clean_rec = {k: v for k, v in rec.items() if k != "node_exposures"}
        raw_sessions = clean_rec.get("sessions")
        if not isinstance(raw_sessions, list):
            continue
        if dev == viewer_device:
            own_kept = []
            for s in raw_sessions:
                if not isinstance(s, dict) or not isinstance(s.get("address"), str):
                    continue
                if s.get("joined") is False:
                    continue
                s_own = copy.deepcopy(s)
                if "title" in s_own:
                    s_own["title"] = None
                own_kept.append(s_own)
            out[dev] = {**clean_rec, "sessions": own_kept}
            continue
        kept = []
        for s in raw_sessions:
            if not isinstance(s, dict) or not isinstance(s.get("address"), str):
                continue
            # Unjoined live sessions are strictly owner-only (never exposed to peer/segmented/bot/readonly).
            if s.get("joined") is False:
                continue
            exp = s.get("expose") or "all"
            if exp == "local":
                continue
            full_addr = f"{dev}/{s['address']}"
            if t == "bot":
                if exp == "team" or not targets or not target_matches(full_addr, targets, my_device=dev):
                    continue
                s_clean = {**s, "cwd": None, "title": None}
                kept.append(s_clean)
            elif t == "segmented":
                if not (
                    target_matches(full_addr, targets, my_device=dev)
                    or (s.get("role") == "orchestrator" and full_addr in leads)
                    or (isinstance(s.get("lead"), str) and s["lead"].startswith(f"{viewer_device}/"))
                    or full_addr in creators
                ):
                    continue
                kept.append({**s, "cwd": None, "title": None})
            else:  # peer or readonly
                if targets and not target_matches(full_addr, targets, my_device=dev):
                    continue
                s_clean = {**s, "cwd": None, "title": None} if exp != "all" or t == "readonly" else {**s, "title": None}
                kept.append(s_clean)
        if kept or t in ("peer", "readonly"):
            out[dev] = {**clean_rec, "sessions": kept}
    return out

"""Read-only mobile status snapshot and responsive HTML UI for `agent-bus` Hub (`/api/status`, `/ui`).

Pure Python stdlib only. Enforces 5-tier device visibility (`owner`, `segmented`, `peer`, `bot`, `readonly`),
omits task bodies/reports/filesystem paths, and renders a mobile-first page with zero dynamic `innerHTML`.
"""
import json
from typing import TYPE_CHECKING

from .. import policy
from ..address import parse_peer_address
from ..delivery import CUT_MARK
from ..store import ACTIVE_TASK_STATES, FINAL_TASK_STATES, BusError

if TYPE_CHECKING:
    from .board import HubStore

OPEN_STATES = ("queued", *ACTIVE_TASK_STATES)
NOTE_PREVIEW_CHARS = 240
RECENT_CLOSED_WINDOW_S = 86400.0
MAX_ATTENTION_TASKS = 50
MAX_OPEN_TASKS = 100
MAX_RECENT_CLOSED_TASKS = 20


def _safe_nonneg_int(val) -> int:
    return val if (isinstance(val, int) and not isinstance(val, bool) and val >= 0) else 0


def _truncate_note(note: str | None, limit: int = NOTE_PREVIEW_CHARS) -> str:
    txt = (note or "").strip()
    if len(txt) <= limit:
        return txt
    keep = max(0, limit - len(CUT_MARK))
    return txt[:keep] + CUT_MARK


def task_default_device(trow: dict, hub_device: str) -> str:
    """Default device for bare `@node` actors on `trow`: its `authority` when remote, else `hub_device`."""
    auth = trow.get("authority")
    if isinstance(auth, str) and auth and auth != "local":
        return auth
    return hub_device


def qualify_hub_addr(addr: str | None, default_dev: str) -> str | None:
    if not isinstance(addr, str) or not addr.strip():
        return None
    s = addr.strip()
    if s == "bus" or s.endswith("/bus"):
        return s if "/" in s else f"{default_dev}/bus"
    if "/" in s.partition(":")[0]:
        return s
    return f"{default_dev}/{s}"


def resolve_board_after(board, trow: dict, hub_device: str) -> list:
    """Convert stored local integer dependency IDs on `board` back into global `<device>/<id>` references."""
    default_dev = task_default_device(trow, hub_device)
    out = []
    for d_id in (trow.get("after") or ()):
        if isinstance(d_id, int) and not isinstance(d_id, bool):
            if board is not None:
                try:
                    d_row = board.task(d_id)
                    d_def = task_default_device(d_row, hub_device)
                    out.append(d_row.get("global_id") or f"{d_def}/{d_row['id']}")
                    continue
                except BusError:
                    pass
            out.append(f"{default_dev}/{d_id}")
            continue
        out.append(d_id)
    return out


def viewer_exposure_context(
    store: "HubStore",
    viewer_device: str,
    raw_presence: dict[str, dict] | None = None,
) -> dict:
    """Collect tier visibility context for `viewer_device` without lock-order inversion."""
    if viewer_device == store.device_id:
        return {
            "tier": "owner",
            "allow_targets": [],
            "exposure_map": {},
            "viewer_leads": set(),
            "allowed_creators": set(),
            "active_devices": {store.device_id},
        }
    dev_info = store.auth.get_device(viewer_device)
    if dev_info is None or dev_info.get("revoked_at") is not None:
        from .board import HubForbidden
        raise HubForbidden(f"unknown or revoked hub device {viewer_device!r}")
    tier = dev_info.get("tier") or "owner"
    allow_targets = list(dev_info.get("allow_targets") or ())
    if tier == "owner":
        return {
            "tier": "owner",
            "allow_targets": allow_targets,
            "exposure_map": {},
            "viewer_leads": set(),
            "allowed_creators": set(),
            "active_devices": {store.device_id},
        }

    raw_pres = store.list_presence() if raw_presence is None else raw_presence
    exposure_map: dict[str, dict] = {}
    with store._lock:
        active_devices = {
            r["device_id"]
            for r in store.db.execute(
                "SELECT device_id FROM hub_devices WHERE revoked_at IS NULL"
            ).fetchall()
        } | {store.device_id}
        exp_rows = store.db.execute(
            "SELECT e.device, e.address, e.role, e.lead, e.expose"
            " FROM hub_node_exposure e"
            " JOIN hub_devices d ON d.device_id = e.device"
            " WHERE d.revoked_at IS NULL"
        ).fetchall()
    for r in exp_rows:
        full = f"{r['device']}/{r['address']}"
        exposure_map[full] = {
            "expose": r["expose"] or "all",
            "role": r["role"] or "",
            "lead": r["lead"],
        }
    for dev, rec in raw_pres.items():
        if not isinstance(rec, dict):
            continue
        for s in (rec.get("sessions") or ()):
            if not isinstance(s, dict) or not isinstance(s.get("address"), str):
                continue
            full = f"{dev}/{s['address'].strip()}"
            exposure_map[full] = {
                "expose": s.get("expose") or "all",
                "role": s.get("role") if isinstance(s.get("role"), str) else "",
                "lead": s.get("lead") if isinstance(s.get("lead"), str) else None,
            }

    viewer_leads: set[str] = set()
    own_rec = raw_pres.get(viewer_device) or {}
    if isinstance(own_rec, dict):
        for s in (own_rec.get("sessions") or ()):
            if isinstance(s, dict) and isinstance(s.get("lead"), str) and s["lead"]:
                ld = qualify_hub_addr(s["lead"], viewer_device)
                if ld:
                    viewer_leads.add(ld)
    for full_k, meta in exposure_map.items():
        if full_k.startswith(f"{viewer_device}/") and isinstance(meta.get("lead"), str) and meta["lead"]:
            ld = qualify_hub_addr(meta["lead"], viewer_device)
            if ld:
                viewer_leads.add(ld)

    allowed_creators: set[str] = set()
    with store._board_lock:
        board = store._get_board_locked(create=False)
        if board is not None:
            for trow in board.list_tasks():
                t_def = task_default_device(trow, store.device_id)
                asg_s = qualify_hub_addr(trow.get("assignee"), t_def) or ""
                own_s = qualify_hub_addr(trow.get("owner"), t_def) or ""
                if (
                    policy._addr_belongs_to_device(asg_s, viewer_device, t_def)
                    or policy._addr_belongs_to_device(own_s, viewer_device, t_def)
                ):
                    cr = qualify_hub_addr(trow.get("creator"), t_def)
                    if cr:
                        allowed_creators.add(cr)

    return {
        "tier": tier,
        "allow_targets": allow_targets,
        "exposure_map": exposure_map,
        "viewer_leads": viewer_leads,
        "allowed_creators": allowed_creators,
        "active_devices": active_devices,
    }


def task_visible_to_viewer(
    trow: dict,
    *,
    hub_device: str,
    viewer_device: str,
    ctx: dict,
) -> bool:
    """True when `trow` on the Hub's board may be viewed by `viewer_device` under its 5-tier policy."""
    viewer_tier = ctx["tier"]
    if viewer_tier == "owner" or viewer_device == hub_device:
        return True
    t_def = task_default_device(trow, hub_device)
    actors = [
        qualify_hub_addr(trow.get(k), t_def)
        for k in ("creator", "assignee", "owner")
    ]
    involves_viewer = any(
        a is not None and policy._addr_belongs_to_device(a, viewer_device, t_def)
        for a in actors
    )
    if viewer_tier in ("segmented", "bot"):
        return involves_viewer
    if involves_viewer:
        return True

    active_devices: set[str] = ctx.get("active_devices") or set()
    exposure_map: dict[str, dict] = ctx.get("exposure_map") or {}
    viewer_leads: set[str] = ctx.get("viewer_leads") or set()
    allowed_creators: set[str] = ctx.get("allowed_creators") or set()
    allow_targets = ctx.get("allow_targets") or ()

    if t_def not in active_devices:
        return False

    for a in actors:
        if not a:
            continue
        if a.endswith("/bus"):
            bus_dev = a[:-4]
            if bus_dev and bus_dev not in active_devices:
                return False
            continue
        try:
            a_dev, a_loc = parse_peer_address(a, allow_user=True)
        except BusError:
            return False
        eff_dev = a_dev or t_def
        if eff_dev not in active_devices:
            return False
        if eff_dev == viewer_device or a_loc.startswith("user:"):
            continue
        meta = exposure_map.get(f"{eff_dev}/{a_loc}")
        if meta is None:
            continue
        exp = meta.get("expose") or "all"
        if exp == "local":
            return False
        if exp == "team":
            full_a = f"{eff_dev}/{a_loc}"
            m_lead = qualify_hub_addr(meta.get("lead"), eff_dev)
            in_team = (
                full_a in viewer_leads
                or full_a in allowed_creators
                or (isinstance(m_lead, str) and m_lead.startswith(f"{viewer_device}/"))
            )
            if not in_team:
                return False

    if allow_targets:
        return any(
            a is not None and policy.target_matches(a, allow_targets, my_device=t_def)
            for a in actors
        )
    return True


def viewer_may_read_task_payload(
    trow: dict,
    *,
    hub_device: str,
    viewer_device: str,
    viewer_tier: str,
) -> bool:
    """True when `viewer_device` may read full task `body` and `report` (owner tier or task participant)."""
    if viewer_tier == "owner" or viewer_device == hub_device:
        return True
    t_def = task_default_device(trow, hub_device)
    return any(
        policy._addr_belongs_to_device(qualify_hub_addr(trow.get(k), t_def), viewer_device, t_def)
        for k in ("creator", "assignee", "owner")
    )


def _project_status_task(trow: dict, hub_device: str, resolved_after: list) -> dict:
    t_def = task_default_device(trow, hub_device)
    gid = trow.get("global_id") or f"{t_def}/{trow['id']}"
    return {
        "id": gid,
        "global_id": gid,
        "authority": t_def,
        "title": trow.get("title") or "",
        "state": trow.get("state") or "queued",
        "creator": qualify_hub_addr(trow.get("creator"), t_def) or "",
        "assignee": qualify_hub_addr(trow.get("assignee"), t_def),
        "owner": qualify_hub_addr(trow.get("owner"), t_def),
        "note": _truncate_note(trow.get("note")),
        "after": resolved_after,
        "has_report": bool(trow.get("report_path")),
        "created_at": trow.get("created_at"),
        "updated_at": trow.get("updated_at"),
    }


def build_status_snapshot(store: "HubStore", viewer_device: str) -> dict:
    """Assemble a read-only, tier-filtered status dictionary for `GET /api/status` and `GET /ui`."""
    now = store.now()
    cutoff = now - store.presence_ttl
    with store._lock:
        pres_rows = store.db.execute(
            "SELECT p.device, p.record, p.updated_at FROM hub_presence p"
            " INNER JOIN hub_devices d ON d.device_id = p.device"
            " WHERE d.revoked_at IS NULL AND p.updated_at >= ?"
            " ORDER BY p.device",
            (cutoff,),
        ).fetchall()
    raw_presence: dict[str, dict] = {}
    pres_updated: dict[str, float] = {}
    for r in pres_rows:
        try:
            raw_presence[r["device"]] = json.loads(r["record"])
            pres_updated[r["device"]] = float(r["updated_at"])
        except (TypeError, ValueError):
            continue

    ctx = viewer_exposure_context(store, viewer_device, raw_presence=raw_presence)
    tier = ctx["tier"]
    if tier == "owner":
        visible_presence = raw_presence
    else:
        visible_presence = policy.filter_presence_for_viewer(
            raw_presence,
            viewer_device,
            tier,
            ctx["allow_targets"],
            viewer_leads=ctx["viewer_leads"],
            allowed_creators=ctx["allowed_creators"],
        )

    with store._board_lock:
        board = store._get_board_locked(create=False)
        raw_with_after = [
            (t, resolve_board_after(board, t, store.device_id))
            for t in (board.list_tasks() if board is not None else ())
        ]

    visible_tasks = [
        _project_status_task(t, store.device_id, r_after)
        for t, r_after in raw_with_after
        if task_visible_to_viewer(t, hub_device=store.device_id, viewer_device=viewer_device, ctx=ctx)
    ]

    open_counts_by_addr: dict[str, int] = {}
    blocked_counts_by_addr: dict[str, int] = {}
    for pt in visible_tasks:
        st = pt["state"]
        if st not in OPEN_STATES:
            continue
        holder = pt.get("owner") or pt.get("assignee")
        if holder:
            open_counts_by_addr[holder] = open_counts_by_addr.get(holder, 0) + 1
            if st == "blocked":
                blocked_counts_by_addr[holder] = blocked_counts_by_addr.get(holder, 0) + 1

    devices_out: list[dict] = []
    if tier == "owner":
        reg_devs = [d for d in store.auth.list_devices() if d.get("revoked_at") is None]
        seen_ids = set()
        for d in reg_devs:
            did = d["device_id"]
            seen_ids.add(did)
            rec = visible_presence.get(did) or {}
            sessions = _format_device_sessions(did, rec.get("sessions") if isinstance(rec, dict) else None,
                                               open_counts_by_addr)
            devices_out.append({
                "device_id": did,
                "online": did in visible_presence,
                "tier": d.get("tier") or "owner",
                "updated_at": pres_updated.get(did),
                "session_count": len(sessions),
                "sessions": sessions,
            })
        for did, rec in sorted(visible_presence.items()):
            if did in seen_ids:
                continue
            sessions = _format_device_sessions(did, rec.get("sessions") if isinstance(rec, dict) else None,
                                               open_counts_by_addr)
            devices_out.append({
                "device_id": did,
                "online": True,
                "tier": "owner",
                "updated_at": pres_updated.get(did),
                "session_count": len(sessions),
                "sessions": sessions,
            })
    else:
        cand_ids = sorted(set(visible_presence.keys()) | ({viewer_device} if viewer_device != store.device_id else set()))
        for did in cand_ids:
            rec = visible_presence.get(did) or {}
            sessions = _format_device_sessions(did, rec.get("sessions") if isinstance(rec, dict) else None,
                                               open_counts_by_addr)
            entry: dict = {
                "device_id": did,
                "online": did in visible_presence,
                "updated_at": pres_updated.get(did),
                "session_count": len(sessions),
                "sessions": sessions,
            }
            if did == viewer_device:
                entry["tier"] = tier
            devices_out.append(entry)

    teams_out = _build_teams(devices_out, open_counts_by_addr, blocked_counts_by_addr)

    open_all = [t for t in visible_tasks if t["state"] in OPEN_STATES]
    open_all.sort(key=lambda t: (-(float(t.get("updated_at") or 0.0)), str(t["global_id"])))

    attention_all = [
        t for t in visible_tasks
        if t["state"] == "blocked"
        or (t["state"] in ("orphaned", "failed") and float(t.get("updated_at") or 0.0) >= now - RECENT_CLOSED_WINDOW_S)
    ]
    prio = {"blocked": 0, "orphaned": 1, "failed": 2}
    attention_all.sort(key=lambda t: (prio.get(t["state"], 9), -(float(t.get("updated_at") or 0.0))))

    recent_closed = [
        t for t in visible_tasks
        if t["state"] in FINAL_TASK_STATES
        and float(t.get("updated_at") or 0.0) >= now - RECENT_CLOSED_WINDOW_S
    ]
    recent_closed.sort(key=lambda t: -(float(t.get("updated_at") or 0.0)))

    total_sessions = sum(d["session_count"] for d in devices_out)
    n_blocked = sum(1 for t in open_all if t["state"] == "blocked")
    n_orphaned = sum(1 for t in recent_closed if t["state"] == "orphaned")
    n_done_recent = sum(1 for t in recent_closed if t["state"] == "done")

    return {
        "ok": True,
        "hub_device": store.device_id,
        "viewer_device": viewer_device,
        "viewer_tier": tier,
        "generated_at": now,
        "counts": {
            "devices_online": sum(1 for d in devices_out if d["online"]),
            "devices_total": len(devices_out),
            "sessions": total_sessions,
            "teams": len(teams_out),
            "tasks_open": len(open_all),
            "tasks_blocked": n_blocked,
            "tasks_orphaned": n_orphaned,
            "tasks_done_recent": n_done_recent,
        },
        "devices": devices_out,
        "teams": teams_out,
        "tasks": {
            "attention": attention_all[:MAX_ATTENTION_TASKS],
            "open": open_all[:MAX_OPEN_TASKS],
            "recent_closed": recent_closed[:MAX_RECENT_CLOSED_TASKS],
        },
    }


def _format_device_sessions(device_id: str, raw_sessions, open_counts: dict[str, int]) -> list[dict]:
    if not isinstance(raw_sessions, list):
        return []
    out: list[dict] = []
    for s in raw_sessions:
        if not isinstance(s, dict) or not isinstance(s.get("address"), str):
            continue
        addr = s["address"].strip()
        full = f"{device_id}/{addr}"
        lead_raw = s.get("lead") if isinstance(s.get("lead"), str) and s.get("lead") else None
        lead_full = qualify_hub_addr(lead_raw, device_id) if lead_raw else None
        out.append({
            "device": device_id,
            "address": addr,
            "full_address": full,
            "kind": s.get("kind") if isinstance(s.get("kind"), str) else "",
            "role": s.get("role") if isinstance(s.get("role"), str) else "",
            "lead": lead_full,
            "team_name": s.get("team_name") if isinstance(s.get("team_name"), str) and s.get("team_name") else None,
            "state": s.get("state") if isinstance(s.get("state"), str) else "",
            "model": s.get("model") if isinstance(s.get("model"), str) else None,
            "cwd": s.get("cwd") if isinstance(s.get("cwd"), str) else None,
            "expose": s.get("expose") if isinstance(s.get("expose"), str) else "all",
            "open_tasks": max(_safe_nonneg_int(s.get("open_tasks")), open_counts.get(full, 0)),
        })
    out.sort(key=lambda x: (0 if x["role"] == "orchestrator" else 1, x["address"]))
    return out


def _build_teams(devices: list[dict], open_counts: dict[str, int], blocked_counts: dict[str, int]) -> list[dict]:
    teams_by_lead: dict[str, dict] = {}
    all_sessions = [s for d in devices for s in d.get("sessions", ())]
    for s in all_sessions:
        if s["role"] == "orchestrator":
            lead_key = s["full_address"]
            entry = teams_by_lead.setdefault(lead_key, {
                "lead": lead_key,
                "team_name": s.get("team_name"),
                "members": [],
            })
            if s.get("team_name") and not entry.get("team_name"):
                entry["team_name"] = s["team_name"]
            entry["members"].append(s)

    for s in all_sessions:
        if s["role"] == "orchestrator":
            continue
        lead_key = s.get("lead")
        if not lead_key:
            continue
        entry = teams_by_lead.setdefault(lead_key, {
            "lead": lead_key,
            "team_name": s.get("team_name"),
            "members": [],
        })
        if s.get("team_name") and not entry.get("team_name"):
            entry["team_name"] = s["team_name"]
        entry["members"].append(s)

    out: list[dict] = []
    for lead_key in sorted(teams_by_lead):
        entry = teams_by_lead[lead_key]
        members = entry["members"]
        if not members:
            continue
        member_addrs = {m["full_address"] for m in members} | {lead_key}
        t_open = sum(open_counts.get(a, 0) for a in member_addrs)
        t_blocked = sum(blocked_counts.get(a, 0) for a in member_addrs)
        out.append({
            "lead": lead_key,
            "team_name": entry.get("team_name"),
            "members": members,
            "open_tasks": t_open,
            "blocked_tasks": t_blocked,
        })
    return out


def safe_json_for_script(obj: dict) -> str:
    """Serialize `obj` safely for embedding inside an HTML `<script type="application/json">` tag."""
    raw = json.dumps(obj, ensure_ascii=False)
    return (
        raw.replace("&", "\\u0026")
        .replace("<", "\\u003c")
        .replace(">", "\\u003e")
        .replace("\u2028", "\\u2028")
        .replace("\u2029", "\\u2029")
    )


UI_CSP = (
    "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; "
    "connect-src 'self'; img-src 'self' data:; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
)


def render_status_html(snapshot: dict) -> bytes:
    """Render the self-contained mobile status HTML page with embedded initial snapshot."""
    embedded = safe_json_for_script(snapshot)
    html = _HTML_TEMPLATE.replace("__INITIAL_STATUS_JSON__", embedded, 1)
    return html.encode("utf-8")


_HTML_TEMPLATE = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
  <meta name="color-scheme" content="light dark">
  <title>agent-bus Hub Status</title>
  <style>
    :root {
      color-scheme: light dark;
      --target-size: 24px;
      --bg-light: #f6f8fa;
      --bg-dark: #0d1117;
      --surface-light: #ffffff;
      --surface-dark: #161b22;
      --surface-alt-light: #eef2f7;
      --surface-alt-dark: #21262d;
      --border-light: #d0d7de;
      --border-dark: #30363d;
      --text-light: #1f2328;
      --text-dark: #e6edf3;
      --muted-light: #59636e;
      --muted-dark: #8b949e;
      --accent-light: #0969da;
      --accent-dark: #58a6ff;
      --ok-bg-light: #dafbe1;
      --ok-bg-dark: #122d1f;
      --ok-fg-light: #1a7f37;
      --ok-fg-dark: #3fb950;
      --warn-bg-light: #fff8c5;
      --warn-bg-dark: #342607;
      --warn-fg-light: #9a6700;
      --warn-fg-dark: #d29922;
      --err-bg-light: #ffebe9;
      --err-bg-dark: #3d1319;
      --err-fg-light: #cf222e;
      --err-fg-dark: #f85149;

      --bg: var(--bg-light);
      --surface: var(--surface-light);
      --surface-alt: var(--surface-alt-light);
      --border: var(--border-light);
      --text: var(--text-light);
      --muted: var(--muted-light);
      --accent: var(--accent-light);
      --ok-bg: var(--ok-bg-light);
      --ok-fg: var(--ok-fg-light);
      --warn-bg: var(--warn-bg-light);
      --warn-fg: var(--warn-fg-light);
      --err-bg: var(--err-bg-light);
      --err-fg: var(--err-fg-light);

      @media (prefers-color-scheme: dark) {
        --bg: var(--bg-dark);
        --surface: var(--surface-dark);
        --surface-alt: var(--surface-alt-dark);
        --border: var(--border-dark);
        --text: var(--text-dark);
        --muted: var(--muted-dark);
        --accent: var(--accent-dark);
        --ok-bg: var(--ok-bg-dark);
        --ok-fg: var(--ok-fg-dark);
        --warn-bg: var(--warn-bg-dark);
        --warn-fg: var(--warn-fg-dark);
        --err-bg: var(--err-bg-dark);
        --err-fg: var(--err-fg-dark);
      }

      @supports (color: light-dark(white, black)) {
        --bg: light-dark(var(--bg-light), var(--bg-dark));
        --surface: light-dark(var(--surface-light), var(--surface-dark));
        --surface-alt: light-dark(var(--surface-alt-light), var(--surface-alt-dark));
        --border: light-dark(var(--border-light), var(--border-dark));
        --text: light-dark(var(--text-light), var(--text-dark));
        --muted: light-dark(var(--muted-light), var(--muted-dark));
        --accent: light-dark(var(--accent-light), var(--accent-dark));
        --ok-bg: light-dark(var(--ok-bg-light), var(--ok-bg-dark));
        --ok-fg: light-dark(var(--ok-fg-light), var(--ok-fg-dark));
        --warn-bg: light-dark(var(--warn-bg-light), var(--warn-bg-dark));
        --warn-fg: light-dark(var(--warn-fg-light), var(--warn-fg-dark));
        --err-bg: light-dark(var(--err-bg-light), var(--err-bg-dark));
        --err-fg: light-dark(var(--err-fg-light), var(--err-fg-dark));
      }
    }

    @media (pointer: coarse) {
      :root {
        --target-size: 44px;
      }
    }

    * {
      box-sizing: border-box;
    }

    html {
      scroll-padding-top: calc(4.25rem + env(safe-area-inset-top, 0px));
      overflow-anchor: auto;
    }

    body {
      margin: 0;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
      background: var(--bg);
      color: var(--text);
      line-height: 1.45;
      overflow-wrap: break-word;
      padding-bottom: max(1.25rem, env(safe-area-inset-bottom, 0px));
    }

    h1, h2, h3 {
      text-wrap: balance;
      margin: 0;
    }

    code {
      font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
      font-size: 0.875em;
      overflow-wrap: anywhere;
    }

    :where(button, [role="button"]) {
      min-block-size: var(--target-size);
      min-inline-size: var(--target-size);
      font: inherit;
      cursor: pointer;
    }

    .topbar {
      position: sticky;
      top: 0;
      z-index: 10;
      background: var(--surface);
      border-bottom: 1px solid var(--border);
      padding-top: max(0.6rem, env(safe-area-inset-top, 0px));
      padding-bottom: 0.6rem;
      padding-left: max(0.9rem, env(safe-area-inset-left, 0px));
      padding-right: max(0.9rem, env(safe-area-inset-right, 0px));
    }

    .topbar-inner {
      max-inline-size: 72rem;
      margin-inline: auto;
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 0.5rem 0.75rem;
    }

    .topbar-title {
      min-inline-size: 0;
    }

    .topbar-title h1 {
      font-size: 1.05rem;
      font-weight: 700;
    }

    .meta-sub {
      font-size: 0.8rem;
      color: var(--muted);
    }

    .toolbar {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 0.4rem;
    }

    .btn {
      border: 1px solid var(--border);
      background: var(--surface-alt);
      color: var(--text);
      border-radius: 0.5rem;
      padding: 0.35rem 0.75rem;
      font-size: 0.85rem;
      font-weight: 600;
    }

    .btn[aria-pressed="true"] {
      border-color: var(--accent);
      color: var(--accent);
    }

    main {
      max-inline-size: 72rem;
      margin-inline: auto;
      padding-top: 0.9rem;
      padding-left: max(0.9rem, env(safe-area-inset-left, 0px));
      padding-right: max(0.9rem, env(safe-area-inset-right, 0px));
      display: grid;
      align-content: start;
      gap: 1rem;
    }

    .banner {
      padding: 0.65rem 0.85rem;
      border-radius: 0.6rem;
      border: 1px solid var(--err-fg);
      background: var(--err-bg);
      color: var(--err-fg);
      font-size: 0.88rem;
    }

    .banner[hidden] {
      display: none;
    }

    .kpi-grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(8.5rem, 1fr));
      gap: 0.6rem;
    }

    .kpi {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 0.65rem;
      padding: 0.7rem 0.85rem;
    }

    .kpi-label {
      font-size: 0.76rem;
      color: var(--muted);
      text-transform: uppercase;
      letter-spacing: 0.03em;
    }

    .kpi-val {
      font-size: 1.35rem;
      font-weight: 700;
      margin-top: 0.15rem;
    }

    .kpi.alert .kpi-val {
      color: var(--err-fg);
    }

    section.panel {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 0.75rem;
      padding: 0.85rem;
      container-type: inline-size;
    }

    section.panel[hidden] {
      display: none;
    }

    .panel-head {
      display: flex;
      flex-wrap: wrap;
      align-items: baseline;
      justify-content: space-between;
      gap: 0.4rem;
      margin-bottom: 0.7rem;
    }

    .panel-head h2 {
      font-size: 0.98rem;
      font-weight: 700;
    }

    .badge {
      display: inline-flex;
      align-items: center;
      border-radius: 999px;
      padding: 0.12rem 0.55rem;
      font-size: 0.75rem;
      font-weight: 600;
      border: 1px solid var(--border);
      background: var(--surface-alt);
      color: var(--text);
      white-space: nowrap;
    }

    .badge.ok {
      background: var(--ok-bg);
      color: var(--ok-fg);
      border-color: transparent;
    }

    .badge.warn {
      background: var(--warn-bg);
      color: var(--warn-fg);
      border-color: transparent;
    }

    .badge.err {
      background: var(--err-bg);
      color: var(--err-fg);
      border-color: transparent;
    }

    .card-grid {
      display: grid;
      gap: 0.65rem;
    }

    @container (inline-size > 38rem) {
      .card-grid {
        grid-template-columns: repeat(2, minmax(0, 1fr));
      }
    }

    .subcard {
      border: 1px solid var(--border);
      border-radius: 0.6rem;
      padding: 0.7rem;
      background: var(--bg);
      min-inline-size: 0;
    }

    .subcard-head {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 0.35rem;
      margin-bottom: 0.45rem;
    }

    .session-list {
      list-style: none;
      margin: 0;
      padding: 0;
      display: grid;
      gap: 0.4rem;
    }

    .session-row {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 0.3rem 0.5rem;
      padding-top: 0.35rem;
      border-top: 1px solid var(--border);
      font-size: 0.85rem;
    }

    .session-meta {
      color: var(--muted);
      font-size: 0.78rem;
    }

    .empty {
      color: var(--muted);
      font-size: 0.86rem;
      margin: 0;
    }

    .table-wrapper {
      overflow: auto;
      max-inline-size: 100%;
      container-type: inline-size;
    }

    table {
      inline-size: 100%;
      border-collapse: separate;
      border-spacing: 0;
      font-size: 0.85rem;
      --label-2: "State";
      --label-3: "Title";
      --label-4: "Worker";
      --label-5: "Note";
      --label-6: "Updated";
    }

    caption.sr-only {
      position: absolute;
      inline-size: 1px;
      block-size: 1px;
      overflow: hidden;
      clip-path: inset(50%);
      white-space: nowrap;
    }

    th, td {
      text-align: start;
      padding: 0.5rem 0.6rem;
      border-bottom: 1px solid var(--border);
      vertical-align: top;
    }

    thead {
      position: sticky;
      inset-block-start: 0;
      z-index: 1;
      background: var(--surface-alt);
    }

    tbody th {
      position: sticky;
      inset-inline-start: 0;
      background: var(--surface);
      font-weight: 600;
      white-space: nowrap;
    }

    @container (width < 600px) {
      table, thead, tbody, tr, th, td {
        display: block;
      }

      thead {
        display: none;
      }

      tr {
        margin-block-end: 0.65rem;
        border: 1px solid var(--border);
        border-radius: 0.6rem;
        background: var(--bg);
        overflow: hidden;
      }

      tbody th {
        position: static;
        background: var(--surface-alt);
        border-bottom: 1px solid var(--border);
      }

      td {
        border-bottom: 1px solid var(--border);
        padding: 0.4rem 0.65rem;
      }

      td:last-child {
        border-bottom: 0;
      }

      td:nth-child(2)::before { content: var(--label-2) ": "; font-weight: 600; color: var(--muted); }
      td:nth-child(3)::before { content: var(--label-3) ": "; font-weight: 600; color: var(--muted); }
      td:nth-child(4)::before { content: var(--label-4) ": "; font-weight: 600; color: var(--muted); }
      td:nth-child(5)::before { content: var(--label-5) ": "; font-weight: 600; color: var(--muted); }
      td:nth-child(6)::before { content: var(--label-6) ": "; font-weight: 600; color: var(--muted); }
    }
  </style>
</head>
<body>
  <header class="topbar">
    <div class="topbar-inner">
      <div class="topbar-title">
        <h1 id="hub-heading">agent-bus Hub</h1>
        <div class="meta-sub" id="hub-meta">Loading status...</div>
      </div>
      <div class="toolbar" role="toolbar" aria-label="View filters and refresh">
        <button type="button" class="btn filter-btn" data-section="all" aria-pressed="true">All</button>
        <button type="button" class="btn filter-btn" data-section="attention" aria-pressed="false">Attention</button>
        <button type="button" class="btn filter-btn" data-section="teams" aria-pressed="false">Teams</button>
        <button type="button" class="btn filter-btn" data-section="devices" aria-pressed="false">Devices</button>
        <button type="button" class="btn filter-btn" data-section="tasks" aria-pressed="false">Tasks</button>
        <button type="button" class="btn" id="refresh-btn">Refresh</button>
      </div>
    </div>
  </header>

  <main>
    <div id="error-banner" class="banner" role="alert" hidden></div>

    <div class="kpi-grid" id="kpi-grid"></div>

    <section class="panel" id="sec-attention" data-group="attention">
      <div class="panel-head">
        <h2>Needs Attention</h2>
        <span class="badge" id="count-attention">0</span>
      </div>
      <div tabindex="0" role="region" aria-labelledby="cap-attention" class="table-wrapper" id="wrap-attention"></div>
    </section>

    <section class="panel" id="sec-teams" data-group="teams">
      <div class="panel-head">
        <h2>Teams</h2>
        <span class="badge" id="count-teams">0</span>
      </div>
      <div class="card-grid" id="grid-teams"></div>
    </section>

    <section class="panel" id="sec-devices" data-group="devices">
      <div class="panel-head">
        <h2>Devices &amp; Agents</h2>
        <span class="badge" id="count-devices">0</span>
      </div>
      <div class="card-grid" id="grid-devices"></div>
    </section>

    <section class="panel" id="sec-tasks" data-group="tasks">
      <div class="panel-head">
        <h2>Open Tasks</h2>
        <span class="badge" id="count-open">0</span>
      </div>
      <div tabindex="0" role="region" aria-labelledby="cap-open" class="table-wrapper" id="wrap-open"></div>
    </section>

    <section class="panel" id="sec-closed" data-group="tasks">
      <div class="panel-head">
        <h2>Recent Completed (24h)</h2>
        <span class="badge" id="count-closed">0</span>
      </div>
      <div tabindex="0" role="region" aria-labelledby="cap-closed" class="table-wrapper" id="wrap-closed"></div>
    </section>
  </main>

  <script id="initial-status" type="application/json">__INITIAL_STATUS_JSON__</script>
  <script>
    (() => {
      const POLL_MS = 10000;
      const FETCH_TIMEOUT_MS = 8000;
      const SCROLL_END_FALLBACK_MS = 250;
      let activeFilter = "all";
      let lastSnapshot = null;
      let lastRenderSig = null;
      let pendingSnapshot = null;
      let pendingForce = false;
      let inFlightCtrl = null;
      let reqSeq = 0;
      const scrollingTargets = new Map();
      let isTouching = false;
      let restoreRafId = null;
      let ignoreScrollUntil = 0;
      let ignoreScrollX = 0;
      let ignoreScrollY = 0;

      function el(tag, cls, text) {
        const node = document.createElement(tag);
        if (cls) node.className = cls;
        if (text !== undefined && text !== null) node.textContent = String(text);
        return node;
      }

      function relTime(ts, nowSec) {
        if (!ts) return "never";
        const diff = Math.max(0, Math.round((nowSec || Date.now() / 1000) - Number(ts)));
        if (diff < 5) return "just now";
        if (diff < 60) return diff + "s ago";
        if (diff < 3600) return Math.floor(diff / 60) + "m ago";
        if (diff < 86400) return Math.floor(diff / 3600) + "h ago";
        return Math.floor(diff / 86400) + "d ago";
      }

      function badgeTone(state) {
        if (state === "blocked" || state === "orphaned" || state === "failed" || state === "gone") return "err";
        if (state === "running" || state === "working" || state === "claimed" || state === "queued") return "warn";
        if (state === "done" || state === "idle" || state === "online") return "ok";
        return "";
      }

      function makeBadge(label, toneOverride) {
        const tone = toneOverride !== undefined ? toneOverride : badgeTone(label);
        return el("span", tone ? "badge " + tone : "badge", label || "unknown");
      }

      function makeRelTimeNode(ts, nowSec, prefix, deviceId, taskKey) {
        const span = el("span", "", (prefix || "") + relTime(ts, nowSec));
        span.dataset.ts = String(ts || "");
        if (prefix) span.dataset.tsPrefix = prefix;
        if (deviceId) span.dataset.deviceTs = deviceId;
        if (taskKey) span.dataset.taskTs = taskKey;
        return span;
      }

      function normalizeTaskRow(t) {
        return {
          id: t.global_id || t.id || "",
          state: t.state || "",
          title: t.title || "",
          worker: t.owner || t.assignee || "",
          note: t.note || "",
          has_updated_at: Boolean(t.updated_at),
        };
      }

      function snapshotSignature(snap) {
        const normDevices = (snap.devices || []).map((d) => ({
          device_id: d.device_id,
          tier: d.tier,
          online: d.online,
          has_heartbeat: Boolean(d.updated_at),
          sessions: d.sessions || [],
        }));
        const tasks = snap.tasks || {};
        return JSON.stringify({
          hub_device: snap.hub_device || "hub",
          viewer_device: snap.viewer_device || "?",
          viewer_tier: snap.viewer_tier || "owner",
          counts: snap.counts || {},
          teams: snap.teams || [],
          devices: normDevices,
          tasks: {
            attention: (tasks.attention || []).map(normalizeTaskRow),
            open: (tasks.open || []).map(normalizeTaskRow),
            recent_closed: (tasks.recent_closed || []).map(normalizeTaskRow),
          },
        });
      }

      function getActiveSelection() {
        try {
          const sel = window.getSelection && window.getSelection();
          if (sel && sel.type === "Range" && sel.toString().length > 0) return sel;
        } catch (_) {}
        return null;
      }

      function hasTextSelection() {
        return Boolean(getActiveSelection());
      }

      function nodeInSelection(sel, node) {
        if (!sel || !node) return false;
        try {
          return typeof sel.containsNode === "function" && sel.containsNode(node, true);
        } catch (_) {
          return false;
        }
      }

      function updateHeader(snap, nowSec) {
        const sel = getActiveSelection();
        const headingEl = document.getElementById("hub-heading");
        if (headingEl && !nodeInSelection(sel, headingEl)) {
          headingEl.textContent = "agent-bus Hub (" + (snap.hub_device || "hub") + ")";
        }
        const metaEl = document.getElementById("hub-meta");
        if (metaEl && !nodeInSelection(sel, metaEl)) {
          metaEl.textContent =
            "viewer: " + (snap.viewer_device || "?") + " (" + (snap.viewer_tier || "owner") + ") · updated " +
            new Date(nowSec * 1000).toLocaleTimeString();
        }
      }

      function updateRelativeTimes(snap, nowSec) {
        const devTs = new Map();
        for (const d of (snap.devices || [])) {
          if (d && d.device_id) devTs.set(d.device_id, d.updated_at || "");
        }
        const taskTs = new Map();
        const tasks = snap.tasks || {};
        for (const bucket of ["attention", "open", "recent_closed"]) {
          for (const t of (tasks[bucket] || [])) {
            if (t) taskTs.set(bucket + ":" + (t.global_id || t.id || ""), t.updated_at || "");
          }
        }
        const sel = getActiveSelection();
        for (const node of document.querySelectorAll("[data-ts]")) {
          if (nodeInSelection(sel, node)) continue;
          if (node.dataset.deviceTs && devTs.has(node.dataset.deviceTs)) {
            node.dataset.ts = String(devTs.get(node.dataset.deviceTs));
          } else if (node.dataset.taskTs && taskTs.has(node.dataset.taskTs)) {
            node.dataset.ts = String(taskTs.get(node.dataset.taskTs));
          }
          const prefix = node.dataset.tsPrefix || "";
          node.textContent = prefix + relTime(node.dataset.ts, nowSec);
        }
      }

      function renderKpis(counts) {
        const grid = document.getElementById("kpi-grid");
        const frag = document.createDocumentFragment();
        const items = [
          ["Devices Online", counts.devices_online + " / " + counts.devices_total, false],
          ["Active Agents", counts.sessions, false],
          ["Teams", counts.teams, false],
          ["Open Tasks", counts.tasks_open, false],
          ["Blocked / Orphan", (counts.tasks_blocked || 0) + (counts.tasks_orphaned || 0),
            ((counts.tasks_blocked || 0) + (counts.tasks_orphaned || 0)) > 0],
          ["Done (24h)", counts.tasks_done_recent || 0, false],
        ];
        for (const [label, val, isAlert] of items) {
          const card = el("div", isAlert ? "kpi alert" : "kpi");
          card.append(el("div", "kpi-label", label), el("div", "kpi-val", val));
          frag.append(card);
        }
        grid.replaceChildren(frag);
      }

      function renderTaskTable(bucket, wrapperId, captionId, captionText, rows, emptyMsg, nowSec) {
        const wrap = document.getElementById(wrapperId);
        const frag = document.createDocumentFragment();
        if (!rows || rows.length === 0) {
          frag.append(el("p", "empty", emptyMsg));
          wrap.replaceChildren(frag);
          return;
        }
        const table = el("table");
        const cap = el("caption", "sr-only", captionText);
        cap.id = captionId;
        const thead = el("thead");
        const hr = el("tr");
        for (const col of ["Task", "State", "Title", "Worker", "Note", "Updated"]) {
          hr.append(el("th", "", col));
        }
        thead.append(hr);

        const tbody = el("tbody");
        for (const t of rows) {
          const tr = el("tr");
          const th = el("th");
          th.scope = "row";
          th.append(el("code", "", t.global_id || t.id));

          const tdState = el("td");
          tdState.append(makeBadge(t.state));

          const tdTitle = el("td", "", t.title || "(untitled)");

          const tdWorker = el("td");
          tdWorker.append(el("code", "", t.owner || t.assignee || "-"));

          const tdNote = el("td", "", t.note || "-");
          const tdUpd = el("td");
          tdUpd.append(makeRelTimeNode(t.updated_at, nowSec, "", "", bucket + ":" + (t.global_id || t.id || "")));

          tr.append(th, tdState, tdTitle, tdWorker, tdNote, tdUpd);
          tbody.append(tr);
        }
        table.append(cap, thead, tbody);
        frag.append(table);
        wrap.replaceChildren(frag);
      }

      function renderTeams(teams) {
        const grid = document.getElementById("grid-teams");
        const frag = document.createDocumentFragment();
        document.getElementById("count-teams").textContent = String((teams || []).length);
        if (!teams || teams.length === 0) {
          frag.append(el("p", "empty", "No active teams."));
          grid.replaceChildren(frag);
          return;
        }
        for (const tm of teams) {
          const card = el("div", "subcard");
          const head = el("div", "subcard-head");
          const titleBox = el("div");
          const heading = el("strong", "", tm.team_name ? tm.team_name + " " : "");
          const leadCode = el("code", "", tm.lead);
          titleBox.append(heading, leadCode);
          const summaryTone = tm.blocked_tasks > 0 ? "err" : (tm.open_tasks > 0 ? "warn" : "ok");
          head.append(
            titleBox,
            makeBadge(tm.open_tasks + " open" + (tm.blocked_tasks ? ", " + tm.blocked_tasks + " blocked" : ""), summaryTone)
          );
          card.append(head);

          const ul = el("ul", "session-list");
          for (const m of tm.members || []) {
            const li = el("li", "session-row");
            const left = el("div");
            left.append(el("code", "", m.full_address));
            const metaParts = [m.kind, m.role, m.model].filter(Boolean).join(" · ");
            if (metaParts) left.append(el("div", "session-meta", metaParts));
            const right = el("div", "toolbar");
            if (m.open_tasks > 0) right.append(makeBadge(m.open_tasks + " tasks", "warn"));
            right.append(makeBadge(m.state || "live"));
            li.append(left, right);
            ul.append(li);
          }
          card.append(ul);
          frag.append(card);
        }
        grid.replaceChildren(frag);
      }

      function renderDevices(devices, nowSec) {
        const grid = document.getElementById("grid-devices");
        const frag = document.createDocumentFragment();
        document.getElementById("count-devices").textContent = String((devices || []).length);
        if (!devices || devices.length === 0) {
          frag.append(el("p", "empty", "No registered devices visible."));
          grid.replaceChildren(frag);
          return;
        }
        for (const d of devices) {
          const card = el("div", "subcard");
          const head = el("div", "subcard-head");
          const left = el("div");
          left.append(el("strong", "", d.device_id));
          const metaEl = el("div", "session-meta");
          if (d.tier) {
            metaEl.append(document.createTextNode("tier: " + d.tier + " · "));
          }
          if (d.updated_at) {
            metaEl.append(makeRelTimeNode(d.updated_at, nowSec, "seen ", d.device_id, ""));
          } else {
            metaEl.append(document.createTextNode("no heartbeat"));
          }
          left.append(metaEl);
          head.append(left, makeBadge(d.online ? "online" : "offline", d.online ? "ok" : ""));
          card.append(head);

          const sessions = d.sessions || [];
          if (sessions.length === 0) {
            card.append(el("p", "empty", "No joined agent sessions."));
          } else {
            const ul = el("ul", "session-list");
            for (const s of sessions) {
              const li = el("li", "session-row");
              const sLeft = el("div");
              sLeft.append(el("code", "", s.address));
              const details = [s.kind, s.role, s.lead ? "lead " + s.lead : "", s.model].filter(Boolean).join(" · ");
              if (details) sLeft.append(el("div", "session-meta", details));
              const sRight = el("div", "toolbar");
              if (s.open_tasks > 0) sRight.append(makeBadge(s.open_tasks + " open", "warn"));
              sRight.append(makeBadge(s.state || "live"));
              li.append(sLeft, sRight);
              ul.append(li);
            }
            card.append(ul);
          }
          frag.append(card);
        }
        grid.replaceChildren(frag);
      }

      function applyFilter(section) {
        activeFilter = section;
        for (const btn of document.querySelectorAll(".filter-btn")) {
          btn.setAttribute("aria-pressed", btn.dataset.section === section ? "true" : "false");
        }
        for (const panel of document.querySelectorAll("section.panel")) {
          if (section === "all") {
            if (panel.id === "sec-attention" && lastSnapshot && ((lastSnapshot.tasks || {}).attention || []).length === 0) {
              panel.hidden = true;
            } else {
              panel.hidden = false;
            }
          } else {
            panel.hidden = panel.dataset.group !== section;
          }
        }
      }

      function captureScrollAnchors() {
        const topbar = document.querySelector(".topbar");
        const topbarBottom = topbar ? topbar.getBoundingClientRect().bottom : 0;
        const anchors = [];
        for (const panel of document.querySelectorAll("section.panel")) {
          if (panel.hidden) continue;
          const rect = panel.getBoundingClientRect();
          if (rect.bottom > topbarBottom) {
            anchors.push({ el: panel, top: rect.top });
          }
        }
        return anchors;
      }

      function computeTargetScrollY(anchors, fallbackY) {
        if (anchors && anchors.length > 0) {
          for (const anchor of anchors) {
            if (anchor && anchor.el && !anchor.el.hidden) {
              const newTop = anchor.el.getBoundingClientRect().top;
              return Math.max(0, Math.round(window.scrollY + (newTop - anchor.top)));
            }
          }
        }
        return fallbackY;
      }

      function isAnyScrolling() {
        return scrollingTargets.size > 0;
      }

      function restoreWindowScroll(x, y) {
        if (Math.abs(window.scrollX - x) <= 1 && Math.abs(window.scrollY - y) <= 1) return;
        ignoreScrollUntil = Date.now() + 80;
        ignoreScrollX = x;
        ignoreScrollY = y;
        try {
          window.scrollTo({ left: x, top: y, behavior: "instant" });
        } catch (_) {
          window.scrollTo(x, y);
        }
      }

      function render(snap, preserveScroll) {
        if (!snap || typeof snap !== "object") return;
        lastSnapshot = snap;
        const nowSec = snap.generated_at || (Date.now() / 1000);
        updateHeader(snap, nowSec);

        const sig = snapshotSignature(snap);
        if (sig === lastRenderSig) {
          updateRelativeTimes(snap, nowSec);
          return;
        }

        const mainEl = document.querySelector("main");
        const savedX = window.scrollX;
        const savedY = window.scrollY;
        const anchors = (preserveScroll && savedY > 0) ? captureScrollAnchors() : [];
        const tableScrolls = [];
        if (preserveScroll) {
          for (const wrap of document.querySelectorAll(".table-wrapper")) {
            tableScrolls.push([wrap, wrap.scrollLeft, wrap.scrollTop]);
          }
          if (mainEl && savedY > 0) {
            const h = Math.ceil(mainEl.getBoundingClientRect().height);
            if (h > 0) mainEl.style.minBlockSize = h + "px";
          }
        }

        renderKpis(snap.counts || {});
        const tasks = snap.tasks || {};
        const att = tasks.attention || [];
        const opn = tasks.open || [];
        const cls = tasks.recent_closed || [];

        const attBadge = document.getElementById("count-attention");
        attBadge.textContent = String(att.length);
        attBadge.className = att.length > 0 ? "badge err" : "badge";
        document.getElementById("count-open").textContent = String(opn.length);
        document.getElementById("count-closed").textContent = String(cls.length);

        renderTaskTable("attention", "wrap-attention", "cap-attention", "Blocked, orphaned, and failed tasks",
          att, "No blocked, orphaned, or recently failed tasks.", nowSec);
        renderTeams(snap.teams || []);
        renderDevices(snap.devices || [], nowSec);
        renderTaskTable("open", "wrap-open", "cap-open", "Open tasks across devices",
          opn, "No open tasks.", nowSec);
        renderTaskTable("recent_closed", "wrap-closed", "cap-closed", "Tasks closed in the last 24 hours",
          cls, "No tasks closed in the last 24 hours.", nowSec);
        applyFilter(activeFilter);
        lastRenderSig = sig;

        if (preserveScroll) {
          for (const [wrap, sl, st] of tableScrolls) {
            wrap.scrollLeft = sl;
            wrap.scrollTop = st;
          }
          if (savedY > 0) {
            const targetY = computeTargetScrollY(anchors, savedY);
            restoreWindowScroll(savedX, targetY);
            if (restoreRafId !== null) cancelAnimationFrame(restoreRafId);
            restoreRafId = requestAnimationFrame(() => {
              restoreRafId = null;
              if (mainEl) mainEl.style.minBlockSize = "";
              if (!isAnyScrolling() && !isTouching) {
                restoreWindowScroll(savedX, computeTargetScrollY(anchors, targetY));
              }
            });
          } else if (mainEl) {
            mainEl.style.minBlockSize = "";
          }
        }
      }

      function flushPending() {
        if (!pendingSnapshot || isAnyScrolling() || isTouching) return;
        if (!pendingForce && hasTextSelection()) {
          const nowSec = pendingSnapshot.generated_at || (Date.now() / 1000);
          updateHeader(pendingSnapshot, nowSec);
          updateRelativeTimes(pendingSnapshot, nowSec);
          return;
        }
        const next = pendingSnapshot;
        pendingSnapshot = null;
        pendingForce = false;
        render(next, true);
      }

      async function refreshNow(force) {
        if (inFlightCtrl) {
          if (!force) return;
          try { inFlightCtrl.abort(); } catch (_) {}
        }
        const mySeq = ++reqSeq;
        const ctrl = typeof AbortController !== "undefined" ? new AbortController() : null;
        inFlightCtrl = ctrl || { abort() {} };
        const timeoutId = ctrl ? setTimeout(() => ctrl.abort(), FETCH_TIMEOUT_MS) : null;
        const banner = document.getElementById("error-banner");
        try {
          const fetchOpts = {
            method: "GET",
            credentials: "same-origin",
            cache: "no-store",
            headers: { "Accept": "application/json" }
          };
          if (ctrl) fetchOpts.signal = ctrl.signal;
          const resp = await fetch("/api/status", fetchOpts);
          if (mySeq !== reqSeq) return;
          if (!resp.ok) {
            banner.textContent = resp.status === 401
              ? "Session unauthorized (401). Reload the page to sign in again."
              : "Status refresh failed (HTTP " + resp.status + ").";
            banner.hidden = false;
            return;
          }
          const data = await resp.json();
          if (mySeq !== reqSeq) return;
          if (!banner.hidden) banner.hidden = true;
          if (isAnyScrolling() || isTouching || (!force && hasTextSelection())) {
            pendingSnapshot = data;
            pendingForce = pendingForce || Boolean(force);
            if (!isAnyScrolling() && !isTouching) {
              const nowSec = data.generated_at || (Date.now() / 1000);
              updateHeader(data, nowSec);
              updateRelativeTimes(data, nowSec);
            }
            return;
          }
          pendingSnapshot = null;
          pendingForce = false;
          render(data, true);
        } catch (err) {
          if (mySeq !== reqSeq) return;
          banner.textContent = (err && err.name === "AbortError")
            ? "Status refresh timed out. Retrying automatically."
            : "Network error while refreshing /api/status.";
          banner.hidden = false;
        } finally {
          if (timeoutId !== null) clearTimeout(timeoutId);
          if (mySeq === reqSeq) inFlightCtrl = null;
        }
      }

      function scrollTargetKey(ev) {
        return (ev && ev.target) ? ev.target : document;
      }

      function clearScrollTarget(target) {
        const timerId = scrollingTargets.get(target);
        if (timerId !== undefined) clearTimeout(timerId);
        scrollingTargets.delete(target);
        if (!isAnyScrolling()) flushPending();
      }

      document.addEventListener("scroll", (ev) => {
        const target = scrollTargetKey(ev);
        if (
          (target === document || target === window)
          && Date.now() < ignoreScrollUntil
          && Math.abs(window.scrollX - ignoreScrollX) <= 1
          && Math.abs(window.scrollY - ignoreScrollY) <= 1
        ) {
          return;
        }
        const prev = scrollingTargets.get(target);
        if (prev !== undefined) clearTimeout(prev);
        scrollingTargets.set(target, setTimeout(() => clearScrollTarget(target), SCROLL_END_FALLBACK_MS));
      }, { capture: true, passive: true });
      document.addEventListener("scrollend", (ev) => {
        clearScrollTarget(scrollTargetKey(ev));
      }, { capture: true, passive: true });

      function updateTouchState(ev) {
        isTouching = Boolean(ev && ev.touches && ev.touches.length > 0);
        if (!isTouching && !isAnyScrolling()) flushPending();
      }
      window.addEventListener("touchstart", updateTouchState, { capture: true, passive: true });
      window.addEventListener("touchend", updateTouchState, { capture: true, passive: true });
      window.addEventListener("touchcancel", updateTouchState, { capture: true, passive: true });
      document.addEventListener("selectionchange", () => {
        if (pendingSnapshot && !hasTextSelection()) flushPending();
      });

      for (const btn of document.querySelectorAll(".filter-btn")) {
        btn.addEventListener("click", () => applyFilter(btn.dataset.section || "all"));
      }
      document.getElementById("refresh-btn").addEventListener("click", () => refreshNow(true));

      try {
        const seed = JSON.parse(document.getElementById("initial-status").textContent || "{}");
        if (seed && seed.ok) render(seed, false);
      } catch (_) {}

      setInterval(() => {
        if (!document.hidden) refreshNow(false);
      }, POLL_MS);
      document.addEventListener("visibilitychange", () => {
        if (!document.hidden) refreshNow(false);
      });
    })();
  </script>
</body>
</html>
"""

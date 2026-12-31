"""Optional fire-and-forget Discord and Telegram webhook alerts on `blocked` or `orphaned` tasks.

Alerts are disabled by default and never block or fail bus operations. Configure in `<bus_dir>/config.json`
(or `<hub_dir>/hub.json` on the Pathway A hub):

```json
{
  "alerts": {
    "enabled": true,
    "events": ["blocked", "orphaned"],
    "discord_webhook_url": "https://discord.com/api/webhooks/...",
    "discord_webhook_env": "DISCORD_WEBHOOK_URL",
    "telegram_bot_token_env": "TELEGRAM_BOT_TOKEN",
    "telegram_chat_id_env": "TELEGRAM_CHAT_ID"
  }
}
```

Or opt in via environment variables with `AGENT_BUS_ALERTS=1` plus `DISCORD_WEBHOOK_URL` and/or
`TELEGRAM_BOT_TOKEN` + `TELEGRAM_CHAT_ID`.
"""
from __future__ import annotations

import http.client
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from .store import Bus

VALID_ALERT_EVENTS = frozenset({"blocked", "orphaned", "failed", "done"})
DEFAULT_ALERT_EVENTS = ("blocked", "orphaned")
DISCORD_MAX_CHARS = 2000
TELEGRAM_MAX_CHARS = 4096
DEFAULT_TIMEOUT_S = 5.0
MAX_RETRY_AFTER_S = 2.0
MAX_ALERT_AGE_S = 3600.0
LOOPBACK_HOSTS = ("127.0.0.1", "localhost", "::1")
_ALERT_CONFIG_KEYS = frozenset({
    "enabled",
    "events",
    "discord_webhook_url",
    "discord_webhook_env",
    "telegram_bot_token",
    "telegram_bot_token_env",
    "telegram_chat_id",
    "telegram_chat_id_env",
    "telegram_api_base",
    "timeout_s",
    "allow_http",
    "include_mirrors",
})

# Per-path stat cache so disabled setups incur zero JSON parsing and zero SQLite queries.
_cfg_cache: dict[str, tuple[tuple[int, int] | None, str, dict | None]] = {}


def validate_alerts_config(raw, label: str = "config.json") -> None:
    """Validate optional `'alerts'` block in `config.json` / `hub.json`."""
    if raw is None:
        return
    if not isinstance(raw, dict):
        raise ValueError(f"{label}: 'alerts' must be a JSON object")
    unknown = set(raw) - _ALERT_CONFIG_KEYS
    if unknown:
        raise ValueError(f"{label}: unknown alerts setting(s) {sorted(unknown)!r}")
    for bkey in ("enabled", "allow_http", "include_mirrors"):
        if bkey in raw and not isinstance(raw[bkey], bool):
            raise ValueError(f"{label}: alerts.{bkey} must be a bool")
    if "events" in raw:
        evs = raw["events"]
        if not isinstance(evs, list) or not all(isinstance(x, str) and x in VALID_ALERT_EVENTS for x in evs):
            raise ValueError(f"{label}: alerts.events must be a list from {sorted(VALID_ALERT_EVENTS)}")
    if "timeout_s" in raw:
        t = raw["timeout_s"]
        if isinstance(t, bool) or not isinstance(t, (int, float)) or t <= 0 or t > 30:
            raise ValueError(f"{label}: alerts.timeout_s must be a number in (0, 30]")
    allow_http = bool(raw.get("allow_http", False))
    for skey in ("telegram_bot_token", "discord_webhook_env", "telegram_bot_token_env", "telegram_chat_id_env"):
        if raw.get(skey) is not None and not isinstance(raw[skey], str):
            raise ValueError(f"{label}: alerts.{skey} must be a string")
    if raw.get("telegram_chat_id") is not None and (
        isinstance(raw["telegram_chat_id"], bool) or not isinstance(raw["telegram_chat_id"], (str, int))
    ):
        raise ValueError(f"{label}: alerts.telegram_chat_id must be a string or integer")
    for ukey in ("discord_webhook_url", "telegram_api_base"):
        val = raw.get(ukey)
        if val is not None:
            if not isinstance(val, str):
                raise ValueError(f"{label}: alerts.{ukey} must be a string")
            if val.strip() and not _valid_webhook_url(val.strip(), allow_http=allow_http):
                raise ValueError(
                    f"{label}: alerts.{ukey} must use https:// (or http:// on loopback with allow_http=true)"
                )


def _valid_webhook_url(url: str, *, allow_http: bool = False) -> bool:
    try:
        parsed = urllib.parse.urlsplit(url)
    except ValueError:
        return False
    if not parsed.hostname:
        return False
    if parsed.scheme == "https":
        return True
    if parsed.scheme == "http" and allow_http and parsed.hostname in LOOPBACK_HOSTS:
        return True
    return False


def _env_sig() -> str:
    return "|".join(
        "1" if os.environ.get(k) else "0"
        for k in ("AGENT_BUS_ALERTS", "DISCORD_WEBHOOK_URL", "TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID")
    )


def load_alerts_config(root: Path, config_path: Path | None = None) -> dict | None:
    """Return active normalized alerts config dict, or None when alerts are disabled/unconfigured."""
    cpath = Path(config_path) if config_path is not None else (Path(root) / "config.json")
    key = str(cpath)
    try:
        st = cpath.stat()
        sig: tuple[int, int] | None = (st.st_mtime_ns, st.st_size)
    except OSError:
        sig = None
    esig = _env_sig()
    cached = _cfg_cache.get(key)
    if cached is not None and cached[0] == sig and cached[1] == esig and not os.environ.get("AGENT_BUS_ALERTS"):
        # Re-evaluate env vars dynamically if env vars are referenced by `*_env`, else return cached None.
        if cached[2] is None:
            return None

    raw_alerts = None
    if sig is not None:
        try:
            doc = json.loads(cpath.read_text(encoding="utf-8"))
            if isinstance(doc, dict):
                raw_alerts = doc.get("alerts")
        except (OSError, ValueError):
            raw_alerts = None

    if isinstance(raw_alerts, dict):
        if raw_alerts.get("enabled") is False:
            _cfg_cache[key] = (sig, esig, None)
            return None
        enabled = bool(raw_alerts.get("enabled", True))
        if not enabled:
            _cfg_cache[key] = (sig, esig, None)
            return None
        allow_http = bool(raw_alerts.get("allow_http", False))
        raw_events = raw_alerts["events"] if "events" in raw_alerts else DEFAULT_ALERT_EVENTS
        events = tuple(dict.fromkeys(
            x for x in (raw_events if isinstance(raw_events, (list, tuple)) else ())
            if isinstance(x, str) and x in VALID_ALERT_EVENTS
        ))
        discord_env = raw_alerts.get("discord_webhook_env")
        discord_url = (
            (raw_alerts.get("discord_webhook_url") or "").strip()
            or (os.environ.get(discord_env, "").strip() if isinstance(discord_env, str) and discord_env else "")
            or os.environ.get("DISCORD_WEBHOOK_URL", "").strip()
        )
        if discord_url and not _valid_webhook_url(discord_url, allow_http=allow_http):
            discord_url = ""

        tg_tok_env = raw_alerts.get("telegram_bot_token_env")
        tg_token = (
            (raw_alerts.get("telegram_bot_token") or "").strip()
            or (os.environ.get(tg_tok_env, "").strip() if isinstance(tg_tok_env, str) and tg_tok_env else "")
            or os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
        )
        tg_chat_env = raw_alerts.get("telegram_chat_id_env")
        tg_chat = (
            str(raw_alerts.get("telegram_chat_id") or "").strip()
            or (os.environ.get(tg_chat_env, "").strip() if isinstance(tg_chat_env, str) and tg_chat_env else "")
            or os.environ.get("TELEGRAM_CHAT_ID", "").strip()
        )
        tg_base = (raw_alerts.get("telegram_api_base") or "https://api.telegram.org").strip().rstrip("/")
        if not _valid_webhook_url(tg_base, allow_http=allow_http):
            tg_token = ""
        timeout_raw = raw_alerts.get("timeout_s", DEFAULT_TIMEOUT_S)
        timeout_s = (
            float(timeout_raw)
            if isinstance(timeout_raw, (int, float)) and not isinstance(timeout_raw, bool) and 0 < timeout_raw <= 30
            else DEFAULT_TIMEOUT_S
        )
        include_mirrors = bool(raw_alerts.get("include_mirrors", False))
        if not events or (not discord_url and not (tg_token and tg_chat)):
            _cfg_cache[key] = (sig, esig, None)
            return None
        res = {
            "events": events,
            "discord_url": discord_url or None,
            "telegram_token": tg_token if (tg_token and tg_chat) else None,
            "telegram_chat_id": tg_chat if (tg_token and tg_chat) else None,
            "telegram_api_base": tg_base,
            "timeout_s": timeout_s,
            "include_mirrors": include_mirrors,
        }
        _cfg_cache[key] = (sig, esig, res)
        return res

    # Environment-only opt-in requires AGENT_BUS_ALERTS=1 so developer shells never fire alerts accidentally.
    if os.environ.get("AGENT_BUS_ALERTS", "").strip() in ("1", "true", "yes"):
        discord_url = os.environ.get("DISCORD_WEBHOOK_URL", "").strip()
        if discord_url and not _valid_webhook_url(discord_url, allow_http=False):
            discord_url = ""
        tg_token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
        tg_chat = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
        if discord_url or (tg_token and tg_chat):
            res = {
                "events": DEFAULT_ALERT_EVENTS,
                "discord_url": discord_url or None,
                "telegram_token": tg_token if (tg_token and tg_chat) else None,
                "telegram_chat_id": tg_chat if (tg_token and tg_chat) else None,
                "telegram_api_base": "https://api.telegram.org",
                "timeout_s": DEFAULT_TIMEOUT_S,
                "include_mirrors": False,
            }
            _cfg_cache[key] = (sig, esig, res)
            return res

    _cfg_cache[key] = (sig, esig, None)
    return None


def format_alert_message(bus: Bus, task: dict, max_chars: int = DISCORD_MAX_CHARS) -> str:
    """Format a concise alert message without exposing full task bodies or webhook secrets."""
    state = task["state"]
    icon = {"blocked": "⚠️", "orphaned": "🚨", "failed": "❌", "done": "✅"}.get(state, "ℹ️")
    tref = task.get("global_id") or f"{bus.settings.device_id}/{task['id']}"
    worker = task.get("owner") or task.get("assignee") or "?"
    creator = task.get("creator") or "?"
    title = (task.get("title") or "").replace("\n", " ").strip()[:160]
    note = (task.get("note") or "").strip()
    head = (
        f"{icon} [agent-bus] task {tref} is {state.upper()}\n"
        f"Title: {title}\n"
        f"Worker: {worker} | Creator: {creator}"
    )
    if not note:
        return head[:max_chars]
    room = max_chars - len(head) - len("\nNote: ")
    if room <= 20:
        return head[:max_chars]
    if len(note) > room:
        note = note[: max(0, room - 10)] + " [... cut]"
    return f"{head}\nNote: {note}"[:max_chars]


def _post_json(url: str, payload: dict, *, timeout_s: float = DEFAULT_TIMEOUT_S, opener=None) -> tuple[bool, str]:
    """POST JSON with stdlib `urllib.request`, honoring HTTP 429 `retry_after` once (fire-and-forget)."""
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    send_fn = opener or urllib.request.urlopen
    for attempt_idx in range(2):
        req = urllib.request.Request(
            url,
            data=body,
            headers={"Content-Type": "application/json", "User-Agent": "agent-bus/0.3"},
            method="POST",
        )
        try:
            with send_fn(req, timeout=timeout_s) as resp:
                code = getattr(resp, "status", 200) or 200
                if 200 <= code < 300:
                    return True, ""
                return False, f"HTTP {code}"
        except urllib.error.HTTPError as e:
            if e.code == 429 and attempt_idx == 0:
                delay = 1.0
                try:
                    err_body = e.read().decode("utf-8", errors="replace")
                    parsed = json.loads(err_body)
                    if isinstance(parsed, dict) and isinstance(parsed.get("retry_after"), (int, float)):
                        delay = float(parsed["retry_after"])
                except (OSError, ValueError, http.client.HTTPException):
                    hdr = e.headers.get("Retry-After") if e.headers else None
                    if hdr:
                        try:
                            delay = float(hdr)
                        except ValueError:
                            delay = 1.0
                time.sleep(max(0.05, min(MAX_RETRY_AFTER_S, delay)))
                continue
            return False, f"HTTP {e.code}"
        except http.client.InvalidURL as e:
            return False, type(e).__name__
        except (urllib.error.URLError, http.client.HTTPException, OSError, ValueError) as e:
            return False, str(e)[:200]
    return False, "rate limited (HTTP 429)"


def claim_pending_alerts(
    bus: Bus,
    *,
    config_path: Path | None = None,
    max_age_s: float = MAX_ALERT_AGE_S,
) -> tuple[dict | None, list[tuple[dict, str, str]]]:
    """Atomically claim unalerted recent task transitions in `bus.db` without making network calls."""
    cfg = load_alerts_config(bus.root, config_path=config_path)
    if cfg is None:
        return None, []
    events = cfg["events"]
    ev_marks = ",".join("?" * len(events))
    claimed: list[tuple[dict, str, str]] = []
    with bus.tx():
        now = bus.now()
        min_updated = now - float(max_age_s)
        bus.db.execute(
            f"DELETE FROM task_alerts WHERE task_id NOT IN ("
            f"SELECT id FROM tasks WHERE state IN ({ev_marks}))",
            events,
        )
        auth_clause = "" if cfg["include_mirrors"] else " AND t.authority IN ('local', ?)"
        auth_args = () if cfg["include_mirrors"] else (bus.settings.device_id,)
        rows = bus.db.execute(
            f"SELECT t.* FROM tasks t"
            f" LEFT JOIN task_alerts a ON a.task_id = t.id"
            f" WHERE t.state IN ({ev_marks}) AND t.updated_at >= ?{auth_clause}"
            f" AND (a.last_state IS NULL OR a.last_state != t.state)"
            f" ORDER BY t.id",
            (*events, min_updated, *auth_args),
        ).fetchall()
        for r in rows:
            t = dict(r)
            bus.db.execute(
                "INSERT INTO task_alerts (task_id, last_state, last_version, alerted_at)"
                " VALUES (?, ?, ?, ?)"
                " ON CONFLICT(task_id) DO UPDATE SET"
                " last_state=excluded.last_state, last_version=excluded.last_version,"
                " alerted_at=excluded.alerted_at",
                (t["id"], t["state"], int(t.get("version") or 1), now),
            )
            d_msg = format_alert_message(bus, t, max_chars=DISCORD_MAX_CHARS)
            tg_msg = format_alert_message(bus, t, max_chars=TELEGRAM_MAX_CHARS)
            claimed.append((t, d_msg, tg_msg))
    return cfg, claimed


def send_claimed_alerts(
    cfg: dict | None,
    items: list[tuple[dict, str, str]],
    *,
    log_fn=None,
    opener=None,
) -> int:
    """Deliver pre-claimed `(task, discord_msg, telegram_msg)` alerts over HTTP (no DB lock held)."""
    if not cfg or not items:
        return 0
    sent_count = 0
    for t, d_msg, tg_msg in items:
        delivered_any = False
        if cfg["discord_url"]:
            ok, err = _post_json(
                cfg["discord_url"],
                {"content": d_msg, "allowed_mentions": {"parse": []}},
                timeout_s=cfg["timeout_s"],
                opener=opener,
            )
            if ok:
                delivered_any = True
            elif callable(log_fn):
                log_fn("alert_error", channel="discord", task=t["id"], state=t["state"], error=err)
        if cfg["telegram_token"] and cfg["telegram_chat_id"]:
            tg_url = f"{cfg['telegram_api_base']}/bot{cfg['telegram_token']}/sendMessage"
            ok, err = _post_json(
                tg_url,
                {"chat_id": cfg["telegram_chat_id"], "text": tg_msg},
                timeout_s=cfg["timeout_s"],
                opener=opener,
            )
            if ok:
                delivered_any = True
            elif callable(log_fn):
                log_fn("alert_error", channel="telegram", task=t["id"], state=t["state"], error=err)
        if delivered_any:
            sent_count += 1
            if callable(log_fn):
                log_fn("alert_sent", task=t["id"], state=t["state"])
    return sent_count


def dispatch_pending(bus: Bus, *, config_path: Path | None = None, opener=None) -> int:
    """Send at most one webhook alert per recent task state entry into configured events (`blocked`, `orphaned`).

    Uses `task_alerts` in `bus.db` for atomic cross-process deduplication and clears rows when a task
    leaves the watched alert states (so `blocked -> running -> blocked` alerts again). Never raises.
    """
    try:
        cfg, items = claim_pending_alerts(bus, config_path=config_path)
        return send_claimed_alerts(cfg, items, log_fn=bus.log, opener=opener)
    except Exception as e:  # fire-and-forget: never crash a task update, sweep, daemon, or hub request
        try:
            bus.log("alert_error", channel="internal", error=str(e)[:200])
        except Exception:
            pass
        return 0

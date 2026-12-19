"""bus doctor: a first health check of this device's bus (DESIGN.md 9.8 phase 0, 7.16).

It changes nothing, except what opening the bus always does (the folder, bus.db and its schema). The
folder checks run before the bus is opened, because opening it sets the folder mode again.

Each check has ok = True (passed), False (failed: exit 1) or None (information only, for example a CLI
that is not installed on this device, or no OS timer: both are optional).
"""
import json
import os
import subprocess
import time
from pathlib import Path

from . import crypto, daemon, oslayer, remote, timer
from .relay.base import RelayOffline
from .relay.folder import find_conflict_copies
from .store import ACTIVE_TASK_STATES, Bus, BusError, Settings, bus_dir

CLIS = ("claude", "codex", "agy")
VERSION_TIMEOUT = 15  # seconds; a CLI that starts slowly (agy, the first run after an update)


def run_cmd(cmd: list[str], timeout: float = VERSION_TIMEOUT) -> tuple[int, str]:
    r = subprocess.run(cmd, capture_output=True, encoding="utf-8", errors="replace", timeout=timeout,
                       stdin=subprocess.DEVNULL)
    return r.returncode, (r.stdout or "") + (r.stderr or "")


def check(name: str, ok: bool | None, detail: str) -> dict:
    return {"check": name, "ok": ok, "detail": detail}


def first_line(text: str) -> str:
    return next((x.strip() for x in text.splitlines() if x.strip()), "")[:200]


def check_cli(name: str, runner) -> dict:
    path = oslayer.which(name)
    if not os.path.isabs(path):  # which() gives the bare name when it finds nothing
        return check(f"cli {name}", None, "not installed (not on PATH or in the usual folders)")
    try:
        code, output = runner(oslayer.command(name, oslayer.which) + ["--version"])
    except subprocess.TimeoutExpired:
        return check(f"cli {name}", False, f"{path}: no answer to --version in {VERSION_TIMEOUT} s")
    except OSError as e:
        return check(f"cli {name}", False, f"{path}: cannot start: {e}"[:300])
    if code:
        return check(f"cli {name}", False, f"{path}: --version exit {code}: {first_line(output)}")
    return check(f"cli {name}", True, f"{path}: {first_line(output) or '(no version text)'}")


def check_folder(root: Path) -> list[dict]:
    if not root.exists():
        return [check("bus folder", None, f"{root} does not exist yet: the first bus command makes it")]
    out = []
    for p in (root, root / "tasks", root / "bus.db"):
        if p.exists():
            ok, how = oslayer.private_state(p, top=p == root)
            out.append(check(f"private {p.name if p != root else 'bus folder'}", ok, f"{p}: {how}"))
    return out


def check_timer(runner, platform: str | None = None) -> dict:
    p = timer.plan("status", platform=platform)
    hint = "optional: the MCP servers sweep while sessions are open"
    if not p["commands"]:  # no automatic timer on this system: `bus timer install` only prints the steps
        return check("os timer", None, f"{p['platform']}: no automatic timer on this system; {hint} "
                                       "(bus timer install prints the cron or Task Scheduler steps)")
    hint += " (bus timer install --apply)"
    try:
        code, output = runner(p["commands"][0])
    except (OSError, subprocess.TimeoutExpired) as e:
        return check("os timer", None, f"{p['platform']}: status check failed ({e}); {hint}"[:300])
    if code:
        return check("os timer", None, f"{p['platform']}: not installed or not loaded; {hint}")
    return check("os timer", True, f"{p['platform']}: loaded")


def check_bus(bus: Bus) -> list[dict]:
    out = []
    mode = bus.db.execute("PRAGMA journal_mode").fetchone()[0]
    st = bus.status()
    out.append(check("bus.db", mode == "wal", f"journal_mode {mode}; " + ", ".join(
        f"{table} {sum(v['count'] for v in st[table].values())}" for table in ("tasks", "messages"))
        + f", nodes {sum(st.get('nodes', {}).values())}"))
    last = bus.meta_get("last_sweep")
    age = None if last is None else bus.now() - float(last)
    late = age is None or age > 10 * bus.settings.sweep_every
    out.append(check("last sweep", None,
                     "never" if age is None else f"{round(age)} s ago" +
                     ("; no session or timer swept for a while" if late and age is not None else "")))
    return out


# ---------- nodes (DESIGN.md 11.8) ----------

def check_nodes(bus: Bus, apply: bool = False) -> list[dict]:
    """Gone nodes, headless workers, stuck work. apply: the safe fixes only (prune the gone nodes that have
    no open tasks; unassign the workers whose lead is gone)."""
    from . import ops
    from .delivery import liveness
    nodes = bus.nodes()
    if not nodes:
        return [check("nodes", None, "none: sessions join with `bus lead` or `bus join`")]
    alive = {n["name"]: liveness(bus, f"@{n['name']}") for n in nodes}
    roles = {r: sum(n["role"] == r for n in nodes) for r in bus.NODE_ROLES}
    out = [check("nodes", None, f"{roles['orchestrator']} orchestrators, {roles['worker']} workers; "
                                f"gone now: {', '.join('@' + k for k, v in alive.items() if v is False) or 'none'}")]
    gone = ops.gone_nodes(bus, alive=lambda n: alive[n["name"]])
    if gone:
        done = ops.prune(bus, "user:doctor", apply=True)["removed"] if apply else []
        out.append(check("gone nodes", None, f"gone longer than keep_gone_nodes, no open tasks: "
                                             f"{', '.join('@' + n['name'] for n in gone)}; " +
                         (f"removed {', '.join(done)}" if apply else "remove with `bus prune --apply` or doctor --apply")))
        if apply:
            nodes = bus.nodes()  # the prune removed nodes and unassigned their workers
    def _lead_alive(lead: str):
        if "/" in lead:
            if not bus.settings.cross_device:
                return False
            dev, _, local = lead.partition("/")
            rs = bus.remote_session(dev, local)
            return bool(rs and rs.get("role") == "orchestrator")
        return alive.get(lead, False)

    headless = [n for n in nodes if n["role"] == "worker" and n["lead"] and _lead_alive(n["lead"]) is False]
    if headless:
        if apply:
            for n in headless:
                ops.move(bus, "user:doctor", n["name"], "none")
        out.append(check("headless workers", None, f"lead gone: {', '.join('@' + n['name'] for n in headless)}; " +
                         ("unassigned" if apply else "unassign with doctor --apply, or `bus move NAME LEAD`")))
    stuck = []
    for n in nodes:
        if alive[n["name"]] is False:
            ids = [t["id"] for t in bus.owned_tasks(f"@{n['name']}", ACTIVE_TASK_STATES)]
            if ids:
                stuck.append(f"@{n['name']} owns {ids}" + (" (agy: run `bus join` again in that conversation if it"
                                                            " is still open)" if n["kind"] == "agy" else ""))
    if stuck:
        out.append(check("stuck work", False, "; ".join(stuck) + ": give it to another node with "
                                                                  "`bus rm NAME --reassign TO`"))
    return out


# ---------- the CLIs' bus setup ----------

def _json(path: Path) -> dict | None:
    try:
        d = json.loads(path.read_text(encoding="utf-8"))
        return d if isinstance(d, dict) else None
    except (OSError, ValueError):
        return None


def _toml(path: Path) -> dict | None:
    try:
        import tomllib
        return tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, ImportError):
        return None


def mcp_entries(home: Path) -> dict:
    """The agent-bus MCP entry of each CLI (None: no entry; "?": the config file cannot be read)."""
    claude_dir = Path(os.environ["CLAUDE_CONFIG_DIR"]) if os.environ.get("CLAUDE_CONFIG_DIR") else home
    codex_home = Path(os.environ.get("CODEX_HOME") or home / ".codex")
    out = {}
    for kind, path, get in (
            ("claude", claude_dir / ".claude.json", lambda d: (d.get("mcpServers") or {}).get("agent-bus")),
            ("codex", codex_home / "config.toml", lambda d: (d.get("mcp_servers") or {}).get("agent-bus")),
            ("agy", home / ".gemini" / "config" / "mcp_config.json",
             lambda d: (d.get("mcpServers") or {}).get("agent-bus"))):
        d = (_toml if path.suffix == ".toml" else _json)(path) if path.exists() else {}
        out[kind] = "?" if d is None else get(d)
    return out


def check_servers() -> dict:
    from . import servers
    s = servers.mcp_servers()
    if s is None:
        return check("mcp servers", None, "this system cannot list processes: not checked")
    old = [x for x in s if x["old"]]
    if old:
        return check("mcp servers", False, f"{len(old)} of {len(s)} run code older than this install: "
                                           f"{'; '.join(x['session'] for x in old)}. {servers.RECONNECT}")
    return check("mcp servers", True if s else None, f"{len(s)} running, all on this code")


def check_setup(root: Path, home: Path, installed: set[str]) -> list[dict]:
    out = [check_servers()]
    for kind, e in mcp_entries(home).items():
        if kind not in installed:
            continue
        if e == "?":
            out.append(check(f"mcp {kind}", None, "cannot read its config file"))
        elif not e:
            out.append(check(f"mcp {kind}", None, "no agent-bus entry: its sessions have no bus tools"))
        elif (e.get("env") or {}).get("AGENT_BUS_DIR") and \
                Path(e["env"]["AGENT_BUS_DIR"]).expanduser().resolve() != root.resolve():
            out.append(check(f"mcp {kind}", False, f"AGENT_BUS_DIR {e['env']['AGENT_BUS_DIR']} is not this bus "
                                                   f"({root}): its sessions use another bus"))
        elif e.get("disabled"):
            out.append(check(f"mcp {kind}", None, "agent-bus entry is disabled"))
        else:
            out.append(check(f"mcp {kind}", True, "agent-bus entry found"))
    if "claude" in installed:
        claude_dir = Path(os.environ["CLAUDE_CONFIG_DIR"]) if os.environ.get("CLAUDE_CONFIG_DIR") else home / ".claude"
        text = json.dumps((_json(claude_dir / "settings.json") or {}).get("hooks") or {})
        missing = [k for k in ("pretool", "stop") if f"hook {k}" not in text]
        out.append(check("claude worker hooks", None if missing else True,
                         f"missing `bus hook {' and '.join(missing)}`: a Claude worker can wait on the user"
                         if missing else "bus hook pretool and stop found"))
    if "agy" in installed:
        agy_dir = Path(os.environ["GEMINI_CONFIG_DIR"]) if os.environ.get("GEMINI_CONFIG_DIR") else home / ".gemini" / "config"
        text = json.dumps(_json(agy_dir / "hooks.json") or {})
        has = "hook agy-pre" in text
        out.append(check("agy hooks", True if has else None,
                         "bus hook agy-pre found" if has else
                         "optional: add `bus hook agy-pre` to ~/.gemini/config/hooks.json (PreInvocation) for "
                         "token-expiry reminders and mid-turn message delivery"))
    if "codex" in installed:
        cfg = _toml(Path(os.environ.get("CODEX_HOME") or home / ".codex") / "config.toml") or {}
        roots = [str(Path(r).expanduser()) for r in (cfg.get("sandbox_workspace_write") or {}).get("writable_roots") or []]
        if cfg.get("sandbox_mode") == "workspace-write" and not any(
                str(root).startswith(r.rstrip("/\\")) for r in roots):
            out.append(check("codex sandbox", False, f"workspace-write cannot write {root}: add it to "
                                                     "[sandbox_workspace_write] writable_roots, or Codex uses the "
                                                     "bus_join tool in place of `bus join`"))
        else:
            out.append(check("codex sandbox", None, f"sandbox_mode {cfg.get('sandbox_mode') or 'not set'}"))
    return out


def check_remote(root: Path, settings: Settings, runner, now=time.time, platform: str | None = None) -> list[dict]:
    """Cross-device checks when settings.cross_device is True: config, token mode, daemon, hub & clock skew."""
    if not settings.cross_device:
        return []
    out = []
    try:
        cfg = remote.load_config(root)
    except (OSError, ValueError) as e:
        return [check("cross-device", False, f"cannot read config.json: {e}"[:300])]
    rcfg = cfg.get("relay") or {}
    pathway = rcfg.get("pathway")
    if pathway not in remote.PATHWAYS:
        return [check("cross-device", False, "cross_device is true, but relay config is missing: run `bus remote init --apply`")]
    out.append(check("cross-device", True, f"enabled ({pathway}, device {settings.device_id})"))

    dp = daemon.plan("status", platform=platform)
    if not dp["commands"]:
        out.append(check("sync daemon", None, f"{dp['platform']}: no automatic service on this system "
                                              "(bus daemon install prints Task Scheduler steps)"))
    else:
        try:
            code, _ = runner(dp["commands"][0])
        except (OSError, subprocess.TimeoutExpired) as e:
            out.append(check("sync daemon", None, f"{dp['platform']}: status check failed ({e})"[:300]))
        else:
            out.append(check("sync daemon", True if code == 0 else None,
                             f"{dp['platform']}: loaded" if code == 0 else
                             f"{dp['platform']}: not installed or not loaded (bus daemon install --apply)"))

    if pathway == "hub":
        tok_path = Path(rcfg.get("token_file") or (root / "relay.token")).expanduser()
        if not tok_path.is_file():
            out.append(check("relay token", False, f"missing token file: {tok_path}"))
        else:
            priv_ok, how = oslayer.private_state(tok_path, top=False)
            tok_txt = tok_path.read_text(encoding="utf-8", errors="replace").strip()
            if not tok_txt:
                out.append(check("relay token", False, f"empty token file: {tok_path}"))
            elif priv_ok is False:
                out.append(check("relay token", False, f"{tok_path}: {how}"))
            else:
                out.append(check("relay token", True, f"{tok_path}: {how}"))
        try:
            relay, _ = daemon.relay_from_config(root)
        except BusError as e:
            out.append(check("hub", False, str(e)[:300]))
            return out
        try:
            h = relay.health(now=now)
        except (RelayOffline, BusError) as e:
            out.append(check("hub", False, str(e)[:300]))
            return out
        out.append(check("hub", bool(h.get("ok")), f"{h['url']} reachable"))
        skew = h.get("clock_skew_s")
        if skew is None:
            out.append(check("hub clock skew", None, "hub response had no Date header"))
        elif abs(skew) > 60:
            out.append(check("hub clock skew", False, f"{skew:+.1f} s (> 60 s): check system clock / NTP"))
        else:
            out.append(check("hub clock skew", True, f"{skew:+.1f} s"))
        try:
            peers = relay.list_presence()
        except (RelayOffline, BusError) as e:
            out.append(check("hub auth", False, str(e)[:300]))
        else:
            out.append(check("hub auth", True, f"authenticated ({len(peers)} devices reporting presence)"))
    elif pathway == "folder":
        folder = rcfg.get("folder")
        if not folder:
            out.append(check("sync folder", False, "relay.folder is not set in config.json"))
            return out
        fdir = Path(folder).expanduser()
        if remote._paths_overlap(root, fdir):
            out.append(check("sync folder", False, f"{fdir} overlaps bus_dir ({root}): never put bus.db in a synced folder"))
        elif not fdir.is_dir():
            out.append(check("sync folder", False, f"folder missing or not mounted: {fdir}"))
        else:
            out.append(check("sync folder", True, f"{fdir} available"))
            conflicts = find_conflict_copies(fdir, my_device=settings.device_id)
            if conflicts:
                out.append(check("sync conflicts", None, f"{len(conflicts)} conflict copy(s) found: run `bus gc`"))
            else:
                out.append(check("sync conflicts", True, "none"))
        if rcfg.get("encrypt", True):
            ok_age, msg_age = crypto.age_available()
            out.append(check("age cli", ok_age, msg_age))
            kp = Path(rcfg.get("age_key") or (root / "relay.age.key")).expanduser().resolve()
            if remote._paths_overlap(kp, fdir):
                out.append(check("age key", False, f"{kp} is inside the synced folder ({fdir}): move it outside"))
            elif not kp.is_file():
                out.append(check("age key", False, f"missing age key file: {kp}"))
            else:
                priv_ok, how = oslayer.private_state(kp, top=False)
                try:
                    pub, _ = crypto.parse_key_file(kp)
                except BusError as e:
                    out.append(check("age key", False, str(e)[:300]))
                else:
                    if priv_ok is False:
                        out.append(check("age key", False, f"{kp}: {how}"))
                    else:
                        out.append(check("age key", True, f"{kp}: {how} ({pub[:16]}...)"))
    return out


def run(root: Path | None = None, runner=None, now=time.time, apply: bool = False, home: Path | None = None) -> dict:
    """All checks. runner(cmd) -> (returncode, output) can be replaced in tests. apply: the safe node fixes."""
    root = Path(root or bus_dir())
    runner = runner or run_cmd
    checks = check_folder(root)
    device = None
    try:
        settings = Settings.load(root)
        device = settings.device_id
        checks.append(check("settings", True, f"device_id {device}, argv_text {settings.argv_text}, "
                                              f"sweep_every {settings.sweep_every} s"))
    except (ValueError, OSError) as e:
        checks.append(check("settings", False, str(e)[:300]))
        settings = None
    if settings is not None:
        try:
            bus = Bus(root=root, settings=settings, now=now)
        except Exception as e:  # report it; doctor must not crash
            checks.append(check("bus.db", False, f"cannot open: {e}"[:300]))
        else:
            try:
                checks += check_bus(bus)
                checks += check_nodes(bus, apply)
            finally:
                bus.close()
        checks += check_remote(root, settings, runner, now=now)
    checks.append(check_timer(runner))
    clis = [check_cli(name, runner) for name in CLIS]
    checks += clis
    checks += check_setup(root, Path(home or oslayer.user_home()),
                          {n for n, c in zip(CLIS, clis) if c["ok"] is not None})
    return {"device": device, "bus_dir": str(root), "ok": all(c["ok"] is not False for c in checks),
            "checks": checks}

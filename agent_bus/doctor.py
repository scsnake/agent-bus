"""bus doctor: a first health check of this device's bus (DESIGN.md 9.8 phase 0, 7.16).

It changes nothing, except what opening the bus always does (the folder, bus.db and its schema). The
folder checks run before the bus is opened, because opening it sets the folder mode again.

Each check has ok = True (passed), False (failed: exit 1) or None (information only, for example a CLI
that is not installed on this device, or no OS timer: both are optional).
"""
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

from . import crypto, daemon, oslayer, remote, timer
from .relay import git as git_relay
from .relay.base import RelayOffline
from .relay.folder import find_conflict_copies
from .store import ACTIVE_TASK_STATES, Bus, BusError, Settings, bus_dir

CLIS = ("claude", "codex", "agy")
VERSION_TIMEOUT = 15  # seconds; a CLI that starts slowly (agy, the first run after an update)
BAD_LINUX_FS = frozenset({"drvfs", "9p", "cifs", "smb3", "smbfs", "nfs", "nfs4"})


def _unescape_mount_path(raw: str) -> str:
    return (
        raw.replace(r"\040", " ")
        .replace(r"\011", "\t")
        .replace(r"\012", "\n")
        .replace(r"\134", "\\")
    )


def _to_posix_mount_target(raw: str | Path) -> str:
    s = str(raw).replace("\\", "/")
    if len(s) >= 3 and s[1] == ":" and s[0].isalpha() and s[2] == "/":
        s = s[2:]
    if not s.startswith("/"):
        s = "/" + s
    while "//" in s:
        s = s.replace("//", "/")
    return s.rstrip("/") or "/"


def check_filesystem(root: Path, mounts_path: Path = Path("/proc/mounts"),
                     platform: str | None = None) -> list[dict]:
    """Warn/fail on Linux/WSL when `bus_dir` lives on drvfs/9p (`/mnt/c`) or a network share (NFS/SMB)."""
    plat = (platform or sys.platform).lower()
    if not plat.startswith("linux") or not mounts_path.is_file():
        return []
    try:
        raw_str = str(root)
        if os.name == "nt" or "\\" in raw_str or (len(raw_str) >= 2 and raw_str[1] == ":" and raw_str[0].isalpha()):
            resolved = _to_posix_mount_target(raw_str)
        else:
            probe = Path(root).expanduser()
            cur = probe
            while not cur.exists() and cur != cur.parent:
                cur = cur.parent
            if cur.exists() and cur != Path("/"):
                resolved = _to_posix_mount_target(cur.resolve() / probe.relative_to(cur))
            else:
                resolved = _to_posix_mount_target(probe)
        lines = mounts_path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return []

    best_mnt = ""
    best_fs = ""
    for line in lines:
        parts = line.split()
        if len(parts) < 3:
            continue
        mnt = _unescape_mount_path(parts[1])
        fstype = parts[2].lower()
        if resolved == mnt or (mnt == "/" and not best_mnt) or resolved.startswith(mnt.rstrip("/") + "/"):
            if len(mnt) >= len(best_mnt):
                best_mnt, best_fs = mnt, fstype
    if not best_fs:
        return []
    if best_fs in BAD_LINUX_FS or best_fs.startswith("nfs"):
        return [check(
            "filesystem",
            False,
            f"{root} is mounted on {best_fs} ({best_mnt}): SQLite WAL locks break over WSL /mnt/* and network "
            f"filesystems; move AGENT_BUS_DIR to a native Linux ext4/xfs home folder with its own device_id",
        )]
    return []


def run_cmd(cmd: list[str], timeout: float = VERSION_TIMEOUT) -> tuple[int, str]:
    r = subprocess.run(cmd, capture_output=True, encoding="utf-8", errors="replace", timeout=timeout,
                       stdin=subprocess.DEVNULL, env=dict(os.environ, GIT_TERMINAL_PROMPT="0"))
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
            if rs:
                return rs.get("role") == "orchestrator"
            # No record of the lead: gone only when its device still reports other sessions. A device with no
            # fresh presence can be asleep or offline: unknown, so never unassign its workers.
            return False if any(r["device"] == dev for r in bus.remote_sessions_list()) else None
        return alive.get(lead, False)

    offline = sorted({n["lead"] for n in nodes if n["role"] == "worker" and n["lead"] and "/" in n["lead"]
                      and _lead_alive(n["lead"]) is None})
    if offline:
        out.append(check("remote leads", None, f"no presence now: {', '.join(offline)}; their workers stay assigned "
                                               "(`bus move NAME none` to unassign)"))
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
    inspect_svcs = not (
        servers.mcp_servers is not servers._ORIG_MCP_SERVERS
        and servers.service_processes is servers._ORIG_SERVICE_PROCESSES
    )
    svcs = (servers.service_processes() or []) if inspect_svcs else []
    old_mcp = [x for x in s if x["old"]]
    old_svc = [x for x in svcs if x["old"]]
    if old_mcp or old_svc:
        parts = []
        if old_mcp:
            parts.append(
                f"{len(old_mcp)} of {len(s)} run code older than this install: "
                f"{'; '.join(x['session'] for x in old_mcp)}. A server of 0.3.1 or later takes over "
                f"a new install by itself within a minute. If they stay in this list, {servers.RECONNECT}"
            )
        if old_svc:
            svc_desc = ", ".join(f"{x['kind']} pid {x['pid']}" for x in old_svc)
            parts.append(
                f"outdated background service(s): {svc_desc} "
                f"(auto-refreshes on POSIX within ~30 s, or restart `bus daemon` / `bus hub`)"
            )
        return check("mcp servers", False, " | ".join(parts))
    svc_names = ", ".join(f"{x['kind']} pid {x['pid']}" for x in svcs)
    svc_tail = f"; background services current ({svc_names})" if svcs else ""
    ok_val = True if (s or svcs) else None
    return check("mcp servers", ok_val, f"{len(s)} running, all on this code{svc_tail}")


def _agy_matcher_covers(matcher, tool: str) -> bool:
    if matcher in (None, "", "*"):
        return True
    if not isinstance(matcher, str):
        return False
    try:
        return bool(re.fullmatch(matcher, tool))
    except re.error:
        return False


def _agy_hooks_installed(cfg: dict | None) -> tuple[bool, bool]:
    """Return (has_agy_pre, has_agy_pretool) from enabled entries in ~/.gemini/config/hooks.json."""
    if not isinstance(cfg, dict):
        return False, False
    has_pre = False
    has_pretool = False
    for group in cfg.values():
        if not isinstance(group, dict) or group.get("enabled") is False:
            continue
        pre_list = group.get("PreInvocation")
        if isinstance(pre_list, list):
            for item in pre_list:
                handlers = item.get("hooks") if isinstance(item, dict) and isinstance(item.get("hooks"), list) else [item]
                for h in handlers:
                    if isinstance(h, dict) and re.search(r"\bhook\s+agy-pre\b", str(h.get("command") or "")):
                        has_pre = True
        pt_list = group.get("PreToolUse")
        if isinstance(pt_list, list):
            for entry in pt_list:
                if not isinstance(entry, dict) or not _agy_matcher_covers(entry.get("matcher"), "ask_question"):
                    continue
                handlers = entry.get("hooks") if isinstance(entry.get("hooks"), list) else [entry]
                for h in handlers:
                    if isinstance(h, dict) and re.search(r"\bhook\s+agy-pretool\b", str(h.get("command") or "")):
                        has_pretool = True
    return has_pre, has_pretool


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
        has_pre, has_pretool = _agy_hooks_installed(_json(agy_dir / "hooks.json"))
        if has_pre and has_pretool:
            detail = "bus hook agy-pre and agy-pretool found"
        elif has_pre:
            detail = ("bus hook agy-pre found (optional: add PreToolUse ask_question -> `bus hook agy-pretool` "
                      "to stop unattended agy workers from blocking on ask_question)")
        else:
            detail = ("optional: add `bus hook agy-pre` (PreInvocation) and `bus hook agy-pretool` "
                      "(PreToolUse ask_question) to ~/.gemini/config/hooks.json")
        out.append(check("agy hooks", True if has_pre else None, detail))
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


def _parse_schtasks_status(output: str) -> str | None:
    """Extract normalized task status ('running', 'ready', 'disabled', 'queued') from PowerShell or schtasks."""
    lines = [ln.strip() for ln in (output or "").splitlines() if ln.strip()]
    if len(lines) == 1 and ":" not in lines[0]:
        val = lines[0].lower()
        return val if val in ("running", "ready", "disabled", "queued") else None
    for line in lines:
        k, sep, v = line.partition(":")
        if not sep:
            continue
        kl = k.strip().lower()
        if kl in ("status", "狀態"):
            vl = v.strip().lower()
            if vl in ("running", "執行中"):
                return "running"
            if vl in ("disabled", "已停用"):
                return "disabled"
            if vl in ("ready", "就緒"):
                return "ready"
            if vl in ("queued", "已排入佇列"):
                return "queued"
            return None
    return None


def check_windows_network(root: Path, runner, platform: str | None = None) -> list[dict]:
    """On Windows, check active TCP listeners on the configured hub port against Windows network profiles."""
    if (platform or sys.platform) != "win32":
        return []
    hub_cfg = Path(root) / "hub" / "hub.json"
    if not hub_cfg.is_file():
        return []
    data = _json(hub_cfg)
    if not isinstance(data, dict):
        return [check("windows network profile", None, f"cannot read {hub_cfg}")]
    try:
        port = int(data.get("port") or 0)
    except (ValueError, TypeError):
        return [check("windows network profile", None, f"invalid port in {hub_cfg}")]
    if not (1 <= port <= 65535):
        return [check("windows network profile", None, f"invalid port {port} in {hub_cfg}")]
    ps = (
        f"$ls = @(Get-NetTCPConnection -State Listen -LocalPort {port} -ErrorAction SilentlyContinue); "
        "if (-not $ls) { 'NO_LISTENER' } else { "
        "foreach ($c in $ls) { "
        "$ip = $c.LocalAddress; "
        "if ($ip -in @('127.0.0.1','::1')) { \"LOOPBACK:$ip\" } "
        "elseif ($ip -in @('0.0.0.0','::')) { "
        "$cats = @(Get-NetConnectionProfile -ErrorAction SilentlyContinue | Select-Object -ExpandProperty NetworkCategory); "
        "\"WILDCARD:$ip:\" + ($cats -join ',') } "
        "else { "
        "$a = Get-NetIPAddress -IPAddress $ip -ErrorAction SilentlyContinue; "
        "$cats = if ($a) { @(Get-NetConnectionProfile -InterfaceIndex $a.InterfaceIndex -ErrorAction SilentlyContinue | Select-Object -ExpandProperty NetworkCategory) } else { @() }; "
        "\"ADDR:$ip:\" + ($cats -join ',') } } }"
    )
    cmd = ["powershell", "-NoProfile", "-Command", ps]
    try:
        code, output = runner(cmd)
    except (OSError, subprocess.TimeoutExpired) as e:
        return [check("windows network profile", None, f"could not query listeners/profiles ({e})"[:300])]
    lines = [ln.strip() for ln in (output or "").splitlines() if ln.strip()]
    if code != 0 or not lines:
        return [check("windows network profile", None, f"could not query Windows listeners on port {port}")]
    if lines == ["NO_LISTENER"]:
        return [check("windows network profile", True, f"no active listener on hub port {port}")]
    exposed: list[str] = []
    unknown: list[str] = []
    safe: list[str] = []
    for ln in lines:
        if ln.startswith("LOOPBACK:"):
            safe.append(ln.split(":", 1)[1])
        elif ln.startswith(("WILDCARD:", "ADDR:")):
            rest = ln.split(":", 1)[1]
            ip, _, cats_raw = rest.rpartition(":")
            cats = [c.strip() for c in cats_raw.split(",") if c.strip()]
            if any(c.lower() == "public" for c in cats):
                exposed.append(f"{ip}:{port}")
            elif cats:
                safe.append(f"{ip} ({'/'.join(dict.fromkeys(cats))})")
            else:
                unknown.append(ip)
        else:
            unknown.append(ln)
    if exposed:
        return [check("windows network profile", False,
                      f"hub port {port} listens on {', '.join(exposed)} while a Windows Public network profile is active: "
                      "bind loopback/private IP or switch profile to Private")]
    if unknown:
        return [check("windows network profile", None,
                      f"hub port {port} listens on {', '.join(unknown)}, but its Windows network profile is unknown")]
    return [check("windows network profile", True, f"hub port {port} listens safely on {', '.join(safe)}")]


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

    dp = daemon.plan("status", platform=platform, root=root)
    if not dp["commands"]:
        out.append(check("sync daemon", None, f"{dp['platform']}: no automatic service on this system"))
    else:
        status_cmd = (
            ["powershell", "-NoProfile", "-Command",
             f"(Get-ScheduledTask -TaskName '{daemon.TASK_NAME}' -ErrorAction Stop).State.ToString()"]
            if dp["platform"] == "schtasks" else dp["commands"][0]
        )
        try:
            code, output = runner(status_cmd)
        except (OSError, subprocess.TimeoutExpired) as e:
            out.append(check("sync daemon", None, f"{dp['platform']}: status check failed ({e})"[:300]))
        else:
            if dp["platform"] == "schtasks" and code == 0:
                st = _parse_schtasks_status(output)
                if st == "running":
                    out.append(check("sync daemon", True, "schtasks: running"))
                elif st == "disabled":
                    out.append(check("sync daemon", False,
                                     "schtasks: disabled (re-enable or run `bus daemon install --apply`)"))
                elif st in ("ready", "queued"):
                    out.append(check("sync daemon", None,
                                     f"schtasks: {st} (scheduled at logon, not running now; run `schtasks /Run /TN agent-bus-daemon`)"))
                else:
                    out.append(check("sync daemon", None, "schtasks: task exists, but status could not be parsed"))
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
    elif pathway == "git":
        ok_git, msg_git = git_relay.git_available()
        out.append(check("git cli", ok_git, msg_git))
        repo = rcfg.get("repo")
        branch = rcfg.get("branch") or "main"
        wdir = Path(rcfg.get("workdir") or (root / "git-relay")).expanduser().resolve()
        root_res = root.expanduser().resolve()
        try:
            repo = git_relay.normalize_repo_url(repo or "")
            branch = git_relay.check_branch(branch)
        except BusError as e:
            out.append(check("git repo", False, str(e)[:300]))
            return out
        if root_res == wdir or root_res.is_relative_to(wdir):
            out.append(check("git workdir", False, f"{wdir} contains bus_dir ({root_res}): never put bus.db in git"))
        else:
            out.append(check("git workdir", True, str(wdir)))
        if ok_git:
            try:
                code, output = runner(oslayer.command("git", oslayer.which) + ["ls-remote", "--heads", "--", repo])
            except (OSError, subprocess.TimeoutExpired) as e:
                out.append(check("git remote", False, f"unreachable ({e})"[:300]))
            else:
                out.append(check("git remote", code == 0,
                                 f"{repo} reachable (branch {branch})" if code == 0 else
                                 f"cannot reach {repo}: {first_line(output) or f'exit {code}'}"))
        if rcfg.get("encrypt", True):
            ok_age, msg_age = crypto.age_available()
            out.append(check("age cli", ok_age, msg_age))
            kp = Path(rcfg.get("age_key") or (root / "relay.age.key")).expanduser().resolve()
            if kp == wdir or kp.is_relative_to(wdir):
                out.append(check("age key", False, f"{kp} is inside the git workdir ({wdir}): move it outside"))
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


def run(root: Path | None = None, runner=None, now=time.time, apply: bool = False, home: Path | None = None,
        platform: str | None = None) -> dict:
    """All checks. runner(cmd) -> (returncode, output) can be replaced in tests. apply: the safe node fixes."""
    root = Path(root or bus_dir())
    runner = runner or run_cmd
    checks = check_filesystem(root, platform=platform) + check_folder(root)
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
        checks += check_remote(root, settings, runner, now=now, platform=platform)
    checks += check_windows_network(root, runner, platform=platform)
    checks.append(check_timer(runner))
    clis = [check_cli(name, runner) for name in CLIS]
    checks += clis
    checks += check_setup(root, Path(home or oslayer.user_home()),
                          {n for n, c in zip(CLIS, clis) if c["ok"] is not None})
    return {"device": device, "bus_dir": str(root), "ok": all(c["ok"] is not False for c in checks),
            "checks": checks}

"""Cross-device sync daemon and OS service installer (DESIGN.md 9.8 Phase 2).

Runs one daemon process per bus folder (guarded by `locks.name = 'daemon'` with PID + start time).
Each cycle flushes the local outbox, pulls and delivers inbound envelopes, refreshes presence,
and runs `maybe_sweep`. While offline, backs off exponentially with jitter and catches up on reconnect.
"""
import json
import os
import random
import signal
import sys
import threading
import time
from pathlib import Path

from . import crypto, files, oslayer, policy, refresh, remote, sweep, sync, timer
from .relay.base import Relay, RelayOffline
from .relay.folder import FolderRelay
from .relay.git import GitRelay
from .relay.hub import HubRelay
from .store import Bus, BusError, Settings, bus_dir

LABEL = "io.github.agent-bus.daemon"
UNIT = "agent-bus-daemon"
TASK_NAME = "agent-bus-daemon"


# (seconds between polls, seconds between presence records) of `bus daemon run`. Git: each poll starts about
# 8 git processes and a fetch, and each presence record is a commit that stays in the history. The presence
# value must stay below half of Settings.presence_ttl, so that one lost record does not hide a device.
DEFAULT_PACE = (2.0, 30.0)
PACE = {"git": (15.0, 120.0)}


def pace(pathway: str | None, interval: float | None = None, presence_every: float | None = None) -> tuple[float, float]:
    """The loop times for a relay pathway; a value that the user gave wins."""
    i, p = PACE.get(pathway or "", DEFAULT_PACE)
    return (i if interval is None else float(interval), p if presence_every is None else float(presence_every))


def daemon_owner() -> str:
    pid = os.getpid()
    start = oslayer.proc_start(pid)
    return f"pid:{pid}:{start}" if start is not None else f"pid:{pid}"


def parse_daemon_owner(owner: str | None) -> tuple[int, str | None] | None:
    """Parse daemon lock owner 'pid:<pid>' or 'pid:<pid>:<proc_start>' (proc_start may contain colons)."""
    if not isinstance(owner, str) or not owner.startswith("pid:"):
        return None
    parts = owner.split(":", 2)
    try:
        pid = int(parts[1])
    except (IndexError, ValueError):
        return None
    if pid <= 0:
        return None
    start = parts[2] if len(parts) == 3 and parts[2] else None
    return pid, start


def relay_from_config(root: Path | None = None, now=None, cipher=None) -> tuple[Relay, dict]:
    """Build the configured `Relay` client from `<bus_dir>/config.json` (hub or folder pathway)."""
    root_p = Path(root or bus_dir())
    settings = Settings.load(root_p)
    if not settings.cross_device:
        raise BusError("cross-device mode is disabled: run `bus remote init --apply` first")
    cfg = remote.load_config(root_p)
    rcfg = cfg.get("relay") or {}
    pathway = rcfg.get("pathway")
    if pathway == "hub":
        tok_path = Path(rcfg.get("token_file") or (root_p / "relay.token")).expanduser()
        if not tok_path.is_file():
            raise BusError(f"relay token file not found: {tok_path}")
        token = tok_path.read_text(encoding="utf-8").strip()
        if not token:
            raise BusError(f"relay token file is empty: {tok_path}")
        relay = HubRelay(
            url=rcfg.get("url", ""),
            token=token,
            cafile=rcfg.get("cafile"),
            allow_http=bool(rcfg.get("allow_http")),
        )
        return relay, rcfg
    if pathway == "folder":
        folder = rcfg.get("folder")
        if not folder:
            raise BusError("folder relay config is missing 'folder' path")
        fdir = Path(folder).expanduser().resolve()
        if remote._paths_overlap(root_p, fdir):
            raise BusError("sync folder must not overlap bus_dir: never put bus.db inside a synced folder")
        enc = bool(rcfg.get("encrypt", True))
        use_cipher = cipher
        if enc and use_cipher is None:
            key_path = Path(rcfg.get("age_key") or (root_p / "relay.age.key")).expanduser().resolve()
            if remote._paths_overlap(key_path, fdir):
                raise BusError("age key file must not be inside the synced folder")
            use_cipher = crypto.AgeCrypto.from_key_file(key_path)
        relay = FolderRelay(
            folder=fdir,
            device_id=settings.device_id,
            cipher=use_cipher if enc else None,
            now=now or time.time,
        )
        return relay, rcfg
    if pathway == "git":
        repo = rcfg.get("repo")
        if not repo:
            raise BusError("git relay config is missing 'repo' URL")
        branch = rcfg.get("branch") or "main"
        wdir = Path(rcfg.get("workdir") or (root_p / "git-relay")).expanduser().resolve()
        root_res = root_p.expanduser().resolve()
        if root_res == wdir or root_res.is_relative_to(wdir):
            raise BusError("git workdir must not contain bus_dir: use a dedicated subfolder or external directory")
        enc = bool(rcfg.get("encrypt", True))
        use_cipher = cipher
        if enc and use_cipher is None:
            key_path = Path(rcfg.get("age_key") or (root_p / "relay.age.key")).expanduser().resolve()
            if key_path == wdir or key_path.is_relative_to(wdir):
                raise BusError("age key file must not be inside the git workdir")
            use_cipher = crypto.AgeCrypto.from_key_file(key_path)
        relay = GitRelay(
            repo_url=repo,
            workdir=wdir,
            device_id=settings.device_id,
            branch=branch,
            cipher=use_cipher if enc else None,
            now=now or time.time,
        )
        return relay, rcfg
    raise BusError(f"relay pathway {pathway!r} is not supported by `bus daemon` yet "
                   f"(supported: {', '.join(remote.SUPPORTED_PATHWAYS)})")


def run_once(bus: Bus, relay: Relay, deliver=None, relay_name: str = "hub",
             allow_devices: list[str] | set[str] | None = None,
             publish_presence: bool = True, run_sweep: bool = True,
             state_fn=None, renew=None,
             peer_policies: dict[str, dict] | None = None) -> dict:
    """Execute one sync cycle: flush outbox, upload chunks, pull inbound, sync presence, and sweep."""
    budget = files.Budget()
    try:
        flushed = sync.flush_outbox(bus, relay, renew=renew, budget=budget)
        files.upload(bus, relay, budget, renew=renew)  # the rest of a large file
        pulled = sync.pull_and_apply(bus, relay, deliver=deliver, relay_name=relay_name,
                                     allow_devices=allow_devices, renew=renew,
                                     peer_policies=peer_policies)
        offline = bool(pulled.get("offline"))
        presence_synced = 0
        if publish_presence and not offline:
            if renew is None or renew():
                try:
                    sync.publish_local_presence(bus, relay, state_fn=state_fn)
                except RelayOffline:
                    offline = True
                except BusError as e:
                    low_err = str(e).lower()
                    if "403" in low_err or "readonly" in low_err or "forbidden" in low_err:
                        bus.log("presence_publish_skipped", error=str(e)[:200])
                    else:
                        raise
                if not offline:
                    try:
                        presence_synced = sync.sync_remote_presence(bus, relay, allow_devices=allow_devices)
                    except RelayOffline:
                        offline = True
    finally:
        if run_sweep:
            sweep.maybe_sweep(bus, deliver=deliver)
        from . import alerts
        alerts.dispatch_pending(bus)
    return {
        "flushed": flushed,
        "pulled": pulled,
        "presence_synced": presence_synced,
        "offline": offline or (flushed["failed"] > 0 and flushed["sent"] == 0 and pulled.get("offline", False)),
    }


def _backoff_delay(interval: float, step: int, max_backoff: float, rng=random) -> float:
    base = min(float(max_backoff), float(interval) * (2 ** max(0, step)))
    return base * rng.uniform(0.8, 1.2)


def _normalize_allow_from_rcfg(rcfg: dict | None, label: str = "config.json") -> list[str] | None:
    if rcfg is None:
        return None
    if not isinstance(rcfg, dict):
        raise ValueError(f"{label}: 'relay' must be a JSON object")
    allow = rcfg.get("allow_devices")
    if allow is None:
        return None
    if not isinstance(allow, list) or not all(isinstance(x, str) and x.strip() for x in allow):
        raise ValueError(f"{label}: relay.allow_devices must be a list of device ids")
    from .address import check_device_id
    try:
        cleaned = list(dict.fromkeys(check_device_id(x) for x in allow))
    except BusError as e:
        raise ValueError(f"{label}: {e}") from None
    if rcfg.get("pathway") == "hub" and cleaned:
        hdev = rcfg.get("hub_device") or "hub"
        if isinstance(hdev, str) and hdev:
            try:
                hdev_c = check_device_id(hdev)
            except BusError as e:
                raise ValueError(f"{label}: {e}") from None
            if hdev_c not in cleaned:
                cleaned.append(hdev_c)
    return cleaned


def effective_allow_devices(root: Path, rcfg: dict | None = None) -> list[str] | None:
    """Normalized `allow_devices` (auto-including `hub_device` for `pathway == 'hub'`) shared by `--once` and `run_loop`."""
    if rcfg is not None:
        return _normalize_allow_from_rcfg(rcfg, str(Path(root) / "config.json"))
    return _load_allow_devices(root)


def _read_raw_relay_cfg(root: Path) -> dict | None:
    f = Path(root) / "config.json"
    if not f.is_file():
        return None
    raw = json.loads(f.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"{f}: config.json must be a JSON object")
    rcfg = raw.get("relay")
    if rcfg is not None and not isinstance(rcfg, dict):
        raise ValueError(f"{f}: 'relay' must be a JSON object")
    return rcfg


def _load_allow_devices(root: Path) -> list[str] | None:
    """Read and validate `relay.allow_devices` from `<root>/config.json` (fail-closed on bad structure)."""
    f = Path(root) / "config.json"
    if not f.is_file():
        return None
    rcfg = _read_raw_relay_cfg(root)
    return _normalize_allow_from_rcfg(rcfg, str(f))


def _sync_relay_location_cursor(bus: Bus, relay_name: str, rcfg: dict | None) -> bool:
    """Reset `relay_cursors[relay_name]` whenever the configured relay location or `device_id` changes."""
    if not isinstance(rcfg, dict) or not rcfg:
        return False
    loc_sig = json.dumps([
        bus.settings.device_id,
        rcfg.get("pathway"),
        rcfg.get("folder"),
        rcfg.get("repo"),
        rcfg.get("branch"),
        rcfg.get("url"),
    ], ensure_ascii=False)
    mkey = f"relay_loc:{relay_name}"
    prev_sig = bus.meta_get(mkey)
    reset = False
    if prev_sig is not None and prev_sig != loc_sig:
        bus.db.execute("DELETE FROM relay_cursors WHERE relay = ?", (relay_name,))
        reset = True
    if prev_sig != loc_sig:
        bus.meta_set(mkey, loc_sig)
    return reset


def _cfg_stat_sig(cfg_path: Path) -> tuple[int, int, int] | None:
    try:
        st = cfg_path.stat()
    except FileNotFoundError:
        return None
    return (st.st_mtime_ns, st.st_size, st.st_ino)


def _secret_file_sig(root: Path, rcfg: dict | None) -> tuple[str, tuple[int, int, int] | None] | None:
    """Stat signature of configured `token_file` (hub) or `age_key` (encrypted folder/git) for hot-reload."""
    if not isinstance(rcfg, dict):
        return None
    pathway = rcfg.get("pathway")
    if pathway == "hub":
        sp = Path(rcfg.get("token_file") or (root / "relay.token")).expanduser()
        return (str(sp), _cfg_stat_sig(sp))
    if pathway in ("folder", "git") and bool(rcfg.get("encrypt", True)):
        sp = Path(rcfg.get("age_key") or (root / "relay.age.key")).expanduser()
        return (str(sp), _cfg_stat_sig(sp))
    return None


def run_loop(bus: Bus, relay: Relay, interval: float = 2.0, presence_every: float = 30.0,
             max_backoff: float = 60.0, stop_event: threading.Event | None = None,
             deliver=None, relay_name: str = "hub",
             allow_devices: list[str] | set[str] | None = None,
             max_cycles: int | None = None, install_signals: bool = False,
             auto_refresh: bool | None = None, watcher=None, exec_fn=None) -> dict:
    """Run the sync loop under an exclusive per-bus lock until stopped (or `max_cycles` reached)."""
    cfg_path = bus.root / "config.json"
    last_cfg_sig = _cfg_stat_sig(cfg_path)
    last_rcfg: dict | None = None
    last_peer_policies: dict[str, dict] = {}
    if allow_devices is None:
        try:
            if last_cfg_sig is not None:
                bus.settings = Settings.load(bus.root)
                last_rcfg = _read_raw_relay_cfg(bus.root)
                last_peer_policies = policy.load_peer_policies(bus.root)
            last_allow: list[str] | set[str] | None = _load_allow_devices(bus.root)
        except (BusError, ValueError, OSError) as e:
            raise BusError(f"invalid config.json in {bus.root}: {e}") from None
    else:
        if last_cfg_sig is not None:
            try:
                last_rcfg = _read_raw_relay_cfg(bus.root)
                last_peer_policies = policy.load_peer_policies(bus.root)
            except (BusError, ValueError, OSError) as e:
                raise BusError(f"invalid config.json in {bus.root}: {e}") from None
        last_allow = allow_devices
    if last_rcfg is not None:
        _sync_relay_location_cursor(bus, relay_name, last_rcfg)
    last_secret_sig = _secret_file_sig(bus.root, last_rcfg)
    rebuilt_relays: list[Relay] = []
    owner = daemon_owner()
    if not bus.lock_acquire("daemon", owner):
        raise BusError(f"another bus daemon is already running for {bus.root}")
    stop = stop_event or threading.Event()
    prev_handlers = {}
    if install_signals and threading.current_thread() is threading.main_thread():
        def _on_sig(signum, frame):
            stop.set()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                prev_handlers[sig] = signal.signal(sig, _on_sig)
            except (ValueError, OSError):
                pass

    do_refresh = (install_signals and refresh.available()) if auto_refresh is None else bool(auto_refresh)
    code_watcher = watcher if watcher is not None else (
        refresh.CodeWatcher(
            check_interval=20.0,
            check_cmd=refresh.service_check_cmd("daemon"),
            on_error=lambda err: bus.log("daemon_refresh_failed", error=err),
        )
        if do_refresh else None
    )

    cycles = 0
    offline_cycles = 0
    backoff_step = 0
    last_presence = -1e18
    last_renew_at: float | None = None
    last_result: dict | None = None
    stopped_reason: str | None = None
    last_cfg_error: str | None = None

    def renew_fn(force: bool = False) -> bool:
        nonlocal last_renew_at
        now_t = bus.now()
        every = min(40.0, bus.settings.lock_ttl / 3.0)
        if force or last_renew_at is None or (now_t - last_renew_at) >= every:
            if not bus.lock_renew("daemon", owner):
                return False
            last_renew_at = bus.now()
        return True

    try:
        while not stop.is_set():
            if not renew_fn():
                stopped_reason = "lock_lost"
                bus.log("daemon_stopped", why="lock lost", owner=owner)
                break
            cur_allow = last_allow
            cur_peers = last_peer_policies
            cur_sig = _cfg_stat_sig(cfg_path)
            cur_secret_sig = _secret_file_sig(bus.root, last_rcfg)
            cfg_changed = cur_sig is not None and cur_sig != last_cfg_sig
            secret_changed = cur_secret_sig != last_secret_sig
            if cfg_changed or secret_changed:
                try:
                    fresh = Settings.load(bus.root) if cur_sig is not None else bus.settings
                    new_rcfg = _read_raw_relay_cfg(bus.root) if cur_sig is not None else last_rcfg
                    new_peers = policy.load_peer_policies(bus.root) if cur_sig is not None else last_peer_policies
                    new_secret_sig = _secret_file_sig(bus.root, new_rcfg)
                    new_allow = (
                        _normalize_allow_from_rcfg(new_rcfg, str(cfg_path))
                        if (fresh.cross_device and allow_devices is None)
                        else last_allow
                    )
                    if fresh.cross_device and (
                        fresh.device_id != bus.settings.device_id
                        or new_rcfg != last_rcfg
                        or new_secret_sig != last_secret_sig
                    ):
                        new_relay, built_rcfg = relay_from_config(bus.root)
                        old_relay = relay
                        old_rname = relay_name
                        new_rname = (built_rcfg.get("pathway") or relay_name) if isinstance(built_rcfg, dict) else relay_name
                        loc_changed = (
                            fresh.device_id != bus.settings.device_id
                            or any(
                                (last_rcfg or {}).get(k) != (new_rcfg or {}).get(k)
                                for k in ("pathway", "folder", "repo", "branch", "url")
                            )
                        )
                        if loc_changed:
                            bus.db.execute("DELETE FROM relay_cursors WHERE relay IN (?, ?)", (old_rname, new_rname))
                        relay = new_relay
                        rebuilt_relays.append(new_relay)
                        relay_name = new_rname
                        close_old = getattr(old_relay, "close", None)
                        if callable(close_old):
                            try:
                                close_old()
                            except Exception:
                                pass
                    bus.settings = fresh
                    last_rcfg = new_rcfg
                    last_secret_sig = new_secret_sig
                    if new_rcfg is not None:
                        _sync_relay_location_cursor(bus, relay_name, new_rcfg)
                    last_peer_policies = new_peers
                    cur_peers = last_peer_policies
                    if fresh.cross_device and allow_devices is None:
                        last_allow = new_allow
                        cur_allow = last_allow
                    if cur_sig is not None:
                        last_cfg_sig = cur_sig
                    last_cfg_error = None
                except (BusError, ValueError, OSError) as e:
                    err_s = str(e)[:200]
                    if err_s != last_cfg_error:
                        bus.log("daemon_config_error", error=err_s)
                        last_cfg_error = err_s
                    cur_allow = last_allow
                    cur_peers = last_peer_policies
            if not bus.settings.cross_device:
                stopped_reason = "disabled"
                bus.log("daemon_stopped", why="cross_device disabled", owner=owner)
                break
            now = bus.now()
            do_presence = (now - last_presence) >= presence_every
            try:
                last_result = run_once(
                    bus, relay, deliver=deliver, relay_name=relay_name,
                    allow_devices=cur_allow, publish_presence=do_presence, run_sweep=True,
                    renew=renew_fn, peer_policies=cur_peers,
                )
            except RelayOffline:
                try:
                    sweep.maybe_sweep(bus, deliver=deliver)
                except Exception:
                    pass
                last_result = {"offline": True}
            except Exception as e:
                try:
                    sweep.maybe_sweep(bus, deliver=deliver)
                except Exception:
                    pass
                bus.log("daemon_error", error=str(e)[:300])
                last_result = {"offline": True, "error": str(e)[:300]}
            cycles += 1
            if last_result.get("offline"):
                offline_cycles += 1
                backoff_step = min(backoff_step + 1, 8)
                wait_s = _backoff_delay(interval, backoff_step, max_backoff)
            else:
                if do_presence:
                    last_presence = now
                backoff_step = 0
                wait_s = float(interval)
            if code_watcher is not None and code_watcher.poll():
                stopped_reason = "refreshed"
                bus.log("daemon_refresh", pid=os.getpid(), owner=owner)
                break
            if max_cycles is not None and cycles >= max_cycles:
                break
            stop.wait(wait_s)
    finally:
        for sig, h in prev_handlers.items():
            try:
                signal.signal(sig, h)
            except (ValueError, OSError):
                pass
        for r_built in rebuilt_relays:
            if r_built is relay:
                close_r = getattr(r_built, "close", None)
                if callable(close_r):
                    try:
                        close_r()
                    except Exception:
                        pass
        bus.lock_release("daemon", owner)

    if stopped_reason == "refreshed":
        close_relay = getattr(relay, "close", None)
        if callable(close_relay):
            try:
                close_relay()
            except Exception:
                pass
        cmd = refresh.cli_exec_argv()
        if exec_fn is not None:
            exec_fn(cmd)
        else:
            try:
                bus.close()
            except Exception:
                pass
            refresh.prepare_exec_env()
            os.execv(cmd[0], cmd)

    return {"cycles": cycles, "offline_cycles": offline_cycles, "stopped": stopped_reason, "last": last_result}


# ---------- OS service install / uninstall / status (mirrors timer.py) ----------

def daemon_command() -> list[str]:
    return [sys.executable, "-m", "agent_bus.cli", "daemon", "run"]


def launchd_plist(home: Path) -> str:
    args = "".join(f"\n    <string>{timer._xml(a)}</string>" for a in daemon_command())
    env = "".join(f"\n    <key>{timer._xml(k)}</key><string>{timer._xml(v)}</string>" for k, v in timer._env().items())
    log = bus_dir() / "daemon.log"
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>{LABEL}</string>
  <key>ProgramArguments</key>
  <array>{args}
  </array>
  <key>EnvironmentVariables</key>
  <dict>{env}
  </dict>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
  <key>ThrottleInterval</key><integer>10</integer>
  <key>StandardOutPath</key><string>/dev/null</string>
  <key>StandardErrorPath</key><string>{timer._xml(str(log))}</string>
</dict>
</plist>
"""


def systemd_service() -> str:
    cmd = " ".join(f'"{a}"' if " " in a else a for a in daemon_command())
    env = "".join(f'Environment="{k}={v}"\n' for k, v in timer._env().items())
    return f"""[Unit]
Description=agent-bus cross-device sync daemon
After=network-online.target

[Service]
Type=simple
Restart=always
RestartSec=5
{env}ExecStart={cmd}

[Install]
WantedBy=default.target
"""


def daemon_platform(platform: str | None = None) -> str:
    """Service manager for the sync daemon: launchd (macOS), systemd (Linux), schtasks (Windows), else manual."""
    p = platform or sys.platform
    if p == "win32":
        return "schtasks"
    return timer.platform_kind(p)


def windows_pythonw(exe: str | None = None) -> str:
    """Prefer pythonw.exe beside python.exe on Windows so logon tasks do not flash a console window."""
    p = Path(exe or sys.executable)
    if p.name.lower() == "python.exe":
        pw = p.with_name("pythonw.exe")
        if pw.is_file():
            return str(pw)
    return str(p)


def windows_launcher(root: Path, env: dict | None = None) -> str:
    """Small launcher script for Windows Task Scheduler: sets env, logs stdio (needed for pythonw), runs daemon."""
    root_abs = Path(root).expanduser().resolve()
    env = timer._env() if env is None else env
    log_path = root_abs / "daemon.log"
    lines = [
        "# Auto-generated by `bus daemon install` for Windows logon Task Scheduler.",
        "import os, sys",
        f"os.environ['AGENT_BUS_DIR'] = {str(root_abs)!r}",
    ]
    for k, v in env.items():
        if k in timer.PASS_ENV and k != "AGENT_BUS_DIR":
            lines.append(f"os.environ[{k!r}] = {v!r}")
    lines += [
        f"_log = open({str(log_path)!r}, 'a', encoding='utf-8', errors='replace', buffering=1)",
        "sys.stdout = _log",
        "sys.stderr = _log",
        "from agent_bus.cli import run",
        "raise SystemExit(run(['daemon', 'run']))",
        "",
    ]
    return "\n".join(lines)


def windows_task_xml(launcher: Path, exe: str | None = None) -> str:
    """Task Scheduler XML: interactive user logon session (NOT Session 0), no 72 h kill, restart on failure."""
    cmd = timer._xml(windows_pythonw(exe))
    args = f"&quot;{timer._xml(str(launcher))}&quot;"
    return f"""<?xml version="1.0" encoding="UTF-16"?>
<Task version="1.2" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <RegistrationInfo>
    <Description>agent-bus cross-device sync daemon</Description>
  </RegistrationInfo>
  <Triggers>
    <LogonTrigger>
      <Enabled>true</Enabled>
    </LogonTrigger>
  </Triggers>
  <Principals>
    <Principal id="Author">
      <LogonType>InteractiveToken</LogonType>
      <RunLevel>LeastPrivilege</RunLevel>
    </Principal>
  </Principals>
  <Settings>
    <MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>
    <DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>
    <StopIfGoingOnBatteries>false</StopIfGoingOnBatteries>
    <AllowHardTerminate>true</AllowHardTerminate>
    <StartWhenAvailable>true</StartWhenAvailable>
    <RunOnlyIfNetworkAvailable>false</RunOnlyIfNetworkAvailable>
    <AllowStartOnDemand>true</AllowStartOnDemand>
    <Enabled>true</Enabled>
    <Hidden>true</Hidden>
    <ExecutionTimeLimit>PT0S</ExecutionTimeLimit>
    <RestartOnFailure>
      <Interval>PT1M</Interval>
      <Count>999</Count>
    </RestartOnFailure>
  </Settings>
  <Actions Context="Author">
    <Exec>
      <Command>{cmd}</Command>
      <Arguments>{args}</Arguments>
    </Exec>
  </Actions>
</Task>
"""


def plan(action: str, home: Path | None = None, platform: str | None = None, uid: int | None = None,
         root: Path | None = None, exe: str | None = None) -> dict:
    """Files to write or delete and commands to run for daemon install, uninstall, stop, or status."""
    home = Path(home or oslayer.user_home()).expanduser().resolve()
    default_home = oslayer.user_home().expanduser().resolve()
    root_p = (Path(root) if root is not None else (home / ".agent-bus" if home != default_home else bus_dir())).expanduser().resolve()
    kind = daemon_platform(platform)
    uid = os.getuid() if uid is None and hasattr(os, "getuid") else (uid or 0)
    out = {"platform": kind, "action": action, "write": {}, "delete": [], "commands": [], "notes": []}
    if kind == "launchd":
        f = home / "Library" / "LaunchAgents" / f"{LABEL}.plist"
        if action == "install":
            out["write"][str(f)] = launchd_plist(home)
            out["commands"] = [["launchctl", "bootout", f"gui/{uid}/{LABEL}"],
                               ["launchctl", "bootstrap", f"gui/{uid}", str(f)]]
        elif action == "uninstall":
            out["commands"] = [["launchctl", "bootout", f"gui/{uid}/{LABEL}"]]
            out["delete"] = [str(f)]
        elif action == "stop":
            out["commands"] = [["launchctl", "bootout", f"gui/{uid}/{LABEL}"]]
        else:
            out["commands"] = [["launchctl", "print", f"gui/{uid}/{LABEL}"]]
            out["notes"].append(f"plist {'exists' if f.exists() else 'missing'}: {f}")
    elif kind == "systemd":
        d = home / ".config" / "systemd" / "user"
        svc = d / f"{UNIT}.service"
        if action == "install":
            out["write"] = {str(svc): systemd_service()}
            out["commands"] = [["systemctl", "--user", "daemon-reload"],
                               ["systemctl", "--user", "enable", "--now", f"{UNIT}.service"]]
        elif action == "uninstall":
            out["commands"] = [["systemctl", "--user", "disable", "--now", f"{UNIT}.service"]]
            out["delete"] = [str(svc)]
            out["notes"].append("then: systemctl --user daemon-reload")
        elif action == "stop":
            out["commands"] = [["systemctl", "--user", "stop", f"{UNIT}.service"]]
        else:
            out["commands"] = [["systemctl", "--user", "status", f"{UNIT}.service", "--no-pager"]]
    elif kind == "schtasks":
        xml_path = root_p / f"{TASK_NAME}.xml"
        launcher_path = root_p / "daemon-launch.py"
        if action == "install":
            out["write"] = {
                str(launcher_path): windows_launcher(root_p),
                str(xml_path): windows_task_xml(launcher_path, exe=exe),
            }
            out["commands"] = [
                ["schtasks", "/Create", "/TN", TASK_NAME, "/XML", str(xml_path), "/F"],
                ["schtasks", "/Run", "/TN", TASK_NAME],
            ]
            out["notes"].append("Runs at logon in your interactive user session (not Session 0).")
            out["notes"].append("Before upgrading on Windows, run `bus daemon stop --apply` and close agent sessions.")
        elif action == "uninstall":
            out["commands"] = [
                ["schtasks", "/End", "/TN", TASK_NAME],
                ["schtasks", "/Delete", "/TN", TASK_NAME, "/F"],
            ]
            out["delete"] = [str(xml_path), str(launcher_path)]
        elif action == "stop":
            out["commands"] = [["schtasks", "/End", "/TN", TASK_NAME]]
        else:
            out["commands"] = [["schtasks", "/Query", "/TN", TASK_NAME, "/FO", "LIST", "/V"]]
            out["notes"].append(f"task xml {'exists' if xml_path.exists() else 'missing'}: {xml_path}")
    else:
        cmd = " ".join(daemon_command())
        out["notes"] += [
            "No automatic install on this platform. Run in your user session:",
            cmd,
        ]
    return out


def _daemon_lock_owner(root: Path) -> str | None:
    """Read locks.owner for name='daemon' from <root>/bus.db without mutating the database."""
    import sqlite3
    db = Path(root).expanduser().resolve() / "bus.db"
    if not db.is_file():
        return None
    try:
        con = sqlite3.connect(f"{db.as_uri()}?mode=ro", uri=True, timeout=1)
        try:
            row = con.execute("SELECT owner FROM locks WHERE name = 'daemon'").fetchone()
        finally:
            con.close()
    except sqlite3.Error:
        return None
    return row[0] if row and isinstance(row[0], str) else None


def _pid_verified(pid: int, start: str | None) -> bool:
    """True only when pid is alive (not self) AND its process start time strictly matches `start`."""
    if pid == os.getpid() or not start or not oslayer.pid_alive(pid):
        return False
    now_start = oslayer.proc_start(pid)
    return now_start is not None and now_start == start


def _release_lock_owner(root: Path, owner: str) -> None:
    """Release the daemon lock row only if it still belongs to `owner` (after confirmed forced termination)."""
    import sqlite3
    db = Path(root).expanduser().resolve() / "bus.db"
    if not db.is_file():
        return
    try:
        con = sqlite3.connect(db, timeout=5, isolation_level=None)
        try:
            con.execute("DELETE FROM locks WHERE name = 'daemon' AND owner = ?", (owner,))
        finally:
            con.close()
    except sqlite3.Error:
        pass


def stop_daemon(root: Path | None = None, home: Path | None = None, platform: str | None = None,
                uid: int | None = None, apply_changes: bool = False, runner=None) -> dict:
    """Stop the OS sync daemon service and any verified foreground daemon PID holding the daemon lock."""
    root_p = Path(root or bus_dir()).expanduser().resolve()
    p = plan("stop", home=home, platform=platform, uid=uid, root=root_p)
    owner = _daemon_lock_owner(root_p)
    parsed = parse_daemon_owner(owner)
    live_pid = None
    if parsed:
        pid, start = parsed
        if _pid_verified(pid, start):
            live_pid = pid
        elif pid != os.getpid() and oslayer.pid_alive(pid):
            p["unverified_lock_pid"] = pid
            p["notes"].append(f"lock pid {pid} has unverified start time: skipped direct termination")
    p["lock_pid"] = live_pid
    p["ok"] = True
    if not apply_changes:
        p["dry_run"] = "nothing changed: add --apply to do this"
        return p
    p["results"] = apply(p, runner=runner)
    if live_pid is not None and _pid_verified(live_pid, parsed[1]):
        if p["platform"] == "schtasks":
            cmd = ["taskkill", "/PID", str(live_pid), "/T", "/F"]
            if runner is not None:
                code, output = runner(cmd)
            else:
                import subprocess
                try:
                    r = subprocess.run(cmd, capture_output=True, encoding="utf-8", errors="replace", timeout=15)
                    code, output = r.returncode, (r.stdout + r.stderr).strip()
                except subprocess.TimeoutExpired:
                    code, output = 124, "taskkill timed out after 15 s"
            p["results"].append({"ran": cmd, "code": code, "output": output[:300]})
            if code == 0:
                p["stopped_pid"] = live_pid
                if owner:
                    _release_lock_owner(root_p, owner)
            elif oslayer.pid_alive(live_pid):  # taskkill also fails when the process ended just before it
                p["ok"] = False
        else:
            try:
                os.kill(live_pid, signal.SIGTERM)
                p["stopped_pid"] = live_pid
            except OSError as e:
                p["notes"].append(f"SIGTERM pid {live_pid} failed: {e}")
                p["ok"] = False
    elif p.get("unverified_lock_pid") is not None and oslayer.pid_alive(p["unverified_lock_pid"]):
        p["ok"] = False
    pid = live_pid or p.get("unverified_lock_pid")
    if pid is not None and "stopped_pid" not in p and not oslayer.pid_alive(pid):
        # The service manager ended it (schtasks /End is a hard kill): it could not release its lock itself.
        p["stopped_pid"] = pid
        _release_lock_owner(root_p, owner)
    return p


def apply(p: dict, runner=None) -> list[dict]:
    return timer.apply(p, runner=runner)

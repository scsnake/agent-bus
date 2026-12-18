"""Cross-device sync daemon and OS service installer (DESIGN.md 9.8 Phase 2).

Runs one daemon process per bus folder (guarded by `locks.name = 'daemon'` with PID + start time).
Each cycle flushes the local outbox, pulls and delivers inbound envelopes, refreshes presence,
and runs `maybe_sweep`. While offline, backs off exponentially with jitter and catches up on reconnect.
"""
import os
import random
import signal
import sys
import threading
import time
from pathlib import Path

from . import crypto, oslayer, remote, sweep, sync, timer
from .relay.base import Relay, RelayOffline
from .relay.folder import FolderRelay
from .relay.hub import HubRelay
from .store import Bus, BusError, Settings, bus_dir

LABEL = "io.github.agent-bus.daemon"
UNIT = "agent-bus-daemon"


def daemon_owner() -> str:
    pid = os.getpid()
    start = oslayer.proc_start(pid)
    return f"pid:{pid}:{start}" if start is not None else f"pid:{pid}"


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
    raise BusError(f"relay pathway {pathway!r} is not supported by `bus daemon` yet "
                   f"(supported: {', '.join(remote.SUPPORTED_PATHWAYS)})")


def run_once(bus: Bus, relay: Relay, deliver=None, relay_name: str = "hub",
             allow_devices: list[str] | set[str] | None = None,
             publish_presence: bool = True, run_sweep: bool = True, state_fn=None, renew=None) -> dict:
    """Run one sync cycle: flush outbox, pull & deliver inbound envelopes, sync presence, and sweep."""
    flushed = sync.flush_outbox(bus, relay, renew=renew)
    pulled = sync.pull_and_apply(bus, relay, deliver=deliver, relay_name=relay_name,
                                 allow_devices=allow_devices, renew=renew)
    offline = bool(pulled.get("offline"))
    presence_synced = 0
    if publish_presence and not offline:
        if renew is None or renew():
            try:
                sync.publish_local_presence(bus, relay, state_fn=state_fn)
                presence_synced = sync.sync_remote_presence(bus, relay, allow_devices=allow_devices)
            except RelayOffline:
                offline = True
    if run_sweep:
        sweep.maybe_sweep(bus, deliver=deliver)
    return {
        "flushed": flushed,
        "pulled": pulled,
        "presence_synced": presence_synced,
        "offline": offline or (flushed["failed"] > 0 and flushed["sent"] == 0 and pulled.get("offline", False)),
    }


def _backoff_delay(interval: float, step: int, max_backoff: float, rng=random) -> float:
    base = min(float(max_backoff), float(interval) * (2 ** max(0, step)))
    return base * rng.uniform(0.8, 1.2)


def run_loop(bus: Bus, relay: Relay, interval: float = 2.0, presence_every: float = 30.0,
             max_backoff: float = 60.0, stop_event: threading.Event | None = None,
             deliver=None, relay_name: str = "hub",
             allow_devices: list[str] | set[str] | None = None,
             max_cycles: int | None = None, install_signals: bool = False) -> dict:
    """Run the sync loop under an exclusive per-bus lock until stopped (or `max_cycles` reached)."""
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

    cycles = 0
    offline_cycles = 0
    backoff_step = 0
    last_presence = -1e18
    last_result: dict | None = None
    stopped_reason: str | None = None
    renew_fn = lambda: bus.lock_renew("daemon", owner)
    try:
        while not stop.is_set():
            if not renew_fn():
                stopped_reason = "lock_lost"
                bus.log("daemon_stopped", why="lock lost", owner=owner)
                break
            cur_allow = allow_devices
            cfg_path = bus.root / "config.json"
            if cfg_path.is_file():
                try:
                    fresh = Settings.load(bus.root)
                    if not fresh.cross_device:
                        stopped_reason = "disabled"
                        bus.log("daemon_stopped", why="cross_device disabled", owner=owner)
                        break
                    if allow_devices is None:
                        cur_allow = (remote.load_config(bus.root).get("relay") or {}).get("allow_devices")
                except (ValueError, OSError) as e:
                    bus.log("daemon_config_error", error=str(e)[:200])
            elif not bus.settings.cross_device:
                stopped_reason = "disabled"
                bus.log("daemon_stopped", why="cross_device disabled", owner=owner)
                break
            now = bus.now()
            do_presence = (now - last_presence) >= presence_every
            try:
                last_result = run_once(
                    bus, relay, deliver=deliver, relay_name=relay_name,
                    allow_devices=cur_allow, publish_presence=do_presence, run_sweep=True,
                    renew=renew_fn,
                )
            except RelayOffline:
                last_result = {"offline": True}
            except Exception as e:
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
            if max_cycles is not None and cycles >= max_cycles:
                break
            stop.wait(wait_s)
    finally:
        for sig, h in prev_handlers.items():
            try:
                signal.signal(sig, h)
            except (ValueError, OSError):
                pass
        bus.lock_release("daemon", owner)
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


def plan(action: str, home: Path | None = None, platform: str | None = None, uid: int | None = None) -> dict:
    """Files to write or delete and commands to run for daemon install, uninstall, or status."""
    home = Path(home or oslayer.user_home())
    kind = timer.platform_kind(platform)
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
        else:
            out["commands"] = [["systemctl", "--user", "status", f"{UNIT}.service", "--no-pager"]]
    else:
        cmd = " ".join(daemon_command())
        out["notes"] += [
            "No automatic install on this platform. Use a logon task in your user session:",
            f'Windows Task Scheduler: schtasks /Create /SC ONLOGON /TN agent-bus-daemon /TR "{cmd}"',
            "To remove: schtasks /Delete /TN agent-bus-daemon /F",
        ]
    return out


def apply(p: dict, runner=None) -> list[dict]:
    return timer.apply(p, runner=runner)

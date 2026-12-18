"""OS service installer for the self-hosted agent-bus hub (`bus hub install|uninstall|status`).

Mirrors `daemon.py` and `timer.py`:
- macOS: launchd user agent (`io.github.agent-bus.hub`, `KeepAlive`)
- Linux: systemd user service (`agent-bus-hub.service`, `Restart=always`)
- Windows / other: printed `schtasks /SC ONLOGON` steps (never auto-applied)
Dry run unless `apply=True`.
"""
import json
import os
import subprocess
import sys
from pathlib import Path

from .. import oslayer, timer
from ..store import BusError
from .server import LOOPBACK_HOSTS

LABEL = "io.github.agent-bus.hub"
UNIT = "agent-bus-hub"


def _systemd_arg(arg: str) -> str:
    if any(ord(c) < 32 for c in arg):
        raise BusError(f"unsupported control character in service argument: {arg!r}")
    if any(ch in arg for ch in (' ', '"', '\\', '%')):
        escaped = arg.replace("\\", "\\\\").replace('"', '\\"').replace("%", "%%")
        return f'"{escaped}"'
    return arg


def hub_command(hub_dir: Path, allow_http: bool = False) -> list[str]:
    cmd = [sys.executable, "-m", "agent_bus.cli", "hub", "serve", "--dir", str(hub_dir)]
    if allow_http:
        cmd.append("--allow-http")
    return cmd


def launchd_plist(hub_dir: Path, allow_http: bool = False) -> str:
    args = "".join(f"\n    <string>{timer._xml(a)}</string>" for a in hub_command(hub_dir, allow_http=allow_http))
    env = "".join(f"\n    <key>{timer._xml(k)}</key><string>{timer._xml(v)}</string>" for k, v in timer._env().items())
    log = hub_dir / "hub.log"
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


def systemd_service(hub_dir: Path, allow_http: bool = False) -> str:
    cmd = " ".join(_systemd_arg(a) for a in hub_command(hub_dir, allow_http=allow_http))
    env = "".join(f'Environment="{k}={v}"\n' for k, v in timer._env().items())
    return f"""[Unit]
Description=agent-bus cross-device HTTPS hub
After=network-online.target

[Service]
Type=simple
Restart=always
RestartSec=5
{env}ExecStart={cmd}

[Install]
WantedBy=default.target
"""


def plan_service(action: str, hub_dir: Path, allow_http: bool = False,
                 home: Path | None = None, platform: str | None = None, uid: int | None = None) -> dict:
    """Files to write or delete and commands to run for `bus hub install|uninstall|status`."""
    hdir = Path(hub_dir).expanduser().resolve()
    if action == "install":
        cfg_file = hdir / "hub.json"
        if not cfg_file.is_file():
            raise BusError(f"hub is not initialized in {hdir}: run `bus hub init --host <private-ip> --port <port> --apply` first")
        try:
            cfg = json.loads(cfg_file.read_text(encoding="utf-8"))
        except (OSError, ValueError) as e:
            raise BusError(f"cannot read {cfg_file}: {e}") from None
        host = (cfg.get("host") or "").strip() if isinstance(cfg, dict) else ""
        if allow_http and host not in LOOPBACK_HOSTS:
            raise BusError(f"--allow-http is only allowed on loopback (hub.json host is {host!r})")

    home = Path(home or oslayer.user_home())
    kind = timer.platform_kind(platform)
    uid = os.getuid() if uid is None and hasattr(os, "getuid") else (uid or 0)
    out = {"platform": kind, "action": action, "hub_dir": str(hdir),
           "write": {}, "delete": [], "commands": [], "notes": []}
    if kind == "launchd":
        f = home / "Library" / "LaunchAgents" / f"{LABEL}.plist"
        if action == "install":
            out["write"][str(f)] = launchd_plist(hdir, allow_http=allow_http)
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
            out["write"] = {str(svc): systemd_service(hdir, allow_http=allow_http)}
            out["commands"] = [["systemctl", "--user", "daemon-reload"],
                               ["systemctl", "--user", "enable", f"{UNIT}.service"],
                               ["systemctl", "--user", "restart", f"{UNIT}.service"]]
            out["notes"].append("on Linux servers, enable linger once so the hub runs after logout: `loginctl enable-linger $USER`")
        elif action == "uninstall":
            out["commands"] = [["systemctl", "--user", "disable", "--now", f"{UNIT}.service"]]
            out["delete"] = [str(svc)]
            out["notes"].append("then: systemctl --user daemon-reload")
        else:
            out["commands"] = [["systemctl", "--user", "status", f"{UNIT}.service", "--no-pager"]]
    else:
        cmd = subprocess.list2cmdline(hub_command(hdir, allow_http=allow_http))
        tr = cmd.replace('"', '\\"')
        out["notes"] += [
            "No automatic install on this platform. Use a logon task in your user session:",
            f'Windows Task Scheduler: schtasks /Create /SC ONLOGON /TN agent-bus-hub /TR "{tr}"',
            "To remove: schtasks /Delete /TN agent-bus-hub /F",
        ]
    return out


def apply_service(p: dict, runner=None) -> list[dict]:
    return timer.apply(p, runner=runner)

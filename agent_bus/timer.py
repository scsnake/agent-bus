"""Option B (DESIGN.md 7.5): an OS timer that runs `bus sweep --quiet` every minute.

Optional. The default is option A, the timer thread in each MCP server. Use B when no agent session
with the bus is open but the bus must still sweep (for example a scripted pipeline).

macOS: a launchd agent. Linux: a systemd user timer. Others: printed steps (cron, Windows Task
Scheduler), never applied. Dry run unless apply=True.
"""
import os
import subprocess
import sys
from pathlib import Path

from . import oslayer
from .store import bus_dir

LABEL = "io.github.agent-bus.sweep"
UNIT = "agent-bus-sweep"
INTERVAL_S = 60
# AGENT_BUS_DIR: the bus. CLAUDE_CONFIG_DIR: the Claude session registry (liveness, delivery).
# CODEX_HOME: the Codex data that `codex queue` writes to.
PASS_ENV = ("AGENT_BUS_DIR", "CLAUDE_CONFIG_DIR", "CODEX_HOME")


def sweep_command() -> list[str]:
    return [sys.executable, "-m", "agent_bus.cli", "sweep", "--quiet"]


def _env() -> dict:
    # Redelivery calls codex and agy, so the timer needs the usual tool folders on PATH.
    # Only the folders of the agent CLIs and the system folders, not the whole shell PATH.
    # oslayer.which(): the same lookup as delivery, so a shell without ~/.local/bin on PATH still finds them.
    found = (oslayer.which(n) for n in ("codex", "agy", "claude"))
    tools = [str(Path(w).parent) for w in found if os.path.isabs(w)]
    path = os.pathsep.join(dict.fromkeys(tools + ["/usr/bin", "/bin", "/usr/sbin", "/sbin"]))
    env = {"PATH": path}
    # Folders that the bus and the agent CLIs read: the timer must see the same ones as the sessions.
    for k in PASS_ENV:
        if os.environ.get(k):
            env[k] = os.environ[k]
    return env


def _xml(s: str) -> str:
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def launchd_plist(home: Path) -> str:
    args = "".join(f"\n    <string>{_xml(a)}</string>" for a in sweep_command())
    env = "".join(f"\n    <key>{_xml(k)}</key><string>{_xml(v)}</string>" for k, v in _env().items())
    log = bus_dir() / "timer.log"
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
  <key>StartInterval</key><integer>{INTERVAL_S}</integer>
  <key>RunAtLoad</key><true/>
  <key>StandardOutPath</key><string>/dev/null</string>
  <key>StandardErrorPath</key><string>{_xml(str(log))}</string>
</dict>
</plist>
"""


def systemd_units() -> tuple[str, str]:
    cmd = " ".join(f'"{a}"' if " " in a else a for a in sweep_command())
    env = "".join(f'Environment="{k}={v}"\n' for k, v in _env().items())
    service = f"""[Unit]
Description=agent-bus sweep (end and delete records past their end time)

[Service]
Type=oneshot
{env}ExecStart={cmd}
"""
    timer = f"""[Unit]
Description=Run the agent-bus sweep every minute

[Timer]
OnBootSec=1min
OnUnitActiveSec={INTERVAL_S}s

[Install]
WantedBy=timers.target
"""
    return service, timer


def platform_kind(platform: str | None = None) -> str:
    p = platform or sys.platform
    if p == "darwin":
        return "launchd"
    if p.startswith("linux"):
        return "systemd"
    return "manual"


def plan(action: str, home: Path | None = None, platform: str | None = None, uid: int | None = None) -> dict:
    """Files to write or delete and commands to run, for install, uninstall or status."""
    home = Path(home or oslayer.user_home())
    kind = platform_kind(platform)
    uid = os.getuid() if uid is None and hasattr(os, "getuid") else (uid or 0)
    out = {"platform": kind, "action": action, "write": {}, "delete": [], "commands": [], "notes": []}
    if kind == "launchd":
        f = home / "Library" / "LaunchAgents" / f"{LABEL}.plist"
        if action == "install":
            out["write"][str(f)] = launchd_plist(home)
            out["commands"] = [["launchctl", "bootout", f"gui/{uid}/{LABEL}"],  # an old copy, if loaded
                               ["launchctl", "bootstrap", f"gui/{uid}", str(f)]]
        elif action == "uninstall":
            out["commands"] = [["launchctl", "bootout", f"gui/{uid}/{LABEL}"]]
            out["delete"] = [str(f)]
        else:
            out["commands"] = [["launchctl", "print", f"gui/{uid}/{LABEL}"]]
            out["notes"].append(f"plist {'exists' if f.exists() else 'missing'}: {f}")
    elif kind == "systemd":
        d = home / ".config" / "systemd" / "user"
        svc, tmr = d / f"{UNIT}.service", d / f"{UNIT}.timer"
        if action == "install":
            service, timer = systemd_units()
            out["write"] = {str(svc): service, str(tmr): timer}
            out["commands"] = [["systemctl", "--user", "daemon-reload"],
                               ["systemctl", "--user", "enable", "--now", f"{UNIT}.timer"]]
        elif action == "uninstall":
            out["commands"] = [["systemctl", "--user", "disable", "--now", f"{UNIT}.timer"]]
            out["delete"] = [str(svc), str(tmr)]
            out["notes"].append("then: systemctl --user daemon-reload")
        else:
            out["commands"] = [["systemctl", "--user", "status", f"{UNIT}.timer", "--no-pager"]]
    else:
        cmd = " ".join(sweep_command())
        out["notes"] += [
            "No automatic install on this platform. Do one of these by hand:",
            f"cron (every minute): * * * * * {cmd}",
            f'Windows Task Scheduler: schtasks /Create /SC MINUTE /MO 1 /TN agent-bus-sweep /TR "{cmd}"',
            "To remove: delete the cron line, or schtasks /Delete /TN agent-bus-sweep /F",
        ]
    return out


def file_encoding(text: str) -> str:
    """The encoding that the file declares: `schtasks /Create /XML` refuses a UTF-8 file ("unable to switch encoding")."""
    return "utf-16" if text.startswith('<?xml version="1.0" encoding="UTF-16"?>') else "utf-8"


def _default_runner(cmd: list[str]) -> tuple[int, str]:
    try:
        r = subprocess.run(cmd, capture_output=True, encoding="utf-8", errors="replace", timeout=15)
        return r.returncode, (r.stdout + r.stderr).strip()
    except subprocess.TimeoutExpired:
        return 124, f"timed out after 15 s: {' '.join(cmd)}"


def apply(p: dict, runner=None) -> list[dict]:
    """Do a plan. runner(cmd) -> (returncode, output) can be replaced in tests."""
    run = runner or _default_runner
    results = []
    for path, text in p["write"].items():
        f = Path(path)
        f.parent.mkdir(parents=True, exist_ok=True)
        tmp = f.with_name(f".{f.name}.tmp{os.getpid()}")
        tmp.write_text(text, encoding=file_encoding(text))
        oslayer.replace(tmp, f)
        results.append({"wrote": path})
    for cmd in p["commands"]:
        code, output = run(cmd)
        # bootout of a job that is not loaded fails: that is fine before an install or after an uninstall
        results.append({"ran": cmd, "code": code, "output": output[:300]})
    for path in p["delete"]:
        Path(path).unlink(missing_ok=True)
        results.append({"deleted": path})
    return results

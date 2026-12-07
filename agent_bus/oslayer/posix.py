"""macOS and Linux (DESIGN.md 3.4, 7.9)."""
import os
import socket
import subprocess
from pathlib import Path


def pid_alive(pid) -> bool:
    """True while the process runs. A process of another user (EPERM) counts as not alive: the bus
    checks only this user's sessions, so such a process holds a reused PID."""
    try:
        os.kill(int(pid), 0)
        return True
    except (OSError, ValueError, TypeError, OverflowError):
        return False


def proc_start(pid) -> str | None:
    """Linux: field 22 of /proc/<pid>/stat (clock ticks after boot). macOS: None (no check yet)."""
    try:
        stat = Path(f"/proc/{int(pid)}/stat").read_text(encoding="utf-8", errors="replace")
        return stat[stat.rindex(")") + 2:].split()[19]  # comm can hold spaces and ')': split after the last ')'
    except (OSError, ValueError, TypeError, IndexError):
        return None


def parent_chain(start_pid: int | None = None, limit: int = 20) -> list[tuple[int, str]]:
    pid, out = start_pid or os.getppid(), []
    while pid and pid > 1 and len(out) < limit:
        r = subprocess.run(["ps", "-o", "ppid=,comm=", "-p", str(pid)], capture_output=True,
                           encoding="utf-8", errors="replace")
        line = r.stdout.strip()
        if not line:
            break
        ppid, comm = line.split(None, 1)
        out.append((pid, os.path.basename(comm)))
        pid = int(ppid)
    return out


def post_local(endpoint: str, data: bytes, timeout: float) -> None:
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
        s.settimeout(timeout)
        s.connect(endpoint)
        s.sendall(data)


def private_dir(path, new: bool = False) -> None:
    os.chmod(path, 0o700)  # each time: a default ACL on a parent folder replaces the umask


def write_private(path, text: str) -> None:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.fchmod(fd, 0o600)  # before the text goes in: a default ACL on a parent folder replaces the mode
        os.write(fd, text.encode("utf-8"))
    finally:
        os.close(fd)


def replace(src, dst) -> None:
    os.replace(src, dst)


def command(name: str, which) -> list[str]:
    return [which(name)]


def extra_path() -> list[str]:
    return ["/opt/homebrew/bin", "/usr/local/bin", str(Path.home() / ".local" / "bin")]

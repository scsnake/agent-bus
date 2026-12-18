"""macOS and Linux (DESIGN.md 3.4, 7.9)."""
import os
import socket
import subprocess
import sys
import time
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
    """The process start time as Claude Code writes it in procStart, or None when it cannot be read.

    Linux: field 22 of /proc/<pid>/stat (clock ticks after boot).
    macOS: kinfo_proc.kp_proc.p_starttime from sysctl, as a UTC asctime string (second resolution).
    """
    if sys.platform == "darwin":
        return darwin_start(pid)
    try:
        stat = Path(f"/proc/{int(pid)}/stat").read_text(encoding="utf-8", errors="replace")
        return stat[stat.rindex(")") + 2:].split()[19]  # comm can hold spaces and ')': split after the last ')'
    except (OSError, ValueError, TypeError, IndexError):
        return None


def darwin_start(pid) -> str | None:
    """macOS: sysctl(CTL_KERN, KERN_PROC, KERN_PROC_PID, pid) gives a kinfo_proc. Its first field,
    kp_proc.p_un.__p_starttime, is a struct timeval: tv_sec is the first 8 bytes. None for a dead PID."""
    import ctypes
    import ctypes.util
    try:
        libc = ctypes.CDLL(ctypes.util.find_library("c"), use_errno=True)
        mib = (ctypes.c_int * 4)(1, 14, 1, int(pid))  # CTL_KERN, KERN_PROC, KERN_PROC_PID
        buf = ctypes.create_string_buffer(1024)  # kinfo_proc is 648 bytes
        size = ctypes.c_size_t(len(buf))
        if libc.sysctl(mib, 4, buf, ctypes.byref(size), None, 0) != 0 or size.value < 16:
            return None
        sec = ctypes.c_long.from_buffer_copy(buf.raw[:8]).value
        return time.asctime(time.gmtime(sec)) if sec > 0 else None
    except (OSError, ValueError, TypeError, AttributeError, OverflowError):
        return None


def etime_seconds(text: str) -> int:
    """ps etime, [[dd-]hh:]mm:ss, in seconds."""
    days, _, rest = text.rpartition("-")
    f = [int(x) for x in rest.split(":")]
    while len(f) < 3:
        f.insert(0, 0)
    return (int(days) if days else 0) * 86400 + f[0] * 3600 + f[1] * 60 + f[2]


def process_list() -> list[tuple[int, int, int, str]] | None:
    """(pid, ppid, age in seconds, command line) of each process of the system, or None when ps fails."""
    try:
        r = subprocess.run(["ps", "-A", "-o", "pid=,ppid=,etime=,args="], capture_output=True, encoding="utf-8",
                           errors="replace", timeout=10)
    except (OSError, subprocess.SubprocessError):
        return None
    if r.returncode != 0:
        return None
    out = []
    for line in r.stdout.splitlines():
        parts = line.split(None, 3)
        try:
            out.append((int(parts[0]), int(parts[1]), etime_seconds(parts[2]), parts[3] if len(parts) > 3 else ""))
        except (ValueError, IndexError):
            continue
    return out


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


def private_dir(path, top: bool = False) -> None:
    os.chmod(path, 0o700)  # each time: a default ACL on a parent folder replaces the umask


def private_state(path, top: bool = False) -> tuple[bool | None, str]:
    """bus doctor: no group or other bits on the mode."""
    mode = os.stat(path).st_mode & 0o777
    if mode & 0o077:
        return False, f"mode {mode:o}: group or others have access (want 700, 600 for a file)"
    return True, f"only this user (mode {mode:o})"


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


def boot_id() -> str | None:
    """Stable identifier for the current OS boot (DESIGN.md 13.2), or None when unreadable.

    macOS: sysctl(CTL_KERN, KERN_BOOTTIME) tv_sec.
    Linux: /proc/sys/kernel/random/boot_id.
    """
    if sys.platform == "darwin":
        import ctypes
        import ctypes.util
        try:
            libc = ctypes.CDLL(ctypes.util.find_library("c"), use_errno=True)
            mib = (ctypes.c_int * 2)(1, 21)  # CTL_KERN, KERN_BOOTTIME
            buf = ctypes.create_string_buffer(16)
            size = ctypes.c_size_t(len(buf))
            if libc.sysctl(mib, 2, buf, ctypes.byref(size), None, 0) != 0 or size.value < 8:
                return None
            sec = ctypes.c_long.from_buffer_copy(buf.raw[:8]).value
            return f"darwin:{sec}" if sec > 0 else None
        except (OSError, ValueError, TypeError, AttributeError, OverflowError):
            return None
    try:
        val = Path("/proc/sys/kernel/random/boot_id").read_text(encoding="utf-8", errors="replace").strip()
        return f"linux:{val}" if val else None
    except OSError:
        return None


def open_files(pid) -> list[str]:
    """Paths of files a process holds open: /proc/<pid>/fd on Linux, lsof on macOS (DESIGN.md 13.3)."""
    try:
        pid = int(pid)
    except (ValueError, TypeError):
        return []
    fd_dir = Path(f"/proc/{pid}/fd")
    if fd_dir.is_dir():
        paths = []
        try:
            for fd in fd_dir.iterdir():
                try:
                    paths.append(os.readlink(fd))
                except OSError:
                    continue
        except OSError:
            pass
        return paths
    try:
        r = subprocess.run(["lsof", "-p", str(pid), "-Fn"], capture_output=True, encoding="utf-8",
                           errors="replace", timeout=5)
    except (OSError, subprocess.SubprocessError):
        return []
    return [line[1:] for line in r.stdout.splitlines() if line.startswith("n")]

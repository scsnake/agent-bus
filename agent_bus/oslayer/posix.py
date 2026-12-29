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


def _ps_bin() -> str:
    return "/bin/ps" if Path("/bin/ps").is_file() else "ps"


def process_list() -> list[tuple[int, int, int, str]] | None:
    """(pid, ppid, age in seconds, command line) of each process of the system, or None when ps fails."""
    try:
        r = subprocess.run([_ps_bin(), "-A", "-o", "pid=,ppid=,etime=,args="], capture_output=True, encoding="utf-8",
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
    pid, out, ps = start_pid or os.getppid(), [], _ps_bin()
    while pid and pid > 1 and len(out) < limit:
        try:
            r = subprocess.run([ps, "-o", "ppid=,comm=", "-p", str(pid)], capture_output=True,
                               encoding="utf-8", errors="replace", timeout=2)
        except (OSError, subprocess.SubprocessError):
            break
        line = r.stdout.strip()
        if not line:
            break
        try:
            ppid, comm = line.split(None, 1)
            next_pid = int(ppid)
        except ValueError:
            break
        out.append((pid, os.path.basename(comm)))
        pid = next_pid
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


def _darwin_libproc():
    import ctypes
    try:
        lib = ctypes.CDLL("/usr/lib/libSystem.B.dylib")
    except OSError:
        return None, None
    lib.proc_pidinfo.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_uint64, ctypes.c_void_p, ctypes.c_int]
    lib.proc_pidinfo.restype = ctypes.c_int
    lib.proc_pidfdinfo.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_void_p, ctypes.c_int]
    lib.proc_pidfdinfo.restype = ctypes.c_int
    return ctypes, lib


def _darwin_list_fds(lib, ctypes_mod, pid: int) -> list[tuple[int, int]]:
    PROC_PIDLISTFDS = 1

    class _ProcFDInfo(ctypes_mod.Structure):
        _fields_ = [("proc_fd", ctypes_mod.c_int32), ("proc_fdtype", ctypes_mod.c_uint32)]

    nbytes = lib.proc_pidinfo(pid, PROC_PIDLISTFDS, 0, None, 0)
    if nbytes <= 0:
        return []
    fd_size = ctypes_mod.sizeof(_ProcFDInfo)
    cap = (nbytes // fd_size) + 32
    fds = (_ProcFDInfo * cap)()
    got = lib.proc_pidinfo(pid, PROC_PIDLISTFDS, 0, fds, cap * fd_size)
    if got <= 0:
        return []
    return [(int(fds[i].proc_fd), int(fds[i].proc_fdtype)) for i in range(got // fd_size)]


def darwin_iter_vnode_fds(pid: int) -> list[tuple[int, str]]:
    """Return [(fi_openflags, vip_path), ...] for all vnode fds of `pid` via XNU libproc (no subprocesses)."""
    if sys.platform != "darwin":
        return []
    try:
        pid_i = int(pid)
    except (TypeError, ValueError):
        return []
    if pid_i <= 1:
        return []
    ctypes_mod, lib = _darwin_libproc()
    if lib is None:
        return []
    PROC_PIDFDVNODEPATHINFO = 2
    PROX_FDTYPE_VNODE = 1
    VNODE_FDINFO_SIZE = 1200
    VIP_PATH_OFFSET = 176
    buf = (ctypes_mod.c_char * VNODE_FDINFO_SIZE)()
    out: list[tuple[int, str]] = []
    for fd_num, fd_type in _darwin_list_fds(lib, ctypes_mod, pid_i):
        if fd_type != PROX_FDTYPE_VNODE:
            continue
        r = lib.proc_pidfdinfo(pid_i, fd_num, PROC_PIDFDVNODEPATHINFO, buf, VNODE_FDINFO_SIZE)
        if r < VIP_PATH_OFFSET + 1:
            continue
        raw = bytes(buf[:r])
        openflags = int.from_bytes(raw[:4], sys.byteorder)
        path_bytes = raw[VIP_PATH_OFFSET:].split(b"\x00", 1)[0]
        if not path_bytes:
            continue
        try:
            out.append((openflags, os.fsdecode(path_bytes)))
        except OSError:
            continue
    return out


def darwin_open_vnode_paths(pid: int) -> list[str]:
    """Fast subprocess-free open vnode file paths for `pid` on macOS."""
    return [p for _, p in darwin_iter_vnode_fds(pid)]


def darwin_stdin_from(host_pid: int, self_pid: int | None = None) -> bool:
    """True when `self_pid`'s fd 0 is a pipe or Unix socketpair whose write end is held by `host_pid`."""
    if sys.platform != "darwin":
        return False
    try:
        me = os.getpid() if self_pid is None else int(self_pid)
        hpid = int(host_pid)
    except (TypeError, ValueError):
        return False
    if me <= 1 or hpid <= 1:
        return False
    ctypes_mod, lib = _darwin_libproc()
    if lib is None:
        return False
    FWRITE = 0x2
    # 1) Anonymous pipe (PROC_PIDFDPIPEINFO = 6, PROX_FDTYPE_PIPE = 6):
    #    proc_fileinfo (24B) + vinfo_stat (136B) -> pipe_handle @ 160 (u64), pipe_peerhandle @ 168 (u64).
    PROC_PIDFDPIPEINFO = 6
    PROX_FDTYPE_PIPE = 6
    pbuf = (ctypes_mod.c_char * 256)()
    nr = lib.proc_pidfdinfo(me, 0, PROC_PIDFDPIPEINFO, pbuf, len(pbuf))
    if nr >= 176:
        raw0 = bytes(pbuf[:nr])
        my_handle = int.from_bytes(raw0[160:168], sys.byteorder)
        my_peer = int.from_bytes(raw0[168:176], sys.byteorder)
        if my_handle and my_peer:
            for fd_num, fd_type in _darwin_list_fds(lib, ctypes_mod, hpid):
                if fd_type != PROX_FDTYPE_PIPE:
                    continue
                nh = lib.proc_pidfdinfo(hpid, fd_num, PROC_PIDFDPIPEINFO, pbuf, len(pbuf))
                if nh < 176:
                    continue
                rawh = bytes(pbuf[:nh])
                flags = int.from_bytes(rawh[:4], sys.byteorder)
                if not (flags & FWRITE):
                    continue
                h_handle = int.from_bytes(rawh[160:168], sys.byteorder)
                h_peer = int.from_bytes(rawh[168:176], sys.byteorder)
                if h_handle == my_peer and h_peer == my_handle:
                    return True
        return False
    # 2) AF_UNIX socketpair (PROC_PIDFDSOCKETINFO = 3, PROX_FDTYPE_SOCKET = 2):
    #    soi_so @ 160 (u64), soi_family @ 184 (i32, AF_UNIX=1), unsi_conn_so @ 264 (u64).
    PROC_PIDFDSOCKETINFO = 3
    PROX_FDTYPE_SOCKET = 2
    sbuf = (ctypes_mod.c_char * 1024)()
    ns = lib.proc_pidfdinfo(me, 0, PROC_PIDFDSOCKETINFO, sbuf, len(sbuf))
    if ns >= 280:
        raws = bytes(sbuf[:ns])
        fam = int.from_bytes(raws[184:188], sys.byteorder, signed=True)
        my_so = int.from_bytes(raws[160:168], sys.byteorder)
        my_conn = int.from_bytes(raws[264:272], sys.byteorder)
        if fam == 1 and my_so and my_conn and my_so != my_conn:
            for fd_num, fd_type in _darwin_list_fds(lib, ctypes_mod, hpid):
                if fd_type != PROX_FDTYPE_SOCKET:
                    continue
                nh = lib.proc_pidfdinfo(hpid, fd_num, PROC_PIDFDSOCKETINFO, sbuf, len(sbuf))
                if nh < 280:
                    continue
                rawh = bytes(sbuf[:nh])
                flags = int.from_bytes(rawh[:4], sys.byteorder)
                if not (flags & FWRITE):
                    continue
                if (int.from_bytes(rawh[160:168], sys.byteorder) == my_conn
                        and int.from_bytes(rawh[264:272], sys.byteorder) == my_so):
                    return True
    return False


def darwin_proc_args_env(pid: int) -> tuple[list[str], dict[str, str]]:
    """Read kernel argv and initial envp for `pid` on macOS via sysctl KERN_PROCARGS2 (no subprocesses)."""
    if sys.platform != "darwin":
        return [], {}
    import ctypes
    import ctypes.util
    try:
        pid_i = int(pid)
        if pid_i <= 1:
            return [], {}
        libc = ctypes.CDLL(ctypes.util.find_library("c"), use_errno=True)
        mib = (ctypes.c_int * 3)(1, 49, pid_i)  # CTL_KERN=1, KERN_PROCARGS2=49
        size = ctypes.c_size_t(0)
        if libc.sysctl(mib, 3, None, ctypes.byref(size), None, 0) != 0 or size.value < 4:
            return [], {}
        buf = ctypes.create_string_buffer(size.value)
        if libc.sysctl(mib, 3, buf, ctypes.byref(size), None, 0) != 0 or size.value < 4:
            return [], {}
        raw = buf.raw[:size.value]
        argc = int.from_bytes(raw[:4], sys.byteorder)
        i, n = 4, len(raw)
        while i < n and raw[i] != 0:
            i += 1
        while i < n and raw[i] == 0:
            i += 1
        argv: list[str] = []
        for _ in range(max(0, argc)):
            if i >= n:
                break
            end = raw.find(0, i)
            if end < 0:
                end = n
            argv.append(raw[i:end].decode("utf-8", "surrogateescape"))
            i = end + 1
        env: dict[str, str] = {}
        while i < n:
            if raw[i] == 0:
                break
            end = raw.find(0, i)
            if end < 0:
                end = n
            item = raw[i:end].decode("utf-8", "surrogateescape")
            if "=" in item:
                k, v = item.split("=", 1)
                env[k] = v
            i = end + 1
        return argv, env
    except (OSError, ValueError, TypeError, AttributeError, OverflowError):
        return [], {}


def open_files(pid) -> list[str]:
    """Paths of files a process holds open: /proc/<pid>/fd on Linux, libproc on macOS (DESIGN.md 13.3)."""
    try:
        pid = int(pid)
    except (ValueError, TypeError):
        return []
    if pid <= 1:
        return []
    if sys.platform == "darwin":
        return darwin_open_vnode_paths(pid)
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
        r = subprocess.run(["lsof", "-b", "-nP", "-p", str(pid), "-Fn"], capture_output=True, encoding="utf-8",
                           errors="replace", timeout=5)
    except (OSError, subprocess.SubprocessError):
        return []
    return [line[1:] for line in r.stdout.splitlines() if line.startswith("n")]

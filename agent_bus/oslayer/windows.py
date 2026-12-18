"""Windows 10 and 11 (DESIGN.md 10): kernel32 through ctypes, and whoami/icacls from System32.

Never os.kill here: on Windows, os.kill(pid, 0) sends CTRL_C_EVENT to the target's console process group.
This module imports on every system. Only the calls need Windows: the tests give it a fake kernel32.
"""
import ctypes
import os
import re
import subprocess
import time
from pathlib import Path

DWORD = ctypes.c_uint32
HANDLE = ctypes.c_void_p
BOOL = ctypes.c_int
LONG = ctypes.c_int32
ULONG_PTR = ctypes.c_size_t
FILETIME = ctypes.c_uint64  # two DWORDs, low part first: the same bytes as one little-endian uint64

PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
SYNCHRONIZE = 0x00100000
STILL_ACTIVE = 259
WAIT_TIMEOUT = 0x102
TH32CS_SNAPPROCESS = 0x2
INVALID_HANDLE_VALUE = HANDLE(-1).value
GENERIC_READ = 0x80000000
GENERIC_WRITE = 0x40000000
OPEN_EXISTING = 3
ERROR_ACCESS_DENIED = 5
ERROR_PIPE_BUSY = 231
MAX_PATH = 260
REPLACE_TRIES, REPLACE_WAIT = 40, 0.025  # up to 1 s while a reader has the target open


class PROCESSENTRY32W(ctypes.Structure):
    _fields_ = [("dwSize", DWORD), ("cntUsage", DWORD), ("th32ProcessID", DWORD), ("th32DefaultHeapID", ULONG_PTR),
                ("th32ModuleID", DWORD), ("cntThreads", DWORD), ("th32ParentProcessID", DWORD),
                ("pcPriClassBase", LONG), ("dwFlags", DWORD), ("szExeFile", ctypes.c_wchar * MAX_PATH)]


_SIGNATURES = {
    "OpenProcess": (HANDLE, [DWORD, BOOL, DWORD]),
    "CloseHandle": (BOOL, [HANDLE]),
    "WaitForSingleObject": (DWORD, [HANDLE, DWORD]),
    "GetExitCodeProcess": (BOOL, [HANDLE, ctypes.POINTER(DWORD)]),
    "GetProcessTimes": (BOOL, [HANDLE] + [ctypes.POINTER(FILETIME)] * 4),
    "CreateToolhelp32Snapshot": (HANDLE, [DWORD, DWORD]),
    "Process32FirstW": (BOOL, [HANDLE, ctypes.POINTER(PROCESSENTRY32W)]),
    "Process32NextW": (BOOL, [HANDLE, ctypes.POINTER(PROCESSENTRY32W)]),
    "CreateFileW": (HANDLE, [ctypes.c_wchar_p, DWORD, DWORD, ctypes.c_void_p, DWORD, DWORD, HANDLE]),
    "WaitNamedPipeW": (BOOL, [ctypes.c_wchar_p, DWORD]),
    "WriteFile": (BOOL, [HANDLE, ctypes.c_char_p, DWORD, ctypes.POINTER(DWORD), ctypes.c_void_p]),
}
_K32 = None


def kernel32():
    global _K32
    if _K32 is None:
        k = ctypes.WinDLL("kernel32", use_last_error=True)
        for name, (res, args) in _SIGNATURES.items():
            fn = getattr(k, name)
            fn.restype, fn.argtypes = res, args
        _K32 = k
    return _K32


def last_error() -> int:
    return ctypes.get_last_error()


def _message(err: int) -> str:
    fmt = getattr(ctypes, "FormatError", None)
    return f"{fmt(err).strip()} (Windows error {err})" if fmt else f"Windows error {err}"


def _pid(pid) -> int | None:
    try:
        pid = int(pid)
    except (ValueError, TypeError):
        return None
    return pid if 0 < pid <= 0xFFFFFFFF else None


def pid_alive(pid) -> bool:
    """True while the process runs. Windows lets any user query most processes, so a reused PID can
    look alive: the callers also compare the start time (Claude procStart, agy START)."""
    pid = _pid(pid)
    if pid is None:
        return False
    k = kernel32()
    h = k.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE, False, pid)
    if h:
        try:
            return k.WaitForSingleObject(h, 0) == WAIT_TIMEOUT  # signaled = ended (a handle can outlive it)
        finally:
            k.CloseHandle(h)
    if last_error() != ERROR_ACCESS_DENIED:
        return False  # no such process
    # An elevated process may refuse SYNCHRONIZE: ask for its exit code instead. A protected
    # process refuses both: it is not one of our sessions.
    h = k.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
    if not h:
        return False
    try:
        code = DWORD()
        return bool(k.GetExitCodeProcess(h, ctypes.byref(code))) and code.value == STILL_ACTIVE
    finally:
        k.CloseHandle(h)


def proc_start(pid) -> str | None:
    """The creation time as a FILETIME integer (100 ns since 1601, UTC): the value of Claude Code's procStart."""
    pid = _pid(pid)
    if pid is None:
        return None
    k = kernel32()
    h = k.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
    if not h:
        return None
    try:
        t = [FILETIME() for _ in range(4)]
        if not k.GetProcessTimes(h, *(ctypes.byref(x) for x in t)):
            return None
        return str(t[0].value)
    finally:
        k.CloseHandle(h)


def processes() -> dict[int, tuple[int, str]]:
    """{pid: (parent pid, exe file name)} of all processes, from one snapshot."""
    k = kernel32()
    h = k.CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0)
    if not h or h == INVALID_HANDLE_VALUE:
        return {}
    out = {}
    try:
        e = PROCESSENTRY32W()
        e.dwSize = ctypes.sizeof(PROCESSENTRY32W)
        ok = k.Process32FirstW(h, ctypes.byref(e))
        while ok:
            out[int(e.th32ProcessID)] = (int(e.th32ParentProcessID), e.szExeFile)
            ok = k.Process32NextW(h, ctypes.byref(e))
    finally:
        k.CloseHandle(h)
    return out


def short_name(exe: str) -> str:
    """'C:\\...\\Agy.EXE' -> 'agy': names match the POSIX ones (Windows names are case-insensitive)."""
    n = exe.replace("\\", "/").rsplit("/", 1)[-1].lower()
    return n[:-4] if n.endswith(".exe") else n


def _int(v) -> int | None:
    try:
        return int(v)
    except (ValueError, TypeError):
        return None


def process_list() -> list[tuple[int, int, int, str]] | None:
    """Not built on Windows yet (it needs the command lines of other processes): None means "cannot check"."""
    return None


def parent_chain(start_pid: int | None = None, limit: int = 20) -> list[tuple[int, str]]:
    """Windows reuses PIDs, and a parent PID can name a newer process. A parent that started after its
    child is such a process: the chain stops there."""
    procs = processes()
    pid = start_pid or os.getppid()
    prev = None if start_pid else _int(proc_start(os.getpid()))
    out = []
    while pid and pid > 4 and pid in procs and len(out) < limit:  # 0 = idle, 4 = System
        start = _int(proc_start(pid))
        if prev is not None and start is not None and start > prev:
            break
        ppid, exe = procs[pid]
        out.append((pid, short_name(exe)))
        if start is not None:  # an unreadable process keeps the bound of its child (an ancestor is older)
            prev = start
        pid = ppid
    return out


def post_local(endpoint: str, data: bytes, timeout: float) -> None:
    """Write to a named pipe (\\\\.\\pipe\\...). A busy pipe is tried again until the time limit.

    The time limit covers the open only: the write is synchronous. A message fits in the pipe buffer of a
    live Claude Code session, so the write returns at once; a hung reader can still block it (DESIGN.md 10.3)."""
    k = kernel32()
    deadline = time.monotonic() + timeout
    while True:
        h = k.CreateFileW(endpoint, GENERIC_READ | GENERIC_WRITE, 0, None, OPEN_EXISTING, 0, None)
        if h and h != INVALID_HANDLE_VALUE:
            break
        err, left = last_error(), deadline - time.monotonic()
        if err != ERROR_PIPE_BUSY or left <= 0:
            raise OSError(err, f"cannot open pipe {endpoint}: {_message(err)}")
        k.WaitNamedPipeW(endpoint, max(1, int(left * 1000)))
    try:
        rest = bytes(data)
        while rest:
            n = DWORD()
            if not k.WriteFile(h, rest, len(rest), ctypes.byref(n), None):
                err = last_error()
                raise OSError(err, f"cannot write to pipe {endpoint}: {_message(err)}")
            if not n.value:  # never loop on a write that moves nothing
                raise OSError(f"cannot write to pipe {endpoint}: 0 bytes written")
            rest = rest[n.value:]
    finally:
        k.CloseHandle(h)


def system32() -> Path:
    return Path(os.environ.get("SystemRoot") or r"C:\Windows") / "System32"  # never a program from PATH


def user_sid() -> str:
    r = subprocess.run([str(system32() / "whoami.exe"), "/user", "/fo", "csv", "/nh"], capture_output=True,
                       encoding="utf-8", errors="replace", timeout=20)
    m = re.search(r'"(S-1-[0-9-]+)"', r.stdout or "")
    if not m:
        raise OSError(f"cannot read this user's SID with whoami: {(r.stderr or r.stdout).strip()[:200]}")
    return m.group(1)


ACL_MARK = ".acl-set"


def private_dir(path, top: bool = False) -> None:
    """The top bus folder gets an ACL of this user and SYSTEM only, with no inherited entries. Files and
    folders in it inherit that ACL. File modes do nothing on Windows, so this is the only guard of the tokens.

    A mark file records a done ACL, so a folder from before this code, or one whose icacls call failed, gets
    the ACL at the next start. Two first starts can both run icacls: that is harmless. icacls also moves the
    new ACL to files and folders made in the meantime (they inherit)."""
    mark = Path(path) / ACL_MARK
    if not top or mark.exists():
        return
    sid = user_sid()
    r = subprocess.run([str(system32() / "icacls.exe"), str(path), "/inheritance:r",
                        "/grant:r", f"*{sid}:(OI)(CI)F", "*S-1-5-18:(OI)(CI)F"],
                       capture_output=True, encoding="utf-8", errors="replace", timeout=30)
    if r.returncode:
        raise OSError(f"icacls could not make {path} private: {(r.stderr or r.stdout).strip()[:300]}")
    mark.write_text("icacls /inheritance:r, this user and SYSTEM only\n", encoding="utf-8")


def private_state(path, top: bool = False) -> tuple[bool | None, str]:
    """bus doctor: only the mark of a done private_dir on the top folder is checked, not the ACL itself.
    What is in the folder inherits its ACL and is not checked."""
    if not top:
        return None, "not checked: inherits the ACL of the bus folder"
    if not (Path(path) / ACL_MARK).exists():
        return False, f"no {ACL_MARK} mark: the private ACL was not set (the next bus start sets it)"
    return True, f"{ACL_MARK} mark found: the private ACL was set (the ACL itself is not read)"


def write_private(path, text: str) -> None:
    """The file inherits the private ACL of its folder (private_dir)."""
    with open(path, "w", encoding="utf-8", newline="") as f:
        f.write(text)


def replace(src, dst) -> None:
    for i in range(REPLACE_TRIES):
        try:
            os.replace(src, dst)
            return
        except PermissionError:  # another process has src or dst open for a moment
            if i == REPLACE_TRIES - 1:
                raise
            time.sleep(REPLACE_WAIT)


NPM_JS = re.compile(r'"%dp0%\\([^"%]+?\.[cm]?js)"', re.I)


def npm_entry(shim: str) -> str | None:
    """The JS file that an npm .cmd shim starts with node, or None."""
    cmd = Path(shim).with_suffix(".cmd")
    try:
        m = NPM_JS.search(cmd.read_text(encoding="utf-8", errors="replace"))
    except OSError:
        return None
    js = cmd.parent.joinpath(*m.group(1).split("\\")) if m else None  # parts: the tests run this on POSIX too
    return str(js) if js and js.is_file() else None


def command(name: str, which) -> list[str]:
    """Never a .cmd, .bat or .ps1 file: cmd.exe or PowerShell would parse the arguments again, and no
    quoting is safe for that. An npm shim is replaced by node and the package's JS file."""
    path = which(name)
    if not path.lower().endswith((".cmd", ".bat", ".ps1")):
        return [path]
    js = npm_entry(path)
    if js is None:
        raise OSError(f"{name} resolves to the script {path}; agent-bus starts only programs "
                      f"(a shell would parse the arguments again): put the {name} program first on PATH")
    node = Path(path).with_name("node.exe")
    node = str(node) if node.is_file() else which("node")
    if node.lower().endswith((".cmd", ".bat", ".ps1")):  # a version-manager shim is a script too
        raise OSError(f"node resolves to the script {node}; agent-bus starts only programs: put node.exe first on PATH")
    return [node, js]


def extra_path() -> list[str]:
    out = [str(Path.home() / ".local" / "bin")]
    for var, sub in (("LOCALAPPDATA", ("agy", "bin")), ("APPDATA", ("npm",))):
        if os.environ.get(var):
            out.append(str(Path(os.environ[var], *sub)))
    return out


def boot_id() -> str | None:
    """Coarse boot timestamp on Windows via GetTickCount64 (60 s bucket), or None when unavailable."""
    try:
        fn = getattr(kernel32(), "GetTickCount64", None)
        if fn is None:
            return None
        fn.restype = ctypes.c_uint64
        fn.argtypes = []
        up_s = fn() / 1000.0
        bucket = int(round((time.time() - up_s) / 60.0))
        return f"windows:{bucket}" if bucket > 0 else None
    except (OSError, AttributeError, ValueError, TypeError):
        return None


def open_files(pid) -> list[str]:
    """Windows has no cheap /proc/<pid>/fd or lsof equivalent without external tools."""
    return []

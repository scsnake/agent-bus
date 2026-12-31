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
LARGE_INTEGER = ctypes.c_int64
EPOCH_AS_FILETIME = 116_444_736_000_000_000  # 100-ns ticks between 1601-01-01 and 1970-01-01
SYSTEM_TIMEOFDAY_INFORMATION = 3
PROCESS_BASIC_INFORMATION_CLASS = 0

PROCESS_VM_READ = 0x0010
PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
SYNCHRONIZE = 0x00100000
STILL_ACTIVE = 259
WAIT_OBJECT_0 = 0
WAIT_TIMEOUT = 0x102
TH32CS_SNAPPROCESS = 0x2
INVALID_HANDLE_VALUE = HANDLE(-1).value
GENERIC_READ = 0x80000000
GENERIC_WRITE = 0x40000000
OPEN_EXISTING = 3
FILE_FLAG_OVERLAPPED = 0x40000000
ERROR_ACCESS_DENIED = 5
ERROR_PIPE_BUSY = 231
ERROR_IO_PENDING = 997
MAX_PATH = 260
REPLACE_TRIES, REPLACE_WAIT = 40, 0.025  # up to 1 s while a reader has the target open


class OVERLAPPED(ctypes.Structure):
    _fields_ = [("Internal", ULONG_PTR), ("InternalHigh", ULONG_PTR),
                ("Offset", DWORD), ("OffsetHigh", DWORD), ("hEvent", HANDLE)]


class PROCESSENTRY32W(ctypes.Structure):
    _fields_ = [("dwSize", DWORD), ("cntUsage", DWORD), ("th32ProcessID", DWORD), ("th32DefaultHeapID", ULONG_PTR),
                ("th32ModuleID", DWORD), ("cntThreads", DWORD), ("th32ParentProcessID", DWORD),
                ("pcPriClassBase", LONG), ("dwFlags", DWORD), ("szExeFile", ctypes.c_wchar * MAX_PATH)]


class _SYSTEM_TIMEOFDAY_INFO(ctypes.Structure):
    _fields_ = [
        ("BootTime", LARGE_INTEGER),
        ("CurrentTime", LARGE_INTEGER),
        ("TimeZoneBias", LARGE_INTEGER),
        ("TimeZoneId", DWORD),
        ("Reserved", DWORD),
        ("BootTimeBias", ctypes.c_uint64),
        ("SleepTimeBias", ctypes.c_uint64),
    ]


class _PROCESS_BASIC_INFORMATION(ctypes.Structure):
    _fields_ = [
        ("ExitStatus", ctypes.c_void_p),
        ("PebBaseAddress", ctypes.c_void_p),
        ("AffinityMask", ULONG_PTR),
        ("BasePriority", ctypes.c_void_p),
        ("UniqueProcessId", ULONG_PTR),
        ("InheritedFromUniqueProcessId", ULONG_PTR),
    ]


class _UNICODE_STRING(ctypes.Structure):
    _fields_ = [
        ("Length", ctypes.c_uint16),
        ("MaximumLength", ctypes.c_uint16),
        ("Buffer", ctypes.c_void_p),
    ]


class _ExeOnlyStr(str):
    """`str` marking a Windows `process_list()` entry whose full PEB `CommandLine` could not be read."""
    has_args = False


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
    "CreateEventW": (HANDLE, [ctypes.c_void_p, BOOL, BOOL, ctypes.c_wchar_p]),
    "ResetEvent": (BOOL, [HANDLE]),
    "CancelIoEx": (BOOL, [HANDLE, ctypes.POINTER(OVERLAPPED)]),
    "GetOverlappedResult": (BOOL, [HANDLE, ctypes.POINTER(OVERLAPPED), ctypes.POINTER(DWORD), BOOL]),
}
_OPT_SIGNATURES = {
    "QueryFullProcessImageNameW": (BOOL, [HANDLE, DWORD, ctypes.c_wchar_p, ctypes.POINTER(DWORD)]),
    "GetSystemTimeAsFileTime": (None, [ctypes.POINTER(FILETIME)]),
    "ReadProcessMemory": (BOOL, [HANDLE, ctypes.c_void_p, ctypes.c_void_p, ULONG_PTR, ctypes.POINTER(ULONG_PTR)]),
}
_K32 = None
_NTDLL = None


def kernel32():
    global _K32
    if _K32 is None:
        k = ctypes.WinDLL("kernel32", use_last_error=True)
        for name, (res, args) in _SIGNATURES.items():
            fn = getattr(k, name)
            fn.restype, fn.argtypes = res, args
        for name, (res, args) in _OPT_SIGNATURES.items():
            fn = getattr(k, name, None)
            if fn is not None:
                fn.restype, fn.argtypes = res, args
        _K32 = k
    return _K32


def ntdll():
    global _NTDLL
    if _NTDLL is None:
        nt = ctypes.WinDLL("ntdll")
        fn = getattr(nt, "NtQuerySystemInformation", None)
        if fn is not None:
            fn.restype = LONG
            fn.argtypes = [DWORD, ctypes.c_void_p, DWORD, ctypes.POINTER(DWORD)]
        qip = getattr(nt, "NtQueryInformationProcess", None)
        if qip is not None:
            qip.restype = LONG
            qip.argtypes = [HANDLE, DWORD, ctypes.c_void_p, DWORD, ctypes.POINTER(DWORD)]
        _NTDLL = nt
    return _NTDLL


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


def read_process_cmdline(pid: int, *, k=None, nt=None) -> str | None:
    """Read target process PEB `CommandLine` via `NtQueryInformationProcess` + `ReadProcessMemory` (same-user safe)."""
    pid_val = _pid(pid)
    if pid_val is None or pid_val <= 4:
        return None
    k = k or kernel32()
    if not hasattr(k, "ReadProcessMemory") or k.ReadProcessMemory is None:
        return None
    if nt is None:
        try:
            nt = ntdll()
        except (OSError, AttributeError):
            return None
    if not hasattr(nt, "NtQueryInformationProcess") or nt.NtQueryInformationProcess is None:
        return None

    h = k.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_VM_READ, False, pid_val)
    if not h:
        return None
    try:
        pbi = _PROCESS_BASIC_INFORMATION()
        ret_len = DWORD(0)
        st = nt.NtQueryInformationProcess(
            h, PROCESS_BASIC_INFORMATION_CLASS, ctypes.byref(pbi), ctypes.sizeof(pbi), ctypes.byref(ret_len),
        )
        if st != 0 or not pbi.PebBaseAddress:
            return None
        ptr_sz = ctypes.sizeof(ctypes.c_void_p)
        params_off = 0x20 if ptr_sz == 8 else 0x10
        cmd_off = 0x70 if ptr_sz == 8 else 0x40

        params_ptr = ctypes.c_void_p(0)
        nread = ULONG_PTR(0)
        if not k.ReadProcessMemory(
            h, ctypes.c_void_p(int(pbi.PebBaseAddress) + params_off),
            ctypes.byref(params_ptr), ctypes.sizeof(params_ptr), ctypes.byref(nread),
        ) or not params_ptr.value:
            return None

        ustr = _UNICODE_STRING()
        if not k.ReadProcessMemory(
            h, ctypes.c_void_p(int(params_ptr.value) + cmd_off),
            ctypes.byref(ustr), ctypes.sizeof(ustr), ctypes.byref(nread),
        ) or not ustr.Buffer or ustr.Length == 0 or ustr.Length > 65534 or (ustr.Length % 2) != 0:
            return None

        raw = ctypes.create_string_buffer(ustr.Length)
        if not k.ReadProcessMemory(
            h, ctypes.c_void_p(int(ustr.Buffer)), raw, ustr.Length, ctypes.byref(nread),
        ) or int(nread.value) < int(ustr.Length):
            return None
        text = raw.raw[:ustr.Length].decode("utf-16-le", errors="replace").strip("\x00").strip()
        return text or None
    finally:
        k.CloseHandle(h)


def process_list() -> list[tuple[int, int, int, str]] | None:
    """[(pid, ppid, age_s, args_or_exe), ...] via Toolhelp32 + PEB CommandLine (fallback image path)."""
    k = kernel32()
    snap = k.CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0)
    if not snap or snap == INVALID_HANDLE_VALUE:
        return None
    raw_entries: list[tuple[int, int, str]] = []
    try:
        e = PROCESSENTRY32W()
        e.dwSize = ctypes.sizeof(PROCESSENTRY32W)
        ok = k.Process32FirstW(snap, ctypes.byref(e))
        while ok:
            raw_entries.append((int(e.th32ProcessID), int(e.th32ParentProcessID), e.szExeFile))
            ok = k.Process32NextW(snap, ctypes.byref(e))
    finally:
        k.CloseHandle(snap)

    now_ft_obj = FILETIME()
    if hasattr(k, "GetSystemTimeAsFileTime") and k.GetSystemTimeAsFileTime is not None:
        k.GetSystemTimeAsFileTime(ctypes.byref(now_ft_obj))
        now_ft = int(now_ft_obj.value)
    else:
        now_ft = int(time.time() * 10_000_000) + EPOCH_AS_FILETIME

    has_query_img = hasattr(k, "QueryFullProcessImageNameW") and k.QueryFullProcessImageNameW is not None
    nt_mod = None
    if hasattr(k, "ReadProcessMemory") and k.ReadProcessMemory is not None:
        try:
            nt_mod = ntdll()
        except (OSError, AttributeError):
            nt_mod = None

    out: list[tuple[int, int, int, str]] = []
    for pid, ppid, exe_name in raw_entries:
        age_s = 0
        img_path = exe_name
        got_cmdline = False
        cmdline = None
        if pid > 4:
            h = k.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
            if h:
                try:
                    times = [FILETIME() for _ in range(4)]
                    if k.GetProcessTimes(h, *(ctypes.byref(x) for x in times)) and times[0].value > 0:
                        age_s = max(0, int((now_ft - int(times[0].value)) // 10_000_000))
                    if has_query_img:
                        buf = ctypes.create_unicode_buffer(4096)
                        sz = DWORD(len(buf))
                        if k.QueryFullProcessImageNameW(h, 0, buf, ctypes.byref(sz)) and sz.value > 0:
                            img_path = buf.value
                finally:
                    k.CloseHandle(h)
            if nt_mod is not None:
                cmdline = read_process_cmdline(pid, k=k, nt=nt_mod)
                if cmdline:
                    got_cmdline = True
        cmd_val: str = cmdline if got_cmdline and cmdline else _ExeOnlyStr(img_path)
        out.append((pid, ppid, age_s, cmd_val))
    return out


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
    """Write to a named pipe (\\\\.\\pipe\\...) using overlapped I/O so a paused/full pipe never blocks past timeout."""
    k = kernel32()
    deadline = time.monotonic() + timeout
    use_overlapped = all(hasattr(k, fn) for fn in ("CreateEventW", "CancelIoEx", "GetOverlappedResult"))
    flags = FILE_FLAG_OVERLAPPED if use_overlapped else 0
    while True:
        h = k.CreateFileW(endpoint, GENERIC_READ | GENERIC_WRITE, 0, None, OPEN_EXISTING, flags, None)
        if h and h != INVALID_HANDLE_VALUE:
            break
        err, left = last_error(), deadline - time.monotonic()
        if err != ERROR_PIPE_BUSY or left <= 0:
            raise OSError(err, f"cannot open pipe {endpoint}: {_message(err)}")
        k.WaitNamedPipeW(endpoint, max(1, int(left * 1000)))
    ev = None
    try:
        if use_overlapped:
            ev = k.CreateEventW(None, True, False, None)
            if not ev:
                err = last_error()
                raise OSError(err, f"cannot create overlapped event for pipe {endpoint}: {_message(err)}")
        rest = bytes(data)
        while rest:
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError(WAIT_TIMEOUT, f"timed out writing to pipe {endpoint}")
            n = DWORD()
            if use_overlapped:
                if hasattr(k, "ResetEvent"):
                    k.ResetEvent(ev)
                ov = OVERLAPPED()
                ov.hEvent = ev
                ok = k.WriteFile(h, rest, len(rest), ctypes.byref(n), ctypes.byref(ov))
                if not ok:
                    err = last_error()
                    if err != ERROR_IO_PENDING:
                        raise OSError(err, f"cannot write to pipe {endpoint}: {_message(err)}")
                    left_ms = max(0, int((deadline - time.monotonic()) * 1000))
                    if left_ms <= 0 or k.WaitForSingleObject(ev, left_ms) != WAIT_OBJECT_0:
                        k.CancelIoEx(h, ctypes.byref(ov))
                        aborted = DWORD()
                        k.GetOverlappedResult(h, ctypes.byref(ov), ctypes.byref(aborted), True)
                        raise TimeoutError(WAIT_TIMEOUT, f"timed out writing to pipe {endpoint}")
                    if not k.GetOverlappedResult(h, ctypes.byref(ov), ctypes.byref(n), False):
                        err = last_error()
                        raise OSError(err, f"cannot write to pipe {endpoint}: {_message(err)}")
                elif not n.value:
                    k.GetOverlappedResult(h, ctypes.byref(ov), ctypes.byref(n), False)
            else:
                if not k.WriteFile(h, rest, len(rest), ctypes.byref(n), None):
                    err = last_error()
                    raise OSError(err, f"cannot write to pipe {endpoint}: {_message(err)}")
            if not n.value:  # never loop on a write that moves nothing
                raise OSError(f"cannot write to pipe {endpoint}: 0 bytes written")
            rest = rest[n.value:]
    finally:
        if ev:
            k.CloseHandle(ev)
        k.CloseHandle(h)


def system32() -> Path:
    return Path(os.environ.get("SystemRoot") or r"C:\Windows") / "System32"  # never a program from PATH


def user_identity(timeout: float = 20.0) -> tuple[str | None, str]:
    """Return `(domain_qualified_user, sid)` from `whoami.exe /user /fo csv /nh`."""
    r = subprocess.run([str(system32() / "whoami.exe"), "/user", "/fo", "csv", "/nh"], capture_output=True,
                       encoding="utf-8", errors="replace", timeout=max(0.05, float(timeout)))
    out = r.stdout or ""
    m = re.search(r'"([^"]+)",\s*"(S-1-[0-9-]+)"', out)
    if m:
        return m.group(1).strip(), m.group(2).strip()
    m_sid = re.search(r'"(S-1-[0-9-]+)"', out)
    if not m_sid:
        raise OSError(f"cannot read this user's SID with whoami: {(r.stderr or out).strip()[:200]}")
    return None, m_sid.group(1)


def user_sid() -> str:
    return user_identity()[1]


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


_SYSTEM_PRINCIPALS = frozenset({
    "nt authority\\system",
    "builtin\\administrators",
    "*s-1-5-18",
    "s-1-5-18",
    "*s-1-5-32-544",
    "s-1-5-32-544",
})


def verify_icacls_output(output: str, current_sid: str | None = None,
                         current_user: str | None = None,
                         current_domain: str | None = None) -> tuple[bool, str]:
    """Verify `icacls <path>` output grants access only to the current user (exact domain/machine or SID), SYSTEM, and Administrators."""
    allowed = set(_SYSTEM_PRINCIPALS)
    if current_sid:
        s_low = current_sid.strip().lower()
        allowed.update({s_low, f"*{s_low}"})

    raw_user = (current_user or "").strip().lower()
    if "\\" in raw_user:
        udom, uname = raw_user.split("\\", 1)
    else:
        uname = raw_user or (os.environ.get("USERNAME") or "").strip().lower()
        udom = (
            current_domain.strip().lower()
            if current_domain is not None
            else (os.environ.get("USERDOMAIN") or "").strip().lower()
        )
    comp = (os.environ.get("COMPUTERNAME") or "").strip().lower()
    if uname:
        if udom:
            allowed.add(f"{udom}\\{uname}")
            if not comp or udom == comp:
                allowed.add(uname)
        elif comp:
            allowed.add(f"{comp}\\{uname}")
            allowed.add(uname)
        else:
            allowed.add(uname)

    principals: list[str] = []
    unexpected: list[str] = []
    first_path_stripped = False
    for raw_line in (output or "").splitlines():
        line = raw_line.strip()
        if not line or line.lower().startswith("successfully processed"):
            continue
        if not first_path_stripped:
            first_path_stripped = True
            # First line begins with `<path> <PRINCIPAL>:(...)`; preserve drive colon (`C:\...`).
            m_first = re.search(r"\s+([^\s:][^:]*:\()", raw_line)
            if m_first:
                line = raw_line[m_first.start(1):].strip()
            else:
                continue
        if ":(" not in line:
            continue
        principal = line.split(":(", 1)[0].strip()
        if not principal:
            continue
        principals.append(principal)
        p_low = principal.lower()
        if p_low not in allowed:
            unexpected.append(principal)

    if not principals:
        return False, "icacls returned no readable ACE entries"
    if unexpected:
        return False, f"unexpected Windows ACL principal(s): {', '.join(dict.fromkeys(unexpected))}"
    return True, f"private Windows ACL verified ({', '.join(dict.fromkeys(principals))})"


def private_state(path, top: bool = False, runner=None, sid_fn=None, timeout: float = 15.0) -> tuple[bool | None, str]:
    """Verify Windows folder/file privacy via `.acl-set` and `icacls.exe` (when available on Windows)."""
    deadline = time.monotonic() + max(0.05, float(timeout))
    p = Path(path)
    icacls_exe = system32() / "icacls.exe"
    can_run_icacls = runner is not None or (os.name == "nt" and icacls_exe.is_file())
    under_marked_bus = any((parent / ACL_MARK).exists() for parent in p.parents)

    if not top:
        if under_marked_bus and runner is None:
            return None, "not checked: inherits the ACL of the bus folder"
        if not can_run_icacls:
            return None, "not checked: inherits the ACL of the bus folder"
    else:
        if not (p / ACL_MARK).exists():
            return False, f"no {ACL_MARK} mark: the private ACL was not set (the next bus start sets it)"
        if not can_run_icacls:
            return True, f"{ACL_MARK} mark found: the private ACL was set (the ACL itself is not read)"

    whoami_user = None
    try:
        if sid_fn is not None:
            sid_val = sid_fn()
        else:
            rem_w = deadline - time.monotonic()
            if rem_w <= 0:
                return None, f"timed out before checking ACL on {p}"
            whoami_user, sid_val = user_identity(timeout=rem_w)
    except (OSError, subprocess.SubprocessError):
        sid_val = None
    try:
        if runner is not None:
            rc, out_txt = runner([str(icacls_exe), str(p)])
        else:
            rem_i = deadline - time.monotonic()
            if rem_i <= 0:
                return None, f"timed out running icacls on {p}"
            r = subprocess.run(
                [str(icacls_exe), str(p)],
                capture_output=True, encoding="utf-8", errors="replace", timeout=rem_i,
            )
            rc, out_txt = r.returncode, (r.stdout or "") + (r.stderr or "")
    except (OSError, subprocess.SubprocessError) as e:
        return None, f"could not run icacls on {p}: {e}"[:250]
    if rc != 0:
        return False, f"icacls check failed ({rc}) on {p}"
    return verify_icacls_output(out_txt, current_sid=sid_val, current_user=whoami_user)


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
    """Stable kernel boot timestamp via ntdll.NtQuerySystemInformation(3), falling back to GetTickCount64."""
    try:
        fn_nt = getattr(ntdll(), "NtQuerySystemInformation", None)
        if fn_nt is not None:
            info = _SYSTEM_TIMEOFDAY_INFO()
            ret_len = DWORD()
            status = fn_nt(
                SYSTEM_TIMEOFDAY_INFORMATION,
                ctypes.byref(info),
                ctypes.sizeof(info),
                ctypes.byref(ret_len),
            )
            if status == 0 and info.BootTime > 0:
                boot_sec = int(info.BootTime) // 10_000_000
                if boot_sec > 0:
                    return f"windows-nt:{boot_sec}"
    except (OSError, AttributeError, ValueError, TypeError):
        pass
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

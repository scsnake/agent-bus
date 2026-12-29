"""The OS layer (DESIGN.md 10): the only code that knows which system it runs on.

Each function means the same thing on every system. The rest of agent-bus calls only these functions,
so a new system is one new module here (DESIGN.md 1.1 rule 1). Both modules import on every system,
so the tests run the Windows code on macOS and Linux with a fake kernel32 (tests/test_windows.py).

  pid_alive(pid)          True while the process runs. Never a signal: on Windows, os.kill(pid, 0) is CTRL_C_EVENT.
  proc_start(pid)         start time as Claude Code writes procStart, or None when this system has no check
  parent_chain(pid, n)    [(pid, name), ...] from the parent of pid (default: this process) upward; names
                          without ".exe" on Windows, so "agy" and "claude" match on every system
  post_local(ep, data, t) write bytes to a local endpoint: a Unix socket path or a Windows named pipe
  private_dir(path, top)  make a folder private to this user (POSIX: mode 700; Windows: ACL on the top folder)
  private_state(p, top)   (True, how) when p is private, (False, what is wrong), or (None, why) when not checked
  write_private(path, s)  write a new file that only this user can read
  replace(src, dst)       os.replace, with retries on Windows while another process has a file open
  command(name, which)    the argv prefix that starts a CLI without a shell or a batch file
  extra_path()            folders where the CLIs install themselves, for a short PATH
  which(name)             the full path of a CLI: PATH first, then extra_path(); the bare name if not found
  check_platform()        exit on an unsupported system, and switch stdin and stdout to UTF-8
"""
import os
import shutil
import signal
import subprocess
import sys
from pathlib import Path

from . import posix, windows

_STDLIB_SUBPROCESS_RUN = subprocess.run
_CREATE_NEW_PROCESS_GROUP = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0x00000200)

IS_WINDOWS = os.name == "nt"
impl = windows if IS_WINDOWS else posix  # tests swap this to run the other module


def supported() -> str | None:
    """None when this system is supported, else the reason."""
    if os.name not in ("posix", "nt"):
        return f"agent-bus runs on macOS, Linux and Windows 10/11, not on os.name {os.name!r}"
    return None


def pid_alive(pid) -> bool:
    return impl.pid_alive(pid)


def proc_start(pid) -> str | None:
    return impl.proc_start(pid)


def parent_chain(start_pid: int | None = None, limit: int = 20) -> list[tuple[int, str]]:
    return impl.parent_chain(start_pid, limit)


def process_list() -> list[tuple[int, int, int, str]] | None:
    """(pid, ppid, age in seconds, command line) of each process, or None when this system cannot list them."""
    return impl.process_list()


def post_local(endpoint: str, data: bytes, timeout: float = 10) -> None:
    impl.post_local(endpoint, data, timeout)


def private_dir(path, top: bool = False) -> None:
    impl.private_dir(path, top)


def private_state(path, top: bool = False) -> tuple[bool | None, str]:
    return impl.private_state(path, top)


def write_private(path, text: str) -> None:
    impl.write_private(path, text)


def replace(src, dst) -> None:
    impl.replace(src, dst)


def command(name: str, which) -> list[str]:
    return impl.command(name, which)


def user_home() -> Path:
    """Real user home directory (respects AGY_PROFILE_REAL_HOME when running inside an agy-profile sandbox)."""
    real = (os.environ.get("AGY_PROFILE_REAL_HOME") or "").strip()
    if real:
        p = Path(real)
        if p.is_dir():
            return p
    return Path.home()


def extra_path() -> list[str]:
    dirs = list(impl.extra_path())
    real_bin = str(user_home() / ".local" / "bin")
    if real_bin not in dirs:
        dirs.append(real_bin)
    return dirs


def boot_id() -> str | None:
    """Stable identifier for the current OS boot (DESIGN.md 13.2), or None when unreadable."""
    return impl.boot_id()


def open_files(pid) -> list[str]:
    """Paths of files a process holds open (DESIGN.md 13.3); [] when unsupported."""
    return impl.open_files(pid)


def which(name: str) -> str:
    return shutil.which(name) or shutil.which(name, path=os.pathsep.join(extra_path())) or name


def _kill_proc_tree(proc: subprocess.Popen) -> None:
    if IS_WINDOWS or impl is windows:
        try:
            tk = windows.system32() / "taskkill.exe"
            cmd = [str(tk) if tk.is_file() else "taskkill", "/PID", str(proc.pid), "/T", "/F"]
            _STDLIB_SUBPROCESS_RUN(cmd, stdin=subprocess.DEVNULL, capture_output=True, timeout=5)
        except (OSError, subprocess.SubprocessError):
            pass
        try:
            proc.kill()
        except OSError:
            pass
        return
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except (OSError, AttributeError):
        try:
            proc.kill()
        except OSError:
            pass


def run_isolated(cmd: list[str], *, timeout: float, cwd: str | os.PathLike | None = None,
                 env: dict[str, str] | None = None, input: str | bytes | None = None,
                 encoding: str | None = "utf-8", errors: str | None = "replace") -> subprocess.CompletedProcess:
    """Run `cmd` in its own process group/session with DEVNULL stdin, killing the entire tree on timeout."""
    if subprocess.run is not _STDLIB_SUBPROCESS_RUN:
        kw: dict = {"cwd": cwd, "env": env, "capture_output": True, "timeout": timeout}
        if input is not None:
            kw["input"] = input
        else:
            kw["stdin"] = subprocess.DEVNULL
        if encoding is not None:
            kw["encoding"] = encoding
            kw["errors"] = errors or "replace"
        return subprocess.run(cmd, **kw)

    popen_kw: dict = {
        "cwd": str(cwd) if cwd is not None else None,
        "env": env,
        "stdin": subprocess.DEVNULL if input is None else subprocess.PIPE,
        "stdout": subprocess.PIPE,
        "stderr": subprocess.PIPE,
    }
    if encoding is not None:
        popen_kw["encoding"] = encoding
        popen_kw["errors"] = errors or "replace"
    if IS_WINDOWS or impl is windows:
        popen_kw["creationflags"] = _CREATE_NEW_PROCESS_GROUP
    else:
        popen_kw["start_new_session"] = True

    proc = subprocess.Popen(cmd, **popen_kw)
    try:
        stdout, stderr = proc.communicate(input=input, timeout=timeout)
    except subprocess.TimeoutExpired:
        _kill_proc_tree(proc)
        out = err = None
        try:
            out, err = proc.communicate(timeout=2)
        except (OSError, subprocess.TimeoutExpired):
            for s in (proc.stdin, proc.stdout, proc.stderr):
                if s is not None:
                    try:
                        s.close()
                    except OSError:
                        pass
            try:
                proc.wait(timeout=1)
            except subprocess.TimeoutExpired:
                pass
        raise subprocess.TimeoutExpired(cmd, timeout, output=out, stderr=err) from None
    except BaseException:
        _kill_proc_tree(proc)
        for s in (proc.stdin, proc.stdout, proc.stderr):
            if s is not None:
                try:
                    s.close()
                except OSError:
                    pass
        try:
            proc.wait(timeout=1)
        except subprocess.TimeoutExpired:
            pass
        raise
    return subprocess.CompletedProcess(cmd, proc.returncode, stdout, stderr)


def check_platform() -> None:
    """Exit at once on an unsupported system, and read and write UTF-8 on stdin and stdout.
    Called first by every entry point."""
    why = supported()
    if why:
        raise SystemExit(why)
    utf8_stdio()


def utf8_stdio() -> None:
    """MCP, hooks and JSON output are UTF-8 with "\n" line ends. Windows Python uses the ANSI code page
    (for example cp950) for pipes, and "\r\n" for text output."""
    for stream in (sys.stdin, sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace", newline="\n" if stream is not sys.stdin else None)
        except (AttributeError, ValueError, OSError):  # not a text stream (tests), or already read from
            pass

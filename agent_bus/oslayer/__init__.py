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
  write_private(path, s)  write a new file that only this user can read
  replace(src, dst)       os.replace, with retries on Windows while another process has a file open
  command(name, which)    the argv prefix that starts a CLI without a shell or a batch file
  extra_path()            folders where the CLIs install themselves, for a short PATH
"""
import os

from . import posix, windows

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


def post_local(endpoint: str, data: bytes, timeout: float = 10) -> None:
    impl.post_local(endpoint, data, timeout)


def private_dir(path, top: bool = False) -> None:
    impl.private_dir(path, top)


def write_private(path, text: str) -> None:
    impl.write_private(path, text)


def replace(src, dst) -> None:
    impl.replace(src, dst)


def command(name: str, which) -> list[str]:
    return impl.command(name, which)


def extra_path() -> list[str]:
    return impl.extra_path()

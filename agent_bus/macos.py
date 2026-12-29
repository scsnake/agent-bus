"""macOS Finder Quick Action and GUI-confirmed file sending for agent-bus.

Lets a user right-click one or more files in Finder ("Quick Actions -> Send to agent-bus…"),
pick any live local or remote session, and send the file(s) even when outside `files.send_dirs`.
`never_send`, `~/.agent-bus`, folders, and secret names/directories remain blocked by `files.check_source`.
"""
import json
import os
import plistlib
import sqlite3
import subprocess
import sys
import tempfile
import unicodedata
from pathlib import Path
from xml.parsers.expat import ExpatError

from . import files, ops, oslayer
from .store import Bus, BusError

OSASCRIPT = "/usr/bin/osascript"
WORKFLOW_NAME = "Send to agent-bus.workflow"
MENU_TITLE = "Send to agent-bus…"
BUNDLE_ID = "dev.scsnake.agent-bus.finder-send"
ACTION_UUID = "9F1B4A2E-7C31-4D89-B2E0-5A7C9E1F3B11"
INPUT_UUID = "4A2D8E1C-1B6F-49D2-9C03-8E5A2B4C6D22"
OUTPUT_UUID = "7C9E2F4A-3D8B-4A1E-8F50-1C3E5A7B9D33"

_PICK_SCRIPT = """on run argv
    set dataPath to item 1 of argv
    set rawText to read (POSIX file dataPath) as «class utf8»
    set AppleScript's text item delimiters to (character id 30)
    set parts to text items of rawText
    set dlgTitle to item 1 of parts
    set dlgPrompt to item 2 of parts
    set choices to items 3 thru -1 of parts
    activate
    set chosen to choose from list choices with title dlgTitle with prompt dlgPrompt OK button name "Send" cancel button name "Cancel"
    if chosen is false then
        return ""
    end if
    return item 1 of chosen
end run
"""

_ALERT_SCRIPT = """on run argv
    set dataPath to item 1 of argv
    set rawText to read (POSIX file dataPath) as «class utf8»
    set AppleScript's text item delimiters to (character id 30)
    set parts to text items of rawText
    set dlgTitle to item 1 of parts
    set dlgBody to item 2 of parts
    activate
    display alert dlgTitle message dlgBody as warning buttons {"OK"} default button "OK"
end run
"""

_NOTIFY_SCRIPT = """on run argv
    set dataPath to item 1 of argv
    set rawText to read (POSIX file dataPath) as «class utf8»
    set AppleScript's text item delimiters to (character id 30)
    set parts to text items of rawText
    set dlgTitle to item 1 of parts
    set dlgBody to item 2 of parts
    display notification dlgBody with title dlgTitle
end run
"""


def _short_cwd(cwd: str | None) -> str:
    if not cwd:
        return ""
    p = cwd.rstrip("/")
    return p.rsplit("/", 1)[-1] if "/" in p else p


def _short_home(path: Path) -> str:
    s = str(path)
    home = str(oslayer.user_home())
    if s == home:
        return "~"
    if s.startswith(home + os.sep):
        return "~" + s[len(home):]
    return s


def _format_role(role: str | None, lead: str | None) -> str:
    if role == "orchestrator":
        return "lead"
    if role == "worker" and lead:
        return f"worker of {lead if '/' in lead else '@' + lead}"
    return role or "session"


def _is_shared_agy_target(bus: Bus, kind: str | None, native_id: str | None) -> bool:
    if kind != "agy" or not native_id:
        return False
    from . import mcp_server
    return mcp_server.agy_host_is_shared(bus, native_id)


def list_targets(bus: Bus) -> list[dict]:
    """Live local nodes (checked via ops.list_nodes) and live remote sessions."""
    out: list[dict] = []
    local_nodes = [
        n for n in ops.list_nodes(bus)
        if n.get("gone_at") is None
        and n.get("state") is not None
        # Exclude unresolved Codex name aliases (from adopt_plan): MCP verifies by thread UUID.
        and (n.get("kind") != "codex" or bool(ops.CODEX_THREAD_UUID_RE.fullmatch(n.get("native_id") or "")))
        # Exclude shared agy hosts running multiple conversations: bound MCP/hook verification fails closed.
        and not _is_shared_agy_target(bus, n.get("kind"), n.get("native_id"))
    ]
    local_nodes.sort(key=lambda n: (0 if n.get("role") == "orchestrator" else 1, n.get("name") or ""))
    for n in local_nodes:
        addr = n.get("address") or f"@{n['name']}"
        parts = [_escape_display(n.get("kind") or "agent"),
                 _escape_display(_format_role(n.get("role"), n.get("lead")))]
        st = n.get("state")
        if st == "?":
            parts.append("state unknown")
        elif st:
            parts.append(_escape_display(st))
        folder = _short_cwd(n.get("cwd"))
        if folder:
            parts.append(_escape_display(folder))
        out.append({
            "address": addr,
            "label": f"{_escape_display(addr)}  —  {' · '.join(parts)}",
            "device": bus.settings.device_id,
            "kind": n.get("kind") or "",
            "native_id": n.get("native_id") or "",
            "role": n.get("role") or "",
            "state": st or "?",
            "cwd": n.get("cwd") or "",
            "local": True,
        })
    if bus.settings.cross_device:
        remotes = [r for r in bus.remote_sessions_list()
                   if r.get("device") and r.get("device") != bus.settings.device_id]
        remotes.sort(key=lambda r: (r.get("device") or "", 0 if r.get("role") == "orchestrator" else 1,
                                    r.get("address") or ""))
        for r in remotes:
            addr = f"{r['device']}/{r['address']}"
            parts = [_escape_display(r.get("kind") or "agent"),
                     _escape_display(_format_role(r.get("role"), r.get("lead")))]
            st = r.get("state")
            if st == "?":
                parts.append("state unknown")
            elif st:
                parts.append(_escape_display(st))
            folder = _short_cwd(r.get("cwd"))
            if folder:
                parts.append(_escape_display(folder))
            out.append({
                "address": addr,
                "label": f"{_escape_display(addr)}  —  {' · '.join(parts)}  [remote address]",
                "device": r["device"],
                "kind": r.get("kind") or "",
                "role": r.get("role") or "",
                "lead": r.get("lead") or "",
                "state": st or "?",
                "cwd": r.get("cwd") or "",
                "local": False,
            })
    return out


def _anchor_paths(paths: list[str]) -> list[str]:
    """Join relative paths to cwd without lexically collapsing `..` before symlink resolution."""
    cwd = os.getcwd()
    out: list[str] = []
    for p in paths:
        exp = os.path.expanduser(p)
        out.append(exp if os.path.isabs(exp) else os.path.join(cwd, exp))
    return out


def precheck_paths(bus: Bus, paths: list[str]) -> list[Path]:
    """Validate selected paths before showing UI (blocks folders, never_send, ~/.agent-bus, hard links, secrets)."""
    if not paths:
        raise BusError("no files selected")
    if len(paths) > files.MAX_FILES:
        raise BusError(f"too many files ({len(paths)} > {files.MAX_FILES}): send an archive")
    anchored = _anchor_paths(paths)
    return [files.check_source(bus, p, None, confirm_outside=lambda _real, _to: True, reject_hardlinks=True)
            for p in anchored]


def _file_ids(real_paths: list[Path]) -> list[tuple[int, int, int, int, int]]:
    out: list[tuple[int, int, int, int, int]] = []
    for p in real_paths:
        try:
            fd = files.open_real(p)
        except OSError as e:
            raise BusError(f"cannot send {str(p)!r}: {e.strerror or e}") from None
        try:
            st = os.fstat(fd)
        finally:
            os.close(fd)
        out.append((st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns))
    return out


def _same_approved_path(real: Path, expected: Path) -> bool:
    if real == expected:
        return True
    if unicodedata.normalize("NFC", str(real)).casefold() != unicodedata.normalize("NFC", str(expected)).casefold():
        return False
    try:
        return os.path.samefile(real, expected)
    except OSError:
        return False


def send_confirmed(bus: Bus, paths: list[str], to: str, note: str | None = None,
                   who: str = "user:finder", deliver=None,
                   approved_real: list[Path] | set[Path] | None = None,
                   approved_ids: list[tuple[int, ...]] | None = None,
                   expected_binding: tuple[str | None, str] | None = None,
                   expected_remote: dict | None = None) -> dict:
    """Send 1..MAX_FILES files to `to` after human GUI confirmation.

    When `approved_real` / `approved_ids` are given, staging verifies the resolved path, file
    identity (st_dev, st_ino), and content metadata (st_size, st_mtime_ns) before copying.
    """
    if not paths:
        raise BusError("no files selected")
    if (expected_binding is not None and bus.strict_session_binding()
            and _is_shared_agy_target(bus, expected_binding[0], expected_binding[1])):
        raise BusError("cannot send bound files to a shared agy host running multiple conversations")
    anchored = _anchor_paths(paths)
    default_note = "I send you a file." if len(anchored) == 1 else f"I send you {len(anchored)} files."
    text = (note or "").strip() or default_note
    expected_list: list[Path] | None = None
    if approved_real is not None:
        if isinstance(approved_real, (list, tuple)):
            if len(approved_real) != len(anchored):
                raise BusError("approved file list does not match selected files")
            expected_list = [Path(p) for p in approved_real]
        else:
            allowed_list = [Path(p) for p in approved_real]
            expected_list = []
            for raw_p in anchored:
                cur = Path(os.path.realpath(raw_p))
                matched = next((ap for ap in allowed_list if _same_approved_path(cur, ap)), None)
                if matched is None:
                    raise BusError(f"cannot send {raw_p!r}: file destination changed after confirmation")
                expected_list.append(matched)
        confirm = lambda real, _to: any(_same_approved_path(real, exp) for exp in expected_list)  # noqa: E731
    else:
        confirm = lambda _real, _to: True  # noqa: E731
        expected_list = [Path(os.path.realpath(p)) for p in anchored]
    if approved_ids is None:  # the checks of a confirmed send (hard links, changes) need the identities
        for p, exp in zip(anchored, expected_list):  # first the clear errors: a folder cannot be opened on Windows
            files.check_source(bus, p, None, confirm_outside=confirm, to=to, expected_real=exp)
        approved_ids = _file_ids(expected_list)
    outgoing = files.Outgoing(anchored, None, confirm_outside=confirm, use_caller_cwd=False,
                              approved_real=expected_list, approved_ids=approved_ids)
    return ops.send_message(bus, who, to, text, deliver=deliver, paths=outgoing,
                            expected_binding=expected_binding, expected_remote=expected_remote)


def _escape_display(text: str) -> str:
    """Escape backslashes, controls, format/bidi, and line/paragraph separators unambiguously."""
    out: list[str] = []
    for ch in text:
        if ch == "\\":
            out.append("\\\\")
        elif ch == "\n":
            out.append("\\n")
        elif ch == "\r":
            out.append("\\r")
        elif ch == "\t":
            out.append("\\t")
        elif unicodedata.category(ch)[0] == "C" or unicodedata.category(ch) in ("Zl", "Zp"):
            code = ord(ch)
            out.append(f"\\x{code:02x}" if code < 0x100 else (f"\\u{code:04x}" if code < 0x10000 else f"\\U{code:08x}"))
        else:
            out.append(ch)
    return "".join(out)


def _summarize_files(real_paths: list[Path]) -> str:
    total = sum(p.stat().st_size for p in real_paths)
    if len(real_paths) == 1:
        return f'"{_escape_display(real_paths[0].name)}" ({files.size_text(total)})'
    return f"{len(real_paths)} files ({files.size_text(total)})"


def _format_picker_prompt(real_paths: list[Path], has_remote: bool = False) -> str:
    """Show every resolved real path (escaped) so the user inspects every file approved for sending."""
    lines = [f"• {_escape_display(_short_home(p))} ({files.size_text(p.stat().st_size)})" for p in real_paths]
    header = "Send this file to:" if len(real_paths) == 1 else f"Send these {len(real_paths)} files to:"
    note = "\n(Remote targets route by <device>/@name address, not session ID.)" if has_remote else ""
    return header + "\n" + "\n".join(lines) + note


_RS = "\x1e"


def _run_osascript_private(script: str, fields: list[str], timeout: float = 30.0) -> subprocess.CompletedProcess:
    """Pass dialog text via a private 0600 file inside a 0700 dir so paths never appear in argv/ps."""
    tmp_dir = Path(tempfile.mkdtemp(prefix="bus-dlg-"))
    os.chmod(tmp_dir, 0o700)
    data_file = tmp_dir / "payload.txt"
    payload = _RS.join(f.replace(_RS, " ") for f in fields).encode("utf-8")
    try:
        fd = os.open(data_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "wb") as fh:
            fh.write(payload)
        return subprocess.run(
            [OSASCRIPT, "-", str(data_file)],
            input=script,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
    finally:
        data_file.unlink(missing_ok=True)
        try:
            tmp_dir.rmdir()
        except OSError:
            pass


def _osascript_pick(title: str, prompt: str, labels: list[str]) -> str | None:
    try:
        r = _run_osascript_private(_PICK_SCRIPT, [title, prompt, *labels], timeout=300)
    except subprocess.TimeoutExpired:
        raise BusError("macOS session picker timed out") from None
    except OSError as e:
        raise BusError(f"osascript is not available: {e}") from None
    if r.returncode != 0:
        detail = (r.stderr or r.stdout or f"osascript exited {r.returncode}").strip()
        raise BusError(f"macOS session picker failed: {detail[:200]}")
    picked = r.stdout.rstrip("\r\n")
    return picked or None


def _osascript_alert(title: str, body: str) -> bool:
    try:
        r = _run_osascript_private(_ALERT_SCRIPT, [title, body], timeout=120)
        return r.returncode == 0
    except (OSError, subprocess.SubprocessError):
        return False


def _osascript_notify(title: str, body: str) -> None:
    try:
        _run_osascript_private(_NOTIFY_SCRIPT, [title, body], timeout=10)
    except (OSError, subprocess.SubprocessError):
        pass


def finder_send(paths: list[str], bus: Bus | None = None, deliver=None,
                picker=None, notifier=None, alerter=None) -> dict:
    """Interactive Finder Quick Action entrypoint: validate files, pick session, send, notify."""
    if sys.platform != "darwin" and picker is None:
        raise BusError("Finder Quick Actions are only supported on macOS")
    pick = picker or _osascript_pick
    notify = notifier or _osascript_notify
    alert = alerter or _osascript_alert
    b = bus
    try:
        b = b or Bus()
        real_paths = precheck_paths(b, paths)
        approved_ids = _file_ids(real_paths)
        targets = list_targets(b)
        if not targets:
            msg = "No live local or remote agent-bus sessions found."
            alerted = alert("Send to agent-bus", msg) is not False
            return {"ok": False, "alerted": alerted, "error": msg}
        summary = _summarize_files(real_paths)
        prompt = _format_picker_prompt(real_paths, has_remote=any(not t["local"] for t in targets))
        by_label = {t["label"]: t for t in targets}
        chosen = pick("Send to agent-bus", prompt, [t["label"] for t in targets])
        if not chosen:
            return {"ok": False, "cancelled": True}
        if chosen not in by_label:
            raise BusError(f"unknown session selection: {chosen!r}")
        target = by_label[chosen]
        to = target["address"]
        binding = (target.get("kind") or None, target["native_id"]) if target.get("local") and target.get("native_id") else None
        remote_check = None if target.get("local") else {
            "kind": target.get("kind") or "",
            "role": target.get("role") or "",
            "lead": target.get("lead") or "",
            "cwd": target.get("cwd") or "",
        }
        res = send_confirmed(b, paths, to, who="user:finder",
                             deliver=deliver, approved_real=real_paths,
                             approved_ids=approved_ids, expected_binding=binding,
                             expected_remote=remote_check)
        state = res.get("state")
        err = res.get("error")
        is_remote = "/" in to
        if state in ("bounced", "expired"):
            detail = f"Could not deliver {summary} → {to}: {err or state}"
            alerted = alert("Send to agent-bus failed", detail) is not False
            return {"ok": False, "alerted": alerted, "to": to, "state": state, "error": err or state, "result": res}
        if err:
            detail = f"Queued {summary} → {to}, but delivery failed: {err}"
            alerted = alert("Send to agent-bus: delivery error", detail) is not False
            return {"ok": False, "alerted": alerted, "queued": True, "to": to, "state": state, "error": err, "result": res}
        if is_remote or state not in ("delivered", "acked"):
            note_tail = " (syncing)" if is_remote else " (waiting for session)"
            notify("agent-bus", f"Queued {summary} → {to}{note_tail}")
            return {"ok": True, "queued": True, "to": to, "state": state, "result": res}
        notify("agent-bus", f"Sent {summary} → {to}")
        return {"ok": True, "to": to, "state": state, "result": res}
    except (BusError, OSError, ValueError, sqlite3.Error) as e:
        msg = str(e)
        alerted = alert("Send to agent-bus failed", msg) is not False
        return {"ok": False, "alerted": alerted, "error": msg}
    finally:
        if bus is None and b is not None:
            b.close()


def _canonical_exe_path(raw: str) -> Path:
    """Make an executable path absolute without collapsing `..` across symlinks."""
    anchored = _anchor_paths([raw])[0]
    p = Path(anchored)
    return Path(os.path.realpath(anchored)) if ".." in p.parts else p


def _has_xml_unsafe_chars(s: str) -> bool:
    """True if s contains control characters or surrogates that XML 1.0 plists alter or reject."""
    return any(ord(c) < 0x20 or ord(c) == 0x7F or 0xD800 <= ord(c) <= 0xDFFF for c in s)


def _resolve_bus_bin(explicit: str | None = None) -> str:
    if explicit is not None:
        if not explicit:
            raise BusError("--bus-bin cannot be empty")
        if _has_xml_unsafe_chars(explicit):
            raise BusError("--bus-bin cannot contain control characters")
        cand = _canonical_exe_path(explicit)
        s = str(cand)
        if _has_xml_unsafe_chars(s):
            raise BusError("--bus-bin resolved path cannot contain control characters")
        if not cand.is_file() or not os.access(cand, os.X_OK):
            raise BusError(f"bus executable not found or not executable: {cand}")
        return s
    candidates: list[str] = []
    # Prefer the current installation's own `bus` entry point (next to sys.executable or sys.argv[0]),
    # then fixed trusted install locations — never an arbitrary `bus` picked from caller PATH.
    exe_sibling = Path(sys.executable).parent / "bus"
    candidates.append(str(exe_sibling))
    argv0 = sys.argv[0] if sys.argv else ""
    if argv0 and Path(argv0).name == "bus":
        candidates.append(argv0)
    candidates += [
        str(oslayer.user_home() / ".local/bin/bus"),
        "/opt/homebrew/bin/bus",
        "/usr/local/bin/bus",
    ]
    for raw in candidates:
        if _has_xml_unsafe_chars(raw):
            continue
        full = _canonical_exe_path(raw)
        s = str(full)
        if not _has_xml_unsafe_chars(s) and full.is_file() and os.access(full, os.X_OK):
            return s
    raise BusError("could not find an executable `bus` binary; pass --bus-bin /full/path/to/bus")


def _ownership_only_info_plist_bytes() -> bytes:
    """Ownership marker without NSServices, used if extra files prevent deleting the bundle on uninstall."""
    return plistlib.dumps({
        "CFBundleDevelopmentRegion": "en_US",
        "CFBundleIdentifier": BUNDLE_ID,
        "CFBundleName": "Send to agent-bus",
        "CFBundleShortVersionString": "1.0",
    }, fmt=plistlib.FMT_XML)


def _atomic_write_bytes(dest: Path, raw: bytes) -> None:
    """Write via a sibling temp file and os.replace so hard links are never truncated in place."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.is_symlink():
        raise BusError(f"refusing to write through symlink: {dest}")
    fd, tmp_name = tempfile.mkstemp(dir=dest.parent, prefix=f".{dest.name}.")
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(raw)
        os.replace(tmp, dest)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


def _info_plist_bytes() -> bytes:
    # NSIconName + NSBackgroundColorName are required by macOS AppKit/Automator for a workflow in
    # ~/Library/Services to unlock FinderPreview ("Quick Actions" submenu); without them AppKit
    # classifies the workflow as a legacy Services-menu-only item.
    data = {
        "CFBundleDevelopmentRegion": "en_US",
        "CFBundleIdentifier": BUNDLE_ID,
        "CFBundleName": "Send to agent-bus",
        "CFBundleShortVersionString": "1.0",
        "NSServices": [
            {
                "NSBackgroundColorName": "background",
                "NSIconName": "NSActionTemplate",
                "NSMenuItem": {"default": MENU_TITLE},
                "NSMessage": "runWorkflowAsService",
                "NSRequiredContext": {"NSApplicationIdentifier": "com.apple.finder"},
                "NSSendFileTypes": ["public.item"],
            }
        ],
    }
    return plistlib.dumps(data, fmt=plistlib.FMT_XML)


def _jxa_workflow_source(bus_bin: str) -> str:
    """In-process Automator Run JavaScript action: streams NUL-delimited Finder paths over NSPipe directly
    to `bus macos finder-send --null-stdin` without spawning a shell or exposing paths in any argv."""
    exe_lit = json.dumps(bus_bin, ensure_ascii=True)
    return (
        'ObjC.import("Foundation");\n'
        'function run(input, parameters) {\n'
        '  var items = Array.isArray(input) ? input : (input ? [input] : []);\n'
        '  var buf = $.NSMutableData.alloc.init;\n'
        '  var nul = $.NSMutableData.dataWithLength(1);\n'
        '  for (var i = 0; i < items.length; i++) {\n'
        '    var item = items[i];\n'
        '    if (item !== null && item !== undefined) {\n'
        '      var s = item.toString();\n'
        '      if (s.length > 0) {\n'
        '        var d = $(s).dataUsingEncoding($.NSUTF8StringEncoding);\n'
        '        if (d && Number(d.length) > 0) {\n'
        '          buf.appendData(d);\n'
        '          buf.appendData(nul);\n'
        '        }\n'
        '      }\n'
        '    }\n'
        '  }\n'
        '  var task = $.NSTask.alloc.init;\n'
        f'  task.executableURL = $.NSURL.fileURLWithPath({exe_lit});\n'
        '  task.arguments = ["macos", "finder-send", "--null-stdin"];\n'
        '  var env = $.NSProcessInfo.processInfo.environment.mutableCopy;\n'
        '  var home = ObjC.unwrap(env.objectForKey("HOME")) || ObjC.unwrap($.NSHomeDirectory());\n'
        '  var curPath = ObjC.unwrap(env.objectForKey("PATH")) || "/usr/bin:/bin:/usr/sbin:/sbin";\n'
        '  env.setObjectForKey("/opt/homebrew/bin:/usr/local/bin:" + home + "/.local/bin:" + curPath, "PATH");\n'
        '  task.environment = env;\n'
        '  var inPipe = $.NSPipe.pipe;\n'
        '  task.standardInput = inPipe;\n'
        '  var nullFh = $.NSFileHandle.fileHandleWithNullDevice;\n'
        '  task.standardOutput = nullFh;\n'
        '  task.standardError = nullFh;\n'
        '  var err = Ref();\n'
        '  if (!task.launchAndReturnError(err)) {\n'
        '    throw new Error(ObjC.unwrap(err[0].localizedDescription));\n'
        '  }\n'
        '  var wh = inPipe.fileHandleForWriting;\n'
        '  try {\n'
        '    if (Number(buf.length) > 0) {\n'
        '      wh.writeData(buf);\n'
        '    }\n'
        '  } finally {\n'
        '    wh.closeFile;\n'
        '  }\n'
        '  task.waitUntilExit;\n'
        '  var status = Number(task.terminationStatus);\n'
        '  if (status !== 0) {\n'
        '    throw new Error("Send to agent-bus failed (exit " + status + ").");\n'
        '  }\n'
        '  return input;\n'
        '}\n'
    )


def _document_wflow_bytes(bus_bin: str) -> bytes:
    src = _jxa_workflow_source(bus_bin)
    data = {
        "AMApplicationBuild": "523",
        "AMApplicationVersion": "2.10",
        "AMDocumentVersion": "2",
        "actions": [
            {
                "action": {
                    "AMAccepts": {
                        "Container": "List",
                        "Optional": True,
                        "Types": ["com.apple.applescript.object"],
                    },
                    "AMActionVersion": "1.0",
                    "AMApplication": ["Automator"],
                    "AMParameterProperties": {
                        "source": {},
                    },
                    "AMProvides": {
                        "Container": "List",
                        "Types": ["com.apple.applescript.object"],
                    },
                    "ActionBundlePath": "/System/Library/Automator/Run JavaScript.action",
                    "ActionName": "Run JavaScript",
                    "ActionParameters": {
                        "source": src,
                    },
                    "BundleIdentifier": "com.apple.Automator.RunJavaScript",
                    "CFBundleVersion": "1.0",
                    "CanShowSelectedItemsWhenRun": False,
                    "CanShowWhenRun": False,
                    "Category": ["AMCategoryUtilities"],
                    "Class Name": "RunJavaScriptAction",
                    "InputUUID": INPUT_UUID,
                    "Keywords": ["Run", "JavaScript"],
                    "OutputUUID": OUTPUT_UUID,
                    "UUID": ACTION_UUID,
                    "UnlocalizedApplications": ["Automator"],
                    "arguments": {
                        "0": {
                            "default value": "function run(input, parameters) {\n\treturn input;\n}",
                            "name": "source",
                            "required": "0",
                            "type": "0",
                            "uuid": "0",
                        },
                    },
                }
            }
        ],
        "connectors": {},
        "workflowMetaData": {
            "applicationBundleID": "com.apple.finder",
            "applicationBundleIDsByPath": {"/System/Library/CoreServices/Finder.app": "com.apple.finder"},
            "applicationPath": "/System/Library/CoreServices/Finder.app",
            "applicationPaths": ["/System/Library/CoreServices/Finder.app"],
            "inputTypeIdentifier": "com.apple.Automator.fileSystemObject",
            "outputTypeIdentifier": "com.apple.Automator.nothing",
            "presentationMode": 15,
            "processesInput": False,
            "serviceApplicationBundleID": "com.apple.finder",
            "serviceApplicationPath": "/System/Library/CoreServices/Finder.app",
            "serviceInputTypeIdentifier": "com.apple.Automator.fileSystemObject",
            "serviceOutputTypeIdentifier": "com.apple.Automator.nothing",
            "serviceProcessesInput": False,
            "systemImageName": "NSActionTemplate",
            "useAutomaticInputType": False,
            "workflowTypeIdentifier": "com.apple.Automator.servicesMenu",
        },
    }
    return plistlib.dumps(data, fmt=plistlib.FMT_XML)


def workflow_path(services_dir: Path | None = None) -> Path:
    base = services_dir if services_dir is not None else (oslayer.user_home() / "Library/Services")
    return base / WORKFLOW_NAME


def _check_workflow_ownership(wf: Path) -> None:
    """Reject symlinks or an existing workflow bundle that does not belong to agent-bus."""
    if wf.is_symlink():
        raise BusError(f"refusing to modify symlink workflow path: {wf}")
    if not wf.exists():
        return
    if not wf.is_dir():
        raise BusError(f"{wf} exists and is not a workflow folder")
    contents = wf / "Contents"
    info = contents / "Info.plist"
    doc = contents / "document.wflow"
    for p in (contents, info, doc):
        if p.is_symlink():
            raise BusError(f"refusing to follow symlink inside workflow: {p}")
    if not info.is_file():
        raise BusError(f"{wf} already exists and is not an agent-bus Quick Action (missing Info.plist)")
    try:
        parsed = plistlib.loads(info.read_bytes())
    except (OSError, ValueError, plistlib.InvalidFileException, ExpatError) as e:
        raise BusError(f"cannot read {info}: {e}") from None
    if not isinstance(parsed, dict) or parsed.get("CFBundleIdentifier") != BUNDLE_ID:
        found = parsed.get("CFBundleIdentifier") if isinstance(parsed, dict) else None
        raise BusError(f"{wf} belongs to another workflow ({found!r}); refusing to overwrite or remove it")


def quick_action_status(services_dir: Path | None = None) -> dict:
    wf = workflow_path(services_dir)
    info = wf / "Contents/Info.plist"
    doc = wf / "Contents/document.wflow"
    owned = False
    has_service = False
    command = None
    if not wf.is_symlink() and not (wf / "Contents").is_symlink() and not info.is_symlink() and info.is_file():
        try:
            parsed_info = plistlib.loads(info.read_bytes())
            if isinstance(parsed_info, dict) and parsed_info.get("CFBundleIdentifier") == BUNDLE_ID:
                owned = True
                services = parsed_info.get("NSServices")
                if isinstance(services, list):
                    has_service = any(
                        isinstance(s, dict)
                        and s.get("NSMessage") == "runWorkflowAsService"
                        and bool(s.get("NSIconName"))
                        and bool(s.get("NSBackgroundColorName"))
                        for s in services
                    )
        except (OSError, ValueError, plistlib.InvalidFileException, ExpatError):
            owned = False
    if owned and has_service and not doc.is_symlink() and doc.is_file():
        try:
            parsed = plistlib.loads(doc.read_bytes())
            actions = parsed.get("actions") if isinstance(parsed, dict) else None
            first = actions[0] if isinstance(actions, list) and actions else None
            action = first.get("action") if isinstance(first, dict) else None
            bundle_id = action.get("BundleIdentifier") if isinstance(action, dict) else None
            params = action.get("ActionParameters") if isinstance(action, dict) else None
            raw_cmd = params.get("source") if isinstance(params, dict) else None
            if (bundle_id == "com.apple.Automator.RunJavaScript"
                    and isinstance(raw_cmd, str)
                    and '"finder-send"' in raw_cmd
                    and '"--null-stdin"' in raw_cmd):
                command = raw_cmd
        except (OSError, ValueError, plistlib.InvalidFileException, ExpatError, KeyError, IndexError, TypeError):
            command = None
    installed = owned and has_service and bool(command)
    return {
        "installed": installed,
        "path": str(wf),
        "menu_title": MENU_TITLE,
        "command": command,
    }


def plan_quick_action(action: str, services_dir: Path | None = None, bus_bin: str | None = None) -> dict:
    if sys.platform != "darwin" and services_dir is None:
        raise BusError("Finder Quick Actions are only supported on macOS")
    wf = workflow_path(services_dir)
    info = wf / "Contents/Info.plist"
    doc = wf / "Contents/document.wflow"
    if action == "status":
        return {"action": "status", "status": quick_action_status(services_dir)}
    if action == "install":
        _check_workflow_ownership(wf)
        exe = _resolve_bus_bin(bus_bin)
        return {
            "action": "install",
            "path": str(wf),
            "bus_bin": exe,
            "write": [str(info), str(doc)],
            "delete": [],
            "refresh": ["/System/Library/CoreServices/pbs", "-update"],
            "_bytes": {info: _info_plist_bytes(), doc: _document_wflow_bytes(exe)},
        }
    if action == "uninstall":
        _check_workflow_ownership(wf)
        return {
            "action": "uninstall",
            "path": str(wf),
            "write": [],
            "delete": [str(info), str(doc), str(wf / "Contents"), str(wf)],
            "refresh": ["/System/Library/CoreServices/pbs", "-update"],
        }
    raise BusError(f"unknown macos action: {action!r}")


_ACTIVATE_QUICK_ACTION_SCRIPT = """import ctypes, ctypes.util, sys, time
objc = ctypes.CDLL(ctypes.util.find_library("objc"))
ctypes.CDLL("/System/Library/Frameworks/Foundation.framework/Foundation")
ctypes.CDLL("/System/Library/Frameworks/AppKit.framework/AppKit")
ctypes.CDLL("/System/Library/Frameworks/Automator.framework/Automator")
libsystem = ctypes.CDLL("/usr/lib/libSystem.B.dylib")

objc.objc_getClass.argtypes = [ctypes.c_char_p]
objc.objc_getClass.restype = ctypes.c_void_p
objc.sel_registerName.argtypes = [ctypes.c_char_p]
objc.sel_registerName.restype = ctypes.c_void_p

msg0 = ctypes.CFUNCTYPE(ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p)(("objc_msgSend", objc))
msg1 = ctypes.CFUNCTYPE(ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p)(("objc_msgSend", objc))
msg1_d = ctypes.CFUNCTYPE(ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p, ctypes.c_double)(("objc_msgSend", objc))
msg2 = ctypes.CFUNCTYPE(None, ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p)(("objc_msgSend", objc))

done = []

@ctypes.CFUNCTYPE(None, ctypes.c_void_p, ctypes.c_void_p)
def _on_done(_blk, err_ptr):
    done.append(err_ptr)

class _BlockDesc(ctypes.Structure):
    _fields_ = [("reserved", ctypes.c_ulong), ("size", ctypes.c_ulong)]

class _BlockLit(ctypes.Structure):
    _fields_ = [("isa", ctypes.c_void_p), ("flags", ctypes.c_int), ("reserved", ctypes.c_int),
                ("invoke", ctypes.c_void_p), ("descriptor", ctypes.POINTER(_BlockDesc))]

ns_global_blk = ctypes.c_void_p.in_dll(libsystem, "_NSConcreteGlobalBlock")
desc = _BlockDesc(0, ctypes.sizeof(_BlockLit))
blk = _BlockLit(ctypes.addressof(ns_global_blk), 1 << 28, 0,
                ctypes.cast(_on_done, ctypes.c_void_p).value, ctypes.pointer(desc))

msg0(objc.objc_getClass(b"NSApplication"), objc.sel_registerName(b"sharedApplication"))
ns_str = msg1(objc.objc_getClass(b"NSString"), objc.sel_registerName(b"stringWithUTF8String:"),
              sys.argv[1].encode("utf-8"))
ns_url = msg1(objc.objc_getClass(b"NSURL"), objc.sel_registerName(b"fileURLWithPath:"), ns_str)
ctrl = msg0(objc.objc_getClass(b"AMServicesController"), objc.sel_registerName(b"sharedServicesController"))
if not ctrl or not ns_url:
    sys.exit(1)
msg2(ctrl, objc.sel_registerName(b"activateServiceAtURL:completionHandler:"), ns_url, ctypes.addressof(blk))
rl = msg0(objc.objc_getClass(b"NSRunLoop"), objc.sel_registerName(b"currentRunLoop"))
ns_date = objc.objc_getClass(b"NSDate")
sel_until = objc.sel_registerName(b"runUntilDate:")
sel_since = objc.sel_registerName(b"dateWithTimeIntervalSinceNow:")
deadline = time.monotonic() + 4.0
while not done and time.monotonic() < deadline:
    dt = msg1_d(ns_date, sel_since, 0.1)
    msg1(rl, sel_until, dt)
sys.exit(0 if (done and not done[0]) else 1)
"""


def _activate_finder_quick_action(wf: Path) -> bool:
    """Activate a newly installed Quick Action in Finder via Automator's AMServicesController."""
    if sys.platform != "darwin":
        return False
    try:
        return subprocess.run(
            [sys.executable, "-c", _ACTIVATE_QUICK_ACTION_SCRIPT, str(wf)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=6,
            check=False,
        ).returncode == 0
    except (OSError, subprocess.SubprocessError):
        return False


def apply_quick_action(plan: dict, refresh_services: bool = True) -> dict:
    act = plan["action"]
    if act == "status":
        return plan["status"]
    wf = Path(plan["path"])
    _check_workflow_ownership(wf)
    kept_extra = False
    if act == "install":
        contents = wf / "Contents"
        info = contents / "Info.plist"
        doc = contents / "document.wflow"
        wf_existed = wf.exists()
        contents_existed = contents.exists()
        prev_info = info.read_bytes() if info.is_file() and not info.is_symlink() else None
        prev_doc = doc.read_bytes() if doc.is_file() and not doc.is_symlink() else None
        doc_replaced = False
        try:
            # Stage and publish document.wflow before Info.plist so Finder never sees a registered
            # service pointing to a missing or stale workflow; roll back cleanly on any failure.
            _atomic_write_bytes(doc, plan["_bytes"][doc])
            doc_replaced = True
            _atomic_write_bytes(info, plan["_bytes"][info])
        except BaseException:
            if doc_replaced:
                try:
                    if prev_doc is not None:
                        _atomic_write_bytes(doc, prev_doc)
                    else:
                        doc.unlink(missing_ok=True)
                except OSError:
                    pass
            if prev_info is not None:
                try:
                    _atomic_write_bytes(info, prev_info)
                except OSError:
                    pass
            else:
                try:
                    info.unlink(missing_ok=True)
                except OSError:
                    pass
            if not contents_existed:
                try:
                    contents.rmdir()
                except OSError:
                    pass
            if not wf_existed:
                try:
                    wf.rmdir()
                except OSError:
                    pass
            raise
    elif act == "uninstall":
        contents = wf / "Contents"
        doc = contents / "document.wflow"
        info = contents / "Info.plist"
        if doc.is_symlink():
            raise BusError(f"refusing to remove symlink: {doc}")
        doc.unlink(missing_ok=True)
        # Clean Finder metadata (.DS_Store) if present; if other extra files remain, keep ownership
        # marker without NSServices so Finder unregisters the Quick Action and reinstall still works.
        for base in (contents, wf):
            ds = base / ".DS_Store"
            if not ds.is_symlink() and ds.is_file():
                ds.unlink(missing_ok=True)
        extra_in_contents = contents.is_dir() and any(e.name != "Info.plist" for e in contents.iterdir())
        extra_in_wf = wf.is_dir() and any(e.name != "Contents" for e in wf.iterdir())
        if extra_in_contents or extra_in_wf:
            kept_extra = True
            if info.exists():
                _atomic_write_bytes(info, _ownership_only_info_plist_bytes())
        else:
            if info.is_symlink():
                raise BusError(f"refusing to remove symlink: {info}")
            info.unlink(missing_ok=True)
            for d in (contents, wf):
                try:
                    if not d.is_symlink() and d.is_dir():
                        d.rmdir()
                except OSError:
                    kept_extra = True
    refreshed = False
    activated = False
    if refresh_services and sys.platform == "darwin":
        pbs = Path("/System/Library/CoreServices/pbs")
        if pbs.is_file():
            try:
                r = subprocess.run([str(pbs), "-update"], capture_output=True, text=True, timeout=15, check=False)
                refreshed = r.returncode == 0
            except (OSError, subprocess.SubprocessError):
                refreshed = False
        if act == "install":
            activated = _activate_finder_quick_action(wf)
    res = {"ok": True, "path": plan["path"], "refreshed": refreshed}
    if act == "install" and refresh_services and sys.platform == "darwin":
        res["activated"] = activated
    if kept_extra:
        res["kept_extra_files"] = True
    return res

"""Fault check for the review fixes (DESIGN.md 7.6, 7.7, 7.8, 7.13), the platform fixes (7.9), the Windows layer (10)
and phase 0 (7.14, 7.15, 7.16).

Sections 7.6–7.9. For each fix: put the old behavior back in the source, run the tests for that fix, then restore the file.
Each row must report CAUGHT (its tests fail with the fault). Run from anywhere: uv run python tools/fault_check.py

Bytecode writes are off: two faults of the same size in the same second would otherwise reuse an older .pyc.
"""
import shutil, subprocess, sys
from pathlib import Path
ROOT = Path(__file__).resolve().parent.parent
NULL = '__import__("contextlib").nullcontext()'
F = [
 ("1 update conditional", "agent_bus/store.py", "        if cur.rowcount != 1:\n            if new:", "        if False:\n            if new:", "test_1_update_loses"),
 ("1 cancel conditional", "agent_bus/store.py", "\" WHERE id=? AND state=?\", (note, now, now, int(task_id), t[\"state\"]))\n        if cur.rowcount != 1:", "\" WHERE id=? AND state=?\", (note, now, now, int(task_id), t[\"state\"]))\n        if False:", "test_1_cancel_loses"),
 ("1 read not in tx (ops + store)", [("agent_bus/ops.py", "    with bus.tx():  # the state change and the notice row commit together", f"    with {NULL}:"),
                                     ("agent_bus/store.py", "        with self.tx():\n            return self._update_task(", f"        with {NULL}:\n            return self._update_task(")], "test_1_ops_read_is_locked"),
 ("2 orphan conditional", "agent_bus/sweep.py", "cur.rowcount != 1:\n                continue  # the worker", "False:\n                continue  # the worker", "test_2_orphan"),
 ("2 queue expiry conditional", "agent_bus/sweep.py", "cur.rowcount != 1:\n                continue  # claimed meanwhile", "False:\n                continue  # claimed meanwhile", "test_2_queue_expiry"),
 ("2 bounce conditional", "agent_bus/sweep.py", "cur.rowcount != 1:\n                continue  # acked or", "False:\n                continue  # acked or", "test_2_bounce"),
 ("3 hard limit any liveness", "agent_bus/sweep.py", "(alive is None and now - t[\"lease_until\"] > s.orphan_hard)", "(now - t[\"lease_until\"] > s.orphan_hard)", "test_3_"),
 ("4 no start recovery", "agent_bus/sweep.py", "        events = start_ready(bus)", "        events = []", "test_4_"),
 ("5 read/ack not in tx", "agent_bus/ops.py", "    with bus.tx():\n        t = bus.task(task_id)", f"    with {NULL}:\n        t = bus.task(task_id)", "test_5_"),
 ("6 wake not reserved", "agent_bus/store.py", "WHERE id=? AND state='queued' AND woken_at IS NULL", "WHERE id=? AND state='queued'", "test_6_"),
 ("7 notice not cut", "agent_bus/delivery.py", "        text = text[:MAX_MESSAGE_CHARS - len(CUT_MARK)] + CUT_MARK", "        pass", "test_7_full_length_cancel"),
 ("7 ops note not cut", "agent_bus/ops.py", "                short = note if len(note) <= room else note[:room] + CUT_MARK", "                short = note", "test_7_full_length_note"),
 ("7 title not limited", "agent_bus/store.py", "        if len(title.strip()) > MAX_TITLE_CHARS:", "        if False:", "test_7_long_title"),
 ("8 retry not claimed", "agent_bus/store.py", "                                  \" AND attempts=? AND updated_at=?\", (now, m[\"id\"], m[\"attempts\"], m[\"updated_at\"]))\n        return cur.rowcount == 1", "                                  \" AND attempts=? AND updated_at=?\", (now, m[\"id\"], m[\"attempts\"], m[\"updated_at\"]))\n        return True", "test_8_"),
 ("9 bus sweep skips lock", "agent_bus/cli.py", "acts = run_sweep(b, deliver=deliver, dry_run=a.dry_run)", "acts = __import__('agent_bus.sweep').sweep.sweep(b, deliver=deliver, dry_run=a.dry_run)", "test_9_"),
 ("9 lock never busy", "agent_bus/store.py", "            if row is not None and row[\"until\"] >= now and row[\"owner\"] != owner:", "            if False:", "test_9_"),
 ("10 lock not renewed", "agent_bus/store.py", "\"UPDATE locks SET until=? WHERE", "\"UPDATE locks SET until=until+0*? WHERE", "test_10_lock_renewed"),
 ("10 no gate", "agent_bus/sweep.py", "return sweep(bus, gate=lambda: bus.lock_renew(LOCK, owner), **kw)", "return sweep(bus, gate=None, **kw)", "test_10_sweep_that_lost"),
 ("11 token deleted early", "agent_bus/sweep.py", "\"SELECT 1 FROM tasks WHERE owner=? AND state IN", "\"SELECT 1 FROM tasks WHERE 0 AND owner=? AND state IN", "test_11_"),
 ("12 archive no guard", "agent_bus/sweep.py", "\" AND j.value = ? LIMIT 1\"", "\" AND 0 AND j.value = ? LIMIT 1\"", "test_12_"),
 ("13 migration no tx", "agent_bus/store.py", "        with self.tx():\n            cols = self._columns()", f"        with {NULL}:\n            cols = self._columns()", "test_13_"),
 ("14 agy target unchecked", "agent_bus/address.py", "\"agy\": re.compile(r\"[A-Za-z0-9][A-Za-z0-9_-]{0,127}\")", "\"agy\": re.compile(r\".+\")", "test_14_bad"),
 ("14 liveness error stops sweep", "agent_bus/sweep.py", "except Exception as e:  # one bad record", "except ZeroDivisionError as e:  # one bad record", "test_14_liveness_error"),
 ("15 timer env not passed", "agent_bus/timer.py", "PASS_ENV = (\"AGENT_BUS_DIR\", \"CLAUDE_CONFIG_DIR\", \"CODEX_HOME\")", "PASS_ENV = (\"AGENT_BUS_DIR\",)", "test_15_"),
 ("16 timer only claims", "agent_bus/mcp_server.py", "maybe_sweep(bus, deliver=self.deliver)", "__import__('agent_bus.sweep').sweep.claim_sweep(bus)", "test_mcp_timer_sweeps"),
 ("a1 attempt not counted at claim", "agent_bus/store.py", "attempts=attempts+1 WHERE id=? AND state='queued'", "attempts=attempts WHERE id=? AND state='queued'", "test_a1_"),
 ("a2 claim+ack not in tx", "agent_bus/store.py", "        with self.tx():\n            return self._claim_task(", f"        with {NULL}:\n            return self._claim_task(", "test_a2_"),
 ("a3 create check not in tx", "agent_bus/store.py", "        with self.tx():\n            return self._create_task(", f"        with {NULL}:\n            return self._create_task(", "test_a3_archive"),
 ("a3 update+notice not in tx", "agent_bus/ops.py", "    with bus.tx():  # the state change and the notice row commit together", f"    with {NULL}:", "test_a3_update_and_notice"),
 ("a4 retry_after not checked", "agent_bus/store.py", "            if getattr(self, k) < MIN_RETRY_AFTER:", "            if False:", "test_a4_"),
 ("a4 retry_after default 60", "agent_bus/store.py", "    retry_after: float = 120", "    retry_after: float = 60", "test_a4_"),
 ("a5 orphan ignores lease", "agent_bus/sweep.py", " AND lease_until=?\", (now, now, t[\"id\"], t[\"state\"], t[\"lease_until\"])", " AND ?=?\", (now, now, t[\"id\"], t[\"state\"], 1, 1)", "test_a5_"),
 ("a6 list mine not in tx", "agent_bus/ops.py", "    with bus.tx():  # the read and the ack are one transaction (as in read_task)", f"    with {NULL}:", "test_a6_"),
 ("a7 tmp name pid only", "agent_bus/store.py", "return f\".{name}.tmp{os.getpid()}.{threading.get_ident()}.{uuid.uuid4().hex[:8]}\"", "return f\".{name}.tmp{os.getpid()}\"", "test_a7_"),
 ("a8 plain list takes lock", "agent_bus/ops.py", "        return bus.list_tasks(state)\n", "        with bus.tx():\n            return bus.list_tasks(state)\n", "test_a8_"),
 ("c1 save error = failed send", "agent_bus/delivery.py", "        except sqlite3.OperationalError as e:  # the lock wait ran out\n            err = e", "        except sqlite3.OperationalError as e:  # the lock wait ran out\n            bus.mark_failed_attempt(m[\"id\"], str(e))\n            err = e\n            break", "test_c1_"),
 ("c2 attempt time before wait", "agent_bus/store.py", "        with self.tx():\n            now = self.now()  # after BEGIN IMMEDIATE, which can wait: the time", "        now = self.now()\n        with self.tx():\n            pass  # after BEGIN IMMEDIATE, which can wait: the time", "test_c2_attempt"),
 ("c2 renew time before wait", "agent_bus/store.py", "        with self.tx():\n            now = self.now()  # after the wait for the write lock", "        now = self.now()\n        with self.tx():\n            pass  # after the wait for the write lock", "test_c2_lock_renewal"),
 ("c2 minimum without lock wait", "agent_bus/store.py", "MIN_RETRY_AFTER = DELIVERY_TIMEOUT + BUSY_TIMEOUT + 10", "MIN_RETRY_AFTER = DELIVERY_TIMEOUT + 1", "test_c2_retry_after"),
 ("c3 sqlite error ends server", "agent_bus/mcp_server.py", "            except sqlite3.Error as e:  # for example", "            except ZeroDivisionError as e:  # for example", "test_c3_"),
 ("c4 one fixed report name", "agent_bus/store.py", "new = self.task_dir(task_id) / f\"report-{uuid.uuid4().hex[:12]}.md\"", "new = self.task_dir(task_id) / \"report-fixed.md\"", "test_c4_rollback"),
 ("c4 no rollback cleanup", "agent_bus/store.py", "rollback=lambda: new.unlink(missing_ok=True))", "rollback=None)", "test_c4_rollback"),
 ("c4 old report kept", "agent_bus/store.py", "commit=lambda: self._drop_report(task_id, old_path)", "commit=None", "test_c4_new_report"),
 ("c5 rotate not tolerant", "agent_bus/sweep.py", "    except FileNotFoundError:\n        pass", "    except ZeroDivisionError:\n        pass", "test_c5_log"),
 ("c5 tmp cleanup not tolerant", "agent_bus/sweep.py", "        except FileNotFoundError:  # another sweep", "        except ZeroDivisionError:  # another sweep", "test_c5_tmp"),
 ("l1 tasks mode not set", "agent_bus/store.py", "        oslayer.private_dir(self.root / \"tasks\")", "        pass", "test_l1_bus"),
 # Both lines: under a default ACL, the open mode 0o600 alone sets the ACL mask to --- (fchmod alone is an equivalent fault).
 ("l1 agy token mode not set", [("agent_bus/oslayer/posix.py", "os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)", "os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o666)"),
                                ("agent_bus/oslayer/posix.py", "        os.fchmod(fd, 0o600)  # before", "        pass  # before")], "test_l1_agy"),
 ("cap vars not checked", "agent_bus/adapters/agy.py", "    if missing:\n        raise BusError(f\"{', '.join(missing)} not set", "    if False:\n        raise BusError(f\"{', '.join(missing)} not set", "test_cap2_missing"),
 ("cap conv not checked", "agent_bus/adapters/agy.py", "    f = agy_token_file(root, conv)  # checks", "    f = Path(root) / \"agy\" / f\"{conv}.env\"  # checks", "test_cap2_bad"),
 ("cap any parent", "agent_bus/adapters/agy.py", "    if agy_pid is None:\n        raise BusError(\"no agy parent", "    if False:\n        raise BusError(\"no agy parent", "test_cap2_no_agy"),
 ("cap token in result", "agent_bus/adapters/agy.py", "    return {\"conversation\": conv, \"address\": f\"agy:{conv}\",", "    return {\"token\": env[\"ANTIGRAVITY_CSRF_TOKEN\"], \"conversation\": conv, \"address\": f\"agy:{conv}\",", "test_cap1_result or test_cap3_cli_prints"),
 ("cap file not private (open + fchmod)", [("agent_bus/oslayer/posix.py", "os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)", "os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)"),
                                           ("agent_bus/oslayer/posix.py", "        os.fchmod(fd, 0o600)  # before", "        pass  # before")], "test_cap1_writes"),
 ("l4 timer PATH no fallback", "agent_bus/timer.py", "    found = (oslayer.which(n) for n", "    found = (__import__('shutil').which(n) or n for n", "test_l4_"),
 ("l2 procStart not compared", "agent_bus/adapters/claude.py", "    return \" \".join(str(want).split()) == \" \".join(now.split())", "    return True", "test_l2_stale"),
 ("l2 compare not space tolerant", "agent_bus/adapters/claude.py", "    return \" \".join(str(want).split()) == \" \".join(now.split())", "    return str(want) == now", "test_l2_start_compare"),
 ("l2 darwin wrong sysctl", "agent_bus/oslayer/posix.py", "(1, 14, 1, int(pid))", "(1, 14, 0, int(pid))", "test_l2_darwin_start_from"),
 ("l2 darwin local time", "agent_bus/oslayer/posix.py", "time.asctime(time.gmtime(sec))", "time.asctime(time.localtime(sec))", "test_l2_darwin_start_from"),
 ("l2 identity skips start check", "agent_bus/adapters/claude.py", "return e.get(\"name\") if isinstance(e, dict) and entry_alive(e) else None", "return e.get(\"name\") if isinstance(e, dict) else None", "test_l2_identity"),
 ("l2 start field wrong", "agent_bus/oslayer/posix.py", ".split()[19]", ".split()[20]", "test_l2_proc_start"),
 ("l2 comm not skipped", "agent_bus/oslayer/posix.py", "stat[stat.rindex(\")\") + 2:]", "stat[stat.index(\")\") + 2:]", "test_l2_proc_start"),
 # Windows (DESIGN.md 10): the tests run agent_bus/oslayer/windows.py with a fake kernel32.
 ("w2 cli no guard", "agent_bus/cli.py", "    check_platform()\n    sys.exit(run())", "    sys.exit(run())", "test_platform_check_exits"),
 ("w2 mcp no guard", "agent_bus/mcp_server.py", "    check_platform()\n    a = parse_args(argv)", "    a = parse_args(argv)", "test_platform_check_exits"),
 ("w2 check never exits", "agent_bus/oslayer/__init__.py", "    if why:\n        raise SystemExit(why)", "    if False:\n        raise SystemExit(why)", "test_platform_check_exits"),
 ("w2 stdio not utf-8", "agent_bus/oslayer/__init__.py", "        raise SystemExit(why)\n    utf8_stdio()", "        raise SystemExit(why)", "test_platform_check_sets"),
 ("w3 ended process alive", "agent_bus/oslayer/windows.py", "return k.WaitForSingleObject(h, 0) == WAIT_TIMEOUT", "return True", "test_win_pid_alive"),
 ("w3 elevated not checked", "agent_bus/oslayer/windows.py", "and code.value == STILL_ACTIVE", "and False", "test_win_pid_alive_elevated"),
 ("w3 other user alive", "agent_bus/oslayer/windows.py", "    if last_error() != ERROR_ACCESS_DENIED:\n        return False  # no such process\n", "    if last_error() == ERROR_ACCESS_DENIED:\n        return True\n", "test_win_pid_alive"),
 ("w3 handle leak", "agent_bus/oslayer/windows.py", "        return str(t[0].value)\n    finally:\n        k.CloseHandle(h)", "        return str(t[0].value)\n    finally:\n        pass", "test_win_proc_start"),
 ("w4 chain keeps .exe", "agent_bus/oslayer/windows.py", "return n[:-4] if n.endswith(\".exe\") else n", "return n", "test_win_parent_chain or test_win_identity"),
 ("w4 chain bound lost", "agent_bus/oslayer/windows.py", "        if start is not None:  # an unreadable", "        if True:  # an unreadable", "test_win_parent_chain_bound"),
 ("w4 chain no reuse check", "agent_bus/oslayer/windows.py", "if prev is not None and start is not None and start > prev:", "if False:", "test_win_parent_chain_stops"),
 ("w5 pipe short write", "agent_bus/oslayer/windows.py", "            rest = rest[n.value:]", "            rest = b\"\"", "test_win_pipe_post"),
 ("w5 pipe zero write loops", "agent_bus/oslayer/windows.py", "            if not n.value:  # never loop", "            if False:  # never loop", "test_win_pipe_zero"),
 ("w5 pipe busy not tried", "agent_bus/oslayer/windows.py", "if err != ERROR_PIPE_BUSY or left <= 0:", "if True:", "test_win_pipe_busy"),
 ("w5 claude not via layer", "agent_bus/adapters/claude.py", "    oslayer.post_local(sock,", "    __import__(\"agent_bus.oslayer.posix\").oslayer.posix.post_local(sock,", "test_win_claude_send"),
 ("w6 shim started", "agent_bus/oslayer/windows.py", "    if not path.lower().endswith((\".cmd\", \".bat\", \".ps1\")):", "    if True:", "test_win_command or test_win_codex_send"),
 ("w6 node shim started", "agent_bus/oslayer/windows.py", "    if node.lower().endswith((\".cmd\", \".bat\", \".ps1\")):  # a version", "    if False:  # a version", "test_win_command_refuses_node"),
 ("w6 codex not via layer", "agent_bus/adapters/codex.py", "oslayer.command(\"codex\", oslayer.which) + [\"queue\"", "[oslayer.which(\"codex\")] + [\"queue\"", "test_win_codex_send"),
 ("w7 no acl on top dir", "agent_bus/oslayer/windows.py", "    if not top or mark.exists():\n        return", "    if True:\n        return", "test_win_private_dir_sets or test_win_bus_dir_acl"),
 ("w7 old dir keeps acl", "agent_bus/oslayer/windows.py", "    if not top or mark.exists():\n        return", "    if not top or mark.exists() or Path(path).exists():\n        return", "test_win_private_dir_sets or test_win_bus_dir_acl"),
 ("w7 acl on every start", "agent_bus/oslayer/windows.py", "    mark.write_text(\"icacls", "    str(\"icacls", "test_win_bus_dir_acl"),
 ("w7 icacls error ignored", "agent_bus/oslayer/windows.py", "    if r.returncode:\n        raise OSError(f\"icacls", "    if False:\n        raise OSError(f\"icacls", "test_win_private_dir_failure"),
 ("w8 replace no retry", "agent_bus/oslayer/windows.py", "REPLACE_TRIES, REPLACE_WAIT = 40, 0.025", "REPLACE_TRIES, REPLACE_WAIT = 1, 0.025", "test_win_replace"),
 ("w8 sweep delete in use", "agent_bus/sweep.py", "        path.unlink(missing_ok=True)\n    except PermissionError:", "        path.unlink(missing_ok=True)\n    except ZeroDivisionError:", "test_sweep_unlink_in_use"),
 ("w8 rotate in use", "agent_bus/sweep.py", "    except PermissionError:  # Windows: a writer kept", "    except ZeroDivisionError:  # Windows: a writer kept", "test_sweep_rotate_in_use"),
 ("w4 agy START ignored", "agent_bus/adapters/agy.py", "return not want or now is None or want == now", "return True", "test_win_identity_and_agy_capture"),
 ("w5 key exact path only", "agent_bus/adapters/claude.py", "for p in dict.fromkeys((sock, sock.lower()))]", "for p in (sock,)]", "test_win_claude_send"),
 ("r1 rename not seen", "agent_bus/mcp_server.py", "            if name and f\"claude:{name}\" != self.detected:", "            if False:", "test_r1_"),
 ("r2 missing argument unnamed", "agent_bus/mcp_server.py", "msg = f\"missing argument {e}: see the tool's input schema\" if isinstance(e, MissingArgument) else str(e)", "msg = str(e)", "test_r2_missing"),
 ("r2 any KeyError an argument", "agent_bus/mcp_server.py", "if isinstance(e, MissingArgument) else str(e)", "if isinstance(e, KeyError) else str(e)", "test_r2_other"),
 ("r3 late session file", "agent_bus/mcp_server.py", "        if self.agent == \"claude\" and not self.claude_pid:", "        if False:", "test_r3_session_file_after"),
 ("r3 claude:None", "agent_bus/adapters/claude.py", "    return f\"claude:{name}\" if name else None", "    return f\"claude:{name}\" if pid else None", "test_r3_session_file_gone"),
 ("w9 device part allowed", "agent_bus/address.py", "    if DEVICE_SEP in head:", "    if False:", "test_address_device_part"),
 ("p1 pointer off", "agent_bus/delivery.py", "    if adapter.ARGV_TEXT and bus.settings.argv_text == \"pointer\":", "    if False:", "test_p1_pointer or test_p2_task or test_p3_retry"),
 ("p1 message id not passed", "agent_bus/delivery.py", "deliver_raw(bus, r, b, s, msg_id=m[\"id\"], task_id=m[\"task_id\"])", "deliver_raw(bus, r, b, s, msg_id=None, task_id=m[\"task_id\"])", "test_p1_pointer"),
 ("p1 pointer only read+ack", "agent_bus/delivery.py", "then do what it asks (a new task: follow its steps to the end) and bus_ack it.", "then bus_ack it.", "test_p1_pointer"),
 ("p4 any argv_text accepted", "agent_bus/store.py", "        if self.argv_text not in (\"pointer\", \"full\"):", "        if False:", "test_p4_"),
 ("p4 default full", "agent_bus/store.py", "    argv_text: str = \"pointer\"", "    argv_text: str = \"full\"", "test_p4_"),
 ("s1 no silent notice", "agent_bus/sweep.py", 'if t["state"] in ("claimed", "running") and t["silent_at"] != t["lease_until"]:', "if False:", "test_s1_"),
 ("s1 notice every sweep", [("agent_bus/sweep.py", ' and t["silent_at"] != t["lease_until"]:', ":"),
                            ("agent_bus/sweep.py", '                                     " AND (silent_at IS NULL OR silent_at != lease_until)",\n', "")], "test_s1_alive"),
 ("s1 one notice ever", [("agent_bus/sweep.py", 't["silent_at"] != t["lease_until"]:', 't["silent_at"] is None:'),
                         ("agent_bus/sweep.py", '" AND (silent_at IS NULL OR silent_at != lease_until)"', '" AND silent_at IS NULL"')], "test_s1_new_lease"),
 ("s2 blocked is silent", "agent_bus/sweep.py", 'if t["state"] in ("claimed", "running") and t["silent_at"]', 'if t["state"] in ACTIVE_TASK_STATES and t["silent_at"]', "test_s2_"),
 ("s5 dry run writes", "agent_bus/sweep.py", '                if dry_run:\n                    actions.append(("silent", t["id"]))\n                    continue\n', "", "test_s5_"),
 ("s6 no race guard", "agent_bus/sweep.py", "SET silent_at=lease_until WHERE id=? AND state=? AND lease_until=?", "SET silent_at=lease_until WHERE id=? AND state=? AND ?>0", "test_s6_"),
 ("h1 never denies", "agent_bus/hooks.py", "    if not tasks:\n        return None\n    t = tasks[0]", "    return None\n    t = tasks[0]", "test_h1_pretool_denies or test_h3_cli_pretool"),
 ("h1 denies with no task", "agent_bus/hooks.py", "    if not tasks:\n        return None\n    t = tasks[0]", '    if not tasks:\n        tasks = [{"id": 0, "creator": "x"}]\n    t = tasks[0]', "test_h1_pretool_allows"),
 ("h1 any tool", [("agent_bus/hooks.py", '    if data.get("tool_name") not in ASK_TOOLS:\n        return None\n    address = address or', "    if False:\n        return None\n    address = address or"),
                  ("agent_bus/hooks.py", '    if data.get("tool_name") not in ASK_TOOLS:\n        return None\n    return session_address', "    if False:\n        return None\n    return session_address")],
  "test_h1_pretool_ignores or test_h8_hook_opens_no_bus"),
 ("h1 any session", "agent_bus/hooks.py", 'lambda e: e.get("sessionId") == session_id and e.get("name")', 'lambda e: e.get("name")', "test_h1_pretool_ignores or test_h2_stop_ignores"),
 ("h4 ended session", "agent_bus/adapters/claude.py", ' and entry_alive(e):', ":", "test_h4_"),
 ("h2 blocked again", "agent_bus/hooks.py", 'question_tasks(bus.owned_tasks(address, ("claimed", "running")), text)\n', 'question_tasks(bus.owned_tasks(address, ("claimed", "running", "blocked")), text)\n', "test_h2_stop_ignores"),
 ("h2 note keeps the start", "agent_bus/hooks.py", "note = AUTO_PREFIX + (text if len(text) <= room else CUT + text[-room:])", "note = AUTO_PREFIX + (text if len(text) <= room else text[:room] + CUT)", "test_h2_stop_long"),
 ("h2 note not cut", "agent_bus/hooks.py", "note = AUTO_PREFIX + (text if len(text) <= room else CUT + text[-room:])", "note = AUTO_PREFIX + text", "test_h2_stop_long"),
 ("h2 tool result ends turn", "agent_bus/hooks.py", 'p.get("type") != "tool_result" for p', "True for p", "test_h8_question_before_a_tool_result"),
 ("h5 any turn end blocks", "agent_bus/hooks.py", "    if not asks(text):\n        return None\n", "", "test_h5_stop_no_question"),
 ("h5 whole text searched", "agent_bus/hooks.py", 'tail = NOT_PROSE.sub(" ", text)[-QUESTION_TAIL:]', 'tail = NOT_PROSE.sub(" ", text)', "test_h5_question_mark_in_url"),
 ("h5 code and url count", "agent_bus/hooks.py", 'tail = NOT_PROSE.sub(" ", text)[-QUESTION_TAIL:]', "tail = text[-QUESTION_TAIL:]", "test_h5_question_mark_in_url or test_h8_fenced"),
 ("h5 text from earlier turn", "agent_bus/hooks.py", '        if turn_start(rec):\n            return ""\n', "", "test_h5_question_in_earlier"),
 ("h6 input text ignored", "agent_bus/hooks.py", "text = given if isinstance(given, str) and given.strip() else last_text(", "text = last_text(", "test_h6_stop_uses"),
 ("h6 background ignored", "agent_bus/hooks.py", '    if data.get("background_tasks"):', "    if False:", "test_h6_stop_with_background"),
 ("h6 background always skips", "agent_bus/hooks.py", '    if data.get("background_tasks"):', '    if "background_tasks" in data:', "test_h6_stop_with_background"),
 ("h7 snapshot not checked", "agent_bus/hooks.py", ', if_updated_at=t["updated_at"])', ")", "test_h7_stop_does_not"),
 ("h7 store ignores snapshot", "agent_bus/store.py", 'if if_updated_at is not None and t["updated_at"] != if_updated_at:', "if False:", "test_h7_stop_does_not"),
 ("h7 url eats ?", "agent_bus/hooks.py", "https?://\\S+?(?=[?？.,!)\\]]*(?:\\s|$))", "https?://\\S+", "test_h7_question_after_url"),
 ("h8 fence not removed", "agent_bus/hooks.py", 'r"(?s:```.*?(?:```|\\Z))|`[^`\\n]*`', 'r"`[^`\\n]*`', "test_h8_fenced"),
 ("h8 open fence kept", "agent_bus/hooks.py", "(?s:```.*?(?:```|\\Z))", "(?s:```.*?```)", "test_h8_fenced"),
 ("h8 blocked task named first", "agent_bus/store.py", "ORDER BY CASE state WHEN 'blocked' THEN 1 ELSE 0 END, id", "ORDER BY id", "test_h8_pretool_prefers"),
 ("h8 registry non-object", "agent_bus/adapters/claude.py", "        if not isinstance(e, dict):\n            continue\n", "", "test_h8_non_object"),
 ("h8 transcript non-object", "agent_bus/hooks.py", "                if isinstance(rec, dict):\n                    out.append(rec)", "                out.append(rec)", "test_h8_non_object"),
 ("h8 stop opens bus early", "agent_bus/hooks.py", "            plan = stop_plan(data)\n            if plan:\n                b = b or Bus()", "            b = b or Bus()\n            plan = stop_plan(data)\n            if plan:", "test_h8_hook_opens_no_bus"),
 ("h8 pretool opens bus early", "agent_bus/hooks.py", "            address = pretool_address(data)\n            if address:\n                b = b or Bus()", "            b = b or Bus()\n            address = pretool_address(data)\n            if address:", "test_h8_hook_opens_no_bus"),
 ("h3 hook can raise", "agent_bus/hooks.py", "    except Exception as e:  # never break the session", "    except ZeroDivisionError as e:  # never break the session", "test_h3_"),
 ("r4 header in the limit", "agent_bus/delivery.py", "limit=MAX_MESSAGE_CHARS + len(head))", "limit=MAX_MESSAGE_CHARS)", "test_r4_"),
 ("r5 no bus ack", "agent_bus/cli.py", "        elif a.cmd == \"ack\":\n", "        elif False:\n", "test_r5_"),
 ("r6 agy START unchecked", "agent_bus/adapters/agy.py", "if vals.get(\"PID\") in pids and token_alive(vals):", "if vals.get(\"PID\") in pids:", "test_r6_"),
 ("h9 stop blocks every task", "agent_bus/hooks.py", "    tasks = question_tasks(bus.owned_tasks(address, (\"claimed\", \"running\")), text)", "    tasks = bus.owned_tasks(address, (\"claimed\", \"running\"))", "test_h9_"),
 ("h9 named ids ignored", "agent_bus/hooks.py", "    return named or [max(", "    return [max(", "test_h9_stop_blocks_only_the_named"),
 ("p0 call sweeps with timer", "agent_bus/mcp_server.py", "        if self.timer_thread is None or not self.timer_thread.is_alive():", "        if True:", "test_p0_no_sweep_in_call"),
 ("p0 no call sweep without timer", "agent_bus/mcp_server.py", "        if self.timer_thread is None or not self.timer_thread.is_alive():", "        if False:", "test_p0_no_sweep_in_call"),
 ("p0 timer waits first", "agent_bus/mcp_server.py", "                while True:\n                    try:", "                while not self.stop.wait(settings.sweep_every):\n                    try:", "test_p0_timer_sweeps_at_start"),
 ("p0 agent parsed at import", "agent_bus/mcp_server.py", "class MissingArgument(KeyError):", "AGENT = sys.argv[sys.argv.index(\"--agent\") + 1] if \"--agent\" in sys.argv else \"unknown\"\n\n\nclass MissingArgument(KeyError):", "test_p0_agent_read_in_main"),
 ("p0 main drops agent", "agent_bus/mcp_server.py", "    Server(agent=a.agent, timer=", "    Server(timer=", "test_p0_main_passes_agent"),
 ("p0 any agent name", "agent_bus/mcp_server.py", "choices=(\"claude\", \"codex\", \"agy\"), default=", "default=", "test_p0_agent_read_in_main"),
 ("p0 settings not checked", "agent_bus/store.py", "            if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v) or v <= 0:", "            if False:", "test_p0_bad_settings"),
 ("p0 type from default", "agent_bus/store.py", "                want = types[k]", "                want = type(getattr(s, k))", "test_p0_good_settings"),
 ("p0 float rounded to int", "agent_bus/store.py", "isinstance(v, bool) or (want is int and isinstance(v, float) and not v.is_integer())", "isinstance(v, bool)", "test_p0_bad_settings"),
 ("p0 create_task two transactions", "agent_bus/ops.py", "    with bus.tx():  # the insert and the start commit together", f"    with {NULL}:  # the insert and the start commit together", "test_p0_create_task_failure"),
 ("p0 wake sent inside the tx", "agent_bus/ops.py", "            ev = _start(bus, t)\n", "            ev = _start(bus, t)\n            attempt(bus, ev[2], deliver) if ev and ev[2] else None\n", "test_p0_create_task_delivers_after"),
 ("old: claim always wins", "agent_bus/sweep.py", "    return cur.rowcount == 1\n\n\ndef run_sweep", "    return True\n\n\ndef run_sweep", "test_claim"),
 ("svc cli inbox raw rows", "agent_bus/cli.py", "out(ops.inbox(b, a.who))", "out(b.inbox(a.who))", "test_svc_cli_and_mcp"),
 ("svc mcp inbox own fields", "agent_bus/mcp_server.py", "return ops.inbox(b, me)", "return [{k: m[k] for k in (\"id\", \"sender\", \"task_id\", \"body\", \"state\")} for m in b.inbox(me)]", "test_svc_cli_and_mcp"),
 ("svc mcp send full row", "agent_bus/mcp_server.py", "return ops.send_message(b, me, args[\"to\"], args[\"text\"], task_id=args.get(\"task_id\"), deliver=d)", "return __import__(\"agent_bus.delivery\").delivery.send(b, me, args[\"to\"], args[\"text\"], task_id=args.get(\"task_id\"), deliver=d)", "test_svc_cli_and_mcp"),
 ("svc cli ack past ops", "agent_bus/cli.py", "out(ops.ack(b, a.who, a.message_id))", "out({\"id\": a.message_id, \"state\": b.ack(a.message_id, a.who)[\"state\"]})", "test_svc_front_ends"),
 ("dev name not checked", "agent_bus/store.py", "        if not isinstance(self.device_id, str) or not DEVICE_RE.fullmatch(self.device_id):", "        if False:", "test_dev_bad_names"),
 ("dev number taken as text", "agent_bus/store.py", " \\\n                        or (want is str and not isinstance(v, str)):", ":", "test_dev_bad_names"),
 ("dev name may hold a slash", "agent_bus/address.py", "DEVICE_RE = re.compile(r\"[a-z0-9][a-z0-9-]{0,31}\")", "DEVICE_RE = re.compile(r\"[a-z0-9][a-z0-9/-]{0,31}\")", "test_dev_bad_names"),
 ("dev check only at load", "agent_bus/store.py", "        from .address import DEVICE_RE  # address imports store\n        if not", "        from .address import DEVICE_RE  # address imports store\n        if True:\n            pass\n        elif not", "test_dev_check_refuses"),
 ("dev whoami no device", "agent_bus/mcp_server.py", ",\n                    \"device\": b.settings.device_id}", "}", "test_dev_whoami"),
 ("doc folder mode not checked", "agent_bus/oslayer/posix.py", "    if mode & 0o077:\n        return False, f\"mode", "    if False:\n        return False, f\"mode", "test_doc_open_folder"),
 ("doc acl mark not checked", "agent_bus/oslayer/windows.py", "    if not (Path(path) / ACL_MARK).exists():\n        return False", "    if False:\n        return False", "test_doc_windows_acl"),
 ("doc inherited items said private", "agent_bus/oslayer/windows.py", "    if not top:\n        return None, \"not checked: inherits the ACL of the bus folder\"\n", "    if not top:\n        return True, \"only this user\"\n", "test_doc_windows_inherited"),
 ("doc mark said only this user", "agent_bus/oslayer/windows.py", "the private ACL was set (the ACL itself is not read)\"", "only this user\"", "test_doc_windows_acl"),
 ("doc manual timer says --apply", "agent_bus/doctor.py", "    hint = \"optional: the MCP servers sweep while sessions are open\"\n", "    hint = \"optional: the MCP servers sweep while sessions are open (bus timer install --apply)\"\n", "test_doc_timer_hint"),
 ("doc timer hint without --apply", "agent_bus/doctor.py", "    hint += \" (bus timer install --apply)\"\n", "", "test_doc_timer_hint"),
 ("doc bad config crashes", "agent_bus/doctor.py", "    except (ValueError, OSError) as e:\n        checks.append(check(\"settings\", False", "    except ZeroDivisionError as e:\n        checks.append(check(\"settings\", False", "test_doc_bad_settings"),
 ("doc cli exit code ignored", "agent_bus/doctor.py", "    if code:\n        return check(f\"cli {name}\", False", "    if False:\n        return check(f\"cli {name}\", False", "test_doc_cli_error"),
 ("doc cli timeout crashes", "agent_bus/doctor.py", "    except subprocess.TimeoutExpired:\n        return check(f\"cli {name}\", False", "    except ZeroDivisionError:\n        return check(f\"cli {name}\", False", "test_doc_cli_error"),
 ("doc missing cli fails", "agent_bus/doctor.py", "return check(f\"cli {name}\", None, \"not installed", "return check(f\"cli {name}\", False, \"not installed", "test_doc_missing_cli"),
 ("doc ok ignores failures", "agent_bus/doctor.py", "\"ok\": all(c[\"ok\"] is not False for c in checks)", "\"ok\": True", "test_doc_"),
 ("doc exit 0 on failure", "agent_bus/cli.py", "        return 0 if r[\"ok\"] else 1", "        return 0", "test_doc_bad_settings"),
 ("cls cli never closes", "agent_bus/cli.py", "    finally:\n        if bus is None:\n            b.close()\n", "", "test_close_cli_run_closes"),
 ("cls cli closes a given bus", "agent_bus/cli.py", "        if bus is None:\n            b.close()", "        if True:\n            b.close()", "test_close_cli_run_keeps"),
 ("cls hook never closes", "agent_bus/hooks.py", "        if b is not None and b is not bus:", "        if False:", "test_close_hook_closes"),
 ("cls hook closes a given bus", "agent_bus/hooks.py", "        if b is not None and b is not bus:", "        if b is not None:", "test_close_hook_keeps"),
 ("cls hook log bus not kept", "agent_bus/hooks.py", "            b = b or Bus()\n            b.log(", "            (b or Bus()).log(", "test_close_hook_closes_the_bus_it_opened_only"),
]
import os
ENV = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
for d in ROOT.rglob("__pycache__"):
    shutil.rmtree(d)
bad = 0
for row in F:
    name, k = row[0], row[-1]
    edits = row[1] if len(row) == 3 else [row[1:4]]
    origs = {}
    for rel, old, new in edits:
        f = ROOT / rel
        origs.setdefault(f, f.read_bytes())  # bytes: the restore keeps the line ends
    try:
        for rel, old, new in edits:
            f = ROOT / rel
            cur = f.read_bytes().decode("utf-8")
            assert cur.count(old) == 1, (name, "pattern not unique/found", old[:40])
            f.write_bytes(cur.replace(old, new).encode("utf-8"))
        # No .pyc: two faults of the same size in the same second would reuse the older bytecode.
        r = subprocess.run(["uv", "run", "pytest", "-q", "-p", "no:cacheprovider", "-k", k], cwd=ROOT, env=ENV,
                           capture_output=True, encoding="utf-8", errors="replace", timeout=300)
        last = r.stdout.strip().splitlines()[-1]
    finally:
        for f, text in origs.items():
            f.write_bytes(text)
    caught = "failed" in last or "error" in last
    bad += not caught
    print(f"{'CAUGHT' if caught else 'MISSED'}  {name:32s} {last}")
for d in ROOT.rglob("__pycache__"):
    shutil.rmtree(d)
r = subprocess.run(["uv", "run", "pytest", "-q", "-p", "no:cacheprovider"], cwd=ROOT, env=ENV, capture_output=True, encoding="utf-8", errors="replace")
print("after restore:", r.stdout.strip().splitlines()[-1])
sys.exit(1 if bad else 0)

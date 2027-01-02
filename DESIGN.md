# agent-bus: design

Status: built and tested for one computer on macOS, Linux and Windows (sections 7 and 10). Nodes and groups on one device (section 11) and same-device wake and token improvements (section 12) are built; the rest of team init (section 8.2) and cross-device agents (section 9) are designs only. Written 2026-12-07; status updated 2026-12-14.
Tested with: Claude Code 2.1.337, Codex CLI 0.174.0, Antigravity CLI (`agy`) 1.5.25, on macOS.

This repo is planned for public use. The design must not depend on one person's devices, network or terminal. See section 1.1.
Personal deployment choices go in `LOCAL.md`, which git ignores.

## 1. Goal

Let any local agent session give jobs to any other local agent session, and get status reports back.
The sessions can be Claude Code, Codex or agy, in any combination.

Example: in a Claude session, the user says "split this refactor with codex session `api-x` and agy session `ui-y`".
Claude creates two tasks. Each worker gets a message, does the job, and reports.
Claude then plans the next step from the reports.

This is orchestration, not chat:

- The **task board** holds the truth: job, owner, state, result.
- A **message** only wakes the receiver and points to a task.
- Job state must survive context compaction, session restarts and crashes.

Scope:

- Phase 1: local sessions on one computer. The first build and tests use macOS.
- Later: other computers (section 9).

### 1.1 Rules for public use

1. **Each environment part is a plug-in with more than one choice.** Keep every working choice in the design, and mark one as the default. Do not delete the other choices.

   | Part | Choices (default first) |
   |---|---|
   | Delivery to a session (per agent) | Native method (Claude socket, `codex queue`, `agy agentapi`); app-server or API method; typing into a terminal (iTerm2, tmux); headless resume (`claude -p`, `codex exec`, `agy -p -r`) |
   | Session state (working, idle, waiting) | The bus's own small hook; agent-hover state files when installed; native registries (Claude `~/.claude/sessions`, Codex app-server `thread/read`, `agy agentapi get-conversation-metadata`) |
   | Terminal | None needed for native delivery; iTerm2 through agent-hover; tmux |
   | Operating system | macOS; Linux; Windows (Claude uses a named pipe there; check each CLI) |
   | Cross-device relay | Section 9.2: hub, peer to peer, sync folder, cloud API, git, vendor relays |
   | Private network for a hub | Tailscale, WireGuard, ZeroTier, LAN only, or a tunnel with auth (for example Cloudflare Tunnel + Access) |
   | Sync service for a shared folder | Any service that syncs a folder: Dropbox, Google Drive, OneDrive, iCloud Drive, Syncthing, an SMB or NFS share |

2. **The core works with no optional tool.** agent-hover, iTerm2, tmux and a hub are optional. With none of them, the bus still works on one computer through native delivery and its own hook.
3. **One adapter per agent CLI.** Each adapter has these functions: `discover`, `state`, `send`, `identity`, and `setup` (for example agy token capture). Then a new CLI (for example Gemini CLI, Cursor CLI, opencode or Copilot CLI) is one new file. See agent-intercom `docs/adding-an-agent.md` for a similar checklist.
   Built 2026-12-11 (9.8 phase 0, 7.14): `agent_bus/adapters/` has one module per CLI, with `KIND`, `ARGV_TEXT`, `send`, `liveness` and `identity`. Not built yet: `discover` and `state`. agy's `setup` is `bus agy-capture` (`adapters/agy.py`).
4. **No personal values in code or defaults.** Device names, host names, paths and services come from the config file. Data goes in `$AGENT_BUS_DIR` (default `~/.agent-bus`). Examples in docs use neutral names, for example `laptop` and `server`.
5. **Undocumented interfaces are marked and checked.** Each adapter checks the CLI version and its features at start. If a method fails, it uses the next choice and logs why. `bus doctor` shows which method works for each agent.
   Not built yet: there is no version check and no fallback method. `bus doctor` (7.16) shows each CLI's path and version, but does not compare the version with a known list. Today each agent has one method, and a failed delivery is retried, then bounced to the sender.
6. **Safe defaults for a stranger.**
   - Delivery into a session is off until the user turns it on for that agent.
   - Only listed senders are accepted.
   - Not built yet: these two switches. Today the MCP entry turns delivery on for that CLI, and every local session of the same user can send. The bus folder is private to that user (mode 700, or an ACL on Windows).
   - A message never approves a permission prompt.
   - The docs warn about prompt injection, and never suggest permission-skip modes.
7. **Clean install and uninstall.** Back up each changed config file, and dry run by default (section 6, Rule 9).
8. **Credit and licenses.** Ideas from agent-intercom (MIT) and mcp_agent_mail are credited in the README. Copy their code only if the license allows it, and keep the notice.

## 2. Native features of each CLI

| | Claude Code | Codex CLI | agy |
|---|---|---|---|
| Message into a live session from outside | Yes. Post to the session socket; first line `{"type":"auth","token":...}` (documented) | Yes. `codex queue --thread <uuid\|name> --message <text>` (`--resume` wakes the thread) | **No** documented way |
| Wake an idle session | Yes | Likely, with `--resume`. Not tested with an open terminal session | **No** |
| Send to other CLIs | No. `SendMessage` reaches Claude sessions only | No | No. Messages reach its own subagents only |
| Session registry | `~/.claude/sessions/<pid>.json` (`messagingSocketPath`, `name`, `status`, `peerProtocol`) + `.key` file. Internal format | Session names; `codex agents` | Conversation IDs (`agy conversations list`) |
| Hooks | Yes | `hooks` feature = stable | `PreToolUse`, `PostToolUse` (`additional_context`), `Stop`, `UserPromptSubmit`, `SessionStart`; also `PreInvocation`, `PostInvocation` |
| Headless or server mode | `claude -p` | `codex exec`, `codex app-server` | `agy -p -r <id>`, `agy acp` |
| Message limits | Plain text, about 1,000,000 characters, 50-message queue, inbound policy accept / hold / refuse | Fire-and-forget, no acknowledgement | Not applicable |

Notes:

- The Claude facts come from the official docs (`code.claude.com/docs/en/cross-session-messaging`) and from the local registry.
- The `codex queue` flags come from `codex queue --help` on this Mac.
- Codex also has the feature flags `agent_message_board` and `agent_message_board_mcp`, marked "under development". Check them again before the build. A native board can replace part of this design.

## 3. Architecture

```
        MCP tools bus_* and the `bus` CLI (the same in all 3 CLIs)
                               │
                     ┌─────────▼──────────┐
                     │  bus.db (SQLite)   │  tasks, messages (one file, all processes)
                     │  ~/.agent-bus/     │  sweep: retry, expire, orphan, delete
                     │                    │  run by: MCP timer thread (default), calls, OS timer
                     └──┬──────┬──────┬───┘
        socket post     │      │      │  agent-tabs request "send"
           ┌────────────┘      │      └──────────────┐
           ▼                   ▼                     ▼
     Claude session      codex queue             agy session
                         --thread X --resume     (typed into its iTerm2 tab)

  optional: agent-hover state files ──► session state for bus_list
```

### 3.1 Parts

| Part | Job |
|---|---|
| `bus.db` | The one store (Rule 1). Shared by every MCP server and CLI process; no central process owns it |
| MCP server `agent-bus` | Gives each agent the tools in 3.2. Registered in all three CLIs. Its timer thread runs the sweep (section 7.5, option A) |
| Optional OS timer | `bus timer install`: runs `bus sweep` every minute with no open session (section 7.5, option B) |
| `bus` CLI | The same functions for the user, scripts and hooks |
| Send methods | One for each receiver kind (3.4) |
| Hook addition | One call inside the existing agent-tabs hook. It extends task leases and finds turn ends |

### 3.2 MCP tools

| Tool | Does |
|---|---|
| `bus_list` | List the live sessions: name, agent, folder, state, quota left |
| `bus_send(to, text)` | Send a short message (max about 4 KB) |
| `bus_inbox` | Read the messages that are not acknowledged yet |
| `bus_ack(id)` | Mark a message as read |
| `task_create(to, title, body)` | Create a task for a worker and send a wake message |
| `task_claim(id)` | Claim a task (atomic) |
| `task_update(id, state, note, report_path)` | Report progress or the result |
| `task_get(id)`, `task_list(filter)` | Read the board |

### 3.3 Task states

```
queued → claimed → running → done
                     │  ├──→ failed
                     │  └──→ blocked (needs input, or quota) → running
                     └──────→ orphaned (lease over and worker gone)
any state → cancelled (by the creator)
```

### 3.4 Send methods

| Receiver | Method | Notes |
|---|---|---|
| Claude | Post to `messagingSocketPath` with the token from the `.key` file | Claude delivers between tool calls, or starts a new turn when idle. The inbound policy can hold the message (gap G6) |
| Codex | `codex queue --thread <id> --message <text> --resume` | Not tested with an open terminal session (gap G5) |
| agy | Write a request to agent-tabs. The agent-tabs daemon types the text into the tab | Only when the tab state is `done` or `idle`. Never when `waiting` |

During a turn, hooks can also show new messages: `PostToolUse` `additional_context` (agy, Claude), and the Codex equivalent if it exists.

## 4. Reuse from agent-tabs

agent-hover (github.com/scsnake/agent-hover; dev name agent-tabs) already reads all three CLIs. It is **optional**: macOS and iTerm2 only. Without it, the bus uses its own hook and the native registries (section 1.1).

| Bridge need | agent-tabs part | How the bus uses it |
|---|---|---|
| One list of sessions | `~/.agent-tabs/state/<iTerm2-UUID>.json`: `agent`, `agent_session`, `cwd`, `state`, `detail`, `event`, `ts`, `iterm`. Written by hooks of all three CLIs | The source for `bus_list`. The bus adds only a name |
| Safe time to wake | Hook event → working / waiting / done / idle / ended (`agent_tabs/states.py`, `map_event`) | Wake only `done` or `idle`. Typed text into a `waiting` tab can answer a permission prompt |
| agy permission wait | Reads `~/.gemini/antigravity-cli/conversations/<id>.db` every 2 s (agy has no permission hook) | The same rule for agy. This is agy's internal format and may change |
| agy wake | The daemon types into tabs with `async_send_text` (`agent_tabs/daemon.py`). It waits until the user stops typing for 3 s. It clears old input first (`reopen.CANCEL_LINE`) | Add a request action `send` |
| Command channel | `~/.agent-tabs/requests/*.json`. The daemon reads each file and deletes it | The bus writes `send` requests here. Only the agent-tabs daemon holds the iTerm2 connection |
| Codex hook routing | Newer Codex runs hooks in `codex app-server`, so `$ITERM_SESSION_ID` names the wrong tab. `codex_tab()` finds the tab by session ID or folder | The bus's Codex hooks have the same problem. Reuse the function |
| Turn end and errors | `Stop` → done. Claude `StopFailure` → "usage limit" or account. agy `Stop.termination` → "error" or "max steps". Codex errors come from the end of its session file | Report "turn ended, no report", or set the task to `blocked: quota` |
| Quota | `~/.agent-tabs/quota/`: 5h and 7d limits per agent, with no extra requests | The orchestrator gives jobs to workers with quota left |
| Dead or restarted workers | `ended` state; `sessions.json` and reopen after a restart | Find orphaned tasks. Later, reopen the worker |
| Subagents | Subagent counts per tab | A worker with running subagents is still busy |
| Hook install | `agent_tabs/config_edit.py`: tagged entries, backups, clean uninstall | Add to the agent-tabs hook. Do not add a second hook |
| Atomic writes | tmp file + `os.replace` everywhere | Use the same pattern |
| Old state files | `prune_states`: delete files of closed tabs after 2 days; a live tab keeps its file | Use the same rule for session names |
| Remote hosts | Read-only tmux scan over SSH | Later, for other machines |

Split of work:

1. `agent-bus` is a separate project: board, MCP server, send methods, sweep.
2. It reads agent-tabs files and does not change them.
3. agent-tabs gets two small changes: the `send` request action, and one bus call in its hook.
4. Public agent-hover stays small. The `send` action is useful there alone.

## 5. Gap list

| # | Gap | Status | Next step |
|---|---|---|---|
| G1 | Wake an idle agy session | Likely solved by agent-tabs `send` | Test: type into an idle agy tab; check that a `waiting` tab is skipped |
| G2 | Task board outside the model context | Open | Build `bus.db` and the tools in 3.2 |
| G3 | Know when a job ends with no report | Mostly solved by agent-tabs states | The bus marks a claimed task when its worker's turn ends without `task_update` |
| G4 | One list of names | Mostly solved by agent-tabs state files | Add names (default: tab name; `bus name <name>` to set) |
| G5 | `codex queue` into an open Codex terminal session | Not tested | Test: queue to a busy session and to an idle one. If it fails, start workers with `codex --remote unix://` |
| G6 | Claude inbound policy for bus messages | Not tested | Test: post to the socket from a script. Check accept / hold. Document the `crossSessionInbound` setting |
| G7 | Quota | Mostly solved by agent-tabs quota files | Add quota to `bus_list`. Workers report `blocked: quota` |
| G8 | Two workers edit the same files | Open | One git worktree per worker. Maybe advisory file reservations (as in mcp_agent_mail) |
| G9 | Endless loops and cost | Open | Limits: delegation depth 2, retries per task 2, turns per task 20 (to tune) |
| G10 | Sender identity of an MCP call | Partly solved (test 4) | Claude: `CLAUDE_CODE_SESSION_ID` in the server env. agy: parent `agy` PID → conversation. Codex: open, because the server runs under the shared app-server (see 7.1 test 4). The model never gives its own name |
| G11 | Prompt injection through messages | Open | Messages are plain text with a header `[bus from <name>, task <id>]`. Each CLI keeps its own permission prompts. A message never approves anything |

Before building, also check:

- mcp_agent_mail (github.com/Dicklesworthstone/mcp_agent_mail): reuse its ideas for G2 and G8.

### 5.1 Findings from agent-intercom (read 2026-12-07, v0.2.6, commit 80979b2)

Source: `docs/live-push.md`, `agy-register.sh`, `pushd.js`. Their author says the Codex and agy routes use undocumented internals.

| Receiver | agent-intercom method | Effect on this design |
|---|---|---|
| agy | Hidden subcommand `agy agentapi send-message <conversationId> <text>`. It exists in agy 1.5.25 here (not in `agy --help`). It needs `ANTIGRAVITY_LS_ADDRESS` and `ANTIGRAVITY_CSRF_TOKEN`. agy puts these only into commands that its agent runs (`run_command`), not into hooks or MCP servers. So a `SessionStart` / `PreInvocation` hook returns `injectSteps` that ask the agent to run a register script once. The script writes the address, token and conversation ID to a 0600 file | A G1 method with no typing. Test it before the agent-tabs `send` action. Risks: an undocumented API, a token on disk, and the agent must run the register script. `--as-user` is "only available to sidecars", so a message arrives as an agent message |
| agy (hooks) | Hook output `{"injectSteps":[{"systemMessage":{"systemMessage":...}}]}` | A way to show bus messages in an agy turn (mid-turn delivery) |
| Codex | Not `codex queue`. It connects to the app-server daemon socket `/tmp/codex-daemon-<uid>/<hash>` (JSON-RPC over WebSocket). `thread/loaded/list` and `thread/read` find the thread. A busy thread gets `turn/steer`; an idle one gets `turn/start`. The turn shows live in the open TUI. Sessions started with `codex --no-daemon` cannot be reached | A second G5 method. `codex queue` is the supported CLI, so test it first |
| Claude | Socket post. Line 1 `{"type":"auth","token":"<peerToken from the .key file>"}`, line 2 `{"type":"user","message":{"role":"user","content":"<text>"},"from":"agent-intercom:<sender>"}`. A session that bypasses permission prompts holds the message for approval by default. `crossSessionInbound: accept` delivers without asking | The G6 test uses this format |

Lessons for the file lifecycle (section 6):

- Good: it claims a message by renaming it to `<id>.json.pushing` before it pushes. After a crash, it moves leftover claims back to the inbox at start. Delivery is exactly once.
- Good: it deletes registry entries of agy processes that ended.
- Missing: it moves delivered messages to `read/` and never deletes them. Rules 2 and 3 fix this.

## 6. File lifecycle rules

Goal: no stale files, no files that pile up, and safe recovery after a crash.

### Rule 1: one store, no temp file per message

- All tasks, messages and session names are rows in `~/.agent-bus/bus.db` (SQLite, WAL mode).
- Claim with one statement: `UPDATE tasks SET state='claimed', owner=? WHERE id=? AND state='queued'`.
- Every other change is also conditional on the row as it was read (`WHERE id=? AND state=?`), and checks the row count. A change that lost a race is refused, never applied over the newer state (section 7.6).
- A change and the message it causes commit in one write transaction (`BEGIN IMMEDIATE`). Delivery comes after the commit.
- The only other files: the log, `archive.jsonl`, and report folders (Rule 4).
- The folder `~/.agent-bus/` is mode 700.

### Rule 2: each record has a final state and an end time

| Record | States | End |
|---|---|---|
| Message | queued → delivered → acked; or expired, bounced | `expires_at`, default 1 h. Receiver session ended → bounced, and the sender gets "undeliverable" |
| Task | see 3.3 | A claim has a lease, default 15 min. The worker's `task_claim` and `task_update` calls extend it (hook events do not: not built). Lease over and worker `ended` → `orphaned`, and the creator gets a message. Lease over and worker alive → one "silent" notice per lease (7.12) |
| Session name | live → gone | Follows the agent-tabs state. A reused tab has a new `agent_session`: check it, not only the tab UUID |

### Rule 3: only the sweep deletes

- The sweep runs once a minute: from the MCP servers' timer threads, from CLI and MCP calls, or from the optional OS timer (section 7.5). An atomic claim lets only one process sweep in each minute.
- It also runs at the start of each MCP server's timer thread, or at the first call when no timer runs (crash recovery). While the timer thread runs, tool calls do not sweep (7.15).
- Agents and hooks never delete bus data.

| What | Kept for |
|---|---|
| Acked messages | 7 days |
| Expired and bounced messages | 1 day |
| Done, failed, cancelled, orphaned tasks | 14 days. Copy one line to `archive.jsonl` first. Then delete the row and its report folder |
| Session names of gone sessions | 2 days (as agent-tabs) |
| `.tmp*` files | 1 h |
| `bus.log`, `archive.jsonl` | 5 MB, then move to `.1` (one old file kept) |

### Rule 4: large output stays out of messages and out of the repo

- A message has at most about 4 KB.
- A worker writes a larger report to `~/.agent-bus/tasks/<id>/report.md` and gives the path in `task_update`.
- The sweep deletes the folder with its task.
- Nothing goes into the git tree, so `git status` stays clean.

### Rule 5: delivered is not read

- "delivered": the bus typed or posted the message, or a hook showed it.
- "acked": the agent called `bus_ack` or `task_update`.
- Turn ended with no ack: send once more. Then bounce to the sender.
- Not built yet: the resend at turn end. Today a delivery that fails is retried until `max_attempts`, then bounced. A delivered message with no ack stays in the inbox until `expires_at`, then the sweep marks it expired.

### Rule 6: atomic writes

- Write every file as a tmp file with the PID in its name, then `os.replace` (the agent-tabs pattern).
- The sweep deletes `.tmp*` files older than 1 h.

### Rule 7: show the backlog; manual cleanup is a dry run first

- `bus status` shows counts by state and the oldest record of each state.
- The automatic sweep deletes only bus records past their end time.
- For other cleanup, `bus gc` does a dry run by default. Add `--apply` to delete.

### Rule 8: leave other tools' stores alone

- Codex keeps its own queue in `~/.codex/queue_1.sqlite`.
- Claude keeps its registry in `~/.claude/sessions/`.
- The bus reads these when it needs to. It never writes to them or deletes from them.

### Rule 9: uninstall removes everything

- `uninstall.sh` removes the bus hook call and the MCP entries in all three CLIs.
- It backs up each file first, as agent-tabs does.
- It removes `~/.agent-bus/` only with `--purge`.

## 7. POC plan

Before each test that types into tabs or wakes sessions, tell the user and wait for "go".

1. **POC 0, send tests (no bus):**
   1. agy: type into an idle agy tab through a test `send` request. Check that a `waiting` tab is skipped.
   2. Codex: `codex queue --resume` to an open idle session and to a busy session.
   3. Claude: post to a session socket from a script. Record accept or hold.
   4. Read how agent-intercom pushes into agy.
2. **POC 1, board:** `bus.db`, the MCP server, the `bus` CLI, the sweep with Rules 1–7, and unit tests for the sweep.
3. **POC 2, end to end:** Claude sends 2 tasks to Codex and 1 to agy. It collects the reports and plans the next step.
   Check: no leftover rows or files after the sweep, and correct `orphaned` handling when one worker tab is closed.
4. **Later:** worktree per worker (G8), quota-based routing (G7), the team init command (section 8), cross-device agents (section 9).

### 7.1 POC 0 results

Scripts: `poc0/agy_capture.sh`, `poc0/agy_send.sh`.

**Test 1, agy with `agentapi send-message` (2026-12-07, agy 1.5.25, Gemini 4 Hydrogen, session started with `--dangerously-skip-permissions`):**

| Test | Result |
|---|---|
| Capture | The agy agent ran `agy_capture.sh` with `run_command`. The env file was written about 1 min after the prompt. Check for the file after the step, not at once |
| 1a idle | Pass. Sent 11:11:07; the command returned in 1 s. agy started a turn by itself and replied `PONG-1A` |
| 1b busy | Pass. Sent 11:17:20 while `sleep 40` ran (agy ran it as a background task). A model request at 11:17:32 likely read the message. agy did not stop its work. It replied `done`, then `PONG-1B` after the sleep |
| Display | **The incoming message is not shown in the agy TUI.** Only the reply is shown. A person who watches the tab cannot see why a turn started |
| Cleanup | `agy_send.sh --cleanup` deleted the token file |

Effects on the design:

- G1 is solved without typing into the terminal. The agent-tabs `send` action is now only a fallback.
- Each bus message must carry a visible header, for example `[bus from <name>, task <id>]`, and the receiver should repeat it in its reply. The bus log and `bus status` must show every delivered message, because the agy screen does not.
- Token capture needs one `run_command` by the agy agent per session. The agent-intercom hook (`injectSteps` on `SessionStart` / `PreInvocation`) can automate this step. The token file follows the Rule 2 lifecycle: delete it when the agy process ends.
- Not tested yet: a session in a mode that asks for permission, and what happens after the agy process restarts with the old token.

**Test 2, Codex with `codex queue` (2026-12-07, Codex CLI 0.174.0, plain `codex` on the app-server daemon):**

| Test | Result |
|---|---|
| Find the thread | A new session has no session file and no agent-tabs record before its first turn. Its thread ID was only in `~/.codex/logs_2.sqlite`: a `thread/start` row from `codex-tui`, 3 s after the process started |
| 2a idle, no `--resume` | Pass. `codex queue --thread <id> --message ...` returned at once. A `turn_input` started in the same second. The open TUI showed the message **as a user prompt** and replied `PONG-2A`. `--resume` was not needed for a loaded thread |
| 2b busy | Pass. Sent 11:21:53 during `sleep 40`. The message waited in `~/.codex/queue_1.sqlite` `queued_items`; it did not steer the turn. A new turn started at 11:22:28, after the running turn ended. The row was deleted at 11:22:29 |
| Cleanup | Codex deletes delivered rows itself (0 rows after delivery). Nothing piles up |

Effects on the design:

- G5 is solved: `codex queue` reaches an open TUI session. Use agent-intercom's `turn/steer` only if a message must change a running turn.
- G4 for Codex: the bus needs the thread ID before the first turn. Options: read the `thread/start` row in `logs_2.sqlite` (internal format), call `thread/loaded/list` on the app-server, or require one prompt before a worker can get jobs.
- Codex messages show in the TUI, so the visible header matters less here. Keep it for the same format in all three CLIs.
- Not tested yet: `--resume` for a thread that is not loaded, and a closed session.

**Test 3, Claude socket post (2026-12-07, Claude Code 2.1.337, session `claude --name poc0-claude`, normal permission mode, no `crossSessionInbound` setting):**

Script: `poc0/claude_post.py` (finds the session by name in `~/.claude/sessions/`, reads the peer token, posts the auth line and a `user` line).

| Test | Result |
|---|---|
| Find | `--find` matched one live session by exact name: status, socket path, `peerProtocol: 1` |
| 3a idle | Pass. Posted 11:29:56. **Not held**: the default inbound policy accepted it. A turn started at once. The transcript marks it `origin: {"kind": "peer", "from": "agent-bus:poc0"}` and adds a note that another session sent it. Reply `PONG-3A` at 11:30:03. Registry status: idle → busy → idle |
| 3b "busy" | Pass, but not the planned case. Claude's harness blocked a foreground `sleep 40`, so the sleep ran as a background task and the turn ended at 11:31:57 (registry status `shell`). The post at 11:31:58 started a new turn at once. Claude said it will wait. When the background task ended (11:32:35), it replied `done` + `PONG-3B` |
| Display | The message shows in the session as a message from another session, with the `from` value |
| Cleanup | Nothing to clean: the socket keeps no file, and the script prints no token |

Effects on the design:

- G6: in normal permission mode, script posts are accepted with no approval. The `from` field is visible to the receiver: the bus should set it to `agent-bus:<sender name>`.
- The registry `status` field has at least `idle`, `busy` and `shell`. `shell` (background shell running, no active turn) counts as "can take a message".
- Not tested yet: delivery between tool calls in one long turn (needs a long foreground tool call that the harness allows), and a session in a permission-skip mode (the docs say it holds messages for approval).

**Test 4, return path through a bus MCP tool (2026-12-07):**

Server: `poc0/bus_mcp.py`. Standard library only, stdio MCP, tools `bus_send` and `bus_whoami`. It sends with the three methods of tests 1–3: Claude socket, `codex queue`, `agy agentapi`. Installed at user scope with each CLI's own `mcp add` command after a backup of `~/.claude.json`, `~/.codex/config.toml` and `~/.gemini/config/mcp_config.json`. Fresh sessions were started, because each CLI loads MCP servers only at session start. The agy session ran in its default mode, not in a permission-skip mode.

| Test | Path | Result |
|---|---|---|
| 4b | Codex → Claude | Pass. Codex found the tool (`mcp__agent_bus_poc__bus_send`) and called it. The call **waited for user approval** in the Codex TUI. After approval, the server posted at 11:40:58, and Claude showed `[bus from codex:?] PONG-4B` as a peer message |
| 4a | agy → Claude | Pass. The call waited for approval in agy. After approval, it was delivered at 11:43:06: `[bus from agy:?] PONG-4A` |
| 4c | agy → Codex | Pass. After approval, `codex queue` from inside the MCP server started a queued turn in Codex at 11:44:09. Codex replied "Received PONG-4C" |

What the MCP server got from each CLI (env var names only; logged at server start):

| CLI | Identity data in the MCP server | Parent process |
|---|---|---|
| Claude | `CLAUDE_CODE_SESSION_ID`, `CLAUDE_CODE_MESSAGING_SOCKET`, `CLAUDE_CODE_MESSAGING_TOKEN`, `CLAUDE_PROJECT_DIR` | The `claude` process of the session |
| Codex | none | The shared `codex app-server` daemon, not the TUI. One server process can serve many threads |
| agy | none (no `ANTIGRAVITY_*`) | The `agy` process of the session |

Cleanup: `mcp remove` in all three CLIs. Codex and agy config files are byte-identical to the backups. `~/.claude.json` `mcpServers` equals the backup, and the name does not appear in the file. The agy token file was deleted. `mcp.log` keeps env var names only, no values.

Effects on the design:

- **The return path works from inside all three CLIs through an MCP tool.** The MCP server runs outside the agent's command sandbox, so it can read session tokens and post to sockets. Use MCP tools, not shell commands, as the main return path.
- **Approval:** each CLI asks the user to approve an MCP tool call in its default mode. For an unattended team, the setup must add `bus_*` tools to each CLI's allow list (Claude `permissions.allow`, the Codex and agy equivalents). This is a user choice in setup, never a default (section 1.1, rule 6).
- **G10 sender identity:** Claude solves it natively (`CLAUDE_CODE_SESSION_ID`). agy: walk up to the parent `agy` PID and map it to a conversation (for example through the session registry that agy hooks write). Codex: the parent is the shared daemon, so the server cannot tell the calling thread. Options: a `thread_id` argument checked against `thread/loaded/list`, or a per-thread token that the bus gives in the onboarding message. Until then a Codex sender shows as `codex:?`.
- A running session keeps its MCP server process until the session ends, also after `mcp remove`. Uninstall must say this.

### 7.2 POC 1 status (2026-12-07)

Built: package `agent_bus/` (standard library only, Python 3.11+), run with uv.

| File | Content |
|---|---|
| `agent_bus/store.py` | `bus.db` (SQLite, WAL, mode 0600 in a 0700 folder): tasks, messages, meta. Task states and allowed moves (3.3), atomic claim, size limits (4 KB message, 16 KB task body, 512 KB report), reports written to `tasks/<id>/report.md` (Rule 4), `status` (Rule 7) |
| `agent_bus/deliver.py` | The three send methods from POC 0, liveness (Claude registry, agy token PID; Codex unknown), identity detection (G10), `send` = record + one delivery try + visible header `[bus from <sender>, task <id>]` |
| `agent_bus/ops.py` | `task_create` (wakes the worker), `task_claim`, `task_update` (tells the creator on blocked, done, failed), `task_cancel` (tells the owner) |
| `agent_bus/sweep.py` | `sweep` (Rules 2, 3, 6 and log size), `maybe_sweep` (at most once a minute), `gc` (dry run by default) |
| `agent_bus/mcp_server.py` | stdio MCP server, extends `poc0/bus_mcp.py`: `bus_whoami`, `bus_send`, `bus_inbox`, `bus_ack`, `task_create`, `task_get`, `task_list`, `task_claim`, `task_update`, `task_cancel`. Optional `me` argument only when identity is not detected; it must start with the server's own agent kind |
| `agent_bus/cli.py` | `bus status / send / inbox / task create|get|list|claim|update|cancel / sweep [--dry-run] / gc [--apply]` |
| `bus agy-capture` (was `scripts/agy_capture.sh`, section 7.10) | Per-conversation agy token file `$AGENT_BUS_DIR/agy/<conversation>.env` with the agy PID |
| `tests/` | 33 tests (`uv run pytest`): 19 for the sweep, 14 for the board, the MCP server and the CLI |

Checks:

- 33 of 33 tests pass.
- Two deliberate faults in the sweep (dry run ignored; live owners orphaned) each made a test fail.
- A smoke test of the real CLI and MCP server in a temp folder: a task for a missing session stays `queued` with the error; the MCP server detected its Claude session address by itself.

Limits of POC 1 (to do in POC 2 or later):

- No daemon. The sweep runs from CLI and MCP calls (`maybe_sweep`), so with no calls nothing is swept.
- A failed delivery is not retried. The message stays `queued` until the sweep bounces it (1 h).
- No `Stop` hook yet (G3), so a turn that ends with no report is found only by the lease.
- Codex identity is self-declared through `me` (G10 stopgap).
- Not installed in any CLI. POC 2 installs it (after a backup), as test 4 did.

### 7.3 POC 2 end-to-end run (2026-12-07)

Setup: agent-bus MCP installed at user scope in all three CLIs (backups first), entry point `.venv/bin/agent-bus-mcp --agent <kind>`. Scratch git repo with `calc.py` (`add`, `mul`). Sessions started with the user's usual wrappers: Claude in default permission mode (orchestrator `poc2-orch`), Codex with approvals and sandbox bypassed, agy with permission prompts skipped.

Tasks from the orchestrator: T1 Codex: pytest tests for `add`, `mul`. T2 Codex (same session): add `div` with a `ValueError` on zero. T3 agy: `README.md`.

| Time | Event |
|---|---|
| 11:57:55 | User pasted the orchestrator prompt; approved 3 `task_create` calls |
| 11:58:02–03 | 3 tasks created, 3 wake messages delivered (2 by `codex queue`, 1 by `agy agentapi`) |
| 11:58:14 / 11:58:15 | Codex claimed T1; agy claimed T3 |
| 11:58:28 | agy: T3 done (report text saved as `tasks/3/report.md`) → report posted to the orchestrator |
| 11:58:34 | Codex: T1 done → report posted |
| 11:58:39 | Codex claimed T2 (its wake message waited in the Codex queue while T1 ran) |
| 11:58:48 | Codex: T2 done → report posted |
| 11:58:49–11:59:00 | Orchestrator: `task_list`, `git diff`, pytest (5 passed), summary and next step |

Result: pass. About 65 s from prompt to summary, with no user action after the 3 approvals. The repo got exactly the 3 changes. `bus sweep --dry-run` and `bus gc` found nothing. `PRAGMA integrity_check` = ok.

Findings:

- **Identity:** both workers self-declared their address with `me`, using the address in the wake message. Codex: expected (G10). agy: a bug. The server detected identity only once, at start, before `agy_capture.sh` wrote the token file. Fixed: an agy server tries again on each call while unknown.
- **Reports to the orchestrator stay `delivered`, never `acked`,** because the orchestrator read them but never called `bus_ack`. They will become `expired` after 1 h, which looks like a fault. Fix: when the creator calls `task_get`, or `task_list` with `mine`, ack its messages about those tasks (Rule 5).
- **Task order matters:** the orchestrator saw that the README (T3) does not cover `div`, because T3 ran in parallel with T2. Add an optional `after: [task ids]` field to `task_create`. The bus wakes the worker only when those tasks are done. Also useful for the team command (section 8).
- **Codex queue gives order for free:** two tasks to one Codex session ran one after the other.
- Not tested yet: a worker tab closed while it has a claimed task (`orphaned`), and the uninstall.

### 7.4 Fixes after POC 2, and the orphan test (2026-12-07)

Fixes (48 tests pass; a fault check on the dependency rule was caught):

- **Ack on read:** `task_get` by the creator, and `task_list` with `mine`, ack the creator's messages about those tasks.
- **`after` dependencies:** `task_create(..., after=[ids])`. Each dependency must exist, so there can be no cycle. The worker is woken only when all dependencies are `done` (`woken_at` stops a second wake). A claim is refused while the task waits. When a dependency ends as failed, cancelled or orphaned, the creator gets "task N cannot start". The dependent task stays `queued`, and the creator decides.
- **Rule 2 for queued tasks:** a task that nobody claims in 7 days (`keep_queued`) is cancelled, and the creator is told.
- **Settings file:** `<bus dir>/config.json` `{"settings": {...}}` changes any setting; unknown keys are refused.
- **Migration:** an older `bus.db` gets the `after` and `woken_at` columns when it opens.
- **agy identity:** retried on each call while unknown (POC 2 bug).

Orphan test: lease set to 60 s through `config.json`; all three sessions restarted with the user's wrappers.

| Time | Event |
|---|---|
| 12:07:57 | The orchestrator's first MCP call ran the automatic sweep: it deleted the token file of the POC 2 agy session, whose process had ended. Then T4 was created for agy and woken |
| 12:08:01 | T5 created for Codex with `after: [4]`. Not woken |
| 12:08:09 / 12:08:19 | agy claimed T4, set it to `running`, and started `sleep 600` |
| 12:08:40 | Check: T4 `running`, T5 `queued` and not woken, 0 bus messages in the Codex session |
| ~12:09 | The user closed the agy tab (PID 93793 ended). Lease end 12:09:19 |
| 12:11:20 | `bus sweep`: T4 → `orphaned`; agy token file deleted; notices "task 4 orphaned" and "task 5 cannot start: task 4 is orphaned" delivered to the orchestrator |
| 12:11:21–27 | The orchestrator called `task_list(mine=true)` (which acked both notices) and reported the states, as told |

Result: pass. Codex never got a message for T5.

Findings:

- **No sweep without calls.** T4 stayed `running` for 2 min after its lease ended, until a manual `bus sweep`. Fixed in section 7.5.
- Liveness through the agy token PID works; the token file is deleted in the same sweep.
- A creator that reuses a session name gets the old reports too (the new `poc2-orch` acked POC 2's reports). Names are addresses, so this is expected; a team ID (section 8) will separate runs.
- T5 stays `queued`. It ends by Rule 2 after 7 days, or when the creator cancels it.

### 7.5 Sweep runner (decided 2026-12-07: default A, optional B)

Problem: a sweep that runs only on calls never runs while every session waits. Then an orchestrator never hears that its worker is gone.

| Option | Status |
|---|---|
| **A. Timer thread in each MCP server (default)** | Built. Every `sweep_every` (60 s) while the session is open. Own SQLite connection per thread. Needs no install. Off with `AGENT_BUS_TIMER=0` |
| **B. OS timer (optional)** | Built: `bus timer install|uninstall|status`, dry run unless `--apply`. macOS: launchd agent `io.github.agent-bus.sweep` (`StartInterval` 60, stderr to `timer.log`, which the sweep rotates). Linux: systemd user service + timer `agent-bus-sweep`. Other systems: printed cron and Windows Task Scheduler steps only. Not installed on the author's Mac |
| C. Long-running `bus daemon` | Not built. Only for the cross-device hub (section 9), which runs all the time anyway |
| D. Hooks (`SessionEnd`, `Stop`) | Not used as a runner: a killed tab skips its hooks |

Also built with it:

- **Atomic claim:** `claim_sweep` moves `last_sweep` in one `UPDATE ... WHERE value <= now - sweep_every`. Only one process sweeps in each window, so many open sessions send each notice once. Test: 8 threads with their own connections claim at the same moment, and exactly 1 wins.
- **Delivery retry:** a `queued` message that is not past its end is tried again after `retry_after` (120 s since section 7.7; it was 60 s), at most `max_attempts` (5) times. Then it waits for its end time and bounces.
- `bus sweep --quiet` for the OS timer.

Tests: 61 pass. A fault check (the claim always wins) was caught by the race test.

The Codex review (section 7.6) found that the window claim alone is not enough: an explicit `bus sweep` skipped it, and a slow sweep could outlive its window. A sweep lock was added for both.

Running sessions keep their old MCP server process. The timer thread starts only in sessions opened after this change.

### 7.6 Fixes after the Codex review (2026-12-07)

Codex (`gpt-6.1-sol`, read-only, static review) reported 16 findings in `agent_bus/`: 6 P1, 9 P2 and 1 P3. All 16 were real and are fixed. Most were races between processes that the POC runs did not have, because they had no concurrent sessions.

Patterns used for the fixes:

- **Conditional change:** each `UPDATE` names the state (and owner or lease) that was checked, and checks the row count.
- **Change + message in one transaction, then delivery:** a crash after the commit loses nothing. The sweep retries the queued message, and `start_ready` finds a start that was never handled.
- **Reserve, then act:** `reserve_wake`, `reserve_stuck` and `claim_attempt` are single conditional statements. Only one process wins each.
- **Sweep lock:** a row in table `locks` with an end time (`lock_ttl`, 120 s). The sweep renews the lock before each delivery, and stops when it lost the lock.

| # | Finding | Fix |
|---|---|---|
| 1 | P1. A worker update and a cancel at the same time: the update could turn a cancelled task back to `done` | `update_task` and `cancel_task` are conditional on the state that was read. The report is staged as a tmp file and moved in place only on success. In `ops`, the read is inside the write transaction |
| 2 | P1. The sweep could orphan a task that its worker had just finished, or expire one that was just claimed, or bounce a message that was just acked | Each sweep transition is conditional on the row it read (state, and the lease for orphans). The notice is stored only when the transition succeeds |
| 3 | P1. A worker that is known to be alive was orphaned after `orphan_hard` | The hard limit applies only when liveness is unknown |
| 4 | P1. A crash between a final update and the wake of its dependents lost the wake forever | Each sweep runs `start_ready`: queued tasks with no `woken_at` and no `stuck_at` are handled again. This also covers a crash right after `task_create` |
| 5 | P1. Ack on read could ack a report that arrived after the read | `read_task` and `list_tasks(mine)` read and ack in one write transaction |
| 6 | P2. Two dependencies that end at the same time could wake a dependent twice | `reserve_wake` (`UPDATE ... WHERE woken_at IS NULL`), with the wake message in the same transaction |
| 7 | P2. A full-length note plus the header was over the message limit. The notice failed after the task had already changed | Generated notices are cut to fit (`[... cut]`). The report path is never cut. Titles: max 200 chars. Cancel notes: max 4096 chars |
| 8 | P2. A retry could send a message that was acked in the meantime | `claim_attempt` checks the state, the attempt count and `updated_at` that were read |
| 9 | P2. `bus sweep` (the OS timer) skipped the claim, so it could run at the same time as an MCP timer | `run_sweep` takes the sweep lock. When the lock is held, it prints "another sweep is running" and does nothing |
| 10 | P2. A sweep longer than `sweep_every` let a second sweep start | The lock is renewed before each delivery. A sweep that lost the lock stops, and its messages stay queued for the next sweep |
| 11 | P2. The agy token file was deleted before the lease ended, so the worker's end was forgotten, and the orphan came about 1 h late | A dead agy token is kept while its conversation owns an active task. It is deleted in the sweep that orphans the task |
| 12 | P2. A done task could be archived while a queued task still listed it in `after`. The dependent then counted as broken | No archive while a task that is not final lists the task in `after` (`json_each`) |
| 13 | P2. Two processes that open an old database at the same moment could both run `ALTER TABLE` | The column check is done again inside a write transaction, before the `ALTER` |
| 14 | P2. `agy:../bad` was accepted. Later, its liveness check raised an error and stopped every sweep | Target rules for each agent kind (agy: ASCII letters, digits, `_` and `-`; Claude and Codex: Unicode letters, digits, space and `_ . @ + -`; no leading `-` or `.`). The same rules apply to a self-declared `me`. A liveness error makes the liveness of that one task unknown |
| 15 | P2. The OS timer did not pass `CLAUDE_CONFIG_DIR` or `CODEX_HOME` | They pass through when they are set (`timer.PASS_ENV`) |
| 16 | P3. The timer test checked only `last_sweep` | It now checks that an expired message really bounces |

Tests: 104 pass (`tests/test_review_fixes.py`: 43 new). The race tests use two `Bus` connections on one `bus.db`. A hook forces the bad order at a fixed point (between the read and the write), so the result does not depend on timing. Two tests use threads: the read/ack lock (5) and the migration (13).

Fault checks: 26 faults, one or more for each fix, plus the old claim fault. Each fault puts the old behavior back, and its test must fail. All 26 were caught. The fault script runs with `PYTHONDONTWRITEBYTECODE=1`. Without that flag, two faults of the same size written in the same second reused the older `.pyc`, and 3 checks looked missed when they were not.

Notes:

- A test database in rollback-journal mode failed 1 time in 30 with "database is locked", when 8 connections changed it to WAL at the same moment. Every `bus.db` since POC 1 is WAL from its first open, so the test now makes its old database WAL too. A database from another tool, in rollback mode, could still show this once at its first open.
- `ops.update_task` holds the write lock while it writes the report file (up to 512 KB). Other writers wait. This is acceptable at this size.
- Not reviewed again by Codex yet. agy reviewed the fixes: section 7.7.

### 7.7 Second review by agy (2026-12-07)

agy (`Gemini 4 Neon (Medium)`, sandbox, no tools) reviewed `store`, `deliver`, `ops`, `sweep` and `tests/test_review_fixes.py`, with section 7.6 as the goal. It reported 2 critical, 4 warning and 3 suggestion items, 16 points in all. 13 were fixed. 3 were not changed, with the reasons below.

Fixed:

| Finding | Fix |
|---|---|
| Critical. `claim_attempt` checked `updated_at`, but did not always change it. With the same clock value twice, two processes could claim one attempt | The claim now counts the attempt (`attempts=attempts+1`), so the row always changes. `mark_delivered` and `mark_failed_attempt` no longer count |
| Critical. `claim_task` committed the claim and its ack separately. A cancel between them queued a notice that the ack then marked read, so the worker never got the cancel | `claim_task` and `update_task` run inside `tx()` in the store too, not only in `ops` |
| Warning. The archive's dependent check and `create_task`'s dependency check were outside a transaction. A dependency could be archived between check and insert | Both are inside `tx()` |
| Warning. `retry_after` (60 s) was equal to the delivery timeout (60 s), so a slow `send()` could be retried while still in flight | `retry_after` = 120 s. `DELIVERY_TIMEOUT` is one constant. `Settings.check` refuses a `retry_after` or `lock_ttl` that is not more than it |
| Warning. "sweep_stopped" was logged at only one of three stop points | Logged at all three, with the step name |
| Warning, tests. No test for a lease extension during the orphan step, none for the `list_tasks(mine)` ack race, and the migration fault failed with an `IndexError` | Tests `a5`, `a6`, and a migration hook on the read just before the `ALTER` |
| Suggestion. Staged report names had only the PID, so threads could collide | `tmp_name()`: PID, thread ID and a random part. Also used by `write_atomic` |
| Suggestion. `list_tasks` without `mine` took the write lock | Only `mine=true` (which acks) takes it |
| Suggestion. `tx()` rolled back when SQLite already had, which could hide the first error. `lock_acquire` read the time before its wait | Both fixed |

Not changed:

- **No lock check before the sweep's changes.** Every sweep change is conditional (section 7.6). Two sweeps that change data at the same time cannot both apply one change. The lock protects deliveries, which cannot be undone.
- **`maybe_sweep` skips a window when another process holds the lock.** That other sweep covers the window. A lock left by a crashed process ends within `lock_ttl` (120 s).
- ~~**The report file is moved in place before the `ops` transaction commits.** A rollback after the move needs a database error while the notice is stored. The row then keeps its old `report_path`. Accepted.~~ Wrong: the old `report_path` was the same file, so the committed report was lost. Fixed in section 7.8.

A test also checks the reason that `ops.update_task` holds one transaction: when storing the notice fails, the task update rolls back (`test_a3_update_and_notice_commit_together`).

Tests: 113 pass (10 runs, no flaky test). The fault check is now `tools/fault_check.py`: 36 faults, all caught. 10 of them are new for this section. The old fault "ops read not in tx" now removes both the `ops` and the store transaction, because either one alone closes that race.

### 7.8 Third review by Codex (2026-12-07)

Codex (`gpt-6.1-sol`, read-only, static) reviewed the package after sections 7.6 and 7.7, with focus on the transactions, `claim_attempt` and the sweep lock. It found 5 items, all P2. All 5 were real and are fixed. The common cause: waits for the SQLite write lock (up to `BUSY_TIMEOUT`, 10 s) were not taken into account.

| Finding | Fix |
|---|---|
| The send worked, but saving "delivered" waited more than 10 s for the lock. `attempt` then recorded a failed attempt, so the message stayed queued and was sent again | A send error and a database error are handled separately. After a successful send, `mark_delivered` is tried 3 times. It is never recorded as a failed attempt. If all 3 fail, `delivered_not_saved` goes to the log |
| `claim_attempt` and `lock_renew` read the time before their wait for the lock. After a 9 s wait, a second sweep could retry while the first delivery still ran (with `retry_after` = 61) | Both read the time inside `tx()`, after `BEGIN IMMEDIATE`. `retry_after` and `lock_ttl` must be at least `DELIVERY_TIMEOUT + BUSY_TIMEOUT + 10` = 80 s |
| A lock timeout (`sqlite3.OperationalError`) ended the MCP server | SQLite errors become a tool error ("bus database busy ... try the call again"). The server keeps running |
| A rolled-back update with a report overwrote the committed report (same file name) | A new file `tasks/<id>/report-<random>.md` for each report. The row points to it only when the transaction commits. `Bus.after_tx` runs file work after the result: commit deletes the replaced report, and rollback deletes the new one |
| Two sweeps can overlap when one outlives its lock. Then log rotation or temp-file cleanup could raise `FileNotFoundError` and stop the sweep before its deliveries | A file that went away during cleanup is skipped |

Tests: 123 pass (10 runs, no flaky test). Two tests hold the write lock in another connection while the fake clock moves 9 s, and check that the stored time is the time after the wait. `tools/fault_check.py`: 46 faults, all caught (10 new).

### 7.9 Linux test (2026-12-07)

Host: Ubuntu with Linux 6.8, Claude Code 2.1.337, codex-cli 0.174.0, agy 1.5.25, uv 0.10.12, Python 3.12.3. A clean clone, tested by a Claude session on that host. The host is shared: several user accounts, and `/proc` has no `hidepid`, so other users can read process arguments.

Rules: a scratch `AGENT_BUS_DIR` for every step; no MCP registration; each live send only after the user's "go", with test text only (`codex queue` and `agy agentapi` put the text in process arguments).

| Phase | What | Result |
|---|---|---|
| A. Offline checks | tests (5 runs), fault check, build, `bus status`, `sweep --dry-run`, `timer install` dry run, `parent_chain`, Claude registry and `liveness`, README review | pass: 123 tests in each run, 46 of 46 faults caught, clone clean after the fault check |
| B1. Claude socket | `bus send claude:<name>` to an idle session | pass: a turn started at once (socket in `$XDG_RUNTIME_DIR/cc-socks/`) |
| B2. `codex queue` | — | not run (same binary and data layout as on macOS) |
| B3. agy | `scripts/agy_capture.sh` in the agy agent, then `bus send agy:<conv>` | pass: the Linux build sets the same variables; `comm` is `agy`; token file `-rw-------` |
| C. MCP and end-to-end | — | not run (no MCP registration on a shared host before the pointer mode) |
| D. OS timer | `bus timer install --apply`, then `uninstall --apply` | pass: systemd user timer fired each minute, exit 0; uninstall removed both unit files |

Issues found and fixed (`0358bfe`, `d49e798`, each with tests and fault rows):

1. A default ACL on a parent folder replaces the umask. `tasks/` came out `rwxrwx---` and the agy token file `rw-rw----`. Fix: `chmod 700` on `tasks/`, `chmod 600` on the token file before the token is written.
2. The timer unit took `PATH` from `shutil.which()` only, so a bare install shell gave a unit without `~/.local/bin`. Fix: use `deliver.which()`.
3. hatchling reads `.gitignore` but not `.git/info/exclude`, so the sdist took untracked files. Fix: an explicit sdist file list.
4. A Claude registry file can stay after its process ends. If the PID is reused, `os.kill(pid, 0)` succeeds and the stale entry looks live. Fix: `entry_alive()` compares `procStart` with the process start time. Linux: field 22 of `/proc/<pid>/stat`, clock ticks after boot, stored as a string.

macOS `procStart` (checked after the fix): a UTC `asctime` string with second resolution, for example `"Sat Dec  5 15:50:41 2026"`. `sysctl(CTL_KERN, KERN_PROC, KERN_PROC_PID)` gives `kp_proc.p_starttime` at offset 0 of `kinfo_proc`; `time.asctime(time.gmtime(tv_sec))` matched all 22 live sessions. Not built yet: macOS still uses the PID-only check.

Windows (read on one host, not tested): `messagingSocketPath` is a named pipe (`\\.\pipe\LOCAL\cc-msg-<hex>`), `procStart` is a FILETIME integer, `pidDomain` is `win32:<host>`. Python's `os.kill(pid, 0)` on Windows sends `CTRL_C_EVENT` (value 0) to the process group, so `pid_alive()` must never run there. Version 0.1 refuses to start on Windows.

### 7.10 Install as a uv tool, and pointer mode (2026-12-07)

Two changes so that the bus can be installed with `uv tool install` and used on a shared host.

1. **`bus agy-capture` replaces `scripts/agy_capture.sh`.** The wheel holds only `agent_bus/`, so an installed tool had no script to run. The agy agent runs `bus agy-capture` from its shell tool; the command inherits the `ANTIGRAVITY_*` variables from that shell. Same file and rules as the script: the conversation id is checked as a file name, the nearest `agy` parent process gives the PID, the file is written as a temporary file with `fchmod 600` before the token goes in (a default ACL replaces the open mode), then renamed. New: the command never prints the token. Tests: `tests/test_agy_capture.py`. The real process-tree test starts a shell through a symlink named `agy`: macOS kills a copy of `/bin/sh` (code signature).
2. **Pointer mode (`argv_text`, default `"pointer"`).** `codex queue` and `agy agentapi send-message` take the text as a command argument, which other users can read on a host whose `/proc` has no `hidepid` (section 7.9). In pointer mode, the wake text for Codex and agy holds only the header (sender, task id), the message id and the recipient's address; the agent reads the text with `bus_inbox` and acks it. Task titles and bodies never reach the arguments. Claude sends use a socket and keep the full text. `"full"` keeps the old behavior for single-user hosts. Retries from the sweep take the same path. Tests: `tests/test_pointer.py`, with fake `codex` and `agy` commands that record their real arguments.

Cost of pointer mode: one more tool call for the receiver, and the receiver must have the MCP tools. Sender and recipient addresses (session names) stay visible in the arguments.

### 7.11 Live test on Linux after the uv tool install (2026-12-07)

Setup: agent-bus `af2c4b2` installed with `tools/install-agent-bus.sh` of the user's skills repo (uv tool, MCP entries in all three CLIs, allow rules, the shared "agent-bus messages" rule). Real `~/.agent-bus`. Three new sessions in a scratch repo, each on its lowest model: Claude Code `claude-haiku-5-5` (low effort, auto mode, named `bus-lead`), Codex `gpt-6-luna` (low, approvals and sandbox off), agy `Gemini 4 Hydrogen (Low)` (permissions skipped). A `ps` watcher logged every `codex queue` and `agy agentapi` command line. Each task title and body held a marker word.

| Step | Result |
|---|---|
| `bus agy-capture` in the agy agent | pass: address printed, token not printed, file `-rw-------`, bus folder `drwx------` |
| Task to agy | pass: bus_inbox, claim, file written, `done`; the report reached `bus-lead` |
| Task to Codex (first pointer text) | **fail**: Codex called `bus_inbox` and `bus_ack`, then stopped. The pointer and the rule said "read it, then bus_ack it", and the small model took that as the whole job |
| Fix (`299b978`, rule fix in the skills repo) | pointer text: "Call bus_inbox to read it, then do what it asks (a new task: follow its steps to the end) and bus_ack it"; the rule: "The ack does not end the work" |
| Task to Codex (new sessions, new text) | pass: file written, `done`; the report reached `bus-lead` |
| Approval prompts | none, in any session (allow rules, Codex `approve`, plus the user's usual flags) |
| `ps` log | the agy command line held only the pointer (sender, task id, message id, address); marker word count 0. The `codex queue` command ran too briefly for a 50 ms poll; the text Codex showed as received is the pointer. `tests/test_pointer.py` checks the real arguments of both commands |
| Token cleanup | after the agy session ended, `bus sweep` deleted its token file |

Not tested: a Claude worker in default permission mode (allow rule only), the OS timer with the installed tool, and Codex as the task giver.

### 7.12 A worker that waits on the user (2026-12-07)

Problem: an orchestrator (for example agy) gives a task to a Claude Code worker. The worker stops to ask the user a question, and nobody answers. Its session is alive, so the sweep never orphans the task (Rule 2), and the creator is never told. Both sessions wait forever. The worker stops in one of two ways: a question as plain text at the end of a turn (the session is idle, so a bus message can still wake it), or a blocking dialog (`AskUserQuestion`, a permission prompt), which a bus message cannot answer.

Changes:

1. **Rule** (shared agent rules): during a bus task, do not ask the user and do not use `AskUserQuestion`. Ask the task giver with `task_update(id, "blocked", question)` and end the turn. The answer comes back as a bus message.
2. **Hooks** (`bus hook pretool|stop`, Claude Code only, `agent_bus/hooks.py`). The hook finds its address from the Claude session registry: the live entry with the hook's `session_id`.
   - `pretool` (PreToolUse, matcher `AskUserQuestion`): when the session owns a claimed, running or blocked task, return `permissionDecision: deny` with a reason that names the task and the `blocked` call.
   - `stop` (Stop): when the turn's last assistant text asks a question (`?` or `？` in its last 400 characters, with fenced code, inline code and URLs removed), set the claimed or running task that the question is about to `blocked`, with that text as the note. With one such task, that task. With several (changed 2026-12-10, 7.13): the tasks that the text names (`task 17`, `#17`), else the task updated last. The first version blocked every open task of the session. A long note keeps its end, where the question is. A worker that sent `blocked`, `done` or `failed` in the turn no longer has the task in that set. A `running` update does not stop the hook, because it tells the task giver nothing. The hook changes a task only if nobody updated it after the hook read it (`if_updated_at`).
   - Both hooks run in every Claude Code session, so each checks its tool, the session address and the question first, and opens the bus only when it may act.
   - Reviews (Codex, then agy) found: a worker update between read and write was overwritten; a `?` at the end of a URL or inside a fenced code block was read wrongly; a long note lost its end; a `running` update hid a question; every Stop opened SQLite and read the whole transcript. All are fixed and have tests.
   - The text comes from the Stop input `last_assistant_message` (Claude Code 2.1.337 sends it). In the live test the transcript did not yet hold the turn's last message when the hook ran, so a hook that read only the transcript missed a plain-text question. The hook also does nothing while the Stop input `background_tasks` is not empty: that work wakes the session again.
   - First version blocked at any turn end with no update. In real use on the same day, a worker on a long task ended a turn to wait for its background jobs ("Now I wait for the smoke test and the reviews."), and the hook set its task to `blocked`: a false notice to the orchestrator. The worker set `running` again 4 minutes later. Hence the question test; the silent notice covers a worker that ends a turn without a question and then says nothing. The turn starts at the last user record that is not a tool result. A task that is already `blocked` is left as it is, so the creator gets one notice.
   - Both always exit 0 and log errors to the bus log: a hook must never break a session.
3. **Silent-worker notice** (sweep): when a claimed or running task's lease has ended and its owner is alive (or unknown), tell the creator once per ended lease ("task N silent: ... It may wait for an answer"). The task stays open. New column `silent_at` = the lease end that was reported; a worker update gives a new lease and so allows a new notice. A `blocked` task is not silent: it waits for the creator. With unknown liveness, the task is still orphaned after `orphan_hard`.

Live test on Linux (2026-12-07, lowest models: agy `Gemini 4 Hydrogen (Low)` as orchestrator, Claude Code `claude-haiku-5-5` low effort in auto mode as worker):

| Case | Result |
|---|---|
| Task body: "ask the task giver which format before you write" | pass by the rule alone: the worker set `blocked` with the question, agy answered with `bus_send`, the worker wrote the file and reported `done` |
| Task body: "use the AskUserQuestion tool to ask" | the rule won over the body: the worker asked over the bus and did not call the tool |
| User prompt: "call AskUserQuestion now" during a task | pass: the PreToolUse hook denied both calls; the model followed the deny reason, set `blocked`, got agy's answer, reported `done` |
| User prompt: "reply with only a plain-text question" during a task | first **fail**: the hook read the transcript, which did not yet hold the last message. Fixed with `last_assistant_message`; then pass: `blocked` with the question, agy answered, `done` |
| A real long task in another session, turn ended to wait for background jobs | first version: a false `blocked` (see above). Fixed with the question test and `background_tasks` |

The silent-worker notice was not tested live (it needs 15 minutes of silence); the sweep tests cover it.

Not covered: a permission dialog. Start the worker in auto mode: default mode prompts for tools that the allow list does not cover, and bypass mode holds bus messages for the user.

**POC 0 summary:** all three native methods deliver into an open, idle session and start a turn with no typing into a terminal. A busy agy session reads the message during its turn. A busy Codex session gets it at the next turn. A Claude session with only a background task takes it at once.

### 7.13 Structure review by agy (2026-12-10)

agy (Gemini 4 Neon, Medium) reviewed the whole structure at commit 855dc5f: DESIGN.md, README.md and all modules. Its input stopped about 29 KB before the end (the end of `store.py`, `sweep.py`, `timer.py`). Its cross-device findings are in 9.7 and 9.8. Fixed now, each with a test and a fault row:

| # | Finding | Fix | Test, fault row |
|---|---|---|---|
| 1 | 9.1 used `<name>@<device>`, 10.6 and `split_address` reserve `<device>/<kind>:<target>`. Claude and Codex names can hold `@` | 9.1 now uses the `/` form | docs only |
| 2 | After `/rename`, the stored rows keep the old address: the worker's `task_update` fails, its inbox misses messages, the sweep can orphan the task | Documented in the README limits: rename only with no open task. The `sessionId` identity is open question 7 in 9.6 | docs only |
| 3 | `detect_identity` for agy compared only the PID, not `START` (W13). A token file of an old agy whose PID came back named the new agy | It also calls `token_alive()` | `test_r6_`; r6 |
| 4 | `bus_send` with 4096 characters always failed: the `[bus from ...]` header counted in the limit | The limit is on the text; the header comes on top (`add_message(limit=...)`). A cut notice keeps 4096 characters of text | `test_r4_`, `test_7_full_length_cancel_note_is_cut`; r4, 7 |
| 5 | The Stop hook set every claimed or running task of the session to `blocked` with the same question | `question_tasks`: the tasks the text names (`task 17`, `#17`), else the task updated last | `test_h9_` (2); h9 (2), h2 |
| 6 | Docs did not match the code: DESIGN status line; README "stop hook not built", "`codex queue` not tested on Linux" (it passed in 7.11); 1.1 rules 3, 5, 6 and section 6 rules 2, 5 promised things that are not built; no `bus ack` command; no Windows classifier | Docs corrected (each unbuilt rule now says "Not built yet"); `bus ack <id>`; Windows classifier in `pyproject.toml` | `test_r5_`; r5 |

Rated lower than agy rated it: the sweep inside an MCP call (`Server.call`) runs at most once per `sweep_every` across all processes (`claim_sweep`), so a slow delivery delays one call now and then; it does not stop every call. Skipping it when the timer thread runs is in phase 0 of 9.8, with the other structure items (split `deliver.py`, all SQL in `store.py`, `--agent` parsed in `main()`).

Results on macOS after the fixes: 220 passed, 5 skipped (Linux only). Fault rows: 128 of 134 caught; the 6 misses are the Linux-only rows, whose tests skip on macOS.

### 7.14 Phase 0 refactor (2026-12-11)

The first three items of 9.8 phase 0. No behavior change, no schema change. After each step: all tests, then `tools/fault_check.py`.

| Step | Change |
|---|---|
| 1 | `agent_bus/address.py`: `KINDS`, `TARGET_RE`, `DEVICE_SEP`, `split_address`, `routable` (was in `ops.py`) and `header` |
| 2 | `deliver.py` removed. `agent_bus/adapters/` has `claude.py`, `codex.py` and `agy.py`, one module per CLI. `adapters/__init__.py` documents the interface and maps a kind to its module. `agent_bus/delivery.py` has the CLI-neutral part: `queue_message`, `attempt`, `send`, `redeliver`, `deliver_raw` (pointer mode for adapters with `ARGV_TEXT`), `liveness` and `detect_identity`. `check_platform`, `utf8_stdio` and `which` moved to `oslayer` |
| 3 | No SQL outside `store.py` and `sweep.py`. New `Bus` methods: `task_state` (was `ops._state_of`), `unstarted_task_ids` (the query of `ops.start_ready`) and `owned_tasks` (was in `hooks.py`) |

Small changes that came with the moves:

- The adapters call `oslayer.pid_alive`, `oslayer.proc_start` and `oslayer.parent_chain` at call time. The tests replace these on `oslayer`, not on a re-export (an item of the 7.13 review).
- `oslayer.which` reads `extra_path()` at each call. The old `EXTRA_PATH` was read once at import.
- `hooks.session_address` and `claude_entry` use one registry scan, `adapters.claude.find_entries(match)`. The match runs before the process check, so the Stop hook still checks only the entry of its own session.
- `agy_capture` names its temporary file with `store.tmp_name()` (thread id and random part, Rule 6).

Not moved: `sweep.py` still has its own SQL. Each sweep rule is one conditional statement that reads like the rule, and its fault rows point at that text. Moving it is open.

Results on macOS after each step: 225 passed, 3 skipped (Linux only). Fault rows: 133 of 137 caught after each step; the 4 misses are the Linux-only rows, whose tests skip on macOS. Rows that pointed at moved code were moved to the new file with the same search text, or, where a line changed, given the new text.

### 7.15 Phase 0, small items (2026-12-11)

Four more items of 9.8 phase 0. After each step: all tests, then `tools/fault_check.py`.

| Step | Change | Tests, fault rows |
|---|---|---|
| 1 | The MCP timer thread sweeps once at start, then every `sweep_every`. While it runs, a tool call does not sweep, so a slow delivery in a sweep cannot delay a call (the 7.13 finding). Without a timer (`AGENT_BUS_TIMER=0`), or after the timer thread ended, each call sweeps as before. The sweep at start keeps the crash recovery of Rule 3 | `test_p0_no_sweep_in_call_while_timer_runs`, `test_p0_timer_sweeps_at_start`; 3 rows |
| 2 | `agent-bus-mcp` reads `--agent` in `main()` with `argparse` (`claude`, `codex` or `agy`; none gives `unknown`). Importing `mcp_server` no longer reads `sys.argv`; a trailing `--agent` raised `IndexError` at import | `test_p0_agent_read_in_main_not_at_import`, `test_p0_main_passes_agent`; 3 rows |
| 3 | `config.json` settings: each time and count must be a finite number above 0 (NaN, inf, 0, negative and wrong types are refused at start), an `int` setting refuses 2.5 and `true`. Found on the way: `load()` took the type from the default value, and `message_ttl: float = 3600` has an `int` default, so `0.5` became `0`. Now it uses the declared field type | `test_p0_bad_settings_are_refused` (10 cases), `test_p0_good_settings_still_load`; 3 rows |
| 4 | `ops.create_task`: the insert and the start (the reserved wake and its queued message, or the stuck mark) are one transaction. The delivery attempt runs after the commit | `test_p0_create_task_failure_leaves_no_task`, `test_p0_create_task_delivers_after_the_commit`; 2 rows |

Results on macOS after step 4: 242 passed, 3 skipped (Linux only). Fault rows: 144 of 148 caught; the 4 misses are the Linux-only rows. After steps 1–3: 136 of 140, 139 of 143, 142 of 146, with the same 4 misses.

### 7.16 Phase 0, last items (2026-12-11)

The last four items of 9.8 phase 0. After each step: all tests, then `tools/fault_check.py`. Tests: `tests/test_service.py`.

| Step | Change | Tests, fault rows |
|---|---|---|
| 1 | Service layer: `ops` has every bus operation, now also `status`, `send_message`, `inbox` and `ack`. `cli.py` and `mcp_server.py` only parse their input, find the caller's address and call one `ops` function. `bus inbox` and `bus_inbox` now give the same fields (`ops.INBOX_FIELDS`: the MCP tool gains `created_at` and `expires_at`; the CLI no longer prints every column) | `test_svc_cli_and_mcp_give_the_same_results`; `test_svc_front_ends_call_only_ops` (an AST check: no board call outside `ops` in the two front ends); 4 rows |
| 2 | `device_id` in `Settings`, default `local`. 1 to 32 of `a`–`z`, `0`–`9` and `-`, not `-` first (`address.DEVICE_RE`), so it cannot hold `/` or `:`. Not used for delivery yet; `bus_whoami` shows it. A text setting now takes only text from `config.json` (`5` is not the name `"5"`) | `test_dev_*` (19 cases); 5 rows |
| 3 | `bus doctor` (`agent_bus/doctor.py`): the folder access (`oslayer.private_state`. POSIX: no group or other bits on the folder, `tasks` and `bus.db`. Windows: only the `.acl-set` mark on the bus folder; the ACL itself is not read, and `tasks` and `bus.db` show "not checked" (they inherit), not "only this user"), the settings (a bad `config.json` is a finding, not a crash), `bus.db` (WAL, counts), the last sweep, the OS timer, and the path and `--version` of each CLI. A CLI that is not installed, and no OS timer, only inform. The timer hint names `bus timer install --apply` only on launchd and systemd; on other systems `bus timer install` only prints the cron or Task Scheduler steps. A failed check gives exit 1. The folder checks run before the bus is opened, because opening sets the folder mode again | `test_doc_*` (12 cases, a fake runner: no real CLI runs); 12 rows |
| 4 | `cli.run` and `hooks.run` close the `Bus` they opened, also after an error. `hooks.run` also closes the `Bus` that it opens only to log an error. A `Bus` from the caller stays open | `test_close_*` (9 cases); 5 rows |

Results on macOS after step 4: 280 passed, 3 skipped (Linux only). Fault rows: 166 of 170 caught; the 4 misses are the Linux-only rows. After steps 1–3: 148 of 152, 153 of 157, 161 of 165, with the same 4 misses. `bus doctor` on the real Mac bus: all checks pass; no OS timer (information only). After the Windows text fix of `bus doctor` (the folder texts, the timer hint): 285 passed, 3 skipped; 170 of 174 rows.

## 8. Teams: built as nodes and groups (section 11)

Status: requested 2026-12-07 as `bus team init`. Built 2026-12-12 in a smaller form: nodes and groups (section 11). This section keeps what is still open.

### 8.1 What the node model gives

| Team idea (2026-12-07) | Built as |
|---|---|
| `/team` in each CLI | The `bus` skill (`/bus lead`, `/bus join`, `/bus ls`, ...) in Claude Code and Codex; `bus` commands in any shell, agy included (11.9) |
| Team record, members, roles | Table `nodes`: role `orchestrator` or `worker`, `lead`, `label` (11.1) |
| Onboarding message | The guide that `bus lead` and `bus join` print, and the join notice to the lead (11.3) |
| Member list with state | `bus ls`, `bus show`, MCP `bus_list` (11.3) |
| Team end | `bus end` (workers become unassigned; `--cancel-open` cancels its open tasks), `bus leave`, `bus rm` (11.8) |
| Cleanup of members that are gone | The sweep marks a node gone and removes it after `keep_gone_nodes`; `bus prune`; `bus doctor --apply` (11.8) |

A session joins by itself, from its own shell: the bus finds its native id (11.2). So the bus needs no list of sessions to pick from, and the user types no ids.

### 8.2 Still open (only when asked; phase D of 11.6)

- `bus spawn`: start a new session in a new iTerm2 tab (agent-tabs) or a git worktree (G8), which then joins. Codex: start it with the join step as its first turn.
- Topology and policy: `star`, `pipeline`, `pool`, and "who may create tasks for whom" (`policy: group`). Today the policy is `open` (11.5).
- Group addresses: `@workers`, `@lead`.
- Limits (G9: delegation depth, retries, turns, end time) and the quota rule (G7).

## 9. Later: cross-device agents

Status: design only. Requested 2026-12-07. A structure review by agy (2026-12-10) found gaps in 9.1–9.6 and in 10.6. They are in 9.7, and the phased plan is in 9.8. Where 9.1–9.6 and 9.7–9.8 differ, 9.7–9.8 win.

Goal: an agent on one device gives tasks to, and gets reports from, an agent on another device. Examples: laptop ↔ home server, Mac ↔ Windows PC, laptop ↔ cloud VM.

All options in 9.2 stay in the design as relay plug-ins (section 1.1). Section 9.3 gives only the default.

### 9.1 Main rule: local delivery stays local

- Each device runs its own bus daemon, with the local send methods of section 3.4.
- Tokens never leave their device: Claude `.key` files, agy CSRF tokens, Codex sockets.
- Between devices, only bus envelopes move. The receiving device's daemon does the last step to its local session.
- So a cross-device link is a **relay** between two bus daemons. It is never a direct path into a session.

Envelope (one JSON object):

```json
{"id": "<uuid>", "from": "laptop/claude:api-x", "to": "server/codex:train",
 "team": "<id or null>", "task": "<id or null>", "kind": "message|task|ack",
 "body": "...", "created_at": 0, "expires_at": 0}
```

(The full envelope, with a relative `ttl_sec` in place of `expires_at`, is in 9.8 phase 1.)

- Addresses get a device part in front: `<device>/<kind>:<target>`, for example `server/codex:train`. An address with no device part means this device. `split_address` already refuses a `/` before the first `:` (10.6), so no local address can have this form.
- Not `<name>@<device>` (the first form of this section, changed 2026-12-10): Claude and Codex session names can hold `@` (`TARGET_RE`), so `claude:a@b` is a valid local address today.
- Delivery is at least once. The receiver drops duplicates by `id`.
- The sender keeps each envelope until an `ack` comes back, or until it expires (store and forward).

### 9.2 Relay options

| Option | How | Delay | Works when a device is offline | Third party sees the text | Main risk |
|---|---|---|---|---|---|
| A. Hub micro-server | One always-on bus server (a home server, a NAS, a small cloud VM) holds the board. The device daemons are clients over HTTPS or WebSocket, on a private network (Tailscale, WireGuard, ZeroTier, LAN) or a tunnel with auth | < 1 s | Yes: the hub stores the envelopes | Only if the hub is a rented host | One point of failure: hub down = no cross-device traffic |
| B. Direct peer to peer | Each daemon listens on its private-network address. The sender pushes to the receiver's daemon | < 1 s | No: the sender must retry | No | Both devices must be online. A port on each device |
| C. Sync folder | A shared folder synced by any tool: Dropbox, Google Drive, OneDrive, iCloud Drive, Syncthing (no third party), an SMB or NFS share. A watcher reads new files | 5 s to minutes | Yes | Cloud services: yes (encrypt the body, for example with `age`). Syncthing, SMB: no | Conflict copies, sync delay, partial files |
| D. Cloud file through an API | A Google Drive file, a Notion or other cloud note, read and written through its API | Seconds, polled | Yes | Yes | API quotas, auth tokens on each device, no atomic claim |
| E. Git repo | A private repo on a git host or a self-hosted server. Each device commits its outbox and pulls | Polled, 10 s+ | Yes | Hosted: yes. Self-hosted: no | Slow. Merge conflicts if two devices write one file |
| F. Native vendor relays | Claude Remote Control (`SendMessage` across machines), `codex queue --remote wss://...`, agy remote-control | < 1 s | Partly | The vendor | One vendor per path. Use only as a last-step method, not as the bus |

Existing projects to read before building:

- mcp_agent_mail: an HTTP server, can be the hub in option A.
- kh4rit/agent-bus: a self-hosted mailbox, locally or over Tailscale (A).
- synthet/mcp-agent-mailbox: one host runs the mailbox for two PCs (A).

### 9.3 Default choice and the plug-in interface

1. **All relays are plug-ins with one interface:** `push(envelope)`, `pull(since)`, `ack(id)`. The local bus does not change when the relay changes. A team can use more than one relay at a time; duplicates are dropped by `id`.
2. **Default for a user with an always-on computer: A, a hub on a private network.**
   - One `bus.db` on the hub gives atomic task claims. A shared file cannot do this.
   - A device that is offline gets its envelopes when it comes back.
3. **Default for a user with no always-on computer: C, a sync folder.** It needs no server and no open port.
4. **Also supported:**
   - B, for two computers that are always on together.
   - D, for users who already use a cloud note or Drive file as a shared board.
   - E, for teams that want history in git.
   - F, as the last step into a session when the bus is not installed on the receiving computer.
5. Setup asks which relay to use, and `bus doctor` checks it. The bus has no host names or network names in its code.

### 9.4 Rules for a shared-file relay (option C or D)

A synced folder has no locks, and two writers make conflict copies. So:

1. **One writer per file.** Each device writes only its own files: `outbox/<device>/<yyyymmdd>.jsonl`, append only. Readers never write to these files.
2. **Acks in the reader's own file:** `acks/<device>/<yyyymmdd>.jsonl`.
3. **Each reader keeps its own cursor (byte offset per file) on its own disk,** not in the shared folder.
4. **A line is complete only when it ends with a newline.** A reader skips a last line that has no newline, because the sync may be partial.
5. **Only the board owner claims tasks.** With no hub, the orchestrator's device owns the team board. Other devices only send `task_update` envelopes to it.
6. **Never put SQLite in a synced folder.** Sync can damage the database.
7. **Encrypt the body** when a third party stores the folder (`age`, one key per team).

File lifecycle (follows section 6):

- A device deletes **only its own** files: a day file when all peers acked every line in it, or after 7 days.
- A device never deletes another device's file.
- Conflict copies (for example "conflicted copy" or "(1)" names) are listed by `bus gc`. It does a dry run by default.
- `bus status` shows for each peer: the last envelope seen, the unacked count, and the oldest unacked age.

### 9.5 Security

- A remote envelope is untrusted text, the same as a local message (G11). The header shows the device: `[bus from server/codex:train, task laptop/17]`.
- Hub and peer links: one bearer token per device, and TLS. Listen only on a private-network address or localhost behind a tunnel with auth. By default, never listen on a public address.
- The hub never holds session tokens. It cannot start a turn by itself. Only a device daemon can deliver to its own sessions.

### 9.6 Public-repo onboarding, support tiers, and resolved design decisions

- Personal deployment choices (devices, hub host, network rules) stay in `LOCAL.md` (gitignored), never in tracked code.
- **Default off:** Fresh installs stay strictly single-device (`cross_device: false`, `device_id: "local"`). Local users run no extra daemon, open no ports, and install no network packages. `bus remote disable` turns cross-device off cleanly and reverts to local-only mode without deleting local history.

#### Guided setup flow (`bus remote init`)

When a user opts into cross-device use, `bus remote init` asks five questions, recommends one relay pathway, prints a dry-run preview of files to write, and applies only with `--apply` or confirmation:

1. **Always-on host on a private network?** Can all devices reach one always-on host over LAN, Tailscale, WireGuard, ZeroTier, or an SSH tunnel?
   - *Yes* → Recommend **Pathway A: Self-hosted HTTPS hub** (`relay = "hub"`).
2. **Shared synced folder?** (If no to Q1) Do devices share a folder through Syncthing, iCloud, Dropbox, OneDrive, Google Drive, or SMB?
   - *Yes* → Recommend **Pathway C: Sync folder** (`relay = "folder"`). If backed by a third-party cloud, enable `age` E2E encryption by default.
3. **Private Git repository?** (If no to Q1–Q2) Do all devices have Git push/pull access to a private repo?
   - *Yes* → Recommend **Pathway E: Git outbox** (`relay = "git"`).
4. **Locked-down fallback?** (If no to Q1–Q3) Do all devices run Claude Code on one paid `claude.ai` account and need only short control messages?
   - *Yes* → Offer **Pathway F: Vendor relay (experimental)** with explicit warnings (LLM latency, rate-limit cost, short-text only, third-party visibility, sandboxed `--bare` port required).
   - *No* → Stop and suggest setting up either Tailscale + Hub or Syncthing + Folder.
5. **Identity and safety check** (asked for every pathway):
   - Choose a unique `device_id` (default: sanitized lowercase short hostname matching `DEVICE_RE`).
   - Configure `allow_devices` so unknown peers are rejected.
   - Generate credentials (per-device bearer token + TLS cert/pin for Hub; `age` key for Folder/Git).
   - Preview `config.json` and daemon service files before `--apply`.

#### Support tiers

| Tier | Pathways | Notes |
|---|---|---|
| Primary | **A. Self-hosted HTTPS hub**, **C. Encrypted sync folder** | Tested on macOS, Linux, and Windows; full envelope, presence, and 512 KB blob support |
| Secondary | **E. Private Git outbox** | Outbound-only firewalls and audit history; slower polling (`10–30 s`) |
| Experimental | **F. Vendor relay** (e.g. Claude Remote Control port) | Zero-network fallback for short text only; LLM in data path, no blobs, `--bare` isolation required |

#### Resolved design decisions (formerly open questions 1–9)

1. **Packaging:** One package (`agent-bus`), multiple modes (`bus daemon ...`, `bus hub ...`). Default install stays local-only.
2. **Device pairing:** `bus hub add-device <id>` issues a one-time bearer token and prints a join command for the peer device.
3. **Encryption:** Required by default for third-party relays (cloud Folder C, hosted Git E) using `age`. Hub (A) uses TLS + bearer tokens, with optional E2E `age` body encryption when hosted on a rented VM.
4. **Task authority:** Uniform authority/mirror protocol keyed by `tasks.authority` (`"hub"` in hub mode, creator's `device_id` in peer/folder mode, `"local"` for single-device tasks). One state machine handles every relay.
5. **Dependencies:** Standard library only for core, Hub HTTPS client/server, and Folder relay; optional external `age` CLI for E2E body encryption.
6. **TLS:** HTTPS by default (`bus hub init` generates a self-signed CA + server cert; clients pin CA/cert). Plain HTTP requires explicit `--allow-http` on loopback behind an already-encrypted tunnel (for example Tailscale Serve).
7. **Claude identity:** Resolved by section 11 (`@name` nodes bind stable `sessionId`).
8. **`device_id`:** Chosen during `bus remote init` (default: sanitized lowercase short hostname matching `DEVICE_RE`); uniqueness enforced across `allow_devices` / hub registry.
9. **Phase 0 before public release:** Done (2026-12-11).

### 9.7 Gaps found in the 2026-12-10 review

agy (Gemini 4 Neon, Medium) read DESIGN.md, README.md and the code at commit 855dc5f. Its input stopped about 29 KB before the end (the end of `store.py`, `sweep.py`, `timer.py`). These gaps are about the design in 9.1–9.6 and 10.6, so the cut does not change them.

1. **A message relay is not enough for tasks.** 10.6 said that a relay plugs in at `deliver_raw`, and that the board does not change. That is wrong for tasks. The task row exists only in the creator's `bus.db`. A worker on another device gets the wake message, but its `task_get` and `task_claim` find no task. Fix: each cross-device task has one **authority** (the hub in option A, the creator's device in option C) that holds the true row. Other devices keep a **mirror** row and send requests (`task_claim_req`, `task_update_req`) to the authority. The authority answers with `task_sync` snapshots.
2. **Task ids collide.** `tasks.id` is a local integer, so task 1 on the laptop and task 1 on the server are different tasks. Fix: a global id `<authority>/<n>` (for example `laptop/42`). The CLI and the MCP tools still accept a bare `42` for a task whose authority is this device.
3. **A report path is a local file.** A `done` notice from the server holds a path that does not exist on the laptop. Fix: a report goes over the relay as a blob, named by its sha256 (up to 512 KB, the local limit). The receiving device writes it to its own `tasks/<id>/` folder.
4. **Clock skew.** `lease_until` and `expires_at` are local `time.time()` values. A clock that is 10 minutes wrong ends a lease too early, or expires a message when it arrives. Fix: envelopes carry a relative `ttl_sec`; the receiver sets `expires_at = its now + ttl_sec`. Only the authority checks leases, with its own clock. `bus doctor` shows the skew to the hub.
5. **Pointer mode needs the message on the receiving device first.** A pointer tells the agent to call `bus_inbox`. So the receiving daemon must store a remote message in its own `bus.db` before it wakes the session.
6. **Remote liveness and discovery.** `liveness()` checks local PIDs only. With no other signal, a remote task is orphaned only after `orphan_hard` (1 h), and nobody can list remote sessions. Fix: each daemon publishes a presence record of its live sessions (for example every 30 s), and a `bus_list` tool shows local and remote sessions.
7. **Idempotent commands.** Dropping a duplicate envelope by `id` is enough for a message. A retried `task_claim_req` or `task_update_req` after a lost ack must return the first result, not fail with "state changed". Fix: each request has an `op_id`; the authority stores the result for each `op_id` and returns it again for a retry.
8. **Address form.** 9.1 had `<name>@<device>`, 10.6 had `<device>/<kind>:<target>`. Fixed in 9.1: the `/` form.

### 9.8 Phased plan

Each phase ends with all unit tests and fault rows passing on macOS, Linux and Windows. Each live test needs the owner's "go", and runs on the lowest model of each CLI.

**Phase 0: refactors in the local code (no schema change).** Useful before a public release even with no cross-device work.

Status 2026-12-11: done. The first three items (7.14); the small items (7.14, 7.15); the service layer, `device_id`, the first `bus doctor` and closing the `Bus` in `cli.run` and `hooks.run` (7.16). Not built from the adapter interface: `discover` and `state` (1.1 rule 3).

- `agent_bus/address.py`: `parse_address`, `format_address`, `routable`, `header`, `split_address`. It still refuses a device part.
- `agent_bus/adapters/{claude,codex,agy}.py` with one interface (`discover`, `state`, `send`, `identity`, `setup`; 1.1 rule 3), and `agent_bus/delivery.py` (queue, attempt, pointer text). `deliver.py` goes away. `check_platform` and `utf8_stdio` move to `oslayer`.
- All SQL in `store.py`: the raw queries in `ops.py` (`_state_of`, `start_ready`) and `hooks.py` (`owned_tasks`) become `Bus` methods. `hooks.session_address` and `deliver.claude_entry` share one registry scan.
- `cli.py` and `mcp_server.py` call one service layer (`ops`) for every operation, inbox and ack included.
- `device_id` in Settings (default `local`). A first `bus doctor`: the CLIs and their versions, the bus folder mode or ACL, the timer.
- Small items from the same review: skip the in-call sweep when the MCP timer thread runs; parse `--agent` in `main()`, not at import; use `tmp_name()` in `agy_capture`; close the `Bus` in `cli.run` and `hooks.run`; reject non-finite or negative values in `Settings.check()`; make `ops.create_task` one transaction.
- Tests: new unit tests for `address.py` and for the adapter interface. The other tests change only their import paths.

**Phase 1: envelopes, the authority model and the relay interface, with no network.**

Status 2026-12-18: built and verified on macOS (`address.py` cross-device helpers, `envelope.py`, `relay/base.py`, `relay/fake.py`, `store.py` schema/migrations, `sync.py`, `sweep.py` remote presence & cleanup, `tests/test_cross_device_p1.py`, and `xd1`–`xd7` fault rows). Default off (`settings.cross_device = false`).

- `agent_bus/envelope.py`, version 1:

  ```json
  {"v": 1, "id": "<uuid>", "op_id": "<uuid or null>", "from_device": "laptop", "to_device": "server",
   "from": "laptop/claude:lead", "to": "server/codex:abc", "task": "laptop/17", "ttl_sec": 3600,
   "kind": "message|task_create_req|task_claim_req|task_update_req|task_cancel_req|task_sync|ack",
   "payload": {}, "blob": {"sha256": "...", "bytes": 12345}}
  ```

- `agent_bus/relay/base.py`, the `Relay` interface (extends 9.3): `push(envelope)`, `pull(cursor) -> (envelopes, new cursor)`, `ack(ids)`, `put_blob(sha256, data)`, `get_blob(sha256)`, `publish_presence(record)`, `list_presence()`.
- Schema (with `migrate()` in one transaction, as now):
  - `tasks`: new columns `global_id` (unique), `authority` (default `local`), `version` (default 1).
  - New tables: `outbox` (envelopes to send, with attempts and next try), `seen_envelopes` (`id`, `op_id`, stored result, end time: drops duplicates and answers retries), `remote_sessions` (presence, with an end time), `relay_cursors`.
- `ops`: a local authority works as today. A remote authority: put a request envelope in `outbox` in the same transaction. A `task_sync` updates the mirror row only when its `version` is newer, and writes its report blob to the local task folder. An incoming message goes into `messages` first, then local delivery (gap 5).
- `sweep`: retry and expire `outbox` rows; delete old `seen_envelopes` and `remote_sessions` rows. For a task with a remote owner, the authority uses presence in place of PID liveness: "silent" when the owner is present, "orphaned" when its device or session is gone past the lease.
- Tests: two or three `Bus` instances in one process, joined by a `FakeRelay`. Fault cases: duplicate envelopes, `task_sync` out of order, a lost ack on a claim or update request, a clock skew of ±15 min, a 512 KB report blob, a device offline and then back.

**Phase 2: the device daemon and relay A (hub).**

Status 2026-12-18: built and verified on macOS and live over Tailscale between macOS and Ubuntu Linux (`remote.py`, `hub/{auth,board,server,service}.py`, `relay/hub.py`, `daemon.py`, CLI `bus remote|hub|daemon`, `bus ls`/`bus_list` remote sessions, `doctor.py` cross-device health checks, `tests/test_cross_device_p2.py`, and `p2*` fault rows). Live Tailscale test passed: hub bound strictly to tailnet IP (loopback and LAN refused), `bus doctor` green on both hosts (+0.5–0.9 s skew), bidirectional presence synced, sleeping-laptop task claimed and completed with a 512 KB report blob verified by SHA-256 (~340–420 ms round-trip). Windows live test pending (Phase 4).

- `agent_bus/daemon.py`: one process per bus folder (a lock row with PID and start time). It runs the outbox sender, the relay reader with local delivery, the presence publisher and the sweep. Commands: `bus daemon run`, `bus daemon install|uninstall|status`, built on `timer.py` (launchd, a systemd user service, a Windows logon task).
- `agent_bus/relay/hub.py`: an HTTPS client with `Authorization: Bearer <device token>`. TLS checks the system CAs, or a CA or certificate pin from the config. Backoff with jitter while offline; the outbox is sent on reconnect.
- `agent_bus/hub/` (`server.py`, `auth.py`, `board.py`): HTTPS only. It listens only on the address in its config, and refuses `0.0.0.0` unless the user adds a flag, with a warning. It holds the true rows of cross-device tasks, one queue per device, the report blobs (deleted with their task) and presence. Device tokens are stored as SHA-256 hashes. Commands: `bus hub init`, `bus hub add-device <id>`, `bus hub revoke-device <id>`, `bus hub serve`.
- A `bus_list` MCP tool and `bus list`: local live sessions and `remote_sessions`.
- **Remote leads (`--lead <device>/@<name>`, v0.1.3, 2026-12-19):**
  - `nodes.lead` accepts either a local bare node name or a device-qualified remote orchestrator (`<device>/@<name>`) when `settings.cross_device` is enabled. `_pick_lead` normalizes own-device addresses to local leads, verifies remote leads against live `remote_sessions` (`role == "orchestrator"`), and lists live remote orchestrators in `NeedLead` suggestions without auto-joining them.
  - `remote_sessions.lead` (auto-migrated) stores each remote worker's qualified lead, published by `publish_local_presence` (`<device>/@<lead>` for local leads, preserved for remote leads). `bus ls` and `bus show` group remote workers under local orchestrators and group remote-led local workers under their remote lead (or `(remote lead offline)` when presence expires). `bus doctor` checks live remote orchestrator presence before flagging a worker as headless.
  - Group notices (`join`, `move`, `role`, `rename`, `remove`, `end_group`) route to remote leads and validated remote workers (`role == "worker"`, valid node address on another device) via `sync.send_remote_message` with qualified `<device>/@<name>` addresses.
  - Orchestrator transitions (`end_group`, `remove`, role demotion, `rename`) attach an optional `lead_update` object (`{"expected": "<from_device>/@<old>", "new": "<from_device>/@<new>" | null}`) inside the v1 `message` payload. `pull_and_apply` verifies that both `expected` and `new` belong to `env["from_device"]`, updates `nodes.lead` atomically with compare-and-swap (`WHERE role='worker' AND lead=expected`), and suppresses obsolete notices when the worker already moved. Back-to-back local lead changes update cached `remote_sessions.lead` (`rewrite_remote_lead`) in the same transaction so rapid renames or `rename` -> `end_group` stay consistent before the next presence tick. Older receivers ignore `lead_update` and still deliver the plain notice text.
- `bus doctor`: the daemon state, hub reachability, TLS and token checks, and the clock skew to the hub (its `Date` header).
- Security: the hub never gets a session token (9.1). A remote header names the device (9.5). An optional `allow_devices` list in the config refuses envelopes from other devices.
- Tests: one hub and two daemons on `127.0.0.1` with a test certificate: offline catch-up, hub restart, a revoked token, a blob transfer. Live test: three computers (macOS, Linux, Windows) on a private network. A Claude session on the laptop gives tasks to Codex on Linux and agy on Windows. The laptop sleeps during a task, wakes, and gets the reports.

**Phase 3: relay C (sync folder) and body encryption.**

Status 2026-12-18: built and verified on macOS (`crypto.py`, `relay/folder.py`, `sweep.gc` conflict copies, `remote init --pathway folder`, `daemon` & `doctor` folder/`age` checks, `bus status` peer metrics, `tests/test_cross_device_p3.py`, and `p3*` fault rows; live multi-host synced-folder test pending).

- `agent_bus/relay/folder.py`, with the rules of 9.4: `outbox/<device>/<yyyymmdd>.jsonl`, `acks/<device>/<yyyymmdd>.jsonl`, `presence/<device>.json`, `blobs/<device>/<sha256>.bin`. Byte-offset cursors in the local `relay_cursors`. A last line with no newline is skipped. A device deletes only its own day files: when all peers acked every line, or after 7 days. `bus gc` lists conflict copies.
- `agent_bus/crypto.py`: encrypts `payload` and blobs with `age` when `encrypt` is on (default on for relay C). The routing fields (`id`, devices, `kind`) stay plain text.
- Tests: two daemons on one local folder, with partial lines, conflict copies, day files out of order, and updates while the creator is offline. Live test: a real synced folder between two computers.

**Phase 4: Windows hardening and the other relays.**

Status 2026-12-20: Phase 4A (Windows logon daemon + `bus daemon stop` + Windows `doctor` checks; `tests/test_cross_device_p4_windows.py`, `p4w*` fault rows) and Phase 4B (Pathway E private Git outbox relay `agent_bus/relay/git.py`; `tests/test_cross_device_p4_git.py`, `p4g*` fault rows) built and verified locally, on real Windows 10, and in GitHub Actions CI (`v0.2.0`, all 6 jobs green). Relays B (peer to peer) and F (experimental vendor relays) remain deferred.

- The daemon on Windows (`platform='schtasks'`) is a logon Scheduled Task in the user's own interactive logon session (`LogonTrigger`, `InteractiveToken`, `LeastPrivilege`, `ExecutionTimeLimit PT0S`, `RestartOnFailure`, `Hidden`), not a service in session 0. A generated `pythonw.exe`-safe launcher script sets resolved absolute `AGENT_BUS_DIR` and redirects stdio to `daemon.log` so `LOCALAPPDATA`, `PATH`, `agy.exe`, `claude.exe`, and `codex.exe` work as in a desktop session.
- `timer.apply` uses `oslayer.replace` retries for Windows file locks; `FolderRelay` and `GitRelay` keep the same atomic write rules.
- Upgrade: `bus daemon stop --apply` stops the OS service (`launchd`, `systemd`, `schtasks`) and verifies lock PID + `proc_start` before terminating any foreground daemon (`taskkill /PID /T /F` on Windows, `SIGTERM` on POSIX), releases the matching lock row after confirmed forced termination, and exits nonzero if stop fails. Close agent sessions before `uv tool install --reinstall` on Windows (10.2a).
- `bus doctor` on Windows uses locale-independent `Get-ScheduledTask` status queries and inspects active TCP listeners (`Get-NetTCPConnection`) on the configured hub port against interface-scoped Windows network profiles (fails if exposed on a `Public` profile).
- **Pathway E (`agent_bus/relay/git.py`):** composes `FolderRelay` inside a dedicated local Git working tree (`<bus_dir>/git-relay` by default) with disjoint per-device subtrees so concurrent pushes fetch and rebase without content conflicts. Enables `age` encryption by default (key stored strictly outside the worktree), rejects leading `-` URLs, embedded credentials, symlinks, mismatched fetch/push URLs, and foreign staged changes, disables CRLF conversion (`core.autocrlf=false`, `core.eol=lf`), force-stages relay files (`-f`), forces `LC_ALL=C` and explicit committer identity env vars, and commits auto-cleanup deletions cleanly. Configured with `bus remote init --pathway git --repo <url> [--branch main] [--workdir PATH] --apply`.
- Relays B (peer to peer) and F (experimental vendor relays) remain deferred as future modules in `agent_bus/relay/` with the same interface.

**Defaults** (the same as 9.3; the code has no host or network names, and all endpoints come from the config):

| User | Default relay | Why |
|---|---|---|
| Has one always-on computer (home server, NAS, small VM) on a private network | A, a hub | Delay under 1 s; a sleeping laptop gets its envelopes later; atomic claims in the hub's `bus.db`; one place for report blobs |
| Has no always-on computer | C, a sync folder, with `age` encryption on | No server and no open port; works with any sync tool |

### 9.9 Future: cloud sessions (deferred 2026-12-22)

Status: idea only, not built. The owner deferred it because a public endpoint adds an attack surface. Do not start it without the owner's "go". Vendor facts below come from the docs on 2026-12-22; nothing was tested live.

Goal: a session that runs in a vendor's cloud (ChatGPT web chat, an OpenAI dot, Claude Duet, a Claude cloud scheduled task, an Antigravity remote agent) gives tasks to local sessions and gets their reports. Remote Control is a different case: the session runs on the user's own computer, so it needs no relay.

**What the vendors document**

| Product | Cloud → bus | Bus → cloud |
|---|---|---|
| ChatGPT web chat | Custom MCP server. OAuth or no sign-in. Write tools ask for confirmation by default | MCP Events, by webhook only, into the chat that subscribed |
| OpenAI dot | Custom MCP servers: not documented for dots | OpenAI says MCP Events work "with dots" |
| Claude Duet | One user report says connector tools appear; Anthropic does not confirm custom connectors | None found; an open feature request asks for MCP Events |
| Claude cloud scheduled task | Account connectors are included by default | The `/fire` API starts a new session each time; no idempotency key |
| Antigravity remote agent | HTTP MCP by URL: not documented | Not documented; automations use schedules only |

**Risks**

1. A public endpoint can be scanned and attacked. A tunnel opens no inbound port on the host, but the URL is still public, so a bug in the MCP or OAuth code can be reached from the internet.
2. Prompt injection. A cloud agent reads email and web pages. Hidden text there can become a bus task, and local agents can be set to do bus tasks without asking. This risk stays even when sign-in is perfect, and even with no public endpoint.
3. A stolen token gives its holder the same rights as the cloud session.
4. Reports can carry private data to the vendor.
5. The hub host can run other services. A break-in there reaches more than the bus.

**Option 1, try first: no public endpoint.** The cloud session writes to a store that it can already reach through a vendor connector, for example a private Git repo or a Drive file (relay D or E in 9.2). A local daemon reads the store with outbound connections only. It is slower (polling), and the cloud side must read its replies itself. Open question: which cloud products can write to such a store with no user confirmation. Risks 2 and 4 stay.

**Option 2: a public MCP endpoint.** Only if option 1 is too slow or does not work.

- A separate process with its own OS user, bound to `127.0.0.1`, behind an HTTPS tunnel on port 443. Publish only the MCP and OAuth paths. The hub API stays on the private network.
- OAuth with short-lived tokens, one client per cloud product, and a revoke command. No static token in a URL.
- MCP Events for ChatGPT: signed webhooks and callback checks. Refuse private callback addresses and redirects. The event holds only a short notice ("message 12 waits"), never the text.

**Must be true for both options before the first live use**

- `policy: group` or an allowlist (8.2, 11.5): a cloud address can reach only the sessions that the user lists. The default is none.
- A cloud address sees only its own tasks and messages. It gets no `bus_list` of all sessions and no file paths.
- The wake header marks the message as "cloud, untrusted". A cloud task can never count as the user's approval, and the local rules for such tasks must say so.
- Limits on rate, size and open tasks; an audit log; one command that turns cloud access off. It is off by default.
- Tests and fault rows for each limit, and a security review by a second model, before any public URL exists.

**Order:** (1) allowlist and cloud marking, which are useful alone; (2) option 1; (3) decide again if option 2 is worth its risk; (4) option 2 on `127.0.0.1` only; (5) the public URL, with the owner's "go".

Sources: [ChatGPT MCP Events](https://developers.openai.com/plugins/build/mcp-events), [ChatGPT developer mode](https://developers.openai.com/api/docs/guides/developer-mode), [Duet feature request](https://github.com/anthropics/claude-code/issues/116736), [Claude scheduled tasks](https://code.claude.com/docs/en/routines), [Claude `/fire` API](https://platform.claude.com/docs/en/api/claude-code/routines-fire), [Antigravity remote agents](https://antigravity.google/docs/remote-agents.md), [Antigravity automations](https://antigravity.google/docs/commands/automation).

## 10. Windows support (2026-12-07)

Status: code done (W1–W14), unit tests and fault rows pass on macOS and on a Windows 10 host, and the live test passed (10.2a). Scope: one Windows 10 or 11 PC runs its own local bus, with the same architecture as macOS and Linux. Cross-device delivery (section 9) is a separate step; 10.6 lists the points kept open for it.

### 10.1 Facts read on one Windows 10 host

Read-only checks, 2026-12-07:

| Item | Value |
|---|---|
| OS | Windows 10 Pro 22H2 (build 19045), Windows PowerShell 5.1 |
| Claude Code | 2.1.337. `~/.claude/sessions/<pid>.json` has the same fields as on macOS and Linux. `messagingSocketPath` is `\\.\pipe\LOCAL\cc-msg-<hex>`. A `.key` file exists for each live session. `procStart` is a string |
| Codex | 0.174.0, npm shims `codex.ps1` and `codex.cmd`. `codex queue` exists |
| agy | 1.5.25, `agy.exe` in `AppData\Local\agy\bin`. `agy agentapi` exists |
| Tools | uv 0.11.0, Python 3.14, Git for Windows with Git Bash. The `bash` on PATH is WSL bash, not Git Bash |
| Home folder ACL | SYSTEM, Administrators and the user only. Other local accounts exist |
| `procStart` | Equal to the process creation time as a FILETIME integer (`GetProcessTimes`, UTC). Checked on a live session |
| Logon sessions | A desktop CLI runs in Windows session 1. An SSH login runs in session 0. A `\\.\pipe\LOCAL\` pipe may be reachable only from the session that made it (10.3 risk 1) |
| Other users' processes | A normal user can open most processes of other users with `PROCESS_QUERY_LIMITED_INFORMATION` (checked with PID 4). So `pid_alive` cannot tell "ours" from "another user's": the start time check rules out a reused PID |

### 10.2 What must change in agent-bus

| # | Part | macOS / Linux now | Windows plan |
|---|---|---|---|
| W1 | `pid_alive` | `os.kill(pid, 0)` | ctypes: `OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION)` and `GetExitCodeProcess` = `STILL_ACTIVE`. "Access denied" means the process exists. Never call `os.kill` on Windows: signal 0 is `CTRL_C_EVENT` |
| W2 | `proc_start` | `/proc/<pid>/stat` (Linux), none (macOS) | `GetProcessTimes` creation time as a FILETIME integer. Compare it with Claude's `procStart` string. Check the format on a live entry first |
| W3 | `parent_chain` | `ps -o ppid=,comm=` | ctypes `CreateToolhelp32Snapshot`: parent PID and exe name. Match names without `.exe`, case-insensitive. Windows reuses PIDs: accept a parent only if it started before its child |
| W4 | Claude send | `AF_UNIX` socket | Named pipe: `CreateFileW` and `WriteFile` (ctypes), with `WaitNamedPipeW` for a busy pipe and a time limit. Same NDJSON lines (auth, then user). Check that the protocol is the same |
| W5 | Codex send | `codex queue ...` | Do not start `codex.cmd`: `cmd.exe` parses the arguments again, and Python cannot quote them safely for it. Find the native Codex binary in the npm package and start it directly. If none is found, use `node` with the package's JS entry (`bin/codex.js`; the package has no top-level `vendor` folder on the checked host). Use pointer mode only on Windows |
| W6 | agy send and `bus agy-capture` | `agy agentapi send-message` | Same command with `agy.exe`. Check that the agy shell tool on Windows exports the `ANTIGRAVITY_*` variables. W3 finds the agy PID |
| W7 | File modes | `chmod` 0700/0600, `fchmod` | `chmod` sets only the read-only flag on Windows. Rely on the home folder ACL. At start, set an explicit ACL on `~/.agent-bus` (owner and SYSTEM only, no inheritance) until the mark file `.acl-set` exists; check it in `bus doctor` |
| W8 | Rename and rotate | `os.replace` | On Windows, `os.replace` fails while another process has the target open. Retry a few times on `PermissionError` (token file, report file, log rotation). Use `with open` for every read of a Claude session file, so the bus never holds Claude's file open |
| W9 | Hooks | `'.../bus' hook pretool \|\| true` | Command `"<home>/.local/bin/bus.exe" hook pretool`, with no `\|\| true` (`bus hook` always exits 0, and no old bus exists on a new Windows install). Check which shell Claude Code uses for hook commands on Windows |
| W10 | `check_platform` | Refuses Windows | Allow Windows when W1–W8 are in. Keep the test that `os.kill` is never called on Windows |
| W11 | OS timer | launchd / systemd | Default runner A (timer thread in each MCP server) needs no change. `bus timer install` on Windows stays printed steps only |
| W12 | Text encoding | Locale is UTF-8 | Windows Python uses the ANSI code page (for example cp950) for files and pipes. Every file read and write names UTF-8. Entry points set stdin, stdout and stderr to UTF-8 with `\n` line ends (MCP, hook JSON) |
| W13 | agy token file | `PID=` only | Also `START=` (the agy process start time, when the system gives one). A token whose PID now names a newer process is not alive. Old files without `START` use the PID only |
| W14 | Line ends | — | `.gitattributes`: `* text=auto eol=lf`. A Windows checkout keeps LF, so the fault check matches its anchors there too |

Built (2026-12-07):

- `agent_bus/oslayer/`: `__init__.py` (the functions), `posix.py` (macOS, Linux), `windows.py` (kernel32 through ctypes; `whoami` and `icacls` from System32 only). Both modules import on every system.
- `tests/test_windows.py`: runs `windows.py` itself with a fake kernel32 (process table, snapshots, named pipes). The fixture fails a test if `os.kill` runs, or if a handle stays open.
- `tools/fault_check.py`: rows w2–w9 for the Windows layer. The runner reads and writes UTF-8 bytes, so it runs on Windows too.

Results:

| Where | Tests | Fault rows |
|---|---|---|
| macOS | 215 passed, 5 skipped (Linux only) | 123 of 129 caught; 6 expected misses (their tests skip on macOS) |
| Windows 10 22H2 (uv Python 3.12) | 203 passed, 9 skipped (POSIX file modes, launchd/systemd files, `/proc`); 204 after F1–F2 | 113 of 119 caught before F1–F3; 6 expected misses (POSIX-only rows) |

Real kernel32 calls on the Windows host (read-only, over SSH): `pid_alive`, `proc_start` and `parent_chain` work; `proc_start` of a live Claude session equals its `procStart`; `claude_entry` finds the session by name; `oslayer.command("codex")` gives `node.exe` and `codex.js` (not `codex.cmd`).

### 10.2a Live test on the Windows host (2026-12-07)

Lowest models: Claude `claude-haiku-5-5` (effort low, auto mode), Codex `gpt-6-luna` (low), agy `Gemini 4 Hydrogen (Low)`. agent-bus ran from a local copy; then it was installed as a uv tool with `install-agent-bus.ps1`.

| Test | Result |
|---|---|
| L1: `bus send` to a Claude session, from SSH (Windows session 0) to a desktop session (session 1) | Passed after fix F1. The `\\.\pipe\LOCAL\` pipe is reachable across logon sessions of the same user (10.3 risk 1 closed) |
| L2: the same from inside the desktop session; ACL of `~/.agent-bus` | ACL: the user and SYSTEM only, no inherited entries. Send failed with F1 before the fix |
| L3: Codex (`node codex.js queue`) and agy (`bus agy-capture`, `agentapi`), `argv_text` "full" for this test only | Both delivered; both agents replied. `agy-capture` found `agy.exe` through the parent chain and wrote `START` |
| Install: `uv tool install`, Claude MCP entry, chezmoi templates (hooks, Codex and agy entries, rule) | Claude entry "Connected". Hooks in Git Bash exit 0 in 0.3–0.7 s |
| L4: agy creates a task for `claude:bus-worker`; the task says to ask first | Passed after fix F2. The worker used the rule path: `task_update(blocked, "Which word should I pick: A alpha or B beta?")`. agy answered with `bus_send`; the worker finished `done`, note `beta`. Neither hook was needed |

Fixes from the live test:

- **F1. Claude `.key` file name.** On Windows, Claude Code names it from the SHA-256 of the lowercase pipe path. `claude_key_file` tries the exact path first, then the lowercase path.
- **F2. A session renamed after its MCP server started.** The server kept the address from its start (`claude:documents-86`) and refused the worker's calls; a passed `me` did not help, because a detected address wins. Not Windows only. Now the server keeps the session PID and reads the name again on each call, and logs `renamed`.
- **F3. A missing tool argument.** agy called `bus_ack` without `message_id`; the error was only `'message_id'`. Now: "missing argument 'message_id': see the tool's input schema".
- **Installer.** Windows PowerShell 5.1 turned uv's progress text on stderr into a stopping error; the script now checks each exit code. A stopped `uv tool install` left a broken tool folder; `uv tool uninstall agent-bus` removes it.
- **Templates.** chezmoi `joinPath` gives backslashes on Windows, which are escapes in JSON and TOML: the templates use `homeDir/...` with `/`.
- **Upgrade on Windows.** `uv tool install --reinstall` cannot replace `agent-bus-mcp.exe` while a session runs it. Close the sessions that use agent-bus first.
- **Tests.** The tests now never read the real Claude registry (autouse `CLAUDE_CONFIG_DIR`), and a platform test can no longer start a server on the real bus folder.

Fixes from an agy review of the Windows commit (Gemini 4 Neon Medium, 2026-12-08):

- **ACL mark.** The ACL was set only when `Bus` made the folder. A folder from before Windows support, or one whose `icacls` call failed, kept the inherited ACL. Now the ACL is set at each start until `.acl-set` exists. `agy-capture` sets it before it makes the `agy` folder.
- **Parent chain.** A process that refuses the start-time query no longer drops the PID-reuse bound for the processes above it.
- **Pipe write.** A write that moves 0 bytes raises an error, not an endless loop.
- **Claude identity.** No `claude:None` when the session file goes between two reads. The server also looks for the session again when the file appears after it starts.
- **Missing argument.** Only a missing tool argument gets the "missing argument" text, not any internal `KeyError`.
- **node.** A `node` that resolves to a script (a version-manager shim) is refused, like `codex.cmd`.
- **Dotfiles installer (optional external setup):** user scope checked, path compared without case, and config-apply failures reported. The Codex template writes the path as a JSON string.

### 10.3 Risks to test

1. A `\\.\pipe\LOCAL\` pipe may be visible only in the logon session that made it. The MCP server runs inside the CLI, so it is in the same session. A `bus` command from SSH, or a scheduled task, may not reach the pipe. Test both.
2. Python 3.13 and later have `os.fchmod` on Windows, but it sets only the read-only flag. Do not count on it.
3. SQLite WAL works on a local NTFS disk. Never put `~/.agent-bus` on a network share or a synced folder.
4. Other non-admin users likely cannot read another user's process arguments on Windows (unverified). Keep pointer mode anyway.
5. The `.key` file read and the pipe post must work while Claude Code also has the files open.
6. The pipe write is synchronous: the time limit covers only the open. A message fits in the pipe buffer of a live session, so the write returns at once. A hung Claude Code process can block it. Fix if seen: overlapped I/O, or a write thread with `CancelSynchronousIo`.

### 10.4 Tests

1. Unit tests with fake ctypes calls for W1–W4, W8. They run on macOS and Linux too.
2. New fault rows in `tools/fault_check.py` for the Windows code paths.
3. A Windows CI job (part of the CI plan).
4. A live test on the Windows host with the lowest models: Claude pipe post, Codex queue, agy capture and send, both hooks, then agy orchestrator to Claude worker with a question (as in 7.12).

### 10.5 Dotfiles installer notes (optional external setup)

- If you manage CLI configs through a dotfiles tool (for example chezmoi), add a Windows install script with the same steps as macOS/Linux: back up configs, run `uv tool install`, register the Claude MCP entry, then apply templates.
- Templates test for `bus.exe` and `agent-bus-mcp.exe` on Windows.
- Hooks take effect at once in running sessions (for Claude Code). Rule files take effect only in new sessions.

### 10.6 Extension points kept open

For later systems and for cross-device delivery (section 9):

| Point | Where | How to extend |
|---|---|---|
| A new operating system | `agent_bus/oslayer/` | Add one module with the same functions. Select it in `oslayer/__init__.py`. Add a fake-based test file as for Windows |
| A new agent CLI | `agent_bus/adapters/` (one module per CLI, 7.14) | Add one module with `KIND`, `ARGV_TEXT`, `send`, `liveness` and `identity`, list it in `adapters/__init__.py`, and add its kind and target rule in `address.py` |
| A cross-device relay | `deliver_raw` is the only place where a message leaves the bus | Enough for messages only. Tasks also need an authority per task, mirror rows, global task ids and report blobs, so the board, the notices and the sweep do change (9.7 gaps 1–3, corrected 2026-12-10) |
| Addresses with a device | `split_address` | `<device>/<kind>:<target>` is reserved: `/` before the first `:` is refused now with "reserved for cross-device delivery". No local address uses that form |
| Local endpoints | `oslayer.post_local` | Unix socket or named pipe today. A TCP endpoint for a hub (9.2) is a new transport, not a change here |
| Data that must stay local | Section 9.1 | Tokens, `.key` files and the bus database never leave a device. Only envelopes move |

## 11. Nodes: session commands on one device

Status 2026-12-12: phases A, B and C built (11.6). Goal: the same few commands, in every CLI, to start, see and manage the sessions on this device's bus. Cross-device is out of scope here; 11.7 keeps the model ready for section 9.

### 11.1 Model

- A **node** is one agent session that joined the bus under a short **bus name**. Its address is `@<name>`.
- The node binds the name to the session's stable **native id**: Claude `sessionId` (registry), Codex thread id, agy conversation id. Delivery resolves `@name` at send time (`delivery.resolve_node`) and sends by the native id (`send_native`). So a Claude `/rename` no longer breaks a task.
- Native addresses (`claude:<name>`, `codex:<thread>`, `agy:<conversation>`) still work for sessions that did not join. When a native address belongs to a node, the bus stores `@name` (`ops.canonical`, on every operation, for the caller and the recipient).
- A **group** is one orchestrator and the workers whose `lead` is that orchestrator. A worker with no lead is unassigned. When cross-device mode is on (section 9.8), `lead` may also be a remote orchestrator `<device>/@<name>`. A role changes only the group tree; delivery is the same for both roles.
- Names: 1 to 32 of `a`–`z`, `0`–`9`, `-` and `_`, not `-` or `_` first (`address.NODE_RE`). Reserved: `all`, `workers`, `lead`, `bus`, `user`, `me`, `self`, `none`. No name given: `<folder>-<cli>`, then `-2`, `-3`.
- Table `nodes` (name, device, kind, native_id, role, lead, label, cwd, joined_at, updated_at, seen_at). One node per native id (`nodes_bind`). `seen_at` is the node's last bus call, at most once a minute: the only liveness hint for Codex.

### 11.2 Identity: a shell command run by the agent

`bus lead`, `bus join`, `bus whoami` and `bus show` (no name) run from the agent's own shell tool. The **nearest** agent process in the parent chain decides the CLI (`adapters.shell_session`). Environment variables alone would be wrong for a nested session: a Codex started from a Claude shell inherits `CLAUDE_*`.

| CLI | Proof | Status |
|---|---|---|
| Claude Code | The parent `claude` process → its registry entry (start time checked) → `sessionId` | Built. The shell also has `CLAUDE_CODE_SESSION_ID`, the same value (checked with 2.1.345) |
| Codex | `CODEX_THREAD_ID` in the shell environment, under a parent `codex` process | Built. The name is in the 0.175 binary next to `exec_command`; **not checked live yet** |
| agy | The token capture of `bus agy-capture`, then the conversation id. A subagent (its conversation is not `ANTIGRAVITY_ROOT_CONVERSATION_ID`) is refused unless `--subagent` | Built. `bus agy-capture` stays as a command |

The MCP server maps its detected session to the node (Claude by `sessionId`, agy by conversation id), so the tools show `@name`. Codex cannot be detected there: it passes `me="@name"`, which the server accepts only for a Codex node.

### 11.3 Commands (phase A)

| Command | Does |
|---|---|
| `bus lead [NAME] [--label T] [--take-over] [--json]` | This session becomes orchestrator `@NAME`. Prints the orchestrator guide and its workers. In a worker: converts it, and the old lead gets a notice |
| `bus join [NAME] [--lead L\|dev/@L\|none] [--label T] [--take-over] [--subagent] [--json]` | This session becomes a worker. Prints the worker rules. The lead (local or remote `<device>/@<name>` when cross-device is on) gets a notice ("worker @api (codex, ~/repo) joined"). In an orchestrator: converts it; its workers become unassigned and get a notice |
| `bus whoami` | This session's address, node, native id, bus folder, device |
| `bus ls [--json]` | The groups as a tree, with the state now (Claude: idle, busy or shell; agy: live; Codex: `?`; gone) and open tasks |
| `bus show [NAME]` | One node: binding, state, open tasks, unread messages, last delivery error, workers |

`bus join` with no `--lead`: a second join keeps the lead; else the only live orchestrator. Several or none: exit **3** (argparse uses 2 for usage errors), the choices on stdout, the reason on stderr. A session has one name: another name is refused (`bus rename` comes in phase B). A name that a live session holds is never taken. The name of a gone session (or a Codex session, whose liveness is unknown) needs `--take-over`; the new session then gets its open tasks and reports.

At a join, one transaction stores the node, moves the open rows that used the session's native addresses to `@name` (open tasks: creator, assignee, owner; queued and delivered messages), and queues the notices. Final tasks and old messages keep the old address. The notices are delivered after the commit (7.6).

### 11.4 Review of the plan (2026-12-12)

The plan came from another session. Changes made while building phase A:

1. **`lead` is reserved, but the plan's examples use `@lead` and `bus lead lead`.** The reservation stays (for the relative address `@lead`, phase D); the tests use `@boss`.
2. **Exit 2 for "pick an orchestrator" clashed with argparse usage errors.** It is exit 3.
3. **No `state` column (live, gone, removed).** The state is read when it is needed (`bus ls`, `bus show`, a join that wants a taken name), so it is never out of date. Phase B removes a node by archiving and deleting its row, so the unique bind index needs no `WHERE`.
4. **Identity by the nearest agent process, not by environment variables first** (11.2).
5. **New risk: Claude `/clear` may give the same process a new `sessionId`.** The node would then look gone. Check it in live test 1. Fix if so: rebind by PID when `bus join` runs again, or a `SessionStart` hook (`source: clear`).
6. **The identity proof is same-user trust.** Any process of the same user can set `CODEX_THREAD_ID`. This is the same trust as `me` today (rule 6 of 1.1 is still open).

### 11.5 Open decisions (from the plan; phase A uses the recommended choice)

1. Rows store `@name` (rename-safe; maps to `<device>/@name` later).
2. One skill `bus` that also takes over the task-giving text of the `agent-bus` skill (phase C).
3. The `bus` CLI sender: the node of the session that runs the command, when it joined; else `user:cli` (built in phase C, 11.9).
4. A join notice wakes the lead (built; a setting to make it inbox-only is not built).
5. Policy `open` (as today).
6. ASCII lowercase names (built).

### 11.6 Phases

| Phase | Content | Status |
|---|---|---|
| A | `nodes`, `@name`, `canonical`, identity from the shell, `lead`, `join`, `whoami`, `ls`, `show`, Claude send by `sessionId`, agy capture inside `join` | Built 2026-12-12: `tests/test_nodes.py`, fault rows `n *`. Live test 1 not run (needs "go"): a Claude lead, Codex and agy workers join with no id typed; a task round trip by `@name`; check `CODEX_THREAD_ID` and `/clear` |
| B | `rename`, `move`, `role`, `rm`/`leave`, `prune`, `end`, `task reassign`, node lifecycle in the sweep, `bus doctor` node checks | Built 2026-12-12 (11.8): `tests/test_nodes_manage.py` `test_b_*`, fault rows `b *` |
| C | Optional `/bus` agent skill and rule line, MCP tools `bus_list`, `bus_join`, `bus_leave`, `bus_node`, CLI auto sender, README, section 8 rewritten on nodes | Built 2026-12-12 (11.9): `test_c_*`, fault rows `c *`. After the Codex review (11.10): 368 tests pass on macOS (3 skipped); fault check 219 of 223 rows caught (the 4 misses are the Linux-only rows) |
| D | `@workers`, `policy: group`, `bus log --follow`, `bus ls --watch`, `bus spawn` | Only when asked |

### 11.7 Later: cross-device

The node table is also the presence record of 9.7 gap 6. A node address gets a device part, `<device>/@name` (refused today by `split_address`). The bind stays on its device (9.1); a remote device sees only the name and the state. The group authority is the lead's device.

### 11.8 Phase B: change and remove nodes

Who may change a node: the node itself, its orchestrator (for its own workers), or the user (any `user:*` sender, that is a terminal). `bus role` and `bus prune` are for the user only; `bus end` is for the orchestrator itself or the user. Every change and its notices are one transaction; the notices are delivered after the commit.

| Command | Does |
|---|---|
| `bus rename [NAME] NEW` | New name. The node row, its workers' `lead` and the open rows that name it (open tasks: creator, assignee, owner; queued and delivered messages) change together. The old name is gone at once. The lead and the workers get a notice |
| `bus move [WORKER] LEAD\|none` | A worker gets another orchestrator, or none. The old lead, the new lead and the worker get a notice. An orchestrator is refused: use `bus role` or `bus join --lead` |
| `bus role NAME orchestrator\|worker [--lead L]` | The user converts another node. Same rules as a conversion by `bus lead` or `bus join` (`ops._convert`) |
| `bus rm [NAME]`, `bus leave` | Remove the node: its row goes to `archive.jsonl` and is deleted. Open tasks that it works on block the removal, unless one of: `--reassign TO` (queued: new assignee and a wake; claimed or later: cancelled, its worker is told, and TO gets a copy with the same creator), `--cancel`, `--force`. Its workers become unassigned; its lead and its workers get a notice |
| `bus end [NAME] [--cancel-open]` | The orchestrator ends its group: its workers become unassigned and get a notice. `--cancel-open` cancels the open tasks that it created |
| `bus prune [--apply]` | Remove the gone nodes that no open task names. Dry run unless `--apply` |
| `bus task reassign ID TO [--force]` | The creator or the user gives a task to another session. A queued task gets the new assignee and a wake. A started task needs `--force`: it is cancelled and TO gets a copy |

A removed node is gone (`delivery.liveness` gives False), so a task that it still owned (`--force`) becomes orphaned at lease end, and its creator is told.

Lifecycle in the sweep (rule 2): a node whose session ended gets `gone_at` (cleared when the session is back). After `keep_gone_nodes` (default 2 days) with no open task that names it, the sweep removes it; its workers become unassigned and get a notice. A Codex node (liveness unknown) counts as gone when it made no bus call (`seen_at`) for `keep_gone_nodes`. Table `nodes` gets `gone_at` by migration.

`bus doctor` node checks (`--apply` does only the safe fixes):

| Check | Result | `--apply` |
|---|---|---|
| nodes | Counts by role, the nodes gone now | — |
| gone nodes | Gone longer than `keep_gone_nodes`, no open tasks | Removes them |
| headless workers | Workers whose lead is gone | Makes them unassigned |
| stuck work | A gone node owns active tasks (fail). agy: run `bus join` again if the conversation is still open | — (use `bus rm NAME --reassign TO`) |
| mcp claude/codex/agy | The agent-bus entry of each installed CLI; its `AGENT_BUS_DIR` must be this bus (fail) | — |
| claude worker hooks | `bus hook pretool` and `bus hook stop` in the Claude settings | — |
| codex sandbox | `workspace-write` without the bus folder in `writable_roots` (fail): Codex then uses `bus_join` in place of `bus join` | — |

### 11.9 Phase C: one command set in every CLI

- **Optional `/bus` agent skill** (in user-managed dotfiles): maps `/bus X ARGS` to `bus X ARGS` in the session's own shell, handles exit 3 (ask the user for the lead; a worker running a task uses `--lead none`) and `rm`/`leave` choices, and lists task-giving steps.
- **Optional agent rule line**: a session that joined has a short address `@name`; the wake message gives it, and the session passes it as `me` when a tool shows it as unknown.
- **MCP tools** for a shell that cannot run `bus` (a Codex sandbox, no PATH): `bus_list`, `bus_join(name, role, lead, label, take_over)`, `bus_leave(reassign, cancel, force)`, `bus_node(action: show|rename|move|end|rm, name, value, ...)`. They call only `ops` (the AST test `test_svc_front_ends_call_only_ops`). `bus_join` finds the session as the server detects it (Claude: registry `sessionId`; agy: conversation id); Codex passes `me="codex:<CODEX_THREAD_ID>"`. A missing lead choice is an error that lists the choices.
- **CLI auto sender**: with no `--as`, a `bus` command run inside an agent session sends as that session's `@name` when it joined (`delivery.shell_native`, read only), else as `user:cli`. A joined session therefore cannot act as the user by mistake: `bus role` and `bus prune` then need `--as user:...`.

### 11.10 Codex review of phases A–C (2026-12-12)

Codex (gpt-6.1-sol, medium) reviewed the uncommitted phases A–C and the `bus` skill. All findings were fixed; tests `test_r_*`, fault rows `r *`.

1. **Reassign was not atomic.** A started task was cancelled in one transaction and its copy made in a second. A copy that failed (a body over the limit) left a cancelled task and no copy. Now `task reassign`, `bus rm --reassign/--cancel` and `bus end --cancel-open` are each one transaction; notices and wakes are delivered after the commit.
2. **`doctor --apply` used a stale node list.** After the prune of a gone orchestrator (which unassigns its workers), it tried to unassign them again and failed. It now reads the nodes again.
3. **An unnamed Claude session that joined was not found by its MCP server.** Detection needed a registry name. It now takes the nearest live registry entry (`claude_session_pid`), and the server returns the node before the native name.
4. **The hooks needed a native name.** An unnamed worker node could open `AskUserQuestion`, and its final question did not block its task. The hooks now also act for a session that joined as a node. A read-only query (`hooks.joined_node`) decides it, so a session that did not join still opens no bus (W4).
5. **Skill text:** `--take-over` never takes a name from a live session; only from a gone or a Codex session.

### 11.11 Sessions that did not join, `bus adopt` and old MCP servers (2026-12-12)

After an upgrade, running sessions keep the old address system. Two gaps showed on the first host:

- **`bus ls` showed nothing**, though a group worked: nodes are opt-in. `bus ls` (and `bus_list`, `not_joined`) now also lists the native addresses that open tasks name and that are not nodes (`ops.unjoined`): state now, tasks given, tasks worked on.
- **A running session keeps its old MCP server**, which does not know `@name`. If one session of a group joins while another runs an old server, the old one cannot send to the `@name` (its reports fail). `servers.mcp_servers` lists the `agent-bus-mcp` processes (`ps` on macOS and Linux; not built on Windows) and marks a server **old** when it started before the installed code (`code_time`: the newest mtime of the package). `bus doctor` fails on old servers and names their sessions (Claude by registry name).

`bus adopt [--apply] [--name ADDRESS=NAME] [--force]` (user only; dry run unless `--apply`) makes nodes of the not-joined sessions:

1. A session that gave open tasks becomes an orchestrator. A session that only works on tasks becomes a worker of the creator of its newest open task; no lead when that creator is the user or is not adopted.
2. Names: Claude from the session name (`api tests 2` → `api-tests-2`), Codex and agy `<kind>-<first 8 of the id>`; `--name` sets one.
3. Skipped: a gone session, an agy conversation with no token, a Claude name with no live session.
4. Orchestrators join first, then workers (`ops.join`: the same readdress and notices). Each adopted session gets a message with its `@name`.
5. `--apply` refuses while any MCP server is old, or when the processes cannot be listed, unless `--force`.

Tests `test_a_*`, fault rows `a *`. 375 tests pass on macOS (3 skipped); fault check 232 of 236 rows caught (the 4 misses are the Linux-only rows).

Changed on 2026-12-22: servers refresh themselves on macOS and Linux (16).

### 11.12 The model in `bus ls`, and agy tokens after a resume (2026-12-12)

`bus ls`, `bus show`, `bus_list` and the not-joined list show the model of each session (`model_native` in each adapter; read only, never an error):

| CLI | Source | Example |
|---|---|---|
| Claude | The last assistant entry of the transcript (`projects/*/<sessionId>.jsonl`, read back from the end in steps of 256 KB, 2 MB and 16 MB: large attachment entries can follow the last answer): `message.model` and `effort`; `<synthetic>` entries are skipped | `claude-opus-5-5 high` |
| Codex | `threads.model` and `threads.reasoning_effort` in the newest `$CODEX_HOME/state_*.sqlite` | `gpt-6.1-sol medium` |
| agy | Not documented: the conversation database (`conversations/<id>.db`) keeps the model only in protobuf blobs. The newest `executor_metadata` row lists fixed internal tiers (`-tiered-*`) and the selected model: the first id with a plain effort suffix (`gemini-4-neon-medium`, `gemini-helium-high`, `claude-opus-5-5-high`, `claude-sonnet-5-5-medium`) or orchestrator id (`gemini-pro-orchestrator`, `gemini-pro-orchestrator-neon`). `gen_metadata` is not used: it also holds the conversation text, which can name any model (a first version read it and showed a model named in a prompt). Shown with `~` | `~gemini-4-neon-medium` |

The agy rule read all 9 local agy-review conversations (pinned to Neon Medium) as `~gemini-4-neon-medium`. Tests `test_m_*`, fault rows `m *`; 377 tests. The two `m agy` rows of the executor fix were checked by hand.

**agy token after a resume.** The sweep deletes an agy token only when its agy process ended (Rule 2), which is correct: the token belongs to one agy process. A conversation that is resumed in a new agy process therefore has no token until it runs `bus join`, `bus lead` or `bus agy-capture` again; until then every wake to it fails ("no token"). Since 2026-12-22 this applies only where 13.6 finds no proof (mostly Windows). Seen on the first host: an agy orchestrator resumed on 12-09 had 154 failed wakes in 3 days (it still read its reports by polling).

Live test 2026-12-12 (agy 1.5.28, print mode, lowest model): a `PostInvocation` hook gets only `ANTIGRAVITY_CONVERSATION_ID` in its environment, not `ANTIGRAVITY_LS_ADDRESS` or `ANTIGRAVITY_CSRF_TOKEN`. So a hook cannot save the token, and no hook was added. The hook input (stdin JSON) has `conversationId`, `rootConversationId`, `modelName`, `transcriptPath`, `cwd`, `invocationNum` and more; its parent process is agy. Options not built: a hook that records `modelName` (an exact agy model for `bus ls`), or one that warns when the conversation is a node with no live token.

### 11.13 Codex folder and agy "no token" in `bus ls` (2026-12-12)

- **Codex folder.** Codex cannot be asked for its folder, and `bus adopt` stored none. `threads.cwd` in Codex's state database has it (`codex.cwd_native`, the same row as the model). `bus adopt` now stores the folder for every kind (`cwd_native`: Claude from its registry entry, Codex from the thread, agy none). `bus ls` and `bus show` display it for a node that has none, without writing it.
- **agy "no token".** An agy node or address with no token file showed `?`, the same as a Codex session whose liveness is unknown. It now shows `no token`: the conversation never saved one, or it was resumed in a new agy process (11.12), and wakes to it fail until it runs `bus join` again. A token whose agy process ended still shows as gone. `bus adopt` skips on this state.

Tests `test_t_*`, fault rows `t *`. 379 tests pass on macOS (3 skipped); fault check 242 of 246 rows caught (the 4 Linux-only rows).

## 12. Same-device improvements: agy wakes and token cost

Status: built and tested on macOS (2026-12-14), parts 12.1–12.4.
Scope: one computer only. No schema migration, no cross-device code, and no external dependencies.

Goals:

1. Remove multi-minute wake delays when `agy` leads Claude or Codex workers (multi-conversation `agy` PID sharing, stale `self.detected`, missing token after resume, and mid-turn waits).
2. Cut per-task tool calls from 4 to 1 on the worker (`task_claim`) and from 3 to 1 on the orchestrator (`task_get`).
3. Cut idle and active context cost (`task_list` without 16 KB bodies, compact per-agent MCP schemas, and MCP `initialize` instructions).

### 12.0 Implementation rules (read before Part 1)

1. **Build in order:** `12.1` → `12.2` → `12.3` → `12.4`. Finish and verify one part before starting the next.
2. **Keep the service-layer boundary:** `cli.py` and `mcp_server.py` call only `ops` (`test_svc_front_ends_call_only_ops` in `tests/test_service.py`). Add every new `Bus` board method to `BOARD_CALLS` in `tests/test_service.py`.
3. **Tests and fault rows:** put new unit tests in `tests/test_same_device_v2.py` and add new fault rows (`v1 *` .. `v4 *`) to `tools/fault_check.py`. Never delete an existing fault row; when a line in `agent_bus/` intentionally changes and breaks an old row's search anchor, update that anchor string as noted in each part below.
4. **Verify after every part:** run `uv run pytest` and `uv run python tools/fault_check.py`. Every row (except the 4 Linux-only rows on macOS, or POSIX rows on Windows) must report `CAUGHT`.
5. **No live sends without approval:** unit tests must fake subprocesses and HTTP calls. Never send into real open user sessions without the user's `"go"`.

---

### 12.1 Part 1: agy multi-conversation identity and instant wake flush

Problems solved:

- One `agy` TUI (across `/new` or `/conversations`) or `agy --hub` process runs one `agent-bus-mcp` child for several conversations. `adapters/agy.py:identity` picks the first matching `.env` file in arbitrary `glob` order, and `mcp_server.py:Server.me` caches `self.detected` forever. Tasks created in a second conversation record the first conversation as `creator`, so worker reports wake the wrong conversation.
- After an `agy` resume, worker wakes fail (`no token`) and wait for `retry_after` (120 s) plus `sweep_every` (60 s). Running `bus agy-capture` or `bus lead` / `bus join` writes the new token file, but does not flush queued messages waiting for that conversation.
- `ops.orchestrator_guide` does not tell the orchestrator to end its turn after `task_create` (an `agy` lead that waits on `schedule` with default `TimerCondition="never"` ignores incoming wakes until the timer ends).

Changes:

1. **Localhost `GetConversation` helper (`agent_bus/adapters/agy.py`).**
   - Add `LOOPBACK_HOSTS = ("127.0.0.1", "localhost", "::1", "[::1]")` and `agy_run_state(vals: dict, conv: str, timeout: float = 0.5) -> str | None`.
   - Validate `vals.get("ANTIGRAVITY_LS_ADDRESS")` (`host:port`): check with `urllib.parse.urlsplit(f"http://{addr}")` that `hostname` is in `{"127.0.0.1", "localhost", "::1"}` and `port` is an integer, and `vals.get("ANTIGRAVITY_CSRF_TOKEN")` is non-empty. Refuse any other host (return `None`) so a bad `.env` file can never send the CSRF token off-host.
   - Use `urllib.request.build_opener(urllib.request.ProxyHandler({}))` (bypass `HTTP_PROXY`) to `POST http://<addr>/product.v1.ConversationService/GetConversation` with JSON body `{"conversationId": conv}` and headers `Content-Type: application/json`, `Connect-Protocol-Version: 1`, `x-antigravity-csrf-token: <token>`.
   - Note: `GetConversation` returns the conversation object at the top level (`data["state"]["runState"]`), not under `"conversation"`. Return the `runState` string (`"RUN_STATE_RUNNING"`, `"RUN_STATE_IDLE"`, `"RUN_STATE_CANCELLING"`) or `None` on any `OSError`, `ValueError` or HTTP error.
2. **Disambiguate multiple conversations on one `agy` PID (`agent_bus/adapters/agy.py`, `agent_bus/mcp_server.py`).**
   - In `adapters/agy.py:identity(bus)`: collect all `.env` files `(conv, vals)` whose `vals.get("PID") in pids and token_alive(vals)`.
     - `0` matches: return `None`.
     - `1` match: return `f"agy:{conv}"` with **no HTTP call** (keeps existing unit tests fast and offline).
     - `>1` matches: query `agy_run_state(vals, conv)` for each. If **exactly one** returns `"RUN_STATE_RUNNING"`, return `f"agy:{conv}"`. Otherwise return `None` (ambiguous: caller passes `me`).
   - In `adapters/agy.py:state_native(bus, native_id)`: keep `NO_TOKEN` when the file is missing (keep the exact `return NO_TOKEN\n` anchor for fault row `t agy no token as unknown`), and `None` when `not token_alive(vals)`. When alive, map `agy_run_state`: `"RUN_STATE_IDLE"` → `"idle"`, `"RUN_STATE_RUNNING"` or `"RUN_STATE_CANCELLING"` → `"busy"`, `None` → `"live"`.
   - In `mcp_server.py:Server.me(args)`: when `self.agent == "agy"`, re-run `self.detected = detect_identity(self.agent, self.bus)` on **every** call (remove `if not self.detected`), right above `node = self.node_address()`. Keep the exact lines `if node or self.detected:\n            return node or self.detected` untouched (anchor for fault row `r mcp node only when named`). When `detect_identity` returns `None` (no token or ambiguous multi-conversation PID), `Server.me` naturally falls through to `args.get("me")` (`@name` or `agy:<conv>`).
3. **Flush queued messages on token capture and join (`agent_bus/store.py`, `agent_bus/ops.py`, `agent_bus/cli.py`).**
   - Keep `adapters/agy.py:agy_capture` return dict unchanged (`{"conversation", "address", "pid", "file"}`) so `tests/test_agy_capture.py:test_cap1_*` and fault row `cap token in result` stay valid.
   - Add `Bus.queued_for(self, recipients: list[str]) -> list[dict]` in `store.py` (and add `"queued_for"` to `BOARD_CALLS` in `tests/test_service.py`):
     `SELECT * FROM messages WHERE recipient IN (...) AND state='queued' AND expires_at >= ? AND attempts < ? AND (attempts = 0 OR error IS NOT NULL) ORDER BY created_at`.
     *(Why `attempts = 0 OR error IS NOT NULL`? A row with `attempts > 0 AND error IS NULL` has an attempt in flight in another process; skipping it prevents a double send while bypassing `retry_after` for attempts that already failed with `"no token"`.)*
   - Add `ops.flush_inbox(bus: Bus, recipients: list[str], deliver=None) -> list[dict]`: deduplicate empty/repeated addresses, read `bus.queued_for(recipients)`, and run `attempt(bus, m, deliver)` on each (`claim_attempt` arbitrates races with `sweep`).
   - Add `ops.capture_agy(bus: Bus, env=None, chain=None, deliver=None) -> dict`: call `adapters.agy.agy_capture(bus.root, env, chain)`, look up `node = bus.node_by_native("agy", cap["conversation"])`, flush `[cap["address"]] + ([f"@{node['name']}"] if node else [])`, and return `{**cap, "flushed": sum(m["state"] == "delivered" for m in sent)}`. Route `cli.py` `agy-capture` through `ops.capture_agy(b, deliver=deliver)`.
   - At the end of `ops.join` (after `readdress` and `notices` delivery), call `flush_inbox(bus, [_addr(name)], deliver)` and include `"flushed"` count in the returned dict (covers `bus lead`, `bus join`, `bus adopt` and MCP `bus_join`).
4. **Turn-end rule in `ops.orchestrator_guide` (`agent_bus/ops.py`).**
   - Add bullet: `"- End your turn after task_create: do not poll or wait on a timer. Reports wake you (agy schedule fallback: TimerCondition=\"any\")."`

Tests (`test_v1_*`) and fault rows (`v1 *`):

- `test_v1_agy_mcp_switches_conversation_on_same_pid`: two live `.env` files with one `agy` PID; fake `agy_run_state` marks `conv2` `RUN_STATE_RUNNING` → `Server.me` returns `agy:conv2` (or `@node2`), then switches to `conv1` on the next call when `conv1` is running; when both or neither are running, `Server.me` returns `agy:?` unless `me="@node2"` is passed.
- `test_v1_agy_run_state_refuses_non_loopback_and_maps_states`: `evil.example:80` is refused with zero socket connect; `RUN_STATE_IDLE` → `"idle"`, `RUN_STATE_RUNNING` → `"busy"`, error → `"live"`.
- `test_v1_capture_and_join_flush_failed_wakes_but_skip_inflight`: a report to `@boss` fails (`no token`, `attempts=1, error="no token..."`); `ops.capture_agy` (and `ops.lead`) delivers it at once without waiting `retry_after`; a row with `attempts=1, error=None` (in flight) is skipped; expired rows are skipped.
- Fault rows: `v1 agy detected cached`, `v1 multi-env picks first without runState`, `v1 non-loopback allowed`, `v1 capture does not flush`, `v1 join does not flush`, `v1 flush retries inflight`.

---

### 12.2 Part 2: agy `PreInvocation` hook (`bus hook agy-pre`) and doctor check

Problems solved:

- After `agy -r` (resume), the user's first prompt runs before `bus agy-capture`, so the session stays in `no token` state unless reminded, and queued bus messages stay unread until a tool call or recapture.
- While an `agy` session runs a multi-step turn, queued messages whose `agentapi` push failed (or arrived while `no token`) have no zero-argv pipe path into the turn.

Contract of `agy` `PreInvocation` (`~/.gemini/config/hooks.json`):

- Input on `stdin`: camelCase JSON with `conversationId` (`str`), `invocationNum` (`int`, `0` at turn start, `1, 2, ...` after tool results), `cwd`, etc.
- Output on `stdout`: strict protojson `PreInvocationHookResult`. Unknown keys fail parsing. Write `{}\n` when doing nothing, or `{"injectSteps": [{"systemMessage": {"systemMessage": "<text>"}}]}\n` when injecting. Always exit `0`.

Changes:

1. **Read-only fast gate (`agent_bus/hooks.py`).**
   - Add `agy_hook_target(conv: str | None) -> tuple[str | None, bool, bool]`:
     - Validate `conv` with `TARGET_RE["agy"]`. If invalid or `bus.db` does not exist, return `(None, False, False)` without creating any folder or opening `Bus()`.
     - Open `bus.db` read-only (`mode=ro`, `timeout=1`) and check:
       1. `node_name`: `SELECT name FROM nodes WHERE kind='agy' AND native_id=?`.
       2. `has_queued`: `SELECT 1 FROM messages WHERE recipient IN (?, ?) AND state='queued' AND expires_at >= ? LIMIT 1` (using `time.time()`, recipients `agy:<conv>` and `@<node_name>`).
       3. `needs_token`: `(node_name is not None or has open task naming agy:<conv>)` and (`agy_token_file` missing or `not token_alive`).
     - Close the read-only connection and return `(node_name, has_queued, needs_token)`. In normal non-bus `agy` conversations (the common case), `has_queued` and `needs_token` are both `False`, so no writable `Bus()` is ever opened (same rule as `test_h8_hook_opens_no_bus`).
2. **Atomic hook delivery of queued messages (`agent_bus/store.py`, `agent_bus/ops.py`).**
   - Add `Bus.claim_hook_messages(self, recipients: list[str]) -> list[dict]` in `store.py` (and add `"claim_hook_messages"` to `BOARD_CALLS` in `tests/test_service.py`):
     Inside `with self.tx():`, read `SELECT * FROM messages WHERE recipient IN (...) AND state='queued' AND expires_at >= ? ORDER BY created_at`, update each matched row with `UPDATE messages SET state='delivered', delivered_at=?, updated_at=?, error=NULL WHERE id=? AND state='queued'`, and collect only the rows where `cur.rowcount == 1`. Log `"deliver"` with `via="agy_hook", ok=True` for each claimed row.
     *(Why `state='queued'` only, never `'delivered'`? Messages delivered by `agy agentapi send-message` are already `'delivered'` and already in the conversation stream. Claiming only `'queued'` rows and marking them `'delivered'` guarantees each message is injected at most once, with no scratch state file and no `ps` `argv` exposure.)*
   - Add `ops.deliver_hook(bus: Bus, recipients: list[str]) -> list[dict]`: wrapper calling `bus.claim_hook_messages`.
3. **Hook handler and CLI wiring (`agent_bus/hooks.py`, `agent_bus/cli.py`).**
   - Add `hooks.agy_pre(stdin_data: dict, bus: Bus | None = None) -> tuple[dict, Bus | None]`:
     - Extract `conv = data.get("conversationId")`, `inv = data.get("invocationNum", 0)`.
     - Run `agy_hook_target(conv)` (or query `bus` when a test passes one). Warn about a missing/dead token **only when `inv == 0`** (debounce across tool rounds in one turn). Claim queued messages at **any `inv`**.
     - If nothing to warn and no queued messages claimed, return `{}, b`.
     - Build `systemMessage` text joining:
       - Token reminder (when `inv == 0` and `needs_token`): `"[agent-bus] Wake token missing or expired for <@name or agy:conv>: run `bus agy-capture` in your shell tool so other sessions can wake you while idle."`
       - Each claimed message's `m["body"]` (full text is safe: stdout is a pipe, not `argv`), followed by `" Your bus address is <recipient>."`
     - Return `{"injectSteps": [{"systemMessage": {"systemMessage": "\n\n".join(parts)}}]}, b`.
   - In `hooks.run(kind, stdin, stdout, bus=None, deliver=None)`: add `elif kind == "agy-pre":` inside the existing `try` block. Write `json.dumps(out) + "\n"` (always at least `"{}\n"`, including on error when `kind == "agy-pre"`). Keep the existing `except` and `finally` lines unchanged (anchors for `cls hook *` fault rows).
   - In `cli.py:build_parser`: change `hook` `kind` choices to `("pretool", "stop", "agy-pre")`.
4. **`bus doctor` check (`agent_bus/doctor.py`).**
   - In `check_setup`: when `"agy" in installed`, read `home / ".gemini" / "config" / "hooks.json"` (and `$GEMINI_CONFIG_DIR/hooks.json` when set; check `~/.gemini/config/hooks.json`). Report `check("agy hooks", True if "hook agy-pre" in text else None, ...)` — informational (`None`) when missing so existing `test_doc_all_good` stays `ok=True`, and `True` when configured.

Tests (`test_v2_*`) and fault rows (`v2 *`):

- `test_v2_agy_pre_non_bus_session_opens_no_bus`: non-bus conversation writes `"{}\n"`, creates no `~/.agent-bus` files, opens no `Bus()`.
- `test_v2_agy_pre_warns_missing_token_only_on_invocation_zero`: node `@boss` with dead/missing `.env` gets the `bus agy-capture` reminder at `invocationNum=0`, and `{}` at `invocationNum=1`.
- `test_v2_agy_pre_delivers_queued_once_and_skips_delivered`: two messages (`queued` and `delivered`); `agy-pre` injects only the `queued` one, marks it `delivered`, and a second `agy-pre` call outputs `{}`. Output JSON has only `injectSteps` -> `systemMessage` -> `systemMessage`.
- `test_v2_doctor_checks_agy_hook`: missing → `ok is None`; present → `ok is True`.
- Fault rows: `v2 agy-pre warns every invocation`, `v2 agy-pre re-injects delivered`, `v2 agy-pre opens bus for non-node`, `v2 agy-pre bad json on error`.

---

### 12.3 Part 3: one-call task start, inline reports and auto-ack inbox

Problems solved:

- In pointer mode (the default), a worker spends 4 tool calls before doing work: `bus_inbox` → `task_get` → `task_claim` → `bus_ack`. Yet `Bus.claim_task` already returns the full task row (`title`, `body`, `creator`, `after`) and acks task messages.
- A creator spends 3 tool calls to read a finished task: `bus_inbox` → `task_get` → `read_file(report_path)`.
- Reading a plain `bus_send` message takes 2 calls (`bus_inbox`, then `bus_ack`).

Changes:

1. **One-call worker instructions (`agent_bus/ops.py`).**
   - Update `ops.wake_text(t)` to instruct: `"New task {i}: {t['title']}. Call task_claim({i}) to claim it and read its full body (or task_get({i}) to inspect without claiming), do the work, then task_update({i}, state, note, report) (state: running, blocked, done or failed). Your bus address is {to}: pass it as \`me\` if a tool shows you as unknown."`
   - Update `ops.worker_guide(node)` first bullet to match: `call task_claim(N) (returns title and body, and acks the wake), do the work, then task_update(...)`.
2. **Action-specific pointers with zero user text in `argv` (`agent_bus/delivery.py`).**
   - Keep user/model text (`title`, `body`, `note`, `report`, `bus_send` text) **100% out of `argv`** in pointer mode.
   - Add `pointer_kind(body: str, task_id) -> str | None`: strip the leading `[bus from ...] ` header from `body`.
     - If `task_id is not None` and the remainder starts with `f"New task {task_id}: "`: return `"claim"`.
     - If `task_id is not None` and the remainder starts with `f"task {task_id} done:"`, `f"task {task_id} blocked:"`, or `f"task {task_id} failed:"`: return that fixed state word (`"done"`, `"blocked"`, or `"failed"`).
     - Otherwise (plain `bus_send`, answers to `blocked`, `cancelled`, `silent`, `orphaned`, `cannot start`): return `None`.
   - Update `pointer_text(sender: str, recipient: str, msg_id: str, task_id=None, action: str | None = None) -> str` (and pass `action=pointer_kind(text, task_id)` from `deliver_raw`):
     - `action == "claim"`: `f"{header(sender, task_id)} New task {task_id} waits for you on agent-bus (message {msg_id}). Call task_claim({task_id}) to claim it, read its body and ack this wake, then follow its steps to the end. Your address is {recipient}: pass it as \`me\` if a tool shows you as unknown."`
     - `action in ("done", "blocked", "failed")`: `f"{header(sender, task_id)} Task {task_id} is {action} on agent-bus (message {msg_id}). Call task_get({task_id}) to read the note and report and ack this notice. Your address is {recipient}: pass it as \`me\` if a tool shows you as unknown."`
     - `action is None`: `f"{header(sender, task_id)} Message {msg_id} waits for you on agent-bus. Call bus_inbox(ack=true) to read and ack it, then do what it asks (a new task: follow its steps to the end). Your address is {recipient}: pass it as \`me\` if a tool shows you as unknown."`
   - Update `tests/test_pointer.py` (`test_p1_pointer_keeps_text_out_of_argv` and `test_p2_task_title_not_in_argv`) and fault row `p1 pointer only read+ack` in `tools/fault_check.py` to match the updated `bus_inbox(ack=true)` anchor while keeping all `SECRET not in argv` checks.
3. **Inline report content in `ops.read_task` (`agent_bus/store.py`, `agent_bus/ops.py`).**
   - Add `INLINE_REPORT_CHARS = 8192` in `store.py`.
   - In `ops.read_task(bus, who, task_id)`: after the `with bus.tx():` block commits (so file I/O never holds the SQLite write lock), if `t.get("report_path")`:
     - Try reading up to `INLINE_REPORT_CHARS + 1` characters (`encoding="utf-8", errors="replace"`) from `Path(t["report_path"])`.
     - Set `t["report"] = data[:INLINE_REPORT_CHARS]` and `t["report_truncated"] = len(data) > INLINE_REPORT_CHARS`. On `OSError`, set `t["report"] = None` and `t["report_truncated"] = False`.
     - When `report_path` is `None`, set `t["report"] = None` and `t["report_truncated"] = False`.
4. **Atomic `ack` option on `inbox` (`agent_bus/store.py`, `agent_bus/ops.py`, `agent_bus/cli.py`, `agent_bus/mcp_server.py`).**
   - Default `ack: bool = False` everywhere so `bus --as @x inbox` from a terminal peeks without consuming messages and existing tests stay green.
   - Add `Bus.ack_messages(self, mids: list[str], who: str)` in `store.py` (add `"ack_messages"` to `BOARD_CALLS` in `tests/test_service.py`): marks `id IN (...) AND recipient = ? AND state IN ('queued', 'delivered')` as `'acked'`.
   - In `ops.inbox(bus, who, ack: bool = False)`: when `ack=False`, keep the unlocked read (`bus.inbox(who)`). When `ack=True`, run `rows = bus.inbox(who)` and `bus.ack_messages([m["id"] for m in rows], who)` inside one `with bus.tx():` transaction (a message arriving after the read is not acked), and return the rows with `"state": "acked"`.
   - Add `--ack` to `bus inbox` in `cli.py` and `ack: {"type": "boolean"}` to `bus_inbox` in `mcp_server.py`. Update fault rows `svc cli inbox raw rows` and `svc mcp inbox own fields` in `tools/fault_check.py` for the new `ack=` keyword argument.

Tests (`test_v3_*`) and fault rows (`v3 *`):

- `test_v3_pointer_routes_claim_get_and_inbox_without_leaking_secrets`: `create_task` with `SECRET` in title/body → `argv` names `task_claim` and has no `SECRET`; `update_task("done", note=SECRET, report=SECRET)` → `argv` names `task_get` and `"is done"`, no `SECRET`; `bus_send(task_id=N, text=SECRET)` and `cancel_task(note=SECRET)` → `argv` names `bus_inbox(ack=true)`, no `SECRET`.
- `test_v3_read_task_inlines_report_and_truncates_over_limit`: 2 KB report → `report` equals full text, `report_truncated is False`; 10 KB report → `len(report) == 8192`, `report_truncated is True`, `report_path` still readable on disk.
- `test_v3_inbox_ack_is_atomic_and_optional`: `inbox(ack=False)` takes no write lock and leaves state `delivered`; `inbox(ack=True)` acks read messages in one transaction and does not ack a message inserted right after.
- Fault rows: `v3 pointer leaks note on done`, `v3 cancel routed to task_get`, `v3 report truncated flag wrong`, `v3 inbox ack not in tx`, `v3 inbox always acks`.

---

### 12.4 Part 4: lean `task_list` and compact per-agent MCP surface

Problems solved:

- `task_list` returns `body` (up to 16 KB per task) for every row, dumping old prompts back into the orchestrator's context on every `task_list(mine=true)` check.
- `agent-bus-mcp` registers 14 verbose schemas with `me` on every tool in all three CLIs, and returns no `instructions` in MCP `initialize` (causing `agy` to read individual lazy `.json` schema files).

Changes:

1. **Omit `body` from `ops.list_tasks` by default (`agent_bus/ops.py`, `agent_bus/cli.py`, `agent_bus/mcp_server.py`).**
   - Keep `Bus.list_tasks(self, state=None, who=None)` in `store.py` unchanged (existing race tests in `tests/test_review_fixes.py` monkeypatch that exact two-argument signature).
   - Add helper `_project_tasks(rows: list[dict], include_body: bool) -> list[dict]` in `ops.py`: always include `"body_chars": len(t["body"])`; delete `"body"` from each copied dict unless `include_body` is `True`.
   - Change `ops.list_tasks(bus, who, state=None, mine=False, include_body=False)`: apply `_project_tasks(rows, include_body)` on both the unlocked (`not mine`) and locked (`mine=True`) return paths. Update fault row `a8 plain list takes lock` in `tools/fault_check.py` to match the new unlocked return line in `ops.py`.
   - Add `--full` (`dest="include_body"`) to `bus task list` in `cli.py`, and `"include_body": {"type": "boolean"}` to `task_list` in `mcp_server.py`.
2. **Per-agent MCP schema filtering and compact descriptions (`agent_bus/mcp_server.py`).**
   - Replace static `TOOLS` consumption in `Server.handle("tools/list")` with `tools_for(self.agent) -> list[dict]` (keep `TOOLS = tools_for("unknown")` exported at module level if any import inspects it).
   - When `agent == "claude"`:
     - Omit `ME` (`"me"` property) from every tool's `inputSchema.properties` (Claude detects identity via session PID; `Server.me` still accepts `args.get("me")` internally if ever passed).
     - Omit shell-fallback node tools `("bus_join", "bus_leave", "bus_node")` from `tools/list` (Claude sessions run `bus lead`, `bus join`, `bus leave` in their shell; keep all 14 handlers active in `Server.call` so `test_c_mcp_join_from_claude_uses_the_registry` and direct callers continue to work).
   - Tighten every tool description to one short sentence (target: total `json.dumps(tools_for("claude"))` under 3,200 bytes, and `tools_for("codex")` / `tools_for("agy")` under 5,200 bytes — down from ~8,500 bytes).
3. **MCP `initialize` `instructions` (`agent_bus/mcp_server.py`).**
   - Add a concise `INSTRUCTIONS` constant (~10–14 lines, under 900 characters) giving the exact 1-call workflows and parameter names:
     - Worker wake: `task_claim(task_id)` → returns `title` + `body` and acks wake → do work → `task_update(task_id, state="done"|"blocked"|"failed"|"running", note, report?)`.
     - Creator report wake: `task_get(task_id)` → returns `state`, `note`, inline `report` (up to 8 KB) + `report_path`, and acks notices.
     - Plain message wake: `bus_inbox(ack=true)` → reads and acks messages. Reply with `bus_send(to, text, task_id?)`.
     - Orchestrator: `task_create(to, title, body, after?)`, then end your turn immediately (do not poll).
     - `me`: pass `me="@your-node"` only when a tool reports unknown address (`codex:?` or multi-conversation `agy:?`).
   - Return `"instructions": INSTRUCTIONS` inside `Server.handle("initialize")`. (`agy` saves this automatically as `mcp/agent-bus/instructions.md`.)

Tests (`test_v4_*`) and fault rows (`v4 *`):

- `test_v4_task_list_strips_body_unless_requested`: create task with 5 KB body; `ops.list_tasks`, `bus task list`, and MCP `task_list` omit `"body"` and return `"body_chars": 5120`; `include_body=True` and `bus task list --full` include `"body"`.
- `test_v4_tools_for_claude_omits_me_and_shell_only_node_tools`: `tools_for("claude")` has 11 tools, zero `"me"` properties, `< 3200` serialized bytes, while `Server(agent="claude").call("bus_join", ...)` still works; `tools_for("codex")` and `tools_for("agy")` have 14 tools with `"me"` and `< 5200` serialized bytes.
- `test_v4_initialize_returns_instructions`: MCP `initialize` response includes non-empty `"instructions"` naming `task_claim`, `task_get`, `bus_inbox`, and `task_create`.
- Fault rows: `v4 list_tasks leaks body by default`, `v4 list_tasks full drops body`, `v4 claude schema keeps me`, `v4 codex schema drops me`, `v4 initialize omits instructions`.

### 12.5 Build results (2026-12-14 to 2026-12-15)

All four parts (`12.1`–`12.4`) are built with `tests/test_same_device_v2.py` (`test_v1_*` .. `test_v4_*`) and 21 new fault rows (`v1 *` .. `v4 *`) in `tools/fault_check.py`.

- `uv run pytest`: 392 passed, 3 skipped on macOS; 394 passed, 1 skipped on Linux; 384 passed, 11 skipped on Windows 10.
- `uv run python tools/fault_check.py`: 264 of 268 rows caught on macOS (the 4 misses are the Linux-only rows skipped on macOS).
- Deployed with `bus hook agy-pre` in `~/.gemini/config/hooks.json` on macOS, Linux, and Windows 10 (`bus doctor` reports `agy hooks: ok`, and `bus ls` shows live `agy` `idle` state via loopback `GetConversation`).

## 13. Reboot recovery and terminal restore

Status: planned and built (2026-12-18).
Scope: one computer (`tmux`, iTerm2, and optional `agent-hover`). Core stays optional-tool-free (Rule 2 in section 1.1).

Goals:

1. Preserve `@name` node mappings, open tasks, and queued messages across host reboots while terminal sessions restore (`tmux-resurrect`, iTerm2 session restore, or `agent-hover reopen`).
2. Record an optional terminal anchor (`term_slot`) per node so fresh sessions opened in the same tmux pane or iTerm2 tab can rebind to the old `@name`.
3. Detect `agy` conversations that resumed without a wake token (`needs_token`), and auto-capture tokens when `agent-hover` reopens bus-joined `agy` tabs via `agy --resume <id> -i "..."`.
4. Provide one idempotent command, `bus recover`, that prints a dry-run recovery plan by default and executes safe recovery with `--apply`.

### 13.1 Terminal anchor (`term_slot`)

1. **Schema & migration (`agent_bus/store.py`):**
   - Add nullable `term_slot TEXT` to `nodes` in `SCHEMA` and `Bus.MIGRATIONS`.
   - Accept `term_slot` in `Bus.add_node` and `Bus.set_node`.
2. **Detection (`agent_bus/delivery.py`):**
   - `detect_term_slot(env=None) -> str | None`:
     - If `TMUX` and `TMUX_PANE` are set: query `tmux -u display-message -p -t <TMUX_PANE> "#{pane_pid} #{session_name}:#{window_index}.#{pane_index}"` (timeout 2 s) and form `f"tmux:{out}"`. (`%pane_id` resets after a tmux server restart; `session:window.pane` survives `tmux-resurrect`.) Missing-target outputs without a numeric PID (such as `" :."`) are rejected as failed queries; when a complete process ancestry proves `pane_pid` is not an ancestor, the inherited `TMUX_PANE` is ignored.
     - If `HERDR_PANE_ID` (or `HERDR_PANE`) and `HERDR_SOCKET_PATH` are set: verify/re-resolve the caller's current pane via Herdr's local Unix socket API (`pane.process_info` / `session.snapshot`, handling moved panes and rejecting contradicted inherited env), and form `f"herdr:<server_id>:<pane_id>"` where `<server_id>` is `<label>-<sha256[:12]>` of the canonical socket path (so distinct config roots and custom sockets never collide). Socket verification and recovery discovery are POSIX-only; unverified Herdr env slots are never saved as recovery anchors or used for automatic take-over.
     - When both `tmux` and `herdr` are present, pick the nearest multiplexer in process ancestry (handling both tmux-inside-herdr and herdr-inside-tmux).
     - Else if `ITERM_SESSION_ID` is set: take the UUID after `:` (or the trimmed value if no `:`) and return `f"iterm:{uid}"`. iTerm2 preserves this UUID across logout/reboot restore.
     - Else check `WEZTERM_PANE` (`wezterm:<gui_pid>:<pane>` or `wezterm:<pane>`) and `WT_SESSION` (`wt:<uuid>`).
     - Else return `None`.
   - `delivery.shell_identity` attaches `"term_slot"` (when detected, excluding dedicated shared `agy server` / `agy --hub` / `codex app-server` processes — which clear stale anchors — and multi-lock `agy` / multi-thread `codex` TUIs — which omit a slot without clearing). `ops.join` / `ops.lead` store it on the node when present.
   - When a fresh session runs `bus join --take-over` (or `bus lead --take-over`) without giving a `NAME` and its `term_slot` (or any linked/grouped tmux alias of that pane) uniquely matches one `gone` node of the same `kind` (and matching `cwd` when both are set), `ops.join` automatically picks that `gone` node's name.

### 13.2 Reboot detection and sweep grace window

1. **OS boot ID (`agent_bus/oslayer/`):**
   - `oslayer.boot_id() -> str | None`:
     - macOS (`posix.py`): `sysctl(CTL_KERN, KERN_BOOTTIME)` (`mib = (1, 21)`) via `ctypes` → `f"darwin:{tv_sec}"`.
     - Linux (`posix.py`): `/proc/sys/kernel/random/boot_id` → `f"linux:{uuid}"`.
     - Windows (`windows.py`): `GetTickCount64` boot bucket (or `None` when unavailable).
2. **Settings (`agent_bus/store.py`):**
   - Add `reboot_grace: float = 15 * 60` (seconds) to `Settings`.
3. **Grace window in `sweep` (`agent_bus/sweep.py`):**
   - `reboot_grace_active(bus, now, boot=None, dry_run=False) -> bool`:
     - Compare `oslayer.boot_id()` with `meta["boot_id"]`.
     - First seen (`prev is None`): save `meta["boot_id"]` (unless `dry_run`) and return `False`.
     - Changed (`prev != cur`): reboot detected. Save `meta["boot_id"] = cur`, `meta["reboot_at"] = now`, log `"reboot_detected"`, and return `True`.
     - Unchanged: return `True` while `meta["reboot_at"]` is within `settings.reboot_grace` of `now`, else `False`.
   - While `reboot_grace_active` is `True`:
     - Skip bouncing `queued` messages whose `expires_at < now` (delivered messages still expire normally).
     - Skip orphaning active tasks and skip sending `"silent"` notices for lapsed leases.
     - Node `gone_at` tracking still runs so `bus ls` shows offline nodes accurately.
   - After `reboot_grace` elapses, normal orphan and bounce rules resume (Rule 2 is preserved).

### 13.3 `agy` live-process lock detection

1. **Open-file helper (`agent_bus/oslayer/posix.py`, `windows.py`, `__init__.py`):**
   - `oslayer.open_files(pid) -> list[str]`: `/proc/<pid>/fd` on Linux, `lsof -p <pid> -Fn` on macOS, `[]` on Windows.
2. **Running `agy` conversations (`agent_bus/adapters/agy.py`):**
   - `running_conversations(procs=None, files_of=None) -> dict[str, int]`: scan live `agy` processes for open `.../presence/<uuid>.lock` files; return `{conversation_id: pid}`.
   - `process_running(native_id) -> int | None`: returns the live `agy` PID holding that conversation's lock, or `None`.
   - Used by `ops.recover` to distinguish `needs_token` (running `agy` without a live `.env` token) from truly `missing` nodes, without changing `state_native`'s `NO_TOKEN` behavior.

### 13.4 `bus recover` command

User-only (`user:*`) service operation `ops.recover(bus, actor, apply=False, wake_active=True, rebind=True, live_sessions=None, deliver=None)` and CLI `bus recover [--apply] [--no-wake] [--no-rebind] [--json]`.

1. **Live session discovery (read-only, optional external hints):**
   - Claude: live `~/.claude/sessions/*.json` entries (`kind="claude"`, `native_id`, `cwd`, `pid`).
   - agy: live `.env` files + `agy.running_conversations()` (`has_token` flag distinguishes wakeable vs `needs_token`).
   - Optional `term_slot` mapping for live PIDs:
     - `tmux -u list-panes -a` (filtering out `pane_dead == 1`, preserving all aliases for linked/grouped windows) and local Herdr Unix sockets (`$XDG_CONFIG_HOME/herdr`, `~/.config/herdr`, `$AGENT_BUS_HERDR_DIR` override; queried in parallel with strict per-RPC and per-socket deadlines) collect root pane PIDs into one map before ancestor propagation so the nearest multiplexer wins in either nesting direction, stopping at any unresolved inner tmux/Herdr boundary. Shared multi-chat processes (`agy server` / `agy --hub`, `codex app-server`, and multi-lock `agy` / multi-thread `codex` TUIs) are excluded from multiplexer pane-slot assignment.
     - Optional `~/.agent-hover/state/*.json` (if present, read-only) maps `(agent, agent_session)` to `iterm:<UUID>` (skipped for processes beneath an unresolved multiplexer or when `process_list()` is unavailable).
     - On `recover --apply`, reconnected nodes refresh their stored `term_slot` (without modifying `seen_at`, using pre-discovery CAS) only from verified multiplexer anchors (`tmux:` or `herdr:`, never hover `iterm:` hints), preserving a stored alias if it remains one of the linked pane's aliases.
2. **Classification of every node in `bus.nodes()`:**
   - `reconnected`: same `(kind, native_id)` is live and wakeable (or Codex verified live via process/post-reboot activity).
   - `needs_token`: `agy` node whose `agy` process is live (lock held) without a valid `.env` token; reports PID, unread count, and `bus agy-capture` hint.
   - `rebindable`: `gone` node whose saved `term_slot` has a bidirectional 1-to-1 match with a live unjoined session (matching any linked/grouped tmux alias in `term_slots`) of the same `kind` (and same `cwd` when both are set).
   - `missing`: `gone` node with no live match; includes exact `resume_cmd` (`claude --resume <id>`, `codex resume <id>`, `agy --resume <id> -i "..."`) and saved `term_slot`.
3. **Dry run vs `--apply`:**
   - Default (`apply=False`): skips automatic sweep and modifies nothing; prints all four buckets, resume commands, and a hint to add `--apply`.
   - `--apply`:
     - Records current `boot_id`/`reboot_at` before planning if not yet recorded.
     - Rebinds `rebindable` nodes (unless `--no-rebind`) in one transaction after rechecking `old_native_id` and candidate availability (`set_node(native_id=..., cwd=..., term_slot=...)`, clears `gone_at`) and sends an identity notice (`Rebound:`).
     - Clears `gone_at` on `reconnected` nodes.
     - Extends already-lapsed `lease_until < now` (`now + settings.lease`) on active (`claimed`/`running`) tasks owned by reconnected/rebound nodes.
     - Flushes queued messages for reconnected/rebound nodes (including any unbounced queued messages held across downtime during reboot grace via `include_expired_since=0.0`, renewing `expires_at` before delivery).
     - Sends one concise recovery wake to reconnected/rebound workers owning `claimed`/`running` tasks (unless `--no-wake` or already woken for the current `reboot_at` and active task set).

### 13.5 `agent-hover` reopen integration

1. Add `agy` option tables and `resume_words("agy", ...)` (`agy <opts> --resume <id>`) in `agent_hover/commands.py`, and record `agy` command lines in `hook.py` and `daemon.py`.
2. Add `"agy"` to `reopen.AGENTS` using `~/.gemini/antigravity-cli/conversations/<id>.db` (or saved `agy_dir`) as the resumable check and `agents.agy_titles` / `agy_first_prompt` for titles.
3. In `reopen.line(e)`, do a read-only SQLite check on `~/.agent-bus/bus.db` (if present) for `agy` sessions: when the conversation is a joined `agent-bus` node, append `-i "Run bus agy-capture so agent-bus can reach this session, then wait."` so the resumed `agy` tab captures its wake token immediately.
4. After `reopen_tabs` launches tabs, trigger a non-blocking, best-effort `bus recover --apply` (after a short settle delay) when the `bus` CLI and `~/.agent-bus/bus.db` exist.

### 13.5a Fixes from the review of 2026-12-22 (Phase 4 and remote leads)

1. **Git pace.** `bus daemon run` takes its loop times from the pathway (`daemon.PACE`): Git polls every 15 s and commits presence every 120 s. Before, it used the hub times (2 s and 30 s). The options `--interval` and `--presence-every` still win.
2. **Git URL check.** `GitRelay` compares the configured `remote.<name>.url` and `pushurl`. `git remote get-url` applies the user's `url.<base>.insteadOf` rules, so each call after the first one failed when a rule matched.
3. **Offline remote lead.** `bus doctor` calls a remote lead gone only when its device has fresh presence without that lead. A device with no fresh presence is unknown: its workers stay assigned, also with `--apply`.
4. **Offline remote worker.** The sweep keeps an expired `remote_sessions` row for `keep_remote_sessions` (7 days). Rename, role change, remove and end of group also send the `lead_update` to these workers, and the envelope lives as long. All other readers still see only fresh rows. The local notice keeps `message_ttl`.
5. **`bus daemon stop`.** When the service manager already ended the daemon (`schtasks /End` is a hard kill), stop releases its lock and reports success, so a restart does not wait for `lock_ttl`.

Fault rows `rv *`.

### 13.6 agy zero-capture discovery (`daemon/cli_*.json`, 2026-12-22)

Each `agy` CLI process writes `<agy-cli-dir>/daemon/cli_<httpPort>.json` with `pid`, `httpPort` and `csrfToken` (checked on agy 1.6.1, macOS). Its token differs from `ANTIGRAVITY_CSRF_TOKEN` of the shell tool, but the language server accepts both. So a resumed conversation needs no `bus agy-capture` (this ends the problem in 11.12, "agy token after a resume").

`adapters/agy.py`:

1. `resolve_token`: a live captured `.env` file first, then `discover_daemon`.
2. `discover_daemon` needs proof that the daemon serves the conversation. All agy processes of one profile read the same conversation database: a wrong daemon answers `GetConversation` with `RUN_STATE_IDLE`, and `agentapi send-message` returns 0 even for an unknown id. A guess thus loses the wake and records it as delivered.
   - macOS and Linux: the daemon PID holds `presence/<conv>.lock` open (13.3).
   - Windows, or when `lsof` fails: only a single `RUN_STATE_RUNNING` daemon. An idle conversation has no proof, not even with one live daemon. The send fails and the message stays queued.
3. `bus hook agy-pre` accepts only the lock proof (`require_lock=True`). The hook runs inside a turn, so `RUN_STATE_RUNNING` is always true there. On Windows it thus still reminds the agent to run `bus agy-capture`.
4. `AGY_DAEMON_DIR` sets one agy-cli dir for the lookup; empty turns it off. The tests use it so that they never read a real session.
5. The bus never changes or deletes `cli_*.json` (Rule 8) and never prints its token.

**Shared `agy server` mode (live-verified 2026-12-23, `agy` 1.6.3, macOS):**

- The shared server (`agy server start`) writes `daemon/cli_<httpPort>.json` (with the server PID) and holds `presence/<conv>.lock` for every attached `agy --server` tab. Attached terminal client processes hold no presence locks and write no `cli_*.json`.
- Both `run_command` (`bus lead` / `bus join`) and MCP (`agent-bus-mcp`) execute under the shared server PID, so `discover_daemon()`, `bus ls`, and zero-capture `bus send` work across attached tabs.
- `identity()` merges live `.env` files and `_daemon_identity_hits(pids)` (deduped by conversation id, `.env` first) so a zero-capture tab is never misidentified as a sibling tab that has a `.env` file on the same server PID. When two tabs on the same server run turns concurrently, `identity()` returns `None` (`agy:?`) and the agent passes `me` (12.1).
- Exiting an attached client releases its `presence/<conv>.lock` (zero-capture discovery stops matching while closed, while a captured `.env` stays valid as long as the shared server runs); `/detach` keeps the lock while detached.

Option not built, for Windows: the `agy-pre` hook finds its parent agy PID and saves the token from that PID's `cli_*.json`.

Tests: `tests/test_agy_capture.py`; fault rows `agyd *`.

## 15. Session suggestions and file sending (2026-12-22)

### 15.1 `$name` suggestions

`bus complete TOKEN [--json]` (`agent_bus/complete.py`) is read only and lists the sessions that `$name` or `$device/name` can mean. Order: sessions that can be woken, then `?`, `no token` and gone; then a match at the start of the name, of a later part (`$opus` finds `phd-opus-1`), or of the device.

- **Claude Code:** the mod `plugins/bus-complete` answers `prompt.autocomplete` for `$` tokens. A row writes the real address, so the agent never sees `$`. Any error shows no rows.
- **Codex (0.179.0):** `$` opens its own menu of skills and apps, and there is no API for more rows. `$device/name` matches nothing there and stays as text. `bus hook prompt` (`UserPromptSubmit`) then adds the address as context.
- **agy (1.6.2):** no menu API. `PreInvocation` gets the prompt as `lastUserInput`, so `bus hook agy-pre` adds the address in the first model call of a turn.

The hooks explain only a token whose device the bus knows, because `$build/out` is a normal shell path. If several sessions match, the agent gets the list and must not guess.

### 15.2 File sending

`agent_bus/files.py`. States: `ready` → `fetched` on one device; `sending` → `sent` → `fetched` or `refused` at the sender and `receiving` → `ready` → `fetched` at the receiver; `expired` after `keep_files`.

1. `staged` checks the source (`check_source`) and copies the file into `files/<id>/`. The message or task text gets one line per file: id, name, size, SHA-256.
2. `Batch.commit` stores the file records and, for another device, the `file` envelopes, in the same transaction as the message or task. So the daemon never sends a file whose message was refused, and an error deletes the copies. The daemon pushes the envelope first and then the 512 KB chunks as normal relay blobs.
3. The envelope has a plain-text `chunks` list. The payload can be encrypted, and without the list a relay would delete the chunks after its blob grace (1 h).
4. The receiver does not ack the envelope until it has all chunks and the SHA-256 of the whole file is right. The relay keeps the chunks until this ack.
5. A daemon cycle uses about 5 s for uploads and 5 s for downloads, for all files together (`Budget`), then goes on with messages. An interrupted transfer continues at the next chunk. A file whose last download failed goes to the end of the next cycle, so one slow or lost chunk cannot stop the others.
6. The message does not wait for a large file. `file_get` then returns `receiving` and the percentage, and a message wakes the caller when the file is there, when it is refused, or when its time ends. The check and the wait are one transaction, and so are the end of the file and the queued message.
7. `fetched` and `refused` go back in an `ack` envelope, which older versions ignore.

**Old versions.** They reject an unknown envelope kind and ack it, so a file would be lost with no error. So each device publishes `caps: ["files"]` in its presence, and the hub says `"files": true` in `/health`. The sender refuses when one is missing.

**Safety.** The MCP server reads files outside the agent's permission rules. A prompt injection could ask it to send a key. `check_source` therefore works on the real path (after links) and allows only the project of the session or `send_dirs`; `never_send`, the bus folder and secret names always win. The home folder is never a project, also when it is a Git repo. The receiver makes the name safe again, checks the size, the total and the id, and binds the sender to its device. It cannot stop an agent that has a shell.

**Whose project.** The `me` argument is written by a model and can name a session of another project, so it opens no folder. The MCP server uses the detected session (Claude, agy). For Codex it uses `_meta.threadId`, which Codex itself adds to each tool call (seen in 0.179.0), and the folder that this thread had at `bus join`. With no verified session, only `send_dirs` count.

**Creator with no device.** A task from `user:cli` on another device has no address for files, so `task_update` with files is refused there.

Not built: folders (send an archive), and encryption from device to device through the HTTPS hub.

Tests: `tests/test_complete.py`, `tests/test_files.py`; fault rows `cp *` and `f *`.

## 16. MCP servers take over a new install by themselves (2026-12-22)

Before, each open session kept its old MCP server after an upgrade until the user reconnected it (11.11). Now the server replaces its own process with the new code (`refresh.py`, `execv`). The process id, stdin and stdout stay, so the CLI sees no break.

1. **When.** Between two requests: before each request, and every 15 s while idle. The installed files must differ from the ones the server started with (`servers.fingerprint`: path, time and size of each `.py`) and be stable for 2 s, because an install replaces them one by one.
2. **Test first.** The server runs the new code once with `--check`: it makes a server and prints a ready line (exit code 0 alone is no proof, an empty module also gives 0). Then the files must still be the ones from before the check. If the check fails, it keeps its old code, logs `mcp_refresh_failed`, and tries the same code again after 10 minutes. A version before 0.3.1 does not know `--check`, so a downgrade needs a reconnect.
3. **Not during a sweep.** The timer thread holds a lock in each sweep, because `execv` ends all threads.
4. **No lost request.** The server reads stdin itself (`os.read`), not through a Python stream that reads ahead. Bytes that no request used go to the new process in an unlinked temporary file. The request that starts the refresh is answered by the new code.
5. **New tools.** The new process sends `notifications/tools/list_changed` when the tool list differs. The `instructions` of the server do not change in a running session.
6. **`bus doctor` and `bus adopt`.** `ps` still shows the start time of the old process, so the new command line has `--refreshed <time>`, and `servers.mcp_servers` uses the later of the two.

Live check with two builds, one session each (macOS): the build changed from A to B with no reconnect in all three CLIs. The new tool was usable at once in Claude Code 2.1.355 and agy 1.6.2. Codex 0.179.0 did not show it in the same turn: its `mcp_tool_list_changed` feature is off by default. The manual way in agy is `/mcp`, agent-bus, Restart (checked on 1.6.2; no exit needed).

Not built: Windows. `execv` starts a second process there, and the CLI would lose the first one. `AGENT_BUS_REFRESH=0` turns the refresh off.

Tests: `tests/test_refresh.py`; fault rows `r *`.

## 17. Owner session search, `--bus` wrapper auto-join, and future tier notes (2027-01-01)

### 17.1 Implemented (`owner` tier)

1. **Opt-in unjoined presence (`settings.publish_unjoined = false` by default).**
   When `settings.publish_unjoined` is `true` in `~/.agent-bus/config.json` and the relay enforces per-tier presence filtering (`HubRelay`; never folder/Git relays), `publish_local_presence` appends unjoined live local sessions discovered by `ops.discover_live_sessions()` to the device presence snapshot (`joined: false`, `wakeable: bool`, `title: str | null` capped at 120 chars, `expose: "local"`). Optional `{"presence": {"exclude_dirs": ["/abs/path", ...]}}` omits sessions whose `cwd` is under a listed folder and fails closed on config errors or unknown `cwd`.
2. **Strict `owner`-only visibility.**
   `policy.filter_presence_for_viewer()` drops every `joined: false` entry and blanks `title` for all non-owner tiers (`peer`, `segmented`, `bot`, `readonly`), including own-device snapshots. Setting `expose: "local"` on unjoined entries gives defense-in-depth against older hub builds.
3. **Filtered `bus_list` and CLI search (`bus find`, `bus ls --all`).**
   - `bus_list()` with no filters keeps its compact joined-only output.
   - `bus_list(query?, device?, kind?, include_unjoined?)` (both local MCP and Remote MCP) searches local and remote sessions by address, title, team name, folder, device, and (locally) native ID and label, returning full qualified `<device>/<address>` strings and `wakeable` flags.
   - Unnamed unjoined Claude sessions (`claude:<sessionId>`) are addressable via `claude_entry()` falling back to `entry_by_session()`.
4. **Wrapper `--bus <spec>` auto-join and auto-rename (`AGENT_BUS_AUTO_JOIN` + `AGENT_BUS_AUTO_JOIN_TOKEN`).**
   - Value format: `lead`, `lead:<name>`, `<name>`, `<name>:<lead>`, `:<lead>`, or `:` (`<lead>` accepts `boss`, `@boss`, `<device>/@boss`, `<device>/boss`, or `none`). Colon (`:`) separates name and lead so `/` stays unambiguous for cross-device leads.
   - `ops.auto_join_from_env()` joins idempotently once per `(kind, native_id)` (`bus.meta` key `auto_joined:<kind>:<native_id>`) and scopes each launch via `AGENT_BUS_AUTO_JOIN_TOKEN=<kind>:<id>` so nested child agents never inherit the parent's join. It only takes over a confirmed dead node (`_alive is False`), never a live or unknown-liveness session (such as Codex). Ambiguous (`NeedLead`) or unavailable leads fall back to unassigned (`none`) with a warning instead of failing startup.
   - Auto-rename:
     - Claude (`cld` / `cld.ps1`): passes `-n <name>` (unless caller supplied `-n`/`--name`), sets terminal title, and renames Herdr pane if `HERDR_PANE_ID` is set.
     - Antigravity (`agi` / `agi.ps1`): `adapters.agy.rename_native()` calls local loopback `ConversationService/UpdateConversation` (`annotations.title`) on auto-join; wrapper also renames Herdr pane.
     - Codex (`cdx` / `cdx.ps1`): renames Herdr pane; Codex CLI has no startup name flag or documented rename RPC (Rule 8 forbids writing Codex's SQLite directly).

### 17.2 Future Notes: Non-`owner` Tiers and Finer Session Controls (Not Implemented Yet)

Do not implement these until thoroughly planned and threat-modeled:

- **Device tiers already cover coarse trust (`policy.py`):**
  - `readonly`: search/list only (joined sessions), zero sends.
  - `bot`: untrusted push only (`allow_targets`, `[UNTRUSTED bot]` prefix, `wake=false` unless target has `expose="bot"`).
  - `segmented`: task/lead-scoped talk only (cannot browse unrelated sessions or create tasks).
  - `peer`: scoped two-way talk (`allow_targets`).
- **Open design questions before extending search or directionality to non-`owner` tiers:**
  1. **Discovery on `peer` / `readonly` devices:** Should `peer` or `readonly` devices ever see unjoined sessions (even redacted without `cwd`/`title`), or stay joined-only permanently? Default recommendation: keep unjoined sessions `owner`-only.
  2. **Interruption control (`expose="passive"` / "do not wake"):** Instead of one-way vs two-way device ACLs (which break `task_claim`/`task_update`/`bus_ack`), consider a session-level `expose="passive"` option that accepts inbox messages (`wake=false`) while refusing remote wakes into an interactive session.
  3. **One-way announcement / notification channels:** If a non-`owner` device truly needs one-way send with no reply or listing, model it as a narrow `bot` or webhook-style intake node (`expose="bot"`, `wake=false`) rather than a per-device capability matrix.
  4. **Audit & HUD toggles:** Consider letting `agent-hover` toggle a session's `expose` mode (`all` / `team` / `passive` / `local`) and show which sessions are currently discoverable across devices.

Tests: `tests/test_owner_search_and_auto_join.py`.

## 14. Sources

- Claude Code cross-session messaging: https://code.claude.com/docs/en/cross-session-messaging
- Claude Code agent teams: https://code.claude.com/docs/en/agent-teams
- Codex subagents: https://learn.chatgpt.com/docs/agent-configuration/subagents
- `codex queue` (third-party blog): https://codex.danielvaughan.com/2026/08/21/codex-queue-inter-session-messaging-codex-cli-v0149-orchestration-automation-agent-to-agent/
- Antigravity subagents: https://antigravity.google/docs/subagents?tab=cli
- agent-intercom: https://github.com/iambashar/agent-intercom
- mcp_agent_mail: https://github.com/Dicklesworthstone/mcp_agent_mail
- Ahmed/agentbus (JSONL + hooks): https://github.com/Ahmed/agentbus
- agent-hover: https://github.com/scsnake/agent-hover
- Local checks: `codex queue --help`, `codex features list`, `agy --help`, `agy agentapi --help`, `agy changelog`, `~/.claude/sessions/*.json`

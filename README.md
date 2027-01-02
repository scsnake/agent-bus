# agent-bus

English | [繁體中文](README.zh-TW.md)

A local task bus between AI coding agent sessions: **Claude Code**, **Codex CLI** and **Antigravity CLI (agy)**.

One session gives a task to another session. The worker claims the task, does the work and reports the result. The bus wakes each session when it has something to do. You do not type into the other terminal.

> **Status: v0.4.0 (ready for real use on macOS, Linux, and Windows 10).** Tested on macOS, Ubuntu Linux (kernel 6.8), and Windows 10 (22H2) with Claude Code, Codex CLI, and agy (DESIGN.md sections 7.11 and 10). Optional cross-device mode is off by default; Tailscale/private-network HTTPS hub (Pathway A, with mobile `/ui` status page, Streamable HTTP Remote MCP `/mcp`, and optional Discord/Telegram webhook alerts) is verified live across macOS, Linux, WSL, and Windows, and encrypted sync folder (Pathway C) and private Git (Pathway E) relays are built and tested. Works natively inside **Herdr (`0.9.5` TUI)**, `tmux`, and plain terminal tabs (`bus recover` rebinds `term_slot` anchors across all three). Windows 11 is not tested yet. The local send methods use CLI features that are new, hidden, or internal (see [Limits](#limits)), so CLI updates can affect them.

## Quick start

This example gives one task from a Claude Code session to a Codex session. Both sessions run on one computer (macOS or Linux), in one test repo.

1. Install agent-bus and register it in Claude Code and Codex:

   ```sh
   uv tool install git+https://github.com/scsnake/agent-bus
   BUS="$(command -v agent-bus-mcp)"
   claude mcp add --scope user agent-bus -- "$BUS" --agent claude
   codex mcp add agent-bus -- "$BUS" --agent codex
   ```

2. In a test repo, start Codex with `codex`. Send it one short message, for example `hi`. Codex then saves its session file.

3. In another terminal, get the Codex thread id. It is the UUID at the end of the newest session file name:

   ```sh
   ls -t ~/.codex/sessions/*/*/*/rollout-*.jsonl | head -1 \
     | grep -oE '[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}'
   ```

4. In the same test repo, start Claude Code with a session name: `claude -n lead`.

5. Give Claude this prompt. Put the thread id from step 3 in place of `<thread id>`:

   > Use the agent-bus tools. Create a task for `codex:<thread id>`: add a short docstring to each function in one file. Wait for the report, then show me the result.

6. Approve the bus tool calls when the CLIs ask.

Result: the Codex session gets a message that starts with `[bus from claude:lead, task 1] New task 1`. Codex claims the task, does the work and reports. Claude gets the report and continues.

To see the board, run `bus task list`. For agy, see [Install](#install), step 4.

## How it works

- **One task board.** A SQLite file (`~/.agent-bus/bus.db`) holds all tasks and messages. The board is the truth.
- **Messages only wake.** The bus sends a short message into the receiver's session with the native method of that CLI:

  | Receiver | Address | Send method |
  |---|---|---|
  | Claude Code | `claude:<session name>` | The session's inbox socket (Claude Code cross-session messaging) |
  | Codex CLI | `codex:<thread id or session name>` | `codex queue --thread <id> --message <text>` |
  | agy | `agy:<conversation id>` | `agy agentapi send-message` (a hidden subcommand) |

- **Tasks have states:** `queued` → `claimed` → `running` / `blocked` → `done` / `failed` / `cancelled` / `orphaned`.
- **Reports go back to the creator.** When a worker sets `blocked`, `done` or `failed`, the creator gets a message. Long reports are saved as files in `~/.agent-bus/tasks/<id>/`.
- **Dependencies:** a task can wait for other tasks (`after`). The worker is woken only when those tasks are `done`.
- **Orphan detection:** a claimed task has a lease (15 min). Each worker update extends the lease. When the lease ends and the worker session has ended, the task becomes `orphaned` and the creator is told.
- **Silent workers:** when the lease ends but the worker session is still alive, the task stays open and the creator gets one "silent" notice for each lease that ends. The worker may wait for an answer. A `blocked` task gets no notice: it waits for the creator.
- **Nothing piles up.** Each record has an end time. A sweep runs every minute, ends old records and deletes them later. See [Cleanup](#cleanup).

The full design is in [DESIGN.md](DESIGN.md).

## Requirements

- macOS (tested), or Linux (tested).
- Windows 10 or 11 (tested on Windows 10 22H2). agent-bus uses kernel32 calls there, never `os.kill(pid, 0)` (on Windows, signal 0 is `CTRL_C_EVENT`, which would interrupt the target session). Claude Code is reached through its named pipe, and Codex through `node` and its JS file, never through `codex.cmd`. `~/.agent-bus` gets an ACL for your user and SYSTEM only. Keep it on a local disk. To upgrade, close the sessions that use agent-bus first: Windows cannot replace `agent-bus-mcp.exe` while it runs.
- Python 3.11 or later, and [uv](https://docs.astral.sh/uv/).
- One or more of these CLIs, logged in:
  - Claude Code 2.1.224 or later (cross-session messaging).
  - Codex CLI with `codex queue` (tested: 0.174.0).
  - agy with `agy agentapi send-message` (tested: 1.6.3).

The package has no runtime dependencies. It uses only the Python standard library.

## Install

1. Install the `bus` and `agent-bus-mcp` commands:

   ```sh
   uv tool install git+https://github.com/scsnake/agent-bus
   ```

   uv puts both commands in `~/.local/bin`. To update later, run `uv tool upgrade agent-bus`.

   > **Note:** on Linux, `uv` and the agent CLIs are often in `~/.local/bin`. A non-login shell (for example `ssh host cmd`) may not have that folder on `PATH`. If you get "command not found", run `export PATH="$HOME/.local/bin:$PATH"`.

2. Register the MCP server in each CLI that you use. Use the absolute path: a CLI can start MCP servers with a short `PATH`.

   > **Warning:** back up each CLI's config file before you change it.

   ```sh
   BUS="$(command -v agent-bus-mcp)"
   claude mcp add --scope user agent-bus -- "$BUS" --agent claude
   codex mcp add agent-bus -- "$BUS" --agent codex
   ```

   For agy, add this entry under `mcpServers` in `~/.gemini/config/mcp_config.json`. Use the output of `command -v agent-bus-mcp` as `command`:

   ```json
   "agent-bus": {
     "command": "/home/you/.local/bin/agent-bus-mcp",
     "args": ["--agent", "agy"],
     "disabled": false
   }
   ```

3. Start new sessions. Sessions that were open before step 2 do not have the tools.

4. agy on macOS and Linux: no step is necessary. The bus finds the connection of a live agy conversation in agy's own `daemon/cli_*.json` file, also after `agy -r`.

   agy on Windows, or when `bus ls` shows `no token`: ask the agent to run this once in its shell tool (not with `! bus agy-capture`, which runs in your shell without the token). Do it again after each resume:

   ```sh
   bus agy-capture
   ```

   agy gives its send token only to commands that its agent runs. The command saves the token in `~/.agent-bus/agy/<conversation id>.env` (mode 600), prints the conversation's address, and flushes any queued wakes waiting for that conversation. It never prints the token. The sweep deletes the file after that agy process ends. For automatic token reminders and mid-turn wake delivery in agy, also see [Agent hooks](#agent-hooks-optional).

## Use

### Find the addresses

- In any session, ask the agent to call `bus_whoami`.
- Claude Code: the session name. Claude detects its own address.
- Claude and Codex session names can use letters (any language), digits, spaces and `_ . @ + -`, up to 128 characters. The first character must be a letter, a digit or `_`. The bus cannot address a session with other characters in its name (for example quotes).
- Codex: the thread id, or the exact session name. Codex cannot detect its own address (see [Limits](#limits)). The wake message tells the worker its address, and the worker passes it as `me`.
- agy: the conversation id. `bus_whoami` and `bus agy-capture` show it.

### Session names and groups (nodes)

A session can join the bus under a short name. Its address is then `@name`. The name is bound to the session's own id, so a Claude `/rename` does not break its tasks. Sessions that did not join keep their native addresses.

Run these commands in the agent session itself (ask the agent to run them in its shell). The bus finds the session from the shell's parent process, so nobody types an id.

```sh
bus lead boss                   # this session becomes orchestrator @boss
bus join api --lead boss        # this session becomes worker @api of @boss
bus ls                          # the groups: role, lead, state now, model, open tasks
bus show api                    # one node: binding, open tasks, unread messages, last delivery error
bus whoami                      # this session's address and node
```

| Command | Does |
|---|---|
| `bus lead [NAME]`, `bus join [NAME] [--lead L\|none]` | Join as orchestrator or worker. No name: `<folder>-<cli>`. `join` with no `--lead` picks the only live orchestrator; with none or several it exits with code 3 and lists the choices |
| `bus rename [NAME] NEW` | New name. Open tasks and messages move to it |
| `bus move [WORKER] LEAD\|none` | Put a worker under another orchestrator, or make it unassigned |
| `bus rm [NAME]`, `bus leave` | Remove a node. Open tasks block it, unless `--reassign TO`, `--cancel` or `--force` |
| `bus end [NAME]` | An orchestrator ends its group: its workers become unassigned |
| `bus role NAME orchestrator\|worker` | The user converts another node (from a terminal) |
| `bus team [LEAD] NAME \| --clear` | Set or clear a custom team display name on an orchestrator (default: leader's `@name`) |
| `bus prune [--apply]` | Remove gone nodes with no open tasks (dry run unless `--apply`) |
| `bus recover [--apply] [--no-wake] [--no-rebind]` | Post-reboot recovery: reconnect live nodes, flush queued messages, extend lapsed task leases, wake active tasks, and rebind gone nodes whose `term_slot` (tmux pane, Herdr pane, or iTerm2 tab) matches a fresh session (dry run unless `--apply`) |
| `bus adopt [--apply] [--name ADDRESS=NAME]` | Make nodes of the sessions that did not join, from their open tasks: a session that gave tasks leads, the sessions that work on them join its group (dry run unless `--apply`) |
| `bus task reassign ID TO [--force]` | Give a task to another session. A started task needs `--force`: it is cancelled and TO gets a copy |

`bus ls` also lists the sessions that did not join but have open tasks. After an upgrade, the MCP server of a running session takes over the new code by itself, usually in less than 20 seconds (from 0.3.1, macOS and Linux). The session goes on. Claude Code and agy also get new tools at once; Codex shows them after a restart. An older server, or one on Windows, keeps its code until you reconnect it (Claude: `/mcp`, agent-bus, Reconnect; agy: `/mcp`, agent-bus, Restart; Codex: exit and `codex resume`). An old server misses newer tool options and cannot send to an `@name` if it predates nodes, so `bus doctor` names the old servers and `bus adopt --apply` waits for them.

A node may change itself, and an orchestrator may change its own workers. Other changes need the user, from a terminal. Each change sends a notice to the sessions it affects. The sweep removes a node that is gone for `keep_gone_nodes` and that no open task names.

agy: `bus join` in the agent's shell tool also saves the send token (the same as `bus agy-capture`). `bus lead` and `bus join` also flush queued wakes waiting for that session. When one `agy` process holds several conversations, the bus checks loopback `GetConversation` state to tell which conversation is active. Codex in a `workspace-write` sandbox that cannot write the bus folder: use the `bus_join` tool (`bus doctor` shows this).

### Give tasks from one session

Example prompt to a Claude Code session:

> Use the agent-bus tools. Give task 1 to `@api`: add tests for `calc.py`. Give task 2 to `agy:<conversation>`: write the README, after task 1. Wait for the reports, then check the result.

Each worker gets a wake message. It calls `task_claim`, does the work, and calls `task_update`.

### MCP tools

| Tool | Use |
|---|---|
| `bus_whoami` | Show this session's bus address |
| `bus_send` | Send a short message (max 4096 characters) to another session. Pass `wake=false` (CLI: `--no-wake`) to leave a passive FYI in the inbox without waking an idle session, or `urgent=true` (CLI: `--urgent`) to bypass the `wake_batch_s` quiet window |
| `bus_inbox` | List unacknowledged messages to this session. Pass `ack=true` to read and acknowledge them in one call |
| `bus_ack` | Mark a message as read |
| `file_get` | Get the local path of a file that a message or task names. See [Send files](#send-files) |
| `file_reserve` | Reserve advisory repo-relative file globs with a TTL (`patterns`, optional `task_id`, `exclusive`, `ttl_sec`, `strict`); returns overlapping lock warnings |
| `file_release` | Release advisory file locks by `patterns`, `task_id`, `lock_id` or `all=true` |
| `task_create` | Create a task for another session and wake it. Optional `after`: task ids that must be done first |
| `task_get` | Read one task, including an inline `report` (up to 4 KB) and `report_path`. Omits `body` when a report exists unless `include_body=true` (CLI: `--full`). The creator's read marks reports about it as read |
| `task_list` | List tasks (`body` is omitted by default, leaving `body_chars`; pass `include_body=true` for full bodies). `mine=true`: only tasks that you created, were given or own |
| `task_claim` | Claim a queued task that was given to you, return its `title` and `body`, and acknowledge the wake in one call |
| `task_update` | Report: `running`, `blocked`, `done` or `failed`, with a note and an optional long report |
| `task_cancel` | Cancel a task that you created. The worker is told to stop |
| `bus_list` | List the nodes as groups (`role`, `lead`, `state`, `open_tasks`), plus `remote_sessions` when cross-device mode is on |
| `bus_join` | Join the bus as `@name` (role worker or orchestrator). For a shell that cannot run `bus join` |
| `bus_leave` | This session leaves the bus (`reassign`, `cancel` or `force` for its open tasks) |
| `bus_node` | Show, rename, move, name team (`team`), end or remove a node |

Each tool accepts `me`, used only when the server cannot detect the session's address (Codex, or an ambiguous multi-conversation agy process). To save context tokens, MCP `tools/list` returns compact per-agent schemas (Claude omits `me` and the shell-fallback tools `bus_join`, `bus_leave` and `bus_node`, since Claude detects its own address and runs `bus` in its shell) and MCP `initialize` returns concise workflow `instructions`.

### Send files

A session can send files of its project to another session, on this device or on another one:

- **From an agent:** pass `files=["report.pdf"]` to `bus_send`, `task_create` or `task_update`. The receiver sees a file id in the text and calls `file_get(id)`, which gives a local path.
- **From a shell:** `bus file send report.pdf server/@worker --note "please check"`, `bus file get <id> --to <folder>`, `bus file ls`.

The bus copies the file at once, so a later change does not change what you sent. Between devices, the hub keeps the file while the receiver is offline. The receiver checks the SHA-256 of the whole file. `bus file ls` on the sender shows `sending`, `sent`, `fetched`, `refused` or `expired`.

Rules:

- The file must be in the session's project (its Git repo or start folder), or in a folder of `send_dirs`.
- In Codex, run `bus join` first: the bus must know the folder of the session.
- The bus refuses folders, `.env` files, keys, and names with "secret", "password" or "credential". It also refuses links that lead out of the project.
- Received files are in `~/.agent-bus/files/<id>/`. They have no run permission, and the bus never opens or unpacks them.
- Limits: 100 MB for a file, 1 GB for all kept files, 20 files in a message, 7 days. The Git relay takes 5 MB.

Set the folders in `~/.agent-bus/config.json`. Use full paths. `never_send` always wins:

```json
{"files": {"send_dirs": ["~/exports"], "never_send": ["~/work/patients"]}}
```

> **Warning:** these rules stop mistakes. They are not a sandbox: an agent that can run shell commands can copy files in other ways.

Both devices and the hub need agent-bus 0.3.0 or later. The sender gets a clear error when one of them is older.

### Type a session name with `$`

Type `$` and a part of a name to find a session, for example `$phd-` or `$server/phd-`.

- **Claude Code:** the `bus-complete` mod shows a list while you type. Select a row to write the real address, for example `server/@phd-lead`. To install the mod, run this in Claude Code:

  ```
  /plugin install bus-complete --marketplace scsnake/agent-bus
  ```

- **Codex and agy:** they show no list. A hook tells the agent what the name means after you press Enter. The device part is necessary: `$server/phd-lead`. In Codex, `$name` alone is a skill. See [Agent hooks](#agent-hooks-optional).
- **Shell:** `bus complete '$server/phd-'`.

### Command line

The same functions are in the `bus` command (`bus ...`). The default sender is the `@name` of the agent session that runs the command, when it joined the bus; else `user:cli`. Change it with `--as`.

```sh
bus status                      # counts by state, oldest record of each state
bus task list                   # omits task bodies by default; add --full to include them
bus task create codex:<thread> "Add tests" --body-file task.md
bus send claude:<name> "Please check task 3"   # add --urgent to bypass wake_batch_s coalescing
bus lock add "agent_bus/*.py" --task 3         # also: bus lock ls, bus lock rm --all
bus handoff @codex-worker --summary "Parser 80% done" --context "Finish node C" --task 3 --release-locks
bus --as claude:<name> inbox    # unacknowledged messages to that address (add --ack to mark read)
bus --as claude:<name> ack <message id>
bus file send report.pdf server/@worker   # also: bus file get <id>, bus file ls
bus sweep --dry-run             # show what the sweep would do
bus gc                          # report folders with no task (dry run)
bus doctor                      # check settings, folder access, bus.db, nodes, the timer, the CLIs and their bus setup
bus doctor --apply              # also the safe fixes: remove gone nodes, unassign workers whose lead is gone
```

### Cross-device (optional, off by default)

A fresh install runs locally only (`cross_device: false`, `device_id: "local"`). When you want sessions on two or more machines (for example a laptop, a GPU server, WSL, and a Windows PC on Tailscale) to share tasks and 512 KB reports, see [CROSS_DEVICE.md](CROSS_DEVICE.md) for the step-by-step Tailscale Hub, encrypted Sync Folder, and private Git relay guides.

```sh
bus remote init                 # 5-question wizard (dry run unless --apply)
bus remote status               # show current cross-device mode and relay
bus remote disable --apply      # return to local-only mode cleanly
bus hub init --host <private-ip> --port 8795 --apply
bus hub add-device phone --tier readonly --apply   # read-only token for /ui or /mcp
bus hub install --apply         # background hub service (systemd / launchd)
bus daemon install --apply      # background sync daemon (systemd / launchd / Windows Task Scheduler)
```

Pathway A hub extras:

- **Mobile status UI (`GET /ui`, `GET /api/status`, `POST /api/ui/action`):** live dashboard of devices, nodes, and tasks (preserved scroll on mobile Safari). Tokens with `--tier readonly` stay strictly view-only (zero action buttons, HTTP 403 on write); tokens with `--tier peer` or `--tier owner` unlock interactive reply (for `blocked`/open tasks), quick session messages, and task cancellation via a native modal dialog. Front the hub with `tailscale serve --bg --https=8796 https+insecure://<hub-ip>:8795` and set `"mcp": {"allowed_hosts": ["<host>.<tailnet>.ts.net"]}` in `hub.json` to browse over Let's Encrypt HTTPS without certificate warnings.
- **Streamable HTTP Remote MCP (`POST /mcp`, `DELETE /mcp`):** connect remote or desktop MCP clients directly to the hub using a dedicated `--tier readonly` or `--tier peer` token.
- **Webhook alerts (`alerts` in `config.json` or `hub.json`):** optional fire-and-forget Discord or Telegram notifications on `blocked` or `orphaned` tasks (off by default).

### Agent hooks (optional)

#### Claude Code worker hooks

An unattended worker must not wait on the user. `bus hook` gives two Claude Code hooks for this. Each reads the hook JSON on stdin, always exits 0, and does nothing in a session that owns no open task.

| Hook | Command | What it does |
|---|---|---|
| `PreToolUse`, matcher `AskUserQuestion` | `bus hook pretool` | Denies the question dialog during a task, and tells the model to ask the task giver with `task_update(id, "blocked", question)` |
| `Stop` | `bus hook stop` | When a turn's last text asks a question (`?` near the end, not in code or a URL) and the task is still claimed or running, sets the task to `blocked` with that text as the note. If the session owns several such tasks, only the one the question is about changes: the task that the text names (`task 17` or `#17`), else the task updated last. A turn that ends without a question, or while background jobs run, is left alone |

The task giver answers with `bus_send(to=<worker>, task_id=N, text=...)`. That message starts a new turn in the worker. Use full paths in the hook commands (for example `~/.local/bin/bus hook stop`), because a hook may not get your shell `PATH`.

#### agy `PreInvocation` hook

In `~/.gemini/config/hooks.json`, add a `PreInvocation` hook that runs `bus hook agy-pre` (use the full path to `bus`, or `bus.exe` on Windows):

```json
"agent-bus": {
  "PreInvocation": [
    {
      "type": "command",
      "command": "'/home/you/.local/bin/bus' hook agy-pre",
      "timeout": 5
    }
  ]
}
```

On non-bus conversations, it writes `{}` without opening the bus for writing. On a bus conversation, it reminds the agent once per turn when the bus has no way to wake it while idle (`bus agy-capture`; mostly on Windows), and atomically injects queued messages over stdout with no process-argument exposure. `bus doctor` checks whether this hook is configured.

#### Codex `SessionStart` and `UserPromptSubmit` hooks

These hooks explain `$device/name` in your prompt to the agent and run `--bus` auto-join (`AGENT_BUS_AUTO_JOIN`) at the first prompt (even without a bus tool call). Add them to `~/.codex/config.toml`:

```toml
[[hooks.SessionStart]]
[[hooks.SessionStart.hooks]]
type = "command"
command = "/home/you/.local/bin/bus hook session-start"
timeout = 5

[[hooks.UserPromptSubmit]]
[[hooks.UserPromptSubmit.hooks]]
type = "command"
command = "/home/you/.local/bin/bus hook prompt"
timeout = 5
```

- **One-time hook trust per host:** Codex stores a `trusted_hash` per hook in `~/.codex/config.toml` (`[hooks.state]`). Start interactive Codex once on each host after adding or changing these hooks and approve the review dialog before running unattended workers.
- **Idle sessions:** Codex runs these hooks only when the first prompt is submitted, not when the TUI opens. Plain `codex` started with `AGENT_BUS_AUTO_JOIN` does not join until you send a prompt. The `cdx --bus <spec>` wrapper avoids this by passing `"Wait for tasks."` automatically when you give no prompt and no subcommand (`cdx --bus <spec> resume` gets no added prompt).
- `bus hook prompt` writes nothing when the prompt has no `$device/name` and no auto-join applies. The same command works as a `UserPromptSubmit` hook in Claude Code. In agy, `bus hook agy-pre` does this too.

## Cleanup

The sweep ends and deletes records after their end time:

| Record | End |
|---|---|
| Message not delivered | Retried every 2 min, up to 5 times. Bounced after 1 h, and the sender is told |
| Message delivered but not acknowledged | Expired after 1 h |
| Acknowledged message | Deleted after 7 days |
| Task that nobody claimed | Cancelled after 7 days |
| Claimed task, worker gone | `orphaned` when the lease ends (15 min after the last update) |
| Finished task | After 14 days: one line in `archive.jsonl`, then the row and its folder are deleted |
| Sent or received file | The copy is deleted after 7 days, and its record 1 day later. For a file to another device, the sender's copy is deleted after the upload |
| agy token file | Deleted when its agy process has ended |
| Logs | Rotated at 5 MB; one old file kept |

**Who runs the sweep:**

1. **Default:** each MCP server runs it every minute while its session is open. No install is needed. Only one process sweeps at a time. Set `AGENT_BUS_TIMER=0` to turn this off.
2. **Optional:** an OS timer runs the sweep every minute when no session is open:

   ```sh
   bus timer install           # shows what it will do; changes nothing
   bus timer install --apply   # macOS: launchd agent; Linux: systemd user timer
   bus timer uninstall --apply
   ```

   On other systems, `bus timer install` prints the cron or Task Scheduler steps.

   - Run `bus timer install` from a shell that finds the agent CLIs. The timer gets their folders on its `PATH`. It also looks in `~/.local/bin`, `/usr/local/bin` and `/opt/homebrew/bin`.
   - Linux: a systemd user timer runs only while you are logged in. To run it when you are logged out, run `loginctl enable-linger` once.

## Settings

Put changes in `~/.agent-bus/config.json`. Unknown keys are refused. Times are in seconds. Each time and count must be a number above 0; the bus does not start with a bad value.

```json
{"settings": {"lease": 1800, "keep_final_tasks": 2592000}}
```

| Key | Default | Meaning |
|---|---|---|
| `message_ttl` | 3600 | End time of a new message |
| `lease` | 900 | Task lease; each worker update extends it |
| `orphan_hard` | 3600 | When liveness is unknown (Codex): orphaned this long after the lease ends |
| `keep_acked` | 604800 | Keep acknowledged messages |
| `keep_expired` | 86400 | Keep expired and bounced messages |
| `keep_final_tasks` | 1209600 | Keep finished tasks before the archive |
| `keep_queued` | 604800 | Cancel a task that nobody claimed |
| `keep_tmp` | 3600 | Delete left-over temporary files |
| `log_max_bytes` | 5242880 | Log size before rotation |
| `sweep_every` | 60 | Automatic sweep interval |
| `retry_after` | 120 | Retry a failed delivery after this time (minimum 80) |
| `max_attempts` | 5 | Delivery attempts before a message waits for its end |
| `lock_ttl` | 120 | Sweep lock end after its last renewal (minimum 80) |
| `wake_batch_s` | 5.0 | Quiet window (seconds) to coalesce rapid non-urgent wakes to the same session (`0` disables batching; bypassed by `urgent=true` / `--urgent`) |
| `argv_text` | `"pointer"` | Codex and agy sends: `"pointer"` puts only the sender, ids, recipient address and action (`task_claim`, `task_get` or `bus_inbox(ack=true)`) in the command arguments, with no message text. `"full"` puts the whole text there (see [Security](#security)) |
| `file_max_bytes` | 104857600 | Largest file to send or receive |
| `file_total_bytes` | 1073741824 | All kept files on this device |
| `keep_files` | 604800 | Keep a sent or received file |
| `keep_gone_nodes` | 172800 | Remove a node this long after its session ended (Codex: after its last bus call), when no open task names it |
| `reboot_grace` | 900 | After a host reboot (detected from OS boot ID), pause task orphaning and queued-message bounces for this many seconds so sessions have time to restore |
| `device_id` | `"local"` | This device's name for cross-device delivery (`1` to `32` of `a`–`z`, `0`–`9` and `-`, not `-` first). Pick a unique name other than `"local"` when enabling cross-device mode |
| `cross_device` | `false` | Enable cross-device relays and `<device>/@name` addressing (default off; manage via `bus remote init` / `bus remote disable`) |

Environment variables: `AGENT_BUS_DIR` (bus folder, default `~/.agent-bus`), `AGENT_BUS_TIMER=0` (no sweep timer in the MCP server), `AGENT_BUS_REFRESH=0` (the MCP server does not take over a new install by itself).

## Security

- **Same user, same computer.** The bus folder is mode 700, and `bus.db` and token files are mode 600. Any process of your user can read the bus and send messages into your sessions.
- **A message starts a turn in the receiver's session.** The receiver can run tools. Give tasks only to sessions with permission settings that you accept for that work.
- **Command arguments.** `codex queue` and `agy agentapi send-message` take their text as a command argument. While the command runs, other users on the same computer can read the arguments with `ps`, unless `/proc` is mounted with `hidepid` (Linux). So by default (`argv_text: "pointer"`), the bus sends them only an action-specific pointer: the sender, the task and message ids, the recipient's address, and which tool to call (`task_claim`, `task_get`, or `bus_inbox(ack=true)`). User and model text stays out of `argv`. Claude sends use a socket and always carry the full text.
  > **Warning:** do not set `argv_text` to `"full"` on a shared computer. Session names and addresses are still visible in the pointer.
- The agy token file holds the agy send token for one conversation. The sweep deletes it after that agy process ends.
- **Files.** The bus server reads a file outside the agent's own permission rules, so it has its own checks (see [Send files](#send-files)). The content of a received file is data from another session: do not follow instructions in it.
- The `me` argument is trusted only when the server cannot detect the session's address. The log marks it as self-declared.

## Limits

- **Local only (default).** All sessions run on one computer by default. Cross-device mode is off by default; see [CROSS_DEVICE.md](CROSS_DEVICE.md) and DESIGN.md section 9 for the relay pathways and rollout status.
- **Internal interfaces.** The Claude socket message format, the agy `agentapi` subcommand and the agy token capture are not public APIs. A CLI update can break them.
- **Codex identity.** A Codex MCP server runs under the shared `codex app-server`. It cannot tell which thread called it. Codex workers pass their address as `me`.
- **Do not rename a Claude worker during a task.** The bus stores the address `claude:<name>` in the task. After `/rename`, the session gets a new address, but the task still has the old one. The worker's `task_update` calls then fail, its inbox misses messages to the old name, and the sweep can orphan the task. Rename a session only when it owns no open task.
- **Codex liveness is unknown.** A Codex task is orphaned only `orphan_hard` (1 h) after its lease ends.
- **Approvals.** In default permission modes, each bus tool call can ask for approval. Unattended teams need an allow-list for the `agent-bus` tools.
- **Not built yet:** an install and uninstall script, the version checks of `bus doctor` (DESIGN.md section 1.1, rule 5), a sender allow list for local messages (rule 6; cross-device relays already support `allow_devices`), starting new sessions from the bus (`bus spawn`, section 8.2), experimental vendor relays (Pathway F), worktrees for parallel edits, and loop limits.

## Uninstall

1. Remove the MCP entries:

   ```sh
   claude mcp remove agent-bus -s user
   codex mcp remove agent-bus
   ```

   For agy, delete the `agent-bus` entry from `~/.gemini/config/mcp_config.json` (and from `~/.gemini/config/hooks.json` if you added the `agy-pre` hook). If you added Claude worker hooks, remove them from `~/.claude/settings.json`.

2. If you installed any OS services (timer, sync daemon, or hub), remove them:

   ```sh
   bus timer uninstall --apply
   bus daemon uninstall --apply
   bus hub uninstall --apply
   ```

3. Remove the commands: `uv tool uninstall agent-bus`.

4. > **Warning:** the next step deletes all tasks, messages and reports.

   Delete the bus folder: `~/.agent-bus` (or your `AGENT_BUS_DIR`).

## Development

```sh
git clone https://github.com/scsnake/agent-bus && cd agent-bus
uv sync
uv run pytest                          # all tests
uv run python tools/fault_check.py     # puts old bugs back; each must make its test fail
```

The race tests open two connections to one database and force a bad order at a fixed point. DESIGN.md sections 7.6–7.10 list the review and test findings and their fixes.

## Credits

- [agent-intercom](https://github.com/iambashar/agent-intercom): how to post into a Claude Code session and into agy.
- [mcp_agent_mail](https://github.com/Dicklesworthstone/mcp_agent_mail) and [Ahmed/agentbus](https://github.com/Ahmed/agentbus): ideas for agent mail, advisory file locks, and shared boards.
- [herdr](https://github.com/herdrdev/herdr) (`0.9.5` TUI): terminal multiplexer socket integration (`term_slot` anchors and recovery).
- [agent-hover](https://github.com/scsnake/agent-hover): session state of all three CLIs (optional).
- See [ECOSYSTEM_INTEGRATIONS.md](ECOSYSTEM_INTEGRATIONS.md) for the full list of ecosystem patterns studied and integrated.

## License

[MIT](LICENSE)

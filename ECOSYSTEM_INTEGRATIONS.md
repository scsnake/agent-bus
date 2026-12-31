# Ecosystem Survey and Feature Integrations

Date: 2026-12-31
Scope: `agent-bus`, `agent-hover`, and `herdr` across macOS, Linux (`cthgpu`, `cth-office-wsl`), and native Windows (`rad-d6`).

---

## 1. Architectural Outcome

We surveyed 18 open-source multi-agent repositories and kept a three-layer architecture with strict boundaries:

1. **Layer 1 — Terminal Runtime (`herdr` + iTerm2):** Owns persistent local and remote PTYs, splits, SSH reconnects, and native Windows ConPTY sessions.
2. **Layer 2 — macOS HUD (`agent-hover`):** Owns the floating pill, screen-edge bar, Hover Peek, 5h/7d quota gauges, subagent trees, and team grouping.
3. **Layer 3 — Cross-CLI and Cross-Device Bus (`agent-bus`):** Owns MCP tasks, leases, native wakes, file locks, handoffs, transfers, and cross-device relays.

Each layer works on its own. `agent-bus` does not require `herdr` or `agent-hover`. `agent-hover` keeps all `agent-bus` features optional.

---

## 2. Features Learned and Integrated

### 2.1 `herdrdev/herdr` (and `herdrdev/herdr-core`)
- **Repository:** <https://github.com/herdrdev/herdr> (Rust, Apache-2.0)
- **What we learned:**
  - A headless Rust PTY daemon runs on macOS, Linux, and native Windows ConPTY without requiring WSL `tmux`.
  - A JSON-lines Unix socket API (protocol 22) and `herdr --machine <host>` CLI expose pane state, focus, screen text, and push events.
  - `pane.report_metadata` lets external tools push custom key-value tokens onto panes with a TTL.
- **What we integrated:**
  - **Runtime rollout (Stages 0 & 2):** Deployed `herdr 0.9.5` with aligned `F12`-prefix config on macOS, `cthgpu`, `cth-office-wsl`, and `rad-d6`, plus `~/.local/bin/hd-ssh` for auto-reconnecting remote tabs.
  - **`agent-bus` Stage 1 (`d16490b`):** Updated `detect_term_slot()` in [delivery.py](agent_bus/delivery.py) and recovery matching in [ops.py](agent_bus/ops.py) to record `herdr:<server_id>:<pane_id>` before `ITERM_SESSION_ID` and verify pane liveness over the Herdr Unix socket.
  - **`agent-hover` Stage 3 (`bf24805`):** Added `herdr_cli.py`, `backends/herdr_backend.py` (`session.snapshot`, `pane.process_info`, `pane.read`, `agent.focus`, `events.subscribe`, `completion_seq` blue "New" dot, `agent_session` exact transcript/bus match), `HybridBackend` host-tab deduplication, `HerdrRemoteHost` (`"type": "herdr"`), and `pane.report_metadata` syncing (`@node`, role, team, open tasks).

### 2.2 `Dicklesworthstone/mcp_agent_mail_rust` (and `mcp_agent_mail`)
- **Repository:** <https://github.com/Dicklesworthstone/mcp_agent_mail_rust> (Rust)
- **What we learned:**
  - Parallel agents in one repository often edit overlapping files when full Git worktree isolation is too heavy.
  - Advisory TTL file-glob reservations catch edit collisions early while staying non-blocking when a session crashes.
- **What we integrated (`agent-bus` Stage 4, `1b52697`):**
  - Added the `file_locks` table in [store.py](agent_bus/store.py) (`repo_root`, `pattern`, `owner_node`, `task_id`, `exclusive`, `reason`, `expires_at`).
  - Added repo-root resolution and exact 2D product-NFA glob overlap detection (`*`, `**`, `?`, character classes, directory subtrees) in [file_locks.py](agent_bus/file_locks.py).
  - Added MCP tools `file_reserve` and `file_release` in [mcp_server.py](agent_bus/mcp_server.py) and CLI commands `bus lock ls|add|rm` in [cli.py](agent_bus/cli.py).
  - Surfaced lock-overlap warnings in `task_claim` and `bus status`, with automatic release on terminal task states and TTL expiry in [sweep.py](agent_bus/sweep.py).

### 2.3 `tasarren/ttt`
- **Repository:** <https://github.com/tasarren/ttt> (TypeScript, MIT)
- **What we learned:**
  - Bursty routine messages from multiple workers interrupt an active lead session repeatedly if every message fires an immediate wake.
  - Holding routine wakes in a short quiet window while letting `--urgent` and blocker states bypass the window cuts wake noise.
- **What we integrated (`agent-bus` Stage 4, `1b52697`):**
  - Added `wake_batch_s = 5.0` in [store.py](agent_bus/store.py) along with `urgent`, `wake_after`, and `notice` columns on `messages`.
  - Coalesced non-urgent wakes per recipient into one wake notice in [delivery.py](agent_bus/delivery.py), [sync.py](agent_bus/sync.py), and [sweep.py](agent_bus/sweep.py).
  - Added `urgent` to `bus_send` and `task_update` (`--urgent` / `--no-urgent` in [cli.py](agent_bus/cli.py)). Human `user:*` messages, `task_create`, `blocked`, and `failed` stay immediate by default; routine agent messages and `done` reports batch within the quiet window.

### 2.4 `asheshgoplani/agent-deck`
- **Repository:** <https://github.com/asheshgoplani/agent-deck> (Go, MIT)
- **What we learned:**
  - Users often move an investigation from one CLI vendor to another (`claude` ↔ `codex` ↔ `agy`) and need structured context packaging.
  - Unattended runs benefit from push chat alerts (Discord or Telegram) when a task enters `blocked` or `orphaned`.
  - A compact web status page lets users check active sessions from a phone.
- **What we integrated (`agent-bus` Stage 4 `1b52697` & Stage 5):**
  - Added `bus handoff` in [ops.py](agent_bus/ops.py) and [cli.py](agent_bus/cli.py) to package summary, context, prior task state/report excerpt, optional Git status/diff snapshot, and file attachments into a new task (with optional `--release-locks`).
  - Added stdlib-only Discord and Telegram webhook notifications in [alerts.py](agent_bus/alerts.py), wired into [daemon.py](agent_bus/daemon.py) and [board.py](agent_bus/hub/board.py) with SQLite deduplication (`task_alerts`) on `blocked` and `orphaned` transitions.
  - Added a read-only mobile web status view (`/ui` and `/api/status`) in [ui.py](agent_bus/hub/ui.py) and [server.py](agent_bus/hub/server.py).

### 2.5 `agent-of-empires/agent-of-empires` (`aoe`) and `mixpeek/amux`
- **Repositories:** <https://github.com/agent-of-empires/agent-of-empires> (Rust, MIT), <https://github.com/mixpeek/amux> (Rust)
- **What we learned:**
  - A token-gated, read-only mobile status page over Tailscale gives instant cross-device visibility without installing a custom phone app.
- **What we integrated (`agent-bus` Stage 5):**
  - Added token-gated `/ui` and `/api/status` endpoints in [ui.py](agent_bus/hub/ui.py) and [server.py](agent_bus/hub/server.py) alongside Streamable HTTP Remote MCP (`/mcp`) in [remote_mcp.py](agent_bus/hub/remote_mcp.py) (see [DESKTOP_AND_REMOTE_EVAL.md](DESKTOP_AND_REMOTE_EVAL.md)).

---

## 3. Other Surveyed Repositories (Evaluated, Not Adopted)

| Repository | Main focus | Why we did not adopt it directly |
|---|---|---|
| `manaflow-ai/cmux` | Ghostty-based macOS terminal with vertical tabs and socket API | macOS-only; replaces iTerm2; no cross-device task board or native Windows daemon. |
| `smtg-ai/claude-squad` | Local `tmux` + Git worktree session wrapper | Single-machine `tmux` model (no native Windows); worktree isolation belongs in Git or `herdr`. |
| `BloopAI/vibe-kanban` | Local Kanban board spawning agents per Git worktree | Heavy browser workflow centered on single-repo worktrees rather than live cross-device CLI sessions. |
| `generalaction/emdash` | Electron desktop app for parallel coding agents | Desktop GUI wrapper rather than a terminal-agnostic MCP bus. |
| `gastownhall/gastown` | Opinionated multi-agent role hierarchy and workspace manager | Imposes fixed agent hierarchies; `agent-bus` stays a thin peer/lead protocol. |
| `jayminwest/overstory` / `warren` | Pluggable agent orchestrator / sandboxed infrastructure runner | `overstory` is archived; container lifecycle is outside `agent-bus` and `agent-hover` scope. |
| `natanr123/rogerover` | Local cross-session messaging for Claude, Codex, and Antigravity | Local-only discovery; lacks `agent-bus` task leases, transfers, permissions, and cross-device relays. |
| `jtianling/cross-agent-teams-mcp` | Local MCP daemon for cross-agent collaboration | No native per-CLI wake adapters or cross-device offline sync. |
| `howardpen9/tmux-bridge-mcp` | Cross-pane agent messaging over `tmux` | Relies on `tmux` pane scraping/typing instead of structured SQLite tasks and native CLI wakes. |
| `barkain/madrox` | MCP server that spawns sub-agents for Claude and Codex | Parent-child spawning model rather than peer messaging across independent interactive sessions. |

---

## 4. Guardrails Confirmed by the Survey

1. **Keep native wakes over PTY typing.** Never replace Claude sockets, `codex queue`, or `agy agentapi` with PTY keystroke injection (`herdr agent prompt` or `tmux send-keys`).
2. **Keep `agent-bus` stdlib-only and terminal-agnostic.** Zero third-party Python dependencies (`pyproject.toml` `dependencies = []`) keep installs reliable across macOS, Linux, and Windows.
3. **Do not duplicate multiplexer or Git features.** Leave terminal rendering, splits, and worktrees to `herdr`, iTerm2, and `git worktree`.

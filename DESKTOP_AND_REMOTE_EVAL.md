# Desktop Apps and Remote Bots: Feasibility Evaluation

Status: evaluation (2026-12-22); `agy` CLI `daemon/cli_*.json` zero-capture auto-discovery is implemented in `agent_bus/adapters/agy.py`. Desktop app and cloud bot changes remain unbuilt until live checks confirm the unverified items.

## 1. Executive Summary

`agent-bus` connects local CLI sessions (`claude`, `codex`, `agy`) through a local SQLite board, a stdio MCP server, and one adapter module per CLI (`agent_bus/adapters/`).

Supporting **desktop apps** and **remote bots** splits into three distinct feasibility tiers:

| Target | Category | Feasibility | Recommended approach | Main blocker |
|---|---|---|---|---|
| **Codex Desktop** (`ChatGPT.app` / `codex app`) | Desktop app | **High** | Reuse `codex` adapter + bundled binary discovery | Verify `CODEX_THREAD_ID` and wake behavior on live desktop threads |
| **Antigravity Desktop / IDE** | Desktop app | **Medium** | New experimental adapter calling local daemon RPC via Python HTTP | Undocumented RPC (`SendUserCascadeMessage`, `hub_*.json`) can break on updates |
| **Claude Desktop — Code tab** | Desktop app | **Medium-High** *(unverified)* | Reuse `claude` socket adapter if Code tab writes `~/.claude/sessions/*.json` | Unverified whether Desktop's bundled engine exposes the inbox socket |
| **Claude Desktop — Chat / Cowork** | Desktop app | **Low** (push) / **High** (pull) | MCP client only (passive/human-triggered) | No local socket or CLI command to wake an idle chat window |
| **Vendor Remote Control** (`claude --remote-control`, `codex remote-control`, `agy remote-control`) | Remote UI for local CLI | **Already works** | Keep existing local adapters | Session still runs locally; no new adapter needed |
| **Cloud Bot → Local CLI** (e.g. Claude Duet → Claude CLI) | Cloud proactive bot | **High** *(needs Remote MCP)* | Add a Streamable HTTP Remote MCP endpoint to the `agent-bus` Hub | Requires public HTTPS endpoint + OAuth/Bearer auth + scoped permissions |
| **Local CLI → Cloud Bot** (e.g. Claude CLI → specific Claude Duet session) | Cloud proactive bot | **Low** (real-time wake) / **High** (async inbox) | Async mailbox (`wake=false`) polled by bot routines; watch MCP events | Cloud bots do not expose a public per-session inbound push API |

**Key takeaway:**

1. **Codex Desktop** is the easiest win. It already shares the CLI protocol and state files.
2. **Antigravity Desktop** works better through `agent-bus` Python MCP than through PowerShell scripts or `GEMINI.md` hooks, but it adds private-API maintenance cost.
3. **True cloud bots (like Claude Duet)** are asymmetric. They can easily *send* tasks to local CLIs once `agent-bus` exposes Remote MCP over HTTPS. Local CLIs cannot push a real-time wake *into* a specific cloud bot session unless the vendor adds an inbound session API or persistent MCP event push.

---

## 2. Baseline: What `agent-bus` Needs

Every participant in `agent-bus` needs four capabilities (defined in `agent_bus/adapters/__init__.py`):

1. **Return path (agent → bus):** Call `bus_send`, `bus_inbox`, `task_claim`, and `task_update`. Today, every CLI uses the local stdio MCP server (`agent-bus-mcp`).
2. **Wake path (bus → agent):** Inject a message into one specific live session from outside.
   - Claude CLI: Unix socket or Windows named pipe (`~/.claude/sessions/<pid>.json` + `.key`).
   - Codex CLI: `codex queue --thread <id> --message <text>`.
   - `agy` CLI: `agy agentapi send-message <conv> <text>` with captured `.env` credentials (`bus agy-capture`) or auto-discovered `daemon/cli_*.json` credentials.
3. **Identity (`me` / `bus join`):** Map an incoming MCP call or shell command to one session ID.
4. **Liveness and state (optional):** Report `idle`, `busy`, `live`, or `gone` for `bus ls`, lease handling, and `bus recover`.

Core task storage, pointer mode, hooks, and cross-device relays are adapter-agnostic. Adding a new surface only requires an adapter and a reachable MCP transport.

### 2.1 Implemented: `agy` CLI Zero-Capture Discovery (`daemon/cli_*.json`)

`agy` CLI writes one live connection file per process under `<agy-cli-dir>/daemon/cli_<httpPort>.json` (across `~/.gemini/antigravity-cli` and `~/.local/share/agy-profiles/*/.gemini/antigravity-cli`):

```json
{
  "pid": 4758,
  "httpsPort": 0,
  "httpPort": 55377,
  "lsVersion": "1.6.1",
  "csrfToken": "<uuid>",
  "subclientType": "cli"
}
```

**Verified findings (2026-12-22, `agy` 1.6.1):**
- `httpPort` matches `ANTIGRAVITY_LS_ADDRESS` (`127.0.0.1:<httpPort>`).
- `csrfToken` differs from the shell tool's `ANTIGRAVITY_CSRF_TOKEN`, but the local language server accepts it for both `GetConversation` (`agy_run_state`) and `agy agentapi send-message` (`rc=0`; a wrong token fails with `Unauthenticated: invalid CSRF token`).
- **Multi-daemon trap:** All live `agy` processes in one profile read the same `conversations/<conv>.db`, so `GetConversation(conv)` returns `RUN_STATE_IDLE` even on the wrong `agy` process. Auto-discovery must never pick an arbitrary live daemon.

**Resolution design in `agent_bus/adapters/agy.py`:**
1. **Captured `.env` first (`resolve_token`):** If `~/.agent-bus/agy/<conv>.env` exists and `token_alive(vals)` is true, use it immediately. This keeps `bus agy-capture` working as a fast path and as a fallback if a future `agy` release changes `cli_*.json`.
2. **Profile-scoped `daemon/cli_*.json` discovery (`discover_daemon`):** When `.env` is missing or its PID ended (for example after `agy -r` resume), find profile dirs in `_daemon_cli_dirs()` (overridable via `AGY_DAEMON_DIR`) that hold `conversations/<conv>.db` or `presence/<conv>.lock`, and read live `cli_*.json` entries (valid positive `pid`, `httpPort` in `1..65535`, non-empty `csrfToken`, `pid_alive(pid)`).
3. **Exact ownership on POSIX (macOS and Linux):** Inspect `oslayer.open_files(pid)` on only the live daemon PIDs and require a PID holding `presence/<conv>.lock` open. Closed conversations with stale `.lock` files on disk return `None` instead of matching an unrelated `agy` process.
4. **Conservative fallback on Windows (`open_files` returns `[]`):** Match only a unique `RUN_STATE_RUNNING` daemon. Never use an idle daemon, not even the only one: `send-message` returns 0 for a conversation it does not serve, so the wake would be lost but recorded as delivered. The `agy-pre` hook accepts only the lock proof, so Windows still gets the `bus agy-capture` reminder.
5. **Connected call sites:** `send_agy`, `liveness`, `state_native`, MCP `identity` (via `_daemon_identity_hits`), `hooks.agy_hook_target` (skips the missing-token warning when a live daemon is discovered), and `ops.discover_live_sessions` (sets `has_token=True` when `daemon_for_pid(pid)` matches, so `bus recover` auto-reconnects resumed sessions).
6. **Rule 8 preserved:** `agent-bus` never modifies or deletes `cli_*.json` files; dead PID files are skipped on read.

> Note: `agy --hub` (`v1.6.0+`, Web UI documented at `/docs/cli/hub/`) runs inside `~/.gemini/antigravity-cli/` and shares CLI conversations, `mcp_config.json`, `hooks.json`, and `daemon/cli_*.json` (separate from Desktop App's `~/.gemini/antigravity/daemon/hub_*.json`). Because one `--hub` process can serve multiple browser tabs, `identity()` falls back to `RUN_STATE_RUNNING` or `me="@name"`.

> Note: `daemon/hub_*.json` (Antigravity Desktop / IDE, Section 3.2) lives under `~/.gemini/antigravity/daemon/` and stays separate until its transport and RPC (`SendUserCascadeMessage`) are verified.

---

## 3. Part 1: Desktop Apps Evaluation

### 3.1 Codex Desktop (`ChatGPT.app` / `codex app`, macOS & Windows)

**Feasibility: High**

OpenAI merged the Codex desktop experience into the ChatGPT desktop app (also launched via `codex app`). Both the CLI and desktop workspace sit on top of `codex app-server` and share `~/.codex/` (`state_*.sqlite`, `queue_1.sqlite`, `config.toml`).

- **Wake path:** `codex queue --thread <id> --message <text>` is official and cross-platform. If a user installs only the desktop app (no standalone `codex` CLI on `PATH`), `agent_bus/oslayer/` only needs fallback lookup for the bundled `codex` binary inside `ChatGPT.app` (macOS) or the Windows desktop package.
- **Return path:** Reads MCP servers from `~/.codex/config.toml`. The desktop workspace can call `agent-bus-mcp` directly. No `notify-codex.ps1` or `GEMINI.md` workaround is needed.
- **Identity:** Same limit as Codex CLI. MCP runs under the shared `codex app-server`, so desktop workers must pass `me="@name"`. *(Unverified: whether shell commands inside a desktop thread export `CODEX_THREAD_ID` for `bus join`.)*
- **Liveness:** Unknown (`None`), same as Codex CLI. Messages queue in SQLite until the thread runs.
- **Effort:** Low. Add bundled binary discovery and run live tests on macOS and Windows.

### 3.2 Antigravity Desktop / IDE (`Antigravity IDE.app`, macOS & Windows)

**Feasibility: Medium**

Antigravity Desktop / IDE uses a separate local daemon from `agy` CLI. Its daemon connection metadata sits in `~/.gemini/antigravity/daemon/hub_*.json` (verified present on this Mac), and external community bridges inject messages via the internal `SendUserCascadeMessage` RPC or bundled `language_server` tool.

- **Wake path:** A new adapter (for example `agy_app`, or a fallback mode in `agent_bus/adapters/agy.py`) can read `hub_*.json` and send loopback HTTP requests from Python `urllib.request`.
  - **Advantage over ad-hoc scripts:** `agent-bus-mcp` runs outside the agent sandbox. Python calls loopback HTTP directly on both macOS and Windows. This removes PowerShell `Invoke-WebRequest`, removes repeated Windows sandbox prompts, and keeps message text out of process `argv` (`ARGV_TEXT = False`).
  - **Risk:** `hub_*.json` and `SendUserCascadeMessage` are undocumented internal interfaces. Any IDE update can rename fields, change auth headers, or drop endpoints.
- **Return path:** Antigravity IDE supports local stdio MCP servers (`~/.gemini/config/mcp_config.json` and App UI settings). Agents inside the IDE can call `agent-bus-mcp` natively.
- **Identity:** Harder than `agy` CLI. One desktop daemon serves many open tabs. Unless the IDE terminal exports `ANTIGRAVITY_CONVERSATION_ID`, `bus join` cannot auto-detect the active tab. MCP calls will also lack a unique parent PID per conversation, so workers must pass `me="@name"`.
- **Liveness:** Medium. The adapter can check the daemon PID and probe conversation state over loopback HTTP *(unverified whether the desktop daemon exposes `product.v1.ConversationService/GetConversation` like `agy` CLI)*.
- **Effort:** Medium-high. Requires a new adapter, schema tracking across IDE releases, and manual GUI testing on macOS and Windows.

### 3.3 Claude Desktop (Code Tab, Chat, and Cowork)

**Feasibility: Split — Medium-High for Code tab *(unverified)*, Low for Chat / Cowork**

Claude Desktop bundles three distinct surfaces under one Electron app:

1. **Code tab (GUI for Claude Code):**
   - **Wake path:** Claude Desktop's Code tab uses the Claude Code engine and writes local transcripts under `~/.claude/projects/` and runtime files under `~/.claude/sessions/`. If it creates `messagingSocketPath` and `.key` files like the CLI, the existing `claude` adapter (`agent_bus/adapters/claude.py`) can wake it with minimal changes. *(Unverified: requires a live check of `~/.claude/sessions/*.json` while a Desktop Code tab is open.)*
   - **Return path:** Uses MCP servers from `claude_desktop_config.json` / Claude Code config.
2. **Chat and Cowork tabs:**
   - **Return path:** Works via `claude_desktop_config.json` stdio MCP (Cowork's sandboxed VM may need an HTTP-to-stdio bridge if local stdio is isolated). A Chat or Cowork session can create tasks for local CLIs and read reports when the user prompts it.
   - **Wake path:** **Blocked.** Neither Chat nor Cowork exposes a local Unix socket, named pipe, or CLI push command. `agent-bus` cannot wake an idle Chat or Cowork window when a CLI worker finishes.
   - **Identity:** One shared MCP server process serves all desktop chats. Auto-detection by parent PID fails; every session must pass `me` manually.

### 3.4 Shared Desktop App Trade-offs

Even where delivery works, desktop apps add three operational costs that CLIs avoid:

1. **UI permission dialogs:** Desktop apps often pause for button clicks on tool calls unless MCP tools are pre-approved. That stalls unattended worker turns.
2. **Multi-tab identity:** One app process owns many open conversations. Automatic sender identity (`G10` in `DESIGN.md`) degrades to self-declared `me="@name"`.
3. **No headless CI:** GUI apps cannot run in automated pytest suites. Every change requires manual live verification on macOS and Windows.

---

## 4. Part 2: "Remote Bot" and Cloud Session Evaluation

### 4.1 Crucial Distinction: Two Kinds of "Remote"

Vendor "remote" features fall into two very different architectures. Conflating them leads to wrong conclusions.

| Type | Examples | Where the agent runs | What `agent-bus` needs |
|---|---|---|---|
| **A. Remote Control of a local session** | `claude --remote-control` (`/rc`), `codex remote-control`, `agy remote-control` (`antigravity.google.com` / Mobile) | **Your local machine** (phone/web is only a remote UI) | **Nothing new.** Existing local adapters already wake and read these sessions. |
| **B. True Cloud / Proactive Remote Bot** | **Claude Duet**, `claude --cloud`, **Claude Dispatch**, **Codex Cloud**, Slack `@codex`, `agy --remote-agent`, Antigravity cloud runs | **Vendor cloud VM** (no access to local `~/.agent-bus`) | **Remote MCP over HTTPS** for bot → bus, plus an **async or vendor push** path for bus → bot. |

> Note: `DESIGN.md` section 9.2 (Option F) already lists vendor Remote Control relays as an experimental cross-device fallback when Hub, Sync Folder, and Git relays are unavailable. That covers machine-to-machine CLI links, not cloud-hosted proactive bots.

### 4.2 Case Study: Local Claude CLI ↔ Claude Duet Session

Consider the concrete goal: **"a local Claude CLI session talks to one specific Claude Duet session."**

Claude Duet is Anthropic's proactive cloud agent (web, mobile, desktop) running on isolated cloud VMs. It wakes on schedules, monitors connected apps, sends morning briefs and approval cards, and connects to external tools through **Remote MCP** (Streamable HTTP + OAuth/Bearer auth).

```mermaid
flowchart LR
    CLI["Local Claude CLI (Mac/Windows)"] <-->|"Local stdio MCP + Socket"| LocalBus["Local agent-bus Daemon"]
    LocalBus <-->|"HTTPS Sync (existing Hub API)"| Hub["agent-bus Hub"]
    Duet["Claude Duet (Cloud VM)"] -->|"1. Remote MCP (Streamable HTTP) - HIGH feasibility"| Hub
    Hub -.->|"2. Real-time push to one Duet session - LOW feasibility (no public API)"| Duet
    Duet -.->|"3. Async poll via scheduled routine / MCP events - MEDIUM-HIGH"| Hub
```

Look at the two directions separately:

#### Direction 1: Claude Duet → Local Claude CLI (**Feasibility: High**)

1. Expose a **Remote MCP (Streamable HTTP)** endpoint on `agent-bus Hub` (on top of the existing HTTPS server in `agent_bus/hub/server.py`).
2. Register that HTTPS URL as a Remote MCP connector in Claude Duet (with OAuth or Bearer token).
3. Duet calls `task_create(to="macbook/@claude-cli", title=..., body=...)` or `bus_send(...)`.
4. The Hub stores the task and relays it to the MacBook's `agent-bus` daemon.
5. The MacBook daemon wakes the local Claude CLI immediately over its local socket.

**Bonus:** Because the bridge is `agent-bus`, Claude Duet can also delegate tasks to local `codex` and `agy` sessions, not only Claude CLI.

#### Direction 2: Local Claude CLI → One Specific Claude Duet Session (**Feasibility: Low for real-time push, High for async handoff**)

This is the main architectural bottleneck. Claude Duet runs inside Anthropic's managed cloud infrastructure and does **not** expose an inbound local socket or public REST/CLI endpoint to inject a message into one chosen Duet thread.

There are three ways to handle CLI → Duet messages:

| Pattern | How it works | Latency | Feasibility |
|---|---|---|---|
| **1. Passive mailbox (recommended first)** | Local CLI posts `task_update(done)` or `bus_send(to="@duet", wake=False)`. Duet reads `bus_inbox` / `task_list` on its next scheduled routine or when you open Duet. | Minutes to hours | **High** (works as soon as Remote MCP exists) |
| **2. Experimental MCP Events** | Anthropic added experimental MCP event notifications so Claude can react to remote MCP server events. Hub emits an event when mail arrives for `@duet`. | Seconds *(if supported)* | **Medium / Unverified** (unclear if Duet keeps persistent streams open or routes events to one specific session) |
| **3. Direct vendor bridge** | Use Anthropic's native Duet ↔ Claude Code integration (`claude --cloud` / Remote Control / `SendMessage`). | Seconds | **Low** for `agent-bus` integration (vendor-private, Claude-only, unverified whether CLI `ListAgents` can target a Duet session) |

**Conclusion for Claude CLI ↔ Duet:** Two-way *asynchronous* collaboration (Duet delegates to CLI immediately; CLI returns results to Duet's inbox for its next check or brief) is **very feasible** once `agent-bus` adds Remote MCP. Two-way *real-time conversational ping-pong* targeted at one specific idle Duet session is **not feasible today** without an official Duet inbound push or webhook API.

### 4.3 Vendor-by-Vendor Remote Bot Matrix

| Vendor | Remote / Bot Product | Where it runs | Bot → `agent-bus` (via Remote MCP) | `agent-bus` → Bot (Push / Wake) | Feasibility Verdict |
|---|---|---|---|---|---|
| **Claude** | **Claude Remote Control** (`/rc`) | Local machine | Local stdio MCP (already works) | Local Claude socket (already works) | **Already works** |
| **Claude** | **Claude Duet** | Anthropic cloud VM | **High** (supports Remote MCP) | **Low** (no per-session push API; async inbox or experimental MCP events only) | **Asymmetric: High (inbound) / Low (real-time wake)** |
| **Claude** | **Claude Code `--cloud`** | Anthropic cloud VM | **High** (supports Remote MCP) | **Medium** *(unverified)*: CLI `claude --cloud <session_id>` may resume a cloud session, or vendor `SendMessage` if tethered | **Medium** |
| **Claude** | **Claude Dispatch** (mobile → Desktop Cowork) | Local Desktop Cowork VM | **Medium** (local MCP via Desktop, may need bridge) | **Low** (no local wake socket into Cowork) | **Low** |
| **Codex** | **Codex Remote Control / `app-server`** | Local or self-hosted VM | Local or remote MCP | **High:** `codex queue --remote wss://... --thread <id>` pushes directly to a specific remote thread | **High** (though running `agent-bus` directly on that VM is cleaner) |
| **Codex** | **Codex Cloud** (web / mobile) | OpenAI cloud sandbox | **Medium-High** (if Remote MCP is enabled in cloud env) | **Low** (no `codex queue` into hosted Codex Cloud UI threads; OpenAI Agents API only drives API-owned runs) | **Asymmetric: Medium / Low (wake)** |
| **Codex** | **Slack `@codex` bot** | OpenAI cloud + Slack | **Medium** (Remote MCP if configured) | **Low-Medium** (would require a Slack bot token posting `@codex` in a thread — messy echo loops) | **Low** |
| **Antigravity** | **Antigravity Remote Control** (`agy remote-control`) | Local machine | Local stdio MCP (already works) | Local `agy agentapi` (already works) | **Already works** |
| **Antigravity** | **Antigravity Remote Agents** (`agy --remote-agent`) | Google remote project | **High** (Antigravity supports Streamable HTTP Remote MCP) | **Medium** *(unverified)*: check whether `agy agentapi send-message` works on a `--remote-agent` conversation ID | **Medium** |
| **Antigravity** | **Cloud / Scheduled Background Runs** *(replacing Jules, sunset 2026-12-31)* | Google cloud | **High** (via Remote MCP) | **Low / Unverified** (API still evolving post-Jules migration) | **Wait for stable API** |

### 4.4 Security Impact of Supporting Cloud Bots

Today, `agent-bus` enforces a strict private-network boundary: `agent_bus/hub/server.py` refuses to bind to public IPs unless `--allow-public` is passed, and uses self-signed TLS certs plus per-device bearer tokens over Tailscale/LAN.

Letting vendor cloud VMs (Claude Duet, Codex Cloud, Antigravity remote agents) call `agent-bus` changes the threat model:

1. **Public HTTPS ingress required:** Cloud VMs cannot join your private Tailscale mesh. You must expose the Remote MCP endpoint behind a CA-signed TLS reverse proxy (for example Cloudflare Tunnel + Access or Tailscale Funnel).
2. **OAuth 2.1 / strong scoped tokens:** Cloud MCP clients often require OAuth 2.1 or Bearer auth. A leaked cloud token must not grant full admin access to all local devices.
3. **Policy restriction (`policy: group` / allowlist):** Cloud bots process untrusted external data (emails, web pages, Slack messages). Before letting a cloud bot create tasks on local developer machines, `agent-bus` needs per-node allowlists (restricting which targets a cloud node can message or assign tasks to).
4. **No secret leakage:** Local session tokens (`.key`, `ANTIGRAVITY_CSRF_TOKEN`) must remain strictly on the local host (preserving `DESIGN.md` rule 9.1).

---

## 5. Recommended Roadmap and Live Checks

Do not build all surfaces at once. Prioritize by value-to-maintenance ratio:

### Phase 1: Quick Wins (Low effort, high reliability)
1. **Codex Desktop support:** Add fallback search for bundled `codex` / `codex.exe` in `agent_bus/oslayer/`. Test `codex queue` and `CODEX_THREAD_ID` in a live ChatGPT/Codex desktop thread on macOS and Windows.
2. **Verify Claude Desktop Code tab:** Open a session in Claude Desktop's Code tab and inspect `~/.claude/sessions/*.json`. If `messagingSocketPath` and `.key` exist, document it as supported with zero or minimal code changes.

### Phase 2: Cloud Bot Bridge (High strategic value, vendor-neutral)
3. **Add Remote MCP (Streamable HTTP) to `agent-bus Hub`:**
   - Exposes the existing MCP tools (`bus_send`, `bus_inbox`, `task_create`, `task_get`, `task_list`) over HTTPS with scoped bearer/OAuth tokens and node allowlists.
   - Immediately unlocks **Claude Duet → Local CLIs**, **Codex Cloud → Local CLIs**, and **Antigravity Cloud → Local CLIs** in one vendor-neutral layer.
   - Support **passive / non-waking cloud nodes** (`kind = "remote"` or `wake = false` default) so local CLIs can cleanly leave results and tasks in a cloud bot's inbox without triggering retry-bounce errors.

### Phase 3: Experimental / Wait-and-See
4. **Antigravity Desktop adapter (`agy_app`):** Only build if you actively orchestrate inside `Antigravity IDE.app` instead of `agy` CLI. Test whether `hub_*.json` + `SendUserCascadeMessage` is stable across two IDE updates first.
5. **Cloud bot real-time wake:** Revisit once Anthropic (MCP events / Duet API), OpenAI (Codex Cloud API), or Google (post-Jules Antigravity cloud API) publish stable inbound session push endpoints.

### Pre-Implementation Verification Checklist
- [x] **`agy` CLI (`daemon/cli_*.json`):** Verified schema (`pid`, `httpPort`, `httpsPort`, `lsVersion`, `csrfToken`, `subclientType`), verified `agy agentapi send-message` and `GetConversation` auth, and implemented zero-capture auto-discovery with `.env` fallback in `agent_bus/adapters/agy.py`.
- [ ] **Codex Desktop:** Confirm bundled `codex` binary path on macOS (`ChatGPT.app`) and Windows; test `codex queue` waking an open desktop thread; check if `CODEX_THREAD_ID` is exported in desktop shell calls.
- [ ] **Claude Desktop Code tab:** Confirm whether a live Code tab writes `~/.claude/sessions/<pid>.json` with `messagingSocketPath` and `.key`.
- [ ] **Antigravity Desktop:** Confirm whether IDE terminal exports `ANTIGRAVITY_CONVERSATION_ID`, and whether `hub_*.json` supports `GetConversation` alongside `SendUserCascadeMessage`.
- [ ] **Antigravity Remote Agents:** Test if `agy --remote-agent` exports `ANTIGRAVITY_LS_ADDRESS` and accepts `agy agentapi send-message`.
- [ ] **Claude Duet:** Test connecting a minimal Streamable HTTP MCP endpoint to Duet, and check whether Duet supports MCP event subscriptions or only tool-call polling.

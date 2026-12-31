# Cross-Device Guide

Cross-device messaging in `agent-bus` is **off by default**.

A fresh install runs locally only (`cross_device: false`, `device_id: "local"`). It starts no network daemon, opens no ports, and sends no data off your computer.

---

## Choose a pathway

When you enable cross-device mode (`bus remote init`), the wizard asks five questions and recommends one relay:

| Pathway | Tier | Use when | Latency | Offline catch-up | Report blobs (512 KB) | Third-party sees text |
|---|---|---|---|---|---|---|
| **A. Self-hosted HTTPS hub** | Primary | One always-on host is reachable over LAN, Tailscale, WireGuard, ZeroTier, or SSH tunnel | `< 1 s` | Yes | Yes | Only if hosted on a rented VM (optional `age` E2E) |
| **C. Encrypted sync folder** | Primary | Devices share Syncthing, iCloud, Dropbox, OneDrive, Google Drive, or SMB | `5 s` to minutes | Yes | Yes | Cloud sync: encrypted with `age`; Syncthing/SMB: no third party |
| **E. Private Git outbox** | Secondary | Devices have outbound Git SSH/HTTPS access only, or want Git audit history | `10–30 s` | Yes | Yes (with `age`) | Hosted Git: encrypted with `age` |
| **F. Vendor relay** (e.g. Claude Remote Control port) | Experimental | Locked-down machine with no VPN or sync folder, running Claude Code on one paid `claude.ai` account | Seconds (LLM turn) | Limited (~4 h idle timeout) | No (short text only) | Yes (vendor servers) |

### Decision questions

1. **Do you have an always-on host on a private network?**
   - Choose **Pathway A (HTTPS hub)**. It gives atomic task claims, fast delivery, and reliable offline queues.
2. **Do your devices share a synced folder?**
   - Choose **Pathway C (Sync folder)**. Turn on `age` encryption if a cloud provider stores the folder.
3. **Do all devices share a private Git repo?**
   - Choose **Pathway E (Git outbox)**.
4. **None of the above, and all devices run Claude Code on one paid account?**
   - Consider **Pathway F (Vendor relay)** for short control messages only. Run the port session with `--bare` and a strict relay-only tool allowlist.
5. **Identity and safety check** (for every pathway):
   - Set a unique `device_id` (lowercase letters, digits, and `-`).
   - Set `allow_devices` so unknown devices are rejected.
   - Review the dry-run preview before applying changes.
   - Run `bus remote disable` at any time to return to local-only mode.

---

## Quickstart: Tailscale + HTTPS Hub (Pathway A, Recommended)

Use this setup when you have one always-on machine (Linux server, Mac mini, or VPS) and one or more laptops on the same Tailscale tailnet.

**Before you start:** Check that your chosen port (for example `8795`) is free on the hub host and allowed between your devices in your Tailscale ACL.

### 1. Initialize and start the hub (on the always-on host)

1. Create the hub database and self-signed TLS certificate bound strictly to the host's Tailscale IP:

   ```sh
   TS_IP=$(tailscale ip -4)
   bus hub init --host "$TS_IP" --port 8795 --apply
   ```

2. Install and start the hub background service (systemd user service on Linux, launchd on macOS):

   ```sh
   bus hub install --apply
   ```

   On Linux servers, enable linger once so the hub keeps running after logout:

   ```sh
   loginctl enable-linger "$USER"
   ```

3. Register each device (save each printed token once; the hub stores only its SHA-256 hash):

   ```sh
   bus hub add-device server
   bus hub add-device laptop
   ```

4. Connect the hub host's own local bus to the hub and start its sync daemon:

   ```sh
   bus remote init --pathway hub --device server \
     --hub-url "https://$TS_IP:8795" \
     --cafile ~/.agent-bus/hub/hub.crt \
     --token-file /path/to/server.token \
     --allow-device laptop --allow-device hub --apply
   bus daemon install --apply
   bus doctor
   ```

### 2. Connect your laptop (or any peer device)

1. Copy only the public TLS certificate (`hub.crt`) from the hub host:

   ```sh
   scp <hub-host>:~/.agent-bus/hub/hub.crt ~/.agent-bus/hub.crt
   chmod 600 ~/.agent-bus/hub.crt
   ```

2. Configure cross-device mode and start the sync daemon:

   ```sh
   bus remote init --pathway hub --device laptop \
     --hub-url "https://<hub-tailscale-ip>:8795" \
     --cafile ~/.agent-bus/hub.crt \
     --token-file /path/to/laptop.token \
     --allow-device server --allow-device hub --apply
   bus daemon install --apply
   bus doctor
   ```

3. Reconnect open agent sessions (or open a new session; not necessary after an upgrade from 0.3.1 or later on macOS and Linux), then check peer presence and send a task:

   ```sh
   bus ls
   bus task create server/@worker "Run tests" --body "Run pytest and return a summary."
   ```

> **Optional `tailscale serve` variant:** If you prefer automatic Let's Encrypt HTTPS (`https://<hub-host>.<tailnet>.ts.net:8795`) without copying `hub.crt`, initialize the hub on loopback (`bus hub init --host 127.0.0.1 --port 8795 --apply`), install with `bus hub install --allow-http --apply`, and publish it to your tailnet only with `tailscale serve --bg --https=8795 http://127.0.0.1:8795`. On multi-user Linux hosts, direct TLS on the Tailscale IP with pinned `hub.crt` is safer.

### 2.1 Mobile status page (`/ui`) and Streamable HTTP Remote MCP (`/mcp`)

The HTTPS hub also serves two token-gated endpoints on the same private bind address and port:

- **Read-only mobile status page (`GET /ui` and `GET /api/status`):** Open `https://<hub-tailscale-ip>:8795/ui` from a phone or browser on your tailnet. Enter any username and a device bearer token (for example a dedicated `--tier readonly` token from `bus hub add-device phone --tier readonly`) when prompted. The view shows online devices, teams, agent states, and open or blocked tasks filtered by that token's permission tier.
- **Streamable HTTP Remote MCP (`POST /mcp` and `DELETE /mcp`):** Desktop apps and remote MCP clients can connect to `https://<hub-tailscale-ip>:8795/mcp` with `Authorization: Bearer <token>`. Issue a dedicated device ID and token for each Remote MCP client (for example `bus hub add-device desktop-mcp --tier peer`) so it does not share an envelope queue with a host sync daemon. Every tool call (`bus_whoami`, `bus_list`, `bus_send`, `bus_inbox`, `bus_ack`, `task_create`, `task_get`, `task_list`, `task_claim`, `task_update`, `task_cancel`) enforces the token's 5-tier device policy and `Origin` / `Host` checks. Optional `hub.json` `"mcp"` settings: `{"enabled": true, "allowed_origins": [], "allowed_hosts": [], "require_session": false}` (set `"allowed_hosts"` when fronting a loopback hub with `tailscale serve`).

### 3. Disable or roll back at any time

```sh
bus remote disable --apply
bus daemon uninstall --apply
# On the hub host only:
bus hub uninstall --apply
```

---

## Quickstart: Encrypted Sync Folder (Pathway C)

Use this setup when you have no always-on host, and your devices share a synced folder (Syncthing, Dropbox, Google Drive, OneDrive, or iCloud Drive). Never point `--folder` at `~/.agent-bus`.

1. Install [`age`](https://age-encryption.org) on each device (`brew install age` / `apt install age`).
2. On the first device, initialize with encryption on (generates `~/.agent-bus/relay.age.key` with mode `0600`):

   ```sh
   bus remote init --pathway folder --device laptop-a \
     --folder /path/to/shared/agent-bus-sync \
     --allow-device laptop-b --apply
   bus daemon install --apply
   ```

3. Copy `relay.age.key` securely (never inside the synced folder) to your second device, then run `bus remote init --pathway folder --device laptop-b --folder ... --age-key ~/.agent-bus/relay.age.key --allow-device laptop-a --apply` and `bus daemon install --apply`.
4. Run `bus doctor` to verify folder access, key permissions, and conflict status. Run `bus gc` to list conflict copies (`bus gc --apply` removes only this device's own conflict copies).

---

## Quickstart: Private Git Outbox (Pathway E)

Use this setup when devices have outbound Git SSH/HTTPS access only, with no VPN and no synced folder. Each device writes only to its own folder inside the repo, so concurrent pushes rebase without merge conflicts.

1. Create an empty private Git repository (SSH key or Git credential helper configured; never put passwords or tokens in the repo URL).
2. Install `git` and [`age`](https://age-encryption.org) on each device.
3. On the first device, initialize with encryption on (generates `~/.agent-bus/relay.age.key` outside `<bus_dir>/git-relay`):

   ```sh
   bus remote init --pathway git --device laptop-a \
     --repo git@github.com:you/private-agent-bus-outbox.git \
     --branch main --allow-device laptop-b --apply
   bus daemon install --apply
   ```

4. Copy `relay.age.key` securely to your second device (never commit it to the repo), run the same `bus remote init --pathway git ... --age-key ~/.agent-bus/relay.age.key --apply`, and install the daemon.
5. Run `bus doctor` to verify `git`, remote reachability, `age` key permissions, and daemon state.

With this pathway the daemon polls every 15 s and commits a presence record every 120 s (other pathways: 2 s and 30 s). To change this, run `bus daemon run --interval SEC --presence-every SEC`. Keep the presence value below half of the `presence_ttl` setting (300 s) on the other devices. Each presence record is a commit (about 720 a day for each device) and stays in the Git history, so make a new repo when the old one becomes large.

> **Windows logon daemon & upgrades:** On Windows, `bus daemon install --apply` creates an interactive user-logon Scheduled Task (`agent-bus-daemon`, not Session 0) launched with `pythonw.exe` so no console window flashes and `LOCALAPPDATA`/`PATH` match your desktop session. Before upgrading on Windows, run `bus daemon stop --apply` and close running agent sessions so `.exe` files are not locked.

---

## Working with a remote orchestrator (`--lead <device>/@<name>`)

When cross-device mode is on, a worker on one host can join an orchestrator on another host directly:

```sh
# On the worker's host (after `bus ls` shows server/@lead):
bus join my-worker --lead server/@lead

# Or move an existing worker onto a remote orchestrator:
bus move my-worker server/@lead
```

What happens automatically:

1. **Validation:** `agent-bus` checks that `server/@lead` is a live remote orchestrator in `remote_sessions`. (Own-device addresses like `laptop/@lead` normalize to a local lead.)
2. **Cross-host notices:** The worker sends a join notice to `server/@lead` with its exact cross-device address (`task_create(to="laptop/@my-worker", ...)`). Renaming, moving, or removing the worker notifies the remote lead too.
3. **Tree grouping:** Presence snapshots carry each worker's `lead`. On both hosts, `bus ls` and `bus show` group `laptop/@my-worker` under `server/@lead`.
4. **Synced lead changes:** When `server/@lead` renames, ends its group, becomes a worker, or leaves, it sends an authoritative `lead_update` notice. The worker host atomically updates or clears the worker's stored `lead` (and ignores stale or cross-device spoofed updates).

---

## Sending files between devices

`bus file send` and the `files` parameter of the MCP tools work with `<device>/@<name>` addresses (README, "Send files").

**Upgrade order:** upgrade the hub first, then each device. Restart the hub service and each sync daemon after its upgrade. A hub older than 0.3.0 deletes the chunks of a waiting file after about 1 hour, so a sender refuses to use it.

| Relay | File limit | Who can read the content |
|---|---|---|
| HTTPS hub | 100 MB (`file_max_bytes`). The hub keeps at most 4 GB for all devices | The hub host |
| Sync folder | 100 MB | Nobody else with `age` (default) |
| Private Git | 5 MB: Git keeps every file in its history | Nobody else with `age` (default) |

With `age`, the file name and content are encrypted. The relay can still see the number and size of the chunks and a SHA-256 of each chunk.

---

## Security and reliability rules

- **Local tokens never leave their device.** Claude `.key` files, `agy` CSRF tokens, and Codex sockets stay on their own host. Only bus envelopes cross the relay.
- **No public bind by default.** A self-hosted hub binds only to a configured private IP or loopback address. It refuses `0.0.0.0` unless you pass an explicit override flag.
- **Never sync `bus.db`.** Folder relays use append-only per-device JSONL files and local byte-offset cursors.
- **Remote messages are untrusted input.** Headers always name the origin device (`[bus from server/codex:train, task laptop/17]`) and never grant extra tool permissions.
- **Clock skew safe.** Envelopes carry relative `ttl_sec` values, not absolute wall-clock expiry timestamps.
- **Idempotent retries.** Mutating task requests carry an `op_id`. If an ack is lost, the authority returns the first result instead of failing.

---

## Rollout status

- **Phase 0 (Done):** Single service layer, `device_id`, `bus doctor`, and local node/reboot recovery.
- **Phase 1 (Built):** Cross-device address helpers (`parse_address`, `parse_task_ref`), `envelope.py` v1, `relay/base.py` interface, in-memory `FakeRelay`, authority/mirror schema (`global_id`, `authority`, `version`, `outbox`, `seen_envelopes`, `remote_sessions`, `relay_cursors`), `sync.py`, and sweep integration.
- **Phase 2 (Built & Live Verified):** `bus remote init|status|disable`, `bus daemon run|install|uninstall|status`, **Pathway A** self-hosted HTTPS hub (`bus hub init|add-device|revoke-device|serve|install|uninstall|status`) with hub task authority, `allow_devices`, `bus ls`/`bus_list` remote sessions, remote `--lead <device>/@<name>` team grouping and synced `lead_update` propagation (`v0.1.3`), and `bus doctor` hub/token/clock-skew checks. Live Tailscale test verified between macOS and Ubuntu Linux (pinned TLS, bind isolation, sleeping-creator task claim, 512 KB report blob SHA-256 match, and live presence sync).
- **Phase 3 (Built):** **Pathway C** encrypted sync folder relay (`agent_bus/relay/folder.py`, `agent_bus/crypto.py` `age` encryption, `bus remote init --pathway folder`, `bus gc` conflict copies, `bus status` peer metrics, and `bus doctor` folder/`age` checks). Live synced-folder test pending.
- **Phase 4 (Built):** Windows logon Task Scheduler daemon (`bus daemon install|uninstall|status|stop` via `schtasks` + `pythonw.exe` launcher, Windows `bus doctor` task-state and active-listener Public-profile checks) and **Pathway E** private Git outbox relay (`agent_bus/relay/git.py`, `bus remote init --pathway git`, `age` encryption on by default, concurrent rebase). **Pathway F** (experimental vendor relays) remains deferred.

See [DESIGN.md](DESIGN.md) section 9 for the full protocol specification.

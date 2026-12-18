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
- **Phase 2 (Built):** `bus remote init|status|disable`, `bus daemon run|install|uninstall|status`, **Pathway A** self-hosted HTTPS hub (`bus hub init|add-device|revoke-device|serve`) with hub task authority, `allow_devices`, `bus ls`/`bus_list` remote sessions, and `bus doctor` hub/token/clock-skew checks. Live multi-host test pending.
- **Phase 3 (Built):** **Pathway C** encrypted sync folder relay (`agent_bus/relay/folder.py`, `agent_bus/crypto.py` `age` encryption, `bus remote init --pathway folder`, `bus gc` conflict copies, `bus status` peer metrics, and `bus doctor` folder/`age` checks). Live synced-folder test pending.
- **Phase 4 (Next):** Windows logon daemon hardening, **Pathway E** Git relay, and **Pathway F** experimental vendor relays.

See [DESIGN.md](DESIGN.md) section 9 for the full protocol specification.

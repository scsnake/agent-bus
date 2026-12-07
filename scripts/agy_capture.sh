#!/bin/sh
# Run by the agy agent itself (its run_command): agy exports ANTIGRAVITY_LS_ADDRESS and
# ANTIGRAVITY_CSRF_TOKEN only there. Writes $AGENT_BUS_DIR/agy/<conversation>.env (mode 0600) with the
# PID of the agy process, so the bus sweep deletes the file when that agy ends (DESIGN.md Rule 2).
set -eu
: "${ANTIGRAVITY_CSRF_TOKEN:?not set: run this from the agy agent shell}"
: "${ANTIGRAVITY_LS_ADDRESS:?not set}"
: "${ANTIGRAVITY_CONVERSATION_ID:?not set}"
case "$ANTIGRAVITY_CONVERSATION_ID" in */*|.*) echo "bad conversation id" >&2; exit 1 ;; esac
p=$$; agy_pid=""
while [ "${p:-1}" -gt 1 ]; do
  case "$(ps -o comm= -p "$p" 2>/dev/null)" in *agy) agy_pid=$p; break ;; esac
  p=$(ps -o ppid= -p "$p" 2>/dev/null | tr -d ' ')
done
[ -n "$agy_pid" ] || { echo "no agy parent process found" >&2; exit 1; }
root=${AGENT_BUS_DIR:-$HOME/.agent-bus}
umask 077
mkdir -p "$root/agy"
chmod 700 "$root" "$root/agy"
f="$root/agy/$ANTIGRAVITY_CONVERSATION_ID.env"
tmp="$root/agy/.$ANTIGRAVITY_CONVERSATION_ID.env.tmp$$"
: > "$tmp"
chmod 600 "$tmp"  # before the token goes in: a default ACL on a parent folder replaces the umask
{
  printf 'ANTIGRAVITY_LS_ADDRESS=%s\n' "$ANTIGRAVITY_LS_ADDRESS"
  printf 'ANTIGRAVITY_CSRF_TOKEN=%s\n' "$ANTIGRAVITY_CSRF_TOKEN"
  printf 'PID=%s\n' "$agy_pid"
} > "$tmp"
mv "$tmp" "$f"
echo "agent-bus: registered agy conversation $ANTIGRAVITY_CONVERSATION_ID (pid $agy_pid)"

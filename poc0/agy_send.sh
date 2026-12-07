#!/bin/sh
# POC 0, test 1. Send one message into the captured agy conversation.
# Usage: agy_send.sh "text"      |  agy_send.sh --cleanup  (delete the captured token file)
set -eu
f="$HOME/.agent-bus/poc0/agy.env"
if [ "${1:-}" = "--cleanup" ]; then rm -f "$f"; echo "deleted $f"; exit 0; fi
[ -f "$f" ] || { echo "no $f: run agy_capture.sh in the agy session first" >&2; exit 1; }
ANTIGRAVITY_LS_ADDRESS=$(sed -n 's/^ANTIGRAVITY_LS_ADDRESS=//p' "$f")
ANTIGRAVITY_CSRF_TOKEN=$(sed -n 's/^ANTIGRAVITY_CSRF_TOKEN=//p' "$f")
CONV=$(sed -n 's/^CONV=//p' "$f")
export ANTIGRAVITY_LS_ADDRESS ANTIGRAVITY_CSRF_TOKEN
exec agy agentapi send-message --title="agent-bus POC 0" "$CONV" "$1"

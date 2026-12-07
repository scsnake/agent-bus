#!/bin/sh
# POC 0, test 1. Run by the agy agent itself (its run_command), because agy exports
# ANTIGRAVITY_LS_ADDRESS / ANTIGRAVITY_CSRF_TOKEN only there. Writes them to a 0600 file.
set -eu
d="$HOME/.agent-bus/poc0"
umask 077
mkdir -p "$d"
chmod 700 "$HOME/.agent-bus" "$d"
: "${ANTIGRAVITY_CSRF_TOKEN:?not set: run this from the agy agent shell}"
: "${ANTIGRAVITY_LS_ADDRESS:?not set}"
: "${ANTIGRAVITY_CONVERSATION_ID:?not set}"
{
  printf 'ANTIGRAVITY_LS_ADDRESS=%s\n' "$ANTIGRAVITY_LS_ADDRESS"
  printf 'ANTIGRAVITY_CSRF_TOKEN=%s\n' "$ANTIGRAVITY_CSRF_TOKEN"
  printf 'CONV=%s\n' "$ANTIGRAVITY_CONVERSATION_ID"
} > "$d/agy.env.tmp"
mv "$d/agy.env.tmp" "$d/agy.env"
echo "captured conversation $ANTIGRAVITY_CONVERSATION_ID"

"""One adapter per agent CLI (DESIGN.md 1.1 rule 3). A new CLI is one new module here, plus its address
kind and target rule in address.py.

Each adapter module has:

  KIND                        the address kind ("claude", "codex", "agy")
  ARGV_TEXT                   True when send() puts the text in a process argument: then pointer mode
                              (settings argv_text "pointer") sends a pointer in place of the text
  send(bus, target, text, sender) -> str
                              deliver one message into the session; raise BusError on failure
  liveness(bus, target) -> bool | None
                              True or False when the CLI gives a way to tell, None when it does not
  identity(bus) -> str | None the address of the session that this process runs under, or None

For nodes (@name, DESIGN.md 11) the bus keeps each session's stable native id (Claude sessionId, Codex
thread id, agy conversation id):

  send_native(bus, native_id, text, sender), liveness_native(bus, native_id)
                              as send and liveness, by the native id
  state_native(bus, native_id) -> str | None
                              a short state for `bus ls` (Claude: idle, busy, shell; agy: live, no token),
                              None when unknown or gone
  model_native(bus, native_id), cwd_native(bus, native_id) -> str | None
                              the session's model and folder for `bus ls`, read from the CLI's own files
  native_of(bus, target) -> str | None
                              the native id that a native address names (Claude: the name's sessionId)
  shell_identity(bus, pid, env, allow_subagent) -> dict
                              the session that runs this shell command: kind, native_id, cwd, raw (its
                              native addresses), display. pid: the CLI's process in the parent chain

Not built yet (DESIGN.md 1.1 rules 3 and 5): discover, state, a version check and fallback methods.
"""
from .. import oslayer
from ..store import BusError
from . import agy, claude, codex

ADAPTERS = {m.KIND: m for m in (claude, codex, agy)}


def shell_session(chain=None) -> tuple[str, int]:
    """(kind, pid) of the nearest agent CLI process above this one. The nearest wins, so a Codex started
    from a Claude shell is Codex (environment variables would be inherited from the outer session)."""
    chain = oslayer.parent_chain() if chain is None else chain
    for pid, comm in chain:
        name = comm.rsplit("/", 1)[-1].lower()
        if name in ("codex", "agy"):
            return name, pid
        if claude.entry_for_pid(pid) is not None:
            return "claude", pid
    raise BusError("no agent session found above this process: run the command from the agent's own shell tool "
                   "(Claude Code, Codex or agy)")


def get(kind: str):
    """The adapter module for an address kind (address.split_address has checked the kind)."""
    return ADAPTERS[kind]

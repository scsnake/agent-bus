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

Not built yet (DESIGN.md 1.1 rules 3 and 5): discover, state, a version check and fallback methods.
"""
from . import agy, claude, codex

ADAPTERS = {m.KIND: m for m in (claude, codex, agy)}


def get(kind: str):
    """The adapter module for an address kind (address.split_address has checked the kind)."""
    return ADAPTERS[kind]

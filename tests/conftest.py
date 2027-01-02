import pytest

from agent_bus.store import Bus, Settings

T0 = 1_800_000_000.0  # a fixed start time
HOUR, DAY = 3600, 86400


class Clock:
    def __init__(self, t=T0):
        self.t = t

    def __call__(self):
        return self.t

    def advance(self, seconds):
        self.t += seconds


class Outbox:
    """Fake delivery: records (recipient, body, sender). fail=True makes every delivery raise."""

    def __init__(self):
        self.sent = []
        self.fail = False

    def __call__(self, recipient, body, sender):
        if self.fail:
            raise RuntimeError("receiver not reachable")
        self.sent.append((recipient, body, sender))


@pytest.fixture
def clock():
    return Clock()


@pytest.fixture
def outbox():
    return Outbox()


@pytest.fixture
def bus(tmp_path, clock):
    b = Bus(root=tmp_path / "bus", settings=Settings(), now=clock)
    yield b
    b.close()


@pytest.fixture(autouse=True)
def no_real_claude_sessions(tmp_path_factory, monkeypatch):
    """The tests often run inside a real Claude, agy-profile, tmux, or Herdr session: never read real home registries
    or leak the host's live multiplexer ancestry into unit tests.
    A test that needs a registry, Herdr dir, custom ancestry, or AGY_PROFILE_REAL_HOME sets it itself."""
    import functools
    import os
    from agent_bus import delivery, ops

    monkeypatch.delenv("AGY_PROFILE_REAL_HOME", raising=False)
    monkeypatch.delenv("HERDR_SOCKET_PATH", raising=False)
    monkeypatch.delenv("HERDR_PANE_ID", raising=False)
    monkeypatch.delenv("HERDR_PANE", raising=False)
    monkeypatch.delenv("TMUX", raising=False)
    monkeypatch.delenv("TMUX_PANE", raising=False)
    monkeypatch.delenv("ITERM_SESSION_ID", raising=False)
    monkeypatch.delenv("WEZTERM_PANE", raising=False)
    monkeypatch.delenv("WEZTERM_UNIX_SOCKET", raising=False)
    monkeypatch.delenv("WT_SESSION", raising=False)
    monkeypatch.delenv("AGENT_BUS_ALERTS", raising=False)
    monkeypatch.delenv("AGENT_BUS_AUTO_JOIN", raising=False)
    monkeypatch.delenv("AGENT_BUS_AUTO_JOIN_TOKEN", raising=False)
    monkeypatch.delenv("DISCORD_WEBHOOK_URL", raising=False)
    monkeypatch.delenv("TELEGRAM_BOT_TOKEN", raising=False)
    monkeypatch.delenv("TELEGRAM_CHAT_ID", raising=False)
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path_factory.mktemp("no-claude")))
    monkeypatch.setenv("AGY_DAEMON_DIR", str(tmp_path_factory.mktemp("no-agy")))
    monkeypatch.setenv("AGENT_BUS_HERDR_DIR", str(tmp_path_factory.mktemp("no-herdr")))
    orig_ancestry = delivery._caller_ancestry

    @functools.wraps(orig_ancestry)
    def _isolated_ancestry(chain=None, limit=40):
        if chain is not None:
            return orig_ancestry(chain=chain, limit=limit)
        return ([(os.getpid(), "pytest"), (1, "init")], True)

    monkeypatch.setattr(delivery, "_caller_ancestry", _isolated_ancestry)
    orig_tmux_roots = ops._tmux_root_slots

    @functools.wraps(orig_tmux_roots)
    def _isolated_tmux_roots(run_tmux=None, failed_out=None):
        if run_tmux is not None:
            return orig_tmux_roots(run_tmux=run_tmux, failed_out=failed_out)
        return {}

    monkeypatch.setattr(ops, "_tmux_root_slots", _isolated_tmux_roots)

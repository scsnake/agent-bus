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

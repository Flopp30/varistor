"""Test doubles of sync code: a backend on virtual time."""

from varistor.testing import FakeClock

__all__ = ['FakeBackend']


class FakeBackend:
    """Sync backend on virtual time: `sleep()` advances the clock and returns at once."""

    def __init__(self, clock: FakeClock) -> None:
        self._clock = clock

    def now(self) -> float:
        return self._clock.now()

    def sleep(self, seconds: float) -> None:
        self._clock.advance(max(seconds, 0.0))

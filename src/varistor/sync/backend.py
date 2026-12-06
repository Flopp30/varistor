"""Default backend of sync code: monotonic time and `time.sleep`."""

import time

__all__ = ['SystemBackend']


class SystemBackend:
    def now(self) -> float:
        return time.monotonic()

    def sleep(self, seconds: float) -> None:
        time.sleep(seconds)

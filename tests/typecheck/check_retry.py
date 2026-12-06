import typing as t
from collections.abc import Coroutine

from varistor import sync
from varistor.events import RetryAttempted
from varistor.strategies import backoff, stop


def on_retry(_event: RetryAttempted) -> None:
    pass


sync.Retry()
sync.Retry(attempts=5, on=(ValueError, KeyError), backoff=backoff.constant(1), on_retry=on_retry)
sync.Retry(stop=stop.attempts(3) | stop.elapsed(10))
sync.Retry(attempts=3, stop=stop.attempts(3))  # type: ignore[call-overload]
sync.Retry(on_giveup=on_retry)  # type: ignore[arg-type]


@sync.Retry()
def greet(name: str) -> str:
    return name


@sync.Retry()
async def greet_async(name: str) -> str:
    return name


async def use() -> None:
    t.assert_type(greet_async('ann'), Coroutine[t.Any, t.Any, str])  # type: ignore[unused-coroutine]
    t.assert_type(await greet_async('ann'), str)


t.assert_type(greet('ann'), str)
greet(1)  # type: ignore[arg-type]

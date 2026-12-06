import typing as t

from varistor import aio, sync
from varistor.outcome import Outcome
from varistor.strategies import on_result


def from_cache(_ctx: sync.Context, _outcome: Outcome[t.Any]) -> str:
    return 'cached'


async def from_cache_async(_ctx: aio.Context, _outcome: Outcome[t.Any]) -> str:
    return 'cached'


sync.Fallback(value=None)
sync.Fallback(value=[], on=(ConnectionError, TimeoutError))
sync.Fallback(factory=from_cache, on=on_result(lambda r: r is None))
aio.Fallback(factory=from_cache_async)
sync.Fallback(factory=from_cache_async)  # type: ignore[arg-type]
sync.Fallback(value=1, factory=from_cache)  # type: ignore[call-overload]
sync.Fallback()  # type: ignore[call-overload]

sync.Pipeline(fallback=sync.Fallback(value=None))
aio.Pipeline(fallback=aio.Fallback(factory=from_cache_async))


@sync.Fallback(value='stub')
def greet(name: str) -> str:
    return name


t.assert_type(greet('ann'), str)

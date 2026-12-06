import typing as t

from varistor import aio, sync

sync.Pipeline(bulkhead=sync.Bulkhead(10, max_queue=50, max_wait=1.0))
aio.Pipeline(bulkhead=aio.Bulkhead(10))
sync.Pipeline(bulkhead=aio.Bulkhead(10))  # type: ignore[arg-type]
aio.Pipeline(bulkhead=sync.Bulkhead(10))  # type: ignore[arg-type]
sync.Bulkhead()  # type: ignore[call-arg]


@sync.Bulkhead(2)
def greet(name: str) -> str:
    return name


@aio.Bulkhead(2)
async def greet_async(name: str) -> str:
    return name


t.assert_type(greet('ann'), str)


async def use() -> None:
    t.assert_type(await greet_async('ann'), str)

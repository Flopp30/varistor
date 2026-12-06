import typing as t

import varistor.aio.testing
from varistor import aio, sync
from varistor.sync.testing import FakeBackend
from varistor.testing import FakeClock

pipeline = sync.Pipeline(
    retry=sync.Retry(),
    middleware=[sync.Middleware()],
    backend=FakeBackend(FakeClock()),
)
async_pipeline = aio.Pipeline(retry=aio.Retry(), middleware=[aio.Middleware()])

sync.Pipeline(middleware=[aio.Middleware()])  # type: ignore[list-item]
aio.Pipeline(middleware=[sync.Middleware()])  # type: ignore[list-item]
sync.Pipeline(backend=varistor.aio.testing.FakeBackend(FakeClock()))  # type: ignore[arg-type]


@pipeline
def greet(name: str) -> str:
    return name


@async_pipeline
async def greet_async(name: str) -> str:
    return name


t.assert_type(greet('ann'), str)
t.assert_type(pipeline.call(greet, 'ann'), str)


async def use() -> None:
    t.assert_type(await greet_async('ann'), str)
    t.assert_type(await async_pipeline.call(greet_async, 'ann'), str)
    t.assert_type(await async_pipeline.named('greetings').call(greet_async, 'ann'), str)


@pipeline.named('greetings.greet')
def greet_named(name: str) -> str:
    return name


t.assert_type(pipeline.named('greetings'), sync.Pipeline)
t.assert_type(greet_named('ann'), str)

pipeline.named('greetings').invalidate(greet, 'ann')
pipeline.invalidate(greet, 1)  # type: ignore[arg-type]

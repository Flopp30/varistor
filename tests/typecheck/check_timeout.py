import typing as t

from varistor import aio, sync

aio.Pipeline(total_attempts_timeout=10, attempt_timeout=aio.Timeout(2, strategy='abandon'))
aio.Pipeline(attempt_timeout=0.5)
aio.Timeout(2, strategy='wait')  # type: ignore[arg-type]
sync.Pipeline(attempt_timeout=2)  # type: ignore[call-arg]
sync.Pipeline(total_attempts_timeout=2)  # type: ignore[call-arg]


@aio.Timeout(1)
async def greet(name: str) -> str:
    return name


async def use() -> None:
    t.assert_type(await greet('ann'), str)

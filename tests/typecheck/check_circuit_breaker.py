import typing as t

from tests.test_circuit_breaker import AsyncStorage
from varistor import aio, sync
from varistor.strategies import trip

breaker = sync.CircuitBreaker('api', trip=trip.consecutive(5), recovery_time=30)
t.assert_type(breaker.isolate(), None)
sync.Pipeline(circuit_breaker=breaker)
aio.Pipeline(circuit_breaker=breaker)  # type: ignore[arg-type]

async_breaker = aio.CircuitBreaker('api', storage=AsyncStorage())
aio.Pipeline(circuit_breaker=async_breaker)
sync.Pipeline(circuit_breaker=async_breaker)  # type: ignore[arg-type]
sync.CircuitBreaker('api', storage=AsyncStorage())  # type: ignore[arg-type]
sync.CircuitBreaker()  # type: ignore[call-arg]


async def use() -> None:
    await async_breaker.isolate()
    await async_breaker.reset()
    await breaker.reset()  # type: ignore[func-returns-value, misc]


@breaker
def greet(name: str) -> str:
    return name


t.assert_type(greet('ann'), str)

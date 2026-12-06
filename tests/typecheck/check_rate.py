import typing as t

import varistor.aio.rate_limiter
from varistor import aio, sync
from varistor._internal.rate_limiter import MemoryRateLimiterStorage
from varistor.strategies import Rate, rate

t.assert_type(rate.token_bucket(100, per=1, burst=20), Rate)
t.assert_type(rate.sliding_window(1000, per=60), Rate)
rate.token_bucket(100, 1)  # type: ignore[call-arg]

storage: sync.RateLimiterStorage = MemoryRateLimiterStorage()
async_storage: aio.RateLimiterStorage = varistor.aio.rate_limiter.MemoryRateLimiterStorage()
wrong: aio.RateLimiterStorage = MemoryRateLimiterStorage()  # type: ignore[assignment]
rate.token_bucket(1, per=1) | rate.sliding_window(1, per=1)  # type: ignore[operator]


limiter = sync.RateLimiter(
    rate.token_bucket(10, per=1),
    max_wait=0.5,
    key=lambda ctx: ctx.operation,
)
sync.Pipeline(rate_limiter=limiter)
aio.Pipeline(rate_limiter=limiter)  # type: ignore[arg-type]
aio.Pipeline(rate_limiter=aio.RateLimiter(rate.token_bucket(10, per=1)))
sync.RateLimiter()  # type: ignore[call-arg]
sync.RateLimiter(rate.token_bucket(10, per=1), key=lambda ctx: 1)  # type: ignore[arg-type,return-value]


@limiter
def greet(name: str) -> str:
    return name


t.assert_type(greet('ann'), str)

"""Script, keys and arguments of a rate limit."""

from varistor.integrations.redis import _lua as lua
from varistor.integrations.redis._lua import ScriptCall
from varistor.strategies.rate import Rate, SlidingWindow, TokenBucket

__all__ = ['rate_acquire_script']


def rate_acquire_script(prefix: str, key: str, rate: Rate, max_wait: float) -> ScriptCall:
    """Script that takes a permit of `rate`; `TypeError` for other rates."""
    # `{...}` is a hash tag: the keys of one limit share a slot, whatever the key
    state = f'{{{prefix}:rl:{key}}}'
    if isinstance(rate, TokenBucket):
        return ScriptCall(
            lua.TOKEN_BUCKET,
            [state],
            [rate.n / rate.per, rate.burst, max_wait],
        )
    if isinstance(rate, SlidingWindow):
        return ScriptCall(
            lua.SLIDING_WINDOW,
            [state, f'{state}:id'],
            [rate.n, rate.per, max_wait],
        )
    raise TypeError(f'RedisStorage runs rate.token_bucket and rate.sliding_window, got {rate!r}')

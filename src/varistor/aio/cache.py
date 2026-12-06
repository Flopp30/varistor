"""Cache of async calls."""

import inspect
import typing as t
from collections.abc import Awaitable, Callable

from varistor._internal import cache
from varistor._internal.cache import BaseCache, BaseCacheExecutor
from varistor._internal.cache_key import KeyLike, KeySerializer
from varistor._internal.context import Call, default_operation
from varistor._internal.sentinel import MISSING, NOT_SET, Missing, NotSet
from varistor.aio.backend import AsyncioBackend
from varistor.aio.context import Context
from varistor.aio.decorate import decorate
from varistor.aio.interfaces import CacheStorage
from varistor.events import CacheHit, CacheMiss, CacheStorageFailed, Events, Listener

__all__ = ['Cache', 'MemoryStorage']

F = t.TypeVar('F', bound=Callable[..., t.Any])
P = t.ParamSpec('P')


class MemoryStorage:
    """In-memory values behind the async protocol; never blocks the event loop.

    The same storage as `varistor.sync.MemoryStorage`: LRU, `maxsize`, expiry on read
    and on write.
    """

    def __init__(self, maxsize: int | NotSet | None = NOT_SET) -> None:
        self._memory = cache.MemoryStorage(maxsize)

    async def cache_get(self, key: str, now: float) -> t.Any | Missing:
        return self._memory.cache_get(key, now)

    async def cache_set(self, key: str, value: t.Any, now: float, ttl: float | None) -> None:
        self._memory.cache_set(key, value, now, ttl)

    async def cache_delete(self, key: str) -> None:
        self._memory.cache_delete(key)

    async def cache_clear(self) -> None:
        self._memory.cache_clear()

    def __repr__(self) -> str:
        return f'MemoryStorage(maxsize={self._memory.maxsize})'


class Cache(BaseCache[Context, CacheStorage]):
    """Return a stored result instead of calling the function again for `ttl` seconds.

    Exceptions are never stored. A failing storage never fails the call: a read is a miss,
    a write is skipped, both emit `CacheStorageFailed`.
    """

    def __init__(
        self,
        ttl: float | None = 60,
        *,
        key: KeyLike[Context] = None,
        key_serializer: KeySerializer | None = None,
        storage: CacheStorage | None = None,
        operation: str | None = None,
        cache_if: Callable[[t.Any], bool] | None = None,
        name: str = 'cache',
        events: Events | None = None,
        on_hit: Listener[CacheHit] | None = None,
        on_miss: Listener[CacheMiss] | None = None,
        on_storage_error: Listener[CacheStorageFailed] | None = None,
    ) -> None:
        super().__init__(
            ttl,
            key=key,
            key_serializer=key_serializer,
            storage=storage if storage is not None else MemoryStorage(),
            operation=operation,
            cache_if=cache_if,
            name=name,
            events=events,
            on_hit=on_hit,
            on_miss=on_miss,
            on_storage_error=on_storage_error,
        )

    async def invalidate(
        self,
        fn: Callable[P, Awaitable[t.Any]],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> None:
        """Remove the stored result of `fn(*args, **kwargs)`; the key is built as for the call.

        `fn` is the function as decorated or as given to `Pipeline.call`.
        Unlike a call, a failing storage raises.
        """
        await self.invalidate_operation(None, fn, *args, **kwargs)

    async def invalidate_operation(
        self,
        operation: str | None,
        fn: Callable[P, Awaitable[t.Any]],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> None:
        """`invalidate` of `fn` called as `operation`; None means `module.qualname`."""
        call = Call(fn, args, kwargs)
        name = operation or default_operation(fn)
        ctx = Context(operation=name, call=call, backend=AsyncioBackend())
        await self.storage.cache_delete(self.key(ctx))

    async def clear(self) -> None:
        """Remove every stored result of the storage, of all caches that share it.

        Unlike a call, a failing storage raises.
        """
        await self.storage.cache_clear()

    def __call__(self, fn: F) -> F:
        """Decorate an `async def` function with this policy alone."""
        executor = CacheExecutor(self)
        self.check(fn)
        return t.cast(F, decorate(fn, executor, backend=AsyncioBackend()))


class CacheExecutor(BaseCacheExecutor[Cache]):
    def __init__(self, policy: Cache) -> None:
        if not isinstance(policy, Cache):
            raise TypeError(f'varistor.aio needs varistor.aio.Cache, got {type(policy)}')
        if not inspect.iscoroutinefunction(policy.storage.cache_get):
            raise TypeError(f'varistor.aio needs an async cache storage, got {policy.storage!r}')
        super().__init__(policy)

    async def __call__(
        self,
        ctx: Context,
        call_next: Callable[[Context], Awaitable[t.Any]],
    ) -> t.Any:
        storage = self._policy.storage
        key = self._policy.key(ctx)
        try:
            value = await storage.cache_get(key, ctx.backend.now())
        except Exception as exc:
            self._failed(ctx, key, 'get', exc)
            value = MISSING
        if value is not MISSING:
            self._hit(ctx, key)
            return value
        self._miss(ctx, key)
        result = await call_next(ctx)
        if self._stores(result):
            try:
                await storage.cache_set(key, result, ctx.backend.now(), self._policy.ttl)
            except Exception as exc:
                self._failed(ctx, key, 'set', exc)
        return result

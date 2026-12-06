"""Cache of sync calls."""

import inspect
import typing as t
from collections.abc import Callable

from varistor._internal.cache import BaseCache, BaseCacheExecutor, MemoryStorage
from varistor._internal.cache_key import KeyLike, KeySerializer
from varistor._internal.context import Call, default_operation
from varistor._internal.sentinel import MISSING
from varistor.events import CacheHit, CacheMiss, CacheStorageFailed, Events, Listener
from varistor.sync.backend import SystemBackend
from varistor.sync.context import Context
from varistor.sync.decorate import decorate
from varistor.sync.interfaces import CacheStorage

__all__ = ['Cache']

F = t.TypeVar('F', bound=Callable[..., t.Any])
P = t.ParamSpec('P')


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

    def invalidate(self, fn: Callable[P, t.Any], /, *args: P.args, **kwargs: P.kwargs) -> None:
        """Remove the stored result of `fn(*args, **kwargs)`; the key is built as for the call.

        `fn` is the function as decorated or as given to `Pipeline.call`.
        Unlike a call, a failing storage raises.
        """
        self.invalidate_operation(None, fn, *args, **kwargs)

    def invalidate_operation(
        self,
        operation: str | None,
        fn: Callable[P, t.Any],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> None:
        """`invalidate` of `fn` called as `operation`; None means `module.qualname`."""
        call = Call(fn, args, kwargs)
        name = operation or default_operation(fn)
        ctx = Context(operation=name, call=call, backend=SystemBackend())
        self.storage.cache_delete(self.key(ctx))

    def clear(self) -> None:
        """Remove every stored result of the storage, of all caches that share it.

        Unlike a call, a failing storage raises.
        """
        self.storage.cache_clear()

    def __call__(self, fn: F) -> F:
        """Decorate a sync function with this policy alone."""
        executor = CacheExecutor(self)
        self.check(fn)
        return t.cast(F, decorate(fn, executor, backend=SystemBackend()))


class CacheExecutor(BaseCacheExecutor[Cache]):
    def __init__(self, policy: Cache) -> None:
        if not isinstance(policy, Cache):
            raise TypeError(f'varistor.sync needs varistor.sync.Cache, got {type(policy)}')
        if inspect.iscoroutinefunction(policy.storage.cache_get):
            raise TypeError(f'varistor.sync needs a sync cache storage, got {policy.storage!r}')
        super().__init__(policy)

    def __call__(self, ctx: Context, call_next: Callable[[Context], t.Any]) -> t.Any:
        storage = self._policy.storage
        key = self._policy.key(ctx)
        try:
            value = storage.cache_get(key, ctx.backend.now())
        except Exception as exc:
            self._failed(ctx, key, 'get', exc)
            value = MISSING
        if value is not MISSING:
            self._hit(ctx, key)
            return value
        self._miss(ctx, key)
        result = call_next(ctx)
        if self._stores(result):
            try:
                storage.cache_set(key, result, ctx.backend.now(), self._policy.ttl)
            except Exception as exc:
                self._failed(ctx, key, 'set', exc)
        return result

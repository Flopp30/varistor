"""Cache logic shared by both modes: configuration, events and the in-memory storage."""

import collections
import inspect
import itertools
import threading
import typing as t
from collections.abc import Callable

from varistor._internal.cache_key import CacheKey, KeyLike, KeySerializer
from varistor._internal.context import BaseContext
from varistor._internal.notify import notify
from varistor._internal.sentinel import MISSING, NOT_SET, Missing, NotSet
from varistor.events import CacheHit, CacheMiss, CacheStorageFailed, Events, Listener
from varistor.outcome import Outcome

__all__ = ['BaseCache', 'BaseCacheExecutor', 'MemoryStorage']

C = t.TypeVar('C', bound=BaseContext)
S = t.TypeVar('S')  # storage protocol of the mode

EXPIRED_CHECKED_ON_SET = 8  # least recently used entries checked for expiry on each write


class MemoryStorage:
    """Values of one process in LRU order; thread-safe, without background tasks.

    Expired values are dropped when read, and on each write among the least recently
    used ones. Several caches may share one storage and its `maxsize`.
    """

    def __init__(self, maxsize: int | NotSet | None = NOT_SET) -> None:
        if maxsize is NOT_SET:
            maxsize = 1024
        if maxsize is not None and maxsize < 1:
            raise ValueError(f'maxsize must be at least 1 or None, got {maxsize}')
        self.maxsize = maxsize
        # key -> (value, expiry time or None)
        self._entries: collections.OrderedDict[str, tuple[t.Any, float | None]] = (
            collections.OrderedDict()
        )
        self._lock = threading.Lock()

    def cache_get(self, key: str, now: float) -> t.Any | Missing:
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                return MISSING
            value, expires_at = entry
            if expires_at is not None and expires_at <= now:
                del self._entries[key]
                return MISSING
            self._entries.move_to_end(key)
            return value

    def cache_set(self, key: str, value: t.Any, now: float, ttl: float | None) -> None:
        with self._lock:
            self._entries[key] = (value, None if ttl is None else now + ttl)
            self._entries.move_to_end(key)
            oldest = itertools.islice(self._entries.items(), EXPIRED_CHECKED_ON_SET)
            expired = [old for old, (_, until) in oldest if until is not None and until <= now]
            for old in expired:
                del self._entries[old]
            if self.maxsize is not None:
                while len(self._entries) > self.maxsize:
                    self._entries.popitem(last=False)

    def cache_delete(self, key: str) -> None:
        with self._lock:
            self._entries.pop(key, None)

    def cache_clear(self) -> None:
        with self._lock:
            self._entries.clear()

    def __repr__(self) -> str:
        return f'MemoryStorage(maxsize={self.maxsize})'


class BaseCache(t.Generic[C, S]):
    """Configuration of Cache, shared by both modes."""

    def __init__(
        self,
        ttl: float | None,
        *,
        key: KeyLike[C],
        key_serializer: KeySerializer | None,
        storage: S,
        operation: str | None,
        cache_if: Callable[[t.Any], bool] | None,
        name: str,
        events: Events | None,
        on_hit: Listener[CacheHit] | None,
        on_miss: Listener[CacheMiss] | None,
        on_storage_error: Listener[CacheStorageFailed] | None,
    ) -> None:
        if ttl is not None and ttl <= 0:
            raise ValueError(f'ttl must be positive or None, got {ttl}')
        self.ttl = ttl
        self.key = CacheKey(key, key_serializer, operation)
        self.storage = storage
        self.cache_if = cache_if
        self.name = name
        self.events = events
        self.on_hit = on_hit
        self.on_miss = on_miss
        self.on_storage_error = on_storage_error

    def check(self, fn: Callable[..., t.Any]) -> None:
        """Check the key template against `fn` when it is decorated."""
        self.key.check(inspect.signature(fn))

    def __repr__(self) -> str:
        return f'Cache({self.ttl}, key={self.key!r}, storage={self.storage!r})'


P = t.TypeVar('P', bound=BaseCache[t.Any, t.Any])


class BaseCacheExecutor(t.Generic[P]):
    def __init__(self, policy: P) -> None:
        self._policy = policy

    def _stores(self, result: t.Any) -> bool:
        return self._policy.cache_if is None or self._policy.cache_if(result)

    def _hit(self, ctx: BaseContext, key: str) -> None:
        notify(
            ctx,
            CacheHit,
            policy=self._policy.name,
            events=self._policy.events,
            callback=self._policy.on_hit,
            key=key,
        )

    def _miss(self, ctx: BaseContext, key: str) -> None:
        notify(
            ctx,
            CacheMiss,
            policy=self._policy.name,
            events=self._policy.events,
            callback=self._policy.on_miss,
            key=key,
        )

    def _failed(
        self,
        ctx: BaseContext,
        key: str,
        action: t.Literal['get', 'set'],
        exc: Exception,
    ) -> None:
        notify(
            ctx,
            CacheStorageFailed,
            policy=self._policy.name,
            events=self._policy.events,
            callback=self._policy.on_storage_error,
            key=key,
            action=action,
            outcome=Outcome[t.Any](exception=exc),
        )

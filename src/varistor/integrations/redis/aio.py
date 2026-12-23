"""Redis storage of async policies; needs the `varistor[redis]` extra."""

import asyncio
import math
import types
import typing as t

try:
    import redis.asyncio
    import redis.asyncio.sentinel
except ImportError as error:
    message = "varistor.integrations.redis.aio needs redis-py: pip install 'varistor[redis]'"
    raise ImportError(message) from error

from varistor._internal.circuit import CircuitSettings, Permit, Result, Transition
from varistor._internal.interfaces import Serializer
from varistor._internal.sentinel import MISSING, Missing
from varistor.errors import VaristorStorageUnavailableError
from varistor.integrations.redis import _lua as lua
from varistor.integrations.redis._cache import (
    CacheOptions,
    cache_get_script,
    cache_set_script,
    generation_key,
    value_key,
)
from varistor.integrations.redis._circuit_breaker import (
    CircuitOptions,
    LocalCircuits,
    circuit_acquire_script,
    circuit_isolate_script,
    circuit_probed_script,
    circuit_reset_script,
    circuit_tripped_script,
    to_transition,
)
from varistor.integrations.redis._lua import ScriptCall
from varistor.integrations.redis._rate_limiter import rate_acquire_script
from varistor.integrations.redis._serializers import PickleSerializer
from varistor.strategies.rate import Rate

__all__ = [
    'DEFAULT_TIMEOUT',
    'CacheOptions',
    'CircuitOptions',
    'PickleSerializer',
    'RedisStorage',
    'Serializer',
]

DEFAULT_TIMEOUT = 0.2  # seconds; a hung storage must not hang the call


class RedisStorage:
    """State of policies in Redis, shared by processes; one storage serves every policy.

    `timeout` limits each storage operation, in seconds, whoever made the client. A client
    given to the constructor stays the caller's: `close()` leaves it open. A storage made by
    `from_url` or `from_sentinel` owns its client and closes it. `cache` and `circuit` hold
    the options of the policies. Redis Cluster is not supported.
    """

    def __init__(
        self,
        client: redis.asyncio.Redis,
        *,
        prefix: str = 'varistor',
        cache: CacheOptions | None = None,
        circuit: CircuitOptions | None = None,
        timeout: float | None = DEFAULT_TIMEOUT,
    ) -> None:
        self.client = client
        self.prefix = prefix
        self.cache = cache if cache is not None else CacheOptions()
        self.circuit = circuit if circuit is not None else CircuitOptions()
        self.timeout = timeout
        self._owns_client = False
        self._scripts = {script: client.register_script(script) for script in lua.SCRIPTS}
        self._local = LocalCircuits(self.circuit.sync_interval)
        self._circuit_down_until = -math.inf  # see `_circuit_script`

    @classmethod
    def from_url(
        cls,
        url: str,
        *,
        prefix: str = 'varistor',
        cache: CacheOptions | None = None,
        circuit: CircuitOptions | None = None,
        timeout: float | None = DEFAULT_TIMEOUT,
        **options: t.Any,
    ) -> t.Self:
        """Connect to `url`; `options` go to `redis.asyncio.Redis.from_url`."""
        client = redis.asyncio.Redis.from_url(url, **options)
        storage = cls(
            client,
            prefix=prefix,
            cache=cache,
            circuit=circuit,
            timeout=timeout,
        )
        storage._owns_client = True
        return storage

    @classmethod
    def from_sentinel(
        cls,
        sentinel: redis.asyncio.sentinel.Sentinel,
        master_name: str,
        *,
        prefix: str = 'varistor',
        cache: CacheOptions | None = None,
        circuit: CircuitOptions | None = None,
        timeout: float | None = DEFAULT_TIMEOUT,
        **options: t.Any,
    ) -> t.Self:
        """Connect to the master named `master_name` in Sentinel, following failovers.

        `options` go to `Sentinel.master_for`.
        """
        client: redis.asyncio.Redis = sentinel.master_for(master_name, **options)
        storage = cls(
            client,
            prefix=prefix,
            cache=cache,
            circuit=circuit,
            timeout=timeout,
        )
        storage._owns_client = True
        return storage

    async def circuit_acquire(self, name: str, settings: CircuitSettings, now: float) -> Permit:
        """Let a call through or reject it; the state runs on Redis time.

        A closed or open circuit is read again after `circuit.sync_interval` seconds of `now`.
        """
        permit = self._local.cached(name, now)
        if permit is not None:
            return permit
        call = circuit_acquire_script(self.prefix, name, settings)
        reply = await self._circuit_script(call, now)
        return self._local.acquired(name, now, reply)

    async def circuit_record(
        self,
        name: str,
        settings: CircuitSettings,
        now: float,
        permit: Permit,
        result: Result,
        duration: float,
    ) -> Transition | None:
        """Count the outcome of a call.

        Outcomes of probes go to Redis. Other outcomes are counted by this process; when its
        window trips, the circuit opens for every process.
        """
        if permit.probe:
            call = circuit_probed_script(self.prefix, name, settings, permit, result, duration)
        elif self._local.tripped(name, settings, now, permit, result, duration):
            call = circuit_tripped_script(self.prefix, name, settings, permit)
        else:
            return None
        try:
            reply = await self._circuit_script(call, now)
        except Exception:
            self._local.moved(name, None)  # a kept permit would pass for an answer of Redis
            raise
        transition = to_transition(reply)
        self._local.moved(name, transition)
        return transition

    async def circuit_isolate(self, name: str) -> Transition | None:
        call = circuit_isolate_script(self.prefix, name)
        async with asyncio.timeout(self.timeout):
            reply = await self._scripts[call.script](call.keys, call.args)
        transition = to_transition(reply)
        self._local.moved(name, transition)
        return transition

    async def circuit_reset(self, name: str, settings: CircuitSettings) -> Transition | None:
        call = circuit_reset_script(self.prefix, name, settings)
        async with asyncio.timeout(self.timeout):
            reply = await self._scripts[call.script](call.keys, call.args)
        transition = to_transition(reply)
        self._local.moved(name, transition)
        return transition

    async def _circuit_script(self, call: ScriptCall, now: float) -> t.Any:
        """Run a circuit script; after a failure, fail at once for `circuit.retry_interval`."""
        if now < self._circuit_down_until:
            raise VaristorStorageUnavailableError(self._circuit_down_until - now)
        try:
            async with asyncio.timeout(self.timeout):
                return await self._scripts[call.script](call.keys, call.args)
        except Exception:
            self._circuit_down_until = now + self.circuit.retry_interval
            raise

    async def rate_acquire(self, key: str, rate: Rate, now: float, max_wait: float) -> float:
        """Take a permit of the limit `key`; `now` is ignored, Redis keeps its own time.

        Runs `rate.token_bucket` and `rate.sliding_window`.
        """
        call = rate_acquire_script(self.prefix, key, rate, max_wait)
        async with asyncio.timeout(self.timeout):
            return float(await self._scripts[call.script](call.keys, call.args))

    async def cache_get(self, key: str, now: float) -> t.Any | Missing:
        """Cache value of `key`; `now` is ignored, Redis keeps its own time."""
        call = cache_get_script(self.prefix, key)
        async with asyncio.timeout(self.timeout):
            data = await self._scripts[call.script](call.keys, call.args)
        return MISSING if data is None else self.cache.serializer.loads(data)

    async def cache_set(self, key: str, value: t.Any, now: float, ttl: float | None) -> None:
        """Store a cache value; `now` is ignored, Redis keeps its own time."""
        call = cache_set_script(self.prefix, key, self.cache.serializer.dumps(value), ttl)
        async with asyncio.timeout(self.timeout):
            await self._scripts[call.script](call.keys, call.args)

    async def cache_delete(self, key: str) -> None:
        async with asyncio.timeout(self.timeout):
            await self.client.delete(value_key(self.prefix, key))

    async def cache_clear(self) -> None:
        """Make every cache value unreachable; they expire with their own time to live."""
        async with asyncio.timeout(self.timeout):
            await self.client.incr(generation_key(self.prefix))

    async def close(self) -> None:
        """Close the client if the storage made it."""
        if self._owns_client:
            await self.client.aclose()

    async def __aenter__(self) -> t.Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: types.TracebackType | None,
    ) -> None:
        await self.close()

    def __repr__(self) -> str:
        return (
            f'RedisStorage(prefix={self.prefix!r}, cache={self.cache}, '
            f'circuit={self.circuit}, timeout={self.timeout})'
        )

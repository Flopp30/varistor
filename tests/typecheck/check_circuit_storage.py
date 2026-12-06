import varistor.aio.circuit_breaker
from varistor import aio, sync
from varistor._internal.circuit import MemoryCircuitBreakerStorage

storage: sync.CircuitBreakerStorage = MemoryCircuitBreakerStorage()
async_storage: aio.CircuitBreakerStorage = (
    varistor.aio.circuit_breaker.MemoryCircuitBreakerStorage()
)
wrong: aio.CircuitBreakerStorage = MemoryCircuitBreakerStorage()  # type: ignore[assignment]

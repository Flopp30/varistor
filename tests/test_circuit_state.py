import asyncio
import dataclasses

import varistor.aio.circuit_breaker
from varistor._internal.circuit import (
    Circuit,
    CircuitSettings,
    MemoryCircuitBreakerStorage,
    Permit,
    Transition,
)
from varistor.strategies import trip

SETTINGS = CircuitSettings(trip=trip.consecutive(2), recovery_time=10, half_open_calls=2)


def fail(circuit: Circuit, now: float = 0) -> Transition | None:
    permit = circuit.acquire(SETTINGS, now)
    assert permit.allowed
    return circuit.record(SETTINGS, now, permit, 'failure', 0)


def open_circuit() -> Circuit:
    circuit = Circuit()
    fail(circuit)
    fail(circuit)
    return circuit


def test_trips_open() -> None:
    circuit = Circuit()
    assert fail(circuit) is None
    assert fail(circuit) == Transition(state='open', reason='tripped')
    assert circuit.state == 'open'


def test_success_and_ignored_outcomes() -> None:
    circuit = Circuit()
    fail(circuit)
    permit = circuit.acquire(SETTINGS, 0)
    assert circuit.record(SETTINGS, 0, permit, 'ignored', 0) is None
    assert circuit.record(SETTINGS, 0, permit, 'success', 0) is None
    assert fail(circuit) is None  # the success broke the series
    assert circuit.state == 'closed'


def test_open_rejects_with_retry_after() -> None:
    circuit = open_circuit()
    assert circuit.acquire(SETTINGS, 4) == Permit(allowed=False, retry_after=6, state='open')


def test_half_open_after_recovery_time() -> None:
    circuit = open_circuit()
    permit = circuit.acquire(SETTINGS, 10)
    assert permit.allowed
    assert permit.probe
    assert permit.transition == Transition(state='half_open', reason='recovery_time_passed')
    assert circuit.state == 'half_open'


def test_half_open_limits_probes() -> None:
    circuit = open_circuit()
    first = circuit.acquire(SETTINGS, 10)
    second = circuit.acquire(SETTINGS, 10)
    assert first.allowed
    assert second.allowed
    assert circuit.acquire(SETTINGS, 10) == Permit(allowed=False, state='half_open')
    circuit.record(SETTINGS, 10, first, 'ignored', 0)  # frees a probe slot
    assert circuit.acquire(SETTINGS, 10).allowed


def test_probes_succeed() -> None:
    circuit = open_circuit()
    first = circuit.acquire(SETTINGS, 10)
    second = circuit.acquire(SETTINGS, 10)
    assert circuit.record(SETTINGS, 10, first, 'success', 0) is None
    closed = circuit.record(SETTINGS, 10, second, 'success', 0)
    assert closed == Transition(state='closed', reason='probes_succeeded')
    assert fail(circuit, 10) is None  # the window starts empty


def test_probe_fails() -> None:
    circuit = open_circuit()
    permit = circuit.acquire(SETTINGS, 10)
    opened = circuit.record(SETTINGS, 10, permit, 'failure', 0)
    assert opened == Transition(state='open', reason='probe_failed')
    assert circuit.acquire(SETTINGS, 15) == Permit(allowed=False, retry_after=5, state='open')


def test_outcome_of_an_older_generation_is_dropped() -> None:
    circuit = Circuit()
    slow = circuit.acquire(SETTINGS, 0)
    fail(circuit)
    fail(circuit)  # opens
    assert circuit.record(SETTINGS, 0, slow, 'failure', 0) is None
    assert circuit.generation == 1


def test_isolate_and_reset() -> None:
    circuit = Circuit()
    assert circuit.isolate() == Transition(state='open', reason='isolated')
    assert circuit.isolate() is None
    rejected = Permit(allowed=False, retry_after=10, state='open')
    assert circuit.acquire(SETTINGS, 1000) == rejected
    assert circuit.reset() == Transition(state='closed', reason='reset')
    assert circuit.reset() is None
    assert circuit.acquire(SETTINGS, 1000).allowed


def test_reset_of_a_closed_circuit_empties_the_window() -> None:
    circuit = Circuit()
    fail(circuit)
    circuit.reset()
    assert fail(circuit) is None


def test_memory_storage_keeps_a_circuit_per_name() -> None:
    storage = MemoryCircuitBreakerStorage()
    for _ in range(2):
        permit = storage.circuit_acquire('a', SETTINGS, 0)
        storage.circuit_record('a', SETTINGS, 0, permit, 'failure', 0)
    assert not storage.circuit_acquire('a', SETTINGS, 0).allowed
    assert storage.circuit_acquire('b', SETTINGS, 0).allowed
    assert storage.circuit_reset('a', SETTINGS) == Transition(state='closed', reason='reset')
    assert storage.circuit_isolate('b') == Transition(state='open', reason='isolated')


def test_async_memory_storage() -> None:
    storage = varistor.aio.circuit_breaker.MemoryCircuitBreakerStorage()

    async def scenario() -> None:
        permit = await storage.circuit_acquire('a', SETTINGS, 0)
        assert await storage.circuit_record('a', SETTINGS, 0, permit, 'failure', 0) is None
        assert await storage.circuit_isolate('a') is not None
        assert await storage.circuit_reset('a', SETTINGS) is not None

    asyncio.run(scenario())


def test_probe_runs_longer_than_recovery_time() -> None:
    circuit = open_circuit()
    first = circuit.acquire(SETTINGS, 10)
    circuit.acquire(SETTINGS, 10)
    assert not circuit.acquire(SETTINGS, 69).allowed
    opened = circuit.record(SETTINGS, 69, first, 'failure', 59)
    assert opened == Transition(state='open', reason='probe_failed')


def test_lost_probe_gives_way_to_another() -> None:
    settings = dataclasses.replace(SETTINGS, probe_timeout=30)
    circuit = open_circuit()
    done = circuit.acquire(settings, 10)
    lost = circuit.acquire(settings, 15)
    assert circuit.record(settings, 20, done, 'success', 10) is None
    assert not circuit.acquire(settings, 44).allowed
    probe = circuit.acquire(settings, 45)
    assert (probe.allowed, probe.probe, probe.state) == (True, True, 'half_open')
    # the lost probe holds no place any more: it has none to free
    assert circuit.record(settings, 46, lost, 'ignored', 31) is None
    assert not circuit.acquire(settings, 46).allowed
    closed = circuit.record(settings, 46, probe, 'success', 1)  # `done` is not forgotten
    assert closed == Transition(state='closed', reason='probes_succeeded')


def test_late_outcome_of_a_lost_probe_counts() -> None:
    settings = dataclasses.replace(SETTINGS, probe_timeout=30, half_open_calls=1)
    circuit = open_circuit()
    lost = circuit.acquire(settings, 10)
    assert circuit.acquire(settings, 40).allowed
    opened = circuit.record(settings, 41, lost, 'failure', 31)
    assert opened == Transition(state='open', reason='probe_failed')

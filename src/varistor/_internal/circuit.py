"""Circuit automaton CLOSED → OPEN → HALF_OPEN → CLOSED, what storages return, memory storage."""

import dataclasses
import threading
import typing as t

from varistor.events import TransitionReason
from varistor.strategies.trip import Trip, TripState

__all__ = [
    'Circuit',
    'CircuitSettings',
    'MemoryCircuitBreakerStorage',
    'Permit',
    'Result',
    'State',
    'Transition',
]

State: t.TypeAlias = t.Literal['closed', 'open', 'half_open']
Result: t.TypeAlias = t.Literal['success', 'failure', 'ignored']


@dataclasses.dataclass(frozen=True, slots=True)
class CircuitSettings:
    """Configuration of one breaker; storages get it with every operation."""

    trip: Trip
    recovery_time: float
    half_open_calls: int
    probe_timeout: float = 60


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class Transition:
    """The circuit moved to `state`; `remote` if another process moved a shared circuit."""

    state: State
    reason: TransitionReason
    origin: t.Literal['local', 'remote'] = 'local'


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class Permit:
    """Answer to `circuit_acquire`: whether the call may run.

    Attributes:
        allowed: The call may run; otherwise it is rejected.
        retry_after: Seconds until the circuit may let calls through; 0 if unknown.
        generation: State generation the call ran in; `circuit_record` drops outcomes of
            an older one.
        probe: The call is one of the `half_open_calls` probes.
        transition: The state change `circuit_acquire` made, if any.
        state: State of the circuit after `circuit_acquire`; None if the storage does not
            tell it, then the breaker cannot report the state after an outage.
    """

    allowed: bool
    retry_after: float = 0
    generation: int = 0
    probe: bool = False
    transition: Transition | None = None
    state: State | None = None


class Circuit:
    """State of one breaker. Not thread-safe: the storage serializes access to it."""

    def __init__(self) -> None:
        self.state: State = 'closed'
        self.generation = 0
        self._trip: TripState | None = None
        self._opened_at = 0.0
        self._isolated = False
        self._probes = 0  # places taken by probes in this half-open generation
        self._probed_at = 0.0  # when the last probe started
        self._successes = 0

    def acquire(self, settings: CircuitSettings, now: float) -> Permit:
        transition = None
        if self.state == 'open':
            if self._isolated:
                return Permit(
                    allowed=False,
                    retry_after=settings.recovery_time,
                    state=self.state,
                )
            reopen_at = self._opened_at + settings.recovery_time
            if now < reopen_at:
                return Permit(allowed=False, retry_after=reopen_at - now, state=self.state)
            transition = self._move('half_open', 'recovery_time_passed')
        if self.state == 'half_open':
            if (
                self._probes >= settings.half_open_calls
                and now >= self._probed_at + settings.probe_timeout
            ):
                self._probes = self._successes  # the unfinished probes are lost
            if self._probes >= settings.half_open_calls:
                return Permit(allowed=False, transition=transition, state=self.state)
            self._probes += 1
            self._probed_at = now
            return Permit(
                allowed=True,
                generation=self.generation,
                probe=True,
                transition=transition,
                state=self.state,
            )
        return Permit(allowed=True, generation=self.generation, state=self.state)

    def record(
        self,
        settings: CircuitSettings,
        now: float,
        permit: Permit,
        result: Result,
        duration: float,
    ) -> Transition | None:
        if permit.generation != self.generation:
            return None  # the state changed while the call ran
        if permit.probe:
            if result == 'ignored':
                if duration < settings.probe_timeout:  # a lost probe may hold no place
                    self._probes -= 1
                return None
            if result == 'failure':
                return self._open(now, 'probe_failed')
            self._successes += 1
            if self._successes < settings.half_open_calls:
                return None
            return self._move('closed', 'probes_succeeded')
        if result == 'ignored':
            return None
        trip = self._trip
        if trip is None:
            trip = self._trip = settings.trip.new_state()
        trip.record(now, result == 'failure', duration)
        if not trip.tripped(now):
            return None
        return self._open(now, 'tripped')

    def isolate(self) -> Transition | None:
        if self._isolated:
            return None
        transition = self._move('open', 'isolated')
        self._isolated = True
        return transition

    def reset(self) -> Transition | None:
        if self.state == 'closed':
            self._trip = None
            return None
        return self._move('closed', 'reset')

    def _open(self, now: float, reason: TransitionReason) -> Transition:
        self._opened_at = now
        return self._move('open', reason)

    def _move(self, state: State, reason: TransitionReason) -> Transition:
        self.state = state
        self.generation += 1
        self._trip = None  # a closed circuit starts with an empty window
        self._isolated = False
        self._probes = 0
        self._successes = 0
        return Transition(state=state, reason=reason)


class MemoryCircuitBreakerStorage:
    """Circuits by name, created on first use; one lock for all of them."""

    def __init__(self) -> None:
        self._circuits: dict[str, Circuit] = {}
        self._lock = threading.Lock()

    def circuit_acquire(self, name: str, settings: CircuitSettings, now: float) -> Permit:
        with self._lock:
            return self._circuit(name).acquire(settings, now)

    def circuit_record(
        self,
        name: str,
        settings: CircuitSettings,
        now: float,
        permit: Permit,
        result: Result,
        duration: float,
    ) -> Transition | None:
        with self._lock:
            return self._circuit(name).record(settings, now, permit, result, duration)

    def circuit_isolate(self, name: str) -> Transition | None:
        with self._lock:
            return self._circuit(name).isolate()

    def circuit_reset(self, name: str, settings: CircuitSettings) -> Transition | None:
        with self._lock:
            return self._circuit(name).reset()

    def _circuit(self, name: str) -> Circuit:
        circuit = self._circuits.get(name)
        if circuit is None:
            circuit = self._circuits[name] = Circuit()
        return circuit

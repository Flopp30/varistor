"""Circuit breaker on Redis: local trip windows, key expiry, replies of the scripts."""

import dataclasses
import math
import threading
import typing as t

from varistor._internal.circuit import CircuitSettings, Permit, Result, State, Transition
from varistor.integrations.redis import _lua as lua
from varistor.integrations.redis._lua import ScriptCall
from varistor.strategies.trip import TripState

__all__ = [
    'CircuitOptions',
    'LocalCircuits',
    'circuit_acquire_script',
    'circuit_isolate_script',
    'circuit_probed_script',
    'circuit_reset_script',
    'circuit_tripped_script',
    'to_transition',
]


@dataclasses.dataclass(frozen=True, slots=True)
class CircuitOptions:
    """Options of circuit breakers on Redis.

    Attributes:
        sync_interval: Seconds a closed or open circuit is used without reading Redis again;
            every call reads it if None. Probes always go to Redis.
        retry_interval: Seconds after a failure of Redis during which calls fail at once
            with `VaristorStorageUnavailableError`, without waiting for Redis.
    """

    sync_interval: float | None = 1.0
    retry_interval: float = 1.0

    def __post_init__(self) -> None:
        if self.sync_interval is not None and self.sync_interval <= 0:
            raise ValueError(f'sync_interval must be positive or None, got {self.sync_interval}')
        if self.retry_interval <= 0:
            raise ValueError(f'retry_interval must be positive, got {self.retry_interval}')


@dataclasses.dataclass(slots=True)
class LocalCircuit:
    """What this process knows of one shared circuit.

    Attributes:
        state: State last seen in Redis or set by this process.
        generation: Generation `window` counts outcomes of.
        window: Trip strategy state of this process.
        permit: Permit of `CIRCUIT_ACQUIRE` used without Redis until `permit_until`.
        permit_until: Backend time the kept permit expires at.
        open_until: Backend time an open circuit may let calls through at.
    """

    state: State = 'closed'
    generation: int = 0
    window: TripState | None = None
    permit: Permit | None = None
    permit_until: float = 0
    open_until: float = 0


class LocalCircuits:
    """Circuits known to this process, by breaker name.

    A permit is kept for `sync_interval` seconds of the backend clock: only a closed circuit
    and an open one rejecting until a known time, never probes; nothing if `sync_interval`
    is None. Windows count outcomes of one generation; calls of another start them over.
    """

    def __init__(self, sync_interval: float | None) -> None:
        self.sync_interval = sync_interval
        self._circuits: dict[str, LocalCircuit] = {}
        self._lock = threading.Lock()

    def cached(self, name: str, now: float) -> Permit | None:
        """The kept permit of `name`, if it has not expired."""
        with self._lock:
            circuit = self._circuits.get(name)
            if circuit is None or circuit.permit is None or now >= circuit.permit_until:
                return None
            permit, open_until = circuit.permit, circuit.open_until
        if permit.allowed:
            return permit
        return dataclasses.replace(permit, retry_after=open_until - now)

    def acquired(self, name: str, now: float, reply: list[t.Any]) -> Permit:
        """Permit from the reply of `CIRCUIT_ACQUIRE`; keep it and the state it shows.

        A state that moved without this process comes as a `remote` transition.
        """
        # the permit, the transition this acquire made, the current state and its reason
        allowed, retry_after, generation, probe, moved_to, moved_by, state, reason = reply
        state, reason = state.decode(), reason.decode()
        permit = Permit(
            allowed=allowed == 1,
            retry_after=float(retry_after),
            generation=generation,
            probe=probe == 1,
            transition=to_transition([moved_to, moved_by]),
            state=state,
        )
        interval = self.sync_interval
        with self._lock:
            circuit = self._circuits.setdefault(name, LocalCircuit())
            seen, circuit.state = circuit.state, state
            # an open circuit is kept only while it rejects until a known time
            if interval is not None and not permit.probe and (permit.allowed or permit.retry_after):
                circuit.permit = dataclasses.replace(permit, transition=None)
                circuit.open_until = now + permit.retry_after
                circuit.permit_until = now + interval
                if not permit.allowed:
                    circuit.permit_until = min(circuit.permit_until, circuit.open_until)
        if permit.transition is not None or state == seen:
            return permit
        remote = Transition(state=state, reason=reason or 'expired', origin='remote')
        return dataclasses.replace(permit, transition=remote)

    def tripped(
        self,
        name: str,
        settings: CircuitSettings,
        now: float,
        permit: Permit,
        result: Result,
        duration: float,
    ) -> bool:
        """Count the outcome of a call let through closed; return whether the window trips."""
        if result == 'ignored':
            return False
        with self._lock:
            circuit = self._circuits.setdefault(name, LocalCircuit())
            window = circuit.window
            if window is None or circuit.generation != permit.generation:
                window = circuit.window = settings.trip.new_state()
                circuit.generation = permit.generation
            window.record(now, result == 'failure', duration)
            if not window.tripped(now):
                return False
            circuit.window = None
            return True

    def moved(self, name: str, transition: Transition | None) -> None:
        """After a script of this process that may move the circuit: read Redis again."""
        with self._lock:
            circuit = self._circuits.setdefault(name, LocalCircuit())
            circuit.permit = None
            circuit.window = None
            if transition is not None:
                circuit.state = transition.state


def circuit_key(prefix: str, name: str) -> str:
    return f'{prefix}:cb:{name}'


def expiry(settings: CircuitSettings) -> int:
    """Time to live of a circuit key in ms.

    Twice recovery_time or probe_timeout, at least the longest window.
    """
    pause = max(settings.recovery_time, settings.probe_timeout)
    return math.ceil(max(2 * pause, settings.trip.longest_window()) * 1000)


def circuit_acquire_script(prefix: str, name: str, settings: CircuitSettings) -> ScriptCall:
    return ScriptCall(
        lua.CIRCUIT_ACQUIRE,
        [circuit_key(prefix, name)],
        [
            expiry(settings),
            settings.recovery_time,
            settings.half_open_calls,
            settings.probe_timeout,
        ],
    )


def circuit_probed_script(
    prefix: str,
    name: str,
    settings: CircuitSettings,
    permit: Permit,
    result: Result,
    duration: float,
) -> ScriptCall:
    return ScriptCall(
        lua.CIRCUIT_PROBED,
        [circuit_key(prefix, name)],
        [
            expiry(settings),
            settings.half_open_calls,
            permit.generation,
            result,
            int(duration >= settings.probe_timeout),
        ],
    )


def circuit_tripped_script(
    prefix: str,
    name: str,
    settings: CircuitSettings,
    permit: Permit,
) -> ScriptCall:
    return ScriptCall(
        lua.CIRCUIT_TRIPPED,
        [circuit_key(prefix, name)],
        [expiry(settings), permit.generation],
    )


def circuit_isolate_script(prefix: str, name: str) -> ScriptCall:
    return ScriptCall(
        lua.CIRCUIT_ISOLATE,
        [circuit_key(prefix, name)],
        [],
    )


def circuit_reset_script(prefix: str, name: str, settings: CircuitSettings) -> ScriptCall:
    return ScriptCall(
        lua.CIRCUIT_RESET,
        [circuit_key(prefix, name)],
        [expiry(settings)],
    )


def to_transition(reply: list[t.Any]) -> Transition | None:
    """Transition from a `{state, reason}` reply; None for `{'', ''}`."""
    state, reason = (part.decode() for part in reply)
    return Transition(state=state, reason=reason) if state else None

import typing as t

from varistor.strategies import Trip, trip

t.assert_type(trip.consecutive(5) | trip.failure_rate(0.5, window=60, min_calls=20), Trip)
t.assert_type(trip.slow_calls(2.0, rate=0.8) & trip.consecutive(3), Trip)
trip.failure_rate(0.5, 60)  # type: ignore[call-arg]
trip.slow_calls(2.0)  # type: ignore[call-arg]

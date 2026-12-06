import typing as t

from varistor.strategies import Backoff, BackoffPrefix, backoff

t.assert_type(backoff.exponential(0.1).cap(10) + backoff.jitter(0.5), Backoff)
t.assert_type(backoff.constant(0.05).take(2), BackoffPrefix)
t.assert_type(backoff.constant(0.05).take(2).then(backoff.exponential(0.5)), Backoff)
t.assert_type(backoff.jitter(1, random=lambda: 0.5), Backoff)

backoff.constant(1).take(2)(1)  # type: ignore[operator]
backoff.constant(1) | backoff.constant(2)  # type: ignore[operator]

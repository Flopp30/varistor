import typing as t

from varistor.outcome import Outcome, capture
from varistor.strategies import Classifier, on, on_result


def fetch() -> int:
    return 1


outcome = capture(fetch)
t.assert_type(outcome, Outcome[int])
t.assert_type(outcome.unwrap(), int)
t.assert_type(outcome.result, int | None)
t.assert_type(outcome.exception, Exception | None)

t.assert_type(on(ConnectionError) | on_result(lambda r: r is None), Classifier)
t.assert_type(on(OSError, exclude=ConnectionError) & on(OSError), Classifier)
t.assert_type(on(OSError, when=lambda e: e.errno == 111), Classifier)  # e is OSError
on(OSError, when=lambda e: e.status)  # type: ignore[attr-defined]

~on(ValueError)  # type: ignore[operator]

on(KeyboardInterrupt)  # type: ignore[type-var]
on(int)  # type: ignore[type-var]
on(Exception, exclude=KeyboardInterrupt)  # type: ignore[arg-type]

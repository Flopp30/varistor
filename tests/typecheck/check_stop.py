import typing as t

from varistor.strategies import Classifier, Stop, on, stop

t.assert_type(stop.attempts(3) | stop.elapsed(10), Stop)
t.assert_type(stop.attempts(3) & stop.elapsed(10), Stop)
t.assert_type(on(ValueError) | on(KeyError), Classifier)


class Never(Stop):
    def __call__(self, attempt: int, elapsed: float) -> bool:
        return False


t.assert_type(Never() | stop.attempts(1), Stop)

stop.attempts(3) | on(ValueError)  # type: ignore[operator]
on(ValueError) & stop.attempts(3)  # type: ignore[operator]

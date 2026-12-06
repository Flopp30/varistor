import copy
import pickle

from varistor._internal.sentinel import NOT_SET, NotSet


def test_repr() -> None:
    assert repr(NOT_SET) == 'NOT_SET'


def test_is_singleton() -> None:
    assert NotSet.NOT_SET is NOT_SET
    assert list(NotSet) == [NOT_SET]
    assert copy.deepcopy(NOT_SET) is NOT_SET
    assert pickle.loads(pickle.dumps(NOT_SET)) is NOT_SET


def test_differs_from_none() -> None:
    assert NOT_SET is not None
    assert NOT_SET != None  # noqa: E711

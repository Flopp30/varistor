import typing as t

from varistor._internal.sentinel import NOT_SET, NotSet


def narrows(value: int | NotSet | None = NOT_SET) -> int | None:
    if value is NOT_SET:
        t.assert_type(value, t.Literal[NotSet.NOT_SET])
        return 0
    t.assert_type(value, int | None)
    return value

"""Markers where `None` is a legitimate value: an argument not passed, a value not found."""

import enum
import typing as t

__all__ = ['MISSING', 'NOT_SET', 'Missing', 'NotSet']


class NotSet(enum.Enum):
    NOT_SET = enum.auto()

    def __repr__(self) -> str:
        return 'NOT_SET'


class Missing(enum.Enum):
    MISSING = enum.auto()

    def __repr__(self) -> str:
        return 'MISSING'


NOT_SET: t.Final = NotSet.NOT_SET
MISSING: t.Final = Missing.MISSING

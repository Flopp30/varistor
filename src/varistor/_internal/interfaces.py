"""Protocols shared by both modes."""

import typing as t

__all__ = ['Clock', 'Serializer']


class Clock(t.Protocol):
    """Time source of a backend."""

    def now(self) -> float:
        """Return the current time.

        Returns:
            Monotonic time in seconds. Only differences between two values are meaningful.
        """


class Serializer(t.Protocol):
    """Turns cache values into bytes for a storage outside the process, and back."""

    def dumps(self, value: t.Any) -> bytes:
        """Encode a value.

        Args:
            value: Result of a cached call.

        Returns:
            Bytes that `loads` turns back into an equal value.
        """

    def loads(self, data: bytes) -> t.Any:
        """Decode a value.

        Args:
            data: Bytes made by `dumps`.

        Returns:
            The value.
        """

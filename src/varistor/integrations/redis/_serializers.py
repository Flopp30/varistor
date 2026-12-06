"""Serializers of cache values in Redis."""

import pickle
import typing as t

__all__ = ['PickleSerializer']


class PickleSerializer:
    """Any picklable value. Whoever can write to the Redis can run code in the process."""

    def dumps(self, value: t.Any) -> bytes:
        return pickle.dumps(value, protocol=pickle.HIGHEST_PROTOCOL)

    def loads(self, data: bytes) -> t.Any:
        return pickle.loads(data)

    def __repr__(self) -> str:
        return 'PickleSerializer()'

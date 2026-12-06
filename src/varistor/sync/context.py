"""State of one sync call that passes through every step."""

import dataclasses

from varistor._internal.context import BaseContext
from varistor.sync.interfaces import Backend

__all__ = ['Context']


@dataclasses.dataclass(slots=True, kw_only=True, eq=False)
class Context(BaseContext):
    """State of one sync call. Mutable: middleware changes fields directly.

    Attributes:
        backend: Time and sleeping.
    """

    backend: Backend

"""State of one async call that passes through every step."""

import dataclasses

from varistor._internal.context import BaseContext
from varistor.aio.interfaces import Backend

__all__ = ['Context']


@dataclasses.dataclass(slots=True, kw_only=True, eq=False)
class Context(BaseContext):
    """State of one async call. Mutable: middleware changes fields directly.

    Attributes:
        backend: Time, sleeping, timeouts and tasks.
        deadline: Absolute deadline by `backend.now()`; set by Timeout.
    """

    backend: Backend
    deadline: float | None = None

    def fork(self) -> 'Context':
        """Copy for a parallel branch: its own `call` and `items`, the other fields as now."""
        return dataclasses.replace(self, call=self.call.copy(), items=dict(self.items))

"""Hedge: run extra branches of a slow call and take the first final outcome."""

import asyncio
import typing as t
from collections.abc import Awaitable, Callable

from varistor._internal.notify import notify
from varistor.aio.backend import AsyncioBackend
from varistor.aio.context import Context
from varistor.aio.decorate import decorate
from varistor.aio.interfaces import Backend, TaskGroup
from varistor.errors import VaristorTimeoutError
from varistor.events import Events, HedgeStarted, Listener
from varistor.outcome import Outcome, capture_async
from varistor.strategies.classifier import ClassifierLike, as_classifier

__all__ = ['Hedge']

F = t.TypeVar('F', bound=Callable[..., t.Any])


class Hedge:
    """Start one more branch of the call when the running ones have not answered in `delay`.

    An outcome that matches `on` loses: the next branch starts at once. Any other outcome
    wins: the other branches are cancelled. When every branch loses, the last outcome goes
    to the caller. `Permanent` always wins. Only for idempotent operations.
    """

    def __init__(
        self,
        delay: float,
        *,
        max_extra: int = 1,
        on: ClassifierLike = Exception,
        name: str = 'hedge',
        events: Events | None = None,
        on_hedge: Listener[HedgeStarted] | None = None,
    ) -> None:
        if delay < 0:
            raise ValueError(f'delay must be non-negative, got {delay}')
        if max_extra < 1:
            raise ValueError(f'max_extra must be at least 1, got {max_extra}')
        self.delay = delay
        self.max_extra = max_extra
        self.on = as_classifier(on)
        self.name = name
        self.events = events
        self.on_hedge = on_hedge

    def loses(self, outcome: Outcome[t.Any]) -> bool:
        """Return whether a branch with `outcome` lost and the race goes on."""
        return not outcome.permanent and self.on(outcome)

    def __call__(self, fn: F) -> F:
        """Decorate an `async def` function with this policy alone."""
        return t.cast(F, decorate(fn, HedgeExecutor(self), backend=AsyncioBackend()))

    def __repr__(self) -> str:
        return f'Hedge({self.delay}, max_extra={self.max_extra}, on={self.on!r})'


class HedgeExecutor:
    def __init__(self, policy: Hedge) -> None:
        self._policy = policy

    async def __call__(
        self,
        ctx: Context,
        call_next: Callable[[Context], Awaitable[t.Any]],
    ) -> t.Any:
        async with ctx.backend.task_group() as group:
            race = _Race(self._policy, group, call_next)
            race.start(ctx.fork())
            for branch in range(1, self._policy.max_extra + 1):
                await race.wait(ctx.backend, self._policy.delay)
                if race.won:
                    break
                notify(
                    ctx,
                    HedgeStarted,
                    policy=self._policy.name,
                    events=self._policy.events,
                    callback=self._policy.on_hedge,
                    branch=branch,
                )
                race.start(ctx.fork())
        # Set: the group waited for every started branch to end.
        return t.cast(Outcome[t.Any], race.outcome).unwrap()


class _Race:
    """Branches of one hedged call."""

    def __init__(
        self,
        policy: Hedge,
        group: TaskGroup,
        call_next: Callable[[Context], Awaitable[t.Any]],
    ) -> None:
        self._policy = policy
        self._group = group
        self._call_next = call_next
        self._ended: asyncio.Queue[None] = asyncio.Queue()  # one item per ended branch
        self.won = False
        self.outcome: Outcome[t.Any] | None = None  # the winner, or the last branch that lost

    def start(self, ctx: Context) -> None:
        self._group.start_soon(lambda: self._run(ctx))

    async def wait(self, backend: Backend, delay: float) -> None:
        """Wait until `delay` passes or a branch ends; each ended branch wakes one wait."""
        try:
            async with backend.timeout_scope(delay):
                await self._ended.get()
        except VaristorTimeoutError:
            pass

    async def _run(self, ctx: Context) -> None:
        outcome = await capture_async(lambda: self._call_next(ctx))
        if self.won:  # the branch ignored its cancellation
            return
        self.outcome = outcome
        if not self._policy.loses(outcome):
            self.won = True
            self._group.cancel()
        self._ended.put_nowait(None)

import typing as t

from varistor import aio, sync
from varistor.events import HedgeStarted, RetryAttempted


def log_hedge(event: HedgeStarted) -> None:
    t.assert_type(event.branch, int)


def log_retry(_event: RetryAttempted) -> None:
    pass


hedge = aio.Hedge(0.1, max_extra=2, on=ConnectionError, on_hedge=log_hedge)
aio.Pipeline(hedge=hedge)
sync.Pipeline(hedge=hedge)  # type: ignore[call-arg]
aio.Hedge(0.1, on_hedge=log_retry)  # type: ignore[arg-type]
aio.Hedge()  # type: ignore[call-arg]


@hedge
async def fetch(url: str) -> str:
    return url


async def use() -> None:
    t.assert_type(await fetch('a'), str)

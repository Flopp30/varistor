from varistor import aio, sync


def by_user(ctx: sync.Context) -> str:
    return str(ctx.call.args[0])


async def by_user_async(ctx: aio.Context) -> str:
    return str(ctx.call.args[0])


sync.Pipeline(cache=sync.Cache(30, key=by_user, storage=sync.MemoryStorage()))
aio.Pipeline(cache=aio.Cache(None, key='{user_id}', storage=aio.MemoryStorage()))
aio.Cache(key=by_user_async)  # type: ignore[arg-type]
sync.Pipeline(cache=aio.Cache())  # type: ignore[arg-type]
aio.Cache(storage=sync.MemoryStorage())  # type: ignore[arg-type]
sync.Cache(cache_if=1)  # type: ignore[arg-type]


def get(user_id: int) -> str:
    return str(user_id)


async def get_async(user_id: int) -> str:
    return str(user_id)


sync.Cache().invalidate(get, 1)
sync.Cache().invalidate(get, user_id='1')  # type: ignore[arg-type]


async def invalidate() -> None:
    await aio.Cache().invalidate(get_async, user_id=1)
    await aio.Cache().invalidate(get, 1)  # type: ignore[arg-type]

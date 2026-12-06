from varistor import aio, sync
from varistor.aio.backend import AsyncioBackend
from varistor.sync.backend import SystemBackend

sync_backend: sync.Backend = SystemBackend()
async_backend: aio.Backend = AsyncioBackend()

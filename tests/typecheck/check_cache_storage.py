from varistor import aio, sync

storage: sync.CacheStorage = sync.MemoryStorage()
async_storage: aio.CacheStorage = aio.MemoryStorage(maxsize=None)
wrong: aio.CacheStorage = sync.MemoryStorage()  # type: ignore[assignment]
sync.MemoryStorage(maxsize='big')  # type: ignore[arg-type]

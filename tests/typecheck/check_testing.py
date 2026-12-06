import varistor.aio.testing
from varistor import aio, sync
from varistor.sync.testing import FakeBackend
from varistor.testing import FakeClock

clock = FakeClock()
sync_backend: sync.Backend = FakeBackend(clock)
async_backend: aio.Backend = varistor.aio.testing.FakeBackend(clock)

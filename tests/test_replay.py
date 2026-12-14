import pytest

from aiosfpubsub import pubsub_api_pb2 as pb2
from aiosfpubsub.replay import (
    ConstantReplayId,
    MappingStorage,
    PostgresStorage,
    ReplayMarkerStorage,
    ReplayOption,
    create_replay_storage,
)


class ReplayMarkerStorageStub(ReplayMarkerStorage):
    def __init__(self, marker=None, **kwargs):
        super().__init__(**kwargs)
        self.marker = marker
        self.stored = []

    async def get_replay_marker(self, topic_name):
        return self.marker

    async def set_replay_marker(self, topic_name, replay_id):
        self.stored.append((topic_name, replay_id))

    async def clear_replay_marker(self, topic_name):
        self.marker = None


def test_replay_option_values_are_replay_presets():
    assert ReplayOption.NEW_EVENTS == pb2.LATEST
    assert ReplayOption.ALL_EVENTS == pb2.EARLIEST


@pytest.mark.asyncio
async def test_get_fetch_position_without_marker():
    storage = ReplayMarkerStorageStub()

    assert await storage.get_fetch_position("/event/X__e") == (pb2.LATEST, b"")


@pytest.mark.asyncio
async def test_get_fetch_position_honours_default_option():
    storage = ReplayMarkerStorageStub(default_option=ReplayOption.ALL_EVENTS)

    assert await storage.get_fetch_position("/event/X__e") == (pb2.EARLIEST, b"")


@pytest.mark.asyncio
async def test_get_fetch_position_with_marker_uses_custom_preset():
    storage = ReplayMarkerStorageStub(marker=b"\x01\x02")

    assert await storage.get_fetch_position("/event/X__e") == (pb2.CUSTOM, b"\x01\x02")


@pytest.mark.asyncio
async def test_mapping_storage_round_trip():
    mapping = {}
    storage = MappingStorage(mapping)

    assert await storage.get_replay_marker("/event/X__e") is None

    await storage.set_replay_marker("/event/X__e", b"marker")

    assert mapping == {"/event/X__e": b"marker"}
    assert await storage.get_replay_marker("/event/X__e") == b"marker"


def test_mapping_storage_rejects_non_mapping():
    with pytest.raises(TypeError):
        MappingStorage([])


@pytest.mark.asyncio
async def test_constant_replay_id_never_stores():
    storage = ConstantReplayId(ReplayOption.ALL_EVENTS)

    await storage.set_replay_marker("/event/X__e", b"marker")

    assert await storage.get_replay_marker("/event/X__e") is None
    assert await storage.get_fetch_position("/event/X__e") == (pb2.EARLIEST, b"")


def test_create_replay_storage_variants():
    storage = ReplayMarkerStorageStub()
    mapping = {}

    assert create_replay_storage(storage) is storage
    assert isinstance(create_replay_storage(ReplayOption.ALL_EVENTS), ConstantReplayId)

    from_mapping = create_replay_storage(mapping)
    assert isinstance(from_mapping, MappingStorage)
    assert from_mapping.mapping is mapping

    assert create_replay_storage(object()) is None


@pytest.mark.asyncio
async def test_mapping_storage_clears_a_marker():
    mapping = {"/event/X__e": b"marker"}
    storage = MappingStorage(mapping)

    await storage.clear_replay_marker("/event/X__e")
    await storage.clear_replay_marker("/event/absent")

    assert mapping == {}


@pytest.mark.asyncio
async def test_clear_replay_marker_is_a_no_op_by_default():
    storage = ConstantReplayId()

    await storage.clear_replay_marker("/event/X__e")

    assert await storage.get_replay_marker("/event/X__e") is None


def test_mapping_storage_repr():
    storage = MappingStorage({"/event/X__e": b"marker"})

    assert repr(storage).startswith("MappingStorage(mapping=")
    assert "ReplayOption.NEW_EVENTS" in repr(storage)


def test_constant_replay_id_repr():
    assert repr(ConstantReplayId(ReplayOption.ALL_EVENTS)) == (
        "ConstantReplayId(default_option=<ReplayOption.ALL_EVENTS: 1>)"
    )


class FakePool:
    """An in-memory stand-in for the asyncpg pool methods PostgresStorage uses"""

    def __init__(self):
        self.rows = {}
        self.queries = []

    async def execute(self, query, *args):
        self.queries.append(query)
        if query.startswith("INSERT"):
            namespace, topic_name, replay_id = args
            self.rows[namespace, topic_name] = memoryview(replay_id)
        elif query.startswith("DELETE"):
            self.rows.pop(args, None)
        return "OK"

    async def fetchval(self, query, *args):
        self.queries.append(query)
        return self.rows.get(args)


@pytest.mark.asyncio
async def test_postgres_storage_round_trip():
    pool = FakePool()
    storage = PostgresStorage(pool)

    assert await storage.get_replay_marker("/event/X__e") is None
    await storage.set_replay_marker("/event/X__e", b"\x01\x02")
    marker = await storage.get_replay_marker("/event/X__e")

    assert marker == b"\x01\x02"
    assert type(marker) is bytes
    assert await storage.get_fetch_position("/event/X__e") == (pb2.CUSTOM, b"\x01\x02")


@pytest.mark.asyncio
async def test_postgres_storage_overwrites_and_clears():
    pool = FakePool()
    storage = PostgresStorage(pool)

    await storage.set_replay_marker("/event/X__e", b"\x01")
    await storage.set_replay_marker("/event/X__e", b"\x02")
    assert await storage.get_replay_marker("/event/X__e") == b"\x02"

    await storage.clear_replay_marker("/event/X__e")
    assert await storage.get_replay_marker("/event/X__e") is None


@pytest.mark.asyncio
async def test_postgres_storage_namespaces_do_not_share_markers():
    pool = FakePool()
    prod = PostgresStorage(pool, namespace="prod")
    test = PostgresStorage(pool, namespace="test")

    await prod.set_replay_marker("/event/X__e", b"\x01")

    assert await test.get_replay_marker("/event/X__e") is None
    assert await prod.get_replay_marker("/event/X__e") == b"\x01"


@pytest.mark.asyncio
async def test_postgres_storage_default_option_without_marker():
    storage = PostgresStorage(FakePool(), default_option=ReplayOption.ALL_EVENTS)

    assert await storage.get_fetch_position("/event/X__e") == (pb2.EARLIEST, b"")


@pytest.mark.asyncio
async def test_postgres_storage_ensure_table_quotes_the_name():
    pool = FakePool()
    storage = PostgresStorage(pool, table_name="relay.markers")

    await storage.ensure_table()
    await storage.set_replay_marker("/event/X__e", b"\x01")

    assert pool.queries[0].startswith('CREATE TABLE IF NOT EXISTS "relay"."markers"')
    assert 'INTO "relay"."markers"' in pool.queries[1]


@pytest.mark.parametrize(
    "table_name",
    ["", "a.b.c", "markers; DROP TABLE x", '"markers"', "1markers", "a" * 64],
)
def test_postgres_storage_rejects_unsafe_table_names(table_name):
    with pytest.raises(ValueError, match="table_name"):
        PostgresStorage(FakePool(), table_name=table_name)


def test_postgres_storage_rejects_empty_namespace():
    with pytest.raises(ValueError, match="namespace"):
        PostgresStorage(FakePool(), namespace="")


def test_postgres_storage_repr():
    storage = PostgresStorage(FakePool(), namespace="prod")

    assert repr(storage) == (
        "PostgresStorage(namespace='prod', table_name='sf_replay_markers', "
        f"default_option={ReplayOption.NEW_EVENTS!r})"
    )

"""Replay marker storage implementations

Ported from :mod:`aiosfstream.replay`. The Streaming API identified a message
position with an ordered integer replay id plus a message creation date, which
let it discard replayed messages by comparing dates. The Pub/Sub API uses an
opaque ``bytes`` replay id which is neither ordered nor comparable, and carries
no creation date outside the Avro payload, so markers here are stored
unconditionally and the staleness check has no counterpart.
"""

import re
import reprlib
from abc import ABC, abstractmethod
from collections import abc
from collections.abc import MutableMapping
from enum import IntEnum, unique
from typing import Any, Protocol

from . import pubsub_api_pb2 as pb2

#: A ``(replay_preset, replay_id)`` pair, as accepted by
#: :obj:`~aiosfpubsub.pubsub_api_pb2.FetchRequest`
FetchPosition = tuple[int, bytes]


@unique
class ReplayOption(IntEnum):
    """Replay options supported by Salesforce

    The members keep the ``aiosfstream`` names, but their values are Pub/Sub
    API :obj:`ReplayPreset` values rather than Streaming API replay ids.
    """

    #: Receive only the events published after the subscription is established
    NEW_EVENTS = pb2.LATEST
    #: Receive all events still inside the retention window, followed by the
    #: events published after the subscription is established
    ALL_EVENTS = pb2.EARLIEST


class ReplayMarkerStorage(ABC):
    """Abstract base class for replay marker storage implementations"""

    def __init__(self, default_option: ReplayOption = ReplayOption.NEW_EVENTS) -> None:
        """
        :param default_option: The replay option to use for a subscription \
        which has no stored replay marker yet
        """
        #: The replay option to use in the absence of a stored replay marker
        self.default_option = default_option

    @abstractmethod
    async def get_replay_marker(self, topic_name: str) -> bytes | None:
        """Retrieve the stored replay marker for the given *topic_name*

        :param topic_name: Name of the subscribed topic
        :return: A replay id or ``None`` if there is nothing stored for \
        the given *topic_name*
        """

    @abstractmethod
    async def set_replay_marker(self, topic_name: str, replay_id: bytes) -> None:
        """Store the *replay_id* for the given *topic_name*

        :param topic_name: Name of the subscribed topic
        :param replay_id: An opaque replay id
        """

    @abstractmethod
    async def clear_replay_marker(self, topic_name: str) -> None:
        """Discard the stored replay marker for the given *topic_name*

        Called when the server rejects a stored replay id, so that the
        subscription can fall back to a replay option instead of retrying the
        same unusable position. Implementations which store nothing have
        nothing to do here.

        :param topic_name: Name of the subscribed topic
        """

    async def get_fetch_position(self, topic_name: str) -> FetchPosition:
        """Return the replay preset and replay id to start a subscription with

        :param topic_name: Name of the topic to subscribe to
        :return: A ``(replay_preset, replay_id)`` pair. The replay id is \
        empty unless a stored marker is being resumed from.
        """
        marker = await self.get_replay_marker(topic_name)
        if marker:
            return pb2.CUSTOM, marker
        return self.default_option.value, b""


class MappingStorage(ReplayMarkerStorage):
    """Mapping based replay marker storage"""

    def __init__(
        self,
        mapping: MutableMapping[str, bytes],
        default_option: ReplayOption = ReplayOption.NEW_EVENTS,
    ) -> None:
        """
        :param mapping: A MutableMapping object for storing replay markers
        :param default_option: The replay option to use for a subscription \
        which has no stored replay marker yet
        :raise TypeError: If *mapping* is not a MutableMapping
        """
        if not isinstance(mapping, abc.MutableMapping):
            raise TypeError(
                "mapping parameter should be an instance of MutableMapping."
            )
        super().__init__(default_option=default_option)
        #: A MutableMapping object for storing replay markers
        self.mapping = mapping

    def __repr__(self) -> str:
        """Formal string representation"""
        cls_name = type(self).__name__
        return (
            f"{cls_name}(mapping={reprlib.repr(self.mapping)}, "
            f"default_option={self.default_option!r})"
        )

    async def set_replay_marker(self, topic_name: str, replay_id: bytes) -> None:
        self.mapping[topic_name] = replay_id

    async def get_replay_marker(self, topic_name: str) -> bytes | None:
        try:
            return self.mapping[topic_name]
        except KeyError:
            return None

    async def clear_replay_marker(self, topic_name: str) -> None:
        self.mapping.pop(topic_name, None)


class ConstantReplayId(ReplayMarkerStorage):
    """A replay marker storage which starts every subscription from the same
    replay option

    .. note::

        This implementation doesn't actually store anything for later
        retrieval.
    """

    def __repr__(self) -> str:
        """Formal string representation"""
        cls_name = type(self).__name__
        return f"{cls_name}(default_option={self.default_option!r})"

    async def set_replay_marker(self, topic_name: str, replay_id: bytes) -> None:
        pass

    async def get_replay_marker(self, topic_name: str) -> bytes | None:
        return None

    async def clear_replay_marker(self, topic_name: str) -> None:
        pass


class PostgresPool(Protocol):
    """The part of an :obj:`asyncpg.pool.Pool` that :obj:`PostgresStorage` uses"""

    async def execute(self, query: str, *args: Any) -> str: ...

    async def fetchval(self, query: str, *args: Any) -> Any: ...


_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,62}")


def _quote_table_name(table_name: str) -> str:
    """Validate *table_name* and quote each of its parts

    :param table_name: ``table`` or ``schema.table``
    :raise ValueError: If a part is not a plain SQL identifier
    """
    parts = table_name.split(".")
    if len(parts) > 2 or not all(_IDENTIFIER.fullmatch(part) for part in parts):
        raise ValueError(
            "table_name must be 'table' or 'schema.table' made of letters, "
            f"digits and underscores, got {table_name!r}"
        )
    return ".".join(f'"{part}"' for part in parts)


class PostgresStorage(ReplayMarkerStorage):
    """PostgreSQL based replay marker storage

    Markers survive a restart of the process and of the host it runs on. Each
    row is keyed by ``(namespace, topic_name)``, so several clients, such as a
    production and a test deployment, can share one table without
    overwriting each other's position.

    The storage only issues queries through the pool it is given and never
    opens or closes it. Any object with asyncpg's ``execute`` and ``fetchval``
    coroutines works; `asyncpg <https://magicstack.github.io/asyncpg/>`_ is
    the intended one, installed with the ``postgres`` extra::

        pip install aiosfpubsub[postgres]

    Call :meth:`ensure_table` once before subscribing, or create the table
    with the statement in :attr:`CREATE_TABLE` beforehand.
    """

    #: Statement creating the table, with ``{table}`` for the quoted name
    CREATE_TABLE = (
        "CREATE TABLE IF NOT EXISTS {table} ("
        "namespace TEXT NOT NULL, "
        "topic_name TEXT NOT NULL, "
        "replay_id BYTEA NOT NULL, "
        "updated_at TIMESTAMPTZ NOT NULL DEFAULT now(), "
        "PRIMARY KEY (namespace, topic_name))"
    )
    _UPSERT = (
        "INSERT INTO {table} (namespace, topic_name, replay_id) "
        "VALUES ($1, $2, $3) "
        "ON CONFLICT (namespace, topic_name) DO UPDATE "
        "SET replay_id = EXCLUDED.replay_id, updated_at = now()"
    )
    _SELECT = "SELECT replay_id FROM {table} WHERE namespace = $1 AND topic_name = $2"
    _DELETE = "DELETE FROM {table} WHERE namespace = $1 AND topic_name = $2"

    def __init__(
        self,
        pool: PostgresPool,
        *,
        namespace: str = "default",
        table_name: str = "sf_replay_markers",
        default_option: ReplayOption = ReplayOption.NEW_EVENTS,
    ) -> None:
        """
        :param pool: An :obj:`asyncpg.pool.Pool`, or an object offering the \
        same ``execute`` and ``fetchval`` coroutines
        :param namespace: Separates the markers of clients sharing a table
        :param table_name: ``table`` or ``schema.table``
        :param default_option: The replay option to use for a subscription \
        which has no stored replay marker yet
        :raise ValueError: If *namespace* is empty or *table_name* is not a \
        plain SQL identifier
        """
        if not namespace:
            raise ValueError("namespace must not be empty")
        super().__init__(default_option=default_option)
        #: The pool queries are issued through
        self.pool = pool
        #: Separates the markers of clients sharing a table
        self.namespace = namespace
        #: The unquoted table name
        self.table_name = table_name
        self._table = _quote_table_name(table_name)

    def __repr__(self) -> str:
        """Formal string representation"""
        cls_name = type(self).__name__
        return (
            f"{cls_name}(namespace={self.namespace!r}, "
            f"table_name={self.table_name!r}, "
            f"default_option={self.default_option!r})"
        )

    async def ensure_table(self) -> None:
        """Create the table if it doesn't exist yet"""
        await self.pool.execute(self.CREATE_TABLE.format(table=self._table))

    async def set_replay_marker(self, topic_name: str, replay_id: bytes) -> None:
        await self.pool.execute(
            self._UPSERT.format(table=self._table),
            self.namespace,
            topic_name,
            replay_id,
        )

    async def get_replay_marker(self, topic_name: str) -> bytes | None:
        value = await self.pool.fetchval(
            self._SELECT.format(table=self._table), self.namespace, topic_name
        )
        return None if value is None else bytes(value)

    async def clear_replay_marker(self, topic_name: str) -> None:
        await self.pool.execute(
            self._DELETE.format(table=self._table), self.namespace, topic_name
        )


#: The types accepted by the ``replay`` parameter of
#: :obj:`~aiosfpubsub.client.SalesforcePubSubClient`
ReplayParameter = ReplayOption | ReplayMarkerStorage | MutableMapping[str, bytes]


def create_replay_storage(replay_param: ReplayParameter) -> ReplayMarkerStorage | None:
    """Create a :obj:`ReplayMarkerStorage` object from *replay_param*

    :param replay_param: One of the supported *replay_param* type objects
    :return: A new :obj:`ReplayMarkerStorage` object, or *replay_param* itself \
    if it's already a :obj:`ReplayMarkerStorage`, or ``None`` if the type of \
    *replay_param* is not supported
    """
    if isinstance(replay_param, ReplayMarkerStorage):
        return replay_param
    if isinstance(replay_param, ReplayOption):
        return ConstantReplayId(replay_param)
    if isinstance(replay_param, abc.MutableMapping):
        return MappingStorage(replay_param)
    return None

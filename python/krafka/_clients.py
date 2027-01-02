"""The asyncio clients: thin coroutines over the native module."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator, Iterable, Mapping
from types import TracebackType
from typing import Literal, Self, TypeAlias, overload

from . import _native
from ._native import (
    ClusterDescription,
    ConsumerRecord,
    Delivery,
    NewTopic,
    Record,
    RecordMetadata,
    TopicDescription,
)
from ._types import Config, HeadersArg, Payload
from .errors import KafkaError

Offsets: TypeAlias = Mapping[tuple[str, int], int] | Iterable[ConsumerRecord]
"""What to commit: the processed records, or ``{(topic, partition): next_offset}``."""


def _next_offsets(offsets: Offsets) -> list[tuple[str, int, int, int | None]]:
    if isinstance(offsets, Mapping):
        return [(topic, partition, offset, None) for (topic, partition), offset in offsets.items()]
    # The last record of a partition wins.
    last = {(r.topic, r.partition): r for r in offsets}
    return [(t, p, r.offset + 1, r.leader_epoch) for (t, p), r in last.items()]


class _Client:
    """``start``, ``close`` and ``async with`` for every client."""

    _native: _native.Producer | _native.TransactionalProducer | _native.Consumer

    async def start(self) -> None:
        """Connect to the cluster. ``async with`` calls this; calling it again does nothing."""
        await self._native.start()

    async def close(self, timeout: float | None = None) -> None:
        """Flush or commit what the client owes and release its connections, within
        ``timeout`` seconds (default 30). Closing again, or closing a client that never
        started, does nothing."""
        await self._native.close(timeout)

    @property
    def closed(self) -> bool:
        """Whether :meth:`close` has run."""
        return self._native.closed

    def prometheus_text(self) -> str:
        """The client's metrics in the Prometheus text exposition format."""
        return self._native.prometheus_text()

    async def __aenter__(self) -> Self:
        await self.start()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.close()

    def __repr__(self) -> str:
        return repr(self._native)


class Producer(_Client):
    """An asyncio producer.

    ``config`` holds Kafka properties by name. Unknown and unsupported keys raise
    :class:`krafka.ConfigError` here, before anything connects::

        async with krafka.Producer({"bootstrap.servers": "localhost:9092"}) as producer:
            metadata = await producer.send("orders", b"payload", key=b"order-1")

    The producer is idempotent by default: a retried batch is written once.
    """

    _native: _native.Producer

    def __init__(self, config: Config) -> None:
        self._native = _native.Producer(config)

    async def send(
        self,
        topic: str,
        value: Payload | None,
        *,
        key: Payload | None = None,
        headers: HeadersArg | None = None,
        partition: int | None = None,
        timestamp: int | None = None,
    ) -> RecordMetadata:
        """Send a record and wait for the broker to acknowledge it.

        Cancelling the call after the record was queued does not unsend it: the record is
        still delivered and only the acknowledgement is lost. To bound the wait without that
        risk, :meth:`enqueue` the record and put the timeout around awaiting its
        :class:`Delivery`.
        """
        record = Record(
            topic, value, key=key, headers=headers, partition=partition, timestamp=timestamp
        )
        return await self._native.send(record)

    async def enqueue(
        self,
        topic: str,
        value: Payload | None,
        *,
        key: Payload | None = None,
        headers: HeadersArg | None = None,
        partition: int | None = None,
        timestamp: int | None = None,
    ) -> Delivery:
        """Queue a record and return once it is queued; await the returned :class:`Delivery`
        for the broker's answer.

        Records reach each partition in the order they were queued. Waits only while the
        producer's buffer is full or the topic's metadata is unknown. Cancelling the call
        before it returns queues nothing.
        """
        record = Record(
            topic, value, key=key, headers=headers, partition=partition, timestamp=timestamp
        )
        delivery = self._native.try_enqueue(record)
        if delivery is None:
            delivery = await self._native.enqueue(record)
        return delivery

    @overload
    async def send_many(
        self, records: Iterable[Record], *, return_exceptions: Literal[False] = False
    ) -> list[RecordMetadata]: ...

    @overload
    async def send_many(
        self, records: Iterable[Record], *, return_exceptions: Literal[True]
    ) -> list[RecordMetadata | KafkaError]: ...

    async def send_many(
        self, records: Iterable[Record], *, return_exceptions: bool = False
    ) -> list[RecordMetadata] | list[RecordMetadata | KafkaError]:
        """Queue every record in order and wait for every acknowledgement, in one call.

        Returns the metadata in the order of ``records``. A failed record raises its error
        once every record has an answer; with ``return_exceptions=True`` the error takes the
        record's place in the list instead, as in :func:`asyncio.gather`.
        """
        result: list[RecordMetadata | KafkaError] = await self._native.send_many(
            records, return_exceptions
        )
        return result

    async def flush(self) -> None:
        """Send everything queued and wait for every acknowledgement."""
        await self._native.flush()


class TransactionalProducer(_Client):
    """A producer whose sends, and optionally consumer offsets, commit or abort together.

    Starting it fences any earlier instance with the same ``transactional_id`` and aborts the
    transaction that instance left open::

        async with krafka.TransactionalProducer(config, "orders-tx") as producer:
            async with producer.transaction():
                await producer.send("orders", b"payload")
    """

    _native: _native.TransactionalProducer

    def __init__(self, config: Config, transactional_id: str) -> None:
        self._native = _native.TransactionalProducer(config, transactional_id)

    @property
    def transactional_id(self) -> str:
        return self._native.transactional_id

    def begin(self) -> None:
        """Open a transaction. Prefer :meth:`transaction`, which also ends it."""
        self._native.begin()

    @contextlib.asynccontextmanager
    async def transaction(self) -> AsyncIterator[None]:
        """Open a transaction, commit it when the block ends and abort it when the block
        raises, including on cancellation."""
        self._native.begin()
        try:
            yield
        except BaseException:
            await self._native.abort()
            raise
        await self._native.commit()

    async def send(
        self,
        topic: str,
        value: Payload | None,
        *,
        key: Payload | None = None,
        headers: HeadersArg | None = None,
        partition: int | None = None,
        timestamp: int | None = None,
    ) -> RecordMetadata:
        """Send a record in the open transaction and wait for its acknowledgement."""
        record = Record(
            topic, value, key=key, headers=headers, partition=partition, timestamp=timestamp
        )
        return await self._native.send(record)

    @overload
    async def send_many(
        self, records: Iterable[Record], *, return_exceptions: Literal[False] = False
    ) -> list[RecordMetadata]: ...

    @overload
    async def send_many(
        self, records: Iterable[Record], *, return_exceptions: Literal[True]
    ) -> list[RecordMetadata | KafkaError]: ...

    async def send_many(
        self, records: Iterable[Record], *, return_exceptions: bool = False
    ) -> list[RecordMetadata] | list[RecordMetadata | KafkaError]:
        """:meth:`Producer.send_many` in the open transaction."""
        result: list[RecordMetadata | KafkaError] = await self._native.send_many(
            records, return_exceptions
        )
        return result

    async def send_offsets(self, offsets: Offsets, consumer: Consumer) -> None:
        """Commit ``consumer``'s offsets with the open transaction: the position after the
        processed records, or ``{(topic, partition): next_offset}``."""
        await self._native.send_offsets(_next_offsets(offsets), consumer._native)

    async def commit(self) -> None:
        """Commit the open transaction."""
        await self._native.commit()

    async def abort(self) -> None:
        """Abort the open transaction."""
        await self._native.abort()

    async def flush(self) -> None:
        """Send everything queued and wait for every acknowledgement."""
        await self._native.flush()


class Consumer(_Client):
    """An asyncio consumer.

    With a ``group.id`` in ``config`` it joins that consumer group and subscribes to
    ``topics``; without one, :meth:`assign` partitions by hand::

        config = {"bootstrap.servers": "localhost:9092", "group.id": "billing"}
        async with krafka.Consumer(config, topics=["orders"]) as consumer:
            async for record in consumer:
                handle(record)
                await consumer.commit()

    ``enable.auto.commit`` is true by default, as in Kafka: offsets of the records already
    returned are committed in the background.
    """

    _native: _native.Consumer

    def __init__(self, config: Config, topics: str | Iterable[str] = ()) -> None:
        names = [topics] if isinstance(topics, str) else list(topics)
        self._native = _native.Consumer(config, names)

    async def subscribe(self, topics: str | Iterable[str]) -> None:
        """Replace the subscription."""
        names = [topics] if isinstance(topics, str) else list(topics)
        await self._native.subscribe(names)

    async def assign(self, topic: str, partitions: Iterable[int]) -> None:
        """Read ``partitions`` of ``topic`` without a group."""
        await self._native.assign(topic, list(partitions))

    async def seek(self, topic: str, partition: int, offset: int) -> None:
        """Read ``partition`` from ``offset`` on."""
        await self._native.seek(topic, partition, offset)

    async def poll(self, timeout: float = 1.0) -> list[ConsumerRecord]:
        """The records available within ``timeout`` seconds, at most ``max.poll.records``;
        an empty list when none arrived. Cancelling the call loses no record."""
        return await self._native.poll(timeout)

    async def getone(self) -> ConsumerRecord | None:
        """The next record, waiting as long as it takes; ``None`` once the consumer is
        closed. Cancelling the call loses no record."""
        record = self._native.try_recv()
        if record is None:
            record = await self._native.recv()
        return record

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> ConsumerRecord:
        record = await self.getone()
        if record is None:
            raise StopAsyncIteration
        return record

    async def commit(self, offsets: Offsets | None = None) -> None:
        """Commit the position after every record returned so far, after the given records, or
        at ``{(topic, partition): next_offset}``. A cancelled commit may or may not have been
        applied; committing the same offsets again is safe."""
        await self._native.commit(None if offsets is None else _next_offsets(offsets))

    def wakeup(self) -> None:
        """Make a waiting or the next :meth:`poll` raise; for shutting down from another
        thread."""
        self._native.wakeup()


class AdminClient:
    """Topic and cluster administration::

    async with krafka.AdminClient({"bootstrap.servers": "localhost:9092"}) as admin:
        await admin.create_topics([krafka.NewTopic("orders", partitions=3)])
    """

    def __init__(self, config: Config) -> None:
        self._native = _native.AdminClient(config)

    async def start(self) -> None:
        """Connect to the cluster. ``async with`` calls this."""
        await self._native.start()

    async def close(self) -> None:
        """Release the client's connections."""
        await self._native.close()

    async def __aenter__(self) -> Self:
        await self.start()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.close()

    async def create_topics(
        self, topics: Iterable[NewTopic], *, validate_only: bool = False
    ) -> None:
        """Create ``topics``; with ``validate_only`` the controller only checks the request.
        The first failed topic, by name, raises; its message starts with the topic. An
        existing topic raises :class:`krafka.BrokerError` with ``code`` 36."""
        await self._native.create_topics(list(topics), validate_only)

    async def delete_topics(self, names: Iterable[str]) -> None:
        """Delete topics. The first failed topic, by name, raises."""
        await self._native.delete_topics(list(names))

    async def list_topics(self) -> list[str]:
        """The cluster's topic names, sorted."""
        return await self._native.list_topics()

    async def describe_topics(
        self, names: Iterable[str], *, include_authorized_operations: bool = False
    ) -> dict[str, TopicDescription]:
        """Partitions, leaders and replicas of each topic. A missing topic raises
        :class:`krafka.UnknownTopicError`. Looking a topic up never creates it.
        With ``include_authorized_operations``, each description's
        ``authorized_operations`` names what the principal may do."""
        return await self._native.describe_topics(list(names), include_authorized_operations)

    async def describe_topic(
        self, name: str, *, include_authorized_operations: bool = False
    ) -> TopicDescription:
        """One topic's partitions, leaders and replicas, from one named request.
        A missing topic raises :class:`krafka.UnknownTopicError`; looking it up
        never creates it."""
        return (await self._native.describe_topics([name], include_authorized_operations))[name]

    async def describe_cluster(self) -> ClusterDescription:
        """The cluster id, the controller and the brokers."""
        return await self._native.describe_cluster()

    def __repr__(self) -> str:
        return repr(self._native)

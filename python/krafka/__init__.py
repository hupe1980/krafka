"""An asyncio Apache Kafka client backed by the Rust crate ``krafka``.

    >>> import krafka
    >>> async def main() -> None:
    ...     async with krafka.Producer({"bootstrap.servers": "localhost:9092"}) as producer:
    ...         await producer.send("orders", b"payload", key=b"order-1")

Clients take Kafka properties by name (``bootstrap.servers``, ``security.protocol``,
``sasl.mechanism``, ``linger.ms``, ...). :class:`Producer` sends, :class:`TransactionalProducer`
sends atomically, :class:`Consumer` reads in a consumer group or from assigned partitions and
:class:`AdminClient` manages topics. Every call is a coroutine that runs on a shared Tokio
runtime without holding the GIL; errors are :class:`KafkaError` subclasses.
:class:`krafka.testing.FakeBroker` runs a Kafka cluster in-process for tests.
"""

from __future__ import annotations

from ._clients import AdminClient, Consumer, Producer, TransactionalProducer
from ._native import (
    BrokerDescription,
    ClusterDescription,
    ConsumerRecord,
    Delivery,
    NewTopic,
    PartitionDescription,
    Record,
    RecordMetadata,
    TopicDescription,
    __version__,
)
from ._types import Config
from .errors import (
    AuthenticationError,
    AuthorizationError,
    BrokerError,
    ClosedError,
    ConfigError,
    FencedError,
    KafkaError,
    KafkaTimeoutError,
    NetworkError,
    TransactionAbortableError,
    UnknownTopicError,
)

__all__ = [
    "AdminClient",
    "AuthenticationError",
    "AuthorizationError",
    "BrokerDescription",
    "BrokerError",
    "ClosedError",
    "ClusterDescription",
    "Config",
    "ConfigError",
    "Consumer",
    "ConsumerRecord",
    "Delivery",
    "FencedError",
    "KafkaError",
    "KafkaTimeoutError",
    "NetworkError",
    "NewTopic",
    "PartitionDescription",
    "Producer",
    "Record",
    "RecordMetadata",
    "TopicDescription",
    "TransactionAbortableError",
    "TransactionalProducer",
    "UnknownTopicError",
    "__version__",
]

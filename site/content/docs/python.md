+++
title = "Python"
description = "An asyncio Kafka client for Python without librdkafka: producer, transactions, consumer groups, admin and a fake broker, in one typed Rust-built wheel."
weight = 65

[extra]
slug_id = "python"
seo_title = "Python asyncio Kafka Client without librdkafka"
+++

`pip install krafka` gives Python an asyncio Apache Kafka client built on the
Rust crate, with no librdkafka and nothing else to install. `Producer`,
`TransactionalProducer`, `Consumer` and `AdminClient` take the usual Kafka
property names (`bootstrap.servers`, `group.id`, ...), every call is a
coroutine, and `krafka.testing.FakeBroker` runs a broker inside the test
process. The client runs on one Tokio runtime per process and holds the GIL
only to convert arguments and results, so the event loop never waits on Kafka.

```sh
pip install krafka
```

Wheels are abi3: one per platform serves CPython 3.11 and later on Linux (glibc and musl,
x86-64 and AArch64), macOS (Apple silicon) and Windows (x64 and ARM64). Nothing else
needs to be installed. They are built with the Zstd encoder, OIDC client credentials,
encrypted client keys, the platform's root certificates and the fake broker. Amazon MSK IAM
works with credentials from the `AWS_*` environment variables; discovery through the AWS SDK
chain is not in the wheel.

## Configuration

Every client takes a mapping of Kafka property names, the same keys a Java
`client.properties` file or librdkafka uses. Values may be `str`, `int`, `float` or `bool`.

```python
config = {
    "bootstrap.servers": "broker-1:9093,broker-2:9093",
    "security.protocol": "SASL_SSL",
    "sasl.mechanism": "SCRAM-SHA-512",
    "sasl.username": "billing",
    "sasl.password": os.environ["KAFKA_PASSWORD"],
    "linger.ms": 5,
}
```

The constructor runs every check the client runs when it starts, before anything
connects, including settings that must agree, such as `batch.size` and `buffer.memory`.
An unknown key raises `krafka.ConfigError` naming the closest supported one; a value of
another type raises `TypeError` naming the key. No error message and no `repr` contains
a configuration value.
One mapping can configure every client: each takes the keys of its role and skips the
others. The keys are listed in [Configuration](@/docs/configuration.md#kafka-properties).

Clients start with `async with` or `await client.start()` and stop with `close()`, which
flushes or commits what they owe within a timeout (30 seconds by default).
`prometheus_text()` on a producer or consumer renders its metrics in the Prometheus text
format.

## Producer

```python
async with krafka.Producer(config) as producer:
    metadata = await producer.send(
        "orders", b"payload", key=b"order-1", headers=[("trace-id", b"abc")]
    )
```

Keys and values take `bytes`, `bytearray` or `str` (encoded as UTF-8); a `None` value is a
tombstone. Headers are a mapping or a list of `(name, value)` pairs, which keeps duplicates in
order; a `None` header value is a null value. `partition` and `timestamp` (milliseconds) are
optional. The producer is idempotent by default.

`send` waits for the broker for each record. Two calls avoid that wait:

| Call | Returns | Use it for |
|---|---|---|
| `await producer.send(topic, value, ...)` | `RecordMetadata` | One record at a time. |
| `await producer.enqueue(topic, value, ...)` | `Delivery`, once queued | Pipelining: await each `Delivery` later. Records reach a partition in queue order. |
| `await producer.send_many(records)` | `list[RecordMetadata]` | Many `krafka.Record`s in one call. `return_exceptions=True` puts a failed record's error in its place, as `asyncio.gather` does. |
| `await producer.flush()` | `None` | Wait for everything queued. |

`enqueue` and awaiting an answered `Delivery` finish without a round trip through the event
loop when the record can be queued at once or the answer is already in.

## Consumer

```python
config = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "billing",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
}
async with krafka.Consumer(config, topics=["orders"]) as consumer:
    async for record in consumer:
        await handle(record)
        await consumer.commit()
```

| Call | Returns |
|---|---|
| `async for record in consumer` | One record at a time; ends when the consumer is closed. |
| `await consumer.getone()` | The next record, or `None` once closed. |
| `await consumer.poll(timeout=1.0)` | Up to `max.poll.records` records, or `[]` after `timeout` seconds. |
| `await consumer.commit()` | Commits the position after every record returned so far. |
| `await consumer.commit(records)` | Commits the position after the given records. |
| `await consumer.commit({("orders", 0): 42})` | Commits explicit next offsets. |
| `await consumer.subscribe(topics)`, `assign(topic, partitions)`, `seek(topic, partition, offset)` | Change what is read. `assign` is for a consumer without `group.id`. |

A record has `topic`, `partition`, `offset`, `leader_epoch`, `timestamp`, `timestamp_type`
(`"CreateTime"` or `"LogAppendTime"`), `key`, `value` and `headers`; `key` and `value` are
`None` for a null. With `enable.auto.commit` left at its default `true`,
offsets of returned records are committed in the background; set it to `false` and call
`commit()` after processing for at-least-once delivery. `close()` from another task ends an
`async for`.

## Transactions

```python
async with (
    krafka.Consumer(consumer_config, topics=["input"]) as consumer,
    krafka.TransactionalProducer(config, "orders-tx") as producer,
):
    records = await consumer.poll(timeout=1.0)
    async with producer.transaction():
        for record in records:
            await producer.send("output", transform(record.value))
        await producer.send_offsets(records, consumer)
```

`transaction()` commits when the block ends and aborts when it raises, cancellation
included, whether or not the block sent anything. Starting a `TransactionalProducer`
fences an earlier instance with the same id.
Set `isolation.level` to `read_committed` on consumers of the output.

## Admin

```python
async with krafka.AdminClient(config) as admin:
    await admin.create_topics([krafka.NewTopic("orders", partitions=3, replication_factor=3)])
    print(await admin.list_topics())
    description = await admin.describe_topic("orders")
    cluster = await admin.describe_cluster()
    await admin.delete_topics(["orders"])
```

A failed topic raises its error with the topic name first in the message; an existing topic
is `BrokerError` with `code == 36`. `describe_topic` and `describe_topics` raise
`UnknownTopicError` for a missing topic and never create it.

Pass `include_authorized_operations=True` to learn what the principal may do:

```python
topic = await admin.describe_topic("orders", include_authorized_operations=True)
if topic.authorized_operations is None:
    print("not reported")
elif "WRITE" in topic.authorized_operations:
    print("writable")
```

`authorized_operations` is a `frozenset` of Kafka operation names, or `None` when the
broker did not report them.

## Errors

Every error derives from `krafka.KafkaError`, which carries `retriable` (the same call may
succeed again), `fatal` (rebuild the client) and `code` (the broker's error code, if any).

| Exception | Also a | Raised for |
|---|---|---|
| `ConfigError` | `ValueError` | An unknown, unsupported or invalid setting. |
| `NetworkError` | `ConnectionError` | A refused or lost connection, or an identity provider that is down or answers 408, 429 or 5xx. |
| `KafkaTimeoutError` | `TimeoutError` | An operation or a delivery that ran out of time. |
| `AuthenticationError` | | Failed TLS or SASL authentication, or a credential the identity provider refused. |
| `AuthorizationError` | | An ACL denial. |
| `BrokerError` | | Any other broker error code. |
| `UnknownTopicError` | `BrokerError` | A missing topic or partition. |
| `ClosedError` | | A call on a closed client. |
| `FencedError` | | A newer transactional producer took over the id. |
| `TransactionAbortableError` | | A transaction that must be aborted; `code` is the broker's refusal, if one caused it. |

## Cancellation

Cancelling a call (`task.cancel()`, `asyncio.timeout`) drops the Rust future behind it, with
the guarantees of the Rust method:

| Call | When cancelled |
|---|---|
| `getone`, `async for`, `poll` | No record is lost; the next call returns it. |
| `enqueue` | Nothing was queued, or the record was queued exactly once and the call returned. |
| `send`, `send_many` | A record already queued is still delivered; only its acknowledgement is lost, so sending it again may write it twice. Put the timeout around awaiting a `Delivery` instead. |
| `commit` | May or may not have been applied; committing the same offsets again is safe. |
| `close` | The client is closed; the final commit or flush may not have happened. |

## Testing without Docker

`krafka.testing.FakeBroker` runs a Kafka cluster in the test process on loopback ports. It
serves produce, fetch, consumer groups, transactions and topic administration; logs are in
memory.

```python
import pytest

import krafka
from krafka.testing import FakeBroker


@pytest.fixture
async def broker():
    async with FakeBroker() as broker:
        broker.create_topic("orders", partitions=3)
        yield broker


async def test_order_is_published(broker: FakeBroker) -> None:
    async with krafka.Producer(broker.config) as producer:
        metadata = await producer.send("orders", b"payload")
    assert metadata.offset == 0
```

The fixture needs an asyncio test runner such as pytest-asyncio. `broker.config` is
`{"bootstrap.servers": ...}`; extend it with `group.id` and other keys. The fake broker is a
test double, outside semver, and its speed says nothing about a real cluster.

## Throughput

The call style matters more than any setting: `send` waits for the broker before the next
record, `enqueue` and `send_many` queue records back to back and let the producer batch them,
and `poll` hands over a batch per call. `python/bench.py` in the repository measures each
style:

```sh
cd python
maturin develop --release
python bench.py                          # against the in-process fake broker
python bench.py --bootstrap host:9092    # against a real cluster
```

## Coming from confluent-kafka or aiokafka

| confluent-kafka | aiokafka | krafka |
|---|---|---|
| `Producer(conf).produce(topic, value, callback=...)` | `await producer.send(topic, value)` | `await producer.enqueue(topic, value)` |
| `produce` then `flush()` | `await producer.send_and_wait(topic, value)` | `await producer.send(topic, value)` |
| `Consumer(conf).poll(1.0)` | `await consumer.getone()` | `await consumer.getone()` or `async for` |
| `consume(num_messages, timeout)` | `await consumer.getmany(timeout_ms=...)` | `await consumer.poll(timeout)` |
| `KafkaException` with `KafkaError` | `aiokafka.errors.KafkaError` | `krafka.KafkaError` subclasses |
| configuration dict | keyword arguments | configuration dict, the same keys |

## What the package does not cover

The share consumer, interceptors, rebalance listeners, custom partitioners and the rest of
the admin API are Rust-only. There is no blocking API: call the coroutines from
`asyncio.run`. Create clients after `os.fork()`, not before.

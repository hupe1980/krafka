# krafka

**krafka is an asyncio client for Apache Kafka 3.9+ and Redpanda.**
The [Rust client](https://crates.io/crates/krafka) handles Kafka I/O outside
the GIL. Use Python to produce records, run transactions, join classic or
KIP-848 groups and manage topics.

- **No C library to install.** One abi3 wheel per platform covers CPython 3.11 and later, with
  TLS (rustls), SASL PLAIN/SCRAM/OAUTHBEARER and every compression codec built in.
- **Typed.** The package ships type information; `mypy --strict` checks code that uses it.
- **Kafka's configuration names.** `bootstrap.servers`, `security.protocol`, `linger.ms` and
  the rest. The constructor checks every setting before anything connects: an unknown key
  raises `krafka.ConfigError` naming the closest one, as do settings that conflict, and no
  error or `repr` contains a configuration value.
- **Tests without Docker.** `krafka.testing.FakeBroker` speaks the Kafka protocol on a loopback
  port.

```sh
pip install krafka
```

## Produce

```python
import asyncio

import krafka


async def main() -> None:
    config = {"bootstrap.servers": "localhost:9092", "linger.ms": 5}
    async with krafka.Producer(config) as producer:
        metadata = await producer.send("orders", b"payload", key=b"order-1")
        print(metadata.partition, metadata.offset)

        # Many records, one call: queued in order, acknowledged together.
        records = [krafka.Record("orders", f"order {i}") for i in range(1000)]
        await producer.send_many(records)


asyncio.run(main())
```

`enqueue` returns once a record is queued and gives a `Delivery` to await later, for
pipelining without a round trip per record.

## Consume

```python
config = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "billing",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
}
async with krafka.Consumer(config, topics=["orders"]) as consumer:
    async for record in consumer:
        print(record.topic, record.partition, record.offset, record.value)
        await consumer.commit()
```

`await consumer.poll(timeout=1.0)` returns a batch instead. Records carry `key` and `value`
as `bytes` (or `None` for a null), `headers` as `(name, bytes | None)` pairs and `timestamp`
in milliseconds. A poll returns ready records while other brokers wait or
retry. A timeout leaves outstanding fetches available to the next poll.

Connecting discovers brokers. Topic listings scan the catalog without
caching every partition. Local patterns cache routes for matches only.

## Transactions

```python
async with krafka.TransactionalProducer(config, "orders-tx") as producer:
    async with producer.transaction():  # commits, or aborts if the block raises
        await producer.send("orders", b"payload")
        await producer.send_offsets({("input", 0): next_offset}, consumer)
```

## Admin

```python
async with krafka.AdminClient(config) as admin:
    await admin.create_topics([krafka.NewTopic("orders", partitions=3, replication_factor=3)])
    print(await admin.list_topics())
    print(await admin.describe_topic("orders"))  # never creates a missing topic
```

## Errors

Every error is a `krafka.KafkaError` with `retriable`, `fatal` and the broker's `code`.
`ConfigError` is also a `ValueError`, `NetworkError` a `ConnectionError` and
`KafkaTimeoutError` a `TimeoutError`.

## Testing

```python
from krafka.testing import FakeBroker

async with FakeBroker() as broker:
    broker.create_topic("orders", partitions=3)
    async with krafka.Producer(broker.config) as producer:
        await producer.send("orders", b"payload")
```

Documentation: <https://hupe1980.github.io/krafka/docs/python/> ·
Examples: <https://github.com/hupe1980/krafka/tree/main/python/examples>

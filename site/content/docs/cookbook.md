+++
title = "Cookbook"
description = "Task-oriented recipes for common Kafka application patterns."
weight = 15

[extra]
slug_id = "cookbook"
+++

The recipes use a connected `Kafka` handle and the clients built from it.
See [Getting Started](@/docs/getting-started.md) for setup.

## Recipes

- [Exactly-once consume-transform-produce](#exactly-once-consume-transform-produce)
- [At-least-once with manual commits](#at-least-once-with-manual-commits)
- [Process partitions concurrently and commit what finished](#process-partitions-concurrently-and-commit-what-finished)
- [Backpressure: stop reading when the sink stalls](#backpressure-stop-reading-when-the-sink-stalls)
- [Replay from a point in time](#replay-from-a-point-in-time)
- [Build an in-memory table from a compacted topic](#build-an-in-memory-table-from-a-compacted-topic)
- [Delete a key from a compacted topic](#delete-a-key-from-a-compacted-topic)
- [Use a schema registry](#use-a-schema-registry)
- [Route poison records to a dead-letter topic](#route-poison-records-to-a-dead-letter-topic)
- [Share one connection pool across clients](#share-one-connection-pool-across-clients)
- [Rotate TLS certificates without a restart](#rotate-tls-certificates-without-a-restart)
- [Export lag to Prometheus](#export-lag-to-prometheus)
- [Test without Docker](#test-without-docker)

---

## Exactly-once consume-transform-produce

The canonical Kafka pipeline: read from one topic, transform, write to another,
and have the whole thing be atomic. The offsets must be committed **inside** the
transaction — that is what makes the read and the write one unit.

```rust,compile
use krafka::consumer::{AutoOffsetReset, ConsumerRecord, IsolationLevel};
use krafka::producer::TopicPartitionOffset;
use std::time::Duration;

fn transform(record: &ConsumerRecord) -> bytes::Bytes {
    record.value.clone().unwrap_or_default()
}

let consumer = krafka::Kafka::builder("localhost:9092")
    .connect()
    .await?
    .consumer("transformer")
    .auto_offset_reset(AutoOffsetReset::Earliest)
    // Never read a record whose transaction has not committed, or the pipeline
    // propagates writes that were later rolled back.
    .isolation_level(IsolationLevel::ReadCommitted)
    // The transaction owns the offsets; an auto-commit racing it would commit
    // outside the transaction and break atomicity.
    .enable_auto_commit(false)
    .build()
    .await?;
consumer.subscribe(["orders"]).await?;

let producer = krafka::Kafka::builder("localhost:9092")
    .connect()
    .await?
    .producer()
    .build_transactional("orders-transformer-1")
    .await?;

loop {
    let records = consumer.poll(Duration::from_secs(1)).await?;
    if records.is_empty() {
        continue;
    }

    producer.begin()?;
    let mut offsets = Vec::new();
    for record in &records {
        let mut output = krafka::Record::new("orders-enriched", transform(record));
        output.key = record.key.clone();
        producer.send(output).await?;
        // Commit the offset of the NEXT record to consume.
        offsets.push(TopicPartitionOffset::new(&*record.topic, record.partition, record.offset + 1));
    }

    // Offsets go to the *group coordinator* as part of this transaction.
    let metadata = consumer.group_metadata().await
        .ok_or_else(|| krafka::KrafkaError::illegal_state("consumer is not in a group"))?;
    producer.send_offsets(&offsets, &metadata).await?;

    producer.commit().await?;
}
```

If `commit()` fails with an error for which `e.requires_abort()` is true, call
`abort()`. The consumer's position is already past the aborted records, so
rewind it to the group's committed offsets before the next poll; otherwise
those records are skipped:

```rust,compile
use krafka::producer::TransactionalProducer;

async fn abort_and_rewind(
    producer: &TransactionalProducer,
    consumer: &Consumer,
) -> krafka::Result<()> {
    producer.abort().await?;
    let assignment = consumer.assignment().await;
    let mut partitions = Vec::new();
    for (topic, ps) in &assignment {
        for &partition in ps {
            partitions.push((topic.as_str(), partition));
        }
    }
    for ((topic, partition), committed) in consumer.committed(&partitions).await? {
        consumer.seek(&topic, partition, committed.offset).await?;
    }
    Ok(())
}
```

A partition the group never committed is absent from `committed`; seek it to
the start offset your reset policy implies. When `e.is_fatal()` is true, build
a new producer. See [Transaction States](@/docs/producer.md#transaction-states).

Full example: [`examples/exactly_once.rs`](https://github.com/hupe1980/krafka/blob/main/examples/exactly_once.rs).

---

## At-least-once with manual commits

Commit only after the work is durable: process, *then* commit.

```rust,compile
use krafka::consumer::ConsumerRecord;

async fn write_to_database(record: &ConsumerRecord) -> krafka::Result<()> {
    Ok(())
}

let consumer = krafka::Kafka::builder("localhost:9092")
    .connect()
    .await?
    .consumer("billing")
    .enable_auto_commit(false)
    .build()
    .await?;
consumer.subscribe(["invoices"]).await?;

loop {
    let records = consumer.poll(Duration::from_secs(1)).await?;
    if records.is_empty() {
        continue;
    }

    for record in &records {
        write_to_database(record).await?;   // if this fails, we do not commit
    }

    consumer.commit().await?;
}
```

`commit()` acknowledges the records `poll()` actually returned — never the ones
krafka has read ahead into its buffer. A crash between `poll()` and `commit()`
re-delivers, which is the "at least" in at-least-once.

To checkpoint application state alongside the offset, use
[`commit_offsets`](@/docs/consumer.md#commit-with-metadata).

---

## Process partitions concurrently and commit what finished

Process each partition in order and the partitions in parallel, and commit
only records whose processing has finished. An
[`OffsetTracker`](@/docs/consumer.md#concurrent-processing) does the
bookkeeping: `track` a record when it arrives, call `done()` when its work
ends, and `commit()` sends, per partition, the offset after the last record of
the finished prefix.

```rust
use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use krafka::consumer::{Consumer, ConsumerRecord, InFlight, OffsetTracker};
use tokio::sync::mpsc;
use tokio::task::JoinSet;

/// Records a partition's worker may queue before reading pauses.
const QUEUE: usize = 64;

/// Process each partition in order and partitions in parallel. Commit, every
/// `commit_every`, only what finished. On `shutdown`, stop reading, let the
/// workers finish what they hold and commit it.
pub async fn run<H, F>(
    consumer: Arc<Consumer>,
    commit_every: Duration,
    shutdown: impl Future<Output = ()>,
    handle: H,
) -> krafka::Result<()>
where
    H: Fn(ConsumerRecord) -> F + Clone + Send + 'static,
    F: Future<Output = ()> + Send,
{
    let tracker = OffsetTracker::new(&consumer)?;
    let mut records = consumer.clone().into_stream();
    let mut workers: HashMap<_, mpsc::Sender<(ConsumerRecord, InFlight)>> = HashMap::new();
    let mut tasks = JoinSet::new();
    let mut commit = tokio::time::interval(commit_every);
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            () = &mut shutdown => break,
            _ = commit.tick() => tracker.commit().await?,
            record = records.next() => {
                let Some(record) = record else { break };
                let record = record?;
                let in_flight = tracker.track(&record);
                let worker = workers
                    .entry((record.topic.clone(), record.partition))
                    .or_insert_with(|| {
                        let (queue, mut work) = mpsc::channel::<(ConsumerRecord, InFlight)>(QUEUE);
                        let handle = handle.clone();
                        tasks.spawn(async move {
                            while let Some((record, in_flight)) = work.recv().await {
                                handle(record).await;
                                in_flight.done();
                            }
                        });
                        queue
                    });
                // Waits while this partition's worker is QUEUE records behind.
                let _ = worker.send((record, in_flight)).await;
            }
        }
    }
    drop(workers);
    while let Some(ended) = tasks.join_next().await {
        if let Err(panic) = ended {
            std::panic::resume_unwind(panic.into_panic());
        }
    }
    tracker.commit().await
}
```

Call it with the consumer and a handler:

```rust,ignore
let consumer = Arc::new(
    kafka.consumer("orders-service").enable_auto_commit(false).build().await?,
);
consumer.subscribe(["orders"]).await?;
run(consumer.clone(), Duration::from_secs(5), shutdown_signal(), |record| async move {
    store(record).await;
})
.await?;
consumer.close().await?;
```

- A record that is still being processed holds its partition's commit back.
  Records after it can finish, but they are committed only once it is done.
- When a partition is revoked or lost, its records' `done()` returns `false`
  and nothing more is committed for it. The next owner starts at the last
  commit, so records in flight are processed again (at-least-once).
- Reading waits while a partition's worker is 64 records behind. Keep 64 times
  the slowest record well under `max_poll_interval`.
- When order does not matter, spawn one task per record instead of one worker
  per partition. The tracker commits the same way.
- A handler that panics stops the pipeline. Its record is never marked done,
  so the restarted service processes it again.

The [runnable example](https://github.com/hupe1980/krafka/tree/main/examples/concurrent)
holds one record back, revokes the partition while it is in flight, and checks
that the commit stops before it and that the redelivered copy is committed:

```sh
cargo run --example concurrent --features test-broker
```

---

## Backpressure: stop reading when the sink stalls

`pause()` is the right tool, not sleeping or dropping records. It stops delivery
for the named partitions while the rest keep flowing, and the consumer stays
alive in its group — no rebalance.

```rust,compile
/// Your downstream: a channel, a connection pool, a write buffer.
struct Sink;
impl Sink {
    fn is_backed_up(&self) -> bool { false }
    fn has_drained(&self) -> bool { true }
}
let sink = Sink;

let assignment = consumer.assignment().await;

if sink.is_backed_up() {
    for (topic, partitions) in &assignment {
        consumer.pause(topic, partitions).await;
    }
}

// poll() still has to be called: it heartbeats and keeps the member alive.
// It just returns nothing for paused partitions.
let records = consumer.poll(Duration::from_secs(1)).await?;

if sink.has_drained() {
    for (topic, partitions) in &assignment {
        consumer.resume(topic, partitions).await;
    }
}
```

**Keep calling `poll()` while paused.** A consumer that stops polling for longer
than `max_poll_interval` is ejected from its group and its partitions are
reassigned.

Records already buffered for a paused partition are withheld, not discarded:
they are delivered on `resume()` without a re-fetch.

---

## Replay from a point in time

`seek_to_timestamp` resolves a wall-clock instant to an offset with `ListOffsets`
and repositions there.

```rust,compile
use std::time::{SystemTime, UNIX_EPOCH};

// One hour ago, in epoch milliseconds.
let since = (SystemTime::now() - Duration::from_secs(3600))
    .duration_since(UNIX_EPOCH)
    .unwrap_or_default()
    .as_millis() as i64;

// Assignment must exist before seeking — subscribe() is lazy, so poll once.
consumer.poll(Duration::from_secs(5)).await?;

for (topic, partitions) in &consumer.assignment().await {
    for &partition in partitions {
        consumer.seek_to_timestamp(topic, partition, since).await?;
    }
}
```

A seek discards anything already fetched for that partition, so the next
`poll()` returns data from the new position and the next commit reflects it.
A partition with no record that new fails with `KrafkaError::NoOffset`.
`seek_many()` repositions several partitions at once: all or none.

---

## Build an in-memory table from a compacted topic

`CompactedTopicConsumer` bundles a consumer, a key→value table and caught-up
detection.

```rust,compile
use krafka::consumer::CompactedTopicConsumer;

let mut table = CompactedTopicConsumer::from_consumer_builder(
    kafka.consumer_without_group(),
    "user-profiles",
)
.await?;

// Read from the beginning until every partition reaches its end offset.
table.scan(Duration::from_secs(1)).await?;

if let Some(profile) = table.table().get(b"user-123") {
    println!("{:?}", profile.value);
}

// Then keep it live.
loop {
    for change in table.poll(Duration::from_secs(1)).await? {
        println!("{:?} -> {:?}", change.key, change.new_value);
    }
}
```

Tombstones (null values) delete the key. On an actively written topic `scan()`
is best-effort rather than a bounded snapshot — see
[Compacted Topics](@/docs/consumer.md).

---

## Delete a key from a compacted topic

A record with a **null value** — a tombstone — retires a key from a
`cleanup.policy=compact` topic. Compaction removes every earlier record for the
key, then the tombstone itself after `delete.retention.ms`.

```rust,compile
use krafka::producer::Record;

producer
    .send(
        Record::tombstone("users", "user-42")
            .header("X-Reason", &b"gdpr-erasure"[..]),
    )
    .await?;

// Or, without building a record:
producer.send(krafka::Record::tombstone("users", "user-42")).await?;
```

`Some(b"")` is **not** a deletion — a zero-length value is ordinary data that
compaction preserves. Only `None` deletes. Details, including partition
co-location and serializer behaviour, are in
[Tombstones and Compacted Topics](@/docs/producer.md#tombstones-and-compacted-topics);
the read side is [Build an in-memory table from a compacted topic](#build-an-in-memory-table-from-a-compacted-topic).

---

## Use a schema registry

Use [schemreg](https://crates.io/crates/schemreg/0.11.0) 0.11.0 with its `avro`
feature, `serde` with `derive`, and `bytes` 1. The
[runnable example](https://github.com/hupe1980/krafka/tree/main/examples/schemreg)
uses an in-memory registry and krafka’s fake broker. It adapts the
[schemreg 0.11.0 example](https://github.com/hupe1980/schemreg/blob/v0.11.0/examples/krafka/src/main.rs)
and sends real records through `TypedProducer` in both framing modes.

```sh
cargo run --locked --manifest-path examples/schemreg/Cargo.toml
```

### Prepare the producer

Build an `AvroSchemaEncoder` with your registry and writer schema. Call
`encoder.prepare("orders", EncodeTarget::Value).await?` on that same
encoder before moving it into `AvroValue`. Prepare each subject you send to.
Resolution follows your registration policy. A cache miss in the synchronous
hook returns `SchemaRegError::NotCached` before the adapter maps it to
`Serialization`. Repeating a send alone cannot populate that cache.

Set `header: true` to put the ID in `__value_schema_id`, or `false` to
prefix the payload. This adapter is for **values**. For keys use
`EncodeTarget::Key` throughout.

```rust
use bytes::Bytes;
use krafka::{Headers, KrafkaError};
use krafka::serdes::Serializer;
use schemreg::{AvroSchemaDecoder, AvroSchemaEncoder, EncodeTarget, Result,
    SchemaRegError, SchemaRegistryClient, WireRecord};

#[derive(serde::Serialize, serde::Deserialize)]
struct Order { quantity: i32 }

struct AvroValue<C> {
    encoder: AvroSchemaEncoder<C>,
    header: bool,
}

impl<T: serde::Serialize, C: SchemaRegistryClient> Serializer<T> for AvroValue<C> {
    fn serialize(&self, topic: &str, headers: &mut Headers, value: &T) -> krafka::Result<Bytes> {
        let target = EncodeTarget::Value;
        if self.header {
            let frame = self
                .encoder
                .try_encode_ser_with_header(value, topic, target)
                .map_err(registry_error)?;
            headers.push((frame.header_name.into(), Some(frame.header_value)));
            Ok(frame.payload)
        } else {
            self.encoder
                .try_encode_ser(value, topic, target)
                .map_err(registry_error)
        }
    }
}

fn registry_error(error: SchemaRegError) -> KrafkaError {
    if error.is_retryable() {
        KrafkaError::network(std::io::Error::other(error))
    } else {
        KrafkaError::serialization(error.to_string())
    }
}

async fn decode_order<C: SchemaRegistryClient>(
    decoder: &AvroSchemaDecoder<C>,
    headers: &Headers,
    payload: Bytes,
) -> Result<Order> {
    let wire = WireRecord::from_headers(
        EncodeTarget::Value,
        payload,
        headers
            .iter()
            .filter_map(|(name, value)| Some((name, value.as_ref()?))),
    );
    decoder.decode_de(wire).await
}
```

For a connected `kafka` handle, a shared registry client and the Avro
schema string `SCHEMA`, prepare the subject before the first send.

```rust
use krafka::producer::TypedProducer;
use krafka::serdes::Utf8;

let encoder = AvroSchemaEncoder::builder()
    .registry(registry.clone())
    .schema(SCHEMA)
    .build()?;
encoder.prepare("orders", EncodeTarget::Value).await?;
let producer = TypedProducer::new(
    kafka.producer().build().await?,
    Utf8,
    AvroValue { encoder, header: true },
);
let order = Order { quantity: 3 };
let _ = producer.record("orders").key("id").value(&order).send().await?;
producer.close().await?;
```

### Decode a cold writer ID

With a byte consumer, decode after polling. Reuse the decoder so each
writer ID is fetched once while cached. Handle tombstones separately.

```rust
let decoder = AvroSchemaDecoder::new(registry.clone());
for record in consumer.poll(std::time::Duration::from_secs(1)).await? {
    let Some(payload) = record.value else { continue };
    let order = decode_order(&decoder, &record.headers, payload).await?;
    println!("quantity = {}", order.quantity);
}
```

Polling advances the byte consumer’s position before decoding. If you need
a decode failure to hold the position, use the async typed hook instead.
Keep `poll` if you prefer to decode after fetching a batch.

```rust
use krafka::serdes::TypedDeserializer;

struct Orders<C>(AvroSchemaDecoder<C>);

impl<C: SchemaRegistryClient> TypedDeserializer for Orders<C> {
    type Output = Order;

    async fn deserialize(
        &self,
        _: &str,
        headers: &Headers,
        payload: Bytes,
        _: bool,
    ) -> krafka::Result<Order> {
        decode_order(&self.0, headers, payload)
            .await
            .map_err(registry_error)
    }
}
```

Use `consumer.typed(Raw, Orders(AvroSchemaDecoder::new(registry)))` after
subscribing. The resulting [typed consumer](@/docs/consumer.md#typed-keys-and-values)
keeps byte keys. `WireRecord::from_headers` selects the last matching
non-null header from this iterator. Without one the decoder reads the
payload prefix. `decode_de` resolves unseen writer IDs asynchronously and
reuses cached schemas. Use `try_decode_de` only for cache-only decoding.
On `NotCached`, populate the cache before retrying.

If the registry is temporarily unavailable, the adapter preserves retry
classification. Check `is_retriable()` before deciding to
[skip a record](@/docs/errors.md#handling-poll-errors). Set a deadline
on registry requests and use bounded backoff. Stop on authorization or
configuration failures. This adapter can wrap several failures as
`Serialization`, so that variant alone cannot identify malformed input.

### Beyond schemas

A serializer is any `T -> Bytes` encoding, so the same hook covers envelope
encryption, an application-level compression scheme, or a bare `serde_json`
encoding.

---

## Route poison records to a dead-letter topic

When a consumed record cannot be processed, send it to a dead-letter topic
and keep consuming. `krafka::dlq::record_for` builds the record: it keeps the
key, value and headers and adds `__krafka.dlq.original.topic`,
`__krafka.dlq.original.partition`, `__krafka.dlq.original.offset` and
`__krafka.dlq.exception.message`, so a replay job can tell where it came from
and why it is here. The source partition index is not carried over, because
the dead-letter topic has its own partition count.

```rust,compile
use krafka::consumer::Consumer;
use krafka::producer::Producer;
use std::time::Duration;

// A *dedicated* producer, so dead-letter writes do not queue behind the
// application's own sends.
let dlq = krafka::Kafka::builder("localhost:9092")
    .connect()
    .await?
    .producer()
    .build()
    .await?;

for record in consumer.poll(Duration::from_secs(1)).await? {
    if let Err(error) = std::str::from_utf8(record.value.as_deref().unwrap_or_default()) {
        dlq.send(krafka::dlq::record_for("orders.DLQ", &record, &error))
            .await?;
    }
}
```

The producer itself has no dead-letter path: a failed `send()` returns its
error, and `send` takes the record by value, so clone it first to route it
elsewhere on failure. See
[Dead Letter Queue](@/docs/errors.md#dead-letter-queue).

---

## Share one connection pool across clients

A producer, a consumer and an admin client built from one `Kafka` handle share
one connection pool and one metadata cache.

```rust,compile
let kafka = krafka::Kafka::builder("localhost:9092").connect().await?;

let producer = kafka.producer().build().await?;
let consumer = kafka.consumer("g").build().await?;
let admin = kafka.admin();
```

A client's `close()` leaves the pool alone, so shutting one client down does
not tear out its siblings' connections. The pool closes when the handle and
every client built from it are gone.

---

## Rotate TLS certificates without a restart

`refresh_tls()` reloads the TLS material — files read again, a client identity
provider called — and atomically swaps the connector. Existing sessions keep
the connector they handshook with; every new connection uses the new material.

```rust,compile
use std::time::Duration;

let rotating = kafka.clone();
tokio::spawn(async move {
    let mut ticker = tokio::time::interval(Duration::from_secs(3600));
    loop {
        ticker.tick().await;
        if let Err(e) = rotating.refresh_tls().await {
            // On failure the old connector stays active.
            tracing::warn!("TLS reload failed: {e}");
        }
    }
});
```

The connection pool can also do this for you on a timer — see
[TLS certificate rotation](@/docs/authentication.md).

---

## Export lag to Prometheus

Every client's `metrics()` returns an owned snapshot, and `Kafka::metrics()`
sums the clients of a handle with the shared pool counted once. Render the sum
in the Prometheus text format:

```rust,compile
use krafka::Kafka;

fn scrape(kafka: &Kafka) -> String {
    kafka.metrics().prometheus_text()
}
```

Before alerting on the output:

- **Lag counts records read ahead into the buffer.** Fetched is not delivered,
  so the number reflects what the application still has to process.
- **Under `read_committed`, lag is measured against the last stable offset**,
  not the high watermark, so an open transaction does not hold a drained
  consumer at non-zero lag.

`consumer.lag()` additionally marks each partition `stale` when its watermarks
are old, so a lag value that is merely out of date is distinguishable from a
real one. See
[Metrics](@/docs/metrics.md).

---

## Test without Docker

The `test-broker` feature ships a real TCP listener speaking the real wire
protocol, with fault injection — including the full transaction protocol, so
exactly-once paths are testable in a unit test.

```rust,compile
use krafka::testing::{Control, FakeBroker};
use krafka::testing::ApiKey;

#[tokio::test]
async fn the_consumer_survives_a_coordinator_failover() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("events", 3);

    // Fail the next two heartbeats, then behave.
    broker.on_times(ApiKey::Heartbeat, 2, |_| {
        Control::Error(krafka::error::ErrorCode::NotCoordinator)
    });

    // ... assert the consumer recovers.
}
```

See [Testing](@/docs/testing.md) for the full hook and cluster-manipulation API.

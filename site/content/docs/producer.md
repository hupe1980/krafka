+++
title = "Producer"
description = "Produce to Kafka from Rust: acks, batching, compression, partitioning, idempotence, exactly-once transactions and two-phase commit."
weight = 30

[extra]
slug_id = "producer"
seo_title = "Kafka Producer in Rust: Idempotence and Exactly-Once"
+++

krafka's `Producer` is an async Kafka producer for Tokio, written in pure Rust.
It is idempotent by default (`acks=all`, no duplicates on retry), batches per
partition, compresses with gzip, Snappy, LZ4 or Zstd, and hashes keys with
murmur2 like the Java client. For exactly-once processing, build a
`TransactionalProducer` with `build_transactional(id)` and commit consumer
offsets with `send_offsets` (KIP-447).

## Basic Usage

```rust,compile
use krafka::producer::Producer;
use krafka::error::Result;

#[tokio::main]
async fn main() -> Result<()> {
    let producer = krafka::Kafka::builder("localhost:9092")
        .connect()
        .await?
        .producer()
        .build()
        .await?;

    // Simple send
    producer.send(krafka::Record::new("topic", "value")).await?;

    // Send with key (for partitioning)
    producer.send(krafka::Record::new("topic", "value").key("key")).await?;

    producer.close().await?;
    Ok(())
}
```

Security (TLS, SASL, AWS MSK IAM) is set once on the `Kafka` builder and applies
to every producer built from it — see the
[Authentication Guide](@/docs/authentication.md).

## Producer Configuration

### Acknowledgments

| `acks` | Waits for | Notes |
|---|---|---|
| `Acks::All` (default) | every in-sync replica | required by idempotence |
| `Acks::Leader` | the partition leader | needs `.idempotent(false)` |
| `Acks::None` | nothing | needs `.idempotent(false)`; no delivery confirmation and no quota feedback |

```rust,compile
use krafka::producer::{Producer, Acks};

let producer = krafka::Kafka::builder("localhost:9092")
    .connect()
    .await?
    .producer()
    .acks(Acks::Leader)
    .idempotent(false) // idempotence requires Acks::All
    .build()
    .await?;
```

With `Acks::None` the broker sends no response, so the producer never sees a
`throttle_time_ms` (KIP-219) and keeps writing at full rate until the broker
mutes the connection. Prefer `Acks::Leader` unless you measured the difference.

### Compression

```rust,compile
use krafka::producer::Producer;
use krafka::Compression;

let producer = krafka::Kafka::builder("localhost:9092")
    .connect()
    .await?
    .producer()
    .compression(Compression::Lz4)
    .build()
    .await?;
```

| Codec | Cargo feature | Speed | Ratio |
|-------|---------------|-------|-------|
| None (default) | — | — | 1:1 |
| Gzip | always on | slow | high |
| Snappy | always on | fast | good |
| LZ4 | always on | fastest | good |
| Zstd | `zstd` (encode only) | medium | high |

Encoding Zstd needs the `zstd` feature, which compiles libzstd (C);
selecting `Compression::Zstd` without it fails at `build()`. Every codec,
Zstd included, decodes in pure Rust in every build.

```sh
cargo add krafka --features zstd
```

#### Compression level

`Gzip` and `Zstd` accept a level; Snappy and LZ4 take none.

```rust,compile
let producer = krafka::Kafka::builder("localhost:9092")
    .connect()
    .await?
    .producer()
    .compression(Compression::Zstd)
    .compression_level(Some(1))
    .build()
    .await?;
```

| Codec | Range | Default |
|-------|-------|---------|
| Gzip | 0–9 | 6 |
| Zstd | what the linked libzstd reports — negative "fast" levels through 22 | 3 |
| Snappy, LZ4 | takes no level | — |

`build()` and `build_transactional` reject a level the codec does not take or
outside its range, including against per-topic codec overrides. Zstd levels
above about 9 cost much more CPU and are not reliably smaller.

### Batching

```rust,compile
use krafka::producer::Producer;
use std::time::Duration;

let producer = krafka::Kafka::builder("localhost:9092")
    .connect()
    .await?
    .producer()
    .batch_size(65536)                  // bytes per partition batch (default 16384, ≥ 1)
    .linger(Duration::from_millis(5))   // default 5 ms
    .max_request_size(1024 * 1024)      // default 100 MiB, ≥ batch_size
    .build()
    .await?;
```

Records are accumulated per partition. A batch is sent when it reaches
`batch_size`, when its `linger` window expires, when `flush()`, `close()` or a
transaction commit seals it, or — with `linger = 0` — as soon as the partition
has no batch in flight. `linger` bounds how long a batch may wait for more
records; it never turns batching off.

### One request per broker, one batch per partition

Each partition has exactly one batch in flight, sent in order, so a retry
cannot reorder a partition. Ready batches for all partitions a broker leads
travel in one Produce request (at most 5 in flight per broker), up to
`max_request_size`. A request that would exceed `max_request_size` fails
locally before any I/O.

### Memory Backpressure

```rust,compile
use krafka::producer::Producer;
use std::time::Duration;

let producer = krafka::Kafka::builder("localhost:9092")
    .connect()
    .await?
    .producer()
    .buffer_memory(64 * 1024 * 1024) // 64MB buffer limit
    .max_block(Duration::from_secs(30))
    .build()
    .await?;
```

| Option | Default | Description |
|--------|---------|-------------|
| `buffer_memory` | 32 MiB | Maximum total memory for buffering records; must be ≥ 1 |
| `max_block` | 60 s | Total time `send()`/`enqueue()` may wait: resolving the topic plus waiting for buffer memory |

A record holds its share of `buffer_memory` until it has an outcome; when the
budget is exhausted, `enqueue()` waits (Java `max.block.ms`). An `enqueue()`
future dropped while waiting queued nothing. A `send()` future dropped after
the record was queued does not cancel delivery — sending the record again may
write it twice.

### Submit a page with one admission deadline

For a finite page of changes, enqueue in order and keep each delivery handle.
The [runnable example](https://github.com/hupe1980/krafka/tree/main/examples/producer_page)
queues an update and a tombstone before an invalid topic stops admission.

```sh
cargo run --example producer_page --features test-broker
```

1. Cap the page (the example uses 1,024 records) and its bytes: the producer's
   buffer budget does not count records the caller still holds.
2. Pass one absolute deadline to the admission loop; each enqueue is also
   bounded by `max_block`. A synchronous interceptor can run past it.
3. Validate mandatory policy before enqueueing: an interceptor error is only
   logged.
4. Settle the accepted prefix even if admission stopped. `outcomes[i]` then
   belongs to input `i`, and the first unqueued index is `outcomes.len()`.
   Reconcile ambiguous deliveries by a durable ID before replaying.

Dropping the handles does not stop delivery; it only discards the results. A
page is not atomic: use a transaction when all updates must become visible
together.

## Flushing

`flush()` sends everything queued before the call without waiting for
`linger`, and returns when each of those records has its outcome:

```rust,compile
for i in 0..100 {
    producer.enqueue(krafka::producer::Record::new("topic", format!("v{i}"))).await?;
}
producer.flush().await?;
producer.close().await?;
```

It covers exactly the sends queued before it: a send queued afterwards neither
holds it up nor, by completing first, ends it early. It never blocks other
sends — partitions on healthy brokers keep flowing while a flush waits on a
slow one. It is cancel safe: dropping it stops the wait, not the sends.

## Tombstones and Compacted Topics

On a `cleanup.policy=compact` topic, a record with a **null value** is a
*tombstone*: it marks its key for deletion. A zero-length value is not null and
does not delete. Values are `Option<Bytes>` on both sides.

```rust,compile
use krafka::producer::Record;

// A tombstone needs a key: a null value on a keyless record deletes nothing.
producer
    .send(Record::tombstone("users", "user-42"))
    .await?;

// A zero-length value is NOT a tombstone — compaction keeps this record.
producer.send(krafka::Record::new("users", "").key("user-42")).await?;
```

`without_value()` turns an existing record into one, keeping its key and
headers; `value(..)` sets a value again. `is_tombstone()` reports whether a
record has a key and no value, using the same rule as
`ConsumerRecord::is_tombstone()`.

`TypedProducer` does not serialize a `None` value, so a typed tombstone stays
null. A tombstone must land in the same partition as the records it retires;
with the default partitioner the same key is enough.

### Null header values

`Headers` keeps the same distinction: each value is an `Option<Bytes>`, and a
key may repeat. `get`, `get_all` and `get_str` read them back.

```rust,compile
use krafka::producer::Record;

let record = Record::new("events", b"payload".to_vec())
    .header("X-Source", &b"api"[..])   // an ordinary header value
    .null_header("X-Flag");            // null, not zero-length
```

`headers(..)` replaces all headers at once, for example with ones copied
from a consumed record:

```rust,compile
use krafka::producer::Record;

let mut headers = krafka::Headers::new();
headers.append("X-Source", Some("api".into()));
let record = Record::new("events", b"payload".to_vec())
    .key("order-1")
    .headers(headers);
```

On the read side, `ConsumerRecord::is_tombstone()` classifies a record and
[`CompactedTable`](@/docs/consumer.md) applies the semantics — the key is
removed from the table and reported as a `TableChange` with `is_delete()`.

## Partitioning

### Default partitioning

- A keyed record goes to `murmur2(key) mod partitions`, the partition a Java
  producer picks. A leader outage never changes the divisor, so a keyed write
  waits for its partition to recover.
- Keyless records stick to one partition until at least `batch_size` bytes
  have been routed to it, then switch (KIP-794). They switch early when
  metadata marks the partition unavailable.
- A switch prefers a random partition without an unresolved batch, else the
  least loaded of a few drawn at random. A slow or stalled broker therefore
  gets few keyless records and does not fill `buffer_memory` for the healthy
  ones. While every broker keeps up, the spread is even.

For a spread that ignores load, use `partitioner(RoundRobinPartitioner::new())`.

```rust,compile
// Messages with the same key go to the same partition
producer.send(krafka::Record::new("topic", "event1").key("user-123")).await?;
producer.send(krafka::Record::new("topic", "event2").key("user-123")).await?;  // Same partition

// Keyless messages stay on one partition for about `batch_size` bytes
producer.send(krafka::Record::new("topic", "event")).await?;
```

### Rack-aware partitioning (KIP-1123)

With `client_rack` set and `partitioner_rack_aware(true)`, a keyless switch
chooses only partitions whose current leader is in the client's rack, the
least loaded first, which keeps produce traffic in one availability zone. When no partition of the topic
is led from that rack, keyless records spread over all routable partitions. Keyed
records always follow their key's hash.

```rust,compile
use krafka::producer::Producer;

let producer = krafka::Kafka::builder("localhost:9092")
    .connect()
    .await?
    .producer()
    .client_rack("eu-west-1a")
    .partitioner_rack_aware(true)
    .build()
    .await?;
```

Rack-aware partitioning without a `client_rack`, or together with a custom
partitioner, is a configuration error.

### Custom Partitioners

`RoundRobinPartitioner` ignores keys and spreads records evenly:

```rust,compile
use krafka::producer::{Producer, RoundRobinPartitioner};

let producer = krafka::Kafka::builder("localhost:9092")
    .connect()
    .await?
    .producer()
    .partitioner(RoundRobinPartitioner::new())
    .build()
    .await?;
```

A custom partitioner sees only topic, key and partition count. A partition it
returns outside `[0, partition_count)` fails the send with
`KrafkaError::Config` before the record is queued.

```rust,compile
use krafka::producer::Partitioner;
use krafka::PartitionId;

struct RegionPartitioner {
    region_to_partition: std::collections::HashMap<String, PartitionId>,
}

impl Partitioner for RegionPartitioner {
    fn partition(
        &self,
        topic: &str,
        key: Option<&[u8]>,
        partition_count: usize,
    ) -> PartitionId {
        if let Some(key) = key {
            if let Ok(region) = std::str::from_utf8(key) {
                if let Some(&partition) = self.region_to_partition.get(region) {
                    return partition % partition_count as i32;
                }
            }
        }
        // Fallback to first partition
        0
    }
}
```

## Metadata Topic Cache TTL

Topic metadata idle for longer than `metadata_topic_cache_ttl` (default
5 minutes, Java `metadata.max.idle.ms`) is evicted on the next partial
metadata refresh. An idle client has no eviction timer. Producing to a topic
or refreshing it resets its age. `None` disables eviction. Connecting loads
only the broker directory, so unrelated topics cost no cache space at startup.

```rust,compile
use krafka::producer::Producer;
use std::time::Duration;

let producer = krafka::Kafka::builder("localhost:9092")
    .metadata_topic_cache_ttl(Some(Duration::from_secs(600)))
    .connect()
    .await?
    .producer()
    .build()
    .await?;
```

## Topic Resolution

`send()` to a topic the cache does not hold fetches its metadata, retrying until it resolves or the [`max_block`](#memory-backpressure) budget expires.

A topic the cluster will not resolve within `max_block` fails with the broker's own reason:

```rust,compile
use krafka::error::{ErrorCode, KrafkaError};
use krafka::producer::Producer;

let producer = krafka::Kafka::builder("localhost:9092")
    .connect()
    .await?
    .producer()
    .build()
    .await?;

match producer.send(krafka::Record::new("maybe-missing", "v")).await {
    Ok(metadata) => println!("wrote to partition {}", metadata.partition),
    Err(KrafkaError::Broker { code: ErrorCode::TopicAuthorizationFailed, .. }) => {
        // The topic exists; this principal may not write to it.
    }
    Err(KrafkaError::Broker { code: ErrorCode::UnknownTopicOrPartition, .. }) => {
        // The cluster does not have this topic.
    }
    Err(e) => eprintln!("send failed: {e}"),
}
```

[`partitions_for`](https://docs.rs/krafka/latest/krafka/producer/struct.Producer.html#method.partitions_for) inspects a topic directly, fetching on a cache miss under the same budget:

```rust,compile
use krafka::producer::Producer;

let producer = krafka::Kafka::builder("localhost:9092")
    .connect()
    .await?
    .producer()
    .build()
    .await?;

for partition in producer.partitions_for("events").await? {
    println!("partition {} led by {}", partition.partition, partition.leader);
}
```

An explicit partition outside the topic's range is rejected by `send()`.

### Letting the broker create the topic

`allow_auto_create_topics` sets `allow.auto.create.topics` on the metadata requests the send path issues, so the broker creates a missing topic on demand:

```rust,compile
use krafka::producer::Producer;

let producer = krafka::Kafka::builder("localhost:9092")
    .allow_auto_create_topics(true)
    .connect()
    .await?
    .producer()
    .build()
    .await?;
```

The broker must also set `auto.create.topics.enable=true`. The flag is **off by default**, unlike the Java producer, so a misspelled topic fails instead of being created. It applies to the producers and consumers built from the `Kafka` handle. Admin lookups never create a topic.

## Error Handling

### Record Validation

An empty topic name, a topic name over 32,767 bytes, a key, value or header
over `i32::MAX` bytes, or more than 10,000 headers fails the send with
`KrafkaError::Protocol` before the record is queued.

### Retries and delivery timeout

Retriable failures (`NOT_LEADER_OR_FOLLOWER`, `NOT_ENOUGH_REPLICAS`, a timeout,
a lost connection) are retried with the batch's original sequence numbers, so
the broker de-duplicates a retry of a batch it already appended. Backoff starts
at `retry_backoff` (default 100 ms), doubles per attempt with ±20 % jitter,
and is capped at **1 s**. There is no retry count: `delivery_timeout` (Java
`delivery.timeout.ms`, default 120 s) bounds the time from a batch's creation
to its records' outcome, and every record resolves by then.

```rust,compile
use krafka::producer::Producer;
use std::time::Duration;

let producer = krafka::Kafka::builder("localhost:9092")
    .connect()
    .await?
    .producer()
    .retry_backoff(Duration::from_millis(100))
    .delivery_timeout(Duration::from_secs(120))
    .build()
    .await?;
```

It must be at least `linger + request_timeout`; a smaller value is a
configuration error, as in Java.

A record that times out fails with
`KrafkaError::DeliveryTimeout { possibly_written, .. }`. `possibly_written` is
`false` only when its batch never reached a connection, or every attempt that
did was answered with an error that proves it was not appended. A timeout, a
lost connection, `NOT_ENOUGH_REPLICAS_AFTER_APPEND` or `REQUEST_TIMED_OUT`
leave it `true`: the broker may hold the record, so resending it yourself may
duplicate it.

### Resending after a failure

When `send()` returns an error, retriable failures were already retried. A
resend is a decision about duplicates:

```rust,compile
use krafka::Record;
use krafka::error::KrafkaError;
use krafka::producer::Producer;

async fn send_once_more(producer: &Producer, record: Record) -> krafka::Result<()> {
    match producer.send(record.clone()).await {
        Ok(_) => Ok(()),
        // Never written: a resend cannot duplicate it.
        Err(KrafkaError::DeliveryTimeout { possibly_written: false, .. }) => {
            producer.send(record).await.map(|_| ())
        }
        // Possibly written: a resend may duplicate it. Keep the error, or
        // resend only if the consumer de-duplicates.
        Err(e) => Err(e),
    }
}
```

## Idempotence

The producer is idempotent by default (KIP-679): every batch carries
`(producer id, epoch, base sequence)`, unchanged across retries, so an
acknowledged record is written exactly once.

- A batch the broker refused, or that was never sent, wrote nothing: the next
  batch of its partition takes its sequences, and no other partition waits.
- A failed batch that may be in the log moves the producer to the next epoch
  (KIP-360) once nothing stamped under the old one is unresolved. That also
  fences a late write. On Redpanda, which can mistake a repeated sequence range
  of the next epoch for the earlier batch, it takes a new producer id instead.
- `OUT_OF_ORDER_SEQUENCE_NUMBER` (the broker lost an earlier batch) fails the
  batch with the non-fatal `KrafkaError::OutOfOrderSequence`, restarts the
  sequences the same way and increments the `data_loss_detected` metric.
- `UNKNOWN_PRODUCER_ID` after retention removed the producer's state does the
  same and resends; otherwise it is handled as an out-of-order sequence.
- `DUPLICATE_SEQUENCE_NUMBER` is success.
- A batch refused as too large is halved until each part fits. The parts keep
  their records' sequence numbers, so this works inside a transaction too.
  `MESSAGE_TOO_LARGE` reaches the caller only for a single record over the
  topic's `max.message.bytes`; the rest of its batch is written.

For exactly-once across producer restarts, use `TransactionalProducer`.
In-flight limits are fixed (one batch per partition, 5 requests per broker);
see [Performance](@/docs/performance.md) for tuning.

## Graceful Shutdown

`close()` refuses new sends, sends everything queued, waits for every record's
outcome and closes the interceptors. Calling `close()` more than once is a
no-op:

```rust,compile
use krafka::producer::Producer;

let producer = krafka::Kafka::builder("localhost:9092")
    .connect()
    .await?
    .producer()
    .build()
    .await?;

// ... send messages ...

producer.close().await?;
```

`close_with(CloseOptions::new().timeout(..))` bounds the wait; records still
without an outcome then fail with `KrafkaError::Closed`:

```rust,compile
use krafka::CloseOptions;
use std::time::Duration;

producer
    .close_with(CloseOptions::new().timeout(Duration::from_secs(10)))
    .await?;
```

A producer or `close()` future dropped early still delivers what is buffered
in the background, unobserved. Bound the wait with `close_with` instead.

## Transactional Producer

`TransactionalProducer` writes records across partitions and topics, and
consumer offsets, atomically: Kafka exactly-once semantics. Building it
registers the transactional id and fences any earlier instance with that id.

### Basic Usage

```rust,compile
use krafka::producer::TransactionalProducer;
use krafka::error::Result;

#[tokio::main]
async fn main() -> Result<()> {
    let producer = krafka::Kafka::builder("localhost:9092")
        .connect()
        .await?
        .producer()
        .build_transactional("my-unique-transaction-id")
        .await?;

    producer.begin()?;
    producer.send(krafka::Record::new("topic-a", "value1").key("key1")).await?;
    producer.send(krafka::Record::new("topic-b", "value2").key("key2")).await?;

    producer.commit().await?;

    Ok(())
}
```

### Configuration

Every `ProducerBuilder` setter applies to `build_transactional(id)` as well;
`transaction_timeout` and `two_phase_commit` take effect only there.

```rust,compile
use krafka::Compression;
use std::time::Duration;

let producer = kafka
    .producer()
    .transaction_timeout(Duration::from_secs(60)) // coordinator's deadline
    .delivery_timeout(Duration::from_secs(45)) // bound on one batch in flight
    .compression(Compression::Zstd)
    .compression_level(Some(1))
    .build_transactional("order-processor-1")
    .await?;
```

Two settings are **fixed** by the transactional protocol; `build_transactional`
rejects a builder that changed them:

| Setting | Fixed to |
|---|---|
| `acks` | `Acks::All` |
| `idempotent` | `true` |

`transaction_timeout` defaults to 60 s. Keep `delivery_timeout` at or below it:
a retrying batch holds the transaction open (blocking `read_committed`
consumers), and the coordinator aborts at `transaction_timeout` anyway.
`build_transactional` logs a warning when `delivery_timeout` is larger.

`commit()` flushes by itself. `flush()` mid-transaction surfaces send failures
early; it does not make records visible — only `commit()` does.

### Transaction Lifecycle

`build_transactional(id)` → `begin()` → `send()`/`enqueue()` → `commit()` or
`abort()` → … → `close()`.

```rust,compile
use krafka::producer::TransactionalProducer;

async fn do_work(producer: &TransactionalProducer) -> krafka::Result<()> {
    producer.send(krafka::Record::new("orders", "created")).await?;
    Ok(())
}

let producer = kafka.producer().build_transactional("orders-writer").await?;
producer.begin()?;

match do_work(&producer).await {
    Ok(()) => producer.commit().await?,
    Err(e) => {
        producer.abort().await?;
        return Err(e);
    }
}

producer.close().await?;
```

- **Commit drains.** A send belongs to the transaction once it is queued.
  `commit()` refuses new sends and `send_offsets` calls (`Committing` state),
  sends what is buffered, waits for every queued send and any in-flight
  `send_offsets`, then sends `EndTxn`.
- **A failed send fails the transaction.** If any send of the transaction
  failed, awaited or not, later sends and `commit()` return
  `KrafkaError::TransactionAbortable` carrying the first failure. Abort and
  start again; `broker_code()` says whether
  [repeating the same records](@/docs/errors.md#what-to-do-next) can help.
- **Abort drops buffered records.** `abort()` fails buffered records with
  `TransactionAbortable`, waits for those already on the wire, then sends
  `EndTxn(abort)`.
- **Nothing sent, nothing to end.** A transaction that wrote no request
  commits or aborts without `EndTxn`, as the Java client does; the
  coordinator would refuse to end a transaction it never saw. A request
  written but not answered counts as sent.
- **Offsets are those of `commit_offsets`.** `send_offsets` takes the same
  pairs as `Consumer::commit_offsets` and commits their leader epoch and
  metadata with the transaction.
- **Unfenceable group metadata is refused before sending.** `send_offsets`
  with metadata whose `is_fenceable()` is false (the consumer has not joined,
  or is rebalancing) returns `TransactionAbortable` and sends nothing; abort
  and retry once the consumer owns its partitions.
- **Commit outcome unknown.** If any `EndTxn(commit)` attempt went unanswered,
  the coordinator may have committed, and aborting could tear a later
  transaction ([KAFKA-17754](https://issues.apache.org/jira/browse/KAFKA-17754)).
  The producer enters `TransactionState::CommitUnknown`: `abort()` returns an
  error without sending anything, `close()` leaves the transaction to the
  coordinator, and `commit()` may be retried (it is idempotent). Under TV1 the
  producer also bumps its epoch before the next transaction, fencing a late
  `EndTxn`. A commit whose every attempt was answered with an error returns to
  `Open`, where aborting is safe.
- **Cancellation.** `commit()` and `abort()` are not cancel safe but leave a
  state to continue from: call the same method again. A `send_offsets()`
  dropped after it started makes the transaction abortable.

### Graceful Shutdown (Transactional)

`close()` refuses new sends, aborts an open transaction, leaves a
`CommitUnknown` or `Prepared` one to the coordinator, and closes the
interceptors. It is idempotent; later calls on the producer fail with
`KrafkaError::Closed`. `close_with(CloseOptions::new().timeout(..))` bounds it.

### Retries and fencing

Sends retry as on the plain producer, bounded by `delivery_timeout`. A batch
that fails for good makes the transaction abortable. The coordinator RPCs (`InitProducerId`, `AddPartitionsToTxn`,
`AddOffsetsToTxn`, `TxnOffsetCommit`, `EndTxn`) retry until `max_block`, with
the same backoff (from `retry_backoff`, capped at 1 s); there is no retry
count.

- On `NotCoordinator`, `CoordinatorNotAvailable`, `CoordinatorLoadInProgress`,
  a timeout or a lost connection, the cached coordinator is dropped and
  re-discovered before the next attempt.
- Fatal errors are never retried. A fenced producer (`ProducerFenced`,
  `InvalidProducerEpoch`, `TransactionCoordinatorFenced`) reports
  `KrafkaError::Fenced` and moves to `TransactionState::Fatal`.

### Transaction version

krafka negotiates one transaction protocol level for the cluster:

| Level | `transaction.version` | What changes |
|---|---|---|
| `TV1` | 0 or 1 | Classic. `AddPartitionsToTxn` per partition; the epoch bumps only on `InitProducerId` |
| `TV2` | 2 | KIP-890. Partitions register implicitly via `Produce`; the epoch bumps on every `EndTxn` |
| `TV3` | 3 | KIP-939. Everything TV2 does, plus the coordinator honours `enable2Pc` |

A level is used only when the finalized feature is set **and** every broker
serves the API versions it needs (`Produce`, `TxnOffsetCommit`, `EndTxn` for
TV2; `InitProducerId` v6 for TV3), so one lagging broker holds the cluster at
the lower level. `two_phase_commit(true)` below TV3 fails at
`build_transactional` with a message naming the feature level, API version and
ACL required.

### Timestamps

Each record keeps its own timestamp: `Record::timestamp`, or the send time
when unset.

```rust,compile
use krafka::producer::Record;

let record = Record::new("my-topic", b"value".to_vec()).timestamp(1700000000000);
producer.send(record).await?;
```

### Consume-Transform-Produce (Exactly-Once)

```rust,compile
use krafka::Record;
use krafka::consumer::{OffsetAndMetadata, TopicPartition};

let producer = kafka.producer().build_transactional("enricher-1").await?;
let records = consumer.poll(Duration::from_secs(1)).await?;

// Commit consumer offsets atomically with produce
producer.begin()?;

// Process records and produce output
let mut offsets = Vec::new();
for record in &records {
    let mut output = Record::new("output-topic", record.value.clone().unwrap_or_default());
    output.key = record.key.clone();
    producer.send(output).await?;
    // The offset after this record, with its leader epoch.
    offsets.push((record.topic_partition(), record.next_offset()));
}

// KIP-447: pass the consumer's live group metadata so the group coordinator
// can fence a zombie committer. Re-read it every transaction — the generation
// changes on every rebalance.
let Some(group_metadata) = consumer.group_metadata().await else {
    producer.abort().await?;
    return Ok(());
};
producer.send_offsets(offsets, &group_metadata).await?;

// Atomic commit of messages and offsets
producer.commit().await?;
```

After an abort, the consumer's position is already past the aborted records.
Seek each partition back to its committed offset (`consumer.committed(..)`)
before the next poll, or those records are skipped. See the
[Cookbook](@/docs/cookbook.md#exactly-once-consume-transform-produce).

### Transaction States

| State | Description |
|-------|-------------|
| `Uninitialized` | Before `build_transactional` registered the transactional id |
| `Initializing` | `build_transactional` is registering the transactional id |
| `Ready` | Ready to begin a new transaction |
| `Open` | A transaction accepts sends |
| `Committing` | `commit()` is running; sends are refused |
| `CommitUnknown` | A commit attempt went unanswered; only another commit is allowed |
| `Aborting` | `abort()` is running |
| `Prepared` | Prepared under two-phase commit; awaiting an external decision |
| `Fatal` | Unrecoverable error, producer must be recreated |

### Two-phase commit (KIP-939)

*Requires the `unstable-protocol` feature (`InitProducerId` v6), broker
`transaction.version` 3, and both `WRITE` and `TWO_PHASE_COMMIT` on the
transactional-id resource.*

Two-phase commit lets an external coordinator (a database, an XA manager)
own the commit decision while Kafka holds the transaction prepared, with no
broker timeout (`enable2Pc` on `InitProducerId`).

```rust,ignore
use krafka::producer::{PreparedTxnState, TransactionOutcome, TransactionalProducer};

let producer = krafka::Kafka::builder("localhost:9092")
    .connect()
    .await?
    .producer()
    .two_phase_commit(true)
    .build_transactional("orders-sink")
    .await?;

producer.begin()?;
producer.send(krafka::Record::new("orders", "...")).await?;

// Prepare: flush everything, then stop accepting records. Sends no request —
// the prepare *is* the flush, and the coordinator was already told to hold.
let prepared: PreparedTxnState = producer.prepare().await?;

// Store it in the SAME external transaction as the rest of your work.
db.execute("INSERT INTO kafka_prepared (id, state) VALUES ($1, $2)",
           &[&"orders-sink", &prepared.to_string()])?;
db.commit()?;

producer.commit().await?;
```

If the process dies between the prepare and the database commit, the
replacement compares what the coordinator holds with the stored state:

```rust,ignore
let producer = krafka::Kafka::builder("localhost:9092")
    .connect()
    .await?
    .producer()
    .two_phase_commit(true)
    .build_transactional("orders-sink")
    .await?;

// With two_phase_commit, build_transactional keeps what the previous
// incarnation left prepared instead of aborting it.
if let Some(_ongoing) = producer.prepared_transaction() {
    let stored: PreparedTxnState = db
        .query_one("SELECT state FROM kafka_prepared WHERE id = $1", &[&"orders-sink"])?
        .get::<_, String>(0)
        .parse()?;

    match producer.complete(stored).await? {
        // The stored state names the transaction still open: the prepare was
        // durably recorded, so the external side committed and this must match.
        TransactionOutcome::Committed => println!("recovered and committed"),
        // It names an older one: the prepare never got recorded, the external
        // side rolled back, and this must abort. A *normal* outcome of a crash
        // in the window, not an error.
        TransactionOutcome::Aborted => println!("recovered and aborted"),
    }
}
```

`PreparedTxnState` renders as `producer_id:epoch` through `Display` and parses
back through `FromStr`, so storing it needs no bespoke serialisation.

> **A prepared transaction with no stored state never times out** and blocks
> `read_committed` consumers on its partitions until an operator resolves it.
> Store the state durably before reporting the prepare as successful.

With `TxnOffsetCommit` v6 (Kafka 4.4+), `send_offsets` binds each input topic
to its UUID and retries only the unresolved partitions of a partial reply. If
the topic was recreated, abort and re-read the input.

## Typed keys and values

`TypedProducer<K, V>` serializes typed keys and values with a
`Serializer<K>` and a `Serializer<V>` before the record enters the producer.
`record(topic)` starts a record. Set its key, value, headers, partition and
timestamp, then call `send()` to wait for the acknowledgement or `enqueue()` to
pipeline, as on `Producer`.

```rust,compile
use krafka::producer::TypedProducer;
use krafka::serdes::{Json, Utf8};

#[derive(serde::Serialize)]
struct Order {
    id: u64,
    quantity: u32,
}

let producer = kafka.producer().build().await?;
let orders: TypedProducer<str, Order> = TypedProducer::new(producer, Utf8, Json::new());
orders
    .record("orders")
    .key("customer-7")
    .value(&Order { id: 1001, quantity: 3 })
    .header("trace-id", "4bf92f35")
    .send()
    .await?;
orders.close().await?;
```

krafka ships three codecs, each usable as a serializer and as a
[typed consumer's decoder](@/docs/consumer.md#typed-keys-and-values):

| Codec | Serializes | Decodes to |
|---|---|---|
| `Raw` | `Bytes`, `Vec<u8>`, `[u8]` | `Bytes`, unchanged |
| `Utf8` | `String`, `str` | `String`; invalid UTF-8 is an error |
| `Json<T>` | any `T: serde::Serialize` | `T: serde::de::DeserializeOwned` |

`NoKey` is the key serializer of a producer that never sends keys.

The key is serialized before the value; a serializer may append headers (a
schema ID, say) after the record's own. Interceptors see the encoded record. An
unset value is not serialized, so the record is a tombstone. A serializer error
fails the send with `KrafkaError::Serialization` before anything is queued.
`producer()` reaches the underlying producer for `flush` and `metrics`.

Implement `Serializer` for your own encoding; the
[Avro recipe](@/docs/cookbook.md#use-a-schema-registry) shows a schema
registry.

```rust,compile
use bytes::Bytes;
use krafka::Headers;
use krafka::producer::TypedProducer;
use krafka::serdes::{Serializer, Utf8};

/// Big-endian `u64`, tagged with a content type.
struct BigEndian;

impl Serializer<u64> for BigEndian {
    fn serialize(
        &self,
        _topic: &str,
        headers: &mut Headers,
        value: &u64,
    ) -> krafka::Result<Bytes> {
        headers.append("content-type", Some(Bytes::from_static(b"u64-be")));
        Ok(Bytes::copy_from_slice(&value.to_be_bytes()))
    }
}

let producer = kafka.producer().build().await?;
let counters: TypedProducer<str, u64> = TypedProducer::new(producer, Utf8, BigEndian);
counters.record("counters").key("page-views").value(&42).send().await?;
counters.close().await?;
```

## Producer Interceptors

`on_send` may modify a record before it is queued; `on_acknowledgement`
receives its outcome exactly once. A `RecordContext` carries state, such as a
span or a timer, from one hook to the other. See the
[Interceptors Guide](@/docs/interceptors.md).

```rust,compile
use krafka::interceptor::{InterceptorResult, ProducerInterceptor, RecordContext};
use krafka::Headers;
use krafka::producer::{Producer, Record, RecordMetadata};
use krafka::error::KrafkaError;

#[derive(Debug)]
struct AuditInterceptor;

impl ProducerInterceptor for AuditInterceptor {
    fn on_send(&self, record: &mut Record, _ctx: &mut RecordContext) -> InterceptorResult {
        // Add a tracing header to every record
        record.headers.append("x-trace-id", Some(bytes::Bytes::from_static(b"abc123")));
        Ok(())
    }

    fn on_acknowledgement(
        &self,
        topic: &str,
        partition: i32,
        result: Result<&RecordMetadata, &KrafkaError>,
        _headers: &Headers,
        _ctx: &mut RecordContext,
    ) -> InterceptorResult {
        match result {
            Ok(metadata) => println!("Sent to {topic}:{partition} at {}", metadata.offset),
            Err(err) => eprintln!("Send to {topic}:{partition} failed: {err}"),
        }
        Ok(())
    }
}

let producer = krafka::Kafka::builder("localhost:9092")
    .connect()
    .await?
    .producer()
    .interceptor(AuditInterceptor)
    .build()
    .await?;
```

## Failed sends and dead-letter topics

A send that fails returns its error to the caller; the producer does not
reroute records anywhere. `send` and `enqueue` take the record by value, so
clone it first if you want to write it somewhere else on failure. To
dead-letter a *consumed* record that cannot be processed, build the record with
`krafka::dlq::record_for` and send it with an ordinary producer — see
[Dead Letter Queue](@/docs/errors.md#dead-letter-queue).

## Metrics and telemetry

`producer.metrics()` returns a `Metrics` snapshot; `prometheus_text()` renders
it, with latencies as Prometheus histograms. `producer.health()` is a
snapshot for liveness and readiness probes. Each send is a `tracing` span. The producer pushes its
metrics to brokers that subscribe to them (KIP-714); `metrics_push(false)`
turns that off. See [Metrics](@/docs/metrics.md).

```rust,compile
let producer = kafka.producer().metrics_push(false).build().await?;
let snapshot = producer.metrics();
println!("{}", snapshot.prometheus_text());
let _health = producer.health();
```

## Next Steps

- [Consumer](@/docs/consumer.md): consumer groups and offsets
- [Configuration](@/docs/configuration.md): every producer option and default
- [Cookbook](@/docs/cookbook.md): exactly-once and dead-letter recipes

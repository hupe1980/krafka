+++
title = "Performance"
description = "What krafka optimises by default, which settings move throughput, and how to measure."
weight = 110

[extra]
slug_id = "performance"
+++

## Benchmarking

| Command | What it measures |
|---------|------------------|
| `just bench` | The criterion suite in `benches/`: varints, CRC32C, murmur2, record-batch encode/decode, compression, the partitioners, and the send and consume paths against `krafka::testing::FakeBroker` |
| `cargo bench --bench send_cpu --features test-broker` | Process CPU time per enqueued record, including the in-process broker, with and without an INFO log subscriber. `KRAFKA_SEND_CPU_COMPRESSION` (`none`, `gzip`, `snappy`, `lz4`, `zstd`) and `KRAFKA_SEND_CPU_BATCH_SIZE` (bytes) set the codec and `batch_size`; `zstd` needs `--features test-broker,zstd` |
| `just bench-baseline` | Saves the baseline for `bench-check` with a manifest; run it on a clean known-good commit |
| `just bench-check` | Compares `benches/send_path.rs` and `benches/consume_path.rs` against the baseline; fails when a gated measurement regresses by more than 10 % with a confidence interval excluding zero. It never overwrites the baseline |
| `just bench-calibrate` | Ten identical-build pairs and five runs with a planted 15 % slowdown, to decide which cases this host can gate |
| `just client-cost` | Scheduled sends, consumer replay and a delayed broker control on Unix |
| `just client-cost matrix` | 100 B and 16 KiB records, 1 and 32 partitions, balanced and skewed traffic, and LZ4 and Zstd at 16 KiB and 1 MiB requests |
| `just client-cost noise` | Ten adjacent pairs using the same executable to estimate local variability |

Run `bench-check` after changing the producer, codecs or consumer. Missing
cases, malformed estimates and stale comparisons fail the check. Criterion
includes the in-process broker, whose work and scheduling can vary across runs.
These are krafka-against-krafka regression numbers; none of them is a
throughput claim.

### The regression gate

Besides the single-record, concurrent and batched sends and the raw `poll`
and `recv` reads, the gate times the shapes production traffic has. Each
iteration sends or reads 4,096 JSON rows of about 130 bytes on default
settings:

| Shape | What varies |
|-------|-------------|
| `none` | Nothing: the uncompressed single-partition reference |
| `lz4`, `zstd` | The batch codec |
| `partitions_32`, `partitions_32_lz4` | Keyed records spread over 32 partitions, uncompressed and LZ4 |
| `headers_16` | 16 headers per record, 8-byte keys and 32-byte values |
| `tls` | Every connection through a rustls terminator on loopback |
| `typed` (consume) | `TypedConsumer::poll` decoding a 64-byte fixed-width row |
| `consume_subscriber/poll`, `/recv` | Both delivery modes with a `tracing_subscriber` fmt subscriber at INFO writing to a sink |

A shape checks what actually happened before it is timed: the codec bits of
every batch the broker stored, records on all 32 partitions, 16 headers on
every record, a TLS handshake for every connection, an installed subscriber.
A shape that fails its check aborts the run instead of producing a number.
Every `bench-baseline`, `bench-check` and `bench-calibrate` first builds
each shape with a planted misconfiguration (no codec, one partition, no
headers, plaintext, no subscriber) and stops unless every check refuses it.
The check also prints `recv` time per record relative to `poll` with the
subscriber installed; that ratio is information, not a verdict.

The gate needs the `zstd` feature for the Zstd encoder, so it compiles C;
the default build does not.

### Baselines

`bench-baseline` refuses a dirty tree and writes `gate-manifest.json` beside
the Criterion data: revision, toolchain, features, a hashed host fingerprint
and the case list. `bench-check` refuses to compare when:

- the baseline was recorded from a dirty tree;
- the baseline is the candidate's own revision and the candidate tree is clean;
- the case list, toolchain, feature set or host differs.

An edited working tree on the baseline's revision is a valid candidate. To
keep a baseline apart from `target/criterion`, set `CRITERION_HOME` for both
commands:

```sh
git switch --detach <known-good>
CRITERION_HOME=$PWD/target/gate-ref just bench-baseline
git switch -
CRITERION_HOME=$PWD/target/gate-ref just bench-check
```

### Calibrating a host

`just bench-calibrate` runs the gate eleven times on one build, comparing
each run with the one before it (ten pairs), then five times with a planted
15 % slowdown applied in a scratch copy. A case gates when no pair fails,
the median absolute change is at most 3 % and the largest at most 7 %, and
every planted run fails it. Other cases are listed in `DIAGNOSTIC` in
`xtask/bench_check.py`: `bench-check` prints their change and never fails on
them. Calibration writes every comparison and the load average to a JSONL
file under the target directory, and fails when its classification
disagrees with `DIAGNOSTIC`. A gate run takes about four minutes after the
build, a calibration about an hour.

Only an otherwise idle host gives usable numbers. With parallel builds
running, identical builds of these benches drift by tens of percent, every
case fails some identical-build pair, and a calibration admits nothing.
Check `uptime` before you start, and keep the baseline and the check close
together in time.

### Reading a client cost report

Run the command from a checkout with Cargo, Python 3 and `just`. It builds a
release executable and prints the path to a new JSONL file under the Cargo
target directory. Each line identifies the binary by SHA-256, records the
revision and dirty flag, and includes the settings and raw sample columns.
Keep the file with the exact source changes used for the build.

Each run starts two loopback fake brokers in one process and a single-threaded
client in another. Record values are JSON rows, built before measurement
starts. The client warms up with 64 records, then offers 500 at
5,000 records/s with up to 64 outstanding. The compressed cases send 16 KiB
records: one per request with a 16 KiB batch size, or 1 MiB batches with a
100 ms linger, where they offer 4,096 records so the p99 rests on enough
requests. Every case checks the codec bits of each stored batch and reports
records per stored batch. The skewed 32-partition case
routes 90% to partition zero. The last two runs offer 20,000 records/s with
and without a 20 ms delay on one broker. A failed tail control makes the
suite inconclusive. Inspect the raw samples before repeating it.

- **Queue** runs from the scheduled arrival until the client starts enqueueing.
  It includes timer resolution, scheduler delays and time waiting for a slot.
- **Enqueue** measures admission to the producer. **Latency** runs from the
  original schedule through observed acknowledgement, including both waits.
  Percentiles use nearest ranks. Achieved rate includes the final drain.
- **Client CPU** includes the workload driver and instrumentation. Heap counts
  measure allocator calls and requested live bytes. A signed delta can fall
  below zero when warmup buffers are released. These figures exclude broker
  CPU and do not measure resident memory.

The balanced single-partition runs replay the same log through raw poll and
recv, identity and copying transforms, typed decoding, and a simulated 20 ms
lookup. Cancellation restores buffered bytes. The seek case then rewinds
before replay. Every pass checks offsets and payloads. Treat a failed run as
invalid and check for background load before interpreting small differences.
For deployment capacity, repeat on representative hardware with real brokers.

## Coordination Traffic Has Its Own Connection

A broker reads one request per connection at a time, so a heartbeat written
behind a long-polling fetch on the same socket waits for that fetch. The
connection pool gives each group member its own **coordination connection** to
its coordinator, next to the data connection to the same broker. Group
heartbeats, `JoinGroup`, `SyncGroup`, `LeaveGroup`, `OffsetCommit`,
`OffsetFetch` and share-group heartbeats use it. Because it is the member's own,
another member's `JoinGroup`, which the broker holds for a whole rebalance,
never delays it, even when both members are clients of one `Kafka` handle.
Requests on each connection are written in submission order.

At the `max_connections` cap, coordination requests fall back to the data
connection; `krafka_coordination_fallbacks_total` (`coordination_fallbacks` in
the `connections` section of `metrics()`) counts them and the pool logs one
warning.

## Connection Model

krafka opens **one data connection per broker**, plus the coordination
connection to a coordinator. Request concurrency comes from pipelining rather
than from extra sockets: up to `max_in_flight_requests` requests are outstanding on a single
connection at any time, and responses are demultiplexed by correlation ID.

There is no connections-per-broker setting: per-partition ordering relies on a
partition's batches travelling over one socket in dispatch order.

If you need more parallelism to one broker, connect more `Kafka` handles:
each handle owns one pool, and every client built from a handle shares it.

#### Closing a shared pool

A client's `close()` shuts that client down and leaves the pool alone, so
siblings keep their connections and in-flight requests. The pool closes when
the last clone of the `Kafka` handle and the last client built from it are
dropped.

```rust,compile
let producer = kafka.producer().build().await?;
let consumer = kafka.consumer("g").build().await?;

producer.close().await?; // the consumer keeps working
consumer.close().await?;
```

Every client of a handle shares its network path: proxy, keepalive,
descriptor cap.

A connection attempt is bounded by `connect_timeout`, handshake included;
a broker that refuses is retried with per-address backoff from 50 ms to 1 s.

### Tuning the connection

`max_in_flight_requests` and the rest of the socket- and pool-level settings
are connection settings on the `Kafka` builder:

```rust,compile
use krafka::Kafka;
use std::time::Duration;

let kafka = Kafka::builder("localhost:9092")
    // Deeper pipelining on a high-latency link.
    .max_in_flight_requests(16)
    // …but remember the worst-case memory ceiling this implies:
    //   max_response_size × max_in_flight_requests (each frame is
    //   reserved once, at its declared size)
    // 16 × 100 MiB = 1.6 GiB. Lower one or the other on a memory-tight host.
    .max_response_size(32 * 1024 * 1024)
    // On a high bandwidth-delay-product link the socket buffer, not the
    // network, is the ceiling. `None` (the default) leaves the OS value.
    .socket_send_buffer(Some(4 * 1024 * 1024))
    .socket_receive_buffer(Some(4 * 1024 * 1024))
    // Match the broker's connections.max.idle.ms.
    .connections_max_idle(Some(Duration::from_secs(9 * 60)))
    // Bound file descriptors on a cluster whose broker count can jump.
    .max_connections(Some(64))
    .connect()
    .await?;
```

Two of these fail in non-obvious ways:

- **`max_response_size` too low permanently stalls a partition.** Kafka returns
  at least one complete record batch per partition *even when it exceeds
  `fetch.max.bytes`*. If a topic's `max.message.bytes` is above this ceiling,
  the client rejects the frame — and the same bytes come back on every retry.
  Keep it above the largest `max.message.bytes` you consume.
- **`tcp_keepalive` too high looks like a broker problem.** A stateful firewall
  or cloud load balancer that reaps idle flows produces a consumer that stops
  receiving after exactly N minutes, with nothing in the broker logs. Set the
  keepalive below the middlebox's idle timeout.

See [Configuration → Transport Configuration](@/docs/configuration.md) for the full
table.

## Buffers and Allocations

Measured by `tests/record_decode_allocations.rs`:

- **Consume decode**: 1000 uncompressed 100-byte records decode with one
  allocation (the record list, 0.89× the wire size). Keys, values and header
  keys and values are slices of the fetched response; a record kept alive
  keeps that response alive. A record's headers cost one allocation however
  many there are: 1000 records with 16 headers each take 1000 more
  allocations than the same records without headers.
- **Response frames**: a 16 MiB frame is read into one allocation of 1.01×
  the frame, reserved when its length prefix arrives.
- **Producer record pipeline**: `Record` key and value use `Bytes`, so
  batching clones the reference count instead of copying data. The encoded
  batch is copied into the request body, and the body into the request frame.
  A retry resends the encoded batch without encoding or compressing it again;
  a batch restamped after an epoch bump is encoded again. Splitting a batch
  the broker rejects as too large moves its records instead of copying them.

## Batch Optimization

### Producer Batching

The producer sends one Produce request per broker per wave, carrying the next
batch of every ready partition that broker leads, so writing to many partitions
of one broker costs one round trip, not one per partition. Configure batching:

```rust,compile
let producer = kafka
    .producer()
    .batch_size(64 * 1024) // 64 KiB batches
    .linger(Duration::from_millis(5)) // the default: wait up to 5 ms to fill a batch
    .build()
    .await?;
```

A partition has one batch on the wire at a time and at most 5 requests are in
flight per broker; see [Producer](@/docs/producer.md#one-request-per-broker-one-batch-per-partition).

### Consumer Fetch Optimization

The consumer automatically batches fetch requests by leader broker, and issues
every broker's fetch concurrently against one shared deadline — so a poll on an
N-broker cluster costs one round trip, not N:

```rust,compile
let consumer = kafka
    .consumer("my-group")
    .fetch_min_bytes(1024) // Wait for at least 1 KiB
    .fetch_max_bytes(1024 * 1024) // Max 1 MiB per fetch
    .fetch_max_wait(Duration::from_millis(100)) // Max broker wait
    .build()
    .await?;
```

### Read-ahead

A fetch response can carry `fetch_max_bytes` (50 MiB by default) while
`max_poll_records` (500) caps what one `poll()` may return. The consumer
decodes **`max_poll_records` + the receive buffer's free capacity**, parks
the surplus, and keeps the rest of the response as the bytes the broker sent:

```text
poll 1   fetch → decode 1000 → deliver 500, park 500
poll 2   buffer → deliver 500                        (no network)
poll 3   kept bytes → decode 1000 → deliver 500, park 500   (no network)
```

A partition is fetched again only once its response is used up, so nothing is
fetched twice and nothing is dropped; partitions that run dry meanwhile are
fetched without waiting for the others. The price is memory: a response stays
resident until the application has read through every partition in it. Lower
`fetch_max_bytes` or `max_partition_fetch_bytes` to bound that.

Read-ahead depth is `max_buffered_records` (default 500). Raise it to pipeline
deeper on high-throughput consumers; lower it to bound resident memory:

```rust,compile
let consumer = kafka
    .consumer("my-group")
    .max_poll_records(500)
    .max_buffered_records(Some(2000)) // read up to 4 polls ahead
    .build()
    .await?;
```

`recv()` and the streams read ahead by the same amount and hand the buffered
records out one at a time. While no group work is due, a buffered record is
returned without a fetch, group maintenance or a `poll` span, so a loop over
`recv()` does the per-poll work once per buffer, as a loop over `poll()` does.

Because the consumer reads ahead of delivery, its *fetch* position runs ahead of
its *delivered* position. Commits, `position()` and lag all follow the delivered
one, so a crash never acknowledges a record `poll()` did not return — see
[Position vs fetch position](@/docs/consumer.md#position-vs-fetch-position).

### Partition fairness

Both the broker's `fetch_max_bytes` accounting and the `max_poll_records` cap
consume partitions in request order, so a fixed order starves whatever sits at
the tail. krafka sorts the assigned partitions and rotates them by one position
per poll, so every partition takes its turn at the front.

### Batched Offset Resolution

When several partitions need offset resolution (after a rebalance, or on the
first poll), krafka groups them by leader broker and sends one `ListOffsets`
request per broker, so the cost is one round trip per broker, not per
partition.

A failed resolution backs off per partition, exponentially up to 30 s.

### Incremental Fetch Sessions (KIP-227)

When the broker supports Fetch v7 or later, krafka uses incremental fetch
sessions: after the first full request, a fetch names only the partitions that
changed or were removed. Sessions need no configuration; a session error
resets the session and the next fetch is a full one.

## Memory Backpressure

`buffer_memory` bounds the bytes the producer holds. When it is full,
`enqueue()` waits for queued records to resolve (Java's `max.block.ms`). `max_block` is one budget for the whole
call — resolving the topic, then waiting for memory:

```rust,compile
use krafka::producer::Producer;
use std::time::Duration;

let producer = krafka::Kafka::builder("localhost:9092")
    .connect()
    .await?
    .producer()
    .buffer_memory(32 * 1024 * 1024) // 32MB max buffer
    .max_block(Duration::from_secs(5))
    .build()
    .await?;
```

## Benchmarking Tips

1. **Use release builds**: `cargo build --release`
2. **Pre-warm connections**: Establish connections and fetch metadata before measuring
3. **Account for broker GC pauses**: the brokers run on the JVM
4. **Measure end-to-end latency**: Include network round trips
5. **Monitor broker metrics**: Check CPU, disk I/O, and network saturation

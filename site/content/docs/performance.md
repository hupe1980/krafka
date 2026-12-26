+++
title = "Performance"
description = "Tune krafka for throughput and latency: batching, linger, compression, fetch sizes, read-ahead, pipelining and memory bounds, and how to benchmark it."
weight = 110

[extra]
slug_id = "performance"
seo_title = "Kafka Performance Tuning in Rust"
+++

The producer defaults to 16 KiB batches and 5 ms linger. For more throughput,
raise `batch_size` and `linger` and enable compression. For lower write latency,
reduce `linger`. Bound memory with `buffer_memory`, `max_buffered_records`
and `fetch_max_bytes`.

## Producer batching

The producer sends one Produce request per broker per wave, carrying the next
batch of every ready partition that broker leads, so writing to many
partitions of one broker costs one round trip. A partition has one batch on
the wire at a time and at most 5 requests are in flight per broker; see
[Producer](@/docs/producer.md#one-request-per-broker-one-batch-per-partition).

```rust,compile
let producer = kafka
    .producer()
    .batch_size(64 * 1024) // 64 KiB batches (default 16 KiB)
    .linger(Duration::from_millis(5)) // the default: wait up to 5 ms to fill a batch
    .build()
    .await?;
```

### Memory backpressure

`buffer_memory` (default 32 MiB) bounds the bytes the producer holds. When it
is full, `enqueue()` waits for queued records to resolve. `max_block` (Java's
`max.block.ms`) is one budget for the whole call: resolving the topic, then
waiting for memory.

```rust,compile
use krafka::producer::Producer;
use std::time::Duration;

let producer = krafka::Kafka::builder("localhost:9092")
    .connect()
    .await?
    .producer()
    .buffer_memory(32 * 1024 * 1024)
    .max_block(Duration::from_secs(5))
    .build()
    .await?;
```

## Consumer fetching

For low latency, keep `fetch_min_bytes(1)`. One record can satisfy the
request, even while other brokers wait for data. Raising the threshold
allows larger batches. Lowering `fetch_max_wait` limits that batching delay
at the cost of more idle requests.

Budget for one response per active broker alongside the decoded buffer.
When a request omits a buffered partition on the same broker, the consumer
asks for an immediate response to keep that broker available.

```rust,compile
let consumer = kafka
    .consumer("my-group")
    .fetch_min_bytes(1024) // wait for at least 1 KiB (default 1 byte)
    .fetch_max_bytes(1024 * 1024) // at most 1 MiB per fetch (default 50 MiB)
    .fetch_max_wait(Duration::from_millis(100)) // broker wait (default 500 ms)
    .build()
    .await?;
```

### Read-ahead

A fetch response can carry `fetch_max_bytes` while `max_poll_records` (500)
caps one `poll()`. The consumer decodes `max_poll_records` plus the receive
buffer's free capacity, parks the surplus, and keeps the rest of the response
undecoded:

```text
poll 1   fetch → decode 1000 → deliver 500, park 500
poll 2   buffer → deliver 500                        (no network)
poll 3   kept bytes → decode 1000 → deliver 500, park 500   (no network)
```

A partition is fetched again only once its response is used up; partitions
that run dry meanwhile are fetched without waiting for the others. A response
stays resident until every partition in it has been read, so lower
`fetch_max_bytes` or `max_partition_fetch_bytes` to bound memory.

Read-ahead depth is `max_buffered_records` (default 500):

```rust,compile
let consumer = kafka
    .consumer("my-group")
    .max_poll_records(500)
    .max_buffered_records(Some(2000)) // read up to 4 polls ahead
    .build()
    .await?;
```

`recv()` and the streams read ahead by the same amount. While no group work is
due, a buffered record is returned without a fetch, group maintenance or a
`poll` span.

Commits, `position()` and lag follow the *delivered* position, not the fetch
position, so a crash never acknowledges a record `poll()` did not return; see
[Position vs fetch position](@/docs/consumer.md#position-vs-fetch-position).

### Fairness and offset resolution

- Assigned partitions are sorted and rotated by one position per poll, so no
  partition is starved at the tail of `fetch_max_bytes` or `max_poll_records`.
- Partitions needing an offset (after a rebalance, or on the first poll) are
  resolved with one `ListOffsets` per leader broker. A failed resolution backs
  off per partition, exponentially up to 30 s.

## Connections

Alongside the shared data connection, each consumer uses a private fetch
connection per active broker and each group member has a coordination
connection to its coordinator. Budget one shared socket per known broker
before sizing `max_connections` for private sockets. Without spare capacity,
fetches share the data connection and can delay writes to the same broker.
See [Architecture](@/docs/architecture.md#connections).
Concurrency comes from pipelining: up to `max_in_flight_requests` (default 10)
requests per connection. There is no connections-per-broker setting, because
per-partition ordering relies on one socket. For more parallelism to one
broker, use more `Kafka` handles; each owns one pool.

A client's `close()` leaves the shared pool alone. The pool closes when the
last clone of the `Kafka` handle and the last client built from it are
dropped:

```rust,compile
let producer = kafka.producer().build().await?;
let consumer = kafka.consumer("g").build().await?;

producer.close().await?; // the consumer keeps working
consumer.close().await?;
```

### Tuning the connection

```rust,compile
use krafka::Kafka;
use std::time::Duration;

let kafka = Kafka::builder("localhost:9092")
    // Deeper pipelining on a high-latency link.
    .max_in_flight_requests(16)
    // Worst-case memory is max_response_size × max_in_flight_requests:
    // 16 × 100 MiB (the default) = 1.6 GiB. Lower one or the other on a tight host.
    .max_response_size(32 * 1024 * 1024)
    // On a high bandwidth-delay link the socket buffer is the ceiling.
    // `None` (the default) leaves the OS value.
    .socket_send_buffer(Some(4 * 1024 * 1024))
    .socket_receive_buffer(Some(4 * 1024 * 1024))
    // Match the broker's connections.max.idle.ms (default 9 min).
    .connections_max_idle(Some(Duration::from_secs(9 * 60)))
    // Bound file descriptors on a cluster whose broker count can jump.
    .max_connections(Some(64))
    .connect()
    .await?;
```

Two settings fail in non-obvious ways:

- **`max_response_size` too low stalls a partition for good.** Kafka returns
  at least one complete batch per partition even above `fetch.max.bytes`; a
  batch over this ceiling is rejected on every retry. Keep it above the
  largest `max.message.bytes` you consume.
- **`tcp_keepalive` too high looks like a broker problem.** A firewall or load
  balancer that reaps idle flows produces a consumer that stops after exactly
  N minutes with nothing in the broker logs. Set keepalive below the
  middlebox's idle timeout.

The full list is in [Configuration](@/docs/configuration.md).

## Buffers and allocations

Measured by `tests/record_decode_allocations.rs`:

- **Consume decode.** 1000 uncompressed 100-byte records decode with one
  allocation (the record list, 0.89× the wire size). Keys, values and headers
  are slices of the fetched response, so a record kept alive keeps that
  response alive; copy what you retain long-term. A record's headers cost one
  allocation however many there are.
- **Response frames.** A 16 MiB frame is read into one allocation of 1.01×
  the frame, reserved when its length prefix arrives.
- **Header-first decoding.** Aborted transactional batches are skipped from
  the 61-byte batch header without decompressing them.
- **Produce.** `Record::new` takes `impl Into<Bytes>`, so a `Vec<u8>`,
  `String` or `Bytes` moves in without a copy; it is copied once into the
  batch, and the encoded batch into the request frame. A retry resends the
  encoded batch; a batch sent again under a new identity is encoded again.
  Splitting a batch the broker rejects as too large moves its records.

## Benchmarking

| Command | What it measures |
|---------|------------------|
| `just bench` | The criterion suite in `benches/`: varints, CRC32C, murmur2, record-batch encode/decode, every codec, the partitioners, and the send and consume paths against `krafka::testing::FakeBroker` |
| `cargo bench --bench send_cpu --features test-broker` | Process CPU time per enqueued record, with and without an INFO log subscriber. `KRAFKA_SEND_CPU_COMPRESSION` (`none`, `gzip`, `snappy`, `lz4`, `zstd`) and `KRAFKA_SEND_CPU_BATCH_SIZE` choose the shape; `zstd` needs `--features test-broker,zstd` |
| `just bench-baseline` | Records the baseline for `bench-check`; run it on a clean known-good commit |
| `just bench-check` | Compares `send_path` and `consume_path` against the baseline; fails on a regression above 10 % whose confidence interval excludes zero |
| `just bench-calibrate` | Decides which cases this host can gate (about an hour) |
| `just client-cost` | Scheduled sends, consumer replay and a delayed-broker control; writes a JSONL report |
| `just client-cost matrix` | 100 B and 16 KiB records, 1 and 32 partitions, balanced and skewed traffic, LZ4 and Zstd |
| `just client-cost noise` | Ten adjacent identical runs, to estimate local variability |

These are krafka-against-krafka regression numbers, not throughput claims: the
in-process broker shares the CPU. For capacity planning, measure on
representative hardware against real brokers, with release builds, warm
connections and metadata, and an eye on broker CPU, disk and network.

### The regression gate

Each gate iteration sends or reads 4,096 JSON rows of about 130 bytes on
default settings, besides single-record, concurrent and batched sends and raw
`poll`/`recv` reads:

| Shape | What varies |
|-------|-------------|
| `none` | Nothing: the uncompressed single-partition reference |
| `lz4`, `zstd` | The batch codec |
| `partitions_32`, `partitions_32_lz4` | Keyed records over 32 partitions |
| `headers_16` | 16 headers per record |
| `tls` | Every connection through a rustls terminator on loopback |
| `typed` (consume) | `TypedConsumer::poll` decoding a 64-byte row |
| `consume_subscriber/poll`, `/recv` | A `tracing_subscriber` fmt subscriber at INFO |

Each shape verifies itself before it is timed (codec bits of every stored
batch, records on all 32 partitions, 16 headers per record, a TLS handshake
per connection, an installed subscriber), and every run first proves the
checks reject a planted misconfiguration. The gate needs the `zstd` feature,
so it compiles C.

Baselines are written with a manifest (revision, toolchain, features, hashed
host fingerprint, case list). `bench-check` refuses a dirty baseline, a
baseline equal to a clean candidate's own revision, or any mismatch in cases,
toolchain, features or host. Keep a baseline apart with `CRITERION_HOME`:

```sh
git switch --detach <known-good>
CRITERION_HOME=$PWD/target/gate-ref just bench-baseline
git switch -
CRITERION_HOME=$PWD/target/gate-ref just bench-check
```

`bench-calibrate` runs the gate eleven times on one build (ten pairs), then
five times with a planted 15 % slowdown. A case gates when no pair fails, the
median change is at most 3 % and the largest at most 7 %, and every planted run
fails; others are listed in `DIAGNOSTIC` in `xtask/bench_check.py` and only
reported. Only an idle host gives usable numbers: check `uptime` first and run
baseline and check close together.

### Client cost reports

`just client-cost` builds a release binary and writes a JSONL file under the
target directory, one line per run with the binary's SHA-256, revision, dirty
flag, settings and raw samples. Each run starts two loopback fake brokers and
a single-threaded client in another process, warms up with 64 records, then
offers 500 records at 5,000 records/s with up to 64 outstanding. Compressed
cases send 16 KiB records, one per request or in 1 MiB batches with 100 ms
linger (4,096 records). The skewed case routes 90 % to partition zero; the
last two runs offer 20,000 records/s with and without a 20 ms delay on one
broker. A failed control makes the suite inconclusive.

| Column | Meaning |
|---|---|
| Queue | Scheduled arrival until enqueue starts: timer resolution, scheduling, waiting for a slot |
| Enqueue | Admission to the producer |
| Latency | Original schedule to acknowledgement; nearest-rank percentiles |
| Client CPU | Includes the driver and instrumentation; excludes broker CPU |
| Heap | Allocator calls and requested live bytes, not resident memory |

The balanced single-partition runs also replay the log through `poll`,
`recv`, identity and copying transforms, typed decoding and a simulated 20 ms
lookup, then a seek and replay; every pass checks offsets and payloads.

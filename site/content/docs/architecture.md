+++
title = "Architecture"
description = "How krafka is built: independent fetches, pipelined connections, a shared metadata cache, and no C library or unsafe code."
weight = 140

[extra]
slug_id = "architecture"
seo_title = "Architecture of a Pure-Rust Kafka Client"
+++

krafka is a Kafka client written in Rust on Tokio, with no librdkafka, no
OpenSSL and no `unsafe` code. A `Kafka` handle owns one connection pool and one
metadata cache; every producer, consumer and admin client built from it shares
them. Shared data connections carry writes and metadata requests. Consumers
use separate connections for long polls by default. Each group member has a
coordination connection and each producer runs one send-engine task.

## Design principles

| Principle | What it means |
|---|---|
| No C library | TLS is rustls; every codec decodes in Rust. The default build compiles C only for `aws-lc-rs`, the TLS backend; the `zstd` (encoding) feature adds more, and `rustls-no-provider` in place of the defaults compiles none. `just no-c` checks the graph |
| Tokio only | The connection loop, send engine, timers and idle evictor use Tokio directly; cancellation safety is reasoned about in Tokio's semantics |
| No unsafe code | `#![deny(unsafe_code)]` on the crate |
| Shared buffers | `bytes::Bytes` throughout; decoded records are slices of the fetched response |
| Hardened | Secrets zeroized on drop and redacted from `Debug`; constant-time comparison (`subtle`); PBKDF2 iteration count bounded; wire allocations capped; decompression capped at 128 MiB by default |

## Modules

Public modules are the API. `client`, `protocol`, `network`, `metadata` and
`telemetry` are private; their types reach users through re-exports at the
crate root (`Kafka`, `KafkaBuilder`, `Compression`, `TopicInfo`, …).

```
krafka/src/
├── client.rs          # Kafka handle and KafkaBuilder: the pool, the metadata cache, the role builders
├── protocol/          # (private) Kafka wire protocol
│   ├── primitives.rs  # Strings, arrays, varints, tagged fields
│   ├── record.rs      # Record batches and compression
│   ├── messages/      # One file per API's request/response types
│   ├── api.rs         # API keys, ApiVersions
│   ├── header.rs      # Request/response headers
│   └── codec.rs       # Framing
├── network/           # (private) Connections
│   ├── connection.rs  # One broker connection: request channel, I/O loop, correlation
│   ├── connector.rs   # TCP, SOCKS5, TLS and SASL setup
│   ├── happy_eyeballs.rs # RFC 8305 address racing
│   ├── secure.rs      # SASL handshake
│   ├── socks5.rs      # SOCKS5 proxy handshake
│   ├── transport.rs   # Socket options
│   └── pool.rs        # ConnectionPool, keyed by (address, ConnectionPurpose)
├── metadata.rs        # (private) ClusterMetadata: the cache and its single writer task
├── producer/          # Producer
│   ├── mod.rs         # Producer API, ProducerBuilder
│   ├── config.rs      # Producer configuration
│   ├── partitioner.rs # Built-in (KIP-794, KIP-1123) and custom partitioning
│   ├── accumulator.rs # Byte budget, admission, DeliveryHandle
│   ├── engine.rs      # The send engine: per-broker drain, deadlines, retries
│   ├── batch.rs       # Batches and their encoding
│   ├── identity.rs    # Producer id, epoch, sequence stamps, error classification
│   ├── gate.rs        # Transaction gate: state, pending sends, first failure
│   ├── transaction.rs # TransactionalProducer
│   ├── typed.rs       # TypedProducer and its record builder
│   ├── record.rs      # Record
│   └── retry.rs       # The retry backoff (capped at 1 s)
├── consumer/          # Consumer
│   ├── mod.rs         # Consumer API
│   ├── typed.rs       # TypedConsumer and guarded async decoding
│   ├── stream.rs      # ConsumerStream, borrowed or owned
│   ├── tracker.rs     # OffsetTracker: commit the finished prefix
│   ├── builder.rs     # ConsumerBuilder
│   ├── fetcher/       # Fetch planning, per-broker Fetch requests, decoding
│   ├── fetch_session.rs # KIP-227 fetch sessions
│   ├── group/         # Classic and KIP-848 group membership, heartbeats
│   ├── assignor/      # Range, RoundRobin, CooperativeSticky
│   ├── rebalance/     # Applying assignments, rebalance listeners
│   ├── offsets/       # Commit, reset, validation (KIP-320)
│   └── compacted.rs   # Compacted-topic table
├── share_consumer/    # KIP-932 share consumer
├── admin/             # AdminClient: one file per area, driver.rs routes and retries
├── auth/              # AuthConfig, TLS, SCRAM, OAUTHBEARER/OIDC, AWS MSK IAM
├── interceptor.rs     # Producer and consumer interceptors
├── serdes.rs          # Raw, Utf8 and Json codecs, serializers, byte transforms
├── dlq.rs             # Dead-letter record helper
├── error.rs           # KrafkaError
├── metrics.rs         # The Metrics snapshot and Prometheus text
├── telemetry/         # (private) KIP-714 reporter and OTLP encoding
├── testing/           # In-process fake broker (feature `test-broker`)
└── util.rs            # CRC, varints
```

## Shared transport: the `Kafka` handle

`Kafka::builder(..).connect()` creates one connection pool and one metadata
cache. Clients built from the same handle share both.

```rust,compile
// One pool + one metadata cache for the whole process.
let kafka = krafka::Kafka::builder("broker1:9092,broker2:9092")
    .connect()
    .await?;

let producer = kafka.producer().build().await?;
let consumer = kafka.consumer("g1").build().await?;
let admin = kafka.admin();
// All three clients share metadata and transport settings.
```

`connect()` also starts the idle-connection evictor and, when configured, the
OAUTHBEARER refresh task, shared by every client of the handle. A second
identity or a separate pool is a second handle.

## Connections

The pool keys connections by address, purpose and client slot.

| Connection | Count | Carries |
|---|---|---|
| Shared data | One per broker | Produce, Metadata, ListOffsets, admin requests, ShareFetch and coordinator discovery |
| Private data | One per consumer per broker it fetches from | Fetch long polls. Use the shared socket when the budget leaves no spare capacity |
| `Coordination` | One per group member, to its coordinator | `JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup`, KIP-848 and share heartbeats, `OffsetCommit`, `OffsetFetch` |

```
  ┌───────────────────────────────────────────────────────────────┐
  │             ConnectionPool  (address, purpose, member)        │
  │  ┌──────────────────┐  ┌──────────────────┐  ┌──────────────┐ │
  │  │ broker 1, Data   │  │ broker 2, Data   │  │ broker 2,    │ │
  │  │  in-flight ≤ N   │  │  in-flight ≤ N   │  │ Coordination │ │
  │  │  FIFO, one loop  │  │  FIFO, one loop  │  │  (heartbeats)│ │
  │  └──────────────────┘  └──────────────────┘  └──────────────┘ │
  └───────────────────────────────────────────────────────────────┘
```

- **Pipelining.** Each connection has one FIFO request
  channel drained by one I/O loop, with up to `max_in_flight_requests`
  outstanding; responses are matched by correlation ID. One data connection
  per broker keeps a partition's batches in dispatch order, as in the Java
  client.
- **Why a coordination connection per member.** A broker reads one request per
  connection at a time and parks a `JoinGroup` until the rebalance completes.
  Sharing a socket would let a long fetch or another member's `JoinGroup`
  delay heartbeats and commits. The connection closes when the member is
  dropped. At the `max_connections` cap a coordination request falls back to
  the data connection, counted in `Metrics::connections.coordination_fallbacks`.
- **Coordinator failover.** A transport error on the coordination connection
  makes the member find the coordinator again and keep its assignment. A
  classic member keeps its member ID and generation when the coordinator moves
  to another broker; a KIP-848 member keeps its ID and epoch. A coordinator
  that does not know the member answers `UNKNOWN_MEMBER_ID` or
  `ILLEGAL_GENERATION`, and the member rejoins.
- **Request timeout.** Starts when the request is written. The first timeout
  fails with `Timeout` and closes the connection; every other request pending
  on it fails with a retriable `Network` error, because responses arrive in
  order. The next request gets a new connection.
- **Cancellation.** A request whose future is dropped before it is written is
  never written. One already written is processed; its response is discarded
  and the connection stays usable.
- **Throttling (KIP-219).** A response with `throttle_time_ms > 0` mutes that
  connection (capped at five minutes). Waiting requests keep their full
  timeout, which starts at the write. A caller whose own deadline passes during
  the mute gets an error and its request is not sent. Other connections are
  unaffected.

### Connecting and reconnecting

- One connection attempt per lookup, bounded by `connect_timeout` (TCP, TLS,
  SASL and `ApiVersions` together). Concurrent callers share the attempt.
- After a failure the address is in reconnect backoff: 50 ms doubling to 1 s,
  20 % jitter (Java's `reconnect.backoff.ms` / `reconnect.backoff.max.ms`). A
  call inside the window fails at once with a retriable error. Success resets
  the backoff.
- Retrying is the caller's job, inside its deadline: the producer's
  `delivery_timeout`, the consumer's poll loop, an admin call's `timeout`.
- A connection past its SASL re-authentication point (KIP-368) is replaced on
  the next lookup; the old one closes after its pending requests. Replacing a
  dead or expired connection never counts against `max_connections`.

### Request flow

1. The connection negotiates the version within the client's `[MIN, MAX]` and
   the broker's advertised range (see [Protocol](@/docs/protocol.md)).
2. The request is encoded, given a correlation ID and queued, waiting if
   `max_in_flight_requests` are outstanding.
3. The I/O loop writes it; the request timeout starts.
4. Each response frame is read into one buffer and matched by correlation ID.
5. The caller decodes it for the same version; an unsupported version is a
   `KrafkaError::Protocol` error.

## Metadata

One writer task per `Kafka` handle owns the cluster view: brokers
(`id → host, port, rack`), topics (`topic → partitions`) and leaders
(`(topic, partition) → broker`). Readers load the current snapshot without
locking.

- Bootstrap sends an empty topic array to discover brokers, the controller
  and cluster ID. A null array requests every topic and is reserved for
  explicit enumeration, including client-side pattern matching. Listings
  return names. Only matching subscriptions need partition routes.
- The writer batches topic names separately from topic IDs. KIP-848 resolves
  missing assignment IDs through Metadata v12+ even for broker-side patterns.
  After successful discovery the first topic lookup can start immediately.
- Leader hints from Fetch and Produce responses (KIP-951) and rebootstraps go
  through the same writer, so no update overwrites one it did not see.
- Within one topic ID a cached leader epoch never goes backwards (KIP-320); a
  topic re-created under the same name takes the new partitions as they are.
- Every response replaces the broker map; a topic reported unknown leaves the
  cache. A broker no longer listed loses its data connection once idle.
- A partition without a known leader is a retriable `LEADER_NOT_AVAILABLE`; a
  send waits the election out inside `delivery_timeout`.
- Metadata negotiates v1–v13.

### Rebootstrap (KIP-899, KIP-1102, KIP-1242)

With the default `MetadataRecoveryStrategy::Rebootstrap`, the client drops its
cluster view and rediscovers it from the bootstrap servers when:

- no known broker is reachable;
- no metadata fetch has succeeded for the rebootstrap trigger (default 5 min);
- a broker returns `REBOOTSTRAP_REQUIRED` (error code 129) in Metadata v13+.

Open connections finish the requests they carry and close; the next request
dials again. Seed names are resolved at dial time, so brokers that moved to new
IPs are found. An in-flight metadata fetch is discarded. `update_seed_brokers()` replaces the seed list at runtime. With
`bootstrap_resolve_timeout` set, `connect` waits up to that long for any seed
name to resolve (KIP-909). A failed bootstrap names every address it tried.

**Misrouted connections (KIP-1242).** A connection to a broker learned from
metadata sends the cluster ID and node ID in `ApiVersions`; a seed dial sends
neither. A broker whose IDs differ answers `REBOOTSTRAP_REQUIRED`: the
connection closes before carrying any other request, the dial fails with a
retriable error, and the client rebootstraps at most once per second. The
first cluster ID learned stays the client's identity; metadata from another
cluster is refused with `INCONSISTENT_CLUSTER_ID`. With
`MetadataRecoveryStrategy::None` no IDs are sent.

## Producer

```
  send / enqueue                 engine task (one per producer)          brokers
       │                                   │                                │
  interceptors, validation                 │                                │
  partition (murmur2 / sticky by bytes)    │                                │
  reserve buffer_memory ──── record ─────► │ per-partition queues           │
       │                                   │ seal: batch_size, linger,      │
       │                                   │       flush, commit            │
       │                                   │ per broker: one Produce with   │
       │                                   │ the head batch of every ready  │
       │                                   │ partition (≤ 5 in flight,      │
       │                                   │ one batch per partition) ────► │
       │                                   │ ◄──────── per-partition answers│
  DeliveryHandle ◄──── outcome ─────────── │ ack / retry (same stamp) /     │
                                           │ split / fail                   │
```

The engine owns all send state (queues, producer identity, in-flight
requests) and polls its requests inline, so a producer runs one task however
many partitions it writes to. Each batch resolves by
`created + delivery_timeout`; a flush only seals batches and never blocks the
engine.

A keyed record goes where the Java client sends it, murmur2 of the key:

```rust,compile
use krafka::producer::murmur2;

fn partition_for(key: &[u8], partition_count: u32) -> i32 {
    ((murmur2(key) & 0x7fff_ffff) % partition_count) as i32
}
```

A keyless record sticks to one partition until `batch_size` bytes have gone to
it, then moves to a random partition without an unresolved batch, or the least
loaded of eight drawn (KIP-794).
With `partitioner_rack_aware`, only partitions led in `client_rack` are chosen
(KIP-1123).

## Consumer

Each consumer owns at most one Fetch task per broker across polls. Tasks
perform wire I/O independently. The poll loop collects ready responses,
checks positions and decodes records into `ConsumerRecord`s that slice the fetched
buffers. Surplus records stay buffered for the next poll (see
[Performance → Read-ahead](@/docs/performance.md#read-ahead)).

**Fetch sessions (KIP-227).** With Fetch v7+, a per-broker
`FetchSessionState` tracks the partitions registered in the broker's session.
Each fetch sends only partitions whose offset or `max_bytes` changed, plus
removed partitions in `forgotten_topics`, under the session ID and an
incrementing session epoch. When a seek or resume needs to replace a held
request, the consumer stops the old task, discards its private socket and
sends the full partition list at epoch zero with the previous session ID.
This lets the broker retire that session. `FetchSessionIdNotFound` or
`InvalidFetchSessionEpoch` resets the session and the next fetch is full. On
`unsubscribe()` and `close()`, each established session is closed with a
final-epoch fetch.

**Group membership.** The default `GroupProtocol::Auto` runs the KIP-848
consumer protocol where the coordinator serves it and the classic
`JoinGroup`/`SyncGroup`/`Heartbeat` protocol otherwise. See
[Consumer](@/docs/consumer.md).

## Errors

```rust
pub enum KrafkaError {
    Network(Arc<io::Error>),                // Connecting, I/O, unreachable broker
    Protocol { kind, message },             // Wire protocol errors; kind drives retry policy
    Broker { code: ErrorCode, message },    // Kafka error codes
    Auth { message, source },               // SASL, TLS certificate, OIDC endpoint
    Timeout { operation },                  // Operation timeouts
    DeliveryTimeout { possibly_written, message },
    Config { message },                     // Configuration errors
    Closed { message },                     // The client was closed
    Fenced { message },                     // Another producer took over
    TransactionAbortable { code, message }, // Abort the open transaction
    NoOffset { partitions },                // No offset and no reset policy
    UnknownTopic { topic },
    OutOfOrderSequence { code, topic, partition, message },
    IllegalState { message },               // Call not valid in this state
    // … and Compression, Serialization, RecordDeserialization, Wakeup
}
```

`is_retriable()`, `requires_abort()` and `is_fatal()` classify any error.
Retriable errors are transport failures and broker codes Kafka marks
retriable; the clients retry them inside their deadline, refreshing the leader
or coordinator first on `NOT_LEADER_OR_FOLLOWER`, `LEADER_NOT_AVAILABLE` or
`NOT_COORDINATOR`. See [Error Handling](@/docs/errors.md).

## Concurrency

`Producer`, `TransactionalProducer`, `Consumer`, `ShareConsumer` and
`AdminClient` are `Send + Sync` and can be shared across tasks. Shared state
sits behind locks, atomics (for flags such as closed) and `Arc` (for what
background tasks share with the client: the group coordinator with its
heartbeat task, the producer with its engine). Pool lookups take a read lock;
dials run in their own task with no lock held.

Hot-path functions (protocol primitives, headers, record encode and decode,
murmur2, CRC32C, the partitioners) are `#[inline]`; every `KrafkaError`
constructor is `#[cold]`. Buffer and allocation behaviour is measured in
[Performance](@/docs/performance.md#buffers-and-allocations); wire-level limits
are in [Protocol → Protocol safety](@/docs/protocol.md#protocol-safety).

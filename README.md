# 🦀 krafka

[![CI](https://github.com/hupe1980/krafka/actions/workflows/ci.yml/badge.svg)](https://github.com/hupe1980/krafka/actions/workflows/ci.yml)
[![Crates.io](https://img.shields.io/crates/v/krafka.svg)](https://crates.io/crates/krafka)
[![Documentation](https://docs.rs/krafka/badge.svg)](https://docs.rs/krafka)
[![MSRV](https://img.shields.io/badge/MSRV-1.95-blue.svg)](https://github.com/rust-lang/rust/releases/tag/1.95.0)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](LICENSE-MIT)

krafka is an async Apache Kafka client for Rust and Tokio. It supports Kafka
3.9+, transactions, consumer groups, share groups and cluster administration.
Protocol support is checked against
<!-- generated:kips:kafka-ref -->Apache Kafka 4.4.0<!-- /generated -->.

## 🚀 Quick start

From a checkout, run a complete round trip against the in-process test broker.
It needs no Docker, credentials or Kafka installation.

```sh
cargo run --locked --example fake_broker --features test-broker
```

Look for `received order 1001 created at offset 0, committed next offset 1`.
The [example](examples/fake_broker.rs) also drops an acknowledgement and
checks that the retried order appears only once. Keep `test-broker` in your
development dependencies.

### Connect to a real cluster

Start Kafka on `localhost:9092` and create the `orders` topic. In your application run

```sh
cargo add krafka
cargo add tokio --features full
```

```rust,compile
use krafka::{Kafka, Record};

let kafka = Kafka::builder("localhost:9092").connect().await?;
let producer = kafka.producer().build().await?;
producer.send(Record::new("orders", "hello").key("k")).await?;

let consumer = kafka.consumer("my-group")
    .auto_offset_reset(krafka::consumer::AutoOffsetReset::Earliest)
    .enable_auto_commit(false).build().await?;
consumer.subscribe(["orders"]).await?;
if let Some(rec) = consumer.recv().await? {
    println!("{rec:?}");
    consumer.commit().await?;
}
consumer.close().await?;
producer.close().await?;
```

`Kafka` holds every connection setting — bootstrap servers, client id, TLS and
SASL, transport, proxy, metadata — and one connection pool. Every client is
built from it and shares the pool: `kafka.producer()`, `kafka.consumer(group)`,
`kafka.consumer_without_group()`, `kafka.share_consumer(group)`,
`kafka.admin()`. A second pool is a second `Kafka`. Every client is
`Send + Sync` and ends with `close().await`.

## ✨ Why krafka

**Build dependencies.** The default build needs Rust and a C compiler for
`ring`. It links neither librdkafka nor OpenSSL.

**A broker response is untrusted input.** `unsafe_code`, `panic`, `unwrap` and
`expect` are denied crate-wide. A malformed frame surfaces as a `KrafkaError`,
and every allocation derived from a response is bounded by its declared count
and by the bytes actually available. Credential-bearing types do not derive
`Debug`.

**Acknowledged means written.** The idempotent producer is the default; a
sequence range is never reused, a batch whose outcome is unknown moves the
producer to the next epoch, and `DeliveryTimeout { possibly_written }` tells
you whether a timed-out record may be in the log. A transaction with a failed
send cannot commit. Per-partition order is structural: one send path, at most
five requests in flight per broker, and a retry cannot reorder a partition.

**Protocol currency is mechanical.** The API version table is diffed against
Kafka's message schemas (`just protocol-parity`). Each request negotiates a
compatible version through `ApiVersions`; Kafka 3.9+ needs no manual version
configuration.

**Your code is testable without Docker.** The `test-broker` feature ships an
in-process fake Kafka cluster with fault injection; see
[Testing](#-testing-against-a-fake-broker).

### What is in the box

| | |
|---|---|
| **Clients** | `Producer` (`send` waits, `enqueue` pipelines) and `TypedProducer<K, V>` · `TransactionalProducer` with KIP-447 offset commits and two-phase `prepare`/`complete` · `Consumer` and `TypedConsumer` (sync or async decoding), classic and KIP-848 groups, borrowed or `'static` streams, `OffsetTracker` for out-of-order commits · `ShareConsumer` (KIP-932 share groups) · `AdminClient` · `Raw`, `Utf8` and `Json<T>` codecs |
| **Security** | rustls TLS and mTLS from files or in-memory PEM, with certificate reload (KIP-1288) · SASL PLAIN, SCRAM-SHA-256/512, OAUTHBEARER · built-in OIDC provider (`client_credentials`, RFC 7523 client assertions, jwt-bearer grant) that rides out identity-provider outages · AWS MSK IAM · every mechanism composes with TLS through `with_tls` |
| **Observability** | `metrics()` on every client and on `Kafka` returns one `Metrics` snapshot; `prometheus_text()` renders it with latency histograms and capped per-partition lag · `health()` for liveness and readiness probes · spans through `tracing` on OpenTelemetry messaging conventions · KIP-714 client telemetry to brokers that subscribe · producer and consumer interceptors |
| **Transport** | Set once on the `Kafka` builder: TCP keepalive, response ceiling, in-flight cap, idle eviction, connection cap · a separate coordination connection per group member · KIP-227 incremental fetch sessions · SOCKS5 |
| **Testing** | `krafka::testing::FakeBroker`: real clients over a real or in-memory socket, fault injection per request, the full transaction protocol, both group protocols and share groups *(`test-broker`; unstable, outside semver)* |

> **Broker versions:** Apache Kafka **3.9+**. KIP-848 groups need 4.0, share
> groups 4.2. The [broker matrix](https://hupe1980.github.io/krafka/docs/protocol/#tested-broker-operations)
> shows measured operations by image and listener, including Redpanda.
> Run `just broker-record` to reproduce it with Docker. The
> [EKS Pod Identity check](https://hupe1980.github.io/krafka/docs/authentication/#eks-pod-identity)
> runs locally with the AWS SDK and a TLS fixture, without an AWS account.

## 📦 Cargo features

<!-- generated:kips:readme-features -->
| Feature | Default | What it adds |
|---|---|---|
| `zstd` | no | Producer-side Zstd compression. Requires a C compiler (via `zstd-sys`). |
| `aws-msk` | no | Amazon MSK IAM with AWS region discovery and cached credentials. Requires a C compiler and CMake (via `aws-lc-sys`). |
| `oauth-oidc` | no | OIDC client credentials via HTTP Basic, form secrets or RFC 7523 assertions, and the RFC 7523 jwt-bearer grant. |
| `native-tls-roots` | no | Platform root certificates for rustls. |
| `tls-encrypted-keys` | no | Passphrase-encrypted PKCS#8 client keys. |
| `unstable-protocol` | no | Unstable Kafka API versions. Outside semver. |
| `test-broker` | no | In-process fake Kafka cluster for tests. Outside semver. |
| `ring` | **yes** | rustls with `ring`. Requires a C compiler. |
| `rustls-aws-lc-rs` | no | rustls with `aws-lc-rs`. Offers post-quantum `X25519MLKEM768` first. Requires a C compiler and CMake (via `aws-lc-sys`). |
<!-- /generated -->

Every build reads Zstd, gzip, Snappy and LZ4 records. Enable `zstd` only
to write Zstd records. Share groups, SOCKS5 and KIP-714 telemetry are built in.

With both TLS backends enabled, `aws-lc-rs` takes precedence. A process-default
rustls provider overrides either backend.
`default-features = false` also drops `ring`, so name a backend:

```sh
cargo add krafka --no-default-features --features rustls-aws-lc-rs
```

## 📤 Producer

```rust,compile
use krafka::{Kafka, Record};

let kafka = Kafka::builder("localhost:9092").client_id("my-producer").connect().await?;
let producer = kafka.producer().build().await?;

// `send` waits for the acknowledgement.
let meta = producer
    .send(Record::new("my-topic", "Hello, Kafka!").key("key").header("trace", "abc"))
    .await?;
println!("partition {} offset {}", meta.partition, meta.offset);

// `enqueue` returns once the record is buffered; the handle resolves to the
// acknowledgement. Produce order is enqueue order.
let ack = producer.enqueue(Record::new("my-topic", "pipelined")).await?;
ack.await?;

// A null value is a tombstone.
producer.send(Record::tombstone("my-topic", "key")).await?;
producer.close().await?;
```

## 📥 Consumer

```rust,compile
use krafka::Kafka;
use krafka::consumer::AutoOffsetReset;

let kafka = Kafka::builder("localhost:9092").connect().await?;
let consumer = kafka
    .consumer("my-group")
    .auto_offset_reset(AutoOffsetReset::Earliest) // default: Latest, only new records
    .enable_auto_commit(false) // default: on, commits records before they are processed
    .build()
    .await?;
consumer.subscribe(["my-topic"]).await?;

// `None` means the consumer was closed.
while let Some(record) = consumer.recv().await? {
    println!("{}/{}@{}: {:?}", record.topic, record.partition, record.offset, record.value_str());
    consumer.commit().await?;
}
```

Decode with a codec and process concurrently. `into_stream()` moves into a
task, and the `OffsetTracker` commits only records whose work has finished:

```rust,compile
use futures::StreamExt;
use krafka::consumer::OffsetTracker;
use krafka::serdes::{Json, Raw};
use std::sync::Arc;

#[derive(serde::Deserialize)]
struct Order { id: u64 }

let consumer = kafka.consumer("orders-service").enable_auto_commit(false).build().await?;
consumer.subscribe(["orders"]).await?;
let tracker = OffsetTracker::new(&consumer)?;
let orders = Arc::new(consumer.typed(Raw, Json::<Order>::new()));
let mut records = orders.clone().into_stream();
let mut commit = tokio::time::interval(std::time::Duration::from_secs(5));
loop {
    tokio::select! {
        _ = commit.tick() => tracker.commit().await?,
        record = records.next() => {
            let Some(record) = record else { break };
            let record = record?;
            let in_flight = tracker.track(&record);
            tokio::spawn(async move {
                if let Some(order) = record.value { println!("order {}", order.id); }
                in_flight.done();
            });
        }
    }
}
```

A decode error leaves the record in place for a retry. The
[cookbook](https://hupe1980.github.io/krafka/docs/cookbook/#process-partitions-concurrently-and-commit-what-finished)
keeps partitions in order and shuts down cleanly. The
[Avro example](examples/schemreg/) pairs typed decoding with `TypedProducer`
and schemreg 0.11.0.

`poll(timeout)` returns a batch. A partition's position is the next record to
hand out; `commit()` commits the positions, `commit_offsets(offsets)` the
offsets you choose, and `lag()` reports position, watermarks and lag per
partition. The default `GroupProtocol::Auto` runs the KIP-848 consumer
protocol where the group coordinator serves it (Kafka 4.0+) and the classic
protocol on 3.9, so one configuration fits both; `consumer.group_protocol()`
reports the choice. A live classic group converts online as its members
restart. Classic assignors are `Range`, `RoundRobin` and `CooperativeSticky`.

## 🔁 Transactions

```rust,compile
use krafka::{Kafka, Record};

let kafka = Kafka::builder("localhost:9092").connect().await?;
// Registers the transactional id, fencing an earlier instance with the same id.
let producer = kafka.producer().build_transactional("my-transaction").await?;

producer.begin()?;
producer.send(Record::new("topic-a", "value1").key("key")).await?;
producer.send(Record::new("topic-b", "value2").key("key")).await?;
if let Err(e) = producer.commit().await {
    if e.requires_abort() {
        producer.abort().await?;
    }
}
producer.close().await?;
```

For consume-transform-produce, `send_offsets(&offsets, &group_metadata)` adds
the consumer's offsets to the transaction. Read `consumer.group_metadata()`
for every transaction: the generation it carries is what lets the coordinator
fence a zombie. See [`examples/exactly_once.rs`](examples/exactly_once.rs).

## 🛠️ Admin client

```rust,compile
use krafka::Kafka;
use krafka::admin::{CreateTopicsOptions, ListTopicsOptions, NewTopic};

let kafka = Kafka::builder("localhost:9092").connect().await?;
let admin = kafka.admin();

let topic = NewTopic::new("new-topic", 6, 3)?.with_config("retention.ms", "604800000");
// One result per topic.
for (name, result) in admin.create_topics([topic], CreateTopicsOptions::default()).await? {
    if let Err(e) = result {
        eprintln!("{name}: {e}");
    }
}
println!("{:?}", admin.list_topics(ListTopicsOptions::default()).await?);
admin.close().await?;
```

Every operation takes an `*Options` struct with a `timeout`; multi-item
operations return one `Result` per item.

## 🔐 Authentication

Configure authentication once on the Kafka handle.

```rust,compile
use krafka::Kafka;
use krafka::auth::{AuthConfig, TlsConfig};

// SASL_SSL with SCRAM-SHA-512.
let kafka = Kafka::builder("broker:9093")
    .security(AuthConfig::sasl_scram_sha512("username", "password").with_tls(TlsConfig::new()))
    .connect()
    .await?;
```

- **Amazon MSK IAM** — Enable `aws-msk` and use `AuthConfig::aws_msk_iam_auto()`
  for SDK region discovery and [credential renewal](https://hupe1980.github.io/krafka/docs/authentication/#from-the-aws-sdk-default-chain).
- **OAuth and OIDC** — Enable `oauth-oidc` for client credentials. Use
  [a shared token cache](https://hupe1980.github.io/krafka/docs/authentication/#sharing-a-bearer-token)
  when Kafka and an HTTP service accept the same token.

Certificates rotate with `kafka.refresh_tls().await?` or on a timer with
`tls_reload_interval`; a reload that fails keeps the previous material.
Recipes for Azure Event Hubs, Google Managed Kafka, Amazon MSK and Confluent
Cloud are in [Cloud Platforms](https://hupe1980.github.io/krafka/docs/cloud/).

## 📈 Observability

To investigate a stall, compare `snapshot.producer.admission` with
`snapshot.producer.producing`, or `snapshot.consumer.fetching` with
`snapshot.consumer.decoding`. Each reports active work and continuous busy
time. Enable `krafka::network=debug` to see which broker handled a request.

```rust,compile
use krafka::Kafka;

let kafka = Kafka::builder("localhost:9092").connect().await?;
let producer = kafka.producer().build().await?;

// One owned snapshot per client; `kafka.metrics()` sums the handle's clients.
let snapshot = producer.metrics();
println!("{}", snapshot.prometheus_text());
```

- **Metrics.** Producer, consumer and connection counters, latencies as
  count/sum/max, Prometheus series named `krafka_*` with a `client_id` label.
- **Spans.** `send` (at `DEBUG`, one per record), `poll`, `commit` and
  `rebalance` (at `INFO`) spans through `tracing`, on OpenTelemetry messaging
  semantic conventions `krafka::OTEL_SEMCONV_VERSION`.
  Record keys and values are never recorded. krafka depends on no
  OpenTelemetry crate; bridge `tracing` in the application.
- **KIP-714.** Producers and consumers push their metrics to brokers whose
  operator subscribed to them, like Java's `enable.metrics.push`;
  `metrics_push(false)` on the role builder turns it off. The admin client
  pushes only when `metrics_push(true)` is set.

## 🧪 Testing against a fake broker

With the `test-broker` feature, `krafka::testing::FakeBroker` is an
in-process Kafka cluster that real clients talk to. Inject a fault per request,
move leaders, crash brokers, and assert what the client sent:

```rust,compile
use krafka::error::ErrorCode;
use krafka::testing::{ApiKey, Control, FakeBroker};
use krafka::Kafka;

let broker = FakeBroker::start().await?;
broker.on(ApiKey::CreateTopics, |_| Control::Error(ErrorCode::NotController));
let admin = Kafka::builder(broker.bootstrap_servers()).connect().await?.admin();
```

It serves produce and fetch, both group protocols, share groups and the full
transaction protocol, and runs on Tokio's paused clock with
`FakeBroker::start_in_memory`. `krafka::testing` is **unstable**: it is outside
the semver promise. The [Testing guide](https://hupe1980.github.io/krafka/docs/testing/)
shows how to test your own code with it and with testcontainers.

To replay a consume-transform-produce failure, run
`just sim-replay atomic_transform 1`. The simulation restarts a worker after
an abort, drops a commit reply and verifies both group offsets and visible
output. Share-group tests can advance Tokio time to expire a 30-second lock.

The default producer moves keyless traffic away from a lost leader as soon
as metadata reflects the change. Keys retain Java-compatible placement across
all partitions.

## 🐍 Python

The [`krafka` package on PyPI](https://pypi.org/project/krafka/) puts this client behind an
asyncio API: one abi3 wheel per platform, no C library to install, typed, with the fake broker
for tests.

```python
import krafka

async with krafka.Producer({"bootstrap.servers": "localhost:9092"}) as producer:
    await producer.send("orders", b"payload", key=b"order-1")

config = {"bootstrap.servers": "localhost:9092", "group.id": "billing"}
async with krafka.Consumer(config, topics=["orders"]) as consumer:
    async for record in consumer:
        print(record.offset, record.value)
```

It covers the producer, transactions, the consumer and topic administration, configured by
Kafka property name. See the [Python guide](https://hupe1980.github.io/krafka/docs/python/).

## Status

krafka is pre-1.0: a minor release may change the API. Every change is in
the [CHANGELOG](CHANGELOG.md) and the
[upgrade guide](https://hupe1980.github.io/krafka/docs/upgrading/).

**Proven, with the command that reruns it:**

- Produce, consume, transactions, both group protocols, share groups (where
  the broker serves them) and admin calls against Apache Kafka 3.9, 4.0, 4.1, 4.2, 4.3 and 4.4 and
  Redpanda, over plaintext, SASL and TLS (`just integration-matrix`,
  `just integration-sasl-matrix`, `just integration-redpanda`). The
  [broker matrix](https://hupe1980.github.io/krafka/docs/protocol/#tested-broker-operations)
  records the results (`just broker-record`).
- Client behaviour under broker faults, leader moves, coordinator loss and
  rebalances, against the in-process fake broker on every change (`just ci`).
- The API version table matches Kafka 4.4.0's message schemas
  (`just protocol-parity`). Response decoding, record batches, compression
  and SASL exchanges are fuzzed (`just fuzz-matrix`).
- Defaults and the documented guarantees are checked by tests named in the
  [KIP support](https://hupe1980.github.io/krafka/docs/protocol/#kip-support)
  table.

**Not proven:**

- Production use at scale. No deployment report exists yet.
- Throughput and latency against librdkafka or the Java client. The
  benchmarks in `benches/` measure krafka alone.
- Amazon MSK IAM and EKS Pod Identity against a real AWS account. They are
  tested locally with the AWS SDK and TLS fixtures.
- Kafka 4.5, which is not released.

Not implemented: SASL/GSSAPI (Kerberos), in-band SASL re-authentication, and
the other limits under [Scope](#-scope).

## 📐 Scope

krafka speaks the **client** side of the Kafka protocol, tracked against
<!-- generated:kips:kafka-ref -->Apache Kafka 4.4.0<!-- /generated -->.

<!-- generated:kips:summary -->
**KIPs named in this documentation:** 66 implemented · 3 partial (KIP-368, KIP-794, KIP-1071). Each with its status, evidence and reason: [KIP support](https://hupe1980.github.io/krafka/docs/protocol/#kip-support).
<!-- /generated -->

<details>
<summary>Protocol limits and partial implementations</summary>

<!-- generated:kips:not-implemented -->
- **SASL/GSSAPI (Kerberos) authentication** (GSSAPI) — No mature pure-Rust GSSAPI implementation exists, and linking system Kerberos libraries would add a C dependency for every user.
- **Schema registry client** (schema-registry) — Use a registry client with the Serializer and TypedDeserializer hooks.
- **Async runtimes other than Tokio** (runtime-agnostic) — krafka is built on Tokio and does not abstract over the async runtime.
- **Kafka Streams runtime** (streams-runtime) — krafka is a client library with no stream-processing runtime, which is also why StreamsGroupHeartbeat is not implemented.
- **Broker-, controller- and KRaft-internal APIs** (broker-internal-apis) — APIs such as LeaderAndIsr, UpdateMetadata, Vote and the share-group state persister are spoken between brokers, not by clients.
- **KIP-368 Allow SASL connections to periodically re-authenticate**, partly — The pool replaces connections due for renewal on checkout. In-band re-authentication is not implemented.
- **KIP-794 Strictly uniform sticky partitioner**, partly — Keyless records stick to a partition for batch_size bytes and then switch at random, but the next partition is not weighted by per-broker queue size (partitioner.adaptive.partitioning.enable) and slow brokers are not avoided (partitioner.availability.timeout.ms).
- **KIP-1071 Streams rebalance protocol**, partly — Streams groups can be described, but StreamsGroupHeartbeat is not implemented because its request carries an application topology that only a Streams runtime can supply.
- `AlterConfigs` is implemented below Kafka's ceiling — superseded by IncrementalAlterConfigs, which krafka uses instead; the legacy whole-config replace is not exposed
- `SaslHandshake` is implemented below Kafka's ceiling — pinned at v1 by the handshake path; v0 has no mechanism list
- `SaslAuthenticate` is implemented below Kafka's ceiling — pinned at v1: v2 only adds flexible encoding, and the pre-auth reader is deliberately version-pinned so an unauthenticated peer cannot steer it
- Not spoken by a client (broker-, controller- and KRaft-internal): `LeaderAndIsr`, `StopReplica`, `UpdateMetadata`, `ControlledShutdown`, `Vote`, `BeginQuorumEpoch`, `EndQuorumEpoch`, `AlterPartition`, `Envelope`, `FetchSnapshot`, `BrokerRegistration`, `BrokerHeartbeat`, `UnregisterBroker`, `AllocateProducerIds`, `ControllerRegistration`, `AssignReplicasToDirs`, `UpdateRaftVoter`, `InitializeShareGroupState`, `ReadShareGroupState`, `WriteShareGroupState`, `DeleteShareGroupState`, `ReadShareGroupStateSummary`, `StreamsGroupTopologyDescriptionUpdate`
<!-- /generated -->

</details>

## 🎮 Examples

Each example has a header comment saying what it shows and how to run it.
Broker examples use `KAFKA_BOOTSTRAP_SERVERS` (default `localhost:9092`).
`fake_broker`, `producer_page`, `concurrent` and `recovery` run locally without Kafka.

| Example | What it shows | Run |
|---|---|---|
| [`producer`](examples/producer.rs) | `send`, then `enqueue` with the delivery handles awaited later | `cargo run --example producer` |
| [`producer_page`](examples/producer_page/main.rs) | Keep the unsent suffix and inspect each accepted outcome after a partial failure | `cargo run --example producer_page --features test-broker` |
| [`consumer`](examples/consumer.rs) | a group member that commits after each batch, then reports lag | `cargo run --example consumer` |
| [`concurrent`](examples/concurrent/main.rs) | per-partition concurrent processing that commits only finished records, through a revocation | `cargo run --example concurrent --features test-broker` |
| [`share_consumer`](examples/share_consumer.rs) | KIP-932: ack or reject each record, check the commit results (Kafka 4.2+) | `cargo run --example share_consumer` |
| [`exactly_once`](examples/exactly_once.rs) | consume-transform-produce with `send_offsets`; abort and seek back on failure | `cargo run --example exactly_once` |
| [`admin`](examples/admin.rs) | describe the cluster; create, describe and delete a topic | `cargo run --example admin` |
| [`metrics`](examples/metrics.rs) | read `Metrics` fields and print Prometheus text | `cargo run --example metrics` |
| [`tracing`](examples/tracing.rs) | print the clients' spans with `tracing-subscriber` | `cargo run --example tracing` |
| [`authentication`](examples/authentication.rs) | TLS and SASL from environment variables (`AuthConfig::from_env`) | `cargo run --example authentication` |
| [`recovery`](examples/recovery.rs) | retry a decode, skip malformed input, reconcile a timeout and abort a transaction | `cargo run --example recovery --features test-broker` |
| [`fake_broker`](examples/fake_broker.rs) | test your own code against `FakeBroker` under injected faults | `cargo run --example fake_broker --features test-broker` |
| [`oauth_oidc`](examples/oauth_oidc.rs) | the OIDC token provider with a client secret or an assertion file | `cargo run --example oauth_oidc --features oauth-oidc` |
| [`msk_iam`](examples/msk_iam.rs) | MSK IAM with the AWS SDK chain including EKS Pod Identity | `cargo run --example msk_iam --features aws-msk` |

## 📚 Documentation

Guides: **[hupe1980.github.io/krafka](https://hupe1980.github.io/krafka)** ·
API reference: **[docs.rs/krafka](https://docs.rs/krafka)** ·
Release history: **[CHANGELOG.md](CHANGELOG.md)**

| Start here | Clients | Integration | Operations | Reference |
|---|---|---|---|---|
| [Getting Started](https://hupe1980.github.io/krafka/docs/getting-started/) | [Producer](https://hupe1980.github.io/krafka/docs/producer/) | [Authentication](https://hupe1980.github.io/krafka/docs/authentication/) | [Production Checklist](https://hupe1980.github.io/krafka/docs/production/) | [Protocol Support](https://hupe1980.github.io/krafka/docs/protocol/) |
| [Cookbook](https://hupe1980.github.io/krafka/docs/cookbook/) | [Consumer](https://hupe1980.github.io/krafka/docs/consumer/) | [Cloud Platforms](https://hupe1980.github.io/krafka/docs/cloud/) | [Metrics](https://hupe1980.github.io/krafka/docs/metrics/) | [Architecture](https://hupe1980.github.io/krafka/docs/architecture/) |
| [Configuration](https://hupe1980.github.io/krafka/docs/configuration/) | [Share Consumer](https://hupe1980.github.io/krafka/docs/share-consumer/) | [Interceptors](https://hupe1980.github.io/krafka/docs/interceptors/) | [Performance](https://hupe1980.github.io/krafka/docs/performance/) | [Project and Support](https://hupe1980.github.io/krafka/docs/governance/) |
| [Upgrading to 0.35](https://hupe1980.github.io/krafka/docs/upgrading/) | [Admin Client](https://hupe1980.github.io/krafka/docs/admin/) | | [Testing](https://hupe1980.github.io/krafka/docs/testing/) | |
| [Migrating from rdkafka](https://hupe1980.github.io/krafka/docs/migrating-from-rdkafka/) | [Python](https://hupe1980.github.io/krafka/docs/python/) | | [Troubleshooting](https://hupe1980.github.io/krafka/docs/troubleshooting/) | |
| | | | [Error Handling](https://hupe1980.github.io/krafka/docs/errors/) | |

krafka is pre-1.0: a **minor** release may carry breaking changes, and each
one is listed under `Breaking` in [CHANGELOG.md](CHANGELOG.md).

## 🛠️ Development

Tasks run through [`just`](https://just.systems); CI calls the same recipes.

```bash
just              # list every recipe
just ci           # everything CI runs, except the Docker-backed suites
just ci-full      # ci + supply-chain audit + Docker integration suites
just pre-commit   # fmt, clippy, check
just client-cost  # scheduled sends and consumer replay on loopback (Unix)
just t <pattern>  # one test by name, with output
```

For a performance change, run `just client-cost matrix` and inspect the JSONL
file under `target/`. Each producer run reconciles every acknowledgement with
the broker log and checks the codec of every stored batch. Run
`just bench-check` against a baseline from a known-good commit as well. The [performance guide](https://hupe1980.github.io/krafka/docs/performance/#benchmarking)
explains queue delay, allocation counts and the identical-build noise check.

`just ci` includes the API-surface and boundary checks
(`tests/builder_surface.rs`, `private_interfaces` denied), `protocol-parity`,
`claims-check` (the capability lists above are generated from a registry),
`no-c`, `secret-debug`, `cancel-safety`, `docs-test` (every `rust,compile`
block in this README and the guides is built), the deterministic simulation
(`sim`) and the test suites under both TLS backends. How the project is
maintained, supported and checked:
[Project and Support](https://hupe1980.github.io/krafka/docs/governance/).
Security reports: [SECURITY.md](SECURITY.md).

## 📄 License

Licensed under either the [MIT License](LICENSE-MIT) or the
[Apache License 2.0](LICENSE-APACHE), at your option.

# krafka

[![CI](https://github.com/hupe1980/krafka/actions/workflows/ci.yml/badge.svg)](https://github.com/hupe1980/krafka/actions/workflows/ci.yml)
[![Crates.io](https://img.shields.io/crates/v/krafka.svg)](https://crates.io/crates/krafka)
[![PyPI](https://img.shields.io/pypi/v/krafka.svg)](https://pypi.org/project/krafka/)
[![Documentation](https://docs.rs/krafka/badge.svg)](https://docs.rs/krafka)
[![MSRV](https://img.shields.io/badge/MSRV-1.95-blue.svg)](https://github.com/rust-lang/rust/releases/tag/1.95.0)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](LICENSE-MIT)

**krafka is a pure-Rust Apache Kafka client for Tokio**, and a Rust
alternative to rust-rdkafka that links neither librdkafka nor OpenSSL. It has
an idempotent and transactional (exactly-once) producer, consumer groups with
the classic and KIP-848 protocols, share groups (KIP-932), an admin client,
and an in-process fake broker for tests. It supports Apache Kafka 3.9+ and
Redpanda, tracked against <!-- generated:kips:kafka-ref -->Apache Kafka 4.4.0<!-- /generated -->. The same client ships to Python as the
[`krafka` package](https://pypi.org/project/krafka/) for asyncio.

## Why krafka

- **No librdkafka, no OpenSSL.** rustls for TLS; the default build needs Rust
  and the C compiler `ring` uses.
- **Untrusted responses stay bounded.** `unsafe_code`, `panic`, `unwrap` and
  `expect` are denied crate-wide; a malformed frame is a `KrafkaError`, and
  every allocation from a response is bounded.
- **Acknowledged means written.** The idempotent producer is the default, a
  retry cannot reorder a partition, and `DeliveryTimeout { possibly_written }`
  says whether a timed-out record may be in the log.
- **Outages retry, refusals stop.** A broker, DNS or identity-provider outage
  is retried inside the client, and a refused credential fails at once;
  `is_retriable()` and `is_fatal()` tell the two apart.
- **Scoped discovery.** Connecting loads the broker list. Topic metadata arrives
  on demand, so a client reading one topic can leave unrelated partitions
  out of memory. Listing topics and client-side patterns request the full catalog.
- **Independent broker fetches.** `poll()` and `recv()` return records while
  other brokers wait for data. A failed fetch retries on its own schedule.
  Fetches can overlap batch processing.
- **Current protocol.** The API version table is diffed against Kafka's
  message schemas; each request negotiates its version through `ApiVersions`.
- **Testable without Docker.** `krafka::testing::FakeBroker` runs a Kafka
  cluster in-process, with fault injection.

## Install

```sh
cargo add krafka
cargo add tokio --features full
```

## Quick start

```rust,compile
use krafka::{Kafka, Record};
use krafka::consumer::AutoOffsetReset;

let kafka = Kafka::builder("localhost:9092").connect().await?;

let producer = kafka.producer().build().await?;
producer.send(Record::new("orders", "hello").key("k")).await?;

let consumer = kafka
    .consumer("my-group")
    .auto_offset_reset(AutoOffsetReset::Earliest)
    .enable_auto_commit(false)
    .build()
    .await?;
consumer.subscribe(["orders"]).await?;
if let Some(record) = consumer.recv().await? {
    println!("{record:?}");
    consumer.commit().await?;
}
consumer.close().await?;
producer.close().await?;
```

`Kafka` holds the connection settings (bootstrap servers, TLS and SASL,
transport) and one connection pool shared by every client built from it:
`producer()`, `consumer(group)`, `share_consumer(group)` and `admin()`. Every
client is `Send + Sync` and ends with `close().await`.

No cluster at hand? Run a full round trip against the fake broker from a
checkout:

```sh
cargo run --locked --example fake_broker --features test-broker
```

### Exactly-once transactions

```rust,compile
use krafka::{Kafka, Record};

let kafka = Kafka::builder("localhost:9092").connect().await?;
// Registers the transactional id and fences an earlier instance with it.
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
the consumer's offsets to the transaction; see
[`examples/exactly_once.rs`](examples/exactly_once.rs).

### Python

```python
import krafka

async with krafka.Producer({"bootstrap.servers": "localhost:9092"}) as producer:
    await producer.send("orders", b"payload", key=b"order-1")
```

`pip install krafka` installs one abi3 wheel per platform, with no C library
to install. See the [Python guide](https://hupe1980.github.io/krafka/docs/python/).

## Features

| | |
|---|---|
| **Producer** | `send` waits, `enqueue` pipelines · idempotence by default · transactions with KIP-447 offset commits and two-phase `prepare`/`complete` · `TypedProducer<K, V>` · gzip, Snappy, LZ4, Zstd |
| **Consumer** | classic and KIP-848 groups (`GroupProtocol::Auto` picks per cluster) · `Range`, `RoundRobin`, `CooperativeSticky` · `recv`, `poll` and `'static` streams · `TypedConsumer` · `OffsetTracker` for concurrent processing |
| **Share groups** | `ShareConsumer` (KIP-932): per-record accept, release and reject |
| **Admin** | topics, partitions, configs, ACLs, quotas, groups, transactions, delegation tokens, KRaft quorum |
| **Security** | rustls TLS and mTLS with reload · SASL PLAIN, SCRAM-SHA-256/512, OAUTHBEARER with a built-in OIDC provider · Amazon MSK IAM |
| **Configuration** | builders, or Kafka property names (`Properties`, `client.properties`, `KAFKA_*` variables) |
| **Observability** | `metrics()` and Prometheus text with latency histograms · `health()` for probes · `tracing` spans on OpenTelemetry conventions · KIP-714 telemetry · interceptors |
| **Testing** | `FakeBroker` (`test-broker` feature, outside semver): real clients over a real or in-memory socket, per-request faults, both group protocols, share groups, transactions |

KIP-848 groups need Kafka 4.0+, share groups 4.2+.

## Cargo features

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

Every build reads Zstd, gzip, Snappy and LZ4 records; enable `zstd` only to
write Zstd. With both TLS backends enabled, `aws-lc-rs` wins.
`default-features = false` drops `ring`, so name a backend:

```sh
cargo add krafka --no-default-features --features rustls-aws-lc-rs
```

## Status

krafka is pre-1.0: a minor release may change the API. Each break is listed
under `Breaking` in the [CHANGELOG](CHANGELOG.md) and mapped in the
[upgrade guide](https://hupe1980.github.io/krafka/docs/upgrading/).

**Proven, with the command that reruns it:**

- Produce, consume, transactions, both group protocols, share groups and
  admin against Apache Kafka 3.9 to 4.4 and Redpanda, over plaintext, SASL
  and TLS (`just integration-matrix`, `just integration-sasl-matrix`,
  `just integration-redpanda`); results in the
  [broker matrix](https://hupe1980.github.io/krafka/docs/protocol/#tested-broker-operations).
- Behaviour under broker faults, leader moves, coordinator loss and
  rebalances, against the fake broker on every change (`just ci`).
- The API version table matches Kafka's message schemas
  (`just protocol-parity`); decoders and SASL exchanges are fuzzed
  (`just fuzz-matrix`).

**Not proven:**

- Production use at scale.
- Throughput and latency against librdkafka or the Java client.
- Amazon MSK IAM and EKS Pod Identity against a real AWS account (tested
  with the AWS SDK and TLS fixtures).

## Scope

<!-- generated:kips:summary -->
**KIPs named in this documentation:** 66 implemented · 3 partial (KIP-368, KIP-794, KIP-1071). Each with its status, evidence and reason: [KIP support](https://hupe1980.github.io/krafka/docs/protocol/#kip-support).
<!-- /generated -->

<details>
<summary>Not implemented and partial</summary>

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

## Examples

Broker examples read `KAFKA_BOOTSTRAP_SERVERS` (default `localhost:9092`);
the `test-broker` ones run without Kafka.

| Example | Shows |
|---|---|
| [`producer`](examples/producer.rs) | `send`, then `enqueue` with delivery handles |
| [`producer_page`](examples/producer_page/main.rs) | partial failure: keep the unsent suffix (`test-broker`) |
| [`consumer`](examples/consumer.rs) | commit after each batch, report lag |
| [`concurrent`](examples/concurrent/main.rs) | per-partition concurrency that commits finished records (`test-broker`) |
| [`share_consumer`](examples/share_consumer.rs) | KIP-932 acknowledgements |
| [`exactly_once`](examples/exactly_once.rs) | consume-transform-produce with `send_offsets` |
| [`admin`](examples/admin.rs) | describe the cluster; create and delete a topic |
| [`metrics`](examples/metrics.rs) / [`tracing`](examples/tracing.rs) | Prometheus text; spans with `tracing-subscriber` |
| [`authentication`](examples/authentication.rs) | TLS and SASL from `KAFKA_*` variables or `client.properties` |
| [`oauth_oidc`](examples/oauth_oidc.rs) / [`msk_iam`](examples/msk_iam.rs) | OIDC tokens; MSK IAM with EKS Pod Identity |
| [`recovery`](examples/recovery.rs) | decode retries, timeouts, aborts (`test-broker`) |
| [`fake_broker`](examples/fake_broker.rs) | test your code under injected faults (`test-broker`) |
| [`schemreg`](examples/schemreg/) | Avro with a schema registry (schemreg 0.12) |

Run one with `cargo run --example <name>`, adding `--features <feature>` where
shown.

## Documentation

Guides at **[hupe1980.github.io/krafka](https://hupe1980.github.io/krafka)** ·
API at **[docs.rs/krafka](https://docs.rs/krafka)**

| Start here | Clients | Integration | Operations | Reference |
|---|---|---|---|---|
| [Getting Started](https://hupe1980.github.io/krafka/docs/getting-started/) | [Producer](https://hupe1980.github.io/krafka/docs/producer/) | [Authentication](https://hupe1980.github.io/krafka/docs/authentication/) | [Production Checklist](https://hupe1980.github.io/krafka/docs/production/) | [Protocol Support](https://hupe1980.github.io/krafka/docs/protocol/) |
| [Cookbook](https://hupe1980.github.io/krafka/docs/cookbook/) | [Consumer](https://hupe1980.github.io/krafka/docs/consumer/) | [Cloud Platforms](https://hupe1980.github.io/krafka/docs/cloud/) | [Metrics](https://hupe1980.github.io/krafka/docs/metrics/) | [Architecture](https://hupe1980.github.io/krafka/docs/architecture/) |
| [Configuration](https://hupe1980.github.io/krafka/docs/configuration/) | [Share Consumer](https://hupe1980.github.io/krafka/docs/share-consumer/) | [Interceptors](https://hupe1980.github.io/krafka/docs/interceptors/) | [Performance](https://hupe1980.github.io/krafka/docs/performance/) | [Project and Support](https://hupe1980.github.io/krafka/docs/governance/) |
| [Upgrading](https://hupe1980.github.io/krafka/docs/upgrading/) | [Admin Client](https://hupe1980.github.io/krafka/docs/admin/) | | [Testing](https://hupe1980.github.io/krafka/docs/testing/) | |
| [Migrating from rdkafka](https://hupe1980.github.io/krafka/docs/migrating-from-rdkafka/) | [Python](https://hupe1980.github.io/krafka/docs/python/) | | [Troubleshooting](https://hupe1980.github.io/krafka/docs/troubleshooting/) | |
| | | | [Error Handling](https://hupe1980.github.io/krafka/docs/errors/) | |

## Development

Tasks run through [`just`](https://just.systems); CI calls the same recipes.

```sh
just              # list every recipe
just ci           # everything CI runs, except the Docker suites
just ci-full      # ci + supply chain + Docker integration suites
just pre-commit   # fmt, clippy, check
```

`just ci` also builds every `rust,compile` block in this README and the
guides. Maintenance and support: [Project and Support](https://hupe1980.github.io/krafka/docs/governance/).
Security reports: [SECURITY.md](SECURITY.md).

## License

Licensed under either the [MIT License](LICENSE-MIT) or the
[Apache License 2.0](LICENSE-APACHE), at your option.

+++
title = "Configuration"
description = "Every krafka setting and its default: connection, transport, producer, consumer, share consumer and admin, plus Kafka property names and KAFKA_* variables."
weight = 20

[extra]
slug_id = "configuration"
seo_title = "Kafka Client Configuration and Defaults in Rust"
+++

krafka is configured with typed builders. Connection settings go on
`Kafka::builder(bootstrap_servers)`; each producer, consumer, share consumer or
admin client built from that handle has its own settings. The same settings are
also accepted by their Java property names (`linger.ms`, `auto.offset.reset`)
from a `client.properties` file or `KAFKA_*` environment variables; see
[Kafka Properties](#kafka-properties).

```rust,compile
use krafka::Kafka;
use std::time::Duration;

let kafka = Kafka::builder("kafka1:9092,kafka2:9092") // connection settings
    .client_id("orders-service")
    .request_timeout(Duration::from_secs(30))
    .connect()
    .await?;

let producer = kafka.producer().linger(Duration::from_millis(5)).build().await?; // role settings
let consumer = kafka.consumer("orders").build().await?;
```

No setter returns a `Result`: `validate()`, `connect()` and `build()` check
the settings, and an invalid value is a `KrafkaError::Config` naming the
setting. A second identity, other credentials or a separate connection pool is
a second `Kafka` handle.

## Cargo Features

Generated from `Cargo.toml` and `xtask/kips.toml`; *Default* follows
`default = [...]`, and the gated API versions come from the `api_versions!`
table.

<!-- generated:kips:features -->
| Feature | Default | Gates API versions | Description |
|---------|---------|--------------------|-------------|
| `zstd` | no | — | Producer-side Zstd compression. Requires a C compiler (via `zstd-sys`). |
| `aws-msk` | no | — | Amazon MSK IAM with AWS region discovery and cached credentials. |
| `oauth-oidc` | no | — | OIDC client credentials via HTTP Basic, form secrets or RFC 7523 assertions, and the RFC 7523 jwt-bearer grant. |
| `native-tls-roots` | no | — | Platform root certificates for rustls. |
| `tls-encrypted-keys` | no | — | Passphrase-encrypted PKCS#8 client keys. |
| `unstable-protocol` | no | `InitProducerId` v6 | Unstable Kafka API versions. Outside semver. |
| `test-broker` | no | — | In-process fake Kafka cluster for tests. Outside semver. |
| `internal` | no | — | Private benchmark and fuzzing APIs. Outside semver. |
| `aws-lc-rs` | **yes** | — | rustls with `aws-lc-rs`. Offers post-quantum `X25519MLKEM768` first. Requires a C compiler. |
| `ring` | no | — | rustls with `ring`. Builds faster; no post-quantum key exchange. Requires a C compiler (via `ring`). |
| `rustls-no-provider` | no | — | No built-in TLS backend: your application installs a rustls `CryptoProvider`, or uses no TLS. |
<!-- /generated -->

## Connection Configuration (`Kafka::builder`)

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `bootstrap_servers` | String | Required | The argument of `Kafka::builder`: comma-separated `host:port` pairs |
| `client_id` | String | `"krafka"` | Client identifier sent with every request of every client (`client.id`) |
| `security` | `AuthConfig` | plaintext | TLS and SASL; see [Authentication](@/docs/authentication.md) |
| `request_timeout` | Duration | `30s` | Initial discovery shares one budget across all seeds. This also bounds each request (`request.timeout.ms`). A consumer's `JoinGroup` and `SyncGroup` wait up to the rebalance timeout instead. Must be ≥ `connect_timeout` |
| `connect_timeout` | Duration | `10s` | Budget for one connection attempt to one broker: TCP, then the TLS and SASL handshakes. The floor on `request_timeout` |
| `metadata_max_age` | Duration | `5m` | Max age before a metadata refresh (`metadata.max.age.ms`) |
| `metadata_topic_cache_ttl` | `Option<Duration>` | `Some(5m)` | How long a topic entry may sit **idle** before a partial refresh evicts it (`metadata.max.idle.ms`). Any use resets the timer. `None` disables eviction |
| `bootstrap_resolve_timeout` | Duration | `0` | How long `connect` retries while no bootstrap name resolves, then fails naming the seeds (`bootstrap.resolve.timeout.ms`, KIP-909). `0` fails at once. Not used with `proxy` |
| `allow_auto_create_topics` | bool | `false` | Let the broker create a topic a client asks about but the cluster does not have (`allow.auto.create.topics`). The broker must also have `auto.create.topics.enable=true`. Admin lookups never create topics |
| `metadata_recovery_strategy` | MetadataRecoveryStrategy | `Rebootstrap` | What to do when every known broker is unreachable (`metadata.recovery.strategy`, KIP-899) |
| `metadata_recovery_rebootstrap_trigger` | Duration | `5m` | How long metadata refreshes may fail before a rebootstrap (`metadata.recovery.rebootstrap.trigger.ms`, KIP-1102) |
| `proxy` | `ProxyConfig` | direct | SOCKS5 route for every connection; see [SOCKS5 Proxy](#socks5-proxy) |

The transport settings below are connection settings too.

Use a stable service name as `client_id` (brokers apply quotas to it and show
it in group descriptions and logs, so keep secrets out of it). It does not
affect group membership or offsets; those follow the group ID.

### Transport

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `tcp_nodelay` | bool | `true` | Disable Nagle's algorithm; the client batches already. |
| `tcp_keepalive` | `Option<Duration>` | `Some(60s)` | Keeps NAT/firewall state alive. Set it below the middlebox's idle timeout, or an idle consumer stops receiving after that timeout. |
| `max_response_size` | usize | `100 MiB` | Largest accepted response frame. **Raise** it above the topic's `max.message.bytes`: Kafka returns at least one full record batch even when it exceeds `fetch.max.bytes`, so a larger message stalls the partition permanently. **Lower** it to bound memory. |
| `max_in_flight_requests` | usize | `10` | Per-connection in-flight cap, for every request type (Java's `max.in.flight.requests.per.connection` is a producer setting). Senders wait at the cap; they are not rejected. Worst-case memory is `max_response_size × max_in_flight_requests`. No bearing on ordering: krafka keeps one batch per partition on the wire regardless. |
| `socket_send_buffer` | `Option<usize>` | `None` (OS default) | `SO_SNDBUF` for every broker socket (Java `send.buffer.bytes`). Raise it on a high bandwidth-delay-product link. |
| `socket_receive_buffer` | `Option<usize>` | `None` (OS default) | `SO_RCVBUF` (Java `receive.buffer.bytes`); the one that matters for a consumer on a long link. |
| `connection_attempt_delay` | Duration | `250ms` | Happy Eyeballs stagger (RFC 8305 §5), clamped to 100 ms – 2 s. |
| `connections_max_idle` | `Option<Duration>` | `Some(9min)` | Idle-eviction window (Java `connections.max.idle.ms`). `None` disables eviction. |
| `max_connections` | `Option<usize>` | `None` | Total connection limit. Private fetch and coordination sockets use spare capacity after reserving one shared socket per known broker. Without spare capacity they share the data socket. A new data connection beyond the cap returns a retriable `Network` error. |
| `tls_reload_interval` | `Option<Duration>` | `None` | Reload the TLS material on a timer (KIP-1288): files read again, a client identity provider called. `kafka.refresh_tls()` reloads on demand. |

```rust,compile
use krafka::Kafka;
use std::time::Duration;

let kafka = Kafka::builder("localhost:9092")
    .tcp_keepalive(Some(Duration::from_secs(30)))
    .max_response_size(200 * 1024 * 1024)
    .socket_receive_buffer(Some(4 * 1024 * 1024)) // long-haul fetch
    .max_connections(Some(64))
    .tls_reload_interval(Some(Duration::from_secs(3600)))
    .connect()
    .await?;
```

`connect()` rejects values that cannot be honoured — a zero
`max_in_flight_requests` (nothing could ever be sent), a `max_response_size`
below 1 KiB, a zero interval where `None` is the way to switch a period off,
or a `request_timeout` below `connect_timeout`.

Every client of the handle shares the pool, and with it the proxy, the
descriptor cap and the reload interval.

## Producer Configuration (`kafka.producer()`)

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `acks` | Acks | `All` | Acknowledgment level for durability |
| `compression` | Compression | `None` | Compression codec |
| `compression_level` | `Option<i32>` | `None` | Codec level (Gzip 0–9, Zstd); rejected with Snappy or LZ4 |
| `topic_compression` | per topic | — | Override the codec for one topic |
| `batch_size` | usize | `16384` | Maximum bytes per batch (must be >= 1) |
| `linger` | Duration | `5ms` | How long a partial batch may *wait* for more records (KIP-1030). `0` still batches — see [Producer](@/docs/producer.md) |
| `delivery_timeout` | Duration | `120s` | Bound from a batch's creation to its records' outcome (`delivery.timeout.ms`); the only bound on retries. Must be ≥ `linger + request_timeout` |
| `retry_backoff` | Duration | `100ms` | First retry delay (`retry.backoff.ms`); doubles per retry, ±20 % jitter, capped at 1 s |
| `max_request_size` | usize | `100MiB` | Largest encoded Produce request |
| `buffer_memory` | usize | `32MiB` | Total bytes the producer may buffer for unsent records (`buffer.memory`, must be >= 1) |
| `max_block` | Duration | `60s` | One budget for everything `send()`/`enqueue()` block on: metadata for an unresolved topic, then `buffer_memory` (`max.block.ms`). Also bounds each transaction coordinator call |
| `idempotent` | bool | `true` | Idempotent production (KIP-679, requires acks=All) |
| `client_rack` | String | none | The producer's rack (`client.rack`), read by `partitioner_rack_aware` |
| `partitioner_rack_aware` | bool | `false` | Keyless records go only to partitions led in `client_rack` (KIP-1123) |
| `partitioner` | `impl Partitioner` | built-in | Custom partitioner |
| `interceptor` | `impl ProducerInterceptor` | none | Append an interceptor to the chain |
| `transaction_timeout` | Duration | `60s` | `build_transactional` only: how long the coordinator lets a transaction stay open |
| `two_phase_commit` | bool | `false` | `build_transactional` only: KIP-939 external two-phase commit |
| `metrics_push` | bool | `true` | Push metrics to brokers that subscribe to them (KIP-714, `enable.metrics.push`); see [Metrics](@/docs/metrics.md) |

`Acks::All` (default) waits for all in-sync replicas and is required for
idempotence; `Acks::Leader` waits for the leader; `Acks::None` waits for nothing.

Every build reads gzip, Snappy, LZ4 and Zstd and writes gzip, Snappy and LZ4.
Writing Zstd needs the `zstd` feature (a C compiler builds libzstd);
`Compression::is_available()` tells you at runtime.

### Producer Builder Example

```rust,compile
use krafka::producer::Acks;
use krafka::{Compression, Kafka};
use std::time::Duration;

let kafka = Kafka::builder("kafka1:9092,kafka2:9092")
    .client_id("my-producer")
    .connect()
    .await?;
let producer = kafka
    .producer()
    .acks(Acks::All)
    .compression(Compression::Lz4)
    .batch_size(64 * 1024)
    .linger(Duration::from_millis(5))
    .delivery_timeout(Duration::from_secs(120))
    .retry_backoff(Duration::from_millis(200))
    .build()
    .await?;
```

## Consumer Configuration (`kafka.consumer(group)`)

`kafka.consumer(group)` joins consumer group `group`;
`kafka.consumer_without_group()` builds a consumer that assigns its own
partitions and commits nothing.

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `group_instance_id` | String | none | Static membership instance ID (KIP-345) |
| `auto_offset_reset` | AutoOffsetReset | `Latest` | Where to start when no offset |
| `enable_auto_commit` | bool | `true` | Auto-commit offsets |
| `auto_commit_interval` | Duration | `5s` | Auto-commit interval |
| `fetch_min_bytes` | usize | `1` | Min bytes to return from fetch |
| `fetch_max_bytes` | usize | `52428800` | Max bytes per fetch response; positive |
| `max_partition_fetch_bytes` | usize | `1048576` | Max bytes per partition; positive |
| `topic_fetch_max_bytes` | per topic, usize | — | Override `max_partition_fetch_bytes` for one topic; positive |
| `fetch_max_wait` | Duration | `500ms` | How long a broker holds a fetch waiting for `fetch_min_bytes`. Independent of the `poll()` timeout: `poll()` long-polls client-side until its own deadline. |
| `max_poll_records` | usize | `500` | Max records per poll; positive (`usize::MAX` for no limit) |
| `max_buffered_records` | `Option<usize>` | `Some(500)` | Fetched records held before they are handed out; `None` = no cap |
| `session_timeout` | Duration | `45s` | Group session timeout (`session.timeout.ms`) |
| `heartbeat_interval` | Duration | `3s` | Heartbeat interval; must be below `session_timeout` |
| `max_poll_interval` | Duration | `5m` | Max time between `poll()` calls, and the rebalance timeout. **Enforced**: exceeding it leaves the group so the partitions are reassigned; the next `poll()` reports the loss and rejoins. |
| `isolation_level` | IsolationLevel | `ReadUncommitted` | Transaction isolation |
| `group_protocol` | GroupProtocol | `Auto` | Group protocol: `Auto` (the consumer protocol where the coordinator serves it, Kafka 4.0+, else classic; chosen once per consumer), `Classic` or `Consumer` (KIP-848) |
| `group_remote_assignor` | String | none | Server-side assignor for the consumer protocol (`group.remote.assignor`), e.g. `uniform` or `range`; rejected with `Classic`, ignored when `Auto` chooses classic |
| `partition_assignment_strategies` | `Vec<PartitionAssignmentStrategy>` | `[Range, CooperativeSticky]` | Preference-ordered assignor list, advertised in JoinGroup (`partition.assignment.strategy`). The Java default; it lets a group move from eager to cooperative in one rolling bounce. `partition_assignment_strategy` sets a single one. |
| `client_rack` | String | none | Rack for closest-replica fetching (KIP-392) |
| `lag_staleness_threshold` | Duration | `60s` | Watermarks older than this are reported stale by `lag()` |
| `idle_poll_backoff` | Duration | `10ms` | Backoff between polls when nothing can be fetched. Set to `Duration::ZERO` for minimum latency. |
| `max_decompressed_size` | usize | `128MiB` | Decompression-bomb limit per record batch |
| `initial_offsets` | `(TopicPartition, Offset)` pairs | — | Start offsets used before `auto_offset_reset` |
| `rebalance_listener` | `impl ConsumerRebalanceListener` | none | Assignment-change callbacks |
| `interceptor` | `impl ConsumerInterceptor` | none | Append an interceptor to the chain |
| `key_deserializer` / `value_deserializer` | `impl Deserializer` | none | Transform bytes before typed decoding. For domain values use [Consumer::typed](@/docs/consumer.md#typed-keys-and-values) |
| `metrics_push` | bool | `true` | Push metrics to brokers that subscribe to them (KIP-714, `enable.metrics.push`) |

### AutoOffsetReset Values

```rust
use krafka::consumer::AutoOffsetReset;

AutoOffsetReset::Earliest  // Start from the earliest offset
AutoOffsetReset::Latest    // Start from the latest offset
AutoOffsetReset::ByDuration(Duration::from_secs(86_400))
                           // First record of the last 24 h, else the log end (KIP-1106)
AutoOffsetReset::None      // Error if no committed offset (strictly enforced)
```

### IsolationLevel Values

```rust
use krafka::consumer::IsolationLevel;

IsolationLevel::ReadUncommitted  // Read all messages
IsolationLevel::ReadCommitted    // Only read committed transaction messages
```

### Consumer Builder Example

```rust,compile
use krafka::Kafka;
use krafka::consumer::{AutoOffsetReset, IsolationLevel};
use std::time::Duration;

let kafka = Kafka::builder("kafka1:9092,kafka2:9092")
    .client_id("my-consumer")
    .connect()
    .await?;
let consumer = kafka
    .consumer("my-consumer-group")
    .auto_offset_reset(AutoOffsetReset::Earliest)
    .enable_auto_commit(false)
    .fetch_min_bytes(1024)
    .fetch_max_bytes(10 * 1024 * 1024)
    .max_partition_fetch_bytes(1024 * 1024)
    .fetch_max_wait(Duration::from_millis(100))
    .max_poll_records(1000)
    .session_timeout(Duration::from_secs(30))
    .heartbeat_interval(Duration::from_secs(10))
    .isolation_level(IsolationLevel::ReadCommitted)
    .group_instance_id("instance-1")
    .build()
    .await?;
```

## Share Consumer Configuration (`kafka.share_consumer(group)`)

`kafka.share_consumer(group)` builds a KIP-932 share-group member; see
[Share Consumer](@/docs/share-consumer.md).

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `acknowledgement_mode` | AcknowledgementMode | `Implicit` | `Implicit` accepts a poll's records when the next `poll()`/`recv()` starts; `Explicit` settles each record with `ack`, `release` or `reject` |
| `acquire_mode` | AcquireMode | `BatchOptimized` | `RecordLimit` makes `max_poll_records` a hard limit (KIP-1206, Kafka 4.2+) |
| `max_poll_records` | usize | `500` | Records per `poll()`, and the `MaxRecords` of every `ShareFetch`; positive |
| `batch_size` | usize | `500` | Acquisition batch-size hint, capped at `max_poll_records`; positive |
| `fetch_min_bytes` | usize | `1` | Bytes a broker must have before answering a `ShareFetch` |
| `fetch_max_bytes` | usize | `52428800` | Max bytes per `ShareFetch` response; positive |
| `fetch_max_wait` | Duration | `500ms` | How long a broker may hold a `ShareFetch`; capped by the `poll()` timeout |
| `client_rack` | String | none | The consumer's rack |
| `max_decompressed_size` | usize | `128MiB` | Decompression-bomb limit per record batch |
| `acknowledgement_commit_callback` | `Fn(&AcknowledgementCommit)` | none | Outcome of every acknowledgement request, per partition |
| `key_deserializer` / `value_deserializer` | `impl Deserializer` | none | Decode keys/values before they are returned |
| `metrics_push` | bool | `true` | Push metrics to brokers that subscribe to them (KIP-714, `enable.metrics.push`) |

## Admin Client Configuration (`kafka.admin()`)

`kafka.admin()` returns an `AdminClient` directly; it contacts no broker until
its first call. Its settings are set on the client:

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `default_api_timeout` | Duration | `60s` | Bound on one admin call — lookups, attempts and backoff — when its options set no `timeout`, as Java's `default.api.timeout.ms` |
| `retry_backoff` | Duration | `100ms` | Initial backoff between attempts inside one call (`retry.backoff.ms`). Exponential (2×) to a 1 s ceiling with 20 % jitter. |
| `metrics_push` | bool | `false` | Push metrics to brokers that subscribe to them (KIP-714, `enable.metrics.push`). Off by default, as in the Java admin client |

### Retries and the call deadline

On `NOT_CONTROLLER` the client fetches metadata, finds the new controller and
sends again. Retries continue until the call's deadline: its options'
`timeout`, else `default_api_timeout`. See
[Admin Client](@/docs/admin.md) for what is retried.

```rust,compile
use std::time::Duration;

// A cluster whose elections take a while.
let admin = kafka
    .admin()
    .default_api_timeout(Duration::from_secs(120))
    .retry_backoff(Duration::from_millis(250));
```

## Validation

Every builder has a synchronous `validate()` that runs every check its
`connect()` or `build()` runs, with no broker, no network and no async runtime.
Start the role builder from the `KafkaBuilder` to check connection and role
settings together, including the checks that combine them, such as
`delivery_timeout` against `request_timeout`:

```rust,compile
use krafka::{Kafka, Properties};

let props = Properties::parse(
    "bootstrap.servers=kafka1:9092\n\
     buffer.memory=33554432\n\
     batch.size=33554433\n",
)?;
let producer = Kafka::builder_from_properties(&props)?
    .producer()
    .properties(&props)?;
if let Err(error) = producer.validate() {
    eprintln!("invalid producer settings: {error}"); // names batch_size and buffer_memory
}
```

| Builder | Offline check |
|---|---|
| `KafkaBuilder` | `validate()` |
| `ProducerBuilder` | `validate()`, `validate_transactional(id)` |
| `ConsumerBuilder` | `validate()` |
| `ShareConsumerBuilder` | `validate()` |

Every builder is `Clone`: keep a validated one and build from a clone, again
after a failed connect if need be. Clones share interceptor, partitioner,
listener, callback and deserializer instances.

Certificate and key files are read by `connect()`, not by `validate()`. A role
builder from a `KafkaBuilder` (`Kafka::builder(..).producer()`) connects
itself when built, on a pool of its own; when several clients run in one
process, `connect()` once and build each from the handle. Errors name the
setting and never contain its value.

## SOCKS5 Proxy

`proxy` routes every broker connection through a SOCKS5 proxy, for brokers
reachable only through a bastion. The proxy resolves broker hostnames; the
client sends them unresolved.

### Proxy Without Authentication

```rust,compile
use krafka::{Kafka, ProxyConfig};

let kafka = Kafka::builder("kafka.internal:9092")
    .proxy(ProxyConfig::new("socks5-proxy.corp:1080"))
    .connect()
    .await?;
```

### Proxy With Authentication

```rust,compile
use krafka::{Kafka, ProxyConfig};

let kafka = Kafka::builder("kafka.internal:9092")
    .proxy(ProxyConfig::with_credentials(
        "socks5-proxy.corp:1080",
        "proxy-user",
        "proxy-password",
    ))
    .connect()
    .await?;
```

Username and password are 1 to 255 bytes each. They are zeroized from memory on
drop and redacted in `Debug` output.

### Proxy With TLS/SASL

The SOCKS5 tunnel comes first; TLS and SASL run inside it:

```rust,compile
use krafka::auth::{AuthConfig, TlsConfig};
use krafka::{Kafka, ProxyConfig};

let kafka = Kafka::builder("kafka.secure.internal:9093")
    .security(AuthConfig::ssl(TlsConfig::new()))
    .proxy(ProxyConfig::new("bastion:1080"))
    .connect()
    .await?;
```

## Topic Configuration

For `NewTopic` when creating topics:

```rust,compile
use krafka::admin::NewTopic;

let topic = NewTopic::new("my-topic", 12, 3)?
    .with_config("cleanup.policy", "compact")
    .with_config("retention.ms", "604800000")      // 7 days
    .with_config("segment.bytes", "1073741824")    // 1GB
    .with_config("min.insync.replicas", "2");
```

### Common Topic Configs

| Config | Type | Default | Description |
|--------|------|---------|-------------|
| `cleanup.policy` | String | `delete` | `delete` or `compact` |
| `retention.ms` | Long | `604800000` (7 days) | Message retention time; `-1` keeps forever |
| `retention.bytes` | Long | `-1` | Partition size limit |
| `segment.bytes` | Int | `1GB` | Segment file size |
| `min.insync.replicas` | Int | `1` | Min replicas for write |
| `compression.type` | String | `producer` | Server compression |
| `max.message.bytes` | Int | `1048588` | Max record batch size |

## Kafka Properties

Every builder also takes settings by their Java property name, with the
librdkafka spelling as an alias. `Properties` holds them, read from a
`client.properties` file, from the environment, or built in code:

```rust,compile
use krafka::{Kafka, Properties};

let props = Properties::parse(
    "bootstrap.servers=kafka1:9092\n\
     security.protocol=SASL_SSL\n\
     sasl.mechanism=SCRAM-SHA-512\n\
     sasl.username=alice\n\
     sasl.password=secret\n\
     linger.ms=5\n\
     auto.offset.reset=earliest\n",
)?;
let kafka = Kafka::builder_from_properties(&props)?.connect().await?;
let producer = kafka.producer().properties(&props)?.build().await?;
let consumer = kafka.consumer("orders").properties(&props)?.build().await?;
```

- `Kafka::builder_from_properties` needs `bootstrap.servers` and applies the
  connection and security keys. Each role builder's `properties` applies its
  own keys. Every builder skips the keys of the others, and of the
  application (`group.id`, `transactional.id`, serializers, `schema.registry.*`),
  so one file serves every client.
- `set(key, value)` applies one key: `kafka.producer().set("linger.ms", "5")?`.
  A key of another builder fails naming that builder.
- Values are strings as in Java; durations are milliseconds. A later value for
  a key replaces an earlier one.
- An unknown key fails with `KrafkaError::Config` naming the closest supported
  key; a refused key (`batch.num.messages`, a JKS keystore, Kerberos) names the
  reason. No error repeats a value, and `Properties`' `Debug` prints only keys.
- `security.protocol`, `sasl.*` and `ssl.*` are checked together by
  `connect()`. `sasl.jaas.config` accepts the PLAIN, SCRAM, OAUTHBEARER
  (`clientId`, `clientSecret`, `scope`; feature `oauth-oidc`) and MSK IAM login
  modules; TLS material is PEM. SASL keys without a SASL protocol, TLS keys
  without TLS, and properties that would turn off certificate or hostname
  verification are errors, as is setting both `security(..)` and security
  keys.

The [migration guide](@/docs/migrating-from-rdkafka.md#property-mapping)
lists every key.

### Environment variables

`Kafka::builder_from_env()` is `builder_from_properties` over
`Properties::from_env()`, which reads every `KAFKA_<KEY>` variable whose
`<KEY>`, lowercased with `_` as `.`, is a supported property:
`KAFKA_BOOTSTRAP_SERVERS` (required), `KAFKA_CLIENT_ID`,
`KAFKA_REQUEST_TIMEOUT_MS`, `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`,
`KAFKA_SASL_USERNAME`, `KAFKA_SSL_CA_LOCATION` and so on. Other `KAFKA_*`
variables and empty values are ignored. Pass the same set to a role builder
for its keys:

```rust,compile
use krafka::{Kafka, Properties};

let env = Properties::from_env();
let kafka = Kafka::builder_from_env()?.connect().await?;
let producer = kafka.producer().properties(&env)?.build().await?;
```

## Performance Tuning Profiles

### High Throughput Producer

```rust,compile
use krafka::producer::Acks;
use krafka::Compression;
use std::time::Duration;

let producer = kafka
    .producer()
    .acks(Acks::All)
    .compression(Compression::Lz4)
    .batch_size(1024 * 1024)
    .linger(Duration::from_millis(50))
    .build()
    .await?;
```

### Low Latency Producer

```rust,compile
use krafka::producer::Acks;
use std::time::Duration;

let producer = kafka
    .producer()
    .acks(Acks::Leader)
    .idempotent(false) // idempotence needs acks = All
    .linger(Duration::ZERO)
    .build()
    .await?;
```

### High Throughput Consumer

```rust,compile
let consumer = kafka
    .consumer("high-throughput")
    .fetch_max_bytes(100 * 1024 * 1024)
    .max_partition_fetch_bytes(10 * 1024 * 1024)
    .max_poll_records(10_000)
    .build()
    .await?;
```

### Low Latency Consumer

```rust,compile
use std::time::Duration;

let consumer = kafka
    .consumer("low-latency")
    .fetch_min_bytes(1)
    .fetch_max_wait(Duration::from_millis(10))
    .max_poll_records(10)
    .build()
    .await?;
```

+++
title = "Migrating from rdkafka"
description = "Replace rust-rdkafka with a pure-Rust Kafka client: librdkafka properties, defaults that differ, and FutureProducer and StreamConsumer equivalents."
weight = 24

[extra]
slug_id = "migrating-from-rdkafka"
seo_title = "Migrate from rust-rdkafka to a Pure-Rust Kafka Client"
+++

krafka is an alternative to [rdkafka](https://crates.io/crates/rdkafka) that
links no librdkafka and no OpenSSL: a Tokio-native client written in Rust,
with rustls for TLS. Porting keeps your configuration keys
(`ClientConfig` properties are accepted as-is), maps `FutureProducer` to
`Producer::send`, `StreamConsumer` to `Consumer::recv` or `stream()`, and the
admin client to `kafka.admin()`. Check the [defaults that
differ](#defaults-and-behaviour-that-differ) first: the default partitioner and
isolation level are not librdkafka's.

This guide compares against [rdkafka 0.39](https://crates.io/crates/rdkafka/0.39.0)
and the [librdkafka 2.12.1 defaults](https://github.com/confluentinc/librdkafka/blob/v2.12.1/CONFIGURATION.md).

- Connection settings go on the `Kafka` handle; role settings on
  `kafka.producer()`, `kafka.consumer(group)` or `kafka.admin()`. Every client
  built from one handle shares its connection pool and metadata cache, where
  each rdkafka client is a separate librdkafka instance with its own threads.
- Setters never fail. `validate()` checks the settings offline; `connect()`
  and `build()` check them again. Each fails with `KrafkaError::Config`
  naming the setting, where librdkafka rejects a value in `rd_kafka_conf_set`.
- Every call is `async`. Delivery results are futures, not callbacks; no poll
  loop keeps a producer alive and no background thread runs per client.

## Property mapping

The quickest port keeps the keys. `Kafka::builder_from_properties` reads the
connection and security keys, each role builder's `properties` (or `set(key,
value)`) its own, and each skips the others' keys, so one set serves every
client:

```rust,compile
use krafka::{Kafka, Properties};

let mut props = Properties::new();
props.insert("bootstrap.servers", "kafka1:9092");
props.insert("linger.ms", "5");
props.insert("compression.type", "lz4");
props.insert("group.id", "orders");
props.insert("auto.offset.reset", "earliest");
let kafka = Kafka::builder_from_properties(&props)?.connect().await?;
let producer = kafka.producer().properties(&props)?.build().await?;
let consumer = kafka
    .consumer(props.get("group.id").unwrap_or("orders"))
    .properties(&props)?
    .build()
    .await?;
```

A key krafka does not know fails with the closest supported key
(`lingr.ms` → `linger.ms`); a key krafka refuses names the reason and the
alternative. No error repeats a value. `Properties::from_file` reads a
`.properties` file, and `Properties::from_env` reads `KAFKA_LINGER_MS` as
`linger.ms`.

Every key, by its Java name, with the librdkafka spellings that mean the same
setting. Durations are milliseconds.

<!-- generated:properties -->
| Property | Also accepted | krafka |
|---|---|---|
| `bootstrap.servers` | `metadata.broker.list` | `Kafka::builder(..)` |
| `client.id` | — | `KafkaBuilder::client_id` |
| `request.timeout.ms` | `socket.timeout.ms` | `KafkaBuilder::request_timeout` |
| `socket.connection.setup.timeout.ms` | — | `KafkaBuilder::connect_timeout` |
| `metadata.max.age.ms` | `topic.metadata.refresh.interval.ms` | `KafkaBuilder::metadata_max_age` |
| `metadata.max.idle.ms` | — | `KafkaBuilder::metadata_topic_cache_ttl` |
| `bootstrap.resolve.timeout.ms` | — | `KafkaBuilder::bootstrap_resolve_timeout` |
| `metadata.recovery.strategy` | — | `KafkaBuilder::metadata_recovery_strategy` |
| `metadata.recovery.rebootstrap.trigger.ms` | — | `KafkaBuilder::metadata_recovery_rebootstrap_trigger` |
| `allow.auto.create.topics` | — | `KafkaBuilder::allow_auto_create_topics` |
| `send.buffer.bytes` | `socket.send.buffer.bytes` | `KafkaBuilder::socket_send_buffer` |
| `receive.buffer.bytes` | `socket.receive.buffer.bytes` | `KafkaBuilder::socket_receive_buffer` |
| `connections.max.idle.ms` | — | `KafkaBuilder::connections_max_idle` |
| `max.in.flight.requests.per.connection` | `max.in.flight` | `KafkaBuilder::max_in_flight_requests` |
| `socket.nagle.disable` | — | `KafkaBuilder::tcp_nodelay` |
| `client.dns.lookup` | — | accepted: `use_all_dns_ips` is krafka's behaviour |
| `security.protocol` | — | `KafkaBuilder::security` |
| `sasl.mechanism` | `sasl.mechanisms` | `AuthConfig` constructor |
| `sasl.jaas.config` | — | PLAIN, SCRAM, OAUTHBEARER and MSK IAM login modules |
| `sasl.username` | — | PLAIN and SCRAM username |
| `sasl.password` | — | PLAIN and SCRAM password |
| `sasl.oauthbearer.token.endpoint.url` | — | `OidcTokenProvider::builder` (`oauth-oidc`) |
| `sasl.oauthbearer.client.credentials.client.id` | `sasl.oauthbearer.client.id` | `ClientCredentials::secret` (`oauth-oidc`) |
| `sasl.oauthbearer.client.credentials.client.secret` | `sasl.oauthbearer.client.secret` | `ClientCredentials::secret` (`oauth-oidc`) |
| `sasl.oauthbearer.scope` | — | `OidcTokenProviderBuilder::scope` (`oauth-oidc`) |
| `sasl.oauthbearer.assertion.file` | — | `AssertionSource::file`: a client assertion, or the jwt-bearer grant (`oauth-oidc`) |
| `sasl.oauthbearer.jwt.retriever.class` | — | accepted: `JwtBearerJwtRetriever` selects the jwt-bearer grant, `ClientCredentialsJwtRetriever` the default |
| `sasl.oauthbearer.assertion.private.key.file` | `sasl.oauthbearer.assertion.private.key.passphrase`, `sasl.oauthbearer.assertion.algorithm`, `sasl.oauthbearer.assertion.template.file`, `sasl.oauthbearer.assertion.claim.iss`, `sasl.oauthbearer.assertion.claim.sub`, `sasl.oauthbearer.assertion.claim.aud`, `sasl.oauthbearer.assertion.claim.exp.seconds`, `sasl.oauthbearer.assertion.claim.nbf.seconds`, `sasl.oauthbearer.assertion.claim.jti.include` | refused: krafka sends pre-signed assertions |
| `sasl.oauthbearer.method` | — | accepted: `oidc` |
| `sasl.login.callback.handler.class` | — | accepted: the OAuth login handler, built in |
| `sasl.client.callback.handler.class` | — | accepted: the MSK IAM handler, built in |
| `ssl.ca.location` | — | `TlsConfig::with_ca_cert` |
| `ssl.truststore.location` | — | `TlsConfig::with_ca_cert` (`ssl.truststore.type=PEM`) |
| `ssl.truststore.certificates` | — | `TlsConfig::with_ca_cert_pem` |
| `ssl.truststore.type` | — | `PEM` only |
| `ssl.crl.location` | — | `TlsConfig::with_crl` with `with_crl_leaf_only` |
| `ssl.certificate.location` | — | `TlsConfig::with_client_cert` |
| `ssl.key.location` | — | `TlsConfig::with_client_cert` |
| `ssl.keystore.certificate.chain` | — | `TlsConfig::with_client_cert_pem` |
| `ssl.keystore.key` | — | `TlsConfig::with_client_cert_pem` |
| `ssl.keystore.type` | — | `PEM` only |
| `ssl.key.password` | — | `TlsConfig::with_client_key_password` (`tls-encrypted-keys`) |
| `ssl.endpoint.identification.algorithm` | — | accepted: `https` |
| `enable.ssl.certificate.verification` | — | accepted: `true` |
| `acks` | `request.required.acks` | `ProducerBuilder::acks` |
| `compression.type` | `compression.codec` | `ProducerBuilder::compression` |
| `compression.gzip.level` | — | `ProducerBuilder::compression_level` |
| `compression.zstd.level` | `compression.level` | `ProducerBuilder::compression_level` |
| `batch.size` | — | `ProducerBuilder::batch_size` |
| `linger.ms` | `queue.buffering.max.ms` | `ProducerBuilder::linger` |
| `delivery.timeout.ms` | `message.timeout.ms` | `ProducerBuilder::delivery_timeout` |
| `retry.backoff.ms` | — | `ProducerBuilder::retry_backoff`, `AdminClient::retry_backoff` |
| `max.request.size` | `message.max.bytes` | `ProducerBuilder::max_request_size` |
| `enable.idempotence` | — | `ProducerBuilder::idempotent` |
| `max.block.ms` | — | `ProducerBuilder::max_block` |
| `buffer.memory` | — | `ProducerBuilder::buffer_memory` |
| `partitioner.rack.aware` | — | `ProducerBuilder::partitioner_rack_aware` |
| `partitioner.adaptive.partitioning.enable` | — | `true` only; `partitioner(RoundRobinPartitioner::new())` ignores load |
| `transaction.timeout.ms` | — | `ProducerBuilder::transaction_timeout` |
| `transaction.two.phase.commit.enable` | — | `ProducerBuilder::two_phase_commit` |
| `auto.offset.reset` | — | `ConsumerBuilder::auto_offset_reset` |
| `enable.auto.commit` | — | `ConsumerBuilder::enable_auto_commit` |
| `auto.commit.interval.ms` | — | `ConsumerBuilder::auto_commit_interval` |
| `fetch.min.bytes` | — | `ConsumerBuilder::fetch_min_bytes`, `ShareConsumerBuilder::fetch_min_bytes` |
| `fetch.max.bytes` | — | `ConsumerBuilder::fetch_max_bytes`, `ShareConsumerBuilder::fetch_max_bytes` |
| `max.partition.fetch.bytes` | `fetch.message.max.bytes` | `ConsumerBuilder::max_partition_fetch_bytes` |
| `fetch.max.wait.ms` | `fetch.wait.max.ms` | `ConsumerBuilder::fetch_max_wait`, `ShareConsumerBuilder::fetch_max_wait` |
| `max.poll.records` | — | `ConsumerBuilder::max_poll_records`, `ShareConsumerBuilder::max_poll_records` |
| `max.poll.interval.ms` | — | `ConsumerBuilder::max_poll_interval` |
| `session.timeout.ms` | — | `ConsumerBuilder::session_timeout` |
| `heartbeat.interval.ms` | — | `ConsumerBuilder::heartbeat_interval` |
| `isolation.level` | — | `ConsumerBuilder::isolation_level` |
| `partition.assignment.strategy` | — | `ConsumerBuilder::partition_assignment_strategies` |
| `group.protocol` | — | `ConsumerBuilder::group_protocol` |
| `group.remote.assignor` | — | `ConsumerBuilder::group_remote_assignor` |
| `group.instance.id` | — | `ConsumerBuilder::group_instance_id` |
| `client.rack` | — | `client_rack` on the producer, consumer and share consumer |
| `share.acknowledgement.mode` | — | `ShareConsumerBuilder::acknowledgement_mode` |
| `share.acquire.mode` | — | `ShareConsumerBuilder::acquire_mode` |
| `default.api.timeout.ms` | — | `AdminClient::default_api_timeout` |
| `enable.metrics.push` | — | `metrics_push` on every client |
| `group.id` | — | skipped: pass it to `Kafka::consumer` |
| `transactional.id` | — | skipped: pass it to `build_transactional` |
| `key.serializer` | `value.serializer` | skipped: serialize in the application |
| `key.deserializer` | `value.deserializer` | skipped: `ConsumerBuilder::key_deserializer` |
| `retries` | `message.send.max.retries` | use `delivery.timeout.ms` |
| `batch.num.messages` | — | use `batch.size` |
| `queue.buffering.max.messages` | `queue.buffering.max.kbytes` | use `buffer.memory` |
| `compression.lz4.level` | — | unsupported |
| `partitioner.availability.timeout.ms` | — | refused: a partition is busy while a batch is unresolved |
| `partitioner.class` | `interceptor.classes` | `partitioner` / `interceptor` in code |
| `sasl.kerberos.service.name` | `sasl.kerberos.principal`, `sasl.kerberos.keytab` | unsupported |
| `ssl.keystore.location` | `ssl.keystore.password`, `ssl.truststore.password` | use the PEM keys |
| `schema.registry.*` | `basic.auth.*`, `bearer.auth.*` | skipped: read by your serializers |
<!-- /generated -->

### Defaults and behaviour that differ

"Same" means the krafka default equals the librdkafka one.

| librdkafka property | Default (librdkafka → krafka) and behaviour |
|---|---|
| `client.id` | `rdkafka` → `"krafka"`; one id for every client of the handle — build a second handle for a second id |
| `sasl.mechanism` | `GSSAPI` → required with a SASL protocol; GSSAPI/Kerberos is not implemented, see the [protocol page](@/docs/protocol.md#not-implemented) |
| `ssl.ca.location` | OpenSSL's default CA path (or `probe`) → Mozilla (WebPKI) roots compiled into the binary; `TlsConfig::with_native_roots` (feature `native-tls-roots`) reads the platform store |
| `request.timeout.ms` | 30 s, same. In librdkafka this is the producer's broker-enforced ack timeout; in krafka it is the client-side bound on every request of every client, and must be at least `socket.connection.setup.timeout.ms` |
| `socket.timeout.ms` | 60 s → 30 s; an alias of `request.timeout.ms` |
| `socket.keepalive.enable` | `false` → on, 60 s: `KafkaBuilder::tcp_keepalive(Some(interval))`; `None` turns keepalive off |
| `metadata.max.age.ms` | 15 min → 5 min |
| `max.in.flight.requests.per.connection` | 1 000 000 → 10, a per-connection cap for every request type. It does not affect produce ordering: the producer keeps at most one batch per partition on the wire and at most 5 produce requests per broker. See [Producer › One request per broker, one batch per partition](@/docs/producer.md#one-request-per-broker-one-batch-per-partition) |
| `api.version.request` | `true` → always on. `ApiVersions` negotiation always runs; see [Protocol › Version Negotiation](@/docs/protocol.md#version-negotiation) |
| `statistics.interval.ms` | `0` (off) → on demand: call `metrics()` on any client, or on the `Kafka` handle for the sum, and `prometheus_text()` to render it. See [Metrics](@/docs/metrics.md) |
| `enable.metrics.push` | `true` → `true` for the producer and consumers, `false` for the admin client (KIP-714) |
| `enable.idempotence` | `false` → `true`; requires `acks=all` |
| `batch.size` | 1 000 000 B → 16 KiB. A batch is bounded by bytes only |
| `delivery.timeout.ms` | 300 s → 120 s; must be at least `linger.ms` plus `request.timeout.ms`. It is the only bound on retries |
| `queue.buffering.max.kbytes` | 1 048 576 KiB → 32 MiB of `buffer.memory`; `send`/`enqueue` wait for space up to `max.block.ms`, then fail with `KrafkaError::Timeout` |
| `compression.type` | `none`, same. Encoding zstd needs the `zstd` feature; `ProducerBuilder::topic_compression` overrides it per topic |
| `partitioner` | `consistent_random` (CRC32 of the key) → murmur2 of the key, sticky batches for keyless records — librdkafka's `murmur2_random`. **Keyed records land on different partitions** than under librdkafka's default; switch the rdkafka application to `partitioner=murmur2_random` before migrating if per-key placement must carry over. Keyless records also avoid partitions with an unresolved batch. A custom partitioner is `ProducerBuilder::partitioner` |
| `transactional.id` | `build_transactional(id)` instead of `build()`, returning a `TransactionalProducer` |
| `group.id` | the argument of `kafka.consumer(group)`; `kafka.consumer_without_group()` for a consumer that assigns its own partitions and commits nothing |
| `auto.offset.reset` | `largest`, same (`latest`); `error` is `none` |
| `enable.auto.commit` | `true`, same. Auto-commit writes each partition's position: the offset after the last record handed to the application |
| `max.poll.interval.ms` | 300 s, same. Exceeding it leaves the group; the next `poll()`/`recv()` reports the loss and rejoins |
| `isolation.level` | **`read_committed` → `read_uncommitted`.** Set `read_committed` explicitly if the rdkafka application relied on the default to hide aborted transactions |
| `partition.assignment.strategy` | `range,roundrobin` → `range,cooperative-sticky`. Both advertise `range`, so a group of rdkafka and krafka members agrees on it during a rolling migration |

## The same settings in code

Each block starts from `Kafka::builder(bootstrap)` and sets every krafka
setting the tables name for that client. Values are examples, not
recommendations.

### Producer

```rust,compile
use krafka::auth::{AuthConfig, TlsConfig};
use krafka::producer::{Acks, RoundRobinPartitioner};
use krafka::{Compression, Kafka, Record};
use std::time::Duration;

// ssl.ca.location, ssl.certificate.location, ssl.key.location, ssl.key.password
let tls = TlsConfig::new()
    .with_ca_cert("/etc/kafka/ca.pem")
    .with_client_cert("/etc/kafka/client.pem", "/etc/kafka/client.key")
    .with_client_key_password("key-passphrase");

// security.protocol=SASL_SSL, sasl.mechanism=SCRAM-SHA-512, sasl.username, sasl.password
let security = AuthConfig::sasl_scram_sha512("orders", "secret").with_tls(tls);

let kafka = Kafka::builder("kafka1:9093,kafka2:9093") // bootstrap.servers
    .client_id("orders-service") // client.id
    .security(security)
    .request_timeout(Duration::from_secs(30)) // request.timeout.ms, socket.timeout.ms
    .tcp_keepalive(Some(Duration::from_secs(60))) // socket.keepalive.enable
    .metadata_max_age(Duration::from_secs(300)) // metadata.max.age.ms
    .max_in_flight_requests(10) // max.in.flight.requests.per.connection
    .connect()
    .await?;

let producer = kafka
    .producer()
    .acks(Acks::All) // acks
    .idempotent(true) // enable.idempotence
    .compression(Compression::Lz4) // compression.type
    .topic_compression("audit", Compression::Gzip) // topic compression.codec
    .linger(Duration::from_millis(5)) // linger.ms
    .batch_size(64 * 1024) // batch.size
    .delivery_timeout(Duration::from_secs(120)) // delivery.timeout.ms
    .retry_backoff(Duration::from_millis(100)) // retry.backoff.ms
    .buffer_memory(32 * 1024 * 1024) // queue.buffering.max.kbytes
    .max_block(Duration::from_secs(60))
    .client_rack("use1-az1") // client.rack
    .partitioner_rack_aware(true)
    .metrics_push(true) // enable.metrics.push
    .build()
    .await?;

// partitioner: a custom one replaces the built-in murmur2 partitioner.
let round_robin = kafka
    .producer()
    .partitioner(RoundRobinPartitioner::new())
    .build()
    .await?;

// transactional.id, transaction.timeout.ms
let transactional = kafka
    .producer()
    .transaction_timeout(Duration::from_secs(60))
    .build_transactional("orders-service-tx-1")
    .await?;

producer.send(Record::new("orders", "created").key("order-42")).await?;
```

### Consumer

```rust,compile
use krafka::auth::{AuthConfig, TlsConfig};
use krafka::consumer::{
    AutoOffsetReset, GroupProtocol, IsolationLevel, PartitionAssignmentStrategy,
};
use krafka::Kafka;
use std::time::Duration;

let kafka = Kafka::builder("kafka1:9093,kafka2:9093") // bootstrap.servers
    .client_id("orders-reader") // client.id
    .security(AuthConfig::sasl_plain("reader", "secret").with_tls(TlsConfig::new()))
    .connect()
    .await?;

let consumer = kafka
    .consumer("orders") // group.id
    .group_instance_id("orders-reader-1") // group.instance.id
    .group_protocol(GroupProtocol::Classic) // group.protocol
    .auto_offset_reset(AutoOffsetReset::Earliest) // auto.offset.reset
    .enable_auto_commit(true) // enable.auto.commit
    .auto_commit_interval(Duration::from_secs(5)) // auto.commit.interval.ms
    .session_timeout(Duration::from_secs(45)) // session.timeout.ms
    .heartbeat_interval(Duration::from_secs(3)) // heartbeat.interval.ms
    .max_poll_interval(Duration::from_secs(300)) // max.poll.interval.ms
    .fetch_min_bytes(1) // fetch.min.bytes
    .fetch_max_wait(Duration::from_millis(500)) // fetch.wait.max.ms
    .fetch_max_bytes(50 * 1024 * 1024) // fetch.max.bytes
    .max_partition_fetch_bytes(1024 * 1024) // max.partition.fetch.bytes
    .topic_fetch_max_bytes("images", 8 * 1024 * 1024)
    .isolation_level(IsolationLevel::ReadCommitted) // isolation.level
    .partition_assignment_strategies([
        PartitionAssignmentStrategy::Range,
        PartitionAssignmentStrategy::CooperativeSticky,
    ]) // partition.assignment.strategy
    .client_rack("use1-az1") // client.rack
    .metrics_push(true) // enable.metrics.push
    .build()
    .await?;

// group.protocol=consumer with group.remote.assignor (KIP-848)
let next_gen = kafka
    .consumer("orders-v2")
    .group_protocol(GroupProtocol::Consumer)
    .group_remote_assignor("uniform")
    .build()
    .await?;

// A single strategy, and a consumer with no group.id
let eager = kafka
    .consumer("audit")
    .partition_assignment_strategy(PartitionAssignmentStrategy::RoundRobin)
    .build()
    .await?;
let standalone = kafka.consumer_without_group().build().await?;

// statistics.interval.ms: pull a snapshot when you want one
let metrics = consumer.metrics();
let scrape = metrics.prometheus_text();
```

### Admin client

```rust,compile
use krafka::admin::{CreateTopicsOptions, ListTopicsOptions, NewTopic};
use krafka::auth::{AuthConfig, TlsConfig};
use krafka::Kafka;
use std::time::Duration;

let kafka = Kafka::builder("kafka1:9093,kafka2:9093") // bootstrap.servers
    .client_id("orders-admin") // client.id
    .security(AuthConfig::ssl(TlsConfig::new().with_ca_cert("/etc/kafka/ca.pem")))
    .connect()
    .await?;

let admin = kafka
    .admin()
    .default_api_timeout(Duration::from_secs(60))
    .retry_backoff(Duration::from_millis(100)) // retry.backoff.ms
    .metrics_push(true); // enable.metrics.push

let results = admin
    .create_topics(
        [NewTopic::new("orders", 6, 3)?],
        CreateTopicsOptions::default().timeout(Duration::from_secs(30)),
    )
    .await?;
for (topic, result) in results {
    result?;
}
let topics = admin.list_topics(ListTopicsOptions::default()).await?;
```

## Type mapping

The rdkafka fragments are shown for orientation and are not compiled.

### `ClientConfig` → `Kafka::builder` and a role builder

```rust,ignore
// rdkafka
let producer: FutureProducer = ClientConfig::new().set("bootstrap.servers", "kafka1:9092").set("linger.ms", "5").create()?;
let consumer: StreamConsumer = ClientConfig::new().set("bootstrap.servers", "kafka1:9092").set("group.id", "orders").create()?;
```

```rust,compile
use krafka::Kafka;
use std::time::Duration;

let kafka = Kafka::builder("kafka1:9092").connect().await?;
let producer = kafka.producer().linger(Duration::from_millis(5)).build().await?;
let consumer = kafka.consumer("orders").build().await?;
```

The two clients share one connection pool and one metadata cache, so the
connection settings are written once; a second identity or other credentials
is a second `Kafka` handle.

### `FutureProducer` → `Producer::send` / `Producer::enqueue`

```rust,ignore
// rdkafka
let delivery = producer.send(FutureRecord::to("orders").key("order-42").payload("created"), Duration::from_secs(5)).await;
```

```rust,compile
use krafka::Record;
use std::time::Duration;

// Wait for the acknowledgement, like awaiting FutureProducer::send.
let metadata = producer.send(Record::new("orders", "created").key("order-42")).await?;
println!("partition {} offset {}", metadata.partition, metadata.offset);

// Return once queued, like FutureProducer::send_result: the DeliveryHandle
// resolves to the broker's answer. Produce order is enqueue order.
let handle = producer.enqueue(Record::new("orders", "updated").key("order-42")).await?;
let partition = handle.partition();
let metadata = tokio::time::timeout(Duration::from_secs(30), handle)
    .await
    .map_err(|_| KrafkaError::timeout("waiting for the acknowledgement"))??;
```

There is no per-call `queue_timeout`: waiting for metadata and buffer memory is
bounded by the producer's `max_block`, and a failed delivery returns a
`KrafkaError`, not the record (rdkafka hands back the `OwnedMessage`), so keep
the record yourself if you resend it. `KrafkaError::DeliveryTimeout` says
whether the record may have been written (`possibly_written`).

### `StreamConsumer` → `Consumer::recv` and `Consumer::stream`

```rust,ignore
// rdkafka
loop {
    let message = consumer.recv().await?;
}
```

```rust,compile
// StreamExt comes from the `futures` crate.
use futures::StreamExt;

consumer.subscribe(["orders"]).await?;
while let Some(record) = consumer.recv().await? {
    println!("{}-{}@{}", record.topic, record.partition, record.offset);
}

let mut stream = consumer.stream();
while let Some(record) = stream.next().await {
    let record = record?;
}
```

`recv()` returns `Ok(None)` once the consumer is closed, from this task or
another, so the loop ends instead of blocking; both are cancel safe: a dropped
`recv()` loses no record and moves no position.

### `BaseConsumer` → `Consumer::poll`

```rust,ignore
// rdkafka
if let Some(result) = consumer.poll(Duration::from_millis(100)) {
    let message = result?;
}
```

```rust,compile
use std::time::Duration;

for record in consumer.poll(Duration::from_millis(100)).await? {
    println!("{:?}", record.value_str());
}
```

`poll` returns a batch of up to `max_poll_records` (default 500) instead of one
message, and an empty batch when the timeout passes; rebalances, rebalance
listener callbacks and auto-commit run inside it.

### `AdminClient` → `kafka.admin()`

```rust,ignore
// rdkafka
let admin: AdminClient<DefaultClientContext> = ClientConfig::new().set("bootstrap.servers", "kafka1:9092").create()?;
let results = admin.create_topics(&[NewTopic::new("orders", 6, TopicReplication::Fixed(3))], &AdminOptions::new()).await?;
```

```rust,compile
use krafka::admin::{CreateTopicsOptions, NewTopic};

let admin = kafka.admin();
let results = admin
    .create_topics([NewTopic::new("orders", 6, 3)?], CreateTopicsOptions::default())
    .await?;
```

`kafka.admin()` creates no connection of its own and contacts no broker until
its first call. `AdminOptions` becomes one options struct per call, whose
`timeout` bounds the whole call; results come back keyed by topic name. See
[Admin Client](@/docs/admin.md).

### `Message` / `BorrowedMessage` → `ConsumerRecord`

```rust,ignore
// rdkafka
let payload = message.payload_view::<str>();
let owned = message.detach();
```

```rust,compile
if let Some(record) = consumer.recv().await? {
    let value: Option<&str> = record.value_str();
    let key = record.key.clone(); // Option<bytes::Bytes>
    let trace = record.headers.get_str("traceparent");
    let (topic, partition, offset) = (record.topic.clone(), record.partition, record.offset);
}
```

A `ConsumerRecord` is owned: its fields are public, key and value are
`bytes::Bytes`, and it outlives the consumer call that returned it, so there is
no `detach()`.

### `OwnedHeaders` → `krafka::Headers`

```rust,ignore
// rdkafka
let headers = OwnedHeaders::new().insert(Header { key: "traceparent", value: Some("00-…") });
```

```rust,compile
use krafka::{Headers, Record};

let record = Record::new("orders", "created")
    .header("traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
    .null_header("deleted-by");
let headers: &Headers = &record.headers;
```

`Headers` is the same type on a produced `Record` and a `ConsumerRecord`:
order and duplicate keys are kept, and `None` is a null value, distinct from an
empty one. `get` and `get_str` return the last header with a key, as Java's
`lastHeader` does; `get_all` returns every one, and iterating yields
`(&str, Option<&Bytes>)`. A consumed key points into the fetched bytes.

### rdkafka error codes → `KrafkaError` predicates

```rust,ignore
// rdkafka
match error.rdkafka_error_code() {
    Some(RDKafkaErrorCode::QueueFull) => { /* back off */ }
    _ => {}
}
```

```rust,compile
use krafka::Record;

match producer.send(Record::new("orders", "created")).await {
    Ok(_) => {}
    Err(KrafkaError::DeliveryTimeout { possibly_written, .. }) => {
        // The whole delivery budget is spent; possibly_written says whether a resend may duplicate.
    }
    Err(e) if e.is_fatal() => return Err(e), // rebuild the client
    Err(e) if e.is_retriable() => {}         // try the operation again
    Err(e) if e.requires_abort() => {}       // abort the open transaction
    Err(e) => return Err(e),
}
```

`is_retriable()`, `is_fatal()` and `requires_abort()` correspond to
`RDKafkaError::is_retriable`, `is_fatal` and `txn_requires_abort`. A broker
error code is `KrafkaError::Broker { code, .. }` with `code` a
`krafka::error::ErrorCode`. There is no `QueueFull`: `send` and `enqueue` wait
for buffer memory up to `max_block` and then fail with `KrafkaError::Timeout`.
See [Error Handling](@/docs/errors.md).

### `commit_consumer_state` / `CommitMode` → `commit` / `commit_offsets`

```rust,ignore
// rdkafka
consumer.commit_consumer_state(CommitMode::Async)?;
consumer.commit_message(&message, CommitMode::Sync)?;
```

```rust,compile
use krafka::consumer::{OffsetAndMetadata, TopicPartition};

// commit_consumer_state: the position of every assigned partition.
consumer.commit().await?;

// commit / commit_message: exactly these offsets (the next offset to read).
if let Some(record) = consumer.recv().await? {
    let partition = TopicPartition::new(record.topic.to_string(), record.partition);
    let next = OffsetAndMetadata::new(record.offset + 1);
    consumer.commit_offsets([(partition, next)]).await?;
}
```

There is no `CommitMode`: each commit is a future that completes when the
coordinator answers, and commits from one consumer are sent one at a time in
call order. Periodic background commits are `enable_auto_commit`.

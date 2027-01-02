+++
title = "krafka | Apache Kafka client for Rust and Python asyncio"
description = "Pure-Rust Apache Kafka client for Tokio, without librdkafka: exactly-once transactions, KIP-848 consumer groups, share groups, admin, and Python bindings."
template = "index.html"

[extra]
tagline = "Apache Kafka client for Rust and Tokio"
lede = "Produce and consume records, run transactions and manage Kafka topics from Rust or Python asyncio. Supports Apache Kafka 3.9+ and Redpanda without librdkafka."

[[extra.pillars]]
title = "Build requirements"
body = "The build needs Rust and a C compiler. It links neither librdkafka nor OpenSSL."

[[extra.pillars]]
title = "Bounded decoding"
body = "Decoders check lengths against the available bytes and return an error for malformed broker responses."

[[extra.pillars]]
title = "Consumer groups"
body = "Choose classic or KIP-848 consumer groups for partition assignment, or use share groups to acknowledge individual records."

[[extra.pillars]]
title = "Delivery guarantees"
body = "Producers are idempotent by default. A delivery timeout tells you whether the record may have been written."

[[extra.faq]]
q = "Does krafka need librdkafka?"
a = "No. krafka implements the Kafka protocol in Rust. The build needs Rust and a C compiler, and links neither librdkafka nor OpenSSL."

[[extra.faq]]
q = "Is krafka an alternative to rust-rdkafka?"
a = "Yes. rust-rdkafka wraps the C library librdkafka; krafka is written in Rust on Tokio. The [migration guide](https://hupe1980.github.io/krafka/docs/migrating-from-rdkafka/) maps librdkafka properties and `FutureProducer`/`StreamConsumer` calls."

[[extra.faq]]
q = "Does krafka support KIP-848 consumer groups and share groups?"
a = "Yes. The default `GroupProtocol::Auto` runs the KIP-848 protocol where the broker serves it (Kafka 4.0+) and the classic protocol otherwise. `ShareConsumer` joins KIP-932 share groups on Kafka 4.2+."

[[extra.faq]]
q = "Does connecting to Kafka load every topic?"
a = "No. krafka discovers brokers first and fetches partition metadata on demand. Listing topics scans the catalog without caching every partition."

[[extra.faq]]
q = "Can describing a Kafka topic create it?"
a = "Not in krafka. `describe_topic`, `describe_topics` and other admin lookups always tell the broker not to create the topic, even when `allow_auto_create_topics` is on. A missing topic returns `UnknownTopicOrPartition`."

[[extra.faq]]
q = "How do I check whether my Kafka principal may write to a topic?"
a = "Describe the topic with `include_authorized_operations(true)` and test `authorized_operations` for `AclOperation::Write`. It works on Kafka and, through Metadata, on Redpanda (tested with v26.3). `None` means the broker did not report operations, not that they were denied. See [checking permissions](https://hupe1980.github.io/krafka/docs/admin/#checking-permissions)."

[[extra.faq]]
q = "Does Kafka consumer polling wait for every broker?"
a = "No. In krafka, `poll()` can return records from one broker while others wait for data. Each consumer keeps at most one fetch per broker across polls."

[[extra.faq]]
q = "Is there a Python asyncio Kafka client built on krafka?"
a = "Yes. `pip install krafka` installs an asyncio producer, transactional producer, consumer and admin client, one abi3 wheel per platform with no librdkafka. See the [Python guide](https://hupe1980.github.io/krafka/docs/python/)."

[[extra.faq]]
q = "Which Kafka versions does krafka support?"
a = "Apache Kafka 3.9 and later. KIP-848 consumer groups need Kafka 4.0, share groups Kafka 4.2."

[[extra.faq]]
q = "Does krafka work with Redpanda?"
a = "Yes, without any setting: idempotent and transactional producers, consumer groups and admin. Every change is tested against a real Redpanda release. Share groups need Apache Kafka 4.2. See [Redpanda](https://hupe1980.github.io/krafka/docs/protocol/#redpanda)."

[[extra.faq]]
q = "How do I validate Kafka client configuration without a broker?"
a = "Call `validate()` on a builder. `Kafka::builder(..).producer().validate()` runs every check `build()` runs, including those that combine connection and producer settings, with no broker, network or async runtime. Python clients run the same checks in their constructors. See [validation](https://hupe1980.github.io/krafka/docs/configuration/#validation)."

[[extra.faq]]
q = "Why does committing an empty Kafka transaction fail with INVALID_TXN_STATE?"
a = "Kafka 3.9 to 4.4 refuse to end a transaction their coordinator never saw. krafka, like the Java client, commits or aborts a transaction that sent nothing without contacting the coordinator, so an empty or early-aborted transaction succeeds on every supported broker."

[[extra.faq]]
q = "Does one slow Kafka broker block the whole producer?"
a = "Not for keyless records in krafka. The default partitioner prefers partitions without an unacknowledged batch, so a stalled broker receives little new data and does not fill `buffer_memory`. Records with a key always go to their key's partition. See [partitioning](https://hupe1980.github.io/krafka/docs/producer/#default-partitioning)."

[[extra.faq]]
q = "Does krafka support post-quantum TLS for Kafka?"
a = "Yes, by default. TLS 1.3 offers the hybrid X25519MLKEM768 key exchange first. A broker without it, such as one on Java 17 or 21, uses secp384r1 with no extra round trip. See [key exchange](https://hupe1980.github.io/krafka/docs/authentication/#key-exchange-and-post-quantum)."

[[extra.faq]]
q = "Which TLS crypto library does krafka use, and can I choose another?"
a = "rustls with aws-lc-rs. The `ring` feature selects ring, and `rustls-no-provider` lets your application install any rustls `CryptoProvider`. See [crypto backend](https://hupe1980.github.io/krafka/docs/authentication/#crypto-backend)."

[[extra.faq]]
q = "Can a Rust Kafka client check certificate revocation lists (CRLs)?"
a = "Yes. Pass your CA's lists to `TlsConfig::with_crl`, or set `ssl.crl.location`. krafka refuses a revoked broker certificate, and a missing or expired list, and reloads lists without a restart. See [certificate revocation](https://hupe1980.github.io/krafka/docs/authentication/#certificate-revocation)."

[[extra.faq]]
q = "Why does my Kafka consumer receive no records and no error?"
a = "Usually the group starts at the end of the log, has already committed past the records, or subscribes to a topic that does not exist. A missing ACL is not silent in krafka: `poll()` and `recv()` return an error that names the topic. See [troubleshooting](https://hupe1980.github.io/krafka/docs/troubleshooting/#the-consumer-receives-nothing)."

[[extra.faq]]
q = "How do I fix MESSAGE_TOO_LARGE in a Kafka producer?"
a = "krafka splits a batch the broker refuses as too large until each part fits, also inside a transaction. The error reaches you only when a single record exceeds the topic's `max.message.bytes`: raise that limit, compress the record or store the payload elsewhere."

[[extra.faq]]
q = "Does krafka support exactly-once processing?"
a = "Yes, for Kafka-to-Kafka processing. Commit output records and consumed offsets in one transaction with `TransactionalProducer`. Downstream consumers must use `read_committed`."

[[extra.faq]]
q = "How do I abort a hanging Kafka transaction from Rust?"
a = "Call `AdminClient::fence_producers` with the transactional ID: the coordinator aborts its transaction and fences the producer. If the coordinator no longer knows the transaction, find its producer with `describe_producers` and pass it to `abort_transaction`. See [ending a transaction](https://hupe1980.github.io/krafka/docs/admin/#ending-a-transaction)."

[[extra.faq]]
q = "Why does a Kafka record have another timestamp than the producer set?"
a = "The topic has `message.timestamp.type=LogAppendTime`, so the broker replaces the timestamp with its own append time. In krafka `ConsumerRecord::timestamp_type` tells the two apart."

[[extra.faq]]
q = "How do I connect to Amazon MSK with IAM from Rust?"
a = "Enable `aws-msk` and use `AuthConfig::aws_msk_iam_auto()`. The AWS SDK discovers the region and credentials. Connections share credentials and refresh them near expiry."

[[extra.faq]]
q = "Can Kafka and an HTTP client share an OAuth token?"
a = "Yes, when the token is valid for both services. Call `OidcTokenProvider::into_cache()`, pass a clone to Kafka and use `cache.token().await?` for HTTP requests."

[[extra.faq]]
q = "How do I connect to Kafka through a SOCKS5 proxy in Rust?"
a = "Pass `ProxyConfig::new(\"bastion:1080\")` to `Kafka::builder(..).proxy(..)`, or `ProxyConfig::with_credentials` for a username and password. Every broker connection uses the proxy, which also resolves the broker hostnames. TLS and SASL run inside the tunnel. See [SOCKS5 proxy](https://hupe1980.github.io/krafka/docs/configuration/#socks5-proxy)."

[[extra.faq]]
q = "What happens when the OAuth identity provider is down?"
a = "Connections keep using the cached token until it expires. After that, an unreachable provider or a 408, 429 or 5xx answer is a retriable error, so sends and reconnects wait for it to recover. A refused credential is fatal. `FakeBroker::require_sasl_oauthbearer` lets you test this without Kafka."

[[extra.faq]]
q = "Do I need the zstd feature to read compressed Kafka records?"
a = "No. Every build decodes Zstd, gzip, Snappy and LZ4. Enable `zstd` only to produce Zstd-compressed records."

[[extra.faq]]
q = "Can I test krafka code without a Kafka cluster?"
a = "Yes. The `test-broker` feature adds an in-process fake Kafka cluster with fault injection, so tests need no Docker."

[[extra.highlights]]
label = "Protocol"
value = "Kafka 4.4"
note = "checked against Kafka schemas"

[[extra.highlights]]
label = "Unsafe blocks"
value = "0"
note = "denied crate-wide"

[[extra.highlights]]
label = "System libraries to install"
value = "0"
note = "a Rust toolchain and a C compiler are enough"

[[extra.highlights]]
label = "Fake broker"
value = "built in"
note = "test your code without Docker"
+++

## Install

```sh
cargo add krafka
cargo add tokio --features full
```

## Produce a Kafka record in Rust

Create the `orders` topic on a local Kafka broker at `localhost:9092` first.

```rust,compile
use krafka::{Kafka, Record};

#[tokio::main]
async fn main() -> krafka::Result<()> {
    let kafka = Kafka::builder("localhost:9092").connect().await?;
    let producer = kafka.producer().build().await?;

    producer.send(Record::new("orders", "hello").key("key")).await?;
    producer.close().await
}
```

## Consume records with a Kafka group

```rust,compile
use krafka::Kafka;
use krafka::consumer::AutoOffsetReset;

#[tokio::main]
async fn main() -> krafka::Result<()> {
    let kafka = Kafka::builder("localhost:9092").connect().await?;
    let consumer = kafka
        .consumer("order-processor")
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .enable_auto_commit(false)
        .build()
        .await?;

    consumer.subscribe(["orders"]).await?;
    if let Some(record) = consumer.recv().await? {
        println!("{}-{} @ {}", record.topic, record.partition, record.offset);
        consumer.commit().await?;
    }
    consumer.close().await
}
```

## Guides

- [Broker compatibility](@/docs/protocol.md#tested-broker-operations) lists tested Kafka and Redpanda operations by version and listener.
- [Test without Kafka](@/docs/testing.md#run-the-round-trip) shows how to verify delivery and committed offsets in process.
- [Authentication](@/docs/authentication.md) covers TLS, SASL, [OAuth token sharing](@/docs/authentication.md#sharing-a-bearer-token) and [Amazon MSK IAM](@/docs/authentication.md#aws-msk-iam-authentication).
- [Consumer latency](@/docs/performance.md#consumer-fetching) explains broker waits and read-ahead.
- [Metrics](@/docs/metrics.md) covers Prometheus output, tracing spans and broker telemetry.
- [Compression](@/docs/producer.md#compression) explains which codecs need a Cargo feature.
- [Exactly-once transactions](@/docs/producer.md) and [consumer groups](@/docs/consumer.md) cover delivery guarantees and rebalancing.
- [Python](@/docs/python.md) covers the asyncio package.
- [Migrating from rdkafka](@/docs/migrating-from-rdkafka.md) maps configuration and client calls.

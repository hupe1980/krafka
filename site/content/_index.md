+++
title = "krafka — Apache Kafka client for Rust and Tokio"
description = "krafka is an async Apache Kafka client for Rust and Tokio. Produce and consume records, run transactions and test without a cluster or librdkafka."
template = "index.html"

[extra]
tagline = "Apache Kafka client for Rust and Tokio"
lede = "Use krafka to produce and consume records asynchronously on Kafka 3.9+. Run transactions and test locally without librdkafka."

[[extra.pillars]]
title = "Build requirements"
body = "The default build needs Rust and a C compiler for `ring`. It links neither librdkafka nor OpenSSL."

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
a = "No. krafka implements the Kafka protocol in Rust. The default build needs Rust and a C compiler for `ring`, and links neither librdkafka nor OpenSSL."

[[extra.faq]]
q = "Which Kafka versions does krafka support?"
a = "Apache Kafka 3.9 and later. KIP-848 consumer groups need Kafka 4.0, share groups Kafka 4.2. See the broker matrix for tested Redpanda operations."

[[extra.faq]]
q = "Does krafka support exactly-once processing?"
a = "Yes, for Kafka-to-Kafka processing. Commit output records and consumed offsets in one transaction with `TransactionalProducer`. Downstream consumers must use `read_committed`."

[[extra.faq]]
q = "How do I connect to Amazon MSK with IAM from Rust?"
a = "Enable `aws-msk` and use `AuthConfig::aws_msk_iam_auto()`. The AWS SDK discovers the region and credentials. Connections share credentials and refresh them near expiry."

[[extra.faq]]
q = "Can Kafka and an HTTP client share an OAuth token?"
a = "Yes, when the token is valid for both services. Call `OidcTokenProvider::into_cache()`, pass a clone to Kafka and use `cache.token().await?` for HTTP requests."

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
note = "only ring compiles C by default"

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
        .build()
        .await?;

    consumer.subscribe(["orders"]).await?;
    while let Some(record) = consumer.recv().await? {
        println!("{}-{} @ {}", record.topic, record.partition, record.offset);
    }
    Ok(())
}
```

## Guides

- [Broker compatibility](@/docs/protocol.md#tested-broker-operations) lists tested Kafka and Redpanda operations by version and listener.
- [Test without Kafka](@/docs/testing.md#run-the-round-trip) shows how to verify delivery and committed offsets in process.
- [Authentication](@/docs/authentication.md) covers TLS, SASL, [OAuth token sharing](@/docs/authentication.md#sharing-a-bearer-token) and [Amazon MSK IAM](@/docs/authentication.md#aws-msk-iam-authentication).
- [Metrics](@/docs/metrics.md) covers Prometheus output, tracing spans and broker telemetry.
- [Compression](@/docs/configuration.md#compression-values) explains which codecs need a Cargo feature.
- [Migrating from rdkafka](@/docs/migrating-from-rdkafka.md) maps configuration and client calls.

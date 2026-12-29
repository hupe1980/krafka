+++
title = "Getting Started"
description = "Add krafka to a Tokio project, connect to Apache Kafka 3.9+, and send and receive your first records in Rust. No librdkafka or OpenSSL."
weight = 10

[extra]
slug_id = "getting-started"
seo_title = "Getting Started with Kafka in Rust"
+++

To use Apache Kafka from Rust, add `krafka` and `tokio`, build a `Kafka`
handle with `Kafka::builder("host:9092").connect()`, then create a producer
with `kafka.producer().build()` and a consumer with
`kafka.consumer("group").build()`. krafka is written in Rust and needs no
librdkafka, OpenSSL or other system library.

## Quick start

```rust,compile
use krafka::{Kafka, Record};

let kafka = Kafka::builder("localhost:9092").connect().await?;
let producer = kafka.producer().build().await?;
producer.send(Record::new("orders", "hello").key("k")).await?;

let consumer = kafka
    .consumer("my-group")
    .auto_offset_reset(krafka::consumer::AutoOffsetReset::Earliest)
    .build()
    .await?;
consumer.subscribe(["orders"]).await?;
while let Some(rec) = consumer.recv().await? { println!("{rec:?}"); }
```

One `Kafka` handle holds the connection settings and the connection pool;
every client is built from it. `Earliest` makes a new group read the record
sent just before; the default, `Latest`, would wait for the next one.

## Installation

```sh
cargo add krafka
cargo add tokio --features full

# For AWS MSK IAM authentication with the full SDK credential chain:
cargo add krafka --features aws-msk
```

### Cargo features

| Feature | Default | Adds |
|---|---|---|
| `aws-lc-rs` | yes | The `aws-lc-rs` TLS backend, with post-quantum key exchange; used when both backends are on |
| `ring` | | The `ring` TLS backend: builds faster, no post-quantum key exchange |
| `rustls-no-provider` | | No built-in TLS backend: you [install a rustls provider](@/docs/authentication.md#bring-your-own-provider), or use no TLS |
| `zstd` | | Zstd *compression* on the producer (Zstd decompression is always available) |
| `aws-msk` | | AWS MSK IAM with the AWS SDK credential chain |
| `oauth-oidc` | | The built-in OIDC token provider for SASL/OAUTHBEARER |
| `tls-encrypted-keys` | | Passphrase-encrypted PKCS#8 client keys |
| `native-tls-roots` | | The operating system's root certificates |
| `test-broker` | | The in-process fake broker in `krafka::testing` |
| `unstable-protocol` | | Protocol versions Kafka marks unstable |

gzip, Snappy and LZ4 compression, Zstd decompression, the share consumer,
SOCKS5 and client telemetry are always compiled in. The default build compiles
C only for `aws-lc-rs`; `ring` and `zstd` compile more. With
`rustls-no-provider` in place of the default features, krafka compiles no C.

## Prerequisites

- Rust 1.95 or later
- Apache Kafka 3.9 or later, or Redpanda
- A broker to connect to; for local work, a single KRaft node in Docker:

```bash
docker run -d --name kafka -p 9092:9092 apache/kafka-native:4.0.0
```

To test without a broker, see [Testing](@/docs/testing.md).

## The prelude

The examples spell out their imports. In your own code, one glob import covers
the common ones:

```rust,compile
use krafka::prelude::*;
```

`Result` is not in the prelude: krafka's alias takes one type parameter and
would shadow `std::result::Result`. Write `krafka::Result<T>`.

## Connect

Connection settings (bootstrap servers, client id, TLS and SASL, timeouts) are
set once on a `Kafka` handle; every client built from it shares its
connection pool:

```rust,compile
use krafka::Kafka;

let kafka = Kafka::builder("localhost:9092")
    .client_id("my-app")
    .connect()
    .await?;
```

`connect()` validates the settings and fetches the cluster metadata, so a
wrong address or credential fails here. The handle is cheap to clone.

A Java `client.properties` file or `KAFKA_*` environment variables work too:
`Kafka::builder_from_properties(&Properties::from_file("client.properties")?)?`
or `Kafka::builder_from_env()?`; see
[Configuration › Kafka Properties](@/docs/configuration.md#kafka-properties).

## Your First Producer

```rust,compile
use krafka::{Kafka, Record};

#[tokio::main]
async fn main() -> krafka::Result<()> {
    let kafka = Kafka::builder("localhost:9092").connect().await?;
    let producer = kafka.producer().build().await?;

    // `send` waits for the broker to acknowledge the record.
    let metadata = producer
        .send(Record::new("my-topic", "Hello, Kafka!").key("key"))
        .await?;
    println!(
        "Message sent to partition {} at offset {}",
        metadata.partition, metadata.offset
    );

    producer.close().await
}
```

## Your First Consumer

```rust,compile
use krafka::Kafka;
use krafka::consumer::AutoOffsetReset;

#[tokio::main]
async fn main() -> krafka::Result<()> {
    let kafka = Kafka::builder("localhost:9092").connect().await?;
    let consumer = kafka
        .consumer("my-group")
        .auto_offset_reset(AutoOffsetReset::Earliest) // default: Latest
        .enable_auto_commit(false) // default: on
        .build()
        .await?;
    consumer.subscribe(["my-topic"]).await?;

    // `recv` returns `None` once the consumer is closed.
    while let Some(record) = consumer.recv().await? {
        println!(
            "Received: topic={}, partition={}, offset={}, key={:?}, value={:?}",
            record.topic,
            record.partition,
            record.offset,
            record.key_str(),
            record.value_str(),
        );
        // Commit after the record is processed: a crash before this line
        // delivers it again.
        consumer.commit().await?;
    }
    Ok(())
}
```

Auto-commit commits what `recv` returned whether or not it was processed,
which is why the example turns it off. See
[Offset Commit](@/docs/consumer.md#offset-commit) for the trade-offs and
[Concurrent processing](@/docs/consumer.md#concurrent-processing) to process
records in parallel.

## Using the Admin Client

```rust,compile
use krafka::Kafka;
use krafka::admin::{CreateTopicsOptions, ListTopicsOptions, NewTopic};

#[tokio::main]
async fn main() -> krafka::Result<()> {
    let kafka = Kafka::builder("localhost:9092").connect().await?;
    let admin = kafka.admin();

    // `new` validates the topic name, so it returns a Result.
    let topic = NewTopic::new("new-topic", 3, 1)?
        .with_config("retention.ms", "86400000");

    let results = admin
        .create_topics([topic], CreateTopicsOptions::default())
        .await?;

    // One result per topic.
    for (name, result) in results {
        match result {
            Ok(created) => println!(
                "Created topic {name} with {:?} partitions",
                created.num_partitions
            ),
            Err(e) => println!("Failed to create {name}: {e}"),
        }
    }

    let topics = admin.list_topics(ListTopicsOptions::default()).await?;
    println!("Topics: {topics:?}");
    admin.close().await
}
```

## Configuration Options

See the [Configuration Reference](@/docs/configuration.md) for all available options.

### Common Producer Options

```rust,compile
use krafka::producer::Acks;
use krafka::Compression;
use std::time::Duration;

let producer = kafka
    .producer()
    .acks(Acks::All) // wait for all in-sync replicas
    .compression(Compression::Lz4)
    .batch_size(64 * 1024)
    .linger(Duration::from_millis(5))
    .build()
    .await?;
```

### Common Consumer Options

```rust,compile
use krafka::consumer::AutoOffsetReset;
use std::time::Duration;

let consumer = kafka
    .consumer("my-group")
    .auto_offset_reset(AutoOffsetReset::Earliest) // start from the beginning
    .enable_auto_commit(true)
    .auto_commit_interval(Duration::from_secs(5))
    .build()
    .await?;
```

## Next Steps

- [Cookbook](@/docs/cookbook.md): exactly-once pipelines, backpressure, dead-letter topics
- [Producer](@/docs/producer.md): batching, delivery and transactions
- [Consumer](@/docs/consumer.md): consumer groups and offsets
- [Configuration](@/docs/configuration.md): every option and its default
- [Production checklist](@/docs/production.md): what to decide before going live
- [Python](@/docs/python.md): the same client from asyncio

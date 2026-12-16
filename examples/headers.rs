//! Record headers on produce and consume.
//!
//! A producer sets headers with `Record::header`, `null_header`, or
//! `Headers::insert` in an interceptor or serializer. A consumer reads them
//! from `record.headers`: `get` and `get_str` return the last header with a
//! key, `get_all` every one, and `iter` yields `(&str, Option<&Bytes>)` in
//! wire order. Duplicate keys and null values arrive as they were written.
//!
//! Run with:
//! ```sh
//! cargo run --example headers --features test-broker
//! ```

use std::time::Duration;

use bytes::Bytes;
use krafka::consumer::AutoOffsetReset;
use krafka::testing::FakeBroker;
use krafka::{Headers, Record};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tokio::time::timeout(Duration::from_secs(30), run()).await?
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let broker = FakeBroker::start().await?;
    broker.create_topic("orders", 1);
    let kafka = broker.kafka().connect().await?;

    // A `&'static str` or a `String` key is stored without a copy.
    let tenant = String::from("tenant");
    let producer = kafka.producer().build().await?;
    let _ = producer
        .send(
            Record::new("orders", "order 1 created")
                .header("trace-id", "a1")
                .header("trace-id", "b2")
                .header(tenant, "acme")
                .null_header("replayed"),
        )
        .await?;
    producer.close().await?;

    let consumer = kafka
        .consumer_without_group()
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .build()
        .await?;
    consumer.assign("orders", vec![0]).await?;
    let record = consumer.recv().await?.ok_or("consumer closed")?;
    let headers: &Headers = &record.headers;

    assert_eq!(headers.len(), 4);
    assert_eq!(headers.get_str("trace-id"), Some("b2"), "the last one wins");
    let traces: Vec<_> = headers.get_all("trace-id").flatten().collect();
    assert_eq!(
        traces,
        [&Bytes::from_static(b"a1"), &Bytes::from_static(b"b2")]
    );
    assert_eq!(headers.get("replayed"), Some(None), "a null value");
    assert_eq!(headers.get("missing"), None);
    for (key, value) in headers {
        println!("{key}: {value:?}");
    }

    // Build a header set directly, for a serializer or a test.
    let mut extra: Headers = [("content-type", Some(Bytes::from_static(b"json")))]
        .into_iter()
        .collect();
    extra.append("schema-id", Some(Bytes::from_static(b"7")));
    assert_eq!(extra.get_str("schema-id"), Some("7"));

    consumer.close().await?;
    println!("headers round trip passed");
    Ok(())
}

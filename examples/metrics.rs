//! Client metrics and the Prometheus text format.
//!
//! Produces and consumes a few records, then reads the counters from one
//! client's `Metrics` snapshot, checks the handle's `health()`, and prints
//! `Kafka::metrics()` — the sum over every client of the handle — as
//! Prometheus text with krafka's names and with the OpenTelemetry messaging
//! names, ready to serve from a `/metrics` endpoint.
//!
//! Needs a broker at `KAFKA_BOOTSTRAP_SERVERS` (default `localhost:9092`) with
//! `auto.create.topics.enable=true` (the broker default), or an existing
//! `example-metrics` topic.
//!
//! Run with:
//! ```sh
//! cargo run --example metrics
//! ```

use std::time::Duration;

use krafka::consumer::AutoOffsetReset;
use krafka::metrics::Naming;
use krafka::{Kafka, Record};

const TOPIC: &str = "example-metrics";

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let bootstrap =
        std::env::var("KAFKA_BOOTSTRAP_SERVERS").unwrap_or_else(|_| "localhost:9092".into());
    let kafka = Kafka::builder(bootstrap)
        .client_id("krafka-metrics-example")
        // Ask the broker to create the topic on first use.
        .allow_auto_create_topics(true)
        .connect()
        .await?;

    let producer = kafka.producer().build().await?;
    for i in 0..10 {
        let _ = producer
            .send(Record::new(TOPIC, format!("event {i}")))
            .await?;
    }

    let consumer = kafka
        .consumer("krafka-metrics-example")
        .auto_offset_reset(AutoOffsetReset::Earliest)
        // Name the 10 partitions with the highest lag.
        .partition_lag_series(10)
        .build()
        .await?;
    consumer.subscribe([TOPIC]).await?;
    let mut received = 0;
    for _ in 0..10 {
        received += consumer.poll(Duration::from_secs(1)).await?.len();
        if received >= 10 {
            break;
        }
    }

    // One client's snapshot: plain data, read field by field.
    let metrics = producer.metrics();
    println!(
        "producer: {} records, {} bytes, {} errors, mean send latency {:?}, recent max {:?}",
        metrics.producer.records_sent,
        metrics.producer.bytes_sent,
        metrics.producer.errors,
        metrics.producer.send_latency.mean(),
        metrics.producer.send_latency.recent_max,
    );
    let metrics = consumer.metrics();
    println!(
        "consumer: {} records in {} polls, lag {}, last poll {:?} ago",
        metrics.consumer.records_received,
        metrics.consumer.polls,
        metrics.consumer.lag,
        metrics.consumer.last_poll_age,
    );
    for partition in &metrics.consumer.lagging_partitions {
        println!(
            "  {}-{} is {} records behind",
            partition.topic, partition.partition, partition.lag
        );
    }

    let decoding = metrics.consumer.decoding;
    println!(
        "{} decoders active, busy for {:?}",
        decoding.active, decoding.busy_for
    );

    // What a liveness and a readiness probe answer.
    let health = kafka.health();
    println!("live {}, ready {}", health.is_live(), health.is_ready());

    // Every client of the handle, connections counted once.
    let metrics = kafka.metrics();
    println!("\n{}", metrics.prometheus_text());
    println!("{}", metrics.prometheus_text_with(Naming::OpenTelemetry));

    consumer.close().await?;
    producer.close().await?;
    Ok(())
}

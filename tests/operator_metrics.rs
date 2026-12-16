//! What an operator alerts on, end to end against the fake broker: request
//! round-trip histograms, the producer's fatal error in `health()`, and no
//! record data in any rendering or health snapshot.
//!
//! Run: `cargo test --features test-broker --test operator_metrics`
#![cfg(feature = "test-broker")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::Duration;

use krafka::consumer::AutoOffsetReset;
use krafka::error::ErrorCode;
use krafka::metrics::{LATENCY_BUCKETS, Naming};
use krafka::testing::{ApiKey, Control, FakeBroker};
use krafka::{Kafka, Record};

const T: Duration = Duration::from_secs(5);

async fn kafka(broker: &FakeBroker) -> Kafka {
    Kafka::builder(broker.bootstrap_servers())
        .client_id("svc")
        .request_timeout(T)
        .connect_timeout(T)
        .connect()
        .await
        .unwrap()
}

/// A delayed Produce lands in the bucket holding its round trip, under the
/// `Produce` API name.
#[tokio::test]
async fn a_slow_produce_is_in_its_request_latency_bucket() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("t", 1);
    let producer = kafka(&broker).await.producer().build().await.unwrap();
    let _ = producer.send(Record::new("t", "warm")).await.unwrap();
    broker.on_once(ApiKey::Produce, |_| {
        Control::Delay(Duration::from_millis(300))
    });
    let _ = producer.send(Record::new("t", "slow")).await.unwrap();

    let metrics = producer.metrics();
    let produce = metrics
        .connections
        .request_latency
        .iter()
        .find(|r| r.api == "Produce")
        .expect("Produce round trips recorded");
    assert_eq!(produce.latency.count, 2);
    assert!(produce.latency.recent_max >= Duration::from_millis(300));
    // (250 ms, 500 ms] is bucket 9.
    assert_eq!(LATENCY_BUCKETS[9], Duration::from_millis(500));
    assert_eq!(produce.latency.buckets[9], 1, "{:?}", produce.latency);
    assert!(
        metrics
            .prometheus_text()
            .contains("krafka_request_latency_seconds_count{client_id=\"svc\",api=\"Produce\"} 2")
    );
    producer.close().await.unwrap();
}

/// A fatal produce answer makes the producer, and the handle it came from,
/// not live, and it stays that way.
#[tokio::test]
async fn a_producer_fatal_error_is_not_live() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("t", 1);
    let kafka = kafka(&broker).await;
    let producer = kafka
        .producer()
        .linger(Duration::ZERO)
        .build()
        .await
        .unwrap();
    let _ = producer.send(Record::new("t", "warm")).await.unwrap();
    let health = producer.health();
    assert!(health.is_live() && health.is_ready(), "{health:?}");
    assert!(health.brokers_connected >= 1 && health.brokers_known >= 1);

    broker.on(ApiKey::Produce, |_| {
        Control::Error(ErrorCode::ClusterAuthorizationFailed)
    });
    assert!(producer.send(Record::new("t", "denied")).await.is_err());
    broker.clear_faults();
    for _ in 0..3 {
        let health = producer.health();
        assert!(health.fatal, "the fatal error stays set: {health:?}");
        assert!(!health.is_live());
        assert!(!kafka.health().is_live(), "the handle reports its producer");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    producer.close().await.unwrap();
}

/// Keys, values, headers and topic data never reach a label or the health
/// snapshot.
#[tokio::test]
async fn no_record_data_reaches_a_rendering_or_health() {
    const SENTINEL: &str = "SENTINEL-7f3a";
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("t", 1);
    let kafka = kafka(&broker).await;
    let producer = kafka.producer().build().await.unwrap();
    let _ = producer
        .send(
            Record::new("t", format!("{SENTINEL}-value"))
                .key(format!("{SENTINEL}-key"))
                .header(format!("{SENTINEL}-header"), SENTINEL),
        )
        .await
        .unwrap();
    let consumer = kafka
        .consumer("g")
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .partition_lag_series(10)
        .build()
        .await
        .unwrap();
    consumer.subscribe(["t"]).await.unwrap();
    let mut received = 0;
    for _ in 0..50 {
        received += consumer
            .poll(Duration::from_millis(200))
            .await
            .unwrap()
            .len();
        if received > 0 {
            break;
        }
    }
    assert_eq!(received, 1);
    consumer.commit().await.unwrap();

    let mut texts = Vec::new();
    for metrics in [producer.metrics(), consumer.metrics(), kafka.metrics()] {
        texts.push(metrics.prometheus_text_with(Naming::Krafka));
        texts.push(metrics.prometheus_text_with(Naming::OpenTelemetry));
        texts.push(format!("{metrics:?}"));
    }
    for health in [producer.health(), consumer.health(), kafka.health()] {
        texts.push(format!("{health:?}"));
    }
    for text in &texts {
        assert!(!text.contains(SENTINEL), "record data leaked:\n{text}");
    }
    consumer.close().await.unwrap();
    producer.close().await.unwrap();
}

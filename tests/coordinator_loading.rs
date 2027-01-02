//! A group coordinator that is still loading is ridden out by every group
//! protocol, within the caller's poll timeout.
//!
//! Run: `cargo test --features test-broker --test coordinator_loading`
#![cfg(feature = "test-broker")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use krafka::Record;
use krafka::consumer::{AutoOffsetReset, GroupProtocol};
use krafka::error::ErrorCode;
use krafka::testing::{ApiKey, Control, FakeBroker, Fault, FaultHandle};
use rstest::rstest;

/// Longer than any fixed handful of quick retries.
const LOADING: Duration = Duration::from_secs(4);
const POLL: Duration = Duration::from_millis(200);

/// Answer `api` with `code` until `LOADING` has passed.
fn loading(broker: &FakeBroker, api: ApiKey, code: ErrorCode) -> FaultHandle {
    let until = Instant::now() + LOADING;
    broker.inject(
        Fault::new(api)
            .when(move |_| Instant::now() < until)
            .then(Control::Error(code)),
    )
}

async fn kafka(broker: &FakeBroker) -> krafka::Kafka {
    broker.create_topic("events", 1);
    krafka::Kafka::builder(broker.bootstrap_servers())
        .connect()
        .await
        .unwrap()
}

async fn send_one(kafka: &krafka::Kafka) {
    let producer = kafka.producer().build().await.unwrap();
    let _ = producer
        .send(Record::new("events", b"v".to_vec()))
        .await
        .unwrap();
}

#[rstest]
#[case::classic(
    GroupProtocol::Classic,
    ApiKey::JoinGroup,
    ErrorCode::CoordinatorLoadInProgress
)]
#[case::kip848(
    GroupProtocol::Consumer,
    ApiKey::ConsumerGroupHeartbeat,
    ErrorCode::CoordinatorLoadInProgress
)]
#[case::auto(
    GroupProtocol::Auto,
    ApiKey::ConsumerGroupHeartbeat,
    ErrorCode::NotCoordinator
)]
#[case::classic_lookup(
    GroupProtocol::Classic,
    ApiKey::FindCoordinator,
    ErrorCode::CoordinatorNotAvailable
)]
#[case::kip848_lookup(
    GroupProtocol::Consumer,
    ApiKey::FindCoordinator,
    ErrorCode::CoordinatorNotAvailable
)]
#[case::auto_lookup(
    GroupProtocol::Auto,
    ApiKey::FindCoordinator,
    ErrorCode::CoordinatorNotAvailable
)]
#[tokio::test]
async fn a_consumer_polls_through_a_loading_coordinator(
    #[case] protocol: GroupProtocol,
    #[case] api: ApiKey,
    #[case] code: ErrorCode,
) {
    let broker = FakeBroker::start().await.unwrap();
    broker.set_finalized_feature("group.version", 1);
    let kafka = kafka(&broker).await;
    send_one(&kafka).await;
    let fault = loading(&broker, api, code);
    let consumer = kafka
        .consumer("g")
        .group_protocol(protocol)
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .build()
        .await
        .unwrap();
    consumer.subscribe(&["events"]).await.unwrap();

    let started = Instant::now();
    loop {
        let polled = Instant::now();
        let records = consumer
            .poll(POLL)
            .await
            .expect("the coordinator is only loading");
        assert!(
            polled.elapsed() < POLL + Duration::from_millis(500),
            "poll({POLL:?}) took {:?}",
            polled.elapsed()
        );
        if !records.is_empty() {
            break;
        }
        assert!(started.elapsed() < LOADING * 3, "the group never recovered");
    }
    assert!(
        fault.hits() > 2,
        "the coordinator was asked {} times",
        fault.hits()
    );
    assert!(
        fault.hits() < 20,
        "the coordinator was asked {} times",
        fault.hits()
    );
}

/// One long poll joins as soon as the coordinator is ready; it does not wait
/// for the next call.
#[rstest]
#[case::classic(GroupProtocol::Classic)]
#[case::kip848(GroupProtocol::Consumer)]
#[case::auto(GroupProtocol::Auto)]
#[tokio::test]
async fn one_long_poll_joins_once_the_coordinator_is_ready(#[case] protocol: GroupProtocol) {
    let broker = FakeBroker::start().await.unwrap();
    broker.set_finalized_feature("group.version", 1);
    let kafka = kafka(&broker).await;
    send_one(&kafka).await;
    let _fault = loading(
        &broker,
        ApiKey::FindCoordinator,
        ErrorCode::CoordinatorNotAvailable,
    );
    let consumer = kafka
        .consumer("g")
        .group_protocol(protocol)
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .build()
        .await
        .unwrap();
    consumer.subscribe(&["events"]).await.unwrap();

    let started = Instant::now();
    let mut records = Vec::new();
    // A rebalance may end a poll early and empty.
    while records.is_empty() && started.elapsed() < LOADING * 3 {
        records = consumer.poll(Duration::from_secs(30)).await.unwrap();
    }
    assert_eq!(records.len(), 1);
    assert!(
        started.elapsed() < LOADING + Duration::from_secs(3),
        "joined after {:?}",
        started.elapsed()
    );
}

#[rstest]
#[case::heartbeat(ApiKey::ShareGroupHeartbeat, ErrorCode::CoordinatorLoadInProgress)]
#[case::lookup(ApiKey::FindCoordinator, ErrorCode::CoordinatorNotAvailable)]
#[tokio::test]
async fn a_share_consumer_subscribes_through_a_loading_coordinator(
    #[case] api: ApiKey,
    #[case] code: ErrorCode,
) {
    let broker = FakeBroker::start().await.unwrap();
    let kafka = kafka(&broker).await;
    let _fault = loading(&broker, api, code);
    let consumer = kafka.share_consumer("s").build().await.unwrap();
    consumer
        .subscribe(["events"])
        .await
        .expect("the coordinator is only loading");

    let started = Instant::now();
    while consumer.assignment().is_empty() {
        consumer
            .poll(POLL)
            .await
            .expect("the coordinator is only loading");
        assert!(started.elapsed() < LOADING * 3, "the group never recovered");
    }
}

#[derive(Clone, Default)]
struct Logged(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Logged {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Polls that return nothing because the coordinator is away must not be the
/// only sign of it, and one outage is one warning.
#[tokio::test]
async fn a_long_wait_for_the_coordinator_is_logged_once() {
    let logged = Logged::default();
    let writer = logged.clone();
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_writer(move || writer.clone())
            .finish(),
    );
    let broker = FakeBroker::start().await.unwrap();
    let kafka = kafka(&broker).await;
    let _fault = loading(
        &broker,
        ApiKey::FindCoordinator,
        ErrorCode::CoordinatorNotAvailable,
    );
    let consumer = kafka
        .consumer("g")
        .group_protocol(GroupProtocol::Consumer)
        .build()
        .await
        .unwrap();
    consumer.subscribe(&["events"]).await.unwrap();
    while consumer.assignment().await.is_empty() {
        let _ = consumer.poll(POLL).await.unwrap();
    }
    let text = String::from_utf8(logged.0.lock().unwrap().clone()).unwrap();
    let warnings = text.matches("the group coordinator is not ready").count();
    assert_eq!(warnings, 1, "{text}");
}

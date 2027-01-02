//! One coordinator outage is one warning.
//!
//! Alone in its binary: `tracing` caches for the whole process whether a log
//! call is wanted, so a parallel test without a subscriber can turn it off.
#![cfg(feature = "test-broker")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use krafka::consumer::GroupProtocol;
use krafka::error::ErrorCode;
use krafka::testing::{ApiKey, Control, FakeBroker, Fault};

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
    broker.create_topic("events", 1);
    let kafka = krafka::Kafka::builder(broker.bootstrap_servers())
        .connect()
        .await
        .unwrap();
    let until = Instant::now() + Duration::from_secs(4);
    let _fault = broker.inject(
        Fault::new(ApiKey::FindCoordinator)
            .when(move |_| Instant::now() < until)
            .then(Control::Error(ErrorCode::CoordinatorNotAvailable)),
    );
    let consumer = kafka
        .consumer("g")
        .group_protocol(GroupProtocol::Consumer)
        .build()
        .await
        .unwrap();
    consumer.subscribe(&["events"]).await.unwrap();
    while consumer.assignment().await.is_empty() {
        let _ = consumer.poll(Duration::from_millis(200)).await.unwrap();
    }
    let text = String::from_utf8(logged.0.lock().unwrap().clone()).unwrap();
    let warnings = text.matches("the group coordinator is not ready").count();
    assert_eq!(warnings, 1, "{text}");
}

//! Text a broker chooses cannot forge a log line or drive a terminal.

#![cfg(feature = "test-broker")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use krafka::Kafka;
use krafka::consumer::TopicPattern;
use krafka::testing::FakeBroker;

const HOSTILE_TOPIC: &str = "evil\nERROR forged \u{1b}[2J\u{202e}";

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A topic whose name holds a line break, a terminal escape and a direction
/// override is discovered and re-created, which krafka logs and traces.
#[tokio::test]
async fn a_hostile_topic_name_stays_on_its_log_line() {
    let log = Captured::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_env_filter("krafka=trace")
        .with_ansi(false)
        .without_time()
        .with_writer(move || writer.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic(HOSTILE_TOPIC, 1);
    broker.set_leader(HOSTILE_TOPIC, 0, -1);
    let kafka = Kafka::builder(broker.bootstrap_servers())
        .metadata_max_age(Duration::from_millis(100))
        .connect()
        .await
        .unwrap();
    let consumer = kafka.consumer("g").build().await.unwrap();
    consumer
        .subscribe_pattern(TopicPattern::new("(?s)evil.*").unwrap())
        .await
        .unwrap();
    let _ = consumer.poll(Duration::from_millis(300)).await;
    broker.delete_topic(HOSTILE_TOPIC);
    broker.create_topic(HOSTILE_TOPIC, 1);
    let _ = consumer.poll(Duration::from_millis(500)).await;

    let log = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
    assert!(
        log.contains(r"evil\nERROR forged \u{1b}[2J\u{202e}"),
        "the topic was never logged:\n{log}"
    );
    assert!(log.contains("the topic was re-created"), "{log}");
    for line in log.lines() {
        assert!(!line.starts_with("ERROR forged"), "a forged line: {line}");
        assert!(
            !line.contains(['\u{1b}', '\u{202e}']),
            "an unescaped control character: {line:?}"
        );
    }
}

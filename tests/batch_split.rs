//! A batch the broker refuses for its size is split until it fits, in every
//! producer mode, without losing, reordering or repeating a record.
//!
//! Run: `cargo test --features test-broker --test batch_split`
#![cfg(feature = "test-broker")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use krafka::admin::{ConfigOp, ConfigResource, IncrementalAlterConfigsOptions};
use krafka::error::{ErrorCode, KrafkaError};
use krafka::testing::{ApiKey, Control, FakeBroker};
use krafka::{Kafka, Record};

use support::{all_values, committed_values};

const T: Duration = Duration::from_secs(2);
const RECORDS: usize = 256;

/// `orders` takes batches of up to `limit` bytes.
async fn cluster(limit: usize, tv: i16) -> (FakeBroker, Kafka) {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("orders", 1);
    if tv >= 2 {
        broker.set_transaction_version(tv);
    }
    let kafka = Kafka::builder(broker.bootstrap_servers())
        .request_timeout(T)
        .connect_timeout(T)
        .connect()
        .await
        .unwrap();
    set_limit(&kafka, limit).await;
    broker.clear_requests();
    (broker, kafka)
}

async fn set_limit(kafka: &Kafka, limit: usize) {
    let topic = ConfigResource::topic("orders");
    let op = ConfigOp::set("max.message.bytes", limit.to_string());
    let set = kafka
        .admin()
        .incremental_alter_configs(
            [(topic.clone(), vec![op])],
            IncrementalAlterConfigsOptions::default(),
        )
        .await
        .unwrap();
    assert!(set[&topic].is_ok(), "{set:?}");
}

/// About 1 KB each, unique, in order.
fn value(i: usize) -> String {
    format!("{i:04}-{}", "x".repeat(1000))
}

fn record(value: String) -> Record {
    Record::new("orders", value).partition(0)
}

fn values() -> Vec<String> {
    (0..RECORDS).map(value).collect()
}

/// Every record queued into one batch, 13 times over the limit.
macro_rules! send_all {
    ($producer:expr) => {{
        let mut handles = Vec::new();
        for value in values() {
            handles.push($producer.enqueue(record(value)).await.unwrap());
        }
        $producer.flush().await.unwrap();
        let mut results = Vec::new();
        for handle in handles {
            results.push(handle.await);
        }
        results
    }};
}

/// The reported case: a 256 KB batch on a topic that takes 20 KB, inside a
/// transaction. Every record is written once, in order, and commits.
#[tokio::test]
async fn a_transaction_survives_a_batch_the_broker_refuses() {
    for tv in [1, 2] {
        let (broker, kafka) = cluster(20_000, tv).await;
        let producer = kafka
            .producer()
            .batch_size(1 << 20)
            .linger(Duration::from_millis(200))
            .build_transactional("split")
            .await
            .unwrap();
        for round in 0..2 {
            producer.begin().unwrap();
            for (offset, result) in send_all!(producer).into_iter().enumerate() {
                let written = result.unwrap_or_else(|e| panic!("TV{tv}, record {offset}: {e}"));
                // One control record ends the first transaction.
                assert_eq!(written.offset as usize, round * (RECORDS + 1) + offset);
            }
            producer.commit().await.unwrap();
        }
        assert_eq!(
            committed_values(&broker, "orders"),
            [values(), values()].concat(),
            "TV{tv}"
        );
    }
}

/// The halves continue the sequences of the batch they came from, so nothing
/// moves the idempotent producer to a new epoch.
#[tokio::test]
async fn an_idempotent_split_needs_no_new_epoch() {
    for idempotent in [true, false] {
        let (broker, kafka) = cluster(20_000, 1).await;
        let producer = kafka
            .producer()
            .idempotent(idempotent)
            .batch_size(1 << 20)
            .linger(Duration::from_millis(200))
            .build()
            .await
            .unwrap();
        for result in send_all!(producer) {
            let _ = result.unwrap();
        }
        assert_eq!(all_values(&broker, "orders"), values());
        if idempotent {
            let epochs: Vec<i16> = support::batch_identities(&broker, "orders", 0)
                .into_iter()
                .map(|(_, epoch, _, _)| epoch)
                .collect();
            assert!(epochs.len() > 1, "the batch was split");
            assert!(epochs.iter().all(|epoch| *epoch == 0), "{epochs:?}");
        }
    }
}

/// One record over the limit fails alone and names its cause. Records that
/// shared its batch are written, and so is what follows.
#[tokio::test]
async fn an_oversized_record_fails_alone() {
    let (broker, kafka) = cluster(20_000, 1).await;
    let producer = kafka
        .producer()
        .batch_size(1 << 20)
        .linger(Duration::from_millis(200))
        .build()
        .await
        .unwrap();
    let mut handles = Vec::new();
    let mut expected = Vec::new();
    for i in 0..32 {
        let value = if i == 11 {
            "y".repeat(30_000)
        } else {
            expected.push(value(i));
            value(i)
        };
        handles.push(producer.enqueue(record(value)).await.unwrap());
    }
    for (i, handle) in handles.into_iter().enumerate() {
        match handle.await {
            Ok(_) => assert_ne!(i, 11),
            Err(error) => {
                assert_eq!(i, 11, "{error}");
                assert_eq!(error.broker_code(), Some(ErrorCode::MessageTooLarge));
            }
        }
    }
    assert_eq!(all_values(&broker, "orders"), expected);
    let _ = producer.send(record("after".into())).await.unwrap();
}

/// In a transaction the same record ends it, the error carries the code, and
/// the producer works again after the abort.
#[tokio::test]
async fn an_oversized_record_ends_the_transaction_with_its_code() {
    for tv in [1, 2] {
        let (broker, kafka) = cluster(20_000, tv).await;
        let producer = kafka
            .producer()
            .batch_size(1 << 20)
            .linger(Duration::from_millis(200))
            .build_transactional("split")
            .await
            .unwrap();
        producer.begin().unwrap();
        for i in 0..32 {
            let size = if i == 11 { 30_000 } else { 1000 };
            let handle = producer.enqueue(record("z".repeat(size))).await.unwrap();
            drop(handle);
        }
        let refused = producer.commit().await.unwrap_err();
        assert!(refused.requires_abort(), "TV{tv}: {refused}");
        assert!(
            matches!(
                refused,
                KrafkaError::TransactionAbortable {
                    code: Some(ErrorCode::MessageTooLarge),
                    ..
                }
            ),
            "TV{tv}: {refused:?}"
        );
        producer.abort().await.unwrap();

        producer.begin().unwrap();
        let _ = producer.send(record("after".into())).await.unwrap();
        producer.commit().await.unwrap();
        assert_eq!(committed_values(&broker, "orders"), ["after"], "TV{tv}");
    }
}

/// A batch that was written but not acknowledged, then refused because the
/// limit was lowered: its halves keep the sequences the broker already has,
/// so it refuses them, and no record is written twice.
#[tokio::test]
async fn a_written_batch_is_not_written_again_by_its_halves() {
    let (broker, kafka) = cluster(1 << 20, 1).await;
    let producer = kafka
        .producer()
        .batch_size(1 << 20)
        .linger(Duration::from_millis(200))
        .build()
        .await
        .unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&attempts);
    broker.on_times(ApiKey::Produce, 2, move |_| {
        match seen.fetch_add(1, Ordering::SeqCst) {
            0 => Control::ApplyThen(Box::new(Control::Disconnect)),
            _ => Control::Error(ErrorCode::MessageTooLarge),
        }
    });
    let _ = send_all!(producer);
    assert!(attempts.load(Ordering::SeqCst) >= 2);
    let _ = producer.send(record("after".into())).await.unwrap();
    let mut written = all_values(&broker, "orders");
    assert_eq!(written.pop().as_deref(), Some("after"));
    assert_eq!(written, values(), "each record is in the log once");
}

/// Every refusal of a transactional batch keeps its code in the error of the
/// send and of the commit: what to do after the abort depends on it.
#[tokio::test]
async fn a_refused_transaction_says_which_code_refused_it() {
    use ErrorCode as E;
    let codes = [
        E::MessageTooLarge,
        E::RecordListTooLarge,
        E::OutOfOrderSequenceNumber,
        E::UnknownProducerId,
        E::TopicAuthorizationFailed,
        E::InvalidRecord,
    ];
    for tv in [1, 2] {
        for code in codes {
            let (broker, kafka) = cluster(1 << 20, tv).await;
            let producer = kafka.producer().build_transactional("codes").await.unwrap();
            producer.begin().unwrap();
            broker.on_once(ApiKey::Produce, move |_| Control::Error(code));
            let send = producer.send(record("r".into())).await.unwrap_err();
            let commit = producer.commit().await.unwrap_err();
            for error in [send, commit] {
                assert!(error.requires_abort(), "TV{tv}, {code:?}: {error}");
                assert_eq!(error.broker_code(), Some(code), "TV{tv}: {error}");
            }
            producer.abort().await.unwrap();
        }
    }
}

/// The first half is told to take a new epoch while the second still waits
/// under the old one: both move to the new epoch, in order.
#[tokio::test]
async fn a_new_epoch_takes_the_queued_half_along() {
    let (broker, kafka) = cluster(1 << 20, 1).await;
    let producer = kafka
        .producer()
        .batch_size(1 << 20)
        .linger(Duration::from_millis(200))
        .build()
        .await
        .unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&attempts);
    broker.on_times(ApiKey::Produce, 2, move |_| {
        Control::Error(match seen.fetch_add(1, Ordering::SeqCst) {
            0 => ErrorCode::MessageTooLarge,
            _ => ErrorCode::InvalidProducerEpoch,
        })
    });
    let sent = tokio::time::timeout(5 * T, async { send_all!(producer) })
        .await
        .expect("nothing waits forever");
    for result in sent {
        let _ = result.unwrap();
    }
    assert_eq!(all_values(&broker, "orders"), values());
    let stamps: Vec<(i16, i32)> = support::batch_identities(&broker, "orders", 0)
        .into_iter()
        .map(|(_, epoch, base_sequence, _)| (epoch, base_sequence))
        .collect();
    assert_eq!(stamps, [(1, 0), (1, RECORDS as i32 / 2)]);
}

//! What a broker refuses for good reaches the application: a consumer that
//! may not read a topic returns the refusal instead of looking idle, keeps
//! the other partitions flowing, and picks up access granted later.
//!
//! Run: `cargo test --features test-broker --test refusals`
#![cfg(feature = "test-broker")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::{Duration, Instant};

use krafka::admin::{AclOperation, AclOperations};
use krafka::consumer::{
    AutoOffsetReset, Consumer, GroupProtocol, OffsetAndMetadata, TopicPartition,
};
use krafka::error::{ErrorCode, KrafkaError, Result};
use krafka::testing::{ApiKey, Control, FakeBroker, Fault};
use krafka::{Kafka, Record};

const T: Duration = Duration::from_secs(2);
const STEP: Duration = Duration::from_millis(50);

/// How a consumer gets its partitions.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Mode {
    NoGroup,
    Group(GroupProtocol),
}

const MODES: [Mode; 3] = [
    Mode::NoGroup,
    Mode::Group(GroupProtocol::Classic),
    Mode::Group(GroupProtocol::Consumer),
];

async fn cluster(topics: &[&str]) -> (FakeBroker, Kafka) {
    let broker = FakeBroker::start().await.unwrap();
    for topic in topics {
        broker.create_topic(topic, 1);
    }
    let kafka = Kafka::builder(broker.bootstrap_servers())
        .request_timeout(T)
        .connect_timeout(T)
        .connect()
        .await
        .unwrap();
    (broker, kafka)
}

async fn produce(kafka: &Kafka, topic: &str, values: std::ops::Range<usize>) {
    let producer = kafka.producer().build().await.unwrap();
    for i in values {
        let _ = producer
            .send(Record::new(topic, i.to_string()).partition(0))
            .await
            .unwrap();
    }
    producer.close().await.unwrap();
}

async fn subscribed(kafka: &Kafka, mode: Mode, topics: &[&str]) -> Consumer {
    let builder = match mode {
        Mode::NoGroup => kafka.consumer_without_group(),
        Mode::Group(protocol) => kafka.consumer("g").group_protocol(protocol),
    };
    let consumer = builder
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .fetch_max_wait(STEP)
        .build()
        .await
        .unwrap();
    consumer.subscribe(topics).await.unwrap();
    consumer
}

fn only(operation: AclOperation) -> Option<AclOperations> {
    Some([operation].into_iter().collect())
}

/// What a consumer returned: the values per topic, and every error.
#[derive(Default)]
struct Seen {
    values: Vec<(String, String)>,
    errors: Vec<KrafkaError>,
}

impl Seen {
    fn count(&self, topic: &str) -> usize {
        self.values.iter().filter(|(t, _)| t == topic).count()
    }

    fn add(&mut self, polled: Result<Vec<krafka::consumer::ConsumerRecord>>) {
        match polled {
            Ok(records) => self.values.extend(records.into_iter().map(|r| {
                let value = String::from_utf8(r.value.unwrap().to_vec()).unwrap();
                (r.topic.to_string(), value)
            })),
            Err(error) => self.errors.push(error),
        }
    }
}

/// Poll into `seen` until `done`, for at most `limit`.
async fn poll_until(
    consumer: &Consumer,
    seen: &mut Seen,
    limit: Duration,
    done: impl Fn(&Seen) -> bool,
) -> bool {
    let deadline = Instant::now() + limit;
    while Instant::now() < deadline {
        seen.add(consumer.poll(STEP).await);
        if done(seen) {
            return true;
        }
    }
    false
}

/// Refuse `closed` by granting only `granted`; check that the refusal names
/// it, that `open` flows, that the reports are paced, and that a later grant
/// is picked up by the same consumer.
async fn refused_topic(mode: Mode, granted: AclOperation) {
    let (broker, kafka) = cluster(&["open", "closed"]).await;
    produce(&kafka, "open", 0..5).await;
    produce(&kafka, "closed", 0..3).await;
    broker.set_topic_authorized_operations("closed", only(granted));

    // Its own handle: nothing about the topics is cached.
    let kafka = Kafka::builder(broker.bootstrap_servers())
        .request_timeout(T)
        .connect_timeout(T)
        .connect()
        .await
        .unwrap();
    let consumer = subscribed(&kafka, mode, &["open", "closed"]).await;
    let mut seen = Seen::default();
    let context = format!("{mode:?}, only {granted:?}");
    // A KIP-848 coordinator refuses the whole subscription over one topic the
    // client may not describe.
    let refuses_all =
        mode == Mode::Group(GroupProtocol::Consumer) && granted != AclOperation::Describe;
    let open = if refuses_all { 0 } else { 5 };
    assert!(
        poll_until(&consumer, &mut seen, 5 * T, |s| {
            s.count("open") == open && !s.errors.is_empty()
        })
        .await,
        "{context}: {} records, errors {:?}",
        seen.count("open"),
        seen.errors
    );
    // 100 ms doubling: 5 attempts in 3.1 s.
    let from = seen.errors.len();
    poll_until(&consumer, &mut seen, Duration::from_millis(1500), |_| false).await;
    let more = seen.errors.len() - from;
    assert!(
        (1..=6).contains(&more),
        "{context}: {more} reports in 1.5 s"
    );
    for error in &seen.errors {
        assert_eq!(
            error.broker_code(),
            Some(ErrorCode::TopicAuthorizationFailed),
            "{context}: {error}"
        );
        assert!(error.is_authorization_error());
        assert!(error.to_string().contains("closed"), "{context}: {error}");
    }
    assert_eq!(seen.count("closed"), 0, "{context}");

    broker.set_topic_authorized_operations("closed", None);
    assert!(
        poll_until(&consumer, &mut seen, 5 * T, |s| {
            s.count("closed") == 3 && s.count("open") == 5
        })
        .await,
        "{context}: access was granted and nothing arrived"
    );
    let reported = seen.errors.len();
    poll_until(&consumer, &mut seen, 5 * STEP, |_| false).await;
    assert_eq!(seen.errors.len(), reported, "{context}: the refusal ended");
    assert_eq!(seen.count("open"), 5, "{context}");
    consumer.close().await.unwrap();
}

/// The reported case: the client sees the topic and may not read it.
#[tokio::test]
async fn a_refused_fetch_is_returned() {
    futures::future::join_all(MODES.map(|mode| refused_topic(mode, AclOperation::Describe))).await;
}

/// The client may not even see the topic, so it has no partition to fetch.
#[tokio::test]
async fn a_refused_topic_is_returned() {
    futures::future::join_all(MODES.map(|mode| refused_topic(mode, AclOperation::Write))).await;
}

/// `recv` has no timeout of its own; it returns the refusal as well.
#[tokio::test]
async fn recv_returns_the_refusal() {
    for granted in [AclOperation::Describe, AclOperation::Write] {
        let (broker, kafka) = cluster(&["closed"]).await;
        broker.set_topic_authorized_operations("closed", only(granted));
        let consumer = subscribed(&kafka, Mode::NoGroup, &["closed"]).await;
        let error = tokio::time::timeout(T, consumer.recv())
            .await
            .expect("recv returns")
            .unwrap_err();
        assert!(error.is_authorization_error(), "{error}");
    }
}

/// Polls too short to wait for an answer still hear of it, and do not turn
/// the check into a request per poll.
#[tokio::test]
async fn polls_that_never_wait_hear_of_a_refused_topic() {
    let (broker, kafka) = cluster(&["closed"]).await;
    broker.set_topic_authorized_operations("closed", only(AclOperation::Write));
    let consumer = kafka.consumer_without_group().build().await.unwrap();
    consumer.assign("closed", vec![0]).await.unwrap();
    broker.clear_requests();
    let mut errors = 0;
    for _ in 0..200 {
        errors += usize::from(consumer.poll(Duration::ZERO).await.is_err());
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!((2..=10).contains(&errors), "{errors} reports in 1 s");
    let asked = broker.request_count(ApiKey::Metadata);
    assert!(asked <= 20, "{asked} metadata requests in 1 s");
}

/// A reset the leader refuses is returned, and retried.
#[tokio::test]
async fn a_refused_offset_reset_is_returned() {
    let (broker, kafka) = cluster(&["t"]).await;
    produce(&kafka, "t", 0..3).await;
    broker.on_once(ApiKey::ListOffsets, |_| {
        Control::Error(ErrorCode::TopicAuthorizationFailed)
    });
    let consumer = subscribed(&kafka, Mode::NoGroup, &["t"]).await;
    let mut seen = Seen::default();
    assert!(poll_until(&consumer, &mut seen, 5 * T, |s| s.count("t") == 3).await);
    assert_eq!(seen.errors.len(), 1, "{:?}", seen.errors);
    assert!(seen.errors[0].to_string().contains("t-0"));
}

/// A group whose committed offset cannot be read has not lost it: the
/// consumer reports the refusal and later resumes there, rather than at the
/// end of the log that `latest` asks for.
#[tokio::test]
async fn a_refused_committed_offset_never_becomes_a_reset() {
    let (broker, kafka) = cluster(&["t"]).await;
    produce(&kafka, "t", 0..10).await;
    let first = subscribed(&kafka, Mode::Group(GroupProtocol::Classic), &["t"]).await;
    let mut seen = Seen::default();
    assert!(poll_until(&first, &mut seen, 5 * T, |s| s.count("t") == 10).await);
    first
        .commit_offsets([(TopicPartition::new("t", 0), OffsetAndMetadata::new(4))])
        .await
        .unwrap();
    // The records after 4 were handed out: close must not commit them.
    drop(first);
    assert_eq!(broker.committed_offset("g", "t", 0), Some(4));

    let consumer = kafka
        .consumer("g2")
        .group_protocol(GroupProtocol::Classic)
        .auto_offset_reset(AutoOffsetReset::Latest)
        .enable_auto_commit(false)
        .build()
        .await
        .unwrap();
    consumer.subscribe(["t"]).await.unwrap();
    // Committed for `g2` from outside, before it ever asked.
    kafka
        .admin()
        .alter_consumer_group_offsets(
            "g2",
            [(krafka::admin::TopicPartition::new("t", 0), 4)],
            Default::default(),
        )
        .await
        .unwrap();
    // Held back until the ACL is gone, so exactly the lookup is refused.
    let lookup = broker.on_once(ApiKey::OffsetFetch, |_| {
        Control::Delay(Duration::from_millis(300))
    });
    let mut seen = Seen::default();
    let polled = {
        let revoke = async {
            lookup.wait(1, 5 * T).await.unwrap();
            broker.set_topic_authorized_operations("t", only(AclOperation::Read));
        };
        tokio::join!(
            poll_until(&consumer, &mut seen, 5 * T, |s| !s.errors.is_empty()),
            revoke
        )
        .0
    };
    assert!(polled, "the refused lookup is reported");
    assert!(seen.errors[0].is_authorization_error());
    assert!(
        seen.errors[0].to_string().contains("OffsetFetch"),
        "{}",
        seen.errors[0]
    );
    let asked = consumer.committed(&[("t", 0)]).await.unwrap_err();
    assert!(asked.is_authorization_error(), "{asked}");

    broker.set_topic_authorized_operations("t", None);
    assert!(poll_until(&consumer, &mut seen, 5 * T, |s| s.count("t") == 6).await);
    let values: Vec<&str> = seen.values.iter().map(|(_, v)| v.as_str()).collect();
    assert_eq!(values, ["4", "5", "6", "7", "8", "9"]);
}

/// The coordinator refuses the group's offsets as a whole.
#[tokio::test]
async fn a_refused_group_is_returned_by_the_offset_lookup() {
    let (broker, kafka) = cluster(&["t"]).await;
    produce(&kafka, "t", 0..3).await;
    broker.inject(
        Fault::new(ApiKey::OffsetFetch)
            .times(2)
            .then(Control::Error(ErrorCode::GroupAuthorizationFailed)),
    );
    let consumer = subscribed(&kafka, Mode::Group(GroupProtocol::Classic), &["t"]).await;
    let mut seen = Seen::default();
    assert!(poll_until(&consumer, &mut seen, 5 * T, |s| s.count("t") == 3).await);
    assert_eq!(seen.errors.len(), 2, "{:?}", seen.errors);
    for error in &seen.errors {
        assert_eq!(
            error.broker_code(),
            Some(ErrorCode::GroupAuthorizationFailed)
        );
    }
}

/// A KIP-848 member keeps its partitions while the coordinator refuses its
/// heartbeat over one topic, and `poll` returns the refusal.
#[tokio::test]
async fn a_refused_heartbeat_is_returned() {
    let (broker, kafka) = cluster(&["t"]).await;
    produce(&kafka, "t", 0..3).await;
    let consumer = subscribed(&kafka, Mode::Group(GroupProtocol::Consumer), &["t"]).await;
    let mut seen = Seen::default();
    assert!(poll_until(&consumer, &mut seen, 5 * T, |s| s.count("t") == 3).await);
    assert!(seen.errors.is_empty(), "{:?}", seen.errors);
    broker.on_once(ApiKey::ConsumerGroupHeartbeat, |_| {
        Control::Error(ErrorCode::TopicAuthorizationFailed)
    });
    assert!(
        poll_until(&consumer, &mut seen, 10 * T, |s| !s.errors.is_empty()).await,
        "the refused heartbeat is reported"
    );
    assert!(seen.errors[0].is_authorization_error());
    assert_eq!(consumer.assignment().await.len(), 1, "nothing was lost");
    produce(&kafka, "t", 3..5).await;
    assert!(poll_until(&consumer, &mut seen, 5 * T, |s| s.count("t") == 5).await);
}

/// `UNKNOWN_SERVER_ERROR` says nothing about whether a retry helps, so it is
/// retried quietly, as in the Java client.
#[tokio::test]
async fn an_unknown_server_error_is_retried_quietly() {
    let (broker, kafka) = cluster(&["t"]).await;
    produce(&kafka, "t", 0..3).await;
    broker.on_times(ApiKey::Fetch, 2, |_| {
        Control::Error(ErrorCode::UnknownServerError)
    });
    let consumer = subscribed(&kafka, Mode::NoGroup, &["t"]).await;
    let mut seen = Seen::default();
    assert!(poll_until(&consumer, &mut seen, 5 * T, |s| s.count("t") == 3).await);
    assert!(seen.errors.is_empty(), "{:?}", seen.errors);
}

/// A share consumer returns a refused topic from `poll` and from a parked
/// `recv`, and reads it once access is granted.
#[tokio::test]
async fn a_share_consumer_returns_the_refusal() {
    let (broker, kafka) = cluster(&["closed"]).await;
    broker.set_topic_authorized_operations("closed", only(AclOperation::Describe));
    let consumer = kafka.share_consumer("s").build().await.unwrap();
    consumer.subscribe(["closed"]).await.unwrap();
    let error = tokio::time::timeout(5 * T, consumer.recv())
        .await
        .expect("recv returns")
        .unwrap_err();
    assert!(error.is_authorization_error(), "{error}");
    assert!(error.to_string().contains("closed-0"), "{error}");

    broker.set_topic_authorized_operations("closed", None);
    produce(&kafka, "closed", 0..3).await;
    let mut seen = Seen::default();
    let deadline = Instant::now() + 5 * T;
    while seen.count("closed") < 3 && Instant::now() < deadline {
        seen.add(consumer.poll(STEP).await);
    }
    assert_eq!(seen.count("closed"), 3, "{:?}", seen.errors);
    consumer.close().await.unwrap();
}

/// A lookup documented to ask the cluster does so however fresh the cache is.
#[tokio::test]
async fn fresh_lookups_ask_the_cluster() {
    let (broker, kafka) = cluster(&["t"]).await;
    let consumer = kafka.consumer_without_group().build().await.unwrap();
    let partitions = |r: krafka::consumer::FetchMetadataResult| r.topics[0].partitions.len();
    assert_eq!(
        partitions(consumer.fetch_metadata(Some("t")).await.unwrap()),
        1
    );
    broker.add_partitions("t", 3);
    assert_eq!(
        partitions(consumer.fetch_metadata(Some("t")).await.unwrap()),
        3
    );
    broker.add_partitions("t", 5);
    let offsets = consumer.offsets_for_times_for_topic("t", 0).await.unwrap();
    assert_eq!(offsets.len(), 5);
}

/// Added partitions reach a running group on both protocols: a classic
/// group's leader notices them, a KIP-848 coordinator by itself.
#[tokio::test]
async fn a_running_group_reads_added_partitions() {
    let protocols = [GroupProtocol::Classic, GroupProtocol::Consumer];
    futures::future::join_all(protocols.map(|protocol| async move {
        let broker = FakeBroker::start().await.unwrap();
        broker.create_topic("t", 1);
        let kafka = Kafka::builder(broker.bootstrap_servers())
            .request_timeout(T)
            .connect_timeout(T)
            .metadata_max_age(Duration::from_millis(500))
            .connect()
            .await
            .unwrap();
        let mode = Mode::Group(protocol);
        let consumer = subscribed(&kafka, mode, &["t"]).await;
        for partitions in [1, 4] {
            broker.add_partitions("t", partitions);
            let deadline = Instant::now() + 5 * T;
            loop {
                consumer.poll(STEP).await.unwrap();
                let mut assigned = consumer.assignment().await.remove("t").unwrap_or_default();
                assigned.sort_unstable();
                if assigned == (0..partitions).collect::<Vec<i32>>() {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "{protocol:?}: {assigned:?} of {partitions}"
                );
            }
        }
    }))
    .await;
}

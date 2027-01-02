//! Where a client can decode an answer correctly and still act on it
//! wrongly: which replica serves a fetch, where a position goes, which offset
//! a transaction commits and which transaction an admin call ends.
//!
//! Run: `cargo test --features test-broker --test java_semantics`
#![cfg(feature = "test-broker")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use krafka::admin::{
    AbortTransactionOptions, AbortTransactionSpec, AdminClient, AlterConsumerGroupOffsetsOptions,
    DescribeProducersOptions, FenceProducersOptions, ListConsumerGroupOffsetsOptions,
    ListOffsetsOptions, ListedOffset, OffsetSpec, TopicPartition,
};
use krafka::consumer::{
    AutoOffsetReset, Consumer, ConsumerRebalanceListener, IsolationLevel, OffsetAndMetadata,
};
use krafka::error::{ErrorCode, KrafkaError};
use krafka::testing::{ApiKey, Control, FakeBroker, Fault};
use krafka::{Kafka, Record, TimestampType};

const POLL: Duration = Duration::from_millis(200);

async fn connect(broker: &FakeBroker) -> Kafka {
    Kafka::builder(broker.bootstrap_servers())
        .connect()
        .await
        .unwrap()
}

async fn produce(kafka: &Kafka, count: usize) {
    let producer = kafka.producer().build().await.unwrap();
    for i in 0..count {
        let _ = producer
            .send(Record::new("t", format!("v{i}")))
            .await
            .unwrap();
    }
    producer.close().await.unwrap();
}

/// Poll until `count` records arrived; return their offsets.
async fn read(consumer: &Consumer, count: usize) -> Vec<i64> {
    let mut offsets = Vec::new();
    for _ in 0..50 {
        let records = consumer.poll(POLL).await.unwrap();
        offsets.extend(records.iter().map(|r| r.offset));
        if offsets.len() >= count {
            break;
        }
    }
    offsets
}

fn tp() -> TopicPartition {
    TopicPartition::new("t", 0)
}

fn code<T: std::fmt::Debug>(result: &krafka::Result<T>) -> Option<ErrorCode> {
    match result {
        Err(KrafkaError::Broker { code, .. }) => Some(*code),
        _ => None,
    }
}

// ── Closest replica ─────────────────────────────────────────────────────

/// Node 0 leads `t-0` and sends consumers to node 1.
async fn two_nodes() -> (FakeBroker, Kafka) {
    let broker = FakeBroker::start_cluster(2).await.unwrap();
    broker.create_topic("t", 1);
    broker.set_leader("t", 0, 0);
    assert!(broker.set_preferred_read_replica("t", 0, Some(1)));
    let kafka = connect(&broker).await;
    (broker, kafka)
}

async fn assigned(kafka: &Kafka) -> Consumer {
    let consumer = kafka
        .consumer_without_group()
        .client_rack("a")
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .build()
        .await
        .unwrap();
    consumer.assign("t", vec![0]).await.unwrap();
    consumer
}

#[tokio::test]
async fn the_leader_is_asked_once_and_the_replica_serves_the_rest() {
    let (broker, kafka) = two_nodes().await;
    let consumer = assigned(&kafka).await;
    for expected in 0..10 {
        produce(&kafka, 1).await;
        assert_eq!(read(&consumer, 1).await, [expected]);
    }
    let fetches = broker.request_nodes(ApiKey::Fetch);
    let leader = fetches.iter().filter(|&&node| node == 0).count();
    assert_eq!(leader, 1, "{fetches:?}");
    assert!(fetches.len() > 10, "{fetches:?}");
}

/// The replica is behind: its log ends before the position. The leader has
/// the record, so neither the position nor the reset policy may change.
#[tokio::test]
async fn out_of_range_on_a_replica_is_asked_of_the_leader() {
    let (broker, kafka) = two_nodes().await;
    produce(&kafka, 3).await;
    let consumer = assigned(&kafka).await;
    consumer.seek("t", 0, 1).await.unwrap();
    let fault = broker.inject(
        Fault::new(ApiKey::Fetch)
            .node(1)
            .then(Control::Error(ErrorCode::OffsetOutOfRange)),
    );
    // The leader answers again once the replica is refused.
    assert!(consumer.poll(POLL).await.unwrap().is_empty() || fault.hits() > 0);
    broker.set_preferred_read_replica("t", 0, None);
    assert_eq!(read(&consumer, 2).await, [1, 2]);
    assert!(fault.hits() > 0, "the replica was asked");
    assert!(
        broker.list_offsets_lookups().is_empty(),
        "no reset was looked up"
    );
}

// ── Positions ───────────────────────────────────────────────────────────

/// The leader has no records of the committed epoch, and the older one it
/// reports ends above the position.
#[tokio::test]
async fn a_group_resumes_at_an_offset_set_with_its_epoch() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("t", 1);
    let kafka = connect(&broker).await;
    produce(&kafka, 3).await;
    broker.bump_leader_epoch("t", 0);
    broker.bump_leader_epoch("t", 0);

    let committed = OffsetAndMetadata::new(1).with_leader_epoch(1);
    let set = kafka
        .admin()
        .alter_consumer_group_offsets(
            "g",
            [(tp(), committed.with_metadata("note"))],
            AlterConsumerGroupOffsetsOptions::default(),
        )
        .await
        .unwrap();
    assert!(set[&tp()].is_ok());
    let stored = kafka
        .admin()
        .list_consumer_group_offsets("g", ListConsumerGroupOffsetsOptions::default())
        .await
        .unwrap();
    let stored = stored[&tp()].as_ref().unwrap();
    assert_eq!(stored.leader_epoch, Some(1));
    assert_eq!(stored.metadata.as_deref(), Some("note"));
    let consumer = kafka
        .consumer("g")
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .build()
        .await
        .unwrap();
    consumer.subscribe(["t"]).await.unwrap();
    assert_eq!(read(&consumer, 2).await, [1, 2]);
    assert!(broker.request_count(ApiKey::OffsetForLeaderEpoch) > 0);
}

/// A record appended while the reset is being looked up is delivered.
#[tokio::test]
async fn a_duration_reset_delivers_a_record_appended_meanwhile() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("t", 1);
    let kafka = connect(&broker).await;
    let lookups = Arc::new(AtomicUsize::new(0));
    let arrived = Arc::clone(&lookups);
    broker.on(ApiKey::ListOffsets, move |_| {
        arrived.fetch_add(1, Ordering::SeqCst);
        Control::Delay(Duration::from_millis(300))
    });
    let consumer = kafka
        .consumer_without_group()
        .auto_offset_reset(AutoOffsetReset::ByDuration(Duration::from_secs(3600)))
        .build()
        .await
        .unwrap();
    consumer.assign("t", vec![0]).await.unwrap();
    let append = async {
        // The second lookup has arrived and is not answered yet.
        while lookups.load(Ordering::SeqCst) < 2 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        produce(&kafka, 1).await;
    };
    // One poll that outlasts both lookups.
    let (records, ()) = tokio::join!(consumer.poll(Duration::from_secs(5)), append);
    let offsets: Vec<i64> = records.unwrap().iter().map(|r| r.offset).collect();
    assert_eq!(offsets, [0]);
}

#[derive(Default)]
struct Seen {
    revoked: Mutex<usize>,
    lost: Mutex<usize>,
}

struct Listener(Arc<Seen>);

impl ConsumerRebalanceListener for Listener {
    async fn on_partitions_assigned(&self, _: &[TopicPartition]) {}
    async fn on_partitions_revoked(&self, partitions: &[TopicPartition]) {
        *self.0.revoked.lock().unwrap() += partitions.len();
    }
    async fn on_partitions_lost(&self, partitions: &[TopicPartition]) {
        *self.0.lost.lock().unwrap() += partitions.len();
    }
}

/// Another member may own the partitions by now, so a commit could overwrite
/// its progress.
#[tokio::test]
async fn closing_after_the_membership_was_lost_commits_nothing() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("t", 1);
    let kafka = connect(&broker).await;
    produce(&kafka, 1).await;
    let seen = Arc::new(Seen::default());
    let consumer = kafka
        .consumer("g")
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .auto_commit_interval(Duration::from_secs(60))
        .heartbeat_interval(Duration::from_millis(100))
        .max_poll_interval(Duration::from_millis(600))
        .rebalance_listener(Listener(Arc::clone(&seen)))
        .build()
        .await
        .unwrap();
    consumer.subscribe(["t"]).await.unwrap();
    assert_eq!(read(&consumer, 1).await, [0]);
    // The member leaves the group at the first heartbeat after the interval.
    tokio::time::sleep(Duration::from_millis(1_800)).await;
    consumer.close().await.unwrap();
    assert_eq!(broker.committed_offset("g", "t", 0), None);
    assert_eq!(
        (*seen.lost.lock().unwrap(), *seen.revoked.lock().unwrap()),
        (1, 0)
    );
}

// ── Offsets in a transaction ────────────────────────────────────────────

#[tokio::test]
async fn a_transaction_commits_the_epoch_and_the_metadata() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("t", 1);
    for _ in 0..7 {
        broker.bump_leader_epoch("t", 0);
    }
    let kafka = connect(&broker).await;
    produce(&kafka, 2).await;
    let consumer = kafka
        .consumer("g")
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .enable_auto_commit(false)
        .build()
        .await
        .unwrap();
    consumer.subscribe(["t"]).await.unwrap();
    let mut records = Vec::new();
    while records.len() < 2 {
        records.extend(consumer.poll(POLL).await.unwrap());
    }

    let producer = kafka.producer().build_transactional("tx").await.unwrap();
    producer.begin().unwrap();
    let group = consumer.group_metadata().await.unwrap();
    // The later record of a partition wins.
    producer
        .send_offsets(
            records.iter().map(|r| {
                let note = format!("after {}", r.offset);
                (r.topic_partition(), r.next_offset().with_metadata(note))
            }),
            &group,
        )
        .await
        .unwrap();
    producer.commit().await.unwrap();

    let committed = kafka
        .admin()
        .list_consumer_group_offsets("g", ListConsumerGroupOffsetsOptions::default())
        .await
        .unwrap();
    let committed = committed[&tp()].as_ref().unwrap();
    assert_eq!(committed.offset, Some(2));
    assert_eq!(committed.leader_epoch, Some(7));
    assert_eq!(committed.metadata.as_deref(), Some("after 1"));
}

// ── Admin ───────────────────────────────────────────────────────────────

async fn list(admin: &AdminClient, spec: OffsetSpec) -> krafka::Result<Option<ListedOffset>> {
    admin
        .list_offsets([(tp(), spec)], ListOffsetsOptions::default())
        .await?
        .remove(&tp())
        .unwrap()
}

#[tokio::test]
async fn no_such_offset_is_an_answer_and_not_an_error() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("t", 1);
    let kafka = connect(&broker).await;
    let admin = kafka.admin();
    for spec in [
        OffsetSpec::Timestamp(1),
        OffsetSpec::MaxTimestamp,
        OffsetSpec::LatestTiered,
    ] {
        broker.clear_requests();
        assert_eq!(list(&admin, spec).await.unwrap(), None, "{spec:?}");
        assert_eq!(broker.request_count(ApiKey::ListOffsets), 1, "{spec:?}");
    }
    let end = list(&admin, OffsetSpec::Latest).await.unwrap().unwrap();
    assert_eq!(end.offset, 0);
}

#[tokio::test]
async fn a_negative_timestamp_is_refused_before_a_request() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("t", 1);
    let kafka = connect(&broker).await;
    let consumer = assigned(&kafka).await;
    let refused = |result: krafka::Result<()>| {
        assert!(
            matches!(result, Err(KrafkaError::Config { .. })),
            "{result:?}"
        );
    };
    refused(consumer.seek_to_timestamp("t", 0, -2).await.map(drop));
    refused(
        consumer
            .offsets_for_times_for_topic("t", -1)
            .await
            .map(drop),
    );
    let mut offsets = consumer.offsets_for_times(&[("t", 0)], -3).await;
    refused(offsets.remove(&("t".to_string(), 0)).unwrap().map(drop));
    refused(
        list(&kafka.admin(), OffsetSpec::Timestamp(-1))
            .await
            .map(drop),
    );
    assert_eq!(broker.request_count(ApiKey::ListOffsets), 0);
}

/// An open transaction of `tx` on `t-0`.
async fn open_transaction(kafka: &Kafka) -> krafka::producer::TransactionalProducer {
    let producer = kafka.producer().build_transactional("tx").await.unwrap();
    producer.begin().unwrap();
    let _ = producer.send(Record::new("t", "x")).await.unwrap();
    producer
}

#[tokio::test]
async fn a_hanging_transaction_is_aborted_by_its_producer_and_epoch() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("t", 1);
    let kafka = connect(&broker).await;
    let admin = kafka.admin();
    // Two instances, so the open transaction has an epoch above zero.
    drop(kafka.producer().build_transactional("tx").await.unwrap());
    let _producer = open_transaction(&kafka).await;
    assert!(broker.forget_transaction("tx"));
    assert_eq!(broker.last_stable_offset("t", 0), Some(0));

    let producers = admin
        .describe_producers([tp()], DescribeProducersOptions::default())
        .await
        .unwrap();
    let spec = AbortTransactionSpec::new(tp(), &producers[&tp()].as_ref().unwrap()[0]);
    let mut stale = spec.clone();
    stale.producer_epoch -= 1;
    let refused = admin
        .abort_transaction(stale, AbortTransactionOptions::default())
        .await;
    assert_eq!(code(&refused), Some(ErrorCode::InvalidProducerEpoch));
    assert_eq!(broker.last_stable_offset("t", 0), Some(0), "still open");

    admin
        .abort_transaction(spec, AbortTransactionOptions::default())
        .await
        .unwrap();
    assert_eq!(broker.last_stable_offset("t", 0), Some(2));
    assert_eq!(broker.aborted_transactions("t", 0).len(), 1);
}

#[tokio::test]
async fn fencing_ends_the_transaction_and_its_producer() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("t", 1);
    let kafka = connect(&broker).await;
    let producer = open_transaction(&kafka).await;
    let (id, epoch) = broker.transactional_producer("tx").unwrap();

    let fenced = kafka
        .admin()
        .fence_producers(["tx", "unused"], FenceProducersOptions::default())
        .await
        .unwrap();
    let tx = fenced["tx"].as_ref().unwrap();
    assert_eq!(tx.producer_id, id);
    assert!(tx.producer_epoch > epoch);
    assert!(fenced["unused"].is_ok());
    assert!(!broker.transaction_is_open("tx"));
    assert_eq!(broker.aborted_transactions("t", 0).len(), 1);
    assert!(producer.commit().await.is_err(), "the producer is fenced");
}

// ── Broker timestamps ───────────────────────────────────────────────────

#[tokio::test]
async fn a_log_append_time_topic_has_the_brokers_time_everywhere() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("t", 1);
    broker.with_state(|state| {
        let topic = state.topics.get_mut("t").unwrap();
        topic
            .configs
            .insert("message.timestamp.type".into(), "LogAppendTime".into());
    });
    let kafka = connect(&broker).await;
    let producer = kafka.producer().build().await.unwrap();
    let before = broker.with_state(|state| state.now_ms());
    let sent = producer
        .send(Record::new("t", "v").timestamp(1_000))
        .await
        .unwrap();
    assert!(sent.timestamp >= before, "{sent:?}");

    let consumer = kafka
        .consumer_without_group()
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .isolation_level(IsolationLevel::ReadCommitted)
        .build()
        .await
        .unwrap();
    consumer.assign("t", vec![0]).await.unwrap();
    let mut records = Vec::new();
    while records.is_empty() {
        records = consumer.poll(POLL).await.unwrap();
    }
    assert_eq!(records[0].timestamp, sent.timestamp);
    assert_eq!(records[0].timestamp_type, TimestampType::LogAppendTime);

    let admin = kafka.admin();
    let newest = list(&admin, OffsetSpec::MaxTimestamp).await.unwrap();
    let newest = newest.unwrap();
    assert_eq!((newest.offset, newest.timestamp), (0, Some(sent.timestamp)));
    let later = list(&admin, OffsetSpec::Timestamp(sent.timestamp + 1)).await;
    assert_eq!(later.unwrap(), None);
}

// ── Rebootstrap ─────────────────────────────────────────────────────────

/// A connection that is still up would keep the client on the cluster the
/// broker told it to leave.
#[tokio::test]
async fn a_rebootstrap_sends_nothing_over_an_old_connection() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("t", 1);
    broker.set_api_versions(ApiKey::Metadata, 12, 13);
    let kafka = connect(&broker).await;
    produce(&kafka, 1).await;
    broker.on_once(ApiKey::Metadata, |_| {
        Control::Error(ErrorCode::RebootstrapRequired)
    });
    broker.clear_requests();
    let _ = kafka
        .admin()
        .list_topics(krafka::admin::ListTopicsOptions::default())
        .await;
    produce(&kafka, 1).await;
    let requests = broker.requests();
    let refused = requests
        .iter()
        .find(|r| r.api_key == ApiKey::Metadata)
        .unwrap();
    let old: Vec<_> = requests
        .iter()
        .filter(|r| r.sequence > refused.sequence && r.connection <= refused.connection)
        .collect();
    assert!(old.is_empty(), "{old:?}");
}

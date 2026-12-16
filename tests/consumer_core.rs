//! Consumer guarantees on their failure paths, against the fake broker:
//! cancelled polls, commits, seeks, rebalance listener contract, poll-interval
//! expiry on both group protocols, leader-epoch fencing, and ordering of
//! eager revocation and commits.
//!
//! Run: `cargo test --features test-broker --test consumer_core`
#![cfg(feature = "test-broker")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use krafka::consumer::{
    AutoOffsetReset, Consumer, ConsumerRebalanceListener, GroupProtocol, OffsetAndMetadata,
    TopicPartition,
};
use krafka::error::ErrorCode;
use krafka::testing::ApiKey;
use krafka::testing::{Control, FakeBroker};

const T: Duration = Duration::from_secs(2);

async fn produce(broker: &FakeBroker, topic: &str, n: usize) {
    let producer = krafka::Kafka::builder(broker.bootstrap_servers())
        .request_timeout(T)
        .connect_timeout(T)
        .connect()
        .await
        .unwrap()
        .producer()
        .build()
        .await
        .unwrap();
    for i in 0..n {
        let value = [b'v', (i % 256) as u8];
        let _ = producer
            .send(krafka::Record::new(
                topic,
                bytes::Bytes::copy_from_slice(&value),
            ))
            .await
            .unwrap();
    }
    let _ = producer.close().await;
}

async fn wait_assigned(consumer: &Consumer) {
    for _ in 0..50 {
        let _ = consumer.poll(Duration::from_millis(200)).await;
        if !consumer.assignment().await.is_empty() {
            return;
        }
    }
    panic!("never assigned");
}

async fn drain(consumer: &Consumer, polls: usize) -> Vec<i64> {
    let mut seen = Vec::new();
    for _ in 0..polls {
        seen.extend(
            consumer
                .poll(Duration::from_millis(200))
                .await
                .unwrap()
                .into_iter()
                .map(|r| r.offset),
        );
    }
    seen
}

/// Records the listener callbacks in order.
#[derive(Default, Clone)]
struct Events(Arc<Mutex<Vec<(&'static str, usize)>>>);

impl Events {
    fn push(&self, kind: &'static str, n: usize) {
        self.0.lock().unwrap().push((kind, n));
    }
    fn kinds(&self) -> Vec<&'static str> {
        self.0.lock().unwrap().iter().map(|(k, _)| *k).collect()
    }
    fn count(&self, kind: &str) -> usize {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|(k, _)| *k == kind)
            .count()
    }
}

impl ConsumerRebalanceListener for Events {
    async fn on_partitions_assigned(&self, p: &[TopicPartition]) {
        self.push("assigned", p.len());
    }
    async fn on_partitions_revoked(&self, p: &[TopicPartition]) {
        self.push("revoked", p.len());
    }
    async fn on_partitions_lost(&self, p: &[TopicPartition]) {
        self.push("lost", p.len());
    }
}

// ── US1: a cancelled poll loses nothing (F1) ────────────────────────────

/// `recv()` dropped while its rejoin is in flight: the join finishes on its
/// own task and the next `recv()` receives records.
#[tokio::test]
async fn a_recv_dropped_during_a_rejoin_does_not_strand_the_consumer() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("events", 1);
    produce(&broker, "events", 3).await;
    broker.on_once(ApiKey::JoinGroup, |_| {
        Control::Delay(Duration::from_millis(800))
    });

    let consumer = krafka::Kafka::builder(broker.bootstrap_servers())
        .request_timeout(T)
        .connect_timeout(T)
        .connect()
        .await
        .unwrap()
        .consumer("g-rejoin-cancel")
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .build()
        .await
        .unwrap();
    consumer.subscribe(&["events"]).await.unwrap();

    let dropped = tokio::time::timeout(Duration::from_millis(200), consumer.recv()).await;
    assert!(dropped.is_err(), "setup: recv is dropped mid-join");

    let record = tokio::time::timeout(Duration::from_secs(10), consumer.recv())
        .await
        .expect("the consumer recovers from a dropped rejoin")
        .unwrap()
        .expect("the consumer is open");
    assert_eq!(record.offset, 0);
    let _ = consumer.close().await;
}

// ── US2: commit never moves the position; commits land in order (F2, F10) ──

#[tokio::test]
async fn committing_does_not_move_the_position() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("events", 1);
    produce(&broker, "events", 10).await;

    let consumer = krafka::Kafka::builder(broker.bootstrap_servers())
        .request_timeout(T)
        .connect_timeout(T)
        .connect()
        .await
        .unwrap()
        .consumer("g-f2")
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .enable_auto_commit(false)
        .build()
        .await
        .unwrap();
    consumer.subscribe(&["events"]).await.unwrap();

    let mut first = Vec::new();
    for _ in 0..20 {
        first.extend(consumer.poll(Duration::from_millis(200)).await.unwrap());
        if first.len() >= 10 {
            break;
        }
    }
    assert_eq!(first.len(), 10);

    let mut offsets = ahash::AHashMap::new();
    offsets.insert(
        TopicPartition::new("events", 0),
        OffsetAndMetadata::with_metadata(3, "ckpt"),
    );
    consumer.commit_offsets(&offsets).await.unwrap();
    assert_eq!(broker.committed_offset("g-f2", "events", 0), Some(3));
    assert_eq!(consumer.position("events", 0).await, Some(10));
    assert!(
        drain(&consumer, 3).await.is_empty(),
        "nothing is re-delivered"
    );
    let _ = consumer.close().await;
}

/// A first commit whose first attempt fails retriably, and a second commit
/// made while it waits to retry: the broker ends at the second one.
#[tokio::test]
async fn a_retried_commit_never_lands_after_a_newer_one() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("events", 1);
    let consumer = Arc::new(
        krafka::Kafka::builder(broker.bootstrap_servers())
            .request_timeout(T)
            .connect_timeout(T)
            .connect()
            .await
            .unwrap()
            .consumer("g-order")
            .auto_offset_reset(AutoOffsetReset::Earliest)
            .enable_auto_commit(false)
            .build()
            .await
            .unwrap(),
    );
    consumer.subscribe(&["events"]).await.unwrap();
    wait_assigned(&consumer).await;

    broker.on_once(ApiKey::OffsetCommit, |_| {
        Control::Error(ErrorCode::CoordinatorLoadInProgress)
    });
    let commit = |offset: i64| {
        let consumer = Arc::clone(&consumer);
        async move {
            let mut offsets = ahash::AHashMap::new();
            offsets.insert(
                TopicPartition::new("events", 0),
                OffsetAndMetadata::new(offset),
            );
            consumer.commit_offsets(&offsets).await
        }
    };
    let older = tokio::spawn(commit(100));
    tokio::time::sleep(Duration::from_millis(30)).await;
    let newer = tokio::spawn(commit(200));
    older.await.unwrap().unwrap();
    newer.await.unwrap().unwrap();
    assert_eq!(broker.committed_offset("g-order", "events", 0), Some(200));
    let _ = consumer.close().await;
}

// ── US5: seek (F7, F8) ──────────────────────────────────────────────────

#[tokio::test]
async fn seek_to_beginning_lands_at_the_log_start_offset() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("events", 1);
    produce(&broker, "events", 10).await;
    broker.with_state(|s| s.partition_mut("events", 0).unwrap().log_start_offset = 5);

    let consumer = krafka::Kafka::builder(broker.bootstrap_servers())
        .request_timeout(T)
        .connect_timeout(T)
        .connect()
        .await
        .unwrap()
        .consumer_without_group()
        .build()
        .await
        .unwrap();
    consumer.assign("events", vec![0]).await.unwrap();
    let _ = consumer.poll(Duration::from_millis(100)).await;
    consumer.seek_to_beginning("events", 0).await.unwrap();
    assert_eq!(consumer.position("events", 0).await, Some(5));
    assert_eq!(drain(&consumer, 5).await, (5..10).collect::<Vec<_>>());
    let _ = consumer.close().await;
}

/// The default `max_poll_records` hands a 5000-record response out over ten
/// polls; the partition must not be fetched again while that lasts.
#[tokio::test]
async fn a_response_larger_than_one_poll_is_fetched_once() {
    const RECORDS: usize = 5000;
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("events", 1);
    let kafka = krafka::Kafka::builder(broker.bootstrap_servers())
        .request_timeout(T)
        .connect_timeout(T)
        .connect()
        .await
        .unwrap();
    let producer = kafka.producer().build().await.unwrap();
    let mut handles = Vec::with_capacity(RECORDS);
    for _ in 0..RECORDS {
        handles.push(
            producer
                .enqueue(krafka::Record::new("events", "v"))
                .await
                .unwrap(),
        );
    }
    for handle in handles {
        let _ = handle.await.unwrap();
    }
    let _ = producer.close().await;

    let consumer = kafka.consumer_without_group().build().await.unwrap();
    consumer.assign("events", vec![0]).await.unwrap();
    consumer.seek("events", 0, 0).await.unwrap();
    let mut seen = Vec::with_capacity(RECORDS);
    while seen.len() < RECORDS {
        let records = consumer.poll(T).await.unwrap();
        assert!(!records.is_empty(), "stalled after {} records", seen.len());
        seen.extend(records.into_iter().map(|r| r.offset));
    }

    assert_eq!(seen, (0..RECORDS as i64).collect::<Vec<_>>());
    assert_eq!(broker.request_count(ApiKey::Fetch), 1);
    let _ = consumer.close().await;
}

/// A partition that has run dry is fetched again while another one is still
/// handing out a large response.
#[tokio::test]
async fn a_drained_partition_is_fetched_while_another_holds_a_response() {
    const BACKLOG: usize = 5000;
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("events", 2);
    let kafka = krafka::Kafka::builder(broker.bootstrap_servers())
        .request_timeout(T)
        .connect_timeout(T)
        .connect()
        .await
        .unwrap();
    let producer = kafka.producer().build().await.unwrap();
    let mut handles = Vec::with_capacity(BACKLOG);
    for _ in 0..BACKLOG {
        handles.push(
            producer
                .enqueue(krafka::Record::new("events", "v").partition(0))
                .await
                .unwrap(),
        );
    }
    for handle in handles {
        let _ = handle.await.unwrap();
    }

    let consumer = kafka.consumer_without_group().build().await.unwrap();
    consumer.assign("events", vec![0, 1]).await.unwrap();
    consumer.seek("events", 0, 0).await.unwrap();
    consumer.seek("events", 1, 0).await.unwrap();
    let first = consumer.poll(T).await.unwrap();
    assert!(first.iter().all(|r| r.partition == 0));

    let _ = producer
        .send(krafka::Record::new("events", "live").partition(1))
        .await
        .unwrap();
    let mut backlog_seen = first.len();
    loop {
        let records = consumer.poll(T).await.unwrap();
        assert!(!records.is_empty(), "stalled");
        if records.iter().any(|r| r.partition == 1) {
            break;
        }
        backlog_seen += records.len();
    }

    assert!(
        backlog_seen < BACKLOG,
        "partition 1 waited for the whole backlog of partition 0"
    );
    let _ = producer.close().await;
    let _ = consumer.close().await;
}

#[tokio::test]
async fn seek_on_an_unowned_partition_is_rejected_and_not_stored() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("events", 1);
    produce(&broker, "events", 10).await;

    let consumer = krafka::Kafka::builder(broker.bootstrap_servers())
        .request_timeout(T)
        .connect_timeout(T)
        .connect()
        .await
        .unwrap()
        .consumer("g-f8")
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .build()
        .await
        .unwrap();
    assert!(consumer.seek("events", 0, 7).await.is_err());
    consumer.subscribe(&["events"]).await.unwrap();
    let mut seen = Vec::new();
    for _ in 0..15 {
        seen.extend(drain(&consumer, 1).await);
        if seen.len() >= 10 {
            break;
        }
    }
    assert_eq!(
        seen,
        (0..10).collect::<Vec<_>>(),
        "the group's reset position wins"
    );
    let _ = consumer.close().await;
}

// ── US6: the listener contract (F3, F9) ─────────────────────────────────

struct SlowRevoke {
    consumer: Arc<std::sync::OnceLock<Weak<Consumer>>>,
}

impl ConsumerRebalanceListener for SlowRevoke {
    async fn on_partitions_assigned(&self, _p: &[TopicPartition]) {}
    async fn on_partitions_revoked(&self, _p: &[TopicPartition]) {
        tokio::time::sleep(Duration::from_secs(6)).await;
        let consumer = self.consumer.get().unwrap().upgrade().unwrap();
        assert_eq!(consumer.position("events", 0).await, Some(1));
        consumer.commit().await.unwrap();
    }
}

#[tokio::test]
async fn a_slow_revocation_callback_runs_to_completion() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("events", 1);
    produce(&broker, "events", 1).await;
    let handle = Arc::new(std::sync::OnceLock::new());
    let consumer = krafka::Kafka::builder(broker.bootstrap_servers())
        .request_timeout(T)
        .connect_timeout(T)
        .connect()
        .await
        .unwrap()
        .consumer("g-f3")
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .enable_auto_commit(false)
        .rebalance_listener(SlowRevoke {
            consumer: handle.clone(),
        })
        .build()
        .await
        .unwrap();
    let consumer = Arc::new(consumer);
    assert!(handle.set(Arc::downgrade(&consumer)).is_ok());
    consumer.subscribe(&["events"]).await.unwrap();
    let record = tokio::time::timeout(T, consumer.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(record.offset, 0);

    let t0 = Instant::now();
    tokio::time::timeout(Duration::from_secs(12), consumer.unsubscribe())
        .await
        .unwrap()
        .unwrap();
    assert!(t0.elapsed() >= Duration::from_secs(6));
    assert_eq!(broker.request_count(ApiKey::OffsetCommit), 1);
    let _ = consumer.close().await;
}

/// Classic expiry: one `lost`, no error, an automatic rejoin, and `close()`
/// revokes only what was assigned after the rejoin.
#[tokio::test]
async fn classic_expiry_reports_the_loss_once_and_rejoins() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("events", 2);
    let events = Events::default();
    let consumer = krafka::Kafka::builder(broker.bootstrap_servers())
        .request_timeout(T)
        .connect_timeout(T)
        .connect()
        .await
        .unwrap()
        .consumer("g-f9")
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .max_poll_interval(Duration::from_secs(1))
        .heartbeat_interval(Duration::from_millis(200))
        .session_timeout(Duration::from_secs(6))
        .rebalance_listener(events.clone())
        .build()
        .await
        .unwrap();
    consumer.subscribe(&["events"]).await.unwrap();
    wait_assigned(&consumer).await;
    let joins_before = broker.request_count(ApiKey::JoinGroup);

    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(
        broker.request_count(ApiKey::LeaveGroup) >= 1,
        "the member left on expiry"
    );
    for _ in 0..3 {
        consumer.poll(Duration::from_millis(200)).await.unwrap();
    }
    assert_eq!(events.count("lost"), 1, "the loss is reported once");
    assert!(
        broker.request_count(ApiKey::JoinGroup) > joins_before,
        "it rejoined"
    );
    assert!(
        !consumer.assignment().await.is_empty(),
        "and was assigned again"
    );

    let commits = broker.request_count(ApiKey::OffsetCommit);
    let _ = consumer.close().await;
    assert_eq!(
        events.kinds(),
        vec!["assigned", "lost", "assigned", "revoked"]
    );
    assert!(broker.request_count(ApiKey::OffsetCommit) >= commits);
}

// ── KIP-848 poll-interval enforcement ────────────────────

async fn stall(protocol: GroupProtocol, heartbeat: ApiKey, group: &str) {
    stall_on(protocol, None, heartbeat, group).await;
}

/// [`stall`] on a cluster that finalized `group_version`.
async fn stall_on(
    protocol: GroupProtocol,
    group_version: Option<i16>,
    heartbeat: ApiKey,
    group: &str,
) {
    let broker = FakeBroker::start().await.unwrap();
    if let Some(level) = group_version {
        broker.set_finalized_feature("group.version", level);
    }
    broker.create_topic("events", 2);
    let events = Events::default();
    let consumer = krafka::Kafka::builder(broker.bootstrap_servers())
        .request_timeout(T)
        .connect_timeout(T)
        .connect()
        .await
        .unwrap()
        .consumer(group)
        .group_protocol(protocol)
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .max_poll_interval(Duration::from_secs(2))
        .heartbeat_interval(Duration::from_millis(500))
        .rebalance_listener(events.clone())
        .build()
        .await
        .unwrap();
    consumer.subscribe(&["events"]).await.unwrap();
    wait_assigned(&consumer).await;

    tokio::time::sleep(Duration::from_secs(4)).await;
    let heartbeats = broker.request_count(heartbeat);
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        broker.request_count(heartbeat),
        heartbeats,
        "{protocol:?}: no heartbeat after the member left"
    );
    let members_after_stall = broker.with_state(|s| {
        s.groups
            .get(group)
            .map_or(0, |g| g.members.len() + g.consumer_members.len())
    });
    assert_eq!(
        members_after_stall, 0,
        "{protocol:?}: the stalled member left the group"
    );

    consumer
        .poll(Duration::from_millis(200))
        .await
        .expect("the poll after expiry returns no error");
    assert_eq!(events.count("lost"), 1, "{protocol:?}");
    wait_assigned(&consumer).await;
    assert_eq!(events.count("lost"), 1, "{protocol:?}: reported once");
    let _ = consumer.close().await;
}

#[tokio::test]
async fn a_stalled_kip848_member_leaves_and_rejoins() {
    stall(
        GroupProtocol::Consumer,
        ApiKey::ConsumerGroupHeartbeat,
        "g-c1",
    )
    .await;
}

#[tokio::test]
async fn a_stalled_classic_member_leaves_and_rejoins() {
    stall(GroupProtocol::Classic, ApiKey::Heartbeat, "g-c1-classic").await;
}

#[tokio::test]
async fn a_stalled_auto_member_leaves_and_rejoins_on_either_protocol() {
    stall_on(
        GroupProtocol::Auto,
        None,
        ApiKey::Heartbeat,
        "g-c1-auto-classic",
    )
    .await;
    stall_on(
        GroupProtocol::Auto,
        Some(1),
        ApiKey::ConsumerGroupHeartbeat,
        "g-c1-auto-consumer",
    )
    .await;
}

/// A consumer that polls within the interval never leaves (negative
/// control for spurious expiry).
#[tokio::test]
async fn a_polling_kip848_member_does_not_expire() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("events", 2);
    let events = Events::default();
    let consumer = krafka::Kafka::builder(broker.bootstrap_servers())
        .request_timeout(T)
        .connect_timeout(T)
        .connect()
        .await
        .unwrap()
        .consumer("g-c1-ok")
        .group_protocol(GroupProtocol::Consumer)
        .max_poll_interval(Duration::from_secs(2))
        .rebalance_listener(events.clone())
        .build()
        .await
        .unwrap();
    consumer.subscribe(&["events"]).await.unwrap();
    wait_assigned(&consumer).await;
    for _ in 0..8 {
        consumer.poll(Duration::from_millis(500)).await.unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert_eq!(events.count("lost"), 0);
    let _ = consumer.close().await;
}

/// `STALE_MEMBER_EPOCH` on a heartbeat is a loss: reported once, then the
/// member rejoins at epoch 0 (F13).
#[tokio::test]
async fn a_stale_member_epoch_on_the_heartbeat_loses_the_partitions_once() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("events", 2);
    let events = Events::default();
    let consumer = krafka::Kafka::builder(broker.bootstrap_servers())
        .request_timeout(T)
        .connect_timeout(T)
        .connect()
        .await
        .unwrap()
        .consumer("g-f13")
        .group_protocol(GroupProtocol::Consumer)
        .rebalance_listener(events.clone())
        .build()
        .await
        .unwrap();
    consumer.subscribe(&["events"]).await.unwrap();
    wait_assigned(&consumer).await;
    broker.on_once(ApiKey::ConsumerGroupHeartbeat, |_| {
        Control::Error(ErrorCode::StaleMemberEpoch)
    });
    for _ in 0..40 {
        consumer.poll(Duration::from_millis(200)).await.unwrap();
        if events.count("lost") == 1 && !consumer.assignment().await.is_empty() {
            break;
        }
    }
    assert_eq!(events.count("lost"), 1);
    assert!(
        !consumer.assignment().await.is_empty(),
        "rejoined and reassigned"
    );
    let _ = consumer.close().await;
}

// ── US4: eager revoke before assign (F4) ────────────────────────────────

/// Notes the JoinGroup count the broker had seen when the revocation ran.
struct RevokeProbe {
    broker: Weak<FakeBroker>,
    joins_at_revoke: Arc<AtomicUsize>,
}

impl ConsumerRebalanceListener for RevokeProbe {
    async fn on_partitions_assigned(&self, _p: &[TopicPartition]) {}
    async fn on_partitions_revoked(&self, _p: &[TopicPartition]) {
        if let Some(b) = self.broker.upgrade() {
            self.joins_at_revoke
                .store(b.request_count(ApiKey::JoinGroup), Ordering::SeqCst);
        }
    }
}

#[tokio::test]
async fn an_eager_member_commits_and_revokes_before_it_rejoins() {
    let broker = Arc::new(FakeBroker::start().await.unwrap());
    broker.create_topic("events", 1);
    produce(&broker, "events", 5).await;
    let joins_at_revoke = Arc::new(AtomicUsize::new(usize::MAX));
    let consumer = krafka::Kafka::builder(broker.bootstrap_servers())
        .request_timeout(T)
        .connect_timeout(T)
        .connect()
        .await
        .unwrap()
        .consumer("g-f4")
        .partition_assignment_strategy(krafka::consumer::PartitionAssignmentStrategy::Range)
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .heartbeat_interval(Duration::from_millis(100))
        .rebalance_listener(RevokeProbe {
            broker: Arc::downgrade(&broker),
            joins_at_revoke: joins_at_revoke.clone(),
        })
        .build()
        .await
        .unwrap();
    consumer.subscribe(&["events"]).await.unwrap();
    let mut got = 0;
    for _ in 0..20 {
        got += consumer
            .poll(Duration::from_millis(200))
            .await
            .unwrap()
            .len();
        if got >= 5 {
            break;
        }
    }
    let joins = broker.request_count(ApiKey::JoinGroup);

    broker.on_once(ApiKey::Heartbeat, |_| {
        Control::Error(ErrorCode::RebalanceInProgress)
    });
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        broker.request_count(ApiKey::JoinGroup),
        joins,
        "no JoinGroup from the heartbeat task under an eager protocol"
    );

    let commits = broker.requests();
    let _ = consumer.poll(Duration::from_secs(1)).await.unwrap();
    assert_eq!(
        joins_at_revoke.load(Ordering::SeqCst),
        joins,
        "on_partitions_revoked ran before the rejoin"
    );
    let log = broker.requests();
    let new = &log[commits.len()..];
    let commit_at = new.iter().position(|r| r.api_key == ApiKey::OffsetCommit);
    let join_at = new.iter().position(|r| r.api_key == ApiKey::JoinGroup);
    assert!(
        matches!((commit_at, join_at), (Some(c), Some(j)) if c < j),
        "commit before join: {commit_at:?} {join_at:?}"
    );
    assert_eq!(broker.committed_offset("g-f4", "events", 0), Some(5));
    let _ = consumer.close().await;
}

// ── Leader epoch on every ListOffsets; fenced-partition backoff ──

#[tokio::test]
async fn a_group_reset_carries_the_leader_epoch_and_refreshes_when_fenced() {
    let broker = Arc::new(FakeBroker::start().await.unwrap());
    broker.create_topic("events", 1);
    let consumer = krafka::Kafka::builder(broker.bootstrap_servers())
        .request_timeout(T)
        .connect_timeout(T)
        .connect()
        .await
        .unwrap()
        .consumer("g-c2")
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .build()
        .await
        .unwrap();
    let weak = Arc::downgrade(&broker);
    broker.on_once(ApiKey::ListOffsets, move |_| {
        if let Some(b) = weak.upgrade() {
            b.bump_leader_epoch("events", 0);
        }
        Control::Pass
    });
    consumer.subscribe(&["events"]).await.unwrap();
    wait_assigned(&consumer).await;
    for _ in 0..5 {
        let _ = consumer.poll(Duration::from_millis(200)).await;
    }
    assert!(
        broker.request_count(ApiKey::ListOffsets) >= 2,
        "fenced, then retried"
    );
    assert!(
        broker.request_count(ApiKey::Metadata) >= 2,
        "with a metadata refresh between"
    );
    assert!(
        broker.request_count(ApiKey::ListOffsets) <= 20,
        "and no hot loop"
    );
    let _ = consumer.close().await;
}

/// A partition whose every fetch is fenced draws a bounded number of
/// requests, and a healthy partition on another broker keeps flowing.
#[tokio::test]
async fn a_permanently_fenced_partition_backs_off() {
    let broker = FakeBroker::start_cluster(2).await.unwrap();
    broker.create_topic("fenced", 1);
    broker.create_topic("healthy", 1);
    broker.set_leader("fenced", 0, 0);
    broker.set_leader("healthy", 0, 1);
    produce(&broker, "healthy", 1_000).await;

    let consumer = krafka::Kafka::builder(broker.bootstrap_servers())
        .request_timeout(T)
        .connect_timeout(T)
        .connect()
        .await
        .unwrap()
        .consumer_without_group()
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .build()
        .await
        .unwrap();
    consumer.assign("fenced", vec![0]).await.unwrap();
    consumer.assign("healthy", vec![0]).await.unwrap();

    broker.on(ApiKey::Fetch, |info| {
        if info.node_id == 0 {
            Control::Error(ErrorCode::FencedLeaderEpoch)
        } else {
            Control::Pass
        }
    });
    let fetches_before = broker
        .request_nodes(ApiKey::Fetch)
        .iter()
        .filter(|n| **n == 0)
        .count();
    let metadata_before = broker.request_count(ApiKey::Metadata);
    let mut healthy = 0;
    let t0 = Instant::now();
    while t0.elapsed() < Duration::from_secs(2) {
        healthy += consumer
            .poll(Duration::from_millis(100))
            .await
            .unwrap()
            .iter()
            .filter(|r| &*r.topic == "healthy")
            .count();
    }
    let fenced_fetches = broker
        .request_nodes(ApiKey::Fetch)
        .iter()
        .filter(|n| **n == 0)
        .count()
        - fetches_before;
    // The 100 ms doubling schedule allows about five attempts in 2 s; the
    // spec's ceiling is 20. Without the backoff the metadata refresh rate
    // limiter alone still lets about 19 through, so 10 is the bound tested.
    assert!(
        fenced_fetches <= 10,
        "{fenced_fetches} fetches of a fenced partition in 2 s"
    );
    assert!(fenced_fetches >= 2, "it is retried");
    assert!(
        broker.request_count(ApiKey::Metadata) > metadata_before,
        "metadata is refreshed"
    );
    assert_eq!(healthy, 1_000, "the healthy partition is delivered in full");
    assert!(broker.request_count(ApiKey::ListOffsets) <= 20);
    broker.clear_faults();
    produce(&broker, "fenced", 1).await;
    let recovered = tokio::time::timeout(Duration::from_secs(5), consumer.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!((&*recovered.topic, recovered.offset), ("fenced", 0));
    consumer.close().await.unwrap();
}

// ── A join round the coordinator holds past request_timeout ─────────────

/// Which request of a cooperative member's background rejoin the
/// coordinator holds for longer than `request_timeout`.
#[derive(Clone, Copy)]
enum Held {
    /// The `JoinGroup`, parked until the group's last member rejoins.
    Join,
    /// The `SyncGroup`, parked until the leader's arrives.
    Sync,
}

/// Run one background rejoin whose `held` request the fake coordinator
/// answers after three request timeouts, and check the member finished
/// that one round: one `JoinGroup`, one `SyncGroup`, no connection closed
/// for a timed-out request, nothing revoked or lost. With `commit`, a commit
/// made while the round is held is refused without an `OffsetCommit`.
async fn a_held_round_completes(held: Held, commit: bool, group: &str) {
    let broker = Arc::new(FakeBroker::start().await.unwrap());
    broker.create_topic("events", 1);
    let events = Events(Arc::default());
    let kafka = krafka::Kafka::builder(broker.bootstrap_servers())
        .request_timeout(T)
        .connect_timeout(T)
        .connect()
        .await
        .unwrap();
    let consumer = kafka
        .consumer(group)
        .partition_assignment_strategy(
            krafka::consumer::PartitionAssignmentStrategy::CooperativeSticky,
        )
        .heartbeat_interval(Duration::from_millis(100))
        .rebalance_listener(Events(events.0.clone()))
        .build()
        .await
        .unwrap();
    consumer.subscribe(&["events"]).await.unwrap();
    wait_assigned(&consumer).await;
    if commit {
        produce(&broker, "events", 3).await;
        assert_eq!(drain(&consumer, 10).await.len(), 3);
    }
    let joins = broker.request_count(ApiKey::JoinGroup);
    let syncs = broker.request_count(ApiKey::SyncGroup);
    let commits = broker.request_count(ApiKey::OffsetCommit);

    let api = match held {
        Held::Join => ApiKey::JoinGroup,
        Held::Sync => ApiKey::SyncGroup,
    };
    broker.on_once(api, |_| Control::Delay(T * 3));
    broker.on_once(ApiKey::Heartbeat, |_| {
        Control::Error(ErrorCode::RebalanceInProgress)
    });
    // The round has ended once its SyncGroup was answered: the heartbeats
    // after it are written after the answer.
    let deadline = Instant::now() + T * 10;
    if commit {
        while broker.request_count(ApiKey::JoinGroup) == joins {
            assert!(Instant::now() < deadline, "the round never started");
            let _ = consumer.poll(Duration::from_millis(200)).await;
        }
        let refused = consumer.commit().await;
        assert!(
            matches!(
                refused,
                Err(krafka::KrafkaError::Broker {
                    code: ErrorCode::RebalanceInProgress,
                    ..
                })
            ),
            "{refused:?}"
        );
        assert_eq!(broker.request_count(ApiKey::OffsetCommit), commits);
    }
    while broker.request_count(ApiKey::SyncGroup) == syncs {
        assert!(Instant::now() < deadline, "the round never synced");
        let _ = consumer.poll(Duration::from_millis(200)).await;
    }
    let heartbeats = broker.request_count(ApiKey::Heartbeat);
    while broker.request_count(ApiKey::Heartbeat) < heartbeats + 3 {
        assert!(Instant::now() < deadline, "heartbeats never resumed");
        let _ = consumer.poll(Duration::from_millis(200)).await;
    }

    assert_eq!(kafka.metrics().connections.stalled_connections, 0);
    assert_eq!(
        broker.request_count(ApiKey::JoinGroup),
        joins + 1,
        "one join"
    );
    assert_eq!(
        broker.request_count(ApiKey::SyncGroup),
        syncs + 1,
        "one sync"
    );
    assert_eq!(events.count("lost"), 0, "{:?}", events.kinds());
    assert_eq!(events.count("revoked"), 0, "{:?}", events.kinds());
    assert!(!consumer.assignment().await.is_empty());
    if commit {
        consumer.commit().await.unwrap();
    }
    let _ = consumer.close().await;
}

/// No heartbeat is written behind a `JoinGroup` the coordinator holds: it
/// would time out and close the connection, failing the round, or be
/// answered after the join with the old generation (`ILLEGAL_GENERATION`)
/// and drop the assignment the round just gave.
#[tokio::test]
async fn no_heartbeat_is_sent_while_a_held_join_is_in_flight() {
    a_held_round_completes(Held::Join, false, "g-held-join").await;
}

/// A `SyncGroup` the coordinator holds until the leader syncs has the
/// join's budget (the rebalance timeout), not `request_timeout`.
#[tokio::test]
async fn a_held_sync_has_the_join_budget() {
    a_held_round_completes(Held::Sync, false, "g-held-sync").await;
}

/// No commit is written behind a held `JoinGroup` either: it would close the
/// connection the same way, or draw `ILLEGAL_GENERATION` and start another
/// round. The commit fails with `REBALANCE_IN_PROGRESS` instead, and
/// auto-commit waits for the round to end.
#[tokio::test]
async fn a_commit_during_a_held_join_is_refused() {
    a_held_round_completes(Held::Join, true, "g-held-commit").await;
}

/// A heartbeat can revoke ownership while a registry lookup is suspended.
/// The application should not need to resolve the lookup to let the group progress.
#[tokio::test]
async fn fencing_interrupts_typed_delivery_before_any_commit() {
    struct BlockOnce(Arc<tokio::sync::Notify>, AtomicBool);
    impl krafka::serdes::TypedDeserializer for BlockOnce {
        type Output = bytes::Bytes;
        async fn deserialize(
            &self,
            _: &str,
            _: &krafka::Headers,
            bytes: bytes::Bytes,
            _: bool,
        ) -> krafka::Result<bytes::Bytes> {
            if !self.1.swap(true, Ordering::AcqRel) {
                self.0.notify_one();
                std::future::pending::<()>().await;
            }
            Ok(bytes)
        }
    }

    for (protocol, api, code) in [
        (
            GroupProtocol::Classic,
            ApiKey::Heartbeat,
            ErrorCode::UnknownMemberId,
        ),
        (
            GroupProtocol::Consumer,
            ApiKey::ConsumerGroupHeartbeat,
            ErrorCode::StaleMemberEpoch,
        ),
    ] {
        let broker = FakeBroker::start().await.unwrap();
        broker.create_topic("events", 2);
        let events = Events::default();
        let consumer = broker
            .kafka()
            .connect()
            .await
            .unwrap()
            .consumer("suspended")
            .group_protocol(protocol)
            .auto_offset_reset(AutoOffsetReset::Earliest)
            .enable_auto_commit(false)
            .heartbeat_interval(Duration::from_millis(100))
            .rebalance_listener(events.clone())
            .build()
            .await
            .unwrap();
        consumer.subscribe(["events"]).await.unwrap();
        wait_assigned(&consumer).await;
        produce(&broker, "events", 1).await;
        let entered = Arc::new(tokio::sync::Notify::new());
        let typed = consumer.typed(Ok, BlockOnce(entered.clone(), AtomicBool::new(false)));
        {
            let poll = typed.poll(Duration::from_secs(5));
            tokio::pin!(poll);
            tokio::select! {
                ()=entered.notified()=>{},
                result=&mut poll=>panic!("poll returned before entering the decoder: {result:?}"),
                ()=tokio::time::sleep(T)=>panic!("decoder did not start"),
            }
            broker.on_once(api, move |_| Control::Error(code));
            let batch = tokio::time::timeout(Duration::from_secs(4), poll)
                .await
                .expect("heartbeat fencing must interrupt the lookup")
                .unwrap();
            assert!(batch.is_empty());
        }
        assert_eq!(broker.request_count(ApiKey::OffsetCommit), 0);
        let replay = tokio::time::timeout(Duration::from_secs(8), typed.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(replay.offset, 0);
        assert_eq!(events.count("lost"), 1);
        typed.consumer().close().await.unwrap();
    }
}

#[tokio::test]
async fn live_fetch_is_distinct_from_paused_and_unassigned() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("events", 1);
    let kafka = krafka::Kafka::builder(broker.bootstrap_servers())
        .connect()
        .await
        .unwrap();
    let consumer = kafka.consumer_without_group().build().await.unwrap();
    assert_eq!(consumer.metrics().consumer.assigned_partitions, 0);
    consumer.assign("events", vec![0]).await.unwrap();
    consumer.pause("events", &[0]).await;
    let paused = consumer.metrics().consumer;
    assert_eq!(
        (paused.assigned_partitions, paused.paused_partitions),
        (1, 1)
    );
    assert_eq!(paused.polling.active, 0);
    consumer.resume("events", &[0]).await;
    consumer.seek("events", 0, 0).await.unwrap();
    broker.on_once(ApiKey::Fetch, |_| Control::Delay(T));
    let mut poll = Box::pin(consumer.poll(T));
    tokio::select! {
        result=&mut poll => panic!("unexpected early result {result:?}"),
        seen=broker.wait_for_requests(ApiKey::Fetch,1,T) => assert!(seen),
    }
    let busy = kafka.metrics().consumer;
    assert_eq!(
        (
            busy.polling.active,
            busy.fetching.active,
            busy.decoding.active
        ),
        (1, 1, 0)
    );
    drop(poll);
    assert_eq!(consumer.metrics().consumer.fetching, Default::default());
    assert_eq!(consumer.metrics().consumer.polling, Default::default());
    consumer.close().await.unwrap();
}

// ── Node churn ──────────────────────────────────────────────────────────

async fn churn_member(broker: &FakeBroker) -> Consumer {
    let consumer = krafka::Kafka::builder(broker.bootstrap_servers())
        .request_timeout(T)
        .connect_timeout(T)
        .connect()
        .await
        .unwrap()
        .consumer("churn")
        .group_protocol(GroupProtocol::Consumer)
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .build()
        .await
        .unwrap();
    consumer.subscribe(&["c"]).await.unwrap();
    consumer
}

/// Two KIP-848 members consume while nodes join, leave and swap leadership,
/// the group coordinator's node among them: every record is consumed and no
/// partition is ever owned by both members.
#[tokio::test]
async fn group_members_never_share_a_partition_through_node_churn() {
    let broker = FakeBroker::start_cluster(3).await.unwrap();
    broker.create_topic("c", 4);
    let members = [churn_member(&broker).await, churn_member(&broker).await];

    let mut seen = std::collections::HashSet::new();
    let mut produced = 0;
    let mut step = 0;
    let deadline = Instant::now() + Duration::from_secs(30);
    while (seen.len() < produced || step <= 5) && Instant::now() < deadline {
        match step {
            0 => {}
            1 => {
                broker.add_node().await.unwrap();
            }
            2 => {
                broker.shuffle_leaders(11);
            }
            3 => broker.remove_node(0).unwrap(),
            4 => {
                broker.shuffle_leaders(12);
            }
            5 => broker.remove_node(3).unwrap(),
            _ => {}
        }
        if step <= 5 {
            produce(&broker, "c", 8).await;
            produced += 8;
        }
        step += 1;
        let (a, b) = tokio::join!(
            members[0].poll(Duration::from_millis(100)),
            members[1].poll(Duration::from_millis(100)),
        );
        for record in a.unwrap().into_iter().chain(b.unwrap()) {
            seen.insert((record.partition, record.offset));
        }
        let (a, b) = tokio::join!(members[0].assignment(), members[1].assignment());
        let a = a.get("c").cloned().unwrap_or_default();
        let b = b.get("c").cloned().unwrap_or_default();
        assert!(
            a.iter().all(|p| !b.contains(p)),
            "partition owned by both members: {a:?} / {b:?}"
        );
    }
    assert!(step > 5, "every churn step ran");
    assert_eq!(seen.len(), produced, "every record is consumed");
}

// ── GroupProtocol::Auto ─────────────────────────────────────────────────

/// What the coordinator (node 1) advertises for `ConsumerGroupHeartbeat`;
/// the other node advertises the opposite, so a choice made from the wrong
/// broker shows.
#[derive(Debug, Clone, Copy)]
enum Heartbeat {
    Absent,
    V0Only,
    V1,
}

async fn auto_member(broker: &FakeBroker, group: &str) -> Consumer {
    krafka::Kafka::builder(broker.bootstrap_servers())
        .request_timeout(T)
        .connect_timeout(T)
        .connect()
        .await
        .unwrap()
        .consumer(group)
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .build()
        .await
        .unwrap()
}

/// Resolve `GroupProtocol::Auto` against a two-node cluster whose
/// coordinator advertises `heartbeat` and whose cluster finalized
/// `group_version`, and return the choice once the member owns the topic.
async fn auto_resolves(heartbeat: Heartbeat, group_version: Option<i16>) -> GroupProtocol {
    let broker = FakeBroker::start_cluster(2).await.unwrap();
    let group = format!("auto-{heartbeat:?}-{group_version:?}");
    broker.create_topic("auto", 2);
    broker.set_group_coordinator(&group, 1);
    if let Some(level) = group_version {
        broker.set_finalized_feature("group.version", level);
    }
    match heartbeat {
        Heartbeat::Absent => {
            broker.set_node_api_versions(1, ApiKey::ConsumerGroupHeartbeat, None);
        }
        Heartbeat::V0Only => {
            broker.set_node_api_versions(1, ApiKey::ConsumerGroupHeartbeat, Some((0, 0)));
            broker.set_node_api_versions(0, ApiKey::ConsumerGroupHeartbeat, Some((0, 1)));
        }
        Heartbeat::V1 => broker.set_node_api_versions(0, ApiKey::ConsumerGroupHeartbeat, None),
    }

    let consumer = auto_member(&broker, &group).await;
    assert_eq!(
        consumer.group_protocol(),
        None,
        "Auto has not chosen before the first join"
    );
    consumer.subscribe(["auto"]).await.unwrap();
    wait_assigned(&consumer).await;
    let chosen = consumer
        .group_protocol()
        .expect("Auto chose at the first join");

    // The choice ran its protocol, on the coordinator, and only its protocol.
    let (ran, other) = match chosen {
        GroupProtocol::Consumer => (ApiKey::ConsumerGroupHeartbeat, ApiKey::JoinGroup),
        _ => (ApiKey::JoinGroup, ApiKey::ConsumerGroupHeartbeat),
    };
    assert_eq!(
        broker.request_nodes(ran).first(),
        Some(&1),
        "{ran:?} goes to the coordinator"
    );
    assert_eq!(
        broker.request_count(other),
        0,
        "no {other:?} under {chosen:?}"
    );

    // Resolution reads the coordinator connection's handshake: on the
    // connection that carried the first group request, only the
    // ApiVersions handshake (a ceiling probe and its retry) came before it.
    let requests = broker.requests();
    let first = requests.iter().find(|r| r.api_key == ran).unwrap();
    let before: Vec<ApiKey> = requests
        .iter()
        .filter(|r| r.connection == first.connection && r.sequence < first.sequence)
        .map(|r| r.api_key)
        .collect();
    assert!(
        !before.is_empty() && before.iter().all(|k| *k == ApiKey::ApiVersions),
        "Auto sends no request of its own: {before:?}"
    );
    consumer.close().await.unwrap();
    chosen
}

#[tokio::test]
async fn auto_chooses_the_consumer_protocol_where_the_coordinator_serves_it() {
    assert_eq!(
        auto_resolves(Heartbeat::V1, Some(1)).await,
        GroupProtocol::Consumer
    );
}

#[tokio::test]
async fn auto_chooses_classic_where_the_coordinator_lacks_consumer_group_heartbeat() {
    assert_eq!(
        auto_resolves(Heartbeat::Absent, Some(1)).await,
        GroupProtocol::Classic
    );
}

#[tokio::test]
async fn auto_chooses_classic_on_the_pre_4_0_preview() {
    assert_eq!(
        auto_resolves(Heartbeat::V0Only, Some(1)).await,
        GroupProtocol::Classic
    );
}

#[tokio::test]
async fn auto_chooses_classic_without_a_finalized_group_version() {
    assert_eq!(
        auto_resolves(Heartbeat::V1, None).await,
        GroupProtocol::Classic
    );
}

/// Explicit protocols report themselves before any join and keep today's
/// behaviour.
#[tokio::test]
async fn an_explicit_protocol_is_reported_before_the_first_join() {
    let broker = FakeBroker::start().await.unwrap();
    for protocol in [GroupProtocol::Classic, GroupProtocol::Consumer] {
        let consumer = krafka::Kafka::builder(broker.bootstrap_servers())
            .connect()
            .await
            .unwrap()
            .consumer("explicit")
            .group_protocol(protocol)
            .build()
            .await
            .unwrap();
        assert_eq!(consumer.group_protocol(), Some(protocol));
    }
    let groupless = krafka::Kafka::builder(broker.bootstrap_servers())
        .connect()
        .await
        .unwrap()
        .consumer_without_group()
        .build()
        .await
        .unwrap();
    assert_eq!(groupless.group_protocol(), None);
}

/// A broker-side pattern needs the consumer protocol: under Auto it is
/// accepted at subscribe and fails the join when the coordinator serves only
/// classic, naming the client-side alternative.
#[tokio::test]
async fn a_broker_pattern_fails_the_join_when_auto_chooses_classic() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("pat", 1);
    let consumer = auto_member(&broker, "auto-pattern").await;
    consumer
        .subscribe_broker_pattern(krafka::consumer::SubscriptionPattern::new("pa.*").unwrap())
        .await
        .unwrap();
    let error = consumer.poll(Duration::from_millis(200)).await.unwrap_err();
    assert!(error.to_string().contains("subscribe_pattern"), "{error}");
    assert_eq!(consumer.group_protocol(), Some(GroupProtocol::Classic));
    assert_eq!(
        broker.request_count(ApiKey::JoinGroup),
        0,
        "no classic join with a broker pattern"
    );
}

/// Two Auto members on a cluster that serves the consumer protocol never
/// deliver the same partition at once while the second one joins. (The fake
/// broker's classic coordinator holds one member at a time; classic
/// ownership is covered by the stall tests above and the simulation.)
#[tokio::test]
async fn auto_members_on_the_consumer_protocol_never_share_a_partition() {
    let broker = FakeBroker::start().await.unwrap();
    broker.set_finalized_feature("group.version", 1);
    broker.create_topic("share", 4);
    produce(&broker, "share", 40).await;
    let a = auto_member(&broker, "auto-share").await;
    a.subscribe(["share"]).await.unwrap();
    wait_assigned(&a).await;
    let b = auto_member(&broker, "auto-share").await;
    b.subscribe(["share"]).await.unwrap();

    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let (ra, rb) = tokio::join!(
            a.poll(Duration::from_millis(100)),
            b.poll(Duration::from_millis(100))
        );
        let (ra, rb) = (ra.unwrap(), rb.unwrap());
        let owned_a = a
            .assignment()
            .await
            .get("share")
            .cloned()
            .unwrap_or_default();
        let owned_b = b
            .assignment()
            .await
            .get("share")
            .cloned()
            .unwrap_or_default();
        for record in &ra {
            assert!(
                owned_a.contains(&record.partition),
                "a delivered an unowned partition"
            );
        }
        for record in &rb {
            assert!(
                owned_b.contains(&record.partition),
                "b delivered an unowned partition"
            );
        }
        assert!(
            owned_a.iter().all(|p| !owned_b.contains(p)),
            "partition owned by both members: {owned_a:?} / {owned_b:?}"
        );
        if !owned_a.is_empty() && !owned_b.is_empty() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the second member never got a partition"
        );
    }
    assert_eq!(a.group_protocol(), Some(GroupProtocol::Consumer));
    assert_eq!(b.group_protocol(), Some(GroupProtocol::Consumer));
    a.close().await.unwrap();
    b.close().await.unwrap();
}

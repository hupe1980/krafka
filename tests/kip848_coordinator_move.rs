//! A KIP-848 member survives its group coordinator moving to another broker,
//! as on a rolling restart (#90): the group's members and epochs move with
//! the group, so the member keeps its id and epoch and goes on heartbeating
//! to the new coordinator.
//!
//! Run: `cargo test --features test-broker --test kip848_coordinator_move`
#![cfg(feature = "test-broker")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::Duration;

use krafka::consumer::{AutoOffsetReset, Consumer, GroupProtocol};
use krafka::testing::{ApiKey, FakeBroker};

const TOPIC: &str = "moving";
const PARTITIONS: usize = 6;
const T: Duration = Duration::from_secs(10);

/// A member of `group`, whose coordinator is node 1, owning all partitions.
async fn assigned_member(broker: &FakeBroker, group: &str) -> Consumer {
    broker.create_topic(TOPIC, PARTITIONS as i32);
    broker.set_group_coordinator(group, 1);
    let consumer = krafka::Kafka::builder(broker.bootstrap_servers())
        .request_timeout(T)
        .connect_timeout(T)
        .connect()
        .await
        .unwrap()
        .consumer(group)
        .group_protocol(GroupProtocol::Consumer)
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .build()
        .await
        .unwrap();
    consumer.subscribe([TOPIC]).await.unwrap();
    for _ in 0..50 {
        consumer.poll(Duration::from_millis(200)).await.unwrap();
        if consumer.assignment().await.get(TOPIC).map(Vec::len) == Some(PARTITIONS) {
            return consumer;
        }
    }
    panic!("setup: the member never owned all {PARTITIONS} partitions");
}

/// Poll for a few heartbeat intervals after the move, then check the member
/// stayed in the group as itself.
async fn assert_member_rides_out_the_move(broker: &FakeBroker, consumer: &Consumer) {
    let before = broker.consumer_group_heartbeats();
    let member_id = before.last().unwrap().member_id.clone();
    assert!(
        broker
            .wait_for_request_on_node(ApiKey::ConsumerGroupHeartbeat, 2, T)
            .await,
        "heartbeats follow the coordinator to node 2"
    );

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if let Err(error) = consumer.poll(Duration::from_millis(200)).await {
            panic!(
                "poll() failed after the coordinator moved: {error}\n\
                 heartbeats seen: {:#?}",
                broker.consumer_group_heartbeats()
            );
        }
    }

    let after = &broker.consumer_group_heartbeats()[before.len()..];
    assert!(!after.is_empty(), "the member heartbeats after the move");
    for heartbeat in after {
        assert_eq!(heartbeat.member_id, member_id, "the member keeps its id");
        assert!(
            heartbeat.member_epoch > 0,
            "the member keeps its epoch, not rejoin at 0: {heartbeat:?}"
        );
    }
    assert_eq!(
        consumer.assignment().await.get(TOPIC).map(Vec::len),
        Some(PARTITIONS),
        "the member keeps its partitions"
    );
    let health = consumer.health();
    assert_eq!(
        health.group,
        Some(krafka::metrics::GroupHealth::Stable),
        "the member reads stable after the move"
    );
    assert!(health.is_ready(), "{health:?}");
}

/// The heartbeat task is the first to notice the move.
#[tokio::test]
async fn kip848_member_survives_a_coordinator_move() {
    let broker = FakeBroker::start_cluster(3).await.unwrap();
    let consumer = assigned_member(&broker, "move-on-heartbeat").await;

    broker.set_group_coordinator("move-on-heartbeat", 2);
    assert_member_rides_out_the_move(&broker, &consumer).await;

    consumer.close().await.unwrap();
}

/// A commit notices the move and re-discovers the coordinator while the
/// heartbeat task sends incremental heartbeats.
#[tokio::test]
async fn kip848_member_survives_a_coordinator_move_found_by_a_commit() {
    let broker = FakeBroker::start_cluster(3).await.unwrap();
    let consumer = assigned_member(&broker, "move-on-commit").await;

    broker.set_group_coordinator("move-on-commit", 2);
    // The first commit is answered NOT_COORDINATOR by node 1, the second
    // re-discovers node 2.
    for _ in 0..2 {
        let _ = consumer.commit().await;
    }
    assert_member_rides_out_the_move(&broker, &consumer).await;

    consumer.close().await.unwrap();
}

/// A member that `GroupProtocol::Auto` put on the consumer protocol keeps it
/// for life. When the coordinator moves to a broker without
/// `ConsumerGroupHeartbeat`, the member gives its partitions up and fails
/// with an error naming `Auto`, instead of switching to classic underneath
/// its offsets.
#[tokio::test]
async fn an_auto_member_fails_rather_than_switch_protocol_when_its_coordinator_loses_kip848() {
    let broker = FakeBroker::start_cluster(3).await.unwrap();
    broker.set_finalized_feature("group.version", 1);
    broker.create_topic(TOPIC, PARTITIONS as i32);
    broker.set_group_coordinator("auto-move", 1);
    broker.set_node_api_versions(2, ApiKey::ConsumerGroupHeartbeat, None);
    let lost = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let consumer = krafka::Kafka::builder(broker.bootstrap_servers())
        .request_timeout(T)
        .connect_timeout(T)
        .connect()
        .await
        .unwrap()
        .consumer("auto-move")
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .rebalance_listener(LostCounter(lost.clone()))
        .build()
        .await
        .unwrap();
    consumer.subscribe([TOPIC]).await.unwrap();
    for _ in 0..50 {
        consumer.poll(Duration::from_millis(200)).await.unwrap();
        if consumer.assignment().await.get(TOPIC).map(Vec::len) == Some(PARTITIONS) {
            break;
        }
    }
    assert_eq!(consumer.group_protocol(), Some(GroupProtocol::Consumer));

    broker.set_group_coordinator("auto-move", 2);
    let moved = tokio::time::Instant::now();
    let error = loop {
        match consumer.poll(Duration::from_millis(200)).await {
            Ok(_) => assert!(
                moved.elapsed() < Duration::from_secs(10),
                "the member never failed after its coordinator lost KIP-848"
            ),
            Err(error) => break error,
        }
    };
    let message = error.to_string();
    assert!(message.contains("GroupProtocol::Auto"), "{message}");
    assert!(message.contains("GroupProtocol::Classic"), "{message}");
    assert_eq!(
        lost.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "partitions reported lost once"
    );
    assert!(
        consumer.assignment().await.is_empty(),
        "partitions released"
    );

    // Later polls keep failing the same way; the member never switches.
    let again = consumer.poll(Duration::from_millis(200)).await.unwrap_err();
    assert!(again.to_string().contains("GroupProtocol::Auto"), "{again}");
    assert_eq!(consumer.group_protocol(), Some(GroupProtocol::Consumer));
    assert_eq!(
        broker.request_count(ApiKey::JoinGroup),
        0,
        "no classic JoinGroup"
    );
    let _ = consumer.close().await;
}

/// Counts `on_partitions_lost`.
struct LostCounter(std::sync::Arc<std::sync::atomic::AtomicUsize>);

impl krafka::consumer::ConsumerRebalanceListener for LostCounter {
    async fn on_partitions_assigned(&self, _partitions: &[krafka::consumer::TopicPartition]) {}
    async fn on_partitions_revoked(&self, _partitions: &[krafka::consumer::TopicPartition]) {}
    async fn on_partitions_lost(&self, _partitions: &[krafka::consumer::TopicPartition]) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

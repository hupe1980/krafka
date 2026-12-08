//! A KIP-848 member survives its group coordinator moving to another broker,
//! as happens on every rolling restart of a managed cluster (#90).
//!
//! The group's members and epochs move with the group, so the member keeps
//! its id and epoch and goes on heartbeating to the new coordinator. It used
//! to reset its identity under a running heartbeat task, whose next heartbeat
//! carried `MemberEpoch = 0` with the partitions it still owned; Kafka
//! rejects that as `INVALID_REQUEST` ("TopicPartitions must be empty when
//! (re-)joining.") and `poll()` failed.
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

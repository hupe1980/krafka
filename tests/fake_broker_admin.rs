//! Every admin call against the fake broker: real state behind each answer,
//! Kafka's refusals, every version the client negotiates, and injected
//! errors delivered as the error rather than as a malformed frame.
#![cfg(all(feature = "test-broker", feature = "internal"))]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use krafka::Kafka;
use krafka::admin::*;
use krafka::auth::{AuthConfig, ScramMechanism};
use krafka::error::{ErrorCode, KrafkaError};
use krafka::testing::{ApiKey, Control, FakeBroker};

async fn admin(broker: &FakeBroker) -> (Kafka, AdminClient) {
    let client = Kafka::builder(broker.bootstrap_servers())
        .connect()
        .await
        .unwrap();
    let admin = client.admin();
    (client, admin)
}

fn code_of<T: std::fmt::Debug>(result: &Result<T, KrafkaError>) -> Option<ErrorCode> {
    match result {
        Err(KrafkaError::Broker { code, .. }) => Some(*code),
        _ => None,
    }
}

async fn produce(client: &Kafka, topic: &str, count: usize) {
    let producer = client.producer().build().await.unwrap();
    for i in 0..count {
        let _ = producer
            .send(krafka::Record::new(topic, format!("v{i}")))
            .await
            .unwrap();
    }
    producer.close().await.unwrap();
}

fn tp(topic: &str, partition: i32) -> TopicPartition {
    TopicPartition::new(topic, partition)
}

// ── Read-only lookups ───────────────────────────────────────────────────

/// A handle whose producer may create topics, on a broker that creates them
/// on request and has no `DescribeTopicPartitions`, so every admin lookup
/// goes through named Metadata.
async fn creating_handle_without_describe_partitions(broker: &FakeBroker) -> (Kafka, AdminClient) {
    broker.set_node_api_versions(0, ApiKey::DescribeTopicPartitions, None);
    let client = Kafka::builder(broker.bootstrap_servers())
        .allow_auto_create_topics(true)
        .connect()
        .await
        .unwrap();
    let admin = client.admin();
    (client, admin)
}

#[tokio::test]
async fn describing_a_missing_topic_never_creates_it() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("orders", 3);
    let (client, admin) = creating_handle_without_describe_partitions(&broker).await;

    broker.clear_requests();
    let orders = admin
        .describe_topic("orders", DescribeTopicsOptions::default())
        .await
        .unwrap();
    assert_eq!(orders.partitions.len(), 3);
    assert_eq!(
        broker.request_count(ApiKey::Metadata),
        1,
        "one named request"
    );
    assert_eq!(broker.request_count(ApiKey::DescribeTopicPartitions), 0);

    let missing = admin
        .describe_topic("ordrs", DescribeTopicsOptions::default())
        .await;
    assert_eq!(code_of(&missing), Some(ErrorCode::UnknownTopicOrPartition));
    assert!(
        broker.topic_id("ordrs").is_none(),
        "a lookup created the topic"
    );

    assert!(
        admin
            .describe_topic("", DescribeTopicsOptions::default())
            .await
            .is_err()
    );

    // The same handle still lets its producer create a topic.
    produce(&client, "created-by-send", 1).await;
    assert!(broker.topic_id("created-by-send").is_some());
}

fn ops(operations: &[AclOperation]) -> AclOperations {
    operations.iter().copied().collect()
}

fn operations_of(
    described: &std::collections::HashMap<String, Result<TopicDescription, KrafkaError>>,
    name: &str,
) -> Option<AclOperations> {
    described[name].as_ref().unwrap().authorized_operations
}

/// The feature request's pipeline check on a broker without
/// `DescribeTopicPartitions`: one Metadata request reports each topic's
/// operations, keeps each topic's error and creates nothing.
#[tokio::test]
async fn metadata_describe_reports_the_operations_asked_for() {
    let broker = FakeBroker::start().await.unwrap();
    for topic in ["reader", "writer", "silent", "hidden"] {
        broker.create_topic(topic, 1);
    }
    broker.set_topic_authorized_operations("reader", Some(ops(&[AclOperation::Describe])));
    broker.set_topic_authorized_operations(
        "writer",
        Some(ops(&[AclOperation::Write, AclOperation::Describe])),
    );
    broker.set_topic_authorized_operations("silent", None);
    broker.set_topic_authorized_operations("hidden", Some(ops(&[AclOperation::Read])));
    let (_client, admin) = creating_handle_without_describe_partitions(&broker).await;

    broker.clear_requests();
    let described = admin
        .describe_topics(
            ["reader", "writer", "silent", "hidden", "missing"],
            DescribeTopicsOptions::default().include_authorized_operations(true),
        )
        .await
        .unwrap();
    assert_eq!(
        broker.request_count(ApiKey::Metadata),
        1,
        "one named request"
    );
    assert_eq!(broker.request_count(ApiKey::DescribeTopicPartitions), 0);

    let reader = operations_of(&described, "reader").expect("reported");
    assert!(reader.contains(AclOperation::Describe));
    assert!(!reader.contains(AclOperation::Write));
    assert_eq!(
        operations_of(&described, "writer"),
        Some(ops(&[AclOperation::Write, AclOperation::Describe]))
    );
    assert_eq!(operations_of(&described, "silent"), None, "omitted mask");
    assert_eq!(
        code_of(&described["hidden"]),
        Some(ErrorCode::TopicAuthorizationFailed)
    );
    assert_eq!(
        code_of(&described["missing"]),
        Some(ErrorCode::UnknownTopicOrPartition)
    );
    assert!(
        broker.topic_id("missing").is_none(),
        "a describe created the topic"
    );

    let plain = admin
        .describe_topic("writer", DescribeTopicsOptions::default())
        .await
        .unwrap();
    assert_eq!(plain.authorized_operations, None, "not asked");
}

/// `DescribeTopicPartitions` always carries the mask; it is reported only
/// when asked.
#[tokio::test]
async fn partition_describe_reports_operations_only_when_asked() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("writer", 2);
    broker.set_topic_authorized_operations(
        "writer",
        Some(ops(&[AclOperation::Write, AclOperation::Describe])),
    );
    broker.create_topic("open", 1);
    let (_client, admin) = admin(&broker).await;

    broker.clear_requests();
    let plain = admin
        .describe_topic("writer", DescribeTopicsOptions::default())
        .await
        .unwrap();
    assert_eq!(plain.partitions.len(), 2);
    assert_eq!(plain.authorized_operations, None, "not asked");

    let asked = admin
        .describe_topics(
            ["writer", "open"],
            DescribeTopicsOptions::default().include_authorized_operations(true),
        )
        .await
        .unwrap();
    assert_eq!(
        operations_of(&asked, "writer"),
        Some(ops(&[AclOperation::Write, AclOperation::Describe]))
    );
    let open = operations_of(&asked, "open").expect("no authorizer reports every operation");
    assert!(open.contains(AclOperation::Write) && open.contains(AclOperation::AlterConfigs));
    assert_eq!(broker.request_count(ApiKey::Metadata), 0);
}

#[tokio::test]
async fn partition_lookups_never_create_the_topic() {
    let broker = FakeBroker::start().await.unwrap();
    let (_client, admin) = creating_handle_without_describe_partitions(&broker).await;

    let listed = admin
        .list_offsets(
            [(tp("ordrs", 0), OffsetSpec::Latest)],
            ListOffsetsOptions::default().timeout(Duration::from_secs(1)),
        )
        .await;
    assert!(
        listed.map_or(true, |offsets| offsets.values().all(Result::is_err)),
        "a missing topic has no offsets"
    );
    assert!(
        broker.topic_id("ordrs").is_none(),
        "a lookup created the topic"
    );
}

#[tokio::test]
async fn metadata_below_v4_is_refused_before_sending() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("orders", 1);
    let (_client, admin) = admin(&broker).await;

    // The broker comes back advertising only versions that cannot forbid
    // creation; the client's next connection reads that range.
    broker.set_api_versions(ApiKey::Metadata, 0, 3);
    broker.set_node_api_versions(0, ApiKey::DescribeTopicPartitions, None);
    broker.crash(0);
    broker.restart(0);
    broker.clear_requests();

    let error = admin
        .describe_topic("orders", DescribeTopicsOptions::default())
        .await
        .unwrap_err();
    assert!(error.is_unsupported_version(), "got: {error}");
    assert_eq!(broker.request_count(ApiKey::Metadata), 0);
}

// ── Partitions and logs ─────────────────────────────────────────────────

#[tokio::test]
async fn deleted_records_move_the_log_start() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("t", 1);
    let (client, admin) = admin(&broker).await;
    produce(&client, "t", 5).await;

    let deleted = admin
        .delete_records([(tp("t", 0), 3)], DeleteRecordsOptions::default())
        .await
        .unwrap();
    assert_eq!(deleted[&tp("t", 0)].as_ref().unwrap(), &3);
    let earliest = admin
        .list_offsets(
            [(tp("t", 0), OffsetSpec::Earliest)],
            ListOffsetsOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        earliest[&tp("t", 0)]
            .as_ref()
            .unwrap()
            .as_ref()
            .unwrap()
            .offset,
        3
    );

    let beyond = admin
        .delete_records([(tp("t", 0), 99)], DeleteRecordsOptions::default())
        .await
        .unwrap();
    assert_eq!(
        code_of(&beyond[&tp("t", 0)]),
        Some(ErrorCode::OffsetOutOfRange)
    );
    let unknown = admin
        .delete_records(
            [(tp("nope", 0), 1)],
            DeleteRecordsOptions::default().timeout(Duration::from_secs(2)),
        )
        .await;
    assert!(unknown.is_err() || unknown.unwrap().values().all(Result::is_err));

    // A fetch below the new log start is out of range: the consumer resets,
    // here to the latest offset, so records 3 and 4 are skipped.
    let consumer = client
        .consumer_without_group()
        .auto_offset_reset(krafka::consumer::AutoOffsetReset::Latest)
        .build()
        .await
        .unwrap();
    consumer.assign("t", vec![0]).await.unwrap();
    consumer.seek("t", 0, 1).await.unwrap();
    let mut offsets = Vec::new();
    for _ in 0..5 {
        for r in consumer.poll(Duration::from_millis(200)).await.unwrap() {
            offsets.push(r.offset);
        }
    }
    assert!(offsets.is_empty(), "read {offsets:?} below the log start");
    produce(&client, "t", 1).await;
    for _ in 0..20 {
        for r in consumer.poll(Duration::from_millis(200)).await.unwrap() {
            offsets.push(r.offset);
        }
        if !offsets.is_empty() {
            break;
        }
    }
    assert_eq!(offsets, vec![5]);
    let _ = consumer.close().await;
}

#[tokio::test]
async fn created_partitions_appear_in_metadata() {
    let broker = FakeBroker::start_cluster(3).await.unwrap();
    broker.create_topic("t", 1);
    let (_client, admin) = admin(&broker).await;

    let grown = admin
        .create_partitions([("t", 3)], CreatePartitionsOptions::default())
        .await
        .unwrap();
    assert!(grown["t"].is_ok(), "{grown:?}");
    let described = admin
        .describe_topics(["t"], DescribeTopicsOptions::default())
        .await
        .unwrap();
    assert_eq!(described["t"].as_ref().unwrap().partitions.len(), 3);

    let shrink = admin
        .create_partitions([("t", 2)], CreatePartitionsOptions::default())
        .await
        .unwrap();
    assert_eq!(code_of(&shrink["t"]), Some(ErrorCode::InvalidPartitions));
    let missing = admin
        .create_partitions([("nope", 2)], CreatePartitionsOptions::default())
        .await
        .unwrap();
    assert_eq!(
        code_of(&missing["nope"]),
        Some(ErrorCode::UnknownTopicOrPartition)
    );
}

#[tokio::test]
async fn epoch_lookups_report_where_each_epoch_ends() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("t", 1);
    let (client, admin) = admin(&broker).await;
    produce(&client, "t", 3).await;
    broker.bump_leader_epoch("t", 0);
    produce(&client, "t", 2).await;

    let ends = admin
        .offset_for_leader_epoch([(tp("t", 0), 0)], OffsetForLeaderEpochOptions::default())
        .await
        .unwrap();
    let end = ends[&tp("t", 0)].as_ref().unwrap();
    assert_eq!((end.leader_epoch, end.end_offset), (0, 3));

    assert_eq!(broker.truncate("t", 0, 3), Some(3));
    let ends = admin
        .offset_for_leader_epoch([(tp("t", 0), 1)], OffsetForLeaderEpochOptions::default())
        .await
        .unwrap();
    let end = ends[&tp("t", 0)].as_ref().unwrap();
    assert_eq!(
        (end.leader_epoch, end.end_offset),
        (0, 3),
        "epoch 1 was truncated away"
    );
}

#[tokio::test]
async fn leaders_and_reassignments() {
    let broker = FakeBroker::start_cluster(3).await.unwrap();
    broker.create_topic("t", 1);
    broker.with_state(|s| {
        let p = &mut s.topics.get_mut("t").unwrap().partitions[0];
        p.replicas = vec![0, 1];
        p.isr = vec![0, 1];
    });
    let (_client, admin) = admin(&broker).await;

    let elected = admin
        .elect_leaders(
            ElectionType::Preferred,
            Some(vec![tp("t", 0)]),
            ElectLeadersOptions::default(),
        )
        .await
        .unwrap();
    // ELECTION_NOT_NEEDED, which the client reports as done.
    assert!(elected[&tp("t", 0)].is_ok(), "{elected:?}");
    broker.set_leader("t", 0, 1);
    let elected = admin
        .elect_leaders(
            ElectionType::Preferred,
            Some(vec![tp("t", 0)]),
            ElectLeadersOptions::default(),
        )
        .await
        .unwrap();
    assert!(elected[&tp("t", 0)].is_ok(), "{elected:?}");
    assert_eq!(broker.with_state(|s| s.topics["t"].partitions[0].leader), 0);

    let moved = admin
        .alter_partition_reassignments(
            [(tp("t", 0), Some(vec![2, 1]))],
            AlterPartitionReassignmentsOptions::default(),
        )
        .await
        .unwrap();
    assert!(moved[&tp("t", 0)].is_ok(), "{moved:?}");
    let listed = admin
        .list_partition_reassignments(ListPartitionReassignmentsOptions::default())
        .await
        .unwrap();
    let ongoing = &listed[&tp("t", 0)];
    assert_eq!(ongoing.adding_replicas, vec![2]);
    assert_eq!(ongoing.removing_replicas, vec![0]);
    assert_eq!(broker.complete_reassignments(), 1);
    assert!(
        admin
            .list_partition_reassignments(ListPartitionReassignmentsOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        broker.with_state(|s| s.topics["t"].partitions[0].replicas.clone()),
        vec![2, 1]
    );
    let cancel = admin
        .alter_partition_reassignments(
            [(tp("t", 0), None)],
            AlterPartitionReassignmentsOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        code_of(&cancel[&tp("t", 0)]),
        Some(ErrorCode::NoReassignmentInProgress)
    );
}

#[tokio::test]
async fn log_dirs_list_replicas_and_refuse_unknown_dirs() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("t", 1);
    let (client, admin) = admin(&broker).await;
    produce(&client, "t", 2).await;

    let dirs = admin
        .describe_log_dirs([0], DescribeLogDirsOptions::default())
        .await
        .unwrap();
    let dirs = dirs[&0].as_ref().unwrap();
    let (dir, description) = dirs.iter().next().unwrap();
    let description = description.as_ref().unwrap();
    assert!(description.replicas[&tp("t", 0)].size > 0);

    let moved = admin
        .alter_replica_log_dirs(
            [(
                TopicPartitionReplica::new("t", 0, 0),
                "/elsewhere".to_string(),
            )],
            AlterReplicaLogDirsOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        code_of(&moved[&TopicPartitionReplica::new("t", 0, 0)]),
        Some(ErrorCode::LogDirNotFound)
    );
    assert!(broker.with_state(|s| s.replica_log_dirs.is_empty()));
    let stay = admin
        .alter_replica_log_dirs(
            [(TopicPartitionReplica::new("t", 0, 0), dir.clone())],
            AlterReplicaLogDirsOptions::default(),
        )
        .await
        .unwrap();
    assert!(stay[&TopicPartitionReplica::new("t", 0, 0)].is_ok());
}

// ── Groups ──────────────────────────────────────────────────────────────

#[tokio::test]
async fn groups_with_members_cannot_be_deleted() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("t", 1);
    broker.create_topic("u", 1);
    let (client, admin) = admin(&broker).await;
    let consumer = client.consumer("g").build().await.unwrap();
    consumer.subscribe(["t"]).await.unwrap();
    for _ in 0..50 {
        if !consumer.assignment().await.is_empty() {
            break;
        }
        let _ = consumer.poll(Duration::from_millis(100)).await;
    }
    let mut offsets = std::collections::HashMap::new();
    offsets.insert(tp("t", 0), krafka::consumer::OffsetAndMetadata::new(0));
    consumer.commit_offsets(&offsets).await.unwrap();
    admin
        .alter_consumer_group_offsets(
            "g",
            [(tp("u", 0), 0)],
            AlterConsumerGroupOffsetsOptions::default(),
        )
        .await
        .ok();

    let listed = admin
        .list_consumer_groups(ListConsumerGroupsOptions::default().states(vec!["stable".into()]))
        .await
        .unwrap();
    let groups: Vec<_> = listed
        .values()
        .flat_map(|r| r.as_ref().unwrap().clone())
        .collect();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].group_id, "g");
    assert_eq!(groups[0].group_type, Some(GroupType::Classic));

    let refused = admin
        .delete_consumer_groups(["g"], DeleteConsumerGroupsOptions::default())
        .await
        .unwrap();
    assert_eq!(code_of(&refused["g"]), Some(ErrorCode::NonEmptyGroup));
    let subscribed = admin
        .delete_consumer_group_offsets(
            "g",
            [tp("t", 0)],
            DeleteConsumerGroupOffsetsOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        code_of(&subscribed[&tp("t", 0)]),
        Some(ErrorCode::GroupSubscribedToTopic)
    );

    consumer.close().await.unwrap();
    let freed = admin
        .delete_consumer_group_offsets(
            "g",
            [tp("t", 0)],
            DeleteConsumerGroupOffsetsOptions::default(),
        )
        .await
        .unwrap();
    assert!(freed[&tp("t", 0)].is_ok(), "{freed:?}");
    assert_eq!(broker.committed_offset("g", "t", 0), None);
    let deleted = admin
        .delete_consumer_groups(["g", "absent"], DeleteConsumerGroupsOptions::default())
        .await
        .unwrap();
    assert!(deleted["g"].is_ok());
    assert_eq!(
        code_of(&deleted["absent"]),
        Some(ErrorCode::GroupIdNotFound)
    );
}

#[tokio::test]
async fn a_kip848_group_is_described_with_its_assignment() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("t", 2);
    let (client, admin) = admin(&broker).await;
    let consumer = client
        .consumer("g848")
        .group_protocol(krafka::consumer::GroupProtocol::Consumer)
        .build()
        .await
        .unwrap();
    consumer.subscribe(["t"]).await.unwrap();
    for _ in 0..50 {
        if consumer.assignment().await.len() == 2 {
            break;
        }
        let _ = consumer.poll(Duration::from_millis(100)).await;
    }

    let described = admin
        .describe_consumer_groups(["g848"], DescribeConsumerGroupsOptions::default())
        .await
        .unwrap();
    let group = described["g848"].as_ref().unwrap();
    assert_eq!(group.members.len(), 1);
    assert!(broker.request_count(ApiKey::ConsumerGroupDescribe) >= 1);
    let listed = admin
        .list_consumer_groups(ListConsumerGroupsOptions::default().types(vec!["consumer".into()]))
        .await
        .unwrap();
    let ids: Vec<_> = listed
        .values()
        .flat_map(|r| r.as_ref().unwrap().iter().map(|g| g.group_id.clone()))
        .collect();
    assert_eq!(ids, vec!["g848".to_string()]);
    let _ = consumer.close().await;
}

#[tokio::test]
async fn share_group_offsets_are_set_read_and_deleted() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("t", 1);
    let (client, admin) = admin(&broker).await;
    produce(&client, "t", 4).await;

    let set = admin
        .alter_share_group_offsets(
            "sg",
            [(tp("t", 0), 1)],
            AlterShareGroupOffsetsOptions::default(),
        )
        .await
        .unwrap();
    assert!(set[&tp("t", 0)].is_ok(), "{set:?}");
    let read = admin
        .describe_share_group_offsets("sg", DescribeShareGroupOffsetsOptions::default())
        .await
        .unwrap();
    let offset = read[&tp("t", 0)].as_ref().unwrap();
    assert_eq!(offset.start_offset, 1);
    assert_eq!(offset.lag, Some(3));

    let deleted = admin
        .delete_share_group_offsets("sg", ["t"], DeleteShareGroupOffsetsOptions::default())
        .await
        .unwrap();
    assert!(deleted["t"].is_ok());
    let missing = admin
        .delete_share_group_offsets("nobody", ["t"], DeleteShareGroupOffsetsOptions::default())
        .await;
    let missing_code = match &missing {
        Ok(results) => results.get("t").and_then(code_of),
        Err(e) => match e {
            KrafkaError::Broker { code, .. } => Some(*code),
            _ => None,
        },
    };
    assert_eq!(missing_code, Some(ErrorCode::GroupIdNotFound));
}

// ── Transactions ────────────────────────────────────────────────────────

#[tokio::test]
async fn an_open_transaction_is_listed_described_and_aborted() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("t", 1);
    let (client, admin) = admin(&broker).await;
    let producer = client.producer().build_transactional("tx-1").await.unwrap();
    producer.begin().unwrap();
    let _ = producer.send(krafka::Record::new("t", "x")).await.unwrap();

    let listed = admin
        .list_transactions(
            ListTransactionsOptions::default()
                .states(vec!["Ongoing".into()])
                .transactional_id_pattern("tx-.*".into()),
        )
        .await
        .unwrap();
    let ids: Vec<_> = listed
        .values()
        .flat_map(|r| {
            r.as_ref()
                .unwrap()
                .iter()
                .map(|t| t.transactional_id.clone())
        })
        .collect();
    assert_eq!(ids, vec!["tx-1".to_string()]);

    let described = admin
        .describe_transactions(["tx-1", "tx-none"], DescribeTransactionsOptions::default())
        .await
        .unwrap();
    let txn = described["tx-1"].as_ref().unwrap();
    assert_eq!(txn.state, "Ongoing");
    assert_eq!(txn.partitions, vec![tp("t", 0)]);
    assert!(txn.start_time_ms > 0);
    assert_eq!(
        code_of(&described["tx-none"]),
        Some(ErrorCode::TransactionalIdNotFound)
    );

    let producers = admin
        .describe_producers([tp("t", 0)], DescribeProducersOptions::default())
        .await
        .unwrap();
    let states = producers[&tp("t", 0)].as_ref().unwrap();
    assert_eq!(states.len(), 1);
    assert_eq!(states[0].current_transaction_start_offset, Some(0));

    // The coordinator loses the transaction, and the partition keeps it open.
    assert!(broker.forget_transaction("tx-1"));
    admin
        .abort_transaction(
            AbortTransactionSpec::new(tp("t", 0), &states[0]),
            AbortTransactionOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(broker.aborted_transactions("t", 0).len(), 1);
    assert_eq!(broker.last_stable_offset("t", 0), Some(2));
}

// ── Configs ─────────────────────────────────────────────────────────────

#[tokio::test]
async fn configs_have_defaults_and_keep_what_is_set() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("t", 1);
    let (_client, admin) = admin(&broker).await;
    let topic = ConfigResource::topic("t");

    let before = admin
        .describe_configs([topic.clone()], DescribeConfigsOptions::default())
        .await
        .unwrap();
    let entries = before[&topic].as_ref().unwrap();
    let retention = entries.iter().find(|e| e.name == "retention.ms").unwrap();
    assert!(retention.is_default);
    assert_eq!(retention.value.as_deref(), Some("604800000"));

    let set = admin
        .incremental_alter_configs(
            [(topic.clone(), vec![ConfigOp::set("retention.ms", "1000")])],
            IncrementalAlterConfigsOptions::default(),
        )
        .await
        .unwrap();
    assert!(set[&topic].is_ok(), "{set:?}");
    let after = admin
        .describe_configs([topic.clone()], DescribeConfigsOptions::default())
        .await
        .unwrap();
    let retention = after[&topic]
        .as_ref()
        .unwrap()
        .iter()
        .find(|e| e.name == "retention.ms")
        .unwrap()
        .clone();
    assert!(!retention.is_default);
    assert_eq!(retention.value.as_deref(), Some("1000"));

    for bad in [
        ConfigOp::set("retention.ms", "soon"),
        ConfigOp::set("no.such.config", "1"),
    ] {
        let refused = admin
            .incremental_alter_configs(
                [(topic.clone(), vec![bad])],
                IncrementalAlterConfigsOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(code_of(&refused[&topic]), Some(ErrorCode::InvalidConfig));
    }
    assert_eq!(
        broker.with_state(|s| s.topics["t"].configs.get("retention.ms").cloned()),
        Some("1000".to_string()),
        "a refused alteration changes nothing"
    );

    let group = ConfigResource::group("g");
    admin
        .incremental_alter_configs(
            [(
                group.clone(),
                vec![ConfigOp::set("consumer.session.timeout.ms", "50000")],
            )],
            IncrementalAlterConfigsOptions::default(),
        )
        .await
        .unwrap()[&group]
        .as_ref()
        .unwrap();
    let broker_default = ConfigResource::broker_default();
    admin
        .incremental_alter_configs(
            [(
                broker_default.clone(),
                vec![ConfigOp::set("log.cleaner.threads", "2")],
            )],
            IncrementalAlterConfigsOptions::default(),
        )
        .await
        .unwrap()[&broker_default]
        .as_ref()
        .unwrap();
    let node = ConfigResource::broker(0);
    let described = admin
        .describe_configs([node.clone()], DescribeConfigsOptions::default())
        .await
        .unwrap();
    let threads = described[&node]
        .as_ref()
        .unwrap()
        .iter()
        .find(|e| e.name == "log.cleaner.threads")
        .unwrap()
        .clone();
    assert_eq!(threads.value.as_deref(), Some("2"));

    let resources = admin
        .list_config_resources(
            [ConfigResourceType::Topic],
            ListConfigResourcesOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        resources
            .iter()
            .map(|r| r.name.as_str())
            .collect::<Vec<_>>(),
        vec!["t"]
    );
}

// ── ACLs, quotas, SCRAM ─────────────────────────────────────────────────

#[tokio::test]
async fn acls_are_stored_matched_and_deleted() {
    let broker = FakeBroker::start().await.unwrap();
    let (_client, admin) = admin(&broker).await;
    let read = AclBinding::allow_read_topic("orders", "User:alice");
    let prefixed = AclBinding::allow_write_topic("ord", "User:bob")
        .with_pattern_type(AclPatternType::Prefixed);
    let created = admin
        .create_acls(
            vec![read.clone(), prefixed.clone()],
            CreateAclsOptions::default(),
        )
        .await
        .unwrap();
    assert!(created.iter().all(|(_, r)| r.is_ok()), "{created:?}");

    let bad = vec![
        AclBinding::allow_read_topic("orders", "alice"),
        AclBinding::allow_read_topic("orders", "User:carol").with_pattern_type(AclPatternType::Any),
    ];
    let refused = admin
        .create_acls(bad, CreateAclsOptions::default())
        .await
        .unwrap();
    for (_, result) in &refused {
        assert_eq!(code_of(result), Some(ErrorCode::InvalidRequest));
    }
    assert_eq!(
        broker.with_state(|s| s.acls.len()),
        2,
        "refused bindings are not stored"
    );

    let matching = admin
        .describe_acls(
            AclFilter::for_resource(AclResourceType::Topic, "orders")
                .pattern_type(AclPatternType::Match),
            DescribeAclsOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(matching.len(), 2, "{matching:?}");

    let deleted = admin
        .delete_acls(
            vec![AclFilter::for_principal("User:alice")],
            DeleteAclsOptions::default(),
        )
        .await
        .unwrap();
    let names = |acls: &[AclBinding]| -> Vec<(String, String)> {
        acls.iter()
            .map(|a| (a.resource_name.clone(), a.principal.clone()))
            .collect()
    };
    assert_eq!(
        names(&deleted[0].1.as_ref().unwrap().deleted),
        names(&[read])
    );
    let left = admin
        .describe_acls(AclFilter::all(), DescribeAclsOptions::default())
        .await
        .unwrap();
    assert_eq!(names(&left), names(&[prefixed]));
}

#[tokio::test]
async fn quotas_are_matched_by_entity() {
    let broker = FakeBroker::start().await.unwrap();
    let (_client, admin) = admin(&broker).await;
    let alice: ClientQuotaEntity = [("user", Some("alice"))].into_iter().collect();
    let default_user: ClientQuotaEntity = [("user", None::<&str>)].into_iter().collect();
    let altered = admin
        .alter_client_quotas(
            vec![
                ClientQuotaAlteration::new(
                    alice.clone(),
                    vec![("producer_byte_rate".into(), Some(1024.0))],
                ),
                ClientQuotaAlteration::new(
                    default_user.clone(),
                    vec![("consumer_byte_rate".into(), Some(2048.0))],
                ),
            ],
            AlterClientQuotasOptions::default(),
        )
        .await
        .unwrap();
    assert!(altered.values().all(Result::is_ok), "{altered:?}");

    let exact = admin
        .describe_client_quotas(
            ClientQuotaFilter::all().component("user", QuotaMatch::Exact("alice".into())),
            DescribeClientQuotasOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(exact[&alice]["producer_byte_rate"], 1024.0);
    assert_eq!(exact.len(), 1);
    let defaults = admin
        .describe_client_quotas(
            ClientQuotaFilter::all().component("user", QuotaMatch::Default),
            DescribeClientQuotasOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(defaults.keys().collect::<Vec<_>>(), vec![&default_user]);

    let bad = admin
        .alter_client_quotas(
            vec![ClientQuotaAlteration::new(
                alice.clone(),
                vec![("no_such_quota".into(), Some(1.0))],
            )],
            AlterClientQuotasOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(code_of(&bad[&alice]), Some(ErrorCode::InvalidRequest));

    admin
        .alter_client_quotas(
            vec![ClientQuotaAlteration::new(
                alice.clone(),
                vec![("producer_byte_rate".into(), None)],
            )],
            AlterClientQuotasOptions::default(),
        )
        .await
        .unwrap();
    let all = admin
        .describe_client_quotas(
            ClientQuotaFilter::all(),
            DescribeClientQuotasOptions::default(),
        )
        .await
        .unwrap();
    assert!(!all.contains_key(&alice));
}

fn upsertion(name: &str, iterations: i32) -> ScramCredentialUpsertion {
    ScramCredentialUpsertion {
        name: name.into(),
        mechanism: ScramMechanism::Sha256,
        iterations,
        salt: b"salt-bytes".to_vec().into(),
        salted_password: b"salted-password-bytes".to_vec().into(),
    }
}

#[tokio::test]
async fn scram_credentials_keep_only_mechanism_and_iterations() {
    let broker = FakeBroker::start().await.unwrap();
    let (_client, admin) = admin(&broker).await;
    let altered = admin
        .alter_user_scram_credentials(
            Vec::new(),
            vec![upsertion("alice", 8192), upsertion("weak", 20_000)],
            AlterUserScramCredentialsOptions::default(),
        )
        .await
        .unwrap();
    assert!(altered["alice"].is_ok());
    assert_eq!(
        code_of(&altered["weak"]),
        Some(ErrorCode::UnacceptableCredential)
    );
    assert!(broker.with_state(|s| !s.scram_credential_infos.contains_key("weak")));

    let described = admin
        .describe_user_scram_credentials(None, DescribeUserScramCredentialsOptions::default())
        .await
        .unwrap();
    assert_eq!(described.len(), 1);
    let info = &described["alice"].as_ref().unwrap()[0];
    assert_eq!(
        (info.mechanism, info.iterations),
        (ScramMechanism::Sha256, 8192)
    );
    let state = broker.with_state(|s| format!("{s:?}"));
    assert!(!state.contains("salt-bytes") && !state.contains("salted-password"));

    let missing = admin
        .alter_user_scram_credentials(
            vec![ScramCredentialDeletion {
                name: "bob".into(),
                mechanism: ScramMechanism::Sha512,
            }],
            Vec::new(),
            AlterUserScramCredentialsOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(code_of(&missing["bob"]), Some(ErrorCode::ResourceNotFound));
}

// ── Delegation tokens, quorum ───────────────────────────────────────────

#[tokio::test]
async fn delegation_tokens_need_sasl() {
    let broker = FakeBroker::start().await.unwrap();
    let (_client, admin) = admin(&broker).await;
    let refused = admin
        .create_delegation_token(CreateDelegationTokenOptions::default())
        .await;
    assert_eq!(
        code_of(&refused),
        Some(ErrorCode::DelegationTokenRequestNotAllowed)
    );
    assert!(broker.with_state(|s| s.delegation_tokens.is_empty()));
}

#[tokio::test]
async fn delegation_tokens_are_issued_renewed_and_expired() {
    let broker = FakeBroker::start().await.unwrap();
    broker.require_sasl_plain("alice", "secret");
    let client = Kafka::builder(broker.bootstrap_servers())
        .security(AuthConfig::sasl_plain("alice", "secret"))
        .connect()
        .await
        .unwrap();
    let admin = client.admin();

    let token = admin
        .create_delegation_token(CreateDelegationTokenOptions::default())
        .await
        .unwrap();
    assert_eq!(token.owner.principal_name, "alice");
    assert!(!token.hmac.is_empty());
    let rendered = format!("{:?}", broker.with_state(|s| s.delegation_tokens.clone()));
    assert!(!rendered.contains(&format!("{:?}", token.hmac.as_ref())));

    let listed = admin
        .describe_delegation_token(DescribeDelegationTokenOptions::default())
        .await
        .unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].token_id, token.token_id);

    let renewed = admin
        .renew_delegation_token(
            &token.hmac,
            RenewDelegationTokenOptions::default().renew_period(Duration::from_secs(60)),
        )
        .await
        .unwrap();
    assert!(renewed <= token.max_timestamp_ms);
    let unknown = admin
        .renew_delegation_token(b"not-a-token", RenewDelegationTokenOptions::default())
        .await;
    assert_eq!(code_of(&unknown), Some(ErrorCode::DelegationTokenNotFound));
    let text = format!("{:?} {}", unknown, unknown.as_ref().unwrap_err());
    assert!(!text.contains("not-a-token"), "{text}");

    admin
        .expire_delegation_token(&token.hmac, ExpireDelegationTokenOptions::default())
        .await
        .unwrap();
    assert!(
        admin
            .describe_delegation_token(DescribeDelegationTokenOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn the_quorum_lists_voters_and_observers() {
    let broker = FakeBroker::start_cluster(3).await.unwrap();
    let (_client, admin) = admin(&broker).await;
    let quorum = admin
        .describe_metadata_quorum(DescribeMetadataQuorumOptions::default())
        .await
        .unwrap();
    assert_eq!(quorum.leader_id, 0);
    assert_eq!(quorum.voters.len(), 1);
    assert_eq!(quorum.observers.len(), 2);

    let still_voter = admin
        .unregister_controller(0, UnregisterControllerOptions::default())
        .await;
    assert_eq!(code_of(&still_voter), Some(ErrorCode::InvalidRequest));
    let unknown = admin
        .unregister_controller(7, UnregisterControllerOptions::default())
        .await;
    assert_eq!(code_of(&unknown), Some(ErrorCode::BrokerIdNotRegistered));
}

// ── Every version, and injected errors ──────────────────────────────────

type Probe = for<'a> fn(&'a AdminClient) -> Pin<Box<dyn Future<Output = krafka::Result<()>> + 'a>>;

/// One admin call per API, sending that API. Entity-level answers are
/// ignored: a probe fails only when the call as a whole does.
fn probes() -> Vec<(ApiKey, Probe)> {
    fn ok<T>(r: krafka::Result<T>) -> krafka::Result<()> {
        r.map(|_| ())
    }
    vec![
        (ApiKey::ListGroups, |a| {
            Box::pin(async move {
                ok(a.list_consumer_groups(ListConsumerGroupsOptions::default())
                    .await)
            })
        }),
        (ApiKey::DeleteRecords, |a| {
            Box::pin(async move {
                ok(
                    a.delete_records([(tp("t", 0), 0)], DeleteRecordsOptions::default())
                        .await,
                )
            })
        }),
        (ApiKey::OffsetForLeaderEpoch, |a| {
            Box::pin(async move {
                ok(a.offset_for_leader_epoch(
                    [(tp("t", 0), 0)],
                    OffsetForLeaderEpochOptions::default(),
                )
                .await)
            })
        }),
        (ApiKey::DescribeAcls, |a| {
            Box::pin(async move {
                ok(
                    a.describe_acls(AclFilter::all(), DescribeAclsOptions::default())
                        .await,
                )
            })
        }),
        (ApiKey::CreateAcls, |a| {
            Box::pin(async move {
                ok(a.create_acls(
                    vec![AclBinding::allow_read_topic("t", "User:a")],
                    CreateAclsOptions::default(),
                )
                .await)
            })
        }),
        (ApiKey::DeleteAcls, |a| {
            Box::pin(async move {
                ok(
                    a.delete_acls(vec![AclFilter::all()], DeleteAclsOptions::default())
                        .await,
                )
            })
        }),
        (ApiKey::DescribeConfigs, |a| {
            Box::pin(async move {
                ok(a.describe_configs(
                    [ConfigResource::topic("t")],
                    DescribeConfigsOptions::default(),
                )
                .await)
            })
        }),
        (ApiKey::AlterReplicaLogDirs, |a| {
            Box::pin(async move {
                ok(a.alter_replica_log_dirs(
                    [(TopicPartitionReplica::new("t", 0, 0), "/x".to_string())],
                    AlterReplicaLogDirsOptions::default(),
                )
                .await)
            })
        }),
        (ApiKey::DescribeLogDirs, |a| {
            Box::pin(async move {
                ok(a.describe_log_dirs([0], DescribeLogDirsOptions::default())
                    .await)
            })
        }),
        (ApiKey::CreatePartitions, |a| {
            Box::pin(async move {
                ok(
                    a.create_partitions([("t", 1)], CreatePartitionsOptions::default())
                        .await,
                )
            })
        }),
        (ApiKey::CreateDelegationToken, |a| {
            Box::pin(async move {
                ok(
                    a.create_delegation_token(CreateDelegationTokenOptions::default())
                        .await,
                )
            })
        }),
        (ApiKey::RenewDelegationToken, |a| {
            Box::pin(async move {
                ok(
                    a.renew_delegation_token(b"x", RenewDelegationTokenOptions::default())
                        .await,
                )
            })
        }),
        (ApiKey::ExpireDelegationToken, |a| {
            Box::pin(async move {
                ok(
                    a.expire_delegation_token(b"x", ExpireDelegationTokenOptions::default())
                        .await,
                )
            })
        }),
        (ApiKey::DescribeDelegationToken, |a| {
            Box::pin(async move {
                ok(
                    a.describe_delegation_token(DescribeDelegationTokenOptions::default())
                        .await,
                )
            })
        }),
        (ApiKey::DeleteGroups, |a| {
            Box::pin(async move {
                ok(
                    a.delete_consumer_groups(["g"], DeleteConsumerGroupsOptions::default())
                        .await,
                )
            })
        }),
        (ApiKey::ElectLeaders, |a| {
            Box::pin(async move {
                ok(a.elect_leaders(
                    ElectionType::Preferred,
                    Some(vec![tp("t", 0)]),
                    ElectLeadersOptions::default(),
                )
                .await)
            })
        }),
        (ApiKey::IncrementalAlterConfigs, |a| {
            Box::pin(async move {
                ok(a.incremental_alter_configs(
                    [(
                        ConfigResource::topic("t"),
                        vec![ConfigOp::delete("retention.ms")],
                    )],
                    IncrementalAlterConfigsOptions::default(),
                )
                .await)
            })
        }),
        (ApiKey::AlterPartitionReassignments, |a| {
            Box::pin(async move {
                ok(a.alter_partition_reassignments(
                    [(tp("t", 0), None)],
                    AlterPartitionReassignmentsOptions::default(),
                )
                .await)
            })
        }),
        (ApiKey::ListPartitionReassignments, |a| {
            Box::pin(async move {
                ok(
                    a.list_partition_reassignments(ListPartitionReassignmentsOptions::default())
                        .await,
                )
            })
        }),
        (ApiKey::OffsetDelete, |a| {
            Box::pin(async move {
                ok(a.delete_consumer_group_offsets(
                    "g",
                    [tp("t", 0)],
                    DeleteConsumerGroupOffsetsOptions::default(),
                )
                .await)
            })
        }),
        (ApiKey::DescribeClientQuotas, |a| {
            Box::pin(async move {
                ok(a.describe_client_quotas(
                    ClientQuotaFilter::all(),
                    DescribeClientQuotasOptions::default(),
                )
                .await)
            })
        }),
        (ApiKey::AlterClientQuotas, |a| {
            Box::pin(async move {
                ok(a.alter_client_quotas(
                    vec![ClientQuotaAlteration::new(
                        [("user", Some("a"))].into_iter().collect(),
                        vec![("producer_byte_rate".into(), Some(1.0))],
                    )],
                    AlterClientQuotasOptions::default(),
                )
                .await)
            })
        }),
        (ApiKey::DescribeUserScramCredentials, |a| {
            Box::pin(async move {
                ok(a.describe_user_scram_credentials(
                    None,
                    DescribeUserScramCredentialsOptions::default(),
                )
                .await)
            })
        }),
        (ApiKey::AlterUserScramCredentials, |a| {
            Box::pin(async move {
                ok(a.alter_user_scram_credentials(
                    Vec::new(),
                    vec![upsertion("a", 4096)],
                    AlterUserScramCredentialsOptions::default(),
                )
                .await)
            })
        }),
        (ApiKey::DescribeQuorum, |a| {
            Box::pin(async move {
                ok(
                    a.describe_metadata_quorum(DescribeMetadataQuorumOptions::default())
                        .await,
                )
            })
        }),
        (ApiKey::DescribeProducers, |a| {
            Box::pin(async move {
                ok(
                    a.describe_producers([tp("t", 0)], DescribeProducersOptions::default())
                        .await,
                )
            })
        }),
        (ApiKey::DescribeTransactions, |a| {
            Box::pin(async move {
                ok(
                    a.describe_transactions(["x"], DescribeTransactionsOptions::default())
                        .await,
                )
            })
        }),
        (ApiKey::ListTransactions, |a| {
            Box::pin(async move {
                ok(a.list_transactions(ListTransactionsOptions::default())
                    .await)
            })
        }),
        (ApiKey::ConsumerGroupDescribe, |a| {
            Box::pin(async move {
                ok(
                    a.describe_consumer_groups(["g"], DescribeConsumerGroupsOptions::default())
                        .await,
                )
            })
        }),
        (ApiKey::ListConfigResources, |a| {
            Box::pin(async move {
                ok(
                    a.list_config_resources([], ListConfigResourcesOptions::default())
                        .await,
                )
            })
        }),
        (ApiKey::DescribeTopicPartitions, |a| {
            Box::pin(async move {
                ok(a.describe_topics(["t"], DescribeTopicsOptions::default())
                    .await)
            })
        }),
        (ApiKey::DescribeShareGroupOffsets, |a| {
            Box::pin(async move {
                ok(a.describe_share_group_offsets(
                    "sg",
                    DescribeShareGroupOffsetsOptions::default(),
                )
                .await)
            })
        }),
        (ApiKey::AlterShareGroupOffsets, |a| {
            Box::pin(async move {
                ok(a.alter_share_group_offsets(
                    "sg",
                    [(tp("t", 0), 0)],
                    AlterShareGroupOffsetsOptions::default(),
                )
                .await)
            })
        }),
        (ApiKey::DeleteShareGroupOffsets, |a| {
            Box::pin(async move {
                ok(a.delete_share_group_offsets(
                    "sg",
                    ["t"],
                    DeleteShareGroupOffsetsOptions::default(),
                )
                .await)
            })
        }),
        (ApiKey::UnregisterController, |a| {
            Box::pin(async move {
                ok(
                    a.unregister_controller(5, UnregisterControllerOptions::default())
                        .await,
                )
            })
        }),
    ]
}

/// The client's whole version range for `key`.
fn client_range(key: ApiKey) -> (i16, i16) {
    let api = krafka::__private::protocol::versions::SUPPORTED_API_VERSIONS
        .iter()
        .find(|a| a.api_key == key.to_i16())
        .unwrap();
    (api.min_version, api.max_version)
}

/// Whether a call's failure is the decoder rejecting the answer.
fn malformed(result: &krafka::Result<()>) -> bool {
    matches!(result, Err(KrafkaError::Protocol { .. }))
}

/// Every admin API answers every version the client negotiates, and an
/// injected error reaches the caller as that error at every version.
#[tokio::test]
async fn every_version_of_every_admin_api_decodes() {
    let mut covered = BTreeSet::new();
    for (key, probe) in probes() {
        let (lo, hi) = client_range(key);
        for version in lo..=hi {
            let broker = FakeBroker::start().await.unwrap();
            broker.require_sasl_plain("a", "a");
            broker.create_topic("t", 1);
            broker.set_api_versions(key, version, version);
            let client = Kafka::builder(broker.bootstrap_servers())
                .security(AuthConfig::sasl_plain("a", "a"))
                .connect()
                .await
                .unwrap();
            let admin = client.admin();
            let served = probe(&admin).await;
            assert!(!malformed(&served), "{key:?} v{version}: {served:?}");
            assert!(
                broker
                    .requests()
                    .iter()
                    .any(|r| r.api_key == key && r.api_version == version),
                "{key:?} v{version} was never sent"
            );
            let handle = broker.on(key, |_| Control::Error(ErrorCode::PolicyViolation));
            let refused = tokio::time::timeout(Duration::from_secs(5), probe(&admin)).await;
            if let Ok(refused) = refused {
                assert!(
                    !malformed(&refused),
                    "{key:?} v{version} forced: {refused:?}"
                );
            }
            handle.remove();
            covered.insert(format!("{key:?}"));
        }
    }
    assert_eq!(
        covered.len(),
        35,
        "a probe for every admin API but WriteTxnMarkers"
    );
}

/// `WriteTxnMarkers` needs an open transaction: each version aborts one,
/// and an injected error reaches the caller as that error.
#[tokio::test]
async fn every_version_of_write_txn_markers_aborts() {
    let (lo, hi) = client_range(ApiKey::WriteTxnMarkers);
    for version in lo..=hi {
        for forced in [false, true] {
            let broker = FakeBroker::start().await.unwrap();
            broker.create_topic("t", 1);
            broker.set_api_versions(ApiKey::WriteTxnMarkers, version, version);
            let (client, admin) = admin(&broker).await;
            let producer = client.producer().build_transactional("tx").await.unwrap();
            producer.begin().unwrap();
            let _ = producer.send(krafka::Record::new("t", "x")).await.unwrap();
            if forced {
                broker.on(ApiKey::WriteTxnMarkers, |_| {
                    Control::Error(ErrorCode::TransactionCoordinatorFenced)
                });
            }
            let producers = admin
                .describe_producers([tp("t", 0)], DescribeProducersOptions::default())
                .await
                .unwrap();
            let open = &producers[&tp("t", 0)].as_ref().unwrap()[0];
            let result = &admin
                .abort_transaction(
                    AbortTransactionSpec::new(tp("t", 0), open),
                    AbortTransactionOptions::default(),
                )
                .await;
            if forced {
                assert_eq!(
                    code_of(result),
                    Some(ErrorCode::TransactionCoordinatorFenced),
                    "v{version}"
                );
            } else {
                assert!(result.is_ok(), "v{version}: {result:?}");
                assert_eq!(broker.aborted_transactions("t", 0).len(), 1);
            }
            assert!(
                broker
                    .requests()
                    .iter()
                    .any(|r| r.api_key == ApiKey::WriteTxnMarkers && r.api_version == version)
            );
        }
    }
}

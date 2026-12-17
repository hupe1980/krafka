//! Metadata and admin routing against the fake broker: a single metadata
//! writer, topic-ID-scoped leader epochs, retriable leader elections,
//! rebootstrap, and an admin driver that routes each request to the node that
//! can answer it within a per-call deadline.
#![cfg(all(feature = "test-broker", feature = "internal"))]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use krafka::__private::metadata::ClusterMetadata;
use krafka::__private::network::{ConnectionConfig, ConnectionPool};
use krafka::Kafka;
use krafka::admin::{
    AclOperation, AdminClient, AlterConsumerGroupOffsetsOptions, ConfigResource,
    ConsumerGroupLagOptions, CreateTopicsOptions, DescribeClusterOptions, DescribeConfigsOptions,
    DescribeConsumerGroupsOptions, ListConsumerGroupOffsetsOptions, ListOffsetsOptions, NewTopic,
    OffsetSpec, TopicPartition,
};
use krafka::auth::{AuthConfig, TlsConfig};
use krafka::error::{ErrorCode, KrafkaError};
use krafka::testing::ApiKey;
use krafka::testing::{CommittedOffset, Control, FakeBroker};

async fn shared(broker: &FakeBroker) -> (Kafka, AdminClient) {
    let client = krafka::Kafka::builder(broker.bootstrap_servers())
        .connect()
        .await
        .unwrap();
    let admin = client.admin();
    (client, admin)
}

fn is_code<T: std::fmt::Debug>(result: &Result<T, KrafkaError>, expected: ErrorCode) -> bool {
    matches!(result, Err(KrafkaError::Broker { code, .. }) if *code == expected)
}

// ── Metadata ─────────────────────────────────────────────────────────────

/// A deleted and re-created topic restarts its leader epochs at 0; the client
/// must route it to the new leader, not keep the dead topic's partitions.
#[tokio::test]
async fn m1_recreated_topic_is_not_fenced_by_the_old_topics_epoch() {
    let broker = FakeBroker::start_cluster(2).await.unwrap();
    broker.create_topic("t", 1);
    for _ in 0..5 {
        broker.bump_leader_epoch("t", 0);
    }
    let client = krafka::Kafka::builder(broker.bootstrap_servers())
        .connect()
        .await
        .unwrap();
    let meta = krafka::__private::kafka_metadata(&client);
    assert!(meta.topic("t").is_none(), "bootstrap must be broker-only");
    meta.refresh_for_topics(Some(&["t"])).await.unwrap();
    assert_eq!(meta.leader("t", 0), Some(0));
    assert_eq!(meta.leader_epoch("t", 0), Some(5));
    let old_id = meta.topic_id_for_name("t");

    broker.with_state(|s| {
        s.topics.remove("t");
        s.create_topic("t", 1);
    });
    broker.set_leader("t", 0, 1);

    meta.refresh().await.unwrap();
    assert_ne!(meta.topic_id_for_name("t"), old_id, "topic id did update");
    assert_eq!(
        meta.leader("t", 0),
        Some(1),
        "client still routes the re-created topic to the deleted topic's leader \
         (cached epoch {:?})",
        meta.leader_epoch("t", 0)
    );
}

/// Concurrent refreshes for different topics on a multi-threaded runtime:
/// every topic a successful refresh returned must be in the cache.
async fn concurrent_partial_refreshes_keep_every_topic(bulk_topics: usize) {
    let broker = FakeBroker::start().await.unwrap();
    for i in 0..bulk_topics {
        broker.create_topic(&format!("bulk-{i}"), 1);
    }
    let client = krafka::Kafka::builder(broker.bootstrap_servers())
        .connect()
        .await
        .unwrap();
    let meta = Arc::new(
        ClusterMetadata::new(
            vec![broker.bootstrap_servers()],
            krafka::__private::kafka_pool(&client).clone(),
            Duration::from_secs(300),
        )
        .with_retry_backoff(None::<Duration>),
    );
    meta.refresh().await.unwrap();

    let mut lost = Vec::new();
    for round in 0..20 {
        let names: Vec<String> = (0..32).map(|i| format!("new-{round}-{i}")).collect();
        for n in &names {
            broker.create_topic(n, 1);
        }
        let mut tasks = Vec::new();
        for n in names.clone() {
            let meta = Arc::clone(&meta);
            tasks.push(tokio::spawn(async move {
                meta.refresh_for_topics(Some(&[n.as_str()])).await
            }));
        }
        for t in tasks {
            t.await.unwrap().unwrap();
        }
        lost.extend(names.into_iter().filter(|n| meta.topic(n).is_none()));
    }
    assert!(
        lost.is_empty(),
        "{} topic(s) whose refresh returned Ok are missing from the cache, e.g. {:?}",
        lost.len(),
        lost.iter().take(3).collect::<Vec<_>>()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn m2_concurrent_partial_refreshes_do_not_lose_topics() {
    concurrent_partial_refreshes_keep_every_topic(3000).await;
}

/// The same scenario on one thread, where no two updates can overlap.
#[tokio::test(flavor = "current_thread")]
async fn m2b_single_thread_control() {
    concurrent_partial_refreshes_keep_every_topic(3000).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn m2c_small_cache_also_keeps_every_topic() {
    concurrent_partial_refreshes_keep_every_topic(50).await;
}

/// A partition in a leader election (leader -1 for 500 ms) delays a send; on
/// default settings it does not fail it.
#[tokio::test]
async fn m3_send_survives_a_leader_election() {
    let broker = Arc::new(FakeBroker::start_cluster(2).await.unwrap());
    broker.create_topic("t", 1);
    broker.with_state(|s| s.topics.get_mut("t").unwrap().partitions[0].leader = -1);

    let producer = krafka::Kafka::builder(broker.bootstrap_servers())
        .connect()
        .await
        .unwrap()
        .producer()
        .build()
        .await
        .unwrap();

    let elect = Arc::clone(&broker);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        elect.set_leader("t", 0, 0);
    });

    let result = producer.send(krafka::Record::new("t", "x")).await;
    assert!(
        result.is_ok(),
        "a 500 ms leader election failed the send: {:?}",
        result.err()
    );
}

/// A TCP reset during the TLS handshake is a retriable network error.
#[tokio::test]
async fn e1_tcp_reset_during_tls_handshake_is_retriable() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    let accepts = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&accepts);
    tokio::spawn(async move {
        loop {
            let (sock, _) = listener.accept().await.unwrap();
            counter.fetch_add(1, Ordering::SeqCst);
            drop(sock);
        }
    });

    let mut config = ConnectionConfig::builder()
        .auth(AuthConfig::ssl(TlsConfig::insecure()))
        .build()
        .unwrap();
    config.init_tls().await.unwrap();
    let pool = ConnectionPool::new(config);
    let Err(err) = pool.get_connection(&addr.to_string()).await else {
        panic!("must fail");
    };

    assert!(
        err.is_retriable() && !matches!(err, KrafkaError::Auth { .. }),
        "connection reset classified as {err:?} (retriable={}), after {} attempt(s)",
        err.is_retriable(),
        accepts.load(Ordering::SeqCst)
    );
}

/// More stalled TLS peers than fit in one connection wave, plus a TCP reset.
/// Listening without accepting completes TCP but never answers the ClientHello.
#[tokio::test]
async fn mixed_bootstrap_failures_share_one_request_deadline() {
    let mut listeners = Vec::new();
    let mut addresses = Vec::new();
    for _ in 0..8 {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        addresses.push(listener.local_addr().unwrap().to_string());
        listeners.push(listener);
    }
    let reset = listeners.pop().unwrap();
    let task = tokio::spawn(async move {
        while let Ok((socket, _)) = reset.accept().await {
            drop(socket);
        }
    });
    let connect = Kafka::builder(addresses.join(","))
        .security(AuthConfig::ssl(TlsConfig::insecure()))
        .connect_timeout(Duration::from_millis(500))
        .request_timeout(Duration::from_millis(750))
        .connect();
    let error = tokio::time::timeout(Duration::from_millis(1250), connect)
        .await
        .expect("discovery multiplied the deadline by the number of waves")
        .expect_err("no seed speaks TLS");
    task.abort();
    assert!(matches!(error, KrafkaError::Timeout { .. }), "{error:?}");
}

/// A bootstrap failure names the address it tried and keeps the cause.
#[tokio::test]
async fn e2_bootstrap_failure_keeps_the_underlying_cause() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (sock, _) = listener.accept().await.unwrap();
            drop(sock);
        }
    });
    let err = krafka::Kafka::builder(addr.to_string())
        .security(AuthConfig::ssl(TlsConfig::insecure()))
        .connect()
        .await
        .expect_err("must fail");
    let text = err.to_string();
    assert!(
        text.contains(&addr.to_string()) || text.contains("TLS"),
        "bootstrap error has neither the address nor the cause: {err:?}"
    );
    assert!(
        std::error::Error::source(&err).is_some(),
        "the cause must stay in the error chain: {err:?}"
    );
}

// ── Admin routing ────────────────────────────────────────────────────────

/// Any-broker requests fail over: one broker dropping FindCoordinator must
/// not fail the call.
#[tokio::test]
async fn a1_any_broker_routing_fails_over_to_another_broker() {
    let broker = FakeBroker::start_cluster(3).await.unwrap();
    let (client, admin) = shared(&broker).await;
    let victim = krafka::__private::kafka_metadata(&client).brokers()[0].id();
    let coordinator = (victim + 1) % 3;
    broker.set_group_coordinator("g", coordinator);
    broker.on(ApiKey::FindCoordinator, move |info| {
        if info.node_id == victim {
            Control::Disconnect
        } else {
            Control::Pass
        }
    });

    let result = admin
        .describe_consumer_groups(["g"], DescribeConsumerGroupsOptions::default())
        .await;
    assert!(
        result.is_ok(),
        "one unreachable broker (node {victim}) failed the call: {:?}",
        result.err()
    );
    let group = &result.unwrap()["g"];
    assert!(group.is_ok(), "the group failed: {group:?}");
}

/// One group's failed coordinator lookup fails that group only.
#[tokio::test]
async fn a2_one_bad_group_does_not_fail_the_whole_describe_batch() {
    let broker = FakeBroker::start().await.unwrap();
    let (_client, admin) = shared(&broker).await;
    broker.on(ApiKey::FindCoordinator, |info| {
        if info.api_call_index == 1 {
            Control::Error(ErrorCode::GroupAuthorizationFailed)
        } else {
            Control::Pass
        }
    });
    let result = admin
        .describe_consumer_groups(
            ["ok", "forbidden"],
            DescribeConsumerGroupsOptions::default(),
        )
        .await;
    assert!(
        result.is_ok(),
        "a per-group failure became a whole-batch failure: {:?}",
        result.err()
    );
    let results = result.unwrap();
    let failed: Vec<_> = results
        .values()
        .filter(|r| is_code(r, ErrorCode::GroupAuthorizationFailed))
        .collect();
    assert_eq!(
        failed.len(),
        1,
        "exactly one group was refused: {results:?}"
    );
    assert_eq!(results.values().filter(|r| r.is_ok()).count(), 1);
}

/// DeleteGroups goes to the group's coordinator.
#[tokio::test]
async fn a3_delete_consumer_groups_goes_to_the_group_coordinator() {
    let broker = FakeBroker::start_cluster(3).await.unwrap();
    // Advertised before any connection exists, so every node's ApiVersions
    // answer includes it.
    broker.set_api_versions(ApiKey::DeleteGroups, 2, 2);
    // Advertised before any connection exists, so every node's ApiVersions
    // answer includes it.
    let (client, admin) = shared(&broker).await;
    let first = krafka::__private::kafka_metadata(&client).brokers()[0].id();
    let coordinator = (first + 1) % 3;
    broker.set_group_coordinator("g", coordinator);

    let _ = admin
        .delete_consumer_groups(
            ["g"],
            krafka::admin::DeleteConsumerGroupsOptions::default().timeout(Duration::from_secs(2)),
        )
        .await;
    assert_eq!(
        broker.request_nodes(ApiKey::DeleteGroups),
        vec![coordinator],
        "DeleteGroups was not routed to the coordinator"
    );
}

/// A broker-scoped DescribeConfigs goes to that broker.
#[tokio::test]
async fn a4_broker_config_is_described_by_that_broker() {
    let broker = FakeBroker::start_cluster(3).await.unwrap();
    broker.set_api_versions(ApiKey::DescribeConfigs, 4, 4);
    let (client, admin) = shared(&broker).await;
    let first = krafka::__private::kafka_metadata(&client).brokers()[0].id();
    let target = (first + 1) % 3;

    let _ = admin
        .describe_configs(
            [ConfigResource::broker(target)],
            DescribeConfigsOptions::default().timeout(Duration::from_secs(1)),
        )
        .await;
    let mut nodes = broker.request_nodes(ApiKey::DescribeConfigs);
    nodes.dedup();
    assert_eq!(
        nodes,
        vec![target],
        "a broker-scoped DescribeConfigs went to the wrong broker"
    );
}

/// Named offsets and lag survive legacy, flexible and batched requests.
#[rstest::rstest]
#[case::v10_advertised((5, 10), (7, 10), (9, 9))]
#[case::legacy((5, 5), (7, 7), (5, 7))]
#[case::flexible((6, 6), (8, 8), (6, 8))]
#[case::stable((7, 7), (8, 8), (7, 8))]
#[case::batched((8, 8), (9, 9), (8, 9))]
#[tokio::test]
async fn admin_group_offsets_round_trip_preserves_names_and_lag(
    #[case] fetch_range: (i16, i16),
    #[case] commit_range: (i16, i16),
    #[case] expected_versions: (i16, i16),
) {
    let broker = FakeBroker::start_cluster(2).await.unwrap();
    broker.set_api_versions(ApiKey::OffsetFetch, fetch_range.0, fetch_range.1);
    broker.set_api_versions(ApiKey::OffsetCommit, commit_range.0, commit_range.1);
    broker.create_topic("a", 2);
    broker.create_topic("b", 1);
    broker.set_group_coordinator("g", 1);
    broker.with_state(|state| {
        state
            .topics
            .get_mut("a")
            .unwrap()
            .partitions
            .get_mut(0)
            .unwrap()
            .next_offset = 20;
        state
            .topics
            .get_mut("b")
            .unwrap()
            .partitions
            .get_mut(0)
            .unwrap()
            .next_offset = 30;
        let group = state.groups.entry("g".into()).or_default();
        for (name, offset, epoch) in [("a", 7, 3), ("b", 11, 5)] {
            group.offsets.insert(
                (name.into(), 0),
                CommittedOffset {
                    offset,
                    leader_epoch: epoch,
                    metadata: Some(format!("{name}-metadata")),
                },
            );
        }
    });
    let (_client, admin) = shared(&broker).await;
    let first = TopicPartition::new("a", 0);
    let second = TopicPartition::new("b", 0);
    let uncommitted = TopicPartition::new("a", 1);
    let partitions = vec![first.clone(), second.clone(), uncommitted.clone()];
    let fetched = admin
        .list_consumer_group_offsets(
            "g",
            ListConsumerGroupOffsetsOptions::default()
                .partitions(partitions.clone())
                .require_stable(fetch_range.1 >= 7)
                .timeout(Duration::from_secs(2)),
        )
        .await
        .unwrap();
    assert_eq!(fetched.len(), 3);
    for (tp, offset, epoch, metadata) in [
        (&first, Some(7), Some(3), Some("a-metadata")),
        (&second, Some(11), Some(5), Some("b-metadata")),
        (&uncommitted, None, None, None),
    ] {
        let value = fetched[tp].as_ref().unwrap();
        assert_eq!(value.offset, offset);
        assert_eq!(value.leader_epoch, epoch);
        assert_eq!(value.metadata.as_deref(), metadata);
    }
    let all = admin
        .list_consumer_group_offsets(
            "g",
            ListConsumerGroupOffsetsOptions::default().timeout(Duration::from_secs(2)),
        )
        .await
        .unwrap();
    assert_eq!(all.len(), 2);
    assert_eq!(all[&first].as_ref().unwrap().offset, Some(7));
    assert_eq!(all[&second].as_ref().unwrap().offset, Some(11));
    let empty = admin
        .list_consumer_group_offsets(
            "g",
            ListConsumerGroupOffsetsOptions::default()
                .partitions(vec![])
                .timeout(Duration::from_secs(2)),
        )
        .await
        .unwrap();
    assert!(empty.is_empty());

    let lag = admin
        .consumer_group_lag(
            "g",
            ConsumerGroupLagOptions::default()
                .partitions(partitions)
                .timeout(Duration::from_secs(2)),
        )
        .await
        .unwrap();
    assert_eq!(lag.len(), 3);
    for (tp, committed, end, expected_lag) in [
        (&first, Some(7), 20, Some(13)),
        (&second, Some(11), 30, Some(19)),
        (&uncommitted, None, 0, None),
    ] {
        let value = lag[tp].as_ref().unwrap();
        assert_eq!(value.committed_offset, committed);
        assert_eq!(value.end_offset, end);
        assert_eq!(value.lag, expected_lag);
    }
    let altered = admin
        .alter_consumer_group_offsets(
            "g",
            [(first.clone(), 9), (second.clone(), 17)],
            AlterConsumerGroupOffsetsOptions::default().timeout(Duration::from_secs(2)),
        )
        .await
        .unwrap();
    assert_eq!(altered.len(), 2);
    assert!(altered[&first].is_ok());
    assert!(altered[&second].is_ok());
    let after = admin
        .list_consumer_group_offsets(
            "g",
            ListConsumerGroupOffsetsOptions::default().timeout(Duration::from_secs(2)),
        )
        .await
        .unwrap();
    assert_eq!(after.len(), 2);
    for (tp, expected) in [(&first, 9), (&second, 17)] {
        let value = after[tp].as_ref().unwrap();
        assert_eq!(value.offset, Some(expected));
        assert_eq!(value.leader_epoch, None);
        assert_eq!(value.metadata, None);
    }
    for (api, expected) in [
        (ApiKey::OffsetFetch, expected_versions.0),
        (ApiKey::OffsetCommit, expected_versions.1),
    ] {
        let requests: Vec<_> = broker
            .requests()
            .into_iter()
            .filter(|request| request.api_key == api)
            .collect();
        assert!(!requests.is_empty());
        assert!(
            requests
                .iter()
                .all(|request| request.api_version == expected && request.node_id == 1),
            "{api:?}: {requests:?}"
        );
    }
}

#[tokio::test]
async fn admin_group_offsets_preserve_broker_errors_with_v10_advertised() {
    let broker = FakeBroker::start().await.unwrap();
    broker.set_api_versions(ApiKey::OffsetFetch, 5, 10);
    broker.set_api_versions(ApiKey::OffsetCommit, 7, 10);
    broker.create_topic("a", 1);
    broker.create_topic("b", 1);
    let (_client, admin) = shared(&broker).await;
    broker.on_once(ApiKey::OffsetFetch, |_| {
        Control::Error(ErrorCode::GroupAuthorizationFailed)
    });
    let result = admin
        .list_consumer_group_offsets(
            "g",
            ListConsumerGroupOffsetsOptions::default().timeout(Duration::from_secs(2)),
        )
        .await;
    assert!(is_code(&result, ErrorCode::GroupAuthorizationFailed));
    broker.on_once(ApiKey::OffsetCommit, |_| {
        Control::Error(ErrorCode::TopicAuthorizationFailed)
    });
    let first = TopicPartition::new("a", 0);
    let second = TopicPartition::new("b", 0);
    let results = admin
        .alter_consumer_group_offsets(
            "g",
            [(first.clone(), 9), (second.clone(), 17)],
            AlterConsumerGroupOffsetsOptions::default().timeout(Duration::from_secs(2)),
        )
        .await
        .unwrap();
    assert_eq!(results.len(), 2);
    assert!(is_code(
        &results[&first],
        ErrorCode::TopicAuthorizationFailed
    ));
    assert!(is_code(
        &results[&second],
        ErrorCode::TopicAuthorizationFailed
    ));
    broker.on_once(ApiKey::OffsetFetch, |_| {
        Control::Error(ErrorCode::CoordinatorLoadInProgress)
    });
    let result = admin
        .list_consumer_group_offsets(
            "g",
            ListConsumerGroupOffsetsOptions::default().timeout(Duration::from_secs(2)),
        )
        .await
        .unwrap();
    assert!(result.is_empty());
    assert_eq!(broker.request_count(ApiKey::OffsetFetch), 3);
    assert_eq!(broker.request_count(ApiKey::OffsetCommit), 1);
    assert!(
        broker
            .requests()
            .iter()
            .filter(|request| matches!(request.api_key, ApiKey::OffsetFetch | ApiKey::OffsetCommit))
            .all(|request| request.api_version == 9)
    );
}

#[tokio::test]
async fn admin_group_offsets_fail_closed_when_only_v10_is_supported() {
    let broker = FakeBroker::start().await.unwrap();
    broker.set_api_versions(ApiKey::OffsetFetch, 10, 10);
    broker.set_api_versions(ApiKey::OffsetCommit, 10, 10);
    let (_client, admin) = shared(&broker).await;
    let result = admin
        .list_consumer_group_offsets(
            "g",
            ListConsumerGroupOffsetsOptions::default().timeout(Duration::from_secs(2)),
        )
        .await;
    assert!(matches!(
        result,
        Err(KrafkaError::Protocol {
            kind: krafka::error::ProtocolErrorKind::UnknownApiVersion,
            ..
        })
    ));
    let partition = TopicPartition::new("a", 0);
    let result = admin
        .alter_consumer_group_offsets(
            "g",
            [(partition.clone(), 1)],
            AlterConsumerGroupOffsetsOptions::default().timeout(Duration::from_secs(2)),
        )
        .await
        .unwrap();
    assert!(matches!(
        result[&partition],
        Err(KrafkaError::Protocol {
            kind: krafka::error::ProtocolErrorKind::UnknownApiVersion,
            ..
        })
    ));
    assert_eq!(broker.request_count(ApiKey::OffsetFetch), 0);
    assert_eq!(broker.request_count(ApiKey::OffsetCommit), 0);
}

/// A loading coordinator is retried until the fetch succeeds.
#[tokio::test]
async fn a5_offset_fetch_broker_error_keeps_its_code_and_retries() {
    let broker = FakeBroker::start().await.unwrap();
    let (_client, admin) = shared(&broker).await;
    broker.on_once(ApiKey::OffsetFetch, |_| {
        Control::Error(ErrorCode::CoordinatorLoadInProgress)
    });
    let result = admin
        .list_consumer_group_offsets("g", ListConsumerGroupOffsetsOptions::default())
        .await;
    assert!(
        result
            .expect("fetch must succeed after the coordinator finishes loading")
            .is_empty()
    );
    assert_eq!(
        broker.request_count(ApiKey::OffsetFetch),
        2,
        "COORDINATOR_LOAD_IN_PROGRESS must be retried once"
    );
}

/// A load that outlasts the deadline is reported with its code, inside the
/// deadline.
#[tokio::test]
async fn a_persistent_coordinator_load_reports_its_code_at_the_deadline() {
    let broker = FakeBroker::start().await.unwrap();
    let (_client, admin) = shared(&broker).await;
    broker.on(ApiKey::OffsetFetch, |_| {
        Control::Error(ErrorCode::CoordinatorLoadInProgress)
    });
    let started = Instant::now();
    let result = admin
        .list_consumer_group_offsets(
            "g",
            ListConsumerGroupOffsetsOptions::default().timeout(Duration::from_secs(1)),
        )
        .await;
    assert!(
        is_code(&result, ErrorCode::CoordinatorLoadInProgress),
        "got {result:?}"
    );
    assert!(result.unwrap_err().is_retriable());
    assert!(started.elapsed() < Duration::from_millis(1600));
}

/// Every broker unreachable: the call ends with `Timeout` at its deadline.
#[tokio::test]
async fn an_unreachable_cluster_times_out_at_the_deadline() {
    let broker = FakeBroker::start_cluster(3).await.unwrap();
    let (_client, admin) = shared(&broker).await;
    broker.on(ApiKey::FindCoordinator, |_| Control::Disconnect);

    let started = Instant::now();
    let result = admin
        .describe_consumer_groups(
            ["g"],
            DescribeConsumerGroupsOptions::default().timeout(Duration::from_secs(2)),
        )
        .await
        .expect("only the group fails");
    let elapsed = started.elapsed();
    assert!(
        matches!(result["g"], Err(KrafkaError::Timeout { .. })),
        "got {:?}",
        result["g"]
    );
    assert!(
        elapsed < Duration::from_millis(2600),
        "the call outlived its deadline: {elapsed:?}"
    );
}

/// A write sent and never answered is not re-sent: it may have been applied.
#[tokio::test]
async fn an_unanswered_write_is_not_retried() {
    let broker = FakeBroker::start().await.unwrap();
    let (_client, admin) = shared(&broker).await;
    broker.on(ApiKey::CreateTopics, |_| Control::Disconnect);

    let results = admin
        .create_topics(
            [NewTopic::new("orders", 1, 1).unwrap()],
            CreateTopicsOptions::default().timeout(Duration::from_secs(2)),
        )
        .await
        .unwrap();
    assert!(
        matches!(results["orders"], Err(KrafkaError::Network(_))),
        "got {:?}",
        results["orders"]
    );
    assert_eq!(broker.request_count(ApiKey::CreateTopics), 1);
}

/// A created topic reports its ID, partition count, replication factor and
/// configs (KIP-525); a validate-only request reports the same shape without
/// an ID; v5 has no ID but still carries the rest.
#[tokio::test]
async fn created_topics_report_id_counts_and_configs() {
    for version in [5, 7] {
        let broker = FakeBroker::start().await.unwrap();
        broker.set_api_versions(ApiKey::CreateTopics, version, version);
        let (_client, admin) = shared(&broker).await;

        let created = admin
            .create_topics(
                [NewTopic::new("orders", 3, 2)
                    .unwrap()
                    .with_config("cleanup.policy", "compact")],
                CreateTopicsOptions::default(),
            )
            .await
            .unwrap();
        let orders = created["orders"].as_ref().unwrap();
        assert_eq!(orders.num_partitions, Some(3));
        assert_eq!(orders.replication_factor, Some(2));
        let expected_id = (version >= 7).then(|| broker.topic_id("orders").unwrap());
        assert_eq!(orders.topic_id, expected_id);
        let configs = orders.configs.as_ref().unwrap();
        assert_eq!(configs.len(), 1);
        assert_eq!(configs[0].name, "cleanup.policy");
        assert_eq!(configs[0].value.as_deref(), Some("compact"));
        assert!(!configs[0].is_default);

        let validated = admin
            .create_topics(
                [NewTopic::new("dry", 4, 1).unwrap()],
                CreateTopicsOptions::default().validate_only(true),
            )
            .await
            .unwrap();
        let dry = validated["dry"].as_ref().unwrap();
        assert_eq!(dry.num_partitions, Some(4));
        assert_eq!(dry.topic_id, None);
        assert!(broker.topic_id("dry").is_none());
        assert!(
            broker
                .requests()
                .iter()
                .filter(|r| r.api_key == ApiKey::CreateTopics)
                .all(|r| r.api_version == version)
        );
    }
}

/// Creating an existing topic reports `TOPIC_ALREADY_EXISTS` for that topic
/// only.
#[tokio::test]
async fn an_existing_topic_is_a_typed_per_item_error() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("existing", 1);
    let (_client, admin) = shared(&broker).await;

    let results = admin
        .create_topics(
            [
                NewTopic::new("existing", 1, 1).unwrap(),
                NewTopic::new("fresh", 1, 1).unwrap(),
            ],
            CreateTopicsOptions::default(),
        )
        .await
        .unwrap();
    assert!(
        is_code(&results["existing"], ErrorCode::TopicAlreadyExists),
        "got {:?}",
        results["existing"]
    );
    assert!(results["fresh"].is_ok());
}

/// One partition without a leader fails alone in `list_offsets`.
#[tokio::test]
async fn one_unroutable_partition_does_not_fail_the_others() {
    let broker = FakeBroker::start_cluster(2).await.unwrap();
    broker.create_topic("t", 3);
    broker.with_state(|s| s.topics.get_mut("t").unwrap().partitions[1].leader = -1);
    let (_client, admin) = shared(&broker).await;

    let results = admin
        .list_offsets(
            (0..3).map(|p| (TopicPartition::new("t", p), OffsetSpec::Latest)),
            ListOffsetsOptions::default().timeout(Duration::from_secs(1)),
        )
        .await
        .unwrap();
    assert!(results[&TopicPartition::new("t", 0)].is_ok());
    assert!(results[&TopicPartition::new("t", 2)].is_ok());
    assert!(
        is_code(
            &results[&TopicPartition::new("t", 1)],
            ErrorCode::LeaderNotAvailable
        ),
        "got {:?}",
        results[&TopicPartition::new("t", 1)]
    );
}

/// A broker that rejects every SASL handshake with
/// `UNSUPPORTED_SASL_MECHANISM`. Returns its address.
async fn sasl_rejecting_broker() -> SocketAddr {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut len = [0u8; 4];
                if stream.read_exact(&mut len).await.is_err() {
                    return;
                }
                let mut request = vec![0u8; u32::from_be_bytes(len) as usize];
                if stream.read_exact(&mut request).await.is_err() {
                    return;
                }
                // Response header (correlation ID), error code 33, no mechanisms.
                let mut response = Vec::new();
                response.extend_from_slice(&request[4..8]);
                response.extend_from_slice(&33i16.to_be_bytes());
                response.extend_from_slice(&0i32.to_be_bytes());
                let mut frame = (response.len() as u32).to_be_bytes().to_vec();
                frame.extend_from_slice(&response);
                let _ = stream.write_all(&frame).await;
                let _ = stream.flush().await;
            });
        }
    });
    addr
}

/// A SASL rejection at build time is an `Auth` error, not a network error —
/// even when other seed addresses fail with network errors.
#[tokio::test]
async fn a_sasl_rejection_at_build_is_an_auth_error() {
    let rejecting = sasl_rejecting_broker().await;
    // A port nothing listens on: connection refused.
    let refused = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap()
    };

    for bootstrap in [
        rejecting.to_string(),
        format!("{refused},{rejecting},{refused}"),
        format!("{rejecting},{refused}"),
    ] {
        let err = Kafka::builder(bootstrap.clone())
            .security(AuthConfig::sasl_scram_sha256("user", "wrong"))
            .connect()
            .await
            .expect_err("the broker rejects every handshake");
        assert!(
            matches!(err, KrafkaError::Auth { .. }),
            "bootstrap {bootstrap}: a SASL rejection surfaced as {err:?}"
        );
        assert!(!err.is_retriable());
    }
}

/// A bootstrap host that does not resolve is named in the error.
#[tokio::test]
async fn an_unresolvable_bootstrap_host_is_named() {
    let err = krafka::Kafka::builder("no-such-broker.invalid:9092")
        .connect()
        .await
        .expect_err("the host does not resolve");
    assert!(
        err.to_string().contains("no-such-broker.invalid"),
        "the error does not name the host: {err}"
    );
}

#[tokio::test]
async fn controller_removal_requires_negotiation_and_never_replays_a_lost_reply() {
    use krafka::admin::UnregisterControllerOptions;
    for supported in [false, true] {
        let broker = FakeBroker::start().await.unwrap();
        if !supported {
            broker.set_node_api_versions(0, ApiKey::UnregisterController, None);
        }
        let (_client, admin) = shared(&broker).await;
        broker.on(ApiKey::UnregisterController, |_| Control::Disconnect);
        let options = UnregisterControllerOptions::default().timeout(Duration::from_secs(2));
        assert!(
            admin
                .unregister_controller(-1, options.clone())
                .await
                .is_err()
        );
        let reply = admin.unregister_controller(2, options).await;
        assert!(reply.is_err());
        assert_eq!(
            broker.request_count(ApiKey::UnregisterController),
            usize::from(supported)
        );
    }
}

const VOTER_DIR: [u8; 16] = [7; 16];

fn voter_endpoint() -> Vec<krafka::admin::QuorumListener> {
    vec![krafka::admin::QuorumListener::new("CONTROLLER", "c3", 9093)]
}

fn add_options() -> krafka::admin::AddRaftVoterOptions {
    krafka::admin::AddRaftVoterOptions::default().timeout(Duration::from_secs(2))
}

fn remove_options() -> krafka::admin::RemoveRaftVoterOptions {
    krafka::admin::RemoveRaftVoterOptions::default().timeout(Duration::from_secs(2))
}

fn voter_requests(broker: &FakeBroker) -> usize {
    broker.request_count(ApiKey::AddRaftVoter) + broker.request_count(ApiKey::RemoveRaftVoter)
}

/// Every invalid voter argument, and a broker with no supported version,
/// fail before anything reaches the wire.
#[tokio::test]
async fn voter_changes_validate_and_negotiate_before_sending() {
    use krafka::admin::QuorumListener;
    let broker = FakeBroker::start().await.unwrap();
    let (_client, admin) = shared(&broker).await;

    let invalid: Vec<(i32, [u8; 16], Vec<QuorumListener>)> = vec![
        (-1, VOTER_DIR, voter_endpoint()),
        (3, [0; 16], voter_endpoint()),
        (3, VOTER_DIR, vec![]),
        (3, VOTER_DIR, vec![QuorumListener::new("", "c3", 9093)]),
        (
            3,
            VOTER_DIR,
            vec![QuorumListener::new("CONTROLLER", "", 9093)],
        ),
        (
            3,
            VOTER_DIR,
            vec![QuorumListener::new("CONTROLLER", "c3", 0)],
        ),
        (
            3,
            VOTER_DIR,
            vec![
                QuorumListener::new("CONTROLLER", "c3", 9093),
                QuorumListener::new("CONTROLLER", "c3b", 9094),
            ],
        ),
    ];
    for (voter_id, directory_id, listeners) in invalid {
        let err = admin
            .add_raft_voter(voter_id, directory_id, listeners, add_options())
            .await
            .unwrap_err();
        assert!(matches!(err, KrafkaError::Config { .. }), "{err:?}");
    }
    for (voter_id, directory_id) in [(-1, VOTER_DIR), (3, [0; 16])] {
        let err = admin
            .remove_raft_voter(voter_id, directory_id, remove_options())
            .await
            .unwrap_err();
        assert!(matches!(err, KrafkaError::Config { .. }), "{err:?}");
    }
    assert_eq!(voter_requests(&broker), 0);

    // A broker advertising only versions newer than the client speaks.
    let broker = FakeBroker::start().await.unwrap();
    broker.set_api_versions(ApiKey::AddRaftVoter, 2, 2);
    broker.set_api_versions(ApiKey::RemoveRaftVoter, 1, 1);
    let (_client, admin) = shared(&broker).await;
    let add = admin
        .add_raft_voter(3, VOTER_DIR, voter_endpoint(), add_options())
        .await
        .unwrap_err();
    let remove = admin
        .remove_raft_voter(3, VOTER_DIR, remove_options())
        .await
        .unwrap_err();
    for err in [add, remove] {
        assert_eq!(
            err.protocol_error_kind(),
            Some(krafka::error::ProtocolErrorKind::UnknownApiVersion),
            "{err:?}"
        );
    }
    assert_eq!(voter_requests(&broker), 0);
}

/// A valid add and remove change the controller's voter set, on v0 and v1,
/// and a cluster ID guard naming another cluster changes nothing.
#[tokio::test]
async fn voter_changes_reach_the_voter_set() {
    for add_version in [0, 1] {
        let broker = FakeBroker::start().await.unwrap();
        broker.set_api_versions(ApiKey::AddRaftVoter, add_version, add_version);
        let (_client, admin) = shared(&broker).await;

        let wrong_cluster = admin
            .add_raft_voter(
                3,
                VOTER_DIR,
                voter_endpoint(),
                add_options().cluster_id("another-cluster".into()),
            )
            .await;
        assert!(is_code(&wrong_cluster, ErrorCode::InconsistentClusterId));
        assert!(broker.raft_voters().is_empty());

        let cluster_id = broker.with_state(|s| s.cluster_id.clone());
        admin
            .add_raft_voter(
                3,
                VOTER_DIR,
                voter_endpoint(),
                add_options().cluster_id(cluster_id),
            )
            .await
            .unwrap();
        assert_eq!(broker.raft_voters(), vec![(3, VOTER_DIR)]);

        let wrong_directory = admin.remove_raft_voter(3, [8; 16], remove_options()).await;
        assert!(is_code(&wrong_directory, ErrorCode::VoterNotFound));
        admin
            .remove_raft_voter(3, VOTER_DIR, remove_options())
            .await
            .unwrap();
        assert!(broker.raft_voters().is_empty());
        assert!(
            broker
                .requests()
                .iter()
                .filter(|r| r.api_key == ApiKey::AddRaftVoter)
                .all(|r| r.api_version == add_version)
        );
    }
}

/// A voter change applied and then unanswered fails after one request: the
/// change happened, so a re-send would report `DUPLICATE_VOTER` or
/// `VOTER_NOT_FOUND` for a change that succeeded.
#[tokio::test]
async fn an_applied_voter_change_with_a_lost_reply_is_not_resent() {
    let broker = FakeBroker::start().await.unwrap();
    let (_client, admin) = shared(&broker).await;

    broker.on_once(ApiKey::AddRaftVoter, |_| {
        Control::ApplyThen(Box::new(Control::Disconnect))
    });
    let add = admin
        .add_raft_voter(3, VOTER_DIR, voter_endpoint(), add_options())
        .await;
    assert!(matches!(add, Err(KrafkaError::Network(_))), "{add:?}");
    assert_eq!(broker.request_count(ApiKey::AddRaftVoter), 1);
    assert_eq!(broker.raft_voters(), vec![(3, VOTER_DIR)]);

    broker.on_once(ApiKey::RemoveRaftVoter, |_| {
        Control::ApplyThen(Box::new(Control::Silence))
    });
    let remove = admin
        .remove_raft_voter(
            3,
            VOTER_DIR,
            krafka::admin::RemoveRaftVoterOptions::default().timeout(Duration::from_millis(500)),
        )
        .await;
    assert!(
        matches!(
            remove,
            Err(KrafkaError::Timeout { .. } | KrafkaError::Network(_))
        ),
        "{remove:?}"
    );
    assert_eq!(broker.request_count(ApiKey::RemoveRaftVoter), 1);
    assert!(broker.raft_voters().is_empty());
}

/// "Not applied" answers are retried within the deadline; answers that
/// decide the outcome, or leave it unknown, are returned after one request.
#[tokio::test]
async fn voter_change_answers_are_classified_per_code() {
    let broker = FakeBroker::start().await.unwrap();
    let (_client, admin) = shared(&broker).await;

    broker.on_once(ApiKey::AddRaftVoter, |_| {
        Control::Error(ErrorCode::NotController)
    });
    admin
        .add_raft_voter(3, VOTER_DIR, voter_endpoint(), add_options())
        .await
        .unwrap();
    assert_eq!(broker.request_count(ApiKey::AddRaftVoter), 2);

    let duplicate = admin
        .add_raft_voter(3, VOTER_DIR, voter_endpoint(), add_options())
        .await;
    assert!(
        is_code(&duplicate, ErrorCode::DuplicateVoter),
        "{duplicate:?}"
    );
    assert_eq!(broker.request_count(ApiKey::AddRaftVoter), 3);

    for code in [ErrorCode::RequestTimedOut, ErrorCode::UnsupportedVersion] {
        broker.clear_requests();
        broker.on_once(ApiKey::RemoveRaftVoter, move |_| Control::Error(code));
        let remove = admin
            .remove_raft_voter(3, VOTER_DIR, remove_options())
            .await;
        assert!(is_code(&remove, code), "{remove:?}");
        assert_eq!(broker.request_count(ApiKey::RemoveRaftVoter), 1);
    }
    assert_eq!(broker.raft_voters(), vec![(3, VOTER_DIR)]);
}

#[tokio::test]
async fn coordinator_pages_route_by_key_and_fall_back_on_v3() {
    for version in [3, 4, 6] {
        let broker = FakeBroker::start_cluster(2).await.unwrap();
        broker.set_api_versions(ApiKey::FindCoordinator, version, version);
        for (group, node) in [("a", 0), ("b", 0), ("c", 1)] {
            broker.set_group_coordinator(group, node);
        }
        let (_client, admin) = shared(&broker).await;
        let results = admin
            .describe_consumer_groups(
                ["a", "b", "a", "c"],
                DescribeConsumerGroupsOptions::default().timeout(Duration::from_secs(3)),
            )
            .await
            .unwrap();
        assert_eq!(results.len(), 3);
        assert!(results.values().all(Result::is_ok), "{results:?}");
        assert_eq!(
            broker.request_count(ApiKey::FindCoordinator),
            if version >= 4 { 1 } else { 3 }
        );
    }
}

#[tokio::test]
async fn metadata_v13_rebootstrap_discovers_the_new_cluster_view() {
    let broker = FakeBroker::start().await.unwrap();
    broker.set_api_versions(ApiKey::Metadata, 12, 13);
    let (client, _) = shared(&broker).await;
    let metadata = krafka::__private::kafka_metadata(&client);
    broker.create_topic("after-reset", 1);
    broker.clear_requests();
    broker.on_once(ApiKey::Metadata, |_| {
        Control::Error(ErrorCode::RebootstrapRequired)
    });
    tokio::time::timeout(Duration::from_secs(3), metadata.force_refresh(None))
        .await
        .unwrap()
        .unwrap();
    assert!(metadata.topic("after-reset").is_some());
    let versions: Vec<_> = broker
        .requests()
        .into_iter()
        .filter(|r| r.api_key == ApiKey::Metadata)
        .map(|r| r.api_version)
        .collect();
    assert_eq!(versions, [13, 13]);
}

#[tokio::test]
async fn coordinator_move_does_not_repeat_the_other_batch() {
    let broker = Arc::new(FakeBroker::start_cluster(2).await.unwrap());
    broker.set_api_versions(ApiKey::FindCoordinator, 4, 6);
    broker.set_group_coordinator("moves", 0);
    broker.set_group_coordinator("stays", 1);
    let (_client, admin) = shared(&broker).await;
    let cluster = Arc::downgrade(&broker);
    broker.on(ApiKey::DescribeGroups, move |request| {
        if request.node_id == 0 {
            cluster.upgrade().unwrap().set_group_coordinator("moves", 1);
            Control::Error(ErrorCode::NotCoordinator)
        } else {
            Control::Pass
        }
    });
    let results = admin
        .describe_consumer_groups(
            ["moves", "stays"],
            DescribeConsumerGroupsOptions::default().timeout(Duration::from_secs(3)),
        )
        .await
        .unwrap();
    assert_eq!(results.len(), 2);
    assert!(results.values().all(Result::is_ok), "{results:?}");
    assert_eq!(broker.request_count(ApiKey::FindCoordinator), 2);
    assert_eq!(broker.request_count(ApiKey::DescribeGroups), 3);
}

/// DescribeCluster names the cluster, its controller and every broker at each
/// version, and reports authorized operations only when asked.
#[tokio::test]
async fn describe_cluster_names_the_controller_and_every_broker() {
    let broker = FakeBroker::start_cluster(3).await.unwrap();
    broker.set_controller(2);
    let (_client, admin) = shared(&broker).await;
    for max in 0..=2 {
        broker.set_api_versions(ApiKey::DescribeCluster, 0, max);
        let cluster = admin
            .describe_cluster(DescribeClusterOptions::default())
            .await
            .unwrap();
        assert_eq!(cluster.cluster_id, "krafka-fake-cluster", "v{max}");
        assert_eq!(cluster.controller_id, 2, "v{max}");
        let mut ids: Vec<i32> = cluster.brokers.iter().map(|b| b.id).collect();
        ids.sort_unstable();
        assert_eq!(ids, [0, 1, 2], "v{max}");
        assert!(cluster.brokers.iter().all(|b| !b.is_fenced), "v{max}");
        assert_eq!(cluster.authorized_operations, None, "v{max}");
    }
    let cluster = admin
        .describe_cluster(DescribeClusterOptions::default().include_authorized_operations(true))
        .await
        .unwrap();
    let ops = cluster.authorized_operations.expect("requested");
    assert!(ops.contains(AclOperation::Describe));
    assert!(
        !ops.contains(AclOperation::All),
        "reserved codes are never members"
    );
}

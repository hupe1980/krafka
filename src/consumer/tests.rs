#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::atomic::AtomicUsize;

use super::state::CompletedFetch;
use super::*;

fn test_consumer() -> Consumer {
    let config = ConsumerConfig::default();
    let pool = Arc::new(ConnectionPool::new(
        crate::network::ConnectionConfig::default(),
    ));
    let metadata = Arc::new(
        ClusterMetadata::new(
            vec!["127.0.0.1:9092".to_string()],
            pool.clone(),
            Duration::from_secs(300),
        )
        .with_topic_cache_ttl_disabled(),
    );
    let metrics = Arc::new(ConsumerRecorder::default());
    let metrics_source = MetricsSource::consumer(&Kafka::detached(), Arc::clone(&metrics));
    Consumer {
        config: Arc::new(config),
        pending: tokio::sync::Mutex::default(),
        metadata,
        pool,
        state: Arc::new(SyncMutex::new(SubscriptionState::default())),
        commit_gate: Arc::new(tokio::sync::Mutex::new(())),
        closed: Arc::new(AtomicBool::new(false)),
        wakeup_flag: AtomicBool::new(false),
        wakeup_notify: tokio::sync::Notify::new(),
        fetch_changed: tokio::sync::Notify::new(),
        group_coordinator: None,
        metrics,
        metrics_source,
        telemetry: Telemetry::disabled(),
        rebalance_listener: Arc::new(NoOpRebalanceListener),
        interceptor: Arc::new(crate::interceptor::NoOpConsumerInterceptor),
        key_deserializer: None,
        value_deserializer: None,
    }
}

/// Assign `orders-0` at position 0 with `count` records buffered.
fn buffer_records(consumer: &Consumer, count: i64) {
    let mut state = consumer.state.lock();
    let key = ("orders".to_string(), 0);
    state.add_partitions([key.clone()]);
    state.seek(&key, 0).unwrap();
    let target = state.fetch_targets(Instant::now()).remove(0);
    let records = (0..count)
        .map(|o| ConsumerRecord::new("orders", 0, o, None, Some(Bytes::from(vec![o as u8]))))
        .collect();
    assert!(state.install_fetch(
        &target,
        CompletedFetch {
            records,
            next_offset: count,
            next_epoch: None,
            undecoded: None,
        },
    ));
}

fn position(consumer: &Consumer) -> Option<Offset> {
    consumer
        .state
        .lock()
        .partition(&("orders".to_string(), 0))
        .and_then(|r| r.position)
}

#[test]
fn the_consumer_is_send_and_sync_and_its_stream_is_send() {
    fn assert_send_sync<T: Send + Sync>() {}
    fn assert_send<T: Send>() {}
    assert_send_sync::<Consumer>();
    assert_send::<ConsumerStream<'_>>();
}

#[tokio::test]
async fn deliver_advances_the_position_past_what_it_returns() {
    let consumer = test_consumer();
    buffer_records(&consumer, 10);
    let records = consumer.deliver(4).unwrap();
    assert_eq!(
        records.iter().map(|r| r.offset).collect::<Vec<_>>(),
        vec![0, 1, 2, 3]
    );
    assert_eq!(position(&consumer), Some(4));
    assert_eq!(consumer.metrics.buffered_records.get(), 6);
}

/// Fails on the value of the record at `fail_at`; uppercases nothing,
/// prefixes every other value with `d:`.
struct FailAt {
    fail_at: u8,
    calls: Arc<AtomicUsize>,
}

impl crate::serdes::Deserializer for FailAt {
    fn deserialize(
        &self,
        topic: &str,
        _headers: &crate::Headers,
        payload: Bytes,
        _is_key: bool,
    ) -> Result<Bytes> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if payload.first() == Some(&self.fail_at) {
            Err(KrafkaError::serialization(format!("bad record in {topic}")))
        } else {
            let mut out = b"d:".to_vec();
            out.extend_from_slice(&payload);
            Ok(Bytes::from(out))
        }
    }
}

/// A deserializer failure hands out the records before the failing one,
/// leaves the position at the failing record, and reports the failure on the
/// next call without double-decoding anything.
#[tokio::test]
async fn a_deserializer_failure_returns_the_records_before_it() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut consumer = test_consumer();
    consumer.value_deserializer = Some(Arc::new(FailAt {
        fail_at: 4,
        calls: calls.clone(),
    }));
    buffer_records(&consumer, 10);

    let first = consumer.deliver(10).unwrap();
    assert_eq!(
        first.iter().map(|r| r.offset).collect::<Vec<_>>(),
        vec![0, 1, 2, 3]
    );
    assert!(
        first
            .iter()
            .all(|r| r.value.as_deref().unwrap().starts_with(b"d:"))
    );
    assert_eq!(position(&consumer), Some(4));

    let error = consumer.deliver(10).unwrap_err();
    assert!(
        matches!(error, KrafkaError::RecordDeserialization { .. }),
        "{error:?}"
    );
    assert_eq!(position(&consumer), Some(4));

    consumer.seek("orders", 0, 5).await.unwrap();
    assert_eq!(
        consumer.state.lock().buffered_count(),
        0,
        "a seek drops the buffer"
    );
}

#[tokio::test]
async fn seek_on_an_unassigned_partition_is_rejected() {
    let consumer = test_consumer();
    assert!(consumer.seek("orders", 0, 7).await.is_err());
    assert!(consumer.seek_to_beginning("orders", 0).await.is_err());
    assert!(consumer.seek_to_end("orders", 0).await.is_err());
    let many = [(TopicPartition::new("orders", 0), 3)];
    assert!(consumer.seek_many(many).await.is_err());
    assert!(consumer.seek_to_timestamp("orders", 0, 0).await.is_err());
    assert!(consumer.state.lock().assigned_keys().is_empty());
}

#[tokio::test]
async fn recv_returns_none_once_closed() {
    let consumer = test_consumer();
    consumer.closed.store(true, Ordering::SeqCst);
    assert!(consumer.recv().await.unwrap().is_none());
}

#[tokio::test]
async fn close_clears_the_state_and_is_idempotent() {
    let consumer = test_consumer();
    buffer_records(&consumer, 3);
    consumer.state.lock().subscription.insert("orders".into());
    consumer.pause("orders", &[0]).await;
    consumer.close().await.unwrap();
    assert!(consumer.is_closed());
    assert!(consumer.assignment().await.is_empty());
    assert!(consumer.subscription().await.is_empty());
    assert_eq!(consumer.metrics.buffered_records.get(), 0);
    assert_eq!(consumer.metrics.paused_partitions.get(), 0);
    consumer.close().await.unwrap();
}

#[tokio::test]
async fn unsubscribe_clears_the_state_and_is_idempotent() {
    let consumer = test_consumer();
    buffer_records(&consumer, 3);
    consumer.unsubscribe().await.unwrap();
    assert!(!consumer.is_closed());
    assert!(consumer.assignment().await.is_empty());
    assert_eq!(consumer.metrics.assigned_partitions.get(), 0);
    consumer.unsubscribe().await.unwrap();
}

#[test]
fn a_benign_close_commit_error_yields_to_the_leave_result() {
    let rebalance = || {
        Err(KrafkaError::broker(
            crate::error::ErrorCode::RebalanceInProgress,
            "rebalance",
        ))
    };
    assert!(Consumer::select_close_result(rebalance(), Ok(())).is_ok());
    let leave =
        Consumer::select_close_result(rebalance(), Err(KrafkaError::illegal_state("leave")));
    assert!(leave.unwrap_err().to_string().contains("leave"));
    let commit = Consumer::select_close_result(
        Err(KrafkaError::illegal_state("commit")),
        Err(KrafkaError::illegal_state("leave")),
    );
    assert!(commit.unwrap_err().to_string().contains("commit"));
}

/// A pattern evaluation that read the subscription before a subscribe call
/// replaced it must not install its stale matched set over the new one.
#[tokio::test]
async fn a_stale_pattern_evaluation_does_not_overwrite_a_newer_subscribe() {
    let consumer = test_consumer();
    let stale = consumer
        .state
        .lock()
        .begin_subscription(SubscriptionKind::ClientPattern(
            crate::consumer::TopicPattern::new("pat-.*").unwrap(),
        ));
    {
        // A concurrent `subscribe(["x"])` wins the race.
        let mut state = consumer.state.lock();
        state.begin_subscription(SubscriptionKind::Names);
        state.subscription = ["x".to_string()].into_iter().collect();
    }

    let applied = consumer
        .apply_topic_subscription_at(vec!["pat-a".to_string()], None, Some(stale))
        .await
        .unwrap();

    assert!(!applied, "a stale evaluation was applied");
    let state = consumer.state.lock();
    assert_eq!(state.kind, SubscriptionKind::Names);
    assert_eq!(
        state.subscription.iter().cloned().collect::<Vec<_>>(),
        vec!["x".to_string()]
    );
}

#[tokio::test]
async fn typed_fields_preserve_headers_metadata_and_nulls() {
    struct Key;
    impl crate::serdes::TypedDeserializer for Key {
        type Output = u8;
        async fn deserialize(
            &self,
            topic: &str,
            headers: &crate::Headers,
            bytes: Bytes,
            is_key: bool,
        ) -> Result<u8> {
            assert!(is_key);
            assert_eq!(topic, "orders");
            assert_eq!(headers.len(), 2);
            Ok(bytes[0])
        }
    }

    let consumer = test_consumer();
    buffer_records(&consumer, 2);
    {
        let delivery = consumer.state.lock().take_delivery(2).unwrap();
        let mut guard = DeliveryGuard::new(&consumer.state, delivery);
        let r = &mut guard.records_mut()[0];
        r.key = Some(Bytes::from_static(&[42]));
        r.value = None;
        r.headers.append("id", None);
        r.headers.append("id", Some(Bytes::from_static(b"v")));
        r.timestamp = 123;
        r.leader_epoch = Some(8);
    }
    let typed = consumer.typed(Key, |v: Bytes| Ok(v[0] + 1));
    let batch = typed.poll(Duration::ZERO).await.unwrap();
    assert_eq!(batch.len(), 2);
    let r = &batch[0];
    assert!(r.is_tombstone());
    assert_eq!(
        (r.key, r.timestamp, r.leader_epoch),
        (Some(42), 123, Some(8))
    );
    assert_eq!(
        r.headers.get_all("id").collect::<Vec<_>>(),
        vec![None, Some(&Bytes::from_static(b"v"))]
    );
    assert_eq!((batch[1].key, batch[1].value), (None, Some(2)));
    assert_eq!(position(&typed.into_inner()), Some(2));
}

#[tokio::test]
async fn typed_retry_replays_original_bytes_and_counts_only_delivered_records() {
    let mut consumer = test_consumer();
    consumer.value_deserializer = Some(Arc::new(FailAt {
        fail_at: 99,
        calls: Arc::default(),
    }));
    buffer_records(&consumer, 3);
    let cold = AtomicBool::new(true);
    let typed = consumer.typed(Ok, |v: Bytes| {
        assert_eq!(&v[..2], b"d:");
        assert_eq!(v.len(), 3);
        if v[2] == 1 && cold.load(Ordering::Relaxed) {
            return Err(KrafkaError::timeout("schema lookup"));
        }
        Ok(v[2])
    });
    let batch = typed.poll(Duration::ZERO).await.unwrap();
    assert_eq!(batch.len(), 1);
    assert_eq!(batch[0].value, Some(0));
    let error = typed.recv().await.unwrap_err();
    assert_eq!(
        typed.consumer().metrics().consumer.decoding,
        Default::default()
    );
    assert!(error.is_retriable());
    assert!(
        matches!(error, KrafkaError::RecordDeserialization {topic, partition:0, offset:1, part:"value",source} if topic=="orders" && matches!(*source,KrafkaError::Timeout{..}))
    );
    assert_eq!(position(typed.consumer()), Some(1));
    assert_eq!(typed.consumer().metrics.records_received.get(), 1);
    cold.store(false, Ordering::Relaxed);
    assert_eq!(typed.recv().await.unwrap().unwrap().value, Some(1));
    assert_eq!(typed.recv().await.unwrap().unwrap().value, Some(2));
    assert_eq!(position(typed.consumer()), Some(3));
}

struct PausedDecode(Arc<tokio::sync::Notify>);

impl crate::serdes::TypedDeserializer for PausedDecode {
    type Output = Bytes;
    async fn deserialize(
        &self,
        _: &str,
        _: &crate::Headers,
        bytes: Bytes,
        _: bool,
    ) -> Result<Bytes> {
        self.0.notified().await;
        Ok(bytes)
    }
}

#[tokio::test(start_paused = true)]
async fn typed_wakeup_restores_bytes_and_close_interrupts_lookup() {
    let consumer = test_consumer();
    buffer_records(&consumer, 2);
    let ready = Arc::new(tokio::sync::Notify::new());
    let typed = consumer.typed(Ok, PausedDecode(ready.clone()));
    let mut call = Box::pin(typed.recv());
    fn assert_send(_: &impl Send) {}
    assert_send(&call);
    assert!(futures::poll!(&mut call).is_pending());
    tokio::time::advance(Duration::from_millis(45)).await;
    let busy = typed.consumer().metrics().consumer;
    assert_eq!(busy.decoding.active, 1);
    assert_eq!(busy.decoding.busy_for, Duration::from_millis(45));
    assert_eq!(busy.fetching.active, 0);
    typed.consumer().wakeup();
    assert!(matches!(
        futures::poll!(&mut call),
        std::task::Poll::Ready(Err(KrafkaError::Wakeup))
    ));
    assert_eq!(position(typed.consumer()), Some(0));
    assert_eq!(
        typed.consumer().metrics().consumer.decoding,
        Default::default()
    );
    ready.notify_one();
    assert_eq!(typed.recv().await.unwrap().unwrap().value.unwrap()[0], 0);
    let mut call = Box::pin(typed.recv());
    assert!(futures::poll!(&mut call).is_pending());
    typed.consumer().close().await.unwrap();
    assert!(matches!(
        futures::poll!(&mut call),
        std::task::Poll::Ready(Ok(None))
    ));
    assert_eq!(
        typed.consumer().metrics().consumer.decoding,
        Default::default()
    );
}

#[tokio::test]
async fn typed_seek_discards_a_stale_decode() {
    let consumer = test_consumer();
    buffer_records(&consumer, 1);
    let value = Bytes::from(vec![99]);
    {
        let mut state = consumer.state.lock();
        let other = ("orders".to_string(), 1);
        state.add_partitions([other.clone()]);
        state.seek(&other, 0).unwrap();
        let target = state.fetch_targets(Instant::now()).remove(0);
        let record = ConsumerRecord::new("orders", 1, 0, None, Some(value.clone()));
        assert!(state.install_fetch(
            &target,
            CompletedFetch {
                records: [record].into(),
                next_offset: 1,
                next_epoch: None,
                undecoded: None,
            }
        ));
    }
    let ready = Arc::new(tokio::sync::Notify::new());
    let typed = consumer.typed(Ok, PausedDecode(ready.clone()));
    let mut call = Box::pin(typed.deliver(2));
    assert!(futures::poll!(&mut call).is_pending());
    typed.consumer().seek("orders", 0, 42).await.unwrap();
    ready.notify_one();
    assert!(futures::poll!(&mut call).is_pending());
    ready.notify_one();
    assert!(call.await.unwrap().is_empty());
    assert_eq!(position(typed.consumer()), Some(42));
    assert_eq!(typed.consumer().metrics.records_received.get(), 0);
    // Never zip the second partition's metadata with the stale value.
    assert_eq!(typed.consumer().position("orders", 1).await, Some(0));
    ready.notify_one();
    let remaining = typed.recv().await.unwrap().unwrap();
    assert_eq!((remaining.partition, remaining.offset), (1, 0));
    let payload = remaining.value.unwrap();
    assert_eq!(payload, value);
    assert_eq!(
        payload.as_ptr(),
        value.as_ptr(),
        "identity must share bytes"
    );
}

#[tokio::test]
async fn typed_identity_preserves_all_500_payload_views() {
    let c = test_consumer();
    buffer_records(&c, 500);
    let original = {
        let delivery = c.state.lock().take_delivery(500).unwrap();
        let mut guard = DeliveryGuard::new(&c.state, delivery);
        guard
            .records_mut()
            .iter()
            .map(|r| r.value.clone().unwrap())
            .collect::<Vec<_>>()
    };
    let batch = c.typed(Ok, Ok).poll(Duration::ZERO).await.unwrap();
    assert_eq!(batch.len(), 500);
    for (record, expected) in batch.iter().zip(original) {
        let actual = record.value.as_ref().unwrap();
        assert_eq!(*actual, expected);
        assert_eq!(actual.as_ptr(), expected.as_ptr());
    }
}

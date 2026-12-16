//! Per-partition concurrent processing that commits only finished records,
//! with a revocation while a record is still being processed.
//!
//! Run with `cargo run --example concurrent --features test-broker`.
mod pipeline;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use krafka::consumer::AutoOffsetReset;
use krafka::error::ErrorCode;
use krafka::testing::{ApiKey, Control, FakeBroker};
use krafka::{Kafka, Record};
use tokio::sync::{Notify, oneshot};

const GROUP: &str = "orders-service";

#[tokio::main]
async fn main() -> krafka::Result<()> {
    let broker = FakeBroker::start().await?;
    broker.create_topic("orders", 2);
    let kafka = Kafka::builder(broker.bootstrap_servers()).connect().await?;
    let producer = kafka.producer().build().await?;
    for partition in 0..2 {
        for i in 0..10 {
            let _ = producer
                .send(Record::new("orders", format!("order-{i}")).partition(partition))
                .await?;
        }
    }
    producer.close().await?;

    let consumer = Arc::new(
        kafka
            .consumer(GROUP)
            .auto_offset_reset(AutoOffsetReset::Earliest)
            .enable_auto_commit(false)
            .heartbeat_interval(Duration::from_millis(100))
            .build()
            .await?,
    );
    consumer.subscribe(["orders"]).await?;

    // Order 4 of partition 0 is slow the first time it is processed.
    let slow = Arc::new(Notify::new());
    let first_attempt = Arc::new(AtomicBool::new(true));
    let processed = Arc::new(AtomicUsize::new(0));
    let handle = {
        let (slow, first_attempt, processed) =
            (slow.clone(), first_attempt.clone(), processed.clone());
        move |record: krafka::ConsumerRecord| {
            let (slow, first_attempt, processed) =
                (slow.clone(), first_attempt.clone(), processed.clone());
            async move {
                if (record.partition, record.offset) == (0, 4)
                    && first_attempt.swap(false, Ordering::SeqCst)
                {
                    slow.notified().await;
                }
                processed.fetch_add(1, Ordering::SeqCst);
            }
        }
    };
    let (stop, stopped) = oneshot::channel::<()>();
    let pipeline = tokio::spawn(pipeline::run(
        consumer.clone(),
        Duration::from_millis(100),
        async {
            let _ = stopped.await;
        },
        handle,
    ));

    // Partition 1 commits everything; partition 0 stops before order 4.
    wait_for(&broker, 1, 10).await;
    wait_for(&broker, 0, 4).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        broker.committed_offset(GROUP, "orders", 0),
        Some(4),
        "committed past an unfinished record"
    );
    println!("committed: partition 0 at 4 (order 4 in flight), partition 1 at 10");

    // The coordinator starts a rebalance; the member revokes and rejoins.
    let joins = broker.request_count(ApiKey::JoinGroup);
    broker.on_once(ApiKey::Heartbeat, |_| {
        Control::Error(ErrorCode::RebalanceInProgress)
    });
    while broker.request_count(ApiKey::JoinGroup) == joins {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // The slow record finishes after the revocation: its completion is
    // refused, and the redelivered copy is processed and committed.
    slow.notify_one();
    wait_for(&broker, 0, 10).await;
    println!("committed: partition 0 at 10 after redelivery");

    let _ = stop.send(());
    match pipeline.await {
        Ok(result) => result?,
        Err(task) => std::panic::resume_unwind(task.into_panic()),
    }
    consumer.close().await?;
    let processed = processed.load(Ordering::SeqCst);
    assert!(
        processed > 20,
        "order 4 and its successors were processed again"
    );
    println!("processed {processed} records for 20 orders: at-least-once across the revocation");
    Ok(())
}

async fn wait_for(broker: &FakeBroker, partition: i32, offset: i64) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while broker.committed_offset(GROUP, "orders", partition) != Some(offset) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "partition {partition} never committed {offset}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

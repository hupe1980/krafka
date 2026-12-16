//! Run with `cargo run --example recovery --features test-broker`.
//! All faults are local. Only this decoder's known invalid format may be skipped.
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use krafka::error::ErrorCode;
use krafka::testing::{ApiKey, Control, FakeBroker};
use krafka::{Kafka, KrafkaError, Record};

#[tokio::main]
async fn main() -> krafka::Result<()> {
    let broker = FakeBroker::start().await?;
    broker.create_topic("events", 1);
    let kafka = Kafka::builder(broker.bootstrap_servers())
        .request_timeout(Duration::from_secs(1))
        .connect_timeout(Duration::from_secs(1))
        .connect()
        .await?;
    let producer = kafka
        .producer()
        .delivery_timeout(Duration::from_millis(1500))
        .build()
        .await?;
    for value in ["1", "invalid", "2"] {
        let _ = producer.send(Record::new("events", value)).await?;
    }

    let consumer = kafka.consumer_without_group().build().await?;
    consumer.assign("events", vec![0]).await?;
    consumer.seek("events", 0, 0).await?;
    let cold = AtomicBool::new(true);
    let events = consumer.typed(krafka::serdes::Raw, move |bytes: Bytes| {
        if cold.swap(false, Ordering::Relaxed) {
            return Err(KrafkaError::timeout("schema lookup"));
        }
        // Serialization means malformed input only in this particular decoder.
        std::str::from_utf8(&bytes)
            .ok()
            .and_then(|s| s.parse::<u32>().ok())
            .ok_or_else(|| KrafkaError::serialization("expected an unsigned integer"))
    });
    let mut retries = 0;
    let mut accepted = Vec::new();
    let mut skipped = Vec::new();
    while accepted.len() < 2 {
        match tokio::time::timeout(Duration::from_secs(5), events.recv()).await? {
            Ok(Some(record)) => {
                retries = 0;
                accepted.push((record.offset, record.value));
            }
            Ok(None) => break,
            Err(error) if error.is_retriable() && retries < 3 => {
                tokio::time::sleep(Duration::from_millis(25 << retries)).await;
                retries += 1;
            }
            Err(KrafkaError::RecordDeserialization {
                topic,
                partition,
                offset,
                source,
                ..
            }) if matches!(*source, KrafkaError::Serialization { .. }) => {
                // Explicit loss policy for this demo. In production confirm
                // quarantine before seeking if the record must be retained.
                assert_eq!(offset, 1, "only the malformed record may be skipped");
                skipped.push(offset);
                events
                    .consumer()
                    .seek(&topic, partition, offset + 1)
                    .await?;
                retries = 0;
            }
            Err(error) => return Err(error),
        }
    }
    assert_eq!(accepted, [(0, Some(1)), (2, Some(2))]);
    assert_eq!(skipped, [1]);
    events.consumer().close().await?;
    println!("Retried offset 0, skipped only offset 1 and delivered offset 2");

    // Lose the answer after append on every internal retry.
    broker.on(ApiKey::Produce, |_| {
        Control::ApplyThen(Box::new(Control::Error(
            ErrorCode::NotEnoughReplicasAfterAppend,
        )))
    });
    let result = producer.send(Record::new("events", "3")).await;
    broker.clear_faults();
    match result {
        Err(KrafkaError::DeliveryTimeout {
            possibly_written: true,
            ..
        }) => {
            // Reconcile against a durable ID in a real system. The fake log
            // lets this example verify the outcome without a second send.
            assert_eq!(broker.all_records("events")?.len(), 4);
            println!("Timed out after append. Confirmed one copy without replay");
        }
        Err(error) => return Err(error),
        Ok(_) => return Err(KrafkaError::config("expected an ambiguous send")),
    }
    producer.close().await?;

    let txn = kafka.producer().build_transactional("recovery").await?;
    txn.begin()?;
    let _ = txn.send(Record::new("events", "4")).await?;
    broker.on_once(ApiKey::Produce, |_| {
        Control::Error(ErrorCode::InvalidRecord)
    });
    let failed = txn.enqueue(Record::new("events", "bad")).await?;
    // A caller can drop the handle. Commit must still report the failure.
    drop(failed);
    match txn.commit().await {
        Err(error) if error.requires_abort() => txn.abort().await?,
        Err(error) => return Err(error),
        Ok(()) => return Err(KrafkaError::config("expected abort-required commit")),
    }
    assert_eq!(broker.committed_records("events")?.len(), 4);
    println!("Aborted the failed transaction. Its records remain invisible");
    txn.close().await
}

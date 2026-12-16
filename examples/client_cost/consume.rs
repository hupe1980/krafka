//! Replay an identical log through each consumer path.
use super::{Case, Kafka, Meter, TOPIC};
use bytes::Bytes;
use krafka::{
    Headers, Result,
    serdes::{Deserializer, TypedDeserializer},
};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::Notify;

struct Transform(bool);
impl Deserializer for Transform {
    fn deserialize(&self, _: &str, _: &Headers, value: Bytes, _: bool) -> Result<Bytes> {
        Ok(if self.0 {
            Bytes::copy_from_slice(&value)
        } else {
            value
        })
    }
}

struct Lookup {
    once: AtomicBool,
    entered: Notify,
}
impl TypedDeserializer for &Lookup {
    type Output = Bytes;
    async fn deserialize(&self, _: &str, _: &Headers, value: Bytes, _: bool) -> Result<Bytes> {
        if self.once.swap(false, Ordering::Relaxed) {
            self.entered.notify_one();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok(value)
    }
}

pub(super) async fn measure(kafka: &Kafka, c: Case) -> Value {
    let mut report = json!({});
    let mut expected = Vec::with_capacity(c.count);
    for mode in [
        "poll", "recv", "identity", "copy", "typed", "cold", "cancel", "seek",
    ] {
        let mut builder = kafka
            .consumer_without_group()
            .max_partition_fetch_bytes(16 << 20);
        if matches!(mode, "identity" | "copy") {
            builder = builder.value_deserializer(Transform(mode == "copy"));
        }
        let consumer = builder.build().await.unwrap();
        consumer.assign(TOPIC, vec![0]).await.unwrap();
        consumer.seek(TOPIC, 0, 0).await.unwrap();
        let wait = Duration::from_secs(2);
        // Verify a complete warm pass before timing. The broker separately
        // reconciles every ID against the producer's delivery metadata.
        let mut count = 0;
        while count < c.count {
            for r in consumer.poll(wait).await.unwrap() {
                let value = r.value.unwrap();
                assert_eq!(r.offset, count as i64);
                if mode == "poll" {
                    let i = u32::from_le_bytes(value[..4].try_into().unwrap()) as usize;
                    expected.push(c.payload(i));
                }
                assert!(expected[count] == value);
                count += 1;
            }
        }
        consumer.seek(TOPIC, 0, 0).await.unwrap();
        let lookup = Lookup {
            once: AtomicBool::new(matches!(mode, "cold" | "cancel" | "seek")),
            entered: Notify::new(),
        };
        let typed = consumer.typed(krafka::serdes::Raw, &lookup);
        let meter = Meter::start();
        let mut retained = None;
        if matches!(mode, "cancel" | "seek") {
            let during = {
                let pending = typed.poll(wait);
                tokio::pin!(pending);
                tokio::select! {
                    _=lookup.entered.notified()=>meter.retained(),
                    _=&mut pending=>panic!("decoder did not stall"),
                }
            };
            let after = meter.retained();
            assert_eq!(typed.consumer().position(TOPIC, 0).await, Some(0));
            let seek = if mode == "seek" {
                typed.consumer().seek(TOPIC, 0, 0).await.unwrap();
                Some(meter.retained())
            } else {
                None
            };
            retained = Some((during, after, seek));
        }
        let mut n = 0;
        let check = |offset: i64, value: Bytes| {
            let i = usize::try_from(offset).unwrap();
            assert!(value == expected[i]);
            i
        };
        while n < c.count {
            if mode == "recv" {
                let r = typed.consumer().recv().await.unwrap().unwrap();
                assert_eq!(check(r.offset, r.value.unwrap()), n);
                n += 1;
                continue;
            }
            let batch = if matches!(mode, "typed" | "cold" | "cancel" | "seek") {
                typed.poll(wait).await.unwrap()
            } else {
                typed.consumer().poll(wait).await.unwrap()
            };
            for r in batch {
                assert_eq!(check(r.offset, r.value.unwrap()), n);
                n += 1;
            }
        }
        assert_eq!(n, c.count);
        let mut stats = meter.finish(n);
        if let Some((during, after, seek)) = retained {
            if let Some(bytes) = seek {
                stats["after_seek_bytes"] = json!(bytes);
            }
            stats["during_lookup_bytes"] = json!(during);
            stats["after_cancel_bytes"] = json!(after);
        }
        report[mode] = stats;
        typed.into_inner().close().await.unwrap();
    }
    report
}

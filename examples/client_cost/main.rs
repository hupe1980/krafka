//! Fixed-rate diagnostic for `just client-cost`. The client runs in its own
//! process so the broker's allocations and CPU never enter the measurements.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod consume;
mod cpu;
mod meter;
use bytes::Bytes;
use futures::{StreamExt, stream};
use krafka::{
    Kafka, Record,
    producer::Acks,
    testing::{ApiKey, Control, FakeBroker},
};
use meter::Meter;
use serde_json::{Value, json};
use std::time::{Duration, Instant};

const COUNT: usize = 500;
const WINDOW: usize = 64;
const WARM: usize = 64;
const TOPIC: &str = "sample";

#[derive(Clone, Copy)]
struct Case {
    size: usize,
    partitions: i32,
    hot: bool,
    slow: bool,
    rate: u64,
}

impl Case {
    fn partition(self, i: usize) -> i32 {
        if self.hot && self.partitions > 1 {
            if i.is_multiple_of(10) {
                1 + ((i / 10) as i32) % (self.partitions - 1)
            } else {
                0
            }
        } else {
            (i as i32) % self.partitions
        }
    }
    fn payload(self, i: usize) -> Bytes {
        let mut b = vec![b'x'; self.size];
        b[..4].copy_from_slice(&(i as u32).to_le_bytes());
        b.into()
    }
}

async fn client(servers: &str, c: Case) -> Value {
    let start = Instant::now();
    let kafka = Kafka::builder(servers).connect().await.unwrap();
    let producer = kafka
        .producer()
        .acks(Acks::All)
        .idempotent(true)
        .compression(krafka::Compression::None)
        .linger(Duration::from_millis(1))
        .build()
        .await
        .unwrap();
    let cold = start.elapsed();
    let records = |i: usize, topic: &'static str| {
        let record = Record::new(topic, c.payload(i)).partition(c.partition(i));
        if c.hot && !i.is_multiple_of(10) {
            record.key("hot")
        } else {
            record
        }
    };
    let warm = Instant::now();
    for i in 0..WARM {
        drop(producer.enqueue(records(i, "warm")).await.unwrap());
    }
    producer.flush().await.unwrap();
    let warm_elapsed = warm.elapsed();
    // Absolute deadlines keep overdue arrivals in the distribution even
    // while all slots are occupied. Completion order may differ from offer order.
    let meter = Meter::start();
    let epoch = meter.start;
    let mut samples = stream::iter(0..COUNT)
        .map(|i| {
            let p = &producer;
            let record = records(i, TOPIC);
            async move {
                let due = Duration::from_nanos(i as u64 * 1_000_000_000 / c.rate);
                tokio::time::sleep_until((epoch + due).into()).await;
                let queued = epoch.elapsed();
                let delivery = p.enqueue(record).await.unwrap();
                let admitted = epoch.elapsed();
                let ack = delivery.await.unwrap();
                let done = epoch.elapsed();
                assert_eq!(ack.partition, c.partition(i));
                (
                    i,
                    due.as_nanos(),
                    queued.as_nanos(),
                    admitted.as_nanos(),
                    done.as_nanos(),
                    ack.partition,
                    ack.offset,
                )
            }
        })
        .buffer_unordered(WINDOW)
        .collect::<Vec<_>>()
        .await;
    let mut result = meter.finish(samples.len());
    samples.sort_unstable_by_key(|s| s.0);
    producer.close().await.unwrap();
    result["samples"] = json!(samples);
    result["warmup_ns"] = json!(warm_elapsed.as_nanos());
    result["connect_ns"] = json!(cold.as_nanos());
    result["warmup_records"] = json!(WARM);
    result["rate"] = json!(c.rate);
    result["offered"] = json!(COUNT);
    result["window"] = json!(WINDOW);
    if c.partitions == 1 && !c.hot && !c.slow {
        result["consume"] = consume::measure(&kafka, c).await;
    }
    result
}

async fn broker(c: Case, args: &[String]) {
    let broker = FakeBroker::start_cluster(2).await.unwrap();
    for name in [TOPIC, "warm"] {
        broker.create_topic(name, c.partitions);
        for p in 0..c.partitions {
            assert!(broker.set_leader(name, p, p % 2));
        }
    }
    if c.slow {
        broker.on(ApiKey::Produce, |info| {
            if info.node_id == 0 {
                Control::Delay(Duration::from_millis(20))
            } else {
                Control::Pass
            }
        });
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(args)
        .arg(broker.bootstrap_servers())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let mut seen = [false; COUNT];
    let mut result: Value = serde_json::from_slice(&output.stdout).unwrap();
    for record in broker.all_records(TOPIC).unwrap() {
        let value = record.value.unwrap();
        let i = u32::from_le_bytes(value[..4].try_into().unwrap()) as usize;
        assert!(!std::mem::replace(&mut seen[i], true));
        assert_eq!(record.partition, c.partition(i));
        assert_eq!(
            record.key.as_deref(),
            (c.hot && !i.is_multiple_of(10)).then_some(b"hot".as_slice())
        );
        assert_eq!(result["samples"][i][6], record.offset);
        assert!(value == c.payload(i));
    }
    assert!(seen.into_iter().all(|v| v));
    assert_eq!(broker.all_records("warm").unwrap().len(), WARM);
    result["verified"] = json!(COUNT);
    println!("{result}");
}

fn main() {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [size, partitions, distribution, mode, rest @ ..] = args.as_slice() else {
        panic!("run just client-cost")
    };
    assert!(
        matches!(mode.as_str(), "normal" | "stress" | "slow")
            && matches!(distribution.as_str(), "balanced" | "hot")
    );
    let c = Case {
        size: size.parse().unwrap(),
        partitions: partitions.parse().unwrap(),
        hot: distribution == "hot",
        slow: mode == "slow",
        rate: if mode == "normal" { 5000 } else { 20000 },
    };
    assert!(matches!(c.size, 100 | 16384) && matches!(c.partitions, 1 | 32));
    if let [servers] = rest {
        assert!(servers.split(',').all(|s| {
            s.parse::<std::net::SocketAddr>()
                .is_ok_and(|a| a.ip().is_loopback())
        }));
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let data = tokio::time::timeout(Duration::from_secs(30), client(servers, c))
                    .await
                    .expect("workload timed out");
                println!("{data}");
            });
    } else {
        assert!(rest.is_empty());
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
            .block_on(broker(c, &args));
    }
}

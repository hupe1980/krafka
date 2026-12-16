//! End-to-end consume-path benchmarks against the in-process fake broker.
//!
//! Run with: `cargo bench --bench consume_path --features test-broker`
//!
//! # What these measure
//!
//! A **regression gate**, not a comparison, on the same terms as
//! `send_path`: krafka against krafka across two runs, where the fake
//! broker's constant overhead cancels. No case ranks two settings or two APIs
//! against each other, and no figure belongs in the documentation.
//!
//! Every iteration does identical work. Each case reads a fixed log produced
//! once before measurement, through a manually assigned consumer (no group
//! membership traffic), rewinds to offset 0, and stops as soon as the fixed
//! record count is delivered — the fake broker answers an empty fetch at
//! once, so polling past the end would measure a spin, not a fetch.
//!
//! `consume_shape` reads the production shapes (see `gate/mod.rs`) through
//! `poll`, plus typed decoding of a fixed-width row. `consume_subscriber`
//! runs `poll` and `recv` with a `tracing_subscriber` fmt subscriber at INFO
//! writing to a sink; it runs last because the subscriber is process-wide.
//! `bench_check.py` reports the per-record ratio of that pair as a figure,
//! never as a verdict.

#![allow(missing_docs, clippy::panic, clippy::expect_used, clippy::unwrap_used)]

mod gate;

use std::time::Duration;

use bytes::Bytes;
use criterion::{BenchmarkId, Criterion, Throughput};
use std::hint::black_box;

use gate::{Payloads, Plant, RECORDS, Rig, SHAPES, Shape, runtime, timed};
use krafka::consumer::Consumer;
use krafka::testing::FakeBroker;

const PAYLOAD: &[u8] = &[b'x'; 100];
const RECORD_COUNTS: [usize; 2] = [1_000, 10_000];

fn topic(records: usize) -> String {
    format!("consume-{records}")
}

/// A fake broker holding one single-partition topic per record count, each
/// filled once with `records` 100-byte values.
async fn broker_with_logs() -> FakeBroker {
    let broker = FakeBroker::start().await.expect("fake broker");
    let producer = krafka::Kafka::builder(broker.bootstrap_servers())
        .client_id("bench-fill")
        .connect()
        .await
        .expect("connect")
        .producer()
        .linger(Duration::from_millis(5))
        .batch_size(1 << 20)
        .build()
        .await
        .expect("producer");
    for records in RECORD_COUNTS {
        let topic = topic(records);
        broker.create_topic(&topic, 1);
        let mut handles = Vec::with_capacity(records);
        for _ in 0..records {
            handles.push(
                producer
                    .enqueue(krafka::Record::new(topic.as_str(), PAYLOAD).partition(0))
                    .await
                    .expect("enqueue"),
            );
        }
        producer.flush().await.expect("flush");
        for h in handles {
            let _ = h.await.expect("delivery");
        }
    }
    producer.close().await.expect("close");
    broker
}

/// A consumer manually assigned partition 0 of `topic`.
async fn assigned_consumer(broker: &FakeBroker, topic: &str) -> Consumer {
    let consumer = krafka::Kafka::builder(broker.bootstrap_servers())
        .client_id("bench-consume")
        .connect()
        .await
        .expect("connect")
        .consumer_without_group()
        .build()
        .await
        .expect("consumer");
    consumer.assign(topic, vec![0]).await.expect("assign");
    consumer
}

/// `poll(timeout)` until the whole log has been delivered.
fn bench_poll(c: &mut Criterion) {
    let rt = runtime();
    let broker = rt.block_on(broker_with_logs());
    let mut group = c.benchmark_group("consume_poll");
    group.sample_size(20);

    for records in RECORD_COUNTS {
        let topic = topic(records);
        let consumer = rt.block_on(assigned_consumer(&broker, &topic));
        group.throughput(Throughput::Elements(records as u64));
        group.bench_with_input(BenchmarkId::new("records", records), &records, |b, &n| {
            let consumer = &consumer;
            let topic = topic.as_str();
            b.to_async(&rt).iter_custom(move |iters| {
                timed(
                    iters,
                    || {},
                    move || async move {
                        consumer.seek(topic, 0, 0).await.expect("seek");
                        let mut delivered = 0;
                        while delivered < n {
                            let batch = consumer.poll(Duration::from_secs(5)).await.expect("poll");
                            delivered += batch.len();
                            let _ = black_box(batch);
                        }
                    },
                )
            });
        });
    }
    group.finish();
}

/// `recv()` one record at a time until the whole log has been delivered.
fn bench_recv(c: &mut Criterion) {
    let rt = runtime();
    let broker = rt.block_on(broker_with_logs());
    let mut group = c.benchmark_group("consume_recv");
    group.sample_size(20);

    for records in RECORD_COUNTS {
        let topic = topic(records);
        let consumer = rt.block_on(assigned_consumer(&broker, &topic));
        group.throughput(Throughput::Elements(records as u64));
        group.bench_with_input(BenchmarkId::new("records", records), &records, |b, &n| {
            let consumer = &consumer;
            let topic = topic.as_str();
            b.to_async(&rt).iter_custom(move |iters| {
                timed(
                    iters,
                    || {},
                    move || async move {
                        consumer.seek(topic, 0, 0).await.expect("seek");
                        for _ in 0..n {
                            let record = consumer.recv().await.expect("recv").expect("open");
                            let _ = black_box(record);
                        }
                    },
                )
            });
        });
    }
    group.finish();
}

const SHAPE_TOPIC: &str = "shape";
const ROW_TOPIC: &str = "rows";
const ROW_BYTES: usize = 64;

/// A rig whose shape topic holds `RECORDS` records written as the shape (or
/// its plant) says, and a consumer assigned every partition of it.
async fn consume_rig(shape: Shape, plant: Plant, payloads: &Payloads) -> (Rig, Consumer) {
    let rig = Rig::start(shape, plant, SHAPE_TOPIC).await;
    let producer = rig.producer(shape, plant).await;
    gate::produce_all(&producer, payloads, shape, plant, SHAPE_TOPIC).await;
    producer.close().await.expect("close");
    let consumer = rig
        .kafka
        .consumer_without_group()
        .build()
        .await
        .expect("consumer");
    consumer
        .assign(SHAPE_TOPIC, (0..shape.partitions).collect())
        .await
        .expect("assign");
    (rig, consumer)
}

/// Rewind every partition and poll until the whole log is delivered.
async fn poll_all(
    consumer: &Consumer,
    partitions: i32,
    mut each: impl FnMut(Vec<krafka::consumer::ConsumerRecord>),
) {
    for p in 0..partitions {
        consumer.seek(SHAPE_TOPIC, p, 0).await.expect("seek");
    }
    let mut delivered = 0;
    while delivered < RECORDS {
        let batch = consumer.poll(Duration::from_secs(5)).await.expect("poll");
        delivered += batch.len();
        each(batch);
    }
}

/// One checked pass: what the broker stored, what the consumer delivered,
/// and how it was reached.
async fn checked_pass(rig: &Rig, consumer: &Consumer, shape: Shape) -> Result<(), String> {
    let mut records = Vec::with_capacity(RECORDS);
    poll_all(consumer, shape.partitions, |batch| records.extend(batch)).await;
    gate::check_stored(&rig.broker, SHAPE_TOPIC, shape)?;
    gate::check_records(&records, shape)?;
    rig.check_transport(shape)
}

/// `poll` over every production shape.
fn bench_shapes(c: &mut Criterion) {
    let rt = runtime();
    let payloads = Payloads::new();
    let mut group = c.benchmark_group("consume_shape");
    group.sample_size(20);
    group.throughput(Throughput::Elements(RECORDS as u64));

    for shape in SHAPES {
        let (rig, consumer) = rt.block_on(consume_rig(shape, Plant::None, &payloads));
        let checked = rt.block_on(checked_pass(&rig, &consumer, shape));
        gate::require(&format!("consume_shape/poll/{}", shape.name), checked);
        let consumer = &consumer;
        group.bench_function(BenchmarkId::new("poll", shape.name), |b| {
            b.to_async(&rt).iter_custom(move |iters| {
                timed(
                    iters,
                    || {},
                    move || {
                        poll_all(consumer, shape.partitions, |batch| {
                            let _ = black_box(batch);
                        })
                    },
                )
            });
        });
        rt.block_on(consumer.close()).expect("close");
        drop(rig);
    }
    group.finish();
}

/// A fixed-width row: what a typed decoder for a binary schema produces.
#[derive(Debug, Clone, Copy)]
struct Row {
    id: u64,
    ts_ms: i64,
    amount_cents: i64,
}

fn decode_row(payload: Bytes) -> krafka::Result<Row> {
    let b: &[u8; ROW_BYTES] = payload
        .as_ref()
        .try_into()
        .map_err(|_| krafka::KrafkaError::serialization("row is not 64 bytes"))?;
    let word = |i: usize| <[u8; 8]>::try_from(&b[i..i + 8]).expect("8 bytes");
    Ok(Row {
        id: u64::from_le_bytes(word(0)),
        ts_ms: i64::from_le_bytes(word(8)),
        amount_cents: i64::from_le_bytes(word(16)),
    })
}

fn encode_row(i: usize) -> Bytes {
    let mut b = vec![0_u8; ROW_BYTES];
    b[0..8].copy_from_slice(&(i as u64).to_le_bytes());
    b[8..16].copy_from_slice(&(1_763_100_000_000_i64 + i as i64).to_le_bytes());
    b[16..24].copy_from_slice(&((i as i64 * 1299) % 100_000).to_le_bytes());
    b[24..].fill(b'r');
    b.into()
}

/// Typed decoding through `TypedConsumer::poll`: keys stay bytes, values
/// become a `Row`. The precondition checks every decoded row against its
/// offset.
fn bench_typed(c: &mut Criterion) {
    let rt = runtime();
    let rig = rt.block_on(Rig::start(SHAPES[0], Plant::None, ROW_TOPIC));
    let typed = rt.block_on(async {
        let producer = rig.kafka.producer().build().await.expect("producer");
        let mut handles = Vec::with_capacity(RECORDS);
        for i in 0..RECORDS {
            handles.push(
                producer
                    .enqueue(krafka::Record::new(ROW_TOPIC, encode_row(i)).key(format!("{i}")))
                    .await
                    .expect("enqueue"),
            );
        }
        producer.flush().await.expect("flush");
        for h in handles {
            let _ = h.await.expect("delivery");
        }
        producer.close().await.expect("close");
        let consumer = rig
            .kafka
            .consumer_without_group()
            .build()
            .await
            .expect("consumer");
        consumer.assign(ROW_TOPIC, vec![0]).await.expect("assign");
        consumer.typed(Ok::<Bytes, krafka::KrafkaError>, decode_row)
    });
    let pass = |check: bool| {
        let typed = &typed;
        async move {
            typed.consumer().seek(ROW_TOPIC, 0, 0).await.expect("seek");
            let mut delivered = 0;
            while delivered < RECORDS {
                let batch = typed.poll(Duration::from_secs(5)).await.expect("poll");
                if check {
                    for r in &batch {
                        let row = r.value.expect("value");
                        assert!(
                            row.id == r.offset as u64
                                && row.ts_ms == 1_763_100_000_000 + r.offset
                                && row.amount_cents == (r.offset * 1299) % 100_000,
                            "gate shape consume_shape/typed/none: precondition failed: row {row:?} at offset {}",
                            r.offset
                        );
                    }
                }
                delivered += batch.len();
                let _ = black_box(batch);
            }
        }
    };
    rt.block_on(pass(true));
    let mut group = c.benchmark_group("consume_shape");
    group.sample_size(20);
    group.throughput(Throughput::Elements(RECORDS as u64));
    group.bench_function(BenchmarkId::new("typed", "none"), |b| {
        b.to_async(&rt)
            .iter_custom(|iters| timed(iters, || {}, move || pass(false)));
    });
    group.finish();
    rt.block_on(typed.into_inner().close()).expect("close");
}

/// `poll` and `recv` with a process-wide fmt subscriber at INFO writing to a
/// sink: the logging setup most applications have.
fn bench_subscriber(c: &mut Criterion) {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .with_writer(std::io::sink)
        .try_init();
    gate::require("consume_subscriber", gate::check_subscriber());
    let rt = runtime();
    let payloads = Payloads::new();
    let shape = SHAPES[0];
    let (rig, consumer) = rt.block_on(consume_rig(shape, Plant::None, &payloads));
    let checked = rt.block_on(checked_pass(&rig, &consumer, shape));
    gate::require("consume_subscriber", checked);
    let mut group = c.benchmark_group("consume_subscriber");
    group.sample_size(20);
    group.throughput(Throughput::Elements(RECORDS as u64));
    let consumer = &consumer;
    group.bench_function("poll", |b| {
        b.to_async(&rt).iter_custom(move |iters| {
            timed(
                iters,
                || {},
                move || {
                    poll_all(consumer, 1, |batch| {
                        let _ = black_box(batch);
                    })
                },
            )
        });
    });
    group.bench_function("recv", |b| {
        b.to_async(&rt).iter_custom(move |iters| {
            timed(
                iters,
                || {},
                move || async move {
                    consumer.seek(SHAPE_TOPIC, 0, 0).await.expect("seek");
                    for _ in 0..RECORDS {
                        let record = consumer.recv().await.expect("recv").expect("open");
                        let _ = black_box(record);
                    }
                },
            )
        });
    });
    group.finish();
    rt.block_on(consumer.close()).expect("close");
    drop(rig);
}

/// Build every shape with each of its plants, and check the subscriber
/// precondition before any subscriber exists: each must be refused.
fn controls() -> bool {
    let rt = runtime();
    let payloads = Payloads::new();
    let mut ok = true;
    for shape in SHAPES {
        for plant in shape.plants() {
            let (rig, consumer) = rt.block_on(consume_rig(shape, plant, &payloads));
            let checked = rt.block_on(checked_pass(&rig, &consumer, shape));
            rt.block_on(consumer.close()).expect("close");
            ok &= gate::control(
                &format!("consume_shape/poll/{}", shape.name),
                plant,
                checked,
            );
        }
    }
    ok &= gate::control(
        "consume_subscriber",
        Plant::NoSubscriber,
        gate::check_subscriber(),
    );
    ok
}

fn main() {
    if gate::controls_requested() {
        std::process::exit(if controls() { 0 } else { 1 });
    }
    let mut c = Criterion::default().configure_from_args();
    bench_poll(&mut c);
    bench_recv(&mut c);
    bench_shapes(&mut c);
    bench_typed(&mut c);
    // Last: the subscriber is process-wide.
    bench_subscriber(&mut c);
    c.final_summary();
}

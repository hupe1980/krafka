//! End-to-end send-path benchmarks against the in-process fake broker.
//!
//! Run with: `cargo bench --bench send_path --features test-broker`
//!
//! # What these measure
//!
//! A **regression gate**, not a comparison. These are krafka-vs-krafka numbers:
//! the fake broker holds a single lock and keeps its log in memory, so nothing
//! here supports an absolute claim and no figure belongs in the README.
//!
//! The distinction that makes this work is the axis. Ranking two things *within*
//! one run fails here — an earlier benchmark could not separate the compression
//! codecs, because the harness constant swamped the difference. Comparing krafka
//! against krafka *across* two runs works, because that constant sits on both
//! sides and cancels. So never add a case that ranks settings against each other.
//!
//! `just bench-check` fails when a measurement regresses against the baseline.
//!
//! `send_shape` runs the shapes production sends: LZ4 and Zstd batches, 32
//! partitions, 16-header records and a TLS loopback (see `gate/mod.rs`). Each
//! shape checks what the broker stored before it is timed.

#![allow(missing_docs, clippy::panic, clippy::expect_used, clippy::unwrap_used)]

mod gate;

use std::time::Duration;

use criterion::{BenchmarkId, Criterion, Throughput};
use std::hint::black_box;

use gate::{Payloads, Plant, RECORDS, Rig, SHAPES, runtime, timed, trim};
use krafka::producer::Producer;
use krafka::testing::FakeBroker;

/// A producer wired to a fresh fake broker, with `linger` under the caller's
/// control so the batching path is what varies between cases.
async fn producer_for(linger: Duration, batch_size: usize) -> (FakeBroker, Producer) {
    let broker = FakeBroker::start().await.expect("fake broker");
    broker.create_topic("bench", 4);
    let producer = krafka::Kafka::builder(broker.bootstrap_servers())
        .client_id("bench")
        .connect()
        .await
        .expect("producer")
        .producer()
        .linger(linger)
        .batch_size(batch_size)
        .build()
        .await
        .expect("producer");
    (broker, producer)
}

/// The single-record send path, at the two `linger` settings that exercise
/// different accumulator behaviour.
///
/// `linger = 0` sends each record in its own batch, so it shows the per-record
/// overhead most directly.
fn bench_send_single(c: &mut Criterion) {
    let rt = runtime();
    let mut group = c.benchmark_group("send_single");
    group.sample_size(30);

    for linger_ms in [0_u64, 5] {
        let (_broker, producer) =
            rt.block_on(producer_for(Duration::from_millis(linger_ms), 16 * 1024));
        group.throughput(Throughput::Elements(1));
        group.bench_with_input(
            BenchmarkId::new("linger_ms", linger_ms),
            &linger_ms,
            |b, _| {
                let producer = &producer;
                let broker = &_broker;
                b.to_async(&rt).iter_custom(move |iters| {
                    timed(
                        iters,
                        move || trim(broker, "bench"),
                        move || async move {
                            let md = producer
                                .send(krafka::Record::new("bench", "v").key("k"))
                                .await
                                .expect("send");
                            let _ = black_box(md);
                        },
                    )
                });
            },
        );
    }
    group.finish();
}

/// Concurrent sends over one `Producer`, which is the shape a real service
/// uses: `Arc<Producer>` shared across tasks, all contending on the
/// accumulator's per-partition batches and the shared send semaphore.
fn bench_send_concurrent(c: &mut Criterion) {
    let rt = runtime();
    let mut group = c.benchmark_group("send_concurrent");
    group.sample_size(20);

    for tasks in [8_usize, 64] {
        let (broker, producer) = rt.block_on(producer_for(Duration::from_millis(2), 64 * 1024));
        let producer = std::sync::Arc::new(producer);
        group.throughput(Throughput::Elements(tasks as u64));
        group.bench_with_input(BenchmarkId::new("tasks", tasks), &tasks, |b, &n| {
            let producer = &producer;
            let broker = &broker;
            b.to_async(&rt).iter_custom(move |iters| {
                timed(
                    iters,
                    move || trim(broker, "bench"),
                    move || {
                        let producer = producer.clone();
                        async move {
                            let mut handles = Vec::with_capacity(n);
                            for _ in 0..n {
                                let p = producer.clone();
                                handles.push(tokio::spawn(async move {
                                    p.send(krafka::Record::new("bench", "value").key("k")).await
                                }));
                            }
                            for h in handles {
                                let _ = black_box(h.await.expect("join").expect("send"));
                            }
                        }
                    },
                )
            });
        });
    }
    group.finish();
}

/// Batched sends: how much per-record cost the accumulator adds as a batch
/// fills. A regression here is the clearest signal that batching has degraded.
fn bench_send_batched(c: &mut Criterion) {
    let rt = runtime();
    let mut group = c.benchmark_group("send_batched");
    group.sample_size(20);

    for records in [100_usize, 1000] {
        let (broker, producer) = rt.block_on(producer_for(Duration::from_millis(10), 1 << 20));
        group.throughput(Throughput::Elements(records as u64));
        group.bench_with_input(BenchmarkId::new("records", records), &records, |b, &n| {
            // Keys outlive the futures that borrow them: `send` takes
            // `Option<&[u8]>`, so a per-iteration temporary would be dropped
            // while the future still holds it.
            let keys: Vec<[u8; 4]> = (0..n).map(|i| (i as u32).to_be_bytes()).collect();
            let producer = &producer;
            let keys = &keys;
            let broker = &broker;
            b.to_async(&rt).iter_custom(move |iters| {
                timed(
                    iters,
                    move || trim(broker, "bench"),
                    move || async move {
                        // `join_all`, not a sequential await loop. Rust futures are
                        // lazy, so `send(..)` enqueues nothing until first polled:
                        // awaiting a Vec of them one at a time measures N *sequential*
                        // sends, each paying a full `linger`, and reports `n * linger`
                        // — which looks like a batching collapse and proves nothing.
                        let sends = keys.iter().map(|key| {
                            producer.send(
                                krafka::Record::new("bench", "payload")
                                    .key(bytes::Bytes::copy_from_slice(key)),
                            )
                        });
                        let results = futures::future::join_all(sends).await;
                        for r in results {
                            let _ = black_box(r.expect("send"));
                        }
                    },
                )
            });
        });
    }
    group.finish();
}

const SHAPE_TOPIC: &str = "shape";

/// One shape's rig and producer after a checked warm-up pass.
async fn send_rig(
    shape: gate::Shape,
    plant: Plant,
    payloads: &Payloads,
) -> (Rig, Producer, Result<(), String>) {
    let rig = Rig::start(shape, plant, SHAPE_TOPIC).await;
    let producer = rig.producer(shape, plant).await;
    gate::produce_all(&producer, payloads, shape, plant, SHAPE_TOPIC).await;
    let checked = gate::check_stored(&rig.broker, SHAPE_TOPIC, shape)
        .and_then(|()| rig.check_transport(shape));
    (rig, producer, checked)
}

/// The production shapes: `RECORDS` records enqueued, then a flush, then
/// every acknowledgement awaited, on default producer settings except the
/// codec.
fn bench_send_shapes(c: &mut Criterion) {
    let rt = runtime();
    let payloads = Payloads::new();
    let mut group = c.benchmark_group("send_shape");
    group.sample_size(20);
    group.throughput(Throughput::Elements(RECORDS as u64));

    for shape in SHAPES {
        let (rig, producer, checked) = rt.block_on(send_rig(shape, Plant::None, &payloads));
        gate::require(&format!("send_shape/{}", shape.name), checked);
        let (broker, producer, payloads) = (&rig.broker, &producer, &payloads);
        group.bench_function(shape.name, |b| {
            b.to_async(&rt).iter_custom(move |iters| {
                timed(
                    iters,
                    move || trim(broker, SHAPE_TOPIC),
                    move || gate::produce_all(producer, payloads, shape, Plant::None, SHAPE_TOPIC),
                )
            });
        });
        rt.block_on(producer.close()).expect("close");
        drop(rig);
    }
    group.finish();
}

/// Build every shape with each of its plants: the precondition must refuse.
fn controls() -> bool {
    let rt = runtime();
    let payloads = Payloads::new();
    let mut ok = true;
    for shape in SHAPES {
        for plant in shape.plants() {
            let (_rig, producer, checked) = rt.block_on(send_rig(shape, plant, &payloads));
            rt.block_on(producer.close()).expect("close");
            ok &= gate::control(&format!("send_shape/{}", shape.name), plant, checked);
        }
    }
    ok
}

fn main() {
    if gate::controls_requested() {
        std::process::exit(if controls() { 0 } else { 1 });
    }
    let mut c = Criterion::default().configure_from_args();
    bench_send_single(&mut c);
    bench_send_concurrent(&mut c);
    bench_send_batched(&mut c);
    bench_send_shapes(&mut c);
    c.final_summary();
}

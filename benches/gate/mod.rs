//! Shared by the regression-gate benches `send_path` and `consume_path`: the
//! one timing helper every gated case uses, the production shapes, and the
//! preconditions that make a misconfigured shape refuse to produce a timing.
//!
//! A shape states what it exercises (codec, partition count, headers per
//! record, TLS). Its precondition reads that back from what actually happened:
//! the codec bits of the batches the broker stored, the partitions that
//! received records, the headers on every record, the TLS handshakes the
//! terminator completed. Each precondition is proven on every gate run: with
//! `KRAFKA_GATE_CONTROLS=1` the bench binaries build each shape with a planted
//! misconfiguration and require the precondition to refuse it.

#![allow(dead_code)]

use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use krafka::auth::{AuthConfig, TlsConfig};
use krafka::consumer::ConsumerRecord;
use krafka::producer::Record;
use krafka::testing::FakeBroker;
use krafka::{Compression, Kafka};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

/// Extra work per iteration, as a fraction of the iteration's own time.
///
/// Zero here. The calibration run applies `tests/plants/gate-slowdown.patch`
/// in a scratch copy to set it to 0.15 and checks that the gate fails.
pub const PLANTED_SLOWDOWN: f64 = 0.0;

/// Records per iteration in every shape.
pub const RECORDS: usize = 4096;

/// Whether the binary should run its precondition controls instead of timing.
pub fn controls_requested() -> bool {
    std::env::var_os("KRAFKA_GATE_CONTROLS").is_some()
}

pub fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("benchmark runtime")
}

/// Time `iters` iterations of `body`, running `before` outside the timer
/// ahead of each. Every gated case goes through here, so the planted
/// slowdown reaches all of them.
pub async fn timed<B, F, Fut>(iters: u64, mut before: B, mut body: F) -> Duration
where
    B: FnMut(),
    F: FnMut() -> Fut,
    Fut: Future<Output = ()>,
{
    let mut total = Duration::ZERO;
    for _ in 0..iters {
        before();
        let start = Instant::now();
        body().await;
        total += finish(start);
    }
    total
}

#[inline]
fn finish(start: Instant) -> Duration {
    let elapsed = start.elapsed();
    if PLANTED_SLOWDOWN > 0.0 {
        let until = start + elapsed.mul_f64(1.0 + PLANTED_SLOWDOWN);
        while Instant::now() < until {
            std::hint::spin_loop();
        }
        return start.elapsed();
    }
    elapsed
}

/// Drop a topic's stored batches so the in-memory log does not grow across
/// iterations. Offsets keep counting.
pub fn trim(broker: &FakeBroker, topic: &str) {
    broker.with_state(|cluster| {
        if let Some(t) = cluster.topics.get_mut(topic) {
            for p in &mut t.partitions {
                p.log.clear();
                p.log_start_offset = p.next_offset;
            }
        }
    });
}

// ── Shapes ───────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy)]
pub struct Shape {
    pub name: &'static str,
    pub codec: Compression,
    pub partitions: i32,
    pub headers: usize,
    pub tls: bool,
}

const fn shape(
    name: &'static str,
    codec: Compression,
    partitions: i32,
    headers: usize,
    tls: bool,
) -> Shape {
    Shape {
        name,
        codec,
        partitions,
        headers,
        tls,
    }
}

/// The matrix is sparse on purpose: each shape varies one dimension from
/// `none`, except the wide LZ4 shape.
pub const SHAPES: [Shape; 7] = [
    shape("none", Compression::None, 1, 0, false),
    shape("lz4", Compression::Lz4, 1, 0, false),
    shape("zstd", Compression::Zstd, 1, 0, false),
    shape("partitions_32", Compression::None, 32, 0, false),
    shape("partitions_32_lz4", Compression::Lz4, 32, 0, false),
    shape("headers_16", Compression::None, 1, 16, false),
    shape("tls", Compression::None, 1, 0, true),
];

/// A deliberate misconfiguration a precondition must refuse.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Plant {
    None,
    /// Send uncompressed although the shape names a codec.
    NoCodec,
    /// Route every record to partition 0.
    OnePartition,
    /// Send records without headers.
    NoHeaders,
    /// Connect straight to the broker in plaintext.
    Plaintext,
    /// Run the subscriber shape with no subscriber installed.
    NoSubscriber,
}

impl Shape {
    /// The plants that apply to this shape.
    pub fn plants(self) -> Vec<Plant> {
        let mut plants = Vec::new();
        if self.codec != Compression::None {
            plants.push(Plant::NoCodec);
        }
        if self.partitions > 1 {
            plants.push(Plant::OnePartition);
        }
        if self.headers > 0 {
            plants.push(Plant::NoHeaders);
        }
        if self.tls {
            plants.push(Plant::Plaintext);
        }
        plants
    }
}

/// Values, keys and header payloads built once, outside every timer.
pub struct Payloads {
    values: Vec<Bytes>,
    keys: Vec<Bytes>,
    header_keys: Vec<String>,
    header_value: Bytes,
}

impl Payloads {
    /// CDC-sized JSON rows that differ per record, so a codec sees realistic
    /// redundancy rather than one repeated byte.
    pub fn new() -> Self {
        let values = (0..RECORDS)
            .map(|i| {
                Bytes::from(format!(
                    r#"{{"op":"c","table":"orders","id":{},"customer":"c-{:05}","amount":"{}.{:02}","currency":"EUR","status":"new","ts_ms":{}}}"#,
                    100_000 + i,
                    (i * 7919) % 50_000,
                    (i * 31) % 1000,
                    i % 100,
                    1_763_100_000_000_u64 + i as u64 * 3,
                ))
            })
            .collect();
        let keys = (0..RECORDS)
            .map(|i| Bytes::from(format!("order-{i}")))
            .collect();
        // 8-byte keys and 32-byte values: trace and schema headers.
        let header_keys = (0..16).map(|h| format!("hdr-{h:04}")).collect();
        let header_value = Bytes::from_static(b"00f067aa0ba902b74bf92f6a8b3c1d2e");
        Self {
            values,
            keys,
            header_keys,
            header_value,
        }
    }

    pub fn record(&self, shape: Shape, plant: Plant, topic: &str, i: usize) -> Record {
        let mut record = Record::new(topic, self.values[i].clone()).key(self.keys[i].clone());
        if plant == Plant::OnePartition {
            record = record.partition(0);
        }
        if plant != Plant::NoHeaders {
            for key in &self.header_keys[..shape.headers] {
                record = record.header(key.clone(), self.header_value.clone());
            }
        }
        record
    }
}

impl Default for Payloads {
    fn default() -> Self {
        Self::new()
    }
}

// ── Rig: broker, optional TLS terminator, client handle ─────────────────────

pub struct Rig {
    pub broker: FakeBroker,
    pub kafka: Kafka,
    front: Option<TlsFront>,
}

impl Rig {
    /// A fresh broker holding `topic` with the shape's partition count, and a
    /// client handle reaching it as the shape (or its plant) says.
    pub async fn start(shape: Shape, plant: Plant, topic: &str) -> Self {
        let broker = FakeBroker::start().await.expect("fake broker");
        broker.create_topic(topic, shape.partitions);
        let mut builder = Kafka::builder(broker.bootstrap_servers()).client_id("bench");
        let front = if shape.tls {
            let upstream = broker.broker_addr(0).expect("tcp broker");
            let front = TlsFront::start(upstream).await;
            if plant != Plant::Plaintext {
                // Metadata must name the terminator too, or every connection
                // after bootstrap would go around it.
                let port = i32::from(front.addr.port());
                broker.with_state(|c| c.brokers[0].port = port);
                builder = Kafka::builder(front.addr.to_string())
                    .client_id("bench")
                    .security(AuthConfig::ssl(
                        TlsConfig::new().with_ca_cert(testdata("ca.pem")),
                    ));
            }
            Some(front)
        } else {
            None
        };
        let kafka = builder.connect().await.expect("connect");
        Self {
            broker,
            kafka,
            front,
        }
    }

    /// The producer every send shape uses: defaults except the codec.
    pub async fn producer(&self, shape: Shape, plant: Plant) -> krafka::producer::Producer {
        let codec = if plant == Plant::NoCodec {
            Compression::None
        } else {
            shape.codec
        };
        self.kafka
            .producer()
            .compression(codec)
            .build()
            .await
            .expect("producer")
    }

    /// Every connection the broker holds came through a completed TLS
    /// handshake.
    pub fn check_transport(&self, shape: Shape) -> Result<(), String> {
        let Some(front) = &self.front else {
            return Ok(());
        };
        debug_assert!(shape.tls);
        let handshakes = front.handshakes.load(Ordering::SeqCst);
        let live = front.live.load(Ordering::SeqCst) as u64;
        let open = self.broker.open_connections();
        if handshakes == 0 {
            return Err("no TLS handshake: the client bypassed the terminator".into());
        }
        if live != open {
            return Err(format!(
                "{open} broker connections but {live} through the TLS terminator"
            ));
        }
        Ok(())
    }
}

/// Produce `RECORDS` records as the shape says and wait for every
/// acknowledgement.
pub async fn produce_all(
    producer: &krafka::producer::Producer,
    payloads: &Payloads,
    shape: Shape,
    plant: Plant,
    topic: &str,
) {
    let mut handles = Vec::with_capacity(RECORDS);
    for i in 0..RECORDS {
        handles.push(
            producer
                .enqueue(payloads.record(shape, plant, topic, i))
                .await
                .expect("enqueue"),
        );
    }
    producer.flush().await.expect("flush");
    for h in handles {
        let _ = std::hint::black_box(h.await.expect("delivery"));
    }
}

// ── Preconditions ────────────────────────────────────────────────────────────

/// What the broker stored for `topic`: codec of every batch, records per
/// partition, headers on every record.
pub fn check_stored(broker: &FakeBroker, topic: &str, shape: Shape) -> Result<(), String> {
    let codecs = stored_codecs(broker, topic);
    if codecs.is_empty() {
        return Err("no batch stored".into());
    }
    let expected = shape.codec as u8;
    if let Some(found) = codecs.iter().find(|&&c| c != expected) {
        return Err(format!(
            "a stored batch has codec {found}, the shape names {expected} ({:?})",
            shape.codec
        ));
    }
    let records = broker.all_records(topic).map_err(|e| e.to_string())?;
    check_records(&records, shape)
}

/// Codec bits of every stored batch on `topic` (attributes & 0x07).
pub fn stored_codecs(broker: &FakeBroker, topic: &str) -> Vec<u8> {
    // baseOffset 8, batchLength 4, partitionLeaderEpoch 4, magic 1, crc 4.
    const ATTRIBUTES: usize = 21;
    broker.with_state(|cluster| {
        cluster
            .topics
            .get(topic)
            .map(|t| {
                t.partitions
                    .iter()
                    .flat_map(|p| p.log.iter())
                    .filter_map(|b| b.get(ATTRIBUTES..ATTRIBUTES + 2))
                    .map(|a| (u16::from_be_bytes([a[0], a[1]]) & 0x07) as u8)
                    .collect()
            })
            .unwrap_or_default()
    })
}

/// Every partition received records, and every record carries the shape's
/// headers.
pub fn check_records<K, V>(records: &[ConsumerRecord<K, V>], shape: Shape) -> Result<(), String> {
    if records.is_empty() {
        return Err("no records".into());
    }
    let mut seen = vec![false; shape.partitions as usize];
    for r in records {
        if let Some(s) = seen.get_mut(r.partition as usize) {
            *s = true;
        }
        if r.headers.len() != shape.headers {
            return Err(format!(
                "a record carries {} headers, the shape names {}",
                r.headers.len(),
                shape.headers
            ));
        }
    }
    let empty = seen.iter().filter(|s| !**s).count();
    if empty > 0 {
        return Err(format!(
            "{empty} of {} partitions received no records",
            shape.partitions
        ));
    }
    Ok(())
}

/// A `tracing` subscriber at INFO or finer is installed.
pub fn check_subscriber() -> Result<(), String> {
    if tracing::level_filters::LevelFilter::current() < tracing::level_filters::LevelFilter::INFO {
        return Err("no tracing subscriber at INFO is installed".into());
    }
    Ok(())
}

/// Panic with the shape's name when its precondition fails: a misconfigured
/// shape produces no timing.
pub fn require(case: &str, result: Result<(), String>) {
    if let Err(reason) = result {
        panic!("gate shape {case}: precondition failed: {reason}");
    }
}

/// Record the outcome of one control: a planted misconfiguration the
/// precondition must refuse. Returns whether it was refused.
pub fn control(case: &str, plant: Plant, result: Result<(), String>) -> bool {
    match result {
        Err(reason) => {
            println!("✓ control {case} {plant:?}: refused: {reason}");
            true
        }
        Ok(()) => {
            println!("✗ control {case} {plant:?}: precondition accepted the plant");
            false
        }
    }
}

// ── TLS terminator ───────────────────────────────────────────────────────────

fn testdata(name: &str) -> String {
    format!("{}/src/auth/testdata/{name}", env!("CARGO_MANIFEST_DIR"))
}

/// A rustls terminator in front of one fake broker: accepts TLS on its own
/// port and forwards the plaintext to the broker.
struct TlsFront {
    addr: SocketAddr,
    handshakes: Arc<AtomicUsize>,
    live: Arc<AtomicUsize>,
    task: JoinHandle<()>,
}

impl Drop for TlsFront {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl TlsFront {
    async fn start(upstream: SocketAddr) -> Self {
        use rustls::pki_types::pem::PemObject;
        use rustls::pki_types::{CertificateDer, PrivateKeyDer};

        #[cfg(feature = "ring")]
        #[allow(deprecated)]
        let provider = rustls::crypto::ring::default_provider();
        #[cfg(not(feature = "ring"))]
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        let config = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
            .with_safe_default_protocol_versions()
            .expect("protocol versions")
            .with_no_client_auth()
            .with_single_cert(
                CertificateDer::pem_file_iter(testdata("server.pem"))
                    .expect("server.pem")
                    .collect::<Result<Vec<_>, _>>()
                    .expect("server.pem"),
                PrivateKeyDer::from_pem_file(testdata("server.key")).expect("server.key"),
            )
            .expect("server config");
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let handshakes = Arc::new(AtomicUsize::new(0));
        let live = Arc::new(AtomicUsize::new(0));
        let task = tokio::spawn({
            let handshakes = Arc::clone(&handshakes);
            let live = Arc::clone(&live);
            async move {
                while let Ok((tcp, _)) = listener.accept().await {
                    let _ = tcp.set_nodelay(true);
                    let acceptor = acceptor.clone();
                    let handshakes = Arc::clone(&handshakes);
                    let live = Arc::clone(&live);
                    tokio::spawn(async move {
                        let Ok(mut tls) = acceptor.accept(tcp).await else {
                            return;
                        };
                        handshakes.fetch_add(1, Ordering::SeqCst);
                        let Ok(mut plain) = TcpStream::connect(upstream).await else {
                            return;
                        };
                        let _ = plain.set_nodelay(true);
                        live.fetch_add(1, Ordering::SeqCst);
                        let _ = tokio::io::copy_bidirectional(&mut tls, &mut plain).await;
                        live.fetch_sub(1, Ordering::SeqCst);
                    });
                }
            }
        });
        Self {
            addr,
            handshakes,
            live,
            task,
        }
    }
}

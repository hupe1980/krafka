//! Client metrics.
//!
//! Every client returns its counters as one owned [`Metrics`] snapshot from
//! `metrics()`, and [`Kafka::metrics`](crate::Kafka::metrics) sums the clients
//! of a handle. A snapshot is plain data: render it with
//! [`Metrics::prometheus_text`], or read its fields and render any other
//! format. The KIP-714 reporter pushes the same snapshot to the broker.
//!
//! ```rust,no_run
//! # async fn example(kafka: krafka::Kafka) -> krafka::Result<()> {
//! let producer = kafka.producer().build().await?;
//! // ... send ...
//! let metrics = producer.metrics();
//! println!("sent {} records over {} connections",
//!     metrics.producer.records_sent, metrics.connections.connections_created);
//!
//! // Every client of the handle, connections counted once.
//! let scrape: String = kafka.metrics().prometheus_text();
//! # Ok(())
//! # }
//! ```
//!
//! Counters are monotonic for a client's lifetime. A snapshot carries every
//! section; the sections a client does not use read zero.
//!
//! Timed operations are histograms over [`LATENCY_BUCKETS`] with a lifetime
//! and a recent maximum. `health()` on the same clients returns a [`Health`]
//! snapshot for liveness and readiness probes.

use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::time::Instant;

use ahash::AHashMap;

use crate::network::ConnectionPool;

mod health;
pub use health::{GroupHealth, Health};

/// Default maximum number of distinct topics a producer tracks in
/// [`ProducerMetrics::topics`].
pub const DEFAULT_MAX_TRACKED_TOPICS: usize = 1000;

/// Topic name under which every topic beyond [`DEFAULT_MAX_TRACKED_TOPICS`]
/// is aggregated in [`ProducerMetrics::topics`]. It bounds memory and the
/// number of exported series for producers with an unbounded topic domain.
pub const OVERFLOW_TOPIC_KEY: &str = "__other__";

// ── The snapshot ────────────────────────────────────────────────────────────

/// A client's metrics at one instant: an owned copy, unaffected by later
/// activity.
///
/// Returned by `metrics()` on every client and on [`Kafka`](crate::Kafka).
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct Metrics {
    /// The `client_id` of the client this snapshot belongs to; `None` for the
    /// sum [`Kafka::metrics`](crate::Kafka::metrics) returns.
    pub client_id: Option<String>,
    /// Producer counters; zero on a consumer or an admin client.
    pub producer: ProducerMetrics,
    /// Consumer counters, for both the consumer and the share consumer; zero
    /// on a producer or an admin client.
    pub consumer: ConsumerMetrics,
    /// Counters of the connection pool the client shares with every client of
    /// its [`Kafka`](crate::Kafka) handle.
    pub connections: ConnectionMetrics,
}

/// Live work in one phase. A busy interval begins when the count rises
/// from zero and ends when the last operation leaves, including cancellation.
/// Overlapping operations can keep it busy while individual calls succeed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Activity {
    /// Operations currently in this phase.
    pub active: u64,
    /// Continuous busy time, zero when idle. Across clients this is the
    /// longest current interval of any one client.
    pub busy_for: Duration,
}

impl Activity {
    fn add(&mut self, other: Self) {
        self.active += other.active;
        self.busy_for = self.busy_for.max(other.busy_for);
    }
}

// One count and one clock per phase regardless of concurrency. No lock
// crosses a poll, callback or await. Update the pair together so a late
// cancellation cannot reset the next busy interval.
#[derive(Debug, Default)]
pub(crate) struct ActivityRecorder {
    state: parking_lot::Mutex<(u64, Option<Instant>)>,
}

impl ActivityRecorder {
    pub(crate) fn enter(&self) -> ActivityGuard<'_> {
        let mut state = self.state.lock();
        state.1.get_or_insert_with(Instant::now);
        state.0 += 1;
        ActivityGuard(self)
    }

    fn snapshot(&self) -> Activity {
        let (active, since) = *self.state.lock();
        Activity {
            active,
            busy_for: since.map_or(Duration::ZERO, |t| t.elapsed()),
        }
    }
}

#[must_use]
pub(crate) struct ActivityGuard<'a>(&'a ActivityRecorder);

impl Drop for ActivityGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state.lock();
        state.0 -= 1;
        if state.0 == 0 {
            state.1 = None;
        }
    }
}

/// Upper bounds of the latency histogram buckets, shared by every timed
/// operation. [`Latency::buckets`] has one more bucket, for samples above the
/// last bound. The table is fixed, so histograms of different clients add up.
pub const LATENCY_BUCKETS: [Duration; 14] = [
    Duration::from_micros(500),
    Duration::from_millis(1),
    Duration::from_micros(2_500),
    Duration::from_millis(5),
    Duration::from_millis(10),
    Duration::from_millis(25),
    Duration::from_millis(50),
    Duration::from_millis(100),
    Duration::from_millis(250),
    Duration::from_millis(500),
    Duration::from_secs(1),
    Duration::from_millis(2_500),
    Duration::from_secs(5),
    Duration::from_secs(10),
];

/// Number of histogram buckets: one per bound plus the overflow bucket.
const BUCKETS: usize = LATENCY_BUCKETS.len() + 1;

/// [`LATENCY_BUCKETS`] in nanoseconds, for the record path.
const BUCKET_NANOS: [u64; LATENCY_BUCKETS.len()] = {
    let mut out = [0u64; LATENCY_BUCKETS.len()];
    let mut i = 0;
    while i < out.len() {
        out[i] = LATENCY_BUCKETS[i].as_nanos() as u64;
        i += 1;
    }
    out
};

/// The window [`Latency::recent_max`] rotates over.
pub const RECENT_MAX_WINDOW: Duration = Duration::from_secs(30);

/// Histogram, total and maxima of a timed operation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Latency {
    /// Number of samples.
    pub count: u64,
    /// Sum of every sample.
    pub sum: Duration,
    /// Largest sample since the client was built.
    pub max: Duration,
    /// Largest sample of the current and the previous
    /// [`RECENT_MAX_WINDOW`]: a spike leaves it within two windows.
    pub recent_max: Duration,
    /// Samples per bucket: `buckets[i]` counts samples above
    /// `LATENCY_BUCKETS[i - 1]` and at most `LATENCY_BUCKETS[i]`; the last
    /// entry counts samples above the last bound. Not cumulative.
    pub buckets: [u64; BUCKETS],
}

impl Latency {
    /// Mean sample, or `None` without samples.
    #[must_use]
    pub fn mean(&self) -> Option<Duration> {
        (self.count > 0).then(|| {
            let nanos = self.sum.as_nanos() / u128::from(self.count);
            Duration::from_nanos(u64::try_from(nanos).unwrap_or(u64::MAX))
        })
    }

    fn add(&mut self, other: &Self) {
        self.count += other.count;
        self.sum += other.sum;
        self.max = self.max.max(other.max);
        self.recent_max = self.recent_max.max(other.recent_max);
        for (ours, theirs) in self.buckets.iter_mut().zip(other.buckets) {
            *ours += theirs;
        }
    }
}

/// Producer counters.
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct ProducerMetrics {
    /// Records the broker acknowledged.
    pub records_sent: u64,
    /// Estimated bytes of the acknowledged records.
    pub bytes_sent: u64,
    /// Batches the broker acknowledged.
    pub batches_sent: u64,
    /// Batches that failed with a terminal error.
    pub errors: u64,
    /// Batch retries.
    pub retries: u64,
    /// Times the broker reported a batch of this producer lost
    /// (`OUT_OF_ORDER_SEQUENCE_NUMBER`, or `UNKNOWN_PRODUCER_ID` while the log
    /// still held the producer's last acknowledged batch).
    pub data_loss_detected: u64,
    /// Estimated encoded bytes of compressed batches.
    pub compressed_bytes: u64,
    /// Estimated bytes of the same batches before compression.
    pub uncompressed_bytes: u64,
    /// Records currently held under `buffer_memory` (a gauge).
    pub buffered_records: u64,
    /// Enqueues waiting for routing, transaction registration or buffer space.
    pub admission: Activity,
    /// Produce requests awaiting a response, including local transport queueing.
    pub producing: Activity,
    /// Time from a batch's first record to its acknowledgement.
    pub send_latency: Latency,
    /// Per-topic counters, sorted by topic. At most
    /// [`DEFAULT_MAX_TRACKED_TOPICS`] topics, plus [`OVERFLOW_TOPIC_KEY`].
    pub topics: Vec<TopicMetrics>,
}

impl ProducerMetrics {
    /// `compressed_bytes / uncompressed_bytes`, or `None` before the first
    /// compressed batch. Below `1.0` the codec saves bytes.
    #[must_use]
    pub fn compression_ratio(&self) -> Option<f64> {
        (self.uncompressed_bytes > 0)
            .then_some(self.compressed_bytes as f64 / self.uncompressed_bytes as f64)
    }

    fn add(&mut self, other: &Self) {
        self.records_sent += other.records_sent;
        self.bytes_sent += other.bytes_sent;
        self.batches_sent += other.batches_sent;
        self.errors += other.errors;
        self.retries += other.retries;
        self.data_loss_detected += other.data_loss_detected;
        self.compressed_bytes += other.compressed_bytes;
        self.uncompressed_bytes += other.uncompressed_bytes;
        self.buffered_records += other.buffered_records;
        self.admission.add(other.admission);
        self.producing.add(other.producing);
        self.send_latency.add(&other.send_latency);
        for theirs in &other.topics {
            match self.topics.iter_mut().find(|t| t.topic == theirs.topic) {
                Some(ours) => {
                    ours.records_sent += theirs.records_sent;
                    ours.bytes_sent += theirs.bytes_sent;
                    ours.errors += theirs.errors;
                }
                None => self.topics.push(theirs.clone()),
            }
        }
        self.topics.sort_unstable_by(|a, b| a.topic.cmp(&b.topic));
    }
}

/// One topic's producer counters.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct TopicMetrics {
    /// Topic name, or [`OVERFLOW_TOPIC_KEY`].
    pub topic: String,
    /// Records the broker acknowledged.
    pub records_sent: u64,
    /// Estimated bytes of the acknowledged records.
    pub bytes_sent: u64,
    /// Batches that failed with a terminal error.
    pub errors: u64,
}

/// Consumer and share-consumer counters.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ConsumerMetrics {
    /// Records handed to the application.
    pub records_received: u64,
    /// Value bytes of the records handed to the application.
    pub bytes_received: u64,
    /// Fetch requests sent.
    pub fetches: u64,
    /// `poll` calls, and `recv` calls that ran the full poll path; a `recv`
    /// served from fetched records is not a round.
    pub polls: u64,
    /// Rounds that returned no record.
    pub empty_polls: u64,
    /// Offset commits (share consumer: acknowledgement commits).
    pub commits: u64,
    /// Errors returned from `poll`/`recv`.
    pub errors: u64,
    /// Assignment changes applied.
    pub rebalances: u64,
    /// Partitions repositioned by a seek.
    pub seeks: u64,
    /// Record batches that failed to decode: CRC mismatch, unknown magic,
    /// out-of-range fields. Each increment also logs a `warn!` naming the
    /// partition and offset.
    pub batch_decode_errors: u64,
    /// Records behind the end of the log, summed over assigned partitions (a
    /// gauge).
    pub lag: u64,
    /// Largest per-partition lag (a gauge).
    pub lag_max: u64,
    /// Assigned partitions (a gauge).
    pub assigned_partitions: u64,
    /// Paused partitions (a gauge).
    pub paused_partitions: u64,
    /// Records fetched and not yet handed out (a gauge).
    pub buffered_records: u64,
    /// Poll or receive rounds currently running.
    pub polling: Activity,
    /// Fetch operations in progress, including connection setup on regular consumers.
    pub fetching: Activity,
    /// Delivery batches running byte transforms or typed deserializers.
    pub decoding: Activity,
    /// Duration of `poll` rounds.
    pub poll_latency: Latency,
    /// Duration of fetch round trips.
    pub fetch_latency: Latency,
    /// Duration of successful offset or acknowledgement commits.
    pub commit_latency: Latency,
    /// Time since a `poll`/`recv` round last started or returned; zero
    /// before the first, which joins the group (a gauge). An idle `recv`
    /// starts a round every second.
    pub last_poll_age: Duration,
    /// The configured `max_poll_interval`; zero without a consumer group.
    /// Alert on `last_poll_age / max_poll_interval` approaching one.
    pub max_poll_interval: Duration,
    /// The assigned partitions with the highest lag, highest first, ties by
    /// topic then partition, when
    /// [`partition_lag_series`](crate::consumer::ConsumerBuilder::partition_lag_series)
    /// is on; empty otherwise. At most the configured cap.
    pub lagging_partitions: Vec<LaggingPartition>,
    /// Assigned partitions left out of [`lagging_partitions`](Self::lagging_partitions):
    /// beyond the cap, or without a known lag yet. Zero while the series are
    /// off.
    pub lag_series_omitted: u64,
}

/// One partition of [`ConsumerMetrics::lagging_partitions`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct LaggingPartition {
    /// Topic name.
    pub topic: String,
    /// Partition number.
    pub partition: crate::PartitionId,
    /// Records between the position and the readable end of the log, from
    /// the watermark the last fetch returned.
    pub lag: u64,
}

/// Rank by lag, highest first, then topic, then partition.
fn lag_rank(a: &(u64, &str, i32), b: &(u64, &str, i32)) -> std::cmp::Ordering {
    b.0.cmp(&a.0)
        .then_with(|| a.1.cmp(b.1))
        .then_with(|| a.2.cmp(&b.2))
}

/// The `cap` partitions with the highest lag of `assigned` partitions whose
/// lag is known, and how many of the `assigned` were left out. Selection is
/// linear; only the kept entries are sorted and copied.
pub(crate) fn top_lagging<'a>(
    known: impl Iterator<Item = (&'a str, i32, u64)>,
    assigned: usize,
    cap: usize,
) -> (Vec<LaggingPartition>, u64) {
    let mut ranked: Vec<(u64, &str, i32)> = known.map(|(t, p, lag)| (lag, t, p)).collect();
    if ranked.len() > cap {
        if cap > 0 {
            ranked.select_nth_unstable_by(cap - 1, lag_rank);
        }
        ranked.truncate(cap);
    }
    ranked.sort_unstable_by(lag_rank);
    let kept: Vec<LaggingPartition> = ranked
        .into_iter()
        .map(|(lag, topic, partition)| LaggingPartition {
            topic: topic.to_string(),
            partition,
            lag,
        })
        .collect();
    let omitted = assigned.saturating_sub(kept.len()) as u64;
    (kept, omitted)
}

/// How close a consumer is to its poll interval; zero without one.
fn poll_pressure(age: Duration, interval: Duration) -> f64 {
    if interval.is_zero() {
        0.0
    } else {
        age.as_secs_f64() / interval.as_secs_f64()
    }
}

impl ConsumerMetrics {
    fn add(&mut self, other: &Self) {
        self.records_received += other.records_received;
        self.bytes_received += other.bytes_received;
        self.fetches += other.fetches;
        self.polls += other.polls;
        self.empty_polls += other.empty_polls;
        self.commits += other.commits;
        self.errors += other.errors;
        self.rebalances += other.rebalances;
        self.seeks += other.seeks;
        self.batch_decode_errors += other.batch_decode_errors;
        self.lag += other.lag;
        self.lag_max = self.lag_max.max(other.lag_max);
        self.assigned_partitions += other.assigned_partitions;
        self.paused_partitions += other.paused_partitions;
        self.buffered_records += other.buffered_records;
        self.polling.add(other.polling);
        self.fetching.add(other.fetching);
        self.decoding.add(other.decoding);
        self.poll_latency.add(&other.poll_latency);
        self.fetch_latency.add(&other.fetch_latency);
        self.commit_latency.add(&other.commit_latency);
        // The pair of the consumer closest to its poll interval.
        let ours = poll_pressure(self.last_poll_age, self.max_poll_interval);
        let theirs = poll_pressure(other.last_poll_age, other.max_poll_interval);
        if theirs > ours || (theirs == ours && other.last_poll_age > self.last_poll_age) {
            self.last_poll_age = other.last_poll_age;
            self.max_poll_interval = other.max_poll_interval;
        }
        self.lag_series_omitted += other.lag_series_omitted;
        if !other.lagging_partitions.is_empty() {
            let mut all = std::mem::take(&mut self.lagging_partitions);
            all.extend(other.lagging_partitions.iter().cloned());
            all.sort_by(|a, b| {
                lag_rank(
                    &(a.lag, a.topic.as_str(), a.partition),
                    &(b.lag, b.topic.as_str(), b.partition),
                )
            });
            // One series per partition: two consumers of one handle can
            // hold the same partition in different groups.
            all.dedup_by(|b, a| a.topic == b.topic && a.partition == b.partition);
            self.lagging_partitions = all;
        }
    }
}

/// Connection-pool counters.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ConnectionMetrics {
    /// Connections opened.
    pub connections_created: u64,
    /// Connections closed.
    pub connections_closed: u64,
    /// Connections that failed.
    pub connection_errors: u64,
    /// Connections open now (a gauge).
    pub active_connections: u64,
    /// Requests held back by a broker throttle (KIP-219).
    pub throttle_delays: u64,
    /// Total time requests were held back by broker throttles, in
    /// milliseconds.
    pub throttle_delay_ms: u64,
    /// Connections closed because a request on them timed out.
    pub stalled_connections: u64,
    /// Coordination requests sent on the shared data connection because the
    /// connection cap left no room for a coordination connection.
    pub coordination_fallbacks: u64,
    /// Operations waiting for a broker quota mute to expire.
    pub throttled: Activity,
    /// TLS handshakes.
    pub tls_handshake_latency: Latency,
    /// SASL/OAUTHBEARER token fetches attempted, by a token provider.
    pub oauth_token_fetches: u64,
    /// SASL/OAUTHBEARER token fetches that failed — what a misconfigured
    /// token endpoint shows as.
    pub oauth_token_fetch_failures: u64,
    /// Successful SASL/OAUTHBEARER token fetches.
    pub oauth_token_fetch_latency: Latency,
    /// Expiry of the cached OAUTHBEARER token, in milliseconds since the Unix
    /// epoch; `0` when unknown (a gauge).
    pub oauth_token_expiry_epoch_ms: u64,
    /// Round-trip time per API, from the request leaving to its response
    /// arriving, for every API that was answered, in API key order.
    pub request_latency: Vec<RequestLatency>,
}

/// One API's entry of [`ConnectionMetrics::request_latency`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RequestLatency {
    /// The API name as the Kafka protocol spells it, such as `"Fetch"`.
    pub api: &'static str,
    /// Round-trip times of its requests.
    pub latency: Latency,
}

impl Metrics {
    /// Add `other`'s client counters (producer and consumer sections) to
    /// these. Connection counters are left alone: clients of one handle share
    /// one pool.
    pub(crate) fn add_client(&mut self, other: &Self) {
        self.producer.add(&other.producer);
        self.consumer.add(&other.consumer);
    }

    /// The snapshot in the Prometheus text exposition format, under
    /// `krafka_*` names: [`prometheus_text_with`](Self::prometheus_text_with)
    /// and [`Naming::Krafka`].
    #[must_use]
    pub fn prometheus_text(&self) -> String {
        self.prometheus_text_with(Naming::Krafka)
    }

    /// The snapshot in the Prometheus text exposition format, under the names
    /// `naming` chooses.
    ///
    /// Timed operations are histograms over [`LATENCY_BUCKETS`], so
    /// `histogram_quantile` works across instances:
    ///
    /// ```text
    /// histogram_quantile(0.99, sum by (le) (rate(krafka_producer_send_latency_seconds_bucket[5m])))
    /// ```
    ///
    /// A client's snapshot labels every series with its `client_id`; the
    /// [`Kafka::metrics`](crate::Kafka::metrics) sum has no client label.
    /// Two clients with the same `client_id` rendered into one scrape
    /// collide: scrape the `Kafka` sum, or give the handles distinct ids.
    /// Label values come only from the `client_id`, topic names, partition
    /// numbers and API names, never from record data.
    #[must_use]
    pub fn prometheus_text_with(&self, naming: Naming) -> String {
        let mut out = String::with_capacity(16 * 1024);
        match naming {
            Naming::Krafka => self.render_krafka(&mut out),
            Naming::OpenTelemetry => self.render_otel(&mut out),
        }
        out
    }

    fn render_krafka(&self, out: &mut String) {
        let client = self
            .client_id
            .as_deref()
            .map(|id| format!("client_id=\"{}\"", escape_label(id)));
        let base: Vec<&str> = client.as_deref().into_iter().collect();
        let plain = braces(&base);

        for m in self.scalars() {
            let kind = match m.kind {
                Kind::Counter => "counter",
                Kind::Gauge => "gauge",
            };
            let _ = writeln!(out, "# HELP {} {}", m.prometheus, m.help);
            let _ = writeln!(out, "# TYPE {} {kind}", m.prometheus);
            let _ = writeln!(out, "{}{plain} {}", m.prometheus, m.value);
        }
        let c = &self.consumer;
        for (name, help, value) in [
            (
                "krafka_consumer_last_poll_age_seconds",
                "Time since a poll or recv round last started or returned.",
                c.last_poll_age,
            ),
            (
                "krafka_consumer_max_poll_interval_seconds",
                "The configured max_poll_interval; 0 without a consumer group.",
                c.max_poll_interval,
            ),
        ] {
            let _ = writeln!(out, "# HELP {name} {help}");
            let _ = writeln!(out, "# TYPE {name} gauge");
            let _ = writeln!(out, "{name}{plain} {}", value.as_secs_f64());
        }
        for m in self.latencies() {
            let name = m.prometheus;
            write_histogram_header(out, &format!("{name}_seconds"), m.help);
            write_histogram(out, &format!("{name}_seconds"), &base, &m.value);
            let _ = writeln!(
                out,
                "# HELP {name}_max_seconds Largest sample of the last 30 to 60 seconds: {}",
                m.help
            );
            let _ = writeln!(out, "# TYPE {name}_max_seconds gauge");
            let _ = writeln!(
                out,
                "{name}_max_seconds{plain} {}",
                m.value.recent_max.as_secs_f64()
            );
        }
        let requests = &self.connections.request_latency;
        if !requests.is_empty() {
            let name = "krafka_request_latency_seconds";
            write_histogram_header(out, name, "Request round-trip time per API.");
            for r in requests {
                let api = format!("api=\"{}\"", r.api);
                let labels: Vec<&str> = base.iter().copied().chain([api.as_str()]).collect();
                write_histogram(out, name, &labels, &r.latency);
            }
            let name = "krafka_request_latency_max_seconds";
            let _ = writeln!(
                out,
                "# HELP {name} Largest round-trip time of the last 30 to 60 seconds, per API."
            );
            let _ = writeln!(out, "# TYPE {name} gauge");
            for r in requests {
                let api = format!("api=\"{}\"", r.api);
                let labels: Vec<&str> = base.iter().copied().chain([api.as_str()]).collect();
                let _ = writeln!(
                    out,
                    "{name}{} {}",
                    braces(&labels),
                    r.latency.recent_max.as_secs_f64()
                );
            }
        }
        if !self.producer.topics.is_empty() {
            type Field = fn(&TopicMetrics) -> u64;
            let families: [(&str, &str, Field); 3] = [
                (
                    "krafka_producer_topic_records_sent_total",
                    "Records the broker acknowledged, per topic.",
                    |t| t.records_sent,
                ),
                (
                    "krafka_producer_topic_bytes_sent_total",
                    "Estimated bytes of the acknowledged records, per topic.",
                    |t| t.bytes_sent,
                ),
                (
                    "krafka_producer_topic_errors_total",
                    "Batches that failed with a terminal error, per topic.",
                    |t| t.errors,
                ),
            ];
            for (name, help, field) in families {
                let _ = writeln!(out, "# HELP {name} {help}");
                let _ = writeln!(out, "# TYPE {name} counter");
                for topic in &self.producer.topics {
                    let topic_label = format!("topic=\"{}\"", escape_label(&topic.topic));
                    let labels: Vec<&str> =
                        base.iter().copied().chain([topic_label.as_str()]).collect();
                    let _ = writeln!(out, "{name}{} {}", braces(&labels), field(topic));
                }
            }
        }
        if !c.lagging_partitions.is_empty() {
            let name = "krafka_consumer_partition_lag";
            let _ = writeln!(
                out,
                "# HELP {name} Records behind the end of the log, for the assigned partitions with the highest lag."
            );
            let _ = writeln!(out, "# TYPE {name} gauge");
            for p in &c.lagging_partitions {
                let tp = format!(
                    "topic=\"{}\",partition=\"{}\"",
                    escape_label(&p.topic),
                    p.partition
                );
                let labels: Vec<&str> = base.iter().copied().chain([tp.as_str()]).collect();
                let _ = writeln!(out, "{name}{} {}", braces(&labels), p.lag);
            }
        }
    }

    /// The OpenTelemetry messaging metrics, as Prometheus names them.
    fn render_otel(&self, out: &mut String) {
        let client = self
            .client_id
            .as_deref()
            .map(|id| format!("messaging_client_id=\"{}\"", escape_label(id)));
        let mut base: Vec<&str> = vec!["messaging_system_name=\"kafka\""];
        base.extend(client.as_deref());
        let with_op = |op: &'static str| -> String { format!("messaging_operation_name=\"{op}\"") };

        let name = "messaging_client_operation_duration_seconds";
        write_histogram_header(
            out,
            name,
            "Duration of messaging operation initiated by a producer or consumer client.",
        );
        for (op, latency) in [
            ("send", &self.producer.send_latency),
            ("poll", &self.consumer.poll_latency),
            ("commit", &self.consumer.commit_latency),
        ] {
            let op = with_op(op);
            let labels: Vec<&str> = base.iter().copied().chain([op.as_str()]).collect();
            write_histogram(out, name, &labels, latency);
        }
        for (name, help, op, value) in [
            (
                "messaging_client_sent_messages_total",
                "Number of messages producer attempted to send to the broker.",
                "send",
                self.producer.records_sent,
            ),
            (
                "messaging_client_consumed_messages_total",
                "Number of messages that were delivered to the application.",
                "poll",
                self.consumer.records_received,
            ),
        ] {
            let op = with_op(op);
            let labels: Vec<&str> = base.iter().copied().chain([op.as_str()]).collect();
            let _ = writeln!(out, "# HELP {name} {help}");
            let _ = writeln!(out, "# TYPE {name} counter");
            let _ = writeln!(out, "{name}{} {value}", braces(&labels));
        }
    }

    /// Every counter and gauge, with its Prometheus name and its KIP-714 name.
    pub(crate) fn scalars(&self) -> Vec<Scalar> {
        let p = &self.producer;
        let c = &self.consumer;
        let n = &self.connections;
        use Kind::{Counter, Gauge};
        use Section::{Connection, Consumer, Producer};
        let s = |section, kind, prometheus, push, help, value| Scalar {
            section,
            kind,
            prometheus,
            push,
            help,
            value,
        };
        vec![
            s(
                Producer,
                Gauge,
                "krafka_producer_admission_active",
                "admission.active",
                "Enqueues waiting for routing, transaction registration or buffer space.",
                p.admission.active,
            ),
            s(
                Producer,
                Gauge,
                "krafka_producer_admission_busy_ms",
                "admission.busy.ms",
                "Current continuous admission interval in milliseconds.",
                u64::try_from(p.admission.busy_for.as_millis()).unwrap_or(u64::MAX),
            ),
            s(
                Producer,
                Gauge,
                "krafka_producer_producing_active",
                "producing.active",
                "Produce requests awaiting a response, including local transport queueing.",
                p.producing.active,
            ),
            s(
                Producer,
                Gauge,
                "krafka_producer_producing_busy_ms",
                "producing.busy.ms",
                "Current continuous producing interval in milliseconds.",
                u64::try_from(p.producing.busy_for.as_millis()).unwrap_or(u64::MAX),
            ),
            s(
                Producer,
                Counter,
                "krafka_producer_records_sent_total",
                "record.send.total",
                "Records the broker acknowledged.",
                p.records_sent,
            ),
            s(
                Producer,
                Counter,
                "krafka_producer_bytes_sent_total",
                "record.byte.total",
                "Estimated bytes of the acknowledged records.",
                p.bytes_sent,
            ),
            s(
                Producer,
                Counter,
                "krafka_producer_batches_sent_total",
                "batch.send.total",
                "Batches the broker acknowledged.",
                p.batches_sent,
            ),
            s(
                Producer,
                Counter,
                "krafka_producer_errors_total",
                "batch.error.total",
                "Batches that failed with a terminal error.",
                p.errors,
            ),
            s(
                Producer,
                Counter,
                "krafka_producer_retries_total",
                "batch.retry.total",
                "Batch retries.",
                p.retries,
            ),
            s(
                Producer,
                Counter,
                "krafka_producer_data_loss_detected_total",
                "data.loss.detected.total",
                "Times the broker reported a batch of this producer lost.",
                p.data_loss_detected,
            ),
            s(
                Producer,
                Counter,
                "krafka_producer_compressed_bytes_total",
                "batch.compressed.byte.total",
                "Estimated encoded bytes of compressed batches.",
                p.compressed_bytes,
            ),
            s(
                Producer,
                Counter,
                "krafka_producer_uncompressed_bytes_total",
                "batch.uncompressed.byte.total",
                "Estimated bytes of the compressed batches before compression.",
                p.uncompressed_bytes,
            ),
            s(
                Producer,
                Gauge,
                "krafka_producer_buffered_records",
                "buffered.records",
                "Records currently held under buffer_memory.",
                p.buffered_records,
            ),
            s(
                Consumer,
                Gauge,
                "krafka_consumer_polling_active",
                "polling.active",
                "Poll or receive rounds currently running.",
                c.polling.active,
            ),
            s(
                Consumer,
                Gauge,
                "krafka_consumer_polling_busy_ms",
                "polling.busy.ms",
                "Current continuous polling interval in milliseconds.",
                u64::try_from(c.polling.busy_for.as_millis()).unwrap_or(u64::MAX),
            ),
            s(
                Consumer,
                Gauge,
                "krafka_consumer_fetching_active",
                "fetching.active",
                "Fetch operations in progress, including connection setup on regular consumers.",
                c.fetching.active,
            ),
            s(
                Consumer,
                Gauge,
                "krafka_consumer_fetching_busy_ms",
                "fetching.busy.ms",
                "Current continuous fetching interval in milliseconds.",
                u64::try_from(c.fetching.busy_for.as_millis()).unwrap_or(u64::MAX),
            ),
            s(
                Consumer,
                Gauge,
                "krafka_consumer_decoding_active",
                "decoding.active",
                "Delivery batches running byte transforms or typed deserializers.",
                c.decoding.active,
            ),
            s(
                Consumer,
                Gauge,
                "krafka_consumer_decoding_busy_ms",
                "decoding.busy.ms",
                "Current continuous decoding interval in milliseconds.",
                u64::try_from(c.decoding.busy_for.as_millis()).unwrap_or(u64::MAX),
            ),
            s(
                Consumer,
                Counter,
                "krafka_consumer_records_received_total",
                "fetch.manager.records.consumed.total",
                "Records handed to the application.",
                c.records_received,
            ),
            s(
                Consumer,
                Counter,
                "krafka_consumer_bytes_received_total",
                "fetch.manager.bytes.consumed.total",
                "Value bytes of the records handed to the application.",
                c.bytes_received,
            ),
            s(
                Consumer,
                Counter,
                "krafka_consumer_fetches_total",
                "fetch.manager.fetch.total",
                "Fetch requests sent.",
                c.fetches,
            ),
            s(
                Consumer,
                Counter,
                "krafka_consumer_polls_total",
                "poll.total",
                "poll/recv rounds.",
                c.polls,
            ),
            s(
                Consumer,
                Counter,
                "krafka_consumer_empty_polls_total",
                "poll.empty.total",
                "Rounds that returned no record.",
                c.empty_polls,
            ),
            s(
                Consumer,
                Counter,
                "krafka_consumer_commits_total",
                "coordinator.commit.total",
                "Offset or acknowledgement commits.",
                c.commits,
            ),
            s(
                Consumer,
                Counter,
                "krafka_consumer_errors_total",
                "error.total",
                "Errors returned from poll/recv.",
                c.errors,
            ),
            s(
                Consumer,
                Counter,
                "krafka_consumer_rebalances_total",
                "coordinator.rebalance.total",
                "Assignment changes applied.",
                c.rebalances,
            ),
            s(
                Consumer,
                Counter,
                "krafka_consumer_seeks_total",
                "seek.total",
                "Partitions repositioned by a seek.",
                c.seeks,
            ),
            s(
                Consumer,
                Counter,
                "krafka_consumer_batch_decode_errors_total",
                "fetch.manager.batch.decode.error.total",
                "Record batches that failed to decode.",
                c.batch_decode_errors,
            ),
            s(
                Consumer,
                Gauge,
                "krafka_consumer_lag",
                "fetch.manager.records.lag.total",
                "Records behind the end of the log, summed over assigned partitions.",
                c.lag,
            ),
            s(
                Consumer,
                Gauge,
                "krafka_consumer_lag_max",
                "fetch.manager.records.lag.max",
                "Largest per-partition lag.",
                c.lag_max,
            ),
            s(
                Consumer,
                Gauge,
                "krafka_consumer_lag_series_omitted",
                "partition.lag.series.omitted",
                "Assigned partitions left out of krafka_consumer_partition_lag.",
                c.lag_series_omitted,
            ),
            s(
                Consumer,
                Gauge,
                "krafka_consumer_assigned_partitions",
                "coordinator.assigned.partitions",
                "Assigned partitions.",
                c.assigned_partitions,
            ),
            s(
                Consumer,
                Gauge,
                "krafka_consumer_paused_partitions",
                "paused.partitions",
                "Paused partitions.",
                c.paused_partitions,
            ),
            s(
                Consumer,
                Gauge,
                "krafka_consumer_buffered_records",
                "buffered.records",
                "Records fetched and not yet handed out.",
                c.buffered_records,
            ),
            s(
                Connection,
                Gauge,
                "krafka_connection_throttled_active",
                "throttled.active",
                "Operations waiting for a broker quota mute to expire.",
                n.throttled.active,
            ),
            s(
                Connection,
                Gauge,
                "krafka_connection_throttled_busy_ms",
                "throttled.busy.ms",
                "Current continuous throttled interval in milliseconds.",
                u64::try_from(n.throttled.busy_for.as_millis()).unwrap_or(u64::MAX),
            ),
            s(
                Connection,
                Counter,
                "krafka_connections_created_total",
                "connection.creation.total",
                "Connections opened.",
                n.connections_created,
            ),
            s(
                Connection,
                Counter,
                "krafka_connections_closed_total",
                "connection.close.total",
                "Connections closed.",
                n.connections_closed,
            ),
            s(
                Connection,
                Counter,
                "krafka_connection_errors_total",
                "connection.error.total",
                "Connections that failed.",
                n.connection_errors,
            ),
            s(
                Connection,
                Gauge,
                "krafka_connections_active",
                "connection.count",
                "Connections open now.",
                n.active_connections,
            ),
            s(
                Connection,
                Counter,
                "krafka_throttle_delays_total",
                "throttle.delay.total",
                "Requests held back by a broker throttle.",
                n.throttle_delays,
            ),
            s(
                Connection,
                Counter,
                "krafka_throttle_delay_ms_total",
                "throttle.delay.ms.total",
                "Milliseconds requests were held back by broker throttles.",
                n.throttle_delay_ms,
            ),
            s(
                Connection,
                Counter,
                "krafka_connections_stalled_total",
                "connection.stalled.total",
                "Connections closed because a request on them timed out.",
                n.stalled_connections,
            ),
            s(
                Connection,
                Counter,
                "krafka_coordination_fallbacks_total",
                "coordination.fallback.total",
                "Coordination requests sent on the data connection at the connection cap.",
                n.coordination_fallbacks,
            ),
            s(
                Connection,
                Counter,
                "krafka_oauth_token_fetches_total",
                "oauth.token.fetch.total",
                "SASL/OAUTHBEARER token fetches attempted.",
                n.oauth_token_fetches,
            ),
            s(
                Connection,
                Counter,
                "krafka_oauth_token_fetch_failures_total",
                "oauth.token.fetch.failure.total",
                "SASL/OAUTHBEARER token fetches that failed.",
                n.oauth_token_fetch_failures,
            ),
            s(
                Connection,
                Gauge,
                "krafka_oauth_token_expiry_epoch_ms",
                "oauth.token.expiry.epoch.ms",
                "Expiry of the cached OAUTHBEARER token, ms since the Unix epoch; 0 when unknown.",
                n.oauth_token_expiry_epoch_ms,
            ),
        ]
    }

    /// Every timed operation, with its Prometheus base name and its KIP-714
    /// name.
    pub(crate) fn latencies(&self) -> Vec<Timed> {
        use Section::{Connection, Consumer, Producer};
        let t = |section, prometheus, push, help, value| Timed {
            section,
            prometheus,
            push,
            help,
            value,
        };
        vec![
            t(
                Producer,
                "krafka_producer_send_latency",
                "record.send.latency",
                "Time from a batch's first record to its acknowledgement.",
                self.producer.send_latency,
            ),
            t(
                Consumer,
                "krafka_consumer_poll_latency",
                "poll.latency",
                "Duration of poll rounds.",
                self.consumer.poll_latency,
            ),
            t(
                Consumer,
                "krafka_consumer_fetch_latency",
                "fetch.manager.fetch.latency",
                "Duration of fetch round trips.",
                self.consumer.fetch_latency,
            ),
            t(
                Consumer,
                "krafka_consumer_commit_latency",
                "commit.latency",
                "Duration of successful offset or acknowledgement commits.",
                self.consumer.commit_latency,
            ),
            t(
                Connection,
                "krafka_tls_handshake_latency",
                "tls.handshake.latency",
                "TLS handshakes.",
                self.connections.tls_handshake_latency,
            ),
            t(
                Connection,
                "krafka_oauth_token_fetch_latency",
                "oauth.token.fetch.latency",
                "Successful SASL/OAUTHBEARER token fetches.",
                self.connections.oauth_token_fetch_latency,
            ),
        ]
    }
}

/// Which part of a snapshot a metric comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Section {
    Producer,
    Consumer,
    Connection,
}

/// Counter (monotonic) or gauge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Counter,
    Gauge,
}

/// One counter or gauge of a snapshot.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Scalar {
    pub(crate) section: Section,
    pub(crate) kind: Kind,
    pub(crate) prometheus: &'static str,
    /// The KIP-714 name below `<prefix>.<client type>.`.
    pub(crate) push: &'static str,
    pub(crate) help: &'static str,
    pub(crate) value: u64,
}

/// One timed operation of a snapshot.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Timed {
    pub(crate) section: Section,
    pub(crate) prometheus: &'static str,
    /// The KIP-714 name below `<prefix>.<client type>.`; `.avg` and `.max`
    /// are appended.
    pub(crate) push: &'static str,
    pub(crate) help: &'static str,
    pub(crate) value: Latency,
}

/// Escape a Prometheus label value: backslash, double quote and newline as
/// the format defines them, any other unprintable character as `\\u{..}`.
fn escape_label(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            c if crate::util::is_unprintable(c) => {
                out.push('\\');
                out.extend(c.escape_default());
            }
            other => out.push(other),
        }
    }
    out
}

/// `{a,b}`, or nothing without labels.
fn braces(labels: &[&str]) -> String {
    if labels.is_empty() {
        String::new()
    } else {
        format!("{{{}}}", labels.join(","))
    }
}

fn write_histogram_header(out: &mut String, name: &str, help: &str) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} histogram");
}

/// One histogram's cumulative `_bucket` series, `_sum` and `_count`. The
/// `+Inf` bucket and `_count` are the same number.
fn write_histogram(out: &mut String, name: &str, labels: &[&str], latency: &Latency) {
    let mut cumulative = 0u64;
    for (i, count) in latency.buckets.iter().enumerate() {
        cumulative += count;
        let le = LATENCY_BUCKETS
            .get(i)
            .map_or_else(|| "+Inf".to_string(), |b| b.as_secs_f64().to_string());
        let le = format!("le=\"{le}\"");
        let with_le: Vec<&str> = labels.iter().copied().chain([le.as_str()]).collect();
        let _ = writeln!(out, "{name}_bucket{} {cumulative}", braces(&with_le));
    }
    let plain = braces(labels);
    let _ = writeln!(out, "{name}_sum{plain} {}", latency.sum.as_secs_f64());
    let _ = writeln!(out, "{name}_count{plain} {cumulative}");
}

/// Which metric names [`Metrics::prometheus_text_with`] renders.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Naming {
    /// Every metric, under `krafka_*` names. The default.
    #[default]
    Krafka,
    /// Only the OpenTelemetry messaging client metrics, as Prometheus names
    /// them: `messaging_client_operation_duration_seconds` (a histogram over
    /// the send, poll and commit operations),
    /// `messaging_client_sent_messages_total` and
    /// `messaging_client_consumed_messages_total`, labelled
    /// `messaging_system_name="kafka"`, `messaging_operation_name` and
    /// `messaging_client_id`. These conventions are in Development status as
    /// of 2026-12-16 and may change; append this rendering to
    /// [`Naming::Krafka`] when a dashboard needs both.
    OpenTelemetry,
}

/// The id a broker assigns a client for KIP-714 telemetry, as Java's
/// `clientInstanceId(Duration)` returns it. Operators find a client's pushed
/// metrics by it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ClientInstanceId([u8; 16]);

impl ClientInstanceId {
    pub(crate) fn new(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    /// The 16 bytes of the UUID.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }
}

/// The canonical UUID form, `8-4-4-4-12` lowercase hex digits.
impl std::fmt::Display for ClientInstanceId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (i, byte) in self.0.iter().enumerate() {
            if matches!(i, 4 | 6 | 8 | 10) {
                f.write_str("-")?;
            }
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

// ── Where a client's snapshot comes from ────────────────────────────────────

/// Everything one client's [`Metrics`] is read from. `metrics()` and the
/// KIP-714 reporter both call [`snapshot`](Self::snapshot).
pub(crate) struct MetricsSource {
    client_id: String,
    pool: Arc<ConnectionPool>,
    metadata: Arc<crate::metadata::ClusterMetadata>,
    producer: Option<Arc<ProducerRecorder>>,
    consumer: Option<Arc<ConsumerRecorder>>,
    /// The client's own state, read at snapshot time; set once after build.
    probe: std::sync::OnceLock<Box<dyn Probe>>,
}

/// What a snapshot reads from a client's state rather than from its
/// recorders. Called without any client lock held; must do no I/O.
pub(crate) trait Probe: Send + Sync {
    /// The lag series, when the client keeps them.
    fn lagging_partitions(&self) -> Option<(Vec<LaggingPartition>, u64)> {
        None
    }

    /// Fill the client's part of `health`: closed, fatal and group state.
    fn health(&self, health: &mut Health);
}

impl MetricsSource {
    /// A producer's source, registered with `kafka` for
    /// [`Kafka::metrics`](crate::Kafka::metrics).
    pub(crate) fn producer(kafka: &crate::Kafka, recorder: Arc<ProducerRecorder>) -> Arc<Self> {
        Self::register(kafka, Some(recorder), None)
    }

    /// A consumer's or share consumer's source, registered with `kafka`.
    pub(crate) fn consumer(kafka: &crate::Kafka, recorder: Arc<ConsumerRecorder>) -> Arc<Self> {
        Self::register(kafka, None, Some(recorder))
    }

    /// An admin client's source: connection counters only.
    pub(crate) fn admin(kafka: &crate::Kafka) -> Arc<Self> {
        Arc::new(Self {
            client_id: kafka.client_id().to_string(),
            pool: Arc::clone(kafka.pool()),
            metadata: Arc::clone(kafka.metadata()),
            producer: None,
            consumer: None,
            probe: std::sync::OnceLock::new(),
        })
    }

    fn register(
        kafka: &crate::Kafka,
        producer: Option<Arc<ProducerRecorder>>,
        consumer: Option<Arc<ConsumerRecorder>>,
    ) -> Arc<Self> {
        let source = Arc::new(Self {
            client_id: kafka.client_id().to_string(),
            pool: Arc::clone(kafka.pool()),
            metadata: Arc::clone(kafka.metadata()),
            producer,
            consumer,
            probe: std::sync::OnceLock::new(),
        });
        kafka.register_metrics(&source);
        source
    }

    /// The client's `client_id`.
    pub(crate) fn client_id(&self) -> &str {
        &self.client_id
    }

    pub(crate) fn cluster_id(&self) -> Option<&str> {
        self.pool.cluster_id()
    }

    /// Attach the client's state. Later calls are ignored.
    pub(crate) fn set_probe(&self, probe: impl Probe + 'static) {
        let _ = self.probe.set(Box::new(probe));
    }

    /// The client's [`Health`]. Reads atomics and short-lived locks only.
    pub(crate) fn health(&self) -> Health {
        let mut health = Health::connectivity(&self.pool, &self.metadata);
        if let Some(consumer) = &self.consumer {
            let now = Instant::now();
            health.last_poll_age = consumer.last_poll_age(now);
            health.last_commit_age = consumer.last_commit_age(now);
            let interval = consumer.max_poll_interval();
            health.max_poll_interval = (!interval.is_zero()).then_some(interval);
        }
        if let Some(probe) = self.probe.get() {
            probe.health(&mut health);
        }
        health
    }

    /// The client's own counters: no connections, no client id.
    pub(crate) fn client_counters(&self) -> Metrics {
        let mut consumer = self
            .consumer
            .as_ref()
            .map(|c| c.snapshot())
            .unwrap_or_default();
        if let Some((series, omitted)) = self.probe.get().and_then(|p| p.lagging_partitions()) {
            consumer.lagging_partitions = series;
            consumer.lag_series_omitted = omitted;
        }
        Metrics {
            client_id: None,
            producer: self
                .producer
                .as_ref()
                .map(|p| p.snapshot())
                .unwrap_or_default(),
            consumer,
            connections: ConnectionMetrics::default(),
        }
    }

    /// The client's [`Metrics`].
    pub(crate) fn snapshot(&self) -> Metrics {
        let mut metrics = self.client_counters();
        metrics.client_id = Some(self.client_id.clone());
        metrics.connections = self.pool.metrics();
        metrics
    }
}

impl std::fmt::Debug for MetricsSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MetricsSource")
            .field("client_id", &self.client_id)
            .finish_non_exhaustive()
    }
}

// ── Recorders: what the clients write ───────────────────────────────────────

/// A monotonic counter.
#[derive(Debug, Default)]
pub(crate) struct Counter(AtomicU64);

impl Counter {
    #[inline]
    pub(crate) fn inc(&self) {
        self.add(1);
    }

    #[inline]
    pub(crate) fn add(&self, n: u64) {
        self.0.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

/// A value that goes up and down; `dec` saturates at zero.
#[derive(Debug, Default)]
pub(crate) struct Gauge(AtomicU64);

impl Gauge {
    #[inline]
    pub(crate) fn set(&self, value: u64) {
        self.0.store(value, Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }

    #[inline]
    pub(crate) fn inc(&self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }

    /// Decrement, never below zero. Reaching zero early is a krafka bug: an
    /// unmatched `inc`/`dec` pair, logged at `warn`.
    #[inline]
    pub(crate) fn dec(&self) {
        let result = self
            .0
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |v| v.checked_sub(1));
        if result.is_err() {
            tracing::warn!("krafka bug: a gauge was decremented below zero");
        }
    }

    /// Subtract `n`, never below zero. Going below zero is a krafka bug, as
    /// for [`dec`](Self::dec).
    #[inline]
    pub(crate) fn sub(&self, n: u64) {
        let result = self
            .0
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |v| v.checked_sub(n));
        if result.is_err() {
            tracing::warn!("krafka bug: a gauge was decremented below zero");
        }
    }
}

/// Bits of a window slot that hold the maximum, in nanoseconds (about 18
/// minutes; longer samples saturate). The bits above hold the window epoch.
const SLOT_MAX_BITS: u32 = 40;
const SLOT_MAX_MASK: u64 = (1 << SLOT_MAX_BITS) - 1;
const SLOT_EPOCH_MASK: u64 = (1 << (64 - SLOT_MAX_BITS)) - 1;

/// Histogram, sum and maxima of a timed operation. Recording is a binary
/// search over a fixed table and a few `Relaxed` atomic operations: no lock,
/// no allocation.
#[derive(Debug)]
pub(crate) struct LatencyRecorder {
    buckets: [AtomicU64; BUCKETS],
    sum_nanos: AtomicU64,
    max_nanos: AtomicU64,
    /// Two window slots, by epoch parity, each `epoch << 40 | max`.
    window: [AtomicU64; 2],
    /// Where window epochs are counted from.
    origin: Instant,
}

impl Default for LatencyRecorder {
    fn default() -> Self {
        Self {
            buckets: Default::default(),
            sum_nanos: AtomicU64::new(0),
            max_nanos: AtomicU64::new(0),
            window: Default::default(),
            origin: Instant::now(),
        }
    }
}

impl LatencyRecorder {
    #[inline]
    pub(crate) fn record(&self, duration: Duration) {
        self.record_at(duration, Instant::now());
    }

    /// Record a sample that ended at `now`.
    #[inline]
    pub(crate) fn record_at(&self, duration: Duration, now: Instant) {
        let nanos = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
        let bucket = BUCKET_NANOS.partition_point(|&bound| bound < nanos);
        if let Some(b) = self.buckets.get(bucket) {
            b.fetch_add(1, Ordering::Relaxed);
        }
        self.sum_nanos.fetch_add(nanos, Ordering::Relaxed);
        self.max_nanos.fetch_max(nanos, Ordering::Relaxed);

        let epoch = self.epoch(now);
        let packed = (epoch << SLOT_MAX_BITS) | nanos.min(SLOT_MAX_MASK);
        let slot = &self.window[(epoch & 1) as usize];
        // A slot still holding an older epoch starts over.
        let _ = slot.try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
            (current >> SLOT_MAX_BITS != epoch
                || current & SLOT_MAX_MASK < nanos.min(SLOT_MAX_MASK))
            .then_some(packed)
        });
    }

    #[inline]
    fn epoch(&self, now: Instant) -> u64 {
        (now.saturating_duration_since(self.origin).as_secs() / RECENT_MAX_WINDOW.as_secs())
            & SLOT_EPOCH_MASK
    }

    /// Time from now until the returned guard is dropped.
    #[inline]
    pub(crate) fn start(&self) -> LatencyTimer<'_> {
        LatencyTimer {
            recorder: self,
            started: Instant::now(),
        }
    }

    /// The largest sample of the current and the previous window at `now`.
    fn recent_max(&self, now: Instant) -> Duration {
        let epoch = self.epoch(now);
        let previous = epoch.wrapping_sub(1) & SLOT_EPOCH_MASK;
        let max = self
            .window
            .iter()
            .map(|slot| slot.load(Ordering::Relaxed))
            .filter(|v| {
                let e = v >> SLOT_MAX_BITS;
                e == epoch || e == previous
            })
            .map(|v| v & SLOT_MAX_MASK)
            .max()
            .unwrap_or(0);
        Duration::from_nanos(max)
    }

    pub(crate) fn snapshot(&self) -> Latency {
        self.snapshot_at(Instant::now())
    }

    pub(crate) fn snapshot_at(&self, now: Instant) -> Latency {
        let buckets: [u64; BUCKETS] =
            std::array::from_fn(|i| self.buckets[i].load(Ordering::Relaxed));
        Latency {
            count: buckets.iter().sum(),
            sum: Duration::from_nanos(self.sum_nanos.load(Ordering::Relaxed)),
            max: Duration::from_nanos(self.max_nanos.load(Ordering::Relaxed)),
            recent_max: self.recent_max(now),
            buckets,
        }
    }
}

/// Records the time since [`LatencyRecorder::start`] when dropped.
pub(crate) struct LatencyTimer<'a> {
    recorder: &'a LatencyRecorder,
    started: Instant,
}

impl Drop for LatencyTimer<'_> {
    fn drop(&mut self) {
        let now = Instant::now();
        self.recorder
            .record_at(now.saturating_duration_since(self.started), now);
    }
}

/// One latency histogram per API the client speaks, indexed by API key.
#[derive(Debug)]
pub(crate) struct RequestLatencies {
    /// One recorder per entry of the supported-API table.
    slots: Box<[LatencyRecorder]>,
    /// API key to slot; `u8::MAX` for an API without one.
    index: [u8; 128],
}

impl Default for RequestLatencies {
    fn default() -> Self {
        let apis = crate::protocol::versions::SUPPORTED_API_VERSIONS;
        let mut index = [u8::MAX; 128];
        for (slot, api) in apis.iter().enumerate() {
            if let (Some(i), Ok(slot)) = (
                usize::try_from(api.api_key)
                    .ok()
                    .filter(|i| *i < index.len()),
                u8::try_from(slot),
            ) {
                index[i] = slot;
            }
        }
        Self {
            slots: apis.iter().map(|_| LatencyRecorder::default()).collect(),
            index,
        }
    }
}

impl RequestLatencies {
    #[inline]
    pub(crate) fn record_at(&self, api: crate::protocol::ApiKey, rtt: Duration, now: Instant) {
        let slot = usize::try_from(api.to_i16())
            .ok()
            .and_then(|key| self.index.get(key))
            .and_then(|slot| self.slots.get(usize::from(*slot)));
        if let Some(slot) = slot {
            slot.record_at(rtt, now);
        }
    }

    fn snapshot(&self) -> Vec<RequestLatency> {
        let now = Instant::now();
        let mut out: Vec<RequestLatency> = crate::protocol::versions::SUPPORTED_API_VERSIONS
            .iter()
            .zip(self.slots.iter())
            .map(|(api, slot)| (api, slot.snapshot_at(now)))
            .filter(|(_, latency)| latency.count > 0)
            .map(|(api, latency)| RequestLatency {
                api: api.api,
                latency,
            })
            .collect();
        out.sort_by_key(|r| r.api);
        out
    }
}

/// An instant stored in one atomic, as nanoseconds since the recorder was
/// built; zero until first marked.
#[derive(Debug)]
pub(crate) struct Stamp {
    origin: Instant,
    at: AtomicU64,
}

impl Default for Stamp {
    fn default() -> Self {
        Self {
            origin: Instant::now(),
            at: AtomicU64::new(0),
        }
    }
}

impl Stamp {
    #[inline]
    pub(crate) fn mark(&self) {
        self.mark_at(Instant::now());
    }

    #[inline]
    pub(crate) fn mark_at(&self, now: Instant) {
        let since = now.saturating_duration_since(self.origin);
        let nanos = u64::try_from(since.as_nanos()).unwrap_or(u64::MAX - 1);
        self.at.store(nanos.saturating_add(1), Ordering::Relaxed);
    }

    /// Time since the last mark, or `None` before the first.
    pub(crate) fn age(&self, now: Instant) -> Option<Duration> {
        match self.at.load(Ordering::Relaxed) {
            0 => None,
            at => Some(
                now.saturating_duration_since(self.origin)
                    .saturating_sub(Duration::from_nanos(at - 1)),
            ),
        }
    }
}

/// Per-topic producer counters.
#[derive(Debug, Default)]
struct TopicRecorder {
    records_sent: Counter,
    bytes_sent: Counter,
    errors: Counter,
}

/// What a producer writes.
///
/// Per-topic counters sit in a lock-free [`arc_swap::ArcSwap`] map: the hot
/// path is a `load()` and a hash lookup. Only a new topic takes the write
/// mutex and publishes a copy-on-write map. Topics beyond the cap fold into
/// [`OVERFLOW_TOPIC_KEY`].
#[derive(Debug)]
pub(crate) struct ProducerRecorder {
    pub(crate) records_sent: Counter,
    pub(crate) bytes_sent: Counter,
    pub(crate) batches_sent: Counter,
    pub(crate) errors: Counter,
    pub(crate) retries: Counter,
    pub(crate) data_loss_detected: Counter,
    pub(crate) compressed_bytes: Counter,
    pub(crate) uncompressed_bytes: Counter,
    pub(crate) buffered_records: Gauge,
    pub(crate) admission: ActivityRecorder,
    pub(crate) producing: ActivityRecorder,
    pub(crate) send_latency: LatencyRecorder,
    topics: arc_swap::ArcSwap<AHashMap<String, Arc<TopicRecorder>>>,
    topic_write_lock: parking_lot::Mutex<()>,
    max_tracked_topics: usize,
}

impl Default for ProducerRecorder {
    fn default() -> Self {
        Self::with_max_tracked_topics(DEFAULT_MAX_TRACKED_TOPICS)
    }
}

impl ProducerRecorder {
    pub(crate) fn with_max_tracked_topics(max_tracked_topics: usize) -> Self {
        Self {
            records_sent: Counter::default(),
            bytes_sent: Counter::default(),
            batches_sent: Counter::default(),
            errors: Counter::default(),
            retries: Counter::default(),
            data_loss_detected: Counter::default(),
            compressed_bytes: Counter::default(),
            uncompressed_bytes: Counter::default(),
            buffered_records: Gauge::default(),
            admission: ActivityRecorder::default(),
            producing: ActivityRecorder::default(),
            send_latency: LatencyRecorder::default(),
            topics: arc_swap::ArcSwap::from_pointee(AHashMap::new()),
            topic_write_lock: parking_lot::Mutex::new(()),
            max_tracked_topics,
        }
    }

    #[inline]
    fn with_topic(&self, topic: &str, f: impl FnOnce(&TopicRecorder)) {
        let map = self.topics.load();
        if let Some(m) = map.get(topic) {
            f(m);
            return;
        }
        if Self::named_topic_count(&map) >= self.max_tracked_topics
            && let Some(m) = map.get(OVERFLOW_TOPIC_KEY)
        {
            f(m);
            return;
        }
        drop(map);
        f(&self.register_topic(topic));
    }

    #[inline]
    fn named_topic_count(map: &AHashMap<String, Arc<TopicRecorder>>) -> usize {
        map.len() - usize::from(map.contains_key(OVERFLOW_TOPIC_KEY))
    }

    /// Register `topic` (or resolve the overflow bucket) under the write lock,
    /// re-checking the map so two threads racing on one new topic share it.
    #[cold]
    fn register_topic(&self, topic: &str) -> Arc<TopicRecorder> {
        let _write = self.topic_write_lock.lock();
        let current = self.topics.load();
        if let Some(m) = current.get(topic) {
            return Arc::clone(m);
        }
        let key = if Self::named_topic_count(&current) >= self.max_tracked_topics {
            OVERFLOW_TOPIC_KEY
        } else {
            topic
        };
        if let Some(m) = current.get(key) {
            return Arc::clone(m);
        }
        let entry = Arc::new(TopicRecorder::default());
        let mut next = (**current).clone();
        next.insert(key.to_string(), Arc::clone(&entry));
        self.topics.store(Arc::new(next));
        entry
    }

    /// An acknowledged batch of `records` records and `bytes` bytes.
    #[inline]
    pub(crate) fn record_batch_for_topic(&self, topic: &str, records: u64, bytes: u64) {
        self.batches_sent.inc();
        self.records_sent.add(records);
        self.bytes_sent.add(bytes);
        self.with_topic(topic, |m| {
            m.records_sent.add(records);
            m.bytes_sent.add(bytes);
        });
    }

    /// A batch that failed with a terminal error.
    #[inline]
    pub(crate) fn record_error_for_topic(&self, topic: &str) {
        self.errors.inc();
        self.with_topic(topic, |m| m.errors.inc());
    }

    #[inline]
    pub(crate) fn record_retry(&self) {
        self.retries.inc();
    }

    /// Estimated bytes before and after compression of one compressed batch.
    #[inline]
    pub(crate) fn record_compression(&self, compressed: u64, uncompressed: u64) {
        self.compressed_bytes.add(compressed);
        self.uncompressed_bytes.add(uncompressed);
    }

    pub(crate) fn snapshot(&self) -> ProducerMetrics {
        let mut topics: Vec<TopicMetrics> = self
            .topics
            .load()
            .iter()
            .map(|(topic, m)| TopicMetrics {
                topic: topic.clone(),
                records_sent: m.records_sent.get(),
                bytes_sent: m.bytes_sent.get(),
                errors: m.errors.get(),
            })
            .collect();
        topics.sort_unstable_by(|a, b| a.topic.cmp(&b.topic));
        ProducerMetrics {
            records_sent: self.records_sent.get(),
            bytes_sent: self.bytes_sent.get(),
            batches_sent: self.batches_sent.get(),
            errors: self.errors.get(),
            retries: self.retries.get(),
            data_loss_detected: self.data_loss_detected.get(),
            compressed_bytes: self.compressed_bytes.get(),
            uncompressed_bytes: self.uncompressed_bytes.get(),
            buffered_records: self.buffered_records.get(),
            admission: self.admission.snapshot(),
            producing: self.producing.snapshot(),
            send_latency: self.send_latency.snapshot(),
            topics,
        }
    }
}

/// What a consumer or share consumer writes.
#[derive(Debug, Default)]
pub(crate) struct ConsumerRecorder {
    pub(crate) records_received: Counter,
    pub(crate) bytes_received: Counter,
    pub(crate) fetches: Counter,
    pub(crate) polls: Counter,
    pub(crate) empty_polls: Counter,
    pub(crate) commits: Counter,
    pub(crate) errors: Counter,
    pub(crate) rebalances: Counter,
    pub(crate) seeks: Counter,
    pub(crate) batch_decode_errors: Counter,
    pub(crate) lag: Gauge,
    pub(crate) lag_max: Gauge,
    pub(crate) assigned_partitions: Gauge,
    pub(crate) paused_partitions: Gauge,
    pub(crate) buffered_records: Gauge,
    pub(crate) polling: ActivityRecorder,
    pub(crate) fetching: ActivityRecorder,
    pub(crate) decoding: ActivityRecorder,
    pub(crate) poll_latency: LatencyRecorder,
    pub(crate) fetch_latency: LatencyRecorder,
    pub(crate) commit_latency: LatencyRecorder,
    /// When a poll or recv round last started or returned.
    last_poll: Stamp,
    /// When a commit last succeeded.
    last_commit: Stamp,
    /// The configured `max_poll_interval`; zero without a group.
    max_poll_interval: Duration,
}

/// Marks a poll round's start when made and its return when dropped.
#[must_use]
pub(crate) struct PollRound<'a>(&'a Stamp);

impl Drop for PollRound<'_> {
    fn drop(&mut self) {
        self.0.mark();
    }
}

impl ConsumerRecorder {
    /// A recorder for a consumer whose group expects a poll at least every
    /// `max_poll_interval`; zero without a group.
    pub(crate) fn new(max_poll_interval: Duration) -> Self {
        Self {
            max_poll_interval,
            ..Self::default()
        }
    }

    /// A poll or recv round: marked now and when the guard drops.
    #[inline]
    pub(crate) fn poll_round(&self) -> PollRound<'_> {
        self.last_poll.mark();
        PollRound(&self.last_poll)
    }

    /// A record handed out from the buffer without a poll round.
    #[inline]
    pub(crate) fn note_poll_at(&self, now: Instant) {
        self.last_poll.mark_at(now);
    }

    /// A commit that succeeded after `elapsed`.
    #[inline]
    pub(crate) fn record_commit_success(&self, elapsed: Duration) {
        self.commit_latency.record(elapsed);
        self.last_commit.mark();
    }

    /// Time since a poll round last started or returned; `None` before the
    /// first, when the consumer has not joined a group and nothing waits on it.
    pub(crate) fn last_poll_age(&self, now: Instant) -> Option<Duration> {
        self.last_poll.age(now)
    }

    pub(crate) fn last_commit_age(&self, now: Instant) -> Option<Duration> {
        self.last_commit.age(now)
    }

    pub(crate) fn max_poll_interval(&self) -> Duration {
        self.max_poll_interval
    }

    /// `n` partitions repositioned.
    #[inline]
    pub(crate) fn record_seek(&self, n: u64) {
        self.seeks.add(n);
    }

    /// Records handed to the application.
    #[inline]
    pub(crate) fn record_receive(&self, records: u64, bytes: u64) {
        self.records_received.add(records);
        self.bytes_received.add(bytes);
    }

    #[inline]
    pub(crate) fn record_fetch(&self) {
        self.fetches.inc();
    }

    #[inline]
    pub(crate) fn record_batch_decode_error(&self) {
        self.batch_decode_errors.inc();
    }

    #[inline]
    pub(crate) fn record_commit(&self) {
        self.commits.inc();
    }

    #[inline]
    pub(crate) fn record_error(&self) {
        self.errors.inc();
    }

    pub(crate) fn snapshot(&self) -> ConsumerMetrics {
        ConsumerMetrics {
            records_received: self.records_received.get(),
            bytes_received: self.bytes_received.get(),
            fetches: self.fetches.get(),
            polls: self.polls.get(),
            empty_polls: self.empty_polls.get(),
            commits: self.commits.get(),
            errors: self.errors.get(),
            rebalances: self.rebalances.get(),
            seeks: self.seeks.get(),
            batch_decode_errors: self.batch_decode_errors.get(),
            lag: self.lag.get(),
            lag_max: self.lag_max.get(),
            assigned_partitions: self.assigned_partitions.get(),
            paused_partitions: self.paused_partitions.get(),
            buffered_records: self.buffered_records.get(),
            polling: self.polling.snapshot(),
            fetching: self.fetching.snapshot(),
            decoding: self.decoding.snapshot(),
            poll_latency: self.poll_latency.snapshot(),
            fetch_latency: self.fetch_latency.snapshot(),
            commit_latency: self.commit_latency.snapshot(),
            last_poll_age: self.last_poll_age(Instant::now()).unwrap_or_default(),
            max_poll_interval: self.max_poll_interval,
            lagging_partitions: Vec::new(),
            lag_series_omitted: 0,
        }
    }
}

/// What a connection pool writes.
#[derive(Debug, Default)]
pub(crate) struct ConnectionRecorder {
    pub(crate) connections_created: Counter,
    pub(crate) connections_closed: Counter,
    pub(crate) connection_errors: Counter,
    pub(crate) active_connections: Gauge,
    pub(crate) throttle_delays: Counter,
    pub(crate) throttle_delay_ms: Counter,
    pub(crate) stalled_connections: Counter,
    pub(crate) coordination_fallbacks: Counter,
    pub(crate) throttled: ActivityRecorder,
    pub(crate) tls_handshake_latency: LatencyRecorder,
    pub(crate) oauth_token_fetches: Counter,
    pub(crate) oauth_token_fetch_failures: Counter,
    pub(crate) oauth_token_fetch_latency: LatencyRecorder,
    pub(crate) oauth_token_expiry_epoch_ms: Gauge,
    pub(crate) request_latency: RequestLatencies,
}

impl ConnectionRecorder {
    #[inline]
    pub(crate) fn record_connect(&self) {
        self.connections_created.inc();
        self.active_connections.inc();
    }

    #[inline]
    pub(crate) fn record_close(&self) {
        self.connections_closed.inc();
        self.active_connections.dec();
    }

    #[inline]
    pub(crate) fn record_error(&self) {
        self.connection_errors.inc();
    }

    #[inline]
    pub(crate) fn record_throttle_delay(&self, delay: Duration) {
        self.throttle_delays.inc();
        self.throttle_delay_ms
            .add(u64::try_from(delay.as_millis()).unwrap_or(u64::MAX));
    }

    #[inline]
    pub(crate) fn record_stalled_connection(&self) {
        self.stalled_connections.inc();
    }

    #[inline]
    pub(crate) fn record_coordination_fallback(&self) {
        self.coordination_fallbacks.inc();
    }

    #[inline]
    pub(crate) fn record_tls_handshake(&self, duration: Duration) {
        self.tls_handshake_latency.record(duration);
    }

    /// A successful SASL/OAUTHBEARER token fetch; `expiry_epoch_ms` is `None`
    /// when the identity provider returned no `expires_in`.
    #[inline]
    pub(crate) fn record_oauth_token_fetch(
        &self,
        duration: Duration,
        expiry_epoch_ms: Option<i64>,
    ) {
        self.oauth_token_fetches.inc();
        self.oauth_token_fetch_latency.record(duration);
        self.oauth_token_expiry_epoch_ms
            .set(expiry_epoch_ms.unwrap_or(0).max(0) as u64);
    }

    /// A failed token fetch. The cached expiry stays: the previous token may
    /// still be valid.
    #[inline]
    pub(crate) fn record_oauth_token_fetch_failure(&self) {
        self.oauth_token_fetches.inc();
        self.oauth_token_fetch_failures.inc();
    }

    pub(crate) fn snapshot(&self) -> ConnectionMetrics {
        ConnectionMetrics {
            connections_created: self.connections_created.get(),
            connections_closed: self.connections_closed.get(),
            connection_errors: self.connection_errors.get(),
            active_connections: self.active_connections.get(),
            throttle_delays: self.throttle_delays.get(),
            throttle_delay_ms: self.throttle_delay_ms.get(),
            stalled_connections: self.stalled_connections.get(),
            coordination_fallbacks: self.coordination_fallbacks.get(),
            throttled: self.throttled.snapshot(),
            tls_handshake_latency: self.tls_handshake_latency.snapshot(),
            oauth_token_fetches: self.oauth_token_fetches.get(),
            oauth_token_fetch_failures: self.oauth_token_fetch_failures.get(),
            oauth_token_fetch_latency: self.oauth_token_fetch_latency.snapshot(),
            oauth_token_expiry_epoch_ms: self.oauth_token_expiry_epoch_ms.get(),
            request_latency: self.request_latency.snapshot(),
        }
    }
}

#[cfg(all(test, feature = "test-broker"))]
mod broker_tests;

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    fn producer_snapshot(records: u64, client_id: Option<&str>) -> Metrics {
        let recorder = ProducerRecorder::default();
        recorder.record_batch_for_topic("orders", records, records * 10);
        Metrics {
            client_id: client_id.map(str::to_string),
            producer: recorder.snapshot(),
            ..Metrics::default()
        }
    }

    /// The value of the unlabelled-or-client-labelled series `name`.
    fn series(text: &str, name: &str) -> Option<String> {
        text.lines()
            .filter(|l| !l.starts_with('#'))
            .find(|l| {
                l.strip_prefix(name)
                    .is_some_and(|rest| rest.starts_with(' ') || rest.starts_with('{'))
            })
            .map(|l| l.rsplit(' ').next().unwrap_or_default().to_string())
    }

    #[test]
    fn gauge_dec_saturates_at_zero() {
        let gauge = Gauge::default();
        gauge.dec();
        assert_eq!(gauge.get(), 0);
        gauge.inc();
        gauge.inc();
        gauge.dec();
        assert_eq!(gauge.get(), 1);
    }

    #[test]
    fn latency_keeps_count_sum_and_max() {
        let recorder = LatencyRecorder::default();
        recorder.record(Duration::from_millis(10));
        recorder.record(Duration::from_millis(30));
        let latency = recorder.snapshot();
        assert_eq!(latency.count, 2);
        assert_eq!(latency.sum, Duration::from_millis(40));
        assert_eq!(latency.max, Duration::from_millis(30));
        assert_eq!(latency.mean(), Some(Duration::from_millis(20)));
        assert_eq!(Latency::default().mean(), None);
    }

    #[test]
    fn a_snapshot_is_owned() {
        let recorder = ProducerRecorder::default();
        recorder.record_batch_for_topic("t", 5, 50);
        let before = recorder.snapshot();
        recorder.record_batch_for_topic("t", 100, 1000);
        let after = recorder.snapshot();
        assert_eq!(before.records_sent, 5);
        assert_eq!(after.records_sent - before.records_sent, 100);
    }

    #[test]
    fn prometheus_text_renders_the_snapshot_under_the_client_label() {
        let metrics = producer_snapshot(100, Some("orders-service"));
        let text = metrics.prometheus_text();
        assert!(
            text.contains("krafka_producer_records_sent_total{client_id=\"orders-service\"} 100"),
            "{text}"
        );
        assert!(text.contains(
            "krafka_producer_topic_records_sent_total{client_id=\"orders-service\",topic=\"orders\"} 100"
        ));
        assert!(text.contains("# TYPE krafka_producer_records_sent_total counter"));
        assert!(text.contains("# TYPE krafka_producer_send_latency_seconds histogram"));
        parse(&text).unwrap();
    }

    // ── A minimal Prometheus text-format parser ──────────────────────────

    #[derive(Debug)]
    struct Sample {
        name: String,
        labels: Vec<(String, String)>,
        value: f64,
    }

    impl Sample {
        fn label(&self, key: &str) -> Option<&str> {
            self.labels
                .iter()
                .find(|(k, _)| k == key)
                .map(|(_, v)| v.as_str())
        }
    }

    fn valid_name(name: &str) -> bool {
        let mut chars = name.chars();
        chars
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_' || c == ':')
            && chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == ':')
    }

    fn parse_labels(body: &str) -> Result<Vec<(String, String)>, String> {
        let mut labels = Vec::new();
        let mut rest = body;
        while !rest.is_empty() {
            let (key, after) = rest
                .split_once("=\"")
                .ok_or(format!("label without value: {rest}"))?;
            if !valid_name(key) {
                return Err(format!("bad label name {key}"));
            }
            let mut value = String::new();
            let mut chars = after.char_indices();
            let end = loop {
                match chars.next() {
                    Some((_, '\\')) => match chars.next() {
                        Some((_, 'n')) => value.push('\n'),
                        Some((_, c @ ('\\' | '"'))) => value.push(c),
                        other => return Err(format!("bad escape {other:?}")),
                    },
                    Some((i, '"')) => break i,
                    Some((_, '\n')) | None => return Err("unterminated label value".into()),
                    Some((_, c)) => value.push(c),
                }
            };
            labels.push((key.to_string(), value));
            rest = &after[end + 1..];
            rest = rest.strip_prefix(',').unwrap_or(rest);
        }
        Ok(labels)
    }

    /// Parse the text format: names, labels, values, one `TYPE` per family
    /// before its samples, and for every histogram series cumulative
    /// buckets ending in `+Inf` equal to `_count`.
    fn parse(text: &str) -> Result<Vec<Sample>, String> {
        let mut types: std::collections::HashMap<String, String> = Default::default();
        let mut samples = Vec::new();
        for line in text.lines() {
            if let Some(rest) = line.strip_prefix("# TYPE ") {
                let (name, kind) = rest.split_once(' ').ok_or("bad TYPE")?;
                if !["counter", "gauge", "histogram", "summary", "untyped"].contains(&kind) {
                    return Err(format!("unknown type {kind}"));
                }
                if types.insert(name.to_string(), kind.to_string()).is_some() {
                    return Err(format!("{name} typed twice"));
                }
                continue;
            }
            if line.starts_with('#') || line.is_empty() {
                continue;
            }
            let (series, value) = line.rsplit_once(' ').ok_or(format!("no value: {line}"))?;
            let value: f64 = match value {
                "+Inf" => f64::INFINITY,
                v => v.parse().map_err(|_| format!("bad value: {line}"))?,
            };
            let (name, labels) = match series.split_once('{') {
                Some((name, body)) => (
                    name,
                    parse_labels(body.strip_suffix('}').ok_or(format!("unclosed: {line}"))?)?,
                ),
                None => (series, Vec::new()),
            };
            if !valid_name(name) {
                return Err(format!("bad name {name}"));
            }
            let family = ["_bucket", "_sum", "_count"]
                .iter()
                .find_map(|suffix| {
                    name.strip_suffix(suffix)
                        .filter(|base| types.get(*base).is_some_and(|t| t == "histogram"))
                })
                .unwrap_or(name);
            if !types.contains_key(family) {
                return Err(format!("{name} has no TYPE"));
            }
            if name.ends_with("_bucket") && family != name && !labels.iter().any(|(k, _)| k == "le")
            {
                return Err(format!("bucket without le: {line}"));
            }
            samples.push(Sample {
                name: name.to_string(),
                labels,
                value,
            });
        }
        // Histogram invariants, per series (labels without `le`).
        for (family, _) in types.iter().filter(|(_, t)| *t == "histogram") {
            let bucket = format!("{family}_bucket");
            let count = format!("{family}_count");
            let key = |s: &Sample| -> Vec<(String, String)> {
                s.labels
                    .iter()
                    .filter(|(k, _)| k != "le")
                    .cloned()
                    .collect()
            };
            for c in samples.iter().filter(|s| s.name == count) {
                let buckets: Vec<&Sample> = samples
                    .iter()
                    .filter(|s| s.name == bucket && key(s) == key(c))
                    .collect();
                let mut last = (f64::NEG_INFINITY, 0.0);
                for b in &buckets {
                    let le = match b.label("le").unwrap_or_default() {
                        "+Inf" => f64::INFINITY,
                        v => v.parse().map_err(|_| format!("bad le {v}"))?,
                    };
                    if le <= last.0 || b.value < last.1 {
                        return Err(format!("{family}: buckets not cumulative at le={le}"));
                    }
                    last = (le, b.value);
                }
                if last.0 != f64::INFINITY || last.1 != c.value {
                    return Err(format!("{family}: +Inf bucket differs from _count"));
                }
            }
        }
        Ok(samples)
    }

    #[test]
    fn the_parser_rejects_a_malformed_bucket() {
        let good = "# TYPE x_seconds histogram\nx_seconds_bucket{le=\"1\"} 1\nx_seconds_bucket{le=\"+Inf\"} 2\nx_seconds_sum 1.5\nx_seconds_count 2\n";
        parse(good).unwrap();
        for bad in [
            good.replace("{le=\"1\"} 1", "{le=\"1\"} 3"),
            good.replace("{le=\"1\"}", "{lx=\"1\"}"),
            good.replace("x_seconds_count 2", "x_seconds_count 1"),
            good.replace("{le=\"1\"} 1", "{le=\"1} 1"),
        ] {
            assert!(parse(&bad).is_err(), "{bad}");
        }
    }

    // ── Histograms and the windowed maximum ──────────────────────────────

    #[test]
    fn samples_land_in_their_buckets() {
        let recorder = LatencyRecorder::default();
        for ms in [0.3, 0.5, 4.0, 90.0, 12_000.0] {
            recorder.record(Duration::from_secs_f64(ms / 1000.0));
        }
        let latency = recorder.snapshot();
        let mut expected = [0u64; BUCKETS];
        // le 0.5 ms holds 0.3 ms and exactly 0.5 ms; 4 ms is in (2.5, 5];
        // 90 ms in (50, 100]; 12 s above the last bound.
        expected[0] = 2;
        expected[3] = 1;
        expected[7] = 1;
        expected[14] = 1;
        assert_eq!(latency.buckets, expected, "samples in the wrong bucket");
        assert_eq!(latency.count, 5);
        assert_eq!(latency.max, Duration::from_secs(12));

        let metrics = Metrics {
            producer: ProducerMetrics {
                send_latency: latency,
                ..ProducerMetrics::default()
            },
            ..Metrics::default()
        };
        let samples = parse(&metrics.prometheus_text()).unwrap();
        let bucket = |le: &str| {
            samples
                .iter()
                .find(|s| {
                    s.name == "krafka_producer_send_latency_seconds_bucket"
                        && s.label("le") == Some(le)
                })
                .map(|s| s.value)
        };
        assert_eq!(bucket("0.0005"), Some(2.0));
        assert_eq!(bucket("0.0025"), Some(2.0));
        assert_eq!(bucket("0.005"), Some(3.0));
        assert_eq!(bucket("0.1"), Some(4.0));
        assert_eq!(bucket("10"), Some(4.0));
        assert_eq!(bucket("+Inf"), Some(5.0));
    }

    #[test]
    fn the_recent_max_decays_within_two_windows() {
        let recorder = LatencyRecorder::default();
        let at = |secs: u64| recorder.origin + Duration::from_secs(secs);
        recorder.record_at(Duration::from_secs(2), at(1));
        recorder.record_at(Duration::from_millis(5), at(40));
        assert_eq!(
            recorder.snapshot_at(at(5)).recent_max,
            Duration::from_secs(2)
        );
        assert_eq!(
            recorder.snapshot_at(at(45)).recent_max,
            Duration::from_secs(2)
        );
        // The spike's window is two windows old: only the 5 ms remains.
        let later = recorder.snapshot_at(at(61));
        assert_eq!(
            later.recent_max,
            Duration::from_millis(5),
            "the spike did not decay"
        );
        assert_eq!(later.max, Duration::from_secs(2), "the lifetime max stays");
        assert_eq!(recorder.snapshot_at(at(95)).recent_max, Duration::ZERO);
        // A new window's first sample replaces the stale slot, even when
        // smaller.
        recorder.record_at(Duration::from_millis(1), at(121));
        assert_eq!(
            recorder.snapshot_at(at(121)).recent_max,
            Duration::from_millis(1)
        );
    }

    #[test]
    fn histograms_add_across_clients() {
        let a = LatencyRecorder::default();
        let b = LatencyRecorder::default();
        a.record(Duration::from_millis(3));
        b.record(Duration::from_millis(3));
        b.record(Duration::from_secs(3));
        let mut sum = a.snapshot();
        sum.add(&b.snapshot());
        assert_eq!(sum.count, 3);
        assert_eq!(sum.buckets[3], 2);
        assert_eq!(sum.buckets[12], 1);
        assert_eq!(sum.recent_max, Duration::from_secs(3));
    }

    #[test]
    fn request_latency_is_labelled_by_api_name() {
        let recorder = ConnectionRecorder::default();
        let now = Instant::now();
        recorder.request_latency.record_at(
            crate::protocol::ApiKey::Fetch,
            Duration::from_millis(7),
            now,
        );
        recorder.request_latency.record_at(
            crate::protocol::ApiKey::Unknown(999),
            Duration::from_millis(7),
            now,
        );
        let metrics = Metrics {
            connections: recorder.snapshot(),
            ..Metrics::default()
        };
        assert_eq!(metrics.connections.request_latency.len(), 1);
        let samples = parse(&metrics.prometheus_text()).unwrap();
        let fetch: Vec<&Sample> = samples
            .iter()
            .filter(|s| s.name.starts_with("krafka_request_latency"))
            .collect();
        assert!(!fetch.is_empty());
        assert!(fetch.iter().all(|s| s.label("api") == Some("Fetch")));
        assert!(
            fetch
                .iter()
                .all(|s| s.labels.iter().all(|(k, _)| k == "api" || k == "le"))
        );
    }

    // ── Lag series ────────────────────────────────────────────────────────

    fn partitions(n: i32, stalled: i32) -> Vec<(String, i32, u64)> {
        (0..n)
            .map(|p| {
                (
                    "events".to_string(),
                    p,
                    if p == stalled { 1_000_000 } else { 3 },
                )
            })
            .collect()
    }

    #[test]
    fn the_stalled_partition_is_named_under_the_cap() {
        let all = partitions(500, 377);
        let (kept, omitted) = top_lagging(
            all.iter().map(|(t, p, l)| (t.as_str(), *p, *l)),
            all.len(),
            10,
        );
        assert_eq!(kept.len(), 10, "more series than the cap");
        assert_eq!(omitted, 490);
        assert_eq!(
            (kept[0].partition, kept[0].lag),
            (377, 1_000_000),
            "the stalled partition is not named"
        );
        // Ties rank by topic, then partition.
        let ties: Vec<i32> = kept[1..].iter().map(|p| p.partition).collect();
        assert_eq!(ties, (0..9).collect::<Vec<_>>());
    }

    #[test]
    fn twenty_thousand_partitions_render_at_most_the_cap() {
        let all = partitions(20_000, 19_999);
        let (kept, omitted) = top_lagging(
            all.iter().map(|(t, p, l)| (t.as_str(), *p, *l)),
            all.len(),
            100,
        );
        let metrics = Metrics {
            consumer: ConsumerMetrics {
                lagging_partitions: kept,
                lag_series_omitted: omitted,
                ..ConsumerMetrics::default()
            },
            ..Metrics::default()
        };
        let samples = parse(&metrics.prometheus_text()).unwrap();
        let lag = samples
            .iter()
            .filter(|s| s.name == "krafka_consumer_partition_lag")
            .count();
        assert_eq!(lag, 100);
        let omitted: Vec<f64> = samples
            .iter()
            .filter(|s| s.name == "krafka_consumer_lag_series_omitted")
            .map(|s| s.value)
            .collect();
        assert_eq!(omitted, vec![19_900.0]);
        assert_eq!(metrics.consumer.lagging_partitions[0].partition, 19_999);
    }

    #[test]
    fn a_partition_without_a_known_lag_is_omitted() {
        let (kept, omitted) = top_lagging([("t", 0, 5)].into_iter(), 3, 10);
        assert_eq!(kept.len(), 1);
        assert_eq!(omitted, 2);
    }

    // ── OpenTelemetry names ───────────────────────────────────────────────

    fn busy_snapshot() -> Metrics {
        let producer = ProducerRecorder::default();
        producer.record_batch_for_topic("orders", 4, 40);
        producer.send_latency.record(Duration::from_millis(3));
        let consumer = ConsumerRecorder::new(Duration::from_secs(300));
        consumer.record_receive(2, 20);
        consumer.poll_latency.record(Duration::from_millis(30));
        consumer.record_commit_success(Duration::from_millis(8));
        let connections = ConnectionRecorder::default();
        connections.request_latency.record_at(
            crate::protocol::ApiKey::Produce,
            Duration::from_millis(2),
            Instant::now(),
        );
        Metrics {
            client_id: Some("svc".into()),
            producer: producer.snapshot(),
            consumer: consumer.snapshot(),
            connections: connections.snapshot(),
        }
    }

    #[test]
    fn the_opentelemetry_rendering_uses_the_messaging_names() {
        let metrics = busy_snapshot();
        let samples = parse(&metrics.prometheus_text_with(Naming::OpenTelemetry)).unwrap();
        let mut names: Vec<&str> = samples.iter().map(|s| s.name.as_str()).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(
            names,
            vec![
                "messaging_client_consumed_messages_total",
                "messaging_client_operation_duration_seconds_bucket",
                "messaging_client_operation_duration_seconds_count",
                "messaging_client_operation_duration_seconds_sum",
                "messaging_client_sent_messages_total",
            ]
        );
        for s in &samples {
            assert_eq!(s.label("messaging_system_name"), Some("kafka"), "{s:?}");
            assert_eq!(s.label("messaging_client_id"), Some("svc"), "{s:?}");
            assert!(
                matches!(
                    s.label("messaging_operation_name"),
                    Some("send" | "poll" | "commit")
                ),
                "{s:?}"
            );
        }
        let count = |op: &str| {
            samples
                .iter()
                .find(|s| {
                    s.name == "messaging_client_operation_duration_seconds_count"
                        && s.label("messaging_operation_name") == Some(op)
                })
                .map(|s| s.value)
        };
        assert_eq!(count("send"), Some(1.0));
        assert_eq!(count("poll"), Some(1.0));
        assert_eq!(count("commit"), Some(1.0));
    }

    #[test]
    fn the_default_rendering_has_no_opentelemetry_name() {
        let text = busy_snapshot().prometheus_text();
        let samples = parse(&text).unwrap();
        assert!(
            !text.contains("messaging_"),
            "an OpenTelemetry name in the default rendering:\n{text}"
        );
        assert!(samples.iter().all(|s| s.name.starts_with("krafka_")));
        assert!(text.contains("krafka_consumer_commit_latency_seconds_count{client_id=\"svc\"} 1"));
    }

    #[test]
    fn every_label_comes_from_a_fixed_set() {
        let metrics = busy_snapshot();
        for naming in [Naming::Krafka, Naming::OpenTelemetry] {
            for s in parse(&metrics.prometheus_text_with(naming)).unwrap() {
                for (key, _) in &s.labels {
                    assert!(
                        [
                            "client_id",
                            "topic",
                            "partition",
                            "api",
                            "le",
                            "messaging_system_name",
                            "messaging_operation_name",
                            "messaging_client_id",
                        ]
                        .contains(&key.as_str()),
                        "{} carries label {key}",
                        s.name
                    );
                }
            }
        }
    }

    #[test]
    fn two_clients_render_distinct_series() {
        let a = producer_snapshot(1, Some("a")).prometheus_text();
        let b = producer_snapshot(1, Some("b")).prometheus_text();
        let sample = |text: &str| -> Vec<String> {
            text.lines()
                .filter(|l| !l.starts_with('#'))
                .map(|l| l.rsplit_once(' ').map(|(k, _)| k.to_string()).unwrap())
                .collect()
        };
        let a_keys = sample(&a);
        assert!(sample(&b).iter().all(|k| !a_keys.contains(k)));
    }

    #[test]
    fn the_sum_has_no_client_label() {
        let mut total = Metrics::default();
        total.add_client(&producer_snapshot(3, Some("a")));
        total.add_client(&producer_snapshot(4, Some("b")));
        let text = total.prometheus_text();
        assert_eq!(
            series(&text, "krafka_producer_records_sent_total").as_deref(),
            Some("7")
        );
        assert!(!text.contains("client_id"));
        assert_eq!(total.producer.topics.len(), 1);
        assert_eq!(total.producer.topics[0].records_sent, 7);
    }

    #[test]
    fn a_client_instance_id_displays_as_a_uuid() {
        let id = ClientInstanceId::new(
            *b"\x01\x23\x45\x67\x89\xab\xcd\xef\x01\x23\x45\x67\x89\xab\xcd\xef",
        );
        assert_eq!(id.to_string(), "01234567-89ab-cdef-0123-456789abcdef");
    }

    #[test]
    fn label_values_are_escaped() {
        assert_eq!(escape_label("a\"b\\c\nd"), "a\\\"b\\\\c\\nd");
    }

    #[test]
    fn every_name_is_unique_and_well_formed() {
        let metrics = Metrics::default();
        let mut prometheus: Vec<&str> = metrics.scalars().iter().map(|m| m.prometheus).collect();
        prometheus.extend(metrics.latencies().iter().map(|m| m.prometheus));
        let mut push: Vec<(Section, &str)> = metrics
            .scalars()
            .iter()
            .map(|m| (m.section, m.push))
            .collect();
        push.extend(metrics.latencies().iter().map(|m| (m.section, m.push)));
        for name in &prometheus {
            assert!(name.starts_with("krafka_"), "{name}");
            assert!(name.chars().all(|c| c.is_ascii_lowercase() || c == '_'));
        }
        for (_, name) in &push {
            assert!(
                name.split('.')
                    .all(|seg| !seg.is_empty() && seg.chars().all(|c| c.is_ascii_lowercase())),
                "{name}"
            );
        }
        let count = prometheus.len();
        prometheus.sort_unstable();
        prometheus.dedup();
        assert_eq!(prometheus.len(), count);
        let count = push.len();
        push.sort_unstable_by_key(|(s, n)| (*s as u8, *n));
        push.dedup();
        assert_eq!(push.len(), count);
    }

    #[test]
    fn topics_beyond_the_cap_fold_into_the_overflow_bucket() {
        let recorder = ProducerRecorder::with_max_tracked_topics(3);
        for i in 0..6 {
            recorder.record_batch_for_topic(&format!("topic-{i}"), 1, 10);
        }
        recorder.record_batch_for_topic("topic-0", 1, 10);
        let snapshot = recorder.snapshot();
        let topics: Vec<&str> = snapshot.topics.iter().map(|t| t.topic.as_str()).collect();
        assert_eq!(
            topics,
            vec![OVERFLOW_TOPIC_KEY, "topic-0", "topic-1", "topic-2"]
        );
        let other = &snapshot.topics[0];
        assert_eq!(other.records_sent, 3);
        assert_eq!(snapshot.topics[1].records_sent, 2);
        assert_eq!(snapshot.records_sent, 7);
    }

    #[test]
    fn concurrent_registration_of_one_topic_shares_its_counters() {
        let recorder = Arc::new(ProducerRecorder::default());
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let recorder = Arc::clone(&recorder);
                std::thread::spawn(move || {
                    for _ in 0..1000 {
                        recorder.record_batch_for_topic("hot", 1, 1);
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        let snapshot = recorder.snapshot();
        assert_eq!(snapshot.topics.len(), 1);
        assert_eq!(snapshot.topics[0].records_sent, snapshot.records_sent);
        assert_eq!(snapshot.records_sent, 8000);
    }

    #[test]
    fn oauth_expiry_is_unknown_without_an_expiry() {
        let recorder = ConnectionRecorder::default();
        recorder.record_oauth_token_fetch(Duration::from_millis(5), Some(1_700_000_000_000));
        recorder.record_oauth_token_fetch_failure();
        let snapshot = recorder.snapshot();
        assert_eq!(snapshot.oauth_token_fetches, 2);
        assert_eq!(snapshot.oauth_token_fetch_failures, 1);
        assert_eq!(snapshot.oauth_token_expiry_epoch_ms, 1_700_000_000_000);
        recorder.record_oauth_token_fetch(Duration::from_millis(5), None);
        assert_eq!(recorder.snapshot().oauth_token_expiry_epoch_ms, 0);
    }
}

+++
title = "Metrics"
description = "Each client's metrics snapshot, the Prometheus text format, health probes, the spans krafka emits, and KIP-714 client telemetry."
weight = 100

[extra]
slug_id = "metrics"
+++

## Overview

krafka reports what its clients do in three ways:

- **Metrics.** Every client's `metrics()` returns one owned `Metrics`
  snapshot. `Kafka::metrics()` sums the clients of a handle, and
  `Metrics::prometheus_text()` renders a snapshot for a scrape endpoint.
- **Health.** `health()` on `Kafka` and on every data client returns a
  `Health` snapshot with `is_live()` and `is_ready()` for Kubernetes probes.
- **Spans.** The clients emit spans through `tracing`, named and attributed
  per the OpenTelemetry messaging semantic conventions.
- **KIP-714 telemetry.** Producers and consumers push their metrics to the
  brokers when the cluster operator has subscribed to them.

## Reading a client's metrics

`metrics()` is synchronous on every client — `Producer`,
`TransactionalProducer`, `Consumer`, `ShareConsumer` and `AdminClient` — and on
`Kafka`. It returns the same type everywhere: a `Metrics` value with a
`producer`, a `consumer` and a `connections` section. The sections a client
does not use read zero, and `connections` is the pool the client shares with
every client of its `Kafka` handle.

```rust,compile
use krafka::{Kafka, Record};

let kafka = Kafka::builder("localhost:9092").client_id("orders").connect().await?;
let producer = kafka.producer().build().await?;
producer.send(Record::new("orders", "v")).await?;

let metrics = producer.metrics();
println!(
    "{} records sent, {} connections opened, mean send latency {:?}",
    metrics.producer.records_sent,
    metrics.connections.connections_created,
    metrics.producer.send_latency.mean(),
);
```

A snapshot is a copy: later activity does not change it. Counters are
monotonic for a client's lifetime and there is no reset; take two snapshots
and subtract to get a rate.

A latency is a `Latency`: `count`, `sum`, the lifetime `max`, the
`recent_max` of the current and previous 30-second window, and `buckets`, the
samples per bucket of the fixed table `LATENCY_BUCKETS` (0.5 ms to 10 s, plus
one bucket above). `mean()` is `sum / count`, or `None` without samples.
Recording is a few atomic operations: no lock and no allocation.

`Kafka::metrics()` adds up the producer and consumer counters of every live
client built from the handle and counts the shared pool's connections once.
A dropped client's counters leave the sum. Its `client_id` is `None`.

## Investigating a stall

Read two snapshots a few seconds apart. Each activity reports `active` and
`busy_for`. The timer starts when the first operation enters and resets
when the last leaves. Overlapping calls can keep it running while records
are flowing. Compare completed record counts before diagnosing a stall.
Across clients, counts add and the longest current interval wins.

| Snapshot field | Work in progress |
|---|---|
| `producer.admission` | Sends waiting to enter the buffer, including routing and capacity waits |
| `producer.producing` | Produce requests awaiting replies, excluding fire-and-forget sends |
| `consumer.polling` | Poll rounds, including those inside receive calls |
| `consumer.fetching` | Fetches, including connection setup and share fetches |
| `consumer.decoding` | Consumer transforms and typed decoders, including asynchronous lookups |
| `connections.throttled` | Waits for broker quota delays to expire |

For an assigned consumer, compare `assigned_partitions` and `paused_partitions`.
Equal positive counts mean all assignments are paused. Zero assignments can
be normal during a rebalance. Zero active polls means no poll at that instant.
Sample again before inferring inactivity. A long fetch can be a healthy long
poll. Check the broker wait setting and lag. A busy decoder with flat delivery
counts is a reason to check lookup deadlines and [retry policy](@/docs/errors.md#handling-poll-errors).

Prometheus exposes each row as two gauges. Join the field names with
underscores, use singular `connection`, then add `krafka_` and the suffix
`_active` or `_busy_ms`. For example, watch `krafka_consumer_decoding_active`
and `krafka_consumer_decoding_busy_ms`. Push metric suffixes use the phase
name followed by `.active` or `.busy.ms`. These gauges add no record labels.

## Prometheus

`prometheus_text()` renders a snapshot in the Prometheus text exposition
format under `krafka_*` names. A client's snapshot labels every series with
`client_id`; the `Kafka` sum carries no client label. Serve the sum. In a web
framework the handler is `kafka.metrics().prometheus_text()`; with nothing but
Tokio it is a few lines:

```rust,compile
use krafka::Kafka;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

async fn serve_metrics(kafka: Kafka, addr: &str) -> std::io::Result<()> {
    let listener = TcpListener::bind(addr).await?;
    loop {
        let (mut socket, _) = listener.accept().await?;
        let body = kafka.metrics().prometheus_text();
        tokio::spawn(async move {
            let mut request = [0u8; 1024];
            let _ = socket.read(&mut request).await;
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: text/plain; version=0.0.4\r\n\
                 content-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = socket.write_all(response.as_bytes()).await;
        });
    }
}

// Scrape http://<host>:9464/metrics.
tokio::spawn(serve_metrics(kafka.clone(), "0.0.0.0:9464"));
```

Every client of one handle shares its `client_id`, so rendering two clients
of one handle into one scrape produces duplicate series. Scrape
`Kafka::metrics()`, or give separate handles distinct `client_id`s.

The snapshot's fields are public, so any other format — StatsD, JSON, an
OpenTelemetry meter — is a function of the snapshot in the application.

Latencies are histograms (`_seconds_bucket{le}`, `_seconds_sum`,
`_seconds_count`) over the same bucket table in every client, so they add up
across instances. A `_max_seconds` gauge beside each is the largest sample of
the last 30 to 60 seconds: a spike leaves it within a minute.

```text
# p99 send latency across every instance
histogram_quantile(0.99,
  sum by (le) (rate(krafka_producer_send_latency_seconds_bucket[5m])))
# p99 round trip per API
histogram_quantile(0.99,
  sum by (api, le) (rate(krafka_request_latency_seconds_bucket[5m])))
```

`krafka_request_latency_seconds{api}` is the round trip of every request, from
the moment it is written to its response, labelled with the protocol's API
name (`Produce`, `Fetch`, `OffsetCommit`, …).

### Alerting on a consumer

A stuck partition hides in a lag sum. Turn on per-partition series with a cap:

```rust,compile
use krafka::Kafka;

let kafka = Kafka::builder("localhost:9092").connect().await?;
let consumer = kafka
    .consumer("orders")
    .partition_lag_series(100)
    .build()
    .await?;
```

`krafka_consumer_partition_lag{topic,partition}` then names the 100 assigned
partitions with the highest lag, highest first, ties by topic then
partition. `krafka_consumer_lag_series_omitted` counts the rest. A revoked
partition leaves at the next snapshot. The cap is 1 to 10 000, and the series
are off by default: each one is a stored series in the metrics backend.

A handler that takes too long between polls loses the group's partitions
when it passes `max_poll_interval`. Alert before it does:

```text
# A partition more than 10 000 records behind
max by (topic, partition) (krafka_consumer_partition_lag) > 10000
# A consumer at 80 % of its poll interval
krafka_consumer_last_poll_age_seconds
  / krafka_consumer_max_poll_interval_seconds > 0.8
```

`krafka_consumer_last_poll_age_seconds` is the time since a `poll` or `recv`
round last started or returned. An idle `recv` starts a round every second, so
waiting on an empty topic does not count as drift. It is zero before the
first poll, which is what joins the group: a consumer that has not polled
yet reads live and not ready.

### OpenTelemetry names

`prometheus_text_with(Naming::OpenTelemetry)` renders the OpenTelemetry
messaging client metrics from the same snapshot instead:
`messaging_client_operation_duration_seconds` (a histogram whose
`messaging_operation_name` is `send`, `poll` or `commit`),
`messaging_client_sent_messages_total` and
`messaging_client_consumed_messages_total`, labelled
`messaging_system_name="kafka"` and `messaging_client_id`. These conventions
are in Development status as of 2026-12-16 and may change, so the default
names stay `krafka_*`. Append both renderings when a dashboard needs both:

```rust,compile
use krafka::Kafka;
use krafka::metrics::Naming;

let kafka = Kafka::builder("localhost:9092").connect().await?;
let metrics = kafka.metrics();
let body = metrics.prometheus_text() + &metrics.prometheus_text_with(Naming::OpenTelemetry);
```

No OpenTelemetry crate is involved.

### Producer

| Prometheus name | KIP-714 name (`org.apache.kafka.producer.`…) | Type | Description |
|---|---|---|---|
| `krafka_producer_records_sent_total` | `record.send.total` | counter | Records the broker acknowledged |
| `krafka_producer_bytes_sent_total` | `record.byte.total` | counter | Estimated bytes of the acknowledged records |
| `krafka_producer_batches_sent_total` | `batch.send.total` | counter | Batches the broker acknowledged |
| `krafka_producer_errors_total` | `batch.error.total` | counter | Batches that failed with a terminal error |
| `krafka_producer_retries_total` | `batch.retry.total` | counter | Batch retries |
| `krafka_producer_data_loss_detected_total` | `data.loss.detected.total` | counter | Batches the broker reported lost |
| `krafka_producer_compressed_bytes_total` | `batch.compressed.byte.total` | counter | Estimated encoded bytes of compressed batches |
| `krafka_producer_uncompressed_bytes_total` | `batch.uncompressed.byte.total` | counter | The same batches before compression |
| `krafka_producer_buffered_records` | `buffered.records` | gauge | Records held under `buffer_memory` |
| `krafka_producer_send_latency_seconds` | `record.send.latency.avg`/`.max` (ms) | histogram | First record of a batch to its acknowledgement |
| `krafka_producer_topic_records_sent_total{topic}` | — | counter | Per topic |
| `krafka_producer_topic_bytes_sent_total{topic}` | — | counter | Per topic |
| `krafka_producer_topic_errors_total{topic}` | — | counter | Per topic |

At most 1000 topics get their own series; the rest are folded into
`topic="__other__"`. `ProducerMetrics::compression_ratio()` is
`compressed / uncompressed`.

### Consumer and share consumer

| Prometheus name | KIP-714 name (`org.apache.kafka.consumer.`…) | Type | Description |
|---|---|---|---|
| `krafka_consumer_records_received_total` | `fetch.manager.records.consumed.total` | counter | Records handed to the application |
| `krafka_consumer_bytes_received_total` | `fetch.manager.bytes.consumed.total` | counter | Value bytes handed to the application |
| `krafka_consumer_fetches_total` | `fetch.manager.fetch.total` | counter | Fetch requests |
| `krafka_consumer_polls_total` | `poll.total` | counter | `poll` calls and `recv` calls that ran the full poll path |
| `krafka_consumer_empty_polls_total` | `poll.empty.total` | counter | Rounds that returned nothing |
| `krafka_consumer_commits_total` | `coordinator.commit.total` | counter | Offset or acknowledgement commits |
| `krafka_consumer_errors_total` | `error.total` | counter | Errors returned from `poll`/`recv` |
| `krafka_consumer_rebalances_total` | `coordinator.rebalance.total` | counter | Assignment changes applied |
| `krafka_consumer_seeks_total` | `seek.total` | counter | Partitions repositioned |
| `krafka_consumer_batch_decode_errors_total` | `fetch.manager.batch.decode.error.total` | counter | Corrupt record batches |
| `krafka_consumer_lag` | `fetch.manager.records.lag.total` | gauge | Records behind, summed over assigned partitions |
| `krafka_consumer_lag_max` | `fetch.manager.records.lag.max` | gauge | Largest per-partition lag |
| `krafka_consumer_assigned_partitions` | `coordinator.assigned.partitions` | gauge | Assigned partitions |
| `krafka_consumer_paused_partitions` | `paused.partitions` | gauge | Paused partitions |
| `krafka_consumer_buffered_records` | `buffered.records` | gauge | Fetched, not yet handed out |
| `krafka_consumer_poll_latency_seconds` | `poll.latency.avg`/`.max` (ms) | histogram | `poll` rounds (as `poll.total`) |
| `krafka_consumer_fetch_latency_seconds` | `fetch.manager.fetch.latency.avg`/`.max` (ms) | histogram | Fetch round trips |
| `krafka_consumer_commit_latency_seconds` | `commit.latency.avg`/`.max` (ms) | histogram | Successful offset or acknowledgement commits |
| `krafka_consumer_last_poll_age_seconds` | `last.poll.seconds.ago` | gauge | Since a `poll`/`recv` round last started or returned |
| `krafka_consumer_max_poll_interval_seconds` | — | gauge | The configured `max_poll_interval`; `0` without a group |
| `krafka_consumer_partition_lag{topic,partition}` | — | gauge | Highest-lag assigned partitions, with `partition_lag_series` |
| `krafka_consumer_lag_series_omitted` | `partition.lag.series.omitted` | gauge | Assigned partitions left out of the lag series; `0` while off |

**Alert on `krafka_consumer_batch_decode_errors_total`.** It counts batches
whose bytes are corrupt — not batches cut short by the fetch size, which are
re-requested. A partition whose batch will not decode cannot advance; `poll()`
returns the error, and every increment logs a `warn!` naming the topic,
partition and offset.

Under `read_committed`, lag is measured against the last stable offset.

### Connections

| Prometheus name | KIP-714 name (`org.apache.kafka.<client>.`…) | Type | Description |
|---|---|---|---|
| `krafka_connections_created_total` | `connection.creation.total` | counter | Connections opened |
| `krafka_connections_closed_total` | `connection.close.total` | counter | Connections closed |
| `krafka_connection_errors_total` | `connection.error.total` | counter | Connections that failed |
| `krafka_connections_active` | `connection.count` | gauge | Connections open now |
| `krafka_throttle_delays_total` | `throttle.delay.total` | counter | Requests held back by a broker throttle (KIP-219) |
| `krafka_throttle_delay_ms_total` | `throttle.delay.ms.total` | counter | Milliseconds held back |
| `krafka_connections_stalled_total` | `connection.stalled.total` | counter | Connections closed on a request timeout |
| `krafka_coordination_fallbacks_total` | `coordination.fallback.total` | counter | Coordination requests sent on the data connection at the connection cap |
| `krafka_tls_handshake_latency_seconds` | `tls.handshake.latency.avg`/`.max` (ms) | histogram | TLS handshakes |
| `krafka_oauth_token_fetches_total` | `oauth.token.fetch.total` | counter | OAUTHBEARER token fetches |
| `krafka_oauth_token_fetch_failures_total` | `oauth.token.fetch.failure.total` | counter | Fetches that failed |
| `krafka_oauth_token_fetch_latency_seconds` | `oauth.token.fetch.latency.avg`/`.max` (ms) | histogram | Successful fetches |
| `krafka_oauth_token_expiry_epoch_ms` | `oauth.token.expiry.epoch.ms` | gauge | Cached token expiry; `0` when unknown |
| `krafka_request_latency_seconds{api}` | — | histogram | Request round trip per API |

The `oauth_*` metrics are populated only with an OAUTHBEARER token
**provider**. They make a misconfigured `token_endpoint` visible: without them
it looks like an unreachable broker. A failed fetch counts in both
`oauth_token_fetches_total` and `oauth_token_fetch_failures_total` and leaves
the expiry alone.

```text
rate(krafka_oauth_token_fetch_failures_total[5m]) > 0
(krafka_oauth_token_expiry_epoch_ms / 1000) - time()
```

## Health probes

`health()` on `Kafka`, `Producer`, `TransactionalProducer`, `Consumer` and
`ShareConsumer` returns an owned `Health` snapshot without I/O: brokers
connected and known, the group state, the poll and commit ages, the
configured `max_poll_interval`, and whether the client is closed or hit a
fatal error. `Kafka::health()` folds every live client of the handle: the
worst group state, the consumer closest to its poll interval, any closed or
fatal client.

| Rule | False when |
|---|---|
| `is_live()` | The client is closed or hit a fatal error, the group state is `Lost` or `Closed`, or the poll age exceeds `max_poll_interval` |
| `is_ready()` | Not live, no broker connected, or a group member that is not `Stable` |

A rebalancing or `Fenced` member is live and not ready: its next poll
rejoins, and a member that stops polling trips the poll-age rule. `Lost`
means the member missed `max_poll_interval`. A fatal error is a producer whose
every later send fails, a share consumer that can receive nothing more, or a
member whose `group_instance_id` another process holds. The snapshot holds
counts, durations, a state and flags, never error text, records or member
ids. Idle connections close after `connections_max_idle`, so a client that
sends nothing for longer reads not ready until its next request.

krafka serves nothing; the handler is a few lines in the application:

```rust,compile
use krafka::Kafka;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

async fn serve_probes(kafka: Kafka, addr: &str) -> std::io::Result<()> {
    let listener = TcpListener::bind(addr).await?;
    loop {
        let (mut socket, _) = listener.accept().await?;
        let mut request = [0u8; 1024];
        let n = socket.read(&mut request).await?;
        let health = kafka.health();
        let ok = if request[..n].starts_with(b"GET /ready") {
            health.is_ready()
        } else {
            health.is_live()
        };
        let status = if ok { "200 OK" } else { "503 Service Unavailable" };
        let response = format!("HTTP/1.1 {status}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
        socket.write_all(response.as_bytes()).await?;
    }
}

// livenessProbe: GET /live, readinessProbe: GET /ready on port 8080.
tokio::spawn(serve_probes(kafka.clone(), "0.0.0.0:8080"));
```

## Spans

The clients emit spans through `tracing`, following OpenTelemetry semantic
conventions **v1.45.0** (`krafka::OTEL_SEMCONV_VERSION`). The messaging
conventions are still marked *Development* there; krafka follows one named
version and moves to a newer one as a breaking change.

| Span | When | Level | `otel.kind` | `messaging.operation.type` |
|---|---|---|---|---|
| `send {topic}` | One per record, from `send`/`enqueue` to the record's outcome, across retries | `DEBUG` | `producer` | `send` |
| `poll {topic}` | One per `poll` of a consumer or share consumer, and per consumer `recv` that runs the full poll path (one served from fetched records has none) | `INFO` | `client` | `receive` |
| `commit {topic}` | One per offset commit (auto-commit included) or share `commit()` | `INFO` | `client` | `settle` |
| `rebalance {group}` | One per assignment change, classic or KIP-848 | `INFO` | `internal` | — |

`send` is under the target `krafka::producer`, the others under
`krafka::consumer`.

Once metadata identifies the cluster, send, poll and commit spans carry
`kafka.cluster.id`. A single poll may contact several brokers. Enable
`krafka::network=debug` for one `request` span per request expecting a reply.
Its name is `Kafka {api}` and its fields include `krafka.api`, the known
cluster ID and the target `server.address` and `server.port` when available.
Bootstrap requests can precede cluster discovery. A successful response at
the transport layer can still contain a partition error. Check the logical
operation's outcome too. Treat broker addresses as infrastructure metadata
when deciding who can access traces.

The topic is left out of a `poll` or `commit` name when more than one topic
applies. There is no `process` span: krafka hands records to the application
and does not run its processing.

Attributes: `messaging.system.name` (`kafka`), `messaging.operation.name`,
`messaging.operation.type`, `messaging.destination.name`,
`messaging.destination.partition.id` (a string), `kafka.offset`
(once acknowledged), `kafka.message.tombstone` (tombstones only),
`messaging.consumer.group.name`, `messaging.client.id`,
`messaging.batch.message_count` (records a `poll` returned), and `error.type`
with `otel.status_code = error` on failure. `error.type` is the Kafka error
name where the broker sent one (`INVALID_RECORD`), otherwise krafka's error
kind (`delivery_timeout`, `closed`). krafka's own attributes are under
`krafka.*`: `krafka.message.key.size`, and on `rebalance` the protocol,
generation, and the partitions assigned, revoked and held.

Record keys and values are never recorded, and neither is anything derived
from a key but its size.

The span name and kind travel in the `otel.name` and `otel.kind` fields, which
the `tracing-opentelemetry` bridge reads. krafka depends on no OpenTelemetry
crate (`just no-otel` checks the dependency graph); the subscriber, the bridge
and the SDK belong to the application.

A span no subscriber enables costs one callsite check. A subscriber that
enables it pays for constructing it, a log layer included, even if it never
prints spans. With per-layer filters the log layer stays at `info` and only the
tracing layer constructs `send` spans:

```rust,ignore
use tracing_subscriber::{EnvFilter, Layer, layer::SubscriberExt, util::SubscriberInitExt};

tracing_subscriber::registry()
    .with(tracing_subscriber::fmt::layer().with_filter(EnvFilter::new("info")))
    .with(otel_layer.with_filter(EnvFilter::new("info,krafka::producer=debug")))
    .init();
```

To drop krafka's spans altogether, filter its targets — for example
`EnvFilter::new("info,krafka=warn")`. To see them without an OpenTelemetry
pipeline, log each one when it closes:

```rust,compile
use tracing_subscriber::EnvFilter;
use tracing_subscriber::fmt::format::FmtSpan;

let filter = EnvFilter::new("warn,krafka=info,krafka::producer=debug");
tracing_subscriber::fmt().with_env_filter(filter).with_span_events(FmtSpan::CLOSE).init();
```

To export them, add the `tracing-opentelemetry` layer to the subscriber with
the application's OpenTelemetry tracer.

## KIP-714 client telemetry

Every client can push its metrics to the brokers, as Java clients do with
`enable.metrics.push`. A client asks a broker for its subscription
(`GetTelemetrySubscriptions`), pushes the subscribed metrics of its `Metrics`
snapshot as OTLP at the interval the broker sets (`PushTelemetry`), and sends
one last push marked `terminating` when it closes, within the close timeout.

| Client | Default |
|---|---|
| `Producer`, `TransactionalProducer` | on |
| `Consumer`, `ShareConsumer` | on |
| `AdminClient` | off |

The switch is `metrics_push` on every role builder:

```rust,compile
use krafka::Kafka;

let kafka = Kafka::builder("localhost:9092").connect().await?;
let producer = kafka.producer().metrics_push(false).build().await?;
let consumer = kafka.consumer("my-group").metrics_push(false).build().await?;
let admin = kafka.admin().metrics_push(true);
```

With the switch off a client never sends API key 71 or 72. With it on,
nothing is sent to a cluster without a client-telemetry plugin: such a broker
does not advertise the two APIs, and the reporter stops at once, logging only
at `debug`. A subscription that requests no metrics is re-polled once per push
interval and never pushed to.

Pushed names are `org.apache.kafka.<client type>.<metric>` with
`producer`, `consumer` (the share consumer too) or `admin` as the client type —
the KIP-714 names in the tables above, Java's where Java has the same metric.
A subscription prefix such as `org.apache.kafka.producer.` selects them.
Latencies are pushed as `.avg` and `.max` in milliseconds; `.max` is the
recent maximum of the last 30 to 60 seconds, as in Java. A consumer also
pushes `last.poll.seconds.ago`, as Java does.

The broker-assigned client instance id lets an operator find a client's
metrics:

```rust,compile
use std::time::Duration;
use krafka::Kafka;

let kafka = Kafka::builder("localhost:9092").connect().await?;
let producer = kafka.producer().build().await?;
match producer.client_instance_id(Duration::from_secs(5)).await? {
    Some(id) => println!("client instance id {id}"),
    None => println!("the cluster does not support client telemetry"),
}
```

It fails with `KrafkaError::IllegalState` when `metrics_push` is off and with
`KrafkaError::Timeout` when no broker answers in time.

## Next Steps

- [Producer Guide](@/docs/producer.md)
- [Consumer Guide](@/docs/consumer.md)
- [Interceptors](@/docs/interceptors.md) — per-record context from `on_send` to its outcome
- [Configuration Reference](@/docs/configuration.md)

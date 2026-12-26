//! The spans the clients emit, on OpenTelemetry messaging semantic
//! conventions [`OTEL_SEMCONV_VERSION`].
//!
//! Every span goes through `tracing`. The name the conventions want,
//! `{operation} {destination}`, and the span kind travel in the `otel.name`
//! and `otel.kind` fields, which a `tracing` → OpenTelemetry bridge reads.
//!
//! | Span | Target | Level | Opened |
//! |---|---|---|---|
//! | `send` | `krafka::producer` | `DEBUG` | once per record |
//! | `poll` | `krafka::consumer` | `INFO` | once per `poll`, and per `recv` that runs the full poll path |
//! | `commit` | `krafka::consumer` | `INFO` | once per commit |
//! | `rebalance` | `krafka::consumer` | `INFO` | once per assignment change |
//! | `Kafka {api}` | `krafka::network` | `DEBUG` | once per request awaiting a reply |
//!
//! A span no subscriber enables costs a callsite check and evaluates none of
//! its fields. A subscriber that enables it pays for building it, a log layer
//! included, so the per-record `send` span is at `DEBUG`.
//!
//! No span records record keys or values, or anything derived from a key
//! but its size.

use std::borrow::Cow;

use tracing::Span;

use crate::error::KrafkaError;
use crate::util::printable;

/// The OpenTelemetry semantic-conventions version krafka's span names and
/// attributes follow. The messaging conventions are still marked
/// *Development*; krafka moves to a newer version deliberately, as a
/// breaking change.
pub const OTEL_SEMCONV_VERSION: &str = "1.45.0";

/// A request with one known target. High-level operations can fan out or
/// retry elsewhere, so they never inherit this endpoint as an attribute.
pub(crate) fn request_span(
    api: crate::protocol::ApiKey,
    address: &str,
    cluster: Option<&str>,
) -> Span {
    let span = tracing::debug_span!(
        target: "krafka::network", "request",
        otel.kind = "client",
        otel.name = %format_args!("Kafka {api:?}"),
        krafka.api = ?api,
        kafka.cluster.id = cluster,
        server.address = tracing::field::Empty,
        server.port = tracing::field::Empty,
        error.type = tracing::field::Empty,
        otel.status_code = tracing::field::Empty,
    );
    if !span.is_disabled()
        && let Some((_, port)) = address.rsplit_once(':')
        && let Ok(port) = port.parse::<u16>()
        && let Ok(host) = crate::util::extract_sni_hostname(address)
        && !host.contains(['@', '/', '?', '#'])
    {
        span.record("server.address", host);
        span.record("server.port", port);
    }
    span
}

/// One `send` span per record, from `send`/`enqueue` to the record's outcome,
/// at `DEBUG`. The partition and offset are recorded as they become known.
#[inline]
pub(crate) fn send_span(topic: &str, client_id: &str, key: Option<&[u8]>, tombstone: bool) -> Span {
    tracing::debug_span!(
        target: "krafka::producer",
        "send",
        otel.name = %format_args!("send {}", printable(topic)),
        otel.kind = "producer",
        otel.status_code = tracing::field::Empty,
        messaging.system.name = "kafka",
        kafka.cluster.id = tracing::field::Empty,
        messaging.operation.name = "send",
        messaging.operation.type = "send",
        messaging.destination.name = topic,
        messaging.destination.partition.id = tracing::field::Empty,
        kafka.offset = tracing::field::Empty,
        kafka.message.tombstone = tombstone.then_some(true),
        messaging.client.id = client_id,
        krafka.message.key.size = key.map(|k| k.len() as u64),
        error.type = tracing::field::Empty,
    )
}

/// One `poll` span per `poll` of a consumer or share consumer, and per
/// `recv` that runs the full poll path. Name it after its topic with
/// [`record_destination`].
#[inline]
pub(crate) fn poll_span(group: Option<&str>, client_id: &str) -> Span {
    tracing::info_span!(
        target: "krafka::consumer",
        "poll",
        otel.name = "poll",
        otel.kind = "client",
        otel.status_code = tracing::field::Empty,
        messaging.system.name = "kafka",
        kafka.cluster.id = tracing::field::Empty,
        messaging.operation.name = "poll",
        messaging.operation.type = "receive",
        messaging.destination.name = tracing::field::Empty,
        messaging.consumer.group.name = group,
        messaging.client.id = client_id,
        messaging.batch.message_count = tracing::field::Empty,
        error.type = tracing::field::Empty,
    )
}

/// One `commit` span per offset or acknowledgement commit. Name it after its
/// topic with [`record_destination`].
#[inline]
pub(crate) fn commit_span(group: Option<&str>, client_id: &str) -> Span {
    tracing::info_span!(
        target: "krafka::consumer",
        "commit",
        otel.name = "commit",
        otel.kind = "client",
        otel.status_code = tracing::field::Empty,
        messaging.system.name = "kafka",
        kafka.cluster.id = tracing::field::Empty,
        messaging.operation.name = "commit",
        messaging.operation.type = "settle",
        messaging.destination.name = tracing::field::Empty,
        messaging.consumer.group.name = group,
        messaging.client.id = client_id,
        error.type = tracing::field::Empty,
    )
}

/// One `rebalance` span per applied assignment change, classic or KIP-848.
/// Not a semantic-conventions operation: internal kind, `krafka.*` fields.
#[inline]
pub(crate) fn rebalance_span(group: &str, protocol: &str, generation: Option<i32>) -> Span {
    tracing::info_span!(
        target: "krafka::consumer",
        "rebalance",
        otel.name = %format_args!("rebalance {}", printable(group)),
        otel.kind = "internal",
        messaging.system.name = "kafka",
        kafka.cluster.id = tracing::field::Empty,
        messaging.consumer.group.name = group,
        krafka.rebalance.protocol = protocol,
        krafka.rebalance.generation = generation,
        krafka.rebalance.assigned = tracing::field::Empty,
        krafka.rebalance.revoked = tracing::field::Empty,
        krafka.rebalance.partitions = tracing::field::Empty,
    )
}

/// Name a `poll` or `commit` span after `topics` when there is exactly one;
/// with several the name stays the bare operation. Callers skip computing
/// `topics` for a span that [`is_disabled`](Span::is_disabled).
pub(crate) fn record_destination<'a>(
    span: &Span,
    operation: &'static str,
    topics: impl IntoIterator<Item = &'a str>,
) {
    let mut topics = topics.into_iter();
    if let (Some(topic), None) = (topics.next(), topics.next()) {
        span.record(
            "otel.name",
            tracing::field::display(OperationName(operation, Some(topic))),
        );
        span.record("messaging.destination.name", topic);
    }
}

/// `{operation} {topic}`, or the operation alone without a single topic.
struct OperationName<'a>(&'static str, Option<&'a str>);

impl std::fmt::Display for OperationName<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.1 {
            Some(topic) => write!(f, "{} {}", self.0, printable(topic)),
            None => f.write_str(self.0),
        }
    }
}

/// Close out a `poll` span: the number of records returned, or the error.
pub(crate) fn record_poll_outcome(span: &Span, outcome: std::result::Result<usize, &KrafkaError>) {
    match outcome {
        Ok(count) => {
            span.record("messaging.batch.message_count", count as u64);
        }
        Err(error) => record_error(span, error),
    }
}

/// Mark `span` failed with `error`'s type.
pub(crate) fn record_error(span: &Span, error: &KrafkaError) {
    if !span.is_disabled() {
        span.record("error.type", error_type(error).as_ref());
        span.record("otel.status_code", "error");
    }
}

/// The `error.type` of `error`: the Kafka error-code name where the broker
/// sent one, else a short name of krafka's error kind.
pub(crate) fn error_type(error: &KrafkaError) -> Cow<'static, str> {
    if let Some(code) = error.broker_code() {
        return Cow::Owned(screaming_snake(&format!("{code:?}")));
    }
    match error {
        KrafkaError::Broker { .. } => "broker".into(),
        KrafkaError::OutOfOrderSequence { .. } => "out_of_order_sequence".into(),
        KrafkaError::UnknownTopic { .. } => "UNKNOWN_TOPIC_OR_PARTITION".into(),
        KrafkaError::Network(_) => "network".into(),
        KrafkaError::Protocol { .. } => "protocol".into(),
        KrafkaError::Auth { .. } => "auth".into(),
        KrafkaError::Timeout { .. } => "timeout".into(),
        KrafkaError::DeliveryTimeout { .. } => "delivery_timeout".into(),
        KrafkaError::Config { .. } => "config".into(),
        KrafkaError::Compression { .. } => "compression".into(),
        KrafkaError::Serialization { .. } => "serialization".into(),
        KrafkaError::RecordDeserialization { .. } => "record_deserialization".into(),
        KrafkaError::Closed { .. } => "closed".into(),
        KrafkaError::Wakeup => "wakeup".into(),
        KrafkaError::Fenced { .. } => "fenced".into(),
        KrafkaError::TransactionAbortable { .. } => "transaction_abortable".into(),
        KrafkaError::NoOffset { .. } => "no_offset".into(),
        KrafkaError::IllegalState { .. } => "illegal_state".into(),
    }
}

/// `NotEnoughReplicas` → `NOT_ENOUGH_REPLICAS`; `Unknown(42)` → `UNKNOWN`.
fn screaming_snake(camel: &str) -> String {
    let name = camel.split('(').next().unwrap_or(camel);
    let mut out = String::with_capacity(name.len() + 8);
    for (i, ch) in name.chars().enumerate() {
        if ch.is_ascii_uppercase() && i > 0 {
            out.push('_');
        }
        out.push(ch.to_ascii_uppercase());
    }
    out
}

#[cfg(all(test, feature = "test-broker"))]
mod broker_tests;

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use crate::error::ErrorCode;

    #[test]
    fn broker_errors_are_typed_by_their_kafka_name() {
        let error = KrafkaError::broker(ErrorCode::NotEnoughReplicas, "x");
        assert_eq!(error_type(&error), "NOT_ENOUGH_REPLICAS");
        let error = KrafkaError::broker(ErrorCode::UnknownTopicOrPartition, "x");
        assert_eq!(error_type(&error), "UNKNOWN_TOPIC_OR_PARTITION");
        assert_eq!(error_type(&KrafkaError::closed("x")), "closed");
    }

    #[test]
    fn the_operation_name_omits_a_missing_destination() {
        assert_eq!(
            OperationName("poll", Some("orders")).to_string(),
            "poll orders"
        );
        assert_eq!(OperationName("poll", None).to_string(), "poll");
    }
}

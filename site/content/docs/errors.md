+++
title = "Error Handling"
description = "KrafkaError kinds, which Kafka errors are retriable or fatal, delivery timeouts, deserialization failures and a dead-letter topic in Rust."
weight = 120

[extra]
slug_id = "errors"
seo_title = "Kafka Error Handling and Retries in Rust"
+++

Every krafka call returns `krafka::Result<T>` with one error type,
`KrafkaError`. Classify a failure with its predicates rather than its message:
`is_retriable()` (try again), `requires_abort()` (abort the open transaction)
and `is_fatal()` (build a new client). The producer, consumer and `commit()`
already retry retriable failures internally, so application code rarely needs a
retry loop of its own.

## Error Types

`KrafkaError` is `#[non_exhaustive]`, so a `match` needs a wildcard arm.

```rust
pub enum KrafkaError {
    /// Connecting, I/O, or a broker that is not reachable. Retriable.
    Network(Arc<io::Error>),
    /// Encoding/decoding; see `ProtocolErrorKind`.
    Protocol { kind: ProtocolErrorKind, message: String },
    /// SASL, a TLS certificate, or a credential the identity provider refused. Fatal.
    Auth { message: String, source: Option<ArcError> },
    /// An operation exceeded its time bound. Retriable.
    Timeout { operation: String },
    /// A record was not acknowledged within `delivery_timeout`.
    DeliveryTimeout { possibly_written: bool, message: String },
    /// An error code returned by a broker.
    Broker { code: ErrorCode, message: String },
    Config { message: String },
    Compression { message: String },
    Serialization { message: String },
    /// A consumed record could not be deserialized.
    RecordDeserialization { topic: String, partition: i32, offset: i64, part: &'static str, source: Box<KrafkaError> },
    /// The client was closed. Fatal.
    Closed { message: String },
    /// A blocking consumer call was interrupted by `wakeup()`.
    Wakeup,
    /// Another producer took over this identity. Fatal.
    Fenced { message: String },
    /// The open transaction must be aborted.
    TransactionAbortable { code: Option<ErrorCode>, message: String },
    /// No committed offset and no reset policy.
    NoOffset { partitions: Vec<(String, i32)> },
    UnknownTopic { topic: String },
    /// The broker rejected a batch's sequence number.
    OutOfOrderSequence { code: ErrorCode, topic: String, partition: i32, message: String },
    /// A call that is not valid in the client's current state.
    IllegalState { message: String },
}
```

Errors keep their cause: `std::error::Error::source()` walks from a
`KrafkaError` to the I/O or TLS error underneath it.

A `KrafkaError` formats without line breaks or other control characters. Text
a broker sent, such as a topic name or a message, is escaped, so it cannot
forge a log line or drive a terminal.

### Where each kind comes from

| Kind | Raised when | Predicate |
|------|-------------|-----------|
| `Network` | Connecting, I/O, a reset during a TLS handshake, the connection cap reached; an identity provider or STS that cannot be reached or answers 408, 429 or 5xx | retriable |
| `Timeout` | A request or other operation exceeded its bound | retriable |
| `Auth` | SASL failed, a certificate was rejected, the identity provider refused the credential | fatal |
| `Closed` | A call on a client (or a part it needs) that has been closed; records still unresolved when `close_with` times out | fatal |
| `Fenced` | Another producer with the same transactional id, or the same idempotent identity, took over | fatal |
| `TransactionAbortable` | A send or `send_offsets` of the open transaction failed; `commit()` and later sends refuse with it, and `abort()` fails the records it drops with it. `code` is the broker's refusal, if one caused it | requires abort |
| `DeliveryTimeout { possibly_written }` | A record was not acknowledged within `delivery_timeout`; `possibly_written` says whether the broker may hold it | — |
| `OutOfOrderSequence` | The broker lost an earlier batch of an idempotent producer's partition; the batch fails and the producer restarts its sequences | — |
| `NoOffset` | `auto_offset_reset(AutoOffsetReset::None)` and a partition has no committed offset; `seek_to_timestamp` past the newest record | — |
| `Wakeup` | `Consumer::wakeup()` interrupted a blocking consumer call | — |
| `UnknownTopic` | The consumer has no metadata for the topic after a refresh (`offsets_for_times_for_topic`) | — |
| `IllegalState` | A call that is not valid now: `send` before `begin`, `seek` on an unassigned partition, `committed` without a group | — |
| `Broker { code }` | The broker answered with an error code; `is_retriable()` and `is_fatal()` follow the code | by code |
| `Protocol { kind }` | Encoding or decoding failed; see [ProtocolErrorKind](#protocolerrorkind) | by kind |
| `Config` | An invalid builder setting, named in the message; TLS with no crypto provider | — |
| `Serialization` | Encoding or decoding failed | — |
| `RecordDeserialization` | A decoder failed at a particular topic, partition, offset and field | retriable if its source is |

### What to do next

Use these predicates to classify a failure without parsing its message.

| Predicate | Meaning |
|-----------|---------|
| `is_unsupported_version()` | The broker rejected the API version or there was no common version. |
| `is_authentication_error()` | Authentication failed, including certificate rejection. |
| `is_authorization_error()` | The broker refused permission for a resource. |
| `is_retriable()` | The same operation may succeed if tried again. |
| `requires_abort()` | The open transaction must be aborted; the producer stays usable. |
| `is_fatal()` | The client cannot continue; build a new one. |

`requires_abort()` and `is_fatal()` are never both true. A connection reset
during a TLS handshake is `Network` (retriable); a certificate the client or
broker rejects is `Auth` (fatal).

`broker_code()` returns the Kafka error code whichever variant carries it:
`Broker`, `TransactionAbortable` or `OutOfOrderSequence`. After an abort it says
what to do with the transaction's records:

```rust,compile
use krafka::error::{ErrorCode, KrafkaError};

enum Next { Repeat, SetAside, Stop }

fn after_abort(error: &KrafkaError) -> Next {
    match error.broker_code() {
        // One record is larger than the topic accepts, or invalid.
        Some(ErrorCode::MessageTooLarge | ErrorCode::InvalidRecord) => Next::SetAside,
        _ if error.is_authorization_error() => Next::Stop, // an ACL is missing
        _ => Next::Repeat,
    }
}
```

## Authentication and renewal

- A denied credential or untrusted certificate is `Auth`: check the role,
  token, mechanism and trust roots before retrying. With
  [revocation lists](@/docs/authentication.md#certificate-revocation) the
  message says whether the certificate was revoked, or a list is missing or
  expired.
- An identity provider or STS that is down, times out or answers 408, 429 or
  5xx is `Network` or `Timeout`, and the message names
  `token endpoint host:port`. Connections and sends keep retrying until it
  recovers or their timeout passes; any other 4xx is `Auth`.
- Credential retrieval that outlasts the connection deadline is `Timeout`.
- A custom `CredentialProvider` follows the same rule: return
  `KrafkaError::network` or `KrafkaError::timeout` for a failure that may
  pass, and `KrafkaError::auth` for a refusal.
- A socket closed during setup often means plaintext sent to a TLS listener;
  check the listener and port.

Error messages omit broker rejection text and OIDC error descriptions; keep
secrets out of custom provider errors as well. For MSK on EKS, see
[credential precedence and session rotation](@/docs/authentication.md#eks-pod-identity).

## Kafka Error Codes

`ErrorCode` names every Kafka error code (`ErrorCode::NotLeaderForPartition`,
`ErrorCode::TopicAlreadyExists`, …); a code krafka does not know is
`ErrorCode::Unknown(i16)`. `OffsetOutOfRange` during a fetch never reaches the
application: the consumer applies `auto_offset_reset`.

```rust,compile
use krafka::error::ErrorCode;

// Convert from raw i16
let code = ErrorCode::from_i16(6);
assert_eq!(code, ErrorCode::NotLeaderForPartition);
assert!(code.is_retriable());

// Check if an error code indicates success
assert!(ErrorCode::from_i16(0).is_ok());
```

## Matching on errors

```rust,compile
use krafka::error::KrafkaError;

fn handle_error(error: KrafkaError) {
    match error {
        KrafkaError::Timeout { operation } => {
            eprintln!("Operation timed out: {}", operation);
        }
        KrafkaError::Broker { code, message } => {
            eprintln!("Broker error {:?}: {}", code, message);
        }
        KrafkaError::Auth { message, .. } => {
            eprintln!("Authentication failed: {}", message); // fatal: check credentials
        }
        KrafkaError::DeliveryTimeout { possibly_written, .. } => {
            eprintln!("Not acknowledged in time (possibly written: {possibly_written})");
        }
        KrafkaError::Config { message } => {
            eprintln!("Configuration error: {}", message);
        }
        _ => {
            eprintln!("Other error: {}", error);
        }
    }
}
```

The producer, the consumer and `commit()` already retry retriable failures;
use `is_retriable()` to retry your own calls around them, such as admin
operations.

## ProtocolErrorKind

`KrafkaError::Protocol` carries a `ProtocolErrorKind` next to the message, so
callers can decide without matching on text.

```rust,compile
use krafka::{KrafkaError, ProtocolErrorKind};

fn handle_protocol_error(err: &KrafkaError) {
    match err.protocol_error_kind() {
        Some(ProtocolErrorKind::TruncatedFrame) => {
            // Retriable — transient short read, reconnect and retry.
        }
        Some(ProtocolErrorKind::CrcMismatch) => {
            // NOT retriable — re-fetching the same offset returns the same
            // bytes. Treat as data corruption and escalate.
        }
        Some(ProtocolErrorKind::UnknownApiVersion) => {
            // Not retriable — permanent client/broker version mismatch.
        }
        Some(ProtocolErrorKind::InvalidLength) => {
            // Not retriable — malformed response or misconfigured safety cap.
        }
        Some(kind) => {
            eprintln!("Protocol error ({kind:?}): {err}");
        }
        None => { /* not a Protocol variant */ }
    }
}
```

The display format for `KrafkaError::Protocol` is:

```text
protocol error (CrcMismatch): record batch CRC check failed
```

### ProtocolErrorKind variants

| Variant | Retriable | Meaning |
|---|---|---|
| `TruncatedFrame` | ✓ | Buffer exhausted before a complete frame could be read |
| `CrcMismatch` | ✗ | Record batch CRC32C mismatch — corruption; re-fetching the same offset yields the same bytes |
| `FrameTooLarge` | ✗ | A request frame larger than `max_request_size`, rejected before sending |
| `Malformed` | ✓ | Structurally malformed response (often transient) |
| `UnknownApiVersion` | ✗ | No mutually supported API version — permanent mismatch. When the cluster lacks a feature, the message names it and the setting that avoids it ([table](@/docs/protocol.md#a-cluster-without-a-feature)) |
| `InvalidLength` | ✗ | Encoded length exceeds protocol maximum or safety cap |
| `InvalidUtf8` | ✗ | Bytes decoded as UTF-8 string were not valid UTF-8 |
| `UnsupportedMagic` | ✗ | Record batch magic byte is not version 2 |
| `InvalidValue` | ✗ | Field value outside allowed range or malformed varint |
| `Other` | ✗ | Catch-all; inspect the message for details |

## Consumer Error Handling

### `AutoOffsetReset::None` Error

With `AutoOffsetReset::None`, a partition without a committed offset makes `poll()` return `KrafkaError::NoOffset` naming the partitions:

```rust,compile
use krafka::consumer::{Consumer, AutoOffsetReset};

let consumer = krafka::Kafka::builder("localhost:9092")
    .connect()
    .await?
    .consumer("strict-group")
    .auto_offset_reset(AutoOffsetReset::None)
    .build()
    .await?;

// This will error if any assigned partition has no committed offset
match consumer.poll(Duration::from_secs(1)).await {
    Err(KrafkaError::NoOffset { partitions }) => {
        for (topic, partition) in partitions {
            // Choose a position explicitly, e.g. with seek_to_beginning.
            eprintln!("no committed offset for {topic}-{partition}");
        }
    }
    Err(e) => return Err(e),
    Ok(records) => { /* process */ }
}
```

### Handling Poll Errors

`poll()` returns an empty batch when its timeout passes, not an error:

```rust,compile
use krafka::consumer::{Consumer, ConsumerRecord};
use krafka::error::KrafkaError;
use std::time::Duration;

async fn process_record(record: &ConsumerRecord) -> krafka::Result<()> {
    Ok(())
}

async fn consume_safely(
    consumer: &Consumer,
    may_skip: impl Fn(&KrafkaError) -> bool,
) -> krafka::Result<()> {
    let mut retries = 0;
    loop {
        match consumer.poll(Duration::from_secs(1)).await {
            Ok(records) => {
                retries = 0;
                for record in records {
                    process_record(&record).await?;
                }
            }
            // wakeup() from another task: stop cleanly.
            Err(KrafkaError::Wakeup) => return Ok(()),
            Err(e) if e.is_retriable() => {
                if retries >= 3 {
                    return Err(e);
                }
                tokio::time::sleep(Duration::from_millis(100 << retries)).await;
                retries += 1;
            }
            Err(KrafkaError::RecordDeserialization { topic, partition, offset, source, .. })
                if may_skip(&source) => {
                consumer.seek(&topic, partition, offset.saturating_add(1)).await?;
                retries = 0;
            }
            Err(e) => return Err(e),
        }
    }
}
```

Pass `|_| false` unless the decoder can positively identify malformed input
and discarding it is acceptable; if the record matters, write it to a
dead-letter topic before seeking past it, and commit only after the preceding
records are handled.

Run `cargo run --example recovery --features test-broker` to exercise these
decisions offline, including an unacknowledged append and a failed transaction.

## Producer Error Handling

A send fails immediately or after exhausting `delivery_timeout`. With
`possibly_written: true`, sending again can create a duplicate, so pass the
original error on:

```rust,compile
use krafka::Record;
use krafka::producer::Producer;
use krafka::error::{ErrorCode, KrafkaError};

async fn send_critical_message(producer: &Producer, record: Record) -> krafka::Result<()> {
    match producer.send(record).await {
        Ok(metadata) => {
            println!("Message sent to {}:{}", metadata.partition, metadata.offset);
            Ok(())
        }
        Err(e) if e.broker_code() == Some(ErrorCode::MessageTooLarge) => {
            // This one record is larger than the topic accepts; resending cannot help.
            Err(KrafkaError::config("record exceeds the topic's max.message.bytes"))
        }
        Err(e @ KrafkaError::DeliveryTimeout { possibly_written: true, .. }) => {
            // Preserve the unknown outcome for reconciliation by event ID.
            eprintln!("delivery unknown, reconcile before resending");
            Err(e)
        }
        Err(e) => Err(e),
    }
}
```

## Admin Error Handling

Admin operations over several items return a result per item; see
[One result per item](@/docs/admin.md#one-result-per-item) for matching
`TopicAlreadyExists` and other per-item broker codes.

## Dead Letter Queue

A _dead-letter queue_ (DLQ) receives consumed records that cannot be
processed, so one poison pill does not block the partition. Send the record
to a dead-letter topic with an ordinary `Producer`; `krafka::dlq::record_for`
builds the record and attaches provenance headers:

| Header | Value |
|--------|-------|
| `__krafka.dlq.original.topic` | original topic name |
| `__krafka.dlq.original.partition` | partition number |
| `__krafka.dlq.original.offset` | record offset |
| `__krafka.dlq.exception.message` | error description |

```rust,compile
use krafka::consumer::ConsumerRecord;
use krafka::producer::Producer;

async fn dead_letter(
    dlq: &Producer,
    record: &ConsumerRecord,
    error: &str,
) -> krafka::Result<()> {
    dlq.send(krafka::dlq::record_for("my-topic.DLQ", record, &error))
        .await?;
    Ok(())
}
```

The record keeps the original key, value and headers, with the provenance
headers appended after them, and no partition: the dead-letter topic chooses
its own. `record_for` preserves nulls: a tombstone stays a tombstone and a null
header value stays null, which matters when the dead-letter topic is itself
compacted. See
[Tombstones and Compacted Topics](@/docs/producer.md#tombstones-and-compacted-topics).

A failed *send* returns its error to the caller; `send` takes the record by
value, so clone it first to route it elsewhere on failure.

## Guidelines

- **Do not wrap sends in a retry loop.** The producer retries until
  `delivery_timeout`; an error from `send()` is what is left after that.
  Resend only a `DeliveryTimeout { possibly_written: false }`, or accept
  duplicates. Raise `delivery_timeout` rather than adding a loop.
- **Stop on fatal errors.** `is_fatal()` means the client cannot continue:
  close it and build a new one, or exit.
- **Log with context**: topic, partition and offset alongside the error.

## Next Steps

- [Configuration Reference](@/docs/configuration.md) - Timeout and retry settings

+++
title = "Troubleshooting"
description = "Fix common Kafka client problems in Rust: consumer receives nothing, duplicates, rebalance loops, growing lag, delivery timeouts and connection failures."
weight = 118

[extra]
slug_id = "troubleshooting"
seo_title = "Troubleshooting Kafka Consumers and Producers in Rust"
+++

Most Kafka client problems are configuration, not bugs: a new group starting at
the end of the log, auto-commit skipping records after a crash, processing that
outlasts `max_poll_interval`, or brokers advertising an address the client
cannot reach. Find the symptom below, then check the causes in order. For what
an error means and whether it is retriable, see
[Error Handling](@/docs/errors.md). For a stall, start with the busy and active timers in [Metrics](@/docs/metrics.md) and
enable `krafka::network=debug` to see which broker handled each request.

## The consumer receives nothing

- **It starts at the end.** A group with no committed offset starts at the end
  of each partition (`AutoOffsetReset::Latest`, the default). Records written
  before the first join are not read. Set `auto_offset_reset(AutoOffsetReset::Earliest)`
  ([Auto Offset Reset](@/docs/consumer.md#auto-offset-reset)).
- **The group already committed past them.** A group id that was used before
  resumes at its committed offset. Use a new group id, or
  [seek](@/docs/consumer.md#position-and-seeking) after the assignment.
- **The topic does not exist.** A subscription to a missing topic assigns
  nothing until the topic is created
  ([Metadata and topic creation](@/docs/consumer.md#metadata-and-topic-creation)).
- **An error was dropped.** A missing `READ` or `DESCRIBE` ACL is returned by
  `poll()` and `recv()`, not only logged
  ([Handling Poll Errors](@/docs/consumer.md#handling-poll-errors)).
- **The partitions are paused.** `paused_partitions()` lists them.
- **Nothing calls `poll()` or `recv()`.** The group join and the assignment are
  applied inside them.

## Records are processed twice

At-least-once delivery redelivers what was not committed. It happens after a
crash, a revocation or a loss, from the last commit onwards.

- Commit soon after processing, so the window is small.
- With concurrent processing, an [`OffsetTracker`](@/docs/consumer.md#concurrent-processing)
  commits finished records even when they finish out of order.
- Make the handler idempotent, for example with an upsert keyed on topic,
  partition and offset.
- For exactly-once output to Kafka, use
  [consume-transform-produce](@/docs/cookbook.md#exactly-once-consume-transform-produce).

## Records are missing after a crash

Auto-commit (the default) commits what `poll()` returned, whether or not it was
processed. A crash after that commit skips those records. Build the consumer
with `enable_auto_commit(false)` and commit after processing
([Offset Commit](@/docs/consumer.md#offset-commit)).

## The group rebalances again and again, or partitions are lost

- **Processing exceeds `max_poll_interval`** (5 min by default). A member that
  does not poll within it leaves the group and reports its partitions to
  `on_partitions_lost`. Lower `max_poll_records`, speed up the handler, or
  process concurrently ([Poll interval](@/docs/consumer.md#poll-interval-max-poll-interval)).
  `krafka_consumer_last_poll_age_seconds / krafka_consumer_max_poll_interval_seconds`
  approaching 1 shows it before the member leaves, and `health().group` reads
  `Lost` after ([Metrics](@/docs/metrics.md#alerting-on-a-consumer)).
- **Pods restart.** Each new member triggers a rebalance. A
  [static member](@/docs/consumer.md#static-group-membership-kip-345) that
  rejoins within `session_timeout` keeps its partitions.
- **Shutdown does not leave the group.** A process killed before `close()`
  holds its partitions until the session times out. Handle `SIGTERM`
  ([On Kubernetes](@/docs/consumer.md#on-kubernetes)).

## One partition's lag keeps growing

- **A record never finished.** With an `OffsetTracker`, a record whose
  `InFlight` was dropped without `done()` holds its partition back. The log
  says `a tracked record was dropped without done()`. Fix the handler path that
  dropped it. A restart processes the record again.
- **A record cannot be decoded.** A typed consumer returns
  `KrafkaError::RecordDeserialization` and retries the same record on the next
  call. Route it to a
  [dead-letter topic](@/docs/cookbook.md#route-poison-records-to-a-dead-letter-topic)
  and seek past it.
- **The partition is paused** and was never resumed.

`lag()` reports position, watermarks and lag per partition without a request.
`partition_lag_series(cap)` puts the highest-lag partitions in the metrics as
`krafka_consumer_partition_lag{topic,partition}`, so the stuck one is named
([Metrics](@/docs/metrics.md#alerting-on-a-consumer)).

## A commit fails with `REBALANCE_IN_PROGRESS`

A classic group is in a join round. Retry after the next `poll()`.
`OffsetTracker::commit` keeps the finished records and sends them with its next
commit instead of failing.

## `send` fails with `DeliveryTimeout`

The record was not acknowledged within `delivery_timeout` (2 min by default).
`possibly_written` says whether it may be in the log. Reconcile before you
resend ([Retries and delivery timeout](@/docs/producer.md#retries-and-delivery-timeout)).

## `send` or `enqueue` is slow or times out before sending

The producer's buffer is full and the call waits for space, up to `max_block`
(60 s by default). The broker or the network is slower than the send rate.
Keyless records avoid a slow broker's partitions; keyed ones wait for theirs.
Compare `admission` with `producing` in the producer metrics, and see
[Memory Backpressure](@/docs/producer.md#memory-backpressure).

## `connect()` fails or requests go to the wrong address

`connect()` fetches metadata, so a wrong bootstrap address or credential fails
there. Later requests go to the addresses the brokers advertise
(`advertised.listeners`). An address that is reachable only inside a container
network fails from outside it. Enable `krafka::network=debug` to see which
broker handled each request.

## The TLS handshake hangs or resets

- **A middlebox drops the large ClientHello.** Post-quantum key exchange makes
  the first TLS message over 1 KB larger. If plaintext connections work on the
  same path, [turn the hybrid group off](@/docs/authentication.md#key-exchange-and-post-quantum)
  to confirm it.
- **The listener is not TLS.** A plaintext listener closes or ignores a TLS
  handshake. Check the port against the broker's `listeners`.

## Authentication fails after running for a while

A token or credential expired and its renewal failed. A message that names
`token endpoint host:port` on a retriable error means the identity provider
is down or overloaded, and the client retries until it recovers. A fatal
`Auth` error with an OAuth code such as `invalid_client` means the provider
refused the credential. See
[Authentication and renewal](@/docs/errors.md#authentication-and-renewal).

## A request fails with `UNSUPPORTED_VERSION`

krafka needs Apache Kafka 3.9 or later. An explicit
`GroupProtocol::Consumer` needs 4.0 (the default `Auto` falls back to classic),
and share groups need 4.2. The error names the missing feature and the setting
that avoids it ([table](@/docs/protocol.md#a-cluster-without-a-feature)).

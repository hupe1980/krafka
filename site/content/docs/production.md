+++
title = "Production Checklist"
description = "Kafka production checklist for Rust services: offset commits, rebalances, delivery guarantees, graceful shutdown, security, metrics and health probes."
weight = 95

[extra]
slug_id = "production"
seo_title = "Kafka Production Checklist for Rust Services"
+++

Before a krafka service goes live, decide where new consumer groups start,
when offsets are committed, how shutdown leaves the group, which delivery
guarantee the producer gives, and what you alert on. Each item below names the
default and when to change it. When something goes wrong, start from
[Troubleshooting](@/docs/troubleshooting.md).

## Consumers

- [ ] **Where a new group starts.** `AutoOffsetReset::Latest` (the default)
  skips what was written before the first join. Set `Earliest` to read it
  ([Auto Offset Reset](@/docs/consumer.md#auto-offset-reset)).
- [ ] **When offsets are committed.** Auto-commit (the default) commits what
  `poll()` returned, processed or not. For at-least-once, set
  `enable_auto_commit(false)` and commit after processing
  ([Offset Commit](@/docs/consumer.md#offset-commit)).
- [ ] **Concurrent processing.** Use an `OffsetTracker` so that only finished
  records are committed
  ([recipe](@/docs/cookbook.md#process-partitions-concurrently-and-commit-what-finished)).
- [ ] **Poison records.** Decide whether a record that cannot be processed
  stops its partition or goes to a
  [dead-letter topic](@/docs/cookbook.md#route-poison-records-to-a-dead-letter-topic).
- [ ] **Slow batches.** The slowest batch must finish within
  `max_poll_interval` (5 min). Lower `max_poll_records` (500) for slow
  handlers.
- [ ] **Group protocol.** `GroupProtocol::Auto` (the default) uses the KIP-848
  consumer protocol, which rebalances incrementally on the broker, where the
  coordinator serves it (Kafka 4.0+), and classic otherwise. Pin `Consumer` or
  `Classic` only to rule out the other
  ([Choosing the group protocol](@/docs/consumer.md#choosing-the-group-protocol)).
- [ ] **Restarts without rebalances.** Give each replica a stable
  `group_instance_id`, such as the StatefulSet pod name
  ([Static Group Membership](@/docs/consumer.md#static-group-membership-kip-345)).
- [ ] **Shutdown.** Handle `SIGTERM`, commit, then `close()` within the grace
  period ([On Kubernetes](@/docs/consumer.md#on-kubernetes)).

## Producers

- [ ] **Delivery.** Idempotence and `Acks::All` are the defaults. Keep them
  unless you can lose or duplicate records.
- [ ] **Timeouts.** `delivery_timeout` (2 min) bounds retries. On
  `DeliveryTimeout`, read `possibly_written` before resending
  ([Retries and delivery timeout](@/docs/producer.md#retries-and-delivery-timeout)).
- [ ] **Backpressure.** `send` and `enqueue` wait up to `max_block` (60 s) for
  buffer space ([Memory Backpressure](@/docs/producer.md#memory-backpressure)).
- [ ] **Shutdown.** `close()` delivers what is queued. Call it before the
  process exits.
- [ ] **Transactions.** One stable transactional id per producer instance,
  reused across restarts so that the restarted instance fences the old one
  ([Transactional Producer](@/docs/producer.md#transactional-producer)).

## Connection and security

- [ ] **One `Kafka` per cluster.** Build every client from one handle; they
  share its connection pool. Budget for [private fetch and coordination
  sockets](@/docs/architecture.md#connections).
- [ ] **TLS and SASL.** Configure them once on the `Kafka` builder. Rotate
  certificates and revocation lists with `tls_reload_interval` or `refresh_tls()`
  ([Authentication](@/docs/authentication.md)).
- [ ] **Client id.** Set `client_id` so broker logs, quotas and metrics name
  the service.

## Monitoring

- [ ] **Metrics.** Export `metrics().prometheus_text()`. Alert on p99 latency
  with `histogram_quantile`, on producer errors, on consumer lag with
  `partition_lag_series` to name a stuck partition, and on poll age against
  `max_poll_interval` ([Metrics](@/docs/metrics.md#alerting-on-a-consumer)).
- [ ] **Probes.** Answer the liveness probe with `kafka.health().is_live()`
  and the readiness probe with `is_ready()`; each producer, consumer and share consumer also has its own
  `health()`
  ([Health probes](@/docs/metrics.md#health-probes)).
- [ ] **Traces.** Bridge the `tracing` spans to your collector. Keys and
  values are never recorded.
- [ ] **Tests.** Run your failure paths against the in-process
  [fake broker](@/docs/testing.md) with injected faults.

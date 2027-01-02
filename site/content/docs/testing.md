+++
title = "Testing"
description = "Test Rust Kafka code without Docker: an in-process fake broker with fault injection, paused-clock timers, and testcontainers for a real broker."
weight = 115

[extra]
slug_id = "testing"
seo_title = "Test Kafka Code in Rust without Docker: Fake Broker"
+++

To test Kafka code in Rust without a cluster, enable krafka's `test-broker`
feature and start `krafka::testing::FakeBroker`: an in-process broker that
speaks the Kafka wire protocol over TCP or in-memory streams. Your code gets a
real `Producer`, `Consumer`, `ShareConsumer` or `AdminClient`, and the test
decides what the broker does: move a leader, fail over a coordinator, lose
the answer to a write that landed, corrupt a batch's CRC. For behaviour the
fake does not model, run a real broker with
[testcontainers](#testing-against-a-real-broker-with-testcontainers).

```sh
cargo add --dev krafka --features test-broker
```

`krafka::testing` is **outside semver**: any release may change it.

## Run the round trip

From a krafka checkout:

```sh
cargo run --locked --example fake_broker --features test-broker
```

It publishes an order, reads offset 0 and commits offset 1, then retries a lost
acknowledgement and a `NOT_LEADER_OR_FOLLOWER`, checking the broker log after each.

## A first test

```rust,compile
use krafka::testing::FakeBroker;
use krafka::producer::Producer;

#[tokio::test]
async fn records_reach_the_broker() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("orders", 1);

    let producer = krafka::Kafka::builder(broker.bootstrap_servers())
        .connect()
        .await
        .unwrap()
        .producer()
        .build()
        .await
        .unwrap();

    producer.send(krafka::Record::new("orders", "payload")).await.unwrap();

    assert_eq!(broker.next_offset("orders", 0), Some(1));
}
```

`start()` binds one broker to an ephemeral loopback port; `start_cluster(n)`
binds `n`, for leader moves and coordinator failover.

## Testing your code under a fault

Hand your function the client built from the fake broker, install a fault,
and assert on what your function returned and what reached the log. Here the
broker appends the first batch and then drops the connection before
answering.

```rust,compile
use krafka::producer::Producer;
use krafka::testing::{ApiKey, Control, FakeBroker};
use krafka::{Kafka, Record};

// Application code: publish an order, keyed by its id.
async fn publish_order(producer: &Producer, order_id: &str) -> krafka::Result<i64> {
    let metadata = producer
        .send(Record::new("orders", format!("order {order_id} created")).key(order_id.to_owned()))
        .await?;
    Ok(metadata.offset)
}

// The test: the body of a `#[tokio::test] async fn … -> krafka::Result<()>`.
let broker = FakeBroker::start().await?;
broker.create_topic("orders", 1);
let producer = Kafka::builder(broker.bootstrap_servers())
    .connect()
    .await?
    .producer()
    .build()
    .await?;

// Apply the Produce, then lose its answer.
broker.on_once(ApiKey::Produce, |_| Control::ApplyThen(Box::new(Control::Disconnect)));

let offset = publish_order(&producer, "1001").await?;

assert_eq!(offset, 0);
assert_eq!(broker.request_count(ApiKey::Produce), 2, "the producer retried");
assert_eq!(broker.next_offset("orders", 0), Some(1), "the order is in the log once");
```

The idempotent producer retries with the same producer ID and sequence, and
the broker acknowledges the retry without writing it again, as Kafka does.
The same shape tests a consumer loop (fail an `OffsetCommit`, move the
coordinator), a share-group worker (`share_acknowledgements`) or an admin
workflow.

## Timers in milliseconds: the in-memory cluster

`FakeBroker::start_in_memory(n)` starts the same cluster without sockets;
clients built from `broker.kafka()` reach it over in-memory streams. The test
can then run on Tokio's paused clock: a five-second linger takes microseconds
and fires at exactly five seconds.

```rust,compile
use std::time::Duration;
use krafka::testing::{ApiKey, FakeBroker};

#[tokio::test(start_paused = true)]
async fn a_batch_waits_for_its_linger() {
    let broker = FakeBroker::start_in_memory(1);
    broker.create_topic("orders", 1);
    let producer = broker
        .kafka()
        .connect()
        .await
        .unwrap()
        .producer()
        .linger(Duration::from_secs(5))
        .build()
        .await
        .unwrap();
    let start = tokio::time::Instant::now();
    let handle = producer
        .enqueue(krafka::Record::new("orders", "payload").partition(0))
        .await
        .unwrap();

    tokio::time::sleep_until(start + Duration::from_millis(4999)).await;
    assert_eq!(broker.request_count(ApiKey::Produce), 0);
    tokio::time::sleep_until(start + Duration::from_millis(5001)).await;
    assert_eq!(broker.request_count(ApiKey::Produce), 1);
    handle.await.unwrap();
}
```

- `start_paused = true` needs Tokio's `test-util` feature.
- Only `broker.kafka()` reaches an in-memory cluster; TLS and SASL are not
  available over it.
- Each recorded request carries `at`, its arrival time on Tokio's clock.
- A test that hangs under the paused clock has found a busy loop: a task that
  never awaits a timer stops time.
- `krafka::testing::seed_rng(seed)` seeds the client's random draws (backoff
  jitter, keyless partitioning, broker order, member IDs) on the calling
  thread, so a current-thread paused-clock test replays exactly.

## Injecting faults

A `Fault` says which requests to catch and what the broker does with them.
`broker.inject(fault)` installs it and returns a `FaultHandle`:

```rust,compile
use std::time::Duration;
use krafka::error::ErrorCode;
use krafka::testing::{ApiKey, Control, FakeBroker, Fault};

let broker = FakeBroker::start_cluster(3).await?;
broker.create_topic("orders", 3);

let fault = broker.inject(
    Fault::new(ApiKey::Fetch)
        .topic("orders")
        .partition(1)
        .times(2)
        .then(Control::Error(ErrorCode::NotLeaderForPartition)),
);

// ... run the code under test ...

fault.wait(2, Duration::from_secs(5)).await?; // the 2nd hit, or KrafkaError::Timeout
assert_eq!(fault.hits(), 2);
let seen = fault.observe();                    // the matched requests, oldest first
fault.remove();                                // stop matching now
```

| Filter | Matches requests that |
|---|---|
| `.topic(name)` | name the topic |
| `.partition(p)` | name partition `p` of that topic, or of any topic without `.topic` |
| `.group(id)` | are for the consumer or share group (group APIs, offset commits and fetches, `AddOffsetsToTxn`, `TxnOffsetCommit`, the group key of `FindCoordinator`) |
| `.node(id)` | arrive at that broker |
| `.when(\|req\| …)` | satisfy a predicate over the `RequestInfo`; it runs on the request path and must not block |

- Unset filters match everything; the first matching fault, in injection
  order, applies. `clear_faults()` removes them all.
- `.times(n)` caps the hits. `.then(control)` applies one `Control`,
  `.then_with(|req| …)` chooses per request; with neither, the fault only
  counts (a probe).
- A control applies to the **whole request**. One `Fetch` carries every
  partition its broker leads, so to fault one partition, give it its own
  leader with `set_leader`.
- `RequestInfo` carries the API, version, node, `api_call_index`, and the
  request's `topics`, `partitions` and `group`. A handle keeps the latest 1024
  matches.

`on`, `on_once` and `on_times(api, n, hook)` are shorthand for an API-only
fault with a per-request hook, and return the same handle:

```rust,compile
use krafka::admin::{CreateTopicsOptions, NewTopic};
use krafka::error::ErrorCode;
use krafka::testing::{ApiKey, Control, FakeBroker};

let broker = FakeBroker::start().await?;
let admin = krafka::Kafka::builder(broker.bootstrap_servers()).connect().await?.admin();

// Exactly one CreateTopics lands on a non-controller; the rest are served.
let hook = broker.on_once(ApiKey::CreateTopics, |_| Control::Error(ErrorCode::NotController));

let results = admin
    .create_topics([NewTopic::new("orders", 3, 1)?], CreateTopicsOptions::default())
    .await?;

assert!(results["orders"].is_ok(), "the client should have retried");
assert_eq!(hook.hits(), 1);
assert_eq!(broker.request_count(ApiKey::CreateTopics), 2);
```

| `Control` | What the broker does |
|---|---|
| `Pass` | Falls through to the default handler |
| `Error(code)` | Answers with a valid response carrying `code` where that API has it (top level, per topic or per partition) |
| `Delay(d)` | Waits, then answers normally; past the request timeout, the answer arrives after the client gave up |
| `DelayThen(d, ctrl)` | Waits, then applies the nested control |
| `Disconnect` | Drops the connection without answering |
| `Silence` | Never answers and holds the connection open, blocking every later request on it |
| `CorruptRecords` | Answers a `Fetch` with a byte flipped inside the CRC-covered region (`Fetch` only) |
| `ApplyThen(ctrl)` | Serves the request, then answers as `ctrl` says. `ApplyThen(Disconnect)` is "outcome unknown": the write, commit or acknowledgement happened and the client never hears |

`Error` works on every API the broker serves; for `ShareFetch` and
`ShareAcknowledge`, partition-scoped codes go on each partition.

Other broker behaviour:

- `set_topic_authorized_operations(topic, ops)` limits what the client may do
  with a topic. The broker refuses the rest with `TOPIC_AUTHORIZATION_FAILED`,
  so you can test a missing ACL and a later grant.
- A topic's `max.message.bytes` is enforced: a larger batch is refused with
  `MESSAGE_TOO_LARGE`.
- `set_throttle(api, d)` reports `throttle_time_ms` on every response to that
  API (KIP-219).
- `require_sasl_plain(user, password)` makes every broker demand SASL/PLAIN,
  and `require_sasl_oauthbearer(token)` demands SASL/OAUTHBEARER with that
  bearer token. Put a token endpoint you control in front of it to test
  `OidcTokenProvider` end to end. `set_sasl_session_lifetime(d)` makes later
  handshakes advertise a lifetime
  (KIP-368), after which the socket closes on its next request.

MSK IAM has its own loopback test, `cargo test --all-features --lib
eks_pod_identity`, with no AWS account; see
[EKS Pod Identity](@/docs/authentication.md#eks-pod-identity).

## Moving the cluster around

The cluster is mutable mid-test:

```rust,compile
use krafka::testing::FakeBroker;

let broker = FakeBroker::start_cluster(3).await?;
broker.create_topic("orders", 1);

// Partition 0's leader moves from broker 0 to broker 1.
broker.set_leader("orders", 0, 1);
broker.bump_leader_epoch("orders", 0);

// The group coordinator fails over.
broker.set_group_coordinator("my-group", 2);

// The controller is lost entirely.
broker.set_controller(-1);

// A broker is up but out of the cluster's view.
broker.set_broker_online(1, false);

// The topic grows to 4 partitions, as a `CreatePartitions` admin call would.
// Returns how many partitions were added; Kafka never removes them.
broker.add_partitions("orders", 4);

// The topic is deleted and re-created: a new topic ID, leader epochs from 0.
broker.delete_topic("orders");
broker.create_topic("orders", 1);

// A broker advertises a rack in Metadata.
broker.set_broker_rack(1, Some("eu-west-1b"));

// A broker crashes: its connections drop and new ones are refused; its logs
// survive. Then it comes back.
broker.crash(1);
broker.restart(1);

// A broker joins, leading nothing until leadership moves to it.
let joined = broker.add_node().await?;

// A seeded election: the same seed moves the same leaders. Returns how many
// moved; each moved partition's leader epoch is bumped.
broker.shuffle_leaders(7);

// A broker is decommissioned: its leaderships, coordinators and the controller
// move to the remaining brokers, its connections drop and Metadata stops
// listing it. Removing the last broker is an error.
broker.remove_node(joined)?;
```

`set_txn_coordinator` moves a transactional ID's coordinator; `with_state`
reaches anything without a named setter.

## Transactions and exactly-once

The broker runs the full transaction protocol, with real control batches and
`read_committed` isolation, so consume-transform-produce runs in-process:

```rust,compile
use krafka::testing::FakeBroker;

let broker = FakeBroker::start().await?;
broker.create_topic("orders", 1);

let producer = krafka::Kafka::builder(broker.bootstrap_servers())
    .connect()
    .await?
    .producer()
    .build_transactional("checkout-0")
    .await?;

producer.begin()?;
producer.send(krafka::Record::new("orders", "payload")).await?;
producer.flush().await?;

// Until the commit lands, a read_committed consumer may not read past the
// transaction's first record.
assert_eq!(broker.last_stable_offset("orders", 0), Some(0));

producer.commit().await?;
```

### Replay an aborted transform

From a checkout, `just sim-replay atomic_transform 1` replays a seeded run
that aborts one input and loses one commit response, restarts the producer
under the same transactional ID, and checks that a `read_committed` reader
sees each output once, in order. Change the seed to move the faults. It
covers TV1, TV2 and TV3 (with `unstable-protocol`), but not prepared
transaction recovery.

### Choosing the transaction protocol

`set_transaction_version` finalizes the cluster's `transaction.version`
feature, which the client reads from `ApiVersions`:

| Level | Protocol | What the client does |
|---|---|---|
| `0` or `1` *(default)* | TV1 | Registers partitions with `AddPartitionsToTxn` and the offsets topic with `AddOffsetsToTxn` before writing |
| `2` | TV2 (KIP-890) | Sends neither — `Produce` and `TxnOffsetCommit` carry the transactional ID, and `EndTxn` returns a bumped epoch |

```rust,compile
use krafka::testing::{ApiKey, FakeBroker};

let broker = FakeBroker::start().await?;
broker.create_topic("orders", 1);
broker.set_transaction_version(2);

let producer = krafka::Kafka::builder(broker.bootstrap_servers())
    .connect()
    .await?
    .producer()
    .build_transactional("checkout-0")
    .await?;
producer.begin()?;
producer.send(krafka::Record::new("orders", "payload")).await?;
producer.commit().await?;

assert_eq!(
    broker.request_count(ApiKey::AddPartitionsToTxn), 0,
    "under TV2 the client registers no partitions",
);
```

### Inspecting transaction state

```rust
broker.transactional_producer("checkout-0");   // (producer_id, epoch)
broker.transaction_is_open("checkout-0");      // is a transaction in flight?
broker.transaction_status("checkout-0");       // the coordinator's TxnStatus
broker.last_stable_offset("orders", 0);        // the read_committed ceiling
broker.aborted_transactions("orders", 0);      // (producer_id, first_offset) pairs
broker.committed_offset("etl-group", "orders", 0);
broker.committed_records("orders")?;           // what a read_committed reader sees
broker.all_records("orders")?;                 // every data record in the log
```

To assert fencing, re-initialise a transactional ID: `transactional_producer`
must show the same producer ID at a higher epoch (and under TV2, every
completed transaction bumps it). Three methods reach the
coordinator's other states:

```rust
// EndTxn leaves the transaction prepared; the producer's next InitProducerId,
// AddPartitionsToTxn and TV2 Produce see CONCURRENT_TRANSACTIONS until
// the markers are written.
broker.hold_transaction_markers(true);
// ...
broker.hold_transaction_markers(false); // write them now

// The coordinator times the transaction out: epoch bumped, abort markers.
broker.abort_transaction("checkout-0");

// The coordinator forgets the transaction and its partitions keep it open: a
// hanging transaction, for code that finds and aborts one.
broker.forget_transaction("checkout-0");
```

### Idempotence

Each partition leader keeps Kafka's producer state: the epoch and the last
five batches per producer ID. A matching retry is acknowledged at its first
offset; a sequence gap is `OUT_OF_ORDER_SEQUENCE_NUMBER`; a stale epoch is
`INVALID_PRODUCER_EPOCH`. A transactional write must carry the coordinator's
producer ID and epoch, for a partition in the transaction.

`set_idempotence(false)` turns this off (the negative control for
de-duplication). `clear_producer_state(topic, partition)` forgets a
partition's producer state, as retention does.

## Being an older broker

`set_api_versions` overrides the range the broker advertises for one API, to
test how the client behaves against a broker too old for a feature:

```rust,compile
use krafka::admin::{FeatureUpdateKey, UpdateFeaturesOptions};
use krafka::testing::{ApiKey, FakeBroker};

let broker = FakeBroker::start().await?;
let admin = krafka::Kafka::builder(broker.bootstrap_servers()).connect().await?.admin();

// A broker predating KIP-584's `ValidateOnly` field.
broker.set_api_versions(ApiKey::UpdateFeatures, 0, 0);

let outcome = admin
    .update_features(
        vec![FeatureUpdateKey::upgrade("transaction.version", 2)],
        UpdateFeaturesOptions::default().validate_only(true),
    )
    .await;

assert!(outcome.is_err());
assert_eq!(
    broker.request_count(ApiKey::UpdateFeatures), 0,
    "the dry run is refused before anything is sent",
);
```

`emulate(KafkaVersion::V3_9)` or `emulate(KafkaVersion::V4_0)` advertises
the API versions recorded from those `apache/kafka` releases, intersected
with what the fake serves. Under 3.9 the client runs TV1 transactions even
with `transaction.version` 2, and a KIP-848 consumer is refused with the
classic protocol named as the fix. Telemetry APIs are hidden, as on a broker
without a telemetry plugin. `set_api_versions` ranges are clipped the same
way; finalized features stay as the test sets them.

## Recipes

Each recipe is a complete test that asserts on its fault's hits, so it fails
if the fault never fires.

### Ownership loss

The coordinator fences a KIP-848 member on one heartbeat. The member rejoins and keeps consuming.

```rust,compile
use std::time::Duration;
use krafka::consumer::{AutoOffsetReset, GroupProtocol};
use krafka::error::ErrorCode;
use krafka::testing::{ApiKey, Control, FakeBroker, Fault};
use krafka::{Kafka, Record};

#[tokio::test]
async fn a_fenced_member_rejoins_and_keeps_consuming() -> krafka::Result<()> {
    let broker = FakeBroker::start().await?;
    broker.create_topic("orders", 1);
    let kafka = Kafka::builder(broker.bootstrap_servers()).connect().await?;
    let consumer = kafka
        .consumer("billing")
        .group_protocol(GroupProtocol::Consumer)
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .build()
        .await?;
    consumer.subscribe(&["orders"]).await?;
    while consumer.assignment().await.is_empty() {
        consumer.poll(Duration::from_millis(100)).await?;
    }

    // The coordinator fences the member on its next heartbeat.
    let fenced = broker.inject(
        Fault::new(ApiKey::ConsumerGroupHeartbeat)
            .group("billing")
            .times(1)
            .then(Control::Error(ErrorCode::FencedMemberEpoch)),
    );
    fenced.wait(1, Duration::from_secs(10)).await?;

    kafka.producer().build().await?.send(Record::new("orders", "order 1")).await?;
    let mut records = Vec::new();
    while records.is_empty() {
        records = consumer.poll(Duration::from_millis(100)).await?;
    }
    assert_eq!(records[0].value_str(), Some("order 1"));
    assert_eq!(fenced.hits(), 1);
    Ok(())
}
```

### Leader move

The leader moves to another broker. The producer follows it, and a probe on the new leader proves where the write landed.

```rust,compile
use krafka::testing::{ApiKey, FakeBroker, Fault};
use krafka::{Kafka, Record};

#[tokio::test]
async fn a_moved_leader_is_followed() -> krafka::Result<()> {
    let broker = FakeBroker::start_cluster(2).await?;
    broker.create_topic("orders", 1);
    let producer = Kafka::builder(broker.bootstrap_servers()).connect().await?.producer().build().await?;
    producer.send(Record::new("orders", "order 1")).await?;

    broker.set_leader("orders", 0, 1);
    let on_new_leader = broker.inject(Fault::new(ApiKey::Produce).topic("orders").node(1));
    producer.send(Record::new("orders", "order 2")).await?;

    assert_eq!(on_new_leader.hits(), 1);
    assert_eq!(broker.next_offset("orders", 0), Some(2));
    Ok(())
}
```

### Node churn

A broker joins, leaders are reshuffled, and two brokers leave while the producer writes to every partition.

```rust,compile
use krafka::testing::FakeBroker;
use krafka::{Kafka, Record};

#[tokio::test]
async fn writes_survive_node_churn() -> krafka::Result<()> {
    let broker = FakeBroker::start_cluster(3).await?;
    broker.create_topic("orders", 3);
    let producer = Kafka::builder(broker.bootstrap_servers()).connect().await?.producer().build().await?;

    let joined = broker.add_node().await?;
    broker.shuffle_leaders(42);
    for i in 0..3 {
        producer.send(Record::new("orders", format!("order {i}")).partition(i)).await?;
    }
    broker.remove_node(0)?;
    broker.remove_node(joined)?;
    for i in 0..3 {
        producer.send(Record::new("orders", format!("order {}", i + 3)).partition(i)).await?;
    }

    let written: i64 = (0..3).filter_map(|p| broker.next_offset("orders", p)).sum();
    assert_eq!(written, 6);
    Ok(())
}
```

### Old broker

Against Kafka 3.9, the client stays on TV1 even with `transaction.version` 2 finalized.

```rust,compile
use krafka::testing::{ApiKey, FakeBroker, Fault, KafkaVersion};
use krafka::{Kafka, Record};

#[tokio::test]
async fn kafka_3_9_runs_tv1_transactions() -> krafka::Result<()> {
    let broker = FakeBroker::start().await?;
    broker.create_topic("orders", 1);
    broker.set_transaction_version(2);
    broker.emulate(KafkaVersion::V3_9);
    let registered = broker.inject(Fault::new(ApiKey::AddPartitionsToTxn).topic("orders"));

    let producer = Kafka::builder(broker.bootstrap_servers())
        .connect()
        .await?
        .producer()
        .build_transactional("checkout-0")
        .await?;
    producer.begin()?;
    producer.send(Record::new("orders", "order 1")).await?;
    producer.commit().await?;

    assert_eq!(registered.hits(), 1, "3.9 has no Produce v12, so the client stays on TV1");
    Ok(())
}
```

### Coordinator move

The group moves to another broker. The old one answers `NOT_COORDINATOR`, and the commit lands on the new one.

```rust,compile
use std::time::Duration;
use krafka::consumer::AutoOffsetReset;
use krafka::error::ErrorCode;
use krafka::testing::{ApiKey, Control, FakeBroker, Fault};
use krafka::{Kafka, Record};

#[tokio::test]
async fn a_commit_follows_the_coordinator() -> krafka::Result<()> {
    let broker = FakeBroker::start_cluster(2).await?;
    broker.create_topic("orders", 1);
    let kafka = Kafka::builder(broker.bootstrap_servers()).connect().await?;
    kafka.producer().build().await?.send(Record::new("orders", "order 1")).await?;
    let consumer = kafka
        .consumer("billing")
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .build()
        .await?;
    consumer.subscribe(&["orders"]).await?;
    while consumer.poll(Duration::from_millis(100)).await?.is_empty() {}

    // The group moves to broker 1; broker 0 says so on the next commit.
    broker.set_group_coordinator("billing", 1);
    let moved = broker.inject(
        Fault::new(ApiKey::OffsetCommit)
            .group("billing")
            .node(0)
            .times(1)
            .then(Control::Error(ErrorCode::NotCoordinator)),
    );
    consumer.commit().await?;

    assert_eq!(moved.hits(), 1);
    assert_eq!(broker.committed_offset("billing", "orders", 0), Some(1));
    Ok(())
}
```

### Throttle

The broker reports a 300 ms throttle on `Produce`. The client mutes the connection until the throttle has passed.

```rust,compile
use std::time::Duration;
use krafka::testing::{ApiKey, FakeBroker, Fault};
use krafka::{Kafka, Record};

#[tokio::test]
async fn a_throttled_producer_waits() -> krafka::Result<()> {
    let broker = FakeBroker::start().await?;
    broker.create_topic("orders", 1);
    broker.set_throttle(ApiKey::Produce, Duration::from_millis(300));
    let produces = broker.inject(Fault::new(ApiKey::Produce));
    let producer = Kafka::builder(broker.bootstrap_servers()).connect().await?.producer().build().await?;

    producer.send(Record::new("orders", "order 1")).await?;
    producer.send(Record::new("orders", "order 2")).await?;

    assert_eq!(produces.hits(), 2);
    let at: Vec<Duration> = broker
        .requests()
        .iter()
        .filter(|r| r.api_key == ApiKey::Produce)
        .map(|r| r.at)
        .collect();
    assert!(at[1] - at[0] >= Duration::from_millis(300), "the connection stayed muted");
    Ok(())
}
```

### Ambiguous produce

The broker appends the batch and drops the connection before answering. The idempotent retry is acknowledged at the first offset and not written again.

```rust,compile
use krafka::testing::{ApiKey, Control, FakeBroker, Fault};
use krafka::{Kafka, Record};

#[tokio::test]
async fn a_lost_acknowledgement_is_not_a_duplicate() -> krafka::Result<()> {
    let broker = FakeBroker::start().await?;
    broker.create_topic("orders", 1);
    let lost = broker.inject(
        Fault::new(ApiKey::Produce)
            .times(1)
            .then(Control::ApplyThen(Box::new(Control::Disconnect))),
    );
    let producer = Kafka::builder(broker.bootstrap_servers()).connect().await?.producer().build().await?;

    let metadata = producer.send(Record::new("orders", "order 1")).await?;

    assert_eq!(lost.hits(), 1);
    assert_eq!(metadata.offset, 0);
    assert_eq!(broker.next_offset("orders", 0), Some(1), "written once");
    Ok(())
}
```

## Asserting on what the client did

```rust
broker.request_count(ApiKey::Metadata);          // how many times
broker.request_nodes(ApiKey::UpdateFeatures);    // which brokers, in order
broker.requests();                               // every RecordedRequest: API, version, node, connection, `at`
broker.clear_requests();                         // reset between phases
broker.open_connections();                       // connections open right now
broker.share_session_closes();                   // final-epoch share session closes, and via which API
broker.share_acknowledgements("group", "orders", 0); // every applied share ack (ShareAckType), per offset, in order
broker.list_offsets_lookups();                   // every ListOffsets lookup, with its isolation level
broker.leave_group_members();                    // members that left a classic group, and how
broker.consumer_group_heartbeats();              // every KIP-848 heartbeat

// Wait for the client to act, rather than sleeping and hoping.
broker.wait_for_requests(ApiKey::Fetch, 3, Duration::from_secs(5)).await;
broker.wait_for_request_on_node(ApiKey::Produce, 1, Duration::from_secs(5)).await;
```

Prefer `wait_for_requests` to a `sleep`, which is flaky on a loaded runner.

### Client telemetry

The broker answers KIP-714 `GetTelemetrySubscriptions` and `PushTelemetry`
once `set_telemetry` installs a subscription, and records every push:

```rust,compile
use std::time::Duration;
use krafka::testing::{FakeBroker, TelemetrySubscription};

let broker = FakeBroker::start().await?;
broker.set_telemetry(Some(TelemetrySubscription::new(
    ["org.apache.kafka.producer."],
    Duration::from_secs(1),
)));

let producer = krafka::Kafka::builder(broker.bootstrap_servers())
    .connect()
    .await?
    .producer()
    .build()
    .await?;
producer.close().await?;

// The last push before a client closes is marked terminating.
assert!(broker.telemetry_pushes().iter().any(|push| push.terminating));
```

## What the broker implements

The fake broker answers every API the client sends, over every version the
client speaks for the admin APIs, against one shared in-memory state. APIs no
client sends are not advertised, so the client refuses them before sending.

| Area | Behaviour |
|---|---|
| Produce and fetch | Fetch long-polls for `max_wait_ms` until `min_bytes`; `ListOffsets` latest is the last stable offset under `read_committed`; a `LogAppendTime` topic stamps batches with the broker's clock; `set_preferred_read_replica` sends consumers to a follower (KIP-392); `Metadata` auto-creates a named topic when allowed |
| Idempotence | De-duplication over the last five batches, sequence and epoch checks |
| Transactions | `InitProducerId` with KIP-360 fencing (an open transaction is aborted before a new incarnation), TV1 and TV2, `TxnOffsetCommit` with KIP-447 fencing, `EndTxn` with real control batches; staged offsets apply only on commit |
| Classic groups | `JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup`, offsets, `DescribeGroups` with the members' own subscription and assignment bytes |
| KIP-848 groups | Revoke-before-assign reconciliation; `uniform` and `range` assignors; 45 s session timeout; `OffsetCommit` member-epoch validation (`STALE_MEMBER_EPOCH`, `FENCED_MEMBER_EPOCH`) |
| KIP-932 share groups | Share sessions per broker, per-record acquisition and delivery counts, `Accept`/`Release`/`Reject`/`Renew`, 30 s locks checked on access, KIP-1206 record-limit acquisition, `ShareGroupDescribe` |
| Admin | `DeleteRecords` moves the log start; `CreatePartitions`, `OffsetForLeaderEpoch`, `ElectLeaders`, log dirs; reassignments held until `complete_reassignments()`; group, transaction and producer listings; configs over Kafka's defaults; ACLs, quotas, SCRAM credentials, delegation tokens (with SASL required), `DescribeQuorum` |
| Streams groups | `StreamsGroupDescribe` from a fixture set via `with_state`; joining needs a Streams runtime |
| Log truncation | `truncate(topic, partition, offset)` cuts a log back under a new leader epoch, so KIP-320 validation rewinds the consumer |
| Telemetry | KIP-714 subscriptions and pushes, once `set_telemetry` installs one |

## What it does not model

Test these against a real broker:

- **Share delivery limits and background expiry.** Lock deadlines are checked
  on access, not by a timer.
- **Classic rebalance barriers.** A classic join completes within the request
  that triggered it; there is no `PreparingRebalance` wait across members.
- **Transaction timeouts.** No timer aborts a transaction; use
  `abort_transaction`.
- **Producer-ID exhaustion** at epoch `i16::MAX`.
- **Replication, retention, compaction and quota enforcement.** One in-memory
  log per partition; quotas and configs other than `max.message.bytes` and
  `message.timestamp.type` are stored, not applied; ACLs are matched, not enforced (use
  `set_topic_authorized_operations`). Every broker acts as an in-sync replica, so
  `remove_node` never loses a record.
- **Performance.** Benchmarks against it measure the fake; see
  [Performance](@/docs/performance.md#benchmarking).

## Testing against a real broker with testcontainers

The [`testcontainers`](https://crates.io/crates/testcontainers) crate starts a
Kafka container from a test. The image's default configuration is a
single-node KRaft broker advertising `localhost:9092`, so the container's port
9092 is published on the same host port:

```toml
[dev-dependencies]
testcontainers = "0.29"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

```rust,compile
use std::time::Duration;
use krafka::admin::{CreateTopicsOptions, NewTopic};
use krafka::consumer::AutoOffsetReset;
use krafka::{Kafka, Record};
use testcontainers::core::{ContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

// One Kafka broker; the container is stopped and removed when the handle drops.
async fn start_kafka() -> ContainerAsync<GenericImage> {
    GenericImage::new("apache/kafka", "4.4.0")
        .with_exposed_port(ContainerPort::Tcp(9092))
        .with_wait_for(WaitFor::message_on_stdout("Kafka Server started"))
        .with_mapped_port(9092, ContainerPort::Tcp(9092))
        .start()
        .await
        .expect("start the Kafka container")
}

// The test: the body of a `#[tokio::test] async fn … -> krafka::Result<()>`.
let _container = start_kafka().await;
let kafka = Kafka::builder("localhost:9092").connect().await?;

kafka
    .admin()
    .create_topics([NewTopic::new("orders", 1, 1)?], CreateTopicsOptions::default())
    .await?;

let producer = kafka.producer().build().await?;
producer.send(Record::new("orders", "order 1001 created")).await?;

let consumer = kafka
    .consumer("orders-test")
    .auto_offset_reset(AutoOffsetReset::Earliest)
    .build()
    .await?;
consumer.subscribe(["orders"]).await?;
let records = consumer.poll(Duration::from_secs(10)).await?;
assert_eq!(records[0].value_str(), Some("order 1001 created"));
```

The fixed host port allows one container per machine; to run several, give
each its own port and set `KAFKA_ADVERTISED_LISTENERS` to match, which with
this image means supplying the full KRaft configuration through `KAFKA_*`
variables.

## Negative controls

Check a test by breaking what it guards and confirming it fails. The fake
broker's controls: `set_idempotence(false)` for de-duplication,
`set_transaction_version` for the transaction protocol, `set_api_versions` and
`emulate` for version negotiation, and a `Fault` no request matches for a
recipe that must fail without its fault.

## How krafka itself is tested

For contributors: `just ci` is the local gate, and each of its recipes is a
job behind the required `CI` check. It runs the unit, doc and fake-broker
tests, a deterministic simulation (`just sim`; replay one seed with
`just sim-replay <workload> <seed>`), cancel-safety tests, the no-C build
check, fuzzing, semver and minimal-version checks, and the Docker suites
against Apache Kafka 3.9 to 4.4 (`just integration-matrix`), SASL
(`just integration-sasl-matrix`) and Redpanda (`just integration-redpanda`).
`just broker-record` refreshes the
[broker operation matrix](@/docs/protocol.md#tested-broker-operations). Local
only: `just sim-long`, `just mutants`, `just client-cost` and
`just bench-check`. Run `just` for the full list.

+++
title = "Admin Client"
description = "Kafka admin client for Rust: create topics without auto-creation, check topic permissions, manage configs, ACLs, quotas, group offsets and the KRaft quorum."
weight = 60

[extra]
slug_id = "admin"
seo_title = "Kafka Admin Client for Rust"
+++

`AdminClient` is krafka's Kafka admin API, the Rust counterpart of Java's
`Admin`: create and delete topics, add partitions, describe and alter configs,
manage ACLs, client quotas, SCRAM credentials and delegation tokens, inspect
and reset consumer, share and Streams group offsets, find and abort hanging
transactions, and change features, replica placement and the KRaft quorum. Get
one with `kafka.admin()`; it shares the handle's connections and security.

## Basic Usage

```rust,compile
use krafka::admin::{AdminClient, ListTopicsOptions};
use krafka::auth::AuthConfig;
use krafka::error::Result;

#[tokio::main]
async fn main() -> Result<()> {
    let admin = krafka::Kafka::builder("localhost:9092")
        .security(AuthConfig::sasl_scram_sha512("username", "password")) // optional
        .connect()
        .await?
        .admin();

    let topics = admin.list_topics(ListTopicsOptions::default()).await?;
    println!("Topics: {topics:?}");

    admin.close().await?;
    Ok(())
}
```

Security is set on the handle; see [Authentication](@/docs/authentication.md).

## The shape of every operation

Every operation is one method taking krafka types and an options struct named
after it (`CreateTopicsOptions`, `ListOffsetsOptions`); `Default` is the usual
choice:

```rust,compile
use krafka::admin::{CreateTopicsOptions, NewTopic};
use std::time::Duration;

let options = CreateTopicsOptions::default()
    .validate_only(true)
    .timeout(Duration::from_secs(10));
let results = admin
    .create_topics([NewTopic::new("orders", 6, 3)?], options)
    .await?;
```

### One result per item

An operation over several items returns a `Result` **per item**, keyed by the
item; one failure does not fail the others. The outer `Result` fails only for
the whole call (closed client, invalid arguments). Per-item errors keep the
broker's code as `KrafkaError::Broker { code, .. }`:

```rust,compile
use krafka::admin::{CreateTopicsOptions, NewTopic};
use krafka::error::{ErrorCode, KrafkaError};

let results = admin
    .create_topics([NewTopic::new("orders", 6, 3)?], CreateTopicsOptions::default())
    .await?;
for (topic, result) in results {
    match result {
        Ok(created) => println!("created {topic} with ID {:?}", created.topic_id),
        Err(KrafkaError::Broker { code: ErrorCode::TopicAlreadyExists, .. }) => {
            println!("{topic} already exists");
        }
        Err(e) => return Err(e),
    }
}
```

A single-question operation (`describe_cluster`, `describe_acls`) returns the
answer directly, and a broker error is its `Err`.

### Routing

Each request goes to the node that can answer it. Keys for the same node share
one request; requests to different nodes run concurrently. Coordinator lookups
are batched (`FindCoordinator` v4+) and cached until the coordinator moves.

| Target | Operations |
|---|---|
| Controller | create/delete topics, create partitions, ACL create/delete, incremental alter configs (non-broker resources), client quota alter, SCRAM alter, delegation token create, elect leaders, alter and list reassignments, update features |
| Group coordinator | describe/delete consumer groups, list/alter/delete group offsets, describe share groups and their offsets, Streams groups |
| Transaction coordinator | describe transactions, fence producers |
| Partition leader | list offsets, delete records, offset for leader epoch, describe producers, abort a transaction |
| A named broker | broker and broker-logger configs, log directories, `list_consumer_groups` and `list_transactions` (every broker), replica log-dir moves |
| Any broker | describe cluster/ACLs/quotas/features/quorum/topics, other configs, token renew/expire/describe, FindCoordinator |

### Retries and the deadline

Retriable items are retried with backoff against a freshly chosen node: a new
coordinator lookup after `NOT_COORDINATOR`, new metadata after
`NOT_CONTROLLER` or a leader change, another broker for any-broker requests.

- **Reads** are retried on any retriable error, including a connection that
  dropped with the request in flight.
- **Writes** are retried only when they were not applied: the connection could
  not be opened, or the broker answered `NOT_CONTROLLER`, `NOT_COORDINATOR`,
  `COORDINATOR_LOAD_IN_PROGRESS`, `COORDINATOR_NOT_AVAILABLE`,
  `NOT_LEADER_OR_FOLLOWER`, `LEADER_NOT_AVAILABLE` or
  `THROTTLING_QUOTA_EXCEEDED`. A write that was sent and never answered fails
  with its `Network` or `Timeout` error, because it may have been applied.

Every call is bounded by its `timeout`, by default `default_api_timeout` (60 s,
Java's `default.api.timeout.ms`). An item still failing at the deadline reports
the broker's last answer, or `KrafkaError::Timeout`.

```rust,compile
use std::time::Duration;

let admin = krafka::Kafka::builder("localhost:9092")
    .connect()
    .await?
    .admin()
    .default_api_timeout(Duration::from_secs(30))
    .retry_backoff(Duration::from_millis(200));
admin.close().await?;
```

`retry_backoff` (default 100 ms) is the first backoff; it doubles to a 1 s
ceiling with 20 % jitter. There is no retry count: the deadline is the bound.

### Metrics and telemetry

`metrics()` returns the client's `Metrics` snapshot; an admin client fills in
only the `connections` section. KIP-714 metrics push is **off** for the admin
client, as in Java; `metrics_push(true)` turns it on, and
`client_instance_id(timeout)` then returns the broker-assigned id. See
[Metrics](@/docs/metrics.md).

## Topics

### Creating topics

```rust,compile
use krafka::admin::{CreateTopicsOptions, NewTopic};

let topics = [
    NewTopic::new("events", 6, 3)?,
    NewTopic::new("compacted", 12, 3)?
        .with_config("cleanup.policy", "compact")
        .with_config("min.insync.replicas", "2"),
];
let results = admin.create_topics(topics, CreateTopicsOptions::default()).await?;
for (topic, result) in &results {
    match result {
        Ok(created) => println!(
            "{topic}: id {:?}, {:?} partitions, replication factor {:?}",
            created.topic_id, created.num_partitions, created.replication_factor
        ),
        Err(e) => eprintln!("{topic}: {e}"),
    }
}
```

Each `CreatedTopic` carries the topic ID, partition count, replication factor
and effective `configs` (sensitive values `None`). A `validate_only` dry run
returns the same without an ID, showing the defaults the controller would
apply. Without permission to describe configs, `configs` is
`Err(TopicAuthorizationFailed)` while the topic itself succeeds.

`NewTopic::with_replica_assignment` places replicas explicitly (partition →
broker IDs, the first being the preferred leader).

### Deleting topics

```rust,compile
use krafka::admin::DeleteTopicsOptions;

let results = admin
    .delete_topics(["old-topic"], DeleteTopicsOptions::default())
    .await?;
```

### Listing and describing topics

`list_topics` scans the catalog and returns sorted names without caching every
partition. Set `include_internal(true)` to include internal topics. `describe_topics` returns partitions,
leaders, replicas and ISR — and, on brokers with `DescribeTopicPartitions`
(KIP-966), eligible leader replicas. It fetches only the named topics.

Admin lookups never create a topic. Describing a missing topic, listing its
offsets or routing to it returns `UnknownTopicOrPartition`. This holds even when
the handle sets `allow_auto_create_topics(true)`, which applies only to
producers and consumers.

`describe_topic` checks one topic with one request:

```rust,compile
use krafka::admin::DescribeTopicsOptions;
use krafka::error::{ErrorCode, KrafkaError};

match admin.describe_topic("orders", DescribeTopicsOptions::default()).await {
    Ok(topic) => println!("orders: {} partitions", topic.partitions.len()),
    Err(KrafkaError::Broker { code: ErrorCode::UnknownTopicOrPartition, .. }) => {
        eprintln!("orders does not exist");
    }
    Err(e) => return Err(e.into()),
}
```

`describe_topics` describes several at once, with a result per topic:

```rust,compile
use krafka::admin::DescribeTopicsOptions;

let described = admin
    .describe_topics(["events", "missing"], DescribeTopicsOptions::default())
    .await?;
for (name, result) in &described {
    match result {
        Ok(topic) => {
            println!("{name}: {} partitions", topic.partitions.len());
            for p in &topic.partitions {
                println!(
                    "  {}: leader={:?} isr={:?} elr={:?}",
                    p.partition, p.leader, p.isr, p.eligible_leader_replicas
                );
            }
        }
        Err(e) => eprintln!("{name}: {e}"),
    }
}
```

### Checking permissions

Ask for the operations your principal may perform on a topic. A read-only check
can then confirm that a pipeline may write without producing a record:

```rust,compile
use krafka::admin::{AclOperation, DescribeTopicsOptions};

let topic = admin
    .describe_topic(
        "orders",
        DescribeTopicsOptions::default().include_authorized_operations(true),
    )
    .await?;
match topic.authorized_operations {
    Some(ops) if ops.contains(AclOperation::Write) => println!("orders: writable"),
    Some(ops) => eprintln!("orders: no WRITE, only {ops:?}"),
    None => eprintln!("orders: the broker did not report operations"),
}
```

The answer comes from DescribeTopicPartitions or, on brokers without it such as
Redpanda v26.2, from Metadata v8+. `None` means the operations were not reported, not
that they were denied. A broker without an authorizer reports every operation.
The set covers the topic's ACLs only: a transactional producer also needs WRITE
on its transactional ID.

`describe_cluster`, `describe_consumer_groups`, `describe_share_groups` and
`describe_streams_groups` take the same `include_authorized_operations` option
and return the same `Option<AclOperations>`.

### Adding partitions

The counts are the new **totals**; partition counts only grow:

```rust,compile
use krafka::admin::CreatePartitionsOptions;

let results = admin
    .create_partitions([("events", 12)], CreatePartitionsOptions::default())
    .await?;
```

## Configurations

A `ConfigResource` names a topic, a broker, a broker's loggers, a group or a
client-metrics subscription. Broker and broker-logger resources are described
and altered **at that broker**.

```rust,compile
use krafka::admin::{ConfigResource, DescribeConfigsOptions};

let topic = ConfigResource::topic("events");
let configs = admin
    .describe_configs(
        [topic.clone(), ConfigResource::broker(1)],
        DescribeConfigsOptions::default().config_names(vec!["retention.ms".into()]),
    )
    .await?;
if let Ok(entries) = &configs[&topic] {
    for entry in entries {
        println!("{} = {:?}", entry.name, entry.config_value());
    }
}
```

`ConfigEntry::config_value()` tells an explicit value from a redacted one, the
broker default, and an unavailable key.

Changes use `IncrementalAlterConfigs`:

```rust,compile
use krafka::admin::{ConfigOp, ConfigResource, IncrementalAlterConfigsOptions};

let results = admin
    .incremental_alter_configs(
        [(
            ConfigResource::topic("events"),
            vec![
                ConfigOp::set("retention.ms", "86400000"),
                ConfigOp::delete("segment.bytes"),
            ],
        )],
        IncrementalAlterConfigsOptions::default(),
    )
    .await?;
```

`list_config_resources` lists the resources the cluster has configuration for
(KIP-1142); before Kafka 4.1 only client-metrics subscriptions can be listed.

## Cluster

```rust,compile
use krafka::admin::DescribeClusterOptions;

let cluster = admin.describe_cluster(DescribeClusterOptions::default()).await?;
println!("cluster {} controller {}", cluster.cluster_id, cluster.controller_id);
for broker in &cluster.brokers {
    println!("  {} at {}:{} fenced={}", broker.id, broker.host, broker.port, broker.is_fenced);
}
```

## Offsets

### Listing partition offsets

Each partition is asked at its leader. `OffsetSpec` covers the earliest and
latest offsets, a timestamp, the largest timestamp (KIP-734), and the
tiered-storage offsets: earliest local (KIP-405, `ListOffsets` v8+), latest
tiered (KIP-1005, v9+) and earliest pending upload (KIP-1023, v11+, the first
offset not yet copied to remote storage). A broker too old for a spec fails
that partition, before anything is sent, rather than answer the wrong question.

```rust,compile
use krafka::admin::{ListOffsetsOptions, OffsetSpec, TopicPartition};

let ends = admin
    .list_offsets(
        (0..3).map(|p| (TopicPartition::new("events", p), OffsetSpec::Latest)),
        ListOffsetsOptions::default(),
    )
    .await?;
for (tp, result) in &ends {
    match result {
        Ok(Some(listed)) => println!("{}-{}: {}", tp.topic, tp.partition, listed.offset),
        Ok(None) => println!("{}-{}: no such offset", tp.topic, tp.partition),
        Err(e) => eprintln!("{}-{}: {e}", tp.topic, tp.partition),
    }
}
```

`Ok(None)` means the log has no such offset: no record is as new as the
timestamp, the partition is empty, or nothing is in tiered storage.

### Deleting records and leader epochs

`delete_records` moves each partition's log start offset and returns the new
low watermark. `offset_for_leader_epoch` returns where an epoch ends, which is
how log truncation after a leader change is detected.

```rust,compile
use krafka::admin::{DeleteRecordsOptions, TopicPartition};

let low_watermarks = admin
    .delete_records(
        [(TopicPartition::new("events", 0), 1_000)],
        DeleteRecordsOptions::default(),
    )
    .await?;
```

## Consumer groups

### Describing and listing

`describe_consumer_groups` describes KIP-848 groups with ConsumerGroupDescribe
and classic groups with DescribeGroups, decoding classic members' subscriptions
and assignments:

```rust,compile
use krafka::admin::DescribeConsumerGroupsOptions;

let groups = admin
    .describe_consumer_groups(["orders-service"], DescribeConsumerGroupsOptions::default())
    .await?;
for (id, result) in &groups {
    match result {
        Ok(group) => println!(
            "{id}: {} {} with {} member(s)",
            group.group_type,
            group.state,
            group.members.len()
        ),
        Err(e) => eprintln!("{id}: {e}"),
    }
}
```

Every broker knows the groups it coordinates, so `list_consumer_groups` asks
every broker and returns a result **per broker**: a failed broker is an `Err`
beside the others' listings, never silently missing. The state and type
filters are applied by the broker.

```rust,compile
use krafka::admin::ListConsumerGroupsOptions;

let per_broker = admin
    .list_consumer_groups(ListConsumerGroupsOptions::default().states(vec!["Empty".into()]))
    .await?;
for (broker, listing) in &per_broker {
    match listing {
        Ok(groups) => {
            for group in groups {
                println!("{} (broker {broker})", group.group_id);
            }
        }
        Err(e) => eprintln!("broker {broker} did not answer: {e}"),
    }
}
```

`delete_consumer_groups` deletes each group at its coordinator; a failure
carries the broker's error code and message (treat the message as untrusted
text).

### Committed offsets and lag

Offset results are keyed by topic name and partition, including when listing
all committed offsets.

```rust,compile
use krafka::admin::{ConsumerGroupLagOptions, ListConsumerGroupOffsetsOptions, TopicPartition};

let offsets = admin
    .list_consumer_group_offsets("orders-service", ListConsumerGroupOffsetsOptions::default())
    .await?;
for (tp, offset) in &offsets {
    println!("{}-{}: {:?}", tp.topic, tp.partition, offset.as_ref().map(|o| o.offset));
}

let lag = admin
    .consumer_group_lag("orders-service", ConsumerGroupLagOptions::default())
    .await?;
for (tp, result) in &lag {
    if let Ok(partition) = result {
        println!("{}-{}: lag {:?}", tp.topic, tp.partition, partition.lag);
    }
}

// Reset a partition of an empty group.
let results = admin
    .alter_consumer_group_offsets(
        "orders-service",
        [(TopicPartition::new("orders", 0), 0)],
        Default::default(),
    )
    .await?;
```

`require_stable(true)` reports only offsets no in-flight transaction can
retract (KIP-447). A partition whose end offset could not be fetched has an
`Err` lag, never a lag of zero. `delete_consumer_group_offsets` removes a
group's committed offsets. `alter_consumer_group_offsets` also takes an
`OffsetAndMetadata`, to set the leader epoch and a note with the offset.

## Share groups (KIP-932)

`describe_share_groups` returns each group's state, epochs, assignor and
members, with every member's subscription and assigned partitions (Kafka
4.1+). Members of a share group may be assigned the same partition. A group
that is not a share group is `GROUP_ID_NOT_FOUND`.

```rust,compile
use krafka::admin::DescribeShareGroupsOptions;

let groups = admin
    .describe_share_groups(["orders-share"], DescribeShareGroupsOptions::default())
    .await?;
for (id, result) in &groups {
    let Ok(group) = result else { continue };
    println!("{id}: {} (epoch {})", group.group_state, group.group_epoch);
    for member in &group.members {
        for topic in &member.assignment {
            println!("  {} {}: {:?}", member.member_id, topic.topic_name, topic.partitions);
        }
    }
}
```

`describe_share_group_offsets`, `alter_share_group_offsets` and
`delete_share_group_offsets` read and reset a share group's share-partition
start offsets at its coordinator. Lag is reported from
`DescribeShareGroupOffsets` v1 (KIP-1226); against older brokers it is `None`.
Altering and deleting require an empty group.

```rust,compile
use krafka::admin::DescribeShareGroupOffsetsOptions;

let offsets = admin
    .describe_share_group_offsets("orders-share", DescribeShareGroupOffsetsOptions::default())
    .await?;
for (tp, result) in &offsets {
    if let Ok(state) = result {
        println!("{}-{} start={} lag={:?}", tp.topic, tp.partition, state.start_offset, state.lag);
    }
}
```

## Streams groups (KIP-1071)

`describe_streams_groups` returns a Kafka Streams application's topology,
members, task assignments and offsets (Kafka 4.1+). It only reads: krafka
cannot join a Streams group. On Kafka 4.4+,
`include_topology_description(true)` also returns the processing graph
(source topics, state stores, nodes, global stores); check
`topology_description` for `Available`, `NotStored`, `Error` or
`NotRequested`. Older coordinators refuse that request.

```rust,compile
use krafka::admin::DescribeStreamsGroupsOptions;

let groups = admin
    .describe_streams_groups(["my-streams-app"], DescribeStreamsGroupsOptions::default())
    .await?;
for (id, result) in &groups {
    let Ok(group) = result else { continue };
    let topology_epoch = group.topology.as_ref().map_or(-1, |t| t.epoch);
    for member in &group.members {
        println!(
            "{id}/{} lagging_topology={} rebalancing={}",
            member.member_id,
            member.topology_epoch < topology_epoch,
            member.assignment != member.target_assignment,
        );
    }
}
```

| Signal | Meaning |
|---|---|
| `member.topology_epoch < topology.epoch` | The member runs an older topology |
| `member.assignment != member.target_assignment` | The member has not finished rebalancing |
| `topology.subtopologies` is `None` | The group is uninitialized or its source topics are missing — different from an empty list |

## ACLs

`AclFilter` matches bindings for `describe_acls` and `delete_acls`; unset fields
match anything.

```rust,compile
use krafka::admin::{
    AclBinding, AclFilter, AclResourceType, CreateAclsOptions, DeleteAclsOptions,
    DescribeAclsOptions,
};

let created = admin
    .create_acls(
        vec![AclBinding::allow_read_topic("events", "User:alice")],
        CreateAclsOptions::default(),
    )
    .await?;
for (binding, result) in &created {
    if let Err(e) = result {
        eprintln!("{binding:?}: {e}");
    }
}

let bindings = admin
    .describe_acls(
        AclFilter::for_resource(AclResourceType::Topic, "events"),
        DescribeAclsOptions::default(),
    )
    .await?;
println!("{} binding(s)", bindings.len());

let deleted = admin
    .delete_acls(vec![AclFilter::for_principal("User:alice")], DeleteAclsOptions::default())
    .await?;
for (_, result) in &deleted {
    if let Ok(outcome) = result {
        println!("deleted {}, failed {}", outcome.deleted.len(), outcome.failed.len());
    }
}
```

## Delegation tokens

```rust,compile
use krafka::admin::{
    CreateDelegationTokenOptions, DelegationTokenPrincipal, DescribeDelegationTokenOptions,
    ExpireDelegationTokenOptions, RenewDelegationTokenOptions,
};
use std::time::Duration;

let token = admin
    .create_delegation_token(
        CreateDelegationTokenOptions::default()
            .renewers(vec![DelegationTokenPrincipal::user("ops")])
            .max_lifetime(Duration::from_secs(24 * 3600)),
    )
    .await?;
println!("token {} expires at {}", token.token_id, token.expiry_timestamp_ms);

let expiry = admin
    .renew_delegation_token(&token.hmac, RenewDelegationTokenOptions::default())
    .await?;
let tokens = admin
    .describe_delegation_token(DescribeDelegationTokenOptions::default())
    .await?;
admin
    .expire_delegation_token(&token.hmac, ExpireDelegationTokenOptions::default())
    .await?;
```

`CreateDelegationTokenOptions::owner` creates a token on behalf of another
principal (KIP-373); `DelegationToken::requester` then names who asked. The
HMAC is redacted from `Debug` output.

## Client quotas

```rust,compile
use krafka::admin::{
    AlterClientQuotasOptions, ClientQuotaAlteration, ClientQuotaEntity, ClientQuotaFilter,
    DescribeClientQuotasOptions, QuotaMatch,
};

let alice: ClientQuotaEntity = [("user", Some("alice"))].into_iter().collect();
let results = admin
    .alter_client_quotas(
        vec![ClientQuotaAlteration::new(
            alice.clone(),
            vec![("producer_byte_rate".into(), Some(1_048_576.0))],
        )],
        AlterClientQuotasOptions::default(),
    )
    .await?;

let quotas = admin
    .describe_client_quotas(
        ClientQuotaFilter::all().component("user", QuotaMatch::Exact("alice".into())),
        DescribeClientQuotasOptions::default(),
    )
    .await?;
println!("{:?}", quotas.get(&alice));
```

A value of `None` in an alteration removes that quota.

## Features (KIP-584)

```rust,compile
use krafka::admin::{DescribeFeaturesOptions, FeatureUpdateKey, UpdateFeaturesOptions};

let features = admin.describe_features(DescribeFeaturesOptions::default()).await?;
for f in &features.finalized {
    println!("{} = {}", f.name, f.max_version_level);
}

// A dry run first: validate without applying.
let results = admin
    .update_features(
        vec![FeatureUpdateKey::upgrade("metadata.version", 17)],
        UpdateFeaturesOptions::default().validate_only(true),
    )
    .await?;
```

Supported features come from one broker's `ApiVersions` and can differ during
a rolling upgrade. `node_id` (KIP-1160) names the broker to ask; an unknown id
fails rather than fall back:

```rust,compile
use krafka::admin::DescribeFeaturesOptions;

let on_broker_2 = admin
    .describe_features(DescribeFeaturesOptions::default().node_id(2))
    .await?;
println!("broker 2 supports {} features", on_broker_2.supported.len());
```

Downgrades can lose data. A Kafka 4.0+ controller answers for the request as a
whole; `validate_only` against a controller without `UpdateFeatures` v1 is
refused before anything is sent.

## Replicas and leaders

### Log directories

```rust,compile
use krafka::admin::{AlterReplicaLogDirsOptions, DescribeLogDirsOptions, TopicPartitionReplica};

let per_broker = admin.describe_log_dirs([1, 2, 3], DescribeLogDirsOptions::default()).await?;
for (broker, dirs) in &per_broker {
    if let Ok(dirs) = dirs {
        for (path, dir) in dirs {
            if let Ok(dir) = dir {
                println!(
                    "broker {broker} {path}: {} replicas, usable {:?}",
                    dir.replicas.len(),
                    dir.usable_bytes
                );
            }
        }
    }
}

// Move one replica to another directory on the broker that holds it.
let moved = admin
    .alter_replica_log_dirs(
        [(TopicPartitionReplica::new("events", 0, 1), "/data/kafka-2".to_string())],
        AlterReplicaLogDirsOptions::default(),
    )
    .await?;
```

### Leader election

A partition whose preferred leader already leads (`ELECTION_NOT_NEEDED`) is
`Ok`. `None` elects for every partition.

```rust,compile
use krafka::admin::{ElectLeadersOptions, ElectionType, TopicPartition};

let results = admin
    .elect_leaders(
        ElectionType::Preferred,
        Some(vec![TopicPartition::new("events", 0)]),
        ElectLeadersOptions::default(),
    )
    .await?;
```

### Reassignments

A target of `None` cancels the partition's pending reassignment.
`allow_replication_factor_change(false)` makes the controller reject a target
of a different size (Kafka 4.1+); against an older controller the call fails
rather than send a request that would permit the change.

```rust,compile
use krafka::admin::{
    AlterPartitionReassignmentsOptions, ListPartitionReassignmentsOptions, TopicPartition,
};

let results = admin
    .alter_partition_reassignments(
        [(TopicPartition::new("events", 0), Some(vec![1, 2, 3]))],
        AlterPartitionReassignmentsOptions::default().allow_replication_factor_change(false),
    )
    .await?;

let ongoing = admin
    .list_partition_reassignments(ListPartitionReassignmentsOptions::default())
    .await?;
for (tp, r) in &ongoing {
    println!("{}-{}: adding {:?} removing {:?}", tp.topic, tp.partition, r.adding_replicas, r.removing_replicas);
}
```

## SCRAM credentials

`describe_user_scram_credentials` returns each user's mechanisms and iteration
counts. `alter_user_scram_credentials` takes deletions and upsertions
(precomputed salt and salted password) and returns a result per user.

## Transactions

```rust,compile
use krafka::admin::{DescribeTransactionsOptions, ListTransactionsOptions};

let transactions = admin
    .describe_transactions(["payments-tx"], DescribeTransactionsOptions::default())
    .await?;
if let Ok(tx) = &transactions["payments-tx"] {
    println!("{} on {} partition(s)", tx.state, tx.partitions.len());
}

let per_broker = admin
    .list_transactions(ListTransactionsOptions::default().states(vec!["Ongoing".into()]))
    .await?;
```

`list_transactions` asks every broker and returns a result per broker;
`transactional_id_pattern` needs Kafka 4.1+ (KIP-1152).

### Ending a transaction

An open transaction keeps `read_committed` consumers from reading past it. To
end one whose producer is gone, without waiting for its timeout, fence its
transactional ID. The coordinator aborts the transaction on every partition,
and a producer still using the ID fails as fenced:

```rust,compile
use krafka::admin::FenceProducersOptions;

let fenced = admin
    .fence_producers(["payments-tx"], FenceProducersOptions::default())
    .await?;
if let Ok(producer) = &fenced["payments-tx"] {
    println!("fenced up to epoch {}", producer.producer_epoch);
}
```

A *hanging* transaction (KIP-664) is open on a partition and unknown to its
coordinator. Find its producer on the partition and write the abort marker
there:

```rust,compile
use krafka::admin::{AbortTransactionSpec, TopicPartition};

let partition = TopicPartition::new("events", 0);
let producers = admin
    .describe_producers([partition.clone()], Default::default())
    .await?;
// Open for longer than any transaction timeout in use.
let cutoff = std::time::SystemTime::now() - std::time::Duration::from_secs(3600);
let cutoff = cutoff.duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64;
if let Ok(states) = &producers[&partition] {
    for state in states {
        let open = state.current_transaction_start_offset.is_some();
        if open && state.last_timestamp < cutoff {
            let spec = AbortTransactionSpec::new(partition.clone(), state);
            admin.abort_transaction(spec, Default::default()).await?;
        }
    }
}
```

Use `abort_transaction` only when `describe_transactions` does not list the
partition under any transactional ID.

## KRaft quorum

```rust,compile
use krafka::admin::DescribeMetadataQuorumOptions;

let quorum = admin
    .describe_metadata_quorum(DescribeMetadataQuorumOptions::default())
    .await?;
println!("leader {} epoch {} hw {}", quorum.leader_id, quorum.leader_epoch, quorum.high_watermark);
for voter in &quorum.voters {
    println!("  voter {} at {} (last fetch {:?})", voter.replica_id, voter.log_end_offset, voter.last_fetch_timestamp);
}
```

From `DescribeQuorum` v2 (KIP-853) voters carry a directory ID and `nodes`
lists each node's listeners.

### Adding and removing voters (KIP-853)

A cluster with a dynamic quorum (`kraft.version` 1) changes its controller
voters at runtime. `add_raft_voter` promotes a controller that runs as an
observer, and `remove_raft_voter` removes a voter. Take the replica ID,
directory ID and listeners from `describe_metadata_quorum`:

```rust,compile
use krafka::admin::{AddRaftVoterOptions, DescribeMetadataQuorumOptions, RemoveRaftVoterOptions};

let quorum = admin
    .describe_metadata_quorum(DescribeMetadataQuorumOptions::default())
    .await?;
for observer in &quorum.observers {
    let node = quorum.nodes.iter().find(|n| n.node_id == observer.replica_id);
    if let (Some(directory_id), Some(node)) = (observer.directory_id, node) {
        admin
            .add_raft_voter(
                observer.replica_id,
                directory_id,
                node.listeners.clone(),
                AddRaftVoterOptions::default(),
            )
            .await?;
    }
}

if let Some(directory_id) = quorum.voters[0].directory_id {
    admin
        .remove_raft_voter(
            quorum.voters[0].replica_id,
            directory_id,
            RemoveRaftVoterOptions::default(),
        )
        .await?;
}
```

`QuorumListener::new(name, host, port)` builds an endpoint by hand. Both calls
return once the controller commits the new voter set; `cluster_id` on the
options makes another cluster's controller refuse with
`INCONSISTENT_CLUSTER_ID`. Arguments are validated before sending (non-negative
ID, non-zero directory ID, at least one complete listener, unique listener
names). "Not applied" answers such as `NOT_CONTROLLER` are retried within the
deadline; a lost reply or `REQUEST_TIMED_OUT` leaves the outcome unknown, so
describe the quorum before retrying (a blind retry can report
`DUPLICATE_VOTER` or `VOTER_NOT_FOUND` for a change that succeeded).

### Unregistering a controller

`unregister_controller(controller_id, UnregisterControllerOptions::default())`
removes an inactive controller registration (Kafka 4.4+). Take the ID from the
quorum, not from broker discovery; an active controller refuses. After a lost
reply, inspect the quorum before retrying.

Common topic settings for `NewTopic::with_config` are listed under
[Topic Configuration](@/docs/configuration.md#topic-configuration).

## Next Steps

- [Configuration Reference](@/docs/configuration.md) - All admin client options
- [Architecture Overview](@/docs/architecture.md) - How the clients work internally
- [Error Handling](@/docs/errors.md) - Error kinds and retriability

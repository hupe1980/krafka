+++
title = "Protocol Support"
description = "Every Kafka API and version krafka speaks, the KIPs it implements, broker compatibility with Apache Kafka 3.9+ and Redpanda, and wire-level limits."
weight = 130

[extra]
slug_id = "protocol"
seo_title = "Kafka Protocol, API Versions and KIP Support in Rust"
+++

krafka implements the Kafka wire protocol natively in Rust, with no
librdkafka. It negotiates each request's version with the broker, supports
Apache Kafka 3.9 through 4.4 and Redpanda, and implements the client side of
KIP-848 consumer groups, KIP-932 share groups, KIP-890 transactions, KIP-714
client telemetry and KIP-899/KIP-1102 rebootstrap. The tables below list every
API version and KIP; CI checks both against the crate and against Apache
Kafka's message schemas.

## Version negotiation

Each new connection sends `ApiVersions` and stores the broker's ranges; every
request then uses the highest version inside both the client's `[MIN, MAX]`
and the broker's range. Negotiation is internal and not part of the public API.

- **Bootstrapping.** krafka starts at `ApiVersions` v5. A broker that answers
  `UNSUPPORTED_VERSION` replies in the v0 layout with its own range; krafka
  retries at that ceiling, then at v0.
- **Misrouted connections (KIP-1242).** On a connection to a broker learned
  from metadata, krafka sends the known cluster and node IDs; a broker whose
  IDs differ rejects the handshake. Seed connections send neither. These
  checks do not replace TLS.
- **Client identity (KIP-511).** v3+ carries `ClientSoftwareName` and
  `ClientSoftwareVersion`, which brokers expose as `client.software.name` and
  `client.software.version`.
- **Features (KIP-584).** v3+ carries `SupportedFeatures` and
  `FinalizedFeatures`. The transactional producer picks its transaction
  protocol from the finalized `transaction.version`; applications read them
  with [`AdminClient::describe_features`](@/docs/admin.md#features-kip-584).

### Leader epochs (KIP-320)

The leader epoch travels with the position everywhere, so log truncation is
detected:

| Request | Field | Effect |
|---|---|---|
| `Fetch` | `current_leader_epoch`, `last_fetched_epoch` | The broker reports `diverging_epoch` when the client's log diverges |
| `ListOffsets` | `current_leader_epoch` | A reset against a stale leader fails with `FENCED_LEADER_EPOCH`; metadata is refreshed before the retry |
| `OffsetCommit` → `OffsetFetch` | `committed_leader_epoch` | The check survives a restart or rebalance |

The epoch is `-1` where the client has none: a position from `seek()`, an
offset reset, or `AdminClient::alter_consumer_group_offsets`.

### Minimum broker version

The supported floor is Apache Kafka **3.9**. Optional APIs need newer brokers:
share groups need Kafka 4.2+, and the KIP-848 consumer protocol Kafka 4.0+. A
version range alone does not prove an operation works on a given deployment;
see [A cluster without a feature](#a-cluster-without-a-feature).

### Tested broker operations

Each row is one Docker listener running the [shared broker
test](https://github.com/hupe1980/krafka/blob/main/tests/support/broker_contract.rs):
join a classic group, send idempotently, abort one transaction and commit
another, read committed, commit the position, and read back that offset and
the exact client ID from the group coordinator. The share column needs a
delivery and a successful acknowledgement; **unsupported** means an explicit
version rejection at share join, **untested** means no recorded result. SASL
rows use PLAIN. These images do not establish compatibility with hosted
services.

<!-- broker-evidence:begin -->
| Image | Listener | Group join | Idempotent send | Read committed | Offset commit | Client ID | Share | UTC date |
|---|---|---|---|---|---|---|---|---|
| `apache/kafka-native:3.9.0` | PLAINTEXT | untested | untested | untested | untested | untested | untested | — |
| `apache/kafka:4.0.0` | PLAINTEXT | untested | untested | untested | untested | untested | untested | — |
| `apache/kafka:4.1.0` | PLAINTEXT | untested | untested | untested | untested | untested | untested | — |
| `apache/kafka:4.2.0` | PLAINTEXT | untested | untested | untested | untested | untested | untested | — |
| `apache/kafka:4.3.0` | PLAINTEXT | untested | untested | untested | untested | untested | untested | — |
| `apache/kafka:4.4.0` | PLAINTEXT | untested | untested | untested | untested | untested | untested | — |
| `apache/kafka:3.9.0` | SASL_SSL | pass | pass | pass | pass | pass | unsupported | 2026-12-16 |
| `apache/kafka:3.9.0` | SASL_PLAINTEXT | pass | pass | pass | pass | pass | unsupported | 2026-12-16 |
| `apache/kafka:4.4.0` | SASL_SSL | pass | pass | pass | pass | pass | supported | 2026-12-16 |
| `apache/kafka:4.4.0` | SASL_PLAINTEXT | pass | pass | pass | pass | pass | supported | 2026-12-16 |
| `redpandadata/redpanda:v26.2.4` | PLAINTEXT | pass | pass | pass | pass | pass | unsupported | 2026-12-16 |
<!-- broker-evidence:end -->

`just broker-record` refreshes the evidence with Docker; `just claims-check`
checks it. Changing an image pin, listener or the test invalidates the
affected rows.

## Supported API versions

The client encodes and decodes only versions within `[MIN, MAX]`; anything
else is a `KrafkaError::Protocol` error. OffsetFetch and OffsetCommit v10
require nonzero topic IDs for explicit topics; admin group-offset calls use
the name-based versions up to v9.

| API | Min | Max | Key Features |
|-----|-----|-----|--------------|
| Produce | 3 | 13 | v3 transactions, v9 flexible encoding, v11 ZStd compression, v13 topic UUIDs (KIP-516) |
| Fetch | 4 | 18 | v4 isolation level, v7 fetch sessions (KIP-227), v9 leader epoch (KIP-320), v11 closest-replica (KIP-392), v12 flexible, v13 topic UUIDs (KIP-516), v15 remove ReplicaId (KIP-903), v17 directory ID (KIP-853), v18 high-watermark (KIP-1166) |
| ListOffsets | 1 | 11 | v1 timestamp queries, v2 isolation level, v4 leader epoch, v6 flexible, v7 max_timestamp, v8 tiered-storage, v9 KIP-1005, v10 KIP-1075 timeout, v11 KIP-1023 |
| Metadata | 4 | 13 | v4 `allow_auto_topic_creation` (v1–v3 cannot forbid creation and are never sent), v7 leader epoch, v8 authorized-ops, v9 flexible, v10 topic UUIDs, v12 topic-ID lookup, v13 top-level error_code |
| OffsetCommit | 2 | 10 | v2 retention, v5 drops retention_time, v6 leader epoch, v8 flexible, v9 KIP-848 member_epoch, v10 topic UUIDs (KIP-848) |
| OffsetFetch | 1 | 10 | v1 group coordinator, v2 top-level error, v6 flexible, v8 batched groups, v9 KIP-848 member_epoch, v10 topic UUIDs (KIP-848) |
| FindCoordinator | 1 | 6 | v1 key_type, v3 flexible, v4 batched coordinator lookups (KIP-699), v6 share groups (KIP-932) |
| JoinGroup | 4 | 9 | v4 group_instance_id (KIP-345), v6 flexible, v8 reason (KIP-800) |
| Heartbeat | 3 | 4 | v3 group_instance_id (KIP-345), v4 flexible |
| SyncGroup | 3 | 5 | v3 group_instance_id, v4 flexible, v5 protocol_type/name (KIP-559) |
| LeaveGroup | 3 | 5 | v3 batch leave (KIP-345), v4 flexible, v5 reason (KIP-800) |
| CreateTopics | 5 | 7 | v5 partition count, replication factor and configs in the result (KIP-525), v7 topic_id |
| DeleteTopics | 1 | 6 | v1 baseline, v4 flexible, v6 topic-ID-based deletion |
| CreatePartitions | 0 | 3 | v0 baseline, v2 flexible, v3 KIP-599 |
| DescribeConfigs | 1 | 4 | v1 synonyms, v3 config_type + documentation, v4 flexible (Kafka 4.0 removed v0) |
| IncrementalAlterConfigs | 0 | 1 | v0 non-flexible, v1 flexible encoding |
| DescribeAcls | 1 | 3 | v1 prefixed ACLs, v2 flexible, v3 user resource type |
| CreateAcls | 1 | 3 | v1 prefixed ACLs, v2 flexible, v3 user resource type |
| DeleteAcls | 1 | 3 | v1 prefixed ACLs, v2 flexible, v3 user resource type |
| DescribeGroups | 1 | 6 | v3 authorized_operations, v4 static members, v5 flexible, v6 KIP-1043 |
| ListGroups | 1 | 5 | v3 flexible, v4 state filter (KIP-518), v5 type filter (KIP-848) |
| DeleteRecords | 0 | 2 | v0 baseline, v2 flexible encoding |
| OffsetForLeaderEpoch | 2 | 4 | v2 leader epoch validation, v3 replica_id, v4 flexible |
| InitProducerId | 0 | 5 (6¹) | v0 idempotent, v2 flexible, v3 epoch recovery, v4 latest stable, v5 KIP-890 txn_state, v6 KIP-939 two-phase commit |
| AddPartitionsToTxn | 0 | 5 | v0 baseline, v3 flexible encoding, v4–v5 KIP-890 Transactions array format |
| AddOffsetsToTxn | 0 | 4 | v0 baseline, v3 flexible encoding, v4 KIP-890 error codes |
| EndTxn | 0 | 5 | v0 baseline, v3 flexible encoding, v4–v5 KIP-890 epoch bump + txn_state |
| TxnOffsetCommit | 0 | 6 | v0 baseline, v2 leader epoch, v3 flexible + consumer fields, v4–v5 KIP-890 fields, v6 topic UUIDs |
| WriteTxnMarkers | 1 | 2 | Broker-facing transaction marker write; v2 flexible |
| DescribeProducers | 0 | 0 | Active producer state per partition (KIP-664), for diagnosing hung transactions |
| DescribeTransactions | 0 | 0 | Transaction state by transactional ID (KIP-664) |
| CreateDelegationToken | 1 | 3 | v2 flexible, v3 owner override |
| RenewDelegationToken | 1 | 2 | v2 flexible encoding |
| ExpireDelegationToken | 1 | 2 | v2 flexible encoding |
| DescribeDelegationToken | 1 | 3 | v2 flexible, v3 token requester |
| DescribeUserScramCredentials | 0 | 0 | SCRAM credential *metadata* — mechanism and iteration count only; Kafka never returns salt or stored key |
| AlterUserScramCredentials | 0 | 0 | Create, update or delete SCRAM credentials (KIP-554) |
| DescribeClientQuotas | 0 | 1 | v1 flexible encoding |
| AlterClientQuotas | 0 | 1 | v1 flexible encoding |
| DeleteGroups | 0 | 3 | v3 per-group error messages |
| OffsetDelete | 0 | 0 | Delete committed offsets for specific partitions without deleting the group |
| DescribeCluster | 0 | 2 | Cluster metadata |
| DescribeLogDirs | 1 | 5 | v2 flexible, v3 top-level error_code, v4 TotalBytes + UsableBytes, v5 IsCordoned (KIP-1066) |
| AlterReplicaLogDirs | 1 | 2 | Move a replica between log directories on a broker; v2 flexible |
| AlterPartitionReassignments | 0 | 1 | v0 KIP-455, v1 AllowReplicationFactorChange |
| ListPartitionReassignments | 0 | 0 | v0 only (KIP-455) |
| DescribeQuorum | 0 | 2 | v0 KRaft quorum state, v1 replica timestamps (KIP-836), v2 Nodes + ReplicaDirectoryId + error messages (KIP-853) |
| ElectLeaders | 0 | 2 | v0 preferred-only, v1 ElectionType (KIP-460), v2 flexible |
| ListTransactions | 0 | 2 | v0 KIP-664, v1 DurationFilter (KIP-994), v2 TransactionalIdPattern (KIP-1152) |
| ListConfigResources | 0 | 1 | v0 client metrics (KIP-714), v1 arbitrary resource types (KIP-1142) |
| ApiVersions | 0 | 5 | API version negotiation |
| ConsumerGroupHeartbeat | 0 | 1 | KIP-848 consumer group protocol, v1 KIP-1082 regex |
| ConsumerGroupDescribe | 0 | 1 | KIP-848 group description |
| DescribeTopicPartitions | 0 | 0 | Topic partition metadata (KIP-966) |
| UpdateFeatures | 0 | 2 | Cluster feature versioning (KIP-584), v1 UpgradeType + ValidateOnly, v2 drops per-feature results |
| GetTelemetrySubscriptions | 0 | 0 | KIP-714 client telemetry subscription discovery |
| PushTelemetry | 0 | 0 | KIP-714 client telemetry push |
| ShareGroupHeartbeat | 1 | 1 | KIP-932 share group heartbeat |
| ShareGroupDescribe | 1 | 1 | KIP-932 share group description |
| ShareFetch | 1 | 2 | KIP-932 share fetch, v2 acquire mode (KIP-1206) + renew ack (KIP-1222) |
| ShareAcknowledge | 1 | 2 | KIP-932 share acknowledge, v2 renew ack (KIP-1222) |
| AddRaftVoter | 0 | 1 | KIP-853 add a controller voter; sent once, never re-sent after a lost reply |
| RemoveRaftVoter | 0 | 0 | KIP-853 remove a controller voter; sent once, never re-sent after a lost reply |
| DescribeShareGroupOffsets | 0 | 1 | KIP-932 share-partition start offsets, v1 Lag (KIP-1226) |
| AlterShareGroupOffsets | 0 | 0 | KIP-932 share-group offset reset (group must be empty) |
| StreamsGroupDescribe | 0 | 1 | v1 optional graph and assignor, KIP-1071 Streams group describe — topology, members, task assignments and changelog offsets |
| DeleteShareGroupOffsets | 0 | 0 | KIP-932 share-group offset deletion (group must be empty) |
| UnregisterController | 0 | 0 | Explicit controller removal |

> ¹ With the `unstable-protocol` feature: the version Kafka marks
> `latestVersionUnstable`, which a broker advertises only with
> `unstable.api.versions.enable=true`. Outside semver.
>
> The share-group APIs and `StreamsGroupDescribe` are stable in Kafka and
> negotiated on every build. `StreamsGroupHeartbeat` is not implemented: its
> request carries an application topology that only a Streams runtime can
> supply; see [Admin Client → Streams groups](@/docs/admin.md#streams-groups-kip-1071).

### How the table is checked

`just site-check` compares every row with the `api_versions!` table in
`src/protocol/mod.rs`. `just protocol-parity` diffs that table against Apache
Kafka's message schemas (a vendored snapshot, no network) and fails when:

| Check | Catches |
|-------|---------|
| Name and key agree | An API missing from Kafka's schemas under that name, or a different key |
| MIN is still valid | A minimum below Kafka's floor, which every broker rejects |
| MAX does not overstate | An ungated row reaching a `latestVersionUnstable` version |
| MAX does not understate | A stable Kafka version not negotiated, unless the API is in `DELIBERATE_GAPS` |
| The unstable gate is needed | A row gated on `unstable-protocol` whose ceiling Kafka ships as stable |
| Flexible boundary matches | An off-by-one in the flexible-version threshold, which decides header and compact encoding |

It also fails on a Kafka API with neither a row nor a `DELIBERATE_GAPS` entry
(each gap carries a written reason), and on an API Kafka removed. To track a
newer Kafka release:

```sh
just refresh-protocol-snapshot 4.4.0   # rewrite the snapshot; review the diff
just protocol-parity                   # see what krafka must change
```

## KIP support

Every KIP this documentation names, generated from `xtask/kips.toml`. Each
status cites its evidence (an `api_versions!` row, a Cargo feature or a public
item), and `just claims-check` fails if the evidence does not resolve or the
table is edited by hand. Tracked against
<!-- generated:kips:kafka-ref -->Apache Kafka 4.4.0<!-- /generated -->.

<!-- generated:kips:kip-table -->
| KIP | Title | Status | Evidence | Note |
|-----|-------|--------|----------|------|
| KIP-219 | Improve quota communication | implemented | `Produce` v6+, `Fetch` v8+ |  |
| KIP-227 | Introduce incremental FetchRequests to increase partition scalability | implemented | `Fetch` v7+ |  |
| KIP-255 | OAuth authentication via SASL/OAUTHBEARER | implemented | `auth::OAuthBearerToken`, `AuthConfig::sasl_oauthbearer_token` |  |
| KIP-320 | Allow fetchers to detect and handle log truncation | implemented | `Fetch` v9+, `OffsetForLeaderEpoch` v2+, `ListOffsets` v4+, `OffsetCommit` v6+, `consumer::OffsetAndMetadata`, `admin::EpochEndOffset` |  |
| KIP-345 | Introduce static membership protocol to reduce consumer rebalances | implemented | `JoinGroup` v4+, `Heartbeat` v3+, `LeaveGroup` v3+ |  |
| KIP-360 | Improve reliability of idempotent/transactional producer | implemented | `InitProducerId` v3+, `producer::TransactionalProducer` |  |
| KIP-368 | Allow SASL connections to periodically re-authenticate | partial | `auth::AuthConfig` | The pool replaces connections due for renewal on checkout. In-band re-authentication is not implemented. |
| KIP-373 | Allow users to create delegation tokens for other users | implemented | `CreateDelegationToken` v3+, `DescribeDelegationToken` v3+, `CreateDelegationTokenOptions::owner`, `admin::DelegationToken` |  |
| KIP-392 | Allow consumers to fetch from closest replica | implemented | `Fetch` v11+, `OffsetForLeaderEpoch` v3+ |  |
| KIP-405 | Kafka tiered storage | implemented | `ListOffsets` v8+, `OffsetSpec::EarliestLocal` | Tiered storage itself is broker-side; the client part is the local log-start offset spec and the OFFSET_MOVED_TO_TIERED_STORAGE error. |
| KIP-429 | Kafka consumer incremental rebalance protocol | implemented | `PartitionAssignmentStrategy::CooperativeSticky`, `consumer::ConsumerRebalanceListener` |  |
| KIP-447 | Producer scalability for exactly once semantics | implemented | `TxnOffsetCommit` v3+, `TransactionalProducer::send_offsets`, `consumer::ConsumerGroupMetadata` |  |
| KIP-455 | Create an administrative API for replica reassignment | implemented | `AlterPartitionReassignments` v0+, `ListPartitionReassignments` v0+, `admin::AlterPartitionReassignmentsOptions`, `admin::PartitionReassignment` |  |
| KIP-460 | Admin leader election RPC | implemented | `ElectLeaders` v1+, `admin::ElectionType` |  |
| KIP-464 | Defaults for AdminClient#createTopic | implemented | `CreateTopics` v4+, `admin::NewTopic` |  |
| KIP-511 | Collect and expose client's name and version in the brokers | implemented | `ApiVersions` v3+ |  |
| KIP-512 | Make record headers available in onAcknowledgement | implemented | `interceptor::ProducerInterceptor` |  |
| KIP-516 | Topic identifiers | implemented | `Metadata` v10+, `Fetch` v13+, `Produce` v13+, `DeleteTopics` v6+ |  |
| KIP-518 | Allow listing consumer groups per state | implemented | `ListGroups` v4+, `ListConsumerGroupsOptions::states` |  |
| KIP-525 | Return topic metadata and configs in CreateTopics response | implemented | `CreateTopics` v5+, `admin::CreatedTopic` |  |
| KIP-554 | Add broker-side SCRAM config API | implemented | `DescribeUserScramCredentials` v0+, `AlterUserScramCredentials` v0+, `admin::ScramCredentialInfo`, `admin::ScramCredentialUpsertion` |  |
| KIP-559 | Make the Kafka protocol friendlier with L7 proxies | implemented | `JoinGroup` v7+, `SyncGroup` v5+ |  |
| KIP-584 | Versioning scheme for features | implemented | `ApiVersions` v3+, `UpdateFeatures` v1+, `admin::FeatureMetadata`, `admin::UpdateFeaturesOptions` |  |
| KIP-599 | Throttle create topic, create partition and delete topic operations | implemented | `CreateTopics` v6+, `CreatePartitions` v3+, `DeleteTopics` v5+ |  |
| KIP-651 | Support PEM format for SSL certificates and private key | implemented | `auth::TlsIdentity` |  |
| KIP-664 | Provide tooling to detect and abort hanging transactions | implemented | `DescribeProducers` v0+, `DescribeTransactions` v0+, `ListTransactions` v0+, `WriteTxnMarkers` v1+, `admin::ProducerState`, `admin::TransactionDescription`, `admin::TransactionListing`, `admin::AbortTransactionOptions` |  |
| KIP-679 | Producer will enable the strongest delivery guarantee by default | implemented | `ProducerBuilder::idempotent` |  |
| KIP-699 | Update FindCoordinator to resolve multiple coordinators at a time | implemented | `FindCoordinator` v4+, test `admin_metadata::coordinator_pages_route_by_key_and_fall_back_on_v3` |  |
| KIP-714 | Client metrics and observability | implemented | `GetTelemetrySubscriptions` v0+, `PushTelemetry` v0+, `ListConfigResources` v0+, `ProducerBuilder::metrics_push`, `Consumer::client_instance_id` |  |
| KIP-734 | Improve AdminClient.listOffsets to return timestamp and offset for the record with the largest timestamp | implemented | `ListOffsets` v7+, `OffsetSpec::MaxTimestamp` |  |
| KIP-768 | Extend SASL/OAUTHBEARER with support for OIDC | implemented | feature `oauth-oidc`, `auth::OidcTokenProvider`, `ClientCredentials::Secret` |  |
| KIP-794 | Strictly uniform sticky partitioner | partial | `ProducerBuilder::batch_size` | Keyless records stick to a partition for batch_size bytes and then switch at random, but the next partition is not weighted by per-broker queue size (partitioner.adaptive.partitioning.enable) and slow brokers are not avoided (partitioner.availability.timeout.ms). |
| KIP-800 | Add reason to JoinGroupRequest and LeaveGroupRequest | implemented | `JoinGroup` v8+, `LeaveGroup` v5+ |  |
| KIP-836 | Expose replication information of the cluster metadata | implemented | `DescribeQuorum` v1+, `admin::QuorumReplica` |  |
| KIP-848 | The next generation of the consumer rebalance protocol | implemented | `ConsumerGroupHeartbeat` v0+, `ConsumerGroupDescribe` v0+, `OffsetCommit` v9+, `GroupProtocol::Consumer`, `GroupProtocol::Auto`, `admin::ConsumerGroupDescription` |  |
| KIP-853 | KRaft controller membership changes | implemented | `DescribeQuorum` v2+, `Fetch` v17+, `AddRaftVoter` v1+, `RemoveRaftVoter` v0+, `admin::QuorumNode`, `admin::AddRaftVoterOptions`, `admin::RemoveRaftVoterOptions` |  |
| KIP-890 | Transactions server-side defense | implemented | `Produce` v12+, `EndTxn` v5+, `InitProducerId` v5+, `AddOffsetsToTxn` v4+, `TxnOffsetCommit` v5+, `producer::TransactionVersion` |  |
| KIP-899 | Allow producer and consumer clients to rebootstrap | implemented | `krafka::MetadataRecoveryStrategy`, `Kafka::rebootstrap`, `KafkaBuilder::metadata_recovery_strategy` |  |
| KIP-903 | Replicas with stale broker epoch should not be allowed to join the ISR | implemented | `Fetch` v15+ | Broker-side change; the client only negotiates Fetch v15, which moves ReplicaId into ReplicaState. |
| KIP-909 | DNS resolution failures should not fail the clients | implemented | `KafkaBuilder::bootstrap_resolve_timeout`, test `network_correctness::an_unresolvable_seed_fails_connect_after_the_resolve_timeout` |  |
| KIP-932 | Queues for Kafka | implemented | `ShareGroupHeartbeat` v1+, `ShareGroupDescribe` v1+, `ShareFetch` v1+, `ShareAcknowledge` v1+, `FindCoordinator` v6+, `DescribeShareGroupOffsets` v0+, `AlterShareGroupOffsets` v0+, `DeleteShareGroupOffsets` v0+, `share_consumer::ShareConsumer`, `admin::ShareGroupDescription`, `admin::DescribeShareGroupsOptions`, `admin::SharePartitionOffset` |  |
| KIP-939 | Support participation in 2PC | implemented | `InitProducerId` v6+, feature `unstable-protocol`, `ProducerBuilder::two_phase_commit`, `TransactionalProducer::prepare`, `TransactionalProducer::complete`, `producer::PreparedTxnState` |  |
| KIP-951 | Leader discovery optimisations for the client | implemented | `Fetch` v16+, `Produce` v10+ |  |
| KIP-966 | Eligible leader replicas | implemented | `DescribeTopicPartitions` v0+, `admin::PartitionDescription` |  |
| KIP-994 | Minor enhancements to ListTransactions and DescribeTransactions APIs | implemented | `ListTransactions` v1+, `ListTransactionsOptions::min_duration` |  |
| KIP-1005 | Expose EarliestLocalOffset and TieredOffset | implemented | `ListOffsets` v9+, `OffsetSpec::LatestTiered` |  |
| KIP-1023 | Follower fetch from tiered offset | implemented | `ListOffsets` v11+, `OffsetSpec::EarliestPendingUpload` |  |
| KIP-1030 | Change constraints and default values for various configurations | implemented | `ProducerBuilder::linger` |  |
| KIP-1043 | Administration of groups | implemented | `DescribeGroups` v6+, `ListGroups` v5+, `admin::GroupType`, `ListConsumerGroupsOptions::types` |  |
| KIP-1066 | Mechanism to cordon brokers and log directories | implemented | `DescribeLogDirs` v5+, `admin::LogDirDescription` |  |
| KIP-1071 | Streams rebalance protocol | partial | `StreamsGroupDescribe` v0+, `admin::DescribedStreamsGroup`, `admin::DescribeStreamsGroupsOptions` | Streams groups can be described, but StreamsGroupHeartbeat is not implemented because its request carries an application topology that only a Streams runtime can supply. |
| KIP-1075 | Introduce delayed remote list offsets purgatory to make LIST_OFFSETS async | implemented | `ListOffsets` v10+ |  |
| KIP-1082 | Require client-generated IDs over the ConsumerGroupHeartbeat RPC | implemented | `ConsumerGroupHeartbeat` v1+ |  |
| KIP-1092 | Extend Consumer#close with an option to leave the group or not | implemented | `GroupMembershipOperation::RemainInGroup`, `CloseOptions::group_membership_operation` |  |
| KIP-1102 | Enable clients to rebootstrap based on timeout or error code | implemented | `Metadata` v13+, `KafkaBuilder::metadata_recovery_rebootstrap_trigger` |  |
| KIP-1106 | Add duration based offset reset option for consumer clients | implemented | `AutoOffsetReset::ByDuration` |  |
| KIP-1123 | Rack-aware partitioning for Kafka producer | implemented | `ProducerBuilder::partitioner_rack_aware` |  |
| KIP-1139 | Add support for OAuth jwt-bearer grant type | implemented | feature `oauth-oidc`, `OidcTokenProviderBuilder::jwt_bearer` |  |
| KIP-1142 | Allow to list non-existent group which has dynamic config | implemented | `ListConfigResources` v1+, `admin::ListedConfigResource`, `admin::ListConfigResourcesOptions` |  |
| KIP-1152 | Add transactional ID pattern filter to ListTransactions API | implemented | `ListTransactions` v2+, `ListTransactionsOptions::transactional_id_pattern` |  |
| KIP-1160 | Enable returning supported features from a specific broker | implemented | `DescribeFeaturesOptions::node_id` |  |
| KIP-1166 | Improve high-watermark replication | implemented | `Fetch` v18+ | The new field is populated only by follower fetches; the client negotiates Fetch v18. |
| KIP-1206 | Strict max fetch records in share fetch | implemented | `ShareFetch` v2+, `AcquireMode::RecordLimit`, `ShareConsumerBuilder::acquire_mode` |  |
| KIP-1222 | Acquisition lock timeout renewal in share consumer explicit mode | implemented | `ShareFetch` v2+, `ShareAcknowledge` v2+, `ShareConsumer::renew`, `ShareConsumer::acquisition_lock_timeout` |  |
| KIP-1226 | Share partition lag persistence and retrieval | implemented | `DescribeShareGroupOffsets` v1+, `admin::SharePartitionOffset` |  |
| KIP-1242 | Detection and handling of misrouted connections | implemented | `ApiVersions` v5+, test `network_correctness::a_misrouted_leader_gets_no_request_and_the_send_recovers` |  |
| KIP-1258 | Add support for OAuth client assertion to client_credentials grant type | implemented | feature `oauth-oidc`, `auth::AssertionSource`, `ClientCredentials::Assertion` |  |
| KIP-1274 | Deprecate and remove support for the classic rebalance protocol in KafkaConsumer | implemented | `GroupProtocol::Classic`, `GroupProtocol::Consumer` | The client part is a deprecation warning for the classic protocol, which krafka logs once per process when GroupProtocol::Classic is chosen explicitly. The default, GroupProtocol::Auto, runs the consumer protocol where the coordinator serves it. |
| KIP-1288 | SSL certificate hot reload | implemented | `Kafka::refresh_tls`, `KafkaBuilder::tls_reload_interval` |  |
<!-- /generated -->

### Not implemented

<!-- generated:kips:not-implemented -->
- **SASL/GSSAPI (Kerberos) authentication** (GSSAPI) — No mature pure-Rust GSSAPI implementation exists, and linking system Kerberos libraries would add a C dependency for every user.
- **Schema registry client** (schema-registry) — Use a registry client with the Serializer and TypedDeserializer hooks.
- **Async runtimes other than Tokio** (runtime-agnostic) — krafka is built on Tokio and does not abstract over the async runtime.
- **Kafka Streams runtime** (streams-runtime) — krafka is a client library with no stream-processing runtime, which is also why StreamsGroupHeartbeat is not implemented.
- **Broker-, controller- and KRaft-internal APIs** (broker-internal-apis) — APIs such as LeaderAndIsr, UpdateMetadata, Vote and the share-group state persister are spoken between brokers, not by clients.
- **KIP-368 Allow SASL connections to periodically re-authenticate**, partly — The pool replaces connections due for renewal on checkout. In-band re-authentication is not implemented.
- **KIP-794 Strictly uniform sticky partitioner**, partly — Keyless records stick to a partition for batch_size bytes and then switch at random, but the next partition is not weighted by per-broker queue size (partitioner.adaptive.partitioning.enable) and slow brokers are not avoided (partitioner.availability.timeout.ms).
- **KIP-1071 Streams rebalance protocol**, partly — Streams groups can be described, but StreamsGroupHeartbeat is not implemented because its request carries an application topology that only a Streams runtime can supply.
- `AlterConfigs` is implemented below Kafka's ceiling — superseded by IncrementalAlterConfigs, which krafka uses instead; the legacy whole-config replace is not exposed
- `SaslHandshake` is implemented below Kafka's ceiling — pinned at v1 by the handshake path; v0 has no mechanism list
- `SaslAuthenticate` is implemented below Kafka's ceiling — pinned at v1: v2 only adds flexible encoding, and the pre-auth reader is deliberately version-pinned so an unauthenticated peer cannot steer it
- Not spoken by a client (broker-, controller- and KRaft-internal): `LeaderAndIsr`, `StopReplica`, `UpdateMetadata`, `ControlledShutdown`, `Vote`, `BeginQuorumEpoch`, `EndQuorumEpoch`, `AlterPartition`, `Envelope`, `FetchSnapshot`, `BrokerRegistration`, `BrokerHeartbeat`, `UnregisterBroker`, `AllocateProducerIds`, `ControllerRegistration`, `AssignReplicasToDirs`, `UpdateRaftVoter`, `InitializeShareGroupState`, `ReadShareGroupState`, `WriteShareGroupState`, `DeleteShareGroupState`, `ReadShareGroupStateSummary`, `StreamsGroupTopologyDescriptionUpdate`
<!-- /generated -->

## Wire format

- Every message is a 4-byte big-endian length followed by the body.
- Request header: API key (2 bytes), version (2), correlation ID (4), client
  ID. Response header: correlation ID.
- Flexible API versions (e.g. Fetch v12+, Produce v9+) use request header v2
  (compact client ID and tagged fields) and response header v1; older
  versions use request v1 and response v0. The `ApiVersions` response always
  uses header v0.
- Record batches are format v2 (magic 2) with CRC32C validated on decode and
  varint record fields.

### Compression

| Codec | Encode | Decode | Notes |
|-------|--------|--------|-------|
| Gzip | always | always | `flate2`; best ratio, slowest |
| Snappy | always | always | `snap`, in snappy-java's stream format as the Java client writes it; raw snappy also decodes |
| LZ4 | always | always | `lz4_flex`; fastest |
| Zstd | `zstd` feature | always | Decoding is pure Rust (`zrip`); encoding compiles C zstd through `zstd-sys` |

### Protocol safety

- A decoded array length is checked against 100,000 elements before use, and
  a vector is pre-sized to at most the bytes left, so a hostile length cannot
  reserve memory the response does not contain. A record count must fit the
  available bytes at seven bytes per record.
- Decompression is capped per batch by `max_decompressed_size` (default
  128 MiB) on the consumer and share consumer; a batch that expands beyond it
  fails with a compression error. Concatenated Zstd frames share the cap, and
  each frame must match its declared size and checksum when present.
- `Record::validate()` checks wire limits before sending; encoders reject
  oversized strings, byte sequences and arrays.
- Decoders are fuzzed; see the [fuzz targets](https://github.com/hupe1980/krafka/tree/main/fuzz).

Buffer and allocation behaviour is in
[Performance](@/docs/performance.md#buffers-and-allocations).

## Broker compatibility

Any broker whose advertised versions overlap krafka's floors works: Apache
Kafka 3.9+ and Kafka-compatible systems.

### Apache Kafka 3.9 to 4.4

Apache Kafka is the reference: the table above is diffed against Kafka's
schemas, and the Docker suite runs against every supported minor:

```sh
just integration-matrix                  # Kafka 3.9.0 → 4.4.0
just integration-sasl-matrix             # SASL suite on Kafka 3.9.0 and 4.4.0
just integration-matrix "4.2.0 4.3.0"    # a subset
KAFKA_VERSION=4.3.0 just integration     # a single version
```

### Redpanda

Redpanda needs no configuration:

- Negotiated versions fall inside Redpanda's ranges for every API the clients
  need.
- Redpanda lacks KIP-890 transaction version 2. `build_transactional` reads
  the finalized `transaction.version` feature and uses the classic
  `AddPartitionsToTxn` protocol when it is absent, as the Java 4.x client does.
- APIs Redpanda does not implement (share groups, log-dir administration,
  `DescribeQuorum`) fail with `UnknownApiVersion`.

CI gates every merge on the Redpanda release pinned in
`tests/redpanda/Dockerfile`: produce/consume, the admin topic lifecycle, the
transaction fallback with `read_committed`, and closing a consumer on a shared
connection.

```sh
just integration-redpanda                           # the pinned release
REDPANDA_VERSION=latest just integration-redpanda   # the current release
```

### A cluster without a feature

A missing API or refused feature fails the call with an error naming the
feature and, where one exists, the setting that avoids it. The error keeps its
kind (`UnknownApiVersion` when the API cannot be negotiated) and the broker's
error code.

| The cluster lacks | Fails in | Error | Avoid it with |
|---|---|---|---|
| KIP-848 consumer groups (`ConsumerGroupHeartbeat`), with `GroupProtocol::Consumer` set | `poll` / `recv` | `Protocol(UnknownApiVersion)` | the default `GroupProtocol::Auto`, which uses the classic protocol there |
| Share groups (`ShareGroupHeartbeat`, `ShareFetch`, `ShareAcknowledge`) | share consumer `subscribe` / `poll` | `Protocol(UnknownApiVersion)` | none: share groups need Apache Kafka 4.2+ |
| Idempotent producers (`InitProducerId` missing or refused) | `ProducerBuilder::build`, then every pending `send` | `Protocol(UnknownApiVersion)`, or `Broker` with the broker's code | `.idempotent(false)` |
| The batch's compression codec (`UNSUPPORTED_COMPRESSION_TYPE`) | `send` | `Broker(UnsupportedCompressionType)`, naming the codec | `.compression(..)` / `.topic_compression(..)` |
| Transactions (`InitProducerId`, `EndTxn`, `AddPartitionsToTxn`, `AddOffsetsToTxn`) | `build_transactional`, or the first transactional send | `Protocol(UnknownApiVersion)` | none: use a non-transactional producer |

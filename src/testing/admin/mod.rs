//! Handlers for the admin APIs: partition and log management, group and
//! transaction administration, and cluster-wide state (configs, ACLs, quotas,
//! SCRAM credentials, delegation tokens, the metadata quorum).
//!
//! Each handler serves every version the client's version table names, from
//! one body: [`FlexReader`] and [`FlexWriter`] pick the classic or flexible
//! form of every field, and the version-gated fields are read and written
//! inline. A handler run with [`Cx::forced`] set answers every entity with that
//! error and leaves the state untouched, which is how `Control::Error` and
//! request scoping reuse it.

mod cluster;
mod groups;
mod log;

use bytes::{Bytes, BytesMut};

use super::handlers::Scope;
use super::state::ClusterState;
use super::wire::{FlexReader, FlexWriter};
use crate::error::{ErrorCode, Result};
use crate::protocol::{ApiKey, versions as v};

/// The admin APIs these handlers serve, with the advertised version range:
/// the client's whole range for each.
pub(super) fn supported_versions() -> [(ApiKey, i16, i16); 36] {
    [
        (ApiKey::ListGroups, v::LIST_GROUPS_MIN, v::LIST_GROUPS_MAX),
        (
            ApiKey::DeleteRecords,
            v::DELETE_RECORDS_MIN,
            v::DELETE_RECORDS_MAX,
        ),
        (
            ApiKey::OffsetForLeaderEpoch,
            v::OFFSET_FOR_LEADER_EPOCH_MIN,
            v::OFFSET_FOR_LEADER_EPOCH_MAX,
        ),
        (
            ApiKey::WriteTxnMarkers,
            v::WRITE_TXN_MARKERS_MIN,
            v::WRITE_TXN_MARKERS_MAX,
        ),
        (
            ApiKey::DescribeAcls,
            v::DESCRIBE_ACLS_MIN,
            v::DESCRIBE_ACLS_MAX,
        ),
        (ApiKey::CreateAcls, v::CREATE_ACLS_MIN, v::CREATE_ACLS_MAX),
        (ApiKey::DeleteAcls, v::DELETE_ACLS_MIN, v::DELETE_ACLS_MAX),
        (
            ApiKey::DescribeConfigs,
            v::DESCRIBE_CONFIGS_MIN,
            v::DESCRIBE_CONFIGS_MAX,
        ),
        (
            ApiKey::AlterReplicaLogDirs,
            v::ALTER_REPLICA_LOG_DIRS_MIN,
            v::ALTER_REPLICA_LOG_DIRS_MAX,
        ),
        (
            ApiKey::DescribeLogDirs,
            v::DESCRIBE_LOG_DIRS_MIN,
            v::DESCRIBE_LOG_DIRS_MAX,
        ),
        (
            ApiKey::CreatePartitions,
            v::CREATE_PARTITIONS_MIN,
            v::CREATE_PARTITIONS_MAX,
        ),
        (
            ApiKey::CreateDelegationToken,
            v::CREATE_DELEGATION_TOKEN_MIN,
            v::CREATE_DELEGATION_TOKEN_MAX,
        ),
        (
            ApiKey::RenewDelegationToken,
            v::RENEW_DELEGATION_TOKEN_MIN,
            v::RENEW_DELEGATION_TOKEN_MAX,
        ),
        (
            ApiKey::ExpireDelegationToken,
            v::EXPIRE_DELEGATION_TOKEN_MIN,
            v::EXPIRE_DELEGATION_TOKEN_MAX,
        ),
        (
            ApiKey::DescribeDelegationToken,
            v::DESCRIBE_DELEGATION_TOKEN_MIN,
            v::DESCRIBE_DELEGATION_TOKEN_MAX,
        ),
        (
            ApiKey::DeleteGroups,
            v::DELETE_GROUPS_MIN,
            v::DELETE_GROUPS_MAX,
        ),
        (
            ApiKey::ElectLeaders,
            v::ELECT_LEADERS_MIN,
            v::ELECT_LEADERS_MAX,
        ),
        (
            ApiKey::IncrementalAlterConfigs,
            v::INCREMENTAL_ALTER_CONFIGS_MIN,
            v::INCREMENTAL_ALTER_CONFIGS_MAX,
        ),
        (
            ApiKey::AlterPartitionReassignments,
            v::ALTER_PARTITION_REASSIGNMENTS_MIN,
            v::ALTER_PARTITION_REASSIGNMENTS_MAX,
        ),
        (
            ApiKey::ListPartitionReassignments,
            v::LIST_PARTITION_REASSIGNMENTS_MIN,
            v::LIST_PARTITION_REASSIGNMENTS_MAX,
        ),
        (
            ApiKey::OffsetDelete,
            v::OFFSET_DELETE_MIN,
            v::OFFSET_DELETE_MAX,
        ),
        (
            ApiKey::DescribeClientQuotas,
            v::DESCRIBE_CLIENT_QUOTAS_MIN,
            v::DESCRIBE_CLIENT_QUOTAS_MAX,
        ),
        (
            ApiKey::AlterClientQuotas,
            v::ALTER_CLIENT_QUOTAS_MIN,
            v::ALTER_CLIENT_QUOTAS_MAX,
        ),
        (
            ApiKey::DescribeUserScramCredentials,
            v::DESCRIBE_USER_SCRAM_CREDENTIALS_MIN,
            v::DESCRIBE_USER_SCRAM_CREDENTIALS_MAX,
        ),
        (
            ApiKey::AlterUserScramCredentials,
            v::ALTER_USER_SCRAM_CREDENTIALS_MIN,
            v::ALTER_USER_SCRAM_CREDENTIALS_MAX,
        ),
        (
            ApiKey::DescribeQuorum,
            v::DESCRIBE_QUORUM_MIN,
            v::DESCRIBE_QUORUM_MAX,
        ),
        (
            ApiKey::DescribeProducers,
            v::DESCRIBE_PRODUCERS_MIN,
            v::DESCRIBE_PRODUCERS_MAX,
        ),
        (
            ApiKey::DescribeTransactions,
            v::DESCRIBE_TRANSACTIONS_MIN,
            v::DESCRIBE_TRANSACTIONS_MAX,
        ),
        (
            ApiKey::ListTransactions,
            v::LIST_TRANSACTIONS_MIN,
            v::LIST_TRANSACTIONS_MAX,
        ),
        (
            ApiKey::ConsumerGroupDescribe,
            v::CONSUMER_GROUP_DESCRIBE_MIN,
            v::CONSUMER_GROUP_DESCRIBE_MAX,
        ),
        (
            ApiKey::ListConfigResources,
            v::LIST_CONFIG_RESOURCES_MIN,
            v::LIST_CONFIG_RESOURCES_MAX,
        ),
        (
            ApiKey::DescribeTopicPartitions,
            v::DESCRIBE_TOPIC_PARTITIONS_MIN,
            v::DESCRIBE_TOPIC_PARTITIONS_MAX,
        ),
        (
            ApiKey::DescribeShareGroupOffsets,
            v::DESCRIBE_SHARE_GROUP_OFFSETS_MIN,
            v::DESCRIBE_SHARE_GROUP_OFFSETS_MAX,
        ),
        (
            ApiKey::AlterShareGroupOffsets,
            v::ALTER_SHARE_GROUP_OFFSETS_MIN,
            v::ALTER_SHARE_GROUP_OFFSETS_MAX,
        ),
        (
            ApiKey::DeleteShareGroupOffsets,
            v::DELETE_SHARE_GROUP_OFFSETS_MIN,
            v::DELETE_SHARE_GROUP_OFFSETS_MAX,
        ),
        (
            ApiKey::UnregisterController,
            v::UNREGISTER_CONTROLLER_MIN,
            v::UNREGISTER_CONTROLLER_MAX,
        ),
    ]
}

/// One request being served.
pub(super) struct Cx<'a> {
    /// The negotiated version.
    pub version: i16,
    /// Whether that version uses the flexible encoding.
    pub flexible: bool,
    /// The broker the request reached.
    pub node_id: i32,
    /// Cluster state. Never written while [`Self::forced`] is set.
    pub state: &'a mut ClusterState,
    /// Answer every entity with this error instead of serving the request.
    pub forced: Option<ErrorCode>,
    /// The topics, partitions and group the request names.
    pub scope: Scope,
}

impl<'a> Cx<'a> {
    fn new(
        api_key: ApiKey,
        version: i16,
        node_id: i32,
        state: &'a mut ClusterState,
        forced: Option<ErrorCode>,
    ) -> Self {
        Self {
            version,
            flexible: version >= api_key.flexible_version(),
            node_id,
            state,
            forced,
            scope: Scope::default(),
        }
    }

    fn reader<'b>(&self, body: &'b mut Bytes) -> FlexReader<'b> {
        FlexReader::new(body, self.flexible)
    }

    fn writer<'b>(&self, out: &'b mut BytesMut) -> FlexWriter<'b> {
        FlexWriter::new(out, self.flexible)
    }

    /// `NOT_CONTROLLER` off the controller, as the controller-only handlers
    /// answer.
    fn controller_error(&self) -> Option<ErrorCode> {
        self.forced
            .or((self.state.controller_id != self.node_id).then_some(ErrorCode::NotController))
    }

    /// `NOT_COORDINATOR` (or `COORDINATOR_NOT_AVAILABLE`) off the group's
    /// coordinator.
    fn coordinator_error(&self, group_id: &str) -> Option<ErrorCode> {
        self.forced
            .or_else(|| super::handlers::coordinator_check(self.state, group_id, self.node_id))
    }

    /// `UNKNOWN_TOPIC_OR_PARTITION` or `NOT_LEADER_OR_FOLLOWER` unless this
    /// broker leads the partition.
    fn leader_error(&self, topic: &str, partition: i32) -> Option<ErrorCode> {
        self.forced
            .or_else(|| match self.state.partition(topic, partition) {
                None => Some(ErrorCode::UnknownTopicOrPartition),
                Some(p) if p.leader != self.node_id => Some(ErrorCode::NotLeaderForPartition),
                Some(_) => None,
            })
    }
}

/// Serve an admin request, or `None` if `api_key` is not one of these.
pub(super) fn dispatch(
    api_key: ApiKey,
    version: i16,
    body: &mut Bytes,
    node_id: i32,
    state: &mut ClusterState,
    out: &mut BytesMut,
) -> Option<Result<()>> {
    let mut cx = Cx::new(api_key, version, node_id, state, None);
    serve(api_key, &mut cx, body, out)
}

/// Answer an admin request with `code` in every entity.
pub(super) fn dispatch_error(
    api_key: ApiKey,
    version: i16,
    body: &mut Bytes,
    code: ErrorCode,
    out: &mut BytesMut,
) -> Option<Result<()>> {
    let mut scratch = ClusterState::new(0);
    let mut cx = Cx::new(api_key, version, -1, &mut scratch, Some(code));
    serve(api_key, &mut cx, body, out)
}

/// The topics, partitions and group an admin request names.
pub(super) fn scope(api_key: ApiKey, version: i16, body: &mut Bytes) -> Option<Result<Scope>> {
    let mut scratch = ClusterState::new(0);
    let mut cx = Cx::new(api_key, version, -1, &mut scratch, Some(ErrorCode::None));
    let served = serve(api_key, &mut cx, body, &mut BytesMut::new())?;
    Some(served.map(|()| cx.scope))
}

fn serve(
    api_key: ApiKey,
    cx: &mut Cx<'_>,
    body: &mut Bytes,
    out: &mut BytesMut,
) -> Option<Result<()>> {
    Some(match api_key {
        ApiKey::OffsetForLeaderEpoch => log::offset_for_leader_epoch(cx, body, out),
        ApiKey::DeleteRecords => log::delete_records(cx, body, out),
        ApiKey::CreatePartitions => log::create_partitions(cx, body, out),
        ApiKey::ElectLeaders => log::elect_leaders(cx, body, out),
        ApiKey::AlterPartitionReassignments => log::alter_partition_reassignments(cx, body, out),
        ApiKey::ListPartitionReassignments => log::list_partition_reassignments(cx, body, out),
        ApiKey::DescribeLogDirs => log::describe_log_dirs(cx, body, out),
        ApiKey::AlterReplicaLogDirs => log::alter_replica_log_dirs(cx, body, out),
        ApiKey::DescribeTopicPartitions => log::describe_topic_partitions(cx, body, out),
        ApiKey::DescribeProducers => log::describe_producers(cx, body, out),
        ApiKey::WriteTxnMarkers => log::write_txn_markers(cx, body, out),
        ApiKey::ListGroups => groups::list_groups(cx, body, out),
        ApiKey::DeleteGroups => groups::delete_groups(cx, body, out),
        ApiKey::OffsetDelete => groups::offset_delete(cx, body, out),
        ApiKey::ConsumerGroupDescribe => groups::consumer_group_describe(cx, body, out),
        ApiKey::DescribeTransactions => groups::describe_transactions(cx, body, out),
        ApiKey::ListTransactions => groups::list_transactions(cx, body, out),
        ApiKey::DescribeShareGroupOffsets => groups::describe_share_group_offsets(cx, body, out),
        ApiKey::AlterShareGroupOffsets => groups::alter_share_group_offsets(cx, body, out),
        ApiKey::DeleteShareGroupOffsets => groups::delete_share_group_offsets(cx, body, out),
        ApiKey::DescribeConfigs => cluster::describe_configs(cx, body, out),
        ApiKey::IncrementalAlterConfigs => cluster::incremental_alter_configs(cx, body, out),
        ApiKey::ListConfigResources => cluster::list_config_resources(cx, body, out),
        ApiKey::DescribeAcls => cluster::describe_acls(cx, body, out),
        ApiKey::CreateAcls => cluster::create_acls(cx, body, out),
        ApiKey::DeleteAcls => cluster::delete_acls(cx, body, out),
        ApiKey::DescribeClientQuotas => cluster::describe_client_quotas(cx, body, out),
        ApiKey::AlterClientQuotas => cluster::alter_client_quotas(cx, body, out),
        ApiKey::DescribeUserScramCredentials => {
            cluster::describe_user_scram_credentials(cx, body, out)
        }
        ApiKey::AlterUserScramCredentials => cluster::alter_user_scram_credentials(cx, body, out),
        ApiKey::CreateDelegationToken => cluster::create_delegation_token(cx, body, out),
        ApiKey::RenewDelegationToken | ApiKey::ExpireDelegationToken => {
            cluster::renew_or_expire_delegation_token(api_key, cx, body, out)
        }
        ApiKey::DescribeDelegationToken => cluster::describe_delegation_token(cx, body, out),
        ApiKey::DescribeQuorum => cluster::describe_quorum(cx, body, out),
        ApiKey::UnregisterController => cluster::unregister_controller(cx, body, out),
        _ => return None,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use bytes::{BufMut, Bytes, BytesMut};

    use super::super::handlers::served_versions;
    use super::super::state::{ClusterState, FakeDelegationToken, TelemetrySubscription};
    use crate::error::ErrorCode;
    use crate::protocol::{ApiKey, versions};

    /// APIs in the client's version table the fake broker may leave
    /// unanswered, each with the reason. Keep it empty: a new client API
    /// needs a handler, or a reason here.
    const UNSERVED: &[(ApiKey, &str)] = &[];

    /// Every API the client can send is advertised by the fake broker over
    /// a range that overlaps the client's, so a test can reach it.
    #[test]
    fn every_client_api_is_answered() {
        let mut state = ClusterState::new(1);
        state.telemetry = Some(TelemetrySubscription::new(
            ["org.apache.kafka."],
            std::time::Duration::from_secs(1),
        ));
        state.sasl = Some(crate::testing::Sasl::Plain {
            username: "user".into(),
            password: "pass".into(),
        });
        let served = served_versions(&state);
        let mut missing = Vec::new();
        for api in versions::SUPPORTED_API_VERSIONS {
            let key = ApiKey::from_i16(api.api_key);
            if UNSERVED.iter().any(|(k, _)| *k == key) {
                continue;
            }
            let answered = served
                .iter()
                .any(|&(k, lo, hi)| k == key && lo <= api.max_version && hi >= api.min_version);
            if !answered {
                missing.push(api.api);
            }
        }
        assert!(
            missing.is_empty(),
            "the fake broker answers none of the client's versions of {missing:?}: add a \
             handler, or list the API in UNSERVED with the reason"
        );
    }

    /// The admin handlers advertise the client's whole range.
    #[test]
    fn admin_apis_cover_the_client_range() {
        for (key, lo, hi) in super::supported_versions() {
            let api = versions::SUPPORTED_API_VERSIONS
                .iter()
                .find(|a| a.api_key == key.to_i16())
                .unwrap_or_else(|| panic!("{key:?} is not in the client table"));
            assert_eq!((lo, hi), (api.min_version, api.max_version), "{key:?}");
        }
    }

    /// A token's HMAC never shows in `Debug`.
    #[test]
    fn token_debug_redacts_the_hmac() {
        let mut state = ClusterState::new(1);
        let (token_id, hmac) = state.next_token();
        let token = FakeDelegationToken {
            token_id,
            hmac: hmac.clone(),
            owner: "User:alice".into(),
            requester: "User:alice".into(),
            renewers: Vec::new(),
            issue_timestamp_ms: 0,
            expiry_timestamp_ms: 0,
            max_timestamp_ms: 0,
        };
        state.delegation_tokens.push(token.clone());
        for rendered in [format!("{token:?}"), format!("{state:?}")] {
            assert!(rendered.contains("<redacted>"));
            assert!(!rendered.contains(&format!("{:?}", hmac.as_ref())));
            assert!(!rendered.contains(&format!("{hmac:?}")));
        }
    }

    /// Kafka's controller refuses fewer than 4096 iterations, which the
    /// client never sends; nothing is stored.
    #[test]
    fn too_few_scram_iterations_are_refused() {
        // AlterUserScramCredentials v0: no deletions, one upsertion of
        // ("u", SHA-256, 1000 iterations, salt "s", salted password "p").
        let mut body = BytesMut::new();
        body.put_slice(&[1, 2, 2, b'u', 1]);
        body.put_i32(1000);
        body.put_slice(&[2, b's', 2, b'p', 0, 0]);
        let mut state = ClusterState::new(1);
        let mut out = BytesMut::new();
        let key = ApiKey::AlterUserScramCredentials;
        super::dispatch(key, 0, &mut Bytes::from(body), 0, &mut state, &mut out)
            .unwrap()
            .unwrap();
        // throttle (4), results count (1), user "u" (2), then the error code.
        let code = i16::from_be_bytes([out[7], out[8]]);
        assert_eq!(ErrorCode::from_i16(code), ErrorCode::UnacceptableCredential);
        assert!(state.scram_credential_infos.is_empty());
    }

    /// A request declaring a huge array with nothing behind it fails
    /// cleanly, without reserving memory for the declared count.
    #[test]
    fn an_oversized_array_count_fails_without_panicking() {
        for key in [
            ApiKey::DeleteGroups,
            ApiKey::DescribeAcls,
            ApiKey::CreateAcls,
            ApiKey::AlterUserScramCredentials,
            ApiKey::DescribeTopicPartitions,
        ] {
            let (_, _, max) = super::supported_versions()
                .into_iter()
                .find(|(k, _, _)| *k == key)
                .unwrap();
            let mut body = BytesMut::new();
            if max >= key.flexible_version() {
                body.put_u8(0xff);
                body.put_u8(0xff);
                body.put_u8(0xff);
                body.put_u8(0x7f); // compact length ~268M
            } else {
                body.put_i32(i32::MAX);
            }
            let mut state = ClusterState::new(1);
            let mut out = BytesMut::new();
            let served = super::dispatch(key, max, &mut Bytes::from(body), 0, &mut state, &mut out);
            assert!(matches!(served, Some(Err(_))), "{key:?}");
            let mut forced = Bytes::from_static(&[0xff, 0xff, 0xff, 0x7f]);
            let refused =
                super::dispatch_error(key, max, &mut forced, ErrorCode::NotController, &mut out);
            assert!(matches!(refused, Some(Err(_))), "{key:?}");
        }
    }
}

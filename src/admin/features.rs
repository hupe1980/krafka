//! Features (KIP-584) and KRaft controller membership (KIP-853).

use std::collections::{HashMap, HashSet};

use crate::BrokerId;
use crate::error::{KrafkaError, ProtocolErrorKind, Result};
use crate::protocol::{
    AddRaftVoterRequest, AddRaftVoterResponse, ApiKey, ApiVersionsRequest, ApiVersionsResponse,
    FeatureUpdateKey, FinalizedFeature, RaftVoterListener, RemoveRaftVoterRequest,
    RemoveRaftVoterResponse, SupportedFeature, UpdateFeaturesRequest, UpdateFeaturesResponse,
    versions,
};

use super::driver::{Mode, Target, answer, exchange, negotiate};
use super::{AdminClient, QuorumListener};

/// Supported and finalized feature levels.
#[non_exhaustive]
#[derive(Debug, Clone)]
pub struct FeatureMetadata {
    /// Features the responding broker supports.
    pub supported: Vec<SupportedFeature>,
    /// Cluster-wide finalized feature levels.
    pub finalized: Vec<FinalizedFeature>,
    /// Epoch of the finalized levels; `None` when unknown.
    pub finalized_epoch: Option<i64>,
}

admin_options! {
    /// Options for [`AdminClient::describe_features`].
    DescribeFeaturesOptions {}
    optional {
        /// Ask this broker for its supported features (KIP-1160) instead of
        /// any broker. An id that is not in the cluster metadata fails the
        /// call.
        node_id: i32,
    }
}

admin_options! {
    /// Options for [`AdminClient::update_features`].
    UpdateFeaturesOptions {
        /// Validate the updates without applying them (`UpdateFeatures`
        /// v1+).
        validate_only: bool,
    }
}

impl AdminClient {
    /// Describe supported and finalized features (`ApiVersions` v3+), from
    /// any broker or from the one
    /// [`node_id`](DescribeFeaturesOptions::node_id) names. Supported
    /// features differ between brokers during a rolling upgrade.
    ///
    /// # Errors
    ///
    /// The broker's error, an unknown `node_id`, a closed client, or the
    /// deadline.
    pub async fn describe_features(
        &self,
        options: DescribeFeaturesOptions,
    ) -> Result<FeatureMetadata> {
        let call = self.call("DescribeFeatures", Mode::Read, options.timeout)?;
        let target = options.node_id.map_or(Target::AnyBroker, Target::Broker);
        call.single(target, |conn| async move {
            let request =
                ApiVersionsRequest::new().with_client_software("krafka", env!("CARGO_PKG_VERSION"));
            // Feature fields are tagged fields from v3.
            let version = negotiate(&conn, ApiKey::ApiVersions, 3, versions::API_VERSIONS_MAX)?;
            let mut response = conn
                .send_request(ApiKey::ApiVersions, version, |buf| {
                    if version >= 5 {
                        request.encode_v5(buf)
                    } else {
                        request.encode_v3(buf)
                    }
                })
                .await?;
            let response = ApiVersionsResponse::decode_v3(&mut response)?;
            answer(crate::error::ErrorCode::from(response.error_code), None)?;
            Ok(FeatureMetadata {
                supported: response.supported_features,
                finalized: response.finalized_features,
                finalized_epoch: (response.finalized_features_epoch >= 0)
                    .then_some(response.finalized_features_epoch),
            })
        })
        .await
    }

    /// Update finalized feature levels (controller). Downgrades can lose
    /// data.
    ///
    /// Returns a result per feature. A Kafka 4.0+ controller answers for the
    /// request as a whole, as the call's own result.
    ///
    /// # Errors
    ///
    /// The controller's request-level error; `UnknownApiVersion` for
    /// `validate_only` against a controller without `UpdateFeatures` v1, before
    /// anything is sent; a closed client.
    pub async fn update_features(
        &self,
        updates: Vec<FeatureUpdateKey>,
        options: UpdateFeaturesOptions,
    ) -> Result<HashMap<String, Result<()>>> {
        let call = self.call("UpdateFeatures", Mode::Write, options.timeout)?;
        let validate_only = options.validate_only;
        let updates_ref = &updates;
        let call_ref = &call;
        call.single(Target::Controller, |conn| async move {
            let version = negotiate(
                &conn,
                ApiKey::UpdateFeatures,
                versions::UPDATE_FEATURES_MIN,
                versions::UPDATE_FEATURES_MAX,
            )?;
            if validate_only && version < 1 {
                return Err(KrafkaError::protocol_kind(
                    ProtocolErrorKind::UnknownApiVersion,
                    "validate_only needs UpdateFeatures v1; the controller supports v0 only",
                ));
            }
            let mut request =
                UpdateFeaturesRequest::new(updates_ref.clone()).with_validate_only(validate_only);
            request.timeout_ms = call_ref.remaining_ms();
            let response: UpdateFeaturesResponse =
                exchange(&conn, ApiKey::UpdateFeatures, version, &request).await?;
            answer(response.error_code, response.error_message)?;
            let mut per_feature: HashMap<String, Result<()>> = updates_ref
                .iter()
                .map(|u| (u.feature.clone(), Ok(())))
                .collect();
            for r in response.results {
                per_feature.insert(r.feature, answer(r.error_code, r.error_message));
            }
            Ok(per_feature)
        })
        .await
    }
}

admin_options! {
    /// Options for [`AdminClient::unregister_controller`].
    UnregisterControllerOptions {}
}

impl AdminClient {
    /// Remove one inactive controller registration (Kafka 4.4+).
    ///
    /// This changes cluster state. Pass a known controller ID, never a broker
    /// chosen by discovery. After a lost reply inspect the quorum before retrying.
    pub async fn unregister_controller(
        &self,
        controller_id: i32,
        options: UnregisterControllerOptions,
    ) -> Result<()> {
        use crate::protocol::{UnregisterControllerRequest, UnregisterControllerResponse};
        if controller_id < 0 {
            return Err(KrafkaError::config("controller ID must be nonnegative"));
        }
        self.call("UnregisterController", Mode::Write, options.timeout)?
            .single(Target::AnyBroker, |conn| async move {
                let version = negotiate(
                    &conn,
                    ApiKey::UnregisterController,
                    versions::UNREGISTER_CONTROLLER_MIN,
                    versions::UNREGISTER_CONTROLLER_MAX,
                )?;
                let response: UnregisterControllerResponse = exchange(
                    &conn,
                    ApiKey::UnregisterController,
                    version,
                    &UnregisterControllerRequest { controller_id },
                )
                .await?;
                answer(response.error_code, response.error_message)
            })
            .await
    }
}

admin_options! {
    /// Options for [`AdminClient::add_raft_voter`].
    AddRaftVoterOptions {}
    optional {
        /// Apply the change only on the cluster with this ID; any other
        /// cluster answers `INCONSISTENT_CLUSTER_ID`.
        cluster_id: String,
    }
}

admin_options! {
    /// Options for [`AdminClient::remove_raft_voter`].
    RemoveRaftVoterOptions {}
    optional {
        /// Apply the change only on the cluster with this ID; any other
        /// cluster answers `INCONSISTENT_CLUSTER_ID`.
        cluster_id: String,
    }
}

/// Reject a voter that cannot be named on the wire.
fn check_voter(voter_id: BrokerId, directory_id: &[u8; 16]) -> Result<()> {
    if voter_id < 0 {
        return Err(KrafkaError::config(format!(
            "voter ID must be nonnegative, got {voter_id}"
        )));
    }
    if directory_id == &[0; 16] {
        return Err(KrafkaError::config(
            "voter directory ID must be nonzero; read it from describe_metadata_quorum",
        ));
    }
    Ok(())
}

impl AdminClient {
    /// Add a controller to the KRaft voter set (KIP-853; Kafka 3.9+ with
    /// `kraft.version` 1).
    ///
    /// `directory_id` and `listeners` identify the controller as it reports
    /// itself: an observer's `directory_id` and its node's `listeners` from
    /// [`describe_metadata_quorum`](Self::describe_metadata_quorum). The call
    /// returns once the new voter set is committed.
    ///
    /// This changes the quorum. It is sent once: a lost reply or a deadline
    /// that passes after sending fails the call, and the voter may or may
    /// not have been added. Describe the quorum before trying again.
    ///
    /// ```no_run
    /// # use krafka::admin::{AddRaftVoterOptions, AdminClient, DescribeMetadataQuorumOptions};
    /// # async fn example(admin: &AdminClient) -> Result<(), krafka::error::KrafkaError> {
    /// let quorum = admin
    ///     .describe_metadata_quorum(DescribeMetadataQuorumOptions::default())
    ///     .await?;
    /// let observer = &quorum.observers[0];
    /// let node = quorum.nodes.iter().find(|n| n.node_id == observer.replica_id);
    /// if let (Some(directory_id), Some(node)) = (observer.directory_id, node) {
    ///     admin
    ///         .add_raft_voter(
    ///             observer.replica_id,
    ///             directory_id,
    ///             node.listeners.clone(),
    ///             AddRaftVoterOptions::default(),
    ///         )
    ///         .await?;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Before anything is sent: a negative `voter_id`, an all-zero
    /// `directory_id`, no listener, a listener with an empty name or host,
    /// port 0 or a repeated name (`Config`); a broker without `AddRaftVoter`
    /// (`UnknownApiVersion`). From the controller: `DUPLICATE_VOTER`,
    /// `INCONSISTENT_CLUSTER_ID`, `UNSUPPORTED_VERSION` for a static quorum,
    /// `REQUEST_TIMED_OUT` with the outcome unknown. A `Network` or `Timeout`
    /// error after sending also leaves the outcome unknown.
    pub async fn add_raft_voter(
        &self,
        voter_id: BrokerId,
        directory_id: [u8; 16],
        listeners: impl IntoIterator<Item = QuorumListener>,
        options: AddRaftVoterOptions,
    ) -> Result<()> {
        check_voter(voter_id, &directory_id)?;
        let listeners: Vec<RaftVoterListener> = listeners
            .into_iter()
            .map(|l| RaftVoterListener {
                name: l.name,
                host: l.host,
                port: l.port,
            })
            .collect();
        if listeners.is_empty() {
            return Err(KrafkaError::config(
                "a new voter needs at least one listener",
            ));
        }
        let mut names = HashSet::new();
        for listener in &listeners {
            if listener.name.is_empty() || listener.host.is_empty() || listener.port == 0 {
                return Err(KrafkaError::config(format!(
                    "listener '{}' at '{}:{}' needs a name, a host and a nonzero port",
                    listener.name, listener.host, listener.port
                )));
            }
            if !names.insert(listener.name.as_str()) {
                return Err(KrafkaError::config(format!(
                    "listener '{}' appears more than once",
                    listener.name
                )));
            }
        }
        let call = self.call("AddRaftVoter", Mode::Write, options.timeout)?;
        let call_ref = &call;
        let listeners = &listeners;
        let cluster_id = &options.cluster_id;
        call.single(Target::AnyBroker, |conn| async move {
            let version = negotiate(
                &conn,
                ApiKey::AddRaftVoter,
                versions::ADD_RAFT_VOTER_MIN,
                versions::ADD_RAFT_VOTER_MAX,
            )?;
            let request = AddRaftVoterRequest {
                cluster_id: cluster_id.clone(),
                timeout_ms: call_ref.remaining_ms(),
                voter_id,
                voter_directory_id: directory_id,
                listeners: listeners.clone(),
            };
            let AddRaftVoterResponse(response) =
                exchange(&conn, ApiKey::AddRaftVoter, version, &request).await?;
            answer(response.error_code, response.error_message)
        })
        .await
    }

    /// Remove a controller from the KRaft voter set (KIP-853; Kafka 3.9+
    /// with `kraft.version` 1).
    ///
    /// `voter_id` and `directory_id` must match a voter that
    /// [`describe_metadata_quorum`](Self::describe_metadata_quorum) reports.
    /// The call returns once the new voter set is committed.
    ///
    /// This changes the quorum. It is sent once: a lost reply or a deadline
    /// that passes after sending fails the call, and the voter may or may
    /// not have been removed. Describe the quorum before trying again.
    ///
    /// # Errors
    ///
    /// Before anything is sent: a negative `voter_id` or an all-zero
    /// `directory_id` (`Config`); a broker without `RemoveRaftVoter`
    /// (`UnknownApiVersion`). From the controller: `VOTER_NOT_FOUND`,
    /// `INCONSISTENT_CLUSTER_ID`, `UNSUPPORTED_VERSION` for a static quorum,
    /// `REQUEST_TIMED_OUT` with the outcome unknown. A `Network` or `Timeout`
    /// error after sending also leaves the outcome unknown.
    pub async fn remove_raft_voter(
        &self,
        voter_id: BrokerId,
        directory_id: [u8; 16],
        options: RemoveRaftVoterOptions,
    ) -> Result<()> {
        check_voter(voter_id, &directory_id)?;
        let request = RemoveRaftVoterRequest {
            cluster_id: options.cluster_id,
            voter_id,
            voter_directory_id: directory_id,
        };
        let request = &request;
        self.call("RemoveRaftVoter", Mode::Write, options.timeout)?
            .single(Target::AnyBroker, |conn| async move {
                let version = negotiate(
                    &conn,
                    ApiKey::RemoveRaftVoter,
                    versions::REMOVE_RAFT_VOTER_MIN,
                    versions::REMOVE_RAFT_VOTER_MAX,
                )?;
                let RemoveRaftVoterResponse(response) =
                    exchange(&conn, ApiKey::RemoveRaftVoter, version, request).await?;
                answer(response.error_code, response.error_message)
            })
            .await
    }
}

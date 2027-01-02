//! Consumer group membership: the coordinator connection, the classic and
//! KIP-848 protocols, offset commit and fetch.
//!
//! Every lock in here is a `parking_lot` lock that is never held across an
//! `.await`: network calls run outside the lock and their result is applied in
//! one short critical section.

mod classic;
mod heartbeat;
mod kip848;

use std::borrow::Cow;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use ahash::AHashMap as HashMap;
use parking_lot::{Mutex, RwLock};
use tokio::sync::mpsc;
use tokio::time::Instant;
use tracing::{debug, info, warn};

pub(crate) use classic::warn_classic_protocol_deprecated;
use heartbeat::{HeartbeatCommand, HeartbeatController, PollTracker};

use crate::PartitionId;
use crate::client::GroupMembershipOperation;
use crate::consumer::config::{GroupProtocol, PartitionAssignmentStrategy};
use crate::consumer::refusal::is_refusal;
use crate::consumer::state::next_backoff;
use crate::error::{ErrorCode, KrafkaError, ProtocolErrorKind, Result};
use crate::metadata::ClusterMetadata;
use crate::network::{BrokerConnection, ConnectionPool};
use crate::protocol::{
    ApiKey, ConsumerGroupTopicPartitions, FindCoordinatorRequest, FindCoordinatorResponse,
    LeaveGroupMember, LeaveGroupRequest, LeaveGroupResponse, OffsetCommitRequest,
    OffsetCommitRequestPartition, OffsetCommitRequestTopic, OffsetCommitResponse,
    OffsetFetchRequest, OffsetFetchRequestTopic, OffsetFetchResponse, VersionedDecode,
    VersionedEncode,
    versions::{
        CONSUMER_GROUP_HEARTBEAT_MAX, CONSUMER_GROUP_HEARTBEAT_MIN, FIND_COORDINATOR_MAX,
        FIND_COORDINATOR_MIN, LEAVE_GROUP_MAX, LEAVE_GROUP_MIN, OFFSET_COMMIT_MAX,
        OFFSET_COMMIT_MIN, OFFSET_FETCH_MAX, OFFSET_FETCH_MIN,
    },
};
use crate::util::printable;

/// How many times `OffsetFetch` is re-issued while the coordinator reports that
/// a partition's committed offset is staged inside an unresolved transaction
/// (`UNSTABLE_OFFSET_COMMIT`, KIP-447).
///
/// Sized to absorb a normal transaction round trip, not a transaction that is
/// genuinely stuck. Beyond it the error is surfaced and the poll loop's
/// position initialisation, which backs off, becomes the outer loop.
const UNSTABLE_OFFSET_MAX_ATTEMPTS: u32 = 5;

/// The longest pause between joins while the coordinator is not ready.
const COORDINATOR_BACKOFF_MAX: Duration = Duration::from_secs(1);

/// Whether an error means "ask FindCoordinator again and retry".
pub(crate) fn is_coordinator_retriable(error: &KrafkaError) -> bool {
    matches!(
        error,
        KrafkaError::Broker {
            code: ErrorCode::NotCoordinator
                | ErrorCode::CoordinatorNotAvailable
                | ErrorCode::CoordinatorLoadInProgress,
            ..
        }
    )
}

/// Whether a join failed only because the coordinator cannot answer yet: it
/// moved, still loads the group's log, or is out of reach.
pub(crate) fn awaits_coordinator(error: &KrafkaError) -> bool {
    is_coordinator_retriable(error)
        || matches!(error, KrafkaError::Network(_) | KrafkaError::Timeout { .. })
}

/// Longest reason sent in `JoinGroup` or `LeaveGroup`, in bytes; the Java
/// client truncates at the same length (KIP-800).
const MAX_REASON_LEN: usize = 255;

/// The KIP-800 reason of a member that stopped polling for longer than
/// `max_poll_interval`; Java sends the same words.
pub(crate) const POLL_TIMEOUT_REASON: &str = "consumer poll timeout has expired";

/// `reason` cut to [`MAX_REASON_LEN`] bytes on a character boundary.
fn truncate_reason(reason: &str) -> String {
    let mut end = reason.len().min(MAX_REASON_LEN);
    while !reason.is_char_boundary(end) {
        end -= 1;
    }
    reason[..end].to_string()
}

/// What [`GroupProtocol::Auto`] resolves to, and why, from the coordinator's
/// negotiated `ConsumerGroupHeartbeat` version and finalized `group.version`.
///
/// Both signals are required: a broker may advertise the API while the
/// feature is off, and Kafka 3.7–3.9 offer only the v0 preview.
pub(crate) fn choose_protocol(
    heartbeat_version: Option<i16>,
    group_version: Option<i16>,
) -> (GroupProtocol, String) {
    match (heartbeat_version, group_version) {
        (None, _) => (
            GroupProtocol::Classic,
            "the coordinator does not advertise ConsumerGroupHeartbeat".to_string(),
        ),
        (Some(0), _) => (
            GroupProtocol::Classic,
            "the coordinator offers only ConsumerGroupHeartbeat v0, the pre-4.0 preview"
                .to_string(),
        ),
        (Some(_), None) => (
            GroupProtocol::Classic,
            "the cluster reports no finalized group.version".to_string(),
        ),
        (Some(_), Some(level)) if level < 1 => (
            GroupProtocol::Classic,
            format!("the cluster finalized group.version {level}"),
        ),
        (Some(version), Some(level)) => (
            GroupProtocol::Consumer,
            format!(
                "the coordinator serves ConsumerGroupHeartbeat v{version} and the cluster \
                 finalized group.version {level}"
            ),
        ),
    }
}

/// Whether `OffsetFetch` must ask the coordinator for **stable** offsets
/// (KIP-447), given the consumer's isolation level.
///
/// Only `read_committed` needs it. Asking for it under `read_uncommitted`
/// would block a consumer's startup on an unrelated producer's open
/// transaction while it is already, by configuration, willing to read
/// uncommitted data.
fn require_stable_for(isolation_level: i8) -> bool {
    isolation_level == crate::consumer::IsolationLevel::ReadCommitted.to_i8()
}

/// The first partition whose committed offset is staged inside an unresolved
/// transaction, if any.
///
/// An unnoticed `UNSTABLE_OFFSET_COMMIT` would leave the partition out of the
/// result map, and every caller reads a missing entry as "never committed" —
/// which means `auto.offset.reset`.
fn first_unstable_offset(response: &OffsetFetchResponse) -> Option<(&str, PartitionId)> {
    response.topics.iter().find_map(|topic| {
        topic
            .partitions
            .iter()
            .find(|p| p.error_code == ErrorCode::UnstableOffsetCommit)
            .map(|p| (topic.name.as_str(), p.partition_index))
    })
}

/// The partition counts a classic group's leader assigned from. Only the
/// leader knows them, so only it can notice that a topic grew.
#[derive(Debug)]
struct LeaderView {
    /// Every topic the group subscribes to; 0 for one without metadata.
    partitions: std::collections::BTreeMap<String, usize>,
    check_at: Instant,
}

/// What the coordinator answered for each partition with a committed offset
/// or an error.
pub(crate) type CommittedPositions =
    HashMap<(String, PartitionId), Result<crate::consumer::CommittedPosition>>;

/// Consumer group state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum GroupState {
    /// Not yet joined.
    #[default]
    Unjoined,
    /// Joining the group.
    Joining,
    /// Awaiting sync.
    AwaitingSync,
    /// Stable and consuming.
    Stable,
    /// Preparing to rebalance.
    PreparingRebalance,
    /// Leaving the group.
    Leaving,
    /// Dead.
    Dead,
}

/// A member's assignment: partitions per topic.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct MemberAssignment {
    pub(crate) partitions: HashMap<String, Vec<PartitionId>>,
}

impl MemberAssignment {
    pub(crate) fn empty() -> Self {
        Self::default()
    }

    pub(crate) fn add(&mut self, topic: impl Into<String>, partitions: Vec<PartitionId>) {
        self.partitions.insert(topic.into(), partitions);
    }

    #[cfg(test)]
    pub(crate) fn get(&self, topic: &str) -> Option<&[PartitionId]> {
        self.partitions.get(topic).map(|v| v.as_slice())
    }

    pub(crate) fn all_partitions(&self) -> impl Iterator<Item = (&str, PartitionId)> + '_ {
        self.partitions
            .iter()
            .flat_map(|(topic, partitions)| partitions.iter().map(move |&p| (topic.as_str(), p)))
    }
}

/// Member identity and assignment, updated together so a reader never sees a
/// generation from one join with a member id from another.
#[derive(Debug)]
struct GroupInner {
    /// Member ID assigned by the coordinator. Empty before the first join.
    member_id: String,
    /// Generation ID (-1 before the first join).
    generation_id: i32,
    state: GroupState,
    /// The assignment the coordinator last handed this member.
    assignment: MemberAssignment,
}

impl GroupInner {
    fn initial() -> Self {
        Self {
            member_id: String::new(),
            generation_id: -1,
            state: GroupState::Unjoined,
            assignment: MemberAssignment::empty(),
        }
    }
}

/// Group membership for one [`Consumer`](super::Consumer).
///
/// Drives the classic (`JoinGroup`/`SyncGroup`/`Heartbeat`) or the KIP-848
/// (`ConsumerGroupHeartbeat`) protocol, commits and fetches offsets. The
/// consumer applies what this produces — assignments, losses — on its poll
/// path; this type never touches the consumer's partition state.
pub(crate) struct GroupCoordinator {
    group_id: String,
    pool: Arc<ConnectionPool>,
    /// This member's own coordination connections: never shared with
    /// another member of this or any other group on the same handle.
    coordination_slot: crate::network::CoordinationSlot,
    metadata: Arc<ClusterMetadata>,
    session_timeout: Duration,
    heartbeat_interval: Duration,
    /// `max_poll_interval`: the rebalance timeout sent to the coordinator.
    rebalance_timeout: Duration,
    /// The group coordinator's address. Its connection is the pool's
    /// coordination connection, fetched per request so the pool's
    /// replacement rules (dead socket, KIP-368 re-authentication) apply.
    coordinator_addr: RwLock<Option<String>>,
    coordinator_id: Mutex<Option<i32>>,
    inner: Arc<RwLock<GroupInner>>,
    heartbeat: Arc<HeartbeatController>,
    /// Time since the application last polled; read by whichever heartbeat
    /// task runs.
    poll_tracker: Arc<PollTracker>,
    /// An error of the background heartbeat task that retrying cannot repair,
    /// for the next `poll()` to return.
    fatal_error: Arc<Mutex<Option<KrafkaError>>>,
    /// Set when the coordinator fenced this member or no longer knows it on a
    /// path the poll does not drive (an inline KIP-848 heartbeat): its
    /// partitions are lost.
    membership_lost: Arc<AtomicBool>,
    heartbeat_cmd_tx: Mutex<Option<mpsc::Sender<HeartbeatCommand>>>,
    /// The outcome of a `JoinGroup`/`SyncGroup` round that ran on its own
    /// task, waiting for `poll()` to apply it.
    pending_rebalance: Arc<Mutex<Option<Result<MemberAssignment>>>>,
    /// `true` while a join round runs. A `watch` so `poll()` can wait for it.
    rejoin_in_flight: tokio::sync::watch::Sender<bool>,
    /// Incremented every time a heartbeat task is started, so a task that is
    /// still shutting down can tell it has been superseded.
    heartbeat_epoch: Arc<AtomicU64>,
    /// Incremented whenever membership is torn down (leave, reset). A join
    /// round started before that discards its result.
    membership_epoch: AtomicU64,
    subscribed_topics: RwLock<Vec<String>>,
    /// After a refused join: when the next one may start, and the wait that
    /// led there.
    join_pause: Mutex<Option<(Instant, Duration)>>,
    /// What this member assigned from while it leads a classic group.
    leader_view: Mutex<Option<LeaderView>>,
    /// The topics the coordinator was last told (classic `JoinGroup`, KIP-848
    /// full heartbeat). A subscription changed while that request was in
    /// flight differs from it, and `needs_rejoin` sends it again.
    joined_topics: RwLock<Option<Vec<String>>>,
    /// A broker-side (KIP-848) subscription pattern, sent in
    /// `SubscribedTopicRegex`.
    subscribed_regex: RwLock<Option<String>>,
    /// The pattern the coordinator last accepted from this member; a full
    /// heartbeat clears it with `""` once it is no longer wanted.
    sent_regex: Mutex<Option<String>>,
    /// Advertised in JoinGroup in preference order.
    assignment_strategies: Vec<PartitionAssignmentStrategy>,
    /// The strategy the coordinator selected, latched from
    /// `JoinGroupResponse.protocol_name`. Until the first join, the first
    /// configured strategy.
    negotiated_strategy: RwLock<PartitionAssignmentStrategy>,
    group_instance_id: Option<String>,
    client_rack: Option<String>,
    isolation_level: i8,
    /// The protocol the application asked for.
    group_protocol: GroupProtocol,
    /// The protocol the member runs: set at construction for an explicit
    /// choice, at the first join for [`GroupProtocol::Auto`], and never
    /// changed afterwards.
    resolved_protocol: OnceLock<GroupProtocol>,
    /// Why the next classic `JoinGroup` is sent (KIP-800), taken by it.
    rejoin_reason: Mutex<Option<Cow<'static, str>>>,
    /// KIP-848 server-side assignor, sent with every full heartbeat.
    server_assignor: Option<String>,
    /// Partitions the consumer currently owns, reported in the JoinGroup
    /// subscription of a cooperative member.
    owned: Mutex<HashMap<String, Vec<PartitionId>>>,
    /// KIP-848 member epoch: 0 to join, -1 to leave, -2 for a static member's
    /// temporary leave.
    member_epoch: Arc<AtomicI32>,
    /// Raw KIP-848 target assignment (topic ids), kept so ids that could not
    /// be resolved yet are re-resolved after a metadata refresh.
    target_assignment: Arc<RwLock<Vec<ConsumerGroupTopicPartitions>>>,
    /// Partitions this KIP-848 member reports as owned. Advances only once the
    /// consumer has applied the assignment, so the coordinator never hands a
    /// partition on while this member still fetches it.
    owned_assignment: Arc<RwLock<Vec<ConsumerGroupTopicPartitions>>>,
    /// Topic id → name, a fallback when the metadata cache is flushed.
    topic_names_cache: Arc<RwLock<HashMap<[u8; 16], String>>>,
    /// A KIP-848 heartbeat delivered a new assignment for `poll()` to apply.
    assignment_changed: Arc<AtomicBool>,
}

impl GroupCoordinator {
    /// Create a coordinator for `group_id`.
    pub(crate) fn new(
        group_id: impl Into<String>,
        pool: Arc<ConnectionPool>,
        metadata: Arc<ClusterMetadata>,
        session_timeout: Duration,
        heartbeat_interval: Duration,
        rebalance_timeout: Duration,
    ) -> Self {
        Self {
            group_id: group_id.into(),
            coordination_slot: pool.coordination_slot(),
            pool,
            metadata,
            session_timeout,
            heartbeat_interval,
            rebalance_timeout,
            coordinator_addr: RwLock::new(None),
            coordinator_id: Mutex::new(None),
            inner: Arc::new(RwLock::new(GroupInner::initial())),
            heartbeat: Arc::new(HeartbeatController::default()),
            poll_tracker: Arc::new(PollTracker::new(rebalance_timeout)),
            fatal_error: Arc::new(Mutex::new(None)),
            membership_lost: Arc::new(AtomicBool::new(false)),
            heartbeat_cmd_tx: Mutex::new(None),
            pending_rebalance: Arc::new(Mutex::new(None)),
            rejoin_in_flight: tokio::sync::watch::Sender::new(false),
            heartbeat_epoch: Arc::new(AtomicU64::new(0)),
            membership_epoch: AtomicU64::new(0),
            subscribed_topics: RwLock::new(Vec::new()),
            join_pause: Mutex::new(None),
            leader_view: Mutex::new(None),
            joined_topics: RwLock::new(None),
            subscribed_regex: RwLock::new(None),
            sent_regex: Mutex::new(None),
            assignment_strategies: vec![PartitionAssignmentStrategy::Range],
            negotiated_strategy: RwLock::new(PartitionAssignmentStrategy::Range),
            group_instance_id: None,
            client_rack: None,
            isolation_level: 0,
            group_protocol: GroupProtocol::Auto,
            resolved_protocol: OnceLock::new(),
            rejoin_reason: Mutex::new(None),
            server_assignor: None,
            owned: Mutex::new(HashMap::new()),
            member_epoch: Arc::new(AtomicI32::new(0)),
            target_assignment: Arc::new(RwLock::new(Vec::new())),
            owned_assignment: Arc::new(RwLock::new(Vec::new())),
            topic_names_cache: Arc::new(RwLock::new(HashMap::new())),
            assignment_changed: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Set the partition assignment strategies in preference order. An empty
    /// list is ignored so the coordinator always has a protocol to offer.
    pub(crate) fn with_assignor_strategies(
        mut self,
        strategies: Vec<PartitionAssignmentStrategy>,
    ) -> Self {
        if let Some(&first) = strategies.first() {
            self.negotiated_strategy = RwLock::new(first);
            self.assignment_strategies = strategies;
        }
        self
    }

    /// Set the static group membership instance id (KIP-345).
    pub(crate) fn with_group_instance_id(mut self, id: Option<String>) -> Self {
        self.group_instance_id = id;
        self
    }

    /// Set the KIP-848 server-side assignor (`group.remote.assignor`).
    pub(crate) fn with_server_assignor(mut self, assignor: Option<String>) -> Self {
        self.server_assignor = assignor;
        self
    }

    /// Set the client rack id (KIP-392 / KIP-848 / KIP-881).
    pub(crate) fn with_client_rack(mut self, rack: Option<String>) -> Self {
        self.client_rack = rack;
        self
    }

    /// Set the transaction isolation level (0 = read_uncommitted).
    pub(crate) fn with_isolation_level(mut self, level: i8) -> Self {
        self.isolation_level = level;
        self
    }

    /// Set the group protocol. An explicit protocol is resolved at once;
    /// choosing the classic one emits the KIP-1274 deprecation warning, once
    /// per process. [`GroupProtocol::Auto`] resolves at the first join.
    pub(crate) fn with_group_protocol(mut self, protocol: GroupProtocol) -> Self {
        self.resolved_protocol = OnceLock::new();
        match protocol {
            GroupProtocol::Classic => {
                warn_classic_protocol_deprecated();
                let _ = self.resolved_protocol.set(GroupProtocol::Classic);
            }
            GroupProtocol::Consumer => {
                let _ = self.resolved_protocol.set(GroupProtocol::Consumer);
            }
            GroupProtocol::Auto => {}
        }
        self.group_protocol = protocol;
        self
    }

    /// The assignment strategy the group has settled on.
    pub(crate) fn negotiated_strategy(&self) -> PartitionAssignmentStrategy {
        *self.negotiated_strategy.read()
    }

    /// Whether the classic group runs the cooperative protocol. Always
    /// `false` under KIP-848.
    pub(crate) fn is_cooperative(&self) -> bool {
        !self.is_consumer_protocol() && self.negotiated_strategy().is_cooperative()
    }

    /// The protocol the application asked for.
    pub(crate) fn requested_protocol(&self) -> GroupProtocol {
        self.group_protocol
    }

    /// The protocol the member runs, once resolved: `Classic` or `Consumer`.
    pub(crate) fn resolved_protocol(&self) -> Option<GroupProtocol> {
        self.resolved_protocol.get().copied()
    }

    /// Whether the member runs the KIP-848 consumer group protocol. `false`
    /// while [`GroupProtocol::Auto`] has not resolved.
    pub(crate) fn is_consumer_protocol(&self) -> bool {
        self.resolved_protocol() == Some(GroupProtocol::Consumer)
    }

    /// Whether the member runs the classic protocol. `false` while
    /// [`GroupProtocol::Auto`] has not resolved.
    pub(crate) fn is_classic_protocol(&self) -> bool {
        self.resolved_protocol() == Some(GroupProtocol::Classic)
    }

    /// Resolve [`GroupProtocol::Auto`] from the coordinator connection's
    /// handshake, once for the member's life.
    pub(crate) async fn resolve_protocol(&self) -> Result<GroupProtocol> {
        if let Some(protocol) = self.resolved_protocol() {
            return Ok(protocol);
        }
        let conn = self.get_coordinator_connection().await?;
        let heartbeat = conn.negotiate_api_version(
            ApiKey::ConsumerGroupHeartbeat,
            CONSUMER_GROUP_HEARTBEAT_MAX,
            CONSUMER_GROUP_HEARTBEAT_MIN,
        );
        let group_version = conn.broker_features().finalized_level("group.version");
        let (protocol, reason) = choose_protocol(heartbeat, group_version);
        let protocol = *self.resolved_protocol.get_or_init(|| protocol);
        info!(
            group = %self.group_id,
            protocol = ?protocol,
            coordinator = %conn.address(),
            "GroupProtocol::Auto chose the {} protocol: {reason}",
            if protocol == GroupProtocol::Consumer { "consumer (KIP-848)" } else { "classic" },
        );
        debug!(
            group = %self.group_id,
            "{}",
            if protocol == GroupProtocol::Consumer {
                "partition_assignment_strategy, session_timeout and heartbeat_interval do not \
                 apply to the consumer protocol: the coordinator assigns and sets the session"
            } else {
                "group_remote_assignor does not apply to the classic protocol: the group \
                 leader assigns with partition_assignment_strategy"
            }
        );
        Ok(protocol)
    }

    // ── KIP-800 reasons ─────────────────────────────────────────────────

    /// Record why the member has to rejoin; the next classic `JoinGroup`
    /// carries it (KIP-800). A later cause replaces an earlier one.
    pub(crate) fn note_rejoin_reason(&self, reason: impl Into<Cow<'static, str>>) {
        *self.rejoin_reason.lock() = Some(reason.into());
    }

    /// The reason the next `JoinGroup` carries, consumed. A member with no
    /// recorded cause is joining for the first time or after a reset.
    pub(crate) fn take_join_reason(&self) -> String {
        let reason = self.rejoin_reason.lock().take();
        let reason = reason.unwrap_or(Cow::Borrowed(if self.inner.read().member_id.is_empty() {
            "joining the group"
        } else {
            "rejoining the group"
        }));
        truncate_reason(&reason)
    }

    pub(crate) fn group_id(&self) -> &str {
        &self.group_id
    }

    pub(crate) fn state(&self) -> GroupState {
        self.inner.read().state
    }

    pub(crate) fn member_id(&self) -> String {
        self.inner.read().member_id.clone()
    }

    /// The assignment the coordinator last handed this member.
    pub(crate) fn assignment(&self) -> MemberAssignment {
        self.inner.read().assignment.clone()
    }

    pub(crate) fn subscribed_topics(&self) -> Vec<String> {
        self.subscribed_topics.read().clone()
    }

    /// The subscription to send the coordinator now, recorded as the one it
    /// was last told.
    pub(crate) fn topics_for_join(&self) -> Vec<String> {
        let topics = self.subscribed_topics();
        *self.joined_topics.write() = Some(topics.clone());
        topics
    }

    // ── liveness ────────────────────────────────────────────────────────

    /// Record that the application polled.
    pub(crate) fn note_poll(&self) {
        self.poll_tracker.note_poll();
    }

    /// Record that the application polled at `now`.
    pub(crate) fn note_poll_at(&self, now: tokio::time::Instant) {
        self.poll_tracker.note_poll_at(now);
    }

    /// Whether the heartbeat task saw the application exceed
    /// `max_poll_interval` and left the group.
    pub(crate) fn poll_interval_exceeded(&self) -> bool {
        self.poll_tracker.exceeded()
    }

    pub(crate) fn max_poll_interval(&self) -> Duration {
        self.poll_tracker.max_poll_interval()
    }

    /// Clear an expiry after the partitions were reported lost, so the member
    /// rejoins on this poll.
    pub(crate) fn rejoin_after_expiry(&self) {
        self.poll_tracker.reset();
        self.note_rejoin_reason(POLL_TIMEOUT_REASON);
        self.member_epoch.store(0, Ordering::Release);
        self.inner.write().state = GroupState::Unjoined;
    }

    /// Read without consuming the flags needed for revocation and loss callbacks.
    pub(crate) fn delivery_interrupted(&self) -> bool {
        self.heartbeat.rebalance_pending()
            || self.poll_interval_exceeded()
            || self.membership_lost.load(Ordering::Acquire)
            || self.assignment_changed.load(Ordering::Acquire)
            // Only cooperative classic members start a join outside poll.
            // Avoid touching either join lock on the default protocol.
            || (!self.is_consumer_protocol()
                && self.assignment_strategies.iter().any(|s|s.is_cooperative())
                && (self.rejoin_in_flight() || self.pending_rebalance.lock().is_some()))
    }

    /// The membership as a health probe reports it, and whether the member
    /// can never rejoin (another process holds its instance id). Reads flags
    /// only; consumes none.
    pub(crate) fn health(&self) -> (crate::metrics::GroupHealth, bool) {
        use crate::metrics::GroupHealth;
        if self.poll_interval_exceeded() {
            return (GroupHealth::Lost, false);
        }
        let state = self.state();
        if state == GroupState::Dead {
            return (GroupHealth::Fenced, true);
        }
        if self.membership_lost.load(Ordering::Acquire) || self.heartbeat.member_invalidated() {
            return (GroupHealth::Fenced, false);
        }
        let health = match state {
            GroupState::Stable
                if self.heartbeat.rebalance_pending()
                    || self.assignment_changed.load(Ordering::Acquire) =>
            {
                GroupHealth::Rebalancing
            }
            GroupState::Stable => GroupHealth::Stable,
            GroupState::Joining | GroupState::AwaitingSync | GroupState::PreparingRebalance => {
                GroupHealth::Rebalancing
            }
            GroupState::Unjoined | GroupState::Leaving | GroupState::Dead
                if self.rejoin_in_flight() =>
            {
                GroupHealth::Rebalancing
            }
            GroupState::Unjoined | GroupState::Leaving | GroupState::Dead => GroupHealth::Unjoined,
        };
        (health, false)
    }

    pub(crate) async fn ownership_changed(&self) {
        let changed = self.heartbeat.changed.notified();
        if !self.delivery_interrupted() {
            changed.await;
        }
    }

    /// Take a non-retriable error recorded by the heartbeat task, once.
    pub(crate) fn take_fatal_error(&self) -> Option<KrafkaError> {
        self.fatal_error.lock().take()
    }

    /// Whether this member's partitions were lost since the last call: the
    /// coordinator fenced it, or no longer knows it. Resets the member's
    /// identity as its protocol requires, so the next poll rejoins.
    pub(crate) fn take_lost(&self) -> bool {
        let invalidated = self.heartbeat.take_member_invalidated();
        if invalidated {
            if self.is_consumer_protocol() {
                // KIP-848: a fenced member rejoins with the same member id at
                // epoch 0.
                self.reset_for_kip848_fencing();
            } else {
                self.reset_member_identity();
                self.note_rejoin_reason("the coordinator no longer knows this member");
                self.inner.write().state = GroupState::Unjoined;
            }
        }
        let lost = self.membership_lost.swap(false, Ordering::AcqRel);
        invalidated || lost
    }

    // ── subscription and rejoin ─────────────────────────────────────────

    /// Record the subscribed topics. A changed subscription of a member that
    /// is in the group needs a rejoin so the coordinator learns it.
    pub(crate) fn set_subscription(&self, topics: Vec<String>) {
        let mut sorted = topics;
        sorted.sort();
        let changed = {
            let mut current = self.subscribed_topics.write();
            let changed = *current != sorted;
            *current = sorted;
            changed
        };
        if changed {
            // The new topics may be allowed.
            *self.join_pause.lock() = None;
        }
        if changed && self.state() == GroupState::Stable {
            if self.is_consumer_protocol() {
                // The next poll sends a full heartbeat with the new topics.
                self.stop_heartbeat_task();
                self.inner.write().state = GroupState::PreparingRebalance;
            } else {
                self.request_rejoin("the subscription changed");
            }
        }
    }

    /// Record the broker-side subscription pattern (KIP-848). A change while
    /// the member is in the group sends a full heartbeat on the next poll.
    pub(crate) fn set_subscription_regex(&self, regex: Option<String>) {
        let changed = {
            let mut current = self.subscribed_regex.write();
            let changed = *current != regex;
            *current = regex;
            changed
        };
        if changed && self.state() == GroupState::Stable && self.is_consumer_protocol() {
            self.stop_heartbeat_task();
            self.inner.write().state = GroupState::PreparingRebalance;
        }
    }

    /// The broker-side subscription pattern, if any.
    pub(crate) fn subscribed_regex(&self) -> Option<String> {
        self.subscribed_regex.read().clone()
    }

    /// `SubscribedTopicRegex` for a join or full heartbeat at
    /// `member_epoch`: the pattern; `""` to clear one the coordinator still
    /// holds; else null. A member joining at epoch 0 holds nothing.
    pub(crate) fn regex_for_join(&self, member_epoch: i32) -> Option<String> {
        let wanted = self.subscribed_regex();
        let held = if member_epoch == 0 {
            None
        } else {
            self.sent_regex.lock().clone()
        };
        match (wanted, held) {
            (Some(pattern), _) => Some(pattern),
            (None, Some(_)) => Some(String::new()),
            (None, None) => None,
        }
    }

    /// Record that the coordinator accepted `regex` (`""` clears).
    pub(crate) fn note_regex_sent(&self, regex: Option<&str>) {
        if let Some(regex) = regex {
            *self.sent_regex.lock() = (!regex.is_empty()).then(|| regex.to_string());
        }
    }

    /// Ask for a rejoin on the next poll, keeping the heartbeat task running.
    /// `reason` travels in the `JoinGroup` (KIP-800).
    pub(crate) fn request_rejoin(&self, reason: impl Into<Cow<'static, str>>) {
        self.note_rejoin_reason(reason);
        self.inner.write().state = GroupState::PreparingRebalance;
    }

    /// Whether this member has to (re)join the group.
    pub(crate) fn needs_rejoin(&self) -> bool {
        if self.heartbeat.take_rebalance_needed() && !self.is_consumer_protocol() {
            self.request_rejoin("the coordinator started a rebalance");
        }
        if self.subscription_stale() && self.state() == GroupState::Stable {
            if self.is_consumer_protocol() {
                self.stop_heartbeat_task();
            }
            self.request_rejoin("the subscription changed during the last join");
        }
        matches!(
            self.inner.read().state,
            GroupState::Unjoined | GroupState::PreparingRebalance
        )
    }

    /// Record how a join ended. One that failed is followed by a pause of
    /// 100 ms that doubles, to 1 s while the coordinator is not ready and to
    /// 30 s when it refused the member.
    pub(crate) fn note_join(&self, error: Option<&KrafkaError>) {
        let mut pause = self.join_pause.lock();
        let previous = pause.map(|(_, wait)| wait);
        *pause = error.and_then(|error| {
            let wait = if awaits_coordinator(error) {
                let wait = next_backoff(previous).min(COORDINATOR_BACKOFF_MAX);
                // Once per outage, when the quick retries did not help.
                if wait == COORDINATOR_BACKOFF_MAX && previous != Some(wait) {
                    warn!(
                        group = self.group_id(),
                        "the group coordinator is not ready; polls keep trying to join: {error}"
                    );
                }
                wait
            } else if is_refusal(error) {
                next_backoff(previous)
            } else {
                return None;
            };
            Some((Instant::now() + wait, wait))
        });
    }

    /// When the next join may start, if a failed one is still being waited
    /// out.
    pub(crate) fn join_paused_until(&self) -> Option<Instant> {
        self.join_pause
            .lock()
            .map(|(until, _)| until)
            .filter(|until| *until > Instant::now())
    }

    /// The subscription changed while the last join was in flight: that join
    /// carried the old topics, so the coordinator must be told again.
    fn subscription_stale(&self) -> bool {
        self.joined_topics
            .read()
            .as_ref()
            .is_some_and(|joined| *joined != *self.subscribed_topics.read())
            || (self.is_consumer_protocol()
                && *self.sent_regex.lock() != *self.subscribed_regex.read())
    }

    /// Whether the poll path has membership work: a rebalance or loss the
    /// heartbeat signalled, an expired poll interval, a fatal error, and with
    /// a subscription also an unresolved protocol, a join to start, finish or
    /// apply, or a stale subscription. Reads every flag without consuming one.
    ///
    /// The clock is read only by a group leader, into `now`.
    pub(crate) fn maintenance_due(
        &self,
        has_subscription: bool,
        now: &mut Option<Instant>,
    ) -> bool {
        if self.delivery_interrupted() || self.fatal_error.lock().is_some() {
            return true;
        }
        if !has_subscription {
            return false;
        }
        let Some(protocol) = self.resolved_protocol() else {
            return true;
        };
        self.rejoin_in_flight()
            || self.pending_rebalance.lock().is_some()
            || matches!(
                self.inner.read().state,
                GroupState::Unjoined | GroupState::PreparingRebalance
            )
            || self.subscription_stale()
            || (protocol == GroupProtocol::Classic && self.subscribed_regex.read().is_some())
            || self.leader_check_due(now)
    }

    /// Whether the leader of a classic group has to compare the partition
    /// counts of the group's topics again.
    fn leader_check_due(&self, now: &mut Option<Instant>) -> bool {
        self.leader_view
            .lock()
            .as_ref()
            .is_some_and(|view| view.check_at <= *now.get_or_insert_with(Instant::now))
    }

    /// The partition count of each of `topics`, 0 for one without metadata,
    /// and when a leader that assigned from them looks again: after
    /// `metadata_max_age`, or soon while a topic is missing.
    fn view_partitions(&self, topics: impl IntoIterator<Item = String>) -> LeaderView {
        let partitions: std::collections::BTreeMap<String, usize> = topics
            .into_iter()
            .map(|topic| {
                let count = self.metadata.partition_count(&topic).unwrap_or(0);
                (topic, count)
            })
            .collect();
        let wait = if partitions.values().any(|count| *count == 0) {
            crate::metadata::DEFAULT_RETRY_BACKOFF_MAX
        } else {
            self.metadata.max_age()
        };
        LeaderView {
            partitions,
            check_at: Instant::now() + wait,
        }
    }

    /// As the leader of a stable classic group, ask for a rejoin when a topic
    /// of the group gained or lost partitions, appeared or was deleted since
    /// the last assignment. A KIP-848 coordinator does this itself.
    pub(crate) async fn check_group_partitions(&self) {
        if !self.leader_check_due(&mut None) || self.state() != GroupState::Stable {
            return;
        }
        let topics: Vec<String> = match self.leader_view.lock().as_ref() {
            Some(view) => view.partitions.keys().cloned().collect(),
            None => return,
        };
        let names: Vec<&str> = topics.iter().map(String::as_str).collect();
        let refreshed = self.metadata.refresh_for_topics(Some(&names)).await;
        let current = self.view_partitions(topics);
        let mut view = self.leader_view.lock();
        let Some(view) = view.as_mut() else {
            return;
        };
        if let Err(error) = refreshed {
            debug!(group = %self.group_id, %error, "checking the group's topics failed");
            view.check_at = Instant::now() + crate::metadata::DEFAULT_RETRY_BACKOFF_MAX;
            return;
        }
        view.check_at = current.check_at;
        if view.partitions != current.partitions {
            info!(group = %self.group_id, "the partitions of the group's topics changed; rejoining");
            view.partitions = current.partitions;
            self.request_rejoin("the partitions of a subscribed topic changed");
        }
    }

    /// Record the partitions the consumer owns, for the next JoinGroup.
    pub(crate) fn set_owned(&self, assignment: &HashMap<String, Vec<PartitionId>>) {
        *self.owned.lock() = assignment.clone();
    }

    /// Take the outcome of a finished join round, if any.
    pub(crate) fn take_pending_rebalance(&self) -> Option<Result<MemberAssignment>> {
        self.pending_rebalance.lock().take()
    }

    fn clear_pending_rebalance(&self) {
        *self.pending_rebalance.lock() = None;
    }

    /// Whether a join round is running.
    pub(crate) fn rejoin_in_flight(&self) -> bool {
        *self.rejoin_in_flight.borrow()
    }

    /// Wait until the running join round finishes, or `budget` elapses.
    ///
    /// Subscribing before the check makes this free of a lost wake-up: a
    /// round that finishes in between marks the receiver changed.
    pub(crate) async fn await_rejoin(&self, budget: Duration) {
        let mut rx = self.rejoin_in_flight.subscribe();
        if !*rx.borrow_and_update() {
            return;
        }
        let _ = tokio::time::timeout(budget, rx.changed()).await;
    }

    /// A snapshot of this member's identity, for fencing transactional offset
    /// commits. `None` before the member has joined.
    pub(crate) fn group_metadata(&self) -> Option<crate::consumer::ConsumerGroupMetadata> {
        let (member_id, generation_id) = {
            let inner = self.inner.read();
            (inner.member_id.clone(), inner.generation_id)
        };
        if member_id.is_empty() {
            return None;
        }
        let generation = if self.is_consumer_protocol() {
            self.member_epoch.load(Ordering::Acquire)
        } else {
            generation_id
        };
        Some(crate::consumer::ConsumerGroupMetadata::new(
            self.group_id.clone(),
            generation,
            member_id,
            self.group_instance_id.clone(),
        ))
    }

    // ── coordinator connection ──────────────────────────────────────────

    /// Find the group coordinator broker.
    pub(crate) async fn find_coordinator(&self) -> Result<()> {
        debug!("Finding coordinator for group '{}'", self.group_id);

        let conn = self.get_any_connection().await?;
        let request = FindCoordinatorRequest::for_group(&self.group_id);
        let fc_version = conn
            .negotiate_api_version(
                ApiKey::FindCoordinator,
                FIND_COORDINATOR_MAX,
                FIND_COORDINATOR_MIN,
            )
            .ok_or_else(|| {
                KrafkaError::protocol_kind(
                    ProtocolErrorKind::UnknownApiVersion,
                    format!(
                        "broker does not support FindCoordinator v{FIND_COORDINATOR_MIN}-v{FIND_COORDINATOR_MAX}"
                    ),
                )
            })?;
        let response = conn
            .send_request(ApiKey::FindCoordinator, fc_version, |buf| {
                request.encode_versioned(fc_version, buf)
            })
            .await?;

        let mut buf = response;
        let find_response = FindCoordinatorResponse::decode_versioned(fc_version, &mut buf)?;

        if !find_response.error_code.is_ok() {
            return Err(KrafkaError::broker(
                find_response.error_code,
                format!(
                    "Failed to find coordinator: {:?}",
                    find_response.error_message
                ),
            ));
        }

        let coordinator_addr = crate::util::broker_address(&find_response.host, find_response.port);
        let old_coordinator_id = self.coordinator_id.lock().replace(find_response.node_id);
        *self.coordinator_addr.write() = Some(coordinator_addr.clone());

        // The group's state moves with its coordinator: a classic group's
        // members and generation are loaded from `__consumer_offsets`, a
        // KIP-848 group's members and epochs from the group's log. The member
        // keeps its identity and follows; a coordinator that does not know it
        // answers UNKNOWN_MEMBER_ID or ILLEGAL_GENERATION, and that rejoins.
        if let Some(old_id) = old_coordinator_id
            && old_id != find_response.node_id
        {
            info!(
                "Group coordinator for '{}' moved from node {} to node {}",
                self.group_id, old_id, find_response.node_id
            );
        }

        info!(
            "Found coordinator for group '{}': node {} at {}",
            self.group_id, find_response.node_id, coordinator_addr
        );
        Ok(())
    }

    /// Drop the cached coordinator when the broker says it is not (or not yet)
    /// the coordinator, so the next request re-runs FindCoordinator. The old
    /// broker usually stays reachable after a coordinator move, so a liveness
    /// check alone would keep sending to it.
    fn invalidate_coordinator_on_error(&self, error_code: ErrorCode) -> bool {
        let is_coordinator_error = matches!(
            error_code,
            ErrorCode::NotCoordinator
                | ErrorCode::CoordinatorNotAvailable
                | ErrorCode::CoordinatorLoadInProgress
        );
        if is_coordinator_error {
            debug!(
                "Coordinator for group '{}' returned {:?}; re-discovering",
                self.group_id, error_code
            );
            self.drop_coordinator();
        }
        is_coordinator_error
    }

    /// Forget the coordinator so the next request re-discovers it. The node
    /// id is kept so a move to another node is logged; the member keeps its
    /// identity either way.
    fn drop_coordinator(&self) {
        *self.coordinator_addr.write() = None;
    }

    fn has_coordinator(&self) -> bool {
        self.coordinator_addr.read().is_some()
    }

    /// The pool's coordination connection to the group coordinator,
    /// discovering the coordinator first when none is known. A connection
    /// that cannot be had drops the coordinator, so the next request
    /// re-discovers it.
    async fn get_coordinator_connection(&self) -> Result<Arc<BrokerConnection>> {
        let known = self.coordinator_addr.read().clone();
        let address = match known {
            Some(address) => address,
            None => {
                self.find_coordinator().await?;
                self.coordinator_addr.read().clone().ok_or_else(|| {
                    KrafkaError::broker(ErrorCode::CoordinatorNotAvailable, "coordinator not found")
                })?
            }
        };
        self.pool
            .get_coordinator_connection(&address, &self.coordination_slot)
            .await
            .inspect_err(|_| self.drop_coordinator())
    }

    async fn get_any_connection(&self) -> Result<Arc<BrokerConnection>> {
        for broker in self.metadata.brokers() {
            if let Ok(conn) = self.pool.get_connection(broker.address()).await {
                return Ok(conn);
            }
        }
        for server in &self.metadata.bootstrap_servers() {
            if let Ok(conn) = self.pool.get_connection(server).await {
                return Ok(conn);
            }
        }
        Err(KrafkaError::unavailable("no available brokers"))
    }

    // ── heartbeat task control ──────────────────────────────────────────

    /// Ask the running heartbeat task to stop.
    pub(crate) fn stop_heartbeat_task(&self) {
        if let Some(tx) = self.heartbeat_cmd_tx.lock().take() {
            let _ = tx.try_send(HeartbeatCommand::Stop);
        }
        self.heartbeat.stop();
    }

    fn send_heartbeat_command(&self, command: HeartbeatCommand) {
        if let Some(tx) = self.heartbeat_cmd_tx.lock().as_ref() {
            let _ = tx.try_send(command);
        }
    }

    // ── offsets ─────────────────────────────────────────────────────────

    /// Commit offsets to the coordinator.
    pub(crate) async fn commit_offsets(
        &self,
        offsets: &HashMap<(String, PartitionId), crate::consumer::CommitPosition>,
    ) -> Result<()> {
        if offsets.is_empty() {
            return Ok(());
        }

        // A commit is valid whenever this member holds a generation the
        // coordinator still accepts, not only while the group is stable: the
        // commit just before a revocation is made while a rebalance is
        // already in progress. The coordinator fences a stale generation.
        let (state, generation_id, member_id) = {
            let inner = self.inner.read();
            (inner.state, inner.generation_id, inner.member_id.clone())
        };
        if state == GroupState::Dead {
            return Err(KrafkaError::illegal_state(
                "cannot commit offsets: group is dead",
            ));
        }
        let has_generation = if self.is_consumer_protocol() {
            self.member_epoch.load(Ordering::Acquire) >= 0
        } else {
            generation_id >= 0
        };
        if !has_generation {
            return Err(KrafkaError::illegal_state(format!(
                "cannot commit offsets: no valid generation (group state is {state:?})",
            )));
        }
        // No commit while a classic join round is in flight, as in Java:
        // queued behind the held JoinGroup/SyncGroup it would time out and
        // fail the round, or draw ILLEGAL_GENERATION after it.
        if !self.is_consumer_protocol() && self.rejoin_in_flight() {
            return Err(KrafkaError::broker(
                ErrorCode::RebalanceInProgress,
                format!(
                    "cannot commit offsets for group '{}': a rebalance is in progress",
                    self.group_id
                ),
            ));
        }

        let conn = self.get_coordinator_connection().await?;
        let oc_version = conn
            .negotiate_api_version(ApiKey::OffsetCommit, OFFSET_COMMIT_MAX, OFFSET_COMMIT_MIN)
            .ok_or_else(|| {
                KrafkaError::protocol_kind(
                    ProtocolErrorKind::UnknownApiVersion,
                    format!(
                        "broker does not support OffsetCommit v{OFFSET_COMMIT_MIN}-v{OFFSET_COMMIT_MAX}"
                    ),
                )
            })?;

        // From v9 the generation field carries the KIP-848 member epoch.
        let generation_id = if self.is_consumer_protocol() && oc_version >= 9 {
            self.member_epoch.load(Ordering::Acquire)
        } else {
            generation_id
        };

        // Ordered, so a commit's request and the error it reports first do
        // not depend on hash order.
        let mut topics_map: std::collections::BTreeMap<String, Vec<OffsetCommitRequestPartition>> =
            std::collections::BTreeMap::new();
        for ((topic, partition), position) in offsets {
            topics_map
                .entry(topic.clone())
                .or_default()
                .push(OffsetCommitRequestPartition {
                    partition_index: *partition,
                    committed_offset: position.offset,
                    // Persisted from v6 and read back by OffsetFetch, so the
                    // next owner can validate the position against the
                    // leader's log (KIP-320).
                    committed_leader_epoch: position.leader_epoch,
                    commit_timestamp: -1,
                    committed_metadata: position.metadata.clone(),
                });
        }
        let mut topics: Vec<OffsetCommitRequestTopic> = topics_map
            .into_iter()
            .map(|(name, mut partitions)| {
                partitions.sort_by_key(|p| p.partition_index);
                (name, partitions)
            })
            .map(|(name, partitions)| OffsetCommitRequestTopic {
                name,
                topic_id: None,
                partitions,
            })
            .collect();

        // v10+ sends topic ids; fall back to v9 if one is not cached.
        let oc_version = if oc_version >= 10 {
            let all_known = topics.iter_mut().all(|t| {
                if let Some(id) = self.metadata.topic_id_for_name(&t.name) {
                    t.topic_id = Some(id);
                    true
                } else {
                    false
                }
            });
            if all_known { oc_version } else { 9 }
        } else {
            oc_version
        };

        let request = OffsetCommitRequest {
            group_id: self.group_id.clone(),
            generation_id,
            member_id,
            group_instance_id: self.group_instance_id.clone(),
            retention_time_ms: -1,
            topics,
        };

        debug!(
            "Committing {} offsets for group '{}'",
            offsets.len(),
            self.group_id
        );

        let response = conn
            .send_request(ApiKey::OffsetCommit, oc_version, |buf| {
                request.encode_versioned(oc_version, buf)
            })
            .await?;
        let mut buf = response;
        let mut commit_response = OffsetCommitResponse::decode_versioned(oc_version, &mut buf)?;

        if oc_version >= 10 {
            for t in &mut commit_response.topics {
                if t.name.is_empty()
                    && let Some(id) = t.topic_id
                    && let Some(name) = self.metadata.topic_name_for_id(&id)
                {
                    t.name = name;
                }
            }
        }

        for topic in &commit_response.topics {
            for partition in &topic.partitions {
                if partition.error_code.is_ok() {
                    continue;
                }
                // Under KIP-848 a stale epoch is transient: the heartbeat
                // task moves the epoch forward and the commit is retried.
                if self.is_consumer_protocol()
                    && partition.error_code == ErrorCode::StaleMemberEpoch
                {
                    return Err(KrafkaError::broker(
                        partition.error_code,
                        format!(
                            "Offset commit failed for {}-{}: stale epoch, retry after heartbeat",
                            topic.name, partition.partition_index
                        ),
                    ));
                }
                if matches!(
                    partition.error_code,
                    ErrorCode::RebalanceInProgress
                        | ErrorCode::IllegalGeneration
                        | ErrorCode::UnknownMemberId
                        | ErrorCode::FencedMemberEpoch
                        | ErrorCode::StaleMemberEpoch
                ) {
                    if !self.is_consumer_protocol() {
                        self.request_rejoin(format!(
                            "an offset commit failed with {:?}",
                            partition.error_code
                        ));
                    }
                    return Err(KrafkaError::broker(
                        partition.error_code,
                        format!(
                            "Offset commit failed for {}-{}: rebalance needed",
                            topic.name, partition.partition_index
                        ),
                    ));
                }
                if matches!(
                    partition.error_code,
                    ErrorCode::NotCoordinator | ErrorCode::CoordinatorNotAvailable
                ) {
                    self.drop_coordinator();
                }
                return Err(KrafkaError::broker(
                    partition.error_code,
                    format!(
                        "Offset commit failed for {}-{}",
                        topic.name, partition.partition_index
                    ),
                ));
            }
        }

        debug!(
            "Committed {} offsets for group '{}'",
            offsets.len(),
            self.group_id
        );
        Ok(())
    }

    /// Fetch the group's committed offsets, absorbing an in-flight
    /// transactional commit.
    ///
    /// A `read_committed` consumer asks for stable offsets (KIP-447), and the
    /// coordinator answers `UNSTABLE_OFFSET_COMMIT` while a transaction that
    /// staged an offset is unresolved. That is a wait, retried here with a
    /// jittered backoff and a bounded budget.
    ///
    /// A partition the group never committed is absent; one the coordinator
    /// answered with an error carries it, so the two cannot be confused.
    pub(crate) async fn fetch_committed_offsets(
        &self,
        partitions: &HashMap<String, Vec<PartitionId>>,
    ) -> Result<CommittedPositions> {
        let backoff = crate::util::BackoffPolicy::default();
        let mut last_error = None;

        for attempt in 0..UNSTABLE_OFFSET_MAX_ATTEMPTS {
            if attempt > 0 {
                tokio::time::sleep(backoff.calculate_backoff(attempt)).await;
            }
            match self.fetch_committed_offsets_once(partitions).await {
                Err(error)
                    if matches!(
                        error,
                        KrafkaError::Broker {
                            code: ErrorCode::UnstableOffsetCommit,
                            ..
                        }
                    ) =>
                {
                    debug!(
                        group = %self.group_id,
                        attempt = attempt + 1,
                        "committed offsets are staged inside an in-flight transaction; retrying"
                    );
                    last_error = Some(error);
                }
                other => return other,
            }
        }

        Err(last_error.unwrap_or_else(|| {
            KrafkaError::broker(
                ErrorCode::UnstableOffsetCommit,
                "committed offsets did not stabilise",
            )
        }))
    }

    async fn fetch_committed_offsets_once(
        &self,
        partitions: &HashMap<String, Vec<PartitionId>>,
    ) -> Result<CommittedPositions> {
        if partitions.is_empty() {
            return Ok(HashMap::new());
        }

        let conn = self.get_coordinator_connection().await?;

        let mut topics: Vec<OffsetFetchRequestTopic> = partitions
            .iter()
            .map(|(topic, parts)| OffsetFetchRequestTopic {
                name: topic.clone(),
                topic_id: None,
                partition_indexes: parts.clone(),
            })
            .collect();

        let of_version = conn
            .negotiate_api_version(ApiKey::OffsetFetch, OFFSET_FETCH_MAX, OFFSET_FETCH_MIN)
            .ok_or_else(|| {
                KrafkaError::protocol_kind(
                    ProtocolErrorKind::UnknownApiVersion,
                    format!(
                        "broker does not support OffsetFetch v{OFFSET_FETCH_MIN}-v{OFFSET_FETCH_MAX}"
                    ),
                )
            })?;

        // v10+ sends topic ids; fall back to v9 if one is not cached.
        let of_version = if of_version >= 10 {
            let all_known = topics.iter_mut().all(|t| {
                if let Some(id) = self.metadata.topic_id_for_name(&t.name) {
                    t.topic_id = Some(id);
                    true
                } else {
                    false
                }
            });
            if all_known { of_version } else { 9 }
        } else {
            of_version
        };

        // From v9, a KIP-848 member sends its id and epoch so the broker can
        // validate them.
        let (member_id, member_epoch) = if self.is_consumer_protocol() && of_version >= 9 {
            (
                Some(self.member_id()),
                self.member_epoch.load(Ordering::Acquire),
            )
        } else {
            (None, -1)
        };

        let request = OffsetFetchRequest {
            group_id: self.group_id.clone(),
            topics: Some(topics),
            require_stable: require_stable_for(self.isolation_level),
            member_id,
            member_epoch,
        };

        let response = conn
            .send_request(ApiKey::OffsetFetch, of_version, |buf| {
                request.encode_versioned(of_version, buf)
            })
            .await?;
        let mut buf = response;
        let mut offset_response = OffsetFetchResponse::decode_versioned(of_version, &mut buf)?;

        if of_version >= 10 {
            for t in &mut offset_response.topics {
                if t.name.is_empty()
                    && let Some(id) = t.topic_id
                    && let Some(name) = self.metadata.topic_name_for_id(&id)
                {
                    t.name = name;
                }
            }
        }

        if !offset_response.error_code.is_ok() {
            if matches!(
                offset_response.error_code,
                ErrorCode::NotCoordinator | ErrorCode::CoordinatorNotAvailable
            ) {
                self.drop_coordinator();
            } else if matches!(
                offset_response.error_code,
                ErrorCode::StaleMemberEpoch
                    | ErrorCode::UnknownMemberId
                    | ErrorCode::FencedMemberEpoch
            ) && !self.is_consumer_protocol()
            {
                self.request_rejoin(format!(
                    "an offset fetch failed with {:?}",
                    offset_response.error_code
                ));
            }
            return Err(KrafkaError::broker(
                offset_response.error_code,
                format!("OffsetFetch failed for group '{}'", self.group_id),
            ));
        }

        if let Some((topic, partition)) = first_unstable_offset(&offset_response) {
            return Err(KrafkaError::broker(
                ErrorCode::UnstableOffsetCommit,
                format!(
                    "committed offset for {topic}-{partition} is staged inside an \
                     in-flight transaction; retry once it commits or aborts"
                ),
            ));
        }

        let mut result = HashMap::new();
        for topic in &offset_response.topics {
            for partition in &topic.partitions {
                let index = partition.partition_index;
                let position = if !partition.error_code.is_ok() {
                    Err(KrafkaError::broker(
                        partition.error_code,
                        format!("OffsetFetch refused for {}-{index}", topic.name),
                    ))
                } else if partition.committed_offset >= 0 {
                    Ok(crate::consumer::CommittedPosition {
                        offset: partition.committed_offset,
                        leader_epoch: partition.committed_leader_epoch,
                    })
                } else {
                    continue;
                };
                result.insert((topic.name.clone(), index), position);
            }
        }
        Ok(result)
    }

    // ── leaving ─────────────────────────────────────────────────────────

    /// Leave the group the default way: see [`leave_group_with`](Self::leave_group_with).
    pub(crate) async fn leave_group(&self, reason: &'static str) -> Result<()> {
        self.leave_group_with(GroupMembershipOperation::Default, reason)
            .await
    }

    /// Stop being a member, telling the coordinator as `operation` says
    /// (KIP-1092).
    ///
    /// By default a static member (KIP-345) of the classic protocol sends no
    /// LeaveGroup: the coordinator keeps its assignment for the session
    /// timeout so a restart reclaims it. Under KIP-848 a static member leaves
    /// with epoch -2, which keeps the reservation in the same way.
    /// `LeaveGroup` makes every member leave (classic `LeaveGroup`, KIP-848
    /// epoch -1); `RemainInGroup` sends nothing. A classic `LeaveGroup`
    /// carries `reason` (KIP-800).
    pub(crate) async fn leave_group_with(
        &self,
        operation: GroupMembershipOperation,
        reason: &'static str,
    ) -> Result<()> {
        self.membership_epoch.fetch_add(1, Ordering::AcqRel);
        self.clear_pending_rebalance();

        let state = self.state();
        if state == GroupState::Unjoined || state == GroupState::Dead {
            self.stop_heartbeat_task();
            return Ok(());
        }

        let is_static = self.group_instance_id.is_some();
        if operation == GroupMembershipOperation::RemainInGroup {
            debug!(
                "Remaining in group '{}' on close; the session will lapse",
                self.group_id
            );
            self.stop_heartbeat_task();
            self.reset_for_static_leave();
            return Ok(());
        }

        if self.is_consumer_protocol() {
            self.stop_heartbeat_task();
            let leave_epoch = if is_static && operation == GroupMembershipOperation::Default {
                -2
            } else {
                -1
            };
            return self.leave_group_consumer(leave_epoch).await;
        }

        if is_static && operation == GroupMembershipOperation::Default {
            debug!(
                "Skipping LeaveGroup for static member of group '{}' (instance id {:?})",
                self.group_id, self.group_instance_id
            );
            self.stop_heartbeat_task();
            self.reset_for_static_leave();
            return Ok(());
        }

        let conn = match self.get_coordinator_connection().await {
            Ok(c) => c,
            Err(_) => {
                self.stop_heartbeat_task();
                self.reset();
                return Ok(());
            }
        };

        let member_id = {
            let mut inner = self.inner.write();
            inner.state = GroupState::Leaving;
            inner.member_id.clone()
        };

        // v3+ uses only the `members` array.
        let request = LeaveGroupRequest {
            group_id: self.group_id.clone(),
            member_id: String::new(),
            members: vec![LeaveGroupMember {
                member_id: member_id.clone(),
                group_instance_id: self.group_instance_id.clone(),
                reason: Some(truncate_reason(reason)),
            }],
        };

        debug!(
            "Leaving group '{}', member_id='{}'",
            self.group_id,
            printable(&member_id)
        );

        if let Some(lg_version) =
            conn.negotiate_api_version(ApiKey::LeaveGroup, LEAVE_GROUP_MAX, LEAVE_GROUP_MIN)
        {
            let result = tokio::time::timeout(
                Duration::from_secs(5),
                conn.send_request(ApiKey::LeaveGroup, lg_version, |buf| {
                    request.encode_versioned(lg_version, buf)
                }),
            )
            .await;
            match result {
                Ok(Ok(response_bytes)) => {
                    let mut buf = response_bytes;
                    match LeaveGroupResponse::decode_versioned(lg_version, &mut buf) {
                        Ok(r) if r.error_code.is_ok() => {
                            for member in &r.members {
                                if !member.error_code.is_ok() {
                                    warn!(
                                        "LeaveGroup per-member error for '{}' (member '{}'): {:?}",
                                        self.group_id,
                                        printable(&member.member_id),
                                        member.error_code
                                    );
                                }
                            }
                            info!("Left group '{}'", self.group_id);
                        }
                        Ok(r) => warn!(
                            "LeaveGroup error for '{}': {:?}",
                            self.group_id, r.error_code
                        ),
                        Err(e) => warn!(
                            "Failed to decode LeaveGroup response for '{}': {}",
                            self.group_id, e
                        ),
                    }
                }
                Ok(Err(e)) => warn!(
                    "Failed to send LeaveGroup request for '{}': {}",
                    self.group_id, e
                ),
                Err(_) => warn!("LeaveGroup request timed out for '{}'", self.group_id),
            }
        } else {
            warn!(
                "Broker does not support LeaveGroup v{LEAVE_GROUP_MIN}-v{LEAVE_GROUP_MAX}; \
                 the session will lapse instead"
            );
        }

        self.stop_heartbeat_task();
        self.reset();
        Ok(())
    }

    /// Forget the membership: identity, assignment, coordinator.
    fn reset(&self) {
        self.clear_pending_rebalance();
        self.reset_member_identity();
        {
            let mut inner = self.inner.write();
            inner.state = GroupState::Unjoined;
            inner.assignment = MemberAssignment::empty();
        }
        self.owned.lock().clear();
        self.target_assignment.write().clear();
        self.owned_assignment.write().clear();
        self.topic_names_cache.write().clear();
        self.drop_coordinator();
        *self.coordinator_id.lock() = None;
    }

    /// Reset after a static member stopped without leaving. Keeps the member
    /// id: the coordinator matches a returning static member by instance id
    /// and member id, and an empty member id against a live registration is
    /// rejected with `UNRELEASED_INSTANCE_ID`.
    fn reset_for_static_leave(&self) {
        self.clear_pending_rebalance();
        {
            let mut inner = self.inner.write();
            inner.generation_id = -1;
            inner.state = GroupState::Unjoined;
            inner.assignment = MemberAssignment::empty();
        }
        self.owned.lock().clear();
        self.target_assignment.write().clear();
        self.owned_assignment.write().clear();
        self.topic_names_cache.write().clear();
        self.drop_coordinator();
        *self.coordinator_id.lock() = None;
    }

    /// Reset after KIP-848 fencing. Keeps the member id — a fenced member
    /// "rejoins with the same member id and epoch 0" — and drops the
    /// assignment the coordinator has taken back.
    fn reset_for_kip848_fencing(&self) {
        self.clear_pending_rebalance();
        self.member_epoch.store(0, Ordering::Release);
        {
            let mut inner = self.inner.write();
            inner.generation_id = -1;
            inner.state = GroupState::Unjoined;
            inner.assignment = MemberAssignment::empty();
        }
        self.target_assignment.write().clear();
        self.owned_assignment.write().clear();
        self.topic_names_cache.write().clear();
    }

    /// Clear member id and generation so the next join registers afresh.
    fn reset_member_identity(&self) {
        {
            let mut inner = self.inner.write();
            inner.member_id.clear();
            inner.generation_id = -1;
        }
        self.member_epoch.store(0, Ordering::Release);
    }
}

impl std::fmt::Debug for GroupCoordinator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GroupCoordinator")
            .field("group_id", &self.group_id)
            .field("session_timeout", &self.session_timeout)
            .field("heartbeat_interval", &self.heartbeat_interval)
            .finish()
    }
}

#[cfg(test)]
mod tests;

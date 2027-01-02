//! Mutable cluster state behind the fake broker.
//!
//! Everything a test can manipulate — brokers, topic leadership, group and
//! transaction coordinators, committed offsets, the in-memory logs — lives
//! here behind a single lock. Handlers take that lock for the duration of one
//! request, which is what makes request handling serialisable and the
//! resulting behaviour reproducible.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

use bytes::Bytes;

use super::wire;
use crate::error::ErrorCode;
use crate::protocol::{AclOperation, AclOperations, ApiKey};

/// Batches a partition leader remembers per producer for de-duplication,
/// matching Kafka's `ProducerStateEntry.NUM_BATCHES_TO_RETAIN`.
pub(crate) const PRODUCER_STATE_BATCHES: usize = 5;

/// A broker in the fake cluster's metadata.
#[derive(Debug, Clone)]
pub struct BrokerNode {
    /// Broker ID as advertised in Metadata responses.
    pub node_id: i32,
    /// Advertised host.
    pub host: String,
    /// Advertised port.
    pub port: i32,
    /// Advertised rack, if any.
    pub rack: Option<String>,
    /// Whether the broker is presented as reachable.
    ///
    /// A broker marked down is still listed in Metadata (real Kafka keeps
    /// listing brokers it has lost contact with) but is never chosen as a
    /// leader or coordinator by the cluster-manipulation helpers.
    pub online: bool,
}

/// One partition's log and leadership.
#[derive(Debug, Clone)]
pub struct PartitionState {
    /// Broker ID currently leading this partition.
    pub leader: i32,
    /// Current leader epoch, bumped on every leadership change.
    pub leader_epoch: i32,
    /// Replica set.
    pub replicas: Vec<i32>,
    /// In-sync replica set.
    pub isr: Vec<i32>,
    /// Stored record batches, already stamped with their broker-assigned
    /// base offsets.
    pub log: Vec<Bytes>,
    /// Offset of the first record still retained.
    pub log_start_offset: i64,
    /// Offset that the next appended record will receive. Because the fake
    /// broker acknowledges writes immediately, this doubles as the high
    /// watermark.
    pub next_offset: i64,
    /// First offset each producer with an open transaction wrote here, keyed
    /// by producer ID.
    ///
    /// The smallest of them pins the last stable offset: a `read_committed`
    /// consumer must not see past it until that transaction completes.
    pub open_transactions: HashMap<i64, i64>,
    /// Producer state the leader keeps for idempotence (KIP-98), keyed by
    /// producer ID: the epoch and the last five appended batches.
    ///
    /// It lives on the partition, so it moves with leadership the way a
    /// replicated producer snapshot does.
    pub producers: HashMap<i64, ProducerEntry>,
    /// Completed-but-aborted transactions, as
    /// `(producer_id, first_offset, marker_offset)`.
    ///
    /// The first two are what a `read_committed` fetch reports; the client
    /// uses them, together with the abort control batch, to drop the data
    /// records — so a broker that omits them makes aborted records look
    /// committed.
    ///
    /// `marker_offset` is bookkeeping. A fetch must report only the aborted
    /// transactions that **overlap the range it returns**: the client activates
    /// an entry as soon as it scans a batch at or past its `first_offset`, so
    /// an entry left over from an older, already-consumed transaction would
    /// mark its producer aborted again and silently filter that producer's
    /// *committed* batches later in the log.
    pub aborted_transactions: Vec<(i64, i64, i64)>,
    /// Every leader epoch still in the log and the offset it started at,
    /// oldest first, as a leader's epoch cache records them. The last entry
    /// is the current epoch.
    pub epoch_history: Vec<(i32, i64)>,
    /// A reassignment the controller accepted and has not completed.
    pub reassignment: Option<ReassignmentState>,
    /// The follower the leader sends consumers to (KIP-392).
    pub preferred_read_replica: Option<i32>,
}

impl PartitionState {
    pub(crate) fn new(leader: i32) -> Self {
        Self {
            leader,
            leader_epoch: 0,
            replicas: vec![leader],
            isr: vec![leader],
            log: Vec::new(),
            log_start_offset: 0,
            next_offset: 0,
            open_transactions: HashMap::new(),
            producers: HashMap::new(),
            aborted_transactions: Vec::new(),
            epoch_history: vec![(0, 0)],
            reassignment: None,
            preferred_read_replica: None,
        }
    }

    /// Start the next leader epoch at the log end, as an elected leader
    /// does. An earlier epoch that starts at the same offset held no records
    /// and is dropped from the history, as Kafka's epoch cache drops it.
    pub(crate) fn bump_epoch(&mut self) {
        self.leader_epoch += 1;
        let (epoch, start) = (self.leader_epoch, self.next_offset);
        self.epoch_history.retain(|&(e, s)| e < epoch && s < start);
        self.epoch_history.push((epoch, start));
    }

    /// Where `requested` ends in this log, as `(epoch, end_offset)`, following
    /// Kafka's `LeaderEpochFileCache.endOffsetFor`.
    ///
    /// The current epoch ends at the log end. An older epoch ends where the
    /// next recorded epoch starts, and the epoch reported is the largest one
    /// at or below the request. An epoch older than every recorded one ends
    /// where the first starts. An epoch newer than the current one, or a
    /// negative one, is undefined: `(-1, -1)`.
    pub(crate) fn end_offset_for(&self, requested: i32) -> (i32, i64) {
        if requested < 0 {
            return (-1, -1);
        }
        if self
            .epoch_history
            .last()
            .is_some_and(|&(e, _)| e == requested)
        {
            return (requested, self.next_offset);
        }
        let Some(&(_, higher_start)) = self.epoch_history.iter().find(|&&(e, _)| e > requested)
        else {
            return (-1, -1);
        };
        match self
            .epoch_history
            .iter()
            .rev()
            .find(|&&(e, _)| e <= requested)
        {
            Some(&(floor, _)) => (floor, higher_start),
            None => (requested, higher_start),
        }
    }

    /// Cut the log back to `offset`, as an unclean leader election leaves it,
    /// and start a new leader epoch there. Returns the new log end.
    ///
    /// Whole batches are kept: a batch spanning `offset` is dropped with
    /// everything after it. Epochs, producer state, open and aborted
    /// transactions past the new end go too.
    pub(crate) fn truncate(&mut self, offset: i64) -> i64 {
        let mut end = offset.clamp(self.log_start_offset, self.next_offset);
        for batch in &self.log {
            let base = wire::batch_base_offset(batch).unwrap_or(0);
            let count = wire::batch_record_count(batch).unwrap_or(0);
            if base < end && base + count > end {
                end = base;
            }
        }
        self.log.retain(|batch| {
            let base = wire::batch_base_offset(batch).unwrap_or(0);
            base + wire::batch_record_count(batch).unwrap_or(0) <= end
        });
        self.next_offset = end;
        self.log_start_offset = self.log_start_offset.min(end);
        self.epoch_history.retain(|&(_, start)| start < end);
        self.open_transactions.retain(|_, first| *first < end);
        self.aborted_transactions
            .retain(|&(_, _, marker)| marker < end);
        for entry in self.producers.values_mut() {
            entry.batches.retain(|b| b.base_offset < end);
        }
        self.bump_epoch();
        end
    }

    /// Make `node_id` the leader, bump the leader epoch and keep it in the
    /// replica and in-sync sets.
    pub(crate) fn move_leader(&mut self, node_id: i32) {
        self.leader = node_id;
        self.bump_epoch();
        if !self.replicas.contains(&node_id) {
            self.replicas.push(node_id);
        }
        if !self.isr.contains(&node_id) {
            self.isr.push(node_id);
        }
    }

    /// The last stable offset: the first offset a `read_committed` consumer
    /// may not read past.
    ///
    /// Derived rather than stored, so it cannot drift out of step with the
    /// open transactions it describes. With no transaction open it is the high
    /// watermark; otherwise it is the first offset of the oldest open one.
    pub(crate) fn last_stable_offset(&self) -> i64 {
        self.open_transactions
            .values()
            .copied()
            .min()
            .unwrap_or(self.next_offset)
    }

    /// Decide what the leader does with an idempotent or transactional batch,
    /// applying the broker's producer-state rules (`ProducerAppendInfo`).
    ///
    /// - An unknown producer is accepted at any sequence (KIP-360), unless
    ///   `pre_kip360` is set, which models a broker older than 2.5: a non-zero
    ///   first sequence is then `UNKNOWN_PRODUCER_ID`.
    /// - An epoch below the stored one is `INVALID_PRODUCER_EPOCH`; a higher
    ///   one must restart at sequence 0.
    /// - At the stored epoch, a batch matching one of the last five is a
    ///   duplicate, answered with the offset it was first written at; any other
    ///   batch must continue the sequence or it is
    ///   `OUT_OF_ORDER_SEQUENCE_NUMBER`.
    pub(crate) fn check_sequence(
        &self,
        producer_id: i64,
        producer_epoch: i16,
        first_sequence: i32,
        record_count: i32,
        pre_kip360: bool,
    ) -> SequenceCheck {
        let last_sequence = last_sequence(first_sequence, record_count);
        let Some(entry) = self.producers.get(&producer_id) else {
            return if pre_kip360 && first_sequence != 0 {
                SequenceCheck::Reject(ErrorCode::UnknownProducerId)
            } else {
                SequenceCheck::Append
            };
        };
        if producer_epoch < entry.epoch {
            return SequenceCheck::Reject(ErrorCode::InvalidProducerEpoch);
        }
        if producer_epoch > entry.epoch {
            return if first_sequence == 0 {
                SequenceCheck::Append
            } else {
                SequenceCheck::Reject(ErrorCode::OutOfOrderSequenceNumber)
            };
        }
        if let Some(duplicate) = entry
            .batches
            .iter()
            .find(|b| b.first_sequence == first_sequence && b.last_sequence == last_sequence)
        {
            return SequenceCheck::Duplicate(duplicate.base_offset);
        }
        let in_sequence = match entry.batches.back() {
            Some(last) => next_sequence(last.last_sequence) == first_sequence,
            None => first_sequence == 0,
        };
        if in_sequence {
            SequenceCheck::Append
        } else {
            SequenceCheck::Reject(ErrorCode::OutOfOrderSequenceNumber)
        }
    }

    /// Remember an appended batch in its producer's entry, keeping the last
    /// [`PRODUCER_STATE_BATCHES`]. A new epoch starts a fresh entry.
    pub(crate) fn record_batch(
        &mut self,
        producer_id: i64,
        producer_epoch: i16,
        first_sequence: i32,
        record_count: i32,
        base_offset: i64,
    ) {
        let entry = self.producers.entry(producer_id).or_insert(ProducerEntry {
            epoch: producer_epoch,
            batches: VecDeque::new(),
            coordinator_epoch: -1,
        });
        if entry.epoch != producer_epoch {
            entry.epoch = producer_epoch;
            entry.batches.clear();
        }
        entry.batches.push_back(BatchMetadata {
            first_sequence,
            last_sequence: last_sequence(first_sequence, record_count),
            base_offset,
        });
        while entry.batches.len() > PRODUCER_STATE_BATCHES {
            entry.batches.pop_front();
        }
    }

    /// Write a transaction marker for `producer_id` and settle its open
    /// transaction here, returning the marker's offset.
    ///
    /// A marker at a higher epoch moves the producer's entry to that epoch, as
    /// a control batch does on a real leader, so the fenced epoch's writes are
    /// rejected from then on.
    pub(crate) fn append_marker(
        &mut self,
        committed: bool,
        producer_id: i64,
        producer_epoch: i16,
    ) -> i64 {
        self.append_marker_at(
            committed,
            producer_id,
            producer_epoch,
            TXN_COORDINATOR_EPOCH,
        )
    }

    /// [`append_marker`](Self::append_marker) for a marker sent with
    /// `coordinator_epoch`, which the producer's entry then remembers.
    pub(crate) fn append_marker_at(
        &mut self,
        committed: bool,
        producer_id: i64,
        producer_epoch: i16,
        coordinator_epoch: i32,
    ) -> i64 {
        let marker = wire::control_batch(committed, producer_id, producer_epoch);
        let marker_offset = self.append(&marker);
        let first_offset = self.open_transactions.remove(&producer_id);
        if !committed && let Some(first) = first_offset {
            self.aborted_transactions
                .push((producer_id, first, marker_offset));
        }
        let entry = self.producers.entry(producer_id).or_insert(ProducerEntry {
            epoch: producer_epoch,
            batches: VecDeque::new(),
            coordinator_epoch,
        });
        if producer_epoch > entry.epoch {
            entry.epoch = producer_epoch;
            entry.batches.clear();
        }
        entry.coordinator_epoch = coordinator_epoch;
        marker_offset
    }

    /// Append a producer's record batch, stamping it with the offset it was
    /// assigned, and return that base offset.
    pub(crate) fn append(&mut self, batch: &Bytes) -> i64 {
        let base_offset = self.next_offset;
        let count = wire::batch_record_count(batch).unwrap_or(0);
        self.log
            .push(wire::stamp_batch(batch, base_offset, self.leader_epoch));
        self.next_offset += count;
        base_offset
    }

    /// The append time of the stored batch that starts at `base_offset`, or
    /// `-1`.
    pub(crate) fn append_time_at(&self, base_offset: i64) -> i64 {
        self.log
            .iter()
            .find(|batch| wire::batch_base_offset(batch) == Some(base_offset))
            .map_or(-1, |batch| wire::batch_append_time(batch))
    }

    /// Concatenate every stored batch whose base offset is at or after
    /// `fetch_offset`.
    ///
    /// Batches are returned whole: a fetch landing in the middle of a batch
    /// gets the entire batch, exactly as a real broker does, leaving the
    /// client to discard the records below its requested offset.
    pub(crate) fn read_from(&self, fetch_offset: i64) -> Bytes {
        self.read_range(fetch_offset, i64::MAX)
    }

    /// As [`read_from`](Self::read_from), but stopping before `limit`.
    ///
    /// A `read_committed` fetch passes the last stable offset as `limit`: a
    /// batch belonging to a transaction that has not completed must not be
    /// returned at all, or the consumer could surface records that a later
    /// abort retracts.
    ///
    /// Whole batches only, as a real broker does — a batch straddling `limit`
    /// is withheld, since half of it is uncommitted.
    pub(crate) fn read_range(&self, fetch_offset: i64, limit: i64) -> Bytes {
        let mut out = Vec::new();
        for batch in &self.log {
            let base = wire::batch_base_offset(batch).unwrap_or(0);
            let count = wire::batch_record_count(batch).unwrap_or(0);
            if base + count > fetch_offset && base + count <= limit {
                out.extend_from_slice(batch);
            }
        }
        Bytes::from(out)
    }

    /// Aborted transactions overlapping `[fetch_offset, ..)`, as the
    /// `(producer_id, first_offset)` pairs a fetch response carries.
    ///
    /// An entry whose abort marker is already below `fetch_offset` describes a
    /// transaction this consumer has read past; reporting it would re-activate
    /// its producer and filter that producer's later committed batches.
    pub(crate) fn aborted_transactions_from(&self, fetch_offset: i64) -> Vec<(i64, i64)> {
        self.aborted_transactions
            .iter()
            .filter(|(_, _, marker_offset)| *marker_offset >= fetch_offset)
            .map(|(producer_id, first_offset, _)| (*producer_id, *first_offset))
            .collect()
    }
}

/// The last sequence of a batch, wrapping the way Kafka's sequences do.
fn last_sequence(first_sequence: i32, record_count: i32) -> i32 {
    let delta = record_count.max(1) - 1;
    if first_sequence > i32::MAX - delta {
        delta - (i32::MAX - first_sequence) - 1
    } else {
        first_sequence + delta
    }
}

/// The sequence that must follow `last_sequence`.
fn next_sequence(last_sequence: i32) -> i32 {
    if last_sequence == i32::MAX {
        0
    } else {
        last_sequence + 1
    }
}

/// The coordinator epoch the fake's transaction coordinator writes markers
/// with. Its coordinators never fail over, so the epoch never moves.
pub(crate) const TXN_COORDINATOR_EPOCH: i32 = 0;

/// What a partition leader knows about one producer ID.
#[derive(Debug, Clone, Default)]
pub struct ProducerEntry {
    /// Epoch of the producer's latest write or transaction marker here.
    pub epoch: i16,
    /// The last appended batches at that epoch, oldest first, at most five.
    pub batches: VecDeque<BatchMetadata>,
    /// Coordinator epoch of the last transaction marker written here, or
    /// `-1` before the first.
    pub coordinator_epoch: i32,
}

/// A partition reassignment the controller accepted and has not completed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ReassignmentState {
    /// The replica set the reassignment moves to.
    pub target: Vec<i32>,
    /// Replicas in the target that are not current replicas.
    pub adding: Vec<i32>,
    /// Current replicas that are not in the target.
    pub removing: Vec<i32>,
}

/// One ACL binding, with Kafka's numeric codes for its enums.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct AclEntry {
    /// Resource type (`2` topic, `3` group, `4` cluster, ...).
    pub resource_type: i8,
    /// Resource name, or a prefix for a prefixed pattern.
    pub resource_name: String,
    /// Pattern type (`3` literal, `4` prefixed).
    pub pattern_type: i8,
    /// Principal, as `Type:name`.
    pub principal: String,
    /// Host, or `*`.
    pub host: String,
    /// Operation (`2` all, `3` read, `4` write, ...).
    pub operation: i8,
    /// Permission (`2` deny, `3` allow).
    pub permission_type: i8,
}

/// A client-quota entity: `(entity type, name)` pairs sorted by type, a
/// `None` name standing for the default entity of that type.
pub type QuotaEntity = Vec<(String, Option<String>)>;

/// A delegation token the fake broker issued.
///
/// `Debug` shows the token ID, owner and timestamps but never the HMAC.
#[derive(Clone)]
#[non_exhaustive]
pub struct FakeDelegationToken {
    /// Token ID.
    pub token_id: String,
    /// The HMAC that names the token in renew and expire requests.
    pub hmac: Bytes,
    /// Owner principal, as `Type:name`.
    pub owner: String,
    /// The principal that requested the token.
    pub requester: String,
    /// Principals allowed to renew it, as `Type:name`.
    pub renewers: Vec<String>,
    /// Issue time, in milliseconds since the epoch.
    pub issue_timestamp_ms: i64,
    /// Expiry time, in milliseconds since the epoch.
    pub expiry_timestamp_ms: i64,
    /// The latest the token can be renewed to.
    pub max_timestamp_ms: i64,
}

impl std::fmt::Debug for FakeDelegationToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FakeDelegationToken")
            .field("token_id", &self.token_id)
            .field("hmac", &"<redacted>")
            .field("owner", &self.owner)
            .field("requester", &self.requester)
            .field("renewers", &self.renewers)
            .field("issue_timestamp_ms", &self.issue_timestamp_ms)
            .field("expiry_timestamp_ms", &self.expiry_timestamp_ms)
            .field("max_timestamp_ms", &self.max_timestamp_ms)
            .finish()
    }
}

/// One appended batch, as remembered for de-duplication.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchMetadata {
    /// First sequence number in the batch.
    pub first_sequence: i32,
    /// Last sequence number in the batch.
    pub last_sequence: i32,
    /// Offset the batch was written at.
    pub base_offset: i64,
}

/// The leader's verdict on one producer batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SequenceCheck {
    /// Write it.
    Append,
    /// Already written at this offset; acknowledge without writing.
    Duplicate(i64),
    /// Refuse it with this error.
    Reject(ErrorCode),
}

/// A topic and its partitions.
#[derive(Debug, Clone)]
pub struct TopicState {
    /// Topic UUID. Only surfaced on API versions that carry it.
    pub topic_id: [u8; 16],
    /// Partitions, indexed by partition number.
    pub partitions: Vec<PartitionState>,
    /// Topic config overrides; unset keys take their defaults.
    pub configs: BTreeMap<String, String>,
    /// The client's operations on the topic, reported and enforced; `None`
    /// reports none and allows all.
    pub authorized_operations: Option<AclOperations>,
}

impl TopicState {
    /// Every operation a Kafka topic supports, which a broker without an
    /// authorizer reports.
    pub const ALL_OPERATIONS: [AclOperation; 8] = [
        AclOperation::Read,
        AclOperation::Write,
        AclOperation::Create,
        AclOperation::Delete,
        AclOperation::Alter,
        AclOperation::Describe,
        AclOperation::DescribeConfigs,
        AclOperation::AlterConfigs,
    ];

    /// Whether the client may describe the topic.
    pub(crate) fn describable(&self) -> bool {
        self.allows(AclOperation::Describe)
    }

    /// Whether the client may perform `operation` on the topic.
    pub(crate) fn allows(&self, operation: AclOperation) -> bool {
        self.authorized_operations
            .is_none_or(|ops| ops.contains(operation))
    }

    /// Whether the broker stamps appended batches with its own clock.
    pub(crate) fn stamps_append_time(&self) -> bool {
        self.configs
            .get("message.timestamp.type")
            .is_some_and(|v| v == "LogAppendTime")
    }

    /// The topic's `max.message.bytes`, or Kafka's default.
    pub(crate) fn max_message_bytes(&self) -> usize {
        self.configs
            .get("max.message.bytes")
            .and_then(|v| v.parse().ok())
            .unwrap_or(1_048_588)
    }
}

/// One transactional producer, as the transaction coordinator sees it.
///
/// Keyed by transactional ID rather than producer ID, because that is the
/// identity Kafka fences on: re-running `InitProducerId` for a known
/// transactional ID returns the **same** producer ID with a **higher** epoch,
/// which is what makes a zombie producer's writes rejected (KIP-360).
#[derive(Debug, Clone, Default)]
pub struct BrokerTransaction {
    /// Producer ID assigned to this transactional ID, stable across
    /// re-initialisation.
    pub producer_id: i64,
    /// Current epoch. Bumped by every `InitProducerId`, by fencing an open
    /// transaction, and by every `EndTxn` v5+ (KIP-890).
    pub producer_epoch: i16,
    /// The epoch before the last bump, or `-1`. Lets the coordinator answer a
    /// retried `InitProducerId` or `EndTxn` whose first attempt already
    /// bumped the epoch, instead of fencing the producer that sent it.
    pub last_producer_epoch: i16,
    /// Where the transaction is in the coordinator's state machine.
    pub status: TxnStatus,
    /// Transaction timeout the producer registered, in milliseconds.
    pub transaction_timeout_ms: i32,
    /// Partitions this transaction has written to.
    ///
    /// Under TV1 the client registers them with `AddPartitionsToTxn`; under
    /// TV2 (KIP-890) the `Produce` request carries the transactional ID and
    /// the coordinator infers them. Both routes land here, which is what lets
    /// one commit path serve both protocols.
    pub partitions: Vec<(String, i32)>,
    /// Offsets staged by `TxnOffsetCommit`, keyed by group ID.
    ///
    /// Held back until commit: an aborted transaction must leave the group's
    /// committed offsets exactly as it found them, which is the half of
    /// exactly-once that a produce-only test never reaches.
    pub staged_offsets: HashMap<String, HashMap<(String, i32), CommittedOffset>>,
    /// When the current or last transaction started, on Tokio's clock.
    pub started: Option<tokio::time::Instant>,
}

impl BrokerTransaction {
    /// Whether a transaction is open: records or offsets were added and it has
    /// not been ended.
    pub fn is_open(&self) -> bool {
        self.status == TxnStatus::Ongoing
    }

    /// Bump the epoch, remembering the previous one for retry detection.
    pub(crate) fn bump_epoch(&mut self) {
        self.last_producer_epoch = self.producer_epoch;
        self.producer_epoch = self.producer_epoch.saturating_add(1);
    }

    /// Mark the transaction ongoing, as the first partition or group added to
    /// it does.
    pub(crate) fn begin(&mut self) {
        if !matches!(
            self.status,
            TxnStatus::PrepareCommit | TxnStatus::PrepareAbort | TxnStatus::Ongoing
        ) {
            self.status = TxnStatus::Ongoing;
            self.started = Some(tokio::time::Instant::now());
        }
    }
}

/// The transaction coordinator's state for one transactional ID, named as
/// Kafka names it.
///
/// `PrepareCommit` and `PrepareAbort` last only while markers are held back
/// (see [`ClusterState::hold_transaction_markers`]); otherwise the markers are
/// written within the request that ends the transaction, and it moves straight
/// to the matching `Complete*` state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum TxnStatus {
    /// No transaction has started since the producer ID was assigned.
    #[default]
    Empty,
    /// A partition or group was added; the transaction is open.
    Ongoing,
    /// `EndTxn(commit)` accepted; commit markers not yet written.
    PrepareCommit,
    /// `EndTxn(abort)` accepted, or the coordinator fenced or timed out the
    /// transaction; abort markers not yet written.
    PrepareAbort,
    /// Commit markers written.
    CompleteCommit,
    /// Abort markers written.
    CompleteAbort,
}

impl TxnStatus {
    /// The name Kafka puts on the wire.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Empty => "Empty",
            Self::Ongoing => "Ongoing",
            Self::PrepareCommit => "PrepareCommit",
            Self::PrepareAbort => "PrepareAbort",
            Self::CompleteCommit => "CompleteCommit",
            Self::CompleteAbort => "CompleteAbort",
        }
    }
}

/// A member of a consumer group.
#[derive(Debug, Clone)]
pub struct GroupMember {
    /// Broker-assigned member ID.
    pub member_id: String,
    /// Static membership ID (KIP-345), if the member supplied one.
    pub group_instance_id: Option<String>,
    /// Subscription metadata the member sent in JoinGroup.
    pub metadata: Bytes,
    /// Client ID from the request header that joined, as DescribeGroups
    /// reports it.
    pub client_id: String,
    /// Client host, as DescribeGroups reports it.
    pub client_host: String,
}

/// A committed offset for one topic-partition in one group.
#[derive(Debug, Clone)]
pub struct CommittedOffset {
    /// The committed offset.
    pub offset: i64,
    /// Leader epoch recorded alongside the commit, or `-1`.
    pub leader_epoch: i32,
    /// Opaque metadata attached to the commit.
    pub metadata: Option<String>,
}

/// A consumer group.
#[derive(Debug, Clone, Default)]
pub struct GroupState {
    /// Current generation, incremented on each completed join.
    pub generation_id: i32,
    /// Protocol type, e.g. `consumer`.
    pub protocol_type: String,
    /// Protocol the broker selected for the generation.
    pub protocol_name: Option<String>,
    /// Member ID of the group leader.
    pub leader: String,
    /// Current members.
    pub members: Vec<GroupMember>,
    /// Assignments distributed by SyncGroup, keyed by member ID.
    pub assignments: HashMap<String, Bytes>,
    /// Committed offsets, keyed by `(topic, partition)`.
    pub offsets: HashMap<(String, i32), CommittedOffset>,
    /// Counter behind generated member IDs.
    pub member_seq: u32,
    /// Classic group state, as DescribeGroups reports it.
    pub state: ClassicGroupState,
    /// KIP-848 members, keyed by client-generated member ID.
    ///
    /// Separate from [`Self::members`], which models the classic
    /// JoinGroup/SyncGroup protocol: the two protocols have different member
    /// identity and epoch rules.
    pub consumer_members: HashMap<String, ConsumerGroupMemberState>,
    /// Epoch the whole group is on. Bumped whenever the set of members or
    /// their subscriptions changes, which is what forces reconciliation.
    pub group_epoch: i32,
}

/// Lifecycle state of a classic (JoinGroup/SyncGroup) group.
///
/// Only the states this harness can actually reach are modelled: there is no
/// `PreparingRebalance`, because a join here completes within the one request
/// that triggered it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ClassicGroupState {
    /// No members.
    #[default]
    Empty,
    /// Members have joined; the leader has not distributed assignments yet.
    CompletingRebalance,
    /// Assignments distributed.
    Stable,
}

impl ClassicGroupState {
    /// The name Kafka puts on the wire.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Empty => "Empty",
            Self::CompletingRebalance => "CompletingRebalance",
            Self::Stable => "Stable",
        }
    }
}

/// One KIP-848 member's coordinator-side state.
#[derive(Debug, Clone, Default)]
pub struct ConsumerGroupMemberState {
    /// The epoch this member is currently on. `0` until its first assignment.
    pub member_epoch: i32,
    /// Static membership ID, if the member supplied one.
    pub instance_id: Option<String>,
    /// Topics the member subscribes to: its names plus the topics its
    /// pattern matches now.
    pub subscribed_topics: Vec<String>,
    /// Topic names the member last sent.
    pub subscribed_names: Vec<String>,
    /// The broker-side pattern the member last sent, if any.
    pub subscribed_regex: Option<String>,
    /// Partitions the coordinator has assigned, keyed by topic name.
    pub assignment: HashMap<String, Vec<i32>>,
    /// Partitions the member last *reported* owning.
    ///
    /// Distinct from [`Self::assignment`]: the coordinator may have granted
    /// partitions the member has not acknowledged yet, and may be waiting for
    /// the member to release partitions it still holds. Reconciliation is
    /// exactly the gap between these two fields.
    pub owned: HashMap<String, Vec<i32>>,
    /// Whether [`Self::assignment`] changed since it was last sent.
    ///
    /// The assignment field is only put on the wire when it moves; a null
    /// assignment means "keep what you have".
    pub assignment_dirty: bool,
    /// When the member last heartbeat, on Tokio's clock. A member silent for
    /// the session timeout is removed from the group; `None` never expires.
    pub last_heartbeat: Option<tokio::time::Instant>,
    /// Client ID from the header of the member's joining heartbeat, as
    /// `ConsumerGroupDescribe` reports it.
    pub client_id: String,
}

/// A share group (KIP-932).
///
/// # What is modelled, and what is not
///
/// A share group differs from a consumer group in the one way that matters
/// here: a partition is not *owned* by a member. The coordinator hands the
/// same partition to several members, and the broker — not the client —
/// decides which records each member gets. There is therefore no
/// revoke-before-assign reconciliation to model; assignment takes effect on
/// the heartbeat that carries it.
///
/// What *is* modelled is the share-partition state machine that replaces
/// committed offsets: a start offset (SPSO), the member holding each acquired
/// record, the records already acknowledged, and a per-record delivery count.
/// An acknowledgement is valid only for a record the acknowledging member
/// holds (`INVALID_RECORD_STATE` otherwise). `ACCEPT`, `REJECT` and `GAP`
/// archive the record; `RELEASE` makes it available again with a higher
/// delivery count; `RENEW` (KIP-1222) keeps it acquired.
///
/// Records a member holds are released when it leaves the group or closes its
/// share session.
///
/// Acquisition locks expire on the next fetch or acknowledgement for that
/// partition. Delivery attempt limits and background timeout notifications
/// are outside this model.
#[derive(Debug, Clone, Default)]
pub struct ShareGroupState {
    /// Epoch of the group as a whole, bumped when membership or subscriptions
    /// change.
    pub group_epoch: i32,
    /// Members, keyed by client-generated member ID.
    pub members: HashMap<String, ShareMemberState>,
    /// Per-share-partition delivery state, keyed by `(topic, partition)`.
    pub partitions: HashMap<(String, i32), SharePartitionState>,
}

/// A share session a client closed with the final epoch (`-1`), and the API
/// it used.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ShareSessionClose {
    /// `ShareFetch` or `ShareAcknowledge`.
    pub api_key: ApiKey,
    /// The broker whose session was closed.
    pub node_id: i32,
    /// Share group ID.
    pub group_id: String,
    /// Member that closed the session.
    pub member_id: String,
}

/// One partition of a `ListOffsets` request, as the broker received it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ListOffsetsLookup {
    /// The broker the request reached.
    pub node_id: i32,
    /// The version the client negotiated.
    pub api_version: i16,
    /// Topic name.
    pub topic: String,
    /// Partition index.
    pub partition: i32,
    /// The requested timestamp or sentinel (`-1` latest, `-2` earliest, …).
    pub timestamp: i64,
}

/// One member of a `LeaveGroup` request, as the coordinator received it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct LeaveGroupMemberSeen {
    /// Group ID.
    pub group_id: String,
    /// The leaving member.
    pub member_id: String,
    /// Its static instance ID, if any.
    pub group_instance_id: Option<String>,
}

/// One `ConsumerGroupHeartbeat` (KIP-848), as the coordinator received it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ConsumerGroupHeartbeatSeen {
    /// Group ID.
    pub group_id: String,
    /// Member ID.
    pub member_id: String,
    /// `0` to join, `-1` to leave, `-2` for a static member's temporary
    /// leave, else the member's current epoch.
    pub member_epoch: i32,
    /// Static instance ID, if any.
    pub instance_id: Option<String>,
    /// Requested server-side assignor, if any.
    pub server_assignor: Option<String>,
    /// Whether the heartbeat carried the subscription.
    pub full: bool,
    /// `SubscribedTopicNames` as sent (`None`: unchanged).
    pub subscribed_topic_names: Option<Vec<String>>,
    /// `SubscribedTopicRegex` as sent (`None`: unchanged, `""`: removed).
    pub subscribed_topic_regex: Option<String>,
}

/// One open share session on one broker (KIP-932).
///
/// Opened by a `ShareFetch` at epoch 0. Every later `ShareFetch` or
/// `ShareAcknowledge` must carry [`Self::epoch`], which then advances; epoch
/// `-1` closes it.
#[derive(Debug, Clone, Default)]
pub struct ShareSession {
    /// The epoch the next request in this session must carry.
    pub epoch: i32,
    /// Partitions in the session, as `(topic, partition)`.
    pub partitions: BTreeSet<(String, i32)>,
}

impl ShareSession {
    /// Advance to the epoch after `epoch`, wrapping from `i32::MAX` to 1 (0
    /// always opens a new session).
    pub(crate) fn advance(&mut self) {
        self.epoch = if self.epoch == i32::MAX {
            1
        } else {
            self.epoch + 1
        };
    }
}

/// One share-group member's coordinator-side state.
#[derive(Debug, Clone, Default)]
pub struct ShareMemberState {
    /// Epoch the coordinator last handed this member.
    pub member_epoch: i32,
    /// Topics the member last told the coordinator it subscribes to.
    pub subscribed_topics: Vec<String>,
    /// Partitions the coordinator has assigned, keyed by topic name.
    pub assignment: HashMap<String, Vec<i32>>,
    /// Whether [`Self::assignment`] changed since it was last put on the wire.
    pub assignment_dirty: bool,
}

/// Delivery state of one share partition.
#[derive(Debug, Clone, Default)]
pub struct SharePartitionState {
    /// Share-partition start offset (SPSO): nothing below this is ever
    /// delivered again.
    pub start_offset: i64,
    /// Offset to (holding member, expiry). Expired entries are removed on
    /// the next acquisition or acknowledgement for the partition.
    pub acquired: BTreeMap<i64, (String, tokio::time::Instant)>,
    /// Records at or above [`Self::start_offset`] that are acknowledged and
    /// will not be delivered again. The start offset advances over them as
    /// soon as they are contiguous with it.
    pub archived: BTreeSet<i64>,
    /// How many times each offset has been delivered, keyed by offset.
    pub delivery_counts: HashMap<i64, i16>,
    /// Every acknowledgement the broker applied, per offset, in the order it
    /// applied them. A record acknowledged twice, or accepted without the
    /// application having seen it, shows here.
    pub acknowledgements: BTreeMap<i64, Vec<ShareAckType>>,
}

/// One share acknowledgement type, as KIP-932 numbers them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ShareAckType {
    /// 0: a gap in the log (a control record or a compacted offset).
    Gap,
    /// 1: processed.
    Accept,
    /// 2: hand to another member.
    Release,
    /// 3: archive without processing.
    Reject,
    /// 4: extend the acquisition lock (KIP-1222).
    Renew,
}

impl ShareAckType {
    fn from_wire(code: i8) -> Option<Self> {
        Some(match code {
            0 => Self::Gap,
            1 => Self::Accept,
            2 => Self::Release,
            3 => Self::Reject,
            4 => Self::Renew,
            _ => return None,
        })
    }
}

impl ShareGroupState {
    /// Release every record `member_id` holds, as a broker does when the
    /// member leaves or closes its share session.
    pub(crate) fn release_member(&mut self, member_id: &str) {
        for partition in self.partitions.values_mut() {
            partition
                .acquired
                .retain(|_, (holder, _)| holder != member_id);
        }
    }
}

impl SharePartitionState {
    pub(crate) fn expire(&mut self, now: tokio::time::Instant) {
        self.acquired.retain(|_, (_, deadline)| *deadline > now);
    }

    /// Whether `offset` can be handed out: at or above the start offset, and
    /// neither acquired nor archived.
    pub(crate) fn is_available(&self, offset: i64) -> bool {
        offset >= self.start_offset
            && !self.acquired.contains_key(&offset)
            && !self.archived.contains(&offset)
    }

    /// Hand `offset` to `member_id`, returning its new delivery count.
    pub(crate) fn acquire(
        &mut self,
        offset: i64,
        member_id: &str,
        deadline: tokio::time::Instant,
    ) -> i16 {
        self.acquired
            .insert(offset, (member_id.to_string(), deadline));
        let count = self.delivery_counts.entry(offset).or_insert(0);
        *count = count.saturating_add(1);
        *count
    }

    /// Whether every offset in `[first, last]` is acquired by `member_id`, the
    /// precondition for acknowledging it.
    pub(crate) fn held_by(&self, first: i64, last: i64, member_id: &str) -> bool {
        (first..=last).all(|offset| {
            self.acquired
                .get(&offset)
                .is_some_and(|(holder, _)| holder == member_id)
        })
    }

    /// Apply one acknowledgement to `offset`.
    ///
    /// `acknowledge_type` is the KIP-932 wire value: 0 = GAP, 1 = ACCEPT,
    /// 2 = RELEASE, 3 = REJECT, 4 = RENEW (KIP-1222).
    pub(crate) fn acknowledge(
        &mut self,
        offset: i64,
        acknowledge_type: i8,
        deadline: tokio::time::Instant,
    ) {
        if let Some(ack) = ShareAckType::from_wire(acknowledge_type) {
            self.acknowledgements.entry(offset).or_default().push(ack);
        }
        match acknowledge_type {
            0 | 1 | 3 => {
                self.acquired.remove(&offset);
                self.delivery_counts.remove(&offset);
                self.archived.insert(offset);
                while self.archived.remove(&self.start_offset) {
                    self.start_offset += 1;
                }
            }
            2 => {
                self.acquired.remove(&offset);
            }
            4 => {
                if let Some((_, expires)) = self.acquired.get_mut(&offset) {
                    *expires = deadline;
                }
            }
            _ => {}
        }
    }
}

/// A Streams group (KIP-1071), as far as `StreamsGroupDescribe` exposes it.
///
/// Deliberately a flat fixture rather than a simulation. krafka has no Streams
/// runtime, so there is no client behaviour to model here — only a response
/// for the describe path to decode. Modelling task assignment would be
/// inventing a coordinator whose behaviour nothing in this crate depends on.
#[derive(Debug, Clone, Default)]
pub struct StreamsGroupState {
    /// Group state string, e.g. `Stable`.
    pub group_state: String,
    /// Group epoch.
    pub group_epoch: i32,
    /// Assignment epoch.
    pub assignment_epoch: i32,
    /// Epoch of the initialized topology, or `None` for no topology at all.
    pub topology_epoch: Option<i32>,
    /// Subtopology IDs, or `None` for the "uninitialized / source topics
    /// missing" state, which the wire format distinguishes from an empty list.
    pub subtopologies: Option<Vec<String>>,
    /// Members.
    pub members: Vec<StreamsMemberState>,
}

/// One Streams group member.
#[derive(Debug, Clone, Default)]
pub struct StreamsMemberState {
    /// Member ID.
    pub member_id: String,
    /// Member epoch.
    pub member_epoch: i32,
    /// Epoch of the topology this member is running.
    pub topology_epoch: i32,
    /// Streams instance identity.
    pub process_id: String,
    /// Interactive Queries endpoint, if configured.
    pub user_endpoint: Option<(String, u16)>,
    /// Active tasks as `(subtopology_id, partitions)`.
    pub active_tasks: Vec<(String, Vec<i32>)>,
    /// Target active tasks. Differs from [`Self::active_tasks`] mid-rebalance.
    pub target_active_tasks: Vec<(String, Vec<i32>)>,
}

/// The SASL mechanism a fake cluster requires, with the credential it accepts.
#[derive(Clone, PartialEq, Eq)]
pub enum Sasl {
    /// SASL/PLAIN with this username and password.
    Plain {
        /// The accepted username.
        username: String,
        /// The accepted password.
        password: String,
    },
    /// SASL/OAUTHBEARER with this bearer token.
    OAuthBearer {
        /// The accepted bearer token.
        token: String,
    },
}

impl Sasl {
    /// The mechanism name a `SaslHandshake` must request.
    pub fn mechanism(&self) -> &'static str {
        match self {
            Self::Plain { .. } => "PLAIN",
            Self::OAuthBearer { .. } => "OAUTHBEARER",
        }
    }

    /// The principal an authenticated connection acts as.
    pub fn principal(&self) -> String {
        match self {
            Self::Plain { username, .. } => format!("User:{username}"),
            Self::OAuthBearer { .. } => "User:oauthbearer".to_string(),
        }
    }
}

impl std::fmt::Debug for Sasl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.mechanism())
    }
}

/// The whole fake cluster.
#[derive(Debug)]
pub struct ClusterState {
    /// Cluster ID reported in Metadata.
    pub cluster_id: String,
    /// Brokers, in advertised order.
    pub brokers: Vec<BrokerNode>,
    /// Broker ID currently acting as controller, or `-1` for none.
    pub controller_id: i32,
    /// Topics, keyed by name.
    pub topics: HashMap<String, TopicState>,
    /// Consumer groups, keyed by group ID.
    pub groups: HashMap<String, GroupState>,
    /// Share groups (KIP-932), keyed by group ID.
    ///
    /// Separate from [`Self::groups`]: a share group shares a namespace
    /// with consumer groups on a real broker, but has entirely different
    /// membership and delivery semantics, and conflating them would make
    /// neither modellable.
    pub share_groups: HashMap<String, ShareGroupState>,
    /// Streams groups (KIP-1071), keyed by group ID.
    ///
    /// Populated only by a test via [`ClusterState`] directly: krafka cannot
    /// *join* a Streams group — that needs `StreamsGroupHeartbeat` and an
    /// application topology — so there is nothing for the broker to derive
    /// this from. It exists so `describe_streams_groups` has something real to
    /// read back, which is the whole of what krafka does with KIP-1071.
    pub streams_groups: HashMap<String, StreamsGroupState>,
    /// Group coordinator overrides, keyed by group ID. Groups without an entry
    /// resolve to [`ClusterState::default_coordinator`].
    pub group_coordinators: HashMap<String, i32>,
    /// Transaction coordinator overrides, keyed by transactional ID.
    pub txn_coordinators: HashMap<String, i32>,
    /// Whether an unknown topic is created on first reference.
    pub auto_create_topics: bool,
    /// Partition count given to auto-created topics.
    pub default_partitions: i32,
    /// Counter behind allocated producer IDs.
    pub next_producer_id: i64,
    /// Transactions, keyed by transactional ID.
    pub transactions: HashMap<String, BrokerTransaction>,
    /// Largest transaction timeout `InitProducerId` accepts
    /// (`transaction.max.timeout.ms`, default 15 minutes).
    pub transaction_max_timeout_ms: i32,
    /// Whether partition leaders enforce producer state: sequence
    /// de-duplication and ordering, producer-epoch fencing, and the
    /// transactional checks on `Produce`. On by default, as on every broker;
    /// switching it off is the negative control for a test that relies on it.
    pub idempotence: bool,
    /// Whether `EndTxn` leaves the transaction in `PrepareCommit` or
    /// `PrepareAbort` instead of writing its markers at once.
    ///
    /// While held, the coordinator answers `CONCURRENT_TRANSACTIONS` to the
    /// same producer's next `InitProducerId`, `AddPartitionsToTxn`,
    /// `AddOffsetsToTxn` and TV2 `Produce`, as a real coordinator does while
    /// its markers are in flight.
    pub hold_transaction_markers: bool,
    /// `throttle_time_ms` to report per API (KIP-219). APIs without an entry
    /// report 0.
    pub throttle_time_ms: HashMap<ApiKey, i32>,
    /// Open share sessions, keyed by `(node_id, group_id, member_id)`.
    pub share_sessions: HashMap<(i32, String, String), ShareSession>,
    /// Cluster-finalized feature version levels (KIP-584), keyed by feature
    /// name. Written by `UpdateFeatures`, so a test can assert what the
    /// controller actually applied — or, under `validate_only`, did not.
    pub finalized_features: HashMap<String, i16>,
    /// KRaft voters (KIP-853), replica ID → directory ID. Written by
    /// `AddRaftVoter` and `RemoveRaftVoter`, so a test can assert what the
    /// controller applied even when the reply was lost.
    pub raft_voters: std::collections::BTreeMap<i32, [u8; 16]>,
    /// Epoch of [`Self::finalized_features`], advanced on every change.
    pub finalized_features_epoch: i64,
    /// Advertised `ApiVersions` ranges that override the built-in table.
    ///
    /// The built-in table names one version per API — whatever the handlers
    /// actually speak. That makes every "the client must degrade against an
    /// older broker" path untestable, because there is no way to *be* an older
    /// broker: `validate_only` refused below `UpdateFeatures` v1, `Renew`
    /// stripped below `ShareFetch` v2, share-group lag absent below
    /// `DescribeShareGroupOffsets` v1. Each of those is a real branch guarding
    /// a real hazard, and each was covered only by a test that re-implemented
    /// the condition.
    pub api_version_overrides: HashMap<ApiKey, (i16, i16)>,
    /// Per-node ranges that replace the cluster-wide advertisement on one
    /// broker; `None` hides the API there. A rolling upgrade is a cluster
    /// whose brokers advertise different versions.
    pub node_api_version_overrides: HashMap<(i32, ApiKey), Option<(i16, i16)>>,
    /// The release whose recorded API versions clip what `ApiVersions`
    /// advertises ([`super::FakeBroker::emulate`]).
    pub emulated: Option<super::KafkaVersion>,
    /// Share sessions closed with the final epoch, in arrival order.
    pub share_session_closes: Vec<ShareSessionClose>,
    /// Every `ListOffsets` partition lookup, in arrival order.
    pub list_offsets_lookups: Vec<ListOffsetsLookup>,
    /// Every member named in a `LeaveGroup` request, in arrival order.
    pub leave_group_members: Vec<LeaveGroupMemberSeen>,
    /// Every `ConsumerGroupHeartbeat` that reached its coordinator, in
    /// arrival order.
    pub consumer_group_heartbeats: Vec<ConsumerGroupHeartbeatSeen>,
    /// Session duration advertised on successful authentication.
    pub sasl_session_lifetime_ms: i64,
    /// The SASL mechanism and credential every connection must authenticate
    /// with before any request but `ApiVersions`, or `None` for no SASL.
    pub sasl: Option<Sasl>,
    /// The KIP-714 subscription this cluster's client-telemetry plugin holds,
    /// or `None` for a cluster without one: `GetTelemetrySubscriptions` and
    /// `PushTelemetry` are then not advertised.
    pub telemetry: Option<TelemetrySubscription>,
    /// `PushTelemetry` requests received, in arrival order.
    pub telemetry_pushes: Vec<TelemetryPush>,
    /// Broker config overrides, keyed by broker ID as a string, or `""` for
    /// the cluster-wide default.
    pub broker_configs: BTreeMap<String, BTreeMap<String, String>>,
    /// Group config overrides (KIP-848, KIP-932), keyed by group ID.
    pub group_configs: BTreeMap<String, BTreeMap<String, String>>,
    /// ACL bindings, in creation order. Stored and matched, never enforced.
    pub acls: Vec<AclEntry>,
    /// Client quotas by entity.
    pub client_quotas: BTreeMap<QuotaEntity, BTreeMap<String, f64>>,
    /// SCRAM credentials by user: mechanism (`1` SHA-256, `2` SHA-512) to
    /// iterations. The salt and salted password are not kept.
    pub scram_credential_infos: BTreeMap<String, BTreeMap<i8, i32>>,
    /// Delegation tokens, in issue order.
    pub delegation_tokens: Vec<FakeDelegationToken>,
    /// Log directories every broker has. Replicas live in the first unless
    /// [`Self::replica_log_dirs`] moves them.
    pub log_dirs: Vec<String>,
    /// Replicas moved by `AlterReplicaLogDirs`, keyed by
    /// `(topic, partition, broker)`.
    pub replica_log_dirs: HashMap<(String, i32, i32), String>,
    /// Controllers registered with the quorum. A voter added with
    /// `AddRaftVoter` is registered; `UnregisterController` removes one.
    pub controller_registrations: BTreeSet<i32>,
    /// Counter behind generated delegation token IDs.
    issued_seq: u64,
    /// Wall-clock milliseconds and Tokio instant when the cluster started:
    /// timestamps follow Tokio's clock, so they advance with paused time.
    clock_origin: (i64, tokio::time::Instant),
    /// Counter behind generated topic UUIDs.
    topic_id_seq: u64,
}

/// The subscription a fake cluster's client-telemetry plugin hands out
/// (KIP-714).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct TelemetrySubscription {
    /// Metric-name prefixes the plugin wants; `"*"` is every metric, and an
    /// empty list none.
    pub requested_metrics: Vec<String>,
    /// How often clients push.
    pub push_interval: std::time::Duration,
    /// Whether sums are pushed as deltas.
    pub delta_temporality: bool,
    /// Compression types accepted for pushes, in preference order (Kafka's
    /// ids: 0 none, 1 gzip, …). Default: none only.
    pub accepted_compression_types: Vec<i8>,
    /// The client instance id assigned to a client that asks with the zero
    /// id.
    pub client_instance_id: [u8; 16],
    /// The subscription id; a push naming another is refused with
    /// `UNKNOWN_SUBSCRIPTION_ID`.
    pub subscription_id: i32,
}

impl TelemetrySubscription {
    /// A subscription to `requested_metrics`, pushed every `push_interval`,
    /// cumulative and uncompressed.
    pub fn new(
        requested_metrics: impl IntoIterator<Item = impl Into<String>>,
        push_interval: std::time::Duration,
    ) -> Self {
        Self {
            requested_metrics: requested_metrics.into_iter().map(Into::into).collect(),
            push_interval,
            delta_temporality: false,
            accepted_compression_types: vec![0],
            client_instance_id: *b"krafka-fake-inst",
            subscription_id: 1,
        }
    }
}

/// A `PushTelemetry` request as the fake broker received it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct TelemetryPush {
    /// The client instance id the push named.
    pub client_instance_id: [u8; 16],
    /// The subscription id the push named.
    pub subscription_id: i32,
    /// Whether the client is closing.
    pub terminating: bool,
    /// The compression type of `metrics`.
    pub compression_type: i8,
    /// The OTLP `MetricsData` payload, as sent.
    pub metrics: bytes::Bytes,
}

impl ClusterState {
    /// Build a cluster with `broker_count` brokers, none of them bound to a
    /// listener yet. [`super::FakeBroker`] fills in the real host and port once
    /// the sockets are open.
    pub(crate) fn new(broker_count: usize) -> Self {
        let brokers = (0..broker_count)
            .map(|i| BrokerNode {
                node_id: i as i32,
                host: "127.0.0.1".to_string(),
                port: 0,
                rack: None,
                online: true,
            })
            .collect();
        Self {
            cluster_id: "krafka-fake-cluster".to_string(),
            brokers,
            controller_id: 0,
            topics: HashMap::new(),
            groups: HashMap::new(),
            share_groups: HashMap::new(),
            streams_groups: HashMap::new(),
            finalized_features: HashMap::new(),
            raft_voters: std::collections::BTreeMap::new(),
            finalized_features_epoch: 0,
            api_version_overrides: HashMap::new(),
            node_api_version_overrides: HashMap::new(),
            emulated: None,
            share_session_closes: Vec::new(),
            list_offsets_lookups: Vec::new(),
            leave_group_members: Vec::new(),
            consumer_group_heartbeats: Vec::new(),
            sasl_session_lifetime_ms: 0,
            sasl: None,
            telemetry: None,
            telemetry_pushes: Vec::new(),
            group_coordinators: HashMap::new(),
            txn_coordinators: HashMap::new(),
            auto_create_topics: true,
            default_partitions: 1,
            next_producer_id: 1000,
            transactions: HashMap::new(),
            transaction_max_timeout_ms: 900_000,
            idempotence: true,
            hold_transaction_markers: false,
            throttle_time_ms: HashMap::new(),
            share_sessions: HashMap::new(),
            broker_configs: BTreeMap::new(),
            group_configs: BTreeMap::new(),
            acls: Vec::new(),
            client_quotas: BTreeMap::new(),
            scram_credential_infos: BTreeMap::new(),
            delegation_tokens: Vec::new(),
            log_dirs: vec![DEFAULT_LOG_DIR.to_string()],
            replica_log_dirs: HashMap::new(),
            controller_registrations: BTreeSet::new(),
            issued_seq: 0,
            clock_origin: (wall_clock_ms(), tokio::time::Instant::now()),
            topic_id_seq: 1,
        }
    }

    /// Milliseconds since the Unix epoch on the cluster's clock, which
    /// advances with Tokio's (possibly paused) clock.
    pub fn now_ms(&self) -> i64 {
        let elapsed = i64::try_from(self.clock_origin.1.elapsed().as_millis()).unwrap_or(i64::MAX);
        self.clock_origin.0.saturating_add(elapsed)
    }

    /// The next delegation token ID and HMAC. The HMAC is derived from a
    /// counter: unique, not secret.
    pub(crate) fn next_token(&mut self) -> (String, Bytes) {
        self.issued_seq += 1;
        let mut seed = self.issued_seq ^ 0x6b72_6166_6b61_0000;
        let mut hmac = Vec::with_capacity(32);
        for _ in 0..4 {
            hmac.extend_from_slice(&splitmix64(&mut seed).to_be_bytes());
        }
        (format!("fake-token-{}", self.issued_seq), Bytes::from(hmac))
    }

    /// The log directory of `broker`'s replica of `topic`-`partition`.
    pub fn replica_log_dir(&self, topic: &str, partition: i32, broker: i32) -> &str {
        self.replica_log_dirs
            .get(&(topic.to_string(), partition, broker))
            .or(self.log_dirs.first())
            .map_or(DEFAULT_LOG_DIR, String::as_str)
    }

    /// Cut a partition's log back to `offset` and start a new leader epoch,
    /// as an unclean leader election does. Returns the new log end.
    pub fn truncate(&mut self, topic: &str, partition: i32, offset: i64) -> Option<i64> {
        let end = self.partition_mut(topic, partition)?.truncate(offset);
        for group in self.share_groups.values_mut() {
            if let Some(p) = group.partitions.get_mut(&(topic.to_string(), partition)) {
                p.acquired.retain(|&o, _| o < end);
                p.archived.retain(|&o| o < end);
                p.start_offset = p.start_offset.min(end);
            }
        }
        Some(end)
    }

    /// Apply every held partition reassignment: the target becomes the
    /// replica set and the in-sync set, and a leader outside it moves to the
    /// target's first replica. Returns how many completed.
    pub fn complete_reassignments(&mut self) -> usize {
        let mut completed = 0;
        for topic in self.topics.values_mut() {
            for partition in &mut topic.partitions {
                let Some(r) = partition.reassignment.take() else {
                    continue;
                };
                partition.replicas = r.target.clone();
                partition.isr = r.target.clone();
                if !r.target.contains(&partition.leader)
                    && let Some(&leader) = r.target.first()
                {
                    partition.move_leader(leader);
                }
                completed += 1;
            }
        }
        completed
    }

    /// The broker every group and transaction resolves to unless a test has
    /// moved it: the lowest-numbered online broker.
    pub fn default_coordinator(&self) -> i32 {
        self.brokers
            .iter()
            .find(|b| b.online)
            .map(|b| b.node_id)
            .unwrap_or(-1)
    }

    /// Resolve the coordinator for a consumer group.
    pub fn group_coordinator(&self, group_id: &str) -> i32 {
        self.group_coordinators
            .get(group_id)
            .copied()
            .unwrap_or_else(|| self.default_coordinator())
    }

    /// Resolve the coordinator for a transactional ID.
    pub fn txn_coordinator(&self, transactional_id: &str) -> i32 {
        self.txn_coordinators
            .get(transactional_id)
            .copied()
            .unwrap_or_else(|| self.default_coordinator())
    }

    /// Online brokers by ascending ID, or every broker if none is online.
    fn live_brokers(&self) -> Vec<i32> {
        let mut live: Vec<i32> = self
            .brokers
            .iter()
            .filter(|b| b.online)
            .map(|b| b.node_id)
            .collect();
        if live.is_empty() {
            live = self.brokers.iter().map(|b| b.node_id).collect();
        }
        live.sort_unstable();
        live
    }

    /// Decommission a broker: move what it led, coordinated or controlled to
    /// the brokers that remain, and drop it from every replica set.
    pub(crate) fn remove_broker(&mut self, node_id: i32) {
        self.brokers.retain(|b| b.node_id != node_id);
        let live = self.live_brokers();
        for topic in self.topics.values_mut() {
            for partition in &mut topic.partitions {
                partition.replicas.retain(|&id| id != node_id);
                partition.isr.retain(|&id| id != node_id);
                if partition.leader == node_id {
                    let next = live
                        .iter()
                        .copied()
                        .find(|id| partition.isr.contains(id))
                        .or_else(|| live.first().copied())
                        .unwrap_or(-1);
                    partition.move_leader(next);
                }
            }
        }
        self.group_coordinators.retain(|_, &mut id| id != node_id);
        self.txn_coordinators.retain(|_, &mut id| id != node_id);
        if self.controller_id == node_id {
            self.controller_id = self.default_coordinator();
        }
    }

    /// Give every partition a leader drawn from the online brokers with a
    /// generator seeded by `seed`, bumping the epoch of each one that moves.
    /// Returns how many moved.
    pub(crate) fn shuffle_leaders(&mut self, seed: u64) -> usize {
        let live = self.live_brokers();
        if live.is_empty() {
            return 0;
        }
        let mut names: Vec<String> = self.topics.keys().cloned().collect();
        names.sort_unstable();
        let mut rng = seed;
        let mut moved = 0;
        for name in names {
            let Some(topic) = self.topics.get_mut(&name) else {
                continue;
            };
            for partition in &mut topic.partitions {
                let pick = live[(splitmix64(&mut rng) % live.len() as u64) as usize];
                if pick != partition.leader {
                    partition.move_leader(pick);
                    moved += 1;
                }
            }
        }
        moved
    }

    /// Look up a broker by ID.
    pub fn broker(&self, node_id: i32) -> Option<&BrokerNode> {
        self.brokers.iter().find(|b| b.node_id == node_id)
    }

    /// Create a topic with `partitions` partitions, spreading leadership
    /// round-robin over the online brokers. Existing topics are left alone.
    pub fn create_topic(&mut self, name: &str, partitions: i32) -> bool {
        if self.topics.contains_key(name) {
            return false;
        }
        let online: Vec<i32> = self
            .brokers
            .iter()
            .filter(|b| b.online)
            .map(|b| b.node_id)
            .collect();
        let partition_states = (0..partitions.max(1))
            .map(|i| {
                let leader = online
                    .get(i as usize % online.len().max(1))
                    .copied()
                    .unwrap_or(0);
                PartitionState::new(leader)
            })
            .collect();

        let mut topic_id = [0u8; 16];
        topic_id[8..].copy_from_slice(&self.topic_id_seq.to_be_bytes());
        self.topic_id_seq += 1;

        self.topics.insert(
            name.to_string(),
            TopicState {
                topic_id,
                partitions: partition_states,
                configs: BTreeMap::new(),
                authorized_operations: Some(TopicState::ALL_OPERATIONS.into_iter().collect()),
            },
        );
        true
    }

    /// Grow `name` to `partitions` partitions, mirroring a `CreatePartitions`
    /// admin call.
    ///
    /// Kafka can only ever add partitions to a topic, never remove them, so a
    /// request for fewer than the topic already has is a no-op. New partitions
    /// start empty, with leadership spread round-robin over the online brokers
    /// exactly as [`create_topic`](Self::create_topic) assigns it.
    ///
    /// Returns the number of partitions added.
    pub fn add_partitions(&mut self, name: &str, partitions: i32) -> usize {
        let online: Vec<i32> = self
            .brokers
            .iter()
            .filter(|b| b.online)
            .map(|b| b.node_id)
            .collect();
        let Some(topic) = self.topics.get_mut(name) else {
            return 0;
        };
        let existing = topic.partitions.len();
        let target = partitions.max(0) as usize;
        if target <= existing {
            return 0;
        }
        for i in existing..target {
            let leader = online.get(i % online.len().max(1)).copied().unwrap_or(0);
            topic.partitions.push(PartitionState::new(leader));
        }
        target - existing
    }

    /// Mutable access to one partition.
    pub fn partition_mut(&mut self, topic: &str, partition: i32) -> Option<&mut PartitionState> {
        self.topics
            .get_mut(topic)
            .and_then(|t| t.partitions.get_mut(usize::try_from(partition).ok()?))
    }

    /// Read-only access to one partition.
    pub fn partition(&self, topic: &str, partition: i32) -> Option<&PartitionState> {
        self.topics
            .get(topic)
            .and_then(|t| t.partitions.get(usize::try_from(partition).ok()?))
    }

    /// Allocate a fresh producer ID with epoch 0.
    pub fn allocate_producer_id(&mut self) -> (i64, i16) {
        let id = self.next_producer_id;
        self.next_producer_id += 1;
        (id, 0)
    }

    /// Delete a topic and everything stored for it. Returns `false` if it did
    /// not exist.
    ///
    /// Creating a topic of the same name afterwards gives it a new topic ID
    /// and fresh partitions at leader epoch 0, as a real cluster does.
    pub fn delete_topic(&mut self, name: &str) -> bool {
        if self.topics.remove(name).is_none() {
            return false;
        }
        for group in self.share_groups.values_mut() {
            group.partitions.retain(|(topic, _), _| topic != name);
        }
        for session in self.share_sessions.values_mut() {
            session.partitions.retain(|(topic, _)| topic != name);
        }
        true
    }

    /// The `throttle_time_ms` to report for `api_key`.
    pub(crate) fn throttle(&self, api_key: ApiKey) -> i32 {
        self.throttle_time_ms.get(&api_key).copied().unwrap_or(0)
    }

    /// Whether this cluster predates KIP-360: it advertises `InitProducerId`
    /// below v3, so a partition leader rejects a non-zero first sequence from
    /// a producer it has no state for with `UNKNOWN_PRODUCER_ID`.
    pub(crate) fn pre_kip360(&self) -> bool {
        self.api_version_overrides
            .get(&ApiKey::InitProducerId)
            .is_some_and(|&(_, max)| max < 3)
    }

    /// The transactional ID and state owning `producer_id`, if any.
    pub(crate) fn transaction_for_producer(&self, producer_id: i64) -> Option<String> {
        self.transactions
            .iter()
            .find(|(_, t)| t.producer_id == producer_id)
            .map(|(id, _)| id.clone())
    }

    /// Accept an `EndTxn`: move to `PrepareCommit` or `PrepareAbort`, bump the
    /// epoch first when `bump_epoch` (KIP-890 TV2), then write the markers
    /// unless they are held.
    pub(crate) fn end_transaction(
        &mut self,
        transactional_id: &str,
        committed: bool,
        bump_epoch: bool,
    ) {
        let Some(txn) = self.transactions.get_mut(transactional_id) else {
            return;
        };
        if bump_epoch {
            txn.bump_epoch();
        }
        txn.status = if committed {
            TxnStatus::PrepareCommit
        } else {
            TxnStatus::PrepareAbort
        };
        if !self.hold_transaction_markers {
            self.write_transaction_markers(transactional_id);
        }
    }

    /// Fence the open transaction of `transactional_id`: bump the epoch and
    /// abort it, as the coordinator does when the transactional ID is
    /// re-initialised or the transaction times out.
    pub(crate) fn fence_transaction(&mut self, transactional_id: &str) {
        if let Some(txn) = self.transactions.get_mut(transactional_id)
            && txn.status == TxnStatus::Ongoing
        {
            txn.bump_epoch();
            // A fenced epoch is never a retry of the new one.
            txn.last_producer_epoch = -1;
            txn.status = TxnStatus::PrepareAbort;
            if !self.hold_transaction_markers {
                self.write_transaction_markers(transactional_id);
            }
        }
    }

    /// Write the markers of a transaction in `PrepareCommit` or
    /// `PrepareAbort`, and complete it.
    ///
    /// Committing appends a commit marker to every partition in the
    /// transaction, which releases the last stable offset, and applies the
    /// staged offsets. Aborting appends an abort marker, records the aborted
    /// range for `read_committed` fetches, and drops the staged offsets.
    /// Markers carry the transaction's current epoch, which under TV2 is the
    /// bumped one.
    pub(crate) fn write_transaction_markers(&mut self, transactional_id: &str) {
        let Some(txn) = self.transactions.get_mut(transactional_id) else {
            return;
        };
        let committed = match txn.status {
            TxnStatus::PrepareCommit => true,
            TxnStatus::PrepareAbort => false,
            _ => return,
        };
        txn.status = if committed {
            TxnStatus::CompleteCommit
        } else {
            TxnStatus::CompleteAbort
        };
        let partitions = std::mem::take(&mut txn.partitions);
        let staged = std::mem::take(&mut txn.staged_offsets);
        let (producer_id, producer_epoch) = (txn.producer_id, txn.producer_epoch);

        for (topic, partition) in &partitions {
            // Markers go to whatever log holds the name now; a deleted topic
            // has nowhere to write.
            if let Some(p) = self.partition_mut(topic, *partition) {
                p.append_marker(committed, producer_id, producer_epoch);
            }
        }
        if committed {
            for (group_id, offsets) in staged {
                let group = self.groups.entry(group_id).or_default();
                group.offsets.extend(offsets);
            }
        }
    }

    /// Generate the next member ID for a group.
    pub fn next_member_id(&mut self, group_id: &str) -> String {
        let group = self.groups.entry(group_id.to_string()).or_default();
        group.member_seq += 1;
        format!("krafka-fake-member-{}", group.member_seq)
    }
}

/// The log directory every fake broker starts with.
pub(crate) const DEFAULT_LOG_DIR: &str = "/var/lib/kafka/data";

fn wall_clock_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

/// SplitMix64: a small, well-mixed generator for reproducible test choices.
fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use crate::protocol::{Record, RecordBatch};

    fn batch(values: &[&str]) -> Bytes {
        let mut b = RecordBatch::new();
        b.records = values
            .iter()
            .enumerate()
            .map(|(i, v)| {
                Record::new(None, Some(Bytes::copy_from_slice(v.as_bytes())))
                    .with_offset_delta(i as i32)
            })
            .collect();
        b.encode().unwrap()
    }

    #[test]
    fn appending_assigns_consecutive_offsets() {
        let mut p = PartitionState::new(0);
        assert_eq!(p.append(&batch(&["a", "b"])), 0);
        assert_eq!(p.next_offset, 2);
        assert_eq!(p.append(&batch(&["c"])), 2);
        assert_eq!(p.next_offset, 3);
    }

    /// A fetch that lands inside a batch must still receive the whole batch,
    /// matching real broker behaviour.
    #[test]
    fn reading_returns_whole_batches_that_span_the_fetch_offset() {
        let mut p = PartitionState::new(0);
        p.append(&batch(&["a", "b"])); // offsets 0..=1
        p.append(&batch(&["c"])); // offset 2

        assert!(p.read_from(0).len() > p.read_from(2).len());
        assert!(!p.read_from(1).is_empty(), "offset 1 sits inside batch one");
        assert!(p.read_from(3).is_empty(), "nothing at or beyond the end");
    }

    #[test]
    fn coordinators_default_to_the_lowest_online_broker_and_follow_overrides() {
        let mut state = ClusterState::new(3);
        assert_eq!(state.group_coordinator("g"), 0);

        state.brokers[0].online = false;
        assert_eq!(state.group_coordinator("g"), 1);

        state.group_coordinators.insert("g".to_string(), 2);
        assert_eq!(state.group_coordinator("g"), 2);
    }

    #[test]
    fn topic_creation_spreads_leadership_over_online_brokers() {
        let mut state = ClusterState::new(3);
        assert!(state.create_topic("t", 3));
        assert!(!state.create_topic("t", 3), "re-creation is a no-op");

        let leaders: Vec<i32> = state.topics["t"]
            .partitions
            .iter()
            .map(|p| p.leader)
            .collect();
        assert_eq!(leaders, vec![0, 1, 2]);
    }

    /// Epoch lookups follow Kafka's `LeaderEpochFileCache.endOffsetFor`.
    #[test]
    fn epoch_end_offsets_follow_the_leader_epoch_cache() {
        let mut p = PartitionState::new(0);
        p.append(&batch(&["a", "b"])); // epoch 0: 0..2
        p.bump_epoch();
        p.bump_epoch(); // epoch 1 held nothing and is dropped
        p.append(&batch(&["c"])); // epoch 2: 2..3
        assert_eq!(p.epoch_history, vec![(0, 0), (2, 2)]);
        assert_eq!(
            p.end_offset_for(2),
            (2, 3),
            "the current epoch ends at the log end"
        );
        assert_eq!(p.end_offset_for(0), (0, 2));
        assert_eq!(
            p.end_offset_for(1),
            (0, 2),
            "a missing epoch reports its floor"
        );
        assert_eq!(p.end_offset_for(3), (-1, -1), "a future epoch is undefined");
        assert_eq!(p.end_offset_for(-1), (-1, -1));
    }

    /// Truncation drops whole batches past the offset, forgets the epochs
    /// that started there, and opens a new epoch at the new end.
    #[test]
    fn truncation_cuts_whole_batches_and_starts_an_epoch() {
        let mut p = PartitionState::new(0);
        p.append(&batch(&["a", "b"])); // 0..2
        p.bump_epoch();
        p.append(&batch(&["c", "d"])); // epoch 1: 2..4
        assert_eq!(p.truncate(3), 2, "the batch spanning offset 3 goes whole");
        assert_eq!(p.next_offset, 2);
        assert_eq!(p.log.len(), 1);
        assert_eq!(p.leader_epoch, 2);
        assert_eq!(p.epoch_history, vec![(0, 0), (2, 2)]);
        assert_eq!(p.end_offset_for(1), (0, 2));
        assert_eq!(p.truncate(10), 2, "an offset past the end is clamped");
    }
}

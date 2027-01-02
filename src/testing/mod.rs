//! An in-process fake Kafka broker for deterministic client tests.
//!
//! Enabled by the `test-broker` feature. Not compiled into production builds,
//! and not covered by semver: its API may change in any release.
//!
//! `FakeBroker` speaks the real Kafka wire protocol — over a TCP listener on
//! `127.0.0.1:0`, or over in-memory streams with
//! [`FakeBroker::start_in_memory`](crate::testing::FakeBroker::start_in_memory) — so a real
//! [`Producer`](crate::producer::Producer),
//! [`Consumer`](crate::consumer::Consumer) or
//! [`AdminClient`](crate::admin::AdminClient) connects to it exactly as it
//! would to a broker. What it adds over a real broker is *control*: a test can
//! inject a specific error on a specific API, delay a specific response, move a
//! partition leader or a group coordinator, and then assert on what the client
//! did about it.
//!
//! # Example
//!
//! Drive the control hook to make `CreateTopics` fail once with
//! `NOT_CONTROLLER`, and assert the admin client re-resolved the controller and
//! retried rather than surfacing the error:
//!
//! ```rust,no_run
//! use krafka::Kafka;
//! use krafka::admin::{CreateTopicsOptions, NewTopic};
//! use krafka::error::ErrorCode;
//! use krafka::testing::{ApiKey, Control, FakeBroker};
//!
//! # async fn example() -> Result<(), krafka::error::KrafkaError> {
//! let broker = FakeBroker::start().await?;
//!
//! // The first CreateTopics is rejected; everything after it is served normally.
//! broker.on_once(ApiKey::CreateTopics, |_req| {
//!     Control::Error(ErrorCode::NotController)
//! });
//!
//! let admin = Kafka::builder(broker.bootstrap_servers()).connect().await?.admin();
//!
//! let results = admin
//!     .create_topics([NewTopic::new("orders", 3, 1)?], CreateTopicsOptions::default())
//!     .await?;
//! assert!(results["orders"].is_ok());
//!
//! // Two attempts, with a metadata refresh in between to re-resolve the controller.
//! assert_eq!(broker.request_count(ApiKey::CreateTopics), 2);
//! assert!(broker.request_count(ApiKey::Metadata) >= 1);
//! # Ok(())
//! # }
//! ```
//!
//! [`Fault`] narrows a fault to a topic, partition, group, node or predicate
//! and its [`FaultHandle`] counts the hits.
//! [`add_node`](crate::testing::FakeBroker::add_node),
//! [`remove_node`](crate::testing::FakeBroker::remove_node) and
//! [`shuffle_leaders`](crate::testing::FakeBroker::shuffle_leaders) change the
//! cluster under a running client, and
//! [`emulate`](crate::testing::FakeBroker::emulate) makes it advertise what
//! Kafka 3.9 or 4.0 does.
//!
//! # What the defaults cover
//!
//! `ApiVersions`, `Metadata`, `FindCoordinator`, `Produce`, `Fetch`,
//! `ListOffsets`, `JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup`,
//! `OffsetCommit`, `OffsetFetch`, `CreateTopics`, `DeleteTopics` and
//! `DescribeCluster`, the
//! KIP-848 and KIP-932 group APIs, the KIP-714 telemetry APIs once
//! [`FakeBroker::set_telemetry`](crate::testing::FakeBroker::set_telemetry)
//! installs a subscription, plus the full transaction protocol —
//! `InitProducerId` with KIP-360 fencing, `AddPartitionsToTxn`,
//! `AddOffsetsToTxn`, `TxnOffsetCommit` and `EndTxn`, with real commit and
//! abort control batches and `read_committed` isolation.
//! [`FakeBroker::set_transaction_version`](crate::testing::FakeBroker::set_transaction_version)
//! selects between the TV1 and KIP-890 TV2 protocols the same way a real
//! cluster does.
//!
//! Every admin API the client sends is served too, against state the other
//! APIs share:
//!
//! - logs and partitions: `DeleteRecords` (the log start moves, and a fetch
//!   below it is `OFFSET_OUT_OF_RANGE`), `OffsetForLeaderEpoch` over a real
//!   epoch history, `CreatePartitions`, `ElectLeaders`,
//!   `AlterPartitionReassignments` and `ListPartitionReassignments` (held
//!   until [`complete_reassignments`](crate::testing::FakeBroker::complete_reassignments)),
//!   `DescribeLogDirs`, `AlterReplicaLogDirs` and `DescribeTopicPartitions`;
//! - groups and transactions: `ListGroups`, `DeleteGroups` (a group with
//!   members is `NON_EMPTY_GROUP`), `OffsetDelete`, `ConsumerGroupDescribe`,
//!   `DescribeTransactions`, `ListTransactions`, `DescribeProducers`,
//!   `WriteTxnMarkers` and the share-group offset APIs;
//! - cluster state: `DescribeConfigs` and `IncrementalAlterConfigs` (topic,
//!   broker and group configs over Kafka's defaults), `ListConfigResources`,
//!   ACLs (stored and matched, not enforced), client quotas, SCRAM credentials
//!   (mechanism and iteration count only), delegation tokens (on a broker that
//!   requires SASL [PLAIN](crate::testing::FakeBroker::require_sasl_plain) or [OAUTHBEARER](crate::testing::FakeBroker::require_sasl_oauthbearer)),
//!   `DescribeQuorum` and `UnregisterController`.
//!
//! [`truncate`](crate::testing::FakeBroker::truncate) cuts a log back under a
//! new leader epoch, as an unclean election does, so a consumer's KIP-320
//! validation runs against it.
//!
//! The rules a client depends on are a broker's: partition leaders keep
//! per-producer state (de-duplication over the last five batches, sequence
//! and epoch checks), the transaction coordinator runs Kafka's state table,
//! share sessions are epoch-checked, and a `Fetch` with nothing to return is
//! held for its `max_wait_ms`.
//!
//! Logs are in memory, per topic-partition, and nothing is persisted. An API
//! no client sends is not advertised in `ApiVersions`, so the client's own
//! version negotiation refuses it before a request is sent.
//!
//! # Stability
//!
//! This module is outside krafka's semver promise: any release may change
//! it. It exists to test applications against a real client, not as a broker
//! to depend on.
//!
//! # Versions
//!
//! Most data-path and group APIs are advertised with `min == max`, which pins
//! the client onto the one version this broker implements. `Produce`,
//! `InitProducerId`, `EndTxn`, `ShareFetch` and `ShareAcknowledge` are served
//! over a range, because their version carries semantics a test needs to
//! reach. The admin APIs are served over every version the client speaks.
//! See the `wire` module for the codecs.
//!
//! # Determinism and its limits
//!
//! All cluster state sits behind one lock that a handler holds for the whole of
//! one request, so request handling is serialised and state transitions are
//! reproducible. Ordering *within* a connection is exactly the order the client
//! sent, since responses are written before the next request is read.
//!
//! Over TCP the interleaving *between* connections is whatever the runtime
//! and the operating system schedule, so tests should assert on per-API counts
//! and sequences rather than on a total ordering of all requests. Over the
//! in-memory transport, on a current-thread runtime with Tokio's clock paused,
//! nothing reads the network or the wall clock: with the client's random
//! draws seeded by [`seed_rng`] and Tokio's runtime seeded too, the same test
//! sends the same requests at the same simulated times on every run.

mod admin;
mod handlers;
mod presets;
mod state;
mod wire;

#[cfg(test)]
mod fidelity;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicI32, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::task::AbortHandle;
use tracing::{debug, warn};

use crate::consumer::ConsumerRecord;

use crate::error::{ErrorCode, KrafkaError, Result};
use crate::protocol::{Decode, KafkaString, TaggedFields};
use crate::protocol::{RequestHeader, ResponseHeader};

/// The API a [`Fault`] or a request count is keyed by.
pub use crate::protocol::ApiKey;
pub use presets::KafkaVersion;
pub use state::{
    AclEntry, BatchMetadata, BrokerNode, BrokerTransaction, ClassicGroupState, ClusterState,
    CommittedOffset, ConsumerGroupHeartbeatSeen, ConsumerGroupMemberState, GroupMember, GroupState,
    LeaveGroupMemberSeen, ListOffsetsLookup, PartitionState, ProducerEntry, Sasl, ShareAckType,
    ShareGroupState, ShareMemberState, SharePartitionState, ShareSession, ShareSessionClose,
    StreamsGroupState, StreamsMemberState, TelemetryPush, TelemetrySubscription, TopicState,
    TxnStatus,
};
pub use state::{FakeDelegationToken, QuotaEntity, ReassignmentState};

/// Bytes an in-memory connection buffers in each direction.
const MEMORY_BUFFER: usize = 256 * 1024;

/// Largest request frame the fake broker will accept, as a guard against a
/// malformed length prefix.
const MAX_FRAME_LEN: usize = 64 * 1024 * 1024;

/// What the broker does with a request a [`Fault`] matched.
///
/// Given to [`Fault::then`], or returned from the closure of
/// [`Fault::then_with`] and [`FakeBroker::on`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum Control {
    /// Fall through to the default handler.
    Pass,
    /// Answer with a structurally valid response carrying this error code.
    ///
    /// The code is placed in whatever field the API actually has — top level,
    /// per topic, or per partition — so the client runs its normal error
    /// handling rather than its malformed-frame path.
    Error(ErrorCode),
    /// Wait, then fall through to the default handler.
    ///
    /// Use this to push a response past the client's request timeout. The
    /// connection stays open and the late response is still written, which is
    /// what makes "does the client survive a response it no longer wants?"
    /// testable.
    Delay(Duration),
    /// Wait, then apply the nested control.
    DelayThen(Duration, Box<Control>),
    /// Drop the connection without answering.
    Disconnect,
    /// Never answer, but hold the connection open.
    ///
    /// The client should hit its own request timeout. Unlike [`Control::Delay`]
    /// no response is ever written, so this also blocks every later request on
    /// the same connection — Kafka responses are ordered per connection.
    Silence,
    /// Answer a `Fetch` normally, but corrupt the record bytes so the batch
    /// fails its CRC32C check.
    ///
    /// Models on-disk or on-the-wire corruption: the response framing is
    /// intact and the error is *inside* the record batch, which is the only
    /// way to reach the client's batch-decode failure path. A byte inside the
    /// CRC-covered region is flipped, leaving `batch_length` untouched so the
    /// surrounding response still parses.
    ///
    /// Only modelled for `Fetch`; applying it to any other API is an error
    /// rather than a silent pass-through, so a test cannot quietly assert
    /// nothing.
    CorruptRecords,
    /// Serve the request normally — its effects on the cluster happen — then
    /// answer as the nested control says.
    ///
    /// This is the "outcome unknown" fault: `ApplyThen(Disconnect)` writes a
    /// produce, commits a transaction or acknowledges share records and then
    /// drops the connection before the response, so the client must retry
    /// something that already happened. `ApplyThen(Error(code))` answers an
    /// applied request with an error, as a broker answering
    /// `REQUEST_TIMED_OUT` after appending does; `ApplyThen(Silence)` and
    /// `ApplyThen(Delay(..))` hold the applied response back.
    ApplyThen(Box<Control>),
}

/// A request the broker received, as recorded for assertions.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RecordedRequest {
    /// Which API was called.
    pub api_key: ApiKey,
    /// The version the client negotiated.
    pub api_version: i16,
    /// The correlation ID the client used.
    pub correlation_id: i32,
    /// The client ID from the request header, if any.
    pub client_id: Option<String>,
    /// The broker node the request arrived at.
    pub node_id: i32,
    /// Monotonic sequence number across every request to the whole cluster.
    pub sequence: u64,
    /// The connection the request arrived on, unique across the cluster.
    pub connection: u64,
    /// When the request arrived, on Tokio's clock, since the cluster started.
    pub at: Duration,
}

/// The request a fault or control hook is deciding about.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RequestInfo {
    /// Which API was called.
    pub api_key: ApiKey,
    /// The version the client negotiated.
    pub api_version: i16,
    /// The correlation ID the client used.
    pub correlation_id: i32,
    /// The client ID from the request header, if any.
    pub client_id: Option<String>,
    /// The broker node the request arrived at.
    pub node_id: i32,
    /// How many requests for this API the broker has already seen, counting
    /// from zero. Lets a hook branch on "the third Produce" without keeping
    /// state of its own.
    pub api_call_index: u64,
    /// Every topic the request names, in request order. Empty for an API
    /// that names none.
    pub topics: Vec<String>,
    /// Every topic-partition the request names, in request order.
    pub partitions: Vec<(String, i32)>,
    /// The consumer or share group the request is for, if any. For
    /// `FindCoordinator`, the first group key looked up.
    pub group: Option<String>,
}

/// Observations a fault keeps; older ones are dropped first.
const FAULT_OBSERVATIONS: usize = 1024;

type Respond = Arc<dyn Fn(&RequestInfo) -> Control + Send + Sync>;
type Predicate = Arc<dyn Fn(&RequestInfo) -> bool + Send + Sync>;

/// A declarative fault: which requests it matches, what the broker does with
/// them, and how many times.
///
/// Every filter that is set must hold for a request to match; an unset filter
/// matches everything. A fault without [`then`](Self::then) answers normally
/// and only counts, which makes it a probe. Install it with
/// [`FakeBroker::inject`], which returns a [`FaultHandle`] for its hits.
///
/// A matched fault's control applies to the **whole request**. A `Fetch` from
/// a broker leading three partitions carries all three, so to fault one
/// partition alone, give it a leader of its own with
/// [`FakeBroker::set_leader`] on a multi-node cluster.
///
/// ```rust,no_run
/// use std::time::Duration;
/// use krafka::error::ErrorCode;
/// use krafka::testing::{ApiKey, Control, FakeBroker, Fault};
///
/// # async fn example() -> krafka::Result<()> {
/// let broker = FakeBroker::start_cluster(3).await?;
/// broker.create_topic("orders", 3);
///
/// let fault = broker.inject(
///     Fault::new(ApiKey::Fetch)
///         .topic("orders")
///         .partition(1)
///         .times(2)
///         .then(Control::Error(ErrorCode::NotLeaderForPartition)),
/// );
/// // ... run the consumer ...
/// fault.wait(2, Duration::from_secs(5)).await?;
/// # Ok(()) }
/// ```
#[derive(Clone)]
#[must_use = "a fault does nothing until it is injected"]
pub struct Fault {
    api_key: ApiKey,
    topic: Option<String>,
    partition: Option<i32>,
    group: Option<String>,
    node: Option<i32>,
    when: Option<Predicate>,
    times: Option<u32>,
    respond: Option<Respond>,
}

impl std::fmt::Debug for Fault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Fault")
            .field("api_key", &self.api_key)
            .field("topic", &self.topic)
            .field("partition", &self.partition)
            .field("group", &self.group)
            .field("node", &self.node)
            .field("when", &self.when.is_some())
            .field("times", &self.times)
            .finish_non_exhaustive()
    }
}

impl Fault {
    /// A fault on every request for `api_key`, answered normally until
    /// [`then`](Self::then) says otherwise.
    pub fn new(api_key: ApiKey) -> Self {
        Self {
            api_key,
            topic: None,
            partition: None,
            group: None,
            node: None,
            when: None,
            times: None,
            respond: None,
        }
    }

    /// Match only requests naming `topic`.
    pub fn topic(mut self, topic: impl Into<String>) -> Self {
        self.topic = Some(topic.into());
        self
    }

    /// Match only requests naming partition `partition` — of the
    /// [`topic`](Self::topic) if one is set, of any topic otherwise.
    pub fn partition(mut self, partition: i32) -> Self {
        self.partition = Some(partition);
        self
    }

    /// Match only requests for the consumer or share group `group`.
    pub fn group(mut self, group: impl Into<String>) -> Self {
        self.group = Some(group.into());
        self
    }

    /// Match only requests arriving at broker `node_id`.
    pub fn node(mut self, node_id: i32) -> Self {
        self.node = Some(node_id);
        self
    }

    /// Match only requests for which `predicate` holds. It runs on the
    /// broker's request path and must not block.
    pub fn when<F>(mut self, predicate: F) -> Self
    where
        F: Fn(&RequestInfo) -> bool + Send + Sync + 'static,
    {
        self.when = Some(Arc::new(predicate));
        self
    }

    /// Fire at most `times` times (at least once), then stop matching.
    /// Unlimited by default.
    pub fn times(mut self, times: u32) -> Self {
        self.times = Some(times.max(1));
        self
    }

    /// Apply `control` to every matched request.
    pub fn then(self, control: Control) -> Self {
        self.then_with(move |_| control.clone())
    }

    /// Decide the control per matched request.
    pub fn then_with<F>(mut self, respond: F) -> Self
    where
        F: Fn(&RequestInfo) -> Control + Send + Sync + 'static,
    {
        self.respond = Some(Arc::new(respond));
        self
    }

    fn matches(&self, info: &RequestInfo) -> bool {
        self.api_key == info.api_key
            && self.node.is_none_or(|node| node == info.node_id)
            && self
                .group
                .as_deref()
                .is_none_or(|group| info.group.as_deref() == Some(group))
            && self
                .topic
                .as_deref()
                .is_none_or(|topic| info.topics.iter().any(|t| t == topic))
            && self.partition.is_none_or(|partition| {
                info.partitions.iter().any(|(t, p)| {
                    *p == partition && self.topic.as_deref().is_none_or(|topic| t == topic)
                })
            })
            && self.when.as_ref().is_none_or(|when| when(info))
    }
}

/// What a fault's handle shares with the broker.
struct FaultState {
    api_key: ApiKey,
    hits: AtomicU64,
    fired: Notify,
    observed: Mutex<VecDeque<RequestInfo>>,
}

/// The live side of an injected [`Fault`]: how often it fired, on what, and
/// the switch to remove it.
///
/// A hit is counted when the fault matches, before its control runs. A fault
/// that used up its [`times`](Fault::times) stops matching; its handle keeps
/// the hits and observations. Clones share one fault.
#[derive(Clone)]
pub struct FaultHandle {
    state: Arc<FaultState>,
    shared: Weak<Shared>,
}

impl std::fmt::Debug for FaultHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FaultHandle")
            .field("api_key", &self.state.api_key)
            .field("hits", &self.hits())
            .finish_non_exhaustive()
    }
}

impl FaultHandle {
    /// How many requests the fault has matched.
    pub fn hits(&self) -> u64 {
        self.state.hits.load(Ordering::Acquire)
    }

    /// Wait until the fault has matched at least `hits` requests.
    ///
    /// # Errors
    ///
    /// [`KrafkaError::Timeout`] if `timeout` passes first.
    pub async fn wait(&self, hits: u64, timeout: Duration) -> Result<()> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let fired = self.state.fired.notified();
            tokio::pin!(fired);
            fired.as_mut().enable();
            if self.hits() >= hits {
                return Ok(());
            }
            if tokio::time::timeout_at(deadline, fired).await.is_err() {
                return Err(KrafkaError::timeout(format!(
                    "fault on {:?} matched {} of {hits} requests within {timeout:?}",
                    self.state.api_key,
                    self.hits()
                )));
            }
        }
    }

    /// The requests the fault matched, oldest first; the most recent 1024.
    pub fn observe(&self) -> Vec<RequestInfo> {
        self.state.observed.lock().iter().cloned().collect()
    }

    /// Stop matching at once. Removing a removed or used-up fault does
    /// nothing.
    pub fn remove(&self) {
        if let Some(shared) = self.shared.upgrade() {
            shared
                .faults
                .lock()
                .retain(|active| !Arc::ptr_eq(&active.state, &self.state));
        }
    }
}

struct ActiveFault {
    fault: Fault,
    remaining: Option<u32>,
    state: Arc<FaultState>,
}

/// Faults in registration order; the first one matching a request applies.
#[derive(Default)]
struct Faults(Vec<ActiveFault>);

impl Faults {
    fn retain(&mut self, keep: impl FnMut(&ActiveFault) -> bool) {
        self.0.retain(keep);
    }

    /// Whether any fault could match a request for `api_key`, which is when
    /// its topics, partitions and group are worth decoding.
    fn watches(&self, api_key: ApiKey) -> bool {
        self.0.iter().any(|active| active.fault.api_key == api_key)
    }

    /// Fire the first fault matching `info`, returning its control.
    fn fire(&mut self, info: &RequestInfo) -> Option<Control> {
        let index = self.0.iter().position(|f| f.fault.matches(info))?;
        let active = &mut self.0[index];
        let control = active
            .fault
            .respond
            .as_ref()
            .map_or(Control::Pass, |respond| respond(info));
        {
            let mut observed = active.state.observed.lock();
            if observed.len() == FAULT_OBSERVATIONS {
                observed.pop_front();
            }
            observed.push_back(info.clone());
        }
        active.state.hits.fetch_add(1, Ordering::AcqRel);
        active.state.fired.notify_waiters();
        if let Some(remaining) = active.remaining.as_mut() {
            *remaining = remaining.saturating_sub(1);
            if *remaining == 0 {
                self.0.remove(index);
            }
        }
        Some(control)
    }
}

struct Shared {
    /// Tokio's clock when the cluster started.
    started: tokio::time::Instant,
    /// Nodes that refuse connections ([`FakeBroker::crash`]).
    crashed: Mutex<HashSet<i32>>,
    /// How each broker is reached, by node ID.
    listeners: Mutex<BTreeMap<i32, Listener>>,
    /// The ID the next added broker gets.
    next_node: AtomicI32,
    /// The serving task of every open connection, by node.
    open: Mutex<HashMap<i32, Vec<AbortHandle>>>,
    cluster: Mutex<ClusterState>,
    faults: Mutex<Faults>,
    log: Mutex<Vec<RecordedRequest>>,
    sequence: AtomicU64,
    /// Next connection number.
    connections: AtomicU64,
    /// Connections open now.
    open_connections: AtomicU64,
    /// Woken after every request or test-side change that may have changed
    /// what a held `Fetch` or `ShareFetch` would return.
    changed: Notify,
}

impl Shared {
    fn new(cluster: ClusterState) -> Self {
        Self {
            started: tokio::time::Instant::now(),
            crashed: Mutex::new(HashSet::new()),
            listeners: Mutex::new(BTreeMap::new()),
            next_node: AtomicI32::new(0),
            open: Mutex::new(HashMap::new()),
            cluster: Mutex::new(cluster),
            faults: Mutex::new(Faults::default()),
            log: Mutex::new(Vec::new()),
            sequence: AtomicU64::new(0),
            connections: AtomicU64::new(0),
            open_connections: AtomicU64::new(0),
            changed: Notify::new(),
        }
    }

    /// Mutate the cluster state, then wake any held fetch.
    fn mutate<T>(&self, f: impl FnOnce(&mut ClusterState) -> T) -> T {
        let out = f(&mut self.cluster.lock());
        self.changed.notify_waiters();
        out
    }

    fn record(&self, request: RecordedRequest) {
        self.log.lock().push(request);
    }

    /// Serve one accepted connection on its own task, unless the node is
    /// crashed, in which case the stream is dropped unanswered.
    fn accept<S>(self: &Arc<Self>, stream: S, node_id: i32)
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        if self.crashed.lock().contains(&node_id) {
            return;
        }
        let shared = Arc::clone(self);
        let connection = shared.connections.fetch_add(1, Ordering::Relaxed);
        shared.open_connections.fetch_add(1, Ordering::Relaxed);
        let task = tokio::spawn(async move {
            let _open = OpenConnection(Arc::clone(&shared));
            if let Err(e) = serve(stream, node_id, connection, shared).await {
                debug!(node_id, "fake broker connection ended: {e}");
            }
        });
        let mut open = self.open.lock();
        let tasks = open.entry(node_id).or_default();
        tasks.retain(|t| !t.is_finished());
        tasks.push(task.abort_handle());
    }

    fn api_call_index(&self, api_key: ApiKey) -> u64 {
        self.log
            .lock()
            .iter()
            .filter(|r| r.api_key == api_key)
            .count() as u64
    }
}

/// Counts one open connection; decrements on drop, so an aborted serving task
/// (crash, shutdown) is counted closed too.
struct OpenConnection(Arc<Shared>);

impl Drop for OpenConnection {
    fn drop(&mut self) {
        self.0.open_connections.fetch_sub(1, Ordering::Relaxed);
    }
}

/// A fake Kafka broker, or a small cluster of them, running in this process.
///
/// Dropping the handle shuts every listener down and aborts the accept and
/// connection tasks.
pub struct FakeBroker {
    shared: Arc<Shared>,
    transport: Transport,
}

/// How clients reach the cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Transport {
    /// One loopback TCP listener per broker.
    Tcp,
    /// In-memory streams; the addresses are `broker-<id>:9092`.
    Memory,
}

/// Where one broker is reached.
struct Listener {
    /// `host:port`, as a client dials it.
    address: String,
    /// The bound socket, on a TCP cluster.
    socket: Option<SocketAddr>,
    /// The accept loop, on a TCP cluster.
    accept: Option<AbortHandle>,
}

impl std::fmt::Debug for FakeBroker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FakeBroker")
            .field("transport", &self.transport)
            .field("bootstrap_servers", &self.bootstrap_servers())
            .finish_non_exhaustive()
    }
}

impl Drop for FakeBroker {
    fn drop(&mut self) {
        for listener in self.shared.listeners.lock().values() {
            if let Some(accept) = &listener.accept {
                accept.abort();
            }
        }
        for task in self.shared.open.lock().values().flatten() {
            task.abort();
        }
    }
}

impl FakeBroker {
    /// Start a single-broker cluster.
    pub async fn start() -> Result<Self> {
        Self::start_cluster(1).await
    }

    /// Start a cluster of `broker_count` brokers, each on its own loopback
    /// port, all sharing one set of cluster state.
    ///
    /// Broker IDs are `0..broker_count`, and broker 0 is the initial
    /// controller. Multiple brokers are what make a *real* leader or
    /// coordinator move testable: the client has to notice the move and
    /// reconnect somewhere else, rather than being handed a different answer on
    /// the same socket.
    pub async fn start_cluster(broker_count: usize) -> Result<Self> {
        let broker = Self::empty(Transport::Tcp);
        for _ in 0..broker_count.max(1) {
            broker.add_node().await?;
        }
        Ok(broker)
    }

    /// Start a cluster of `broker_count` brokers that clients reach over
    /// in-memory streams instead of TCP.
    ///
    /// Nothing touches the operating system's network, so a client built from
    /// [`FakeBroker::kafka`] runs under `tokio::time::pause` on a
    /// current-thread runtime and a run is reproducible: the same client
    /// calls and the same hooks give the same requests at the same simulated
    /// times. Brokers advertise `broker-<id>:9092`; only [`FakeBroker::kafka`]
    /// can reach them, so [`FakeBroker::bootstrap_servers`] alone is not
    /// enough to connect.
    pub fn start_in_memory(broker_count: usize) -> Self {
        let broker = Self::empty(Transport::Memory);
        for _ in 0..broker_count.max(1) {
            broker.add_memory_node();
        }
        broker
    }

    fn empty(transport: Transport) -> Self {
        Self {
            shared: Arc::new(Shared::new(ClusterState::new(0))),
            transport,
        }
    }

    /// Add a broker to the running cluster and return its node ID.
    ///
    /// The new broker is listed in Metadata from the next request and leads
    /// nothing, as a broker joining a Kafka cluster does until leadership is
    /// moved to it ([`set_leader`](Self::set_leader),
    /// [`shuffle_leaders`](Self::shuffle_leaders)). Node IDs are never
    /// reused.
    ///
    /// # Errors
    ///
    /// The loopback listener of a TCP cluster could not be bound.
    pub async fn add_node(&self) -> Result<i32> {
        if self.transport == Transport::Memory {
            return Ok(self.add_memory_node());
        }
        let listener = TcpListener::bind("127.0.0.1:0").await.map_err(io_error)?;
        let socket = listener.local_addr().map_err(io_error)?;
        let node_id = self.shared.next_node.fetch_add(1, Ordering::Relaxed);
        let shared = Arc::clone(&self.shared);
        let accept = tokio::spawn(async move { accept_loop(listener, node_id, shared).await });
        self.register_node(
            node_id,
            socket.ip().to_string(),
            socket.port(),
            Listener {
                address: socket.to_string(),
                socket: Some(socket),
                accept: Some(accept.abort_handle()),
            },
        );
        Ok(node_id)
    }

    fn add_memory_node(&self) -> i32 {
        let node_id = self.shared.next_node.fetch_add(1, Ordering::Relaxed);
        let host = format!("broker-{node_id}");
        let listener = Listener {
            address: format!("{host}:9092"),
            socket: None,
            accept: None,
        };
        self.register_node(node_id, host, 9092, listener);
        node_id
    }

    fn register_node(&self, node_id: i32, host: String, port: u16, listener: Listener) {
        self.shared.listeners.lock().insert(node_id, listener);
        self.shared.mutate(|state| {
            state.brokers.push(BrokerNode {
                node_id,
                host,
                port: i32::from(port),
                rack: None,
                online: true,
            });
        });
    }

    /// Remove a broker from the cluster, as decommissioning it does.
    ///
    /// Each partition it led moves to the lowest-numbered live in-sync
    /// replica, or else the lowest-numbered live broker, with its leader
    /// epoch bumped; the broker leaves every replica set. Groups and
    /// transactional IDs it coordinated, and the controller role, move to the
    /// lowest-numbered online broker. Its connections drop, its listener
    /// closes, and Metadata stops listing it. Logs are cluster-wide, so no
    /// record is lost: every broker acts as an in-sync replica.
    ///
    /// Use [`crash`](Self::crash) for a broker that goes away but keeps its
    /// place in the cluster.
    ///
    /// # Errors
    ///
    /// `node_id` is not a broker of this cluster, or is its last one.
    pub fn remove_node(&self, node_id: i32) -> Result<()> {
        let listener = {
            let mut listeners = self.shared.listeners.lock();
            if !listeners.contains_key(&node_id) {
                return Err(KrafkaError::illegal_state(format!(
                    "fake broker: no node {node_id}"
                )));
            }
            if listeners.len() == 1 {
                return Err(KrafkaError::illegal_state(
                    "fake broker: cannot remove the last node",
                ));
            }
            listeners.remove(&node_id)
        };
        if let Some(accept) = listener.and_then(|l| l.accept) {
            accept.abort();
        }
        self.shared.mutate(|state| state.remove_broker(node_id));
        self.crash(node_id);
        self.shared.crashed.lock().remove(&node_id);
        Ok(())
    }

    /// Move partition leaders at random among the online brokers, as a
    /// preferred-leader election after a rolling restart might.
    ///
    /// The same `seed` on the same cluster moves the same leaders. Every
    /// partition whose leader changes gets a bumped leader epoch. Returns
    /// how many partitions changed leader.
    pub fn shuffle_leaders(&self, seed: u64) -> usize {
        self.shared.mutate(|state| state.shuffle_leaders(seed))
    }

    /// A [`KafkaBuilder`](crate::KafkaBuilder) for this cluster: its
    /// bootstrap servers and, for an in-memory cluster, the in-memory
    /// transport.
    pub fn kafka(&self) -> crate::KafkaBuilder {
        let builder = crate::Kafka::builder(self.bootstrap_servers());
        match self.transport {
            Transport::Tcp => builder,
            Transport::Memory => {
                let shared = Arc::downgrade(&self.shared);
                builder.connector(Arc::new(move |address: &str| {
                    let refused = || io::Error::from(io::ErrorKind::ConnectionRefused);
                    let shared = shared.upgrade().ok_or_else(refused)?;
                    let node_id = shared
                        .listeners
                        .lock()
                        .iter()
                        .find(|(_, l)| l.address == address)
                        .map(|(&id, _)| id)
                        .ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::NotFound,
                                format!("no in-memory broker at {address}"),
                            )
                        })?;
                    if shared.crashed.lock().contains(&node_id) {
                        return Err(refused());
                    }
                    let (client, server) = tokio::io::duplex(MEMORY_BUFFER);
                    shared.accept(server, node_id);
                    Ok(client)
                }))
            }
        }
    }

    /// Bootstrap string for every broker, ready to hand to a client builder.
    pub fn bootstrap_servers(&self) -> String {
        self.shared
            .listeners
            .lock()
            .values()
            .map(|l| l.address.as_str())
            .collect::<Vec<_>>()
            .join(",")
    }

    /// Address of one broker by node ID; `None` on an in-memory cluster or
    /// for a node that is not part of the cluster.
    pub fn broker_addr(&self, node_id: i32) -> Option<SocketAddr> {
        self.shared.listeners.lock().get(&node_id)?.socket
    }

    /// Crash a broker: drop every open connection to it and refuse new ones
    /// until [`FakeBroker::restart`]. Its logs and the cluster state are
    /// kept, as a broker's disk is.
    pub fn crash(&self, node_id: i32) {
        self.shared.crashed.lock().insert(node_id);
        if let Some(tasks) = self.shared.open.lock().remove(&node_id) {
            for task in tasks {
                task.abort();
            }
        }
    }

    /// Accept connections to a crashed broker again.
    pub fn restart(&self, node_id: i32) {
        self.shared.crashed.lock().remove(&node_id);
    }

    // -- faults -------------------------------------------------------------

    /// Install a fault and return its handle.
    ///
    /// Faults are checked in registration order and the first one matching a
    /// request applies, so an unlimited fault shadows every later one it
    /// overlaps.
    pub fn inject(&self, fault: Fault) -> FaultHandle {
        let state = Arc::new(FaultState {
            api_key: fault.api_key,
            hits: AtomicU64::new(0),
            fired: Notify::new(),
            observed: Mutex::new(VecDeque::new()),
        });
        self.shared.faults.lock().0.push(ActiveFault {
            remaining: fault.times,
            fault,
            state: Arc::clone(&state),
        });
        FaultHandle {
            state,
            shared: Arc::downgrade(&self.shared),
        }
    }

    /// Apply `hook` to every request for `api_key`: shorthand for
    /// `inject(Fault::new(api_key).then_with(hook))`.
    ///
    /// A second hook for the same API queues behind the first and is reached
    /// once earlier ones run out of firings, so an unlimited hook blocks
    /// anything queued behind it.
    pub fn on<F>(&self, api_key: ApiKey, hook: F) -> FaultHandle
    where
        F: Fn(&RequestInfo) -> Control + Send + Sync + 'static,
    {
        self.inject(Fault::new(api_key).then_with(hook))
    }

    /// Apply `hook` to the next request for `api_key` only.
    pub fn on_once<F>(&self, api_key: ApiKey, hook: F) -> FaultHandle
    where
        F: Fn(&RequestInfo) -> Control + Send + Sync + 'static,
    {
        self.on_times(api_key, 1, hook)
    }

    /// Apply `hook` to the next `times` requests for `api_key`.
    pub fn on_times<F>(&self, api_key: ApiKey, times: u32, hook: F) -> FaultHandle
    where
        F: Fn(&RequestInfo) -> Control + Send + Sync + 'static,
    {
        self.inject(Fault::new(api_key).times(times).then_with(hook))
    }

    /// Remove every fault, including the hooks `on` and its siblings
    /// installed. Their handles keep their hits.
    pub fn clear_faults(&self) {
        self.shared.faults.lock().0.clear();
    }

    // -- observation --------------------------------------------------------

    /// Every request the broker has served, in arrival order.
    pub fn requests(&self) -> Vec<RecordedRequest> {
        self.shared.log.lock().clone()
    }

    /// How many client connections are open now.
    pub fn open_connections(&self) -> u64 {
        self.shared.open_connections.load(Ordering::Relaxed)
    }

    /// How many requests for `api_key` the broker has served.
    pub fn request_count(&self, api_key: ApiKey) -> usize {
        self.shared
            .log
            .lock()
            .iter()
            .filter(|r| r.api_key == api_key)
            .count()
    }

    /// Node IDs that served requests for `api_key`, in arrival order.
    ///
    /// Useful for asserting that a client actually moved to a different broker
    /// after a coordinator or leader change rather than retrying the old one.
    pub fn request_nodes(&self, api_key: ApiKey) -> Vec<i32> {
        self.shared
            .log
            .lock()
            .iter()
            .filter(|r| r.api_key == api_key)
            .map(|r| r.node_id)
            .collect()
    }

    /// Forget every recorded request.
    pub fn clear_requests(&self) {
        self.shared.log.lock().clear();
    }

    /// Wait until `api_key` has been seen at least `count` times, or the
    /// timeout expires.
    ///
    /// Returns `true` if the count was reached. Prefer this to a bare sleep:
    /// it makes the test's real precondition explicit and finishes as soon as
    /// it holds.
    pub async fn wait_for_requests(
        &self,
        api_key: ApiKey,
        count: usize,
        timeout: Duration,
    ) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if self.request_count(api_key) >= count {
                return true;
            }
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Wait until `api_key` has been served by `node_id` at least once, or the
    /// timeout expires.
    ///
    /// Use this instead of [`wait_for_requests`](Self::wait_for_requests) when
    /// the point of the test is *which broker* a request reached. Counting a
    /// request on any node lets a request that was already in flight against
    /// the old node satisfy the wait, so the test stops watching before the
    /// interesting one arrives — a race that only shows up on a loaded machine.
    pub async fn wait_for_request_on_node(
        &self,
        api_key: ApiKey,
        node_id: i32,
        timeout: Duration,
    ) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if self.request_nodes(api_key).contains(&node_id) {
                return true;
            }
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    // -- cluster manipulation ----------------------------------------------

    /// Read or mutate the cluster state directly.
    ///
    /// The escape hatch for anything the named helpers below do not cover. The
    /// state lock is held for the duration of the closure, so no request is
    /// served while it runs.
    ///
    /// A `Fetch` or `ShareFetch` the broker is holding for data is
    /// re-evaluated afterwards, so records appended here reach a waiting
    /// consumer at once.
    pub fn with_state<T>(&self, f: impl FnOnce(&mut ClusterState) -> T) -> T {
        self.shared.mutate(f)
    }

    /// Create a topic with `partitions` partitions, spreading leadership over
    /// the online brokers. Returns `false` if the topic already existed.
    pub fn create_topic(&self, name: &str, partitions: i32) -> bool {
        self.with_state(|s| s.create_topic(name, partitions))
    }

    /// Set what the client may do with `topic`. The broker reports the set
    /// and answers `TOPIC_AUTHORIZATION_FAILED` to what it leaves out:
    /// `Read` for fetches, share fetches and offset commits, `Write` for
    /// produce, `Describe` for metadata, offset lookups, committed offsets
    /// and the KIP-848 and share-group heartbeats that name the topic.
    /// `None` reports nothing and allows everything. Returns `false`
    /// if the topic does not exist.
    ///
    /// ```rust,no_run
    /// use krafka::admin::AclOperation;
    ///
    /// # async fn f() -> krafka::Result<()> {
    /// let broker = krafka::testing::FakeBroker::start().await?;
    /// broker.create_topic("orders", 1);
    /// // The client sees the topic and cannot read it.
    /// let only_describe = [AclOperation::Describe].into_iter().collect();
    /// broker.set_topic_authorized_operations("orders", Some(only_describe));
    /// # Ok(())
    /// # }
    /// ```
    pub fn set_topic_authorized_operations(
        &self,
        topic: &str,
        operations: Option<crate::admin::AclOperations>,
    ) -> bool {
        self.with_state(|s| match s.topics.get_mut(topic) {
            Some(t) => {
                t.authorized_operations = operations;
                true
            }
            None => false,
        })
    }

    /// Delete a topic and everything stored for it. Returns `false` if it did
    /// not exist.
    ///
    /// Creating it again with [`create_topic`](Self::create_topic) gives it a
    /// new topic ID and partitions starting at leader epoch 0 — the
    /// delete-and-recreate a client must not confuse with the old topic.
    pub fn delete_topic(&self, name: &str) -> bool {
        self.with_state(|s| s.delete_topic(name))
    }

    /// The topic ID of `name`, if it exists.
    pub fn topic_id(&self, name: &str) -> Option<[u8; 16]> {
        self.shared
            .cluster
            .lock()
            .topics
            .get(name)
            .map(|t| t.topic_id)
    }

    /// Grow an existing topic to `partitions` partitions, as a
    /// `CreatePartitions` admin call would.
    ///
    /// Returns the number of partitions added; `0` if the topic does not exist
    /// or already has at least that many. Kafka never removes partitions, and
    /// neither does this.
    pub fn add_partitions(&self, topic: &str, partitions: i32) -> usize {
        self.with_state(|s| s.add_partitions(topic, partitions))
    }

    /// Move a partition's leader to `node_id` and bump its leader epoch.
    ///
    /// Returns `false` if the topic-partition does not exist. The epoch bump is
    /// what makes the change visible to a client holding the old epoch: its
    /// next fetch against the old leader is answered with a leader-epoch error
    /// rather than silently succeeding.
    pub fn set_leader(&self, topic: &str, partition: i32, node_id: i32) -> bool {
        self.with_state(|cluster| match cluster.partition_mut(topic, partition) {
            Some(p) => {
                p.move_leader(node_id);
                true
            }
            None => false,
        })
    }

    /// Send consumers of a partition to the follower `replica` (KIP-392), or
    /// back to the leader with `None`.
    ///
    /// The leader then answers a fetch with that replica and no records, and
    /// the replica serves it. Returns `false` if the partition does not exist.
    pub fn set_preferred_read_replica(
        &self,
        topic: &str,
        partition: i32,
        replica: Option<i32>,
    ) -> bool {
        self.with_state(|cluster| {
            cluster
                .partition_mut(topic, partition)
                .map(|p| p.preferred_read_replica = replica)
                .is_some()
        })
    }

    /// Bump a partition's leader epoch without changing the leader.
    ///
    /// Returns `false` if the topic-partition does not exist.
    pub fn bump_leader_epoch(&self, topic: &str, partition: i32) -> bool {
        self.with_state(|cluster| match cluster.partition_mut(topic, partition) {
            Some(p) => {
                p.bump_epoch();
                true
            }
            None => false,
        })
    }

    /// Cut a partition's log back to `offset` and bump its leader epoch, as
    /// an unclean leader election leaves a partition.
    ///
    /// Whole batches are kept, so a batch spanning `offset` goes with
    /// everything after it. The new epoch starts at the new log end, so
    /// `OffsetForLeaderEpoch` reports where each older epoch now ends and a
    /// consumer positioned past the cut rewinds to it (KIP-320). Returns the
    /// new log end, or `None` if the topic-partition does not exist.
    pub fn truncate(&self, topic: &str, partition: i32, offset: i64) -> Option<i64> {
        self.with_state(|cluster| cluster.truncate(topic, partition, offset))
    }

    /// Complete every partition reassignment `AlterPartitionReassignments`
    /// started: each target replica set takes effect, and a leader outside it
    /// moves to the target's first replica. Until then the reassignments are
    /// listed by `ListPartitionReassignments`. Returns how many completed.
    pub fn complete_reassignments(&self) -> usize {
        self.with_state(ClusterState::complete_reassignments)
    }

    /// Point a consumer group's coordinator at `node_id`.
    pub fn set_group_coordinator(&self, group_id: &str, node_id: i32) {
        self.shared
            .cluster
            .lock()
            .group_coordinators
            .insert(group_id.to_string(), node_id);
    }

    /// Point a transactional ID's coordinator at `node_id`.
    pub fn set_txn_coordinator(&self, transactional_id: &str, node_id: i32) {
        self.shared
            .cluster
            .lock()
            .txn_coordinators
            .insert(transactional_id.to_string(), node_id);
    }

    /// Set the cluster controller. `-1` means "no controller elected".
    pub fn set_controller(&self, node_id: i32) {
        self.shared.cluster.lock().controller_id = node_id;
    }

    /// Mark a broker up or down.
    ///
    /// A broker marked down is still listed in Metadata — real Kafka keeps
    /// listing brokers it has lost — but is never chosen as a coordinator, and
    /// coordinator lookups that resolve to it are answered
    /// `COORDINATOR_NOT_AVAILABLE`. Its listener keeps accepting, so this
    /// models a broker that is up but out of the cluster's view rather than one
    /// whose socket is gone.
    pub fn set_broker_online(&self, node_id: i32, online: bool) {
        let mut cluster = self.shared.cluster.lock();
        if let Some(broker) = cluster.brokers.iter_mut().find(|b| b.node_id == node_id) {
            broker.online = online;
        }
    }

    /// Set the rack a broker advertises in Metadata, or `None` for no rack.
    pub fn set_broker_rack(&self, node_id: i32, rack: Option<&str>) {
        let mut cluster = self.shared.cluster.lock();
        if let Some(broker) = cluster.brokers.iter_mut().find(|b| b.node_id == node_id) {
            broker.rack = rack.map(str::to_string);
        }
    }

    /// Report `throttle` as `throttle_time_ms` on every response to `api_key`
    /// (KIP-219); `Duration::ZERO` stops it. The response is still sent at
    /// once: honouring the throttle is the client's job.
    ///
    /// Applies to every API whose response carries the field, including
    /// `Produce`, except `ApiVersions`.
    pub fn set_throttle(&self, api_key: ApiKey, throttle: Duration) {
        let ms = i32::try_from(throttle.as_millis()).unwrap_or(i32::MAX);
        let mut cluster = self.shared.cluster.lock();
        if ms == 0 {
            cluster.throttle_time_ms.remove(&api_key);
        } else {
            cluster.throttle_time_ms.insert(api_key, ms);
        }
    }

    /// Require SASL/PLAIN with these credentials on every connection, as a
    /// `SASL_PLAINTEXT` listener does: `ApiVersions`, `SaslHandshake` and
    /// `SaslAuthenticate` are served, any other request on an
    /// unauthenticated connection closes it, and wrong credentials are
    /// answered with `SASL_AUTHENTICATION_FAILED`.
    pub fn require_sasl_plain(&self, username: &str, password: &str) {
        self.shared.mutate(|s| {
            s.sasl = Some(Sasl::Plain {
                username: username.to_string(),
                password: password.to_string(),
            });
        });
    }

    /// Require SASL/OAUTHBEARER with this bearer token on every connection,
    /// as [`require_sasl_plain`](Self::require_sasl_plain) does for PLAIN.
    /// Another token, or none, is answered with `SASL_AUTHENTICATION_FAILED`.
    ///
    /// Pair it with a token endpoint under the test's control to exercise
    /// [`OidcTokenProvider`](crate::auth::OidcTokenProvider) end to end.
    pub fn require_sasl_oauthbearer(&self, token: &str) {
        self.shared.mutate(|s| {
            s.sasl = Some(Sasl::OAuthBearer {
                token: token.to_string(),
            });
        });
    }

    /// Advertise a SASL lifetime on subsequent handshakes and close
    /// expired sockets on their next request. Zero disables expiration.
    pub fn set_sasl_session_lifetime(&self, lifetime: Duration) {
        self.shared.mutate(|s| {
            s.sasl_session_lifetime_ms = i64::try_from(lifetime.as_millis()).unwrap_or(i64::MAX);
        });
    }

    /// Switch producer-state enforcement on partition leaders on or off.
    ///
    /// On by default, as on every broker: duplicates of any of a producer's
    /// last five batches are acknowledged at their original offset without
    /// being written again, a sequence gap is `OUT_OF_ORDER_SEQUENCE_NUMBER`,
    /// a stale epoch is `INVALID_PRODUCER_EPOCH`, and a transactional write
    /// must match the coordinator's producer ID, epoch and partitions. Off,
    /// every batch is appended as it arrives — the negative control for a
    /// test that relies on de-duplication.
    pub fn set_idempotence(&self, enabled: bool) {
        self.shared.cluster.lock().idempotence = enabled;
    }

    /// Forget the producer state a partition's leader keeps, as log retention
    /// or truncation does. The producer's next write there is treated as one
    /// from a producer the leader has never seen.
    ///
    /// Returns `false` if the topic-partition does not exist.
    pub fn clear_producer_state(&self, topic: &str, partition: i32) -> bool {
        self.with_state(|cluster| match cluster.partition_mut(topic, partition) {
            Some(p) => {
                p.producers.clear();
                true
            }
            None => false,
        })
    }

    /// Hold transaction markers back (`true`), or write every held marker now
    /// and stop holding them (`false`).
    ///
    /// While held, an `EndTxn` leaves its transaction in `PrepareCommit` or
    /// `PrepareAbort`, and the coordinator answers that producer's next
    /// `InitProducerId`, `AddPartitionsToTxn`, `AddOffsetsToTxn`, TV2
    /// `Produce` and a retried `EndTxn` with `CONCURRENT_TRANSACTIONS`, as a
    /// real coordinator does while its markers are in flight.
    pub fn hold_transaction_markers(&self, hold: bool) {
        self.with_state(|cluster| {
            cluster.hold_transaction_markers = hold;
            if !hold {
                let ids: Vec<String> = cluster.transactions.keys().cloned().collect();
                for id in ids {
                    cluster.write_transaction_markers(&id);
                }
            }
        });
    }

    /// Abort the open transaction of `transactional_id` as the coordinator
    /// does when it times out: bump the epoch, which fences the producer, and
    /// write abort markers.
    ///
    /// Returns `false` if no transaction is open for it.
    pub fn abort_transaction(&self, transactional_id: &str) -> bool {
        self.with_state(|cluster| {
            let open = cluster
                .transactions
                .get(transactional_id)
                .is_some_and(BrokerTransaction::is_open);
            if open {
                cluster.fence_transaction(transactional_id);
            }
            open
        })
    }

    /// Make the coordinator forget `transactional_id` and leave its open
    /// transaction on the partitions: a hanging transaction, which blocks
    /// `read_committed` consumers until
    /// [`AdminClient::abort_transaction`](crate::admin::AdminClient::abort_transaction)
    /// writes a marker.
    ///
    /// Returns `false` if the coordinator does not know it.
    pub fn forget_transaction(&self, transactional_id: &str) -> bool {
        self.with_state(|cluster| cluster.transactions.remove(transactional_id).is_some())
    }

    /// The coordinator's state for `transactional_id`, if `InitProducerId`
    /// has run for it.
    pub fn transaction_status(&self, transactional_id: &str) -> Option<TxnStatus> {
        self.shared
            .cluster
            .lock()
            .transactions
            .get(transactional_id)
            .map(|t| t.status)
    }

    /// Advertise a different `ApiVersions` range for one API.
    ///
    /// The broker normally advertises the versions its handlers serve. This
    /// overrides that, so a test can *be* an older broker and exercise the
    /// client's degradation path.
    ///
    /// The handlers still serve only their own versions, so the range given
    /// here must overlap them unless the test expects the request to be
    /// refused before it is sent, which is the usual reason to use this.
    ///
    /// ```ignore
    /// // A broker predating KIP-584's `validate_only` field.
    /// broker.set_api_versions(ApiKey::UpdateFeatures, 0, 0);
    /// ```
    pub fn set_api_versions(&self, api_key: ApiKey, min_version: i16, max_version: i16) {
        self.shared
            .cluster
            .lock()
            .api_version_overrides
            .insert(api_key, (min_version, max_version));
    }

    /// Advertise `api_key` over `range` on broker `node_id` alone, or hide it
    /// there with `None`; the other brokers keep the cluster-wide range.
    ///
    /// A cluster mid-way through a rolling upgrade has brokers that advertise
    /// different versions. A connection reads the range in its handshake, so
    /// this applies to connections opened afterwards.
    ///
    /// ```rust,no_run
    /// # use krafka::testing::{ApiKey, FakeBroker};
    /// # async fn example() -> krafka::Result<()> {
    /// let broker = FakeBroker::start_cluster(3).await?;
    /// // Node 2 predates the KIP-848 consumer protocol.
    /// broker.set_node_api_versions(2, ApiKey::ConsumerGroupHeartbeat, None);
    /// # Ok(()) }
    /// ```
    pub fn set_node_api_versions(&self, node_id: i32, api_key: ApiKey, range: Option<(i16, i16)>) {
        self.shared
            .cluster
            .lock()
            .node_api_version_overrides
            .insert((node_id, api_key), range);
    }

    /// Advertise the API versions a real Kafka release does.
    ///
    /// Each API is advertised over the range the release's recorded
    /// `ApiVersions` answer and this broker both cover. An API the release
    /// does not advertise, or that this broker serves only at versions the
    /// release lacks, is not advertised at all, so the client's own
    /// negotiation takes its older-broker path. Under
    /// [`KafkaVersion::V3_9`] that is the classic group protocol and TV1
    /// transactions; `TxnOffsetCommit` and `UpdateFeatures` are then not
    /// advertised, because this broker serves them only at versions 3.9
    /// predates.
    ///
    /// Ranges set with [`set_api_versions`](Self::set_api_versions) are
    /// clipped the same way. Finalized features stay as the test sets them.
    /// The recordings come from brokers without a client-telemetry plugin,
    /// so the telemetry APIs are not advertised either.
    pub fn emulate(&self, version: KafkaVersion) {
        self.shared.mutate(|state| state.emulated = Some(version));
    }

    /// The KRaft voter set (KIP-853) as `AddRaftVoter` and `RemoveRaftVoter`
    /// left it: replica ID and directory ID, by replica ID.
    pub fn raft_voters(&self) -> Vec<(i32, [u8; 16])> {
        self.shared
            .cluster
            .lock()
            .raft_voters
            .iter()
            .map(|(id, dir)| (*id, *dir))
            .collect()
    }

    /// Act as a cluster with a client-telemetry plugin holding `subscription`
    /// (KIP-714): `GetTelemetrySubscriptions` and `PushTelemetry` are
    /// advertised and answered. `None`, the default, is a cluster without a
    /// plugin: neither API is advertised.
    pub fn set_telemetry(&self, subscription: Option<TelemetrySubscription>) {
        self.shared.mutate(|state| state.telemetry = subscription);
    }

    /// The `PushTelemetry` requests received so far, in arrival order.
    pub fn telemetry_pushes(&self) -> Vec<TelemetryPush> {
        self.shared.cluster.lock().telemetry_pushes.clone()
    }

    /// Cluster-finalized level of a feature (KIP-584), if `UpdateFeatures` has
    /// set one.
    pub fn finalized_feature(&self, feature: &str) -> Option<i16> {
        self.shared
            .cluster
            .lock()
            .finalized_features
            .get(feature)
            .copied()
    }

    /// Finalize `feature` at `level` (KIP-584), as `UpdateFeatures` would; 0
    /// removes it. Connections opened afterwards see it in their handshake.
    ///
    /// ```rust,no_run
    /// # use krafka::testing::FakeBroker;
    /// # async fn example() -> krafka::Result<()> {
    /// let broker = FakeBroker::start().await?;
    /// broker.set_finalized_feature("group.version", 1); // a Kafka 4.x cluster
    /// # Ok(()) }
    /// ```
    pub fn set_finalized_feature(&self, feature: &str, level: i16) {
        let mut cluster = self.shared.cluster.lock();
        if level == 0 {
            cluster.finalized_features.remove(feature);
        } else {
            cluster
                .finalized_features
                .insert(feature.to_string(), level);
        }
        cluster.finalized_features_epoch += 1;
    }

    /// Committed offset for a group's topic-partition, if any.
    pub fn committed_offset(&self, group_id: &str, topic: &str, partition: i32) -> Option<i64> {
        self.shared
            .cluster
            .lock()
            .groups
            .get(group_id)
            .and_then(|g| g.offsets.get(&(topic.to_string(), partition)))
            .map(|c| c.offset)
    }

    /// Every share acknowledgement the broker applied for one partition of
    /// `group_id`, per offset, in the order it applied them.
    pub fn share_acknowledgements(
        &self,
        group_id: &str,
        topic: &str,
        partition: i32,
    ) -> std::collections::BTreeMap<i64, Vec<ShareAckType>> {
        self.shared
            .cluster
            .lock()
            .share_groups
            .get(group_id)
            .and_then(|g| g.partitions.get(&(topic.to_string(), partition)))
            .map(|p| p.acknowledgements.clone())
            .unwrap_or_default()
    }

    /// Share sessions clients closed with the final epoch, in arrival order.
    pub fn share_session_closes(&self) -> Vec<ShareSessionClose> {
        self.shared.cluster.lock().share_session_closes.clone()
    }

    /// Every `ListOffsets` partition lookup the brokers served, in arrival
    /// order.
    pub fn list_offsets_lookups(&self) -> Vec<ListOffsetsLookup> {
        self.shared.cluster.lock().list_offsets_lookups.clone()
    }

    /// Every member named in a `LeaveGroup` request, in arrival order.
    pub fn leave_group_members(&self) -> Vec<LeaveGroupMemberSeen> {
        self.shared.cluster.lock().leave_group_members.clone()
    }

    /// Every `ConsumerGroupHeartbeat` that reached its coordinator, in
    /// arrival order.
    pub fn consumer_group_heartbeats(&self) -> Vec<ConsumerGroupHeartbeatSeen> {
        self.shared.cluster.lock().consumer_group_heartbeats.clone()
    }

    /// Offset the next record appended to a partition will receive, which for
    /// this broker is also the high watermark.
    pub fn next_offset(&self, topic: &str, partition: i32) -> Option<i64> {
        self.shared
            .cluster
            .lock()
            .partition(topic, partition)
            .map(|p| p.next_offset)
    }

    /// Finalize the cluster's `transaction.version` level (KIP-890).
    ///
    /// This is the switch between the two transaction protocols, and it is the
    /// same switch a real cluster uses — the client reads the finalized feature
    /// out of `ApiVersions` and negotiates from it, so nothing here is
    /// special-cased for testing.
    ///
    /// | Level | Protocol | What the client does |
    /// |---|---|---|
    /// | `0` or `1` *(default)* | TV1 | Registers partitions with `AddPartitionsToTxn` and the offsets topic with `AddOffsetsToTxn` before writing |
    /// | `2` | TV2 | Sends neither: `Produce` and `TxnOffsetCommit` carry the transactional ID, and `EndTxn` returns a bumped epoch |
    ///
    /// A fresh broker finalizes nothing, so the default is TV1 — the
    /// conservative protocol, and the one a client must still speak against an
    /// older cluster.
    ///
    /// ```rust,no_run
    /// # use krafka::testing::FakeBroker;
    /// # async fn example() -> krafka::error::Result<()> {
    /// let broker = FakeBroker::start().await?;
    /// broker.set_transaction_version(2); // negotiate KIP-890
    /// # Ok(()) }
    /// ```
    pub fn set_transaction_version(&self, level: i16) {
        let mut cluster = self.shared.cluster.lock();
        cluster
            .finalized_features
            .insert("transaction.version".to_string(), level);
        cluster.finalized_features_epoch += 1;
    }

    /// Producer ID and epoch the coordinator currently holds for a
    /// transactional ID, if `InitProducerId` has run for it.
    ///
    /// The epoch is what proves fencing happened: re-initialising the same
    /// transactional ID must return the same producer ID with a higher epoch,
    /// and under KIP-890 every completed transaction bumps it again.
    pub fn transactional_producer(&self, transactional_id: &str) -> Option<(i64, i16)> {
        self.shared
            .cluster
            .lock()
            .transactions
            .get(transactional_id)
            .map(|t| (t.producer_id, t.producer_epoch))
    }

    /// Whether a transaction is currently open for `transactional_id`.
    pub fn transaction_is_open(&self, transactional_id: &str) -> bool {
        self.shared
            .cluster
            .lock()
            .transactions
            .get(transactional_id)
            .is_some_and(BrokerTransaction::is_open)
    }

    /// Last stable offset of a partition: the first offset a `read_committed`
    /// consumer may not read past.
    ///
    /// Equal to the high watermark when no transaction is open on the
    /// partition, and pinned at the open transaction's first record otherwise.
    pub fn last_stable_offset(&self, topic: &str, partition: i32) -> Option<i64> {
        self.shared
            .cluster
            .lock()
            .partition(topic, partition)
            .map(|p| p.last_stable_offset())
    }

    /// Every record on `topic` that a `read_committed` consumer would see.
    ///
    /// Reads the broker's own log directly: no consumer, no polling, no
    /// timeout.
    ///
    /// Excludes records inside a transaction that aborted, and records inside a
    /// transaction that is still open (they sit at or past the last stable
    /// offset). Control batches — the commit and abort markers themselves —
    /// are never included, as they are never delivered to an application.
    ///
    /// Records are ordered by partition, then by offset. Returns an empty
    /// vector for a topic that does not exist.
    ///
    /// # Errors
    ///
    /// Returns an error only if a stored batch cannot be decoded, which means
    /// the fake broker's own log is corrupt.
    ///
    /// # Example
    ///
    /// The difference between the two accessors *is* the assertion:
    ///
    /// ```rust,ignore
    /// assert_eq!(broker.committed_records("events")?.len(), 3);
    /// assert_eq!(broker.all_records("events")?.len(), 8); // 5 were aborted
    /// ```
    pub fn committed_records(&self, topic: &str) -> Result<Vec<ConsumerRecord>> {
        self.read_records(topic, true)
    }

    /// Every record on `topic`, including those in aborted and still-open
    /// transactions.
    ///
    /// The `read_uncommitted` view. See
    /// [`committed_records`](Self::committed_records).
    ///
    /// # Errors
    ///
    /// As [`committed_records`](Self::committed_records).
    pub fn all_records(&self, topic: &str) -> Result<Vec<ConsumerRecord>> {
        self.read_records(topic, false)
    }

    /// Shared implementation of the two record accessors.
    ///
    /// `committed_only` applies the two filters a `read_committed` fetch does:
    /// stop at the last stable offset, and drop batches belonging to a
    /// transaction that aborted. A batch is part of an aborted transaction when
    /// its producer ID matches an entry and its base offset falls between that
    /// transaction's first offset and its marker — which is exact here, where
    /// the broker knows both, and simpler than the marker-scanning state
    /// machine a client has to run.
    fn read_records(&self, topic: &str, committed_only: bool) -> Result<Vec<ConsumerRecord>> {
        use crate::protocol::RecordBatch;

        let cluster = self.shared.cluster.lock();
        let Some(topic_state) = cluster.topics.get(topic) else {
            return Ok(Vec::new());
        };

        let mut out = Vec::new();
        for (index, partition) in topic_state.partitions.iter().enumerate() {
            let partition_id = i32::try_from(index).unwrap_or(i32::MAX);
            let limit = if committed_only {
                partition.last_stable_offset()
            } else {
                i64::MAX
            };

            for stored in &partition.log {
                let mut buf = stored.clone();
                let batch = RecordBatch::decode(&mut buf)?;
                let base = batch.base_offset;
                let last = base.saturating_add(i64::from(batch.last_offset_delta));

                if last >= limit {
                    continue;
                }
                if batch.attributes.is_control_batch {
                    continue;
                }
                if committed_only
                    && batch.attributes.is_transactional
                    && partition.aborted_transactions.iter().any(
                        |(producer_id, first_offset, marker_offset)| {
                            *producer_id == batch.producer_id
                                && base >= *first_offset
                                && base < *marker_offset
                        },
                    )
                {
                    continue;
                }

                for record in batch.records {
                    out.push(ConsumerRecord {
                        topic: std::sync::Arc::from(topic),
                        partition: partition_id,
                        offset: base.saturating_add(i64::from(record.offset_delta)),
                        timestamp: batch.attributes.timestamp_type.record_timestamp(
                            batch.base_timestamp,
                            batch.max_timestamp,
                            record.timestamp_delta,
                        ),
                        timestamp_type: batch.attributes.timestamp_type,
                        key: record.key,
                        value: record.value,
                        headers: crate::Headers::from_wire(record.headers),
                        leader_epoch: Some(batch.partition_leader_epoch),
                        delivery_count: None,
                        window: 0,
                    });
                }
            }
        }

        Ok(out)
    }

    /// Aborted transactions recorded on a partition, as
    /// `(producer_id, first_offset)`.
    ///
    /// This is exactly what a `read_committed` fetch reports, and what the
    /// consumer uses to drop the aborted data records.
    pub fn aborted_transactions(&self, topic: &str, partition: i32) -> Vec<(i64, i64)> {
        self.shared
            .cluster
            .lock()
            .partition(topic, partition)
            .map(|p| p.aborted_transactions_from(0))
            .unwrap_or_default()
    }
}

/// Seed the calling thread's random draws: backoff jitter, keyless partition
/// choice, broker shuffles and generated member IDs. On a current-thread runtime every client task
/// runs on the calling thread, so one seed fixes them all.
pub fn seed_rng(seed: u64) {
    crate::util::seed_rng(seed);
}

fn io_error(e: io::Error) -> KrafkaError {
    KrafkaError::network(e)
}

async fn accept_loop(listener: TcpListener, node_id: i32, shared: Arc<Shared>) {
    loop {
        match listener.accept().await {
            Ok((stream, peer)) => {
                debug!(node_id, %peer, "fake broker accepted a connection");
                shared.accept(stream, node_id);
            }
            Err(e) => {
                warn!(node_id, "fake broker accept failed: {e}");
                return;
            }
        }
    }
}

/// Serve one connection until the peer closes it or a control hook drops it.
///
/// Requests are handled strictly in order: the response is written before the
/// next frame is read. That matches Kafka's per-connection response ordering
/// and is what makes a delayed response also delay everything behind it.
async fn serve<S>(mut stream: S, node_id: i32, connection: u64, shared: Arc<Shared>) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut authenticated = false;
    let mut session_end = None;
    loop {
        let mut len_buf = [0u8; 4];
        match stream.read_exact(&mut len_buf).await {
            Ok(_) => {}
            // A clean EOF is the client closing the connection, not a failure.
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(e) => return Err(io_error(e)),
        }

        let len = i32::from_be_bytes(len_buf);
        if len < 0 || len as usize > MAX_FRAME_LEN {
            return Err(KrafkaError::protocol_kind(
                crate::error::ProtocolErrorKind::Malformed,
                format!("fake broker: implausible request frame length {len}"),
            ));
        }

        // Grow as bytes arrive rather than pre-sizing from the declared
        // length. `MAX_FRAME_LEN` already bounds the damage, but pre-sizing is
        // the one habit the client's own `read_framed_response` deliberately
        // avoids — a peer that declares a large frame and then dribbles should
        // only ever hold the memory it has actually sent. Modelling that here
        // too keeps the harness from teaching the opposite lesson.
        const CHUNK: usize = 8 * 1024;
        let len = len as usize;
        let mut frame = Vec::with_capacity(len.min(CHUNK));
        let mut chunk = [0u8; CHUNK];
        while frame.len() < len {
            let want = (len - frame.len()).min(CHUNK);
            let read = stream.read(&mut chunk[..want]).await.map_err(io_error)?;
            if read == 0 {
                return Err(io_error(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    format!(
                        "fake broker: peer closed after {} of {len} frame bytes",
                        frame.len()
                    ),
                )));
            }
            frame.extend_from_slice(&chunk[..read]);
        }
        let mut frame = Bytes::from(frame);

        let header = read_request_header(&mut frame)?;
        let api_key = header.api_key;

        let sequence = shared.sequence.fetch_add(1, Ordering::Relaxed);
        let mut info = RequestInfo {
            api_key,
            api_version: header.api_version,
            correlation_id: header.correlation_id,
            client_id: header.client_id.clone(),
            node_id,
            api_call_index: shared.api_call_index(api_key),
            topics: Vec::new(),
            partitions: Vec::new(),
            group: None,
        };
        if shared.faults.lock().watches(api_key) {
            let scope = handlers::request_scope(
                api_key,
                header.api_version,
                &frame,
                &shared.cluster.lock(),
            );
            info.topics = scope.topics;
            info.partitions = scope.partitions;
            info.group = scope.group;
        }
        shared.record(RecordedRequest {
            api_key,
            api_version: header.api_version,
            correlation_id: header.correlation_id,
            client_id: header.client_id.clone(),
            node_id,
            sequence,
            connection,
            at: shared.started.elapsed(),
        });

        if session_end.is_some_and(|end| tokio::time::Instant::now() >= end) {
            return Ok(());
        }
        let (sasl, lifetime) = {
            let state = shared.cluster.lock();
            (state.sasl.clone(), state.sasl_session_lifetime_ms)
        };
        if let Some(sasl) = sasl {
            let mut body = BytesMut::new();
            match api_key {
                ApiKey::ApiVersions => {}
                ApiKey::SaslHandshake => {
                    handlers::sasl_handshake(&mut frame, &sasl, &mut body)?;
                    write_response(&mut stream, &header, &body).await?;
                    continue;
                }
                ApiKey::SaslAuthenticate => {
                    authenticated =
                        handlers::sasl_authenticate(&mut frame, &sasl, lifetime, &mut body)?;
                    if authenticated && lifetime > 0 {
                        session_end = tokio::time::Instant::now()
                            .checked_add(Duration::from_millis(lifetime as u64));
                    }
                    write_response(&mut stream, &header, &body).await?;
                    continue;
                }
                // A real broker closes a connection that skips authentication.
                _ if !authenticated => return Ok(()),
                _ => {}
            }
        }

        let mut control = shared.faults.lock().fire(&info).unwrap_or(Control::Pass);
        control = run_delays(control).await;

        let mut body = BytesMut::new();
        match control {
            Control::Disconnect => return Ok(()),
            Control::Silence => return silence().await,
            Control::Error(code) => {
                handlers::dispatch_error(api_key, header.api_version, &mut frame, code, &mut body)?;
            }
            Control::CorruptRecords => {
                let mut cluster = shared.cluster.lock();
                handlers::dispatch_corrupt(api_key, &mut frame, node_id, &mut cluster, &mut body)?;
            }
            Control::ApplyThen(after) => {
                serve_default(&shared, &header, &frame, node_id, true, &mut body).await?;
                match run_delays(*after).await {
                    Control::Pass => {}
                    Control::Disconnect => return Ok(()),
                    Control::Silence => return silence().await,
                    Control::Error(code) => {
                        body.clear();
                        handlers::dispatch_error(
                            api_key,
                            header.api_version,
                            &mut frame,
                            code,
                            &mut body,
                        )?;
                    }
                    other => {
                        return Err(KrafkaError::protocol_kind(
                            crate::error::ProtocolErrorKind::InvalidValue,
                            format!("fake broker: {other:?} cannot follow Control::ApplyThen"),
                        ));
                    }
                }
            }
            _ => serve_default(&shared, &header, &frame, node_id, false, &mut body).await?,
        }

        let throttle = shared.cluster.lock().throttle(api_key);
        apply_throttle(api_key, header.api_version, throttle, &mut body);
        write_response(&mut stream, &header, &body).await?;
    }
}

/// Frame `body` behind the response header for `header` and write it.
async fn write_response<S>(stream: &mut S, header: &ParsedHeader, body: &[u8]) -> Result<()>
where
    S: AsyncWrite + Unpin,
{
    let mut out = BytesMut::with_capacity(body.len() + 8);
    out.put_i32(0); // placeholder for the frame length
    write_response_header(
        &mut out,
        header.api_key,
        header.api_version,
        header.correlation_id,
    );
    out.put_slice(body);
    let frame_len = i32::try_from(out.len() - 4).map_err(|_| {
        KrafkaError::protocol_kind(
            crate::error::ProtocolErrorKind::Malformed,
            "fake broker: response frame exceeds i32::MAX",
        )
    })?;
    out[0..4].copy_from_slice(&frame_len.to_be_bytes());
    stream.write_all(&out).await.map_err(io_error)?;
    stream.flush().await.map_err(io_error)
}

/// Resolve `Delay` and `DelayThen` into the control that follows them,
/// sleeping outside every lock so other connections keep being served.
async fn run_delays(mut control: Control) -> Control {
    loop {
        match control {
            Control::Delay(d) => {
                tokio::time::sleep(d).await;
                control = Control::Pass;
            }
            Control::DelayThen(d, inner) => {
                tokio::time::sleep(d).await;
                control = *inner;
            }
            other => return other,
        }
    }
}

/// Hold the connection open and answer nothing further. Kafka responses are
/// ordered per connection, so nothing after this could be answered anyway.
async fn silence() -> Result<()> {
    std::future::pending::<()>().await;
    Ok(())
}

/// Serve a request with the default handlers, holding a `Fetch` or
/// `ShareFetch` that has nothing to return until data arrives or its wait
/// runs out. `no_wait` answers at once.
async fn serve_default(
    shared: &Shared,
    header: &ParsedHeader,
    frame: &Bytes,
    node_id: i32,
    no_wait: bool,
    body: &mut BytesMut,
) -> Result<()> {
    let mut poll = handlers::LongPoll {
        expired: no_wait,
        ..handlers::LongPoll::default()
    };
    let mut deadline: Option<tokio::time::Instant> = None;
    loop {
        // Registered before the state is read, so a change that lands between
        // the read and the wait still wakes it.
        let changed = shared.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();

        body.clear();
        let mut request = frame.clone();
        let served = {
            let mut cluster = shared.cluster.lock();
            handlers::dispatch(
                header.api_key,
                header.api_version,
                &mut request,
                node_id,
                header.client_id.as_deref(),
                &mut cluster,
                &mut poll,
                body,
            )?
        };
        match served {
            handlers::Served::Done => break,
            handlers::Served::Wait(max_wait) => {
                let until = *deadline.get_or_insert_with(|| tokio::time::Instant::now() + max_wait);
                tokio::select! {
                    () = &mut changed => {}
                    () = tokio::time::sleep_until(until) => poll.expired = true,
                }
            }
        }
    }
    if !matches!(header.api_key, ApiKey::Fetch | ApiKey::ShareFetch) {
        shared.changed.notify_waiters();
    }
    Ok(())
}

/// Overwrite the leading `throttle_time_ms` of a response body, for the APIs
/// whose body starts with it.
fn apply_throttle(api_key: ApiKey, api_version: i16, throttle_time_ms: i32, body: &mut BytesMut) {
    let leads = api_key
        .leading_throttle_time_min_version()
        .is_some_and(|min| api_version >= min);
    if throttle_time_ms > 0 && leads && body.len() >= 4 {
        body[..4].copy_from_slice(&throttle_time_ms.to_be_bytes());
    }
}

/// Parsed request header, mirroring [`RequestHeader`]'s encoders.
struct ParsedHeader {
    api_key: ApiKey,
    api_version: i16,
    correlation_id: i32,
    client_id: Option<String>,
}

fn read_request_header(buf: &mut Bytes) -> Result<ParsedHeader> {
    let api_key = ApiKey::from_i16(i16::decode(buf)?);
    let api_version = i16::decode(buf)?;
    let correlation_id = i32::decode(buf)?;
    // ClientId uses the standard two-byte length prefix in both header v1 and
    // header v2 — the Kafka spec marks it `flexibleVersions: "none"`.
    let client_id = KafkaString::decode(buf)?.0;
    if RequestHeader::header_version(api_key, api_version) == 2 {
        let _ = TaggedFields::decode(buf)?;
    }
    Ok(ParsedHeader {
        api_key,
        api_version,
        correlation_id,
        client_id,
    })
}

fn write_response_header(
    out: &mut BytesMut,
    api_key: ApiKey,
    api_version: i16,
    correlation_id: i32,
) {
    out.put_i32(correlation_id);
    if ResponseHeader::header_version(api_key, api_version) == 1 {
        // Empty tagged fields: a single zero varint.
        out.put_u8(0);
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod unit_tests {
    use super::*;
    use bytes::Buf;

    fn info(api_key: ApiKey) -> RequestInfo {
        RequestInfo {
            api_key,
            api_version: 8,
            correlation_id: 1,
            client_id: None,
            node_id: 0,
            api_call_index: 0,
            topics: Vec::new(),
            partitions: Vec::new(),
            group: None,
        }
    }

    #[test]
    fn once_hooks_fire_exactly_once_then_fall_through() {
        let broker = FakeBroker::start_in_memory(1);
        broker.on_once(ApiKey::Metadata, |_| {
            Control::Error(ErrorCode::NotController)
        });
        let mut faults = broker.shared.faults.lock();
        let info = info(ApiKey::Metadata);

        assert!(matches!(
            faults.fire(&info),
            Some(Control::Error(ErrorCode::NotController))
        ));
        assert!(faults.fire(&info).is_none(), "the hook must not fire twice");
    }

    #[test]
    fn queued_hooks_are_consumed_in_registration_order() {
        let broker = FakeBroker::start_in_memory(1);
        broker.on_times(ApiKey::Produce, 2, |_| {
            Control::Error(ErrorCode::NotLeaderForPartition)
        });
        broker.on_once(ApiKey::Produce, |_| Control::Disconnect);
        let mut faults = broker.shared.faults.lock();
        let info = info(ApiKey::Produce);

        assert!(matches!(faults.fire(&info), Some(Control::Error(_))));
        assert!(matches!(faults.fire(&info), Some(Control::Error(_))));
        assert!(matches!(faults.fire(&info), Some(Control::Disconnect)));
        assert!(faults.fire(&info).is_none());
    }

    /// The header round-trip must agree with the client's encoder for both a
    /// non-flexible and a flexible API version.
    #[test]
    fn request_headers_round_trip_against_the_client_encoder() {
        for (api_key, version) in [(ApiKey::Metadata, 8i16), (ApiKey::Metadata, 12i16)] {
            let header = RequestHeader::new(api_key, version, 77).with_client_id("krafka-test");
            let mut buf = BytesMut::new();
            header.encode(&mut buf).unwrap();
            let mut buf = buf.freeze();

            let parsed = read_request_header(&mut buf).unwrap();
            assert_eq!(parsed.api_key, api_key);
            assert_eq!(parsed.api_version, version);
            assert_eq!(parsed.correlation_id, 77);
            assert_eq!(parsed.client_id.as_deref(), Some("krafka-test"));
            assert_eq!(buf.remaining(), 0, "header reader left bytes behind");
        }
    }

    #[tokio::test]
    async fn a_started_cluster_advertises_one_address_per_broker() {
        let broker = FakeBroker::start_cluster(3).await.unwrap();
        assert_eq!(broker.bootstrap_servers().split(',').count(), 3);
        assert!(broker.broker_addr(2).is_some());
        assert!(broker.broker_addr(3).is_none());
    }

    #[tokio::test]
    async fn moving_a_leader_bumps_the_epoch() {
        let broker = FakeBroker::start_cluster(2).await.unwrap();
        assert!(broker.create_topic("orders", 1));

        let before = broker.with_state(|s| {
            let p = s.partition("orders", 0).expect("partition exists");
            (p.leader, p.leader_epoch)
        });
        assert_eq!(before, (0, 0));

        assert!(broker.set_leader("orders", 0, 1));
        let after = broker.with_state(|s| {
            let p = s.partition("orders", 0).expect("partition exists");
            (p.leader, p.leader_epoch)
        });
        assert_eq!(after, (1, 1));

        assert!(!broker.set_leader("missing", 0, 1));
    }
}

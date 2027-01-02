//! Kafka consumer.
//!
//! [`Consumer`] reads records from assigned partitions — through a consumer
//! group (classic or KIP-848 protocol) or a manual [`assign`](Consumer::assign)
//! — and commits offsets.
//!
//! # Position and delivery
//!
//! A partition's position is the offset of the next record the consumer will
//! hand to the application. It advances only when records are returned from
//! [`poll`](Consumer::poll), [`recv`](Consumer::recv) or the
//! [stream](Consumer::stream),
//! after deserialization. Records fetched ahead of that stay buffered and do
//! not move it. [`commit`](Consumer::commit) commits the positions;
//! committing never moves them.
//!
//! `poll`, `recv` and the [stream](Consumer::stream) are cancel safe; each
//! method's `# Cancel safety` section says what dropping it does.
//!
//! # Delivery semantics
//!
//! At-least-once by default: auto-commit commits the positions, which cover
//! the records already returned — not necessarily processed. To commit only
//! processed records, disable auto-commit and call [`Consumer::commit`] after
//! processing.

mod assignor;
mod builder;
mod config;
pub(crate) use config::{wire_i32, wire_size};
mod fetch_session;
mod fetcher;
mod group;
mod group_metadata;
mod offset;
mod offsets;
mod pattern;
mod rebalance;
mod record;
pub(crate) mod refusal;
mod state;
mod stream;
mod tracker;
mod typed;

pub mod compacted;

pub use builder::ConsumerBuilder;
pub use compacted::{
    CompactedEntry, CompactedTable, CompactedTableClearListener, CompactedTableSnapshot,
    CompactedTopicConsumer, TableChange,
};
pub(crate) use config::ConsumerConfig;
pub use config::{
    AutoOffsetReset, GroupProtocol, IsolationLevel, MAX_PARTITION_LAG_SERIES,
    PartitionAssignmentStrategy,
};
pub(crate) use group::{awaits_coordinator, is_coordinator_retriable};
pub use group_metadata::ConsumerGroupMetadata;
pub use offset::OffsetAndMetadata;
pub use pattern::{SubscriptionPattern, TopicPattern};
pub use rebalance::{ConsumerRebalanceListener, NoOpRebalanceListener};
pub use record::{ConsumerRecord, TimestampType, TopicPartition};
pub use stream::ConsumerStream;
pub use tracker::{InFlight, OffsetTracker};
pub use typed::TypedConsumer;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::time::Instant;

use ahash::{AHashMap as HashMap, AHashSet as HashSet};
use bytes::Bytes;
use parking_lot::Mutex as SyncMutex;
use std::borrow::Borrow;
use std::collections::{HashMap as StdHashMap, HashSet as StdHashSet};
use tracing::{Instrument, debug, info, warn};

use crate::client::{CloseOptions, GroupMembershipOperation, Kafka};
use crate::error::{KrafkaError, Result};
use crate::metadata::{BrokerInfo, ClusterMetadata, TopicInfo};
use crate::metrics::{
    ClientInstanceId, ConsumerRecorder, GroupHealth, Health, Metrics, MetricsSource,
};
use crate::network::ConnectionPool;
use crate::protocol::{validate_topic_name, validate_topic_names};
use crate::telemetry::{ClientType, Telemetry};
use crate::util::validate_timestamp;
use crate::{Offset, PartitionId};

use group::GroupCoordinator;
use offsets::CommitRequestOffsets;
use rebalance::ErasedRebalanceListener;
use state::{DeliveryGuard, OffsetReset, PartitionKey, SubscriptionKind, SubscriptionState};

/// Cluster metadata snapshot returned by [`Consumer::fetch_metadata`].
#[non_exhaustive]
#[derive(Debug, Clone)]
pub struct FetchMetadataResult {
    /// All brokers known to the cluster.
    pub brokers: Vec<BrokerInfo>,
    /// The requested topic if found, or every cached topic when called with
    /// `None`.
    pub topics: Vec<TopicInfo>,
}

/// What [`Consumer::lag`] reports for one assigned partition, from the
/// watermarks cached by fetch responses (no request is sent).
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionLag {
    /// The offset of the next record the consumer will hand out.
    pub position: Option<Offset>,
    /// The log start offset.
    pub log_start_offset: Option<Offset>,
    /// The high watermark.
    pub high_watermark: Option<Offset>,
    /// The last stable offset (Fetch v4+); the readable end under
    /// `read_committed`.
    pub last_stable_offset: Option<Offset>,
    /// Records between the position and the readable end offset (the last
    /// stable offset under `read_committed`, else the high watermark).
    /// `None` until both are known.
    pub lag: Option<u64>,
    /// Whether the cached watermarks are older than
    /// [`lag_staleness_threshold`](ConsumerBuilder::lag_staleness_threshold).
    pub stale: bool,
}

/// A position being committed for one partition.
///
/// The leader epoch is stored with the offset and returned by `OffsetFetch`,
/// so the next owner of the partition can check the log still contains that
/// `(offset, epoch)` pair (KIP-320).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct CommitPosition {
    /// Next offset the group should read from.
    pub offset: Offset,
    /// Leader epoch of the record before `offset`, or `-1` when unknown (a
    /// position from a seek or a reset).
    pub leader_epoch: i32,
    /// Optional application metadata stored with the offset.
    pub metadata: Option<String>,
}

/// Whether a commit was refused only because this member's group membership
/// is changing or gone: the offsets belong to a generation that has ended.
fn membership_changed(error: &KrafkaError) -> bool {
    matches!(
        error,
        KrafkaError::Broker {
            code: crate::error::ErrorCode::UnknownMemberId
                | crate::error::ErrorCode::IllegalGeneration
                | crate::error::ErrorCode::RebalanceInProgress
                | crate::error::ErrorCode::FencedMemberEpoch
                | crate::error::ErrorCode::StaleMemberEpoch,
            ..
        }
    )
}

/// How long `Consumer::close` may take without a timeout of its own.
const DEFAULT_CLOSE_TIMEOUT: Duration = Duration::from_secs(30);

/// A committed position read back from the coordinator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct CommittedPosition {
    /// The committed offset.
    pub offset: Offset,
    /// Leader epoch stored with it, or `-1` if the group never committed one.
    pub leader_epoch: i32,
}

/// A Kafka consumer, built with [`Kafka::consumer`].
///
/// `Consumer` is `Send + Sync`; share it across tasks with `Arc`. The
/// subscription state lock is never held across an `.await`.
pub struct Consumer {
    config: Arc<ConsumerConfig>,
    pending: tokio::sync::Mutex<fetcher::PendingFetches>,
    metadata: Arc<ClusterMetadata>,
    pool: Arc<ConnectionPool>,
    /// Subscription, assignment and per-partition positions and buffers.
    state: Arc<SyncMutex<SubscriptionState>>,
    /// Serialises offset commits, retries included, so they leave in call
    /// order. This gate guards no subscription state.
    commit_gate: Arc<tokio::sync::Mutex<()>>,
    closed: Arc<AtomicBool>,
    /// Set by [`Consumer::wakeup`], cleared by the `poll()` that observes it.
    /// A flag as well as a `Notify`, so a `wakeup()` that lands before
    /// `poll()` is called still takes effect.
    wakeup_flag: AtomicBool,
    /// Wakes a `poll()` parked on a fetch or an idle wait.
    wakeup_notify: tokio::sync::Notify,
    /// Wake the scheduler to plan from a changed assignment or position.
    fetch_changed: tokio::sync::Notify,
    group_coordinator: Option<Arc<GroupCoordinator>>,
    metrics: Arc<ConsumerRecorder>,
    /// Where `metrics()` and the KIP-714 reporter read from.
    metrics_source: Arc<MetricsSource>,
    /// The KIP-714 reporter.
    telemetry: Telemetry,
    rebalance_listener: Arc<dyn ErasedRebalanceListener>,
    interceptor: Arc<dyn crate::interceptor::ConsumerInterceptor>,
    /// Applied to every record key before it is returned (`key.deserializer`).
    key_deserializer: Option<Arc<dyn crate::serdes::Deserializer>>,
    /// Applied to every record value before it is returned
    /// (`value.deserializer`).
    value_deserializer: Option<Arc<dyn crate::serdes::Deserializer>>,
}

// Accessors that read the state mutex keep their `async` signature; the
// public API shape is settled separately.
#[allow(clippy::unused_async)]
impl Consumer {
    /// Create a consumer on `kafka`'s pool. Contacts no broker.
    fn new(kafka: &Kafka, config: ConsumerConfig) -> Self {
        let pool = Arc::clone(kafka.pool());
        let metadata = Arc::clone(kafka.metadata());
        let group_coordinator = config.group_id.as_ref().map(|group_id| {
            Arc::new(
                GroupCoordinator::new(
                    group_id.clone(),
                    pool.clone(),
                    metadata.clone(),
                    config.session_timeout,
                    config.heartbeat_interval,
                    // The rebalance timeout is max.poll.interval.ms, as in Java.
                    config.max_poll_interval,
                )
                .with_assignor_strategies(config.partition_assignment_strategies.clone())
                .with_group_instance_id(config.group_instance_id.clone())
                .with_client_rack(config.client_rack.clone())
                .with_isolation_level(config.isolation_level.to_i8())
                .with_group_protocol(config.group_protocol)
                .with_server_assignor(config.group_remote_assignor.clone()),
            )
        });

        info!(group_id = ?config.group_id, "consumer created");
        let metrics = Arc::new(ConsumerRecorder::new(if group_coordinator.is_some() {
            config.max_poll_interval
        } else {
            Duration::ZERO
        }));
        let metrics_source = MetricsSource::consumer(kafka, Arc::clone(&metrics));
        let state = Arc::new(SyncMutex::new(SubscriptionState::default()));
        let closed = Arc::new(AtomicBool::new(false));
        metrics_source.set_probe(ConsumerProbe {
            state: Arc::clone(&state),
            group: group_coordinator.clone(),
            closed: Arc::clone(&closed),
            isolation_level: config.isolation_level,
            lag_series: config.partition_lag_series,
        });
        let telemetry = Telemetry::start(
            config.metrics_push,
            kafka,
            ClientType::Consumer,
            Arc::clone(&metrics_source),
        );

        Self {
            config: Arc::new(config),
            pending: tokio::sync::Mutex::default(),
            metadata,
            pool,
            state,
            commit_gate: Arc::new(tokio::sync::Mutex::new(())),
            closed,
            wakeup_flag: AtomicBool::new(false),
            wakeup_notify: tokio::sync::Notify::new(),
            fetch_changed: tokio::sync::Notify::new(),
            group_coordinator,
            metrics,
            metrics_source,
            telemetry,
            rebalance_listener: Arc::new(NoOpRebalanceListener),
            interceptor: Arc::new(crate::interceptor::NoOpConsumerInterceptor),
            key_deserializer: None,
            value_deserializer: None,
        }
    }

    /// Subscribe to topics, replacing the current subscription.
    ///
    /// With a `group_id` the next [`poll`](Self::poll) joins the group (or
    /// rejoins it with the new subscription). Without one, the consumer
    /// assigns itself every partition of the topics and keeps following
    /// cluster metadata: topics created later and partitions added later are
    /// picked up.
    ///
    /// Takes any collection of topic names: `["a", "b"]`, `&topics`,
    /// `vec![String::from("a")]`.
    pub async fn subscribe(&self, topics: impl IntoIterator<Item = impl AsRef<str>>) -> Result<()> {
        let topics: Vec<String> = topics.into_iter().map(|t| t.as_ref().to_string()).collect();
        validate_topic_names(topics.iter().map(String::as_str))?;
        self.apply_topic_subscription(topics, Some(SubscriptionKind::Names))
            .await?;
        Ok(())
    }

    /// Subscribe to every topic whose whole name matches `pattern`,
    /// replacing the current subscription.
    ///
    /// The consumer matches the pattern itself against the cluster's topic
    /// list, so this works with and without a `group_id`, under either group
    /// protocol, on every supported broker. Internal topics
    /// (`__consumer_offsets`, `__transaction_state`) never match.
    ///
    /// The pattern is evaluated before this returns, then again once per
    /// `metadata_max_age` and as soon as a fetch finds a matched topic gone.
    /// A topic created later that matches is added; a deleted one is
    /// dropped. A group member rejoins (classic) or sends its new topic list
    /// (KIP-848) when the matched set changes, without leaving the group;
    /// partitions of topics the old and the new subscription both cover are
    /// kept under cooperative and KIP-848 assignment.
    ///
    /// ```rust,no_run
    /// # async fn example(consumer: &krafka::consumer::Consumer) -> krafka::Result<()> {
    /// use krafka::consumer::TopicPattern;
    ///
    /// consumer.subscribe_pattern(TopicPattern::new("orders-.*")?).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// The error of the first metadata fetch, if it fails; the pattern stays
    /// subscribed and is evaluated again on the next poll.
    pub async fn subscribe_pattern(&self, pattern: TopicPattern) -> Result<()> {
        debug!(pattern = pattern.as_str(), "Subscribing to topic pattern");
        // Only the kind changes here; the forced evaluation installs the
        // matched set through the one subscription path, so the group never
        // sees an empty interim subscription.
        self.state
            .lock()
            .begin_subscription(SubscriptionKind::ClientPattern(pattern));
        self.refresh_pattern_subscription(true).await
    }

    /// Subscribe to the topics the group coordinator matches with `pattern`,
    /// replacing the current subscription.
    ///
    /// The broker evaluates the pattern (RE2J syntax, whole topic names),
    /// including against topics created later, and assigns what matches; the
    /// client sends it and never parses it. Needs a `group_id`,
    /// [`GroupProtocol::Consumer`] and a broker that supports
    /// `ConsumerGroupHeartbeat` v1 (Kafka 4.0+). The switch happens without
    /// leaving the group.
    ///
    /// ```rust,no_run
    /// # async fn example(consumer: &krafka::consumer::Consumer) -> krafka::Result<()> {
    /// use krafka::consumer::SubscriptionPattern;
    ///
    /// consumer
    ///     .subscribe_broker_pattern(SubscriptionPattern::new("orders-.*")?)
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// [`KrafkaError::IllegalState`] without a `group_id` or under the classic
    /// protocol; nothing changes. A pattern the coordinator rejects, or a
    /// coordinator without `ConsumerGroupHeartbeat` v1, fails the next
    /// [`poll`](Self::poll).
    pub async fn subscribe_broker_pattern(&self, pattern: SubscriptionPattern) -> Result<()> {
        let Some(coordinator) = self
            .group_coordinator
            .as_ref()
            .filter(|c| !c.is_classic_protocol())
        else {
            return Err(KrafkaError::illegal_state(
                "a broker-side subscription pattern needs a consumer group on the KIP-848 \
                 consumer protocol (`GroupProtocol::Auto` on Kafka 4.0+, or \
                 `GroupProtocol::Consumer`); use `subscribe_pattern` for client-side matching",
            ));
        };
        {
            let mut state = self.state.lock();
            state.begin_subscription(SubscriptionKind::BrokerPattern(pattern.clone()));
            state.subscription.clear();
        }
        coordinator.note_poll();
        coordinator.set_subscription(Vec::new());
        coordinator.set_subscription_regex(Some(pattern.as_str().to_string()));
        debug!(
            pattern = pattern.as_str(),
            "Subscribed to broker-side topic pattern"
        );
        Ok(())
    }

    /// The one path that installs a topic-name subscription.
    ///
    /// `new_kind` is `Some` for a subscribe call: it starts a new
    /// subscription (a new generation). `None` re-applies the current kind
    /// with a new matched set, and is dropped when `expected_generation`
    /// no longer matches, so a pattern re-evaluation never overwrites a
    /// subscribe that raced it. Returns whether it was applied.
    async fn apply_topic_subscription_at(
        &self,
        topics: Vec<String>,
        new_kind: Option<SubscriptionKind>,
        expected_generation: Option<u64>,
    ) -> Result<bool> {
        let group_less = self.group_coordinator.is_none();
        {
            let mut state = self.state.lock();
            match (new_kind, expected_generation) {
                (Some(kind), _) => {
                    state.begin_subscription(kind);
                }
                (None, Some(generation)) if state.generation != generation => return Ok(false),
                (None, _) => {}
            }
            state.subscription = topics.iter().cloned().collect();
            if group_less {
                let standalone: HashSet<String> = if state.kind == SubscriptionKind::Names {
                    // An explicit subscribe takes the topic back from `assign`.
                    for topic in &topics {
                        state.manual_topics.remove(topic);
                    }
                    topics.iter().cloned().collect()
                } else {
                    topics
                        .iter()
                        .filter(|t| !state.manual_topics.contains(*t))
                        .cloned()
                        .collect()
                };
                state.standalone_topics = standalone;
                state.standalone_resolved = None;
            }
        }
        if !topics.is_empty() {
            let names: Vec<&str> = topics.iter().map(String::as_str).collect();
            self.metadata.refresh_for_topics(Some(&names)).await?;
        }

        if let Some(ref coordinator) = self.group_coordinator {
            coordinator.note_poll();
            coordinator.set_subscription_regex(None);
            coordinator.set_subscription(topics.clone());
            // A classic member that owns nothing has nothing to revoke first,
            // so its join can start now, on its own task; poll applies it.
            if coordinator.is_classic_protocol()
                && self.state.lock().assigned_count() == 0
                && coordinator.needs_rejoin()
            {
                coordinator.spawn_rejoin(true);
            }
        } else {
            self.resolve_standalone_subscription(true).await?;
        }
        debug!("Subscribed to topics: {:?}", topics);
        Ok(true)
    }

    /// [`apply_topic_subscription_at`](Self::apply_topic_subscription_at)
    /// for a subscribe call.
    async fn apply_topic_subscription(
        &self,
        topics: Vec<String>,
        kind: Option<SubscriptionKind>,
    ) -> Result<bool> {
        self.apply_topic_subscription_at(topics, kind, None).await
    }

    /// Assign partitions of one topic manually, replacing that topic's
    /// previous manual assignment. Not available with a `group_id`.
    ///
    /// New partitions start at a configured initial offset, else at the reset
    /// `auto_offset_reset` asks for, resolved by the next poll.
    pub async fn assign(&self, topic: &str, partitions: Vec<PartitionId>) -> Result<()> {
        validate_topic_name(topic)?;
        if self.group_coordinator.is_some() {
            return Err(KrafkaError::illegal_state(
                "cannot use manual partition assignment with consumer group subscription",
            ));
        }
        self.metadata.refresh_for_topics(Some(&[topic])).await?;
        {
            let mut state = self.state.lock();
            let keep: HashSet<PartitionId> = partitions.iter().copied().collect();
            let dropped: Vec<PartitionKey> = state
                .assigned_keys()
                .into_iter()
                .filter(|(t, p)| t == topic && !keep.contains(p))
                .collect();
            state.remove_partitions(&dropped);
            state.add_partitions(partitions.iter().map(|&p| (topic.to_string(), p)));
            state.subscription.insert(topic.to_string());
            // The caller owns this topic's partition list from here on; the
            // metadata-driven resolver must not widen it again, and a
            // pattern must not add it back.
            state.standalone_topics.remove(topic);
            state.manual_topics.insert(topic.to_string());
        }
        self.fetch_changed.notify_waiters();
        self.update_gauges();
        debug!(topic, ?partitions, "assigned partitions");
        Ok(())
    }

    /// Move an assigned partition's position to `offset`. Buffered records of
    /// the partition are dropped; the next poll fetches from `offset`.
    ///
    /// # Errors
    ///
    /// [`KrafkaError::IllegalState`] when the partition is not assigned;
    /// nothing is stored.
    pub async fn seek(&self, topic: &str, partition: PartitionId, offset: Offset) -> Result<()> {
        self.state
            .lock()
            .seek(&(topic.to_string(), partition), offset)?;
        self.fetch_changed.notify_waiters();
        self.metrics.record_seek(1);
        self.update_gauges();
        debug!(topic, partition, offset, "seek");
        Ok(())
    }

    /// Seek several partitions at once. Either every partition is assigned
    /// and all are moved, or none is.
    ///
    /// # Errors
    ///
    /// [`KrafkaError::IllegalState`] when any partition is not assigned.
    pub async fn seek_many<P, O>(&self, offsets: impl IntoIterator<Item = (P, O)>) -> Result<()>
    where
        P: Borrow<TopicPartition>,
        O: Borrow<Offset>,
    {
        let offsets: Vec<(PartitionKey, Offset)> = offsets
            .into_iter()
            .map(|(tp, offset)| {
                let tp = tp.borrow();
                ((tp.topic.clone(), tp.partition), *offset.borrow())
            })
            .collect();
        {
            let mut state = self.state.lock();
            if let Some(((topic, partition), _)) =
                offsets.iter().find(|(key, _)| !state.is_assigned(key))
            {
                return Err(KrafkaError::illegal_state(format!(
                    "no current assignment for partition {topic}-{partition}"
                )));
            }
            for (key, offset) in &offsets {
                state.seek(key, *offset)?;
            }
        }
        self.fetch_changed.notify_waiters();
        self.metrics.record_seek(offsets.len() as u64);
        self.update_gauges();
        Ok(())
    }

    /// Move an assigned partition to the start of its retained log. The
    /// offset is resolved with `ListOffsets` (earliest) by the next poll, or
    /// by [`position`](Self::position).
    ///
    /// # Errors
    ///
    /// [`KrafkaError::IllegalState`] when the partition is not assigned.
    pub async fn seek_to_beginning(&self, topic: &str, partition: PartitionId) -> Result<()> {
        self.state
            .lock()
            .request_reset(&(topic.to_string(), partition), OffsetReset::Earliest)?;
        self.fetch_changed.notify_waiters();
        self.metrics.record_seek(1);
        Ok(())
    }

    /// Move an assigned partition to the end of its log, so only records
    /// produced afterwards are delivered. Resolved with `ListOffsets` (latest)
    /// by the next poll, or by [`position`](Self::position).
    ///
    /// # Errors
    ///
    /// [`KrafkaError::IllegalState`] when the partition is not assigned.
    pub async fn seek_to_end(&self, topic: &str, partition: PartitionId) -> Result<()> {
        self.state
            .lock()
            .request_reset(&(topic.to_string(), partition), OffsetReset::Latest)?;
        self.fetch_changed.notify_waiters();
        self.metrics.record_seek(1);
        Ok(())
    }

    /// Seek an assigned partition to the first record whose timestamp is at
    /// or after `timestamp_ms`.
    ///
    /// # Errors
    ///
    /// [`KrafkaError::IllegalState`] when the partition is not assigned;
    /// [`KrafkaError::NoOffset`] when no record is that new;
    /// [`KrafkaError::Config`] for a negative timestamp; lookup failures.
    pub async fn seek_to_timestamp(
        &self,
        topic: &str,
        partition: PartitionId,
        timestamp_ms: i64,
    ) -> Result<()> {
        validate_timestamp(timestamp_ms)?;
        if !self
            .state
            .lock()
            .is_assigned(&(topic.to_string(), partition))
        {
            return Err(KrafkaError::illegal_state(format!(
                "no current assignment for partition {topic}-{partition}"
            )));
        }
        let offset = self.list_offset(topic, partition, timestamp_ms).await?;
        if offset < 0 {
            return Err(KrafkaError::no_offset(vec![(topic.to_string(), partition)]));
        }
        self.seek(topic, partition, offset).await
    }

    /// The earliest offset whose timestamp is at or after `timestamp`, for
    /// each partition. Every partition is in the result: `Ok(-1)` when no
    /// record is that new, `Err` when it could not be resolved or the
    /// timestamp is negative.
    pub async fn offsets_for_times(
        &self,
        partitions: &[(&str, PartitionId)],
        timestamp: i64,
    ) -> StdHashMap<(String, PartitionId), Result<Offset>> {
        let mut result: StdHashMap<(String, PartitionId), Result<Offset>> = StdHashMap::new();
        let mut valid: Vec<PartitionKey> = Vec::with_capacity(partitions.len());
        for &(topic, partition) in partitions {
            match validate_topic_name(topic).and_then(|()| validate_timestamp(timestamp)) {
                Ok(()) => valid.push((topic.to_string(), partition)),
                Err(e) => {
                    result.insert((topic.to_string(), partition), Err(e));
                }
            }
        }
        if !valid.is_empty() {
            result.extend(self.list_offsets(&Self::by_topic(&valid), timestamp).await);
        }
        result
    }

    /// [`offsets_for_times`](Self::offsets_for_times) for every partition of
    /// one topic. The partitions are read from the cluster, not from the
    /// metadata cache, so ones added a moment ago are included.
    ///
    /// # Errors
    ///
    /// Returns an error if the topic is unknown after the refresh, or for a
    /// negative timestamp.
    pub async fn offsets_for_times_for_topic(
        &self,
        topic: &str,
        timestamp: i64,
    ) -> Result<StdHashMap<PartitionId, Result<Offset>>> {
        validate_topic_name(topic)?;
        validate_timestamp(timestamp)?;
        self.metadata.force_refresh(Some(&[topic])).await?;
        let info = self
            .metadata
            .topic(topic)
            .ok_or_else(|| KrafkaError::unknown_topic(topic))?;
        let mut grouped = HashMap::new();
        grouped.insert(
            topic.to_string(),
            info.partitions.values().map(|p| p.partition).collect(),
        );
        Ok(self
            .list_offsets(&grouped, timestamp)
            .await
            .into_iter()
            .map(|((_, p), result)| (p, result))
            .collect())
    }

    /// The low (log start) and high watermarks of a partition, from two
    /// concurrent `ListOffsets` lookups.
    pub async fn fetch_watermarks(
        &self,
        topic: &str,
        partition: PartitionId,
    ) -> Result<(Offset, Offset)> {
        validate_topic_name(topic)?;
        let (low, high) = tokio::join!(
            self.list_offset(topic, partition, -2),
            self.list_offset(topic, partition, -1),
        );
        Ok((low?, high?))
    }

    /// A snapshot of cluster metadata.
    ///
    /// `Some(topic)` asks the cluster about that topic, whatever its cached
    /// age, so partitions added a moment ago are included. `None` returns the
    /// shared cache without a request; it is empty of topics until the client
    /// uses one. Use the admin client's `list_topics` for full discovery.
    pub async fn fetch_metadata(&self, topic: Option<&str>) -> Result<FetchMetadataResult> {
        if let Some(name) = topic {
            validate_topic_name(name)?;
            self.metadata.force_refresh(Some(&[name])).await?;
        }
        let topics = match topic {
            Some(name) => self.metadata.topic(name).into_iter().collect(),
            None => self.metadata.topics(),
        };
        Ok(FetchMetadataResult {
            brokers: self.metadata.brokers(),
            topics,
        })
    }

    /// Poll for records, waiting up to `timeout`.
    ///
    /// Returns as soon as records are available — buffered ones at once,
    /// without a round trip — at most
    /// [`max_poll_records`](ConsumerBuilder::max_poll_records) of them, or an
    /// empty batch after `timeout`. Group membership is maintained here:
    /// rebalances are applied, listener callbacks run, and auto-commit
    /// happens.
    ///
    /// Each broker has at most one outstanding fetch. A slow broker does
    /// not delay records from another. Requests survive a timeout or wakeup,
    /// and drained partitions can fetch again while you process the batch.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe. Records leave the buffer, and positions
    /// move, only at the synchronous point where the call returns them: a
    /// dropped call returns nothing and loses nothing, and the next call
    /// returns the records it would have.
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # async fn example(kafka: krafka::Kafka) -> krafka::Result<()> {
    /// let consumer = kafka.consumer("my-group").build().await?;
    /// consumer.subscribe(["my-topic"]).await?;
    ///
    /// loop {
    ///     for record in consumer.poll(std::time::Duration::from_secs(1)).await? {
    ///         println!("Received: {record:?}");
    ///     }
    /// }
    /// # }
    /// ```
    pub async fn poll(&self, timeout: Duration) -> Result<Vec<ConsumerRecord>> {
        self.poll_with(timeout, |max| std::future::ready(self.deliver(max)))
            .await
    }

    async fn poll_with<T, F: Future<Output = Result<Vec<T>>>>(
        &self,
        timeout: Duration,
        deliver: impl Fn(usize) -> F,
    ) -> Result<Vec<T>> {
        let max = self.config.max_poll_records;
        let span = self.poll_span();
        let result = self
            .poll_records(max, timeout, &deliver)
            .instrument(span.clone())
            .await;
        crate::tracing_ext::record_poll_outcome(&span, result.as_ref().map(Vec::len));
        result
    }

    /// The `poll` span of one `poll`/`recv`, named after the subscription's
    /// topic when it has exactly one.
    fn poll_span(&self) -> tracing::Span {
        let span = crate::tracing_ext::poll_span(
            self.config.group_id.as_deref(),
            self.metrics_source.client_id(),
        );
        if !span.is_disabled() {
            if let Some(id) = self.metrics_source.cluster_id() {
                span.record("kafka.cluster.id", id);
            }
            let state = self.state.lock();
            crate::tracing_ext::record_destination(
                &span,
                "poll",
                state.subscription.iter().map(String::as_str),
            );
        }
        span
    }

    /// Poll for at most `max` records.
    async fn poll_records<T, F: Future<Output = Result<Vec<T>>>>(
        &self,
        max: usize,
        timeout: Duration,
        deliver: &impl Fn(usize) -> F,
    ) -> Result<Vec<T>> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(KrafkaError::closed("consumer is closed"));
        }
        if self.wakeup_flag.swap(false, Ordering::AcqRel) {
            return Err(KrafkaError::Wakeup);
        }
        let _polling = self.metrics.polling.enter();
        let _round = self.metrics.poll_round();
        let _poll_timer = self.metrics.poll_latency.start();
        self.metrics.polls.inc();
        let deadline = Instant::now() + timeout;

        if self.maintain_group(timeout).await? {
            self.metrics.empty_polls.inc();
            return Ok(Vec::new());
        }

        loop {
            if self.delivery_interrupted() {
                break;
            }
            let records = deliver(max).await?;
            if !records.is_empty() {
                return Ok(records);
            }

            if self.delivery_interrupted() {
                break;
            }
            // Found by the heartbeat task while this poll was parked.
            if let Some(error) = self
                .group_coordinator
                .as_ref()
                .and_then(|group| group.take_fatal_error())
            {
                return Err(error);
            }
            self.returned(self.check_topic_refusals(deadline).await)?;
            self.returned(self.update_positions(None).await)?;
            self.returned(self.validate_positions().await)?;

            let buffered = self.state.lock().buffered_count();
            let cap = self.config.max_buffered_records;
            if cap.is_some_and(|cap| buffered >= cap) {
                // Only records of paused partitions can be left buffered here.
                debug!(buffered, cap, "Buffer cap reached, skipping fetch");
                break;
            }
            // Decode one poll's worth plus what the buffer has room for, so
            // the next call — a `poll`, or the next `recv` — is often served
            // without a round trip. The rest of a large response stays
            // undecoded until it is wanted.
            let mut budget = (max != usize::MAX).then(|| {
                let want = max.max(self.config.max_poll_records);
                let headroom = cap.map_or(want, |cap| cap.saturating_sub(buffered));
                want.saturating_add(headroom)
            });
            // Bytes an earlier fetch left undecoded are decoded first, from
            // the same budget as the fetch.
            if let Some(fault) = self.decode_held(budget.as_mut()).into_iter().next() {
                self.metrics.record_error();
                return Err(fault.into_error(1));
            }
            let round = match self.fetch_round(deadline, budget).await {
                Err(KrafkaError::Wakeup) => {
                    self.wakeup_flag.store(false, Ordering::Release);
                    return Err(KrafkaError::Wakeup);
                }
                other => other?,
            };
            // First: the errors below repeat on every poll until they are
            // resolved, a refusal only after its backoff.
            self.returned(round.refusals.into_result())?;
            if !round.no_offset.is_empty() {
                return Err(KrafkaError::no_offset(round.no_offset));
            }
            if let Some(fault) = round.faults.into_iter().next() {
                self.metrics.record_error();
                return Err(fault.into_error(1));
            }
            if self.state.lock().has_deliverable() {
                continue;
            }
            if Instant::now() >= deadline {
                break;
            }
        }
        self.metrics.empty_polls.inc();
        Ok(Vec::new())
    }

    /// Count an error `poll` is about to return.
    fn returned(&self, result: Result<()>) -> Result<()> {
        result.inspect_err(|_| self.metrics.record_error())
    }

    /// Whether `recv` may hand out the next buffered record without the full
    /// poll path: a record is deliverable, the consumer is open, no wakeup is
    /// pending and no group work is due. When it may, the call counts as a
    /// poll for `max_poll_interval`.
    fn buffered_ready(&self) -> bool {
        let mut now = None;
        let ready = {
            let state = self.state.lock();
            self.fast_path_open(&state, &mut now) && state.has_deliverable()
        };
        if ready {
            self.note_fast_poll(now);
        }
        ready
    }

    /// [`buffered_ready`](Self::buffered_ready) and the hand-out of one raw
    /// record, under one state lock.
    fn take_buffered(&self) -> Option<ConsumerRecord> {
        let mut now = None;
        let record = {
            let mut state = self.state.lock();
            if !self.fast_path_open(&state, &mut now) {
                return None;
            }
            state.take_one()?
        };
        self.note_fast_poll(now);
        Some(record)
    }

    /// Open, no wakeup pending, and nothing for `maintain_group` to do.
    fn fast_path_open(
        &self,
        state: &state::SubscriptionState,
        now: &mut Option<tokio::time::Instant>,
    ) -> bool {
        !self.closed.load(Ordering::SeqCst)
            && !self.wakeup_flag.load(Ordering::Acquire)
            && !self.subscription_work_due(state, now)
            && self
                .group_coordinator
                .as_ref()
                .is_none_or(|group| !group.maintenance_due(state.has_subscription(), now))
    }

    /// A fast-path `recv` counts as a poll for `max_poll_interval`, at the
    /// time the eligibility check read, if it read one.
    fn note_fast_poll(&self, now: Option<tokio::time::Instant>) {
        let now = now.unwrap_or_else(tokio::time::Instant::now);
        self.metrics.note_poll_at(now);
        if let Some(group) = &self.group_coordinator {
            group.note_poll_at(now);
        }
    }

    fn delivery_interrupted(&self) -> bool {
        self.group_coordinator
            .as_ref()
            .is_some_and(|group| group.delivery_interrupted())
    }

    /// Hand out up to `max` buffered records.
    ///
    /// The records leave the buffer inside a [`DeliveryGuard`]; deserializers
    /// run on copies of their keys and values; positions advance only in
    /// [`DeliveryGuard::finish`], after the last `.await`. A dropped future
    /// drops the guard, which puts the records back. A deserializer failure
    /// hands out the records before the failing one and puts the rest back,
    /// so the failure is reported again by the next call.
    fn deliver(&self, max: usize) -> Result<Vec<ConsumerRecord>> {
        if max == 1 && self.key_deserializer.is_none() && self.value_deserializer.is_none() {
            // Nothing runs between taking the record and returning it.
            let Some(record) = self.state.lock().take_one() else {
                return Ok(Vec::new());
            };
            let records = vec![record];
            self.observe_delivery(&records, None)?;
            return Ok(records);
        }
        let Some(delivery) = self.state.lock().take_delivery(max) else {
            return Ok(Vec::new());
        };
        let mut guard = DeliveryGuard::new(&self.state, delivery);
        let mut handed_out = guard.records_mut().len();
        let mut failure = None;

        if self.key_deserializer.is_some() || self.value_deserializer.is_some() {
            let _decoding = self.metrics.decoding.enter();
            let mut decoded = Vec::with_capacity(handed_out);
            for record in guard.records_mut().iter() {
                match self.deserialize(record) {
                    Ok(pair) => decoded.push(pair),
                    Err(e) => {
                        failure = Some(e);
                        break;
                    }
                }
            }
            handed_out = decoded.len();
            for (record, (key, value)) in guard.records_mut().iter_mut().zip(decoded) {
                record.key = key;
                record.value = value;
            }
        }

        let records = guard.finish(handed_out);
        self.observe_delivery(&records, failure)?;
        Ok(records)
    }

    fn observe_delivery(
        &self,
        records: &[ConsumerRecord],
        failure: Option<KrafkaError>,
    ) -> Result<()> {
        self.update_gauges();
        if let Some(error) = failure
            && records.is_empty()
        {
            self.metrics.record_error();
            return Err(error);
        }
        if !records.is_empty() {
            let bytes: u64 = records
                .iter()
                .map(|r| r.value.as_ref().map_or(0, |v| v.len() as u64))
                .sum();
            self.metrics.record_receive(records.len() as u64, bytes);
            self.prefetch();
            crate::interceptor::safe_on_consume(&*self.interceptor, records);
        }
        Ok(())
    }

    /// Run the configured deserializers over one record's key and value.
    fn deserialize(&self, record: &ConsumerRecord) -> Result<(Option<Bytes>, Option<Bytes>)> {
        let decode =
            |decoder: &Arc<dyn crate::serdes::Deserializer>, payload: &Bytes, is_key: bool| {
                decoder
                    .deserialize(&record.topic, &record.headers, payload.clone(), is_key)
                    .map_err(|e| {
                        KrafkaError::record_deserialization(
                            &*record.topic,
                            record.partition,
                            record.offset,
                            if is_key { "key" } else { "value" },
                            e,
                        )
                    })
            };
        let value = match (&self.value_deserializer, &record.value) {
            (Some(decoder), Some(value)) => Some(decode(decoder, value, false)?),
            (_, value) => value.clone(),
        };
        let key = match (&self.key_deserializer, &record.key) {
            (Some(decoder), Some(key)) => Some(decode(decoder, key, true)?),
            (_, key) => key.clone(),
        };
        Ok((key, value))
    }

    /// Receive the next record; `Ok(None)` once the consumer is closed.
    ///
    /// ```rust,no_run
    /// # async fn example(consumer: krafka::consumer::Consumer) -> krafka::Result<()> {
    /// while let Some(record) = consumer.recv().await? {
    ///     println!("{record:?}");
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// A clean close — from this task or another — is `Ok(None)`, never an
    /// error.
    ///
    /// A record already fetched is returned at once when no group work is due
    /// (a rebalance, a lost or expired membership, a subscription refresh, an
    /// auto-commit): no fetch, no group maintenance and no `poll` span, and
    /// the call counts as a poll for `max_poll_interval`. Otherwise `recv`
    /// runs the full poll path, as [`poll`](Self::poll) does. The position
    /// moves past the returned record only.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe. As for [`poll`](Self::poll): a dropped call
    /// loses no record and moves no position; the next call returns the record
    /// it would have.
    pub async fn recv(&self) -> Result<Option<ConsumerRecord>> {
        let deliver = |max| std::future::ready(self.deliver(max));
        if self.key_deserializer.is_some() || self.value_deserializer.is_some() {
            return self.recv_with(deliver).await;
        }
        if let Some(record) = self.take_buffered() {
            self.observe_delivery(std::slice::from_ref(&record), None)?;
            return Ok(Some(record));
        }
        // Boxed here and in `recv_with`: the full path's state is large, and
        // most calls return a buffered record without it.
        Box::pin(self.recv_polled(deliver)).await
    }

    /// `recv` through `deliver`: a buffered record when no group work is due,
    /// else the full poll path.
    async fn recv_with<T, F: Future<Output = Result<Vec<T>>>>(
        &self,
        deliver: impl Fn(usize) -> F,
    ) -> Result<Option<T>> {
        if self.buffered_ready() {
            match deliver(1).await {
                Ok(mut records) => {
                    if let Some(record) = records.pop() {
                        return Ok(Some(record));
                    }
                }
                Err(_) if self.is_closed() => return Ok(None),
                Err(e) => return Err(e),
            }
        }
        Box::pin(self.recv_polled(deliver)).await
    }

    /// `recv` through the full poll path, in one `poll` span.
    async fn recv_polled<T, F: Future<Output = Result<Vec<T>>>>(
        &self,
        deliver: impl Fn(usize) -> F,
    ) -> Result<Option<T>> {
        let span = self.poll_span();
        let result = self.recv_one(&deliver).instrument(span.clone()).await;
        crate::tracing_ext::record_poll_outcome(
            &span,
            result.as_ref().map(|record| usize::from(record.is_some())),
        );
        result
    }

    async fn recv_one<T, F: Future<Output = Result<Vec<T>>>>(
        &self,
        deliver: &impl Fn(usize) -> F,
    ) -> Result<Option<T>> {
        loop {
            if self.closed.load(Ordering::SeqCst) {
                return Ok(None);
            }
            match self.poll_records(1, Duration::from_secs(1), deliver).await {
                Ok(mut records) if !records.is_empty() => return Ok(Some(records.swap_remove(0))),
                Ok(_) => continue,
                Err(_) if self.closed.load(Ordering::SeqCst) => return Ok(None),
                Err(e) => return Err(e),
            }
        }
    }

    /// An async [`Stream`](futures_core::Stream) of records, driven by
    /// [`recv`](Self::recv). It ends when the consumer is closed.
    pub fn stream(&self) -> ConsumerStream<'_> {
        ConsumerStream::new(move || self.recv())
    }

    /// Like [`stream`](Self::stream), but holding the `Arc`: the stream is
    /// `'static` and can move into `tokio::spawn` while other clones of the
    /// `Arc` commit, seek or close.
    ///
    /// ```rust,no_run
    /// use std::sync::Arc;
    /// use futures::StreamExt;
    ///
    /// # async fn example(consumer: krafka::consumer::Consumer) -> krafka::Result<()> {
    /// let consumer = Arc::new(consumer);
    /// let mut records = consumer.clone().into_stream();
    /// let reader = tokio::spawn(async move {
    ///     while let Some(record) = records.next().await {
    ///         println!("{}", record?.offset);
    ///     }
    ///     krafka::Result::Ok(())
    /// });
    /// consumer.close().await?; // ends the stream
    /// # let _ = reader.await;
    /// # Ok(()) }
    /// ```
    pub fn into_stream(self: Arc<Self>) -> ConsumerStream<'static> {
        ConsumerStream::new(move || {
            let consumer = Arc::clone(&self);
            async move { consumer.recv().await }
        })
    }

    /// Commit the position of every assigned partition.
    ///
    /// Commits from one consumer leave one at a time in call order (manual
    /// and auto-commit alike), so a retried older commit never lands after a
    /// newer one. Committing does not move any position.
    ///
    /// While a classic-protocol join round is in flight, a commit fails at
    /// once with [`ErrorCode::RebalanceInProgress`](crate::error::ErrorCode::RebalanceInProgress);
    /// retry after the next `poll`.
    ///
    /// # Cancel safety
    ///
    /// This method is not cancel safe. A dropped commit may or may not have
    /// been applied by the coordinator. Calling `commit` again is safe: it
    /// commits the positions as they are then.
    pub async fn commit(&self) -> Result<()> {
        self.committer().commit_positions().await
    }

    /// Commit the given offsets as given — offset, leader epoch and
    /// metadata — whether or not the partitions are still assigned; the
    /// coordinator decides. No position moves. It fails like
    /// [`commit`](Self::commit) while a classic join round is in flight.
    ///
    /// ```rust,no_run
    /// use std::collections::HashMap;
    /// use krafka::consumer::{OffsetAndMetadata, TopicPartition};
    ///
    /// # async fn example(consumer: krafka::consumer::Consumer) -> krafka::Result<()> {
    /// let mut offsets = HashMap::new();
    /// offsets.insert(
    ///     TopicPartition::new("my-topic", 0),
    ///     OffsetAndMetadata::new(100).with_metadata("checkpoint-abc123"),
    /// );
    /// consumer.commit_offsets(&offsets).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Cancel safety
    ///
    /// This method is not cancel safe. A dropped call may or may not have been
    /// applied by the coordinator. Calling it again with the same offsets is
    /// safe.
    pub async fn commit_offsets<P, O>(
        &self,
        offsets: impl IntoIterator<Item = (P, O)>,
    ) -> Result<()>
    where
        P: Borrow<TopicPartition>,
        O: Borrow<OffsetAndMetadata>,
    {
        let offsets: CommitRequestOffsets = offsets
            .into_iter()
            .map(|(tp, meta)| {
                let (tp, meta) = (tp.borrow(), meta.borrow());
                (
                    (tp.topic.clone(), tp.partition),
                    CommitPosition {
                        offset: meta.offset,
                        leader_epoch: meta.leader_epoch.unwrap_or(-1),
                        metadata: meta.metadata.clone(),
                    },
                )
            })
            .collect();
        self.committer().commit_offsets(offsets).await
    }

    /// The offset of the next record this partition will hand out — the
    /// offset a commit writes.
    ///
    /// A partition waiting for its committed offset or a reset is resolved
    /// first. `None` when the partition is not assigned or its position
    /// cannot be resolved yet.
    pub async fn position(&self, topic: &str, partition: PartitionId) -> Option<Offset> {
        let key = (topic.to_string(), partition);
        {
            let state = self.state.lock();
            let record = state.partition(&key)?;
            if record.position.is_some() {
                return record.position;
            }
        }
        if let Err(e) = self.update_positions(Some(&key)).await {
            debug!(topic, partition, error = %e, "resolving the position failed");
        }
        self.state.lock().partition(&key)?.position
    }

    /// The offset the next fetch for this partition starts at. Runs ahead of
    /// [`position`](Self::position) by the records buffered for it.
    pub async fn fetch_position(&self, topic: &str, partition: PartitionId) -> Option<Offset> {
        self.state
            .lock()
            .partition(&(topic.to_string(), partition))?
            .fetch_position()
    }

    /// A snapshot of the current assignment.
    pub async fn assignment(&self) -> StdHashMap<String, Vec<PartitionId>> {
        self.state.lock().assignment().into_iter().collect()
    }

    /// The subscribed (or manually assigned) topics. Under a client-side
    /// pattern, the topics it currently matches; under a broker-side pattern,
    /// the topics the coordinator assigned.
    pub async fn subscription(&self) -> StdHashSet<String> {
        let state = self.state.lock();
        if matches!(state.kind, SubscriptionKind::BrokerPattern(_)) {
            return state.assignment().into_keys().collect();
        }
        state.subscription.iter().cloned().collect()
    }

    /// Position, cached watermarks and lag of every assigned partition. No
    /// request is sent: watermarks come from fetch responses, and a partition
    /// not fetched within
    /// [`lag_staleness_threshold`](ConsumerBuilder::lag_staleness_threshold)
    /// is marked [`stale`](PartitionLag::stale). For a live end offset use
    /// [`fetch_watermarks`](Self::fetch_watermarks).
    pub async fn lag(&self) -> StdHashMap<TopicPartition, PartitionLag> {
        self.state
            .lock()
            .lag_report(
                self.config.isolation_level,
                Instant::now(),
                self.config.lag_staleness_threshold,
            )
            .into_iter()
            .collect()
    }

    /// The cached readable end offset of a partition: the last stable offset
    /// under `read_committed`, else the high watermark.
    pub(crate) fn cached_end_offset(&self, topic: &str, partition: PartitionId) -> Option<Offset> {
        self.state
            .lock()
            .partition(&(topic.to_string(), partition))?
            .readable_end_offset(self.config.isolation_level)
    }

    /// Unsubscribe from all topics: commit (with auto-commit), report the
    /// partitions to `on_partitions_revoked`, leave the group, and clear all
    /// partition state.
    ///
    /// The leave-group error, if any, is returned after the state is cleared.
    pub async fn unsubscribe(&self) -> Result<()> {
        self.revoke_all().await;
        let leave_result = match self.group_coordinator {
            Some(ref coordinator) => {
                coordinator.set_subscription(Vec::new());
                coordinator.leave_group("the consumer unsubscribed").await
            }
            None => Ok(()),
        };
        self.clear_state().await;
        debug!("Unsubscribed from all topics");
        leave_result
    }

    /// Pause fetching and delivery of assigned partitions. Buffered records
    /// stay buffered and positions do not move until resumed. Partitions
    /// that are not assigned are ignored.
    pub async fn pause(&self, topic: &str, partitions: &[PartitionId]) {
        let applied = self.state.lock().set_paused(topic, partitions, true);
        if applied < partitions.len() {
            warn!(
                topic,
                ?partitions,
                "pause: some partitions are not assigned"
            );
        }
        self.update_gauges();
    }

    /// Resume paused partitions.
    pub async fn resume(&self, topic: &str, partitions: &[PartitionId]) {
        self.state.lock().set_paused(topic, partitions, false);
        self.fetch_changed.notify_waiters();
        self.update_gauges();
    }

    /// The paused partitions.
    pub async fn paused_partitions(&self) -> StdHashSet<(String, PartitionId)> {
        self.state.lock().paused().into_iter().collect()
    }

    /// The close-time commit error wins over the leave-group error, unless it
    /// only says the member already lost the group.
    fn select_close_result(commit_result: Result<()>, leave_result: Result<()>) -> Result<()> {
        match commit_result {
            Err(error) if !membership_changed(&error) => Err(error),
            _ => leave_result,
        }
    }

    /// Close the consumer: commit (with auto-commit), report the partitions
    /// still assigned to `on_partitions_revoked`, and leave the group as
    /// [`GroupMembershipOperation::Default`] says, within 30 s. A commit in flight is waited for. A `recv()` waiting in another
    /// task returns `Ok(None)`. Calling `close()` again is a no-op.
    ///
    /// The first cleanup error is returned.
    ///
    /// # Cancel safety
    ///
    /// This method is not cancel safe. Once polled, the consumer is closed even
    /// if the future is then dropped: `recv` returns `Ok(None)` and calling
    /// `close` again returns at once, but the final commit and leaving the
    /// group may not have happened, in which case the group rebalances when the
    /// member's session times out.
    pub async fn close(&self) -> Result<()> {
        self.close_with(CloseOptions::new()).await
    }

    /// [`close`](Self::close) within `options`' timeout (default 30 s), leaving
    /// or keeping the group membership as
    /// [`group_membership_operation`](CloseOptions::group_membership_operation)
    /// says (KIP-1092). On timeout the call returns [`KrafkaError::Timeout`]
    /// and the consumer stays closed.
    ///
    /// ```rust,no_run
    /// # async fn f(consumer: krafka::consumer::Consumer) -> krafka::Result<()> {
    /// use krafka::{CloseOptions, GroupMembershipOperation};
    ///
    /// // A quick redeploy: keep the membership so the group does not rebalance.
    /// consumer
    ///     .close_with(
    ///         CloseOptions::new()
    ///             .group_membership_operation(GroupMembershipOperation::RemainInGroup),
    ///     )
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn close_with(&self, options: CloseOptions) -> Result<()> {
        let timeout = options.timeout.unwrap_or(DEFAULT_CLOSE_TIMEOUT);
        tokio::time::timeout(
            timeout,
            self.close_inner(options.group_membership_operation),
        )
        .await
        .unwrap_or_else(|_| Err(KrafkaError::timeout("consumer close")))
    }

    async fn close_inner(&self, membership: GroupMembershipOperation) -> Result<()> {
        if self.closed.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        self.wakeup_notify.notify_waiters();
        // Partitions the group already took away belong to another member:
        // they are reported lost, and their offsets are not ours to commit.
        let lost = self
            .group_coordinator
            .as_ref()
            .filter(|group| group.poll_interval_exceeded() | group.take_lost());
        if let Some(coordinator) = lost {
            self.lose_partitions(coordinator).await;
        }
        let commit_result = if self.config.enable_auto_commit && lost.is_none() {
            self.commit().await
        } else {
            Ok(())
        };
        let assigned = self.state.lock().assigned_keys();
        if !assigned.is_empty() {
            let partitions: Vec<TopicPartition> = assigned
                .into_iter()
                .map(|(t, p)| TopicPartition::new(t, p))
                .collect();
            self.rebalance_listener
                .on_partitions_revoked_erased(&partitions)
                .await;
        }
        let leave_result = match self.group_coordinator {
            Some(ref coordinator) => {
                coordinator
                    .leave_group_with(membership, "the consumer is being closed")
                    .await
            }
            None => Ok(()),
        };
        self.clear_state().await;
        crate::interceptor::safe_consumer_close(&*self.interceptor);
        // Bounded by `close_with`'s timeout around this whole function.
        self.telemetry.close(DEFAULT_CLOSE_TIMEOUT).await;
        info!("consumer closed");
        Self::select_close_result(commit_result, leave_result)
    }

    /// Commit (with auto-commit) and revoke every assigned partition.
    async fn revoke_all(&self) {
        match self.group_coordinator.clone() {
            Some(coordinator) => self.revoke_all_in_group(&coordinator).await,
            None => {
                let assigned = self.state.lock().assigned_keys();
                if !assigned.is_empty() {
                    let partitions: Vec<TopicPartition> = assigned
                        .iter()
                        .map(|(t, p)| TopicPartition::new(t.clone(), *p))
                        .collect();
                    self.rebalance_listener
                        .on_partitions_revoked_erased(&partitions)
                        .await;
                    self.state.lock().remove_partitions(&assigned);
                }
            }
        }
    }

    /// Drop subscription, assignment, buffers and fetch sessions.
    async fn clear_state(&self) {
        {
            let mut state = self.state.lock();
            state.clear_subscription();
            state.clear_assignment();
        }
        self.close_fetch_sessions().await;
        self.update_gauges();
    }

    /// Whether the consumer is closed.
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    /// The group's committed offsets for the given partitions, read from the
    /// coordinator. A partition the group never committed is absent.
    ///
    /// # Errors
    ///
    /// The broker's error if it refuses any of the partitions.
    ///
    /// [`KrafkaError::IllegalState`] without a `group_id`.
    pub async fn committed(
        &self,
        partitions: &[(&str, PartitionId)],
    ) -> Result<StdHashMap<(String, PartitionId), CommittedPosition>> {
        if self.is_closed() {
            return Err(KrafkaError::closed("consumer is closed"));
        }
        let Some(ref coordinator) = self.group_coordinator else {
            return Err(KrafkaError::illegal_state(
                "committed() requires a group_id; an assign-only consumer has no \
                 coordinator to read committed offsets from",
            ));
        };
        if partitions.is_empty() {
            return Ok(StdHashMap::new());
        }
        let mut by_topic: HashMap<String, Vec<PartitionId>> = HashMap::new();
        for (topic, partition) in partitions {
            validate_topic_name(topic)?;
            by_topic
                .entry((*topic).to_string())
                .or_default()
                .push(*partition);
        }
        coordinator
            .fetch_committed_offsets(&by_topic)
            .await?
            .into_iter()
            .map(|(key, position)| Ok((key, position?)))
            .collect()
    }

    /// Interrupt a [`poll`](Self::poll) / [`recv`](Self::recv) from another
    /// task: a parked poll returns [`KrafkaError::Wakeup`] at once, and one
    /// that has not started yet returns it immediately. The consumer stays
    /// usable.
    ///
    /// ```no_run
    /// # use std::sync::Arc;
    /// # use std::time::Duration;
    /// # async fn f(
    /// #     consumer: Arc<krafka::consumer::Consumer>,
    /// #     shutdown: tokio::sync::oneshot::Receiver<()>,
    /// # ) {
    /// let c = Arc::clone(&consumer);
    /// tokio::spawn(async move {
    ///     let _ = shutdown.await;
    ///     c.wakeup();
    /// });
    ///
    /// while let Ok(records) = consumer.poll(Duration::from_secs(30)).await {
    ///     for record in records {
    ///         let _ = record;
    ///     }
    /// }
    /// # }
    /// ```
    #[inline]
    pub fn wakeup(&self) {
        self.wakeup_flag.store(true, Ordering::Release);
        self.wakeup_notify.notify_waiters();
    }

    /// The group protocol this consumer runs: `Classic` or `Consumer`.
    ///
    /// An explicit [`GroupProtocol::Classic`] or [`GroupProtocol::Consumer`]
    /// is reported at once. Under [`GroupProtocol::Auto`] this is `None`
    /// until the first poll that reaches the group coordinator chooses, and
    /// the choice then holds for this consumer's life. `None` without a
    /// `group_id`.
    #[must_use]
    pub fn group_protocol(&self) -> Option<GroupProtocol> {
        self.group_coordinator
            .as_ref()
            .and_then(|coordinator| coordinator.resolved_protocol())
    }

    /// This consumer's identity within its group, for
    /// [`TransactionalProducer::send_offsets`](crate::producer::TransactionalProducer::send_offsets). Re-read it for every transaction: the
    /// generation changes on every rebalance. `None` without a `group_id` or
    /// before the first join.
    pub async fn group_metadata(&self) -> Option<ConsumerGroupMetadata> {
        self.group_coordinator.as_ref()?.group_metadata()
    }

    /// This consumer's [`Metrics`]: its consumer counters and the
    /// connection counters of the pool it shares. An owned snapshot, read
    /// without blocking.
    pub fn metrics(&self) -> Metrics {
        self.metrics_source.snapshot()
    }

    /// This consumer's [`Health`] for liveness and readiness probes: an
    /// owned snapshot, read without I/O.
    pub fn health(&self) -> Health {
        self.metrics_source.health()
    }

    /// The id the cluster assigned this consumer for KIP-714 telemetry,
    /// waiting at most `timeout` for it (Java `clientInstanceId`). `None`
    /// when the cluster does not support client telemetry.
    ///
    /// # Errors
    ///
    /// [`KrafkaError::IllegalState`] when
    /// [`metrics_push`](ConsumerBuilder::metrics_push) is off;
    /// [`KrafkaError::Timeout`] when no broker answered in time.
    pub async fn client_instance_id(&self, timeout: Duration) -> Result<Option<ClientInstanceId>> {
        self.telemetry.client_instance_id(timeout).await
    }

    /// Refresh the buffered, assigned, paused and lag gauges.
    fn update_gauges(&self) {
        let (buffered, assigned, paused, (lag, lag_max)) =
            self.state.lock().gauge_values(self.config.isolation_level);
        self.metrics.buffered_records.set(buffered as u64);
        self.metrics.assigned_partitions.set(assigned as u64);
        self.metrics.paused_partitions.set(paused as u64);
        self.metrics.lag.set(lag);
        self.metrics.lag_max.set(lag_max);
    }
}

/// What a consumer's snapshot and health read from its state.
struct ConsumerProbe {
    state: Arc<SyncMutex<SubscriptionState>>,
    group: Option<Arc<GroupCoordinator>>,
    closed: Arc<AtomicBool>,
    isolation_level: IsolationLevel,
    lag_series: Option<usize>,
}

impl crate::metrics::Probe for ConsumerProbe {
    fn lagging_partitions(&self) -> Option<(Vec<crate::metrics::LaggingPartition>, u64)> {
        let cap = self.lag_series?;
        Some(self.state.lock().top_lagging(self.isolation_level, cap))
    }

    fn health(&self, health: &mut Health) {
        health.closed = self.closed.load(Ordering::SeqCst);
        if let Some(group) = &self.group {
            let (state, fatal) = if health.closed {
                (GroupHealth::Closed, false)
            } else {
                group.health()
            };
            health.group = Some(state);
            health.fatal |= fatal;
        }
    }
}

impl Drop for Consumer {
    fn drop(&mut self) {
        if !self.closed.load(Ordering::SeqCst) && !std::thread::panicking() {
            warn!(
                "Consumer dropped without close(); group rebalance will be delayed \
                 until session.timeout.ms. Call `Consumer::close()` before drop."
            );
        }
    }
}

#[cfg(test)]
mod tests;

//! Commit what finished when records complete out of order.

use std::collections::{HashMap as StdHashMap, VecDeque};
use std::sync::Arc;

use ahash::AHashMap as HashMap;
use parking_lot::Mutex;

use super::offsets::{CommitRequestOffsets, Committer};
use super::state::SubscriptionState;
use super::{CommitPosition, Consumer, ConsumerRecord, OffsetAndMetadata, TopicPartition};
use crate::error::{KrafkaError, Result};
use crate::{Offset, PartitionId};

/// Commits, per partition, the offsets up to the first record still being
/// processed.
///
/// Concurrent processing finishes records out of order. [`commit`](Self::commit)
/// moves each partition's committed offset only over a contiguous run of
/// finished records, so a restart resumes at the oldest unfinished one.
///
/// Call [`track`](Self::track) when a record is received and
/// [`InFlight::done`] when its processing has finished. A record that is never
/// tracked is not waited for.
///
/// Ownership comes from the consumer: every delivered record carries the
/// assignment window of its partition. After a revocation, a loss, a seek or
/// a log truncation the partition is in a new window. `done` for a record of
/// an older window returns `false`, and `commit` never sends an offset from
/// one. No rebalance listener needs to be installed.
///
/// The tracker is a cheap handle: clone it into tasks.
///
/// ```rust,no_run
/// use std::sync::Arc;
/// use futures::StreamExt;
/// use krafka::consumer::{Consumer, OffsetTracker};
///
/// # async fn handle(record: krafka::consumer::ConsumerRecord) {}
/// # async fn example(consumer: Consumer) -> krafka::Result<()> {
/// let consumer = Arc::new(consumer);
/// let tracker = OffsetTracker::new(&consumer)?;
/// let mut records = consumer.clone().into_stream();
/// let mut commit = tokio::time::interval(std::time::Duration::from_secs(5));
/// loop {
///     tokio::select! {
///         _ = commit.tick() => tracker.commit().await?,
///         record = records.next() => {
///             let Some(record) = record else { break };
///             let record = record?;
///             let in_flight = tracker.track(&record);
///             tokio::spawn(async move {
///                 handle(record).await;
///                 in_flight.done();
///             });
///         }
///     }
/// }
/// tracker.commit().await?;
/// # Ok(()) }
/// ```
#[derive(Clone)]
pub struct OffsetTracker {
    shared: Arc<Shared>,
    committer: Committer,
}

impl std::fmt::Debug for OffsetTracker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OffsetTracker").finish_non_exhaustive()
    }
}

struct Shared {
    state: Arc<Mutex<SubscriptionState>>,
    windows: Mutex<HashMap<(Arc<str>, PartitionId), Window>>,
}

/// The tracked records of one partition in one assignment window.
struct Window {
    id: u64,
    /// In offset order.
    slots: VecDeque<Slot>,
}

struct Slot {
    offset: Offset,
    leader_epoch: Option<i32>,
    done: bool,
}

impl Window {
    /// The offset to commit and its epoch: one past the last record of the
    /// done prefix.
    fn ready(&self) -> Option<(Offset, Option<i32>)> {
        let last = self.slots.iter().take_while(|slot| slot.done).last()?;
        Some((last.offset.saturating_add(1), last.leader_epoch))
    }
}

/// The consumer's current window for a partition; `None` when not assigned.
fn current_window(state: &SubscriptionState, topic: &str, partition: PartitionId) -> Option<u64> {
    state
        .partition(&(topic.to_owned(), partition))
        .map(|record| record.version)
}

impl OffsetTracker {
    /// A tracker for the records `consumer` delivers.
    ///
    /// # Errors
    ///
    /// [`KrafkaError::Config`] when the consumer auto-commits: auto-commit
    /// commits records that were delivered but have not finished. Build the
    /// consumer with `enable_auto_commit(false)`.
    pub fn new(consumer: &Consumer) -> Result<Self> {
        if consumer.config.enable_auto_commit && consumer.config.group_id.is_some() {
            return Err(KrafkaError::config(
                "OffsetTracker needs a consumer built with enable_auto_commit(false); \
                 auto-commit would commit records that have not finished",
            ));
        }
        let committer = consumer.committer();
        Ok(Self {
            shared: Arc::new(Shared {
                state: Arc::clone(committer.state()),
                windows: Mutex::new(HashMap::new()),
            }),
            committer,
        })
    }

    /// Start tracking a record received from the consumer. Call
    /// [`InFlight::done`] on the result when its processing has finished.
    pub fn track<K, V>(&self, record: &ConsumerRecord<K, V>) -> InFlight {
        let key = (Arc::clone(&record.topic), record.partition);
        let mut windows = self.shared.windows.lock();
        let window = windows.entry(key.clone()).or_insert_with(|| Window {
            id: record.window,
            slots: VecDeque::new(),
        });
        if record.window > window.id {
            // The partition was reassigned or repositioned since the records
            // tracked so far were delivered.
            *window = Window {
                id: record.window,
                slots: VecDeque::new(),
            };
        }
        if record.window == window.id {
            let slot = Slot {
                offset: record.offset,
                leader_epoch: record.leader_epoch,
                done: false,
            };
            match window.slots.back() {
                Some(last) if last.offset >= record.offset => {
                    let at = window.slots.partition_point(|s| s.offset < record.offset);
                    if window
                        .slots
                        .get(at)
                        .is_none_or(|s| s.offset != record.offset)
                    {
                        window.slots.insert(at, slot);
                    }
                }
                _ => window.slots.push_back(slot),
            }
        }
        InFlight {
            shared: Some(Arc::clone(&self.shared)),
            topic: key.0,
            partition: key.1,
            offset: record.offset,
            window: record.window,
        }
    }

    /// What [`commit`](Self::commit) would send now: per owned partition, one
    /// past the last record of the finished prefix, with that record's leader
    /// epoch. A partition whose oldest tracked record has not finished is
    /// absent. Sends nothing.
    pub fn ready(&self) -> StdHashMap<TopicPartition, OffsetAndMetadata> {
        let state = self.shared.state.lock();
        self.shared
            .windows
            .lock()
            .iter()
            .filter(|((topic, partition), window)| {
                current_window(&state, topic, *partition) == Some(window.id)
            })
            .filter_map(|((topic, partition), window)| {
                let (offset, epoch) = window.ready()?;
                let mut meta = OffsetAndMetadata::new(offset);
                meta.leader_epoch = epoch;
                Some((TopicPartition::new(&**topic, *partition), meta))
            })
            .collect()
    }

    /// Commit [`ready`](Self::ready) as read after the consumer's earlier
    /// commits have left, then forget the committed records. Windows the
    /// consumer has left are dropped without a commit.
    ///
    /// A commit refused because the group is rebalancing or this member's
    /// membership ended returns `Ok`: the finished records stay tracked and
    /// the next commit sends them, or their window ends and the records are
    /// delivered again. Call it on a timer and once more before closing.
    ///
    /// # Cancel safety
    ///
    /// This method is not cancel safe. A dropped call may or may not have been
    /// applied by the coordinator, and the committed records stay tracked.
    /// Calling `commit` again is safe: it sends the same or a later offset.
    pub async fn commit(&self) -> Result<()> {
        let shared = Arc::clone(&self.shared);
        let mut sent = Vec::new();
        let result = self
            .committer
            .commit_computed(|state| {
                let mut windows = shared.windows.lock();
                windows.retain(|(topic, partition), window| {
                    current_window(state, topic, *partition) == Some(window.id)
                });
                let mut offsets = CommitRequestOffsets::default();
                for (key, window) in windows.iter() {
                    let Some((offset, epoch)) = window.ready() else {
                        continue;
                    };
                    offsets.insert(
                        (key.0.to_string(), key.1),
                        CommitPosition {
                            offset,
                            leader_epoch: epoch.unwrap_or(-1),
                            metadata: None,
                        },
                    );
                    sent.push((key.clone(), window.id, offset));
                }
                offsets
            })
            .await;
        match result {
            Err(error) if super::membership_changed(&error) => {
                tracing::debug!(%error, "tracked offsets kept for the next commit");
                return Ok(());
            }
            result => result?,
        }
        let mut windows = self.shared.windows.lock();
        for (key, id, offset) in sent {
            if let Some(window) = windows.get_mut(&key).filter(|w| w.id == id) {
                while window
                    .slots
                    .front()
                    .is_some_and(|slot| slot.offset < offset)
                {
                    window.slots.pop_front();
                }
            }
        }
        Ok(())
    }
}

/// A tracked record whose processing has not finished.
///
/// Dropping it without calling [`done`](Self::done) leaves the record
/// unfinished: its partition commits no further until the record is
/// delivered again after a restart or reassignment. The drop is logged.
#[must_use = "call `done()` when the record has been processed; until then its partition commits no further"]
pub struct InFlight {
    shared: Option<Arc<Shared>>,
    topic: Arc<str>,
    partition: PartitionId,
    offset: Offset,
    window: u64,
}

impl std::fmt::Debug for InFlight {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InFlight")
            .field("topic", &self.topic)
            .field("partition", &self.partition)
            .field("offset", &self.offset)
            .finish_non_exhaustive()
    }
}

impl InFlight {
    /// Mark the record processed.
    ///
    /// Returns `false` when the partition has left the window the record was
    /// delivered in — revoked, lost, sought or truncated. The record will not
    /// be committed by this consumer; another delivery of it may be under way.
    pub fn done(mut self) -> bool {
        let Some(shared) = self.shared.take() else {
            return false;
        };
        let current = current_window(&shared.state.lock(), &self.topic, self.partition);
        let mut windows = shared.windows.lock();
        let key = (Arc::clone(&self.topic), self.partition);
        if current != Some(self.window) {
            if windows.get(&key).is_some_and(|w| w.id <= self.window) {
                windows.remove(&key);
            }
            return false;
        }
        let Some(window) = windows.get_mut(&key).filter(|w| w.id == self.window) else {
            return false;
        };
        match window
            .slots
            .binary_search_by_key(&self.offset, |slot| slot.offset)
        {
            Ok(at) => {
                window.slots[at].done = true;
                true
            }
            Err(_) => false,
        }
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        if self.shared.is_some() {
            tracing::warn!(
                topic = &*self.topic,
                partition = self.partition,
                offset = self.offset,
                "a tracked record was dropped without done(); its partition commits no further"
            );
        }
    }
}

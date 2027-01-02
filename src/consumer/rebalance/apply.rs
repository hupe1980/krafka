//! Group maintenance on the poll path: losses, auto-commit, joins, and one
//! function that applies every assignment change.
//!
//! Rebalance listener callbacks are awaited here with no consumer lock held
//! and no timeout.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::time::Instant;

use ahash::{AHashMap as HashMap, AHashSet as HashSet};
use tracing::{Instrument, debug, warn};

use crate::PartitionId;
use crate::consumer::group::{
    GroupCoordinator, MemberAssignment, awaits_coordinator, is_coordinator_retriable,
};
use crate::consumer::state::{PartitionKey, SubscriptionKind, SubscriptionState};
use crate::consumer::{Consumer, GroupProtocol, TopicPartition};
use crate::error::{ErrorCode, KrafkaError, Result};

/// How an assignment change reaches this member.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Protocol {
    /// Classic eager: the whole assignment was revoked before the join.
    Eager,
    /// Classic cooperative (KIP-429): partitions moving away are revoked
    /// after the join, then the member rejoins.
    Cooperative,
    /// KIP-848: the coordinator reconciles; the member acknowledges.
    Kip848,
}

fn to_topic_partitions(keys: &[PartitionKey]) -> Vec<TopicPartition> {
    keys.iter()
        .map(|(topic, partition)| TopicPartition::new(topic.clone(), *partition))
        .collect()
}

impl Consumer {
    /// Bring the group membership up to date before records are handed out
    /// or fetched.
    ///
    /// A join the coordinator cannot answer yet (moving, loading, out of
    /// reach) is repeated until `budget` is spent.
    ///
    /// Returns `true` while the member has not joined after `budget`: there
    /// is nothing to fetch mid-rebalance, so the poll returns empty and a
    /// later poll goes on.
    pub(in crate::consumer) async fn maintain_group(&self, budget: Duration) -> Result<bool> {
        let deadline = Instant::now() + budget;
        self.refresh_pattern_subscription(false).await?;
        let Some(coordinator) = self.group_coordinator.clone() else {
            self.resolve_standalone_subscription(false).await?;
            return Ok(false);
        };

        if coordinator.poll_interval_exceeded() {
            warn!(
                group = coordinator.group_id(),
                max_poll_interval = ?coordinator.max_poll_interval(),
                "The application did not poll within max_poll_interval; the member left \
                 the group and its partitions are lost. Rejoining."
            );
            self.lose_partitions(&coordinator).await;
            coordinator.rejoin_after_expiry();
        }
        if coordinator.take_lost() {
            warn!(
                group = coordinator.group_id(),
                "The coordinator fenced this member or no longer knows it; its partitions \
                 are lost. Rejoining."
            );
            self.lose_partitions(&coordinator).await;
        }
        if let Some(error) = coordinator.take_fatal_error() {
            return Err(error);
        }
        coordinator.note_poll();
        self.maybe_auto_commit().await;

        if !self.state.lock().has_subscription() {
            return Ok(false);
        }

        // `GroupProtocol::Auto` chooses at the first join, once.
        let protocol = loop {
            if coordinator.resolved_protocol().is_none()
                && let Some(waiting) = self.wait_to_join(&coordinator, deadline).await?
            {
                return Ok(waiting);
            }
            match coordinator.resolve_protocol().await {
                Ok(protocol) => break protocol,
                Err(error) if awaits_coordinator(&error) => {
                    debug!(
                        group = coordinator.group_id(),
                        "GroupProtocol::Auto waits for the coordinator: {error}"
                    );
                    coordinator.note_join(Some(&error));
                }
                Err(error) => return Err(error),
            }
        };
        if protocol == GroupProtocol::Classic && coordinator.subscribed_regex().is_some() {
            return Err(KrafkaError::illegal_state(format!(
                "a broker-side subscription pattern needs the KIP-848 consumer protocol, but \
                 the coordinator of group '{}' serves only the classic protocol; use \
                 `subscribe_pattern` for client-side matching",
                coordinator.group_id()
            )));
        }

        if coordinator.is_consumer_protocol() {
            while coordinator.needs_rejoin() {
                if let Some(waiting) = self.wait_to_join(&coordinator, deadline).await? {
                    return Ok(waiting);
                }
                let joined = coordinator.join_consumer_group().await;
                coordinator.note_join(joined.as_ref().err());
                match joined {
                    Ok(()) => {}
                    // Fenced on the join itself (a subscription change sends
                    // its full heartbeat here): the join reset the member to
                    // epoch 0 and recorded the loss. Report it and rejoin on
                    // the next poll, as when the heartbeat task is fenced.
                    Err(KrafkaError::Broker {
                        code:
                            ErrorCode::UnknownMemberId
                            | ErrorCode::FencedMemberEpoch
                            | ErrorCode::StaleMemberEpoch,
                        ..
                    }) => {
                        if coordinator.take_lost() {
                            self.lose_partitions(&coordinator).await;
                        }
                        return Ok(false);
                    }
                    Err(error) if awaits_coordinator(&error) => debug!(
                        group = coordinator.group_id(),
                        "Join waits for the coordinator: {error}"
                    ),
                    Err(error) => return Err(error),
                }
            }
            if coordinator.take_assignment_changed() {
                self.apply_assignment(&coordinator, coordinator.assignment(), Protocol::Kip848)
                    .await?;
                coordinator.acknowledge_assignment();
            }
            return Ok(false);
        }

        if let Some(outcome) = coordinator.take_pending_rebalance() {
            self.apply_join(&coordinator, outcome).await?;
        }
        if !coordinator.rejoin_in_flight() {
            // An unanswered check is made again by the next poll.
            let _ = tokio::time::timeout(budget, coordinator.check_group_partitions()).await;
        }
        loop {
            if !coordinator.rejoin_in_flight() {
                if !coordinator.needs_rejoin() {
                    return Ok(false);
                }
                if let Some(waiting) = self.wait_to_join(&coordinator, deadline).await? {
                    return Ok(waiting);
                }
                if !coordinator.is_cooperative() {
                    // Eager: commit and revoke everything before rejoining, so
                    // the next owner starts only after this member stopped.
                    self.revoke_all_in_group(&coordinator).await;
                }
                coordinator.spawn_rejoin(true);
            }
            coordinator
                .await_rejoin(deadline.saturating_duration_since(Instant::now()))
                .await;
            match coordinator.take_pending_rebalance() {
                Some(outcome) => {
                    self.apply_join(&coordinator, outcome).await?;
                    if coordinator.join_paused_until().is_some() {
                        continue;
                    }
                    // A cooperative revoke schedules a second join. Do not start
                    // a potentially unbounded user decode between these rounds.
                    if coordinator.state() == crate::consumer::group::GroupState::PreparingRebalance
                    {
                        return Ok(true);
                    }
                    return Ok(false);
                }
                None => return Ok(true),
            }
        }
    }

    /// Wait out the pause after a failed join, until `deadline` at most.
    /// `None` means the join may start. Otherwise it may not in this poll,
    /// and the value is what [`maintain_group`](Self::maintain_group)
    /// returns: partitions this consumer holds are fetched meanwhile.
    async fn wait_to_join(
        &self,
        coordinator: &GroupCoordinator,
        deadline: Instant,
    ) -> Result<Option<bool>> {
        let woken = self.wakeup_notify.notified();
        let Some(until) = coordinator.join_paused_until() else {
            return Ok(None);
        };
        if self.wakeup_flag.swap(false, Ordering::AcqRel) {
            return Err(KrafkaError::Wakeup);
        }
        if self.state.lock().assigned_count() > 0 {
            return Ok(Some(false));
        }
        tokio::select! {
            () = woken => {
                self.wakeup_flag.store(false, Ordering::Release);
                Err(KrafkaError::Wakeup)
            }
            () = tokio::time::sleep_until(until.min(deadline)) => {
                Ok((until > deadline).then_some(true))
            }
        }
    }

    /// Apply the outcome of a classic join round.
    async fn apply_join(
        &self,
        coordinator: &Arc<GroupCoordinator>,
        outcome: Result<MemberAssignment>,
    ) -> Result<()> {
        coordinator.note_join(outcome.as_ref().err());
        match outcome {
            Ok(assignment) => {
                let protocol = if coordinator.is_cooperative() {
                    Protocol::Cooperative
                } else {
                    Protocol::Eager
                };
                self.apply_assignment(coordinator, assignment, protocol)
                    .await
            }
            Err(error)
                if error.is_retriable()
                    || is_coordinator_retriable(&error)
                    || matches!(
                        error,
                        KrafkaError::Broker {
                            code: ErrorCode::UnknownMemberId
                                | ErrorCode::IllegalGeneration
                                | ErrorCode::RebalanceInProgress
                                | ErrorCode::MemberIdRequired,
                            ..
                        }
                    ) =>
            {
                warn!(
                    group = coordinator.group_id(),
                    "Join failed, retrying: {error}"
                );
                coordinator.request_rejoin(join_failure_reason(&error));
                Ok(())
            }
            Err(error) => {
                coordinator.request_rejoin(join_failure_reason(&error));
                Err(error)
            }
        }
    }

    /// Apply an assignment change: compute what is revoked and what is new,
    /// commit before revoking, revoke, then assign — in that order for every
    /// protocol.
    async fn apply_assignment(
        &self,
        coordinator: &GroupCoordinator,
        assignment: MemberAssignment,
        protocol: Protocol,
    ) -> Result<()> {
        let span = crate::tracing_ext::rebalance_span(
            coordinator.group_id(),
            match protocol {
                Protocol::Eager => "eager",
                Protocol::Cooperative => "cooperative",
                Protocol::Kip848 => "consumer",
            },
            coordinator.group_metadata().map(|m| m.generation_id()),
        );
        self.apply_assignment_traced(coordinator, assignment, protocol, &span)
            .instrument(span.clone())
            .await
    }

    async fn apply_assignment_traced(
        &self,
        coordinator: &GroupCoordinator,
        assignment: MemberAssignment,
        protocol: Protocol,
        span: &tracing::Span,
    ) -> Result<()> {
        let new: HashSet<PartitionKey> = assignment
            .all_partitions()
            .map(|(t, p)| (t.to_string(), p))
            .collect();
        let (revoked, added) = {
            let state = self.state.lock();
            let old: HashSet<PartitionKey> = state.assigned_keys().into_iter().collect();
            let mut revoked: Vec<PartitionKey> = old.difference(&new).cloned().collect();
            let mut added: Vec<PartitionKey> = new.difference(&old).cloned().collect();
            revoked.sort();
            added.sort();
            (revoked, added)
        };

        if !revoked.is_empty() {
            if self.config.enable_auto_commit
                && let Err(e) = self.committer().commit_positions().await
            {
                warn!("Commit before revocation failed: {e}");
            }
            self.rebalance_listener
                .on_partitions_revoked_erased(&to_topic_partitions(&revoked))
                .await;
            self.forget_partitions(&revoked);
        }

        let current = {
            let mut state = self.state.lock();
            state.add_partitions(added.iter().cloned());
            state.assignment()
        };
        if !coordinator.is_consumer_protocol() {
            coordinator.set_owned(&current);
        }
        self.metrics.rebalances.inc();
        self.update_gauges();
        span.record("krafka.rebalance.assigned", added.len() as u64);
        span.record("krafka.rebalance.revoked", revoked.len() as u64);
        span.record("krafka.rebalance.partitions", new.len() as u64);

        self.rebalance_listener
            .on_partitions_assigned_erased(&to_topic_partitions(&added))
            .await;

        if protocol == Protocol::Cooperative && !revoked.is_empty() {
            // The partitions given up go to their new owner in a follow-up
            // round, which the next poll starts.
            coordinator.request_rejoin("cooperative rebalance: assigning the revoked partitions");
        }
        debug!(
            ?protocol,
            revoked = revoked.len(),
            added = added.len(),
            "Applied assignment"
        );
        Ok(())
    }

    /// Give up every assigned partition cleanly: commit, then
    /// `on_partitions_revoked`, then drop them. Used before an eager rejoin,
    /// and by `unsubscribe()` and `close()`.
    pub(in crate::consumer) async fn revoke_all_in_group(&self, coordinator: &GroupCoordinator) {
        let assigned = self.state.lock().assigned_keys();
        if assigned.is_empty() {
            return;
        }
        if self.config.enable_auto_commit
            && let Err(e) = self.committer().commit_positions().await
        {
            warn!("Commit before revocation failed: {e}");
        }
        self.rebalance_listener
            .on_partitions_revoked_erased(&to_topic_partitions(&assigned))
            .await;
        self.state.lock().remove_partitions(&assigned);
        coordinator.set_owned(&HashMap::new());
        self.update_gauges();
    }

    /// Drop every assigned partition without committing and report them to
    /// `on_partitions_lost`, once. They are gone before the callback runs, so
    /// nothing — not a commit from the callback, not `close()` — treats them
    /// as owned afterwards.
    pub(in crate::consumer) async fn lose_partitions(&self, coordinator: &GroupCoordinator) {
        let lost = {
            let mut state = self.state.lock();
            let keys = state.assigned_keys();
            state.clear_assignment();
            keys
        };
        coordinator.set_owned(&HashMap::new());
        self.update_gauges();
        if !lost.is_empty() {
            self.rebalance_listener
                .on_partitions_lost_erased(&to_topic_partitions(&lost))
                .await;
        }
    }

    /// Whether [`maintain_group`](Self::maintain_group) has work in the
    /// subscription state now: a pattern or group-less subscription to
    /// re-resolve, or an auto-commit. Membership work is
    /// [`GroupCoordinator::maintenance_due`]. Reads, never consumes.
    ///
    /// The clock is read only when a check needs it, at most once, into
    /// `now`.
    pub(in crate::consumer) fn subscription_work_due(
        &self,
        state: &SubscriptionState,
        now: &mut Option<Instant>,
    ) -> bool {
        let max_age = self.metadata.max_age();
        state.pattern_refresh_due(now, max_age)
            || match self.group_coordinator {
                None => state.standalone_due(now, max_age),
                Some(_) => {
                    self.config.enable_auto_commit
                        && now
                            .get_or_insert_with(Instant::now)
                            .saturating_duration_since(state.last_auto_commit)
                            >= self.config.auto_commit_interval
                }
            }
    }

    /// Commit when `auto_commit_interval` has elapsed since the last attempt.
    async fn maybe_auto_commit(&self) {
        let Some(coordinator) = self.group_coordinator.as_ref() else {
            return;
        };
        if !self.config.enable_auto_commit {
            return;
        }
        // A classic round in flight refuses commits; the tick waits for the
        // round to end.
        if !coordinator.is_consumer_protocol() && coordinator.rejoin_in_flight() {
            return;
        }
        let due = {
            let mut state = self.state.lock();
            if state.last_auto_commit.elapsed() >= self.config.auto_commit_interval {
                state.last_auto_commit = Instant::now();
                true
            } else {
                false
            }
        };
        if due && let Err(e) = self.committer().commit_positions().await {
            warn!("Auto-commit failed: {e}");
        }
    }

    /// Evaluate a client-side pattern against the cluster's topic list and,
    /// when the matched set changed, install it through the one subscription
    /// path (classic rejoin, KIP-848 full heartbeat, group-less resolver).
    ///
    /// Due on `force`, after a fetch found a matched topic unknown, and once
    /// per `metadata_max_age`. A failed metadata refresh keeps the matched
    /// set and is retried no sooner than the metadata retry backoff; it is
    /// returned only when `force` is set. The result is dropped when a
    /// subscribe call started a new subscription meanwhile.
    pub(in crate::consumer) async fn refresh_pattern_subscription(
        &self,
        force: bool,
    ) -> Result<()> {
        let now = Instant::now();
        let (pattern, generation) = {
            let state = self.state.lock();
            let SubscriptionKind::ClientPattern(pattern) = &state.kind else {
                return Ok(());
            };
            if !force && !state.pattern_refresh_due(&mut Some(now), self.metadata.max_age()) {
                return Ok(());
            }
            (pattern.clone(), state.generation)
        };

        let matched = match self.metadata.catalog(Some(pattern.clone()), false).await {
            Ok(names) => names,
            Err(e) => {
                debug!(error = %e, pattern = pattern.as_str(), "topic pattern evaluation failed");
                let mut state = self.state.lock();
                if state.generation == generation {
                    state.pattern_retry_at =
                        Some(Instant::now() + crate::metadata::DEFAULT_RETRY_BACKOFF_MAX);
                }
                return if force { Err(e) } else { Ok(()) };
            }
        };

        let changed = {
            let mut state = self.state.lock();
            if state.generation != generation {
                return Ok(());
            }
            state.pattern_matched_at = Some(Instant::now());
            state.pattern_retry_at = None;
            state.rematch_requested = false;
            let current: HashSet<&String> = state.subscription.iter().collect();
            force || current.len() != matched.len() || matched.iter().any(|t| !current.contains(t))
        };
        if changed {
            debug!(pattern = pattern.as_str(), topics = ?matched, "topic pattern matched set changed");
            self.apply_topic_subscription_at(matched, None, Some(generation))
                .await?;
        }
        Ok(())
    }

    /// Re-derive a group-less `subscribe()`'s partitions from cluster
    /// metadata: once per `metadata_max_age` while every topic resolves, on
    /// every poll while one does not (a topic waiting to be created should not
    /// wait out a five-minute timer — the refresh goes through the metadata
    /// writer, whose backoff governs the request rate). A failed refresh keeps
    /// the current assignment.
    pub(in crate::consumer) async fn resolve_standalone_subscription(
        &self,
        force: bool,
    ) -> Result<()> {
        let (topics, due) = {
            let state = self.state.lock();
            if state.standalone_topics.is_empty() && !state.has_subscription() {
                return Ok(());
            }
            let due = force || state.standalone_due(&mut None, self.metadata.max_age());
            let topics: Vec<String> = state.standalone_topics.iter().cloned().collect();
            (topics, due)
        };
        if !due {
            return Ok(());
        }

        let names: Vec<&str> = topics.iter().map(String::as_str).collect();
        if !names.is_empty()
            && let Err(e) = self.metadata.refresh_for_topics(Some(&names)).await
        {
            debug!(error = %e, "metadata refresh for a group-less subscription failed");
            return Ok(());
        }

        let mut desired: HashSet<PartitionKey> = HashSet::new();
        for topic in &topics {
            if let Some(info) = self.metadata.topic_arc(topic) {
                desired.extend(info.partitions_iter().map(|p| (topic.clone(), p.partition)));
            }
        }
        let mut state = self.state.lock();
        // Every partition not taken by `assign()` belongs to the
        // subscription, so a topic that left it (replaced, or no longer
        // matched by a pattern) is dropped too.
        let current: Vec<PartitionKey> = state
            .assigned_keys()
            .into_iter()
            .filter(|(t, _)| !state.manual_topics.contains(t))
            .collect();
        let gone: Vec<PartitionKey> = current
            .iter()
            .filter(|k| !desired.contains(*k))
            .cloned()
            .collect();
        let added: Vec<PartitionKey> = desired
            .into_iter()
            .filter(|k| !current.contains(k))
            .collect();
        if !gone.is_empty() {
            debug!(
                partitions = gone.len(),
                "group-less subscription lost partitions"
            );
            state.remove_partitions(&gone);
            let live: Vec<crate::BrokerId> =
                self.metadata.brokers().iter().map(|b| b.id()).collect();
            state.fetch_sessions.retain_brokers(&live);
        }
        if !added.is_empty() {
            debug!(
                partitions = added.len(),
                "group-less subscription gained partitions"
            );
            state.add_partitions(added);
        }
        state.standalone_resolved = Some(Instant::now());
        drop(state);
        self.update_gauges();
        Ok(())
    }

    /// Drop revoked partitions, and the fetch sessions of brokers that left
    /// the cluster, which can never become active again.
    fn forget_partitions(&self, keys: &[PartitionKey]) {
        let live: Vec<crate::BrokerId> = self.metadata.brokers().iter().map(|b| b.id()).collect();
        let mut state = self.state.lock();
        state.remove_partitions(keys);
        state.fetch_sessions.retain_brokers(&live);
    }

    /// Partitions grouped by topic.
    pub(in crate::consumer) fn by_topic(
        keys: &[PartitionKey],
    ) -> HashMap<String, Vec<PartitionId>> {
        let mut map: HashMap<String, Vec<PartitionId>> = HashMap::new();
        for (topic, partition) in keys {
            map.entry(topic.clone()).or_default().push(*partition);
        }
        map
    }
}

/// The KIP-800 reason for the join that follows a failed one.
fn join_failure_reason(error: &KrafkaError) -> String {
    match error {
        KrafkaError::Broker { code, .. } => format!("the last join failed with {code:?}"),
        _ => "the last join failed".to_string(),
    }
}

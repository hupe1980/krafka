//! The probe snapshot: what a liveness or readiness handler answers from.

use std::time::Duration;

use crate::metadata::ClusterMetadata;
use crate::network::ConnectionPool;

/// A consumer's group membership, as [`Health::group`] reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum GroupHealth {
    /// Not in the group yet: before the first join, or after the member
    /// left and before its next poll rejoins.
    Unjoined,
    /// Joining, syncing or reconciling a new assignment. Live, not ready.
    Rebalancing,
    /// A member with a settled assignment.
    Stable,
    /// The coordinator fenced the member or no longer knows it. The next
    /// poll reports the partitions lost and rejoins.
    Fenced,
    /// The application did not poll within `max_poll_interval`: the member
    /// left and its partitions are lost. The next poll rejoins.
    Lost,
    /// The consumer is closed.
    Closed,
}

impl GroupHealth {
    /// Higher is worse; [`Kafka::health`](crate::Kafka::health) reports the
    /// worst state of its consumers.
    fn severity(self) -> u8 {
        match self {
            Self::Stable => 0,
            Self::Rebalancing => 1,
            Self::Unjoined => 2,
            Self::Fenced => 3,
            Self::Lost => 4,
            Self::Closed => 5,
        }
    }
}

/// A client's health at one instant, for Kubernetes probes. An owned copy,
/// read without I/O: from `health()` on [`Kafka`](crate::Kafka), every
/// client, and nothing else.
///
/// ```rust,no_run
/// # async fn example(consumer: krafka::consumer::Consumer) {
/// // In a liveness handler: restart the pod when this is false.
/// let live = consumer.health().is_live();
/// // In a readiness handler: take the pod out of rotation while false.
/// let ready = consumer.health().is_ready();
/// # let _ = (live, ready);
/// # }
/// ```
///
/// The snapshot holds counts, durations, a group state and flags: never a
/// record, a credential, a member id or error text.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Health {
    /// `close()` was called.
    pub closed: bool,
    /// The client can do no more work: a producer whose sends all fail, a
    /// share consumer that can receive nothing more, or a group member whose
    /// `group_instance_id` another process holds. The error itself is
    /// returned by the client's next call and logged, not kept here.
    pub fatal: bool,
    /// Brokers with an open data connection.
    pub brokers_connected: usize,
    /// Brokers in the cached cluster metadata.
    pub brokers_known: usize,
    /// The group membership; `None` for a producer, an admin client or a
    /// consumer without a `group_id`.
    pub group: Option<GroupHealth>,
    /// Time since a `poll`/`recv` round last started or returned; `None`
    /// for a producer or an admin client, and for a consumer before its first
    /// poll, which is what joins the group.
    pub last_poll_age: Option<Duration>,
    /// The configured `max_poll_interval` of a group member.
    pub max_poll_interval: Option<Duration>,
    /// Time since a commit last succeeded; `None` before the first.
    pub last_commit_age: Option<Duration>,
}

impl Health {
    pub(crate) fn connectivity(pool: &ConnectionPool, metadata: &ClusterMetadata) -> Self {
        Self {
            brokers_connected: pool.len(),
            brokers_known: metadata.broker_count(),
            ..Self::default()
        }
    }

    /// Whether the process should keep running. False when the client is
    /// closed, hit a fatal error, its group state is
    /// [`Lost`](GroupHealth::Lost) or [`Closed`](GroupHealth::Closed), or the
    /// poll age exceeds `max_poll_interval`. A
    /// [`Fenced`](GroupHealth::Fenced) or rebalancing member is live: its
    /// next poll rejoins, and one that stops polling trips the poll-age
    /// rule.
    #[must_use]
    pub fn is_live(&self) -> bool {
        let poll_overdue = matches!(
            (self.last_poll_age, self.max_poll_interval),
            (Some(age), Some(interval)) if age > interval
        );
        !self.closed
            && !self.fatal
            && !poll_overdue
            && !matches!(self.group, Some(GroupHealth::Lost | GroupHealth::Closed))
    }

    /// Whether the client can do its work now: live, at least one broker
    /// connected, and for a group member a [`Stable`](GroupHealth::Stable)
    /// membership. Idle connections close after `connections_max_idle`, so
    /// a client that sends nothing for longer reads not ready until its next
    /// request.
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.is_live()
            && self.brokers_connected > 0
            && self.group.is_none_or(|g| g == GroupHealth::Stable)
    }

    /// Fold one client's health into a handle's: the worst group state, the
    /// consumer closest to its poll interval, the oldest commit, any closed
    /// or fatal client.
    pub(crate) fn fold(&mut self, client: &Self) {
        self.closed |= client.closed;
        self.fatal |= client.fatal;
        self.group = match (self.group, client.group) {
            (Some(a), Some(b)) => Some(if b.severity() > a.severity() { b } else { a }),
            (a, b) => a.or(b),
        };
        let pressure = |h: &Self| match (h.last_poll_age, h.max_poll_interval) {
            (Some(age), Some(interval)) if !interval.is_zero() => {
                age.as_secs_f64() / interval.as_secs_f64()
            }
            _ => 0.0,
        };
        let theirs = pressure(client);
        if self.last_poll_age.is_none() || theirs > pressure(self) {
            self.last_poll_age = client.last_poll_age.or(self.last_poll_age);
            self.max_poll_interval = client.max_poll_interval.or(self.max_poll_interval);
        }
        self.last_commit_age = self.last_commit_age.max(client.last_commit_age);
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    fn member(group: GroupHealth) -> Health {
        Health {
            brokers_connected: 1,
            brokers_known: 1,
            group: Some(group),
            last_poll_age: Some(Duration::from_secs(1)),
            max_poll_interval: Some(Duration::from_secs(300)),
            ..Health::default()
        }
    }

    #[test]
    fn a_rebalance_is_live_but_not_ready() {
        let h = member(GroupHealth::Rebalancing);
        assert!(h.is_live());
        assert!(!h.is_ready());
        assert!(member(GroupHealth::Stable).is_ready());
    }

    #[test]
    fn fenced_is_live_and_lost_is_not() {
        assert!(member(GroupHealth::Fenced).is_live());
        assert!(!member(GroupHealth::Fenced).is_ready());
        assert!(!member(GroupHealth::Lost).is_live());
        assert!(!member(GroupHealth::Closed).is_live());
    }

    #[test]
    fn a_poll_older_than_the_interval_is_not_live() {
        let mut h = member(GroupHealth::Stable);
        h.last_poll_age = Some(Duration::from_secs(301));
        assert!(!h.is_live());
    }

    #[test]
    fn a_fatal_error_or_no_broker_is_not_ready() {
        let producer = Health {
            brokers_connected: 1,
            ..Health::default()
        };
        assert!(producer.is_ready());
        assert!(
            !Health {
                fatal: true,
                ..producer.clone()
            }
            .is_live()
        );
        assert!(
            !Health {
                brokers_connected: 0,
                ..producer
            }
            .is_ready()
        );
    }

    #[test]
    fn a_handle_reports_its_worst_client() {
        let mut handle = Health::default();
        handle.fold(&member(GroupHealth::Stable));
        let mut stalled = member(GroupHealth::Stable);
        stalled.last_poll_age = Some(Duration::from_secs(10));
        stalled.max_poll_interval = Some(Duration::from_secs(5));
        handle.fold(&stalled);
        handle.fold(&member(GroupHealth::Rebalancing));
        assert_eq!(handle.group, Some(GroupHealth::Rebalancing));
        assert_eq!(handle.last_poll_age, Some(Duration::from_secs(10)));
        assert!(!handle.is_live());
    }
}

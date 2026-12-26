//! Broker refusals that waiting cannot repair, such as a missing ACL.
//!
//! The consumer keeps trying a refused partition with its usual backoff, so
//! access granted later is picked up, and returns each refused attempt from
//! `poll`: silence would look like an idle topic.

use std::time::Duration;

use tokio::time::Instant;
use tracing::debug;

use super::state::{PartitionKey, next_backoff};
use super::{Consumer, membership_changed};
use crate::error::{ErrorCode, KrafkaError, Result};

/// Whether the application has to hear about `error`: the same request will
/// not succeed until somebody changes something.
///
/// `UNKNOWN_SERVER_ERROR` says nothing either way and is retried quietly, as
/// in the Java client. A code that says the membership ended is acted on by
/// the group path.
pub(crate) fn is_refusal(error: &KrafkaError) -> bool {
    !error.is_retriable()
        && !membership_changed(error)
        && !matches!(
            error,
            KrafkaError::Closed { .. }
                | KrafkaError::Wakeup
                | KrafkaError::Broker {
                    code: ErrorCode::UnknownServerError,
                    ..
                }
        )
}

/// The refusals of one step, reported as one error.
#[derive(Debug, Default)]
pub(crate) struct Refusals {
    first: Option<KrafkaError>,
    others: usize,
}

impl Refusals {
    /// Keep `error` if it is a refusal, and return whether it is.
    pub(crate) fn note(&mut self, error: &KrafkaError) -> bool {
        if !is_refusal(error) {
            return false;
        }
        match self.first {
            Some(_) => self.others += 1,
            None => self.first = Some(error.clone()),
        }
        true
    }

    /// Keep `code` for the partition `key` if it is a refusal.
    pub(crate) fn note_code(
        &mut self,
        operation: &str,
        key: &PartitionKey,
        code: ErrorCode,
    ) -> bool {
        self.note(&KrafkaError::broker(
            code,
            format!("{operation} refused for {}-{}", key.0, key.1),
        ))
    }

    /// The error to return, naming the first refusal and counting the rest.
    pub(crate) fn into_result(self) -> Result<()> {
        match self.first {
            None => Ok(()),
            Some(KrafkaError::Broker { code, message }) if self.others > 0 => Err(
                KrafkaError::broker(code, format!("{message} (and {} more)", self.others)),
            ),
            Some(error) => Err(error),
        }
    }
}

/// Subscribed topics the cluster refuses to describe, and when to ask again.
#[derive(Debug)]
pub(super) struct RefusedTopics {
    names: Vec<String>,
    retry_at: Instant,
    delay: Duration,
}

impl Consumer {
    /// Return the refusal of a subscribed topic: such a topic has no
    /// partitions to fetch, so nothing else would report it.
    ///
    /// Reported once, then asked about again after 100 ms doubling to 30 s
    /// and reported again while it is still refused.
    pub(super) async fn check_topic_refusals(&self, deadline: Instant) -> Result<()> {
        let now = Instant::now();
        let ask = {
            let state = self.state.lock();
            match &state.refused_topics {
                Some(refused) if now < refused.retry_at => return Ok(()),
                Some(refused) => Some(refused.names.clone()),
                None if !self.metadata.has_topic_errors() => return Ok(()),
                None => None,
            }
        };
        if let Some(names) = &ask {
            let names: Vec<&str> = names.iter().map(String::as_str).collect();
            let refresh = self.metadata.force_refresh(Some(&names));
            match tokio::time::timeout_at(deadline, refresh).await {
                // Not answered in time: the request goes on, and what the
                // cache holds is reported meanwhile, so short polls hear of
                // the refusal too.
                Ok(Ok(())) | Err(_) => {}
                Ok(Err(error)) => {
                    debug!(%error, "asking again about refused topics failed");
                    if let Some(refused) = &mut self.state.lock().refused_topics {
                        refused.retry_at = Instant::now() + refused.delay;
                    }
                    return Ok(());
                }
            }
        }

        let mut state = self.state.lock();
        let mut names: Vec<String> = state
            .subscription
            .iter()
            .filter(|topic| self.topic_refusal(topic).is_some())
            .cloned()
            .collect();
        let previous = state.refused_topics.take().map(|refused| refused.delay);
        if names.is_empty() {
            return Ok(());
        }
        names.sort_unstable();
        let mut refusals = Refusals::default();
        for error in names.iter().filter_map(|topic| self.topic_refusal(topic)) {
            refusals.note(&error);
        }
        let delay = next_backoff(previous);
        state.refused_topics = Some(RefusedTopics {
            names,
            retry_at: Instant::now() + delay,
            delay,
        });
        refusals.into_result()
    }

    /// The refusal the cluster last answered for `topic`.
    fn topic_refusal(&self, topic: &str) -> Option<KrafkaError> {
        let code = self.metadata.topic_error(topic)?;
        let error = KrafkaError::broker(code, format!("metadata refused for topic {topic}"));
        is_refusal(&error).then_some(error)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    fn broker(code: ErrorCode) -> KrafkaError {
        KrafkaError::broker(code, "x")
    }

    #[test]
    fn a_refusal_is_what_only_somebody_else_can_repair() {
        for error in [
            broker(ErrorCode::TopicAuthorizationFailed),
            broker(ErrorCode::GroupAuthorizationFailed),
            broker(ErrorCode::InvalidTopic),
            broker(ErrorCode::UnsupportedVersion),
            KrafkaError::auth("bad password"),
        ] {
            assert!(is_refusal(&error), "{error}");
        }
        for error in [
            broker(ErrorCode::UnknownServerError),
            broker(ErrorCode::NotLeaderForPartition),
            broker(ErrorCode::UnknownTopicOrPartition),
            broker(ErrorCode::StaleMemberEpoch),
            KrafkaError::Wakeup,
            KrafkaError::closed("x"),
            KrafkaError::timeout("x"),
        ] {
            assert!(!is_refusal(&error), "{error}");
        }
    }

    #[test]
    fn one_error_names_the_first_refusal_and_counts_the_rest() {
        let mut refusals = Refusals::default();
        let key = |p| ("orders".to_string(), p);
        refusals.note_code("Fetch", &key(9), ErrorCode::NotLeaderForPartition);
        assert!(Refusals::default().into_result().is_ok());
        for p in 0..3 {
            refusals.note_code("Fetch", &key(p), ErrorCode::TopicAuthorizationFailed);
        }
        let error = refusals.into_result().unwrap_err();
        assert!(error.is_authorization_error());
        let text = error.to_string();
        assert!(
            text.contains("orders-0") && text.contains("(and 2 more)"),
            "{text}"
        );
    }
}

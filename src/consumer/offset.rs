//! Offset management for consumers.

use crate::Offset;

/// What a commit stores for a partition: the next offset to read, and with it
/// the leader epoch and a note of the application's.
///
/// [`Consumer::commit_offsets`](super::Consumer::commit_offsets) and
/// [`TransactionalProducer::send_offsets`](crate::producer::TransactionalProducer::send_offsets)
/// take it. [`ConsumerRecord::next_offset`](super::ConsumerRecord::next_offset)
/// builds the one that marks a record as processed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct OffsetAndMetadata {
    /// The next offset to read: the last processed offset plus one.
    pub offset: Offset,
    /// Leader epoch of the last processed record. A consumer that starts here
    /// uses it to detect that the log was truncated (KIP-320).
    pub leader_epoch: Option<i32>,
    /// A note stored with the offset.
    pub metadata: Option<String>,
}

impl OffsetAndMetadata {
    /// `offset` is the next one to read.
    pub fn new(offset: Offset) -> Self {
        Self {
            offset,
            leader_epoch: None,
            metadata: None,
        }
    }

    /// Set the leader epoch of the last processed record.
    #[must_use]
    pub fn with_leader_epoch(mut self, leader_epoch: i32) -> Self {
        self.leader_epoch = Some(leader_epoch);
        self
    }

    /// Set the note stored with the offset.
    #[must_use]
    pub fn with_metadata(mut self, metadata: impl Into<String>) -> Self {
        self.metadata = Some(metadata.into());
        self
    }
}

impl From<Offset> for OffsetAndMetadata {
    fn from(offset: Offset) -> Self {
        Self::new(offset)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn epoch_and_metadata_are_set_together() {
        let offset = OffsetAndMetadata::new(100);
        assert_eq!((offset.leader_epoch, &offset.metadata), (None, &None));
        let offset = offset.with_leader_epoch(5).with_metadata("note");
        assert_eq!(offset.offset, 100);
        assert_eq!(offset.leader_epoch, Some(5));
        assert_eq!(offset.metadata.as_deref(), Some("note"));
    }
}

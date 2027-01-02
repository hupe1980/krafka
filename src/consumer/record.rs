//! Consumer record types.

use std::sync::Arc;

use bytes::Bytes;

use super::OffsetAndMetadata;
pub use crate::protocol::TimestampType;
use crate::{Headers, Offset, PartitionId, Timestamp};

/// A record consumed from Kafka.
#[non_exhaustive]
#[must_use = "contains data consumed from Kafka"]
#[derive(Clone)]
pub struct ConsumerRecord<K = Bytes, V = Bytes> {
    /// Topic name, shared by every record of the topic in one fetch.
    pub topic: Arc<str>,
    /// Partition.
    pub partition: PartitionId,
    /// Offset within the partition.
    pub offset: Offset,
    /// Timestamp (milliseconds since the epoch).
    pub timestamp: Timestamp,
    /// Whether `timestamp` is the producer's create time or the broker's
    /// log-append time.
    pub timestamp_type: TimestampType,
    /// Record key.
    pub key: Option<K>,
    /// Record value.
    pub value: Option<V>,
    /// Headers in wire order, duplicates and null values kept — the same type
    /// a produced [`Record`](crate::Record) carries. Keys and values are views
    /// into the fetched buffer. A key that is not valid UTF-8 is decoded
    /// lossily (U+FFFD), as Java's `Header.key()` does.
    pub headers: Headers,
    /// Leader epoch.
    pub leader_epoch: Option<i32>,
    /// How many times a share group delivered this record (KIP-932); `None`
    /// for records from a [`Consumer`](super::Consumer).
    pub delivery_count: Option<i16>,
    /// The partition's assignment window at delivery: its position version,
    /// which changes on every (re)assignment, seek and truncation. `0` for a
    /// record no consumer delivered. Read by [`OffsetTracker`](super::OffsetTracker).
    pub(crate) window: u64,
}

impl<K: std::fmt::Debug, V: std::fmt::Debug> std::fmt::Debug for ConsumerRecord<K, V> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConsumerRecord")
            .field("topic", &self.topic)
            .field("partition", &self.partition)
            .field("offset", &self.offset)
            .field("timestamp", &self.timestamp)
            .field("timestamp_type", &self.timestamp_type)
            .field("key", &self.key)
            .field("value", &self.value)
            .field("headers", &self.headers)
            .field("leader_epoch", &self.leader_epoch)
            .field("delivery_count", &self.delivery_count)
            .finish()
    }
}

impl<K, V> ConsumerRecord<K, V> {
    /// The partition this record came from.
    pub fn topic_partition(&self) -> TopicPartition {
        TopicPartition::new(&*self.topic, self.partition)
    }

    /// The offset to commit once this record is processed: the one after it,
    /// with the record's leader epoch.
    pub fn next_offset(&self) -> OffsetAndMetadata {
        OffsetAndMetadata {
            offset: self.offset.saturating_add(1),
            leader_epoch: self.leader_epoch,
            metadata: None,
        }
    }
}

impl ConsumerRecord {
    /// Create a new consumer record.
    pub fn new(
        topic: impl Into<Arc<str>>,
        partition: PartitionId,
        offset: Offset,
        key: Option<Bytes>,
        value: Option<Bytes>,
    ) -> Self {
        Self {
            topic: topic.into(),
            partition,
            offset,
            timestamp: 0,
            timestamp_type: TimestampType::CreateTime,
            key,
            value,
            headers: Headers::new(),
            leader_epoch: None,
            delivery_count: None,
            window: 0,
        }
    }

    pub(super) fn with_fields<K, V>(
        self,
        key: Option<K>,
        value: Option<V>,
    ) -> ConsumerRecord<K, V> {
        ConsumerRecord {
            topic: self.topic,
            partition: self.partition,
            offset: self.offset,
            timestamp: self.timestamp,
            timestamp_type: self.timestamp_type,
            key,
            value,
            headers: self.headers,
            leader_epoch: self.leader_epoch,
            delivery_count: self.delivery_count,
            window: self.window,
        }
    }
}

impl<V> ConsumerRecord<Bytes, V> {
    /// Serialized key size in bytes, or `None` if the key is absent.
    #[inline]
    pub fn serialized_key_size(&self) -> Option<usize> {
        self.key.as_ref().map(|k| k.len())
    }

    /// Get the key as a string if present.
    #[inline]
    pub fn key_str(&self) -> Option<&str> {
        self.key.as_ref().and_then(|k| std::str::from_utf8(k).ok())
    }
}
impl<K> ConsumerRecord<K, Bytes> {
    /// Serialized value size in bytes, or `None` if the value is absent.
    #[inline]
    pub fn serialized_value_size(&self) -> Option<usize> {
        self.value.as_ref().map(|v| v.len())
    }

    /// Get the value as a string if present.
    #[inline]
    pub fn value_str(&self) -> Option<&str> {
        self.value
            .as_ref()
            .and_then(|v| std::str::from_utf8(v).ok())
    }
}
impl<K, V> ConsumerRecord<K, V> {
    /// Returns `true` if this record is a tombstone (delete marker): a key
    /// and no value. Log compaction removes older records for that key.
    #[inline]
    pub fn is_tombstone(&self) -> bool {
        self.key.is_some() && self.value.is_none()
    }
}

/// Represents a topic-partition pair.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct TopicPartition {
    /// Topic name.
    pub topic: String,
    /// Partition ID.
    pub partition: PartitionId,
}

impl TopicPartition {
    /// Create a new topic-partition reference.
    pub fn new(topic: impl Into<String>, partition: PartitionId) -> Self {
        Self {
            topic: topic.into(),
            partition,
        }
    }

    /// Get the topic name.
    #[inline]
    pub fn topic(&self) -> &str {
        &self.topic
    }

    /// Get the partition.
    #[inline]
    pub fn partition(&self) -> PartitionId {
        self.partition
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn test_consumer_record_new() {
        let record = ConsumerRecord::new(
            "test-topic",
            0,
            42,
            Some(Bytes::from("key")),
            Some(Bytes::from("value")),
        );

        assert_eq!(&*record.topic, "test-topic");
        assert_eq!(record.partition, 0);
        assert_eq!(record.offset, 42);
        assert_eq!(record.key_str(), Some("key"));
        assert_eq!(record.value_str(), Some("value"));
        assert_eq!(record.serialized_key_size(), Some(3));
        assert_eq!(record.serialized_value_size(), Some(5));
    }

    #[test]
    fn test_consumer_record_serialized_sizes_absent() {
        let record = ConsumerRecord::new("topic", 0, 0, None, None);
        assert_eq!(record.serialized_key_size(), None);
        assert_eq!(record.serialized_value_size(), None);
    }

    #[test]
    fn test_consumer_record_is_tombstone() {
        // Key + no value → tombstone
        let tombstone = ConsumerRecord::new("t", 0, 0, Some(Bytes::from("key")), None);
        assert!(tombstone.is_tombstone());

        // Key + value → not a tombstone
        let normal = ConsumerRecord::new(
            "t",
            0,
            0,
            Some(Bytes::from("key")),
            Some(Bytes::from("val")),
        );
        assert!(!normal.is_tombstone());

        // No key + no value → not a tombstone (keyless record)
        let keyless = ConsumerRecord::new("t", 0, 0, None, None);
        assert!(!keyless.is_tombstone());

        // No key + value → not a tombstone
        let no_key = ConsumerRecord::new("t", 0, 0, None, Some(Bytes::from("val")));
        assert!(!no_key.is_tombstone());
    }
}

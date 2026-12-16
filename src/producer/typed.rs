//! A producer of typed keys and values.

use std::sync::Arc;

use bytes::Bytes;

use super::{DeliveryHandle, Producer, Record, RecordMetadata};
use crate::error::Result;
use crate::serdes::Serializer;
use crate::{PartitionId, Timestamp};

/// A [`Producer`] that serializes typed keys and values.
///
/// Build each record with [`record`](Self::record). Sending serializes the
/// key, then the value — either may append headers after the ones set on the
/// record — then hands the encoded record to the producer, whose interceptors
/// see the bytes. An unset key or value is not serialized: a record without a
/// value is a tombstone. A serializer error fails the send before anything
/// is reserved or queued.
///
/// # Example
///
/// ```rust,no_run
/// use krafka::Kafka;
/// use krafka::producer::TypedProducer;
/// use krafka::serdes::{Json, Utf8};
///
/// #[derive(serde::Serialize)]
/// struct SignedUp { plan: String }
///
/// # async fn example() -> krafka::Result<()> {
/// let kafka = Kafka::builder("localhost:9092").connect().await?;
/// let producer = kafka.producer().build().await?;
/// let events: TypedProducer<str, SignedUp> = TypedProducer::new(producer, Utf8, Json::new());
/// events
///     .record("events")
///     .key("user-42")
///     .value(&SignedUp { plan: "pro".into() })
///     .header("trace-id", "abc")
///     .send()
///     .await?;
/// events.close().await?;
/// # Ok(())
/// # }
/// ```
pub struct TypedProducer<K: ?Sized, V: ?Sized> {
    producer: Producer,
    key: Arc<dyn Serializer<K>>,
    value: Arc<dyn Serializer<V>>,
}

impl<K: ?Sized, V: ?Sized> std::fmt::Debug for TypedProducer<K, V> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TypedProducer")
            .field("producer", &self.producer)
            .finish_non_exhaustive()
    }
}

impl<K: ?Sized, V: ?Sized> TypedProducer<K, V> {
    /// Wrap `producer` with a key and a value serializer.
    pub fn new(
        producer: Producer,
        key: impl Serializer<K> + 'static,
        value: impl Serializer<V> + 'static,
    ) -> Self {
        Self {
            producer,
            key: Arc::new(key),
            value: Arc::new(value),
        }
    }

    /// Start a record for `topic`. Set its fields, then call
    /// [`send`](TypedRecord::send) or [`enqueue`](TypedRecord::enqueue).
    pub fn record<'a>(&'a self, topic: &'a str) -> TypedRecord<'a, K, V> {
        TypedRecord {
            producer: self,
            topic,
            key: None,
            value: None,
            headers: crate::Headers::new(),
            partition: None,
            timestamp: None,
        }
    }

    /// The producer underneath, for flush, metrics and untyped sends.
    pub fn producer(&self) -> &Producer {
        &self.producer
    }

    /// Unwrap the producer.
    pub fn into_inner(self) -> Producer {
        self.producer
    }

    /// Close the producer underneath; see [`Producer::close`].
    pub async fn close(&self) -> Result<()> {
        self.producer.close().await
    }
}

/// A record being built for a [`TypedProducer`]; see [`TypedProducer::record`].
#[must_use = "a record is sent only by `send` or `enqueue`"]
pub struct TypedRecord<'a, K: ?Sized, V: ?Sized> {
    producer: &'a TypedProducer<K, V>,
    topic: &'a str,
    key: Option<&'a K>,
    value: Option<&'a V>,
    headers: crate::Headers,
    partition: Option<PartitionId>,
    timestamp: Option<Timestamp>,
}

impl<K: ?Sized, V: ?Sized> std::fmt::Debug for TypedRecord<'_, K, V> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TypedRecord")
            .field("topic", &self.topic)
            .field("partition", &self.partition)
            .field("timestamp", &self.timestamp)
            .finish_non_exhaustive()
    }
}

impl<'a, K: ?Sized, V: ?Sized> TypedRecord<'a, K, V> {
    /// The key, serialized by the key serializer.
    pub fn key(mut self, key: &'a K) -> Self {
        self.key = Some(key);
        self
    }

    /// The value, serialized by the value serializer. Without one the record
    /// is a tombstone.
    pub fn value(mut self, value: &'a V) -> Self {
        self.value = Some(value);
        self
    }

    /// Append a header. Headers set here come before any the serializers add.
    pub fn header(mut self, key: impl Into<crate::HeaderKey>, value: impl Into<Bytes>) -> Self {
        self.headers.insert(key, Some(value.into()));
        self
    }

    /// Append a header with a null value.
    pub fn null_header(mut self, key: impl Into<crate::HeaderKey>) -> Self {
        self.headers.insert(key, None);
        self
    }

    /// Replace the headers set so far. The serializers' headers still come
    /// after them.
    pub fn headers(mut self, headers: crate::Headers) -> Self {
        self.headers = headers;
        self
    }

    /// Send to this partition instead of the partitioner's choice.
    pub fn partition(mut self, partition: PartitionId) -> Self {
        self.partition = Some(partition);
        self
    }

    /// The record timestamp in milliseconds since the epoch; the producer's
    /// clock when unset.
    pub fn timestamp(mut self, timestamp: Timestamp) -> Self {
        self.timestamp = Some(timestamp);
        self
    }

    /// Serialize and send, waiting for the broker's acknowledgement.
    ///
    /// Not cancel safe, as [`Producer::send`]: dropped after the record is
    /// queued, it is still delivered.
    pub async fn send(self) -> Result<RecordMetadata> {
        self.enqueue().await?.await
    }

    /// Serialize and queue; see [`Producer::enqueue`].
    pub async fn enqueue(self) -> Result<DeliveryHandle> {
        let typed = self.producer;
        let mut record = Record::new(self.topic, Bytes::new());
        record.headers = self.headers;
        record.partition = self.partition;
        record.timestamp = self.timestamp;
        record.key = self
            .key
            .map(|key| typed.key.serialize(self.topic, &mut record.headers, key))
            .transpose()?;
        record.value = self
            .value
            .map(|value| {
                typed
                    .value
                    .serialize(self.topic, &mut record.headers, value)
            })
            .transpose()?;
        typed.producer.enqueue(record).await
    }
}

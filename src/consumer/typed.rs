//! Typed delivery within the consumer's cancellation boundary.

use std::sync::Arc;

use super::{
    Consumer, ConsumerRecord, ConsumerStream, DeliveryGuard, Duration, KrafkaError, Ordering,
    Result,
};
use crate::serdes::TypedDeserializer;
use bytes::Bytes;

/// A consumer with statically dispatched key and value decoders.
///
/// Construct with [`Consumer::typed`]. The type parameters are the decoders.
/// Their output types determine the fields of each [`ConsumerRecord`].
pub struct TypedConsumer<K, V> {
    consumer: Consumer,
    key: K,
    value: V,
}

impl Consumer {
    /// Decode records before advancing positions. Use `Ok` for a field that
    /// should stay as bytes. Any configured byte transforms run first.
    ///
    /// ```rust,no_run
    /// # async fn example(consumer: krafka::consumer::Consumer) -> krafka::Result<()> {
    /// let orders = consumer.typed(Ok, |bytes: bytes::Bytes| {
    ///     String::from_utf8(bytes.to_vec())
    ///         .map_err(|e| krafka::KrafkaError::serialization(e.to_string()))
    /// });
    /// while let Some(record) = orders.recv().await? {
    ///     if let Some(value) = record.value { println!("{value}"); }
    /// }
    /// # Ok(()) }
    /// ```
    pub fn typed<K: TypedDeserializer, V: TypedDeserializer>(
        self,
        key: K,
        value: V,
    ) -> TypedConsumer<K, V> {
        TypedConsumer {
            consumer: self,
            key,
            value,
        }
    }
}

impl<K: TypedDeserializer, V: TypedDeserializer> TypedConsumer<K, V> {
    /// The underlying consumer for subscriptions, commits, seeks and shutdown.
    /// Calling its receive methods directly bypasses typed decoding.
    pub fn consumer(&self) -> &Consumer {
        &self.consumer
    }

    /// Remove both typed decoders, retaining the current assignment and positions.
    pub fn into_inner(self) -> Consumer {
        self.consumer
    }

    /// Fetch a batch as in [`Consumer::poll`]. The timeout controls fetching.
    /// Bound decoder I/O separately or wrap this call in [`tokio::time::timeout`].
    /// A failed field leaves that record buffered. A successful prefix is
    /// returned first, and the next call retries the failing record.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe. Dropping this future restores undelivered
    /// records. Decoder side effects can repeat. [`Consumer::wakeup`] interrupts a pending decoder.
    /// A heartbeat reporting loss or reassignment interrupts a suspended
    /// decoder and leaves the poll empty. Poll again to apply the group change.
    pub async fn poll(
        &self,
        timeout: Duration,
    ) -> Result<Vec<ConsumerRecord<K::Output, V::Output>>> {
        self.consumer
            .poll_with(timeout, |max| self.deliver(max))
            .await
    }

    /// Receive one decoded record or `None` on close.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe. See the guarantees described on [`Self::poll`].
    pub async fn recv(&self) -> Result<Option<ConsumerRecord<K::Output, V::Output>>> {
        self.consumer.recv_with(|max| self.deliver(max)).await
    }

    /// An async [`Stream`](futures_core::Stream) of decoded records, driven
    /// by [`recv`](Self::recv). It ends when the consumer is closed.
    pub fn stream(&self) -> ConsumerStream<'_, ConsumerRecord<K::Output, V::Output>> {
        ConsumerStream::new(move || self.recv())
    }

    /// Like [`stream`](Self::stream), but holding the `Arc`: the stream is
    /// `'static` and can move into `tokio::spawn`.
    pub fn into_stream(
        self: Arc<Self>,
    ) -> ConsumerStream<'static, ConsumerRecord<K::Output, V::Output>>
    where
        K: 'static,
        V: 'static,
    {
        ConsumerStream::new(move || {
            let consumer = Arc::clone(&self);
            async move { consumer.recv().await }
        })
    }

    pub(super) async fn deliver(
        &self,
        max: usize,
    ) -> Result<Vec<ConsumerRecord<K::Output, V::Output>>> {
        let c = &self.consumer;
        let Some(delivery) = c.state.lock().take_delivery(max) else {
            return Ok(Vec::new());
        };
        let mut guard = DeliveryGuard::new(&c.state, delivery);
        let batch = guard.records_mut();
        let mut decoded = Vec::with_capacity(batch.len());
        // Only byte transforms need a second buffer for the interceptor.
        let mut transformed = (c.key_deserializer.is_some() || c.value_deserializer.is_some())
            .then(|| Vec::with_capacity(batch.len()));
        // Subscribe before checking the flags so a racing close/wakeup cannot be lost.
        let interrupted = c.wakeup_notify.notified();
        if c.is_closed() {
            return Err(KrafkaError::closed("consumer is closed"));
        }
        if c.wakeup_flag.swap(false, Ordering::AcqRel) {
            return Err(KrafkaError::Wakeup);
        }
        let decoding = c.metrics.decoding.enter();
        let failure = tokio::select! {
            biased;
            () = interrupted => {
                if c.is_closed() {
                    return Err(KrafkaError::closed("consumer is closed"));
                }
                c.wakeup_flag.store(false, Ordering::Release);
                return Err(KrafkaError::Wakeup);
            }
            () = async {
                if let Some(group)=&c.group_coordinator {
                    group.ownership_changed().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => return Ok(Vec::new()),
            result = async {
                for record in batch {
                    let fields = transformed.as_ref().map(|_| c.deserialize(record)).transpose()?;
                    let (key, value) = match &fields {
                        Some((k, v)) => (k, v),
                        None => (&record.key, &record.value),
                    };
                    let k = decode(&self.key, record, key, true).await?;
                    let v = decode(&self.value, record, value, false).await?;
                    if let (Some(buffer), Some(fields)) = (&mut transformed, fields) {
                        buffer.push(fields);
                    }
                    decoded.push((k, v));
                }
                Ok::<_, KrafkaError>(())
            } => result.err(),
        };
        // A decoder may have completed on the same tick as a revocation.
        // Dropping the guard restores only records whose versions still match.
        if c.delivery_interrupted() {
            return Ok(Vec::new());
        }
        // No await after this point. Only accepted records reach interceptors.
        drop(decoding);
        let Some(mut records) = guard.finish_current(decoded.len()) else {
            return Ok(Vec::new());
        };
        if let Some(fields) = transformed {
            for (record, (key, value)) in records.iter_mut().zip(fields) {
                record.key = key;
                record.value = value;
            }
        }
        c.observe_delivery(&records, failure)?;
        Ok(records
            .into_iter()
            .zip(decoded)
            .map(|(r, (k, v))| r.with_fields(k, v))
            .collect())
    }
}

async fn decode<D: TypedDeserializer>(
    decoder: &D,
    record: &ConsumerRecord,
    field: &Option<Bytes>,
    is_key: bool,
) -> Result<Option<D::Output>> {
    let Some(payload) = field else {
        return Ok(None);
    };
    decoder
        .deserialize(&record.topic, &record.headers, payload.clone(), is_key)
        .await
        .map(Some)
        .map_err(|source| {
            KrafkaError::record_deserialization(
                &*record.topic,
                record.partition,
                record.offset,
                if is_key { "key" } else { "value" },
                source,
            )
        })
}

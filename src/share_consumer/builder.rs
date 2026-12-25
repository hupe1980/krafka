//! Building a [`ShareConsumer`].

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64};
use std::time::Duration;

use ahash::AHashMap as HashMap;
use parking_lot::Mutex;
use tokio::sync::Notify;
use tracing::info;

use super::ShareConsumer;
use super::commit::{AcknowledgementCommit, AcknowledgementCommitCallback};
use super::config::{AcknowledgementMode, AcquireMode, ShareConsumerConfig};
use super::membership::MemberState;
use super::state::{Inner, State};
use crate::client::Connection;
use crate::error::{KrafkaError, Result};

/// Builder for a [`ShareConsumer`]: share-consumer settings only. Obtain
/// with [`Kafka::share_consumer`](crate::Kafka::share_consumer), or with
/// [`KafkaBuilder::share_consumer`](crate::KafkaBuilder::share_consumer) to
/// validate offline or to build one on its own connection.
///
/// Cloning copies every setting, credentials included, so one checked builder
/// can build again after a failed connect. Clones share the deserializer
/// instances and the commit callback.
#[must_use = "builders do nothing until .build() is called"]
#[derive(Clone)]
pub struct ShareConsumerBuilder {
    connection: Connection,
    config: ShareConsumerConfig,
    /// Optional decoder applied to every consumed record's key.
    key_deserializer: Option<Arc<dyn crate::serdes::Deserializer>>,
    /// Optional decoder applied to every consumed record's value.
    value_deserializer: Option<Arc<dyn crate::serdes::Deserializer>>,
    callback: Option<AcknowledgementCommitCallback>,
}

impl std::fmt::Debug for ShareConsumerBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShareConsumerBuilder")
            .field("group_id", &self.config.group_id)
            .finish_non_exhaustive()
    }
}

impl ShareConsumerBuilder {
    pub(crate) fn new(connection: Connection, group_id: String) -> Self {
        let config = ShareConsumerConfig {
            group_id,
            request_timeout: connection.request_timeout(),
            ..ShareConsumerConfig::default()
        };
        Self {
            connection,
            config,
            key_deserializer: None,
            value_deserializer: None,
            callback: None,
        }
    }

    /// Apply one setting by its Kafka property name, such as
    /// `("max.poll.records", "100")`; durations are milliseconds.
    ///
    /// # Errors
    ///
    /// [`KrafkaError::Config`] for an unknown key
    /// (naming the closest supported one), an unsupported key (naming the
    /// reason), a key of another builder, or an invalid value. No error
    /// contains the value.
    pub fn set(self, key: &str, value: &str) -> crate::Result<Self> {
        crate::properties::set(self, key, value)
    }

    /// Apply every share-consumer key in `props` and skip the keys of the handle,
    /// the other clients and the application, so one file serves every
    /// client.
    ///
    /// # Errors
    ///
    /// As [`set`](Self::set), for the first key that fails.
    pub fn properties(self, props: &crate::Properties) -> crate::Result<Self> {
        crate::properties::apply(self, props)
    }

    /// Every setting, for tests that read a setter's effect back.
    #[cfg(test)]
    pub(crate) fn snapshot(&self) -> String {
        format!("{:?}", self.config)
    }

    /// Decode every record key before it is returned; see
    /// [`ConsumerBuilder::key_deserializer`](crate::consumer::ConsumerBuilder::key_deserializer).
    /// A record that fails to decode is released for redelivery, after the
    /// records before it are returned.
    pub fn key_deserializer(
        mut self,
        deserializer: impl crate::serdes::Deserializer + 'static,
    ) -> Self {
        self.key_deserializer = Some(Arc::new(deserializer));
        self
    }

    /// Decode every record value before it is returned; see
    /// [`key_deserializer`](Self::key_deserializer).
    pub fn value_deserializer(
        mut self,
        deserializer: impl crate::serdes::Deserializer + 'static,
    ) -> Self {
        self.value_deserializer = Some(Arc::new(deserializer));
        self
    }

    /// Set the acknowledgement mode.
    pub fn acknowledgement_mode(mut self, mode: AcknowledgementMode) -> Self {
        self.config.acknowledgement_mode = mode;
        self
    }

    /// Set the maximum number of records returned per `poll()` call.
    ///
    /// Also the `MaxRecords` of every `ShareFetch`, so it bounds how many
    /// records this member holds acquisition locks on from one fetch.
    /// Positive and at most `i32::MAX`. Defaults to 500.
    pub fn max_poll_records(mut self, max: usize) -> Self {
        self.config.max_poll_records = max;
        self
    }

    /// Set how the broker bounds acquisition per `ShareFetch` (KIP-1206).
    ///
    /// [`AcquireMode::RecordLimit`] makes `max_poll_records` a hard limit; it
    /// needs Kafka 4.2+ and fails the first `poll()` with a `Config` error on
    /// an older broker. Defaults to [`AcquireMode::BatchOptimized`].
    pub fn acquire_mode(mut self, mode: AcquireMode) -> Self {
        self.config.acquire_mode = mode;
        self
    }

    /// Set a callback that receives the outcome of every acknowledgement
    /// request, per partition: explicit and implicit acknowledgements,
    /// those piggybacked on fetches, and those sent by `commit()` and
    /// `close()`.
    ///
    /// It runs on a background task between requests, so it must be quick;
    /// a panic in it is caught and logged.
    pub fn acknowledgement_commit_callback(
        mut self,
        callback: impl Fn(&AcknowledgementCommit) + Send + Sync + 'static,
    ) -> Self {
        self.callback = Some(Arc::new(callback));
        self
    }

    /// Set how long a broker may hold a `ShareFetch` waiting for
    /// [`fetch_min_bytes`](Self::fetch_min_bytes) to accumulate.
    ///
    /// Capped by the `poll()` timeout, so a short poll is never made to wait
    /// for a long fetch. Defaults to 500 ms — the same trade as the regular
    /// consumer's [`fetch_max_wait`](crate::consumer::ConsumerBuilder::fetch_max_wait).
    pub fn fetch_max_wait(mut self, wait: Duration) -> Self {
        self.config.fetch_max_wait = wait;
        self
    }

    /// Set the minimum bytes a broker must have before answering a
    /// `ShareFetch`.
    ///
    /// Raising it trades latency for fewer, fuller responses; the broker still
    /// answers after [`fetch_max_wait`](Self::fetch_max_wait) regardless.
    /// Defaults to 1 (answer as soon as anything is available).
    pub fn fetch_min_bytes(mut self, bytes: usize) -> Self {
        self.config.fetch_min_bytes = bytes;
        self
    }

    /// Set the maximum bytes one `ShareFetch` response may carry.
    ///
    /// Positive and at most `i32::MAX`. Defaults to 50 MiB, matching the
    /// regular consumer's `fetch_max_bytes`.
    pub fn fetch_max_bytes(mut self, bytes: usize) -> Self {
        self.config.fetch_max_bytes = bytes;
        self
    }

    /// Set the batch size the broker should aim for when acquiring records
    /// (KIP-932 `BatchSize`).
    ///
    /// A hint, not a limit, capped at `max_poll_records`; positive.
    /// Defaults to 500.
    pub fn batch_size(mut self, size: usize) -> Self {
        self.config.batch_size = size;
        self
    }

    /// Set the client rack ID.
    pub fn client_rack(mut self, rack: impl Into<String>) -> Self {
        self.config.client_rack = Some(rack.into());
        self
    }

    /// Set the maximum decompressed size for record batches.
    ///
    /// Compressed payloads that decompress beyond this limit are rejected as
    /// potential compression bombs. Defaults to 128 MiB.
    pub fn max_decompressed_size(mut self, size: usize) -> Self {
        self.config.max_decompressed_size = size;
        self
    }

    /// Push this consumer's metrics to the brokers when a cluster operator
    /// subscribes to them (KIP-714, Java `enable.metrics.push`). Default: on.
    /// Nothing is sent to a cluster without a client-telemetry plugin.
    pub fn metrics_push(mut self, enable: bool) -> Self {
        self.config.metrics_push = enable;
        self
    }

    /// Check every setting [`build`](Self::build) checks, without a broker,
    /// a network or an async runtime, including the connection settings of a
    /// builder from
    /// [`KafkaBuilder::share_consumer`](crate::KafkaBuilder::share_consumer).
    ///
    /// # Errors
    ///
    /// [`KrafkaError::Config`] naming the first invalid setting.
    pub fn validate(&self) -> Result<()> {
        self.connection.validate()?;
        if self.config.group_id.is_empty() {
            return Err(KrafkaError::config(
                "group_id is required for share consumers",
            ));
        }
        use crate::consumer::wire_size;
        wire_size("max_poll_records", self.config.max_poll_records, true)?;
        wire_size("batch_size", self.config.batch_size, true)?;
        wire_size("fetch_min_bytes", self.config.fetch_min_bytes, false)?;
        wire_size("fetch_max_bytes", self.config.fetch_max_bytes, true)?;
        Ok(())
    }

    /// Build the share consumer. From a [`Kafka`](crate::Kafka) handle it
    /// contacts no broker: the group is joined by
    /// [`subscribe`](ShareConsumer::subscribe). From a
    /// [`KafkaBuilder`](crate::KafkaBuilder) it connects first.
    ///
    /// # Errors
    ///
    /// [`KrafkaError::Config`] naming the setting for an invalid
    /// configuration; from a `KafkaBuilder`, every error of
    /// [`connect`](crate::KafkaBuilder::connect).
    pub async fn build(self) -> Result<ShareConsumer> {
        self.validate()?;
        let ShareConsumerBuilder {
            connection,
            config,
            key_deserializer,
            value_deserializer,
            callback,
        } = self;
        let kafka = connection.connect().await?;
        info!(group_id = %config.group_id, "share consumer created");
        let metrics = Arc::new(crate::metrics::ConsumerRecorder::default());
        let metrics_source = crate::metrics::MetricsSource::consumer(&kafka, Arc::clone(&metrics));
        let telemetry = crate::telemetry::Telemetry::start(
            config.metrics_push,
            &kafka,
            crate::telemetry::ClientType::Consumer,
            Arc::clone(&metrics_source),
        );
        let inner = Arc::new(Inner {
            config,
            metadata: Arc::clone(kafka.metadata()),
            pool: Arc::clone(kafka.pool()),
            coordination_slot: kafka.pool().coordination_slot(),
            metrics,
            metrics_source,
            telemetry,
            key_deserializer,
            value_deserializer,
            callback,
            member: Mutex::new(MemberState::new()),
            state: Mutex::new(State::default()),
            records_ready: Notify::new(),
            poll_lock: tokio::sync::Mutex::new(()),
            closed: AtomicBool::new(false),
            shut_down: AtomicBool::new(false),
            wakeup: AtomicBool::new(false),
            session_generation: AtomicU64::new(0),
            acquisition_lock_timeout_ms: AtomicI32::new(-1),
            nodes: Mutex::new(HashMap::new()),
            heartbeat_task: Mutex::new(None),
        });
        inner
            .metrics_source
            .set_probe(super::ShareProbe(Arc::downgrade(&inner)));
        Ok(ShareConsumer(inner))
    }
}

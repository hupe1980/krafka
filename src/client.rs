//! The shared [`Kafka`] handle: one place for every connection setting.
//!
//! A `Kafka` owns a connection pool and a cluster-metadata cache. Every client
//! is built from it — [`producer`](Kafka::producer),
//! [`consumer`](Kafka::consumer), [`share_consumer`](Kafka::share_consumer),
//! [`admin`](Kafka::admin) — and shares both, so one producer and two
//! consumers against a 5-broker cluster open 5 connections, not 15. Role
//! builders carry only role settings: a client cannot run with security,
//! transport or a `client_id` other than the handle's.
//!
//! The handle is cheap to clone. Clients hold a clone, so dropping the handle
//! while clients are alive is fine; the pool closes when its last owner is
//! dropped. Separate pools — a different identity, different credentials, an
//! isolated failure domain — are separate handles.
//!
//! ```rust,no_run
//! use krafka::Kafka;
//!
//! # async fn example() -> krafka::Result<()> {
//! let kafka = Kafka::builder("localhost:9092")
//!     .client_id("orders")
//!     .connect()
//!     .await?;
//!
//! let producer = kafka.producer().build().await?;
//! let consumer = kafka.consumer("my-group").build().await?;
//! # Ok(())
//! # }
//! ```

use std::sync::{Arc, Weak};
use std::time::Duration;

use tracing::info;

use crate::auth::AuthConfig;
use crate::error::{KrafkaError, Result};
use crate::metadata::{ClusterMetadata, MetadataRecoveryStrategy};
use crate::metrics::{Metrics, MetricsSource};
use crate::network::{
    ConnectionConfig, ConnectionPool, ProxyConfig, TransportConfig, TransportConfigBuilder,
};

/// A connection to a Kafka cluster that every client is built from.
///
/// Construct with [`Kafka::builder`]. Cheap to clone: clones share the pool
/// and the metadata cache.
#[derive(Clone)]
pub struct Kafka {
    inner: Arc<KafkaInner>,
}

struct KafkaInner {
    pool: Arc<ConnectionPool>,
    metadata: Arc<ClusterMetadata>,
    client_id: String,
    request_timeout: Duration,
    /// The clients built from this handle, for [`Kafka::metrics`].
    clients: parking_lot::Mutex<Vec<Weak<MetricsSource>>>,
}

impl std::fmt::Debug for Kafka {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Kafka")
            .field("client_id", &self.inner.client_id)
            .field("connections", &self.inner.pool.len())
            .finish_non_exhaustive()
    }
}

impl Kafka {
    /// Start configuring a connection to `bootstrap_servers`, a
    /// comma-separated list of `host:port` pairs such as
    /// `"broker1:9092,broker2:9092"`.
    pub fn builder(bootstrap_servers: impl Into<String>) -> KafkaBuilder {
        KafkaBuilder {
            bootstrap_servers: bootstrap_servers.into(),
            client_id: "krafka".to_string(),
            security: None,
            request_timeout: Duration::from_secs(30),
            connect_timeout: crate::network::DEFAULT_CONNECT_TIMEOUT,
            metadata_max_age: Duration::from_secs(300),
            metadata_recovery_strategy: MetadataRecoveryStrategy::Rebootstrap,
            metadata_recovery_rebootstrap_trigger: Duration::from_secs(300),
            metadata_topic_cache_ttl: Some(Duration::from_secs(300)),
            allow_auto_create_topics: false,
            bootstrap_resolve_timeout: Duration::ZERO,
            transport: TransportConfig::builder(),
            security_properties: crate::Properties::new(),
            #[cfg(feature = "test-broker")]
            connector: None,
        }
    }

    /// Start configuring a connection from Kafka properties, such as a
    /// `client.properties` file: `bootstrap.servers` is required, and the
    /// other connection and security keys are applied as by
    /// [`KafkaBuilder::properties`].
    ///
    /// ```rust,no_run
    /// use krafka::{Kafka, Properties};
    ///
    /// # async fn example() -> krafka::Result<()> {
    /// let props = Properties::parse(
    ///     "bootstrap.servers=broker1:9092,broker2:9092\n\
    ///      client.id=orders\n\
    ///      linger.ms=5\n",
    /// )?;
    /// let kafka = Kafka::builder_from_properties(&props)?.connect().await?;
    /// // Role keys such as `linger.ms` go to the role builder.
    /// let producer = kafka.producer().properties(&props)?.build().await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// [`KrafkaError::Config`] when `bootstrap.servers` is missing, plus
    /// every error of [`KafkaBuilder::properties`].
    pub fn builder_from_properties(props: &crate::Properties) -> Result<KafkaBuilder> {
        let servers = props
            .get("bootstrap.servers")
            .or_else(|| props.get("metadata.broker.list"))
            .filter(|v| !v.trim().is_empty())
            .ok_or_else(|| KrafkaError::config("bootstrap.servers is required"))?;
        Self::builder(servers.trim()).properties(props)
    }

    /// Start configuring a connection from `KAFKA_*` environment variables:
    /// [`builder_from_properties`](Self::builder_from_properties) over
    /// [`Properties::from_env`](crate::Properties::from_env), so
    /// `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_SECURITY_PROTOCOL`,
    /// `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME` or
    /// `KAFKA_SSL_CA_LOCATION` set the property of the same name.
    ///
    /// The result is an ordinary builder, so any setting can still be
    /// overridden in code before [`connect`](KafkaBuilder::connect).
    ///
    /// ```rust,no_run
    /// # async fn example() -> krafka::Result<()> {
    /// let kafka = krafka::Kafka::builder_from_env()?.connect().await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// [`KrafkaError::Config`] when `KAFKA_BOOTSTRAP_SERVERS` is unset or
    /// empty, plus every error of
    /// [`builder_from_properties`](Self::builder_from_properties).
    pub fn builder_from_env() -> Result<KafkaBuilder> {
        Self::builder_from_env_props(&crate::Properties::from_env())
    }

    /// [`builder_from_env`](Self::builder_from_env) over given properties.
    fn builder_from_env_props(props: &crate::Properties) -> Result<KafkaBuilder> {
        if props.get("bootstrap.servers").is_none() {
            return Err(KrafkaError::config("KAFKA_BOOTSTRAP_SERVERS not set"));
        }
        Self::builder_from_properties(props)
    }

    /// Start a producer.
    pub fn producer(&self) -> crate::producer::ProducerBuilder {
        crate::producer::ProducerBuilder::new(Connection::Ready(self.clone()))
    }

    /// Start a consumer in consumer group `group_id`.
    pub fn consumer(&self, group_id: impl Into<String>) -> crate::consumer::ConsumerBuilder {
        crate::consumer::ConsumerBuilder::new(
            Connection::Ready(self.clone()),
            Some(group_id.into()),
        )
    }

    /// Start a consumer that belongs to no group: partitions are
    /// [`assign`](crate::consumer::Consumer::assign)ed by hand (or every
    /// partition of the subscribed topics is taken), and offsets are not
    /// committed.
    pub fn consumer_without_group(&self) -> crate::consumer::ConsumerBuilder {
        crate::consumer::ConsumerBuilder::new(Connection::Ready(self.clone()), None)
    }

    /// Start a share consumer (KIP-932) in share group `group_id`.
    pub fn share_consumer(
        &self,
        group_id: impl Into<String>,
    ) -> crate::share_consumer::ShareConsumerBuilder {
        crate::share_consumer::ShareConsumerBuilder::new(
            Connection::Ready(self.clone()),
            group_id.into(),
        )
    }

    /// An admin client. Contacts no broker until its first call.
    pub fn admin(&self) -> crate::admin::AdminClient {
        crate::admin::AdminClient::new(self.clone())
    }

    /// Reload the TLS material and use it for every connection opened from
    /// now on, by every client of this handle (KIP-1288): files are read
    /// again, in-memory PEM is parsed again, and a client identity provider
    /// is called once. Existing TLS sessions are unaffected. No-op without
    /// TLS.
    ///
    /// # Errors
    ///
    /// Returns an error if the material cannot be read, fetched or parsed;
    /// the previous material stays active.
    pub async fn refresh_tls(&self) -> Result<()> {
        self.inner.pool.refresh_tls().await
    }

    /// Replace the bootstrap server list used when the client falls back to
    /// bootstrapping (KIP-899). Existing connections stay open.
    ///
    /// # Errors
    ///
    /// Returns an error if `servers` is empty.
    pub fn update_seed_brokers(&self, servers: Vec<String>) -> Result<()> {
        self.inner.metadata.update_seed_brokers(servers)
    }

    /// Close every connection, clear the metadata cache and rediscover the
    /// cluster from the bootstrap servers (KIP-899).
    pub async fn rebootstrap(&self) {
        self.inner.metadata.rebootstrap().await;
    }

    /// The metrics of every live client built from this handle, summed, with
    /// the shared pool's connection counters counted once. The snapshot
    /// carries no `client_id`, so its
    /// [`prometheus_text`](Metrics::prometheus_text) has no client label.
    ///
    /// A client's counters leave the sum when the client is dropped.
    pub fn metrics(&self) -> Metrics {
        let mut total = Metrics::default();
        self.inner
            .clients
            .lock()
            .retain(|client| match client.upgrade() {
                Some(source) => {
                    total.add_client(&source.client_counters());
                    true
                }
                None => false,
            });
        total.connections = self.inner.pool.metrics();
        total
    }

    /// The health of every live client built from this handle, folded into
    /// one snapshot for a single liveness or readiness handler: the worst
    /// group state, the consumer closest to its `max_poll_interval`, and any
    /// closed client or fatal error. Read without I/O.
    ///
    /// ```rust,no_run
    /// # fn example(kafka: &krafka::Kafka) {
    /// let health = kafka.health();
    /// let status = if health.is_ready() { 200 } else { 503 };
    /// # let _ = status;
    /// # }
    /// ```
    pub fn health(&self) -> crate::metrics::Health {
        let mut total =
            crate::metrics::Health::connectivity(&self.inner.pool, &self.inner.metadata);
        self.inner
            .clients
            .lock()
            .retain(|client| match client.upgrade() {
                Some(source) => {
                    total.fold(&source.health());
                    true
                }
                None => false,
            });
        total
    }

    /// Count `source` in [`Kafka::metrics`] while it lives.
    pub(crate) fn register_metrics(&self, source: &Arc<MetricsSource>) {
        let mut clients = self.inner.clients.lock();
        clients.retain(|client| client.strong_count() > 0);
        clients.push(Arc::downgrade(source));
    }

    pub(crate) fn pool(&self) -> &Arc<ConnectionPool> {
        &self.inner.pool
    }

    pub(crate) fn metadata(&self) -> &Arc<ClusterMetadata> {
        &self.inner.metadata
    }

    pub(crate) fn client_id(&self) -> &str {
        &self.inner.client_id
    }

    pub(crate) fn request_timeout(&self) -> Duration {
        self.inner.request_timeout
    }

    /// A handle over an unconnected pool, for unit tests that exercise a
    /// builder's validation without a broker.
    #[cfg(test)]
    pub(crate) fn detached() -> Self {
        let pool = Arc::new(ConnectionPool::new(ConnectionConfig::default()));
        let metadata = Arc::new(ClusterMetadata::new(
            vec!["localhost:9092".to_string()],
            Arc::clone(&pool),
            Duration::from_secs(300),
        ));
        Self {
            inner: Arc::new(KafkaInner {
                pool,
                metadata,
                client_id: "krafka".to_string(),
                request_timeout: Duration::from_secs(30),
                clients: parking_lot::Mutex::default(),
            }),
        }
    }
}

/// How a client's `close_with` shuts down.
///
/// Every client has `close()`, which is `close_with(CloseOptions::new())`.
/// Without a timeout each client uses its own default: a producer waits for
/// every queued record, a consumer and a share consumer bound the close by
/// 30 s.
#[derive(Debug, Clone, Copy, Default)]
#[non_exhaustive]
pub struct CloseOptions {
    pub(crate) timeout: Option<Duration>,
    pub(crate) group_membership_operation: GroupMembershipOperation,
}

impl CloseOptions {
    /// The client's default close.
    pub fn new() -> Self {
        Self::default()
    }

    /// Bound the whole close by `timeout`.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Whether a [`Consumer`](crate::consumer::Consumer) in a group leaves it
    /// on close (KIP-1092). Other clients ignore it: a share consumer always
    /// leaves its group.
    pub fn group_membership_operation(mut self, operation: GroupMembershipOperation) -> Self {
        self.group_membership_operation = operation;
        self
    }
}

/// What a closing [`Consumer`](crate::consumer::Consumer) does about its group
/// membership (KIP-1092), set with
/// [`CloseOptions::group_membership_operation`].
///
/// | | Classic protocol | Consumer protocol (KIP-848) |
/// |---|---|---|
/// | `Default`, dynamic member | `LeaveGroup` | heartbeat at epoch −1 |
/// | `Default`, static member | nothing | heartbeat at epoch −2 |
/// | `LeaveGroup` | `LeaveGroup` (with the instance id) | heartbeat at epoch −1 |
/// | `RemainInGroup` | nothing | nothing |
///
/// A member that remains keeps its partitions until the session timeout
/// expires, so a restart within it rejoins without a rebalance only if it is a
/// static member; a dynamic member that remains is removed when its session
/// times out.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum GroupMembershipOperation {
    /// Dynamic members leave; static members keep their membership.
    #[default]
    Default,
    /// Leave the group, static members included.
    LeaveGroup,
    /// Send nothing: the coordinator removes the member when its session
    /// expires.
    RemainInGroup,
}

/// Where a role builder gets its connection: a connected handle, or the
/// settings to connect with when the client is built.
#[derive(Clone)]
pub(crate) enum Connection {
    Ready(Kafka),
    Pending(Box<KafkaBuilder>),
}

impl Connection {
    pub(crate) fn request_timeout(&self) -> Duration {
        match self {
            Self::Ready(kafka) => kafka.request_timeout(),
            Self::Pending(builder) => builder.request_timeout,
        }
    }

    /// The connection settings' own checks; a connected handle passed them.
    pub(crate) fn validate(&self) -> Result<()> {
        match self {
            Self::Ready(_) => Ok(()),
            Self::Pending(builder) => builder.validate(),
        }
    }

    pub(crate) async fn connect(self) -> Result<Kafka> {
        match self {
            Self::Ready(kafka) => Ok(kafka),
            Self::Pending(builder) => builder.connect().await,
        }
    }
}

/// A [`KafkaBuilder`] whose settings passed the synchronous checks.
struct Prepared {
    builder: KafkaBuilder,
    transport: crate::network::TransportConfig,
    bootstrap_servers: Vec<String>,
    pool_config: ConnectionConfig,
}

/// Builder for [`Kafka`]: every connection setting.
///
/// Obtain with [`Kafka::builder`]. [`validate`](Self::validate) checks the
/// settings without a broker; [`connect`](Self::connect) checks them again
/// and connects. Cloning copies every setting, credentials included.
#[must_use = "builders do nothing until .connect().await or a role builder's .build().await is called"]
#[derive(Clone)]
pub struct KafkaBuilder {
    bootstrap_servers: String,
    client_id: String,
    security: Option<AuthConfig>,
    request_timeout: Duration,
    connect_timeout: Duration,
    metadata_max_age: Duration,
    metadata_recovery_strategy: MetadataRecoveryStrategy,
    metadata_recovery_rebootstrap_trigger: Duration,
    metadata_topic_cache_ttl: Option<Duration>,
    allow_auto_create_topics: bool,
    bootstrap_resolve_timeout: Duration,
    transport: TransportConfigBuilder,
    /// `security.protocol`, `sasl.*` and `ssl.*` properties, assembled into
    /// the security settings by `connect`.
    security_properties: crate::Properties,
    #[cfg(feature = "test-broker")]
    connector: Option<crate::network::connector::Connector>,
}

impl std::fmt::Debug for KafkaBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaBuilder")
            .field("bootstrap_servers", &self.bootstrap_servers)
            .field("client_id", &self.client_id)
            .finish_non_exhaustive()
    }
}

impl KafkaBuilder {
    /// Apply one setting by its Kafka property name, such as
    /// `("request.timeout.ms", "15000")` or `("security.protocol",
    /// "SASL_SSL")`; durations are milliseconds. Security keys are checked
    /// together at [`connect`](Self::connect).
    ///
    /// # Errors
    ///
    /// [`KrafkaError::Config`] for an unknown key (naming the closest
    /// supported one), an unsupported key (naming the reason), a key of a
    /// role builder, or an invalid value. No error contains the value.
    pub fn set(self, key: &str, value: &str) -> Result<Self> {
        crate::properties::set(self, key, value)
    }

    /// Apply every connection and security key in `props` and skip the keys
    /// of the role builders and of the application (`group.id`,
    /// serializers, …), so one file serves the handle and every client.
    ///
    /// # Errors
    ///
    /// As [`set`](Self::set), for the first key that fails; nothing is
    /// applied then.
    pub fn properties(self, props: &crate::Properties) -> Result<Self> {
        crate::properties::apply(self, props)
    }

    pub(crate) fn bootstrap_servers(mut self, servers: String) -> Self {
        self.bootstrap_servers = servers;
        self
    }

    pub(crate) fn security_property(mut self, key: &str, value: &str) -> Self {
        self.security_properties.insert(key, value);
        self
    }

    /// The client id sent in every request header. Default: `"krafka"`.
    ///
    /// Shared by every client of the handle; build a second handle for a
    /// second identity.
    pub fn client_id(mut self, client_id: impl Into<String>) -> Self {
        self.client_id = client_id.into();
        self
    }

    /// TLS and SASL for every connection: see [`AuthConfig`]. Default:
    /// plaintext.
    pub fn security(mut self, security: AuthConfig) -> Self {
        self.security = Some(security);
        self
    }

    /// How long one request may wait for its response. Default: 30 s.
    ///
    /// Initial cluster discovery shares one request timeout across all seeds.
    /// Must be at least [`connect_timeout`](Self::connect_timeout): a
    /// request's clock covers establishing the connection it is sent over.
    pub fn request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    /// Time to establish one broker connection, including TLS and SASL.
    /// Default: 10 s.
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// How long cluster metadata may be cached before a background refresh.
    /// Default: 5 min.
    pub fn metadata_max_age(mut self, age: Duration) -> Self {
        self.metadata_max_age = age;
        self
    }

    /// What to do when every known broker is unreachable (KIP-899).
    /// Default: [`MetadataRecoveryStrategy::Rebootstrap`].
    pub fn metadata_recovery_strategy(mut self, strategy: MetadataRecoveryStrategy) -> Self {
        self.metadata_recovery_strategy = strategy;
        self
    }

    /// How long metadata refreshes may keep failing before the client
    /// rebootstraps (KIP-1102). Default: 5 min.
    pub fn metadata_recovery_rebootstrap_trigger(mut self, duration: Duration) -> Self {
        self.metadata_recovery_rebootstrap_trigger = duration;
        self
    }

    /// Evict topics idle longer than this on the next partial metadata
    /// refresh (Java `metadata.max.idle.ms`). Defaults to five minutes.
    /// `None` disables idle eviction. No background timer runs.
    pub fn metadata_topic_cache_ttl(mut self, ttl: Option<Duration>) -> Self {
        self.metadata_topic_cache_ttl = ttl;
        self
    }

    /// Let the broker create a topic a client asks about but the cluster does
    /// not have (`allow.auto.create.topics`; the broker must also have
    /// `auto.create.topics.enable=true`). Default: `false` — a typo'd topic
    /// name otherwise silently becomes a real topic.
    pub fn allow_auto_create_topics(mut self, allow: bool) -> Self {
        self.allow_auto_create_topics = allow;
        self
    }

    /// How long [`connect`](Self::connect) keeps retrying while no bootstrap
    /// server name resolves (Java `bootstrap.resolve.timeout.ms`, KIP-909).
    /// Default: zero — fail at once. Set it for a service that may start
    /// before its Kafka DNS records exist. Not used with a [`proxy`](Self::proxy),
    /// which resolves names itself.
    pub fn bootstrap_resolve_timeout(mut self, timeout: Duration) -> Self {
        self.bootstrap_resolve_timeout = timeout;
        self
    }

    /// Route every connection through a SOCKS5 proxy. Default: direct.
    pub fn proxy(mut self, proxy: ProxyConfig) -> Self {
        self.transport = self.transport.proxy(proxy);
        self
    }

    /// Disable Nagle's algorithm on every broker socket. Default: `true`.
    pub fn tcp_nodelay(mut self, enabled: bool) -> Self {
        self.transport = self.transport.tcp_nodelay(enabled);
        self
    }

    /// TCP keepalive interval, or `None` to leave keepalive off.
    /// Default: 60 s. Set it below the idle timeout of any firewall or load
    /// balancer between the client and the brokers.
    pub fn tcp_keepalive(mut self, interval: Option<Duration>) -> Self {
        self.transport = self.transport.tcp_keepalive(interval);
        self
    }

    /// Largest response frame accepted, in bytes. Default: 100 MiB; at least
    /// 1 KiB. A frame declaring more closes the connection.
    pub fn max_response_size(mut self, bytes: usize) -> Self {
        self.transport = self.transport.max_response_size(bytes);
        self
    }

    /// Requests that may be outstanding on one connection before senders
    /// wait. Default: 10; at least 1.
    pub fn max_in_flight_requests(mut self, max: usize) -> Self {
        self.transport = self.transport.max_in_flight_requests(max);
        self
    }

    /// `SO_SNDBUF` for every broker socket, or `None` for the OS default
    /// (Java `send.buffer.bytes`). Default: `None`.
    pub fn socket_send_buffer(mut self, bytes: Option<usize>) -> Self {
        self.transport = self.transport.socket_send_buffer(bytes);
        self
    }

    /// `SO_RCVBUF` for every broker socket, or `None` for the OS default
    /// (Java `receive.buffer.bytes`). Default: `None`.
    pub fn socket_receive_buffer(mut self, bytes: Option<usize>) -> Self {
        self.transport = self.transport.socket_receive_buffer(bytes);
        self
    }

    /// Stagger between parallel connection attempts to one broker's
    /// addresses (Happy Eyeballs, RFC 8305). Default: 250 ms, clamped to
    /// 100 ms – 2 s.
    pub fn connection_attempt_delay(mut self, delay: Duration) -> Self {
        self.transport = self.transport.connection_attempt_delay(delay);
        self
    }

    /// How long a connection may sit unused before it is closed, or `None`
    /// to keep it (Java `connections.max.idle.ms`). Default: 9 min.
    pub fn connections_max_idle(mut self, max_idle: Option<Duration>) -> Self {
        self.transport = self.transport.connections_max_idle(max_idle);
        self
    }

    /// Cap on live connections across all brokers, or `None` for no cap.
    /// Fetch and coordination use private sockets when the cap leaves
    /// room for a shared data connection per known broker.
    pub fn max_connections(mut self, limit: Option<usize>) -> Self {
        self.transport = self.transport.max_connections(limit);
        self
    }

    /// Reload the TLS material every `interval` (KIP-1288), as
    /// [`Kafka::refresh_tls`] does, or `None` to reload only on that call.
    /// Default: `None`.
    pub fn tls_reload_interval(mut self, interval: Option<Duration>) -> Self {
        self.transport = self.transport.tls_reload_interval(interval);
        self
    }

    /// The security properties `connect` will assemble.
    #[cfg(test)]
    pub(crate) fn pending_security(&self) -> &crate::Properties {
        &self.security_properties
    }

    /// Every setting, for tests that read a setter's effect back.
    #[cfg(test)]
    pub(crate) fn snapshot(&self) -> String {
        format!(
            "{} {} {:?} {:?} {:?} {:?} {:?} {:?} {:?} {:?} {:?} {:?} {:?}",
            self.bootstrap_servers,
            self.client_id,
            self.security.is_some(),
            self.request_timeout,
            self.connect_timeout,
            self.metadata_max_age,
            self.metadata_recovery_strategy,
            self.metadata_recovery_rebootstrap_trigger,
            self.bootstrap_resolve_timeout,
            self.metadata_topic_cache_ttl,
            self.allow_auto_create_topics,
            self.transport,
            self.security_properties,
        )
    }

    /// Dial every broker through `connector` instead of the network.
    #[cfg(feature = "test-broker")]
    pub(crate) fn connector(mut self, connector: crate::network::connector::Connector) -> Self {
        self.connector = Some(connector);
        self
    }

    /// Start a producer on a connection of its own, made by
    /// [`build`](crate::producer::ProducerBuilder::build). Its
    /// [`validate`](crate::producer::ProducerBuilder::validate) checks the
    /// producer and these connection settings together, with no broker.
    ///
    /// Several clients should share one handle: [`connect`](Self::connect)
    /// once and use [`Kafka::producer`].
    ///
    /// ```rust
    /// use krafka::Kafka;
    ///
    /// let producer = Kafka::builder("broker:9092").producer().batch_size(64 * 1024);
    /// producer.validate()?;
    /// # Ok::<(), krafka::KrafkaError>(())
    /// ```
    pub fn producer(self) -> crate::producer::ProducerBuilder {
        crate::producer::ProducerBuilder::new(Connection::Pending(Box::new(self)))
    }

    /// Start a consumer in group `group_id` on a connection of its own; see
    /// [`producer`](Self::producer).
    pub fn consumer(self, group_id: impl Into<String>) -> crate::consumer::ConsumerBuilder {
        crate::consumer::ConsumerBuilder::new(
            Connection::Pending(Box::new(self)),
            Some(group_id.into()),
        )
    }

    /// Start a consumer without a group on a connection of its own; see
    /// [`producer`](Self::producer).
    pub fn consumer_without_group(self) -> crate::consumer::ConsumerBuilder {
        crate::consumer::ConsumerBuilder::new(Connection::Pending(Box::new(self)), None)
    }

    /// Start a share consumer in share group `group_id` on a connection of
    /// its own; see [`producer`](Self::producer).
    pub fn share_consumer(
        self,
        group_id: impl Into<String>,
    ) -> crate::share_consumer::ShareConsumerBuilder {
        crate::share_consumer::ShareConsumerBuilder::new(
            Connection::Pending(Box::new(self)),
            group_id.into(),
        )
    }

    /// Check every setting [`connect`](Self::connect) checks, without a
    /// broker, a network or an async runtime: the bootstrap list, the client
    /// id, the security settings and the transport limits. Certificate and
    /// key files are read by `connect`, not here.
    ///
    /// The role builders' `validate`, reached through
    /// [`producer`](Self::producer) and its siblings, also checks this.
    ///
    /// # Errors
    ///
    /// [`KrafkaError::Config`] naming the first invalid setting.
    pub fn validate(&self) -> Result<()> {
        self.clone().prepare().map(drop)
    }

    /// The synchronous half of [`connect`](Self::connect).
    fn prepare(mut self) -> Result<Prepared> {
        if self.bootstrap_servers.trim().is_empty() {
            return Err(KrafkaError::config("bootstrap_servers is required"));
        }
        if self.client_id.len() > i16::MAX as usize {
            return Err(KrafkaError::config(format!(
                "client_id is {} bytes, exceeding the Kafka wire limit of {}",
                self.client_id.len(),
                i16::MAX
            )));
        }
        let security = match (
            self.security.take(),
            crate::properties::security(&self.security_properties)?,
        ) {
            (Some(_), Some(_)) => {
                return Err(KrafkaError::config(
                    "security is set both with KafkaBuilder::security and by security \
                     properties; use one",
                ));
            }
            (code, properties) => code.or(properties),
        };
        if let Some(security) = &security {
            security.validate()?;
        }
        let transport = std::mem::take(&mut self.transport).build()?;
        let bootstrap_servers = crate::util::parse_bootstrap_servers(&self.bootstrap_servers)?;

        let mut pool_config = transport.apply(
            ConnectionConfig::builder()
                .client_id(&self.client_id)
                .request_timeout(self.request_timeout)
                .connect_timeout(self.connect_timeout),
        );
        if let Some(security) = security {
            pool_config = pool_config.auth(security);
        }
        #[allow(unused_mut)]
        let mut pool_config = pool_config.build()?;
        #[cfg(feature = "test-broker")]
        {
            pool_config.connector = self.connector.take();
        }
        Ok(Prepared {
            builder: self,
            transport,
            bootstrap_servers,
            pool_config,
        })
    }

    /// Validate settings and discover brokers, the controller and cluster ID.
    /// Topic metadata is fetched on demand. Listing topics and client-side
    /// patterns explicitly request the full catalog.
    ///
    /// # Errors
    ///
    /// [`KrafkaError::Config`] naming the setting for an invalid
    /// configuration (an empty bootstrap list, empty SASL credentials, a
    /// request timeout below the connect timeout, …); a network, timeout or
    /// authentication error if no bootstrap server answers; a network error
    /// naming the seeds if none resolved within
    /// [`bootstrap_resolve_timeout`](Self::bootstrap_resolve_timeout).
    pub async fn connect(self) -> Result<Kafka> {
        let Prepared {
            builder: this,
            transport,
            bootstrap_servers,
            mut pool_config,
        } = self.prepare()?;
        pool_config.init_tls().await?;
        crate::network::await_bootstrap_resolution(
            &bootstrap_servers,
            this.bootstrap_resolve_timeout,
            &pool_config,
        )
        .await?;
        let pool = transport.build_pool(pool_config);

        let metadata =
            ClusterMetadata::new(bootstrap_servers, Arc::clone(&pool), this.metadata_max_age)
                .with_recovery_strategy(this.metadata_recovery_strategy)
                .with_rebootstrap_trigger(this.metadata_recovery_rebootstrap_trigger)
                .with_auto_create_topics(this.allow_auto_create_topics);
        let metadata = Arc::new(match this.metadata_topic_cache_ttl {
            Some(ttl) => metadata.with_topic_cache_ttl(ttl),
            None => metadata.with_topic_cache_ttl_disabled(),
        });
        // Each wave of seeds can spend a full connection timeout. Share one
        // request budget across all waves and the first Metadata response.
        tokio::time::timeout(this.request_timeout, metadata.refresh_brokers())
            .await
            .map_err(|_| KrafkaError::timeout("initial cluster discovery"))??;

        info!(
            bootstrap_servers = %this.bootstrap_servers,
            brokers = metadata.brokers().len(),
            "connected"
        );

        Ok(Kafka {
            inner: Arc::new(KafkaInner {
                pool,
                metadata,
                client_id: this.client_id,
                request_timeout: this.request_timeout,
                clients: parking_lot::Mutex::default(),
            }),
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    // Environment mutation is `unsafe` in the 2024 edition, so these drive
    // the pure helper `builder_from_env` delegates to.
    fn env(vars: &[(&str, &str)]) -> Result<KafkaBuilder> {
        Kafka::builder_from_env_props(&crate::Properties::from_vars(
            vars.iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string())),
        ))
    }

    #[test]
    fn builder_from_env_requires_bootstrap_servers() {
        for vars in [&[][..], &[("KAFKA_BOOTSTRAP_SERVERS", "  ")][..]] {
            let err = env(vars).unwrap_err();
            assert!(matches!(err, KrafkaError::Config { .. }), "{err:?}");
            assert!(err.to_string().contains("KAFKA_BOOTSTRAP_SERVERS"), "{err}");
        }
    }

    #[test]
    fn builder_from_env_reads_connection_and_security_keys() {
        let builder = env(&[
            ("KAFKA_BOOTSTRAP_SERVERS", "b1:9092,b2:9092"),
            ("KAFKA_CLIENT_ID", "orders"),
            ("KAFKA_REQUEST_TIMEOUT_MS", "15000"),
            ("KAFKA_SECURITY_PROTOCOL", "SASL_SSL"),
            ("KAFKA_SASL_USERNAME", "alice"),
            ("KAFKA_LINGER_MS", "5"),
            ("KAFKA_HOME", "/opt/kafka"),
        ])
        .unwrap();
        assert_eq!(builder.bootstrap_servers, "b1:9092,b2:9092");
        assert_eq!(builder.client_id, "orders");
        assert_eq!(builder.request_timeout, Duration::from_secs(15));
        assert_eq!(
            builder.security_properties.get("sasl.username"),
            Some("alice")
        );
        assert_eq!(
            builder.security_properties.get("security.protocol"),
            Some("SASL_SSL")
        );

        let builder = env(&[
            ("KAFKA_BOOTSTRAP_SERVERS", "b1:9092"),
            ("KAFKA_CLIENT_ID", ""),
        ])
        .unwrap();
        assert_eq!(builder.client_id, "krafka");
    }

    #[tokio::test]
    async fn security_in_code_and_in_properties_is_a_config_error() {
        let err = Kafka::builder("127.0.0.1:1")
            .security(AuthConfig::plaintext())
            .set("security.protocol", "SSL")
            .unwrap()
            .connect()
            .await
            .unwrap_err();
        assert!(err.to_string().contains("security is set both"), "{err}");
    }

    #[tokio::test]
    async fn an_empty_bootstrap_list_is_a_config_error() {
        let err = Kafka::builder("").connect().await.unwrap_err();
        assert!(matches!(err, KrafkaError::Config { .. }), "{err:?}");
        assert!(err.to_string().contains("bootstrap_servers"), "{err}");
    }

    #[tokio::test]
    async fn empty_sasl_credentials_are_a_config_error_naming_the_setting() {
        let err = Kafka::builder("127.0.0.1:1")
            .security(AuthConfig::sasl_plain("", "secret"))
            .connect()
            .await
            .unwrap_err();
        assert!(matches!(err, KrafkaError::Config { .. }), "{err:?}");
        assert!(err.to_string().contains("username"), "{err}");
    }

    #[tokio::test]
    async fn an_invalid_transport_setting_is_a_config_error() {
        let err = Kafka::builder("127.0.0.1:1")
            .max_in_flight_requests(0)
            .connect()
            .await
            .unwrap_err();
        assert!(err.to_string().contains("max_in_flight_requests"), "{err}");
    }

    /// A 2 s request timeout is reachable only by lowering `connect_timeout`
    /// too; the connection layer rejects a request timeout below it.
    #[tokio::test]
    async fn a_request_timeout_below_connect_timeout_names_the_setting() {
        let err = Kafka::builder("127.0.0.1:1")
            .request_timeout(Duration::from_secs(2))
            .connect()
            .await
            .unwrap_err();
        assert!(err.to_string().contains("connect_timeout"), "{err}");

        let err = Kafka::builder("127.0.0.1:1")
            .request_timeout(Duration::from_secs(2))
            .connect_timeout(Duration::from_secs(2))
            .connect()
            .await
            .unwrap_err();
        assert!(!err.to_string().contains("connect_timeout"), "{err}");
    }

    #[tokio::test]
    async fn an_unreachable_cluster_fails_with_network_or_timeout() {
        let err = Kafka::builder("127.0.0.1:1")
            .request_timeout(Duration::from_secs(2))
            .connect_timeout(Duration::from_secs(1))
            .connect()
            .await
            .unwrap_err();
        assert!(
            matches!(err, KrafkaError::Network(_) | KrafkaError::Timeout { .. }),
            "{err:?}"
        );
    }
}

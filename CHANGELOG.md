# Changelog

All notable changes to krafka are documented here.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
Versioning is [Semantic Versioning](https://semver.org/spec/v2.0.0.html); while
the crate is pre-1.0, a **minor** bump may carry breaking changes and the
`Breaking` section of each release lists them.

Entries before 0.17.0 were reconstructed from the release history and the
`Upgrading` sections that previously lived in `README.md`. They are summaries,
not a complete record.

## [Unreleased]

## [0.45.0] — 2027-01-02

### Breaking

- `TopicPartitionOffset` is removed: `send_offsets` takes what
  `commit_offsets` takes, pairs of `TopicPartition` and `OffsetAndMetadata`.
  The leader epoch and metadata are now committed with the transaction.
- `OffsetAndMetadata::with_epoch(o, e)` is `new(o).with_leader_epoch(e)`, and
  `with_metadata(o, m)` is `new(o).with_metadata(m)`.
- `AdminClient::list_offsets` returns `Ok(None)` for an offset the log does not
  have, at once. It was a retriable error, repeated until the timeout.
- `AdminClient::abort_transaction` takes an `AbortTransactionSpec`, one
  partition and producer from `describe_producers`, and reaches a transaction
  its coordinator no longer knows. To end one by transactional ID, use
  `fence_producers`.
- A negative timestamp in an offset lookup is a `KrafkaError::Config`. It
  selected the start, end or newest record.

### Added

- `AdminClient::fence_producers` ends the transactions of transactional IDs and
  fences their producers.
- `ConsumerRecord::next_offset()` and `topic_partition()`, for committing what
  was processed.
- `alter_consumer_group_offsets` also takes an `OffsetAndMetadata`.
- The fake broker honours `message.timestamp.type`, answers max-timestamp
  lookups, sends consumers to a follower (`set_preferred_read_replica`) and
  models a hanging transaction (`forget_transaction`).
- Python: records have `timestamp_type` and `leader_epoch`, and `commit` and
  `send_offsets` take the processed records.

### Fixed

- Regular and share consumers report the broker's append time for every record
  in a `LogAppendTime` batch, in `CompactedEntry::timestamp_ms` and `is_stale`
  too. (#95)
- A group or share consumer no longer fails while its coordinator is loading,
  moving or unreachable: `poll()` keeps joining within its timeout, and a share
  consumer's `subscribe()` returns and joins in the background. A long wait
  is logged once at `warn`.
- With `client_rack`, every second fetch went to the leader instead of the
  closest replica.
- An out-of-range answer from a lagging replica no longer resets the position.
- A reported log divergence above the position no longer skips records.
- A `ByDuration` reset no longer skips a record appended during the lookup.
- `close()` after the member was dropped from its group reports the partitions
  lost and commits nothing.
- A rebootstrap opens new connections. A live one kept the client on the
  cluster it was told to leave.

## [0.44.0] — 2026-12-29

### Breaking

- aws-lc-rs is the default TLS backend: TLS 1.3 offers the post-quantum
  X25519MLKEM768 first and falls back to classical groups. To keep `ring`, set
  `default-features = false` and `features = ["ring"]`.
- The feature `rustls-aws-lc-rs` is `aws-lc-rs`. Remove it from your manifest
  if you use the default features.
- rustls 0.23.48 is the oldest supported version.

### Added

- The feature `rustls-no-provider` builds krafka without a TLS backend: your
  application installs any rustls `CryptoProvider`, or uses no TLS. With a
  pure-Rust provider the build needs no C compiler. (#94)
- A debug event, `TLS crypto provider selected`, names the provider in use.

### Fixed

- The documentation asked for CMake to build aws-lc-rs and `aws-msk`. A C
  compiler is enough on the common platforms.
- With `aws-msk`, a missing or invalid AWS configuration is reported with its
  cause, not only as "not properly configured".

## [0.43.1] — 2026-12-26

### Fixed

- On Redpanda, records sent soon after a refused one, such as a record over
  `max.message.bytes`, could be acknowledged and not written. The refused
  batch's sequences are used again under the same epoch, and a failure that may
  have spent them takes a new producer id there. Upgrade if you produce to
  Redpanda with an idempotent producer.

### Changed

- A refused record no longer makes the idempotent producer's other partitions
  wait.

## [0.43.0] — 2026-12-26

### Breaking

- `Consumer` and `ShareConsumer` return a broker's refusal that retrying cannot
  repair, such as a missing ACL, from `poll`, `recv` and the stream. Before, the
  topic looked idle.
- `KrafkaError::TransactionAbortable` has `code: Option<ErrorCode>` and
  `OutOfOrderSequence` has `code: ErrorCode`;
  `KrafkaError::out_of_order_sequence` takes the code first.
- `is_authorization_error()` is also true for a transaction ended by a missing
  ACL. The span field `error.type` of such errors is the broker's code.

### Added

- `KrafkaError::broker_code()`: the Kafka error code, whichever variant carries
  it. Python's `TransactionAbortableError.code` has it too.
- The fake broker enforces `set_topic_authorized_operations` and
  `max.message.bytes`.

### Changed

- A batch the broker refuses as too large is split inside a transaction as well,
  and until it fits, not only twice. The parts keep their sequence numbers, so
  splitting no longer costs an idempotent producer an epoch.
- A refused group join is repeated after 100 ms, doubling to 30 s, instead of on
  every poll.

### Fixed

- A committed offset the coordinator refused to return counted as never
  committed, so the consumer reset to `auto_offset_reset` and skipped or
  repeated records. `committed()` returns the refusal.
- A classic consumer group never read partitions added to its topics while it
  was running.
- `fetch_metadata(Some(topic))`, `offsets_for_times_for_topic` and
  `CompactedTopicConsumer` answered from cached metadata, so a grown topic could
  be read only in part.

## [0.42.0] — 2026-12-25

### Added

- `ProducerBuilder`, `ConsumerBuilder` and `ShareConsumerBuilder` are `Clone`:
  one checked builder can build again after a failed connect.
- `TlsConfig::with_crl`, `with_crl_pem` and `with_crl_leaf_only`, and the
  property `ssl.crl.location`: refuse revoked broker certificates. A missing or
  expired list also refuses, and a TLS reload picks up new lists.

### Changed

- Keyless records prefer partitions without an unresolved batch, so one slow or
  stalled broker no longer fills `buffer_memory` and blocks sends to the
  healthy ones (KIP-794, `partitioner.adaptive.partitioning.enable`).
- SOCKS5 no longer depends on `tokio-socks`, which brought `thiserror` 1 into
  every build. A refused tunnel keeps its `std::io::ErrorKind`, such as
  `ConnectionRefused`.
- `socket2` 0.6, the version tokio uses.
- Zstd decoding depends on `zrip-decode` instead of `zrip`, without its unused
  encoder.

### Fixed

- A proxy username or password SOCKS5 cannot carry (empty, or over 255 bytes)
  is a `KrafkaError::Config` from `validate`, `connect` and `build`. It was a
  retriable network error on every connection attempt.
- The proxy password is scrubbed from the handshake buffer.
- Control characters in topic names, addresses, member ids and broker messages
  are escaped in errors, logs, span names and Prometheus labels. A hostile
  broker could forge log lines or send terminal escapes.

## [0.41.0] — 2026-12-20

### Breaking

- Python: `Producer`, `TransactionalProducer` and `Consumer` raise `ConfigError`
  for conflicting settings when constructed, not in `start()`.

### Added

- `validate()` on `KafkaBuilder`, `ProducerBuilder`, `ConsumerBuilder` and
  `ShareConsumerBuilder`, and `ProducerBuilder::validate_transactional`: every
  check of `connect`/`build`, with no broker, network or async runtime.
- `KafkaBuilder::{producer, consumer, consumer_without_group, share_consumer}`:
  role builders that validate connection and role settings together and
  connect themselves when built. `KafkaBuilder` is `Clone`.

### Fixed

- A transaction none of whose requests reached a broker commits and aborts
  without `EndTxn`. It previously failed with a fatal `INVALID_TXN_STATE`: an
  empty commit on every supported broker, and an empty abort, including the
  abort `send_offsets` asks for after refusing unfenceable group metadata,
  under TV1.

## [0.40.0] — 2026-12-18

### Breaking

- Authorized operations are `Option<AclOperations>`, a typed set of known
  operations, on topic, cluster, consumer group, share group and streams group
  describes. `None` means not reported. The omission sentinel and the reserved
  UNKNOWN, ANY and ALL codes are no longer exposed.
- `describe_topics` reports operations only with `include_authorized_operations(true)`,
  also on DescribeTopicPartitions, which always sends them.

### Added

- `DescribeTopicsOptions::include_authorized_operations`. It works on brokers
  without DescribeTopicPartitions, such as Redpanda, through Metadata v8+.
  Python: `describe_topic(s)(..., include_authorized_operations=True)`.
- `AclOperation` displays its Kafka name, e.g. `WRITE`.
- `FakeBroker::set_topic_authorized_operations` and `TopicState::authorized_operations`
  script a topic's operations. A set without DESCRIBE makes the topic
  `TOPIC_AUTHORIZATION_FAILED`.

### Changed

- Without DescribeTopicPartitions, `describe_topics` sends its own named
  Metadata request and keeps each topic's error. It no longer adds the topics to
  the handle's metadata cache.

## [0.39.0] — 2026-12-17

### Breaking

- Admin lookups never create topics. `describe_topics` and the leader lookups
  behind partition operations ignore `allow_auto_create_topics`, which now
  applies to producers and consumers only.
- Metadata v1–v3 are no longer sent: they cannot forbid topic creation. A broker
  without Metadata v4+ fails with `is_unsupported_version()`.

### Added

- `AdminClient::describe_topic` (Rust and Python) describes one topic with one
  request.

## [0.38.0] — 2026-12-17

### Breaking

- `fetch_metadata(None)` returns cached topics only. Connecting or calling
  `list_topics` no longer populates the cache with every partition. Use
  `fetch_metadata(Some("orders"))` for routes or `list_topics` for names.

### Fixed

- [#93](https://github.com/hupe1980/krafka/issues/93) — Client-side patterns
  cache only matching routes. KIP-848 resolves missing topic IDs directly.
- [#92](https://github.com/hupe1980/krafka/issues/92) — Fetch retries and
  leader recovery proceed while other brokers wait. Seeking or resuming
  can interrupt a private long poll. Capped pools use spare capacity for
  private connections after reserving shared broker capacity.

## [0.37.1] — 2026-12-17

### Fixed

- A consumer delivers records without waiting for idle brokers and pipelines
  the next fetch while the application processes a batch ([#92](https://github.com/hupe1980/krafka/issues/92)).
  By default each consumer uses a private fetch connection per active broker.
  Setting `max_connections` keeps fetches on the shared data connection.

## [0.37.0] — 2026-12-16

### Breaking

- An identity provider or STS that cannot be reached, times out or answers
  408, 429 or 5xx is a retriable `Network` or `Timeout` error, not a fatal
  `Auth` or `Config` error. Its `error.type` span attribute changes to match.
  Refused credentials stay `Auth`.
- `OidcTokenProviderBuilder::build` rejects a malformed token endpoint URL
  (no host, bad port, user info) instead of the first fetch.

### Fixed

- A SASL/OAUTHBEARER handshake sends any unexpired token. Tokens in their
  last 30 seconds, including the cached token served through an outage, and
  tokens from providers that issue short lifetimes were refused.
- With no valid credential cached, callers during a failing fetch share its
  error instead of calling the provider one after another.

### Added

- `FakeBroker::require_sasl_oauthbearer(token)`.

## [0.36.0] — 2026-12-16

### Breaking

- Consumer groups default to `GroupProtocol::Auto`: KIP-848 where the
  coordinator serves it (Kafka 4.0+), classic otherwise. Keep classic with
  `.group_protocol(GroupProtocol::Classic)`.
- `Headers` is a type with `append`, `remove`, `get`, `get_str` and `get_all`;
  `get`/`get_str` return the last value for a key. `ConsumerRecord::header`,
  `header_str` and `headers_by_key` are removed; `Record::header` takes
  `impl Into<HeaderKey>`.
- Prometheus latencies (`krafka_*_seconds`) are histograms, not summaries.
  `_max_seconds` and KIP-714 `.max` cover the last 30–60 s.
- `create_topics` returns a `CreatedTopic` per topic (KIP-525).
- `TypedProducer::send`/`enqueue(topic, key, value)` become
  `typed.record("t").key(k).value(&v).send()` (or `.enqueue()`).
- `serdes::BytesSerializer` is `serdes::Raw`, `StringSerializer` is
  `serdes::Utf8`; `ConsumerStream` takes an item type parameter.
- Consumer sizes take `usize`; `max_buffered_records` takes `Option<usize>`.
  Stalling zeros and byte sizes above `i32::MAX` fail at build time.
- `AuthConfig::from_env` is removed: use `Kafka::builder_from_env()`.
  `KAFKA_SASL_OAUTHBEARER_TOKEN` and `KAFKA_SSL_SNI_HOSTNAME` are not read.
- `OidcTokenProviderBuilder::form_parameter` rejects `assertion`; AWS region
  and assertion-file errors are reworded.
- `poll` counters, latency and span skip a `recv` served from the buffer.
- `FakeBroker::clear_hooks` is `clear_faults`; `on`, `on_once` and `on_times`
  return a `FaultHandle`.

### Added

- Python bindings: `pip install krafka`, an asyncio producer, transactional
  producer, consumer, admin client and fake broker. abi3 wheels for CPython
  3.11+.
- Configuration by Kafka property name: `Properties`,
  `Kafka::builder_from_properties` and `set`/`properties` on every builder.
- `health()` on `Kafka`, producers and consumers, for Kubernetes probes.
- Metrics: per-API request latency, commit latency, poll drift, capped
  per-partition lag series, and OpenTelemetry names via
  `prometheus_text_with(Naming::OpenTelemetry)`.
- OAuth: the jwt-bearer grant (KIP-1139), `sasl.oauthbearer.assertion.file`,
  and token lifetime from a JWT's `exp` when `expires_in` is absent.
- `KafkaBuilder::bootstrap_resolve_timeout` (KIP-909).
- KRaft voter changes: `add_raft_voter` and `remove_raft_voter` (KIP-853).
- `OffsetTracker` commits each partition up to the first unfinished record.
- `into_stream` returns `'static` consumer streams; `TypedProducer::record`
  sets headers, partition and timestamp; `serdes::Json<T>`;
  `Consumer::group_protocol()`.
- Classic `JoinGroup` and `LeaveGroup` send a reason (KIP-800).
- Fake broker: scoped fault injection (`inject`, `Fault`), cluster changes at
  runtime, recorded Kafka 3.9/4.0 API versions, and every API the client
  sends.

### Changed

- `recv` and streams serve buffered records without a fetch or group work
  when none is due; consumed header keys are not copied.
- Splitting an oversized batch moves records instead of copying them.

### Fixed

- A classic member keeps its membership when its coordinator moves: no
  rebalance, and a retried commit is accepted.
- A KIP-848 member whose coordinator stops serving the protocol fails with
  its partitions released instead of retrying forever.
- A seek past the log end applies `auto.offset.reset`, as the Java client does.
- Cached tokens and AWS credentials survive a failed refresh while valid;
  string `expires_in` values are accepted.
- Unreachable partition leaders trigger a metadata refresh.
- `REBOOTSTRAP_REQUIRED` on `ApiVersions` (KIP-1242) rebootstraps and retries.
- Kafka 4.4 no longer rejects dials to seed names with `INVALID_REQUEST`.
- Connections to brokers that left the cluster close once idle.
- `ConfigEntry::is_default` is correct on DescribeConfigs v1+.

## [0.35.0] — 2026-12-16

### Added

- Share bearer tokens across Kafka and HTTP with `OidcTokenProvider::into_cache`,
  `OAuthTokenCache::token`, `OAuthBearerToken::expose_token` and
  `AuthConfig::sasl_oauthbearer_cache`.
- Discover the MSK signing region with `AuthConfig::aws_msk_iam_auto()`.

### Fixed

- Concurrent broker connections share AWS credential refreshes, reducing
  repeated STS and metadata requests.

### Breaking

- `ClientCredentials` gains `SecretPost` for form authentication. The OIDC
  builder rejects reserved fields in `form_parameter`.
- With `aws-msk`, environment configuration resolves the region on first
  connection. Credentials without expiry are cached for five minutes.
- OAuth caches reject malformed and expired provider results before storage.

## [0.34.1] — 2026-12-15

### Changed

- Speed up Zstd record batch decoding with `zrip`. Producers keep libzstd
  and its full compression level range. Thanks to @paddor for the decoder
  and benchmark ([#86](https://github.com/hupe1980/krafka/pull/86)).

## [0.34.0] — 2026-12-15

### Added

- Typed consumers support synchronous and asynchronous decoding, including
  schema lookups. Records retain headers, metadata and tombstones.
- Kafka 4.4 support includes ApiVersions v5, transactional offset commits by
  topic ID, group deletion diagnostics, Streams topology descriptions and
  controller unregistration. Older brokers negotiate compatible versions.
- MSK IAM supports rotating AWS SDK credentials, including EKS Pod Identity.
- Metrics report active work and busy time across producer and consumer
  operations. New error helpers distinguish unsupported versions,
  authentication failures and authorization denials.
- Runnable examples cover Avro framing with schemreg, partial page admission
  and recovery after lost acknowledgements.

### Fixed

- A consumer that loses ownership during typed decoding stops before
  advancing the partition. Transactional replies must cover every requested
  partition exactly once.
- Zstd decoding checks declared frame sizes and optional checksums, including
  concatenated frames. Oversized output still fails at the batch limit.
- Keyless producers avoid unavailable leaders. Admin clients batch coordinator
  discovery for up to 256 keys and correlate replies by key.
- The test broker enforces share lock expiry and renewal, validates
  acknowledgement ranges and can expire SASL sessions.

### Breaking

- Kafka errors 134–136 have named variants. The Rust discriminant of
  `ErrorCode::Unknown` moved from 134 to 137. Use `to_i16()` and `from_i16()`
  to persist wire values.

- Kafka spans follow OpenTelemetry messaging v1.45.0. Update dashboards from
  `messaging.system` to `messaging.system.name`, `messaging.kafka.offset` to
  `kafka.offset` and `messaging.kafka.message.tombstone` to `kafka.message.tombstone`.

- With `aws-msk`, environment-based MSK configuration now resolves the SDK
  chain at connection time. For static keys only, call
  `AwsMskIamCredentials::from_env()` explicitly. MSK success replies must
  include a supported version and request ID.

- Initial metadata discovery shares one `request_timeout` across bootstrap
  servers, including connection attempts and the first metadata response.

- `KrafkaError::RecordDeserialization` replaces `message: String` with
  `source: Box<KrafkaError>`. Pass the original error to
  `record_deserialization`. Check `is_retriable()` before skipping a record,
  as it now follows the decoder error.

## [0.33.1] — 2026-12-08

### Fixed

- Bound credential fetches by the connection deadline, renew pooled sessions
  using the earlier OAuth or broker deadline, and suppress reflected SASL
  and OIDC failure details.

- A KIP-848 member keeps its member id and epoch when its group coordinator
  moves to another broker, as on a rolling restart, instead of failing `poll()`
  with `INVALID_REQUEST` (#90).

### Security

- The `oauth-oidc` feature requires `serde_json` 1.0.157, which fixes
  RUSTSEC-2026-0649, RUSTSEC-2026-0650 and RUSTSEC-2026-0659, and `serde`
  1.0.220.

## [0.33.0] — 2026-12-03

### Added

- `AdminClient::describe_share_groups` (#89): a share group's state, epochs,
  assignor and members, with each member's subscription and assignment
  (`ShareGroupDescribe` v1, Kafka 4.1+). Returns `ShareGroupDescription`,
  `ShareGroupMember` and `ShareTopicAssignment`.
- `GroupType::Share`.

### Changed

- `list_consumer_groups` reports share groups as `GroupType::Share` (was
  `GroupType::Unknown("share")`).
- Updated `pin-project-lite` to 0.2.19 in the lockfile; 0.2.17 was yanked.

## [0.32.1] — 2026-11-25

### Security

- Updated `url` to 2.5.9 in the lockfile for RUSTSEC-2026-0592.

### Changed

- Updated the SCRAM and AWS MSK IAM dependencies to `sha2` 0.11, `hmac` 0.13
  and `pbkdf2` 0.13.

## [0.32.0] — 2026-11-14

### Breaking

- The per-record producer `send` span is at `DEBUG` (was `INFO`), so a log
  layer at the usual `info` level no longer constructs one per record. A
  tracing pipeline that exports it enables `krafka::producer=debug` on its
  layer.
- `RecordMetadata::topic` is `Arc<str>` (was `String`), shared by the records
  of a batch, like `ConsumerRecord::topic`. Compare with `&*md.topic == "t"`.

### Changed

- Producing a record does less per-record work: buffer memory, flush/close
  accounting and the `buffered_records` gauge are released once per batch,
  topic handles are shared, and a send that does not wait reads no clock.
  Two allocations fewer per record.
- `max_block` counts from a send's first wait rather than from the call.
- Dropping a producer without `close()` warns only when records are still
  without an outcome; otherwise it logs at `debug`.

## [0.31.1] — 2026-11-12

### Changed

- The consumer keeps the part of a fetch response that one poll's record
  budget does not cover and decodes it in later polls, instead of fetching it
  again (#80). Partitions that run dry are fetched meanwhile without waiting
  for new data. A response stays in memory until every partition in it has
  been read through.
- Sending a record no longer sets up the `max_block` timer when buffer memory
  is free, about 11% more throughput for small records.

## [0.31.0] — 2026-11-12

### Added

- Subscribing by topic pattern (#81): `Consumer::subscribe_pattern` with a
  `TopicPattern` the consumer matches itself (with or without a group, either
  protocol, every broker), and `Consumer::subscribe_broker_pattern` with a
  `SubscriptionPattern` the KIP-848 coordinator matches (Kafka 4.0+). Any
  subscribe replaces the current subscription without leaving the group.

### Fixed

- A subscription changed while a classic join was in flight reaches the
  coordinator; the member used to stay on the old topics until the next
  rebalance.
- A KIP-848 member fenced on the heartbeat that carries a subscription change
  reports its partitions lost and rejoins; `poll()` used to return the
  `FENCED_MEMBER_EPOCH` error.
- A group-less consumer drops the partitions of a topic it no longer
  subscribes to when `subscribe()` replaces the topic list.
- Consumers and share consumers built from one `Kafka` handle no longer stall
  each other: each group member has its own coordination connection. A
  `JoinGroup` the coordinator held for a rebalance used to delay every other
  member's heartbeats, `SyncGroup` and commits on the same handle whose
  coordinator was on the same broker, in any group, up to the session or
  request timeout.

## [0.30.0] — 2026-11-11

### Added

- `Kafka::builder_from_env()`: a builder from `KAFKA_BOOTSTRAP_SERVERS`, the
  optional `KAFKA_CLIENT_ID` and `AuthConfig::from_env()` (#78).

## [0.29.0] — 2026-11-09

### Breaking

- `AclPatternType` uses Kafka's wire values: `Literal` 2 → 3, `Prefixed`
  3 → 4, new filter-only `Match` = 2. Code that casts it with `as` sees the
  new numbers.

### Fixed

- `CreateAcls` with a `Literal` pattern is no longer rejected (it went out as
  `MATCH`), and a `LITERAL` ACL from `DescribeAcls` or `DeleteAcls` no longer
  decodes as `Prefixed` (#74).

### Added

- `AclResourceType::User` and `AclOperation::{CreateTokens, DescribeTokens,
  TwoPhaseCommit}`, which krafka decoded as `Unknown` (#77).
- `just protocol-parity` checks the four ACL enums byte for byte against
  Kafka's Java sources (#77).

## [0.28.2] — 2026-11-06

### Fixed

- A classic-protocol group whose rebalance outlasted `request_timeout` no
  longer rejoins without end (#30). While a join round is in flight the member
  sends no heartbeat, a commit fails with `REBALANCE_IN_PROGRESS` (auto-commit
  waits for the round), and `SyncGroup` waits up to the rebalance timeout.

## [0.28.1] — 2026-10-28

### Fixed

- The `zstd` feature requires `zstd` 0.14.3, which fixes RUSTSEC-2026-0391,
  RUSTSEC-2026-0398, RUSTSEC-2026-0403 and RUSTSEC-2026-0410.
- A broker or coordinator advertised as an IPv6 literal is reached at
  `[host]:port`. Built as `host:port`, `::1:9092` read as one IPv6
  address whenever the port is also a valid group (Kafka's usual ports
  are), so the connection and the TLS server name were wrong.
- `AdminClient::list_partition_reassignments` asks the controller, as the
  Java client does. Sent to any broker, a ZooKeeper-mode cluster answered
  `NOT_CONTROLLER` from every other broker, and each retry went to a
  random one.

## [0.28.0] — 2026-10-23

### Added

- **TLS material from memory**: `TlsConfig::with_ca_cert_pem()` and
  `with_client_cert_pem()` (librdkafka's `ssl.*.pem`, the Java client's
  KIP-651 settings), and `OidcTokenProviderBuilder::ca_cert_pem()`. The key is
  zeroized on drop; encrypted keys decrypt with `with_client_key_password()`.
- **A rotating client identity**: `TlsConfig::with_client_identity_provider()`
  takes a `CredentialProvider<TlsIdentity>`, called at client build and on each
  `refresh_tls()` / `tls_reload_interval` reload, bounded by `request_timeout`.

### Changed

- `ca_cert_path()`, `client_cert_path()` and `client_key_path()` return `None`
  when that material is set from memory or a provider.

### Fixed

- A CA bundle or client certificate with no `CERTIFICATE` section fails when the
  client is built, naming the setting, instead of failing every handshake.
- Require `rustls` 0.23.46, `tokio` 1.54.1 and `webpki-roots` 1.0.10 or newer,
  excluding versions affected by RUSTSEC-2026-0346 to -0349, RUSTSEC-2026-0384
  and RUSTSEC-2026-0381.

## [0.27.1] — 2026-10-13

### Fixed

- Consumer group offset listing, alteration and lag on Kafka 4.x use name-based requests through v9 ([#68](https://github.com/hupe1980/krafka/issues/68)).
- OffsetFetch and OffsetCommit v10 reject missing or zero topic IDs before encoding.
- Require `ruzstd` 0.9.1 or newer, excluding versions affected by RUSTSEC-2026-0344.

## [0.27.0] — 2026-10-09

Every client is built from one `Kafka` handle. The [upgrading guide](https://hupe1980.github.io/krafka/docs/upgrading/) maps each changed or removed name.

### Breaking

- Clients come from `Kafka::builder(bootstrap)….connect()`: `kafka.producer()`, `consumer(group)`, `consumer_without_group()`, `share_consumer(group)`, `admin()`; connection settings, `refresh_tls`, `update_seed_brokers` and `rebootstrap` are on `Kafka`/`KafkaBuilder` only.
- Every client's `close()` returns `Result<()>`; `close_with(CloseOptions)` bounds it.
- Interceptors, partitioners, listeners and deserializers are passed by value (`impl Trait`).
- `protocol`, `network` and `metadata` are private; their public types are re-exported at the crate root.
- Cargo features: `ring` (default), `rustls-aws-lc-rs`, `zstd`, `aws-msk`, `oauth-oidc`, `tls-encrypted-keys`, `native-tls-roots`, `unstable-protocol`, `test-broker`; gzip, Snappy, LZ4, share consumer, SOCKS5 and telemetry are always on.
- Timers and deadlines use `tokio::time::Instant`.
- `KrafkaError`: new `Closed`, `Wakeup`, `Fenced`, `TransactionAbortable`, `NoOffset`, `UnknownTopic`, `DeliveryTimeout { possibly_written }`, `OutOfOrderSequence`, `IllegalState`, `is_fatal()`, `requires_abort()`; `InvalidState` and `Http` removed.
- A TLS handshake reset or EOF and reaching `max_connections` are retriable `Network` errors.
- Producer: `send(Record)`/`enqueue(Record)`; `ProducerRecord` is `Record`; `retries` removed (bounded by `delivery_timeout`); `delivery_timeout < linger + request_timeout` is rejected; `buffer_memory(0)` is rejected.
- Producer `linger` defaults to 5 ms (KIP-1030).
- Partitioning matches Java's (murmur2 keys, sticky keyless batches, KIP-794); the built-in partitioner types are removed; an out-of-range custom partition fails the send.
- `TransactionalProducer` comes from `build_transactional(id)` with `begin`/`send`/`enqueue`/`send_offsets`/`commit`/`abort`/`prepare`/`complete`.
- A transaction with any failed send refuses to commit with `TransactionAbortable`; `abort` fails buffered records.
- `serdes::Serializer<T>` and `Deserializer` are synchronous; `TypedProducer<K, V>` replaces `key_serializer`/`value_serializer`.
- `ProducerInterceptor::on_acknowledgement` takes `Result<&RecordMetadata, &KrafkaError>`; `TransactionState` variants changed.
- One header type, `krafka::Headers`, everywhere.
- Consumer position advances only when records are returned; committing never moves it.
- `Consumer::recv` returns `Result<Option<_>>`; `commit()` commits positions, `commit_offsets` takes any iterator of pairs; `lag()` returns `HashMap<TopicPartition, PartitionLag>`.
- Public signatures use `std::collections` instead of `ahash` types; `seek_many` and `initial_offsets` are keyed by `TopicPartition`.
- `subscribe()` does not wait for the join; `seek*` on an unassigned partition fails with `IllegalState`; `seek_to_beginning` seeks to the log start offset.
- Poll-interval expiry reports `on_partitions_lost` once and rejoins on the next `poll()`; `on_partitions_revoked` has no timeout.
- `ConsumerRecord::topic` is `Arc<str>`; `timestamp_type` is `TimestampType`.
- Share consumer: `ack`/`release`/`reject`/`renew`, `commit()` → `CommitResults`, `close_with`; implicit mode accepts the previous delivery on the next `poll()`/`recv()` and on `close()`.
- Admin: one method per operation with an `*Options` struct; multi-item results are `HashMap<Item, Result<T>>`; several operations renamed or merged.
- Admin calls are bounded by `default_api_timeout` (60 s); `retries` removed.
- `MetadataRecoveryStrategy::default()` is `Rebootstrap`.
- One connection attempt per call, bounded by `connect_timeout`; a request timeout closes the connection.
- SCRAM channel binding removed; credential providers implement `auth::CredentialProvider<C>`; `sasl_plain` is infallible; the `_ssl` constructors are replaced by `with_tls`.
- A `TlsConfig` with a key passphrase but no client certificate fails to build.
- `rustls-aws-lc-rs` offers `X25519MLKEM768` first.
- Dependency floors: `rustls >= 0.23.45` (RUSTSEC-2026-0285), `bytes >= 1.11.1`, `lz4_flex >= 0.11.6`.
- `metrics()` returns one owned `krafka::metrics::Metrics` snapshot; latencies are `count`/`sum`/`max`; Prometheus series are `krafka_{producer,consumer,connections}_*` with a `client_id` label.
- KIP-714 telemetry is on by default for producers and consumers.
- Fake broker (outside semver): enforces Kafka's producer, transaction and share-session rules; several `testing` types renamed.

### Added

- `TypedProducer<K, V>` with `BytesSerializer`, `StringSerializer` and `NoKey`.
- `CloseOptions::group_membership_operation` (KIP-1092).
- `AutoOffsetReset::ByDuration` (KIP-1106).
- `ConsumerBuilder::group_remote_assignor`.
- `ShareConsumerBuilder::acquire_mode` (KIP-1206) and `acknowledgement_commit_callback`.
- `OffsetSpec::EarliestPendingUpload` (KIP-1023) and `DescribeFeaturesOptions::node_id` (KIP-1160).
- `Metrics::prometheus_text()`.
- `tracing` spans on OpenTelemetry messaging conventions v1.44.0 (`send`, `poll`, `commit`, `rebalance`).
- `metrics_push(bool)` on every role builder; `client_instance_id(timeout)` on every client.
- A separate coordination connection per broker.
- `RecordBatchHeader::peek`.
- zstd decoding in every build.
- `OidcTokenProviderBuilder::ca_cert` and `native_roots`.
- Errors for a feature the cluster lacks name the feature and the setting that avoids it.
- `# Cancel safety` docs on every data-path method.
- Fake broker: in-memory mode on Tokio's paused clock, crash/restart, and more fault injection and protocol versions.
- Release build-provenance and SBOM attestations; `SECURITY.md`.

### Changed

- One send engine per producer: one coalesced Produce request per broker, at most 5 in flight.
- Retry backoff capped at 1 s; failing fetch partitions back off from 100 ms to 30 s.
- Decoding copies no record.
- KIP-714 pushes use dotted metric names.
- Raised minimum versions of direct dependencies.

### Fixed

- A record sent after a failed batch could be acknowledged without being written.
- `commit` could return `Ok` with a send of the transaction in flight.
- A dropped `commit`/`abort` future left the producer stuck.
- `flush()` waits only for earlier sends; `delivery_timeout` bounds every record.
- Each record's own timestamp is encoded.
- `UNKNOWN_PRODUCER_ID` and `OUT_OF_ORDER_SEQUENCE_NUMBER` move the idempotent producer to a new epoch.
- Under transaction version 1, `EndTxn` is never sent above v4.
- Dropping `poll`/`recv` during deserialization or a rejoin lost records or wedged the consumer.
- Eager rebalances, assignors and commit ordering produced overlapping or wrong assignments.
- `ListOffsets` carries the leader epoch, and positions are validated without `OffsetForLeaderEpoch`.
- Share consumer: acknowledgements go only to the acquiring node, once, with correct session epochs; only acquired records are delivered.
- Concurrent metadata refreshes lost topics; re-created topics kept stale leaders.
- Admin requests reach the right broker or coordinator; one group's lookup failure fails only that group in `describe_consumer_groups`.
- Snappy batches from the Java client decode; batches over 100 000 records decode.
- A KIP-219 throttle mutes the connection instead of timing out.
- OIDC responses are capped at 1 MiB; `ChallengeResponse`'s `Debug` printed the SASL payload.

### Removed

- `KrafkaClient`, `TransportConfig` and per-role connection setters.
- Producer: dead-letter queue, `ProducerStateStore`, accumulator types, `TransactionalProducerBuilder`, `init_transactions*`, `send_record`, `close_with_timeout`.
- Consumer: `RecvError`, `batch_recv`, `commit_sync`, `commit_async`, `commit_with_metadata`, lag helpers, `PartitionAssignmentStrategy::Sticky`, the assignor trait and group internals.
- Share consumer: `acknowledge_by_offset`, `commit_async`, `AcknowledgeType` and four obsolete settings.
- Admin: `write_txn_markers`, `get_controller_connection`, `pool` and per-resource config helpers.
- Request priority, `RetryPolicy`, `LazyRecordBatch` and wire-level re-exports.
- `OAuthBearerTokenProvider`, `AwsMskIamCredentialProvider`, `SaslAuthenticator`.
- `KrafkaMetrics`, metrics exporters and recorders, `telemetry` and `tracing_ext` modules.
- The FIPS wording on `rustls-aws-lc-rs`.

## [0.26.0] — 2026-10-05

### Breaking

- **MSRV is 1.95** (was 1.88).

### Added

- **Passphrase-encrypted client keys** (`ssl.key.password`), behind the new
  `tls-encrypted-keys` feature: `TlsConfig::with_client_key_password()` and
  `KAFKA_SSL_KEY_PASSWORD`. Decrypts PKCS#8 PBES2 keys (PBKDF2-HMAC-SHA-2 or
  scrypt, AES-CBC).

### Fixed

- **An encrypted client key is reported as encrypted**, with the setting or
  conversion command that fixes it, instead of `no items found`.

## [0.25.0] — 2026-09-23

A broker that never answers one request blocks every later response on that
connection. Redpanda does this to the fetch-session close `Consumer::close()`
sent; the close is fixed, and the connection layer now recovers from any
swallowed request.

### Breaking

- **`ConnectionMetrics` is `#[non_exhaustive]`** and gained
  `stalled_connections`. Build it with `ConnectionMetrics::default()`; reading
  fields and `snapshot()` are unaffected.

### Fixed

- **Consumer fetch-session close is answered by Redpanda.** It sent
  `max_wait_ms = 0`, which Redpanda ignores, wedging the connection — for the
  whole process with a shared `KrafkaClient`. It now carries the configured
  fetch wait and sizes, like the Java client, and goes to all brokers at once.
- **A silent broker no longer wedges a connection.** A request still
  unanswered one `request_timeout` after timing out closes the connection;
  pending requests fail retriably and the next one reconnects.
- **`ShareConsumer` closes share sessions with `ShareAcknowledge`**, like the
  Java client, concurrently across brokers, and logs a broker's rejection.
- **`ShareConsumer::close_with_timeout` stays within its timeout.** Session
  close was unbounded and sequential; it now gets at most a quarter of it.
- **`ShareConsumer::subscribe()` retries while the coordinator loads**
  (`NOT_COORDINATOR`, `COORDINATOR_NOT_AVAILABLE`,
  `COORDINATOR_LOAD_IN_PROGRESS`, up to five attempts). A failed discovery
  returns the broker's error instead of `InvalidState`.
- **`ShareConsumer::poll(timeout)` waits while unassigned** instead of
  returning at once, then fetches with the time left.

### Added

- `ConnectionMetrics::stalled_connections`
  (`krafka_connection_stalled_connections_total`).
- `FakeBroker::share_session_closes()` and `ShareSessionClose`.
- `Control::Error` on the fake broker covers `ShareGroupHeartbeat`.

## [0.24.0] — 2026-09-15

A classic consumer group's subscription and assignment travel as opaque blobs
that the coordinator stores and never parses. krafka decoded them on the
consumer's own sync path and nowhere else, so everything the admin API reported
about a classic group stopped at "a member exists".

### Breaking

- **`ConsumerGroupMember::assignment`, `subscribed_topic_names` and `rack_id`
  are now populated for classic groups.** They were documented as KIP-848-only
  and hardcoded to `None`. Code that treated `None` as "this is a classic group"
  must now read `group_type`.

  `None` on these fields means *unknown*: a group whose embedded protocol is not
  `consumer` (Connect and Streams use the same fields for their own formats), or
  a blob that failed to decode — it is written by another client, so a bad one
  is logged and skipped rather than failing the describe. `Some(vec![])` means
  the member owns or subscribes to nothing. `TopicPartitionAssignment::topic_id`
  is all-zero on this path, because the classic protocol carries topic names
  only, and `target_assignment` stays `None`, because that protocol has no
  target assignment distinct from the current one.

- **`DescribeClusterBrokerInfo` gained `is_fenced`** (KIP-1073). The field was
  decoded from DescribeCluster v2 and dropped by the mapping, so a broker that
  was registered but not serving looked identical to a healthy one.

- **A malformed subscription or assignment blob is now an error.** Both decoders
  previously stopped at the first byte that was not there and returned what they
  had. A truncated assignment therefore made a consumer silently own fewer
  partitions than the leader granted it — lag on an unconsumed partition, with
  nothing logged. Callers that describe a whole group degrade one member instead
  of failing the call.

### Added

- **`protocol::ConsumerProtocolSubscription` and
  `ConsumerProtocolAssignment`**, with encoders and decoders for versions 0–3.
  The consumer's sync path, its join path and the admin describe share one
  implementation of each wire format instead of three partial ones. A version
  above the newest known is parsed with the newest known schema, matching the
  Java client.

- **The classic subscription now carries `generation_id` (v2) and the
  configured `client_rack` (v3).** krafka sent v0 or v1 only, so a rack-aware
  leader (KIP-881) could not place a krafka member near its replicas, and a
  cooperative leader resolving two members' claims to the same partition had no
  generation to compare. The KIP-848 heartbeat had always sent both.

- **`FakeBroker` serves `DescribeGroups` v4**, returning the subscription and
  assignment blobs verbatim and tracking classic group state (`Empty`,
  `CompletingRebalance`, `Stable`). `Control::Error` works on it too, so the
  per-group error path is reachable without a cluster.

### Fixed

- **`xtask/protocol_reachability.py` now checks nested response structs.** It
  only looked at `*Response*` structs, one level above where
  `DescribeGroupMember::member_assignment` and `is_fenced` were being dropped.
  Types the crate returns to callers verbatim are exempt via a new `PASSTHROUGH`
  list.

## [0.23.0] — 2026-09-13

Share groups stopped being experimental in Apache Kafka 4.2, and krafka kept
hiding them behind a feature flag called `unstable-protocol` for two more
releases. The flag was accurate when written and nothing caught it when
upstream moved, because no check here can test a sentence about Apache Kafka.

This release fixes that, makes the class unrepeatable, and wires up three gates
that existed without ever running.

### Breaking

- **The KIP-932 share consumer moved from `unstable-protocol` to its own
  `share-groups` feature, on by default.** A build that enabled
  `unstable-protocol` only to reach `ShareConsumer` no longer needs it; a build
  that does not want the module turns off a default feature. The APIs are
  unchanged.

  The gate contradicted its own data: every share API is marked stable in
  krafka's vendored Kafka 4.3 snapshot, the version table negotiates all of
  them unconditionally on every build, and `lib.rs` described the feature as
  covering versions Kafka marks `latestVersionUnstable` — which no share API
  is. Only the API that could reach the protocol was hidden.

  `share-groups` carries the same semver promise as the rest of the crate and
  needs a Kafka 4.2+ broker.

- **`unstable-protocol` now means exactly one thing**: versions Kafka's message
  schema marks `latestVersionUnstable` — `ApiVersions` v5 (KIP-1242) and
  `InitProducerId` v6 (KIP-939). `just protocol-parity` enforces the rule, so a
  stable version can no longer be gated behind it.

### Added

- **A performance regression gate.** `benches/send_path.rs` measures the
  producer send path end to end against the in-process fake broker, and
  `just bench-check` fails when a mean regression exceeds 10% *and* the 95%
  confidence interval excludes zero.

  There was previously no throughput or latency measurement anywhere: a change
  that halved producer throughput passed every gate. The fake broker cannot
  support a *published* figure and none is produced — but a regression gate
  compares krafka against krafka, and a constant harness overhead cancels
  between runs. Not part of `just ci`: slow and noisy on a shared runner.

- **`just ci-job-parity`** — asserts every recipe in `just ci` has a CI job,
  that the new `ci-success` aggregator needs every job, and that it carries
  `if: always()`. GitHub reads a *skipped* required check as success, so an
  aggregator without it inverts the rule it enforces.

- **A `ci-success` aggregating status check.** `ci.yml` had 19 jobs and no
  `needs:`, so branch protection named each by hand and a newly added job was
  not required by default. Branch protection should now require `CI` alone.

- **A `docs-test` CI job.** The gate behind every compiled documentation
  snippet was in `just ci` — and in the release recipe — while no pull request
  ever ran it.

- **`just semver-check` and a `semver` CI job**, running `cargo-semver-checks`
  against the last published release. Pre-1.0 it reports rather than blocks,
  but the output is what the `Breaking` section owes the reader.

- **A `verify` job gating `publish.yml` on `just ci` and `cargo deny`.** The
  release workflow previously ran two `cargo test` invocations and published.

### Fixed

- **`subscribe()` failed instead of retrying when the group coordinator was
  moving.** `NOT_COORDINATOR`, `COORDINATOR_NOT_AVAILABLE` and
  `COORDINATOR_LOAD_IN_PROGRESS` all mean "re-run FindCoordinator and try
  again" — a freshly started or rebalancing cluster answers this way routinely,
  and the Java client retries transparently.

  krafka dropped the cached coordinator and then returned the error anyway. The
  helper that did the invalidation returned a `bool` documented as "retriable
  after re-discovery", and both call sites discarded it, so nothing ever made
  the next attempt. Applications saw
  `Failed to subscribe: Broker { code: NotCoordinator }`.

  Both join paths now re-discover the coordinator and retry with jittered
  backoff, bounded at five attempts. The KIP-848 path had the same defect in a
  worse form — it returned the error without invalidating the cached
  coordinator at all, so nothing downstream could recover either.

  Found by the Redpanda integration suite, which is where a real coordinator
  election actually happens. Both fixes carry a fake-broker regression test
  verified against the defect.

- **The README claimed KIP-1258 OAuth client assertion was not implemented.**
  It has been implemented and public since the `oauth-oidc` feature landed, as
  `ClientCredentials::assertion`. The same sentence now names
  `StreamsGroupHeartbeat` (key 88) as the only KIP-1071 gap, and notes that
  `StreamsGroupDescribe` (key 89) is implemented.

- **The share-consumer guide said share groups were "stable as of Apache Kafka
  4.0".** They reached general availability in 4.2. The protocol reference also
  still flagged the four share APIs as requiring `unstable-protocol`.

- **Documentation corrections.** The README's 536-line upgrade history is gone —
  every version it covered is in this file. The performance guide now describes
  the send-path regression gate and why the same fake-broker harness is wrong
  for ranking codecs within a run and right for detecting a regression across
  runs. `fuzz/README.md` documented three of six fuzz targets.

- **The request-priority documentation overstated what it delivers.** Priority
  channels order requests; they cannot reorder response bytes already on the
  wire. One socket per broker carries one byte stream, so a large fetch
  response delays every response behind it, heartbeat included. Usually moot,
  since the coordinator is normally a different broker from the partition
  leaders being fetched — but `ConnectionPool` keys on address, so on a
  single-broker cluster they share a connection. `max_response_size` bounds the
  stall and is now named as the lever.

## [0.22.0] — 2026-09-01

A long-lived producer could permanently lose a topic it was actively writing
to. The metadata cache expired entries on *refresh recency*, and a partial
refresh names one topic — so a refresh for topic A stamped only topic A and let
topic B age out, even though topic B was being produced to every second. The
next send to topic B then failed with `unknown state: unknown topic: topic-b`,
and stayed broken for the life of the producer, because nothing on the send
path ever asked the broker again.

Both halves of that are fixed: eviction is now an idleness rule, and a cache
miss fetches instead of failing.

### Breaking

- **A `send()` to a topic the cache does not hold now fetches metadata for it**
  rather than failing immediately with `unknown topic`. The fetch is bounded by
  `max_block` and retries while the answer is retriable, so a topic that is
  still being created resolves as soon as the cluster settles. A topic that
  genuinely cannot be resolved now fails with the broker's own error code —
  `UNKNOWN_TOPIC_OR_PARTITION`, `TOPIC_AUTHORIZATION_FAILED`,
  `INVALID_TOPIC_EXCEPTION` — instead of `KrafkaError::InvalidState`. Code
  matching on the old message or variant must be updated.
- **`max_block` is one budget for the whole `send()` call.** It previously
  started afresh at the wait for buffer memory, so a send could block for
  `max_block` on top of everything before it. Time spent resolving the topic is
  now deducted from the buffer-memory wait, matching `max.block.ms` in Java.
- **A record addressed to a partition the topic does not have is rejected by
  `send()`** with `KrafkaError::Config`, naming the valid range. It used to be
  accepted and fail later as a batch with no reachable leader.
- **A group-less `subscribe()` keeps its assignment up to date** (see *Fixed*).
  Code that narrowed a subscription afterwards with `assign()` still works:
  `assign()` takes the topic it names out of the subscription loop.
- **`metadata_topic_cache_ttl` is an idle timeout, not a refresh timeout.** An
  entry is evicted only after nothing has addressed the topic for the whole
  TTL. The setting keeps its name, its default (5 minutes) and its opt-out; what
  changed is which clock it reads.

### Fixed

- **A group-less `subscribe()` resolved its partitions exactly once.** A topic
  that did not exist yet was silently never consumed, and partitions added later
  by `CreatePartitions` never appeared — both with no error, for the life of the
  consumer. `poll()` now re-derives the assignment from metadata: once per
  `metadata_max_age` while every subscribed topic resolves, and on every poll
  while one does not. A failed refresh leaves the current assignment alone.
  Consumers with a `group_id` are unaffected.
- **A topic in active use could be evicted from the metadata cache and never
  come back.** Eviction keyed off `topic_last_refreshed`, which a partial
  refresh advances only for the topics it names. A producer alternating between
  two topics evicted whichever one it did not happen to be refreshing, and every
  subsequent send to it failed as an unknown topic until the producer was
  rebuilt. Eviction now follows Java's `metadata.max.idle.ms`: a topic survives
  while anything addresses it — producing to it, resolving its leader, asking
  for its partition count, or naming it in a refresh — and, as a second line of
  defence, while its metadata is still current.
- **A cancelled `send()` dropped the interceptor's `RecordContext` without
  reporting.** `send()` is an ordinary future, so
  `tokio::time::timeout(d, producer.send(..))` or a losing `select!` branch
  drops it — and the record's terminal callback went with it, tripping a
  `debug_assert` in debug builds. The obligation now fires
  `on_acknowledgement` on drop, across both long awaits on the send path
  (resolving the topic, and waiting for buffer memory), so the documented
  "exactly once for every record `on_send` observed" holds under cancellation
  too.
- **A topic with zero partitions is no longer treated as resolved.** That is
  what a topic mid-creation looks like; routing against it produced a
  partitioner call with a modulus of zero.
- **The topic-UUID map could outlive the topic map it indexes.** It was filtered
  against surviving topics only when a TTL was configured.

### Added

- **`allow.auto.create.topics`** on every client
  (`ProducerBuilder`, `TransactionalProducerBuilder`, `ConsumerBuilder`,
  `ShareConsumerBuilder`, `KrafkaClientBuilder`, and
  `ClusterMetadata::with_auto_create_topics`). krafka never set the flag at
  all, so a broker with `auto.create.topics.enable=true` would not create a
  topic the client asked for.

  Defaults to `false` — the Java client asks for auto-creation on the producer
  and defaults the consumer to `true`, but a typo'd topic name that silently
  materialises a real topic reports nothing until the traffic is found missing
  from the topic it was meant for. The flag lives on the metadata cache, so a
  client sharing a `KrafkaClient`'s metadata inherits that client's setting.
- **`FakeBroker::add_partitions`** — grow a topic mid-test, as a
  `CreatePartitions` admin call would. Its `Metadata` handler also honours
  `allow.auto.create.topics`, so both sides of that setting are testable
  without a container.
- **`ClusterMetadata::ensure_partition_count`** — resolve a topic's partition
  count, fetching metadata on a miss and retrying within a caller-supplied
  budget. The client's equivalent of `KafkaProducer.waitOnMetadata`.
- **`ClusterMetadata::topic_error`** — the topic-level error code the broker
  last reported for a topic, mirroring `Metadata.getError(topic)` in the Java
  client. Cleared as soon as the topic comes back healthy.
- **`ClusterMetadata::touch_topic` / `touch_topics`** — mark a topic as in use,
  for a client that keeps a topic warm through some route the metadata
  accessors do not see.
- **`Producer::partitions_for` and `TransactionalProducer::partitions_for`** —
  partition metadata for a topic, fetched on a cache miss under the `max_block`
  budget. The equivalent of `KafkaProducer.partitionsFor`.
- **`Producer::metadata` and `TransactionalProducer::metadata`** — the shared
  cluster-metadata view the producer routes with, matching
  `KrafkaClient::metadata`.

## [0.21.0] — 2026-08-29

An interceptor could rewrite a record in `on_send` and observe its
acknowledgement later, but had no way to connect the two. `RecordMetadata`
carries no key and no identifier, and the partition is not chosen until after
`on_send` returns — so there was not even a value an interceptor could have used
as a key into a side table of its own. Retaining a tracing span, timing true
end-to-end delivery, or attaching correlation state was impossible to write as a
reusable interceptor.

This release adds a library-owned per-record context, and closes the gaps that
made holding state across the two callbacks unsafe.

### Breaking

- **`ProducerInterceptor::on_send` and `on_acknowledgement` take a
  `&mut RecordContext`.** The context is created before `on_send`, travels with
  the record through the accumulator, batching, retries and batch splits, and is
  handed back to the terminal callback.
- **`on_acknowledgement` also takes `&RecordHeaders`** — the record's final,
  read-only header set, mirroring the Java client's KIP-512 (Kafka 4.1).

  Interceptors that need neither add `_headers: &RecordHeaders` and
  `_ctx: &mut RecordContext` to the signatures and change nothing else.
  `ConsumerInterceptor` is unchanged.
- **Terminal failure metadata reports `timestamp: -1`** (the new
  `producer::NO_TIMESTAMP`) rather than `0`, matching the Java client's
  `RecordBatch.NO_TIMESTAMP`.

### Added

- **`krafka::interceptor::RecordContext`** — per-record state carried from
  `on_send` to `on_acknowledgement`. `insert` / `get` / `get_mut` / `take` /
  `contains`, keyed by type.

  Values are keyed by `(interceptor, type)`, not by type alone: two interceptors
  in one chain that both store a `Span` each get their own, and neither can
  read, overwrite or `take` the other's — including when a neighbour panics
  mid-`on_send`. A context nothing writes to allocates nothing; the first
  `insert` allocates once, and one allocation serves the whole chain.
- **`krafka::producer::RecordHeaders`** — the header slice handed to
  `on_acknowledgement`. `Vec<(String, Option<Bytes>)>` derefs to it, so
  `&record.headers` already is one.

  This is the one thing a context cannot provide: an interceptor cannot see
  headers written by interceptors *after* it in the chain, or by a serializer,
  because `on_send` runs first.
- **`krafka::producer::UNKNOWN_PARTITION`** (`-1`) — the partition reported for
  a record that failed before it was routed. Mirrors the Java client's
  `RecordMetadata.UNKNOWN_PARTITION`.
- **`krafka::producer::NO_TIMESTAMP`** (`-1`) — the timestamp reported when the
  broker never assigned one.

### Fixed

- **`on_send` and `on_acknowledgement` are now paired.** `on_send` runs at the
  top of the send path, before serialization, validation, partitioning and the
  wait for buffer memory — and each of those could reject the record and return
  early with **no terminal callback at all**. An interceptor that opened a span
  in `on_send` never got to close it, and a count of acknowledgements silently
  disagreed with a count of sends.

  Every one of those paths now reports the failure, with
  `DeliveryConfirmation::Failed`, offset `-1` and `UNKNOWN_PARTITION`, on the
  transactional send path too. The obligation is a value the send path has to
  spend rather than a convention to remember, so a future early return cannot
  quietly reintroduce the gap. Java closes the same hole with
  `ProducerInterceptors.onSendError`.
- **A batch discarded during producer shutdown reports its records as failed.**
  When the send semaphore closed, `send_extracted_batch` dropped the batch — the
  caller saw a dropped response channel and the interceptor saw nothing.
- **A record that races `close()` into the accumulator's queue is no longer
  dropped.** `InFlightBarrier::start` hands out a guard before `begin_close`
  flips the flag, so such a send is one `close_inner` waits for — but it still
  has to serialize, route and win buffer memory before its append reaches the
  channel, which the shutdown message can overtake. Anything queued behind the
  shutdown was discarded with the receiver, after `enqueue` had already returned
  `Ok`. The accumulator now closes the channel and absorbs what is queued before
  it flushes, so those records are sent; a `flush()` queued behind the shutdown
  is answered rather than left hanging.

## [0.20.0] — 2026-08-20

krafka could read a Kafka tombstone but not write one. `ProducerRecord::value`
was `Bytes`, with no way to express the protocol's **null** — so an empty value
encoded as a zero-length payload, which log compaction treats as ordinary data
rather than as a delete marker. This release makes null representable
end to end on the produce path, and fixes the three places the missing
representation was already causing silent damage.

### Breaking

- **`ProducerRecord::value` is now `Option<Bytes>`.** `None` is Kafka's null
  value — a tombstone. `ProducerRecord::new(topic, value)` is unchanged and
  stores `Some(value)`; the new `ProducerRecord::tombstone(topic, key)`,
  `with_value()` and `without_value()` build and clear the null.
- **`ProducerRecord::headers` is now `Vec<(String, Option<Bytes>)>`**, matching
  `ConsumerRecord`. The record format distinguishes a null header value from a
  zero-length one. `with_header(key, value)` still takes a plain value;
  `with_null_header(key)` is new. Pushing to the field directly now needs
  `Some(...)`.
- **`Producer::send`, `Producer::send_with_headers` and
  `TransactionalProducer::send` take `value: Option<&[u8]>`**, mirroring `key`.
  Wrap existing values in `Some(...)`; pass `None` to write a tombstone.
- **`RecordBatchBuilder::add_record_with_headers`** takes
  `Vec<(impl Into<Bytes>, Option<impl Into<Bytes>>)>` for headers.
  `RecordHeader::null(key)` builds a null-valued header.
- `build_dlq_record` returns a record whose `value` and header values are
  `Option<Bytes>`.

### Fixed

- **A tombstone routed through a dead-letter queue is no longer flattened.**
  `build_dlq_record` collapsed a null value, and a null header value, to
  zero-length — documented at the time as unfixable without this type change.
  A tombstone reaching a compacted DLQ topic therefore arrived as an ordinary
  empty record and never deleted its key.
- **A configured `value_serializer` no longer runs on a tombstone.** A
  schema-registry serializer prepends a magic byte and schema ID; applied to a
  null value it produced a five-byte record that compaction preserves, so the
  key was never deleted and the caller had no way to see it. Null values are
  now passed through unserialized, matching the Confluent serializers and the
  consumer's deserializers, which already skipped absent fields.
- **A configured `key_serializer` no longer invents a key for a keyless
  record.** It serialized `Bytes::new()` and stored the result, moving the
  record off the default partitioner's keyless path — every keyless record on
  that producer hashed to a single partition instead of being spread.
- The plain and transactional producers now share one serializer application
  path (`apply_serializers`) instead of two copies that had already drifted.

### Added

- `ProducerRecord::tombstone`, `with_value`, `without_value`, `is_tombstone`
  and `with_null_header`. `is_tombstone` uses the same rule as
  `ConsumerRecord::is_tombstone` — a key and no value — so a record classifies
  identically on both sides of the wire.
- `RecordHeader::null`.
- Tests covering the whole path: wire-level encode/decode of a null value and a
  null header (with a zero-length negative control), serializer skipping,
  DLQ preservation, a fake-broker round trip through a real producer, tombstone
  partition co-location with its key, a produced tombstone deleting a key from
  `CompactedTable`, and a Docker integration test against a real
  `cleanup.policy=compact` topic.
- Guide coverage: **Tombstones and Compacted Topics** in the producer guide,
  a *Delete a key from a compacted topic* cookbook recipe, and a null-vs-empty
  note in the consumer guide's tombstone section.

## [0.19.1] — 2026-08-20

### Fixed

- **A compacted partition could stall `poll()` forever**, returning empty
  `Vec`s long before the end of the log. A batch the log cleaner had emptied
  entirely (its header retained for producer idempotence, zero records left)
  made the budget claim return `0`, which was misread as "budget exhausted":
  the walk broke out, discarded every later batch in the response, and never
  advanced the position, so the next fetch re-read the same empty batch. A
  batch drained in full had the mirror-image problem — it advanced the position
  only to its last *surviving* record + 1, which still lay inside the batch's
  offset span when compaction had removed its trailing records. The batch walk
  now advances through the full offset span of any batch it skips or drains in
  full, mirroring the Java client's `CompletedFetch.nextFetchOffset`, while a
  batch cut short by `max_poll_records` still parks at the last delivered
  record so its remainder is re-fetched. Every batch-level advance goes through
  one guarded helper that refuses to move the position backwards, so a
  misbehaving broker degrades to a visible stall rather than silent
  re-delivery.

### Changed

- Dependencies refreshed in `Cargo.lock`; the ignored-advisory list in
  `deny.toml` cleared.

## [0.19.0] — 2026-08-10

A correctness release from a three-round deep audit against the reference
implementations (Java client, librdkafka, franz-go) and the broker source.
Six real defects fixed — three in the transactional producer, one in
cooperative rebalancing, two in the share consumer / KIP-848 paths — plus a
Redpanda integration suite and a Kafka 3.9 → 4.3 version-matrix recipe.
Validated against real brokers: 46/46 Apache Kafka and 3/3 Redpanda Docker
integration tests.

### Fixed

- **Cooperative rebalancing now withholds transferring partitions for one
  generation** (KIP-429), closing a double-consumption window. The leader
  used to hand a partition moving from member A to member B directly to B in
  the same generation; B — whose own revocation diff is empty — finalized
  immediately and began consuming while A was still consuming the same
  partition, and B's committed-offset fetch could race A's pre-revocation
  commit (re-processing from a stale offset). The leader now removes any
  partition whose previous owner is a *different live member* from the new
  owner's assignment, exactly as the Java client's
  `CooperativeStickyAssignor#adjustAssignment` does; the previous owner
  revokes it and the follow-up rebalance delivers it. Verified against the
  member-side flow: the withheld partition reaches its new owner in the next
  generation and the assignment is stable from there.

- **The KIP-848 revocation-ack heartbeat now fires immediately.** After the
  consumer finished its revocation callbacks, the heartbeat task called
  `Interval::reset()` under a comment claiming the next tick fires
  immediately — but `reset()` schedules the next tick one *full period* from
  now, so the acknowledgement the coordinator waits for before continuing
  reconciliation sat out up to an entire heartbeat interval per revocation
  round. The task now installs a fresh interval, whose first tick completes
  immediately.

- **KIP-932 acknowledgement batches are now sorted, merged, and
  deduplicated per partition.** Explicit acks were sent in application call
  order, and duplicate offsets in the implicit path produced overlapping
  single-offset ranges — which reference record state a preceding batch
  already transitioned and fail the partition with `INVALID_RECORD_STATE`.
  Batches are now ascending by first offset (the wire form the Java client
  always produces), contiguous same-type ranges collapse into one batch, and
  implicit-ack offsets are deduplicated — so N sequential `acknowledge()`
  calls cost one wire batch instead of N.

- **A produce response that failed to decode can no longer trigger a batch
  split-and-resend.** `is_batch_too_large` matched every
  `ProtocolErrorKind::InvalidLength`, which is also what dozens of *response
  decode* paths raise — so a truncated or corrupt `ProduceResponse` counted as
  "batch too large" and resubmitted (as two halves, with reallocated
  sequences) a batch the broker may already have committed: duplicates for a
  plain producer, a wedged sequence space for an idempotent one. The local
  frame-size guard now raises the new dedicated
  `ProtocolErrorKind::FrameTooLarge`, and the split path matches exactly that
  plus the two broker size rejections.

- **A failed transactional commit or abort now reverts to the state it was
  entered from**, instead of unconditionally to `InTransaction`. Two origins
  were mishandled:
  - a **`Prepared`** transaction (KIP-939 two-phase commit) whose completion
    failed retriably was reopened as `InTransaction`, re-admitting `send()`
    into content whose `(producer_id, epoch)` had already been handed to the
    external coordinator;
  - a **`CommitIndeterminate`** commit retry that failed again (flush
    failure, or a definitive-looking broker error on the *retry*) reverted to
    `InTransaction`, re-enabling `abort_transaction` — the exact
    abort-after-possible-commit tear (KAFKA-17754) the state exists to
    prevent. An indeterminate commit now stays indeterminate until a commit
    succeeds or the coordinator answers `TransactionAbortable`.

### Added

- `ProtocolErrorKind::FrameTooLarge` — raised only by the client's own
  pre-send frame-size guard, never by inbound decoding. (`ProtocolErrorKind`
  is `#[non_exhaustive]`, so this is not a breaking change.)
- **Redpanda integration suite** (`just integration-redpanda`): pins
  produce/consume, admin, and the KIP-890 TV1 transaction fallback against a
  real Redpanda container. Redpanda works with krafka out of the box via API
  version negotiation; the docs' new *Broker Compatibility* section spells
  out what applies and what fails fast (`ShareConsumer`, log-dir admin).
- **Kafka version-matrix recipe** (`just integration-matrix`): runs the
  Docker integration suite against every supported Kafka minor (3.9.0 →
  4.3.0), or any subset (`just integration-matrix "4.2.0 4.3.0"`).
- **CI now runs all of it.** The integration matrix covers Kafka 3.9.0
  through 4.3.0 (previously 3.9.0 and 4.0.0 only), the Redpanda suite has
  its own job, and the SASL suite — runnable locally since it was written but
  never wired into a workflow — finally runs in CI too. `just ci-full`, the
  release gate, includes the same three suites.

### Removed

- The unreachable `"record too large for batch size"` accumulator error
  path. An empty batch accepts any first record by design (oversized records
  form a single-record batch, as in the Java client), so the branch could
  never execute; `max_request_size` admission already rejects genuinely
  oversized records at enqueue time.

## [0.18.0] — 2026-08-08

The producer's second, unbatched send path is deleted. It was the **default**
configuration (`linger = 0`), it issued one Produce request per record, and it
had no per-partition dispatch order — so concurrent sends to one partition
could fail an idempotent producer permanently. Every send now goes through the
record accumulator.

Plus a consumer ordering defect (`recv()` could hand back a partition's records
out of order) and a silent data-loss path (a deserializer error skipped the
records it rejected).

### Breaking

- **`CompactedTopicConsumerBuilder` is removed**, replaced by
  `CompactedTopicConsumer::from_consumer_builder(ConsumerBuilder, topic)`.

  The old builder owned a hand-picked subset of nine consumer settings, and
  every setting it omitted was unreachable through it. Two of the omissions
  mattered: `isolation_level`, so the type most likely to be pointed at
  transactional data could not ask for `read_committed` and could materialise a
  table from records that were later aborted; and `connect_timeout`, which
  `build()` validates `request_timeout` against, so a caller wanting a tight
  request budget was refused with an error naming a value they had no way to
  change.

  Taking the real `ConsumerBuilder` removes the class rather than the two
  instances. The constructor imposes three settings, which are requirements of
  materialising a table rather than preferences: `auto_offset_reset = Earliest`,
  `enable_auto_commit = false`, and — new — **`isolation_level = ReadCommitted`**.
  That last one is a behaviour change for existing callers, and deliberately so:
  anyone relying on the old default was reading aborted records into a table.
  It costs nothing on a topic with no transactions, where the last stable offset
  equals the high watermark in the same fetch response. Use `from_consumer` with
  a hand-built `Consumer` to read uncommitted state on purpose.

- **The SOCKS5 proxy moved onto `TransportConfig`.** `ProducerConfig::proxy`,
  `ConsumerConfig::proxy`, `AdminConfig::proxy`, `ShareConsumerConfig::proxy`
  and their accessors are gone; `TransportConfig::proxy` replaces them. Every
  client builder keeps its `.proxy(..)` shorthand, which now writes into the
  builder's transport config, so there is exactly one storage location and no
  precedence rule.

  Reported by a downstream project that mapped its own transport settings onto
  `TransportConfig` — the obvious thing to do with a type of that name — and
  shipped a producer that silently bypassed the proxy its deployment required.
  Where the brokers were reachable directly, traffic left by the wrong egress
  path and nothing said so. What made it a trap rather than an omission is that
  this module's own documentation described a `TransportConfig` as carrying
  "the SOCKS5 route", and warned that a client left on the default transport
  gets "no proxy" — describing a capability the type did not have.

- **`ProducerConfig::max_in_flight` / `ProducerBuilder::max_in_flight` removed**
  from both the plain and the transactional producer, along with the
  `max_in_flight()` accessor and the automatic "cap to 5 when idempotent"
  normalisation.

  The knob existed to bound a concurrency the accumulator does not have: it
  keeps exactly one batch per partition on the wire, in the order batches were
  sealed, so sequence order and wire order cannot diverge and KIP-679's
  `max.in.flight ≤ 5` rule has nothing to protect. The per-connection ceiling
  is `TransportConfig::max_in_flight_requests`, which is where a per-connection
  setting belongs. Delete the call; there is no replacement.

  It was also doing real harm: the accumulator gated *global* batch dispatch on
  it, so a producer writing to 100 partitions could have at most five Produce
  requests outstanding across the whole cluster.

- **`ShareConsumerBuilder::fetch_max_wait_ms(i32)` is now
  `fetch_max_wait(Duration)`**, and `ShareConsumerConfig::fetch_max_wait_ms`
  is `fetch_max_wait: Duration`. It was the only timeout in the crate taking
  raw milliseconds.

- **`TransactionalProducerConfig::transaction_timeout_ms` is now
  `transaction_timeout: Duration`** internally. The public setter and accessor
  were already `Duration`-based and are unchanged; only the field name and the
  struct's `Debug` output differ.

- **`KrafkaError::RecordDeserialization { topic, partition, offset, part,
  message }`** is a new variant. Exhaustive matches over `KrafkaError` need a
  new arm. It replaces the generic error a failing key/value deserializer used
  to surface and carries the coordinates needed to seek past a poison record —
  the Java client's `RecordDeserializationException`.

- **Consumer deserialization now runs before the consumer interceptor**, so
  `ConsumerInterceptor::on_consume` observes deserialized values rather than
  wire bytes. This mirrors the producer, where `on_send` runs before
  serialization, and matches the Java client. An interceptor that parsed the
  raw framing itself must move that logic into a `Deserializer`.

### Added

- **`Producer::enqueue` and `TransactionalProducer::enqueue`**, returning a
  `DeliveryHandle` / `TransactionalDeliveryHandle` instead of fusing the append
  and the acknowledgement into one future — the shape of Java's
  `Producer.send()`.

  **Produce order is enqueue order.** If `enqueue(a)` returns before
  `enqueue(b)` is called, `a` reaches its partition first, whatever order the
  handles are polled in or whether they are polled at all. `send_record` cannot
  offer that: it does its append somewhere inside its own polling, so N of them
  polled concurrently append in *poll* order — and under buffer-memory
  backpressure the two diverge, because a send that cannot get its permit
  yields and lets a later one append first.

  Pipelining on top of the fused future was therefore possible but delicate: it
  required polling every outstanding future in submission order on every wake,
  which is O(window) per wake and where the sweep *is* the ordering guarantee.
  Reported by a downstream project that had built exactly that, and measured
  35× on the alternative of awaiting each acknowledgement.

  `send_record` remains, and is now `enqueue(record).await?.await`.

- **KIP-939 two-phase commit** (`unstable-protocol`), the largest remaining
  functional gap the previous review named. Kafka transactions are atomic
  within Kafka and with nothing else, so a service that must write to Kafka
  **and** a database — either both or neither — could not express that.

  - `TransactionalProducerBuilder::two_phase_commit(true)` sends `enable2Pc` on
    `InitProducerId`, which stops the coordinator applying
    `transaction.max.timeout.ms`. Without it "prepared" is a promise krafka
    cannot keep, because the broker would abort the transaction out from under
    the external coordinator. Combining it with an explicit
    `transaction_timeout` is a configuration error rather than a silently
    ignored setting.
  - `prepare_transaction() -> PreparedTxnState` flushes every buffered record
    and closes the transaction to new ones. It sends **no request**: there is no
    prepare in the Kafka protocol, and the prepare *is* the flush — once every
    record is durably written with no commit marker following, the transaction
    is in doubt exactly as a prepared one should be.
  - `init_transactions_keeping_prepared() -> Option<PreparedTxnState>` is the
    recovery entry point. Where `init_transactions()` tells the coordinator to
    abort whatever the previous incarnation left open, this tells it to hold.
  - `complete_transaction(stored) -> TransactionOutcome` resolves it: if the
    stored state matches the transaction the coordinator still holds, the
    prepare was durably recorded externally and this side commits to match;
    otherwise the stored value names an older transaction, the external side
    rolled back, and this side aborts. A mismatch is the *normal* outcome of a
    crash in that window, not an error.
  - `PreparedTxnState` renders as `producer_id:epoch` through `Display` and
    parses back through `FromStr`, so storing it in the external coordinator
    needs no bespoke serialisation.

  `EndTxn` for a recovered transaction carries the *ongoing* producer ID and
  epoch the coordinator reported, not the fresh pair `InitProducerId` just
  issued — sending the fresh pair would fence the very transaction the call is
  resolving.

  `TransactionVersion::V3` was added alongside it, and this is the part worth
  reading twice. `from_feature_level` collapsed every level ≥ 2 to `V2`, and
  `is_v2()` was an equality test — so adding `V3` without changing `is_v2()`
  would have sent a TV3 cluster back to TV1 semantics: `AddPartitionsToTxn` per
  partition and the wrong epoch handling, both perfectly legal requests, so the
  regression would have been silent. `is_v2()` now means *at least* TV2, which
  is what the name always described.

  TV3 also requires the same kind of evidence TV2 does: the finalized feature
  level **and** an `InitProducerId` that can actually carry `enable2Pc` (v6). A
  broker too old for the field does not reject it — the field is simply absent,
  and the coordinator applies `transaction.max.timeout.ms` to a transaction the
  caller believes is exempt. The cluster level is the minimum across brokers, so
  a rolling upgrade cannot enable 2PC before every broker can honour it.

  `two_phase_commit(true)` on a cluster below TV3 now fails at
  `init_transactions()` naming the feature level, the API version and the ACL
  required, instead of surfacing the broker's bare `UNSUPPORTED_VERSION` behind
  "failed to initialize producer ID".

  This retires the two `ongoing_txn_producer_*` entries from
  `protocol-reachability`'s exemption list, leaving two.

- **`NewTopic::with_replica_assignment`.** Manual replica placement —
  partition index → broker IDs, first entry the preferred leader — was
  unreachable: `NewTopic` could not express it and `create_topics` sent
  `assignments: Vec::new()` unconditionally. That rules out rack-aware
  placement the controller's own rule cannot produce, and mirroring an existing
  topic's layout. A ragged replication factor is rejected here, where the error
  can name the partition; the broker answers `INVALID_REPLICA_ASSIGNMENT`
  without saying which one disagreed.

- **`AdminClient::list_consumer_groups` takes a `GroupListing` filter.** The
  `states_filter` (KIP-518) and `types_filter` (KIP-848) fields were sent
  empty, so there was no way to ask the broker for only the `Empty` groups or
  only the KIP-848 ones. On a cluster with tens of thousands of groups that is
  the difference between transferring the entire group registry on every call
  and transferring the handful you asked about — filtering client-side is
  correct and does not scale. Older brokers ignore the filter and return a
  superset rather than failing.

- **`AdminClient::create_delegation_token` takes an `owner`.** KIP-373's
  on-behalf-of half was missing: the previous release surfaced the *requester*
  fields the broker sends back, while the request could not name an owner, so
  the distinction was observable and not producible. A superuser can now
  provision a token for a service account that never authenticates
  interactively.

- **`ShareConsumer::acquisition_lock_timeout()`.** The broker reports how long
  an acquisition lock lasts on every `ShareFetch` (KIP-1222), and krafka
  decoded the field and dropped it. `AcknowledgeType::Renew` exists to extend
  that lock and its own documentation says to renew before the deadline — while
  the deadline comes from `group.share.record.lock.duration.ms`, a broker-side
  setting no client can read from its own configuration. `Renew` was therefore
  documented, reachable, and impossible to schedule correctly; the only
  workable strategy was a timer tuned by guesswork.

- **`DelegationToken::token_requester_principal_type` / `_name`.** KIP-373 lets
  one principal request a delegation token *on behalf of* another — how a
  superuser provisions a token for a service account. The owner is who the
  token authenticates as; the requester is who asked for it, and that is the
  field an audit trail needs. Both were decoded from the response and dropped
  before reaching the caller, so the distinction the KIP exists to record was
  invisible.

- **`just protocol-reachability`** (`xtask/protocol_reachability.py`), a new CI
  gate and the mirror image of `config-reachability`: every `pub` field of every
  response struct must be read by client code outside the protocol layer and
  outside tests, or carry a documented reason for being decode-only. 103 fields,
  4 documented exceptions.

  This is the shape of the two most severe defects in this project's history.
  `FetchResponsePartition::last_stable_offset` was decoded for every Fetch
  version from v4 up, asserted in the codec's own tests, and read by not one
  line of consumer code — so `read_committed` consumers reported permanent
  phantom lag. `acquisition_lock_timeout_ms` above is the same. Both look
  finished from the codec's side; from the client's side the information simply
  never arrives, and nothing in the type system can tell the difference.

- **`OffsetSpec::MaxTimestamp`, `EarliestLocal` and `LatestTiered`.** krafka
  negotiates `ListOffsets` v11 but `OffsetSpec` exposed only three of the five
  specs Java has, so three questions the wire could already answer were
  unreachable:

  - `MaxTimestamp` (`-3`, KIP-734) — the offset of the record with the largest
    timestamp. Not the same as `Latest` on any topic whose producers write out
    of order, which is any topic with application-clock timestamps or more than
    one producer. This is the spec a staleness alert actually wants.
  - `EarliestLocal` (`-4`, KIP-405) and `LatestTiered` (`-5`, KIP-1005) — the
    boundary between local and remote storage. Without them a client cannot
    tell whether a scan from the log start is about to pull from object
    storage.

  All three are negative timestamps on the wire, so a broker too old to know
  one does not reject it — it answers as though the value were an ordinary
  timestamp, i.e. the log start. krafka checks the negotiated version before
  sending and names the version required, rather than returning a
  plausible-looking wrong answer.

- **`AdminClient::describe_consumer_group_offsets` takes an
  `OffsetVisibility`.** The admin counterpart of the KIP-447 fix above:
  `StableOnly` refuses to report an offset an in-flight transaction can still
  retract, `IncludeUnstable` reports the freshest value. `consumer_group_lag`
  uses `IncludeUnstable`, because lag is a monitoring signal and a number that
  dips when a transaction aborts is the honest shape of the data.

- **`AdminClientBuilder::retries` / `retry_backoff` / `retry_backoff_policy`.**
  The admin client's controller- and coordinator-routing retries were
  compile-time constants: five attempts spaced by a flat 100 ms. Two problems.
  The budget is about a second of real time, which is short for a KRaft
  controller election — `create_topics` during a rolling controller restart
  failed with "the controller did not stabilise" when waiting longer would have
  worked. And the flat sleep had **no jitter**, so every admin client watching
  one election retried in lockstep and arrived at the newly elected controller
  as a single wave, which is the thundering herd `ClusterMetadata`'s rebootstrap
  jitter already exists to prevent.

  Both are now configurable and routed through the crate's shared
  `BackoffPolicy` — exponential with jitter, like every other retry here. The
  docstring claimed the gap was `retry.backoff.ms`, a setting that did not
  exist; the failure message now names the setting that does.

- **`FakeBroker::committed_records` / `all_records`.** Every record on a topic
  as a `read_committed` consumer would see it, and as a `read_uncommitted` one
  would — read from the broker's own log, so no consumer, no bounded poll loop
  and no iteration count that becomes flaky when someone tunes it. The
  *difference* between the two is what an exactly-once test is actually
  asserting.

- **Five `ShareConsumer` settings that existed but could not be set.**
  `fetch_min_bytes`, `fetch_max_bytes`, `max_records` and `batch_size` — the
  four knobs KIP-932 exposes for tuning a share fetch — were declared on
  `ShareConsumerConfig` and read when the `ShareFetch` request was built, with
  no builder setter anywhere. Every krafka share consumer in existence sent the
  same four numbers. `metadata_recovery_rebootstrap_trigger` was the fifth.

- **`ShareConsumerConfig` gained 17 accessors.** It had 6 where `ConsumerConfig`
  has 34, so `build_config()` — documented as the way to validate a
  configuration without a broker — handed back something largely unreadable.

- **`ShareConsumer` accepts `key_deserializer` / `value_deserializer`.** It
  returns the same `ConsumerRecord` as the subscription consumer, so it now
  takes the same `Deserializer` hook; a share-group application previously had
  to decode schema framing by hand. Deserialization runs *after* the record is
  registered for acknowledgement, because a share consumer's remedy for a
  poison record is `acknowledge_by_offset(.., Reject)` and that call requires
  the offset to be pending — there is no `seek()` to skip it with.

- **`TransportConfig::socket_send_buffer` / `socket_receive_buffer`** —
  `SO_SNDBUF` and `SO_RCVBUF` for every broker socket, the Java client's
  `send.buffer.bytes` / `receive.buffer.bytes`. They were already declared on
  `ConnectionConfig`, already had public accessors, and were already applied to
  the real socket by `happy_eyeballs.rs` via `socket2` — with no setter
  anywhere, so every krafka connection took the OS default. On a high
  bandwidth-delay-product link that is the throughput ceiling. Found by the new
  reachability gate below, on its first extension to the transport configs.

- **`just config-reachability`** (`xtask/config_reachability.py`), a new CI
  gate: every field of every config struct must have a builder setter and a
  public accessor, or an entry in an exception list with a reason. It walks the
  *fields*, so unlike `tests/builder_surface.rs` it can prove nothing was
  forgotten. 151 fields across 8 configs, 25 documented exceptions.

- **`rustdoc::broken_intra_doc_links` and `private_intra_doc_links` are
  denied**, and `just doc` now runs a second pass with
  `--document-private-items`. Fifteen documentation links resolved to nothing
  and rendered as plain text — including one to `ProducerConfigBuilder`, a type
  deleted several releases ago. The lint is allow-by-default for items rustdoc
  does not render, so `RUSTDOCFLAGS: -Dwarnings` alone never saw them.

### Fixed

- **`OffsetFetch` never asked for stable offsets (KIP-447).** `require_stable`
  was hardcoded `false`, so a `read_committed` consumer resuming after a crash
  could read a committed offset that a transaction had *staged but not
  committed*. If that transaction then aborted, the offset it staged was
  retracted — but the consumer had already resumed past those records, and they
  were never reprocessed. Silent data loss on the exactly-once recovery path,
  in the window a crash is most likely to land in.

  The flag now follows the isolation level. `read_uncommitted` consumers keep
  asking for the unstable value deliberately: they already read uncommitted
  data, and blocking their startup on an unrelated producer's open transaction
  would be worse.

  The second half was more dangerous and only becomes reachable once the flag
  is set: a partition answering `UNSTABLE_OFFSET_COMMIT` fell through the
  result-building loop, which keeps partitions whose `error_code.is_ok()`. The
  partition was simply absent from the map, and every caller reads a missing
  entry as "this group has never committed here" — which means
  `auto.offset.reset`. A few hundred milliseconds of waiting would have become
  a rewind to the start of the topic, or a jump to its end. It is now surfaced
  and retried, with jittered backoff (a rebalancing group calls this from every
  member against one coordinator at the same instant).

- **Three KIP-219 unit tests could not fail.** They built their own
  `parking_lot::Mutex<Instant>` and asserted over `checked_duration_since` —
  exercising `std::time` arithmetic while never touching `BrokerConnection`,
  which is why they were green throughout the defect above. Replaced by
  `broker_throttle_is_honoured_and_counted`, which drives a real connection and
  covers what they claimed to: the deadline is recorded, a shorter later
  throttle does not cut a longer window short, waiting both sleeps and counts,
  and an un-throttled connection does neither.

- **The producer's throttle wait was never counted.** `throttle_delays` and
  `throttle_delay_ms` (KIP-219) are recorded where the client sleeps out a
  broker-imposed throttle — but the producer pre-emptively slept on
  `conn.throttle_remaining()` one layer above the request path, to avoid
  negotiating an API version inside the quota window. That sleep consumed the
  window, so the request path's own check then found nothing left to wait for
  and recorded nothing.

  The single metric that answers "is the broker throttling us" therefore read
  **zero on the path most likely to be throttled** — produce quotas being the
  common case. A zero that means "not measured" is worse than a missing metric:
  an operator looking at the dashboard concludes throttling is not the problem.

  Both sites now go through `BrokerConnection::await_throttle`, which sleeps
  *and* records, so it is no longer possible to wait without counting.

- **KIP-814 `skip_assignment` was decoded and ignored.** When a static member
  rejoins and the coordinator still holds a valid assignment, it sets
  `skip_assignment` on the leader's `JoinGroup` response and sends no member
  metadata; the leader must send an empty assignment and let the coordinator's
  stand. krafka ran its assignor whenever it was the leader.

  Ignoring the flag happened to be harmless only because the member list
  arrives empty in that case, so the assignor produced nothing to send. That is
  obedience by accident: a leader that assigns whenever it is the leader has
  taken authority the coordinator explicitly reclaimed, and any response
  pairing `skip_assignment` with a non-empty member list would have it overwrite
  the coordinator's decision.

- **`ProxyConfig`'s rustdoc example led to a type no client accepts.** It built
  a `ConnectionConfig`, which no builder takes. Replaced with the two paths that
  work, both compile-checked.

- **`CompactedTopicConsumer::from_consumer` did not say how to find the
  partitions to assign.** It named `Consumer::assign` and stopped, so a reader
  could reasonably build a second `AdminClient` — a second connection, a second
  auth handshake — to enumerate what the consumer already knew. It now shows
  `Consumer::fetch_metadata`, and says that a partial assignment silently
  materialises a partial table.

- **`bootstrap_servers` was reported under two different names.** Six error
  sites said `bootstrap.servers is required`, three said `bootstrap_servers
  must not be empty`; a user grepping logs saw two spellings for one setting.
  All nine now name the builder method.

- **The share-consumer guide documented three wrong defaults.** `max_records`
  was listed as `-1` (actually `5000`), `batch_size` as `0` (actually `500`)
  and `client_id` as `"krafka-share-consumer"` (actually `"krafka"`), and the
  table omitted eight settings entirely.

- **A deserializer error silently dropped the records it rejected.** The fetch
  position is advanced before records are handed to the deserializers, so
  failing the poll there skipped the whole batch permanently — no commit, lag
  metric or log line would show it. The batch is now put back at the front of
  the receive buffer, where the commit clamp holds the committed offset behind
  it, and the error names the exact record.

- **`recv()` could deliver a partition's records out of order.** `poll()` parks
  its undelivered surplus at the *back* of the receive buffer. `recv()` took
  one record and appended the rest to the back as well — behind records from
  higher offsets in the same partitions. A fetch yielding more than
  `max_poll_records` for one partition therefore delivered offsets 501+ before
  offsets 2–500. The remainder is now reinserted at the front, which is what
  `batch_recv()` already did.

- **Concurrent sends to one partition could permanently fail an idempotent
  producer.** At the default `linger = 0` the removed direct-send path allowed
  up to `max_in_flight` produce requests to race onto the wire with no
  per-partition serialization, while sequence numbers were allocated in a
  different order. The broker answered `OUT_OF_ORDER_SEQUENCE_NUMBER`, which
  krafka correctly refuses to paper over, so the producer failed with
  "recreate the producer to resume". Reachable from the documented
  `Arc<Producer>`-across-tasks pattern with no configuration at all.

- **A Fetch v13+ response carrying an unresolvable topic UUID was logged as
  discarded but processed anyway.** Its partitions kept an empty topic name, so
  the high watermark, log-start offset, last-stable offset and preferred
  replica were all recorded under `("", partition)` — state that belongs to no
  topic, is never read back, and collides across topics.

- **A producer-ID reset racing a batch could disable idempotence silently.**
  The accumulator allocated sequences through the unchecked path, so a reset
  landing between the caller's initialisation check and the allocation left the
  batch stamped with producer ID `-1`: a non-idempotent write, with no error
  raised anywhere. It now allocates through `checked_allocate_sequence`, which
  verifies the identity under the same lock, and re-initialises once on a race.

- **`delivery_timeout` no longer excludes backpressure.** The budget is charged
  from `send()` entry — including the up-to-`max_block` wait for buffer memory
  — by pulling a batch's deadline back to its earliest record's entry time. The
  batched path previously started the clock when the batch was created, after
  that wait.

- **Steady-state logging demoted from `info!` to `debug!`**: every
  `ConsumerGroupHeartbeat`, every offset commit, every committed-offset fetch
  and every `SyncGroup`. An idle consumer group emitted a line every few
  seconds per member at the default subscriber level.

### Performance

- **`linger = 0` batches.** It always meant "do not *wait* for more records",
  not "do not batch" — the reading the deleted send path implemented. The
  accumulator dispatches immediately when a partition has nothing on the wire,
  and coalesces the records that arrive during that round trip into the next
  batch, dispatched the instant the acknowledgement lands (a completion wakes
  the dispatch loop directly; it does not wait for a timer tick). Latency for
  an idle producer is unchanged, because the first record never waits.

  Measured against the in-process fake broker: 200 concurrent sends to one
  partition, default configuration → **3** Produce requests, down from 200.
  Pinned by `the_default_producer_batches_concurrent_sends_to_one_partition`.

- **An idle producer no longer wakes the runtime 1 000 times a second.** The
  accumulator's run loop drove a fixed 1 ms `interval`, which was affordable
  while only `linger > 0` producers had an accumulator. Now that every producer
  has one, the loop sleeps until something is actually due — the earliest open
  batch's linger deadline, or a 1 s housekeeping floor when nothing is open.
  Dispatch is event-driven either way, so the timer is a deadline rather than a
  poll.

- **No per-record `String` allocation on the delivery hot path.** `pause()`
  filtering, the stale-response filter and receive-buffer purges probed a
  `HashSet<(String, PartitionId)>`, which cannot be keyed by a borrowed name,
  by allocating an owned key for every record. They now scan borrowed names
  over a set that is empty in the common case.

### Removed

- ~560 lines of duplicated producer send logic: `Producer::send_to_partition`,
  `do_send`, `build_produce_request`, `release_failed_sequence`,
  `reserve_send_memory` and the second memory-permit pool that shadowed the
  accumulator's. Retries, sequence recovery, KIP-951 leader hints, the DLQ and
  the interceptor callbacks now exist in exactly one place, so they cannot
  drift apart again — which is how `compression_level` and `dead_letter_queue`
  each came to work on only one of the two paths.

## [0.17.0] — 2026-08-07

Ten defects fixed in the consumer's fetch-to-delivery path, the read path turned
into a real prefetch pipeline, and schema-registry support replaced by a generic
serialization hook.

Dropping the registry is a scope change, not a capability loss: the client now
lives in [`schemreg`](https://crates.io/crates/schemreg), which also has native
Apicurio support and real Avro / Protobuf / JSON codecs that krafka never had.

Six breaking changes — four from that removal, two in the consumer's offset
accessors. See **Breaking** below before upgrading.

### Breaking

- **`krafka::schema_registry` is gone**, along with the `schema-registry` and
  `aws-glue-schema-registry` features and the `aws-sdk-glue` dependency. 6 487
  lines of Confluent + AWS Glue registry client, wire formats, caching and
  subject strategies are no longer part of this crate.

  A schema registry is a different service with a different protocol, auth model
  and release cadence, and every comparable client draws the line in the same
  place: Java's `kafka-clients` has no registry support (`kafka-avro-serializer`
  is a separate artifact), librdkafka has none (`libschemaregistry` is a
  separate library), and franz-go keeps `pkg/sr` out of `kgo`. Carrying it here
  meant a registry API change could force a Kafka client release.

  Move to `schemreg` and bridge it with a newtype — the adapter is about twenty
  lines and is written out in the
  [Cookbook](https://hupe1980.github.io/krafka/docs/cookbook/#use-a-schema-registry).

- **`SchemaEncoder` / `SchemaDecoder` are now `serdes::Serializer` /
  `serdes::Deserializer`**, in the new `krafka::serdes` module. The trait shapes
  are unchanged apart from the method names (`encode` → `serialize`,
  `decode` → `deserialize`); only the naming and the home moved. They are the
  equivalent of Java's `key.serializer` / `value.serializer`: krafka owns the
  place the transformation happens, the ecosystem owns the transformations.

  Because the traits are plain `Bytes -> Bytes`, they now also cover envelope
  encryption, application-level compression, or a bare `serde_json` round-trip.

- **Builder setters renamed** to match: `key_encoder` → `key_serializer`,
  `value_encoder` → `value_serializer` (both producers), `key_decoder` →
  `key_deserializer`, `value_decoder` → `value_deserializer` (consumer).

- **`KrafkaError::SchemaRegistry` is now `KrafkaError::Http`**, with
  `schema_registry()` / `schema_registry_with_source()` becoming `http()` /
  `http_with_source()`. The variant only ever described failures from the
  built-in HTTP client, which now serves the OIDC token provider alone.

- **`Consumer::cached_end_offset` is now isolation-aware.** Under
  `IsolationLevel::ReadCommitted` it returns the **last stable offset** rather
  than the high watermark, because the broker will not deliver a record at or
  above the LSO — measuring against the high watermark reported lag the
  consumer could never close. Callers that specifically want the log-end offset
  should use the new `Consumer::cached_high_watermark`. Behaviour under
  `ReadUncommitted` (the default) is unchanged.

- **`Consumer::position()` reports the *delivered* offset, not the fetch
  position.** The consumer reads ahead of delivery, so the two differ by
  whatever is parked in the receive buffer. `position()` now returns the offset
  of the next record that will be handed to the application — the same value a
  commit writes — so `position()` and `commit()` can never disagree. The
  read-ahead value is available as the new `Consumer::fetch_position()`.

### Fixed

- **A `seek()` could move the consumer group's committed offset *backwards*.**
  `seek`, `seek_many`, `seek_to_beginning`, `seek_to_end`, `seek_to_timestamp`
  and the `auto.offset.reset` path left already-fetched records in the receive
  buffer. Because a commit is clamped down to the lowest still-buffered offset
  — correct, and what stops an undelivered record from being acknowledged — a
  stale buffered record dragged the commit back to *before* the seek. After
  `seek_to_end()` on a partition with buffered offset 100 and a new position of
  5 000, the next commit wrote **100**, re-delivering 4 900 records on the next
  rebalance or restart. Via `auto.offset.reset` the clamped offset could be one
  the log no longer holds, producing a reset → commit → `OFFSET_OUT_OF_RANGE`
  loop that never converged. Every reposition path now discards the affected
  partitions' buffered records.

- **`read_committed` consumers reported permanent phantom lag.**
  `last_stable_offset` was decoded from every Fetch response and never read.
  `lag()`, `current_lag()`, `is_caught_up()` and the `consumer_lag` /
  `consumer_lag_max` metrics all compared the position against the high
  watermark, so an open transaction on a partition kept a fully drained
  consumer reporting a backlog the size of that transaction — and
  `is_caught_up()` could never return `true`, breaking every "drain then
  proceed" pattern including `CompactedTopicConsumer::scan()`. Lag-based
  autoscalers wired to these metrics would scale out against an idle consumer.

- **`pause()` was bypassed by `recv()` and `batch_recv()`.** `poll()` withheld
  records for partitions paused since the fetch was issued; the buffer drain
  did not, so the same client gave two different answers to "does `pause()`
  stop delivery?" depending on which read API was used. Paused records are now
  withheld — and deliberately *kept* in the buffer rather than discarded, since
  the fetch position has already advanced past them.

- **A transactional commit could orphan a record into the next transaction.**
  `commit_transaction()` drained the accumulator *before* transitioning out of
  `InTransaction`. Since `send_record` admits a record whenever it observes
  `InTransaction`, a concurrent send in the window between the flush completing
  and the state changing was accepted — and its record was still buffered when
  `EndTxn` went out. It would either be rejected by the broker as
  `INVALID_TXN_STATE` or, once `begin_transaction()` had been called again,
  silently join the *next* transaction: a record the application was told had
  been committed could disappear when a later transaction aborted. The
  transition now happens first, mirroring `abort_transaction()`, which always
  did it in that order.

  Draining now also waits on the in-flight barrier before flushing. Emptying the
  batch queue is not enough on its own: a `send_record` that passed its state
  check moments earlier may still be running interceptors or encoders and has
  not reached the accumulator yet, so the flush would miss exactly the records
  closest to the transition. `abort_transaction()` had the same gap and gets the
  same fix, which is also what stops those callers' futures hanging after the
  transaction is torn down.

- **A commit could write the `EndTxn` marker while `send_offsets_to_transaction`
  was still on the wire.** That call is the join between the consumer's position
  and the producer's output — the whole point of consume-transform-produce is
  that the two commit atomically — but it never registered with the producer's
  in-flight barrier. A concurrent `commit_transaction()` therefore could not see
  it: the commit found the barrier idle, flushed, and sent `EndTxn` while the
  `TxnOffsetCommit` was still in flight, leaving the offsets **outside** the
  transaction. The output records stayed atomic with each other but not with the
  consumer's position, which is the one guarantee the API exists to provide.
  `send_offsets_to_transaction` now takes a barrier guard before reading the
  state, which makes the two orderings exhaustive: either the commit waits for
  it, or it started after the commit transitioned and is refused.

- **A commit marker could end a `read_committed` abort filter early.** The
  aborted-transaction filter deactivated a producer on **any** control batch,
  never reading the marker's type field (`0` = ABORT, `1` = COMMIT). Any
  sequence in which a commit marker for an aborted producer preceded that
  producer's abort marker would release the filter and surface aborted records
  to a `read_committed` consumer. The type field is now read; a control batch
  with a missing or malformed key leaves the filter engaged.

- **The HTTP `Host` header omitted the port and did not bracket IPv6
  literals.** A token endpoint on a non-default port —
  `https://idp.example.com:8443/oauth2/token` — was sent
  `Host: idp.example.com`, violating RFC 9110 §7.2. Name-based virtual
  hosting, nginx `server_name`, Envoy virtual hosts and ALB host-header rules
  all failed to match, and an OIDC token endpoint validating the request
  authority against its issuer rejected the token request. An IPv6 endpoint
  was sent `Host: ::1`, which is not a parseable authority. Affects the OIDC
  token provider (`oauth-oidc`), now the built-in HTTP client's only caller.

- **`assign()` leaked state for partitions it dropped.** Narrowing a manual
  assignment — `assign("t", vec![0, 1])` then `assign("t", vec![0])` — left
  partition 1's position, cached watermarks, paused flag and buffered records
  behind. The buffered records were the damaging part: commits are clamped to
  the lowest buffered offset, so a partition the caller had stopped consuming
  kept dragging back the commit for one it had not. A narrower `assign()` now
  revokes what it drops, exactly as a rebalance does.

- **`BackoffPolicy::calculate_backoff` jumped to `max_backoff` for a
  slow-growing multiplier.** It short-circuited whenever
  `multiplier > 1.0 && exponent >= 1024`, to avoid "evaluating `powi` with a
  large exponent". Both halves of that were wrong: `powi` is repeated squaring,
  so even `i32::MAX` costs ~31 multiplications, and for a multiplier just above
  1.0 the series is nowhere near the ceiling at attempt 1025 — with
  `multiplier = 1.0000001` a 100 ms initial backoff jumped straight to the
  full 10 s ceiling instead of the ~100.01 ms it had actually reached.

  The guard is removed rather than corrected: `.min(ceiling)` already carries
  every case it was covering. A growing multiplier overflows `powi` to `+inf`
  and `inf.min(ceiling)` is the ceiling; a shrinking one underflows to `0.0`
  and the existing floor lifts it back to `initial_backoff`; a non-finite one
  yields `NaN`, and `f64::min` returns the non-`NaN` operand. Mutation testing
  found it: negating the `||` changed nothing any test could observe.

- **A share-consumer `commit_sync()` or `close()` could strand
  acknowledgements.** `poll()` drains every entry out of `pending_acks` into a
  guard for the duration of its `ShareFetch`, so during that window the map is
  empty. A concurrent flush took nothing, reported success, and left the
  acknowledgements to be restored by the guard a moment later with nobody left
  to send them — so records the application had explicitly acknowledged were
  redelivered anyway.

  This is the documented shutdown sequence, not an exotic race: `wakeup()`
  followed by `close()`, where `wakeup()` does not wait for the poll it
  interrupts to unwind. Both flush paths now wait on an in-flight barrier
  first — the same fix as the transactional producer's, and the same barrier
  type, which moved to `crate::barrier` now that two subsystems use it.

### Changed

- **Lag counts records read ahead into the buffer.** `lag()`, `current_lag()`,
  `is_caught_up()` and the `lag` / `lag_max` metrics measure from the delivered
  position rather than the fetch position, because a record that has been
  fetched but not returned is still backlog from the application's point of
  view. All five, plus `position()` and `commit()`, are now derived from one
  boundary — the lowest offset still awaiting delivery.

- The built-in HTTP/1.1 client (`src/http.rs`) is compiled for `oauth-oidc`
  only. It stays because the OIDC token provider uses it — removing the registry
  client did not remove the need for an HTTP client, and claiming otherwise
  would have been the easy overstatement here.

### Performance

- **Fetch responses are read ahead into a prefetch buffer.** Each fetch decodes
  one delivery's worth (`max_poll_records`) plus the receive buffer's free
  capacity and parks the surplus, so the next `poll()` is served from memory
  with no Fetch on the wire. In steady state this halves Fetch round trips and
  takes network latency out of every other poll. Nothing is dropped and nothing
  is decoded twice; the commit is held behind whatever is still parked, so a
  crash cannot skip it.

- **Fetch decoding is now bounded by `max_poll_records`.** A response could
  carry up to `fetch_max_bytes` (50 MB by default) while a poll may return only
  `max_poll_records` (500). Every record in the response was fully
  materialised — `ConsumerRecord` allocated, key and value sliced, headers
  built, topic cloned — and the surplus was then dropped and re-decoded on the
  next poll. With 50 partitions of 1 KiB records that is roughly **100× the
  necessary decode work per poll**, all of it garbage, plus the allocator
  pressure of ~50 000 short-lived records. A poll-wide budget, shared across
  the concurrent per-broker fetches and claimed one CAS *per batch* rather than
  per record, now stops the decode at the delivery cap plus the buffer's free
  capacity — and the surplus is parked rather than discarded, so it is neither
  re-fetched nor re-decoded.

- **Partition fetch order is now a real round robin.** Both the broker's
  `fetch.max.bytes` accounting and the client's `max_poll_records` cap consume
  partitions in request order, so a fixed order starves the tail. The order
  previously came from `HashMap` iteration, which is unspecified — fairness was
  a property of the standard library's per-instance hash seed rather than of
  the code. Partitions are now sorted (making the order deterministic) and
  rotated by one position per poll, matching the Java client's
  `PartitionStates.moveToEnd`.

### Added

- **`KafkaDeadLetterQueue`** — the `DeadLetterQueue` implementation that routes
  dead letters back into a Kafka topic. It shipped as a trait with no
  implementation, so every user wrote the same twenty-five lines. The built-in
  version attaches `__krafka.dlq.original.topic` and
  `__krafka.dlq.exception.message`, drops the source partition index (the
  dead-letter topic has its own partition count), and counts what it routed and
  what it lost — `failures()` is the only signal that the safety net itself is
  failing, since the original error reaches the caller either way.
- **`krafka::prelude`** — the types needed to write a producer, consumer or
  admin client, as one glob import. `Result` is deliberately excluded: krafka's
  alias takes one type parameter, so a glob that shadowed
  `std::result::Result` would break every `Result<T, E>` in the importing
  module.
- **`krafka::interceptor::CommitOffsets`** — the map type `on_commit` receives.
  The trait signature previously leaked `ahash::AHashMap`, so an implementor had
  to add `ahash` to their own manifest just to name the parameter.
- **DLQ header constants** — `HEADER_ORIGINAL_TOPIC`,
  `HEADER_ORIGINAL_PARTITION`, `HEADER_ORIGINAL_OFFSET`,
  `HEADER_EXCEPTION_MESSAGE`, so the producer-side and consumer-side paths
  cannot drift from one wire contract.

- `Consumer::cached_high_watermark` — the partition's log-end offset regardless
  of isolation level, for callers that want the value `cached_end_offset` used
  to return under `read_committed`.
- `Consumer::cached_last_stable_offset` — the first offset belonging to an open
  transaction. The gap between it and the high watermark is the volume of
  in-flight transactional data.
- `Consumer::fetch_position` — the offset the next fetch starts from, for
  callers that want the read-ahead value rather than the delivered one.

### Testing

- **`just mutants`** — scoped mutation testing over the invariant-dense modules
  (sequence arithmetic, the in-flight barrier, varint codecs, fetch sessions).
  Deliberately not part of `ci`: 8 200 mutants across the crate is roughly
  45 CPU-hours, and the timing-based fake-broker tests turn many mutants into
  timeouts rather than failures.

  It found that **four separate corruptions of `is_newer_sequence` passed the
  whole test suite**. That function decides whether a broker acknowledgement
  moves `last_acked_sequence` forward, which feeds `can_reset_after_out_of_order`
  and `reset_sequence`. Every existing test used `candidate == 0`, `last == 0`,
  or values small enough that subtracting, adding and dividing all landed on the
  same side of the half-sequence-space threshold — so the assertions held for
  arithmetic that was wrong. Three new tests pin the forward branch, the wrap
  branch and the exact-half-space boundary, chosen so each mutation flips the
  answer rather than just an intermediate.

  It also caught a missing assertion: `take_reinit_request` resets the producer
  epoch alongside the ID, but `is_initialized()` only inspects the ID, so a
  stale epoch was invisible to the test.

  Running it over the rest of the scoped set found five more gaps, all in code
  that fails *quietly* when it is wrong — which is why nothing had noticed:

  - **`SessionKey::from_request` never tested a zero UUID.** A zero topic ID
    means "no topic ID" (Fetch v12 and below), not "the topic whose ID is
    zero". Three separate corruptions of that guard survived; any of them would
    have collapsed every pre-v13 topic onto the single key `Uuid([0; 16])`, so
    one topic's partition state would overwrite another's and the incremental
    diff would describe the wrong topic.
  - **`update_from_response` stored the UUID under the same rule, also
    untested.** It is what `FetchForgottenTopic` entries carry, so a zero UUID
    stored as real would tell the broker to forget topic `0`.
  - **`next_epoch` could have returned a constant.** The fetch-session epoch is
    how the broker detects a desynchronised session; a constant one draws
    `INVALID_FETCH_SESSION_EPOCH`, the client resets, and every fetch silently
    degrades to a full one — KIP-227's entire benefit lost with no error
    surfaced.
  - **`InFlightBarrier::is_closing` and its `Debug` impl** were both
    unasserted. The barrier is what three shutdown paths block on, so its
    `Debug` output is the first thing read when one appears to hang.
  - **The UUID version/variant test was a coin flip.** It asserted the nibbles
    of one random UUID, so a corrupted variant mask (`& 0x3F` → `| 0x3F`, which
    leaves bit 6 random) passed half the time. The bit-stamping is now a
    separate function checked against all 256 input bytes.

  Not every surviving mutant is a defect. Three of them were provably
  *equivalent* — `base + jitter` vs `base - jitter` over a symmetric jitter
  range, and two `|` → `^` swaps on bits the preceding mask had already
  cleared, identical for all 256 inputs. Those are left alone deliberately;
  mutation score is a diagnostic, not a target.

### Documentation

- **`just docs-test` now exists and runs in CI.** `xtask/doc_api.py` had
  documented it as the stronger guarantee for two releases; the recipe was never
  written. It compiles every snippet marked ```` ```rust,compile ```` against
  the real crate. 192 of 321 Rust blocks across the README and the guides are
  now compile-checked; the rest are deliberate fragments naming
  reader-supplied helpers.
- **It immediately found broken snippets in the first two pages anyone reads.**
  The README and Getting Started admin examples chained `.with_config()` onto
  `NewTopic::new()`, which returns a `Result` because it validates the topic
  name; the Getting Started consumer example passed `&Option<Bytes>` to
  `String::from_utf8_lossy`. Neither compiled.
- The documented `ConsumerInterceptor::on_commit` implementation used
  `std::collections::HashMap` where the trait takes an `ahash::AHashMap` — a
  different type, so it never compiled either.
- The documented `DeadLetterQueue` implementation never compiled. `Debug` is a
  supertrait of `DeadLetterQueue` and the natural implementation owns a
  `Producer`, which did not implement `Debug` — so the example in the error
  guide, and any code copied from it, failed to build. `Producer` now
  implements `Debug` (hand-written, excluding credential-bearing config), and
  the pattern is kept honest by a compiled doctest on the trait itself.
- New **Cookbook** guide: task-oriented recipes for exactly-once
  consume-transform-produce, at-least-once commits, backpressure, replay from a
  timestamp, compacted-topic tables, dead-letter routing, shared connection
  pools, TLS rotation, Prometheus export and testing without Docker.
- The README module table listed 6 of the crate's 16 public modules; it now
  lists all of them and marks the three `#[doc(hidden)]` ones as unstable.
- `ProducerStateStore` had no coverage outside its rustdoc despite being a
  public trait with a builder setter; documented under Producer.
- Corrected the `lag()` snippet in the consumer guide, which iterated the
  `LagResult` as if it were a map, and the async-commit section, which awaited
  `commit_async()` inline and so never showed what the handle is for.
- Documented read-ahead and partition-fetch fairness in the performance guide.
- The `dlq` module's own examples were wrong in two ways: one passed a
  `KrafkaError` where `send` takes a `String`, and the header table named raw
  strings rather than the constants that define them.

## [0.16.0]

### Breaking

- `AwsMskIamCredentials::with_session_token` is a builder method rather than a
  four-argument constructor:
  `AwsMskIamCredentials::new(id, secret, region).with_session_token(token)`.
  The old form fails to compile rather than silently changing meaning.

### Fixed

- **`compression_level` was dropped on the batching path.** It applied only at
  `linger = 0`, so the throughput-tuned configuration — and every
  `TransactionalProducer`, which always batches — encoded at the codec default.
- **`dead_letter_queue` was direct-send only.** Configuring a DLQ alongside any
  batching silently disabled it.
- **`close()` tore down a *shared* connection pool.** A client built with
  `.with_client(..)` called `close_all()` unconditionally, killing every
  sibling client's connections. Clients now report `owns_pool()` and leave a
  borrowed pool to its `KrafkaClient`.
- `SecureConnectionConfigBuilder::tls()` lost its TLS configuration when called
  before a SASL setter; ordering no longer matters.

### Added

- `AuthConfig::with_tls(TlsConfig)` — every SASL mechanism composes with TLS
  through one method. `SASL_SSL` + SCRAM, the default secured listener on most
  managed Kafka offerings, was previously unreachable from outside the crate.
  `sasl_scram_sha256_ssl` / `sasl_scram_sha512_ssl` added for symmetry;
  `AuthConfig::from_env` gained `KAFKA_SSL_*` material plus the `OAUTHBEARER`
  and `AWS_MSK_IAM` mechanisms.
- `AwsMskIamCredentials::with_region` and `from_env_with_region`.
- `TransactionalProducerBuilder` reaches parity with `ProducerBuilder`:
  `build_config()`, `compression_level`, `topic_compression`,
  `delivery_timeout`, `dead_letter_queue`, `interceptor` / `add_interceptor`,
  `state_store`, `with_client`, the metadata cache TTLs and
  `sasl_oauthbearer_provider`. `acks` and `idempotent` stay excluded because
  transactions fix both.
- `TransactionalProducer::flush()`.
- `ShareConsumerBuilder::with_client`.
- OAUTHBEARER token-lifecycle metrics on `ConnectionMetrics`:
  `oauth_token_fetches`, `oauth_token_fetch_failures`,
  `oauth_token_fetch_latency`, `oauth_token_expiry_epoch_ms`, plus a `WARN` on
  every failed fetch. A misconfigured `token_endpoint` is no longer
  indistinguishable from an unreachable broker.
- The in-process fake broker serves the full transaction protocol — KIP-360
  fencing, commit/abort control batches, `read_committed` isolation, TV1 and
  KIP-890 TV2. Exactly-once is testable without Docker.

## [0.15.0]

### Added

- Transactional producer and consumer test coverage for KIP-98, KIP-360,
  KIP-447 and KIP-890.
- Additional CI checks for code quality and documentation consistency.

## [0.14.0]

### Changed

- Improved `Metadata` and `ConsumerGroupHeartbeat` request handling.

## [0.13.0]

### Breaking

- Correctness overhaul across the protocol layer; legacy encode/decode paths
  below the Kafka 3.9 floor were removed.

### Added

- KIP-320 (truncation detection), KIP-447 (zombie fencing), KIP-890
  (transaction version 2) and KIP-951 (leader hints) support.
- The in-process test broker (`test-broker` feature).

## [0.12.0]

### Changed

- Optimised topic-metadata retrieval.
- Improved debug output for AWS IAM credentials.
- CI gained feature-specific checks for the `rustls-aws-lc-rs` and `ring`
  backends.

## [0.11.0]

### Changed

- Improved metadata refresh handling; the in-flight request ceiling is bounded.
- Per-topic metrics error handling and batch recording.

## [0.10.0]

### Changed

- Dual-licensed MIT OR Apache-2.0.
- Removed the deprecated `ring` dependency path; improved the duration-clamping
  warning.

### Added

- `established_broker_ids`; improved backoff jitter handling.
- `InFlightBarrier` supports concurrent flush and close.

## [0.9.x and earlier]

Initial development: wire protocol, producer, consumer, admin client,
authentication (SASL PLAIN / SCRAM / OAUTHBEARER / AWS MSK IAM), TLS,
compression codecs, schema registry integration and the metrics layer.

[Unreleased]: https://github.com/hupe1980/krafka/compare/v0.45.0...HEAD
[0.45.0]: https://github.com/hupe1980/krafka/compare/v0.44.0...v0.45.0
[0.44.0]: https://github.com/hupe1980/krafka/compare/v0.43.1...v0.44.0
[0.43.1]: https://github.com/hupe1980/krafka/compare/v0.43.0...v0.43.1
[0.43.0]: https://github.com/hupe1980/krafka/compare/v0.42.0...v0.43.0
[0.42.0]: https://github.com/hupe1980/krafka/compare/v0.41.0...v0.42.0
[0.41.0]: https://github.com/hupe1980/krafka/compare/v0.40.0...v0.41.0
[0.40.0]: https://github.com/hupe1980/krafka/compare/v0.39.0...v0.40.0
[0.39.0]: https://github.com/hupe1980/krafka/compare/v0.38.0...v0.39.0
[0.38.0]: https://github.com/hupe1980/krafka/compare/v0.37.1...v0.38.0
[0.37.1]: https://github.com/hupe1980/krafka/compare/v0.37.0...v0.37.1
[0.37.0]: https://github.com/hupe1980/krafka/compare/v0.36.0...v0.37.0
[0.36.0]: https://github.com/hupe1980/krafka/compare/v0.35.0...v0.36.0
[0.35.0]: https://github.com/hupe1980/krafka/compare/v0.34.1...v0.35.0
[0.34.1]: https://github.com/hupe1980/krafka/compare/v0.34.0...v0.34.1
[0.34.0]: https://github.com/hupe1980/krafka/compare/v0.33.1...v0.34.0
[0.33.1]: https://github.com/hupe1980/krafka/compare/v0.33.0...v0.33.1
[0.33.0]: https://github.com/hupe1980/krafka/compare/v0.32.1...v0.33.0
[0.32.1]: https://github.com/hupe1980/krafka/compare/v0.32.0...v0.32.1
[0.32.0]: https://github.com/hupe1980/krafka/compare/v0.31.1...v0.32.0
[0.31.1]: https://github.com/hupe1980/krafka/compare/v0.31.0...v0.31.1
[0.31.0]: https://github.com/hupe1980/krafka/compare/v0.30.0...v0.31.0
[0.30.0]: https://github.com/hupe1980/krafka/compare/v0.29.0...v0.30.0
[0.29.0]: https://github.com/hupe1980/krafka/compare/v0.28.2...v0.29.0
[0.28.2]: https://github.com/hupe1980/krafka/compare/v0.28.1...v0.28.2
[0.28.1]: https://github.com/hupe1980/krafka/compare/v0.28.0...v0.28.1
[0.28.0]: https://github.com/hupe1980/krafka/compare/v0.27.1...v0.28.0
[0.27.1]: https://github.com/hupe1980/krafka/compare/v0.27.0...v0.27.1
[0.27.0]: https://github.com/hupe1980/krafka/compare/v0.26.0...v0.27.0
[0.26.0]: https://github.com/hupe1980/krafka/compare/v0.25.0...v0.26.0
[0.25.0]: https://github.com/hupe1980/krafka/compare/v0.24.0...v0.25.0
[0.24.0]: https://github.com/hupe1980/krafka/compare/v0.23.0...v0.24.0
[0.23.0]: https://github.com/hupe1980/krafka/compare/v0.22.0...v0.23.0
[0.22.0]: https://github.com/hupe1980/krafka/compare/v0.21.0...v0.22.0
[0.21.0]: https://github.com/hupe1980/krafka/compare/v0.20.0...v0.21.0
[0.20.0]: https://github.com/hupe1980/krafka/compare/v0.19.1...v0.20.0
[0.19.1]: https://github.com/hupe1980/krafka/compare/v0.19.0...v0.19.1
[0.19.0]: https://github.com/hupe1980/krafka/compare/v0.18.0...v0.19.0
[0.18.0]: https://github.com/hupe1980/krafka/compare/v0.17.0...v0.18.0
[0.17.0]: https://github.com/hupe1980/krafka/compare/v0.16.0...v0.17.0
[0.16.0]: https://github.com/hupe1980/krafka/compare/v0.15.0...v0.16.0
[0.15.0]: https://github.com/hupe1980/krafka/compare/v0.14.0...v0.15.0
[0.14.0]: https://github.com/hupe1980/krafka/compare/v0.13.0...v0.14.0
[0.13.0]: https://github.com/hupe1980/krafka/compare/v0.12.0...v0.13.0
[0.12.0]: https://github.com/hupe1980/krafka/compare/v0.11.0...v0.12.0
[0.11.0]: https://github.com/hupe1980/krafka/compare/v0.10.0...v0.11.0
[0.10.0]: https://github.com/hupe1980/krafka/compare/v0.9.2...v0.10.0

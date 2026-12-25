+++
title = "Upgrading to 0.42"
description = "Upgrade krafka release by release: Python config checks, typed authorized operations, admin lookups that never create Kafka topics and replaced Rust APIs."
weight = 22

[extra]
slug_id = "upgrading"
seo_title = "Upgrade krafka: Breaking Changes by Release"
+++

## From 0.41

No code changes. Three behaviours differ:

- An empty or over-255-byte SOCKS5 proxy username or password fails as
  `KrafkaError::Config` before connecting.
- Keyless records avoid partitions with an unresolved batch. For a spread that
  ignores load, set `partitioner(RoundRobinPartitioner::new())`.
- Errors and logs escape control characters in topic names and broker text.

## From 0.40

### Python constructors check settings that must agree

`krafka.Producer`, `krafka.TransactionalProducer` and `krafka.Consumer` raise
`ConfigError` for conflicting settings, such as a `batch.size` above
`buffer.memory`, when constructed instead of in `start()`. Rust builders run the
same checks with `validate()`; see [Validation](@/docs/configuration.md#validation).

## From 0.39

### Authorized operations are a typed set

Every describe returns `authorized_operations: Option<AclOperations>` instead of
a raw `i32`, and only when `include_authorized_operations(true)` is set.
`describe_topics` gains that option, on DescribeTopicPartitions and Metadata.

```rust,compile
use krafka::admin::{AclOperation, DescribeTopicsOptions};

let options = DescribeTopicsOptions::default().include_authorized_operations(true);
let writable = admin
    .describe_topic("orders", options)
    .await?
    .authorized_operations
    .is_some_and(|ops| ops.contains(AclOperation::Write));
```

## From 0.38

### Admin lookups never create topics

`describe_topics` and the leader lookups behind partition operations never
create a topic, whatever `allow_auto_create_topics` says. Create topics
explicitly:

```rust,compile
use krafka::admin::{CreateTopicsOptions, NewTopic};

admin
    .create_topics([NewTopic::new("orders", 3, 1)?], CreateTopicsOptions::default())
    .await?;
```

Check one topic with `admin.describe_topic("orders", Default::default())`.
A broker without Metadata v4+ fails with `is_unsupported_version()`. Every
supported broker has it.

## From 0.37

### Choose the metadata you need

A new connection starts with an empty topic cache. Listing names leaves
unrelated partitions out of the cache.

| Goal | Rust API |
| --- | --- |
| List topic names | `kafka.admin().list_topics(Default::default()).await?` |
| Get partition routes | `consumer.fetch_metadata(Some("orders")).await?` |
| Inspect the shared cache | `consumer.fetch_metadata(None).await?` |

## From 0.36

### Identity-provider outages are retriable

An OIDC token endpoint, STS or AWS metadata service that cannot be reached,
times out or answers 408, 429 or 5xx is `KrafkaError::Network` or
`KrafkaError::Timeout`, not `Auth` or `Config`. Refused credentials are still
`Auth`. Code that matched `Auth` to detect an outage should ask the predicates
instead:

```rust,compile
let result = kafka.producer().build().await;
match result {
    Err(e) if e.is_retriable() => { /* the identity provider or a broker is down: retry later */ }
    Err(e) if e.is_fatal() => { /* refused credential or certificate: fix the configuration */ }
    other => { let _ = other?; }
}
```

- The `error.type` span attribute for these failures is `network` or
  `timeout`.
- `OidcTokenProviderBuilder::build()` rejects a token endpoint URL without a
  host, with an invalid port or with user info, instead of the first fetch.

## From 0.35

### Consumer group protocol

A consumer with a group defaults to `GroupProtocol::Auto`: the KIP-848
consumer protocol where the group coordinator serves it (Kafka 4.0+ with
`group.version` 1), classic otherwise. On 3.9 nothing changes. On 4.x a
running classic group converts online as its members restart, and back if
you roll back. To keep the classic protocol everywhere:

```rust,compile
use krafka::consumer::GroupProtocol;

let consumer = kafka
    .consumer("my-group")
    .group_protocol(GroupProtocol::Classic)
    .build()
    .await?;
```

- Exhaustive matches on `GroupProtocol` need an `Auto` arm.
- `Consumer::group_protocol()` reports the protocol in use.
- `group_remote_assignor` is ignored when `Auto` chooses classic.
- The property `group.protocol` takes `classic`, `consumer` or `auto`.

### Consumer and share-consumer sizes

Size settings take `usize`. Zero is rejected where it would stall the client;
a byte size above `i32::MAX` is a `KrafkaError::Config` at `build()`.

| 0.35 | 0.36 |
|---|---|
| `max_poll_records(-1)` | `max_poll_records(usize::MAX)` |
| `max_buffered_records(0)` | `max_buffered_records(None)` |
| `max_buffered_records(500)` | `max_buffered_records(Some(500))` |
| `fetch_min_bytes`, `fetch_max_bytes`, `max_partition_fetch_bytes`, `topic_fetch_max_bytes` with `i32` | the same with `usize` |
| share consumer `max_poll_records`, `batch_size`, `fetch_min_bytes`, `fetch_max_bytes` with `i32` | the same with `usize` |

```rust,compile
let consumer = kafka
    .consumer("orders")
    .max_poll_records(usize::MAX)
    .max_buffered_records(None)
    .fetch_max_bytes(64 * 1024 * 1024)
    .build()
    .await?;
```

### Security from the environment

| 0.35 | 0.36 |
|---|---|
| `Kafka::builder(..).security(AuthConfig::from_env()?)` | `Kafka::builder_from_env()?`, other setters unchanged |
| `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_*`, `KAFKA_SSL_*` | the same names, read as Kafka properties (`KAFKA_SASL_USERNAME` is `sasl.username`) |
| `KAFKA_SASL_OAUTHBEARER_TOKEN` | `KAFKA_SASL_OAUTHBEARER_TOKEN_ENDPOINT_URL`, `_CLIENT_ID`, `_CLIENT_SECRET`, or `AuthConfig::sasl_oauthbearer` |
| `KAFKA_SSL_SNI_HOSTNAME` | `TlsConfig::with_sni_hostname` |

`builder_from_env()` also reads every other `KAFKA_<KEY>` that names a
supported property.

### Typed producer and serdes

`TypedProducer` sends through a record builder, which also sets headers,
partition and timestamp:

| 0.35 | 0.36 |
|---|---|
| `typed.send("t", &k, &v).await?` | `typed.record("t").key(&k).value(&v).send().await?` |
| `typed.enqueue("t", &k, &v).await?` | `typed.record("t").key(&k).value(&v).enqueue().await?` |
| `serdes::BytesSerializer` | `serdes::Raw` (also decodes) |
| `serdes::StringSerializer` | `serdes::Utf8` (also decodes) |

`ConsumerStream` has an item type parameter, `ConsumerStream<'a, T = ConsumerRecord>`;
code that names the type without it still compiles.

### Record headers

`Headers` is a type rather than `Vec<(String, Option<Bytes>)>`; consumed keys
point into the fetched bytes.

| 0.35 | 0.36 |
|---|---|
| `headers.push(("k".to_string(), Some(v)))` | `headers.append("k", Some(v))` |
| `for (k, v) in &headers` (`&String`, `&Option<Bytes>`) | `for (k, v) in &headers` (`&str`, `Option<&Bytes>`) |
| `headers[i]`, `headers.iter().find(..)` | `headers.get(k)`, `get_str(k)`, `get_all(k)`, `iter()` |
| `record.header(k)`, `header_str(k)` | `record.headers.get(k)`, `get_str(k)` |
| `record.headers_by_key(k)` | `record.headers.get_all(k)` |
| `let h: Headers = vec![..]` | `Headers::from(vec![..])` or `.collect()` |

- `get` and `get_str` return the **last** header with the key (Java's
  `lastHeader`); `record.header` returned the first. `append` keeps repeated keys.
- `Record::header` and `null_header` take a `&'static str` or `String` key;
  pass `key.to_owned()` for a borrowed one.
- The [`headers` example](https://github.com/hupe1980/krafka/blob/main/examples/headers.rs)
  runs the whole round trip.

### Admin: `create_topics`

`create_topics` returns `Result<CreatedTopic>` per topic (ID, partition count,
replication factor, effective configs). Match `Ok(_)` where code matched `Ok(())`.

### Latency metrics

| 0.35 | 0.36 |
|---|---|
| `krafka_*_seconds` is a Prometheus summary | a histogram (`_bucket{le}`, `_sum`, `_count`); `_sum` and `_count` keep their names |
| `_max_seconds`: lifetime maximum | maximum of the last 30–60 s (also KIP-714 `.max`); lifetime maximum in `Latency::max` |
| `polls`, `empty_polls`, poll latency and the `poll` span count every `recv` | they count `poll` and the `recv` calls that run the full poll path |

Recording rules that expect `# TYPE … summary` need the new type.

### Testing, OIDC and error text

| 0.35 | 0.36 |
|---|---|
| `FakeBroker::clear_hooks` | `clear_faults` |
| `on`, `on_once`, `on_times` return `()` | return a `FaultHandle` that counts hits |
| `form_parameter("assertion", ..)` | `ClientCredentials::assertion` (the form key is rejected) |
| missing-region error text | "no AWS region: set AWS_REGION or a region in the AWS profile" |

## From 0.34

| 0.34 | 0.35 |
|---|---|
| exhaustive match on `ClientCredentials` | add `ClientCredentials::SecretPost` |
| form secret via `.form_parameter("client_secret", ..)` | `.credentials(ClientCredentials::secret_post(secret)).client_id(id)` |
| `.form_parameter()` with `grant_type`, `client_id`, `client_secret`, `client_assertion`, `client_assertion_type` or `scope` | `.credentials()`, `.client_id()`, `.scope()`; the provider sets grant and assertion types |
| MSK IAM region from the environment at build time | resolved on first connection: set `AWS_REGION` or a profile; cross-region clusters keep `aws_msk_iam_default_chain(region)` |
| MSK credentials fetched per connection | reused until one minute before expiry (five minutes without one); use [a custom provider](@/docs/authentication.md#aws-msk-iam-authentication) to fetch per dial |

`ClientCredentials::secret(id, secret)` stays HTTP Basic. Custom token
providers must return valid, unexpired tokens.

For earlier versions, start with the [0.34 migration guide](https://github.com/hupe1980/krafka/blob/v0.34.1/site/content/docs/upgrading.md).

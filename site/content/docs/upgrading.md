+++
title = "Upgrading to 0.36"
description = "Upgrade from krafka 0.35 to 0.36: automatic group protocol, unsigned consumer sizes, typed record builder, latency histograms, Kafka property names."
weight = 22

[extra]
slug_id = "upgrading"
+++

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

`group_remote_assignor` is accepted with the default and ignored when the
coordinator serves only classic. Exhaustive matches on `GroupProtocol` need
an `Auto` arm. `Consumer::group_protocol()` reports the protocol in use. The
property `group.protocol` takes `classic`, `consumer` or `auto`.

### Consumer and share-consumer sizes

Size settings take `usize`, like the producer's. Zero is rejected where it
would stall the client, and a byte size above `i32::MAX` is a build-time
`KrafkaError::Config` instead of a negative number on the wire.

| Before | Now |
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

`AuthConfig::from_env` is gone. `Kafka::builder_from_env()` reads the same
`KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_*` and `KAFKA_SSL_*` variables as
Kafka properties (`KAFKA_SASL_USERNAME` is `sasl.username`), and every other
`KAFKA_<KEY>` that names a supported property. `KAFKA_SASL_OAUTHBEARER_TOKEN`
and `KAFKA_SSL_SNI_HOSTNAME` are no longer read: use the OIDC keys
(`KAFKA_SASL_OAUTHBEARER_TOKEN_ENDPOINT_URL`, `KAFKA_SASL_OAUTHBEARER_CLIENT_ID`,
`KAFKA_SASL_OAUTHBEARER_CLIENT_SECRET`), or `AuthConfig::sasl_oauthbearer` and
`TlsConfig::with_sni_hostname` in code. Where code called
`.security(AuthConfig::from_env()?)`, start from `Kafka::builder_from_env()?`
and keep the other setters.

### Typed producer and serdes

`TypedProducer::send(topic, key, value)` and `enqueue(topic, key, value)`
are a record builder, which also sets headers, partition and timestamp:

| Before | Now |
|---|---|
| `typed.send("t", &k, &v).await?` | `typed.record("t").key(&k).value(&v).send().await?` |
| `typed.enqueue("t", &k, &v).await?` | `typed.record("t").key(&k).value(&v).enqueue().await?` |
| `serdes::BytesSerializer` | `serdes::Raw` (also decodes) |
| `serdes::StringSerializer` | `serdes::Utf8` (also decodes) |

`ConsumerStream` has an item type parameter, `ConsumerStream<'a, T = ConsumerRecord>`;
code that names the type without it still compiles.

### Record headers

`Headers` is a type rather than `Vec<(String, Option<Bytes>)>`. Consumed
header keys point into the fetched bytes instead of being copied.

| Before | Now |
|---|---|
| `headers.push(("k".to_string(), Some(v)))` | `headers.append("k", Some(v))` |
| `for (k, v) in &headers` (`&String`, `&Option<Bytes>`) | `for (k, v) in &headers` (`&str`, `Option<&Bytes>`) |
| `headers[i]`, `headers.iter().find(..)` | `headers.get(k)`, `get_str(k)`, `get_all(k)`, `iter()` |
| `record.header(k)`, `header_str(k)` | `record.headers.get(k)`, `get_str(k)` |
| `record.headers_by_key(k)` | `record.headers.get_all(k)` |
| `let h: Headers = vec![..]` | `Headers::from(vec![..])` or `.collect()` |

`get` and `get_str` return the last header with the key, as Java's
`lastHeader` does; `record.header` returned the first. `append` keeps repeated keys.
`Record::header` and `null_header` take a `&'static str` or a `String` key,
without copying it; pass `key.to_owned()` for a borrowed one. The
[`headers` example](https://github.com/hupe1980/krafka/blob/main/examples/headers.rs)
runs the whole round trip.

The `polls` counter, `empty_polls`, the poll latency and the `poll` span
count `poll` calls and the `recv` calls that run the full poll path. A
`recv` that returns an already fetched record counts as a poll for
`max_poll_interval` but adds none of them.

### Admin: `create_topics`

`create_topics` returns a `Result<CreatedTopic>` per topic, with the topic ID,
partition count, replication factor and effective configs. Match `Ok(_)`
where code matched `Ok(())`.

### Latency metrics

Every `krafka_*_seconds` latency renders as a Prometheus histogram
(`_bucket{le}`, `_sum`, `_count`) instead of a summary. The `_sum` and
`_count` series keep their names, so mean-latency queries are unchanged; a
scraper or recording rule that expects `# TYPE … summary` needs the new type.
`_max_seconds` is the largest sample of the last 30 to 60 seconds, not of the
client's life; the lifetime maximum stays in `Latency::max`. KIP-714 pushes
the same recent maximum as `.max`.

### Testing

`FakeBroker::clear_hooks` is `clear_faults`. `on`, `on_once` and `on_times`
return a `FaultHandle` that counts hits; drop the value where it is not needed.

### Error messages

A missing AWS region reads "no AWS region: set AWS_REGION or a region in the
AWS profile". `OidcTokenProviderBuilder::form_parameter` rejects `assertion`:
use `ClientCredentials::assertion`. Code that matched on the old text needs
the new one.

## From 0.34

Run `cargo add krafka@0.35` and keep the features your service uses.

### OIDC client credentials

Handle `ClientCredentials::SecretPost` in exhaustive matches. Use
`.credentials(ClientCredentials::secret_post(secret)).client_id(id)` for
form authentication. Keep `ClientCredentials::secret(id, secret)` for HTTP Basic.

Remove `grant_type`, `client_id`, `client_secret`, `client_assertion`,
`client_assertion_type` and `scope` from `.form_parameter()` calls. Use
`.credentials()`, `.client_id()` and `.scope()` instead. The provider sets
the grant and assertion types. Custom providers must return valid, unexpired tokens.

### Amazon MSK IAM

With `aws-msk`, environment configuration resolves the region on first
connection. Set `AWS_REGION` or configure a profile. For a cross-region
cluster, keep `AuthConfig::aws_msk_iam_default_chain(region)`.

Connections reuse credentials until one minute before expiry, or for five
minutes without an expiry. If credentials must be fetched on every dial,
use [a custom provider](@/docs/authentication.md#aws-msk-iam-authentication).

For earlier versions, start with the [0.34 migration guide](https://github.com/hupe1980/krafka/blob/v0.34.1/site/content/docs/upgrading.md).

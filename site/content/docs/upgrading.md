+++
title = "Upgrading to 0.36"
description = "Upgrade a Rust Kafka application from krafka 0.35 to 0.36: unsigned consumer sizes and configuration by Kafka property name."
weight = 22

[extra]
slug_id = "upgrading"
+++

## From 0.35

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

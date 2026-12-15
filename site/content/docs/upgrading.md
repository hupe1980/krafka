+++
title = "Upgrading to 0.34"
description = "Migrate a Rust Kafka service to krafka 0.34. Update decoder errors, MSK credentials, bootstrap deadlines and OpenTelemetry dashboards."
weight = 22

[extra]
slug_id = "upgrading"
+++

## From 0.33

Use Rust 1.95 or later and Kafka 3.9 or later. Run `cargo add krafka@0.34`
and keep the features your service uses.

### Preserve decoder errors

Pass the original error to `record_deserialization`. Match
`RecordDeserialization { source, .. }` in place of the old `message` field.
A retriable schema lookup can now be distinguished from malformed data.

```rust,compile
use krafka::KrafkaError;

let source = KrafkaError::timeout("schema lookup");
let error = KrafkaError::record_deserialization("orders", 0, 42, "value", source);
assert!(error.is_retriable());
```

### Store broker error codes

Use the wire code when persisting a Kafka error. Codes 134–136 now have
named variants, so matching only `Unknown(_)` misses them. The Rust
discriminant of `Unknown` changed.

```rust,compile
use krafka::error::ErrorCode;

let error = ErrorCode::from_i16(134);
assert_eq!(error, ErrorCode::GroupDeletionFailed);
assert_eq!(error.to_i16(), 134);
```

### Check authentication and timeouts

With `aws-msk`, environment configuration resolves credentials at connection
time. For rotating roles, use `AuthConfig::aws_msk_iam_default_chain(region)`.
For a fixed environment snapshot, construct credentials explicitly.

```rust,compile
use krafka::auth::{AuthConfig, AwsMskIamCredentials};

let credentials = AwsMskIamCredentials::from_env()?;
let auth = AuthConfig::aws_msk_iam_with_credentials(credentials);
```

The initial metadata request and connection attempts share one
`request_timeout` across bootstrap servers. Size it for discovery and
keep `connect_timeout` within it.

### Update tracing queries

| Previous span attribute | Replacement |
|---|---|
| `messaging.system` | `messaging.system.name` |
| `messaging.kafka.offset` | `kafka.offset` |
| `messaging.kafka.message.tombstone` | `kafka.message.tombstone` |

For older releases, use the [versioned migration notes](https://github.com/hupe1980/krafka/blob/v0.33.1/site/content/docs/upgrading.md)
and [changelog](https://github.com/hupe1980/krafka/blob/main/CHANGELOG.md).

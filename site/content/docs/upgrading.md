+++
title = "Upgrading to 0.35"
description = "Upgrade a Rust Kafka application from krafka 0.34 to 0.35. Configure OIDC client authentication, AWS region discovery and credential renewal."
weight = 22

[extra]
slug_id = "upgrading"
+++

## From 0.35

### Consumer group protocol

A consumer with a group now defaults to `GroupProtocol::Auto`: the KIP-848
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
an `Auto` arm. `Consumer::group_protocol()` reports the protocol in use.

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

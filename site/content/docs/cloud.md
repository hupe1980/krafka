+++
title = "Cloud Platforms"
description = "Connect a Rust Kafka client to Amazon MSK, Azure Event Hubs, Google Managed Kafka or Confluent Cloud with TLS, IAM, OAuth or SCRAM."
weight = 75

[extra]
slug_id = "cloud"
+++

Use the bootstrap address and credentials from your service console.
All recipes use TLS. Check the linked provider limits for your tier before
deploying. For credential refresh
and certificate settings, see [Authentication](@/docs/authentication.md).

| Service | Mechanism | Port | krafka feature |
|---|---|---|---|
| Azure Event Hubs | PLAIN (connection string) or OAUTHBEARER (Entra ID) | 9093 | `oauth-oidc` for Entra ID |
| Google Cloud Managed Service for Apache Kafka | OAUTHBEARER or PLAIN | 9092 | none |
| Amazon MSK provisioned | AWS_MSK_IAM or SCRAM-SHA-512 | 9098 (IAM), 9096 (SCRAM) | `aws-msk` for the SDK credential chain |
| Amazon MSK Serverless | AWS_MSK_IAM | from the console | `aws-msk` for the SDK credential chain |
| Confluent Cloud | PLAIN (API key) or OAUTHBEARER | 9092 | `oauth-oidc` for the built-in token provider |

## Diagnosing a rejected request

| Signal | What to check first |
|---|---|
| `is_unsupported_version()` | Check whether the endpoint and service tier expose the requested API. Use classic group management when a newer group protocol is unavailable and classic semantics are suitable. |
| `is_authentication_error()` | Check the listener, TLS trust, SASL mechanism, credential source and expiry. |
| `is_authorization_error()` | Verify grants for the authenticated principal on the named topic, group, transactional ID or cluster. |
| Timeout or lost connection | Check DNS, routing, network policy and broker logs before drawing a conclusion about feature support. |

Preserve required durability and isolation. A classic consumer cannot replace
share acknowledgement semantics. If the service enforces a client ID policy,
configure its approved value on the [Kafka handle](@/docs/configuration.md#choosing-a-client-id).
Confirm the ID in the service's group description or logs. Changing the ID
cannot grant permissions.

## Azure Event Hubs

Source: [Apache Kafka protocol support in Azure Event Hubs](https://learn.microsoft.com/en-us/azure/event-hubs/azure-event-hubs-apache-kafka-overview)
and the [Event Hubs OAuth sample](https://github.com/Azure/azure-event-hubs-for-kafka/tree/master/tutorials/oauth/python).

The Kafka endpoint is `<namespace>.servicebus.windows.net:9093`, over
`SASL_SSL`. Choose Standard, Premium or Dedicated for Kafka access.

Check these tier limits before connecting.

- **Compression**: only `gzip`, and only on Premium and Dedicated. krafka's
  default (`Compression::None`) works on every tier; `Compression::Gzip` needs
  Premium or Dedicated; Snappy, LZ4 and Zstd are not accepted.
- **Transactions** are in public preview on Premium and Dedicated only. The
  idempotent producer (krafka's default) is supported.

### Shared access signature (PLAIN)

The username is the literal string `$ConnectionString`; the password is the
namespace connection string.

```rust,compile
use krafka::Kafka;
use krafka::auth::{AuthConfig, TlsConfig};

let connection_string = std::env::var("EVENTHUBS_CONNECTION_STRING")
    .expect("EVENTHUBS_CONNECTION_STRING required");

let kafka = Kafka::builder("my-namespace.servicebus.windows.net:9093")
    .security(AuthConfig::sasl_plain("$ConnectionString", connection_string).with_tls(TlsConfig::new()))
    .connect()
    .await?;
```

### Microsoft Entra ID (OAUTHBEARER)

The built-in OIDC provider (`oauth-oidc` feature) runs the `client_credentials`
grant against the tenant's token endpoint. The scope is the namespace's
`.default` scope; the application needs an Event Hubs data role on the
namespace.

```rust,compile
use krafka::Kafka;
use krafka::auth::oidc::{ClientCredentials, OidcTokenProvider};
use krafka::auth::{AuthConfig, TlsConfig};

let tenant_id = "00000000-0000-0000-0000-000000000000";
let client_id = std::env::var("AZURE_CLIENT_ID").expect("AZURE_CLIENT_ID required");
let client_secret = std::env::var("AZURE_CLIENT_SECRET").expect("AZURE_CLIENT_SECRET required");

let provider = OidcTokenProvider::builder(format!(
    "https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token"
))
.credentials(ClientCredentials::secret(client_id, client_secret))
.scope("https://my-namespace.servicebus.windows.net/.default")
.build()?;

let kafka = Kafka::builder("my-namespace.servicebus.windows.net:9093")
    .security(AuthConfig::sasl_oauthbearer_provider(provider).with_tls(TlsConfig::new()))
    .connect()
    .await?;
```

The provider sends the client secret with HTTP Basic authentication, which the
Entra ID token endpoint lists as `client_secret_basic` in its OpenID
configuration. Entra ID v1 endpoints (`/oauth2/token`) return `expires_in` as a
string; krafka reads both forms.

To avoid a client secret on AKS, use workload identity federation: Entra ID
accepts the pod's projected service-account token as a client assertion.
Replace `.credentials(..)` with
`.credentials(ClientCredentials::assertion(AssertionSource::file(path)))` and
`.client_id(client_id)`, where `path` is `AZURE_FEDERATED_TOKEN_FILE`.

## Google Cloud Managed Service for Apache Kafka

Source: [Authentication for Apache Kafka clients](https://docs.cloud.google.com/managed-service-for-apache-kafka/docs/authentication-kafka),
[View a cluster](https://docs.cloud.google.com/managed-service-for-apache-kafka/docs/view-cluster)
and Google's [`GcpLoginCallbackHandler`](https://github.com/googleapis/managedkafka/blob/main/kafka-java-auth/src/main/java/com/google/cloud/hosted/kafka/auth/GcpLoginCallbackHandler.java).

The SASL bootstrap address is
`bootstrap.<cluster>.<location>.managedkafka.<project>.cloud.goog:9092`.
Plaintext is not accepted. Both mechanisms carry a Google access token from
Application Default Credentials with the
`https://www.googleapis.com/auth/cloud-platform` scope. krafka does not fetch
Google credentials; you supply the token, for example from an ADC library or
the metadata server.

### OAUTHBEARER

Google's Java handler does not send the raw access token. It sends three
base64url (unpadded) segments joined by `.`: the header
`{"typ":"JWT","alg":"GOOG_OAUTH2_TOKEN"}`, the claims `exp`, `iat`,
`scope: "kafka"` and `sub` (the principal's email), and the access token
itself. The provider below builds the same string. Connections reuse it
until the refresh window. Supply a fresh access token at renewal.

```rust,compile
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use krafka::Kafka;
use krafka::auth::{AuthConfig, CredentialProvider, OAuthBearerToken, TlsConfig};
use std::time::{SystemTime, UNIX_EPOCH};

// Local demo. Use a refreshing ADC provider for a long-running service.
fn google_access_token() -> krafka::Result<(String, u64)> {
    let token = std::env::var("GOOGLE_ACCESS_TOKEN")
        .ok().filter(|s| !s.trim().is_empty())
        .ok_or_else(|| krafka::error::KrafkaError::auth("missing GOOGLE_ACCESS_TOKEN"))?;
    let expiry = std::env::var("GOOGLE_TOKEN_EXPIRY_SECONDS")
        .ok().and_then(|s| s.parse::<u64>().ok())
        .filter(|s| *s <= (i64::MAX / 1000) as u64)
        .ok_or_else(|| krafka::error::KrafkaError::auth("invalid token expiry"))?;
    Ok((token, expiry))
}

struct GoogleManagedKafka {
    /// The service account or user email the token belongs to.
    principal: String,
}

impl CredentialProvider<OAuthBearerToken> for GoogleManagedKafka {
    async fn credentials(&self) -> krafka::Result<OAuthBearerToken> {
        let (access_token, expires_at) = google_access_token()?;
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
        if expires_at <= now {
            return Err(krafka::error::KrafkaError::auth("expired Google access token"));
        }
        let header = r#"{"typ":"JWT","alg":"GOOG_OAUTH2_TOKEN"}"#;
        let claims = serde_json::json!({
            "exp": expires_at,
            "iat": now,
            "scope": "kafka",
            "sub": self.principal,
        }).to_string();
        let token = format!(
            "{}.{}.{}",
            URL_SAFE_NO_PAD.encode(header),
            URL_SAFE_NO_PAD.encode(claims),
            URL_SAFE_NO_PAD.encode(access_token),
        );
        Ok(OAuthBearerToken::new(token).with_lifetime_ms(expires_at as i64 * 1000))
    }
}

let provider = GoogleManagedKafka {
    principal: "my-sa@my-project.iam.gserviceaccount.com".into(),
};
let kafka = Kafka::builder("bootstrap.my-cluster.us-central1.managedkafka.my-project.cloud.goog:9092")
    .security(AuthConfig::sasl_oauthbearer_provider(provider).with_tls(TlsConfig::new()))
    .connect()
    .await?;
```

For a short local run, supply `GOOGLE_ACCESS_TOKEN` and
`GOOGLE_TOKEN_EXPIRY_SECONDS` (Unix seconds) before starting the process.
Use the matching principal and cloud-platform scope. A running process does
not inherit later shell changes. For a service replace the two environment
reads with a refreshing Application Default Credentials provider.

The snippet uses `base64` and `serde_json` (`cargo add base64 serde_json`).

### PLAIN with an access token

The username is the principal's email and the password is the access token.
Google notes that access tokens are short-lived and each new connection must
present a valid one. krafka's PLAIN credentials are fixed when the
`AuthConfig` is built, so a long-running process should prefer OAUTHBEARER,
which can fetch a fresh token before expiry.

```rust,compile
use krafka::Kafka;
use krafka::auth::{AuthConfig, TlsConfig};

let access_token = std::env::var("GOOGLE_ACCESS_TOKEN").expect("GOOGLE_ACCESS_TOKEN required");

let kafka = Kafka::builder("bootstrap.my-cluster.us-central1.managedkafka.my-project.cloud.goog:9092")
    .security(
        AuthConfig::sasl_plain("my-sa@my-project.iam.gserviceaccount.com", access_token)
            .with_tls(TlsConfig::new()),
    )
    .connect()
    .await?;
```

The same page documents a second PLAIN form: the service account email as the
username and the base64-encoded service account key JSON, on one line, as the
password.

## Amazon MSK

Source: [Port information](https://docs.aws.amazon.com/msk/latest/developerguide/port-info.html),
[What is MSK Serverless?](https://docs.aws.amazon.com/msk/latest/developerguide/serverless.html)
and [Configuration properties for MSK Serverless clusters](https://docs.aws.amazon.com/msk/latest/developerguide/serverless-config.html).

Inside AWS, use port 9098 for IAM or 9096 for SCRAM. For public access or IPv6, use the matching bootstrap string from MSK.

### Provisioned, IAM

Enable `aws-msk` to use the SDK default chain with TLS. Krafka shares
temporary credentials across connections and renews them near expiry. While
STS is unreachable, dials keep using the cached credentials until they
expire.
Use `AuthConfig::aws_msk_iam_auto()` for SDK region discovery or specify
the cluster region as shown below. On EKS, follow the
[Pod Identity setup and session rotation guide](@/docs/authentication.md#eks-pod-identity).

```rust,compile
use krafka::Kafka;
use krafka::auth::AuthConfig;

let kafka = Kafka::builder("b-1.my-cluster.abc123.c2.kafka.eu-central-1.amazonaws.com:9098")
    .security(AuthConfig::aws_msk_iam_default_chain("eu-central-1"))
    .connect()
    .await?;
```

Without the `aws-msk` feature, `AwsMskIamCredentials::from_env()` reads the
standard `AWS_*` environment variables; see
[Authentication](@/docs/authentication.md#aws-msk-iam-authentication).

### Provisioned, SCRAM-SHA-512

MSK takes SCRAM users from AWS Secrets Manager; the client sees an ordinary
username and password.

```rust,compile
use krafka::Kafka;
use krafka::auth::{AuthConfig, TlsConfig};

let username = std::env::var("MSK_USERNAME").expect("MSK_USERNAME required");
let password = std::env::var("MSK_PASSWORD").expect("MSK_PASSWORD required");

let kafka = Kafka::builder("b-1.my-cluster.abc123.c2.kafka.eu-central-1.amazonaws.com:9096")
    .security(AuthConfig::sasl_scram_sha512(username, password).with_tls(TlsConfig::new()))
    .connect()
    .await?;
```

### Serverless

MSK Serverless requires IAM access control, and does not support Kafka ACLs.
The recipe is the provisioned IAM one with the bootstrap address the console or
`aws kafka get-bootstrap-brokers` reports:

```rust,compile
use krafka::Kafka;
use krafka::auth::AuthConfig;

let bootstrap = std::env::var("MSK_BOOTSTRAP").expect("MSK_BOOTSTRAP required");

let kafka = Kafka::builder(bootstrap)
    .security(AuthConfig::aws_msk_iam_default_chain("eu-central-1"))
    .connect()
    .await?;
```

Check the Serverless topic limit for `max.message.bytes` before increasing producer request sizes.

## Confluent Cloud

Source: [Configure clients for Confluent Cloud](https://docs.confluent.io/cloud/current/client-apps/config-client.html),
[Use OAuth/OIDC to authenticate to Confluent Cloud](https://docs.confluent.io/cloud/current/security/authenticate/workload-identities/identity-providers/oauth/overview.html)
and the [OAuth configuration reference](https://docs.confluent.io/cloud/current/security/authenticate/workload-identities/identity-providers/oauth/clients/configuration-reference.html).

The bootstrap address is `<cluster>.<region>.<cloud>.confluent.cloud:9092`
over `SASL_SSL`. Clients must support TLS 1.2 and either PLAIN
or OAUTHBEARER.

### API key (PLAIN)

The API key is the username and the API secret is the password.

```rust,compile
use krafka::Kafka;
use krafka::auth::{AuthConfig, TlsConfig};

let api_key = std::env::var("CONFLUENT_API_KEY").expect("CONFLUENT_API_KEY required");
let api_secret = std::env::var("CONFLUENT_API_SECRET").expect("CONFLUENT_API_SECRET required");

let kafka = Kafka::builder("pkc-xxxxx.us-east-1.aws.confluent.cloud:9092")
    .security(AuthConfig::sasl_plain(api_key, api_secret).with_tls(TlsConfig::new()))
    .connect()
    .await?;
```

The `client.properties` that Confluent Cloud generates for Java clients works
unchanged, `sasl.jaas.config` line, serializer and Schema Registry keys
included:

```rust,compile
use krafka::{Kafka, Properties};

let props = Properties::from_file("client.properties")?;
let kafka = Kafka::builder_from_properties(&props)?.connect().await?;
```

### OAuth (OAUTHBEARER)

The token comes from your own identity provider, registered with Confluent
Cloud. Supply both SASL extensions.

- `logicalCluster` (the `lkc-…` cluster ID): not required on Dedicated,
  Freight, and Enterprise clusters reached through an `lkc-` bootstrap URL;
  required on every other cluster type.
- `identityPoolId`: optional. Without it Confluent maps the token to every
  identity pool whose filter matches.

```rust,compile
use krafka::Kafka;
use krafka::auth::oidc::{ClientCredentials, OidcTokenProvider};
use krafka::auth::{AuthConfig, TlsConfig};

let client_id = std::env::var("OAUTH_CLIENT_ID").expect("OAUTH_CLIENT_ID required");
let client_secret = std::env::var("OAUTH_CLIENT_SECRET").expect("OAUTH_CLIENT_SECRET required");

let provider = OidcTokenProvider::builder("https://idp.example.com/oauth2/token")
    .credentials(ClientCredentials::secret(client_id, client_secret))
    .scope("kafka")
    .sasl_extension("logicalCluster", "lkc-ab123") // omit where not required
    .sasl_extension("identityPoolId", "pool-1234abc") // optional
    .build()?;

let kafka = Kafka::builder("pkc-xxxxx.us-east-1.aws.confluent.cloud:9092")
    .security(AuthConfig::sasl_oauthbearer_provider(provider).with_tls(TlsConfig::new()))
    .connect()
    .await?;
```

With a token you fetch yourself, put the extensions on the token instead:
`OAuthBearerToken::new(jwt).with_extension("logicalCluster", "lkc-ab123")`.

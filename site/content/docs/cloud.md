+++
title = "Cloud Platforms"
description = "Connect a Rust Kafka client to Amazon MSK, Azure Event Hubs, Google Managed Kafka or Confluent Cloud with TLS, IAM, OAuth or SCRAM."
weight = 75

[extra]
slug_id = "cloud"
seo_title = "Rust Kafka on MSK, Event Hubs, Confluent Cloud, GCP"
+++

krafka connects to managed Kafka services with the same `AuthConfig` it uses
everywhere: `aws_msk_iam_default_chain` for Amazon MSK IAM, `sasl_plain` with
`$ConnectionString` or Entra ID OAUTHBEARER for Azure Event Hubs, an API key or
OIDC for Confluent Cloud, and a Google access token for Google Managed Kafka.
Each recipe below uses TLS and the bootstrap address from the service console;
check the linked tier limits before deploying. Credential refresh and
certificates are covered in [Authentication](@/docs/authentication.md).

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

Do not weaken durability or isolation to work around a tier: a classic
consumer cannot replace share-group acknowledgement. If the service enforces a
client ID policy, set the approved value on the
[Kafka handle](@/docs/configuration.md) (`client_id`).

## Azure Event Hubs

Source: [Apache Kafka protocol support in Azure Event Hubs](https://learn.microsoft.com/en-us/azure/event-hubs/azure-event-hubs-apache-kafka-overview)
and the [Event Hubs OAuth sample](https://github.com/Azure/azure-event-hubs-for-kafka/tree/master/tutorials/oauth/python).

The Kafka endpoint is `<namespace>.servicebus.windows.net:9093`, over
`SASL_SSL`. Choose Standard, Premium or Dedicated for Kafka access.

- **Compression**: `Compression::None` (krafka's default) works on every tier;
  `Compression::Gzip` needs Premium or Dedicated; Snappy, LZ4 and Zstd are
  rejected.
- **Transactions** are a preview on Premium and Dedicated only. The idempotent
  producer (krafka's default) works everywhere.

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

Entra ID accepts the HTTP Basic client secret, and the string `expires_in` of
its v1 endpoints. To avoid a client secret on AKS, use workload identity
federation: replace `.credentials(..)` with
`.credentials(ClientCredentials::assertion(AssertionSource::file(path)))` and
`.client_id(client_id)`, where `path` is `AZURE_FEDERATED_TOKEN_FILE`.

## Google Cloud Managed Service for Apache Kafka

Source: [Authentication for Apache Kafka clients](https://docs.cloud.google.com/managed-service-for-apache-kafka/docs/authentication-kafka),
[View a cluster](https://docs.cloud.google.com/managed-service-for-apache-kafka/docs/view-cluster)
and Google's [`GcpLoginCallbackHandler`](https://github.com/googleapis/managedkafka/blob/main/kafka-java-auth/src/main/java/com/google/cloud/hosted/kafka/auth/GcpLoginCallbackHandler.java).

The bootstrap address is
`bootstrap.<cluster>.<location>.managedkafka.<project>.cloud.goog:9092`, TLS
only. Both mechanisms carry a Google access token with the
`https://www.googleapis.com/auth/cloud-platform` scope, which you supply from
Application Default Credentials or the metadata server.

### OAUTHBEARER

Google expects the format of its Java `GcpLoginCallbackHandler`: three
unpadded base64url segments joined by `.`, namely the header
`{"typ":"JWT","alg":"GOOG_OAUTH2_TOKEN"}`, the claims `exp`, `iat`,
`scope: "kafka"` and `sub` (the principal's email), and the access token. The
provider below builds it (`cargo add base64 serde_json`):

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

The snippet reads `GOOGLE_ACCESS_TOKEN` and `GOOGLE_TOKEN_EXPIRY_SECONDS` (Unix
seconds) for a short local run; a service should fetch them from a refreshing
ADC provider instead.

### PLAIN with an access token

The username is the principal's email and the password is the access token.
PLAIN credentials are fixed when the `AuthConfig` is built, so a long-running
process should prefer OAUTHBEARER, which refreshes the token.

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

Google also accepts the service account email with the base64-encoded key
JSON, on one line, as the password.

## Amazon MSK

Source: [Port information](https://docs.aws.amazon.com/msk/latest/developerguide/port-info.html),
[What is MSK Serverless?](https://docs.aws.amazon.com/msk/latest/developerguide/serverless.html)
and [Configuration properties for MSK Serverless clusters](https://docs.aws.amazon.com/msk/latest/developerguide/serverless-config.html).

Inside AWS, use port 9098 for IAM or 9096 for SCRAM. For public access or IPv6, use the matching bootstrap string from MSK.

### Provisioned, IAM

With `aws-msk`, krafka uses the AWS SDK credential chain, shares the cached
credentials across connections and renews them before expiry. Use
`AuthConfig::aws_msk_iam_auto()` to discover the region. On EKS, see
[EKS Pod Identity](@/docs/authentication.md#eks-pod-identity).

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

MSK Serverless requires IAM and does not support Kafka ACLs. Use the bootstrap
address from the console or `aws kafka get-bootstrap-brokers`:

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
over `SASL_SSL` with PLAIN or OAUTHBEARER.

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

The `client.properties` file Confluent Cloud generates for Java clients works
unchanged, including the `sasl.jaas.config` line:

```rust,compile
use krafka::{Kafka, Properties};

let props = Properties::from_file("client.properties")?;
let kafka = Kafka::builder_from_properties(&props)?.connect().await?;
```

### OAuth (OAUTHBEARER)

The token comes from your identity provider, registered with Confluent Cloud.

- `logicalCluster` (the `lkc-…` ID) is required, except on Dedicated, Freight
  and Enterprise clusters reached through an `lkc-` bootstrap URL.
- `identityPoolId` is optional; without it Confluent matches every identity
  pool whose filter accepts the token.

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

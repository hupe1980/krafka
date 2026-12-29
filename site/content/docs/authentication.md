+++
title = "Authentication"
description = "Kafka authentication in Rust without OpenSSL: post-quantum TLS, mTLS, revocation lists, SASL PLAIN and SCRAM, OAUTHBEARER with OIDC, and Amazon MSK IAM."
weight = 70

[extra]
slug_id = "authentication"
seo_title = "Kafka SASL, OAuth, mTLS and MSK IAM in Rust"
+++

krafka authenticates with `rustls` and pure-Rust SASL, so no OpenSSL or
librdkafka is involved. Build an `AuthConfig` (`sasl_scram_sha512`,
`sasl_oauthbearer_provider`, `aws_msk_iam_auto`, `ssl` for mTLS …), add TLS
with `.with_tls(TlsConfig::new())`, and pass it to `Kafka::builder(..).security(..)`.
Every producer, consumer and admin client built from that handle uses it.
Kerberos (GSSAPI) is not supported; see the
[protocol page](@/docs/protocol.md#not-implemented).

## Security protocols and mechanisms

| Protocol | Encryption | Authentication |
|----------|------------|----------------|
| `PLAINTEXT` | No | No |
| `SSL` | TLS | Optional (mTLS) |
| `SASL_PLAINTEXT` | No | SASL |
| `SASL_SSL` | TLS | SASL |

| Mechanism | Description |
|-----------|-------------|
| PLAIN | Username and password |
| SCRAM-SHA-256, SCRAM-SHA-512 | Challenge-response (RFC 5802); the password is never sent |
| OAUTHBEARER | OAuth 2.0 bearer tokens (RFC 7628, KIP-255) |
| AWS_MSK_IAM | AWS IAM for Amazon MSK |

`with_tls` adds TLS to any of them: `PLAINTEXT` becomes `SSL`,
`SASL_PLAINTEXT` becomes `SASL_SSL`, and an already encrypted config takes the
new TLS settings.

```rust,compile
use krafka::auth::{AuthConfig, SecurityProtocol, TlsConfig};

// SASL_SSL + SCRAM-SHA-512 with a private CA.
let tls = TlsConfig::new().with_ca_cert("/etc/kafka/ca.pem");
let config = AuthConfig::sasl_scram_sha512("username", "password").with_tls(tls);
println!("Protocol: {}", config.security_protocol());
println!("Requires TLS: {}", config.requires_tls());
println!("Requires SASL: {}", config.requires_sasl());
```

## SASL/PLAIN and SCRAM

```rust,compile
use krafka::auth::{AuthConfig, TlsConfig};

// Development only: credentials in cleartext.
let plain = AuthConfig::sasl_plain("username", "password");

// Production: always over TLS.
let plain = AuthConfig::sasl_plain("username", "password").with_tls(TlsConfig::new());
let scram256 = AuthConfig::sasl_scram_sha256("username", "password").with_tls(TlsConfig::new());
let scram512 = AuthConfig::sasl_scram_sha512("username", "password").with_tls(TlsConfig::new());
```

SCRAM sends the `n,,` GS2 header that Kafka brokers accept, accepts PBKDF2
iteration counts from 4,096 to 1,000,000, and compares the server signature in
constant time.

## SASL/OAUTHBEARER

A static token, optionally with SASL extensions such as Confluent Cloud's
`logicalCluster` and `identityPoolId` (see
[Cloud Platforms](@/docs/cloud.md#confluent-cloud)):

```rust,compile
use krafka::auth::{AuthConfig, OAuthBearerToken, TlsConfig};

let config = AuthConfig::sasl_oauthbearer("your-jwt-token-here").with_tls(TlsConfig::new());

let token = OAuthBearerToken::new("your-jwt-token")
    .with_extension("logicalCluster", "lkc-abc123")
    .with_extension("identityPoolId", "pool-xyz789");
let config = AuthConfig::sasl_oauthbearer_token(token).with_tls(TlsConfig::new());
```

### Token providers

For tokens that expire, pass a provider: an async closure or any type that
implements `CredentialProvider<OAuthBearerToken>`. Connections share one token
cache that refreshes before expiry.

```rust,compile
use krafka::auth::{AuthConfig, OAuthBearerToken, TlsConfig};

// Your OAuth client.
async fn fetch_access_token() -> krafka::Result<String> {
    Ok("jwt".to_string())
}

let config = AuthConfig::sasl_oauthbearer_provider(|| async {
    // Called on a cache miss or refresh.
    let jwt = fetch_access_token().await?;
    Ok(OAuthBearerToken::new(jwt))
})
.with_tls(TlsConfig::new());
```

A provider with state is a struct. Wrap secrets in `zeroize::Zeroizing` so they
are erased on drop, and do not derive `Debug` on a type that holds them:

```rust,compile
use krafka::Kafka;
use krafka::auth::{AuthConfig, CredentialProvider, OAuthBearerToken};
use zeroize::Zeroizing;

struct MyTokenProvider {
    client_id: String,
    client_secret: Zeroizing<String>,
}

impl CredentialProvider<OAuthBearerToken> for MyTokenProvider {
    async fn credentials(&self) -> krafka::Result<OAuthBearerToken> {
        // Use your preferred HTTP client to fetch a token.
        let jwt = format!("{}:{}", self.client_id, self.client_secret.len());
        Ok(OAuthBearerToken::new(jwt))
    }
}

let kafka = Kafka::builder("broker:9093")
    .security(AuthConfig::sasl_oauthbearer_provider(MyTokenProvider {
        client_id: "my-app".into(),
        client_secret: Zeroizing::new("secret".into()),
    }))
    .connect()
    .await?;
```

A foreground fetch uses the remaining connection deadline; a background
refresh uses the connection timeout. When a token carries
`with_lifetime_ms()`, krafka refuses it within 30 seconds of expiry, so return
tokens with more lifetime than that.

### Built-in OIDC token provider (`oauth-oidc`)

With the `oauth-oidc` feature (`cargo add krafka --features oauth-oidc`),
`OidcTokenProvider` fetches access tokens with the client-credentials grant.
It authenticates to the token endpoint in one of three ways:

| Method | Kafka equivalent | What crosses the wire |
|--------|------------------|-----------------------|
| Client secret | KIP-768 (`sasl.oauthbearer.method=oidc`) | HTTP Basic `client_id:client_secret` |
| Form secret | OAuth `client_secret_post` | Form-encoded client ID and secret |
| Client assertion | KIP-1258 / RFC 7523 | `client_assertion_type` + a signed JWT |

**Client secret:**

```rust,compile
use krafka::auth::{AuthConfig, ClientCredentials, OidcTokenProvider, TlsConfig};
use std::time::Duration;

let provider = OidcTokenProvider::builder("https://idp.example.com/oauth2/token")
    .credentials(ClientCredentials::secret("my-client-id", "my-client-secret"))
    .scope("kafka:write")
    .request_timeout(Duration::from_secs(10))
    .build()?;

let auth = AuthConfig::sasl_oauthbearer_provider(provider).with_tls(TlsConfig::new());
```

For `client_secret_post`, use
`.credentials(ClientCredentials::secret_post(secret)).client_id(id)`.
`.form_parameter()` adds fields such as `audience`; reserved grant,
authentication and scope fields are rejected there.

**Client assertion (KIP-1258)**: a short-lived signed JWT goes on the wire and
the private key stays with the workload:

```rust,compile
use krafka::auth::oidc::{AssertionSource, ClientCredentials, OidcTokenProvider};

let provider = OidcTokenProvider::builder("https://idp.example.com/oauth2/token")
    .credentials(ClientCredentials::assertion(
        // Re-read on every token request, so a SPIFFE agent or Vault sidecar
        // can rotate the assertion without restarting the process.
        AssertionSource::file("/var/run/secrets/oauth/assertion.jwt"),
    ))
    .client_id("my-client-id")
    .build()?;
```

#### jwt-bearer grant (KIP-1139)

A workload that already holds a JWT from its platform (a projected Kubernetes
service-account token, a SPIFFE JWT-SVID, a CI OIDC token) exchanges it for an
access token with the RFC 7523 jwt-bearer grant, with no client secret:

```rust,compile
use krafka::auth::{AuthConfig, TlsConfig};
use krafka::auth::oidc::{AssertionSource, OidcTokenProvider};

let provider = OidcTokenProvider::builder("https://idp.example.com/oauth2/token")
    // Re-read on every token request, so the kubelet's rotation needs no restart.
    .jwt_bearer(AssertionSource::file("/var/run/secrets/tokens/kafka-token"))
    .scope("kafka")
    .build()?;

let auth = AuthConfig::sasl_oauthbearer_provider(provider).with_tls(TlsConfig::new());
```

Add `.credentials(..)` when the identity provider also requires client
authentication.

#### Sharing a bearer token

`OAuthTokenCache` lets Kafka and your HTTP clients (a schema registry, a
catalog) share one token. Use one cache per identity, audience and scope; a
service that needs another audience needs its own provider.

```rust,compile
use krafka::auth::{AuthConfig, ClientCredentials, OidcTokenProvider, TlsConfig};

let secret = std::env::var("OIDC_SECRET")
    .map_err(|_| krafka::KrafkaError::config("Set OIDC_SECRET"))?;
let cache = OidcTokenProvider::builder("https://idp.example.com/oauth2/token")
    .credentials(ClientCredentials::secret("reader", secret))
    .build()?
    .into_cache();

let auth = AuthConfig::sasl_oauthbearer_cache(cache.clone()).with_tls(TlsConfig::new());
let token = cache.token().await?;
let bearer: &str = token.expose_token();
// Pass bearer to your HTTPS client's bearer_auth method.
```

Call `token()` per request. Clones share one fetch and reuse the token until
30 seconds before expiry, or for five minutes when the expiry is unknown.
`expose_token()` borrows the raw value; keep it out of logs and cross-host
redirects.

**When the identity provider is down**, a failed refresh does not fail callers
while the cached token is valid: it counts in `oauth_token_fetch_failures`, is
logged at `warn` without token text, and is retried at most once a second. A
token is served until its expiry, or for ten minutes after its fetch when it
has none; after that the provider error is returned.

The error says whether to wait. An endpoint that cannot be reached, times out
or answers 408, 429 or 5xx is retriable (`Network` or `Timeout`), so
connections and sends retry until it recovers. Callers that arrive while a
fetch is failing share its error, so the provider sees at most one request a
second. Any other answer, such as `400 invalid_client`, or an untrusted
certificate, is `Auth`, which is fatal. A handshake sends any token that has
not expired, including one in its last 30 seconds.

#### Assertion sources

krafka does not sign assertions. Client assertions and jwt-bearer assertions
come from one of these sources:

| Source | Use it when |
|--------|-------------|
| `AssertionSource::file(path)` | A sidecar (SPIFFE, Vault, Kubernetes) rotates the file. Re-read on every token request. Kafka's `sasl.oauthbearer.assertion.file`. |
| `AssertionSource::provider(p)` | You sign it with your own JWT library; `p` is an async closure or a `CredentialProvider<String>`. |
| `AssertionSource::fixed(jwt)` | Tests and short jobs only: it fails once it expires. |

#### SASL extensions

SASL extensions go to **Kafka** in the OAUTHBEARER exchange; form parameters go
to the identity provider:

```rust,compile
use krafka::auth::oidc::{ClientCredentials, OidcTokenProvider};

let provider = OidcTokenProvider::builder("https://idp.example.com/oauth2/token")
    .credentials(ClientCredentials::secret("id", "secret"))
    .sasl_extension("logicalCluster", "lkc-123")   // sent to Kafka
    .sasl_extension("identityPoolId", "pool-456")  // sent to Kafka
    .form_parameter("audience", "kafka")           // sent to the identity provider
    .build()?;
```

#### Behaviour

- **`https` only.** A plain-`http` endpoint is rejected at build time.
- **Errors** carry the HTTP status and RFC 6749 §5.2 codes such as
  `invalid_client`; free-form descriptions are omitted because they may hold
  secrets.
- **Refresh** follows `expires_in` (a JSON integer or digit string). Without
  it, an unverified JWT `exp` within the next 24 hours schedules the refresh;
  otherwise the token is refreshed every five minutes. A malformed
  `expires_in` fails the fetch.
- **Responses** over 1 MiB fail the fetch.
- **Secrets** are redacted in `Debug` and zeroized on drop in krafka's buffers
  (client secret, Basic credential, assertion, form body, request and response
  buffers, access token). Copies inside rustls and the socket are not.

#### Trusting the token endpoint

The token endpoint is verified against the WebPKI (Mozilla) roots by default,
independently of the Kafka TLS settings. An identity provider behind an
internal CA, such as Keycloak or ADFS, needs that CA:

```rust,compile
use krafka::auth::oidc::{ClientCredentials, OidcTokenProvider};

let provider = OidcTokenProvider::builder("https://keycloak.internal/realms/kafka/protocol/openid-connect/token")
    .credentials(ClientCredentials::secret("my-client-id", "my-client-secret"))
    .ca_cert("/etc/pki/internal-ca.pem")
    .build()?;
```

`ca_cert_pem(pem)` takes the bundle from memory. As on the Kafka connection,
`ca_cert` and `ca_cert_pem` pin, `native_roots()` (feature
`native-tls-roots`) uses the platform store, and both together add up.

## TLS/SSL Encryption

### Crypto backend

krafka's TLS is `rustls`, which takes its cryptography from a provider. The
first of these is used:

1. the provider your application installed as the process default
2. aws-lc-rs, with the feature `aws-lc-rs`: the default, with post-quantum key
   exchange
3. `ring`, with the feature `ring`

Both backends need a C compiler, and nothing else on the common platforms.
`ring` builds faster and has no post-quantum key exchange. To use it:

```sh
cargo add krafka --no-default-features --features ring
```

`aws-lc-rs` compiles AWS-LC and links it statically. If `OPENSSL_DIR` or
pkg-config points to an installed AWS-LC, the build may link that one instead;
set `AWS_LC_SYS_USE_SYSTEM=0` to rule that out.

#### Bring your own provider

`rustls-no-provider` builds krafka with neither backend, for a platform's own
cryptography, a validated module, or a build without a C compiler:

```sh
cargo add krafka --no-default-features --features rustls-no-provider
cargo add rustls-graviola   # or any other rustls 0.23 provider
```

Install the provider at the start of `main`:

```rust
rustls_graviola::default_provider()
    .install_default()
    .expect("crypto provider already installed");
```

- Without an installed provider, a TLS client's `connect()` and
  `OidcTokenProvider::builder(..).build()` return `KrafkaError::Config`, before
  any connection is opened. `validate()` does not check for it.
- Plaintext clients, SASL/SCRAM included, need no provider.
- Check the provider's supported targets. Graviola runs on AArch64 and on
  x86-64 processors with recent instructions, and panics on others.
- If another crate in your build enables krafka's `ring` or `aws-lc-rs`, a
  forgotten install falls back to that backend. The log
  event `TLS crypto provider selected`, at debug level, says which provider is
  in use: `process default`, `aws-lc-rs` or `ring`.
- The AWS SDK behind `aws-msk` brings aws-lc-rs, and so a C compiler, for its
  own requests.

### Key exchange and post-quantum

The TLS 1.3 ClientHello offers these groups in preference order.

| Backend | Groups offered | Post-quantum |
|---|---|---|
| `aws-lc-rs` (default) | X25519MLKEM768, secp384r1, X25519, secp256r1 | yes, preferred |
| `ring` | secp384r1, X25519, secp256r1 | no |

The first message carries key shares for X25519MLKEM768 and secp384r1, so a
broker without ML-KEM, such as one on Java 17 or 21, uses secp384r1 with no
extra round trip. A server that accepts neither asks for another group, which
costs one.

The hybrid share makes the ClientHello over 1 KB larger, and some middleboxes
drop it: the handshake then hangs or resets while plaintext connections work.
To opt out, or to choose other groups, install a process-default provider:

```rust,compile
use rustls::crypto::{CryptoProvider, aws_lc_rs};

CryptoProvider {
    kx_groups: vec![aws_lc_rs::kx_group::X25519],
    ..aws_lc_rs::default_provider()
}
.install_default()
.expect("crypto provider already installed");
```

### Trusted roots

`TlsConfig::new()` verifies brokers against the compiled-in WebPKI (Mozilla)
roots. `with_ca_cert()` **pins** a private CA bundle instead, like Java's
`ssl.truststore.location` and librdkafka's `ssl.ca.location`.
`with_native_roots()` (feature `native-tls-roots`) uses the operating system's
store; combined with `with_ca_cert()` both are trusted.

```rust,compile
use krafka::auth::{AuthConfig, TlsConfig};

let config = AuthConfig::ssl(TlsConfig::new());
let tls_config = TlsConfig::new().with_ca_cert("/path/to/ca.pem");
```

```rust,compile
use krafka::auth::TlsConfig;

let tls_config = TlsConfig::new()
    .with_native_roots();
```

### Certificate revocation

`with_crl()` refuses brokers whose certificate was revoked. It takes the
revocation lists of your private CA as a file, `with_crl_pem()` as bytes:

```rust,compile
use krafka::auth::TlsConfig;

let tls_config = TlsConfig::new()
    .with_ca_cert("/etc/kafka/ca.pem")
    .with_crl("/etc/kafka/issuing-ca.crl")
    .with_crl("/etc/kafka/root-ca.crl");
```

- Every certificate between the broker and the trusted root needs a current
  list from its issuer. `with_crl_leaf_only()` checks the broker's own
  certificate only, like librdkafka's `ssl.crl.location`.
- A revoked certificate, a missing list and a list past its next update all
  refuse the connection with a fatal `KrafkaError::Auth` that names the remedy.
- krafka does not download lists or query OCSP. Replace the files before they
  expire and let [certificate rotation](#certificate-rotation-kip-1288) load
  them. Open connections are not checked again.

### Mutual TLS (mTLS)

```rust,compile
use krafka::auth::TlsConfig;

let tls_config = TlsConfig::new()
    .with_ca_cert("/path/to/ca.pem")
    .with_client_cert("/path/to/client.pem", "/path/to/client-key.pem");
```

#### From memory

Pass PEM from a secret manager directly (Java's `ssl.truststore.certificates`,
`ssl.keystore.certificate.chain`, `ssl.keystore.key`; librdkafka's `ssl.ca.pem`,
`ssl.certificate.pem`, `ssl.key.pem`):

```rust,compile
use krafka::auth::TlsConfig;

// Your secret manager's client.
async fn read_secret(name: &str) -> krafka::Result<String> {
    Ok(format!("PEM of {name}"))
}

let tls_config = TlsConfig::new()
    .with_ca_cert_pem(read_secret("kafka/ca").await?)
    .with_client_cert_pem(
        read_secret("kafka/client-cert").await?,
        read_secret("kafka/client-key").await?.into_bytes(),
    );
```

The chain is leaf first. The key is taken by value and zeroized when the
config is dropped. `with_ca_cert_pem` pins like `with_ca_cert`; a config holds
one CA bundle and one client identity.

**Rotating material** comes from a provider, called when the client is built
and on every [reload](#certificate-rotation-kip-1288), never per connection:

```rust,compile
use krafka::auth::{TlsConfig, TlsIdentity};

// Your control plane's client: a fresh short-lived certificate and key.
async fn issue_certificate() -> krafka::Result<(String, String)> {
    Ok(("PEM chain".to_string(), "PEM key".to_string()))
}

let tls_config = TlsConfig::new()
    .with_ca_cert("/path/to/ca.pem")
    .with_client_identity_provider(|| async {
        let (chain, key) = issue_certificate().await?;
        Ok(TlsIdentity::from_pem(chain, key.into_bytes()))
    });
```

A provider that fails, panics or exceeds `request_timeout` fails the build; on
a reload the previous identity stays in use.

#### Encrypted private keys

A passphrase-protected client key (the Java client's and librdkafka's
`ssl.key.password`) needs the `tls-encrypted-keys` feature:

```sh
cargo add krafka --features tls-encrypted-keys
```

```rust,compile
use krafka::auth::TlsConfig;

let tls_config = TlsConfig::new()
    .with_ca_cert("/path/to/ca.pem")
    .with_client_cert("/path/to/client.pem", "/path/to/client-key.pem")
    .with_client_key_password("passphrase");
```

The key must be PEM `ENCRYPTED PRIVATE KEY` (PKCS#8 PBES2, as OpenSSL 1.1+
writes by default). Other formats fail with an error naming the conversion:

| Key | Result |
|---|---|
| `ENCRYPTED PRIVATE KEY`, PBES2 with PBKDF2-HMAC-SHA-2 or scrypt | decrypted |
| Legacy OpenSSL encryption (`Proc-Type: 4,ENCRYPTED`) | rejected |
| PBES2 with PBKDF2-HMAC-SHA-1, or PBES1 (DES, RC2, MD5) | rejected |
| Unencrypted | loaded; a passphrase is ignored |

Convert a rejected key with:

```sh
openssl pkcs8 -topk8 -v2 aes256 -in old.key -out client-key.pem
```

The passphrase applies to a key from any source and is kept, zeroized on drop,
because [rotation](#certificate-rotation-kip-1288) parses the key again.
`TlsIdentity::with_key_password` on a provided identity takes precedence. A
passphrase without a client key is a configuration error. krafka zeroizes its
own copies of the PEM and decrypted key; rustls's copies are outside its
control.

### SNI Hostname

For brokers behind load balancers or proxies:

```rust,compile
use krafka::auth::TlsConfig;

let tls_config = TlsConfig::new().with_sni_hostname("kafka.example.com");
```

### Certificate rotation (KIP-1288)

Certificates rotated by cert-manager, Vault or an SDS sidecar, and new
revocation lists, are reloaded without a restart, on demand or on a timer. A reload rereads files and calls
the identity provider once.

**On demand**, when your watcher fires:

```rust,compile
// inotify fired, the secret volume was remounted, the sidecar signalled …
kafka.refresh_tls().await?;
```

**On a timer:**

```rust,compile
use krafka::Kafka;
use std::time::Duration;

let kafka = Kafka::builder("broker:9093")
    .tls_reload_interval(Some(Duration::from_secs(3600)))
    .connect()
    .await?;
```

Only connections opened after a successful reload use the new material. A
failed reload keeps the old certificates: `refresh_tls()` returns the error,
the timer logs it and retries on the next tick. One reload covers every client
built from the handle.

### Skip verification (development only)

```rust,compile
use krafka::auth::TlsConfig;

let tls_config = TlsConfig::insecure();
```

## AWS MSK IAM Authentication

`AWS_MSK_IAM` signs a SigV4 request for `kafka-cluster:Connect` and always
runs over `SASL_SSL`. Static environment credentials work in every build. The
`aws-msk` feature adds the AWS SDK credential chain (STS, IRSA, EKS Pod
Identity, ECS, EC2, SSO) with cached renewal, and about 2–3 MB to a release
binary.

### From Environment Variables

```rust,compile
use krafka::auth::{AuthConfig, AwsMskIamCredentials};

// Load from AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN, AWS_REGION
let creds = AwsMskIamCredentials::from_env()?;
let config = AuthConfig::aws_msk_iam_with_credentials(creds);
```

`AWS_SESSION_TOKEN` is optional; the others are required. When the region
comes from your own configuration, `from_env_with_region` does not read
`AWS_REGION`:

```rust,compile
use krafka::auth::{AuthConfig, AwsMskIamCredentials};

let configured_region = "eu-central-1"; // from your configuration
let creds = AwsMskIamCredentials::from_env_with_region(configured_region)?;
let config = AuthConfig::aws_msk_iam_with_credentials(creds);
```

`with_region` changes the region of an existing credential:

```rust,compile
use krafka::auth::AwsMskIamCredentials;

let creds = AwsMskIamCredentials::from_env()?.with_region("eu-central-1");
```

Do not rebuild a credential through `new` to change one field: the secret and
session token cannot be read back, and temporary credentials without their
session token fail SigV4 verification.

### From the AWS SDK Default Chain

With `aws-msk`, `aws_msk_iam_auto()` resolves the region from the environment,
shared profile or instance metadata, and fails with `KrafkaError::Config` ("no
AWS region: …") when none resolves. Pass the region explicitly when the
cluster's differs from the deployment's.

```rust,compile
use krafka::auth::AuthConfig;

let discovered = AuthConfig::aws_msk_iam_auto();
let explicit = AuthConfig::aws_msk_iam_default_chain("us-east-1");
```

Each connection signs a fresh request; clones of one configuration share a
cached credential lookup. Credentials are refreshed with one minute left, or
after five minutes when they have no expiry. If a refresh fails (STS
unreachable), dials keep using the cached credentials until they expire, or
for ten minutes when they have none; the failure is logged at `warn` and
retried at most once a second. An STS or metadata-service failure is
retriable; missing or invalid AWS configuration is `Config`.
`AwsMskIamCredentials::from_default_chain(..).await` returns a one-off snapshot.

### EKS Pod Identity

1. Install the EKS Pod Identity Agent on the nodes and associate the pod's
   namespace and service account with an IAM role. Grant the role
   `kafka-cluster:Connect` and permissions for the topics and groups it uses.
2. Use the MSK IAM bootstrap DNS names and the cluster's region. Allow the
   pod to reach the brokers and the local agent. Exclude the agent address
   from proxies where applicable.
3. With `aws-msk`, use the constructor above or `Kafka::builder_from_env()`
   with `KAFKA_SECURITY_PROTOCOL=SASL_SSL`, `KAFKA_SASL_MECHANISM=AWS_MSK_IAM`,
   `AWS_REGION` and `KAFKA_BOOTSTRAP_SERVERS`. Run the `msk_iam` example
   inside the pod to check topic listing. That operation also needs topic
   describe permission.

[EKS injects](https://docs.aws.amazon.com/eks/latest/userguide/pod-id-how-it-works.html)
`AWS_CONTAINER_CREDENTIALS_FULL_URI` and `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE`;
never copy that token to `AWS_SESSION_TOKEN`. Environment credentials, shared
profiles and IRSA take precedence over container credentials, so remove
unintended sources. `AWS_EC2_METADATA_DISABLED=true` disables the EC2 fallback.

The STS session name need not stay fixed: krafka replaces a connection due for
renewal with a new, independently authenticated socket instead of
reauthenticating in place, so the
[principal-change failure](https://github.com/aws/aws-msk-iam-auth/blob/main/README.md)
does not apply.

### With Explicit Credentials (Development Only)

```rust,compile
use krafka::auth::AuthConfig;

// With permanent credentials (avoid in production!)
let config = AuthConfig::aws_msk_iam(
    "AKIAIOSFODNN7EXAMPLE",
    "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
    "us-east-1",
);

// With temporary credentials (session token)
use krafka::auth::AwsMskIamCredentials;

let creds = AwsMskIamCredentials::new(
    "AKIAIOSFODNN7EXAMPLE",
    "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
    "us-east-1",
)
.with_session_token("session-token-here");
```

### Credential Refresh

For STS, IRSA, ECS and EC2, use the [SDK chain](#from-the-aws-sdk-default-chain).
A custom provider is called once per new connection, so cache expensive
lookups inside it.

```rust,compile
use krafka::auth::{AuthConfig, AwsMskIamCredentials};

let config = AuthConfig::aws_msk_iam_provider(|| async {
    AwsMskIamCredentials::from_env_with_region("us-east-1")
});
```

### Signing details

The payload is JSON with a SigV4 presigned query for service `kafka-cluster`
that signs only `host`; success requires a version `2020_10_22` reply with a
non-empty `request-id`. On a recognised clock-skew failure, reconnects correct
the clock by up to ±300 seconds; fix larger drift with NTP.

## Configuration Options

### TlsConfig

| Option | Type | Description |
|--------|------|-------------|
| CA bundle | path or PEM | `with_ca_cert(path)` or `with_ca_cert_pem(pem)`; `ca_cert_path()` reads back a path |
| Revocation lists | paths, PEM or DER | `with_crl(path)` or `with_crl_pem(bytes)`, once per list; `with_crl_leaf_only()` limits the check to the broker's own certificate |
| Client identity | paths, PEM, or provider | `with_client_cert(cert, key)`, `with_client_cert_pem(chain, key)` or `with_client_identity_provider(p)`; `client_cert_path()` / `client_key_path()` read back paths |
| `client_key_password` | `Option<Zeroizing<String>>` | Passphrase for an encrypted client key (`tls-encrypted-keys` feature); redacted in `Debug` |
| `use_native_roots` | `bool` | Whether to load root certificates from the platform trust store |
| `verify_server_cert` | `bool` | Whether to verify server certificates (default: true) |
| `sni_hostname` | `Option<String>` | SNI hostname for TLS handshake |
| `alpn_protocols` | `Vec<Vec<u8>>` | ALPN protocol names to advertise (default: empty) |

#### ALPN Protocol Negotiation

Service meshes and load balancers such as Envoy may route on ALPN:

```rust,compile
use krafka::auth::TlsConfig;

// Advertise "kafka" ALPN protocol
let tls = TlsConfig::new().with_kafka_alpn();

// Or custom protocols
let tls = TlsConfig::new().with_alpn_protocols(vec![b"kafka".to_vec()]);
```

### AuthConfig

| Method | Protocol | Mechanism |
|--------|----------|-----------|
| `plaintext()` | PLAINTEXT | None |
| `ssl(TlsConfig)` | SSL | None (TLS-only) |
| `sasl_plain(user, pass)` | SASL_PLAINTEXT | PLAIN |
| `sasl_scram_sha256(user, pass)` | SASL_PLAINTEXT | SCRAM-SHA-256 |
| `sasl_scram_sha512(user, pass)` | SASL_PLAINTEXT | SCRAM-SHA-512 |
| `sasl_oauthbearer(token)` | SASL_PLAINTEXT | OAUTHBEARER |
| `sasl_oauthbearer_token(OAuthBearerToken)` | SASL_PLAINTEXT | OAUTHBEARER |
| `sasl_oauthbearer_cache(cache)` | SASL_PLAINTEXT | OAUTHBEARER |
| `sasl_oauthbearer_provider(provider)` | SASL_PLAINTEXT | OAUTHBEARER |
| `aws_msk_iam(key, secret, region)` | SASL_SSL | AWS_MSK_IAM |
| `aws_msk_iam_with_credentials(creds)` | SASL_SSL | AWS_MSK_IAM |
| `aws_msk_iam_auto()` (`aws-msk`) | SASL_SSL | AWS_MSK_IAM |
| `aws_msk_iam_default_chain(region)` (`aws-msk`) | SASL_SSL | AWS_MSK_IAM |
| `aws_msk_iam_provider(provider)` | SASL_SSL | AWS_MSK_IAM |

Plus one method that applies to all of them:

| Method | Effect |
|--------|--------|
| `with_tls(TlsConfig)` | `PLAINTEXT` → `SSL`, `SASL_PLAINTEXT` → `SASL_SSL`; already-encrypted configs keep their protocol and take the new TLS settings |

### From properties and environment variables

`Kafka::builder_from_properties` and `Kafka::builder_from_env` build any of the
above from Kafka property names; see
[Configuration › Kafka Properties](@/docs/configuration.md#kafka-properties).

| Property (environment variable) | Values |
|---|---|
| `security.protocol` (`KAFKA_SECURITY_PROTOCOL`) | `PLAINTEXT` (default), `SSL`, `SASL_PLAINTEXT`, `SASL_SSL` |
| `sasl.mechanism` (`KAFKA_SASL_MECHANISM`) | `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`, `OAUTHBEARER`, `AWS_MSK_IAM` |
| `sasl.jaas.config` | `PlainLoginModule` or `ScramLoginModule` with `username` and `password`; `OAuthBearerLoginModule` with `clientId`, `clientSecret`, `scope`; `IAMLoginModule` without options |
| `sasl.username` / `sasl.password` | instead of `sasl.jaas.config`, for `PLAIN` and SCRAM |
| `sasl.oauthbearer.token.endpoint.url` | the OIDC token endpoint for `OAUTHBEARER` (feature `oauth-oidc`) |
| `sasl.oauthbearer.client.credentials.client.id` / `.client.secret` (`sasl.oauthbearer.client.id` / `.client.secret`) | the client credentials, sent with HTTP Basic |
| `sasl.oauthbearer.scope` | the requested scope |
| `ssl.ca.location`, or `ssl.truststore.location` with `ssl.truststore.type=PEM` | CA bundle to pin (replaces the WebPKI roots) |
| `ssl.truststore.certificates` | the same, as inline PEM |
| `ssl.crl.location` | revocation list; the broker's own certificate is checked |
| `ssl.certificate.location` + `ssl.key.location` | client certificate and key for mTLS |
| `ssl.keystore.certificate.chain` + `ssl.keystore.key` | the same, as inline PEM |
| `ssl.key.password` | passphrase for an encrypted client key; feature `tls-encrypted-keys` |

With `aws-msk`, `AWS_MSK_IAM` uses the SDK region and credential chains.
Without it, set static environment keys and `AWS_REGION` or `AWS_DEFAULT_REGION`.
Half of a client-certificate pair, a key passphrase without a key, SASL keys
under `PLAINTEXT` or `SSL`, and TLS keys under `PLAINTEXT` or `SASL_PLAINTEXT`
are errors. JKS and PKCS#12 stores are refused: convert them to PEM. No
property disables certificate or hostname verification; that takes
`TlsConfig::insecure()` in code. A static OAUTHBEARER token and an SNI
override are code-only: `AuthConfig::sasl_oauthbearer` and
`TlsConfig::with_sni_hostname`.


## One configuration for every client

Security is set once on the `Kafka` handle. Every client built from it
(producer, transactional producer, consumer, share consumer, admin) connects
with it; clients that need other credentials use another handle.

```rust,compile
use krafka::Kafka;
use krafka::auth::{AuthConfig, TlsConfig};

let username = std::env::var("KAFKA_USER").expect("KAFKA_USER required");
let password = std::env::var("KAFKA_PASSWORD").expect("KAFKA_PASSWORD required");
let tls = TlsConfig::new().with_ca_cert("/etc/ssl/certs/kafka-ca.pem");

let kafka = Kafka::builder("kafka.prod.example.com:9093")
    .security(AuthConfig::sasl_scram_sha512(username, password).with_tls(tls))
    .connect()
    .await?;

let producer = kafka.producer().build().await?;
let txn = kafka.producer().build_transactional("my-txn-id").await?;
let consumer = kafka.consumer("prod-group").build().await?;
let admin = kafka.admin();
```

## Session reauthentication (KIP-368)

A connection's session lifetime is the shorter of the broker's
`SaslAuthenticate` v1 lifetime
([KIP-368](https://cwiki.apache.org/confluence/display/KAFKA/KIP-368%3A+Allow+SASL+Connections+to+Periodically+Re-Authenticate))
and the remaining lifetime of an OAuth token. Between 85% and 95% of it, the
next checkout opens a new connection and lets the old one drain; krafka does
not run a second SASL exchange on the same socket. An idle client may pass the
deadline without dialing. Without either limit nothing is replaced.

## Security practices

1. Use `SASL_SSL`, not `SASL_PLAINTEXT`.
2. Prefer SCRAM over PLAIN.
3. Keep certificate verification on; `TlsConfig::insecure()` is for development.
4. With a private CA that publishes revocation lists, check them:
   [`with_crl()`](#certificate-revocation).
5. Keep credentials in the environment or a secret manager, not in code.

krafka zeroizes credential state (PLAIN, SCRAM, OAUTHBEARER, MSK IAM signing)
on drop and redacts secrets in every `Debug` output, including the SASL
request and response types, so `tracing::debug!("{:?}", auth)` is safe.
Connecting over `SASL_PLAINTEXT` with `PLAIN` or `OAUTHBEARER` logs a warning
naming the mechanism and broker.

## Next steps

- [Cloud Platforms](@/docs/cloud.md): Amazon MSK, Azure Event Hubs, Google Managed Kafka, Confluent Cloud
- [Configuration](@/docs/configuration.md): every connection option
- [Troubleshooting](@/docs/troubleshooting.md): connection and authentication errors

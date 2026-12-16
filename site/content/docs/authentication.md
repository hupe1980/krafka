+++
title = "Authentication"
description = "Configure Kafka authentication in Rust with TLS, SCRAM, OAuth 2.0, OIDC or Amazon MSK IAM. Share bearer tokens and renew AWS credentials."
weight = 70

[extra]
slug_id = "authentication"
+++

## Overview

Use `SASL_SSL` for password, bearer token or MSK IAM authentication over TLS.
Use `SSL` with a client certificate for mutual TLS.

| Protocol | Encryption | Authentication |
|----------|------------|----------------|
| `PLAINTEXT` | No | No |
| `SSL` | Yes (TLS) | Optional (mTLS) |
| `SASL_PLAINTEXT` | No | Yes (SASL) |
| `SASL_SSL` | Yes (TLS) | Yes (SASL) |

GSSAPI (Kerberos) is not implemented; the reason is on the
[protocol page](@/docs/protocol.md#not-implemented).

### Supported SASL Mechanisms

| Mechanism | Description |
|-----------|-------------|
| PLAIN | Simple username/password |
| SCRAM-SHA-256 | Challenge-response with SHA-256 |
| SCRAM-SHA-512 | Challenge-response with SHA-512 |
| OAUTHBEARER | OAuth 2.0 bearer tokens (RFC 7628 / KIP-255) |
| AWS_MSK_IAM | AWS IAM authentication for MSK |

## Security Protocol Selection

```rust,compile
use krafka::auth::{AuthConfig, SecurityProtocol};

// Check what's configured
let config = AuthConfig::sasl_scram_sha256("user", "pass");
println!("Protocol: {}", config.security_protocol());
println!("Requires TLS: {}", config.requires_tls());
println!("Requires SASL: {}", config.requires_sasl());
```

### Adding TLS to any mechanism

Every mechanism composes with TLS through one method, `with_tls`:

| Before | After `with_tls(..)` |
|---|---|
| `PLAINTEXT` | `SSL` |
| `SASL_PLAINTEXT` | `SASL_SSL` |
| `SSL` / `SASL_SSL` | unchanged; the TLS settings are replaced |

```rust,compile
use krafka::auth::{AuthConfig, TlsConfig};

// SASL_SSL + SCRAM-SHA-512 with a private CA.
let tls = TlsConfig::new().with_ca_cert("/etc/kafka/ca.pem");
let config = AuthConfig::sasl_scram_sha512("username", "password").with_tls(tls);
```

## SASL Authentication

### SASL/PLAIN

Simple username/password authentication. **Always use with TLS in production!**

```rust,compile
use krafka::auth::AuthConfig;

// Without TLS (development only!)
let config = AuthConfig::sasl_plain("username", "password");

// With TLS (recommended for production)
use krafka::auth::TlsConfig;
let config = AuthConfig::sasl_plain("username", "password").with_tls(TlsConfig::new());
```

### SASL/SCRAM-SHA-256

Challenge-response authentication with SHA-256; the password itself is never sent.

```rust,compile
use krafka::auth::{AuthConfig, TlsConfig};

// Without TLS (development only!)
let config = AuthConfig::sasl_scram_sha256("username", "password");

// With TLS (recommended for production)
let config = AuthConfig::sasl_scram_sha256("username", "password").with_tls(TlsConfig::new());
```

### SASL/SCRAM-SHA-512

Challenge-response authentication with SHA-512.

```rust,compile
use krafka::auth::{AuthConfig, TlsConfig};

// Without TLS (development only!)
let config = AuthConfig::sasl_scram_sha512("username", "password");

// With TLS
let config = AuthConfig::sasl_scram_sha512("username", "password").with_tls(TlsConfig::new());
```

Every SCRAM exchange carries the `n,,` GS2 header, which is what Apache Kafka
brokers accept. Over `SASL_SSL` the TLS layer authenticates the broker.

### SCRAM Protocol Details

The SCRAM client implements RFC 5802 with:

- Salted Challenge-Response mechanism
- PBKDF2 key derivation with iteration count validation (4,096–1,000,000 range)
- HMAC signature verification
- Constant-time signature comparison (`subtle`)
- Secret zeroization on drop (`password`, `salted_password`, `server_signature`)
- Debug output redacts the password as `[REDACTED]`

### SASL/OAUTHBEARER

OAuth 2.0 bearer token authentication per [RFC 7628](https://datatracker.ietf.org/doc/html/rfc7628) and [KIP-255](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/75968876/KIP-255%2BOAuth%2BAuthentication%2Bvia%2BSASL%2BOAUTHBEARER).

```rust,compile
use krafka::auth::{AuthConfig, OAuthBearerToken};

// Basic token authentication
let config = AuthConfig::sasl_oauthbearer("your-jwt-token-here");

// With TLS (recommended for production)
use krafka::auth::TlsConfig;
let config = AuthConfig::sasl_oauthbearer("your-jwt-token-here").with_tls(TlsConfig::new());
```

#### With SASL Extensions

For brokers that read SASL extensions, such as Confluent Cloud's
`logicalCluster` and `identityPoolId` (see [Cloud Platforms](@/docs/cloud.md#confluent-cloud)):

```rust,compile
use krafka::auth::{AuthConfig, OAuthBearerToken};

// Create token with extensions
let token = OAuthBearerToken::new("your-jwt-token")
    .with_extension("logicalCluster", "lkc-abc123")
    .with_extension("identityPoolId", "pool-xyz789");

let config = AuthConfig::sasl_oauthbearer_token(token);

// Or with TLS
use krafka::auth::TlsConfig;
let config = AuthConfig::sasl_oauthbearer_token(OAuthBearerToken::new("your-jwt-token")
        .with_extension("logicalCluster", "lkc-abc123")).with_tls(TlsConfig::new());
```

#### Automatic Token Refresh via Provider

Connections share a token cache with proactive refresh. A provider is anything that
implements `CredentialProvider<OAuthBearerToken>`: an async closure, or your
own type.

**Closure provider (simplest)**

```rust,compile
use krafka::auth::{AuthConfig, OAuthBearerToken};

// Your OAuth client.
async fn fetch_access_token() -> krafka::Result<String> {
    Ok("jwt".to_string())
}

let config = AuthConfig::sasl_oauthbearer_provider(|| async {
    // Called on a cache miss or refresh
    let jwt = fetch_access_token().await?;
    Ok(OAuthBearerToken::new(jwt))
});
```

**Struct provider (when you need shared state)**

> Wrap secrets such as `client_secret` in `zeroize::Zeroizing<String>` so they
> are erased on drop. That does not redact them from `Debug`: give a struct that
> holds credentials a redacted `Debug`, or do not derive one.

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

**With TLS (production)**

```rust,compile
use krafka::auth::{AuthConfig, OAuthBearerToken, TlsConfig};

let config = AuthConfig::sasl_oauthbearer_provider(|| async { Ok(OAuthBearerToken::new("fresh-jwt")) }).with_tls(TlsConfig::new());
```

A foreground fetch uses the remaining connection deadline. Background refresh
uses the configured connection timeout.

If `OAuthBearerToken::with_lifetime_ms()` is set, krafka rejects a token that
is expired or within 30 seconds of expiry before the SASL handshake. Return
tokens with more than 30 seconds of lifetime left.

#### OAUTHBEARER Protocol Details

The implementation follows RFC 7628 GS2 framing:

- **Initial response**: `n,,\x01auth=Bearer <token>[\x01key=value]*\x01\x01`
- **Server success**: Empty response (0 bytes)
- **Server error**: JSON or text error message
- **Security**: Token zeroized on drop via `zeroize` crate
- **Debug safety**: Token redacted as `[REDACTED]` in Debug output
- **Extensions**: Arbitrary key-value pairs appended to the GS2 frame

### Built-in OIDC token provider (`oauth-oidc`)

With the `oauth-oidc` feature, krafka fetches access tokens itself:

```sh
cargo add krafka --features oauth-oidc
```

Choose how to authenticate to the token endpoint.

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

Prefer Basic when supported. For a service requiring `client_secret_post`,
use `.credentials(ClientCredentials::secret_post(secret)).client_id(id)`.
Omit `.client_id(id)` only if the endpoint explicitly accepts a bare secret.
Use `.form_parameter()` for extensions such as `audience`. The builder
rejects reserved grant, authentication and scope fields there.

**Client assertion (KIP-1258)** — the credential on the wire is a short-lived
signed JWT, and the private key stays with the workload:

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

When the workload already holds a JWT from its platform — a projected
Kubernetes service-account token, a SPIFFE JWT-SVID, a CI OIDC token — and the
identity provider trusts that issuer, exchange the JWT for an access token
with the RFC 7523 jwt-bearer grant. No client secret is provisioned:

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

The request carries `grant_type=urn:ietf:params:oauth:grant-type:jwt-bearer`
and `assertion`, plus `scope`, `client_id` and form parameters when set.
Client authentication is optional: add `.credentials(..)` when the provider
also requires the client to authenticate. The assertion comes from the same
sources as a client assertion, and krafka never signs it.

#### Sharing a bearer token

Use one cache per identity, audience and scope. A common issuer alone
does not make a Kafka token suitable for an HTTP service. If the registry
or catalog needs a different audience, build another provider for it.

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

Call `token()` for each request, even before Kafka connects. Clones share
a fetch and reuse the token until 30 seconds before expiry or for five
minutes if expiry is unknown. Kafka also refreshes in the background.

#### When the identity provider is down

A refresh that fails does not fail the caller while the cached token is
still valid. `token()` and every new broker connection keep getting the
cached token, the failure counts in `oauth_token_fetch_failures` and is
logged at `warn` without token text, and the provider is retried at most
once a second. A token with an expiry is served until that expiry. A token
without one is served for up to ten minutes after its fetch. After that the
provider error is returned.

`expose_token()` borrows the raw value. The token clears its own copy on
drop. Keep HTTP headers out of logs and redirects to other hosts.

#### Assertion sources

krafka does not sign an assertion (it adds no RSA or ECDSA dependency). A
client assertion and a jwt-bearer grant assertion are both read from one of
these sources:

| Source | Use it when |
|--------|-------------|
| `AssertionSource::file(path)` | A sidecar writes and rotates the assertion — SPIFFE, Vault, a projected Kubernetes service-account token. Re-read on **every** token request, so rotation needs no restart. Mirrors Kafka's own `sasl.oauthbearer.assertion.file`. |
| `AssertionSource::provider(p)` | You sign it yourself with whatever JWT library you already depend on; `p` is an async closure or a `CredentialProvider<String>`. |
| `AssertionSource::fixed(jwt)` | Tests and short-lived jobs only — assertions are meant to be short-lived, so a static one becomes a permanent auth failure once it expires. |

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

- **`https` is required.** A plain-`http` token endpoint is rejected at build
  time.
- **Errors include the HTTP status and known RFC 6749 §5.2 codes** such as
  `invalid_client`. Free-form descriptions may contain secrets and are omitted.
- **`expires_in` drives refresh.** The cache keeps the token until 30 seconds
  before it expires. `expires_in` may be a JSON integer or a string of digits
  (`"3600"`). An explicit non-positive, overflowing or otherwise shaped value
  fails the fetch.
- **Without `expires_in`, a JWT's `exp` sets the lifetime.** The claim is read
  from the access token's payload without verifying the signature and is used
  only when it lies within the next 24 hours. It schedules the refresh and
  grants nothing; the broker still validates the token. An opaque token, or an
  `exp` outside that window, is refreshed every five minutes.
- **The response is capped at 1 MiB while it is read.** A larger body fails the
  fetch after at most that much has been read.
- **Secrets are redacted in `Debug`.** That includes the protocol layer:
  `SaslAuthenticateRequest` and `SaslAuthenticateResponse` report a byte count
  rather than their `auth_bytes`, which for SASL/PLAIN is
  `\0username\0password` and for OAUTHBEARER is the bearer token.
- **Secrets are zeroized on drop**, in krafka's buffers: the client secret,
  the `client_id:secret` Basic credential and its encoding, the assertion, the
  form body (sized once, so no reallocation leaves a copy), the HTTP request
  buffer, the response body and the access token. Copies inside rustls, the
  crypto backend and the socket's read buffer are not zeroized.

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

`ca_cert_pem(pem)` takes the bundle from memory. The rule is the Kafka path's:
`ca_cert` and `ca_cert_pem` pin (only that bundle is trusted),
`native_roots()` (with the `native-tls-roots` feature) uses the platform store,
and the two together add up. The HTTPS client selects its crypto provider the
same way as the Kafka connections.

## TLS/SSL Encryption

### Crypto backend

krafka's TLS is `rustls`, which needs a crypto backend. `ring` is the default;
`rustls-aws-lc-rs` selects aws-lc-rs, which adds post-quantum key exchange and
compiles C (`aws-lc-sys`):

```sh
cargo add krafka --no-default-features --features rustls-aws-lc-rs
```

The two features are additive. With both enabled (for example with
`--all-features`), aws-lc-rs is used. krafka passes the provider explicitly on
every path, certificate verification included.

To pick the backend for the whole process, including krafka, install one before
opening any connection:

```rust,compile
rustls::crypto::aws_lc_rs::default_provider()
    .install_default()
    .expect("crypto provider already installed");
```

### Key exchange and post-quantum

The TLS 1.3 ClientHello offers these groups in preference order.

| Backend | Groups offered | Post-quantum |
|---|---|---|
| `ring` (default) | X25519, secp256r1, secp384r1 | no |
| `rustls-aws-lc-rs` | X25519MLKEM768, X25519, secp256r1, secp384r1 | yes, preferred |

With aws-lc-rs the first ClientHello carries a hybrid X25519MLKEM768 share, so a
broker that accepts it negotiates it without a retry; a broker that does not falls back to X25519. A ClientHello with the
hybrid share is over 1 KB larger, and some middleboxes mishandle a ClientHello
split across TCP segments.

To opt out, or to choose other groups, install a process-default provider; krafka
uses an installed provider before its own:

```rust,compile
use rustls::crypto::{CryptoProvider, aws_lc_rs};

CryptoProvider {
    kx_groups: vec![aws_lc_rs::kx_group::X25519],
    ..aws_lc_rs::default_provider()
}
.install_default()
.expect("crypto provider already installed");
```

### Basic TLS

Use Mozilla's root certificates for server verification:

```rust,compile
use krafka::auth::{AuthConfig, TlsConfig};

let config = AuthConfig::ssl(TlsConfig::new());
```

### Custom CA Certificate

For self-signed or private CA certificates:

```rust,compile
use krafka::auth::TlsConfig;

let tls_config = TlsConfig::new()
    .with_ca_cert("/path/to/ca.pem");
```

`with_ca_cert()` **pins** the trust store to the provided CA bundle: the default WebPKI (Mozilla) roots are not loaded, as with Java's `ssl.truststore.location` and librdkafka's `ssl.ca.location`.

### Native Platform Trust Stores

By default, krafka uses compiled-in `webpki-roots`. To use the operating system trust store on macOS, Windows, or Linux, enable the `native-tls-roots` feature and opt in explicitly:

```sh
cargo add krafka --features native-tls-roots
```

```rust,compile
use krafka::auth::TlsConfig;

let tls_config = TlsConfig::new()
    .with_native_roots();
```

You can combine `with_native_roots()` and `with_ca_cert()` to trust both platform roots and an additional private CA bundle.

### Mutual TLS (mTLS)

Client certificate authentication:

```rust,compile
use krafka::auth::TlsConfig;

let tls_config = TlsConfig::new()
    .with_ca_cert("/path/to/ca.pem")
    .with_client_cert("/path/to/client.pem", "/path/to/client-key.pem");
```

#### From memory

Material from a secret manager or a control plane does not need a file. Pass
the PEM itself (the Java client's `ssl.truststore.certificates`,
`ssl.keystore.certificate.chain` and `ssl.keystore.key`; librdkafka's
`ssl.ca.pem`, `ssl.certificate.pem` and `ssl.key.pem`):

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

The chain holds certificates only, leaf first. The key is taken by value
(`Vec<u8>`, or `String::into_bytes()`) and zeroized when the config is dropped;
copies your code keeps are yours to wipe.
`with_ca_cert_pem` pins as `with_ca_cert` does. Each setter replaces the other
kind: one CA bundle, one client identity.

**Rotating material** comes from a provider instead. It is called when the
client is built and on every [reload](#certificate-rotation-kip-1288), never per
connection:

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

A provider that fails, panics or takes longer than `request_timeout` fails the
client build; on a reload it leaves the previous identity in use. Key material
never appears in `Debug` output.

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

The key must be PEM `ENCRYPTED PRIVATE KEY`: PKCS#8 PBES2 with PBKDF2
(HMAC-SHA-2) or scrypt, and AES-CBC. That is what OpenSSL 1.1+ writes by
default, for example with `openssl genpkey … -aes256`. Other formats fail with
an error naming the conversion:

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

The passphrase applies to a key from any source. It stays in memory for the
life of the config, because [certificate rotation](#certificate-rotation-kip-1288)
parses the key again, and is zeroized when the config is dropped. An identity
from a provider may carry its own (`TlsIdentity::with_key_password`), which
takes precedence. A passphrase with no client certificate and key configured is
a configuration error.

The PEM contents and the decrypted key are zeroized in krafka's buffers.
The PEM parser's working buffer, rustls's copy of the key and the crypto
backend's parsed key are freed without zeroizing; that is outside krafka's
control.

### SNI Hostname

For servers behind load balancers or proxies:

```rust,compile
use krafka::auth::TlsConfig;

let tls_config = TlsConfig::new().with_sni_hostname("kafka.example.com");
```

### Certificate rotation (KIP-1288)

Certificates rotated by cert-manager, Vault or an SDS sidecar are picked up
without restarting the process (KIP-1288), on demand or on a timer. A reload
reads files again and calls a client identity provider once.

**Event-driven** — call `refresh_tls()` on the `Kafka` handle when your
watcher fires:

```rust,compile
// inotify fired, the secret volume was remounted, the sidecar signalled …
kafka.refresh_tls().await?;
```

**Unattended** — reload on a timer:

```rust,compile
use krafka::Kafka;
use std::time::Duration;

let kafka = Kafka::builder("broker:9093")
    .tls_reload_interval(Some(Duration::from_secs(3600)))
    .connect()
    .await?;
```

Both paths behave the same way:

- **Existing TLS sessions are unaffected.** Only connections opened after a
  successful reload use the new material.
- **A failed reload keeps the old certificates.** `refresh_tls()` returns the
  error; the timer logs it as a warning and retries on the next tick.
- **No-op without TLS.** Nothing to reload.

Every client built from the handle shares its pool, so one reload rotates
certificates for all of them.

### Skip Verification (Development Only)

**Never use in production!**

```rust,compile
use krafka::auth::TlsConfig;

let tls_config = TlsConfig::insecure();
```

## AWS MSK IAM Authentication

For AWS Managed Streaming for Apache Kafka using IAM authentication:

> **Binary Size Note**: The `aws-msk` feature adds the AWS SDK, which increases binary size
> by approximately 2-3 MB (release build). If binary size is critical, use
> `AwsMskIamCredentials::from_env()` which works without the `aws-msk` feature.

### From Environment Variables

```rust,compile
use krafka::auth::{AuthConfig, AwsMskIamCredentials};

// Load from AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN, AWS_REGION
let creds = AwsMskIamCredentials::from_env()?;
let config = AuthConfig::aws_msk_iam_with_credentials(creds);
```

Environment variables used:
- `AWS_ACCESS_KEY_ID` - Required
- `AWS_SECRET_ACCESS_KEY` - Required
- `AWS_SESSION_TOKEN` - Optional (for temporary credentials)
- `AWS_REGION` or `AWS_DEFAULT_REGION` - Required

#### When the region comes from your own configuration

If the keys live in the environment but the region comes from a config file or a
secret manager, use `from_env_with_region`, which neither reads nor requires
`AWS_REGION`:

```rust,compile
use krafka::auth::{AuthConfig, AwsMskIamCredentials};

let configured_region = "eu-central-1"; // from your configuration
let creds = AwsMskIamCredentials::from_env_with_region(configured_region)?;
let config = AuthConfig::aws_msk_iam_with_credentials(creds);
```

To re-region a credential you already have, use `with_region`:

```rust,compile
use krafka::auth::AwsMskIamCredentials;

let creds = AwsMskIamCredentials::from_env()?.with_region("eu-central-1");
```

Do not rebuild the credential through `new` to change one field:
`secret_access_key` and `session_token` cannot be read back, so the rebuilt
credential has no session token, and temporary credentials (assumed role,
instance profile, EKS web identity) then fail SigV4 verification at connect.

### From the AWS SDK Default Chain

Enable `aws-msk`. The first connection resolves the SDK region from the
environment, shared profile or instance metadata. When none resolves, the
connection fails with `KrafkaError::Config` and the message "no AWS region:
set AWS_REGION or a region in the AWS profile". Supply the cluster region
explicitly when it differs from the deployment region.

```rust,compile
use krafka::auth::AuthConfig;

let discovered = AuthConfig::aws_msk_iam_auto();
let explicit = AuthConfig::aws_msk_iam_default_chain("us-east-1");
```

Each connection signs a fresh request. Clones of the same configuration
share a credential lookup. The next dial refreshes credentials with one
minute or less remaining. Credentials without expiry are checked again
after five minutes. When a refresh fails, for example while STS is
unreachable, dials keep using the cached credentials until they expire, or
for up to ten minutes after the lookup when they have no expiry. The failure
is logged at `warn` without credential text, and the chain is retried at
most once a second. With nothing valid left, the dial fails and the next one
retries.
`AwsMskIamCredentials::from_default_chain(...).await` returns a single snapshot.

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
`AWS_CONTAINER_CREDENTIALS_FULL_URI` and `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE`.
The SDK uses that file to authenticate to the agent. Only the resulting STS
session token is part of the signed MSK request. Never copy the projected
token to `AWS_SESSION_TOKEN`. Environment credentials, shared profiles and
web identity (IRSA) take precedence over container credentials. Remove
unintended sources and restrict pod access to node metadata. Set
`AWS_EC2_METADATA_DISABLED=true` to disable the SDK's EC2 fallback.

**Does the role session name have to stay fixed?** Kafka compares principals
during reauthentication on an existing socket.
[EKS can generate a different STS session name](https://docs.aws.amazon.com/eks/latest/APIReference/API_auth_AssumeRoleForPodIdentity.html)
and [AWS documents the resulting failure](https://github.com/aws/aws-msk-iam-auth/blob/main/README.md).
Krafka replaces a connection due for renewal on its next checkout. Each
new socket authenticates independently. No extra AssumeRole step or fixed
session name is needed for this path. Keep the intended role and permissions
consistent across renewals. A session name is separate from the Kafka group ID.

### With Explicit Credentials (Development Only)

For development or testing, you can provide credentials directly:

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

For STS, IRSA, ECS and EC2, use the [cached AWS SDK chain](#from-the-aws-sdk-default-chain).
Use a custom provider when you control rotation. Kafka calls it once per
new connection, so cache expensive lookups inside the provider.

```rust,compile
use krafka::auth::{AuthConfig, AwsMskIamCredentials};

let config = AuthConfig::aws_msk_iam_provider(|| async {
    AwsMskIamCredentials::from_env_with_region("us-east-1")
});
```

### MSK IAM Protocol Details

The implementation uses AWS Signature v4 signing:

- **Service Name**: `kafka-cluster`
- **Action**: `kafka-cluster:Connect`  
- **Payload Format**: JSON with a presigned query, signing only `host`. Success requires a version `2020_10_22` reply with a nonempty `request-id`.
- **TLS Required**: Always uses SASL_SSL (TLS is mandatory)
- **Region-Aware**: Credentials are scoped to AWS region
- **Clock Skew**: Authentication uses the system clock. On recognized SigV4
    clock-skew failures, reconnects apply a best-effort correction capped at
    +/-300 seconds; larger drift should be fixed with NTP or host time sync.

## Configuration Options

### TlsConfig

| Option | Type | Description |
|--------|------|-------------|
| CA bundle | path or PEM | `with_ca_cert(path)` or `with_ca_cert_pem(pem)`; `ca_cert_path()` reads back a path |
| Client identity | paths, PEM, or provider | `with_client_cert(cert, key)`, `with_client_cert_pem(chain, key)` or `with_client_identity_provider(p)`; `client_cert_path()` / `client_key_path()` read back paths |
| `client_key_password` | `Option<Zeroizing<String>>` | Passphrase for an encrypted client key (`tls-encrypted-keys` feature); redacted in `Debug` |
| `use_native_roots` | `bool` | Whether to load root certificates from the platform trust store |
| `verify_server_cert` | `bool` | Whether to verify server certificates (default: true) |
| `sni_hostname` | `Option<String>` | SNI hostname for TLS handshake |
| `alpn_protocols` | `Vec<Vec<u8>>` | ALPN protocol names to advertise (default: empty) |

#### ALPN Protocol Negotiation

Some environments (service meshes, load balancers like Envoy or AWS ALB) require ALPN for protocol multiplexing. Use `with_kafka_alpn()` as a convenience or `with_alpn_protocols()` for custom protocols:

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

## Client Authentication

Security is a connection setting: it is set once on the `Kafka` handle, and
every client built from that handle — producer, transactional producer,
consumer, share consumer and admin client — connects with it. TLS upgrade and
SASL handshake happen during connection establishment.

```rust,compile
use krafka::Kafka;
use krafka::auth::{AuthConfig, TlsConfig};

let kafka = Kafka::builder("broker:9093")
    .security(AuthConfig::sasl_scram_sha512("username", "password").with_tls(TlsConfig::new()))
    .connect()
    .await?;

let producer = kafka.producer().build().await?;
let txn = kafka.producer().build_transactional("my-txn-id").await?;
let consumer = kafka.consumer("my-group").build().await?;
let admin = kafka.admin();
```

Clients that need different credentials use different handles.

## Session Reauthentication (KIP-368)

Krafka uses the shorter of the positive lifetime in `SaslAuthenticate` v1
([KIP-368](https://cwiki.apache.org/confluence/display/KAFKA/KIP-368%3A+Allow+SASL+Connections+to+Periodically+Re-Authenticate))
and the remaining lifetime of a resolved OAuth token. Either limit can
apply on its own. Without either limit there is no scheduled replacement.

The pool chooses a renewal point between 85% and 95% of that interval.
At the next checkout after that point it opens a new connection and lets
pending requests on the old socket drain. An idle client can therefore
go past the deadline without dialing. This applies to data and coordination
connections. Krafka does not run a second SASL exchange on the same socket.

## Security Best Practices

1. **Use TLS** — `SASL_SSL` rather than `SASL_PLAINTEXT`.
2. **Prefer SCRAM over PLAIN** — the password is not sent.
3. **Keep certificate verification on** — never `TlsConfig::insecure()` in production.
4. **Keep credentials out of code** — environment variables or a secret manager.

What krafka does on its side:

- **Zeroization** — credential state (`PlainCredentials`, `ScramCredentials`,
  `OAuthBearerToken`, SCRAM and MSK IAM signing state) is zeroized on drop;
  SASL PLAIN auth bytes are zeroized after they are sent.
- **Redacted `Debug`** — credential types redact secrets, so
  `tracing::debug!("{:?}", auth)` is safe. `just secret-debug` fails when a type
  under `src/` derives `Debug` with a field named like a credential.
- **Cleartext warning** — a connect over `SASL_PLAINTEXT` with a mechanism that
  sends a reusable credential (`PLAIN`, `OAUTHBEARER`) logs a `tracing::warn!`
  naming the mechanism and the broker. SCRAM is not warned about.

## Example: Production Configuration

```rust,compile
use krafka::Kafka;
use krafka::auth::{AuthConfig, TlsConfig};

let username = std::env::var("KAFKA_USER").expect("KAFKA_USER required");
let password = std::env::var("KAFKA_PASSWORD").expect("KAFKA_PASSWORD required");
let tls = TlsConfig::new().with_ca_cert("/etc/ssl/certs/kafka-ca.pem");

// SCRAM-SHA-512 over TLS, shared by every client of the handle.
let kafka = Kafka::builder("kafka.prod.example.com:9093")
    .security(AuthConfig::sasl_scram_sha512(username, password).with_tls(tls))
    .connect()
    .await?;
let producer = kafka.producer().build().await?;
let consumer = kafka.consumer("prod-group").build().await?;
```

## Next Steps

- [Producer Guide](@/docs/producer.md) - Configure authenticated producers
- [Consumer Guide](@/docs/consumer.md) - Configure authenticated consumers
- [Configuration Reference](@/docs/configuration.md) - All connection options

//! Built-in OIDC token provider for SASL/OAUTHBEARER.
//!
//! Implements the OAuth 2.0 `client_credentials` grant against an OIDC token
//! endpoint — the flow Apache Kafka added in KIP-768 and `librdkafka` exposes
//! as `sasl.oauthbearer.method=oidc` — plus the RFC 7523 **client assertion**
//! variant (KIP-1258) and the RFC 7523 **jwt-bearer grant** (KIP-1139).
//!
//! [`OidcTokenProvider`] is a [`CredentialProvider`]
//! of OAUTHBEARER tokens: an HTTPS POST, form encoding, JSON parsing and
//! `expires_in` arithmetic, so an application does not write its own OAuth
//! client.
//!
//! # Token endpoint authentication
//!
//! | Method | Config | What is sent |
//! |---|---|---|
//! | Client secret (KIP-768) | [`ClientCredentials::secret`] | HTTP Basic `client_id:client_secret` |
//! | Form secret | [`ClientCredentials::secret_post`] | Request body with optional client ID |
//! | Client assertion (KIP-1258, RFC 7523) | [`ClientCredentials::assertion`] | `client_assertion_type` + a signed JWT |
//!
//! With a client assertion the credential on the wire is a short-lived
//! signature, and the private key never leaves the workload.
//!
//! # Token grant
//!
//! | Grant | Config | What is sent |
//! |---|---|---|
//! | Client credentials (default) | [`OidcTokenProviderBuilder::credentials`] | `grant_type=client_credentials` |
//! | jwt-bearer (KIP-1139, RFC 7523 §2.1) | [`OidcTokenProviderBuilder::jwt_bearer`] | `grant_type=urn:ietf:params:oauth:grant-type:jwt-bearer` + `assertion` |
//!
//! The jwt-bearer grant exchanges a JWT the workload already holds — a
//! projected Kubernetes service-account token, a SPIFFE JWT-SVID, a CI OIDC
//! token — for an access token, so no client secret is provisioned. Client
//! authentication is optional with it.
//!
//! # Token lifetime
//!
//! `expires_in` is read as a JSON integer or a string of decimal digits.
//! Without it, the `exp` claim of a JWT access token sets the lifetime when it
//! lies within the next 24 hours. The claim is not verified: it only
//! schedules the refresh, and the broker still validates the token. Otherwise
//! the token is refreshed every five minutes.
//!
//! # No cryptography dependency
//!
//! krafka does **not** sign an assertion; the choice of RSA/ECDSA
//! implementation stays with the application. A signed JWT, for client
//! authentication or for the jwt-bearer grant, is *sourced*:
//!
//! - [`AssertionSource::file`] — read from disk on every token request, so a
//!   SPIFFE agent, a Vault sidecar or a projected Kubernetes service-account
//!   token can rotate it without a restart. Same as Kafka's
//!   `sasl.oauthbearer.assertion.file`.
//! - [`AssertionSource::provider`] — you produce the JWT, signing it with
//!   whatever library you already depend on.
//!
//! # Example
//!
//! ```rust,no_run
//! use krafka::auth::{AuthConfig, oidc::{AssertionSource, ClientCredentials, OidcTokenProvider}};
//! use std::time::Duration;
//!
//! # fn example() -> Result<(), krafka::error::KrafkaError> {
//! // Client secret (KIP-768).
//! let provider = OidcTokenProvider::builder("https://idp.example.com/oauth2/token")
//!     .credentials(ClientCredentials::secret("my-client-id", "my-client-secret"))
//!     .scope("kafka:write")
//!     .build()?;
//!
//! // Or a sidecar-issued assertion (KIP-1258).
//! let provider = OidcTokenProvider::builder("https://idp.example.com/oauth2/token")
//!     .credentials(ClientCredentials::assertion(
//!         AssertionSource::file("/var/run/secrets/oauth/assertion.jwt"),
//!     ))
//!     .client_id("my-client-id")
//!     .request_timeout(Duration::from_secs(10))
//!     .build()?;
//!
//! // Or exchange the pod's service-account token (KIP-1139).
//! let provider = OidcTokenProvider::builder("https://idp.example.com/oauth2/token")
//!     .jwt_bearer(AssertionSource::file(
//!         "/var/run/secrets/tokens/kafka-token",
//!     ))
//!     .scope("kafka")
//!     .build()?;
//!
//! let auth = AuthConfig::sasl_oauthbearer_provider(provider).with_tls(krafka::auth::TlsConfig::new());
//! # let _ = auth;
//! # Ok(())
//! # }
//! ```

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tracing::debug;
use zeroize::Zeroizing;

use crate::error::{KrafkaError, Result};
use crate::http::{HttpClient, base64_encode};

use super::TlsConfig;
use super::oauthbearer::OAuthBearerToken;
use super::{CredentialProvider, ErasedCredentialProvider};

/// RFC 7523 §2.2 client-assertion type, sent verbatim as a form parameter.
const JWT_BEARER_ASSERTION_TYPE: &str = "urn:ietf:params:oauth:client-assertion-type:jwt-bearer";

/// RFC 7523 §2.1 authorization grant type (KIP-1139).
const JWT_BEARER_GRANT_TYPE: &str = "urn:ietf:params:oauth:grant-type:jwt-bearer";

/// Form keys the builder sets itself and a form parameter may not repeat.
const RESERVED_FORM_KEYS: [&str; 7] = [
    "grant_type",
    "assertion",
    "client_id",
    "client_secret",
    "client_assertion",
    "client_assertion_type",
    "scope",
];

/// Largest encoded JWT payload read for its `exp` claim, in bytes.
const MAX_JWT_PAYLOAD_BYTES: usize = 8 * 1024;

/// Latest `exp` accepted as a token lifetime, in seconds from now.
const MAX_JWT_EXP_HORIZON_SECS: i64 = 24 * 60 * 60;

/// Largest token-endpoint response body accepted, in bytes.
///
/// A token response is a small JSON object; real ones run to a few kilobytes
/// even with a large JWT. The HTTP client enforces the cap while reading, so a
/// hostile or misconfigured endpoint — or an HTML error page from a captive
/// portal — cannot make it buffer more on every reconnect.
const MAX_TOKEN_RESPONSE_BYTES: usize = 1024 * 1024;

/// Largest assertion file accepted, in bytes.
///
/// A JWT that does not fit in 64 KiB is not a JWT. Bounding the read means a
/// mis-pointed path (a log file, a device node) fails fast instead of pulling
/// an arbitrary amount of data into memory on every token request.
const MAX_ASSERTION_FILE_BYTES: u64 = 64 * 1024;

/// Where a signed JWT comes from: a client assertion (KIP-1258) or a
/// jwt-bearer grant assertion (KIP-1139), both RFC 7523.
///
/// krafka never signs the assertion itself — see the [module docs](self) for
/// why.
#[derive(Clone)]
pub struct AssertionSource(Source);

#[derive(Clone)]
enum Source {
    File(PathBuf),
    Static(Zeroizing<String>),
    Provider(Arc<dyn ErasedCredentialProvider<String>>),
}

impl std::fmt::Debug for AssertionSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            Source::File(path) => f.debug_tuple("File").field(path).finish(),
            Source::Static(_) => f.debug_tuple("Static").field(&"[REDACTED]").finish(),
            Source::Provider(_) => f.write_str("Provider(<fn>)"),
        }
    }
}

impl AssertionSource {
    /// Read the JWT from a file, on **every** token request.
    ///
    /// A SPIFFE agent, Vault sidecar or projected Kubernetes service-account
    /// token rewrites the file as the assertion rotates; re-reading picks up
    /// each new value. Surrounding whitespace is trimmed.
    pub fn file(path: impl Into<PathBuf>) -> Self {
        Self(Source::File(path.into()))
    }

    /// A fixed, pre-signed JWT. Only useful for tests and short-lived jobs:
    /// a static assertion fails authentication once it expires.
    pub fn fixed(jwt: impl Into<String>) -> Self {
        Self(Source::Static(Zeroizing::new(jwt.into())))
    }

    /// Produce the JWT on demand, signing it however you like. Called on
    /// every token request, so it must be cheap or cache.
    pub fn provider(provider: impl CredentialProvider<String> + 'static) -> Self {
        Self(Source::Provider(Arc::new(provider)))
    }

    /// Resolve the current signed JWT.
    async fn resolve(&self) -> Result<Zeroizing<String>> {
        match &self.0 {
            Source::Static(jwt) => Ok(jwt.clone()),
            Source::Provider(provider) => Ok(Zeroizing::new(provider.credentials_erased().await?)),
            Source::File(path) => {
                let metadata = tokio::fs::metadata(path).await.map_err(|e| {
                    KrafkaError::auth(format!(
                        "cannot stat assertion file {}: {e}",
                        path.display()
                    ))
                })?;
                if metadata.len() > MAX_ASSERTION_FILE_BYTES {
                    return Err(KrafkaError::auth(format!(
                        "assertion file {} is {} bytes, above the {MAX_ASSERTION_FILE_BYTES} \
                         byte limit; a JWT is never this large, so this path is probably wrong",
                        path.display(),
                        metadata.len()
                    )));
                }
                let raw = tokio::fs::read_to_string(path).await.map_err(|e| {
                    KrafkaError::auth(format!(
                        "cannot read assertion file {}: {e}",
                        path.display()
                    ))
                })?;
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    // A sidecar that truncates before rewriting produces this
                    // for a few milliseconds. Naming it beats a token endpoint
                    // answering `invalid_client` with no context.
                    return Err(KrafkaError::auth(format!(
                        "assertion file {} is empty; if a sidecar rotates it, \
                         this is the truncate-then-write window and the next attempt \
                         should succeed",
                        path.display()
                    )));
                }
                Ok(Zeroizing::new(trimmed.to_string()))
            }
        }
    }
}

/// How the client authenticates to the OIDC **token endpoint**.
///
/// This is distinct from how it authenticates to Kafka: the result of each
/// method is an access token, and that token is what SASL/OAUTHBEARER carries.
///
/// `Debug` redacts the secret. `Zeroizing` scrubs memory on drop but its own
/// `Debug` delegates to the inner `String`, so a derived impl here would print
/// the client secret into any log line that formatted the config — which is
/// how credentials end up in log aggregators.
#[derive(Clone)]
pub enum ClientCredentials {
    /// `client_secret_basic` (KIP-768): the client ID and secret are sent as
    /// HTTP Basic credentials.
    Secret {
        /// OAuth client ID.
        client_id: String,
        /// OAuth client secret.
        client_secret: Zeroizing<String>,
    },
    /// `private_key_jwt` / client assertion (KIP-1258, RFC 7523): a signed JWT
    /// is sent instead of a shared secret.
    Assertion {
        /// Where the signed JWT comes from.
        source: AssertionSource,
    },
    /// Send the secret in the form body instead of an HTTP Basic header.
    SecretPost {
        /// OAuth client secret.
        client_secret: Zeroizing<String>,
    },
}

impl std::fmt::Debug for ClientCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Secret { client_id, .. } => f
                .debug_struct("Secret")
                .field("client_id", client_id)
                .field("client_secret", &"[REDACTED]")
                .finish(),
            Self::SecretPost { .. } => f.write_str("SecretPost([REDACTED])"),
            Self::Assertion { source } => {
                f.debug_struct("Assertion").field("source", source).finish()
            }
        }
    }
}

impl ClientCredentials {
    /// Authenticate with a client ID and secret (`client_secret_basic`).
    pub fn secret(client_id: impl Into<String>, client_secret: impl Into<String>) -> Self {
        Self::Secret {
            client_id: client_id.into(),
            client_secret: Zeroizing::new(client_secret.into()),
        }
    }

    /// Send a secret in the request body for endpoints that require it.
    /// Set [`OidcTokenProviderBuilder::client_id`] for `client_secret_post`.
    /// Omit the ID only for services that explicitly accept a bare secret.
    /// Prefer [`Self::secret`] when the endpoint supports Basic.
    pub fn secret_post(client_secret: impl Into<String>) -> Self {
        Self::SecretPost {
            client_secret: Zeroizing::new(client_secret.into()),
        }
    }

    /// Authenticate with a signed client assertion (RFC 7523, KIP-1258).
    pub fn assertion(source: AssertionSource) -> Self {
        Self::Assertion { source }
    }
}

/// A [`CredentialProvider`] of OAUTHBEARER tokens, fetched from an OIDC
/// token endpoint using the `client_credentials` grant, or the jwt-bearer
/// grant when [`OidcTokenProviderBuilder::jwt_bearer`] is set.
///
/// Each direct [`CredentialProvider::credentials`] call performs one exchange.
/// Use [`Self::into_cache`] for shared access or
/// [`AuthConfig::sasl_oauthbearer_provider`](super::AuthConfig::sasl_oauthbearer_provider)
/// for Kafka alone.
pub struct OidcTokenProvider {
    credentials: Option<ClientCredentials>,
    jwt_bearer: Option<AssertionSource>,
    client_id: Option<String>,
    scope: Option<String>,
    form_parameters: Vec<(String, String)>,
    sasl_extensions: Vec<(String, String)>,
    http: HttpClient,
}

impl std::fmt::Debug for OidcTokenProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OidcTokenProvider")
            .field("credentials", &self.credentials)
            .field("jwt_bearer", &self.jwt_bearer)
            .field("client_id", &self.client_id)
            .field("form_parameters", &self.form_parameters.len())
            .field("sasl_extensions", &self.sasl_extensions.len())
            .finish()
    }
}

impl OidcTokenProvider {
    /// Start building a provider for `token_endpoint`.
    pub fn builder(token_endpoint: impl Into<String>) -> OidcTokenProviderBuilder {
        OidcTokenProviderBuilder {
            token_endpoint: token_endpoint.into(),
            credentials: None,
            jwt_bearer: None,
            client_id: None,
            scope: None,
            form_parameters: Vec::new(),
            sasl_extensions: Vec::new(),
            request_timeout: None,
            trust: TlsConfig::new(),
        }
    }

    /// Share a renewable token with application code and Kafka.
    /// Calling [`CredentialProvider::credentials`] directly bypasses caching.
    pub fn into_cache(self) -> super::OAuthTokenCache {
        super::OAuthTokenCache::new(self)
    }

    /// Build the `application/x-www-form-urlencoded` request body and the
    /// optional `Authorization` header for one token request.
    ///
    /// Every buffer that holds the client secret or the assertion is sized
    /// exactly before it is written, so no reallocation frees a copy, and is
    /// zeroized on drop.
    async fn build_request(&self) -> Result<(Zeroizing<String>, Option<Zeroizing<String>>)> {
        let mut pairs: Vec<(&str, &str)> = Vec::with_capacity(8);
        let grant;
        match &self.jwt_bearer {
            None => pairs.push(("grant_type", "client_credentials")),
            Some(source) => {
                grant = source.resolve().await?;
                pairs.push(("grant_type", JWT_BEARER_GRANT_TYPE));
                pairs.push(("assertion", &grant));
            }
        }

        let jwt;
        let auth_header = match &self.credentials {
            None => None,
            Some(ClientCredentials::Secret {
                client_id,
                client_secret,
            }) => {
                // RFC 6749 §2.3.1: the client id and secret are form-urlencoded
                // *before* being joined and base64'd, so a secret containing
                // `:` cannot be misread as a field separator.
                let mut raw = Zeroizing::new(String::with_capacity(
                    form_urlencoded_len(client_id) + 1 + form_urlencoded_len(client_secret),
                ));
                form_urlencode_into(&mut raw, client_id);
                raw.push(':');
                form_urlencode_into(&mut raw, client_secret);
                // `base64_encode` allocates its output at its exact length.
                let encoded = Zeroizing::new(base64_encode(raw.as_bytes()));
                let mut header = Zeroizing::new(String::with_capacity(6 + encoded.len()));
                header.push_str("Basic ");
                header.push_str(&encoded);
                Some(header)
            }
            Some(ClientCredentials::SecretPost { client_secret }) => {
                pairs.push(("client_secret", client_secret));
                None
            }
            Some(ClientCredentials::Assertion { source }) => {
                jwt = source.resolve().await?;
                pairs.push(("client_assertion_type", JWT_BEARER_ASSERTION_TYPE));
                pairs.push(("client_assertion", &jwt));
                None
            }
        };

        // `client_id` is optional alongside an assertion (the `sub`/`iss`
        // claims usually carry it) and redundant alongside Basic auth, but some
        // providers require it in the body either way.
        if let Some(client_id) = &self.client_id {
            pairs.push(("client_id", client_id));
        }
        if let Some(scope) = &self.scope {
            pairs.push(("scope", scope));
        }
        for (key, value) in &self.form_parameters {
            pairs.push((key, value));
        }

        Ok((encode_form(&pairs), auth_header))
    }

    async fn fetch_token(&self) -> Result<OAuthBearerToken> {
        let (form, auth_header) = self.build_request().await?;

        // Include transport latency in the lease so a slow response cannot
        // extend the token beyond its advertised lifetime.
        let requested_at = std::time::SystemTime::now();
        let response = self
            .http
            .post_form(form.as_bytes(), auth_header.as_ref().map(|h| h.as_str()))
            .await?;

        if !(200..300).contains(&response.status) {
            return Err(status_error(
                &self.http.authority(),
                response.status,
                &response.body,
            ));
        }

        let mut parsed: TokenResponse = serde_json::from_slice(&response.body).map_err(|e| {
            KrafkaError::auth(format!(
                "invalid OAuth token response at line {}, column {}",
                e.line(),
                e.column()
            ))
        })?;

        if parsed.access_token.is_empty() {
            return Err(KrafkaError::auth(
                "token endpoint returned an empty access_token",
            ));
        }

        // Moves the buffer out without copying; the token zeroizes it on drop.
        let mut token = OAuthBearerToken::new(std::mem::take(&mut *parsed.access_token));

        match parsed.expires_in {
            Some(seconds) if seconds > 0 => {
                let now_ms = requested_at
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_err(|_| KrafkaError::auth("system clock predates Unix epoch"))?
                    .as_millis();
                let expiry_ms = i64::try_from(now_ms)
                    .ok()
                    .and_then(|now| seconds.checked_mul(1000).and_then(|d| now.checked_add(d)));
                token = token.with_lifetime_ms(expiry_ms.ok_or_else(|| {
                    KrafkaError::auth("token endpoint returned an out-of-range expires_in")
                })?);
            }
            Some(_) => {
                return Err(KrafkaError::auth(
                    "token endpoint returned a non-positive expires_in",
                ));
            }
            None => {
                let now = requested_at
                    .duration_since(std::time::UNIX_EPOCH)
                    .ok()
                    .and_then(|d| i64::try_from(d.as_secs()).ok());
                match now.and_then(|now| jwt_exp_hint(token.expose_token(), now)) {
                    Some(exp) => token = token.with_lifetime_ms(exp.saturating_mul(1000)),
                    None => debug!(
                        "token endpoint returned no expires_in and no usable JWT exp; the \
                         token will be re-fetched on the cache's unknown-expiry schedule"
                    ),
                }
            }
        }

        // SASL extensions are deliberately *not* the same list as the form
        // parameters: an audience hint sent to the identity provider is not
        // something Kafka should see, and a Confluent Cloud `logicalCluster` is
        // not something the identity provider should see.
        for (key, value) in &self.sasl_extensions {
            token = token.with_extension(key, value);
        }

        token.validate()?;
        Ok(token)
    }
}

/// The error for a non-2xx token response.
///
/// 408, 429 and 5xx say "later": a retriable `Network` error, as for an
/// endpoint that cannot be reached. Every other answer is a refusal: `Auth`,
/// which is fatal. The message names the endpoint by `host:port` and the
/// RFC 6749 §5.2 error code, which tells an operator which setting is wrong;
/// never the body.
fn status_error(authority: &str, status: u16, body: &[u8]) -> KrafkaError {
    let message = format!(
        "token endpoint {authority} returned HTTP {status}{}",
        describe_oauth_error(body)
    );
    match status {
        408 | 429 | 500..=599 => KrafkaError::network(std::io::Error::other(message)),
        _ => KrafkaError::auth(message),
    }
}

impl CredentialProvider<OAuthBearerToken> for OidcTokenProvider {
    async fn credentials(&self) -> Result<OAuthBearerToken> {
        self.fetch_token().await
    }
}

/// Builder for [`OidcTokenProvider`].
#[must_use = "builders do nothing until .build() is called"]
pub struct OidcTokenProviderBuilder {
    token_endpoint: String,
    credentials: Option<ClientCredentials>,
    jwt_bearer: Option<AssertionSource>,
    client_id: Option<String>,
    scope: Option<String>,
    form_parameters: Vec<(String, String)>,
    sasl_extensions: Vec<(String, String)>,
    request_timeout: Option<Duration>,
    /// Trust store for the token endpoint; only its CA and native-roots
    /// settings are set.
    trust: TlsConfig,
}

impl std::fmt::Debug for OidcTokenProviderBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OidcTokenProviderBuilder")
            .field("request_timeout", &self.request_timeout)
            .finish_non_exhaustive()
    }
}

impl OidcTokenProviderBuilder {
    /// Set how the client authenticates to the token endpoint. Required
    /// unless [`jwt_bearer`](Self::jwt_bearer) is set.
    pub fn credentials(mut self, credentials: ClientCredentials) -> Self {
        self.credentials = Some(credentials);
        self
    }

    /// Use the jwt-bearer grant (KIP-1139, RFC 7523 §2.1): exchange the JWT
    /// from `assertion` for an access token instead of using
    /// `client_credentials`.
    ///
    /// The identity provider must trust the JWT's issuer, for example through
    /// workload identity federation. The JWT is resolved on every token
    /// request, so a file source picks up each rotation. krafka never signs
    /// it. [`credentials`](Self::credentials) becomes optional and, when set,
    /// also authenticates the client.
    ///
    /// ```rust,no_run
    /// # use krafka::auth::oidc::{AssertionSource, OidcTokenProvider};
    /// # fn f() -> Result<(), krafka::error::KrafkaError> {
    /// OidcTokenProvider::builder("https://idp.example.com/oauth2/token")
    ///     .jwt_bearer(AssertionSource::file("/var/run/secrets/tokens/kafka-token"))
    ///     .scope("kafka")
    ///     .build()?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn jwt_bearer(mut self, assertion: AssertionSource) -> Self {
        self.jwt_bearer = Some(assertion);
        self
    }

    /// Send `client_id` as a form parameter.
    ///
    /// Redundant with [`ClientCredentials::secret`] (which already carries it
    /// in the Basic header) but required by some providers alongside a client
    /// assertion.
    pub fn client_id(mut self, client_id: impl Into<String>) -> Self {
        self.client_id = Some(client_id.into());
        self
    }

    /// Request a specific OAuth scope.
    pub fn scope(mut self, scope: impl Into<String>) -> Self {
        self.scope = Some(scope.into());
        self
    }

    /// Add an extra form parameter to the token request.
    ///
    /// For provider-specific extensions such as `audience` or `resource`.
    /// The builder rejects grant, authentication and scope fields here.
    pub fn form_parameter(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.form_parameters.push((key.into(), value.into()));
        self
    }

    /// Attach a SASL extension to every token this provider issues.
    ///
    /// These travel in the OAUTHBEARER exchange with **Kafka**, not in the
    /// token request to the identity provider — the two are different
    /// audiences, and conflating them leaks each side's routing hints to the
    /// other. Confluent Cloud requires `logicalCluster` and `identityPoolId`
    /// here.
    ///
    /// ```rust,no_run
    /// # use krafka::auth::oidc::{ClientCredentials, OidcTokenProvider};
    /// # fn f() -> Result<(), krafka::error::KrafkaError> {
    /// OidcTokenProvider::builder("https://idp.example.com/token")
    ///     .credentials(ClientCredentials::secret("id", "secret"))
    ///     .sasl_extension("logicalCluster", "lkc-123")
    ///     .sasl_extension("identityPoolId", "pool-456")
    ///     .build()?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn sasl_extension(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.sasl_extensions.push((key.into(), value.into()));
        self
    }

    /// Bound one token request (connect + TLS + write + read).
    ///
    /// Defaults to the shared HTTP client default. Worth lowering: this call
    /// sits on the connection path, so a hung identity provider otherwise
    /// delays every reconnect.
    pub fn request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = Some(timeout);
        self
    }

    /// Trust only the PEM CA bundle at `path` for the token endpoint
    /// (pinning), instead of the default WebPKI roots.
    ///
    /// Independent of the Kafka TLS settings: an identity provider and the
    /// brokers usually have different issuers. The rule is the same as
    /// [`TlsConfig::with_ca_cert`]: the bundle replaces the defaults, and
    /// combined with [`native_roots`](Self::native_roots) the two add up.
    ///
    /// ```rust,no_run
    /// # use krafka::auth::oidc::{ClientCredentials, OidcTokenProvider};
    /// # fn f() -> Result<(), krafka::error::KrafkaError> {
    /// OidcTokenProvider::builder("https://keycloak.internal/realms/kafka/protocol/openid-connect/token")
    ///     .credentials(ClientCredentials::secret("id", "secret"))
    ///     .ca_cert("/etc/pki/internal-ca.pem")
    ///     .build()?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn ca_cert(mut self, path: impl Into<String>) -> Self {
        self.trust = self.trust.with_ca_cert(path);
        self
    }

    /// Trust only the in-memory PEM CA bundle `pem` for the token endpoint
    /// (pinning). The rule of [`ca_cert`](Self::ca_cert), which it replaces.
    ///
    /// ```rust,no_run
    /// # use krafka::auth::oidc::{ClientCredentials, OidcTokenProvider};
    /// # fn f(ca_pem: String) -> Result<(), krafka::error::KrafkaError> {
    /// OidcTokenProvider::builder("https://keycloak.internal/realms/kafka/protocol/openid-connect/token")
    ///     .credentials(ClientCredentials::secret("id", "secret"))
    ///     .ca_cert_pem(ca_pem)
    ///     .build()?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn ca_cert_pem(mut self, pem: impl Into<Vec<u8>>) -> Self {
        self.trust = self.trust.with_ca_cert_pem(pem);
        self
    }

    /// Trust the platform's root store for the token endpoint, instead of the
    /// default WebPKI roots. With [`ca_cert`](Self::ca_cert), both are trusted.
    #[cfg(feature = "native-tls-roots")]
    #[cfg_attr(docsrs, doc(cfg(feature = "native-tls-roots")))]
    pub fn native_roots(mut self) -> Self {
        self.trust.use_native_roots = true;
        self
    }

    /// Validate and build the provider.
    ///
    /// # Errors
    ///
    /// Returns [`KrafkaError::Config`] if the endpoint is not an absolute
    /// HTTPS URL with a host and a valid port and without user info, if
    /// neither credentials nor a jwt-bearer grant is set, if a form parameter
    /// overrides a reserved field, or if the trust store cannot be loaded (an
    /// unreadable [`ca_cert`](Self::ca_cert) bundle, or no usable native
    /// roots).
    ///
    /// A fetch fails with a retriable [`KrafkaError::Network`] or
    /// [`KrafkaError::Timeout`] when the endpoint cannot be reached or answers
    /// 408, 429 or 5xx, and with a fatal [`KrafkaError::Auth`] when it refuses
    /// the credential or answers with something that is not a token.
    ///
    /// A plain-`http` endpoint is **rejected**: the request carries either a
    /// client secret or a signed assertion, and the response carries an access
    /// token. None of the three may cross the network in cleartext.
    pub fn build(self) -> Result<OidcTokenProvider> {
        if self.token_endpoint.is_empty() {
            return Err(KrafkaError::config("OIDC token_endpoint must not be empty"));
        }
        if self.token_endpoint.starts_with("http://") {
            return Err(KrafkaError::config(
                "OIDC token endpoint uses plain HTTP, https is required",
            ));
        }
        if !self.token_endpoint.starts_with("https://") {
            return Err(KrafkaError::config(
                "OIDC token endpoint is not an absolute https URL",
            ));
        }
        for (key, _) in &self.form_parameters {
            if RESERVED_FORM_KEYS.contains(&key.as_str()) {
                return Err(KrafkaError::config(format!(
                    "Reserved OAuth form parameter {key}. Use the dedicated credentials, \
                     jwt_bearer, client_id or scope setting"
                )));
            }
        }
        if self.credentials.is_none() && self.jwt_bearer.is_none() {
            return Err(KrafkaError::config(
                "OIDC token provider needs credentials or a grant: use \
                 ClientCredentials::secret(..), ClientCredentials::secret_post(..), \
                 ClientCredentials::assertion(..) or jwt_bearer(..)",
            ));
        }

        let http = HttpClient::new(
            &self.token_endpoint,
            Arc::new(super::tls::build_tls_config_sync(&self.trust)?),
            self.request_timeout,
            MAX_TOKEN_RESPONSE_BYTES,
        )?;
        Ok(OidcTokenProvider {
            credentials: self.credentials,
            jwt_bearer: self.jwt_bearer,
            client_id: self.client_id,
            scope: self.scope,
            form_parameters: self.form_parameters,
            sasl_extensions: self.sasl_extensions,
            http,
        })
    }
}

/// A successful RFC 6749 §5.1 token response.
#[derive(serde::Deserialize)]
struct TokenResponse {
    #[serde(deserialize_with = "zeroizing_string")]
    access_token: Zeroizing<String>,
    #[serde(default, deserialize_with = "lenient_seconds")]
    expires_in: Option<i64>,
}

/// Read `expires_in` as a JSON integer or a string of ASCII digits, as some
/// providers send it. A digit string beyond `i64` saturates, so the range
/// check reports it like an oversized integer. Any other shape is an error.
fn lenient_seconds<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<i64>, D::Error> {
    #[derive(serde::Deserialize)]
    #[serde(untagged)]
    enum Seconds {
        Signed(i64),
        Unsigned(u64),
        Digits(String),
    }
    match <Option<Seconds> as serde::Deserialize>::deserialize(deserializer)? {
        None => Ok(None),
        Some(Seconds::Signed(n)) => Ok(Some(n)),
        Some(Seconds::Unsigned(n)) => Ok(Some(i64::try_from(n).unwrap_or(i64::MAX))),
        Some(Seconds::Digits(s)) if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) => {
            Ok(Some(s.parse().unwrap_or(i64::MAX)))
        }
        Some(Seconds::Digits(_)) => Err(serde::de::Error::custom("expires_in is not an integer")),
    }
}

/// The `exp` claim of a JWT access token, in seconds since the epoch, when it
/// lies in `(now, now + 24 h]`.
///
/// The payload is decoded without verifying the signature: the value only
/// schedules a refresh, and the broker validates the token. Anything else —
/// an opaque token, a malformed or oversized payload, a non-numeric, past or
/// distant `exp` — yields `None`. The input is never formatted.
fn jwt_exp_hint(token: &str, now: i64) -> Option<i64> {
    use base64::Engine as _;
    use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
    const URL_SAFE_ANY_PAD: GeneralPurpose = GeneralPurpose::new(
        &base64::alphabet::URL_SAFE,
        GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent),
    );
    #[derive(serde::Deserialize)]
    struct Claims {
        exp: f64,
    }

    let mut segments = token.split('.');
    let (Some(_), Some(payload), Some(_), None) = (
        segments.next(),
        segments.next(),
        segments.next(),
        segments.next(),
    ) else {
        return None;
    };
    if payload.len() > MAX_JWT_PAYLOAD_BYTES {
        return None;
    }
    let decoded = Zeroizing::new(URL_SAFE_ANY_PAD.decode(payload).ok()?);
    let exp = serde_json::from_slice::<Claims>(&decoded).ok()?.exp;
    if !exp.is_finite() {
        return None;
    }
    // Truncation is the intent: a fractional NumericDate rounds down.
    #[allow(clippy::cast_possible_truncation)]
    let exp = exp as i64;
    (exp > now && exp - now <= MAX_JWT_EXP_HORIZON_SECS).then_some(exp)
}

fn zeroizing_string<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Zeroizing<String>, D::Error> {
    <String as serde::Deserialize>::deserialize(deserializer).map(Zeroizing::new)
}

/// Allow only defined RFC 6749 §5.2 codes. Descriptions can echo credentials.
fn describe_oauth_error(body: &[u8]) -> String {
    #[derive(serde::Deserialize)]
    struct OAuthError {
        error: String,
    }
    let Ok(parsed) = serde_json::from_slice::<OAuthError>(body) else {
        return String::new();
    };
    match parsed.error.as_str() {
        code @ ("invalid_request"
        | "invalid_client"
        | "invalid_grant"
        | "unauthorized_client"
        | "unsupported_grant_type"
        | "invalid_scope") => format!(" — {code}"),
        _ => String::new(),
    }
}

/// Encode `pairs` as an `application/x-www-form-urlencoded` body, in a buffer
/// allocated once at its final length and zeroized on drop.
fn encode_form(pairs: &[(&str, &str)]) -> Zeroizing<String> {
    let len = pairs
        .iter()
        .map(|(k, v)| form_urlencoded_len(k) + 1 + form_urlencoded_len(v))
        .sum::<usize>()
        + pairs.len().saturating_sub(1);
    let mut form = Zeroizing::new(String::with_capacity(len));
    for (i, (key, value)) in pairs.iter().enumerate() {
        if i > 0 {
            form.push('&');
        }
        form_urlencode_into(&mut form, key);
        form.push('=');
        form_urlencode_into(&mut form, value);
    }
    form
}

fn is_unreserved(byte: u8) -> bool {
    matches!(byte, b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~')
}

/// Length of `value` once [`form_urlencode_into`] has encoded it.
fn form_urlencoded_len(value: &str) -> usize {
    value
        .bytes()
        .map(|b| if is_unreserved(b) || b == b' ' { 1 } else { 3 })
        .sum()
}

/// Percent-encode a value for `application/x-www-form-urlencoded`, appending
/// to `out`.
///
/// Anything outside the RFC 3986 unreserved set is escaped, and a space becomes
/// `+` per the HTML form encoding Kafka's own OAuth clients use. Encoding by
/// allow-list rather than by escaping a deny-list means a JWT's `.` separators,
/// a secret's `&`, and any non-ASCII byte are all handled without a special
/// case — and a value can never terminate its own field.
fn form_urlencode_into(out: &mut String, value: &str) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    for byte in value.bytes() {
        if is_unreserved(byte) {
            out.push(char::from(byte));
        } else if byte == b' ' {
            out.push('+');
        } else {
            out.push('%');
            out.push(char::from(HEX[usize::from(byte >> 4)]));
            out.push(char::from(HEX[usize::from(byte & 0x0F)]));
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    // ── form encoding ────────────────────────────────────────────────────

    fn form_urlencode(value: &str) -> String {
        let mut out = String::new();
        form_urlencode_into(&mut out, value);
        assert_eq!(
            out.len(),
            form_urlencoded_len(value),
            "pre-sizing for {value:?}"
        );
        out
    }

    /// The buffer is allocated once: a reallocation would free a copy of
    /// the secret without zeroizing it.
    #[test]
    fn the_form_is_allocated_at_its_final_length() {
        let form = encode_form(&[("a b", "x&y"), ("client_assertion", "h.p.s"), ("k", "ü")]);
        assert_eq!(&*form, "a+b=x%26y&client_assertion=h.p.s&k=%C3%BC");
        assert_eq!(form.capacity(), form.len());
    }

    /// Every byte outside the unreserved set must be escaped. A secret
    /// containing `&` or `=` that escaped unencoded would inject extra form
    /// fields.
    #[test]
    fn form_urlencode_escapes_separators() {
        assert_eq!(form_urlencode("a&b=c"), "a%26b%3Dc");
        assert_eq!(form_urlencode("plain-value_1.0~x"), "plain-value_1.0~x");
        assert_eq!(form_urlencode("a b"), "a+b");
        assert_eq!(form_urlencode("sl/ash"), "sl%2Fash");
        assert_eq!(form_urlencode("ü"), "%C3%BC");
        assert_eq!(form_urlencode("nl\n"), "nl%0A");
    }

    /// A JWT is `base64url.base64url.base64url`; every character in that
    /// alphabet is unreserved, so a well-formed assertion passes through
    /// unchanged and stays byte-identical to what was signed.
    #[test]
    fn form_urlencode_leaves_a_jwt_intact() {
        let jwt = "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJhYmMtMTIzIn0.c2lnbmF0dXJl-_x";
        assert_eq!(form_urlencode(jwt), jwt);
    }

    // ── request construction ─────────────────────────────────────────────

    fn provider(credentials: ClientCredentials) -> OidcTokenProvider {
        OidcTokenProvider::builder("https://idp.example.com/token")
            .credentials(credentials)
            .build()
            .expect("valid provider")
    }

    #[tokio::test]
    async fn secret_post_redacts_and_encodes_without_basic() {
        let credentials = ClientCredentials::secret_post("private&+");
        assert!(!format!("{credentials:?}").contains("private"));
        for id in [None, Some("client id")] {
            let mut builder = OidcTokenProvider::builder("https://idp.example/token")
                .credentials(credentials.clone());
            if let Some(id) = id {
                builder = builder.client_id(id);
            }
            let p = builder.build().unwrap();
            let (body, header) = p.build_request().await.unwrap();
            assert!(header.is_none());
            let suffix = if id.is_some() {
                "&client_id=client+id"
            } else {
                ""
            };
            assert_eq!(
                body.as_str(),
                format!("grant_type=client_credentials&client_secret=private%26%2B{suffix}")
            );
        }
    }

    #[test]
    fn reserved_form_parameters_are_rejected() {
        for key in [
            "grant_type",
            "client_id",
            "client_secret",
            "client_assertion",
            "client_assertion_type",
            "scope",
        ] {
            let err = OidcTokenProvider::builder("https://idp.example/token")
                .credentials(ClientCredentials::secret("id", "secret"))
                .form_parameter(key, "private-value")
                .build()
                .unwrap_err();
            assert!(err.to_string().contains(key));
            assert!(!err.to_string().contains("private-value"));
        }
    }

    #[tokio::test]
    async fn secret_credentials_use_http_basic() {
        let p = provider(ClientCredentials::secret("id", "secret"));
        let (form, auth) = p.build_request().await.unwrap();

        assert_eq!(&*form, "grant_type=client_credentials");
        let auth = auth.expect("Basic header present");
        assert!(auth.starts_with("Basic "), "got: {}", *auth);
        // base64("id:secret")
        assert_eq!(&*auth, "Basic aWQ6c2VjcmV0");
    }

    /// RFC 6749 §2.3.1 form-urlencodes each half *before* joining, so a secret
    /// containing a colon cannot be misparsed as a field separator by the
    /// authorization server.
    #[tokio::test]
    async fn secret_with_colon_is_encoded_before_joining() {
        let p = provider(ClientCredentials::secret("id", "pa:ss"));
        let (_, auth) = p.build_request().await.unwrap();
        let auth = auth.unwrap();
        let encoded = auth.strip_prefix("Basic ").unwrap();
        let decoded = base64_decode_for_test(encoded);
        assert_eq!(decoded, "id:pa%3Ass");
    }

    #[tokio::test]
    async fn assertion_credentials_use_the_jwt_bearer_type() {
        let jwt = "header.payload.signature";
        let p = provider(ClientCredentials::assertion(AssertionSource::fixed(jwt)));
        let (form, auth) = p.build_request().await.unwrap();

        assert!(auth.is_none(), "assertion flow sends no Basic header");
        assert!(form.starts_with("grant_type=client_credentials"));
        // The URN's colons must be percent-encoded, or the value would end at
        // the first `:` the authorization server's parser disagreed about.
        assert!(
            form.contains(
                "client_assertion_type=\
                 urn%3Aietf%3Aparams%3Aoauth%3Aclient-assertion-type%3Ajwt-bearer"
            ),
            "got: {}",
            *form
        );
        assert!(
            form.contains(&format!("client_assertion={jwt}")),
            "got: {}",
            *form
        );
    }

    #[tokio::test]
    async fn scope_and_client_id_are_appended() {
        let p = OidcTokenProvider::builder("https://idp.example.com/token")
            .credentials(ClientCredentials::assertion(AssertionSource::fixed(
                "a.b.c",
            )))
            .client_id("my client")
            .scope("kafka:write kafka:read")
            .form_parameter("audience", "kafka")
            .build()
            .unwrap();
        let (form, _) = p.build_request().await.unwrap();
        assert!(form.contains("&client_id=my+client"), "got: {}", *form);
        assert!(
            form.contains("&scope=kafka%3Awrite+kafka%3Aread"),
            "got: {}",
            *form
        );
        assert!(form.contains("&audience=kafka"), "got: {}", *form);
    }

    // ── assertion sources ────────────────────────────────────────────────

    #[tokio::test]
    async fn file_assertion_is_trimmed() {
        let dir = std::env::temp_dir().join(format!("krafka-oidc-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("assertion.jwt");
        std::fs::write(&path, "  a.b.c\n").unwrap();

        let source = AssertionSource::file(path.clone());
        assert_eq!(&*source.resolve().await.unwrap(), "a.b.c");

        std::fs::remove_file(&path).ok();
    }

    /// A sidecar that truncates before rewriting leaves an empty file for a
    /// moment. The error must name that, not surface as an opaque
    /// `invalid_client` from the identity provider.
    #[tokio::test]
    async fn empty_assertion_file_names_the_rotation_window() {
        let dir = std::env::temp_dir().join(format!("krafka-oidc-empty-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("assertion.jwt");
        std::fs::write(&path, "\n  \n").unwrap();

        let err = AssertionSource::file(path.clone())
            .resolve()
            .await
            .expect_err("empty file must error");
        assert!(err.to_string().contains("empty"), "got: {err}");

        std::fs::remove_file(&path).ok();
    }

    #[tokio::test]
    async fn missing_assertion_file_names_the_path() {
        let path = PathBuf::from("/nonexistent/krafka/assertion.jwt");
        let err = AssertionSource::file(path)
            .resolve()
            .await
            .expect_err("missing file must error");
        assert!(err.to_string().contains("assertion.jwt"), "got: {err}");
    }

    #[tokio::test]
    async fn callback_assertion_is_invoked_each_time() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let source = AssertionSource::provider(move || {
            let counter = counter.clone();
            async move {
                let n = counter.fetch_add(1, Ordering::SeqCst);
                Ok(format!("jwt-{n}"))
            }
        });

        assert_eq!(&*source.resolve().await.unwrap(), "jwt-0");
        assert_eq!(&*source.resolve().await.unwrap(), "jwt-1");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    // ── builder validation ───────────────────────────────────────────────

    /// The token request carries a credential and the response carries an
    /// access token; neither may travel in cleartext.
    #[test]
    fn plain_http_endpoint_is_rejected() {
        let err = OidcTokenProvider::builder("http://idp.example.com/token")
            .credentials(ClientCredentials::secret("id", "secret"))
            .build()
            .expect_err("http must be rejected")
            .to_string();
        assert!(err.contains("https is required"), "got: {err}");
    }

    #[test]
    fn relative_endpoint_is_rejected() {
        assert!(
            OidcTokenProvider::builder("/token")
                .credentials(ClientCredentials::secret("id", "secret"))
                .build()
                .is_err()
        );
        assert!(
            OidcTokenProvider::builder("")
                .credentials(ClientCredentials::secret("id", "secret"))
                .build()
                .is_err()
        );
    }

    #[test]
    fn missing_credentials_are_rejected() {
        let err = OidcTokenProvider::builder("https://idp.example.com/token")
            .build()
            .expect_err("credentials are required")
            .to_string();
        assert!(err.contains("ClientCredentials"), "got: {err}");
    }

    /// Neither the secret nor the assertion may appear in a log line.
    #[test]
    fn debug_redacts_the_credential() {
        let secret = format!(
            "{:?}",
            provider(ClientCredentials::secret("id", "super-secret"))
        );
        assert!(!secret.contains("super-secret"), "got: {secret}");

        let assertion = format!("{:?}", AssertionSource::fixed("a.b.c"));
        assert!(!assertion.contains("a.b.c"), "got: {assertion}");
        assert!(assertion.contains("REDACTED"), "got: {assertion}");
    }

    /// SASL extensions must reach the issued token, and must **not** leak into
    /// the token-endpoint form: the identity provider and Kafka are different
    /// audiences.
    #[tokio::test]
    async fn sasl_extensions_do_not_leak_into_the_token_request() {
        let p = OidcTokenProvider::builder("https://idp.example.com/token")
            .credentials(ClientCredentials::secret("id", "secret"))
            .sasl_extension("logicalCluster", "lkc-123")
            .form_parameter("audience", "kafka")
            .build()
            .unwrap();

        let (form, _) = p.build_request().await.unwrap();
        assert!(form.contains("&audience=kafka"), "got: {}", *form);
        assert!(
            !form.contains("logicalCluster"),
            "SASL extensions must not be sent to the identity provider: {}",
            *form
        );
        assert_eq!(p.sasl_extensions.len(), 1);
    }

    // ── error surfacing ──────────────────────────────────────────────────

    /// RFC 6749 §5.2 error bodies name which setting is wrong. "HTTP 400" does
    /// not.
    #[test]
    fn oauth_error_body_is_surfaced() {
        let body = br#"{"error":"invalid_client","error_description":"unknown client id"}"#;
        assert_eq!(describe_oauth_error(body), " — invalid_client");

        assert_eq!(describe_oauth_error(br#"{"error":"reflected-token"}"#), "");
        let code_only = br#"{"error":"invalid_scope"}"#;
        assert_eq!(describe_oauth_error(code_only), " — invalid_scope");
    }

    /// An HTML error page from a proxy must not produce a confusing parse
    /// failure in the error path itself.
    #[test]
    fn non_json_error_body_degrades_quietly() {
        assert_eq!(describe_oauth_error(b"<html>502 Bad Gateway</html>"), "");
        assert_eq!(describe_oauth_error(b""), "");
    }

    // ── token response parsing ───────────────────────────────────────────

    #[test]
    fn token_response_expires_in_is_optional() {
        let with: TokenResponse =
            serde_json::from_slice(br#"{"access_token":"t","expires_in":3600}"#).unwrap();
        assert_eq!(*with.access_token, "t");
        assert_eq!(with.expires_in, Some(3600));

        let without: TokenResponse =
            serde_json::from_slice(br#"{"access_token":"t","token_type":"Bearer"}"#).unwrap();
        assert_eq!(without.expires_in, None);
    }

    #[test]
    fn expires_in_accepts_an_integer_or_a_digit_string() {
        for body in [
            r#"{"access_token":"t","expires_in":3600}"#,
            r#"{"access_token":"t","expires_in":"3600"}"#,
        ] {
            let parsed: TokenResponse = serde_json::from_str(body).unwrap();
            assert_eq!(parsed.expires_in, Some(3600), "{body}");
        }
        let null: TokenResponse =
            serde_json::from_str(r#"{"access_token":"t","expires_in":null}"#).unwrap();
        assert_eq!(null.expires_in, None);
        for shape in [
            r#""3600s""#,
            r#""-1""#,
            r#""""#,
            r#"" 3600""#,
            "3600.5",
            "true",
            "[]",
        ] {
            let body = format!(r#"{{"access_token":"sentinel","expires_in":{shape}}}"#);
            let Err(err) = serde_json::from_str::<TokenResponse>(&body) else {
                panic!("{shape} must be rejected");
            };
            assert!(!err.to_string().contains("sentinel"), "{shape}: {err}");
        }
    }

    /// Encode a JWT whose payload is `payload`, with a dummy header and
    /// signature.
    fn jwt(payload: &str) -> String {
        use base64::Engine as _;
        let b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD;
        format!(
            "{}.{}.sig",
            b64.encode(br#"{"alg":"RS256"}"#),
            b64.encode(payload)
        )
    }

    #[test]
    fn jwt_exp_hint_reads_only_a_bounded_future_exp() {
        let now = 1_800_000_000;
        assert_eq!(
            jwt_exp_hint(&jwt(&format!(r#"{{"exp":{}}}"#, now + 3600)), now),
            Some(now + 3600)
        );
        assert_eq!(
            jwt_exp_hint(&jwt(&format!(r#"{{"exp":{}.5,"sub":"x"}}"#, now + 60)), now),
            Some(now + 60)
        );
        for token in [
            "opaque-token".to_owned(),
            "a.b".to_owned(),
            "a.b.c.d".to_owned(),
            "h.!!!.s".to_owned(),
            jwt("not json"),
            jwt(r#"{"sub":"x"}"#),
            jwt(r#"{"exp":"1800003600"}"#),
            jwt(&format!(r#"{{"exp":{now}}}"#)),
            jwt(&format!(r#"{{"exp":{}}}"#, now - 1)),
            jwt(&format!(r#"{{"exp":{}}}"#, now + 86_401)),
            jwt(&format!(r#"{{"exp":{}}}"#, (now + 3600) * 1000)),
            jwt(&format!(
                r#"{{"exp":1e400,"pad":"{}"}}"#,
                "x".repeat(10_000)
            )),
        ] {
            assert_eq!(jwt_exp_hint(&token, now), None, "{token}");
        }
    }

    // ── jwt-bearer grant ─────────────────────────────────────────────────

    const GRANT_TYPE_ENCODED: &str =
        "grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Ajwt-bearer";

    #[tokio::test]
    async fn jwt_bearer_sends_the_assertion_as_the_grant() {
        let p = OidcTokenProvider::builder("https://idp.example.com/token")
            .jwt_bearer(AssertionSource::fixed("sentinel.assertion.jwt"))
            .build()
            .unwrap();
        let (form, auth) = p.build_request().await.unwrap();
        assert!(auth.is_none(), "no client authentication was configured");
        assert_eq!(
            form.as_str(),
            format!("{GRANT_TYPE_ENCODED}&assertion=sentinel.assertion.jwt")
        );
        assert!(!format!("{p:?}").contains("sentinel"), "{p:?}");

        let with_client = OidcTokenProvider::builder("https://idp.example.com/token")
            .jwt_bearer(AssertionSource::fixed("a.b.c"))
            .credentials(ClientCredentials::secret("id", "secret"))
            .client_id("cid")
            .scope("kafka")
            .form_parameter("audience", "kafka")
            .build()
            .unwrap();
        let (form, auth) = with_client.build_request().await.unwrap();
        assert_eq!(&*auth.unwrap(), "Basic aWQ6c2VjcmV0");
        assert_eq!(
            form.as_str(),
            format!(
                "{GRANT_TYPE_ENCODED}&assertion=a.b.c&client_id=cid&scope=kafka&audience=kafka"
            )
        );
    }

    #[tokio::test]
    async fn jwt_bearer_rereads_its_file_on_every_request() {
        let dir = std::env::temp_dir().join(format!("krafka-oidc-grant-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("grant.jwt");
        let p = OidcTokenProvider::builder("https://idp.example.com/token")
            .jwt_bearer(AssertionSource::file(path.clone()))
            .build()
            .unwrap();
        for jwt in ["one.a.b", "two.a.b"] {
            std::fs::write(&path, jwt).unwrap();
            let (form, _) = p.build_request().await.unwrap();
            assert!(form.ends_with(&format!("&assertion={jwt}")), "{}", *form);
        }
        std::fs::remove_file(&path).ok();
    }

    #[test]
    fn jwt_bearer_reserves_the_assertion_parameter() {
        let err = OidcTokenProvider::builder("https://idp.example/token")
            .jwt_bearer(AssertionSource::fixed("a.b.c"))
            .form_parameter("assertion", "sentinel-value")
            .build()
            .unwrap_err();
        assert!(matches!(err, KrafkaError::Config { .. }));
        assert!(err.to_string().contains("assertion"), "{err}");
        assert!(!format!("{err} {err:?}").contains("sentinel"), "{err}");

        let err = OidcTokenProvider::builder("https://idp.example/token")
            .build()
            .unwrap_err()
            .to_string();
        assert!(err.contains("jwt_bearer"), "{err}");
    }

    #[tokio::test]
    async fn jwt_bearer_exchanges_an_assertion_over_https() {
        let endpoint =
            token_endpoint(ok_response(r#"{"access_token":"tok-1","expires_in":"60"}"#)).await;
        let token = OidcTokenProvider::builder(&endpoint)
            .jwt_bearer(AssertionSource::fixed("a.b.c"))
            .ca_cert(testdata("ca.pem"))
            .build()
            .unwrap()
            .fetch_token()
            .await
            .unwrap();
        assert_eq!(token.expose_token(), "tok-1");
        assert!(
            token.lifetime_ms().is_some(),
            "string expires_in is a lifetime"
        );
    }

    /// Without `expires_in` a JWT's `exp` sets the lifetime; with it, `exp`
    /// is ignored.
    #[tokio::test]
    async fn a_jwt_exp_dates_a_token_only_without_expires_in() {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let access = jwt(&format!(r#"{{"exp":{}}}"#, now + 3600));
        for (body, expected) in [
            (
                format!(r#"{{"access_token":"{access}"}}"#),
                Some((now + 3600) * 1000),
            ),
            (
                format!(r#"{{"access_token":"{access}","expires_in":60}}"#),
                None,
            ),
        ] {
            let endpoint = token_endpoint(ok_response(&body)).await;
            let token = OidcTokenProvider::builder(&endpoint)
                .credentials(ClientCredentials::secret("id", "secret"))
                .ca_cert(testdata("ca.pem"))
                .build()
                .unwrap()
                .fetch_token()
                .await
                .unwrap();
            let lifetime = token.lifetime_ms().unwrap();
            match expected {
                Some(ms) => assert_eq!(lifetime, ms),
                // `now` is truncated to seconds and the fetch takes time, so
                // allow slack well below the JWT's one-hour `exp`.
                None => assert!(
                    lifetime <= (now + 600) * 1000,
                    "expires_in wins: {lifetime}"
                ),
            }
        }
    }

    fn base64_decode_for_test(input: &str) -> String {
        use base64::Engine as _;
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(input)
            .expect("valid base64");
        String::from_utf8(bytes).expect("valid utf8")
    }

    // ── the token endpoint over HTTPS ────────────────────────────────────

    fn testdata(name: &str) -> String {
        format!("{}/src/auth/testdata/{name}", env!("CARGO_MANIFEST_DIR"))
    }

    /// What a loopback token endpoint does with its one connection.
    enum Endpoint {
        /// Read the request, write these bytes, close.
        Respond(Vec<u8>),
        /// Close the TCP connection before the TLS handshake.
        CloseBeforeHandshake,
        /// Read the request and never answer.
        Silent,
    }

    /// Serve one HTTPS request on 127.0.0.1 with `server.pem` (issued by the
    /// test CA `ca.pem`), answering with `response`. Returns the endpoint URL.
    async fn token_endpoint(response: Vec<u8>) -> String {
        serve(Endpoint::Respond(response)).await
    }

    /// Serve one connection on 127.0.0.1 as `endpoint` says. Returns the
    /// endpoint URL.
    async fn serve(endpoint: Endpoint) -> String {
        use rustls::pki_types::pem::PemObject;
        use rustls::pki_types::{CertificateDer, PrivateKeyDer};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let certs = CertificateDer::pem_file_iter(testdata("server.pem"))
            .unwrap()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();
        let key = PrivateKeyDer::from_pem_file(testdata("server.key")).unwrap();
        let config =
            rustls::ServerConfig::builder_with_provider(crate::auth::tls::test_support::provider())
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(certs, key)
                .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let response = match endpoint {
                Endpoint::CloseBeforeHandshake => return,
                Endpoint::Respond(response) => Some(response),
                Endpoint::Silent => None,
            };
            let Ok(mut tls) = acceptor.accept(tcp).await else {
                return;
            };
            let mut request = Vec::new();
            let mut buf = [0u8; 4096];
            while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                match tls.read(&mut buf).await {
                    Ok(0) | Err(_) => return,
                    Ok(n) => request.extend_from_slice(&buf[..n]),
                }
            }
            match response {
                Some(response) => {
                    let _ = tls.write_all(&response).await;
                    let _ = tls.shutdown().await;
                }
                None => std::future::pending().await,
            }
        });
        format!("https://127.0.0.1:{port}/token")
    }

    fn ok_response(body: &str) -> Vec<u8> {
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
        .into_bytes()
    }

    #[tokio::test]
    async fn explicit_invalid_expiry_never_becomes_an_unknown_lifetime() {
        for seconds in [
            "0",
            "-1",
            &i64::MAX.to_string(),
            r#""0""#,
            r#""99999999999999999999""#,
        ] {
            let body = format!(r#"{{"access_token":"sensitive","expires_in":{seconds}}}"#);
            let endpoint = token_endpoint(ok_response(&body)).await;
            let error = OidcTokenProvider::builder(&endpoint)
                .credentials(ClientCredentials::secret("id", "secret"))
                .ca_cert(testdata("ca.pem"))
                .build()
                .unwrap()
                .fetch_token()
                .await
                .unwrap_err();
            assert!(matches!(error, KrafkaError::Auth { .. }));
            assert!(error.to_string().contains("expires_in"));
            assert!(!format!("{error:?}").contains("sensitive"));
        }
    }

    #[tokio::test]
    async fn an_endpoint_behind_a_private_ca_is_reachable_with_that_ca() {
        let endpoint =
            token_endpoint(ok_response(r#"{"access_token":"tok-1","expires_in":60}"#)).await;
        let cache = OidcTokenProvider::builder(&endpoint)
            .credentials(ClientCredentials::secret("id", "secret"))
            .ca_cert(testdata("ca.pem"))
            .build()
            .unwrap()
            .into_cache();
        // This HTTPS fixture serves exactly one exchange.
        assert_eq!(cache.token().await.unwrap().expose_token(), "tok-1");
        let auth = crate::auth::AuthConfig::sasl_oauthbearer_cache(cache.clone());
        let resolved = auth.resolve_provider_to_token().await.unwrap().unwrap();
        let token = resolved.oauthbearer_token().unwrap();
        let initial = token.to_gs2_initial_response();
        assert!(
            initial.windows(17).any(|w| w == b"auth=Bearer tok-1"),
            "the fetched token must be the endpoint's"
        );
    }

    #[tokio::test]
    async fn an_in_memory_ca_reaches_an_endpoint_behind_it() {
        let endpoint = token_endpoint(ok_response(r#"{"access_token":"tok-1"}"#)).await;
        OidcTokenProvider::builder(&endpoint)
            .credentials(ClientCredentials::secret("id", "secret"))
            .ca_cert_pem(std::fs::read(testdata("ca.pem")).unwrap())
            .build()
            .unwrap()
            .fetch_token()
            .await
            .expect("the in-memory CA must verify the endpoint");
    }

    /// A CA that did not issue the endpoint's certificate is not trusted.
    #[tokio::test]
    async fn an_in_memory_ca_pins_the_endpoint() {
        let endpoint = token_endpoint(ok_response(r#"{"access_token":"tok-1"}"#)).await;
        let err = OidcTokenProvider::builder(&endpoint)
            .credentials(ClientCredentials::secret("id", "secret"))
            .ca_cert_pem(std::fs::read(testdata("client.pem")).unwrap())
            .build()
            .unwrap()
            .fetch_token()
            .await
            .expect_err("a CA that did not issue the endpoint certificate")
            .to_string();
        assert!(err.contains("UnknownIssuer"), "got: {err}");
    }

    /// Negative control: the default WebPKI roots do not know the test CA.
    #[tokio::test]
    async fn without_its_ca_the_endpoint_fails_verification() {
        let endpoint = token_endpoint(ok_response(r#"{"access_token":"tok-1"}"#)).await;
        let err = OidcTokenProvider::builder(&endpoint)
            .credentials(ClientCredentials::secret("id", "secret"))
            .build()
            .unwrap()
            .fetch_token()
            .await
            .expect_err("an unknown issuer must be rejected")
            .to_string();
        assert!(!err.contains(&endpoint), "got: {err}");
        assert!(err.contains("UnknownIssuer"), "got: {err}");
    }

    #[test]
    fn an_unreadable_ca_bundle_fails_the_build() {
        let err = OidcTokenProvider::builder("https://idp.example.com/token")
            .credentials(ClientCredentials::secret("id", "secret"))
            .ca_cert("/nonexistent/krafka/ca.pem")
            .build()
            .expect_err("a missing CA bundle must not fall back to other roots")
            .to_string();
        assert!(err.contains("/nonexistent/krafka/ca.pem"), "got: {err}");
    }

    /// The token cap reaches the HTTP client: a 2 MiB body fails at the
    /// 1 MiB limit instead of being buffered and rejected afterwards.
    #[tokio::test]
    async fn an_oversized_token_response_stops_at_the_token_cap() {
        let mut response = b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n".to_vec();
        response.extend(std::iter::repeat_n(b' ', 2 * MAX_TOKEN_RESPONSE_BYTES));
        let endpoint = token_endpoint(response).await;
        let err = OidcTokenProvider::builder(&endpoint)
            .credentials(ClientCredentials::secret("id", "secret"))
            .ca_cert(testdata("ca.pem"))
            .build()
            .unwrap()
            .fetch_token()
            .await
            .expect_err("a 2 MiB token response must be refused")
            .to_string();
        assert!(
            err.contains(&format!("exceeds {MAX_TOKEN_RESPONSE_BYTES}-byte limit")),
            "got: {err}"
        );
    }

    // ── An outage is retriable, a refusal is fatal ─────────────────────

    const SENTINELS: [&str; 3] = ["SENTINEL-SECRET", "SENTINEL-BODY", "SENTINEL-QUERY"];

    fn provider_for(endpoint: &str, trusted: bool) -> OidcTokenProvider {
        let builder = OidcTokenProvider::builder(format!("{endpoint}?audience=SENTINEL-QUERY"))
            .credentials(ClientCredentials::secret("id", "SENTINEL-SECRET"))
            .request_timeout(Duration::from_millis(500));
        let builder = if trusted {
            builder.ca_cert(testdata("ca.pem"))
        } else {
            builder
        };
        builder.build().unwrap()
    }

    /// Fetch once from `endpoint` and return the error, after checking that no
    /// sentinel reaches its `Display`, its `Debug` or any source in its chain.
    async fn failure(endpoint: Endpoint, trusted: bool) -> (KrafkaError, String) {
        let url = serve(endpoint).await;
        let authority = url
            .trim_start_matches("https://")
            .trim_end_matches("/token")
            .to_string();
        let error = provider_for(&url, trusted).fetch_token().await.unwrap_err();
        let mut texts = vec![error.to_string(), format!("{error:?}")];
        let mut source = std::error::Error::source(&error);
        while let Some(cause) = source {
            texts.push(cause.to_string());
            source = cause.source();
        }
        for text in &texts {
            for sentinel in SENTINELS {
                assert!(!text.contains(sentinel), "{sentinel} leaked: {text}");
            }
        }
        (error, authority)
    }

    fn answer(status: u16, body: &str) -> Endpoint {
        Endpoint::Respond(
            format!(
                "HTTP/1.1 {status} Status\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .into_bytes(),
        )
    }

    fn io_kind(error: &KrafkaError) -> Option<std::io::ErrorKind> {
        let mut source = std::error::Error::source(error);
        let mut kind = None;
        while let Some(cause) = source {
            if let Some(io) = cause.downcast_ref::<std::io::Error>() {
                kind = Some(io.kind());
            }
            source = cause.source();
        }
        kind
    }

    fn assert_outage(error: &KrafkaError, authority: &str, case: &str) {
        assert!(error.is_retriable(), "{case}: {error:?}");
        assert!(!error.is_fatal(), "{case}: {error:?}");
        assert!(
            error
                .to_string()
                .contains(&format!("token endpoint {authority}")),
            "{case}: {error}"
        );
    }

    fn assert_refusal(error: &KrafkaError, case: &str) {
        assert!(
            matches!(error, KrafkaError::Auth { .. }),
            "{case}: {error:?}"
        );
        assert!(error.is_fatal(), "{case}: {error:?}");
        assert!(!error.is_retriable(), "{case}: {error:?}");
    }

    #[tokio::test]
    async fn an_unavailable_endpoint_is_a_retriable_outage() {
        let body = r#"{"error":"temporarily_unavailable","error_description":"SENTINEL-BODY"}"#;
        for status in [408, 429, 500, 502, 503, 504] {
            let (error, authority) = failure(answer(status, body), true).await;
            assert!(
                matches!(error, KrafkaError::Network(_)),
                "{status}: {error:?}"
            );
            assert_outage(&error, &authority, &status.to_string());
            assert!(
                error.to_string().contains(&format!("HTTP {status}")),
                "{error}"
            );
        }

        let cases = [
            (
                "close before the status line",
                Endpoint::Respond(Vec::new()),
            ),
            (
                "close in the headers",
                Endpoint::Respond(b"HTTP/1.1 200 OK\r\nContent-Type: appl".to_vec()),
            ),
            (
                "close in the body",
                Endpoint::Respond(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{\"access".to_vec(),
                ),
            ),
            ("reset under the handshake", Endpoint::CloseBeforeHandshake),
        ];
        for (case, endpoint) in cases {
            let (error, authority) = failure(endpoint, true).await;
            assert!(
                matches!(error, KrafkaError::Network(_)),
                "{case}: {error:?}"
            );
            assert_outage(&error, &authority, case);
            assert!(
                io_kind(&error).is_some(),
                "{case}: the I/O cause is reachable"
            );
        }

        let (error, authority) = failure(Endpoint::Silent, true).await;
        assert!(matches!(error, KrafkaError::Timeout { .. }), "{error:?}");
        assert_outage(&error, &authority, "silent");
    }

    #[tokio::test]
    async fn a_refused_connection_is_a_retriable_outage_with_its_cause() {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        // Windows retries a refused SYN for about two seconds before reporting
        // it, so this test waits longer than the shared 500 ms.
        let error = OidcTokenProvider::builder(format!("https://127.0.0.1:{port}/token"))
            .credentials(ClientCredentials::secret("id", "SENTINEL-SECRET"))
            .request_timeout(Duration::from_secs(10))
            .build()
            .unwrap()
            .fetch_token()
            .await
            .unwrap_err();
        assert_outage(&error, &format!("127.0.0.1:{port}"), "refused");
        assert!(error.to_string().contains("connect failed"), "{error}");
        assert_eq!(
            io_kind(&error),
            Some(std::io::ErrorKind::ConnectionRefused),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn a_refusal_is_fatal() {
        let refused = r#"{"error":"invalid_client","error_description":"SENTINEL-BODY"}"#;
        let (error, _) = failure(answer(400, refused), true).await;
        assert_refusal(&error, "400");
        assert!(error.to_string().contains("invalid_client"), "{error}");
        for status in [401, 403, 404] {
            let (error, _) = failure(answer(status, "SENTINEL-BODY"), true).await;
            assert_refusal(&error, &status.to_string());
        }

        let html = "<html>SENTINEL-BODY</html>";
        let cases = [
            ("200 HTML", answer(200, html)),
            ("no access_token", answer(200, r#"{"token_type":"Bearer"}"#)),
            (
                "oversized body",
                Endpoint::Respond(b"HTTP/1.1 200 OK\r\nContent-Length: 99999999\r\n\r\n".to_vec()),
            ),
            (
                "malformed status line",
                Endpoint::Respond(b"SENTINEL-BODY\r\n\r\n".to_vec()),
            ),
        ];
        for (case, endpoint) in cases {
            let (error, _) = failure(endpoint, true).await;
            assert_refusal(&error, case);
        }

        // The endpoint's certificate is issued by the test CA, which the
        // default WebPKI roots do not trust: a TLS verdict, not an outage.
        let (error, _) = failure(answer(200, "{}"), false).await;
        assert_refusal(&error, "untrusted certificate");
        assert!(
            error.to_string().contains("TLS handshake failed"),
            "{error}"
        );
    }

    #[test]
    fn a_malformed_endpoint_url_fails_the_build() {
        for url in [
            "https://",
            "https://:443/token",
            "https://idp.example.com:99999/token",
            "https://idp.example.com:x/token",
            "https://user:SENTINEL-SECRET@idp.example.com/token",
            "https://[::1/token",
        ] {
            let error = OidcTokenProvider::builder(url)
                .credentials(ClientCredentials::secret("id", "s"))
                .build()
                .unwrap_err();
            assert!(
                matches!(error, KrafkaError::Config { .. }),
                "{url}: {error:?}"
            );
            assert!(!error.to_string().contains("SENTINEL"), "{url}: {error}");
        }
    }
}

//! SASL/OAUTHBEARER authentication (RFC 7628, KIP-255).
//!
//! Implements the SASL/OAUTHBEARER mechanism for Kafka. The client sends an
//! OAuth 2.0 bearer token in the GS2 framing format, and the server validates
//! the token against its configured OAuth/OIDC provider.
//!
//! # Token format (RFC 7628)
//!
//! The initial client response uses the GS2 framing:
//!
//! ```text
//! n,,\x01auth=Bearer <token>\x01\x01
//! ```
//!
//! Optional SASL extensions can be appended before the terminator:
//!
//! ```text
//! n,,\x01auth=Bearer <token>\x01key1=value1\x01key2=value2\x01\x01
//! ```
//!
//! # Usage
//!
//! ```rust,ignore
//! use krafka::auth::{AuthConfig, OAuthBearerToken};
//!
//! // Static token
//! let config = AuthConfig::sasl_oauthbearer("my-jwt-token");
//!
//! // Token with SASL extensions (e.g., Confluent Cloud)
//! let token = OAuthBearerToken::new("my-jwt-token")
//!     .with_extension("logicalCluster", "lkc-123")
//!     .with_extension("identityPoolId", "pool-456");
//! let config = AuthConfig::sasl_oauthbearer_token(token);
//!
//! // Automatic token refresh via a `CredentialProvider` (recommended)
//! let config = AuthConfig::sasl_oauthbearer_provider(|| async {
//!     let jwt = my_oauth_client.get_access_token().await?;
//!     Ok(OAuthBearerToken::new(jwt))
//! });
//! ```

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::Instant;

use tokio::sync::{Mutex, Notify, RwLock};
use tokio::task::JoinHandle;
use tracing::{debug, warn};
use zeroize::{Zeroize, ZeroizeOnDrop};

use super::{CredentialProvider, ErasedCredentialProvider};
use crate::error::{KrafkaError, Result};
use crate::metrics::ConnectionRecorder;

const OAUTHBEARER_EXPIRY_SKEW_MARGIN_MS: i64 = 30_000;

/// Maximum time a token with an *unknown* expiry may be served from cache.
///
/// A token without `lifetime_ms` carries no expiry the client can reason
/// about, but it is not immortal: the real `exp` claim inside the JWT still
/// applies and the provider may rotate the credential at any time. Caching
/// such a token for the lifetime of the process means every reconnect after
/// the true expiry re-sends a dead credential — the client locks itself out
/// permanently and no amount of retrying recovers it.
///
/// Bounding the entry by wall-clock age turns that permanent failure into at
/// most one stale-token window. Five minutes is well under any realistic
/// OAuth access-token lifetime (typically 15 min – 1 h), so it costs only a
/// handful of extra provider calls per hour.
pub(crate) const OAUTHBEARER_UNKNOWN_EXPIRY_MAX_AGE: Duration = Duration::from_secs(300);

/// Least time between provider calls while a failed refresh is covered by a
/// cached token that is still valid.
const REFRESH_RETRY_FLOOR: Duration = Duration::from_secs(1);

fn current_epoch_ms() -> Result<i64> {
    let d = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| KrafkaError::auth("system clock predates Unix epoch"))?;
    i64::try_from(d.as_millis()).map_err(|_| KrafkaError::auth("current epoch_ms overflows i64"))
}

/// Internal state shared across all clones of [`OAuthTokenCache`].
///
/// Wrapped in `Arc` so cloning the handle shares the cache and the coalescing
/// mutex rather than creating independent instances.
struct OAuthTokenStoreInner {
    provider: Arc<dyn ErasedCredentialProvider<OAuthBearerToken>>,
    /// Most recently fetched token. `None` until the first call to `token`.
    cached: RwLock<Option<CachedToken>>,
    /// At most one refresh in flight at a time. Concurrent callers that find
    /// the cached token stale queue behind this lock; the first winner fetches
    /// while the rest get the result on unlock. It guards the last failure,
    /// which callers share for [`REFRESH_RETRY_FLOOR`] when nothing usable
    /// is cached.
    refreshing: Mutex<Option<Failure>>,
    changed: Notify,
    /// Connection metrics to report token fetches into, once a pool has bound
    /// itself. See [`OAuthTokenCache::bind_metrics`].
    metrics: OnceLock<Arc<ConnectionRecorder>>,
}

impl OAuthTokenStoreInner {
    /// Fetch one token from the wrapped provider, recording the outcome.
    ///
    /// Every fetch in the crate goes through here — the on-connect resolution
    /// and the background proactive refresh both — so the counters cannot
    /// cover one path and miss the other.
    ///
    /// The `warn!` on failure names the OAuth round trip as the cause, which
    /// connection failures alone would not.
    async fn fetch(&self) -> Result<OAuthBearerToken> {
        let started = Instant::now();
        let result = self.provider.credentials_erased().await.and_then(|token| {
            token.validate()?;
            if token.is_expired() {
                return Err(KrafkaError::auth(
                    "OAuth provider returned an expired token",
                ));
            }
            Ok(token)
        });
        match result {
            Ok(token) => {
                if let Some(metrics) = self.metrics.get() {
                    metrics.record_oauth_token_fetch(started.elapsed(), token.lifetime_ms());
                }
                debug!(
                    lifetime_ms = token.lifetime_ms(),
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    "OAUTHBEARER token fetched"
                );
                Ok(token)
            }
            Err(e) => {
                if let Some(metrics) = self.metrics.get() {
                    metrics.record_oauth_token_fetch_failure();
                }
                warn!(
                    retriable = e.is_retriable(),
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    "OAUTHBEARER token fetch failed"
                );
                Err(e)
            }
        }
    }

    /// After a failed refresh: return the cached token while it is usable
    /// and hold further provider calls off for [`REFRESH_RETRY_FLOOR`].
    /// Otherwise return `error`.
    ///
    /// The caller holds `refreshing`.
    async fn fall_back(&self, error: KrafkaError) -> Result<OAuthBearerToken> {
        let mut cached = self.cached.write().await;
        let Some(entry) = cached.as_mut().filter(|entry| entry.usable()) else {
            return Err(error);
        };
        entry.retry_after = Some(Instant::now() + REFRESH_RETRY_FLOOR);
        warn!(
            lifetime_ms = entry.token.lifetime_ms(),
            "OAUTHBEARER refresh failed; serving the cached token while it is valid"
        );
        Ok(entry.token.clone())
    }
}

/// A failed fetch, shared with the callers behind it.
struct Failure {
    at: Instant,
    error: KrafkaError,
}

impl Failure {
    /// The error, while it is younger than [`REFRESH_RETRY_FLOOR`].
    fn recent(failure: &Option<Self>) -> Option<KrafkaError> {
        failure
            .as_ref()
            .filter(|f| f.at.elapsed() < REFRESH_RETRY_FLOOR)
            .map(|f| f.error.clone())
    }
}

/// A cached token together with the instant it was fetched.
///
/// The fetch instant is what makes [`OAUTHBEARER_UNKNOWN_EXPIRY_MAX_AGE`]
/// enforceable for tokens that carry no `lifetime_ms`.
#[derive(Clone)]
struct CachedToken {
    token: OAuthBearerToken,
    fetched_at: Instant,
    /// Set after a failed refresh: until then, callers take this entry
    /// without calling the provider, as long as it is [usable](Self::usable).
    retry_after: Option<Instant>,
}

impl CachedToken {
    fn new(token: OAuthBearerToken) -> Self {
        Self {
            token,
            fetched_at: Instant::now(),
            retry_after: None,
        }
    }

    /// Whether this entry may still be served when a refresh fails.
    ///
    /// A dated token until its expiry. An undated token for one more
    /// unknown-expiry period after it went stale, so never longer than
    /// twice [`OAUTHBEARER_UNKNOWN_EXPIRY_MAX_AGE`] after its fetch.
    fn usable(&self) -> bool {
        match self.token.lifetime_ms() {
            Some(_) => !self.token.is_expired(),
            None => self.fetched_at.elapsed() < 2 * OAUTHBEARER_UNKNOWN_EXPIRY_MAX_AGE,
        }
    }

    /// Whether a caller may take this entry without calling the provider:
    /// it is fresh, or a refresh failed under a second ago and it is usable.
    fn servable(&self) -> bool {
        !self.is_stale()
            || (self.retry_after.is_some_and(|at| Instant::now() < at) && self.usable())
    }

    /// Whether this entry must be replaced before use.
    ///
    /// Two independent conditions, either of which disqualifies the entry:
    ///
    /// - the token declares an expiry and is inside the 30 s skew window
    ///   ([`OAuthBearerToken::needs_refresh`]); or
    /// - the token declares **no** expiry and the entry is older than
    ///   [`OAUTHBEARER_UNKNOWN_EXPIRY_MAX_AGE`].
    ///
    /// The second condition is the load-bearing one. `needs_refresh()` is
    /// `lifetime_ms.is_some_and(..)`, which is `false` when `lifetime_ms` is
    /// `None` — exactly how `OAuthBearerToken::new(jwt)` builds a token. On
    /// that path alone the cache would hold one JWT forever.
    fn is_stale(&self) -> bool {
        if self.token.lifetime_ms().is_none() {
            return self.fetched_at.elapsed() >= OAUTHBEARER_UNKNOWN_EXPIRY_MAX_AGE;
        }
        self.token.needs_refresh()
    }
}

/// A renewable bearer token shared by application code and Kafka.
///
/// Cloning shares the same cache. Calls refresh on demand. A connected
/// Kafka pool also refreshes in the background. Use a separate cache for
/// each identity, audience and scope. Only share a token with a service
/// it was issued for.
///
/// Pass a clone to [`AuthConfig::sasl_oauthbearer_cache`](super::AuthConfig::sasl_oauthbearer_cache).
#[derive(Clone)]
pub struct OAuthTokenCache(Arc<OAuthTokenStoreInner>);

impl OAuthTokenCache {
    /// Wrap a provider without starting any tasks or fetching a token.
    pub fn new(provider: impl CredentialProvider<OAuthBearerToken> + 'static) -> Self {
        Self(Arc::new(OAuthTokenStoreInner {
            provider: Arc::new(provider),
            cached: RwLock::new(None),
            refreshing: Mutex::new(None),
            changed: Notify::new(),
            metrics: OnceLock::new(),
        }))
    }

    /// Report token fetches into `metrics`.
    ///
    /// Called by [`ConnectionPool`](crate::network::ConnectionPool) when it
    /// starts the proactive-refresh task, so `oauth_token_fetches`,
    /// `oauth_token_fetch_failures`, `oauth_token_fetch_latency` and
    /// `oauth_token_expiry_epoch_ms` show up on the same
    /// [`ConnectionRecorder`] a client already exports.
    ///
    /// **First binding wins.** All clones of a handle share one store, so an
    /// [`AuthConfig`](super::AuthConfig) cloned across two pools reports into
    /// whichever bound first. Every fetch is still logged either way, and
    /// clients that share a pool — the recommended shape — share one
    /// `ConnectionRecorder` anyway.
    pub(crate) fn bind_metrics(&self, metrics: Arc<ConnectionRecorder>) {
        // `set` fails only when already bound, which is exactly the
        // first-binding-wins rule; there is nothing to report.
        let _ = self.0.metrics.set(metrics);
    }

    /// Return a fresh token, using the cache when available.
    ///
    /// Concurrent callers share a successful refresh. The cache refreshes
    /// 30 seconds before expiry or after five minutes if expiry is unknown.
    /// Each token is an owned snapshot. Call again for the next request.
    ///
    /// When a refresh fails, the cached token is returned while it is still
    /// valid: a dated token until its expiry, an undated one for up to ten
    /// minutes after its fetch. The failure is counted and logged, and the
    /// provider is called at most once a second until it recovers. With no
    /// valid token cached, callers waiting on a failed fetch, or arriving
    /// within a second of it, get its error without another provider call.
    ///
    /// # Errors
    /// Returns the provider error when no valid cached token remains, and
    /// rejects malformed or expired tokens.
    pub async fn token(&self) -> Result<OAuthBearerToken> {
        // Fast path: cached token is fresh, or covers a recent failure.
        if let Some(token) = self.servable().await {
            return Ok(token);
        }

        // Slow path: coalesce concurrent refreshes under one lock.
        let mut failure = self.0.refreshing.lock().await;

        // Re-check after acquiring the lock — another task may have already
        // refreshed, or failed and set the retry floor.
        if let Some(token) = self.servable().await {
            return Ok(token);
        }
        // Nothing usable, and the fetch before us failed under a second ago:
        // share its error rather than call a failing provider again.
        if let Some(error) = Failure::recent(&failure) {
            return Err(error);
        }

        match self.0.fetch().await {
            Ok(token) => {
                *failure = None;
                *self.0.cached.write().await = Some(CachedToken::new(token.clone()));
                self.0.changed.notify_waiters();
                Ok(token)
            }
            Err(error) => {
                let result = self.0.fall_back(error).await;
                if let Err(error) = &result {
                    *failure = Some(Failure {
                        at: Instant::now(),
                        error: error.clone(),
                    });
                }
                result
            }
        }
    }

    async fn servable(&self) -> Option<OAuthBearerToken> {
        let guard = self.0.cached.read().await;
        guard
            .as_ref()
            .filter(|entry| entry.servable())
            .map(|entry| entry.token.clone())
    }

    /// Test-only: seed the cache with a token whose fetch instant is
    /// backdated by `age`.
    #[cfg(test)]
    pub(crate) async fn test_seed_cache(&self, token: OAuthBearerToken, age: Duration) {
        let fetched_at = Instant::now().checked_sub(age).unwrap_or_else(Instant::now);
        *self.0.cached.write().await = Some(CachedToken {
            token,
            fetched_at,
            retry_after: None,
        });
    }

    /// Start a background task that proactively refreshes the token before expiry.
    ///
    /// Recompute the timer whenever a connection installs a new token. Wait
    /// for the first successful login instead of polling an empty cache.
    pub(crate) fn start_refresh_task(&self, budget: Duration) -> JoinHandle<()> {
        let inner = self.0.clone();
        tokio::spawn(async move {
            loop {
                let changed = inner.changed.notified();
                let cached = inner.cached.read().await;
                let Some(entry) = cached.as_ref() else {
                    drop(cached);
                    changed.await;
                    continue;
                };
                let fetched = entry.fetched_at;
                let delay = match entry.token.lifetime_ms() {
                    Some(expiry) => {
                        let remaining =
                            expiry.saturating_sub(current_epoch_ms().unwrap_or(i64::MAX));
                        // Never spin on a successful response whose entire
                        // lifetime is shorter than the normal skew margin.
                        let ms = remaining
                            .saturating_sub(OAUTHBEARER_EXPIRY_SKEW_MARGIN_MS)
                            .max(0);
                        Duration::from_millis(ms as u64)
                            .max(Duration::from_secs(1).saturating_sub(fetched.elapsed()))
                    }
                    None => OAUTHBEARER_UNKNOWN_EXPIRY_MAX_AGE.saturating_sub(fetched.elapsed()),
                };
                drop(cached);
                tokio::select! {
                    ()=changed=>continue,
                    ()=tokio::time::sleep(delay)=>{}
                }
                let guard = inner.refreshing.lock().await;
                if inner
                    .cached
                    .read()
                    .await
                    .as_ref()
                    .is_none_or(|t| t.fetched_at != fetched)
                {
                    continue;
                }
                match tokio::time::timeout(budget, inner.fetch()).await {
                    Ok(Ok(token)) => {
                        let mut guard = guard;
                        *guard = None;
                        *inner.cached.write().await = Some(CachedToken::new(token));
                        inner.changed.notify_waiters();
                    }
                    result => {
                        if let Some(entry) = inner.cached.write().await.as_mut() {
                            entry.retry_after = Some(Instant::now() + REFRESH_RETRY_FLOOR);
                        }
                        drop(guard);
                        if result.is_err() {
                            if let Some(metrics) = inner.metrics.get() {
                                metrics.record_oauth_token_fetch_failure();
                            }
                            warn!("OAUTHBEARER background token refresh timed out");
                        }
                        tokio::time::sleep(Duration::from_secs(5)).await;
                    }
                }
            }
        })
    }
}

impl fmt::Debug for OAuthTokenCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[OAuthBearerTokenProvider]")
    }
}

/// OAuth 2.0 bearer token for SASL/OAUTHBEARER authentication.
///
/// Implements the SASL/OAUTHBEARER mechanism as defined in RFC 7628 and KIP-255.
/// The token value is zeroized from memory on drop.
///
/// # Examples
///
/// ```rust
/// use krafka::auth::OAuthBearerToken;
///
/// // Simple token
/// let token = OAuthBearerToken::new("eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9...");
///
/// // Token with SASL extensions
/// let token = OAuthBearerToken::new("eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9...")
///     .with_extension("logicalCluster", "lkc-abc123")
///     .with_extension("identityPoolId", "pool-xyz789");
/// ```
#[derive(Clone, Zeroize, ZeroizeOnDrop)]
pub struct OAuthBearerToken {
    /// The OAuth 2.0 bearer token value (zeroized on drop).
    token_value: String,
    /// Optional SASL extensions (key=value pairs). Not secrets; skipped for zeroize.
    /// Uses `BTreeMap` for deterministic ordering.
    #[zeroize(skip)]
    extensions: BTreeMap<String, String>,
    /// Optional token expiry as milliseconds since the Unix epoch.
    ///
    /// When set, the client validates the token is not expired before sending
    /// it to the broker— preventing wasted authentication round-trips
    /// and potential infinite retry loops with stale tokens.
    #[zeroize(skip)]
    lifetime_ms: Option<i64>,
}

impl OAuthBearerToken {
    /// Create a new OAuth bearer token.
    ///
    /// The `token_value` should be a valid OAuth 2.0 access token, typically a JWT.
    ///
    /// # Example
    ///
    /// ```rust
    /// use krafka::auth::OAuthBearerToken;
    /// let token = OAuthBearerToken::new("my-jwt-token");
    /// ```
    pub fn new(token_value: impl Into<String>) -> Self {
        Self {
            token_value: token_value.into(),
            extensions: BTreeMap::new(),
            lifetime_ms: None,
        }
    }

    /// Add a SASL extension key-value pair.
    ///
    /// Extensions are sent as part of the initial OAUTHBEARER message and can be
    /// used for additional authentication context. For example, Confluent Cloud
    /// uses `logicalCluster` and `identityPoolId` extensions.
    ///
    /// # Example
    ///
    /// ```rust
    /// use krafka::auth::OAuthBearerToken;
    /// let token = OAuthBearerToken::new("my-jwt-token")
    ///     .with_extension("logicalCluster", "lkc-abc123");
    /// ```
    pub fn with_extension(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.extensions.insert(key.into(), value.into());
        self
    }

    /// Set the token expiry time as milliseconds since the Unix epoch.
    ///
    /// When set, the client validates the token is not expired before sending
    /// it to the broker and rejects tokens in the final 30 seconds before
    /// expiry to avoid clock-skew races during SASL/OAUTHBEARER handshakes.
    ///
    /// # Example
    ///
    /// ```rust
    /// use krafka::auth::OAuthBearerToken;
    /// let token = OAuthBearerToken::new("my-jwt-token")
    ///     .with_lifetime_ms(1700000000000); // expires at this epoch-ms
    /// ```
    pub fn with_lifetime_ms(mut self, lifetime_ms: i64) -> Self {
        self.lifetime_ms = Some(lifetime_ms);
        self
    }

    /// Borrow the raw bearer value without copying it or including SASL extensions.
    ///
    /// Never log this value. This token is zeroized on drop. Copies made by
    /// the caller, including HTTP headers, have their own lifetime.
    pub fn expose_token(&self) -> &str {
        &self.token_value
    }

    /// Returns the token expiry time in milliseconds since the Unix epoch, if set.
    pub fn lifetime_ms(&self) -> Option<i64> {
        self.lifetime_ms
    }

    /// Returns `true` if the token has a known expiry and that expiry is in the past.
    ///
    /// Returns `true` conservatively when the system clock is unavailable (fail-safe).
    pub fn is_expired(&self) -> bool {
        self.lifetime_ms
            .is_some_and(|lifetime_ms| current_epoch_ms().map_or(true, |now| now >= lifetime_ms))
    }

    /// Returns `true` if the token should be refreshed before starting a new
    /// SASL handshake.
    ///
    /// Tokens in their final 30 seconds are treated as stale even if their
    /// expiry timestamp is still in the future. This mirrors the common Kafka
    /// client practice of refreshing before the edge of expiry so broker/client
    /// clock skew does not cause avoidable authentication failures.
    ///
    /// Returns `true` conservatively when the system clock is unavailable (fail-safe).
    pub fn needs_refresh(&self) -> bool {
        self.lifetime_ms.is_some_and(|lifetime_ms| {
            current_epoch_ms().map_or(true, |now| {
                now >= lifetime_ms.saturating_sub(OAUTHBEARER_EXPIRY_SKEW_MARGIN_MS)
            })
        })
    }

    /// Validate the token value and extension key/value pairs for GS2-frame safety.
    ///
    /// The GS2 framing format (RFC 7628) uses `\x01` as a separator and requires
    /// the token value to consist of printable ASCII characters only (0x21–0x7E
    /// plus 0x20 SPACE, excluding the `\x01` control character used as a
    /// field separator). Null bytes and other control characters would silently
    /// corrupt the handshake payload and cause broker authentication failures
    /// that are difficult to diagnose.
    ///
    /// Returns `Err` if the token value or any extension key/value contains
    /// a `\x01` byte, a null byte, or any non-printable/non-ASCII character.
    pub fn validate(&self) -> crate::error::Result<()> {
        if self.token_value.is_empty() {
            return Err(crate::error::KrafkaError::auth(
                "OAuthBearer token value must not be empty",
            ));
        }
        if let Some(bad) = self
            .token_value
            .bytes()
            .find(|&b| !(0x20..=0x7E).contains(&b))
        {
            return Err(crate::error::KrafkaError::auth(format!(
                "OAuthBearer token value contains an invalid byte 0x{bad:02X}; \
                 token must consist of printable ASCII characters (0x20–0x7E) only"
            )));
        }
        for (key, value) in &self.extensions {
            for s in [key.as_str(), value.as_str()] {
                if let Some(bad) = s.bytes().find(|&b| !(0x20..=0x7E).contains(&b)) {
                    return Err(crate::error::KrafkaError::auth(format!(
                        "OAuthBearer extension key/value contains an invalid byte 0x{bad:02X}; \
                         extension strings must consist of printable ASCII characters only"
                    )));
                }
            }
        }
        Ok(())
    }

    /// Build the initial client response in GS2 framing format (RFC 7628).
    ///
    /// Format: `n,,\x01auth=Bearer <token>[\x01key=value]*\x01\x01`
    pub(crate) fn to_gs2_initial_response(&self) -> Vec<u8> {
        // Pre-calculate capacity to avoid reallocations
        let mut capacity = 3 + 1 + 12 + self.token_value.len() + 2; // n,,\x01auth=Bearer \x01\x01
        for (k, v) in &self.extensions {
            capacity += 1 + k.len() + 1 + v.len(); // \x01key=value
        }

        let mut response = Vec::with_capacity(capacity);

        // GS2 header: no channel binding, no authorization identity
        response.extend_from_slice(b"n,,");

        // Authorization: Bearer <token>
        response.push(0x01);
        response.extend_from_slice(b"auth=Bearer ");
        response.extend_from_slice(self.token_value.as_bytes());

        // SASL extensions
        for (key, value) in &self.extensions {
            response.push(0x01);
            response.extend_from_slice(key.as_bytes());
            response.push(b'=');
            response.extend_from_slice(value.as_bytes());
        }

        // Terminator
        response.push(0x01);
        response.push(0x01);

        response
    }

    /// Process the server's response after the initial client message.
    ///
    /// On success, the server sends an empty response. On failure, the server
    /// sends a JSON error payload with status, scope, and OpenID configuration.
    ///
    /// Returns `Ok(())` on success or an error with the server's message on failure.
    pub(crate) fn process_server_response(&self, challenge: &[u8]) -> Result<()> {
        // Empty challenge means the server accepted the token
        if challenge.is_empty() {
            return Ok(());
        }

        // A broker can reflect the bearer token in its error body.
        Err(KrafkaError::auth("OAUTHBEARER authentication failed"))
    }
}

impl fmt::Debug for OAuthBearerToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OAuthBearerToken")
            .field("token_value", &"[REDACTED]")
            .field("extensions", &self.extensions.len())
            .field("lifetime_ms", &self.lifetime_ms)
            .finish()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cache_rejects_bad_tokens_and_redacts_values() {
        for token in [
            OAuthBearerToken::new("bad\r\nvalue"),
            OAuthBearerToken::new("expired").with_lifetime_ms(0),
        ] {
            let cache = OAuthTokenCache::new(move || {
                let token = token.clone();
                async move { Ok(token) }
            });
            assert!(cache.token().await.is_err());
            assert!(cache.0.cached.read().await.is_none());
        }
        let cache = OAuthTokenCache::new(|| async {
            Ok(OAuthBearerToken::new("private-value").with_extension("name", "value"))
        });
        let token = cache.token().await.unwrap();
        assert_eq!(token.expose_token(), "private-value");
        assert!(!format!("{cache:?} {token:?}").contains("private-value"));
    }

    #[test]
    fn test_oauthbearer_token_basic() {
        let token = OAuthBearerToken::new("my-jwt-token");
        let response = token.to_gs2_initial_response();

        // Verify GS2 format: n,,\x01auth=Bearer my-jwt-token\x01\x01
        let expected = b"n,,\x01auth=Bearer my-jwt-token\x01\x01";
        assert_eq!(response, expected);
    }

    #[test]
    fn test_oauthbearer_token_with_single_extension() {
        let token = OAuthBearerToken::new("my-token").with_extension("logicalCluster", "lkc-123");
        let response = token.to_gs2_initial_response();
        let response_str = String::from_utf8_lossy(&response);

        assert!(response_str.starts_with("n,,\x01auth=Bearer my-token"));
        assert!(response_str.contains("\x01logicalCluster=lkc-123"));
        assert!(response_str.ends_with("\x01\x01"));
    }

    #[test]
    fn test_oauthbearer_token_with_multiple_extensions() {
        let token = OAuthBearerToken::new("tok")
            .with_extension("ext1", "val1")
            .with_extension("ext2", "val2");
        let response = token.to_gs2_initial_response();
        let response_str = String::from_utf8_lossy(&response);

        assert!(response_str.starts_with("n,,\x01auth=Bearer tok"));
        assert!(response_str.contains("ext1=val1"));
        assert!(response_str.contains("ext2=val2"));
        assert!(response_str.ends_with("\x01\x01"));
    }

    #[test]
    fn test_oauthbearer_debug_redacts_token() {
        let token = OAuthBearerToken::new("secret-token-value");
        let debug = format!("{token:?}");
        assert!(!debug.contains("secret-token-value"));
        assert!(debug.contains("[REDACTED]"));
    }

    #[test]
    fn test_oauthbearer_server_response_success_empty() {
        let token = OAuthBearerToken::new("tok");
        assert!(token.process_server_response(b"").is_ok());
    }

    #[test]
    fn test_oauthbearer_server_response_error_json() {
        let token = OAuthBearerToken::new("tok");
        let error_json = br#"{"status":"invalid_token","scope":"openid"}"#;
        let result = token.process_server_response(error_json);
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(!err.contains("invalid_token"));
    }

    #[test]
    fn test_oauthbearer_gs2_format_compliance() {
        // Verify exact RFC 7628 wire format
        let token = OAuthBearerToken::new("eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJhbGljZSJ9.sig");
        let response = token.to_gs2_initial_response();

        // Must start with GS2 header
        assert_eq!(&response[..3], b"n,,");
        // Followed by \x01
        assert_eq!(response[3], 0x01);
        // auth=Bearer prefix
        assert_eq!(&response[4..16], b"auth=Bearer ");
        // Ends with double \x01
        let len = response.len();
        assert_eq!(response[len - 2], 0x01);
        assert_eq!(response[len - 1], 0x01);
    }

    #[test]
    fn test_oauthbearer_empty_token_produces_valid_gs2() {
        // Edge case: empty token value
        let token = OAuthBearerToken::new("");
        let response = token.to_gs2_initial_response();
        assert_eq!(response, b"n,,\x01auth=Bearer \x01\x01");
    }

    // ── OAuthBearerToken::validate() ──

    #[test]
    fn test_oauthbearer_validate_valid_token() {
        let token = OAuthBearerToken::new("eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJhbGljZSJ9.sig");
        assert!(token.validate().is_ok());
    }

    #[test]
    fn test_oauthbearer_validate_empty_token_is_err() {
        let token = OAuthBearerToken::new("");
        assert!(token.validate().is_err());
    }

    #[test]
    fn test_oauthbearer_validate_null_byte_is_err() {
        let token = OAuthBearerToken::new("tok\x00en");
        assert!(token.validate().is_err(), "null byte must be rejected");
    }

    #[test]
    fn test_oauthbearer_validate_gs2_separator_is_err() {
        let token = OAuthBearerToken::new("tok\x01en");
        assert!(
            token.validate().is_err(),
            "0x01 (GS2 separator) must be rejected in token value"
        );
    }

    #[test]
    fn test_oauthbearer_validate_non_ascii_is_err() {
        // Construct a token containing a high byte (0x80) that is valid UTF-8
        // in a 2-byte sequence (U+0080, encoded as 0xC2 0x80).
        // Our validator rejects any byte > 0x7E, so this must be rejected.
        let token = OAuthBearerToken::new("\u{0080}");
        assert!(
            token.validate().is_err(),
            "non-ASCII (multi-byte UTF-8) byte must be rejected"
        );
    }

    #[test]
    fn test_oauthbearer_validate_extension_null_byte_is_err() {
        let token = OAuthBearerToken::new("valid-token").with_extension("key\x00", "value");
        assert!(
            token.validate().is_err(),
            "null byte in extension key must be rejected"
        );
    }

    #[test]
    fn test_oauthbearer_validate_extension_gs2_separator_in_value_is_err() {
        let token = OAuthBearerToken::new("valid-token").with_extension("key", "val\x01ue");
        assert!(
            token.validate().is_err(),
            "0x01 in extension value must be rejected"
        );
    }

    #[test]
    fn test_oauthbearer_validate_valid_extension() {
        let token = OAuthBearerToken::new("valid-token")
            .with_extension("logicalCluster", "lkc-abc123")
            .with_extension("identityPoolId", "pool-xyz789");
        assert!(token.validate().is_ok());
    }

    #[test]
    fn test_oauthbearer_token_clone() {
        let token = OAuthBearerToken::new("tok").with_extension("k", "v");
        let cloned = token.clone();
        assert_eq!(
            cloned.to_gs2_initial_response(),
            token.to_gs2_initial_response()
        );
    }

    #[tokio::test]
    async fn test_token_provider_closure_impl() {
        let provider = || async { Ok(OAuthBearerToken::new("from-closure")) };
        let token = provider.credentials().await.unwrap();
        assert_eq!(
            token.to_gs2_initial_response(),
            OAuthBearerToken::new("from-closure").to_gs2_initial_response()
        );
    }

    #[tokio::test]
    async fn test_token_provider_handle() {
        let handle = OAuthTokenCache::new(|| async { Ok(OAuthBearerToken::new("handle-token")) });
        let token = handle.token().await.unwrap();
        assert_eq!(
            token.to_gs2_initial_response(),
            OAuthBearerToken::new("handle-token").to_gs2_initial_response()
        );
    }

    #[test]
    fn test_token_provider_handle_clone() {
        let handle = OAuthTokenCache::new(|| async { Ok(OAuthBearerToken::new("tok")) });
        let cloned = handle.clone();
        // Both point to the same Arc
        assert!(Arc::ptr_eq(&handle.0, &cloned.0));
    }

    #[test]
    fn test_token_provider_handle_debug_no_secrets() {
        let handle = OAuthTokenCache::new(|| async { Ok(OAuthBearerToken::new("super-secret")) });
        let debug = format!("{handle:?}");
        assert_eq!(debug, "[OAuthBearerTokenProvider]");
        assert!(!debug.contains("super-secret"));
    }

    #[tokio::test]
    async fn test_token_provider_error_propagation() {
        let handle = OAuthTokenCache::new(|| async { Err(KrafkaError::auth("token expired")) });
        let result = handle.token().await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("token expired"));
    }

    #[tokio::test]
    async fn test_token_provider_struct_impl() {
        struct StaticProvider {
            token: String,
        }
        impl CredentialProvider<OAuthBearerToken> for StaticProvider {
            async fn credentials(&self) -> Result<OAuthBearerToken> {
                Ok(OAuthBearerToken::new(self.token.clone()))
            }
        }

        let provider = StaticProvider {
            token: "struct-token".to_string(),
        };
        let handle = OAuthTokenCache::new(provider);
        let token = handle.token().await.unwrap();
        assert_eq!(
            token.to_gs2_initial_response(),
            OAuthBearerToken::new("struct-token").to_gs2_initial_response()
        );
    }

    #[test]
    fn test_oauthbearer_token_not_expired_without_lifetime() {
        let token = OAuthBearerToken::new("tok");
        assert!(!token.is_expired());
        assert!(token.lifetime_ms().is_none());
    }

    #[test]
    fn test_oauthbearer_token_not_expired_future_lifetime() {
        // Set expiry 1 hour in the future
        let future_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64
            + 3_600_000;
        let token = OAuthBearerToken::new("tok").with_lifetime_ms(future_ms);
        assert!(!token.is_expired());
        assert_eq!(token.lifetime_ms(), Some(future_ms));
    }

    #[test]
    fn test_oauthbearer_token_expired_past_lifetime() {
        // Set expiry 1 hour in the past
        let past_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64
            - 3_600_000;
        let token = OAuthBearerToken::new("tok").with_lifetime_ms(past_ms);
        assert!(token.is_expired());
    }

    #[test]
    fn test_oauthbearer_token_needs_refresh_near_expiry() {
        let near_future_ms = current_epoch_ms().unwrap() + 10_000;
        let token = OAuthBearerToken::new("tok").with_lifetime_ms(near_future_ms);

        assert!(!token.is_expired());
        assert!(token.needs_refresh());
    }

    #[test]
    fn test_oauthbearer_token_does_not_need_refresh_with_safe_margin() {
        let future_ms = current_epoch_ms().unwrap() + 60_000;
        let token = OAuthBearerToken::new("tok").with_lifetime_ms(future_ms);

        assert!(!token.needs_refresh());
    }

    // ── An unknown-expiry token must never be cached forever ───────────

    #[test]
    fn test_cached_token_without_lifetime_is_fresh_when_new() {
        let entry = CachedToken::new(OAuthBearerToken::new("jwt"));
        assert!(
            !entry.is_stale(),
            "a just-fetched token must be served from cache"
        );
    }

    #[test]
    fn test_cached_token_without_lifetime_goes_stale_with_age() {
        // `needs_refresh()` is `lifetime_ms.is_some_and(..)`,
        // so it is FALSE forever when lifetime_ms is None — which is exactly
        // how `OAuthBearerToken::new(jwt)` (and the crate's own doc examples)
        // build a token. Without an age bound, one JWT is cached for the whole
        // process lifetime and every reconnect after the real `exp` re-sends a
        // dead credential.
        let token = OAuthBearerToken::new("jwt");
        assert!(
            !token.needs_refresh(),
            "precondition: an unknown-expiry token never reports needs_refresh"
        );
        let entry = CachedToken {
            token,
            fetched_at: Instant::now()
                .checked_sub(OAUTHBEARER_UNKNOWN_EXPIRY_MAX_AGE + Duration::from_secs(1))
                .expect("test backdate within system uptime"),
            retry_after: None,
        };
        assert!(
            entry.is_stale(),
            "an unknown-expiry token older than the max age must be refetched"
        );
    }

    #[test]
    fn test_cached_token_with_lifetime_still_uses_skew_margin() {
        // The age bound must not weaken the existing expiry logic.
        let near = current_epoch_ms().unwrap() + 10_000;
        let entry = CachedToken::new(OAuthBearerToken::new("jwt").with_lifetime_ms(near));
        assert!(entry.is_stale(), "inside the 30s skew window");

        let far = current_epoch_ms().unwrap() + 3_600_000;
        let entry = CachedToken::new(OAuthBearerToken::new("jwt").with_lifetime_ms(far));
        assert!(!entry.is_stale(), "well outside the skew window");
    }

    // ── Token-fetch observability ───────────────────────────────────────────
    //
    // Pin the counters to actual provider calls, excluding cache hits.

    #[tokio::test]
    async fn a_successful_fetch_is_counted_with_its_expiry() {
        let metrics = Arc::new(ConnectionRecorder::default());
        let expiry = current_epoch_ms().unwrap() + 3_600_000;
        let handle = OAuthTokenCache::new(move || async move {
            Ok(OAuthBearerToken::new("jwt").with_lifetime_ms(expiry))
        });
        handle.bind_metrics(metrics.clone());

        handle.token().await.expect("provider succeeds");

        assert_eq!(metrics.oauth_token_fetches.get(), 1);
        assert_eq!(metrics.oauth_token_fetch_failures.get(), 0);
        assert_eq!(
            metrics.oauth_token_expiry_epoch_ms.get(),
            expiry as u64,
            "the dashboard's remaining-lifetime panel reads this gauge"
        );

        // A cache hit is not a fetch.
        handle.token().await.expect("cached");
        assert_eq!(
            metrics.oauth_token_fetches.get(),
            1,
            "serving from cache must not be counted as a fetch"
        );
    }

    #[tokio::test]
    async fn a_failed_fetch_is_counted_separately() {
        let metrics = Arc::new(ConnectionRecorder::default());
        let handle = OAuthTokenCache::new(|| async {
            Err(KrafkaError::auth("token endpoint returned HTTP 401"))
        });
        handle.bind_metrics(metrics.clone());

        let err = handle.token().await.expect_err("the provider fails");
        assert!(err.to_string().contains("401"), "the error must survive");

        assert_eq!(metrics.oauth_token_fetches.get(), 1);
        assert_eq!(metrics.oauth_token_fetch_failures.get(), 1);
        assert_eq!(
            metrics.oauth_token_expiry_epoch_ms.get(),
            0,
            "a failure must not claim a token expiry"
        );
    }

    /// A failure must not clear the expiry of a token that is still valid —
    /// that would make one transient blip look like a total credential loss.
    #[tokio::test]
    async fn a_failed_refresh_leaves_the_previous_expiry_alone() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let metrics = Arc::new(ConnectionRecorder::default());
        let expiry = current_epoch_ms().unwrap() + 3_600_000;
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        let handle = OAuthTokenCache::new(move || {
            let c = c.clone();
            async move {
                if c.fetch_add(1, Ordering::SeqCst) == 0 {
                    Ok(OAuthBearerToken::new("jwt").with_lifetime_ms(expiry))
                } else {
                    Err(KrafkaError::auth("identity provider unavailable"))
                }
            }
        });
        handle.bind_metrics(metrics.clone());

        handle.token().await.expect("first fetch succeeds");
        // Force the next call past the cache and past the fallback bound.
        handle
            .test_seed_cache(
                OAuthBearerToken::new("jwt"),
                2 * OAUTHBEARER_UNKNOWN_EXPIRY_MAX_AGE + Duration::from_secs(1),
            )
            .await;
        handle.token().await.expect_err("second fetch fails");

        assert_eq!(metrics.oauth_token_fetches.get(), 2);
        assert_eq!(metrics.oauth_token_fetch_failures.get(), 1);
        assert_eq!(
            metrics.oauth_token_expiry_epoch_ms.get(),
            expiry as u64,
            "a failed refresh must leave the known expiry in place"
        );
    }

    /// Metrics are optional: an unbound handle must fetch exactly as before.
    #[tokio::test]
    async fn an_unbound_handle_still_fetches() {
        let handle = OAuthTokenCache::new(|| async { Ok(OAuthBearerToken::new("jwt")) });
        assert!(handle.token().await.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn short_lived_refresh_is_paced_and_a_hung_call_releases_the_cache() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        let handle = OAuthTokenCache::new(move || {
            let n = c.fetch_add(1, Ordering::SeqCst);
            async move {
                if n == 1 {
                    std::future::pending::<()>().await;
                }
                Ok(OAuthBearerToken::new("jwt").with_lifetime_ms(current_epoch_ms()? + 15_000))
            }
        });
        let metrics = Arc::new(ConnectionRecorder::default());
        handle.bind_metrics(metrics.clone());
        let task = handle.start_refresh_task(Duration::from_millis(100));
        tokio::task::yield_now().await;
        handle.token().await.unwrap();
        tokio::task::yield_now().await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert_eq!(metrics.oauth_token_fetch_failures.get(), 1);
        // The hung refresh released the lock. The still-valid token covers
        // the failure until the retry floor lifts.
        tokio::time::timeout(Duration::from_secs(1), handle.token())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        tokio::time::sleep(Duration::from_secs(1)).await;
        tokio::time::timeout(Duration::from_secs(1), handle.token())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        task.abort();
    }

    // ── outage fallback ──────────────────────────────────────────────────

    /// A provider that fails every call and counts the calls.
    fn failing_cache() -> (OAuthTokenCache, Arc<std::sync::atomic::AtomicUsize>) {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        let cache = OAuthTokenCache::new(move || {
            c.fetch_add(1, Ordering::SeqCst);
            async { Err(KrafkaError::auth("identity provider unavailable")) }
        });
        (cache, calls)
    }

    /// With nothing cached, callers queued behind a failing fetch share its
    /// error instead of calling the provider in turn; a second later the
    /// provider is asked again.
    #[tokio::test(start_paused = true)]
    async fn callers_share_a_failed_fetch_when_nothing_is_cached() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        let cache = OAuthTokenCache::new(move || {
            c.fetch_add(1, Ordering::SeqCst);
            async {
                tokio::time::sleep(Duration::from_millis(200)).await;
                Err::<OAuthBearerToken, _>(KrafkaError::network(std::io::Error::new(
                    std::io::ErrorKind::ConnectionRefused,
                    "identity provider down",
                )))
            }
        });

        let results = futures::future::join_all((0..10).map(|_| cache.token())).await;
        for result in results {
            let error = result.unwrap_err();
            assert!(error.is_retriable(), "{error:?}");
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1, "one provider call");

        tokio::time::advance(Duration::from_millis(1100)).await;
        assert!(cache.token().await.is_err());
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2,
            "asked again after a second"
        );
    }

    /// A reconnect during an outage reuses a token the broker still accepts,
    /// and 100 concurrent dials share one provider call.
    #[tokio::test]
    async fn a_failed_refresh_serves_the_still_valid_token_to_every_caller() {
        use std::sync::atomic::Ordering;
        let (cache, calls) = failing_cache();
        let metrics = Arc::new(ConnectionRecorder::default());
        cache.bind_metrics(metrics.clone());
        let expiry = current_epoch_ms().unwrap() + 10_000;
        cache
            .test_seed_cache(
                OAuthBearerToken::new("sentinel-token").with_lifetime_ms(expiry),
                Duration::ZERO,
            )
            .await;

        let results = futures::future::join_all((0..100).map(|_| cache.token())).await;
        for result in results {
            assert_eq!(result.unwrap().expose_token(), "sentinel-token");
        }
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "one provider call per second"
        );
        assert_eq!(metrics.oauth_token_fetch_failures.get(), 1);
    }

    /// The fallback ends at the token's real expiry.
    #[tokio::test]
    async fn an_expired_token_is_never_served_after_a_failed_refresh() {
        let (cache, _) = failing_cache();
        let expired = current_epoch_ms().unwrap() - 1;
        cache
            .test_seed_cache(
                OAuthBearerToken::new("sentinel-token").with_lifetime_ms(expired),
                Duration::ZERO,
            )
            .await;
        let err = cache
            .token()
            .await
            .expect_err("an expired token is not a fallback");
        assert!(err.to_string().contains("identity provider unavailable"));
        assert!(!format!("{err} {err:?}").contains("sentinel-token"));
    }

    /// An undated token gets one more unknown-expiry period, never more.
    #[tokio::test(start_paused = true)]
    async fn an_undated_token_is_served_for_one_extra_period_only() {
        use std::sync::atomic::Ordering;
        let (cache, calls) = failing_cache();
        cache
            .test_seed_cache(OAuthBearerToken::new("undated"), Duration::ZERO)
            .await;
        tokio::time::advance(2 * OAUTHBEARER_UNKNOWN_EXPIRY_MAX_AGE - Duration::from_secs(1)).await;
        assert_eq!(cache.token().await.unwrap().expose_token(), "undated");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        tokio::time::advance(Duration::from_secs(1)).await;
        cache
            .token()
            .await
            .expect_err("ten minutes after its fetch an undated token is refused");
        assert_eq!(calls.load(Ordering::SeqCst), 2, "the floor has passed");
    }

    /// The retry floor lifts after one second, and a recovered provider
    /// replaces the fallback.
    #[tokio::test(start_paused = true)]
    async fn the_provider_is_retried_after_one_second() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        let cache = OAuthTokenCache::new(move || {
            let n = c.fetch_add(1, Ordering::SeqCst);
            async move {
                if n == 0 {
                    Err(KrafkaError::auth("identity provider unavailable"))
                } else {
                    Ok(OAuthBearerToken::new("renewed"))
                }
            }
        });
        cache
            .test_seed_cache(
                OAuthBearerToken::new("old"),
                OAUTHBEARER_UNKNOWN_EXPIRY_MAX_AGE,
            )
            .await;
        assert_eq!(cache.token().await.unwrap().expose_token(), "old");
        tokio::time::advance(Duration::from_millis(999)).await;
        assert_eq!(cache.token().await.unwrap().expose_token(), "old");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(cache.token().await.unwrap().expose_token(), "renewed");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_token_refetches_after_max_age() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        let handle = OAuthTokenCache::new(move || {
            let c = c.clone();
            async move {
                let n = c.fetch_add(1, Ordering::SeqCst);
                Ok(OAuthBearerToken::new(format!("jwt-{n}")))
            }
        });

        // First call populates the cache.
        let first = handle.token().await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // Second call is served from cache (no provider call).
        let _ = handle.token().await.unwrap();
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "fresh entry must be cached"
        );

        // Backdate the entry past the max age — the next call must refetch.
        handle
            .test_seed_cache(
                first,
                OAUTHBEARER_UNKNOWN_EXPIRY_MAX_AGE + Duration::from_secs(1),
            )
            .await;
        let refreshed = handle.token().await.unwrap();
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2,
            "a token past the unknown-expiry max age must be refetched"
        );
        assert_eq!(
            refreshed.to_gs2_initial_response(),
            OAuthBearerToken::new("jwt-1").to_gs2_initial_response()
        );
    }
}

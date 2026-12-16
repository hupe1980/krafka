//! Lazy SDK region resolution and shared credentials for MSK signing.

use super::{AwsMskIamCredentials, CredentialProvider};
use crate::{KrafkaError, Result};
use aws_config::default_provider::{
    credentials::DefaultCredentialsChain, region::DefaultRegionChain,
};
use aws_credential_types::{Credentials, provider::ProvideCredentials};
use std::time::{Duration, SystemTime};
use tokio::sync::{Mutex, OnceCell};
use tokio::time::Instant;

/// Refresh this long before a dated credential expires.
const EARLY_REFRESH: Duration = Duration::from_secs(60);
/// Refresh an undated credential after this long.
const UNDATED_MAX_AGE: Duration = Duration::from_secs(300);
/// Least time between provider calls while a failed refresh is covered by a
/// cached credential that is still valid.
const REFRESH_RETRY_FLOOR: Duration = Duration::from_secs(1);

pub(super) struct DefaultMskProvider {
    region: Option<String>,
    source: OnceCell<(String, DefaultCredentialsChain)>,
    cached: Mutex<Option<Cached>>,
}

struct Cached {
    credentials: Credentials,
    loaded: Instant,
    retry_after: Option<Instant>,
}

impl Cached {
    fn fresh(&self) -> bool {
        match self.credentials.expiry() {
            Some(at) => at
                .duration_since(SystemTime::now())
                .is_ok_and(|remaining| remaining > EARLY_REFRESH),
            None => self.loaded.elapsed() < UNDATED_MAX_AGE,
        }
    }

    /// Whether the entry may still be served after a failed refresh: until
    /// expiry, or one more period for an undated credential.
    fn usable(&self) -> bool {
        match self.credentials.expiry() {
            Some(at) => SystemTime::now() < at,
            None => self.loaded.elapsed() < 2 * UNDATED_MAX_AGE,
        }
    }

    fn servable(&self) -> bool {
        self.fresh() || (self.retry_after.is_some_and(|at| Instant::now() < at) && self.usable())
    }
}

impl DefaultMskProvider {
    pub(super) fn new(region: Option<String>) -> Self {
        Self {
            region,
            source: OnceCell::new(),
            cached: Mutex::new(None),
        }
    }

    async fn source(&self) -> Result<(String, DefaultCredentialsChain)> {
        let region = match &self.region {
            Some(region) => Some(aws_config::Region::new(region.clone())),
            None => DefaultRegionChain::builder().build().region().await,
        }
        .filter(|region| !region.as_ref().trim().is_empty())
        .ok_or_else(|| {
            KrafkaError::config("no AWS region: set AWS_REGION or a region in the AWS profile")
        })?;
        let chain = DefaultCredentialsChain::builder()
            .region(region.clone())
            .build()
            .await;
        Ok((region.as_ref().to_owned(), chain))
    }

    // Direct SDK provider calls bypass the SDK client's identity cache.
    // Keep the lock across a miss so concurrent dials share one lookup.
    // Cancellation drops the guard and leaves the next dial free to retry.
    async fn load(&self, provider: &impl ProvideCredentials) -> Result<Credentials> {
        let mut cached = self.cached.lock().await;
        if let Some(entry) = cached.as_ref().filter(|entry| entry.servable()) {
            return Ok(entry.credentials.clone());
        }
        let loaded = match provider.provide_credentials().await {
            Ok(credentials)
                if credentials
                    .expiry()
                    .is_some_and(|at| at <= SystemTime::now()) =>
            {
                Err(KrafkaError::auth(
                    "AWS credential provider returned expired credentials",
                ))
            }
            Ok(credentials) => Ok(credentials),
            Err(e) => Err(KrafkaError::config(format!(
                "Failed to load AWS credentials: {e}"
            ))),
        };
        match loaded {
            Ok(credentials) => {
                *cached = Some(Cached {
                    credentials: credentials.clone(),
                    loaded: Instant::now(),
                    retry_after: None,
                });
                Ok(credentials)
            }
            Err(error) => {
                let Some(entry) = cached.as_mut().filter(|entry| entry.usable()) else {
                    return Err(error);
                };
                entry.retry_after = Some(Instant::now() + REFRESH_RETRY_FLOOR);
                tracing::warn!(
                    "AWS credential refresh failed; serving the cached credentials while they are valid"
                );
                Ok(entry.credentials.clone())
            }
        }
    }
}

impl CredentialProvider<AwsMskIamCredentials> for DefaultMskProvider {
    async fn credentials(&self) -> Result<AwsMskIamCredentials> {
        let (region, provider) = self.source.get_or_try_init(|| self.source()).await?;
        let credentials = self.load(provider).await?;
        let mut msk = AwsMskIamCredentials::new(
            credentials.access_key_id(),
            credentials.secret_access_key(),
            region.clone(),
        );
        if let Some(token) = credentials.session_token() {
            msk = msk.with_session_token(token);
        }
        Ok(msk)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use aws_credential_types::credential_fn::provide_credentials_fn;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    #[tokio::test(start_paused = true)]
    async fn concurrent_dials_share_one_lookup_and_renew_undated_credentials() {
        let cache = DefaultMskProvider::new(None);
        let calls = Arc::new(AtomicUsize::new(0));
        let provider = provide_credentials_fn({
            let calls = calls.clone();
            move || {
                let n = calls.fetch_add(1, Ordering::SeqCst);
                async move {
                    tokio::task::yield_now().await;
                    Ok(Credentials::new(
                        n.to_string(),
                        "secret",
                        None,
                        None,
                        "test",
                    ))
                }
            }
        });
        for n in 0..2 {
            let (a, b, c) = tokio::join!(
                cache.load(&provider),
                cache.load(&provider),
                cache.load(&provider)
            );
            for result in [a, b, c, cache.load(&provider).await] {
                assert_eq!(result.unwrap().access_key_id(), n.to_string());
            }
            assert_eq!(calls.load(Ordering::SeqCst), n + 1);
            tokio::time::advance(Duration::from_secs(300)).await;
        }
    }

    /// A provider that succeeds once with `first`, then always fails.
    fn flaky(first: Credentials) -> (impl ProvideCredentials, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        let provider = provide_credentials_fn(move || {
            let n = c.fetch_add(1, Ordering::SeqCst);
            let first = first.clone();
            async move {
                if n == 0 {
                    Ok(first)
                } else {
                    Err(
                        aws_credential_types::provider::error::CredentialsError::provider_error(
                            "sts unavailable",
                        ),
                    )
                }
            }
        });
        (provider, calls)
    }

    #[tokio::test]
    async fn a_failed_refresh_serves_dated_credentials_until_they_expire() {
        let expiry = SystemTime::now() + Duration::from_secs(10);
        let cache = DefaultMskProvider::new(None);
        let (provider, calls) = flaky(Credentials::new(
            "key",
            "sentinel-secret",
            Some("sentinel-session".into()),
            Some(expiry),
            "test",
        ));
        cache.load(&provider).await.unwrap();
        let results = futures::future::join_all((0..100).map(|_| cache.load(&provider))).await;
        for result in results {
            assert_eq!(result.unwrap().access_key_id(), "key");
        }
        assert_eq!(calls.load(Ordering::SeqCst), 2, "one STS call per second");

        // At expiry the provider error surfaces.
        let expired = DefaultMskProvider::new(None);
        let (provider, _) = flaky(Credentials::new(
            "key",
            "sentinel-secret",
            None,
            Some(SystemTime::now() + Duration::from_millis(50)),
            "test",
        ));
        expired.load(&provider).await.unwrap();
        tokio::time::sleep(Duration::from_millis(60)).await;
        let err = expired.load(&provider).await.unwrap_err();
        assert!(
            err.to_string().contains("Failed to load AWS credentials"),
            "{err}"
        );
        assert!(!format!("{err} {err:?}").contains("sentinel"));
    }

    #[tokio::test(start_paused = true)]
    async fn undated_credentials_get_one_extra_period_after_a_failed_refresh() {
        let cache = DefaultMskProvider::new(None);
        let (provider, calls) = flaky(Credentials::new("key", "secret", None, None, "test"));
        cache.load(&provider).await.unwrap();
        tokio::time::advance(Duration::from_secs(599)).await;
        assert_eq!(cache.load(&provider).await.unwrap().access_key_id(), "key");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        tokio::time::advance(Duration::from_millis(999)).await;
        cache.load(&provider).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2, "inside the retry floor");
        tokio::time::advance(Duration::from_millis(1)).await;
        cache
            .load(&provider)
            .await
            .expect_err("ten minutes after the load nothing valid remains");
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn expired_aws_result_is_retryable_and_cancellation_releases_waiters() {
        let cache = DefaultMskProvider::new(None);
        let stalled = provide_credentials_fn(std::future::pending);
        let mut future = Box::pin(cache.load(&stalled));
        assert!(futures::poll!(&mut future).is_pending());
        drop(future);
        let expired = Credentials::new("old", "secret", None, Some(SystemTime::UNIX_EPOCH), "test");
        assert!(cache.load(&expired).await.is_err());
        let fresh = Credentials::new("new", "secret", None, None, "test");
        assert_eq!(cache.load(&fresh).await.unwrap().access_key_id(), "new");
    }

    #[tokio::test]
    async fn sdk_region_is_optional_and_explicit_region_wins() {
        use crate::auth::AuthConfig;
        // Isolate SDK discovery from developer profiles and metadata.
        const CHILD: &str = "KRAFKA_TEST_ISOLATED_REGION";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "auth::default_msk::tests::sdk_region_is_optional_and_explicit_region_wins",
                ])
                .env_clear()
                .env(CHILD, "1")
                .env("AWS_EC2_METADATA_DISABLED", "true")
                .env(
                    "AWS_CONFIG_FILE",
                    std::env::current_exe().unwrap().join("absent-config"),
                )
                .env("AWS_ACCESS_KEY_ID", "test")
                .env("AWS_SECRET_ACCESS_KEY", "secret")
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            return;
        }
        let missing = AuthConfig::aws_msk_iam_auto()
            .resolve_msk_iam_provider()
            .await
            .unwrap_err();
        assert!(missing.to_string().contains("AWS_REGION"));
        let explicit = AuthConfig::aws_msk_iam_default_chain("us-west-2")
            .resolve_msk_iam_provider()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            explicit.aws_msk_iam_credentials().unwrap().region(),
            "us-west-2"
        );
    }

    /// The message is shown to operators: it names the deployment remedy,
    /// not a Rust API.
    #[tokio::test]
    async fn blank_region_is_actionable() {
        let config = super::super::AuthConfig::aws_msk_iam_default_chain(" ");
        let err = config.resolve_msk_iam_provider().await.unwrap_err();
        assert!(matches!(err, KrafkaError::Config { .. }), "{err:?}");
        let message = err.to_string();
        assert!(message.contains("AWS_REGION"), "{message}");
        assert!(!message.contains("::"), "{message}");
    }
}

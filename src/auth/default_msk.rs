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

pub(super) struct DefaultMskProvider {
    region: Option<String>,
    source: OnceCell<(String, DefaultCredentialsChain)>,
    cached: Mutex<Option<(Credentials, Instant)>>,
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
            KrafkaError::config(
                "Missing MSK signing region. Set AWS_REGION or use AuthConfig::aws_msk_iam_default_chain(region)",
            )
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
        if let Some((credentials, loaded)) = cached.as_ref() {
            let fresh = match credentials.expiry() {
                Some(at) => at
                    .duration_since(SystemTime::now())
                    .is_ok_and(|remaining| remaining > Duration::from_secs(60)),
                None => loaded.elapsed() < Duration::from_secs(300),
            };
            if fresh {
                return Ok(credentials.clone());
            }
        }
        let credentials = provider
            .provide_credentials()
            .await
            .map_err(|e| KrafkaError::config(format!("Failed to load AWS credentials: {e}")))?;
        if credentials
            .expiry()
            .is_some_and(|at| at <= SystemTime::now())
        {
            return Err(KrafkaError::auth(
                "AWS credential provider returned expired credentials",
            ));
        }
        *cached = Some((credentials.clone(), Instant::now()));
        Ok(credentials)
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
#[allow(clippy::unwrap_used)]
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

    #[tokio::test]
    async fn blank_region_is_actionable() {
        let config = super::super::AuthConfig::aws_msk_iam_default_chain(" ");
        assert!(
            config
                .resolve_msk_iam_provider()
                .await
                .unwrap_err()
                .to_string()
                .contains("AWS_REGION")
        );
    }
}

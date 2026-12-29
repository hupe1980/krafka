//! A build with neither built-in crypto backend: plaintext needs no provider,
//! TLS without one is a configuration error, and an installed one is used.
//!
//! One test in its own binary, because installing a provider is global and
//! cannot be undone.

#![cfg(all(
    feature = "rustls-no-provider",
    feature = "test-broker",
    feature = "oauth-oidc",
    not(any(feature = "ring", feature = "aws-lc-rs"))
))]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use krafka::auth::oidc::{ClientCredentials, OidcTokenProvider};
use krafka::auth::{AuthConfig, TlsConfig};
use krafka::testing::FakeBroker;
use krafka::{Kafka, KafkaBuilder, KrafkaError, Record};
use tokio::net::TcpListener;

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn oidc() -> Result<OidcTokenProvider, KrafkaError> {
    OidcTokenProvider::builder("https://127.0.0.1:1/token")
        .credentials(ClientCredentials::secret("id", "secret"))
        .build()
}

fn assert_names_the_fix(error: &KrafkaError) {
    assert!(matches!(error, KrafkaError::Config { .. }), "{error:?}");
    assert!(!error.is_retriable());
    let text = error.to_string();
    for fix in ["install_default()", "`ring`", "`aws-lc-rs`"] {
        assert!(text.contains(fix), "{fix} is missing from: {text}");
    }
}

#[tokio::test]
async fn the_application_brings_the_provider_or_uses_no_tls() {
    let log = Captured::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_env_filter("krafka=debug")
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("t", 1);
    let producer = broker.kafka().connect().await.unwrap().producer();
    let producer = producer.build().await.unwrap();
    let record = Record::new("t", b"plaintext".as_slice());
    let _ = producer.send(record).await.unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let tls = || -> KafkaBuilder {
        Kafka::builder(address.clone()).security(AuthConfig::ssl(TlsConfig::new()))
    };
    tls().validate().unwrap();
    let error = tokio::time::timeout(Duration::from_secs(1), tls().connect())
        .await
        .expect("a missing provider is reported without retrying")
        .unwrap_err();
    assert_names_the_fix(&error);
    assert_names_the_fix(&oidc().unwrap_err());
    let accepted = tokio::time::timeout(Duration::from_millis(50), listener.accept()).await;
    assert!(accepted.is_err(), "the client opened a connection");

    rustls_graviola::default_provider()
        .install_default()
        .unwrap();
    oidc().unwrap();
    let connect = tokio::spawn(tls().connect());
    let hello = tokio::time::timeout(Duration::from_secs(5), async {
        let (mut stream, _) = listener.accept().await.unwrap();
        tokio::io::AsyncReadExt::read_u8(&mut stream).await.unwrap()
    });
    assert_eq!(hello.await.unwrap(), 22, "a TLS handshake record");
    connect.abort();

    let log = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
    assert!(log.contains(r#"provider="process default""#), "{log}");
}

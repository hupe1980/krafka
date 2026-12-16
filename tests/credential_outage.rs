//! An identity-provider outage is retriable end to end; it never makes a
//! client fatal.
//!
//! A loopback HTTPS token endpoint that can be switched between answering 503
//! and issuing a token, in front of a fake broker that requires SASL/OAUTHBEARER.

#![cfg(all(feature = "test-broker", feature = "oauth-oidc"))]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use krafka::auth::{AuthConfig, ClientCredentials, OidcTokenProvider};
use krafka::producer::Record;
use krafka::testing::{ApiKey, Control, FakeBroker};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const TOKEN: &str = "good-token";
const TIMEOUT: Duration = Duration::from_secs(2);

fn testdata(name: &str) -> String {
    format!("{}/src/auth/testdata/{name}", env!("CARGO_MANIFEST_DIR"))
}

/// A token endpoint that issues `TOKEN` for two seconds while up and answers
/// 503 while down.
struct IdentityProvider {
    url: String,
    up: Arc<AtomicBool>,
    unavailable: Arc<AtomicUsize>,
}

impl IdentityProvider {
    async fn start() -> Self {
        let certs = CertificateDer::pem_file_iter(testdata("server.pem"))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let key = PrivateKeyDer::from_pem_file(testdata("server.key")).unwrap();
        let config = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("https://{}/token", listener.local_addr().unwrap());
        let up = Arc::new(AtomicBool::new(true));
        let unavailable = Arc::new(AtomicUsize::new(0));
        let (state, count) = (Arc::clone(&up), Arc::clone(&unavailable));
        tokio::spawn(async move {
            loop {
                let (tcp, _) = listener.accept().await.unwrap();
                let (acceptor, state, count) =
                    (acceptor.clone(), Arc::clone(&state), Arc::clone(&count));
                tokio::spawn(async move {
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
                    let response = if state.load(Ordering::SeqCst) {
                        let body = format!(r#"{{"access_token":"{TOKEN}","expires_in":2}}"#);
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}",
                            body.len()
                        )
                    } else {
                        count.fetch_add(1, Ordering::SeqCst);
                        "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n".to_string()
                    };
                    let _ = tls.write_all(response.as_bytes()).await;
                    let _ = tls.shutdown().await;
                });
            }
        });
        Self {
            url,
            up,
            unavailable,
        }
    }

    fn set_up(&self, up: bool) {
        self.up.store(up, Ordering::SeqCst);
    }

    fn security(&self) -> AuthConfig {
        let provider = OidcTokenProvider::builder(&self.url)
            .credentials(ClientCredentials::secret("client", "secret"))
            .ca_cert(testdata("ca.pem"))
            .request_timeout(TIMEOUT)
            .build()
            .unwrap();
        AuthConfig::sasl_oauthbearer_cache(provider.into_cache())
    }
}

/// A producer whose token expired while the identity provider was down
/// reconnects once the provider is back, and its send is delivered.
#[tokio::test]
async fn a_producer_rides_out_an_identity_provider_outage() {
    let idp = IdentityProvider::start().await;
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("t", 1);
    broker.require_sasl_oauthbearer(TOKEN);

    let producer = Arc::new(
        broker
            .kafka()
            .security(idp.security())
            .request_timeout(TIMEOUT)
            .connect_timeout(TIMEOUT)
            .connect()
            .await
            .unwrap()
            .producer()
            .delivery_timeout(Duration::from_secs(15))
            .build()
            .await
            .unwrap(),
    );
    let before = producer
        .send(Record::new("t", b"before".to_vec()).partition(0))
        .await
        .unwrap();
    assert_eq!(before.offset, 0);

    // Let the cached token expire while the provider is down, then cut the
    // connection: the next send needs a new connection and a new token.
    idp.set_up(false);
    tokio::time::sleep(Duration::from_millis(2500)).await;
    broker.on_once(ApiKey::Produce, |_| Control::Disconnect);
    let send = tokio::spawn({
        let producer = Arc::clone(&producer);
        async move {
            producer
                .send(Record::new("t", b"during".to_vec()).partition(0))
                .await
        }
    });
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        !send.is_finished(),
        "the send must wait out the outage, not fail: {:?}",
        send.await
    );
    let refused_during_outage = idp.unavailable.load(Ordering::SeqCst);
    idp.set_up(true);

    let during = send
        .await
        .unwrap()
        .expect("delivered once the provider recovers");
    assert_eq!(during.offset, 1);
    assert!(refused_during_outage > 0, "the reconnect met the outage");
    let values: Vec<_> = broker
        .all_records("t")
        .unwrap()
        .into_iter()
        .map(|r| r.value.unwrap())
        .collect();
    assert_eq!(values, [&b"before"[..], &b"during"[..]]);
}

/// Connecting while the token endpoint refuses connections is a retriable
/// error that names the token endpoint, not a broker.
#[tokio::test]
async fn connecting_during_an_outage_is_retriable() {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let provider = OidcTokenProvider::builder(format!("https://127.0.0.1:{port}/token"))
        .credentials(ClientCredentials::secret("client", "secret"))
        .build()
        .unwrap();
    let broker = FakeBroker::start().await.unwrap();
    broker.require_sasl_oauthbearer(TOKEN);

    let error = broker
        .kafka()
        .security(AuthConfig::sasl_oauthbearer_cache(provider.into_cache()))
        .request_timeout(TIMEOUT)
        .connect_timeout(TIMEOUT)
        .connect()
        .await
        .expect_err("no token, no connection");
    assert!(error.is_retriable(), "{error:?}");
    assert!(!error.is_fatal(), "{error:?}");
    assert!(
        error
            .to_string()
            .contains(&format!("token endpoint 127.0.0.1:{port}")),
        "{error}"
    );
}

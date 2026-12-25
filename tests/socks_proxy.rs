//! A SOCKS5 proxy between the client and the brokers: every connection goes
//! through it, and a builder kept from a failed connect builds again.

#![cfg(feature = "test-broker")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use krafka::consumer::AutoOffsetReset;
use krafka::testing::FakeBroker;
use krafka::{Kafka, KafkaBuilder, ProxyConfig, Record};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const T: Duration = Duration::from_secs(2);
const USER: &str = "proxy-user";
const PASSWORD: &str = "proxy-password";

/// A SOCKS5 server that requires a username and password. It resolves every
/// hostname to the loopback address, as a proxy inside the broker's network
/// resolves names the client cannot.
struct Proxy {
    address: String,
    refuse: Arc<AtomicBool>,
    tunnels: Arc<AtomicUsize>,
}

impl Proxy {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = Self {
            address: listener.local_addr().unwrap().to_string(),
            refuse: Arc::default(),
            tunnels: Arc::default(),
        };
        let (refuse, tunnels) = (Arc::clone(&proxy.refuse), Arc::clone(&proxy.tunnels));
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let (refuse, tunnels) = (Arc::clone(&refuse), Arc::clone(&tunnels));
                tokio::spawn(async move {
                    let _ = serve(client, &refuse, &tunnels).await;
                });
            }
        });
        proxy
    }
}

async fn read_vec(stream: &mut TcpStream, len: usize) -> std::io::Result<Vec<u8>> {
    let mut buf = vec![0; len];
    stream.read_exact(&mut buf).await?;
    Ok(buf)
}

async fn serve(
    mut client: TcpStream,
    refuse: &AtomicBool,
    tunnels: &AtomicUsize,
) -> std::io::Result<()> {
    let methods = read_vec(&mut client, 2).await?[1];
    let methods = read_vec(&mut client, methods.into()).await?;
    if !methods.contains(&2) {
        return client.write_all(&[5, 0xff]).await;
    }
    client.write_all(&[5, 2]).await?;
    let user_len = read_vec(&mut client, 2).await?[1];
    let user = read_vec(&mut client, user_len.into()).await?;
    let password_len = client.read_u8().await?;
    let password = read_vec(&mut client, password_len.into()).await?;
    if user != USER.as_bytes() || password != PASSWORD.as_bytes() {
        return client.write_all(&[1, 1]).await;
    }
    client.write_all(&[1, 0]).await?;

    match read_vec(&mut client, 4).await?[3] {
        1 => drop(read_vec(&mut client, 4).await?),
        3 => {
            let len = client.read_u8().await?;
            drop(read_vec(&mut client, len.into()).await?);
        }
        other => panic!("unexpected address type {other}"),
    }
    let port = client.read_u16().await?;
    if refuse.load(Ordering::SeqCst) {
        return client.write_all(&[5, 5, 0, 1, 0, 0, 0, 0, 0, 0]).await;
    }
    let mut broker = TcpStream::connect(("127.0.0.1", port)).await?;
    client.write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0]).await?;
    tunnels.fetch_add(1, Ordering::SeqCst);
    tokio::io::copy_bidirectional(&mut client, &mut broker).await?;
    Ok(())
}

/// The bootstrap name resolves only at the proxy.
fn kafka(broker: &FakeBroker, proxy: &Proxy, password: &str) -> KafkaBuilder {
    let port = broker.broker_addr(0).unwrap().port();
    Kafka::builder(format!("broker.invalid:{port}"))
        .proxy(ProxyConfig::with_credentials(
            &proxy.address,
            USER,
            password,
        ))
        .request_timeout(T)
        .connect_timeout(T)
}

#[tokio::test]
async fn records_travel_through_an_authenticated_proxy() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("orders", 1);
    let proxy = Proxy::start().await;
    let kafka = kafka(&broker, &proxy, PASSWORD).connect().await.unwrap();

    let producer = kafka.producer().build().await.unwrap();
    let _ = producer.send(Record::new("orders", "v")).await.unwrap();
    let consumer = kafka
        .consumer("g")
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .build()
        .await
        .unwrap();
    consumer.subscribe(["orders"]).await.unwrap();
    let record = tokio::time::timeout(Duration::from_secs(10), consumer.recv())
        .await
        .expect("a record arrives")
        .unwrap()
        .expect("the consumer is open");

    assert_eq!(record.value_str(), Some("v"));
    assert!(proxy.tunnels.load(Ordering::SeqCst) > 0);
}

#[tokio::test]
async fn a_refused_proxy_password_fails_the_connect_without_printing_it() {
    let broker = FakeBroker::start().await.unwrap();
    let proxy = Proxy::start().await;

    let error = kafka(&broker, &proxy, "hunter2-wrong")
        .connect()
        .await
        .expect_err("the proxy refuses the password");

    let report = format!("{error} {error:?}");
    assert!(report.contains("SOCKS5 proxy error"), "{report}");
    assert!(!report.contains("hunter2"), "{report}");
    assert_eq!(proxy.tunnels.load(Ordering::SeqCst), 0);
}

/// A transport checks its settings once, keeps the builder, and connects on
/// first use and again after a failed connect.
#[tokio::test]
async fn a_kept_builder_builds_again_after_a_failed_connect() {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic("orders", 1);
    let proxy = Proxy::start().await;
    let checked = kafka(&broker, &proxy, PASSWORD)
        .producer()
        .linger(Duration::ZERO);
    checked.validate().unwrap();

    proxy.refuse.store(true, Ordering::SeqCst);
    let error = checked
        .clone()
        .build()
        .await
        .expect_err("the proxy refuses the tunnel");
    assert!(error.is_retriable(), "{error}");
    assert!(error.to_string().contains("connection refused"), "{error}");

    proxy.refuse.store(false, Ordering::SeqCst);
    let producer = checked.clone().build().await.unwrap();
    let _ = producer.send(Record::new("orders", "v")).await.unwrap();
}

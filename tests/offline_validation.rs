//! Every client's settings are checked without a broker, a network or an
//! async runtime: these are plain `#[test]`s, so a validation that touched
//! Tokio would panic. A builder from `KafkaBuilder` checks the connection
//! settings with the role's, and `build` on it connects.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::Duration;

use krafka::auth::{AuthConfig, TlsConfig};
use krafka::producer::Acks;
use krafka::{Kafka, KrafkaError, Properties, ProxyConfig};

const MIB: usize = 1024 * 1024;

fn config_error(result: krafka::Result<()>, mentions: &str) {
    match result {
        Err(error @ KrafkaError::Config { .. }) => {
            assert!(error.to_string().contains(mentions), "{error}");
        }
        other => panic!("expected a config error naming {mentions}: {other:?}"),
    }
}

#[test]
fn a_batch_fits_the_buffer_up_to_the_byte() {
    let producer = Kafka::builder("broker:9092")
        .producer()
        .buffer_memory(32 * MIB);
    producer.validate().unwrap();
    let producer = producer.batch_size(32 * MIB);
    producer.validate().unwrap();
    config_error(
        producer.batch_size(32 * MIB + 1).validate(),
        "batch_size must not exceed buffer_memory",
    );
}

#[test]
fn a_batch_fits_the_request_up_to_the_byte() {
    let producer = Kafka::builder("broker:9092")
        .producer()
        .max_request_size(MIB)
        .batch_size(MIB);
    producer.validate().unwrap();
    config_error(
        producer.batch_size(MIB + 1).validate(),
        "batch_size must not exceed max_request_size",
    );
}

/// `delivery_timeout` is checked against the connection's request timeout,
/// which only the `KafkaBuilder` knows.
#[test]
fn the_delivery_timeout_is_checked_against_the_request_timeout() {
    let builder = Kafka::builder("broker:9092").request_timeout(Duration::from_secs(60));
    config_error(
        builder
            .producer()
            .linger(Duration::ZERO)
            .delivery_timeout(Duration::from_secs(30))
            .validate(),
        "delivery_timeout",
    );
}

#[test]
fn connection_settings_are_checked_with_the_role() {
    config_error(
        Kafka::builder(" ").producer().validate(),
        "bootstrap_servers",
    );
    config_error(
        Kafka::builder("broker:9092")
            .request_timeout(Duration::from_secs(1))
            .connect_timeout(Duration::from_secs(5))
            .consumer("group")
            .validate(),
        "request_timeout",
    );
    config_error(
        Kafka::builder("broker:9092")
            .max_in_flight_requests(0)
            .share_consumer("group")
            .validate(),
        "max_in_flight_requests",
    );
    config_error(
        Kafka::builder("broker:9092")
            .set("security.protocol", "SASL_SSL")
            .unwrap()
            .validate(),
        "sasl",
    );
    Kafka::builder("broker:9092").validate().unwrap();
}

/// SOCKS5 carries 1 to 255 bytes of each proxy credential.
#[test]
fn proxy_credentials_are_checked_offline() {
    let long = |len| "x".repeat(len);
    let check = |user: String, password: String| {
        Kafka::builder("broker:9092")
            .proxy(ProxyConfig::with_credentials("proxy:1080", user, password))
            .validate()
    };
    check(long(1), long(1)).unwrap();
    check(long(255), long(255)).unwrap();
    for len in [0, 256] {
        config_error(check(long(len), long(1)), "proxy username");
        config_error(check(long(1), long(len)), "proxy password");
        let report = format!("{:?}", check(long(1), long(len)));
        assert!(!report.contains("xxx"), "{report}");
    }
}

/// A revocation list on a client that verifies no certificate would look like
/// a check and be none.
#[test]
fn a_revocation_list_without_verification_is_refused_offline() {
    let builder = |tls: TlsConfig| Kafka::builder("localhost:9093").security(AuthConfig::ssl(tls));
    builder(TlsConfig::new().with_crl("/etc/kafka/ca.crl"))
        .validate()
        .unwrap();
    let error = builder(TlsConfig::insecure().with_crl("/etc/kafka/ca.crl"))
        .producer()
        .validate()
        .unwrap_err()
        .to_string();
    assert!(error.contains("TlsConfig::insecure()"), "{error}");
}

#[test]
fn transactional_settings_are_checked_offline() {
    let producer = Kafka::builder("broker:9092").producer();
    producer.validate_transactional("tx").unwrap();
    config_error(producer.validate_transactional(""), "transactional_id");
    let producer = producer.acks(Acks::Leader).idempotent(false);
    producer.validate().unwrap();
    config_error(producer.validate_transactional("tx"), "idempotent");
}

#[test]
fn every_role_is_checked_offline() {
    let kafka = || Kafka::builder("broker:9092");
    config_error(
        kafka()
            .consumer("group")
            .session_timeout(Duration::ZERO)
            .validate(),
        "session_timeout",
    );
    kafka().consumer_without_group().validate().unwrap();
    config_error(kafka().share_consumer("").validate(), "group_id");
}

/// A `client.properties` file is checked whole: the connection keys by the
/// handle's builder, the producer keys by the producer's.
#[test]
fn a_properties_file_is_checked_whole() {
    let props = Properties::parse(
        "bootstrap.servers=broker:9092\n\
         request.timeout.ms=60000\n\
         linger.ms=0\n\
         delivery.timeout.ms=30000\n",
    )
    .unwrap();
    let producer = Kafka::builder_from_properties(&props)
        .unwrap()
        .producer()
        .properties(&props)
        .unwrap();
    config_error(producer.validate(), "delivery_timeout");
}

/// No credential reaches a validation error or a builder's `Debug` form.
#[test]
fn validation_reports_and_debug_never_carry_a_credential() {
    const SECRET: &str = "hunter2-do-not-print";
    let kafka = || {
        Kafka::builder("broker:9092")
            .security(krafka::auth::AuthConfig::sasl_plain("alice", SECRET))
            .max_in_flight_requests(0)
    };
    let mut reports = vec![format!("{:?}", kafka()), format!("{:?}", kafka().clone())];
    reports.push(format!("{:?}", kafka().validate()));
    let producer = kafka().producer();
    reports.push(format!("{producer:?} {:?}", producer.validate()));
    let consumer = kafka().consumer("group");
    reports.push(format!("{consumer:?} {:?}", consumer.validate()));
    let share = kafka().share_consumer("group");
    reports.push(format!("{share:?} {:?}", share.validate()));
    let props = Properties::parse(&format!(
        "bootstrap.servers=broker:9092\nsecurity.protocol=SASL_PLAINTEXT\n\
         sasl.mechanism=PLAIN\nsasl.username=\nsasl.password={SECRET}\n"
    ))
    .unwrap();
    let from_props = Kafka::builder_from_properties(&props).unwrap();
    reports.push(format!("{from_props:?} {:?}", from_props.validate()));
    for report in &reports {
        assert!(
            report.contains("Err") || report.contains("Builder"),
            "{report}"
        );
        assert!(!report.contains(SECRET), "{report}");
    }
}

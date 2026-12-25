#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use super::*;
use crate::Kafka;
use crate::auth::{SaslMechanism, SecurityProtocol};

fn props(pairs: &[(&str, &str)]) -> Properties {
    pairs.iter().copied().collect()
}

fn handle() -> KafkaBuilder {
    Kafka::builder("localhost:9092")
}

// ---- parsing ----------------------------------------------------------------

#[test]
fn parse_reads_java_properties_syntax() {
    let text = "# comment\n\
                ! also a comment\n\
                \n\
                bootstrap.servers = b1:9092,\\\n    b2:9092\n\
                client.id:orders\n\
                linger.ms 5\n\
                sasl.jaas.config=a\\=b\\tc\\u0041\n\
                client.id=billing\n";
    let props = Properties::parse(text).unwrap();
    assert_eq!(props.get("bootstrap.servers"), Some("b1:9092,b2:9092"));
    assert_eq!(
        props.get("client.id"),
        Some("billing"),
        "the last value wins"
    );
    assert_eq!(props.get("linger.ms"), Some("5"));
    assert_eq!(props.get("sasl.jaas.config"), Some("a=b\tcA"));
    assert_eq!(props.iter().count(), 4);
}

#[test]
fn a_malformed_escape_names_the_line_and_not_its_text() {
    let err = Properties::parse("a=1\nsasl.password=SENTINEL\\u12\n").unwrap_err();
    let message = err.to_string();
    assert!(message.contains("line 2"), "{message}");
    assert!(!message.contains("SENTINEL"), "{message}");
}

#[test]
fn from_file_reads_a_file_and_names_a_missing_one() {
    let dir = std::env::temp_dir().join(format!("krafka-props-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("client.properties");
    std::fs::write(&path, "linger.ms=7\n").unwrap();
    assert_eq!(
        Properties::from_file(&path).unwrap().get("linger.ms"),
        Some("7")
    );
    let err = Properties::from_file(dir.join("missing.properties")).unwrap_err();
    assert!(err.to_string().contains("missing.properties"), "{err}");
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn from_vars_maps_kafka_variables_onto_supported_keys() {
    let props = Properties::from_vars(
        [
            ("KAFKA_LINGER_MS", "5"),
            ("KAFKA_SASL_USERNAME", "alice"),
            ("KAFKA_SASL_MECHANISMS", "PLAIN"),
            ("KAFKA_SSL_CA_LOCATION", "/ca.pem"),
            ("KAFKA_HOME", "/opt/kafka"),
            ("KAFKA_OPTS", "-Xmx1g"),
            ("KAFKA_CLIENT_ID", " "),
            ("KAFKA_BATCH_NUM_MESSAGES", "10"),
            ("PATH", "/bin"),
        ]
        .map(|(k, v)| (k.to_string(), v.to_string())),
    );
    assert_eq!(props.get("linger.ms"), Some("5"));
    assert_eq!(props.get("sasl.username"), Some("alice"));
    assert_eq!(props.get("sasl.mechanisms"), Some("PLAIN"));
    assert_eq!(props.get("ssl.ca.location"), Some("/ca.pem"));
    assert_eq!(
        props.iter().count(),
        4,
        "unknown, unsupported and empty variables are ignored: {props:?}"
    );
}

// ---- every mapped key sets its field -----------------------------------------

/// Values that differ from each builder's default. A row without one fails
/// the read-back test, so a new row needs a value here.
fn samples(key: &str) -> &'static [&'static str] {
    match key {
        "bootstrap.servers" => &["b9:9092"],
        "client.id" | "group.remote.assignor" | "group.instance.id" | "client.rack" => &["r1"],
        "metadata.recovery.strategy" => &["none"],
        "allow.auto.create.topics"
        | "partitioner.rack.aware"
        | "transaction.two.phase.commit.enable" => &["true"],
        "socket.nagle.disable" | "enable.idempotence" | "enable.auto.commit" => &["false"],
        "enable.metrics.push" => &["false", "true"],
        "send.buffer.bytes" | "receive.buffer.bytes" => &["65536"],
        "max.in.flight.requests.per.connection" | "max.poll.records" => &["3"],
        "acks" => &["1"],
        "compression.type" => &["gzip"],
        "compression.gzip.level" | "compression.zstd.level" => &["5"],
        "auto.offset.reset" => &["earliest"],
        "isolation.level" => &["read_committed"],
        "partition.assignment.strategy" => &["roundrobin"],
        "group.protocol" => &["consumer"],
        "share.acknowledgement.mode" => &["explicit"],
        "share.acquire.mode" => &["record_limit"],
        key if key.ends_with(".ms") || key.ends_with(".bytes") || key.ends_with(".size") => {
            &["1234"]
        }
        "buffer.memory" => &["1234"],
        key if matches!(lookup(key).map(|r| r.target), Some(Target::Security)) => &["x"],
        _ => panic!("no sample value for {key}: add one"),
    }
}

/// Keys that accept only krafka's fixed behaviour and set nothing.
const FIXED: &[(&str, &str, &str)] = &[
    (
        "client.dns.lookup",
        "use_all_dns_ips",
        "resolve_canonical_bootstrap_servers_only",
    ),
    ("sasl.oauthbearer.method", "oidc", "default"),
    (
        "sasl.login.callback.handler.class",
        "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler",
        "com.example.Handler",
    ),
    (
        "sasl.client.callback.handler.class",
        "software.amazon.msk.auth.iam.IAMClientCallbackHandler",
        "com.example.Handler",
    ),
    ("ssl.endpoint.identification.algorithm", "https", ""),
    ("enable.ssl.certificate.verification", "true", "false"),
    ("partitioner.adaptive.partitioning.enable", "true", "false"),
];

/// Apply `key` (and every alias) to `make()` and require the builder to
/// change, and every alias to change it the same way.
fn reads_back<B: Apply>(make: impl Fn() -> B, snapshot: impl Fn(&B) -> String) -> usize {
    let mut checked = 0;
    for row in ROWS {
        if B::setter(row).is_none() || FIXED.iter().any(|(k, _, _)| *k == row.key) {
            continue;
        }
        let before = snapshot(&make());
        let after = samples(row.key)
            .iter()
            .map(|value| snapshot(&set(make(), row.key, value).unwrap()))
            .find(|after| *after != before)
            .unwrap_or_else(|| panic!("{} on {} sets nothing", row.key, B::NAME));
        for alias in row.aliases {
            let value = samples(row.key)
                .iter()
                .find(|value| snapshot(&set(make(), row.key, value).unwrap()) == after)
                .unwrap();
            assert_eq!(
                snapshot(&set(make(), alias, value).unwrap()),
                after,
                "{alias} must set what {} sets",
                row.key
            );
        }
        checked += 1;
    }
    checked
}

#[tokio::test]
async fn every_mapped_key_reads_back_on_its_builder() {
    let kafka = Kafka::detached();
    let checked = reads_back(handle, KafkaBuilder::snapshot)
        + reads_back(|| kafka.producer(), ProducerBuilder::snapshot)
        + reads_back(|| kafka.consumer("g"), ConsumerBuilder::snapshot)
        + reads_back(|| kafka.share_consumer("g"), ShareConsumerBuilder::snapshot)
        + reads_back(|| kafka.admin(), AdminClient::snapshot);
    let settable: usize = ROWS
        .iter()
        .filter(|row| !FIXED.iter().any(|(k, _, _)| *k == row.key))
        .map(|row| match row.target {
            Target::Handle(_) | Target::Security => 1,
            Target::Role(r) => {
                usize::from(r.producer.is_some())
                    + usize::from(r.consumer.is_some())
                    + usize::from(r.share.is_some())
                    + usize::from(r.admin.is_some())
            }
            Target::Application(_) | Target::Unsupported(_) => 0,
        })
        .sum();
    assert_eq!(checked, settable, "every (key, builder) pair is read back");
}

#[tokio::test]
async fn fixed_keys_accept_krafkas_behaviour_and_refuse_the_rest() {
    fn check<B: Apply>(
        make: impl Fn() -> B,
        snapshot: impl Fn(&B) -> String,
        (key, accepted, refused): (&str, &str, &str),
    ) {
        assert_eq!(
            snapshot(&set(make(), key, accepted).unwrap()),
            snapshot(&make()),
            "{key}"
        );
        let err = set(make(), key, refused).err().expect("refused");
        assert!(matches!(err, KrafkaError::Config { .. }), "{key}: {err:?}");
        assert!(err.to_string().contains(&format!("{key}:")), "{key}: {err}");
    }
    let kafka = Kafka::detached();
    for &row in FIXED {
        if row.0.starts_with("partitioner.") {
            check(|| kafka.producer(), ProducerBuilder::snapshot, row);
        } else {
            check(handle, KafkaBuilder::snapshot, row);
        }
    }
}

#[test]
fn values_parse_as_java_spells_them() {
    let consumer = |key: &str, value: &str| {
        set(Kafka::detached().consumer("g"), key, value)
            .unwrap()
            .snapshot()
    };
    assert!(consumer("auto.offset.reset", "by_duration:P1DT2H30M").contains("ByDuration(95400s)"));
    assert!(consumer("auto.offset.reset", "smallest").contains("Earliest"));
    assert!(
        consumer(
            "partition.assignment.strategy",
            "org.apache.kafka.clients.consumer.CooperativeStickyAssignor, range"
        )
        .contains("[CooperativeSticky, Range]")
    );
    for bad in [
        "by_duration:",
        "by_duration:P",
        "by_duration:1D",
        "by_duration:PT1.5H",
    ] {
        assert!(
            set(Kafka::detached().consumer("g"), "auto.offset.reset", bad).is_err(),
            "{bad}"
        );
    }
    assert_eq!(iso_duration("pt0.5s"), Some(Duration::from_millis(500)));
    assert!(
        set(handle(), "send.buffer.bytes", "-1").unwrap().snapshot() == handle().snapshot(),
        "-1 is the OS default"
    );
}

// ---- routing --------------------------------------------------------------

#[tokio::test]
async fn each_builder_applies_its_own_keys_and_skips_the_others() {
    let file = props(&[
        ("bootstrap.servers", "b1:9092"),
        ("security.protocol", "SASL_SSL"),
        ("linger.ms", "5"),
        ("max.poll.records", "3"),
        ("default.api.timeout.ms", "1000"),
        ("group.id", "orders"),
        (
            "key.serializer",
            "org.apache.kafka.common.serialization.StringSerializer",
        ),
        ("schema.registry.url", "https://sr"),
        ("basic.auth.user.info", "key:secret"),
    ]);
    let kafka = Kafka::detached();
    let h = handle().properties(&file).unwrap();
    assert_eq!(
        h.snapshot(),
        set(
            set(handle(), "bootstrap.servers", "b1:9092").unwrap(),
            "security.protocol",
            "SASL_SSL"
        )
        .unwrap()
        .snapshot()
    );
    assert_eq!(
        kafka.producer().properties(&file).unwrap().snapshot(),
        set(kafka.producer(), "linger.ms", "5").unwrap().snapshot()
    );
    assert_eq!(
        kafka.consumer("g").properties(&file).unwrap().snapshot(),
        set(kafka.consumer("g"), "max.poll.records", "3")
            .unwrap()
            .snapshot()
    );
    assert_eq!(
        kafka
            .share_consumer("g")
            .properties(&file)
            .unwrap()
            .snapshot(),
        set(kafka.share_consumer("g"), "max.poll.records", "3")
            .unwrap()
            .snapshot()
    );
    assert_eq!(
        kafka.admin().properties(&file).unwrap().snapshot(),
        set(kafka.admin(), "default.api.timeout.ms", "1000")
            .unwrap()
            .snapshot()
    );
}

#[tokio::test]
async fn set_names_the_builder_that_takes_a_key() {
    let kafka = Kafka::detached();
    let err = kafka.consumer("g").set("linger.ms", "5").unwrap_err();
    assert!(err.to_string().contains("ProducerBuilder"), "{err}");
    let err = kafka.producer().set("request.timeout.ms", "5").unwrap_err();
    assert!(err.to_string().contains("Kafka::builder"), "{err}");
    let err = handle().set("group.id", "orders").unwrap_err();
    assert!(err.to_string().contains("Kafka::consumer"), "{err}");
    let err = kafka.producer().set("transactional.id", "tx").unwrap_err();
    assert!(err.to_string().contains("build_transactional"), "{err}");
}

// ---- unknown and unsupported keys ---------------------------------------------

#[test]
fn an_unknown_key_names_the_closest_supported_key() {
    for (typo, suggestion) in [
        ("lingr.ms", "linger.ms"),
        ("sasl.pasword", "sasl.password"),
        ("bootstrap.server", "bootstrap.servers"),
        ("auto.offset.rest", "auto.offset.reset"),
        ("securty.protocol", "security.protocol"),
        ("max.poll.record", "max.poll.records"),
        ("enable.idempotency", "enable.idempotence"),
    ] {
        let err = handle()
            .properties(&props(&[(typo, "SENTINEL")]))
            .unwrap_err();
        assert!(matches!(err, KrafkaError::Config { .. }), "{typo}: {err:?}");
        assert!(
            err.to_string()
                .contains(&format!("did you mean {suggestion}?")),
            "{typo}: {err}"
        );
    }
    let err = handle()
        .set("completely.unrelated.setting", "1")
        .unwrap_err();
    assert!(!err.to_string().contains("did you mean"), "{err}");
}

#[test]
fn an_unsupported_key_names_the_reason() {
    for (key, reason) in [
        ("batch.num.messages", "batch.size"),
        ("retries", "delivery.timeout.ms"),
        ("sasl.kerberos.service.name", "GSSAPI"),
        ("ssl.keystore.location", "PEM"),
        ("ssl.truststore.password", "PEM"),
        ("partitioner.class", "Java classes"),
        ("partitioner.availability.timeout.ms", "unresolved"),
        ("compression.lz4.level", "LZ4"),
    ] {
        for err in [
            handle().set(key, "x").unwrap_err(),
            handle().properties(&props(&[(key, "x")])).unwrap_err(),
            Kafka::detached()
                .producer()
                .properties(&props(&[(key, "x")]))
                .unwrap_err(),
        ] {
            assert!(err.to_string().contains("not supported"), "{key}: {err}");
            assert!(err.to_string().contains(reason), "{key}: {err}");
        }
    }
}

#[test]
fn an_invalid_value_names_the_key_and_the_form() {
    for (key, form) in [
        ("linger.ms", "milliseconds"),
        ("enable.idempotence", "true or false"),
        ("acks", "all"),
        ("batch.size", "non-negative integer"),
        ("compression.type", "zstd"),
    ] {
        let err = Kafka::detached()
            .producer()
            .set(key, "SENTINEL")
            .unwrap_err();
        assert!(err.to_string().contains(&format!("{key}:")), "{key}: {err}");
        assert!(err.to_string().contains(form), "{key}: {err}");
    }
}

// ---- secrets are never echoed --------------------------------------------

const SENTINEL: &str = "SENTINEL-7d1f";

/// Run `f` with a TRACE subscriber and return everything it emitted.
fn traced(f: impl FnOnce()) -> String {
    use std::sync::{Arc, Mutex};
    #[derive(Clone, Default)]
    struct Capture(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Capture {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let capture = Capture::default();
    let writer = capture.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_writer(move || writer.clone())
        .finish();
    tracing::subscriber::with_default(subscriber, f);
    String::from_utf8(capture.0.lock().unwrap().clone()).unwrap()
}

/// Every way loading can fail, with the sentinel in the value that fails.
fn failing_loads() -> Vec<(String, Result<()>)> {
    let jaas = |v: &str| format!("{PLAIN_MODULE} required username=\"u\" password=\"{v}\"");
    let cases: Vec<(&str, Vec<(&str, String)>)> = vec![
        (
            "misspelled secret key",
            vec![("sasl.pasword", SENTINEL.into())],
        ),
        (
            "unsupported secret key",
            vec![("ssl.keystore.password", SENTINEL.into())],
        ),
        (
            "serializer secret skipped then unknown",
            vec![
                ("basic.auth.user.info", SENTINEL.into()),
                ("lingr.ms", SENTINEL.into()),
            ],
        ),
        (
            "malformed jaas",
            vec![
                ("security.protocol", "SASL_SSL".into()),
                ("sasl.mechanism", "PLAIN".into()),
                ("sasl.jaas.config", jaas(SENTINEL)),
            ],
        ),
        (
            "jaas and keys",
            vec![
                ("security.protocol", "SASL_SSL".into()),
                ("sasl.mechanism", "PLAIN".into()),
                ("sasl.jaas.config", format!("{};", jaas(SENTINEL))),
                ("sasl.password", SENTINEL.into()),
            ],
        ),
        (
            "password without SASL",
            vec![("sasl.password", SENTINEL.into())],
        ),
        (
            "key password without TLS",
            vec![("ssl.key.password", SENTINEL.into())],
        ),
        (
            "key password without key",
            vec![
                ("security.protocol", "SSL".into()),
                ("ssl.key.password", SENTINEL.into()),
            ],
        ),
        (
            "inline key without chain",
            vec![
                ("security.protocol", "SSL".into()),
                ("ssl.keystore.key", SENTINEL.into()),
            ],
        ),
        (
            "oidc secret without endpoint",
            vec![
                ("security.protocol", "SASL_SSL".into()),
                ("sasl.mechanism", "OAUTHBEARER".into()),
                (
                    "sasl.oauthbearer.client.credentials.client.secret",
                    SENTINEL.into(),
                ),
            ],
        ),
        (
            "secret in a number",
            vec![("request.timeout.ms", SENTINEL.into())],
        ),
        (
            "secret as the protocol",
            vec![("security.protocol", SENTINEL.into())],
        ),
        (
            "secret as the mechanism",
            vec![
                ("security.protocol", "SASL_SSL".into()),
                ("sasl.mechanism", SENTINEL.into()),
            ],
        ),
    ];
    cases
        .into_iter()
        .map(|(name, pairs)| {
            let props: Properties = pairs.into_iter().collect();
            let result = handle()
                .properties(&props)
                .and_then(|b| security(b.pending_security()).map(|_| ()));
            (name.to_string(), result)
        })
        .collect()
}

#[test]
fn no_error_debug_or_trace_contains_a_value() {
    let mut results = Vec::new();
    let logs = traced(|| results = failing_loads());
    assert!(!logs.contains(SENTINEL), "a trace carried a value: {logs}");
    for (name, result) in results {
        let err = result.expect_err(&name);
        assert!(matches!(err, KrafkaError::Config { .. }), "{name}: {err:?}");
        for shown in [err.to_string(), format!("{err:?}")] {
            assert!(!shown.contains(SENTINEL), "{name} echoed a value: {shown}");
        }
    }

    let loaded = props(&[("sasl.password", SENTINEL), ("sasl.jaas.config", SENTINEL)]);
    let builder = handle().properties(&loaded).unwrap();
    for shown in [format!("{loaded:?}"), format!("{builder:?}")] {
        assert!(!shown.contains(SENTINEL), "{shown}");
    }
    assert!(
        format!("{loaded:?}").contains("sasl.password"),
        "Debug lists keys"
    );
}

#[test]
fn a_misspelled_secret_key_suggests_the_key_and_omits_the_value() {
    let err = handle()
        .properties(&props(&[("sasl.pasword", SENTINEL)]))
        .unwrap_err()
        .to_string();
    assert!(err.contains("did you mean sasl.password?"), "{err}");
    assert!(!err.contains(SENTINEL), "{err}");
}

// ---- security assembly -----------------------------------------------------

fn auth(pairs: &[(&str, &str)]) -> Result<AuthConfig> {
    let builder = handle().properties(&props(pairs))?;
    security(builder.pending_security()).map(|c| c.expect("security keys were set"))
}

#[test]
fn a_confluent_style_jaas_line_configures_sasl_plain_over_tls() {
    let config = auth(&[
        ("security.protocol", "SASL_SSL"),
        ("sasl.mechanism", "PLAIN"),
        (
            "sasl.jaas.config",
            "org.apache.kafka.common.security.plain.PlainLoginModule required \
             username='KEY' password='SE\\'CRET';",
        ),
        ("ssl.endpoint.identification.algorithm", "https"),
    ])
    .unwrap();
    assert_eq!(config.security_protocol(), &SecurityProtocol::SaslSsl);
    let credentials = config.plain_credentials().unwrap();
    assert_eq!(credentials.username, "KEY");
    assert_eq!(credentials.password, "SE'CRET");
    assert!(config.tls_config().unwrap().verify_server_cert());
}

#[test]
fn sasl_username_and_password_configure_scram() {
    let config = auth(&[
        ("security.protocol", "sasl_plaintext"),
        ("sasl.mechanisms", "SCRAM-SHA-512"),
        ("sasl.username", "alice"),
        ("sasl.password", "pw"),
    ])
    .unwrap();
    assert_eq!(config.security_protocol(), &SecurityProtocol::SaslPlaintext);
    assert_eq!(config.sasl_mechanism(), Some(&SaslMechanism::ScramSha512));
    assert_eq!(config.scram_credentials().unwrap().username, "alice");
}

#[test]
fn tls_files_reach_the_tls_config() {
    let config = auth(&[
        ("security.protocol", "SSL"),
        ("ssl.truststore.type", "PEM"),
        ("ssl.truststore.location", "/etc/kafka/ca.pem"),
        ("ssl.certificate.location", "/etc/kafka/client.pem"),
        ("ssl.key.location", "/etc/kafka/client.key"),
    ])
    .unwrap();
    let tls = config.tls_config().unwrap();
    assert_eq!(config.security_protocol(), &SecurityProtocol::Ssl);
    assert_eq!(tls.ca_cert_path(), Some("/etc/kafka/ca.pem"));
    assert_eq!(tls.client_cert_path(), Some("/etc/kafka/client.pem"));
    assert_eq!(tls.client_key_path(), Some("/etc/kafka/client.key"));
    assert_eq!(tls.crl_paths().count(), 0);
}

/// librdkafka checks the broker's own certificate only; so does its property.
#[test]
fn a_revocation_list_reaches_the_tls_config_with_librdkafkas_scope() {
    let config = auth(&[
        ("security.protocol", "SSL"),
        ("ssl.crl.location", "/etc/kafka/ca.crl"),
    ])
    .unwrap();
    let tls = config.tls_config().unwrap();
    assert_eq!(tls.crl_paths().collect::<Vec<_>>(), ["/etc/kafka/ca.crl"]);
    assert!(tls.crl_leaf_only());
}

#[test]
fn inline_pem_on_one_line_is_split_into_armour_lines() {
    let one_line = "-----BEGIN CERTIFICATE----- QUJD REVG -----END CERTIFICATE-----";
    assert_eq!(
        normalize_pem(one_line),
        b"-----BEGIN CERTIFICATE-----\nQUJDREVG\n-----END CERTIFICATE-----\n"
    );
    assert_eq!(normalize_pem("not pem"), b"not pem");
}

#[test]
fn keys_the_protocol_would_ignore_are_errors() {
    for (pairs, names) in [
        (&[("sasl.mechanism", "PLAIN")][..], "SASL_PLAINTEXT"),
        (
            &[("security.protocol", "PLAINTEXT"), ("sasl.username", "u")][..],
            "SASL_PLAINTEXT",
        ),
        (
            &[
                ("security.protocol", "SASL_PLAINTEXT"),
                ("sasl.mechanism", "PLAIN"),
                ("sasl.username", "u"),
                ("sasl.password", "p"),
                ("ssl.ca.location", "/ca"),
            ][..],
            "SSL or SASL_SSL",
        ),
        (
            &[
                ("security.protocol", "SASL_SSL"),
                ("sasl.mechanism", "PLAIN"),
                ("sasl.username", "u"),
                ("sasl.password", "p"),
                ("sasl.oauthbearer.scope", "s"),
            ][..],
            "does not apply",
        ),
        (
            &[
                ("security.protocol", "SASL_SSL"),
                ("sasl.mechanism", "SCRAM-SHA-256"),
                (
                    "sasl.jaas.config",
                    "org.apache.kafka.common.security.plain.PlainLoginModule required username=u password=p;",
                ),
            ][..],
            "ScramLoginModule",
        ),
        (&[("security.protocol", "SASL_SSL")][..], "sasl.mechanism"),
        (
            &[
                ("security.protocol", "SASL_SSL"),
                ("sasl.mechanism", "GSSAPI"),
            ][..],
            "GSSAPI",
        ),
        (
            &[
                ("security.protocol", "SASL_PLAINTEXT"),
                ("sasl.mechanism", "AWS_MSK_IAM"),
            ][..],
            "SASL_SSL",
        ),
        (
            &[
                ("security.protocol", "SASL_SSL"),
                ("sasl.mechanism", "AWS_MSK_IAM"),
                (
                    "sasl.jaas.config",
                    "software.amazon.msk.auth.iam.IAMLoginModule required awsProfileName=x;",
                ),
            ][..],
            "awsProfileName",
        ),
        (
            &[
                ("security.protocol", "SSL"),
                ("ssl.truststore.location", "/ca.jks"),
            ][..],
            "ssl.truststore.type=PEM",
        ),
        (
            &[
                ("security.protocol", "SSL"),
                ("ssl.keystore.type", "PKCS12"),
            ][..],
            "PEM only",
        ),
        (
            &[
                ("security.protocol", "SSL"),
                ("ssl.ca.location", "/a"),
                ("ssl.truststore.certificates", "b"),
            ][..],
            "set one of",
        ),
        (
            &[
                ("security.protocol", "SSL"),
                ("ssl.certificate.location", "/c"),
            ][..],
            "ssl.key.location",
        ),
        (
            &[
                ("security.protocol", "SSL"),
                ("ssl.certificate.location", "/c"),
                ("ssl.key.location", "/k"),
                ("ssl.keystore.key", "k"),
            ][..],
            "not both",
        ),
    ] {
        let err = auth(pairs)
            .err()
            .unwrap_or_else(|| panic!("{pairs:?} must fail"));
        assert!(
            matches!(err, KrafkaError::Config { .. }),
            "{pairs:?}: {err:?}"
        );
        assert!(err.to_string().contains(names), "{pairs:?}: {err}");
    }
}

#[test]
fn verification_is_turned_off_only_in_code() {
    for (key, value) in [
        ("ssl.endpoint.identification.algorithm", ""),
        ("enable.ssl.certificate.verification", "false"),
    ] {
        let err = handle().set(key, value).unwrap_err();
        assert!(
            err.to_string().contains("TlsConfig::insecure"),
            "{key}: {err}"
        );
    }
}

#[test]
#[cfg(feature = "oauth-oidc")]
fn oidc_keys_configure_a_token_provider() {
    for pairs in [
        &[
            ("sasl.oauthbearer.client.credentials.client.id", "app"),
            ("sasl.oauthbearer.client.credentials.client.secret", "s"),
        ][..],
        &[(
            "sasl.jaas.config",
            "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required \
             clientId=\"app\" clientSecret=\"s\" scope=\"kafka\" \
             extension_logicalCluster=\"lkc-1\";",
        )][..],
    ] {
        let mut all = vec![
            ("security.protocol", "SASL_SSL"),
            ("sasl.mechanism", "OAUTHBEARER"),
            (
                "sasl.oauthbearer.token.endpoint.url",
                "https://idp.example/token",
            ),
        ];
        all.extend_from_slice(pairs);
        let config = auth(&all).unwrap();
        assert_eq!(config.sasl_mechanism(), Some(&SaslMechanism::OAuthBearer));
        assert!(config.oauthbearer_provider().is_some());
    }
    let err = auth(&[
        ("security.protocol", "SASL_SSL"),
        ("sasl.mechanism", "OAUTHBEARER"),
        (
            "sasl.oauthbearer.token.endpoint.url",
            "https://idp.example/token",
        ),
        (
            "sasl.jaas.config",
            "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required \
             clientId=app clientSecret=s unsecuredLoginStringClaim_sub=x;",
        ),
    ])
    .unwrap_err();
    assert!(
        err.to_string().contains("unsecuredLoginStringClaim_sub"),
        "{err}"
    );
}

#[test]
#[cfg(not(feature = "oauth-oidc"))]
fn oidc_keys_need_the_feature() {
    let err = auth(&[
        ("security.protocol", "SASL_SSL"),
        ("sasl.mechanism", "OAUTHBEARER"),
        (
            "sasl.oauthbearer.token.endpoint.url",
            "https://idp.example/token",
        ),
    ])
    .unwrap_err();
    assert!(err.to_string().contains("oauth-oidc"), "{err}");
}

#[test]
#[cfg(feature = "tls-encrypted-keys")]
fn a_key_password_reaches_the_tls_config() {
    let config = auth(&[
        ("security.protocol", "SSL"),
        ("ssl.certificate.location", "/c"),
        ("ssl.key.location", "/k"),
        ("ssl.key.password", "pw"),
    ])
    .unwrap();
    assert!(!format!("{config:?}").contains("\"pw\""));
}

#[test]
#[cfg(not(feature = "tls-encrypted-keys"))]
fn a_key_password_needs_the_feature() {
    let err = auth(&[
        ("security.protocol", "SSL"),
        ("ssl.certificate.location", "/c"),
        ("ssl.key.location", "/k"),
        ("ssl.key.password", "pw"),
    ])
    .unwrap_err();
    assert!(err.to_string().contains("tls-encrypted-keys"), "{err}");
}

// ---- the migration guide's table --------------------------------------------------

const GUIDE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/site/content/docs/migrating-from-rdkafka.md"
);
const OPEN: &str = "<!-- generated:properties -->\n";
const CLOSE: &str = "<!-- /generated -->";

/// `page` with the region replaced by `table`, or `None` without a region.
fn with_region(page: &str, table: &str) -> Option<String> {
    let start = page.find(OPEN)? + OPEN.len();
    let end = start + page[start..].find(CLOSE)?;
    Some(format!("{}{table}{}", &page[..start], &page[end..]))
}

/// The guide's region is the table. `KRAFKA_BLESS=1` rewrites it
/// (`just gen-properties`).
#[test]
fn the_migration_guide_carries_the_generated_table() {
    // A Windows checkout may carry CRLF line endings.
    let page = std::fs::read_to_string(GUIDE)
        .unwrap()
        .replace("\r\n", "\n");
    let expected = with_region(&page, &guide_table()).expect("the guide has the region");
    if std::env::var_os("KRAFKA_BLESS").is_some() {
        std::fs::write(GUIDE, &expected).unwrap();
        return;
    }
    assert!(
        page == expected,
        "the property table in {GUIDE} differs from the mapping; run `just gen-properties`"
    );
}

#[test]
fn a_hand_edit_to_the_region_is_drift() {
    let page = with_region(
        "intro\n<!-- generated:properties -->\n<!-- /generated -->\n",
        &guide_table(),
    )
    .unwrap();
    let edited = page.replacen(
        "`ProducerBuilder::linger`",
        "`ProducerBuilder::linger` (edited)",
        1,
    );
    assert_ne!(edited, page, "the plant must change the page");
    assert_ne!(with_region(&edited, &guide_table()).unwrap(), edited);
    assert_eq!(with_region(&page, &guide_table()).unwrap(), page);
}

#[test]
#[cfg(feature = "oauth-oidc")]
fn assertion_keys_select_client_assertion_or_the_jwt_bearer_grant() {
    let base = [
        ("security.protocol", "SASL_SSL"),
        ("sasl.mechanism", "OAUTHBEARER"),
        (
            "sasl.oauthbearer.token.endpoint.url",
            "https://idp.example/token",
        ),
        ("sasl.oauthbearer.assertion.file", "/var/run/secrets/jwt"),
    ];
    for extra in [
        &[][..],
        &[("sasl.oauthbearer.client.credentials.client.id", "app")][..],
        &[(
            "sasl.oauthbearer.jwt.retriever.class",
            "org.apache.kafka.common.security.oauthbearer.JwtBearerJwtRetriever",
        )][..],
        &[
            (
                "sasl.oauthbearer.jwt.retriever.class",
                "org.apache.kafka.common.security.oauthbearer.JwtBearerJwtRetriever",
            ),
            ("sasl.oauthbearer.client.credentials.client.id", "app"),
            ("sasl.oauthbearer.client.credentials.client.secret", "s"),
        ][..],
    ] {
        let mut all = base.to_vec();
        all.extend_from_slice(extra);
        let config = auth(&all).unwrap();
        assert!(config.oauthbearer_provider().is_some(), "{extra:?}");
    }

    let mut both = base.to_vec();
    both.push((
        "sasl.oauthbearer.client.credentials.client.secret",
        "s3cr3t-sentinel",
    ));
    let err = auth(&both).unwrap_err().to_string();
    assert!(err.contains("not both"), "{err}");
    assert!(!err.contains("s3cr3t-sentinel"), "{err}");

    let err = auth(&[
        ("security.protocol", "SASL_SSL"),
        ("sasl.mechanism", "OAUTHBEARER"),
        (
            "sasl.oauthbearer.token.endpoint.url",
            "https://idp.example/token",
        ),
        (
            "sasl.oauthbearer.jwt.retriever.class",
            "org.apache.kafka.common.security.oauthbearer.JwtBearerJwtRetriever",
        ),
    ])
    .unwrap_err();
    assert!(
        err.to_string().contains("sasl.oauthbearer.assertion.file"),
        "{err}"
    );

    let mut unknown = base.to_vec();
    unknown.push((
        "sasl.oauthbearer.jwt.retriever.class",
        "com.example.Retriever",
    ));
    assert!(auth(&unknown).is_err());
}

#[test]
fn local_assertion_signing_keys_are_refused_with_the_pre_signed_route() {
    for key in [
        "sasl.oauthbearer.assertion.private.key.file",
        "sasl.oauthbearer.assertion.algorithm",
        "sasl.oauthbearer.assertion.claim.iss",
    ] {
        let err = handle().set(key, "x").unwrap_err().to_string();
        assert!(
            err.contains("sasl.oauthbearer.assertion.file"),
            "{key}: {err}"
        );
    }
}

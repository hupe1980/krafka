//! TLS and SASL configured by Kafka property name, from the environment or
//! a `client.properties` file.
//!
//! `Kafka::builder_from_env` reads every `KAFKA_<KEY>` variable that names a
//! supported property (`KAFKA_SASL_USERNAME` is `sasl.username`):
//!
//! | Variable | Values |
//! |---|---|
//! | `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` (default), `SSL`, `SASL_PLAINTEXT`, `SASL_SSL` |
//! | `KAFKA_SASL_MECHANISM` | `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`, `OAUTHBEARER`, `AWS_MSK_IAM` |
//! | `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` | for `PLAIN` and SCRAM |
//! | `KAFKA_SSL_CA_LOCATION` | a CA bundle to trust instead of the WebPKI roots |
//! | `KAFKA_SSL_CERTIFICATE_LOCATION`, `KAFKA_SSL_KEY_LOCATION` | a client certificate (mTLS) |
//!
//! With `KRAFKA_PROPERTIES=path/to/client.properties` the example reads the
//! file instead, as a Java client would.
//!
//! The same settings in code, for SCRAM-SHA-512 over TLS with a private CA:
//!
//! ```rust,ignore
//! AuthConfig::sasl_scram_sha512(username, password)
//!     .with_tls(TlsConfig::new().with_ca_cert("/etc/kafka/ca.pem"))
//! ```
//!
//! The example connects and describes the cluster. The `oauth_oidc` and
//! `msk_iam` examples cover token and IAM authentication in code.
//!
//! Run with:
//! ```sh
//! KAFKA_BOOTSTRAP_SERVERS=broker:9093 \
//! KAFKA_SECURITY_PROTOCOL=SASL_SSL KAFKA_SASL_MECHANISM=SCRAM-SHA-512 \
//! KAFKA_SASL_USERNAME=alice KAFKA_SASL_PASSWORD=secret \
//! cargo run --example authentication
//! ```

use krafka::{Kafka, Properties};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let builder = match std::env::var("KRAFKA_PROPERTIES") {
        Ok(path) => Kafka::builder_from_properties(&Properties::from_file(path)?)?,
        Err(_) => Kafka::builder_from_env()?,
    };

    // Every client built from this handle uses its security settings.
    let kafka = builder
        .client_id("krafka-authentication-example")
        .connect()
        .await?;

    let cluster = kafka.admin().describe_cluster(Default::default()).await?;
    println!(
        "connected to cluster {} with {} brokers",
        cluster.cluster_id,
        cluster.brokers.len()
    );
    Ok(())
}

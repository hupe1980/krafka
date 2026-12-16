//! AWS MSK IAM authentication with the AWS SDK credential chain.
//!
//! `AuthConfig::aws_msk_iam_auto` resolves the region and credentials on
//! first use. Connections share credentials until the renewal window.
//! Enable `aws-msk`. MSK IAM always uses TLS.
//!
//! On EKS use a service account associated with a Pod Identity role. Let the
//! SDK use the injected agent settings. Static keys or IRSA take precedence.
//! A new TLS socket authenticates independently, so a rotated STS session
//! name does not change the principal on an existing socket.
//!
//! | Variable | Meaning |
//! |---|---|
//! | `KAFKA_BOOTSTRAP_SERVERS` | the cluster's IAM bootstrap brokers (port 9098) |
//! | `AWS_REGION` | optional override for SDK region discovery |
//!
//! Run with:
//! ```sh
//! KAFKA_BOOTSTRAP_SERVERS=b-1.mycluster.abc123.c2.kafka.eu-central-1.amazonaws.com:9098 \
//! AWS_REGION=eu-central-1 \
//! cargo run --example msk_iam --features aws-msk
//! ```

use krafka::Kafka;
use krafka::auth::AuthConfig;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let bootstrap = std::env::var("KAFKA_BOOTSTRAP_SERVERS")?;
    let security = AuthConfig::aws_msk_iam_auto();
    let kafka = Kafka::builder(bootstrap)
        .client_id("krafka-msk-iam-example")
        .security(security)
        .connect()
        .await?;

    let topics = kafka.admin().list_topics(Default::default()).await?;
    println!("authenticated; {} topics", topics.len());
    Ok(())
}

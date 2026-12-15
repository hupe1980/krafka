//! Run with cargo run --example producer_page --features test-broker.
mod page;
use krafka::{Kafka, Record, testing::FakeBroker};
use page::Page;
use tokio::time::{Duration, Instant};

#[tokio::main]
async fn main() -> krafka::Result<()> {
    let broker = FakeBroker::start().await?;
    broker.create_topic("changes", 1);
    let kafka = Kafka::builder(broker.bootstrap_servers()).connect().await?;
    let producer = kafka.producer().build().await?;
    let mut page = Page::new(vec![
        Record::new("changes", "updated").key("42"),
        Record::tombstone("changes", "42"),
        Record::new("", "invalid topic"),
        Record::new("changes", "next"),
    ]);
    let admission = page
        .admit(&producer, Instant::now() + Duration::from_secs(5))
        .await;
    // Even on admission failure, observe every accepted outcome.
    page.settle().await;
    assert!(admission.is_err());
    assert_eq!(page.unsent.len(), 2);
    for (index, result) in page.outcomes.iter().enumerate() {
        match result {
            Ok(meta) => println!("Input {index} reached offset {}", meta.offset),
            Err(error) => eprintln!("Reconcile input {index} before retrying it. {error}"),
        }
    }
    assert_eq!(page.outcomes.len(), 2);
    assert!(page.outcomes.iter().all(Result::is_ok));
    println!("Still owned from index {} onward", page.outcomes.len());
    producer.close().await?;
    Ok(())
}

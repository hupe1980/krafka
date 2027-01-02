//! Exercise the same observable contract on each Docker listener.
use krafka::admin::{NewTopic, OffsetSpec};
use krafka::consumer::TopicPartition;
use krafka::consumer::{AutoOffsetReset, IsolationLevel};
use krafka::{Kafka, KafkaBuilder, Record};
use std::time::Duration;

const CLIENT: &str = "Orders.EU_01-prod";

pub async fn check(builder: KafkaBuilder, image: &str, mode: &str) {
    tokio::time::timeout(Duration::from_secs(90), async {
        let client = builder.client_id(CLIENT).connect().await.unwrap();
        let topic = format!("contract-{mode}");
        let admin = client.admin();
        admin
            .create_topics(
                vec![NewTopic::new(&topic, 1, 1).unwrap()],
                Default::default(),
            )
            .await
            .unwrap()
            .into_values()
            .next()
            .unwrap()
            .unwrap();
        core_cases(&client, &topic).await;
        let result = share(&client, &topic).await;
        println!("KRAFKA_CASES {image} {mode} {result}");
        let manifest: serde_json::Value =
            serde_json::from_str(include_str!("../broker-cases.json")).unwrap();
        if let Some(expected) = manifest["expectations"][image]["share"].as_str() {
            assert_eq!(result, expected, "share outcome changed on {image} {mode}");
        }
        admin.close().await.unwrap();
    })
    .await
    .expect("broker contract exceeded 90 seconds");
}

async fn core_cases(client: &Kafka, topic: &str) {
    let producer = client.producer().idempotent(true).build().await.unwrap();
    let first = producer.send(Record::new(topic, "first")).await.unwrap();
    assert_eq!(first.offset, 0);

    let txn = client
        .producer()
        .build_transactional(format!("tx-{topic}"))
        .await
        .unwrap();
    txn.begin().unwrap();
    let _ = txn.send(Record::new(topic, "aborted")).await.unwrap();
    txn.abort().await.unwrap();
    txn.begin().unwrap();
    let _ = txn.send(Record::new(topic, "committed")).await.unwrap();
    txn.commit().await.unwrap();
    // Nothing of these reached a broker, so they end without EndTxn, which
    // every supported release refuses under TV1, and for a commit under TV2.
    txn.begin().unwrap();
    txn.commit().await.unwrap();
    txn.begin().unwrap();
    txn.abort().await.unwrap();
    txn.close().await.unwrap();
    // The broker writes the commit marker after EndTxn returns, so the tail
    // may land before or after it.
    let tail = producer.send(Record::new(topic, "tail")).await.unwrap();
    producer.close().await.unwrap();

    let consumer = client
        .consumer(topic)
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .isolation_level(IsolationLevel::ReadCommitted)
        .enable_auto_commit(false)
        .build()
        .await
        .unwrap();
    consumer.subscribe([topic]).await.unwrap();
    for expected in ["first", "committed", "tail"] {
        let record = consumer.recv().await.unwrap().unwrap();
        assert_eq!(record.value_str(), Some(expected));
    }
    let admin = client.admin();
    let description = admin
        .describe_consumer_groups([topic], Default::default())
        .await
        .unwrap()
        .remove(topic)
        .unwrap()
        .unwrap();
    assert_eq!(description.members.len(), 1);
    assert_eq!(description.members[0].client_id, CLIENT);
    consumer.commit().await.unwrap();
    let offsets = admin
        .list_consumer_group_offsets(topic, Default::default())
        .await
        .unwrap();
    assert_eq!(offsets.len(), 1);
    let committed = offsets
        .into_values()
        .next()
        .unwrap()
        .unwrap()
        .offset
        .unwrap();
    let end = admin
        .list_offsets(
            [(TopicPartition::new(topic, 0), OffsetSpec::Latest)],
            Default::default(),
        )
        .await
        .unwrap()
        .into_values()
        .next()
        .unwrap()
        .unwrap()
        .unwrap()
        .offset;
    // Past the tail, and past at most the markers that follow it.
    assert!(
        (tail.offset + 1..=end).contains(&committed),
        "committed {committed}, tail {}, end {end}",
        tail.offset
    );
    consumer.close().await.unwrap();
    admin.close().await.unwrap();
}

async fn share(client: &Kafka, topic: &str) -> &'static str {
    let consumer = client
        .share_consumer(format!("share-{topic}"))
        .build()
        .await
        .unwrap();
    match consumer.subscribe([topic]).await {
        Ok(()) => {}
        Err(e) if e.is_unsupported_version() => return "unsupported",
        Err(e) => panic!("share join failed: {e:?}"),
    }
    // A fresh group can start at the end of the log. Produce during
    // acquisition so a late assignment cannot skip the only probe record.
    let producer = client.producer().build().await.unwrap();
    let mut received = false;
    for _ in 0..15 {
        let _ = producer.send(Record::new(topic, "shared")).await.unwrap();
        let records = consumer.poll(Duration::from_secs(2)).await.unwrap();
        if records.iter().any(|r| r.value_str() == Some("shared")) {
            received = true;
            break;
        }
    }
    assert!(received, "share group never delivered a probe record");
    let outcomes = consumer.commit().await.unwrap();
    assert_eq!(outcomes.len(), 1);
    outcomes.into_values().next().unwrap().unwrap();
    consumer.close().await.unwrap();
    producer.close().await.unwrap();
    "supported"
}

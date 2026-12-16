//! Exercise prefix and header framing without external services.
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use krafka::producer::TypedProducer;
use krafka::serdes::{Raw, Serializer, TypedDeserializer, Utf8};
use krafka::testing::FakeBroker;
use krafka::{Headers, Kafka, KrafkaError};
use schemreg::{
    AvroSchemaDecoder, AvroSchemaEncoder, EncodeTarget, RecordHeaders, Result, Schema, SchemaId,
    SchemaIdPlacement, SchemaReference, SchemaRegError, SchemaRegistryClient, SchemaType,
    SchemaVersion, WireRecord,
};

const SCHEMA: &str =
    r#"{"type":"record","name":"Order","fields":[{"name":"quantity","type":"int"}]}"#;

#[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
struct Order {
    quantity: i32,
}

/// The encoder's placement decides between a prefix and a header.
struct AvroValue<C>(AvroSchemaEncoder<C>);

impl<T: serde::Serialize, C: SchemaRegistryClient> Serializer<T> for AvroValue<C> {
    fn serialize(&self, topic: &str, headers: &mut Headers, value: &T) -> krafka::Result<Bytes> {
        self.0
            .try_encode(value, topic, EncodeTarget::Value, RegistryHeaders(headers))
            .map_err(registry_error)
    }
}

/// Lets the encoder replace or remove the record's schema-id header.
struct RegistryHeaders<'a>(&'a mut Headers);

impl RecordHeaders for RegistryHeaders<'_> {
    fn remove_header(&mut self, name: &str) {
        self.0.remove(name);
    }
    fn push_header(&mut self, name: &'static str, value: Bytes) {
        self.0.append(name, Some(value));
    }
    fn header(&self, name: &str) -> Option<&[u8]> {
        self.0.get(name).flatten().map(Bytes::as_ref)
    }
}

fn registry_error(error: SchemaRegError) -> KrafkaError {
    if error.is_retryable() {
        KrafkaError::network(std::io::Error::other(error))
    } else {
        KrafkaError::serialization(error.to_string())
    }
}

async fn decode_order<C: SchemaRegistryClient>(
    decoder: &AvroSchemaDecoder<C>,
    headers: &Headers,
    payload: Bytes,
) -> Result<Order> {
    let wire = WireRecord::from_header_iter(
        EncodeTarget::Value,
        payload,
        headers.iter().map(|(name, value)| (name, value.map(Bytes::as_ref))),
    );
    decoder.decode(wire).await
}

struct Orders<C>(AvroSchemaDecoder<C>);

impl<C: SchemaRegistryClient> TypedDeserializer for Orders<C> {
    type Output = Order;

    async fn deserialize(
        &self,
        _: &str,
        headers: &Headers,
        payload: Bytes,
        _: bool,
    ) -> krafka::Result<Order> {
        decode_order(&self.0, headers, payload)
            .await
            .map_err(registry_error)
    }
}

// One writer schema, always registered with ID 1.
struct Registry {
    schema: Arc<Schema>,
    lookups: AtomicUsize,
}

impl SchemaRegistryClient for Registry {
    async fn get_schema_by_id(&self, id: SchemaId) -> Result<Arc<Schema>> {
        self.lookups.fetch_add(1, Ordering::Relaxed);
        assert_eq!(id, SchemaId::new(1));
        Ok(self.schema.clone())
    }
    async fn get_latest_schema(&self, _: &str) -> Result<Arc<Schema>> {
        Ok(self.schema.clone())
    }
    async fn get_schema_by_version(&self, _: &str, _: SchemaVersion) -> Result<Arc<Schema>> {
        Ok(self.schema.clone())
    }
    async fn register_schema(
        &self,
        _: &str,
        _: &str,
        _: SchemaType,
        _: &[SchemaReference],
    ) -> Result<SchemaId> {
        Ok(SchemaId::new(1))
    }
}

#[tokio::main]
async fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let registry = Arc::new(Registry {
        schema: Arc::new(Schema::new(1u32, SchemaType::Avro, SCHEMA)),
        lookups: AtomicUsize::new(0),
    });
    let broker = FakeBroker::start().await?;
    broker.create_topic("orders", 1);
    let kafka = Kafka::builder(broker.bootstrap_servers()).connect().await?;
    let consumer = kafka.consumer_without_group().build().await?;
    consumer.assign("orders", vec![0]).await?;
    consumer.seek("orders", 0, 0).await?;

    for (placement, quantities) in [
        (SchemaIdPlacement::Prefix, [1, 2]),
        (SchemaIdPlacement::Header, [3, 4]),
    ] {
        let encoder = AvroSchemaEncoder::builder()
            .registry(registry.clone())
            .schema(SCHEMA)
            .placement(placement)
            .build()?;
        let order = Order { quantity: 3 };
        assert!(matches!(
            encoder.try_encode(&order, "orders", EncodeTarget::Value, ()),
            Err(SchemaRegError::NotCached(_))
        ));
        encoder.prepare("orders", EncodeTarget::Value).await?;
        let producer = TypedProducer::new(
            kafka.producer().build().await?,
            Utf8,
            AvroValue(encoder),
        );
        for quantity in quantities {
            let order = Order { quantity };
            let _ = producer
                .record("orders")
                .key("id")
                .value(&order)
                // Copied from an upstream record: the encoder removes or replaces it.
                .header("__value_schema_id", Bytes::from_static(b"stale"))
                .send()
                .await?;
        }
        producer.close().await?;
    }

    // A byte consumer can decode after polling. Replay the same records
    // below with the typed hook, which keeps failed decodes retryable.
    let decoder = AvroSchemaDecoder::new(registry.clone());
    let before = registry.lookups.load(Ordering::Relaxed);
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut count = 0;
        while count < 4 {
            for record in consumer.poll(Duration::from_secs(1)).await? {
                assert_eq!(record.offset, count);
                // Numeric ID 1 uses the same five bytes in either placement.
                let schema_id = [0, 0, 0, 0, 1];
                let expected = (count >= 2).then_some(Some(schema_id.as_slice()));
                let header = record
                    .headers
                    .get("__value_schema_id")
                    .map(|v| v.map(Bytes::as_ref));
                assert_eq!(header, expected);
                let payload = record.value.ok_or("unexpected tombstone")?;
                assert_eq!(payload.starts_with(&schema_id), count < 2);
                let order = decode_order(&decoder, &record.headers, payload).await?;
                assert_eq!(i64::from(order.quantity), count + 1);
                count += 1;
            }
        }
        Ok::<_, Box<dyn std::error::Error>>(())
    })
    .await??;
    assert_eq!(registry.lookups.load(Ordering::Relaxed) - before, 1);
    consumer.seek("orders", 0, 0).await?;

    let before = registry.lookups.load(Ordering::Relaxed);
    let orders = consumer.typed(Raw, Orders(AvroSchemaDecoder::new(registry.clone())));
    for offset in 0..4 {
        let record = tokio::time::timeout(Duration::from_secs(10), orders.recv())
            .await??
            .ok_or("consumer closed early")?;
        assert_eq!(record.offset, offset);
        assert_eq!(record.key_str(), Some("id"));
        assert_eq!(
            record.headers.get("__value_schema_id").is_some(),
            offset >= 2
        );
        assert_eq!(
            record.value.map(|order| i64::from(order.quantity)),
            Some(offset + 1)
        );
    }
    assert_eq!(registry.lookups.load(Ordering::Relaxed) - before, 1);
    orders.consumer().close().await?;
    println!("Avro prefix and header round trips passed with poll and typed recv");
    Ok(())
}

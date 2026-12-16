//! Typed serialization, deserialization and byte transforms.
//!
//! A [`Serializer<T>`] turns an application value into the bytes of a
//! record's key or value. [`TypedProducer`](crate::producer::TypedProducer)
//! runs one for the key and one for the value before the record enters the
//! producer, so the interceptors see the encoded record. A serializer may write
//! headers too, which is where a schema registry puts a schema id.
//!
//! A [`Deserializer`] runs on every record the consumer delivers, before the
//! consumer interceptor. A [`TypedDeserializer`] converts these bytes to domain
//! values inside [`Consumer::typed`](crate::consumer::Consumer::typed). Attach it with
//! `key_deserializer` / `value_deserializer` on the consumer builder.
//!
//! # Codecs
//!
//! [`Raw`], [`Utf8`] and [`Json`] each work in both directions: as the
//! serializer of a [`TypedProducer`](crate::producer::TypedProducer) and as
//! the decoder of [`Consumer::typed`](crate::consumer::Consumer::typed).
//!
//! ```rust,no_run
//! use krafka::serdes::{Json, Raw};
//!
//! #[derive(serde::Deserialize)]
//! struct Order { id: u64 }
//!
//! # async fn example(consumer: krafka::consumer::Consumer) -> krafka::Result<()> {
//! let orders = consumer.typed(Raw, Json::<Order>::new());
//! while let Some(record) = orders.recv().await? {
//!     if let Some(order) = record.value { println!("order {}", order.id); }
//! }
//! # Ok(()) }
//! ```
//!
//! There is no schema-registry client and no Avro or Protobuf codec. Pair
//! krafka with a registry crate such as
//! [`schemreg`](https://crates.io/crates/schemreg) through a small adapter —
//! see the
//! [Cookbook](https://hupe1980.github.io/krafka/docs/cookbook/#use-a-schema-registry).
//!
//! # Errors
//!
//! An error from a serializer fails the send before anything is reserved or
//! queued. A deserializer error makes `poll` return it rather than deliver a
//! record it could not decode. Neither is invoked for an absent key or value.

use std::marker::PhantomData;
use std::sync::Arc;

use bytes::Bytes;

use crate::Headers;
use crate::error::{KrafkaError, Result};

/// Converts a present field into an owned value before advancing its offset.
///
/// Implement with `async fn deserialize` for header-aware or asynchronous work.
/// For synchronous conversions, pass a closure taking [`Bytes`] and returning
/// [`Result<T>`](crate::Result) directly. [`Raw`] keeps bytes unchanged,
/// [`Utf8`] decodes text and [`Json`] decodes JSON.
///
/// Calls run sequentially, key before value. A cancelled or failed delivery
/// can repeat a call. Bound external lookups and make them safe to repeat.
pub trait TypedDeserializer: Send + Sync {
    /// The field type returned to the application.
    type Output: Send;

    /// Decode one non-null field. The headers retain wire order and duplicates.
    fn deserialize(
        &self,
        topic: &str,
        headers: &Headers,
        payload: Bytes,
        is_key: bool,
    ) -> impl Future<Output = Result<Self::Output>> + Send;
}

impl<F, T> TypedDeserializer for F
where
    F: Fn(Bytes) -> Result<T> + Send + Sync,
    T: Send,
{
    type Output = T;

    async fn deserialize(&self, _: &str, _: &Headers, payload: Bytes, _: bool) -> Result<T> {
        self(payload)
    }
}

/// Encodes an application value as the bytes of a record key or value.
///
/// Synchronous: registration with a schema registry belongs before the send,
/// in the registry client's own cache, so the per-record call only encodes.
/// One instance serves every record, so it must be cheap to share.
///
/// `headers` are the record's headers; a serializer may add to them (a
/// header-based schema id, a content type).
///
/// krafka ships [`Raw`] (pass-through for `Bytes`, `Vec<u8>` and `[u8]`),
/// [`Utf8`] (`String` and `str`) and [`Json`] (any `serde::Serialize`).
///
/// # Example
///
/// ```rust
/// use bytes::Bytes;
/// use krafka::Headers;
/// use krafka::serdes::Serializer;
///
/// /// Big-endian `u64`, tagged with a content-type header.
/// struct BigEndian;
///
/// impl Serializer<u64> for BigEndian {
///     fn serialize(
///         &self,
///         _topic: &str,
///         headers: &mut Headers,
///         value: &u64,
///     ) -> krafka::Result<Bytes> {
///         headers.append("content-type", Some(Bytes::from_static(b"u64-be")));
///         Ok(Bytes::copy_from_slice(&value.to_be_bytes()))
///     }
/// }
/// ```
pub trait Serializer<T: ?Sized>: Send + Sync {
    /// Encode `value` for `topic`, optionally adding `headers`.
    fn serialize(&self, topic: &str, headers: &mut Headers, value: &T) -> Result<Bytes>;
}

/// Bytes unchanged, in both directions.
///
/// Serializes `Bytes`, `Vec<u8>` and `[u8]`. As a decoder it returns the
/// payload as [`Bytes`] without copying.
#[derive(Debug, Clone, Copy, Default)]
pub struct Raw;

impl Serializer<Bytes> for Raw {
    fn serialize(&self, _topic: &str, _headers: &mut Headers, value: &Bytes) -> Result<Bytes> {
        Ok(value.clone())
    }
}

impl Serializer<Vec<u8>> for Raw {
    fn serialize(&self, _topic: &str, _headers: &mut Headers, value: &Vec<u8>) -> Result<Bytes> {
        Ok(Bytes::copy_from_slice(value))
    }
}

impl Serializer<[u8]> for Raw {
    fn serialize(&self, _topic: &str, _headers: &mut Headers, value: &[u8]) -> Result<Bytes> {
        Ok(Bytes::copy_from_slice(value))
    }
}

impl TypedDeserializer for Raw {
    type Output = Bytes;

    async fn deserialize(&self, _: &str, _: &Headers, payload: Bytes, _: bool) -> Result<Bytes> {
        Ok(payload)
    }
}

/// UTF-8 text, in both directions.
///
/// Serializes `String` and `str`. As a decoder it returns a `String` and
/// fails on invalid UTF-8.
#[derive(Debug, Clone, Copy, Default)]
pub struct Utf8;

impl Serializer<String> for Utf8 {
    fn serialize(&self, _topic: &str, _headers: &mut Headers, value: &String) -> Result<Bytes> {
        Ok(Bytes::copy_from_slice(value.as_bytes()))
    }
}

impl Serializer<str> for Utf8 {
    fn serialize(&self, _topic: &str, _headers: &mut Headers, value: &str) -> Result<Bytes> {
        Ok(Bytes::copy_from_slice(value.as_bytes()))
    }
}

impl TypedDeserializer for Utf8 {
    type Output = String;

    async fn deserialize(&self, _: &str, _: &Headers, payload: Bytes, _: bool) -> Result<String> {
        String::from_utf8(payload.into())
            .map_err(|e| KrafkaError::serialization(format!("invalid UTF-8: {e}")))
    }
}

/// JSON through `serde_json`, in both directions.
///
/// Serializes any `T: serde::Serialize`; decodes any
/// `T: serde::de::DeserializeOwned`. A decode error fails the record, which
/// stays buffered and is retried by the next receive.
pub struct Json<T>(PhantomData<fn() -> T>);

impl<T> Json<T> {
    /// The JSON codec for `T`.
    pub const fn new() -> Self {
        Self(PhantomData)
    }
}

impl<T> Default for Json<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> Clone for Json<T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for Json<T> {}

impl<T> std::fmt::Debug for Json<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Json<{}>", std::any::type_name::<T>())
    }
}

impl<T: serde::Serialize> Serializer<T> for Json<T> {
    fn serialize(&self, _topic: &str, _headers: &mut Headers, value: &T) -> Result<Bytes> {
        serde_json::to_vec(value)
            .map(Bytes::from)
            .map_err(|e| KrafkaError::serialization(format!("JSON: {e}")))
    }
}

impl<T: serde::de::DeserializeOwned + Send> TypedDeserializer for Json<T> {
    type Output = T;

    async fn deserialize(&self, _: &str, _: &Headers, payload: Bytes, _: bool) -> Result<T> {
        serde_json::from_slice(&payload)
            .map_err(|e| KrafkaError::serialization(format!("JSON: {e}")))
    }
}

/// A serializer that refuses every value, for a key type a producer never
/// sends. Its `serialize` is never called for a `None` key.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoKey;

impl<T: ?Sized> Serializer<T> for NoKey {
    fn serialize(&self, topic: &str, _headers: &mut Headers, _value: &T) -> Result<Bytes> {
        Err(KrafkaError::serialization(format!(
            "this producer sends no keys, but a key was given for topic {topic}"
        )))
    }
}

/// Transforms a record's key or value on its way to the application.
///
/// The inverse of [`Serializer`], applied by the consumer and the share
/// consumer to every record before `poll()`/`recv()` returns it.
/// Synchronous: it runs inside the cancel-safe receive path. A panic
/// propagates out of `poll()`/`recv()`.
///
/// ```rust
/// use bytes::Bytes;
/// use krafka::Headers;
/// use krafka::serdes::Deserializer;
///
/// /// Strips a 5-byte schema-registry prefix.
/// struct StripPrefix;
///
/// impl Deserializer for StripPrefix {
///     fn deserialize(
///         &self,
///         _topic: &str,
///         _headers: &Headers,
///         payload: Bytes,
///         _is_key: bool,
///     ) -> krafka::Result<Bytes> {
///         Ok(payload.slice(5.min(payload.len())..))
///     }
/// }
/// ```
pub trait Deserializer: Send + Sync {
    /// Transform `payload` before it is handed to the application.
    ///
    /// `topic` is the source topic, `headers` the record's headers, and
    /// `is_key` distinguishes key from value. Takes `Bytes` so an
    /// implementation can return a sub-slice of its input without
    /// allocating.
    ///
    /// # Errors
    ///
    /// The consumer reports an error as
    /// [`RecordDeserialization`](KrafkaError::RecordDeserialization).
    fn deserialize(
        &self,
        topic: &str,
        headers: &Headers,
        payload: Bytes,
        is_key: bool,
    ) -> Result<Bytes>;
}

impl<T: Deserializer + ?Sized> Deserializer for Arc<T> {
    fn deserialize(
        &self,
        topic: &str,
        headers: &Headers,
        payload: Bytes,
        is_key: bool,
    ) -> Result<Bytes> {
        (**self).deserialize(topic, headers, payload, is_key)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct Prefix(&'static [u8]);

    impl Deserializer for Prefix {
        fn deserialize(
            &self,
            _topic: &str,
            _headers: &Headers,
            payload: Bytes,
            _is_key: bool,
        ) -> Result<Bytes> {
            Ok(payload.slice(self.0.len()..))
        }
    }

    /// `Deserializer` must be usable as `Arc<dyn _>`, which is how the
    /// consumer builder stores it.
    #[test]
    fn deserializer_is_object_safe() {
        let de: Arc<dyn Deserializer> = Arc::new(Prefix(b"\x00\x01"));
        let plain = de
            .deserialize(
                "orders",
                &Headers::new(),
                Bytes::from_static(b"\x00\x01payload"),
                false,
            )
            .unwrap();
        assert_eq!(&plain[..], b"payload");
    }

    /// Deserializing must be able to return a slice of its input rather than a
    /// fresh allocation; that is the reason the signature takes `Bytes`.
    #[test]
    fn deserialize_can_be_zero_copy() {
        let de = Prefix(b"\x00\x01");
        let input = Bytes::from_static(b"\x00\x01payload");
        let out = de
            .deserialize("orders", &Headers::new(), input.clone(), false)
            .unwrap();
        assert_eq!(out.as_ptr(), input[2..].as_ptr(), "expected a sub-slice");
    }

    #[test]
    fn raw_and_utf8_serialize_values_unchanged() {
        let mut headers = Headers::new();
        let bytes = Bytes::from_static(b"raw");
        assert_eq!(Raw.serialize("t", &mut headers, &bytes).unwrap(), bytes);
        assert_eq!(
            Raw.serialize("t", &mut headers, &b"raw".to_vec()).unwrap(),
            bytes
        );
        assert_eq!(
            Raw.serialize("t", &mut headers, &b"raw"[..]).unwrap(),
            bytes
        );
        assert_eq!(
            Utf8.serialize("t", &mut headers, "héllo").unwrap(),
            Bytes::from("héllo")
        );
        assert_eq!(
            Utf8.serialize("t", &mut headers, &"héllo".to_string())
                .unwrap(),
            Bytes::from("héllo")
        );
        assert!(
            headers.is_empty(),
            "pass-through serializers add no headers"
        );
    }

    #[tokio::test]
    async fn raw_decodes_like_ok_and_utf8_rejects_invalid_text() {
        let headers = Headers::new();
        let payload = Bytes::from_static(b"\xffbytes");
        let raw = Raw
            .deserialize("t", &headers, payload.clone(), false)
            .await
            .unwrap();
        let ok = Ok::<Bytes, KrafkaError>
            .deserialize("t", &headers, payload.clone(), false)
            .await
            .unwrap();
        assert_eq!(raw, ok);
        assert_eq!(raw.as_ptr(), payload.as_ptr(), "Raw does not copy");
        assert!(
            Utf8.deserialize("t", &headers, payload, false)
                .await
                .is_err()
        );
        let text = Utf8
            .deserialize("t", &headers, Bytes::from_static(b"ok"), false)
            .await
            .unwrap();
        assert_eq!(text, "ok");
    }

    #[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
    struct Order {
        id: u64,
    }

    #[tokio::test]
    async fn json_round_trips_and_reports_bad_input() {
        let codec = Json::<Order>::new();
        let mut headers = Headers::new();
        let bytes = codec
            .serialize("t", &mut headers, &Order { id: 7 })
            .unwrap();
        assert_eq!(&bytes[..], br#"{"id":7}"#);
        let order = codec
            .deserialize("t", &headers, bytes, false)
            .await
            .unwrap();
        assert_eq!(order, Order { id: 7 });
        let err = codec
            .deserialize("t", &headers, Bytes::from_static(b"{"), false)
            .await
            .unwrap_err();
        assert!(matches!(err, KrafkaError::Serialization { .. }), "{err:?}");
    }

    #[test]
    fn no_key_refuses_a_key() {
        let mut headers = Headers::new();
        assert!(NoKey.serialize("t", &mut headers, "k").is_err());
    }
}

#[cfg(test)]
use bytes::Bytes;
use bytes::{Buf, BufMut};

use super::{VersionedDecode, VersionedEncode, non_nullable_string};
use crate::error::{ErrorCode, KrafkaError, ProtocolErrorKind, Result};
use crate::protocol::api::ApiKey;
use crate::protocol::primitives::{Decode, Encode, KafkaString, TaggedFields, TryEncode};
use crate::protocol::{check_compact_array_len, decode_capacity, encode_compact_array_len};

// ============================================================================
// CreateTopics request/response
// ============================================================================

/// Topic configuration for CreateTopics.
#[derive(Debug, Clone)]
pub struct CreatableTopicConfig {
    /// Config name.
    pub name: String,
    /// Config value.
    pub value: Option<String>,
}

/// Topic to create.
#[derive(Debug, Clone)]
pub struct CreatableTopic {
    /// Topic name.
    pub name: String,
    /// Number of partitions (-1 = default).
    pub num_partitions: i32,
    /// Replication factor (-1 = default).
    pub replication_factor: i16,
    /// Manual replica assignments.
    pub assignments: Vec<CreatableReplicaAssignment>,
    /// Topic configs.
    pub configs: Vec<CreatableTopicConfig>,
}

/// Replica assignment.
#[derive(Debug, Clone)]
pub struct CreatableReplicaAssignment {
    /// Partition index.
    pub partition_index: i32,
    /// Broker IDs.
    pub broker_ids: Vec<i32>,
}

/// CreateTopics request.
#[derive(Debug, Clone)]
pub struct CreateTopicsRequest {
    /// Topics to create.
    pub topics: Vec<CreatableTopic>,
    /// Timeout in milliseconds.
    pub timeout_ms: i32,
    /// Validate only (v1+).
    pub validate_only: bool,
}

impl CreateTopicsRequest {
    /// Get the API key.
    pub fn api_key() -> ApiKey {
        ApiKey::CreateTopics
    }

    /// Encode for version 5–7 (flexible encoding).
    pub fn encode_v5(&self, buf: &mut impl BufMut) -> Result<()> {
        encode_compact_array_len(self.topics.len(), buf)?;
        for topic in &self.topics {
            KafkaString::new(&topic.name).try_encode_compact(buf)?;
            topic.num_partitions.encode(buf);
            topic.replication_factor.encode(buf);

            encode_compact_array_len(topic.assignments.len(), buf)?;
            for assignment in &topic.assignments {
                assignment.partition_index.encode(buf);
                encode_compact_array_len(assignment.broker_ids.len(), buf)?;
                for broker in &assignment.broker_ids {
                    broker.encode(buf);
                }
                TaggedFields::default().try_encode(buf)?; // per-assignment tagged fields
            }

            encode_compact_array_len(topic.configs.len(), buf)?;
            for config in &topic.configs {
                KafkaString::new(&config.name).try_encode_compact(buf)?;
                match &config.value {
                    Some(v) => KafkaString::new(v).try_encode_compact(buf)?,
                    None => KafkaString::null().try_encode_compact(buf)?,
                }
                TaggedFields::default().try_encode(buf)?; // per-config tagged fields
            }
            TaggedFields::default().try_encode(buf)?; // per-topic tagged fields
        }
        self.timeout_ms.encode(buf);
        buf.put_u8(if self.validate_only { 1 } else { 0 });
        TaggedFields::default().try_encode(buf)?;
        Ok(())
    }
}

/// One effective config of a created topic (KIP-525).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatableTopicConfigs {
    /// Config name.
    pub name: String,
    /// Config value; `None` for a sensitive config.
    pub value: Option<String>,
    /// Whether the config is read-only.
    pub read_only: bool,
    /// Where the value comes from; `-1` when unknown.
    pub config_source: i8,
    /// Whether the config is sensitive.
    pub is_sensitive: bool,
}

/// Result for a created topic.
#[derive(Debug, Clone)]
pub struct CreatableTopicResult {
    /// Topic name.
    pub name: String,
    /// Topic UUID (v7+).
    pub topic_id: Option<[u8; 16]>,
    /// Error code.
    pub error_code: ErrorCode,
    /// Error message.
    pub error_message: Option<String>,
    /// Number of partitions; `-1` when withheld.
    pub num_partitions: i32,
    /// Replication factor; `-1` when withheld.
    pub replication_factor: i16,
    /// Effective configs; `None` when withheld.
    pub configs: Option<Vec<CreatableTopicConfigs>>,
    /// Why the configs were withheld (tag 0); `None` when they were not.
    pub topic_config_error_code: ErrorCode,
}

/// CreateTopics response.
#[derive(Debug, Clone)]
pub struct CreateTopicsResponse {
    /// Throttle time.
    pub throttle_time_ms: i32,
    /// Topics.
    pub topics: Vec<CreatableTopicResult>,
}

impl CreateTopicsResponse {
    /// Decode from version 5–6 (flexible, with num_partitions/replication_factor/configs).
    pub fn decode_v5(buf: &mut impl Buf) -> Result<Self> {
        let throttle_time_ms = i32::decode(buf)?;
        let topics = Self::decode_topics_flexible(buf, false)?;
        TaggedFields::decode(buf)?;
        Ok(Self {
            throttle_time_ms,
            topics,
        })
    }

    /// Decode from version 7 (flexible, adds topic_id UUID).
    pub fn decode_v7(buf: &mut impl Buf) -> Result<Self> {
        let throttle_time_ms = i32::decode(buf)?;
        let topics = Self::decode_topics_flexible(buf, true)?;
        TaggedFields::decode(buf)?;
        Ok(Self {
            throttle_time_ms,
            topics,
        })
    }

    /// Shared topics array decoder for v5+ (flexible, compact encoding).
    fn decode_topics_flexible(
        buf: &mut impl Buf,
        has_topic_id: bool,
    ) -> Result<Vec<CreatableTopicResult>> {
        let raw = crate::util::varint::decode_unsigned_varint(buf)?;
        let topic_count = check_compact_array_len(raw)?;
        let mut topics = Vec::with_capacity(decode_capacity(topic_count, buf.remaining()));

        for _ in 0..topic_count {
            let name = non_nullable_string("topic name", KafkaString::decode_compact(buf)?.0)?;

            let topic_id = if has_topic_id {
                if buf.remaining() < 16 {
                    return Err(KrafkaError::protocol_kind(
                        ProtocolErrorKind::TruncatedFrame,
                        "not enough bytes for topic_id UUID",
                    ));
                }
                let mut id = [0u8; 16];
                buf.copy_to_slice(&mut id);
                if id == [0u8; 16] { None } else { Some(id) }
            } else {
                None
            };

            let error_code = ErrorCode::from_i16(i16::decode(buf)?);
            let error_message = KafkaString::decode_compact(buf)?.0;

            // v5+ fields: num_partitions, replication_factor
            let num_partitions = i32::decode(buf)?;
            let replication_factor = i16::decode(buf)?;

            // Configs: a nullable compact array, null when withheld.
            let configs = match crate::util::varint::decode_unsigned_varint(buf)? {
                0 => None,
                raw => {
                    let count = check_compact_array_len(raw)?;
                    let mut configs = Vec::with_capacity(decode_capacity(count, buf.remaining()));
                    for _ in 0..count {
                        let name = non_nullable_string(
                            "config name",
                            KafkaString::decode_compact(buf)?.0,
                        )?;
                        let value = KafkaString::decode_compact(buf)?.0;
                        let read_only = bool::decode(buf)?;
                        let config_source = i8::decode(buf)?;
                        let is_sensitive = bool::decode(buf)?;
                        TaggedFields::decode(buf)?;
                        configs.push(CreatableTopicConfigs {
                            name,
                            value,
                            read_only,
                            config_source,
                            is_sensitive,
                        });
                    }
                    Some(configs)
                }
            };

            let tagged = TaggedFields::decode(buf)?;
            let topic_config_error_code = match tagged.0.iter().find(|f| f.tag == 0) {
                Some(field) => {
                    let mut data = &field.data[..];
                    let code = i16::decode(&mut data)?;
                    if data.has_remaining() {
                        return Err(KrafkaError::protocol_kind(
                            ProtocolErrorKind::InvalidLength,
                            "CreateTopics TopicConfigErrorCode (tag 0) is longer than an INT16",
                        ));
                    }
                    ErrorCode::from_i16(code)
                }
                None => ErrorCode::None,
            };

            topics.push(CreatableTopicResult {
                name,
                topic_id,
                error_code,
                error_message,
                num_partitions,
                replication_factor,
                configs,
                topic_config_error_code,
            });
        }

        Ok(topics)
    }
}

impl VersionedEncode for CreateTopicsRequest {
    fn encode_versioned(&self, version: i16, buf: &mut impl BufMut) -> Result<()> {
        match version {
            5..=7 => self.encode_v5(buf)?,
            _ => return unsupported_encode!("CreateTopicsRequest", version),
        }
        Ok(())
    }
}

impl VersionedDecode for CreateTopicsResponse {
    fn decode_versioned(version: i16, buf: &mut impl Buf) -> Result<Self> {
        match version {
            5 | 6 => Self::decode_v5(buf),
            7 => Self::decode_v7(buf),
            _ => unsupported_decode!("CreateTopicsResponse", version),
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    use bytes::BytesMut;
    use rstest::rstest;

    /// name, value, read-only, source, sensitive.
    type WireConfig<'a> = (&'a str, Option<&'a str>, bool, i8, bool);

    fn request() -> CreateTopicsRequest {
        CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: "test".to_string(),
                num_partitions: 3,
                replication_factor: 1,
                assignments: vec![],
                configs: vec![],
            }],
            timeout_ms: 30_000,
            validate_only: false,
        }
    }

    #[test]
    fn v5_to_v7_requests_share_one_wire_format() {
        let mut v5 = BytesMut::new();
        request().encode_versioned(5, &mut v5).unwrap();
        let mut v7 = BytesMut::new();
        request().encode_versioned(7, &mut v7).unwrap();
        assert_eq!(v5, v7);
    }

    /// One v5+ topic entry with `configs` and an optional tag 0 code.
    fn topic_entry(
        buf: &mut BytesMut,
        topic_id: Option<[u8; 16]>,
        configs: Option<&[WireConfig<'_>]>,
        config_error: Option<i16>,
    ) {
        buf.put_u8(5); // name: compact string "test"
        buf.put_slice(b"test");
        if let Some(id) = topic_id {
            buf.put_slice(&id);
        }
        buf.put_i16(0); // error_code
        buf.put_u8(0); // error_message: null
        buf.put_i32(3); // num_partitions
        buf.put_i16(2); // replication_factor
        match configs {
            None => buf.put_u8(0),
            Some(configs) => {
                buf.put_u8(u8::try_from(configs.len() + 1).unwrap());
                for &(name, value, read_only, source, sensitive) in configs {
                    buf.put_u8(u8::try_from(name.len() + 1).unwrap());
                    buf.put_slice(name.as_bytes());
                    match value {
                        Some(v) => {
                            buf.put_u8(u8::try_from(v.len() + 1).unwrap());
                            buf.put_slice(v.as_bytes());
                        }
                        None => buf.put_u8(0),
                    }
                    buf.put_u8(u8::from(read_only));
                    buf.put_i8(source);
                    buf.put_u8(u8::from(sensitive));
                    buf.put_u8(0); // per-config tagged fields
                }
            }
        }
        match config_error {
            None => buf.put_u8(0),
            Some(code) => {
                buf.put_u8(1); // one tagged field
                buf.put_u8(0); // tag 0
                buf.put_u8(2); // two bytes
                buf.put_i16(code);
            }
        }
    }

    fn response(
        topic_id: Option<[u8; 16]>,
        configs: Option<&[WireConfig<'_>]>,
        config_error: Option<i16>,
    ) -> Bytes {
        let mut buf = BytesMut::new();
        buf.put_i32(0); // throttle_time_ms
        buf.put_u8(2); // one topic
        topic_entry(&mut buf, topic_id, configs, config_error);
        buf.put_u8(0); // top-level tagged fields
        buf.freeze()
    }

    #[test]
    fn v5_response_carries_counts_and_configs() {
        let configs = [
            ("cleanup.policy", Some("compact"), false, 1, false),
            ("sasl.jaas.config", None, false, 5, true),
        ];
        let resp =
            CreateTopicsResponse::decode_versioned(5, &mut response(None, Some(&configs), None))
                .unwrap();
        let topic = &resp.topics[0];
        assert_eq!(topic.name, "test");
        assert_eq!(topic.num_partitions, 3);
        assert_eq!(topic.replication_factor, 2);
        assert!(topic.topic_id.is_none());
        assert_eq!(topic.topic_config_error_code, ErrorCode::None);
        let configs = topic.configs.as_ref().unwrap();
        assert_eq!(configs.len(), 2);
        assert_eq!(configs[0].name, "cleanup.policy");
        assert_eq!(configs[0].value.as_deref(), Some("compact"));
        assert_eq!(configs[0].config_source, 1);
        assert!(configs[1].is_sensitive);
        assert!(configs[1].value.is_none());
    }

    #[test]
    fn v7_response_carries_the_topic_id() {
        let id = [7u8; 16];
        let resp =
            CreateTopicsResponse::decode_versioned(7, &mut response(Some(id), Some(&[]), None))
                .unwrap();
        assert_eq!(resp.topics[0].topic_id, Some(id));
        assert_eq!(resp.topics[0].configs.as_deref(), Some(&[][..]));
    }

    #[test]
    fn withheld_configs_are_null_with_the_tag_0_code() {
        let resp =
            CreateTopicsResponse::decode_versioned(7, &mut response(Some([7; 16]), None, Some(29)))
                .unwrap();
        let topic = &resp.topics[0];
        assert!(topic.configs.is_none());
        assert_eq!(
            topic.topic_config_error_code,
            ErrorCode::TopicAuthorizationFailed
        );
    }

    #[test]
    fn a_configs_count_past_the_remaining_bytes_fails() {
        let mut buf = BytesMut::new();
        buf.put_i32(0);
        buf.put_u8(2);
        buf.put_u8(5);
        buf.put_slice(b"test");
        buf.put_i16(0);
        buf.put_u8(0);
        buf.put_i32(3);
        buf.put_i16(2);
        // 0x7fff_fffe entries announced, none present.
        crate::util::varint::encode_unsigned_varint(0x7fff_ffff, &mut buf);
        assert!(CreateTopicsResponse::decode_versioned(5, &mut buf.freeze()).is_err());
    }

    #[test]
    fn an_overlong_tag_0_fails() {
        let mut buf = BytesMut::new();
        buf.put_i32(0);
        buf.put_u8(2);
        buf.put_u8(5);
        buf.put_slice(b"test");
        buf.put_i16(0);
        buf.put_u8(0);
        buf.put_i32(3);
        buf.put_i16(2);
        buf.put_u8(0); // null configs
        buf.put_u8(1);
        buf.put_u8(0);
        buf.put_u8(4);
        buf.put_i32(29);
        buf.put_u8(0);
        assert!(CreateTopicsResponse::decode_versioned(5, &mut buf.freeze()).is_err());
    }

    #[rstest]
    #[case::v0(0)]
    #[case::v1(1)]
    #[case::v2(2)]
    #[case::v4(4)]
    #[case::v8(8)]
    fn versions_outside_v5_to_v7_are_refused(#[case] version: i16) {
        let mut buf = BytesMut::new();
        assert!(request().encode_versioned(version, &mut buf).is_err());
        assert!(
            CreateTopicsResponse::decode_versioned(version, &mut response(None, None, None))
                .is_err()
        );
    }
}

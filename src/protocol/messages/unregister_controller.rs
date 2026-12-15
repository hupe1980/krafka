use super::{VersionedDecode, VersionedEncode};
use crate::error::{ErrorCode, Result};
use crate::protocol::{Decode, KafkaString, TaggedFields, TryEncode};
use bytes::{Buf, BufMut};

/// Explicitly unregister one KRaft controller.
pub struct UnregisterControllerRequest {
    /// Controller ID, not a broker routing hint.
    pub controller_id: i32,
}
impl VersionedEncode for UnregisterControllerRequest {
    fn encode_versioned(&self, version: i16, buf: &mut impl BufMut) -> Result<()> {
        if version != 0 {
            return unsupported_encode!("UnregisterControllerRequest", version);
        }
        buf.put_i32(self.controller_id);
        TaggedFields::default().try_encode(buf)
    }
}

/// Outcome from the active controller.
#[derive(Debug, Clone)]
pub struct UnregisterControllerResponse {
    /// Broker throttle.
    pub throttle_time_ms: i32,
    /// Outcome.
    pub error_code: ErrorCode,
    /// Optional broker detail.
    pub error_message: Option<String>,
}
impl VersionedDecode for UnregisterControllerResponse {
    fn decode_versioned(version: i16, buf: &mut impl Buf) -> Result<Self> {
        if version != 0 {
            return unsupported_decode!("UnregisterControllerResponse", version);
        }
        let result = Self {
            throttle_time_ms: i32::decode(buf)?,
            error_code: ErrorCode::from_i16(i16::decode(buf)?),
            error_message: KafkaString::decode_compact(buf)?.0,
        };
        TaggedFields::decode(buf)?;
        Ok(result)
    }
}

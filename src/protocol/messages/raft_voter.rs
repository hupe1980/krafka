//! KRaft controller membership changes (KIP-853): `AddRaftVoter` (key 80)
//! and `RemoveRaftVoter` (key 81). Both are flexible from v0.

use bytes::{Buf, BufMut};

use super::{VersionedDecode, VersionedEncode};
use crate::error::{ErrorCode, Result};
use crate::protocol::{Decode, KafkaString, TaggedFields, TryEncode, encode_compact_array_len};

/// One endpoint of a voter being added.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RaftVoterListener {
    /// Listener name; unique within the request.
    pub name: String,
    /// Host.
    pub host: String,
    /// Port.
    pub port: u16,
}

/// Add a controller to the KRaft voter set.
#[derive(Debug, Clone)]
pub struct AddRaftVoterRequest {
    /// Cluster ID the controller must have; `None` skips the check.
    pub cluster_id: Option<String>,
    /// How long the controller may take.
    pub timeout_ms: i32,
    /// Replica ID of the new voter.
    pub voter_id: i32,
    /// Directory ID of the new voter's metadata log directory.
    pub voter_directory_id: [u8; 16],
    /// Endpoints of the new voter.
    pub listeners: Vec<RaftVoterListener>,
}

impl VersionedEncode for AddRaftVoterRequest {
    fn encode_versioned(&self, version: i16, buf: &mut impl BufMut) -> Result<()> {
        if !(0..=1).contains(&version) {
            return unsupported_encode!("AddRaftVoterRequest", version);
        }
        encode_cluster_id(self.cluster_id.as_deref(), buf)?;
        buf.put_i32(self.timeout_ms);
        buf.put_i32(self.voter_id);
        buf.put_slice(&self.voter_directory_id);
        encode_compact_array_len(self.listeners.len(), buf)?;
        for listener in &self.listeners {
            KafkaString::new(&listener.name).try_encode_compact(buf)?;
            KafkaString::new(&listener.host).try_encode_compact(buf)?;
            buf.put_u16(listener.port);
            TaggedFields::default().try_encode(buf)?;
        }
        if version >= 1 {
            // AckWhenCommitted: answer once the new voter set is committed.
            // `false` serves controller auto-join and is never sent.
            buf.put_u8(1);
        }
        TaggedFields::default().try_encode(buf)
    }
}

/// Remove a controller from the KRaft voter set.
#[derive(Debug, Clone)]
pub struct RemoveRaftVoterRequest {
    /// Cluster ID the controller must have; `None` skips the check.
    pub cluster_id: Option<String>,
    /// Replica ID of the voter to remove.
    pub voter_id: i32,
    /// Directory ID of the voter to remove.
    pub voter_directory_id: [u8; 16],
}

impl VersionedEncode for RemoveRaftVoterRequest {
    fn encode_versioned(&self, version: i16, buf: &mut impl BufMut) -> Result<()> {
        if version != 0 {
            return unsupported_encode!("RemoveRaftVoterRequest", version);
        }
        encode_cluster_id(self.cluster_id.as_deref(), buf)?;
        buf.put_i32(self.voter_id);
        buf.put_slice(&self.voter_directory_id);
        TaggedFields::default().try_encode(buf)
    }
}

fn encode_cluster_id(cluster_id: Option<&str>, buf: &mut impl BufMut) -> Result<()> {
    match cluster_id {
        Some(id) => KafkaString::new(id).try_encode_compact(buf),
        None => KafkaString::null().try_encode_compact(buf),
    }
}

/// The answer to `AddRaftVoter` or `RemoveRaftVoter`; both share one layout.
#[derive(Debug, Clone)]
pub struct RaftVoterResponse {
    /// Broker throttle.
    pub throttle_time_ms: i32,
    /// Outcome.
    pub error_code: ErrorCode,
    /// Optional broker detail.
    pub error_message: Option<String>,
}

impl RaftVoterResponse {
    fn decode(buf: &mut impl Buf) -> Result<Self> {
        let result = Self {
            throttle_time_ms: i32::decode(buf)?,
            error_code: ErrorCode::from_i16(i16::decode(buf)?),
            error_message: KafkaString::decode_compact(buf)?.0,
        };
        TaggedFields::decode(buf)?;
        Ok(result)
    }
}

/// `AddRaftVoter` response.
#[derive(Debug, Clone)]
pub struct AddRaftVoterResponse(pub RaftVoterResponse);

impl VersionedDecode for AddRaftVoterResponse {
    fn decode_versioned(version: i16, buf: &mut impl Buf) -> Result<Self> {
        if !(0..=1).contains(&version) {
            return unsupported_decode!("AddRaftVoterResponse", version);
        }
        RaftVoterResponse::decode(buf).map(Self)
    }
}

/// `RemoveRaftVoter` response.
#[derive(Debug, Clone)]
pub struct RemoveRaftVoterResponse(pub RaftVoterResponse);

impl VersionedDecode for RemoveRaftVoterResponse {
    fn decode_versioned(version: i16, buf: &mut impl Buf) -> Result<Self> {
        if version != 0 {
            return unsupported_decode!("RemoveRaftVoterResponse", version);
        }
        RaftVoterResponse::decode(buf).map(Self)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use bytes::{Bytes, BytesMut};

    const DIR: [u8; 16] = [0xAB; 16];

    fn add() -> AddRaftVoterRequest {
        AddRaftVoterRequest {
            cluster_id: Some("c1".into()),
            timeout_ms: 30_000,
            voter_id: 3,
            voter_directory_id: DIR,
            listeners: vec![RaftVoterListener {
                name: "CONTROLLER".into(),
                host: "h".into(),
                port: 9093,
            }],
        }
    }

    /// Field order and widths from the Apache Kafka 4.4.0
    /// `AddRaftVoterRequest.json`.
    #[test]
    fn add_raft_voter_bytes_follow_the_schema() {
        let mut expected = BytesMut::new();
        expected.put_u8(3); // ClusterId "c1"
        expected.put_slice(b"c1");
        expected.put_i32(30_000); // TimeoutMs
        expected.put_i32(3); // VoterId
        expected.put_slice(&DIR); // VoterDirectoryId
        expected.put_u8(2); // Listeners: one entry
        expected.put_u8(11); // Name "CONTROLLER"
        expected.put_slice(b"CONTROLLER");
        expected.put_u8(2); // Host "h"
        expected.put_slice(b"h");
        expected.put_u16(9093); // Port: uint16
        expected.put_u8(0); // listener tagged fields
        let mut v0 = expected.clone();
        v0.put_u8(0); // request tagged fields

        let mut buf = BytesMut::new();
        add().encode_versioned(0, &mut buf).unwrap();
        assert_eq!(buf, v0);

        expected.put_u8(1); // v1 AckWhenCommitted = true
        expected.put_u8(0);
        let mut buf = BytesMut::new();
        add().encode_versioned(1, &mut buf).unwrap();
        assert_eq!(buf, expected);
    }

    #[test]
    fn a_null_cluster_id_is_a_null_compact_string() {
        let mut request = add();
        request.cluster_id = None;
        let mut buf = BytesMut::new();
        request.encode_versioned(0, &mut buf).unwrap();
        assert_eq!(buf[0], 0);
    }

    #[test]
    fn remove_raft_voter_bytes_follow_the_schema() {
        let request = RemoveRaftVoterRequest {
            cluster_id: None,
            voter_id: 2,
            voter_directory_id: DIR,
        };
        let mut expected = BytesMut::new();
        expected.put_u8(0); // ClusterId: null
        expected.put_i32(2); // VoterId
        expected.put_slice(&DIR); // VoterDirectoryId
        expected.put_u8(0); // tagged fields
        let mut buf = BytesMut::new();
        request.encode_versioned(0, &mut buf).unwrap();
        assert_eq!(buf, expected);
    }

    #[test]
    fn unsupported_versions_are_refused() {
        let mut buf = BytesMut::new();
        assert!(add().encode_versioned(2, &mut buf).is_err());
        let remove = RemoveRaftVoterRequest {
            cluster_id: None,
            voter_id: 2,
            voter_directory_id: DIR,
        };
        assert!(remove.encode_versioned(1, &mut buf).is_err());
        assert!(AddRaftVoterResponse::decode_versioned(2, &mut Bytes::new()).is_err());
        assert!(RemoveRaftVoterResponse::decode_versioned(1, &mut Bytes::new()).is_err());
    }

    #[test]
    fn responses_decode_code_and_message() {
        let mut buf = BytesMut::new();
        buf.put_i32(5);
        buf.put_i16(126); // DUPLICATE_VOTER
        buf.put_u8(4);
        buf.put_slice(b"dup");
        buf.put_u8(0);
        let bytes = buf.freeze();
        let add = AddRaftVoterResponse::decode_versioned(1, &mut bytes.clone()).unwrap();
        assert_eq!(add.0.throttle_time_ms, 5);
        assert_eq!(add.0.error_code, ErrorCode::DuplicateVoter);
        assert_eq!(add.0.error_message.as_deref(), Some("dup"));
        let remove = RemoveRaftVoterResponse::decode_versioned(0, &mut bytes.clone()).unwrap();
        assert_eq!(remove.0.error_code, ErrorCode::DuplicateVoter);
        assert!(RaftVoterResponse::decode(&mut bytes.slice(..6)).is_err());
    }
}

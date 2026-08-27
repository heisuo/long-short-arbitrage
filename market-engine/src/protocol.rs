use std::{collections::BTreeSet, fmt};

use bytes::Bytes;
use serde::{Deserialize, Deserializer, Serialize, de::DeserializeOwned};
use serde_json::Value;

use crate::Fixed18;

pub const PROTOCOL_VERSION: u32 = 1;
pub const MAX_CONTROL_FRAME_BYTES: usize = 1_048_576;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProtocolError {
    FrameTooLarge,
    InvalidJson(String),
    InvalidHeader,
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FrameTooLarge => formatter.write_str("control frame exceeds 1 MiB"),
            Self::InvalidJson(error) => write!(formatter, "invalid protocol JSON: {error}"),
            Self::InvalidHeader => formatter.write_str("invalid protocol frame header"),
        }
    }
}

impl std::error::Error for ProtocolError {}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FrameHeader {
    pub protocol_version: u32,
    pub engine_generation: String,
    pub strategy_group_id: u64,
    pub message_id: String,
    pub sent_at: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CalculationEvidence {
    pub trigger_price: Fixed18,
    pub bid: Fixed18,
    pub ask: Fixed18,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_peak: Option<Fixed18>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub callback_price: Option<Fixed18>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actual_layer: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub share: Option<Fixed18>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_value: Option<Fixed18>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_reference_price: Option<Fixed18>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quantity_before_rounding: Option<Fixed18>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quantity_after_rounding: Option<Fixed18>,
    #[serde(default)]
    pub batch_ids: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct OrderCandidate {
    pub candidate_id: String,
    pub trigger_identity: String,
    pub purpose: String,
    pub contract: String,
    pub side: String,
    pub quantity: Fixed18,
    pub reduce_only: bool,
    pub layer_no: u32,
    pub quote_sequence: u64,
    pub quote_received_at: u64,
    pub config_version: u64,
    pub position_version: u64,
    pub aggregate_group_version: u64,
    pub calculation_evidence: CalculationEvidence,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "payload", rename_all = "snake_case")]
pub enum ClientMessage {
    Hello(Value),
    StateSnapshot(Value),
    ReplaceConfig(Value),
    ApplyFill(Value),
    CandidatePrepared(Value),
    CandidateRejected(Value),
    OrderDispatchResult(Value),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "payload", rename_all = "snake_case")]
pub enum EngineMessage {
    EngineReady(Value),
    OrderCandidate(Box<OrderCandidate>),
    EngineHealth(Value),
    ResnapshotRequired(Value),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ClientFrame {
    #[serde(flatten)]
    pub header: FrameHeader,
    #[serde(flatten)]
    pub message: ClientMessage,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EngineFrame {
    #[serde(flatten)]
    pub header: FrameHeader,
    #[serde(flatten)]
    pub message: EngineMessage,
}

impl EngineFrame {
    pub fn order_candidate(&self) -> &OrderCandidate {
        match &self.message {
            EngineMessage::OrderCandidate(candidate) => candidate,
            _ => panic!("engine frame is not an order candidate"),
        }
    }
}

pub fn encode_frame<T: Serialize>(frame: &T) -> Result<Bytes, ProtocolError> {
    let body = serde_json::to_vec(frame).map_err(json_error)?;
    validate_body(&body)?;
    if body.len() > MAX_CONTROL_FRAME_BYTES {
        return Err(ProtocolError::FrameTooLarge);
    }

    let body_length = u32::try_from(body.len()).map_err(|_| ProtocolError::FrameTooLarge)?;
    let mut encoded = Vec::with_capacity(4 + body.len());
    encoded.extend_from_slice(&body_length.to_be_bytes());
    encoded.extend_from_slice(&body);
    Ok(Bytes::from(encoded))
}

pub fn decode_frame<T: DeserializeOwned>(body: &[u8]) -> Result<T, ProtocolError> {
    validate_body(body)?;
    serde_json::from_slice(body).map_err(json_error)
}

fn validate_body(body: &[u8]) -> Result<(), ProtocolError> {
    if body.len() > MAX_CONTROL_FRAME_BYTES {
        return Err(ProtocolError::FrameTooLarge);
    }

    let _: RejectDuplicateKeys = serde_json::from_slice(body).map_err(json_error)?;
    let value: Value = serde_json::from_slice(body).map_err(json_error)?;
    validate_header(&value)
}

fn validate_header(value: &Value) -> Result<(), ProtocolError> {
    let object = value.as_object().ok_or(ProtocolError::InvalidHeader)?;
    if object.get("protocol_version").and_then(Value::as_u64) != Some(u64::from(PROTOCOL_VERSION))
        || !valid_generation(object.get("engine_generation"))
        || !positive_integer(object.get("strategy_group_id"))
        || !valid_uuid(object.get("message_id"))
        || !positive_integer(object.get("sent_at"))
    {
        return Err(ProtocolError::InvalidHeader);
    }
    validate_versions(value)
}

fn valid_generation(value: Option<&Value>) -> bool {
    value.and_then(Value::as_str).is_some_and(valid_identifier)
}

fn valid_uuid(value: Option<&Value>) -> bool {
    let Some(identifier) = value.and_then(Value::as_str) else {
        return false;
    };
    identifier.len() == 36
        && identifier.bytes().enumerate().all(|(index, byte)| {
            matches!(index, 8 | 13 | 18 | 23) && byte == b'-'
                || !matches!(index, 8 | 13 | 18 | 23) && byte.is_ascii_hexdigit()
        })
}

fn valid_identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':'))
}

fn positive_integer(value: Option<&Value>) -> bool {
    value
        .and_then(Value::as_u64)
        .is_some_and(|number| number > 0)
}

fn validate_versions(value: &Value) -> Result<(), ProtocolError> {
    match value {
        Value::Array(values) => {
            for value in values {
                validate_versions(value)?;
            }
        }
        Value::Object(values) => {
            for (key, value) in values {
                if key.ends_with("_version") && value.as_u64().is_none_or(|number| number == 0) {
                    return Err(ProtocolError::InvalidHeader);
                }
                if key.ends_with("_sequence") && value.as_u64().is_none_or(|number| number == 0) {
                    return Err(ProtocolError::InvalidHeader);
                }
                validate_versions(value)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn json_error(error: serde_json::Error) -> ProtocolError {
    ProtocolError::InvalidJson(error.to_string())
}

struct RejectDuplicateKeys;

impl<'de> Deserialize<'de> for RejectDuplicateKeys {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(RejectDuplicateKeyVisitor)
    }
}

struct RejectDuplicateKeyVisitor;

impl<'de> serde::de::Visitor<'de> for RejectDuplicateKeyVisitor {
    type Value = RejectDuplicateKeys;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("valid JSON without duplicate object keys")
    }

    fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> {
        Ok(RejectDuplicateKeys)
    }

    fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
        Ok(RejectDuplicateKeys)
    }

    fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> {
        Ok(RejectDuplicateKeys)
    }

    fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
        Ok(RejectDuplicateKeys)
    }

    fn visit_str<E>(self, _: &str) -> Result<Self::Value, E> {
        Ok(RejectDuplicateKeys)
    }

    fn visit_string<E>(self, _: String) -> Result<Self::Value, E> {
        Ok(RejectDuplicateKeys)
    }

    fn visit_none<E>(self) -> Result<Self::Value, E> {
        Ok(RejectDuplicateKeys)
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(RejectDuplicateKeys)
    }

    fn visit_seq<A>(self, mut sequence: A) -> Result<Self::Value, A::Error>
    where
        A: serde::de::SeqAccess<'de>,
    {
        while sequence.next_element::<RejectDuplicateKeys>()?.is_some() {}
        Ok(RejectDuplicateKeys)
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: serde::de::MapAccess<'de>,
    {
        let mut keys = BTreeSet::new();
        while let Some(key) = map.next_key::<String>()? {
            if !keys.insert(key) {
                return Err(serde::de::Error::custom("duplicate JSON object key"));
            }
            map.next_value::<RejectDuplicateKeys>()?;
        }
        Ok(RejectDuplicateKeys)
    }
}

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

use bytes::Bytes;
use serde::{Deserialize, Deserializer, Serialize, de::DeserializeOwned};
use serde_json::Value;

use crate::{
    Fixed18,
    domain::{
        Side,
        cross_symbol::{parse_target_identity_material, target_identity_digest},
    },
    state::StateSnapshot,
};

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
#[serde(deny_unknown_fields)]
pub struct AggregateAllocationDemand {
    pub allocation_id: Option<u64>,
    pub installed_at_candidate: bool,
    pub batch_id: u64,
    pub planned_quantity: Fixed18,
    pub applied_quantity: Fixed18,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AggregatePreparationPlan {
    pub kind: String,
    pub aggregate_group_id: u64,
    pub role: String,
    pub cycle_id: u64,
    pub side: String,
    pub leg_id: Option<u64>,
    pub allocations: Vec<AggregateAllocationDemand>,
}

impl AggregatePreparationPlan {
    pub fn validate(&self) -> Result<(), ProtocolError> {
        let identity_is_valid = matches!(
            (self.kind.as_str(), self.role.as_str(), self.leg_id),
            ("same_symbol", "initiator" | "opposite", None)
                | ("cross_symbol", "source" | "target", Some(1..))
        );
        if !identity_is_valid
            || self.aggregate_group_id == 0
            || self.cycle_id == 0
            || !matches!(self.side.as_str(), "long" | "short")
            || self.allocations.is_empty()
        {
            return Err(ProtocolError::InvalidHeader);
        }
        let zero = Fixed18::from_scaled(0);
        let mut allocation_ids = BTreeSet::new();
        let mut batch_ids = BTreeSet::new();
        for item in &self.allocations {
            if item.batch_id == 0
                || item.installed_at_candidate != item.allocation_id.is_some()
                || item
                    .allocation_id
                    .is_some_and(|id| id == 0 || !allocation_ids.insert(id))
                || !batch_ids.insert(item.batch_id)
                || item.planned_quantity <= zero
                || item.applied_quantity < zero
                || item.applied_quantity > item.planned_quantity
            {
                return Err(ProtocolError::InvalidHeader);
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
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
    pub aggregate_plan: Option<AggregatePreparationPlan>,
    pub cancel_managed_order_id: Option<u64>,
    pub calculation_evidence: CalculationEvidence,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreparedAggregateAllocationBinding {
    pub allocation_id: u64,
    pub kind: String,
    pub aggregate_group_id: u64,
    pub candidate_id: String,
    pub trigger_identity: String,
    pub role: String,
    pub batch_id: u64,
    pub intent_id: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CandidatePrepared {
    pub candidate_id: String,
    pub trigger_identity: String,
    pub intent_id: String,
    pub aggregate_allocations: Vec<PreparedAggregateAllocationBinding>,
}

impl CandidatePrepared {
    pub fn validate(&self) -> Result<(), ProtocolError> {
        if !valid_identifier(&self.candidate_id)
            || !valid_identifier(&self.trigger_identity)
            || !valid_identifier(&self.intent_id)
        {
            return Err(ProtocolError::InvalidHeader);
        }
        let mut allocation_ids = BTreeSet::new();
        let mut batches = BTreeSet::new();
        for binding in &self.aggregate_allocations {
            if binding.allocation_id == 0
                || binding.aggregate_group_id == 0
                || binding.batch_id == 0
                || binding.candidate_id != self.candidate_id
                || binding.trigger_identity != self.trigger_identity
                || binding.intent_id != self.intent_id
                || !matches!(
                    (binding.kind.as_str(), binding.role.as_str()),
                    ("same_symbol", "initiator" | "opposite")
                        | ("cross_symbol", "source" | "target")
                )
                || !allocation_ids.insert(binding.allocation_id)
                || !batches.insert(binding.batch_id)
            {
                return Err(ProtocolError::InvalidHeader);
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CandidatePreparedAccepted {
    pub request_message_id: String,
    pub candidate_id: String,
    pub trigger_identity: String,
    pub intent_id: String,
    pub aggregate_allocations: Vec<PreparedAggregateAllocationBinding>,
}

impl CandidatePreparedAccepted {
    pub fn validate(&self) -> Result<(), ProtocolError> {
        if !valid_uuid(Some(&Value::String(self.request_message_id.clone()))) {
            return Err(ProtocolError::InvalidHeader);
        }
        CandidatePrepared {
            candidate_id: self.candidate_id.clone(),
            trigger_identity: self.trigger_identity.clone(),
            intent_id: self.intent_id.clone(),
            aggregate_allocations: self.aggregate_allocations.clone(),
        }
        .validate()
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FillAccepted {
    pub request_message_id: String,
    pub candidate_id: String,
    pub intent_id: String,
    pub outcome_identity: String,
    pub post_position_version: u64,
    pub post_state_version: u64,
}

impl FillAccepted {
    pub fn validate(&self) -> Result<(), ProtocolError> {
        if !valid_uuid(Some(&Value::String(self.request_message_id.clone())))
            || !valid_identifier(&self.candidate_id)
            || !valid_identifier(&self.intent_id)
            || !valid_identifier(&self.outcome_identity)
            || self.post_position_version == 0
            || self.post_state_version == 0
        {
            return Err(ProtocolError::InvalidHeader);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PositionVersionExpectation {
    pub position_id: u64,
    pub position_version: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AggregateRootExpectation {
    pub kind: String,
    pub id: u64,
    pub version: u64,
    pub status: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AggregateLegFillProof {
    pub leg_id: u64,
    pub version_before: u64,
    pub version_after: u64,
    pub planned_quantity: Fixed18,
    pub filled_quantity_before: Fixed18,
    pub filled_quantity_after: Fixed18,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AggregateAllocationFillProof {
    pub allocation_id: u64,
    pub leg_id: Option<u64>,
    pub batch_id: u64,
    pub applied_quantity_before: Fixed18,
    pub applied_quantity_after: Fixed18,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AggregateQuantityLockFillProof {
    pub lock_id: u64,
    pub version_before: u64,
    pub version_after: u64,
    pub quantity: Fixed18,
    pub consumed_quantity_before: Fixed18,
    pub consumed_quantity_after: Fixed18,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "outcome", deny_unknown_fields)]
pub enum AggregateBatchPostStateProof {
    #[serde(rename = "active")]
    Active { average_price_after: Fixed18 },
    #[serde(rename = "consumed")]
    Consumed { average_price_after: () },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AggregateBatchFillProof {
    pub batch_id: u64,
    pub cycle_id: u64,
    pub sequence_no: u64,
    pub remaining_quantity_before: Fixed18,
    pub remaining_quantity_after: Fixed18,
    pub average_price_before: Fixed18,
    pub after: AggregateBatchPostStateProof,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AggregateFillTransitionProof {
    pub kind: String,
    pub aggregate_group_id: u64,
    pub expected_root_version: u64,
    pub outcome: String,
    pub leg: String,
    pub cycle_id: u64,
    pub cycle_version_before: u64,
    pub cycle_version: u64,
    pub position_id: u64,
    pub position_version_before: u64,
    pub position_version: u64,
    pub position_size_before: Fixed18,
    pub position_size_after: Fixed18,
    pub position_average_price_before: Option<Fixed18>,
    pub position_average_price_after: Option<Fixed18>,
    pub actual_fill_quantity: Fixed18,
    pub leg_fill: Option<AggregateLegFillProof>,
    pub allocation_fills: Vec<AggregateAllocationFillProof>,
    pub quantity_lock_fill: Option<AggregateQuantityLockFillProof>,
    pub batch_fills: Vec<AggregateBatchFillProof>,
}

impl AggregateFillTransitionProof {
    pub fn validate(&self) -> Result<(), ProtocolError> {
        let zero = Fixed18::from_scaled(0);
        if self.aggregate_group_id == 0
            || self.expected_root_version == 0
            || self.cycle_id == 0
            || self.cycle_version_before == 0
            || self.cycle_version == 0
            || self.position_id == 0
            || self.position_version_before == 0
            || self.position_version == 0
            || self.actual_fill_quantity <= zero
            || self.position_size_before <= self.position_size_after
            || self
                .position_size_before
                .checked_sub(self.position_size_after)
                .ok()
                != Some(self.actual_fill_quantity)
            || self.position_size_before < zero
            || self.position_size_after < zero
            || (self.position_size_before == zero) != self.position_average_price_before.is_none()
            || (self.position_size_after == zero) != self.position_average_price_after.is_none()
            || self
                .position_average_price_before
                .is_some_and(|value| value <= zero)
            || self
                .position_average_price_after
                .is_some_and(|value| value <= zero)
            || !contiguous_version(self.position_version_before, self.position_version)
            || !(self.cycle_version == self.cycle_version_before
                || contiguous_version(self.cycle_version_before, self.cycle_version))
            || !matches!(self.outcome.as_str(), "active" | "terminal")
            || !matches!(
                (self.kind.as_str(), self.leg.as_str()),
                ("same_symbol", "initiator" | "opposite") | ("cross_symbol", "source" | "target")
            )
        {
            return Err(ProtocolError::InvalidHeader);
        }
        let mut allocation_ids = std::collections::BTreeSet::new();
        let mut allocation_batches = std::collections::BTreeMap::new();
        let mut allocated = zero;
        for allocation in &self.allocation_fills {
            let delta = allocation
                .applied_quantity_after
                .checked_sub(allocation.applied_quantity_before)
                .map_err(|_| ProtocolError::InvalidHeader)?;
            if allocation.allocation_id == 0
                || allocation.batch_id == 0
                || allocation.applied_quantity_before < zero
                || delta <= zero
                || !allocation_ids.insert(allocation.allocation_id)
                || allocation_batches
                    .insert(allocation.batch_id, delta)
                    .is_some()
            {
                return Err(ProtocolError::InvalidHeader);
            }
            allocated = allocated
                .checked_add(delta)
                .map_err(|_| ProtocolError::InvalidHeader)?;
        }
        let mut batch_ids = std::collections::BTreeSet::new();
        let mut batch_deltas = std::collections::BTreeMap::new();
        let mut batched = zero;
        for batch in &self.batch_fills {
            let delta = batch
                .remaining_quantity_before
                .checked_sub(batch.remaining_quantity_after)
                .map_err(|_| ProtocolError::InvalidHeader)?;
            let valid_after = match &batch.after {
                AggregateBatchPostStateProof::Active {
                    average_price_after,
                } => {
                    *average_price_after > zero
                        && *average_price_after == batch.average_price_before
                }
                AggregateBatchPostStateProof::Consumed {
                    average_price_after: (),
                } => self.outcome == "terminal" && batch.remaining_quantity_after == zero,
            };
            if batch.batch_id == 0
                || batch.cycle_id != self.cycle_id
                || batch.sequence_no == 0
                || batch.remaining_quantity_after < zero
                || batch.average_price_before <= zero
                || !valid_after
                || delta <= zero
                || !batch_ids.insert(batch.batch_id)
            {
                return Err(ProtocolError::InvalidHeader);
            }
            batch_deltas.insert(batch.batch_id, delta);
            batched = batched
                .checked_add(delta)
                .map_err(|_| ProtocolError::InvalidHeader)?;
        }
        if allocated != self.actual_fill_quantity
            || batched != self.actual_fill_quantity
            || allocation_batches != batch_deltas
        {
            return Err(ProtocolError::InvalidHeader);
        }
        match self.kind.as_str() {
            "same_symbol" => {
                if self.leg_fill.is_some()
                    || self.quantity_lock_fill.is_some()
                    || self
                        .allocation_fills
                        .iter()
                        .any(|allocation| allocation.leg_id.is_some())
                {
                    return Err(ProtocolError::InvalidHeader);
                }
            }
            "cross_symbol" => {
                let Some(leg) = &self.leg_fill else {
                    return Err(ProtocolError::InvalidHeader);
                };
                let Some(lock) = &self.quantity_lock_fill else {
                    return Err(ProtocolError::InvalidHeader);
                };
                let leg_delta = leg
                    .filled_quantity_after
                    .checked_sub(leg.filled_quantity_before)
                    .map_err(|_| ProtocolError::InvalidHeader)?;
                let lock_delta = lock
                    .consumed_quantity_after
                    .checked_sub(lock.consumed_quantity_before)
                    .map_err(|_| ProtocolError::InvalidHeader)?;
                if leg.leg_id == 0
                    || leg.version_before == 0
                    || !contiguous_version(leg.version_before, leg.version_after)
                    || leg.planned_quantity <= zero
                    || leg.filled_quantity_before < zero
                    || leg.filled_quantity_after > leg.planned_quantity
                    || leg_delta != self.actual_fill_quantity
                    || lock.lock_id == 0
                    || !(lock.version_before == 0 && lock.version_after == 1
                        || contiguous_version(lock.version_before, lock.version_after))
                    || lock.quantity != leg.planned_quantity
                    || lock.consumed_quantity_before < zero
                    || lock.consumed_quantity_after > lock.quantity
                    || lock_delta != self.actual_fill_quantity
                    || self
                        .allocation_fills
                        .iter()
                        .any(|allocation| allocation.leg_id != Some(leg.leg_id))
                {
                    return Err(ProtocolError::InvalidHeader);
                }
            }
            _ => return Err(ProtocolError::InvalidHeader),
        }
        Ok(())
    }
}

fn contiguous_version(before: u64, after: u64) -> bool {
    before.checked_add(1) == Some(after)
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TransitionSourceIdentity {
    pub symbol_id: u64,
    pub run_id: u64,
    pub cycle_id: u64,
    pub batch_id: u64,
    pub contract: String,
    pub side: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TransitionTargetIdentity {
    pub symbol_id: u64,
    pub cycle_id: u64,
    pub contract: String,
    pub side: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CrossSymbolTransitionRequest {
    pub expected_selection_version: u64,
    pub expected_target_reference_version: u64,
    pub expected_position_versions: Vec<PositionVersionExpectation>,
    pub source: TransitionSourceIdentity,
    pub old_target: TransitionTargetIdentity,
    pub proposed_target: TransitionTargetIdentity,
    pub proposed_target_reference_version: u64,
    pub candidate_digest: String,
    pub selection_seed: u64,
    pub candidate_material: String,
    pub real_loss_layers: u32,
    pub selection_share: Fixed18,
    pub source_quantity: Fixed18,
    pub source_contract_multiplier: Fixed18,
    pub source_entry_price: Fixed18,
    pub source_notional_usdt: Fixed18,
    pub target_reference_quantity: Fixed18,
    pub target_reference_price: Fixed18,
    pub target_contract_multiplier: Fixed18,
    pub raw_target_quantity: Fixed18,
    pub target_quantity: Fixed18,
    pub quote_sequence: u64,
    pub quote_received_at: u64,
    pub fallback_mode: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResnapshotRequest {
    pub request_id: String,
    pub reason: String,
    pub engine_generation: String,
    pub strategy_group_id: u64,
    pub expected_config_version: u64,
    pub expected_state_version: u64,
    pub aggregate: Option<AggregateRootExpectation>,
    pub transition: Option<CrossSymbolTransitionRequest>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveryRequired {
    pub request_id: String,
    pub reason: String,
    pub engine_generation: String,
    pub strategy_group_id: u64,
    pub expected_config_version: u64,
    pub expected_state_version: u64,
}

impl RecoveryRequired {
    pub fn validate(&self) -> Result<(), ProtocolError> {
        if !valid_identifier(&self.request_id)
            || self.reason != "private_event_recovery"
            || !valid_identifier(&self.engine_generation)
            || self.strategy_group_id == 0
            || self.expected_config_version == 0
            || self.expected_state_version == 0
        {
            return Err(ProtocolError::InvalidHeader);
        }
        Ok(())
    }
}

impl ResnapshotRequest {
    pub fn validate(&self) -> Result<(), ProtocolError> {
        if !valid_identifier(&self.request_id)
            || !valid_identifier(&self.engine_generation)
            || self.strategy_group_id == 0
            || self.expected_config_version == 0
            || self.expected_state_version == 0
            || !matches!(
                self.reason.as_str(),
                "receive_sequence_out_of_order"
                    | "unknown_contract"
                    | "invalid_bbo"
                    | "public_ws_reconnect"
                    | "domain_fault"
                    | "invalid_snapshot"
                    | "version_gap"
                    | "candidate_conflict"
                    | "private_event_recovery"
                    | "aggregate_recovery"
                    | "cross_symbol_transition"
            )
        {
            return Err(ProtocolError::InvalidHeader);
        }
        if let Some(root) = &self.aggregate
            && (root.id == 0
                || root.version == 0
                || !matches!(root.kind.as_str(), "same_symbol" | "cross_symbol")
                || !valid_identifier(&root.status))
        {
            return Err(ProtocolError::InvalidHeader);
        }
        match (&self.reason[..], &self.aggregate, &self.transition) {
            ("cross_symbol_transition", Some(root), Some(transition))
                if root.kind == "cross_symbol" =>
            {
                validate_transition(transition)?;
            }
            ("aggregate_recovery", Some(_), None) => {}
            ("cross_symbol_transition" | "aggregate_recovery", _, _) => {
                return Err(ProtocolError::InvalidHeader);
            }
            (_, None, None) => {}
            _ => return Err(ProtocolError::InvalidHeader),
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "payload", rename_all = "snake_case")]
pub enum ClientMessage {
    Hello(Value),
    StateSnapshot(Box<StateSnapshot>),
    ReplaceConfig(Value),
    ApplyFill(Value),
    CandidatePrepared(CandidatePrepared),
    CandidateRejected(Value),
    OrderDispatchResult(Value),
    RecoveryRequired(RecoveryRequired),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "payload", rename_all = "snake_case")]
pub enum EngineMessage {
    EngineReady(Value),
    OrderCandidate(Box<OrderCandidate>),
    EngineHealth(Value),
    ResnapshotRequired(Box<ResnapshotRequest>),
    CandidatePreparedAccepted(CandidatePreparedAccepted),
    FillAccepted(FillAccepted),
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

#[derive(Clone, Default)]
pub struct FrameTracker {
    seen: BTreeMap<String, u64>,
}

impl FrameTracker {
    pub fn observe<T: Serialize>(&mut self, frame: &T) -> Result<(), ProtocolError> {
        let value = serde_json::to_value(frame).map_err(json_error)?;
        validate_versions(&value)?;
        let mut found = Vec::new();
        collect_versions(&value, "", &mut found);
        for (path, value) in &found {
            if self
                .seen
                .get(path)
                .is_some_and(|previous| *value < *previous)
            {
                return Err(ProtocolError::InvalidHeader);
            }
        }
        for (path, value) in found {
            self.seen.insert(path, value);
        }
        Ok(())
    }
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

    if body.last().is_some_and(u8::is_ascii_whitespace) {
        return Err(ProtocolError::InvalidJson("trailing bytes".into()));
    }
    let _: RejectDuplicateKeys = serde_json::from_slice(body).map_err(json_error)?;
    let value: Value = serde_json::from_slice(body).map_err(json_error)?;
    validate_header(&value)?;
    validate_type_and_candidate(&value)
}

fn validate_type_and_candidate(value: &Value) -> Result<(), ProtocolError> {
    let object = value.as_object().ok_or(ProtocolError::InvalidHeader)?;
    let typ = object
        .get("type")
        .and_then(Value::as_str)
        .ok_or(ProtocolError::InvalidHeader)?;
    if !matches!(
        typ,
        "hello"
            | "state_snapshot"
            | "replace_config"
            | "apply_fill"
            | "candidate_prepared"
            | "candidate_rejected"
            | "order_dispatch_result"
            | "recovery_required"
            | "engine_ready"
            | "order_candidate"
            | "engine_health"
            | "resnapshot_required"
            | "candidate_prepared_accepted"
            | "fill_accepted"
    ) {
        return Err(ProtocolError::InvalidHeader);
    }
    if typ == "order_candidate" {
        validate_candidate(object.get("payload").ok_or(ProtocolError::InvalidHeader)?)?;
    } else if typ == "candidate_prepared" {
        let prepared: CandidatePrepared = serde_json::from_value(
            object
                .get("payload")
                .ok_or(ProtocolError::InvalidHeader)?
                .clone(),
        )
        .map_err(json_error)?;
        prepared.validate()?;
    } else if typ == "candidate_prepared_accepted" {
        let accepted: CandidatePreparedAccepted = serde_json::from_value(
            object
                .get("payload")
                .ok_or(ProtocolError::InvalidHeader)?
                .clone(),
        )
        .map_err(json_error)?;
        accepted.validate()?;
    } else if typ == "fill_accepted" {
        let accepted: FillAccepted = serde_json::from_value(
            object
                .get("payload")
                .ok_or(ProtocolError::InvalidHeader)?
                .clone(),
        )
        .map_err(json_error)?;
        accepted.validate()?;
    } else if typ == "resnapshot_required" {
        let request: ResnapshotRequest = serde_json::from_value(
            object
                .get("payload")
                .ok_or(ProtocolError::InvalidHeader)?
                .clone(),
        )
        .map_err(json_error)?;
        request.validate()?;
        if object.get("engine_generation").and_then(Value::as_str)
            != Some(request.engine_generation.as_str())
            || object.get("strategy_group_id").and_then(Value::as_u64)
                != Some(request.strategy_group_id)
        {
            return Err(ProtocolError::InvalidHeader);
        }
    } else if typ == "recovery_required" {
        let required: RecoveryRequired = serde_json::from_value(
            object
                .get("payload")
                .ok_or(ProtocolError::InvalidHeader)?
                .clone(),
        )
        .map_err(json_error)?;
        required.validate()?;
        if object.get("engine_generation").and_then(Value::as_str)
            != Some(required.engine_generation.as_str())
            || object.get("strategy_group_id").and_then(Value::as_u64)
                != Some(required.strategy_group_id)
        {
            return Err(ProtocolError::InvalidHeader);
        }
    } else if typ == "state_snapshot" {
        let snapshot: StateSnapshot = serde_json::from_value(
            object
                .get("payload")
                .ok_or(ProtocolError::InvalidHeader)?
                .clone(),
        )
        .map_err(json_error)?;
        snapshot
            .validate()
            .map_err(|_| ProtocolError::InvalidHeader)?;
        if object.get("engine_generation").and_then(Value::as_str)
            != Some(snapshot.engine_generation.as_str())
            || object.get("strategy_group_id").and_then(Value::as_u64)
                != Some(snapshot.strategy_group_id)
        {
            return Err(ProtocolError::InvalidHeader);
        }
    }
    Ok(())
}

fn validate_transition(value: &CrossSymbolTransitionRequest) -> Result<(), ProtocolError> {
    if value.expected_selection_version == 0
        || value.expected_target_reference_version == 0
        || value.proposed_target_reference_version == 0
        || value.real_loss_layers == 0
        || value.real_loss_layers > 31
        || value.quote_sequence == 0
        || value.quote_received_at == 0
        || !matches!(value.fallback_mode.as_str(), "cross_symbol" | "same_symbol")
        || value.candidate_digest.len() != 64
        || value.selection_seed > 2_147_483_647
        || !value
            .candidate_digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
        || !valid_transition_source(&value.source)
        || !valid_transition_target(&value.old_target)
        || !valid_transition_target(&value.proposed_target)
        || value.selection_share <= Fixed18::from_scaled(0)
        || value.source_quantity <= Fixed18::from_scaled(0)
        || value.source_contract_multiplier <= Fixed18::from_scaled(0)
        || value.source_entry_price <= Fixed18::from_scaled(0)
        || value.source_notional_usdt <= Fixed18::from_scaled(0)
        || value.target_reference_quantity <= Fixed18::from_scaled(0)
        || value.target_reference_price <= Fixed18::from_scaled(0)
        || value.target_contract_multiplier <= Fixed18::from_scaled(0)
        || value.raw_target_quantity <= Fixed18::from_scaled(0)
        || value.target_quantity <= Fixed18::from_scaled(0)
    {
        return Err(ProtocolError::InvalidHeader);
    }
    let identities = parse_target_identity_material(&value.candidate_material)
        .map_err(|_| ProtocolError::InvalidHeader)?;
    let selected = usize::try_from(value.selection_seed)
        .ok()
        .and_then(|index| identities.get(index))
        .ok_or(ProtocolError::InvalidHeader)?;
    let proposed_side = match value.proposed_target.side.as_str() {
        "long" => Side::Long,
        "short" => Side::Short,
        _ => return Err(ProtocolError::InvalidHeader),
    };
    if target_identity_digest(&identities) != value.candidate_digest
        || selected.contract != value.proposed_target.contract
        || selected.side != proposed_side
    {
        return Err(ProtocolError::InvalidHeader);
    }
    if value.expected_position_versions.is_empty() {
        return Err(ProtocolError::InvalidHeader);
    }
    let mut prior = None;
    for position in &value.expected_position_versions {
        if position.position_id == 0
            || position.position_version == 0
            || prior.is_some_and(|id| id >= position.position_id)
        {
            return Err(ProtocolError::InvalidHeader);
        }
        prior = Some(position.position_id);
    }
    Ok(())
}

fn valid_transition_source(value: &TransitionSourceIdentity) -> bool {
    value.symbol_id > 0
        && value.run_id > 0
        && value.cycle_id > 0
        && value.batch_id > 0
        && valid_contract(&value.contract)
        && matches!(value.side.as_str(), "long" | "short")
}

fn valid_transition_target(value: &TransitionTargetIdentity) -> bool {
    value.symbol_id > 0
        && value.cycle_id > 0
        && valid_contract(&value.contract)
        && matches!(value.side.as_str(), "long" | "short")
}

fn validate_candidate(value: &Value) -> Result<(), ProtocolError> {
    let o = value.as_object().ok_or(ProtocolError::InvalidHeader)?;
    for key in ["candidate_id", "trigger_identity", "purpose"] {
        if !o
            .get(key)
            .and_then(Value::as_str)
            .is_some_and(valid_identifier)
        {
            return Err(ProtocolError::InvalidHeader);
        }
    }
    if !o
        .get("contract")
        .and_then(Value::as_str)
        .is_some_and(valid_contract)
        || !matches!(o.get("side").and_then(Value::as_str), Some("buy" | "sell"))
        || !positive_integer(o.get("layer_no"))
    {
        return Err(ProtocolError::InvalidHeader);
    }
    let evidence = o
        .get("calculation_evidence")
        .and_then(Value::as_object)
        .ok_or(ProtocolError::InvalidHeader)?;
    if !evidence
        .get("batch_ids")
        .and_then(Value::as_array)
        .is_some_and(|ids| ids.iter().all(|v| v.as_str().is_some_and(valid_identifier)))
    {
        return Err(ProtocolError::InvalidHeader);
    }
    let candidate: OrderCandidate = serde_json::from_value(value.clone()).map_err(json_error)?;
    if (candidate.purpose == "base_refill_cancel") != candidate.cancel_managed_order_id.is_some() {
        return Err(ProtocolError::InvalidHeader);
    }
    if let Some(plan) = &candidate.aggregate_plan {
        plan.validate()?;
        if !plan.allocations.iter().all(|item| {
            candidate
                .calculation_evidence
                .batch_ids
                .contains(&item.batch_id.to_string())
        }) {
            return Err(ProtocolError::InvalidHeader);
        }
    }
    Ok(())
}

fn collect_versions(value: &Value, path: &str, out: &mut Vec<(String, u64)>) {
    match value {
        Value::Object(map) => {
            for (key, value) in map {
                let next = format!("{path}.{key}");
                if (key.ends_with("_version") || key.ends_with("_sequence"))
                    && value.as_u64().is_some()
                {
                    out.push((next.clone(), value.as_u64().unwrap()));
                }
                collect_versions(value, &next, out);
            }
        }
        Value::Array(values) => {
            for (i, value) in values.iter().enumerate() {
                collect_versions(value, &format!("{path}[{i}]"), out);
            }
        }
        _ => {}
    }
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
            .next()
            .is_some_and(|byte| byte.is_ascii_alphanumeric())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':'))
}

fn valid_contract(value: &str) -> bool {
    let mut parts = value.split('_');
    let valid_part = |part: &str| {
        (2..=20).contains(&part.len())
            && part
                .bytes()
                .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
    };
    parts.next().is_some_and(valid_part)
        && parts.next().is_some_and(valid_part)
        && parts.next().is_none()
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
                if key.ends_with("_version")
                    && !value.is_null()
                    && value.as_u64().is_none_or(|number| number == 0)
                {
                    return Err(ProtocolError::InvalidHeader);
                }
                if key.ends_with("_sequence")
                    && !value.is_null()
                    && value.as_u64().is_none_or(|number| number == 0)
                {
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

"""Strict versioned JSON framing for the Rust market-engine control socket."""

from __future__ import annotations

from dataclasses import dataclass, field, fields, is_dataclass
from decimal import Decimal, InvalidOperation, localcontext
import hashlib
import json
import re
import types
from typing import Literal, Mapping, Union, get_args, get_origin, get_type_hints


PROTOCOL_VERSION = 1
MAX_CONTROL_FRAME_BYTES = 1_048_576
_MAX_U64 = (1 << 64) - 1
_MIN_FIXED18_SCALED = -(1 << 127)
_MAX_FIXED18_SCALED = (1 << 127) - 1
_UUID_RE = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\Z"
)
_IDENTIFIER_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}\Z")
_CONTRACT_RE = re.compile(r"[A-Z0-9]{2,20}_[A-Z0-9]{2,20}\Z")
_ENGINE_TYPES = frozenset(
    {
        "engine_ready",
        "order_candidate",
        "engine_health",
        "resnapshot_required",
        "candidate_prepared_accepted",
        "fill_accepted",
    }
)
_CLIENT_TYPES = frozenset(
    {
        "hello",
        "state_snapshot",
        "replace_config",
        "apply_fill",
        "candidate_prepared",
        "candidate_rejected",
        "order_dispatch_result",
        "recovery_required",
    }
)


def _candidate_material_identities(material: str) -> tuple[tuple[str, str], ...]:
    identities: list[tuple[str, str]] = []
    for item in material.split("|"):
        parts = item.split(":")
        if (
            len(parts) != 2
            or _CONTRACT_RE.fullmatch(parts[0]) is None
            or parts[1] not in {"long", "short"}
        ):
            raise ValueError("candidate material is invalid")
        identities.append((parts[0], parts[1]))
    if not identities or identities != sorted(identities) or len(set(identities)) != len(identities):
        raise ValueError("candidate material is not sorted and unique")
    return tuple(identities)


@dataclass(frozen=True, slots=True)
class FrameHeader:
    protocol_version: int
    engine_generation: str
    strategy_group_id: int
    message_id: str
    sent_at: int


@dataclass(frozen=True, slots=True)
class CalculationEvidence:
    trigger_price: str
    bid: str
    ask: str
    interval_peak: str | None = None
    callback_price: str | None = None
    actual_layer: int | None = None
    share: str | None = None
    source_value: str | None = None
    target_reference_price: str | None = None
    quantity_before_rounding: str | None = None
    quantity_after_rounding: str | None = None
    batch_ids: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class AggregateAllocationDemand:
    allocation_id: int | None
    installed_at_candidate: bool
    batch_id: int
    planned_quantity: str
    applied_quantity: str


@dataclass(frozen=True, slots=True)
class AggregatePreparationPlan:
    kind: Literal["same_symbol", "cross_symbol"]
    aggregate_group_id: int
    role: Literal["initiator", "opposite", "source", "target"]
    cycle_id: int
    side: Literal["long", "short"]
    leg_id: int | None
    allocations: tuple[AggregateAllocationDemand, ...]


@dataclass(frozen=True, slots=True)
class OrderCandidate:
    candidate_id: str
    trigger_identity: str
    purpose: str
    contract: str
    side: Literal["buy", "sell"]
    quantity: str
    reduce_only: bool
    layer_no: int
    quote_sequence: int
    quote_received_at: int
    config_version: int
    position_version: int
    aggregate_group_version: int
    calculation_evidence: CalculationEvidence
    aggregate_plan: AggregatePreparationPlan | None = None
    cancel_managed_order_id: int | None = None


@dataclass(frozen=True, slots=True)
class PreparedAggregateAllocationBinding:
    allocation_id: int
    kind: Literal["same_symbol", "cross_symbol"]
    aggregate_group_id: int
    candidate_id: str
    trigger_identity: str
    role: Literal["initiator", "opposite", "source", "target"]
    batch_id: int
    intent_id: str


@dataclass(frozen=True, slots=True)
class CandidatePrepared:
    candidate_id: str
    trigger_identity: str
    intent_id: str
    aggregate_allocations: tuple[PreparedAggregateAllocationBinding, ...]


@dataclass(frozen=True, slots=True)
class CandidatePreparedAccepted:
    request_message_id: str
    candidate_id: str
    trigger_identity: str
    intent_id: str
    aggregate_allocations: tuple[PreparedAggregateAllocationBinding, ...]


@dataclass(frozen=True, slots=True)
class FillAccepted:
    request_message_id: str
    candidate_id: str
    intent_id: str
    outcome_identity: str
    post_position_version: int
    post_state_version: int


@dataclass(frozen=True, slots=True)
class PositionVersionExpectation:
    position_id: int
    position_version: int


@dataclass(frozen=True, slots=True)
class AggregateRootExpectation:
    kind: Literal["same_symbol", "cross_symbol"]
    id: int
    version: int
    status: str


@dataclass(frozen=True, slots=True)
class AggregateLegFillProof:
    leg_id: int
    version_before: int
    version_after: int
    planned_quantity: str
    filled_quantity_before: str
    filled_quantity_after: str


@dataclass(frozen=True, slots=True)
class AggregateAllocationFillProof:
    allocation_id: int
    leg_id: int | None
    batch_id: int
    applied_quantity_before: str
    applied_quantity_after: str


@dataclass(frozen=True, slots=True)
class AggregateQuantityLockFillProof:
    lock_id: int
    version_before: int
    version_after: int
    quantity: str
    consumed_quantity_before: str
    consumed_quantity_after: str


@dataclass(frozen=True, slots=True)
class AggregateBatchActivePostProof:
    outcome: Literal["active"]
    average_price_after: str


@dataclass(frozen=True, slots=True)
class AggregateBatchConsumedPostProof:
    outcome: Literal["consumed"]
    average_price_after: Literal[None]


AggregateBatchPostStateProof = (
    AggregateBatchActivePostProof | AggregateBatchConsumedPostProof
)


@dataclass(frozen=True, slots=True)
class AggregateBatchFillProof:
    batch_id: int
    cycle_id: int
    sequence_no: int
    remaining_quantity_before: str
    remaining_quantity_after: str
    average_price_before: str
    after: AggregateBatchPostStateProof


@dataclass(frozen=True, slots=True)
class AggregateFillTransitionProof:
    kind: Literal["same_symbol", "cross_symbol"]
    aggregate_group_id: int
    expected_root_version: int
    outcome: Literal["active", "terminal"]
    leg: Literal["initiator", "opposite", "source", "target"]
    cycle_id: int
    cycle_version_before: int
    cycle_version: int
    position_id: int
    position_version_before: int
    position_version: int
    position_size_before: str
    position_size_after: str
    position_average_price_before: str | None
    position_average_price_after: str | None
    actual_fill_quantity: str
    leg_fill: AggregateLegFillProof | None
    allocation_fills: tuple[AggregateAllocationFillProof, ...]
    quantity_lock_fill: AggregateQuantityLockFillProof | None
    batch_fills: tuple[AggregateBatchFillProof, ...]


def validate_aggregate_fill_transition_proof(
    proof: AggregateFillTransitionProof,
) -> None:
    """Validate the exact Rust-facing aggregate fill/tombstone proof shape."""

    payload = _snapshot_to_wire(proof)
    _validate_snapshot_dataclass_payload(
        payload, AggregateFillTransitionProof, "aggregate_fill_transition"
    )
    zero = Decimal(0)
    actual = Decimal(proof.actual_fill_quantity)
    before_size = Decimal(proof.position_size_before)
    after_size = Decimal(proof.position_size_after)
    if (
        proof.aggregate_group_id <= 0
        or proof.expected_root_version <= 0
        or proof.cycle_id <= 0
        or proof.cycle_version_before <= 0
        or proof.cycle_version <= 0
        or proof.position_id <= 0
        or proof.position_version_before <= 0
        or proof.position_version <= 0
        or actual <= zero
        or before_size < zero
        or after_size < zero
        or before_size - after_size != actual
        or proof.position_version != proof.position_version_before + 1
        or proof.cycle_version
        not in {proof.cycle_version_before, proof.cycle_version_before + 1}
        or (before_size == zero) != (proof.position_average_price_before is None)
        or (after_size == zero) != (proof.position_average_price_after is None)
        or (
            proof.position_average_price_before is not None
            and Decimal(proof.position_average_price_before) <= zero
        )
        or (
            proof.position_average_price_after is not None
            and Decimal(proof.position_average_price_after) <= zero
        )
    ):
        raise ValueError("aggregate fill transition identity/version is invalid")

    allocations: dict[int, Decimal] = {}
    allocated = zero
    allocation_ids: set[int] = set()
    for item in proof.allocation_fills:
        delta = Decimal(item.applied_quantity_after) - Decimal(
            item.applied_quantity_before
        )
        if (
            item.allocation_id <= 0
            or item.batch_id <= 0
            or Decimal(item.applied_quantity_before) < zero
            or delta <= zero
            or item.allocation_id in allocation_ids
            or item.batch_id in allocations
        ):
            raise ValueError("aggregate allocation fill proof is invalid")
        allocation_ids.add(item.allocation_id)
        allocations[item.batch_id] = delta
        allocated += delta

    batches: dict[int, Decimal] = {}
    batched = zero
    for item in proof.batch_fills:
        delta = Decimal(item.remaining_quantity_before) - Decimal(
            item.remaining_quantity_after
        )
        valid_after = (
            isinstance(item.after, AggregateBatchActivePostProof)
            and Decimal(item.after.average_price_after) > zero
            and item.after.average_price_after == item.average_price_before
        ) or (
            isinstance(item.after, AggregateBatchConsumedPostProof)
            and proof.outcome == "terminal"
            and Decimal(item.remaining_quantity_after) == zero
            and item.after.average_price_after is None
        )
        if (
            item.batch_id <= 0
            or item.cycle_id != proof.cycle_id
            or item.sequence_no <= 0
            or Decimal(item.remaining_quantity_after) < zero
            or Decimal(item.average_price_before) <= zero
            or delta <= zero
            or item.batch_id in batches
            or not valid_after
        ):
            raise ValueError("aggregate batch fill proof is invalid")
        batches[item.batch_id] = delta
        batched += delta
    if allocated != actual or batched != actual or allocations != batches:
        raise ValueError("aggregate fill proof quantities do not balance")

    if proof.kind == "same_symbol":
        if (
            proof.leg not in {"initiator", "opposite"}
            or proof.leg_fill is not None
            or proof.quantity_lock_fill is not None
            or any(item.leg_id is not None for item in proof.allocation_fills)
        ):
            raise ValueError("same-symbol aggregate fill proof is invalid")
        return

    leg = proof.leg_fill
    lock = proof.quantity_lock_fill
    if proof.leg not in {"source", "target"} or leg is None or lock is None:
        raise ValueError("cross-symbol aggregate fill proof is incomplete")
    leg_delta = Decimal(leg.filled_quantity_after) - Decimal(
        leg.filled_quantity_before
    )
    lock_delta = Decimal(lock.consumed_quantity_after) - Decimal(
        lock.consumed_quantity_before
    )
    if (
        leg.leg_id <= 0
        or leg.version_before <= 0
        or leg.version_after != leg.version_before + 1
        or Decimal(leg.planned_quantity) <= zero
        or Decimal(leg.filled_quantity_before) < zero
        or leg_delta != actual
        or Decimal(leg.filled_quantity_after) > Decimal(leg.planned_quantity)
        or lock.lock_id <= 0
        or not (
            (lock.version_before == 0 and lock.version_after == 1)
            or lock.version_after == lock.version_before + 1
        )
        or lock.quantity != leg.planned_quantity
        or Decimal(lock.consumed_quantity_before) < zero
        or lock_delta != actual
        or Decimal(lock.consumed_quantity_after) > Decimal(lock.quantity)
        or any(item.leg_id != leg.leg_id for item in proof.allocation_fills)
    ):
        raise ValueError("cross-symbol aggregate fill proof is invalid")


@dataclass(frozen=True, slots=True)
class TransitionSourceIdentity:
    symbol_id: int
    run_id: int
    cycle_id: int
    batch_id: int
    contract: str
    side: Literal["long", "short"]


@dataclass(frozen=True, slots=True)
class TransitionTargetIdentity:
    symbol_id: int
    cycle_id: int
    contract: str
    side: Literal["long", "short"]


@dataclass(frozen=True, slots=True)
class CrossSymbolTransitionRequest:
    expected_selection_version: int
    expected_target_reference_version: int
    expected_position_versions: tuple[PositionVersionExpectation, ...]
    source: TransitionSourceIdentity
    old_target: TransitionTargetIdentity
    proposed_target: TransitionTargetIdentity
    proposed_target_reference_version: int
    candidate_digest: str
    selection_seed: int
    candidate_material: str
    real_loss_layers: int
    selection_share: str
    source_quantity: str
    source_contract_multiplier: str
    source_entry_price: str
    source_notional_usdt: str
    target_reference_quantity: str
    target_reference_price: str
    target_contract_multiplier: str
    raw_target_quantity: str
    target_quantity: str
    quote_sequence: int
    quote_received_at: int
    fallback_mode: Literal["cross_symbol", "same_symbol"]


@dataclass(frozen=True, slots=True)
class ResnapshotRequest:
    request_id: str
    reason: str
    engine_generation: str
    strategy_group_id: int
    expected_config_version: int
    expected_state_version: int
    aggregate: AggregateRootExpectation | None
    transition: CrossSymbolTransitionRequest | None


@dataclass(frozen=True, slots=True)
class RecoveryRequired:
    request_id: str
    reason: Literal["private_event_recovery"]
    engine_generation: str
    strategy_group_id: int
    expected_config_version: int
    expected_state_version: int


@dataclass(frozen=True, slots=True)
class StrategyRuleSnapshot:
    id: int
    layer_no: int
    quantity_multiple: str
    price_gap_rate: str
    callback_rate: str


@dataclass(frozen=True, slots=True)
class TakeProfitTierSnapshot:
    id: int
    tier_no: int
    activation_profit_rate: str
    peak_drawdown_rate: str


@dataclass(frozen=True, slots=True)
class StrategySymbolSnapshot:
    id: int
    strategy_id: int
    contract: str
    lifecycle_state: str
    direction: str
    cycle_mode: str
    leverage: str
    base_margin_usdt: str
    opening_double_enabled: bool
    cross_first_order_aggregate_enabled: bool
    first_order_share: str
    max_layers: int
    risk_warning_layer: int
    replenishment_enabled: bool
    source_enabled: bool
    target_enabled: bool
    version: int


@dataclass(frozen=True, slots=True)
class ContractMetadataSnapshot:
    id: int
    contract: str
    status: str
    multiplier: str
    quantity_min: str
    quantity_max: str | None
    quantity_step: str
    price_step: str
    leverage_max: str
    contract_revision: str | None


@dataclass(frozen=True, slots=True)
class StrategyRunSnapshot:
    id: int
    symbol_id: int
    strategy_id: int
    contract: str
    status: str
    desired_state: str
    position_version: int


@dataclass(frozen=True, slots=True)
class SideCycleSnapshot:
    id: int
    run_id: int
    side: str
    cycle_no: int
    status: str
    next_layer: int
    last_fill_price: str | None
    armed: bool
    extremum_price: str | None
    peak_profit_rate: str
    active_tier: int | None
    version: int


@dataclass(frozen=True, slots=True)
class RunTrackerSnapshot:
    id: int
    run_id: int
    command_kind: str
    command_sequence: int
    risk_action: str
    consecutive_rest_failures: int
    cross_first_order_aggregate_status: str
    last_market_at_ms: int | None
    version: int


@dataclass(frozen=True, slots=True)
class CycleTrackerSnapshot:
    id: int
    cycle_id: int
    replenishment_armed: bool
    replenishment_target_price: str | None
    active_tier_snapshot: int | None
    take_profit_target_price: str | None
    base_exit_entitlement_carry: str
    rolling_base_batch_id: int | None
    rolling_base_reference_quantity: str | None
    rolling_base_reference_average_price: str | None
    rolling_base_refill_order_id: int | None
    rolling_base_reference_version: int
    last_market_at_ms: int | None
    version: int


@dataclass(frozen=True, slots=True)
class PositionSnapshot:
    id: int
    run_id: int
    contract: str
    position_version: int
    local_long_size: str
    local_long_average_price: str | None
    local_short_size: str
    local_short_average_price: str | None
    gate_observation_id: int | None
    gate_long_size: str | None
    gate_long_entry_price: str | None
    gate_short_size: str | None
    gate_short_entry_price: str | None


@dataclass(frozen=True, slots=True)
class VirtualBatchSnapshot:
    id: int
    cycle_id: int
    sequence_no: int
    layer_no: int
    source_order_id: int
    original_quantity: str
    remaining_quantity: str
    average_price: str


@dataclass(frozen=True, slots=True)
class PendingIntentSnapshot:
    id: int
    kind: str
    status: str
    attempt_no: int
    version: int


@dataclass(frozen=True, slots=True)
class AggregateOrderOwnerSnapshot:
    kind: Literal["same_symbol", "cross_symbol"]
    aggregate_group_id: int
    leg: Literal["initiator", "opposite", "source", "target"]


@dataclass(frozen=True, slots=True)
class PendingOrderLockSnapshot:
    id: int
    run_id: int
    cycle_id: int
    contract: str
    side: str
    purpose: str
    kind: str
    client_tag: str
    status: str
    requested_quantity: str
    filled_quantity: str
    reduce_only: bool
    layer_no: int | None
    version: int
    aggregate_owner: AggregateOrderOwnerSnapshot | None = None
    intents: tuple[PendingIntentSnapshot, ...] = ()


@dataclass(frozen=True, slots=True)
class SameSymbolAggregateSnapshot:
    id: int
    run_id: int
    initiator_cycle_id: int
    opposite_cycle_id: int
    initiator_side: str
    status: str
    opposite_layer_count: int
    total_layer_count: int
    replan_requested: bool
    selection_share: str
    initiator_quantity: str
    aggregate_quantity: str
    net_quantity: str
    initiator_reference_price: str
    opposite_reference_quantity: str | None
    opposite_reference_price: str
    virtual_price: str
    active_tier: int | None
    peak_profit_rate: str
    trigger_price: str | None
    version: int


@dataclass(frozen=True, slots=True)
class SameSymbolAllocationSnapshot:
    id: int
    aggregate_group_id: int
    leg: str
    batch_id: int
    planned_quantity: str
    applied_quantity: str


@dataclass(frozen=True, slots=True)
class TargetSelectionSnapshot:
    id: int
    symbol_id: int
    contract: str
    side: str
    max_loss_layers: int
    target_active_layers: int
    candidate_digest: str
    selection_seed: int
    candidate_material: str
    target_reference_version: int
    version: int


@dataclass(frozen=True, slots=True)
class CrossSymbolAggregateSnapshot:
    id: int
    owner_symbol_id: int
    source_symbol_id: int
    target_symbol_id: int
    source_run_id: int
    source_cycle_id: int
    source_batch_id: int
    target_cycle_id: int
    source_contract: str
    source_side: str
    target_contract: str
    target_side: str
    target_loss_layers: int
    target_active_layers: int
    target_reference_version: int
    config_version: int
    selection_version: int
    selection_share: str
    source_quantity: str
    target_reference_quantity: str
    source_entry_price: str
    target_reference_price: str
    source_contract_multiplier: str
    target_contract_multiplier: str
    raw_target_quantity: str
    target_quantity: str
    source_notional_usdt: str
    source_projected_pnl_usdt: str
    target_projected_pnl_usdt: str
    combined_projected_pnl_usdt: str
    current_profit_rate: str
    status: str
    active_tier: int | None
    peak_profit_rate: str
    trigger_profit_rate: str | None
    version: int


@dataclass(frozen=True, slots=True)
class CrossSymbolLegSnapshot:
    id: int
    aggregate_group_id: int
    role: str
    contract: str
    side: str
    cycle_id: int
    planned_quantity: str
    filled_quantity: str
    average_fill_price: str | None
    client_tag: str
    status: str
    version: int


@dataclass(frozen=True, slots=True)
class CrossSymbolAllocationSnapshot:
    id: int
    aggregate_group_id: int
    leg_id: int
    batch_id: int
    planned_quantity: str
    applied_quantity: str


@dataclass(frozen=True, slots=True)
class QuantityLockSnapshot:
    id: int
    aggregate_group_id: int
    cycle_id: int
    role: str
    contract: str
    side: str
    quantity: str
    consumed_quantity: str
    status: str
    version: int


@dataclass(frozen=True, slots=True)
class AggregateDependencySnapshot:
    id: int
    kind: str
    contracts: tuple[str, ...]
    version: int


@dataclass(frozen=True, slots=True)
class StateSnapshot:
    engine_generation: str
    strategy_group_id: int
    config_version: int
    state_version: int
    group_status: str
    cross_symbol_aggregate_enabled: bool
    desired_contracts: tuple[str, ...]
    replenishment_rules: tuple[StrategyRuleSnapshot, ...]
    take_profit_tiers: tuple[TakeProfitTierSnapshot, ...]
    symbols: tuple[StrategySymbolSnapshot, ...]
    contracts: tuple[ContractMetadataSnapshot, ...]
    runs: tuple[StrategyRunSnapshot, ...]
    cycles: tuple[SideCycleSnapshot, ...]
    run_trackers: tuple[RunTrackerSnapshot, ...]
    cycle_trackers: tuple[CycleTrackerSnapshot, ...]
    positions: tuple[PositionSnapshot, ...]
    virtual_batches: tuple[VirtualBatchSnapshot, ...]
    pending_order_locks: tuple[PendingOrderLockSnapshot, ...]
    same_symbol_aggregate_groups: tuple[SameSymbolAggregateSnapshot, ...]
    same_symbol_allocations: tuple[SameSymbolAllocationSnapshot, ...]
    target_selections: tuple[TargetSelectionSnapshot, ...]
    cross_symbol_aggregate_groups: tuple[CrossSymbolAggregateSnapshot, ...]
    cross_symbol_legs: tuple[CrossSymbolLegSnapshot, ...]
    cross_symbol_allocations: tuple[CrossSymbolAllocationSnapshot, ...]
    quantity_locks: tuple[QuantityLockSnapshot, ...]
    aggregate_dependencies: tuple[AggregateDependencySnapshot, ...]

    def __post_init__(self) -> None:
        _validate_state_snapshot_payload(self.to_payload())

    def to_payload(self) -> dict[str, object]:
        return _snapshot_to_wire(self)

    def decimal_values(self) -> tuple[str, ...]:
        values: list[str] = []
        _collect_snapshot_decimals(self.to_payload(), values)
        return tuple(values)


@dataclass(frozen=True, slots=True)
class ClientFrame:
    header: FrameHeader
    message_type: str
    payload: Mapping[str, object] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class EngineFrame:
    header: FrameHeader
    message_type: str
    payload: Mapping[str, object] = field(default_factory=dict)
    order_candidate: OrderCandidate | None = None
    resnapshot_request: ResnapshotRequest | None = None
    candidate_prepared_accepted: CandidatePreparedAccepted | None = None
    fill_accepted: FillAccepted | None = None

    @property
    def candidate_id(self) -> str:
        if self.order_candidate is None:
            raise ValueError("engine frame is not an order candidate")
        return self.order_candidate.candidate_id


@dataclass(slots=True)
class FrameTracker:
    """Per-socket monotonic version/sequence guard; decoding remains stateless."""

    _seen: dict[str, int] = field(default_factory=dict)

    def observe(self, message: ClientFrame | EngineFrame) -> None:
        self.observe_payload(_frame_to_wire(message))

    def observe_payload(self, wire: Mapping[str, object]) -> None:
        updates = (
            _snapshot_version_values(wire)
            if wire.get("type") == "state_snapshot"
            else _version_values(wire)
        )
        for path, value in updates:
            previous = self._seen.get(path)
            if previous is not None and value < previous:
                raise ValueError("non-monotonic protocol version")
        for path, value in updates:
            self._seen[path] = value


def order_candidate(header: FrameHeader, candidate: OrderCandidate) -> EngineFrame:
    return EngineFrame(
        header=header,
        message_type="order_candidate",
        order_candidate=candidate,
    )


def candidate_prepared(
    header: FrameHeader, prepared: CandidatePrepared
) -> ClientFrame:
    payload = _mapping(_snapshot_to_wire(prepared))
    _validate_candidate_prepared_payload(payload)
    return ClientFrame(
        header=header,
        message_type="candidate_prepared",
        payload=payload,
    )


def candidate_prepared_accepted(
    header: FrameHeader, accepted: CandidatePreparedAccepted
) -> EngineFrame:
    payload = _mapping(_snapshot_to_wire(accepted))
    validated = _decode_candidate_prepared_accepted(payload)
    return EngineFrame(
        header=header,
        message_type="candidate_prepared_accepted",
        payload=payload,
        candidate_prepared_accepted=validated,
    )


def fill_accepted(
    header: FrameHeader, accepted: FillAccepted
) -> EngineFrame:
    payload = _mapping(_snapshot_to_wire(accepted))
    validated = _decode_fill_accepted(payload)
    return EngineFrame(
        header=header,
        message_type="fill_accepted",
        payload=payload,
        fill_accepted=validated,
    )


def resnapshot_required(
    header: FrameHeader, request: ResnapshotRequest
) -> EngineFrame:
    payload = _mapping(_snapshot_to_wire(request))
    validated = _decode_resnapshot_request(payload)
    if (
        header.engine_generation != validated.engine_generation
        or header.strategy_group_id != validated.strategy_group_id
    ):
        raise ValueError("resnapshot request frame identity conflicts")
    return EngineFrame(
        header=header,
        message_type="resnapshot_required",
        payload=payload,
        resnapshot_request=validated,
    )


def recovery_required(
    header: FrameHeader, required: RecoveryRequired
) -> ClientFrame:
    payload = _mapping(_snapshot_to_wire(required))
    validated = _decode_recovery_required(payload)
    if (
        header.engine_generation != validated.engine_generation
        or header.strategy_group_id != validated.strategy_group_id
    ):
        raise ValueError("recovery required frame identity conflicts")
    return ClientFrame(
        header=header,
        message_type="recovery_required",
        payload=payload,
    )


def state_snapshot_frame(header: FrameHeader, snapshot: StateSnapshot) -> ClientFrame:
    if not isinstance(snapshot, StateSnapshot):
        raise ValueError("state snapshot is invalid")
    if (
        header.engine_generation != snapshot.engine_generation
        or header.strategy_group_id != snapshot.strategy_group_id
    ):
        raise ValueError("state snapshot frame identity conflicts")
    return ClientFrame(
        header=header,
        message_type="state_snapshot",
        payload=snapshot.to_payload(),
    )


def canonical_decimal_text(value: Decimal | str) -> str:
    """Return exact Fixed18 protocol text, rejecting lossy or non-finite values."""

    if isinstance(value, str):
        canonical = _decimal(value)
        if canonical != value:
            raise ValueError("decimal is not canonical Fixed18 text")
        _validate_fixed18_range(canonical)
        return canonical
    if not isinstance(value, Decimal) or not value.is_finite():
        raise ValueError("decimal value is invalid")
    if value.as_tuple().exponent < -18:
        raise ValueError("decimal exceeds Fixed18 precision")
    try:
        with localcontext() as context:
            context.prec = max(80, len(value.as_tuple().digits) + 20)
            canonical = format(
                value.quantize(Decimal("0.000000000000000001")), "f"
            )
    except InvalidOperation as error:
        raise ValueError("decimal cannot be represented as Fixed18") from error
    _decimal(canonical)
    _validate_fixed18_range(canonical)
    return canonical


def _validate_fixed18_range(value: str) -> None:
    parsed = Decimal(value)
    if parsed.is_zero() and value.startswith("-"):
        raise ValueError("decimal is not canonical Fixed18 text")
    scaled = int(parsed.scaleb(18))
    if not _MIN_FIXED18_SCALED <= scaled <= _MAX_FIXED18_SCALED:
        raise ValueError("decimal is outside the Fixed18 range")


def encode_frame(message: ClientFrame | EngineFrame) -> bytes:
    body = _canonical_json(_frame_to_wire(message))
    if len(body) > MAX_CONTROL_FRAME_BYTES:
        raise ValueError("control frame exceeds 1 MiB")
    return len(body).to_bytes(4, "big") + body


def decode_engine_frame(payload: bytes) -> EngineFrame:
    wire = _decode_wire(payload, allowed_types=_ENGINE_TYPES)
    header = _decode_header(wire)
    message_type = wire["type"]
    raw_payload = _mapping(wire.get("payload"))
    if message_type == "order_candidate":
        candidate = _decode_order_candidate(raw_payload)
        return EngineFrame(header, message_type, order_candidate=candidate)
    if message_type == "resnapshot_required":
        request = _decode_resnapshot_request(raw_payload)
        if (
            request.engine_generation != header.engine_generation
            or request.strategy_group_id != header.strategy_group_id
        ):
            raise ValueError("resnapshot request frame identity conflicts")
        return EngineFrame(
            header,
            message_type,
            payload=raw_payload,
            resnapshot_request=request,
        )
    if message_type == "candidate_prepared_accepted":
        accepted = _decode_candidate_prepared_accepted(raw_payload)
        return EngineFrame(
            header,
            message_type,
            payload=raw_payload,
            candidate_prepared_accepted=accepted,
        )
    if message_type == "fill_accepted":
        accepted = _decode_fill_accepted(raw_payload)
        return EngineFrame(
            header,
            message_type,
            payload=raw_payload,
            fill_accepted=accepted,
        )
    return EngineFrame(header, message_type, payload=raw_payload)


def decode_client_frame(payload: bytes) -> ClientFrame:
    wire = _decode_wire(payload, allowed_types=_CLIENT_TYPES)
    return ClientFrame(_decode_header(wire), wire["type"], _mapping(wire.get("payload")))


def _frame_to_wire(message: ClientFrame | EngineFrame) -> dict[str, object]:
    header = message.header
    wire: dict[str, object] = {
        "protocol_version": header.protocol_version,
        "engine_generation": header.engine_generation,
        "strategy_group_id": header.strategy_group_id,
        "message_id": header.message_id,
        "sent_at": header.sent_at,
        "type": message.message_type,
    }
    if isinstance(message, EngineFrame) and message.message_type == "order_candidate":
        if message.order_candidate is None:
            raise ValueError("order_candidate frame requires a candidate")
        wire["payload"] = _candidate_to_wire(
            _decode_order_candidate(_candidate_to_wire(message.order_candidate))
        )
    elif isinstance(message, EngineFrame) and message.message_type == "resnapshot_required":
        if message.resnapshot_request is None:
            raise ValueError("resnapshot_required frame requires a typed request")
        payload = _mapping(_snapshot_to_wire(message.resnapshot_request))
        request = _decode_resnapshot_request(payload)
        if (
            request.engine_generation != header.engine_generation
            or request.strategy_group_id != header.strategy_group_id
        ):
            raise ValueError("resnapshot request frame identity conflicts")
        wire["payload"] = payload
    elif (
        isinstance(message, EngineFrame)
        and message.message_type == "candidate_prepared_accepted"
    ):
        if message.candidate_prepared_accepted is None:
            raise ValueError("candidate prepared accepted frame requires a typed payload")
        payload = _mapping(_snapshot_to_wire(message.candidate_prepared_accepted))
        _decode_candidate_prepared_accepted(payload)
        wire["payload"] = payload
    elif (
        isinstance(message, EngineFrame)
        and message.message_type == "fill_accepted"
    ):
        if message.fill_accepted is None:
            raise ValueError("fill accepted frame requires a typed payload")
        payload = _mapping(_snapshot_to_wire(message.fill_accepted))
        _decode_fill_accepted(payload)
        wire["payload"] = payload
    else:
        wire["payload"] = dict(message.payload)
    if message.message_type == "state_snapshot":
        payload = _mapping(wire["payload"])
        _validate_state_snapshot_payload(payload)
        if (
            payload["engine_generation"] != header.engine_generation
            or payload["strategy_group_id"] != header.strategy_group_id
        ):
            raise ValueError("state snapshot frame identity conflicts")
    _validate_wire(wire, _ENGINE_TYPES | _CLIENT_TYPES)
    return wire


def _candidate_to_wire(candidate: OrderCandidate) -> dict[str, object]:
    return {
        "candidate_id": candidate.candidate_id,
        "trigger_identity": candidate.trigger_identity,
        "purpose": candidate.purpose,
        "contract": candidate.contract,
        "side": candidate.side,
        "quantity": candidate.quantity,
        "reduce_only": candidate.reduce_only,
        "layer_no": candidate.layer_no,
        "quote_sequence": candidate.quote_sequence,
        "quote_received_at": candidate.quote_received_at,
        "config_version": candidate.config_version,
        "position_version": candidate.position_version,
        "aggregate_group_version": candidate.aggregate_group_version,
        "aggregate_plan": (
            None
            if candidate.aggregate_plan is None
            else _aggregate_preparation_plan_to_wire(candidate.aggregate_plan)
        ),
        "cancel_managed_order_id": candidate.cancel_managed_order_id,
        "calculation_evidence": _evidence_to_wire(candidate.calculation_evidence),
    }


def _aggregate_preparation_plan_to_wire(
    plan: AggregatePreparationPlan,
) -> dict[str, object]:
    return {
        "kind": plan.kind,
        "aggregate_group_id": plan.aggregate_group_id,
        "role": plan.role,
        "cycle_id": plan.cycle_id,
        "side": plan.side,
        "leg_id": plan.leg_id,
        "allocations": [
            {
                "allocation_id": item.allocation_id,
                "installed_at_candidate": item.installed_at_candidate,
                "batch_id": item.batch_id,
                "planned_quantity": item.planned_quantity,
                "applied_quantity": item.applied_quantity,
            }
            for item in plan.allocations
        ],
    }


def _validate_candidate_prepared_payload(payload: Mapping[str, object]) -> None:
    if set(payload) != {item.name for item in fields(CandidatePrepared)}:
        raise ValueError("candidate prepared schema is invalid")
    candidate_id = _identifier(payload.get("candidate_id"))
    trigger_identity = _identifier(payload.get("trigger_identity"))
    intent_id = _identifier(payload.get("intent_id"))
    expected_binding = {
        item.name for item in fields(PreparedAggregateAllocationBinding)
    }
    allocation_ids: set[int] = set()
    batches: set[int] = set()
    for raw in _list(payload.get("aggregate_allocations")):
        binding = _mapping(raw)
        if set(binding) != expected_binding:
            raise ValueError("prepared aggregate allocation schema is invalid")
        allocation_id = _positive_int(binding.get("allocation_id"))
        _positive_int(binding.get("aggregate_group_id"))
        batch_id = _positive_int(binding.get("batch_id"))
        kind = binding.get("kind")
        role = binding.get("role")
        valid_role = (
            kind == "same_symbol" and role in {"initiator", "opposite"}
        ) or (kind == "cross_symbol" and role in {"source", "target"})
        if (
            _identifier(binding.get("candidate_id")) != candidate_id
            or _identifier(binding.get("trigger_identity")) != trigger_identity
            or _identifier(binding.get("intent_id")) != intent_id
            or not valid_role
            or allocation_id in allocation_ids
            or batch_id in batches
        ):
            raise ValueError("prepared aggregate allocation identity is invalid")
        allocation_ids.add(allocation_id)
        batches.add(batch_id)


def _decode_prepared_allocation_bindings(
    payload: Mapping[str, object],
) -> tuple[PreparedAggregateAllocationBinding, ...]:
    _validate_candidate_prepared_payload(payload)
    return tuple(
        PreparedAggregateAllocationBinding(
            allocation_id=_positive_int(binding.get("allocation_id")),
            kind=binding["kind"],
            aggregate_group_id=_positive_int(binding.get("aggregate_group_id")),
            candidate_id=_identifier(binding.get("candidate_id")),
            trigger_identity=_identifier(binding.get("trigger_identity")),
            role=binding["role"],
            batch_id=_positive_int(binding.get("batch_id")),
            intent_id=_identifier(binding.get("intent_id")),
        )
        for binding in (_mapping(raw) for raw in _list(payload.get("aggregate_allocations")))
    )


def _decode_candidate_prepared_accepted(
    payload: Mapping[str, object],
) -> CandidatePreparedAccepted:
    expected = {item.name for item in fields(CandidatePreparedAccepted)}
    if set(payload) != expected:
        raise ValueError("candidate prepared accepted schema is invalid")
    request_message_id = _uuid(payload.get("request_message_id"))
    prepared_payload = {
        "candidate_id": payload.get("candidate_id"),
        "trigger_identity": payload.get("trigger_identity"),
        "intent_id": payload.get("intent_id"),
        "aggregate_allocations": payload.get("aggregate_allocations"),
    }
    bindings = _decode_prepared_allocation_bindings(prepared_payload)
    return CandidatePreparedAccepted(
        request_message_id=request_message_id,
        candidate_id=_identifier(payload.get("candidate_id")),
        trigger_identity=_identifier(payload.get("trigger_identity")),
        intent_id=_identifier(payload.get("intent_id")),
        aggregate_allocations=bindings,
    )


def _decode_fill_accepted(
    payload: Mapping[str, object],
) -> FillAccepted:
    expected = {item.name for item in fields(FillAccepted)}
    if set(payload) != expected:
        raise ValueError("fill accepted schema is invalid")
    return FillAccepted(
        request_message_id=_uuid(payload.get("request_message_id")),
        candidate_id=_identifier(payload.get("candidate_id")),
        intent_id=_identifier(payload.get("intent_id")),
        outcome_identity=_identifier(payload.get("outcome_identity")),
        post_position_version=_positive_int(
            payload.get("post_position_version")
        ),
        post_state_version=_positive_int(payload.get("post_state_version")),
    )


def _evidence_to_wire(evidence: CalculationEvidence) -> dict[str, object]:
    values: dict[str, object] = {
        "trigger_price": evidence.trigger_price,
        "bid": evidence.bid,
        "ask": evidence.ask,
    }
    for key, value in (
        ("interval_peak", evidence.interval_peak),
        ("callback_price", evidence.callback_price),
        ("actual_layer", evidence.actual_layer),
        ("share", evidence.share),
        ("source_value", evidence.source_value),
        ("target_reference_price", evidence.target_reference_price),
        ("quantity_before_rounding", evidence.quantity_before_rounding),
        ("quantity_after_rounding", evidence.quantity_after_rounding),
    ):
        if value is not None:
            values[key] = value
    values["batch_ids"] = list(evidence.batch_ids)
    return values


def _decode_wire(payload: bytes, *, allowed_types: frozenset[str]) -> dict[str, object]:
    if len(payload) > MAX_CONTROL_FRAME_BYTES:
        raise ValueError("control frame exceeds 1 MiB")
    if payload[-1:].isspace():
        raise ValueError("trailing protocol bytes")
    try:
        parsed = json.loads(payload.decode("utf-8"), object_pairs_hook=_no_duplicate_object, parse_constant=_reject_constant)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as error:
        raise ValueError("invalid protocol JSON") from error
    wire = _mapping(parsed)
    _validate_wire(wire, allowed_types)
    return wire


def _no_duplicate_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    value: dict[str, object] = {}
    for key, item in pairs:
        if key in value:
            raise ValueError("duplicate JSON object key")
        value[key] = item
    return value


def _reject_constant(_: str) -> object:
    raise ValueError("non-finite JSON number")


def _validate_wire(wire: Mapping[str, object], allowed_types: frozenset[str]) -> None:
    _decode_header(wire)
    message_type = wire.get("type")
    if message_type not in allowed_types or not isinstance(wire.get("payload"), dict):
        raise ValueError("invalid protocol frame")
    if message_type == "state_snapshot":
        _validate_state_snapshot_payload(_mapping(wire.get("payload")))
        if (
            wire["payload"].get("engine_generation")
            != wire.get("engine_generation")
            or wire["payload"].get("strategy_group_id")
            != wire.get("strategy_group_id")
        ):
            raise ValueError("state snapshot frame identity conflicts")
    elif message_type == "candidate_prepared":
        _validate_candidate_prepared_payload(_mapping(wire.get("payload")))
    elif message_type == "candidate_prepared_accepted":
        _decode_candidate_prepared_accepted(_mapping(wire.get("payload")))
    elif message_type == "fill_accepted":
        _decode_fill_accepted(_mapping(wire.get("payload")))
    elif message_type == "recovery_required":
        required = _decode_recovery_required(_mapping(wire.get("payload")))
        if (
            required.engine_generation != wire.get("engine_generation")
            or required.strategy_group_id != wire.get("strategy_group_id")
        ):
            raise ValueError("recovery required frame identity conflicts")
    _validate_versions(wire)


def _decode_header(wire: Mapping[str, object]) -> FrameHeader:
    header = FrameHeader(
        protocol_version=_positive_int(wire.get("protocol_version")),
        engine_generation=_identifier(wire.get("engine_generation")),
        strategy_group_id=_positive_int(wire.get("strategy_group_id")),
        message_id=_uuid(wire.get("message_id")),
        sent_at=_positive_int(wire.get("sent_at")),
    )
    if header.protocol_version != PROTOCOL_VERSION:
        raise ValueError("unsupported protocol version")
    return header


def _decode_order_candidate(payload: Mapping[str, object]) -> OrderCandidate:
    expected = {
        "candidate_id",
        "trigger_identity",
        "purpose",
        "contract",
        "side",
        "quantity",
        "reduce_only",
        "layer_no",
        "quote_sequence",
        "quote_received_at",
        "config_version",
        "position_version",
        "aggregate_group_version",
        "aggregate_plan",
        "cancel_managed_order_id",
        "calculation_evidence",
    }
    if set(payload) != expected:
        raise ValueError("order candidate schema is invalid")
    evidence_payload = _mapping(payload.get("calculation_evidence"))
    evidence = CalculationEvidence(
        trigger_price=_decimal(evidence_payload.get("trigger_price")),
        bid=_decimal(evidence_payload.get("bid")),
        ask=_decimal(evidence_payload.get("ask")),
        interval_peak=_optional_decimal(evidence_payload.get("interval_peak")),
        callback_price=_optional_decimal(evidence_payload.get("callback_price")),
        actual_layer=_optional_positive_int(evidence_payload.get("actual_layer")),
        share=_optional_decimal(evidence_payload.get("share")),
        source_value=_optional_decimal(evidence_payload.get("source_value")),
        target_reference_price=_optional_decimal(evidence_payload.get("target_reference_price")),
        quantity_before_rounding=_optional_decimal(evidence_payload.get("quantity_before_rounding")),
        quantity_after_rounding=_optional_decimal(evidence_payload.get("quantity_after_rounding")),
        batch_ids=tuple(_identifier(value) for value in _list(evidence_payload.get("batch_ids"))),
    )
    side = payload.get("side")
    if side not in {"buy", "sell"}:
        raise ValueError("invalid order candidate side")
    if type(payload.get("reduce_only")) is not bool:
        raise ValueError("invalid reduce_only")
    if not _CONTRACT_RE.fullmatch(_text(payload.get("contract"))):
        raise ValueError("invalid contract")
    aggregate_plan = _decode_aggregate_preparation_plan(payload.get("aggregate_plan"))
    cancel_managed_order_id = (
        None
        if payload.get("cancel_managed_order_id") is None
        else _positive_int(payload.get("cancel_managed_order_id"))
    )
    purpose = _identifier(payload.get("purpose"))
    if (purpose == "base_refill_cancel") is not (
        cancel_managed_order_id is not None
    ):
        raise ValueError("order cancellation identity conflicts")
    if aggregate_plan is not None and not {
        str(item.batch_id) for item in aggregate_plan.allocations
    }.issubset(set(evidence.batch_ids)):
        # Calculation evidence names the complete conflict scope shared by both
        # legs; the frozen preparation plan intentionally contains this leg only.
        raise ValueError("aggregate plan batch evidence conflicts")
    return OrderCandidate(
        candidate_id=_identifier(payload.get("candidate_id")),
        trigger_identity=_identifier(payload.get("trigger_identity")),
        purpose=purpose,
        contract=_text(payload.get("contract")),
        side=side,
        quantity=_decimal(payload.get("quantity")),
        reduce_only=payload["reduce_only"],
        layer_no=_positive_int(payload.get("layer_no")),
        quote_sequence=_positive_int(payload.get("quote_sequence")),
        quote_received_at=_positive_int(payload.get("quote_received_at")),
        config_version=_positive_int(payload.get("config_version")),
        position_version=_positive_int(payload.get("position_version")),
        aggregate_group_version=_positive_int(payload.get("aggregate_group_version")),
        calculation_evidence=evidence,
        aggregate_plan=aggregate_plan,
        cancel_managed_order_id=cancel_managed_order_id,
    )


def _decode_aggregate_preparation_plan(
    value: object,
) -> AggregatePreparationPlan | None:
    if value is None:
        return None
    payload = _mapping(value)
    expected = {
        "kind",
        "aggregate_group_id",
        "role",
        "cycle_id",
        "side",
        "leg_id",
        "allocations",
    }
    if set(payload) != expected:
        raise ValueError("aggregate preparation plan schema is invalid")
    kind = payload.get("kind")
    role = payload.get("role")
    side = payload.get("side")
    leg_id = payload.get("leg_id")
    if (
        (kind == "same_symbol" and role in {"initiator", "opposite"} and leg_id is None)
        or (
            kind == "cross_symbol"
            and role in {"source", "target"}
            and _positive_int(leg_id) > 0
        )
    ) is not True or side not in {"long", "short"}:
        raise ValueError("aggregate preparation plan identity is invalid")
    rows = _list(payload.get("allocations"))
    if not rows:
        raise ValueError("aggregate preparation plan allocations are empty")
    allocations: list[AggregateAllocationDemand] = []
    allocation_ids: set[int] = set()
    batch_ids: set[int] = set()
    for raw in rows:
        item = _mapping(raw)
        if set(item) != {
            "allocation_id",
            "installed_at_candidate",
            "batch_id",
            "planned_quantity",
            "applied_quantity",
        }:
            raise ValueError("aggregate allocation demand schema is invalid")
        installed = item.get("installed_at_candidate")
        if type(installed) is not bool:
            raise ValueError("aggregate allocation installed marker is invalid")
        allocation_id = (
            None
            if item.get("allocation_id") is None
            else _positive_int(item.get("allocation_id"))
        )
        batch_id = _positive_int(item.get("batch_id"))
        planned = _decimal(item.get("planned_quantity"))
        applied = _decimal(item.get("applied_quantity"))
        if (
            installed is not (allocation_id is not None)
            or (allocation_id is not None and allocation_id in allocation_ids)
            or batch_id in batch_ids
            or Decimal(planned) <= 0
            or Decimal(applied) < 0
            or Decimal(applied) > Decimal(planned)
        ):
            raise ValueError("aggregate allocation demand is invalid")
        if allocation_id is not None:
            allocation_ids.add(allocation_id)
        batch_ids.add(batch_id)
        allocations.append(
            AggregateAllocationDemand(
                allocation_id=allocation_id,
                installed_at_candidate=installed,
                batch_id=batch_id,
                planned_quantity=planned,
                applied_quantity=applied,
            )
        )
    return AggregatePreparationPlan(
        kind=kind,
        aggregate_group_id=_positive_int(payload.get("aggregate_group_id")),
        role=role,
        cycle_id=_positive_int(payload.get("cycle_id")),
        side=side,
        leg_id=leg_id,
        allocations=tuple(allocations),
    )


def _decode_resnapshot_request(payload: Mapping[str, object]) -> ResnapshotRequest:
    expected = {item.name for item in fields(ResnapshotRequest)}
    if set(payload) != expected:
        raise ValueError("resnapshot request schema is invalid")
    reason = _text(payload.get("reason"))
    if reason not in {
        "receive_sequence_out_of_order",
        "unknown_contract",
        "invalid_bbo",
        "public_ws_reconnect",
        "domain_fault",
        "invalid_snapshot",
        "version_gap",
        "candidate_conflict",
        "private_event_recovery",
        "aggregate_recovery",
        "cross_symbol_transition",
    }:
        raise ValueError("resnapshot request reason is invalid")
    aggregate_payload = payload.get("aggregate")
    aggregate = None
    if aggregate_payload is not None:
        value = _mapping(aggregate_payload)
        if set(value) != {item.name for item in fields(AggregateRootExpectation)}:
            raise ValueError("aggregate root expectation schema is invalid")
        kind = value.get("kind")
        if kind not in {"same_symbol", "cross_symbol"}:
            raise ValueError("aggregate root kind is invalid")
        aggregate = AggregateRootExpectation(
            kind=kind,
            id=_positive_int(value.get("id")),
            version=_positive_int(value.get("version")),
            status=_identifier(value.get("status")),
        )
    transition_payload = payload.get("transition")
    transition = (
        None
        if transition_payload is None
        else _decode_cross_symbol_transition(_mapping(transition_payload))
    )
    if reason == "cross_symbol_transition":
        if aggregate is None or aggregate.kind != "cross_symbol" or transition is None:
            raise ValueError("cross-symbol transition request is incomplete")
    elif reason == "aggregate_recovery":
        if aggregate is None or transition is not None:
            raise ValueError("aggregate recovery request is invalid")
    elif aggregate is not None or transition is not None:
        raise ValueError("fault resnapshot request has unexpected transition state")
    return ResnapshotRequest(
        request_id=_identifier(payload.get("request_id")),
        reason=reason,
        engine_generation=_identifier(payload.get("engine_generation")),
        strategy_group_id=_positive_int(payload.get("strategy_group_id")),
        expected_config_version=_positive_int(payload.get("expected_config_version")),
        expected_state_version=_positive_int(payload.get("expected_state_version")),
        aggregate=aggregate,
        transition=transition,
    )


def _decode_recovery_required(payload: Mapping[str, object]) -> RecoveryRequired:
    expected = {item.name for item in fields(RecoveryRequired)}
    if set(payload) != expected:
        raise ValueError("recovery required schema is invalid")
    reason = _text(payload.get("reason"))
    if reason != "private_event_recovery":
        raise ValueError("recovery required reason is invalid")
    return RecoveryRequired(
        request_id=_identifier(payload.get("request_id")),
        reason=reason,
        engine_generation=_identifier(payload.get("engine_generation")),
        strategy_group_id=_positive_int(payload.get("strategy_group_id")),
        expected_config_version=_positive_int(
            payload.get("expected_config_version")
        ),
        expected_state_version=_positive_int(
            payload.get("expected_state_version")
        ),
    )


def _decode_cross_symbol_transition(
    payload: Mapping[str, object],
) -> CrossSymbolTransitionRequest:
    expected = {item.name for item in fields(CrossSymbolTransitionRequest)}
    if set(payload) != expected:
        raise ValueError("cross-symbol transition schema is invalid")
    positions = tuple(
        PositionVersionExpectation(
            position_id=_positive_int(_mapping(item).get("position_id")),
            position_version=_positive_int(_mapping(item).get("position_version")),
        )
        for item in _list(payload.get("expected_position_versions"))
    )
    if not positions or [item.position_id for item in positions] != sorted(
        {item.position_id for item in positions}
    ):
        raise ValueError("expected position versions are not ordered and unique")
    source_payload = _mapping(payload.get("source"))
    if set(source_payload) != {item.name for item in fields(TransitionSourceIdentity)}:
        raise ValueError("transition source schema is invalid")
    source_side = source_payload.get("side")
    if source_side not in {"long", "short"}:
        raise ValueError("transition source side is invalid")
    source_contract = _text(source_payload.get("contract"))
    if _CONTRACT_RE.fullmatch(source_contract) is None:
        raise ValueError("transition source contract is invalid")
    source = TransitionSourceIdentity(
        symbol_id=_positive_int(source_payload.get("symbol_id")),
        run_id=_positive_int(source_payload.get("run_id")),
        cycle_id=_positive_int(source_payload.get("cycle_id")),
        batch_id=_positive_int(source_payload.get("batch_id")),
        contract=source_contract,
        side=source_side,
    )
    old_target = _decode_transition_target(_mapping(payload.get("old_target")))
    proposed_target = _decode_transition_target(
        _mapping(payload.get("proposed_target"))
    )
    digest = _text(payload.get("candidate_digest"))
    if re.fullmatch(r"[0-9a-f]{64}", digest) is None:
        raise ValueError("transition digest is invalid")
    selection_seed = payload.get("selection_seed")
    if type(selection_seed) is not int or not 0 <= selection_seed <= 2_147_483_647:
        raise ValueError("transition selection seed is invalid")
    candidate_material = _text(payload.get("candidate_material"))
    identities = _candidate_material_identities(candidate_material)
    if (
        hashlib.sha256(candidate_material.encode("ascii")).hexdigest() != digest
        or selection_seed >= len(identities)
        or identities[selection_seed]
        != (proposed_target.contract, proposed_target.side)
    ):
        raise ValueError("transition candidate material is inconsistent")
    real_loss_layers = _positive_int(payload.get("real_loss_layers"))
    if real_loss_layers > 31:
        raise ValueError("transition loss layer is invalid")
    fallback_mode = payload.get("fallback_mode")
    if fallback_mode not in {"cross_symbol", "same_symbol"}:
        raise ValueError("transition fallback mode is invalid")
    return CrossSymbolTransitionRequest(
        expected_selection_version=_positive_int(
            payload.get("expected_selection_version")
        ),
        expected_target_reference_version=_positive_int(
            payload.get("expected_target_reference_version")
        ),
        expected_position_versions=positions,
        source=source,
        old_target=old_target,
        proposed_target=proposed_target,
        proposed_target_reference_version=_positive_int(
            payload.get("proposed_target_reference_version")
        ),
        candidate_digest=digest,
        selection_seed=selection_seed,
        candidate_material=candidate_material,
        real_loss_layers=real_loss_layers,
        selection_share=_positive_fixed18(payload.get("selection_share")),
        source_quantity=_positive_fixed18(payload.get("source_quantity")),
        source_contract_multiplier=_positive_fixed18(
            payload.get("source_contract_multiplier")
        ),
        source_entry_price=_positive_fixed18(payload.get("source_entry_price")),
        source_notional_usdt=_positive_fixed18(payload.get("source_notional_usdt")),
        target_reference_quantity=_positive_fixed18(
            payload.get("target_reference_quantity")
        ),
        target_reference_price=_positive_fixed18(
            payload.get("target_reference_price")
        ),
        target_contract_multiplier=_positive_fixed18(
            payload.get("target_contract_multiplier")
        ),
        raw_target_quantity=_positive_fixed18(payload.get("raw_target_quantity")),
        target_quantity=_positive_fixed18(payload.get("target_quantity")),
        quote_sequence=_positive_int(payload.get("quote_sequence")),
        quote_received_at=_positive_int(payload.get("quote_received_at")),
        fallback_mode=fallback_mode,
    )


def _decode_transition_target(
    payload: Mapping[str, object],
) -> TransitionTargetIdentity:
    if set(payload) != {item.name for item in fields(TransitionTargetIdentity)}:
        raise ValueError("transition target schema is invalid")
    side = payload.get("side")
    if side not in {"long", "short"}:
        raise ValueError("transition target side is invalid")
    contract = _text(payload.get("contract"))
    if _CONTRACT_RE.fullmatch(contract) is None:
        raise ValueError("transition target contract is invalid")
    return TransitionTargetIdentity(
        symbol_id=_positive_int(payload.get("symbol_id")),
        cycle_id=_positive_int(payload.get("cycle_id")),
        contract=contract,
        side=side,
    )


def _canonical_json(value: Mapping[str, object]) -> bytes:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=True).encode("utf-8")


def _validate_versions(value: object) -> None:
    for _, _ in _version_values(value):
        pass


def _version_values(value: object, path: str = "") -> list[tuple[str, int]]:
    result: list[tuple[str, int]] = []
    if isinstance(value, dict):
        for key, item in value.items():
            optional_health_sequence = key == "last_evaluated_sequence" and item is None
            if (
                key.endswith("_version") or key.endswith("_sequence")
            ) and not optional_health_sequence and _optional_positive_int(item) is None:
                raise ValueError("non-monotonic protocol version")
            if (key.endswith("_version") or key.endswith("_sequence")) and not optional_health_sequence:
                result.append((f"{path}.{key}", _positive_int(item)))
            result.extend(_version_values(item, f"{path}.{key}"))
    elif isinstance(value, list):
        for index, item in enumerate(value):
            result.extend(_version_values(item, f"{path}[{index}]"))
    return result


def _snapshot_version_values(
    value: object, path: str = ""
) -> list[tuple[str, int]]:
    """Collect snapshot versions at paths stable across collection mutations."""

    result: list[tuple[str, int]] = []
    if isinstance(value, dict):
        for key, item in value.items():
            item_path = f"{path}.{key}"
            if key == "version" or key.endswith("_version") or key.endswith("_sequence"):
                result.append((item_path, _positive_int(item)))
            result.extend(_snapshot_version_values(item, item_path))
    elif isinstance(value, list):
        records = [item for item in value if isinstance(item, dict)]
        identity_keyed = bool(records) and len(records) == len(value) and all(
            "id" in item for item in records
        )
        for index, item in enumerate(value):
            if identity_keyed:
                record = _mapping(item)
                record_id = _positive_int(record.get("id"))
                if path.endswith(".aggregate_dependencies"):
                    identity = f"kind={_identifier(record.get('kind'))},id={record_id}"
                else:
                    identity = f"id={record_id}"
                item_path = f"{path}[{identity}]"
            else:
                item_path = f"{path}[{index}]"
            result.extend(_snapshot_version_values(item, item_path))
    return result


def _mapping(value: object) -> dict[str, object]:
    if not isinstance(value, dict):
        raise ValueError("expected JSON object")
    return value


def _list(value: object) -> list[object]:
    if not isinstance(value, list):
        raise ValueError("expected JSON array")
    return value


def _text(value: object) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError("expected non-empty text")
    return value


def _identifier(value: object) -> str:
    text = _text(value)
    if _IDENTIFIER_RE.fullmatch(text) is None:
        raise ValueError("invalid identifier")
    return text


def _uuid(value: object) -> str:
    text = _text(value)
    if _UUID_RE.fullmatch(text) is None:
        raise ValueError("invalid UUID-like identifier")
    return text


def _positive_int(value: object) -> int:
    if type(value) is not int or not 0 < value <= _MAX_U64:
        raise ValueError("expected positive integer")
    return value


def _optional_positive_int(value: object) -> int | None:
    if value is None:
        return None
    return _positive_int(value)


def _decimal(value: object) -> str:
    if not isinstance(value, str):
        raise ValueError("decimal fields must be strings")
    try:
        parsed = Decimal(value)
    except (InvalidOperation, ValueError) as error:
        raise ValueError("invalid decimal") from error
    if not parsed.is_finite() or format(parsed, "f") != value or parsed.as_tuple().exponent < -18:
        raise ValueError("decimal is not canonical 18-place fixed point text")
    try:
        with localcontext() as context:
            context.prec = max(80, len(parsed.as_tuple().digits) + 20)
            return format(
                parsed.quantize(Decimal("0.000000000000000001")), "f"
            )
    except InvalidOperation as error:
        raise ValueError("decimal cannot be represented as Fixed18") from error


def _optional_decimal(value: object) -> str | None:
    if value is None:
        return None
    return _decimal(value)


def _positive_fixed18(value: object) -> str:
    canonical = _decimal(value)
    if Decimal(canonical) <= 0:
        raise ValueError("expected positive Fixed18 value")
    return canonical


_SNAPSHOT_RECORD_TYPES = {
    "replenishment_rules": StrategyRuleSnapshot,
    "take_profit_tiers": TakeProfitTierSnapshot,
    "symbols": StrategySymbolSnapshot,
    "contracts": ContractMetadataSnapshot,
    "runs": StrategyRunSnapshot,
    "cycles": SideCycleSnapshot,
    "run_trackers": RunTrackerSnapshot,
    "cycle_trackers": CycleTrackerSnapshot,
    "positions": PositionSnapshot,
    "virtual_batches": VirtualBatchSnapshot,
    "pending_order_locks": PendingOrderLockSnapshot,
    "same_symbol_aggregate_groups": SameSymbolAggregateSnapshot,
    "same_symbol_allocations": SameSymbolAllocationSnapshot,
    "target_selections": TargetSelectionSnapshot,
    "cross_symbol_aggregate_groups": CrossSymbolAggregateSnapshot,
    "cross_symbol_legs": CrossSymbolLegSnapshot,
    "cross_symbol_allocations": CrossSymbolAllocationSnapshot,
    "quantity_locks": QuantityLockSnapshot,
    "aggregate_dependencies": AggregateDependencySnapshot,
}
_SNAPSHOT_DECIMAL_FIELDS = frozenset(
    {
        "activation_profit_rate",
        "aggregate_quantity",
        "applied_quantity",
        "applied_quantity_after",
        "applied_quantity_before",
        "average_fill_price",
        "average_price",
        "average_price_after",
        "average_price_before",
        "base_exit_entitlement_carry",
        "base_margin_usdt",
        "callback_rate",
        "combined_projected_pnl_usdt",
        "consumed_quantity",
        "consumed_quantity_after",
        "consumed_quantity_before",
        "current_profit_rate",
        "extremum_price",
        "filled_quantity",
        "filled_quantity_after",
        "filled_quantity_before",
        "first_order_share",
        "gate_long_entry_price",
        "gate_long_size",
        "gate_short_entry_price",
        "gate_short_size",
        "initiator_quantity",
        "initiator_reference_price",
        "last_fill_price",
        "leverage",
        "leverage_max",
        "local_long_average_price",
        "local_long_size",
        "local_short_average_price",
        "local_short_size",
        "multiplier",
        "net_quantity",
        "opposite_reference_price",
        "opposite_reference_quantity",
        "original_quantity",
        "peak_drawdown_rate",
        "peak_profit_rate",
        "planned_quantity",
        "price_gap_rate",
        "price_step",
        "quantity",
        "quantity_max",
        "quantity_min",
        "quantity_multiple",
        "quantity_step",
        "raw_target_quantity",
        "remaining_quantity",
        "remaining_quantity_after",
        "remaining_quantity_before",
        "replenishment_target_price",
        "requested_quantity",
        "rolling_base_reference_average_price",
        "rolling_base_reference_quantity",
        "selection_share",
        "source_contract_multiplier",
        "source_entry_price",
        "source_notional_usdt",
        "source_projected_pnl_usdt",
        "source_quantity",
        "take_profit_target_price",
        "target_contract_multiplier",
        "target_projected_pnl_usdt",
        "target_quantity",
        "target_reference_price",
        "target_reference_quantity",
        "trigger_price",
        "trigger_profit_rate",
        "virtual_price",
        "position_size_after",
        "position_size_before",
        "actual_fill_quantity",
    }
)
_SNAPSHOT_FORBIDDEN_KEY_PARTS = (
    "api_key",
    "api_secret",
    "account_identity",
    "user_id",
    "session_cookie",
    "master_key",
    "payload_json",
    "source_namespace",
    "token_encrypted",
)
_SNAPSHOT_ENUM_FIELDS: dict[tuple[type[object], str], frozenset[str]] = {
    (StateSnapshot, "group_status"): frozenset(
        {"draft", "validated", "start_requested", "running", "paused", "error", "disabled"}
    ),
    (StrategySymbolSnapshot, "lifecycle_state"): frozenset(
        {
            "stopped",
            "start_requested",
            "running",
            "exit_only_requested",
            "exit_only",
            "close_requested",
            "isolated",
            "error",
        }
    ),
    (StrategySymbolSnapshot, "direction"): frozenset({"long", "short", "both"}),
    (StrategySymbolSnapshot, "cycle_mode"): frozenset({"single", "cycle"}),
    (ContractMetadataSnapshot, "status"): frozenset(
        {"trading", "delisting", "unknown"}
    ),
    (StrategyRunSnapshot, "status"): frozenset(
        {"starting", "running", "paused", "stopped", "reconciling", "error"}
    ),
    (StrategyRunSnapshot, "desired_state"): frozenset(
        {"running", "paused", "stopped"}
    ),
    (SideCycleSnapshot, "side"): frozenset({"long", "short"}),
    (SideCycleSnapshot, "status"): frozenset(
        {"opening", "running", "paused", "complete", "error"}
    ),
    (RunTrackerSnapshot, "command_kind"): frozenset(
        {"start", "pause", "stop", "emergency_close"}
    ),
    (RunTrackerSnapshot, "risk_action"): frozenset(
        {"normal", "warn", "stop_adds", "pause", "critical"}
    ),
    (RunTrackerSnapshot, "cross_first_order_aggregate_status"): frozenset(
        {"disabled", "enabled_waiting_cycle", "enabled", "draining"}
    ),
    (PendingIntentSnapshot, "kind"): frozenset(
        {
            "create_ordinary",
            "cancel_ordinary",
            "create_price_triggered",
            "cancel_price_triggered",
        }
    ),
    (PendingIntentSnapshot, "status"): frozenset(
        {"prepared", "dispatching", "submitted", "unknown"}
    ),
    (AggregateOrderOwnerSnapshot, "kind"): frozenset(
        {"same_symbol", "cross_symbol"}
    ),
    (AggregateOrderOwnerSnapshot, "leg"): frozenset(
        {"initiator", "opposite", "source", "target"}
    ),
    (AggregateFillTransitionProof, "kind"): frozenset(
        {"same_symbol", "cross_symbol"}
    ),
    (AggregateFillTransitionProof, "outcome"): frozenset({"active", "terminal"}),
    (AggregateFillTransitionProof, "leg"): frozenset(
        {"initiator", "opposite", "source", "target"}
    ),
    (AggregateBatchActivePostProof, "outcome"): frozenset({"active"}),
    (AggregateBatchConsumedPostProof, "outcome"): frozenset({"consumed"}),
    (PendingOrderLockSnapshot, "side"): frozenset({"long", "short"}),
    (PendingOrderLockSnapshot, "purpose"): frozenset(
        {
            "initial",
            "replenishment",
            "base_refill",
            "take_profit",
            "cross_take_profit",
            "emergency_close",
        }
    ),
    (PendingOrderLockSnapshot, "kind"): frozenset(
        {"ordinary", "price_triggered"}
    ),
    (PendingOrderLockSnapshot, "status"): frozenset(
        {"prepared", "submitted", "open", "partially_filled", "cancel_pending", "unknown"}
    ),
    (SameSymbolAggregateSnapshot, "initiator_side"): frozenset({"long", "short"}),
    (SameSymbolAggregateSnapshot, "status"): frozenset(
        {"planned", "prepared", "active", "draining"}
    ),
    (SameSymbolAllocationSnapshot, "leg"): frozenset({"initiator", "opposite"}),
    (TargetSelectionSnapshot, "side"): frozenset({"long", "short"}),
    (CrossSymbolAggregateSnapshot, "source_side"): frozenset({"long", "short"}),
    (CrossSymbolAggregateSnapshot, "target_side"): frozenset({"long", "short"}),
    (CrossSymbolAggregateSnapshot, "status"): frozenset(
        {"tracking", "prepared", "submitting", "draining"}
    ),
    (CrossSymbolLegSnapshot, "role"): frozenset({"source", "target"}),
    (CrossSymbolLegSnapshot, "side"): frozenset({"long", "short"}),
    (CrossSymbolLegSnapshot, "status"): frozenset(
        {
            "pending",
            "prepared",
            "submitted",
            "unknown",
            "partially_filled",
            "filled",
            "canceled",
            "error",
        }
    ),
    (QuantityLockSnapshot, "role"): frozenset({"source", "target"}),
    (QuantityLockSnapshot, "side"): frozenset({"long", "short"}),
    (QuantityLockSnapshot, "status"): frozenset({"active", "error"}),
    (AggregateDependencySnapshot, "kind"): frozenset(
        {"same_symbol", "cross_symbol"}
    ),
}
_SNAPSHOT_INT_RANGES: dict[tuple[type[object], str], tuple[int, int]] = {
    (StrategyRuleSnapshot, "layer_no"): (1, 30),
    (TakeProfitTierSnapshot, "tier_no"): (1, 4),
    (StrategySymbolSnapshot, "max_layers"): (1, 30),
    (StrategySymbolSnapshot, "risk_warning_layer"): (1, 30),
    (SideCycleSnapshot, "cycle_no"): (1, _MAX_U64),
    (SideCycleSnapshot, "next_layer"): (1, 31),
    (SideCycleSnapshot, "active_tier"): (1, 4),
    (RunTrackerSnapshot, "consecutive_rest_failures"): (0, 3),
    (CycleTrackerSnapshot, "active_tier_snapshot"): (1, 4),
    (VirtualBatchSnapshot, "sequence_no"): (1, _MAX_U64),
    (VirtualBatchSnapshot, "layer_no"): (0, 30),
    (PendingIntentSnapshot, "attempt_no"): (1, _MAX_U64),
    (PendingOrderLockSnapshot, "layer_no"): (0, 31),
    (SameSymbolAggregateSnapshot, "opposite_layer_count"): (1, 30),
    (SameSymbolAggregateSnapshot, "total_layer_count"): (1, 60),
    (SameSymbolAggregateSnapshot, "active_tier"): (1, 4),
    (TargetSelectionSnapshot, "max_loss_layers"): (1, 31),
    (TargetSelectionSnapshot, "target_active_layers"): (1, 31),
    (TargetSelectionSnapshot, "selection_seed"): (0, 2_147_483_647),
    (CrossSymbolAggregateSnapshot, "target_loss_layers"): (1, 31),
    (CrossSymbolAggregateSnapshot, "target_active_layers"): (1, 31),
    (CrossSymbolAggregateSnapshot, "active_tier"): (1, 4),
}
_SNAPSHOT_POSITIVE_DECIMAL_FIELDS = frozenset(
    {
        "activation_profit_rate",
        "aggregate_quantity",
        "average_fill_price",
        "average_price",
        "base_margin_usdt",
        "callback_rate",
        "first_order_share",
        "initiator_quantity",
        "initiator_reference_price",
        "last_fill_price",
        "leverage",
        "leverage_max",
        "local_long_average_price",
        "local_short_average_price",
        "multiplier",
        "net_quantity",
        "opposite_reference_price",
        "opposite_reference_quantity",
        "original_quantity",
        "peak_drawdown_rate",
        "planned_quantity",
        "price_gap_rate",
        "price_step",
        "quantity",
        "quantity_max",
        "quantity_min",
        "quantity_multiple",
        "quantity_step",
        "raw_target_quantity",
        "replenishment_target_price",
        "requested_quantity",
        "rolling_base_reference_average_price",
        "rolling_base_reference_quantity",
        "selection_share",
        "source_contract_multiplier",
        "source_entry_price",
        "source_notional_usdt",
        "source_quantity",
        "take_profit_target_price",
        "target_contract_multiplier",
        "target_quantity",
        "target_reference_price",
        "target_reference_quantity",
        "trigger_price",
        "virtual_price",
    }
)
_SNAPSHOT_NONNEGATIVE_DECIMAL_FIELDS = frozenset(
    {
        "applied_quantity",
        "base_exit_entitlement_carry",
        "consumed_quantity",
        "filled_quantity",
        "gate_long_size",
        "gate_short_size",
        "local_long_size",
        "local_short_size",
        "peak_profit_rate",
        "remaining_quantity",
    }
)


def _snapshot_to_wire(value: object) -> object:
    if is_dataclass(value):
        return {
            item.name: _snapshot_to_wire(getattr(value, item.name))
            for item in fields(value)
        }
    if isinstance(value, tuple):
        return [_snapshot_to_wire(item) for item in value]
    if isinstance(value, list):
        return [_snapshot_to_wire(item) for item in value]
    if isinstance(value, dict):
        return {str(key): _snapshot_to_wire(item) for key, item in value.items()}
    return value


def _validate_state_snapshot_payload(payload: Mapping[str, object]) -> None:
    _validate_snapshot_dataclass_payload(payload, StateSnapshot, "state_snapshot")
    expected_top = {item.name for item in fields(StateSnapshot)}
    if set(payload) != expected_top:
        raise ValueError("state snapshot schema is invalid")
    generation = _identifier(payload.get("engine_generation"))
    if generation != payload["engine_generation"]:
        raise ValueError("state snapshot generation is invalid")
    _positive_int(payload.get("strategy_group_id"))
    _positive_int(payload.get("config_version"))
    _positive_int(payload.get("state_version"))
    _text(payload.get("group_status"))
    if type(payload.get("cross_symbol_aggregate_enabled")) is not bool:
        raise ValueError("state snapshot aggregation flag is invalid")

    desired = _snapshot_contract_list(payload.get("desired_contracts"))
    if desired != sorted(set(desired)):
        raise ValueError("desired contracts are not deterministically ordered")

    for collection_name, record_type in _SNAPSHOT_RECORD_TYPES.items():
        raw_records = _list(payload.get(collection_name))
        expected_fields = {item.name for item in fields(record_type)}
        for raw_record in raw_records:
            record = _mapping(raw_record)
            if set(record) != expected_fields:
                raise ValueError(f"{collection_name} snapshot schema is invalid")
            if collection_name == "pending_order_locks":
                intents = _list(record.get("intents"))
                intent_fields = {item.name for item in fields(PendingIntentSnapshot)}
                for raw_intent in intents:
                    if set(_mapping(raw_intent)) != intent_fields:
                        raise ValueError("pending intent snapshot schema is invalid")
                _assert_identity_order(intents, "pending intents")
            elif collection_name == "aggregate_dependencies":
                record["contracts"] = _snapshot_contract_list(
                    record.get("contracts")
                )
        if collection_name == "aggregate_dependencies":
            identities = [
                (_text(_mapping(item).get("kind")), _positive_int(_mapping(item).get("id")))
                for item in raw_records
            ]
            if identities != sorted(set(identities)):
                raise ValueError("aggregate dependencies are not deterministically ordered")
        else:
            _assert_identity_order(raw_records, collection_name)

    symbol_contracts = {
        _text(_mapping(item).get("contract"))
        for item in _list(payload.get("symbols"))
    }
    metadata_contracts = [
        _text(_mapping(item).get("contract"))
        for item in _list(payload.get("contracts"))
    ]
    if not set(desired) <= symbol_contracts or set(metadata_contracts) != set(desired):
        raise ValueError("state snapshot contract coverage is incomplete")

    _validate_snapshot_value(payload)


def _validate_snapshot_dataclass_payload(
    value: object, record_type: type[object], path: str
) -> None:
    record = _mapping(value)
    expected = {item.name for item in fields(record_type)}
    if set(record) != expected:
        raise ValueError(f"{path} schema is invalid")
    type_hints = get_type_hints(record_type)
    for item in fields(record_type):
        field_path = f"{path}.{item.name}"
        _validate_snapshot_typed_value(
            record[item.name], type_hints[item.name], field_path
        )
        allowed = _SNAPSHOT_ENUM_FIELDS.get((record_type, item.name))
        if allowed is not None and record[item.name] not in allowed:
            raise ValueError(f"{field_path} enum value is invalid")
        limits = _SNAPSHOT_INT_RANGES.get((record_type, item.name))
        if limits is not None and record[item.name] is not None:
            number = record[item.name]
            if type(number) is not int or not limits[0] <= number <= limits[1]:
                raise ValueError(f"{field_path} is outside its valid range")
        if item.name in _SNAPSHOT_DECIMAL_FIELDS and record[item.name] is not None:
            number = Decimal(canonical_decimal_text(record[item.name]))
            if item.name in _SNAPSHOT_POSITIVE_DECIMAL_FIELDS and number <= 0:
                raise ValueError(f"{field_path} must be positive")
            if item.name in _SNAPSHOT_NONNEGATIVE_DECIMAL_FIELDS and number < 0:
                raise ValueError(f"{field_path} must be nonnegative")
    _validate_snapshot_record_relations(record, record_type, path)


def _validate_snapshot_typed_value(value: object, annotation: object, path: str) -> None:
    origin = get_origin(annotation)
    arguments = get_args(annotation)
    if origin in (Union, types.UnionType):
        if value is None and type(None) in arguments:
            return
        for option in arguments:
            if option is type(None):
                continue
            try:
                _validate_snapshot_typed_value(value, option, path)
            except ValueError:
                continue
            return
        raise ValueError(f"{path} has an invalid optional type")
    if origin is Literal:
        if value not in arguments or type(value) not in {type(item) for item in arguments}:
            raise ValueError(f"{path} has an invalid literal value")
        return
    if origin is tuple:
        items = _list(value)
        element_type = arguments[0]
        for index, item in enumerate(items):
            _validate_snapshot_typed_value(item, element_type, f"{path}[{index}]")
        return
    if isinstance(annotation, type) and is_dataclass(annotation):
        _validate_snapshot_dataclass_payload(value, annotation, path)
        return
    if annotation is bool:
        if type(value) is not bool:
            raise ValueError(f"{path} must be a boolean")
        return
    if annotation is int:
        if type(value) is not int or not 0 <= value <= _MAX_U64:
            raise ValueError(f"{path} must be a bounded integer")
        return
    if annotation is str:
        _text(value)
        return
    raise ValueError(f"{path} uses an unsupported snapshot type")


def _validate_snapshot_record_relations(
    record: Mapping[str, object], record_type: type[object], path: str
) -> None:
    if record_type is StateSnapshot:
        _identifier(record["engine_generation"])
    elif record_type is StrategySymbolSnapshot:
        if record["risk_warning_layer"] > record["max_layers"]:
            raise ValueError(f"{path} layer bounds are invalid")
    elif record_type is ContractMetadataSnapshot:
        if (
            record["quantity_max"] is not None
            and Decimal(record["quantity_max"]) < Decimal(record["quantity_min"])
        ):
            raise ValueError(f"{path} quantity bounds are invalid")
        if record["contract_revision"] is not None:
            _identifier(record["contract_revision"])
    elif record_type is TargetSelectionSnapshot:
        identities = _candidate_material_identities(_text(record["candidate_material"]))
        if (
            hashlib.sha256(record["candidate_material"].encode("ascii")).hexdigest()
            != record["candidate_digest"]
            or record["selection_seed"] >= len(identities)
            or identities[record["selection_seed"]]
            != (record["contract"], record["side"])
        ):
            raise ValueError(f"{path} candidate material is inconsistent")
    elif record_type is CycleTrackerSnapshot:
        if record["replenishment_armed"] != (
            record["replenishment_target_price"] is not None
        ):
            raise ValueError(f"{path} replenishment tracker pair is invalid")
        if (record["active_tier_snapshot"] is None) != (
            record["take_profit_target_price"] is None
        ):
            raise ValueError(f"{path} take-profit tracker pair is invalid")
        rolling_fields = (
            record["rolling_base_batch_id"],
            record["rolling_base_reference_quantity"],
            record["rolling_base_reference_average_price"],
        )
        if any(item is None for item in rolling_fields) and not all(
            item is None for item in rolling_fields
        ):
            raise ValueError(f"{path} rolling-base tracker tuple is invalid")
        if record["rolling_base_refill_order_id"] is not None and not all(
            item is not None for item in rolling_fields
        ):
            raise ValueError(f"{path} rolling-base refill tuple is invalid")
    elif record_type is PositionSnapshot:
        for side in ("long", "short"):
            size = Decimal(record[f"local_{side}_size"])
            average_missing = record[f"local_{side}_average_price"] is None
            if (size == 0) != average_missing:
                raise ValueError(f"{path} local {side} position tuple is invalid")
        gate_sizes_present = (
            record["gate_long_size"] is not None,
            record["gate_short_size"] is not None,
        )
        if gate_sizes_present[0] != gate_sizes_present[1] or (
            (record["gate_observation_id"] is not None)
            != all(gate_sizes_present)
        ):
            raise ValueError(f"{path} Gate observation tuple is invalid")
    elif record_type is TakeProfitTierSnapshot:
        drawdown = Decimal(record["peak_drawdown_rate"])
        if not 0 < drawdown < 100:
            raise ValueError(f"{path} peak drawdown rate is outside its valid range")
    elif record_type is VirtualBatchSnapshot:
        if Decimal(record["remaining_quantity"]) > Decimal(record["original_quantity"]):
            raise ValueError(f"{path} batch quantity bounds are invalid")
    elif record_type is PendingOrderLockSnapshot:
        _identifier(record["client_tag"])
        if Decimal(record["filled_quantity"]) > Decimal(record["requested_quantity"]):
            raise ValueError(f"{path} order quantity bounds are invalid")
    elif record_type is SameSymbolAggregateSnapshot:
        if Decimal(record["aggregate_quantity"]) >= Decimal(record["initiator_quantity"]):
            raise ValueError(f"{path} aggregate quantity bounds are invalid")
        if (record["active_tier"] is None) != (record["trigger_price"] is None):
            raise ValueError(f"{path} aggregate tracker pair is invalid")
    elif record_type is SameSymbolAllocationSnapshot:
        if Decimal(record["applied_quantity"]) > Decimal(record["planned_quantity"]):
            raise ValueError(f"{path} allocation quantity bounds are invalid")
    elif record_type is TargetSelectionSnapshot:
        if re.fullmatch(r"[0-9a-f]{64}", record["candidate_digest"]) is None:
            raise ValueError(f"{path} candidate digest is invalid")
    elif record_type is CrossSymbolAggregateSnapshot:
        if record["trigger_profit_rate"] is not None and record["active_tier"] is None:
            raise ValueError(f"{path} aggregate tracker pair is invalid")
    elif record_type is CrossSymbolLegSnapshot:
        _identifier(record["client_tag"])
        if Decimal(record["filled_quantity"]) > Decimal(record["planned_quantity"]):
            raise ValueError(f"{path} leg quantity bounds are invalid")
    elif record_type is CrossSymbolAllocationSnapshot:
        if Decimal(record["applied_quantity"]) > Decimal(
            record["planned_quantity"]
        ):
            raise ValueError(f"{path} allocation quantity bounds are invalid")
    elif record_type is QuantityLockSnapshot:
        if Decimal(record["consumed_quantity"]) > Decimal(record["quantity"]):
            raise ValueError(f"{path} lock quantity bounds are invalid")


def _snapshot_contract_list(value: object) -> list[str]:
    contracts = [_text(item) for item in _list(value)]
    if any(_CONTRACT_RE.fullmatch(contract) is None for contract in contracts):
        raise ValueError("state snapshot contract is invalid")
    return contracts


def _assert_identity_order(values: list[object], label: str) -> None:
    identities = [_positive_int(_mapping(item).get("id")) for item in values]
    if identities != sorted(set(identities)):
        raise ValueError(f"{label} are not deterministically ordered")


def _validate_snapshot_value(value: object, key: str = "") -> None:
    if isinstance(value, dict):
        for item_key, item in value.items():
            lowered = item_key.lower()
            if any(part in lowered for part in _SNAPSHOT_FORBIDDEN_KEY_PARTS):
                raise ValueError("state snapshot contains a forbidden field")
            if item_key in _SNAPSHOT_DECIMAL_FIELDS and item is not None:
                canonical_decimal_text(item)
            if item_key == "contract" or item_key.endswith("_contract"):
                if _CONTRACT_RE.fullmatch(_text(item)) is None:
                    raise ValueError("state snapshot contract is invalid")
            if item_key == "id" or item_key.endswith("_id"):
                if item is not None:
                    _positive_int(item)
            if item_key == "version" or item_key.endswith("_version"):
                _positive_int(item)
            if item_key.endswith("_sequence"):
                _positive_int(item)
            _validate_snapshot_value(item, item_key)
        return
    if isinstance(value, list):
        for item in value:
            _validate_snapshot_value(item, key)
        return
    if isinstance(value, (float, Decimal)):
        raise ValueError("state snapshot numeric fields must not use JSON floats")


def _collect_snapshot_decimals(value: object, output: list[str]) -> None:
    if isinstance(value, dict):
        for key, item in value.items():
            if key in _SNAPSHOT_DECIMAL_FIELDS and item is not None:
                canonical = canonical_decimal_text(item)
                output.append("0" if Decimal(canonical) == 0 else canonical)
            _collect_snapshot_decimals(item, output)
    elif isinstance(value, list):
        for item in value:
            _collect_snapshot_decimals(item, output)

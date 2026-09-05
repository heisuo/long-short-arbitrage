//! Versioned, fail-closed strategy advancement over globally ordered BBO batches.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use ethnum::I256;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    Fixed18,
    dependency::{AggregateId, AggregateKind, DependencyIndex},
    domain::{
        DomainError, Side,
        cross_symbol::{
            AggregationMode, BatchQuote, CombinedPnlFormula, CrossSymbolPlanSnapshot,
            PriceDepthInput, PriceDepthRule, TargetAllocation, TargetAllocationBatch,
            TargetCandidate, TargetIdentity, TargetSelection, aggregation_mode,
            allocate_target_contracts, calculation_evidence as cross_calculation_evidence,
            current_price_depth, executable_close, parse_target_identity_material, select_target,
            source_notional_value, target_contracts,
        },
        ledger::{
            VirtualBatch, effective_aggregate_tail_layer, plan_rounded_aggregate_exit,
            select_aggregate_slice,
        },
        pricing::{contracts_for_margin, round_half_up_to_step},
        replenishment::{ReplenishmentTracker, advance_replenishment},
        take_profit::{
            TakeProfitRules, TakeProfitTracker, advance_take_profit, should_take_profit_from_prices,
        },
    },
    market::BboEvent,
    protocol::{
        AggregateAllocationDemand, AggregateBatchPostStateProof, AggregateFillTransitionProof,
        AggregatePreparationPlan, AggregateRootExpectation, CalculationEvidence, CandidatePrepared,
        CrossSymbolTransitionRequest, OrderCandidate, PositionVersionExpectation,
        ResnapshotRequest, TransitionSourceIdentity, TransitionTargetIdentity,
    },
    state::{
        AggregateDependencySnapshot, CrossSymbolAggregateSnapshot, CrossSymbolAllocationSnapshot,
        CrossSymbolLegSnapshot, CycleTrackerSnapshot, PositionSnapshot, QuantityLockSnapshot,
        SameSymbolAggregateSnapshot, SameSymbolAllocationSnapshot, SideCycleSnapshot, StateError,
        StateSnapshot, VirtualBatchSnapshot, side,
    },
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EngineFault {
    NotInstalled,
    InvalidSnapshot,
    StaleGeneration,
    VersionGap,
    VersionRollback,
    ResnapshotRequired,
    ReceiveSequenceOutOfOrder,
    UnknownContract,
    UnknownCandidate,
    CandidateConflict,
    IntentIdentity,
    Domain,
}

impl From<StateError> for EngineFault {
    fn from(_: StateError) -> Self {
        Self::InvalidSnapshot
    }
}

impl From<DomainError> for EngineFault {
    fn from(_: DomainError) -> Self {
        Self::Domain
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DispatchOutcome {
    Prepared,
    Rejected,
    DefinitiveFailure,
    Submitted,
    Unknown,
    ReconciledNoFill,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DispatchUpdate {
    pub engine_generation: String,
    pub candidate_id: String,
    pub intent_id: Option<String>,
    pub outcome: DispatchOutcome,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FillUpdate {
    pub engine_generation: String,
    pub candidate_id: String,
    pub intent_id: String,
    pub position_id: u64,
    pub position_version: u64,
    pub state_version: u64,
    pub terminal: bool,
    pub position: Option<PositionSnapshot>,
    pub cycles: Vec<SideCycleSnapshot>,
    pub cycle_trackers: Vec<CycleTrackerSnapshot>,
    pub virtual_batches: Vec<VirtualBatchSnapshot>,
    pub same_symbol_aggregate_groups: Vec<SameSymbolAggregateSnapshot>,
    pub same_symbol_allocations: Vec<SameSymbolAllocationSnapshot>,
    pub cross_symbol_aggregate_groups: Vec<CrossSymbolAggregateSnapshot>,
    pub cross_symbol_legs: Vec<CrossSymbolLegSnapshot>,
    pub cross_symbol_allocations: Vec<CrossSymbolAllocationSnapshot>,
    pub quantity_locks: Vec<QuantityLockSnapshot>,
    pub aggregate_dependencies: Vec<AggregateDependencySnapshot>,
    pub aggregate_transition: Option<AggregateFillTransitionProof>,
}

impl FillUpdate {
    #[allow(clippy::too_many_arguments)]
    pub fn version_only(
        generation: &str,
        candidate_id: &str,
        intent_id: &str,
        position_id: u64,
        position_version: u64,
        state_version: u64,
        terminal: bool,
    ) -> Self {
        Self {
            engine_generation: generation.to_owned(),
            candidate_id: candidate_id.to_owned(),
            intent_id: intent_id.to_owned(),
            position_id,
            position_version,
            state_version,
            terminal,
            position: None,
            cycles: Vec::new(),
            cycle_trackers: Vec::new(),
            virtual_batches: Vec::new(),
            same_symbol_aggregate_groups: Vec::new(),
            same_symbol_allocations: Vec::new(),
            cross_symbol_aggregate_groups: Vec::new(),
            cross_symbol_legs: Vec::new(),
            cross_symbol_allocations: Vec::new(),
            quantity_locks: Vec::new(),
            aggregate_dependencies: Vec::new(),
            aggregate_transition: None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PendingPhase {
    Candidate,
    Prepared,
    Submitted,
    Unknown,
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
enum ConflictKey {
    Aggregate(AggregateId),
    Cycle(u64),
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct ResourceScope {
    order_cycles: BTreeSet<u64>,
    inventory_cycles: BTreeSet<u64>,
    inventory_batches: BTreeMap<u64, u64>,
    aggregates: BTreeSet<AggregateId>,
}

impl ResourceScope {
    fn overlaps(&self, other: &Self) -> bool {
        !self.order_cycles.is_disjoint(&other.order_cycles)
            || !self.order_cycles.is_disjoint(&other.inventory_cycles)
            || !self.inventory_cycles.is_disjoint(&other.order_cycles)
            || self.order_cycles.iter().any(|cycle_id| {
                other
                    .inventory_batches
                    .values()
                    .any(|value| value == cycle_id)
            })
            || other.order_cycles.iter().any(|cycle_id| {
                self.inventory_batches
                    .values()
                    .any(|value| value == cycle_id)
            })
            || !self.inventory_cycles.is_disjoint(&other.inventory_cycles)
            || self
                .inventory_batches
                .keys()
                .any(|batch_id| other.inventory_batches.contains_key(batch_id))
            || self
                .inventory_batches
                .values()
                .any(|cycle_id| other.inventory_cycles.contains(cycle_id))
            || other
                .inventory_batches
                .values()
                .any(|cycle_id| self.inventory_cycles.contains(cycle_id))
            || !self.aggregates.is_disjoint(&other.aggregates)
    }
}

#[derive(Clone, Debug)]
struct SnapshotLock {
    scope: ResourceScope,
    allowed_owner: Option<AggregateId>,
    blocks_open_orders: bool,
}

#[derive(Clone, Debug)]
struct PendingCandidate {
    candidate: OrderCandidate,
    conflict: ConflictKey,
    scope: ResourceScope,
    position_id: u64,
    purpose: String,
    intent_id: Option<String>,
    phase: PendingPhase,
    aggregate_binding: Option<AggregateCandidateBinding>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct AggregateCandidateBinding {
    aggregate: AggregateId,
    role: String,
    cycle_id: u64,
    side: Side,
    allocations: Vec<AggregateAllocationBinding>,
    leg_id: Option<u64>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct AggregateAllocationBinding {
    allocation_id: Option<u64>,
    installed_at_candidate: bool,
    batch_id: u64,
    planned_quantity: Fixed18,
    applied_quantity: Fixed18,
}

#[derive(Clone, Debug)]
struct AggregateRecovery {
    aggregate: AggregateId,
    state_version: u64,
    aggregate_version: u64,
    aggregate_status: String,
    requirement: AggregateRecoveryRequirement,
}

#[derive(Clone, Debug)]
enum AggregateRecoveryRequirement {
    RootAdvance,
    RootRemoval,
    ReconciledNoFill {
        candidate_id: String,
        binding: AggregateCandidateBinding,
    },
    ObservedFill(Box<AggregateFillProof>),
}

#[derive(Clone, Debug)]
struct AggregateFillProof {
    candidate_id: String,
    trigger_identity: String,
    state_version: u64,
    transition: AggregateFillTransitionProof,
    baseline: AggregateRecoveryBaseline,
}

#[derive(Clone, Debug)]
struct AggregateRecoveryBaseline {
    snapshot: StateSnapshot,
    legs: Vec<AggregateRecoveryLeg>,
    trigger_identity: String,
    candidate_ids: BTreeSet<String>,
}

#[derive(Clone, Debug)]
struct AggregateRecoveryLeg {
    role: String,
    cycle_id: u64,
    cycle_version: u64,
    side: Side,
    planned_quantity: Fixed18,
    filled_quantity: Fixed18,
    allocations: Vec<AggregateAllocationBinding>,
    cross_leg_id: Option<u64>,
    cross_leg_version: Option<u64>,
    position_id: u64,
    position_version: u64,
    position_size: Fixed18,
    position_average_price: Option<Fixed18>,
    quantity_lock: Option<QuantityLockSnapshot>,
}

impl AggregateRecovery {
    fn satisfied_by(&self, snapshot: &StateSnapshot) -> bool {
        if snapshot.state_version <= self.state_version {
            return false;
        }
        let root_absent = match self.aggregate.kind {
            AggregateKind::SameSymbol => snapshot
                .same_symbol_aggregate_groups
                .iter()
                .all(|group| group.id != self.aggregate.id),
            AggregateKind::CrossSymbol => snapshot
                .cross_symbol_aggregate_groups
                .iter()
                .all(|group| group.id != self.aggregate.id),
        };
        if matches!(&self.requirement, AggregateRecoveryRequirement::RootRemoval) {
            return root_absent;
        }
        let root_satisfied = match self.aggregate.kind {
            AggregateKind::SameSymbol => snapshot
                .same_symbol_aggregate_groups
                .iter()
                .find(|group| group.id == self.aggregate.id)
                .is_none_or(|group| {
                    group.version > self.aggregate_version
                        || group.status != self.aggregate_status
                            && !matches!(
                                group.status.as_str(),
                                "planned" | "prepared" | "active" | "draining"
                            )
                }),
            AggregateKind::CrossSymbol => snapshot
                .cross_symbol_aggregate_groups
                .iter()
                .find(|group| group.id == self.aggregate.id)
                .is_none_or(|group| {
                    group.version > self.aggregate_version
                        || group.status != self.aggregate_status
                            && !matches!(
                                group.status.as_str(),
                                "tracking" | "prepared" | "submitting" | "draining"
                            )
                }),
        };
        if !root_satisfied {
            return false;
        }
        if let AggregateRecoveryRequirement::ReconciledNoFill { binding, .. } = &self.requirement {
            return !snapshot.pending_order_locks.iter().any(|order| {
                order.aggregate_owner.as_ref().is_some_and(|owner| {
                    owner.aggregate_group_id == binding.aggregate.id
                        && owner.kind == aggregate_kind_name(binding.aggregate.kind)
                        && owner.leg == binding.role
                })
            });
        }
        let AggregateRecoveryRequirement::ObservedFill(proof) = &self.requirement else {
            return true;
        };
        if snapshot.state_version < proof.state_version {
            return false;
        }
        if root_absent {
            proof
                .baseline
                .terminal_satisfied(snapshot, self.aggregate, proof)
        } else {
            proof
                .baseline
                .active_satisfied(snapshot, self.aggregate, proof)
        }
    }
}

impl AggregateRecoveryBaseline {
    fn active_satisfied(
        &self,
        snapshot: &StateSnapshot,
        aggregate: AggregateId,
        proof: &AggregateFillProof,
    ) -> bool {
        if self.trigger_identity != proof.trigger_identity
            || !self.candidate_ids.contains(&proof.candidate_id)
            || proof.transition.outcome != "active"
        {
            return false;
        }
        let Some(leg) = self
            .legs
            .iter()
            .find(|leg| leg.role == proof.transition.leg)
        else {
            return false;
        };
        for baseline_leg in &self.legs {
            let Some(old_cycle) = self
                .snapshot
                .cycles
                .iter()
                .find(|cycle| cycle.id == baseline_leg.cycle_id)
            else {
                return false;
            };
            let Some(old_position) = self
                .snapshot
                .positions
                .iter()
                .find(|position| position.id == baseline_leg.position_id)
            else {
                return false;
            };
            if old_cycle.version != baseline_leg.cycle_version
                || old_position.position_version != baseline_leg.position_version
                || position_side(old_position, baseline_leg.side)
                    != (
                        baseline_leg.position_size,
                        baseline_leg.position_average_price,
                    )
            {
                return false;
            }
            if aggregate.kind == AggregateKind::CrossSymbol {
                let Some(old_leg) = self.snapshot.cross_symbol_legs.iter().find(|value| {
                    value.aggregate_group_id == aggregate.id && value.role == baseline_leg.role
                }) else {
                    return false;
                };
                if Some(old_leg.id) != baseline_leg.cross_leg_id
                    || Some(old_leg.version) != baseline_leg.cross_leg_version
                {
                    return false;
                }
                if let Some(lock) = &baseline_leg.quantity_lock
                    && snapshot
                        .quantity_locks
                        .iter()
                        .find(|candidate| candidate.id == lock.id)
                        != Some(lock)
                {
                    return false;
                }
            }
            if baseline_leg.role != proof.transition.leg {
                let Some(next_position) = snapshot
                    .positions
                    .iter()
                    .find(|position| position.id == baseline_leg.position_id)
                else {
                    return false;
                };
                if position_side(next_position, baseline_leg.side)
                    != (
                        baseline_leg.position_size,
                        baseline_leg.position_average_price,
                    )
                {
                    return false;
                }
            }
        }
        let binding = AggregateCandidateBinding {
            aggregate,
            role: leg.role.clone(),
            cycle_id: leg.cycle_id,
            side: leg.side,
            allocations: leg.allocations.clone(),
            leg_id: leg.cross_leg_id,
        };
        validate_transition_post_state(
            &self.snapshot,
            snapshot,
            aggregate,
            &binding,
            &proof.transition,
        )
        .is_ok()
    }

    fn terminal_satisfied(
        &self,
        snapshot: &StateSnapshot,
        aggregate: AggregateId,
        proof: &AggregateFillProof,
    ) -> bool {
        if self.trigger_identity != proof.trigger_identity
            || !self.candidate_ids.contains(&proof.candidate_id)
            || !aggregate_children_absent(snapshot, aggregate)
        {
            return false;
        }
        let zero = Fixed18::from_scaled(0);
        let mut reductions = BTreeMap::new();
        for leg in &self.legs {
            let Some(old_position) = self
                .snapshot
                .positions
                .iter()
                .find(|position| position.id == leg.position_id)
            else {
                return false;
            };
            if old_position.position_version != leg.position_version
                || position_side(old_position, leg.side)
                    != (leg.position_size, leg.position_average_price)
            {
                return false;
            }
            if let Some(cycle) = snapshot
                .cycles
                .iter()
                .find(|cycle| cycle.id == leg.cycle_id)
                && cycle.version < leg.cycle_version
            {
                return false;
            }
            if aggregate.kind == AggregateKind::CrossSymbol {
                let Some(old_leg) = self.snapshot.cross_symbol_legs.iter().find(|value| {
                    value.aggregate_group_id == aggregate.id && value.role == leg.role
                }) else {
                    return false;
                };
                if Some(old_leg.id) != leg.cross_leg_id
                    || Some(old_leg.version) != leg.cross_leg_version
                    || leg.quantity_lock.as_ref().is_some_and(|lock| {
                        lock.aggregate_group_id != aggregate.id
                            || lock.role != leg.role
                            || lock.cycle_id != leg.cycle_id
                            || lock.quantity != leg.planned_quantity
                            || lock.consumed_quantity < leg.filled_quantity
                    })
                {
                    return false;
                }
            }
            let Ok(expected_remaining) = leg.planned_quantity.checked_sub(leg.filled_quantity)
            else {
                return false;
            };
            let mut allocated = zero;
            for allocation in &leg.allocations {
                let Ok(remaining) = allocation
                    .planned_quantity
                    .checked_sub(allocation.applied_quantity)
                else {
                    return false;
                };
                if remaining < zero || reductions.insert(allocation.batch_id, remaining).is_some() {
                    return false;
                }
                let Ok(next) = allocated.checked_add(remaining) else {
                    return false;
                };
                allocated = next;
            }
            if allocated != expected_remaining {
                return false;
            }
        }

        let aggregate_cycles = self
            .legs
            .iter()
            .map(|leg| leg.cycle_id)
            .collect::<BTreeSet<_>>();
        for old in self
            .snapshot
            .virtual_batches
            .iter()
            .filter(|batch| aggregate_cycles.contains(&batch.cycle_id))
        {
            let reduction = reductions.get(&old.id).copied().unwrap_or(zero);
            let Ok(expected) = old.remaining_quantity.checked_sub(reduction) else {
                return false;
            };
            match snapshot
                .virtual_batches
                .iter()
                .find(|batch| batch.id == old.id)
            {
                Some(batch)
                    if batch.cycle_id == old.cycle_id
                        && batch.sequence_no == old.sequence_no
                        && batch.original_quantity == old.original_quantity
                        && batch.remaining_quantity == expected
                        && batch.average_price == old.average_price => {}
                None if expected == zero => {}
                _ => return false,
            }
        }
        if snapshot.virtual_batches.iter().any(|batch| {
            aggregate_cycles.contains(&batch.cycle_id)
                && self
                    .snapshot
                    .virtual_batches
                    .iter()
                    .all(|old| old.id != batch.id)
        }) {
            return false;
        }

        let mut position_sides = BTreeSet::new();
        for leg in &self.legs {
            let side_name = match leg.side {
                Side::Long => "long",
                Side::Short => "short",
            };
            if !position_sides.insert((leg.position_id, side_name)) {
                return false;
            }
            let Some(position) = snapshot
                .positions
                .iter()
                .find(|position| position.id == leg.position_id)
            else {
                return false;
            };
            let Ok((expected_size, expected_average)) =
                ledger_side_after(&self.snapshot, position.run_id, leg.side, &reductions)
            else {
                return false;
            };
            let (size, average) = position_side(position, leg.side);
            let Ok(remaining) = leg.planned_quantity.checked_sub(leg.filled_quantity) else {
                return false;
            };
            let Ok(expected_from_position) = leg.position_size.checked_sub(remaining) else {
                return false;
            };
            if size != expected_size
                || average != expected_average
                || position.position_version < leg.position_version
                || remaining > zero && position.position_version == leg.position_version
                || expected_size != expected_from_position
            {
                return false;
            }
        }
        true
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct QuoteState {
    bid: Fixed18,
    ask: Fixed18,
    received_at: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct EngineQuoteAudit {
    pub contract: String,
    pub bid: Fixed18,
    pub ask: Fixed18,
    pub received_at: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct EngineStrategyAudit {
    pub contract: String,
    pub side: String,
    pub dynamic_layer: Option<u8>,
    pub replenishment_armed: bool,
    pub replenishment_peak: Option<Fixed18>,
    pub replenishment_callback_price: Option<Fixed18>,
    pub take_profit_tier: Option<u8>,
    pub take_profit_peak_rate: Fixed18,
    pub take_profit_callback_price: Option<Fixed18>,
    pub take_profit_basis_layer: Option<u32>,
}

struct StrategyTakeProfitPlan {
    average: Fixed18,
    quantity: Fixed18,
    layer: u32,
    share: Option<Fixed18>,
    target_reference_price: Fixed18,
    batch_ids: Vec<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct StrategyTakeProfitBasis {
    average: Fixed18,
    quantity: Fixed18,
    layer: u32,
    share: Option<Fixed18>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct EngineAggregateAudit {
    pub kind: String,
    pub aggregate_group_id: u64,
    pub source_contract: String,
    pub source_side: String,
    pub target_contract: String,
    pub target_side: String,
    pub current_rate: Option<Fixed18>,
    pub dynamic_layer: u8,
    pub selection_share: Fixed18,
    pub active_tier: Option<u8>,
    pub peak_rate: Fixed18,
    pub trigger_rate: Option<Fixed18>,
    pub callback_price: Option<Fixed18>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct CrossPlanFingerprint {
    target_contract: String,
    target_side: Side,
    target_reference_version: u64,
    real_loss_layers: u8,
    selection_seed: u64,
    candidate_digest: String,
    candidate_material: String,
    selection_share: Fixed18,
    source_quantity: Fixed18,
    source_contract_multiplier: Fixed18,
    source_entry_price: Fixed18,
    source_notional_usdt: Fixed18,
    target_reference_quantity: Fixed18,
    target_reference_price: Fixed18,
    target_contract_multiplier: Fixed18,
    raw_target_quantity: Fixed18,
    target_quantity: Fixed18,
}

#[derive(Clone, Copy, Debug)]
struct CycleRuntime {
    replenishment: ReplenishmentTracker,
    take_profit: TakeProfitTracker,
    take_profit_basis: Option<StrategyTakeProfitBasis>,
}

#[derive(Clone)]
struct InstalledState {
    snapshot: Arc<StateSnapshot>,
    dependencies: Arc<DependencyIndex>,
    direct_dependencies: Arc<BTreeMap<String, Vec<u64>>>,
    take_profit_rules: TakeProfitRules,
    quotes: BTreeMap<String, QuoteState>,
    cycles: BTreeMap<u64, CycleRuntime>,
    aggregates: BTreeMap<AggregateId, TakeProfitTracker>,
    cross_selections: BTreeMap<u64, TargetSelection>,
    cross_plan_fingerprints: Arc<BTreeMap<u64, CrossPlanFingerprint>>,
    retarget_dependencies: Arc<BTreeMap<String, Vec<AggregateId>>>,
    last_receive_sequence: Option<u64>,
}

impl InstalledState {
    fn install(snapshot: StateSnapshot) -> Result<Self, EngineFault> {
        snapshot.validate()?;
        let dependencies = snapshot.dependency_index()?;
        let run_contracts = snapshot
            .runs
            .iter()
            .map(|run| (run.id, run.contract.as_str()))
            .collect::<BTreeMap<_, _>>();
        let mut direct_dependencies: BTreeMap<String, Vec<u64>> = BTreeMap::new();
        for cycle in &snapshot.cycles {
            let contract = run_contracts
                .get(&cycle.run_id)
                .ok_or(EngineFault::InvalidSnapshot)?;
            direct_dependencies
                .entry((*contract).to_owned())
                .or_default()
                .push(cycle.id);
        }
        for cycle_ids in direct_dependencies.values_mut() {
            cycle_ids.sort_unstable();
        }
        let take_profit_rules = snapshot.take_profit_rules()?;
        let trackers = snapshot
            .cycle_trackers
            .iter()
            .map(|tracker| (tracker.cycle_id, tracker))
            .collect::<BTreeMap<_, _>>();
        let mut cycles = BTreeMap::new();
        for cycle in &snapshot.cycles {
            let tracker = trackers
                .get(&cycle.id)
                .ok_or(EngineFault::InvalidSnapshot)?;
            if cycle.armed != tracker.replenishment_armed {
                return Err(EngineFault::InvalidSnapshot);
            }
            let take_profit =
                advance_take_profit(None, cycle.peak_profit_rate, &take_profit_rules)?;
            if take_profit.active_tier != cycle.active_tier
                || cycle.active_tier != tracker.active_tier_snapshot
            {
                return Err(EngineFault::InvalidSnapshot);
            }
            cycles.insert(
                cycle.id,
                CycleRuntime {
                    replenishment: ReplenishmentTracker {
                        armed: cycle.armed,
                        extremum_price: cycle.extremum_price,
                        target_price: tracker.replenishment_target_price,
                    },
                    take_profit,
                    take_profit_basis: None,
                },
            );
        }
        let mut aggregates = BTreeMap::new();
        let mut cross_selections = BTreeMap::new();
        let mut cross_plan_fingerprints = BTreeMap::new();
        let mut retarget_dependencies: BTreeMap<String, Vec<AggregateId>> = BTreeMap::new();
        for group in &snapshot.same_symbol_aggregate_groups {
            let tracker = advance_take_profit(None, group.peak_profit_rate, &take_profit_rules)?;
            if tracker.active_tier != group.active_tier {
                return Err(EngineFault::InvalidSnapshot);
            }
            aggregates.insert(
                AggregateId {
                    kind: AggregateKind::SameSymbol,
                    id: group.id,
                },
                tracker,
            );
        }
        for group in &snapshot.cross_symbol_aggregate_groups {
            let aggregate_id = AggregateId {
                kind: AggregateKind::CrossSymbol,
                id: group.id,
            };
            for contract in snapshot
                .symbols
                .iter()
                .filter(|symbol| symbol.target_enabled)
                .map(|symbol| symbol.contract.as_str())
                .chain(std::iter::once(group.source_contract.as_str()))
            {
                let affected = retarget_dependencies
                    .entry(contract.to_owned())
                    .or_default();
                if !affected.contains(&aggregate_id) {
                    affected.push(aggregate_id);
                    affected.sort();
                }
            }
            let selection = snapshot
                .target_selections
                .iter()
                .find(|selection| {
                    selection.symbol_id == group.target_symbol_id
                        && selection.contract == group.target_contract
                        && selection.side == group.target_side
                        && selection.version == group.selection_version
                })
                .ok_or(EngineFault::InvalidSnapshot)?;
            let selection_candidates =
                parse_target_identity_material(&selection.candidate_material)?;
            let size_step = snapshot
                .contracts
                .iter()
                .find(|metadata| metadata.contract == group.target_contract)
                .map(|metadata| metadata.quantity_step)
                .ok_or(EngineFault::InvalidSnapshot)?;
            CombinedPnlFormula::install(CrossSymbolPlanSnapshot {
                source_side: side(&group.source_side)?,
                source_quantity: group.source_quantity,
                source_contract_multiplier: group.source_contract_multiplier,
                source_tail_fill_price: group.source_entry_price,
                target_contract: group.target_contract.clone(),
                target_side: side(&group.target_side)?,
                target_contract_multiplier: group.target_contract_multiplier,
                target_reference_price: group.target_reference_price,
                real_target_layer: group.target_loss_layers,
                size_step,
                source_notional_usdt: group.source_notional_usdt,
                selection_share: group.selection_share,
                raw_target_quantity: group.raw_target_quantity,
                target_quantity: group.target_quantity,
                selection_seed: selection.selection_seed,
                candidate_digest: selection.candidate_digest.clone(),
                selection_candidates,
            })?;
            let tracker = advance_take_profit(None, group.peak_profit_rate, &take_profit_rules)?;
            if tracker.active_tier != group.active_tier {
                return Err(EngineFault::InvalidSnapshot);
            }
            aggregates.insert(
                AggregateId {
                    kind: AggregateKind::CrossSymbol,
                    id: group.id,
                },
                tracker,
            );
            cross_selections.insert(
                group.id,
                TargetSelection {
                    contract: selection.contract.clone(),
                    side: side(&selection.side)?,
                    loss_layers: selection.max_loss_layers,
                    candidate_digest: selection.candidate_digest.clone(),
                    selection_seed: selection.selection_seed,
                    candidate_material: selection.candidate_material.clone(),
                },
            );
            cross_plan_fingerprints.insert(
                group.id,
                CrossPlanFingerprint {
                    target_contract: group.target_contract.clone(),
                    target_side: side(&group.target_side)?,
                    target_reference_version: group.target_reference_version,
                    real_loss_layers: group.target_loss_layers,
                    selection_seed: selection.selection_seed,
                    candidate_digest: selection.candidate_digest.clone(),
                    candidate_material: selection.candidate_material.clone(),
                    selection_share: group.selection_share,
                    source_quantity: group.source_quantity,
                    source_contract_multiplier: group.source_contract_multiplier,
                    source_entry_price: group.source_entry_price,
                    source_notional_usdt: group.source_notional_usdt,
                    target_reference_quantity: group.target_reference_quantity,
                    target_reference_price: group.target_reference_price,
                    target_contract_multiplier: group.target_contract_multiplier,
                    raw_target_quantity: group.raw_target_quantity,
                    target_quantity: group.target_quantity,
                },
            );
        }
        Ok(Self {
            snapshot: Arc::new(snapshot),
            dependencies: Arc::new(dependencies),
            direct_dependencies: Arc::new(direct_dependencies),
            take_profit_rules,
            quotes: BTreeMap::new(),
            cycles,
            aggregates,
            cross_selections,
            cross_plan_fingerprints: Arc::new(cross_plan_fingerprints),
            retarget_dependencies: Arc::new(retarget_dependencies),
            last_receive_sequence: None,
        })
    }

    fn preserve_runtime_from(&mut self, previous: &Self) {
        self.preserve_runtime_excluding(previous, &BTreeSet::new());
    }

    fn preserve_trailing_trackers_from(&mut self, previous: &Self) {
        for (id, tracker) in &previous.cycles {
            if let Some(next) = self.cycles.get_mut(id) {
                *next = *tracker;
            }
        }
        for (id, tracker) in &previous.aggregates {
            if let Some(next) = self.aggregates.get_mut(id) {
                *next = *tracker;
            }
        }
    }

    fn runtime_snapshot_equivalent(&self, previous: &Self) -> bool {
        let mut current = self.snapshot.as_ref().clone();
        let prior = previous.snapshot.as_ref();
        current.config_version = prior.config_version;
        current.state_version = prior.state_version;
        current == *prior
    }

    fn refill_cancel_snapshot_equivalent(&self, previous: &Self) -> bool {
        let mut current = self.snapshot.as_ref().clone();
        let prior = previous.snapshot.as_ref();
        if current.state_version < prior.state_version {
            return false;
        }
        current.state_version = prior.state_version;
        let mut canceled = BTreeSet::new();
        for tracker in &mut current.cycle_trackers {
            let Some(old) = prior.cycle_trackers.iter().find(|old| old.id == tracker.id) else {
                return false;
            };
            if tracker == old {
                continue;
            }
            let Some(order_id) = old.rolling_base_refill_order_id else {
                return false;
            };
            if tracker.rolling_base_refill_order_id.is_some()
                || old.version.checked_add(1) != Some(tracker.version)
                || old.rolling_base_reference_version.checked_add(1)
                    != Some(tracker.rolling_base_reference_version)
                || !prior.pending_order_locks.iter().any(|order| {
                    order.id == order_id
                        && order.cycle_id == old.cycle_id
                        && order.purpose == "base_refill"
                        && !order.reduce_only
                })
            {
                return false;
            }
            let mut normalized = tracker.clone();
            normalized.rolling_base_refill_order_id = Some(order_id);
            normalized.rolling_base_reference_version = old.rolling_base_reference_version;
            normalized.version = old.version;
            if normalized != *old {
                return false;
            }
            *tracker = normalized;
            canceled.insert(order_id);
        }
        if canceled.is_empty() {
            return false;
        }
        let remaining = prior
            .pending_order_locks
            .iter()
            .filter(|order| !canceled.contains(&order.id))
            .cloned()
            .collect::<Vec<_>>();
        if current.pending_order_locks != remaining {
            return false;
        }
        current.pending_order_locks = prior.pending_order_locks.clone();
        // A fresh account audit may have a new row id, but inventory, prices,
        // position versions, references and every other strategy field must match.
        for position in &mut current.positions {
            if let Some(old) = prior.positions.iter().find(|old| old.id == position.id) {
                position.gate_observation_id = old.gate_observation_id;
            }
        }
        current == *prior
    }

    fn preserve_runtime_excluding(&mut self, previous: &Self, excluded_cycles: &BTreeSet<u64>) {
        self.quotes = previous
            .quotes
            .iter()
            .filter(|(contract, _)| self.snapshot.desired_contracts.contains(contract))
            .map(|(contract, quote)| (contract.clone(), *quote))
            .collect();
        self.last_receive_sequence = previous.last_receive_sequence;
        for (id, tracker) in &previous.cycles {
            if !excluded_cycles.contains(id)
                && let Some(next) = self.cycles.get_mut(id)
            {
                *next = *tracker;
            }
        }
        for (id, tracker) in &previous.aggregates {
            let fingerprint_unchanged = id.kind != AggregateKind::CrossSymbol
                || previous.cross_plan_fingerprints.get(&id.id)
                    == self.cross_plan_fingerprints.get(&id.id);
            if aggregate_version(&previous.snapshot, *id) == aggregate_version(&self.snapshot, *id)
                && fingerprint_unchanged
                && let Some(next) = self.aggregates.get_mut(id)
            {
                *next = *tracker;
            }
        }
        for (id, selection) in &previous.cross_selections {
            let aggregate_id = AggregateId {
                kind: AggregateKind::CrossSymbol,
                id: *id,
            };
            if aggregate_version(&previous.snapshot, aggregate_id)
                == aggregate_version(&self.snapshot, aggregate_id)
                && let Some(next) = self.cross_selections.get_mut(id)
            {
                *next = selection.clone();
            }
        }
    }
}

struct ProcessCheckpoint {
    quotes: BTreeMap<String, Option<QuoteState>>,
    cycles: BTreeMap<u64, Option<CycleRuntime>>,
    aggregates: BTreeMap<AggregateId, Option<TakeProfitTracker>>,
    last_receive_sequence: Option<u64>,
    snapshot_locks_len: usize,
    requires_resnapshot: bool,
    resnapshot_request: Option<ResnapshotRequest>,
    last_affected: Vec<AggregateId>,
}

#[derive(Clone)]
struct CandidateDraft {
    candidate: OrderCandidate,
    conflict: ConflictKey,
    scope: ResourceScope,
    position_id: u64,
    aggregate_binding: Option<AggregateCandidateBinding>,
}

#[derive(Clone, Default)]
pub struct StrategyEngine {
    state: Option<InstalledState>,
    pending: BTreeMap<String, PendingCandidate>,
    conflicts: BTreeMap<ConflictKey, BTreeSet<String>>,
    snapshot_locks: Vec<SnapshotLock>,
    requires_resnapshot: bool,
    resnapshot_request: Option<ResnapshotRequest>,
    aggregate_recovery: Option<AggregateRecovery>,
    last_affected: Vec<AggregateId>,
}

pub struct EngineAuditSnapshot {
    engine: StrategyEngine,
}

impl EngineAuditSnapshot {
    pub fn quote_audits(&self) -> Vec<EngineQuoteAudit> {
        self.engine.quote_audits()
    }

    pub fn strategy_audits(&self) -> Result<Vec<EngineStrategyAudit>, EngineFault> {
        self.engine.strategy_audits()
    }

    pub fn aggregate_audits(&self) -> Result<Vec<EngineAggregateAudit>, EngineFault> {
        self.engine.aggregate_audits()
    }
}

impl StrategyEngine {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn audit_snapshot(&self) -> EngineAuditSnapshot {
        EngineAuditSnapshot {
            engine: Self {
                state: self.state.clone(),
                ..Self::default()
            },
        }
    }

    pub fn install_snapshot(&mut self, snapshot: StateSnapshot) -> Result<(), EngineFault> {
        let previous = self.state.as_ref();
        let mut installed = InstalledState::install(snapshot)?;
        if let Some(previous) = previous
            && (installed.runtime_snapshot_equivalent(previous)
                || installed.refill_cancel_snapshot_equivalent(previous))
        {
            // Re-installing an equivalent authoritative snapshot within one
            // engine generation is a control-plane synchronization, not a
            // strategy restart. Keep quote-derived extrema so a callback
            // cannot be moved away while price is already retracing. A proven
            // no-inventory-change refill cancellation must keep that same peak
            // so the next quote can finish the exit instead of rearming a refill.
            installed.preserve_trailing_trackers_from(previous);
        }
        if let Some(recovery) = &self.aggregate_recovery
            && !recovery.satisfied_by(&installed.snapshot)
        {
            return Err(EngineFault::InvalidSnapshot);
        }
        if let Some(request) = &self.resnapshot_request
            && request.reason == "cross_symbol_transition"
            && !cross_transition_satisfied(request, &installed.snapshot)?
        {
            return Err(EngineFault::InvalidSnapshot);
        }
        self.state = Some(installed);
        self.pending.clear();
        self.conflicts.clear();
        self.snapshot_locks.clear();
        self.requires_resnapshot = false;
        self.resnapshot_request = None;
        self.aggregate_recovery = None;
        self.last_affected.clear();
        self.install_durable_locks()?;
        Ok(())
    }

    pub fn replace_config(&mut self, snapshot: StateSnapshot) -> Result<(), EngineFault> {
        if self.requires_resnapshot || self.resnapshot_request.is_some() {
            return Err(EngineFault::ResnapshotRequired);
        }
        let (previous_generation, previous_group_id, current_config, current_state) = {
            let previous = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
            (
                previous.snapshot.engine_generation.clone(),
                previous.snapshot.strategy_group_id,
                previous.snapshot.config_version,
                previous.snapshot.state_version,
            )
        };
        if snapshot.engine_generation != previous_generation
            || snapshot.strategy_group_id != previous_group_id
        {
            return Err(EngineFault::StaleGeneration);
        }
        let (Some(expected_config), Some(expected_state)) =
            (current_config.checked_add(1), current_state.checked_add(1))
        else {
            self.latch_resnapshot_fault(EngineFault::VersionGap)?;
            return Err(EngineFault::VersionGap);
        };
        if snapshot.config_version < expected_config || snapshot.state_version < expected_state {
            return Err(EngineFault::VersionRollback);
        }
        if snapshot.config_version > expected_config || snapshot.state_version > expected_state {
            self.latch_resnapshot_fault(EngineFault::VersionGap)?;
            return Err(EngineFault::VersionGap);
        }
        let previous = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        let old_versions = previous
            .snapshot
            .positions
            .iter()
            .map(|position| (position.id, position.position_version))
            .collect::<BTreeMap<_, _>>();
        if snapshot.positions.iter().any(|position| {
            old_versions
                .get(&position.id)
                .is_some_and(|version| *version != position.position_version)
        }) {
            return Err(EngineFault::CandidateConflict);
        }
        let mut replacement = InstalledState::install(snapshot)?;
        replacement.preserve_runtime_from(previous);
        self.state = Some(replacement);
        self.install_durable_locks()?;
        Ok(())
    }

    pub fn process_batch(
        &mut self,
        events: Vec<BboEvent>,
    ) -> Result<Vec<OrderCandidate>, EngineFault> {
        if self.requires_resnapshot {
            return Err(EngineFault::ResnapshotRequired);
        }
        let checkpoint = self.process_checkpoint(&events)?;
        let mut inserted_candidates = Vec::new();
        match self.process_batch_inner(events, &mut inserted_candidates) {
            Ok(candidates) => Ok(candidates),
            Err(error) => {
                self.restore_process_checkpoint(checkpoint, &inserted_candidates)?;
                if !matches!(
                    error,
                    EngineFault::NotInstalled | EngineFault::ResnapshotRequired
                ) {
                    self.latch_resnapshot_fault(error)?;
                }
                Err(error)
            }
        }
    }

    fn process_checkpoint(&self, events: &[BboEvent]) -> Result<ProcessCheckpoint, EngineFault> {
        let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        let mut quotes = BTreeMap::new();
        let mut cycles = BTreeMap::new();
        let mut aggregates = BTreeMap::new();
        for event in events {
            let contract = event.contract.as_str();
            quotes
                .entry(contract.to_owned())
                .or_insert_with(|| state.quotes.get(contract).copied());
            for cycle_id in state
                .direct_dependencies
                .get(contract)
                .into_iter()
                .flatten()
            {
                let runtime = state.cycles.get(cycle_id).copied();
                cycles.entry(*cycle_id).or_insert(runtime);
            }
            for aggregate_id in state.dependencies.affected(contract).iter().chain(
                state
                    .retarget_dependencies
                    .get(contract)
                    .into_iter()
                    .flatten(),
            ) {
                let tracker = state.aggregates.get(aggregate_id).copied();
                aggregates.entry(*aggregate_id).or_insert(tracker);
            }
        }
        Ok(ProcessCheckpoint {
            quotes,
            cycles,
            aggregates,
            last_receive_sequence: state.last_receive_sequence,
            snapshot_locks_len: self.snapshot_locks.len(),
            requires_resnapshot: self.requires_resnapshot,
            resnapshot_request: self.resnapshot_request.clone(),
            last_affected: self.last_affected.clone(),
        })
    }

    fn restore_process_checkpoint(
        &mut self,
        checkpoint: ProcessCheckpoint,
        inserted_candidates: &[String],
    ) -> Result<(), EngineFault> {
        for candidate_id in inserted_candidates.iter().rev() {
            self.release_candidate(candidate_id)?;
        }
        let state = self.state.as_mut().ok_or(EngineFault::NotInstalled)?;
        for (contract, quote) in checkpoint.quotes {
            match quote {
                Some(quote) => {
                    state.quotes.insert(contract, quote);
                }
                None => {
                    state.quotes.remove(&contract);
                }
            }
        }
        for (cycle_id, runtime) in checkpoint.cycles {
            match runtime {
                Some(runtime) => {
                    state.cycles.insert(cycle_id, runtime);
                }
                None => {
                    state.cycles.remove(&cycle_id);
                }
            }
        }
        for (aggregate_id, tracker) in checkpoint.aggregates {
            match tracker {
                Some(tracker) => {
                    state.aggregates.insert(aggregate_id, tracker);
                }
                None => {
                    state.aggregates.remove(&aggregate_id);
                }
            }
        }
        state.last_receive_sequence = checkpoint.last_receive_sequence;
        self.snapshot_locks.truncate(checkpoint.snapshot_locks_len);
        self.requires_resnapshot = checkpoint.requires_resnapshot;
        self.resnapshot_request = checkpoint.resnapshot_request;
        self.last_affected = checkpoint.last_affected;
        Ok(())
    }

    /// Installs the latest public quotes needed to make an execution generation
    /// ready without evaluating strategy triggers for startup market data.
    pub fn seed_quotes(&mut self, mut events: Vec<BboEvent>) -> Result<(), EngineFault> {
        events.sort_by_key(|event| event.receive_sequence);
        let mut working = self.clone();
        if working.requires_resnapshot {
            return Err(EngineFault::ResnapshotRequired);
        }
        if working.state.is_none() {
            return Err(EngineFault::NotInstalled);
        }
        for event in events {
            let result = working.accept_quote(&event).and_then(|_| {
                working.reconcile_seeded_take_profit_bases(event.contract.as_str())
            });
            if let Err(error) = result {
                if !matches!(
                    error,
                    EngineFault::NotInstalled | EngineFault::ResnapshotRequired
                ) {
                    self.latch_resnapshot_fault(error)?;
                }
                return Err(error);
            }
        }
        working.last_affected.clear();
        *self = working;
        Ok(())
    }

    fn reconcile_seeded_take_profit_bases(&mut self, contract: &str) -> Result<(), EngineFault> {
        let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        let mut plans = Vec::new();
        for run in state.snapshot.runs.iter().filter(|run| run.contract == contract) {
            let metadata = state.snapshot.contracts.iter()
                .find(|metadata| metadata.contract == contract)
                .ok_or(EngineFault::InvalidSnapshot)?;
            for cycle in state.snapshot.cycles.iter()
                .filter(|cycle| cycle.run_id == run.id && cycle.status != "complete")
            {
                let batches = self.active_batches(cycle.id)?;
                if batches.is_empty() {
                    continue;
                }
                let basis = self.take_profit_plan(run, cycle, metadata, &batches)?
                    .map(|plan| StrategyTakeProfitBasis {
                        average: plan.average,
                        quantity: plan.quantity,
                        layer: plan.layer,
                        share: plan.share,
                    });
                plans.push((run.clone(), cycle.clone(), basis));
            }
        }
        for (run, cycle, basis) in plans {
            // Seeding may invalidate a restored peak, but must never advance it
            // or evaluate a trigger before this generation is ready.
            self.reconcile_take_profit_basis(&run, &cycle, basis)?;
        }
        Ok(())
    }

    pub fn quote_audits(&self) -> Vec<EngineQuoteAudit> {
        self.state
            .as_ref()
            .map(|state| {
                state
                    .quotes
                    .iter()
                    .map(|(contract, quote)| EngineQuoteAudit {
                        contract: contract.clone(),
                        bid: quote.bid,
                        ask: quote.ask,
                        received_at: quote.received_at,
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Returns current, reconstructable trigger state for every installed side.
    /// This is health telemetry only; strategy decisions continue to use the
    /// same runtime trackers in the evaluation path above.
    pub fn strategy_audits(&self) -> Result<Vec<EngineStrategyAudit>, EngineFault> {
        let Some(state) = self.state.as_ref() else {
            return Ok(Vec::new());
        };
        let mut audits = Vec::new();
        for cycle in &state.snapshot.cycles {
            if cycle.status == "complete" {
                continue;
            }
            let run = state
                .snapshot
                .runs
                .iter()
                .find(|run| run.id == cycle.run_id)
                .ok_or(EngineFault::InvalidSnapshot)?;
            let runtime = state
                .cycles
                .get(&cycle.id)
                .ok_or(EngineFault::InvalidSnapshot)?;
            let metadata = state
                .snapshot
                .contracts
                .iter()
                .find(|metadata| metadata.contract == run.contract)
                .ok_or(EngineFault::InvalidSnapshot)?;
            let cycle_side = side(&cycle.side)?;
            let batches = self.active_batches(cycle.id)?;
            let dynamic_layer = match state.quotes.get(&run.contract).copied() {
                Some(quote) if !batches.is_empty() => {
                    let close = operation_price(cycle_side, true, quote.bid, quote.ask);
                    Some(self.cycle_price_depth(run, cycle, &batches, close)?)
                }
                Some(_) => Some(0),
                None => None,
            };
            let take_profit_callback_price = match runtime.take_profit.trigger_rate {
                Some(trigger) => self
                    .take_profit_plan(run, cycle, metadata, &batches)?
                    .and_then(|plan| {
                        trigger_price_for_rate(cycle_side, plan.average, trigger).ok()
                    }),
                None => None,
            };
            audits.push(EngineStrategyAudit {
                contract: run.contract.clone(),
                side: cycle.side.clone(),
                dynamic_layer,
                replenishment_armed: runtime.replenishment.armed,
                replenishment_peak: runtime.replenishment.extremum_price,
                replenishment_callback_price: runtime.replenishment.target_price,
                take_profit_tier: runtime.take_profit.active_tier,
                take_profit_peak_rate: runtime.take_profit.peak_rate,
                take_profit_callback_price,
                take_profit_basis_layer: runtime.take_profit_basis
                    .filter(|basis| basis.share.is_some())
                    .map(|basis| basis.layer),
            });
        }
        audits.sort_by(|left, right| {
            (&left.contract, &left.side).cmp(&(&right.contract, &right.side))
        });
        Ok(audits)
    }

    /// Returns the current in-memory tracker and latest quote-derived metric
    /// for same-symbol and cross-symbol aggregate exits.
    pub fn aggregate_audits(&self) -> Result<Vec<EngineAggregateAudit>, EngineFault> {
        let Some(state) = self.state.as_ref() else {
            return Ok(Vec::new());
        };
        let mut audits = Vec::new();
        for group in &state.snapshot.same_symbol_aggregate_groups {
            let id = AggregateId {
                kind: AggregateKind::SameSymbol,
                id: group.id,
            };
            let tracker = state
                .aggregates
                .get(&id)
                .copied()
                .ok_or(EngineFault::InvalidSnapshot)?;
            let run = state
                .snapshot
                .runs
                .iter()
                .find(|run| run.id == group.run_id)
                .ok_or(EngineFault::InvalidSnapshot)?;
            let source_side = side(&group.initiator_side)?;
            let current_rate = state
                .quotes
                .get(&run.contract)
                .map(|quote| {
                    profit_rate(
                        source_side,
                        group.virtual_price,
                        operation_price(source_side, true, quote.bid, quote.ask),
                    )
                })
                .transpose()?;
            let callback_price = tracker
                .trigger_rate
                .map(|trigger| trigger_price_for_rate(source_side, group.virtual_price, trigger))
                .transpose()?;
            audits.push(EngineAggregateAudit {
                kind: "same_symbol".to_owned(),
                aggregate_group_id: group.id,
                source_contract: run.contract.clone(),
                source_side: group.initiator_side.clone(),
                target_contract: run.contract.clone(),
                target_side: match source_side {
                    Side::Long => "short".to_owned(),
                    Side::Short => "long".to_owned(),
                },
                current_rate,
                dynamic_layer: group.total_layer_count,
                selection_share: group.selection_share,
                active_tier: tracker.active_tier,
                peak_rate: tracker.peak_rate,
                trigger_rate: tracker.trigger_rate,
                callback_price,
            });
        }
        for group in &state.snapshot.cross_symbol_aggregate_groups {
            let id = AggregateId {
                kind: AggregateKind::CrossSymbol,
                id: group.id,
            };
            let tracker = state
                .aggregates
                .get(&id)
                .copied()
                .ok_or(EngineFault::InvalidSnapshot)?;
            let fingerprint = state
                .cross_plan_fingerprints
                .get(&group.id)
                .ok_or(EngineFault::InvalidSnapshot)?;
            let size_step = state
                .snapshot
                .contracts
                .iter()
                .find(|metadata| metadata.contract == fingerprint.target_contract)
                .map(|metadata| metadata.quantity_step)
                .ok_or(EngineFault::InvalidSnapshot)?;
            let formula = CombinedPnlFormula::install(CrossSymbolPlanSnapshot {
                source_side: side(&group.source_side)?,
                source_quantity: fingerprint.source_quantity,
                source_contract_multiplier: fingerprint.source_contract_multiplier,
                source_tail_fill_price: fingerprint.source_entry_price,
                target_contract: fingerprint.target_contract.clone(),
                target_side: fingerprint.target_side,
                target_contract_multiplier: fingerprint.target_contract_multiplier,
                target_reference_price: fingerprint.target_reference_price,
                real_target_layer: fingerprint.real_loss_layers,
                size_step,
                source_notional_usdt: fingerprint.source_notional_usdt,
                selection_share: fingerprint.selection_share,
                raw_target_quantity: fingerprint.raw_target_quantity,
                target_quantity: fingerprint.target_quantity,
                selection_seed: fingerprint.selection_seed,
                candidate_digest: fingerprint.candidate_digest.clone(),
                selection_candidates: parse_target_identity_material(
                    &fingerprint.candidate_material,
                )?,
            })?;
            let current_rate = match (
                state.quotes.get(&group.source_contract),
                state.quotes.get(&fingerprint.target_contract),
            ) {
                (Some(source), Some(target)) => Some(
                    cross_calculation_evidence(
                        &formula,
                        executable_close(side(&group.source_side)?, source.bid, source.ask)?,
                        executable_close(fingerprint.target_side, target.bid, target.ask)?,
                    )?
                    .rate,
                ),
                _ => None,
            };
            audits.push(EngineAggregateAudit {
                kind: "cross_symbol".to_owned(),
                aggregate_group_id: group.id,
                source_contract: group.source_contract.clone(),
                source_side: group.source_side.clone(),
                target_contract: fingerprint.target_contract.clone(),
                target_side: match fingerprint.target_side {
                    Side::Long => "long".to_owned(),
                    Side::Short => "short".to_owned(),
                },
                current_rate,
                dynamic_layer: fingerprint.real_loss_layers,
                selection_share: fingerprint.selection_share,
                active_tier: tracker.active_tier,
                peak_rate: tracker.peak_rate,
                trigger_rate: tracker.trigger_rate,
                callback_price: None,
            });
        }
        audits.sort_by(|left, right| {
            (&left.kind, left.aggregate_group_id).cmp(&(&right.kind, right.aggregate_group_id))
        });
        Ok(audits)
    }

    fn process_batch_inner(
        &mut self,
        events: Vec<BboEvent>,
        inserted_candidates: &mut Vec<String>,
    ) -> Result<Vec<OrderCandidate>, EngineFault> {
        if self.requires_resnapshot {
            return Err(EngineFault::ResnapshotRequired);
        }
        if self.state.is_none() {
            return Err(EngineFault::NotInstalled);
        }
        self.last_affected.clear();
        let mut result = Vec::new();
        for event in events {
            let changed = self.accept_quote(&event)?;
            if !changed {
                continue;
            }
            let affected = self
                .state
                .as_ref()
                .ok_or(EngineFault::NotInstalled)?
                .dependencies
                .affected(event.contract.as_str())
                .to_vec();
            let mut affected = affected;
            for id in self
                .state
                .as_ref()
                .ok_or(EngineFault::NotInstalled)?
                .retarget_dependencies
                .get(event.contract.as_str())
                .into_iter()
                .flatten()
            {
                if !affected.contains(id) {
                    affected.push(*id);
                }
            }
            affected.sort();
            let mut aggregate_drafts = Vec::new();
            for id in affected {
                if self.last_affected.last().is_none_or(|last| *last != id)
                    && !self.last_affected.contains(&id)
                {
                    self.last_affected.push(id);
                }
                aggregate_drafts.extend(self.evaluate_aggregate(id, &event)?);
            }
            let aggregate_drafts =
                self.replace_reduction_with_base_refill_cancel(aggregate_drafts, &event)?;
            let mut accepted = self.freeze_drafts(aggregate_drafts)?;
            if accepted.is_empty() && self.resnapshot_request.is_none() {
                let direct = self.evaluate_direct(&event)?;
                let direct = self.replace_reduction_with_base_refill_cancel(direct, &event)?;
                accepted.extend(self.freeze_drafts(direct)?);
            }
            inserted_candidates.extend(
                accepted
                    .iter()
                    .map(|candidate| candidate.candidate_id.clone()),
            );
            result.extend(accepted);
        }
        Ok(result)
    }

    pub fn apply_dispatch_result(&mut self, update: DispatchUpdate) -> Result<(), EngineFault> {
        self.validate_generation(&update.engine_generation)?;
        if self.requires_resnapshot {
            return Err(EngineFault::ResnapshotRequired);
        }
        let pending = self
            .pending
            .get_mut(&update.candidate_id)
            .ok_or(EngineFault::UnknownCandidate)?;
        match update.outcome {
            DispatchOutcome::Prepared => {
                if pending.aggregate_binding.is_some() {
                    return Err(EngineFault::CandidateConflict);
                }
                let intent = checked_identity(update.intent_id.as_deref())?;
                if pending
                    .intent_id
                    .as_deref()
                    .is_some_and(|known| known != intent)
                {
                    return Err(EngineFault::IntentIdentity);
                }
                if !matches!(
                    pending.phase,
                    PendingPhase::Candidate | PendingPhase::Prepared
                ) {
                    return Err(EngineFault::CandidateConflict);
                }
                pending.intent_id = Some(intent.to_owned());
                pending.phase = PendingPhase::Prepared;
            }
            DispatchOutcome::Submitted => {
                let intent = checked_identity(update.intent_id.as_deref())?;
                if pending.intent_id.as_deref() != Some(intent) {
                    return Err(EngineFault::IntentIdentity);
                }
                if !matches!(
                    pending.phase,
                    PendingPhase::Prepared | PendingPhase::Submitted
                ) {
                    return Err(EngineFault::CandidateConflict);
                }
                if pending.aggregate_binding.as_ref().is_some_and(|binding| {
                    binding
                        .allocations
                        .iter()
                        .any(|allocation| allocation.allocation_id.is_none())
                }) {
                    return Err(EngineFault::CandidateConflict);
                }
                pending.phase = PendingPhase::Submitted;
            }
            DispatchOutcome::Unknown => {
                let intent = checked_identity(update.intent_id.as_deref())?;
                if pending.intent_id.as_deref() != Some(intent) {
                    return Err(EngineFault::IntentIdentity);
                }
                if !matches!(
                    pending.phase,
                    PendingPhase::Prepared | PendingPhase::Submitted | PendingPhase::Unknown
                ) {
                    return Err(EngineFault::CandidateConflict);
                }
                pending.phase = PendingPhase::Unknown;
            }
            DispatchOutcome::ReconciledNoFill => {
                let intent = checked_identity(update.intent_id.as_deref())?;
                if pending.intent_id.as_deref() != Some(intent) {
                    return Err(EngineFault::IntentIdentity);
                }
                if !matches!(
                    pending.phase,
                    PendingPhase::Submitted | PendingPhase::Unknown
                ) {
                    return Err(EngineFault::CandidateConflict);
                }
                let ConflictKey::Aggregate(id) = pending.conflict else {
                    return Err(EngineFault::CandidateConflict);
                };
                let binding = pending
                    .aggregate_binding
                    .clone()
                    .ok_or(EngineFault::CandidateConflict)?;
                let scope = pending.scope.clone();
                self.latch_aggregate_recovery(
                    id,
                    &scope,
                    AggregateRecoveryRequirement::ReconciledNoFill {
                        candidate_id: update.candidate_id,
                        binding,
                    },
                )?;
            }
            DispatchOutcome::Rejected | DispatchOutcome::DefinitiveFailure => {
                let is_aggregate = matches!(pending.conflict, ConflictKey::Aggregate(_));
                if update.outcome == DispatchOutcome::DefinitiveFailure
                    && (is_aggregate
                        || matches!(
                            pending.phase,
                            PendingPhase::Submitted | PendingPhase::Unknown
                        ))
                {
                    if pending.phase != PendingPhase::Candidate {
                        let intent = checked_identity(update.intent_id.as_deref())?;
                        if pending.intent_id.as_deref() != Some(intent) {
                            return Err(EngineFault::IntentIdentity);
                        }
                    }
                    let recovery = match pending.conflict {
                        ConflictKey::Aggregate(id) => Some((id, pending.scope.clone())),
                        ConflictKey::Cycle(_) => None,
                    };
                    if let Some((id, scope)) = recovery {
                        let requirement = if matches!(
                            pending.phase,
                            PendingPhase::Submitted | PendingPhase::Unknown
                        ) {
                            AggregateRecoveryRequirement::RootRemoval
                        } else {
                            AggregateRecoveryRequirement::RootAdvance
                        };
                        self.latch_aggregate_recovery(id, &scope, requirement)?;
                    } else {
                        self.latch_resnapshot_fault(EngineFault::CandidateConflict)?;
                    }
                    return Ok(());
                }
                if matches!(
                    pending.phase,
                    PendingPhase::Submitted | PendingPhase::Unknown
                ) {
                    let intent = checked_identity(update.intent_id.as_deref())?;
                    if pending.intent_id.as_deref() != Some(intent) {
                        return Err(EngineFault::IntentIdentity);
                    }
                    return Err(EngineFault::CandidateConflict);
                }
                if pending.phase == PendingPhase::Prepared {
                    let intent = checked_identity(update.intent_id.as_deref())?;
                    if pending.intent_id.as_deref() != Some(intent) {
                        return Err(EngineFault::IntentIdentity);
                    }
                } else if let Some(intent) = update.intent_id.as_deref() {
                    checked_identity(Some(intent))?;
                }
                self.release_candidate(&update.candidate_id)?;
            }
        }
        Ok(())
    }

    pub fn apply_candidate_prepared(
        &mut self,
        engine_generation: &str,
        prepared: CandidatePrepared,
    ) -> Result<(), EngineFault> {
        self.validate_generation(engine_generation)?;
        if self.requires_resnapshot {
            return Err(EngineFault::ResnapshotRequired);
        }
        prepared
            .validate()
            .map_err(|_| EngineFault::CandidateConflict)?;
        let pending = self
            .pending
            .get(&prepared.candidate_id)
            .ok_or(EngineFault::UnknownCandidate)?
            .clone();
        if pending.candidate.trigger_identity != prepared.trigger_identity
            || !matches!(
                pending.phase,
                PendingPhase::Candidate | PendingPhase::Prepared
            )
        {
            return Err(EngineFault::CandidateConflict);
        }
        let intent = checked_identity(Some(&prepared.intent_id))?;
        if pending
            .intent_id
            .as_deref()
            .is_some_and(|known| known != intent)
        {
            return Err(EngineFault::IntentIdentity);
        }

        let mut aggregate_binding = pending.aggregate_binding.clone();
        match &mut aggregate_binding {
            None if !prepared.aggregate_allocations.is_empty() => {
                return Err(EngineFault::CandidateConflict);
            }
            None => {}
            Some(binding) => {
                if prepared.aggregate_allocations.len() != binding.allocations.len() {
                    return Err(EngineFault::CandidateConflict);
                }
                let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
                for allocation in &mut binding.allocations {
                    let proof = prepared
                        .aggregate_allocations
                        .iter()
                        .find(|proof| proof.batch_id == allocation.batch_id)
                        .ok_or(EngineFault::CandidateConflict)?;
                    let id_is_available = match binding.aggregate.kind {
                        AggregateKind::SameSymbol => {
                            state.snapshot.same_symbol_allocations.iter().all(|row| {
                                row.id != proof.allocation_id
                                    || allocation.allocation_id == Some(row.id)
                            })
                        }
                        AggregateKind::CrossSymbol => {
                            state.snapshot.cross_symbol_allocations.iter().all(|row| {
                                row.id != proof.allocation_id
                                    || allocation.allocation_id == Some(row.id)
                            })
                        }
                    };
                    if proof.kind != aggregate_kind_name(binding.aggregate.kind)
                        || proof.aggregate_group_id != binding.aggregate.id
                        || proof.candidate_id != pending.candidate.candidate_id
                        || proof.trigger_identity != pending.candidate.trigger_identity
                        || proof.role != binding.role
                        || proof.intent_id != intent
                        || allocation
                            .allocation_id
                            .is_some_and(|id| proof.allocation_id != id)
                        || !id_is_available
                    {
                        return Err(EngineFault::CandidateConflict);
                    }
                    allocation.allocation_id = Some(proof.allocation_id);
                }
            }
        }

        let pending = self
            .pending
            .get_mut(&prepared.candidate_id)
            .ok_or(EngineFault::UnknownCandidate)?;
        pending.intent_id = Some(intent.to_owned());
        pending.phase = PendingPhase::Prepared;
        pending.aggregate_binding = aggregate_binding;
        Ok(())
    }

    pub fn apply_fill(&mut self, update: FillUpdate) -> Result<(), EngineFault> {
        self.validate_generation(&update.engine_generation)?;
        if self.requires_resnapshot {
            return Err(EngineFault::ResnapshotRequired);
        }
        let pending = self
            .pending
            .get(&update.candidate_id)
            .ok_or(EngineFault::UnknownCandidate)?
            .clone();
        let intent = checked_identity(Some(&update.intent_id))?;
        if pending.position_id != update.position_id || pending.intent_id.as_deref() != Some(intent)
        {
            return Err(EngineFault::IntentIdentity);
        }
        if let ConflictKey::Aggregate(id) = pending.conflict {
            let proof = match self.validate_aggregate_fill(&update, &pending) {
                Ok(proof) => proof,
                Err(error) => {
                    self.latch_resnapshot_fault(error)?;
                    return Err(error);
                }
            };
            self.latch_aggregate_recovery(
                id,
                &pending.scope,
                AggregateRecoveryRequirement::ObservedFill(Box::new(proof)),
            )?;
            return Ok(());
        }
        let (current_position_version, current_state_version) = {
            let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
            let current_position = state
                .snapshot
                .positions
                .iter()
                .find(|position| position.id == update.position_id)
                .ok_or(EngineFault::CandidateConflict)?;
            (
                current_position.position_version,
                state.snapshot.state_version,
            )
        };
        let (Some(expected_position), Some(expected_state)) = (
            current_position_version.checked_add(1),
            current_state_version.checked_add(1),
        ) else {
            self.latch_resnapshot_fault(EngineFault::VersionGap)?;
            return Err(EngineFault::VersionGap);
        };
        if update.position_version < expected_position || update.state_version < expected_state {
            self.latch_resnapshot_fault(EngineFault::VersionRollback)?;
            return Err(EngineFault::VersionRollback);
        }
        if update.position_version > expected_position || update.state_version > expected_state {
            self.latch_resnapshot_fault(EngineFault::VersionGap)?;
            return Err(EngineFault::VersionGap);
        }

        let Some(position) = &update.position else {
            self.latch_resnapshot_fault(EngineFault::CandidateConflict)?;
            return Err(EngineFault::CandidateConflict);
        };
        if position.id != update.position_id || position.position_version != update.position_version
        {
            self.latch_resnapshot_fault(EngineFault::CandidateConflict)?;
            return Err(EngineFault::CandidateConflict);
        }
        if let Err(error) = self.install_fill_state(&update, &pending.purpose) {
            self.latch_resnapshot_fault(error)?;
            return Err(error);
        }
        if update.terminal {
            self.release_candidate(&update.candidate_id)?;
        }
        Ok(())
    }

    pub fn engine_generation(&self) -> Option<&str> {
        self.state
            .as_ref()
            .map(|state| state.snapshot.engine_generation.as_str())
    }

    pub fn requires_resnapshot(&self) -> bool {
        self.requires_resnapshot
    }

    pub fn resnapshot_request(&self) -> Option<&ResnapshotRequest> {
        self.resnapshot_request.as_ref()
    }

    pub fn pending_candidate_ids(&self) -> Vec<String> {
        self.pending.keys().cloned().collect()
    }

    pub fn last_affected_aggregates(&self) -> &[AggregateId] {
        &self.last_affected
    }

    fn validate_generation(&self, generation: &str) -> Result<(), EngineFault> {
        let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        if state.snapshot.engine_generation != generation {
            return Err(EngineFault::StaleGeneration);
        }
        Ok(())
    }

    fn install_fill_state(
        &mut self,
        update: &FillUpdate,
        purpose: &str,
    ) -> Result<(), EngineFault> {
        let previous = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        let mut snapshot = previous.snapshot.as_ref().clone();
        snapshot.state_version = update.state_version;
        let replacement = update
            .position
            .clone()
            .ok_or(EngineFault::CandidateConflict)?;
        let run_id = replacement.run_id;
        let position_id = replacement.id;
        let replacement_cycle_ids = update
            .cycles
            .iter()
            .map(|cycle| cycle.id)
            .collect::<BTreeSet<_>>();
        if replacement_cycle_ids.len() != update.cycles.len() {
            return Err(EngineFault::CandidateConflict);
        }
        let previous_cycle_ids = previous
            .snapshot
            .cycles
            .iter()
            .filter(|cycle| cycle.run_id == run_id)
            .map(|cycle| cycle.id)
            .collect::<BTreeSet<_>>();
        let tracker_cycle_ids = update
            .cycle_trackers
            .iter()
            .map(|tracker| tracker.cycle_id)
            .collect::<BTreeSet<_>>();
        if tracker_cycle_ids != replacement_cycle_ids
            || update.cycles.iter().any(|cycle| cycle.run_id != run_id)
            || update
                .virtual_batches
                .iter()
                .any(|batch| !replacement_cycle_ids.contains(&batch.cycle_id))
            || (!update.terminal && replacement_cycle_ids != previous_cycle_ids)
        {
            return Err(EngineFault::CandidateConflict);
        }
        for cycle in &update.cycles {
            if let Some(old) = previous
                .snapshot
                .cycles
                .iter()
                .find(|old| old.id == cycle.id)
            {
                validate_record_transition(old, old.version, cycle, cycle.version)?;
            } else if cycle.version != 1 {
                return Err(EngineFault::VersionGap);
            }
        }
        for tracker in &update.cycle_trackers {
            if let Some(old) = previous
                .snapshot
                .cycle_trackers
                .iter()
                .find(|old| old.cycle_id == tracker.cycle_id)
            {
                if tracker.id != old.id {
                    return Err(EngineFault::CandidateConflict);
                }
                validate_record_transition(old, old.version, tracker, tracker.version)?;
            } else if tracker.version != 1 {
                return Err(EngineFault::VersionGap);
            }
        }
        let old_batches = previous
            .snapshot
            .virtual_batches
            .iter()
            .filter(|batch| previous_cycle_ids.contains(&batch.cycle_id))
            .map(|batch| (batch.id, batch))
            .collect::<BTreeMap<_, _>>();
        let new_batch_ids = update
            .virtual_batches
            .iter()
            .map(|batch| batch.id)
            .collect::<BTreeSet<_>>();
        if new_batch_ids.len() != update.virtual_batches.len()
            || (!update.terminal
                && old_batches
                    .keys()
                    .any(|batch_id| !new_batch_ids.contains(batch_id)))
        {
            return Err(EngineFault::CandidateConflict);
        }
        for batch in &update.virtual_batches {
            if let Some(old) = old_batches.get(&batch.id)
                && (batch.cycle_id != old.cycle_id
                    || batch.sequence_no != old.sequence_no
                    || batch.layer_no != old.layer_no
                    || batch.source_order_id != old.source_order_id)
            {
                return Err(EngineFault::CandidateConflict);
            }
        }
        match purpose {
            "take_profit" | "cross_take_profit" => {
                if update
                    .virtual_batches
                    .iter()
                    .any(|batch| !old_batches.contains_key(&batch.id))
                {
                    return Err(EngineFault::CandidateConflict);
                }
                for batch in &update.virtual_batches {
                    let old = old_batches
                        .get(&batch.id)
                        .ok_or(EngineFault::CandidateConflict)?;
                    if batch.original_quantity != old.original_quantity
                        || batch.average_price != old.average_price
                        || batch.remaining_quantity > old.remaining_quantity
                    {
                        return Err(EngineFault::CandidateConflict);
                    }
                }
            }
            "initial" | "replenishment" => {
                if old_batches.values().any(|old| {
                    update
                        .virtual_batches
                        .iter()
                        .find(|batch| batch.id == old.id)
                        != Some(*old)
                }) {
                    return Err(EngineFault::CandidateConflict);
                }
            }
            "base_refill" => {
                if new_batch_ids.len() != old_batches.len()
                    || update
                        .virtual_batches
                        .iter()
                        .any(|batch| !old_batches.contains_key(&batch.id))
                {
                    return Err(EngineFault::CandidateConflict);
                }
                let rolling_ids = previous
                    .snapshot
                    .cycle_trackers
                    .iter()
                    .filter(|tracker| previous_cycle_ids.contains(&tracker.cycle_id))
                    .filter_map(|tracker| tracker.rolling_base_batch_id)
                    .collect::<BTreeSet<_>>();
                for batch in &update.virtual_batches {
                    let old = old_batches
                        .get(&batch.id)
                        .ok_or(EngineFault::CandidateConflict)?;
                    if rolling_ids.contains(&batch.id) {
                        let original_delta = batch
                            .original_quantity
                            .checked_sub(old.original_quantity)
                            .map_err(|_| EngineFault::CandidateConflict)?;
                        let remaining_delta = batch
                            .remaining_quantity
                            .checked_sub(old.remaining_quantity)
                            .map_err(|_| EngineFault::CandidateConflict)?;
                        if original_delta != remaining_delta {
                            return Err(EngineFault::CandidateConflict);
                        }
                    } else if batch != *old {
                        return Err(EngineFault::CandidateConflict);
                    }
                }
            }
            _ => return Err(EngineFault::CandidateConflict),
        }
        *snapshot
            .positions
            .iter_mut()
            .find(|position| position.id == position_id)
            .ok_or(EngineFault::CandidateConflict)? = replacement;
        snapshot
            .runs
            .iter_mut()
            .find(|run| run.id == run_id)
            .ok_or(EngineFault::CandidateConflict)?
            .position_version = update.position_version;
        snapshot.cycles.retain(|cycle| cycle.run_id != run_id);
        snapshot.cycles.extend(update.cycles.clone());
        snapshot.cycles.sort_by_key(|cycle| cycle.id);
        snapshot
            .cycle_trackers
            .retain(|tracker| !previous_cycle_ids.contains(&tracker.cycle_id));
        snapshot
            .cycle_trackers
            .extend(update.cycle_trackers.clone());
        snapshot.cycle_trackers.sort_by_key(|tracker| tracker.id);
        snapshot
            .virtual_batches
            .retain(|batch| !previous_cycle_ids.contains(&batch.cycle_id));
        snapshot
            .virtual_batches
            .extend(update.virtual_batches.clone());
        snapshot.virtual_batches.sort_by_key(|batch| batch.id);
        apply_aggregate_fill_records(&mut snapshot, &previous.snapshot, update)?;
        let mut installed = InstalledState::install(snapshot)?;
        let mut affected = previous_cycle_ids;
        affected.extend(replacement_cycle_ids);
        installed.preserve_runtime_excluding(previous, &affected);
        self.state = Some(installed);
        Ok(())
    }

    fn validate_aggregate_fill(
        &self,
        update: &FillUpdate,
        pending: &PendingCandidate,
    ) -> Result<AggregateFillProof, EngineFault> {
        let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        let current_position = state
            .snapshot
            .positions
            .iter()
            .find(|position| position.id == update.position_id)
            .ok_or(EngineFault::CandidateConflict)?;
        if current_position
            .position_version
            .checked_add(1)
            .is_none_or(|expected| expected != update.position_version)
            || state
                .snapshot
                .state_version
                .checked_add(1)
                .is_none_or(|expected| expected != update.state_version)
            || update.position.as_ref().is_none_or(|position| {
                position.id != update.position_id
                    || position.position_version != update.position_version
            })
        {
            return Err(EngineFault::VersionGap);
        }
        let ConflictKey::Aggregate(id) = pending.conflict else {
            return Err(EngineFault::CandidateConflict);
        };
        let binding = pending
            .aggregate_binding
            .as_ref()
            .filter(|binding| binding.aggregate == id)
            .ok_or(EngineFault::CandidateConflict)?;
        let transition = update
            .aggregate_transition
            .as_ref()
            .ok_or(EngineFault::CandidateConflict)?;
        transition
            .validate()
            .map_err(|_| EngineFault::CandidateConflict)?;
        let old_root_version =
            aggregate_version(&state.snapshot, id).ok_or(EngineFault::InvalidSnapshot)?;
        let current_cycle = state
            .snapshot
            .cycles
            .iter()
            .find(|cycle| cycle.id == binding.cycle_id)
            .ok_or(EngineFault::InvalidSnapshot)?;
        if transition.kind != aggregate_kind_name(id.kind)
            || transition.aggregate_group_id != id.id
            || transition.expected_root_version != old_root_version
            || transition.leg != binding.role
            || transition.cycle_id != binding.cycle_id
            || transition.cycle_version_before != current_cycle.version
            || transition.position_id != update.position_id
            || transition.position_version_before != current_position.position_version
            || transition.position_version != update.position_version
            || update.cycles.iter().all(|cycle| {
                cycle.id != binding.cycle_id || cycle.version != transition.cycle_version
            })
        {
            return Err(EngineFault::CandidateConflict);
        }
        if transition.outcome == "terminal" && !update.terminal {
            return Err(EngineFault::CandidateConflict);
        }
        let replacement = update
            .position
            .as_ref()
            .ok_or(EngineFault::CandidateConflict)?;
        let (before_quantity, before_average, post_position_quantity, post_average) =
            match binding.side {
                Side::Long => (
                    current_position.local_long_size,
                    current_position.local_long_average_price,
                    replacement.local_long_size,
                    replacement.local_long_average_price,
                ),
                Side::Short => (
                    current_position.local_short_size,
                    current_position.local_short_average_price,
                    replacement.local_short_size,
                    replacement.local_short_average_price,
                ),
            };
        let position_delta = before_quantity
            .checked_sub(post_position_quantity)
            .map_err(|_| EngineFault::CandidateConflict)?;
        if position_delta != transition.actual_fill_quantity
            || position_delta > pending.candidate.quantity
            || transition.position_size_before != before_quantity
            || transition.position_size_after != post_position_quantity
            || transition.position_average_price_before != before_average
            || transition.position_average_price_after != post_average
        {
            return Err(EngineFault::CandidateConflict);
        }

        let expected_allocations =
            expected_allocation_consumption(&binding.allocations, transition.actual_fill_quantity)?;
        if transition.allocation_fills.len() != expected_allocations.len()
            || transition.batch_fills.len() != expected_allocations.len()
        {
            return Err(EngineFault::CandidateConflict);
        }
        for ((expected, quantity), (allocation, batch)) in expected_allocations.iter().zip(
            transition
                .allocation_fills
                .iter()
                .zip(&transition.batch_fills),
        ) {
            let old_batch = state
                .snapshot
                .virtual_batches
                .iter()
                .find(|value| value.id == expected.batch_id)
                .ok_or(EngineFault::CandidateConflict)?;
            let expected_applied = expected
                .applied_quantity
                .checked_add(*quantity)
                .map_err(|_| EngineFault::Domain)?;
            let expected_remaining = old_batch
                .remaining_quantity
                .checked_sub(*quantity)
                .map_err(|_| EngineFault::CandidateConflict)?;
            let allocation_baseline_matches = match id.kind {
                AggregateKind::SameSymbol => {
                    let Some(expected_id) = expected.allocation_id else {
                        return Err(EngineFault::CandidateConflict);
                    };
                    expected.installed_at_candidate
                        && state.snapshot.same_symbol_allocations.iter().any(|old| {
                            old.id == expected_id
                                && old.aggregate_group_id == id.id
                                && old.leg == binding.role
                                && old.batch_id == expected.batch_id
                                && old.planned_quantity == expected.planned_quantity
                                && old.applied_quantity == expected.applied_quantity
                        })
                }
                AggregateKind::CrossSymbol => {
                    match (expected.allocation_id, expected.installed_at_candidate) {
                        (Some(expected_id), true) => {
                            state.snapshot.cross_symbol_allocations.iter().any(|old| {
                                old.id == expected_id
                                    && old.aggregate_group_id == id.id
                                    && Some(old.leg_id) == binding.leg_id
                                    && old.batch_id == expected.batch_id
                                    && old.planned_quantity == expected.planned_quantity
                                    && old.applied_quantity == expected.applied_quantity
                            })
                        }
                        (Some(expected_id), false) => {
                            expected.applied_quantity == Fixed18::from_scaled(0)
                                && state
                                    .snapshot
                                    .cross_symbol_allocations
                                    .iter()
                                    .all(|old| old.id != expected_id)
                        }
                        _ => false,
                    }
                }
            };
            let batch_after_matches = match &batch.after {
                AggregateBatchPostStateProof::Active {
                    average_price_after,
                } => *average_price_after == old_batch.average_price,
                AggregateBatchPostStateProof::Consumed {
                    average_price_after: (),
                } => transition.outcome == "terminal" && expected_remaining == fixed("0")?,
            };
            if expected.allocation_id != Some(allocation.allocation_id)
                || !allocation_baseline_matches
                || allocation.leg_id != binding.leg_id
                || allocation.batch_id != expected.batch_id
                || allocation.applied_quantity_before != expected.applied_quantity
                || allocation.applied_quantity_after != expected_applied
                || batch.batch_id != expected.batch_id
                || batch.cycle_id != binding.cycle_id
                || batch.sequence_no != old_batch.sequence_no
                || batch.remaining_quantity_before != old_batch.remaining_quantity
                || batch.remaining_quantity_after != expected_remaining
                || batch.average_price_before != old_batch.average_price
                || !batch_after_matches
            {
                return Err(EngineFault::CandidateConflict);
            }
        }

        validate_transition_authoritative_rows(&state.snapshot, id, binding, transition)?;

        let mut working = self.clone();
        working.install_fill_state(update, &pending.purpose)?;
        let post = &working
            .state
            .as_ref()
            .ok_or(EngineFault::NotInstalled)?
            .snapshot;
        validate_transition_post_state(&state.snapshot, post, id, binding, transition)?;
        let baseline = self.aggregate_recovery_baseline(id, pending, post)?;
        let proof = AggregateFillProof {
            candidate_id: update.candidate_id.clone(),
            trigger_identity: pending.candidate.trigger_identity.clone(),
            state_version: update.state_version,
            transition: transition.clone(),
            baseline,
        };
        if transition.outcome == "terminal" {
            if aggregate_version(post, id).is_some()
                || !proof.baseline.terminal_satisfied(post, id, &proof)
            {
                return Err(EngineFault::CandidateConflict);
            }
        } else if aggregate_version(post, id).is_none()
            || !proof.baseline.active_satisfied(post, id, &proof)
        {
            return Err(EngineFault::CandidateConflict);
        }
        Ok(proof)
    }

    fn aggregate_recovery_baseline(
        &self,
        id: AggregateId,
        pending: &PendingCandidate,
        post: &StateSnapshot,
    ) -> Result<AggregateRecoveryBaseline, EngineFault> {
        let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        let snapshot = &state.snapshot;
        let aggregate_candidates = self
            .pending
            .values()
            .filter(|candidate| candidate.conflict == ConflictKey::Aggregate(id))
            .collect::<Vec<_>>();
        let candidate_ids = aggregate_candidates
            .iter()
            .map(|candidate| candidate.candidate.candidate_id.clone())
            .collect::<BTreeSet<_>>();
        if !candidate_ids.contains(&pending.candidate.candidate_id) {
            return Err(EngineFault::CandidateConflict);
        }
        let binding_for = |role: &str| {
            aggregate_candidates
                .iter()
                .find_map(|candidate| {
                    candidate
                        .aggregate_binding
                        .as_ref()
                        .filter(|binding| binding.role == role)
                })
                .cloned()
        };
        let mut legs = Vec::new();
        match id.kind {
            AggregateKind::SameSymbol => {
                let group = snapshot
                    .same_symbol_aggregate_groups
                    .iter()
                    .find(|group| group.id == id.id)
                    .ok_or(EngineFault::InvalidSnapshot)?;
                for (role, cycle_id, side_value) in [
                    (
                        "initiator",
                        group.initiator_cycle_id,
                        side(&group.initiator_side)?,
                    ),
                    (
                        "opposite",
                        group.opposite_cycle_id,
                        opposite_side(side(&group.initiator_side)?),
                    ),
                ] {
                    let allocations = snapshot
                        .same_symbol_allocations
                        .iter()
                        .filter(|allocation| {
                            allocation.aggregate_group_id == id.id && allocation.leg == role
                        })
                        .map(|allocation| AggregateAllocationBinding {
                            allocation_id: Some(allocation.id),
                            installed_at_candidate: true,
                            batch_id: allocation.batch_id,
                            planned_quantity: allocation.planned_quantity,
                            applied_quantity: allocation.applied_quantity,
                        })
                        .collect::<Vec<_>>();
                    if let Some(binding) = binding_for(role)
                        && binding.allocations != allocations
                    {
                        return Err(EngineFault::CandidateConflict);
                    }
                    legs.push(recovery_leg(
                        snapshot,
                        post,
                        id,
                        role,
                        cycle_id,
                        side_value,
                        allocations,
                        None,
                    )?);
                }
            }
            AggregateKind::CrossSymbol => {
                for leg in snapshot
                    .cross_symbol_legs
                    .iter()
                    .filter(|leg| leg.aggregate_group_id == id.id)
                {
                    let allocations = if let Some(binding) = binding_for(&leg.role) {
                        binding.allocations
                    } else {
                        let allocations = snapshot
                            .cross_symbol_allocations
                            .iter()
                            .filter(|allocation| allocation.leg_id == leg.id)
                            .map(|allocation| AggregateAllocationBinding {
                                allocation_id: Some(allocation.id),
                                installed_at_candidate: true,
                                batch_id: allocation.batch_id,
                                planned_quantity: allocation.planned_quantity,
                                applied_quantity: allocation.applied_quantity,
                            })
                            .collect::<Vec<_>>();
                        if leg.filled_quantity != leg.planned_quantity {
                            return Err(EngineFault::CandidateConflict);
                        }
                        allocations
                    };
                    legs.push(recovery_leg(
                        snapshot,
                        post,
                        id,
                        &leg.role,
                        leg.cycle_id,
                        side(&leg.side)?,
                        allocations,
                        Some((leg.id, leg.version)),
                    )?);
                }
            }
        }
        legs.sort_by(|left, right| left.role.cmp(&right.role));
        if legs.len() != 2 {
            return Err(EngineFault::InvalidSnapshot);
        }
        Ok(AggregateRecoveryBaseline {
            snapshot: snapshot.as_ref().clone(),
            legs,
            trigger_identity: pending.candidate.trigger_identity.clone(),
            candidate_ids,
        })
    }

    fn install_durable_locks(&mut self) -> Result<(), EngineFault> {
        self.snapshot_locks.clear();
        let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        for allocation in &state.snapshot.same_symbol_allocations {
            if allocation.applied_quantity >= allocation.planned_quantity {
                continue;
            }
            let cycle_id = state
                .snapshot
                .virtual_batches
                .iter()
                .find(|batch| batch.id == allocation.batch_id)
                .map(|batch| batch.cycle_id)
                .ok_or(EngineFault::InvalidSnapshot)?;
            let id = AggregateId {
                kind: AggregateKind::SameSymbol,
                id: allocation.aggregate_group_id,
            };
            let mut scope = ResourceScope::default();
            scope.aggregates.insert(id);
            scope
                .inventory_batches
                .insert(allocation.batch_id, cycle_id);
            self.snapshot_locks.push(SnapshotLock {
                scope,
                allowed_owner: Some(id),
                blocks_open_orders: false,
            });
        }
        for order in &state.snapshot.pending_order_locks {
            if order.purpose == "base_refill"
                && order.kind == "price_triggered"
                && !order.reduce_only
            {
                // A resting base-refill trigger restores already budgeted rolling-base
                // inventory.  Its tracker binding prevents a duplicate refill, while
                // later grid layers must remain able to open if price keeps moving
                // adversely.  Inventory reductions still emit an explicit cancel
                // candidate before they are allowed to reserve this cycle.
                continue;
            }
            let mut scope = ResourceScope::default();
            if let Some(owner) = &order.aggregate_owner {
                scope.aggregates.insert(AggregateId {
                    kind: aggregate_kind(&owner.kind)?,
                    id: owner.aggregate_group_id,
                });
            }
            if order.reduce_only {
                scope.inventory_cycles.insert(order.cycle_id);
            } else {
                scope.order_cycles.insert(order.cycle_id);
            }
            self.snapshot_locks.push(SnapshotLock {
                scope,
                allowed_owner: None,
                blocks_open_orders: true,
            });
        }
        for leg in &state.snapshot.cross_symbol_legs {
            if matches!(
                leg.status.as_str(),
                "prepared" | "submitted" | "unknown" | "partially_filled" | "error"
            ) {
                let id = AggregateId {
                    kind: AggregateKind::CrossSymbol,
                    id: leg.aggregate_group_id,
                };
                let mut scope = ResourceScope::default();
                scope.aggregates.insert(id);
                scope.inventory_cycles.insert(leg.cycle_id);
                self.snapshot_locks.push(SnapshotLock {
                    scope,
                    allowed_owner: None,
                    blocks_open_orders: true,
                });
            }
        }
        for lock in &state.snapshot.quantity_locks {
            if lock.status == "error"
                || lock.status == "active" && lock.consumed_quantity < lock.quantity
            {
                let id = AggregateId {
                    kind: AggregateKind::CrossSymbol,
                    id: lock.aggregate_group_id,
                };
                let mut scope = ResourceScope::default();
                scope.aggregates.insert(id);
                scope.inventory_cycles.insert(lock.cycle_id);
                self.snapshot_locks.push(SnapshotLock {
                    scope,
                    allowed_owner: (lock.status == "active").then_some(id),
                    blocks_open_orders: true,
                });
            }
        }
        Ok(())
    }

    fn latch_aggregate_recovery(
        &mut self,
        id: AggregateId,
        _scope: &ResourceScope,
        requirement: AggregateRecoveryRequirement,
    ) -> Result<(), EngineFault> {
        let snapshot = &self
            .state
            .as_ref()
            .ok_or(EngineFault::NotInstalled)?
            .snapshot;
        let (aggregate_version, aggregate_status) = match id.kind {
            AggregateKind::SameSymbol => {
                let group = snapshot
                    .same_symbol_aggregate_groups
                    .iter()
                    .find(|group| group.id == id.id)
                    .ok_or(EngineFault::InvalidSnapshot)?;
                (group.version, group.status.clone())
            }
            AggregateKind::CrossSymbol => {
                let group = snapshot
                    .cross_symbol_aggregate_groups
                    .iter()
                    .find(|group| group.id == id.id)
                    .ok_or(EngineFault::InvalidSnapshot)?;
                (group.version, group.status.clone())
            }
        };
        self.aggregate_recovery = Some(AggregateRecovery {
            aggregate: id,
            state_version: snapshot.state_version,
            aggregate_version,
            aggregate_status,
            requirement,
        });
        self.requires_resnapshot = true;
        self.resnapshot_request = Some(self.aggregate_resnapshot_request(id)?);
        Ok(())
    }

    fn latch_resnapshot_fault(&mut self, error: EngineFault) -> Result<(), EngineFault> {
        let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        let reason = match error {
            EngineFault::ReceiveSequenceOutOfOrder => "receive_sequence_out_of_order",
            EngineFault::UnknownContract => "unknown_contract",
            EngineFault::Domain => "domain_fault",
            EngineFault::InvalidSnapshot => "invalid_snapshot",
            EngineFault::VersionGap | EngineFault::VersionRollback => "version_gap",
            EngineFault::CandidateConflict
            | EngineFault::UnknownCandidate
            | EngineFault::IntentIdentity => "candidate_conflict",
            EngineFault::NotInstalled
            | EngineFault::StaleGeneration
            | EngineFault::ResnapshotRequired => return Ok(()),
        };
        let material = format!(
            "{}|{}|{}|{}|{}",
            state.snapshot.engine_generation,
            state.snapshot.strategy_group_id,
            state.snapshot.config_version,
            state.snapshot.state_version,
            reason,
        );
        self.resnapshot_request = Some(ResnapshotRequest {
            request_id: format!("rs:{}", digest(&material)),
            reason: reason.to_owned(),
            engine_generation: state.snapshot.engine_generation.clone(),
            strategy_group_id: state.snapshot.strategy_group_id,
            expected_config_version: state.snapshot.config_version,
            expected_state_version: state.snapshot.state_version,
            aggregate: None,
            transition: None,
        });
        self.requires_resnapshot = true;
        Ok(())
    }

    fn aggregate_resnapshot_request(
        &self,
        id: AggregateId,
    ) -> Result<ResnapshotRequest, EngineFault> {
        let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        let recovery = self
            .aggregate_recovery
            .as_ref()
            .filter(|value| value.aggregate == id)
            .ok_or(EngineFault::InvalidSnapshot)?;
        let kind = match id.kind {
            AggregateKind::SameSymbol => "same_symbol",
            AggregateKind::CrossSymbol => "cross_symbol",
        };
        let candidate_identity = match &recovery.requirement {
            AggregateRecoveryRequirement::ObservedFill(proof) => proof.candidate_id.as_str(),
            AggregateRecoveryRequirement::ReconciledNoFill { candidate_id, .. } => {
                candidate_id.as_str()
            }
            AggregateRecoveryRequirement::RootAdvance => "no_fill",
            AggregateRecoveryRequirement::RootRemoval => "uncertain",
        };
        let material = format!(
            "{}|{}|{}|{}|aggregate_recovery|{}|{}|{}|{}",
            state.snapshot.engine_generation,
            state.snapshot.strategy_group_id,
            state.snapshot.config_version,
            state.snapshot.state_version,
            kind,
            id.id,
            recovery.aggregate_version,
            candidate_identity,
        );
        Ok(ResnapshotRequest {
            request_id: format!("rs:{}", digest(&material)),
            reason: "aggregate_recovery".to_owned(),
            engine_generation: state.snapshot.engine_generation.clone(),
            strategy_group_id: state.snapshot.strategy_group_id,
            expected_config_version: state.snapshot.config_version,
            expected_state_version: state.snapshot.state_version,
            aggregate: Some(AggregateRootExpectation {
                kind: kind.to_owned(),
                id: id.id,
                version: recovery.aggregate_version,
                status: recovery.aggregate_status.clone(),
            }),
            transition: None,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn latch_cross_symbol_transition(
        &mut self,
        group: &crate::state::CrossSymbolAggregateSnapshot,
        selected: &TargetSelection,
        target_cycle_id: u64,
        target_tracker: &CycleTrackerSnapshot,
        fingerprint: &CrossPlanFingerprint,
        mode: AggregationMode,
        event: &BboEvent,
    ) -> Result<(), EngineFault> {
        if self.resnapshot_request.is_some() {
            return Ok(());
        }
        let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        let proposed_run_id = state
            .snapshot
            .cycles
            .iter()
            .find(|cycle| cycle.id == target_cycle_id)
            .map(|cycle| cycle.run_id)
            .ok_or(EngineFault::InvalidSnapshot)?;
        let proposed_symbol_id = state
            .snapshot
            .runs
            .iter()
            .find(|run| run.id == proposed_run_id)
            .map(|run| run.symbol_id)
            .ok_or(EngineFault::InvalidSnapshot)?;
        let position_ids = [
            group.source_cycle_id,
            group.target_cycle_id,
            target_cycle_id,
        ]
        .into_iter()
        .map(|cycle_id| self.position_for_cycle(cycle_id))
        .collect::<Result<BTreeSet<_>, _>>()?;
        let expected_position_versions = state
            .snapshot
            .positions
            .iter()
            .filter(|position| position_ids.contains(&position.id))
            .map(|position| PositionVersionExpectation {
                position_id: position.id,
                position_version: position.position_version,
            })
            .collect::<Vec<_>>();
        if expected_position_versions.len() != position_ids.len() {
            return Err(EngineFault::InvalidSnapshot);
        }
        let id = AggregateId {
            kind: AggregateKind::CrossSymbol,
            id: group.id,
        };
        let mut scope = ResourceScope::default();
        scope.aggregates.insert(id);
        scope.inventory_cycles.extend([
            group.source_cycle_id,
            group.target_cycle_id,
            target_cycle_id,
        ]);
        if self
            .snapshot_locks
            .iter()
            .any(|lock| lock.scope.overlaps(&scope))
            || self
                .pending
                .values()
                .any(|pending| pending.scope.overlaps(&scope))
        {
            return Ok(());
        }
        let local_received_at_ms = state
            .quotes
            .get(event.contract.as_str())
            .map(|quote| quote.received_at)
            .ok_or(EngineFault::UnknownContract)?;
        let fallback_mode = match mode {
            AggregationMode::CrossContract => "cross_symbol",
            AggregationMode::SameDirection | AggregationMode::SameContractCrossSide => {
                "same_symbol"
            }
            AggregationMode::Ordinary => return Err(EngineFault::Domain),
        };
        let material = format!(
            "{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}",
            state.snapshot.engine_generation,
            state.snapshot.strategy_group_id,
            state.snapshot.config_version,
            state.snapshot.state_version,
            group.id,
            group.version,
            group.selection_version,
            selected.contract,
            match selected.side {
                Side::Long => "long",
                Side::Short => "short",
            },
            selected.candidate_digest,
            selected.selection_seed,
            event.receive_sequence,
        );
        let request = ResnapshotRequest {
            request_id: format!("rs:{}", digest(&material)),
            reason: "cross_symbol_transition".to_owned(),
            engine_generation: state.snapshot.engine_generation.clone(),
            strategy_group_id: state.snapshot.strategy_group_id,
            expected_config_version: state.snapshot.config_version,
            expected_state_version: state.snapshot.state_version,
            aggregate: Some(AggregateRootExpectation {
                kind: "cross_symbol".to_owned(),
                id: group.id,
                version: group.version,
                status: group.status.clone(),
            }),
            transition: Some(CrossSymbolTransitionRequest {
                expected_selection_version: group.selection_version,
                expected_target_reference_version: group.target_reference_version,
                expected_position_versions,
                source: TransitionSourceIdentity {
                    symbol_id: group.source_symbol_id,
                    run_id: group.source_run_id,
                    cycle_id: group.source_cycle_id,
                    batch_id: group.source_batch_id,
                    contract: group.source_contract.clone(),
                    side: group.source_side.clone(),
                },
                old_target: TransitionTargetIdentity {
                    symbol_id: group.target_symbol_id,
                    cycle_id: group.target_cycle_id,
                    contract: group.target_contract.clone(),
                    side: group.target_side.clone(),
                },
                proposed_target: TransitionTargetIdentity {
                    symbol_id: proposed_symbol_id,
                    cycle_id: target_cycle_id,
                    contract: selected.contract.clone(),
                    side: match selected.side {
                        Side::Long => "long".to_owned(),
                        Side::Short => "short".to_owned(),
                    },
                },
                proposed_target_reference_version: target_tracker.rolling_base_reference_version,
                candidate_digest: selected.candidate_digest.clone(),
                selection_seed: selected.selection_seed,
                candidate_material: selected.candidate_material.clone(),
                real_loss_layers: u32::from(selected.loss_layers),
                selection_share: fingerprint.selection_share,
                source_quantity: fingerprint.source_quantity,
                source_contract_multiplier: fingerprint.source_contract_multiplier,
                source_entry_price: fingerprint.source_entry_price,
                source_notional_usdt: fingerprint.source_notional_usdt,
                target_reference_quantity: fingerprint.target_reference_quantity,
                target_reference_price: fingerprint.target_reference_price,
                target_contract_multiplier: fingerprint.target_contract_multiplier,
                raw_target_quantity: fingerprint.raw_target_quantity,
                target_quantity: fingerprint.target_quantity,
                quote_sequence: event.receive_sequence,
                quote_received_at: local_received_at_ms,
                fallback_mode: fallback_mode.to_owned(),
            }),
        };
        request
            .validate()
            .map_err(|_| EngineFault::InvalidSnapshot)?;
        self.snapshot_locks.push(SnapshotLock {
            scope,
            allowed_owner: None,
            blocks_open_orders: true,
        });
        self.resnapshot_request = Some(request);
        Ok(())
    }

    fn accept_quote(&mut self, event: &BboEvent) -> Result<bool, EngineFault> {
        let state = self.state.as_mut().ok_or(EngineFault::NotInstalled)?;
        if state
            .last_receive_sequence
            .is_some_and(|previous| event.receive_sequence <= previous)
        {
            self.requires_resnapshot = true;
            return Err(EngineFault::ReceiveSequenceOutOfOrder);
        }
        state.last_receive_sequence = Some(event.receive_sequence);
        if !state
            .snapshot
            .desired_contracts
            .iter()
            .any(|contract| contract == event.contract.as_str())
        {
            self.requires_resnapshot = true;
            return Err(EngineFault::UnknownContract);
        }
        let zero = fixed("0")?;
        if event.bid <= zero || event.ask <= zero || event.bid > event.ask {
            self.requires_resnapshot = true;
            return Err(EngineFault::Domain);
        }
        if event.received_at == 0
            || state
                .quotes
                .values()
                .map(|quote| quote.received_at)
                .max()
                .is_some_and(|previous| event.received_at < previous)
        {
            self.requires_resnapshot = true;
            return Err(EngineFault::Domain);
        }
        let quote = QuoteState {
            bid: event.bid,
            ask: event.ask,
            received_at: event.received_at,
        };
        let unchanged = state
            .quotes
            .get(event.contract.as_str())
            .is_some_and(|previous| previous.bid == quote.bid && previous.ask == quote.ask);
        state.quotes.insert(event.contract.to_string(), quote);
        Ok(!unchanged)
    }

    fn evaluate_direct(&mut self, event: &BboEvent) -> Result<Vec<CandidateDraft>, EngineFault> {
        let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        let runs = state
            .snapshot
            .runs
            .iter()
            .filter(|run| run.contract == event.contract.as_str())
            .cloned()
            .collect::<Vec<_>>();
        let mut result = Vec::new();
        for run in runs {
            let symbol = self
                .state
                .as_ref()
                .and_then(|state| {
                    state
                        .snapshot
                        .symbols
                        .iter()
                        .find(|symbol| symbol.id == run.symbol_id)
                })
                .cloned()
                .ok_or(EngineFault::InvalidSnapshot)?;
            let metadata = self
                .state
                .as_ref()
                .and_then(|state| {
                    state
                        .snapshot
                        .contracts
                        .iter()
                        .find(|metadata| metadata.contract == run.contract)
                })
                .cloned()
                .ok_or(EngineFault::InvalidSnapshot)?;
            let position = self
                .state
                .as_ref()
                .and_then(|state| {
                    state
                        .snapshot
                        .positions
                        .iter()
                        .find(|position| position.run_id == run.id)
                })
                .cloned()
                .ok_or(EngineFault::InvalidSnapshot)?;
            let run_tracker = self
                .state
                .as_ref()
                .and_then(|state| {
                    state
                        .snapshot
                        .run_trackers
                        .iter()
                        .find(|tracker| tracker.run_id == run.id)
                })
                .cloned()
                .ok_or(EngineFault::InvalidSnapshot)?;
            let run_open_allowed = allows_open(
                self.state
                    .as_ref()
                    .ok_or(EngineFault::NotInstalled)?
                    .snapshot
                    .group_status
                    .as_str(),
                &symbol.lifecycle_state,
                &run.status,
                &run.desired_state,
                &run_tracker.risk_action,
            );
            let cycles = self
                .state
                .as_ref()
                .ok_or(EngineFault::NotInstalled)?
                .snapshot
                .cycles
                .iter()
                .filter(|cycle| cycle.run_id == run.id)
                .cloned()
                .collect::<Vec<_>>();
            for cycle in cycles {
                let cycle_side = side(&cycle.side)?;
                if !direction_allows(&symbol.direction, cycle_side) {
                    continue;
                }
                let mut cross_symbol_owned = false;
                for group in &self
                    .state
                    .as_ref()
                    .ok_or(EngineFault::NotInstalled)?
                    .snapshot
                    .cross_symbol_aggregate_groups
                {
                    if matches!(
                        group.status.as_str(),
                        "tracking" | "prepared" | "submitting" | "draining"
                    ) && (group.source_cycle_id == cycle.id || group.target_cycle_id == cycle.id)
                    {
                        let source_fallback = group.source_cycle_id == cycle.id
                            && self.cross_source_uses_direct_profit(
                                group,
                                operation_price(cycle_side, true, event.bid, event.ask),
                            )?;
                        if !source_fallback {
                            cross_symbol_owned = true;
                            break;
                        }
                    }
                }
                if cross_symbol_owned {
                    continue;
                }
                let open_allowed =
                    run_open_allowed && matches!(cycle.status.as_str(), "opening" | "running");
                let batches = self.active_batches(cycle.id)?;
                if batches.is_empty() {
                    if !matches!(cycle.status.as_str(), "paused" | "complete" | "error")
                        && open_allowed
                    {
                        let executable = operation_price(cycle_side, false, event.bid, event.ask);
                        let mut quantity = contracts_for_margin(
                            symbol.base_margin_usdt,
                            symbol.leverage,
                            executable,
                            metadata.multiplier,
                            metadata.quantity_step,
                            metadata.quantity_min,
                            metadata.quantity_max,
                        )?;
                        if symbol.opening_double_enabled {
                            quantity = quantity
                                .checked_mul(fixed("2")?)
                                .map_err(|_| EngineFault::Domain)?;
                        }
                        validate_contract_quantity(
                            quantity,
                            metadata.quantity_min,
                            metadata.quantity_max,
                        )?;
                        let evidence = CalculationEvidence {
                            trigger_price: executable,
                            bid: event.bid,
                            ask: event.ask,
                            interval_peak: None,
                            callback_price: Some(executable),
                            actual_layer: Some(1),
                            share: None,
                            source_value: None,
                            target_reference_price: None,
                            quantity_before_rounding: Some(quantity),
                            quantity_after_rounding: Some(quantity),
                            batch_ids: Vec::new(),
                        };
                        result.push(self.candidate(
                            ConflictKey::Cycle(cycle.id),
                            position.id,
                            "initial",
                            &run.contract,
                            cycle_side,
                            quantity,
                            false,
                            1,
                            event,
                            cycle.version,
                            evidence,
                            None,
                        )?);
                    }
                    continue;
                }

                if let Some(candidate) =
                    self.evaluate_take_profit(&run, &cycle, &position, &metadata, &batches, event)?
                {
                    result.push(candidate);
                    continue;
                }
                if open_allowed
                    && let Some(candidate) =
                        self.evaluate_base_refill(&run, &cycle, &position, &metadata, event)?
                {
                    result.push(candidate);
                    continue;
                }
                if open_allowed
                    && symbol.replenishment_enabled
                    && cycle.next_layer <= symbol.max_layers
                    && let Some(candidate) = self.evaluate_replenishment(
                        &run, &cycle, &position, &symbol, &metadata, event,
                    )?
                {
                    result.push(candidate);
                }
            }
        }
        Ok(result)
    }

    fn evaluate_base_refill(
        &self,
        run: &crate::state::StrategyRunSnapshot,
        cycle: &SideCycleSnapshot,
        position: &PositionSnapshot,
        metadata: &crate::state::ContractMetadataSnapshot,
        event: &BboEvent,
    ) -> Result<Option<CandidateDraft>, EngineFault> {
        let tracker = self
            .state
            .as_ref()
            .ok_or(EngineFault::NotInstalled)?
            .snapshot
            .cycle_trackers
            .iter()
            .find(|tracker| tracker.cycle_id == cycle.id)
            .ok_or(EngineFault::InvalidSnapshot)?;
        if tracker.rolling_base_refill_order_id.is_some() {
            return Ok(None);
        }
        let (Some(batch_id), Some(reference_quantity), Some(reference_price)) = (
            tracker.rolling_base_batch_id,
            tracker.rolling_base_reference_quantity,
            tracker.rolling_base_reference_average_price,
        ) else {
            return Ok(None);
        };
        let batch = self
            .state
            .as_ref()
            .ok_or(EngineFault::NotInstalled)?
            .snapshot
            .virtual_batches
            .iter()
            .find(|batch| batch.id == batch_id && batch.cycle_id == cycle.id)
            .ok_or(EngineFault::InvalidSnapshot)?;
        let quantity = reference_quantity
            .checked_sub(batch.remaining_quantity)
            .map_err(|_| EngineFault::Domain)?;
        if quantity <= Fixed18::from_scaled(0) {
            return Ok(None);
        }
        let cycle_side = side(&cycle.side)?;
        let executable = operation_price(cycle_side, false, event.bid, event.ask);
        let refill_zone = match cycle_side {
            Side::Long => executable < reference_price,
            Side::Short => executable > reference_price,
        };
        if !refill_zone {
            return Ok(None);
        }
        validate_contract_quantity(quantity, metadata.quantity_min, metadata.quantity_max)?;
        if quantity.scaled() % metadata.quantity_step.scaled() != 0 {
            return Err(EngineFault::Domain);
        }
        Ok(Some(self.candidate(
            ConflictKey::Cycle(cycle.id),
            position.id,
            "base_refill",
            &run.contract,
            cycle_side,
            quantity,
            false,
            1,
            event,
            tracker.rolling_base_reference_version,
            CalculationEvidence {
                trigger_price: reference_price,
                bid: event.bid,
                ask: event.ask,
                interval_peak: None,
                callback_price: Some(executable),
                actual_layer: Some(1),
                share: None,
                source_value: None,
                target_reference_price: Some(reference_price),
                quantity_before_rounding: Some(quantity),
                quantity_after_rounding: Some(quantity),
                batch_ids: vec![batch_id.to_string()],
            },
            None,
        )?))
    }

    fn incomplete_base_on_profit_side(
        &self,
        cycle_id: u64,
        cycle_side: Side,
        close: Fixed18,
    ) -> Result<bool, EngineFault> {
        let snapshot = &self.state.as_ref().ok_or(EngineFault::NotInstalled)?.snapshot;
        let tracker = snapshot
            .cycle_trackers
            .iter()
            .find(|tracker| tracker.cycle_id == cycle_id)
            .ok_or(EngineFault::InvalidSnapshot)?;
        let (Some(batch_id), Some(reference_quantity), Some(reference_price)) = (
            tracker.rolling_base_batch_id,
            tracker.rolling_base_reference_quantity,
            tracker.rolling_base_reference_average_price,
        ) else {
            return Ok(false);
        };
        let base = snapshot
            .virtual_batches
            .iter()
            .find(|batch| batch.id == batch_id && batch.cycle_id == cycle_id)
            .ok_or(EngineFault::InvalidSnapshot)?;
        Ok(base.remaining_quantity > Fixed18::from_scaled(0)
            && base.remaining_quantity < reference_quantity
            && match cycle_side {
                Side::Long => close > reference_price,
                Side::Short => close < reference_price,
            })
    }

    fn cross_source_uses_direct_profit(
        &self,
        group: &CrossSymbolAggregateSnapshot,
        source_close: Fixed18,
    ) -> Result<bool, EngineFault> {
        let snapshot = &self.state.as_ref().ok_or(EngineFault::NotInstalled)?.snapshot;
        let tracker = snapshot
            .cycle_trackers
            .iter()
            .find(|tracker| tracker.cycle_id == group.source_cycle_id)
            .ok_or(EngineFault::InvalidSnapshot)?;
        let mut active_source_batches = snapshot.virtual_batches.iter().filter(|batch| {
            batch.cycle_id == group.source_cycle_id
                && batch.remaining_quantity > Fixed18::from_scaled(0)
        });
        // Only a sole, incomplete rolling base may leave cross aggregation for
        // direct profit taking; an independent source tail retains its owner.
        if tracker.rolling_base_batch_id != Some(group.source_batch_id)
            || active_source_batches.next().map(|batch| batch.id) != Some(group.source_batch_id)
            || active_source_batches.next().is_some()
        {
            return Ok(false);
        }
        if group.status != "tracking"
            || snapshot.cross_symbol_legs.iter().any(|leg| {
                leg.aggregate_group_id == group.id
                    && (leg.status != "pending" || leg.filled_quantity > Fixed18::from_scaled(0))
            })
            || snapshot.pending_order_locks.iter().any(|order| {
                order.aggregate_owner.as_ref().is_some_and(|owner| {
                    owner.kind == "cross_symbol" && owner.aggregate_group_id == group.id
                })
            })
        {
            return Ok(false);
        }
        self.incomplete_base_on_profit_side(
            group.source_cycle_id,
            side(&group.source_side)?,
            source_close,
        )
    }

    fn cycle_price_depth(
        &self,
        run: &crate::state::StrategyRunSnapshot,
        cycle: &SideCycleSnapshot,
        batches: &[VirtualBatch],
        close: Fixed18,
    ) -> Result<u8, EngineFault> {
        let snapshot = &self.state.as_ref().ok_or(EngineFault::NotInstalled)?.snapshot;
        let symbol = snapshot
            .symbols
            .iter()
            .find(|symbol| symbol.id == run.symbol_id)
            .ok_or(EngineFault::InvalidSnapshot)?;
        let batch_quotes = batches
            .iter()
            .map(|batch| BatchQuote {
                id: batch.id,
                remaining_quantity: batch.remaining_quantity,
                average_price: batch.average_price,
            })
            .collect::<Vec<_>>();
        let rules = snapshot
            .replenishment_rules
            .iter()
            .map(|rule| PriceDepthRule {
                layer_no: rule.layer_no,
                gap_rate: rule.price_gap_rate,
            })
            .collect::<Vec<_>>();
        Ok(current_price_depth(&PriceDepthInput {
            side: side(&cycle.side)?,
            close_price: close,
            batches: &batch_quotes,
            last_fill_price: cycle.last_fill_price,
            next_layer: cycle.next_layer,
            rules: &rules,
            max_layers: symbol.max_layers,
        })?)
    }

    fn take_profit_plan(
        &self,
        run: &crate::state::StrategyRunSnapshot,
        cycle: &SideCycleSnapshot,
        metadata: &crate::state::ContractMetadataSnapshot,
        batches: &[VirtualBatch],
    ) -> Result<Option<StrategyTakeProfitPlan>, EngineFault> {
        let cycle_side = side(&cycle.side)?;
        let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        let selected_target = state.snapshot.target_selections.first().cloned();
        let tracker = state
            .snapshot
            .cycle_trackers
            .iter()
            .find(|tracker| tracker.cycle_id == cycle.id)
            .ok_or(EngineFault::InvalidSnapshot)?;
        let close = state.quotes.get(&run.contract).map(|quote| {
            operation_price(cycle_side, true, quote.bid, quote.ask)
        });
        let incomplete_base_on_profit_side = match close {
            Some(close) => self.incomplete_base_on_profit_side(cycle.id, cycle_side, close)?,
            None => false,
        };
        if incomplete_base_on_profit_side {
            let tail = batches.last().ok_or(EngineFault::InvalidSnapshot)?;
            return Ok(Some(StrategyTakeProfitPlan {
                average: tail.average_price,
                quantity: tail.remaining_quantity,
                layer: if batches.len() == 1 {
                    1
                } else {
                    u32::from(effective_aggregate_tail_layer(batches)?)
                },
                share: None,
                target_reference_price: tracker
                    .rolling_base_reference_average_price
                    .unwrap_or(tail.average_price),
                batch_ids: vec![tail.id.to_string()],
            }));
        }
        if let Some(selection) = &selected_target
            && (selection.contract != run.contract || side(&selection.side)? != cycle_side)
        {
            // A complete non-target tail is owned by the same-contract cross-side
            // or cross-contract aggregate coordinator.  The incomplete-base
            // profit-side fallback above must remain independently executable.
            return Ok(None);
        }
        if let Some(selection) = selected_target {
            let current_depth = match close {
                Some(close) => self.cycle_price_depth(run, cycle, batches, close)?,
                None => selection.max_loss_layers,
            };
            // With no adverse layer, retain the existing complete-base exit.
            // Whenever adverse depth is positive, sizing uses this quote's depth.
            let target_depth = if current_depth > 0 {
                current_depth
            } else {
                selection.max_loss_layers
            };
            let reference_quantity = tracker
                .rolling_base_reference_quantity
                .ok_or(EngineFault::InvalidSnapshot)?;
            let reference_price = tracker
                .rolling_base_reference_average_price
                .ok_or(EngineFault::InvalidSnapshot)?;
            let rolling_base_batch_id = tracker
                .rolling_base_batch_id
                .ok_or(EngineFault::InvalidSnapshot)?;
            if batches.len() == 1 {
                let batch = &batches[0];
                if batch.id != rolling_base_batch_id {
                    return Err(EngineFault::InvalidSnapshot);
                }
                return Ok(Some(StrategyTakeProfitPlan {
                    average: reference_price,
                    quantity: batch.remaining_quantity,
                    layer: u32::from(target_depth),
                    share: Some(crate::domain::cross_symbol::aggregate_share(
                        target_depth,
                    )?),
                    target_reference_price: reference_price,
                    batch_ids: vec![batch.id.to_string()],
                }));
            }
            let plan = plan_rounded_aggregate_exit(
                batches,
                target_depth,
                rolling_base_batch_id,
                reference_quantity,
                metadata.quantity_step,
            )?;
            let mut batch_ids = plan
                .allocations
                .iter()
                .map(|allocation| allocation.batch_id.to_string())
                .collect::<Vec<_>>();
            batch_ids.push(plan.tail_batch_id.to_string());
            batch_ids.sort();
            batch_ids.dedup();
            return Ok(Some(StrategyTakeProfitPlan {
                average: plan.virtual_average_price,
                quantity: plan.actual_quantity,
                layer: u32::from(target_depth),
                share: Some(plan.selection_share),
                target_reference_price: reference_price,
                batch_ids,
            }));
        }
        if batches.len() == 1 {
            let batch = &batches[0];
            return Ok(Some(StrategyTakeProfitPlan {
                average: batch.average_price,
                quantity: batch.remaining_quantity,
                layer: 1,
                share: None,
                target_reference_price: batch.average_price,
                batch_ids: vec![batch.id.to_string()],
            }));
        }
        let symbol_share = self
            .state
            .as_ref()
            .and_then(|state| {
                state
                    .snapshot
                    .runs
                    .iter()
                    .find(|item| item.id == run.id)
                    .and_then(|run| {
                        state
                            .snapshot
                            .symbols
                            .iter()
                            .find(|symbol| symbol.id == run.symbol_id)
                    })
            })
            .map(|symbol| symbol.first_order_share)
            .ok_or(EngineFault::InvalidSnapshot)?;
        let slice = match select_aggregate_slice(batches, symbol_share) {
            Ok(slice) => slice,
            Err(DomainError::NonRepresentable) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        Ok(Some(StrategyTakeProfitPlan {
            average: slice.average_price,
            quantity: slice.quantity,
            layer: u32::from(effective_aggregate_tail_layer(batches)?),
            share: Some(slice.selection_share),
            target_reference_price: slice.average_price,
            batch_ids: vec![
                slice.base_batch_id.to_string(),
                slice.tail_batch_id.to_string(),
            ],
        }))
    }

    fn reconcile_take_profit_basis(
        &mut self,
        run: &crate::state::StrategyRunSnapshot,
        cycle: &SideCycleSnapshot,
        basis: Option<StrategyTakeProfitBasis>,
    ) -> Result<(), EngineFault> {
        let state = self.state.as_mut().ok_or(EngineFault::NotInstalled)?;
        let runtime = state.cycles.get_mut(&cycle.id).ok_or(EngineFault::InvalidSnapshot)?;
        let persisted_depth_changed = runtime.take_profit_basis.is_none()
            && basis.is_some_and(|basis| basis.share.is_some()
                && state.snapshot.target_selections.iter().any(|selection| {
                    selection.contract == run.contract
                        && selection.side == cycle.side
                        && u32::from(selection.max_loss_layers) != basis.layer
                }));
        let basis_changed = persisted_depth_changed
            || runtime.take_profit_basis.is_some_and(|previous| Some(previous) != basis);
        if basis.is_none() || basis_changed {
            runtime.take_profit = TakeProfitTracker::default();
        }
        runtime.take_profit_basis = basis;
        Ok(())
    }

    fn evaluate_take_profit(
        &mut self,
        run: &crate::state::StrategyRunSnapshot,
        cycle: &SideCycleSnapshot,
        position: &PositionSnapshot,
        metadata: &crate::state::ContractMetadataSnapshot,
        batches: &[VirtualBatch],
        event: &BboEvent,
    ) -> Result<Option<CandidateDraft>, EngineFault> {
        let cycle_side = side(&cycle.side)?;
        let close = operation_price(cycle_side, true, event.bid, event.ask);
        let Some(plan) = self.take_profit_plan(run, cycle, metadata, batches)? else {
            self.reconcile_take_profit_basis(run, cycle, None)?;
            return Ok(None);
        };
        let StrategyTakeProfitPlan {
            average,
            quantity,
            layer,
            share,
            target_reference_price,
            batch_ids,
        } = plan;
        let rate = profit_rate(cycle_side, average, close)?;
        let rules = self
            .state
            .as_ref()
            .ok_or(EngineFault::NotInstalled)?
            .take_profit_rules;
        self.reconcile_take_profit_basis(
            run,
            cycle,
            Some(StrategyTakeProfitBasis { average, quantity, layer, share }),
        )?;
        let previous = self
            .state
            .as_ref()
            .and_then(|state| state.cycles.get(&cycle.id))
            .copied()
            .ok_or(EngineFault::InvalidSnapshot)?;
        let tracker = advance_take_profit(Some(&previous.take_profit), rate, &rules)?;
        let runtime = self.state
            .as_mut()
            .and_then(|state| state.cycles.get_mut(&cycle.id))
            .ok_or(EngineFault::InvalidSnapshot)?;
        runtime.take_profit = tracker;
        if !should_take_profit_from_prices(cycle_side, average, close, &tracker, &rules)? {
            return Ok(None);
        }
        let trigger = tracker.trigger_rate.ok_or(EngineFault::Domain)?;
        let evidence = CalculationEvidence {
            trigger_price: trigger_price_for_rate(cycle_side, average, trigger)?,
            bid: event.bid,
            ask: event.ask,
            interval_peak: Some(tracker.peak_rate),
            callback_price: Some(close),
            actual_layer: Some(layer),
            share,
            source_value: None,
            target_reference_price: Some(target_reference_price),
            quantity_before_rounding: Some(quantity),
            quantity_after_rounding: Some(quantity),
            batch_ids,
        };
        Ok(Some(self.candidate(
            ConflictKey::Cycle(cycle.id),
            position.id,
            "take_profit",
            &run.contract,
            cycle_side,
            quantity,
            true,
            layer,
            event,
            cycle.version,
            evidence,
            None,
        )?))
    }

    #[allow(clippy::too_many_arguments)]
    fn evaluate_replenishment(
        &mut self,
        run: &crate::state::StrategyRunSnapshot,
        cycle: &SideCycleSnapshot,
        position: &PositionSnapshot,
        symbol: &crate::state::StrategySymbolSnapshot,
        metadata: &crate::state::ContractMetadataSnapshot,
        event: &BboEvent,
    ) -> Result<Option<CandidateDraft>, EngineFault> {
        let Some(last_fill) = cycle.last_fill_price else {
            return Ok(None);
        };
        let rule = self
            .state
            .as_ref()
            .ok_or(EngineFault::NotInstalled)?
            .snapshot
            .replenishment_rules
            .iter()
            .find(|rule| rule.layer_no == cycle.next_layer)
            .cloned();
        let Some(rule) = rule else {
            return Ok(None);
        };
        let cycle_side = side(&cycle.side)?;
        let executable = operation_price(cycle_side, false, event.bid, event.ask);
        let previous = self
            .state
            .as_ref()
            .and_then(|state| state.cycles.get(&cycle.id))
            .map(|runtime| runtime.replenishment)
            .ok_or(EngineFault::InvalidSnapshot)?;
        let tracker = advance_replenishment(
            cycle_side,
            last_fill,
            rule.price_gap_rate,
            rule.callback_rate,
            executable,
            previous,
        )?;
        self.state
            .as_mut()
            .and_then(|state| state.cycles.get_mut(&cycle.id))
            .ok_or(EngineFault::InvalidSnapshot)?
            .replenishment = tracker;
        let Some(target) = tracker.target_price else {
            return Ok(None);
        };
        let fired = match cycle_side {
            Side::Long => executable >= target,
            Side::Short => executable <= target,
        };
        if !fired {
            return Ok(None);
        }
        let base = contracts_for_margin(
            symbol.base_margin_usdt,
            symbol.leverage,
            last_fill,
            metadata.multiplier,
            metadata.quantity_step,
            metadata.quantity_min,
            metadata.quantity_max,
        )?;
        let raw = base
            .checked_mul(rule.quantity_multiple)
            .map_err(|_| EngineFault::Domain)?;
        let quantity = round_half_up_to_step(raw, metadata.quantity_step)?;
        validate_contract_quantity(quantity, metadata.quantity_min, metadata.quantity_max)?;
        let evidence = CalculationEvidence {
            trigger_price: target,
            bid: event.bid,
            ask: event.ask,
            interval_peak: tracker.extremum_price,
            callback_price: Some(executable),
            actual_layer: Some(u32::from(rule.layer_no)),
            share: None,
            source_value: None,
            target_reference_price: None,
            quantity_before_rounding: Some(raw),
            quantity_after_rounding: Some(quantity),
            batch_ids: Vec::new(),
        };
        Ok(Some(self.candidate(
            ConflictKey::Cycle(cycle.id),
            position.id,
            "replenishment",
            &run.contract,
            cycle_side,
            quantity,
            false,
            u32::from(rule.layer_no),
            event,
            cycle.version,
            evidence,
            None,
        )?))
    }

    fn evaluate_aggregate(
        &mut self,
        id: AggregateId,
        event: &BboEvent,
    ) -> Result<Vec<CandidateDraft>, EngineFault> {
        match id.kind {
            AggregateKind::SameSymbol => self.evaluate_same_symbol(id, event),
            AggregateKind::CrossSymbol => self.evaluate_cross_symbol(id, event),
        }
    }

    /// A resting base-refill trigger must become terminal before any overlapping
    /// inventory reduction is submitted.  Emit one cancel candidate at a time;
    /// the authoritative post-cancel snapshot preserves the already advanced
    /// tracker peak and the next quote can safely rebuild the reduction plan.
    fn replace_reduction_with_base_refill_cancel(
        &self,
        drafts: Vec<CandidateDraft>,
        event: &BboEvent,
    ) -> Result<Vec<CandidateDraft>, EngineFault> {
        if !drafts.iter().any(|draft| draft.candidate.reduce_only) {
            return Ok(drafts);
        }
        // Different cycles/aggregates can legitimately fire on the same quote.
        // Only legs of the SAME conflict group must share their resource scope.
        let mut groups: BTreeMap<ConflictKey, Vec<CandidateDraft>> = BTreeMap::new();
        for draft in drafts {
            groups
                .entry(draft.conflict.clone())
                .or_default()
                .push(draft);
        }
        let mut result = Vec::new();
        let mut canceled_orders = BTreeSet::new();
        for group in groups.into_values() {
            for draft in self.replace_reduction_group_with_base_refill_cancel(group, event)? {
                if let Some(order_id) = draft.candidate.cancel_managed_order_id
                    && !canceled_orders.insert(order_id)
                {
                    continue;
                }
                result.push(draft);
            }
        }
        Ok(result)
    }

    fn replace_reduction_group_with_base_refill_cancel(
        &self,
        drafts: Vec<CandidateDraft>,
        event: &BboEvent,
    ) -> Result<Vec<CandidateDraft>, EngineFault> {
        if drafts.is_empty() || !drafts.iter().any(|draft| draft.candidate.reduce_only) {
            return Ok(drafts);
        }
        let scope = drafts
            .first()
            .map(|draft| &draft.scope)
            .ok_or(EngineFault::CandidateConflict)?;
        if drafts.iter().any(|draft| draft.scope != *scope) {
            return Err(EngineFault::CandidateConflict);
        }
        let mut cycle_ids = scope.order_cycles.clone();
        cycle_ids.extend(scope.inventory_cycles.iter().copied());
        cycle_ids.extend(scope.inventory_batches.values().copied());
        let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        let selected = state
            .snapshot
            .cycle_trackers
            .iter()
            .filter(|tracker| cycle_ids.contains(&tracker.cycle_id))
            .filter_map(|tracker| {
                tracker
                    .rolling_base_refill_order_id
                    .map(|order_id| (order_id, tracker))
            })
            .min_by_key(|(order_id, _)| *order_id);
        let Some((order_id, tracker)) = selected else {
            return Ok(drafts);
        };
        let order = state
            .snapshot
            .pending_order_locks
            .iter()
            .find(|order| order.id == order_id)
            .ok_or(EngineFault::InvalidSnapshot)?;
        if order.cycle_id != tracker.cycle_id
            || order.purpose != "base_refill"
            || order.kind != "price_triggered"
            || order.reduce_only
            || !matches!(
                order.status.as_str(),
                "submitted" | "open" | "partially_filled"
            )
        {
            return Err(EngineFault::InvalidSnapshot);
        }
        let quantity = order
            .requested_quantity
            .checked_sub(order.filled_quantity)
            .map_err(|_| EngineFault::Domain)?;
        if quantity <= fixed("0")? {
            return Err(EngineFault::InvalidSnapshot);
        }
        let quote = state
            .quotes
            .get(&order.contract)
            .copied()
            .ok_or(EngineFault::UnknownContract)?;
        if !quote_is_fresh(quote, event.received_at)? {
            return Ok(Vec::new());
        }
        let reference_price = tracker
            .rolling_base_reference_average_price
            .ok_or(EngineFault::InvalidSnapshot)?;
        let order_side = side(&order.side)?;
        let executable = operation_price(order_side, false, quote.bid, quote.ask);
        // A valid resting refill is not a reason to suppress a triggered exit.
        // Cancel it first on either side of the anchor; Python confirms terminal
        // status and reconciles any race fills before installing fresh inventory.
        let batch_id = tracker
            .rolling_base_batch_id
            .ok_or(EngineFault::InvalidSnapshot)?;
        let cancel_event = BboEvent {
            receive_sequence: event.receive_sequence,
            contract: crate::gate::Contract::parse(&order.contract)
                .map_err(|_| EngineFault::InvalidSnapshot)?,
            bid: quote.bid,
            ask: quote.ask,
            exchange_time_ms: event.exchange_time_ms,
            received_at: quote.received_at,
        };
        let mut cancel = self.candidate(
            ConflictKey::Cycle(order.cycle_id),
            self.position_for_cycle(order.cycle_id)?,
            "base_refill_cancel",
            &order.contract,
            order_side,
            quantity,
            false,
            u32::from(order.layer_no.unwrap_or(1).max(1)),
            &cancel_event,
            tracker.rolling_base_reference_version,
            CalculationEvidence {
                trigger_price: reference_price,
                bid: quote.bid,
                ask: quote.ask,
                interval_peak: None,
                callback_price: Some(executable),
                actual_layer: None,
                share: None,
                source_value: None,
                target_reference_price: Some(reference_price),
                quantity_before_rounding: Some(quantity),
                quantity_after_rounding: Some(quantity),
                batch_ids: vec![batch_id.to_string()],
            },
            None,
        )?;
        cancel.candidate.cancel_managed_order_id = Some(order.id);
        cancel.candidate.candidate_id = format!(
            "cand:{}",
            digest(&format!(
                "{}|cancel_order:{}",
                cancel.candidate.candidate_id, order.id
            ))
        );
        // The durable order lock is precisely what this candidate resolves.
        // The cancel still owns its cycle through ConflictKey while pending.
        cancel.scope = ResourceScope::default();
        Ok(vec![cancel])
    }

    fn evaluate_same_symbol(
        &mut self,
        id: AggregateId,
        event: &BboEvent,
    ) -> Result<Vec<CandidateDraft>, EngineFault> {
        let group = self
            .state
            .as_ref()
            .and_then(|state| {
                state
                    .snapshot
                    .same_symbol_aggregate_groups
                    .iter()
                    .find(|group| group.id == id.id)
            })
            .cloned();
        let Some(group) = group else {
            return Ok(Vec::new());
        };
        let run = self
            .state
            .as_ref()
            .and_then(|state| {
                state
                    .snapshot
                    .runs
                    .iter()
                    .find(|run| run.id == group.run_id)
            })
            .cloned()
            .ok_or(EngineFault::InvalidSnapshot)?;
        if run.contract != event.contract.as_str() {
            return Ok(Vec::new());
        }
        let initiator_side = side(&group.initiator_side)?;
        let close = operation_price(initiator_side, true, event.bid, event.ask);
        let rate = profit_rate(initiator_side, group.virtual_price, close)?;
        let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        let previous = state
            .aggregates
            .get(&id)
            .copied()
            .ok_or(EngineFault::InvalidSnapshot)?;
        let rules = state.take_profit_rules;
        let tracker = advance_take_profit(Some(&previous), rate, &rules)?;
        self.state
            .as_mut()
            .and_then(|state| state.aggregates.get_mut(&id))
            .ok_or(EngineFault::InvalidSnapshot)?
            .clone_from(&tracker);
        if !should_take_profit_from_prices(
            initiator_side,
            group.virtual_price,
            close,
            &tracker,
            &rules,
        )? {
            return Ok(Vec::new());
        }
        let trigger = tracker.trigger_rate.ok_or(EngineFault::Domain)?;
        let initiator_position = self.position_for_cycle(group.initiator_cycle_id)?;
        let opposite_position = self.position_for_cycle(group.opposite_cycle_id)?;
        let allocations = self
            .state
            .as_ref()
            .ok_or(EngineFault::NotInstalled)?
            .snapshot
            .same_symbol_allocations
            .iter()
            .filter(|allocation| allocation.aggregate_group_id == group.id)
            .collect::<Vec<_>>();
        let remaining_for = |leg: &str| -> Result<Fixed18, EngineFault> {
            allocations
                .iter()
                .filter(|allocation| allocation.leg == leg)
                .try_fold(Fixed18::from_scaled(0), |total, allocation| {
                    let remaining = allocation
                        .planned_quantity
                        .checked_sub(allocation.applied_quantity)
                        .map_err(|_| EngineFault::Domain)?;
                    total
                        .checked_add(remaining)
                        .map_err(|_| EngineFault::Domain)
                })
        };
        let initiator_remaining = remaining_for("initiator")?;
        let opposite_remaining = remaining_for("opposite")?;
        let batch_ids = allocations
            .iter()
            .filter(|allocation| allocation.applied_quantity < allocation.planned_quantity)
            .map(|allocation| allocation.batch_id.to_string())
            .collect::<Vec<_>>();
        let common = CalculationEvidence {
            trigger_price: trigger_price_for_rate(initiator_side, group.virtual_price, trigger)?,
            bid: event.bid,
            ask: event.ask,
            interval_peak: Some(tracker.peak_rate),
            callback_price: Some(close),
            actual_layer: Some(u32::from(group.total_layer_count)),
            share: Some(group.selection_share),
            source_value: None,
            target_reference_price: Some(group.opposite_reference_price),
            quantity_before_rounding: None,
            quantity_after_rounding: None,
            batch_ids,
        };
        let mut drafts = Vec::new();
        if initiator_remaining > Fixed18::from_scaled(0) {
            let mut evidence = common.clone();
            evidence.quantity_before_rounding = Some(initiator_remaining);
            evidence.quantity_after_rounding = Some(initiator_remaining);
            drafts.push(
                self.candidate(
                    ConflictKey::Aggregate(id),
                    initiator_position,
                    "cross_take_profit",
                    &run.contract,
                    initiator_side,
                    initiator_remaining,
                    true,
                    u32::from(group.total_layer_count),
                    event,
                    group.version,
                    evidence,
                    Some(AggregateCandidateBinding {
                        aggregate: id,
                        role: "initiator".to_owned(),
                        cycle_id: group.initiator_cycle_id,
                        side: initiator_side,
                        allocations: allocations
                            .iter()
                            .filter(|allocation| {
                                allocation.leg == "initiator"
                                    && allocation.applied_quantity < allocation.planned_quantity
                            })
                            .map(|allocation| AggregateAllocationBinding {
                                allocation_id: Some(allocation.id),
                                installed_at_candidate: true,
                                batch_id: allocation.batch_id,
                                planned_quantity: allocation.planned_quantity,
                                applied_quantity: allocation.applied_quantity,
                            })
                            .collect(),
                        leg_id: None,
                    }),
                )?,
            );
        }
        if opposite_remaining > Fixed18::from_scaled(0) {
            let mut evidence = common;
            evidence.quantity_before_rounding = Some(opposite_remaining);
            evidence.quantity_after_rounding = Some(opposite_remaining);
            drafts.push(
                self.candidate(
                    ConflictKey::Aggregate(id),
                    opposite_position,
                    "cross_take_profit",
                    &run.contract,
                    opposite_side(initiator_side),
                    opposite_remaining,
                    true,
                    u32::from(group.total_layer_count),
                    event,
                    group.version,
                    evidence,
                    Some(AggregateCandidateBinding {
                        aggregate: id,
                        role: "opposite".to_owned(),
                        cycle_id: group.opposite_cycle_id,
                        side: opposite_side(initiator_side),
                        allocations: allocations
                            .iter()
                            .filter(|allocation| {
                                allocation.leg == "opposite"
                                    && allocation.applied_quantity < allocation.planned_quantity
                            })
                            .map(|allocation| AggregateAllocationBinding {
                                allocation_id: Some(allocation.id),
                                installed_at_candidate: true,
                                batch_id: allocation.batch_id,
                                planned_quantity: allocation.planned_quantity,
                                applied_quantity: allocation.applied_quantity,
                            })
                            .collect(),
                        leg_id: None,
                    }),
                )?,
            );
        }
        Ok(drafts)
    }

    fn evaluate_cross_symbol(
        &mut self,
        id: AggregateId,
        event: &BboEvent,
    ) -> Result<Vec<CandidateDraft>, EngineFault> {
        let group = self
            .state
            .as_ref()
            .and_then(|state| {
                state
                    .snapshot
                    .cross_symbol_aggregate_groups
                    .iter()
                    .find(|group| group.id == id.id)
            })
            .cloned();
        let Some(group) = group else {
            return Ok(Vec::new());
        };
        let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        let Some(source_quote) = state.quotes.get(&group.source_contract).copied() else {
            return Ok(Vec::new());
        };
        if !quote_is_fresh(source_quote, event.received_at)? {
            return Ok(Vec::new());
        }
        let source_side = side(&group.source_side)?;
        let source_close = executable_close(source_side, source_quote.bid, source_quote.ask)?;
        if self.cross_source_uses_direct_profit(&group, source_close)? {
            // Only an uncommitted tracking group may release its source.
            // A later return to aggregation must start with a fresh combined peak.
            self.state
                .as_mut()
                .and_then(|state| state.aggregates.get_mut(&id))
                .ok_or(EngineFault::InvalidSnapshot)?
                .clone_from(&TakeProfitTracker::default());
            return Ok(Vec::new());
        }
        let prior = state
            .cross_selections
            .get(&group.id)
            .cloned()
            .ok_or(EngineFault::InvalidSnapshot)?;
        if aggregation_mode(
            &group.source_contract,
            source_side,
            &group.target_contract,
            side(&group.target_side)?,
        )? != AggregationMode::CrossContract
        {
            let target_tracker = state
                .snapshot
                .cycle_trackers
                .iter()
                .find(|tracker| tracker.cycle_id == group.target_cycle_id)
                .cloned()
                .ok_or(EngineFault::InvalidSnapshot)?;
            let fingerprint = state
                .cross_plan_fingerprints
                .get(&group.id)
                .cloned()
                .ok_or(EngineFault::InvalidSnapshot)?;
            self.latch_cross_symbol_transition(
                &group,
                &prior,
                group.target_cycle_id,
                &target_tracker,
                &fingerprint,
                aggregation_mode(
                    &group.source_contract,
                    source_side,
                    &group.target_contract,
                    side(&group.target_side)?,
                )?,
                event,
            )?;
            return Ok(Vec::new());
        }
        let dynamic_candidates = self.target_candidates(event.received_at)?;
        let Some(maximum_loss) = dynamic_candidates
            .iter()
            .map(|candidate| candidate.loss_layers)
            .filter(|layers| *layers > 0)
            .max()
        else {
            return Ok(Vec::new());
        };
        let tie_count = dynamic_candidates
            .iter()
            .filter(|candidate| candidate.loss_layers == maximum_loss)
            .count();
        let new_tie_seed = deterministic_tie_index(&group, &dynamic_candidates, tie_count)?;
        let Some(selected) = select_target(&dynamic_candidates, Some(&prior), new_tie_seed)? else {
            return Ok(Vec::new());
        };
        let selection_changed = selected.contract != prior.contract
            || selected.side != prior.side
            || selected.loss_layers != prior.loss_layers
            || selected.candidate_digest != prior.candidate_digest
            || selected.selection_seed != prior.selection_seed
            || selected.candidate_material != prior.candidate_material;
        let mode = aggregation_mode(
            &group.source_contract,
            source_side,
            &selected.contract,
            selected.side,
        )?;
        let target_side = selected.side;
        let target_cycle_id = self.target_cycle(&selected.contract, target_side)?;
        let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        let Some(target_quote) = state.quotes.get(&selected.contract).copied() else {
            return Ok(Vec::new());
        };
        if !quote_is_fresh(target_quote, event.received_at)? {
            return Ok(Vec::new());
        }
        let target_close = executable_close(target_side, target_quote.bid, target_quote.ask)?;
        let candidates = dynamic_candidates
            .iter()
            .filter(|candidate| candidate.loss_layers == selected.loss_layers)
            .map(|candidate| TargetIdentity {
                contract: candidate.contract.clone(),
                side: candidate.side,
            })
            .collect::<Vec<_>>();
        let target_metadata = state
            .snapshot
            .contracts
            .iter()
            .find(|metadata| metadata.contract == selected.contract)
            .cloned()
            .ok_or(EngineFault::InvalidSnapshot)?;
        let target_tracker = state
            .snapshot
            .cycle_trackers
            .iter()
            .find(|tracker| tracker.cycle_id == target_cycle_id)
            .cloned()
            .ok_or(EngineFault::InvalidSnapshot)?;
        let target_reference_price = target_tracker
            .rolling_base_reference_average_price
            .ok_or(EngineFault::InvalidSnapshot)?;
        let sizing = target_contracts(
            group.source_quantity,
            group.source_contract_multiplier,
            group.source_entry_price,
            target_metadata.multiplier,
            target_reference_price,
            selected.loss_layers,
            target_metadata.quantity_step,
        )?;
        let source_notional = source_notional_value(
            group.source_quantity,
            group.source_contract_multiplier,
            group.source_entry_price,
        )?;
        let runtime_fingerprint = CrossPlanFingerprint {
            target_contract: selected.contract.clone(),
            target_side,
            target_reference_version: target_tracker.rolling_base_reference_version,
            real_loss_layers: selected.loss_layers,
            selection_seed: selected.selection_seed,
            candidate_digest: selected.candidate_digest.clone(),
            candidate_material: selected.candidate_material.clone(),
            selection_share: sizing.selection_share,
            source_quantity: group.source_quantity,
            source_contract_multiplier: group.source_contract_multiplier,
            source_entry_price: group.source_entry_price,
            source_notional_usdt: source_notional,
            target_reference_quantity: target_tracker
                .rolling_base_reference_quantity
                .ok_or(EngineFault::InvalidSnapshot)?,
            target_reference_price,
            target_contract_multiplier: target_metadata.multiplier,
            raw_target_quantity: sizing.raw_target_quantity,
            target_quantity: sizing.target_quantity,
        };
        let formula = CombinedPnlFormula::install(CrossSymbolPlanSnapshot {
            source_side,
            source_quantity: group.source_quantity,
            source_contract_multiplier: group.source_contract_multiplier,
            source_tail_fill_price: group.source_entry_price,
            target_contract: selected.contract.clone(),
            target_side,
            target_contract_multiplier: target_metadata.multiplier,
            target_reference_price,
            real_target_layer: selected.loss_layers,
            size_step: target_metadata.quantity_step,
            source_notional_usdt: source_notional,
            selection_share: sizing.selection_share,
            raw_target_quantity: sizing.raw_target_quantity,
            target_quantity: sizing.target_quantity,
            selection_seed: selected.selection_seed,
            candidate_digest: selected.candidate_digest.clone(),
            selection_candidates: candidates,
        })?;
        let metric = cross_calculation_evidence(&formula, source_close, target_close)?;
        validate_contract_quantity(
            metric.target_quantity,
            target_metadata.quantity_min,
            target_metadata.quantity_max,
        )?;
        let previous = state
            .aggregates
            .get(&id)
            .copied()
            .ok_or(EngineFault::InvalidSnapshot)?;
        let rules = state.take_profit_rules;
        let authoritative_fingerprint = state
            .cross_plan_fingerprints
            .get(&group.id)
            .ok_or(EngineFault::InvalidSnapshot)?;
        let plan_changed = selection_changed || *authoritative_fingerprint != runtime_fingerprint;
        let tracker =
            advance_take_profit((!plan_changed).then_some(&previous), metric.rate, &rules)?;
        self.state
            .as_mut()
            .and_then(|state| state.aggregates.get_mut(&id))
            .ok_or(EngineFault::InvalidSnapshot)?
            .clone_from(&tracker);
        if plan_changed || mode != AggregationMode::CrossContract {
            self.latch_cross_symbol_transition(
                &group,
                &selected,
                target_cycle_id,
                &target_tracker,
                &runtime_fingerprint,
                mode,
                event,
            )?;
            return Ok(Vec::new());
        }
        let Some(trigger_rate) = tracker.trigger_rate else {
            return Ok(Vec::new());
        };
        if metric.rate > trigger_rate {
            return Ok(Vec::new());
        }
        let persisted_legs = self
            .state
            .as_ref()
            .ok_or(EngineFault::NotInstalled)?
            .snapshot
            .cross_symbol_legs
            .iter()
            .filter(|leg| leg.aggregate_group_id == group.id)
            .cloned()
            .collect::<Vec<_>>();
        let source_leg = persisted_legs
            .iter()
            .find(|leg| leg.role == "source")
            .ok_or(EngineFault::InvalidSnapshot)?;
        let target_leg = persisted_legs
            .iter()
            .find(|leg| {
                leg.role == "target"
                    && leg.contract == selected.contract
                    && side(&leg.side).ok() == Some(target_side)
            })
            .ok_or(EngineFault::InvalidSnapshot)?;
        let target_remaining = metric.target_quantity
            .checked_sub(target_leg.filled_quantity)
            .map_err(|_| EngineFault::Domain)?;
        if target_remaining < fixed("0")? {
            return Err(EngineFault::InvalidSnapshot);
        }
        let target_allocations = if target_remaining > fixed("0")? {
            let virtual_base_batch_id = target_tracker
                .rolling_base_batch_id
                .ok_or(EngineFault::InvalidSnapshot)?;
            allocate_target_contracts(
                &self.target_allocation_batches(target_cycle_id)?,
                virtual_base_batch_id,
                target_remaining,
            )?.allocations
        } else {
            Vec::new()
        };
        let mut batch_ids = vec![group.source_batch_id.to_string()];
        batch_ids.extend(target_allocations.iter().map(|item| item.batch_id.to_string()));
        // A completed leg remains part of this aggregate's calculation and fill
        // proof even though it contributes no new target allocation.
        batch_ids.extend(
            self.state.as_ref().ok_or(EngineFault::NotInstalled)?
                .snapshot.cross_symbol_allocations.iter()
                .filter(|allocation| allocation.aggregate_group_id == group.id)
                .map(|allocation| allocation.batch_id.to_string()),
        );
        batch_ids.sort();
        batch_ids.dedup();
        let legs = [
            (
                "source",
                source_leg.id,
                group.source_contract.clone(),
                source_side,
                group.source_cycle_id,
                group.source_quantity,
                source_leg.filled_quantity,
                source_quote,
            ),
            (
                "target",
                target_leg.id,
                selected.contract.clone(),
                target_side,
                target_cycle_id,
                metric.target_quantity,
                target_leg.filled_quantity,
                target_quote,
            ),
        ];
        let mut drafts = Vec::new();
        for (
            role,
            leg_id,
            contract,
            leg_side,
            cycle_id,
            planned_quantity,
            filled_quantity,
            leg_quote,
        ) in legs
        {
            let quantity = planned_quantity
                .checked_sub(filled_quantity)
                .map_err(|_| EngineFault::Domain)?;
            if quantity <= fixed("0")? {
                continue;
            }
            let evidence = CalculationEvidence {
                trigger_price: trigger_rate,
                bid: leg_quote.bid,
                ask: leg_quote.ask,
                interval_peak: Some(tracker.peak_rate),
                callback_price: Some(metric.rate),
                actual_layer: Some(u32::from(metric.real_target_layer)),
                share: Some(metric.selection_share),
                source_value: Some(metric.source_notional_usdt),
                target_reference_price: Some(target_reference_price),
                quantity_before_rounding: Some(metric.raw_target_quantity),
                quantity_after_rounding: Some(metric.target_quantity),
                batch_ids: batch_ids.clone(),
            };
            drafts.push(self.candidate(
                ConflictKey::Aggregate(id),
                self.position_for_cycle(cycle_id)?,
                "cross_take_profit",
                &contract,
                leg_side,
                quantity,
                true,
                u32::from(metric.real_target_layer),
                event,
                group.version,
                evidence,
                Some(AggregateCandidateBinding {
                    aggregate: id,
                    role: role.to_owned(),
                    cycle_id,
                    side: leg_side,
                    allocations: self.cross_binding_allocations(
                        leg_id,
                        role,
                        quantity,
                        group.source_batch_id,
                        &target_allocations,
                    )?,
                    leg_id: Some(leg_id),
                }),
            )?);
        }
        Ok(drafts)
    }

    #[allow(clippy::too_many_arguments)]
    fn candidate(
        &self,
        conflict: ConflictKey,
        position_id: u64,
        purpose: &str,
        contract: &str,
        side_value: Side,
        quantity: Fixed18,
        reduce_only: bool,
        layer_no: u32,
        event: &BboEvent,
        aggregate_version: u64,
        calculation_evidence: CalculationEvidence,
        aggregate_binding: Option<AggregateCandidateBinding>,
    ) -> Result<CandidateDraft, EngineFault> {
        let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        let position_version = state
            .snapshot
            .positions
            .iter()
            .find(|position| position.id == position_id)
            .map(|position| position.position_version)
            .ok_or(EngineFault::InvalidSnapshot)?;
        let order_side = operation_side(side_value, reduce_only);
        if layer_no == 0 || quantity <= fixed("0")? {
            return Err(EngineFault::Domain);
        }
        let conflict_position_versions = self.conflict_position_versions(&conflict)?;
        let conflict_identity = match &conflict {
            ConflictKey::Cycle(id) => format!("cycle:{id}"),
            ConflictKey::Aggregate(id) => format!(
                "aggregate:{}:{}",
                match id.kind {
                    AggregateKind::SameSymbol => "same_symbol",
                    AggregateKind::CrossSymbol => "cross_symbol",
                },
                id.id
            ),
        };
        let trigger_material = format!(
            "{}|{}|{}|{}|{}|{}|{}|{}|{}|{}",
            state.snapshot.engine_generation,
            state.snapshot.strategy_group_id,
            state.snapshot.config_version,
            state.snapshot.state_version,
            conflict_position_versions,
            aggregate_version,
            event.receive_sequence,
            conflict_identity,
            purpose,
            layer_no,
        );
        let trigger_identity = format!("trg:{}", digest(&trigger_material));
        let aggregate_plan = aggregate_binding
            .as_ref()
            .map(|binding| AggregatePreparationPlan {
                kind: aggregate_kind_name(binding.aggregate.kind).to_owned(),
                aggregate_group_id: binding.aggregate.id,
                role: binding.role.clone(),
                cycle_id: binding.cycle_id,
                side: match binding.side {
                    Side::Long => "long".to_owned(),
                    Side::Short => "short".to_owned(),
                },
                leg_id: binding.leg_id,
                allocations: binding
                    .allocations
                    .iter()
                    .map(|item| AggregateAllocationDemand {
                        allocation_id: item.allocation_id,
                        installed_at_candidate: item.installed_at_candidate,
                        batch_id: item.batch_id,
                        planned_quantity: item.planned_quantity,
                        applied_quantity: item.applied_quantity,
                    })
                    .collect(),
            });
        if let Some(plan) = &aggregate_plan {
            plan.validate().map_err(|_| EngineFault::Domain)?;
        }
        let plan_material =
            serde_json::to_string(&aggregate_plan).map_err(|_| EngineFault::Domain)?;
        let candidate_material = format!(
            "{trigger_identity}|{contract}|{order_side}|{quantity}|{reduce_only}|{position_version}|{plan_material}"
        );
        let candidate_id = format!("cand:{}", digest(&candidate_material));
        let scope =
            self.scope_for_candidate(&conflict, reduce_only, &calculation_evidence.batch_ids)?;
        Ok(CandidateDraft {
            candidate: OrderCandidate {
                candidate_id,
                trigger_identity,
                purpose: purpose.to_owned(),
                contract: contract.to_owned(),
                side: order_side.to_owned(),
                quantity,
                reduce_only,
                layer_no,
                quote_sequence: event.receive_sequence,
                quote_received_at: state
                    .quotes
                    .get(event.contract.as_str())
                    .map(|quote| quote.received_at)
                    .ok_or(EngineFault::UnknownContract)?,
                config_version: state.snapshot.config_version,
                position_version,
                aggregate_group_version: aggregate_version,
                aggregate_plan,
                cancel_managed_order_id: None,
                calculation_evidence,
            },
            scope,
            conflict,
            position_id,
            aggregate_binding,
        })
    }

    fn freeze_drafts(
        &mut self,
        drafts: Vec<CandidateDraft>,
    ) -> Result<Vec<OrderCandidate>, EngineFault> {
        let mut grouped: BTreeMap<ConflictKey, Vec<CandidateDraft>> = BTreeMap::new();
        for draft in drafts {
            grouped
                .entry(draft.conflict.clone())
                .or_default()
                .push(draft);
        }
        let mut accepted_groups = Vec::new();
        let mut accepted_scopes: Vec<ResourceScope> = Vec::new();
        for (conflict, group) in grouped {
            // Refill cancels intentionally bypass their own durable order lock,
            // so resource scopes alone cannot prevent repeated cancel requests.
            if self.conflicts.contains_key(&conflict) {
                continue;
            }
            let scope = group
                .first()
                .map(|draft| draft.scope.clone())
                .ok_or(EngineFault::CandidateConflict)?;
            let opens_inventory = group.iter().all(|draft| {
                !draft.candidate.reduce_only
                    && matches!(
                        draft.candidate.purpose.as_str(),
                        "initial" | "replenishment" | "base_refill"
                    )
            });
            if group.iter().any(|draft| draft.scope != scope)
                || self.snapshot_locks.iter().any(|lock| {
                    let owner_bypass = matches!(
                        (lock.allowed_owner, &conflict),
                        (Some(owner), ConflictKey::Aggregate(id)) if owner == *id
                    );
                    lock.scope.overlaps(&scope)
                        && !owner_bypass
                        && !(opens_inventory && !lock.blocks_open_orders)
                })
                || self
                    .pending
                    .values()
                    .any(|pending| pending.scope.overlaps(&scope))
                || accepted_scopes
                    .iter()
                    .any(|accepted| accepted.overlaps(&scope))
            {
                continue;
            }
            let mut ids = BTreeSet::new();
            for draft in &group {
                if self.pending.contains_key(&draft.candidate.candidate_id)
                    || !ids.insert(draft.candidate.candidate_id.clone())
                {
                    return Err(EngineFault::CandidateConflict);
                }
            }
            accepted_scopes.push(scope.clone());
            accepted_groups.push((conflict, group, scope, ids));
        }
        let mut result = Vec::new();
        for (conflict, group, scope, ids) in accepted_groups {
            for draft in group {
                self.pending.insert(
                    draft.candidate.candidate_id.clone(),
                    PendingCandidate {
                        candidate: draft.candidate.clone(),
                        conflict: conflict.clone(),
                        scope: scope.clone(),
                        position_id: draft.position_id,
                        purpose: draft.candidate.purpose.clone(),
                        intent_id: None,
                        phase: PendingPhase::Candidate,
                        aggregate_binding: draft.aggregate_binding,
                    },
                );
                result.push(draft.candidate);
            }
            self.conflicts.insert(conflict, ids);
        }
        Ok(result)
    }

    fn release_candidate(&mut self, candidate_id: &str) -> Result<(), EngineFault> {
        let pending = self
            .pending
            .remove(candidate_id)
            .ok_or(EngineFault::UnknownCandidate)?;
        let ids = self
            .conflicts
            .get_mut(&pending.conflict)
            .ok_or(EngineFault::CandidateConflict)?;
        ids.remove(candidate_id);
        if ids.is_empty() {
            self.conflicts.remove(&pending.conflict);
        }
        Ok(())
    }

    fn scope_for_candidate(
        &self,
        conflict: &ConflictKey,
        reduce_only: bool,
        batch_ids: &[String],
    ) -> Result<ResourceScope, EngineFault> {
        let mut scope = ResourceScope::default();
        match conflict {
            ConflictKey::Cycle(cycle_id) if reduce_only => {
                self.add_inventory_batches(&mut scope, batch_ids)?;
                if scope.inventory_batches.is_empty() {
                    scope.inventory_cycles.insert(*cycle_id);
                }
            }
            ConflictKey::Cycle(cycle_id) => {
                scope.order_cycles.insert(*cycle_id);
            }
            ConflictKey::Aggregate(id) => {
                scope.aggregates.insert(*id);
                self.add_inventory_batches(&mut scope, batch_ids)?;
                let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
                match id.kind {
                    AggregateKind::SameSymbol => {
                        let group = state
                            .snapshot
                            .same_symbol_aggregate_groups
                            .iter()
                            .find(|group| group.id == id.id)
                            .ok_or(EngineFault::InvalidSnapshot)?;
                        if scope.inventory_batches.is_empty() {
                            scope
                                .inventory_cycles
                                .extend([group.initiator_cycle_id, group.opposite_cycle_id]);
                        }
                    }
                    AggregateKind::CrossSymbol => {
                        let group = state
                            .snapshot
                            .cross_symbol_aggregate_groups
                            .iter()
                            .find(|group| group.id == id.id)
                            .ok_or(EngineFault::InvalidSnapshot)?;
                        let target_cycle_id = state
                            .cross_selections
                            .get(&id.id)
                            .and_then(|selection| {
                                self.target_cycle(&selection.contract, selection.side).ok()
                            })
                            .unwrap_or(group.target_cycle_id);
                        if scope.inventory_batches.is_empty() {
                            scope
                                .inventory_cycles
                                .extend([group.source_cycle_id, target_cycle_id]);
                        }
                    }
                }
            }
        }
        Ok(scope)
    }

    fn add_inventory_batches(
        &self,
        scope: &mut ResourceScope,
        batch_ids: &[String],
    ) -> Result<(), EngineFault> {
        let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        for raw in batch_ids {
            let id = raw
                .parse::<u64>()
                .map_err(|_| EngineFault::InvalidSnapshot)?;
            let cycle_id = state
                .snapshot
                .virtual_batches
                .iter()
                .find(|batch| batch.id == id)
                .map(|batch| batch.cycle_id)
                .ok_or(EngineFault::InvalidSnapshot)?;
            if scope.inventory_batches.insert(id, cycle_id).is_some() {
                return Err(EngineFault::InvalidSnapshot);
            }
        }
        Ok(())
    }

    fn active_batches(&self, cycle_id: u64) -> Result<Vec<VirtualBatch>, EngineFault> {
        let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        let zero = Fixed18::from_scaled(0);
        let mut snapshots = state
            .snapshot
            .virtual_batches
            .iter()
            .filter(|batch| batch.cycle_id == cycle_id && batch.remaining_quantity > zero)
            .collect::<Vec<_>>();
        snapshots.sort_by_key(|batch| batch.sequence_no);
        snapshots
            .into_iter()
            .enumerate()
            .map(|(index, batch)| {
                Ok(VirtualBatch {
                    id: batch.id,
                    sequence_no: u32::try_from(index + 1).map_err(|_| EngineFault::Domain)?,
                    original_quantity: batch.original_quantity,
                    remaining_quantity: batch.remaining_quantity,
                    average_price: batch.average_price,
                })
            })
            .collect()
    }

    fn target_allocation_batches(
        &self,
        cycle_id: u64,
    ) -> Result<Vec<TargetAllocationBatch>, EngineFault> {
        let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        let zero = Fixed18::from_scaled(0);
        let mut snapshots = state
            .snapshot
            .virtual_batches
            .iter()
            .filter(|batch| batch.cycle_id == cycle_id && batch.remaining_quantity > zero)
            .collect::<Vec<_>>();
        snapshots.sort_by_key(|batch| batch.sequence_no);
        snapshots
            .into_iter()
            .enumerate()
            .map(|(index, batch)| {
                Ok(TargetAllocationBatch {
                    id: batch.id,
                    sequence_no: u32::try_from(index + 1).map_err(|_| EngineFault::Domain)?,
                    remaining_quantity: batch.remaining_quantity,
                })
            })
            .collect()
    }

    fn cross_binding_allocations(
        &self,
        leg_id: u64,
        role: &str,
        remaining_quantity: Fixed18,
        source_batch_id: u64,
        target_plan: &[TargetAllocation],
    ) -> Result<Vec<AggregateAllocationBinding>, EngineFault> {
        let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        let mut bindings = state
            .snapshot
            .cross_symbol_allocations
            .iter()
            .filter(|allocation| allocation.leg_id == leg_id)
            .map(|allocation| AggregateAllocationBinding {
                allocation_id: Some(allocation.id),
                installed_at_candidate: true,
                batch_id: allocation.batch_id,
                planned_quantity: allocation.planned_quantity,
                applied_quantity: allocation.applied_quantity,
            })
            .collect::<Vec<_>>();
        let pending = if role == "source" {
            vec![TargetAllocation {
                batch_id: source_batch_id,
                quantity: remaining_quantity,
            }]
        } else {
            trim_target_allocations(target_plan, remaining_quantity)?
        };
        for allocation in pending {
            if let Some(binding) = bindings
                .iter_mut()
                .find(|binding| binding.batch_id == allocation.batch_id)
            {
                // Installed plans already include their unfilled remainder.
                // Rebuild that remainder instead of appending it a second time.
                binding.planned_quantity = binding
                    .applied_quantity
                    .checked_add(allocation.quantity)
                    .map_err(|_| EngineFault::Domain)?;
            } else {
                bindings.push(AggregateAllocationBinding {
                    allocation_id: None,
                    installed_at_candidate: false,
                    batch_id: allocation.batch_id,
                    planned_quantity: allocation.quantity,
                    applied_quantity: Fixed18::from_scaled(0),
                });
            }
        }
        bindings.sort_by_key(|binding| {
            state
                .snapshot
                .virtual_batches
                .iter()
                .find(|batch| batch.id == binding.batch_id)
                .map_or(u64::MAX, |batch| batch.sequence_no)
        });
        Ok(bindings)
    }

    fn position_for_cycle(&self, cycle_id: u64) -> Result<u64, EngineFault> {
        let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        let run_id = state
            .snapshot
            .cycles
            .iter()
            .find(|cycle| cycle.id == cycle_id)
            .map(|cycle| cycle.run_id)
            .ok_or(EngineFault::InvalidSnapshot)?;
        state
            .snapshot
            .positions
            .iter()
            .find(|position| position.run_id == run_id)
            .map(|position| position.id)
            .ok_or(EngineFault::InvalidSnapshot)
    }

    fn target_candidates(&self, now: u64) -> Result<Vec<TargetCandidate>, EngineFault> {
        let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        let mut candidates = BTreeMap::new();
        for symbol in state
            .snapshot
            .symbols
            .iter()
            .filter(|symbol| symbol.target_enabled)
        {
            let Some(quote) = state.quotes.get(&symbol.contract).copied() else {
                continue;
            };
            if !quote_is_fresh(quote, now)? {
                continue;
            }
            for run in state
                .snapshot
                .runs
                .iter()
                .filter(|run| run.symbol_id == symbol.id)
            {
                for cycle in state
                    .snapshot
                    .cycles
                    .iter()
                    .filter(|cycle| cycle.run_id == run.id && cycle.status != "complete")
                {
                    let cycle_side = side(&cycle.side)?;
                    let batches = state
                        .snapshot
                        .virtual_batches
                        .iter()
                        .filter(|batch| {
                            batch.cycle_id == cycle.id
                                && batch.remaining_quantity > Fixed18::from_scaled(0)
                        })
                        .map(|batch| BatchQuote {
                            id: batch.id,
                            remaining_quantity: batch.remaining_quantity,
                            average_price: batch.average_price,
                        })
                        .collect::<Vec<_>>();
                    if batches.is_empty() {
                        continue;
                    }
                    let active_layers =
                        u8::try_from(batches.len()).map_err(|_| EngineFault::Domain)?;
                    let close = executable_close(cycle_side, quote.bid, quote.ask)?;
                    let depth_rules = state
                        .snapshot
                        .replenishment_rules
                        .iter()
                        .map(|rule| PriceDepthRule {
                            layer_no: rule.layer_no,
                            gap_rate: rule.price_gap_rate,
                        })
                        .collect::<Vec<_>>();
                    let candidate = TargetCandidate {
                        contract: symbol.contract.clone(),
                        side: cycle_side,
                        loss_layers: current_price_depth(&PriceDepthInput {
                            side: cycle_side,
                            close_price: close,
                            batches: &batches,
                            last_fill_price: cycle.last_fill_price,
                            next_layer: cycle.next_layer,
                            rules: &depth_rules,
                            max_layers: symbol.max_layers,
                        })?,
                        active_layers,
                    };
                    if candidates
                        .insert((candidate.contract.clone(), cycle.side.clone()), candidate)
                        .is_some()
                    {
                        return Err(EngineFault::InvalidSnapshot);
                    }
                }
            }
        }
        Ok(candidates.into_values().collect())
    }

    fn target_cycle(&self, contract: &str, side_value: Side) -> Result<u64, EngineFault> {
        let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        let symbol_ids = state
            .snapshot
            .symbols
            .iter()
            .filter(|symbol| symbol.contract == contract && symbol.target_enabled)
            .map(|symbol| symbol.id)
            .collect::<BTreeSet<_>>();
        let run_ids = state
            .snapshot
            .runs
            .iter()
            .filter(|run| symbol_ids.contains(&run.symbol_id))
            .map(|run| run.id)
            .collect::<BTreeSet<_>>();
        let matches = state
            .snapshot
            .cycles
            .iter()
            .filter(|cycle| {
                run_ids.contains(&cycle.run_id)
                    && cycle.status != "complete"
                    && side(&cycle.side).ok() == Some(side_value)
            })
            .map(|cycle| cycle.id)
            .collect::<Vec<_>>();
        if matches.len() != 1 {
            return Err(EngineFault::InvalidSnapshot);
        }
        matches.first().copied().ok_or(EngineFault::Domain)
    }

    fn conflict_position_versions(&self, conflict: &ConflictKey) -> Result<String, EngineFault> {
        let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        let cycle_ids = match conflict {
            ConflictKey::Cycle(cycle_id) => vec![*cycle_id],
            ConflictKey::Aggregate(id) => match id.kind {
                AggregateKind::SameSymbol => {
                    let group = state
                        .snapshot
                        .same_symbol_aggregate_groups
                        .iter()
                        .find(|group| group.id == id.id)
                        .ok_or(EngineFault::InvalidSnapshot)?;
                    vec![group.initiator_cycle_id, group.opposite_cycle_id]
                }
                AggregateKind::CrossSymbol => {
                    let group = state
                        .snapshot
                        .cross_symbol_aggregate_groups
                        .iter()
                        .find(|group| group.id == id.id)
                        .ok_or(EngineFault::InvalidSnapshot)?;
                    let target_cycle_id = state
                        .cross_selections
                        .get(&id.id)
                        .and_then(|selection| {
                            self.target_cycle(&selection.contract, selection.side).ok()
                        })
                        .unwrap_or(group.target_cycle_id);
                    vec![group.source_cycle_id, target_cycle_id]
                }
            },
        };
        let mut versions = BTreeSet::new();
        for cycle_id in cycle_ids {
            let run_id = state
                .snapshot
                .cycles
                .iter()
                .find(|cycle| cycle.id == cycle_id)
                .map(|cycle| cycle.run_id)
                .ok_or(EngineFault::InvalidSnapshot)?;
            let position = state
                .snapshot
                .positions
                .iter()
                .find(|position| position.run_id == run_id)
                .ok_or(EngineFault::InvalidSnapshot)?;
            versions.insert((position.id, position.position_version));
        }
        Ok(versions
            .into_iter()
            .map(|(id, version)| format!("{id}:{version}"))
            .collect::<Vec<_>>()
            .join(","))
    }
}

fn expected_allocation_consumption(
    allocations: &[AggregateAllocationBinding],
    quantity: Fixed18,
) -> Result<Vec<(AggregateAllocationBinding, Fixed18)>, EngineFault> {
    let zero = Fixed18::from_scaled(0);
    let mut remaining = quantity;
    let mut result = Vec::new();
    for allocation in allocations {
        let available = allocation
            .planned_quantity
            .checked_sub(allocation.applied_quantity)
            .map_err(|_| EngineFault::CandidateConflict)?;
        if available < zero {
            return Err(EngineFault::CandidateConflict);
        }
        if available == zero || remaining == zero {
            continue;
        }
        let consumed = if available < remaining {
            available
        } else {
            remaining
        };
        result.push((allocation.clone(), consumed));
        remaining = remaining
            .checked_sub(consumed)
            .map_err(|_| EngineFault::Domain)?;
    }
    if remaining != zero {
        return Err(EngineFault::CandidateConflict);
    }
    Ok(result)
}

#[allow(clippy::too_many_arguments)]
fn recovery_leg(
    snapshot: &StateSnapshot,
    post: &StateSnapshot,
    aggregate: AggregateId,
    role: &str,
    cycle_id: u64,
    side_value: Side,
    allocations: Vec<AggregateAllocationBinding>,
    cross_leg: Option<(u64, u64)>,
) -> Result<AggregateRecoveryLeg, EngineFault> {
    let cycle = snapshot
        .cycles
        .iter()
        .find(|cycle| cycle.id == cycle_id)
        .ok_or(EngineFault::InvalidSnapshot)?;
    let position = snapshot
        .positions
        .iter()
        .find(|position| position.run_id == cycle.run_id)
        .ok_or(EngineFault::InvalidSnapshot)?;
    let (position_size, position_average_price) = position_side(position, side_value);
    let planned_quantity = allocations
        .iter()
        .try_fold(Fixed18::from_scaled(0), |total, allocation| {
            total.checked_add(allocation.planned_quantity)
        })
        .map_err(|_| EngineFault::Domain)?;
    let filled_quantity = allocations
        .iter()
        .try_fold(Fixed18::from_scaled(0), |total, allocation| {
            total.checked_add(allocation.applied_quantity)
        })
        .map_err(|_| EngineFault::Domain)?;
    let quantity_lock = post
        .quantity_locks
        .iter()
        .find(|lock| lock.aggregate_group_id == aggregate.id && lock.role == role)
        .or_else(|| {
            snapshot
                .quantity_locks
                .iter()
                .find(|lock| lock.aggregate_group_id == aggregate.id && lock.role == role)
        })
        .cloned();
    Ok(AggregateRecoveryLeg {
        role: role.to_owned(),
        cycle_id,
        cycle_version: cycle.version,
        side: side_value,
        planned_quantity,
        filled_quantity,
        allocations,
        cross_leg_id: cross_leg.map(|value| value.0),
        cross_leg_version: cross_leg.map(|value| value.1),
        position_id: position.id,
        position_version: position.position_version,
        position_size,
        position_average_price,
        quantity_lock,
    })
}

fn validate_transition_authoritative_rows(
    before: &StateSnapshot,
    aggregate: AggregateId,
    binding: &AggregateCandidateBinding,
    transition: &AggregateFillTransitionProof,
) -> Result<(), EngineFault> {
    if aggregate.kind == AggregateKind::SameSymbol {
        return Ok(());
    }
    let leg_proof = transition
        .leg_fill
        .as_ref()
        .ok_or(EngineFault::CandidateConflict)?;
    let authoritative_leg_id = binding.leg_id.ok_or(EngineFault::CandidateConflict)?;
    let leg = before
        .cross_symbol_legs
        .iter()
        .find(|leg| leg.id == authoritative_leg_id)
        .ok_or(EngineFault::CandidateConflict)?;
    let expected_leg_filled_after = leg
        .filled_quantity
        .checked_add(transition.actual_fill_quantity)
        .map_err(|_| EngineFault::CandidateConflict)?;
    if leg_proof.leg_id != leg.id
        || leg.aggregate_group_id != aggregate.id
        || leg.role != binding.role
        || leg.cycle_id != binding.cycle_id
        || side(&leg.side).map_err(|_| EngineFault::CandidateConflict)? != binding.side
        || leg_proof.version_before != leg.version
        || leg_proof.version_after != leg.version.checked_add(1).unwrap_or(0)
        || leg_proof.planned_quantity != leg.planned_quantity
        || leg_proof.filled_quantity_before != leg.filled_quantity
        || leg_proof.filled_quantity_after != expected_leg_filled_after
    {
        return Err(EngineFault::CandidateConflict);
    }

    let lock_proof = transition
        .quantity_lock_fill
        .as_ref()
        .ok_or(EngineFault::CandidateConflict)?;
    let installed_lock = before
        .quantity_locks
        .iter()
        .find(|lock| lock.aggregate_group_id == aggregate.id && lock.role == binding.role);
    let Some(lock) = installed_lock else {
        if transition.outcome == "terminal"
            || lock_proof.version_before != 0
            || lock_proof.version_after != 1
            || lock_proof.quantity != leg.planned_quantity
            || lock_proof.consumed_quantity_before != Fixed18::from_scaled(0)
            || lock_proof.consumed_quantity_after != transition.actual_fill_quantity
            || before
                .quantity_locks
                .iter()
                .any(|lock| lock.id == lock_proof.lock_id)
        {
            return Err(EngineFault::CandidateConflict);
        }
        return Ok(());
    };
    let expected_consumed_after = lock
        .consumed_quantity
        .checked_add(transition.actual_fill_quantity)
        .map_err(|_| EngineFault::CandidateConflict)?;
    if lock_proof.lock_id != lock.id
        || lock.aggregate_group_id != aggregate.id
        || lock.role != binding.role
        || lock.cycle_id != binding.cycle_id
        || side(&lock.side).map_err(|_| EngineFault::CandidateConflict)? != binding.side
        || lock.quantity != leg.planned_quantity
        || lock.consumed_quantity != leg.filled_quantity
        || lock_proof.version_before != lock.version
        || lock_proof.version_after != lock.version.checked_add(1).unwrap_or(0)
        || lock_proof.quantity != lock.quantity
        || lock_proof.consumed_quantity_before != lock.consumed_quantity
        || lock_proof.consumed_quantity_after != expected_consumed_after
    {
        return Err(EngineFault::CandidateConflict);
    }
    Ok(())
}

fn validate_transition_post_state(
    before: &StateSnapshot,
    post: &StateSnapshot,
    aggregate: AggregateId,
    binding: &AggregateCandidateBinding,
    transition: &AggregateFillTransitionProof,
) -> Result<(), EngineFault> {
    let position = post
        .positions
        .iter()
        .find(|position| position.id == transition.position_id)
        .ok_or(EngineFault::CandidateConflict)?;
    let (position_size, position_average) = position_side(position, binding.side);
    if position.position_version != transition.position_version
        || position_size != transition.position_size_after
        || position_average != transition.position_average_price_after
        || post
            .cycles
            .iter()
            .find(|cycle| cycle.id == transition.cycle_id)
            .is_none_or(|cycle| cycle.version != transition.cycle_version)
    {
        return Err(EngineFault::CandidateConflict);
    }
    let proof_batch_ids = transition
        .batch_fills
        .iter()
        .map(|batch| batch.batch_id)
        .collect::<BTreeSet<_>>();
    for proof in &transition.batch_fills {
        let batch = post
            .virtual_batches
            .iter()
            .find(|batch| batch.id == proof.batch_id);
        match (&proof.after, batch) {
            (
                AggregateBatchPostStateProof::Active {
                    average_price_after,
                },
                Some(batch),
            ) if batch.cycle_id == proof.cycle_id
                && batch.sequence_no == proof.sequence_no
                && batch.remaining_quantity == proof.remaining_quantity_after
                && batch.average_price == *average_price_after => {}
            (
                AggregateBatchPostStateProof::Consumed {
                    average_price_after: (),
                },
                None,
            ) if transition.outcome == "terminal"
                && proof.remaining_quantity_after == Fixed18::from_scaled(0) => {}
            _ => return Err(EngineFault::CandidateConflict),
        }
    }
    for old in before
        .virtual_batches
        .iter()
        .filter(|batch| batch.cycle_id == transition.cycle_id)
    {
        if !proof_batch_ids.contains(&old.id)
            && post.virtual_batches.iter().find(|batch| batch.id == old.id) != Some(old)
        {
            return Err(EngineFault::CandidateConflict);
        }
    }
    if transition.outcome == "terminal" {
        return aggregate_children_absent(post, aggregate)
            .then_some(())
            .ok_or(EngineFault::CandidateConflict);
    }
    let old_version = aggregate_version(before, aggregate).ok_or(EngineFault::InvalidSnapshot)?;
    let new_version = aggregate_version(post, aggregate).ok_or(EngineFault::CandidateConflict)?;
    if new_version <= old_version {
        return Err(EngineFault::VersionGap);
    }
    match aggregate.kind {
        AggregateKind::SameSymbol => {
            let proof_by_id = transition
                .allocation_fills
                .iter()
                .map(|proof| (proof.allocation_id, proof))
                .collect::<BTreeMap<_, _>>();
            for old in before
                .same_symbol_allocations
                .iter()
                .filter(|allocation| allocation.aggregate_group_id == aggregate.id)
            {
                let replacement = post
                    .same_symbol_allocations
                    .iter()
                    .find(|allocation| allocation.id == old.id)
                    .ok_or(EngineFault::CandidateConflict)?;
                if let Some(proof) = proof_by_id.get(&old.id) {
                    if old.leg != binding.role
                        || old.batch_id != proof.batch_id
                        || old.applied_quantity != proof.applied_quantity_before
                        || replacement.applied_quantity != proof.applied_quantity_after
                        || replacement.leg != old.leg
                        || replacement.batch_id != old.batch_id
                        || replacement.planned_quantity != old.planned_quantity
                    {
                        return Err(EngineFault::CandidateConflict);
                    }
                } else if replacement != old {
                    return Err(EngineFault::CandidateConflict);
                }
            }
            if post.same_symbol_allocations.iter().any(|allocation| {
                allocation.aggregate_group_id == aggregate.id
                    && before
                        .same_symbol_allocations
                        .iter()
                        .all(|old| old.id != allocation.id)
            }) {
                return Err(EngineFault::CandidateConflict);
            }
        }
        AggregateKind::CrossSymbol => {
            let leg_proof = transition
                .leg_fill
                .as_ref()
                .ok_or(EngineFault::CandidateConflict)?;
            let old_leg = before
                .cross_symbol_legs
                .iter()
                .find(|leg| leg.id == leg_proof.leg_id)
                .ok_or(EngineFault::CandidateConflict)?;
            let new_leg = post
                .cross_symbol_legs
                .iter()
                .find(|leg| leg.id == leg_proof.leg_id)
                .ok_or(EngineFault::CandidateConflict)?;
            if binding.leg_id != Some(old_leg.id)
                || old_leg.aggregate_group_id != aggregate.id
                || old_leg.role != binding.role
                || old_leg.cycle_id != binding.cycle_id
                || old_leg.version != leg_proof.version_before
                || old_leg.planned_quantity != leg_proof.planned_quantity
                || old_leg.filled_quantity != leg_proof.filled_quantity_before
                || new_leg.version != leg_proof.version_after
                || new_leg.filled_quantity != leg_proof.filled_quantity_after
                || new_leg.planned_quantity != old_leg.planned_quantity
            {
                return Err(EngineFault::CandidateConflict);
            }
            if post.cross_symbol_legs.iter().any(|leg| {
                leg.aggregate_group_id == aggregate.id
                    && leg.id != old_leg.id
                    && before.cross_symbol_legs.iter().find(|old| old.id == leg.id) != Some(leg)
            }) {
                return Err(EngineFault::CandidateConflict);
            }
            let proof_allocation_ids = transition
                .allocation_fills
                .iter()
                .map(|proof| proof.allocation_id)
                .collect::<BTreeSet<_>>();
            for proof in &transition.allocation_fills {
                let allocation = post
                    .cross_symbol_allocations
                    .iter()
                    .find(|allocation| allocation.id == proof.allocation_id)
                    .ok_or(EngineFault::CandidateConflict)?;
                let before_applied = before
                    .cross_symbol_allocations
                    .iter()
                    .find(|allocation| allocation.id == proof.allocation_id)
                    .map_or(Fixed18::from_scaled(0), |allocation| {
                        allocation.applied_quantity
                    });
                if allocation.aggregate_group_id != aggregate.id
                    || allocation.leg_id != old_leg.id
                    || allocation.batch_id != proof.batch_id
                    || allocation.planned_quantity
                        != binding
                            .allocations
                            .iter()
                            .find(|expected| expected.allocation_id == Some(proof.allocation_id))
                            .map(|expected| expected.planned_quantity)
                            .ok_or(EngineFault::CandidateConflict)?
                    || before_applied != proof.applied_quantity_before
                    || allocation.applied_quantity != proof.applied_quantity_after
                {
                    return Err(EngineFault::CandidateConflict);
                }
            }
            if before.cross_symbol_allocations.iter().any(|allocation| {
                allocation.aggregate_group_id == aggregate.id
                    && !proof_allocation_ids.contains(&allocation.id)
                    && post
                        .cross_symbol_allocations
                        .iter()
                        .find(|new| new.id == allocation.id)
                        != Some(allocation)
            }) || post.cross_symbol_allocations.iter().any(|allocation| {
                allocation.aggregate_group_id == aggregate.id
                    && allocation.leg_id == old_leg.id
                    && before
                        .cross_symbol_allocations
                        .iter()
                        .all(|old| old.id != allocation.id)
                    && !proof_allocation_ids.contains(&allocation.id)
            }) {
                return Err(EngineFault::CandidateConflict);
            }
            let lock_proof = transition
                .quantity_lock_fill
                .as_ref()
                .ok_or(EngineFault::CandidateConflict)?;
            let lock = post
                .quantity_locks
                .iter()
                .find(|lock| lock.id == lock_proof.lock_id)
                .ok_or(EngineFault::CandidateConflict)?;
            let old_lock = before
                .quantity_locks
                .iter()
                .find(|lock| lock.id == lock_proof.lock_id);
            if lock.aggregate_group_id != aggregate.id
                || lock.role != binding.role
                || lock.cycle_id != binding.cycle_id
                || lock.version != lock_proof.version_after
                || lock.quantity != lock_proof.quantity
                || lock.consumed_quantity != lock_proof.consumed_quantity_after
                || old_lock.map_or(0, |value| value.version) != lock_proof.version_before
                || old_lock.map_or(Fixed18::from_scaled(0), |value| value.consumed_quantity)
                    != lock_proof.consumed_quantity_before
            {
                return Err(EngineFault::CandidateConflict);
            }
        }
    }
    Ok(())
}

fn aggregate_children_absent(snapshot: &StateSnapshot, aggregate: AggregateId) -> bool {
    let root_absent = aggregate_version(snapshot, aggregate).is_none();
    let dependency_absent = snapshot.aggregate_dependencies.iter().all(|dependency| {
        dependency.kind != aggregate_kind_name(aggregate.kind) || dependency.id != aggregate.id
    });
    let owned_orders_absent = snapshot.pending_order_locks.iter().all(|order| {
        order.aggregate_owner.as_ref().is_none_or(|owner| {
            owner.kind != aggregate_kind_name(aggregate.kind)
                || owner.aggregate_group_id != aggregate.id
        })
    });
    root_absent
        && dependency_absent
        && owned_orders_absent
        && match aggregate.kind {
            AggregateKind::SameSymbol => snapshot
                .same_symbol_allocations
                .iter()
                .all(|allocation| allocation.aggregate_group_id != aggregate.id),
            AggregateKind::CrossSymbol => {
                snapshot
                    .cross_symbol_legs
                    .iter()
                    .all(|leg| leg.aggregate_group_id != aggregate.id)
                    && snapshot
                        .cross_symbol_allocations
                        .iter()
                        .all(|allocation| allocation.aggregate_group_id != aggregate.id)
                    && snapshot
                        .quantity_locks
                        .iter()
                        .all(|lock| lock.aggregate_group_id != aggregate.id)
            }
        }
}

fn position_side(position: &PositionSnapshot, side_value: Side) -> (Fixed18, Option<Fixed18>) {
    match side_value {
        Side::Long => (position.local_long_size, position.local_long_average_price),
        Side::Short => (
            position.local_short_size,
            position.local_short_average_price,
        ),
    }
}

fn ledger_side_after(
    baseline: &StateSnapshot,
    run_id: u64,
    side_value: Side,
    reductions: &BTreeMap<u64, Fixed18>,
) -> Result<(Fixed18, Option<Fixed18>), EngineFault> {
    let side_name = match side_value {
        Side::Long => "long",
        Side::Short => "short",
    };
    let cycle_ids = baseline
        .cycles
        .iter()
        .filter(|cycle| cycle.run_id == run_id && cycle.side == side_name)
        .map(|cycle| cycle.id)
        .collect::<BTreeSet<_>>();
    let mut quantity = I256::ZERO;
    let mut notional = I256::ZERO;
    for batch in baseline
        .virtual_batches
        .iter()
        .filter(|batch| cycle_ids.contains(&batch.cycle_id))
    {
        let remaining = batch
            .remaining_quantity
            .checked_sub(
                reductions
                    .get(&batch.id)
                    .copied()
                    .unwrap_or(Fixed18::from_scaled(0)),
            )
            .map_err(|_| EngineFault::CandidateConflict)?;
        if remaining <= Fixed18::from_scaled(0) {
            continue;
        }
        let units = I256::from(remaining.scaled());
        quantity = quantity.checked_add(units).ok_or(EngineFault::Domain)?;
        let weighted = units
            .checked_mul(I256::from(batch.average_price.scaled()))
            .ok_or(EngineFault::Domain)?;
        notional = notional.checked_add(weighted).ok_or(EngineFault::Domain)?;
    }
    let quantity_units = i128::try_from(quantity).map_err(|_| EngineFault::Domain)?;
    if quantity_units == 0 {
        return Ok((Fixed18::from_scaled(0), None));
    }
    let denominator = I256::from(quantity_units);
    let quotient = notional / denominator;
    let remainder = notional % denominator;
    let doubled = remainder
        .checked_mul(I256::from(2))
        .ok_or(EngineFault::Domain)?;
    let average = if doubled > denominator
        || doubled == denominator && quotient % I256::from(2) != I256::ZERO
    {
        quotient.checked_add(I256::ONE).ok_or(EngineFault::Domain)?
    } else {
        quotient
    };
    Ok((
        Fixed18::from_scaled(quantity_units),
        Some(Fixed18::from_scaled(
            i128::try_from(average).map_err(|_| EngineFault::Domain)?,
        )),
    ))
}

fn fixed(value: &str) -> Result<Fixed18, EngineFault> {
    Fixed18::parse(value).map_err(|_| EngineFault::Domain)
}

fn trim_target_allocations(
    allocations: &[TargetAllocation],
    quantity: Fixed18,
) -> Result<Vec<TargetAllocation>, EngineFault> {
    let mut remaining = quantity;
    let mut result = Vec::new();
    for allocation in allocations {
        if remaining == Fixed18::from_scaled(0) {
            break;
        }
        let applied = if allocation.quantity < remaining {
            allocation.quantity
        } else {
            remaining
        };
        result.push(TargetAllocation {
            batch_id: allocation.batch_id,
            quantity: applied,
        });
        remaining = remaining
            .checked_sub(applied)
            .map_err(|_| EngineFault::Domain)?;
    }
    if remaining != Fixed18::from_scaled(0) {
        return Err(EngineFault::Domain);
    }
    Ok(result)
}

fn aggregate_kind(value: &str) -> Result<AggregateKind, EngineFault> {
    match value {
        "same_symbol" => Ok(AggregateKind::SameSymbol),
        "cross_symbol" => Ok(AggregateKind::CrossSymbol),
        _ => Err(EngineFault::InvalidSnapshot),
    }
}

const fn aggregate_kind_name(kind: AggregateKind) -> &'static str {
    match kind {
        AggregateKind::SameSymbol => "same_symbol",
        AggregateKind::CrossSymbol => "cross_symbol",
    }
}

fn apply_aggregate_fill_records(
    snapshot: &mut StateSnapshot,
    previous: &StateSnapshot,
    update: &FillUpdate,
) -> Result<(), EngineFault> {
    let no_same =
        update.same_symbol_aggregate_groups.is_empty() && update.same_symbol_allocations.is_empty();
    let no_cross = update.cross_symbol_aggregate_groups.is_empty()
        && update.cross_symbol_legs.is_empty()
        && update.cross_symbol_allocations.is_empty()
        && update.quantity_locks.is_empty();
    if let Some(transition) = &update.aggregate_transition {
        transition
            .validate()
            .map_err(|_| EngineFault::CandidateConflict)?;
        if transition.outcome == "terminal" {
            if !no_same || !no_cross || !update.aggregate_dependencies.is_empty() {
                return Err(EngineFault::CandidateConflict);
            }
            let id = AggregateId {
                kind: aggregate_kind(&transition.kind)?,
                id: transition.aggregate_group_id,
            };
            if aggregate_version(previous, id) != Some(transition.expected_root_version) {
                return Err(EngineFault::CandidateConflict);
            }
            match id.kind {
                AggregateKind::SameSymbol => {
                    snapshot
                        .same_symbol_aggregate_groups
                        .retain(|group| group.id != id.id);
                    snapshot
                        .same_symbol_allocations
                        .retain(|allocation| allocation.aggregate_group_id != id.id);
                }
                AggregateKind::CrossSymbol => {
                    snapshot
                        .cross_symbol_aggregate_groups
                        .retain(|group| group.id != id.id);
                    snapshot
                        .cross_symbol_legs
                        .retain(|leg| leg.aggregate_group_id != id.id);
                    snapshot
                        .cross_symbol_allocations
                        .retain(|allocation| allocation.aggregate_group_id != id.id);
                    snapshot
                        .quantity_locks
                        .retain(|lock| lock.aggregate_group_id != id.id);
                }
            }
            snapshot
                .aggregate_dependencies
                .retain(|dependency| dependency.kind != transition.kind || dependency.id != id.id);
            snapshot.pending_order_locks.retain(|order| {
                order.aggregate_owner.as_ref().is_none_or(|owner| {
                    owner.kind != transition.kind || owner.aggregate_group_id != id.id
                })
            });
            return Ok(());
        }
    }
    if no_same && no_cross && update.aggregate_dependencies.is_empty() {
        return Ok(());
    }
    let transition = update
        .aggregate_transition
        .as_ref()
        .filter(|transition| transition.outcome == "active")
        .ok_or(EngineFault::CandidateConflict)?;
    if !no_same {
        if !no_cross
            || update.same_symbol_aggregate_groups.len() != 1
            || update.aggregate_dependencies.len() != 1
        {
            return Err(EngineFault::CandidateConflict);
        }
        let group = &update.same_symbol_aggregate_groups[0];
        if transition.kind != "same_symbol"
            || transition.aggregate_group_id != group.id
            || transition.expected_root_version
                != previous
                    .same_symbol_aggregate_groups
                    .iter()
                    .find(|old| old.id == group.id)
                    .map(|old| old.version)
                    .ok_or(EngineFault::CandidateConflict)?
        {
            return Err(EngineFault::CandidateConflict);
        }
        let old = previous
            .same_symbol_aggregate_groups
            .iter()
            .find(|old| old.id == group.id)
            .ok_or(EngineFault::CandidateConflict)?;
        validate_record_transition(old, old.version, group, group.version)?;
        if update
            .same_symbol_allocations
            .iter()
            .any(|allocation| allocation.aggregate_group_id != group.id)
        {
            return Err(EngineFault::CandidateConflict);
        }
        let dependency = &update.aggregate_dependencies[0];
        let old_dependency = previous
            .aggregate_dependencies
            .iter()
            .find(|old| old.kind == "same_symbol" && old.id == group.id)
            .ok_or(EngineFault::CandidateConflict)?;
        if dependency.kind != "same_symbol" || dependency.id != group.id {
            return Err(EngineFault::CandidateConflict);
        }
        validate_record_transition(
            old_dependency,
            old_dependency.version,
            dependency,
            dependency.version,
        )?;
        snapshot
            .same_symbol_aggregate_groups
            .retain(|item| item.id != group.id);
        snapshot.same_symbol_aggregate_groups.push(group.clone());
        snapshot
            .same_symbol_aggregate_groups
            .sort_by_key(|item| item.id);
        snapshot
            .same_symbol_allocations
            .retain(|item| item.aggregate_group_id != group.id);
        snapshot
            .same_symbol_allocations
            .extend(update.same_symbol_allocations.clone());
        snapshot.same_symbol_allocations.sort_by_key(|item| item.id);
        snapshot
            .aggregate_dependencies
            .retain(|item| item.kind != "same_symbol" || item.id != group.id);
        snapshot.aggregate_dependencies.push(dependency.clone());
    } else {
        if update.cross_symbol_aggregate_groups.len() != 1
            || update.aggregate_dependencies.len() != 1
        {
            return Err(EngineFault::CandidateConflict);
        }
        let group = &update.cross_symbol_aggregate_groups[0];
        if transition.kind != "cross_symbol"
            || transition.aggregate_group_id != group.id
            || transition.expected_root_version
                != previous
                    .cross_symbol_aggregate_groups
                    .iter()
                    .find(|old| old.id == group.id)
                    .map(|old| old.version)
                    .ok_or(EngineFault::CandidateConflict)?
        {
            return Err(EngineFault::CandidateConflict);
        }
        let old = previous
            .cross_symbol_aggregate_groups
            .iter()
            .find(|old| old.id == group.id)
            .ok_or(EngineFault::CandidateConflict)?;
        validate_record_transition(old, old.version, group, group.version)?;
        if update.cross_symbol_legs.len() != 2
            || update
                .cross_symbol_legs
                .iter()
                .any(|leg| leg.aggregate_group_id != group.id)
            || update
                .cross_symbol_allocations
                .iter()
                .any(|allocation| allocation.aggregate_group_id != group.id)
            || update
                .quantity_locks
                .iter()
                .any(|lock| lock.aggregate_group_id != group.id)
        {
            return Err(EngineFault::CandidateConflict);
        }
        for leg in &update.cross_symbol_legs {
            let old_leg = previous
                .cross_symbol_legs
                .iter()
                .find(|old| old.id == leg.id)
                .ok_or(EngineFault::CandidateConflict)?;
            validate_record_transition(old_leg, old_leg.version, leg, leg.version)?;
        }
        for lock in &update.quantity_locks {
            if let Some(old_lock) = previous.quantity_locks.iter().find(|old| old.id == lock.id) {
                validate_record_transition(old_lock, old_lock.version, lock, lock.version)?;
            } else if lock.version != 1 {
                return Err(EngineFault::VersionGap);
            }
        }
        let dependency = &update.aggregate_dependencies[0];
        let old_dependency = previous
            .aggregate_dependencies
            .iter()
            .find(|old| old.kind == "cross_symbol" && old.id == group.id)
            .ok_or(EngineFault::CandidateConflict)?;
        if dependency.kind != "cross_symbol" || dependency.id != group.id {
            return Err(EngineFault::CandidateConflict);
        }
        validate_record_transition(
            old_dependency,
            old_dependency.version,
            dependency,
            dependency.version,
        )?;
        snapshot
            .cross_symbol_aggregate_groups
            .retain(|item| item.id != group.id);
        snapshot.cross_symbol_aggregate_groups.push(group.clone());
        snapshot
            .cross_symbol_aggregate_groups
            .sort_by_key(|item| item.id);
        snapshot
            .cross_symbol_legs
            .retain(|item| item.aggregate_group_id != group.id);
        snapshot
            .cross_symbol_legs
            .extend(update.cross_symbol_legs.clone());
        snapshot.cross_symbol_legs.sort_by_key(|item| item.id);
        snapshot
            .cross_symbol_allocations
            .retain(|item| item.aggregate_group_id != group.id);
        snapshot
            .cross_symbol_allocations
            .extend(update.cross_symbol_allocations.clone());
        snapshot
            .cross_symbol_allocations
            .sort_by_key(|item| item.id);
        snapshot
            .quantity_locks
            .retain(|item| item.aggregate_group_id != group.id);
        snapshot
            .quantity_locks
            .extend(update.quantity_locks.clone());
        snapshot.quantity_locks.sort_by_key(|item| item.id);
        snapshot
            .aggregate_dependencies
            .retain(|item| item.kind != "cross_symbol" || item.id != group.id);
        snapshot.aggregate_dependencies.push(dependency.clone());
    }
    snapshot
        .aggregate_dependencies
        .sort_by(|left, right| (left.kind.as_str(), left.id).cmp(&(right.kind.as_str(), right.id)));
    Ok(())
}

fn aggregate_version(snapshot: &StateSnapshot, id: AggregateId) -> Option<u64> {
    match id.kind {
        AggregateKind::SameSymbol => snapshot
            .same_symbol_aggregate_groups
            .iter()
            .find(|group| group.id == id.id)
            .map(|group| group.version),
        AggregateKind::CrossSymbol => snapshot
            .cross_symbol_aggregate_groups
            .iter()
            .find(|group| group.id == id.id)
            .map(|group| group.version),
    }
}

fn cross_transition_satisfied(
    request: &ResnapshotRequest,
    snapshot: &StateSnapshot,
) -> Result<bool, EngineFault> {
    let root = request
        .aggregate
        .as_ref()
        .filter(|root| root.kind == "cross_symbol")
        .ok_or(EngineFault::InvalidSnapshot)?;
    let transition = request
        .transition
        .as_ref()
        .ok_or(EngineFault::InvalidSnapshot)?;
    if snapshot.engine_generation != request.engine_generation
        || snapshot.strategy_group_id != request.strategy_group_id
        || snapshot.config_version != request.expected_config_version
        || snapshot.state_version <= request.expected_state_version
        || transition
            .expected_position_versions
            .iter()
            .any(|expected| {
                snapshot
                    .positions
                    .iter()
                    .find(|position| position.id == expected.position_id)
                    .is_none_or(|position| position.position_version != expected.position_version)
            })
    {
        return Ok(false);
    }
    let group = snapshot
        .cross_symbol_aggregate_groups
        .iter()
        .find(|group| group.id == root.id);
    if transition.fallback_mode == "same_symbol" {
        return Ok(group.is_none());
    }
    let Some(group) = group else {
        return Ok(false);
    };
    let requested_layer =
        u8::try_from(transition.real_loss_layers).map_err(|_| EngineFault::InvalidSnapshot)?;
    if group.version <= root.version
        || group.source_symbol_id != transition.source.symbol_id
        || group.source_run_id != transition.source.run_id
        || group.source_cycle_id != transition.source.cycle_id
        || group.source_batch_id != transition.source.batch_id
        || group.source_contract != transition.source.contract
        || group.source_side != transition.source.side
        || group.target_symbol_id != transition.proposed_target.symbol_id
        || group.target_cycle_id != transition.proposed_target.cycle_id
        || group.target_contract != transition.proposed_target.contract
        || group.target_side != transition.proposed_target.side
        || group.target_reference_version != transition.proposed_target_reference_version
        || group.target_loss_layers != requested_layer
        || group.selection_version <= transition.expected_selection_version
        || group.selection_share != transition.selection_share
        || group.source_quantity != transition.source_quantity
        || group.source_contract_multiplier != transition.source_contract_multiplier
        || group.source_entry_price != transition.source_entry_price
        || group.source_notional_usdt != transition.source_notional_usdt
        || group.target_reference_quantity != transition.target_reference_quantity
        || group.target_reference_price != transition.target_reference_price
        || group.target_contract_multiplier != transition.target_contract_multiplier
        || group.raw_target_quantity != transition.raw_target_quantity
        || group.target_quantity != transition.target_quantity
    {
        return Ok(false);
    }
    Ok(snapshot.target_selections.iter().any(|selection| {
        selection.symbol_id == transition.proposed_target.symbol_id
            && selection.contract == transition.proposed_target.contract
            && selection.side == transition.proposed_target.side
            && selection.version == group.selection_version
            && selection.version > transition.expected_selection_version
            && selection.target_reference_version == transition.proposed_target_reference_version
            && selection.candidate_digest == transition.candidate_digest
            && selection.selection_seed == transition.selection_seed
            && selection.candidate_material == transition.candidate_material
            && u32::from(selection.max_loss_layers) == transition.real_loss_layers
    }))
}

fn quote_is_fresh(quote: QuoteState, now: u64) -> Result<bool, EngineFault> {
    let age = now
        .checked_sub(quote.received_at)
        .ok_or(EngineFault::Domain)?;
    Ok(age <= 200)
}

fn deterministic_tie_index(
    group: &crate::state::CrossSymbolAggregateSnapshot,
    candidates: &[TargetCandidate],
    tie_count: usize,
) -> Result<u64, EngineFault> {
    if tie_count <= 1 {
        return Ok(0);
    }
    let maximum = candidates
        .iter()
        .map(|candidate| candidate.loss_layers)
        .max()
        .ok_or(EngineFault::Domain)?;
    let mut identities = candidates
        .iter()
        .filter(|candidate| candidate.loss_layers == maximum)
        .map(|candidate| {
            format!(
                "{}:{}",
                candidate.contract,
                match candidate.side {
                    Side::Long => "long",
                    Side::Short => "short",
                }
            )
        })
        .collect::<Vec<_>>();
    identities.sort();
    let ranked = identities
        .iter()
        .enumerate()
        .map(|(index, identity)| {
            let material = format!(
                "{}|{}|{}|{}",
                group.id,
                group.version,
                identities.join(","),
                identity,
            );
            (Sha256::digest(material.as_bytes()).to_vec(), index)
        })
        .min_by(|left, right| left.cmp(right))
        .ok_or(EngineFault::Domain)?;
    u64::try_from(ranked.1).map_err(|_| EngineFault::Domain)
}

fn validate_record_transition<T: Eq>(
    previous: &T,
    previous_version: u64,
    replacement: &T,
    replacement_version: u64,
) -> Result<(), EngineFault> {
    if previous == replacement {
        return Ok(());
    }
    let expected = previous_version
        .checked_add(1)
        .ok_or(EngineFault::VersionGap)?;
    if replacement_version < expected {
        Err(EngineFault::VersionRollback)
    } else if replacement_version > expected {
        Err(EngineFault::VersionGap)
    } else {
        Ok(())
    }
}

fn checked_identity(value: Option<&str>) -> Result<&str, EngineFault> {
    let value = value.ok_or(EngineFault::IntentIdentity)?;
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .next()
            .is_some_and(|byte| byte.is_ascii_alphanumeric())
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':'))
    {
        return Err(EngineFault::IntentIdentity);
    }
    Ok(value)
}

fn operation_price(side: Side, reduce_only: bool, bid: Fixed18, ask: Fixed18) -> Fixed18 {
    match (side, reduce_only) {
        (Side::Long, false) | (Side::Short, true) => ask,
        (Side::Short, false) | (Side::Long, true) => bid,
    }
}

fn operation_side(side: Side, reduce_only: bool) -> &'static str {
    match (side, reduce_only) {
        (Side::Long, false) | (Side::Short, true) => "buy",
        (Side::Short, false) | (Side::Long, true) => "sell",
    }
}

fn validate_contract_quantity(
    quantity: Fixed18,
    minimum: Fixed18,
    maximum: Option<Fixed18>,
) -> Result<(), EngineFault> {
    if quantity < minimum || maximum.is_some_and(|limit| quantity > limit) {
        return Err(EngineFault::Domain);
    }
    Ok(())
}

fn opposite_side(side: Side) -> Side {
    match side {
        Side::Long => Side::Short,
        Side::Short => Side::Long,
    }
}

fn allows_open(
    group_status: &str,
    lifecycle: &str,
    run_status: &str,
    desired_state: &str,
    risk_action: &str,
) -> bool {
    group_status == "running"
        && lifecycle == "running"
        && run_status == "running"
        && desired_state == "running"
        && risk_action == "normal"
}

fn direction_allows(direction: &str, side: Side) -> bool {
    direction == "both"
        || matches!(
            (direction, side),
            ("long", Side::Long) | ("short", Side::Short)
        )
}

fn profit_rate(side: Side, average: Fixed18, current: Fixed18) -> Result<Fixed18, EngineFault> {
    let movement = match side {
        Side::Long => current.checked_sub(average),
        Side::Short => average.checked_sub(current),
    }
    .map_err(|_| EngineFault::Domain)?;
    movement
        .checked_mul(fixed("100")?)
        .and_then(|value| value.checked_div(average))
        .map_err(|_| EngineFault::Domain)
}

fn trigger_price_for_rate(
    side: Side,
    average: Fixed18,
    rate: Fixed18,
) -> Result<Fixed18, EngineFault> {
    let hundred = fixed("100")?;
    let factor = match side {
        Side::Long => hundred.checked_add(rate),
        Side::Short => hundred.checked_sub(rate),
    }
    .map_err(|_| EngineFault::Domain)?;
    average
        .checked_mul(factor)
        .and_then(|value| value.checked_div(hundred))
        .map_err(|_| EngineFault::Domain)
}

fn digest(material: &str) -> String {
    format!("{:x}", Sha256::digest(material.as_bytes()))
}

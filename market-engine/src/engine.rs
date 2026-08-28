//! Versioned, fail-closed strategy advancement over globally ordered BBO batches.

use std::collections::{BTreeMap, BTreeSet};

use sha2::{Digest, Sha256};

use crate::{
    Fixed18,
    dependency::{AggregateId, AggregateKind, DependencyIndex},
    domain::{
        DomainError, Side,
        cross_symbol::{
            AggregationMode, BatchQuote, CombinedPnlFormula, CrossSymbolPlanSnapshot,
            TargetAllocationBatch, TargetCandidate, TargetIdentity, TargetSelection,
            aggregation_mode, allocate_target_contracts,
            calculation_evidence as cross_calculation_evidence, executable_close,
            floating_loss_layers, parse_target_identity_material, select_target,
            source_notional_value, target_contracts,
        },
        ledger::{VirtualBatch, effective_aggregate_tail_layer, select_aggregate_slice},
        pricing::{contracts_for_margin, round_half_up_to_step},
        replenishment::{ReplenishmentTracker, advance_replenishment},
        take_profit::{
            TakeProfitRules, TakeProfitTracker, advance_take_profit, should_take_profit_from_prices,
        },
    },
    market::BboEvent,
    protocol::{
        AggregateFillTransitionProof, AggregateRootExpectation, CalculationEvidence,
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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DispatchOutcome {
    Prepared,
    Rejected,
    DefinitiveFailure,
    Submitted,
    Unknown,
    ReconciledNoFill,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DispatchUpdate {
    pub engine_generation: String,
    pub candidate_id: String,
    pub intent_id: Option<String>,
    pub outcome: DispatchOutcome,
}

#[derive(Clone, Debug, Eq, PartialEq)]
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
    allocation_ids: Vec<u64>,
    leg_id: Option<u64>,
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
    ObservedFill(AggregateFillProof),
}

#[derive(Clone, Debug)]
struct AggregateFillProof {
    candidate_id: String,
    position_id: u64,
    position_version: u64,
    state_version: u64,
    cycle_id: u64,
    cycle_version: u64,
    side: Side,
    actual_fill_quantity: Fixed18,
    post_position_quantity: Fixed18,
    post: AggregateFillState,
}

#[derive(Clone, Debug)]
enum AggregateFillState {
    Same {
        role: String,
        allocations: Vec<(u64, Fixed18)>,
    },
    Cross {
        leg_id: u64,
        leg_version: u64,
        filled_quantity: Fixed18,
        allocated_quantity: Fixed18,
        lock_version: Option<u64>,
        consumed_quantity: Fixed18,
    },
    Terminal,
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
        if snapshot.state_version < proof.state_version
            || proof.actual_fill_quantity <= Fixed18::from_scaled(0)
            || snapshot.positions.iter().all(|position| {
                position.id != proof.position_id
                    || position.position_version < proof.position_version
            })
            || snapshot
                .cycles
                .iter()
                .all(|cycle| cycle.id != proof.cycle_id || cycle.version < proof.cycle_version)
        {
            return false;
        }
        let Some(position) = snapshot
            .positions
            .iter()
            .find(|position| position.id == proof.position_id)
        else {
            return false;
        };
        let post_quantity = match proof.side {
            Side::Long => position.local_long_size,
            Side::Short => position.local_short_size,
        };
        if post_quantity != proof.post_position_quantity {
            return false;
        }
        match &proof.post {
            AggregateFillState::Same { role, allocations } => {
                allocations.iter().all(|(allocation_id, applied_quantity)| {
                    snapshot.same_symbol_allocations.iter().any(|allocation| {
                        allocation.id == *allocation_id
                            && allocation.aggregate_group_id == self.aggregate.id
                            && allocation.leg == *role
                            && allocation.applied_quantity >= *applied_quantity
                    })
                })
            }
            AggregateFillState::Cross {
                leg_id,
                leg_version,
                filled_quantity,
                allocated_quantity,
                lock_version,
                consumed_quantity,
            } => {
                let Some(leg) = snapshot
                    .cross_symbol_legs
                    .iter()
                    .find(|leg| leg.id == *leg_id && leg.aggregate_group_id == self.aggregate.id)
                else {
                    return false;
                };
                let allocated = snapshot
                    .cross_symbol_allocations
                    .iter()
                    .filter(|allocation| allocation.leg_id == *leg_id)
                    .try_fold(Fixed18::from_scaled(0), |total, allocation| {
                        total.checked_add(allocation.applied_quantity)
                    });
                let lock_ok = match lock_version {
                    Some(version) => snapshot.quantity_locks.iter().any(|lock| {
                        lock.aggregate_group_id == self.aggregate.id
                            && lock.role == leg.role
                            && lock.version >= *version
                            && lock.consumed_quantity >= *consumed_quantity
                    }),
                    None => snapshot.quantity_locks.iter().all(|lock| {
                        lock.aggregate_group_id != self.aggregate.id || lock.role != leg.role
                    }),
                };
                leg.version >= *leg_version
                    && leg.filled_quantity >= *filled_quantity
                    && allocated.is_ok_and(|total| total >= *allocated_quantity)
                    && lock_ok
            }
            AggregateFillState::Terminal => {
                if !root_absent {
                    return false;
                }
                let no_children = match self.aggregate.kind {
                    AggregateKind::SameSymbol => snapshot
                        .same_symbol_allocations
                        .iter()
                        .all(|allocation| allocation.aggregate_group_id != self.aggregate.id),
                    AggregateKind::CrossSymbol => {
                        snapshot
                            .cross_symbol_legs
                            .iter()
                            .all(|leg| leg.aggregate_group_id != self.aggregate.id)
                            && snapshot.cross_symbol_allocations.iter().all(|allocation| {
                                allocation.aggregate_group_id != self.aggregate.id
                            })
                            && snapshot
                                .quantity_locks
                                .iter()
                                .all(|lock| lock.aggregate_group_id != self.aggregate.id)
                    }
                };
                no_children
                    && snapshot.aggregate_dependencies.iter().all(|dependency| {
                        dependency.kind != aggregate_kind_name(self.aggregate.kind)
                            || dependency.id != self.aggregate.id
                    })
                    && snapshot.pending_order_locks.iter().all(|order| {
                        order.aggregate_owner.as_ref().is_none_or(|owner| {
                            owner.kind != aggregate_kind_name(self.aggregate.kind)
                                || owner.aggregate_group_id != self.aggregate.id
                        })
                    })
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct QuoteState {
    bid: Fixed18,
    ask: Fixed18,
    received_at: u64,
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
}

#[derive(Clone)]
struct InstalledState {
    snapshot: StateSnapshot,
    dependencies: DependencyIndex,
    take_profit_rules: TakeProfitRules,
    quotes: BTreeMap<String, QuoteState>,
    cycles: BTreeMap<u64, CycleRuntime>,
    aggregates: BTreeMap<AggregateId, TakeProfitTracker>,
    cross_selections: BTreeMap<u64, TargetSelection>,
    cross_plan_fingerprints: BTreeMap<u64, CrossPlanFingerprint>,
    retarget_dependencies: BTreeMap<String, Vec<AggregateId>>,
    last_receive_sequence: Option<u64>,
}

impl InstalledState {
    fn install(snapshot: StateSnapshot) -> Result<Self, EngineFault> {
        snapshot.validate()?;
        let dependencies = snapshot.dependency_index()?;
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
            snapshot,
            dependencies,
            take_profit_rules,
            quotes: BTreeMap::new(),
            cycles,
            aggregates,
            cross_selections,
            cross_plan_fingerprints,
            retarget_dependencies,
            last_receive_sequence: None,
        })
    }

    fn preserve_runtime_from(&mut self, previous: &Self) {
        self.preserve_runtime_excluding(previous, &BTreeSet::new());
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

impl StrategyEngine {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn install_snapshot(&mut self, snapshot: StateSnapshot) -> Result<(), EngineFault> {
        let installed = InstalledState::install(snapshot)?;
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
        let mut working = self.clone();
        match working.process_batch_inner(events) {
            Ok(candidates) => {
                *self = working;
                Ok(candidates)
            }
            Err(error) => {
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

    fn process_batch_inner(
        &mut self,
        events: Vec<BboEvent>,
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
            let mut drafts = self.evaluate_direct(&event)?;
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
            for id in affected {
                if self.last_affected.last().is_none_or(|last| *last != id)
                    && !self.last_affected.contains(&id)
                {
                    self.last_affected.push(id);
                }
                drafts.extend(self.evaluate_aggregate(id, &event)?);
            }
            let accepted = self.freeze_drafts(drafts)?;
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
                AggregateRecoveryRequirement::ObservedFill(proof),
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
        let mut snapshot = previous.snapshot.clone();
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
        if transition.kind != aggregate_kind_name(id.kind)
            || transition.aggregate_group_id != id.id
            || transition.expected_root_version != old_root_version
            || transition.leg != binding.role
            || transition.cycle_id != binding.cycle_id
            || transition.position_id != update.position_id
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
        let (before_quantity, post_position_quantity) = match binding.side {
            Side::Long => (
                current_position.local_long_size,
                replacement.local_long_size,
            ),
            Side::Short => (
                current_position.local_short_size,
                replacement.local_short_size,
            ),
        };
        let position_delta = before_quantity
            .checked_sub(post_position_quantity)
            .map_err(|_| EngineFault::CandidateConflict)?;
        if position_delta != transition.actual_fill_quantity
            || position_delta > pending.candidate.quantity
        {
            return Err(EngineFault::CandidateConflict);
        }
        let mut working = self.clone();
        working.install_fill_state(update, &pending.purpose)?;
        let post = &working
            .state
            .as_ref()
            .ok_or(EngineFault::NotInstalled)?
            .snapshot;
        if transition.outcome == "terminal" {
            if aggregate_version(post, id).is_some() {
                return Err(EngineFault::CandidateConflict);
            }
            return Ok(AggregateFillProof {
                candidate_id: update.candidate_id.clone(),
                position_id: update.position_id,
                position_version: update.position_version,
                state_version: update.state_version,
                cycle_id: binding.cycle_id,
                cycle_version: transition.cycle_version,
                side: binding.side,
                actual_fill_quantity: transition.actual_fill_quantity,
                post_position_quantity,
                post: AggregateFillState::Terminal,
            });
        }
        let fill_state = match id.kind {
            AggregateKind::SameSymbol => {
                let old_group = state
                    .snapshot
                    .same_symbol_aggregate_groups
                    .iter()
                    .find(|group| group.id == id.id)
                    .ok_or(EngineFault::InvalidSnapshot)?;
                let new_group = post
                    .same_symbol_aggregate_groups
                    .iter()
                    .find(|group| group.id == id.id)
                    .ok_or(EngineFault::InvalidSnapshot)?;
                if new_group.version <= old_group.version {
                    return Err(EngineFault::VersionGap);
                }
                let mut changed = Vec::new();
                let mut applied_delta = Fixed18::from_scaled(0);
                for old in state
                    .snapshot
                    .same_symbol_allocations
                    .iter()
                    .filter(|allocation| allocation.aggregate_group_id == id.id)
                {
                    let replacement = post
                        .same_symbol_allocations
                        .iter()
                        .find(|allocation| allocation.id == old.id)
                        .ok_or(EngineFault::CandidateConflict)?;
                    if replacement.applied_quantity == old.applied_quantity {
                        continue;
                    }
                    if replacement.leg != binding.role || !binding.allocation_ids.contains(&old.id)
                    {
                        return Err(EngineFault::CandidateConflict);
                    }
                    let delta = replacement
                        .applied_quantity
                        .checked_sub(old.applied_quantity)
                        .map_err(|_| EngineFault::CandidateConflict)?;
                    applied_delta = applied_delta
                        .checked_add(delta)
                        .map_err(|_| EngineFault::Domain)?;
                    changed.push((old.id, replacement.applied_quantity));
                }
                if changed.is_empty() || applied_delta != transition.actual_fill_quantity {
                    return Err(EngineFault::CandidateConflict);
                }
                AggregateFillState::Same {
                    role: binding.role.clone(),
                    allocations: changed,
                }
            }
            AggregateKind::CrossSymbol => {
                let old_group = state
                    .snapshot
                    .cross_symbol_aggregate_groups
                    .iter()
                    .find(|group| group.id == id.id)
                    .ok_or(EngineFault::InvalidSnapshot)?;
                let new_group = post
                    .cross_symbol_aggregate_groups
                    .iter()
                    .find(|group| group.id == id.id)
                    .ok_or(EngineFault::InvalidSnapshot)?;
                if new_group.version <= old_group.version {
                    return Err(EngineFault::VersionGap);
                }
                let leg_id = binding.leg_id.ok_or(EngineFault::CandidateConflict)?;
                let old = state
                    .snapshot
                    .cross_symbol_legs
                    .iter()
                    .find(|leg| leg.id == leg_id && leg.aggregate_group_id == id.id)
                    .ok_or(EngineFault::CandidateConflict)?;
                let leg = post
                    .cross_symbol_legs
                    .iter()
                    .find(|leg| leg.id == leg_id && leg.aggregate_group_id == id.id)
                    .ok_or(EngineFault::CandidateConflict)?;
                let delta = leg
                    .filled_quantity
                    .checked_sub(old.filled_quantity)
                    .map_err(|_| EngineFault::Domain)?;
                if delta != transition.actual_fill_quantity
                    || leg.role != binding.role
                    || leg.cycle_id != binding.cycle_id
                    || leg.contract != pending.candidate.contract
                    || pending.candidate.side
                        != match side(&leg.side)? {
                            Side::Long => "sell",
                            Side::Short => "buy",
                        }
                {
                    return Err(EngineFault::CandidateConflict);
                }
                if post.cross_symbol_legs.iter().any(|candidate_leg| {
                    candidate_leg.aggregate_group_id == id.id
                        && candidate_leg.id != leg_id
                        && state.snapshot.cross_symbol_legs.iter().any(|old_leg| {
                            old_leg.id == candidate_leg.id
                                && old_leg.filled_quantity != candidate_leg.filled_quantity
                        })
                }) {
                    return Err(EngineFault::CandidateConflict);
                }
                let allocated_quantity = post
                    .cross_symbol_allocations
                    .iter()
                    .filter(|allocation| allocation.leg_id == leg.id)
                    .try_fold(Fixed18::from_scaled(0), |sum, allocation| {
                        sum.checked_add(allocation.applied_quantity)
                    })
                    .map_err(|_| EngineFault::Domain)?;
                let lock = post
                    .quantity_locks
                    .iter()
                    .find(|lock| lock.aggregate_group_id == id.id && lock.role == leg.role);
                AggregateFillState::Cross {
                    leg_id: leg.id,
                    leg_version: leg.version,
                    filled_quantity: leg.filled_quantity,
                    allocated_quantity,
                    lock_version: lock.map(|lock| lock.version),
                    consumed_quantity: lock
                        .map(|lock| lock.consumed_quantity)
                        .unwrap_or(leg.filled_quantity),
                }
            }
        };
        Ok(AggregateFillProof {
            candidate_id: update.candidate_id.clone(),
            position_id: update.position_id,
            position_version: update.position_version,
            state_version: update.state_version,
            cycle_id: binding.cycle_id,
            cycle_version: transition.cycle_version,
            side: binding.side,
            actual_fill_quantity: transition.actual_fill_quantity,
            post_position_quantity,
            post: fill_state,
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
            });
        }
        for order in &state.snapshot.pending_order_locks {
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
            AggregationMode::CrossSymbol => "cross_symbol",
            AggregationMode::SameSymbolFallback => "same_symbol",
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
                    self.evaluate_take_profit(&run, &cycle, &position, &batches, event)?
                {
                    result.push(candidate);
                    continue;
                }
                if open_allowed
                    && let Some(candidate) = self.evaluate_base_refill(
                        &run,
                        &cycle,
                        &position,
                        &symbol,
                        &metadata,
                        &run_tracker,
                        event,
                    )?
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

    #[allow(clippy::too_many_arguments)]
    fn evaluate_base_refill(
        &self,
        run: &crate::state::StrategyRunSnapshot,
        cycle: &SideCycleSnapshot,
        position: &PositionSnapshot,
        symbol: &crate::state::StrategySymbolSnapshot,
        metadata: &crate::state::ContractMetadataSnapshot,
        run_tracker: &crate::state::RunTrackerSnapshot,
        event: &BboEvent,
    ) -> Result<Option<CandidateDraft>, EngineFault> {
        if !symbol.cross_first_order_aggregate_enabled
            || !matches!(
                run_tracker.cross_first_order_aggregate_status.as_str(),
                "enabled_waiting_cycle" | "enabled"
            )
        {
            return Ok(None);
        }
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
        let crossed = match cycle_side {
            Side::Long => executable >= reference_price,
            Side::Short => executable <= reference_price,
        };
        if !crossed {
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

    fn evaluate_take_profit(
        &mut self,
        run: &crate::state::StrategyRunSnapshot,
        cycle: &SideCycleSnapshot,
        position: &PositionSnapshot,
        batches: &[VirtualBatch],
        event: &BboEvent,
    ) -> Result<Option<CandidateDraft>, EngineFault> {
        let cycle_side = side(&cycle.side)?;
        let close = operation_price(cycle_side, true, event.bid, event.ask);
        let (average, quantity, layer, share, batch_ids) = if batches.len() == 1 {
            let batch = &batches[0];
            (
                batch.average_price,
                batch.remaining_quantity,
                1_u32,
                None,
                vec![batch.id.to_string()],
            )
        } else {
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
            (
                slice.average_price,
                slice.quantity,
                u32::from(effective_aggregate_tail_layer(batches)?),
                Some(slice.selection_share),
                vec![
                    slice.base_batch_id.to_string(),
                    slice.tail_batch_id.to_string(),
                ],
            )
        };
        let rate = profit_rate(cycle_side, average, close)?;
        let rules = self
            .state
            .as_ref()
            .ok_or(EngineFault::NotInstalled)?
            .take_profit_rules;
        let previous = self
            .state
            .as_ref()
            .and_then(|state| state.cycles.get(&cycle.id))
            .copied()
            .ok_or(EngineFault::InvalidSnapshot)?;
        let tracker = advance_take_profit(Some(&previous.take_profit), rate, &rules)?;
        self.state
            .as_mut()
            .and_then(|state| state.cycles.get_mut(&cycle.id))
            .ok_or(EngineFault::InvalidSnapshot)?
            .take_profit = tracker;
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
            target_reference_price: Some(average),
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
            actual_layer: Some(u32::from(group.opposite_layer_count)),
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
                    u32::from(group.opposite_layer_count),
                    event,
                    group.version,
                    evidence,
                    Some(AggregateCandidateBinding {
                        aggregate: id,
                        role: "initiator".to_owned(),
                        cycle_id: group.initiator_cycle_id,
                        side: initiator_side,
                        allocation_ids: allocations
                            .iter()
                            .filter(|allocation| {
                                allocation.leg == "initiator"
                                    && allocation.applied_quantity < allocation.planned_quantity
                            })
                            .map(|allocation| allocation.id)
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
                    u32::from(group.opposite_layer_count),
                    event,
                    group.version,
                    evidence,
                    Some(AggregateCandidateBinding {
                        aggregate: id,
                        role: "opposite".to_owned(),
                        cycle_id: group.opposite_cycle_id,
                        side: opposite_side(initiator_side),
                        allocation_ids: allocations
                            .iter()
                            .filter(|allocation| {
                                allocation.leg == "opposite"
                                    && allocation.applied_quantity < allocation.planned_quantity
                            })
                            .map(|allocation| allocation.id)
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
        let prior = state
            .cross_selections
            .get(&group.id)
            .cloned()
            .ok_or(EngineFault::InvalidSnapshot)?;
        if aggregation_mode(&group.source_contract, &group.target_contract)?
            == AggregationMode::SameSymbolFallback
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
                AggregationMode::SameSymbolFallback,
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
        let mode = aggregation_mode(&group.source_contract, &selected.contract)?;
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
        if plan_changed || mode == AggregationMode::SameSymbolFallback {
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
        let virtual_base_batch_id = target_tracker
            .rolling_base_batch_id
            .ok_or(EngineFault::InvalidSnapshot)?;
        let allocation = allocate_target_contracts(
            &self.target_allocation_batches(target_cycle_id)?,
            virtual_base_batch_id,
            metric.target_quantity,
        )?;
        let Some(trigger_rate) = tracker.trigger_rate else {
            return Ok(Vec::new());
        };
        if metric.rate > trigger_rate {
            return Ok(Vec::new());
        }
        let mut batch_ids = vec![group.source_batch_id.to_string()];
        batch_ids.extend(
            allocation
                .allocations
                .iter()
                .map(|item| item.batch_id.to_string()),
        );
        batch_ids.sort();
        batch_ids.dedup();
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
                allocation.actual_quantity,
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
            drafts.push(
                self.candidate(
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
                        allocation_ids: self
                            .state
                            .as_ref()
                            .ok_or(EngineFault::NotInstalled)?
                            .snapshot
                            .cross_symbol_allocations
                            .iter()
                            .filter(|allocation| allocation.leg_id == leg_id)
                            .map(|allocation| allocation.id)
                            .collect(),
                        leg_id: Some(leg_id),
                    }),
                )?,
            );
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
        let candidate_material = format!(
            "{trigger_identity}|{contract}|{order_side}|{quantity}|{reduce_only}|{position_version}"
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
        let mut result = Vec::new();
        for (conflict, group) in grouped {
            let scope = group
                .first()
                .map(|draft| draft.scope.clone())
                .ok_or(EngineFault::CandidateConflict)?;
            if group.iter().any(|draft| draft.scope != scope)
                || self.snapshot_locks.iter().any(|lock| {
                    let owner_bypass = matches!(
                        (lock.allowed_owner, &conflict),
                        (Some(owner), ConflictKey::Aggregate(id)) if owner == *id
                    );
                    lock.scope.overlaps(&scope) && !owner_bypass
                })
                || self
                    .pending
                    .values()
                    .any(|pending| pending.scope.overlaps(&scope))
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
                    let candidate = TargetCandidate {
                        contract: symbol.contract.clone(),
                        side: cycle_side,
                        loss_layers: floating_loss_layers(&batches, cycle_side, close)?,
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

fn fixed(value: &str) -> Result<Fixed18, EngineFault> {
    Fixed18::parse(value).map_err(|_| EngineFault::Domain)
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

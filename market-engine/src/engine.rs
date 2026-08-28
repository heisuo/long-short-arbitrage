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
            floating_loss_layers, select_target, source_notional_value, target_contracts,
        },
        ledger::{VirtualBatch, effective_aggregate_tail_layer, select_aggregate_slice},
        pricing::{contracts_for_margin, round_half_up_to_step},
        replenishment::{ReplenishmentTracker, advance_replenishment},
        take_profit::{
            TakeProfitRules, TakeProfitTracker, advance_take_profit, should_take_profit_from_prices,
        },
    },
    market::BboEvent,
    protocol::{CalculationEvidence, OrderCandidate},
    state::{
        CycleTrackerSnapshot, PositionSnapshot, SideCycleSnapshot, StateError, StateSnapshot,
        VirtualBatchSnapshot, side,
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
    Cycle(u64),
    Aggregate(AggregateId),
}

#[derive(Clone, Debug)]
struct PendingCandidate {
    conflict: ConflictKey,
    position_id: u64,
    intent_id: Option<String>,
    phase: PendingPhase,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct QuoteState {
    bid: Fixed18,
    ask: Fixed18,
    exchange_time_ms: u64,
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
            let selection_candidates = snapshot
                .target_selections
                .iter()
                .filter(|candidate| candidate.max_loss_layers == group.target_loss_layers)
                .map(|candidate| {
                    Ok(TargetIdentity {
                        contract: candidate.contract.clone(),
                        side: side(&candidate.side)?,
                    })
                })
                .collect::<Result<Vec<_>, EngineFault>>()?;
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
        }
        Ok(Self {
            snapshot,
            dependencies,
            take_profit_rules,
            quotes: BTreeMap::new(),
            cycles,
            aggregates,
            last_receive_sequence: None,
        })
    }

    fn preserve_runtime_from(&mut self, previous: &Self) {
        self.preserve_runtime_excluding(previous, &BTreeSet::new());
    }

    fn preserve_runtime_excluding(&mut self, previous: &Self, excluded_cycles: &BTreeSet<u64>) {
        self.quotes = previous.quotes.clone();
        self.last_receive_sequence = previous.last_receive_sequence;
        for (id, tracker) in &previous.cycles {
            if !excluded_cycles.contains(id)
                && let Some(next) = self.cycles.get_mut(id)
            {
                *next = *tracker;
            }
        }
        for (id, tracker) in &previous.aggregates {
            if let Some(next) = self.aggregates.get_mut(id) {
                *next = *tracker;
            }
        }
    }
}

#[derive(Clone)]
struct CandidateDraft {
    candidate: OrderCandidate,
    conflict: ConflictKey,
    position_id: u64,
}

#[derive(Default)]
pub struct StrategyEngine {
    state: Option<InstalledState>,
    pending: BTreeMap<String, PendingCandidate>,
    conflicts: BTreeMap<ConflictKey, BTreeSet<String>>,
    snapshot_locks: BTreeSet<ConflictKey>,
    requires_resnapshot: bool,
    last_affected: Vec<AggregateId>,
}

impl StrategyEngine {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn install_snapshot(&mut self, snapshot: StateSnapshot) -> Result<(), EngineFault> {
        let installed = InstalledState::install(snapshot)?;
        self.state = Some(installed);
        self.pending.clear();
        self.conflicts.clear();
        self.snapshot_locks.clear();
        self.requires_resnapshot = false;
        self.last_affected.clear();
        self.install_durable_locks()?;
        Ok(())
    }

    pub fn replace_config(&mut self, snapshot: StateSnapshot) -> Result<(), EngineFault> {
        if self.requires_resnapshot {
            return Err(EngineFault::ResnapshotRequired);
        }
        let previous = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        if snapshot.engine_generation != previous.snapshot.engine_generation
            || snapshot.strategy_group_id != previous.snapshot.strategy_group_id
        {
            return Err(EngineFault::StaleGeneration);
        }
        let expected_config = previous
            .snapshot
            .config_version
            .checked_add(1)
            .ok_or(EngineFault::VersionGap)?;
        let expected_state = previous
            .snapshot
            .state_version
            .checked_add(1)
            .ok_or(EngineFault::VersionGap)?;
        if snapshot.config_version < expected_config || snapshot.state_version < expected_state {
            return Err(EngineFault::VersionRollback);
        }
        if snapshot.config_version > expected_config || snapshot.state_version > expected_state {
            self.requires_resnapshot = true;
            return Err(EngineFault::VersionGap);
        }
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
            DispatchOutcome::Rejected | DispatchOutcome::DefinitiveFailure => {
                if let Some(intent) = update.intent_id.as_deref() {
                    let intent = checked_identity(Some(intent))?;
                    if pending
                        .intent_id
                        .as_deref()
                        .is_some_and(|known| known != intent)
                    {
                        return Err(EngineFault::IntentIdentity);
                    }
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
        let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        let current_position = state
            .snapshot
            .positions
            .iter()
            .find(|position| position.id == update.position_id)
            .ok_or(EngineFault::CandidateConflict)?;
        let expected_position = current_position
            .position_version
            .checked_add(1)
            .ok_or(EngineFault::VersionGap)?;
        let expected_state = state
            .snapshot
            .state_version
            .checked_add(1)
            .ok_or(EngineFault::VersionGap)?;
        if update.position_version < expected_position || update.state_version < expected_state {
            return Err(EngineFault::VersionRollback);
        }
        if update.position_version > expected_position || update.state_version > expected_state {
            self.requires_resnapshot = true;
            return Err(EngineFault::VersionGap);
        }

        if let Some(position) = &update.position {
            if position.id != update.position_id
                || position.position_version != update.position_version
                || update.cycles.is_empty()
            {
                return Err(EngineFault::CandidateConflict);
            }
            self.install_fill_state(&update)?;
        } else {
            let state = self.state.as_mut().ok_or(EngineFault::NotInstalled)?;
            state.snapshot.state_version = update.state_version;
            let run = state
                .snapshot
                .runs
                .iter_mut()
                .find(|run| run.id == update.position_id)
                .ok_or(EngineFault::CandidateConflict)?;
            run.position_version = update.position_version;
            let position = state
                .snapshot
                .positions
                .iter_mut()
                .find(|position| position.id == update.position_id)
                .ok_or(EngineFault::CandidateConflict)?;
            position.position_version = update.position_version;
            if update.terminal {
                self.snapshot_locks.insert(pending.conflict.clone());
            }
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

    fn install_fill_state(&mut self, update: &FillUpdate) -> Result<(), EngineFault> {
        let previous = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        let mut snapshot = previous.snapshot.clone();
        snapshot.state_version = update.state_version;
        let replacement = update
            .position
            .clone()
            .ok_or(EngineFault::CandidateConflict)?;
        let run_id = replacement.run_id;
        let position_id = replacement.id;
        let affected_cycle_ids = update
            .cycles
            .iter()
            .map(|cycle| cycle.id)
            .collect::<BTreeSet<_>>();
        let expected_cycle_ids = previous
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
        if affected_cycle_ids != expected_cycle_ids
            || tracker_cycle_ids != affected_cycle_ids
            || update.cycles.iter().any(|cycle| cycle.run_id != run_id)
            || update
                .virtual_batches
                .iter()
                .any(|batch| !affected_cycle_ids.contains(&batch.cycle_id))
        {
            return Err(EngineFault::CandidateConflict);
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
        if !update.cycles.is_empty() {
            let ids = affected_cycle_ids.clone();
            snapshot.cycles.retain(|cycle| !ids.contains(&cycle.id));
            snapshot.cycles.extend(update.cycles.clone());
            snapshot.cycles.sort_by_key(|cycle| cycle.id);
            snapshot
                .cycle_trackers
                .retain(|tracker| !ids.contains(&tracker.cycle_id));
            snapshot
                .cycle_trackers
                .extend(update.cycle_trackers.clone());
            snapshot.cycle_trackers.sort_by_key(|tracker| tracker.id);
            snapshot
                .virtual_batches
                .retain(|batch| !ids.contains(&batch.cycle_id));
            snapshot
                .virtual_batches
                .extend(update.virtual_batches.clone());
            snapshot.virtual_batches.sort_by_key(|batch| batch.id);
        }
        let mut installed = InstalledState::install(snapshot)?;
        installed.preserve_runtime_excluding(previous, &affected_cycle_ids);
        self.state = Some(installed);
        Ok(())
    }

    fn install_durable_locks(&mut self) -> Result<(), EngineFault> {
        self.snapshot_locks.clear();
        let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        for order in &state.snapshot.pending_order_locks {
            self.snapshot_locks
                .insert(ConflictKey::Cycle(order.cycle_id));
        }
        for leg in &state.snapshot.cross_symbol_legs {
            if matches!(
                leg.status.as_str(),
                "prepared" | "submitted" | "unknown" | "partially_filled"
            ) {
                self.snapshot_locks
                    .insert(ConflictKey::Aggregate(AggregateId {
                        kind: AggregateKind::CrossSymbol,
                        id: leg.aggregate_group_id,
                    }));
            }
        }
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
        let quote = QuoteState {
            bid: event.bid,
            ask: event.ask,
            exchange_time_ms: event.exchange_time_ms,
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
                if self.cycle_bound_to_cross(cycle.id)? {
                    continue;
                }
                let cycle_side = side(&cycle.side)?;
                if !direction_allows(&symbol.direction, cycle_side) {
                    continue;
                }
                let batches = self.active_batches(cycle.id)?;
                if batches.is_empty() {
                    if !matches!(cycle.status.as_str(), "paused" | "complete" | "error")
                        && allows_open(&symbol.lifecycle_state, &run.status, &run.desired_state)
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
                if allows_open(&symbol.lifecycle_state, &run.status, &run.desired_state)
                    && symbol.replenishment_enabled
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
            let slice = select_aggregate_slice(batches, symbol_share)?;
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
            quantity_before_rounding: Some(group.net_quantity),
            quantity_after_rounding: Some(group.net_quantity),
            batch_ids: self
                .state
                .as_ref()
                .ok_or(EngineFault::NotInstalled)?
                .snapshot
                .same_symbol_allocations
                .iter()
                .filter(|allocation| allocation.aggregate_group_id == group.id)
                .map(|allocation| allocation.batch_id.to_string())
                .collect(),
        };
        Ok(vec![
            self.candidate(
                ConflictKey::Aggregate(id),
                initiator_position,
                "cross_take_profit",
                &run.contract,
                initiator_side,
                group.initiator_quantity,
                true,
                u32::from(group.opposite_layer_count),
                event,
                group.version,
                common.clone(),
            )?,
            self.candidate(
                ConflictKey::Aggregate(id),
                opposite_position,
                "cross_take_profit",
                &run.contract,
                opposite_side(initiator_side),
                group.aggregate_quantity,
                true,
                u32::from(group.opposite_layer_count),
                event,
                group.version,
                common,
            )?,
        ])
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
        if aggregation_mode(&group.source_contract, &group.target_contract)?
            == AggregationMode::SameSymbolFallback
        {
            return Ok(Vec::new());
        }
        if event.contract.as_str() != group.source_contract
            && event.contract.as_str() != group.target_contract
        {
            return Ok(Vec::new());
        }
        let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        let Some(source_quote) = state.quotes.get(&group.source_contract).copied() else {
            return Ok(Vec::new());
        };
        let Some(target_quote) = state.quotes.get(&group.target_contract).copied() else {
            return Ok(Vec::new());
        };
        let source_side = side(&group.source_side)?;
        let target_side = side(&group.target_side)?;
        let source_close = executable_close(source_side, source_quote.bid, source_quote.ask)?;
        let target_close = executable_close(target_side, target_quote.bid, target_quote.ask)?;
        let selection = state
            .snapshot
            .target_selections
            .iter()
            .find(|selection| {
                selection.symbol_id == group.target_symbol_id
                    && selection.contract == group.target_contract
                    && selection.side == group.target_side
                    && selection.version == group.selection_version
            })
            .cloned()
            .ok_or(EngineFault::InvalidSnapshot)?;
        let dynamic_candidates = self.target_candidates()?;
        let prior = TargetSelection {
            contract: selection.contract.clone(),
            side: side(&selection.side)?,
            loss_layers: selection.max_loss_layers,
            candidate_digest: selection.candidate_digest.clone(),
            selection_seed: selection.selection_seed,
        };
        let Some(selected) =
            select_target(&dynamic_candidates, Some(&prior), selection.selection_seed)?
        else {
            return Ok(Vec::new());
        };
        if selected.contract == group.source_contract {
            return Ok(Vec::new());
        }
        if selected.contract != group.target_contract || selected.side != target_side {
            return Ok(Vec::new());
        }
        let candidates = dynamic_candidates
            .iter()
            .filter(|candidate| candidate.loss_layers == selected.loss_layers)
            .map(|candidate| TargetIdentity {
                contract: candidate.contract.clone(),
                side: candidate.side,
            })
            .collect::<Vec<_>>();
        let size_step = state
            .snapshot
            .contracts
            .iter()
            .find(|metadata| metadata.contract == group.target_contract)
            .map(|metadata| metadata.quantity_step)
            .ok_or(EngineFault::InvalidSnapshot)?;
        let sizing = target_contracts(
            group.source_quantity,
            group.source_contract_multiplier,
            group.source_entry_price,
            group.target_contract_multiplier,
            group.target_reference_price,
            selected.loss_layers,
            size_step,
        )?;
        let source_notional = source_notional_value(
            group.source_quantity,
            group.source_contract_multiplier,
            group.source_entry_price,
        )?;
        let formula = CombinedPnlFormula::install(CrossSymbolPlanSnapshot {
            source_side,
            source_quantity: group.source_quantity,
            source_contract_multiplier: group.source_contract_multiplier,
            source_tail_fill_price: group.source_entry_price,
            target_contract: group.target_contract.clone(),
            target_side,
            target_contract_multiplier: group.target_contract_multiplier,
            target_reference_price: group.target_reference_price,
            real_target_layer: selected.loss_layers,
            size_step,
            source_notional_usdt: source_notional,
            selection_share: sizing.selection_share,
            raw_target_quantity: sizing.raw_target_quantity,
            target_quantity: sizing.target_quantity,
            selection_seed: selected.selection_seed,
            candidate_digest: selected.candidate_digest,
            selection_candidates: candidates,
        })?;
        let metric = cross_calculation_evidence(&formula, source_close, target_close)?;
        validate_contract_quantity(
            metric.target_quantity,
            state
                .snapshot
                .contracts
                .iter()
                .find(|metadata| metadata.contract == group.target_contract)
                .map(|metadata| metadata.quantity_min)
                .ok_or(EngineFault::InvalidSnapshot)?,
            state
                .snapshot
                .contracts
                .iter()
                .find(|metadata| metadata.contract == group.target_contract)
                .and_then(|metadata| metadata.quantity_max),
        )?;
        let target_tracker = state
            .snapshot
            .cycle_trackers
            .iter()
            .find(|tracker| tracker.cycle_id == group.target_cycle_id)
            .ok_or(EngineFault::InvalidSnapshot)?;
        let virtual_base_batch_id = target_tracker
            .rolling_base_batch_id
            .ok_or(EngineFault::InvalidSnapshot)?;
        let allocation = allocate_target_contracts(
            &self.target_allocation_batches(group.target_cycle_id)?,
            virtual_base_batch_id,
            metric.target_quantity,
        )?;
        let previous = state
            .aggregates
            .get(&id)
            .copied()
            .ok_or(EngineFault::InvalidSnapshot)?;
        let rules = state.take_profit_rules;
        let tracker = advance_take_profit(Some(&previous), metric.rate, &rules)?;
        self.state
            .as_mut()
            .and_then(|state| state.aggregates.get_mut(&id))
            .ok_or(EngineFault::InvalidSnapshot)?
            .clone_from(&tracker);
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
        let legs = self
            .state
            .as_ref()
            .ok_or(EngineFault::NotInstalled)?
            .snapshot
            .cross_symbol_legs
            .iter()
            .filter(|leg| leg.aggregate_group_id == group.id)
            .cloned()
            .collect::<Vec<_>>();
        let mut drafts = Vec::new();
        for leg in legs {
            let planned_quantity = match leg.role.as_str() {
                "source" => group.source_quantity,
                "target" => allocation.actual_quantity,
                _ => return Err(EngineFault::InvalidSnapshot),
            };
            let quantity = planned_quantity
                .checked_sub(leg.filled_quantity)
                .map_err(|_| EngineFault::Domain)?;
            if quantity <= fixed("0")? {
                continue;
            }
            let leg_side = side(&leg.side)?;
            let leg_quote = if leg.contract == group.source_contract {
                source_quote
            } else {
                target_quote
            };
            let evidence = CalculationEvidence {
                trigger_price: trigger_rate,
                bid: leg_quote.bid,
                ask: leg_quote.ask,
                interval_peak: Some(tracker.peak_rate),
                callback_price: Some(metric.rate),
                actual_layer: Some(u32::from(metric.real_target_layer)),
                share: Some(metric.selection_share),
                source_value: Some(metric.source_notional_usdt),
                target_reference_price: Some(group.target_reference_price),
                quantity_before_rounding: Some(metric.raw_target_quantity),
                quantity_after_rounding: Some(metric.target_quantity),
                batch_ids: batch_ids.clone(),
            };
            drafts.push(self.candidate(
                ConflictKey::Aggregate(id),
                self.position_for_cycle(leg.cycle_id)?,
                "cross_take_profit",
                &leg.contract,
                leg_side,
                quantity,
                true,
                u32::from(metric.real_target_layer),
                event,
                group.version,
                evidence,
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
                quote_received_at: event.exchange_time_ms,
                config_version: state.snapshot.config_version,
                position_version,
                aggregate_group_version: aggregate_version,
                calculation_evidence,
            },
            conflict,
            position_id,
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
            if self.snapshot_locks.contains(&conflict) || self.conflicts.contains_key(&conflict) {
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
                        conflict: conflict.clone(),
                        position_id: draft.position_id,
                        intent_id: None,
                        phase: PendingPhase::Candidate,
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

    fn cycle_bound_to_cross(&self, cycle_id: u64) -> Result<bool, EngineFault> {
        let state = self.state.as_ref().ok_or(EngineFault::NotInstalled)?;
        Ok(state
            .snapshot
            .cross_symbol_aggregate_groups
            .iter()
            .any(|group| {
                group.source_contract != group.target_contract
                    && (group.source_cycle_id == cycle_id || group.target_cycle_id == cycle_id)
            }))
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

    fn target_candidates(&self) -> Result<Vec<TargetCandidate>, EngineFault> {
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
                    vec![group.source_cycle_id, group.target_cycle_id]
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

fn allows_open(lifecycle: &str, run_status: &str, desired_state: &str) -> bool {
    matches!(lifecycle, "running" | "start_requested")
        && matches!(run_status, "running" | "starting")
        && desired_state == "running"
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

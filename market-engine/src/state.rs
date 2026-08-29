//! Strict, secret-free mirror of the Python market-engine state snapshot.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::{self, Display, Formatter},
};

use ethnum::I256;
use serde::{Deserialize, Serialize};

use crate::{
    Fixed18,
    dependency::{AggregateDependency, AggregateId, AggregateKind, DependencyIndex},
    domain::{
        Side,
        cross_symbol::{TargetSelection, validate_selection_material},
        take_profit::{TakeProfitRules, TakeProfitTier},
    },
    gate::Contract,
};

macro_rules! snapshot_record {
    ($name:ident { $($field:ident : $ty:ty),* $(,)? }) => {
        #[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
        #[serde(deny_unknown_fields)]
        pub struct $name {
            $(pub $field: $ty),*
        }
    };
}

snapshot_record!(StrategyRuleSnapshot {
    id: u64,
    layer_no: u8,
    quantity_multiple: Fixed18,
    price_gap_rate: Fixed18,
    callback_rate: Fixed18,
});

snapshot_record!(TakeProfitTierSnapshot {
    id: u64,
    tier_no: u8,
    activation_profit_rate: Fixed18,
    peak_drawdown_rate: Fixed18,
});

snapshot_record!(StrategySymbolSnapshot {
    id: u64,
    strategy_id: u64,
    contract: String,
    lifecycle_state: String,
    direction: String,
    cycle_mode: String,
    leverage: Fixed18,
    base_margin_usdt: Fixed18,
    opening_double_enabled: bool,
    cross_first_order_aggregate_enabled: bool,
    first_order_share: Fixed18,
    max_layers: u8,
    risk_warning_layer: u8,
    replenishment_enabled: bool,
    source_enabled: bool,
    target_enabled: bool,
    version: u64,
});

snapshot_record!(ContractMetadataSnapshot {
    id: u64,
    contract: String,
    status: String,
    multiplier: Fixed18,
    quantity_min: Fixed18,
    quantity_max: Option<Fixed18>,
    quantity_step: Fixed18,
    price_step: Fixed18,
    leverage_max: Fixed18,
    contract_revision: Option<String>,
});

snapshot_record!(StrategyRunSnapshot {
    id: u64,
    symbol_id: u64,
    strategy_id: u64,
    contract: String,
    status: String,
    desired_state: String,
    position_version: u64,
});

snapshot_record!(SideCycleSnapshot {
    id: u64,
    run_id: u64,
    side: String,
    cycle_no: u64,
    status: String,
    next_layer: u8,
    last_fill_price: Option<Fixed18>,
    armed: bool,
    extremum_price: Option<Fixed18>,
    peak_profit_rate: Fixed18,
    active_tier: Option<u8>,
    version: u64,
});

snapshot_record!(RunTrackerSnapshot {
    id: u64,
    run_id: u64,
    command_kind: String,
    command_sequence: u64,
    risk_action: String,
    consecutive_rest_failures: u8,
    cross_first_order_aggregate_status: String,
    last_market_at_ms: Option<u64>,
    version: u64,
});

snapshot_record!(CycleTrackerSnapshot {
    id: u64,
    cycle_id: u64,
    replenishment_armed: bool,
    replenishment_target_price: Option<Fixed18>,
    active_tier_snapshot: Option<u8>,
    take_profit_target_price: Option<Fixed18>,
    base_exit_entitlement_carry: Fixed18,
    rolling_base_batch_id: Option<u64>,
    rolling_base_reference_quantity: Option<Fixed18>,
    rolling_base_reference_average_price: Option<Fixed18>,
    rolling_base_refill_order_id: Option<u64>,
    rolling_base_reference_version: u64,
    last_market_at_ms: Option<u64>,
    version: u64,
});

snapshot_record!(PositionSnapshot {
    id: u64,
    run_id: u64,
    contract: String,
    position_version: u64,
    local_long_size: Fixed18,
    local_long_average_price: Option<Fixed18>,
    local_short_size: Fixed18,
    local_short_average_price: Option<Fixed18>,
    gate_observation_id: Option<u64>,
    gate_long_size: Option<Fixed18>,
    gate_long_entry_price: Option<Fixed18>,
    gate_short_size: Option<Fixed18>,
    gate_short_entry_price: Option<Fixed18>,
});

snapshot_record!(VirtualBatchSnapshot {
    id: u64,
    cycle_id: u64,
    sequence_no: u64,
    layer_no: u8,
    source_order_id: u64,
    original_quantity: Fixed18,
    remaining_quantity: Fixed18,
    average_price: Fixed18,
});

snapshot_record!(PendingIntentSnapshot {
    id: u64,
    kind: String,
    status: String,
    attempt_no: u64,
    version: u64,
});

snapshot_record!(AggregateOrderOwnerSnapshot {
    kind: String,
    aggregate_group_id: u64,
    leg: String,
});

snapshot_record!(PendingOrderLockSnapshot {
    id: u64,
    run_id: u64,
    cycle_id: u64,
    contract: String,
    side: String,
    purpose: String,
    kind: String,
    client_tag: String,
    status: String,
    requested_quantity: Fixed18,
    filled_quantity: Fixed18,
    reduce_only: bool,
    layer_no: Option<u8>,
    version: u64,
    aggregate_owner: Option<AggregateOrderOwnerSnapshot>,
    intents: Vec<PendingIntentSnapshot>,
});

snapshot_record!(SameSymbolAggregateSnapshot {
    id: u64,
    run_id: u64,
    initiator_cycle_id: u64,
    opposite_cycle_id: u64,
    initiator_side: String,
    status: String,
    opposite_layer_count: u8,
    total_layer_count: u8,
    replan_requested: bool,
    selection_share: Fixed18,
    initiator_quantity: Fixed18,
    aggregate_quantity: Fixed18,
    net_quantity: Fixed18,
    initiator_reference_price: Fixed18,
    opposite_reference_quantity: Option<Fixed18>,
    opposite_reference_price: Fixed18,
    virtual_price: Fixed18,
    active_tier: Option<u8>,
    peak_profit_rate: Fixed18,
    trigger_price: Option<Fixed18>,
    version: u64,
});

snapshot_record!(SameSymbolAllocationSnapshot {
    id: u64,
    aggregate_group_id: u64,
    leg: String,
    batch_id: u64,
    planned_quantity: Fixed18,
    applied_quantity: Fixed18,
});

snapshot_record!(TargetSelectionSnapshot {
    id: u64,
    symbol_id: u64,
    contract: String,
    side: String,
    max_loss_layers: u8,
    target_active_layers: u8,
    candidate_digest: String,
    selection_seed: u64,
    candidate_material: String,
    target_reference_version: u64,
    version: u64,
});

snapshot_record!(CrossSymbolAggregateSnapshot {
    id: u64,
    owner_symbol_id: u64,
    source_symbol_id: u64,
    target_symbol_id: u64,
    source_run_id: u64,
    source_cycle_id: u64,
    source_batch_id: u64,
    target_cycle_id: u64,
    source_contract: String,
    source_side: String,
    target_contract: String,
    target_side: String,
    target_loss_layers: u8,
    target_active_layers: u8,
    target_reference_version: u64,
    config_version: u64,
    selection_version: u64,
    selection_share: Fixed18,
    source_quantity: Fixed18,
    target_reference_quantity: Fixed18,
    source_entry_price: Fixed18,
    target_reference_price: Fixed18,
    source_contract_multiplier: Fixed18,
    target_contract_multiplier: Fixed18,
    raw_target_quantity: Fixed18,
    target_quantity: Fixed18,
    source_notional_usdt: Fixed18,
    source_projected_pnl_usdt: Fixed18,
    target_projected_pnl_usdt: Fixed18,
    combined_projected_pnl_usdt: Fixed18,
    current_profit_rate: Fixed18,
    status: String,
    active_tier: Option<u8>,
    peak_profit_rate: Fixed18,
    trigger_profit_rate: Option<Fixed18>,
    version: u64,
});

snapshot_record!(CrossSymbolLegSnapshot {
    id: u64,
    aggregate_group_id: u64,
    role: String,
    contract: String,
    side: String,
    cycle_id: u64,
    planned_quantity: Fixed18,
    filled_quantity: Fixed18,
    average_fill_price: Option<Fixed18>,
    client_tag: String,
    status: String,
    version: u64,
});

snapshot_record!(CrossSymbolAllocationSnapshot {
    id: u64,
    aggregate_group_id: u64,
    leg_id: u64,
    batch_id: u64,
    planned_quantity: Fixed18,
    applied_quantity: Fixed18,
});

snapshot_record!(QuantityLockSnapshot {
    id: u64,
    aggregate_group_id: u64,
    cycle_id: u64,
    role: String,
    contract: String,
    side: String,
    quantity: Fixed18,
    consumed_quantity: Fixed18,
    status: String,
    version: u64,
});

snapshot_record!(AggregateDependencySnapshot {
    id: u64,
    kind: String,
    contracts: Vec<String>,
    version: u64,
});

snapshot_record!(StateSnapshot {
    engine_generation: String,
    strategy_group_id: u64,
    config_version: u64,
    state_version: u64,
    group_status: String,
    cross_symbol_aggregate_enabled: bool,
    desired_contracts: Vec<String>,
    replenishment_rules: Vec<StrategyRuleSnapshot>,
    take_profit_tiers: Vec<TakeProfitTierSnapshot>,
    symbols: Vec<StrategySymbolSnapshot>,
    contracts: Vec<ContractMetadataSnapshot>,
    runs: Vec<StrategyRunSnapshot>,
    cycles: Vec<SideCycleSnapshot>,
    run_trackers: Vec<RunTrackerSnapshot>,
    cycle_trackers: Vec<CycleTrackerSnapshot>,
    positions: Vec<PositionSnapshot>,
    virtual_batches: Vec<VirtualBatchSnapshot>,
    pending_order_locks: Vec<PendingOrderLockSnapshot>,
    same_symbol_aggregate_groups: Vec<SameSymbolAggregateSnapshot>,
    same_symbol_allocations: Vec<SameSymbolAllocationSnapshot>,
    target_selections: Vec<TargetSelectionSnapshot>,
    cross_symbol_aggregate_groups: Vec<CrossSymbolAggregateSnapshot>,
    cross_symbol_legs: Vec<CrossSymbolLegSnapshot>,
    cross_symbol_allocations: Vec<CrossSymbolAllocationSnapshot>,
    quantity_locks: Vec<QuantityLockSnapshot>,
    aggregate_dependencies: Vec<AggregateDependencySnapshot>,
});

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StateError {
    InvalidIdentity,
    InvalidVersion,
    InvalidEnum,
    InvalidDecimal,
    InvalidRelation,
    InvalidOrdering,
    InvalidSelection,
}

impl Display for StateError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidIdentity => "snapshot identity is invalid",
            Self::InvalidVersion => "snapshot version is invalid",
            Self::InvalidEnum => "snapshot enum value is invalid",
            Self::InvalidDecimal => "snapshot decimal relation is invalid",
            Self::InvalidRelation => "snapshot relation is invalid",
            Self::InvalidOrdering => "snapshot collection ordering is invalid",
            Self::InvalidSelection => "snapshot target selection is invalid",
        })
    }
}

impl std::error::Error for StateError {}

pub(crate) fn side(value: &str) -> Result<Side, StateError> {
    match value {
        "long" => Ok(Side::Long),
        "short" => Ok(Side::Short),
        _ => Err(StateError::InvalidEnum),
    }
}

fn positive(value: Fixed18) -> bool {
    value > Fixed18::from_scaled(0)
}

fn nonnegative(value: Fixed18) -> bool {
    value >= Fixed18::from_scaled(0)
}

fn identifier(value: &str) -> bool {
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

fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
}

fn sorted_unique_ids<T>(values: &[T], id: impl Fn(&T) -> u64) -> bool {
    let ids = values.iter().map(id).collect::<Vec<_>>();
    ids.iter().all(|value| *value > 0) && ids.windows(2).all(|pair| pair[0] < pair[1])
}

impl StateSnapshot {
    pub fn validate(&self) -> Result<(), StateError> {
        if !identifier(&self.engine_generation) || self.strategy_group_id == 0 {
            return Err(StateError::InvalidIdentity);
        }
        if self.config_version == 0 || self.state_version == 0 {
            return Err(StateError::InvalidVersion);
        }
        if !matches!(
            self.group_status.as_str(),
            "draft" | "validated" | "start_requested" | "running" | "paused" | "error" | "disabled"
        ) {
            return Err(StateError::InvalidEnum);
        }
        let desired = self
            .desired_contracts
            .iter()
            .map(|value| Contract::parse(value).map_err(|_| StateError::InvalidIdentity))
            .collect::<Result<BTreeSet<_>, _>>()?;
        if desired.len() != self.desired_contracts.len()
            || self
                .desired_contracts
                .windows(2)
                .any(|pair| pair[0] >= pair[1])
        {
            return Err(StateError::InvalidOrdering);
        }
        self.validate_rules()?;
        self.validate_records(&desired)?;
        self.dependency_index()?;
        Ok(())
    }

    pub fn take_profit_rules(&self) -> Result<TakeProfitRules, StateError> {
        let tiers = self
            .take_profit_tiers
            .iter()
            .map(|tier| TakeProfitTier {
                tier_no: tier.tier_no,
                activation_profit_rate: tier.activation_profit_rate,
                peak_drawdown_rate: tier.peak_drawdown_rate,
            })
            .collect::<Vec<_>>();
        TakeProfitRules::new(&tiers).map_err(|_| StateError::InvalidDecimal)
    }

    pub fn dependency_index(&self) -> Result<DependencyIndex, StateError> {
        let runs = self
            .runs
            .iter()
            .map(|run| (run.id, run))
            .collect::<BTreeMap<_, _>>();
        let mut expected = BTreeMap::new();
        for group in &self.same_symbol_aggregate_groups {
            let run = runs.get(&group.run_id).ok_or(StateError::InvalidRelation)?;
            expected.insert(
                AggregateId {
                    kind: AggregateKind::SameSymbol,
                    id: group.id,
                },
                (group.version, vec![run.contract.clone()]),
            );
        }
        for group in &self.cross_symbol_aggregate_groups {
            let mut contracts = vec![group.source_contract.clone(), group.target_contract.clone()];
            contracts.sort();
            contracts.dedup();
            expected.insert(
                AggregateId {
                    kind: AggregateKind::CrossSymbol,
                    id: group.id,
                },
                (group.version, contracts),
            );
        }
        if expected.len() != self.aggregate_dependencies.len() {
            return Err(StateError::InvalidRelation);
        }
        let mut previous: Option<(&str, u64)> = None;
        let mut dependencies = Vec::with_capacity(self.aggregate_dependencies.len());
        for value in &self.aggregate_dependencies {
            if value.version == 0 {
                return Err(StateError::InvalidVersion);
            }
            let kind = match value.kind.as_str() {
                "same_symbol" => AggregateKind::SameSymbol,
                "cross_symbol" => AggregateKind::CrossSymbol,
                _ => return Err(StateError::InvalidEnum),
            };
            let id = AggregateId { kind, id: value.id };
            let wire_identity = (value.kind.as_str(), value.id);
            if previous.is_some_and(|prior| prior >= wire_identity) {
                return Err(StateError::InvalidOrdering);
            }
            previous = Some(wire_identity);
            if value.contracts.is_empty()
                || value.contracts.windows(2).any(|pair| pair[0] >= pair[1])
                || value.contracts.iter().any(|contract| {
                    !desired_contract_name(contract)
                        || self.desired_contracts.binary_search(contract).is_err()
                })
            {
                return Err(StateError::InvalidOrdering);
            }
            let Some((expected_version, expected_contracts)) = expected.get(&id) else {
                return Err(StateError::InvalidRelation);
            };
            if value.version != *expected_version || value.contracts != *expected_contracts {
                return Err(StateError::InvalidRelation);
            }
            dependencies.push(AggregateDependency::new(id, value.contracts.clone()));
        }
        DependencyIndex::from_groups(dependencies).map_err(|_| StateError::InvalidRelation)
    }

    fn validate_rules(&self) -> Result<(), StateError> {
        if !sorted_unique_ids(&self.replenishment_rules, |item| item.id)
            || !sorted_unique_ids(&self.take_profit_tiers, |item| item.id)
        {
            return Err(StateError::InvalidOrdering);
        }
        let mut layers = BTreeSet::new();
        for rule in &self.replenishment_rules {
            if !(1..=30).contains(&rule.layer_no)
                || !layers.insert(rule.layer_no)
                || !positive(rule.quantity_multiple)
                || !percentage(rule.price_gap_rate)
                || !percentage(rule.callback_rate)
            {
                return Err(StateError::InvalidDecimal);
            }
        }
        self.take_profit_rules()?;
        Ok(())
    }

    fn validate_records(&self, desired: &BTreeSet<Contract>) -> Result<(), StateError> {
        macro_rules! ordered {
            ($values:expr) => {
                if !sorted_unique_ids($values, |item| item.id) {
                    return Err(StateError::InvalidOrdering);
                }
            };
        }
        ordered!(&self.symbols);
        ordered!(&self.contracts);
        ordered!(&self.runs);
        ordered!(&self.cycles);
        ordered!(&self.run_trackers);
        ordered!(&self.cycle_trackers);
        ordered!(&self.positions);
        ordered!(&self.virtual_batches);
        ordered!(&self.pending_order_locks);
        ordered!(&self.same_symbol_aggregate_groups);
        ordered!(&self.same_symbol_allocations);
        ordered!(&self.target_selections);
        ordered!(&self.cross_symbol_aggregate_groups);
        ordered!(&self.cross_symbol_legs);
        ordered!(&self.cross_symbol_allocations);
        ordered!(&self.quantity_locks);

        let symbols = self
            .symbols
            .iter()
            .map(|item| (item.id, item))
            .collect::<BTreeMap<_, _>>();
        let symbol_contracts = self
            .symbols
            .iter()
            .map(|item| Contract::parse(&item.contract).map_err(|_| StateError::InvalidIdentity))
            .collect::<Result<BTreeSet<_>, _>>()?;
        if !desired.is_subset(&symbol_contracts) {
            return Err(StateError::InvalidRelation);
        }
        for symbol in &self.symbols {
            if symbol.strategy_id == 0
                || symbol.version == 0
                || !matches!(
                    symbol.lifecycle_state.as_str(),
                    "stopped"
                        | "start_requested"
                        | "running"
                        | "exit_only_requested"
                        | "exit_only"
                        | "close_requested"
                        | "isolated"
                        | "error"
                )
                || !matches!(symbol.direction.as_str(), "long" | "short" | "both")
                || !matches!(symbol.cycle_mode.as_str(), "single" | "cycle")
                || !positive(symbol.leverage)
                || !positive(symbol.base_margin_usdt)
                || !positive(symbol.first_order_share)
                || symbol.first_order_share
                    > Fixed18::parse("1").map_err(|_| StateError::InvalidDecimal)?
                || !(1..=30).contains(&symbol.max_layers)
                || !(1..=symbol.max_layers).contains(&symbol.risk_warning_layer)
            {
                return Err(StateError::InvalidRelation);
            }
        }

        let metadata_contracts = self
            .contracts
            .iter()
            .map(|item| Contract::parse(&item.contract).map_err(|_| StateError::InvalidIdentity))
            .collect::<Result<BTreeSet<_>, _>>()?;
        if &metadata_contracts != desired {
            return Err(StateError::InvalidRelation);
        }
        for metadata in &self.contracts {
            if !matches!(
                metadata.status.as_str(),
                "trading" | "delisting" | "unknown"
            ) || !positive(metadata.multiplier)
                || !positive(metadata.quantity_min)
                || !positive(metadata.quantity_step)
                || !positive(metadata.price_step)
                || !positive(metadata.leverage_max)
                || metadata
                    .quantity_max
                    .is_some_and(|maximum| !positive(maximum) || maximum < metadata.quantity_min)
                || metadata
                    .contract_revision
                    .as_deref()
                    .is_some_and(|value| !identifier(value))
            {
                return Err(StateError::InvalidDecimal);
            }
        }

        let runs = self
            .runs
            .iter()
            .map(|item| (item.id, item))
            .collect::<BTreeMap<_, _>>();
        for run in &self.runs {
            let Some(symbol) = symbols.get(&run.symbol_id) else {
                return Err(StateError::InvalidRelation);
            };
            if run.strategy_id != symbol.strategy_id
                || run.contract != symbol.contract
                || run.position_version == 0
                || !matches!(
                    run.status.as_str(),
                    "starting" | "running" | "paused" | "stopped" | "reconciling" | "error"
                )
                || !matches!(run.desired_state.as_str(), "running" | "paused" | "stopped")
            {
                return Err(StateError::InvalidRelation);
            }
        }

        let run_trackers = self
            .run_trackers
            .iter()
            .map(|item| (item.run_id, item))
            .collect::<BTreeMap<_, _>>();
        if run_trackers.len() != self.run_trackers.len()
            || run_trackers.keys().copied().collect::<BTreeSet<_>>()
                != runs.keys().copied().collect::<BTreeSet<_>>()
        {
            return Err(StateError::InvalidRelation);
        }
        for tracker in &self.run_trackers {
            if tracker.command_sequence == 0
                || tracker.version == 0
                || tracker.consecutive_rest_failures > 3
                || !matches!(
                    tracker.command_kind.as_str(),
                    "start" | "pause" | "stop" | "emergency_close"
                )
                || !matches!(
                    tracker.risk_action.as_str(),
                    "normal" | "warn" | "stop_adds" | "pause" | "critical"
                )
                || !matches!(
                    tracker.cross_first_order_aggregate_status.as_str(),
                    "disabled" | "enabled_waiting_cycle" | "enabled" | "draining"
                )
            {
                return Err(StateError::InvalidRelation);
            }
        }

        let cycles = self
            .cycles
            .iter()
            .map(|item| (item.id, item))
            .collect::<BTreeMap<_, _>>();
        for cycle in &self.cycles {
            if !runs.contains_key(&cycle.run_id)
                || side(&cycle.side).is_err()
                || cycle.cycle_no == 0
                || !(1..=31).contains(&cycle.next_layer)
                || cycle.version == 0
                || !matches!(
                    cycle.status.as_str(),
                    "opening" | "running" | "paused" | "complete" | "error"
                )
                || !nonnegative(cycle.peak_profit_rate)
                || cycle
                    .active_tier
                    .is_some_and(|tier| !(1..=4).contains(&tier))
                || cycle.armed != cycle.extremum_price.is_some()
                || cycle.last_fill_price.is_some_and(|value| !positive(value))
                || cycle.extremum_price.is_some_and(|value| !positive(value))
            {
                return Err(StateError::InvalidRelation);
            }
        }

        let cycle_trackers = self
            .cycle_trackers
            .iter()
            .map(|item| (item.cycle_id, item))
            .collect::<BTreeMap<_, _>>();
        if cycle_trackers.len() != self.cycle_trackers.len() {
            return Err(StateError::InvalidRelation);
        }
        if cycle_trackers.keys().copied().collect::<BTreeSet<_>>()
            != cycles.keys().copied().collect::<BTreeSet<_>>()
        {
            return Err(StateError::InvalidRelation);
        }
        for tracker in &self.cycle_trackers {
            let rolling = [
                tracker.rolling_base_batch_id.is_some(),
                tracker.rolling_base_reference_quantity.is_some(),
                tracker.rolling_base_reference_average_price.is_some(),
            ];
            if !cycles.contains_key(&tracker.cycle_id)
                || tracker.version == 0
                || tracker.rolling_base_reference_version == 0
                || tracker.replenishment_armed != tracker.replenishment_target_price.is_some()
                || tracker.active_tier_snapshot.is_some()
                    != tracker.take_profit_target_price.is_some()
                || tracker
                    .active_tier_snapshot
                    .is_some_and(|tier| !(1..=4).contains(&tier))
                || rolling.iter().any(|value| *value) && !rolling.iter().all(|value| *value)
                || tracker.rolling_base_refill_order_id.is_some()
                    && !rolling.iter().all(|value| *value)
                || !nonnegative(tracker.base_exit_entitlement_carry)
                || tracker
                    .replenishment_target_price
                    .is_some_and(|value| !positive(value))
                || tracker
                    .take_profit_target_price
                    .is_some_and(|value| !positive(value))
            {
                return Err(StateError::InvalidRelation);
            }
        }

        let positions = self
            .positions
            .iter()
            .map(|item| (item.run_id, item))
            .collect::<BTreeMap<_, _>>();
        if positions.len() != self.positions.len() {
            return Err(StateError::InvalidRelation);
        }
        if positions.keys().copied().collect::<BTreeSet<_>>()
            != runs.keys().copied().collect::<BTreeSet<_>>()
        {
            return Err(StateError::InvalidRelation);
        }
        for position in &self.positions {
            let Some(run) = runs.get(&position.run_id) else {
                return Err(StateError::InvalidRelation);
            };
            let gate_sizes = (
                position.gate_long_size.is_some(),
                position.gate_short_size.is_some(),
            );
            if position.id != position.run_id
                || position.contract != run.contract
                || position.position_version != run.position_version
                || !position_pair(position.local_long_size, position.local_long_average_price)
                || !position_pair(
                    position.local_short_size,
                    position.local_short_average_price,
                )
                || gate_sizes.0 != gate_sizes.1
                || position.gate_observation_id.is_some() != (gate_sizes.0 && gate_sizes.1)
                || position
                    .gate_long_size
                    .is_some_and(|value| !nonnegative(value))
                || position
                    .gate_short_size
                    .is_some_and(|value| !nonnegative(value))
            {
                return Err(StateError::InvalidRelation);
            }
        }

        let batches = self
            .virtual_batches
            .iter()
            .map(|item| (item.id, item))
            .collect::<BTreeMap<_, _>>();
        let mut batch_sequences = BTreeSet::new();
        for batch in &self.virtual_batches {
            if !cycles.contains_key(&batch.cycle_id)
                || batch.sequence_no == 0
                || batch.layer_no > 30
                || batch.source_order_id == 0
                || !positive(batch.original_quantity)
                || !nonnegative(batch.remaining_quantity)
                || batch.remaining_quantity > batch.original_quantity
                || !positive(batch.average_price)
                || !batch_sequences.insert((batch.cycle_id, batch.sequence_no))
            {
                return Err(StateError::InvalidRelation);
            }
        }
        for tracker in &self.cycle_trackers {
            if tracker.rolling_base_batch_id.is_some_and(|id| {
                batches
                    .get(&id)
                    .is_none_or(|batch| batch.cycle_id != tracker.cycle_id)
            }) {
                return Err(StateError::InvalidRelation);
            }
        }

        for position in &self.positions {
            let long =
                ledger_position_side(position.run_id, "long", &self.cycles, &self.virtual_batches)?;
            let short = ledger_position_side(
                position.run_id,
                "short",
                &self.cycles,
                &self.virtual_batches,
            )?;
            if long != (position.local_long_size, position.local_long_average_price)
                || short
                    != (
                        position.local_short_size,
                        position.local_short_average_price,
                    )
            {
                return Err(StateError::InvalidRelation);
            }
        }

        self.validate_pending(&runs, &cycles)?;
        self.validate_aggregates(&symbols, &runs, &cycles, &batches)?;
        Ok(())
    }

    fn validate_pending(
        &self,
        runs: &BTreeMap<u64, &StrategyRunSnapshot>,
        cycles: &BTreeMap<u64, &SideCycleSnapshot>,
    ) -> Result<(), StateError> {
        for order in &self.pending_order_locks {
            if !runs.contains_key(&order.run_id)
                || cycles
                    .get(&order.cycle_id)
                    .is_none_or(|cycle| cycle.run_id != order.run_id)
                || !desired_contract_name(&order.contract)
                || side(&order.side).is_err()
                || !identifier(&order.client_tag)
                || order.version == 0
                || !positive(order.requested_quantity)
                || !nonnegative(order.filled_quantity)
                || order.filled_quantity > order.requested_quantity
                || !matches!(
                    order.purpose.as_str(),
                    "initial"
                        | "replenishment"
                        | "base_refill"
                        | "take_profit"
                        | "cross_take_profit"
                        | "emergency_close"
                )
                || !matches!(order.kind.as_str(), "ordinary" | "price_triggered")
                || order.layer_no.is_some_and(|layer| layer > 30)
                || !matches!(
                    order.status.as_str(),
                    "prepared"
                        | "submitted"
                        | "open"
                        | "partially_filled"
                        | "cancel_pending"
                        | "unknown"
                )
                || order
                    .intents
                    .windows(2)
                    .any(|pair| pair[0].id >= pair[1].id)
                || order.aggregate_owner.as_ref().is_some_and(|owner| {
                    owner.aggregate_group_id == 0
                        || !matches!(
                            (owner.kind.as_str(), owner.leg.as_str()),
                            ("same_symbol", "initiator" | "opposite")
                                | ("cross_symbol", "source" | "target")
                        )
                })
            {
                return Err(StateError::InvalidRelation);
            }
            for intent in &order.intents {
                if intent.id == 0
                    || intent.attempt_no == 0
                    || intent.version == 0
                    || !matches!(
                        intent.kind.as_str(),
                        "create_ordinary"
                            | "cancel_ordinary"
                            | "create_price_triggered"
                            | "cancel_price_triggered"
                    )
                    || !matches!(
                        intent.status.as_str(),
                        "prepared" | "dispatching" | "submitted" | "unknown"
                    )
                {
                    return Err(StateError::InvalidRelation);
                }
            }
        }
        Ok(())
    }

    fn validate_aggregates(
        &self,
        symbols: &BTreeMap<u64, &StrategySymbolSnapshot>,
        runs: &BTreeMap<u64, &StrategyRunSnapshot>,
        cycles: &BTreeMap<u64, &SideCycleSnapshot>,
        batches: &BTreeMap<u64, &VirtualBatchSnapshot>,
    ) -> Result<(), StateError> {
        let same = self
            .same_symbol_aggregate_groups
            .iter()
            .map(|item| (item.id, item))
            .collect::<BTreeMap<_, _>>();
        for group in &self.same_symbol_aggregate_groups {
            let Some(run) = runs.get(&group.run_id) else {
                return Err(StateError::InvalidRelation);
            };
            let Some(initiator) = cycles.get(&group.initiator_cycle_id) else {
                return Err(StateError::InvalidRelation);
            };
            let Some(opposite) = cycles.get(&group.opposite_cycle_id) else {
                return Err(StateError::InvalidRelation);
            };
            let initiator_side = side(&group.initiator_side)?;
            if initiator.run_id != run.id
                || opposite.run_id != run.id
                || side(&initiator.side)? != initiator_side
                || side(&opposite.side)?
                    != match initiator_side {
                        Side::Long => Side::Short,
                        Side::Short => Side::Long,
                    }
                || side(&group.initiator_side).is_err()
                || group.version == 0
                || !matches!(
                    group.status.as_str(),
                    "planned" | "prepared" | "active" | "draining"
                )
                || !(1..=30).contains(&group.opposite_layer_count)
                || !(1..=60).contains(&group.total_layer_count)
                || !positive(group.selection_share)
                || !positive(group.initiator_quantity)
                || !positive(group.aggregate_quantity)
                || group.aggregate_quantity >= group.initiator_quantity
                || !positive(group.net_quantity)
                || !positive(group.initiator_reference_price)
                || !positive(group.opposite_reference_price)
                || !positive(group.virtual_price)
                || !nonnegative(group.peak_profit_rate)
                || group
                    .active_tier
                    .is_some_and(|tier| !(1..=4).contains(&tier))
                || group.trigger_price.is_some_and(|price| !positive(price))
                || group.active_tier.is_some() != group.trigger_price.is_some()
            {
                return Err(StateError::InvalidRelation);
            }
        }
        let mut same_allocation_keys = BTreeSet::new();
        let mut same_pending_by_batch = BTreeMap::new();
        for allocation in &self.same_symbol_allocations {
            let Some(group) = same.get(&allocation.aggregate_group_id) else {
                return Err(StateError::InvalidRelation);
            };
            let Some(batch) = batches.get(&allocation.batch_id) else {
                return Err(StateError::InvalidRelation);
            };
            let expected_cycle = match allocation.leg.as_str() {
                "initiator" => group.initiator_cycle_id,
                "opposite" => group.opposite_cycle_id,
                _ => return Err(StateError::InvalidRelation),
            };
            if batch.cycle_id != expected_cycle
                || !same_allocation_keys.insert((
                    allocation.aggregate_group_id,
                    allocation.leg.as_str(),
                    allocation.batch_id,
                ))
                || !matches!(allocation.leg.as_str(), "initiator" | "opposite")
                || !positive(allocation.planned_quantity)
                || !nonnegative(allocation.applied_quantity)
                || allocation.applied_quantity > allocation.planned_quantity
            {
                return Err(StateError::InvalidRelation);
            }
            let pending = allocation
                .planned_quantity
                .checked_sub(allocation.applied_quantity)
                .map_err(|_| StateError::InvalidDecimal)?;
            let total = same_pending_by_batch
                .entry(allocation.batch_id)
                .or_insert(Fixed18::from_scaled(0));
            *total = total
                .checked_add(pending)
                .map_err(|_| StateError::InvalidDecimal)?;
        }
        if same_pending_by_batch.iter().any(|(batch_id, pending)| {
            batches
                .get(batch_id)
                .is_none_or(|batch| *pending > batch.remaining_quantity)
        }) {
            return Err(StateError::InvalidRelation);
        }
        for group in &self.same_symbol_aggregate_groups {
            let planned = |leg: &str| {
                self.same_symbol_allocations
                    .iter()
                    .filter(|allocation| {
                        allocation.aggregate_group_id == group.id && allocation.leg == leg
                    })
                    .try_fold(Fixed18::from_scaled(0), |total, allocation| {
                        total.checked_add(allocation.planned_quantity)
                    })
            };
            if planned("initiator").map_err(|_| StateError::InvalidDecimal)?
                != group.initiator_quantity
                || planned("opposite").map_err(|_| StateError::InvalidDecimal)?
                    != group.aggregate_quantity
            {
                return Err(StateError::InvalidRelation);
            }
        }

        for selection in &self.target_selections {
            if !symbols.contains_key(&selection.symbol_id)
                || !desired_contract_name(&selection.contract)
                || side(&selection.side).is_err()
                || !(1..=31).contains(&selection.max_loss_layers)
                || selection.max_loss_layers > selection.target_active_layers
                || selection.target_active_layers > 31
                || !valid_digest(&selection.candidate_digest)
                || selection.selection_seed > 2_147_483_647
                || selection.target_reference_version == 0
                || selection.version == 0
            {
                return Err(StateError::InvalidSelection);
            }
            validate_selection_material(&TargetSelection {
                contract: selection.contract.clone(),
                side: side(&selection.side).map_err(|_| StateError::InvalidSelection)?,
                loss_layers: selection.max_loss_layers,
                candidate_digest: selection.candidate_digest.clone(),
                selection_seed: selection.selection_seed,
                candidate_material: selection.candidate_material.clone(),
            })
            .map_err(|_| StateError::InvalidSelection)?;
        }

        let cross = self
            .cross_symbol_aggregate_groups
            .iter()
            .map(|item| (item.id, item))
            .collect::<BTreeMap<_, _>>();
        for group in &self.cross_symbol_aggregate_groups {
            let Some(source_symbol) = symbols.get(&group.source_symbol_id) else {
                return Err(StateError::InvalidRelation);
            };
            let Some(target_symbol) = symbols.get(&group.target_symbol_id) else {
                return Err(StateError::InvalidRelation);
            };
            let Some(source_run) = runs.get(&group.source_run_id) else {
                return Err(StateError::InvalidRelation);
            };
            let Some(source_cycle) = cycles.get(&group.source_cycle_id) else {
                return Err(StateError::InvalidRelation);
            };
            let Some(target_cycle) = cycles.get(&group.target_cycle_id) else {
                return Err(StateError::InvalidRelation);
            };
            let Some(target_run) = runs.get(&target_cycle.run_id) else {
                return Err(StateError::InvalidRelation);
            };
            let Some(source_batch) = batches.get(&group.source_batch_id) else {
                return Err(StateError::InvalidRelation);
            };
            if !symbols.contains_key(&group.owner_symbol_id)
                || source_run.symbol_id != group.source_symbol_id
                || source_run.contract != group.source_contract
                || source_symbol.contract != group.source_contract
                || source_cycle.run_id != source_run.id
                || source_cycle.side != group.source_side
                || source_batch.cycle_id != source_cycle.id
                || target_run.symbol_id != group.target_symbol_id
                || target_run.contract != group.target_contract
                || target_symbol.contract != group.target_contract
                || target_cycle.side != group.target_side
                || side(&group.source_side).is_err()
                || side(&group.target_side).is_err()
                || !(1..=31).contains(&group.target_loss_layers)
                || group.target_loss_layers > group.target_active_layers
                || group.target_active_layers > 31
                || group.config_version == 0
                || group.config_version != self.config_version
                || group.selection_version == 0
                || group.target_reference_version == 0
                || group.version == 0
                || !positive(group.selection_share)
                || !positive(group.source_quantity)
                || !positive(group.target_reference_quantity)
                || !positive(group.source_entry_price)
                || !positive(group.target_reference_price)
                || !positive(group.source_contract_multiplier)
                || !positive(group.target_contract_multiplier)
                || !positive(group.raw_target_quantity)
                || !positive(group.target_quantity)
                || !positive(group.source_notional_usdt)
                || !matches!(
                    group.status.as_str(),
                    "tracking" | "prepared" | "submitting" | "draining"
                )
                || !nonnegative(group.peak_profit_rate)
                || group
                    .active_tier
                    .is_some_and(|tier| !(1..=4).contains(&tier))
                || group.trigger_profit_rate.is_some() && group.active_tier.is_none()
            {
                return Err(StateError::InvalidRelation);
            }
            if self.target_selections.iter().all(|selection| {
                selection.symbol_id != group.target_symbol_id
                    || selection.contract != group.target_contract
                    || selection.side != group.target_side
                    || selection.version != group.selection_version
                    || selection.target_reference_version != group.target_reference_version
            }) {
                return Err(StateError::InvalidSelection);
            }
        }
        let legs = self
            .cross_symbol_legs
            .iter()
            .map(|item| (item.id, item))
            .collect::<BTreeMap<_, _>>();
        for leg in &self.cross_symbol_legs {
            let Some(group) = cross.get(&leg.aggregate_group_id) else {
                return Err(StateError::InvalidRelation);
            };
            let expected = match leg.role.as_str() {
                "source" => (
                    group.source_contract.as_str(),
                    group.source_side.as_str(),
                    group.source_cycle_id,
                    group.source_quantity,
                ),
                "target" => (
                    group.target_contract.as_str(),
                    group.target_side.as_str(),
                    group.target_cycle_id,
                    group.target_quantity,
                ),
                _ => return Err(StateError::InvalidRelation),
            };
            if leg.contract != expected.0
                || leg.side != expected.1
                || leg.cycle_id != expected.2
                || leg.planned_quantity != expected.3
                || !matches!(leg.role.as_str(), "source" | "target")
                || side(&leg.side).is_err()
                || !cycles.contains_key(&leg.cycle_id)
                || !desired_contract_name(&leg.contract)
                || !positive(leg.planned_quantity)
                || !nonnegative(leg.filled_quantity)
                || leg.filled_quantity > leg.planned_quantity
                || !identifier(&leg.client_tag)
                || !matches!(
                    leg.status.as_str(),
                    "pending"
                        | "prepared"
                        | "submitted"
                        | "unknown"
                        | "partially_filled"
                        | "filled"
                        | "canceled"
                        | "error"
                )
                || leg.average_fill_price.is_some_and(|price| !positive(price))
                || leg.version == 0
            {
                return Err(StateError::InvalidRelation);
            }
        }
        for group in &self.cross_symbol_aggregate_groups {
            let group_legs = self
                .cross_symbol_legs
                .iter()
                .filter(|leg| leg.aggregate_group_id == group.id)
                .collect::<Vec<_>>();
            if group_legs.len() != 2
                || group_legs.iter().filter(|leg| leg.role == "source").count() != 1
                || group_legs.iter().filter(|leg| leg.role == "target").count() != 1
            {
                return Err(StateError::InvalidRelation);
            }
        }
        let mut cross_allocation_keys = BTreeSet::new();
        let mut cross_applied_by_leg = BTreeMap::new();
        for allocation in &self.cross_symbol_allocations {
            let Some(group) = cross.get(&allocation.aggregate_group_id) else {
                return Err(StateError::InvalidRelation);
            };
            let Some(leg) = legs.get(&allocation.leg_id) else {
                return Err(StateError::InvalidRelation);
            };
            let Some(batch) = batches.get(&allocation.batch_id) else {
                return Err(StateError::InvalidRelation);
            };
            let owned_batch = match leg.role.as_str() {
                "source" => allocation.batch_id == group.source_batch_id,
                "target" => batch.cycle_id == group.target_cycle_id,
                _ => false,
            };
            if leg.aggregate_group_id != allocation.aggregate_group_id
                || batch.cycle_id != leg.cycle_id
                || !owned_batch
                || !cross_allocation_keys.insert((allocation.leg_id, allocation.batch_id))
                || !positive(allocation.planned_quantity)
                || !nonnegative(allocation.applied_quantity)
                || allocation.applied_quantity > allocation.planned_quantity
                || allocation.planned_quantity > leg.planned_quantity
            {
                return Err(StateError::InvalidRelation);
            }
            let total = cross_applied_by_leg
                .entry(allocation.leg_id)
                .or_insert(Fixed18::from_scaled(0));
            *total = total
                .checked_add(allocation.applied_quantity)
                .map_err(|_| StateError::InvalidDecimal)?;
        }
        for leg in &self.cross_symbol_legs {
            let group = cross
                .get(&leg.aggregate_group_id)
                .ok_or(StateError::InvalidRelation)?;
            let applied = cross_applied_by_leg
                .get(&leg.id)
                .copied()
                .unwrap_or(Fixed18::from_scaled(0));
            let remaining = leg
                .planned_quantity
                .checked_sub(applied)
                .map_err(|_| StateError::InvalidDecimal)?;
            let backing = batches
                .values()
                .filter(|batch| match leg.role.as_str() {
                    "source" => batch.id == group.source_batch_id,
                    "target" => batch.cycle_id == leg.cycle_id,
                    _ => false,
                })
                .try_fold(Fixed18::from_scaled(0), |total, batch| {
                    total.checked_add(batch.remaining_quantity)
                })
                .map_err(|_| StateError::InvalidDecimal)?;
            if applied != leg.filled_quantity
                || remaining > backing
                || (leg.filled_quantity == Fixed18::from_scaled(0))
                    != leg.average_fill_price.is_none()
            {
                return Err(StateError::InvalidRelation);
            }
        }
        let mut quantity_lock_keys = BTreeSet::new();
        for lock in &self.quantity_locks {
            let Some(group) = cross.get(&lock.aggregate_group_id) else {
                return Err(StateError::InvalidRelation);
            };
            let Some(leg) = self.cross_symbol_legs.iter().find(|leg| {
                leg.aggregate_group_id == lock.aggregate_group_id && leg.role == lock.role
            }) else {
                return Err(StateError::InvalidRelation);
            };
            let expected = match lock.role.as_str() {
                "source" => (
                    group.source_contract.as_str(),
                    group.source_side.as_str(),
                    group.source_cycle_id,
                ),
                "target" => (
                    group.target_contract.as_str(),
                    group.target_side.as_str(),
                    group.target_cycle_id,
                ),
                _ => return Err(StateError::InvalidRelation),
            };
            if lock.contract != expected.0
                || lock.side != expected.1
                || lock.cycle_id != expected.2
                || !cycles.contains_key(&lock.cycle_id)
                || !matches!(lock.role.as_str(), "source" | "target")
                || !quantity_lock_keys.insert((lock.aggregate_group_id, lock.role.as_str()))
                || side(&lock.side).is_err()
                || !desired_contract_name(&lock.contract)
                || !positive(lock.quantity)
                || !nonnegative(lock.consumed_quantity)
                || lock.consumed_quantity > lock.quantity
                || lock.quantity != leg.planned_quantity
                || lock.consumed_quantity != leg.filled_quantity
                || !matches!(lock.status.as_str(), "active" | "error")
                || lock.version == 0
            {
                return Err(StateError::InvalidRelation);
            }
        }
        let mut active_source_batches = BTreeSet::new();
        for group in &self.cross_symbol_aggregate_groups {
            if !active_source_batches.insert(group.source_batch_id) {
                return Err(StateError::InvalidRelation);
            }
            let locks = self
                .quantity_locks
                .iter()
                .filter(|lock| lock.aggregate_group_id == group.id)
                .collect::<Vec<_>>();
            match group.status.as_str() {
                "tracking" if !locks.is_empty() => return Err(StateError::InvalidRelation),
                "prepared" | "submitting" | "draining"
                    if locks.len() != 2
                        || locks.iter().filter(|lock| lock.role == "source").count() != 1
                        || locks.iter().filter(|lock| lock.role == "target").count() != 1 =>
                {
                    return Err(StateError::InvalidRelation);
                }
                _ => {}
            }
        }

        let mut owned_order_totals: BTreeMap<(String, u64, String), Fixed18> = BTreeMap::new();
        for order in &self.pending_order_locks {
            let Some(owner) = &order.aggregate_owner else {
                continue;
            };
            let remaining = order
                .requested_quantity
                .checked_sub(order.filled_quantity)
                .map_err(|_| StateError::InvalidDecimal)?;
            match owner.kind.as_str() {
                "same_symbol" => {
                    let group = same
                        .get(&owner.aggregate_group_id)
                        .ok_or(StateError::InvalidRelation)?;
                    let run = runs.get(&group.run_id).ok_or(StateError::InvalidRelation)?;
                    let (cycle_id, expected_side) = match owner.leg.as_str() {
                        "initiator" => (group.initiator_cycle_id, group.initiator_side.as_str()),
                        "opposite" => (
                            group.opposite_cycle_id,
                            match side(&group.initiator_side)? {
                                Side::Long => "short",
                                Side::Short => "long",
                            },
                        ),
                        _ => return Err(StateError::InvalidRelation),
                    };
                    if !order.reduce_only
                        || order.purpose != "cross_take_profit"
                        || order.run_id != group.run_id
                        || order.cycle_id != cycle_id
                        || order.contract != run.contract
                        || order.side != expected_side
                    {
                        return Err(StateError::InvalidRelation);
                    }
                }
                "cross_symbol" => {
                    let leg = self
                        .cross_symbol_legs
                        .iter()
                        .find(|leg| {
                            leg.aggregate_group_id == owner.aggregate_group_id
                                && leg.role == owner.leg
                        })
                        .ok_or(StateError::InvalidRelation)?;
                    if !order.reduce_only
                        || !matches!(order.purpose.as_str(), "take_profit" | "cross_take_profit")
                        || order.cycle_id != leg.cycle_id
                        || order.contract != leg.contract
                        || order.side != leg.side
                        || !cross_order_tag_matches(&leg.client_tag, &order.client_tag)
                    {
                        return Err(StateError::InvalidRelation);
                    }
                }
                _ => return Err(StateError::InvalidRelation),
            }
            let key = (
                owner.kind.clone(),
                owner.aggregate_group_id,
                owner.leg.clone(),
            );
            let total = owned_order_totals
                .entry(key)
                .or_insert(Fixed18::from_scaled(0));
            *total = total
                .checked_add(remaining)
                .map_err(|_| StateError::InvalidDecimal)?;
        }
        for ((kind, group_id, role), reserved) in owned_order_totals {
            let available = if kind == "same_symbol" {
                self.same_symbol_allocations
                    .iter()
                    .filter(|allocation| {
                        allocation.aggregate_group_id == group_id && allocation.leg == role
                    })
                    .try_fold(Fixed18::from_scaled(0), |total, allocation| {
                        total.checked_add(
                            allocation
                                .planned_quantity
                                .checked_sub(allocation.applied_quantity)?,
                        )
                    })
                    .map_err(|_| StateError::InvalidDecimal)?
            } else {
                let leg = self
                    .cross_symbol_legs
                    .iter()
                    .find(|leg| leg.aggregate_group_id == group_id && leg.role == role)
                    .ok_or(StateError::InvalidRelation)?;
                leg.planned_quantity
                    .checked_sub(leg.filled_quantity)
                    .map_err(|_| StateError::InvalidDecimal)?
            };
            if reserved > available {
                return Err(StateError::InvalidRelation);
            }
        }

        let mut exact_by_batch = same_pending_by_batch;
        let mut broad_by_cycle: BTreeMap<u64, Fixed18> = BTreeMap::new();
        for lock in &self.quantity_locks {
            let remaining = lock
                .quantity
                .checked_sub(lock.consumed_quantity)
                .map_err(|_| StateError::InvalidDecimal)?;
            if remaining == Fixed18::from_scaled(0) {
                continue;
            }
            let group = cross
                .get(&lock.aggregate_group_id)
                .ok_or(StateError::InvalidRelation)?;
            let total = if lock.role == "source" {
                exact_by_batch
                    .entry(group.source_batch_id)
                    .or_insert(Fixed18::from_scaled(0))
            } else {
                broad_by_cycle
                    .entry(lock.cycle_id)
                    .or_insert(Fixed18::from_scaled(0))
            };
            *total = total
                .checked_add(remaining)
                .map_err(|_| StateError::InvalidDecimal)?;
        }
        for order in self
            .pending_order_locks
            .iter()
            .filter(|order| order.reduce_only && order.aggregate_owner.is_none())
        {
            let remaining = order
                .requested_quantity
                .checked_sub(order.filled_quantity)
                .map_err(|_| StateError::InvalidDecimal)?;
            let total = broad_by_cycle
                .entry(order.cycle_id)
                .or_insert(Fixed18::from_scaled(0));
            *total = total
                .checked_add(remaining)
                .map_err(|_| StateError::InvalidDecimal)?;
        }
        for (batch_id, reserved) in &exact_by_batch {
            if batches
                .get(batch_id)
                .is_none_or(|batch| *reserved > batch.remaining_quantity)
            {
                return Err(StateError::InvalidRelation);
            }
        }
        for cycle_id in cycles.keys() {
            let available = batches
                .values()
                .filter(|batch| batch.cycle_id == *cycle_id)
                .try_fold(Fixed18::from_scaled(0), |total, batch| {
                    total.checked_add(batch.remaining_quantity)
                })
                .map_err(|_| StateError::InvalidDecimal)?;
            let exact = exact_by_batch
                .iter()
                .filter(|(batch_id, _)| {
                    batches
                        .get(batch_id)
                        .is_some_and(|batch| batch.cycle_id == *cycle_id)
                })
                .try_fold(Fixed18::from_scaled(0), |total, (_, quantity)| {
                    total.checked_add(*quantity)
                })
                .map_err(|_| StateError::InvalidDecimal)?;
            let broad = broad_by_cycle
                .get(cycle_id)
                .copied()
                .unwrap_or(Fixed18::from_scaled(0));
            if exact
                .checked_add(broad)
                .map_err(|_| StateError::InvalidDecimal)?
                > available
            {
                return Err(StateError::InvalidRelation);
            }
        }
        Ok(())
    }
}

fn desired_contract_name(value: &str) -> bool {
    Contract::parse(value).is_ok()
}

fn cross_order_tag_matches(base: &str, order_tag: &str) -> bool {
    let Some(suffix) = order_tag
        .strip_prefix(base)
        .and_then(|value| value.strip_prefix("-a"))
    else {
        return false;
    };
    !suffix.is_empty()
        && suffix.bytes().all(|value| value.is_ascii_digit())
        && !suffix.starts_with('0')
}

fn percentage(value: Fixed18) -> bool {
    positive(value) && value < Fixed18::from_scaled(100 * Fixed18::SCALE)
}

fn position_pair(size: Fixed18, average: Option<Fixed18>) -> bool {
    nonnegative(size)
        && (size == Fixed18::from_scaled(0)) == average.is_none()
        && average.is_none_or(positive)
}

fn ledger_position_side(
    run_id: u64,
    side_value: &str,
    cycles: &[SideCycleSnapshot],
    batches: &[VirtualBatchSnapshot],
) -> Result<(Fixed18, Option<Fixed18>), StateError> {
    let cycle_ids = cycles
        .iter()
        .filter(|cycle| cycle.run_id == run_id && cycle.side == side_value)
        .map(|cycle| cycle.id)
        .collect::<BTreeSet<_>>();
    let mut quantity = I256::ZERO;
    let mut notional = I256::ZERO;
    for batch in batches.iter().filter(|batch| {
        cycle_ids.contains(&batch.cycle_id) && batch.remaining_quantity > Fixed18::from_scaled(0)
    }) {
        let batch_quantity = I256::from(batch.remaining_quantity.scaled());
        quantity = quantity
            .checked_add(batch_quantity)
            .ok_or(StateError::InvalidDecimal)?;
        let weighted = batch_quantity
            .checked_mul(I256::from(batch.average_price.scaled()))
            .ok_or(StateError::InvalidDecimal)?;
        notional = notional
            .checked_add(weighted)
            .ok_or(StateError::InvalidDecimal)?;
    }
    let quantity = i128::try_from(quantity).map_err(|_| StateError::InvalidDecimal)?;
    if quantity == 0 {
        return Ok((Fixed18::from_scaled(0), None));
    }
    let denominator = I256::from(quantity);
    let quotient = notional / denominator;
    let remainder = notional % denominator;
    let doubled = remainder
        .checked_mul(I256::from(2))
        .ok_or(StateError::InvalidDecimal)?;
    let average = if doubled > denominator
        || (doubled == denominator && quotient % I256::from(2) != I256::ZERO)
    {
        quotient
            .checked_add(I256::ONE)
            .ok_or(StateError::InvalidDecimal)?
    } else {
        quotient
    };
    Ok((
        Fixed18::from_scaled(quantity),
        Some(Fixed18::from_scaled(
            i128::try_from(average).map_err(|_| StateError::InvalidDecimal)?,
        )),
    ))
}

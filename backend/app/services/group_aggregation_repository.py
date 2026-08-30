"""Durable accounting for one cross-symbol aggregate exit.

The repository owns only local state.  It deliberately performs no exchange
I/O so that prepare, fill replay, allocation, and recovery remain atomic and
testable.
"""

from __future__ import annotations

from dataclasses import dataclass, fields
from decimal import Context, Decimal, ROUND_HALF_EVEN, ROUND_HALF_UP, localcontext
import hashlib
import json
import re

from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.core.database import Database
from app.domain.execution.group_aggregation import validate_target_selection_material
from app.domain.execution.pricing import validated_execution_decimal
from app.domain.execution.types import Side
from app.services.cross_symbol_price_index import AggregateMetric
from app.models import (
    CrossSymbolAggregateGroup,
    CrossSymbolAggregateLeg,
    CrossSymbolBatchAllocation,
    CrossSymbolLegFill,
    ExecutionCycleRuntime,
    ExecutionQuantityLock,
    ExecutionIntent,
    GroupTargetSelection,
    ManagedOrder,
    SideCycle,
    StrategyGroup,
    StrategyGroupSymbol,
    StrategyGroupTakeProfitTier,
    StrategyConfig,
    StrategyRun,
    VirtualBatch,
)


ZERO = Decimal("0")
_PRICE_QUANTUM = Decimal("0.000000000000000001")
_CONTRACT_RE = re.compile(r"[A-Z0-9]{2,20}_[A-Z0-9]{2,20}\Z")
_ACTIVE_GROUP_STATUSES = ("tracking", "prepared", "submitting", "draining")
_ACTIVE_SYMBOL_STATES = (
    "start_requested",
    "running",
    "exit_only_requested",
    "exit_only",
)


class GroupAggregationError(RuntimeError):
    """Base class for durable cross-symbol accounting failures."""


class GroupAggregationValidationError(GroupAggregationError, ValueError):
    """The requested aggregate plan is invalid."""


class GroupAggregationNotFound(GroupAggregationError, LookupError):
    """A requested aggregate record does not exist."""


class GroupAggregationConflict(GroupAggregationError):
    """Current durable state cannot safely accept the requested transition."""


@dataclass(frozen=True)
class CrossSymbolTrackingPlan:
    strategy_group_id: int
    owner_symbol_id: int
    source_run_id: int
    source_cycle_id: int
    source_batch_id: int
    source_contract: str
    source_side: str
    source_quantity: Decimal
    source_entry_price: Decimal
    source_contract_multiplier: Decimal
    target_symbol_id: int
    target_cycle_id: int
    target_contract: str
    target_side: str
    target_loss_layers: int
    target_active_layers: int
    target_reference_version: int
    target_reference_quantity: Decimal
    target_reference_price: Decimal
    target_contract_multiplier: Decimal
    selection_share: Decimal
    raw_target_quantity: Decimal
    target_quantity: Decimal
    config_version: int
    selection_version: int

    def __post_init__(self) -> None:
        for field_name in (
            "strategy_group_id",
            "owner_symbol_id",
            "source_run_id",
            "source_cycle_id",
            "source_batch_id",
            "target_symbol_id",
            "target_cycle_id",
            "target_reference_version",
            "config_version",
            "selection_version",
        ):
            value = getattr(self, field_name)
            if not isinstance(value, int) or isinstance(value, bool) or value < 1:
                raise GroupAggregationValidationError(f"{field_name} must be positive")
        for field_name in (
            "source_quantity",
            "source_entry_price",
            "source_contract_multiplier",
            "target_reference_quantity",
            "target_reference_price",
            "target_contract_multiplier",
            "selection_share",
            "raw_target_quantity",
            "target_quantity",
        ):
            try:
                value = validated_execution_decimal(field_name, getattr(self, field_name))
            except (TypeError, ValueError) as error:
                raise GroupAggregationValidationError(str(error)) from error
            object.__setattr__(self, field_name, value)
        if self.source_side not in {"long", "short"} or self.target_side not in {
            "long",
            "short",
        }:
            raise GroupAggregationValidationError("aggregate side is invalid")
        if not _CONTRACT_RE.fullmatch(self.source_contract) or not _CONTRACT_RE.fullmatch(
            self.target_contract
        ):
            raise GroupAggregationValidationError("aggregate contract is invalid")
        if self.source_contract == self.target_contract:
            raise GroupAggregationValidationError(
                "same-symbol fallback must not create cross-symbol tracking"
            )
        if not (
            1 <= self.target_loss_layers <= 31
            and 1 <= self.target_active_layers <= 31
        ):
            raise GroupAggregationValidationError("target layers are invalid")
        expected_share = (Decimal(1) / (2 * self.target_loss_layers)).quantize(
            _PRICE_QUANTUM, rounding=ROUND_HALF_EVEN
        )
        if self.selection_share != expected_share:
            raise GroupAggregationValidationError(
                "selection share must be derived from target real loss layers"
            )


@dataclass(frozen=True)
class FrozenCrossSymbolAllocation:
    allocation_id: int
    batch_id: int
    planned_quantity: Decimal
    applied_quantity: Decimal


@dataclass(frozen=True)
class CommittedCrossSymbolAllocationFill:
    allocation_id: int
    batch_id: int
    applied_quantity_before: Decimal
    applied_quantity_after: Decimal


@dataclass(frozen=True)
class CommittedCrossSymbolBatchFill:
    batch_id: int
    cycle_id: int
    sequence_no: int
    remaining_quantity_before: Decimal
    remaining_quantity_after: Decimal
    average_price: Decimal


@dataclass(frozen=True)
class CommittedCrossSymbolLegFill:
    aggregate_group_id: int
    frozen_group_version: int
    candidate_namespace: str
    group_version_before: int
    group_version_after_fill: int
    terminal: bool
    leg_id: int
    role: str
    cycle_id: int
    cycle_version_before: int
    cycle_version_after: int
    leg_version_before: int
    leg_version_after: int
    planned_quantity: Decimal
    filled_quantity_before: Decimal
    filled_quantity_after: Decimal
    lock_id: int
    lock_version_before: int
    lock_version_after: int
    lock_quantity: Decimal
    consumed_quantity_before: Decimal
    consumed_quantity_after: Decimal
    position_size_before: Decimal
    position_size_after: Decimal
    position_average_price_before: Decimal | None
    position_average_price_after: Decimal | None
    allocation_fills: tuple[CommittedCrossSymbolAllocationFill, ...]
    batch_fills: tuple[CommittedCrossSymbolBatchFill, ...]


class GroupAggregationRepository:
    """Serialize cross-symbol state transitions with SQLite ``BEGIN IMMEDIATE``."""

    def __init__(self, database: Database) -> None:
        if not isinstance(database, Database):
            raise TypeError("database must be a Database")
        self._database = database

    def publish_candidate_snapshot(
        self,
        *,
        strategy_group_id: int,
        selected_symbol_id: int,
        selected_contract: str,
        selected_side: str,
        max_loss_layers: int,
        target_active_layers: int,
        candidate_digest: str,
        selection_seed: int,
        candidate_material: str,
        target_reference_version: int,
        expected_version: int | None = None,
    ) -> GroupTargetSelection:
        if (
            type(strategy_group_id) is not int
            or strategy_group_id < 1
            or type(selected_symbol_id) is not int
            or selected_symbol_id < 1
            or not isinstance(selected_contract, str)
            or _CONTRACT_RE.fullmatch(selected_contract) is None
            or selected_side not in {"long", "short"}
            or type(max_loss_layers) is not int
            or type(target_active_layers) is not int
            or not 1 <= max_loss_layers <= 31
            or not 1 <= target_active_layers <= 31
            or not isinstance(candidate_digest, str)
            or re.fullmatch(r"[0-9a-f]{64}", candidate_digest) is None
            or type(selection_seed) is not int
            or not 0 <= selection_seed <= 2_147_483_647
            or type(target_reference_version) is not int
            or target_reference_version < 1
        ):
            raise GroupAggregationValidationError("target selection snapshot is invalid")
        try:
            validate_target_selection_material(
                material=candidate_material,
                digest=candidate_digest,
                selection_seed=selection_seed,
                selected_contract=selected_contract,
                selected_side=Side(selected_side),
            )
        except (TypeError, ValueError) as error:
            raise GroupAggregationValidationError(
                "target selection candidate material is invalid"
            ) from error
        try:
            with self._database.immediate_session() as session:
                symbol = session.get(StrategyGroupSymbol, selected_symbol_id)
                if (
                    symbol is None
                    or symbol.group_id != strategy_group_id
                    or symbol.contract != selected_contract
                    or not symbol.target_enabled
                ):
                    raise GroupAggregationConflict("target selection ownership conflicts")
                selection = session.scalar(
                    select(GroupTargetSelection).where(
                        GroupTargetSelection.strategy_group_id == strategy_group_id
                    )
                )
                if selection is None:
                    if expected_version is not None:
                        raise GroupAggregationConflict("target selection version conflict")
                    selection = GroupTargetSelection(
                        strategy_group_id=strategy_group_id,
                        selected_symbol_id=selected_symbol_id,
                        selected_contract=selected_contract,
                        selected_side=selected_side,
                        max_loss_layers=max_loss_layers,
                        target_active_layers=target_active_layers,
                        candidate_digest=candidate_digest,
                        selection_seed=selection_seed,
                        candidate_material=candidate_material,
                        target_reference_version=target_reference_version,
                    )
                    session.add(selection)
                else:
                    if expected_version is None or selection.version != expected_version:
                        raise GroupAggregationConflict("target selection version conflict")
                    selection.selected_symbol_id = selected_symbol_id
                    selection.selected_contract = selected_contract
                    selection.selected_side = selected_side
                    selection.max_loss_layers = max_loss_layers
                    selection.target_active_layers = target_active_layers
                    selection.candidate_digest = candidate_digest
                    selection.selection_seed = selection_seed
                    selection.candidate_material = candidate_material
                    selection.target_reference_version = target_reference_version
                    selection.version += 1
                session.flush()
                return selection
        except IntegrityError as error:
            raise GroupAggregationConflict("target selection state conflicts") from error

    def target_selection(self, strategy_group_id: int) -> GroupTargetSelection | None:
        if type(strategy_group_id) is not int or strategy_group_id < 1:
            raise GroupAggregationValidationError("strategy group id is invalid")
        with self._database.session() as session:
            return session.scalar(
                select(GroupTargetSelection).where(
                    GroupTargetSelection.strategy_group_id == strategy_group_id
                )
            )

    def repair_legacy_target_selection(
        self, strategy_group_id: int
    ) -> GroupTargetSelection | None:
        """Make one migrated selection self-describing without retargeting it."""

        if type(strategy_group_id) is not int or strategy_group_id < 1:
            raise GroupAggregationValidationError("strategy group id is invalid")
        with self._database.immediate_session() as session:
            selection = session.scalar(
                select(GroupTargetSelection).where(
                    GroupTargetSelection.strategy_group_id == strategy_group_id
                )
            )
            if selection is None or selection.candidate_material is not None:
                return selection
            material = f"{selection.selected_contract}:{selection.selected_side}"
            digest = hashlib.sha256(material.encode("ascii")).hexdigest()
            try:
                validate_target_selection_material(
                    material=material,
                    digest=digest,
                    selection_seed=0,
                    selected_contract=selection.selected_contract,
                    selected_side=Side(selection.selected_side),
                )
            except (TypeError, ValueError) as error:
                raise GroupAggregationConflict(
                    "legacy target selection repair conflicts"
                ) from error
            selection.candidate_digest = digest
            selection.selection_seed = 0
            selection.candidate_material = material
            selection.version += 1
            session.flush()
            return selection

    @staticmethod
    def _signed_decimal(name: str, value: Decimal) -> Decimal:
        if not isinstance(value, Decimal) or not value.is_finite():
            raise GroupAggregationValidationError(f"{name} must be a finite Decimal")
        with localcontext(Context(prec=80, rounding=ROUND_HALF_EVEN)):
            value = value.quantize(_PRICE_QUANTUM)
        if value == ZERO:
            return ZERO
        try:
            magnitude = validated_execution_decimal(name, abs(value))
        except (TypeError, ValueError) as error:
            raise GroupAggregationValidationError(str(error)) from error
        return -magnitude if value < ZERO else magnitude

    def advance_tracking_metrics(
        self,
        group_id: int,
        *,
        expected_version: int,
        source_pnl_usdt: Decimal,
        target_pnl_usdt: Decimal,
        combined_pnl_usdt: Decimal,
        current_profit_rate: Decimal,
    ) -> tuple[CrossSymbolAggregateGroup, bool]:
        source_pnl = self._signed_decimal("source projected PnL", source_pnl_usdt)
        target_pnl = self._signed_decimal("target projected PnL", target_pnl_usdt)
        combined_pnl = self._signed_decimal("combined projected PnL", combined_pnl_usdt)
        rate = self._signed_decimal("current profit rate", current_profit_rate)
        with self._database.immediate_session() as session:
            group = self._group(session, group_id)
            if group.status != "tracking":
                raise GroupAggregationConflict("aggregate group is frozen")
            if group.version != expected_version:
                raise GroupAggregationConflict("aggregate group version conflict")
            tiers = list(
                session.scalars(
                    select(StrategyGroupTakeProfitTier)
                    .where(StrategyGroupTakeProfitTier.group_id == group.strategy_group_id)
                    .order_by(StrategyGroupTakeProfitTier.tier_no.asc())
                )
            )
            if len(tiers) != 4 or [item.tier_no for item in tiers] != [1, 2, 3, 4]:
                raise GroupAggregationConflict("aggregate take-profit tiers are incomplete")
            group.source_projected_pnl_usdt = source_pnl
            group.target_projected_pnl_usdt = target_pnl
            group.combined_projected_pnl_usdt = combined_pnl
            group.current_profit_rate = rate
            if rate > group.peak_profit_rate:
                group.peak_profit_rate = rate
            reached = [
                item
                for item in tiers
                if group.peak_profit_rate >= item.activation_profit_rate
            ]
            if reached:
                active = reached[-1]
                group.active_tier = active.tier_no
                group.trigger_profit_rate = self._signed_decimal(
                    "trigger profit rate",
                    group.peak_profit_rate
                    * (Decimal("100") - active.peak_drawdown_rate)
                    / Decimal("100"),
                )
            else:
                group.active_tier = None
                group.trigger_profit_rate = None
            should_fire = (
                group.active_tier is not None
                and group.trigger_profit_rate is not None
                and rate <= group.trigger_profit_rate
            )
            group.version += 1
            session.flush()
            return group, should_fire

    def write_metric(self, metric: AggregateMetric) -> bool:
        """Checkpoint rebuildable tracking fields without changing safety version."""

        if not isinstance(metric, AggregateMetric) or metric.group_id < 1:
            raise GroupAggregationValidationError("aggregate metric is invalid")
        source_pnl = self._signed_decimal(
            "source projected PnL", metric.source_pnl_usdt
        )
        target_pnl = self._signed_decimal(
            "target projected PnL", metric.target_pnl_usdt
        )
        combined_pnl = self._signed_decimal(
            "combined projected PnL", metric.combined_pnl_usdt
        )
        rate = self._signed_decimal("current profit rate", metric.rate)
        peak = self._signed_decimal("peak profit rate", metric.peak_profit_rate)
        if peak < ZERO:
            raise GroupAggregationValidationError(
                "peak profit rate must be nonnegative"
            )
        if metric.active_tier is None:
            if metric.trigger_profit_rate is not None:
                raise GroupAggregationValidationError(
                    "aggregate metric tracker state is invalid"
                )
            trigger = None
        else:
            if (
                type(metric.active_tier) is not int
                or not 1 <= metric.active_tier <= 4
                or metric.trigger_profit_rate is None
            ):
                raise GroupAggregationValidationError(
                    "aggregate metric tracker state is invalid"
                )
            trigger = self._signed_decimal(
                "trigger profit rate", metric.trigger_profit_rate
            )
        with self._database.immediate_session() as session:
            group = self._group(session, metric.group_id)
            if (
                group.status != "tracking"
                or group.version != metric.group_version
                or group.source_notional_usdt != metric.source_notional_usdt
            ):
                return False
            group.source_projected_pnl_usdt = source_pnl
            group.target_projected_pnl_usdt = target_pnl
            group.combined_projected_pnl_usdt = combined_pnl
            group.current_profit_rate = rate
            group.active_tier = metric.active_tier
            group.peak_profit_rate = peak
            group.trigger_profit_rate = trigger
            session.flush()
            return True

    @staticmethod
    def _group(session: Session, group_id: int) -> CrossSymbolAggregateGroup:
        group = session.get(CrossSymbolAggregateGroup, group_id)
        if group is None:
            raise GroupAggregationNotFound("aggregate group was not found")
        return group

    @staticmethod
    def _leg(session: Session, leg_id: int) -> CrossSymbolAggregateLeg:
        leg = session.get(CrossSymbolAggregateLeg, leg_id)
        if leg is None:
            raise GroupAggregationNotFound("aggregate leg was not found")
        return leg

    @staticmethod
    def _validate_plan_ownership(
        session: Session, plan: CrossSymbolTrackingPlan
    ) -> tuple[VirtualBatch, ExecutionCycleRuntime]:
        strategy_group = session.get(StrategyGroup, plan.strategy_group_id)
        if strategy_group is None or not strategy_group.cross_symbol_aggregate_enabled:
            raise GroupAggregationConflict("strategy group does not allow aggregation")
        if strategy_group.status not in {"start_requested", "running"}:
            raise GroupAggregationConflict("strategy group is not executable")

        owner = session.get(StrategyGroupSymbol, plan.owner_symbol_id)
        target = session.get(StrategyGroupSymbol, plan.target_symbol_id)
        if owner is None or target is None:
            raise GroupAggregationConflict("aggregate symbol was not found")
        if owner.group_id != plan.strategy_group_id or target.group_id != plan.strategy_group_id:
            raise GroupAggregationConflict("aggregate symbols do not belong to the group")
        if owner.contract != plan.source_contract:
            raise GroupAggregationConflict("source symbol ownership is invalid")
        if target.contract != plan.target_contract:
            raise GroupAggregationConflict("target symbol ownership is invalid")
        if not owner.source_enabled or not target.target_enabled:
            raise GroupAggregationConflict("aggregate symbol role is disabled")
        owner_strategy = session.get(StrategyConfig, owner.strategy_id)
        target_strategy = session.get(StrategyConfig, target.strategy_id)
        if (
            owner_strategy is None
            or target_strategy is None
            or owner_strategy.api_connection_id != strategy_group.api_connection_id
            or target_strategy.api_connection_id != strategy_group.api_connection_id
            or owner_strategy.symbol != owner.contract
            or target_strategy.symbol != target.contract
            or owner_strategy.settle != "usdt"
            or target_strategy.settle != "usdt"
        ):
            raise GroupAggregationConflict(
                "aggregate compatibility strategy ownership conflicts"
            )

        source_run = session.get(StrategyRun, plan.source_run_id)
        source_cycle = session.get(SideCycle, plan.source_cycle_id)
        target_cycle = session.get(SideCycle, plan.target_cycle_id)
        source_batch = session.get(VirtualBatch, plan.source_batch_id)
        if source_run is None or source_cycle is None or target_cycle is None or source_batch is None:
            raise GroupAggregationConflict("aggregate execution state was not found")
        if (
            source_run.strategy_id != owner.strategy_id
            or source_run.contract != plan.source_contract
            or source_cycle.run_id != source_run.id
            or source_cycle.side != plan.source_side
            or source_batch.side_cycle_id != source_cycle.id
        ):
            raise GroupAggregationConflict("source execution state is inconsistent")
        target_run = session.get(StrategyRun, target_cycle.run_id)
        if (
            target_run is None
            or target_run.strategy_id != target.strategy_id
            or target_run.contract != plan.target_contract
            or target_cycle.side != plan.target_side
        ):
            raise GroupAggregationConflict("target execution state is inconsistent")
        if source_run.api_connection_id != target_run.api_connection_id:
            raise GroupAggregationConflict("cross-account aggregation is forbidden")
        if source_batch.remaining_quantity < plan.source_quantity:
            raise GroupAggregationConflict("source quantity is unavailable")

        target_runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == target_cycle.id
            )
        )
        if target_runtime is None:
            raise GroupAggregationConflict("target runtime was not found")
        if (
            source_batch.side_cycle_id == target_cycle.id
            and source_batch.id == target_runtime.rolling_base_batch_id
        ):
            raise GroupAggregationConflict(
                "one batch cannot be both aggregate source and target"
            )
        return source_batch, target_runtime

    @staticmethod
    def _validate_tracking_authority(
        session: Session, group: CrossSymbolAggregateGroup
    ) -> tuple[VirtualBatch, ExecutionCycleRuntime]:
        strategy_group = session.get(StrategyGroup, group.strategy_group_id)
        if (
            strategy_group is None
            or strategy_group.status != "running"
            or not strategy_group.cross_symbol_aggregate_enabled
        ):
            raise GroupAggregationConflict("strategy group is not executable")
        if strategy_group.config_version != group.config_version:
            raise GroupAggregationConflict("strategy group config version changed")

        source_symbol = session.get(StrategyGroupSymbol, group.source_symbol_id)
        target_symbol = session.get(StrategyGroupSymbol, group.target_symbol_id)
        if (
            source_symbol is None
            or target_symbol is None
            or source_symbol.group_id != strategy_group.id
            or target_symbol.group_id != strategy_group.id
            or source_symbol.contract != group.source_contract
            or target_symbol.contract != group.target_contract
            or source_symbol.lifecycle_state not in _ACTIVE_SYMBOL_STATES
            or target_symbol.lifecycle_state not in _ACTIVE_SYMBOL_STATES
            or not source_symbol.source_enabled
            or not target_symbol.target_enabled
        ):
            raise GroupAggregationConflict("aggregate symbol authority changed")

        source_run = session.get(StrategyRun, group.source_run_id)
        source_cycle = session.get(SideCycle, group.source_cycle_id)
        target_cycle = session.get(SideCycle, group.target_cycle_id)
        source_batch = session.get(VirtualBatch, group.source_batch_id)
        if (
            source_run is None
            or source_cycle is None
            or target_cycle is None
            or source_batch is None
            or source_run.strategy_id != source_symbol.strategy_id
            or source_run.contract != group.source_contract
            or source_run.status != "running"
            or source_run.desired_state != "running"
            or source_cycle.run_id != source_run.id
            or source_cycle.status != "running"
            or source_cycle.side != group.source_side
            or source_batch.side_cycle_id != source_cycle.id
            or source_batch.average_price != group.source_entry_price
            or source_batch.remaining_quantity < group.source_quantity
        ):
            raise GroupAggregationConflict("source execution authority changed")

        target_run = session.get(StrategyRun, target_cycle.run_id)
        if (
            target_run is None
            or target_run.strategy_id != target_symbol.strategy_id
            or target_run.contract != group.target_contract
            or target_run.status != "running"
            or target_run.desired_state != "running"
            or target_cycle.status != "running"
            or target_cycle.side != group.target_side
            or source_run.api_connection_id != target_run.api_connection_id
        ):
            raise GroupAggregationConflict("target execution authority changed")

        runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == target_cycle.id
            )
        )
        if (
            runtime is None
            or runtime.rolling_base_reference_version
            != group.target_reference_version
            or runtime.rolling_base_reference_quantity
            != group.target_reference_quantity
            or runtime.rolling_base_reference_average_price
            != group.target_reference_price
        ):
            raise GroupAggregationConflict("target reference version changed")

        selection = session.scalar(
            select(GroupTargetSelection).where(
                GroupTargetSelection.strategy_group_id == strategy_group.id
            )
        )
        if (
            selection is None
            or selection.version != group.selection_version
            or selection.selected_symbol_id != group.target_symbol_id
            or selection.selected_contract != group.target_contract
            or selection.selected_side != group.target_side
            or selection.target_reference_version != group.target_reference_version
        ):
            raise GroupAggregationConflict("aggregate target selection changed")
        return source_batch, runtime

    def tracking_plan_is_current(
        self, group_id: int, *, expected_version: int
    ) -> bool:
        try:
            with self._database.session() as session:
                group = self._group(session, group_id)
                if group.status != "tracking" or group.version != expected_version:
                    return False
                self._validate_tracking_authority(session, group)
                return True
        except GroupAggregationConflict:
            return False

    @staticmethod
    def _assign_plan(
        group: CrossSymbolAggregateGroup,
        plan: CrossSymbolTrackingPlan,
        *, reference_version: int,
    ) -> None:
        group.strategy_group_id = plan.strategy_group_id
        group.owner_symbol_id = plan.owner_symbol_id
        group.source_symbol_id = plan.owner_symbol_id
        group.target_symbol_id = plan.target_symbol_id
        group.source_run_id = plan.source_run_id
        group.source_cycle_id = plan.source_cycle_id
        group.source_batch_id = plan.source_batch_id
        group.target_cycle_id = plan.target_cycle_id
        for field in fields(plan):
            if field.name in {
                "strategy_group_id",
                "owner_symbol_id",
                "source_run_id",
                "source_cycle_id",
                "source_batch_id",
                "target_symbol_id",
                "target_cycle_id",
                "target_reference_version",
            }:
                continue
            setattr(group, field.name, getattr(plan, field.name))
        group.target_reference_version = reference_version
        group.source_notional_usdt = validated_execution_decimal(
            "source_notional_usdt",
            plan.source_quantity
            * plan.source_contract_multiplier
            * plan.source_entry_price,
        )

    def upsert_tracking_group(
        self,
        plan: CrossSymbolTrackingPlan,
        *,
        expected_version: int | None = None,
        reset_reference_version: int | None = None,
    ) -> CrossSymbolAggregateGroup:
        if not isinstance(plan, CrossSymbolTrackingPlan):
            raise TypeError("plan must be a CrossSymbolTrackingPlan")
        if reset_reference_version is not None and (
            not isinstance(reset_reference_version, int)
            or isinstance(reset_reference_version, bool)
            or reset_reference_version < 1
        ):
            raise GroupAggregationValidationError("reset reference version is invalid")
        try:
            with self._database.immediate_session() as session:
                self._validate_plan_ownership(session, plan)
                group = session.scalar(
                    select(CrossSymbolAggregateGroup).where(
                        CrossSymbolAggregateGroup.source_batch_id == plan.source_batch_id,
                        CrossSymbolAggregateGroup.status.in_(_ACTIVE_GROUP_STATUSES),
                    )
                )
                reference_version = reset_reference_version or plan.target_reference_version
                if group is None:
                    if expected_version is not None:
                        raise GroupAggregationConflict("aggregate group version conflict")
                    group = CrossSymbolAggregateGroup(status="tracking")
                    self._assign_plan(group, plan, reference_version=reference_version)
                    session.add(group)
                    session.flush()
                    group.legs.extend(
                        (
                            CrossSymbolAggregateLeg(
                                role="source",
                                contract=plan.source_contract,
                                side=plan.source_side,
                                cycle_id=plan.source_cycle_id,
                                planned_quantity=plan.source_quantity,
                                filled_quantity=ZERO,
                                client_tag=f"t-x{group.id:x}-s",
                                status="pending",
                            ),
                            CrossSymbolAggregateLeg(
                                role="target",
                                contract=plan.target_contract,
                                side=plan.target_side,
                                cycle_id=plan.target_cycle_id,
                                planned_quantity=plan.target_quantity,
                                filled_quantity=ZERO,
                                client_tag=f"t-x{group.id:x}-t",
                                status="pending",
                            ),
                        )
                    )
                else:
                    if group.status != "tracking":
                        raise GroupAggregationConflict("aggregate group is frozen")
                    if expected_version is None or group.version != expected_version:
                        raise GroupAggregationConflict("aggregate group version conflict")
                    self._assign_plan(group, plan, reference_version=reference_version)
                    group.source_projected_pnl_usdt = ZERO
                    group.target_projected_pnl_usdt = ZERO
                    group.combined_projected_pnl_usdt = ZERO
                    group.current_profit_rate = ZERO
                    group.active_tier = None
                    group.peak_profit_rate = ZERO
                    group.trigger_profit_rate = None
                    for leg in group.legs:
                        if leg.role == "source":
                            leg.contract = plan.source_contract
                            leg.side = plan.source_side
                            leg.cycle_id = plan.source_cycle_id
                            leg.planned_quantity = plan.source_quantity
                        else:
                            leg.contract = plan.target_contract
                            leg.side = plan.target_side
                            leg.cycle_id = plan.target_cycle_id
                            leg.planned_quantity = plan.target_quantity
                        leg.version += 1
                    group.version += 1
                session.flush()
                return group
        except IntegrityError as error:
            raise GroupAggregationConflict("aggregate tracking state conflicts") from error

    @staticmethod
    def _target_available_quantity(session: Session, cycle_id: int) -> Decimal:
        batches = session.scalars(
            select(VirtualBatch).where(VirtualBatch.side_cycle_id == cycle_id)
        ).all()
        return sum((batch.remaining_quantity for batch in batches), ZERO)

    @staticmethod
    def _locked_quantity(session: Session, cycle_id: int) -> Decimal:
        locks = session.scalars(
            select(ExecutionQuantityLock).where(
                ExecutionQuantityLock.cycle_id == cycle_id,
                ExecutionQuantityLock.role == "target",
                ExecutionQuantityLock.status == "active",
            )
        ).all()
        return sum((lock.quantity for lock in locks), ZERO)

    @staticmethod
    def _reserved_quantity(session: Session, cycle_id: int) -> Decimal:
        locks = session.scalars(
            select(ExecutionQuantityLock).where(
                ExecutionQuantityLock.cycle_id == cycle_id,
                ExecutionQuantityLock.status == "active",
            )
        ).all()
        return sum(
            (lock.quantity - lock.consumed_quantity for lock in locks), ZERO
        )

    @staticmethod
    def _source_reservations_by_batch(
        session: Session, cycle_id: int
    ) -> dict[int, Decimal]:
        rows = session.execute(
            select(ExecutionQuantityLock, CrossSymbolAggregateGroup)
            .join(
                CrossSymbolAggregateGroup,
                CrossSymbolAggregateGroup.id
                == ExecutionQuantityLock.aggregate_group_id,
            )
            .where(
                ExecutionQuantityLock.cycle_id == cycle_id,
                ExecutionQuantityLock.role == "source",
                ExecutionQuantityLock.status == "active",
            )
        ).all()
        reserved: dict[int, Decimal] = {}
        for lock, aggregate in rows:
            reserved[aggregate.source_batch_id] = reserved.get(
                aggregate.source_batch_id, ZERO
            ) + (lock.quantity - lock.consumed_quantity)
        return reserved

    def freeze_and_lock(
        self, group_id: int, *, expected_version: int
    ) -> CrossSymbolAggregateGroup:
        try:
            with self._database.immediate_session() as session:
                group = self._group(session, group_id)
                if group.status != "tracking":
                    raise GroupAggregationConflict("aggregate group is frozen")
                if group.version != expected_version:
                    raise GroupAggregationConflict("aggregate group version conflict")
                source_batch, _runtime = self._validate_tracking_authority(
                    session, group
                )
                source_reserved = self._reserved_quantity(
                    session, group.source_cycle_id
                )
                if (
                    source_batch is None
                    or source_batch.remaining_quantity - source_reserved
                    < group.source_quantity
                ):
                    raise GroupAggregationConflict("source quantity is unavailable")
                available = self._target_available_quantity(session, group.target_cycle_id)
                locked = self._reserved_quantity(session, group.target_cycle_id)
                if available - locked < group.target_quantity:
                    raise GroupAggregationConflict("target quantity is unavailable")
                if (
                    group.source_cycle_id == group.target_cycle_id
                    and available - locked
                    < group.source_quantity + group.target_quantity
                ):
                    raise GroupAggregationConflict("combined quantity is unavailable")
                session.add_all(
                    (
                        ExecutionQuantityLock(
                            strategy_group_id=group.strategy_group_id,
                            aggregate_group_id=group.id,
                            cycle_id=group.source_cycle_id,
                            role="source",
                            contract=group.source_contract,
                            side=group.source_side,
                            quantity=group.source_quantity,
                            consumed_quantity=ZERO,
                            status="active",
                        ),
                        ExecutionQuantityLock(
                            strategy_group_id=group.strategy_group_id,
                            aggregate_group_id=group.id,
                            cycle_id=group.target_cycle_id,
                            role="target",
                            contract=group.target_contract,
                            side=group.target_side,
                            quantity=group.target_quantity,
                            consumed_quantity=ZERO,
                            status="active",
                        ),
                    )
                )
                for leg in group.legs:
                    leg.status = "prepared"
                    leg.version += 1
                group.status = "prepared"
                group.version += 1
                session.flush()
                return group
        except IntegrityError as error:
            raise GroupAggregationConflict("aggregate quantity lock conflicts") from error

    def target_locked_quantity(self, cycle_id: int) -> Decimal:
        with self._database.session() as session:
            return self._locked_quantity(session, cycle_id)

    def locked_cycle_sides(self, run_id: int) -> frozenset[str]:
        if type(run_id) is not int or run_id < 1:
            raise GroupAggregationValidationError("run id is invalid")
        with self._database.session() as session:
            return frozenset(
                session.scalars(
                    select(SideCycle.side)
                    .join(
                        ExecutionQuantityLock,
                        ExecutionQuantityLock.cycle_id == SideCycle.id,
                    )
                    .where(
                        SideCycle.run_id == run_id,
                        ExecutionQuantityLock.status == "active",
                    )
                    .distinct()
                ).all()
            )

    def cancel_tracking_group(
        self, group_id: int, *, expected_version: int
    ) -> CrossSymbolAggregateGroup:
        """Cancel only a plan that has never frozen or consumed quantity."""

        with self._database.immediate_session() as session:
            group = self._group(session, group_id)
            if group.status == "canceled":
                return group
            if group.status != "tracking" or group.version != expected_version:
                raise GroupAggregationConflict("aggregate tracking cancellation conflicts")
            for leg in group.legs:
                if leg.status != "pending" or leg.filled_quantity != ZERO:
                    raise GroupAggregationConflict("aggregate tracking leg is not cancelable")
                leg.status = "canceled"
                leg.version += 1
            group.status = "canceled"
            group.version += 1
            session.flush()
            return group

    def leg(self, group_id: int, role: str) -> CrossSymbolAggregateLeg:
        if role not in {"source", "target"}:
            raise GroupAggregationValidationError("aggregate leg role is invalid")
        with self._database.session() as session:
            leg = session.scalar(
                select(CrossSymbolAggregateLeg).where(
                    CrossSymbolAggregateLeg.aggregate_group_id == group_id,
                    CrossSymbolAggregateLeg.role == role,
                )
            )
            if leg is None:
                raise GroupAggregationNotFound("aggregate leg was not found")
            return leg

    @staticmethod
    def _allocate_fill(
        session: Session,
        group: CrossSymbolAggregateGroup,
        leg: CrossSymbolAggregateLeg,
        quantity: Decimal,
    ) -> None:
        if leg.role == "source":
            batches = [session.get(VirtualBatch, group.source_batch_id)]
        else:
            batches = list(
                session.scalars(
                    select(VirtualBatch)
                    .where(
                        VirtualBatch.side_cycle_id == group.target_cycle_id,
                        VirtualBatch.remaining_quantity > ZERO,
                    )
                    .order_by(VirtualBatch.sequence_no.asc(), VirtualBatch.id.asc())
                )
            )
        source_reservations = (
            {}
            if leg.role == "source"
            else GroupAggregationRepository._source_reservations_by_batch(
                session, group.target_cycle_id
            )
        )
        remaining = quantity
        for batch in batches:
            if batch is None or remaining <= ZERO:
                continue
            available = max(
                ZERO,
                batch.remaining_quantity
                - source_reservations.get(batch.id, ZERO),
            )
            applied = min(available, remaining)
            if applied <= ZERO:
                continue
            allocation = session.scalar(
                select(CrossSymbolBatchAllocation).where(
                    CrossSymbolBatchAllocation.leg_id == leg.id,
                    CrossSymbolBatchAllocation.batch_id == batch.id,
                )
            )
            if allocation is None:
                allocation = CrossSymbolBatchAllocation(
                    aggregate_group_id=group.id,
                    leg_id=leg.id,
                    batch_id=batch.id,
                    planned_quantity=applied,
                    applied_quantity=applied,
                )
                session.add(allocation)
            else:
                applied_quantity = allocation.applied_quantity + applied
                allocation.planned_quantity = max(
                    allocation.planned_quantity, applied_quantity
                )
                allocation.applied_quantity = applied_quantity
            batch.remaining_quantity -= applied
            remaining -= applied
        if remaining != ZERO:
            raise GroupAggregationConflict(f"{leg.role} quantity is unavailable")

    def apply_leg_fill(
        self,
        leg_id: int,
        *,
        fill_id: str,
        quantity: Decimal,
        price: Decimal,
        source_namespace: str = "cross-symbol",
    ) -> CrossSymbolAggregateLeg:
        if not isinstance(fill_id, str) or not 1 <= len(fill_id) <= 80 or not fill_id.isascii():
            raise GroupAggregationValidationError("fill id is invalid")
        if (
            not isinstance(source_namespace, str)
            or not 1 <= len(source_namespace) <= 80
            or not source_namespace.isascii()
        ):
            raise GroupAggregationValidationError("fill namespace is invalid")
        try:
            quantity = validated_execution_decimal("fill quantity", quantity)
            price = validated_execution_decimal("fill price", price)
        except (TypeError, ValueError) as error:
            raise GroupAggregationValidationError(str(error)) from error
        try:
            with self._database.immediate_session() as session:
                leg = self._leg(session, leg_id)
                group = self._group(session, leg.aggregate_group_id)
                replay = session.scalar(
                    select(CrossSymbolLegFill).where(
                        CrossSymbolLegFill.source_namespace == source_namespace,
                        CrossSymbolLegFill.fill_id == fill_id,
                    )
                )
                if replay is not None:
                    if (
                        replay.leg_id != leg.id
                        or replay.quantity != quantity
                        or replay.price != price
                    ):
                        raise GroupAggregationConflict("fill identity was reused")
                    return leg
                if group.status not in {"prepared", "submitting", "draining"}:
                    raise GroupAggregationConflict("aggregate group does not accept fills")
                if leg.filled_quantity + quantity > leg.planned_quantity:
                    raise GroupAggregationConflict("fill exceeds planned quantity")

                self._allocate_fill(session, group, leg, quantity)
                prior_value = (
                    ZERO
                    if leg.average_fill_price is None
                    else leg.filled_quantity * leg.average_fill_price
                )
                new_quantity = leg.filled_quantity + quantity
                average = ((prior_value + quantity * price) / new_quantity).quantize(
                    _PRICE_QUANTUM, rounding=ROUND_HALF_UP
                )
                leg.filled_quantity = new_quantity
                leg.average_fill_price = validated_execution_decimal(
                    "average fill price", average
                )
                leg.status = (
                    "filled"
                    if leg.filled_quantity == leg.planned_quantity
                    else "partially_filled"
                )
                leg.version += 1
                group.status = "draining"
                group.version += 1
                session.add(
                    CrossSymbolLegFill(
                        aggregate_group_id=group.id,
                        leg_id=leg.id,
                        source_namespace=source_namespace,
                        fill_id=fill_id,
                        quantity=quantity,
                        price=price,
                    )
                )
                lock = session.scalar(
                    select(ExecutionQuantityLock).where(
                        ExecutionQuantityLock.aggregate_group_id == group.id,
                        ExecutionQuantityLock.role == leg.role,
                    )
                )
                if lock is None or lock.status != "active":
                    raise GroupAggregationConflict(f"{leg.role} quantity lock is missing")
                lock.consumed_quantity += quantity
                lock.version += 1
                session.flush()
                return leg
        except IntegrityError as error:
            raise GroupAggregationConflict("aggregate fill conflicts") from error

    def apply_prepared_leg_fill(
        self,
        leg_id: int,
        *,
        fill_id: str,
        quantity: Decimal,
        price: Decimal,
        allocations: tuple[FrozenCrossSymbolAllocation, ...],
        expected_group_version: int,
        source_namespace: str = "market-engine",
        candidate_intent_id: int | None = None,
        managed_order_id: int | None = None,
    ) -> CommittedCrossSymbolLegFill | None:
        """Consume only Rust-frozen allocation row IDs and return a committed proof."""

        if (
            type(leg_id) is not int
            or leg_id < 1
            or not isinstance(fill_id, str)
            or not 1 <= len(fill_id) <= 80
            or not fill_id.isascii()
            or not isinstance(source_namespace, str)
            or not 1 <= len(source_namespace) <= 80
            or not source_namespace.isascii()
            or not isinstance(allocations, tuple)
            or not allocations
            or any(not isinstance(item, FrozenCrossSymbolAllocation) for item in allocations)
            or type(expected_group_version) is not int
            or expected_group_version < 1
            or (candidate_intent_id is None) != (managed_order_id is None)
            or (
                candidate_intent_id is not None
                and (
                    type(candidate_intent_id) is not int
                    or candidate_intent_id < 1
                    or type(managed_order_id) is not int
                    or managed_order_id < 1
                )
            )
        ):
            raise GroupAggregationValidationError("prepared fill identity is invalid")
        try:
            quantity = (
                ZERO
                if isinstance(quantity, Decimal) and quantity == ZERO
                else validated_execution_decimal("fill quantity", quantity)
            )
            price = validated_execution_decimal("fill price", price)
        except (TypeError, ValueError) as error:
            raise GroupAggregationValidationError(str(error)) from error
        if quantity == ZERO and candidate_intent_id is None:
            raise GroupAggregationValidationError(
                "zero fill quantity requires prepared terminal provenance"
            )
        if len({item.allocation_id for item in allocations}) != len(allocations) or len(
            {item.batch_id for item in allocations}
        ) != len(allocations):
            raise GroupAggregationValidationError("frozen allocation identity is duplicated")
        try:
            with self._database.immediate_session() as session:
                leg = self._leg(session, leg_id)
                group = self._group(session, leg.aggregate_group_id)
                replay = session.scalar(
                    select(CrossSymbolLegFill).where(
                        CrossSymbolLegFill.source_namespace == source_namespace,
                        CrossSymbolLegFill.fill_id == fill_id,
                    )
                )
                if replay is not None:
                    if (
                        replay.leg_id != leg.id
                        or replay.quantity != quantity
                        or replay.price != price
                    ):
                        raise GroupAggregationConflict("fill identity was reused")
                    return None
                prior_candidate_fills = session.scalar(
                    select(func.count(CrossSymbolLegFill.id)).where(
                        CrossSymbolLegFill.aggregate_group_id == group.id,
                        CrossSymbolLegFill.source_namespace == source_namespace,
                    )
                )
                if group.version != expected_group_version + prior_candidate_fills:
                    raise GroupAggregationConflict(
                        "aggregate group version conflicts with frozen fill"
                    )
                if group.status not in {"prepared", "submitting", "draining"}:
                    raise GroupAggregationConflict("aggregate group does not accept fills")
                if leg.filled_quantity + quantity > leg.planned_quantity:
                    raise GroupAggregationConflict("fill exceeds planned quantity")
                cycle = session.get(SideCycle, leg.cycle_id)
                intent = (
                    None
                    if candidate_intent_id is None
                    else session.get(ExecutionIntent, candidate_intent_id)
                )
                order = (
                    None
                    if managed_order_id is None
                    else session.get(ManagedOrder, managed_order_id)
                )
                if intent is not None or order is not None:
                    from app.services.execution_repository import (
                        ExecutionRepository,
                        RepositoryValidationError,
                        _market_engine_binding,
                    )

                    if intent is None or order is None:
                        raise GroupAggregationConflict(
                            "prepared fill order provenance is unavailable"
                        )
                    try:
                        binding = _market_engine_binding(
                            json.loads(intent.payload_json).get(
                                "market_engine_binding"
                            )
                        )
                    except (
                        AttributeError,
                        RepositoryValidationError,
                        TypeError,
                        ValueError,
                    ) as error:
                        raise GroupAggregationConflict(
                            "prepared fill order provenance conflicts"
                        ) from error
                    plan = binding["aggregate_plan"]
                    if (
                        cycle is None
                        or not isinstance(plan, dict)
                        or plan["kind"] != "cross_symbol"
                        or plan["aggregate_group_id"] != group.id
                        or plan["leg_id"] != leg.id
                        or plan["role"] != leg.role
                        or plan["cycle_id"] != leg.cycle_id
                        or plan["side"] != leg.side
                        or binding["aggregate_group_version"]
                        != expected_group_version
                        or intent.managed_order_id != order.id
                        or intent.run_id != order.run_id
                        or intent.kind != "create_ordinary"
                        or intent.status
                        not in {"submitted", "confirmed"}
                        or order.side_cycle_id != leg.cycle_id
                        or order.run_id != cycle.run_id
                        or order.side != leg.side
                        or order.purpose != "take_profit"
                        or not order.reduce_only
                        or order.filled_quantity <= ZERO
                        or order.average_fill_price is None
                        or (
                            quantity == ZERO
                            and (
                                order.status not in {"filled", "canceled"}
                                or order.terminal_fill_quantity
                                != order.filled_quantity
                                or order.filled_quantity
                                != leg.filled_quantity
                            )
                        )
                    ):
                        raise GroupAggregationConflict(
                            "prepared fill order provenance conflicts"
                        )
                lock = session.scalar(
                    select(ExecutionQuantityLock).where(
                        ExecutionQuantityLock.aggregate_group_id == group.id,
                        ExecutionQuantityLock.role == leg.role,
                    )
                )
                if (
                    cycle is None
                    or lock is None
                    or lock.aggregate_group_id != group.id
                    or lock.role != leg.role
                    or lock.cycle_id != leg.cycle_id
                    or lock.contract != leg.contract
                    or lock.side != leg.side
                    or lock.quantity != leg.planned_quantity
                    or lock.consumed_quantity != leg.filled_quantity
                    or lock.consumed_quantity + quantity > lock.quantity
                    or lock.status != "active"
                ):
                    raise GroupAggregationConflict("prepared fill lock is unavailable")
                if quantity == ZERO:
                    if intent is None or order is None:
                        raise GroupAggregationConflict(
                            "prepared fill order provenance is unavailable"
                        )
                    outcome_repository = ExecutionRepository(self._database)
                    outcome_repository._persist_market_engine_recovery_outcome_in_session(
                        session,
                        intent=intent,
                        order=order,
                        outcome_kind="fill",
                        terminal=True,
                    )
                    return None

                rows: list[tuple[FrozenCrossSymbolAllocation, CrossSymbolBatchAllocation, VirtualBatch]] = []
                total = ZERO
                for demand in allocations:
                    try:
                        planned = validated_execution_decimal(
                            "planned quantity", demand.planned_quantity
                        )
                        applied = demand.applied_quantity
                        if applied != ZERO:
                            applied = validated_execution_decimal(
                                "applied quantity", applied
                            )
                        elif not isinstance(applied, Decimal):
                            raise TypeError("applied quantity must be a Decimal")
                    except (TypeError, ValueError) as error:
                        raise GroupAggregationValidationError(str(error)) from error
                    row = session.get(CrossSymbolBatchAllocation, demand.allocation_id)
                    batch = session.get(VirtualBatch, demand.batch_id)
                    pending = planned - row.applied_quantity if row is not None else ZERO
                    if (
                        row is None
                        or batch is None
                        or row.aggregate_group_id != group.id
                        or row.leg_id != leg.id
                        or row.batch_id != demand.batch_id
                        or row.planned_quantity != planned
                        or row.applied_quantity < applied
                        or row.applied_quantity > planned
                        or batch.side_cycle_id != leg.cycle_id
                    ):
                        raise GroupAggregationConflict(
                            "frozen allocation state conflicts"
                        )
                    total += pending
                    rows.append((demand, row, batch))
                if total < quantity:
                    raise GroupAggregationConflict(
                        "frozen allocation quantity is insufficient for fill"
                    )

                def position() -> tuple[Decimal, Decimal | None]:
                    batches = list(
                        session.scalars(
                            select(VirtualBatch).where(
                                VirtualBatch.side_cycle_id == leg.cycle_id,
                                VirtualBatch.remaining_quantity > ZERO,
                            )
                        )
                    )
                    size = sum(
                        (item.remaining_quantity for item in batches), ZERO
                    )
                    if size == ZERO:
                        return ZERO, None
                    value = sum(
                        (
                            item.remaining_quantity * item.average_price
                            for item in batches
                        ),
                        ZERO,
                    )
                    return size, (value / size).quantize(
                        _PRICE_QUANTUM, rounding=ROUND_HALF_EVEN
                    )

                position_before, average_before = position()
                group_version_before = group.version
                leg_version_before = leg.version
                filled_before = leg.filled_quantity
                lock_version_before = lock.version
                consumed_before = lock.consumed_quantity
                allocation_fills = []
                batch_fills = []
                remaining_fill = quantity
                for demand, row, batch in rows:
                    pending = min(
                        row.planned_quantity - row.applied_quantity,
                        remaining_fill,
                    )
                    if pending <= ZERO:
                        continue
                    if batch.remaining_quantity < pending:
                        raise GroupAggregationConflict(
                            "frozen allocation state conflicts"
                        )
                    applied_before = row.applied_quantity
                    remaining_before = batch.remaining_quantity
                    row.applied_quantity += pending
                    batch.remaining_quantity -= pending
                    allocation_fills.append(
                        CommittedCrossSymbolAllocationFill(
                            allocation_id=row.id,
                            batch_id=batch.id,
                            applied_quantity_before=applied_before,
                            applied_quantity_after=row.applied_quantity,
                        )
                    )
                    batch_fills.append(
                        CommittedCrossSymbolBatchFill(
                            batch_id=batch.id,
                            cycle_id=batch.side_cycle_id,
                            sequence_no=batch.sequence_no,
                            remaining_quantity_before=remaining_before,
                            remaining_quantity_after=batch.remaining_quantity,
                            average_price=batch.average_price,
                        )
                    )
                    remaining_fill -= pending
                    if remaining_fill == ZERO:
                        break
                if remaining_fill != ZERO:
                    raise GroupAggregationConflict(
                        "frozen allocation quantity is insufficient for fill"
                    )
                leg.filled_quantity += quantity
                prior_value = (
                    ZERO
                    if leg.average_fill_price is None
                    else filled_before * leg.average_fill_price
                )
                leg.average_fill_price = (
                    (prior_value + quantity * price) / leg.filled_quantity
                ).quantize(_PRICE_QUANTUM, rounding=ROUND_HALF_EVEN)
                leg.status = (
                    "filled"
                    if leg.filled_quantity == leg.planned_quantity
                    else "partially_filled"
                )
                leg.version += 1
                group.status = "draining"
                group.version += 1
                lock.consumed_quantity += quantity
                lock.version += 1
                session.add(
                    CrossSymbolLegFill(
                        aggregate_group_id=group.id,
                        leg_id=leg.id,
                        source_namespace=source_namespace,
                        fill_id=fill_id,
                        quantity=quantity,
                        price=price,
                    )
                )
                session.flush()
                position_after, average_after = position()
                all_legs = list(
                    session.scalars(
                        select(CrossSymbolAggregateLeg).where(
                            CrossSymbolAggregateLeg.aggregate_group_id == group.id
                        )
                    )
                )
                terminal = len(all_legs) == 2 and all(
                    item.status == "filled"
                    and item.filled_quantity == item.planned_quantity
                    for item in all_legs
                )
                receipt = CommittedCrossSymbolLegFill(
                    aggregate_group_id=group.id,
                    frozen_group_version=expected_group_version,
                    candidate_namespace=source_namespace,
                    group_version_before=group_version_before,
                    group_version_after_fill=group_version_before + 1,
                    terminal=terminal,
                    leg_id=leg.id,
                    role=leg.role,
                    cycle_id=cycle.id,
                    cycle_version_before=cycle.version,
                    cycle_version_after=cycle.version,
                    leg_version_before=leg_version_before,
                    leg_version_after=leg.version,
                    planned_quantity=leg.planned_quantity,
                    filled_quantity_before=filled_before,
                    filled_quantity_after=leg.filled_quantity,
                    lock_id=lock.id,
                    lock_version_before=lock_version_before,
                    lock_version_after=lock.version,
                    lock_quantity=lock.quantity,
                    consumed_quantity_before=consumed_before,
                    consumed_quantity_after=lock.consumed_quantity,
                    position_size_before=position_before,
                    position_size_after=position_after,
                    position_average_price_before=average_before,
                    position_average_price_after=average_after,
                    allocation_fills=tuple(allocation_fills),
                    batch_fills=tuple(batch_fills),
                )
                if terminal:
                    locks = list(
                        session.scalars(
                            select(ExecutionQuantityLock).where(
                                ExecutionQuantityLock.aggregate_group_id == group.id
                            )
                        )
                    )
                    if len(locks) != 2 or any(
                        item.consumed_quantity != item.quantity for item in locks
                    ):
                        raise GroupAggregationConflict(
                            "aggregate quantity locks are inconsistent"
                        )
                    for item in locks:
                        item.status = "released"
                        item.version += 1
                    group.status = "completed"
                    group.version += 1
                if intent is not None and order is not None:
                    outcome_repository = ExecutionRepository(self._database)
                    outcome_repository._persist_market_engine_recovery_outcome_in_session(
                        session,
                        intent=intent,
                        order=order,
                        outcome_kind="fill",
                        terminal=(
                            order.status in {"filled", "canceled"}
                            and order.terminal_fill_quantity
                            == order.filled_quantity
                        ),
                    )
                session.flush()
            return receipt
        except IntegrityError as error:
            raise GroupAggregationConflict("prepared aggregate fill conflicts") from error

    def prepared_leg_fill_quantity(
        self, leg_id: int, *, source_namespace: str
    ) -> Decimal:
        """Return the durable cumulative quantity owned by one frozen Rust leg."""

        if (
            type(leg_id) is not int
            or leg_id < 1
            or not isinstance(source_namespace, str)
            or not 1 <= len(source_namespace) <= 80
            or not source_namespace.isascii()
        ):
            raise GroupAggregationValidationError(
                "prepared fill identity is invalid"
            )
        with self._database.session() as session:
            leg = self._leg(session, leg_id)
            return sum(
                session.scalars(
                    select(CrossSymbolLegFill.quantity).where(
                        CrossSymbolLegFill.leg_id == leg.id,
                        CrossSymbolLegFill.source_namespace
                        == source_namespace,
                    )
                ),
                ZERO,
            )

    def complete_group(self, group_id: int) -> CrossSymbolAggregateGroup:
        with self._database.immediate_session() as session:
            group = self._group(session, group_id)
            if group.status == "completed":
                return group
            legs = list(
                session.scalars(
                    select(CrossSymbolAggregateLeg).where(
                        CrossSymbolAggregateLeg.aggregate_group_id == group.id
                    )
                )
            )
            if len(legs) != 2 or any(
                leg.status != "filled" or leg.filled_quantity != leg.planned_quantity
                for leg in legs
            ):
                raise GroupAggregationConflict("both legs are not fully confirmed")
            locks = list(session.scalars(
                select(ExecutionQuantityLock).where(
                    ExecutionQuantityLock.aggregate_group_id == group.id,
                )
            ))
            if len(locks) != 2 or any(
                lock.consumed_quantity != lock.quantity for lock in locks
            ):
                raise GroupAggregationConflict("aggregate quantity locks are inconsistent")
            for lock in locks:
                lock.status = "released"
                lock.version += 1
            group.status = "completed"
            group.version += 1
            session.flush()
            return group

    def mark_leg_submission(
        self,
        leg_id: int,
        *,
        status: str,
        gate_order_id: str | None = None,
    ) -> CrossSymbolAggregateLeg:
        if status not in {"submitted", "unknown", "error"}:
            raise GroupAggregationValidationError("submission status is invalid")
        if gate_order_id is not None and (
            not isinstance(gate_order_id, str) or not 1 <= len(gate_order_id) <= 80
        ):
            raise GroupAggregationValidationError("Gate order id is invalid")
        with self._database.immediate_session() as session:
            leg = self._leg(session, leg_id)
            group = self._group(session, leg.aggregate_group_id)
            if group.status not in {"prepared", "submitting", "draining"}:
                raise GroupAggregationConflict("aggregate group is not dispatchable")
            leg.status = status
            if gate_order_id is not None:
                conflict = session.scalar(
                    select(CrossSymbolAggregateLeg.id)
                    .where(
                        CrossSymbolAggregateLeg.gate_order_id == gate_order_id,
                        CrossSymbolAggregateLeg.id != leg.id,
                    )
                    .limit(1)
                )
                if conflict is not None:
                    raise GroupAggregationConflict(
                        "Gate order identity was reused"
                    )
                leg.gate_order_id = gate_order_id
            leg.version += 1
            group.status = "submitting" if status == "submitted" else "draining"
            group.version += 1
            session.flush()
            return leg

    def prepare_leg_retry(
        self, leg_id: int, *, expected_version: int
    ) -> CrossSymbolAggregateLeg:
        """Open a new child attempt only after the prior IOC is proven terminal."""

        with self._database.immediate_session() as session:
            leg = self._leg(session, leg_id)
            group = self._group(session, leg.aggregate_group_id)
            if leg.version != expected_version:
                raise GroupAggregationConflict("aggregate leg version conflict")
            if leg.status not in {"submitted", "partially_filled", "canceled"}:
                raise GroupAggregationConflict("aggregate leg is not retryable")
            if leg.filled_quantity >= leg.planned_quantity:
                raise GroupAggregationConflict("aggregate leg has no remaining quantity")
            if group.status not in {"submitting", "draining"}:
                raise GroupAggregationConflict("aggregate group is not retryable")
            leg.status = "prepared"
            leg.gate_order_id = None
            leg.version += 1
            group.status = "draining"
            group.version += 1
            session.flush()
            return leg

    def group(self, group_id: int) -> CrossSymbolAggregateGroup:
        with self._database.session() as session:
            return self._group(session, group_id)

    def unresolved_groups(self) -> tuple[CrossSymbolAggregateGroup, ...]:
        with self._database.session() as session:
            return tuple(
                session.scalars(
                    select(CrossSymbolAggregateGroup)
                    .where(
                        CrossSymbolAggregateGroup.status.in_(
                            ("prepared", "submitting", "draining")
                        )
                    )
                    .order_by(CrossSymbolAggregateGroup.id.asc())
                )
            )

    def active_groups(
        self, strategy_group_id: int | None = None
    ) -> tuple[CrossSymbolAggregateGroup, ...]:
        with self._database.session() as session:
            query = select(CrossSymbolAggregateGroup).where(
                CrossSymbolAggregateGroup.status.in_(_ACTIVE_GROUP_STATUSES)
            )
            if strategy_group_id is not None:
                query = query.where(
                    CrossSymbolAggregateGroup.strategy_group_id
                    == strategy_group_id
                )
            return tuple(
                session.scalars(
                    query.order_by(CrossSymbolAggregateGroup.id.asc())
                )
            )

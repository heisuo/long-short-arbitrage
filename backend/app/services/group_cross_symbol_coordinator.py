"""Build and refresh cross-symbol tracking plans from one account market hub."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from decimal import Decimal
import secrets

from sqlalchemy import select

from app.core.database import Database
from app.domain.execution.group_aggregation import (
    AggregationMode,
    aggregation_mode,
    minimum_target_contract_is_safe,
    plan_cross_symbol_quantity,
    select_group_target,
    target_candidate_digest,
    target_candidate_material,
)
from app.domain.execution.price_depth import PriceDepthRule, current_price_depth
from app.domain.execution.types import (
    BatchQuote,
    Side,
    TargetCandidate,
    TargetSelection,
)
from app.models import (
    ContractCache,
    CrossSymbolAggregateGroup,
    ExecutionCycleRuntime,
    SideCycle,
    StrategyGroup,
    StrategyGroupReplenishmentRule,
    StrategyGroupSymbol,
    StrategyRun,
    StrategyConfig,
    VirtualBatch,
)
from app.services.group_aggregation_repository import (
    CrossSymbolTrackingPlan,
    GroupAggregationConflict,
    GroupAggregationRepository,
)
from app.services.live_market_hub import (
    ExecutableQuote,
    LiveMarketHub,
    MarketDataUnavailable,
)


ZERO = Decimal("0")
_ACTIVE_GROUP_STATES = ("tracking", "prepared", "submitting", "draining")


@dataclass(frozen=True, slots=True)
class _SideContext:
    symbol_id: int
    contract: str
    source_enabled: bool
    target_enabled: bool
    run_id: int
    cycle_id: int
    side: str
    batches: tuple[BatchQuote, ...]
    tail_batch_id: int
    tail_quantity: Decimal
    tail_price: Decimal
    reference_batch_id: int
    reference_version: int
    reference_quantity: Decimal
    reference_price: Decimal
    multiplier: Decimal
    size_step: Decimal
    last_fill_price: Decimal | None
    next_layer: int
    max_layers: int
    depth_rules: tuple[PriceDepthRule, ...]

    @property
    def active_layers(self) -> int:
        return len(self.batches)


class GroupCrossSymbolCoordinator:
    """Select the group loss target and own tracking-plan retarget semantics."""

    def __init__(
        self,
        *,
        database: Database,
        repository: GroupAggregationRepository,
        market_hub: LiveMarketHub,
        strategy_group_id: int,
        selection_index_factory: Callable[[int], int] | None = None,
    ) -> None:
        if not isinstance(database, Database) or not isinstance(
            repository, GroupAggregationRepository
        ):
            raise ValueError("cross-symbol coordinator persistence is invalid")
        if not isinstance(market_hub, LiveMarketHub):
            raise ValueError("cross-symbol coordinator market hub is invalid")
        if type(strategy_group_id) is not int or strategy_group_id < 1:
            raise ValueError("cross-symbol coordinator group is invalid")
        self._database = database
        self._repository = repository
        self._hub = market_hub
        self._group_id = strategy_group_id
        self._selection_index_factory = selection_index_factory or secrets.randbelow
        if not callable(self._selection_index_factory):
            raise ValueError("selection index factory is invalid")
        self._price_boundaries: dict[
            str, tuple[tuple[str, Decimal], ...]
        ] = {}
        self._boundary_close_prices: dict[tuple[str, str], Decimal] = {}

    @staticmethod
    def _close_price(context: _SideContext, quote) -> Decimal:
        return quote.bid if context.side == "long" else quote.ask

    def _contexts(self) -> tuple[StrategyGroup, tuple[_SideContext, ...]]:
        contexts: list[_SideContext] = []
        with self._database.session() as session:
            group = session.get(StrategyGroup, self._group_id)
            if group is None:
                raise GroupAggregationConflict("strategy group was not found")
            symbols = list(
                session.scalars(
                    select(StrategyGroupSymbol)
                    .where(
                        StrategyGroupSymbol.group_id == group.id,
                        StrategyGroupSymbol.lifecycle_state.in_(
                            (
                                "start_requested",
                                "running",
                                "exit_only_requested",
                                "exit_only",
                            )
                        ),
                    )
                    .order_by(StrategyGroupSymbol.id)
                ).all()
            )
            depth_rules = tuple(
                PriceDepthRule(
                    layer_no=item.layer_no,
                    gap_rate=item.price_gap_rate,
                )
                for item in session.scalars(
                    select(StrategyGroupReplenishmentRule)
                    .where(StrategyGroupReplenishmentRule.group_id == group.id)
                    .order_by(StrategyGroupReplenishmentRule.layer_no)
                )
            )
            for symbol in symbols:
                run = session.scalar(
                    select(StrategyRun)
                    .where(
                        StrategyRun.strategy_id == symbol.strategy_id,
                        StrategyRun.status == "running",
                        StrategyRun.desired_state == "running",
                    )
                    .order_by(StrategyRun.id.desc())
                    .limit(1)
                )
                rule = session.scalar(
                    select(ContractCache)
                    .where(
                        ContractCache.environment == "live",
                        ContractCache.settle == "usdt",
                        ContractCache.symbol == symbol.contract,
                    )
                    .order_by(ContractCache.synced_at.desc())
                    .limit(1)
                )
                strategy = session.get(StrategyConfig, symbol.strategy_id)
                if (
                    run is None
                    or rule is None
                    or rule.status != "trading"
                    or strategy is None
                ):
                    continue
                cycles = list(
                    session.scalars(
                        select(SideCycle)
                        .where(
                            SideCycle.run_id == run.id,
                            SideCycle.status == "running",
                        )
                        .order_by(SideCycle.id)
                    ).all()
                )
                for cycle in cycles:
                    batches = list(
                        session.scalars(
                            select(VirtualBatch)
                            .where(
                                VirtualBatch.side_cycle_id == cycle.id,
                                VirtualBatch.remaining_quantity > ZERO,
                            )
                            .order_by(
                                VirtualBatch.sequence_no.asc(),
                                VirtualBatch.id.asc(),
                            )
                        ).all()
                    )
                    runtime = session.scalar(
                        select(ExecutionCycleRuntime).where(
                            ExecutionCycleRuntime.side_cycle_id == cycle.id
                        )
                    )
                    if (
                        not batches
                        or len(batches) > 31
                        or runtime is None
                        or runtime.rolling_base_batch_id is None
                        or runtime.rolling_base_reference_quantity is None
                        or runtime.rolling_base_reference_average_price is None
                    ):
                        continue
                    tail = batches[-1]
                    contexts.append(
                        _SideContext(
                            symbol_id=symbol.id,
                            contract=symbol.contract,
                            source_enabled=symbol.source_enabled,
                            target_enabled=symbol.target_enabled,
                            run_id=run.id,
                            cycle_id=cycle.id,
                            side=cycle.side,
                            batches=tuple(
                                BatchQuote(
                                    batch_id=item.id,
                                    remaining_quantity=item.remaining_quantity,
                                    average_price=item.average_price,
                                )
                                for item in batches
                            ),
                            tail_batch_id=tail.id,
                            tail_quantity=tail.remaining_quantity,
                            tail_price=tail.average_price,
                            reference_batch_id=runtime.rolling_base_batch_id,
                            reference_version=runtime.rolling_base_reference_version,
                            reference_quantity=runtime.rolling_base_reference_quantity,
                            reference_price=runtime.rolling_base_reference_average_price,
                            multiplier=rule.quanto_multiplier,
                            size_step=rule.order_size_step,
                            last_fill_price=cycle.last_fill_price,
                            next_layer=cycle.next_layer,
                            max_layers=strategy.max_layers,
                            depth_rules=depth_rules,
                        )
                    )
            session.expunge(group)
        return group, tuple(contexts)

    def _selection(
        self,
        contexts: tuple[_SideContext, ...],
        quotes: Mapping[str, ExecutableQuote],
    ) -> tuple[_SideContext, int, str, int] | None:
        if not any(item.target_enabled for item in contexts):
            return None
        candidates: list[tuple[_SideContext, TargetCandidate]] = []
        for context in contexts:
            if not context.target_enabled:
                continue
            quote = quotes[context.contract]
            losses = current_price_depth(
                side=Side(context.side),
                close_price=self._close_price(context, quote),
                batches=context.batches,
                last_fill_price=context.last_fill_price,
                next_layer=context.next_layer,
                rules=context.depth_rules,
                max_layers=context.max_layers,
            )
            candidates.append(
                (
                    context,
                    TargetCandidate(
                        symbol=context.contract,
                        side=Side(context.side),
                        loss_layers=losses,
                        active_layers=context.active_layers,
                    ),
                )
            )
        prior_row = self._repository.target_selection(self._group_id)
        if prior_row is not None and prior_row.candidate_material is None:
            eligible = tuple(
                candidate
                for _context, candidate in candidates
                if candidate.loss_layers > 0
            )
            maximum = max(
                (candidate.loss_layers for candidate in eligible), default=0
            )
            tied = tuple(
                candidate
                for candidate in eligible
                if candidate.loss_layers == maximum
            )
            selected_identity = (
                prior_row.selected_contract,
                Side(prior_row.selected_side),
            )
            repair_candidates = (
                tied
                if tied
                and target_candidate_digest(tied) == prior_row.candidate_digest
                and any(
                    (candidate.symbol, candidate.side) == selected_identity
                    for candidate in tied
                )
                else (
                    TargetCandidate(
                        symbol=prior_row.selected_contract,
                        side=Side(prior_row.selected_side),
                        loss_layers=1,
                        active_layers=1,
                    ),
                )
            )
            material = target_candidate_material(repair_candidates)
            seed = next(
                index
                for index, candidate in enumerate(
                    sorted(
                        repair_candidates,
                        key=lambda item: (item.symbol, item.side.value),
                    )
                )
                if (candidate.symbol, candidate.side) == selected_identity
            )
            prior_row = self._repository.publish_candidate_snapshot(
                strategy_group_id=self._group_id,
                selected_symbol_id=prior_row.selected_symbol_id,
                selected_contract=prior_row.selected_contract,
                selected_side=prior_row.selected_side,
                max_loss_layers=prior_row.max_loss_layers,
                target_active_layers=prior_row.target_active_layers,
                candidate_digest=target_candidate_digest(repair_candidates),
                selection_seed=seed,
                candidate_material=material,
                target_reference_version=prior_row.target_reference_version,
                expected_version=prior_row.version,
            )
        prior = (
            None
            if prior_row is None
            else TargetSelection(
                symbol=prior_row.selected_contract,
                side=Side(prior_row.selected_side),
                loss_layers=prior_row.max_loss_layers,
                candidate_digest=prior_row.candidate_digest,
                selection_seed=prior_row.selection_seed,
                candidate_material=prior_row.candidate_material,
            )
        )
        selected = select_group_target(
            tuple(candidate for _context, candidate in candidates),
            prior=prior,
            choose_index=self._selection_index_factory,
        )
        if selected is None:
            return None
        context, candidate = next(
            item
            for item in candidates
            if (item[1].symbol, item[1].side) == (selected.symbol, selected.side)
        )
        unchanged = (
            prior_row is not None
            and prior_row.selected_symbol_id == context.symbol_id
            and prior_row.selected_side == context.side
            and prior_row.max_loss_layers == candidate.loss_layers
            and prior_row.target_active_layers == candidate.active_layers
            and prior_row.candidate_digest == selected.candidate_digest
            and prior_row.selection_seed == selected.selection_seed
            and prior_row.candidate_material == selected.candidate_material
            and prior_row.target_reference_version == context.reference_version
        )
        prior_version = None if prior_row is None else prior_row.version
        selection_version = None if prior_row is None else prior_row.version
        if not unchanged:
            assert selected.candidate_material is not None
            persisted = self._repository.publish_candidate_snapshot(
                strategy_group_id=self._group_id,
                selected_symbol_id=context.symbol_id,
                selected_contract=context.contract,
                selected_side=context.side,
                max_loss_layers=candidate.loss_layers,
                target_active_layers=candidate.active_layers,
                candidate_digest=selected.candidate_digest,
                selection_seed=selected.selection_seed,
                candidate_material=selected.candidate_material,
                target_reference_version=context.reference_version,
                expected_version=prior_version,
            )
            selection_version = persisted.version
        assert selection_version is not None
        return (
            context,
            candidate.loss_layers,
            selected.candidate_digest,
            selection_version,
        )

    @staticmethod
    def _same_plan(group: CrossSymbolAggregateGroup, plan: CrossSymbolTrackingPlan) -> bool:
        return all(
            getattr(group, field) == getattr(plan, field)
            for field in (
                "strategy_group_id",
                "owner_symbol_id",
                "source_run_id",
                "source_cycle_id",
                "source_batch_id",
                "source_contract",
                "source_side",
                "source_quantity",
                "source_entry_price",
                "source_contract_multiplier",
                "target_symbol_id",
                "target_cycle_id",
                "target_contract",
                "target_side",
                "target_loss_layers",
                "target_active_layers",
                "target_reference_version",
                "target_reference_quantity",
                "target_reference_price",
                "target_contract_multiplier",
                "config_version",
                "selection_version",
                "selection_share",
                "raw_target_quantity",
                "target_quantity",
            )
        )

    def refresh(self) -> tuple[CrossSymbolAggregateGroup, ...]:
        """Refresh target choice and source plans without reserving target quantity."""

        group, contexts = self._contexts()
        boundaries: dict[str, set[tuple[str, Decimal]]] = {}
        for context in contexts:
            if not context.target_enabled:
                continue
            rows = boundaries.setdefault(context.contract, set())
            rows.update(
                (context.side, batch.average_price)
                for batch in context.batches
                if batch.remaining_quantity > ZERO
            )
        self._price_boundaries = {
            contract: tuple(sorted(rows, key=lambda item: (item[0], item[1])))
            for contract, rows in boundaries.items()
        }
        active = {
            item.source_batch_id: item
            for item in self._repository.active_groups(self._group_id)
        }
        if group.cross_symbol_aggregate_enabled:
            try:
                relevant_contracts = frozenset(
                    item.contract
                    for item in contexts
                    if item.source_enabled or item.target_enabled
                )
                if relevant_contracts:
                    self._hub.assert_fresh(relevant_contracts)
                quotes: dict[str, ExecutableQuote] = {}
                for contract in relevant_contracts:
                    quote = self._hub.quote(contract)
                    if quote is None:
                        raise MarketDataUnavailable(
                            f"market quote is incomplete for {contract}"
                        )
                    quotes[contract] = quote
                self._boundary_close_prices = {
                    (context.contract, context.side): self._close_price(
                        context, quotes[context.contract]
                    )
                    for context in contexts
                    if context.target_enabled
                    and context.contract in quotes
                }
                selected = self._selection(contexts, quotes)
            except MarketDataUnavailable:
                return tuple(active.values())
        else:
            self._boundary_close_prices = {}
            selected = None
        desired_batches: set[int] = set()
        if selected is not None:
            target, target_losses, _digest, selection_version = selected
            target_quote = quotes[target.contract]
            target_close_price = self._close_price(target, target_quote)
            for source in contexts:
                if (
                    not source.source_enabled
                    or source.tail_batch_id == target.reference_batch_id
                ):
                    continue
                if (
                    aggregation_mode(
                        source.contract,
                        Side(source.side),
                        target.contract,
                        Side(target.side),
                    )
                    is not AggregationMode.CROSS_CONTRACT
                ):
                    continue
                quote = quotes[source.contract]
                if not minimum_target_contract_is_safe(
                    source_notional_usdt=(
                        source.tail_quantity
                        * source.multiplier
                        * source.tail_price
                    ),
                    target_contract_multiplier=target.multiplier,
                    target_close_price=target_close_price,
                ):
                    continue
                close_price = self._close_price(source, quote)
                direction = Decimal("1") if source.side == "long" else Decimal("-1")
                if (
                    source.active_layers == 1
                    and source.tail_batch_id == source.reference_batch_id
                    and source.tail_quantity < source.reference_quantity
                    and direction * (close_price - source.reference_price) > ZERO
                ):
                    # A sole partial base past its frozen reference exits its real
                    # remainder alone. The cleanup below also releases tracking.
                    continue
                source_pnl = (
                    direction
                    * source.tail_quantity
                    * source.multiplier
                    * (close_price - source.tail_price)
                )
                current = active.get(source.tail_batch_id)
                if source_pnl <= ZERO and current is None:
                    continue
                target_plan = plan_cross_symbol_quantity(
                    source_quantity=source.tail_quantity,
                    source_contract_multiplier=source.multiplier,
                    source_entry_price=source.tail_price,
                    target_contract_multiplier=target.multiplier,
                    target_reference_price=target.reference_price,
                    target_loss_layers=target_losses,
                    size_step=target.size_step,
                )
                desired_batches.add(source.tail_batch_id)
                plan = CrossSymbolTrackingPlan(
                    strategy_group_id=self._group_id,
                    owner_symbol_id=source.symbol_id,
                    source_run_id=source.run_id,
                    source_cycle_id=source.cycle_id,
                    source_batch_id=source.tail_batch_id,
                    source_contract=source.contract,
                    source_side=source.side,
                    source_quantity=source.tail_quantity,
                    source_entry_price=source.tail_price,
                    source_contract_multiplier=source.multiplier,
                    target_symbol_id=target.symbol_id,
                    target_cycle_id=target.cycle_id,
                    target_contract=target.contract,
                    target_side=target.side,
                    target_loss_layers=target_losses,
                    target_active_layers=target.active_layers,
                    target_reference_version=target.reference_version,
                    target_reference_quantity=target.reference_quantity,
                    target_reference_price=target.reference_price,
                    target_contract_multiplier=target.multiplier,
                    selection_share=target_plan.selection_share,
                    raw_target_quantity=target_plan.raw_target_quantity,
                    target_quantity=target_plan.target_quantity,
                    config_version=group.config_version,
                    selection_version=selection_version,
                )
                if current is not None and current.status != "tracking":
                    continue
                if current is not None and self._same_plan(current, plan):
                    continue
                self._repository.upsert_tracking_group(
                    plan,
                    expected_version=None if current is None else current.version,
                    reset_reference_version=target.reference_version,
                )
        for batch_id, current in active.items():
            if current.status == "tracking" and batch_id not in desired_batches:
                self._repository.cancel_tracking_group(
                    current.id, expected_version=current.version
                )
        return tuple(
            item
            for item in self._repository.active_groups(self._group_id)
        )

    def active_source_batch_ids(self) -> frozenset[int]:
        return frozenset(
            item.source_batch_id
            for item in self._repository.active_groups(self._group_id)
            if item.status in _ACTIVE_GROUP_STATES
        )

    def price_boundaries(self) -> dict[str, tuple[tuple[str, Decimal], ...]]:
        return dict(self._price_boundaries)

    def boundary_close_prices(self) -> dict[tuple[str, str], Decimal]:
        return dict(self._boundary_close_prices)

    def locked_cycle_sides(self, run_id: int) -> frozenset[str]:
        return self._repository.locked_cycle_sides(run_id)


__all__ = ["GroupCrossSymbolCoordinator"]

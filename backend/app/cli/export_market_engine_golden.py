"""Export deterministic production-domain vectors for the Rust market engine."""

from __future__ import annotations

import argparse
import json
from collections.abc import Callable, Sequence
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from app.domain.execution.ledger import (
    allocate_exit,
    effective_aggregate_tail_layer,
    plan_rounded_aggregate_exit,
    select_aggregate_slice,
)
from app.domain.execution.group_aggregation import (
    aggregation_mode,
    combined_profit_rate,
    floating_loss_layer_count,
    plan_cross_symbol_quantity,
    select_group_target,
    target_candidate_digest,
)
from app.domain.execution.pricing import (
    contracts_for_margin,
    floor_to_step,
    round_half_up_to_step,
    round_trigger_price,
)
from app.domain.execution.price_depth import PriceDepthRule, current_price_depth
from app.domain.execution.replenishment import advance_replenishment
from app.domain.execution.take_profit import (
    DEFAULT_TIERS,
    advance_take_profit,
    should_take_profit_from_prices,
)
from app.domain.execution.types import (
    BatchQuote,
    PnlLeg,
    ReplenishmentTracker,
    Side,
    TakeProfitTracker,
    TargetCandidate,
    TargetSelection,
    VirtualBatchView,
)
from app.services.cross_symbol_executor import CrossSymbolExecutor
from app.services.live_market_hub import ExecutableQuote
from app.services.local_trigger_engine import (
    LocalTriggerEngine,
    LocalTriggerState,
    MarketSignal,
)


NOW = datetime(2026, 8, 28, tzinfo=timezone.utc)
ZERO = Decimal("0")


def _decimal(value: Decimal) -> str:
    """Render the fixed-18 IPC representation without changing the calculation."""
    if not isinstance(value, Decimal) or not value.is_finite():
        raise TypeError("golden output must be a finite Decimal")
    if value.as_tuple().exponent < -18:
        raise ValueError("golden output exceeds the Rust fixed-18 boundary")
    return format(value, ".18f")


def _source_decimal(value: Decimal) -> str:
    """Render the exact Decimal returned by the production Python function."""
    if not isinstance(value, Decimal) or not value.is_finite():
        raise TypeError("golden source output must be a finite Decimal")
    return format(value, "f")


def _side(value: str) -> Side:
    return Side(value)


def _tracker(value: dict[str, Any] | None) -> ReplenishmentTracker:
    if value is None:
        return ReplenishmentTracker()
    return ReplenishmentTracker(
        armed=value["armed"],
        extremum_price=(
            None if value["extremum_price"] is None else Decimal(value["extremum_price"])
        ),
        target_price=(
            None if value["target_price"] is None else Decimal(value["target_price"])
        ),
    )


def _replenishment_result(value: ReplenishmentTracker) -> dict[str, Any]:
    return {
        "armed": value.armed,
        "extremum_price": (
            None if value.extremum_price is None else _decimal(value.extremum_price)
        ),
        "target_price": (
            None if value.target_price is None else _decimal(value.target_price)
        ),
    }


def _run_replenishment(value: dict[str, Any]) -> dict[str, Any]:
    result = advance_replenishment(
        _side(value["side"]),
        Decimal(value["last_fill_price"]),
        Decimal(value["gap_rate"]),
        Decimal(value["callback_rate"]),
        Decimal(value["current_price"]),
        _tracker(value.get("previous")),
    )
    return _replenishment_result(result)


def _signal(value: dict[str, Any]) -> MarketSignal:
    return MarketSignal(
        purpose=value["purpose"],
        side=_side(value["side"]),
        quantity=Decimal(value["quantity"]),
        reduce_only=value["reduce_only"],
        layer_no=value["layer_no"],
    )


def _trigger_state(value: dict[str, Any]) -> LocalTriggerState:
    return LocalTriggerState(
        trigger_price=Decimal(value["trigger_price"]),
        trigger_rule=value["trigger_rule"],
        signal=_signal(value["signal"]),
        waiting_for_recross=value.get("waiting_for_recross", False),
        recross_ready=value.get("recross_ready", False),
        triggered=value.get("triggered", False),
    )


def _quote(value: dict[str, Any], sequence: int) -> ExecutableQuote:
    return ExecutableQuote(
        contract="SOXL_USDT",
        last=Decimal(value["last"]),
        bid=Decimal(value["bid"]),
        ask=Decimal(value["ask"]),
        exchange_at=NOW,
        received_at=NOW,
        sequence=sequence,
    )


def _run_local_trigger(value: dict[str, Any]) -> dict[str, Any]:
    engine = LocalTriggerEngine(
        max_reconnect_overshoot=Decimal(value.get("max_reconnect_overshoot", "0.01")),
        max_execution_slippage=Decimal(value.get("max_execution_slippage", "0.01")),
    )
    state = _trigger_state(value["state"])
    fired_steps: list[int] = []
    for index, action in enumerate(value["actions"]):
        quote = _quote(action["quote"], index + 1)
        decision = (
            engine.restore(state, quote)
            if action["method"] == "restore"
            else engine.advance(state, quote)
        )
        state = decision.state
        if decision.market_signal is not None:
            fired_steps.append(index)
    return {
        "waiting_for_recross": state.waiting_for_recross,
        "recross_ready": state.recross_ready,
        "triggered": state.triggered,
        "fired_steps": fired_steps,
    }


def _take_profit_result(value: TakeProfitTracker) -> dict[str, Any]:
    return {
        "active_tier": value.active_tier,
        "peak_rate": _decimal(value.peak_rate),
        "trigger_rate": (
            None if value.trigger_rate is None else _decimal(value.trigger_rate)
        ),
        "rules_key": value.rules_key,
    }


def _run_take_profit_advance(value: dict[str, Any]) -> list[dict[str, Any]]:
    tiers = _take_profit_tiers(value)
    state: TakeProfitTracker | None = None
    results: list[dict[str, Any]] = []
    for rate in value["rates"]:
        state = advance_take_profit(state, Decimal(rate), tiers=tiers)
        results.append(_take_profit_result(state))
    return results


def _take_profit_tiers(value: dict[str, Any]) -> tuple[tuple[int, Decimal, Decimal], ...]:
    configured = value.get("tiers")
    if configured is None:
        return DEFAULT_TIERS
    return tuple(
        (
            item["tier_no"],
            Decimal(item["activation_profit_rate"]),
            Decimal(item["peak_drawdown_rate"]),
        )
        for item in configured
    )


def _run_take_profit_price_check(value: dict[str, Any]) -> dict[str, Any]:
    tiers = _take_profit_tiers(value)
    state = advance_take_profit(None, Decimal(value["peak_rate"]), tiers=tiers)
    triggered = should_take_profit_from_prices(
        _side(value["side"]),
        Decimal(value["average_price"]),
        Decimal(value["current_price"]),
        state,
        tiers=tiers,
    )
    return {"tracker": _take_profit_result(state), "triggered": triggered}


def _run_take_profit_rule_mismatch(value: dict[str, Any]) -> dict[str, Any]:
    previous = advance_take_profit(None, Decimal(value["initial_rate"]))
    result = advance_take_profit(
        previous,
        Decimal(value["current_rate"]),
        tiers=_take_profit_tiers(value),
    )
    return _take_profit_result(result)


def _batch(value: dict[str, Any]) -> VirtualBatchView:
    return VirtualBatchView(
        id=value["id"],
        sequence_no=value["sequence_no"],
        original_quantity=Decimal(value["original_quantity"]),
        remaining_quantity=Decimal(value["remaining_quantity"]),
        average_price=Decimal(value["average_price"]),
    )


def _batches(value: dict[str, Any]) -> tuple[VirtualBatchView, ...]:
    return tuple(_batch(item) for item in value["batches"])


def _batch_result(value: VirtualBatchView) -> dict[str, Any]:
    return {
        "id": value.id,
        "sequence_no": value.sequence_no,
        "original_quantity": _decimal(value.original_quantity),
        "remaining_quantity": _decimal(value.remaining_quantity),
        "average_price": _decimal(value.average_price),
    }


def _slice_result(
    value: Any, *, decimal: Callable[[Decimal], str] = _decimal
) -> dict[str, Any]:
    return {
        "base_batch_id": value.base_batch_id,
        "tail_batch_id": value.tail_batch_id,
        "base_quantity": decimal(value.base_quantity),
        "tail_quantity": decimal(value.tail_quantity),
        "quantity": decimal(value.quantity),
        "average_price": decimal(value.average_price),
        "selection_share": decimal(value.selection_share),
    }


def _run_ledger_tail_layer(value: dict[str, Any]) -> int:
    return effective_aggregate_tail_layer(_batches(value))


def _run_ledger_select(value: dict[str, Any]) -> dict[str, Any]:
    return _slice_result(
        select_aggregate_slice(_batches(value), Decimal(value["share"]))
    )


def _run_ledger_select_nonrepresentable(value: dict[str, Any]) -> dict[str, Any]:
    selected = select_aggregate_slice(_batches(value), Decimal(value["share"]))
    return _slice_result(selected, decimal=_source_decimal)


def _run_ledger_allocate(value: dict[str, Any]) -> dict[str, Any]:
    batches = _batches(value)
    aggregate = select_aggregate_slice(batches, Decimal(value["share"]))
    updated, allocations = allocate_exit(
        batches, aggregate, Decimal(value["filled_quantity"])
    )
    return {
        "aggregate": _slice_result(aggregate),
        "updated_batches": [_batch_result(item) for item in updated],
        "allocations": [
            {"batch_id": batch_id, "quantity": _decimal(quantity)}
            for batch_id, quantity in allocations
        ],
    }


def _pricing_contracts(value: dict[str, Any]) -> str:
    result = contracts_for_margin(
        Decimal(value["margin"]),
        Decimal(value["leverage"]),
        Decimal(value["price"]),
        Decimal(value["quanto_multiplier"]),
        Decimal(value["size_step"]),
        Decimal(value["size_min"]),
        None if value["size_max"] is None else Decimal(value["size_max"]),
    )
    return _decimal(result)


def _pricing_floor(value: dict[str, Any]) -> str:
    return _decimal(floor_to_step(Decimal(value["value"]), Decimal(value["step"])))


def _pricing_half_up(value: dict[str, Any]) -> str:
    return _decimal(
        round_half_up_to_step(Decimal(value["value"]), Decimal(value["step"]))
    )


def _pricing_trigger(value: dict[str, Any]) -> str:
    return _decimal(
        round_trigger_price(
            Decimal(value["price"]), Decimal(value["tick"]), rule=value["rule"]
        )
    )


def _target_candidate(value: dict[str, Any]) -> TargetCandidate:
    return TargetCandidate(
        symbol=value["symbol"],
        side=_side(value["side"]),
        loss_layers=value["loss_layers"],
        active_layers=value["active_layers"],
    )


def _target_selection(value: dict[str, Any] | None) -> TargetSelection | None:
    if value is None:
        return None
    return TargetSelection(
        symbol=value["symbol"],
        side=_side(value["side"]),
        loss_layers=value["loss_layers"],
        candidate_digest=value["candidate_digest"],
        selection_seed=value["selection_seed"],
    )


def _selection_result(value: TargetSelection | None) -> dict[str, Any] | None:
    if value is None:
        return None
    return {
        "symbol": value.symbol,
        "side": value.side.value,
        "loss_layers": value.loss_layers,
        "candidate_digest": value.candidate_digest,
        "selection_seed": value.selection_seed,
    }


def _run_cross_symbol_select(value: dict[str, Any]) -> dict[str, Any] | None:
    seed = value["selection_seed"]
    candidates = tuple(_target_candidate(item) for item in value["candidates"])

    selected = select_group_target(
        candidates,
        prior=_target_selection(value.get("prior")),
        choose_index=lambda _length: seed,
    )
    return _selection_result(selected)


def _run_cross_symbol_floating_layers(value: dict[str, Any]) -> int:
    batches = tuple(
        BatchQuote(
            batch_id=item["id"],
            remaining_quantity=Decimal(item["remaining_quantity"]),
            average_price=Decimal(item["average_price"]),
        )
        for item in value["batches"]
    )
    return floating_loss_layer_count(
        batches,
        side=_side(value["side"]),
        close_price=Decimal(value["close_price"]),
    )


def _run_cross_symbol_price_depth(value: dict[str, Any]) -> int:
    batches = tuple(
        BatchQuote(
            batch_id=item["id"],
            remaining_quantity=Decimal(item["remaining_quantity"]),
            average_price=Decimal(item["average_price"]),
        )
        for item in value["batches"]
    )
    return current_price_depth(
        side=_side(value["side"]),
        close_price=Decimal(value["close_price"]),
        batches=batches,
        last_fill_price=(
            None
            if value["last_fill_price"] is None
            else Decimal(value["last_fill_price"])
        ),
        next_layer=value["next_layer"],
        rules=tuple(
            PriceDepthRule(
                layer_no=item["layer_no"],
                gap_rate=Decimal(item["gap_rate"]),
            )
            for item in value["rules"]
        ),
        max_layers=value["max_layers"],
    )


def _run_cross_symbol_plan(value: dict[str, Any]) -> dict[str, Any]:
    source_close_price = CrossSymbolExecutor._close_price(
        value["source_side"],
        SimpleNamespace(
            bid=Decimal(value["source_bid"]),
            ask=Decimal(value["source_ask"]),
        ),
    )
    target_close_price = CrossSymbolExecutor._close_price(
        value["target_side"],
        SimpleNamespace(
            bid=Decimal(value["target_bid"]),
            ask=Decimal(value["target_ask"]),
        ),
    )
    real_target_layer = _run_cross_symbol_floating_layers(
        {
            "side": value["target_side"],
            "close_price": str(target_close_price),
            "batches": value["target_batches"],
        }
    )
    plan = plan_cross_symbol_quantity(
        source_quantity=Decimal(value["source_quantity"]),
        source_contract_multiplier=Decimal(value["source_contract_multiplier"]),
        source_entry_price=Decimal(value["source_tail_fill_price"]),
        target_contract_multiplier=Decimal(value["target_contract_multiplier"]),
        target_reference_price=Decimal(value["target_reference_price"]),
        target_loss_layers=real_target_layer,
        size_step=Decimal(value["target_size_step"]),
    )
    metrics = combined_profit_rate(
        source=PnlLeg(
            side=_side(value["source_side"]),
            quantity=Decimal(value["source_quantity"]),
            contract_multiplier=Decimal(value["source_contract_multiplier"]),
            entry_price=Decimal(value["source_tail_fill_price"]),
            close_price=source_close_price,
        ),
        target=PnlLeg(
            side=_side(value["target_side"]),
            quantity=plan.target_quantity,
            contract_multiplier=Decimal(value["target_contract_multiplier"]),
            entry_price=Decimal(value["target_reference_price"]),
            close_price=target_close_price,
        ),
    )
    return {
        "source_pnl_usdt": _decimal(metrics.source_pnl_usdt),
        "target_pnl_usdt": _decimal(metrics.target_pnl_usdt),
        "combined_pnl_usdt": _decimal(metrics.combined_pnl_usdt),
        "source_notional_usdt": _decimal(metrics.source_notional_usdt),
        "rate": _decimal(metrics.rate),
        "real_target_layer": real_target_layer,
        "selection_share": _decimal(plan.selection_share),
        "raw_target_quantity": _decimal(plan.raw_target_quantity),
        "target_quantity": _decimal(plan.target_quantity),
        "selection_seed": value["selection_seed"],
        "candidate_digest": value["candidate_digest"],
    }


def _run_cross_symbol_allocation(value: dict[str, Any]) -> dict[str, Any]:
    cross_plan = plan_cross_symbol_quantity(
        source_quantity=Decimal(value["source_quantity"]),
        source_contract_multiplier=Decimal(value["source_contract_multiplier"]),
        source_entry_price=Decimal(value["source_tail_fill_price"]),
        target_contract_multiplier=Decimal(value["target_contract_multiplier"]),
        target_reference_price=Decimal(value["target_reference_price"]),
        target_loss_layers=value["real_target_layer"],
        size_step=Decimal(value["target_size_step"]),
    )
    allocation = plan_rounded_aggregate_exit(
        _batches({"batches": value["target_batches"]}),
        tail_layer=value["real_target_layer"],
        rolling_base_batch_id=value["rolling_base_batch_id"],
        base_reference_quantity=Decimal(value["virtual_base_reference_quantity"]),
        size_step=Decimal(value["target_size_step"]),
    )
    if allocation.planned_base_quantity != cross_plan.target_quantity:
        raise ValueError("allocation fixture does not match the cross-symbol quantity")
    return {
        "virtual_base_batch_id": allocation.rolling_base_batch_id,
        "planned_target_quantity": _decimal(cross_plan.target_quantity),
        "actual_target_quantity": _decimal(allocation.actual_base_quantity),
        "allocations": [
            {"batch_id": batch_id, "quantity": _decimal(quantity)}
            for batch_id, quantity in allocation.base_allocations
        ],
    }


def _run_cross_symbol_mode(value: dict[str, Any]) -> dict[str, Any]:
    selected = _run_cross_symbol_select(value)
    if selected is None:
        return {"mode": "ordinary", "selection": None}
    return {
        "mode": aggregation_mode(
            value["source_contract"],
            _side(value["source_side"]),
            selected["symbol"],
            _side(selected["side"]),
        ).value,
        "selection": selected,
    }


RUNNERS: dict[str, Callable[[dict[str, Any]], Any]] = {
    "pricing_contracts": _pricing_contracts,
    "pricing_floor": _pricing_floor,
    "pricing_half_up": _pricing_half_up,
    "pricing_trigger": _pricing_trigger,
    "replenishment_advance": _run_replenishment,
    "local_trigger_sequence": _run_local_trigger,
    "take_profit_advance": _run_take_profit_advance,
    "take_profit_price_check": _run_take_profit_price_check,
    "take_profit_rule_mismatch": _run_take_profit_rule_mismatch,
    "ledger_tail_layer": _run_ledger_tail_layer,
    "ledger_select": _run_ledger_select,
    "ledger_select_nonrepresentable": _run_ledger_select_nonrepresentable,
    "ledger_allocate": _run_ledger_allocate,
    "cross_symbol_select": _run_cross_symbol_select,
    "cross_symbol_floating_layers": _run_cross_symbol_floating_layers,
    "cross_symbol_price_depth": _run_cross_symbol_price_depth,
    "cross_symbol_plan": _run_cross_symbol_plan,
    "cross_symbol_allocation": _run_cross_symbol_allocation,
    "cross_symbol_mode": _run_cross_symbol_mode,
}


def _batch_input(
    batch_id: int,
    sequence_no: int,
    original: str,
    remaining: str,
    price: str,
) -> dict[str, Any]:
    return {
        "id": batch_id,
        "sequence_no": sequence_no,
        "original_quantity": original,
        "remaining_quantity": remaining,
        "average_price": price,
    }


def _signal_input(purpose: str, side: str, *, reduce_only: bool) -> dict[str, Any]:
    return {
        "purpose": purpose,
        "side": side,
        "quantity": "2",
        "reduce_only": reduce_only,
        "layer_no": 2,
    }


def _case_definitions() -> list[tuple[str, str, str, dict[str, Any]]]:
    max_value = "999999999999999999.999999999999999999"
    contracts = {
        "margin": "2.5",
        "leverage": "20",
        "price": "12.34",
        "quanto_multiplier": "0.01",
        "size_step": "1",
        "size_min": "1",
        "size_max": "100000",
    }
    local_long_open = {
        "trigger_price": "91",
        "trigger_rule": "gte",
        "signal": _signal_input("replenishment", "long", reduce_only=False),
    }
    local_short_close = {
        "trigger_price": "95",
        "trigger_rule": "gte",
        "signal": _signal_input("take_profit", "short", reduce_only=True),
    }
    allocation_batches = [
        _batch_input(1, 1, "2", "0.2", "100"),
        _batch_input(2, 2, "1", "1", "95"),
        _batch_input(3, 3, "0.8", "0.8", "90"),
    ]
    return _legacy_case_definitions(
        max_value=max_value,
        contracts=contracts,
        local_long_open=local_long_open,
        local_short_close=local_short_close,
        allocation_batches=allocation_batches,
    )


def _cross_batch(
    batch_id: int,
    sequence_no: int,
    original: str,
    remaining: str,
    price: str,
) -> dict[str, Any]:
    return _batch_input(batch_id, sequence_no, original, remaining, price)


def _cross_symbol_plan_input(**overrides: Any) -> dict[str, Any]:
    value: dict[str, Any] = {
        "source_side": "short",
        "source_quantity": "3",
        "source_contract_multiplier": "0.001",
        "source_tail_fill_price": "10000",
        "source_bid": "9899",
        "source_ask": "9900",
        "target_side": "long",
        "target_contract": "BTC_USDT",
        "selection_candidates": [
            {"symbol": "BTC_USDT", "side": "long"},
        ],
        "target_contract_multiplier": "0.01",
        "target_reference_price": "50",
        "target_configured_base_quantity": "100",
        "target_size_step": "1",
        "target_bid": "50",
        "target_ask": "50.2",
        "target_batches": [
            _cross_batch(10, 1, "10", "10", "55"),
            _cross_batch(11, 2, "10", "10", "54"),
            _cross_batch(12, 3, "10", "10", "53"),
            _cross_batch(13, 4, "10", "10", "52"),
            _cross_batch(14, 5, "10", "10", "51"),
            _cross_batch(15, 6, "10", "10", "40"),
        ],
        "selection_seed": 41,
    }
    value.update(overrides)
    selection_candidates = tuple(
        TargetCandidate(
            symbol=item["symbol"],
            side=_side(item["side"]),
            loss_layers=1,
            active_layers=1,
        )
        for item in value["selection_candidates"]
    )
    selected = select_group_target(
        selection_candidates,
        prior=None,
        choose_index=lambda _length: value["selection_seed"],
    )
    if selected is None:
        raise ValueError("cross-symbol plan fixture requires a target selection")
    value["candidate_digest"] = target_candidate_digest(selection_candidates)
    value["selection_seed"] = selected.selection_seed
    return value


def _cross_symbol_case_definitions() -> list[tuple[str, str, str, dict[str, Any]]]:
    seven_long_batches = [
        _cross_batch(index, index, "1", "1", str(108 - index))
        for index in range(1, 8)
    ]
    return [
        (
            "cross_symbol.price_depth.short_unfilled_boundaries",
            "cross_symbol_price_depth",
            "current_price_depth",
            {
                "side": "short",
                "close_price": "106.2",
                "batches": [_cross_batch(1, 1, "1", "1", "100")],
                "last_fill_price": "100",
                "next_layer": 1,
                "rules": [
                    {"layer_no": layer, "gap_rate": "2"}
                    for layer in range(1, 4)
                ],
                "max_layers": 3,
            },
        ),
        (
            "cross_symbol.price_depth.rebound_real_losses",
            "cross_symbol_price_depth",
            "current_price_depth",
            {
                "side": "long",
                "close_price": "99",
                "batches": [
                    _cross_batch(1, 1, "1", "1", "100"),
                    _cross_batch(2, 2, "1", "1", "98"),
                    _cross_batch(3, 3, "1", "1", "96"),
                ],
                "last_fill_price": "96",
                "next_layer": 3,
                "rules": [
                    {"layer_no": layer, "gap_rate": "2"}
                    for layer in range(1, 5)
                ],
                "max_layers": 4,
            },
        ),
        (
            "cross_symbol.layers.long_boundary_five",
            "cross_symbol_floating_layers",
            "floating_loss_layer_count",
            {"side": "long", "close_price": "102", "batches": seven_long_batches},
        ),
        (
            "cross_symbol.layers.long_boundary_seven",
            "cross_symbol_floating_layers",
            "floating_loss_layer_count",
            {"side": "long", "close_price": "100", "batches": seven_long_batches},
        ),
        (
            "cross_symbol.layers.short_ask_equality_not_loss",
            "cross_symbol_floating_layers",
            "floating_loss_layer_count",
            {
                "side": "short",
                "close_price": "100",
                "batches": [
                    _cross_batch(20, 1, "1", "1", "90"),
                    _cross_batch(21, 2, "1", "1", "100"),
                    _cross_batch(22, 3, "1", "1", "110"),
                ],
            },
        ),
        (
            "cross_symbol.selection.direction_agnostic_max_loss",
            "cross_symbol_select",
            "select_group_target",
            {
                "selection_seed": 0,
                "candidates": [
                    {"symbol": "BTC_USDT", "side": "long", "loss_layers": 4, "active_layers": 10},
                    {"symbol": "SOL_USDT", "side": "short", "loss_layers": 7, "active_layers": 7},
                ],
            },
        ),
        (
            "cross_symbol.selection.deterministic_tie_seed",
            "cross_symbol_select",
            "select_group_target",
            {
                "selection_seed": 1,
                "candidates": [
                    {"symbol": "SOL_USDT", "side": "short", "loss_layers": 6, "active_layers": 8},
                    {"symbol": "BTC_USDT", "side": "long", "loss_layers": 6, "active_layers": 11},
                ],
            },
        ),
        (
            "cross_symbol.selection.restart_keeps_stable_tie",
            "cross_symbol_select",
            "select_group_target",
            {
                "selection_seed": 0,
                "prior": {
                    "symbol": "SOL_USDT",
                    "side": "short",
                    "loss_layers": 6,
                    "candidate_digest": "97083efd39da216a274f603f7e0b1ce20e920e4b9d7f5f4c31db0a192161e5e2",
                    "selection_seed": 1,
                },
                "candidates": [
                    {"symbol": "BTC_USDT", "side": "long", "loss_layers": 6, "active_layers": 11},
                    {"symbol": "SOL_USDT", "side": "short", "loss_layers": 6, "active_layers": 8},
                ],
            },
        ),
        (
            "cross_symbol.selection.legacy_seed_repairs_retained_sol",
            "cross_symbol_select",
            "select_group_target",
            {
                "selection_seed": 0,
                "prior": {
                    "symbol": "SOL_USDT",
                    "side": "short",
                    "loss_layers": 6,
                    "candidate_digest": "97083efd39da216a274f603f7e0b1ce20e920e4b9d7f5f4c31db0a192161e5e2",
                    "selection_seed": 0,
                },
                "candidates": [
                    {"symbol": "BTC_USDT", "side": "long", "loss_layers": 6, "active_layers": 11},
                    {"symbol": "SOL_USDT", "side": "short", "loss_layers": 6, "active_layers": 8},
                ],
            },
        ),
        (
            "cross_symbol.selection.same_tie_at_deeper_layer_keeps_target",
            "cross_symbol_select",
            "select_group_target",
            {
                "selection_seed": 0,
                "prior": {
                    "symbol": "SOL_USDT",
                    "side": "short",
                    "loss_layers": 6,
                    "candidate_digest": "97083efd39da216a274f603f7e0b1ce20e920e4b9d7f5f4c31db0a192161e5e2",
                    "selection_seed": 1,
                },
                "candidates": [
                    {"symbol": "BTC_USDT", "side": "long", "loss_layers": 7, "active_layers": 11},
                    {"symbol": "SOL_USDT", "side": "short", "loss_layers": 7, "active_layers": 8},
                ],
            },
        ),
        (
            "cross_symbol.selection.unique_sol_switches_immediately",
            "cross_symbol_select",
            "select_group_target",
            {
                "selection_seed": 0,
                "prior": {
                    "symbol": "BTC_USDT",
                    "side": "long",
                    "loss_layers": 4,
                    "candidate_digest": "860b4253935d51516267f30a279245573d79f0519418bbb450bd8d106df96fd9",
                    "selection_seed": 0,
                },
                "candidates": [
                    {"symbol": "BTC_USDT", "side": "long", "loss_layers": 4, "active_layers": 10},
                    {"symbol": "SOL_USDT", "side": "short", "loss_layers": 5, "active_layers": 7},
                ],
            },
        ),
        (
            "cross_symbol.plan.unequal_notionals_multipliers_bbo",
            "cross_symbol_plan",
            "floating_loss_layer_count/plan_cross_symbol_quantity/combined_profit_rate/CrossSymbolExecutor._close_price",
            _cross_symbol_plan_input(),
        ),
        (
            "cross_symbol.plan.fixed_tail_fill_ignores_live_source_price_for_quantity",
            "cross_symbol_plan",
            "floating_loss_layer_count/plan_cross_symbol_quantity/combined_profit_rate/CrossSymbolExecutor._close_price",
            _cross_symbol_plan_input(source_bid="9499", source_ask="9500"),
        ),
        (
            "cross_symbol.plan.nonterminating_dynamic_layer_share",
            "cross_symbol_plan",
            "floating_loss_layer_count/plan_cross_symbol_quantity/combined_profit_rate/CrossSymbolExecutor._close_price",
            _cross_symbol_plan_input(
                target_batches=[
                    _cross_batch(60 + index, index, "1", "1", str(50 + index))
                    for index in range(1, 8)
                ]
            ),
        ),
        (
            "cross_symbol.plan.exact_source_value_precedes_target_rounding",
            "cross_symbol_plan",
            "floating_loss_layer_count/plan_cross_symbol_quantity/combined_profit_rate/CrossSymbolExecutor._close_price",
            _cross_symbol_plan_input(
                source_quantity="2.1",
                source_contract_multiplier="0.999999999999999999",
                source_tail_fill_price="1.000000000000000001",
                source_bid="0.8",
                source_ask="0.9",
                target_contract_multiplier="1",
                target_reference_price="1",
                target_size_step="0.1",
                target_bid="0.9",
                target_ask="1",
                target_batches=[_cross_batch(70, 1, "2", "2", "1")],
            ),
        ),
        (
            "cross_symbol.plan.minimum_one_contract",
            "cross_symbol_plan",
            "floating_loss_layer_count/plan_cross_symbol_quantity/combined_profit_rate/CrossSymbolExecutor._close_price",
            _cross_symbol_plan_input(
                source_side="long",
                source_quantity="1",
                source_contract_multiplier="0.01",
                source_tail_fill_price="40",
                source_bid="44",
                source_ask="45",
                target_side="short",
                selection_candidates=[{"symbol": "BTC_USDT", "side": "short"}],
                target_contract_multiplier="0.01",
                target_reference_price="100",
                target_bid="109",
                target_ask="110",
                target_batches=[
                    _cross_batch(30 + index, index, "1", "1", str(100 + index))
                    for index in range(1, 6)
                ],
                selection_seed=7,
            ),
        ),
        (
            "cross_symbol.allocation.virtual_base_carries_to_next_layer",
            "cross_symbol_allocation",
            "plan_cross_symbol_quantity/plan_rounded_aggregate_exit",
            {
                "source_quantity": "3",
                "source_contract_multiplier": "0.001",
                "source_tail_fill_price": "10000",
                "target_contract_multiplier": "0.01",
                "target_reference_price": "100",
                "target_size_step": "1",
                "real_target_layer": 5,
                "rolling_base_batch_id": 40,
                "virtual_base_reference_quantity": "30",
                "target_batches": [
                    _cross_batch(40, 1, "30", "0.4", "100"),
                    _cross_batch(41, 2, "5", "5", "95"),
                    _cross_batch(42, 3, "1", "1", "90"),
                ],
            },
        ),
        (
            "cross_symbol.mode.same_contract_falls_back_without_second_best",
            "cross_symbol_mode",
            "select_group_target",
            {
                "source_contract": "SOXL_USDT",
                "source_side": "long",
                "selection_seed": 0,
                "candidates": [
                    {"symbol": "SOXL_USDT", "side": "long", "loss_layers": 6, "active_layers": 8},
                    {"symbol": "ETH_USDT", "side": "short", "loss_layers": 5, "active_layers": 7},
                ],
            },
        ),
    ]


def _legacy_case_definitions(
    *,
    max_value: str,
    contracts: dict[str, Any],
    local_long_open: dict[str, Any],
    local_short_close: dict[str, Any],
    allocation_batches: list[dict[str, Any]],
) -> list[tuple[str, str, str, dict[str, Any]]]:
    thirty_layers = [
        _batch_input(index, index * 10, "1", "1", "100")
        for index in range(1, 32)
    ]
    custom_tiers = [
        {"tier_no": 1, "activation_profit_rate": "1", "peak_drawdown_rate": "20"},
        {"tier_no": 2, "activation_profit_rate": "2", "peak_drawdown_rate": "15"},
        {"tier_no": 3, "activation_profit_rate": "3", "peak_drawdown_rate": "10"},
        {"tier_no": 4, "activation_profit_rate": "5", "peak_drawdown_rate": "5"},
    ]
    return [
        ("pricing.contracts.standard", "pricing_contracts", "contracts_for_margin", contracts),
        ("pricing.contracts.half_up", "pricing_contracts", "contracts_for_margin", {**contracts, "margin": "1.5", "leverage": "1", "price": "1", "quanto_multiplier": "1", "size_max": None}),
        ("pricing.contracts.fractional_step", "pricing_contracts", "contracts_for_margin", {"margin": "1", "leverage": "3", "price": "2", "quanto_multiplier": "0.5", "size_step": "0.25", "size_min": "0.25", "size_max": None}),
        ("pricing.contracts.execution_max", "pricing_contracts", "contracts_for_margin", {"margin": max_value, "leverage": "1", "price": "1", "quanto_multiplier": "1", "size_step": "0.000000000000000001", "size_min": "0.000000000000000001", "size_max": None}),
        ("pricing.floor.non_power_step", "pricing_floor", "floor_to_step", {"value": "1.13", "step": "0.05"}),
        ("pricing.floor.execution_boundary", "pricing_floor", "floor_to_step", {"value": max_value, "step": "0.000000000000000001"}),
        ("pricing.half_up.midpoint", "pricing_half_up", "round_half_up_to_step", {"value": "2.5", "step": "1"}),
        ("pricing.half_up.below_midpoint_zero", "pricing_half_up", "round_half_up_to_step", {"value": "0.4", "step": "1"}),
        ("pricing.trigger.gte", "pricing_trigger", "round_trigger_price", {"price": "1.23456", "tick": "0.001", "rule": "gte"}),
        ("pricing.trigger.lte", "pricing_trigger", "round_trigger_price", {"price": "1.23456", "tick": "0.001", "rule": "lte"}),
        ("pricing.invalid.zero_margin", "pricing_contracts", "contracts_for_margin", {**contracts, "margin": "0"}),
        ("pricing.invalid.fixed18_minimum", "pricing_floor", "floor_to_step", {"value": "-170141183460469231731.687303715884105728", "step": "1"}),
        ("pricing.invalid.half_up_overflow", "pricing_half_up", "round_half_up_to_step", {"value": max_value, "step": "1"}),
        ("pricing.invalid.lte_below_tick", "pricing_trigger", "round_trigger_price", {"price": "0.09", "tick": "0.1", "rule": "lte"}),
        ("replenishment.long.wait", "replenishment_advance", "advance_replenishment", {"side": "long", "last_fill_price": "100", "gap_rate": "2", "callback_rate": "0.5", "current_price": "98.1"}),
        ("replenishment.long.arm", "replenishment_advance", "advance_replenishment", {"side": "long", "last_fill_price": "100", "gap_rate": "2", "callback_rate": "0.5", "current_price": "98"}),
        ("replenishment.long.new_extremum", "replenishment_advance", "advance_replenishment", {"side": "long", "last_fill_price": "100", "gap_rate": "2", "callback_rate": "0.5", "current_price": "96", "previous": {"armed": True, "extremum_price": "98", "target_price": "98.49"}}),
        ("replenishment.short.arm", "replenishment_advance", "advance_replenishment", {"side": "short", "last_fill_price": "100", "gap_rate": "2", "callback_rate": "0.5", "current_price": "102"}),
        ("replenishment.boundary.18_places", "replenishment_advance", "advance_replenishment", {"side": "long", "last_fill_price": "1.000000000000000001", "gap_rate": "50", "callback_rate": "50", "current_price": "0.500000000000000000"}),
        ("replenishment.invalid.rate_100", "replenishment_advance", "advance_replenishment", {"side": "long", "last_fill_price": "100", "gap_rate": "100", "callback_rate": "0.5", "current_price": "98"}),
        ("local_trigger.long_open.fire", "local_trigger_sequence", "LocalTriggerEngine.advance", {"state": local_long_open, "actions": [{"method": "advance", "quote": {"last": "91", "bid": "90.9", "ask": "91"}}]}),
        ("local_trigger.reconnect_recross", "local_trigger_sequence", "LocalTriggerEngine.restore/advance", {"state": local_long_open, "actions": [{"method": "restore", "quote": {"last": "100", "bid": "99.9", "ask": "100"}}, {"method": "advance", "quote": {"last": "90", "bid": "89.9", "ask": "90"}}, {"method": "advance", "quote": {"last": "91", "bid": "90.9", "ask": "91"}}]}),
        ("local_trigger.short_close.uses_ask", "local_trigger_sequence", "LocalTriggerEngine.advance", {"state": local_short_close, "actions": [{"method": "advance", "quote": {"last": "94.9", "bid": "94.8", "ask": "95"}}]}),
        ("local_trigger.long_open.slippage_block", "local_trigger_sequence", "LocalTriggerEngine.advance", {"state": local_long_open, "actions": [{"method": "advance", "quote": {"last": "91", "bid": "90.9", "ask": "93"}}]}),
        ("local_trigger.invalid.zero_trigger", "local_trigger_sequence", "LocalTriggerState", {"state": {**local_long_open, "trigger_price": "0"}, "actions": []}),
        ("take_profit.all_four_tiers", "take_profit_advance", "advance_take_profit", {"rates": ["1.5", "2.2", "3.5", "4.0"]}),
        ("take_profit.custom_four_tiers", "take_profit_advance", "advance_take_profit", {"rates": ["1", "2", "3", "5"], "tiers": custom_tiers}),
        ("take_profit.invalid.rules_key_mismatch", "take_profit_rule_mismatch", "advance_take_profit", {"initial_rate": "1.5", "current_rate": "1.6", "tiers": custom_tiers}),
        ("take_profit.peak_floor_8_places", "take_profit_advance", "advance_take_profit", {"rates": ["1.500000009999999999"]}),
        ("take_profit.long.executable_bid", "take_profit_price_check", "advance_take_profit/should_take_profit_from_prices", {"side": "long", "peak_rate": "4", "average_price": "100", "current_price": "103.6"}),
        ("take_profit.short.executable_ask", "take_profit_price_check", "advance_take_profit/should_take_profit_from_prices", {"side": "short", "peak_rate": "4", "average_price": "100", "current_price": "96.4"}),
        ("take_profit.short.invalid_peak_100", "take_profit_price_check", "advance_take_profit/should_take_profit_from_prices", {"side": "short", "peak_rate": "100", "average_price": "100", "current_price": "96.4"}),
        ("take_profit.invalid.persisted_peak_overflow", "take_profit_advance", "advance_take_profit", {"rates": ["10000000000"]}),
        ("ledger.layer.one", "ledger_tail_layer", "effective_aggregate_tail_layer", {"batches": [_batch_input(1, 1, "1", "1", "100"), _batch_input(2, 2, "1", "1", "100")]}),
        ("ledger.layer.thirty", "ledger_tail_layer", "effective_aggregate_tail_layer", {"batches": thirty_layers}),
        ("ledger.layer.invalid_zero", "ledger_tail_layer", "effective_aggregate_tail_layer", {"batches": []}),
        ("ledger.select.layer_zero", "ledger_select", "select_aggregate_slice", {"share": "0.10", "batches": [_batch_input(7, 7, "3", "1.4", "95")]}),
        ("ledger.select.consumed_base", "ledger_select", "select_aggregate_slice", {"share": "0.10", "batches": [_batch_input(1, 10, "2", "0", "110"), _batch_input(2, 20, "2", "0.2", "100"), _batch_input(3, 30, "0.8", "0.8", "90")]}),
        ("ledger.select.18_place_quantity", "ledger_select", "select_aggregate_slice", {"share": "0.10", "batches": [_batch_input(1, 1, "0.000000000000000010", "0.000000000000000010", max_value), _batch_input(2, 2, "0.000000000000000001", "0.000000000000000001", max_value)]}),
        ("ledger.select.19_integer_digit_candidate", "ledger_select", "select_aggregate_slice", {"share": "1", "batches": [_batch_input(1, 1, max_value, max_value, "100"), _batch_input(2, 2, max_value, max_value, "100")]}),
        ("ledger.select.python_significant_rounding_fixed18", "ledger_select", "select_aggregate_slice", {"share": "1", "batches": [_batch_input(1, 1, "1", "1", "999999999999999998"), _batch_input(2, 2, "2", "2", "999999999999999999")]}),
        ("ledger.select.half_even_tie_to_even", "ledger_select", "select_aggregate_slice", {"share": "1", "batches": [_batch_input(1, 1, "1", "1", "999999999999999998"), _batch_input(2, 2, "1", "1", "999999999999999998.000000000000000001")]}),
        ("ledger.select.half_even_carry", "ledger_select", "select_aggregate_slice", {"share": "1", "batches": [_batch_input(1, 1, "1", "1", "999999999999999998.999999999999999999"), _batch_input(2, 2, "1", "1", "999999999999999999")]}),
        ("ledger.select.repeating_average_fixed18_boundary", "ledger_select_nonrepresentable", "select_aggregate_slice", {"share": "0.10", "batches": [_batch_input(1, 1, "2", "2", "1"), _batch_input(2, 2, "1", "1", "2")]}),
        ("ledger.allocate.partial_tail", "ledger_allocate", "select_aggregate_slice/allocate_exit", {"share": "0.10", "filled_quantity": "0.4", "batches": allocation_batches}),
        ("ledger.allocate.tail_then_base", "ledger_allocate", "select_aggregate_slice/allocate_exit", {"share": "0.10", "filled_quantity": "0.9", "batches": allocation_batches}),
        ("ledger.allocate.invalid_overfill", "ledger_allocate", "select_aggregate_slice/allocate_exit", {"share": "0.10", "filled_quantity": "1.000000000000000001", "batches": allocation_batches}),
    ]


def build_fixture() -> dict[str, Any]:
    cases: list[dict[str, Any]] = []
    names: set[str] = set()
    for name, operation, source, inputs in _case_definitions():
        if name in names:
            raise RuntimeError(f"duplicate golden case name: {name}")
        names.add(name)
        try:
            value = RUNNERS[operation](inputs)
        except (TypeError, ValueError) as exc:
            expected: dict[str, Any] = {
                "error": "invalid_input",
                "python_exception": type(exc).__name__,
            }
        else:
            expected = (
                {"error": "non_representable", "python_source": value}
                if operation == "ledger_select_nonrepresentable"
                else {"ok": value}
            )
        cases.append(
            {
                "name": name,
                "operation": operation,
                "source": source,
                "input": inputs,
                "expected": expected,
            }
        )
    cross_symbol_cases: list[dict[str, Any]] = []
    for name, operation, source, inputs in _cross_symbol_case_definitions():
        if name in names:
            raise RuntimeError(f"duplicate golden case name: {name}")
        names.add(name)
        try:
            value = RUNNERS[operation](inputs)
        except (TypeError, ValueError) as exc:
            expected = {
                "error": "invalid_input",
                "python_exception": type(exc).__name__,
            }
        else:
            expected = {"ok": value}
        cross_symbol_cases.append(
            {
                "name": name,
                "operation": operation,
                "source": source,
                "input": inputs,
                "expected": expected,
            }
        )
    return {
        "schema_version": 1,
        "decimal_scale": 18,
        "cases": cases,
        "cross_symbol_cases": cross_symbol_cases,
    }


def encode_fixture() -> bytes:
    return json.dumps(
        build_fixture(), ensure_ascii=True, indent=2, sort_keys=True
    ).encode("utf-8") + b"\n"


def write_fixture(output: Path) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_bytes(encode_fixture())


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    arguments = _parser().parse_args(argv)
    write_fixture(arguments.output)
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())

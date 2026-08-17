from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Literal, Sequence

from app.domain.execution.ledger import plan_rounded_aggregate_exit
from app.domain.execution.types import VirtualBatchView


@dataclass(frozen=True)
class ReplenishmentRule:
    layer: int
    multiple: Decimal
    gap_rate: Decimal
    callback_rate: Decimal


@dataclass(frozen=True)
class TakeProfitTier:
    tier: int
    activation_rate: Decimal
    drawdown_rate: Decimal


@dataclass(frozen=True)
class PositionPreviewRow:
    layer: int
    replenishment_units: Decimal
    normal_units: Decimal
    opening_double_units: Decimal
    normal_margin: Decimal
    opening_double_margin: Decimal
    normal_notional: Decimal
    opening_double_notional: Decimal


@dataclass(frozen=True)
class AggregatePosition:
    quantity: Decimal
    average_price: Decimal
    first_order_quantity: Decimal
    tail_quantity: Decimal


@dataclass(frozen=True)
class TrailingState:
    active_tier: int | None
    peak_rate: Decimal
    trigger_rate: Decimal | None
    triggered: bool


PREVIEW_CHECKPOINTS = frozenset({5, 10, 15, 20, 25, 30})


def default_replenishment_rules() -> tuple[ReplenishmentRule, ...]:
    rules: list[ReplenishmentRule] = []
    for layer in range(1, 31):
        multiple = Decimal("1")
        if layer <= 3:
            gap = Decimal("2")
        elif layer <= 11:
            gap = Decimal("3")
        elif layer <= 18:
            gap = Decimal("4")
        elif layer <= 24:
            gap = Decimal("5")
        else:
            gap = Decimal("6")
        rules.append(
            ReplenishmentRule(
                layer=layer,
                multiple=multiple,
                gap_rate=gap,
                callback_rate=Decimal("0.5"),
            )
        )
    return tuple(rules)


def default_take_profit_tiers() -> tuple[TakeProfitTier, ...]:
    return (
        TakeProfitTier(1, Decimal("1.5"), Decimal("15")),
        TakeProfitTier(2, Decimal("2.2"), Decimal("10")),
        TakeProfitTier(3, Decimal("3.5"), Decimal("10")),
        TakeProfitTier(4, Decimal("4.0"), Decimal("10")),
    )


def build_position_preview(
    base_margin: Decimal,
    leverage: Decimal,
    rules: Sequence[ReplenishmentRule] | None = None,
) -> tuple[PositionPreviewRow, ...]:
    if base_margin <= 0:
        raise ValueError("base_margin must be positive")
    if leverage <= 0:
        raise ValueError("leverage must be positive")

    cumulative = Decimal("0")
    rows: list[PositionPreviewRow] = []
    for rule in rules or default_replenishment_rules():
        cumulative += rule.multiple
        if rule.layer not in PREVIEW_CHECKPOINTS:
            continue
        normal_units = Decimal("1") + cumulative
        double_units = Decimal("2") + cumulative
        normal_margin = base_margin * normal_units
        double_margin = base_margin * double_units
        rows.append(
            PositionPreviewRow(
                layer=rule.layer,
                replenishment_units=cumulative,
                normal_units=normal_units,
                opening_double_units=double_units,
                normal_margin=normal_margin,
                opening_double_margin=double_margin,
                normal_notional=normal_margin * leverage,
                opening_double_notional=double_margin * leverage,
            )
        )
    return tuple(rows)


def aggregate_position(
    tail_qty: Decimal,
    tail_price: Decimal,
    first_qty: Decimal,
    first_price: Decimal,
    *,
    tail_layer: int,
) -> AggregatePosition:
    values = {
        "tail_qty": tail_qty,
        "tail_price": tail_price,
        "first_qty": first_qty,
        "first_price": first_price,
    }
    for name, value in values.items():
        if value <= 0:
            raise ValueError(f"{name} must be positive")
    plan = plan_rounded_aggregate_exit(
        (
            VirtualBatchView(1, 1, first_qty, first_qty, first_price),
            VirtualBatchView(2, 2, tail_qty, tail_qty, tail_price),
        ),
        tail_layer=tail_layer,
        rolling_base_batch_id=1,
        base_reference_quantity=first_qty,
        size_step=Decimal("1"),
    )
    return AggregatePosition(
        quantity=plan.virtual_quantity,
        average_price=plan.virtual_average_price,
        first_order_quantity=plan.planned_base_quantity,
        tail_quantity=tail_qty,
    )


def combination_pnl(
    side: Literal["long", "short"],
    average_price: Decimal,
    quantity: Decimal,
    current_price: Decimal,
    contract_multiplier: Decimal,
) -> Decimal:
    if side not in {"long", "short"}:
        raise ValueError("side must be long or short")
    if min(average_price, quantity, current_price, contract_multiplier) <= 0:
        raise ValueError("price, quantity and multiplier must be positive")
    difference = current_price - average_price
    if side == "short":
        difference = -difference
    return difference * quantity * contract_multiplier


def update_trailing_state(
    previous: TrailingState | None,
    current_rate: Decimal,
    tiers: Sequence[TakeProfitTier] | None = None,
) -> TrailingState:
    configured_tiers = tuple(tiers or default_take_profit_tiers())
    prior_peak = previous.peak_rate if previous is not None else current_rate
    peak = max(prior_peak, current_rate)
    reached = [tier for tier in configured_tiers if peak >= tier.activation_rate]
    active = reached[-1] if reached else None
    if active is None:
        return TrailingState(None, peak, None, False)

    trigger_rate = peak * (Decimal("1") - active.drawdown_rate / Decimal("100"))
    already_triggered = previous.triggered if previous is not None else False
    return TrailingState(
        active_tier=active.tier,
        peak_rate=peak,
        trigger_rate=trigger_rate,
        triggered=already_triggered or current_rate <= trigger_rate,
    )

"""In-memory routing from changed contracts to affected aggregate groups."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Context, Decimal, ROUND_HALF_EVEN, localcontext
from fractions import Fraction
import re
from typing import Any

from app.domain.execution.pricing import validated_execution_decimal


_CONTRACT_RE = re.compile(r"[A-Z0-9]{2,20}_[A-Z0-9]{2,20}\Z")
_EXECUTION_QUANTUM = Decimal("0.000000000000000001")


def _fraction_decimal(value: Fraction) -> Decimal:
    with localcontext(Context(prec=80, rounding=ROUND_HALF_EVEN)):
        quantized = (Decimal(value.numerator) / Decimal(value.denominator)).quantize(
            _EXECUTION_QUANTUM
        )
    return Decimal("0") if quantized == 0 else quantized


@dataclass(frozen=True, slots=True)
class AggregateMetric:
    group_id: int
    group_version: int
    source_pnl_usdt: Decimal
    target_pnl_usdt: Decimal
    combined_pnl_usdt: Decimal
    source_notional_usdt: Decimal
    rate: Decimal
    quote_sequence: int = 0
    observed_at: datetime = datetime.min.replace(tzinfo=timezone.utc)
    active_tier: int | None = None
    peak_profit_rate: Decimal = Decimal("0")
    trigger_profit_rate: Decimal | None = None


@dataclass(frozen=True, slots=True)
class LinearAggregateFormula:
    """Precomputed affine form for a two-leg aggregate PnL calculation."""

    source_coefficient: Decimal
    target_coefficient: Decimal
    constant_term: Decimal
    source_notional: Decimal
    group_id: int = 0
    group_version: int = 1
    source_constant_term: Decimal | None = None
    target_constant_term: Decimal | None = None

    def __post_init__(self) -> None:
        for name in (
            "source_coefficient",
            "target_coefficient",
            "constant_term",
        ):
            value = getattr(self, name)
            if not isinstance(value, Decimal) or not value.is_finite():
                raise ValueError(f"{name} must be a finite Decimal")
        validated_execution_decimal("source_notional", self.source_notional)
        if type(self.group_id) is not int or self.group_id < 0:
            raise ValueError("aggregate formula group identity is invalid")
        if type(self.group_version) is not int or self.group_version < 1:
            raise ValueError("aggregate formula group version is invalid")
        for name in ("source_constant_term", "target_constant_term"):
            value = getattr(self, name)
            if value is not None and (
                not isinstance(value, Decimal) or not value.is_finite()
            ):
                raise ValueError(f"{name} must be a finite Decimal")

    @classmethod
    def from_group(cls, group: Any) -> LinearAggregateFormula:
        group_id = getattr(group, "id", None)
        group_version = getattr(group, "version", None)
        if type(group_id) is not int or group_id < 1:
            raise ValueError("aggregate formula group identity is invalid")
        if type(group_version) is not int or group_version < 1:
            raise ValueError("aggregate formula group version is invalid")

        def coefficient(prefix: str) -> Decimal:
            side = getattr(group, f"{prefix}_side", None)
            if side not in {"long", "short"}:
                raise ValueError(f"aggregate {prefix} side is invalid")
            quantity = validated_execution_decimal(
                f"{prefix} quantity", getattr(group, f"{prefix}_quantity", None)
            )
            multiplier = validated_execution_decimal(
                f"{prefix} contract multiplier",
                getattr(group, f"{prefix}_contract_multiplier", None),
            )
            direction = Decimal("1") if side == "long" else Decimal("-1")
            return direction * quantity * multiplier

        source_coefficient = coefficient("source")
        target_coefficient = coefficient("target")
        source_entry = validated_execution_decimal(
            "source entry price", getattr(group, "source_entry_price", None)
        )
        target_entry = validated_execution_decimal(
            "target reference price", getattr(group, "target_reference_price", None)
        )
        source_constant = -source_coefficient * source_entry
        target_constant = -target_coefficient * target_entry
        return cls(
            source_coefficient=source_coefficient,
            target_coefficient=target_coefficient,
            constant_term=source_constant + target_constant,
            source_notional=validated_execution_decimal(
                "source notional", getattr(group, "source_notional_usdt", None)
            ),
            group_id=group_id,
            group_version=group_version,
            source_constant_term=source_constant,
            target_constant_term=target_constant,
        )

    def evaluate(
        self, source_close: Decimal, target_close: Decimal
    ) -> AggregateMetric:
        source_price = validated_execution_decimal("source close price", source_close)
        target_price = validated_execution_decimal("target close price", target_close)
        source_coefficient = Fraction(self.source_coefficient)
        target_coefficient = Fraction(self.target_coefficient)
        if self.source_constant_term is None:
            source_constant = Fraction(0)
            target_constant = Fraction(self.constant_term)
        else:
            source_constant = Fraction(self.source_constant_term)
            target_constant = Fraction(
                self.target_constant_term
                if self.target_constant_term is not None
                else self.constant_term - self.source_constant_term
            )
        source_pnl = source_coefficient * Fraction(source_price) + source_constant
        target_pnl = target_coefficient * Fraction(target_price) + target_constant
        combined = source_pnl + target_pnl
        source_notional = Fraction(self.source_notional)
        rate = combined / source_notional * 100
        return AggregateMetric(
            group_id=self.group_id,
            group_version=self.group_version,
            source_pnl_usdt=_fraction_decimal(source_pnl),
            target_pnl_usdt=_fraction_decimal(target_pnl),
            combined_pnl_usdt=_fraction_decimal(combined),
            source_notional_usdt=_fraction_decimal(source_notional),
            rate=_fraction_decimal(rate),
            observed_at=datetime.now(timezone.utc),
        )


class CrossSymbolPriceIndex:
    def __init__(self) -> None:
        self._by_contract: dict[str, tuple[Any, ...]] = {}

    def replace(self, groups: Iterable[Any]) -> None:
        by_contract: dict[str, list[Any]] = defaultdict(list)
        seen: set[int] = set()
        for group in groups:
            group_id = getattr(group, "id", None)
            source = getattr(group, "source_contract", None)
            target = getattr(group, "target_contract", None)
            if type(group_id) is not int or group_id < 1:
                raise ValueError("aggregate group identity is invalid")
            if group_id in seen:
                raise ValueError("aggregate group is duplicated")
            if (
                not isinstance(source, str)
                or _CONTRACT_RE.fullmatch(source) is None
                or not isinstance(target, str)
                or _CONTRACT_RE.fullmatch(target) is None
            ):
                raise ValueError("aggregate group contract is invalid")
            seen.add(group_id)
            by_contract[source].append(group)
            if target != source:
                by_contract[target].append(group)
        self._by_contract = {
            contract: tuple(sorted(rows, key=lambda item: item.id))
            for contract, rows in by_contract.items()
        }

    def affected(self, contract: str) -> tuple[Any, ...]:
        if not isinstance(contract, str) or _CONTRACT_RE.fullmatch(contract) is None:
            raise ValueError("aggregate quote contract is invalid")
        return self._by_contract.get(contract, ())

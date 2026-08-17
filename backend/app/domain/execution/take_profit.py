"""Pure four-tier aggregate trailing take-profit calculations.

Runtime peak state is deliberately reduced to the exact ``DECIMAL(18, 8)``
representation persisted by :class:`SideCycle`.  That makes a process restart
continue from the same peak instead of silently moving its trailing trigger.
Price-return and trigger-price calculations retain the wider precision needed
by rolling-ledger averages until the exchange tick-grid boundary.
Each non-empty tracker also carries a deterministic hash of the normalized
four-tier run rules so custom snapshot state cannot fall back to other rules.
"""

from __future__ import annotations

import json
from hashlib import sha256
from collections.abc import Mapping, Sequence
from decimal import Decimal, InvalidOperation
from fractions import Fraction
from typing import Any, TypeAlias

from .pricing import validated_execution_decimal, validated_trigger_candidate
from .types import Side, TakeProfitTracker


ZERO = Decimal("0")
HUNDRED = Decimal("100")
PERSISTED_PEAK_SCALE = 8
PERSISTED_PEAK_FACTOR = 10**PERSISTED_PEAK_SCALE
PERSISTED_PEAK_MAX_COEFFICIENT = 10**18 - 1
MAX_RATE_INTEGER_DIGITS = 39
MAX_RATE_FRACTIONAL_DIGITS = 38
MAX_RATE_COEFFICIENT_DIGITS = 77
MAX_AVERAGE_INTEGER_DIGITS = 18
MAX_AVERAGE_FRACTIONAL_DIGITS = 45
MAX_AVERAGE_COEFFICIENT_DIGITS = 63
MIN_EXECUTION_PRICE = Decimal("0.000000000000000001")
MAX_SNAPSHOT_BYTES = 65_536

# These strategy rules are part of the execution contract.  Callers cannot
# substitute a slice-specific tier table.
DEFAULT_TIERS = (
    (1, Decimal("1.5"), Decimal("15")),
    (2, Decimal("2.2"), Decimal("10")),
    (3, Decimal("3.5"), Decimal("10")),
    (4, Decimal("4.0"), Decimal("10")),
)
TakeProfitTier: TypeAlias = tuple[int, Decimal, Decimal]
TakeProfitTiers: TypeAlias = tuple[TakeProfitTier, ...]


def _canonical_decimal(name: str, value: Decimal) -> Decimal:
    if not isinstance(value, Decimal):
        raise TypeError(f"{name} must be a Decimal")
    if not value.is_finite():
        raise ValueError(f"{name} must be finite")
    if value.is_zero():
        return ZERO
    sign, digits, exponent = value.as_tuple()
    if not isinstance(exponent, int):
        raise ValueError(f"{name} must be finite")
    end = len(digits)
    while end > 1 and digits[end - 1] == 0:
        end -= 1
        exponent += 1
    return Decimal((sign, digits[:end], exponent))


def _decimal_shape(
    name: str,
    value: Decimal,
    *,
    max_integer: int,
    max_fraction: int,
    max_coefficient: int,
) -> Decimal:
    result = _canonical_decimal(name, value)
    _, digits, exponent = result.as_tuple()
    assert isinstance(exponent, int)
    integer_digits = max(len(digits) + exponent, 0)
    fractional_digits = max(-exponent, 0)
    if (
        integer_digits > max_integer
        or fractional_digits > max_fraction
        or len(digits) > max_coefficient
    ):
        raise ValueError(f"{name} exceeds bounded decimal domain")
    return result


def _validated_average_price(name: str, value: Decimal) -> Decimal:
    result = _decimal_shape(
        name,
        value,
        max_integer=MAX_AVERAGE_INTEGER_DIGITS,
        max_fraction=MAX_AVERAGE_FRACTIONAL_DIGITS,
        max_coefficient=MAX_AVERAGE_COEFFICIENT_DIGITS,
    )
    if result < MIN_EXECUTION_PRICE:
        raise ValueError(f"{name} must be at least the execution price minimum")
    return result


def _validated_rate(name: str, value: Decimal) -> Decimal:
    return _decimal_shape(
        name,
        value,
        max_integer=MAX_RATE_INTEGER_DIGITS,
        max_fraction=MAX_RATE_FRACTIONAL_DIGITS,
        max_coefficient=MAX_RATE_COEFFICIENT_DIGITS,
    )


def _decimal_from_scaled_coefficient(coefficient: int, scale: int) -> Decimal:
    absolute = abs(coefficient)
    digits = tuple(int(character) for character in str(absolute))
    return Decimal((int(coefficient < 0), digits, -scale))


def _bounded_fraction(
    name: str,
    value: Fraction,
    *,
    max_integer: int,
    max_fraction: int,
    max_coefficient: int,
    rounding: str,
) -> Decimal:
    """Convert a fraction with explicit bounds, independent of Decimal context."""
    absolute = abs(value)
    integer = absolute.numerator // absolute.denominator
    integer_digits = len(str(integer)) if integer else 0
    if integer_digits > max_integer:
        raise ValueError(f"{name} exceeds bounded decimal domain")
    scale = min(max_fraction, max_coefficient - integer_digits)
    if scale < 0:
        raise ValueError(f"{name} exceeds bounded decimal domain")

    scaled_numerator = absolute.numerator * 10**scale
    coefficient, remainder = divmod(scaled_numerator, absolute.denominator)
    if value < 0:
        coefficient = -coefficient
        if remainder and rounding == "floor":
            coefficient -= 1
    elif remainder and rounding == "ceiling":
        coefficient += 1

    result = _decimal_from_scaled_coefficient(coefficient, scale)
    return _decimal_shape(
        name,
        result,
        max_integer=max_integer,
        max_fraction=max_fraction,
        max_coefficient=max_coefficient,
    )


def _exact_terminating_fraction(name: str, value: Fraction) -> Decimal:
    denominator = value.denominator
    twos = 0
    fives = 0
    while denominator % 2 == 0:
        denominator //= 2
        twos += 1
    while denominator % 5 == 0:
        denominator //= 5
        fives += 1
    if denominator != 1:
        raise ValueError(f"{name} cannot be represented exactly")
    scale = max(twos, fives)
    coefficient = abs(value.numerator)
    coefficient *= 2 ** (scale - twos)
    coefficient *= 5 ** (scale - fives)
    if value < 0:
        coefficient = -coefficient
    return _decimal_from_scaled_coefficient(coefficient, scale)


def _persisted_peak(name: str, value: Decimal, *, require_exact: bool) -> Decimal:
    rate = _validated_rate(name, value)
    if rate < ZERO:
        raise ValueError(f"{name} must be nonnegative")
    scaled = Fraction(rate) * PERSISTED_PEAK_FACTOR
    coefficient, remainder = divmod(scaled.numerator, scaled.denominator)
    if require_exact and remainder:
        raise ValueError(f"{name} exceeds persisted 8-place scale")
    if coefficient > PERSISTED_PEAK_MAX_COEFFICIENT:
        raise ValueError(f"{name} exceeds persisted DECIMAL(18, 8) range")
    return _decimal_from_scaled_coefficient(coefficient, PERSISTED_PEAK_SCALE)


def validate_tiers(tiers: Sequence[object]) -> TakeProfitTiers:
    """Validate and freeze one trusted run's complete four-tier rule table."""
    if not isinstance(tiers, Sequence) or isinstance(tiers, (str, bytes)):
        raise TypeError("tiers must be a sequence")
    if len(tiers) != 4:
        raise ValueError("tiers must contain exactly four rules")

    result: list[TakeProfitTier] = []
    previous_activation: Decimal | None = None
    for expected_tier, raw in enumerate(tiers, start=1):
        if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)):
            raise TypeError("tier rules must be three-item sequences")
        if len(raw) != 3:
            raise ValueError("tier rules must contain tier, activation, and drawdown")
        tier_no, activation_value, drawdown_value = raw
        if type(tier_no) is not int:
            raise TypeError("tier number must be an integer")
        if tier_no != expected_tier:
            raise ValueError("tier numbers must be continuous from 1 through 4")
        activation = _persisted_peak(
            "tier activation",
            activation_value,  # type: ignore[arg-type]
            require_exact=True,
        )
        drawdown = _persisted_peak(
            "tier drawdown",
            drawdown_value,  # type: ignore[arg-type]
            require_exact=True,
        )
        if activation <= ZERO:
            raise ValueError("tier activation must be positive")
        if drawdown <= ZERO:
            raise ValueError("tier drawdown must be greater than zero and below 100")
        if drawdown >= HUNDRED:
            raise ValueError("tier drawdown must be greater than zero and below 100")
        if previous_activation is not None and activation <= previous_activation:
            raise ValueError("tier activations must be strictly increasing")
        result.append((tier_no, activation, drawdown))
        previous_activation = activation
    return tuple(result)


def _rules_key(tiers: TakeProfitTiers) -> str:
    """Return a stable non-secret identity for one normalized run rule table."""
    canonical = "|".join(
        f"{tier_no}:{format(activation, '.8f')}:{format(drawdown, '.8f')}"
        for tier_no, activation, drawdown in tiers
    )
    return "tp1:" + sha256(canonical.encode("ascii")).hexdigest()


def _tier_for_peak(
    peak: Decimal, tiers: TakeProfitTiers
) -> TakeProfitTier | None:
    reached = tuple(tier for tier in tiers if peak >= tier[1])
    return reached[-1] if reached else None


def _trigger_rate(peak: Decimal, drawdown: Decimal) -> Decimal:
    return _exact_terminating_fraction(
        "trigger_rate",
        Fraction(peak) * (Fraction(HUNDRED) - Fraction(drawdown)) / Fraction(HUNDRED),
    )


def _validate_tracker(
    name: str,
    tracker: TakeProfitTracker,
    tiers: TakeProfitTiers,
) -> bool:
    if not isinstance(tracker, TakeProfitTracker):
        raise TypeError(f"{name} must be a TakeProfitTracker")
    if tracker.active_tier is not None and type(tracker.active_tier) is not int:
        raise TypeError(f"{name} active_tier must be an integer or None")
    peak = _persisted_peak(f"{name} peak_rate", tracker.peak_rate, require_exact=True)
    expected_rules_key = _rules_key(tiers)
    is_empty_unbound = (
        tracker.rules_key is None
        and tracker.active_tier is None
        and peak == ZERO
        and tracker.trigger_rate is None
    )
    if tracker.rules_key is None:
        if not is_empty_unbound:
            raise ValueError(f"{name} rules_key is required for existing state")
    elif not isinstance(tracker.rules_key, str):
        raise TypeError(f"{name} rules_key must be a string or None")
    elif tracker.rules_key != expected_rules_key:
        raise ValueError(f"{name} rules_key does not match trusted tier rules")
    tier = _tier_for_peak(peak, tiers)
    expected_tier = tier[0] if tier is not None else None
    if tracker.active_tier != expected_tier:
        raise ValueError(f"{name} active_tier is inconsistent with peak_rate")
    if tier is None:
        if tracker.trigger_rate is not None:
            raise ValueError(f"{name} inactive tracker cannot contain trigger_rate")
        return is_empty_unbound
    if tracker.trigger_rate is None:
        raise ValueError(f"{name} active tracker must contain trigger_rate")
    trigger = _validated_rate(f"{name} trigger_rate", tracker.trigger_rate)
    expected_trigger = _trigger_rate(peak, tier[2])
    if trigger != expected_trigger:
        raise ValueError(f"{name} trigger_rate is inconsistent with trusted tier rules")
    return False


def _validate_side_tracker(
    side: Side,
    tracker: TakeProfitTracker,
    tiers: TakeProfitTiers,
    *,
    name: str,
) -> None:
    _validate_tracker(name, tracker, tiers)
    if side is Side.SHORT and (
        tracker.peak_rate >= HUNDRED
        or (
            tracker.trigger_rate is not None
            and tracker.trigger_rate >= HUNDRED
        )
    ):
        raise ValueError("short tracker peak and trigger rates must be below 100")


def _snapshot_decimal(name: str, value: Any) -> Decimal:
    if isinstance(value, Decimal):
        result = value
    elif isinstance(value, str):
        if not value or len(value) > 64:
            raise ValueError(f"snapshot {name} is invalid")
        try:
            result = Decimal(value)
        except (InvalidOperation, ValueError) as exc:
            raise ValueError(f"snapshot {name} is invalid") from exc
    elif type(value) is int:
        result = Decimal(value)
    else:
        raise TypeError(f"snapshot {name} must be a decimal string")
    try:
        return _validated_rate(f"snapshot {name}", result)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"snapshot {name} is invalid") from exc


def _decoded_snapshot(run_snapshot: str | Mapping[str, Any]) -> Mapping[str, Any]:
    if isinstance(run_snapshot, str):
        if len(run_snapshot.encode("utf-8")) > MAX_SNAPSHOT_BYTES:
            raise ValueError("snapshot exceeds size limit")
        try:
            decoded = json.loads(run_snapshot)
        except (json.JSONDecodeError, RecursionError) as exc:
            raise ValueError("snapshot is not valid JSON") from exc
    elif isinstance(run_snapshot, Mapping):
        decoded = run_snapshot
    else:
        raise TypeError("snapshot must be JSON text or a mapping")
    if not isinstance(decoded, Mapping):
        raise TypeError("snapshot root must be a mapping")
    return decoded


def tiers_from_snapshot(
    run_snapshot: str | Mapping[str, Any],
) -> TakeProfitTiers:
    """Load the complete trusted tier table from an immutable run snapshot."""
    snapshot = _decoded_snapshot(run_snapshot)
    tiers = snapshot.get("take_profit_tiers")
    if not isinstance(tiers, Sequence) or isinstance(tiers, (str, bytes)):
        raise ValueError("snapshot must contain take_profit_tiers")
    if len(tiers) != 4:
        raise ValueError("snapshot must contain exactly four take-profit tiers")

    parsed: list[tuple[int, Decimal, Decimal]] = []
    for item in tiers:
        if not isinstance(item, Mapping):
            raise TypeError("snapshot take-profit tiers must be mappings")
        required_fields = {
            "tier_no",
            "activation_profit_rate",
            "peak_drawdown_rate",
        }
        if not required_fields.issubset(item):
            raise ValueError("snapshot take-profit tier fields are incomplete")
        tier_no = item["tier_no"]
        if type(tier_no) is not int:
            raise TypeError("snapshot tier_no must be an integer")
        activation = item["activation_profit_rate"]
        drawdown = item["peak_drawdown_rate"]
        parsed.append(
            (
                tier_no,
                _snapshot_decimal("activation_profit_rate", activation),
                _snapshot_decimal("peak_drawdown_rate", drawdown),
            )
        )
    try:
        return validate_tiers(parsed)
    except (TypeError, ValueError) as exc:
        raise ValueError("snapshot contains invalid take-profit tiers") from exc


def _profit_fraction(
    side: Side,
    average_price: Decimal,
    current_price: Decimal,
) -> Fraction:
    if not isinstance(side, Side):
        raise TypeError("side must be a Side")
    average = _validated_average_price("average_price", average_price)
    current = validated_execution_decimal("current_price", current_price)
    move = (Fraction(current) - Fraction(average)) * 100 / Fraction(average)
    return -move if side is Side.SHORT else move


def profit_rate(side: Side, average_price: Decimal, current_price: Decimal) -> Decimal:
    """Return a lower bound of aggregate price PnL, never leveraged margin ROE.

    This value is safe for peak/tier activation because a repeating decimal is
    never rounded up across an activation boundary.  Use
    :func:`should_take_profit_from_prices` for an exact exit decision; the
    Decimal-only :func:`should_take_profit` expects an already-quantized rate.
    """
    move = _profit_fraction(side, average_price, current_price)
    return _bounded_fraction(
        "profit_rate",
        move,
        max_integer=MAX_RATE_INTEGER_DIGITS,
        max_fraction=MAX_RATE_FRACTIONAL_DIGITS,
        max_coefficient=MAX_RATE_COEFFICIENT_DIGITS,
        rounding="floor",
    )


def advance_take_profit(
    previous: TakeProfitTracker | None,
    current_rate: Decimal,
    tiers: Sequence[object] = DEFAULT_TIERS,
) -> TakeProfitTracker:
    """Advance one run's frozen tier state; use ``None`` for a new aggregate."""
    configured_tiers = validate_tiers(tiers)
    rules_key = _rules_key(configured_tiers)
    current = _validated_rate("current_rate", current_rate)
    previous_is_unbound = False
    if previous is not None:
        previous_is_unbound = _validate_tracker(
            "previous", previous, configured_tiers
        )
        if current <= previous.peak_rate and not previous_is_unbound:
            return previous
        prior_peak = previous.peak_rate
    else:
        prior_peak = ZERO

    peak = _persisted_peak("current_rate", max(prior_peak, current), require_exact=False)
    if (
        previous is not None
        and peak == previous.peak_rate
        and not previous_is_unbound
    ):
        return previous
    tier = _tier_for_peak(peak, configured_tiers)
    if tier is None:
        return TakeProfitTracker(None, peak, None, rules_key)
    tier_no, _activation, drawdown = tier
    return TakeProfitTracker(
        tier_no,
        peak,
        _trigger_rate(peak, drawdown),
        rules_key,
    )


def should_take_profit(
    current_rate: Decimal,
    tracker: TakeProfitTracker,
    tiers: Sequence[object] = DEFAULT_TIERS,
) -> bool:
    """Compare an already-quantized rate with its persisted trailing trigger."""
    configured_tiers = validate_tiers(tiers)
    current = _validated_rate("current_rate", current_rate)
    _validate_tracker("tracker", tracker, configured_tiers)
    if tracker.active_tier is None:
        return False
    assert tracker.trigger_rate is not None
    return current <= tracker.trigger_rate


def should_take_profit_from_prices(
    side: Side,
    average_price: Decimal,
    current_price: Decimal,
    tracker: TakeProfitTracker,
    tiers: Sequence[object] = DEFAULT_TIERS,
) -> bool:
    """Compare exact price-return Fraction to the trigger without early exit."""
    if not isinstance(side, Side):
        raise TypeError("side must be a Side")
    configured_tiers = validate_tiers(tiers)
    _validate_side_tracker(
        side,
        tracker,
        configured_tiers,
        name="tracker",
    )
    current = _profit_fraction(side, average_price, current_price)
    if tracker.active_tier is None:
        return False
    assert tracker.trigger_rate is not None
    return current <= Fraction(tracker.trigger_rate)


def trigger_price(side: Side, average_price: Decimal, rate: Decimal) -> Decimal:
    """Convert a trigger return to a safe pre-grid exchange price candidate."""
    if not isinstance(side, Side):
        raise TypeError("side must be a Side")
    average = _validated_average_price("average_price", average_price)
    trigger_rate = _validated_rate("rate", rate)
    if trigger_rate <= ZERO:
        raise ValueError("rate must be positive for take-profit pricing")
    if side is Side.SHORT and trigger_rate >= HUNDRED:
        raise ValueError("short take-profit rate must be below 100")
    factor = (
        Fraction(HUNDRED) + Fraction(trigger_rate)
        if side is Side.LONG
        else Fraction(HUNDRED) - Fraction(trigger_rate)
    )
    value = Fraction(average) * factor / Fraction(HUNDRED)
    if value <= 0:
        raise ValueError("trigger_price must be positive")

    # Long exits are later rounded with ``lte`` and short exits with ``gte``.
    # Preserve that safety direction if the exact value needs a 38-place bound.
    result = _bounded_fraction(
        "trigger_price",
        value,
        max_integer=19,
        max_fraction=38,
        max_coefficient=57,
        rounding="floor" if side is Side.LONG else "ceiling",
    )
    if result <= ZERO:
        raise ValueError("trigger_price must be positive within trigger candidate domain")
    return validated_trigger_candidate("trigger_price", result)


def restore_take_profit_tracker(
    side: Side,
    active_tier: int | None,
    peak_rate: Decimal,
    run_snapshot: str | Mapping[str, Any],
) -> TakeProfitTracker:
    """Hydrate a tracker from SideCycle columns and its immutable run snapshot."""
    if not isinstance(side, Side):
        raise TypeError("side must be a Side")
    configured_tiers = tiers_from_snapshot(run_snapshot)
    rules_key = _rules_key(configured_tiers)
    if active_tier is not None and type(active_tier) is not int:
        raise TypeError("persisted active_tier must be an integer or None")
    peak = _persisted_peak("persisted peak_rate", peak_rate, require_exact=True)
    tier = _tier_for_peak(peak, configured_tiers)
    expected_tier = tier[0] if tier is not None else None
    if active_tier != expected_tier:
        raise ValueError("persisted active_tier is inconsistent with peak_rate")
    trigger = None if tier is None else _trigger_rate(peak, tier[2])
    tracker = TakeProfitTracker(active_tier, peak, trigger, rules_key)
    _validate_side_tracker(
        side,
        tracker,
        configured_tiers,
        name="persisted tracker",
    )
    return tracker

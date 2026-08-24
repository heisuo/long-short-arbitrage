from decimal import Decimal as D

from app.services.arbitrage_statistics import (
    calculate_cross_aggregate_exit,
    calculate_realized_exit,
    calculate_realized_exit_lots,
)


def test_long_realized_exit_allocates_tail_first_and_applies_multiplier_and_fee() -> None:
    result = calculate_realized_exit(
        side="long",
        multiplier=D("0.01"),
        fills=((D("2"), D("96"), D("-0.02")), (D("1"), D("96"), D("-0.01"))),
        tail_quantity=D("2"),
        tail_average_price=D("90"),
        base_quantity=D("1"),
        base_average_price=D("100"),
    )

    assert result.gross_pnl == D("0.08")
    assert result.fees == D("-0.03")
    assert result.net_pnl == D("0.05")


def test_short_realized_exit_uses_inverse_price_direction() -> None:
    result = calculate_realized_exit(
        side="short",
        multiplier=D("0.01"),
        fills=((D("3"), D("94"), D("-0.03")),),
        tail_quantity=D("2"),
        tail_average_price=D("100"),
        base_quantity=D("1"),
        base_average_price=D("90"),
    )

    assert result.gross_pnl == D("0.08")
    assert result.net_pnl == D("0.05")


def test_short_realized_exit_supports_multiple_actual_base_lots_exactly() -> None:
    result = calculate_realized_exit_lots(
        side="short",
        multiplier=D("0.01"),
        fills=((D("23"), D("145.33"), D("-0.016")),),
        tail_quantity=D("21"),
        tail_average_price=D("148"),
        base_lots=((D("1"), D("131.32")), (D("1"), D("133.51"))),
    )

    assert result.gross_pnl == D("0.3024")
    assert result.net_pnl == D("0.2864")


def test_cross_aggregate_profit_posts_only_for_two_complete_actual_legs() -> None:
    result = calculate_cross_aggregate_exit(
        initiator_side="long",
        multiplier=D("0.01"),
        initiator_fills=((D("24"), D("410"), D("-0.24")),),
        opposite_fills=((D("8"), D("410"), D("-0.08")),),
        initiator_lots=((D("24"), D("300")),),
        opposite_lots=((D("8"), D("100")),),
    )

    assert result.gross_pnl == D("1.6")
    assert result.fees == D("-0.32")
    assert result.net_pnl == D("1.28")


def test_cross_aggregate_rejects_an_incomplete_leg() -> None:
    try:
        calculate_cross_aggregate_exit(
            initiator_side="long",
            multiplier=D("0.01"),
            initiator_fills=((D("24"), D("410"), D("-0.24")),),
            opposite_fills=((D("7"), D("410"), D("-0.07")),),
            initiator_lots=((D("24"), D("300")),),
            opposite_lots=((D("8"), D("100")),),
        )
    except ValueError as error:
        assert str(error) == "fills do not complete cross aggregate leg"
    else:
        raise AssertionError("incomplete cross aggregate leg was accepted")

from datetime import datetime, timedelta, timezone
from decimal import Decimal, localcontext

import pytest
from sqlalchemy import Column, Integer, MetaData, Table, create_engine, insert, select
from sqlalchemy.exc import StatementError

from app.core.sql_types import CanonicalDecimal, UTCDateTime
from app.models import SideCycle


def test_canonical_decimal_stores_exact_fixed_width_text_and_round_trips_across_connections(tmp_path):
    database_path = tmp_path / "canonical.db"
    engine = create_engine(f"sqlite:///{database_path}")
    metadata = MetaData()
    values = Table("ledger_values", metadata, Column("id", Integer, primary_key=True), Column("amount", CanonicalDecimal()))
    metadata.create_all(engine)
    original = Decimal("999999999999999999.123456789012345678")
    with engine.begin() as connection:
        connection.execute(insert(values).values(amount=original))
        stored = connection.exec_driver_sql("SELECT amount FROM ledger_values").scalar_one()
    with engine.connect() as connection:
        result = connection.scalar(select(values.c.amount))
    assert stored == "1999999999999999999.123456789012345678"
    assert result == original


@pytest.mark.parametrize("value", [Decimal("0.1234567890123456789"), Decimal("1000000000000000000"), "not-a-decimal"])
def test_canonical_decimal_rejects_over_precision_overflow_and_invalid_values(value):
    engine = create_engine("sqlite:///:memory:")
    metadata = MetaData()
    values = Table("ledger_values", metadata, Column("id", Integer, primary_key=True), Column("amount", CanonicalDecimal()))
    metadata.create_all(engine)
    with engine.begin() as connection:
        with pytest.raises(StatementError):
            connection.execute(insert(values).values(amount=value))


def test_peak_profit_rate_uses_18_8_canonical_decimal_with_exact_bounds():
    peak_profit_rate = SideCycle.__table__.c.peak_profit_rate.type

    assert isinstance(peak_profit_rate, CanonicalDecimal)
    assert (peak_profit_rate.precision, peak_profit_rate.scale, peak_profit_rate.length) == (18, 8, 20)
    assert peak_profit_rate.process_bind_param(Decimal("9999999999.12345678"), None) == "19999999999.12345678"
    with pytest.raises(ValueError, match="scale"):
        peak_profit_rate.process_bind_param(Decimal("0.123456789"), None)
    with pytest.raises(ValueError, match="range"):
        peak_profit_rate.process_bind_param(Decimal("10000000000"), None)


def test_canonical_decimal_signed_values_sort_like_numbers_and_reject_negative_zero(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'signed.db'}")
    metadata = MetaData()
    values = Table("ledger_values", metadata, Column("id", Integer, primary_key=True), Column("amount", CanonicalDecimal()))
    metadata.create_all(engine)
    amounts = (Decimal("-2"), Decimal("-0.01"), Decimal("0"), Decimal("0.01"), Decimal("2"))
    with engine.begin() as connection:
        connection.execute(insert(values), [{"amount": amount} for amount in amounts])
        stored = connection.exec_driver_sql("SELECT amount FROM ledger_values ORDER BY amount").scalars().all()
        decoded = connection.execute(select(values.c.amount).order_by(values.c.amount)).scalars().all()
    assert stored == [
        "0999999999999999997.999999999999999999",
        "0999999999999999999.989999999999999999",
        "1000000000000000000.000000000000000000",
        "1000000000000000000.010000000000000000",
        "1000000000000000002.000000000000000000",
    ]
    assert decoded == list(amounts)
    with pytest.raises(ValueError, match="canonical"):
        CanonicalDecimal().process_result_value("0999999999999999999.999999999999999999", None)


def test_canonical_decimal_extremes_are_exact_under_small_global_context():
    decimal_type = CanonicalDecimal()
    maximum = Decimal("999999999999999999.999999999999999999")
    with localcontext() as context:
        context.prec = 28
        assert decimal_type.process_bind_param(maximum, None) == "1999999999999999999.999999999999999999"
        assert decimal_type.process_bind_param(maximum.copy_negate(), None) == "0000000000000000000.000000000000000000"


def test_utc_datetime_normalizes_offsets_rejects_naive_and_restores_utc():
    engine = create_engine("sqlite:///:memory:")
    metadata = MetaData()
    events = Table("events", metadata, Column("id", Integer, primary_key=True), Column("occurred_at", UTCDateTime()))
    metadata.create_all(engine)
    source = datetime(2026, 8, 7, 8, 0, tzinfo=timezone(timedelta(hours=8)))
    with engine.begin() as connection:
        connection.execute(insert(events).values(occurred_at=source))
        with pytest.raises(StatementError):
            connection.execute(insert(events).values(occurred_at=datetime(2026, 8, 7, 0, 0)))
    with engine.connect() as connection:
        restored = connection.scalar(select(events.c.occurred_at))
    assert restored == datetime(2026, 8, 7, 0, 0, tzinfo=timezone.utc)

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, localcontext

from sqlalchemy import DateTime, String
from sqlalchemy.types import TypeDecorator


class CanonicalDecimal(TypeDecorator):
    """Persist fixed-precision decimal values as lexically comparable SQLite text."""

    impl = String
    cache_ok = True

    def __init__(self, precision: int = 36, scale: int = 18) -> None:
        if precision <= scale or scale < 0:
            raise ValueError("precision must exceed scale")
        self.precision = precision
        self.scale = scale
        self.integer_digits = precision - scale
        self.length = 1 + self.integer_digits + 1 + scale
        super().__init__(length=self.length)

    def copy(self, **kwargs):
        return type(self)(self.precision, self.scale)

    def _canonical(self, value: Decimal) -> str:
        if not value.is_finite():
            raise ValueError("decimal must be finite")
        quantizer = Decimal(1).scaleb(-self.scale)
        try:
            with localcontext() as context:
                context.prec = max(len(value.as_tuple().digits), self.precision) + self.scale + 1
                normalized = value.quantize(quantizer)
        except InvalidOperation as error:
            raise ValueError("decimal is outside canonical precision") from error
        if normalized != value:
            raise ValueError("decimal exceeds canonical scale")
        if not normalized.is_zero() and normalized.adjusted() >= self.integer_digits:
            raise ValueError("decimal exceeds canonical range")
        absolute = normalized.copy_abs()
        rendered = f"{absolute:0{self.integer_digits + self.scale + 1}.{self.scale}f}"
        if normalized >= 0:
            return f"1{rendered}"
        complemented = "".join(
            "." if character == "." else str(9 - int(character))
            for character in rendered
        )
        return f"0{complemented}"

    def process_bind_param(self, value, dialect):
        if value is None:
            return None
        if isinstance(value, bool):
            raise ValueError("boolean is not a decimal")
        try:
            decimal_value = value if isinstance(value, Decimal) else Decimal(str(value))
        except (InvalidOperation, ValueError) as error:
            raise ValueError("invalid decimal") from error
        return self._canonical(decimal_value)

    def process_result_value(self, value, dialect):
        if value is None:
            return None
        if not isinstance(value, str):
            raise ValueError("stored decimal is not canonical text")
        if len(value) != self.length or value[0] not in {"0", "1"}:
            raise ValueError("stored decimal is not canonical text")
        payload = value[1:]
        if value[0] == "0":
            payload = "".join(
                "." if character == "." else str(9 - int(character))
                for character in payload
            )
            decoded = Decimal(payload).copy_negate()
        else:
            decoded = Decimal(payload)
        if self._canonical(decoded) != value:
            raise ValueError("stored decimal is not canonical text")
        return decoded


class UTCDateTime(TypeDecorator):
    """Store UTC-naive SQLite datetimes and always expose aware UTC datetimes."""

    impl = DateTime
    cache_ok = True

    def load_dialect_impl(self, dialect):
        return dialect.type_descriptor(DateTime(timezone=False))

    def process_bind_param(self, value, dialect):
        if value is None:
            return None
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("datetime must be timezone-aware")
        return value.astimezone(timezone.utc).replace(tzinfo=None)

    def process_result_value(self, value, dialect):
        if value is None:
            return None
        if value.tzinfo is not None:
            return value.astimezone(timezone.utc)
        return value.replace(tzinfo=timezone.utc)

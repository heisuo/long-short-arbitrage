"""Strict versioned JSON framing for the Rust market-engine control socket."""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
import json
import re
from typing import Literal, Mapping


PROTOCOL_VERSION = 1
MAX_CONTROL_FRAME_BYTES = 1_048_576
_MAX_U64 = (1 << 64) - 1
_UUID_RE = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\Z"
)
_IDENTIFIER_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}\Z")
_CONTRACT_RE = re.compile(r"[A-Z0-9]{2,20}_[A-Z0-9]{2,20}\Z")
_ENGINE_TYPES = frozenset(
    {"engine_ready", "order_candidate", "engine_health", "resnapshot_required"}
)
_CLIENT_TYPES = frozenset(
    {
        "hello",
        "state_snapshot",
        "replace_config",
        "apply_fill",
        "candidate_prepared",
        "candidate_rejected",
        "order_dispatch_result",
    }
)


@dataclass(frozen=True, slots=True)
class FrameHeader:
    protocol_version: int
    engine_generation: str
    strategy_group_id: int
    message_id: str
    sent_at: int


@dataclass(frozen=True, slots=True)
class CalculationEvidence:
    trigger_price: str
    bid: str
    ask: str
    interval_peak: str | None = None
    callback_price: str | None = None
    actual_layer: int | None = None
    share: str | None = None
    source_value: str | None = None
    target_reference_price: str | None = None
    quantity_before_rounding: str | None = None
    quantity_after_rounding: str | None = None
    batch_ids: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class OrderCandidate:
    candidate_id: str
    trigger_identity: str
    purpose: str
    contract: str
    side: Literal["buy", "sell"]
    quantity: str
    reduce_only: bool
    layer_no: int
    quote_sequence: int
    quote_received_at: int
    config_version: int
    position_version: int
    aggregate_group_version: int
    calculation_evidence: CalculationEvidence


@dataclass(frozen=True, slots=True)
class ClientFrame:
    header: FrameHeader
    message_type: str
    payload: Mapping[str, object] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class EngineFrame:
    header: FrameHeader
    message_type: str
    payload: Mapping[str, object] = field(default_factory=dict)
    order_candidate: OrderCandidate | None = None

    @property
    def candidate_id(self) -> str:
        if self.order_candidate is None:
            raise ValueError("engine frame is not an order candidate")
        return self.order_candidate.candidate_id


@dataclass(slots=True)
class FrameTracker:
    """Per-socket monotonic version/sequence guard; decoding remains stateless."""

    _seen: dict[str, int] = field(default_factory=dict)

    def observe(self, message: ClientFrame | EngineFrame) -> None:
        self.observe_payload(_frame_to_wire(message))

    def observe_payload(self, wire: Mapping[str, object]) -> None:
        updates = _version_values(wire)
        for path, value in updates:
            previous = self._seen.get(path)
            if previous is not None and value < previous:
                raise ValueError("non-monotonic protocol version")
        for path, value in updates:
            self._seen[path] = value


def order_candidate(header: FrameHeader, candidate: OrderCandidate) -> EngineFrame:
    return EngineFrame(
        header=header,
        message_type="order_candidate",
        order_candidate=candidate,
    )


def encode_frame(message: ClientFrame | EngineFrame) -> bytes:
    body = _canonical_json(_frame_to_wire(message))
    if len(body) > MAX_CONTROL_FRAME_BYTES:
        raise ValueError("control frame exceeds 1 MiB")
    return len(body).to_bytes(4, "big") + body


def decode_engine_frame(payload: bytes) -> EngineFrame:
    wire = _decode_wire(payload, allowed_types=_ENGINE_TYPES)
    header = _decode_header(wire)
    message_type = wire["type"]
    raw_payload = _mapping(wire.get("payload"))
    if message_type == "order_candidate":
        candidate = _decode_order_candidate(raw_payload)
        return EngineFrame(header, message_type, order_candidate=candidate)
    return EngineFrame(header, message_type, payload=raw_payload)


def decode_client_frame(payload: bytes) -> ClientFrame:
    wire = _decode_wire(payload, allowed_types=_CLIENT_TYPES)
    return ClientFrame(_decode_header(wire), wire["type"], _mapping(wire.get("payload")))


def _frame_to_wire(message: ClientFrame | EngineFrame) -> dict[str, object]:
    header = message.header
    wire: dict[str, object] = {
        "protocol_version": header.protocol_version,
        "engine_generation": header.engine_generation,
        "strategy_group_id": header.strategy_group_id,
        "message_id": header.message_id,
        "sent_at": header.sent_at,
        "type": message.message_type,
    }
    if isinstance(message, EngineFrame) and message.message_type == "order_candidate":
        if message.order_candidate is None:
            raise ValueError("order_candidate frame requires a candidate")
        wire["payload"] = _candidate_to_wire(
            _decode_order_candidate(_candidate_to_wire(message.order_candidate))
        )
    else:
        wire["payload"] = dict(message.payload)
    _validate_wire(wire, _ENGINE_TYPES | _CLIENT_TYPES)
    return wire


def _candidate_to_wire(candidate: OrderCandidate) -> dict[str, object]:
    return {
        "candidate_id": candidate.candidate_id,
        "trigger_identity": candidate.trigger_identity,
        "purpose": candidate.purpose,
        "contract": candidate.contract,
        "side": candidate.side,
        "quantity": candidate.quantity,
        "reduce_only": candidate.reduce_only,
        "layer_no": candidate.layer_no,
        "quote_sequence": candidate.quote_sequence,
        "quote_received_at": candidate.quote_received_at,
        "config_version": candidate.config_version,
        "position_version": candidate.position_version,
        "aggregate_group_version": candidate.aggregate_group_version,
        "calculation_evidence": _evidence_to_wire(candidate.calculation_evidence),
    }


def _evidence_to_wire(evidence: CalculationEvidence) -> dict[str, object]:
    values: dict[str, object] = {
        "trigger_price": evidence.trigger_price,
        "bid": evidence.bid,
        "ask": evidence.ask,
    }
    for key, value in (
        ("interval_peak", evidence.interval_peak),
        ("callback_price", evidence.callback_price),
        ("actual_layer", evidence.actual_layer),
        ("share", evidence.share),
        ("source_value", evidence.source_value),
        ("target_reference_price", evidence.target_reference_price),
        ("quantity_before_rounding", evidence.quantity_before_rounding),
        ("quantity_after_rounding", evidence.quantity_after_rounding),
    ):
        if value is not None:
            values[key] = value
    values["batch_ids"] = list(evidence.batch_ids)
    return values


def _decode_wire(payload: bytes, *, allowed_types: frozenset[str]) -> dict[str, object]:
    if len(payload) > MAX_CONTROL_FRAME_BYTES:
        raise ValueError("control frame exceeds 1 MiB")
    if payload[-1:].isspace():
        raise ValueError("trailing protocol bytes")
    try:
        parsed = json.loads(payload.decode("utf-8"), object_pairs_hook=_no_duplicate_object, parse_constant=_reject_constant)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as error:
        raise ValueError("invalid protocol JSON") from error
    wire = _mapping(parsed)
    _validate_wire(wire, allowed_types)
    return wire


def _no_duplicate_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    value: dict[str, object] = {}
    for key, item in pairs:
        if key in value:
            raise ValueError("duplicate JSON object key")
        value[key] = item
    return value


def _reject_constant(_: str) -> object:
    raise ValueError("non-finite JSON number")


def _validate_wire(wire: Mapping[str, object], allowed_types: frozenset[str]) -> None:
    _decode_header(wire)
    message_type = wire.get("type")
    if message_type not in allowed_types or not isinstance(wire.get("payload"), dict):
        raise ValueError("invalid protocol frame")
    _validate_versions(wire)


def _decode_header(wire: Mapping[str, object]) -> FrameHeader:
    header = FrameHeader(
        protocol_version=_positive_int(wire.get("protocol_version")),
        engine_generation=_identifier(wire.get("engine_generation")),
        strategy_group_id=_positive_int(wire.get("strategy_group_id")),
        message_id=_uuid(wire.get("message_id")),
        sent_at=_positive_int(wire.get("sent_at")),
    )
    if header.protocol_version != PROTOCOL_VERSION:
        raise ValueError("unsupported protocol version")
    return header


def _decode_order_candidate(payload: Mapping[str, object]) -> OrderCandidate:
    evidence_payload = _mapping(payload.get("calculation_evidence"))
    evidence = CalculationEvidence(
        trigger_price=_decimal(evidence_payload.get("trigger_price")),
        bid=_decimal(evidence_payload.get("bid")),
        ask=_decimal(evidence_payload.get("ask")),
        interval_peak=_optional_decimal(evidence_payload.get("interval_peak")),
        callback_price=_optional_decimal(evidence_payload.get("callback_price")),
        actual_layer=_optional_positive_int(evidence_payload.get("actual_layer")),
        share=_optional_decimal(evidence_payload.get("share")),
        source_value=_optional_decimal(evidence_payload.get("source_value")),
        target_reference_price=_optional_decimal(evidence_payload.get("target_reference_price")),
        quantity_before_rounding=_optional_decimal(evidence_payload.get("quantity_before_rounding")),
        quantity_after_rounding=_optional_decimal(evidence_payload.get("quantity_after_rounding")),
        batch_ids=tuple(_identifier(value) for value in _list(evidence_payload.get("batch_ids"))),
    )
    side = payload.get("side")
    if side not in {"buy", "sell"}:
        raise ValueError("invalid order candidate side")
    if type(payload.get("reduce_only")) is not bool:
        raise ValueError("invalid reduce_only")
    if not _CONTRACT_RE.fullmatch(_text(payload.get("contract"))):
        raise ValueError("invalid contract")
    return OrderCandidate(
        candidate_id=_identifier(payload.get("candidate_id")),
        trigger_identity=_identifier(payload.get("trigger_identity")),
        purpose=_identifier(payload.get("purpose")),
        contract=_text(payload.get("contract")),
        side=side,
        quantity=_decimal(payload.get("quantity")),
        reduce_only=payload["reduce_only"],
        layer_no=_positive_int(payload.get("layer_no")),
        quote_sequence=_positive_int(payload.get("quote_sequence")),
        quote_received_at=_positive_int(payload.get("quote_received_at")),
        config_version=_positive_int(payload.get("config_version")),
        position_version=_positive_int(payload.get("position_version")),
        aggregate_group_version=_positive_int(payload.get("aggregate_group_version")),
        calculation_evidence=evidence,
    )


def _canonical_json(value: Mapping[str, object]) -> bytes:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=True).encode("utf-8")


def _validate_versions(value: object) -> None:
    for _, _ in _version_values(value):
        pass


def _version_values(value: object, path: str = "") -> list[tuple[str, int]]:
    result: list[tuple[str, int]] = []
    if isinstance(value, dict):
        for key, item in value.items():
            if (key.endswith("_version") or key.endswith("_sequence")) and _optional_positive_int(item) is None:
                raise ValueError("non-monotonic protocol version")
            if key.endswith("_version") or key.endswith("_sequence"):
                result.append((f"{path}.{key}", _positive_int(item)))
            result.extend(_version_values(item, f"{path}.{key}"))
    elif isinstance(value, list):
        for index, item in enumerate(value):
            result.extend(_version_values(item, f"{path}[{index}]"))
    return result


def _mapping(value: object) -> dict[str, object]:
    if not isinstance(value, dict):
        raise ValueError("expected JSON object")
    return value


def _list(value: object) -> list[object]:
    if not isinstance(value, list):
        raise ValueError("expected JSON array")
    return value


def _text(value: object) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError("expected non-empty text")
    return value


def _identifier(value: object) -> str:
    text = _text(value)
    if _IDENTIFIER_RE.fullmatch(text) is None:
        raise ValueError("invalid identifier")
    return text


def _uuid(value: object) -> str:
    text = _text(value)
    if _UUID_RE.fullmatch(text) is None:
        raise ValueError("invalid UUID-like identifier")
    return text


def _positive_int(value: object) -> int:
    if type(value) is not int or not 0 < value <= _MAX_U64:
        raise ValueError("expected positive integer")
    return value


def _optional_positive_int(value: object) -> int | None:
    if value is None:
        return None
    return _positive_int(value)


def _decimal(value: object) -> str:
    if not isinstance(value, str):
        raise ValueError("decimal fields must be strings")
    try:
        parsed = Decimal(value)
    except (InvalidOperation, ValueError) as error:
        raise ValueError("invalid decimal") from error
    if not parsed.is_finite() or format(parsed, "f") != value or parsed.as_tuple().exponent < -18:
        raise ValueError("decimal is not canonical 18-place fixed point text")
    return format(parsed.quantize(Decimal("0.000000000000000001")), "f")


def _optional_decimal(value: object) -> str | None:
    if value is None:
        return None
    return _decimal(value)

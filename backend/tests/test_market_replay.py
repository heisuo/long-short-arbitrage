from __future__ import annotations

from decimal import Decimal
import json
from pathlib import Path

import pytest

from app.services.market_replay import replay_events
from app.services.gate_stream_protocol import decode_public_market_message


CAPTURE = Path(__file__).parent / "fixtures" / "live_group_market_capture.ndjson"


@pytest.mark.asyncio
async def test_replay_preserves_order_and_scales_offsets(tmp_path) -> None:
    path = tmp_path / "capture.ndjson"
    path.write_text(
        '{"received_offset_ms":0,"raw":"a"}\n'
        '{"received_offset_ms":40,"raw":"b"}\n',
        encoding="utf-8",
    )

    rows = [item async for item in replay_events(path, Decimal("2"))]

    assert [item.raw for item in rows] == ["a", "b"]
    assert [item.replay_offset_ms for item in rows] == [0, 20]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "row",
    [
        '{"received_offset_ms":true,"raw":"a"}',
        '{"received_offset_ms":0,"raw":123}',
    ],
)
async def test_replay_rejects_noncanonical_rows(tmp_path, row: str) -> None:
    path = tmp_path / "capture.ndjson"
    path.write_text(row + "\n", encoding="utf-8")

    with pytest.raises(ValueError):
        _ = [item async for item in replay_events(path, Decimal("1"))]


def test_capture_fixture_is_public_secret_free_and_spans_sixty_seconds() -> None:
    text = CAPTURE.read_text(encoding="utf-8")
    lowered = text.lower()
    for forbidden in (
        "futures.orders",
        "futures.usertrades",
        "futures.positions",
        "api_key",
        "user_id",
        "order_id",
    ):
        assert forbidden not in lowered

    rows = [json.loads(line) for line in text.splitlines()]
    assert rows[0]["received_offset_ms"] == 0
    assert rows[-1]["received_offset_ms"] == 60_000
    assert len(rows) >= 3_000
    assert len(rows) / 60 >= 50
    contracts = {
        event.contract
        for row in rows
        for event in decode_public_market_message(row["raw"])
    }
    assert contracts == {"BNB_USDT", "CRCLX_USDT", "RKLB_USDT", "SOXL_USDT"}

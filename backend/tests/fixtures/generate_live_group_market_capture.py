"""Regenerate the deterministic, sanitized 50 Hz public-market capture."""

from __future__ import annotations

import json
from pathlib import Path


CONTRACTS = ("SOXL_USDT", "BNB_USDT", "CRCLX_USDT", "RKLB_USDT")
BASE_TIME_MS = 1_786_330_923_000
DESTINATION = Path(__file__).with_name("live_group_market_capture.ndjson")


def _raw_message(index: int, offset_ms: int) -> str:
    contract = CONTRACTS[(index // 2) % len(CONTRACTS)]
    timestamp_ms = BASE_TIME_MS + offset_ms
    timestamp_seconds = timestamp_ms // 1_000
    price = "99.00" if offset_ms < 30_000 else "101.00"
    if index % 2 == 0:
        payload = {
            "time": timestamp_seconds,
            "time_ms": timestamp_ms,
            "channel": "futures.trades",
            "event": "update",
            "result": [
                {
                    "size": "1",
                    "id": index + 1,
                    "create_time": timestamp_seconds,
                    "create_time_ms": timestamp_ms,
                    "price": price,
                    "contract": contract,
                }
            ],
        }
    else:
        middle = 99 if offset_ms < 30_000 else 101
        payload = {
            "time": timestamp_seconds,
            "time_ms": timestamp_ms,
            "channel": "futures.book_ticker",
            "event": "update",
            "result": {
                "t": timestamp_ms,
                "u": index + 1,
                "s": contract,
                "b": f"{middle - 0.01:.2f}",
                "B": "1",
                "a": f"{middle + 0.01:.2f}",
                "A": "1",
            },
        }
    return json.dumps(payload, separators=(",", ":"))


def main() -> None:
    lines = []
    for index, offset_ms in enumerate(range(0, 60_001, 20)):
        row = {
            "received_offset_ms": offset_ms,
            "raw": _raw_message(index, offset_ms),
        }
        lines.append(json.dumps(row, separators=(",", ":")))
    DESTINATION.write_text("\n".join(lines) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()

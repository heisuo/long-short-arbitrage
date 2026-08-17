"""Explicitly bounded live SOXL lifecycle smoke using the durable order path."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from decimal import Decimal

from app.cli.testnet_smoke import SmokeCliError, SmokeOptions, execute_smoke, parse_smoke_args
from app.core.config import get_settings
from app.core.database import Database
from app.core.security import SecretBox
from app.services.execution_authority import build_execution_authority


async def _run(options: SmokeOptions) -> int:
    settings = get_settings()
    authority = build_execution_authority(settings)
    if authority.mode != "live":
        raise SmokeCliError("live smoke requires EXECUTION_MODE=live")
    if options.symbol != "SOXL_USDT" or options.max_contracts != Decimal("7"):
        raise SmokeCliError("live smoke is fixed to SOXL_USDT and max 7 contracts")
    if options.max_notional_usdt != Decimal("11"):
        raise SmokeCliError("live smoke max notional must equal 11 USDT")
    authority.assert_strategy(
        environment="live", contract="SOXL_USDT", leverage=Decimal("20"),
        base_margin_usdt=Decimal("0.5"),
    )
    authority.assert_order(
        environment="live", contract="SOXL_USDT", order_contracts=Decimal("7"),
        projected_margin_usdt=Decimal("0.5"),
    )
    database = Database(settings.database_url)
    box = SecretBox(settings.app_master_key)
    for side in ("long", "short"):
        code = await execute_smoke(
            replace(options, side=side),
            database=database,
            secret_box=box,
            execution_authority=authority,
        )
        if code != 0:
            return code
    return 0


def main() -> int:
    return asyncio.run(_run(parse_smoke_args()))


if __name__ == "__main__":
    raise SystemExit(main())

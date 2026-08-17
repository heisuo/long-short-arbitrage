"""Fail-closed Gate TestNet smoke command.

The command defaults to a read-only inspection.  Its execution workflow is
implemented behind explicit, independently validated write gates.
"""

from __future__ import annotations

import argparse
import asyncio
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, localcontext
import re
import secrets
from typing import Callable, Sequence

import httpx

from app.core.database import Database
from app.core.security import SecretBox
from app.models import ApiConnection, StrategyConfig
from app.services.connections import parse_allowed_contracts
from app.services.execution_repository import ExecutionRepository
from app.domain.execution.pricing import round_trigger_price
from app.services.gate_client import GateApiError, GateOutcomeUnknown
from app.services.gate_trading_client import GateFuturesContract, GateLatestTrade
from app.services.gate_trading_client import (
    GateOrdinaryOrderCoordinator,
    GatePriceOrderCoordinator,
    GatePreflightBlocked,
    GateTradingPreflight,
    build_gate_trading_client,
)
from app.services.order_reconciler import (
    OrderReconciler,
    OrdinaryCreateRequest,
)


_CONTRACT_RE = re.compile(r"[A-Z0-9]{2,20}_[A-Z0-9]{2,20}\Z")
_MAX_SMOKE_SLIPPAGE = Decimal("0.05")


class SmokeCliError(ValueError):
    """The requested smoke operation is not explicitly and safely authorized."""


class SmokeManualRecovery(RuntimeError):
    """Automatic Gate writes must stop and the durable audit trail be inspected."""

    def __init__(self, code: str, *, halt_gate_writes: bool = True) -> None:
        self.code = code
        self.halt_gate_writes = halt_gate_writes
        super().__init__(code)


@dataclass(frozen=True)
class SmokeOptions:
    connection_id: int
    strategy_id: int
    execute: bool
    yes: bool
    symbol: str | None
    side: str
    max_contracts: Decimal | None
    max_notional_usdt: Decimal | None
    max_quote_age_seconds: Decimal
    max_slippage: Decimal


@dataclass(frozen=True)
class SmokeRiskPlan:
    contracts: Decimal
    notional_usdt: Decimal
    market_order_slip_ratio: Decimal


def _positive_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("must be a positive integer") from error
    if str(parsed) != value or parsed <= 0:
        raise argparse.ArgumentTypeError("must be a canonical positive integer")
    return parsed


def _positive_decimal(value: str) -> Decimal:
    try:
        parsed = Decimal(value)
    except InvalidOperation as error:
        raise argparse.ArgumentTypeError("must be an exact decimal") from error
    if not parsed.is_finite() or parsed <= 0:
        raise argparse.ArgumentTypeError("must be a finite positive decimal")
    return parsed


def _slippage(value: str) -> Decimal:
    parsed = _positive_decimal(value)
    if parsed > _MAX_SMOKE_SLIPPAGE:
        raise argparse.ArgumentTypeError("must not exceed 0.05")
    return parsed


def _symbol(value: str) -> str:
    if _CONTRACT_RE.fullmatch(value) is None:
        raise argparse.ArgumentTypeError("must be a canonical Gate contract")
    return value


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m app.cli.testnet_smoke",
        description="Read-only by default; explicitly gated minimal Gate TestNet smoke.",
    )
    parser.add_argument("--connection-id", required=True, type=_positive_int)
    parser.add_argument("--strategy-id", required=True, type=_positive_int)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--yes", action="store_true")
    parser.add_argument("--symbol", type=_symbol)
    parser.add_argument("--side", choices=("long", "short"), default="long")
    parser.add_argument("--max-contracts", type=_positive_decimal)
    parser.add_argument("--max-notional-usdt", type=_positive_decimal)
    parser.add_argument(
        "--max-quote-age-seconds", type=_positive_decimal, default=Decimal("5")
    )
    parser.add_argument("--max-slippage", type=_slippage, default=Decimal("0.01"))
    return parser


def parse_smoke_args(argv: Sequence[str] | None = None) -> SmokeOptions:
    parsed = build_parser().parse_args(argv)
    if parsed.execute:
        for flag, value in (
            ("--yes", parsed.yes),
            ("--symbol", parsed.symbol),
            ("--max-contracts", parsed.max_contracts),
            ("--max-notional-usdt", parsed.max_notional_usdt),
        ):
            if not value:
                raise SmokeCliError(f"executing TestNet smoke requires {flag}")
        if (
            parsed.max_quote_age_seconds
            != parsed.max_quote_age_seconds.to_integral_value()
            or parsed.max_quote_age_seconds > Decimal("300")
        ):
            raise SmokeCliError(
                "--max-quote-age-seconds must be an integer from 1 through 300"
            )
    return validate_smoke_options(SmokeOptions(
        connection_id=parsed.connection_id,
        strategy_id=parsed.strategy_id,
        execute=parsed.execute,
        yes=parsed.yes,
        symbol=parsed.symbol,
        side=parsed.side,
        max_contracts=parsed.max_contracts,
        max_notional_usdt=parsed.max_notional_usdt,
        max_quote_age_seconds=parsed.max_quote_age_seconds,
        max_slippage=parsed.max_slippage,
    ))


def validate_smoke_options(options: SmokeOptions) -> SmokeOptions:
    """Recheck every write gate at the callable boundary, not only argparse."""

    if not isinstance(options, SmokeOptions):
        raise SmokeCliError("smoke options are invalid")
    if (
        type(options.connection_id) is not int
        or options.connection_id <= 0
        or type(options.strategy_id) is not int
        or options.strategy_id <= 0
        or type(options.execute) is not bool
        or type(options.yes) is not bool
        or options.side not in {"long", "short"}
    ):
        raise SmokeCliError("smoke option identity is invalid")
    for name, value in (
        ("max_quote_age_seconds", options.max_quote_age_seconds),
        ("max_slippage", options.max_slippage),
    ):
        if not isinstance(value, Decimal) or not value.is_finite() or value <= 0:
            raise SmokeCliError(f"{name} is invalid")
    if options.max_slippage > _MAX_SMOKE_SLIPPAGE:
        raise SmokeCliError("max_slippage exceeds the smoke safety bound")
    if options.execute:
        if options.yes is not True:
            raise SmokeCliError("executing TestNet smoke requires --yes")
        if options.symbol is None or _CONTRACT_RE.fullmatch(options.symbol) is None:
            raise SmokeCliError("executing TestNet smoke requires --symbol")
        for name, value in (
            ("max_contracts", options.max_contracts),
            ("max_notional_usdt", options.max_notional_usdt),
        ):
            if not isinstance(value, Decimal) or not value.is_finite() or value <= 0:
                raise SmokeCliError(f"executing TestNet smoke requires {name}")
        if (
            options.max_quote_age_seconds
            != options.max_quote_age_seconds.to_integral_value()
            or options.max_quote_age_seconds > Decimal("300")
        ):
            raise SmokeCliError(
                "max_quote_age_seconds must be an integer from 1 through 300"
            )
    return options


def calculate_smoke_risk(
    options: SmokeOptions,
    contract: GateFuturesContract,
    latest: GateLatestTrade,
    *,
    now: datetime,
) -> SmokeRiskPlan:
    """Calculate the one permitted minimum-size smoke exposure or fail closed."""

    if not options.execute or options.symbol is None:
        raise SmokeCliError("risk calculation requires an explicitly authorized execute")
    if contract.name != options.symbol or latest.contract != options.symbol:
        raise SmokeCliError("contract identity conflicts with the requested symbol")
    if contract.status != "trading":
        raise SmokeCliError("contract is not in trading status")
    if contract.enable_decimal:
        raise SmokeCliError("decimal contract sizing is not supported by this smoke")
    if contract.quanto_multiplier is None or contract.quanto_multiplier <= 0:
        raise SmokeCliError("contract multiplier is unproven")
    if contract.order_size_min is None or contract.order_size_min <= 0:
        raise SmokeCliError("contract minimum order size is unproven")
    if contract.order_size_min != contract.order_size_min.to_integral_value():
        raise SmokeCliError("decimal minimum order size is unsupported")
    if (
        contract.market_order_slip_ratio is None
        or contract.market_order_slip_ratio <= 0
    ):
        raise SmokeCliError("contract slippage limit is unproven")
    if options.max_contracts is None or contract.order_size_min > options.max_contracts:
        raise SmokeCliError("minimum contract quantity exceeds --max-contracts")
    if options.max_slippage > contract.market_order_slip_ratio:
        raise SmokeCliError("requested slippage exceeds the contract slippage limit")
    if now.tzinfo is None or now.utcoffset() is None:
        raise SmokeCliError("risk clock must be timezone-aware")
    occurred = latest.occurred_at
    if occurred.tzinfo is None or occurred.utcoffset() is None:
        raise SmokeCliError("latest quote time is unproven")
    age = now.astimezone(timezone.utc) - occurred.astimezone(timezone.utc)
    age_microseconds = (
        age.days * 86_400_000_000
        + age.seconds * 1_000_000
        + age.microseconds
    )
    if age_microseconds < 0:
        raise SmokeCliError("latest quote is in the future")
    if Decimal(age_microseconds) > options.max_quote_age_seconds * Decimal(1_000_000):
        raise SmokeCliError("latest quote is stale")
    if latest.price <= 0:
        raise SmokeCliError("latest quote price is invalid")
    with localcontext() as context:
        context.prec = 80
        reference_notional = (
            contract.order_size_min * contract.quanto_multiplier * latest.price
        )
        notional = reference_notional * (Decimal("1") + options.max_slippage)
    if notional <= 0 or notional > (options.max_notional_usdt or Decimal("0")):
        raise SmokeCliError("minimum order notional exceeds --max-notional-usdt")
    return SmokeRiskPlan(
        contracts=contract.order_size_min,
        notional_usdt=notional,
        market_order_slip_ratio=options.max_slippage,
    )


async def execute_smoke(
    options: SmokeOptions,
    *,
    database: Database,
    secret_box: SecretBox,
    http_client: httpx.AsyncClient | None = None,
    emit: Callable[[str], None] = print,
    now: Callable[[], datetime] | None = None,
    holder_id: str | None = None,
    reraise_unexpected: bool = False,
    execution_authority=None,
) -> int:
    """Execute one dry-run inspection or the explicitly gated smoke workflow."""

    options = validate_smoke_options(options)
    if not isinstance(database, Database) or not isinstance(secret_box, SecretBox):
        raise SmokeCliError("database and installation secret are required")
    if not callable(emit):
        raise SmokeCliError("summary emitter is invalid")
    with database.session() as session:
        connection = session.get(ApiConnection, options.connection_id)
        strategy = session.get(StrategyConfig, options.strategy_id)
        if connection is None or strategy is None:
            raise SmokeCliError("connection or strategy was not found")
        if strategy.api_connection_id != connection.id:
            raise SmokeCliError("strategy does not belong to the connection")
        expected_environment = (
            "testnet" if execution_authority is None else execution_authority.mode
        )
        if (
            connection.environment != expected_environment
            or connection.purpose != "trading"
            or connection.status != "valid"
        ):
            raise SmokeCliError("connection is not valid TestNet trading")
        symbol = strategy.symbol
        if options.symbol is not None and options.symbol != symbol:
            raise SmokeCliError("explicit symbol conflicts with the strategy")
        if strategy.settle != "usdt" or symbol not in parse_allowed_contracts(
            connection.allowed_contracts_json
        ):
            raise SmokeCliError("strategy contract is outside the connection scope")
        leverage = Decimal(strategy.leverage)
        if (
            not leverage.is_finite()
            or leverage != leverage.to_integral_value()
            or not Decimal("1") <= leverage <= Decimal("100")
        ):
            raise SmokeCliError("strategy leverage is outside supported bounds")
        leverage = Decimal(int(leverage))

    now = now or (lambda: datetime.now(timezone.utc))
    repository = ExecutionRepository(
        database, clock=now, execution_authority=execution_authority
    )
    client = build_gate_trading_client(
        repository,
        secret_box,
        options.connection_id,
        http_client=http_client,
        execution_authority=execution_authority,
    )
    try:
        if options.execute:
            return await _execute_write_smoke(
                options,
                repository=repository,
                client=client,
                connection=connection,
                strategy=strategy,
                symbol=symbol,
                leverage=leverage,
                emit=emit,
                now=now,
                holder_id=holder_id,
                reraise_unexpected=reraise_unexpected,
            )
        snapshot = await client.snapshot("usdt", symbol)
        await client.get_latest_trade("usdt", symbol)
        ready = True
        try:
            GateTradingPreflight.validate_startup_snapshot(
                snapshot, target_leverage=leverage
            )
        except GatePreflightBlocked:
            ready = False
        summary = {
            "contract_status": snapshot.contract.status,
            "environment": connection.environment,
            "mode": "dry_run",
            "ordinary_open_orders": len(snapshot.ordinary_orders),
            "position_records": len(snapshot.positions),
            "preflight_ready": ready,
            "price_open_orders": len(snapshot.price_orders),
            "purpose": connection.purpose,
            "quote_observed": True,
            "symbol": symbol,
        }
        emit(
            json.dumps(
                summary,
                ensure_ascii=True,
                allow_nan=False,
                sort_keys=True,
                separators=(",", ":"),
            )
        )
        return 0 if ready else 2
    finally:
        await client.aclose()


def _require_completed(result):
    if result.status == "completed":
        return result
    raise SmokeManualRecovery(result.code)


async def _record_exact_order_fills(
    *,
    repository: ExecutionRepository,
    client,
    connection_id: int,
    settle: str,
    contract: str,
    gate_order_id: str,
    expected_quantity: Decimal,
) -> None:
    bindings = repository.resolve_fill_order_bindings(
        connection_id, settle, [gate_order_id]
    )
    if len(bindings) != 1:
        raise SmokeManualRecovery("fill_binding_unproven")
    binding = bindings[0]
    validated = []
    for attempt in range(20):
        fills = await client.list_order_fills(settle, contract, gate_order_id)
        validated = [client.validate_fill_for_order(fill, binding) for fill in fills]
        observed_quantity = sum(
            (item["quantity"] for item in validated), Decimal("0")
        )
        if observed_quantity == expected_quantity:
            break
        if observed_quantity > expected_quantity or attempt == 19:
            raise SmokeManualRecovery("fill_quantity_unproven")
        await asyncio.sleep(0.25)
    for item in validated:
        repository.record_fill(**item)


async def _position_quantity(client, contract: str, side: str) -> Decimal:
    positions = await client.list_positions("usdt")
    selected = [
        item
        for item in positions
        if item.contract == contract and item.mode == f"dual_{side}"
    ]
    if len(selected) != 1:
        raise SmokeManualRecovery("position_side_unproven")
    if any(
        item.size != 0
        for item in positions
        if item.contract != contract or item.mode != f"dual_{side}"
    ):
        raise SmokeManualRecovery("unexpected_position_detected")
    return abs(selected[0].size)


async def _cleanup_smoke_position(
    *,
    options: SmokeOptions,
    repository: ExecutionRepository,
    reconciler: OrderReconciler,
    client,
    connection_id: int,
    run_id: int,
    run_version: int,
    cycle_id: int,
    contract: GateFuturesContract,
    symbol: str,
    side: str,
    holder: str,
    key_prefix: str,
    now: Callable[[], datetime],
) -> None:
    remaining = await _position_quantity(client, symbol, side)
    if remaining == 0:
        return
    latest = await client.get_latest_trade("usdt", symbol)
    cleanup_risk = calculate_smoke_risk(options, contract, latest, now=now())
    if remaining != cleanup_risk.contracts:
        raise SmokeManualRecovery("cleanup_quantity_exceeds_smoke_bound")
    close_result = _require_completed(
        await reconciler.submit_ordinary_create(
            OrdinaryCreateRequest(
                run_id=run_id,
                side_cycle_id=cycle_id,
                expected_run_version=run_version,
                operation=f"{side}_close",
                purpose="emergency_close",
                client_tag=f"t-smk{run_id}c",
                requested_quantity=remaining,
                reduce_only=True,
                idempotency_key=f"{key_prefix}:close",
                holder_id=holder,
                market_order_slip_ratio=cleanup_risk.market_order_slip_ratio,
            )
        )
    )
    if close_result.gate_order_id is None:
        raise SmokeManualRecovery("close_order_id_unproven")
    await _record_exact_order_fills(
        repository=repository,
        client=client,
        connection_id=connection_id,
        settle="usdt",
        contract=symbol,
        gate_order_id=close_result.gate_order_id,
        expected_quantity=remaining,
    )
    if await _position_quantity(client, symbol, side) != 0:
        raise SmokeManualRecovery("final_position_not_zero")


async def _execute_account_action(
    *, repository, preflight, connection_id, contract, holder_id, kind, payload, key,
    leverage=None,
):
    action = repository.prepare_account_action(
        connection_id, "usdt", contract, kind, key, payload
    )
    permit = repository.begin_account_action_dispatch(
        action.id,
        holder_id,
        expected_version=action.version,
    )
    if kind == "set_position_mode":
        return await preflight.ensure_dual_mode(permit)
    if kind == "set_leverage" and leverage is not None:
        return await preflight.ensure_dual_cross_leverage(
            permit, target_leverage=leverage
        )
    raise SmokeCliError("account action is incomplete")


async def _execute_write_smoke(
    options: SmokeOptions,
    *,
    repository: ExecutionRepository,
    client,
    connection: ApiConnection,
    strategy: StrategyConfig,
    symbol: str,
    leverage: Decimal,
    emit: Callable[[str], None],
    now: Callable[[], datetime],
    holder_id: str | None,
    reraise_unexpected: bool,
) -> int:
    holder = holder_id or f"smoke-cli-{secrets.token_hex(12)}"
    if not repository.acquire_execution_lease(
        connection.environment,
        connection.account_identity,
        "usdt",
        symbol,
        holder,
        120,
    ):
        raise SmokeCliError("account contract execution lease is unavailable")
    prefix = f"smoke:{holder}"
    preflight = GateTradingPreflight(client, repository)
    run = cycle = None
    price_coordinator = GatePriceOrderCoordinator(client, repository)
    reconciler = OrderReconciler(
        repository=repository,
        ordinary=GateOrdinaryOrderCoordinator(client, repository),
        price=price_coordinator,
        preflight=preflight,
        fill_recovery=None,
    )
    try:
        snapshot = await client.snapshot("usdt", symbol)
        GateTradingPreflight._assert_empty_supported_snapshot(
            snapshot, require_dual=False
        )
        if snapshot.account.position_mode == "single":
            snapshot = await _execute_account_action(
                repository=repository,
                preflight=preflight,
                connection_id=connection.id,
                contract=symbol,
                holder_id=holder,
                kind="set_position_mode",
                payload={"position_mode": "dual"},
                key=f"{prefix}:mode",
            )
        try:
            GateTradingPreflight.validate_startup_snapshot(
                snapshot, target_leverage=leverage
            )
        except GatePreflightBlocked:
            snapshot = await _execute_account_action(
                repository=repository,
                preflight=preflight,
                connection_id=connection.id,
                contract=symbol,
                holder_id=holder,
                kind="set_leverage",
                payload={
                    "leverage": "0",
                    "cross_leverage_limit": str(leverage),
                },
                key=f"{prefix}:leverage",
                leverage=leverage,
            )

        action = repository.prepare_account_action(
            connection.id,
            "usdt",
            symbol,
            "preflight",
            f"{prefix}:preflight",
            {"target_leverage": str(leverage)},
        )
        permit = repository.begin_account_action_dispatch(
            action.id, holder, expected_version=action.version
        )
        proof = await preflight.inspect_startup(
            permit, target_leverage=leverage
        )
        run = repository.create_run_after_preflight(
            strategy.id,
            connection.id,
            action.id,
            holder,
            {
                "leverage": str(leverage),
                "settle": "usdt",
                "smoke": True,
                "symbol": symbol,
            },
            proof=proof,
        )
        cycle = repository.create_side_cycle(run.id, options.side, 1)
        run, cycle = repository.start_smoke_run(
            run.id,
            cycle.id,
            expected_run_version=run.version,
            expected_cycle_version=cycle.version,
        )

        contract = await client.get_contract("usdt", symbol)
        latest = await client.get_latest_trade("usdt", symbol)
        risk = calculate_smoke_risk(options, contract, latest, now=now())
        open_result = _require_completed(
            await reconciler.submit_ordinary_create(
                OrdinaryCreateRequest(
                    run_id=run.id,
                    side_cycle_id=cycle.id,
                    expected_run_version=run.version,
                    operation=f"{options.side}_open",
                    purpose="initial",
                    client_tag=f"t-smk{run.id}o",
                    requested_quantity=risk.contracts,
                    reduce_only=False,
                    idempotency_key=f"{prefix}:open",
                    holder_id=holder,
                    market_order_slip_ratio=risk.market_order_slip_ratio,
                )
            )
        )
        if open_result.gate_order_id is None:
            raise SmokeManualRecovery("open_order_id_unproven")
        await _record_exact_order_fills(
            repository=repository,
            client=client,
            connection_id=connection.id,
            settle="usdt",
            contract=symbol,
            gate_order_id=open_result.gate_order_id,
            expected_quantity=risk.contracts,
        )
        if await _position_quantity(client, symbol, options.side) != risk.contracts:
            raise SmokeManualRecovery("opened_position_unproven")
        latest = await client.get_latest_trade("usdt", symbol)
        calculate_smoke_risk(options, contract, latest, now=now())
        if contract.order_price_round is None:
            raise SmokeManualRecovery(
                "contract_price_tick_unproven", halt_gate_writes=False
            )
        with localcontext() as context:
            context.prec = 80
            raw_trigger = latest.price * (
                Decimal("0.5") if options.side == "long" else Decimal("1.5")
            )
        trigger = round_trigger_price(
            raw_trigger,
            contract.order_price_round,
            rule="lte" if options.side == "long" else "gte",
        )
        prepared_price = repository.prepare_price_order_create(
            run.id,
            cycle.id,
            expected_run_version=run.version,
            operation=f"{options.side}_take_profit",
            purpose="take_profit",
            client_tag=f"t-smk{run.id}p",
            requested_quantity=risk.contracts,
            trigger_price=trigger,
            # Gate rejects very short trigger lifetimes in live futures.  Use
            # the one-day lifetime from its official price-order example; the
            # smoke cancels the order immediately after proving creation.
            expiration=86400,
            max_trade_age_seconds=int(options.max_quote_age_seconds),
            full_close=False,
            idempotency_key=f"{prefix}:price",
        )
        price_permit = repository.begin_intent_dispatch(
            prepared_price.intent.id,
            prepared_price.order.id,
            holder,
            expected_intent_version=prepared_price.intent.version,
            expected_order_version=prepared_price.order.version,
        )
        try:
            await price_coordinator.create_price_order(price_permit)
        except GateApiError as error:
            await _cleanup_smoke_position(
                options=options,
                repository=repository,
                reconciler=reconciler,
                client=client,
                connection_id=connection.id,
                run_id=run.id,
                run_version=run.version,
                cycle_id=cycle.id,
                contract=contract,
                symbol=symbol,
                side=options.side,
                holder=holder,
                key_prefix=prefix,
                now=now,
            )
            raise SmokeManualRecovery(
                f"gate_price_create_rejected_{error.label}"
            ) from None
        price_route = repository.inspect_order_reconcile_route(
            prepared_price.intent.id, prepared_price.order.id
        )
        if price_route.gate_order_id is None:
            cancel_intent = repository.prepare_price_order_cancel(
                run.id,
                prepared_price.order.id,
                idempotency_key=f"{prefix}:price-cancel",
            )
            cancel_route = repository.inspect_order_reconcile_route(
                cancel_intent.id, prepared_price.order.id
            )
            cancel_permit = repository.begin_intent_dispatch(
                cancel_intent.id,
                prepared_price.order.id,
                holder,
                expected_intent_version=cancel_intent.version,
                expected_order_version=cancel_route.managed_order_version,
            )
            await price_coordinator.cancel_price_order(cancel_permit)
        else:
            child = await client.get_ordinary_order(
                "usdt", symbol, price_route.gate_order_id
            )
            if child.lifecycle_state not in {"filled", "canceled"}:
                raise SmokeManualRecovery("triggered_child_unconfirmed")
            await _record_exact_order_fills(
                repository=repository,
                client=client,
                connection_id=connection.id,
                settle="usdt",
                contract=symbol,
                gate_order_id=price_route.gate_order_id,
                expected_quantity=risk.contracts,
            )

        await _cleanup_smoke_position(
            options=options,
            repository=repository,
            reconciler=reconciler,
            client=client,
            connection_id=connection.id,
            run_id=run.id,
            run_version=run.version,
            cycle_id=cycle.id,
            contract=contract,
            symbol=symbol,
            side=options.side,
            holder=holder,
            key_prefix=prefix,
            now=now,
        )
        run, cycle = repository.finish_smoke_run(
            run.id,
            cycle.id,
            expected_run_version=run.version,
            expected_cycle_version=cycle.version,
            outcome="stopped",
        )
        if not repository.release_execution_lease(
            connection.environment,
            connection.account_identity,
            "usdt",
            symbol,
            holder,
        ):
            raise SmokeManualRecovery("execution_lease_release_failed")
        emit(
            json.dumps(
                {
                    "environment": connection.environment,
                    "mode": "execute",
                    "run_id": run.id,
                    "status": "stopped",
                    "symbol": symbol,
                },
                sort_keys=True,
                separators=(",", ":"),
            )
        )
        return 0
    except SmokeManualRecovery as error:
        if (
            not error.halt_gate_writes
            and run is not None
            and cycle is not None
            and "contract" in locals()
        ):
            try:
                await _cleanup_smoke_position(
                    options=options,
                    repository=repository,
                    reconciler=reconciler,
                    client=client,
                    connection_id=connection.id,
                    run_id=run.id,
                    run_version=run.version,
                    cycle_id=cycle.id,
                    contract=contract,
                    symbol=symbol,
                    side=options.side,
                    holder=holder,
                    key_prefix=prefix,
                    now=now,
                )
            except Exception:
                error = SmokeManualRecovery("cleanup_unconfirmed")
        if run is not None and cycle is not None and run.status == "running":
            repository.finish_smoke_run(
                run.id,
                cycle.id,
                expected_run_version=run.version,
                expected_cycle_version=cycle.version,
                outcome="error",
                error_code=error.code,
            )
        emit(
            json.dumps(
                {
                    "automatic_writes_stopped": True,
                    "code": error.code,
                    "environment": connection.environment,
                    "manual_recovery_required": True,
                    "mode": "execute",
                    "run_id": None if run is None else run.id,
                    "symbol": symbol,
                },
                sort_keys=True,
                separators=(",", ":"),
            )
        )
        return 3
    except Exception as error:
        if reraise_unexpected and not isinstance(error, GateOutcomeUnknown):
            raise
        # No Gate write is attempted after an unclassified/unknown execution error.
        code = (
            "gate_outcome_unknown"
            if isinstance(error, GateOutcomeUnknown)
            else "smoke_exception"
        )
        if run is not None and cycle is not None and run.status == "running":
            repository.finish_smoke_run(
                run.id,
                cycle.id,
                expected_run_version=run.version,
                expected_cycle_version=cycle.version,
                outcome="error",
                error_code=code,
            )
        emit(
            json.dumps(
                {
                    "automatic_writes_stopped": True,
                    "code": code,
                    "environment": connection.environment,
                    "manual_recovery_required": True,
                    "mode": "execute",
                    "run_id": None if run is None else run.id,
                    "symbol": symbol,
                },
                sort_keys=True,
                separators=(",", ":"),
            )
        )
        return 3


def main(argv: Sequence[str] | None = None) -> int:
    from app.core.config import get_settings

    options = parse_smoke_args(argv)
    settings = get_settings()
    database = Database(settings.database_url)
    secret_box = SecretBox(settings.app_master_key)
    return asyncio.run(
        execute_smoke(options, database=database, secret_box=secret_box)
    )


if __name__ == "__main__":
    raise SystemExit(main())

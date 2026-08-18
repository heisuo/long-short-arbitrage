from __future__ import annotations

from decimal import Decimal
from datetime import datetime, timedelta, timezone
from dataclasses import replace
import json
import time

import pytest
import httpx
from cryptography.fernet import Fernet

from app.cli.testnet_smoke import (
    SmokeCliError,
    calculate_smoke_risk,
    execute_smoke,
    parse_smoke_args,
    validate_smoke_options,
)
from app.core.database import Database
from app.core.security import SecretBox
from app.models import ApiConnection, StrategyConfig
from app.services.connections import encode_allowed_contracts, gate_account_identity_hash
from app.services.gate_trading_client import (
    GateFuturesContract,
    GateLatestTrade,
)


NOW = datetime(2026, 8, 9, 8, 0, tzinfo=timezone.utc)


def test_smoke_cli_defaults_to_read_only_dry_run():
    options = parse_smoke_args(
        [
            "--connection-id",
            "7",
            "--strategy-id",
            "11",
        ]
    )

    assert options.connection_id == 7
    assert options.strategy_id == 11
    assert options.execute is False
    assert options.yes is False
    assert options.symbol is None


@pytest.mark.parametrize(
    "forbidden",
    ("--api-key", "--api-secret", "--key", "--secret", "--password"),
)
def test_smoke_cli_never_accepts_credentials_on_command_line(forbidden):
    with pytest.raises(SystemExit):
        parse_smoke_args(
            [
                "--connection-id",
                "7",
                "--strategy-id",
                "11",
                forbidden,
                "do-not-accept-this",
            ]
        )


@pytest.mark.parametrize(
    ("missing", "message"),
    [
        ("--yes", "--yes"),
        ("--symbol", "--symbol"),
        ("--max-contracts", "--max-contracts"),
        ("--max-notional-usdt", "--max-notional-usdt"),
    ],
)
def test_execute_requires_every_explicit_write_gate(missing, message):
    argv = [
        "--connection-id",
        "7",
        "--strategy-id",
        "11",
        "--execute",
        "--yes",
        "--symbol",
        "BTC_USDT",
        "--max-contracts",
        "1",
        "--max-notional-usdt",
        "20",
    ]
    index = argv.index(missing)
    del argv[index : index + (1 if missing == "--yes" else 2)]

    with pytest.raises(SmokeCliError, match=message):
        parse_smoke_args(argv)


def test_execute_parses_exact_decimal_risk_limits_without_float_rounding():
    options = parse_smoke_args(
        [
            "--connection-id",
            "7",
            "--strategy-id",
            "11",
            "--execute",
            "--yes",
            "--symbol",
            "BTC_USDT",
            "--side",
            "short",
            "--max-contracts",
            "1",
            "--max-notional-usdt",
            "20.25",
            "--max-quote-age-seconds",
            "3",
            "--max-slippage",
            "0.01",
        ]
    )

    assert options.side == "short"
    assert options.max_contracts == Decimal("1")
    assert options.max_notional_usdt == Decimal("20.25")
    assert options.max_quote_age_seconds == Decimal("3")
    assert options.max_slippage == Decimal("0.01")


@pytest.mark.parametrize(
    ("flag", "value"),
    [
        ("--connection-id", "0"),
        ("--strategy-id", "-1"),
        ("--symbol", "btc_usdt"),
        ("--max-contracts", "0"),
        ("--max-notional-usdt", "NaN"),
        ("--max-quote-age-seconds", "0"),
        ("--max-slippage", "0.051"),
    ],
)
def test_execute_rejects_noncanonical_or_unsafe_values(flag, value):
    values = {
        "--connection-id": "7",
        "--strategy-id": "11",
        "--symbol": "BTC_USDT",
        "--max-contracts": "1",
        "--max-notional-usdt": "20",
        "--max-quote-age-seconds": "5",
        "--max-slippage": "0.01",
    }
    values[flag] = value
    argv = ["--execute", "--yes"]
    for name, configured in values.items():
        argv.extend((name, configured))

    with pytest.raises((SmokeCliError, SystemExit)):
        parse_smoke_args(argv)


def _execute_options(**overrides):
    values = {
        "max_contracts": Decimal("2"),
        "max_notional_usdt": Decimal("21"),
        "max_quote_age_seconds": Decimal("5"),
        "max_slippage": Decimal("0.01"),
    }
    values.update(overrides)
    argv = [
        "--connection-id",
        "7",
        "--strategy-id",
        "11",
        "--execute",
        "--yes",
        "--symbol",
        "BTC_USDT",
        "--max-contracts",
        str(values["max_contracts"]),
        "--max-notional-usdt",
        str(values["max_notional_usdt"]),
        "--max-quote-age-seconds",
        str(values["max_quote_age_seconds"]),
        "--max-slippage",
        str(values["max_slippage"]),
    ]
    return parse_smoke_args(argv)


def _risk_contract(**overrides):
    values = {
        "name": "BTC_USDT",
        "status": "trading",
        "enable_decimal": False,
        "quanto_multiplier": Decimal("0.001"),
        "order_size_min": Decimal("2"),
        "market_order_slip_ratio": Decimal("0.05"),
    }
    values.update(overrides)
    return GateFuturesContract(**values)


def _latest(**overrides):
    values = {
        "trade_id": "123",
        "contract": "BTC_USDT",
        "price": Decimal("10000"),
        "occurred_at": NOW - timedelta(seconds=1),
    }
    values.update(overrides)
    return GateLatestTrade(**values)


def test_risk_plan_uses_only_exchange_minimum_and_exact_contract_notional():
    plan = calculate_smoke_risk(
        _execute_options(), _risk_contract(), _latest(), now=NOW
    )

    assert plan.contracts == Decimal("2")
    assert plan.notional_usdt == Decimal("20.20")
    assert plan.market_order_slip_ratio == Decimal("0.01")


@pytest.mark.parametrize(
    ("options", "contract", "latest", "message"),
    [
        ({"max_contracts": Decimal("1")}, {}, {}, "contract"),
        ({"max_notional_usdt": Decimal("20.19")}, {}, {}, "notional"),
        ({}, {"quanto_multiplier": None}, {}, "multiplier"),
        ({}, {"order_size_min": None}, {}, "minimum"),
        ({}, {"market_order_slip_ratio": None}, {}, "slippage"),
        ({}, {"enable_decimal": True}, {}, "decimal"),
        ({"max_slippage": Decimal("0.04")}, {"market_order_slip_ratio": Decimal("0.03")}, {}, "slippage"),
        ({}, {}, {"occurred_at": NOW - timedelta(seconds=6)}, "stale"),
        ({}, {}, {"occurred_at": NOW + timedelta(seconds=1)}, "future"),
    ],
)
def test_risk_plan_fails_closed_when_any_bound_is_unproven(
    options, contract, latest, message
):
    with pytest.raises(SmokeCliError, match=message):
        calculate_smoke_risk(
            _execute_options(**options),
            _risk_contract(**contract),
            _latest(**latest),
            now=NOW,
        )


def test_callable_boundary_rechecks_yes_even_without_argparse():
    with pytest.raises(SmokeCliError, match="--yes"):
        validate_smoke_options(replace(_execute_options(), yes=False))


@pytest.mark.asyncio
async def test_default_smoke_is_get_only_and_prints_redacted_summary(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'smoke.db'}")
    database.migrate()
    secret_box = SecretBox(Fernet.generate_key().decode())
    with database.session() as session:
        connection = ApiConnection(
            name="smoke-fixture",
            environment="testnet",
            purpose="trading",
            account_identity=gate_account_identity_hash(secret_box, "123456"),
            allowed_contracts_json=encode_allowed_contracts(["BTC_USDT"]),
            api_key_masked="FIXT••••KEY",
            api_key_encrypted=secret_box.encrypt("fixture-key"),
            api_secret_encrypted=secret_box.encrypt("fixture-secret"),
            status="valid",
        )
        strategy = StrategyConfig(
            name="smoke-strategy",
            connection=connection,
            symbol="BTC_USDT",
            settle="usdt",
            leverage=Decimal("20"),
        )
        session.add(strategy)
        session.commit()
        connection_id = connection.id
        strategy_id = strategy.id

    methods = []

    def handler(request: httpx.Request) -> httpx.Response:
        methods.append(request.method)
        path = request.url.path
        if path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": 1_786_243_200_000})
        if path.endswith("/futures/usdt/accounts"):
            return httpx.Response(
                200,
                json={"margin_mode": 0, "position_mode": "dual", "enable_credit": False},
            )
        if path.endswith("/futures/usdt/positions"):
            return httpx.Response(
                200,
                json=[
                    {
                        "contract": "BTC_USDT",
                        "mode": mode,
                        "size": "0",
                        "pos_margin_mode": "cross",
                        "leverage": "0",
                        "cross_leverage_limit": "20",
                        "lever": "20",
                    }
                    for mode in ("dual_long", "dual_short")
                ],
            )
        if path.endswith("/futures/usdt/orders") or path.endswith(
            "/futures/usdt/price_orders"
        ):
            return httpx.Response(200, json=[])
        if path.endswith("/futures/usdt/contracts/BTC_USDT"):
            return httpx.Response(
                200,
                json={
                    "name": "BTC_USDT",
                    "status": "trading",
                    "enable_decimal": False,
                    "quanto_multiplier": "0.001",
                    "order_size_min": "1",
                    "market_order_slip_ratio": "0.05",
                },
            )
        if path.endswith("/futures/usdt/trades"):
            return httpx.Response(
                200,
                json=[
                    {
                        "id": 123,
                        "contract": "BTC_USDT",
                        "price": "10000",
                        "size": 1,
                        "create_time": 1_786_243_199,
                    }
                ],
            )
        raise AssertionError(f"unexpected request: {request.url}")

    output = []
    options = parse_smoke_args(
        [
            "--connection-id",
            str(connection_id),
            "--strategy-id",
            str(strategy_id),
        ]
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        result = await execute_smoke(
            options,
            database=database,
            secret_box=secret_box,
            http_client=client,
            emit=output.append,
        )

    assert result == 0
    assert methods and set(methods) == {"GET"}
    summary = json.loads(output[-1])
    assert summary == {
        "contract_status": "trading",
        "environment": "testnet",
        "mode": "dry_run",
        "ordinary_open_orders": 0,
        "position_records": 2,
        "preflight_ready": True,
        "price_open_orders": 0,
        "purpose": "trading",
        "quote_observed": True,
        "symbol": "BTC_USDT",
    }
    rendered = output[-1]
    assert "fixture-key" not in rendered
    assert "fixture-secret" not in rendered
    assert "10000" not in rendered


@pytest.mark.parametrize(
    "scenario",
    ("open_then_cancel", "delayed_fill", "price_rejected", "timeout", "triggered"),
)
@pytest.mark.asyncio
async def test_execute_smoke_runs_minimum_open_price_cancel_and_reduce_only_cleanup(
    tmp_path,
    scenario,
):
    database = Database(f"sqlite:///{tmp_path / 'execute-smoke.db'}")
    database.migrate()
    secret_box = SecretBox(Fernet.generate_key().decode())
    with database.session() as session:
        connection = ApiConnection(
            name="execute-smoke-fixture",
            environment="testnet",
            purpose="trading",
            account_identity=gate_account_identity_hash(secret_box, "123456"),
            allowed_contracts_json=encode_allowed_contracts(["BTC_USDT"]),
            api_key_masked="FIXT••••KEY",
            api_key_encrypted=secret_box.encrypt("fixture-key"),
            api_secret_encrypted=secret_box.encrypt("fixture-secret"),
            status="valid",
        )
        strategy = StrategyConfig(
            name="execute-smoke-strategy",
            connection=connection,
            symbol="BTC_USDT",
            settle="usdt",
            leverage=Decimal("20"),
        )
        session.add(strategy)
        session.commit()
        connection_id = connection.id
        strategy_id = strategy.id

    state = {
        "position": 0,
        "price_status": "open",
        "ordinary_posts": 0,
        "price_posts": 0,
        "price_deletes": 0,
        "order_tags": {},
        "fill_reads": {},
    }

    def ordinary(order_id, tag, size, reduce_only):
        return {
            "id": order_id,
            "text": tag,
            "contract": "BTC_USDT",
            "size": str(size),
            "left": "0",
            "price": "0",
            "tif": "ioc",
            "is_reduce_only": reduce_only,
            "status": "finished",
            "finish_as": "filled",
        }

    def price_order():
        canceled = state["price_status"] == "canceled"
        triggered = state["price_status"] == "triggered"
        return {
            "id": 3001,
            "id_string": "3001",
            "create_time": int(NOW.timestamp()),
            "initial": {
                "contract": "BTC_USDT",
                "size": -1,
                "price": "0",
                "tif": "ioc",
                "reduce_only": True,
            },
            "trigger": {
                "strategy_type": 0,
                "price_type": 0,
                "price": "5000",
                "rule": 2,
                "expiration": 86400,
            },
            "trade_id": 4001 if triggered else 0,
            "status": "finished" if canceled or triggered else "open",
            "finish_as": "succeeded" if triggered else ("cancelled" if canceled else ""),
            "reason": "",
            "order_type": "plan-close-long-position",
        }

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        if path.endswith("/futures/usdt/accounts"):
            return httpx.Response(200, json={"margin_mode": 0, "position_mode": "dual", "enable_credit": False})
        if path.endswith("/futures/usdt/positions"):
            return httpx.Response(
                200,
                json=[
                    {
                        "contract": "BTC_USDT",
                        "mode": "dual_long",
                        "size": str(state["position"]),
                        "pos_margin_mode": "cross",
                        "leverage": "0",
                        "cross_leverage_limit": "20",
                        "lever": "20",
                    },
                    {
                        "contract": "BTC_USDT",
                        "mode": "dual_short",
                        "size": "0",
                        "pos_margin_mode": "cross",
                        "leverage": "0",
                        "cross_leverage_limit": "20",
                        "lever": "20",
                    },
                ],
            )
        if path.endswith("/futures/usdt/contracts/BTC_USDT"):
            return httpx.Response(
                200,
                json={
                    "name": "BTC_USDT",
                    "status": "trading",
                    "enable_decimal": False,
                    "quanto_multiplier": "0.001",
                    "order_size_min": "1",
                    "market_order_slip_ratio": "0.05",
                    "order_price_round": "0.1",
                },
            )
        if path.endswith("/futures/usdt/trades"):
            return httpx.Response(
                200,
                json=[{"id": 123, "contract": "BTC_USDT", "price": "10000", "size": 1, "create_time": int(NOW.timestamp())}],
            )
        if path.endswith("/futures/usdt/orders") and request.method == "POST":
            body = json.loads(request.content)
            assert body["market_order_slip_ratio"] == "0.01"
            state["ordinary_posts"] += 1
            order_id = 1000 + state["ordinary_posts"]
            state["order_tags"][str(order_id)] = (body["text"], body["size"], body["reduce_only"])
            state["position"] = 0 if body["reduce_only"] else 1
            return httpx.Response(200, json=ordinary(order_id, body["text"], body["size"], body["reduce_only"]))
        if path.endswith("/futures/usdt/orders/4001"):
            return httpx.Response(200, json=ordinary(4001, "t-trigger-child", -1, True))
        if path.endswith("/futures/usdt/my_trades"):
            order_id = request.url.params["order"]
            state["fill_reads"][order_id] = state["fill_reads"].get(order_id, 0) + 1
            if scenario == "delayed_fill" and state["fill_reads"][order_id] == 1:
                return httpx.Response(200, json=[])
            tag, size, reduce_only = state["order_tags"][order_id]
            return httpx.Response(
                200,
                json=[{
                    "id": str(8000 + int(order_id)),
                    "trade_id": str(8000 + int(order_id)),
                    "order_id": order_id,
                    "contract": "BTC_USDT",
                    "text": tag,
                    "size": size,
                    "close_size": size if reduce_only else "0",
                    "price": "10000",
                    "fee": "-0.01",
                    "create_time": int(NOW.timestamp()),
                }],
            )
        if path.endswith("/futures/usdt/price_orders") and request.method == "POST":
            state["price_posts"] += 1
            body = json.loads(request.content)
            assert body["initial"]["reduce_only"] is True
            assert body["trigger"]["rule"] == 2
            assert body["trigger"]["price"] == "5000"
            if scenario == "timeout":
                raise httpx.ReadTimeout("fixture timeout", request=request)
            if scenario == "price_rejected":
                return httpx.Response(
                    400,
                    json={"label": "POSITION_NOT_FOUND", "message": "rejected"},
                )
            if scenario == "triggered":
                state["price_status"] = "triggered"
                state["position"] = 0
                state["order_tags"]["4001"] = ("t-trigger-child", "-1", True)
            return httpx.Response(200, json={"id": 3001, "id_string": "3001"})
        if path.endswith("/futures/usdt/price_orders/3001"):
            if request.method == "DELETE":
                state["price_deletes"] += 1
                state["price_status"] = "canceled"
            return httpx.Response(200, json=price_order())
        if path.endswith("/futures/usdt/orders") or path.endswith("/futures/usdt/price_orders"):
            return httpx.Response(200, json=[])
        raise AssertionError(f"unexpected request: {request.method} {request.url}")

    options = parse_smoke_args([
        "--connection-id", str(connection_id),
        "--strategy-id", str(strategy_id),
        "--execute", "--yes", "--symbol", "BTC_USDT",
        "--max-contracts", "1", "--max-notional-usdt", "10.1",
        "--max-quote-age-seconds", "5", "--max-slippage", "0.01",
    ])
    output = []
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        result = await execute_smoke(
            options,
            database=database,
            secret_box=secret_box,
            http_client=client,
            emit=output.append,
            now=lambda: NOW,
            holder_id="smoke-test-holder",
            reraise_unexpected=True,
        )

    if scenario == "timeout":
        assert result == 3
        assert state["ordinary_posts"] == 1
        assert state["price_posts"] == 1
        assert state["price_deletes"] == 0
        assert state["position"] == 1
        with database.session() as session:
            from app.models import StrategyRun

            run = session.query(StrategyRun).one()
            assert run.status == "error"
            assert run.last_error_code == "gate_outcome_unknown"
        return
    if scenario == "price_rejected":
        assert result == 3
        assert state["ordinary_posts"] == 2
        assert state["position"] == 0
        summary = json.loads(output[-1])
        assert summary["code"] == "gate_price_create_rejected_POSITION_NOT_FOUND"
        return
    assert result == 0, (output, state)
    assert state["ordinary_posts"] == (1 if scenario == "triggered" else 2)
    assert state["price_posts"] == 1
    assert state["price_deletes"] == (0 if scenario == "triggered" else 1)
    assert state["position"] == 0
    with database.session() as session:
        from app.models import ExecutionFill, ManagedOrder, SideCycle, StrategyRun

        run = session.query(StrategyRun).one()
        cycle = session.query(SideCycle).one()
        assert run.status == "stopped"
        assert cycle.status == "complete"
        assert session.query(ManagedOrder).count() == (2 if scenario == "triggered" else 3)
        assert session.query(ExecutionFill).count() == 2

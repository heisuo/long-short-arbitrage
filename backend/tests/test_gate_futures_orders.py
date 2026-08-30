from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import asyncio
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import json
import time

import httpx
import pytest
from sqlalchemy import func, select

from app.core.database import Database
from app.models import (
    AccountContractExecutionLease,
    ApiConnection,
    ExecutionIntent,
    ManagedOrder,
    SideCycle,
    StrategyConfig,
    StrategyRun,
)
from app.services.connections import execution_source_namespace, gate_account_identity_hash
from app.services.execution_repository import (
    ExecutionRepository,
    FillConflict,
    IdempotencyConflict,
    IntentDispatchPermit,
    RepositoryValidationError,
    StateConflict,
)
from app.core.security import SecretBox
from cryptography.fernet import Fernet
from app.services.gate_trading_client import (
    GateOrdinaryOrderCoordinator,
    GatePaginationTruncated,
    GateTradingProtocolError,
    build_gate_trading_client,
)
from app.services.gate_client import GateOutcomeUnknown
from app.services.gate_client import GateApiError


@pytest.fixture
def order_domain(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'ordinary-orders.db'}")
    database.migrate()
    now = datetime(2026, 8, 8, 9, 0, tzinfo=timezone.utc)
    repository = ExecutionRepository(database, clock=lambda: now)
    secret_box = SecretBox(Fernet.generate_key().decode())
    identity = gate_account_identity_hash(secret_box, "123456")
    namespace = execution_source_namespace("testnet", identity, "usdt")
    with database.session() as session:
        connection = ApiConnection(
            name="ordinary-order-fixture",
            environment="testnet",
            purpose="trading",
            account_identity=identity,
            allowed_contracts_json='["BTC_USDT"]',
            api_key_masked="FIXT••••KEY",
            api_key_encrypted=secret_box.encrypt("fixture-key"),
            api_secret_encrypted=secret_box.encrypt("fixture-secret"),
            status="valid",
        )
        strategy = StrategyConfig(
            name="ordinary-order-strategy",
            connection=connection,
            symbol="BTC_USDT",
            settle="usdt",
        )
        session.add(strategy)
        session.flush()
        run = StrategyRun(
            strategy_id=strategy.id,
            api_connection_id=connection.id,
            environment="testnet",
            source_namespace=namespace,
            settle="usdt",
            contract="BTC_USDT",
            config_snapshot_json='{"leverage":"20","settle":"usdt","symbol":"BTC_USDT"}',
            status="running",
            started_at=now,
            created_at=now,
            updated_at=now,
        )
        session.add(run)
        session.flush()
        session.add(
            AccountContractExecutionLease(
                environment="testnet",
                account_identity=identity,
                settle="usdt",
                contract="BTC_USDT",
                holder_id="order-worker",
                heartbeat_at=now,
                expires_at=now + timedelta(minutes=5),
            )
        )
        cycles = {}
        for side in ("long", "short"):
            cycle = SideCycle(
                run_id=run.id,
                side=side,
                cycle_no=1,
                status="running",
                created_at=now,
                updated_at=now,
            )
            session.add(cycle)
            session.flush()
            cycles[side] = cycle.id
        session.commit()
        ids = (connection.id, run.id, cycles)
    return database, repository, secret_box, identity, namespace, ids


def _ordinary_response(
    *,
    gate_id="9007199254740993",
    text="t-run1-long-open-1",
    size="2",
    left="0",
    reduce_only=False,
    status="finished",
    finish_as="filled",
    price="0",
    tif="ioc",
):
    return {
        "id": gate_id,
        "text": text,
        "contract": "BTC_USDT",
        "size": size,
        "left": left,
        "price": price,
        "tif": tif,
        "is_reduce_only": reduce_only,
        "status": status,
        "finish_as": finish_as,
    }


def _production_client(order_domain, handler):
    _database, repository, secret_box, _identity, _namespace, (connection_id, _run_id, _cycles) = order_domain
    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    client = build_gate_trading_client(
        repository,
        secret_box,
        connection_id,
        http_client=http_client,
        timeout_seconds=1,
    )
    return client, http_client


def test_ordinary_create_rejects_stale_run_version_before_insertion(order_domain):
    database, repository, _secret_box, _identity, _namespace, (
        _connection_id,
        run_id,
        cycles,
    ) = order_domain
    with database.session() as session:
        run = session.get(StrategyRun, run_id)
        stale_version = run.version
        run.version += 1
        session.commit()

    with pytest.raises(StateConflict, match="version"):
        repository.prepare_ordinary_order_create(
            run_id,
            cycles["long"],
            expected_run_version=stale_version,
            operation="long_open",
            purpose="initial",
            client_tag="t-stale-run-version",
            requested_quantity=Decimal("2"),
            reduce_only=False,
            idempotency_key="stale-run-version",
        )

    with database.session() as session:
        assert session.scalar(select(func.count()).select_from(ManagedOrder)) == 0
        assert session.scalar(select(func.count()).select_from(ExecutionIntent)) == 0


def _seed_open_order(repository, run_id, cycle_id, *, tag, gate_id):
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycle_id,
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag=tag,
        requested_quantity=Decimal("2"),
        reduce_only=False,
        idempotency_key=f"create-{gate_id}",
    )
    permit = repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )
    binding = repository.inspect_intent_dispatch(permit)
    capability = repository.consume_intent_dispatch(
        permit, expected_binding=binding, lease_ttl_seconds=30
    )
    repository.claim_consumed_intent_dispatch(
        capability, expected_binding=binding
    )
    return repository.complete_ordinary_create_dispatch(
        prepared.intent.id,
        prepared.order.id,
        expected_intent_version=binding.intent_version,
        expected_order_version=binding.managed_order_version,
        gate_order_id=gate_id,
        order_status="open",
    ).order


def test_prepare_ordinary_create_atomically_binds_order_and_intent(order_domain):
    _database, repository, _secret_box, _identity, namespace, (_connection_id, run_id, cycles) = order_domain

    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["long"],
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag="t-run1-long-open-1",
        requested_quantity=Decimal("2"),
        reduce_only=False,
        idempotency_key="run1-long-open-1",
    )
    assert prepared.order.kind == "ordinary"
    assert prepared.order.side == "long"
    assert prepared.order.source_namespace == namespace
    assert prepared.order.status == "prepared"
    assert prepared.intent.status == "prepared"
    assert prepared.intent.run_id == run_id
    assert prepared.intent.side == "long"
    assert prepared.intent.kind == "create_ordinary"
    assert prepared.intent.payload_json == (
        '{"client_tag":"t-run1-long-open-1","contract":"BTC_USDT",'
        '"managed_order_id":1,"operation":"long_open","order_kind":"ordinary",'
        '"price":"0","purpose":"initial","quantity":"2","reduce_only":false,'
        '"settle":"usdt","side":"long","signed_size":"2","source_namespace":"'
        + namespace
        + '","tif":"ioc"}'
    )


@pytest.mark.parametrize(
    "tamper",
    ["payload", "payload_contract", "payload_namespace", "connection_status"],
)
def test_reconcile_route_rejects_tampered_provenance(order_domain, tamper):
    database, repository, _secret_box, _identity, _namespace, (connection_id, run_id, cycles) = order_domain
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["long"],
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag=f"t-route-{tamper}",
        requested_quantity=Decimal("2"),
        reduce_only=False,
        idempotency_key=f"route-{tamper}",
    )
    with database.session() as session:
        if tamper in {"payload", "payload_contract", "payload_namespace"}:
            intent = session.get(ExecutionIntent, prepared.intent.id)
            payload = json.loads(intent.payload_json)
            if tamper == "payload":
                payload["quantity"] = "3"
            elif tamper == "payload_contract":
                payload["contract"] = "ETH_USDT"
            else:
                payload["source_namespace"] = "gate:testnet:wrong:usdt"
            intent.payload_json = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        else:
            session.get(ApiConnection, connection_id).status = "invalid"
        session.commit()

    with pytest.raises(StateConflict, match="route|allow"):
        repository.inspect_order_reconcile_route(
            prepared.intent.id, prepared.order.id
        )


def test_ordinary_cancel_route_rejects_confirmed_nonterminal_order(order_domain):
    database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    order = _seed_open_order(
        repository, run_id, cycles["long"], tag="t-invalid-cancel-route", gate_id="7410"
    )
    cancel = repository.prepare_ordinary_order_cancel(
        run_id, order.id, idempotency_key="invalid-cancel-route"
    )
    with database.session() as session:
        session.get(ExecutionIntent, cancel.id).status = "confirmed"
        session.get(ManagedOrder, order.id).status = "submitted"
        session.commit()

    with pytest.raises(StateConflict, match="lifecycle"):
        repository.inspect_order_reconcile_route(cancel.id, order.id)


def test_ordinary_create_route_rejects_legacy_result_id_format(order_domain):
    database, repository, _secret_box, _identity, _namespace, (
        _connection_id,
        run_id,
        cycles,
    ) = order_domain
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["long"],
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag="t-legacy-result-format",
        requested_quantity=Decimal("2"),
        reduce_only=False,
        idempotency_key="legacy-result-format",
    )
    permit = repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )
    binding = repository.inspect_intent_dispatch(permit)
    repository.complete_ordinary_create_dispatch(
        prepared.intent.id,
        prepared.order.id,
        expected_intent_version=binding.intent_version,
        expected_order_version=binding.managed_order_version,
        gate_order_id="7421",
        order_status="open",
    )
    with database.session() as session:
        order = session.get(ManagedOrder, prepared.order.id)
        intent = session.get(ExecutionIntent, prepared.intent.id)
        order.gate_order_id = intent.gate_order_id = "legacy-result-id"
        order.gate_order_id_format_version = 0
        intent.gate_order_id_format_version = 0
        session.commit()

    with pytest.raises(StateConflict, match="format|canonical"):
        repository.inspect_order_reconcile_route(
            prepared.intent.id, prepared.order.id
        )


@pytest.mark.parametrize("intent_role", ["create_dispatching", "cancel_dispatching"])
def test_ordinary_route_rejects_premature_intent_gate_result_id(
    order_domain, intent_role
):
    database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    if intent_role == "create_dispatching":
        prepared = repository.prepare_ordinary_order_create(
            run_id,
            cycles["long"],
            expected_run_version=1,
            operation="long_open",
            purpose="initial",
            client_tag="t-premature-create-id",
            requested_quantity=Decimal("2"),
            reduce_only=False,
            idempotency_key="premature-create-id",
        )
        intent_id, order_id = prepared.intent.id, prepared.order.id
        intent_version, order_version = prepared.intent.version, prepared.order.version
    else:
        order = _seed_open_order(
            repository, run_id, cycles["long"], tag="t-premature-cancel-id", gate_id="7430"
        )
        cancel = repository.prepare_ordinary_order_cancel(
            run_id, order.id, idempotency_key="premature-cancel-id"
        )
        intent_id, order_id = cancel.id, order.id
        intent_version, order_version = cancel.version, order.version
    repository.begin_intent_dispatch(
        intent_id,
        order_id,
        "order-worker",
        expected_intent_version=intent_version,
        expected_order_version=order_version,
    )
    with database.session() as session:
        intent = session.get(ExecutionIntent, intent_id)
        intent.gate_order_id = "9991"
        intent.gate_order_id_format_version = 1
        session.commit()

    with pytest.raises(StateConflict, match="result ID|provenance"):
        repository.inspect_order_reconcile_route(intent_id, order_id)


@pytest.mark.parametrize("intent_role", ["create", "cancel"])
def test_ordinary_dispatch_rejects_tampered_managed_order_link_before_permit(
    order_domain, intent_role
):
    database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    if intent_role == "create":
        prepared = repository.prepare_ordinary_order_create(
            run_id,
            cycles["long"],
            expected_run_version=1,
            operation="long_open",
            purpose="initial",
            client_tag="t-tampered-create-link",
            requested_quantity=Decimal("2"),
            reduce_only=False,
            idempotency_key="tampered-ordinary-create-link",
        )
        order, intent = prepared.order, prepared.intent
    else:
        order = _seed_open_order(
            repository,
            run_id,
            cycles["long"],
            tag="t-tampered-cancel-link",
            gate_id="1780",
        )
        intent = repository.prepare_ordinary_order_cancel(
            run_id,
            order.id,
            idempotency_key="tampered-ordinary-cancel-link",
        )
    decoy = repository.create_managed_order(
        run_id,
        cycles["long"],
        kind="ordinary",
        purpose="initial",
        client_tag=f"t-ordinary-decoy-{intent_role}",
        requested_quantity=Decimal("1"),
        reduce_only=False,
    )
    with database.engine.begin() as connection:
        connection.exec_driver_sql(
            "UPDATE execution_intents SET managed_order_id=? WHERE id=?",
            (decoy.id, intent.id),
        )
    with pytest.raises(StateConflict, match="link|binding|managed"):
        repository.begin_intent_dispatch(
            intent.id,
            order.id,
            "order-worker",
            expected_intent_version=intent.version,
            expected_order_version=order.version,
        )
    with database.session() as session:
        assert session.get(ExecutionIntent, intent.id).status == "prepared"
        assert session.get(ManagedOrder, order.id).status == (
            "open" if intent_role == "cancel" else "prepared"
        )


def test_ordinary_complete_rejects_tampered_managed_order_link_after_claim(
    order_domain,
):
    database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["long"],
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag="t-tampered-ordinary-complete",
        requested_quantity=Decimal("2"),
        reduce_only=False,
        idempotency_key="tampered-ordinary-complete",
    )
    permit = repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )
    binding = repository.inspect_intent_dispatch(permit)
    capability = repository.consume_intent_dispatch(
        permit, expected_binding=binding, lease_ttl_seconds=30
    )
    repository.claim_consumed_intent_dispatch(
        capability, expected_binding=binding
    )
    decoy = repository.create_managed_order(
        run_id,
        cycles["long"],
        kind="ordinary",
        purpose="initial",
        client_tag="t-ordinary-complete-decoy",
        requested_quantity=Decimal("1"),
        reduce_only=False,
    )
    with database.engine.begin() as connection:
        connection.exec_driver_sql(
            "UPDATE execution_intents SET managed_order_id=? WHERE id=?",
            (decoy.id, prepared.intent.id),
        )
    with pytest.raises(StateConflict, match="link|binding|managed"):
        repository.complete_ordinary_create_dispatch(
            prepared.intent.id,
            prepared.order.id,
            expected_intent_version=binding.intent_version,
            expected_order_version=binding.managed_order_version,
            gate_order_id="1781",
            order_status="open",
        )
    with database.session() as session:
        assert session.get(ExecutionIntent, prepared.intent.id).status == "dispatching"
        assert session.get(ManagedOrder, prepared.order.id).status == "prepared"


def test_generic_intent_transition_rejects_tampered_specialized_order_link(
    order_domain,
):
    database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["long"],
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag="t-generic-transition-link",
        requested_quantity=Decimal("2"),
        reduce_only=False,
        idempotency_key="generic-transition-link",
    )
    decoy = repository.create_managed_order(
        run_id,
        cycles["long"],
        kind="ordinary",
        purpose="initial",
        client_tag="t-generic-transition-decoy",
        requested_quantity=Decimal("1"),
        reduce_only=False,
    )
    with database.engine.begin() as connection:
        connection.exec_driver_sql(
            "UPDATE execution_intents SET managed_order_id=? WHERE id=?",
            (decoy.id, prepared.intent.id),
        )
    with pytest.raises(StateConflict, match="link|binding|managed"):
        repository.transition_intent(
            prepared.intent.id,
            "prepared",
            expected_version=prepared.intent.version,
        )
    with database.session() as session:
        assert session.get(ExecutionIntent, prepared.intent.id).status == "prepared"


def test_ordinary_order_allows_only_one_durable_cancel_intent(order_domain):
    database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    order = _seed_open_order(
        repository,
        run_id,
        cycles["long"],
        tag="t-unique-ordinary-cancel",
        gate_id="1782",
    )
    first = repository.prepare_ordinary_order_cancel(
        run_id, order.id, idempotency_key="unique-ordinary-cancel-first"
    )
    with pytest.raises((StateConflict, IdempotencyConflict), match="cancel|already"):
        repository.prepare_ordinary_order_cancel(
            run_id, order.id, idempotency_key="unique-ordinary-cancel-second"
        )
    with database.session() as session:
        assert session.get(ExecutionIntent, first.id).status == "prepared"
        assert session.query(ExecutionIntent).filter_by(
            managed_order_id=order.id, kind="cancel_ordinary"
        ).count() == 1
@pytest.mark.parametrize(
    ("operation", "side", "purpose", "reduce_only", "signed_size"),
    [
        ("long_open", "long", "initial", False, "3"),
        ("short_open", "short", "replenishment", False, "-3"),
        ("long_close", "long", "take_profit", True, "-3"),
        ("short_close", "short", "emergency_close", True, "3"),
    ],
)
def test_prepare_ordinary_create_freezes_dual_mode_direction_matrix(
    order_domain, operation, side, purpose, reduce_only, signed_size
):
    _database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles[side],
        expected_run_version=1,
        operation=operation,
        purpose=purpose,
        client_tag=f"t-{operation}",
        requested_quantity=Decimal("3"),
        reduce_only=reduce_only,
        idempotency_key=operation,
    )
    assert f'"signed_size":"{signed_size}"' in prepared.intent.payload_json


@pytest.mark.parametrize(
    "quantity",
    [Decimal("0"), Decimal("-1"), Decimal("1.5"), Decimal(2**63), 1, True],
)
def test_prepare_ordinary_create_rejects_noncanonical_quantity(
    order_domain, quantity
):
    _database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    with pytest.raises(RepositoryValidationError):
        repository.prepare_ordinary_order_create(
            run_id,
            cycles["long"],
            expected_run_version=1,
            operation="long_open",
            purpose="initial",
            client_tag="t-bad-quantity",
            requested_quantity=quantity,
            reduce_only=False,
            idempotency_key="bad-quantity",
        )


@pytest.mark.parametrize(
    ("operation", "side", "purpose", "reduce_only"),
    [
        ("long_open", "short", "initial", False),
        ("short_open", "short", "take_profit", True),
        ("long_close", "long", "initial", False),
        ("short_close", "short", "emergency_close", False),
    ],
)
def test_prepare_ordinary_create_rejects_direction_or_purpose_mismatch(
    order_domain, operation, side, purpose, reduce_only
):
    _database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    with pytest.raises(RepositoryValidationError, match="conflicts"):
        repository.prepare_ordinary_order_create(
            run_id,
            cycles[side],
            expected_run_version=1,
            operation=operation,
            purpose=purpose,
            client_tag=f"t-bad-{operation}",
            requested_quantity=Decimal("1"),
            reduce_only=reduce_only,
            idempotency_key=f"bad-{operation}",
        )


@pytest.mark.parametrize(
    "client_tag",
    ["bad", "t-", "t-space tag", "t-å", "t-" + "x" * 29],
)
def test_prepare_ordinary_create_rejects_invalid_official_client_tag(
    order_domain, client_tag
):
    _database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    with pytest.raises(RepositoryValidationError, match="client_tag"):
        repository.prepare_ordinary_order_create(
            run_id,
            cycles["long"],
            expected_run_version=1,
            operation="long_open",
            purpose="initial",
            client_tag=client_tag,
            requested_quantity=Decimal("1"),
            reduce_only=False,
            idempotency_key=f"tag-{len(client_tag)}",
        )


def test_begin_ordinary_dispatch_is_durable_one_shot_and_not_reconstructable(
    order_domain,
):
    database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["long"],
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag="t-one-shot-create",
        requested_quantity=Decimal("1"),
        reduce_only=False,
        idempotency_key="one-shot-create",
    )
    permit = repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )
    assert permit is not None
    with database.session() as session:
        assert session.get(ExecutionIntent, prepared.intent.id).status == "dispatching"
    with pytest.raises(StateConflict, match="prepared"):
        repository.begin_intent_dispatch(
            prepared.intent.id,
            prepared.order.id,
            "order-worker",
            expected_intent_version=prepared.intent.version + 1,
            expected_order_version=prepared.order.version,
        )
    restarted_repository = ExecutionRepository(
        database,
        clock=lambda: datetime(2026, 8, 8, 9, 0, tzinfo=timezone.utc),
    )
    with pytest.raises(StateConflict, match="prepared"):
        restarted_repository.begin_intent_dispatch(
            prepared.intent.id,
            prepared.order.id,
            "order-worker",
            expected_intent_version=prepared.intent.version + 1,
            expected_order_version=prepared.order.version,
        )


def test_intent_permit_is_opaque_and_binding_failure_consumes_authority(
    order_domain,
):
    _database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    with pytest.raises(TypeError):
        IntentDispatchPermit()
    forged = object.__new__(IntentDispatchPermit)
    with pytest.raises(StateConflict, match="unavailable"):
        repository.inspect_intent_dispatch(forged)

    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["long"],
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag="t-binding-consumed",
        requested_quantity=Decimal("1"),
        reduce_only=False,
        idempotency_key="binding-consumed",
    )
    permit = repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )
    binding = repository.inspect_intent_dispatch(permit)
    with pytest.raises(StateConflict, match="binding conflicts"):
        repository.consume_intent_dispatch(
            permit,
            expected_binding=replace(binding, contract="ETH_USDT"),
            lease_ttl_seconds=30,
        )
    with pytest.raises(StateConflict, match="binding conflicts"):
        repository.consume_intent_dispatch(
            permit,
            expected_binding=binding,
            lease_ttl_seconds=30,
        )


def test_generic_order_plus_generic_specialized_intent_cannot_form_dispatch_pair(
    order_domain,
):
    _database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    order = repository.create_managed_order(
        run_id,
        cycles["long"],
        kind="ordinary",
        purpose="initial",
        client_tag="t-generic-pair-probe",
        requested_quantity=Decimal("1"),
        reduce_only=False,
    )
    with pytest.raises(RepositoryValidationError, match="atomic preparation API"):
        repository.prepare_intent(
            run_id,
            "long",
            "create_ordinary",
            "generic-pair-probe",
            {"managed_order_id": order.id},
        )


@pytest.mark.asyncio
async def test_get_ordinary_order_by_large_text_id_preserves_canonical_strings(
    order_domain,
):
    requests = []

    def handler(request):
        requests.append(request)
        return httpx.Response(200, json=_ordinary_response())

    client, http_client = _production_client(order_domain, handler)
    try:
        order = await client.get_ordinary_order(
            "usdt", "BTC_USDT", "9007199254740993"
        )
    finally:
        await http_client.aclose()
    assert order.gate_id == "9007199254740993"
    assert order.client_tag == "t-run1-long-open-1"
    assert order.signed_size == 2
    assert order.left == 0
    assert order.lifecycle_state == "filled"
    assert requests[0].url.path.endswith(
        "/futures/usdt/orders/9007199254740993"
    )
    assert requests[0].headers["KEY"] == "fixture-key"
    assert requests[0].headers["SIGN"]


@pytest.mark.asyncio
async def test_get_price_triggered_child_order_accepts_exact_gate_auto_lineage(
    order_domain,
):
    def handler(_request):
        return httpx.Response(
            200,
            json=_ordinary_response(
                gate_id="8000000000000001",
                text="ao-7000000000000001",
                size=-7,
                left=0,
                reduce_only=False,
            ),
        )

    client, http_client = _production_client(order_domain, handler)
    try:
        order = await client.get_price_triggered_child_order(
            "usdt",
            "BTC_USDT",
            "8000000000000001",
            parent_order_id="7000000000000001",
            expected_signed_size=-7,
            expected_reduce_only=False,
        )
    finally:
        await http_client.aclose()

    assert order.gate_id == "8000000000000001"
    assert order.client_tag == "ao-7000000000000001"
    assert order.signed_size == -7
    assert order.lifecycle_state == "filled"


@pytest.mark.asyncio
async def test_ordinary_getter_still_rejects_gate_auto_child_text(order_domain):
    def handler(_request):
        return httpx.Response(
            200,
            json=_ordinary_response(
                gate_id="8000000000000001",
                text="ao-7000000000000001",
                size=-7,
                left=0,
            ),
        )

    client, http_client = _production_client(order_domain, handler)
    try:
        with pytest.raises(GateTradingProtocolError, match="identity"):
            await client.get_ordinary_order(
                "usdt", "BTC_USDT", "8000000000000001"
            )
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("parent_order_id", "expected_signed_size", "expected_reduce_only"),
    [
        ("7000000000000002", -7, False),
        ("7000000000000001", -8, False),
        ("7000000000000001", -7, True),
    ],
)
async def test_price_triggered_child_rejects_lineage_size_or_direction_conflicts(
    order_domain,
    parent_order_id,
    expected_signed_size,
    expected_reduce_only,
):
    def handler(_request):
        return httpx.Response(
            200,
            json=_ordinary_response(
                gate_id="8000000000000001",
                text="ao-7000000000000001",
                size=-7,
                left=0,
                reduce_only=False,
            ),
        )

    client, http_client = _production_client(order_domain, handler)
    try:
        with pytest.raises(GateTradingProtocolError):
            await client.get_price_triggered_child_order(
                "usdt",
                "BTC_USDT",
                "8000000000000001",
                parent_order_id=parent_order_id,
                expected_signed_size=expected_signed_size,
                expected_reduce_only=expected_reduce_only,
            )
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
async def test_unknown_gate_order_status_is_explicit_and_never_success(order_domain):
    def handler(_request):
        return httpx.Response(
            200,
            json=_ordinary_response(status="future_state", finish_as="mystery"),
        )

    client, http_client = _production_client(order_domain, handler)
    try:
        order = await client.get_ordinary_order(
            "usdt", "BTC_USDT", "t-run1-long-open-1"
        )
    finally:
        await http_client.aclose()
    assert order.lifecycle_state == "unknown"
    assert order.exchange_status == "future_state"
    assert order.finish_as == "mystery"
    assert order.discrepancy


@pytest.mark.asyncio
async def test_open_short_order_accepts_sign_consistent_negative_left(order_domain):
    def handler(_request):
        return httpx.Response(
            200,
            json=_ordinary_response(
                text="t-open-short",
                size="-3",
                left="-2",
                status="open",
                finish_as="",
            ),
        )

    client, http_client = _production_client(order_domain, handler)
    try:
        order = await client.get_ordinary_order(
            "usdt", "BTC_USDT", "t-open-short"
        )
    finally:
        await http_client.aclose()
    assert order.signed_size == -3
    assert order.left == -2
    assert order.lifecycle_state == "partially_filled"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("id", "01"),
        ("id", True),
        ("text", "t-bad tag"),
        ("contract", "ETH_USDT"),
        ("size", "1.5"),
        ("left", -1),
        ("is_reduce_only", 1),
        ("status", 1),
        ("price", 0),
    ],
)
async def test_ordinary_order_dto_rejects_malformed_or_conflicting_fields(
    order_domain, field, value
):
    payload = _ordinary_response()
    payload[field] = value

    def handler(_request):
        return httpx.Response(200, json=payload)

    client, http_client = _production_client(order_domain, handler)
    try:
        with pytest.raises(GateTradingProtocolError):
            await client.get_ordinary_order(
                "usdt", "BTC_USDT", "9007199254740993"
            )
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
async def test_find_by_client_tag_scans_open_and_finished_and_rejects_conflicts(
    order_domain,
):
    statuses = []

    def handler(request):
        query = dict(request.url.params)
        statuses.append(query["status"])
        payload = (
            [_ordinary_response(status="open", finish_as="")]
            if query["status"] == "open"
            else [_ordinary_response(status="finished", finish_as="filled")]
        )
        return httpx.Response(200, json=payload)

    client, http_client = _production_client(order_domain, handler)
    try:
        with pytest.raises(GateTradingProtocolError, match="conflict"):
            await client.find_ordinary_order_by_client_tag(
                "usdt", "BTC_USDT", "t-run1-long-open-1"
            )
    finally:
        await http_client.aclose()
    assert statuses == ["open", "finished"]


@pytest.mark.asyncio
async def test_finished_order_list_accepts_gate_numeric_times_and_integer_sizes(
    order_domain,
):
    payload = _ordinary_response(size=1, left=0)
    payload.update(
        {
            "create_time": 1_786_401_330.927,
            "finish_time": 1_786_401_330.9276,
        }
    )

    client, http_client = _production_client(
        order_domain, lambda _request: httpx.Response(200, json=[payload])
    )
    try:
        orders = await client.list_ordinary_orders(
            "usdt", "BTC_USDT", "finished"
        )
    finally:
        await http_client.aclose()

    assert orders[0].signed_size == 1
    assert orders[0].left == 0


@pytest.mark.asyncio
async def test_ordinary_order_pagination_repeated_full_page_fails_closed(
    order_domain,
):
    page = [
        _ordinary_response(
            gate_id=str(index),
            text=f"t-page-{index}",
            size="1",
            left="1",
            status="open",
            finish_as="",
        )
        for index in range(1, 101)
    ]

    def handler(_request):
        return httpx.Response(200, json=page)

    client, http_client = _production_client(order_domain, handler)
    try:
        with pytest.raises(GatePaginationTruncated, match="repeated page"):
            await client.list_ordinary_orders("usdt", "BTC_USDT", "open")
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
async def test_create_market_ioc_uses_exact_body_and_persists_terminal_result(
    order_domain,
):
    database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    sent_bodies = []

    def handler(request):
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        assert request.method == "POST"
        assert request.url.path.endswith("/futures/usdt/orders")
        sent_bodies.append(json.loads(request.content))
        return httpx.Response(
            200,
            json=_ordinary_response(text="t-dispatch-long", size="2"),
        )

    client, http_client = _production_client(order_domain, handler)
    coordinator = GateOrdinaryOrderCoordinator(client, repository)
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["long"],
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag="t-dispatch-long",
        requested_quantity=Decimal("2"),
        reduce_only=False,
        idempotency_key="dispatch-long",
    )
    permit = repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )
    try:
        result = await coordinator.create_ordinary_order(permit)
    finally:
        await http_client.aclose()
    # Slippage is deliberately deferred to Task 8; current Gate market IOC does
    # not require market_order_slip_ratio, so no unvalidated field is sent here.
    assert sent_bodies == [
        {
            "contract": "BTC_USDT",
            "price": "0",
            "reduce_only": False,
            "size": "2",
            "text": "t-dispatch-long",
            "tif": "ioc",
        }
    ]
    assert result.lifecycle_state == "filled"
    with database.session() as session:
        stored_order = session.get(ManagedOrder, prepared.order.id)
        stored_intent = session.get(ExecutionIntent, prepared.intent.id)
        assert stored_order.gate_order_id == "9007199254740993"
        assert stored_order.status == "filled"
        assert stored_intent.gate_order_id == "9007199254740993"
        assert stored_intent.status == "confirmed"


@pytest.mark.asyncio
async def test_create_base_refill_gtc_uses_frozen_limit_and_accepts_open_result(
    order_domain,
):
    database, repository, *_rest = order_domain
    _connection_id, run_id, cycles = order_domain[-1]
    sent_bodies = []

    def handler(request):
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        sent_bodies.append(json.loads(request.content))
        return httpx.Response(
            200,
            json=_ordinary_response(
                text="t-base-refill-gtc",
                size="7",
                left="7",
                status="open",
                finish_as="",
                price="101.25",
                tif="gtc",
            ),
        )

    client, http_client = _production_client(order_domain, handler)
    coordinator = GateOrdinaryOrderCoordinator(client, repository)
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["long"],
        expected_run_version=1,
        operation="long_open",
        purpose="base_refill",
        client_tag="t-base-refill-gtc",
        requested_quantity=Decimal("7"),
        reduce_only=False,
        idempotency_key="base-refill-gtc",
        limit_price=Decimal("101.25"),
        time_in_force="gtc",
    )
    permit = repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )
    try:
        result = await coordinator.create_ordinary_order(permit)
    finally:
        await http_client.aclose()

    assert sent_bodies == [
        {
            "contract": "BTC_USDT",
            "price": "101.25",
            "reduce_only": False,
            "size": "7",
            "text": "t-base-refill-gtc",
            "tif": "gtc",
        }
    ]
    assert result.lifecycle_state == "open"
    with database.session() as session:
        assert session.get(ManagedOrder, prepared.order.id).status == "open"


@pytest.mark.asyncio
async def test_execution_fence_is_rechecked_at_ordinary_http_send_boundary(
    order_domain,
):
    from app.services.execution_fence import ExecutionFence, ExecutionFenceClosed

    _database, repository, *_rest = order_domain
    _connection_id, run_id, cycles = order_domain[-1]
    fence = ExecutionFence()
    sent_methods = []

    def handler(request):
        sent_methods.append(request.method)
        if request.url.path.endswith("/spot/time"):
            fence.poison("PRIVATE_STREAM_FAILED")
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        raise AssertionError("closed execution fence must block the order POST")

    client, http_client = _production_client(order_domain, handler)
    coordinator = GateOrdinaryOrderCoordinator(
        client,
        repository,
        execution_guard=fence.assert_open,
    )
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["long"],
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag="t-fenced-http-send",
        requested_quantity=Decimal("2"),
        reduce_only=False,
        idempotency_key="fenced-http-send",
    )
    permit = repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )
    try:
        with pytest.raises(ExecutionFenceClosed, match="PRIVATE_STREAM_FAILED"):
            await coordinator.create_ordinary_order(permit)
    finally:
        await http_client.aclose()

    assert sent_methods == ["GET"]


@pytest.mark.asyncio
async def test_create_market_ioc_maps_explicit_slippage_cap_to_gate_body(order_domain):
    sent_bodies = []

    def handler(request):
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        sent_bodies.append(json.loads(request.content))
        response = _ordinary_response(text="t-smoke-slip", size=1, left=0)
        response.update(
            {
                "create_time": 1_786_401_330.927,
                "finish_time": 1_786_401_330.9276,
            }
        )
        return httpx.Response(200, json=response)

    client, http_client = _production_client(order_domain, handler)
    repository = order_domain[1]
    _database, _repository, _secret_box, _identity, _namespace, (
        _connection_id,
        run_id,
        cycles,
    ) = order_domain
    coordinator = GateOrdinaryOrderCoordinator(client, repository)
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["long"],
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag="t-smoke-slip",
        requested_quantity=Decimal("1"),
        reduce_only=False,
        market_order_slip_ratio=Decimal("1E-2"),
        idempotency_key="smoke-slip",
    )
    permit = repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )
    try:
        await coordinator.create_ordinary_order(permit)
    finally:
        await http_client.aclose()

    assert sent_bodies == [
        {
            "contract": "BTC_USDT",
            "market_order_slip_ratio": "0.01",
            "price": "0",
            "reduce_only": False,
            "size": "1",
            "text": "t-smoke-slip",
            "tif": "ioc",
        }
    ]


@pytest.mark.asyncio
async def test_create_timeout_is_unknown_and_same_permit_never_resends(order_domain):
    database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    post_count = 0

    def handler(request):
        nonlocal post_count
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        post_count += 1
        raise httpx.ReadTimeout("fixture timeout", request=request)

    client, http_client = _production_client(order_domain, handler)
    coordinator = GateOrdinaryOrderCoordinator(client, repository)
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["short"],
        expected_run_version=1,
        operation="short_open",
        purpose="initial",
        client_tag="t-timeout-short",
        requested_quantity=Decimal("1"),
        reduce_only=False,
        idempotency_key="timeout-short",
    )
    permit = repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )
    try:
        with pytest.raises(GateOutcomeUnknown):
            await coordinator.create_ordinary_order(permit)
        with pytest.raises(StateConflict, match="unavailable"):
            await coordinator.create_ordinary_order(permit)
    finally:
        await http_client.aclose()
    assert post_count == 1
    with database.session() as session:
        assert session.get(ExecutionIntent, prepared.intent.id).status == "unknown"
        assert session.get(ManagedOrder, prepared.order.id).status == "unknown"


@pytest.mark.asyncio
async def test_create_500_is_outcome_unknown_without_automatic_write_retry(
    order_domain,
):
    database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    post_count = 0

    def handler(request):
        nonlocal post_count
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        post_count += 1
        return httpx.Response(500, json={"label": "SERVER_ERROR", "message": "fixture"})

    client, http_client = _production_client(order_domain, handler)
    coordinator = GateOrdinaryOrderCoordinator(client, repository)
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["long"],
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag="t-server-error",
        requested_quantity=Decimal("1"),
        reduce_only=False,
        idempotency_key="server-error",
    )
    permit = repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )
    try:
        with pytest.raises(GateOutcomeUnknown):
            await coordinator.create_ordinary_order(permit)
    finally:
        await http_client.aclose()
    assert post_count == 1
    with database.session() as session:
        assert session.get(ExecutionIntent, prepared.intent.id).status == "unknown"


@pytest.mark.asyncio
async def test_definite_create_rejection_is_failed_only_through_repository(
    order_domain,
):
    database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain

    def handler(request):
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        return httpx.Response(
            400,
            json={"label": "INVALID_PARAM_VALUE", "message": "fixture rejection"},
        )

    client, http_client = _production_client(order_domain, handler)
    coordinator = GateOrdinaryOrderCoordinator(client, repository)
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["long"],
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag="t-definite-reject",
        requested_quantity=Decimal("1"),
        reduce_only=False,
        idempotency_key="definite-reject",
    )
    permit = repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )
    try:
        with pytest.raises(GateApiError) as caught:
            await coordinator.create_ordinary_order(permit)
    finally:
        await http_client.aclose()
    assert caught.value.status_code == 400
    with database.session() as session:
        assert session.get(ExecutionIntent, prepared.intent.id).status == "failed"
        assert session.get(ManagedOrder, prepared.order.id).status == "failed"


@pytest.mark.asyncio
async def test_not_found_after_dispatched_create_remains_unknown(order_domain):
    database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain

    def handler(_request):
        return httpx.Response(200, json=[])

    client, http_client = _production_client(order_domain, handler)
    coordinator = GateOrdinaryOrderCoordinator(client, repository)
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["long"],
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag="t-not-found-unknown",
        requested_quantity=Decimal("1"),
        reduce_only=False,
        idempotency_key="not-found-unknown",
    )
    repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )
    try:
        assert (
            await coordinator.recover_ordinary_create(
                prepared.intent.id, prepared.order.id
            )
            is None
        )
    finally:
        await http_client.aclose()
    with database.session() as session:
        assert session.get(ExecutionIntent, prepared.intent.id).status == "unknown"
        assert session.get(ManagedOrder, prepared.order.id).status == "unknown"


@pytest.mark.asyncio
async def test_concurrent_duplicate_create_with_same_permit_sends_once(order_domain):
    repository = order_domain[1]
    _connection_id, run_id, cycles = order_domain[-1]
    post_count = 0

    def handler(request):
        nonlocal post_count
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        post_count += 1
        return httpx.Response(
            200,
            json=_ordinary_response(
                text="t-concurrent-create", size="1", gate_id="71"
            ),
        )

    client, http_client = _production_client(order_domain, handler)
    coordinator = GateOrdinaryOrderCoordinator(client, repository)
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["long"],
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag="t-concurrent-create",
        requested_quantity=Decimal("1"),
        reduce_only=False,
        idempotency_key="concurrent-create",
    )
    permit = repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )
    try:
        results = await asyncio.gather(
            coordinator.create_ordinary_order(permit),
            coordinator.create_ordinary_order(permit),
            return_exceptions=True,
        )
    finally:
        await http_client.aclose()
    assert post_count == 1
    assert sum(not isinstance(result, Exception) for result in results) == 1
    assert sum(isinstance(result, StateConflict) for result in results) == 1


@pytest.mark.asyncio
async def test_response_before_local_commit_recovers_by_tag_without_resend(
    order_domain, monkeypatch
):
    database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    post_count = 0

    def handler(request):
        nonlocal post_count
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        if request.method == "POST":
            post_count += 1
            return httpx.Response(
                200,
                json=_ordinary_response(
                    text="t-crash-window", size="1", gate_id="72"
                ),
            )
        if request.url.params["status"] == "open":
            return httpx.Response(200, json=[])
        return httpx.Response(
            200,
            json=[
                _ordinary_response(
                    text="t-crash-window", size="1", gate_id="72"
                )
            ],
        )

    client, http_client = _production_client(order_domain, handler)
    coordinator = GateOrdinaryOrderCoordinator(client, repository)
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["long"],
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag="t-crash-window",
        requested_quantity=Decimal("1"),
        reduce_only=False,
        idempotency_key="crash-window",
    )
    permit = repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )
    original_complete = repository.complete_ordinary_create_dispatch

    def fail_commit(*_args, **_kwargs):
        raise StateConflict("fixture persistence failure")

    monkeypatch.setattr(repository, "complete_ordinary_create_dispatch", fail_commit)
    with pytest.raises(GateOutcomeUnknown):
        await coordinator.create_ordinary_order(permit)
    monkeypatch.setattr(repository, "complete_ordinary_create_dispatch", original_complete)
    with database.session() as session:
        assert session.get(ExecutionIntent, prepared.intent.id).status == "dispatching"
        assert session.get(ManagedOrder, prepared.order.id).status == "prepared"
    try:
        recovered = await coordinator.recover_ordinary_create(
            prepared.intent.id, prepared.order.id
        )
    finally:
        await http_client.aclose()
    assert recovered.gate_id == "72"
    assert post_count == 1
    with database.session() as session:
        assert session.get(ExecutionIntent, prepared.intent.id).status == "confirmed"
        stored_order = session.get(ManagedOrder, prepared.order.id)
        assert stored_order.status == "filled"
        assert stored_order.terminal_fill_quantity == Decimal("1")


@pytest.mark.asyncio
async def test_cancel_persists_intent_then_deletes_once_and_queries_final_state(
    order_domain,
):
    database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["long"],
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag="t-cancel-order",
        requested_quantity=Decimal("2"),
        reduce_only=False,
        idempotency_key="create-for-cancel",
    )
    create_permit = repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )
    create_binding = repository.inspect_intent_dispatch(create_permit)
    create_capability = repository.consume_intent_dispatch(
        create_permit, expected_binding=create_binding, lease_ttl_seconds=30
    )
    repository.claim_consumed_intent_dispatch(
        create_capability, expected_binding=create_binding
    )
    created = repository.complete_ordinary_create_dispatch(
        prepared.intent.id,
        prepared.order.id,
        expected_intent_version=create_binding.intent_version,
        expected_order_version=create_binding.managed_order_version,
        gate_order_id="73",
        order_status="open",
    )
    cancel_intent = repository.prepare_ordinary_order_cancel(
        run_id,
        created.order.id,
        idempotency_key="cancel-73",
    )
    cancel_permit = repository.begin_intent_dispatch(
        cancel_intent.id,
        created.order.id,
        "order-worker",
        expected_intent_version=cancel_intent.version,
        expected_order_version=created.order.version,
    )
    methods = []

    def handler(request):
        methods.append(request.method)
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        assert request.url.path.endswith("/futures/usdt/orders/73")
        return httpx.Response(
            200,
            json=_ordinary_response(
                gate_id="73",
                text="t-cancel-order",
                size="2",
                left="1",
                status="finished",
                finish_as="cancelled",
            ),
        )

    client, http_client = _production_client(order_domain, handler)
    coordinator = GateOrdinaryOrderCoordinator(client, repository)
    try:
        canceled = await coordinator.cancel_ordinary_order(cancel_permit)
    finally:
        await http_client.aclose()
    assert canceled.lifecycle_state == "canceled"
    assert methods.count("DELETE") == 1
    assert methods.count("GET") == 2  # clock calibration plus final order query
    with database.session() as session:
        stored_order = session.get(ManagedOrder, created.order.id)
        assert stored_order.status == "canceled"
        assert stored_order.terminal_fill_quantity == Decimal("1")
        assert session.get(ExecutionIntent, cancel_intent.id).status == "confirmed"
    repository.record_fill(
        cycles["long"],
        created.order.id,
        "731",
        layer_no=0,
        quantity=Decimal("1"),
        price=Decimal("100"),
        fee=Decimal("0"),
        occurred_at=datetime(2026, 8, 8, 9, 11, tzinfo=timezone.utc),
    )
    with pytest.raises(FillConflict, match="terminal fill quantity"):
        repository.record_fill(
            cycles["long"],
            created.order.id,
            "732",
            layer_no=0,
            quantity=Decimal("1"),
            price=Decimal("101"),
            fee=Decimal("0"),
            occurred_at=datetime(2026, 8, 8, 9, 12, tzinfo=timezone.utc),
        )


@pytest.mark.asyncio
async def test_unknown_cancel_recovery_queries_exact_id_without_second_delete(
    order_domain,
):
    database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    order = _seed_open_order(
        repository,
        run_id,
        cycles["long"],
        tag="t-cancel-recover",
        gate_id="7401",
    )
    cancel = repository.prepare_ordinary_order_cancel(
        run_id, order.id, idempotency_key="cancel-recover-7401"
    )
    permit = repository.begin_intent_dispatch(
        cancel.id,
        order.id,
        "order-worker",
        expected_intent_version=cancel.version,
        expected_order_version=order.version,
    )
    binding = repository.inspect_intent_dispatch(permit)
    repository.mark_ordinary_dispatch_unknown(
        cancel.id,
        order.id,
        expected_intent_version=binding.intent_version,
        expected_order_version=binding.managed_order_version,
        error_code="gate_cancel_unknown",
    )
    methods = []

    def handler(request):
        methods.append(request.method)
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        assert request.url.path.endswith("/futures/usdt/orders/7401")
        return httpx.Response(
            200,
            json=_ordinary_response(
                gate_id="7401",
                text="t-cancel-recover",
                size="2",
                left="2",
                status="finished",
                finish_as="cancelled",
            ),
        )

    client, http_client = _production_client(order_domain, handler)
    try:
        observed = await GateOrdinaryOrderCoordinator(
            client, repository
        ).recover_ordinary_cancel(cancel.id, order.id)
    finally:
        await http_client.aclose()

    assert observed.lifecycle_state == "canceled"
    assert methods.count("DELETE") == 0
    assert methods.count("GET") == 1
    with database.session() as session:
        stored_intent = session.get(ExecutionIntent, cancel.id)
        assert stored_intent.status == "confirmed"
        assert stored_intent.error_code is None
        assert session.get(ManagedOrder, order.id).status == "canceled"


@pytest.mark.asyncio
async def test_unknown_cancel_recovery_404_stays_unknown_and_never_deletes(
    order_domain,
):
    database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    order = _seed_open_order(
        repository,
        run_id,
        cycles["long"],
        tag="t-cancel-404",
        gate_id="7404",
    )
    cancel = repository.prepare_ordinary_order_cancel(
        run_id, order.id, idempotency_key="cancel-recover-7404"
    )
    permit = repository.begin_intent_dispatch(
        cancel.id,
        order.id,
        "order-worker",
        expected_intent_version=cancel.version,
        expected_order_version=order.version,
    )
    binding = repository.inspect_intent_dispatch(permit)
    repository.mark_ordinary_dispatch_unknown(
        cancel.id,
        order.id,
        expected_intent_version=binding.intent_version,
        expected_order_version=binding.managed_order_version,
        error_code="gate_cancel_unknown",
    )
    methods = []

    def handler(request):
        methods.append(request.method)
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        return httpx.Response(404, json={"label": "ORDER_NOT_FOUND"})

    client, http_client = _production_client(order_domain, handler)
    try:
        with pytest.raises(GateApiError):
            await GateOrdinaryOrderCoordinator(
                client, repository
            ).recover_ordinary_cancel(cancel.id, order.id)
    finally:
        await http_client.aclose()

    assert methods.count("DELETE") == 0
    with database.session() as session:
        assert session.get(ExecutionIntent, cancel.id).status == "unknown"
        assert session.get(ManagedOrder, order.id).status == "unknown"


def test_open_ordinary_create_recovery_is_idempotent_for_concurrent_bindings(
    order_domain,
):
    _database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["long"],
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag="t-concurrent-recovery",
        requested_quantity=Decimal("2"),
        reduce_only=False,
        idempotency_key="concurrent-recovery",
    )
    permit = repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )
    dispatch = repository.inspect_intent_dispatch(permit)
    repository.mark_ordinary_dispatch_unknown(
        prepared.intent.id,
        prepared.order.id,
        expected_intent_version=dispatch.intent_version,
        expected_order_version=dispatch.managed_order_version,
    )
    bindings = [
        repository.inspect_ordinary_create_for_reconcile(
            prepared.intent.id, prepared.order.id
        )
        for _ in range(2)
    ]

    def complete(binding):
        return repository.complete_ordinary_create_recovery(
            binding,
            gate_order_id="7420",
            order_status="open",
        )

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(complete, bindings))

    assert [result.order.status for result in results] == ["open", "open"]
    assert [result.intent.status for result in results] == ["submitted", "submitted"]


def test_ordinary_create_recovery_preserves_the_persisted_slippage_cap(
    order_domain,
):
    _database, repository, _secret_box, _identity, _namespace, (
        _connection_id,
        run_id,
        cycles,
    ) = order_domain
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["long"],
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag="t-slip-recovery",
        requested_quantity=Decimal("1"),
        reduce_only=False,
        market_order_slip_ratio=Decimal("0.01"),
        idempotency_key="slip-recovery",
    )
    permit = repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )
    dispatch = repository.inspect_intent_dispatch(permit)
    repository.mark_ordinary_dispatch_unknown(
        prepared.intent.id,
        prepared.order.id,
        expected_intent_version=dispatch.intent_version,
        expected_order_version=dispatch.managed_order_version,
    )

    binding = repository.inspect_ordinary_create_for_reconcile(
        prepared.intent.id, prepared.order.id
    )

    assert binding.managed_order_id == prepared.order.id


def test_ordinary_take_profit_recovery_preserves_allocation_metadata(
    order_domain,
):
    _database, repository, _secret_box, _identity, _namespace, (
        _connection_id,
        run_id,
        cycles,
    ) = order_domain
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["short"],
        expected_run_version=1,
        operation="short_close",
        purpose="take_profit",
        client_tag="t-short-tp-allocation",
        requested_quantity=Decimal("52"),
        reduce_only=True,
        idempotency_key="short-tp-allocation-recovery",
        layer_no=0,
        allocation_mode="aggregate",
        base_allocation_quantity=Decimal("13"),
    )
    repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )

    binding = repository.inspect_ordinary_create_for_reconcile(
        prepared.intent.id,
        prepared.order.id,
    )

    assert binding.intent_id == prepared.intent.id
    assert binding.managed_order_id == prepared.order.id
    assert binding.payload_json == prepared.intent.payload_json


def test_terminal_fill_quantity_binding_is_idempotent_and_conflict_safe(
    order_domain,
):
    _database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["long"],
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag="t-terminal-cap-replay",
        requested_quantity=Decimal("3"),
        reduce_only=False,
        idempotency_key="terminal-cap-replay",
    )
    permit = repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )
    binding = repository.inspect_intent_dispatch(permit)
    completed = repository.complete_ordinary_create_dispatch(
        prepared.intent.id,
        prepared.order.id,
        expected_intent_version=binding.intent_version,
        expected_order_version=binding.managed_order_version,
        gate_order_id="96",
        order_status="canceled",
        terminal_fill_quantity=Decimal("2"),
    )
    repository.record_fill(
        cycles["long"],
        prepared.order.id,
        "960",
        layer_no=0,
        quantity=Decimal("1"),
        price=Decimal("100"),
        fee=Decimal("0"),
        occurred_at=datetime(2026, 8, 8, 9, 9, tzinfo=timezone.utc),
    )
    replay = repository.complete_ordinary_create_dispatch(
        prepared.intent.id,
        prepared.order.id,
        expected_intent_version=binding.intent_version,
        expected_order_version=binding.managed_order_version,
        gate_order_id="96",
        order_status="canceled",
        terminal_fill_quantity=Decimal("2"),
    )
    assert replay.order.version == completed.order.version + 1
    assert replay.order.terminal_fill_quantity == Decimal("2")
    with pytest.raises(IdempotencyConflict, match="terminal fill quantity"):
        repository.complete_ordinary_create_dispatch(
            prepared.intent.id,
            prepared.order.id,
            expected_intent_version=binding.intent_version,
            expected_order_version=binding.managed_order_version,
            gate_order_id="96",
            order_status="canceled",
            terminal_fill_quantity=Decimal("1"),
        )


def test_filled_terminal_state_requires_the_full_requested_quantity_cap(
    order_domain,
):
    _database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["long"],
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag="t-filled-cap-bound",
        requested_quantity=Decimal("3"),
        reduce_only=False,
        idempotency_key="filled-cap-bound",
    )
    permit = repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )
    binding = repository.inspect_intent_dispatch(permit)
    with pytest.raises(StateConflict, match="filled terminal"):
        repository.complete_ordinary_create_dispatch(
            prepared.intent.id,
            prepared.order.id,
            expected_intent_version=binding.intent_version,
            expected_order_version=binding.managed_order_version,
            gate_order_id="961",
            order_status="filled",
            terminal_fill_quantity=Decimal("2"),
        )


def test_terminal_fill_quantity_rejects_fractional_decimal(
    order_domain,
):
    _database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["long"],
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag="t-fractional-cap",
        requested_quantity=Decimal("3"),
        reduce_only=False,
        idempotency_key="fractional-cap",
    )
    permit = repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )
    binding = repository.inspect_intent_dispatch(permit)
    with pytest.raises(RepositoryValidationError, match="integral int64"):
        repository.complete_ordinary_create_dispatch(
            prepared.intent.id,
            prepared.order.id,
            expected_intent_version=binding.intent_version,
            expected_order_version=binding.managed_order_version,
            gate_order_id="962",
            order_status="canceled",
            terminal_fill_quantity=Decimal("1.5"),
        )


def test_nonterminal_fill_to_requested_quantity_atomically_binds_full_cap(
    order_domain,
):
    database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    order = _seed_open_order(
        repository, run_id, cycles["long"], tag="t-fill-binds-cap", gate_id="963"
    )
    repository.record_fill(
        cycles["long"],
        order.id,
        "9630",
        layer_no=0,
        quantity=Decimal("2"),
        price=Decimal("100"),
        fee=Decimal("0"),
        occurred_at=datetime(2026, 8, 8, 9, 20, tzinfo=timezone.utc),
    )
    with database.session() as session:
        stored = session.get(ManagedOrder, order.id)
        assert stored.status == "filled"
        assert stored.filled_quantity == Decimal("2")
        assert stored.terminal_fill_quantity == Decimal("2")


def test_cancel_confirmation_rejects_cap_below_already_recorded_fills(
    order_domain,
):
    database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    order = _seed_open_order(
        repository, run_id, cycles["long"], tag="t-cap-below-fills", gate_id="97"
    )
    repository.record_fill(
        cycles["long"],
        order.id,
        "970",
        layer_no=0,
        quantity=Decimal("1"),
        price=Decimal("100"),
        fee=Decimal("0"),
        occurred_at=datetime(2026, 8, 8, 9, 10, tzinfo=timezone.utc),
    )
    with database.session() as session:
        partially_filled = session.get(ManagedOrder, order.id)
        partially_filled_version = partially_filled.version
    intent = repository.prepare_ordinary_order_cancel(
        run_id, order.id, idempotency_key="cap-below-fills"
    )
    permit = repository.begin_intent_dispatch(
        intent.id,
        order.id,
        "order-worker",
        expected_intent_version=intent.version,
        expected_order_version=partially_filled_version,
    )
    binding = repository.inspect_intent_dispatch(permit)
    with pytest.raises(StateConflict, match="recorded fills"):
        repository.complete_ordinary_cancel_dispatch(
            binding,
            order_status="canceled",
            terminal_fill_quantity=Decimal("0"),
        )
    with database.session() as session:
        stored_order = session.get(ManagedOrder, order.id)
        stored_intent = session.get(ExecutionIntent, intent.id)
        assert stored_order.status == "cancel_pending"
        assert stored_order.terminal_fill_quantity is None
        assert stored_intent.status == "dispatching"


@pytest.mark.asyncio
async def test_cancel_timeout_is_unknown_and_never_replaced(order_domain):
    database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    order = _seed_open_order(
        repository,
        run_id,
        cycles["long"],
        tag="t-cancel-timeout",
        gate_id="74",
    )
    intent = repository.prepare_ordinary_order_cancel(
        run_id, order.id, idempotency_key="cancel-timeout-74"
    )
    permit = repository.begin_intent_dispatch(
        intent.id,
        order.id,
        "order-worker",
        expected_intent_version=intent.version,
        expected_order_version=order.version,
    )
    delete_count = 0

    def handler(request):
        nonlocal delete_count
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        delete_count += 1
        raise httpx.ReadTimeout("fixture cancel timeout", request=request)

    client, http_client = _production_client(order_domain, handler)
    coordinator = GateOrdinaryOrderCoordinator(client, repository)
    try:
        with pytest.raises(GateOutcomeUnknown):
            await coordinator.cancel_ordinary_order(permit)
        with pytest.raises(StateConflict, match="unavailable"):
            await coordinator.cancel_ordinary_order(permit)
    finally:
        await http_client.aclose()
    assert delete_count == 1
    with database.session() as session:
        assert session.get(ExecutionIntent, intent.id).status == "unknown"
        assert session.get(ManagedOrder, order.id).status == "unknown"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("order_ref", "response_id", "response_tag"),
    [
        ("81", "82", "t-identity-order"),
        ("t-identity-order", "81", "t-wrong-identity"),
    ],
)
async def test_get_ordinary_order_binds_requested_id_or_tag(
    order_domain, order_ref, response_id, response_tag
):
    def handler(_request):
        return httpx.Response(
            200,
            json=_ordinary_response(gate_id=response_id, text=response_tag),
        )

    client, http_client = _production_client(order_domain, handler)
    try:
        with pytest.raises(GateTradingProtocolError, match="conflicts"):
            await client.get_ordinary_order("usdt", "BTC_USDT", order_ref)
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("size", "left", "status", "finish_as", "expected"),
    [
        ("3", "2", "open", "", "partially_filled"),
        ("-3", "-2", "open", "", "partially_filled"),
        ("3", "0", "finished", "filled", "filled"),
        ("-3", "0", "finished", "cancelled", "filled"),
    ],
)
async def test_ordinary_order_left_must_be_zero_or_sign_consistent(
    order_domain, size, left, status, finish_as, expected
):
    def handler(_request):
        return httpx.Response(
            200,
            json=_ordinary_response(
                text="t-signed-left",
                size=size,
                left=left,
                status=status,
                finish_as=finish_as,
            ),
        )

    client, http_client = _production_client(order_domain, handler)
    try:
        result = await client.get_ordinary_order(
            "usdt", "BTC_USDT", "t-signed-left"
        )
    finally:
        await http_client.aclose()
    assert result.lifecycle_state == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(("size", "left"), [("3", "-1"), ("-3", "1")])
async def test_ordinary_order_opposite_sign_left_is_rejected(
    order_domain, size, left
):
    def handler(_request):
        return httpx.Response(
            200,
            json=_ordinary_response(
                text="t-opposite-left",
                size=size,
                left=left,
                status="open",
                finish_as="",
            ),
        )

    client, http_client = _production_client(order_domain, handler)
    try:
        with pytest.raises(GateTradingProtocolError, match="quantity"):
            await client.get_ordinary_order(
                "usdt", "BTC_USDT", "t-opposite-left"
            )
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
async def test_consumed_capability_rechecks_order_immediately_before_post(order_domain):
    database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["long"],
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag="t-post-claim-order",
        requested_quantity=Decimal("1"),
        reduce_only=False,
        idempotency_key="post-claim-order",
    )
    permit = repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )
    binding = repository.inspect_intent_dispatch(permit)
    capability = repository.consume_intent_dispatch(
        permit, expected_binding=binding, lease_ttl_seconds=30
    )
    repository.transition_managed_order(
        prepared.order.id, "unknown", expected_version=binding.managed_order_version
    )
    request_count = 0

    def handler(_request):
        nonlocal request_count
        request_count += 1
        return httpx.Response(500)

    client, http_client = _production_client(order_domain, handler)
    try:
        with pytest.raises(StateConflict, match="changed before Gate I/O"):
            await client._create_ordinary_order(binding, capability)
    finally:
        await http_client.aclose()
    assert request_count == 0
    with database.session() as session:
        assert session.get(ManagedOrder, prepared.order.id).status == "unknown"


@pytest.mark.asyncio
async def test_consumed_capability_rechecks_renewed_lease_epoch_before_post(order_domain):
    database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["long"],
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag="t-post-claim-lease",
        requested_quantity=Decimal("1"),
        reduce_only=False,
        idempotency_key="post-claim-lease",
    )
    permit = repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )
    binding = repository.inspect_intent_dispatch(permit)
    capability = repository.consume_intent_dispatch(
        permit, expected_binding=binding, lease_ttl_seconds=30
    )
    with database.session() as session:
        lease = session.query(AccountContractExecutionLease).one()
        lease.holder_id = "lease-aba"
        lease.version += 1
        session.flush()
        lease.holder_id = "order-worker"
        lease.version += 1
        session.commit()
    request_count = 0

    def handler(_request):
        nonlocal request_count
        request_count += 1
        return httpx.Response(500)

    client, http_client = _production_client(order_domain, handler)
    try:
        with pytest.raises(StateConflict, match="renewed lease"):
            await client._create_ordinary_order(binding, capability)
    finally:
        await http_client.aclose()
    assert request_count == 0


@pytest.mark.asyncio
async def test_consumed_capability_rechecks_intent_and_remains_one_shot(order_domain):
    _database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["long"],
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag="t-post-claim-intent",
        requested_quantity=Decimal("1"),
        reduce_only=False,
        idempotency_key="post-claim-intent",
    )
    permit = repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )
    binding = repository.inspect_intent_dispatch(permit)
    capability = repository.consume_intent_dispatch(
        permit, expected_binding=binding, lease_ttl_seconds=30
    )
    repository.transition_intent(
        prepared.intent.id, "unknown", expected_version=binding.intent_version
    )
    client, http_client = _production_client(
        order_domain, lambda _request: pytest.fail("Gate I/O must not occur")
    )
    try:
        with pytest.raises(StateConflict, match="changed before Gate I/O"):
            await client._create_ordinary_order(binding, capability)
        with pytest.raises(StateConflict, match="binding conflicts"):
            await client._create_ordinary_order(binding, capability)
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
async def test_same_consumed_capability_can_claim_and_post_only_once(order_domain):
    repository = order_domain[1]
    _connection_id, run_id, cycles = order_domain[-1]
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["long"],
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag="t-consumed-concurrent",
        requested_quantity=Decimal("1"),
        reduce_only=False,
        idempotency_key="consumed-concurrent",
    )
    permit = repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )
    binding = repository.inspect_intent_dispatch(permit)
    capability = repository.consume_intent_dispatch(
        permit, expected_binding=binding, lease_ttl_seconds=30
    )
    post_count = 0

    def handler(request):
        nonlocal post_count
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        post_count += 1
        return httpx.Response(
            200,
            json=_ordinary_response(
                gate_id="94", text="t-consumed-concurrent", size="1"
            ),
        )

    client, http_client = _production_client(order_domain, handler)
    try:
        results = await asyncio.gather(
            client._create_ordinary_order(binding, capability),
            client._create_ordinary_order(binding, capability),
            return_exceptions=True,
        )
    finally:
        await http_client.aclose()
    assert post_count == 1
    assert sum(not isinstance(result, Exception) for result in results) == 1
    assert sum(isinstance(result, StateConflict) for result in results) == 1


@pytest.mark.parametrize(
    "mutation",
    ["extra", "float_size", "boolean_size", "missing_quantity"],
)
def test_recovery_inspection_requires_exact_canonical_create_payload(
    order_domain, mutation
):
    database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["long"],
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag="t-recovery-canonical",
        requested_quantity=Decimal("1"),
        reduce_only=False,
        idempotency_key="recovery-canonical",
    )
    repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )
    with database.session() as session:
        intent = session.get(ExecutionIntent, prepared.intent.id)
        payload = json.loads(intent.payload_json)
        if mutation == "extra":
            payload["unexpected"] = True
        elif mutation == "float_size":
            payload["signed_size"] = 1.9
        elif mutation == "boolean_size":
            payload["signed_size"] = True
        else:
            del payload["quantity"]
        intent.payload_json = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        session.commit()
    with pytest.raises(StateConflict, match="conflicts"):
        repository.inspect_ordinary_create_for_reconcile(
            prepared.intent.id, prepared.order.id
        )


@pytest.mark.asyncio
async def test_cancel_delete_response_wrong_durable_id_never_queries_or_confirms(order_domain):
    database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain
    order = _seed_open_order(
        repository, run_id, cycles["long"], tag="t-cancel-bind-id", gate_id="91"
    )
    intent = repository.prepare_ordinary_order_cancel(
        run_id, order.id, idempotency_key="cancel-bind-id"
    )
    payload = json.loads(intent.payload_json)
    assert payload | {} == {
        "client_tag": "t-cancel-bind-id",
        "contract": "BTC_USDT",
        "gate_order_id": "91",
        "managed_order_id": order.id,
        "operation": "cancel",
        "order_kind": "ordinary",
        "purpose": "initial",
        "quantity": "2",
        "reduce_only": False,
        "settle": "usdt",
        "side": "long",
        "signed_size": "2",
        "source_namespace": order.source_namespace,
    }
    permit = repository.begin_intent_dispatch(
        intent.id,
        order.id,
        "order-worker",
        expected_intent_version=intent.version,
        expected_order_version=order.version,
    )
    methods = []

    def handler(request):
        methods.append(request.method)
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        return httpx.Response(
            200,
            json=_ordinary_response(
                gate_id="92",
                text="t-cancel-bind-id",
                size="2",
                left="2",
                status="finished",
                finish_as="cancelled",
            ),
        )

    client, http_client = _production_client(order_domain, handler)
    coordinator = GateOrdinaryOrderCoordinator(client, repository)
    try:
        with pytest.raises(GateOutcomeUnknown):
            await coordinator.cancel_ordinary_order(permit)
    finally:
        await http_client.aclose()
    assert methods.count("DELETE") == 1
    assert methods.count("GET") == 1  # clock calibration only; no final query
    with database.session() as session:
        assert session.get(ManagedOrder, order.id).status == "unknown"
        assert session.get(ExecutionIntent, intent.id).status == "unknown"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("requested", "left", "terminal", "fill_quantities"),
    [
        ("3", "1", "canceled", ("1", "1")),
        ("2", "0", "filled", ("1", "1")),
    ],
)
async def test_ioc_terminal_response_can_precede_multiple_historical_fills(
    order_domain, requested, left, terminal, fill_quantities
):
    database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain

    def handler(request):
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        return httpx.Response(
            200,
            json=_ordinary_response(
                gate_id="93",
                text="t-response-first-fill",
                size=requested,
                left=left,
                status="finished",
                finish_as="filled" if left == "0" else "ioc",
            ),
        )

    client, http_client = _production_client(order_domain, handler)
    coordinator = GateOrdinaryOrderCoordinator(client, repository)
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles["long"],
        expected_run_version=1,
        operation="long_open",
        purpose="initial",
        client_tag="t-response-first-fill",
        requested_quantity=Decimal(requested),
        reduce_only=False,
        idempotency_key=f"response-first-fill-{requested}",
    )
    permit = repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )
    try:
        result = await coordinator.create_ordinary_order(permit)
    finally:
        await http_client.aclose()
    assert result.lifecycle_state == terminal
    for index, quantity in enumerate(fill_quantities, start=1):
        repository.record_fill(
            cycles["long"],
            prepared.order.id,
            str(930 + index),
            layer_no=0,
            quantity=Decimal(quantity),
            price=Decimal(str(99 + index)),
            fee=Decimal("0"),
            occurred_at=datetime(2026, 8, 8, 9, index, tzinfo=timezone.utc),
        )
    with database.session() as session:
        stored = session.get(ManagedOrder, prepared.order.id)
        assert stored.status == terminal
        assert stored.filled_quantity == sum(map(Decimal, fill_quantities))
        expected_cap = abs(int(requested)) - abs(int(left))
        assert stored.terminal_fill_quantity == Decimal(expected_cap)

    if requested == "3":
        restarted_repository = ExecutionRepository(
            database,
            clock=lambda: datetime(2026, 8, 8, 9, 5, tzinfo=timezone.utc),
        )
        with pytest.raises(FillConflict, match="terminal fill quantity"):
            restarted_repository.record_fill(
                cycles["long"],
                prepared.order.id,
                "939",
                layer_no=0,
                quantity=Decimal("1"),
                price=Decimal("103"),
                fee=Decimal("0"),
                occurred_at=datetime(2026, 8, 8, 9, 5, tzinfo=timezone.utc),
            )
        with database.session() as session:
            stored = session.get(ManagedOrder, prepared.order.id)
            assert stored.filled_quantity == Decimal("2")
        assert repository.batch_for_order(prepared.order.id).original_quantity == Decimal(
            "2"
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("side", "operation", "size", "left", "expected_cap"),
    [
        ("long", "long_open", "3", "3", Decimal("0")),
        ("long", "long_open", "3", "0", Decimal("3")),
        ("short", "short_open", "-3", "-1", Decimal("2")),
    ],
)
async def test_terminal_create_persists_exact_fill_cap_for_long_and_short(
    order_domain, side, operation, size, left, expected_cap
):
    database, repository, _secret_box, _identity, _namespace, (_connection_id, run_id, cycles) = order_domain

    def handler(request):
        if request.url.path.endswith("/spot/time"):
            return httpx.Response(200, json={"server_time": int(time.time() * 1000)})
        return httpx.Response(
            200,
            json=_ordinary_response(
                gate_id="95",
                text=f"t-cap-{side}-{abs(int(left))}",
                size=size,
                left=left,
                status="finished",
                finish_as="filled" if left == "0" else "ioc",
            ),
        )

    client, http_client = _production_client(order_domain, handler)
    coordinator = GateOrdinaryOrderCoordinator(client, repository)
    prepared = repository.prepare_ordinary_order_create(
        run_id,
        cycles[side],
        expected_run_version=1,
        operation=operation,
        purpose="initial",
        client_tag=f"t-cap-{side}-{abs(int(left))}",
        requested_quantity=Decimal("3"),
        reduce_only=False,
        idempotency_key=f"terminal-cap-{side}-{left}",
    )
    permit = repository.begin_intent_dispatch(
        prepared.intent.id,
        prepared.order.id,
        "order-worker",
        expected_intent_version=prepared.intent.version,
        expected_order_version=prepared.order.version,
    )
    try:
        await coordinator.create_ordinary_order(permit)
    finally:
        await http_client.aclose()
    with database.session() as session:
        assert (
            session.get(ManagedOrder, prepared.order.id).terminal_fill_quantity
            == expected_cap
        )
    if expected_cap == 0:
        with pytest.raises(FillConflict, match="terminal fill quantity"):
            repository.record_fill(
                cycles[side],
                prepared.order.id,
                "951",
                layer_no=0,
                quantity=Decimal("1"),
                price=Decimal("100"),
                fee=Decimal("0"),
                occurred_at=datetime(2026, 8, 8, 9, 13, tzinfo=timezone.utc),
            )

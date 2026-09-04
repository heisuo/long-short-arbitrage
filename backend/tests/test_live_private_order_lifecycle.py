import json
from decimal import Decimal

import pytest

from app.models import ExecutionIntent, ManagedOrder, StrategyRun
from app.services.gate_stream_protocol import decode_gate_message
from app.services.gate_stream_client import exception_diagnostic_code
from app.services.live_execution_worker import LiveExecutionError, LiveStrategyWorker
from tests.test_execution_live_runtime import NOW, _runtime_fixture


def order_context(tmp_path, side, *, filled=False):
    database, repository, namespace, (run_id, cycles) = _runtime_fixture(tmp_path)
    with database.session() as session:
        order = ManagedOrder(
            run_id=run_id, side_cycle_id=cycles[side], side=side,
            source_namespace=namespace, purpose="replenishment", kind="ordinary",
            client_tag="t-private-lifecycle", gate_order_id="350999297205921737",
            status="filled" if filled else "submitted", requested_quantity=Decimal("28"),
            filled_quantity=Decimal("28") if filled else Decimal("0"),
            average_fill_price=Decimal("107.9") if filled else None,
            terminal_fill_quantity=Decimal("28") if filled else None,
            reduce_only=False, layer_no=1, created_at=NOW, updated_at=NOW,
        )
        session.add(order)
        session.flush()
        session.add(ExecutionIntent(
            run_id=run_id, managed_order_id=order.id, side=side,
            kind="create_ordinary", idempotency_key="private-lifecycle-test",
            payload_json=json.dumps({
                "managed_order_id": order.id, "order_kind": "ordinary",
                "client_tag": order.client_tag, "contract": "SOXL_USDT",
                "operation": f"{side}_open", "purpose": "replenishment",
                "quantity": "28", "signed_size": "28" if side == "long" else "-28",
                "reduce_only": False, "settle": "usdt", "side": side,
                "source_namespace": namespace, "price": "0", "tif": "ioc",
            }), status="confirmed", gate_order_id=order.gate_order_id,
            gate_order_id_format_version=1, created_at=NOW, updated_at=NOW,
        ))
        session.commit()
        order_id = order.id
        run = session.get(StrategyRun, run_id)
        session.expunge(run)
    worker = object.__new__(LiveStrategyWorker)
    worker._database = database
    worker._repository = repository
    return database, worker, run, order_id


def private_event(side, finish_as, status, left):
    sign = 1 if side == "long" else -1
    return decode_gate_message(json.dumps({
        "time": int(NOW.timestamp()), "time_ms": int(NOW.timestamp() * 1000),
        "channel": "futures.orders", "event": "update",
        "result": [{
            "id": 350999297205921737, "contract": "SOXL_USDT",
            "size": str(sign * 28), "left": str(sign * left),
            "status": status, "finish_as": finish_as, "text": "t-private-lifecycle",
            "is_reduce_only": False,
        }],
    }))[0]


@pytest.mark.parametrize("side", ["long", "short"])
@pytest.mark.parametrize(("marker", "status", "left", "expected"), [
    ("_new", "open", 28, "open"),
    ("_update", "open", 19, "partially_filled"),
    ("_update", "finished", 0, "filled"),
])
def test_documented_order_markers_reach_the_real_lifecycle_repository(
    tmp_path, side, marker, status, left, expected,
):
    database, worker, run, order_id = order_context(tmp_path, side)
    worker._apply_group_ordinary_lifecycle_event(run, private_event(side, marker, status, left))
    with database.session() as session:
        order = session.get(ManagedOrder, order_id)
        assert order.status == expected
        # A lifecycle message alone must not invent actual fills or positions.
        assert order.filled_quantity == Decimal("0")
        assert order.terminal_fill_quantity == (Decimal("28") if status == "finished" else None)


def test_late_open_event_does_not_regress_an_exact_terminal_order(tmp_path):
    database, worker, run, order_id = order_context(tmp_path, "short", filled=True)
    worker._apply_group_ordinary_lifecycle_event(run, private_event("short", "_new", "open", 28))
    with database.session() as session:
        order = session.get(ManagedOrder, order_id)
        assert order.status == "filled"
        assert order.filled_quantity == order.terminal_fill_quantity == Decimal("28")


def test_unknown_order_marker_still_fails_closed(tmp_path):
    database, worker, run, order_id = order_context(tmp_path, "short")
    with pytest.raises(LiveExecutionError, match="private_order_lifecycle_unknown"):
        worker._apply_group_ordinary_lifecycle_event(
            run, private_event("short", "future_unknown_reason", "finished", 0)
        )
    with database.session() as session:
        assert session.get(ManagedOrder, order_id).status == "submitted"


def test_private_lifecycle_diagnostic_retains_only_known_machine_codes():
    assert exception_diagnostic_code(LiveExecutionError(
        "private_order_lifecycle_unknown"
    )) == "PRIVATE_ORDER_LIFECYCLE_UNKNOWN"
    assert exception_diagnostic_code(LiveExecutionError(
        "api-key-secret-value"
    )) == "LIVE_EXECUTION_ERROR"
    assert exception_diagnostic_code(RuntimeError(
        "private_order_lifecycle_unknown"
    )) == "RUNTIME_ERROR"

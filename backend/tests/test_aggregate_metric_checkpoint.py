from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from app.services.aggregate_metric_checkpoint import AggregateMetricCheckpoint
from app.services.cross_symbol_price_index import AggregateMetric


NOW = datetime(2026, 8, 26, 12, 0, tzinfo=timezone.utc)


class CapturingMetricSink:
    def __init__(self) -> None:
        self.rows: list[AggregateMetric] = []

    def write_metric(self, metric: AggregateMetric) -> None:
        self.rows.append(metric)


def metric(*, group_id: int, sequence: int) -> AggregateMetric:
    return AggregateMetric(
        group_id=group_id,
        group_version=1,
        source_pnl_usdt=Decimal("1"),
        target_pnl_usdt=Decimal("2"),
        combined_pnl_usdt=Decimal("3"),
        source_notional_usdt=Decimal("10"),
        rate=Decimal("30"),
        quote_sequence=sequence,
        observed_at=NOW,
    )


def test_checkpoint_coalesces_rebuildable_metrics_per_second() -> None:
    sink = CapturingMetricSink()
    checkpoint = AggregateMetricCheckpoint(
        sink=sink, interval=timedelta(seconds=1)
    )

    for sequence in range(100):
        checkpoint.offer(metric(group_id=7, sequence=sequence))

    assert checkpoint.flush_due(NOW + timedelta(milliseconds=999)) == 0
    assert checkpoint.flush_due(NOW + timedelta(seconds=1)) == 1
    assert sink.rows[0].quote_sequence == 99


def test_checkpoint_keeps_independent_deadlines_per_group() -> None:
    sink = CapturingMetricSink()
    checkpoint = AggregateMetricCheckpoint(
        sink=sink, interval=timedelta(seconds=1)
    )
    checkpoint.offer(metric(group_id=7, sequence=1))
    checkpoint.offer(
        replace(
            metric(group_id=8, sequence=2),
            observed_at=NOW + timedelta(milliseconds=500),
        )
    )

    assert checkpoint.flush_due(NOW + timedelta(seconds=1)) == 1
    assert [row.group_id for row in sink.rows] == [7]
    assert checkpoint.flush_due(NOW + timedelta(milliseconds=1500)) == 1
    assert [row.group_id for row in sink.rows] == [7, 8]


def test_shutdown_flush_writes_all_pending_metrics_immediately() -> None:
    sink = CapturingMetricSink()
    checkpoint = AggregateMetricCheckpoint(
        sink=sink, interval=timedelta(seconds=1)
    )
    checkpoint.offer(metric(group_id=8, sequence=2))
    checkpoint.offer(metric(group_id=7, sequence=3))

    assert checkpoint.flush_all() == 2
    assert [(row.group_id, row.quote_sequence) for row in sink.rows] == [
        (7, 3),
        (8, 2),
    ]
    assert checkpoint.flush_all() == 0

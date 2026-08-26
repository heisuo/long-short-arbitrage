"""Rate-limited persistence for rebuildable aggregate market metrics."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Protocol

from app.services.cross_symbol_price_index import AggregateMetric


class AggregateMetricSink(Protocol):
    def write_metric(self, metric: AggregateMetric) -> None: ...


class AggregateMetricCheckpoint:
    """Coalesce ordinary metrics while preserving one deadline per group."""

    def __init__(self, *, sink: AggregateMetricSink, interval: timedelta) -> None:
        if not callable(getattr(sink, "write_metric", None)):
            raise ValueError("aggregate metric sink is invalid")
        if not isinstance(interval, timedelta) or interval <= timedelta(0):
            raise ValueError("aggregate metric checkpoint interval is invalid")
        self._sink = sink
        self._interval = interval
        self._pending: dict[int, tuple[datetime, AggregateMetric]] = {}

    def offer(self, metric: AggregateMetric) -> None:
        if not isinstance(metric, AggregateMetric) or metric.group_id < 1:
            raise ValueError("aggregate checkpoint metric is invalid")
        if metric.observed_at.tzinfo is None:
            raise ValueError("aggregate checkpoint timestamp must be timezone-aware")
        current = self._pending.get(metric.group_id)
        if current is None:
            self._pending[metric.group_id] = (
                metric.observed_at + self._interval,
                metric,
            )
            return
        deadline, prior = current
        if metric.quote_sequence < prior.quote_sequence:
            raise ValueError("aggregate checkpoint sequence moved backwards")
        self._pending[metric.group_id] = (deadline, metric)

    def flush_due(self, now: datetime) -> int:
        if not isinstance(now, datetime) or now.tzinfo is None:
            raise ValueError("aggregate checkpoint clock must be timezone-aware")
        due = sorted(
            (
                (group_id, deadline, metric)
                for group_id, (deadline, metric) in self._pending.items()
                if deadline <= now
            ),
            key=lambda item: (item[1], item[0]),
        )
        written = 0
        for group_id, deadline, metric in due:
            current = self._pending.get(group_id)
            if current != (deadline, metric):
                continue
            self._sink.write_metric(metric)
            del self._pending[group_id]
            written += 1
        return written

    def flush_all(self) -> int:
        pending = sorted(
            (
                (group_id, deadline, metric)
                for group_id, (deadline, metric) in self._pending.items()
            ),
            key=lambda item: (item[0], item[1]),
        )
        written = 0
        for group_id, deadline, metric in pending:
            current = self._pending.get(group_id)
            if current != (deadline, metric):
                continue
            self._sink.write_metric(metric)
            del self._pending[group_id]
            written += 1
        return written

    def discard(self, group_id: int) -> None:
        if type(group_id) is not int or group_id < 1:
            raise ValueError("aggregate checkpoint group identity is invalid")
        self._pending.pop(group_id, None)


__all__ = ["AggregateMetricCheckpoint", "AggregateMetricSink"]

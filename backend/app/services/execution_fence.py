"""Synchronous fail-closed fence shared by one live group attempt."""

from __future__ import annotations


class ExecutionFenceClosed(RuntimeError):
    """The owning stream generation can no longer create exchange effects."""


class ExecutionFence:
    """One-way execution gate safe to check at non-awaiting dispatch boundaries."""

    def __init__(self) -> None:
        self._reason: str | None = None

    @property
    def reason(self) -> str | None:
        return self._reason

    def poison(self, reason: str) -> None:
        if not isinstance(reason, str) or not reason:
            raise ValueError("execution fence reason is invalid")
        if self._reason is None:
            self._reason = reason

    def assert_open(self) -> None:
        if self._reason is not None:
            raise ExecutionFenceClosed(self._reason)


__all__ = ["ExecutionFence", "ExecutionFenceClosed"]

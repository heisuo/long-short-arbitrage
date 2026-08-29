"""Synchronous fail-closed execution fence shared by one live group attempt."""

from __future__ import annotations


class ExecutionFenceClosed(RuntimeError):
    """The owning stream generation can no longer create exchange effects."""


class ExecutionFence:
    """Permanent poison plus token-bound temporary latches for safe recovery."""

    def __init__(self) -> None:
        self._reason: str | None = None
        self._suspended_reason: str | None = None
        self._suspension_token: object | None = None

    @property
    def reason(self) -> str | None:
        return self._reason or self._suspended_reason

    def suspend(self, reason: str) -> object:
        """Temporarily latch execution until the exact owner resumes it."""

        if not isinstance(reason, str) or not reason:
            raise ValueError("execution fence reason is invalid")
        self.assert_open()
        token = object()
        self._suspended_reason = reason
        self._suspension_token = token
        return token

    def resume(self, token: object) -> None:
        """Resume only the matching temporary latch; poison is irreversible."""

        self.assert_suspended_by(token)
        self._suspended_reason = None
        self._suspension_token = None

    def assert_suspended_by(self, token: object) -> None:
        """Allow only the exact latch owner while rejecting permanent poison."""

        if self._reason is not None:
            raise ExecutionFenceClosed(self._reason)
        if (
            self._suspended_reason is None
            or self._suspension_token is None
            or token is not self._suspension_token
        ):
            raise ValueError("execution fence suspension token is invalid")

    def poison(self, reason: str) -> None:
        if not isinstance(reason, str) or not reason:
            raise ValueError("execution fence reason is invalid")
        if self._reason is None:
            self._reason = reason

    def assert_open(self) -> None:
        reason = self._reason or self._suspended_reason
        if reason is not None:
            raise ExecutionFenceClosed(reason)


__all__ = ["ExecutionFence", "ExecutionFenceClosed"]

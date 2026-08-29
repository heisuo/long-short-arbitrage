import pytest

from app.services.execution_fence import ExecutionFence, ExecutionFenceClosed


def test_temporary_latch_requires_exact_token_and_rejects_nested_suspend() -> None:
    fence = ExecutionFence()
    first = fence.suspend("RESNAPSHOT_REQUIRED")

    with pytest.raises(ExecutionFenceClosed, match="RESNAPSHOT_REQUIRED"):
        fence.suspend("NESTED_RELOAD")
    for invalid in (True, object(), 0):
        with pytest.raises(ValueError, match="token"):
            fence.assert_suspended_by(invalid)
        with pytest.raises(ValueError, match="token"):
            fence.resume(invalid)
    fence.assert_suspended_by(first)
    with pytest.raises(ExecutionFenceClosed, match="RESNAPSHOT_REQUIRED"):
        fence.assert_open()

    fence.resume(first)
    fence.assert_open()

    second = fence.suspend("CONFIG_RELOAD")
    with pytest.raises(ValueError, match="token"):
        fence.resume(first)
    fence.resume(second)
    fence.assert_open()


def test_permanent_poison_cannot_be_resumed_by_temporary_token() -> None:
    fence = ExecutionFence()
    token = fence.suspend("RESNAPSHOT_REQUIRED")
    fence.poison("PRIVATE_STREAM_FAILED")

    with pytest.raises(ExecutionFenceClosed, match="PRIVATE_STREAM_FAILED"):
        fence.assert_suspended_by(token)
    with pytest.raises(ExecutionFenceClosed, match="PRIVATE_STREAM_FAILED"):
        fence.resume(token)
    with pytest.raises(ExecutionFenceClosed, match="PRIVATE_STREAM_FAILED"):
        fence.assert_open()

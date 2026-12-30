import pytest

from nox_agent.config import RetryPolicy
from nox_agent.errors import RetryExhaustedError
from nox_agent.retry import compute_backoff, retry_async, retry_sync


def test_backoff_grows_and_caps() -> None:
    policy = RetryPolicy(max_attempts=5, base_delay_seconds=1, max_delay_seconds=3, multiplier=2, jitter_ratio=0)
    assert compute_backoff(policy, 1) == 1
    assert compute_backoff(policy, 2) == 2
    assert compute_backoff(policy, 3) == 3


@pytest.mark.asyncio
async def test_retry_async_succeeds_after_transient_failures() -> None:
    attempts = {"count": 0}

    async def flaky() -> str:
        attempts["count"] += 1
        if attempts["count"] < 3:
            raise RuntimeError("temporary")
        return "ok"

    result = await retry_async(
        flaky,
        RetryPolicy(max_attempts=3, base_delay_seconds=0, max_delay_seconds=0, jitter_ratio=0),
    )
    assert result == "ok"
    assert attempts["count"] == 3


@pytest.mark.asyncio
async def test_retry_async_exhausts() -> None:
    async def always() -> None:
        raise ValueError("nope")

    with pytest.raises(RetryExhaustedError) as error:
        await retry_async(
            always,
            RetryPolicy(max_attempts=2, base_delay_seconds=0, max_delay_seconds=0, jitter_ratio=0),
        )
    assert error.value.attempts == 2
    assert isinstance(error.value.last_error, ValueError)


def test_retry_sync_success() -> None:
    values = iter([1, 2])

    def op() -> int:
        value = next(values)
        if value == 1:
            raise RuntimeError("again")
        return value

    assert retry_sync(op, RetryPolicy(max_attempts=3, base_delay_seconds=0, max_delay_seconds=0, jitter_ratio=0)) == 2

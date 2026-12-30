"""Bounded retries with exponential backoff."""

from __future__ import annotations

import asyncio
import random
from collections.abc import Awaitable, Callable
from typing import TypeVar

from nox_agent.config import RetryPolicy
from nox_agent.errors import RetryExhaustedError

T = TypeVar("T")


def compute_backoff(policy: RetryPolicy, attempt: int, *, rng: random.Random | None = None) -> float:
    return policy.delay_for_attempt(attempt, rng=rng)


async def retry_async(
    operation: Callable[[], Awaitable[T]],
    policy: RetryPolicy,
    *,
    retry_on: tuple[type[BaseException], ...] = (Exception,),
    on_retry: Callable[[int, BaseException, float], Awaitable[None] | None] | None = None,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    rng: random.Random | None = None,
) -> T:
    """Run ``operation`` until it succeeds or the policy is exhausted.

    ``attempt`` counts from 1. The first failure waits ``delay_for_attempt(1)``.
    """
    last_error: BaseException | None = None
    for attempt in range(1, policy.max_attempts + 1):
        try:
            return await operation()
        except retry_on as error:
            last_error = error
            if attempt >= policy.max_attempts:
                break
            delay = compute_backoff(policy, attempt, rng=rng)
            if on_retry is not None:
                result = on_retry(attempt, error, delay)
                if asyncio.iscoroutine(result):
                    await result
            await sleep(delay)
    raise RetryExhaustedError(
        f"Retry policy exhausted after {policy.max_attempts} attempts",
        attempts=policy.max_attempts,
        last_error=last_error,
    ) from last_error


def retry_sync(
    operation: Callable[[], T],
    policy: RetryPolicy,
    *,
    retry_on: tuple[type[BaseException], ...] = (Exception,),
    sleep: Callable[[float], None] | None = None,
    rng: random.Random | None = None,
) -> T:
    import time

    sleeper = sleep or time.sleep
    last_error: BaseException | None = None
    for attempt in range(1, policy.max_attempts + 1):
        try:
            return operation()
        except retry_on as error:
            last_error = error
            if attempt >= policy.max_attempts:
                break
            sleeper(compute_backoff(policy, attempt, rng=rng))
    raise RetryExhaustedError(
        f"Retry policy exhausted after {policy.max_attempts} attempts",
        attempts=policy.max_attempts,
        last_error=last_error,
    ) from last_error

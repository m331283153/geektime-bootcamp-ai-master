"""Reusable asynchronous retry policy with exponential backoff."""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TypeVar

T = TypeVar("T")


@dataclass(frozen=True)
class RetryPolicy:
    """Number of retries and delay between attempts."""

    max_retries: int
    retry_delay: float
    backoff_factor: float = 2.0

    def __post_init__(self) -> None:
        if self.max_retries < 0:
            raise ValueError("max_retries must be >= 0")
        if self.retry_delay < 0:
            raise ValueError("retry_delay must be >= 0")
        if self.backoff_factor < 1:
            raise ValueError("backoff_factor must be >= 1")

    def delay_after(self, attempt: int) -> float:
        """Return the delay after a zero-based failed attempt."""
        return self.retry_delay * self.backoff_factor**attempt


async def retry_async(
    operation: Callable[[int], Awaitable[T]],
    *,
    policy: RetryPolicy,
    should_retry: Callable[[Exception], bool],
    on_retry: Callable[[Exception, int], None] | None = None,
) -> T:
    """Run an operation until it succeeds or its retry budget is exhausted.

    ``operation`` receives the zero-based attempt number. Non-retryable errors
    propagate immediately. Cancellation is never intercepted.
    """
    for attempt in range(policy.max_retries + 1):
        try:
            return await operation(attempt)
        except Exception as error:
            if attempt >= policy.max_retries or not should_retry(error):
                raise
            if on_retry is not None:
                on_retry(error, attempt)
            await asyncio.sleep(policy.delay_after(attempt))

    raise RuntimeError("Retry loop ended without a result")  # pragma: no cover

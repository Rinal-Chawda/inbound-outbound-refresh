"""Simple retry decorator for transient failures."""
from __future__ import annotations

import logging
import time
from collections.abc import Callable
from typing import Any, TypeVar

F = TypeVar("F", bound=Callable[..., Any])

logger = logging.getLogger(__name__)


def with_retry(
    fn: F,
    retries: int = 2,
    delay_seconds: int = 180,
    exceptions: tuple[type[Exception], ...] = (Exception,),
    label: str = "",
) -> Any:
    """Calls fn with retry logic. Returns fn's result or re-raises last exception."""
    name = label or getattr(fn, "__name__", str(fn))
    for attempt in range(1, retries + 2):  # +2: first attempt + N retries
        try:
            return fn()
        except exceptions as exc:
            if attempt > retries:
                logger.error(
                    "retry exhausted after %d attempt(s) for %s: %s",
                    attempt, name, exc,
                )
                raise
            logger.warning(
                "attempt %d/%d failed for %s: %s — retrying in %ds",
                attempt, retries + 1, name, exc, delay_seconds,
            )
            time.sleep(delay_seconds)
    raise RuntimeError("unreachable")

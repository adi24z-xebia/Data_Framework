"""Bounded retry with exponential backoff and jitter (ported from MOHESR nb_dq_apply.retry_concurrent)."""

from __future__ import annotations

import random
import time
from collections.abc import Callable
from typing import TypeVar

from mdif.logging.error_classifier import classify

T = TypeVar("T")


def with_retry(operation: Callable[[], T], description: str, attempts: int = 5, base_seconds: float = 2.0,
               max_seconds: float = 30.0, only_retryable: bool = True, log=print,
               sleep: Callable[[float], None] = time.sleep) -> T:
    """Run operation; on a retryable failure wait and try again, up to `attempts` total tries."""
    for attempt in range(1, attempts + 1):
        try:
            return operation()
        except Exception as exc:  # noqa: BLE001 - we classify and re-raise
            info = classify(exc)
            if attempt == attempts or (only_retryable and not info.retryable):
                raise
            wait = min(max_seconds, base_seconds * 2 ** (attempt - 1)) + random.uniform(0, 1)
            log(f"[retry] {description}: {info.category} (attempt {attempt}/{attempts}); retrying in {wait:.1f}s")
            sleep(wait)
    raise AssertionError("unreachable")

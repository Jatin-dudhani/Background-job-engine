"""Exponential backoff with jitter for job retry scheduling."""

import os
import random

_DEFAULT_BASE = float(os.environ.get("JOB_ENGINE_BACKOFF_BASE", "10.0"))
_DEFAULT_MAX = float(os.environ.get("JOB_ENGINE_BACKOFF_MAX", "3600.0"))


def compute_backoff(
    attempt: int,
    base_delay: float | None = None,
    max_delay: float | None = None,
    jitter: bool = True,
) -> float:
    if base_delay is None:
        base_delay = _DEFAULT_BASE
    if max_delay is None:
        max_delay = _DEFAULT_MAX
    delay = min(base_delay * (2 ** (attempt - 1)), max_delay)
    if jitter:
        delay *= random.uniform(0.5, 1.5)
    return delay

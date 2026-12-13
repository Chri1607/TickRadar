"""Single-process scheduler for incremental sync.

Cycles run one after another in the calling thread, so one process cannot
overlap itself. A second process is kept out by the PostgreSQL advisory
lock held for the life of the command. The lock is not taken here; the
command takes it before the first cycle.

A failed cycle is logged and the loop continues. Transient failures are
retried inside the sync job, up to its own bound, before that job is marked
failed. This loop does not add a second retry budget.

Sleep uses the injected clock. Tests advance that clock instead of waiting
for a real interval. The scheduler does not start on import.
"""

from __future__ import annotations

import logging
import math
from collections.abc import Callable
from dataclasses import dataclass

from marketwatch.services.policy import redact_secrets

logger = logging.getLogger("marketwatch.sync")


@dataclass(frozen=True, slots=True)
class ScheduleResult:
    """How many cycles finished before the stop flag or the cycle bound."""

    cycles: int
    failed_cycles: int


def run_schedule(
    execute: Callable[[], None],
    *,
    interval_seconds: float,
    stop: Callable[[], bool],
    sleep: Callable[[float], None],
    monotonic: Callable[[], float],
    max_cycles: int | None = None,
    slice_seconds: float = 0.25,
) -> ScheduleResult:
    """Run ``execute`` until stopped. Return after ``max_cycles`` if that is set.

    ``interval_seconds`` is measured with ``monotonic``, not the wall clock.
    Market intervals stay in UTC inside the sync job. A cycle that raises
    does not cancel later cycles. ``stop`` is checked between cycles and
    between short sleeps, so a shutdown does not wait out the whole interval
    and does not abandon the cycle already running.
    """
    if not math.isfinite(slice_seconds) or slice_seconds <= 0:
        raise ValueError("slice_seconds must be finite and positive.")
    if not math.isfinite(interval_seconds) or interval_seconds <= 0:
        raise ValueError("interval_seconds must be positive.")
    if max_cycles is not None and max_cycles < 1:
        raise ValueError("max_cycles must be at least 1.")
    cycles = 0
    failed = 0
    while not stop():
        try:
            execute()
        except Exception as exc:
            failed += 1
            logger.error("sync cycle failed error=%s", redact_secrets(str(exc)))
        cycles += 1
        if max_cycles is not None and cycles >= max_cycles:
            return ScheduleResult(cycles, failed)
        if not _wait(interval_seconds, stop, sleep, monotonic, slice_seconds):
            return ScheduleResult(cycles, failed)
    return ScheduleResult(cycles, failed)


def _wait(
    seconds: float,
    stop: Callable[[], bool],
    sleep: Callable[[float], None],
    monotonic: Callable[[], float],
    slice_seconds: float,
) -> bool:
    """Sleep until the interval elapses. Return False when ``stop`` is set."""
    deadline = monotonic() + seconds
    while not stop():
        remaining = deadline - monotonic()
        if remaining <= 0:
            return True
        sleep(min(slice_seconds, remaining))
    return False

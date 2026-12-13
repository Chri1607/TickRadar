"""Incremental historical sync for one product and one granularity.

A checkpoint is the exclusive end of the interval this job has processed.
It advances only after candles and quality notes commit together. The
latest stored candle is not that proof: an empty minute has no row, and an
unresolved minute stays a quality note.

The open bucket that contains ``now`` is never requested. An empty database
uses ``--since`` or a bounded lookback. It does not download unlimited
history.

Overlap re-reads a few closed buckets. Identical rows are skipped. The same
OHLCV with a different provenance is recorded and skipped, so the overlap
stays usable without changing the stored row. Different OHLCV fails the job
and leaves the checkpoint where it was.

Up to eight open candle notes may extend the range after the retry delay.
Forward and overlap intervals may encounter the same buckets sooner.
A candle page does not resolve a trade-id gap. A failed attempt stamps
those notes so the next immediate run does not request them again. The
uncovered forward range is retried on the next run because its checkpoint
did not move.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, sessionmaker

from marketwatch.aggregation.engine import bucket_start
from marketwatch.database.errors import CandleConflictError, DatabaseError
from marketwatch.database.models import CandleRow, IngestionJob
from marketwatch.database.repository import (
    advance_checkpoint,
    complete_ingestion_job,
    fail_ingestion_job,
    find_candle_row,
    get_checkpoint,
    insert_candles,
    list_due_candle_gaps,
    resolve_candle_note,
    start_incremental_job,
    touch_candle_gaps,
    upsert_quality_gap,
)
from marketwatch.ingestion.candles import (
    PAGE_CANDLE_BUDGET,
    Candle,
    require_granularity,
    require_utc,
)
from marketwatch.ingestion.client import CoinbaseRestClient
from marketwatch.ingestion.errors import CoinbaseStatusError, HistoricalRangeError
from marketwatch.ingestion.history import (
    ABSOLUTE_MAX_REQUESTS,
    DEFAULT_MAX_REQUESTS,
    HistoricalCandles,
    fetch_historical_candles,
)
from marketwatch.quality.gaps import CONFLICT, EMPTY, UNRESOLVED
from marketwatch.services.policy import is_transient, redact_secrets

logger = logging.getLogger("marketwatch.sync")

DEFAULT_LOOKBACK_MINUTES = 120
DEFAULT_OVERLAP_BUCKETS = 2
DEFAULT_GAP_RETRY_SECONDS = 900
MAX_GAP_RETRIES = 8
MAX_LOOKBACK_MINUTES = 24 * 60
MAX_OVERLAP_BUCKETS = 30
DEFAULT_MAX_RETRIES = 2
MAX_RETRIES = 8
JOB_TYPE = "incremental"


@dataclass(frozen=True, slots=True)
class SyncRequest:
    """One product and granularity to bring forward."""

    product_id: str
    granularity: int
    since: datetime | None = None
    lookback_minutes: int = DEFAULT_LOOKBACK_MINUTES
    overlap_buckets: int = DEFAULT_OVERLAP_BUCKETS
    gap_retry_seconds: int = DEFAULT_GAP_RETRY_SECONDS
    max_requests: int = DEFAULT_MAX_REQUESTS
    max_retries: int = DEFAULT_MAX_RETRIES
    page_delay_seconds: float = 0.25


@dataclass(frozen=True, slots=True)
class SyncPlan:
    """The half-open interval this run will consider.

    ``should_fetch`` is false when the checkpoint is already at the latest
    closed bucket and the overlap is zero. The requested job range is still
    non-empty so the job row can be stored.
    """

    start: datetime
    end: datetime
    should_fetch: bool
    covered_until: datetime | None


@dataclass(frozen=True, slots=True)
class SyncOutcome:
    """What one series did. A failed outcome still has a job id when the row was committed."""

    job_id: int | None
    product_id: str
    granularity: int
    status: str
    requested_start: datetime | None
    requested_end: datetime | None
    received: int
    inserted: int
    skipped: int
    empty: int
    request_count: int
    covered_until: datetime | None
    error: str | None = None
    missing: int = 0


def plan_sync(
    *,
    now: datetime,
    granularity: int,
    covered_until: datetime | None,
    since: datetime | None,
    lookback_minutes: int,
    overlap_buckets: int,
    extra_buckets: Sequence[datetime] = (),
) -> SyncPlan:
    """Choose ``[start, end)`` without calling the exchange.

    ``end`` is the start of the bucket that contains ``now``. That bucket
    is still open and is not part of the request. When a checkpoint exists,
    ``since`` is ignored so a restart does not repeat the original download.
    """
    bucket = require_granularity(granularity)
    moment = require_utc(now, "now")
    end = bucket_start(moment, bucket)
    if isinstance(overlap_buckets, bool) or not isinstance(overlap_buckets, int):
        raise HistoricalRangeError("overlap must be a whole number of buckets.")
    if not 0 <= overlap_buckets <= MAX_OVERLAP_BUCKETS:
        raise HistoricalRangeError(f"overlap must be from 0 to {MAX_OVERLAP_BUCKETS} buckets.")
    if isinstance(lookback_minutes, bool) or not isinstance(lookback_minutes, int):
        raise HistoricalRangeError("lookback must be a whole number of minutes.")
    if not 0 <= lookback_minutes <= MAX_LOOKBACK_MINUTES:
        raise HistoricalRangeError(f"lookback must be from 0 to {MAX_LOOKBACK_MINUTES} minutes.")
    if covered_until is None:
        if since is not None:
            start = require_utc(since, "since")
            if start != bucket_start(start, bucket):
                raise HistoricalRangeError("--since must align to the requested bucket size.")
        else:
            if lookback_minutes <= 0:
                raise HistoricalRangeError(
                    "An empty checkpoint needs --since or a positive --lookback-minutes. "
                    "Unlimited history is not downloaded automatically."
                )
            start = bucket_start(end - timedelta(minutes=lookback_minutes), bucket)
    else:
        start = covered_until - timedelta(seconds=bucket * overlap_buckets)
    if extra_buckets:
        start = min(start, min(extra_buckets))
    if start >= end:
        if covered_until is None:
            raise HistoricalRangeError("The initial range does not contain a closed candle.")
        return SyncPlan(end - timedelta(seconds=bucket), end, False, covered_until)
    return SyncPlan(start, end, True, covered_until)


def run_once(
    factory: sessionmaker[Session],
    client: CoinbaseRestClient,
    requests: Sequence[SyncRequest],
    *,
    clock: Callable[[], datetime],
    sleep: Callable[[float], None],
    fetch: Callable[..., HistoricalCandles] = fetch_historical_candles,
    on_before_commit: Callable[[Session], None] | None = None,
) -> list[SyncOutcome]:
    """Run each series. One failure does not skip the remaining series."""
    outcomes: list[SyncOutcome] = []
    for request in requests:
        try:
            outcomes.append(
                run_series(
                    factory,
                    client,
                    request,
                    clock=clock,
                    sleep=sleep,
                    fetch=fetch,
                    on_before_commit=on_before_commit,
                )
            )
        except (SQLAlchemyError, DatabaseError, HistoricalRangeError) as exc:
            # Checkpoint reads and job creation may fail before a job ID exists.
            outcomes.append(_failed_without_job(request, exc))
    return outcomes


def run_series(
    factory: sessionmaker[Session],
    client: CoinbaseRestClient,
    request: SyncRequest,
    *,
    clock: Callable[[], datetime],
    sleep: Callable[[float], None],
    fetch: Callable[..., HistoricalCandles] = fetch_historical_candles,
    on_before_commit: Callable[[Session], None] | None = None,
) -> SyncOutcome:
    """Record a job, fetch only the planned interval, then commit or roll back."""
    now = clock()
    with factory() as session:
        covered = get_checkpoint(session, request.product_id, request.granularity)
        end_hint = bucket_start(require_utc(now, "now"), request.granularity)
        try:
            if not 1 <= request.max_requests <= ABSOLUTE_MAX_REQUESTS:
                raise HistoricalRangeError(
                    f"max_requests must be from 1 to {ABSOLUTE_MAX_REQUESTS}."
                )
            if type(request.max_retries) is not int or not 0 <= request.max_retries <= MAX_RETRIES:
                raise HistoricalRangeError(f"max_retries must be from 0 to {MAX_RETRIES}.")
            extra = _due_buckets(session, request, now, end_hint)
            plan = _plan_within_budget(request, now, covered, extra)
        except HistoricalRangeError as exc:
            session.rollback()
            return _failed_without_job(request, exc)
        job = start_incremental_job(
            session,
            request.product_id,
            request.granularity,
            plan.start,
            plan.end,
        )
        session.commit()
        job_id = job.id

    logger.info(
        "sync start job_id=%s product=%s granularity=%s start=%s end=%s fetch=%s",
        job_id,
        request.product_id,
        request.granularity,
        _iso(plan.start),
        _iso(plan.end),
        plan.should_fetch,
    )
    download: HistoricalCandles | None = None

    empty = 0

    def attempt() -> tuple[int, int, int, int, datetime | None]:
        nonlocal download, empty
        if plan.should_fetch and download is None:
            download = fetch(
                client,
                request.product_id,
                plan.start,
                plan.end,
                request.granularity,
                max_requests=request.max_requests,
                page_delay_seconds=request.page_delay_seconds,
                sleep=sleep,
            )
        with factory() as session:
            with session.begin():
                # A lost commit acknowledgement can leave a completed job.
                previous = session.get(IngestionJob, job_id, with_for_update=True)
                if previous is not None and previous.status == "succeeded":
                    return (
                        previous.persisted_count,
                        previous.skipped_count,
                        previous.missing_count,
                        download.request_count if download else 0,
                        get_checkpoint(session, request.product_id, request.granularity),
                    )
                if download is None:
                    complete_ingestion_job(
                        session,
                        job_id,
                        0,
                        skipped=0,
                        received=0,
                        missing=0,
                    )
                    inserted = skipped = missing = requests_made = 0
                    covered_now = covered
                else:
                    inserted, skipped, missing, empty = _apply(session, download, clock())
                    covered_now = advance_checkpoint(
                        session,
                        request.product_id,
                        request.granularity,
                        plan.end,
                    )
                    complete_ingestion_job(
                        session,
                        job_id,
                        inserted,
                        skipped=skipped,
                        received=len(download.candles),
                        missing=missing,
                    )
                    requests_made = download.request_count
                if on_before_commit is not None:
                    on_before_commit(session)
        return inserted, skipped, missing, requests_made, covered_now

    try:
        inserted, skipped, missing, requests_made, covered_now = _call_with_retries(
            attempt, max_retries=request.max_retries, sleep=sleep
        )
    except Exception as exc:
        message = redact_secrets(str(exc))
        received = 0 if download is None else len(download.candles)
        _mark_failed(factory, job_id, message, received)
        if isinstance(exc, _ValueConflict):
            try:
                with factory.begin() as session:
                    upsert_quality_gap(
                        session,
                        request.product_id,
                        kind="candle",
                        status=CONFLICT,
                        conflict_kind="ohlcv",
                        detected_at=clock(),
                        granularity=request.granularity,
                        bucket_time=exc.bucket,
                        detail=f"Job {job_id}: {message}",
                    )
            except Exception as audit_error:
                logger.error(
                    "Conflict note failed job_id=%s error=%s",
                    job_id,
                    redact_secrets(str(audit_error)),
                )
        if plan.should_fetch:
            _stamp(factory, request, plan, clock())
        logger.error(
            "sync failed job_id=%s product=%s granularity=%s error=%s",
            job_id,
            request.product_id,
            request.granularity,
            message,
        )
        return SyncOutcome(
            job_id=job_id,
            product_id=request.product_id,
            granularity=request.granularity,
            status="failed",
            requested_start=plan.start,
            requested_end=plan.end,
            received=received,
            inserted=0,
            skipped=0,
            empty=0,
            request_count=0 if download is None else download.request_count,
            covered_until=covered,
            error=message,
        )

    logger.info(
        "sync done job_id=%s product=%s granularity=%s received=%s inserted=%s "
        "skipped=%s empty=%s missing=%s covered_until=%s",
        job_id,
        request.product_id,
        request.granularity,
        0 if download is None else len(download.candles),
        inserted,
        skipped,
        empty,
        missing,
        _iso(covered_now) if covered_now is not None else "none",
    )
    return SyncOutcome(
        job_id=job_id,
        product_id=request.product_id,
        granularity=request.granularity,
        status="succeeded",
        requested_start=plan.start,
        requested_end=plan.end,
        received=0 if download is None else len(download.candles),
        inserted=inserted,
        skipped=skipped,
        empty=empty,
        missing=missing,
        request_count=requests_made,
        covered_until=covered_now,
        error=None,
    )


def _due_buckets(
    session: Session,
    request: SyncRequest,
    now: datetime,
    end: datetime,
) -> list[datetime]:
    if not 0 <= request.gap_retry_seconds <= 2**31 - 1:
        raise HistoricalRangeError("gap_retry_seconds must be between 0 and 2147483647.")
    if not 0 <= request.lookback_minutes <= MAX_LOOKBACK_MINUTES:
        raise HistoricalRangeError(f"lookback must be from 0 to {MAX_LOOKBACK_MINUTES} minutes.")
    window_start = end - timedelta(minutes=max(request.lookback_minutes, 1))
    return list_due_candle_gaps(
        session,
        request.product_id,
        request.granularity,
        detected_before=now - timedelta(seconds=request.gap_retry_seconds),
        bucket_start=window_start,
        bucket_end=end,
        limit=MAX_GAP_RETRIES,
    )


def _plan_within_budget(
    request: SyncRequest,
    now: datetime,
    covered: datetime | None,
    extra: Sequence[datetime],
) -> SyncPlan:
    forward = plan_sync(
        now=now,
        granularity=request.granularity,
        covered_until=covered,
        since=request.since,
        lookback_minutes=request.lookback_minutes,
        overlap_buckets=request.overlap_buckets,
    )
    if not extra:
        _require_page_budget(forward, request)
        return forward
    widened = plan_sync(
        now=now,
        granularity=request.granularity,
        covered_until=covered,
        since=request.since,
        lookback_minutes=request.lookback_minutes,
        overlap_buckets=request.overlap_buckets,
        extra_buckets=extra,
    )
    if _page_count(widened.start, widened.end, request.granularity) > request.max_requests:
        logger.warning(
            "sync skip gap retry product=%s granularity=%s reason=request_budget",
            request.product_id,
            request.granularity,
        )
        _require_page_budget(forward, request)
        return forward
    return widened


def _require_page_budget(plan: SyncPlan, request: SyncRequest) -> None:
    if not plan.should_fetch:
        return
    pages = _page_count(plan.start, plan.end, request.granularity)
    if pages > request.max_requests:
        raise HistoricalRangeError(
            f"The range needs {pages} Coinbase requests and the cap is "
            f"{request.max_requests}. Narrow the range or raise max_requests."
        )


def _page_count(start: datetime, end: datetime, granularity: int) -> int:
    page = timedelta(seconds=granularity * PAGE_CANDLE_BUDGET)
    count = 0
    cursor = start
    while cursor < end:
        count += 1
        cursor += page
    return count


class _ValueConflict(CandleConflictError):
    def __init__(self, bucket: datetime, message: str):
        super().__init__(message)
        self.bucket = bucket


def _apply(
    session: Session, download: HistoricalCandles, now: datetime
) -> tuple[int, int, int, int]:
    safe: list[Candle] = []
    provenance_skips = 0
    conflicts: list[tuple[Candle, str]] = []
    for candle in download.candles:
        stored = find_candle_row(
            session,
            candle.product_id,
            candle.granularity,
            candle.timestamp,
        )
        if stored is None:
            safe.append(candle)
            continue
        if _ohlcv_equal(stored, candle):
            if stored.provenance == candle.provenance:
                safe.append(candle)
            else:
                provenance_skips += 1
                conflicts.append((candle, stored.provenance))
            continue
        raise _ValueConflict(
            candle.timestamp,
            "Existing candles differ for "
            f"{candle.product_id} at {candle.timestamp.strftime('%Y-%m-%dT%H:%M:%SZ')}. "
            "Stored rows were not overwritten.",
        )
    counts = insert_candles(session, safe)
    for candle, stored_provenance in conflicts:
        upsert_quality_gap(
            session,
            candle.product_id,
            kind="candle",
            status=CONFLICT,
            conflict_kind="provenance",
            detected_at=now,
            granularity=candle.granularity,
            bucket_time=candle.timestamp,
            detail=(
                f"Incoming {candle.provenance} matches OHLCV but stored provenance "
                f"is {stored_provenance}. The stored row was kept."
            ),
        )
    missing = empty = 0
    for bucket in download.missing_timestamps:
        stored = find_candle_row(session, download.product_id, download.granularity, bucket)
        if stored is not None:
            touch_candle_gaps(
                session,
                download.product_id,
                download.granularity,
                bucket,
                bucket + timedelta(seconds=download.granularity),
                now,
            )
            continue
        note = upsert_quality_gap(
            session,
            download.product_id,
            kind="candle",
            status=UNRESOLVED,
            attempted_at=now,
            detected_at=now,
            granularity=download.granularity,
            bucket_time=bucket,
            detail="Coinbase omitted this closed bucket. No candle was invented.",
        )
        if note.status == EMPTY:
            empty += 1
        else:
            missing += 1
    for candle in download.candles:
        if any(candle is skipped for skipped, _provenance in conflicts):
            continue
        resolve_candle_note(
            session,
            candle.product_id,
            candle.granularity,
            candle.timestamp,
            resolved_at=now,
            detail="Incremental sync stored or matched this bucket.",
        )
    return counts.inserted, counts.already_stored + provenance_skips, missing, empty


def _ohlcv_equal(stored: CandleRow, candle: Candle) -> bool:
    return (
        stored.open == candle.open
        and stored.high == candle.high
        and stored.low == candle.low
        and stored.close == candle.close
        and stored.volume == candle.volume
    )


def _call_with_retries[T](
    action: Callable[[], T],
    *,
    max_retries: int,
    sleep: Callable[[float], None],
) -> T:
    attempt = 0
    while True:
        try:
            return action()
        except Exception as exc:
            if not is_transient(exc) or attempt >= max_retries:
                raise
            delay = min(8.0, 0.5 * (2 ** min(attempt, 4)))
            if isinstance(exc, CoinbaseStatusError) and exc.retry_after is not None:
                delay = max(delay, exc.retry_after)
            logger.warning(
                "sync retry attempt=%s delay_seconds=%s error=%s",
                attempt + 1,
                delay,
                redact_secrets(str(exc)),
            )
            sleep(delay)
            attempt += 1


def _mark_failed(
    factory: sessionmaker[Session],
    job_id: int,
    message: str,
    received: int,
) -> None:
    try:
        with factory() as session:
            with session.begin():
                job = session.get(IngestionJob, job_id, with_for_update=True)
                if job is not None and job.status == "running":
                    fail_ingestion_job(session, job_id, message, received=received)
    except Exception as exc:
        logger.error(
            "sync could not record failure job_id=%s error=%s",
            job_id,
            redact_secrets(f"{type(exc).__name__}: {exc}"),
        )


def _stamp(
    factory: sessionmaker[Session],
    request: SyncRequest,
    plan: SyncPlan,
    attempted_at: datetime,
) -> None:
    try:
        with factory() as session:
            with session.begin():
                touch_candle_gaps(
                    session,
                    request.product_id,
                    request.granularity,
                    plan.start,
                    plan.end,
                    attempted_at,
                )
    except Exception as exc:
        logger.error(
            "sync could not stamp gap retry product=%s error=%s",
            request.product_id,
            redact_secrets(str(exc)),
        )


def _failed_without_job(request: SyncRequest, exc: Exception) -> SyncOutcome:
    message = redact_secrets(str(exc))
    logger.error(
        "sync refused product=%s granularity=%s error=%s",
        request.product_id,
        request.granularity,
        message,
    )
    return SyncOutcome(
        job_id=None,
        product_id=request.product_id,
        granularity=request.granularity,
        status="failed",
        requested_start=None,
        requested_end=None,
        received=0,
        inserted=0,
        skipped=0,
        empty=0,
        request_count=0,
        covered_until=None,
        error=message,
    )


def _iso(value: datetime) -> str:
    return value.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")

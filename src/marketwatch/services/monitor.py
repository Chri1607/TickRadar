"""Read sync health from PostgreSQL.

Operational health is the latest incremental job status. Data completeness is the
unresolved quality notes. A successful job does not mean every historical
bucket has a candle. Freshness is how far ``covered_until`` lags UTC now.
The latest stored candle is reported separately and is not coverage.

Scheduler status while a run is in progress is the ``running`` job row.
This module does not attach to another process.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from marketwatch.database.models import CandleRow, IngestionJob, Market, QualityGap, SyncCheckpoint
from marketwatch.database.repository import list_checkpoints, list_recent_jobs
from marketwatch.ingestion.candles import SUPPORTED_GRANULARITIES, SUPPORTED_PRODUCTS
from marketwatch.services.policy import redact_secrets

_OPEN_NOTE = ("unresolved", "confirmed", "suspected", "partial")


def build_report(
    session: Session,
    *,
    now: datetime,
    job_limit: int = 20,
    products: Sequence[str] = (),
    granularities: Sequence[int] = (),
) -> dict[str, object]:
    """Return a JSON-ready report. The session is not committed."""
    if not 1 <= job_limit <= 1000:
        raise ValueError("Job limit must be between 1 and 1000.")
    if products or granularities:
        products = products or sorted(SUPPORTED_PRODUCTS)
        granularities = granularities or sorted(SUPPORTED_GRANULARITIES)
    moment = now.astimezone(UTC)
    series = [_series(session, row, moment) for row in list_checkpoints(session)]
    known = {(item["product_id"], item["granularity_seconds"]) for item in series}
    missing = [
        {"product_id": product, "granularity_seconds": granularity}
        for product in products
        for granularity in granularities
        if (product, granularity) not in known
    ]
    jobs = [_job(session, job) for job in list_recent_jobs(session, job_limit)]
    failures = [job for job in jobs if job["status"] == "failed"]
    candle_gaps = _gap_count(session, "candle")
    trade_gaps = _gap_count(session, "trade_id")
    running = int(
        session.scalar(
            select(func.count()).select_from(IngestionJob).where(IngestionJob.status == "running")
        )
        or 0
    )
    latest = (
        select(func.max(IngestionJob.id))
        .where(IngestionJob.job_type == "incremental")
        .group_by(IngestionJob.market_id, IngestionJob.granularity_seconds)
    )
    unhealthy = session.scalar(
        select(IngestionJob.id)
        .where(IngestionJob.id.in_(latest), IngestionJob.status != "succeeded")
        .limit(1)
    )
    healthy = (
        unhealthy is None and bool(series) and all(item["operationally_healthy"] for item in series)
    )
    conflicts = dict(
        session.execute(
            select(QualityGap.conflict_kind, func.count())
            .where(QualityGap.kind == "candle", QualityGap.status == "conflict")
            .group_by(QualityGap.conflict_kind)
        ).all()
    )
    provenance = conflicts.get("provenance", 0)
    values = conflicts.get("ohlcv", 0)
    unknown = sum(conflicts.values()) - provenance - values
    complete = bool(series) and not (candle_gaps or trade_gaps or values or unknown)
    return {
        "generated_at": _iso(moment),
        "operational_health": "ok" if healthy else "attention",
        "processed_coverage_complete": complete,
        "requested_series_covered": not missing if products else None,
        "data_complete": complete and not missing,
        "provenance_conflicts": provenance,
        "ohlcv_conflicts": values,
        "unclassified_conflicts": unknown,
        "missing_checkpoints": missing,
        "unresolved_candle_gaps": candle_gaps,
        "unresolved_trade_gaps": trade_gaps,
        "running_jobs": running,
        "series": series,
        "recent_jobs": jobs,
        "recent_failures": failures,
        "coverage_note": (
            "Health, quality and job history are global. Filters check requested checkpoints only. "
            "A checkpoint is the exclusive end of a processed interval. "
            "It is not a promise that every bucket has a candle. "
            "Empty and unresolved buckets stay in quality notes."
        ),
    }


def format_report(report: dict[str, object]) -> str:
    """Return the readable status used by ``marketwatch-status``."""
    coverage = report["requested_series_covered"]
    lines = [
        f"MarketWatch status {report['generated_at']}",
        f"Operational health: {report['operational_health']}",
        f"Data complete: {report['data_complete']}",
        f"Unresolved candle gaps: {report['unresolved_candle_gaps']}",
        f"Unresolved trade gaps: {report['unresolved_trade_gaps']}",
        f"Processed coverage complete: {report['processed_coverage_complete']}",
        f"Requested series covered: {coverage if coverage is not None else 'unspecified'}",
        f"Provenance-only conflicts: {report['provenance_conflicts']}",
        f"OHLCV conflicts: {report['ohlcv_conflicts']}",
        f"Unclassified conflicts: {report['unclassified_conflicts']}",
        f"Running jobs: {report['running_jobs']}",
        str(report["coverage_note"]),
        "",
    ]
    missing = report.get("missing_checkpoints")
    if isinstance(missing, list) and missing:
        listed = ", ".join(
            f"{item['product_id']} {item['granularity_seconds']}s"
            for item in missing
            if isinstance(item, dict)
        )
        lines.append(f"Missing checkpoints: {listed}. Coverage has not been established.")
    series = report["series"]
    if not isinstance(series, list) or not series:
        lines.append("Checkpoints: none. Coverage has not been established.")
    else:
        for item in series:
            lines.extend(_format_series(item))
    lines.append("Recent jobs:")
    jobs = report["recent_jobs"]
    if not isinstance(jobs, list) or not jobs:
        lines.append("  none")
    else:
        for job in jobs:
            lines.append(_format_job(job))
    lines.append("Recent failures:")
    failures = report["recent_failures"]
    if not isinstance(failures, list) or not failures:
        lines.append("  none")
    else:
        for job in failures:
            lines.append(_format_job(job))
    return "\n".join(lines)


def _series(session: Session, row: SyncCheckpoint, now: datetime) -> dict[str, object]:
    product = session.get(Market, row.market_id)
    product_id = product.product_id if product is not None else str(row.market_id)
    covered = row.covered_until.astimezone(UTC)
    age = (now - covered).total_seconds()
    fresh_limit = timedelta(seconds=row.granularity_seconds * 2)
    latest_candle = session.scalar(
        select(func.max(CandleRow.bucket_time)).where(
            CandleRow.market_id == row.market_id,
            CandleRow.granularity_seconds == row.granularity_seconds,
        )
    )
    job = session.scalar(
        select(IngestionJob)
        .where(
            IngestionJob.job_type == "incremental",
            IngestionJob.market_id == row.market_id,
            IngestionJob.granularity_seconds == row.granularity_seconds,
        )
        .order_by(IngestionJob.id.desc())
        .limit(1)
    )
    last = _job(session, job) if job is not None else None
    return {
        "product_id": product_id,
        "granularity_seconds": row.granularity_seconds,
        "checkpoint": _iso(covered),
        "checkpoint_age_seconds": age,
        "data_fresh": age <= fresh_limit.total_seconds(),
        "latest_candle": _iso(latest_candle.astimezone(UTC)) if latest_candle else None,
        "latest_candle_note": "Latest stored candle is not coverage.",
        "last_job": last,
        "operationally_healthy": last is not None and last["status"] == "succeeded",
    }


def _job(session: Session, job: IngestionJob) -> dict[str, object]:
    product = session.get(Market, job.market_id)
    duration = None
    if job.completed_at is not None:
        duration = (job.completed_at - job.started_at).total_seconds()
    return {
        "id": job.id,
        "job_type": job.job_type,
        "product_id": product.product_id if product is not None else str(job.market_id),
        "granularity_seconds": job.granularity_seconds,
        "status": job.status,
        "requested_start": _iso(job.requested_start),
        "requested_end": _iso(job.requested_end),
        "started_at": _iso(job.started_at),
        "completed_at": _iso(job.completed_at) if job.completed_at else None,
        "duration_seconds": duration,
        "received": job.received_count,
        "persisted": job.persisted_count,
        "skipped": job.skipped_count,
        "missing": job.missing_count,
        "error": redact_secrets(job.error_detail) if job.error_detail else None,
    }


def _gap_count(session: Session, kind: str) -> int:
    value = session.scalar(
        select(func.count())
        .select_from(QualityGap)
        .where(QualityGap.kind == kind, QualityGap.status.in_(_OPEN_NOTE))
    )
    return int(value or 0)


def _format_series(item: object) -> list[str]:
    if not isinstance(item, dict):
        return []
    fresh = "fresh" if item["data_fresh"] else "stale"
    last = item["last_job"]
    last_text = (
        "no job"
        if not isinstance(last, dict)
        else (
            f"job {last['id']} {last['status']} "
            f"received {last['received']} persisted {last['persisted']} "
            f"skipped {last['skipped']} missing {last['missing']}"
        )
    )
    return [
        f"{item['product_id']} {item['granularity_seconds']}s",
        f"  checkpoint: {item['checkpoint']} age {item['checkpoint_age_seconds']:.0f}s {fresh}",
        f"  latest candle: {item['latest_candle']} ({item['latest_candle_note']})",
        f"  last incremental job: {last_text}",
    ]


def _format_job(job: object) -> str:
    if not isinstance(job, dict):
        return "  unknown"
    error = f" error={job['error']}" if job.get("error") else ""
    duration = job["duration_seconds"]
    duration_text = "running" if duration is None else f"{duration:.3f}s"
    return (
        f"  {job['id']} {job['job_type']} {job['product_id']} {job['granularity_seconds']}s "
        f"{job['status']} {duration_text} received {job['received']} "
        f"persisted {job['persisted']} skipped {job['skipped']} missing {job['missing']}{error}"
    )


def _iso(value: datetime) -> str:
    return value.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")

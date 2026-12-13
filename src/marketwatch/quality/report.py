"""Quality counters for one bounded recovery run.

``received`` counts valid trade frames, including duplicates.
``accepted`` counts live frames the deduplicator accepted.
``applied`` counts those live frames that were folded into a candle.
``late`` counts live frames rejected because the bucket was already closed.
``recovered_trades`` counts recovered prints that were actually applied.
``closed_recovered`` counts recovered prints that were not applied
because the bucket was already closed. They do not change provenance.
``duplicates`` counts an identical ``(product_id, trade_id)`` seen again.
``trade_conflicts`` counts the same identity with a different payload.
``candle_conflicts`` counts REST candles that disagreed with a kept row.
``conflicts`` is the sum of those two.
``trade_id_gaps`` counts confirmed or unresolved id ranges, not
sequence jumps, not suspected ranges, and not the number of missing ids.
``resolved_trade_gaps`` counts ranges whose ids were all accounted for.
A repaired candle does not increment it.
``suspected_gaps`` counts ranges a later heartbeat or reconnect has not
confirmed. ``missing_intervals`` counts buckets that are partial,
interrupted, incomplete, or missing. ``empty_intervals`` counts covered
minutes with no trades. An empty minute is not a gap.
``repaired_intervals`` counts buckets replaced by a REST candle.
``recovered_intervals`` counts buckets rebuilt from proven prints.
``unresolved_intervals`` counts unresolved candle decisions plus
trade-id ranges that stayed unresolved. One range can appear in both
``trade_id_gaps`` and ``unresolved_intervals``.
``final`` is an uninterrupted observation window. It does not mean the
exchange delivered every print. A suspected, confirmed, or unresolved
trade-id hole keeps that bucket from being classified complete.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field

from marketwatch.quality.gaps import (
    CONFIRMED,
    EMPTY,
    RESOLVED,
    SUSPECTED,
    UNRESOLVED,
    IntervalRecord,
    TradeGap,
)
from marketwatch.quality.reconcile import Decision


@dataclass
class QualityReport:
    """Counters and the rows a person can inspect after one run."""

    products: tuple[str, ...]
    granularities: tuple[int, ...]
    received: int = 0
    accepted: int = 0
    applied: int = 0
    rejected: int = 0
    duplicates: int = 0
    conflicts: int = 0
    trade_conflicts: int = 0
    candle_conflicts: int = 0
    late: int = 0
    recovered_trades: int = 0
    closed_recovered: int = 0
    trade_id_gaps: int = 0
    suspected_gaps: int = 0
    resolved_trade_gaps: int = 0
    missing_intervals: int = 0
    empty_intervals: int = 0
    recovery_attempts: int = 0
    recovered_intervals: int = 0
    repaired_intervals: int = 0
    unresolved_intervals: int = 0
    final: int = 0
    partial: int = 0
    provenance: dict[str, int] = field(default_factory=dict)
    gaps: list[TradeGap] = field(default_factory=list)
    intervals: list[IntervalRecord] = field(default_factory=list)
    decisions: list[Decision] = field(default_factory=list)
    recovery_errors: list[str] = field(default_factory=list)
    persist_error: str | None = None
    shutdown: str = "running"

    def to_dict(self) -> dict[str, object]:
        """Return a JSON-ready summary. Payloads of individual trades are omitted."""
        return {
            "products": list(self.products),
            "granularities": list(self.granularities),
            "received": self.received,
            "accepted": self.accepted,
            "applied": self.applied,
            "rejected": self.rejected,
            "duplicates": self.duplicates,
            "conflicts": self.conflicts,
            "trade_conflicts": self.trade_conflicts,
            "candle_conflicts": self.candle_conflicts,
            "late": self.late,
            "recovered_trades": self.recovered_trades,
            "closed_recovered": self.closed_recovered,
            "trade_id_gaps": self.trade_id_gaps,
            "suspected_gaps": self.suspected_gaps,
            "resolved_trade_gaps": self.resolved_trade_gaps,
            "missing_intervals": self.missing_intervals,
            "empty_intervals": self.empty_intervals,
            "recovery_attempts": self.recovery_attempts,
            "recovered_intervals": self.recovered_intervals,
            "repaired_intervals": self.repaired_intervals,
            "unresolved_intervals": self.unresolved_intervals,
            "final": self.final,
            "partial": self.partial,
            "provenance": dict(self.provenance),
            "shutdown": self.shutdown,
            "recovery_errors": list(self.recovery_errors),
            "persist_error": self.persist_error,
            "decisions": [
                {
                    "action": decision.action,
                    "reason": decision.reason,
                    "product_id": decision.record.product_id,
                    "granularity": decision.record.granularity,
                    "bucket": decision.record.bucket.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "kind": decision.record.kind,
                    "provenance": None if decision.candle is None else decision.candle.provenance,
                    "volume": None if decision.candle is None else str(decision.candle.volume),
                }
                for decision in self.decisions
            ],
            "gaps": [
                {
                    "product_id": gap.product_id,
                    "start_id": gap.start_id,
                    "end_id": gap.end_id,
                    "origin_start_id": gap.origin_start_id,
                    "origin_end_id": gap.origin_end_id,
                    "status": gap.status,
                    "detail": gap.detail,
                }
                for gap in self.gaps
            ],
            "intervals": [
                {
                    "product_id": item.product_id,
                    "granularity": item.granularity,
                    "bucket": item.bucket.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "kind": item.kind,
                    "detail": item.detail,
                }
                for item in self.intervals
            ],
        }


def summarize(
    *,
    products: tuple[str, ...],
    granularities: tuple[int, ...],
    received: int,
    accepted: int,
    applied: int,
    rejected: int,
    duplicates: int,
    trade_conflicts: int,
    late: int,
    recovered_trades: int,
    closed_recovered: int,
    gaps: list[TradeGap],
    intervals: list[IntervalRecord],
    decisions: list[Decision],
    recovery_attempts: int,
    recovery_errors: list[str],
    final: int,
    partial: int,
    shutdown: str,
) -> QualityReport:
    """Build the report and derive the interval counters from the decisions."""
    provenance: dict[str, int] = {}
    rebuilt = 0
    repaired = 0
    unresolved = 0
    candle_conflicts = 0
    for decision in decisions:
        if decision.action == "conflict":
            candle_conflicts += 1
        if decision.candle is not None and decision.action in {"store", "conflict"}:
            provenance[decision.candle.provenance] = (
                provenance.get(decision.candle.provenance, 0) + 1
            )
        if decision.candle is not None and decision.candle.provenance == "recovered":
            if decision.action == "store":
                rebuilt += 1
        if decision.action == "store" and decision.reason.startswith("REST candle replaces"):
            repaired += 1
        if decision.action == "unresolved":
            unresolved += 1
    missing = sum(
        1 for item in intervals if item.kind in {"partial", "incomplete", "interrupted", "missing"}
    )
    return QualityReport(
        products=products,
        granularities=granularities,
        received=received,
        accepted=accepted,
        applied=applied,
        rejected=rejected,
        duplicates=duplicates,
        conflicts=trade_conflicts + candle_conflicts,
        trade_conflicts=trade_conflicts,
        candle_conflicts=candle_conflicts,
        late=late,
        recovered_trades=recovered_trades,
        closed_recovered=closed_recovered,
        trade_id_gaps=sum(1 for gap in gaps if gap.status in {CONFIRMED, UNRESOLVED}),
        suspected_gaps=sum(1 for gap in gaps if gap.status == SUSPECTED),
        resolved_trade_gaps=sum(1 for gap in gaps if gap.status == RESOLVED),
        missing_intervals=missing,
        empty_intervals=sum(1 for item in intervals if item.kind == EMPTY),
        recovery_attempts=recovery_attempts,
        recovered_intervals=rebuilt,
        repaired_intervals=repaired,
        unresolved_intervals=unresolved + sum(1 for gap in gaps if gap.status == UNRESOLVED),
        final=final,
        partial=partial,
        provenance=provenance,
        gaps=list(gaps),
        intervals=list(intervals),
        decisions=list(decisions),
        recovery_errors=list(recovery_errors),
        shutdown=shutdown,
    )


def format_report(report: QualityReport) -> str:
    """Return the CLI summary. Metric names match :class:`QualityReport`."""
    lines = [
        f"Products: {', '.join(report.products)}",
        f"Granularities: {', '.join(str(value) for value in report.granularities)}",
        f"Received: {report.received}",
        f"Accepted: {report.accepted}",
        f"Applied: {report.applied}",
        f"Rejected: {report.rejected}",
        f"Duplicates: {report.duplicates}",
        f"Trade conflicts: {report.trade_conflicts}",
        f"Candle conflicts: {report.candle_conflicts}",
        f"Late trades: {report.late}",
        f"Recovered trades: {report.recovered_trades}",
        f"Closed recovered: {report.closed_recovered}",
        f"Trade-id gaps: {report.trade_id_gaps}",
        f"Suspected gaps: {report.suspected_gaps}",
        f"Resolved trade-id gaps: {report.resolved_trade_gaps}",
        f"Missing intervals: {report.missing_intervals}",
        f"Empty intervals: {report.empty_intervals}",
        f"Recovery attempts: {report.recovery_attempts}",
        f"Recovered intervals: {report.recovered_intervals}",
        f"Repaired intervals: {report.repaired_intervals}",
        f"Unresolved intervals: {report.unresolved_intervals}",
        f"Final candles: {report.final}",
        f"Partial candles: {report.partial}",
        f"Provenance: {json.dumps(report.provenance, sort_keys=True)}",
        f"Shutdown: {report.shutdown}",
    ]
    if report.recovery_errors:
        lines.append("Recovery errors: " + " | ".join(report.recovery_errors))
    if report.persist_error:
        lines.append(f"Persist error: {report.persist_error}")
    return "\n".join(lines)


def dump_report(report: QualityReport) -> str:
    """Return the structured JSON report."""
    return json.dumps(report.to_dict(), indent=2, sort_keys=True)

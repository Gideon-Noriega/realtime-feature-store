"""Feature freshness monitoring and SLA enforcement.

Tracks when features were last updated and alerts when they exceed
defined staleness thresholds.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum
from typing import Any, Callable

import structlog

logger = structlog.get_logger()


class FreshnessStatus(Enum):
    """Status of feature freshness."""

    FRESH = "fresh"
    WARNING = "warning"
    STALE = "stale"
    UNKNOWN = "unknown"


@dataclass
class FreshnessSLA:
    """Service level agreement for feature freshness."""

    feature_view: str
    max_age_seconds: int = 3600  # 1 hour default
    warning_threshold_seconds: int = 1800  # 30 min default
    check_interval_seconds: int = 60


@dataclass
class FreshnessReport:
    """Report on feature freshness status."""

    feature_view: str
    entity_key: str
    last_updated: float  # unix timestamp
    age_seconds: float
    status: FreshnessStatus
    sla_max_age: int
    checked_at: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize report to dictionary."""
        return {
            "feature_view": self.feature_view,
            "entity_key": self.entity_key,
            "last_updated": self.last_updated,
            "age_seconds": round(self.age_seconds, 1),
            "status": self.status.value,
            "sla_max_age": self.sla_max_age,
            "checked_at": self.checked_at,
        }


AlertCallback = Callable[[FreshnessReport], None]


class FreshnessMonitor:
    """Monitors feature freshness and enforces SLA constraints.

    Tracks the last update time for features and generates alerts
    when features become stale according to defined SLAs.
    """

    def __init__(self) -> None:
        self._slas: dict[str, FreshnessSLA] = {}
        self._last_updated: dict[str, float] = {}  # key -> timestamp
        self._alert_callbacks: list[AlertCallback] = []
        self._violation_history: list[FreshnessReport] = []

    def register_sla(self, sla: FreshnessSLA) -> None:
        """Register a freshness SLA for a feature view.

        Args:
            sla: Freshness SLA definition.
        """
        self._slas[sla.feature_view] = sla
        logger.info(
            "registered_freshness_sla",
            feature_view=sla.feature_view,
            max_age_s=sla.max_age_seconds,
        )

    def register_alert_callback(self, callback: AlertCallback) -> None:
        """Register a callback for freshness alerts."""
        self._alert_callbacks.append(callback)

    def record_update(self, feature_view: str, entity_key: str) -> None:
        """Record that features were updated for an entity.

        Args:
            feature_view: Name of the feature view.
            entity_key: Entity that was updated.
        """
        key = f"{feature_view}:{entity_key}"
        self._last_updated[key] = time.time()

    def record_update_batch(self, feature_view: str, entity_keys: list[str]) -> None:
        """Record updates for multiple entities."""
        now = time.time()
        for entity_key in entity_keys:
            key = f"{feature_view}:{entity_key}"
            self._last_updated[key] = now

    def check_freshness(
        self, feature_view: str, entity_key: str
    ) -> FreshnessReport:
        """Check the freshness status of features for an entity.

        Args:
            feature_view: Name of the feature view.
            entity_key: Entity to check.

        Returns:
            FreshnessReport with current status.
        """
        key = f"{feature_view}:{entity_key}"
        sla = self._slas.get(feature_view)
        now = time.time()
        checked_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

        last_update = self._last_updated.get(key)

        if last_update is None:
            report = FreshnessReport(
                feature_view=feature_view,
                entity_key=entity_key,
                last_updated=0.0,
                age_seconds=float("inf"),
                status=FreshnessStatus.UNKNOWN,
                sla_max_age=sla.max_age_seconds if sla else 0,
                checked_at=checked_at,
            )
        else:
            age = now - last_update
            status = self._compute_status(age, sla)
            report = FreshnessReport(
                feature_view=feature_view,
                entity_key=entity_key,
                last_updated=last_update,
                age_seconds=age,
                status=status,
                sla_max_age=sla.max_age_seconds if sla else 0,
                checked_at=checked_at,
            )

        # Trigger alerts for violations
        if report.status in (FreshnessStatus.STALE, FreshnessStatus.UNKNOWN):
            self._violation_history.append(report)
            self._fire_alerts(report)

        return report

    def check_all(self, feature_view: str) -> list[FreshnessReport]:
        """Check freshness for all tracked entities in a feature view.

        Args:
            feature_view: Name of the feature view.

        Returns:
            List of freshness reports.
        """
        prefix = f"{feature_view}:"
        reports: list[FreshnessReport] = []

        for key in self._last_updated:
            if key.startswith(prefix):
                entity_key = key[len(prefix):]
                report = self.check_freshness(feature_view, entity_key)
                reports.append(report)

        return reports

    def get_summary(self, feature_view: str) -> dict[str, Any]:
        """Get a summary of freshness status for a feature view.

        Returns:
            Dictionary with counts per status.
        """
        reports = self.check_all(feature_view)
        summary: dict[str, int] = {s.value: 0 for s in FreshnessStatus}

        for report in reports:
            summary[report.status.value] += 1

        return {
            "feature_view": feature_view,
            "total_entities": len(reports),
            "status_counts": summary,
            "sla": self._slas.get(feature_view, FreshnessSLA(feature_view=feature_view)).__dict__,
        }

    def get_violations(
        self, feature_view: str | None = None, limit: int = 100
    ) -> list[dict[str, Any]]:
        """Get recent freshness violations.

        Args:
            feature_view: Optional filter by feature view.
            limit: Maximum number of violations to return.

        Returns:
            List of violation reports.
        """
        violations = self._violation_history
        if feature_view:
            violations = [v for v in violations if v.feature_view == feature_view]
        return [v.to_dict() for v in violations[-limit:]]

    def _compute_status(
        self, age_seconds: float, sla: FreshnessSLA | None
    ) -> FreshnessStatus:
        """Determine freshness status based on age and SLA."""
        if sla is None:
            return FreshnessStatus.FRESH

        if age_seconds > sla.max_age_seconds:
            return FreshnessStatus.STALE
        elif age_seconds > sla.warning_threshold_seconds:
            return FreshnessStatus.WARNING
        else:
            return FreshnessStatus.FRESH

    def _fire_alerts(self, report: FreshnessReport) -> None:
        """Fire alert callbacks for a violation."""
        for callback in self._alert_callbacks:
            try:
                callback(report)
            except Exception as e:
                logger.error("alert_callback_failed", error=str(e))

"""Quality reporting for the feature store.

Aggregates results from expectations, profiling, freshness monitoring,
and anomaly detection into unified quality reports.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

import structlog

logger = structlog.get_logger()


class QualityStatus(Enum):
    """Overall quality status."""

    HEALTHY = "healthy"
    DEGRADED = "degraded"
    CRITICAL = "critical"
    UNKNOWN = "unknown"


@dataclass
class QualityMetrics:
    """Quality metrics for a single feature view."""

    feature_view: str
    completeness: float = 1.0  # fraction of non-null values
    validity: float = 1.0  # fraction passing schema validation
    freshness_score: float = 1.0  # fraction within SLA
    anomaly_rate: float = 0.0  # fraction flagged as anomalous
    drift_score: float = 0.0  # maximum drift statistic
    expectation_pass_rate: float = 1.0  # fraction of expectations passing

    @property
    def overall_score(self) -> float:
        """Compute weighted overall quality score (0-1)."""
        weights = {
            "completeness": 0.2,
            "validity": 0.25,
            "freshness": 0.2,
            "anomaly": 0.15,
            "drift": 0.1,
            "expectations": 0.1,
        }
        score = (
            weights["completeness"] * self.completeness
            + weights["validity"] * self.validity
            + weights["freshness"] * self.freshness_score
            + weights["anomaly"] * (1.0 - self.anomaly_rate)
            + weights["drift"] * (1.0 - min(self.drift_score, 1.0))
            + weights["expectations"] * self.expectation_pass_rate
        )
        return round(score, 4)

    @property
    def status(self) -> QualityStatus:
        """Determine quality status from overall score."""
        score = self.overall_score
        if score >= 0.9:
            return QualityStatus.HEALTHY
        elif score >= 0.7:
            return QualityStatus.DEGRADED
        else:
            return QualityStatus.CRITICAL

    def to_dict(self) -> dict[str, Any]:
        """Serialize metrics."""
        return {
            "feature_view": self.feature_view,
            "overall_score": self.overall_score,
            "status": self.status.value,
            "completeness": round(self.completeness, 4),
            "validity": round(self.validity, 4),
            "freshness_score": round(self.freshness_score, 4),
            "anomaly_rate": round(self.anomaly_rate, 4),
            "drift_score": round(self.drift_score, 4),
            "expectation_pass_rate": round(self.expectation_pass_rate, 4),
        }


@dataclass
class QualityReport:
    """Complete quality report for the feature store."""

    generated_at: str = ""
    feature_views: dict[str, QualityMetrics] = field(default_factory=dict)
    alerts: list[dict[str, Any]] = field(default_factory=list)
    recommendations: list[str] = field(default_factory=list)

    def __post_init__(self) -> None:
        if not self.generated_at:
            self.generated_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

    @property
    def overall_status(self) -> QualityStatus:
        """Get the worst status across all feature views."""
        if not self.feature_views:
            return QualityStatus.UNKNOWN

        statuses = [m.status for m in self.feature_views.values()]
        if QualityStatus.CRITICAL in statuses:
            return QualityStatus.CRITICAL
        elif QualityStatus.DEGRADED in statuses:
            return QualityStatus.DEGRADED
        return QualityStatus.HEALTHY

    def add_feature_view_metrics(self, metrics: QualityMetrics) -> None:
        """Add metrics for a feature view."""
        self.feature_views[metrics.feature_view] = metrics

        # Generate alerts
        if metrics.status == QualityStatus.CRITICAL:
            self.alerts.append({
                "level": "critical",
                "feature_view": metrics.feature_view,
                "message": f"Quality score {metrics.overall_score:.2f} is below critical threshold",
            })
        elif metrics.status == QualityStatus.DEGRADED:
            self.alerts.append({
                "level": "warning",
                "feature_view": metrics.feature_view,
                "message": f"Quality score {metrics.overall_score:.2f} is degraded",
            })

        # Generate recommendations
        if metrics.completeness < 0.95:
            self.recommendations.append(
                f"{metrics.feature_view}: High null rate detected. "
                f"Check data pipeline for missing values."
            )
        if metrics.anomaly_rate > 0.05:
            self.recommendations.append(
                f"{metrics.feature_view}: Elevated anomaly rate ({metrics.anomaly_rate:.1%}). "
                f"Review recent data for quality issues."
            )
        if metrics.drift_score > 0.2:
            self.recommendations.append(
                f"{metrics.feature_view}: Significant distribution drift detected. "
                f"Consider retraining dependent models."
            )

    def to_dict(self) -> dict[str, Any]:
        """Serialize full report."""
        return {
            "generated_at": self.generated_at,
            "overall_status": self.overall_status.value,
            "feature_views": {
                name: metrics.to_dict()
                for name, metrics in self.feature_views.items()
            },
            "alerts": self.alerts,
            "recommendations": self.recommendations,
        }


class QualityReporter:
    """Generates quality reports by aggregating data from quality components."""

    def __init__(self) -> None:
        self._history: list[QualityReport] = []

    def generate_report(
        self,
        metrics_list: list[QualityMetrics],
    ) -> QualityReport:
        """Generate a quality report from collected metrics.

        Args:
            metrics_list: List of quality metrics per feature view.

        Returns:
            Complete QualityReport.
        """
        report = QualityReport()

        for metrics in metrics_list:
            report.add_feature_view_metrics(metrics)

        self._history.append(report)
        logger.info(
            "quality_report_generated",
            status=report.overall_status.value,
            feature_views=len(report.feature_views),
            alerts=len(report.alerts),
        )
        return report

    def get_history(self, limit: int = 10) -> list[dict[str, Any]]:
        """Get recent quality report history."""
        return [r.to_dict() for r in self._history[-limit:]]

    def get_trend(self, feature_view: str, limit: int = 24) -> list[dict[str, Any]]:
        """Get quality score trend for a feature view.

        Returns:
            List of {timestamp, score, status} entries.
        """
        trend: list[dict[str, Any]] = []
        for report in self._history[-limit:]:
            metrics = report.feature_views.get(feature_view)
            if metrics:
                trend.append({
                    "timestamp": report.generated_at,
                    "score": metrics.overall_score,
                    "status": metrics.status.value,
                })
        return trend

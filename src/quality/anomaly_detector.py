"""Anomaly detection for feature values.

Detects outliers and anomalous patterns in feature data using
statistical methods (IQR, Z-score, isolation).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any

import numpy as np
import structlog

logger = structlog.get_logger()


class AnomalyMethod(Enum):
    """Methods for anomaly detection."""

    ZSCORE = "zscore"
    IQR = "iqr"
    MODIFIED_ZSCORE = "modified_zscore"


@dataclass
class AnomalyResult:
    """Result of anomaly detection for a single value."""

    column: str
    value: float
    is_anomaly: bool
    score: float
    method: AnomalyMethod
    threshold: float
    details: str = ""


@dataclass
class AnomalyReport:
    """Summary report of anomaly detection for a feature view."""

    feature_view: str
    total_records: int = 0
    total_anomalies: int = 0
    anomaly_rate: float = 0.0
    anomalies_by_column: dict[str, int] = field(default_factory=dict)
    details: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Serialize report."""
        return {
            "feature_view": self.feature_view,
            "total_records": self.total_records,
            "total_anomalies": self.total_anomalies,
            "anomaly_rate": round(self.anomaly_rate, 4),
            "anomalies_by_column": self.anomalies_by_column,
            "details": self.details[:100],  # Limit detail output
        }


class AnomalyDetector:
    """Detects anomalies in feature values using statistical methods.

    Supports Z-score, IQR, and Modified Z-score methods with
    configurable thresholds.
    """

    def __init__(
        self,
        zscore_threshold: float = 3.0,
        iqr_multiplier: float = 1.5,
        modified_zscore_threshold: float = 3.5,
    ) -> None:
        self.zscore_threshold = zscore_threshold
        self.iqr_multiplier = iqr_multiplier
        self.modified_zscore_threshold = modified_zscore_threshold
        self._baselines: dict[str, dict[str, Any]] = {}

    def fit_baseline(self, column: str, values: list[float]) -> None:
        """Fit baseline statistics for a column.

        Args:
            column: Column name.
            values: Historical values to use as baseline.
        """
        arr = np.array(values, dtype=float)
        self._baselines[column] = {
            "mean": float(np.mean(arr)),
            "std": float(np.std(arr, ddof=1)),
            "median": float(np.median(arr)),
            "mad": float(np.median(np.abs(arr - np.median(arr)))),
            "q25": float(np.percentile(arr, 25)),
            "q75": float(np.percentile(arr, 75)),
            "count": len(arr),
        }
        logger.info("fitted_baseline", column=column, count=len(arr))

    def detect_zscore(self, column: str, value: float) -> AnomalyResult:
        """Detect anomaly using Z-score method.

        Args:
            column: Column name.
            value: Value to check.

        Returns:
            AnomalyResult with Z-score.
        """
        baseline = self._baselines.get(column)
        if baseline is None or baseline["std"] == 0:
            return AnomalyResult(
                column=column,
                value=value,
                is_anomaly=False,
                score=0.0,
                method=AnomalyMethod.ZSCORE,
                threshold=self.zscore_threshold,
                details="No baseline or zero std",
            )

        zscore = abs(value - baseline["mean"]) / baseline["std"]
        is_anomaly = zscore > self.zscore_threshold

        return AnomalyResult(
            column=column,
            value=value,
            is_anomaly=is_anomaly,
            score=float(zscore),
            method=AnomalyMethod.ZSCORE,
            threshold=self.zscore_threshold,
            details=f"Z-score={zscore:.3f}",
        )

    def detect_iqr(self, column: str, value: float) -> AnomalyResult:
        """Detect anomaly using Interquartile Range method.

        Args:
            column: Column name.
            value: Value to check.

        Returns:
            AnomalyResult with IQR-based score.
        """
        baseline = self._baselines.get(column)
        if baseline is None:
            return AnomalyResult(
                column=column,
                value=value,
                is_anomaly=False,
                score=0.0,
                method=AnomalyMethod.IQR,
                threshold=self.iqr_multiplier,
                details="No baseline",
            )

        q25 = baseline["q25"]
        q75 = baseline["q75"]
        iqr = q75 - q25

        if iqr == 0:
            return AnomalyResult(
                column=column,
                value=value,
                is_anomaly=False,
                score=0.0,
                method=AnomalyMethod.IQR,
                threshold=self.iqr_multiplier,
                details="IQR is zero",
            )

        lower_bound = q25 - self.iqr_multiplier * iqr
        upper_bound = q75 + self.iqr_multiplier * iqr
        is_anomaly = value < lower_bound or value > upper_bound

        # Score as distance from bounds normalized by IQR
        if value < lower_bound:
            score = (lower_bound - value) / iqr
        elif value > upper_bound:
            score = (value - upper_bound) / iqr
        else:
            score = 0.0

        return AnomalyResult(
            column=column,
            value=value,
            is_anomaly=is_anomaly,
            score=float(score),
            method=AnomalyMethod.IQR,
            threshold=self.iqr_multiplier,
            details=f"Bounds=[{lower_bound:.2f}, {upper_bound:.2f}]",
        )

    def detect_modified_zscore(self, column: str, value: float) -> AnomalyResult:
        """Detect anomaly using Modified Z-score (MAD-based).

        More robust to outliers than standard Z-score.

        Args:
            column: Column name.
            value: Value to check.

        Returns:
            AnomalyResult with modified Z-score.
        """
        baseline = self._baselines.get(column)
        if baseline is None or baseline["mad"] == 0:
            return AnomalyResult(
                column=column,
                value=value,
                is_anomaly=False,
                score=0.0,
                method=AnomalyMethod.MODIFIED_ZSCORE,
                threshold=self.modified_zscore_threshold,
                details="No baseline or zero MAD",
            )

        # Modified Z-score = 0.6745 * (x - median) / MAD
        modified_z = 0.6745 * abs(value - baseline["median"]) / baseline["mad"]
        is_anomaly = modified_z > self.modified_zscore_threshold

        return AnomalyResult(
            column=column,
            value=value,
            is_anomaly=is_anomaly,
            score=float(modified_z),
            method=AnomalyMethod.MODIFIED_ZSCORE,
            threshold=self.modified_zscore_threshold,
            details=f"Modified Z={modified_z:.3f}",
        )

    def detect(
        self,
        column: str,
        value: float,
        method: AnomalyMethod = AnomalyMethod.ZSCORE,
    ) -> AnomalyResult:
        """Detect anomaly using the specified method.

        Args:
            column: Column name.
            value: Value to check.
            method: Detection method to use.

        Returns:
            AnomalyResult.
        """
        if method == AnomalyMethod.ZSCORE:
            return self.detect_zscore(column, value)
        elif method == AnomalyMethod.IQR:
            return self.detect_iqr(column, value)
        elif method == AnomalyMethod.MODIFIED_ZSCORE:
            return self.detect_modified_zscore(column, value)
        else:
            raise ValueError(f"Unknown method: {method}")

    def detect_batch(
        self,
        records: list[dict[str, Any]],
        feature_view: str,
        columns: list[str] | None = None,
        method: AnomalyMethod = AnomalyMethod.ZSCORE,
    ) -> AnomalyReport:
        """Detect anomalies in a batch of records.

        Args:
            records: List of feature dictionaries.
            feature_view: Feature view name for reporting.
            columns: Columns to check (None = all numeric with baselines).
            method: Detection method.

        Returns:
            AnomalyReport with summary.
        """
        report = AnomalyReport(
            feature_view=feature_view,
            total_records=len(records),
        )

        check_columns = columns or list(self._baselines.keys())

        for record in records:
            for col in check_columns:
                value = record.get(col)
                if value is None or not isinstance(value, (int, float)):
                    continue

                result = self.detect(col, float(value), method)
                if result.is_anomaly:
                    report.total_anomalies += 1
                    report.anomalies_by_column[col] = (
                        report.anomalies_by_column.get(col, 0) + 1
                    )
                    report.details.append({
                        "column": col,
                        "value": value,
                        "score": result.score,
                        "method": result.method.value,
                    })

        report.anomaly_rate = (
            report.total_anomalies / (report.total_records * len(check_columns))
            if report.total_records > 0 and check_columns
            else 0.0
        )

        return report

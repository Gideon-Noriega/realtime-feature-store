"""Statistical profiling for feature data quality.

Computes distribution statistics, detects drift using KS-test and PSI,
and identifies anomalies in feature distributions.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import numpy as np
import structlog
from scipy import stats as scipy_stats

logger = structlog.get_logger()


@dataclass
class ColumnProfile:
    """Statistical profile for a single feature column."""

    name: str
    count: int = 0
    null_count: int = 0
    null_rate: float = 0.0
    mean: float = 0.0
    std: float = 0.0
    min_value: float = 0.0
    max_value: float = 0.0
    median: float = 0.0
    q25: float = 0.0
    q75: float = 0.0
    q95: float = 0.0
    q99: float = 0.0
    skewness: float = 0.0
    kurtosis: float = 0.0
    distribution_type: str = "unknown"
    unique_count: int = 0
    unique_rate: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        """Serialize profile to dictionary."""
        return {
            "name": self.name,
            "count": self.count,
            "null_count": self.null_count,
            "null_rate": round(self.null_rate, 4),
            "mean": round(self.mean, 4),
            "std": round(self.std, 4),
            "min": round(self.min_value, 4),
            "max": round(self.max_value, 4),
            "median": round(self.median, 4),
            "quantiles": {
                "q25": round(self.q25, 4),
                "q75": round(self.q75, 4),
                "q95": round(self.q95, 4),
                "q99": round(self.q99, 4),
            },
            "skewness": round(self.skewness, 4),
            "kurtosis": round(self.kurtosis, 4),
            "distribution_type": self.distribution_type,
            "unique_count": self.unique_count,
            "unique_rate": round(self.unique_rate, 4),
        }


@dataclass
class DriftResult:
    """Result of a distribution drift test."""

    column: str
    method: str  # "ks_test" or "psi"
    statistic: float = 0.0
    p_value: float = 1.0
    is_drifted: bool = False
    threshold: float = 0.05
    details: str = ""

    def to_dict(self) -> dict[str, Any]:
        """Serialize drift result."""
        return {
            "column": self.column,
            "method": self.method,
            "statistic": round(self.statistic, 6),
            "p_value": round(self.p_value, 6),
            "is_drifted": self.is_drifted,
            "threshold": self.threshold,
            "details": self.details,
        }


@dataclass
class FeatureProfile:
    """Complete profile for a feature view."""

    feature_view: str
    columns: dict[str, ColumnProfile] = field(default_factory=dict)
    record_count: int = 0
    profiled_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        """Serialize full profile."""
        return {
            "feature_view": self.feature_view,
            "record_count": self.record_count,
            "profiled_at": self.profiled_at,
            "columns": {name: col.to_dict() for name, col in self.columns.items()},
        }


class Profiler:
    """Statistical profiler for feature data.

    Computes comprehensive statistics for numeric features including
    distribution characterization and drift detection.
    """

    def __init__(self, significance_level: float = 0.05, psi_threshold: float = 0.2) -> None:
        self.significance_level = significance_level
        self.psi_threshold = psi_threshold

    def profile_column(self, values: list[Any], name: str) -> ColumnProfile:
        """Profile a single column of values.

        Args:
            values: List of feature values.
            name: Column name.

        Returns:
            ColumnProfile with computed statistics.
        """
        profile = ColumnProfile(name=name)
        profile.count = len(values)

        # Handle nulls
        non_null = [v for v in values if v is not None]
        profile.null_count = profile.count - len(non_null)
        profile.null_rate = profile.null_count / profile.count if profile.count > 0 else 0.0

        if not non_null:
            return profile

        # Convert to numpy array for numeric analysis
        try:
            arr = np.array(non_null, dtype=float)
        except (ValueError, TypeError):
            # Non-numeric column
            profile.unique_count = len(set(non_null))
            profile.unique_rate = profile.unique_count / len(non_null)
            profile.distribution_type = "categorical"
            return profile

        # Basic statistics
        profile.mean = float(np.mean(arr))
        profile.std = float(np.std(arr, ddof=1)) if len(arr) > 1 else 0.0
        profile.min_value = float(np.min(arr))
        profile.max_value = float(np.max(arr))
        profile.median = float(np.median(arr))

        # Quantiles
        profile.q25 = float(np.percentile(arr, 25))
        profile.q75 = float(np.percentile(arr, 75))
        profile.q95 = float(np.percentile(arr, 95))
        profile.q99 = float(np.percentile(arr, 99))

        # Shape statistics
        if len(arr) > 2:
            profile.skewness = float(scipy_stats.skew(arr))
            profile.kurtosis = float(scipy_stats.kurtosis(arr))

        # Uniqueness
        profile.unique_count = len(set(non_null))
        profile.unique_rate = profile.unique_count / len(non_null)

        # Distribution detection
        profile.distribution_type = self._detect_distribution(arr)

        return profile

    def profile_features(
        self, records: list[dict[str, Any]], feature_view: str
    ) -> FeatureProfile:
        """Profile all features in a set of records.

        Args:
            records: List of feature dictionaries.
            feature_view: Name of the feature view.

        Returns:
            Complete FeatureProfile.
        """
        import time

        profile = FeatureProfile(
            feature_view=feature_view,
            record_count=len(records),
            profiled_at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        )

        if not records:
            return profile

        # Collect values by column
        columns: dict[str, list[Any]] = {}
        for record in records:
            for key, value in record.items():
                if key not in columns:
                    columns[key] = []
                columns[key].append(value)

        # Profile each column
        for col_name, values in columns.items():
            profile.columns[col_name] = self.profile_column(values, col_name)

        logger.info(
            "profiled_features",
            feature_view=feature_view,
            records=len(records),
            columns=len(profile.columns),
        )
        return profile

    def detect_drift_ks(
        self,
        reference: list[float],
        current: list[float],
        column: str,
    ) -> DriftResult:
        """Detect distribution drift using the Kolmogorov-Smirnov test.

        Args:
            reference: Reference (baseline) distribution values.
            current: Current distribution values.
            column: Column name for reporting.

        Returns:
            DriftResult with KS test statistics.
        """
        if len(reference) < 2 or len(current) < 2:
            return DriftResult(
                column=column,
                method="ks_test",
                details="Insufficient data for KS test",
            )

        statistic, p_value = scipy_stats.ks_2samp(reference, current)

        return DriftResult(
            column=column,
            method="ks_test",
            statistic=float(statistic),
            p_value=float(p_value),
            is_drifted=p_value < self.significance_level,
            threshold=self.significance_level,
            details=f"KS statistic={statistic:.4f}, p-value={p_value:.4f}",
        )

    def detect_drift_psi(
        self,
        reference: list[float],
        current: list[float],
        column: str,
        n_bins: int = 10,
    ) -> DriftResult:
        """Detect distribution drift using Population Stability Index (PSI).

        PSI < 0.1: No significant drift
        PSI 0.1-0.2: Moderate drift
        PSI > 0.2: Significant drift

        Args:
            reference: Reference distribution values.
            current: Current distribution values.
            column: Column name.
            n_bins: Number of bins for histogram.

        Returns:
            DriftResult with PSI value.
        """
        if len(reference) < n_bins or len(current) < n_bins:
            return DriftResult(
                column=column,
                method="psi",
                details="Insufficient data for PSI calculation",
            )

        # Create bins from reference distribution
        ref_arr = np.array(reference)
        cur_arr = np.array(current)

        breakpoints = np.linspace(
            min(ref_arr.min(), cur_arr.min()),
            max(ref_arr.max(), cur_arr.max()),
            n_bins + 1,
        )

        ref_hist, _ = np.histogram(ref_arr, bins=breakpoints)
        cur_hist, _ = np.histogram(cur_arr, bins=breakpoints)

        # Normalize to proportions and add small epsilon to avoid division by zero
        epsilon = 1e-6
        ref_pct = (ref_hist + epsilon) / (ref_hist.sum() + epsilon * n_bins)
        cur_pct = (cur_hist + epsilon) / (cur_hist.sum() + epsilon * n_bins)

        # PSI calculation
        psi = float(np.sum((cur_pct - ref_pct) * np.log(cur_pct / ref_pct)))

        return DriftResult(
            column=column,
            method="psi",
            statistic=psi,
            p_value=0.0,  # PSI doesn't produce p-value
            is_drifted=psi > self.psi_threshold,
            threshold=self.psi_threshold,
            details=f"PSI={psi:.4f} (threshold={self.psi_threshold})",
        )

    def _detect_distribution(self, arr: np.ndarray) -> str:
        """Attempt to identify the distribution type of data."""
        if len(arr) < 20:
            return "unknown"

        # Test for normality
        if len(arr) <= 5000:
            _, p_normal = scipy_stats.shapiro(arr)
        else:
            _, p_normal = scipy_stats.normaltest(arr)

        if p_normal > 0.05:
            return "normal"

        # Test for uniformity
        _, p_uniform = scipy_stats.kstest(
            arr, "uniform", args=(arr.min(), arr.max() - arr.min())
        )
        if p_uniform > 0.05:
            return "uniform"

        # Test for exponential (only for positive values)
        if arr.min() >= 0:
            _, p_exp = scipy_stats.kstest(arr, "expon", args=(0, arr.mean()))
            if p_exp > 0.05:
                return "exponential"

        # Check skewness
        skew = float(scipy_stats.skew(arr))
        if abs(skew) > 2:
            return "heavy_tailed"
        elif abs(skew) > 0.5:
            return "skewed"

        return "unknown"

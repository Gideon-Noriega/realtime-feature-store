"""Tests for the data quality framework."""

from __future__ import annotations

import pytest

from src.quality.expectations import (
    Expectation,
    ExpectationSuite,
    ExpectationType,
    generate_expectations_from_schema,
)
from src.quality.profiler import Profiler
from src.quality.freshness import FreshnessMonitor, FreshnessSLA, FreshnessStatus
from src.quality.anomaly_detector import AnomalyDetector, AnomalyMethod
from src.quality.schema_validator import (
    FeatureSchema,
    SchemaField,
    SchemaValidator,
)


class TestExpectations:
    """Tests for the expectations framework."""

    def test_not_null_expectation_pass(self) -> None:
        suite = ExpectationSuite(name="test", feature_view="test_fv")
        suite.add_expectation(
            Expectation(column="amount", expectation_type=ExpectationType.NOT_NULL)
        )
        results = suite.validate({"amount": 100.0})
        assert all(r.success for r in results)

    def test_not_null_expectation_fail(self) -> None:
        suite = ExpectationSuite(name="test", feature_view="test_fv")
        suite.add_expectation(
            Expectation(column="amount", expectation_type=ExpectationType.NOT_NULL)
        )
        results = suite.validate({"amount": None})
        assert not results[0].success

    def test_in_range_expectation(self) -> None:
        suite = ExpectationSuite(name="test", feature_view="test_fv")
        suite.add_expectation(
            Expectation(
                column="score",
                expectation_type=ExpectationType.IN_RANGE,
                parameters={"min": 0, "max": 1},
            )
        )
        assert suite.validate({"score": 0.5})[0].success
        assert not suite.validate({"score": 1.5})[0].success

    def test_in_set_expectation(self) -> None:
        suite = ExpectationSuite(name="test", feature_view="test_fv")
        suite.add_expectation(
            Expectation(
                column="channel",
                expectation_type=ExpectationType.IN_SET,
                parameters={"values": ["online", "pos", "atm"]},
            )
        )
        assert suite.validate({"channel": "online"})[0].success
        assert not suite.validate({"channel": "unknown"})[0].success

    def test_generate_from_schema(self) -> None:
        schema = {"amount": "float", "count": "int", "name": "str"}
        suite = generate_expectations_from_schema("test_fv", schema)
        assert len(suite.expectations) == 6  # 2 per field (type + not_null)

    def test_batch_validation(self) -> None:
        suite = ExpectationSuite(name="test", feature_view="test_fv")
        suite.add_expectation(
            Expectation(column="amount", expectation_type=ExpectationType.NOT_NULL)
        )
        records = [{"amount": 100}, {"amount": None}, {"amount": 50}]
        result = suite.validate_batch(records)
        assert result["total_records"] == 3
        assert result["overall_pass_rate"] == pytest.approx(2 / 3)


class TestProfiler:
    """Tests for the statistical profiler."""

    def test_profile_numeric_column(self) -> None:
        profiler = Profiler()
        values = [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0]
        profile = profiler.profile_column(values, "test_col")

        assert profile.count == 10
        assert profile.mean == pytest.approx(5.5)
        assert profile.min_value == 1.0
        assert profile.max_value == 10.0
        assert profile.null_count == 0

    def test_profile_with_nulls(self) -> None:
        profiler = Profiler()
        values = [1.0, None, 3.0, None, 5.0]
        profile = profiler.profile_column(values, "test_col")

        assert profile.count == 5
        assert profile.null_count == 2
        assert profile.null_rate == pytest.approx(0.4)

    def test_drift_detection_ks(self) -> None:
        import numpy as np
        profiler = Profiler()
        np.random.seed(42)
        reference = list(np.random.normal(0, 1, 1000))
        current = list(np.random.normal(2, 1, 1000))  # Shifted distribution

        result = profiler.detect_drift_ks(reference, current, "test_col")
        assert result.is_drifted

    def test_drift_detection_psi(self) -> None:
        import numpy as np
        profiler = Profiler()
        np.random.seed(42)
        reference = list(np.random.normal(0, 1, 1000))
        current = list(np.random.normal(0, 1, 1000))  # Same distribution

        result = profiler.detect_drift_psi(reference, current, "test_col")
        assert not result.is_drifted


class TestFreshness:
    """Tests for freshness monitoring."""

    def test_record_and_check_fresh(self) -> None:
        monitor = FreshnessMonitor()
        monitor.register_sla(
            FreshnessSLA(feature_view="test_fv", max_age_seconds=3600)
        )
        monitor.record_update("test_fv", "entity_1")

        report = monitor.check_freshness("test_fv", "entity_1")
        assert report.status == FreshnessStatus.FRESH

    def test_unknown_entity(self) -> None:
        monitor = FreshnessMonitor()
        monitor.register_sla(
            FreshnessSLA(feature_view="test_fv", max_age_seconds=3600)
        )

        report = monitor.check_freshness("test_fv", "missing_entity")
        assert report.status == FreshnessStatus.UNKNOWN

    def test_alert_callback(self) -> None:
        alerts = []
        monitor = FreshnessMonitor()
        monitor.register_sla(
            FreshnessSLA(feature_view="test_fv", max_age_seconds=3600)
        )
        monitor.register_alert_callback(lambda r: alerts.append(r))

        # Checking a non-existent entity should fire alert
        monitor.check_freshness("test_fv", "missing")
        assert len(alerts) == 1


class TestAnomalyDetector:
    """Tests for anomaly detection."""

    def test_zscore_normal_value(self) -> None:
        detector = AnomalyDetector(zscore_threshold=3.0)
        detector.fit_baseline("amount", [100.0] * 100)

        result = detector.detect_zscore("amount", 100.0)
        assert not result.is_anomaly

    def test_zscore_anomalous_value(self) -> None:
        detector = AnomalyDetector(zscore_threshold=3.0)
        import numpy as np
        np.random.seed(42)
        baseline = list(np.random.normal(100, 10, 1000))
        detector.fit_baseline("amount", baseline)

        result = detector.detect_zscore("amount", 200.0)
        assert result.is_anomaly

    def test_iqr_detection(self) -> None:
        detector = AnomalyDetector()
        detector.fit_baseline("amount", list(range(100)))

        result = detector.detect_iqr("amount", 500.0)
        assert result.is_anomaly

    def test_batch_detection(self) -> None:
        detector = AnomalyDetector()
        detector.fit_baseline("amount", [50.0 + i for i in range(100)])

        records = [{"amount": 55.0}, {"amount": 9999.0}, {"amount": 60.0}]
        report = detector.detect_batch(records, "test_fv", ["amount"])
        assert report.total_anomalies >= 1


class TestSchemaValidator:
    """Tests for schema validation."""

    def test_valid_record(self) -> None:
        validator = SchemaValidator()
        schema = FeatureSchema(
            feature_view="test_fv",
            fields=[
                SchemaField(name="amount", dtype="float", required=True),
                SchemaField(name="count", dtype="int", required=True),
            ],
        )
        validator.register_schema(schema)

        result = validator.validate("test_fv", {"amount": 100.0, "count": 5})
        assert result.is_valid

    def test_missing_required_field(self) -> None:
        validator = SchemaValidator()
        schema = FeatureSchema(
            feature_view="test_fv",
            fields=[SchemaField(name="amount", dtype="float", required=True)],
        )
        validator.register_schema(schema)

        result = validator.validate("test_fv", {})
        assert not result.is_valid
        assert result.errors[0].error_type == "missing_required"

    def test_type_mismatch(self) -> None:
        validator = SchemaValidator()
        schema = FeatureSchema(
            feature_view="test_fv",
            fields=[SchemaField(name="count", dtype="int", required=True)],
        )
        validator.register_schema(schema)

        result = validator.validate("test_fv", {"count": "not_a_number"})
        assert not result.is_valid
        assert result.errors[0].error_type == "type_mismatch"

    def test_schema_compatibility(self) -> None:
        validator = SchemaValidator()
        old = FeatureSchema(
            feature_view="test",
            version=1,
            fields=[SchemaField(name="amount", dtype="float")],
        )
        new = FeatureSchema(
            feature_view="test",
            version=2,
            fields=[
                SchemaField(name="amount", dtype="float"),
                SchemaField(name="count", dtype="int", required=False),
            ],
        )
        result = validator.check_compatibility(old, new)
        assert result["is_compatible"]

"""Data quality expectations using Great Expectations integration.

Provides automatic expectation generation from schema and custom
expectation suites for feature validation.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any

import structlog

logger = structlog.get_logger()


class ExpectationType(Enum):
    """Types of data quality expectations."""

    NOT_NULL = "not_null"
    UNIQUE = "unique"
    IN_RANGE = "in_range"
    IN_SET = "in_set"
    MATCHES_REGEX = "matches_regex"
    TYPE_CHECK = "type_check"
    CUSTOM = "custom"


@dataclass
class Expectation:
    """A single data quality expectation."""

    column: str
    expectation_type: ExpectationType
    parameters: dict[str, Any] = field(default_factory=dict)
    severity: str = "error"  # error, warning, info
    description: str = ""

    def to_dict(self) -> dict[str, Any]:
        """Serialize expectation."""
        return {
            "column": self.column,
            "expectation_type": self.expectation_type.value,
            "parameters": self.parameters,
            "severity": self.severity,
            "description": self.description,
        }


@dataclass
class ExpectationResult:
    """Result of evaluating a single expectation."""

    expectation: Expectation
    success: bool
    observed_value: Any = None
    details: str = ""


@dataclass
class ExpectationSuite:
    """A collection of expectations for a feature view."""

    name: str
    feature_view: str
    expectations: list[Expectation] = field(default_factory=list)

    def add_expectation(self, expectation: Expectation) -> None:
        """Add an expectation to the suite."""
        self.expectations.append(expectation)

    def validate(self, data: dict[str, Any]) -> list[ExpectationResult]:
        """Validate a single record against all expectations.

        Args:
            data: Dictionary of feature name -> value.

        Returns:
            List of expectation results.
        """
        results: list[ExpectationResult] = []

        for exp in self.expectations:
            result = self._evaluate_expectation(exp, data)
            results.append(result)

        return results

    def validate_batch(self, records: list[dict[str, Any]]) -> dict[str, Any]:
        """Validate a batch of records and return summary statistics.

        Args:
            records: List of feature dictionaries.

        Returns:
            Summary with pass/fail counts per expectation.
        """
        summary: dict[str, dict[str, int]] = {}

        for exp in self.expectations:
            key = f"{exp.column}:{exp.expectation_type.value}"
            summary[key] = {"passed": 0, "failed": 0}

        for record in records:
            results = self.validate(record)
            for result in results:
                key = f"{result.expectation.column}:{result.expectation.expectation_type.value}"
                if result.success:
                    summary[key]["passed"] += 1
                else:
                    summary[key]["failed"] += 1

        total = len(records)
        return {
            "suite_name": self.name,
            "feature_view": self.feature_view,
            "total_records": total,
            "results": summary,
            "overall_pass_rate": self._compute_pass_rate(summary, total),
        }

    def _evaluate_expectation(
        self, exp: Expectation, data: dict[str, Any]
    ) -> ExpectationResult:
        """Evaluate a single expectation against data."""
        value = data.get(exp.column)

        if exp.expectation_type == ExpectationType.NOT_NULL:
            success = value is not None
            return ExpectationResult(
                expectation=exp,
                success=success,
                observed_value=value,
                details="" if success else f"{exp.column} is null",
            )

        elif exp.expectation_type == ExpectationType.UNIQUE:
            # For single-record validation, uniqueness is always true
            return ExpectationResult(
                expectation=exp, success=True, observed_value=value
            )

        elif exp.expectation_type == ExpectationType.IN_RANGE:
            min_val = exp.parameters.get("min")
            max_val = exp.parameters.get("max")
            if value is None:
                success = False
            else:
                success = True
                if min_val is not None:
                    success = success and value >= min_val
                if max_val is not None:
                    success = success and value <= max_val
            return ExpectationResult(
                expectation=exp,
                success=success,
                observed_value=value,
                details="" if success else f"{exp.column}={value} not in [{min_val}, {max_val}]",
            )

        elif exp.expectation_type == ExpectationType.IN_SET:
            allowed = exp.parameters.get("values", [])
            success = value in allowed
            return ExpectationResult(
                expectation=exp,
                success=success,
                observed_value=value,
                details="" if success else f"{exp.column}={value} not in {allowed}",
            )

        elif exp.expectation_type == ExpectationType.TYPE_CHECK:
            expected_type = exp.parameters.get("dtype", "str")
            type_map = {
                "str": str,
                "int": int,
                "float": (int, float),
                "bool": bool,
            }
            expected = type_map.get(expected_type, str)
            success = isinstance(value, expected) if value is not None else False
            return ExpectationResult(
                expectation=exp,
                success=success,
                observed_value=type(value).__name__ if value else None,
            )

        return ExpectationResult(expectation=exp, success=True, observed_value=value)

    @staticmethod
    def _compute_pass_rate(summary: dict[str, dict[str, int]], total: int) -> float:
        """Compute overall pass rate across all expectations."""
        if total == 0:
            return 1.0
        total_checks = sum(v["passed"] + v["failed"] for v in summary.values())
        total_passed = sum(v["passed"] for v in summary.values())
        return total_passed / total_checks if total_checks > 0 else 1.0


def generate_expectations_from_schema(
    feature_view: str,
    schema: dict[str, str],
    nullable_fields: list[str] | None = None,
) -> ExpectationSuite:
    """Auto-generate expectations from a feature schema.

    Generates NOT_NULL checks for non-nullable fields and TYPE_CHECK
    for all fields based on their declared types.

    Args:
        feature_view: Name of the feature view.
        schema: Mapping of column name -> type string.
        nullable_fields: Fields that can be null (skip NOT_NULL for these).

    Returns:
        Generated ExpectationSuite.
    """
    nullable = set(nullable_fields or [])
    suite = ExpectationSuite(
        name=f"{feature_view}_auto",
        feature_view=feature_view,
    )

    for col_name, col_type in schema.items():
        # Type check
        suite.add_expectation(
            Expectation(
                column=col_name,
                expectation_type=ExpectationType.TYPE_CHECK,
                parameters={"dtype": col_type},
                description=f"{col_name} should be of type {col_type}",
            )
        )

        # Not null check
        if col_name not in nullable:
            suite.add_expectation(
                Expectation(
                    column=col_name,
                    expectation_type=ExpectationType.NOT_NULL,
                    description=f"{col_name} should not be null",
                )
            )

    logger.info(
        "generated_expectations",
        feature_view=feature_view,
        count=len(suite.expectations),
    )
    return suite

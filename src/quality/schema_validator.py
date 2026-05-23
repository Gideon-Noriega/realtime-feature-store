"""Schema validation for feature data.

Validates that incoming feature data matches expected schemas
with type checking, required field enforcement, and compatibility checks.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import structlog

logger = structlog.get_logger()


@dataclass
class SchemaField:
    """Definition of a single field in a feature schema."""

    name: str
    dtype: str  # str, int, float, bool, list, dict
    required: bool = True
    nullable: bool = False
    default: Any = None
    description: str = ""
    constraints: dict[str, Any] = field(default_factory=dict)


@dataclass
class FeatureSchema:
    """Schema definition for a feature view."""

    feature_view: str
    fields: list[SchemaField] = field(default_factory=list)
    version: int = 1

    @property
    def field_names(self) -> list[str]:
        """Get all field names."""
        return [f.name for f in self.fields]

    @property
    def required_fields(self) -> list[str]:
        """Get required field names."""
        return [f.name for f in self.fields if f.required]

    def get_field(self, name: str) -> SchemaField | None:
        """Look up a field by name."""
        for f in self.fields:
            if f.name == name:
                return f
        return None

    def to_dict(self) -> dict[str, Any]:
        """Serialize schema."""
        return {
            "feature_view": self.feature_view,
            "version": self.version,
            "fields": [
                {
                    "name": f.name,
                    "dtype": f.dtype,
                    "required": f.required,
                    "nullable": f.nullable,
                    "description": f.description,
                    "constraints": f.constraints,
                }
                for f in self.fields
            ],
        }


@dataclass
class ValidationError:
    """A single schema validation error."""

    field: str
    error_type: str  # missing_required, type_mismatch, constraint_violation, extra_field
    message: str
    expected: Any = None
    actual: Any = None


@dataclass
class ValidationResult:
    """Result of schema validation."""

    is_valid: bool
    errors: list[ValidationError] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Serialize validation result."""
        return {
            "is_valid": self.is_valid,
            "error_count": len(self.errors),
            "errors": [
                {
                    "field": e.field,
                    "error_type": e.error_type,
                    "message": e.message,
                    "expected": str(e.expected),
                    "actual": str(e.actual),
                }
                for e in self.errors
            ],
            "warnings": self.warnings,
        }


class SchemaValidator:
    """Validates feature data against registered schemas.

    Checks types, required fields, nullability, and custom constraints.
    Also supports schema evolution compatibility checking.
    """

    TYPE_MAP: dict[str, type | tuple[type, ...]] = {
        "str": str,
        "int": int,
        "float": (int, float),
        "bool": bool,
        "list": list,
        "dict": dict,
    }

    def __init__(self, strict_mode: bool = False) -> None:
        self.strict_mode = strict_mode
        self._schemas: dict[str, FeatureSchema] = {}

    def register_schema(self, schema: FeatureSchema) -> None:
        """Register a feature schema.

        Args:
            schema: Schema to register.
        """
        self._schemas[schema.feature_view] = schema
        logger.info(
            "registered_schema",
            feature_view=schema.feature_view,
            fields=len(schema.fields),
            version=schema.version,
        )

    def get_schema(self, feature_view: str) -> FeatureSchema | None:
        """Get registered schema for a feature view."""
        return self._schemas.get(feature_view)

    def validate(self, feature_view: str, data: dict[str, Any]) -> ValidationResult:
        """Validate a single record against its schema.

        Args:
            feature_view: Name of the feature view.
            data: Feature data to validate.

        Returns:
            ValidationResult with any errors found.
        """
        schema = self._schemas.get(feature_view)
        if schema is None:
            return ValidationResult(
                is_valid=True, warnings=[f"No schema registered for {feature_view}"]
            )

        errors: list[ValidationError] = []
        warnings: list[str] = []

        # Check required fields
        for field_def in schema.fields:
            if field_def.required and field_def.name not in data:
                errors.append(
                    ValidationError(
                        field=field_def.name,
                        error_type="missing_required",
                        message=f"Required field '{field_def.name}' is missing",
                    )
                )
                continue

            value = data.get(field_def.name)

            # Null check
            if value is None:
                if not field_def.nullable:
                    errors.append(
                        ValidationError(
                            field=field_def.name,
                            error_type="null_value",
                            message=f"Field '{field_def.name}' cannot be null",
                        )
                    )
                continue

            # Type check
            expected_type = self.TYPE_MAP.get(field_def.dtype)
            if expected_type and not isinstance(value, expected_type):
                errors.append(
                    ValidationError(
                        field=field_def.name,
                        error_type="type_mismatch",
                        message=f"Expected {field_def.dtype}, got {type(value).__name__}",
                        expected=field_def.dtype,
                        actual=type(value).__name__,
                    )
                )

            # Constraint checks
            if field_def.constraints:
                constraint_errors = self._check_constraints(
                    field_def.name, value, field_def.constraints
                )
                errors.extend(constraint_errors)

        # Check for extra fields in strict mode
        if self.strict_mode:
            known_fields = set(schema.field_names)
            for key in data:
                if key not in known_fields:
                    warnings.append(f"Unknown field '{key}' not in schema")

        return ValidationResult(
            is_valid=len(errors) == 0,
            errors=errors,
            warnings=warnings,
        )

    def validate_batch(
        self, feature_view: str, records: list[dict[str, Any]]
    ) -> dict[str, Any]:
        """Validate a batch of records.

        Returns:
            Summary with valid/invalid counts and common errors.
        """
        valid_count = 0
        invalid_count = 0
        error_counts: dict[str, int] = {}

        for record in records:
            result = self.validate(feature_view, record)
            if result.is_valid:
                valid_count += 1
            else:
                invalid_count += 1
                for error in result.errors:
                    key = f"{error.field}:{error.error_type}"
                    error_counts[key] = error_counts.get(key, 0) + 1

        return {
            "feature_view": feature_view,
            "total_records": len(records),
            "valid_count": valid_count,
            "invalid_count": invalid_count,
            "validation_rate": valid_count / len(records) if records else 1.0,
            "top_errors": sorted(
                error_counts.items(), key=lambda x: x[1], reverse=True
            )[:10],
        }

    def check_compatibility(
        self, old_schema: FeatureSchema, new_schema: FeatureSchema
    ) -> dict[str, Any]:
        """Check if a new schema is backward-compatible with the old one.

        Rules:
        - Adding optional fields is compatible
        - Removing fields is incompatible
        - Changing types is incompatible
        - Making required fields optional is compatible
        - Making optional fields required is incompatible
        """
        issues: list[str] = []
        is_compatible = True

        old_fields = {f.name: f for f in old_schema.fields}
        new_fields = {f.name: f for f in new_schema.fields}

        # Check removed fields
        for name in old_fields:
            if name not in new_fields:
                issues.append(f"Field '{name}' was removed")
                is_compatible = False

        # Check modified fields
        for name, old_field in old_fields.items():
            if name in new_fields:
                new_field = new_fields[name]
                if old_field.dtype != new_field.dtype:
                    issues.append(
                        f"Field '{name}' type changed: {old_field.dtype} -> {new_field.dtype}"
                    )
                    is_compatible = False
                if not old_field.required and new_field.required:
                    issues.append(f"Field '{name}' became required")
                    is_compatible = False

        # Check new fields
        for name in new_fields:
            if name not in old_fields:
                new_field = new_fields[name]
                if new_field.required:
                    issues.append(f"New required field '{name}' added")
                    is_compatible = False

        return {
            "is_compatible": is_compatible,
            "issues": issues,
            "old_version": old_schema.version,
            "new_version": new_schema.version,
        }

    def _check_constraints(
        self, field_name: str, value: Any, constraints: dict[str, Any]
    ) -> list[ValidationError]:
        """Check value against field constraints."""
        errors: list[ValidationError] = []

        if "min" in constraints and value < constraints["min"]:
            errors.append(
                ValidationError(
                    field=field_name,
                    error_type="constraint_violation",
                    message=f"Value {value} below minimum {constraints['min']}",
                    expected=f">= {constraints['min']}",
                    actual=value,
                )
            )

        if "max" in constraints and value > constraints["max"]:
            errors.append(
                ValidationError(
                    field=field_name,
                    error_type="constraint_violation",
                    message=f"Value {value} above maximum {constraints['max']}",
                    expected=f"<= {constraints['max']}",
                    actual=value,
                )
            )

        if "allowed_values" in constraints and value not in constraints["allowed_values"]:
            errors.append(
                ValidationError(
                    field=field_name,
                    error_type="constraint_violation",
                    message=f"Value {value} not in allowed values",
                    expected=constraints["allowed_values"],
                    actual=value,
                )
            )

        if "max_length" in constraints and isinstance(value, str):
            if len(value) > constraints["max_length"]:
                errors.append(
                    ValidationError(
                        field=field_name,
                        error_type="constraint_violation",
                        message=f"String length {len(value)} exceeds max {constraints['max_length']}",
                        expected=f"<= {constraints['max_length']}",
                        actual=len(value),
                    )
                )

        return errors

"""Decorator-based DSL for defining features.

Provides the @feature decorator for declaratively defining feature
computations with metadata.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass, field
from typing import Any, Callable


@dataclass
class FeatureDefinition:
    """Metadata for a decorated feature function."""

    name: str
    entity: str
    description: str = ""
    dtype: str = "float64"
    tags: dict[str, str] = field(default_factory=dict)
    ttl_seconds: int = 86400
    online: bool = True
    offline: bool = True
    dependencies: list[str] = field(default_factory=list)
    fn: Callable[..., Any] | None = None


# Global registry of decorated features
_FEATURE_REGISTRY: dict[str, FeatureDefinition] = {}


def feature(
    name: str | None = None,
    entity: str = "",
    description: str = "",
    dtype: str = "float64",
    tags: dict[str, str] | None = None,
    ttl_seconds: int = 86400,
    online: bool = True,
    offline: bool = True,
    dependencies: list[str] | None = None,
) -> Callable[..., Any]:
    """Decorator for defining feature computation functions.

    The decorated function becomes the transformation logic for the feature.
    Metadata is stored in a global registry for discovery and configuration.

    Example:
        @feature(
            name="transaction_count_1h",
            entity="customer",
            description="Number of transactions in the last hour",
            dtype="int",
        )
        def txn_count_1h(events: DataFrame) -> DataFrame:
            return events.groupBy("customer_id").count()

    Args:
        name: Feature name (defaults to function name).
        entity: Entity this feature belongs to.
        description: Human-readable description.
        dtype: Data type of the feature value.
        tags: Metadata tags.
        ttl_seconds: Time-to-live in online store.
        online: Whether to materialize to online store.
        offline: Whether to store in offline store.
        dependencies: Other features this depends on.

    Returns:
        Decorated function with attached metadata.
    """

    def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
        feature_name = name or fn.__name__

        definition = FeatureDefinition(
            name=feature_name,
            entity=entity,
            description=description or fn.__doc__ or "",
            dtype=dtype,
            tags=tags or {},
            ttl_seconds=ttl_seconds,
            online=online,
            offline=offline,
            dependencies=dependencies or [],
            fn=fn,
        )

        _FEATURE_REGISTRY[feature_name] = definition

        @functools.wraps(fn)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            return fn(*args, **kwargs)

        # Attach metadata to the function
        wrapper._feature_definition = definition  # type: ignore[attr-defined]
        return wrapper

    return decorator


def get_feature_registry() -> dict[str, FeatureDefinition]:
    """Get all registered feature definitions."""
    return _FEATURE_REGISTRY.copy()


def get_feature_definition(name: str) -> FeatureDefinition | None:
    """Look up a feature definition by name."""
    return _FEATURE_REGISTRY.get(name)


def list_features(entity: str | None = None) -> list[str]:
    """List all registered feature names, optionally filtered by entity."""
    if entity:
        return [
            name
            for name, defn in _FEATURE_REGISTRY.items()
            if defn.entity == entity
        ]
    return list(_FEATURE_REGISTRY.keys())


def clear_registry() -> None:
    """Clear the feature registry (useful for testing)."""
    _FEATURE_REGISTRY.clear()

"""Feature view definitions for the feature store."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Callable

from src.feature_store.entity import Entity
from src.feature_store.source import Source


@dataclass
class Feature:
    """A single feature definition within a feature view."""

    name: str
    dtype: str = "float64"
    description: str = ""
    tags: dict[str, str] = field(default_factory=dict)
    default_value: Any = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize feature to dictionary."""
        return {
            "name": self.name,
            "dtype": self.dtype,
            "description": self.description,
            "tags": self.tags,
            "default_value": self.default_value,
        }


@dataclass
class FeatureView:
    """A feature view groups related features computed from the same source.

    Feature views define the transformation logic and materialization schedule
    for a set of features belonging to a specific entity.
    """

    name: str
    entities: list[Entity]
    source: Source
    features: list[Feature] = field(default_factory=list)
    ttl: timedelta = field(default_factory=lambda: timedelta(hours=24))
    online: bool = True
    offline: bool = True
    description: str = ""
    tags: dict[str, str] = field(default_factory=dict)
    transformation: Callable[..., Any] | None = None
    created_at: datetime = field(default_factory=datetime.utcnow)
    version: int = 1

    def __post_init__(self) -> None:
        if not self.name:
            raise ValueError("FeatureView name cannot be empty")
        if not self.entities:
            raise ValueError("FeatureView must have at least one entity")

    @property
    def join_keys(self) -> list[str]:
        """Get all join keys from entities."""
        keys: list[str] = []
        for entity in self.entities:
            keys.extend(entity.join_keys)
        return keys

    @property
    def feature_names(self) -> list[str]:
        """Get names of all features in this view."""
        return [f.name for f in self.features]

    def get_feature(self, name: str) -> Feature | None:
        """Look up a feature by name."""
        for f in self.features:
            if f.name == name:
                return f
        return None

    def to_dict(self) -> dict[str, Any]:
        """Serialize feature view to dictionary."""
        return {
            "name": self.name,
            "entities": [e.to_dict() for e in self.entities],
            "source": self.source.to_dict(),
            "features": [f.to_dict() for f in self.features],
            "ttl_seconds": int(self.ttl.total_seconds()),
            "online": self.online,
            "offline": self.offline,
            "description": self.description,
            "tags": self.tags,
            "created_at": self.created_at.isoformat(),
            "version": self.version,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> FeatureView:
        """Deserialize feature view from dictionary."""
        return cls(
            name=data["name"],
            entities=[Entity.from_dict(e) for e in data["entities"]],
            source=Source.from_dict(data["source"]),
            features=[Feature(**f) for f in data.get("features", [])],
            ttl=timedelta(seconds=data.get("ttl_seconds", 86400)),
            online=data.get("online", True),
            offline=data.get("offline", True),
            description=data.get("description", ""),
            tags=data.get("tags", {}),
            version=data.get("version", 1),
        )

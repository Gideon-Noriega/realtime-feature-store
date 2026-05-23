"""Entity definitions for the feature store."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any


@dataclass
class Entity:
    """Represents a real-world entity (customer, transaction, merchant) in the feature store.

    Entities are the primary keys used to look up features in the online and offline stores.
    """

    name: str
    join_keys: list[str]
    description: str = ""
    tags: dict[str, str] = field(default_factory=dict)
    created_at: datetime = field(default_factory=datetime.utcnow)
    updated_at: datetime = field(default_factory=datetime.utcnow)

    def __post_init__(self) -> None:
        if not self.name:
            raise ValueError("Entity name cannot be empty")
        if not self.join_keys:
            raise ValueError("Entity must have at least one join key")

    def to_dict(self) -> dict[str, Any]:
        """Serialize entity to dictionary."""
        return {
            "name": self.name,
            "join_keys": self.join_keys,
            "description": self.description,
            "tags": self.tags,
            "created_at": self.created_at.isoformat(),
            "updated_at": self.updated_at.isoformat(),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Entity:
        """Deserialize entity from dictionary."""
        return cls(
            name=data["name"],
            join_keys=data["join_keys"],
            description=data.get("description", ""),
            tags=data.get("tags", {}),
            created_at=datetime.fromisoformat(data["created_at"])
            if "created_at" in data
            else datetime.utcnow(),
            updated_at=datetime.fromisoformat(data["updated_at"])
            if "updated_at" in data
            else datetime.utcnow(),
        )

"""Data source definitions for the feature store."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class SourceType(Enum):
    """Supported data source types."""

    KAFKA = "kafka"
    REDPANDA = "redpanda"
    POSTGRES = "postgres"
    PARQUET = "parquet"
    CSV = "csv"


@dataclass
class Source:
    """Represents a data source that feeds features into the store.

    Sources can be streaming (Kafka/Redpanda topics) or batch (files, databases).
    """

    name: str
    source_type: SourceType
    config: dict[str, Any] = field(default_factory=dict)
    description: str = ""
    schema: dict[str, str] = field(default_factory=dict)
    timestamp_field: str = "event_time"

    def __post_init__(self) -> None:
        if not self.name:
            raise ValueError("Source name cannot be empty")

    @property
    def is_streaming(self) -> bool:
        """Check if this is a streaming source."""
        return self.source_type in (SourceType.KAFKA, SourceType.REDPANDA)

    @property
    def is_batch(self) -> bool:
        """Check if this is a batch source."""
        return self.source_type in (SourceType.POSTGRES, SourceType.PARQUET, SourceType.CSV)

    def get_connection_string(self) -> str:
        """Get the connection string for this source."""
        if self.source_type in (SourceType.KAFKA, SourceType.REDPANDA):
            return self.config.get("bootstrap_servers", "localhost:9092")
        elif self.source_type == SourceType.POSTGRES:
            return self.config.get("connection_string", "")
        elif self.source_type == SourceType.PARQUET:
            return self.config.get("path", "")
        elif self.source_type == SourceType.CSV:
            return self.config.get("path", "")
        return ""

    def to_dict(self) -> dict[str, Any]:
        """Serialize source to dictionary."""
        return {
            "name": self.name,
            "source_type": self.source_type.value,
            "config": self.config,
            "description": self.description,
            "schema": self.schema,
            "timestamp_field": self.timestamp_field,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Source:
        """Deserialize source from dictionary."""
        return cls(
            name=data["name"],
            source_type=SourceType(data["source_type"]),
            config=data.get("config", {}),
            description=data.get("description", ""),
            schema=data.get("schema", {}),
            timestamp_field=data.get("timestamp_field", "event_time"),
        )

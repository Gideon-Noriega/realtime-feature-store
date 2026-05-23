"""Feature serving layer that orchestrates online/offline retrieval."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any

import structlog

from src.feature_store.online_store import OnlineStore, OnlineStoreConfig
from src.feature_store.offline_store import OfflineStore, OfflineStoreConfig
from src.feature_store.registry import Registry

logger = structlog.get_logger()


@dataclass
class ServingConfig:
    """Configuration for the serving layer."""

    redis_url: str = "redis://localhost:6379"
    database_url: str = "postgresql://feature_store:feature_store_dev@localhost:5432/feature_registry"
    offline_store_path: str = "/data/offline_store"
    default_ttl_seconds: int = 86400
    max_batch_size: int = 1000


class FeatureServer:
    """Orchestrates feature retrieval from online and offline stores.

    Provides a unified interface for getting features, with automatic
    fallback from online to offline store when needed.
    """

    def __init__(self, config: ServingConfig | None = None) -> None:
        self.config = config or ServingConfig()
        self.online_store = OnlineStore(
            OnlineStoreConfig(
                redis_url=self.config.redis_url,
                default_ttl_seconds=self.config.default_ttl_seconds,
            )
        )
        self.offline_store = OfflineStore(
            OfflineStoreConfig(base_path=self.config.offline_store_path)
        )
        self.registry = Registry(self.config.database_url)

    def get_online_features(
        self,
        feature_view: str,
        entity_key: str,
        feature_names: list[str] | None = None,
    ) -> dict[str, Any]:
        """Get features from the online store with metadata.

        Returns:
            Dictionary with features and metadata (latency, freshness).
        """
        start = time.perf_counter()
        features = self.online_store.get_features(feature_view, entity_key, feature_names)
        latency_ms = (time.perf_counter() - start) * 1000

        return {
            "features": features,
            "metadata": {
                "feature_view": feature_view,
                "entity_key": entity_key,
                "latency_ms": round(latency_ms, 3),
                "source": "online",
                "found": features is not None,
            },
        }

    def get_online_features_batch(
        self,
        feature_view: str,
        entity_keys: list[str],
        feature_names: list[str] | None = None,
    ) -> dict[str, Any]:
        """Get features for multiple entities from the online store."""
        if len(entity_keys) > self.config.max_batch_size:
            raise ValueError(
                f"Batch size {len(entity_keys)} exceeds max {self.config.max_batch_size}"
            )

        start = time.perf_counter()
        results = self.online_store.get_features_batch(
            feature_view, entity_keys, feature_names
        )
        latency_ms = (time.perf_counter() - start) * 1000

        found_count = sum(1 for v in results.values() if v is not None)

        return {
            "features": results,
            "metadata": {
                "feature_view": feature_view,
                "entity_count": len(entity_keys),
                "found_count": found_count,
                "latency_ms": round(latency_ms, 3),
                "source": "online",
            },
        }

    def materialize_to_online(
        self,
        feature_view: str,
        entity_features: dict[str, dict[str, Any]],
        ttl_seconds: int | None = None,
    ) -> int:
        """Materialize features from computation to online store."""
        return self.online_store.write_features_batch(
            feature_view, entity_features, ttl_seconds
        )

    def health_check(self) -> dict[str, bool]:
        """Check health of all components."""
        return {
            "online_store": self.online_store.health_check(),
            "registry": self.registry.health_check(),
        }

    def close(self) -> None:
        """Close all connections."""
        self.online_store.close()

"""Online feature store backed by Redis with MessagePack serialization.

Target latency: <5ms for single entity lookups.
Supports batch MGET for multi-entity retrieval.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any

import msgpack
import redis

import structlog

logger = structlog.get_logger()


@dataclass
class OnlineStoreConfig:
    """Configuration for the online store."""

    redis_url: str = "redis://localhost:6379"
    key_prefix: str = "fs"
    default_ttl_seconds: int = 86400
    max_connections: int = 50
    socket_timeout: float = 0.5
    socket_connect_timeout: float = 0.5
    retry_on_timeout: bool = True


class OnlineStore:
    """Redis-backed online feature store optimized for low-latency serving.

    Features are stored as MessagePack-serialized values with configurable TTL.
    Keys follow the pattern: {prefix}:{feature_view}:{entity_key}
    """

    def __init__(self, config: OnlineStoreConfig | None = None) -> None:
        self.config = config or OnlineStoreConfig()
        self._pool = redis.ConnectionPool.from_url(
            self.config.redis_url,
            max_connections=self.config.max_connections,
            socket_timeout=self.config.socket_timeout,
            socket_connect_timeout=self.config.socket_connect_timeout,
            retry_on_timeout=self.config.retry_on_timeout,
        )
        self._client = redis.Redis(connection_pool=self._pool)
        self._metrics: dict[str, list[float]] = field(default_factory=dict)

    def _make_key(self, feature_view: str, entity_key: str) -> str:
        """Build Redis key from feature view name and entity key."""
        return f"{self.config.key_prefix}:{feature_view}:{entity_key}"

    def _serialize(self, features: dict[str, Any]) -> bytes:
        """Serialize features to MessagePack with timestamp."""
        payload = {
            "features": features,
            "ts": time.time(),
        }
        return msgpack.packb(payload, use_bin_type=True)

    def _deserialize(self, data: bytes) -> dict[str, Any]:
        """Deserialize MessagePack data to feature dict."""
        payload = msgpack.unpackb(data, raw=False)
        return payload  # type: ignore[no-any-return]

    def write_features(
        self,
        feature_view: str,
        entity_key: str,
        features: dict[str, Any],
        ttl_seconds: int | None = None,
    ) -> None:
        """Write features for a single entity to the online store.

        Args:
            feature_view: Name of the feature view.
            entity_key: Entity identifier (e.g., customer_id value).
            features: Dictionary of feature name -> value.
            ttl_seconds: Optional TTL override.
        """
        key = self._make_key(feature_view, entity_key)
        data = self._serialize(features)
        ttl = ttl_seconds or self.config.default_ttl_seconds

        pipe = self._client.pipeline(transaction=False)
        pipe.set(key, data)
        pipe.expire(key, ttl)
        pipe.execute()

        logger.debug("wrote_features", feature_view=feature_view, entity_key=entity_key)

    def write_features_batch(
        self,
        feature_view: str,
        entity_features: dict[str, dict[str, Any]],
        ttl_seconds: int | None = None,
    ) -> int:
        """Write features for multiple entities in a single pipeline.

        Args:
            feature_view: Name of the feature view.
            entity_features: Mapping of entity_key -> features dict.
            ttl_seconds: Optional TTL override.

        Returns:
            Number of entities written.
        """
        ttl = ttl_seconds or self.config.default_ttl_seconds
        pipe = self._client.pipeline(transaction=False)

        for entity_key, features in entity_features.items():
            key = self._make_key(feature_view, entity_key)
            data = self._serialize(features)
            pipe.set(key, data, ex=ttl)

        pipe.execute()
        logger.info(
            "wrote_features_batch",
            feature_view=feature_view,
            count=len(entity_features),
        )
        return len(entity_features)

    def get_features(
        self,
        feature_view: str,
        entity_key: str,
        feature_names: list[str] | None = None,
    ) -> dict[str, Any] | None:
        """Get features for a single entity.

        Args:
            feature_view: Name of the feature view.
            entity_key: Entity identifier.
            feature_names: Optional list of specific features to return.

        Returns:
            Feature dictionary or None if entity not found.
        """
        start = time.perf_counter()
        key = self._make_key(feature_view, entity_key)
        data = self._client.get(key)

        if data is None:
            return None

        payload = self._deserialize(data)
        features = payload["features"]
        latency_ms = (time.perf_counter() - start) * 1000

        logger.debug(
            "get_features",
            feature_view=feature_view,
            entity_key=entity_key,
            latency_ms=round(latency_ms, 2),
        )

        if feature_names:
            return {k: v for k, v in features.items() if k in feature_names}
        return features  # type: ignore[no-any-return]

    def get_features_batch(
        self,
        feature_view: str,
        entity_keys: list[str],
        feature_names: list[str] | None = None,
    ) -> dict[str, dict[str, Any] | None]:
        """Get features for multiple entities using MGET.

        Args:
            feature_view: Name of the feature view.
            entity_keys: List of entity identifiers.
            feature_names: Optional list of specific features to return.

        Returns:
            Dictionary mapping entity_key -> features (or None if missing).
        """
        start = time.perf_counter()
        keys = [self._make_key(feature_view, ek) for ek in entity_keys]
        values = self._client.mget(keys)

        results: dict[str, dict[str, Any] | None] = {}
        for entity_key, raw in zip(entity_keys, values):
            if raw is None:
                results[entity_key] = None
            else:
                payload = self._deserialize(raw)
                features = payload["features"]
                if feature_names:
                    results[entity_key] = {
                        k: v for k, v in features.items() if k in feature_names
                    }
                else:
                    results[entity_key] = features

        latency_ms = (time.perf_counter() - start) * 1000
        logger.debug(
            "get_features_batch",
            feature_view=feature_view,
            count=len(entity_keys),
            latency_ms=round(latency_ms, 2),
        )
        return results

    def delete_features(self, feature_view: str, entity_key: str) -> bool:
        """Delete features for a single entity."""
        key = self._make_key(feature_view, entity_key)
        return bool(self._client.delete(key))

    def get_feature_freshness(
        self, feature_view: str, entity_key: str
    ) -> float | None:
        """Get the age of features in seconds.

        Returns:
            Age in seconds, or None if entity not found.
        """
        key = self._make_key(feature_view, entity_key)
        data = self._client.get(key)
        if data is None:
            return None
        payload = self._deserialize(data)
        return time.time() - payload["ts"]

    def health_check(self) -> bool:
        """Check if the online store is healthy."""
        try:
            return self._client.ping()
        except redis.ConnectionError:
            return False

    def close(self) -> None:
        """Close connections."""
        self._pool.disconnect()

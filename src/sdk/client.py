"""Python SDK client for the Feature Store.

Provides a high-level interface for applications to retrieve features,
generate training data, and log feature values.
"""

from __future__ import annotations

from typing import Any

import httpx
import structlog

logger = structlog.get_logger()


class FeatureStoreClient:
    """Client for interacting with the Feature Store API.

    Provides methods for online feature retrieval, training data generation,
    and feature logging.

    Example usage:
        client = FeatureStoreClient("http://localhost:8000")
        features = client.get_features("customer_features", "cust_123")
        batch = client.get_features_batch("customer_features", ["cust_1", "cust_2"])
    """

    def __init__(
        self,
        base_url: str = "http://localhost:8000",
        timeout: float = 5.0,
        api_key: str | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        headers: dict[str, str] = {}
        if api_key:
            headers["Authorization"] = f"Bearer {api_key}"
        self._client = httpx.Client(
            base_url=self.base_url,
            timeout=timeout,
            headers=headers,
        )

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
            feature_names: Optional list of specific features.

        Returns:
            Dictionary of feature values, or None if not found.
        """
        params: dict[str, str] = {}
        if feature_names:
            params["features"] = ",".join(feature_names)

        response = self._client.get(
            f"/features/{feature_view}/{entity_key}",
            params=params,
        )

        if response.status_code == 404:
            return None

        response.raise_for_status()
        data = response.json()
        return data.get("features")

    def get_features_batch(
        self,
        feature_view: str,
        entity_keys: list[str],
        feature_names: list[str] | None = None,
    ) -> dict[str, dict[str, Any] | None]:
        """Get features for multiple entities.

        Args:
            feature_view: Name of the feature view.
            entity_keys: List of entity identifiers.
            feature_names: Optional list of specific features.

        Returns:
            Dictionary mapping entity_key -> features.
        """
        payload = {
            "feature_view": feature_view,
            "entity_keys": entity_keys,
            "feature_names": feature_names,
        }

        response = self._client.post("/features/batch", json=payload)
        response.raise_for_status()
        data = response.json()
        return data.get("features", {})

    def get_training_data(
        self,
        feature_view: str,
        entity_keys: list[str] | None = None,
        start_time: str | None = None,
        end_time: str | None = None,
    ) -> list[dict[str, Any]]:
        """Get historical features for training.

        Args:
            feature_view: Name of the feature view.
            entity_keys: Optional filter by entities.
            start_time: Optional start timestamp (ISO format).
            end_time: Optional end timestamp (ISO format).

        Returns:
            List of feature records.
        """
        params: dict[str, str] = {}
        if entity_keys:
            params["entity_keys"] = ",".join(entity_keys)
        if start_time:
            params["start_time"] = start_time
        if end_time:
            params["end_time"] = end_time

        response = self._client.get(
            f"/catalog/{feature_view}/training-data",
            params=params,
        )

        if response.status_code == 404:
            return []

        response.raise_for_status()
        return response.json()

    def log_features(
        self,
        feature_view: str,
        entity_key: str,
        features: dict[str, Any],
        ttl_seconds: int | None = None,
    ) -> None:
        """Log feature values to the online store.

        Args:
            feature_view: Name of the feature view.
            entity_key: Entity identifier.
            features: Feature name -> value mapping.
            ttl_seconds: Optional TTL override.
        """
        params: dict[str, Any] = {}
        if ttl_seconds is not None:
            params["ttl_seconds"] = ttl_seconds

        response = self._client.post(
            f"/features/{feature_view}/{entity_key}",
            json=features,
            params=params,
        )
        response.raise_for_status()

    def get_catalog(self) -> list[dict[str, Any]]:
        """List all feature views in the catalog."""
        response = self._client.get("/catalog")
        response.raise_for_status()
        return response.json()

    def get_quality_report(self) -> dict[str, Any]:
        """Get the latest quality report."""
        response = self._client.get("/quality/report")
        response.raise_for_status()
        return response.json()

    def health_check(self) -> dict[str, Any]:
        """Check feature store health."""
        response = self._client.get("/health")
        response.raise_for_status()
        return response.json()

    def close(self) -> None:
        """Close the HTTP client."""
        self._client.close()

    def __enter__(self) -> FeatureStoreClient:
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()

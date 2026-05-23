"""Tests for the online feature store."""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from src.feature_store.online_store import OnlineStore, OnlineStoreConfig


class TestOnlineStoreConfig:
    """Tests for OnlineStoreConfig."""

    def test_default_config(self) -> None:
        config = OnlineStoreConfig()
        assert config.redis_url == "redis://localhost:6379"
        assert config.default_ttl_seconds == 86400
        assert config.key_prefix == "fs"

    def test_custom_config(self) -> None:
        config = OnlineStoreConfig(
            redis_url="redis://custom:6380",
            default_ttl_seconds=3600,
            key_prefix="test",
        )
        assert config.redis_url == "redis://custom:6380"
        assert config.default_ttl_seconds == 3600


class TestOnlineStore:
    """Tests for OnlineStore operations."""

    @pytest.fixture
    def mock_redis(self):
        """Create a mock Redis client."""
        with patch("src.feature_store.online_store.redis.ConnectionPool.from_url") as mock_pool:
            with patch("src.feature_store.online_store.redis.Redis") as mock_redis_cls:
                mock_client = MagicMock()
                mock_redis_cls.return_value = mock_client
                yield mock_client

    def test_make_key(self, mock_redis) -> None:
        store = OnlineStore(OnlineStoreConfig(key_prefix="test"))
        key = store._make_key("customer_features", "cust_123")
        assert key == "test:customer_features:cust_123"

    def test_serialize_deserialize(self, mock_redis) -> None:
        store = OnlineStore()
        features = {"txn_count": 10, "amount_sum": 500.0}
        serialized = store._serialize(features)
        assert isinstance(serialized, bytes)

        deserialized = store._deserialize(serialized)
        assert deserialized["features"] == features
        assert "ts" in deserialized

    def test_write_features(self, mock_redis) -> None:
        store = OnlineStore()
        mock_pipe = MagicMock()
        mock_redis.pipeline.return_value = mock_pipe

        store.write_features("test_view", "entity_1", {"count": 5})

        mock_redis.pipeline.assert_called_once()
        mock_pipe.set.assert_called_once()
        mock_pipe.expire.assert_called_once()
        mock_pipe.execute.assert_called_once()

    def test_get_features_not_found(self, mock_redis) -> None:
        store = OnlineStore()
        mock_redis.get.return_value = None

        result = store.get_features("test_view", "missing_entity")
        assert result is None

    def test_get_features_batch(self, mock_redis) -> None:
        store = OnlineStore()
        # Simulate one found, one missing
        features = {"count": 10}
        serialized = store._serialize(features)
        mock_redis.mget.return_value = [serialized, None]

        results = store.get_features_batch("test_view", ["ent_1", "ent_2"])
        assert results["ent_1"] is not None
        assert results["ent_1"]["count"] == 10
        assert results["ent_2"] is None

    def test_delete_features(self, mock_redis) -> None:
        store = OnlineStore()
        mock_redis.delete.return_value = 1

        result = store.delete_features("test_view", "entity_1")
        assert result is True

    def test_health_check_healthy(self, mock_redis) -> None:
        store = OnlineStore()
        mock_redis.ping.return_value = True

        assert store.health_check() is True

    def test_health_check_unhealthy(self, mock_redis) -> None:
        import redis as redis_lib
        store = OnlineStore()
        mock_redis.ping.side_effect = redis_lib.ConnectionError()

        assert store.health_check() is False

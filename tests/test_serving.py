"""Tests for the feature serving layer."""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from src.feature_store.serving import FeatureServer, ServingConfig


class TestFeatureServer:
    """Tests for the feature serving orchestration layer."""

    @pytest.fixture
    def mock_server(self):
        """Create a FeatureServer with mocked dependencies."""
        with patch("src.feature_store.serving.OnlineStore") as mock_online:
            with patch("src.feature_store.serving.OfflineStore"):
                with patch("src.feature_store.serving.Registry") as mock_registry:
                    config = ServingConfig(
                        redis_url="redis://localhost:6379",
                        database_url="postgresql://test:test@localhost/test",
                    )
                    server = FeatureServer(config)
                    server.online_store = mock_online.return_value
                    server.registry = mock_registry.return_value
                    yield server

    def test_get_online_features_found(self, mock_server) -> None:
        mock_server.online_store.get_features.return_value = {
            "txn_count": 10,
            "amount_sum": 500.0,
        }

        result = mock_server.get_online_features("test_view", "entity_1")

        assert result["metadata"]["found"] is True
        assert result["features"]["txn_count"] == 10
        assert result["metadata"]["source"] == "online"
        assert "latency_ms" in result["metadata"]

    def test_get_online_features_not_found(self, mock_server) -> None:
        mock_server.online_store.get_features.return_value = None

        result = mock_server.get_online_features("test_view", "missing")

        assert result["metadata"]["found"] is False
        assert result["features"] is None

    def test_batch_retrieval(self, mock_server) -> None:
        mock_server.online_store.get_features_batch.return_value = {
            "ent_1": {"count": 5},
            "ent_2": None,
        }

        result = mock_server.get_online_features_batch("test_view", ["ent_1", "ent_2"])

        assert result["metadata"]["entity_count"] == 2
        assert result["metadata"]["found_count"] == 1

    def test_batch_size_limit(self, mock_server) -> None:
        mock_server.config.max_batch_size = 10
        entity_keys = [f"ent_{i}" for i in range(20)]

        with pytest.raises(ValueError, match="exceeds max"):
            mock_server.get_online_features_batch("test_view", entity_keys)

    def test_health_check(self, mock_server) -> None:
        mock_server.online_store.health_check.return_value = True
        mock_server.registry.health_check.return_value = True

        health = mock_server.health_check()

        assert health["online_store"] is True
        assert health["registry"] is True

    def test_materialize_to_online(self, mock_server) -> None:
        mock_server.online_store.write_features_batch.return_value = 5

        count = mock_server.materialize_to_online(
            "test_view",
            {"e1": {"a": 1}, "e2": {"a": 2}},
        )

        assert count == 5
        mock_server.online_store.write_features_batch.assert_called_once()

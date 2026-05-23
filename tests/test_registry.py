"""Tests for the feature registry."""

from __future__ import annotations

import pytest

from src.feature_store.entity import Entity
from src.feature_store.feature_view import Feature, FeatureView
from src.feature_store.source import Source, SourceType


class TestEntity:
    """Tests for Entity class."""

    def test_create_entity(self) -> None:
        entity = Entity(name="customer", join_keys=["customer_id"])
        assert entity.name == "customer"
        assert entity.join_keys == ["customer_id"]

    def test_entity_requires_name(self) -> None:
        with pytest.raises(ValueError, match="name cannot be empty"):
            Entity(name="", join_keys=["id"])

    def test_entity_requires_join_keys(self) -> None:
        with pytest.raises(ValueError, match="at least one join key"):
            Entity(name="customer", join_keys=[])

    def test_entity_serialization(self) -> None:
        entity = Entity(
            name="customer",
            join_keys=["customer_id"],
            description="Test",
            tags={"domain": "fraud"},
        )
        data = entity.to_dict()
        restored = Entity.from_dict(data)
        assert restored.name == entity.name
        assert restored.join_keys == entity.join_keys
        assert restored.tags == entity.tags


class TestSource:
    """Tests for Source class."""

    def test_create_streaming_source(self) -> None:
        source = Source(
            name="txn_stream",
            source_type=SourceType.REDPANDA,
            config={"bootstrap_servers": "localhost:9092"},
        )
        assert source.is_streaming
        assert not source.is_batch

    def test_create_batch_source(self) -> None:
        source = Source(
            name="historical",
            source_type=SourceType.PARQUET,
            config={"path": "/data/txns"},
        )
        assert source.is_batch
        assert not source.is_streaming

    def test_source_serialization(self) -> None:
        source = Source(
            name="test",
            source_type=SourceType.KAFKA,
            config={"bootstrap_servers": "localhost:9092"},
        )
        data = source.to_dict()
        restored = Source.from_dict(data)
        assert restored.name == source.name
        assert restored.source_type == source.source_type


class TestFeatureView:
    """Tests for FeatureView class."""

    def test_create_feature_view(self, customer_entity, transaction_source) -> None:
        fv = FeatureView(
            name="test_features",
            entities=[customer_entity],
            source=transaction_source,
            features=[Feature(name="count", dtype="int")],
        )
        assert fv.name == "test_features"
        assert fv.feature_names == ["count"]
        assert fv.join_keys == ["customer_id"]

    def test_feature_view_requires_name(self, customer_entity, transaction_source) -> None:
        with pytest.raises(ValueError, match="name cannot be empty"):
            FeatureView(name="", entities=[customer_entity], source=transaction_source)

    def test_feature_view_requires_entities(self, transaction_source) -> None:
        with pytest.raises(ValueError, match="at least one entity"):
            FeatureView(name="test", entities=[], source=transaction_source)

    def test_feature_view_serialization(self, sample_feature_view) -> None:
        data = sample_feature_view.to_dict()
        restored = FeatureView.from_dict(data)
        assert restored.name == sample_feature_view.name
        assert len(restored.features) == len(sample_feature_view.features)

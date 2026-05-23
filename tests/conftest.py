"""Shared test fixtures for the feature store test suite."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any, Generator

import pytest

from src.feature_store.entity import Entity
from src.feature_store.feature_view import Feature, FeatureView
from src.feature_store.source import Source, SourceType


@pytest.fixture
def customer_entity() -> Entity:
    """Create a test customer entity."""
    return Entity(
        name="customer",
        join_keys=["customer_id"],
        description="Test customer entity",
    )


@pytest.fixture
def transaction_source() -> Source:
    """Create a test transaction source."""
    return Source(
        name="test_transactions",
        source_type=SourceType.REDPANDA,
        config={"bootstrap_servers": "localhost:9092", "topic": "test_txn"},
        schema={"customer_id": "str", "amount": "float", "event_time": "str"},
    )


@pytest.fixture
def sample_feature_view(customer_entity: Entity, transaction_source: Source) -> FeatureView:
    """Create a test feature view."""
    return FeatureView(
        name="test_customer_features",
        entities=[customer_entity],
        source=transaction_source,
        features=[
            Feature(name="txn_count", dtype="int"),
            Feature(name="txn_amount_sum", dtype="float"),
            Feature(name="txn_amount_avg", dtype="float"),
        ],
        ttl=timedelta(hours=1),
    )


@pytest.fixture
def sample_features() -> dict[str, Any]:
    """Create sample feature values."""
    return {
        "txn_count": 15,
        "txn_amount_sum": 1250.50,
        "txn_amount_avg": 83.37,
        "seconds_since_last": 120.5,
        "amount_zscore": 1.2,
    }


@pytest.fixture
def sample_records() -> list[dict[str, Any]]:
    """Create a batch of sample records for testing."""
    return [
        {
            "entity_key": f"cust_{i}",
            "event_time": (datetime.utcnow() - timedelta(minutes=i)).isoformat(),
            "txn_count": 10 + i,
            "txn_amount_sum": 100.0 * (i + 1),
            "txn_amount_avg": 100.0,
        }
        for i in range(20)
    ]


@pytest.fixture
def feature_schema() -> dict[str, str]:
    """Create a sample feature schema."""
    return {
        "txn_count": "int",
        "txn_amount_sum": "float",
        "txn_amount_avg": "float",
        "seconds_since_last": "float",
        "amount_zscore": "float",
    }

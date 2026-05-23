"""Merchant feature definitions for fraud detection.

Features aggregated at the merchant level to identify suspicious merchants.
"""

from __future__ import annotations

from src.feature_store.entity import Entity
from src.feature_store.feature_view import Feature, FeatureView
from src.feature_store.source import Source, SourceType
from src.sdk.decorators import feature

# Entity
merchant_entity = Entity(
    name="merchant",
    join_keys=["merchant_id"],
    description="A merchant that processes transactions",
    tags={"domain": "fraud"},
)

# Source
transaction_stream = Source(
    name="transaction_events_merchant",
    source_type=SourceType.REDPANDA,
    config={
        "bootstrap_servers": "localhost:9092",
        "topic": "transactions",
        "group_id": "feature-store-merchant",
    },
    schema={
        "merchant_id": "str",
        "customer_id": "str",
        "amount": "float",
        "event_time": "str",
    },
    timestamp_field="event_time",
)

# Feature View
merchant_features = FeatureView(
    name="merchant_features",
    entities=[merchant_entity],
    source=transaction_stream,
    features=[
        Feature(name="txn_count_1h", dtype="int", description="Transactions received in 1 hour"),
        Feature(name="txn_count_24h", dtype="int", description="Transactions received in 24 hours"),
        Feature(name="unique_customers_1h", dtype="int", description="Unique customers in 1 hour"),
        Feature(name="avg_amount_1h", dtype="float", description="Average transaction amount in 1 hour"),
        Feature(name="total_amount_24h", dtype="float", description="Total volume in 24 hours"),
        Feature(name="chargeback_rate_7d", dtype="float", description="Chargeback rate in 7 days"),
        Feature(name="decline_rate_1h", dtype="float", description="Decline rate in 1 hour"),
        Feature(name="fraud_rate_30d", dtype="float", description="Historical fraud rate"),
    ],
    description="Merchant-level features for fraud detection",
    tags={"domain": "fraud", "tier": "realtime"},
)


@feature(
    name="merchant_txn_velocity",
    entity="merchant",
    description="Transaction velocity (count per minute) for the merchant",
    dtype="float",
    tags={"window": "5m"},
)
def compute_merchant_velocity(events):
    """Compute transactions per minute for each merchant."""
    from pyspark.sql import functions as F
    return events.groupBy(
        "merchant_id",
        F.window("event_time", "5 minutes"),
    ).agg(
        (F.count(F.lit(1)) / 5.0).alias("merchant_txn_velocity")
    )


@feature(
    name="merchant_unique_customers_1h",
    entity="merchant",
    description="Number of unique customers transacting with merchant in 1 hour",
    dtype="int",
    tags={"window": "1h"},
)
def compute_unique_customers(events):
    """Count unique customers per merchant in 1-hour window."""
    from pyspark.sql import functions as F
    return events.groupBy(
        "merchant_id",
        F.window("event_time", "1 hour"),
    ).agg(
        F.countDistinct("customer_id").alias("merchant_unique_customers_1h")
    )

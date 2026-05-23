"""Customer feature definitions for fraud detection.

Defines real-time and batch features computed from customer transaction data.
"""

from __future__ import annotations

from src.feature_store.entity import Entity
from src.feature_store.feature_view import Feature, FeatureView
from src.feature_store.source import Source, SourceType
from src.sdk.decorators import feature

# Entity definition
customer_entity = Entity(
    name="customer",
    join_keys=["customer_id"],
    description="A customer who initiates transactions",
    tags={"domain": "fraud", "team": "risk"},
)

# Source definition
transaction_stream = Source(
    name="transaction_events",
    source_type=SourceType.REDPANDA,
    config={
        "bootstrap_servers": "localhost:9092",
        "topic": "transactions",
        "group_id": "feature-store-customer",
    },
    schema={
        "customer_id": "str",
        "amount": "float",
        "merchant_id": "str",
        "transaction_type": "str",
        "event_time": "str",
    },
    timestamp_field="event_time",
)

# Feature View
customer_transaction_features = FeatureView(
    name="customer_transaction_features",
    entities=[customer_entity],
    source=transaction_stream,
    features=[
        Feature(name="txn_count_1m", dtype="int", description="Transaction count in 1 minute"),
        Feature(name="txn_count_5m", dtype="int", description="Transaction count in 5 minutes"),
        Feature(name="txn_count_1h", dtype="int", description="Transaction count in 1 hour"),
        Feature(name="txn_count_24h", dtype="int", description="Transaction count in 24 hours"),
        Feature(name="txn_amount_sum_1h", dtype="float", description="Total amount in 1 hour"),
        Feature(name="txn_amount_avg_1h", dtype="float", description="Average amount in 1 hour"),
        Feature(name="txn_amount_max_1h", dtype="float", description="Max single transaction in 1 hour"),
        Feature(name="seconds_since_last_txn", dtype="float", description="Time since last transaction"),
        Feature(name="amount_zscore", dtype="float", description="Z-score of transaction amount"),
        Feature(name="unique_merchants_1h", dtype="int", description="Unique merchants in 1 hour"),
    ],
    description="Real-time customer transaction features for fraud scoring",
    tags={"domain": "fraud", "tier": "realtime"},
)


# Decorated feature definitions for DSL usage
@feature(
    name="txn_count_1h",
    entity="customer",
    description="Number of transactions in the last hour",
    dtype="int",
    tags={"window": "1h"},
)
def compute_txn_count_1h(events):
    """Count transactions in 1-hour window."""
    from pyspark.sql import functions as F
    return events.groupBy(
        "customer_id",
        F.window("event_time", "1 hour"),
    ).agg(F.count(F.lit(1)).alias("txn_count_1h"))


@feature(
    name="txn_amount_sum_1h",
    entity="customer",
    description="Sum of transaction amounts in the last hour",
    dtype="float",
    tags={"window": "1h"},
)
def compute_txn_amount_sum_1h(events):
    """Sum transaction amounts in 1-hour window."""
    from pyspark.sql import functions as F
    return events.groupBy(
        "customer_id",
        F.window("event_time", "1 hour"),
    ).agg(F.sum("amount").alias("txn_amount_sum_1h"))


@feature(
    name="amount_zscore",
    entity="customer",
    description="Z-score of transaction amount relative to customer history",
    dtype="float",
    dependencies=["txn_amount_avg_1h"],
)
def compute_amount_zscore(events):
    """Compute z-score of current amount vs rolling history."""
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    w = Window.partitionBy("customer_id").orderBy("event_time").rowsBetween(-100, -1)
    mean_col = F.avg("amount").over(w)
    std_col = F.stddev("amount").over(w)

    return events.withColumn(
        "amount_zscore",
        F.when(std_col > 0, (F.col("amount") - mean_col) / std_col).otherwise(0.0),
    )

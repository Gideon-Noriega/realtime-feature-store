"""Transaction-level feature definitions for fraud detection.

Features computed at the individual transaction level for real-time scoring.
"""

from __future__ import annotations

from src.feature_store.entity import Entity
from src.feature_store.feature_view import Feature, FeatureView
from src.feature_store.source import Source, SourceType
from src.sdk.decorators import feature

# Entity
transaction_entity = Entity(
    name="transaction",
    join_keys=["transaction_id"],
    description="An individual financial transaction",
    tags={"domain": "fraud"},
)

# Source
transaction_stream = Source(
    name="transaction_events",
    source_type=SourceType.REDPANDA,
    config={
        "bootstrap_servers": "localhost:9092",
        "topic": "transactions",
        "group_id": "feature-store-transaction",
    },
    schema={
        "transaction_id": "str",
        "customer_id": "str",
        "merchant_id": "str",
        "amount": "float",
        "currency": "str",
        "transaction_type": "str",
        "channel": "str",
        "event_time": "str",
    },
    timestamp_field="event_time",
)

# Feature View
transaction_features = FeatureView(
    name="transaction_features",
    entities=[transaction_entity],
    source=transaction_stream,
    features=[
        Feature(name="amount", dtype="float", description="Transaction amount"),
        Feature(name="is_international", dtype="bool", description="Cross-border transaction flag"),
        Feature(name="is_high_risk_mcc", dtype="bool", description="High-risk merchant category"),
        Feature(name="amount_to_avg_ratio", dtype="float", description="Amount / customer avg ratio"),
        Feature(name="time_of_day_hour", dtype="int", description="Hour of day (0-23)"),
        Feature(name="is_weekend", dtype="bool", description="Weekend transaction flag"),
        Feature(name="channel_risk_score", dtype="float", description="Risk score by channel"),
    ],
    description="Transaction-level features for real-time fraud scoring",
    tags={"domain": "fraud", "tier": "realtime"},
)


@feature(
    name="amount_to_avg_ratio",
    entity="transaction",
    description="Ratio of transaction amount to customer average",
    dtype="float",
)
def compute_amount_to_avg_ratio(events):
    """Compute ratio of current amount to customer historical average."""
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    w = Window.partitionBy("customer_id").orderBy("event_time").rowsBetween(-1000, -1)
    avg_amount = F.avg("amount").over(w)

    return events.withColumn(
        "amount_to_avg_ratio",
        F.when(avg_amount > 0, F.col("amount") / avg_amount).otherwise(1.0),
    )


@feature(
    name="channel_risk_score",
    entity="transaction",
    description="Risk score based on transaction channel",
    dtype="float",
)
def compute_channel_risk_score(events):
    """Map channels to risk scores."""
    from pyspark.sql import functions as F

    return events.withColumn(
        "channel_risk_score",
        F.when(F.col("channel") == "online", 0.7)
        .when(F.col("channel") == "mobile", 0.5)
        .when(F.col("channel") == "pos", 0.3)
        .when(F.col("channel") == "atm", 0.6)
        .otherwise(0.5),
    )

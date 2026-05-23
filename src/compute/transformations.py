"""Reusable transformation functions for feature computation.

Provides window aggregation functions that work with Spark DataFrames
for consistency between streaming and batch engines.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


class WindowDuration(Enum):
    """Standard window durations for aggregations."""

    ONE_MINUTE = "1 minute"
    FIVE_MINUTES = "5 minutes"
    ONE_HOUR = "1 hour"
    TWENTY_FOUR_HOURS = "24 hours"


@dataclass
class WindowSpec:
    """Specification for a window aggregation."""

    partition_by: list[str]
    order_by: str = "event_time"
    duration: WindowDuration = WindowDuration.ONE_HOUR
    slide: str | None = None


def count_window(
    df: DataFrame,
    partition_col: str,
    timestamp_col: str = "event_time",
    window_duration: str = "1 hour",
    slide_duration: str | None = None,
    alias: str = "count",
) -> DataFrame:
    """Count events within a time window."""
    slide = slide_duration or window_duration
    windowed = df.groupBy(
        F.col(partition_col),
        F.window(F.col(timestamp_col), window_duration, slide),
    ).agg(F.count(F.lit(1)).alias(alias))

    return windowed.select(
        F.col(partition_col),
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        F.col(alias),
    )


def sum_window(
    df: DataFrame,
    value_col: str,
    partition_col: str,
    timestamp_col: str = "event_time",
    window_duration: str = "1 hour",
    slide_duration: str | None = None,
    alias: str | None = None,
) -> DataFrame:
    """Sum values within a time window."""
    output_alias = alias or f"sum_{value_col}"
    slide = slide_duration or window_duration
    windowed = df.groupBy(
        F.col(partition_col),
        F.window(F.col(timestamp_col), window_duration, slide),
    ).agg(F.sum(F.col(value_col)).alias(output_alias))

    return windowed.select(
        F.col(partition_col),
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        F.col(output_alias),
    )


def avg_window(
    df: DataFrame,
    value_col: str,
    partition_col: str,
    timestamp_col: str = "event_time",
    window_duration: str = "1 hour",
    slide_duration: str | None = None,
    alias: str | None = None,
) -> DataFrame:
    """Average values within a time window."""
    output_alias = alias or f"avg_{value_col}"
    slide = slide_duration or window_duration
    windowed = df.groupBy(
        F.col(partition_col),
        F.window(F.col(timestamp_col), window_duration, slide),
    ).agg(F.avg(F.col(value_col)).alias(output_alias))

    return windowed.select(
        F.col(partition_col),
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        F.col(output_alias),
    )


def zscore_window(
    df: DataFrame,
    value_col: str,
    partition_col: str,
    timestamp_col: str = "event_time",
    window_rows: int = 100,
    alias: str | None = None,
) -> DataFrame:
    """Calculate Z-score within a row-based window (for anomaly detection)."""
    output_alias = alias or f"zscore_{value_col}"
    w = (
        Window.partitionBy(partition_col)
        .orderBy(timestamp_col)
        .rowsBetween(-window_rows, -1)
    )

    mean_col = F.avg(F.col(value_col)).over(w)
    stddev_col = F.stddev(F.col(value_col)).over(w)

    return df.withColumn(
        output_alias,
        F.when(
            stddev_col > 0,
            (F.col(value_col) - mean_col) / stddev_col,
        ).otherwise(0.0),
    )


def time_since_last(
    df: DataFrame,
    partition_col: str,
    timestamp_col: str = "event_time",
    alias: str = "seconds_since_last",
) -> DataFrame:
    """Calculate time since the previous event for each entity."""
    w = Window.partitionBy(partition_col).orderBy(timestamp_col)
    prev_ts = F.lag(F.col(timestamp_col)).over(w)

    return df.withColumn(
        alias,
        F.when(
            prev_ts.isNotNull(),
            F.unix_timestamp(F.col(timestamp_col)) - F.unix_timestamp(prev_ts),
        ).otherwise(None),
    )


def rate_of_change(
    df: DataFrame,
    value_col: str,
    partition_col: str,
    timestamp_col: str = "event_time",
    alias: str | None = None,
) -> DataFrame:
    """Calculate rate of change between consecutive values."""
    output_alias = alias or f"rate_{value_col}"
    w = Window.partitionBy(partition_col).orderBy(timestamp_col)

    prev_val = F.lag(F.col(value_col)).over(w)
    prev_ts = F.lag(F.col(timestamp_col)).over(w)

    time_diff = F.unix_timestamp(F.col(timestamp_col)) - F.unix_timestamp(prev_ts)

    return df.withColumn(
        output_alias,
        F.when(
            (prev_val.isNotNull()) & (time_diff > 0),
            (F.col(value_col) - prev_val) / time_diff,
        ).otherwise(0.0),
    )


TRANSFORMATION_REGISTRY: dict[str, Callable[..., DataFrame]] = {
    "count": count_window,
    "sum": sum_window,
    "avg": avg_window,
    "zscore": zscore_window,
    "time_since_last": time_since_last,
    "rate_of_change": rate_of_change,
}

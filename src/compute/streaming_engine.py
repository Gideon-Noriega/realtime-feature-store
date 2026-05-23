"""Spark Structured Streaming engine for real-time feature computation.

Consumes events from Redpanda/Kafka topics, applies window aggregations,
and materializes results to the online store.
"""

from __future__ import annotations

from typing import Any, Callable

import structlog
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import StructType

from src.compute.transformations import (
    TRANSFORMATION_REGISTRY,
    WindowDuration,
)

logger = structlog.get_logger()


class StreamingEngineConfig:
    """Configuration for the streaming engine."""

    def __init__(
        self,
        app_name: str = "feature-store-streaming",
        bootstrap_servers: str = "localhost:9092",
        checkpoint_location: str = "/tmp/feature-store-checkpoints",
        trigger_interval: str = "10 seconds",
        output_mode: str = "update",
        max_offsets_per_trigger: int = 10000,
    ) -> None:
        self.app_name = app_name
        self.bootstrap_servers = bootstrap_servers
        self.checkpoint_location = checkpoint_location
        self.trigger_interval = trigger_interval
        self.output_mode = output_mode
        self.max_offsets_per_trigger = max_offsets_per_trigger


class StreamingEngine:
    """Spark Structured Streaming engine for real-time feature computation.

    Supports multiple window sizes (1m, 5m, 1h, 24h) and custom
    transformation functions applied to streaming data.
    """

    def __init__(self, config: StreamingEngineConfig | None = None) -> None:
        self.config = config or StreamingEngineConfig()
        self._spark: SparkSession | None = None
        self._queries: dict[str, StreamingQuery] = {}

    @property
    def spark(self) -> SparkSession:
        """Get or create SparkSession."""
        if self._spark is None:
            self._spark = (
                SparkSession.builder.appName(self.config.app_name)
                .config("spark.sql.streaming.schemaInference", "true")
                .config(
                    "spark.jars.packages",
                    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
                )
                .getOrCreate()
            )
        return self._spark

    def read_stream(
        self,
        topic: str,
        schema: StructType | None = None,
        starting_offsets: str = "latest",
    ) -> DataFrame:
        """Create a streaming DataFrame from a Kafka/Redpanda topic."""
        reader = (
            self.spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", self.config.bootstrap_servers)
            .option("subscribe", topic)
            .option("startingOffsets", starting_offsets)
            .option("maxOffsetsPerTrigger", self.config.max_offsets_per_trigger)
        )

        df = reader.load()
        parsed = df.selectExpr(
            "CAST(key AS STRING)", "CAST(value AS STRING)", "timestamp"
        )

        if schema:
            parsed = parsed.select(
                F.col("key"),
                F.from_json(F.col("value"), schema).alias("data"),
                F.col("timestamp").alias("kafka_timestamp"),
            ).select("key", "data.*", "kafka_timestamp")

        return parsed

    def compute_window_features(
        self,
        df: DataFrame,
        partition_col: str,
        timestamp_col: str,
        aggregations: list[dict[str, Any]],
        window_durations: list[str] | None = None,
    ) -> dict[str, DataFrame]:
        """Compute window aggregations at multiple time scales."""
        if window_durations is None:
            window_durations = [wd.value for wd in WindowDuration]

        results: dict[str, DataFrame] = {}

        for duration in window_durations:
            agg_exprs = []
            for agg in aggregations:
                agg_type = agg["type"]
                col_name = agg.get("column", "amount")
                alias_name = agg.get("alias", f"{agg_type}_{col_name}")

                if agg_type == "count":
                    agg_exprs.append(F.count(F.lit(1)).alias(alias_name))
                elif agg_type == "sum":
                    agg_exprs.append(F.sum(F.col(col_name)).alias(alias_name))
                elif agg_type == "avg":
                    agg_exprs.append(F.avg(F.col(col_name)).alias(alias_name))
                elif agg_type == "max":
                    agg_exprs.append(F.max(F.col(col_name)).alias(alias_name))
                elif agg_type == "min":
                    agg_exprs.append(F.min(F.col(col_name)).alias(alias_name))
                elif agg_type == "stddev":
                    agg_exprs.append(F.stddev(F.col(col_name)).alias(alias_name))

            windowed = df.withWatermark(timestamp_col, duration).groupBy(
                F.col(partition_col),
                F.window(F.col(timestamp_col), duration),
            ).agg(*agg_exprs)

            select_cols = [
                F.col(partition_col),
                F.col("window.start").alias("window_start"),
                F.col("window.end").alias("window_end"),
            ]
            for agg in aggregations:
                col_name = agg.get("column", "amount")
                alias_name = agg.get("alias", f"{agg['type']}_{col_name}")
                select_cols.append(F.col(alias_name))

            results[duration] = windowed.select(*select_cols)

        return results

    def start_query(
        self,
        df: DataFrame,
        query_name: str,
        output_fn: Callable[[DataFrame, int], None] | None = None,
        checkpoint_suffix: str = "",
    ) -> StreamingQuery:
        """Start a streaming query with foreachBatch output."""
        checkpoint_path = (
            f"{self.config.checkpoint_location}/{query_name}{checkpoint_suffix}"
        )

        def default_output(batch_df: DataFrame, batch_id: int) -> None:
            count = batch_df.count()
            logger.info(
                "streaming_batch",
                query=query_name,
                batch_id=batch_id,
                records=count,
            )

        handler = output_fn or default_output

        query = (
            df.writeStream.queryName(query_name)
            .foreachBatch(handler)
            .option("checkpointLocation", checkpoint_path)
            .trigger(processingTime=self.config.trigger_interval)
            .outputMode(self.config.output_mode)
            .start()
        )

        self._queries[query_name] = query
        logger.info("started_streaming_query", name=query_name)
        return query

    def stop_query(self, query_name: str) -> None:
        """Stop a running streaming query."""
        if query_name in self._queries:
            self._queries[query_name].stop()
            del self._queries[query_name]
            logger.info("stopped_streaming_query", name=query_name)

    def stop_all(self) -> None:
        """Stop all running queries."""
        for name in list(self._queries.keys()):
            self.stop_query(name)

    def get_query_status(self) -> dict[str, dict[str, Any]]:
        """Get status of all running queries."""
        status: dict[str, dict[str, Any]] = {}
        for name, query in self._queries.items():
            status[name] = {
                "is_active": query.isActive,
                "last_progress": query.lastProgress,
            }
        return status

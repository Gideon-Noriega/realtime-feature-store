"""Batch computation engine for historical feature backfills.

Uses Spark batch processing for large-scale feature computation
from offline data sources (Parquet, databases).
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Callable

import structlog
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.compute.transformations import TRANSFORMATION_REGISTRY

logger = structlog.get_logger()


class BatchEngineConfig:
    """Configuration for the batch engine."""

    def __init__(
        self,
        app_name: str = "feature-store-batch",
        parallelism: int = 200,
        shuffle_partitions: int = 200,
        output_path: str = "/data/offline_store",
    ) -> None:
        self.app_name = app_name
        self.parallelism = parallelism
        self.shuffle_partitions = shuffle_partitions
        self.output_path = output_path


class BatchEngine:
    """Spark batch engine for historical feature computation and backfills.

    Supports reading from multiple source types, applying transformations,
    and writing results to the offline store.
    """

    def __init__(self, config: BatchEngineConfig | None = None) -> None:
        self.config = config or BatchEngineConfig()
        self._spark: SparkSession | None = None

    @property
    def spark(self) -> SparkSession:
        """Get or create SparkSession."""
        if self._spark is None:
            self._spark = (
                SparkSession.builder.appName(self.config.app_name)
                .config("spark.default.parallelism", self.config.parallelism)
                .config(
                    "spark.sql.shuffle.partitions", self.config.shuffle_partitions
                )
                .getOrCreate()
            )
        return self._spark

    def read_source(
        self,
        source_type: str,
        path: str | None = None,
        connection_string: str | None = None,
        table: str | None = None,
        query: str | None = None,
        options: dict[str, str] | None = None,
    ) -> DataFrame:
        """Read data from a batch source.

        Args:
            source_type: Type of source (parquet, csv, postgres).
            path: File path for parquet/csv sources.
            connection_string: JDBC URL for database sources.
            table: Table name for database sources.
            query: SQL query for database sources.
            options: Additional reader options.

        Returns:
            Spark DataFrame.
        """
        opts = options or {}

        if source_type == "parquet":
            return self.spark.read.options(**opts).parquet(path or "")
        elif source_type == "csv":
            return self.spark.read.options(**opts).option("header", "true").csv(path or "")
        elif source_type == "postgres":
            reader = self.spark.read.format("jdbc").option("url", connection_string or "")
            if query:
                reader = reader.option("query", query)
            elif table:
                reader = reader.option("dbtable", table)
            return reader.options(**opts).load()
        else:
            raise ValueError(f"Unsupported source type: {source_type}")

    def compute_features(
        self,
        df: DataFrame,
        feature_view_name: str,
        partition_col: str,
        timestamp_col: str,
        transformations: list[dict[str, Any]],
    ) -> DataFrame:
        """Apply transformations to compute features.

        Args:
            df: Input DataFrame.
            feature_view_name: Name for output identification.
            partition_col: Entity column.
            timestamp_col: Event time column.
            transformations: List of transformation specs.

        Returns:
            DataFrame with computed features.
        """
        result = df

        for transform in transformations:
            transform_type = transform["type"]
            transform_fn = TRANSFORMATION_REGISTRY.get(transform_type)

            if transform_fn is None:
                logger.warning("unknown_transformation", type=transform_type)
                continue

            kwargs = {k: v for k, v in transform.items() if k != "type"}
            kwargs.setdefault("partition_col", partition_col)
            kwargs.setdefault("timestamp_col", timestamp_col)
            result = transform_fn(result, **kwargs)

        logger.info("computed_features", feature_view=feature_view_name)
        return result

    def backfill(
        self,
        source_df: DataFrame,
        feature_view_name: str,
        partition_col: str,
        timestamp_col: str,
        transformations: list[dict[str, Any]],
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        output_path: str | None = None,
    ) -> int:
        """Run a full backfill for a feature view.

        Args:
            source_df: Source data DataFrame.
            feature_view_name: Feature view name.
            partition_col: Entity column.
            timestamp_col: Event time column.
            transformations: Transformation specifications.
            start_time: Optional start of backfill window.
            end_time: Optional end of backfill window.
            output_path: Output path override.

        Returns:
            Number of records materialized.
        """
        filtered = source_df
        if start_time:
            filtered = filtered.filter(F.col(timestamp_col) >= start_time)
        if end_time:
            filtered = filtered.filter(F.col(timestamp_col) <= end_time)

        features_df = self.compute_features(
            filtered, feature_view_name, partition_col, timestamp_col, transformations
        )

        path = output_path or f"{self.config.output_path}/{feature_view_name}"
        features_df.write.mode("overwrite").partitionBy("window_start").parquet(path)

        count = features_df.count()
        logger.info(
            "backfill_complete",
            feature_view=feature_view_name,
            records=count,
            path=path,
        )
        return count

    def stop(self) -> None:
        """Stop the Spark session."""
        if self._spark:
            self._spark.stop()
            self._spark = None

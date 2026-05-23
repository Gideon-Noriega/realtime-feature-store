"""Offline feature store for historical feature retrieval and training data generation.

Uses Parquet files organized by feature view and date for efficient time-travel queries.
"""

from __future__ import annotations

import os
from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import structlog

logger = structlog.get_logger()


class OfflineStoreConfig:
    """Configuration for the offline store."""

    def __init__(
        self,
        base_path: str = "/data/offline_store",
        file_format: str = "parquet",
        partition_by: str = "date",
    ) -> None:
        self.base_path = base_path
        self.file_format = file_format
        self.partition_by = partition_by


class OfflineStore:
    """Parquet-backed offline feature store for historical features and training data.

    Features are stored in date-partitioned Parquet files for efficient
    point-in-time joins and time-travel queries.
    """

    def __init__(self, config: OfflineStoreConfig | None = None) -> None:
        self.config = config or OfflineStoreConfig()
        Path(self.config.base_path).mkdir(parents=True, exist_ok=True)

    def _get_partition_path(self, feature_view: str, dt: datetime) -> Path:
        """Get the partition path for a given feature view and date."""
        date_str = dt.strftime("%Y-%m-%d")
        return Path(self.config.base_path) / feature_view / f"date={date_str}"

    def write_features(
        self,
        feature_view: str,
        entity_key: str,
        features: dict[str, Any],
        event_time: datetime | None = None,
    ) -> None:
        """Write features to the offline store.

        Args:
            feature_view: Name of the feature view.
            entity_key: Entity identifier.
            features: Feature name -> value mapping.
            event_time: Timestamp for the feature values.
        """
        event_time = event_time or datetime.utcnow()
        partition_path = self._get_partition_path(feature_view, event_time)
        partition_path.mkdir(parents=True, exist_ok=True)

        record = {
            "entity_key": entity_key,
            "event_time": event_time.isoformat(),
            **features,
        }

        df = pd.DataFrame([record])
        file_path = partition_path / f"{entity_key}_{event_time.strftime('%H%M%S')}.parquet"
        df.to_parquet(file_path, index=False)

        logger.debug("wrote_offline_features", feature_view=feature_view, path=str(file_path))

    def write_batch(
        self,
        feature_view: str,
        df: pd.DataFrame,
        entity_column: str = "entity_key",
        timestamp_column: str = "event_time",
    ) -> int:
        """Write a batch of features to the offline store.

        Args:
            feature_view: Name of the feature view.
            df: DataFrame with features to write.
            entity_column: Column containing entity keys.
            timestamp_column: Column containing event timestamps.

        Returns:
            Number of records written.
        """
        base_path = Path(self.config.base_path) / feature_view
        base_path.mkdir(parents=True, exist_ok=True)

        if timestamp_column in df.columns:
            df["_partition_date"] = pd.to_datetime(df[timestamp_column]).dt.strftime("%Y-%m-%d")
        else:
            df["_partition_date"] = datetime.utcnow().strftime("%Y-%m-%d")

        total_written = 0
        for date_val, group in df.groupby("_partition_date"):
            partition_path = base_path / f"date={date_val}"
            partition_path.mkdir(parents=True, exist_ok=True)

            output_df = group.drop(columns=["_partition_date"])
            file_path = partition_path / f"batch_{datetime.utcnow().strftime('%H%M%S%f')}.parquet"
            output_df.to_parquet(file_path, index=False)
            total_written += len(output_df)

        logger.info("wrote_offline_batch", feature_view=feature_view, records=total_written)
        return total_written

    def get_historical_features(
        self,
        feature_view: str,
        entity_keys: list[str] | None = None,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        feature_names: list[str] | None = None,
    ) -> pd.DataFrame:
        """Retrieve historical features from the offline store.

        Args:
            feature_view: Name of the feature view.
            entity_keys: Optional filter by entity keys.
            start_time: Optional start of time range.
            end_time: Optional end of time range.
            feature_names: Optional list of features to return.

        Returns:
            DataFrame with historical features.
        """
        base_path = Path(self.config.base_path) / feature_view

        if not base_path.exists():
            return pd.DataFrame()

        parquet_files = list(base_path.rglob("*.parquet"))
        if not parquet_files:
            return pd.DataFrame()

        dfs = []
        for f in parquet_files:
            try:
                df = pd.read_parquet(f)
                dfs.append(df)
            except Exception as e:
                logger.warning("failed_to_read_parquet", path=str(f), error=str(e))

        if not dfs:
            return pd.DataFrame()

        result = pd.concat(dfs, ignore_index=True)

        if entity_keys:
            result = result[result["entity_key"].isin(entity_keys)]

        if "event_time" in result.columns:
            result["event_time"] = pd.to_datetime(result["event_time"])
            if start_time:
                result = result[result["event_time"] >= start_time]
            if end_time:
                result = result[result["event_time"] <= end_time]

        if feature_names:
            columns = ["entity_key", "event_time"] + [
                c for c in feature_names if c in result.columns
            ]
            result = result[columns]

        return result.sort_values("event_time", ascending=False).reset_index(drop=True)

    def get_training_data(
        self,
        feature_view: str,
        entity_df: pd.DataFrame,
        entity_column: str = "entity_key",
        timestamp_column: str = "event_time",
    ) -> pd.DataFrame:
        """Generate point-in-time correct training data.

        Performs a point-in-time join between the entity DataFrame (with labels)
        and the offline feature store.

        Args:
            feature_view: Name of the feature view.
            entity_df: DataFrame with entities and timestamps.
            entity_column: Column name for entity keys.
            timestamp_column: Column name for event timestamps.

        Returns:
            DataFrame with features joined at the correct point in time.
        """
        historical = self.get_historical_features(feature_view)

        if historical.empty:
            return entity_df

        entity_df[timestamp_column] = pd.to_datetime(entity_df[timestamp_column])
        historical["event_time"] = pd.to_datetime(historical["event_time"])

        result = pd.merge_asof(
            entity_df.sort_values(timestamp_column),
            historical.sort_values("event_time"),
            left_on=timestamp_column,
            right_on="event_time",
            left_by=entity_column,
            right_by="entity_key",
            direction="backward",
        )

        return result

    def get_feature_stats(self, feature_view: str) -> dict[str, Any]:
        """Get basic statistics for features in the offline store."""
        df = self.get_historical_features(feature_view)
        if df.empty:
            return {}

        numeric_cols = df.select_dtypes(include=["number"]).columns.tolist()
        stats: dict[str, Any] = {}
        for col in numeric_cols:
            stats[col] = {
                "count": int(df[col].count()),
                "mean": float(df[col].mean()),
                "std": float(df[col].std()),
                "min": float(df[col].min()),
                "max": float(df[col].max()),
            }
        return stats

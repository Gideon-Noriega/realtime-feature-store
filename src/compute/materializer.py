"""Materializer: bridges compute engines to online/offline stores.

Handles the process of taking computed features and writing them
to the appropriate stores with proper error handling and metrics.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any

import structlog
from pyspark.sql import DataFrame, Row

from src.feature_store.online_store import OnlineStore, OnlineStoreConfig
from src.feature_store.offline_store import OfflineStore, OfflineStoreConfig

logger = structlog.get_logger()


@dataclass
class MaterializerConfig:
    """Configuration for the materializer."""

    redis_url: str = "redis://localhost:6379"
    offline_store_path: str = "/data/offline_store"
    batch_size: int = 500
    default_ttl_seconds: int = 86400
    write_to_online: bool = True
    write_to_offline: bool = True


@dataclass
class MaterializationStats:
    """Statistics from a materialization run."""

    feature_view: str = ""
    records_processed: int = 0
    online_writes: int = 0
    offline_writes: int = 0
    errors: int = 0
    duration_seconds: float = 0.0
    started_at: str = ""


class Materializer:
    """Materializes computed features to online and offline stores.

    Used as the output handler for both streaming and batch engines
    to write features to Redis (online) and Parquet (offline).
    """

    def __init__(self, config: MaterializerConfig | None = None) -> None:
        self.config = config or MaterializerConfig()
        self._online_store: OnlineStore | None = None
        self._offline_store: OfflineStore | None = None
        self._stats: list[MaterializationStats] = []

    @property
    def online_store(self) -> OnlineStore:
        """Lazy-initialize online store."""
        if self._online_store is None:
            self._online_store = OnlineStore(
                OnlineStoreConfig(redis_url=self.config.redis_url)
            )
        return self._online_store

    @property
    def offline_store(self) -> OfflineStore:
        """Lazy-initialize offline store."""
        if self._offline_store is None:
            self._offline_store = OfflineStore(
                OfflineStoreConfig(base_path=self.config.offline_store_path)
            )
        return self._offline_store

    def materialize_batch(
        self,
        df: DataFrame,
        feature_view: str,
        entity_col: str,
        feature_cols: list[str] | None = None,
        ttl_seconds: int | None = None,
    ) -> MaterializationStats:
        """Materialize a Spark DataFrame batch to stores.

        This is designed to be used as a foreachBatch handler in
        Structured Streaming queries.

        Args:
            df: Spark DataFrame with computed features.
            feature_view: Name of the feature view.
            entity_col: Column containing entity keys.
            feature_cols: Columns to write as features (None = all non-entity cols).
            ttl_seconds: TTL for online store entries.

        Returns:
            Materialization statistics.
        """
        start = time.time()
        stats = MaterializationStats(
            feature_view=feature_view,
            started_at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        )

        rows = df.collect()
        stats.records_processed = len(rows)

        if not rows:
            stats.duration_seconds = time.time() - start
            return stats

        # Determine feature columns
        all_cols = df.columns
        if feature_cols is None:
            exclude = {entity_col, "window_start", "window_end", "event_time"}
            feature_cols = [c for c in all_cols if c not in exclude]

        # Write to online store in batches
        if self.config.write_to_online:
            entity_features: dict[str, dict[str, Any]] = {}
            for row in rows:
                entity_key = str(row[entity_col])
                features = {col: row[col] for col in feature_cols if col in row.asDict()}
                entity_features[entity_key] = features

                if len(entity_features) >= self.config.batch_size:
                    try:
                        self.online_store.write_features_batch(
                            feature_view, entity_features, ttl_seconds
                        )
                        stats.online_writes += len(entity_features)
                    except Exception as e:
                        logger.error("online_write_failed", error=str(e))
                        stats.errors += 1
                    entity_features = {}

            # Write remaining
            if entity_features:
                try:
                    self.online_store.write_features_batch(
                        feature_view, entity_features, ttl_seconds
                    )
                    stats.online_writes += len(entity_features)
                except Exception as e:
                    logger.error("online_write_failed", error=str(e))
                    stats.errors += 1

        # Write to offline store
        if self.config.write_to_offline:
            try:
                pandas_df = df.toPandas()
                written = self.offline_store.write_batch(
                    feature_view, pandas_df, entity_column=entity_col
                )
                stats.offline_writes = written
            except Exception as e:
                logger.error("offline_write_failed", error=str(e))
                stats.errors += 1

        stats.duration_seconds = time.time() - start
        self._stats.append(stats)

        logger.info(
            "materialization_complete",
            feature_view=feature_view,
            records=stats.records_processed,
            online=stats.online_writes,
            offline=stats.offline_writes,
            errors=stats.errors,
            duration_s=round(stats.duration_seconds, 2),
        )

        return stats

    def create_foreach_batch_handler(
        self,
        feature_view: str,
        entity_col: str,
        feature_cols: list[str] | None = None,
        ttl_seconds: int | None = None,
    ):
        """Create a foreachBatch handler function for streaming queries.

        Returns a callable suitable for use with DataFrame.writeStream.foreachBatch().
        """

        def handler(batch_df: DataFrame, batch_id: int) -> None:
            self.materialize_batch(
                batch_df, feature_view, entity_col, feature_cols, ttl_seconds
            )

        return handler

    def get_stats(self) -> list[MaterializationStats]:
        """Get all materialization statistics."""
        return self._stats

    def close(self) -> None:
        """Close all store connections."""
        if self._online_store:
            self._online_store.close()

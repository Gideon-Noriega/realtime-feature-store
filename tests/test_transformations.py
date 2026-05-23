"""Tests for transformation functions.

Note: These tests require PySpark. Mark as integration tests
since they need a SparkSession.
"""

from __future__ import annotations

import pytest

# These tests are marked as integration since they require PySpark
pytestmark = pytest.mark.integration


class TestTransformations:
    """Tests for window transformation functions."""

    @pytest.fixture
    def spark(self):
        """Create a test SparkSession."""
        from pyspark.sql import SparkSession
        spark = (
            SparkSession.builder
            .master("local[1]")
            .appName("test-transformations")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )
        yield spark
        spark.stop()

    def test_count_window(self, spark) -> None:
        from src.compute.transformations import count_window
        from pyspark.sql import functions as F

        data = [
            ("cust_1", "2024-01-01 10:00:00"),
            ("cust_1", "2024-01-01 10:05:00"),
            ("cust_1", "2024-01-01 10:30:00"),
            ("cust_2", "2024-01-01 10:00:00"),
        ]
        df = spark.createDataFrame(data, ["customer_id", "event_time"])
        df = df.withColumn("event_time", F.to_timestamp("event_time"))

        result = count_window(df, "customer_id", "event_time", "1 hour")
        counts = result.collect()
        assert len(counts) >= 1

    def test_sum_window(self, spark) -> None:
        from src.compute.transformations import sum_window
        from pyspark.sql import functions as F

        data = [
            ("cust_1", 100.0, "2024-01-01 10:00:00"),
            ("cust_1", 200.0, "2024-01-01 10:05:00"),
            ("cust_1", 50.0, "2024-01-01 10:30:00"),
        ]
        df = spark.createDataFrame(data, ["customer_id", "amount", "event_time"])
        df = df.withColumn("event_time", F.to_timestamp("event_time"))

        result = sum_window(df, "amount", "customer_id", "event_time", "1 hour")
        rows = result.collect()
        assert len(rows) >= 1

    def test_zscore_window(self, spark) -> None:
        from src.compute.transformations import zscore_window
        from pyspark.sql import functions as F

        data = [(f"cust_1", float(i), f"2024-01-01 10:{i:02d}:00") for i in range(20)]
        df = spark.createDataFrame(data, ["customer_id", "amount", "event_time"])
        df = df.withColumn("event_time", F.to_timestamp("event_time"))

        result = zscore_window(df, "amount", "customer_id", "event_time", window_rows=10)
        assert "zscore_amount" in result.columns

    def test_time_since_last(self, spark) -> None:
        from src.compute.transformations import time_since_last
        from pyspark.sql import functions as F

        data = [
            ("cust_1", "2024-01-01 10:00:00"),
            ("cust_1", "2024-01-01 10:05:00"),
            ("cust_1", "2024-01-01 10:15:00"),
        ]
        df = spark.createDataFrame(data, ["customer_id", "event_time"])
        df = df.withColumn("event_time", F.to_timestamp("event_time"))

        result = time_since_last(df, "customer_id", "event_time")
        assert "seconds_since_last" in result.columns
        rows = result.orderBy("event_time").collect()
        # First row should be None, second should be 300 seconds
        assert rows[0]["seconds_since_last"] is None
        assert rows[1]["seconds_since_last"] == 300

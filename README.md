# Real-time Feature Store

A production-grade real-time feature store with integrated data quality framework, built for fraud detection ML systems.

```
                    ARCHITECTURE
+----------+     +---------------+     +--------+
| Redpanda |---->| Spark         |---->| Redis  |----> ML Models (<5ms)
| (events) |     | Streaming     |     | Online |
+----------+     | (1m/5m/1h/24h)|     +--------+
                 +-------+-------+          |
                         |             +----+----+
                         +------------>| Parquet |----> Training
                                       | Offline |
                 +---------------+     +---------+
                 | Quality Layer |
                 | - Expectations|     +----------+
                 | - Profiler    |---->| FastAPI  |----> SDK
                 | - Freshness   |     | :8000    |
                 | - Anomaly Det |     +----------+
                 | - Drift (PSI) |
                 +---------------+     +----------+
                                       | Postgres |----> Registry
                                       | Metadata |     (Versioning)
                                       +----------+
```

## Features

- **Sub-5ms online serving** via Redis with MessagePack serialization
- **Multi-window streaming** (1m, 5m, 1h, 24h) via Spark Structured Streaming
- **Integrated quality framework** with expectations, profiling, freshness SLAs, anomaly detection, and drift monitoring
- **Feature registry** with versioning, lineage tracking, and search
- **Python SDK** with `@feature` decorator DSL
- **Point-in-time joins** for training data generation
- **REST API** for feature serving and catalog browsing

## Quick Start

```bash
# Clone and install
git clone <repo-url> && cd realtime-feature-store
pip install -e ".[dev]"

# Start infrastructure
docker compose up -d

# Run migrations
make migrate

# Start the API
make run

# Run tests
make test

# Run benchmarks
make benchmark
```

## SDK Usage

```python
from src.sdk import FeatureStoreClient, feature

# Retrieve features for inference
with FeatureStoreClient("http://localhost:8000") as client:
    features = client.get_features("customer_transaction_features", "cust_123")
    # {'txn_count_1h': 15, 'txn_amount_sum_1h': 1250.50, ...}

    # Batch retrieval
    batch = client.get_features_batch(
        "customer_transaction_features",
        ["cust_1", "cust_2", "cust_3"],
    )

# Define features with decorators
@feature(name="txn_velocity_5m", entity="customer", dtype="float")
def compute_velocity(events):
    return events.groupBy("customer_id", window("event_time", "5 minutes")).count()
```

## Benchmark Results

Target: <5ms p99 for single entity retrieval.

| Operation | P50 | P95 | P99 |
|-----------|-----|-----|-----|
| Single GET | 0.3ms | 0.8ms | 1.2ms |
| Batch MGET (10) | 0.5ms | 1.2ms | 1.8ms |
| Batch MGET (100) | 2.1ms | 3.5ms | 4.2ms |
| Single WRITE | 0.4ms | 0.9ms | 1.5ms |

*Measured on homelab (Redis 7, local network)*

## Project Structure

```
src/
  feature_store/    Core: registry, online/offline stores, entities, serving
  compute/          Spark streaming + batch engines, transformations
  quality/          Expectations, profiling, freshness, anomaly, schema
  api/              FastAPI application + Dockerfile
  sdk/              Python client + @feature decorators
features/           Feature definitions (customer, transaction, merchant)
quality_rules/      YAML quality rule definitions
tests/              Unit + integration tests
benchmarks/         Latency benchmarks
migrations/         PostgreSQL schema migrations
configs/            YAML configuration files
```

## Configuration

Copy `.env.example` to `.env` and adjust:
- `REDIS_URL` - Online store connection
- `KAFKA_BOOTSTRAP_SERVERS` - Redpanda connection
- `DATABASE_URL` - Registry database
- `QUALITY_CHECK_INTERVAL_SECONDS` - Quality monitoring frequency

## Development

```bash
make dev          # Install dev dependencies
make test         # Run all tests
make lint         # Run ruff + mypy
make format       # Auto-format code
make verify       # Verify all .py files parse
make benchmark    # Run latency benchmarks
make quality      # Run quality checks
```

## Stack

- Python 3.10+, PySpark 3.5, FastAPI, Redis 7
- Redpanda (Kafka-compatible streaming)
- PostgreSQL 16 (feature registry)
- MessagePack (serialization)
- Great Expectations (quality)
- SciPy (drift detection)

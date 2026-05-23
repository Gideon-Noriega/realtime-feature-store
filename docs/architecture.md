# Architecture

## System Overview

The Real-time Feature Store is designed for sub-5ms feature serving for fraud detection ML models. It combines streaming computation with integrated data quality monitoring.

## Component Diagram

```
+------------------+     +------------------+     +------------------+
|   Producers      |     |   Compute Layer  |     |   Serving Layer  |
|                  |     |                  |     |                  |
| Transaction Svc -+---->| Spark Streaming -+---->| Redis Online     |
| Payment Svc    -+---->| (1m/5m/1h/24h)  |     | Store (<5ms)     |
| Auth Svc       -+---->|                  |     |                  |
+------------------+     | Batch Engine   -+---->| Parquet Offline  |
        |                |                  |     | Store            |
        v                +--------+---------+     +--------+---------+
+------------------+              |                         |
|   Redpanda       |              v                         v
|   (Kafka API)    |     +------------------+     +------------------+
+------------------+     |   Quality Layer  |     |   API Layer      |
                         |                  |     |                  |
                         | Expectations     |     | FastAPI          |
                         | Profiler         |     | GET /features    |
                         | Freshness SLA    |     | POST /batch      |
                         | Anomaly Detect   |     | GET /catalog     |
                         | Schema Valid     |     | GET /quality     |
                         +------------------+     +------------------+
                                                          |
                                                          v
                                                  +------------------+
                                                  |   Python SDK     |
                                                  |                  |
                                                  | get_features()   |
                                                  | get_batch()      |
                                                  | log_features()   |
                                                  +------------------+
```

## Data Flow

1. **Ingestion**: Events flow from services into Redpanda topics
2. **Compute**: Spark Structured Streaming consumes events and computes window aggregations
3. **Materialization**: Computed features are written to both online (Redis) and offline (Parquet) stores
4. **Serving**: ML models query features via the FastAPI endpoint or Python SDK
5. **Quality**: Continuous monitoring validates freshness, schema, and statistical properties

## Storage Design

### Online Store (Redis)
- Key format: `fs:{feature_view}:{entity_key}`
- Serialization: MessagePack (faster than JSON, smaller than Protobuf for this use case)
- TTL: Configurable per feature view (default 24h)
- Batch operations via MGET for multi-entity queries

### Offline Store (Parquet)
- Partitioned by date for efficient time-range queries
- Used for training data generation (point-in-time joins)
- Supports backfill operations

### Registry (PostgreSQL)
- Feature view metadata and versioning
- Entity definitions and lineage tracking
- Search by name, description, or tags

## Quality Framework

The quality framework runs continuously and monitors:
- **Completeness**: Null rate tracking per feature
- **Validity**: Schema validation on every write
- **Freshness**: SLA enforcement with configurable thresholds
- **Anomaly Detection**: Z-score/IQR-based outlier detection
- **Drift**: KS-test and PSI for distribution shift monitoring

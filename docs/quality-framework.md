# Quality Framework

## Overview

The quality framework provides continuous monitoring of feature data quality across five dimensions: completeness, validity, freshness, anomalies, and drift.

## Quality Dimensions

### 1. Completeness
- Monitors null rates per feature
- Threshold: max 5% null rate (configurable)
- Alerts when completeness drops below SLA

### 2. Validity (Schema Validation)
- Type checking for all features
- Required field enforcement
- Custom constraints (min/max, allowed values)
- Schema evolution compatibility checking

### 3. Freshness
- Per-feature-view SLA enforcement
- Tracks last update timestamp per entity
- Three states: FRESH, WARNING, STALE
- Configurable warning and critical thresholds

### 4. Anomaly Detection
- Z-score method (default threshold: 3.0)
- IQR method (multiplier: 1.5)
- Modified Z-score (MAD-based, robust to outliers)
- Baseline fitting from historical data

### 5. Distribution Drift
- Kolmogorov-Smirnov test (significance level: 0.05)
- Population Stability Index (threshold: 0.2)
- Triggered periodically to compare reference vs current

## Quality Score

Each feature view receives a weighted quality score (0-1):
- Completeness: 20%
- Validity: 25%
- Freshness: 20%
- Anomaly rate: 15%
- Drift: 10%
- Expectation pass rate: 10%

Status thresholds:
- HEALTHY: score >= 0.9
- DEGRADED: score >= 0.7
- CRITICAL: score < 0.7

## Quality Rules

Rules are defined in YAML files under `quality_rules/`:
- `customer_rules.yaml` - Customer feature expectations
- `transaction_rules.yaml` - Transaction feature expectations
- `global_rules.yaml` - Default rules for all feature views

## API Endpoints

- `GET /quality/report` - Full quality report
- `GET /quality/{feature_view}` - Per-view quality metrics
- `GET /health` - Component health status

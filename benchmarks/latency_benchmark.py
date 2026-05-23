"""Latency benchmarks for the feature store.

Measures end-to-end latency for online feature retrieval operations
with various configurations and batch sizes.

Usage:
    python benchmarks/latency_benchmark.py
"""

from __future__ import annotations

import statistics
import time
from typing import Any

import msgpack
import redis

# Benchmark configuration
REDIS_URL = "redis://localhost:6379"
KEY_PREFIX = "bench"
NUM_WARMUP = 100
NUM_ITERATIONS = 1000
BATCH_SIZES = [1, 10, 50, 100, 500]


def setup_test_data(client: redis.Redis, num_entities: int = 1000) -> None:
    """Populate Redis with test feature data."""
    pipe = client.pipeline(transaction=False)
    for i in range(num_entities):
        key = f"{KEY_PREFIX}:test_view:entity_{i}"
        features = {
            "txn_count_1h": i * 10,
            "txn_amount_sum": float(i * 100),
            "txn_amount_avg": float(i * 10),
            "seconds_since_last": float(i),
            "amount_zscore": float(i * 0.1),
            "unique_merchants": i % 20,
        }
        payload = msgpack.packb({"features": features, "ts": time.time()}, use_bin_type=True)
        pipe.set(key, payload, ex=3600)
    pipe.execute()
    print(f"Setup: wrote {num_entities} test entities")


def benchmark_single_get(client: redis.Redis) -> dict[str, float]:
    """Benchmark single entity GET latency."""
    # Warmup
    for i in range(NUM_WARMUP):
        key = f"{KEY_PREFIX}:test_view:entity_{i}"
        data = client.get(key)
        if data:
            msgpack.unpackb(data, raw=False)

    # Measure
    latencies = []
    for i in range(NUM_ITERATIONS):
        entity_idx = i % 1000
        key = f"{KEY_PREFIX}:test_view:entity_{entity_idx}"

        start = time.perf_counter()
        data = client.get(key)
        if data:
            msgpack.unpackb(data, raw=False)
        elapsed_ms = (time.perf_counter() - start) * 1000

        latencies.append(elapsed_ms)

    return {
        "operation": "single_get",
        "iterations": NUM_ITERATIONS,
        "p50_ms": statistics.median(latencies),
        "p95_ms": sorted(latencies)[int(0.95 * len(latencies))],
        "p99_ms": sorted(latencies)[int(0.99 * len(latencies))],
        "mean_ms": statistics.mean(latencies),
        "min_ms": min(latencies),
        "max_ms": max(latencies),
    }


def benchmark_batch_mget(client: redis.Redis, batch_size: int) -> dict[str, float]:
    """Benchmark batch MGET latency for various sizes."""
    latencies = []

    for iteration in range(NUM_ITERATIONS // batch_size):
        keys = [
            f"{KEY_PREFIX}:test_view:entity_{(iteration * batch_size + j) % 1000}"
            for j in range(batch_size)
        ]

        start = time.perf_counter()
        results = client.mget(keys)
        for data in results:
            if data:
                msgpack.unpackb(data, raw=False)
        elapsed_ms = (time.perf_counter() - start) * 1000

        latencies.append(elapsed_ms)

    return {
        "operation": f"batch_mget_{batch_size}",
        "batch_size": batch_size,
        "iterations": len(latencies),
        "p50_ms": statistics.median(latencies),
        "p95_ms": sorted(latencies)[int(0.95 * len(latencies))],
        "p99_ms": sorted(latencies)[int(0.99 * len(latencies))],
        "mean_ms": statistics.mean(latencies),
        "per_entity_ms": statistics.mean(latencies) / batch_size,
    }


def benchmark_write(client: redis.Redis) -> dict[str, float]:
    """Benchmark single write latency."""
    latencies = []

    for i in range(NUM_ITERATIONS):
        key = f"{KEY_PREFIX}:bench_write:entity_{i}"
        features = {"txn_count": i, "amount": float(i * 100)}
        payload = msgpack.packb({"features": features, "ts": time.time()}, use_bin_type=True)

        start = time.perf_counter()
        client.set(key, payload, ex=60)
        elapsed_ms = (time.perf_counter() - start) * 1000

        latencies.append(elapsed_ms)

    # Cleanup
    keys = [f"{KEY_PREFIX}:bench_write:entity_{i}" for i in range(NUM_ITERATIONS)]
    client.delete(*keys)

    return {
        "operation": "single_write",
        "iterations": NUM_ITERATIONS,
        "p50_ms": statistics.median(latencies),
        "p95_ms": sorted(latencies)[int(0.95 * len(latencies))],
        "p99_ms": sorted(latencies)[int(0.99 * len(latencies))],
        "mean_ms": statistics.mean(latencies),
    }


def print_results(results: list[dict[str, Any]]) -> None:
    """Print benchmark results in a formatted table."""
    print("\n" + "=" * 80)
    print("FEATURE STORE LATENCY BENCHMARK RESULTS")
    print("=" * 80)
    print(f"{'Operation':<25} {'P50 (ms)':<12} {'P95 (ms)':<12} {'P99 (ms)':<12} {'Mean (ms)':<12}")
    print("-" * 80)

    for r in results:
        print(
            f"{r['operation']:<25} "
            f"{r['p50_ms']:<12.3f} "
            f"{r['p95_ms']:<12.3f} "
            f"{r['p99_ms']:<12.3f} "
            f"{r['mean_ms']:<12.3f}"
        )

    print("-" * 80)
    print("\nTarget: <5ms for single entity GET (p99)")

    # Check if target is met
    single_get = next(r for r in results if r["operation"] == "single_get")
    if single_get["p99_ms"] < 5.0:
        print("STATUS: PASS - p99 latency is within target")
    else:
        print(f"STATUS: FAIL - p99 latency {single_get['p99_ms']:.3f}ms exceeds 5ms target")

    print("=" * 80)


def main() -> None:
    """Run all benchmarks."""
    print("Connecting to Redis...")
    client = redis.from_url(REDIS_URL)

    try:
        client.ping()
    except redis.ConnectionError:
        print("ERROR: Cannot connect to Redis. Ensure Redis is running.")
        return

    print("Setting up test data...")
    setup_test_data(client)

    print("\nRunning benchmarks...")
    results: list[dict[str, Any]] = []

    # Single GET
    print("  - Single GET...")
    results.append(benchmark_single_get(client))

    # Batch MGET at various sizes
    for batch_size in BATCH_SIZES:
        print(f"  - Batch MGET (size={batch_size})...")
        results.append(benchmark_batch_mget(client, batch_size))

    # Write
    print("  - Single WRITE...")
    results.append(benchmark_write(client))

    print_results(results)

    # Cleanup
    keys = client.keys(f"{KEY_PREFIX}:*")
    if keys:
        client.delete(*keys)


if __name__ == "__main__":
    main()

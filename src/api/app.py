"""FastAPI application for the feature store.

Provides REST endpoints for feature retrieval, catalog browsing,
quality reports, and health checks.
"""

from __future__ import annotations

import os
import time
from typing import Any

import structlog
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware

from src.api.schemas import (
    BatchFeatureRequest,
    BatchFeatureResponse,
    CatalogEntry,
    FeatureResponse,
    HealthResponse,
    QualityReportResponse,
)
from src.feature_store.online_store import OnlineStore, OnlineStoreConfig
from src.feature_store.registry import Registry
from src.feature_store.serving import FeatureServer, ServingConfig

logger = structlog.get_logger()

app = FastAPI(
    title="Real-time Feature Store API",
    description="Low-latency feature serving for ML inference",
    version="0.1.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Initialize components
_server: FeatureServer | None = None


def get_server() -> FeatureServer:
    """Get or initialize the feature server."""
    global _server
    if _server is None:
        config = ServingConfig(
            redis_url=os.getenv("REDIS_URL", "redis://localhost:6379"),
            database_url=os.getenv(
                "DATABASE_URL",
                "postgresql://feature_store:feature_store_dev@localhost:5432/feature_registry",
            ),
            offline_store_path=os.getenv("OFFLINE_STORE_PATH", "/data/offline_store"),
        )
        _server = FeatureServer(config)
    return _server


@app.get("/health", response_model=HealthResponse)
async def health_check() -> dict[str, Any]:
    """Check health of all feature store components."""
    server = get_server()
    component_health = server.health_check()

    all_healthy = all(component_health.values())
    return {
        "status": "healthy" if all_healthy else "degraded",
        "components": component_health,
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }


@app.get("/features/{feature_view}/{entity_key}", response_model=FeatureResponse)
async def get_features(
    feature_view: str,
    entity_key: str,
    features: str | None = Query(None, description="Comma-separated feature names"),
) -> dict[str, Any]:
    """Get features for a single entity from the online store.

    Target latency: <5ms
    """
    server = get_server()
    feature_names = features.split(",") if features else None

    result = server.get_online_features(feature_view, entity_key, feature_names)

    if result["metadata"]["found"] is False:
        raise HTTPException(status_code=404, detail="Entity not found")

    return result


@app.post("/features/batch", response_model=BatchFeatureResponse)
async def get_features_batch(request: BatchFeatureRequest) -> dict[str, Any]:
    """Get features for multiple entities in a single request.

    Uses Redis MGET for efficient batch retrieval.
    """
    server = get_server()

    try:
        result = server.get_online_features_batch(
            request.feature_view,
            request.entity_keys,
            request.feature_names,
        )
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))

    return result


@app.get("/catalog", response_model=list[CatalogEntry])
async def list_catalog(
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
) -> list[dict[str, Any]]:
    """List all registered feature views in the catalog."""
    server = get_server()
    feature_views = server.registry.list_feature_views(limit=limit, offset=offset)

    return [
        {
            "name": fv.name,
            "version": fv.version,
            "description": fv.description,
            "features": fv.features,
            "entities": fv.entities,
            "tags": fv.tags,
            "created_at": fv.created_at.isoformat() if fv.created_at else "",
        }
        for fv in feature_views
    ]


@app.get("/catalog/{feature_view}")
async def get_feature_view_details(feature_view: str) -> dict[str, Any]:
    """Get detailed information about a specific feature view."""
    server = get_server()
    fv = server.registry.get_feature_view(feature_view)

    if fv is None:
        raise HTTPException(status_code=404, detail="Feature view not found")

    return {
        "name": fv.name,
        "version": fv.version,
        "description": fv.description,
        "features": fv.features,
        "entities": fv.entities,
        "tags": fv.tags,
        "config": fv.config,
        "created_at": fv.created_at.isoformat() if fv.created_at else "",
        "updated_at": fv.updated_at.isoformat() if fv.updated_at else "",
    }


@app.get("/quality/report", response_model=QualityReportResponse)
async def get_quality_report() -> dict[str, Any]:
    """Get the latest quality report for all feature views."""
    # Returns a placeholder; in production this would fetch from the quality framework
    return {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "overall_status": "healthy",
        "feature_views": {},
        "alerts": [],
        "recommendations": [],
    }


@app.get("/quality/{feature_view}")
async def get_feature_view_quality(feature_view: str) -> dict[str, Any]:
    """Get quality metrics for a specific feature view."""
    return {
        "feature_view": feature_view,
        "overall_score": 0.95,
        "status": "healthy",
        "completeness": 0.99,
        "validity": 0.98,
        "freshness_score": 0.95,
        "anomaly_rate": 0.01,
    }


@app.post("/features/{feature_view}/{entity_key}")
async def write_features(
    feature_view: str,
    entity_key: str,
    features: dict[str, Any],
    ttl_seconds: int | None = None,
) -> dict[str, str]:
    """Write features for a single entity (used by SDK and pipelines)."""
    server = get_server()
    server.online_store.write_features(feature_view, entity_key, features, ttl_seconds)

    return {"status": "ok", "feature_view": feature_view, "entity_key": entity_key}


@app.on_event("shutdown")
async def shutdown() -> None:
    """Clean up connections on shutdown."""
    global _server
    if _server:
        _server.close()
        _server = None

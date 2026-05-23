"""Pydantic schemas for the Feature Store API."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field


class FeatureResponse(BaseModel):
    """Response for single entity feature retrieval."""

    features: dict[str, Any] | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)


class BatchFeatureRequest(BaseModel):
    """Request for batch feature retrieval."""

    feature_view: str
    entity_keys: list[str]
    feature_names: list[str] | None = None


class BatchFeatureResponse(BaseModel):
    """Response for batch feature retrieval."""

    features: dict[str, dict[str, Any] | None] = Field(default_factory=dict)
    metadata: dict[str, Any] = Field(default_factory=dict)


class CatalogEntry(BaseModel):
    """A feature view entry in the catalog."""

    name: str
    version: int = 1
    description: str = ""
    features: list[dict[str, Any]] = Field(default_factory=list)
    entities: list[dict[str, Any]] = Field(default_factory=list)
    tags: dict[str, str] = Field(default_factory=dict)
    created_at: str = ""


class HealthResponse(BaseModel):
    """Health check response."""

    status: str
    components: dict[str, bool] = Field(default_factory=dict)
    timestamp: str = ""


class QualityReportResponse(BaseModel):
    """Quality report response."""

    generated_at: str = ""
    overall_status: str = "unknown"
    feature_views: dict[str, Any] = Field(default_factory=dict)
    alerts: list[dict[str, Any]] = Field(default_factory=list)
    recommendations: list[str] = Field(default_factory=list)


class WriteFeatureRequest(BaseModel):
    """Request to write features."""

    features: dict[str, Any]
    ttl_seconds: int | None = None

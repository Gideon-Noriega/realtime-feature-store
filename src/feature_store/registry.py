"""Feature registry backed by PostgreSQL.

Provides metadata storage, version tracking, lineage, and search for
feature views, entities, and data sources.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

import structlog
from sqlalchemy import (
    Column,
    DateTime,
    Integer,
    String,
    Text,
    create_engine,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker

logger = structlog.get_logger()


class Base(DeclarativeBase):
    """SQLAlchemy declarative base."""

    pass


class FeatureViewRecord(Base):
    """Database model for feature view metadata."""

    __tablename__ = "feature_views"

    id = Column(Integer, primary_key=True, autoincrement=True)
    name = Column(String(255), unique=True, nullable=False, index=True)
    version = Column(Integer, nullable=False, default=1)
    description = Column(Text, default="")
    entities = Column(JSONB, nullable=False)
    source = Column(JSONB, nullable=False)
    features = Column(JSONB, nullable=False)
    tags = Column(JSONB, default=dict)
    config = Column(JSONB, default=dict)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    created_by = Column(String(255), default="system")


class EntityRecord(Base):
    """Database model for entity metadata."""

    __tablename__ = "entities"

    id = Column(Integer, primary_key=True, autoincrement=True)
    name = Column(String(255), unique=True, nullable=False, index=True)
    join_keys = Column(JSONB, nullable=False)
    description = Column(Text, default="")
    tags = Column(JSONB, default=dict)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)


class FeatureLineage(Base):
    """Database model for feature lineage tracking."""

    __tablename__ = "feature_lineage"

    id = Column(Integer, primary_key=True, autoincrement=True)
    feature_view_name = Column(String(255), nullable=False, index=True)
    upstream_source = Column(String(255), nullable=False)
    transformation = Column(Text, default="")
    created_at = Column(DateTime, default=datetime.utcnow)


class Registry:
    """PostgreSQL-backed feature registry for metadata management.

    Provides CRUD operations, versioning, lineage tracking, and search
    for all feature store objects.
    """

    def __init__(self, connection_string: str) -> None:
        self.engine = create_engine(connection_string, pool_size=10, pool_recycle=3600)
        self.SessionLocal = sessionmaker(bind=self.engine)

    def initialize(self) -> None:
        """Create all tables if they do not exist."""
        Base.metadata.create_all(self.engine)
        logger.info("registry_initialized")

    def _get_session(self) -> Session:
        """Get a new database session."""
        return self.SessionLocal()

    def register_feature_view(
        self,
        name: str,
        entities: list[dict[str, Any]],
        source: dict[str, Any],
        features: list[dict[str, Any]],
        description: str = "",
        tags: dict[str, str] | None = None,
        config: dict[str, Any] | None = None,
        created_by: str = "system",
    ) -> FeatureViewRecord:
        """Register a new feature view or update an existing one.

        If the feature view already exists, increments the version.
        """
        with self._get_session() as session:
            existing = (
                session.query(FeatureViewRecord)
                .filter(FeatureViewRecord.name == name)
                .first()
            )

            if existing:
                existing.version += 1  # type: ignore[operator]
                existing.entities = entities  # type: ignore[assignment]
                existing.source = source  # type: ignore[assignment]
                existing.features = features  # type: ignore[assignment]
                existing.description = description  # type: ignore[assignment]
                existing.tags = tags or {}  # type: ignore[assignment]
                existing.config = config or {}  # type: ignore[assignment]
                existing.updated_at = datetime.utcnow()  # type: ignore[assignment]
                session.commit()
                session.refresh(existing)
                logger.info("updated_feature_view", name=name, version=existing.version)
                return existing
            else:
                record = FeatureViewRecord(
                    name=name,
                    version=1,
                    entities=entities,
                    source=source,
                    features=features,
                    description=description,
                    tags=tags or {},
                    config=config or {},
                    created_by=created_by,
                )
                session.add(record)
                session.commit()
                session.refresh(record)
                logger.info("registered_feature_view", name=name)
                return record

    def get_feature_view(self, name: str) -> FeatureViewRecord | None:
        """Get a feature view by name."""
        with self._get_session() as session:
            return (
                session.query(FeatureViewRecord)
                .filter(FeatureViewRecord.name == name)
                .first()
            )

    def list_feature_views(
        self,
        tags: dict[str, str] | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[FeatureViewRecord]:
        """List feature views with optional tag filtering."""
        with self._get_session() as session:
            query = session.query(FeatureViewRecord)

            if tags:
                for key, value in tags.items():
                    query = query.filter(
                        FeatureViewRecord.tags[key].astext == value
                    )

            return query.offset(offset).limit(limit).all()

    def delete_feature_view(self, name: str) -> bool:
        """Delete a feature view by name."""
        with self._get_session() as session:
            record = (
                session.query(FeatureViewRecord)
                .filter(FeatureViewRecord.name == name)
                .first()
            )
            if record:
                session.delete(record)
                session.commit()
                logger.info("deleted_feature_view", name=name)
                return True
            return False

    def register_entity(
        self,
        name: str,
        join_keys: list[str],
        description: str = "",
        tags: dict[str, str] | None = None,
    ) -> EntityRecord:
        """Register an entity."""
        with self._get_session() as session:
            existing = (
                session.query(EntityRecord)
                .filter(EntityRecord.name == name)
                .first()
            )

            if existing:
                existing.join_keys = join_keys  # type: ignore[assignment]
                existing.description = description  # type: ignore[assignment]
                existing.tags = tags or {}  # type: ignore[assignment]
                existing.updated_at = datetime.utcnow()  # type: ignore[assignment]
                session.commit()
                session.refresh(existing)
                return existing
            else:
                record = EntityRecord(
                    name=name,
                    join_keys=join_keys,
                    description=description,
                    tags=tags or {},
                )
                session.add(record)
                session.commit()
                session.refresh(record)
                return record

    def add_lineage(
        self,
        feature_view_name: str,
        upstream_source: str,
        transformation: str = "",
    ) -> None:
        """Add lineage information for a feature view."""
        with self._get_session() as session:
            record = FeatureLineage(
                feature_view_name=feature_view_name,
                upstream_source=upstream_source,
                transformation=transformation,
            )
            session.add(record)
            session.commit()

    def get_lineage(self, feature_view_name: str) -> list[FeatureLineage]:
        """Get lineage for a feature view."""
        with self._get_session() as session:
            return (
                session.query(FeatureLineage)
                .filter(FeatureLineage.feature_view_name == feature_view_name)
                .all()
            )

    def search(self, query: str) -> list[dict[str, Any]]:
        """Search feature views by name, description, or tags."""
        with self._get_session() as session:
            results = (
                session.query(FeatureViewRecord)
                .filter(
                    FeatureViewRecord.name.ilike(f"%{query}%")
                    | FeatureViewRecord.description.ilike(f"%{query}%")
                )
                .all()
            )
            return [
                {
                    "name": r.name,
                    "version": r.version,
                    "description": r.description,
                    "tags": r.tags,
                }
                for r in results
            ]

    def health_check(self) -> bool:
        """Check if the registry database is reachable."""
        try:
            with self._get_session() as session:
                session.execute(text("SELECT 1"))
                return True
        except Exception:
            return False

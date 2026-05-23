-- Migration 001: Create feature registry tables
-- Run on: feature_registry database

CREATE TABLE IF NOT EXISTS feature_views (
    id SERIAL PRIMARY KEY,
    name VARCHAR(255) UNIQUE NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    description TEXT DEFAULT '',
    entities JSONB NOT NULL,
    source JSONB NOT NULL,
    features JSONB NOT NULL,
    tags JSONB DEFAULT '{}',
    config JSONB DEFAULT '{}',
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW(),
    created_by VARCHAR(255) DEFAULT 'system'
);

CREATE TABLE IF NOT EXISTS entities (
    id SERIAL PRIMARY KEY,
    name VARCHAR(255) UNIQUE NOT NULL,
    join_keys JSONB NOT NULL,
    description TEXT DEFAULT '',
    tags JSONB DEFAULT '{}',
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS feature_lineage (
    id SERIAL PRIMARY KEY,
    feature_view_name VARCHAR(255) NOT NULL,
    upstream_source VARCHAR(255) NOT NULL,
    transformation TEXT DEFAULT '',
    created_at TIMESTAMP DEFAULT NOW()
);

-- Indexes for efficient lookups
CREATE INDEX IF NOT EXISTS idx_feature_views_name ON feature_views(name);
CREATE INDEX IF NOT EXISTS idx_feature_views_tags ON feature_views USING GIN(tags);
CREATE INDEX IF NOT EXISTS idx_entities_name ON entities(name);
CREATE INDEX IF NOT EXISTS idx_lineage_feature_view ON feature_lineage(feature_view_name);

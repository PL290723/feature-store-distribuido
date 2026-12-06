-- Feature Registry: metadatos de entidades y Feature Views
-- Se ejecuta automáticamente al crear el volumen de PostgreSQL por primera vez.

CREATE TABLE IF NOT EXISTS entities (
                                        name        VARCHAR(64) PRIMARY KEY,
    join_key    VARCHAR(64) NOT NULL,
    value_type  VARCHAR(32) NOT NULL,
    created_at  TIMESTAMPTZ DEFAULT NOW()
    );

CREATE TABLE IF NOT EXISTS feature_views (
                                             id           SERIAL PRIMARY KEY,
                                             name         VARCHAR(128) NOT NULL,
    version      INT NOT NULL,
    entity_name  VARCHAR(64) REFERENCES entities(name),
    ttl_seconds  INT NOT NULL,
    schema_json  JSONB NOT NULL,
    created_at   TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (name, version)
    );

-- El serving API busca Feature Views por entidad al cargar su caché
CREATE INDEX IF NOT EXISTS idx_feature_views_entity ON feature_views (entity_name);
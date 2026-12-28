CREATE TABLE IF NOT EXISTS ingest_state (
    source TEXT PRIMARY KEY,
    version TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

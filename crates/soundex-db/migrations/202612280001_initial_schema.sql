-- Soundex initial PostgreSQL 17 schema
CREATE EXTENSION IF NOT EXISTS intarray;
CREATE EXTENSION IF NOT EXISTS pg_trgm;

-- 1. Core music graph

CREATE TABLE artists (
    id UUID PRIMARY KEY,
    name TEXT NOT NULL,
    sort_name TEXT,
    country TEXT,
    tags TEXT[] NOT NULL DEFAULT '{}',
    image_url TEXT,
    origin TEXT NOT NULL CHECK (origin IN ('musicbrainz', 'discogs', 'acoustid', 'community')),
    status TEXT NOT NULL DEFAULT 'verified' CHECK (status IN ('verified', 'pending', 'disputed', 'rejected')),
    popularity_score DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE releases (
    id UUID PRIMARY KEY,
    title TEXT NOT NULL,
    release_type TEXT,
    release_date TEXT,
    label TEXT,
    catalog_number TEXT,
    cover_url TEXT,
    origin TEXT NOT NULL CHECK (origin IN ('musicbrainz', 'discogs', 'acoustid', 'community')),
    status TEXT NOT NULL DEFAULT 'verified' CHECK (status IN ('verified', 'pending', 'disputed', 'rejected')),
    popularity_score DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE tracks (
    id UUID PRIMARY KEY,
    title TEXT NOT NULL,
    duration_ms INTEGER,
    isrc TEXT,
    tags TEXT[] NOT NULL DEFAULT '{}',
    origin TEXT NOT NULL CHECK (origin IN ('musicbrainz', 'discogs', 'acoustid', 'community')),
    status TEXT NOT NULL DEFAULT 'verified' CHECK (status IN ('verified', 'pending', 'disputed', 'rejected')),
    popularity_score DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_tracks_isrc ON tracks (isrc) WHERE isrc IS NOT NULL;
CREATE INDEX idx_tracks_popularity ON tracks (popularity_score DESC);

CREATE TABLE track_artists (
    track_id UUID NOT NULL REFERENCES tracks(id) ON DELETE CASCADE,
    artist_id UUID NOT NULL REFERENCES artists(id) ON DELETE CASCADE,
    role TEXT NOT NULL DEFAULT 'main',
    position INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (track_id, artist_id, role)
);

CREATE TABLE release_tracks (
    release_id UUID NOT NULL REFERENCES releases(id) ON DELETE CASCADE,
    track_id UUID NOT NULL REFERENCES tracks(id) ON DELETE CASCADE,
    disc_number INTEGER NOT NULL DEFAULT 1,
    track_number INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (release_id, track_id, disc_number, track_number)
);

-- 2. External references & link health

CREATE TABLE external_refs (
    id UUID PRIMARY KEY,
    artist_id UUID REFERENCES artists(id) ON DELETE CASCADE,
    release_id UUID REFERENCES releases(id) ON DELETE CASCADE,
    track_id UUID REFERENCES tracks(id) ON DELETE CASCADE,
    platform TEXT NOT NULL,
    external_id TEXT NOT NULL,
    url TEXT,
    ref_kind TEXT NOT NULL CHECK (ref_kind IN ('canonical_id', 'audio_stream')),
    health_status TEXT NOT NULL DEFAULT 'active' CHECK (health_status IN ('active', 'degraded', 'dead')),
    origin TEXT NOT NULL CHECK (origin IN ('musicbrainz', 'discogs', 'acoustid', 'community')),
    status TEXT NOT NULL DEFAULT 'verified' CHECK (status IN ('verified', 'pending', 'disputed', 'rejected')),
    last_verified_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_external_refs_target CHECK (
        (artist_id IS NOT NULL)::int + (release_id IS NOT NULL)::int + (track_id IS NOT NULL)::int = 1
    )
);

CREATE UNIQUE INDEX uq_external_refs_platform_id ON external_refs (platform, external_id);
CREATE INDEX idx_external_refs_track ON external_refs (track_id) WHERE track_id IS NOT NULL;
CREATE INDEX idx_external_refs_release ON external_refs (release_id) WHERE release_id IS NOT NULL;
CREATE INDEX idx_external_refs_artist ON external_refs (artist_id) WHERE artist_id IS NOT NULL;

-- 3. Audio fingerprints & technical features

CREATE TABLE audio_fingerprints (
    id UUID PRIMARY KEY,
    track_id UUID NOT NULL REFERENCES tracks(id) ON DELETE CASCADE,
    fingerprint INTEGER[] NOT NULL,
    duration_sec INTEGER NOT NULL,
    origin TEXT NOT NULL CHECK (origin IN ('acoustid', 'community')),
    status TEXT NOT NULL DEFAULT 'verified' CHECK (status IN ('verified', 'pending', 'disputed', 'rejected')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_audio_fingerprints_track ON audio_fingerprints (track_id);
CREATE INDEX idx_audio_fingerprints_gin ON audio_fingerprints USING GIN (fingerprint gin__int_ops);

CREATE TABLE audio_features (
    track_id UUID PRIMARY KEY REFERENCES tracks(id) ON DELETE CASCADE,
    bpm REAL,
    musical_key TEXT,
    scale TEXT,
    lufs REAL,
    dynamic_range REAL,
    sample_count INTEGER NOT NULL DEFAULT 1,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 4. Accounts, API clients (including anonymous) & consensus

CREATE TABLE accounts (
    id UUID PRIMARY KEY,
    provider TEXT NOT NULL,
    provider_subject TEXT NOT NULL,
    username TEXT NOT NULL,
    trust_tier SMALLINT NOT NULL DEFAULT 0 CHECK (trust_tier BETWEEN 0 AND 3),
    accepted_count INTEGER NOT NULL DEFAULT 0,
    rejected_count INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (provider, provider_subject)
);

CREATE TABLE api_clients (
    id UUID PRIMARY KEY,
    account_id UUID REFERENCES accounts(id) ON DELETE SET NULL,
    token_hash TEXT NOT NULL UNIQUE,
    label TEXT,
    is_anonymous BOOLEAN NOT NULL DEFAULT TRUE,
    claim_code TEXT UNIQUE,
    revoked_at TIMESTAMPTZ,
    last_seen_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_api_clients_account ON api_clients (account_id) WHERE account_id IS NOT NULL;

CREATE TABLE submissions (
    id UUID PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN (
        'external_ref',
        'audio_fingerprint',
        'audio_features',
        'track_create',
        'dead_link_report',
        'entity_edit'
    )),
    dedupe_hash TEXT NOT NULL,
    target_track_id UUID REFERENCES tracks(id) ON DELETE CASCADE,
    target_release_id UUID REFERENCES releases(id) ON DELETE CASCADE,
    target_artist_id UUID REFERENCES artists(id) ON DELETE CASCADE,
    payload JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'accepted', 'disputed', 'rejected')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX uq_submissions_active_dedupe
    ON submissions (dedupe_hash)
    WHERE status IN ('pending', 'disputed');

CREATE TABLE submission_endorsements (
    submission_id UUID NOT NULL REFERENCES submissions(id) ON DELETE CASCADE,
    client_id UUID NOT NULL REFERENCES api_clients(id) ON DELETE CASCADE,
    account_id UUID REFERENCES accounts(id) ON DELETE SET NULL,
    network_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (submission_id, client_id)
);

CREATE TABLE votes (
    submission_id UUID NOT NULL REFERENCES submissions(id) ON DELETE CASCADE,
    account_id UUID NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    choice TEXT NOT NULL CHECK (choice IN ('approve', 'reject')),
    reason TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (submission_id, account_id)
);

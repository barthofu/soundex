# Soundex

Open music metadata graph, external streaming references, and audio fingerprints — combining static open-data dumps (**MusicBrainz**, **ListenBrainz**, **AcoustID**, **Discogs**) with live community/app-driven indexing (**SoundCloud**, **YouTube**, **Spotify**, **Deezer**).

## Architecture

- **Rust workspace** (`crates/`)
  - `soundex-core`: domain models, consensus & trust-tier evaluation, URL/text normalization
  - `soundex-db`: PostgreSQL 17 schema (`intarray` + `pg_trgm`) & SQLx migrations
  - `soundex-search`: embedded Tantivy full-text search index with ListenBrainz popularity ranking
  - `soundex-ingest`: CLI for batch dump ingestion and search index rebuilds
  - `soundex-api`: Axum HTTP API (`/v1/*`), OpenAPI Scalar UI (`/docs`), and static Web UI serving
- **Web UI** (`web/`): lightweight Vite + TypeScript SPA for search, OAuth/API tokens, anonymous client claiming, and moderation.

## Quickstart

```bash
cp .env.example .env
docker compose up -d postgres
nix develop --command cargo run --bin soundex-api
```

Open:
- API Docs (Scalar): `http://localhost:8080/docs`
- Healthcheck: `http://localhost:8080/health`

## Documentation

- [Architecture](docs/architecture.md)
- [Consensus & Trust Model](docs/consensus.md)

# Soundex

Open music metadata graph, external streaming references, community consensus, and Chromaprint audio fingerprints.

## Quick Commands

- `nix develop --command cargo test` — run all Rust unit tests
- `nix develop --command cargo clippy --workspace --all-targets -- -D warnings` — strict lint check
- `pnpm --dir web install && pnpm --dir web build` — build the Web UI (`web/dist`)
- `docker compose up -d postgres` — start PostgreSQL 17 (`intarray` + `pg_trgm`)
- `SOUNDEX_INGEST_LIMIT=200 cargo run --bin soundex-ingest -- sync` — fast test ingestion from MusicBrainz `LATEST`
- `SOUNDEX_DEV_AUTH=1 cargo run --bin soundex-api` — run API + Web UI locally

## Workspace Structure

- `crates/soundex-core`: domain models (`Artist`, `Release`, `Track`, `ExternalRef`, `AudioFeatures`, `TrustTier`), URL/text normalization (`normalize.rs`), consensus evaluation (`consensus.rs`), Chromaprint Hamming scoring (`fingerprint.rs`).
- `crates/soundex-db`: PostgreSQL 17 SQLx pool, migrations (`migrations/`), catalog read/lookup queries (`catalog.rs`), batch ingestion upserts (`ingest.rs`), GIN `intarray` fingerprint lookup (`fingerprints.rs`), auth/sessions/tokens (`auth.rs`), community submissions & consensus application (`submissions.rs`).
- `crates/soundex-search`: embedded Tantivy full-text search index (`SearchEngine`) with ListenBrainz popularity ranking and entity-type filtering.
- `crates/soundex-ingest`: CLI for automated MusicBrainz streaming `.tar.xz` sync (`sync`), local MusicBrainz JSONL (`musicbrainz`), ListenBrainz popularity (`listenbrainz`), AcoustID Chromaprint (`acoustid`), Discogs `.xml`/`.xml.gz` (`discogs`), and Tantivy index rebuild (`rebuild-index`).
- `crates/soundex-api`: Axum HTTP server (`/v1/*`, `/health`, `/internal/reload-index`), OpenAPI 3.1 Scalar UI (`/docs`), GitHub OAuth + Dev Auth, static SPA serving (`web/dist`).
- `web/`: lightweight Vite + TypeScript SPA (Search, Submit, Moderation, Account & Tokens).

## Architectural Invariants

- **Provenance separation (`origin`)**: static dumps (`musicbrainz`, `discogs`, `acoustid`) only update rows matching their own `origin`. Never overwrite `community` entities or references during static ingestion.
- **Batch upsert safety**: PostgreSQL `UNNEST ... ON CONFLICT DO UPDATE` fails if a single batch contains duplicate conflict keys. Always deduplicate batches before upserting, and guard `external_refs` inserts with `WHERE EXISTS` on parent entities.
- **Anti-Sybil consensus**: consensus counts distinct actors (`account_id` for authenticated users, `client_id` + `network_hash` for anonymous clients), never raw API key counts.
- **Tantivy sync**: accepted community submissions update Tantivy incrementally (`index_hit` + `reload`); full batch rebuilds notify `soundex-api` via `POST /internal/reload-index`.
- **No SQLx compile-time macros**: keep runtime-checked `sqlx::query` / `sqlx::query_as` so builds and CI run without a live PostgreSQL instance.

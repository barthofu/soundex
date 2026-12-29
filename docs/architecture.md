# Soundex Architecture

## Overview

Soundex is a two-layer music metadata index:

1. **Static Open-Data Layer** (`musicbrainz`, `listenbrainz`, `acoustid`, `discogs`):
   - Ingested via `soundex-ingest` using streaming parsers (`.tar.xz` over HTTP for MusicBrainz, `.xml.gz` for Discogs, JSONL/TSV for ListenBrainz & AcoustID) and batched `UNNEST ... ON CONFLICT DO UPDATE` upserts.
   - Static updates are strictly scoped by `origin` (`WHERE <table>.origin = '<source>'`) so they never overwrite community-owned entities or community-contributed external references.
   - `ingest_state` tracks the last synced dump version so daily runs are no-ops when `LATEST` has not changed.
2. **Live Community Layer** (`community`):
   - Populated on the fly by client apps (e.g., Soundome) and human contributors for tracks missing from static dumps (notably **SoundCloud** releases/remixes) and cross-platform links (**YouTube**, **Spotify**, **Deezer**, etc.).
   - Validated through app consensus and human arbitration (see [Consensus & Trust Model](consensus.md)).

## Crate Map

- `crates/soundex-core`: Pure domain types, URL/text normalization, consensus state machine, Chromaprint Hamming similarity scoring.
- `crates/soundex-db`: PostgreSQL 17 SQLx pool, migrations, catalog read queries, batch ingestion upserts, GIN `intarray` fingerprint lookup, auth/sessions/tokens, submission & consensus persistence.
- `crates/soundex-search`: Embedded Tantivy full-text engine (`id`, `entity_type`, `title`, `artist`, `album`, `isrc`, `popularity`) with popularity-boosted scoring.
- `crates/soundex-ingest`: Batch CLI (`sync`, `musicbrainz`, `listenbrainz`, `acoustid`, `discogs`, `rebuild-index`).
- `crates/soundex-api`: Axum HTTP API (`/v1/*`), Scalar OpenAPI UI (`/docs`), static SPA serving (`web/dist`).

## Core Data Model

- **Graph Entities**: `artists`, `releases`, `tracks`, `track_artists`, `release_tracks` — each carrying `origin`, `status`, and `popularity_score`.
- **External References (`external_refs`)**:
  - `canonical_id` (durable): MusicBrainz, Discogs, ISRC, Spotify, Deezer, Bandcamp, Apple Music, TIDAL.
  - `audio_stream` (volatile): YouTube, SoundCloud — tracked with `health_status` (`active`, `degraded`, `dead`) and `last_verified_at`.
- **Audio Fingerprints (`audio_fingerprints`)**: Chromaprint `INTEGER[]` arrays indexed with PostgreSQL `intarray` GIN (`gin__int_ops`) for fast candidate retrieval (`&&` operator + duration tolerance), followed by exact bit-error scoring in Rust.
- **Audio Features (`audio_features`)**: Incrementally aggregated BPM, musical key/scale, LUFS, and dynamic range weighted by `sample_count`.

## Search Engine Footprint (Tantivy)

Tantivy uses `MmapDirectory` (OS page cache, low RSS):
- **MusicBrainz + ListenBrainz (~45M docs)**: ~8–12 GB on disk (~20–25 GB peak during `rebuild-index`), ~0.5–1.5 GB active RAM.
- **With full Discogs (~150M docs)**: ~25–38 GB on disk (~50–70 GB peak during `rebuild-index`), ~1.5–3 GB active RAM.

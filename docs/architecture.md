# Soundex Architecture

## Overview

Soundex is a two-layer music metadata index:

1. **Static Open-Data Layer** (`musicbrainz`, `listenbrainz`, `acoustid`, `discogs`):
   - Periodically ingested via `soundex-ingest` using PostgreSQL `COPY` into staging tables and idempotent upserts keyed by `origin`.
   - Static updates never overwrite community-owned entities or community-contributed external references.
2. **Live Community Layer** (`community`):
   - Populated on the fly by client apps (e.g., Soundome) and human contributors for tracks missing from static dumps (notably **SoundCloud** releases/remixes) and cross-platform links (**YouTube**, **Spotify**, **Deezer**, etc.).
   - Validated through app consensus and human arbitration (see [Consensus & Trust Model](consensus.md)).

## Core Data Model

- **Graph Entities**: `artists`, `releases`, `tracks`, `track_artists`, `release_tracks` — each carrying `origin`, `status`, and `popularity_score`.
- **External References (`external_refs`)**:
  - `canonical_id` (durable): MusicBrainz, Discogs, ISRC, Spotify, Deezer.
  - `audio_stream` (volatile): YouTube, SoundCloud — tracked with `health_status` (`active`, `degraded`, `dead`) and `last_verified_at`.
- **Audio Fingerprints (`audio_fingerprints`)**: Chromaprint integer arrays indexed with PostgreSQL `intarray` GIN (`gin__int_ops`) for fast candidate retrieval, followed by exact scoring in Rust.
- **Audio Features (`audio_features`)**: Aggregated BPM, musical key/scale, LUFS, and dynamic range.

## Search Engine

- **Tantivy** runs embedded inside `soundex-api` (low memory footprint, no external search daemon).
- Initial full index is built from PostgreSQL via `soundex-ingest rebuild-index`; accepted community submissions update the index incrementally.

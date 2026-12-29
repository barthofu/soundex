# Soundex

Open music metadata graph, external streaming references, and audio fingerprints — combining static open-data dumps (**MusicBrainz**, **ListenBrainz**, **AcoustID**, **Discogs**) with live community/app-driven indexing (**SoundCloud**, **YouTube**, **Spotify**, **Deezer**).

## Features

- **Unified Music Graph**: Artists, Releases/Albums, Tracks, ISRCs, genres/tags, and popularity scores.
- **Streaming Reference Graph**: Separates durable `canonical_id` links (MusicBrainz, Discogs, Spotify, Deezer) from volatile `audio_stream` links (YouTube, SoundCloud) with link-health tracking (`active`, `degraded`, `dead`).
- **Zero-Friction Community Layer**: Anonymous client auto-registration (`POST /v1/clients/register-anonymous`) with optional account claiming, GitHub OAuth, API tokens, and anti-Sybil consensus + human arbitration.
- **Acoustic Fingerprinting & Features**: Chromaprint lookup via PostgreSQL `intarray` GIN index + Rust Hamming-distance scoring, plus aggregated audio features (BPM, musical key, LUFS, dynamic range).
- **Automated Streaming Ingestion**: `soundex-ingest sync` streams `.tar.xz` MusicBrainz dumps directly into PostgreSQL without writing multi-gigabyte temporary files to disk.

## Quickstart (Local Dev)

```bash
cp .env.example .env
docker compose up -d postgres
pnpm --dir web install && pnpm --dir web build

# Fast test sync (200 records per dump)
SOUNDEX_INGEST_LIMIT=200 nix develop --command cargo run --bin soundex-ingest -- sync

# Start API + Web UI
SOUNDEX_DEV_AUTH=1 nix develop --command cargo run --bin soundex-api
```

Open:
- Web UI: `http://localhost:8080/`
- API Docs (OpenAPI Scalar): `http://localhost:8080/docs`
- Healthcheck: `http://localhost:8080/health`

## CLI (`soundex-ingest`)

| Command | Purpose |
| --- | --- |
| `soundex-ingest sync` | Check MusicBrainz `LATEST`, stream-ingest `artist`, `release-group`, `release`, `recording`, rebuild Tantivy, and reload `soundex-api` |
| `soundex-ingest musicbrainz --dump-dir <dir>` | Ingest local MusicBrainz JSONL dumps |
| `soundex-ingest listenbrainz --dump-path <path> --target <tracks\|artists\|releases>` | Update ListenBrainz popularity scores |
| `soundex-ingest acoustid --dump-path <path>` | Ingest AcoustID Chromaprint JSONL dump |
| `soundex-ingest discogs --artists-xml <path> --releases-xml <path>` | Stream-ingest Discogs `.xml` / `.xml.gz` dumps |
| `soundex-ingest rebuild-index` | Rebuild Tantivy index from PostgreSQL |

All ingestion commands support `--limit <N>` or `SOUNDEX_INGEST_LIMIT=<N>` for fast test runs.

## Environment Variables

| Variable | Default | Description |
| --- | --- | --- |
| `DATABASE_URL` | — | PostgreSQL 17 connection string |
| `SOUNDEX_HOST` | `0.0.0.0` | API bind host |
| `SOUNDEX_PORT` | `8080` | API bind port |
| `SOUNDEX_INDEX_DIR` | `./data/tantivy` | Tantivy index directory |
| `SOUNDEX_WEB_DIST` | `./web/dist` | Static Web UI directory |
| `SOUNDEX_INTERNAL_TOKEN` | — | Shared secret for `POST /internal/reload-index` (`x-internal-token`) |
| `SOUNDEX_DEV_AUTH` | `0` | Set to `1` to enable local 1-click Dev Login (never enable in prod) |
| `GITHUB_CLIENT_ID` / `GITHUB_CLIENT_SECRET` | — | GitHub OAuth credentials |
| `MUSICBRAINZ_DUMP_BASE_URL` | `https://data.metabrainz.org/pub/musicbrainz/data/json-dumps` | Base URL for automated sync |
| `SOUNDEX_API_RELOAD_URL` | — | Optional API URL notified after `sync` / `rebuild-index` |
| `SOUNDEX_INGEST_LIMIT` | — | Optional per-dump record cap for testing |

## Documentation

- [Architecture](docs/architecture.md)
- [API Reference](docs/api.md)
- [Consensus & Trust Model](docs/consensus.md)
- [Operations & Deployment](docs/operations.md)

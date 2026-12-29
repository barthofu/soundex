# Operations & Deployment

## Single-VPS Docker Compose

`docker-compose.yml` provisions three services:
1. `postgres`: PostgreSQL 17 (`postgres:17-alpine`) with persistent volume `soundex_pgdata`.
2. `api`: `soundex-api` serving `/v1/*`, `/docs`, and `web/dist` on port `8080`, sharing `soundex_data` for the Tantivy index.
3. `ingest-sync`: Runs `soundex-ingest sync` every 24 hours (`sleep 86400`), checks MusicBrainz `LATEST`, streams updated dumps into Postgres, rebuilds Tantivy, and calls `http://api:8080/internal/reload-index`.

## Sizing Recommendations

- **MusicBrainz + ListenBrainz**: 100 GB SSD, 4–8 GB RAM.
  - PostgreSQL: ~25–35 GB
  - Tantivy index: ~8–12 GB (20–25 GB peak during `rebuild-index`)
  - WAL / vacuum headroom: ~15–20 GB
- **With AcoustID + Discogs**: 200 GB SSD, 8 GB RAM.

## Production Checklist

- Set a strong `SOUNDEX_INTERNAL_TOKEN` so `/internal/reload-index` is not publicly callable.
- Keep `SOUNDEX_DEV_AUTH=0` (or unset) in production; configure `GITHUB_CLIENT_ID` and `GITHUB_CLIENT_SECRET`.
- Put Caddy or Nginx in front of port `8080` for TLS termination and reverse-proxy `X-Forwarded-For` headers (used by anti-Sybil network hashing).
- Back up `soundex_pgdata` regularly (`pg_dump`); the Tantivy index can always be reconstructed with `soundex-ingest rebuild-index`.

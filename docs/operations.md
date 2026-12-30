# Operations & Deployment

## Single-VPS Docker Compose

`docker-compose.yml` provisions three services:
1. `postgres`: PostgreSQL 17 (`postgres:17-alpine`) with persistent volume `soundex_pgdata`.
2. `api`: `soundex-api` serving `/v1/*`, `/docs`, and `web/dist` on port `8080`, sharing `soundex_data` for the Tantivy index.
3. `ingest-sync`: Runs `soundex-ingest sync` every 24 hours (`sleep 86400`), checks MusicBrainz `LATEST`, downloads each `.tar.xz` archive into `SOUNDEX_INGEST_CACHE_DIR` (default `./data/cache/musicbrainz`) with HTTP `Range` resume and per-stage `ingest_state` checkpoints, ingests in order (`artist` → `release-group` → `recording` → `release` links-only), deletes each archive after completion (unless `--keep-archives`), rebuilds Tantivy, and calls `http://api:8080/internal/reload-index`. (`SOUNDEX_INGEST_LIMIT` keeps direct HTTP streaming for fast test runs.)

## Sizing Recommendations

- **MusicBrainz + ListenBrainz**: 100 GB SSD, 4–8 GB RAM.
  - PostgreSQL: ~25–35 GB
  - Tantivy index: ~8–12 GB (20–25 GB peak during `rebuild-index`)
  - WAL / vacuum headroom: ~15–20 GB
- **With AcoustID + Discogs**: 200 GB SSD, 8 GB RAM.

## PostgreSQL Tuning

`docker-compose.yml` exposes PostgreSQL tuning flags through environment variables with conservative local defaults (`PG_*`).

> **Note on `synchronous_commit`**: Keep `synchronous_commit = on` globally on the PostgreSQL server so `soundex-api` writes (accounts, API tokens, submissions, votes) remain fully durable. `soundex-ingest` automatically opens its own pool with `SET synchronous_commit = off` per session (`connect_for_ingest`), giving full bulk-ingest throughput without weakening API durability.

### Profiles by Container / Pod RAM

Rule of thumb: `shared_buffers ≈ 25%` of RAM, `effective_cache_size ≈ 65–75%`.

| RAM | `shared_buffers` | `effective_cache_size` | `work_mem` | `maintenance_work_mem` | `max_wal_size` | `shm_size` |
| --- | --- | --- | --- | --- | --- | --- |
| Local dev (default) | `512MB` | `1536MB` | `16MB` | `256MB` | `8GB` | `512mb` |
| 4 GB | `1GB` | `3GB` | `16MB` | `256MB` | `4GB` | `1gb` |
| 6–8 GB (prod baseline) | `1536MB`–`2GB` | `4GB`–`6GB` | `16MB` | `256MB`–`512MB` | `8GB` | `2gb` |
| 16 GB | `4GB` | `12GB` | `32MB` | `1GB` | `16GB` | `4gb` |

Recommended RAM-independent flags:
- `min_wal_size=1GB`
- `checkpoint_timeout=15min`
- `checkpoint_completion_target=0.9`
- `wal_compression=lz4` (if your PostgreSQL image is compiled with `--with-lz4`; otherwise `pglz`)

### Kubernetes Reference

Mount an in-memory `emptyDir` at `/dev/shm` so PostgreSQL does not hit the default `64MB` limit, and pass the tuning flags via `args`:

```yaml
args:
  - -c
  - shared_buffers=1536MB
  - -c
  - effective_cache_size=4GB
  - -c
  - work_mem=16MB
  - -c
  - maintenance_work_mem=256MB
  - -c
  - max_wal_size=8GB
  - -c
  - min_wal_size=1GB
  - -c
  - checkpoint_timeout=15min
  - -c
  - checkpoint_completion_target=0.9
  - -c
  - wal_compression=lz4
volumeMounts:
  - name: dshm
    mountPath: /dev/shm
volumes:
  - name: dshm
    emptyDir:
      medium: Memory
      sizeLimit: 2Gi
```

## Production Checklist

- Set a strong `SOUNDEX_INTERNAL_TOKEN` so `/internal/reload-index` is not publicly callable.
- Keep `SOUNDEX_DEV_AUTH=0` (or unset) in production; configure `GITHUB_CLIENT_ID` and `GITHUB_CLIENT_SECRET`.
- Put Caddy or Nginx in front of port `8080` for TLS termination and reverse-proxy `X-Forwarded-For` headers (used by anti-Sybil network hashing).
- Back up `soundex_pgdata` regularly (`pg_dump`); the Tantivy index can always be reconstructed with `soundex-ingest rebuild-index`.

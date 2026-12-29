# Soundex API Reference (`/v1`)

Interactive OpenAPI 3.1 documentation (Scalar) is served at `GET /docs`.

## Health & Internal

- `GET /health` — Returns `{ "status": "ok", "database": "ok" | "degraded" | "unconfigured" }`.
- `POST /internal/reload-index` — Hot-reloads the Tantivy `IndexReader`. Requires header `x-internal-token` if `SOUNDEX_INTERNAL_TOKEN` is set.

## Search & Catalog

- `GET /v1/search?q=<query>&type=<all|track|album|artist>&limit=<1..50>`
  Full-text search ranked by text relevance and ListenBrainz popularity.
- `GET /v1/artists/{id}`
  Artist profile, releases, top tracks, and external references.
- `GET /v1/albums/{id}` (alias `GET /v1/releases/{id}`)
  Release details, ordered tracklist, and external references.
- `GET /v1/tracks/{id}`
  Track details, credited artists, releases, external references, and aggregated `audio_features`.

## Batch & Acoustic Lookups

- `POST /v1/lookup/ids`
  Body: `{ "keys": ["isrc:GBBKS9100012", "spotify:4uLU6hMCjMI75M1A2tKUQC", "https://soundcloud.com/artist/track"] }` (max 100 keys).
- `POST /v1/lookup/fingerprint`
  Body: `{ "fingerprint": [/* Chromaprint i32 array */], "duration_sec": 240, "limit": 5 }`.

## Auth, Tokens & Anonymous Clients

- `GET /v1/auth/config` — Returns `{ "github_enabled": bool, "dev_auth_enabled": bool }`.
- `GET /v1/auth/github` & `GET /v1/auth/github/callback` — GitHub OAuth2 flow (sets `sdx_session` HttpOnly cookie).
- `POST /v1/auth/dev-login` — Local dev login when `SOUNDEX_DEV_AUTH=1`.
- `GET /v1/auth/me` & `POST /v1/auth/logout` — Current account info and sign-out.
- `GET /v1/tokens`, `POST /v1/tokens`, `DELETE /v1/tokens/{id}` — Manage named `sdx_live_...` API tokens.
- `POST /v1/clients/register-anonymous` — Zero-friction anonymous registration returning `{ "client_id", "token", "claim_code" }`.
- `POST /v1/clients/claim` — Claim an anonymous client into the signed-in account using `claim_code`.

## Community Submissions & Voting

- `GET /v1/submissions?status=<pending|disputed|accepted|rejected>&limit=<1..100>`
  List submissions with endorsement and vote counts.
- `POST /v1/submissions` (Bearer token or session required; anonymous tokens allowed for non-edit kinds)
  Supported `kind` values:
  - `external_ref` (`track_id` | `release_id` | `artist_id`, `url`)
  - `track_create` (`title`, `artist_name`, `url`, `duration_ms?`, `isrc?`, `tags?`)
  - `dead_link_report` (`url` | `platform` + `external_id`)
  - `entity_edit` (`track_id`, `title?`, `duration_ms?`, `isrc?`) — authenticated accounts only
  - `audio_fingerprint` (`track_id`, `fingerprint`, `duration_sec`)
  - `audio_features` (`track_id`, `bpm?`, `musical_key?`, `scale?`, `lufs?`, `dynamic_range?`)
- `POST /v1/submissions/{id}/vote` (authenticated account required)
  Body: `{ "choice": "approve" | "reject", "reason": "..." }`.

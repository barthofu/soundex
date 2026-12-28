# Consensus & Trust Model

## Actors & Anti-Sybil Rules

Consensus counts **independent actors**, not API keys:
- Authenticated users have an `account_id` (via OAuth) and may own multiple `api_clients`. All keys belonging to the same account count as **one actor**.
- **Anonymous clients** can self-register (`POST /v1/clients/register-anonymous`) with zero friction (rate-limited + lightweight PoW). They receive a persistent `client_token` and can later be claimed by an authenticated account.
- Every endorsement records a `network_hash` (hashed IP/ASN) so multiple anonymous clients on the same network cannot self-validate.

## Trust Tiers

| Tier | Name | Weight | Requirement |
| --- | --- | --- | --- |
| `0` | New | `0.5` | Default for new accounts (< 7 days or < 5 accepted submissions) |
| `1` | Standard | `1.0` | >= 5 accepted submissions, < 15% rejection rate |
| `2` | Trusted | `2.0` | >= 50 accepted submissions, < 5% rejection rate |
| `3` | Maintainer | Override | Manually granted; immediate accept/reject |

Anonymous clients always carry weight `0.5` and require at least `4` distinct networks to auto-accept low/medium-risk submissions without an authenticated `Standard+` actor.

## Minimum Acceptance Thresholds

| Submission Kind | Min. Distinct Actors | Min. Total Weight | Notes |
| --- | --- | --- | --- |
| `external_ref` | 2 | 2.0 | Any `Standard+` reject vote moves to `disputed` |
| `audio_fingerprint` | 2 | 2.0 | Duration & Chromaprint similarity checked |
| `audio_features` | 2 | 2.0 | Statistical median aggregation |
| `track_create` | 2 | 3.0 | Requires artist, title, duration, and 1 source ref |
| `dead_link_report` | 3 | 3.0 | Requires distinct actors to avoid geo-block false positives |
| `entity_edit` | 3 | 5.0 | Authenticated accounts only |

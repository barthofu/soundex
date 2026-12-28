use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use soundex_core::consensus::{ConsensusConfig, Endorsement, VoteRecord, evaluate_consensus};
use soundex_core::models::{SubmissionKind, SubmissionStatus, TrustTier, VoteChoice};
use soundex_core::normalize::{normalize_text, parse_platform_ref};
use sqlx::{FromRow, PgPool, Postgres, Transaction};
use thiserror::Error;
use utoipa::ToSchema;
use uuid::Uuid;

use crate::auth::{AuthenticatedActor, sha256_hex, tier_from_i16};
use crate::ingest::IndexDocumentRow;

#[derive(Debug, Error)]
pub enum SubmissionError {
    #[error("Invalid submission: {0}")]
    Invalid(String),
    #[error("Submission not found")]
    NotFound,
    #[error("Database error: {0}")]
    Db(#[from] sqlx::Error),
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CreateSubmissionInput {
    ExternalRef {
        track_id: Option<Uuid>,
        release_id: Option<Uuid>,
        artist_id: Option<Uuid>,
        url: String,
    },
    TrackCreate {
        title: String,
        artist_name: String,
        duration_ms: Option<i32>,
        isrc: Option<String>,
        url: String,
        #[serde(default)]
        tags: Vec<String>,
    },
    DeadLinkReport {
        platform: Option<String>,
        external_id: Option<String>,
        url: Option<String>,
    },
    EntityEdit {
        track_id: Option<Uuid>,
        title: Option<String>,
        duration_ms: Option<i32>,
        isrc: Option<String>,
    },
    AudioFingerprint {
        track_id: Uuid,
        fingerprint: Vec<i32>,
        duration_sec: i32,
    },
    AudioFeatures {
        track_id: Uuid,
        bpm: Option<f32>,
        musical_key: Option<String>,
        scale: Option<String>,
        lufs: Option<f32>,
        dynamic_range: Option<f32>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, FromRow)]
pub struct SubmissionDto {
    pub id: Uuid,
    pub kind: String,
    pub target_track_id: Option<Uuid>,
    pub target_release_id: Option<Uuid>,
    pub target_artist_id: Option<Uuid>,
    pub payload: serde_json::Value,
    pub status: String,
    pub endorsement_count: i64,
    pub approve_votes: i64,
    pub reject_votes: i64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct SubmissionOutcome {
    pub submission_id: Uuid,
    pub status: SubmissionStatus,
    pub endorsement_count: usize,
    #[serde(skip)]
    pub search_docs: Vec<IndexDocumentRow>,
}

fn kind_str(kind: SubmissionKind) -> &'static str {
    match kind {
        SubmissionKind::ExternalRef => "external_ref",
        SubmissionKind::AudioFingerprint => "audio_fingerprint",
        SubmissionKind::AudioFeatures => "audio_features",
        SubmissionKind::TrackCreate => "track_create",
        SubmissionKind::DeadLinkReport => "dead_link_report",
        SubmissionKind::EntityEdit => "entity_edit",
    }
}

fn parse_kind(s: &str) -> Result<SubmissionKind, SubmissionError> {
    match s {
        "external_ref" => Ok(SubmissionKind::ExternalRef),
        "audio_fingerprint" => Ok(SubmissionKind::AudioFingerprint),
        "audio_features" => Ok(SubmissionKind::AudioFeatures),
        "track_create" => Ok(SubmissionKind::TrackCreate),
        "dead_link_report" => Ok(SubmissionKind::DeadLinkReport),
        "entity_edit" => Ok(SubmissionKind::EntityEdit),
        other => Err(SubmissionError::Invalid(format!(
            "Unknown submission kind: {other}"
        ))),
    }
}

fn status_str(status: SubmissionStatus) -> &'static str {
    match status {
        SubmissionStatus::Pending => "pending",
        SubmissionStatus::Accepted => "accepted",
        SubmissionStatus::Disputed => "disputed",
        SubmissionStatus::Rejected => "rejected",
    }
}

fn recalculate_trust_tier(accepted: i32, rejected: i32, current: i16) -> i16 {
    if current >= 3 {
        return 3;
    }
    let total = accepted + rejected;
    if total == 0 {
        return 0;
    }
    let reject_rate = rejected as f32 / total as f32;
    if accepted >= 50 && reject_rate < 0.05 {
        2
    } else if accepted >= 5 && reject_rate < 0.15 {
        1
    } else {
        0
    }
}

struct NormalizedProposal {
    kind: SubmissionKind,
    target_track_id: Option<Uuid>,
    target_release_id: Option<Uuid>,
    target_artist_id: Option<Uuid>,
    payload: serde_json::Value,
    dedupe_hash: String,
}

fn normalize_proposal(input: CreateSubmissionInput) -> Result<NormalizedProposal, SubmissionError> {
    match input {
        CreateSubmissionInput::ExternalRef {
            track_id,
            release_id,
            artist_id,
            url,
        } => {
            let targets =
                track_id.is_some() as u8 + release_id.is_some() as u8 + artist_id.is_some() as u8;
            if targets != 1 {
                return Err(SubmissionError::Invalid(
                    "Exactly one of track_id, release_id, or artist_id must be provided".into(),
                ));
            }
            let (platform, external_id) = parse_platform_ref(&url).ok_or_else(|| {
                SubmissionError::Invalid("Unsupported or invalid streaming URL".into())
            })?;
            let ref_kind = match platform.as_str() {
                "youtube" | "soundcloud" => "audio_stream",
                _ => "canonical_id",
            };
            let payload = serde_json::json!({
                "platform": platform,
                "external_id": external_id,
                "url": url.trim(),
                "ref_kind": ref_kind,
            });
            let target_key = track_id
                .or(release_id)
                .or(artist_id)
                .map(|id| id.to_string())
                .unwrap_or_default();
            let dedupe_hash = sha256_hex(&format!(
                "external_ref:{target_key}:{platform}:{external_id}"
            ));
            Ok(NormalizedProposal {
                kind: SubmissionKind::ExternalRef,
                target_track_id: track_id,
                target_release_id: release_id,
                target_artist_id: artist_id,
                payload,
                dedupe_hash,
            })
        }
        CreateSubmissionInput::TrackCreate {
            title,
            artist_name,
            duration_ms,
            isrc,
            url,
            tags,
        } => {
            let clean_title = normalize_text(&title);
            let clean_artist = normalize_text(&artist_name);
            if clean_title.is_empty() || clean_artist.is_empty() {
                return Err(SubmissionError::Invalid(
                    "title and artist_name are required".into(),
                ));
            }
            let (platform, external_id) = parse_platform_ref(&url).ok_or_else(|| {
                SubmissionError::Invalid("Unsupported or invalid source URL".into())
            })?;
            let clean_isrc = isrc
                .map(|s| s.trim().to_uppercase())
                .filter(|s| !s.is_empty());
            let clean_tags: Vec<String> = tags
                .into_iter()
                .map(|t| normalize_text(&t))
                .filter(|t| !t.is_empty())
                .take(10)
                .collect();
            let payload = serde_json::json!({
                "title": clean_title,
                "artist_name": clean_artist,
                "duration_ms": duration_ms,
                "isrc": clean_isrc,
                "platform": platform,
                "external_id": external_id,
                "url": url.trim(),
                "tags": clean_tags,
            });
            let dedupe_hash = sha256_hex(&format!("track_create:{platform}:{external_id}"));
            Ok(NormalizedProposal {
                kind: SubmissionKind::TrackCreate,
                target_track_id: None,
                target_release_id: None,
                target_artist_id: None,
                payload,
                dedupe_hash,
            })
        }
        CreateSubmissionInput::DeadLinkReport {
            platform,
            external_id,
            url,
        } => {
            let (p, ext) = if let Some(u) = url.as_deref() {
                parse_platform_ref(u).ok_or_else(|| {
                    SubmissionError::Invalid("Invalid URL for dead link report".into())
                })?
            } else {
                let p = platform
                    .map(|s| s.trim().to_lowercase())
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        SubmissionError::Invalid("platform or url is required".into())
                    })?;
                let ext = external_id
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        SubmissionError::Invalid("external_id or url is required".into())
                    })?;
                (p, ext)
            };
            let payload = serde_json::json!({
                "platform": p,
                "external_id": ext,
            });
            let dedupe_hash = sha256_hex(&format!("dead_link_report:{p}:{ext}"));
            Ok(NormalizedProposal {
                kind: SubmissionKind::DeadLinkReport,
                target_track_id: None,
                target_release_id: None,
                target_artist_id: None,
                payload,
                dedupe_hash,
            })
        }
        CreateSubmissionInput::EntityEdit {
            track_id,
            title,
            duration_ms,
            isrc,
        } => {
            let tid = track_id.ok_or_else(|| {
                SubmissionError::Invalid("track_id is required for entity_edit".into())
            })?;
            let clean_title = title.map(|t| normalize_text(&t)).filter(|t| !t.is_empty());
            let clean_isrc = isrc
                .map(|s| s.trim().to_uppercase())
                .filter(|s| !s.is_empty());
            if clean_title.is_none() && duration_ms.is_none() && clean_isrc.is_none() {
                return Err(SubmissionError::Invalid(
                    "At least one edited field is required".into(),
                ));
            }
            let payload = serde_json::json!({
                "title": clean_title,
                "duration_ms": duration_ms,
                "isrc": clean_isrc,
            });
            let dedupe_hash = sha256_hex(&format!("entity_edit:{tid}:{payload}"));
            Ok(NormalizedProposal {
                kind: SubmissionKind::EntityEdit,
                target_track_id: Some(tid),
                target_release_id: None,
                target_artist_id: None,
                payload,
                dedupe_hash,
            })
        }
        CreateSubmissionInput::AudioFingerprint {
            track_id,
            fingerprint,
            duration_sec,
        } => {
            if fingerprint.len() < 8 || duration_sec <= 0 {
                return Err(SubmissionError::Invalid(
                    "fingerprint (min 8 ints) and positive duration_sec are required".into(),
                ));
            }
            let payload = serde_json::json!({
                "fingerprint": fingerprint,
                "duration_sec": duration_sec,
            });
            let prefix: Vec<String> = fingerprint.iter().take(16).map(|v| v.to_string()).collect();
            let dedupe_hash = sha256_hex(&format!(
                "audio_fingerprint:{track_id}:{duration_sec}:{}",
                prefix.join(",")
            ));
            Ok(NormalizedProposal {
                kind: SubmissionKind::AudioFingerprint,
                target_track_id: Some(track_id),
                target_release_id: None,
                target_artist_id: None,
                payload,
                dedupe_hash,
            })
        }
        CreateSubmissionInput::AudioFeatures {
            track_id,
            bpm,
            musical_key,
            scale,
            lufs,
            dynamic_range,
        } => {
            if bpm.is_none() && musical_key.is_none() && lufs.is_none() && dynamic_range.is_none() {
                return Err(SubmissionError::Invalid(
                    "At least one audio feature (bpm, musical_key, lufs, dynamic_range) is required".into(),
                ));
            }
            let clean_key = musical_key
                .map(|k| normalize_text(&k))
                .filter(|k| !k.is_empty());
            let clean_scale = scale
                .map(|s| normalize_text(&s).to_lowercase())
                .filter(|s| !s.is_empty());
            let rounded_bpm = bpm.map(|v| (v * 2.0).round() / 2.0);
            let rounded_lufs = lufs.map(|v| (v * 2.0).round() / 2.0);
            let payload = serde_json::json!({
                "bpm": bpm,
                "musical_key": clean_key,
                "scale": clean_scale,
                "lufs": lufs,
                "dynamic_range": dynamic_range,
            });
            let dedupe_hash = sha256_hex(&format!(
                "audio_features:{track_id}:{rounded_bpm:?}:{clean_key:?}:{clean_scale:?}:{rounded_lufs:?}"
            ));
            Ok(NormalizedProposal {
                kind: SubmissionKind::AudioFeatures,
                target_track_id: Some(track_id),
                target_release_id: None,
                target_artist_id: None,
                payload,
                dedupe_hash,
            })
        }
    }
}

#[derive(FromRow)]
struct EndorsementRow {
    client_id: Uuid,
    account_id: Option<Uuid>,
    network_hash: String,
    is_anonymous: bool,
    trust_tier: Option<i16>,
}

#[derive(FromRow)]
struct VoteDbRow {
    account_id: Uuid,
    choice: String,
    trust_tier: i16,
}

#[derive(FromRow)]
struct SubmissionDbRow {
    id: Uuid,
    kind: String,
    target_track_id: Option<Uuid>,
    target_release_id: Option<Uuid>,
    target_artist_id: Option<Uuid>,
    payload: serde_json::Value,
    status: String,
}

async fn load_endorsements_and_votes(
    tx: &mut Transaction<'_, Postgres>,
    submission_id: Uuid,
) -> Result<(Vec<Endorsement>, Vec<VoteRecord>), sqlx::Error> {
    let e_rows = sqlx::query_as::<_, EndorsementRow>(
        "SELECT se.client_id, se.account_id, se.network_hash,
                COALESCE(c.is_anonymous, se.account_id IS NULL) AS is_anonymous,
                a.trust_tier
         FROM submission_endorsements se
         LEFT JOIN api_clients c ON c.id = se.client_id
         LEFT JOIN accounts a ON a.id = se.account_id
         WHERE se.submission_id = $1",
    )
    .bind(submission_id)
    .fetch_all(&mut **tx)
    .await?;

    let v_rows = sqlx::query_as::<_, VoteDbRow>(
        "SELECT v.account_id, v.choice, a.trust_tier
         FROM votes v
         JOIN accounts a ON a.id = v.account_id
         WHERE v.submission_id = $1",
    )
    .bind(submission_id)
    .fetch_all(&mut **tx)
    .await?;

    let endorsements = e_rows
        .into_iter()
        .map(|r| Endorsement {
            actor_id: r
                .account_id
                .map(|id| format!("acc:{id}"))
                .unwrap_or_else(|| format!("cli:{}", r.client_id)),
            trust_tier: r.trust_tier.map(tier_from_i16).unwrap_or(TrustTier::New),
            is_anonymous: r.is_anonymous,
            network_hash: r.network_hash,
        })
        .collect();

    let votes = v_rows
        .into_iter()
        .map(|r| VoteRecord {
            actor_id: format!("acc:{}", r.account_id),
            trust_tier: tier_from_i16(r.trust_tier),
            choice: if r.choice == "reject" {
                VoteChoice::Reject
            } else {
                VoteChoice::Approve
            },
        })
        .collect();

    Ok((endorsements, votes))
}

async fn apply_accepted_submission(
    tx: &mut Transaction<'_, Postgres>,
    sub: &SubmissionDbRow,
) -> Result<Vec<IndexDocumentRow>, SubmissionError> {
    let mut search_docs = Vec::new();
    match parse_kind(&sub.kind)? {
        SubmissionKind::ExternalRef => {
            let platform = sub.payload["platform"].as_str().unwrap_or_default();
            let external_id = sub.payload["external_id"].as_str().unwrap_or_default();
            let url = sub.payload["url"].as_str();
            let ref_kind = sub.payload["ref_kind"].as_str().unwrap_or("canonical_id");

            sqlx::query(
                "INSERT INTO external_refs (id, artist_id, release_id, track_id, platform, external_id, url, ref_kind, origin, status)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'community', 'verified')
                 ON CONFLICT (platform, external_id) DO UPDATE SET
                   url = COALESCE(EXCLUDED.url, external_refs.url),
                   health_status = 'active',
                   status = 'verified',
                   last_verified_at = NOW(),
                   updated_at = NOW()",
            )
            .bind(Uuid::now_v7())
            .bind(sub.target_artist_id)
            .bind(sub.target_release_id)
            .bind(sub.target_track_id)
            .bind(platform)
            .bind(external_id)
            .bind(url)
            .bind(ref_kind)
            .execute(&mut **tx)
            .await?;
        }
        SubmissionKind::TrackCreate => {
            let title = sub.payload["title"]
                .as_str()
                .unwrap_or_default()
                .to_string();
            let artist_name = sub.payload["artist_name"]
                .as_str()
                .unwrap_or_default()
                .to_string();
            let duration_ms = sub.payload["duration_ms"].as_i64().map(|v| v as i32);
            let isrc = sub.payload["isrc"].as_str().map(ToString::to_string);
            let platform = sub.payload["platform"].as_str().unwrap_or_default();
            let external_id = sub.payload["external_id"].as_str().unwrap_or_default();
            let url = sub.payload["url"].as_str();
            let tags: Vec<String> = sub.payload["tags"]
                .as_array()
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(ToString::to_string))
                        .collect()
                })
                .unwrap_or_default();

            // Reuse existing verified artist with exact case-insensitive name, or create a community artist
            let existing_artist: Option<Uuid> = sqlx::query_scalar(
                "SELECT id FROM artists WHERE LOWER(name) = LOWER($1) AND status = 'verified' ORDER BY popularity_score DESC LIMIT 1",
            )
            .bind(&artist_name)
            .fetch_optional(&mut **tx)
            .await?;

            let artist_id = match existing_artist {
                Some(id) => id,
                None => {
                    let id = Uuid::now_v7();
                    sqlx::query(
                        "INSERT INTO artists (id, name, origin, status)
                         VALUES ($1, $2, 'community', 'verified')",
                    )
                    .bind(id)
                    .bind(&artist_name)
                    .execute(&mut **tx)
                    .await?;
                    search_docs.push(IndexDocumentRow {
                        id,
                        entity_type: "artist".to_string(),
                        title: artist_name.clone(),
                        artist: None,
                        album: None,
                        isrc: None,
                        popularity: 0.0,
                    });
                    id
                }
            };

            let track_id = Uuid::now_v7();
            sqlx::query(
                "INSERT INTO tracks (id, title, duration_ms, isrc, tags, origin, status)
                 VALUES ($1, $2, $3, $4, $5, 'community', 'verified')",
            )
            .bind(track_id)
            .bind(&title)
            .bind(duration_ms)
            .bind(&isrc)
            .bind(&tags)
            .execute(&mut **tx)
            .await?;

            sqlx::query(
                "INSERT INTO track_artists (track_id, artist_id, role, position)
                 VALUES ($1, $2, 'main', 0)
                 ON CONFLICT DO NOTHING",
            )
            .bind(track_id)
            .bind(artist_id)
            .execute(&mut **tx)
            .await?;

            let ref_kind = match platform {
                "youtube" | "soundcloud" => "audio_stream",
                _ => "canonical_id",
            };
            sqlx::query(
                "INSERT INTO external_refs (id, track_id, platform, external_id, url, ref_kind, origin, status)
                 VALUES ($1, $2, $3, $4, $5, $6, 'community', 'verified')
                 ON CONFLICT (platform, external_id) DO NOTHING",
            )
            .bind(Uuid::now_v7())
            .bind(track_id)
            .bind(platform)
            .bind(external_id)
            .bind(url)
            .bind(ref_kind)
            .execute(&mut **tx)
            .await?;

            sqlx::query("UPDATE submissions SET target_track_id = $1 WHERE id = $2")
                .bind(track_id)
                .bind(sub.id)
                .execute(&mut **tx)
                .await?;

            search_docs.push(IndexDocumentRow {
                id: track_id,
                entity_type: "track".to_string(),
                title,
                artist: Some(artist_name),
                album: None,
                isrc,
                popularity: 0.0,
            });
        }
        SubmissionKind::DeadLinkReport => {
            let platform = sub.payload["platform"].as_str().unwrap_or_default();
            let external_id = sub.payload["external_id"].as_str().unwrap_or_default();
            sqlx::query(
                "UPDATE external_refs SET health_status = 'dead', updated_at = NOW()
                 WHERE platform = $1 AND external_id = $2",
            )
            .bind(platform)
            .bind(external_id)
            .execute(&mut **tx)
            .await?;
        }
        SubmissionKind::EntityEdit => {
            if let Some(tid) = sub.target_track_id {
                let title = sub.payload["title"].as_str();
                let duration_ms = sub.payload["duration_ms"].as_i64().map(|v| v as i32);
                let isrc = sub.payload["isrc"].as_str();
                sqlx::query(
                    "UPDATE tracks
                     SET title = COALESCE($2, title),
                         duration_ms = COALESCE($3, duration_ms),
                         isrc = COALESCE($4, isrc),
                         updated_at = NOW()
                     WHERE id = $1",
                )
                .bind(tid)
                .bind(title)
                .bind(duration_ms)
                .bind(isrc)
                .execute(&mut **tx)
                .await?;
            }
        }
        SubmissionKind::AudioFingerprint => {
            if let Some(tid) = sub.target_track_id {
                let fp: Vec<i32> = sub.payload["fingerprint"]
                    .as_array()
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|v| v.as_i64().map(|n| n as i32))
                            .collect()
                    })
                    .unwrap_or_default();
                let duration_sec = sub.payload["duration_sec"].as_i64().unwrap_or(0) as i32;
                if !fp.is_empty() && duration_sec > 0 {
                    sqlx::query(
                        "INSERT INTO audio_fingerprints (id, track_id, fingerprint, duration_sec, origin, status)
                         VALUES ($1, $2, $3, $4, 'community', 'verified')",
                    )
                    .bind(Uuid::now_v7())
                    .bind(tid)
                    .bind(&fp)
                    .bind(duration_sec)
                    .execute(&mut **tx)
                    .await?;
                }
            }
        }
        SubmissionKind::AudioFeatures => {
            if let Some(tid) = sub.target_track_id {
                let bpm = sub.payload["bpm"].as_f64().map(|v| v as f32);
                let musical_key = sub.payload["musical_key"].as_str();
                let scale = sub.payload["scale"].as_str();
                let lufs = sub.payload["lufs"].as_f64().map(|v| v as f32);
                let dynamic_range = sub.payload["dynamic_range"].as_f64().map(|v| v as f32);

                sqlx::query(
                    "INSERT INTO audio_features (track_id, bpm, musical_key, scale, lufs, dynamic_range, sample_count)
                     VALUES ($1, $2, $3, $4, $5, $6, 1)
                     ON CONFLICT (track_id) DO UPDATE SET
                       bpm = CASE
                           WHEN EXCLUDED.bpm IS NULL THEN audio_features.bpm
                           WHEN audio_features.bpm IS NULL THEN EXCLUDED.bpm
                           ELSE (audio_features.bpm * audio_features.sample_count + EXCLUDED.bpm) / (audio_features.sample_count + 1)
                       END,
                       musical_key = COALESCE(EXCLUDED.musical_key, audio_features.musical_key),
                       scale = COALESCE(EXCLUDED.scale, audio_features.scale),
                       lufs = CASE
                           WHEN EXCLUDED.lufs IS NULL THEN audio_features.lufs
                           WHEN audio_features.lufs IS NULL THEN EXCLUDED.lufs
                           ELSE (audio_features.lufs * audio_features.sample_count + EXCLUDED.lufs) / (audio_features.sample_count + 1)
                       END,
                       dynamic_range = CASE
                           WHEN EXCLUDED.dynamic_range IS NULL THEN audio_features.dynamic_range
                           WHEN audio_features.dynamic_range IS NULL THEN EXCLUDED.dynamic_range
                           ELSE (audio_features.dynamic_range * audio_features.sample_count + EXCLUDED.dynamic_range) / (audio_features.sample_count + 1)
                       END,
                       sample_count = audio_features.sample_count + 1,
                       updated_at = NOW()",
                )
                .bind(tid)
                .bind(bpm)
                .bind(musical_key)
                .bind(scale)
                .bind(lufs)
                .bind(dynamic_range)
                .execute(&mut **tx)
                .await?;
            }
        }
    }
    Ok(search_docs)
}

async fn update_contributor_stats(
    tx: &mut Transaction<'_, Postgres>,
    submission_id: Uuid,
    accepted: bool,
) -> Result<(), sqlx::Error> {
    let col = if accepted {
        "accepted_count"
    } else {
        "rejected_count"
    };
    let sql = format!(
        "UPDATE accounts SET {col} = {col} + 1, updated_at = NOW()
         WHERE id IN (
             SELECT DISTINCT account_id FROM submission_endorsements
             WHERE submission_id = $1 AND account_id IS NOT NULL
         )
         RETURNING id, accepted_count, rejected_count, trust_tier"
    );
    let rows: Vec<(Uuid, i32, i32, i16)> = sqlx::query_as(&sql)
        .bind(submission_id)
        .fetch_all(&mut **tx)
        .await?;

    for (acc_id, acc, rej, current_tier) in rows {
        let next_tier = recalculate_trust_tier(acc, rej, current_tier);
        if next_tier != current_tier {
            sqlx::query("UPDATE accounts SET trust_tier = $1 WHERE id = $2")
                .bind(next_tier)
                .bind(acc_id)
                .execute(&mut **tx)
                .await?;
        }
    }
    Ok(())
}

pub async fn submit_proposal(
    pool: &PgPool,
    actor: &AuthenticatedActor,
    network_hash: &str,
    input: CreateSubmissionInput,
    cfg: &ConsensusConfig,
) -> Result<SubmissionOutcome, SubmissionError> {
    let client_id = actor
        .client_id
        .ok_or_else(|| SubmissionError::Invalid("API client token required to submit".into()))?;
    let normalized = normalize_proposal(input)?;
    let mut tx = pool.begin().await?;

    let existing = sqlx::query_as::<_, SubmissionDbRow>(
        "SELECT id, kind, target_track_id, target_release_id, target_artist_id, payload, status
         FROM submissions
         WHERE dedupe_hash = $1 AND status IN ('pending', 'disputed')",
    )
    .bind(&normalized.dedupe_hash)
    .fetch_optional(&mut *tx)
    .await?;

    let sub = match existing {
        Some(row) => row,
        None => {
            let id = Uuid::now_v7();
            sqlx::query_as::<_, SubmissionDbRow>(
                "INSERT INTO submissions (id, kind, dedupe_hash, target_track_id, target_release_id, target_artist_id, payload, status)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, 'pending')
                 RETURNING id, kind, target_track_id, target_release_id, target_artist_id, payload, status",
            )
            .bind(id)
            .bind(kind_str(normalized.kind))
            .bind(&normalized.dedupe_hash)
            .bind(normalized.target_track_id)
            .bind(normalized.target_release_id)
            .bind(normalized.target_artist_id)
            .bind(&normalized.payload)
            .fetch_one(&mut *tx)
            .await?
        }
    };

    sqlx::query(
        "INSERT INTO submission_endorsements (submission_id, client_id, account_id, network_hash)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (submission_id, client_id) DO NOTHING",
    )
    .bind(sub.id)
    .bind(client_id)
    .bind(actor.account_id)
    .bind(network_hash)
    .execute(&mut *tx)
    .await?;

    let (endorsements, votes) = load_endorsements_and_votes(&mut tx, sub.id).await?;
    let decision = evaluate_consensus(normalized.kind, &endorsements, &votes, cfg);
    let mut search_docs = Vec::new();

    if status_str(decision) != sub.status {
        sqlx::query("UPDATE submissions SET status = $1, updated_at = NOW() WHERE id = $2")
            .bind(status_str(decision))
            .bind(sub.id)
            .execute(&mut *tx)
            .await?;

        if decision == SubmissionStatus::Accepted {
            search_docs = apply_accepted_submission(&mut tx, &sub).await?;
            update_contributor_stats(&mut tx, sub.id, true).await?;
        }
    }

    tx.commit().await?;

    Ok(SubmissionOutcome {
        submission_id: sub.id,
        status: decision,
        endorsement_count: endorsements.len(),
        search_docs,
    })
}

pub async fn vote_on_submission(
    pool: &PgPool,
    submission_id: Uuid,
    account_id: Uuid,
    choice: VoteChoice,
    reason: Option<String>,
    cfg: &ConsensusConfig,
) -> Result<SubmissionOutcome, SubmissionError> {
    let mut tx = pool.begin().await?;
    let sub = sqlx::query_as::<_, SubmissionDbRow>(
        "SELECT id, kind, target_track_id, target_release_id, target_artist_id, payload, status
         FROM submissions
         WHERE id = $1
         FOR UPDATE",
    )
    .bind(submission_id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(SubmissionError::NotFound)?;

    if sub.status == "accepted" || sub.status == "rejected" {
        return Err(SubmissionError::Invalid(
            "Submission is already finalized".into(),
        ));
    }

    let choice_str = match choice {
        VoteChoice::Approve => "approve",
        VoteChoice::Reject => "reject",
    };

    sqlx::query(
        "INSERT INTO votes (submission_id, account_id, choice, reason)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (submission_id, account_id) DO UPDATE SET
           choice = EXCLUDED.choice,
           reason = EXCLUDED.reason",
    )
    .bind(submission_id)
    .bind(account_id)
    .bind(choice_str)
    .bind(reason)
    .execute(&mut *tx)
    .await?;

    let (endorsements, votes) = load_endorsements_and_votes(&mut tx, submission_id).await?;
    let kind = parse_kind(&sub.kind)?;
    let decision = evaluate_consensus(kind, &endorsements, &votes, cfg);
    let mut search_docs = Vec::new();

    if status_str(decision) != sub.status {
        sqlx::query("UPDATE submissions SET status = $1, updated_at = NOW() WHERE id = $2")
            .bind(status_str(decision))
            .bind(submission_id)
            .execute(&mut *tx)
            .await?;

        if decision == SubmissionStatus::Accepted {
            search_docs = apply_accepted_submission(&mut tx, &sub).await?;
            update_contributor_stats(&mut tx, submission_id, true).await?;
        } else if decision == SubmissionStatus::Rejected {
            update_contributor_stats(&mut tx, submission_id, false).await?;
        }
    }

    tx.commit().await?;

    Ok(SubmissionOutcome {
        submission_id,
        status: decision,
        endorsement_count: endorsements.len(),
        search_docs,
    })
}

pub async fn list_submissions(
    pool: &PgPool,
    status_filter: Option<&str>,
    limit: i64,
) -> Result<Vec<SubmissionDto>, sqlx::Error> {
    sqlx::query_as::<_, SubmissionDto>(
        "SELECT s.id, s.kind, s.target_track_id, s.target_release_id, s.target_artist_id,
                s.payload, s.status,
                (SELECT COUNT(*) FROM submission_endorsements se WHERE se.submission_id = s.id) AS endorsement_count,
                (SELECT COUNT(*) FROM votes v WHERE v.submission_id = s.id AND v.choice = 'approve') AS approve_votes,
                (SELECT COUNT(*) FROM votes v WHERE v.submission_id = s.id AND v.choice = 'reject') AS reject_votes,
                s.created_at, s.updated_at
         FROM submissions s
         WHERE ($1::text IS NULL OR s.status = $1)
         ORDER BY s.created_at DESC
         LIMIT $2",
    )
    .bind(status_filter)
    .bind(limit)
    .fetch_all(pool)
    .await
}

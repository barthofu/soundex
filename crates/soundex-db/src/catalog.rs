use std::collections::HashMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use soundex_core::models::AudioFeatures;
use soundex_core::normalize::parse_platform_ref;
use sqlx::{FromRow, PgPool};
use utoipa::ToSchema;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, FromRow)]
pub struct ExternalRefDto {
    pub platform: String,
    pub external_id: String,
    pub url: Option<String>,
    pub ref_kind: String,
    pub health_status: String,
    pub origin: String,
    pub status: String,
    pub last_verified_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, FromRow)]
pub struct ArtistSummary {
    pub id: Uuid,
    pub name: String,
    pub role: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, FromRow)]
pub struct ReleaseSummary {
    pub id: Uuid,
    pub title: String,
    pub release_type: Option<String>,
    pub release_date: Option<String>,
    pub cover_url: Option<String>,
    pub popularity_score: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, FromRow)]
pub struct TrackSummary {
    pub id: Uuid,
    pub title: String,
    pub duration_ms: Option<i32>,
    pub isrc: Option<String>,
    pub disc_number: Option<i32>,
    pub track_number: Option<i32>,
    pub popularity_score: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ArtistDetails {
    pub id: Uuid,
    pub name: String,
    pub sort_name: Option<String>,
    pub country: Option<String>,
    pub tags: Vec<String>,
    pub image_url: Option<String>,
    pub origin: String,
    pub status: String,
    pub popularity_score: f64,
    pub releases: Vec<ReleaseSummary>,
    pub top_tracks: Vec<TrackSummary>,
    pub external_refs: Vec<ExternalRefDto>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ReleaseDetails {
    pub id: Uuid,
    pub title: String,
    pub release_type: Option<String>,
    pub release_date: Option<String>,
    pub label: Option<String>,
    pub catalog_number: Option<String>,
    pub cover_url: Option<String>,
    pub origin: String,
    pub status: String,
    pub popularity_score: f64,
    pub tracks: Vec<TrackSummary>,
    pub external_refs: Vec<ExternalRefDto>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TrackDetails {
    pub id: Uuid,
    pub title: String,
    pub duration_ms: Option<i32>,
    pub isrc: Option<String>,
    pub tags: Vec<String>,
    pub origin: String,
    pub status: String,
    pub popularity_score: f64,
    pub artists: Vec<ArtistSummary>,
    pub releases: Vec<ReleaseSummary>,
    pub external_refs: Vec<ExternalRefDto>,
    pub audio_features: Option<AudioFeatures>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct LookupMatch {
    pub key: String,
    pub entity_type: String,
    pub id: Uuid,
    pub title: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, FromRow)]
pub struct CatalogStats {
    pub artists: i64,
    pub albums: i64,
    pub tracks: i64,
    pub external_refs: i64,
}

pub async fn get_catalog_stats(pool: &PgPool) -> Result<CatalogStats, sqlx::Error> {
    sqlx::query_as::<_, CatalogStats>(
        "SELECT
            (SELECT COUNT(*) FROM artists WHERE status = 'verified') AS artists,
            (SELECT COUNT(*) FROM releases WHERE status = 'verified') AS albums,
            (SELECT COUNT(*) FROM tracks WHERE status = 'verified') AS tracks,
            (SELECT COUNT(*) FROM external_refs WHERE status = 'verified') AS external_refs",
    )
    .fetch_one(pool)
    .await
}

#[derive(FromRow)]
struct ArtistRow {
    id: Uuid,
    name: String,
    sort_name: Option<String>,
    country: Option<String>,
    tags: Vec<String>,
    image_url: Option<String>,
    origin: String,
    status: String,
    popularity_score: f64,
}

#[derive(FromRow)]
struct ReleaseRow {
    id: Uuid,
    title: String,
    release_type: Option<String>,
    release_date: Option<String>,
    label: Option<String>,
    catalog_number: Option<String>,
    cover_url: Option<String>,
    origin: String,
    status: String,
    popularity_score: f64,
}

#[derive(FromRow)]
struct TrackRow {
    id: Uuid,
    title: String,
    duration_ms: Option<i32>,
    isrc: Option<String>,
    tags: Vec<String>,
    origin: String,
    status: String,
    popularity_score: f64,
}

#[derive(FromRow)]
struct AudioFeaturesRow {
    track_id: Uuid,
    bpm: Option<f32>,
    musical_key: Option<String>,
    scale: Option<String>,
    lufs: Option<f32>,
    dynamic_range: Option<f32>,
    sample_count: i32,
}

pub async fn get_artist_details(
    pool: &PgPool,
    id: Uuid,
) -> Result<Option<ArtistDetails>, sqlx::Error> {
    let Some(artist) = sqlx::query_as::<_, ArtistRow>(
        "SELECT id, name, sort_name, country, tags, image_url, origin, status, popularity_score
         FROM artists
         WHERE id = $1 AND status <> 'rejected'",
    )
    .bind(id)
    .fetch_optional(pool)
    .await?
    else {
        return Ok(None);
    };

    let releases = sqlx::query_as::<_, ReleaseSummary>(
        "SELECT DISTINCT r.id, r.title, r.release_type, r.release_date, r.cover_url, r.popularity_score
         FROM releases r
         JOIN release_tracks rt ON rt.release_id = r.id
         JOIN track_artists ta ON ta.track_id = rt.track_id
         WHERE ta.artist_id = $1 AND r.status <> 'rejected'
         ORDER BY r.popularity_score DESC, r.release_date DESC NULLS LAST
         LIMIT 100",
    )
    .bind(id)
    .fetch_all(pool)
    .await?;

    let top_tracks = sqlx::query_as::<_, TrackSummary>(
        "SELECT t.id, t.title, t.duration_ms, t.isrc,
                NULL::integer AS disc_number, NULL::integer AS track_number,
                t.popularity_score
         FROM tracks t
         JOIN track_artists ta ON ta.track_id = t.id
         WHERE ta.artist_id = $1 AND t.status <> 'rejected'
         ORDER BY t.popularity_score DESC
         LIMIT 25",
    )
    .bind(id)
    .fetch_all(pool)
    .await?;

    let external_refs = sqlx::query_as::<_, ExternalRefDto>(
        "SELECT platform, external_id, url, ref_kind, health_status, origin, status, last_verified_at
         FROM external_refs
         WHERE artist_id = $1 AND status <> 'rejected'
         ORDER BY platform, external_id",
    )
    .bind(id)
    .fetch_all(pool)
    .await?;

    Ok(Some(ArtistDetails {
        id: artist.id,
        name: artist.name,
        sort_name: artist.sort_name,
        country: artist.country,
        tags: artist.tags,
        image_url: artist.image_url,
        origin: artist.origin,
        status: artist.status,
        popularity_score: artist.popularity_score,
        releases,
        top_tracks,
        external_refs,
    }))
}

pub async fn get_release_details(
    pool: &PgPool,
    id: Uuid,
) -> Result<Option<ReleaseDetails>, sqlx::Error> {
    let Some(release) = sqlx::query_as::<_, ReleaseRow>(
        "SELECT id, title, release_type, release_date, label, catalog_number, cover_url, origin, status, popularity_score
         FROM releases
         WHERE id = $1 AND status <> 'rejected'",
    )
    .bind(id)
    .fetch_optional(pool)
    .await?
    else {
        return Ok(None);
    };

    let tracks = sqlx::query_as::<_, TrackSummary>(
        "SELECT t.id, t.title, t.duration_ms, t.isrc,
                rt.disc_number, rt.track_number, t.popularity_score
         FROM release_tracks rt
         JOIN tracks t ON t.id = rt.track_id
         WHERE rt.release_id = $1 AND t.status <> 'rejected'
         ORDER BY rt.disc_number ASC, rt.track_number ASC",
    )
    .bind(id)
    .fetch_all(pool)
    .await?;

    let external_refs = sqlx::query_as::<_, ExternalRefDto>(
        "SELECT platform, external_id, url, ref_kind, health_status, origin, status, last_verified_at
         FROM external_refs
         WHERE release_id = $1 AND status <> 'rejected'
         ORDER BY platform, external_id",
    )
    .bind(id)
    .fetch_all(pool)
    .await?;

    Ok(Some(ReleaseDetails {
        id: release.id,
        title: release.title,
        release_type: release.release_type,
        release_date: release.release_date,
        label: release.label,
        catalog_number: release.catalog_number,
        cover_url: release.cover_url,
        origin: release.origin,
        status: release.status,
        popularity_score: release.popularity_score,
        tracks,
        external_refs,
    }))
}

pub async fn get_track_details(
    pool: &PgPool,
    id: Uuid,
) -> Result<Option<TrackDetails>, sqlx::Error> {
    let Some(track) = sqlx::query_as::<_, TrackRow>(
        "SELECT id, title, duration_ms, isrc, tags, origin, status, popularity_score
         FROM tracks
         WHERE id = $1 AND status <> 'rejected'",
    )
    .bind(id)
    .fetch_optional(pool)
    .await?
    else {
        return Ok(None);
    };

    let artists = sqlx::query_as::<_, ArtistSummary>(
        "SELECT a.id, a.name, ta.role
         FROM track_artists ta
         JOIN artists a ON a.id = ta.artist_id
         WHERE ta.track_id = $1 AND a.status <> 'rejected'
         ORDER BY ta.position ASC",
    )
    .bind(id)
    .fetch_all(pool)
    .await?;

    let releases = sqlx::query_as::<_, ReleaseSummary>(
        "SELECT r.id, r.title, r.release_type, r.release_date, r.cover_url, r.popularity_score
         FROM release_tracks rt
         JOIN releases r ON r.id = rt.release_id
         WHERE rt.track_id = $1 AND r.status <> 'rejected'
         ORDER BY r.popularity_score DESC",
    )
    .bind(id)
    .fetch_all(pool)
    .await?;

    let external_refs = sqlx::query_as::<_, ExternalRefDto>(
        "SELECT platform, external_id, url, ref_kind, health_status, origin, status, last_verified_at
         FROM external_refs
         WHERE track_id = $1 AND status <> 'rejected'
         ORDER BY platform, external_id",
    )
    .bind(id)
    .fetch_all(pool)
    .await?;

    let audio_features = sqlx::query_as::<_, AudioFeaturesRow>(
        "SELECT track_id, bpm, musical_key, scale, lufs, dynamic_range, sample_count
         FROM audio_features
         WHERE track_id = $1",
    )
    .bind(id)
    .fetch_optional(pool)
    .await?
    .map(|row| AudioFeatures {
        track_id: row.track_id,
        bpm: row.bpm,
        musical_key: row.musical_key,
        scale: row.scale,
        lufs: row.lufs,
        dynamic_range: row.dynamic_range,
        sample_count: row.sample_count,
    });

    Ok(Some(TrackDetails {
        id: track.id,
        title: track.title,
        duration_ms: track.duration_ms,
        isrc: track.isrc,
        tags: track.tags,
        origin: track.origin,
        status: track.status,
        popularity_score: track.popularity_score,
        artists,
        releases,
        external_refs,
        audio_features,
    }))
}

#[derive(FromRow)]
struct IsrcMatchRow {
    isrc: String,
    id: Uuid,
    title: String,
}

#[derive(FromRow)]
struct RefMatchRow {
    platform: String,
    external_id: String,
    track_id: Option<Uuid>,
    release_id: Option<Uuid>,
    artist_id: Option<Uuid>,
    track_title: Option<String>,
    release_title: Option<String>,
    artist_name: Option<String>,
}

pub async fn lookup_ids(pool: &PgPool, keys: &[String]) -> Result<Vec<LookupMatch>, sqlx::Error> {
    let mut isrc_to_keys: HashMap<String, Vec<String>> = HashMap::new();
    let mut ref_to_keys: HashMap<(String, String), Vec<String>> = HashMap::new();

    for raw_key in keys {
        let trimmed = raw_key.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some(isrc) = trimmed.strip_prefix("isrc:") {
            let clean = isrc.trim().to_uppercase();
            if !clean.is_empty() {
                isrc_to_keys.entry(clean).or_default().push(raw_key.clone());
            }
        } else if let Some((platform, ext_id)) = parse_platform_ref(trimmed) {
            ref_to_keys
                .entry((platform, ext_id))
                .or_default()
                .push(raw_key.clone());
        } else if let Some((platform, ext_id)) = trimmed.split_once(':') {
            let p = platform.trim().to_lowercase();
            let id = ext_id.trim().to_string();
            if !p.is_empty() && !id.is_empty() {
                ref_to_keys.entry((p, id)).or_default().push(raw_key.clone());
            }
        }
    }

    let mut matches = Vec::new();

    if !isrc_to_keys.is_empty() {
        let isrcs: Vec<String> = isrc_to_keys.keys().cloned().collect();
        let rows = sqlx::query_as::<_, IsrcMatchRow>(
            "SELECT DISTINCT ON (isrc) isrc, id, title
             FROM tracks
             WHERE isrc = ANY($1) AND status <> 'rejected'
             ORDER BY isrc, popularity_score DESC",
        )
        .bind(&isrcs)
        .fetch_all(pool)
        .await?;

        for row in rows {
            if let Some(orig_keys) = isrc_to_keys.get(&row.isrc) {
                for key in orig_keys {
                    matches.push(LookupMatch {
                        key: key.clone(),
                        entity_type: "track".to_string(),
                        id: row.id,
                        title: row.title.clone(),
                    });
                }
            }
        }
    }

    if !ref_to_keys.is_empty() {
        let (platforms, ext_ids): (Vec<String>, Vec<String>) =
            ref_to_keys.keys().cloned().unzip();
        let rows = sqlx::query_as::<_, RefMatchRow>(
            "SELECT er.platform, er.external_id,
                    er.track_id, er.release_id, er.artist_id,
                    t.title AS track_title,
                    r.title AS release_title,
                    a.name AS artist_name
             FROM external_refs er
             JOIN UNNEST($1::text[], $2::text[]) AS q(platform, external_id)
               ON er.platform = q.platform AND er.external_id = q.external_id
             LEFT JOIN tracks t ON t.id = er.track_id
             LEFT JOIN releases r ON r.id = er.release_id
             LEFT JOIN artists a ON a.id = er.artist_id
             WHERE er.status <> 'rejected'",
        )
        .bind(&platforms)
        .bind(&ext_ids)
        .fetch_all(pool)
        .await?;

        for row in rows {
            let (entity_type, id, title) = if let (Some(id), Some(title)) =
                (row.track_id, row.track_title)
            {
                ("track", id, title)
            } else if let (Some(id), Some(title)) = (row.release_id, row.release_title) {
                ("album", id, title)
            } else if let (Some(id), Some(title)) = (row.artist_id, row.artist_name) {
                ("artist", id, title)
            } else {
                continue;
            };

            if let Some(orig_keys) = ref_to_keys.get(&(row.platform, row.external_id)) {
                for key in orig_keys {
                    matches.push(LookupMatch {
                        key: key.clone(),
                        entity_type: entity_type.to_string(),
                        id,
                        title: title.clone(),
                    });
                }
            }
        }
    }

    Ok(matches)
}

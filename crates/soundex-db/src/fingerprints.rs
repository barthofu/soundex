use serde::{Deserialize, Serialize};
use soundex_core::fingerprint::score_fingerprint;
use sqlx::{FromRow, PgPool};
use utoipa::ToSchema;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct FingerprintMatch {
    pub track_id: Uuid,
    pub title: String,
    pub duration_ms: Option<i32>,
    pub score: f32,
}

#[derive(FromRow)]
struct CandidateRow {
    track_id: Uuid,
    title: String,
    duration_ms: Option<i32>,
    fingerprint: Vec<i32>,
}

pub async fn lookup_fingerprint(
    pool: &PgPool,
    query_fp: &[i32],
    duration_sec: i32,
    limit: i64,
) -> Result<Vec<FingerprintMatch>, sqlx::Error> {
    if query_fp.is_empty() {
        return Ok(Vec::new());
    }

    let candidates = sqlx::query_as::<_, CandidateRow>(
        "SELECT af.track_id, t.title, t.duration_ms, af.fingerprint
         FROM audio_fingerprints af
         JOIN tracks t ON t.id = af.track_id
         WHERE af.fingerprint && $1::integer[]
           AND ABS(af.duration_sec - $2) <= 15
           AND af.status <> 'rejected'
           AND t.status <> 'rejected'
         LIMIT 50",
    )
    .bind(query_fp)
    .bind(duration_sec)
    .fetch_all(pool)
    .await?;

    let mut matches: Vec<FingerprintMatch> = candidates
        .into_iter()
        .map(|row| FingerprintMatch {
            track_id: row.track_id,
            title: row.title,
            duration_ms: row.duration_ms,
            score: score_fingerprint(query_fp, &row.fingerprint),
        })
        .filter(|m| m.score >= 0.70)
        .collect();

    matches.sort_by(|a, b| b.score.total_cmp(&a.score));
    matches.truncate(limit.clamp(1, 25) as usize);
    Ok(matches)
}

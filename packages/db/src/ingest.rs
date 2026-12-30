use sqlx::{FromRow, PgPool};
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct IngestArtist {
    pub id: Uuid,
    pub name: String,
    pub sort_name: Option<String>,
    pub country: Option<String>,
    pub tags: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct IngestRelease {
    pub id: Uuid,
    pub title: String,
    pub release_type: Option<String>,
    pub release_date: Option<String>,
    pub cover_url: Option<String>,
}

#[derive(Debug, Clone)]
pub struct IngestTrack {
    pub id: Uuid,
    pub title: String,
    pub duration_ms: Option<i32>,
    pub isrc: Option<String>,
    pub tags: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct IngestTrackArtist {
    pub track_id: Uuid,
    pub artist_id: Uuid,
    pub role: String,
    pub position: i32,
}

#[derive(Debug, Clone)]
pub struct IngestReleaseTrack {
    pub release_id: Uuid,
    pub track_id: Uuid,
    pub disc_number: i32,
    pub track_number: i32,
}

#[derive(Debug, Clone)]
pub struct IngestExternalRef {
    pub id: Uuid,
    pub artist_id: Option<Uuid>,
    pub release_id: Option<Uuid>,
    pub track_id: Option<Uuid>,
    pub platform: String,
    pub external_id: String,
    pub url: Option<String>,
    pub ref_kind: String,
}

#[derive(Debug, Clone, FromRow)]
pub struct IndexDocumentRow {
    pub id: Uuid,
    pub entity_type: String,
    pub title: String,
    pub artist: Option<String>,
    pub album: Option<String>,
    pub isrc: Option<String>,
    pub popularity: f64,
}

pub async fn upsert_mb_artists(pool: &PgPool, batch: &[IngestArtist]) -> Result<(), sqlx::Error> {
    upsert_artists_with_origin(pool, batch, "musicbrainz").await
}

pub async fn upsert_discogs_artists(
    pool: &PgPool,
    batch: &[IngestArtist],
) -> Result<(), sqlx::Error> {
    upsert_artists_with_origin(pool, batch, "discogs").await
}

async fn upsert_artists_with_origin(
    pool: &PgPool,
    batch: &[IngestArtist],
    origin: &str,
) -> Result<(), sqlx::Error> {
    if batch.is_empty() {
        return Ok(());
    }
    let ids: Vec<Uuid> = batch.iter().map(|a| a.id).collect();
    let names: Vec<&str> = batch.iter().map(|a| a.name.as_str()).collect();
    let sort_names: Vec<Option<&str>> = batch.iter().map(|a| a.sort_name.as_deref()).collect();
    let countries: Vec<Option<&str>> = batch.iter().map(|a| a.country.as_deref()).collect();
    let tags_json: Vec<serde_json::Value> = batch
        .iter()
        .map(|a| {
            serde_json::Value::Array(
                a.tags
                    .iter()
                    .cloned()
                    .map(serde_json::Value::String)
                    .collect(),
            )
        })
        .collect();

    sqlx::query(
        "WITH incoming AS (
             SELECT u.id, u.name, u.sort_name, u.country,
                    ARRAY(SELECT jsonb_array_elements_text(u.tags)) AS tags
             FROM UNNEST($1::uuid[], $2::text[], $3::text[], $4::text[], $5::jsonb[])
                  AS u(id, name, sort_name, country, tags)
         )
         INSERT INTO artists (id, name, sort_name, country, tags, origin, status)
         SELECT i.id, i.name, i.sort_name, i.country, i.tags, $6, 'verified'
         FROM incoming i
         LEFT JOIN artists a ON a.id = i.id
         WHERE a.id IS NULL
            OR (
              a.origin = $6
              AND (
                a.name IS DISTINCT FROM i.name
                OR a.sort_name IS DISTINCT FROM i.sort_name
                OR a.country IS DISTINCT FROM i.country
                OR a.tags IS DISTINCT FROM i.tags
              )
            )
         ON CONFLICT (id) DO UPDATE SET
           name = EXCLUDED.name,
           sort_name = EXCLUDED.sort_name,
           country = EXCLUDED.country,
           tags = EXCLUDED.tags,
           updated_at = NOW()
         WHERE artists.origin = $6
           AND (
             artists.name IS DISTINCT FROM EXCLUDED.name
             OR artists.sort_name IS DISTINCT FROM EXCLUDED.sort_name
             OR artists.country IS DISTINCT FROM EXCLUDED.country
             OR artists.tags IS DISTINCT FROM EXCLUDED.tags
           )",
    )
    .bind(&ids)
    .bind(&names)
    .bind(&sort_names)
    .bind(&countries)
    .bind(&tags_json)
    .bind(origin)
    .execute(pool)
    .await?;

    Ok(())
}

pub async fn upsert_mb_releases(pool: &PgPool, batch: &[IngestRelease]) -> Result<(), sqlx::Error> {
    upsert_releases_with_origin(pool, batch, "musicbrainz").await
}

pub async fn upsert_discogs_releases(
    pool: &PgPool,
    batch: &[IngestRelease],
) -> Result<(), sqlx::Error> {
    upsert_releases_with_origin(pool, batch, "discogs").await
}

async fn upsert_releases_with_origin(
    pool: &PgPool,
    batch: &[IngestRelease],
    origin: &str,
) -> Result<(), sqlx::Error> {
    if batch.is_empty() {
        return Ok(());
    }
    let ids: Vec<Uuid> = batch.iter().map(|r| r.id).collect();
    let titles: Vec<&str> = batch.iter().map(|r| r.title.as_str()).collect();
    let release_types: Vec<Option<&str>> =
        batch.iter().map(|r| r.release_type.as_deref()).collect();
    let release_dates: Vec<Option<&str>> =
        batch.iter().map(|r| r.release_date.as_deref()).collect();
    let cover_urls: Vec<Option<&str>> = batch.iter().map(|r| r.cover_url.as_deref()).collect();

    sqlx::query(
        "WITH incoming AS (
             SELECT u.id, u.title, u.release_type, u.release_date, u.cover_url
             FROM UNNEST($1::uuid[], $2::text[], $3::text[], $4::text[], $5::text[])
                  AS u(id, title, release_type, release_date, cover_url)
         )
         INSERT INTO releases (id, title, release_type, release_date, cover_url, origin, status)
         SELECT i.id, i.title, i.release_type, i.release_date, i.cover_url, $6, 'verified'
         FROM incoming i
         LEFT JOIN releases r ON r.id = i.id
         WHERE r.id IS NULL
            OR (
              r.origin = $6
              AND (
                r.title IS DISTINCT FROM i.title
                OR r.release_type IS DISTINCT FROM i.release_type
                OR r.release_date IS DISTINCT FROM i.release_date
                OR (
                  i.cover_url IS NOT NULL
                  AND r.cover_url IS DISTINCT FROM i.cover_url
                )
              )
            )
         ON CONFLICT (id) DO UPDATE SET
           title = EXCLUDED.title,
           release_type = EXCLUDED.release_type,
           release_date = EXCLUDED.release_date,
           cover_url = COALESCE(EXCLUDED.cover_url, releases.cover_url),
           updated_at = NOW()
         WHERE releases.origin = $6
           AND (
             releases.title IS DISTINCT FROM EXCLUDED.title
             OR releases.release_type IS DISTINCT FROM EXCLUDED.release_type
             OR releases.release_date IS DISTINCT FROM EXCLUDED.release_date
             OR (
               EXCLUDED.cover_url IS NOT NULL
               AND releases.cover_url IS DISTINCT FROM EXCLUDED.cover_url
             )
           )",
    )
    .bind(&ids)
    .bind(&titles)
    .bind(&release_types)
    .bind(&release_dates)
    .bind(&cover_urls)
    .bind(origin)
    .execute(pool)
    .await?;

    Ok(())
}

pub async fn upsert_mb_tracks(pool: &PgPool, batch: &[IngestTrack]) -> Result<(), sqlx::Error> {
    upsert_tracks_with_origin(pool, batch, "musicbrainz").await
}

pub async fn upsert_discogs_tracks(
    pool: &PgPool,
    batch: &[IngestTrack],
) -> Result<(), sqlx::Error> {
    upsert_tracks_with_origin(pool, batch, "discogs").await
}

async fn upsert_tracks_with_origin(
    pool: &PgPool,
    batch: &[IngestTrack],
    origin: &str,
) -> Result<(), sqlx::Error> {
    if batch.is_empty() {
        return Ok(());
    }
    let ids: Vec<Uuid> = batch.iter().map(|t| t.id).collect();
    let titles: Vec<&str> = batch.iter().map(|t| t.title.as_str()).collect();
    let durations: Vec<Option<i32>> = batch.iter().map(|t| t.duration_ms).collect();
    let isrcs: Vec<Option<&str>> = batch.iter().map(|t| t.isrc.as_deref()).collect();
    let tags_json: Vec<serde_json::Value> = batch
        .iter()
        .map(|t| {
            serde_json::Value::Array(
                t.tags
                    .iter()
                    .cloned()
                    .map(serde_json::Value::String)
                    .collect(),
            )
        })
        .collect();

    sqlx::query(
        "WITH incoming AS (
             SELECT u.id, u.title, u.duration_ms, u.isrc,
                    ARRAY(SELECT jsonb_array_elements_text(u.tags)) AS tags
             FROM UNNEST($1::uuid[], $2::text[], $3::integer[], $4::text[], $5::jsonb[])
                  AS u(id, title, duration_ms, isrc, tags)
         )
         INSERT INTO tracks (id, title, duration_ms, isrc, tags, origin, status)
         SELECT i.id, i.title, i.duration_ms, i.isrc, i.tags, $6, 'verified'
         FROM incoming i
         LEFT JOIN tracks t ON t.id = i.id
         WHERE t.id IS NULL
            OR (
              t.origin = $6
              AND (
                t.title IS DISTINCT FROM i.title
                OR (
                  i.duration_ms IS NOT NULL
                  AND t.duration_ms IS DISTINCT FROM i.duration_ms
                )
                OR (
                  i.isrc IS NOT NULL
                  AND t.isrc IS DISTINCT FROM i.isrc
                )
                OR t.tags IS DISTINCT FROM i.tags
              )
            )
         ON CONFLICT (id) DO UPDATE SET
           title = EXCLUDED.title,
           duration_ms = COALESCE(EXCLUDED.duration_ms, tracks.duration_ms),
           isrc = COALESCE(EXCLUDED.isrc, tracks.isrc),
           tags = EXCLUDED.tags,
           updated_at = NOW()
         WHERE tracks.origin = $6
           AND (
             tracks.title IS DISTINCT FROM EXCLUDED.title
             OR (
               EXCLUDED.duration_ms IS NOT NULL
               AND tracks.duration_ms IS DISTINCT FROM EXCLUDED.duration_ms
             )
             OR (
               EXCLUDED.isrc IS NOT NULL
               AND tracks.isrc IS DISTINCT FROM EXCLUDED.isrc
             )
             OR tracks.tags IS DISTINCT FROM EXCLUDED.tags
           )",
    )
    .bind(&ids)
    .bind(&titles)
    .bind(&durations)
    .bind(&isrcs)
    .bind(&tags_json)
    .bind(origin)
    .execute(pool)
    .await?;

    Ok(())
}

pub async fn upsert_track_artists(
    pool: &PgPool,
    batch: &[IngestTrackArtist],
) -> Result<(), sqlx::Error> {
    if batch.is_empty() {
        return Ok(());
    }
    let track_ids: Vec<Uuid> = batch.iter().map(|x| x.track_id).collect();
    let artist_ids: Vec<Uuid> = batch.iter().map(|x| x.artist_id).collect();
    let roles: Vec<&str> = batch.iter().map(|x| x.role.as_str()).collect();
    let positions: Vec<i32> = batch.iter().map(|x| x.position).collect();

    sqlx::query(
        "INSERT INTO track_artists (track_id, artist_id, role, position)
         SELECT u.track_id, u.artist_id, u.role, u.position
         FROM UNNEST($1::uuid[], $2::uuid[], $3::text[], $4::integer[])
              AS u(track_id, artist_id, role, position)
         LEFT JOIN track_artists ta
           ON ta.track_id = u.track_id AND ta.artist_id = u.artist_id AND ta.role = u.role
         WHERE (
             ta.track_id IS NULL
             AND EXISTS (SELECT 1 FROM tracks t WHERE t.id = u.track_id)
             AND EXISTS (SELECT 1 FROM artists a WHERE a.id = u.artist_id)
         )
         OR (
             ta.track_id IS NOT NULL
             AND ta.position IS DISTINCT FROM u.position
         )
         ON CONFLICT (track_id, artist_id, role) DO UPDATE SET
           position = EXCLUDED.position
         WHERE track_artists.position IS DISTINCT FROM EXCLUDED.position",
    )
    .bind(&track_ids)
    .bind(&artist_ids)
    .bind(&roles)
    .bind(&positions)
    .execute(pool)
    .await?;

    Ok(())
}

pub async fn upsert_release_tracks(
    pool: &PgPool,
    batch: &[IngestReleaseTrack],
) -> Result<(), sqlx::Error> {
    if batch.is_empty() {
        return Ok(());
    }
    let release_ids: Vec<Uuid> = batch.iter().map(|x| x.release_id).collect();
    let track_ids: Vec<Uuid> = batch.iter().map(|x| x.track_id).collect();
    let disc_numbers: Vec<i32> = batch.iter().map(|x| x.disc_number).collect();
    let track_numbers: Vec<i32> = batch.iter().map(|x| x.track_number).collect();

    sqlx::query(
        "INSERT INTO release_tracks (release_id, track_id, disc_number, track_number)
         SELECT u.release_id, u.track_id, u.disc_number, u.track_number
         FROM UNNEST($1::uuid[], $2::uuid[], $3::integer[], $4::integer[])
              AS u(release_id, track_id, disc_number, track_number)
         LEFT JOIN release_tracks rt
           ON rt.release_id = u.release_id
          AND rt.track_id = u.track_id
          AND rt.disc_number = u.disc_number
          AND rt.track_number = u.track_number
         WHERE rt.release_id IS NULL
           AND EXISTS (SELECT 1 FROM releases r WHERE r.id = u.release_id)
           AND EXISTS (SELECT 1 FROM tracks t WHERE t.id = u.track_id)
         ON CONFLICT (release_id, track_id, disc_number, track_number) DO NOTHING",
    )
    .bind(&release_ids)
    .bind(&track_ids)
    .bind(&disc_numbers)
    .bind(&track_numbers)
    .execute(pool)
    .await?;

    Ok(())
}

pub async fn upsert_mb_external_refs(
    pool: &PgPool,
    batch: &[IngestExternalRef],
) -> Result<(), sqlx::Error> {
    upsert_external_refs_with_origin(pool, batch, "musicbrainz").await
}

pub async fn upsert_discogs_external_refs(
    pool: &PgPool,
    batch: &[IngestExternalRef],
) -> Result<(), sqlx::Error> {
    upsert_external_refs_with_origin(pool, batch, "discogs").await
}

async fn upsert_external_refs_with_origin(
    pool: &PgPool,
    batch: &[IngestExternalRef],
    origin: &str,
) -> Result<(), sqlx::Error> {
    if batch.is_empty() {
        return Ok(());
    }
    let ids: Vec<Uuid> = batch.iter().map(|x| x.id).collect();
    let artist_ids: Vec<Option<Uuid>> = batch.iter().map(|x| x.artist_id).collect();
    let release_ids: Vec<Option<Uuid>> = batch.iter().map(|x| x.release_id).collect();
    let track_ids: Vec<Option<Uuid>> = batch.iter().map(|x| x.track_id).collect();
    let platforms: Vec<&str> = batch.iter().map(|x| x.platform.as_str()).collect();
    let external_ids: Vec<&str> = batch.iter().map(|x| x.external_id.as_str()).collect();
    let urls: Vec<Option<&str>> = batch.iter().map(|x| x.url.as_deref()).collect();
    let ref_kinds: Vec<&str> = batch.iter().map(|x| x.ref_kind.as_str()).collect();

    sqlx::query(
        "WITH incoming AS (
             SELECT u.id, u.artist_id, u.release_id, u.track_id, u.platform, u.external_id, u.url, u.ref_kind
             FROM UNNEST($1::uuid[], $2::uuid[], $3::uuid[], $4::uuid[], $5::text[], $6::text[], $7::text[], $8::text[])
                  AS u(id, artist_id, release_id, track_id, platform, external_id, url, ref_kind)
         ),
         to_write AS (
             SELECT i.*
             FROM incoming i
             LEFT JOIN external_refs e
               ON e.platform = i.platform AND e.external_id = i.external_id
             WHERE (
                 e.id IS NULL
                 AND (i.artist_id IS NULL OR EXISTS (SELECT 1 FROM artists a WHERE a.id = i.artist_id))
                 AND (i.release_id IS NULL OR EXISTS (SELECT 1 FROM releases r WHERE r.id = i.release_id))
                 AND (i.track_id IS NULL OR EXISTS (SELECT 1 FROM tracks t WHERE t.id = i.track_id))
             )
             OR (
                 e.origin = $9
                 AND i.url IS NOT NULL
                 AND e.url IS DISTINCT FROM i.url
             )
         )
         INSERT INTO external_refs (id, artist_id, release_id, track_id, platform, external_id, url, ref_kind, origin, status)
         SELECT id, artist_id, release_id, track_id, platform, external_id, url, ref_kind, $9, 'verified'
         FROM to_write
         ON CONFLICT (platform, external_id) DO UPDATE SET
           url = COALESCE(EXCLUDED.url, external_refs.url),
           updated_at = NOW()
         WHERE external_refs.origin = $9
           AND EXCLUDED.url IS NOT NULL
           AND external_refs.url IS DISTINCT FROM EXCLUDED.url",
    )
    .bind(&ids)
    .bind(&artist_ids)
    .bind(&release_ids)
    .bind(&track_ids)
    .bind(&platforms)
    .bind(&external_ids)
    .bind(&urls)
    .bind(&ref_kinds)
    .bind(origin)
    .execute(pool)
    .await?;

    Ok(())
}

pub async fn update_popularity_scores(
    pool: &PgPool,
    table: &str,
    batch: &[(Uuid, f64)],
) -> Result<u64, sqlx::Error> {
    if batch.is_empty() {
        return Ok(0);
    }
    let ids: Vec<Uuid> = batch.iter().map(|(id, _)| *id).collect();
    let scores: Vec<f64> = batch.iter().map(|(_, s)| *s).collect();

    let sql = match table {
        "artists" => {
            "UPDATE artists a SET popularity_score = u.score, updated_at = NOW()
             FROM UNNEST($1::uuid[], $2::double precision[]) AS u(id, score)
             WHERE a.id = u.id"
        }
        "releases" => {
            "UPDATE releases r SET popularity_score = u.score, updated_at = NOW()
             FROM UNNEST($1::uuid[], $2::double precision[]) AS u(id, score)
             WHERE r.id = u.id"
        }
        "tracks" => {
            "UPDATE tracks t SET popularity_score = u.score, updated_at = NOW()
             FROM UNNEST($1::uuid[], $2::double precision[]) AS u(id, score)
             WHERE t.id = u.id"
        }
        _ => return Ok(0),
    };

    let res = sqlx::query(sql)
        .bind(&ids)
        .bind(&scores)
        .execute(pool)
        .await?;
    Ok(res.rows_affected())
}

#[derive(Debug, Clone)]
pub struct IngestFingerprint {
    pub id: Uuid,
    pub track_id: Uuid,
    pub fingerprint: Vec<i32>,
    pub duration_sec: i32,
}

pub async fn upsert_acoustid_fingerprints(
    pool: &PgPool,
    batch: &[IngestFingerprint],
) -> Result<u64, sqlx::Error> {
    if batch.is_empty() {
        return Ok(0);
    }
    let ids: Vec<Uuid> = batch.iter().map(|f| f.id).collect();
    let track_ids: Vec<Uuid> = batch.iter().map(|f| f.track_id).collect();
    let durations: Vec<i32> = batch.iter().map(|f| f.duration_sec).collect();
    let fps_json: Vec<serde_json::Value> = batch
        .iter()
        .map(|f| {
            serde_json::Value::Array(
                f.fingerprint
                    .iter()
                    .map(|v| serde_json::Value::Number((*v).into()))
                    .collect(),
            )
        })
        .collect();

    let res = sqlx::query(
        "INSERT INTO audio_fingerprints (id, track_id, fingerprint, duration_sec, origin, status)
         SELECT u.id, u.track_id,
                ARRAY(SELECT jsonb_array_elements_text(u.fp)::integer),
                u.duration_sec, 'acoustid', 'verified'
         FROM UNNEST($1::uuid[], $2::uuid[], $3::jsonb[], $4::integer[])
              AS u(id, track_id, fp, duration_sec)
         WHERE EXISTS (SELECT 1 FROM tracks t WHERE t.id = u.track_id)
         ON CONFLICT (id) DO NOTHING",
    )
    .bind(&ids)
    .bind(&track_ids)
    .bind(&fps_json)
    .bind(&durations)
    .execute(pool)
    .await?;

    Ok(res.rows_affected())
}

pub async fn get_ingest_version(
    pool: &PgPool,
    source: &str,
) -> Result<Option<String>, sqlx::Error> {
    sqlx::query_scalar::<_, String>("SELECT version FROM ingest_state WHERE source = $1")
        .bind(source)
        .fetch_optional(pool)
        .await
}

pub async fn set_ingest_version(
    pool: &PgPool,
    source: &str,
    version: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO ingest_state (source, version, updated_at)
         VALUES ($1, $2, NOW())
         ON CONFLICT (source) DO UPDATE SET
           version = EXCLUDED.version,
           updated_at = NOW()",
    )
    .bind(source)
    .bind(version)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn fetch_index_documents_page(
    pool: &PgPool,
    limit: i64,
    offset: i64,
) -> Result<Vec<IndexDocumentRow>, sqlx::Error> {
    sqlx::query_as::<_, IndexDocumentRow>(
        "SELECT id, entity_type, title, artist, album, isrc, popularity FROM (
            SELECT a.id, 'artist' AS entity_type, a.name AS title,
                   NULL::text AS artist, NULL::text AS album, NULL::text AS isrc,
                   a.popularity_score AS popularity
            FROM artists a WHERE a.status = 'verified'
            UNION ALL
            SELECT r.id, 'album' AS entity_type, r.title,
                   (SELECT ar.name FROM release_tracks rt
                    JOIN track_artists ta ON ta.track_id = rt.track_id
                    JOIN artists ar ON ar.id = ta.artist_id
                    WHERE rt.release_id = r.id
                    ORDER BY ta.position ASC LIMIT 1) AS artist,
                   NULL::text AS album, NULL::text AS isrc,
                   r.popularity_score AS popularity
            FROM releases r WHERE r.status = 'verified'
            UNION ALL
            SELECT t.id, 'track' AS entity_type, t.title,
                   (SELECT string_agg(ar.name, ', ' ORDER BY ta.position ASC)
                    FROM track_artists ta
                    JOIN artists ar ON ar.id = ta.artist_id
                    WHERE ta.track_id = t.id) AS artist,
                   (SELECT rl.title FROM release_tracks rt
                    JOIN releases rl ON rl.id = rt.release_id
                    WHERE rt.track_id = t.id
                    ORDER BY rl.popularity_score DESC LIMIT 1) AS album,
                   t.isrc,
                   t.popularity_score AS popularity
            FROM tracks t WHERE t.status = 'verified'
         ) docs
         ORDER BY id
         LIMIT $1 OFFSET $2",
    )
    .bind(limit)
    .bind(offset)
    .fetch_all(pool)
    .await
}

pub async fn fetch_index_documents_after(
    pool: &PgPool,
    entity_type: &str,
    after_id: Option<Uuid>,
    limit: i64,
) -> Result<Vec<IndexDocumentRow>, sqlx::Error> {
    let sql = match entity_type {
        "artist" => {
            "SELECT a.id, 'artist' AS entity_type, a.name AS title,
                    NULL::text AS artist, NULL::text AS album, NULL::text AS isrc,
                    a.popularity_score AS popularity
             FROM artists a
             WHERE a.status = 'verified'
               AND ($1::uuid IS NULL OR a.id > $1)
             ORDER BY a.id
             LIMIT $2"
        }
        "album" => {
            "SELECT r.id, 'album' AS entity_type, r.title,
                    (SELECT ar.name FROM release_tracks rt
                     JOIN track_artists ta ON ta.track_id = rt.track_id
                     JOIN artists ar ON ar.id = ta.artist_id
                     WHERE rt.release_id = r.id
                     ORDER BY ta.position ASC LIMIT 1) AS artist,
                    NULL::text AS album, NULL::text AS isrc,
                    r.popularity_score AS popularity
             FROM releases r
             WHERE r.status = 'verified'
               AND ($1::uuid IS NULL OR r.id > $1)
             ORDER BY r.id
             LIMIT $2"
        }
        "track" => {
            "SELECT t.id, 'track' AS entity_type, t.title,
                    (SELECT string_agg(ar.name, ', ' ORDER BY ta.position ASC)
                     FROM track_artists ta
                     JOIN artists ar ON ar.id = ta.artist_id
                     WHERE ta.track_id = t.id) AS artist,
                    (SELECT rl.title FROM release_tracks rt
                     JOIN releases rl ON rl.id = rt.release_id
                     WHERE rt.track_id = t.id
                     ORDER BY rl.popularity_score DESC LIMIT 1) AS album,
                    t.isrc,
                    t.popularity_score AS popularity
             FROM tracks t
             WHERE t.status = 'verified'
               AND ($1::uuid IS NULL OR t.id > $1)
             ORDER BY t.id
             LIMIT $2"
        }
        _ => return Ok(Vec::new()),
    };

    sqlx::query_as::<_, IndexDocumentRow>(sql)
        .bind(after_id)
        .bind(limit)
        .fetch_all(pool)
        .await
}

pub async fn fetch_index_documents_by_ids(
    pool: &PgPool,
    entity_type: &str,
    ids: &[Uuid],
) -> Result<Vec<IndexDocumentRow>, sqlx::Error> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let sql = match entity_type {
        "artist" => {
            "SELECT a.id, 'artist' AS entity_type, a.name AS title,
                    NULL::text AS artist, NULL::text AS album, NULL::text AS isrc,
                    a.popularity_score AS popularity
             FROM artists a
             WHERE a.status = 'verified'
               AND a.id = ANY($1)"
        }
        "album" => {
            "SELECT r.id, 'album' AS entity_type, r.title,
                    (SELECT ar.name FROM release_tracks rt
                     JOIN track_artists ta ON ta.track_id = rt.track_id
                     JOIN artists ar ON ar.id = ta.artist_id
                     WHERE rt.release_id = r.id
                     ORDER BY ta.position ASC LIMIT 1) AS artist,
                    NULL::text AS album, NULL::text AS isrc,
                    r.popularity_score AS popularity
             FROM releases r
             WHERE r.status = 'verified'
               AND r.id = ANY($1)"
        }
        "track" => {
            "SELECT t.id, 'track' AS entity_type, t.title,
                    (SELECT string_agg(ar.name, ', ' ORDER BY ta.position ASC)
                     FROM track_artists ta
                     JOIN artists ar ON ar.id = ta.artist_id
                     WHERE ta.track_id = t.id) AS artist,
                    (SELECT rl.title FROM release_tracks rt
                     JOIN releases rl ON rl.id = rt.release_id
                     WHERE rt.track_id = t.id
                     ORDER BY rl.popularity_score DESC LIMIT 1) AS album,
                    t.isrc,
                    t.popularity_score AS popularity
             FROM tracks t
             WHERE t.status = 'verified'
               AND t.id = ANY($1)"
        }
        _ => return Ok(Vec::new()),
    };

    sqlx::query_as::<_, IndexDocumentRow>(sql)
        .bind(ids)
        .fetch_all(pool)
        .await
}

pub async fn count_index_documents(pool: &PgPool) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar::<_, i64>(
        "SELECT
            (SELECT COUNT(*) FROM artists WHERE status = 'verified') +
            (SELECT COUNT(*) FROM releases WHERE status = 'verified') +
            (SELECT COUNT(*) FROM tracks WHERE status = 'verified')",
    )
    .fetch_one(pool)
    .await
}

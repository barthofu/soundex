use std::collections::HashSet;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;

use flate2::read::GzDecoder;
use quick_xml::Reader;
use quick_xml::events::Event;
use soundex_core::normalize::{normalize_text, parse_platform_ref};
use soundex_db::PgPool;
use soundex_db::ingest::{
    IngestArtist, IngestExternalRef, IngestRelease, IngestReleaseTrack, IngestTrack,
    IngestTrackArtist, upsert_discogs_artists, upsert_discogs_external_refs,
    upsert_discogs_releases, upsert_discogs_tracks, upsert_release_tracks, upsert_track_artists,
};
use tokio::sync::mpsc;
use uuid::Uuid;

const BATCH_SIZE: usize = 2000;

fn discogs_uuid(kind: &str, key: &str) -> Uuid {
    Uuid::new_v5(
        &Uuid::NAMESPACE_URL,
        format!("discogs:{kind}:{key}").as_bytes(),
    )
}

pub fn parse_discogs_duration_ms(raw: &str) -> Option<i32> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let parts: Vec<&str> = trimmed.split(':').collect();
    let secs: i32 = match parts.as_slice() {
        [m, s] => m.parse::<i32>().ok()? * 60 + s.parse::<i32>().ok()?,
        [h, m, s] => {
            h.parse::<i32>().ok()? * 3600 + m.parse::<i32>().ok()? * 60 + s.parse::<i32>().ok()?
        }
        _ => return None,
    };
    (secs > 0).then_some(secs * 1000)
}

#[derive(Debug, Default)]
struct DiscogsArtistXml {
    id: String,
    name: String,
    urls: Vec<String>,
}

#[derive(Debug, Default)]
struct DiscogsTrackXml {
    position: String,
    title: String,
    duration: String,
}

#[derive(Debug, Default)]
struct DiscogsReleaseXml {
    id: String,
    title: String,
    released: String,
    artist_ids: Vec<String>,
    genres: Vec<String>,
    styles: Vec<String>,
    tracks: Vec<DiscogsTrackXml>,
}

fn open_xml_reader(path: &Path) -> anyhow::Result<Box<dyn BufRead + Send>> {
    let file = File::open(path)?;
    if path.extension().and_then(|s| s.to_str()) == Some("gz") {
        Ok(Box::new(BufReader::new(GzDecoder::new(file))))
    } else {
        Ok(Box::new(BufReader::new(file)))
    }
}

fn stream_discogs_artists_xml(
    path: &Path,
    tx: mpsc::Sender<DiscogsArtistXml>,
    limit: Option<usize>,
) -> anyhow::Result<()> {
    let buf_reader = open_xml_reader(path)?;
    let mut reader = Reader::from_reader(buf_reader);
    reader.config_mut().trim_text(true);

    let mut buf = Vec::new();
    let mut current: Option<DiscogsArtistXml> = None;
    let mut stack: Vec<String> = Vec::new();
    let mut sent = 0usize;

    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => {
                let tag = String::from_utf8_lossy(e.name().as_ref()).to_string();
                if tag == "artist" && stack.last().map(String::as_str) == Some("artists") {
                    current = Some(DiscogsArtistXml::default());
                }
                stack.push(tag);
            }
            Ok(Event::End(e)) => {
                let tag = String::from_utf8_lossy(e.name().as_ref()).to_string();
                stack.pop();
                if tag == "artist"
                    && stack.last().map(String::as_str) == Some("artists")
                    && let Some(artist) = current.take()
                    && !artist.id.is_empty()
                    && !artist.name.is_empty()
                {
                    if tx.blocking_send(artist).is_err() {
                        break;
                    }
                    sent += 1;
                    if let Some(max) = limit
                        && sent >= max
                    {
                        break;
                    }
                }
            }
            Ok(Event::Text(e)) => {
                if let Some(artist) = current.as_mut() {
                    let text = e.unescape().unwrap_or_default().to_string();
                    match stack.as_slice() {
                        [.., p, t] if p == "artist" && t == "id" => artist.id = text,
                        [.., p, t] if p == "artist" && t == "name" => artist.name = text,
                        [.., p, t] if p == "urls" && t == "url" => artist.urls.push(text),
                        _ => {}
                    }
                }
            }
            Ok(Event::Eof) => break,
            Err(err) => return Err(err.into()),
            _ => {}
        }
        buf.clear();
    }

    Ok(())
}

fn stream_discogs_releases_xml(
    path: &Path,
    tx: mpsc::Sender<DiscogsReleaseXml>,
    limit: Option<usize>,
) -> anyhow::Result<()> {
    let buf_reader = open_xml_reader(path)?;
    let mut reader = Reader::from_reader(buf_reader);
    reader.config_mut().trim_text(true);

    let mut buf = Vec::new();
    let mut current: Option<DiscogsReleaseXml> = None;
    let mut current_track: Option<DiscogsTrackXml> = None;
    let mut stack: Vec<String> = Vec::new();
    let mut sent = 0usize;

    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => {
                let tag = String::from_utf8_lossy(e.name().as_ref()).to_string();
                if tag == "release" && stack.last().map(String::as_str) == Some("releases") {
                    let mut rel = DiscogsReleaseXml::default();
                    for attr in e.attributes().flatten() {
                        if attr.key.as_ref() == b"id" {
                            rel.id = String::from_utf8_lossy(&attr.value).to_string();
                        }
                    }
                    current = Some(rel);
                } else if tag == "track" && stack.last().map(String::as_str) == Some("tracklist") {
                    current_track = Some(DiscogsTrackXml::default());
                }
                stack.push(tag);
            }
            Ok(Event::End(e)) => {
                let tag = String::from_utf8_lossy(e.name().as_ref()).to_string();
                stack.pop();
                if tag == "track"
                    && stack.last().map(String::as_str) == Some("tracklist")
                    && let (Some(rel), Some(tr)) = (current.as_mut(), current_track.take())
                    && !tr.title.is_empty()
                {
                    rel.tracks.push(tr);
                } else if tag == "release"
                    && stack.last().map(String::as_str) == Some("releases")
                    && let Some(rel) = current.take()
                    && !rel.id.is_empty()
                    && !rel.title.is_empty()
                {
                    if tx.blocking_send(rel).is_err() {
                        break;
                    }
                    sent += 1;
                    if let Some(max) = limit
                        && sent >= max
                    {
                        break;
                    }
                }
            }
            Ok(Event::Text(e)) => {
                let text = e.unescape().unwrap_or_default().to_string();
                if let Some(tr) = current_track.as_mut() {
                    match stack.last().map(String::as_str) {
                        Some("position") => tr.position = text,
                        Some("title") => tr.title = text,
                        Some("duration") => tr.duration = text,
                        _ => {}
                    }
                } else if let Some(rel) = current.as_mut() {
                    match stack.as_slice() {
                        [.., p, t] if p == "release" && t == "title" => rel.title = text,
                        [.., p, t] if p == "release" && t == "released" => rel.released = text,
                        [.., gp, p, t] if gp == "artists" && p == "artist" && t == "id" => {
                            rel.artist_ids.push(text);
                        }
                        [.., p, t] if p == "genres" && t == "genre" => rel.genres.push(text),
                        [.., p, t] if p == "styles" && t == "style" => rel.styles.push(text),
                        _ => {}
                    }
                }
            }
            Ok(Event::Eof) => break,
            Err(err) => return Err(err.into()),
            _ => {}
        }
        buf.clear();
    }

    Ok(())
}

pub async fn ingest_discogs_artists(
    pool: &PgPool,
    path: &Path,
    limit: Option<usize>,
) -> anyhow::Result<usize> {
    let (tx, mut rx) = mpsc::channel(BATCH_SIZE);
    let path_owned = path.to_path_buf();
    let reader_handle =
        tokio::task::spawn_blocking(move || stream_discogs_artists_xml(&path_owned, tx, limit));

    let mut artists = Vec::with_capacity(BATCH_SIZE);
    let mut refs = Vec::with_capacity(BATCH_SIZE * 2);
    let mut total = 0usize;

    while let Some(item) = rx.recv().await {
        let id = discogs_uuid("artist", &item.id);
        refs.push(IngestExternalRef {
            id: Uuid::now_v7(),
            artist_id: Some(id),
            release_id: None,
            track_id: None,
            platform: "discogs".to_string(),
            external_id: format!("artist/{}", item.id),
            url: Some(format!("https://www.discogs.com/artist/{}", item.id)),
            ref_kind: "canonical_id".to_string(),
        });
        for u in item.urls {
            if let Some((platform, external_id)) = parse_platform_ref(&u) {
                refs.push(IngestExternalRef {
                    id: Uuid::now_v7(),
                    artist_id: Some(id),
                    release_id: None,
                    track_id: None,
                    platform,
                    external_id,
                    url: Some(u),
                    ref_kind: "canonical_id".to_string(),
                });
            }
        }
        artists.push(IngestArtist {
            id,
            name: normalize_text(&item.name),
            sort_name: None,
            country: None,
            tags: Vec::new(),
        });

        if artists.len() >= BATCH_SIZE {
            let er = dedup_refs(std::mem::take(&mut refs));
            upsert_discogs_artists(pool, &artists).await?;
            upsert_discogs_external_refs(pool, &er).await?;
            total += artists.len();
            artists.clear();
        }
    }

    if !artists.is_empty() {
        let er = dedup_refs(refs);
        upsert_discogs_artists(pool, &artists).await?;
        upsert_discogs_external_refs(pool, &er).await?;
        total += artists.len();
    }

    reader_handle.await??;
    Ok(total)
}

pub async fn ingest_discogs_releases(
    pool: &PgPool,
    path: &Path,
    limit: Option<usize>,
) -> anyhow::Result<usize> {
    let (tx, mut rx) = mpsc::channel(BATCH_SIZE);
    let path_owned = path.to_path_buf();
    let reader_handle =
        tokio::task::spawn_blocking(move || stream_discogs_releases_xml(&path_owned, tx, limit));

    let mut releases = Vec::with_capacity(BATCH_SIZE);
    let mut tracks = Vec::with_capacity(BATCH_SIZE * 4);
    let mut track_artists = Vec::with_capacity(BATCH_SIZE * 4);
    let mut release_tracks = Vec::with_capacity(BATCH_SIZE * 4);
    let mut refs = Vec::with_capacity(BATCH_SIZE);
    let mut total_releases = 0usize;

    while let Some(item) = rx.recv().await {
        let release_id = discogs_uuid("release", &item.id);
        let tags: Vec<String> = item
            .genres
            .into_iter()
            .chain(item.styles)
            .map(|t| normalize_text(&t))
            .filter(|t| !t.is_empty())
            .take(10)
            .collect();

        refs.push(IngestExternalRef {
            id: Uuid::now_v7(),
            artist_id: None,
            release_id: Some(release_id),
            track_id: None,
            platform: "discogs".to_string(),
            external_id: format!("release/{}", item.id),
            url: Some(format!("https://www.discogs.com/release/{}", item.id)),
            ref_kind: "canonical_id".to_string(),
        });

        releases.push(IngestRelease {
            id: release_id,
            title: normalize_text(&item.title),
            release_type: Some("Album".to_string()),
            release_date: (!item.released.is_empty()).then_some(item.released),
            cover_url: None,
        });

        for (idx, tr) in item.tracks.into_iter().enumerate() {
            let pos_key = if tr.position.is_empty() {
                idx.to_string()
            } else {
                tr.position.clone()
            };
            let track_id = discogs_uuid("track", &format!("{}:{pos_key}", item.id));
            tracks.push(IngestTrack {
                id: track_id,
                title: normalize_text(&tr.title),
                duration_ms: parse_discogs_duration_ms(&tr.duration),
                isrc: None,
                tags: tags.clone(),
            });
            release_tracks.push(IngestReleaseTrack {
                release_id,
                track_id,
                disc_number: 1,
                track_number: (idx + 1) as i32,
            });
            for (a_idx, aid) in item.artist_ids.iter().enumerate() {
                track_artists.push(IngestTrackArtist {
                    track_id,
                    artist_id: discogs_uuid("artist", aid),
                    role: if a_idx == 0 { "main" } else { "featured" }.to_string(),
                    position: a_idx as i32,
                });
            }
        }

        if releases.len() >= BATCH_SIZE {
            let er = dedup_refs(std::mem::take(&mut refs));
            tokio::try_join!(
                upsert_discogs_releases(pool, &releases),
                upsert_discogs_tracks(pool, &tracks),
            )?;
            tokio::try_join!(
                upsert_track_artists(pool, &track_artists),
                upsert_release_tracks(pool, &release_tracks),
                upsert_discogs_external_refs(pool, &er),
            )?;
            total_releases += releases.len();
            releases.clear();
            tracks.clear();
            track_artists.clear();
            release_tracks.clear();
        }
    }

    if !releases.is_empty() {
        let er = dedup_refs(refs);
        tokio::try_join!(
            upsert_discogs_releases(pool, &releases),
            upsert_discogs_tracks(pool, &tracks),
        )?;
        tokio::try_join!(
            upsert_track_artists(pool, &track_artists),
            upsert_release_tracks(pool, &release_tracks),
            upsert_discogs_external_refs(pool, &er),
        )?;
        total_releases += releases.len();
    }

    reader_handle.await??;
    Ok(total_releases)
}

fn dedup_refs(batch: Vec<IngestExternalRef>) -> Vec<IngestExternalRef> {
    let mut seen = HashSet::with_capacity(batch.len());
    batch
        .into_iter()
        .filter(|r| seen.insert((r.platform.clone(), r.external_id.clone())))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_discogs_durations() {
        assert_eq!(parse_discogs_duration_ms("4:12"), Some(252_000));
        assert_eq!(parse_discogs_duration_ms("1:02:03"), Some(3_723_000));
        assert_eq!(parse_discogs_duration_ms(""), None);
    }
}

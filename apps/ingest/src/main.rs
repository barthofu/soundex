mod discogs;

use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader as StdBufReader, Read};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use anyhow::Context;
use clap::{Parser, Subcommand, ValueEnum};
use futures_util::TryStreamExt;
use serde::Deserialize;
use soundex_core::normalize::{normalize_text, parse_platform_ref};
use soundex_db::ingest::{
    IngestArtist, IngestExternalRef, IngestFingerprint, IngestRelease, IngestReleaseTrack,
    IngestTrack, IngestTrackArtist, count_index_documents, fetch_index_documents_after,
    fetch_index_documents_by_ids, get_ingest_version, set_ingest_version, update_popularity_scores,
    upsert_acoustid_fingerprints, upsert_mb_artists, upsert_mb_external_refs, upsert_mb_releases,
    upsert_mb_tracks, upsert_release_tracks, upsert_track_artists,
};
use soundex_search::{SearchEngine, SearchHit};
use tar::Archive;
use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;
use tokio_util::io::{StreamReader, SyncIoBridge};
use tracing::{debug, info, warn};
use tracing_subscriber::EnvFilter;
use uuid::Uuid;
use xz2::read::XzDecoder;

const BATCH_SIZE: usize = 4000;
const DEFAULT_MB_BASE_URL: &str = "https://data.metabrainz.org/pub/musicbrainz/data/json-dumps";
const DEFAULT_MB_API_BASE_URL: &str = "https://metabrainz.org/api/musicbrainz";
const MB_REPLICATION_SEQ_KEY: &str = "musicbrainz_replication_seq";
const MAX_INCREMENTAL_LAG_PACKETS: u64 = 720;
const MB_STATS_BASE_URL: &str = "https://musicbrainz.org/statistics/dataset";
const DEFAULT_CACHE_DIR: &str = "./data/cache/musicbrainz";
const PROGRESS_LOG_INTERVAL_MS: u64 = 5000;
const MAX_DOWNLOAD_RETRIES: u32 = 12;
const MAX_RETRY_BACKOFF_SECS: u64 = 60;

#[derive(Debug, Clone, Default)]
struct MbStats {
    artists: Option<u64>,
    release_groups: Option<u64>,
    recordings: Option<u64>,
    releases: Option<u64>,
}

impl MbStats {
    fn for_stage(&self, stage: &str) -> Option<u64> {
        match stage {
            "artists" => self.artists,
            "release-groups" => self.release_groups,
            "recordings" => self.recordings,
            "releases" => self.releases,
            _ => None,
        }
    }
}

#[derive(Debug, Deserialize)]
struct MbStatDataset {
    data: HashMap<String, u64>,
}

fn latest_stat_value(dataset: &MbStatDataset) -> Option<u64> {
    dataset
        .data
        .iter()
        .max_by_key(|(date, _)| date.as_str())
        .map(|(_, &value)| value)
}

async fn fetch_mb_stat(client: &reqwest::Client, name: &str) -> Option<u64> {
    let url = format!("{MB_STATS_BASE_URL}/{name}");
    let res = client
        .get(&url)
        .timeout(Duration::from_secs(10))
        .send()
        .await
        .ok()?;
    if !res.status().is_success() {
        return None;
    }
    let dataset = res.json::<MbStatDataset>().await.ok()?;
    latest_stat_value(&dataset)
}

async fn fetch_mb_stats(client: &reqwest::Client) -> MbStats {
    let (artists, release_groups, recordings, releases) = tokio::join!(
        fetch_mb_stat(client, "count.artist"),
        fetch_mb_stat(client, "count.releasegroup"),
        fetch_mb_stat(client, "count.recording"),
        fetch_mb_stat(client, "count.release"),
    );
    MbStats {
        artists,
        release_groups,
        recordings,
        releases,
    }
}

struct PgsqlProgress {
    started_at: Instant,
    stage_started_ms: AtomicU64,
    total_bytes: u64,
    skipped_bytes: AtomicU64,
    completed_bytes: AtomicU64,
    current_stage_bytes: AtomicU64,
    last_log_ms: AtomicU64,
    limit_per_stage: Option<usize>,
    total_stages: usize,
    completed_items: AtomicUsize,
    stats: MbStats,
}

impl PgsqlProgress {
    fn new(
        total_bytes: u64,
        limit_per_stage: Option<usize>,
        total_stages: usize,
        stats: MbStats,
    ) -> Self {
        Self {
            started_at: Instant::now(),
            stage_started_ms: AtomicU64::new(0),
            total_bytes,
            skipped_bytes: AtomicU64::new(0),
            completed_bytes: AtomicU64::new(0),
            current_stage_bytes: AtomicU64::new(0),
            last_log_ms: AtomicU64::new(0),
            limit_per_stage,
            total_stages: total_stages.max(1),
            completed_items: AtomicUsize::new(0),
            stats,
        }
    }

    fn start_stage(&self) {
        let now_ms = self.started_at.elapsed().as_millis() as u64;
        self.stage_started_ms.store(now_ms, Ordering::Relaxed);
        self.current_stage_bytes.store(0, Ordering::Relaxed);
    }

    fn skip_stage(&self, stage_total_bytes: u64) {
        self.skipped_bytes
            .fetch_add(stage_total_bytes, Ordering::Relaxed);
        self.current_stage_bytes.store(0, Ordering::Relaxed);
    }

    fn add_bytes(&self, n: u64) {
        self.current_stage_bytes.fetch_add(n, Ordering::Relaxed);
    }

    fn finish_stage(&self, stage_total_bytes: u64, stage_items: usize) {
        let recorded = if stage_total_bytes > 0 {
            stage_total_bytes
        } else {
            self.current_stage_bytes.load(Ordering::Relaxed)
        };
        self.completed_bytes.fetch_add(recorded, Ordering::Relaxed);
        self.current_stage_bytes.store(0, Ordering::Relaxed);
        self.completed_items
            .fetch_add(stage_items, Ordering::Relaxed);
    }

    fn stage_target(&self, stage: &str) -> Option<u64> {
        self.limit_per_stage
            .map(|limit| limit as u64)
            .or_else(|| self.stats.for_stage(stage))
    }

    fn stage_eta_fields(
        &self,
        stage: &str,
        stage_items: usize,
        elapsed_ms: u64,
    ) -> (Option<String>, Option<String>, Option<u64>, Option<String>) {
        let stage_started_ms = self.stage_started_ms.load(Ordering::Relaxed);
        let stage_elapsed_secs = elapsed_ms.saturating_sub(stage_started_ms) as f64 / 1000.0;
        let rate = if stage_elapsed_secs > 0.0 && stage_items > 0 {
            Some(stage_items as f64 / stage_elapsed_secs)
        } else {
            None
        };
        let stage_total = self.stage_target(stage);
        let (stage_pct, stage_eta) = match (stage_total, rate) {
            (Some(total), Some(r)) if total > 0 => {
                let done = stage_items as u64;
                let pct = ((done as f64 / total as f64) * 100.0).min(100.0);
                let eta = if done < total && r > 0.0 {
                    format_eta((total - done) as f64 / r)
                } else {
                    "0s".to_string()
                };
                (Some(format!("{pct:.1}%")), Some(eta))
            }
            (Some(total), None) if total > 0 => (
                Some(format!(
                    "{:.1}%",
                    ((stage_items as f64 / total as f64) * 100.0).min(100.0)
                )),
                Some("calculating".to_string()),
            ),
            _ => (None, None),
        };
        let stage_rate = rate.map(|r| format!("{r:.0}/s"));
        (stage_pct, stage_eta, stage_total, stage_rate)
    }

    fn maybe_log(&self, stage: &str, stage_items: usize) {
        let elapsed_ms = self.started_at.elapsed().as_millis() as u64;
        let last = self.last_log_ms.load(Ordering::Relaxed);
        if elapsed_ms.saturating_sub(last) < PROGRESS_LOG_INTERVAL_MS {
            return;
        }
        if self
            .last_log_ms
            .compare_exchange(last, elapsed_ms, Ordering::Relaxed, Ordering::Relaxed)
            .is_err()
        {
            return;
        }

        let elapsed_secs = elapsed_ms as f64 / 1000.0;
        let done_items = self.completed_items.load(Ordering::Relaxed) + stage_items;
        let (stage_pct, stage_eta, stage_total, stage_rate) =
            self.stage_eta_fields(stage, stage_items, elapsed_ms);

        let stage_rate_display = stage_rate.as_deref().map(|r| {
            r.strip_suffix("/s")
                .and_then(|n| n.parse::<u64>().ok())
                .map(|n| format!("{}/s", format_count(n)))
                .unwrap_or_else(|| r.to_string())
        });

        if let Some(limit) = self.limit_per_stage {
            let total = (limit * self.total_stages).max(1);
            let done = done_items.min(total);
            let pct = (done as f64 / total as f64) * 100.0;
            let eta = if done > 0 && done < total {
                format_eta(elapsed_secs * (total - done) as f64 / done as f64)
            } else {
                "0s".to_string()
            };
            let global_pct = format!("{pct:.1}%");
            info!(
                "{}",
                format_progress_line(
                    stage,
                    stage_items as u64,
                    stage_total,
                    stage_pct.as_deref(),
                    stage_eta.as_deref(),
                    stage_rate_display.as_deref(),
                    Some((global_pct.as_str(), eta.as_str())),
                    elapsed_secs,
                )
            );
            debug!(
                phase = "pgsql",
                stage,
                stage_pct = stage_pct.as_deref().unwrap_or("n/a"),
                stage_eta = stage_eta.as_deref().unwrap_or("n/a"),
                stage_rate = stage_rate.as_deref().unwrap_or("n/a"),
                stage_items,
                stage_total = ?stage_total,
                pgsql_pct = %global_pct,
                pgsql_eta = %eta,
                total_items = done_items,
                "Ingestion progress"
            );
        } else if self.total_bytes > 0 {
            let skipped = self.skipped_bytes.load(Ordering::Relaxed);
            let active_done = self.completed_bytes.load(Ordering::Relaxed)
                + self.current_stage_bytes.load(Ordering::Relaxed);
            let done = (skipped + active_done).min(self.total_bytes);
            let pct = (done as f64 / self.total_bytes as f64) * 100.0;
            let remaining = self.total_bytes.saturating_sub(done);
            let eta = if remaining == 0 {
                "0s".to_string()
            } else if active_done > 0 {
                format_eta(elapsed_secs * remaining as f64 / active_done as f64)
            } else {
                "calculating".to_string()
            };
            let global_pct = format!("{pct:.1}%");
            info!(
                "{}",
                format_progress_line(
                    stage,
                    stage_items as u64,
                    stage_total,
                    stage_pct.as_deref(),
                    stage_eta.as_deref(),
                    stage_rate_display.as_deref(),
                    Some((global_pct.as_str(), eta.as_str())),
                    elapsed_secs,
                )
            );
            debug!(
                phase = "pgsql",
                stage,
                stage_pct = stage_pct.as_deref().unwrap_or("n/a"),
                stage_eta = stage_eta.as_deref().unwrap_or("n/a"),
                stage_rate = stage_rate.as_deref().unwrap_or("n/a"),
                stage_items,
                stage_total = ?stage_total,
                pgsql_pct = %global_pct,
                pgsql_eta = %eta,
                total_items = done_items,
                "Ingestion progress"
            );
        } else {
            info!(
                "{}",
                format_progress_line(
                    stage,
                    stage_items as u64,
                    stage_total,
                    stage_pct.as_deref(),
                    stage_eta.as_deref(),
                    stage_rate_display.as_deref(),
                    None,
                    elapsed_secs,
                )
            );
            debug!(
                phase = "pgsql",
                stage,
                stage_pct = stage_pct.as_deref().unwrap_or("n/a"),
                stage_eta = stage_eta.as_deref().unwrap_or("n/a"),
                stage_rate = stage_rate.as_deref().unwrap_or("n/a"),
                stage_items,
                stage_total = ?stage_total,
                total_items = done_items,
                elapsed = %format_eta(elapsed_secs),
                "Ingestion progress"
            );
        }
    }
}

fn format_count(n: u64) -> String {
    let s = n.to_string();
    let mut out = String::with_capacity(s.len() + s.len() / 3);
    for (i, ch) in s.chars().rev().enumerate() {
        if i > 0 && i % 3 == 0 {
            out.push(' ');
        }
        out.push(ch);
    }
    out.chars().rev().collect()
}

#[allow(clippy::too_many_arguments)]
fn format_progress_line(
    stage: &str,
    stage_items: u64,
    stage_total: Option<u64>,
    stage_pct: Option<&str>,
    stage_eta: Option<&str>,
    stage_rate: Option<&str>,
    global: Option<(&str, &str)>,
    elapsed_secs: f64,
) -> String {
    let mut parts = Vec::new();
    match (stage_total, stage_pct) {
        (Some(total), Some(pct)) => parts.push(format!(
            "{pct} ({} / {})",
            format_count(stage_items),
            format_count(total)
        )),
        _ => parts.push(format!("{} items", format_count(stage_items))),
    }
    if let Some(rate) = stage_rate {
        parts.push(rate.to_string());
    }
    if let Some(eta) = stage_eta {
        parts.push(format!("ETA {eta}"));
    }
    let stage_part = parts.join(" · ");
    match global {
        Some((global_pct, global_eta)) => {
            format!("[{stage}] {stage_part} | global {global_pct} · ETA {global_eta}")
        }
        None => format!(
            "[{stage}] {stage_part} | elapsed {}",
            format_eta(elapsed_secs)
        ),
    }
}

fn format_eta(secs: f64) -> String {
    let total = secs.max(0.0).round() as u64;
    let h = total / 3600;
    let m = (total % 3600) / 60;
    let s = total % 60;
    if h > 0 {
        format!("{h}h{m:02}m{s:02}s")
    } else if m > 0 {
        format!("{m}m{s:02}s")
    } else {
        format!("{s}s")
    }
}

async fn fetch_content_length(client: &reqwest::Client, url: &str) -> u64 {
    match client.head(url).send().await {
        Ok(res) if res.status().is_success() => res
            .headers()
            .get(reqwest::header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok())
            .or_else(|| res.content_length())
            .unwrap_or(0),
        _ => 0,
    }
}

#[derive(Debug, Parser)]
#[command(
    name = "soundex-ingest",
    about = "Static dump ingestion & search index builder for Soundex"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum PopularityTarget {
    Tracks,
    Artists,
    Releases,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// End-to-end automated sync: fetch LATEST MusicBrainz JSON dumps, ingest (with Range resume), rebuild Tantivy, reload API
    Sync {
        #[arg(long, env = "MUSICBRAINZ_DUMP_BASE_URL", default_value = DEFAULT_MB_BASE_URL)]
        mb_base_url: String,
        #[arg(long, env = "METABRAINZ_API_BASE_URL", default_value = DEFAULT_MB_API_BASE_URL)]
        mb_api_base_url: String,
        #[arg(long, env = "METABRAINZ_ACCESS_TOKEN")]
        mb_token: Option<String>,
        #[arg(long, env = "SOUNDEX_INDEX_DIR", default_value = "./data/tantivy")]
        index_dir: PathBuf,
        #[arg(long, env = "SOUNDEX_INGEST_CACHE_DIR", default_value = DEFAULT_CACHE_DIR)]
        cache_dir: PathBuf,
        #[arg(long, env = "SOUNDEX_API_RELOAD_URL")]
        api_reload_url: Option<String>,
        #[arg(long)]
        force: bool,
        /// Keep downloaded .tar.xz archives after each stage completes
        #[arg(long)]
        keep_archives: bool,
        /// Optional max records per dump file for fast test runs (also via SOUNDEX_INGEST_LIMIT)
        #[arg(long, env = "SOUNDEX_INGEST_LIMIT")]
        limit: Option<usize>,
    },
    /// Sync hourly incremental MusicBrainz JSON dumps via the Live Data Feed
    SyncIncremental {
        #[arg(long, env = "METABRAINZ_API_BASE_URL", default_value = DEFAULT_MB_API_BASE_URL)]
        mb_api_base_url: String,
        #[arg(long, env = "METABRAINZ_ACCESS_TOKEN")]
        mb_token: String,
        #[arg(long, env = "SOUNDEX_INDEX_DIR", default_value = "./data/tantivy")]
        index_dir: PathBuf,
        #[arg(long, env = "SOUNDEX_INGEST_CACHE_DIR", default_value = DEFAULT_CACHE_DIR)]
        cache_dir: PathBuf,
        #[arg(long, env = "SOUNDEX_API_RELOAD_URL")]
        api_reload_url: Option<String>,
        /// Optional starting replication packet override (ingests start_seq + 1 ..= latest)
        #[arg(long)]
        start_seq: Option<u64>,
        /// Optional maximum number of packets to process in this run
        #[arg(long)]
        max_packets: Option<u64>,
    },
    /// Ingest local MusicBrainz JSONL dumps (artist, release-group, release, recording)
    Musicbrainz {
        #[arg(long)]
        dump_dir: PathBuf,
        /// Optional max records per dump file for fast test runs (also via SOUNDEX_INGEST_LIMIT)
        #[arg(long, env = "SOUNDEX_INGEST_LIMIT")]
        limit: Option<usize>,
    },
    /// Ingest ListenBrainz popularity statistics (JSONL or TSV)
    Listenbrainz {
        #[arg(long)]
        dump_path: PathBuf,
        #[arg(long, value_enum, default_value = "tracks")]
        target: PopularityTarget,
    },
    /// Ingest an AcoustID Chromaprint JSONL dump
    Acoustid {
        #[arg(long)]
        dump_path: PathBuf,
        #[arg(long, env = "SOUNDEX_INGEST_LIMIT")]
        limit: Option<usize>,
    },
    /// Ingest Discogs XML / XML.GZ dumps (artists and/or releases)
    Discogs {
        #[arg(long)]
        artists_xml: Option<PathBuf>,
        #[arg(long)]
        releases_xml: Option<PathBuf>,
        #[arg(long, env = "SOUNDEX_INGEST_LIMIT")]
        limit: Option<usize>,
    },
    /// Rebuild the Tantivy search index from PostgreSQL
    RebuildIndex {
        #[arg(long, env = "SOUNDEX_INDEX_DIR", default_value = "./data/tantivy")]
        index_dir: PathBuf,
        #[arg(long, env = "SOUNDEX_API_RELOAD_URL")]
        api_reload_url: Option<String>,
    },
}

#[derive(Debug, Deserialize)]
struct MbTag {
    name: String,
    #[serde(default)]
    count: i64,
}

#[derive(Debug, Deserialize)]
struct MbUrlResource {
    resource: String,
}

#[derive(Debug, Deserialize)]
struct MbRelation {
    url: Option<MbUrlResource>,
}

#[derive(Debug, Deserialize)]
struct MbArtist {
    id: Uuid,
    name: String,
    #[serde(rename = "sort-name")]
    sort_name: Option<String>,
    country: Option<String>,
    #[serde(default)]
    tags: Vec<MbTag>,
    #[serde(default)]
    relations: Vec<MbRelation>,
}

#[derive(Debug, Deserialize)]
struct MbReleaseGroup {
    id: Uuid,
    title: String,
    #[serde(rename = "primary-type")]
    primary_type: Option<String>,
    #[serde(rename = "first-release-date")]
    first_release_date: Option<String>,
    #[serde(default)]
    relations: Vec<MbRelation>,
}

#[derive(Debug, Deserialize)]
struct MbArtistRef {
    id: Uuid,
}

#[derive(Debug, Deserialize)]
struct MbArtistCredit {
    artist: Option<MbArtistRef>,
}

#[derive(Debug, Deserialize)]
struct MbRecordingReleaseGroup {
    id: Uuid,
}

#[derive(Debug, Deserialize)]
struct MbRecordingRelease {
    #[serde(rename = "release-group")]
    release_group: Option<MbRecordingReleaseGroup>,
}

#[derive(Debug, Deserialize)]
struct MbRecording {
    id: Uuid,
    title: String,
    length: Option<i32>,
    #[serde(default)]
    isrcs: Vec<String>,
    #[serde(default)]
    tags: Vec<MbTag>,
    #[serde(rename = "artist-credit", default)]
    artist_credit: Vec<MbArtistCredit>,
    #[serde(default)]
    releases: Vec<MbRecordingRelease>,
    #[serde(default)]
    relations: Vec<MbRelation>,
}

#[derive(Debug, Deserialize)]
struct MbMediumTrack {
    position: Option<i32>,
    recording: Option<MbRecording>,
}

#[derive(Debug, Deserialize)]
struct MbMedium {
    position: Option<i32>,
    #[serde(default)]
    tracks: Vec<MbMediumTrack>,
}

#[derive(Debug, Deserialize)]
struct MbRelease {
    #[serde(rename = "release-group")]
    release_group: Option<MbRecordingReleaseGroup>,
    #[serde(default)]
    media: Vec<MbMedium>,
    #[serde(default)]
    relations: Vec<MbRelation>,
}

#[derive(Debug, Deserialize)]
struct LbPopularityRow {
    #[serde(
        alias = "recording_mbid",
        alias = "artist_mbid",
        alias = "release_group_mbid"
    )]
    mbid: Option<Uuid>,
    #[serde(alias = "total_listen_count", alias = "listen_count")]
    score: Option<f64>,
}

fn resolve_dump_file(dump_dir: &Path, name: &str) -> Option<PathBuf> {
    let direct = dump_dir.join(name);
    if direct.is_file() {
        return Some(direct);
    }
    let nested = dump_dir.join("mbdump").join(name);
    if nested.is_file() {
        return Some(nested);
    }
    None
}

fn top_tags(mut tags: Vec<MbTag>) -> Vec<String> {
    tags.sort_by_key(|a| std::cmp::Reverse(a.count));
    tags.into_iter()
        .take(10)
        .map(|t| normalize_text(&t.name))
        .filter(|t| !t.is_empty())
        .collect()
}

fn collect_url_refs(
    relations: &[MbRelation],
    artist_id: Option<Uuid>,
    release_id: Option<Uuid>,
    track_id: Option<Uuid>,
    out: &mut Vec<IngestExternalRef>,
) {
    for rel in relations {
        let Some(url) = rel.url.as_ref().map(|u| u.resource.as_str()) else {
            continue;
        };
        let Some((platform, external_id)) = parse_platform_ref(url) else {
            continue;
        };
        let ref_kind = match platform.as_str() {
            "youtube" | "soundcloud" => "audio_stream",
            _ => "canonical_id",
        };
        out.push(IngestExternalRef {
            id: Uuid::now_v7(),
            artist_id,
            release_id,
            track_id,
            platform,
            external_id,
            url: Some(url.to_string()),
            ref_kind: ref_kind.to_string(),
        });
    }
}

async fn ingest_mb_artists_from_rx(
    pool: &soundex_db::PgPool,
    mut rx: mpsc::Receiver<String>,
    progress: Option<&PgsqlProgress>,
    mut changed_ids: Option<&mut HashSet<Uuid>>,
) -> anyhow::Result<usize> {
    let mut artists = Vec::with_capacity(BATCH_SIZE);
    let mut refs = Vec::with_capacity(BATCH_SIZE * 2);
    let mut total = 0usize;

    while let Some(line) = rx.recv().await {
        if line.trim().is_empty() {
            continue;
        }
        let Ok(parsed) = serde_json::from_str::<MbArtist>(&line) else {
            continue;
        };
        if let Some(ids) = changed_ids.as_deref_mut() {
            ids.insert(parsed.id);
        }
        refs.push(IngestExternalRef {
            id: Uuid::now_v7(),
            artist_id: Some(parsed.id),
            release_id: None,
            track_id: None,
            platform: "musicbrainz".to_string(),
            external_id: parsed.id.to_string(),
            url: Some(format!("https://musicbrainz.org/artist/{}", parsed.id)),
            ref_kind: "canonical_id".to_string(),
        });
        collect_url_refs(&parsed.relations, Some(parsed.id), None, None, &mut refs);
        artists.push(IngestArtist {
            id: parsed.id,
            name: normalize_text(&parsed.name),
            sort_name: parsed.sort_name.map(|s| normalize_text(&s)),
            country: parsed.country,
            tags: top_tags(parsed.tags),
        });

        if artists.len() >= BATCH_SIZE {
            let er = dedup_refs(std::mem::take(&mut refs));
            upsert_mb_artists(pool, &artists).await?;
            upsert_mb_external_refs(pool, &er).await?;
            total += artists.len();
            artists.clear();
            if let Some(p) = progress {
                p.maybe_log("artists", total);
            }
        }
    }

    if !artists.is_empty() {
        let er = dedup_refs(refs);
        upsert_mb_artists(pool, &artists).await?;
        upsert_mb_external_refs(pool, &er).await?;
        total += artists.len();
    }

    Ok(total)
}

async fn ingest_mb_release_groups_from_rx(
    pool: &soundex_db::PgPool,
    mut rx: mpsc::Receiver<String>,
    progress: Option<&PgsqlProgress>,
    mut changed_ids: Option<&mut HashSet<Uuid>>,
) -> anyhow::Result<usize> {
    let mut releases = Vec::with_capacity(BATCH_SIZE);
    let mut refs = Vec::with_capacity(BATCH_SIZE * 2);
    let mut total = 0usize;

    while let Some(line) = rx.recv().await {
        if line.trim().is_empty() {
            continue;
        }
        let Ok(parsed) = serde_json::from_str::<MbReleaseGroup>(&line) else {
            continue;
        };
        if let Some(ids) = changed_ids.as_deref_mut() {
            ids.insert(parsed.id);
        }
        refs.push(IngestExternalRef {
            id: Uuid::now_v7(),
            artist_id: None,
            release_id: Some(parsed.id),
            track_id: None,
            platform: "musicbrainz".to_string(),
            external_id: parsed.id.to_string(),
            url: Some(format!(
                "https://musicbrainz.org/release-group/{}",
                parsed.id
            )),
            ref_kind: "canonical_id".to_string(),
        });
        collect_url_refs(&parsed.relations, None, Some(parsed.id), None, &mut refs);
        releases.push(IngestRelease {
            id: parsed.id,
            title: normalize_text(&parsed.title),
            release_type: parsed.primary_type,
            release_date: parsed.first_release_date,
            cover_url: Some(format!(
                "https://coverartarchive.org/release-group/{}/front-500",
                parsed.id
            )),
        });

        if releases.len() >= BATCH_SIZE {
            let er = dedup_refs(std::mem::take(&mut refs));
            upsert_mb_releases(pool, &releases).await?;
            upsert_mb_external_refs(pool, &er).await?;
            total += releases.len();
            releases.clear();
            if let Some(p) = progress {
                p.maybe_log("release-groups", total);
            }
        }
    }

    if !releases.is_empty() {
        let er = dedup_refs(refs);
        upsert_mb_releases(pool, &releases).await?;
        upsert_mb_external_refs(pool, &er).await?;
        total += releases.len();
    }

    Ok(total)
}

async fn ingest_mb_recordings_from_rx(
    pool: &soundex_db::PgPool,
    mut rx: mpsc::Receiver<String>,
    insert_release_tracks: bool,
    progress: Option<&PgsqlProgress>,
    mut changed_ids: Option<&mut HashSet<Uuid>>,
) -> anyhow::Result<usize> {
    let mut tracks = Vec::with_capacity(BATCH_SIZE);
    let mut track_artists = Vec::with_capacity(BATCH_SIZE * 2);
    let mut release_tracks = Vec::with_capacity(if insert_release_tracks {
        BATCH_SIZE * 2
    } else {
        0
    });
    let mut refs = Vec::with_capacity(BATCH_SIZE * 2);
    let mut total = 0usize;

    while let Some(line) = rx.recv().await {
        if line.trim().is_empty() {
            continue;
        }
        let Ok(parsed) = serde_json::from_str::<MbRecording>(&line) else {
            continue;
        };
        if let Some(ids) = changed_ids.as_deref_mut() {
            ids.insert(parsed.id);
        }
        refs.push(IngestExternalRef {
            id: Uuid::now_v7(),
            artist_id: None,
            release_id: None,
            track_id: Some(parsed.id),
            platform: "musicbrainz".to_string(),
            external_id: parsed.id.to_string(),
            url: Some(format!("https://musicbrainz.org/recording/{}", parsed.id)),
            ref_kind: "canonical_id".to_string(),
        });
        collect_url_refs(&parsed.relations, None, None, Some(parsed.id), &mut refs);

        for (idx, credit) in parsed.artist_credit.iter().enumerate() {
            if let Some(artist) = &credit.artist {
                track_artists.push(IngestTrackArtist {
                    track_id: parsed.id,
                    artist_id: artist.id,
                    role: if idx == 0 { "main" } else { "featured" }.to_string(),
                    position: idx as i32,
                });
            }
        }
        if insert_release_tracks {
            for rel in &parsed.releases {
                if let Some(rg) = &rel.release_group {
                    release_tracks.push(IngestReleaseTrack {
                        release_id: rg.id,
                        track_id: parsed.id,
                        disc_number: 1,
                        track_number: 1,
                    });
                }
            }
        }

        tracks.push(IngestTrack {
            id: parsed.id,
            title: normalize_text(&parsed.title),
            duration_ms: parsed.length,
            isrc: parsed
                .isrcs
                .into_iter()
                .next()
                .map(|s| s.trim().to_uppercase()),
            tags: top_tags(parsed.tags),
        });

        if tracks.len() >= BATCH_SIZE {
            let t = dedup_tracks(std::mem::take(&mut tracks));
            let ta = dedup_track_artists(std::mem::take(&mut track_artists));
            let rt = dedup_release_tracks(std::mem::take(&mut release_tracks));
            let er = dedup_refs(std::mem::take(&mut refs));
            upsert_mb_tracks(pool, &t).await?;
            tokio::try_join!(
                upsert_track_artists(pool, &ta),
                upsert_release_tracks(pool, &rt),
                upsert_mb_external_refs(pool, &er),
            )?;
            total += t.len();
            if let Some(p) = progress {
                p.maybe_log("recordings", total);
            }
        }
    }

    if !tracks.is_empty() {
        let t = dedup_tracks(tracks);
        let ta = dedup_track_artists(track_artists);
        let rt = dedup_release_tracks(release_tracks);
        let er = dedup_refs(refs);
        upsert_mb_tracks(pool, &t).await?;
        tokio::try_join!(
            upsert_track_artists(pool, &ta),
            upsert_release_tracks(pool, &rt),
            upsert_mb_external_refs(pool, &er),
        )?;
        total += t.len();
    }

    Ok(total)
}

fn dedup_tracks(batch: Vec<IngestTrack>) -> Vec<IngestTrack> {
    let mut seen = HashSet::with_capacity(batch.len());
    batch.into_iter().filter(|t| seen.insert(t.id)).collect()
}

fn dedup_track_artists(batch: Vec<IngestTrackArtist>) -> Vec<IngestTrackArtist> {
    let mut seen = HashSet::with_capacity(batch.len());
    batch
        .into_iter()
        .filter(|ta| seen.insert((ta.track_id, ta.artist_id, ta.role.clone())))
        .collect()
}

fn dedup_release_tracks(batch: Vec<IngestReleaseTrack>) -> Vec<IngestReleaseTrack> {
    let mut seen = HashSet::with_capacity(batch.len());
    batch
        .into_iter()
        .filter(|rt| seen.insert((rt.release_id, rt.track_id, rt.disc_number, rt.track_number)))
        .collect()
}

fn dedup_refs(batch: Vec<IngestExternalRef>) -> Vec<IngestExternalRef> {
    let mut seen = HashSet::with_capacity(batch.len());
    batch
        .into_iter()
        .filter(|r| seen.insert((r.platform.clone(), r.external_id.clone())))
        .collect()
}

async fn ingest_mb_releases_from_rx(
    pool: &soundex_db::PgPool,
    mut rx: mpsc::Receiver<String>,
    release_tracks_only: bool,
    progress: Option<&PgsqlProgress>,
    mut changed_releases: Option<&mut HashSet<Uuid>>,
    mut changed_tracks: Option<&mut HashSet<Uuid>>,
) -> anyhow::Result<usize> {
    let mut tracks = Vec::with_capacity(if release_tracks_only { 0 } else { BATCH_SIZE });
    let mut track_artists = Vec::with_capacity(if release_tracks_only {
        0
    } else {
        BATCH_SIZE * 2
    });
    let mut release_tracks = Vec::with_capacity(BATCH_SIZE * 2);
    let mut refs = Vec::with_capacity(BATCH_SIZE * 2);
    let mut total = 0usize;
    let mut releases_seen = 0usize;

    while let Some(line) = rx.recv().await {
        if line.trim().is_empty() {
            continue;
        }
        let Ok(parsed) = serde_json::from_str::<MbRelease>(&line) else {
            continue;
        };
        releases_seen += 1;
        let rg_id = parsed.release_group.as_ref().map(|rg| rg.id);
        if let Some(release_id) = rg_id {
            if let Some(ids) = changed_releases.as_deref_mut() {
                ids.insert(release_id);
            }
            collect_url_refs(&parsed.relations, None, Some(release_id), None, &mut refs);
        }

        for medium in parsed.media {
            let disc_number = medium.position.unwrap_or(1).max(1);
            for mtrack in medium.tracks {
                let Some(rec) = mtrack.recording else {
                    continue;
                };
                let track_number = mtrack.position.unwrap_or(1).max(1);
                if let Some(release_id) = rg_id {
                    release_tracks.push(IngestReleaseTrack {
                        release_id,
                        track_id: rec.id,
                        disc_number,
                        track_number,
                    });
                }
                if release_tracks_only {
                    continue;
                }
                if let Some(ids) = changed_tracks.as_deref_mut() {
                    ids.insert(rec.id);
                }
                refs.push(IngestExternalRef {
                    id: Uuid::now_v7(),
                    artist_id: None,
                    release_id: None,
                    track_id: Some(rec.id),
                    platform: "musicbrainz".to_string(),
                    external_id: rec.id.to_string(),
                    url: Some(format!("https://musicbrainz.org/recording/{}", rec.id)),
                    ref_kind: "canonical_id".to_string(),
                });
                collect_url_refs(&rec.relations, None, None, Some(rec.id), &mut refs);

                for (idx, credit) in rec.artist_credit.iter().enumerate() {
                    if let Some(artist) = &credit.artist {
                        track_artists.push(IngestTrackArtist {
                            track_id: rec.id,
                            artist_id: artist.id,
                            role: if idx == 0 { "main" } else { "featured" }.to_string(),
                            position: idx as i32,
                        });
                    }
                }
                tracks.push(IngestTrack {
                    id: rec.id,
                    title: normalize_text(&rec.title),
                    duration_ms: rec.length,
                    isrc: rec
                        .isrcs
                        .into_iter()
                        .next()
                        .map(|s| s.trim().to_uppercase()),
                    tags: top_tags(rec.tags),
                });
            }
        }

        if release_tracks.len() >= BATCH_SIZE
            || tracks.len() >= BATCH_SIZE
            || refs.len() >= BATCH_SIZE
        {
            let rt = dedup_release_tracks(std::mem::take(&mut release_tracks));
            let er = dedup_refs(std::mem::take(&mut refs));
            if release_tracks_only {
                tokio::try_join!(
                    upsert_release_tracks(pool, &rt),
                    upsert_mb_external_refs(pool, &er),
                )?;
                total += rt.len();
            } else {
                let t = dedup_tracks(std::mem::take(&mut tracks));
                let ta = dedup_track_artists(std::mem::take(&mut track_artists));
                upsert_mb_tracks(pool, &t).await?;
                tokio::try_join!(
                    upsert_track_artists(pool, &ta),
                    upsert_release_tracks(pool, &rt),
                    upsert_mb_external_refs(pool, &er),
                )?;
                total += t.len();
            }
            if let Some(p) = progress {
                p.maybe_log("releases", releases_seen);
            }
        }
    }

    if !release_tracks.is_empty() || !tracks.is_empty() || !refs.is_empty() {
        let rt = dedup_release_tracks(release_tracks);
        let er = dedup_refs(refs);
        if release_tracks_only {
            tokio::try_join!(
                upsert_release_tracks(pool, &rt),
                upsert_mb_external_refs(pool, &er),
            )?;
            total += rt.len();
        } else {
            let t = dedup_tracks(tracks);
            let ta = dedup_track_artists(track_artists);
            upsert_mb_tracks(pool, &t).await?;
            tokio::try_join!(
                upsert_track_artists(pool, &ta),
                upsert_release_tracks(pool, &rt),
                upsert_mb_external_refs(pool, &er),
            )?;
            total += t.len();
        }
    }

    Ok(total)
}

async fn stream_local_file_lines(
    path: &Path,
    tx: mpsc::Sender<String>,
    limit: Option<usize>,
    progress: Option<&PgsqlProgress>,
) -> anyhow::Result<()> {
    let file = File::open(path).await?;
    let mut lines = BufReader::new(file).lines();
    let mut sent = 0usize;
    while let Some(line) = lines.next_line().await? {
        if let Some(max) = limit
            && sent >= max
        {
            break;
        }
        if let Some(p) = progress {
            p.add_bytes(line.len() as u64 + 1);
        }
        if tx.send(line).await.is_err() {
            break;
        }
        sent += 1;
    }
    Ok(())
}

struct CountingReader<R> {
    inner: R,
    progress: Option<Arc<PgsqlProgress>>,
}

impl<R: Read> Read for CountingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        if n > 0
            && let Some(p) = &self.progress
        {
            p.add_bytes(n as u64);
        }
        Ok(n)
    }
}

fn archive_part_path(dest: &Path) -> PathBuf {
    let mut name = dest.file_name().unwrap_or_default().to_os_string();
    name.push(".part");
    dest.with_file_name(name)
}

async fn download_file_with_resume(
    client: &reqwest::Client,
    url: &str,
    dest_path: &Path,
    expected_len: u64,
) -> anyhow::Result<u64> {
    if let Some(parent) = dest_path.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }

    if let Ok(meta) = tokio::fs::metadata(dest_path).await {
        let existing_len = meta.len();
        if existing_len > 0 && (expected_len == 0 || existing_len == expected_len) {
            info!(path = ?dest_path, bytes = existing_len, "Reusing already downloaded archive");
            return Ok(existing_len);
        }
    }

    let part_path = archive_part_path(dest_path);
    let started_at = Instant::now();
    let mut last_log = Instant::now();
    let mut attempts = 0u32;

    loop {
        let mut downloaded = tokio::fs::metadata(&part_path)
            .await
            .map(|m| m.len())
            .unwrap_or(0);

        if expected_len > 0 && downloaded == expected_len {
            tokio::fs::rename(&part_path, dest_path).await?;
            info!(
                phase = "download",
                path = ?dest_path,
                bytes = downloaded,
                "Archive download already complete"
            );
            return Ok(downloaded);
        }

        let mut req = client.get(url);
        if downloaded > 0 {
            info!(url, offset = downloaded, "Resuming archive download");
            req = req.header(reqwest::header::RANGE, format!("bytes={downloaded}-"));
        } else {
            info!(url, path = ?part_path, "Starting archive download");
        }

        let response = match req.send().await {
            Ok(resp) => resp,
            Err(err) => {
                attempts += 1;
                if attempts > MAX_DOWNLOAD_RETRIES {
                    return Err(err).context("Exceeded max download retries sending HTTP request");
                }
                let backoff = Duration::from_secs(
                    (2u64.saturating_pow(attempts.min(6))).min(MAX_RETRY_BACKOFF_SECS),
                );
                warn!(
                    url,
                    attempt = attempts,
                    max_attempts = MAX_DOWNLOAD_RETRIES,
                    retry_in_secs = backoff.as_secs(),
                    error = %err,
                    "Download request failed; retrying"
                );
                tokio::time::sleep(backoff).await;
                continue;
            }
        };

        let status = response.status();
        if status == reqwest::StatusCode::RANGE_NOT_SATISFIABLE {
            if expected_len > 0 && downloaded >= expected_len {
                tokio::fs::rename(&part_path, dest_path).await?;
                return Ok(downloaded);
            }
            warn!(
                url,
                offset = downloaded,
                "Server returned 416; restarting download"
            );
            let _ = tokio::fs::remove_file(&part_path).await;
            continue;
        }

        if !status.is_success() {
            return Err(anyhow::anyhow!("HTTP {status} while downloading {url}"));
        }

        let append = status == reqwest::StatusCode::PARTIAL_CONTENT && downloaded > 0;
        if status == reqwest::StatusCode::OK && downloaded > 0 {
            warn!(
                url,
                "Server ignored Range header and returned 200 OK; restarting download from 0"
            );
            downloaded = 0;
        }

        let mut file = if append {
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(&part_path)
                .await?
        } else {
            File::create(&part_path).await?
        };

        let mut stream = response.bytes_stream();
        let mut stream_err: Option<reqwest::Error> = None;

        while let Some(chunk_res) = futures_util::StreamExt::next(&mut stream).await {
            match chunk_res {
                Ok(chunk) => {
                    file.write_all(&chunk).await?;
                    downloaded += chunk.len() as u64;
                    if last_log.elapsed().as_millis() as u64 >= PROGRESS_LOG_INTERVAL_MS {
                        last_log = Instant::now();
                        let elapsed = started_at.elapsed().as_secs_f64().max(0.001);
                        let mb = downloaded as f64 / (1024.0 * 1024.0);
                        if expected_len > 0 {
                            let pct =
                                ((downloaded as f64 / expected_len as f64) * 100.0).min(100.0);
                            let total_mb = expected_len as f64 / (1024.0 * 1024.0);
                            info!(
                                phase = "download",
                                download_pct = format!("{pct:.1}%"),
                                downloaded_mb = format!("{mb:.1}"),
                                total_mb = format!("{total_mb:.1}"),
                                elapsed = %format_eta(elapsed),
                                "Archive download progress"
                            );
                        } else {
                            info!(
                                phase = "download",
                                downloaded_mb = format!("{mb:.1}"),
                                elapsed = %format_eta(elapsed),
                                "Archive download progress"
                            );
                        }
                    }
                }
                Err(err) => {
                    stream_err = Some(err);
                    break;
                }
            }
        }

        file.flush().await?;
        drop(file);

        if let Some(err) = stream_err {
            attempts += 1;
            if attempts > MAX_DOWNLOAD_RETRIES {
                return Err(err).context("Exceeded max download retries reading response body");
            }
            let backoff = Duration::from_secs(
                (2u64.saturating_pow(attempts.min(6))).min(MAX_RETRY_BACKOFF_SECS),
            );
            warn!(
                url,
                downloaded,
                attempt = attempts,
                max_attempts = MAX_DOWNLOAD_RETRIES,
                retry_in_secs = backoff.as_secs(),
                error = %err,
                "Download stream interrupted; will resume with HTTP Range"
            );
            tokio::time::sleep(backoff).await;
            continue;
        }

        if expected_len > 0 && downloaded < expected_len {
            attempts += 1;
            if attempts > MAX_DOWNLOAD_RETRIES {
                return Err(anyhow::anyhow!(
                    "Download ended prematurely for {url}: got {downloaded}/{expected_len} bytes"
                ));
            }
            let backoff = Duration::from_secs(
                (2u64.saturating_pow(attempts.min(6))).min(MAX_RETRY_BACKOFF_SECS),
            );
            warn!(
                url,
                downloaded,
                expected_len,
                attempt = attempts,
                retry_in_secs = backoff.as_secs(),
                "Download ended before Content-Length; resuming"
            );
            tokio::time::sleep(backoff).await;
            continue;
        }

        tokio::fs::rename(&part_path, dest_path).await?;
        info!(
            phase = "download",
            path = ?dest_path,
            downloaded_mb = format!("{:.1}", downloaded as f64 / (1024.0 * 1024.0)),
            elapsed = %format_eta(started_at.elapsed().as_secs_f64()),
            "Archive download completed"
        );
        return Ok(downloaded);
    }
}

fn parse_replication_packet_number(raw: &str) -> Option<u64> {
    let trimmed = raw.trim();
    if let Ok(n) = trimmed.parse::<u64>() {
        return Some(n);
    }
    let stripped = trimmed
        .strip_prefix("replication-")
        .unwrap_or(trimmed)
        .strip_suffix(".tar.bz2")
        .or_else(|| {
            trimmed
                .strip_prefix("replication-")?
                .strip_suffix(".tar.xz")
        })
        .unwrap_or(trimmed);
    stripped.trim().parse::<u64>().ok()
}

#[derive(Debug, Deserialize)]
struct ReplicationInfoResponse {
    last_packet: String,
}

async fn fetch_latest_replication_packet(
    client: &reqwest::Client,
    api_base_url: &str,
    token: &str,
) -> anyhow::Result<u64> {
    let base = api_base_url.trim_end_matches('/');
    let url = format!("{base}/replication-info?token={token}");
    let info: ReplicationInfoResponse = client
        .get(&url)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    parse_replication_packet_number(&info.last_packet).ok_or_else(|| {
        anyhow::anyhow!(
            "Could not parse packet number from replication-info: {:?}",
            info.last_packet
        )
    })
}

async fn download_incremental_archive(
    client: &reqwest::Client,
    url: &str,
    dest_path: &Path,
) -> anyhow::Result<bool> {
    if let Some(parent) = dest_path.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    let mut attempts = 0u32;
    loop {
        let resp = match client.get(url).send().await {
            Ok(r) => r,
            Err(err) => {
                attempts += 1;
                if attempts > 5 {
                    return Err(err).context("Failed to fetch incremental MusicBrainz archive");
                }
                let backoff = Duration::from_secs(2u64.saturating_pow(attempts.min(5)));
                warn!(attempt = attempts, retry_in_secs = backoff.as_secs(), error = %err, "Incremental download error; retrying");
                tokio::time::sleep(backoff).await;
                continue;
            }
        };
        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(false);
        }
        if !resp.status().is_success() {
            return Err(anyhow::anyhow!(
                "HTTP {} while fetching incremental archive",
                resp.status()
            ));
        }
        let mut file = File::create(dest_path).await?;
        let mut stream = resp.bytes_stream();
        while let Some(chunk) = futures_util::StreamExt::next(&mut stream).await {
            file.write_all(&chunk?).await?;
        }
        file.flush().await?;
        return Ok(true);
    }
}

fn derive_index_docs_url(reload_url: &str) -> String {
    let trimmed = reload_url.trim_end_matches('/');
    if let Some(base) = trimmed.strip_suffix("/reload-index") {
        format!("{base}/index-docs")
    } else {
        format!("{trimmed}/internal/index-docs")
    }
}

async fn push_index_docs(client: &reqwest::Client, url: &str, docs: &[SearchHit]) -> bool {
    if docs.is_empty() {
        return true;
    }
    let mut req = client.post(url).json(&serde_json::json!({ "docs": docs }));
    if let Ok(token) = std::env::var("SOUNDEX_INTERNAL_TOKEN")
        && !token.is_empty()
    {
        req = req.header("x-internal-token", token);
    }
    match req.send().await {
        Ok(res) if res.status().is_success() => true,
        Ok(res) => {
            warn!(url, status = %res.status(), "API incremental index-docs returned non-success");
            false
        }
        Err(err) => {
            warn!(url, error = %err, "Could not reach soundex-api for incremental index-docs");
            false
        }
    }
}

async fn stream_local_tar_xz_lines(
    path: PathBuf,
    entry_suffix: &'static str,
    tx: mpsc::Sender<String>,
    limit: Option<usize>,
    progress: Option<Arc<PgsqlProgress>>,
) -> anyhow::Result<Option<u64>> {
    info!(
        path = ?path,
        entry_suffix,
        ?limit,
        "Ingesting local MusicBrainz archive"
    );
    let seq = tokio::task::spawn_blocking(move || -> anyhow::Result<Option<u64>> {
        let file = std::fs::File::open(&path)?;
        let counting = CountingReader {
            inner: file,
            progress,
        };
        let buffered = StdBufReader::with_capacity(256 * 1024, counting);
        let decoder = XzDecoder::new(buffered);
        let mut archive = Archive::new(decoder);
        let mut replication_seq = None;
        for entry in archive.entries()? {
            let mut entry = entry?;
            let entry_path = entry.path()?.to_string_lossy().to_string();
            if entry_path == "REPLICATION_SEQUENCE" || entry_path.ends_with("/REPLICATION_SEQUENCE")
            {
                let mut text = String::new();
                if entry.read_to_string(&mut text).is_ok() {
                    replication_seq = parse_replication_packet_number(&text);
                }
                continue;
            }
            if entry_path == entry_suffix || entry_path.ends_with(&format!("/{entry_suffix}")) {
                let reader = StdBufReader::with_capacity(256 * 1024, entry);
                for (sent, line) in reader.lines().enumerate() {
                    if let Some(max) = limit
                        && sent >= max
                    {
                        break;
                    }
                    if tx.blocking_send(line?).is_err() {
                        break;
                    }
                }
                break;
            }
        }
        Ok(replication_seq)
    })
    .await??;

    Ok(seq)
}

async fn stream_remote_tar_xz_lines(
    client: &reqwest::Client,
    url: &str,
    entry_suffix: &'static str,
    tx: mpsc::Sender<String>,
    limit: Option<usize>,
    progress: Option<Arc<PgsqlProgress>>,
) -> anyhow::Result<()> {
    info!(
        url,
        entry_suffix,
        ?limit,
        "Streaming remote MusicBrainz archive"
    );
    let response = client.get(url).send().await?.error_for_status()?;
    let byte_stream = response
        .bytes_stream()
        .map_err(std::io::Error::other)
        .inspect_ok(move |chunk| {
            if let Some(p) = &progress {
                p.add_bytes(chunk.len() as u64);
            }
        });
    let stream_reader = StreamReader::new(byte_stream);
    let sync_reader = SyncIoBridge::new(stream_reader);

    tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
        let decoder = XzDecoder::new(sync_reader);
        let mut archive = Archive::new(decoder);
        for entry in archive.entries()? {
            let entry = entry?;
            let path = entry.path()?.to_string_lossy().to_string();
            if path == entry_suffix || path.ends_with(&format!("/{entry_suffix}")) {
                let reader = StdBufReader::new(entry);
                for (sent, line) in reader.lines().enumerate() {
                    if let Some(max) = limit
                        && sent >= max
                    {
                        break;
                    }
                    if tx.blocking_send(line?).is_err() {
                        break;
                    }
                }
                break;
            }
        }
        Ok(())
    })
    .await??;

    Ok(())
}

#[derive(Debug, Deserialize)]
struct AcoustIdRow {
    #[serde(alias = "recording_mbid", alias = "track_id")]
    track_id: Uuid,
    #[serde(alias = "duration", alias = "duration_sec")]
    duration_sec: i32,
    fingerprint: Vec<i32>,
}

async fn ingest_acoustid(
    pool: &soundex_db::PgPool,
    path: &Path,
    limit: Option<usize>,
) -> anyhow::Result<u64> {
    let file = File::open(path).await?;
    let mut lines = BufReader::new(file).lines();
    let mut batch = Vec::with_capacity(BATCH_SIZE);
    let mut inserted = 0u64;
    let mut read_count = 0usize;

    while let Some(line) = lines.next_line().await? {
        if let Some(max) = limit
            && read_count >= max
        {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        read_count += 1;
        let Ok(row) = serde_json::from_str::<AcoustIdRow>(trimmed) else {
            continue;
        };
        if row.fingerprint.len() < 8 || row.duration_sec <= 0 {
            continue;
        }
        batch.push(IngestFingerprint {
            id: Uuid::now_v7(),
            track_id: row.track_id,
            fingerprint: row.fingerprint,
            duration_sec: row.duration_sec,
        });
        if batch.len() >= BATCH_SIZE {
            inserted += upsert_acoustid_fingerprints(pool, &batch).await?;
            batch.clear();
        }
    }
    if !batch.is_empty() {
        inserted += upsert_acoustid_fingerprints(pool, &batch).await?;
    }
    Ok(inserted)
}

async fn ingest_listenbrainz(
    pool: &soundex_db::PgPool,
    path: &Path,
    target: PopularityTarget,
) -> anyhow::Result<u64> {
    let table = match target {
        PopularityTarget::Tracks => "tracks",
        PopularityTarget::Artists => "artists",
        PopularityTarget::Releases => "releases",
    };
    let file = File::open(path).await?;
    let mut lines = BufReader::new(file).lines();
    let mut batch: Vec<(Uuid, f64)> = Vec::with_capacity(5000);
    let mut updated = 0u64;

    while let Some(line) = lines.next_line().await? {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let parsed = if trimmed.starts_with('{') {
            serde_json::from_str::<LbPopularityRow>(trimmed)
                .ok()
                .and_then(|r| Some((r.mbid?, r.score?)))
        } else {
            let mut parts = trimmed.split(['\t', ',']);
            let mbid = parts.next().and_then(|s| Uuid::parse_str(s.trim()).ok());
            let score = parts.next().and_then(|s| s.trim().parse::<f64>().ok());
            mbid.zip(score)
        };
        if let Some(pair) = parsed {
            batch.push(pair);
        }
        if batch.len() >= 5000 {
            updated += update_popularity_scores(pool, table, &batch).await?;
            batch.clear();
        }
    }
    if !batch.is_empty() {
        updated += update_popularity_scores(pool, table, &batch).await?;
    }
    Ok(updated)
}

async fn rebuild_tantivy_index(
    pool: &soundex_db::PgPool,
    index_dir: &Path,
) -> anyhow::Result<usize> {
    let engine = SearchEngine::open_or_create(index_dir)?;
    let mut writer = engine.writer(100_000_000)?;
    writer.delete_all_documents()?;

    let total_docs = count_index_documents(pool).await?.max(0) as usize;
    let started_at = Instant::now();
    let mut last_log = Instant::now();
    let page_size = 5000i64;
    let mut total = 0usize;

    for entity_type in ["artist", "album", "track"] {
        let mut after_id = None;
        loop {
            let rows = fetch_index_documents_after(pool, entity_type, after_id, page_size).await?;
            if rows.is_empty() {
                break;
            }
            for row in &rows {
                engine.index_hit(
                    &writer,
                    &SearchHit {
                        id: row.id.to_string(),
                        entity_type: row.entity_type.clone(),
                        title: row.title.clone(),
                        artist: row.artist.clone(),
                        album: row.album.clone(),
                        isrc: row.isrc.clone(),
                        popularity: row.popularity,
                        score: 0.0,
                    },
                )?;
            }
            total += rows.len();
            after_id = rows.last().map(|r| r.id);

            if last_log.elapsed().as_millis() as u64 >= PROGRESS_LOG_INTERVAL_MS {
                last_log = Instant::now();
                let elapsed = started_at.elapsed().as_secs_f64().max(0.001);
                let rate = total as f64 / elapsed;
                if total_docs > 0 {
                    let pct = ((total as f64 / total_docs as f64) * 100.0).min(100.0);
                    let eta = if total < total_docs {
                        format_eta(elapsed * (total_docs - total) as f64 / total as f64)
                    } else {
                        "0s".to_string()
                    };
                    info!(
                        phase = "tantivy",
                        tantivy_pct = format!("{pct:.1}%"),
                        tantivy_eta = %eta,
                        indexed = total,
                        total = total_docs,
                        docs_per_sec = format!("{rate:.0}"),
                        "Tantivy index progress"
                    );
                } else {
                    info!(
                        phase = "tantivy",
                        indexed = total,
                        docs_per_sec = format!("{rate:.0}"),
                        elapsed = %format_eta(elapsed),
                        "Tantivy index progress"
                    );
                }
            }
        }
    }

    writer.commit()?;
    engine.reload()?;
    info!(
        phase = "tantivy",
        tantivy_pct = "100.0%",
        indexed = total,
        elapsed = %format_eta(started_at.elapsed().as_secs_f64()),
        "Tantivy index build completed"
    );
    Ok(total)
}

async fn notify_api_reload(client: &reqwest::Client, url: &str) {
    let mut req = client.post(url);
    if let Ok(token) = std::env::var("SOUNDEX_INTERNAL_TOKEN")
        && !token.is_empty()
    {
        req = req.header("x-internal-token", token);
    }
    match req.send().await {
        Ok(res) if res.status().is_success() => info!(url, "Notified soundex-api to reload index"),
        Ok(res) => warn!(url, status = %res.status(), "API index reload returned non-success"),
        Err(err) => warn!(url, error = %err, "Could not reach soundex-api for index reload"),
    }
}

async fn stage_already_synced(
    pool: &soundex_db::PgPool,
    stage_key: &str,
    latest: &str,
    force: bool,
    limit: Option<usize>,
) -> anyhow::Result<bool> {
    if force || limit.is_some() {
        return Ok(false);
    }
    Ok(get_ingest_version(pool, stage_key).await?.as_deref() == Some(latest))
}

async fn cleanup_archive_if_needed(path: &Path, keep_archives: bool) {
    if keep_archives {
        return;
    }
    if let Err(err) = tokio::fs::remove_file(path).await
        && err.kind() != std::io::ErrorKind::NotFound
    {
        warn!(path = ?path, error = %err, "Failed to remove temporary archive after ingestion");
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_sync_incremental(
    pool: &soundex_db::PgPool,
    mb_api_base_url: &str,
    mb_token: &str,
    index_dir: &Path,
    cache_dir: &Path,
    api_reload_url: Option<&str>,
    start_seq: Option<u64>,
    max_packets: Option<u64>,
) -> anyhow::Result<u64> {
    let client = reqwest::Client::builder()
        .user_agent("soundex-ingest/0.1.0")
        .tcp_keepalive(Duration::from_secs(60))
        .connect_timeout(Duration::from_secs(30))
        .read_timeout(Duration::from_secs(120))
        .build()?;

    let current_seq = match start_seq {
        Some(seq) => seq,
        None => get_ingest_version(pool, MB_REPLICATION_SEQ_KEY)
            .await?
            .as_deref()
            .and_then(parse_replication_packet_number)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "No {MB_REPLICATION_SEQ_KEY} found in ingest_state; run full `soundex-ingest sync` first or pass --start-seq"
                )
            })?,
    };

    let last_packet = fetch_latest_replication_packet(&client, mb_api_base_url, mb_token).await?;
    if last_packet <= current_seq {
        info!(
            current_seq,
            last_packet, "MusicBrainz incremental feed already up-to-date"
        );
        return Ok(0);
    }

    let lag = last_packet - current_seq;
    if start_seq.is_none() && max_packets.is_none() && lag > MAX_INCREMENTAL_LAG_PACKETS {
        return Err(anyhow::anyhow!(
            "Incremental lag too large ({lag} packets > {MAX_INCREMENTAL_LAG_PACKETS}); full sync required"
        ));
    }

    let target_packet = match max_packets {
        Some(max) => (current_seq + max).min(last_packet),
        None => last_packet,
    };
    let api_base = mb_api_base_url.trim_end_matches('/');
    let inc_cache_dir = cache_dir.join("incremental");

    info!(
        current_seq,
        last_packet, target_packet, lag, "Starting incremental MusicBrainz sync"
    );

    let mut changed_artists = HashSet::new();
    let mut changed_releases = HashSet::new();
    let mut changed_tracks = HashSet::new();
    let mut packets_applied = 0u64;

    for packet in (current_seq + 1)..=target_packet {
        let mut downloaded: Vec<(&'static str, PathBuf)> = Vec::new();
        for entity in ["artist", "release-group", "recording", "release"] {
            let url = format!(
                "{api_base}/json-dumps/json-dump-{packet}/{entity}.tar.xz?token={mb_token}"
            );
            let path = inc_cache_dir.join(format!("json-dump-{packet}-{entity}.tar.xz"));
            if download_incremental_archive(&client, &url, &path).await? {
                downloaded.push((entity, path));
            }
        }

        if downloaded.is_empty() {
            // MetaBrainz incremental JSON dumps typically lag 1-2h behind replication-info.
            info!(
                packet,
                last_packet,
                "Incremental JSON dump packet not yet available (all entities 404); stopping catch-up"
            );
            break;
        }

        let mut artists_n = 0usize;
        let mut rgs_n = 0usize;
        let mut recs_n = 0usize;
        let mut rels_n = 0usize;

        for (entity, path) in downloaded {
            let (tx, rx) = mpsc::channel(BATCH_SIZE * 2);
            match entity {
                "artist" => {
                    let (s, d) = tokio::join!(
                        stream_local_tar_xz_lines(path.clone(), "mbdump/artist", tx, None, None),
                        ingest_mb_artists_from_rx(pool, rx, None, Some(&mut changed_artists))
                    );
                    s?;
                    artists_n = d?;
                }
                "release-group" => {
                    let (s, d) = tokio::join!(
                        stream_local_tar_xz_lines(
                            path.clone(),
                            "mbdump/release-group",
                            tx,
                            None,
                            None
                        ),
                        ingest_mb_release_groups_from_rx(
                            pool,
                            rx,
                            None,
                            Some(&mut changed_releases)
                        )
                    );
                    s?;
                    rgs_n = d?;
                }
                "recording" => {
                    let (s, d) = tokio::join!(
                        stream_local_tar_xz_lines(path.clone(), "mbdump/recording", tx, None, None),
                        ingest_mb_recordings_from_rx(
                            pool,
                            rx,
                            false,
                            None,
                            Some(&mut changed_tracks)
                        )
                    );
                    s?;
                    recs_n = d?;
                }
                "release" => {
                    let (s, d) = tokio::join!(
                        stream_local_tar_xz_lines(path.clone(), "mbdump/release", tx, None, None),
                        ingest_mb_releases_from_rx(
                            pool,
                            rx,
                            false,
                            None,
                            Some(&mut changed_releases),
                            Some(&mut changed_tracks),
                        )
                    );
                    s?;
                    rels_n = d?;
                }
                _ => {}
            }
            cleanup_archive_if_needed(&path, false).await;
        }

        set_ingest_version(pool, MB_REPLICATION_SEQ_KEY, &packet.to_string()).await?;
        packets_applied += 1;
        info!(
            packet,
            artists = artists_n,
            release_groups = rgs_n,
            recordings = recs_n,
            release_tracks = rels_n,
            "Applied incremental MusicBrainz packet"
        );
    }

    let _ = tokio::fs::remove_dir(&inc_cache_dir).await;

    let total_changed = changed_artists.len() + changed_releases.len() + changed_tracks.len();
    if total_changed > 0 {
        let mut hits = Vec::with_capacity(total_changed);
        for (entity_type, set) in [
            ("artist", &changed_artists),
            ("album", &changed_releases),
            ("track", &changed_tracks),
        ] {
            let ids: Vec<Uuid> = set.iter().copied().collect();
            for chunk in ids.chunks(2000) {
                let rows = fetch_index_documents_by_ids(pool, entity_type, chunk).await?;
                for row in rows {
                    hits.push(SearchHit {
                        id: row.id.to_string(),
                        entity_type: row.entity_type,
                        title: row.title,
                        artist: row.artist,
                        album: row.album,
                        isrc: row.isrc,
                        popularity: row.popularity,
                        score: 0.0,
                    });
                }
            }
        }

        if let Some(reload_url) = api_reload_url {
            let index_docs_url = derive_index_docs_url(reload_url);
            let mut ok = true;
            for chunk in hits.chunks(1000) {
                if !push_index_docs(&client, &index_docs_url, chunk).await {
                    ok = false;
                    break;
                }
            }
            if ok {
                info!(
                    indexed = hits.len(),
                    url = %index_docs_url,
                    "Pushed incremental Tantivy updates to soundex-api"
                );
            } else {
                warn!("Falling back to full Tantivy rebuild after API push failure");
                let indexed = rebuild_tantivy_index(pool, index_dir).await?;
                info!(indexed, ?index_dir, "Rebuilt Tantivy search index");
                notify_api_reload(&client, reload_url).await;
            }
        } else {
            let indexed = rebuild_tantivy_index(pool, index_dir).await?;
            info!(indexed, ?index_dir, "Rebuilt Tantivy search index");
        }
    }

    info!(
        packets_applied,
        changed_artists = changed_artists.len(),
        changed_releases = changed_releases.len(),
        changed_tracks = changed_tracks.len(),
        "Incremental MusicBrainz sync finished"
    );
    Ok(packets_applied)
}

#[allow(clippy::too_many_arguments)]
async fn run_sync(
    pool: &soundex_db::PgPool,
    mb_base_url: &str,
    mb_api_base_url: &str,
    mb_token: Option<&str>,
    index_dir: &Path,
    cache_dir: &Path,
    api_reload_url: Option<&str>,
    force: bool,
    keep_archives: bool,
    limit: Option<usize>,
) -> anyhow::Result<()> {
    if !force
        && limit.is_none()
        && let Some(token) = mb_token.filter(|t| !t.trim().is_empty())
        && get_ingest_version(pool, MB_REPLICATION_SEQ_KEY)
            .await?
            .is_some()
    {
        match run_sync_incremental(
            pool,
            mb_api_base_url,
            token,
            index_dir,
            cache_dir,
            api_reload_url,
            None,
            None,
        )
        .await
        {
            Ok(_) => return Ok(()),
            Err(err) => {
                warn!(error = %err, "Incremental sync unavailable; falling back to full dump sync");
            }
        }
    }

    let client = reqwest::Client::builder()
        .user_agent("soundex-ingest/0.1.0")
        .tcp_keepalive(Duration::from_secs(60))
        .connect_timeout(Duration::from_secs(30))
        .read_timeout(Duration::from_secs(120))
        .build()?;
    let base = mb_base_url.trim_end_matches('/');
    let latest_url = format!("{base}/LATEST");
    let latest = client
        .get(&latest_url)
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?
        .trim()
        .to_string();

    if !force
        && limit.is_none()
        && get_ingest_version(pool, "musicbrainz").await?.as_deref() == Some(latest.as_str())
    {
        info!(version = %latest, "MusicBrainz dump already up-to-date; skipping sync");
        return Ok(());
    }

    info!(
        version = %latest,
        ?limit,
        ?cache_dir,
        keep_archives,
        "Starting automated MusicBrainz sync"
    );

    let artist_url = format!("{base}/{latest}/artist.tar.xz");
    let rg_url = format!("{base}/{latest}/release-group.tar.xz");
    let release_url = format!("{base}/{latest}/release.tar.xz");
    let recording_url = format!("{base}/{latest}/recording.tar.xz");

    let (artist_len, rg_len, release_len, recording_len) = tokio::join!(
        fetch_content_length(&client, &artist_url),
        fetch_content_length(&client, &rg_url),
        fetch_content_length(&client, &release_url),
        fetch_content_length(&client, &recording_url),
    );
    let mb_stats = if limit.is_none() {
        let stats = fetch_mb_stats(&client).await;
        info!(
            artists = ?stats.artists,
            release_groups = ?stats.release_groups,
            recordings = ?stats.recordings,
            releases = ?stats.releases,
            "Fetched MusicBrainz entity counts for progress ETA"
        );
        stats
    } else {
        MbStats::default()
    };
    let total_pgsql_bytes = artist_len + rg_len + release_len + recording_len;
    let progress = Arc::new(PgsqlProgress::new(total_pgsql_bytes, limit, 4, mb_stats));
    let version_cache_dir = cache_dir.join(&latest);
    let mut detected_replication_seq: Option<u64> = None;

    // Stage 1: artists
    if stage_already_synced(pool, "musicbrainz:artist", &latest, force, limit).await? {
        info!(version = %latest, "MusicBrainz artists already synced for this version; skipping");
        progress.skip_stage(artist_len);
    } else {
        let (tx, rx) = mpsc::channel(BATCH_SIZE * 2);
        let artist_count = if limit.is_some() {
            progress.start_stage();
            let (stream_res, db_res) = tokio::join!(
                stream_remote_tar_xz_lines(
                    &client,
                    &artist_url,
                    "mbdump/artist",
                    tx,
                    limit,
                    Some(Arc::clone(&progress)),
                ),
                ingest_mb_artists_from_rx(pool, rx, Some(&progress), None)
            );
            stream_res?;
            db_res?
        } else {
            let archive_path = version_cache_dir.join("artist.tar.xz");
            download_file_with_resume(&client, &artist_url, &archive_path, artist_len).await?;
            progress.start_stage();
            let (stream_res, db_res) = tokio::join!(
                stream_local_tar_xz_lines(
                    archive_path.clone(),
                    "mbdump/artist",
                    tx,
                    None,
                    Some(Arc::clone(&progress)),
                ),
                ingest_mb_artists_from_rx(pool, rx, Some(&progress), None)
            );
            if let Some(seq) = stream_res? {
                detected_replication_seq = detected_replication_seq.or(Some(seq));
            }
            let count = db_res?;
            set_ingest_version(pool, "musicbrainz:artist", &latest).await?;
            cleanup_archive_if_needed(&archive_path, keep_archives).await;
            count
        };
        progress.finish_stage(artist_len, artist_count);
        info!(count = artist_count, "Synced MusicBrainz artists");
    }

    // Stage 2: release-groups
    if stage_already_synced(pool, "musicbrainz:release-group", &latest, force, limit).await? {
        info!(version = %latest, "MusicBrainz release-groups already synced for this version; skipping");
        progress.skip_stage(rg_len);
    } else {
        let (tx, rx) = mpsc::channel(BATCH_SIZE * 2);
        let rg_count = if limit.is_some() {
            progress.start_stage();
            let (stream_res, db_res) = tokio::join!(
                stream_remote_tar_xz_lines(
                    &client,
                    &rg_url,
                    "mbdump/release-group",
                    tx,
                    limit,
                    Some(Arc::clone(&progress)),
                ),
                ingest_mb_release_groups_from_rx(pool, rx, Some(&progress), None)
            );
            stream_res?;
            db_res?
        } else {
            let archive_path = version_cache_dir.join("release-group.tar.xz");
            download_file_with_resume(&client, &rg_url, &archive_path, rg_len).await?;
            progress.start_stage();
            let (stream_res, db_res) = tokio::join!(
                stream_local_tar_xz_lines(
                    archive_path.clone(),
                    "mbdump/release-group",
                    tx,
                    None,
                    Some(Arc::clone(&progress)),
                ),
                ingest_mb_release_groups_from_rx(pool, rx, Some(&progress), None)
            );
            if let Some(seq) = stream_res? {
                detected_replication_seq = detected_replication_seq.or(Some(seq));
            }
            let count = db_res?;
            set_ingest_version(pool, "musicbrainz:release-group", &latest).await?;
            cleanup_archive_if_needed(&archive_path, keep_archives).await;
            count
        };
        progress.finish_stage(rg_len, rg_count);
        info!(count = rg_count, "Synced MusicBrainz release-groups");
    }

    // Stage 3: standalone recordings (before releases so tracks/artists/refs are written once)
    if stage_already_synced(pool, "musicbrainz:recording", &latest, force, limit).await? {
        info!(version = %latest, "MusicBrainz recordings already synced for this version; skipping");
        progress.skip_stage(recording_len);
    } else {
        let (tx, rx) = mpsc::channel(BATCH_SIZE * 2);
        let insert_release_tracks = limit.is_some();
        let recording_count = if limit.is_some() {
            progress.start_stage();
            let (stream_res, db_res) = tokio::join!(
                stream_remote_tar_xz_lines(
                    &client,
                    &recording_url,
                    "mbdump/recording",
                    tx,
                    limit,
                    Some(Arc::clone(&progress)),
                ),
                ingest_mb_recordings_from_rx(
                    pool,
                    rx,
                    insert_release_tracks,
                    Some(&progress),
                    None
                )
            );
            stream_res?;
            db_res?
        } else {
            let archive_path = version_cache_dir.join("recording.tar.xz");
            download_file_with_resume(&client, &recording_url, &archive_path, recording_len)
                .await?;
            progress.start_stage();
            let (stream_res, db_res) = tokio::join!(
                stream_local_tar_xz_lines(
                    archive_path.clone(),
                    "mbdump/recording",
                    tx,
                    None,
                    Some(Arc::clone(&progress)),
                ),
                ingest_mb_recordings_from_rx(
                    pool,
                    rx,
                    insert_release_tracks,
                    Some(&progress),
                    None
                )
            );
            if let Some(seq) = stream_res? {
                detected_replication_seq = detected_replication_seq.or(Some(seq));
            }
            let count = db_res?;
            set_ingest_version(pool, "musicbrainz:recording", &latest).await?;
            cleanup_archive_if_needed(&archive_path, keep_archives).await;
            count
        };
        progress.finish_stage(recording_len, recording_count);
        info!(
            count = recording_count,
            "Synced standalone MusicBrainz recordings"
        );
    }

    // Stage 4: releases & tracklists (links only on full sync; tracks already written by recording stage)
    if stage_already_synced(pool, "musicbrainz:release", &latest, force, limit).await? {
        info!(version = %latest, "MusicBrainz releases already synced for this version; skipping");
        progress.skip_stage(release_len);
    } else {
        let (tx, rx) = mpsc::channel(BATCH_SIZE * 2);
        let release_tracks_only = limit.is_none();
        let release_tracks_count = if limit.is_some() {
            progress.start_stage();
            let (stream_res, db_res) = tokio::join!(
                stream_remote_tar_xz_lines(
                    &client,
                    &release_url,
                    "mbdump/release",
                    tx,
                    limit,
                    Some(Arc::clone(&progress)),
                ),
                ingest_mb_releases_from_rx(
                    pool,
                    rx,
                    release_tracks_only,
                    Some(&progress),
                    None,
                    None,
                )
            );
            stream_res?;
            db_res?
        } else {
            let archive_path = version_cache_dir.join("release.tar.xz");
            download_file_with_resume(&client, &release_url, &archive_path, release_len).await?;
            progress.start_stage();
            let (stream_res, db_res) = tokio::join!(
                stream_local_tar_xz_lines(
                    archive_path.clone(),
                    "mbdump/release",
                    tx,
                    None,
                    Some(Arc::clone(&progress)),
                ),
                ingest_mb_releases_from_rx(
                    pool,
                    rx,
                    release_tracks_only,
                    Some(&progress),
                    None,
                    None,
                )
            );
            if let Some(seq) = stream_res? {
                detected_replication_seq = detected_replication_seq.or(Some(seq));
            }
            let count = db_res?;
            set_ingest_version(pool, "musicbrainz:release", &latest).await?;
            cleanup_archive_if_needed(&archive_path, keep_archives).await;
            count
        };
        progress.finish_stage(release_len, release_tracks_count);
        info!(
            tracks = release_tracks_count,
            "Synced MusicBrainz releases & tracklists"
        );
    }

    info!(
        phase = "pgsql",
        pgsql_pct = "100.0%",
        elapsed = %format_eta(progress.started_at.elapsed().as_secs_f64()),
        "PostgreSQL ingestion completed"
    );

    if limit.is_none() {
        set_ingest_version(pool, "musicbrainz", &latest).await?;
        if let Some(seq) = detected_replication_seq {
            set_ingest_version(pool, MB_REPLICATION_SEQ_KEY, &seq.to_string()).await?;
            info!(
                replication_seq = seq,
                "Saved MusicBrainz replication sequence"
            );
        }
        if !keep_archives {
            let _ = tokio::fs::remove_dir(&version_cache_dir).await;
        }
    } else {
        info!("Test limit active (SOUNDEX_INGEST_LIMIT); skipping ingest_state version update");
    }

    let indexed = rebuild_tantivy_index(pool, index_dir).await?;
    info!(indexed, ?index_dir, "Rebuilt Tantivy search index");

    if let Some(reload_url) = api_reload_url {
        notify_api_reload(&client, reload_url).await;
    }

    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = dotenvy::dotenv();
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    let cli = Cli::parse();
    let database_url = std::env::var("DATABASE_URL")
        .context("DATABASE_URL is not set (copy .env.example to .env or export DATABASE_URL)")?;
    let pool = soundex_db::connect_for_ingest(&database_url).await?;
    soundex_db::migrate(&pool).await?;

    match cli.command {
        Command::Sync {
            mb_base_url,
            mb_api_base_url,
            mb_token,
            index_dir,
            cache_dir,
            api_reload_url,
            force,
            keep_archives,
            limit,
        } => {
            run_sync(
                &pool,
                &mb_base_url,
                &mb_api_base_url,
                mb_token.as_deref(),
                &index_dir,
                &cache_dir,
                api_reload_url.as_deref(),
                force,
                keep_archives,
                limit,
            )
            .await?;
        }
        Command::SyncIncremental {
            mb_api_base_url,
            mb_token,
            index_dir,
            cache_dir,
            api_reload_url,
            start_seq,
            max_packets,
        } => {
            run_sync_incremental(
                &pool,
                &mb_api_base_url,
                &mb_token,
                &index_dir,
                &cache_dir,
                api_reload_url.as_deref(),
                start_seq,
                max_packets,
            )
            .await?;
        }
        Command::Musicbrainz { dump_dir, limit } => {
            let artist_path = resolve_dump_file(&dump_dir, "artist");
            let rg_path = resolve_dump_file(&dump_dir, "release-group");
            let release_path = resolve_dump_file(&dump_dir, "release");
            let recording_path = resolve_dump_file(&dump_dir, "recording");

            let file_len = |p: &Option<PathBuf>| -> u64 {
                p.as_ref()
                    .and_then(|path| std::fs::metadata(path).ok())
                    .map(|m| m.len())
                    .unwrap_or(0)
            };
            let artist_len = file_len(&artist_path);
            let rg_len = file_len(&rg_path);
            let release_len = file_len(&release_path);
            let recording_len = file_len(&recording_path);
            let stages = [&artist_path, &rg_path, &release_path, &recording_path]
                .into_iter()
                .filter(|p| p.is_some())
                .count();
            let progress = PgsqlProgress::new(
                artist_len + rg_len + release_len + recording_len,
                limit,
                stages,
                MbStats::default(),
            );

            if let Some(path) = artist_path {
                progress.start_stage();
                let (tx, rx) = mpsc::channel(BATCH_SIZE * 2);
                let (s, d) = tokio::join!(
                    stream_local_file_lines(&path, tx, limit, Some(&progress)),
                    ingest_mb_artists_from_rx(&pool, rx, Some(&progress), None)
                );
                s?;
                let count = d?;
                progress.finish_stage(artist_len, count);
                info!(count, ?path, "Ingested MusicBrainz artists");
            } else {
                warn!(?dump_dir, "No MusicBrainz artist dump found");
            }
            if let Some(path) = rg_path {
                progress.start_stage();
                let (tx, rx) = mpsc::channel(BATCH_SIZE * 2);
                let (s, d) = tokio::join!(
                    stream_local_file_lines(&path, tx, limit, Some(&progress)),
                    ingest_mb_release_groups_from_rx(&pool, rx, Some(&progress), None)
                );
                s?;
                let count = d?;
                progress.finish_stage(rg_len, count);
                info!(count, ?path, "Ingested MusicBrainz release-groups");
            } else {
                warn!(?dump_dir, "No MusicBrainz release-group dump found");
            }
            let has_release_dump = release_path.is_some();
            let has_recording_dump = recording_path.is_some();
            if let Some(path) = recording_path {
                progress.start_stage();
                let (tx, rx) = mpsc::channel(BATCH_SIZE * 2);
                let (s, d) = tokio::join!(
                    stream_local_file_lines(&path, tx, limit, Some(&progress)),
                    ingest_mb_recordings_from_rx(
                        &pool,
                        rx,
                        !has_release_dump || limit.is_some(),
                        Some(&progress),
                        None,
                    )
                );
                s?;
                let count = d?;
                progress.finish_stage(recording_len, count);
                info!(count, ?path, "Ingested MusicBrainz recordings");
            } else {
                warn!(?dump_dir, "No MusicBrainz recording dump found");
            }
            if let Some(path) = release_path {
                progress.start_stage();
                let (tx, rx) = mpsc::channel(BATCH_SIZE * 2);
                let (s, d) = tokio::join!(
                    stream_local_file_lines(&path, tx, limit, Some(&progress)),
                    ingest_mb_releases_from_rx(
                        &pool,
                        rx,
                        has_recording_dump && limit.is_none(),
                        Some(&progress),
                        None,
                        None,
                    )
                );
                s?;
                let count = d?;
                progress.finish_stage(release_len, count);
                info!(tracks = count, ?path, "Ingested MusicBrainz releases");
            } else {
                warn!(?dump_dir, "No MusicBrainz release dump found");
            }
            info!(
                phase = "pgsql",
                pgsql_pct = "100.0%",
                elapsed = %format_eta(progress.started_at.elapsed().as_secs_f64()),
                "PostgreSQL ingestion completed"
            );
        }
        Command::Listenbrainz { dump_path, target } => {
            let updated = ingest_listenbrainz(&pool, &dump_path, target).await?;
            info!(updated, "Updated ListenBrainz popularity scores");
        }
        Command::Acoustid { dump_path, limit } => {
            let inserted = ingest_acoustid(&pool, &dump_path, limit).await?;
            info!(
                inserted,
                ?dump_path,
                "Ingested AcoustID Chromaprint fingerprints"
            );
        }
        Command::Discogs {
            artists_xml,
            releases_xml,
            limit,
        } => {
            if let Some(path) = artists_xml {
                let count = discogs::ingest_discogs_artists(&pool, &path, limit).await?;
                info!(count, ?path, "Ingested Discogs artists");
            }
            if let Some(path) = releases_xml {
                let count = discogs::ingest_discogs_releases(&pool, &path, limit).await?;
                info!(count, ?path, "Ingested Discogs releases & tracks");
            }
        }
        Command::RebuildIndex {
            index_dir,
            api_reload_url,
        } => {
            let indexed = rebuild_tantivy_index(&pool, &index_dir).await?;
            info!(indexed, ?index_dir, "Rebuilt Tantivy search index");
            if let Some(reload_url) = api_reload_url {
                let client = reqwest::Client::new();
                notify_api_reload(&client, &reload_url).await;
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn latest_stat_value_picks_newest_iso_date() {
        let mut data = HashMap::new();
        data.insert("2025-12-01".to_string(), 100);
        data.insert("2026-12-30".to_string(), 3_086_183);
        data.insert("2026-06-15".to_string(), 2_500_000);
        let dataset = MbStatDataset { data };
        assert_eq!(latest_stat_value(&dataset), Some(3_086_183));
    }

    #[test]
    fn latest_stat_value_returns_none_for_empty_dataset() {
        let dataset = MbStatDataset {
            data: HashMap::new(),
        };
        assert_eq!(latest_stat_value(&dataset), None);
    }

    #[test]
    fn stage_eta_fields_use_mb_stats_and_rate() {
        let stats = MbStats {
            artists: Some(1_000),
            release_groups: Some(2_000),
            recordings: Some(4_000),
            releases: Some(500),
        };
        let progress = PgsqlProgress::new(0, None, 4, stats);
        progress.stage_started_ms.store(1_000, Ordering::Relaxed);

        let (pct, eta, total, rate) = progress.stage_eta_fields("artists", 250, 11_000);
        assert_eq!(pct.as_deref(), Some("25.0%"));
        assert_eq!(eta.as_deref(), Some("30s"));
        assert_eq!(total, Some(1_000));
        assert_eq!(rate.as_deref(), Some("25/s"));
    }

    #[test]
    fn stage_eta_fields_prefer_limit_over_mb_stats() {
        let stats = MbStats {
            artists: Some(3_000_000),
            ..Default::default()
        };
        let progress = PgsqlProgress::new(0, Some(200), 4, stats);
        let (pct, eta, total, rate) = progress.stage_eta_fields("artists", 100, 5_000);
        assert_eq!(pct.as_deref(), Some("50.0%"));
        assert_eq!(eta.as_deref(), Some("5s"));
        assert_eq!(total, Some(200));
        assert_eq!(rate.as_deref(), Some("20/s"));
    }

    #[test]
    fn stage_eta_fields_graceful_without_stats() {
        let progress = PgsqlProgress::new(1_000, None, 4, MbStats::default());
        let (pct, eta, total, rate) = progress.stage_eta_fields("artists", 50, 10_000);
        assert_eq!(pct, None);
        assert_eq!(eta, None);
        assert_eq!(total, None);
        assert_eq!(rate.as_deref(), Some("5/s"));
    }

    #[test]
    fn format_count_adds_space_separators() {
        assert_eq!(format_count(0), "0");
        assert_eq!(format_count(999), "999");
        assert_eq!(format_count(4_018), "4 018");
        assert_eq!(format_count(3_086_183), "3 086 183");
    }

    #[test]
    fn format_progress_line_with_and_without_stage_total() {
        assert_eq!(
            format_progress_line(
                "artists",
                771_545,
                Some(3_086_183),
                Some("25.0%"),
                Some("3m12s"),
                Some("4 018/s"),
                Some(("1.4%", "1h42m08s")),
                192.0,
            ),
            "[artists] 25.0% (771 545 / 3 086 183) · 4 018/s · ETA 3m12s | global 1.4% · ETA 1h42m08s"
        );
        assert_eq!(
            format_progress_line(
                "artists",
                771_545,
                None,
                None,
                None,
                Some("4 018/s"),
                Some(("1.4%", "1h42m08s")),
                192.0,
            ),
            "[artists] 771 545 items · 4 018/s | global 1.4% · ETA 1h42m08s"
        );
        assert_eq!(
            format_progress_line("artists", 500, None, None, None, Some("50/s"), None, 10.0,),
            "[artists] 500 items · 50/s | elapsed 10s"
        );
    }

    #[test]
    fn parse_replication_packet_number_handles_api_and_file_formats() {
        assert_eq!(
            parse_replication_packet_number("replication-191624.tar.bz2"),
            Some(191624)
        );
        assert_eq!(parse_replication_packet_number("191622\n"), Some(191622));
        assert_eq!(
            parse_replication_packet_number("replication-191622.tar.xz"),
            Some(191622)
        );
        assert_eq!(parse_replication_packet_number("not-a-packet"), None);
    }

    #[test]
    fn derive_index_docs_url_replaces_reload_suffix() {
        assert_eq!(
            derive_index_docs_url("http://api:8080/internal/reload-index"),
            "http://api:8080/internal/index-docs"
        );
        assert_eq!(
            derive_index_docs_url("http://api:8080/internal/reload-index/"),
            "http://api:8080/internal/index-docs"
        );
        assert_eq!(
            derive_index_docs_url("http://api:8080"),
            "http://api:8080/internal/index-docs"
        );
    }
}

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Origin {
    Musicbrainz,
    Discogs,
    Acoustid,
    Community,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum EntityStatus {
    Verified,
    Pending,
    Disputed,
    Rejected,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum RefKind {
    CanonicalId,
    AudioStream,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum RefHealth {
    Active,
    Degraded,
    Dead,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum TrustTier {
    New = 0,
    Standard = 1,
    Trusted = 2,
    Maintainer = 3,
}

impl TrustTier {
    pub fn weight(self) -> f32 {
        match self {
            TrustTier::New => 0.5,
            TrustTier::Standard => 1.0,
            TrustTier::Trusted => 2.0,
            TrustTier::Maintainer => 100.0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Artist {
    pub id: Uuid,
    pub name: String,
    pub sort_name: Option<String>,
    pub country: Option<String>,
    pub tags: Vec<String>,
    pub image_url: Option<String>,
    pub origin: Origin,
    pub status: EntityStatus,
    pub popularity_score: f64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Release {
    pub id: Uuid,
    pub title: String,
    pub release_type: Option<String>,
    pub release_date: Option<String>,
    pub label: Option<String>,
    pub catalog_number: Option<String>,
    pub cover_url: Option<String>,
    pub origin: Origin,
    pub status: EntityStatus,
    pub popularity_score: f64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Track {
    pub id: Uuid,
    pub title: String,
    pub duration_ms: Option<i32>,
    pub isrc: Option<String>,
    pub tags: Vec<String>,
    pub origin: Origin,
    pub status: EntityStatus,
    pub popularity_score: f64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ExternalRef {
    pub id: Uuid,
    pub platform: String,
    pub external_id: String,
    pub url: Option<String>,
    pub ref_kind: RefKind,
    pub health_status: RefHealth,
    pub origin: Origin,
    pub status: EntityStatus,
    pub last_verified_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct AudioFeatures {
    pub track_id: Uuid,
    pub bpm: Option<f32>,
    pub musical_key: Option<String>,
    pub scale: Option<String>,
    pub lufs: Option<f32>,
    pub dynamic_range: Option<f32>,
    pub sample_count: i32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum SubmissionKind {
    ExternalRef,
    AudioFingerprint,
    AudioFeatures,
    TrackCreate,
    DeadLinkReport,
    EntityEdit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum SubmissionStatus {
    Pending,
    Accepted,
    Disputed,
    Rejected,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum VoteChoice {
    Approve,
    Reject,
}

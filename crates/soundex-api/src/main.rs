use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use soundex_db::catalog::{
    ArtistDetails, LookupMatch, ReleaseDetails, TrackDetails, get_artist_details,
    get_release_details, get_track_details, lookup_ids,
};
use soundex_search::{SearchEngine, SearchHit};
use tower_http::cors::CorsLayer;
use tower_http::services::{ServeDir, ServeFile};
use tower_http::trace::TraceLayer;
use tracing::info;
use tracing_subscriber::EnvFilter;
use utoipa::{IntoParams, OpenApi, ToSchema};
use utoipa_scalar::{Scalar, Servable};
use uuid::Uuid;

const MAX_LOOKUP_KEYS: usize = 100;

#[derive(Clone)]
struct AppState {
    db: Option<soundex_db::PgPool>,
    search: Arc<SearchEngine>,
}

#[derive(OpenApi)]
#[openapi(
    info(
        title = "Soundex API",
        version = "0.1.0",
        description = "Open music metadata graph, external references, and audio fingerprints"
    ),
    paths(
        health,
        search_catalog,
        get_artist,
        get_album,
        get_track,
        lookup_external_ids,
        register_anonymous_client,
        create_submission
    )
)]
struct ApiDoc;

#[derive(Debug, Serialize, ToSchema)]
struct HealthResponse {
    status: &'static str,
    database: &'static str,
}

#[derive(Debug, Serialize, ToSchema)]
struct ErrorResponse {
    error: String,
}

#[derive(Debug, Deserialize, IntoParams)]
struct SearchParams {
    q: String,
    #[serde(rename = "type")]
    #[param(default = "all")]
    entity_type: Option<String>,
    #[param(default = 20)]
    limit: Option<usize>,
}

#[derive(Debug, Serialize, ToSchema)]
struct SearchResponse {
    query: String,
    hits: Vec<SearchHit>,
}

#[derive(Debug, Deserialize, ToSchema)]
struct LookupIdsRequest {
    /// Up to 100 keys: `isrc:<code>`, `<platform>:<id>` (e.g. `spotify:4uLU...`, `musicbrainz:<uuid>`), or raw streaming URLs.
    keys: Vec<String>,
}

#[derive(Debug, Serialize, ToSchema)]
struct LookupIdsResponse {
    matches: Vec<LookupMatch>,
}

#[derive(Debug, Serialize, ToSchema)]
struct StubResponse {
    message: &'static str,
}

#[derive(Debug, Serialize, ToSchema)]
struct ReloadIndexResponse {
    reloaded: bool,
}

fn api_err(status: StatusCode, msg: impl Into<String>) -> (StatusCode, Json<ErrorResponse>) {
    (status, Json(ErrorResponse { error: msg.into() }))
}

fn require_db(state: &AppState) -> Result<&soundex_db::PgPool, (StatusCode, Json<ErrorResponse>)> {
    state
        .db
        .as_ref()
        .ok_or_else(|| api_err(StatusCode::SERVICE_UNAVAILABLE, "Database not configured"))
}

#[utoipa::path(
    get,
    path = "/health",
    responses((status = 200, description = "Service health", body = HealthResponse))
)]
async fn health(State(state): State<AppState>) -> Json<HealthResponse> {
    let database = match &state.db {
        Some(pool) if soundex_db::ping(pool).await => "ok",
        Some(_) => "degraded",
        None => "unconfigured",
    };
    Json(HealthResponse {
        status: "ok",
        database,
    })
}

#[utoipa::path(
    get,
    path = "/v1/search",
    params(SearchParams),
    responses(
        (status = 200, description = "Full-text search results", body = SearchResponse),
        (status = 400, description = "Invalid query", body = ErrorResponse)
    )
)]
async fn search_catalog(
    State(state): State<AppState>,
    Query(params): Query<SearchParams>,
) -> Result<Json<SearchResponse>, (StatusCode, Json<ErrorResponse>)> {
    if params.q.trim().is_empty() {
        return Err(api_err(StatusCode::BAD_REQUEST, "Query parameter 'q' cannot be empty"));
    }
    let limit = params.limit.unwrap_or(20).clamp(1, 50);
    let hits = state
        .search
        .search(&params.q, params.entity_type.as_deref(), limit)
        .map_err(|e| api_err(StatusCode::BAD_REQUEST, e.to_string()))?;
    Ok(Json(SearchResponse {
        query: params.q,
        hits,
    }))
}

#[utoipa::path(
    get,
    path = "/v1/artists/{id}",
    params(("id" = Uuid, Path, description = "Soundex artist ID (or MusicBrainz artist MBID)")),
    responses(
        (status = 200, description = "Artist details", body = ArtistDetails),
        (status = 404, description = "Artist not found", body = ErrorResponse)
    )
)]
async fn get_artist(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> Result<Json<ArtistDetails>, (StatusCode, Json<ErrorResponse>)> {
    let pool = require_db(&state)?;
    let details = get_artist_details(pool, id)
        .await
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    details
        .map(Json)
        .ok_or_else(|| api_err(StatusCode::NOT_FOUND, "Artist not found"))
}

#[utoipa::path(
    get,
    path = "/v1/albums/{id}",
    params(("id" = Uuid, Path, description = "Soundex release/album ID (or MusicBrainz release-group MBID)")),
    responses(
        (status = 200, description = "Album/release details", body = ReleaseDetails),
        (status = 404, description = "Album not found", body = ErrorResponse)
    )
)]
async fn get_album(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> Result<Json<ReleaseDetails>, (StatusCode, Json<ErrorResponse>)> {
    let pool = require_db(&state)?;
    let details = get_release_details(pool, id)
        .await
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    details
        .map(Json)
        .ok_or_else(|| api_err(StatusCode::NOT_FOUND, "Album not found"))
}

#[utoipa::path(
    get,
    path = "/v1/tracks/{id}",
    params(("id" = Uuid, Path, description = "Soundex track ID (or MusicBrainz recording MBID)")),
    responses(
        (status = 200, description = "Track details", body = TrackDetails),
        (status = 404, description = "Track not found", body = ErrorResponse)
    )
)]
async fn get_track(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> Result<Json<TrackDetails>, (StatusCode, Json<ErrorResponse>)> {
    let pool = require_db(&state)?;
    let details = get_track_details(pool, id)
        .await
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    details
        .map(Json)
        .ok_or_else(|| api_err(StatusCode::NOT_FOUND, "Track not found"))
}

#[utoipa::path(
    post,
    path = "/v1/lookup/ids",
    request_body = LookupIdsRequest,
    responses(
        (status = 200, description = "Resolved catalog entities", body = LookupIdsResponse),
        (status = 400, description = "Too many keys", body = ErrorResponse)
    )
)]
async fn lookup_external_ids(
    State(state): State<AppState>,
    Json(body): Json<LookupIdsRequest>,
) -> Result<Json<LookupIdsResponse>, (StatusCode, Json<ErrorResponse>)> {
    if body.keys.len() > MAX_LOOKUP_KEYS {
        return Err(api_err(
            StatusCode::BAD_REQUEST,
            format!("Maximum {MAX_LOOKUP_KEYS} keys per request"),
        ));
    }
    let pool = require_db(&state)?;
    let matches = lookup_ids(pool, &body.keys)
        .await
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok(Json(LookupIdsResponse { matches }))
}

#[utoipa::path(
    post,
    path = "/v1/clients/register-anonymous",
    responses((status = 501, description = "Implemented in Milestone 2", body = StubResponse))
)]
async fn register_anonymous_client() -> (StatusCode, Json<StubResponse>) {
    (
        StatusCode::NOT_IMPLEMENTED,
        Json(StubResponse {
            message: "Anonymous client registration will be implemented in Milestone 2",
        }),
    )
}

#[utoipa::path(
    post,
    path = "/v1/submissions",
    responses((status = 501, description = "Implemented in Milestone 2", body = StubResponse))
)]
async fn create_submission() -> (StatusCode, Json<StubResponse>) {
    (
        StatusCode::NOT_IMPLEMENTED,
        Json(StubResponse {
            message: "Community submissions will be implemented in Milestone 2",
        }),
    )
}

async fn reload_index(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<ReloadIndexResponse>, (StatusCode, Json<ErrorResponse>)> {
    if let Ok(expected) = std::env::var("SOUNDEX_INTERNAL_TOKEN")
        && !expected.is_empty()
    {
        let provided = headers
            .get("x-internal-token")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if provided != expected {
            return Err(api_err(StatusCode::UNAUTHORIZED, "Invalid internal token"));
        }
    }
    state
        .search
        .reload()
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    info!("Reloaded Tantivy search index");
    Ok(Json(ReloadIndexResponse { reloaded: true }))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = dotenvy::dotenv();
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    let host = std::env::var("SOUNDEX_HOST").unwrap_or_else(|_| "0.0.0.0".to_string());
    let port: u16 = std::env::var("SOUNDEX_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8080);
    let index_dir =
        std::env::var("SOUNDEX_INDEX_DIR").unwrap_or_else(|_| "./data/tantivy".to_string());
    let web_dist = PathBuf::from(
        std::env::var("SOUNDEX_WEB_DIST").unwrap_or_else(|_| "./web/dist".to_string()),
    );

    let db = match std::env::var("DATABASE_URL") {
        Ok(url) if !url.trim().is_empty() => {
            let pool = soundex_db::connect(&url).await?;
            soundex_db::migrate(&pool).await?;
            info!("Connected to PostgreSQL and applied migrations");
            Some(pool)
        }
        _ => {
            tracing::warn!("DATABASE_URL not set; running without PostgreSQL connection");
            None
        }
    };

    let search = Arc::new(SearchEngine::open_or_create(&index_dir)?);
    let state = AppState { db, search };

    let mut app = Router::new()
        .route("/health", get(health))
        .route("/v1/search", get(search_catalog))
        .route("/v1/artists/{id}", get(get_artist))
        .route("/v1/albums/{id}", get(get_album))
        .route("/v1/releases/{id}", get(get_album))
        .route("/v1/tracks/{id}", get(get_track))
        .route("/v1/lookup/ids", post(lookup_external_ids))
        .route("/v1/clients/register-anonymous", post(register_anonymous_client))
        .route("/v1/submissions", post(create_submission))
        .route("/internal/reload-index", post(reload_index))
        .merge(Scalar::with_url("/docs", ApiDoc::openapi()))
        .layer(CorsLayer::permissive())
        .layer(TraceLayer::new_for_http())
        .with_state(state);

    if web_dist.exists() {
        let index_html = web_dist.join("index.html");
        let spa = ServeDir::new(&web_dist).not_found_service(ServeFile::new(index_html));
        app = app.fallback_service(spa);
        info!(?web_dist, "Serving static Web UI");
    }

    let addr: SocketAddr = format!("{host}:{port}").parse()?;
    info!(%addr, "Soundex API listening");
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;
    Ok(())
}

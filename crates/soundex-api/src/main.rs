use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use soundex_search::{SearchEngine, SearchHit};
use tower_http::cors::CorsLayer;
use tower_http::services::{ServeDir, ServeFile};
use tower_http::trace::TraceLayer;
use tracing::info;
use tracing_subscriber::EnvFilter;
use utoipa::{IntoParams, OpenApi, ToSchema};
use utoipa_scalar::{Scalar, Servable};
use uuid::Uuid;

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
    paths(health, search_catalog, get_track, register_anonymous_client, create_submission)
)]
struct ApiDoc;

#[derive(Debug, Serialize, ToSchema)]
struct HealthResponse {
    status: &'static str,
    database: &'static str,
}

#[derive(Debug, Deserialize, IntoParams)]
struct SearchParams {
    q: String,
    #[param(default = 20)]
    limit: Option<usize>,
}

#[derive(Debug, Serialize, ToSchema)]
struct SearchResponse {
    query: String,
    hits: Vec<SearchHit>,
}

#[derive(Debug, Serialize, ToSchema)]
struct StubResponse {
    message: &'static str,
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
    responses((status = 200, description = "Full-text search results", body = SearchResponse))
)]
async fn search_catalog(
    State(state): State<AppState>,
    Query(params): Query<SearchParams>,
) -> Result<Json<SearchResponse>, (StatusCode, String)> {
    let limit = params.limit.unwrap_or(20).clamp(1, 50);
    let hits = state
        .search
        .search(&params.q, limit)
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    Ok(Json(SearchResponse {
        query: params.q,
        hits,
    }))
}

#[utoipa::path(
    get,
    path = "/v1/tracks/{id}",
    params(("id" = Uuid, Path, description = "Soundex track ID")),
    responses((status = 501, description = "Implemented in Milestone 1", body = StubResponse))
)]
async fn get_track(Path(_id): Path<Uuid>) -> (StatusCode, Json<StubResponse>) {
    (
        StatusCode::NOT_IMPLEMENTED,
        Json(StubResponse {
            message: "Track lookup will be implemented in Milestone 1",
        }),
    )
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
    let index_dir = std::env::var("SOUNDEX_INDEX_DIR").unwrap_or_else(|_| "./data/tantivy".to_string());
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
        .route("/v1/tracks/{id}", get(get_track))
        .route("/v1/clients/register-anonymous", post(register_anonymous_client))
        .route("/v1/submissions", post(create_submission))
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

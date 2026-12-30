use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use axum::extract::{ConnectInfo, Path, Query, State};
use axum::http::header::{AUTHORIZATION, COOKIE, SET_COOKIE};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use soundex_core::consensus::ConsensusConfig;
use soundex_core::models::VoteChoice;
use soundex_db::auth::{
    AccountDto, ApiClientDto, AuthenticatedActor, authenticate_bearer, claim_anonymous_client,
    create_api_token, create_session, delete_session, get_account_by_session, list_api_tokens,
    register_anonymous_client, revoke_api_token, sha256_hex, upsert_oauth_account,
};
use soundex_db::catalog::{
    ArtistDetails, LookupMatch, ReleaseDetails, TrackDetails, get_artist_details,
    get_release_details, get_track_details, lookup_ids,
};
use soundex_db::fingerprints::{FingerprintMatch, lookup_fingerprint};
use soundex_db::submissions::{
    CreateSubmissionInput, SubmissionDto, SubmissionError, SubmissionOutcome, list_submissions,
    submit_proposal, vote_on_submission,
};
use soundex_search::{SearchEngine, SearchHit};
use tower_http::cors::CorsLayer;
use tower_http::services::{ServeDir, ServeFile};
use tower_http::trace::TraceLayer;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;
use utoipa::{IntoParams, OpenApi, ToSchema};
use utoipa_scalar::{Scalar, Servable};
use uuid::Uuid;

const MAX_LOOKUP_KEYS: usize = 100;

#[derive(Clone)]
struct AppState {
    db: Option<soundex_db::PgPool>,
    search: Arc<SearchEngine>,
    consensus: ConsensusConfig,
    github_client_id: Option<String>,
    github_client_secret: Option<String>,
    dev_auth_enabled: bool,
    http: reqwest::Client,
}

#[derive(OpenApi)]
#[openapi(
    info(
        title = "Soundex API",
        version = "0.1.0",
        description = "Open music metadata graph, external references, community consensus & audio fingerprints"
    ),
    paths(
        health,
        search_catalog,
        get_artist,
        get_album,
        get_track,
        lookup_external_ids,
        lookup_audio_fingerprint,
        register_anon,
        claim_anon,
        auth_config,
        auth_me,
        dev_login,
        list_tokens,
        create_token,
        revoke_token,
        get_submissions,
        create_submission,
        vote_submission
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
    keys: Vec<String>,
}

#[derive(Debug, Serialize, ToSchema)]
struct LookupIdsResponse {
    matches: Vec<LookupMatch>,
}

#[derive(Debug, Deserialize, ToSchema)]
struct LookupFingerprintRequest {
    fingerprint: Vec<i32>,
    duration_sec: i32,
    limit: Option<i64>,
}

#[derive(Debug, Serialize, ToSchema)]
struct LookupFingerprintResponse {
    matches: Vec<FingerprintMatch>,
}

#[derive(Debug, Serialize, ToSchema)]
struct RegisterAnonymousResponse {
    client_id: Uuid,
    token: String,
    claim_code: String,
}

#[derive(Debug, Deserialize, ToSchema)]
struct ClaimRequest {
    claim_code: String,
}

#[derive(Debug, Serialize, ToSchema)]
struct ClaimResponse {
    claimed: bool,
}

#[derive(Debug, Serialize, ToSchema)]
struct AuthConfigResponse {
    github_enabled: bool,
    dev_auth_enabled: bool,
}

#[derive(Debug, Deserialize, ToSchema)]
struct DevLoginRequest {
    username: String,
}

#[derive(Debug, Serialize, ToSchema)]
struct AuthMeResponse {
    account: AccountDto,
}

#[derive(Debug, Deserialize, ToSchema)]
struct CreateTokenRequest {
    label: Option<String>,
}

#[derive(Debug, Serialize, ToSchema)]
struct CreateTokenResponse {
    client: ApiClientDto,
    token: String,
}

#[derive(Debug, Serialize, ToSchema)]
struct TokensListResponse {
    tokens: Vec<ApiClientDto>,
}

#[derive(Debug, Deserialize, IntoParams)]
struct SubmissionsParams {
    status: Option<String>,
    #[param(default = 50)]
    limit: Option<i64>,
}

#[derive(Debug, Serialize, ToSchema)]
struct SubmissionsListResponse {
    submissions: Vec<SubmissionDto>,
}

#[derive(Debug, Deserialize, ToSchema)]
struct VoteRequest {
    choice: VoteChoice,
    reason: Option<String>,
}

#[derive(Debug, Serialize, ToSchema)]
struct ReloadIndexResponse {
    reloaded: bool,
}

#[derive(Debug, Deserialize, ToSchema)]
struct IndexDocsRequest {
    docs: Vec<SearchHit>,
}

#[derive(Debug, Serialize, ToSchema)]
struct IndexDocsResponse {
    indexed: usize,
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

fn extract_bearer(headers: &HeaderMap) -> Option<String> {
    if let Some(auth) = headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok())
        && let Some(token) = auth.strip_prefix("Bearer ")
    {
        let t = token.trim();
        if !t.is_empty() {
            return Some(t.to_string());
        }
    }
    extract_cookie(headers, "sdx_session")
}

fn extract_cookie(headers: &HeaderMap, name: &str) -> Option<String> {
    let raw = headers.get(COOKIE)?.to_str().ok()?;
    for part in raw.split(';') {
        let mut kv = part.trim().splitn(2, '=');
        if kv.next()?.trim() == name {
            let val = kv.next()?.trim();
            if !val.is_empty() {
                return Some(val.to_string());
            }
        }
    }
    None
}

async fn require_actor(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<AuthenticatedActor, (StatusCode, Json<ErrorResponse>)> {
    let pool = require_db(state)?;
    let token = extract_bearer(headers)
        .ok_or_else(|| api_err(StatusCode::UNAUTHORIZED, "Missing Bearer token or session"))?;
    authenticate_bearer(pool, &token)
        .await
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
        .ok_or_else(|| api_err(StatusCode::UNAUTHORIZED, "Invalid or revoked token"))
}

async fn require_account(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<(AuthenticatedActor, Uuid), (StatusCode, Json<ErrorResponse>)> {
    let actor = require_actor(state, headers).await?;
    let account_id = actor
        .account_id
        .ok_or_else(|| api_err(StatusCode::FORBIDDEN, "Authenticated account required"))?;
    Ok((actor, account_id))
}

fn network_hash_from_request(headers: &HeaderMap, addr: Option<SocketAddr>) -> String {
    let ip = headers
        .get("x-forwarded-for")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split(',').next())
        .map(|s| s.trim().to_string())
        .or_else(|| addr.map(|a| a.ip().to_string()))
        .unwrap_or_else(|| "unknown".to_string());
    sha256_hex(&ip)
}

fn index_search_docs(search: &SearchEngine, docs: &[soundex_db::ingest::IndexDocumentRow]) {
    if docs.is_empty() {
        return;
    }
    match search.writer(15_000_000) {
        Ok(mut writer) => {
            for doc in docs {
                let _ = search.index_hit(
                    &writer,
                    &SearchHit {
                        id: doc.id.to_string(),
                        entity_type: doc.entity_type.clone(),
                        title: doc.title.clone(),
                        artist: doc.artist.clone(),
                        album: doc.album.clone(),
                        isrc: doc.isrc.clone(),
                        popularity: doc.popularity,
                        score: 0.0,
                    },
                );
            }
            if let Err(err) = writer.commit() {
                warn!(error = %err, "Failed to commit incremental Tantivy update");
            } else {
                let _ = search.reload();
            }
        }
        Err(err) => warn!(error = %err, "Failed to open Tantivy writer for incremental update"),
    }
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
        return Err(api_err(
            StatusCode::BAD_REQUEST,
            "Query parameter 'q' cannot be empty",
        ));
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
    params(("id" = Uuid, Path, description = "Soundex artist ID")),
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
    get_artist_details(pool, id)
        .await
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
        .map(Json)
        .ok_or_else(|| api_err(StatusCode::NOT_FOUND, "Artist not found"))
}

#[utoipa::path(
    get,
    path = "/v1/albums/{id}",
    params(("id" = Uuid, Path, description = "Soundex release/album ID")),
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
    get_release_details(pool, id)
        .await
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
        .map(Json)
        .ok_or_else(|| api_err(StatusCode::NOT_FOUND, "Album not found"))
}

#[utoipa::path(
    get,
    path = "/v1/tracks/{id}",
    params(("id" = Uuid, Path, description = "Soundex track ID")),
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
    get_track_details(pool, id)
        .await
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
        .map(Json)
        .ok_or_else(|| api_err(StatusCode::NOT_FOUND, "Track not found"))
}

#[utoipa::path(
    post,
    path = "/v1/lookup/ids",
    request_body = LookupIdsRequest,
    responses((status = 200, description = "Resolved catalog entities", body = LookupIdsResponse))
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
    path = "/v1/lookup/fingerprint",
    request_body = LookupFingerprintRequest,
    responses(
        (status = 200, description = "Matching tracks by Chromaprint similarity", body = LookupFingerprintResponse),
        (status = 400, description = "Invalid fingerprint", body = ErrorResponse)
    )
)]
async fn lookup_audio_fingerprint(
    State(state): State<AppState>,
    Json(body): Json<LookupFingerprintRequest>,
) -> Result<Json<LookupFingerprintResponse>, (StatusCode, Json<ErrorResponse>)> {
    if body.fingerprint.len() < 8 || body.duration_sec <= 0 {
        return Err(api_err(
            StatusCode::BAD_REQUEST,
            "fingerprint (min 8 ints) and positive duration_sec are required",
        ));
    }
    let pool = require_db(&state)?;
    let matches = lookup_fingerprint(
        pool,
        &body.fingerprint,
        body.duration_sec,
        body.limit.unwrap_or(5),
    )
    .await
    .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok(Json(LookupFingerprintResponse { matches }))
}

#[utoipa::path(
    post,
    path = "/v1/clients/register-anonymous",
    responses((status = 200, description = "Zero-friction anonymous API client", body = RegisterAnonymousResponse))
)]
async fn register_anon(
    State(state): State<AppState>,
) -> Result<Json<RegisterAnonymousResponse>, (StatusCode, Json<ErrorResponse>)> {
    let pool = require_db(&state)?;
    let (client_id, token, claim_code) = register_anonymous_client(pool)
        .await
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok(Json(RegisterAnonymousResponse {
        client_id,
        token,
        claim_code,
    }))
}

#[utoipa::path(
    post,
    path = "/v1/clients/claim",
    request_body = ClaimRequest,
    responses((status = 200, description = "Claim anonymous client into authenticated account", body = ClaimResponse))
)]
async fn claim_anon(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<ClaimRequest>,
) -> Result<Json<ClaimResponse>, (StatusCode, Json<ErrorResponse>)> {
    let pool = require_db(&state)?;
    let (_, account_id) = require_account(&state, &headers).await?;
    let claimed = claim_anonymous_client(pool, account_id, &body.claim_code)
        .await
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    if !claimed {
        return Err(api_err(
            StatusCode::NOT_FOUND,
            "Claim code not found or already claimed",
        ));
    }
    Ok(Json(ClaimResponse { claimed: true }))
}

#[utoipa::path(
    get,
    path = "/v1/auth/config",
    responses((status = 200, description = "Available auth methods", body = AuthConfigResponse))
)]
async fn auth_config(State(state): State<AppState>) -> Json<AuthConfigResponse> {
    Json(AuthConfigResponse {
        github_enabled: state.github_client_id.is_some() && state.github_client_secret.is_some(),
        dev_auth_enabled: state.dev_auth_enabled,
    })
}

async fn github_login(
    State(state): State<AppState>,
) -> Result<Redirect, (StatusCode, Json<ErrorResponse>)> {
    let client_id = state
        .github_client_id
        .as_deref()
        .ok_or_else(|| api_err(StatusCode::NOT_IMPLEMENTED, "GitHub OAuth not configured"))?;
    let url =
        format!("https://github.com/login/oauth/authorize?client_id={client_id}&scope=read:user");
    Ok(Redirect::temporary(&url))
}

#[derive(Debug, Deserialize)]
struct GithubCallbackQuery {
    code: String,
}

#[derive(Debug, Deserialize)]
struct GithubTokenResp {
    access_token: String,
}

#[derive(Debug, Deserialize)]
struct GithubUserResp {
    id: i64,
    login: String,
}

async fn github_callback(
    State(state): State<AppState>,
    Query(q): Query<GithubCallbackQuery>,
) -> Result<Response, (StatusCode, Json<ErrorResponse>)> {
    let pool = require_db(&state)?;
    let client_id = state
        .github_client_id
        .as_deref()
        .ok_or_else(|| api_err(StatusCode::NOT_IMPLEMENTED, "GitHub OAuth not configured"))?;
    let client_secret = state
        .github_client_secret
        .as_deref()
        .ok_or_else(|| api_err(StatusCode::NOT_IMPLEMENTED, "GitHub OAuth not configured"))?;

    let token_resp: GithubTokenResp = state
        .http
        .post("https://github.com/login/oauth/access_token")
        .header("Accept", "application/json")
        .form(&[
            ("client_id", client_id),
            ("client_secret", client_secret),
            ("code", q.code.as_str()),
        ])
        .send()
        .await
        .map_err(|e| api_err(StatusCode::BAD_GATEWAY, e.to_string()))?
        .json()
        .await
        .map_err(|e| api_err(StatusCode::BAD_GATEWAY, e.to_string()))?;

    let gh_user: GithubUserResp = state
        .http
        .get("https://api.github.com/user")
        .header("User-Agent", "soundex-api/0.1.0")
        .bearer_auth(&token_resp.access_token)
        .send()
        .await
        .map_err(|e| api_err(StatusCode::BAD_GATEWAY, e.to_string()))?
        .json()
        .await
        .map_err(|e| api_err(StatusCode::BAD_GATEWAY, e.to_string()))?;

    let account = upsert_oauth_account(pool, "github", &gh_user.id.to_string(), &gh_user.login)
        .await
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let session = create_session(pool, account.id)
        .await
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    let cookie = format!("sdx_session={session}; Path=/; HttpOnly; SameSite=Lax; Max-Age=2592000");
    Ok(([(SET_COOKIE, cookie)], Redirect::temporary("/")).into_response())
}

#[utoipa::path(
    post,
    path = "/v1/auth/dev-login",
    request_body = DevLoginRequest,
    responses((status = 200, description = "Local dev login (SOUNDEX_DEV_AUTH=1)", body = AuthMeResponse))
)]
async fn dev_login(
    State(state): State<AppState>,
    Json(body): Json<DevLoginRequest>,
) -> Result<Response, (StatusCode, Json<ErrorResponse>)> {
    if !state.dev_auth_enabled {
        return Err(api_err(StatusCode::FORBIDDEN, "Dev auth is disabled"));
    }
    let username = body.username.trim();
    if username.is_empty() {
        return Err(api_err(StatusCode::BAD_REQUEST, "username cannot be empty"));
    }
    let pool = require_db(&state)?;
    let account = upsert_oauth_account(pool, "dev", username, username)
        .await
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let session = create_session(pool, account.id)
        .await
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let cookie = format!("sdx_session={session}; Path=/; HttpOnly; SameSite=Lax; Max-Age=2592000");
    Ok(([(SET_COOKIE, cookie)], Json(AuthMeResponse { account })).into_response())
}

#[utoipa::path(
    get,
    path = "/v1/auth/me",
    responses((status = 200, description = "Current authenticated account", body = AuthMeResponse))
)]
async fn auth_me(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<AuthMeResponse>, (StatusCode, Json<ErrorResponse>)> {
    let pool = require_db(&state)?;
    let token = extract_bearer(&headers)
        .ok_or_else(|| api_err(StatusCode::UNAUTHORIZED, "Not signed in"))?;
    let account = get_account_by_session(pool, &token)
        .await
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
        .ok_or_else(|| api_err(StatusCode::UNAUTHORIZED, "Session expired or invalid"))?;
    Ok(Json(AuthMeResponse { account }))
}

async fn auth_logout(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if let (Some(pool), Some(token)) = (&state.db, extract_cookie(&headers, "sdx_session")) {
        let _ = delete_session(pool, &token).await;
    }
    let cookie = "sdx_session=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0".to_string();
    ([(SET_COOKIE, cookie)], StatusCode::NO_CONTENT).into_response()
}

#[utoipa::path(
    get,
    path = "/v1/tokens",
    responses((status = 200, description = "List API tokens", body = TokensListResponse))
)]
async fn list_tokens(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<TokensListResponse>, (StatusCode, Json<ErrorResponse>)> {
    let pool = require_db(&state)?;
    let (_, account_id) = require_account(&state, &headers).await?;
    let tokens = list_api_tokens(pool, account_id)
        .await
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok(Json(TokensListResponse { tokens }))
}

#[utoipa::path(
    post,
    path = "/v1/tokens",
    request_body = CreateTokenRequest,
    responses((status = 200, description = "Create named API token", body = CreateTokenResponse))
)]
async fn create_token(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<CreateTokenRequest>,
) -> Result<Json<CreateTokenResponse>, (StatusCode, Json<ErrorResponse>)> {
    let pool = require_db(&state)?;
    let (_, account_id) = require_account(&state, &headers).await?;
    let (client, token) = create_api_token(pool, account_id, body.label.as_deref())
        .await
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok(Json(CreateTokenResponse { client, token }))
}

#[utoipa::path(
    delete,
    path = "/v1/tokens/{id}",
    params(("id" = Uuid, Path, description = "Token ID")),
    responses((status = 204, description = "Token revoked"))
)]
async fn revoke_token(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, (StatusCode, Json<ErrorResponse>)> {
    let pool = require_db(&state)?;
    let (_, account_id) = require_account(&state, &headers).await?;
    let revoked = revoke_api_token(pool, account_id, id)
        .await
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    if !revoked {
        return Err(api_err(StatusCode::NOT_FOUND, "Token not found"));
    }
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    get,
    path = "/v1/submissions",
    params(SubmissionsParams),
    responses((status = 200, description = "List submissions", body = SubmissionsListResponse))
)]
async fn get_submissions(
    State(state): State<AppState>,
    Query(params): Query<SubmissionsParams>,
) -> Result<Json<SubmissionsListResponse>, (StatusCode, Json<ErrorResponse>)> {
    let pool = require_db(&state)?;
    let limit = params.limit.unwrap_or(50).clamp(1, 100);
    let submissions = list_submissions(pool, params.status.as_deref(), limit)
        .await
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok(Json(SubmissionsListResponse { submissions }))
}

#[utoipa::path(
    post,
    path = "/v1/submissions",
    request_body = CreateSubmissionInput,
    responses((status = 200, description = "Create or endorse submission", body = SubmissionOutcome))
)]
async fn create_submission(
    State(state): State<AppState>,
    headers: HeaderMap,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    Json(body): Json<CreateSubmissionInput>,
) -> Result<Json<SubmissionOutcome>, (StatusCode, Json<ErrorResponse>)> {
    let pool = require_db(&state)?;
    let mut actor = require_actor(&state, &headers).await?;
    // If signed in via web session cookie without an explicit client_id, auto-create/use a web client isn't needed if they pass a token,
    // or we reject only if no client_id exists — wait: let's allow web session users to submit seamlessly by provisioning a personal client if needed!
    if actor.client_id.is_none()
        && let Some(account_id) = actor.account_id
    {
        let (client, _) = create_api_token(pool, account_id, Some("Web UI"))
            .await
            .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        actor.client_id = Some(client.id);
    }
    let network_hash = network_hash_from_request(&headers, Some(addr));
    let outcome = submit_proposal(pool, &actor, &network_hash, body, &state.consensus)
        .await
        .map_err(|e| match e {
            SubmissionError::Invalid(m) => api_err(StatusCode::BAD_REQUEST, m),
            SubmissionError::NotFound => api_err(StatusCode::NOT_FOUND, "Not found"),
            SubmissionError::Db(err) => api_err(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
        })?;
    index_search_docs(&state.search, &outcome.search_docs);
    Ok(Json(outcome))
}

#[utoipa::path(
    post,
    path = "/v1/submissions/{id}/vote",
    params(("id" = Uuid, Path, description = "Submission ID")),
    request_body = VoteRequest,
    responses((status = 200, description = "Vote recorded", body = SubmissionOutcome))
)]
async fn vote_submission(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    Json(body): Json<VoteRequest>,
) -> Result<Json<SubmissionOutcome>, (StatusCode, Json<ErrorResponse>)> {
    let pool = require_db(&state)?;
    let (_, account_id) = require_account(&state, &headers).await?;
    let outcome = vote_on_submission(
        pool,
        id,
        account_id,
        body.choice,
        body.reason,
        &state.consensus,
    )
    .await
    .map_err(|e| match e {
        SubmissionError::Invalid(m) => api_err(StatusCode::BAD_REQUEST, m),
        SubmissionError::NotFound => api_err(StatusCode::NOT_FOUND, "Submission not found"),
        SubmissionError::Db(err) => api_err(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
    })?;
    index_search_docs(&state.search, &outcome.search_docs);
    Ok(Json(outcome))
}

fn check_internal_token(headers: &HeaderMap) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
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
    Ok(())
}

async fn reload_index(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<ReloadIndexResponse>, (StatusCode, Json<ErrorResponse>)> {
    check_internal_token(&headers)?;
    state
        .search
        .reload()
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    info!("Reloaded Tantivy search index");
    Ok(Json(ReloadIndexResponse { reloaded: true }))
}

async fn index_docs(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<IndexDocsRequest>,
) -> Result<Json<IndexDocsResponse>, (StatusCode, Json<ErrorResponse>)> {
    check_internal_token(&headers)?;
    let count = body.docs.len();
    if count == 0 {
        return Ok(Json(IndexDocsResponse { indexed: 0 }));
    }
    let mut writer = state
        .search
        .writer(50_000_000)
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    for doc in &body.docs {
        state
            .search
            .index_hit(&writer, doc)
            .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    }
    writer
        .commit()
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    state
        .search
        .reload()
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    info!(indexed = count, "Indexed incremental Tantivy documents");
    Ok(Json(IndexDocsResponse { indexed: count }))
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
        std::env::var("SOUNDEX_WEB_DIST").unwrap_or_else(|_| "./apps/web/dist".to_string()),
    );

    let db = match std::env::var("DATABASE_URL") {
        Ok(url) if !url.trim().is_empty() => {
            let pool = soundex_db::connect(&url).await?;
            soundex_db::migrate(&pool).await?;
            info!("Connected to PostgreSQL and applied migrations");
            Some(pool)
        }
        _ => {
            warn!("DATABASE_URL not set; running without PostgreSQL connection");
            None
        }
    };

    let search = Arc::new(SearchEngine::open_or_create(&index_dir)?);
    let state = AppState {
        db,
        search,
        consensus: ConsensusConfig::default(),
        github_client_id: std::env::var("GITHUB_CLIENT_ID")
            .ok()
            .filter(|s| !s.is_empty()),
        github_client_secret: std::env::var("GITHUB_CLIENT_SECRET")
            .ok()
            .filter(|s| !s.is_empty()),
        dev_auth_enabled: std::env::var("SOUNDEX_DEV_AUTH").as_deref() == Ok("1"),
        http: reqwest::Client::new(),
    };

    let mut app = Router::new()
        .route("/health", get(health))
        .route("/v1/search", get(search_catalog))
        .route("/v1/artists/{id}", get(get_artist))
        .route("/v1/albums/{id}", get(get_album))
        .route("/v1/releases/{id}", get(get_album))
        .route("/v1/tracks/{id}", get(get_track))
        .route("/v1/lookup/ids", post(lookup_external_ids))
        .route("/v1/lookup/fingerprint", post(lookup_audio_fingerprint))
        .route("/v1/clients/register-anonymous", post(register_anon))
        .route("/v1/clients/claim", post(claim_anon))
        .route("/v1/auth/config", get(auth_config))
        .route("/v1/auth/github", get(github_login))
        .route("/v1/auth/github/callback", get(github_callback))
        .route("/v1/auth/dev-login", post(dev_login))
        .route("/v1/auth/me", get(auth_me))
        .route("/v1/auth/logout", post(auth_logout))
        .route("/v1/tokens", get(list_tokens).post(create_token))
        .route("/v1/tokens/{id}", delete(revoke_token))
        .route(
            "/v1/submissions",
            get(get_submissions).post(create_submission),
        )
        .route("/v1/submissions/{id}/vote", post(vote_submission))
        .route("/internal/reload-index", post(reload_index))
        .route("/internal/index-docs", post(index_docs))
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
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .await?;
    Ok(())
}

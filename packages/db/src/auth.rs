use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use soundex_core::models::TrustTier;
use sqlx::{FromRow, PgPool};
use utoipa::ToSchema;
use uuid::Uuid;

pub fn sha256_hex(input: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(input.as_bytes());
    hex::encode(hasher.finalize())
}

pub fn tier_from_i16(val: i16) -> TrustTier {
    match val {
        1 => TrustTier::Standard,
        2 => TrustTier::Trusted,
        3 => TrustTier::Maintainer,
        _ => TrustTier::New,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, FromRow)]
pub struct AccountDto {
    pub id: Uuid,
    pub provider: String,
    pub username: String,
    pub trust_tier: i16,
    pub accepted_count: i32,
    pub rejected_count: i32,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, FromRow)]
pub struct ApiClientDto {
    pub id: Uuid,
    pub label: Option<String>,
    pub is_anonymous: bool,
    pub revoked_at: Option<DateTime<Utc>>,
    pub last_seen_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct AuthenticatedActor {
    pub client_id: Option<Uuid>,
    pub account_id: Option<Uuid>,
    pub trust_tier: TrustTier,
    pub is_anonymous: bool,
    pub username: Option<String>,
}

pub async fn register_anonymous_client(
    pool: &PgPool,
) -> Result<(Uuid, String, String), sqlx::Error> {
    let id = Uuid::now_v7();
    let raw_token = format!("sdx_anon_{}", Uuid::new_v4().simple());
    let token_hash = sha256_hex(&raw_token);
    let claim_code = format!(
        "SDX-{}",
        Uuid::new_v4().simple().to_string()[..8].to_uppercase()
    );

    sqlx::query(
        "INSERT INTO api_clients (id, account_id, token_hash, label, is_anonymous, claim_code)
         VALUES ($1, NULL, $2, 'Anonymous Client', TRUE, $3)",
    )
    .bind(id)
    .bind(&token_hash)
    .bind(&claim_code)
    .execute(pool)
    .await?;

    Ok((id, raw_token, claim_code))
}

pub async fn upsert_oauth_account(
    pool: &PgPool,
    provider: &str,
    provider_subject: &str,
    username: &str,
) -> Result<AccountDto, sqlx::Error> {
    let id = Uuid::now_v7();
    sqlx::query_as::<_, AccountDto>(
        "INSERT INTO accounts (id, provider, provider_subject, username)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (provider, provider_subject) DO UPDATE SET
           username = EXCLUDED.username,
           updated_at = NOW()
         RETURNING id, provider, username, trust_tier, accepted_count, rejected_count, created_at",
    )
    .bind(id)
    .bind(provider)
    .bind(provider_subject)
    .bind(username)
    .fetch_one(pool)
    .await
}

pub async fn create_session(pool: &PgPool, account_id: Uuid) -> Result<String, sqlx::Error> {
    let id = Uuid::now_v7();
    let raw_token = format!("sdx_sess_{}", Uuid::new_v4().simple());
    let token_hash = sha256_hex(&raw_token);
    let expires_at = Utc::now() + Duration::days(30);

    sqlx::query(
        "INSERT INTO sessions (id, account_id, token_hash, expires_at)
         VALUES ($1, $2, $3, $4)",
    )
    .bind(id)
    .bind(account_id)
    .bind(&token_hash)
    .bind(expires_at)
    .execute(pool)
    .await?;

    Ok(raw_token)
}

pub async fn get_account_by_session(
    pool: &PgPool,
    raw_token: &str,
) -> Result<Option<AccountDto>, sqlx::Error> {
    let token_hash = sha256_hex(raw_token);
    sqlx::query_as::<_, AccountDto>(
        "SELECT a.id, a.provider, a.username, a.trust_tier, a.accepted_count, a.rejected_count, a.created_at
         FROM sessions s
         JOIN accounts a ON a.id = s.account_id
         WHERE s.token_hash = $1 AND s.expires_at > NOW()",
    )
    .bind(&token_hash)
    .fetch_optional(pool)
    .await
}

pub async fn delete_session(pool: &PgPool, raw_token: &str) -> Result<(), sqlx::Error> {
    let token_hash = sha256_hex(raw_token);
    sqlx::query("DELETE FROM sessions WHERE token_hash = $1")
        .bind(&token_hash)
        .execute(pool)
        .await?;
    Ok(())
}

pub async fn create_api_token(
    pool: &PgPool,
    account_id: Uuid,
    label: Option<&str>,
) -> Result<(ApiClientDto, String), sqlx::Error> {
    let id = Uuid::now_v7();
    let raw_token = format!("sdx_live_{}", Uuid::new_v4().simple());
    let token_hash = sha256_hex(&raw_token);

    let dto = sqlx::query_as::<_, ApiClientDto>(
        "INSERT INTO api_clients (id, account_id, token_hash, label, is_anonymous)
         VALUES ($1, $2, $3, $4, FALSE)
         RETURNING id, label, is_anonymous, revoked_at, last_seen_at, created_at",
    )
    .bind(id)
    .bind(account_id)
    .bind(&token_hash)
    .bind(label)
    .fetch_one(pool)
    .await?;

    Ok((dto, raw_token))
}

pub async fn list_api_tokens(
    pool: &PgPool,
    account_id: Uuid,
) -> Result<Vec<ApiClientDto>, sqlx::Error> {
    sqlx::query_as::<_, ApiClientDto>(
        "SELECT id, label, is_anonymous, revoked_at, last_seen_at, created_at
         FROM api_clients
         WHERE account_id = $1
         ORDER BY created_at DESC",
    )
    .bind(account_id)
    .fetch_all(pool)
    .await
}

pub async fn revoke_api_token(
    pool: &PgPool,
    account_id: Uuid,
    token_id: Uuid,
) -> Result<bool, sqlx::Error> {
    let res = sqlx::query(
        "UPDATE api_clients
         SET revoked_at = NOW()
         WHERE id = $1 AND account_id = $2 AND revoked_at IS NULL",
    )
    .bind(token_id)
    .bind(account_id)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn claim_anonymous_client(
    pool: &PgPool,
    account_id: Uuid,
    claim_code: &str,
) -> Result<bool, sqlx::Error> {
    let res = sqlx::query(
        "UPDATE api_clients
         SET account_id = $1, is_anonymous = FALSE, claim_code = NULL,
             label = COALESCE(NULLIF(label, 'Anonymous Client'), 'Claimed Client')
         WHERE claim_code = $2 AND is_anonymous = TRUE AND revoked_at IS NULL",
    )
    .bind(account_id)
    .bind(claim_code.trim())
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

#[derive(FromRow)]
struct BearerRow {
    client_id: Uuid,
    account_id: Option<Uuid>,
    is_anonymous: bool,
    trust_tier: Option<i16>,
    username: Option<String>,
}

pub async fn authenticate_bearer(
    pool: &PgPool,
    raw_token: &str,
) -> Result<Option<AuthenticatedActor>, sqlx::Error> {
    let token_hash = sha256_hex(raw_token);

    if let Some(row) = sqlx::query_as::<_, BearerRow>(
        "SELECT c.id AS client_id, c.account_id, c.is_anonymous,
                a.trust_tier, a.username
         FROM api_clients c
         LEFT JOIN accounts a ON a.id = c.account_id
         WHERE c.token_hash = $1 AND c.revoked_at IS NULL",
    )
    .bind(&token_hash)
    .fetch_optional(pool)
    .await?
    {
        let _ = sqlx::query("UPDATE api_clients SET last_seen_at = NOW() WHERE id = $1")
            .bind(row.client_id)
            .execute(pool)
            .await;

        return Ok(Some(AuthenticatedActor {
            client_id: Some(row.client_id),
            account_id: row.account_id,
            trust_tier: row.trust_tier.map(tier_from_i16).unwrap_or(TrustTier::New),
            is_anonymous: row.is_anonymous,
            username: row.username,
        }));
    }

    if let Some(account) = get_account_by_session(pool, raw_token).await? {
        return Ok(Some(AuthenticatedActor {
            client_id: None,
            account_id: Some(account.id),
            trust_tier: tier_from_i16(account.trust_tier),
            is_anonymous: false,
            username: Some(account.username),
        }));
    }

    Ok(None)
}

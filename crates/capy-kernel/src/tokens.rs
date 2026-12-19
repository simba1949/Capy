use capy_core::{CapyError, CapyResult, TokenKind};
use chrono::{DateTime, Utc};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenRecord {
    pub id: String,
    pub label: String,
    pub kind: TokenKind,
    pub token_hash: String,
    pub prefix_hint: String,
    pub route_override: Option<String>,
    pub daily_budget_usd: Option<f64>,
    pub allowed_models: Vec<String>,
    #[serde(default)]
    pub rpm_limit: Option<u32>,
    #[serde(default)]
    pub allow_agents: bool,
    pub revoked: bool,
    pub created_at: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
}

pub struct GeneratedToken {
    /// Raw token returned ONCE to caller on creation. Never stored or logged!
    pub raw_token: String,
    pub record: TokenRecord,
}

pub fn hash_token(raw_token: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(raw_token.as_bytes());
    hex::encode(hasher.finalize())
}

pub fn generate_token(
    kind: TokenKind,
    label: impl Into<String>,
    route_override: Option<String>,
    daily_budget_usd: Option<f64>,
    allowed_models: Vec<String>,
    expires_at: Option<DateTime<Utc>>,
) -> GeneratedToken {
    let mut entropy = [0u8; 24];
    rand::thread_rng().fill_bytes(&mut entropy);
    let secret_hex = hex::encode(entropy);
    let raw_token = format!("{}{}", kind.prefix(), secret_hex);
    let prefix_hint = format!("{}{}", kind.prefix(), &secret_hex[..4]);
    let record = TokenRecord {
        id: uuid::Uuid::new_v4().to_string(),
        label: label.into(),
        kind,
        token_hash: hash_token(&raw_token),
        prefix_hint,
        route_override,
        daily_budget_usd,
        allowed_models,
        rpm_limit: None,
        allow_agents: kind != TokenKind::Remote,
        revoked: false,
        created_at: Utc::now(),
        expires_at,
    };
    GeneratedToken { raw_token, record }
}

pub fn validate_token_record(record: &TokenRecord) -> CapyResult<()> {
    if record.revoked {
        return Err(CapyError::Unauthorized("token has been revoked".to_owned()));
    }
    if let Some(exp) = record.expires_at {
        if Utc::now() > exp {
            return Err(CapyError::Unauthorized("token has expired".to_owned()));
        }
    }
    Ok(())
}

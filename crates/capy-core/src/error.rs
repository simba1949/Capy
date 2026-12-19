use thiserror::Error;

#[derive(Debug, Error)]
pub enum CapyError {
    #[error("config error: {0}")]
    Config(String),

    #[error("compliance violation: {0}")]
    ComplianceViolation(String),

    #[error("capability mismatch: {message}")]
    CapabilityMismatch {
        message: String,
        missing: Vec<String>,
        reasons: Vec<String>,
    },

    #[error("credential error: {0}")]
    Credential(String),

    #[error("not found: {0}")]
    NotFound(String),

    #[error("unauthorized: {0}")]
    Unauthorized(String),

    #[error("forbidden: {0}")]
    Forbidden(String),

    #[error("budget exceeded: {0}")]
    BudgetExceeded(String),

    #[error("rate limited: {message}")]
    RateLimited {
        message: String,
        retry_after_secs: Option<u64>,
    },

    #[error("circuit open for {0}")]
    CircuitOpen(String),

    #[error("upstream error (status {status}): {message}")]
    Upstream { status: u16, message: String },

    #[error("plugin error ({plugin_id}): {message}")]
    Plugin { plugin_id: String, message: String },

    #[error("protocol error: {0}")]
    Protocol(String),

    #[error("ledger error: {0}")]
    Ledger(String),

    #[error("ipc error: {0}")]
    Ipc(String),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("internal error: {0}")]
    Internal(String),
}

impl CapyError {
    pub fn status_code(&self) -> u16 {
        match self {
            CapyError::Config(_) => 400,
            CapyError::ComplianceViolation(_) => 403,
            CapyError::CapabilityMismatch { .. } => 422,
            CapyError::Credential(_) => 500,
            CapyError::NotFound(_) => 404,
            CapyError::Unauthorized(_) => 401,
            CapyError::Forbidden(_) => 403,
            CapyError::BudgetExceeded(_) => 429,
            CapyError::RateLimited { .. } => 429,
            CapyError::CircuitOpen(_) => 503,
            CapyError::Upstream { status, .. } => *status,
            CapyError::Plugin { .. } => 502,
            CapyError::Protocol(_) => 400,
            CapyError::Ledger(_) => 500,
            CapyError::Ipc(_) => 500,
            CapyError::Io(_) => 500,
            CapyError::Internal(_) => 500,
        }
    }
}

pub type CapyResult<T> = Result<T, CapyError>;

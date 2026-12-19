use chrono::{DateTime, Utc};
use reqwest::header::HeaderMap;

#[derive(Debug, Clone, Default)]
pub struct QuotaSignal {
    pub exhausted: bool,
    pub remaining: Option<f64>,
    pub limit: Option<f64>,
    pub reset_at: Option<DateTime<Utc>>,
    pub retry_after_secs: Option<u64>,
}

/// Extract L1 exact rate-limit headers and L3 exhaustion signals from HTTP response headers.
pub fn parse_quota_headers(status: u16, headers: &HeaderMap) -> QuotaSignal {
    let mut sig = QuotaSignal::default();

    let retry_after_secs = headers
        .get("retry-after")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok());

    sig.retry_after_secs = retry_after_secs;

    if status == 429 {
        sig.exhausted = true;
        sig.remaining = Some(0.0);
        sig.reset_at = retry_after_secs
            .map(|secs| Utc::now() + chrono::Duration::seconds(secs as i64));
    }

    for key in [
        "x-ratelimit-remaining-requests",
        "anthropic-ratelimit-requests-remaining",
        "x-ratelimit-remaining-tokens",
        "anthropic-ratelimit-tokens-remaining",
    ] {
        if let Some(val) = headers
            .get(key)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<f64>().ok())
        {
            sig.remaining = Some(val);
            break;
        }
    }

    for key in [
        "x-ratelimit-limit-requests",
        "anthropic-ratelimit-requests-limit",
        "x-ratelimit-limit-tokens",
        "anthropic-ratelimit-tokens-limit",
    ] {
        if let Some(val) = headers
            .get(key)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<f64>().ok())
        {
            sig.limit = Some(val);
            break;
        }
    }

    if sig.reset_at.is_none() {
        for key in [
            "anthropic-ratelimit-requests-reset",
            "x-ratelimit-reset-requests",
        ] {
            if let Some(s) = headers.get(key).and_then(|v| v.to_str().ok()) {
                if let Ok(dt) = DateTime::parse_from_rfc3339(s.trim()) {
                    sig.reset_at = Some(dt.with_timezone(&Utc));
                    break;
                }
            }
        }
    }

    sig
}

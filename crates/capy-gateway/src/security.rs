//! LAN / Public exposure guards & per-token RPM rate limiter (SPEC §8.2).

use axum::extract::{ConnectInfo, Request, State};
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use std::collections::{HashMap, VecDeque};
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

pub async fn lan_allowlist_middleware(
    State(allowlist): State<Arc<RwLock<Vec<String>>>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    req: Request,
    next: Next,
) -> Response {
    let rules = allowlist.read().unwrap().clone();
    if !ip_allowed(peer.ip(), &rules) {
        return (
            StatusCode::FORBIDDEN,
            format!("source IP {} rejected by LAN allowlist", peer.ip()),
        )
            .into_response();
    }
    next.run(req).await
}

#[derive(Clone, Default)]
pub struct TokenRateLimiter {
    windows: Arc<RwLock<HashMap<String, VecDeque<Instant>>>>,
}

impl TokenRateLimiter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Check and record one request against a sliding 60-second RPM cap.
    /// Returns `Ok(())` when allowed, or `Err(retry_after_secs)` when exceeded.
    pub fn check_and_record(&self, token_id: &str, rpm_limit: u32) -> Result<(), u64> {
        let limit = rpm_limit.max(1) as usize;
        let now = Instant::now();
        let window = Duration::from_secs(60);
        let mut guard = self.windows.write().unwrap();
        let q = guard.entry(token_id.to_owned()).or_default();
        while let Some(front) = q.front() {
            if now.duration_since(*front) >= window {
                q.pop_front();
            } else {
                break;
            }
        }
        if q.len() >= limit {
            let wait = q
                .front()
                .map(|oldest| window.saturating_sub(now.duration_since(*oldest)).as_secs().max(1))
                .unwrap_or(1);
            return Err(wait);
        }
        q.push_back(now);
        Ok(())
    }
}

/// Match an IP against exact IP or CIDR entries (e.g. `"192.168.1.0/24"`, `"10.0.0.1"`).
pub fn ip_allowed(ip: IpAddr, allowlist: &[String]) -> bool {
    if allowlist.is_empty() {
        return ip.is_loopback() || is_private_lan(ip);
    }
    allowlist.iter().any(|rule| match_rule(ip, rule.trim()))
}

fn is_private_lan(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_private() || v4.is_link_local(),
        IpAddr::V6(v6) => {
            let seg0 = v6.segments()[0];
            (seg0 & 0xfe00) == 0xfc00 || (seg0 & 0xffc0) == 0xfe80
        }
    }
}

fn match_rule(ip: IpAddr, rule: &str) -> bool {
    if rule == "*" {
        return true;
    }
    if let Ok(exact) = rule.parse::<IpAddr>() {
        return exact == ip;
    }
    let Some((net_str, bits_str)) = rule.split_once('/') else {
        return false;
    };
    let (Ok(net_ip), Ok(bits)) = (net_str.parse::<IpAddr>(), bits_str.parse::<u32>()) else {
        return false;
    };
    match (ip, net_ip) {
        (IpAddr::V4(a), IpAddr::V4(b)) if bits <= 32 => {
            let mask = if bits == 0 { 0u32 } else { u32::MAX << (32 - bits) };
            (u32::from(a) & mask) == (u32::from(b) & mask)
        }
        (IpAddr::V6(a), IpAddr::V6(b)) if bits <= 128 => {
            let mask = if bits == 0 { 0u128 } else { u128::MAX << (128 - bits) };
            (u128::from(a) & mask) == (u128::from(b) & mask)
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cidr_allowlist_and_rpm_limiter() {
        let lan: IpAddr = "192.168.1.42".parse().unwrap();
        let pub_ip: IpAddr = "8.8.8.8".parse().unwrap();
        assert!(ip_allowed(lan, &["192.168.1.0/24".to_owned()]));
        assert!(!ip_allowed(pub_ip, &["192.168.1.0/24".to_owned()]));
        assert!(ip_allowed(lan, &[]));
        assert!(!ip_allowed(pub_ip, &[]));

        let limiter = TokenRateLimiter::new();
        assert!(limiter.check_and_record("t1", 2).is_ok());
        assert!(limiter.check_and_record("t1", 2).is_ok());
        assert!(limiter.check_and_record("t1", 2).is_err());
    }
}

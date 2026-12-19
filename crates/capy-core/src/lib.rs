pub mod agent;
pub mod compat;
pub mod config;
pub mod decision;
pub mod domain;
pub mod error;
pub mod ir;
pub mod paths;
pub mod plugin;
pub mod secret;

pub use agent::*;
pub use compat::*;
pub use config::*;
pub use decision::*;
pub use domain::*;
pub use error::*;
pub use ir::*;
pub use paths::*;
pub use plugin::*;
pub use secret::*;

pub const CRED_PLACEHOLDER_PREFIX: &str = "{{capy:cred:";
pub const CRED_PLACEHOLDER_SUFFIX: &str = "}}";

pub const VIRTUAL_MODEL_PREFIX: &str = "capy/";
pub const TOKEN_PREFIX_LOCAL: &str = "capy_local_";
pub const TOKEN_PREFIX_SESSION: &str = "capy_sess_";
pub const TOKEN_PREFIX_REMOTE: &str = "capy_remote_";

pub const HEADER_DEGRADED: &str = "x-capy-degraded";
pub const HEADER_REQUEST_ID: &str = "x-capy-request-id";
pub const HEADER_PROVIDER: &str = "x-capy-provider";
pub const HEADER_MODEL: &str = "x-capy-model";
pub const HEADER_COMPAT: &str = "x-capy-compat";
pub const HEADER_ROUTE: &str = "x-capy-route";
pub const HEADER_BRIDGE_TOKEN: &str = "x-capy-bridge-token";

pub const DEFAULT_LISTEN_HOST: &str = "127.0.0.1";
pub const DEFAULT_LISTEN_PORT: u16 = 18080;

pub fn credential_placeholder(cred_id: &str) -> String {
    format!("{CRED_PLACEHOLDER_PREFIX}{cred_id}{CRED_PLACEHOLDER_SUFFIX}")
}

/// Extract all credential placeholder IDs from a string.
pub fn find_credential_placeholders(input: &str) -> Vec<&str> {
    let mut ids = Vec::new();
    let mut rest = input;
    while let Some(start) = rest.find(CRED_PLACEHOLDER_PREFIX) {
        let after_prefix = &rest[start + CRED_PLACEHOLDER_PREFIX.len()..];
        if let Some(end) = after_prefix.find(CRED_PLACEHOLDER_SUFFIX) {
            let id = &after_prefix[..end];
            if !id.is_empty() {
                ids.push(id);
            }
            rest = &after_prefix[end + CRED_PLACEHOLDER_SUFFIX.len()..];
        } else {
            break;
        }
    }
    ids
}

/// Replace all `{{capy:cred:<id>}}` placeholders in `input` using `resolve`.
pub fn inject_credentials<F, E>(input: &str, mut resolve: F) -> Result<String, E>
where
    F: FnMut(&str) -> Result<String, E>,
{
    if !input.contains(CRED_PLACEHOLDER_PREFIX) {
        return Ok(input.to_owned());
    }
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(start) = rest.find(CRED_PLACEHOLDER_PREFIX) {
        out.push_str(&rest[..start]);
        let after_prefix = &rest[start + CRED_PLACEHOLDER_PREFIX.len()..];
        if let Some(end) = after_prefix.find(CRED_PLACEHOLDER_SUFFIX) {
            let id = &after_prefix[..end];
            if !id.is_empty() {
                out.push_str(&resolve(id)?);
            } else {
                out.push_str(CRED_PLACEHOLDER_PREFIX);
                out.push_str(CRED_PLACEHOLDER_SUFFIX);
            }
            rest = &after_prefix[end + CRED_PLACEHOLDER_SUFFIX.len()..];
        } else {
            out.push_str(&rest[start..]);
            rest = "";
            break;
        }
    }
    out.push_str(rest);
    Ok(out)
}

use serde::{Deserialize, Serialize};
use std::fmt;
use zeroize_like::DropGuard;

/// Wrapper for sensitive values that prevents accidental plaintext formatting in logs.
#[derive(Clone, Eq, PartialEq)]
pub struct SecretString(String);

impl SecretString {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn expose(&self) -> &str {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl Drop for SecretString {
    fn drop(&mut self) {
        DropGuard::wipe(&mut self.0);
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

impl fmt::Display for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

mod zeroize_like {
    pub struct DropGuard;
    impl DropGuard {
        pub fn wipe(s: &mut String) {
            // Best-effort volatile zeroing without pulling an extra crate.
            let bytes = unsafe { s.as_bytes_mut() };
            for b in bytes {
                unsafe { std::ptr::write_volatile(b, 0) };
            }
            s.clear();
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TokenKind {
    Local,
    Session,
    Remote,
}

impl TokenKind {
    pub fn prefix(&self) -> &'static str {
        match self {
            TokenKind::Local => crate::TOKEN_PREFIX_LOCAL,
            TokenKind::Session => crate::TOKEN_PREFIX_SESSION,
            TokenKind::Remote => crate::TOKEN_PREFIX_REMOTE,
        }
    }

    pub fn from_raw(raw: &str) -> Option<Self> {
        if raw.starts_with(crate::TOKEN_PREFIX_LOCAL) {
            Some(TokenKind::Local)
        } else if raw.starts_with(crate::TOKEN_PREFIX_SESSION) {
            Some(TokenKind::Session)
        } else if raw.starts_with(crate::TOKEN_PREFIX_REMOTE) {
            Some(TokenKind::Remote)
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secret_string_is_redacted() {
        let s = SecretString::new("sk-super-secret-12345");
        assert_eq!(format!("{s:?}"), "[REDACTED]");
        assert_eq!(format!("{s}"), "[REDACTED]");
        assert_eq!(s.expose(), "sk-super-secret-12345");
    }
}

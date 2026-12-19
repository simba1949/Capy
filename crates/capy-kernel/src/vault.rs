use capy_core::{CapyError, CapyResult, SecretString, KEYCHAIN_SERVICE};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

/// Abstract credential store backed by OS Keychain in production and in-memory map in tests.
pub trait CredentialVault: Send + Sync {
    fn get_secret(&self, cred_id: &str) -> CapyResult<SecretString>;
    fn set_secret(&self, cred_id: &str, secret: &SecretString) -> CapyResult<()>;
    fn delete_secret(&self, cred_id: &str) -> CapyResult<()>;
    fn exists(&self, cred_id: &str) -> bool {
        self.get_secret(cred_id).is_ok()
    }
}

/// OS-native keyring vault (`Windows Credential Manager` / `macOS Keychain` / `Linux Secret Service`).
#[derive(Debug, Clone)]
pub struct OsKeyringVault {
    service: String,
}

impl OsKeyringVault {
    pub fn new(service: impl Into<String>) -> Self {
        Self {
            service: service.into(),
        }
    }

    pub fn default_service() -> Self {
        Self::new(KEYCHAIN_SERVICE)
    }

    fn entry(&self, cred_id: &str) -> CapyResult<keyring::Entry> {
        keyring::Entry::new(&self.service, cred_id)
            .map_err(|e| CapyError::Credential(format!("keyring entry init failed for '{cred_id}': {e}")))
    }
}

impl CredentialVault for OsKeyringVault {
    fn get_secret(&self, cred_id: &str) -> CapyResult<SecretString> {
        let entry = self.entry(cred_id)?;
        let val = entry.get_password().map_err(|e| match e {
            keyring::Error::NoEntry => {
                CapyError::Credential(format!("credential '{cred_id}' not found in OS keyring"))
            }
            other => CapyError::Credential(format!("failed to read credential '{cred_id}': {other}")),
        })?;
        Ok(SecretString::new(val))
    }

    fn set_secret(&self, cred_id: &str, secret: &SecretString) -> CapyResult<()> {
        let entry = self.entry(cred_id)?;
        entry
            .set_password(secret.expose())
            .map_err(|e| CapyError::Credential(format!("failed to store credential '{cred_id}': {e}")))
    }

    fn delete_secret(&self, cred_id: &str) -> CapyResult<()> {
        let entry = self.entry(cred_id)?;
        match entry.delete_credential() {
            Ok(()) | Err(keyring::Error::NoEntry) => Ok(()),
            Err(e) => Err(CapyError::Credential(format!(
                "failed to delete credential '{cred_id}': {e}"
            ))),
        }
    }
}

/// In-memory vault strictly for unit and integration tests.
#[derive(Debug, Clone, Default)]
pub struct MemoryVault {
    inner: Arc<RwLock<HashMap<String, SecretString>>>,
}

impl MemoryVault {
    pub fn new() -> Self {
        Self::default()
    }
}

impl CredentialVault for MemoryVault {
    fn get_secret(&self, cred_id: &str) -> CapyResult<SecretString> {
        let guard = self.inner.read().unwrap();
        guard
            .get(cred_id)
            .cloned()
            .ok_or_else(|| CapyError::Credential(format!("credential '{cred_id}' not found")))
    }

    fn set_secret(&self, cred_id: &str, secret: &SecretString) -> CapyResult<()> {
        let mut guard = self.inner.write().unwrap();
        guard.insert(cred_id.to_owned(), secret.clone());
        Ok(())
    }

    fn delete_secret(&self, cred_id: &str) -> CapyResult<()> {
        let mut guard = self.inner.write().unwrap();
        guard.remove(cred_id);
        Ok(())
    }
}

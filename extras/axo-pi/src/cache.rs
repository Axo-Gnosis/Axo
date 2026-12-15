//! The accounts cache: the last published `Account[]`, so a restart publishes providers
//! before its helper has connected.

use std::io::Write;
use std::path::Path;

use crate::wire::Account;

const FILE: &str = "accounts.json";

/// The cached accounts; a missing or unreadable file is an empty list.
pub fn read(dir: &Path) -> Vec<Account> {
    let path = dir.join(FILE);
    match std::fs::read(&path) {
        Ok(bytes) => serde_json::from_slice(&bytes).unwrap_or_else(|error| {
            tracing::warn!("ignoring unreadable {}: {error}", path.display());
            Vec::new()
        }),
        Err(_) => Vec::new(),
    }
}

/// Replaces the cache through a temporary file and a rename, so a reader never sees half a
/// file.
pub fn write(dir: &Path, accounts: &[Account]) -> std::io::Result<()> {
    let mut file = tempfile::NamedTempFile::new_in(dir)?;
    file.write_all(&serde_json::to_vec(accounts)?)?;
    file.persist(dir.join(FILE))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Method;

    #[test]
    fn round_trips_and_tolerates_a_missing_or_broken_file() {
        let dir = tempfile::tempdir().unwrap();
        assert!(read(dir.path()).is_empty());
        let accounts = vec![Account {
            provider: "lab".into(),
            name: "Lab".into(),
            method: Method::ApiKey,
            can_sign_out: true,
            models: Vec::new(),
        }];
        write(dir.path(), &accounts).unwrap();
        assert_eq!(read(dir.path()), accounts);
        std::fs::write(dir.path().join(FILE), "{").unwrap();
        assert!(read(dir.path()).is_empty());
    }
}

//! pi as an axo model provider.
//!
//! The provider is an axo Bun extension (`extension/`) that loads pi's own library, pinned to
//! one release, and lets it sign in, refresh tokens, shape requests and make the calls. This
//! crate carries that package and writes it where a host's extension manager finds it; see the
//! crate README for what the host supplies and what the provider can and cannot do.

use std::io;
use std::path::Path;

/// The extension's ID: what a host enables and reloads.
pub const EXTENSION_ID: &str = "pi";
/// The model provider the extension serves: models are `pi/<pi provider>/<pi model>`.
pub const PROVIDER_ID: &str = "pi";

/// Where pi keeps logins.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Credentials {
    /// pi's own agent directory (`$PI_CODING_AGENT_DIR`, else `~/.pi/agent`): an installed pi
    /// and this extension see the same logins and the same `models.json`.
    #[default]
    Shared,
    /// Files in the extension's data directory. Starts empty; pi's own files are not read.
    Separate,
}

#[derive(Debug, Clone, Default)]
pub struct Options {
    pub credentials: Credentials,
}

/// The package as shipped. Its dependencies are installed by the host's extension manager.
const FILES: [(&str, &str); 8] = [
    (
        "extension.json",
        include_str!("../extension/extension.json"),
    ),
    ("package.json", include_str!("../extension/package.json")),
    ("bun.lock", include_str!("../extension/bun.lock")),
    ("index.ts", include_str!("../extension/index.ts")),
    ("pi.ts", include_str!("../extension/pi.ts")),
    ("provider.ts", include_str!("../extension/provider.ts")),
    ("convert.ts", include_str!("../extension/convert.ts")),
    ("login.ts", include_str!("../extension/login.ts")),
];

/// Writes the extension package to `<root>/pi`, creating directories as needed, and returns
/// whether any file changed. `root` is one of the host's `ExtensionOptions::roots`. Files are
/// rewritten only when their bytes differ, and `node_modules` is never touched, so an
/// unchanged package keeps its installed dependencies. After a change on a running host, call
/// `Extensions::reload(EXTENSION_ID)` and then `Models::relist(PROVIDER_ID)`, since a reload
/// keeps the model list axo already has.
pub fn write_extension(root: &Path, options: &Options) -> io::Result<bool> {
    let package = root.join(EXTENSION_ID);
    std::fs::create_dir_all(&package)?;
    let config = match options.credentials {
        Credentials::Shared => r#"{"credentials":"shared"}"#,
        Credentials::Separate => r#"{"credentials":"separate"}"#,
    };
    let mut changed = false;
    for (name, content) in FILES.into_iter().chain([("config.json", config)]) {
        let path = package.join(name);
        match std::fs::read(&path) {
            Ok(current) if current == content.as_bytes() => continue,
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        std::fs::write(&path, content)?;
        changed = true;
    }
    Ok(changed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_only_what_changed_and_leaves_dependencies() {
        let root = tempfile::tempdir().unwrap();
        let package = root.path().join(EXTENSION_ID);
        let shared = Options::default();
        assert!(write_extension(root.path(), &shared).unwrap());
        let mut names: Vec<_> = std::fs::read_dir(&package)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        assert_eq!(
            names,
            [
                "bun.lock",
                "config.json",
                "convert.ts",
                "extension.json",
                "index.ts",
                "login.ts",
                "package.json",
                "pi.ts",
                "provider.ts"
            ]
        );
        assert!(!write_extension(root.path(), &shared).unwrap());

        let installed = package.join("node_modules/marker");
        std::fs::create_dir(installed.parent().unwrap()).unwrap();
        std::fs::write(&installed, "kept").unwrap();
        let read = |name: &str| std::fs::read_to_string(package.join(name)).unwrap();
        let before: Vec<_> = FILES.iter().map(|(name, _)| read(name)).collect();
        let separate = Options {
            credentials: Credentials::Separate,
        };
        assert!(write_extension(root.path(), &separate).unwrap());
        assert_eq!(read("config.json"), r#"{"credentials":"separate"}"#);
        let after: Vec<_> = FILES.iter().map(|(name, _)| read(name)).collect();
        assert_eq!(before, after);
        assert_eq!(std::fs::read_to_string(installed).unwrap(), "kept");

        // The manifest names the IDs this crate exports.
        let manifest: serde_json::Value = serde_json::from_str(&read("extension.json")).unwrap();
        assert_eq!(manifest["id"], EXTENSION_ID);
        assert_eq!(manifest["providers"][0]["id"], PROVIDER_ID);
    }
}

//! The development [`TokenResolver`]: a literal map from bearer token to roles, in a YAML file.
//!
//! ```yaml
//! dev-admin-token: [admin]
//! read-only-token: [viewer]
//! ```
//!
//! The file is read again for every request, so an edit takes effect on the next request. The
//! lookup is an ordinary map lookup, not a constant-time comparison; this is for development, and
//! a real resolver (verifying a signed token, for example) replaces it behind the same trait.

use std::collections::HashMap;
use std::path::PathBuf;

use anyhow::Context as _;
use es_admin_sdk::ResolveError;
use es_admin_sdk::SecurityContext;
use es_admin_sdk::TokenResolver;

pub struct YamlTokens {
    path: PathBuf,
}

impl YamlTokens {
    /// A resolver over the file at `path`. Reads the file once now, so that a missing or malformed
    /// file stops the service at startup rather than failing every request.
    pub fn load(path: PathBuf) -> anyhow::Result<Self> {
        read(&path)
            .map_err(anyhow::Error::msg)
            .with_context(|| format!("loading the tokens file {}", path.display()))?;
        Ok(YamlTokens { path })
    }
}

impl TokenResolver for YamlTokens {
    fn resolve(&self, token: &str) -> Result<SecurityContext, ResolveError> {
        let tokens = read(&self.path).map_err(ResolveError::Failed)?;
        tokens
            .get(token)
            .map(SecurityContext::from_roles)
            .ok_or(ResolveError::UnknownToken)
    }
}

fn read(path: &std::path::Path) -> Result<HashMap<String, Vec<String>>, String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    serde_yaml_ng::from_str(&text).map_err(|e| format!("{}: {e}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_known_tokens_and_rereads_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tokens.yml");
        std::fs::write(&path, "alice: [admin]\nbob: [viewer]\n").unwrap();
        let tokens = YamlTokens::load(path.clone()).unwrap();

        assert!(tokens.resolve("alice").unwrap().has_role("admin"));
        assert!(!tokens.resolve("bob").unwrap().has_role("admin"));
        assert_eq!(tokens.resolve("carol"), Err(ResolveError::UnknownToken));

        std::fs::write(&path, "carol: [admin]\n").unwrap();
        assert!(tokens.resolve("carol").unwrap().has_role("admin"));
        assert_eq!(tokens.resolve("alice"), Err(ResolveError::UnknownToken));
    }

    #[test]
    fn a_malformed_file_fails_at_load() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tokens.yml");
        std::fs::write(&path, "alice: admin\n").unwrap();
        assert!(YamlTokens::load(path).is_err());
    }
}

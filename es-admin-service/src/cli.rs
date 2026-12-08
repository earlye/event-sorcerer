use std::path::PathBuf;

use clap::Parser;

/// Hosts the event-sorcerer admin UI (`es-admin-sdk`) for one instance.
///
/// Every flag can also be set from an `ES_ADMIN_<NAME>` environment variable; the flag wins when
/// both are given.
#[derive(Parser, Debug)]
pub struct Cli {
    /// The address to serve the admin UI on, e.g. `127.0.0.1:9100`.
    #[arg(long, env = "ES_ADMIN_HTTP_ADDR")]
    pub http_addr: String,

    /// The base URL of the event-sorcerer instance to administer, e.g. `http://127.0.0.1:9001`.
    /// The admin UI connects to its `/ws/v1` WebSocket.
    #[arg(long, env = "ES_ADMIN_INSTANCE_URL")]
    pub instance_url: String,

    /// A YAML file that maps each bearer token to its roles, e.g. `dev-token: [admin]`. It is read
    /// again for every request, so edits take effect without a restart.
    #[arg(long, env = "ES_ADMIN_TOKENS_FILE")]
    pub tokens_file: PathBuf,

    /// The path to serve the admin UI under. `/` serves it at the root.
    #[arg(long, env = "ES_ADMIN_MOUNT_PREFIX", default_value = "/admin")]
    pub mount_prefix: String,
}

impl Cli {
    /// `--mount-prefix` without its trailing slashes, or `None` for the root.
    pub fn mount_prefix(&self) -> anyhow::Result<Option<&str>> {
        anyhow::ensure!(
            self.mount_prefix.starts_with('/'),
            "--mount-prefix must start with '/', not {:?}",
            self.mount_prefix
        );
        let prefix = self.mount_prefix.trim_end_matches('/');
        Ok((!prefix.is_empty()).then_some(prefix))
    }
}

#[cfg(test)]
mod tests {
    use super::Cli;

    fn with_prefix(prefix: &str) -> Cli {
        Cli {
            http_addr: "127.0.0.1:0".into(),
            instance_url: "http://127.0.0.1:1".into(),
            tokens_file: "tokens.yml".into(),
            mount_prefix: prefix.into(),
        }
    }

    #[test]
    fn the_mount_prefix_loses_its_trailing_slashes() {
        assert_eq!(with_prefix("/").mount_prefix().unwrap(), None);
        assert_eq!(with_prefix("///").mount_prefix().unwrap(), None);
        assert_eq!(
            with_prefix("/admin/").mount_prefix().unwrap(),
            Some("/admin")
        );
        assert_eq!(
            with_prefix("/admin").mount_prefix().unwrap(),
            Some("/admin")
        );
        assert!(with_prefix("admin").mount_prefix().is_err());
    }
}

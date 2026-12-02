use serde::Deserialize;

use crate::rbac::Role;

#[derive(Debug, Deserialize)]
pub struct Config {
    #[serde(default = "default_listen")]
    pub listen: String,
    pub clusters: Vec<ClusterConfig>,
    #[serde(default)]
    pub auth: AuthConfig,
    /// Only consulted when auth is enabled; without roles nobody can see anything.
    #[serde(default)]
    pub roles: Vec<Role>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ClusterConfig {
    pub name: String,
    pub bootstrap: String,
}

#[derive(Debug, Default, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum AuthConfig {
    #[default]
    Disabled,
    Form {
        users: Vec<UserConfig>,
        #[serde(default = "default_ttl")]
        session_ttl_hours: u64,
        /// Set when served over HTTPS.
        #[serde(default)]
        secure_cookie: bool,
    },
}

#[derive(Debug, Deserialize)]
pub struct UserConfig {
    pub name: String,
    /// PHC string from `ottla hash-password`.
    pub password_hash: String,
}

fn default_listen() -> String {
    "127.0.0.1:8080".into()
}

fn default_ttl() -> u64 {
    8
}

impl Config {
    /// Reads `$OTTLA_CONFIG`, default `ottla.toml`.
    pub fn load() -> anyhow::Result<Self> {
        let path = std::env::var("OTTLA_CONFIG").unwrap_or_else(|_| "ottla.toml".into());
        let text = std::fs::read_to_string(&path).map_err(|e| anyhow::anyhow!("{path}: {e}"))?;
        let cfg: Self = toml::from_str(&text)?;
        for role in &cfg.roles {
            role.validate()?;
        }
        Ok(cfg)
    }
}

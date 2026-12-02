use serde::Deserialize;

use crate::masking::Rule;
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
    /// Cap on each message read, in key and value bytes per second; 0 means none.
    #[serde(default)]
    pub message_bytes_per_sec: u64,
    /// See [`crate::masking`].
    #[serde(default)]
    pub masking: Vec<Rule>,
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
        Self::parse(&text)
    }

    fn parse(text: &str) -> anyhow::Result<Self> {
        let cfg: Self = toml::from_str(text)?;
        for role in &cfg.roles {
            role.validate()?;
        }
        if let AuthConfig::Form { users, .. } = &cfg.auth {
            for u in users {
                anyhow::ensure!(
                    crate::auth::is_argon2id(&u.password_hash),
                    "auth.users: password_hash of {:?} is not an argon2id hash; create one with `ottla hash-password`",
                    u.name
                );
            }
        }
        Ok(cfg)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn with_hash(hash: &str) -> anyhow::Result<Config> {
        Config::parse(&format!("clusters = []\n[auth]\ntype = \"form\"\n[[auth.users]]\nname = \"a\"\npassword_hash = '{hash}'\n"))
    }

    #[test]
    fn accepts_only_argon2id_password_hashes() {
        assert!(with_hash(&crate::auth::hash_password("pw").unwrap()).is_ok());
        let err = with_hash("$argon2i$v=19$m=19456,t=2,p=1$c29tZXNhbHQ$9sTbSlTio3Biev89thdrlKKiCaYsjjYVJxGAL3swxpQ").unwrap_err();
        assert!(err.to_string().contains("argon2id"), "{err}");
        assert!(with_hash("secret").is_err());
    }
}

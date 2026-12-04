//! How a cluster connection authenticates and encrypts.

use krafka::auth::{AuthConfig, AwsMskIamCredentials, OAuthBearerToken, TlsConfig};
use serde::Deserialize;

#[derive(Debug, Clone, Default, Deserialize)]
pub struct Security {
    pub sasl: Option<Sasl>,
    /// Present means TLS; an empty table trusts the system roots.
    pub tls: Option<Tls>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "mechanism", rename_all = "kebab-case", deny_unknown_fields)]
pub enum Sasl {
    Plain {
        username: String,
        password: String,
    },
    #[serde(rename = "scram-sha-256")]
    ScramSha256 {
        username: String,
        password: String,
    },
    #[serde(rename = "scram-sha-512")]
    ScramSha512 {
        username: String,
        password: String,
    },
    /// Exactly one source. A file or command is read again whenever the client needs a token,
    /// which covers projected workload-identity tokens and CLIs such as `gcloud auth print-access-token`.
    Oauthbearer {
        token: Option<String>,
        token_file: Option<String>,
        token_command: Option<String>,
    },
    /// Static keys, or `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` / `AWS_SESSION_TOKEN` from the environment
    /// (read again on every connection, so rotated credentials are picked up). Always over TLS.
    AwsMskIam {
        region: String,
        access_key_id: Option<String>,
        secret_access_key: Option<String>,
    },
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Tls {
    /// PEM file; the system roots when absent.
    pub ca_cert: Option<String>,
    /// PEM files for mutual TLS; both or neither.
    pub client_cert: Option<String>,
    pub client_key: Option<String>,
    /// Skips server certificate verification.
    #[serde(default)]
    pub insecure: bool,
}

impl Tls {
    fn config(&self) -> Result<TlsConfig, String> {
        let mut c = if self.insecure { TlsConfig::insecure() } else { TlsConfig::new() };
        c = match &self.ca_cert {
            Some(path) => c.with_ca_cert(path),
            None => c.with_native_roots(),
        };
        match (&self.client_cert, &self.client_key) {
            (Some(cert), Some(key)) => Ok(c.with_client_cert(cert, key)),
            (None, None) => Ok(c),
            _ => Err("tls: client_cert and client_key go together".into()),
        }
    }
}

async fn token_from(file: Option<String>, command: Option<String>) -> krafka::Result<OAuthBearerToken> {
    let text = match (file, command) {
        (Some(path), _) => tokio::fs::read_to_string(&path).await.map_err(|e| krafka::KrafkaError::auth(format!("{path}: {e}")))?,
        (None, Some(cmd)) => {
            let out = tokio::process::Command::new("sh").arg("-c").arg(&cmd).output().await.map_err(|e| krafka::KrafkaError::auth(format!("token_command: {e}")))?;
            if !out.status.success() {
                return Err(krafka::KrafkaError::auth(format!("token_command exited with {}", out.status)));
            }
            String::from_utf8_lossy(&out.stdout).into_owned()
        }
        (None, None) => String::new(),
    };
    Ok(OAuthBearerToken::new(text.trim()))
}

impl Security {
    pub fn auth(&self) -> Result<AuthConfig, String> {
        let tls = self.tls.as_ref().map(Tls::config).transpose()?;
        let sasl = match self.sasl.clone() {
            None => return Ok(tls.map_or_else(AuthConfig::plaintext, AuthConfig::ssl)),
            Some(Sasl::Plain { username, password }) => AuthConfig::sasl_plain(username, password),
            Some(Sasl::ScramSha256 { username, password }) => AuthConfig::sasl_scram_sha256(username, password),
            Some(Sasl::ScramSha512 { username, password }) => AuthConfig::sasl_scram_sha512(username, password),
            Some(Sasl::Oauthbearer { token, token_file, token_command }) => match (token, token_file, token_command) {
                (Some(t), None, None) => AuthConfig::sasl_oauthbearer(t),
                (None, file, command) if file.is_some() != command.is_some() => AuthConfig::sasl_oauthbearer_provider(move || token_from(file.clone(), command.clone())),
                _ => return Err("sasl: give exactly one of token, token_file, token_command".into()),
            },
            Some(Sasl::AwsMskIam { region, access_key_id, secret_access_key }) => {
                let iam = match (access_key_id, secret_access_key) {
                    (Some(id), Some(secret)) => AuthConfig::aws_msk_iam(id, secret, region),
                    (None, None) => AuthConfig::aws_msk_iam_provider(move || {
                        let region = region.clone();
                        async move { AwsMskIamCredentials::from_env_with_region(region) }
                    }),
                    _ => return Err("sasl: access_key_id and secret_access_key go together".into()),
                };
                // MSK IAM is only offered over TLS.
                return Ok(iam.with_tls(tls.unwrap_or_else(|| TlsConfig::new().with_native_roots())));
            }
        };
        Ok(match tls {
            Some(tls) => sasl.with_tls(tls),
            None => sasl,
        })
    }
}

#[cfg(test)]
mod tests {
    use krafka::auth::{SaslMechanism, SecurityProtocol};

    use super::*;

    fn parse(json: &str) -> Result<AuthConfig, String> {
        serde_json::from_str::<Security>(json).map_err(|e| e.to_string())?.auth()
    }

    #[test]
    fn maps_each_combination_to_its_protocol() {
        assert_eq!(parse("{}").unwrap().security_protocol(), &SecurityProtocol::Plaintext);
        assert_eq!(parse(r#"{"tls":{}}"#).unwrap().security_protocol(), &SecurityProtocol::Ssl);
        let scram = r#"{"mechanism":"scram-sha-512","username":"u","password":"p"}"#;
        let a = parse(&format!(r#"{{"sasl":{scram}}}"#)).unwrap();
        assert_eq!((a.security_protocol(), a.sasl_mechanism()), (&SecurityProtocol::SaslPlaintext, Some(&SaslMechanism::ScramSha512)));
        assert_eq!(parse(&format!(r#"{{"sasl":{scram},"tls":{{"insecure":true}}}}"#)).unwrap().security_protocol(), &SecurityProtocol::SaslSsl);
        let iam = parse(r#"{"sasl":{"mechanism":"aws-msk-iam","region":"us-east-1"}}"#).unwrap();
        assert_eq!((iam.security_protocol(), iam.sasl_mechanism()), (&SecurityProtocol::SaslSsl, Some(&SaslMechanism::AwsMskIam)));
    }

    #[test]
    fn rejects_incomplete_settings() {
        assert!(parse(r#"{"tls":{"client_cert":"c.pem"}}"#).is_err());
        assert!(parse(r#"{"sasl":{"mechanism":"oauthbearer"}}"#).is_err());
        assert!(parse(r#"{"sasl":{"mechanism":"oauthbearer","token":"t","token_file":"f"}}"#).is_err());
        assert!(parse(r#"{"sasl":{"mechanism":"plain","username":"u"}}"#).is_err());
    }
}

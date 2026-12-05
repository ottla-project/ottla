//! How a cluster connection authenticates and encrypts.

use krafka::auth::{AuthConfig, AwsMskIamCredentials, OAuthBearerToken, TlsConfig};
use serde::Deserialize;

use std::sync::Arc;

use crate::cloud::{Source, Tokens};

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
    /// Google Cloud Managed Service for Apache Kafka. The identity is the machine's or pod's (metadata server),
    /// or a service account key: `credentials_file`, or `GOOGLE_APPLICATION_CREDENTIALS`. Always over TLS.
    GcpIam {
        credentials_file: Option<String>,
    },
    /// Azure Event Hubs with Microsoft Entra ID; `scope` is `https://<namespace>.servicebus.windows.net/.default`.
    /// An app registration (`tenant_id`, `client_id`, `client_secret`), workload identity (`AZURE_TENANT_ID`,
    /// `AZURE_CLIENT_ID`, `AZURE_FEDERATED_TOKEN_FILE`), or else a managed identity. Always over TLS.
    AzureIam {
        scope: String,
        tenant_id: Option<String>,
        client_id: Option<String>,
        client_secret: Option<String>,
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

/// OAUTHBEARER with tokens from a cloud's IAM, which is only offered over TLS.
fn cloud(source: Source, tls: Option<TlsConfig>) -> AuthConfig {
    let tokens = Arc::new(Tokens::new(source));
    let provider = move || {
        let tokens = tokens.clone();
        async move { tokens.token().await.map(OAuthBearerToken::new).map_err(krafka::KrafkaError::auth) }
    };
    AuthConfig::sasl_oauthbearer_provider(provider).with_tls(tls.unwrap_or_else(|| TlsConfig::new().with_native_roots()))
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
            Some(Sasl::GcpIam { credentials_file }) => return Ok(cloud(Source::Gcp { credentials_file }, tls)),
            Some(Sasl::AzureIam { scope, tenant_id, client_id, client_secret }) => {
                if client_secret.is_some() && (tenant_id.is_none() || client_id.is_none()) {
                    return Err("sasl: client_secret needs tenant_id and client_id".into());
                }
                return Ok(cloud(Source::Azure { scope, tenant_id, client_id, client_secret }, tls));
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
        for cloud in [r#"{"mechanism":"gcp-iam"}"#, r#"{"mechanism":"azure-iam","scope":"https://ns.servicebus.windows.net/.default"}"#] {
            let a = parse(&format!(r#"{{"sasl":{cloud}}}"#)).unwrap();
            assert_eq!((a.security_protocol(), a.sasl_mechanism()), (&SecurityProtocol::SaslSsl, Some(&SaslMechanism::OAuthBearer)));
        }
    }

    #[test]
    fn rejects_incomplete_settings() {
        assert!(parse(r#"{"tls":{"client_cert":"c.pem"}}"#).is_err());
        assert!(parse(r#"{"sasl":{"mechanism":"oauthbearer"}}"#).is_err());
        assert!(parse(r#"{"sasl":{"mechanism":"oauthbearer","token":"t","token_file":"f"}}"#).is_err());
        assert!(parse(r#"{"sasl":{"mechanism":"plain","username":"u"}}"#).is_err());
        assert!(parse(r#"{"sasl":{"mechanism":"azure-iam","scope":"s","client_secret":"x"}}"#).is_err());
    }
}

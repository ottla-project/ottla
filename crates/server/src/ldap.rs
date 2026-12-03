//! Password sign-in against an LDAP directory or Active Directory.
//!
//! The user's entry is found with the service account, the password is checked by binding as that
//! entry, and the groups naming it become `group:<name>` subjects for roles.

use ldap3::{LdapConnAsync, Scope, SearchEntry, ldap_escape};
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LdapConfig {
    /// `ldap://host:389` or `ldaps://host:636`.
    pub url: String,
    /// The account that searches; anonymous when absent.
    pub bind_dn: Option<String>,
    pub bind_password: Option<String>,
    /// Active Directory defaults: `sAMAccountName`, and groups through nesting.
    #[serde(default)]
    pub active_directory: bool,
    pub user_base: String,
    /// `{username}` is replaced. Default `(uid={username})`; `(sAMAccountName={username})` for AD.
    pub user_filter: Option<String>,
    /// No groups are read when absent.
    pub group_base: Option<String>,
    /// `{dn}` and `{username}` are replaced.
    pub group_filter: Option<String>,
    #[serde(default = "default_group_name")]
    pub group_name_attr: String,
}

fn default_group_name() -> String {
    "cn".into()
}

const INVALID_CREDENTIALS: u32 = 49;

impl LdapConfig {
    fn user_filter(&self, username: &str) -> String {
        let default = if self.active_directory { "(&(objectClass=user)(sAMAccountName={username}))" } else { "(uid={username})" };
        self.user_filter.as_deref().unwrap_or(default).replace("{username}", &ldap_escape(username))
    }

    fn group_filter(&self, dn: &str, username: &str) -> String {
        // The AD rule follows nested membership.
        let default = if self.active_directory { "(member:1.2.840.113556.1.4.1941:={dn})" } else { "(|(member={dn})(uniqueMember={dn})(memberUid={username}))" };
        self.group_filter.as_deref().unwrap_or(default).replace("{dn}", &ldap_escape(dn)).replace("{username}", &ldap_escape(username))
    }

    /// The user's groups when the password is right, `None` when the user or password is wrong,
    /// an error when the directory cannot say.
    pub async fn authenticate(&self, username: &str, password: &str) -> Result<Option<Vec<String>>, String> {
        // An empty password would be an anonymous bind, which succeeds.
        if username.is_empty() || password.is_empty() {
            return Ok(None);
        }
        let e = |e: ldap3::LdapError| e.to_string();
        let (conn, mut ldap) = LdapConnAsync::new(&self.url).await.map_err(e)?;
        ldap3::drive!(conn);
        let service = async |ldap: &mut ldap3::Ldap| match &self.bind_dn {
            Some(dn) => ldap.simple_bind(dn, self.bind_password.as_deref().unwrap_or_default()).await.and_then(|r| r.success()).map(drop).map_err(|e| format!("service bind: {e}")),
            None => Ok(()),
        };
        service(&mut ldap).await?;
        let (found, _) = ldap.search(&self.user_base, Scope::Subtree, &self.user_filter(username), vec!["1.1"]).await.and_then(|r| r.success()).map_err(e)?;
        // Several matches would make the name ambiguous; refuse rather than pick.
        let [entry] = &found[..] else { return Ok(None) };
        let dn = SearchEntry::construct(entry.clone()).dn;
        let bound = ldap.simple_bind(&dn, password).await.map_err(e)?;
        if bound.rc == INVALID_CREDENTIALS {
            return Ok(None);
        }
        bound.success().map_err(e)?;
        let mut groups = vec![];
        if let Some(base) = &self.group_base {
            service(&mut ldap).await?;
            let attr = self.group_name_attr.as_str();
            let (entries, _) = ldap.search(base, Scope::Subtree, &self.group_filter(&dn, username), vec![attr]).await.and_then(|r| r.success()).map_err(e)?;
            groups = entries.into_iter().filter_map(|g| SearchEntry::construct(g).attrs.remove(attr)?.into_iter().next()).collect();
            groups.sort();
        }
        let _ = ldap.unbind().await;
        Ok(Some(groups))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters_escape_what_the_user_typed() {
        let cfg: LdapConfig = toml::from_str("url = \"ldap://x\"\nuser_base = \"dc=x\"").unwrap();
        assert_eq!(cfg.user_filter("a*)(uid=*"), "(uid=a\\2a\\29\\28uid=\\2a)");
        assert_eq!(cfg.group_filter("cn=a,dc=x", "a"), "(|(member=cn=a,dc=x)(uniqueMember=cn=a,dc=x)(memberUid=a))");
        let ad = LdapConfig { active_directory: true, ..cfg };
        assert_eq!(ad.user_filter("amy"), "(&(objectClass=user)(sAMAccountName=amy))");
        assert!(ad.group_filter("cn=a", "a").contains("1.2.840.113556.1.4.1941"));
    }
}

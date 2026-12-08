//! Role-based access: a role grants actions on resources, in some clusters, to some subjects.

use serde::Deserialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Resource {
    ApplicationConfig,
    ClusterConfig,
    Topic,
    Consumer,
    Schema,
    Connect,
    Connector,
    Ksql,
    Acl,
    Audit,
    ClientQuota,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    View,
    Create,
    Edit,
    Delete,
    MessagesRead,
    MessagesProduce,
    MessagesDelete,
    ResetOffsets,
    Operate,
    Execute,
}

impl Action {
    const ALL: [(Action, &'static str); 10] = [
        (Action::View, "view"),
        (Action::Create, "create"),
        (Action::Edit, "edit"),
        (Action::Delete, "delete"),
        (Action::MessagesRead, "messages_read"),
        (Action::MessagesProduce, "messages_produce"),
        (Action::MessagesDelete, "messages_delete"),
        (Action::ResetOffsets, "reset_offsets"),
        (Action::Operate, "operate"),
        (Action::Execute, "execute"),
    ];

    pub fn as_str(self) -> &'static str {
        Self::ALL.iter().find(|(a, _)| *a == self).map_or("", |(_, s)| s)
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct Role {
    pub name: String,
    /// `user:<name>`
    pub subjects: Vec<String>,
    /// Cluster names, or `*`.
    pub clusters: Vec<String>,
    #[serde(default)]
    pub permissions: Vec<Permission>,
    /// When the role stops applying, in UTC: `2026-12-31T00:00:00Z`. For access that is meant to lapse.
    pub expires: Option<String>,
}

/// Epoch seconds of `YYYY-MM-DDTHH:MM:SSZ`.
pub fn instant(s: &str) -> Option<u64> {
    let b = s.as_bytes();
    if b.len() != 20 || [(4, b'-'), (7, b'-'), (10, b'T'), (13, b':'), (16, b':'), (19, b'Z')].iter().any(|(i, c)| b[*i] != *c) {
        return None;
    }
    let n = |r: std::ops::Range<usize>| s.get(r)?.parse::<i64>().ok();
    let (y, m, d, h, min, sec) = (n(0..4)?, n(5..7)?, n(8..10)?, n(11..13)?, n(14..16)?, n(17..19)?);
    if !(1..=12).contains(&m) || !(1..=31).contains(&d) || h > 23 || min > 59 || sec > 59 {
        return None;
    }
    // Days since 1970-01-01, counting years from March so the leap day comes last.
    let y = if m <= 2 { y - 1 } else { y };
    let (era, year) = (y.div_euclid(400), y.rem_euclid(400));
    let day = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let days = era * 146_097 + year * 365 + year / 4 - year / 100 + day - 719_468;
    u64::try_from(days * 86_400 + h * 3600 + min * 60 + sec).ok()
}

#[derive(Debug, Clone, Deserialize)]
pub struct Permission {
    pub resource: Resource,
    /// Action names, or `*`.
    pub actions: Vec<String>,
    /// Resource name glob; `*` matches any run of characters.
    #[serde(default = "any")]
    pub pattern: String,
}

fn any() -> String {
    "*".into()
}

impl Role {
    pub fn validate(&self) -> anyhow::Result<()> {
        for p in &self.permissions {
            for a in &p.actions {
                if a != "*" && !Action::ALL.iter().any(|(_, s)| s == a) {
                    anyhow::bail!("role {}: unknown action {a:?}", self.name);
                }
            }
        }
        if let Some(e) = &self.expires {
            anyhow::ensure!(instant(e).is_some(), "role {}: expires {e:?} is not a UTC time like 2026-12-31T00:00:00Z", self.name);
        }
        Ok(())
    }

    fn applies(&self, subject: &str, cluster: &str) -> bool {
        let live = self.expires.as_deref().is_none_or(|e| instant(e).is_some_and(|t| t > crate::auth::now()));
        live && self.subjects.iter().any(|s| s == subject) && self.clusters.iter().any(|c| c == "*" || c == cluster)
    }
}

pub fn glob(pattern: &str, s: &str) -> bool {
    let mut parts = pattern.split('*');
    let first = parts.next().unwrap_or("");
    let Some(mut rest) = s.strip_prefix(first) else { return false };
    let mut parts: Vec<&str> = parts.collect();
    let Some(last) = parts.pop() else { return rest.is_empty() };
    for part in parts {
        match rest.find(part) {
            Some(i) => rest = &rest[i + part.len()..],
            None => return false,
        }
    }
    rest.ends_with(last)
}

#[derive(Default)]
pub struct Rbac {
    roles: Vec<Role>,
}

impl Rbac {
    pub fn new(roles: Vec<Role>) -> Self {
        Self { roles }
    }

    /// A cluster is visible to anyone holding a role in it.
    pub fn sees_cluster(&self, subject: &str, cluster: &str) -> bool {
        self.roles.iter().any(|r| r.applies(subject, cluster))
    }

    fn permissions<'a>(&'a self, subject: &'a str, cluster: &'a str, resource: Resource) -> impl Iterator<Item = &'a Permission> {
        self.roles.iter().filter(move |r| r.applies(subject, cluster)).flat_map(|r| &r.permissions).filter(move |p| p.resource == resource)
    }

    pub fn allowed(&self, subject: &str, cluster: &str, resource: Resource, action: Action, name: &str) -> bool {
        self.permissions(subject, cluster, resource).any(|p| p.actions.iter().any(|a| a == "*" || a == action.as_str()) && glob(&p.pattern, name))
    }

    /// Whether one permission gives the action on every name of the resource.
    pub fn covers_all(&self, subject: &str, cluster: &str, resource: Resource, action: Action) -> bool {
        let every = |p: &str| !p.is_empty() && p.bytes().all(|b| b == b'*');
        self.permissions(subject, cluster, resource).any(|p| p.actions.iter().any(|a| a == "*" || a == action.as_str()) && every(&p.pattern))
    }

    /// Whether the subject may change anything of the resource's kind, whatever its name.
    pub fn changes(&self, subject: &str, cluster: &str, resource: Resource) -> bool {
        self.permissions(subject, cluster, resource).any(|p| p.actions.iter().any(|a| !matches!(a.as_str(), "view" | "messages_read")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn glob_matches() {
        for (p, s, want) in [
            ("*", "", true),
            ("*", "orders", true),
            ("orders", "orders", true),
            ("orders", "orders-dlq", false),
            ("orders*", "orders-dlq", true),
            ("*-dlq", "orders-dlq", true),
            ("*-dlq", "orders", false),
            ("a*b*c", "a-b-c", true),
            ("a*b*c", "a-c-b", false),
            ("a*a", "a", false),
            ("", "", true),
            ("", "x", false),
        ] {
            assert_eq!(glob(p, s), want, "{p:?} vs {s:?}");
        }
    }

    fn rbac() -> Rbac {
        let roles: Vec<Role> = toml::from_str::<toml::Table>(
            r#"
            [[roles]]
            name = "viewer"
            subjects = ["user:bob"]
            clusters = ["prod"]
            [[roles.permissions]]
            resource = "topic"
            actions = ["view"]
            pattern = "orders*"
            [[roles]]
            name = "admin"
            subjects = ["user:amy"]
            clusters = ["*"]
            [[roles.permissions]]
            resource = "topic"
            actions = ["*"]
            "#,
        )
        .unwrap()["roles"]
            .clone()
            .try_into()
            .unwrap();
        Rbac::new(roles)
    }

    #[test]
    fn scoped_by_subject_cluster_action_and_name() {
        let r = rbac();
        let t = Resource::Topic;
        assert!(r.allowed("user:bob", "prod", t, Action::View, "orders-eu"));
        assert!(!r.allowed("user:bob", "prod", t, Action::View, "payments"));
        assert!(!r.allowed("user:bob", "prod", t, Action::MessagesRead, "orders-eu"));
        assert!(!r.allowed("user:bob", "dev", t, Action::View, "orders-eu"));
        assert!(!r.allowed("user:bob", "prod", Resource::Consumer, Action::View, "orders-eu"));
        assert!(r.allowed("user:amy", "dev", t, Action::Delete, "anything"));
        assert!(!r.allowed("user:eve", "prod", t, Action::View, "orders"));
        assert!(r.sees_cluster("user:bob", "prod"));
        assert!(!r.sees_cluster("user:bob", "dev"));
        assert!(r.covers_all("user:amy", "prod", t, Action::View) && !r.covers_all("user:bob", "prod", t, Action::View));
        assert!(r.changes("user:amy", "prod", t) && !r.changes("user:bob", "prod", t) && !r.changes("user:amy", "prod", Resource::Acl));
    }

    #[test]
    fn rejects_unknown_action() {
        let role =
            Role { name: "x".into(), subjects: vec![], clusters: vec![], permissions: vec![Permission { resource: Resource::Topic, actions: vec!["veiw".into()], pattern: any() }], expires: None };
        assert!(role.validate().is_err());
    }

    #[test]
    fn a_role_past_its_expiry_grants_nothing() {
        assert_eq!(instant("1970-01-02T00:00:01Z"), Some(86_401));
        assert_eq!(instant("2024-02-29T12:00:00Z"), Some(1_709_208_000));
        assert_eq!(instant("2024-02-29 12:00:00"), None);
        let role = |expires: &str| Role { name: "temp".into(), subjects: vec!["user:bob".into()], clusters: vec!["*".into()], permissions: vec![], expires: Some(expires.into()) };
        assert!(Rbac::new(vec![role("2999-01-01T00:00:00Z")]).sees_cluster("user:bob", "prod"));
        assert!(!Rbac::new(vec![role("2020-01-01T00:00:00Z")]).sees_cluster("user:bob", "prod"));
        assert!(role("next week").validate().is_err());
    }
}

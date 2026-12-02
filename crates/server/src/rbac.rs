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
        Ok(())
    }

    fn applies(&self, subject: &str, cluster: &str) -> bool {
        self.subjects.iter().any(|s| s == subject) && self.clusters.iter().any(|c| c == "*" || c == cluster)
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

    pub fn allowed(&self, subject: &str, cluster: &str, resource: Resource, action: Action, name: &str) -> bool {
        self.roles.iter().filter(|r| r.applies(subject, cluster)).flat_map(|r| &r.permissions).any(|p| {
            p.resource == resource && p.actions.iter().any(|a| a == "*" || a == action.as_str()) && glob(&p.pattern, name)
        })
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
    }

    #[test]
    fn rejects_unknown_action() {
        let role = Role {
            name: "x".into(),
            subjects: vec![],
            clusters: vec![],
            permissions: vec![Permission { resource: Resource::Topic, actions: vec!["veiw".into()], pattern: any() }],
        };
        assert!(role.validate().is_err());
    }
}

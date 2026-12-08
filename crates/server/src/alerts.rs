//! Alert rules: conditions looked at on every stats round, and reported to a webhook when they
//! start and when they stop holding.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::rbac::glob;
use crate::stats::Sample;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
#[schemars(rename = "AlertKind")]
pub enum Kind {
    /// A group's lag is above the threshold.
    GroupLag,
    /// More replicas than the threshold are out of sync.
    UnderReplicated,
    /// More partitions than the threshold have no leader.
    OfflinePartitions,
    /// Fewer brokers than the threshold are up.
    BrokersBelow,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Format {
    /// `{"text": "..."}`, which Slack, Teams and Mattermost incoming webhooks take.
    #[default]
    Text,
    /// The alert as an object: rule, cluster, subject, value, threshold, state, ts.
    Json,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rule {
    pub name: String,
    pub cluster: String,
    pub kind: Kind,
    /// For `group_lag`: a glob of group names; every group when absent.
    pub group: Option<String>,
    #[serde(default)]
    pub threshold: i64,
    pub webhook: Option<String>,
    #[serde(default)]
    pub format: Format,
}

pub fn validate(rules: &[Rule], known: impl Fn(&str) -> bool) -> anyhow::Result<()> {
    for (i, r) in rules.iter().enumerate() {
        anyhow::ensure!(known(&r.cluster), "alert {:?}: no cluster named {:?}", r.name, r.cluster);
        anyhow::ensure!(!rules[..i].iter().any(|o| o.name == r.name), "alert {:?} is defined twice", r.name);
        anyhow::ensure!(r.group.is_none() || r.kind == Kind::GroupLag, "alert {:?}: group only goes with kind = \"group_lag\"", r.name);
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Serialize, schemars::JsonSchema)]
pub struct Firing {
    /// The group, for `group_lag`; empty for the cluster-wide kinds.
    pub subject: String,
    pub value: i64,
    /// Epoch milliseconds.
    pub since: u64,
}

#[derive(Serialize, schemars::JsonSchema)]
#[schemars(rename = "AlertRule")]
pub struct RuleState {
    pub name: String,
    pub cluster: String,
    pub kind: Kind,
    pub group: Option<String>,
    pub threshold: i64,
    /// Whether changes are sent anywhere.
    pub webhook: bool,
    pub firing: Vec<Firing>,
}

/// A rule that started (`firing`) or stopped holding for a subject.
#[derive(Debug, PartialEq)]
pub struct Change {
    rule: usize,
    firing: bool,
    subject: String,
    value: i64,
}

#[derive(Default)]
pub struct Alerts {
    rules: Vec<Rule>,
    /// By rule name and subject.
    firing: Mutex<HashMap<(String, String), Firing>>,
}

impl Alerts {
    pub fn new(rules: Vec<Rule>) -> Self {
        Self { rules, firing: Mutex::default() }
    }

    /// Keeps what was firing under the rules that still exist.
    pub fn adopt(&self, old: &Alerts) {
        let before = old.firing.lock().unwrap_or_else(|e| e.into_inner()).clone();
        self.firing.lock().unwrap_or_else(|e| e.into_inner()).extend(before.into_iter().filter(|((rule, _), _)| self.rules.iter().any(|r| r.name == *rule)));
    }

    /// Looks at one round of a cluster. Without `lags` the group rules are left as they were.
    pub fn check(&self, cluster: &str, s: &Sample, lags: Option<&HashMap<String, i64>>) -> Vec<Change> {
        let mut firing = self.firing.lock().unwrap_or_else(|e| e.into_inner());
        let mut changes = vec![];
        for (i, r) in self.rules.iter().enumerate().filter(|(_, r)| r.cluster == cluster) {
            let seen: Vec<(String, i64)> = match r.kind {
                Kind::GroupLag => match lags {
                    Some(lags) => lags.iter().filter(|(g, _)| r.group.as_deref().is_none_or(|p| glob(p, g))).map(|(g, l)| (g.clone(), *l)).collect(),
                    None => continue,
                },
                Kind::UnderReplicated => vec![(String::new(), s.out_of_sync_replicas as i64)],
                Kind::OfflinePartitions => vec![(String::new(), s.offline_partitions as i64)],
                Kind::BrokersBelow => vec![(String::new(), s.brokers as i64)],
            };
            let holds = |v: i64| if r.kind == Kind::BrokersBelow { v < r.threshold } else { v > r.threshold };
            // A subject that is gone, such as a deleted group, no longer fires.
            let gone: Vec<String> = firing.keys().filter(|(rule, subject)| *rule == r.name && !seen.iter().any(|(s, _)| s == subject)).map(|(_, s)| s.clone()).collect();
            for (subject, value) in seen.into_iter().chain(gone.into_iter().map(|s| (s, r.threshold))) {
                let key = (r.name.clone(), subject.clone());
                match (holds(value), firing.get_mut(&key)) {
                    (true, Some(f)) => f.value = value,
                    (true, None) => {
                        firing.insert(key, Firing { subject: subject.clone(), value, since: s.ts });
                        changes.push(Change { rule: i, firing: true, subject, value });
                    }
                    (false, Some(_)) => {
                        firing.remove(&key);
                        changes.push(Change { rule: i, firing: false, subject, value });
                    }
                    (false, None) => {}
                }
            }
        }
        changes
    }

    /// Posts each change to its rule's webhook, without holding the round up.
    pub fn send(&self, changes: Vec<Change>, ts: u64) {
        for c in changes {
            let r = &self.rules[c.rule];
            let state = if c.firing { "firing" } else { "resolved" };
            let what = match r.kind {
                Kind::GroupLag => format!("lag of group {}", c.subject),
                Kind::UnderReplicated => "out-of-sync replicas".into(),
                Kind::OfflinePartitions => "offline partitions".into(),
                Kind::BrokersBelow => "brokers".into(),
            };
            let text = format!("[{}] {}: {what} on {} is {} (threshold {})", state.to_uppercase(), r.name, r.cluster, c.value, r.threshold);
            tracing::info!(target: "alerts", "{text}");
            let Some(url) = r.webhook.clone() else { continue };
            let body = match r.format {
                Format::Text => json!({ "text": text }),
                Format::Json => json!({ "rule": r.name, "cluster": r.cluster, "kind": r.kind, "subject": c.subject, "value": c.value, "threshold": r.threshold, "state": state, "ts": ts }),
            };
            let rule = r.name.clone();
            tokio::spawn(async move {
                let http = reqwest::Client::builder().timeout(Duration::from_secs(10)).build().unwrap_or_default();
                if let Err(e) = http.post(&url).json(&body).send().await.and_then(|r| r.error_for_status()) {
                    tracing::warn!(target: "alerts", "alert {rule}: webhook: {e}");
                }
            });
        }
    }

    /// `group`: whether the caller may see a group of a cluster; what fires for other groups is left out.
    pub fn report(&self, sees: impl Fn(&str) -> bool, group: impl Fn(&str, &str) -> bool) -> Vec<RuleState> {
        let firing = self.firing.lock().unwrap_or_else(|e| e.into_inner());
        let of = |r: &Rule| {
            let mut list: Vec<Firing> = firing.iter().filter(|((rule, _), f)| *rule == r.name && (r.kind != Kind::GroupLag || group(&r.cluster, &f.subject))).map(|(_, f)| f.clone()).collect();
            list.sort_by(|a, b| a.subject.cmp(&b.subject));
            list
        };
        let state =
            |r: &Rule| RuleState { name: r.name.clone(), cluster: r.cluster.clone(), kind: r.kind, group: r.group.clone(), threshold: r.threshold, webhook: r.webhook.is_some(), firing: of(r) };
        self.rules.iter().filter(|r| sees(&r.cluster)).map(state).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rule(name: &str, kind: Kind, threshold: i64) -> Rule {
        Rule { name: name.into(), cluster: "prod".into(), kind, group: Some("billing*".into()), threshold, webhook: None, format: Format::Text }
    }

    #[test]
    fn a_rule_reports_when_it_starts_and_stops_holding() {
        let alerts = Alerts::new(vec![rule("lag", Kind::GroupLag, 100), rule("brokers", Kind::BrokersBelow, 3)]);
        let lags = |billing: i64| HashMap::from([("billing-eu".to_string(), billing), ("other".to_string(), 9999)]);
        let round = |ts, brokers, billing: Option<i64>| alerts.check("prod", &Sample { ts, brokers, ..Default::default() }, billing.map(lags).as_ref());
        let change = |rule, firing, subject: &str, value| Change { rule, firing, subject: subject.into(), value };

        assert_eq!(round(1, 3, Some(50)), []);
        assert_eq!(round(2, 2, Some(500)), [change(0, true, "billing-eu", 500), change(1, true, "", 2)]);
        // Still holding: nothing new to say. A round without lags leaves the group rule alone.
        assert_eq!(round(3, 2, Some(700)), []);
        assert_eq!(round(4, 2, None), []);
        assert_eq!(alerts.report(|_| true, |_, _| true)[0].firing, [Firing { subject: "billing-eu".into(), value: 700, since: 2 }]);
        assert_eq!((alerts.report(|_| true, |_, _| false)[0].firing.len(), alerts.report(|_| true, |_, _| false)[1].firing.len()), (0, 1), "a group the caller may not see is left out");
        assert_eq!(round(5, 3, Some(10)), [change(0, false, "billing-eu", 10), change(1, false, "", 3)]);
        assert!(alerts.check("dev", &Sample::default(), None).is_empty());
        assert!(alerts.report(|c| c == "dev", |_, _| true).is_empty());
    }

    #[test]
    fn rules_name_a_known_cluster_once() {
        let rules = [rule("a", Kind::GroupLag, 0), rule("a", Kind::GroupLag, 0)];
        assert!(validate(&rules[..1], |c| c == "prod").is_ok());
        assert!(validate(&rules, |c| c == "prod").is_err());
        assert!(validate(&rules[..1], |_| false).is_err());
        assert!(validate(&[rule("b", Kind::BrokersBelow, 3)], |_| true).is_err(), "group with a cluster-wide kind");
    }
}

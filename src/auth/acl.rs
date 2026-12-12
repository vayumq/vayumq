// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 VayuMQ authors

//! Kafka ACLs: matching (StandardAuthorizerData.authorize / findResult) and bindings filters
//! (ResourcePatternFilter / AccessControlEntryFilter.matches), from
//! reference/kafka/metadata/src/main/java/org/apache/kafka/metadata/authorizer/ and
//! clients/src/main/java/org/apache/kafka/common/{acl,resource}/.

use std::sync::{Arc, RwLock};

use serde::{Deserialize, Serialize};

use super::{Authorizer, Config};

// org.apache.kafka.common.resource.ResourceType
pub const ANY: i8 = 1;
pub const TOPIC: i8 = 2;
pub const GROUP: i8 = 3;
pub const CLUSTER: i8 = 4;
pub const TRANSACTIONAL_ID: i8 = 5;
// PatternType
pub const MATCH: i8 = 2;
pub const LITERAL: i8 = 3;
pub const PREFIXED: i8 = 4;
// AclOperation
pub const ALL: i8 = 2;
pub const READ: i8 = 3;
pub const WRITE: i8 = 4;
pub const CREATE: i8 = 5;
pub const DELETE: i8 = 6;
pub const ALTER: i8 = 7;
pub const DESCRIBE: i8 = 8;
pub const CLUSTER_ACTION: i8 = 9;
pub const DESCRIBE_CONFIGS: i8 = 10;
pub const ALTER_CONFIGS: i8 = 11;
pub const IDEMPOTENT_WRITE: i8 = 12;
// AclPermissionType
pub const DENY: i8 = 2;
pub const ALLOW: i8 = 3;

pub const CLUSTER_NAME: &str = "kafka-cluster";
pub const WILDCARD: &str = "*";
pub const WILDCARD_PRINCIPAL: &str = "User:*";

/// One ACL binding, persisted as is.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Acl {
    pub resource_type: i8,
    pub name: String,
    pub pattern: i8,
    pub principal: String,
    pub host: String,
    pub operation: i8,
    pub permission: i8,
}

impl Acl {
    fn covers(&self, name: &str) -> bool {
        match self.pattern {
            LITERAL => self.name == name || self.name == WILDCARD,
            PREFIXED => name.starts_with(&self.name),
            _ => false,
        }
    }

    /// StandardAuthorizerData.findResult: None if this ACL does not apply to the action.
    /// ALLOW of READ/WRITE/DELETE/ALTER implies DESCRIBE, ALLOW of ALTER_CONFIGS implies
    /// DESCRIBE_CONFIGS; a DENY only denies the operation it names (or ALL).
    fn result(&self, principal: &str, host: &str, op: i8) -> Option<bool> {
        if self.principal != principal && self.principal != WILDCARD_PRINCIPAL {
            return None;
        }
        if self.host != WILDCARD && self.host != host {
            return None;
        }
        let applies = self.operation == ALL
            || self.operation == op
            || (self.permission == ALLOW
                && match op {
                    DESCRIBE => matches!(self.operation, READ | WRITE | DELETE | ALTER),
                    DESCRIBE_CONFIGS => self.operation == ALTER_CONFIGS,
                    _ => false,
                });
        applies.then_some(self.permission == ALLOW)
    }
}

/// StandardAuthorizerData: the same live ACL image that admin requests and Raft update.
pub(super) struct StandardAuthorizer {
    enabled: bool,
    super_users: Vec<String>,
    allow_if_no_acl: bool,
    acls: Arc<RwLock<Vec<Acl>>>,
}

impl StandardAuthorizer {
    pub(super) fn new(cfg: &Config, acls: Arc<RwLock<Vec<Acl>>>) -> Self {
        Self {
            enabled: cfg.authorizer,
            super_users: cfg.super_users.clone(),
            allow_if_no_acl: cfg.allow_if_no_acl,
            acls,
        }
    }
}

impl Authorizer for StandardAuthorizer {
    fn authorize(&self, principal: Option<&str>, host: &str, op: i8, resource_type: i8, name: Option<&str>) -> bool {
        // The console's no-login mode predates ACLs. Kafka anonymous sessions have a named principal.
        let Some(principal) = principal else { return true };
        if !self.enabled || self.super_users.iter().any(|u| u == principal) {
            return true;
        }
        let acls = self.acls.read().unwrap();
        match name {
            Some(name) => authorize(&acls, principal, host, op, resource_type, name, self.allow_if_no_acl),
            None => authorize_any(&acls, principal, host, op, resource_type, self.allow_if_no_acl),
        }
    }
}

/// Is `principal` from `host` allowed `op` on (resource_type, name)? Super users are
/// handled by the caller. DENY wins; with no ACL at all on the resource the answer is
/// `allow_if_no_acl` (allow.everyone.if.no.acl.found), otherwise deny.
// Limit: linear scan over all ACLs per check (Kafka keeps a sorted index); fine for
// thousands of ACLs, index by (type, name) if ACL counts grow large.
fn authorize(
    acls: &[Acl],
    principal: &str,
    host: &str,
    op: i8,
    resource_type: i8,
    name: &str,
    allow_if_no_acl: bool,
) -> bool {
    let mut any = false;
    let mut allowed = false;
    for a in acls.iter().filter(|a| a.resource_type == resource_type && a.covers(name)) {
        any = true;
        match a.result(principal, host, op) {
            Some(false) => return false,
            Some(true) => allowed = true,
            None => {}
        }
    }
    allowed || (!any && allow_if_no_acl)
}

/// AuthorizerUtils / StandardAuthorizer.authorizeByResourceType, simplified: some ALLOW for
/// `op` on any resource of the type that is not cancelled by a DENY on the wildcard.
// Limit: ignores DENY on prefixes/literals (Kafka subtracts those); only used for the
// idempotent-producer fallback (InitProducerId without IDEMPOTENT_WRITE).
fn authorize_any(acls: &[Acl], principal: &str, host: &str, op: i8, resource_type: i8, allow_if_no_acl: bool) -> bool {
    let of_type: Vec<&Acl> = acls.iter().filter(|a| a.resource_type == resource_type).collect();
    if of_type.is_empty() {
        return allow_if_no_acl;
    }
    let hit = |perm: i8| of_type.iter().any(|a| a.permission == perm && a.result(principal, host, op).is_some());
    let wildcard_deny = of_type.iter().any(|a| {
        a.permission == DENY
            && a.pattern == LITERAL
            && a.name == WILDCARD
            && a.result(principal, host, op) == Some(false)
    });
    hit(ALLOW) && !wildcard_deny
}

/// A DescribeAcls / DeleteAcls filter (AclBindingFilter). `None` strings mean "any".
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Filter {
    pub resource_type: i8,
    pub name: Option<String>,
    pub pattern: i8,
    pub principal: Option<String>,
    pub host: Option<String>,
    pub operation: i8,
    pub permission: i8,
}

impl Filter {
    /// ResourcePatternFilter.matches + AccessControlEntryFilter.matches.
    pub fn matches(&self, a: &Acl) -> bool {
        if self.resource_type != ANY && self.resource_type != a.resource_type {
            return false;
        }
        if !matches!(self.pattern, ANY | MATCH) && self.pattern != a.pattern {
            return false;
        }
        let name_ok = match &self.name {
            None => true,
            Some(n) if self.pattern == ANY || self.pattern == a.pattern => *n == a.name,
            Some(n) => match a.pattern {
                LITERAL => *n == a.name || a.name == WILDCARD,
                PREFIXED => n.starts_with(&a.name),
                _ => false,
            },
        };
        name_ok
            && self.principal.as_ref().is_none_or(|p| *p == a.principal)
            && self.host.as_ref().is_none_or(|h| *h == a.host)
            && (self.operation == ANY || self.operation == a.operation)
            && (self.permission == ANY || self.permission == a.permission)
    }
}

/// CreateAcls validation (AclApis.handleCreateAcls + AclControlManager.validateNewAcl).
pub fn validate(a: &Acl) -> Result<(), String> {
    if !matches!(a.resource_type, TOPIC | GROUP | CLUSTER | TRANSACTIONAL_ID) {
        return Err(format!("unsupported resource type {}", a.resource_type));
    }
    if !matches!(a.pattern, LITERAL | PREFIXED) {
        return Err("pattern type must be LITERAL or PREFIXED".into());
    }
    if a.resource_type == CLUSTER && a.name != CLUSTER_NAME {
        return Err(format!("The only valid name for the CLUSTER resource is {CLUSTER_NAME}"));
    }
    if a.name.is_empty() {
        return Err("Invalid empty resource name".into());
    }
    if !(ALL..=IDEMPOTENT_WRITE).contains(&a.operation) {
        return Err(format!("invalid operation {}", a.operation));
    }
    if !matches!(a.permission, ALLOW | DENY) {
        return Err("permission type must be ALLOW or DENY".into());
    }
    match a.principal.split_once(':') {
        Some((t, n)) if !t.is_empty() && !n.is_empty() => Ok(()),
        _ => Err(format!(
            "Could not parse principal from `{}` (no colon is present separating the principal type from the principal name)",
            a.principal
        )),
    }
}

pub fn op_name(op: i8) -> &'static str {
    [
        "UNKNOWN",
        "ANY",
        "ALL",
        "READ",
        "WRITE",
        "CREATE",
        "DELETE",
        "ALTER",
        "DESCRIBE",
        "CLUSTER_ACTION",
        "DESCRIBE_CONFIGS",
        "ALTER_CONFIGS",
        "IDEMPOTENT_WRITE",
    ]
    .get(op as usize)
    .copied()
    .unwrap_or("UNKNOWN")
}

pub fn op_from_name(s: &str) -> Option<i8> {
    (ALL..=IDEMPOTENT_WRITE)
        .find(|o| op_name(*o).eq_ignore_ascii_case(&s.replace(['-', ' '], "_")))
        .or_else(|| (s.eq_ignore_ascii_case("describeconfigs")).then_some(DESCRIBE_CONFIGS))
        .or_else(|| (s.eq_ignore_ascii_case("alterconfigs")).then_some(ALTER_CONFIGS))
        .or_else(|| (s.eq_ignore_ascii_case("idempotentwrite")).then_some(IDEMPOTENT_WRITE))
        .or_else(|| (s.eq_ignore_ascii_case("clusteraction")).then_some(CLUSTER_ACTION))
}

pub fn type_name(t: i8) -> &'static str {
    ["UNKNOWN", "ANY", "TOPIC", "GROUP", "CLUSTER", "TRANSACTIONAL_ID", "DELEGATION_TOKEN", "USER"]
        .get(t as usize)
        .copied()
        .unwrap_or("UNKNOWN")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn acl(rt: i8, name: &str, pattern: i8, principal: &str, op: i8, perm: i8) -> Acl {
        Acl {
            resource_type: rt,
            name: name.into(),
            pattern,
            principal: principal.into(),
            host: "*".into(),
            operation: op,
            permission: perm,
        }
    }

    #[test]
    fn literal_prefix_wildcard_and_deny_wins() {
        let acls = vec![
            acl(TOPIC, "orders", LITERAL, "User:alice", READ, ALLOW),
            acl(TOPIC, "pay-", PREFIXED, "User:alice", WRITE, ALLOW),
            acl(TOPIC, "pay-secret", LITERAL, "User:alice", WRITE, DENY),
            acl(TOPIC, "*", LITERAL, "User:bob", READ, ALLOW),
            acl(GROUP, "*", LITERAL, "User:*", READ, ALLOW),
        ];
        let az = |p: &str, op, rt, n: &str| authorize(&acls, p, "10.0.0.1", op, rt, n, false);
        assert!(az("User:alice", READ, TOPIC, "orders"));
        assert!(!az("User:alice", READ, TOPIC, "orders2")); // literal is exact
        assert!(!az("User:alice", WRITE, TOPIC, "orders"));
        assert!(az("User:alice", WRITE, TOPIC, "pay-in"));
        assert!(!az("User:alice", WRITE, TOPIC, "pay-secret")); // DENY wins over the prefix ALLOW
        assert!(!az("User:alice", WRITE, TOPIC, "pay")); // prefix is "pay-"
        assert!(az("User:bob", READ, TOPIC, "anything")); // literal "*"
        assert!(az("User:carol", READ, GROUP, "g1")); // User:* principal
        assert!(!az("User:carol", READ, TOPIC, "orders"));
        // No ACL on the resource at all: allow.everyone.if.no.acl.found decides.
        assert!(!az("User:carol", READ, TRANSACTIONAL_ID, "t"));
        assert!(authorize(&acls, "User:carol", "h", READ, TRANSACTIONAL_ID, "t", true));
        // But an ACL for someone else on the resource means deny, even with that flag.
        assert!(!authorize(&acls, "User:carol", "h", READ, TOPIC, "orders", true));
    }

    #[test]
    fn implied_operations() {
        let acls = vec![
            acl(TOPIC, "t", LITERAL, "User:a", WRITE, ALLOW),
            acl(TOPIC, "c", LITERAL, "User:a", ALTER_CONFIGS, ALLOW),
            acl(TOPIC, "all", LITERAL, "User:a", ALL, ALLOW),
            acl(TOPIC, "d", LITERAL, "User:a", READ, ALLOW),
            acl(TOPIC, "d", LITERAL, "User:a", READ, DENY),
            acl(TOPIC, "x", LITERAL, "User:a", DESCRIBE, ALLOW),
            acl(TOPIC, "x", LITERAL, "User:a", READ, DENY),
        ];
        let az = |op, n: &str| authorize(&acls, "User:a", "h", op, TOPIC, n, false);
        assert!(az(DESCRIBE, "t")); // WRITE implies DESCRIBE
        assert!(!az(READ, "t"));
        assert!(az(DESCRIBE_CONFIGS, "c"));
        assert!(!az(DESCRIBE, "c"));
        assert!(az(DELETE, "all") && az(DESCRIBE, "all"));
        assert!(!az(READ, "d"));
        assert!(az(DESCRIBE, "d")); // ALLOW READ implies DESCRIBE; the DENY READ only denies READ
        assert!(az(DESCRIBE, "x")); // a DENY READ does not deny DESCRIBE
        assert!(!az(READ, "x"));
    }

    #[test]
    fn host_match_and_filters() {
        let mut a = acl(TOPIC, "t", LITERAL, "User:a", READ, ALLOW);
        a.host = "10.0.0.1".into();
        assert!(authorize(std::slice::from_ref(&a), "User:a", "10.0.0.1", READ, TOPIC, "t", false));
        assert!(!authorize(std::slice::from_ref(&a), "User:a", "10.0.0.2", READ, TOPIC, "t", false));
        let p = acl(TOPIC, "fo", PREFIXED, "User:a", READ, ALLOW);
        let w = acl(TOPIC, "*", LITERAL, "User:a", READ, ALLOW);
        let f = |name: Option<&str>, pattern| Filter {
            resource_type: ANY,
            name: name.map(String::from),
            pattern,
            principal: None,
            host: None,
            operation: ANY,
            permission: ANY,
        };
        // MATCH: everything that affects topic "foo".
        assert!(f(Some("foo"), MATCH).matches(&p) && f(Some("foo"), MATCH).matches(&w));
        assert!(!f(Some("bar"), MATCH).matches(&p));
        // LITERAL/ANY with a name: exact pattern name only.
        assert!(!f(Some("foo"), LITERAL).matches(&w) && f(Some("*"), LITERAL).matches(&w));
        assert!(f(Some("fo"), ANY).matches(&p) && !f(Some("foo"), ANY).matches(&p));
        assert!(f(None, PREFIXED).matches(&p) && !f(None, PREFIXED).matches(&w));
    }

    #[test]
    fn idempotent_by_resource_type() {
        let acls = vec![acl(TOPIC, "t-", PREFIXED, "User:a", WRITE, ALLOW)];
        assert!(authorize_any(&acls, "User:a", "h", WRITE, TOPIC, false));
        assert!(!authorize_any(&acls, "User:b", "h", WRITE, TOPIC, false));
        let mut deny = acls.clone();
        deny.push(acl(TOPIC, "*", LITERAL, "User:a", WRITE, DENY));
        assert!(!authorize_any(&deny, "User:a", "h", WRITE, TOPIC, false));
    }

    #[test]
    fn validation_and_names() {
        assert!(validate(&acl(CLUSTER, "kafka-cluster", LITERAL, "User:a", ALTER, ALLOW)).is_ok());
        assert!(validate(&acl(CLUSTER, "x", LITERAL, "User:a", ALTER, ALLOW)).is_err());
        assert!(validate(&acl(TOPIC, "t", LITERAL, "alice", READ, ALLOW)).is_err());
        assert!(validate(&acl(TOPIC, "", LITERAL, "User:a", READ, ALLOW)).is_err());
        assert!(validate(&acl(TOPIC, "t", MATCH, "User:a", READ, ALLOW)).is_err());
        assert_eq!(op_from_name("Read"), Some(READ));
        assert_eq!(op_from_name("DescribeConfigs"), Some(DESCRIBE_CONFIGS));
        assert_eq!(op_from_name("idempotent-write"), Some(IDEMPOTENT_WRITE));
        assert_eq!(op_name(ALTER_CONFIGS), "ALTER_CONFIGS");
    }

    mod props {
        use proptest::prelude::*;

        use super::*;

        /// StandardAuthorizerData.authorize written out step by step from Kafka's source (resource
        /// match, then findResult per ACL, DENY wins, no ACL on the resource -> default).
        fn reference(acls: &[Acl], principal: &str, host: &str, op: i8, rt: i8, name: &str, default: bool) -> bool {
            let on_resource: Vec<&Acl> = acls
                .iter()
                .filter(|a| a.resource_type == rt)
                .filter(|a| match a.pattern {
                    LITERAL => a.name == name || a.name == WILDCARD,
                    PREFIXED => name.len() >= a.name.len() && name[..a.name.len()] == a.name[..],
                    _ => false,
                })
                .collect();
            if on_resource.is_empty() {
                return default;
            }
            let mut verdicts = vec![];
            for a in on_resource {
                if ![principal, WILDCARD_PRINCIPAL].contains(&a.principal.as_str())
                    || (a.host != WILDCARD && a.host != host)
                {
                    continue;
                }
                let implied = match (a.permission, op) {
                    (ALLOW, DESCRIBE) => [DESCRIBE, READ, WRITE, DELETE, ALTER].contains(&a.operation),
                    (ALLOW, DESCRIBE_CONFIGS) => [DESCRIBE_CONFIGS, ALTER_CONFIGS].contains(&a.operation),
                    _ => a.operation == op,
                };
                if a.operation == ALL || implied {
                    verdicts.push(a.permission);
                }
            }
            !verdicts.contains(&DENY) && verdicts.contains(&ALLOW)
        }

        fn arb_acl() -> impl Strategy<Value = Acl> {
            (
                prop::sample::select(vec![TOPIC, GROUP]),
                prop::sample::select(vec!["a", "ab", "abc", "b", "*", ""]),
                prop::sample::select(vec![LITERAL, PREFIXED]),
                prop::sample::select(vec!["User:alice", "User:bob", "User:*"]),
                prop::sample::select(vec!["*", "10.0.0.1", "10.0.0.2"]),
                ALL..=IDEMPOTENT_WRITE,
                prop::sample::select(vec![ALLOW, DENY]),
            )
                .prop_map(|(resource_type, name, pattern, principal, host, operation, permission)| Acl {
                    resource_type,
                    name: name.into(),
                    pattern,
                    principal: principal.into(),
                    host: host.into(),
                    operation,
                    permission,
                })
        }

        proptest! {
            #[test]
            fn authorize_matches_kafka_reference(
                acls in prop::collection::vec(arb_acl(), 0..8),
                name in prop::sample::select(vec!["a", "ab", "abc", "b", "*", "abd"]),
                op in READ..=IDEMPOTENT_WRITE,
                rt in prop::sample::select(vec![TOPIC, GROUP]),
                principal in prop::sample::select(vec!["User:alice", "User:bob", "User:carol"]),
                default in any::<bool>(),
            ) {
                prop_assert_eq!(
                    authorize(&acls, principal, "10.0.0.1", op, rt, name, default),
                    reference(&acls, principal, "10.0.0.1", op, rt, name, default)
                );
            }
        }
    }
}

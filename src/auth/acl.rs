// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Kafka ACLs: matching (StandardAuthorizerData.authorize / findResult), the by-resource-type
//! check (Authorizer.authorizeByResourceType), bindings filters (ResourcePatternFilter /
//! AccessControlEntryFilter.matches) and CreateAcls validation (AclApis.handleCreateAcls,
//! AclControlManager.validateNewAcl), from
//! reference/kafka/metadata/src/main/java/org/apache/kafka/metadata/authorizer/ and
//! clients/src/main/java/org/apache/kafka/common/{acl,resource}/.
//!
//! Hosts match as in StandardAuthorizerData.findResult: `*`, the client's address, or a CIDR
//! range (KIP-1276, CidrUtils.isInRange). An IPv4 client on an IPv6 socket (`::ffff:a.b.c.d`)
//! counts as its IPv4 address, as Java reports it.

use std::collections::HashSet;
use std::net::IpAddr;
use std::sync::{Arc, RwLock};

use serde::{Deserialize, Serialize};

use super::{Authorizer, Config};

// org.apache.kafka.common.resource.ResourceType
pub const ANY: i8 = 1;
pub const TOPIC: i8 = 2;
pub const GROUP: i8 = 3;
pub const CLUSTER: i8 = 4;
pub const TRANSACTIONAL_ID: i8 = 5;
pub const DELEGATION_TOKEN: i8 = 6;
pub const USER: i8 = 7;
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
pub const CREATE_TOKENS: i8 = 13;
pub const DESCRIBE_TOKENS: i8 = 14;
pub const TWO_PHASE_COMMIT: i8 = 15;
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

/// The client address as an IP, IPv4-mapped IPv6 turned into IPv4 (Java's getHostAddress does
/// the same). None if `host` is not an address.
fn client_ip(host: &str) -> Option<IpAddr> {
    host.parse::<IpAddr>().ok().map(|ip| ip.to_canonical())
}

/// `a.b.c.d/n` or `x::y/n` (CidrUtils.validate: SubnetUtils / SubnetUtils6). An IPv4-mapped
/// IPv6 network (`::ffff:a.b.c.d/n`) is invalid there too.
fn parse_cidr(s: &str) -> Option<(IpAddr, u32)> {
    let (addr, len) = s.split_once('/')?;
    if len.is_empty() || len.len() > 3 || !len.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let (ip, len): (IpAddr, u32) = (addr.parse().ok()?, len.parse().ok()?);
    match ip {
        IpAddr::V4(_) if len <= 32 => Some((ip, len)),
        IpAddr::V6(v6) if len <= 128 && v6.to_ipv4_mapped().is_none() => Some((ip, len)),
        _ => None,
    }
}

/// CidrUtils.isInRange: false for a pattern that is not a valid CIDR or of the other family.
fn in_cidr(ip: IpAddr, cidr: &str) -> bool {
    let Some((net, len)) = parse_cidr(cidr) else { return false };
    let same = |a: u128, b: u128, bits: u32| len == 0 || (a ^ b) >> (bits - len) == 0;
    match (net, ip) {
        (IpAddr::V4(n), IpAddr::V4(h)) => same(u32::from(n).into(), u32::from(h).into(), 32),
        (IpAddr::V6(n), IpAddr::V6(h)) => same(n.into(), h.into(), 128),
        _ => false,
    }
}

/// StandardAuthorizerData.findResult host check: `*`, the same address, or inside the CIDR.
// Limit: addresses compare as addresses, so `::1` and `0:0:0:0:0:0:0:1` are the same host
// (Kafka compares strings, and Java prints the long form).
fn host_matches(acl_host: &str, host: &str, ip: Option<IpAddr>) -> bool {
    acl_host == WILDCARD
        || acl_host == host
        || ip.is_some_and(|ip| acl_host.parse::<IpAddr>().is_ok_and(|a| a == ip) || in_cidr(ip, acl_host))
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
    fn result(&self, principal: &str, host: &str, ip: Option<IpAddr>, op: i8) -> Option<bool> {
        if self.principal != principal && self.principal != WILDCARD_PRINCIPAL {
            return None;
        }
        if !host_matches(&self.host, host, ip) {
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
            None => authorize_by_type(&acls, principal, host, op, resource_type, self.allow_if_no_acl),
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
    let ip = client_ip(host);
    let mut any = false;
    let mut allowed = false;
    for a in acls.iter().filter(|a| a.resource_type == resource_type && a.covers(name)) {
        any = true;
        match a.result(principal, host, ip, op) {
            Some(false) => return false,
            Some(true) => allowed = true,
            None => {}
        }
    }
    allowed || (!any && allow_if_no_acl)
}

/// Authorizer.authorizeByResourceType: may `principal` do `op` on some resource of the type?
/// First a check on a made-up name (so allow.everyone.if.no.acl.found applies), then: no DENY
/// on the wildcard, and some ALLOW (wildcard, literal or prefix) that no DENY dominates, i.e.
/// no literal DENY of the same name and no prefix DENY of one of its prefixes. Only the exact
/// operation or ALL counts here, no implied operations, as in Kafka.
fn authorize_by_type(
    acls: &[Acl],
    principal: &str,
    host: &str,
    op: i8,
    resource_type: i8,
    allow_if_no_acl: bool,
) -> bool {
    if authorize(acls, principal, host, op, resource_type, "hardcode", allow_if_no_acl) {
        return true;
    }
    let ip = client_ip(host);
    let (mut deny_literal, mut deny_prefix) = (HashSet::new(), HashSet::new());
    let (mut allow_literal, mut allow_prefix) = (vec![], vec![]);
    let mut wildcard_allow = false;
    for a in acls.iter().filter(|a| a.resource_type == resource_type) {
        if !host_matches(&a.host, host, ip)
            || (a.principal != principal && a.principal != WILDCARD_PRINCIPAL)
            || (a.operation != op && a.operation != ALL)
        {
            continue;
        }
        let name = a.name.as_str();
        match (a.permission, a.pattern) {
            (DENY, LITERAL) if name == WILDCARD => return false,
            (DENY, LITERAL) => {
                deny_literal.insert(name);
            }
            (DENY, PREFIXED) => {
                deny_prefix.insert(name);
            }
            (ALLOW, LITERAL) if name == WILDCARD => wildcard_allow = true,
            (ALLOW, LITERAL) => allow_literal.push(name),
            (ALLOW, PREFIXED) => allow_prefix.push(name),
            _ => {}
        }
    }
    let dominated = |s: &str| s.char_indices().any(|(i, c)| deny_prefix.contains(&s[..i + c.len_utf8()]));
    wildcard_allow
        || allow_literal.iter().any(|s| !deny_literal.contains(s) && !dominated(s))
        || allow_prefix.iter().any(|s| !dominated(s))
}

/// AclEntry.supportedOperations: what AuthHelper.authorizedOperations reports on.
pub fn supported_operations(resource_type: i8) -> &'static [i8] {
    match resource_type {
        TOPIC => &[READ, WRITE, CREATE, DESCRIBE, DELETE, ALTER, DESCRIBE_CONFIGS, ALTER_CONFIGS],
        GROUP => &[READ, DESCRIBE, DELETE, DESCRIBE_CONFIGS, ALTER_CONFIGS],
        CLUSTER => &[CREATE, CLUSTER_ACTION, DESCRIBE_CONFIGS, ALTER_CONFIGS, IDEMPOTENT_WRITE, ALTER, DESCRIBE],
        TRANSACTIONAL_ID => &[DESCRIBE, WRITE, TWO_PHASE_COMMIT],
        DELEGATION_TOKEN => &[DESCRIBE],
        USER => &[CREATE_TOKENS, DESCRIBE_TOKENS],
        _ => &[],
    }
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

    /// AclControlManager.validateFilter / DescribeAclsRequest.validate: a code Kafka reads as
    /// UNKNOWN (0, or one it does not know) makes the filter invalid.
    pub fn validate(&self) -> Result<(), String> {
        if !(ANY..=USER).contains(&self.resource_type) || !(ANY..=PREFIXED).contains(&self.pattern) {
            return Err("Unknown patternFilter.".into());
        }
        if !(ANY..=TWO_PHASE_COMMIT).contains(&self.operation) || !(ANY..=ALLOW).contains(&self.permission) {
            return Err("Unknown entryFilter.".into());
        }
        Ok(())
    }
}

/// CreateAcls validation in Kafka's order: AclApis.handleCreateAcls (cluster name, empty name),
/// then AclControlManager.validateNewAcl (types, principal, host pattern).
pub fn validate(a: &Acl) -> Result<(), String> {
    if a.resource_type == CLUSTER && a.name != CLUSTER_NAME {
        return Err(format!("The only valid name for the CLUSTER resource is {CLUSTER_NAME}"));
    }
    if a.name.is_empty() {
        return Err("Invalid empty resource name".into());
    }
    if !(TOPIC..=USER).contains(&a.resource_type) {
        return Err(format!("Invalid resourceType {}", type_name(a.resource_type)));
    }
    if !matches!(a.pattern, LITERAL | PREFIXED) {
        return Err(format!("Invalid patternType {}", a.pattern));
    }
    if !(ALL..=TWO_PHASE_COMMIT).contains(&a.operation) {
        return Err(format!("Invalid operation {}", op_name(a.operation)));
    }
    if !matches!(a.permission, ALLOW | DENY) {
        return Err(format!("Invalid permissionType {}", a.permission));
    }
    if !a.principal.contains(':') {
        return Err(format!(
            "Could not parse principal from `{}` (no colon is present separating the principal type from the principal name)",
            a.principal
        ));
    }
    if a.host.is_empty() {
        return Err("Host pattern cannot be null or empty".into());
    }
    if a.host.contains('/') && parse_cidr(&a.host).is_none() {
        return Err(format!("Invalid CIDR notation '{}'", a.host));
    }
    Ok(())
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
        "CREATE_TOKENS",
        "DESCRIBE_TOKENS",
        "TWO_PHASE_COMMIT",
    ]
    .get(op as usize)
    .copied()
    .unwrap_or("UNKNOWN")
}

/// An operation by name, as kafka-acls.sh spells it (`DescribeConfigs`) or as the enum
/// (`DESCRIBE_CONFIGS`, `describe-configs`).
pub fn op_from_name(s: &str) -> Option<i8> {
    let squash = |x: &str| x.chars().filter(|c| !matches!(c, '_' | '-' | ' ')).collect::<String>().to_ascii_lowercase();
    let want = squash(s);
    (ALL..=TWO_PHASE_COMMIT).find(|o| squash(op_name(*o)) == want)
}

pub fn type_name(t: i8) -> &'static str {
    ["UNKNOWN", "ANY", "TOPIC", "GROUP", "CLUSTER", "TRANSACTIONAL_ID", "DELEGATION_TOKEN", "USER"]
        .get(t as usize)
        .copied()
        .unwrap_or("UNKNOWN")
}

#[cfg(test)]
mod tests {
    //! Kafka's documented results: AclOperation (implied operations), StandardAuthorizerTest
    //! (testFindResultImplication, testDenyPrecedence*, testWildcard*), AuthorizerTest
    //! (testAuthorizeByResourceType*), CidrUtilsTest, AclControlManagerTest
    //! (testValidateNewAcl, testValidateHostPattern*).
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

    fn on_host(host: &str, a: Acl) -> Acl {
        Acl { host: host.into(), ..a }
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

    /// AclOperation javadoc: ALLOW ALL implies ALLOW everything, DENY ALL implies DENY everything,
    /// ALLOW READ/WRITE/DELETE/ALTER imply ALLOW DESCRIBE, ALLOW ALTER_CONFIGS implies ALLOW
    /// DESCRIBE_CONFIGS; nothing else implies anything, and a DENY implies nothing.
    /// Every (ACL operation, permission, requested operation): Some(allowed) or None (no match,
    /// so the default-deny of a resource that has ACLs).
    #[test]
    fn every_operation_and_implication() {
        let implied_by = |acl_op: i8, req: i8| match req {
            DESCRIBE => [READ, WRITE, DELETE, ALTER].contains(&acl_op),
            DESCRIBE_CONFIGS => acl_op == ALTER_CONFIGS,
            _ => false,
        };
        for acl_op in ALL..=TWO_PHASE_COMMIT {
            for perm in [ALLOW, DENY] {
                for req in READ..=TWO_PHASE_COMMIT {
                    let a = acl(TOPIC, "t", LITERAL, "User:a", acl_op, perm);
                    let want = if acl_op == ALL || acl_op == req || (perm == ALLOW && implied_by(acl_op, req)) {
                        Some(perm == ALLOW)
                    } else {
                        None
                    };
                    assert_eq!(
                        a.result("User:a", "h", None, req),
                        want,
                        "{} {perm} -> {}",
                        op_name(acl_op),
                        op_name(req)
                    );
                    // As a whole check (the resource has an ACL, so no match = deny).
                    let got = authorize(std::slice::from_ref(&a), "User:a", "h", req, TOPIC, "t", true);
                    assert_eq!(got, want == Some(true));
                }
            }
        }
        // The rows Kafka spells out.
        let rows = [
            (WRITE, ALLOW, DESCRIBE, true),
            (READ, ALLOW, DESCRIBE, true),
            (DELETE, ALLOW, DESCRIBE, true),
            (ALTER, ALLOW, DESCRIBE, true),
            (CREATE, ALLOW, DESCRIBE, false),
            (DESCRIBE, ALLOW, READ, false),
            (ALTER_CONFIGS, ALLOW, DESCRIBE_CONFIGS, true),
            (ALTER, ALLOW, DESCRIBE_CONFIGS, false),
            (DESCRIBE_CONFIGS, ALLOW, ALTER_CONFIGS, false),
            (IDEMPOTENT_WRITE, ALLOW, WRITE, false),
            (WRITE, ALLOW, IDEMPOTENT_WRITE, false),
        ];
        for (acl_op, perm, req, want) in rows {
            let a = [acl(TOPIC, "t", LITERAL, "User:a", acl_op, perm)];
            assert_eq!(
                authorize(&a, "User:a", "h", req, TOPIC, "t", false),
                want,
                "{} -> {}",
                op_name(acl_op),
                op_name(req)
            );
        }
    }

    #[test]
    fn deny_precedence() {
        let acls = vec![
            acl(TOPIC, "t", LITERAL, "User:a", READ, ALLOW),
            acl(TOPIC, "d", LITERAL, "User:a", READ, ALLOW),
            acl(TOPIC, "d", LITERAL, "User:a", READ, DENY),
            acl(TOPIC, "x", LITERAL, "User:a", DESCRIBE, ALLOW),
            acl(TOPIC, "x", LITERAL, "User:a", READ, DENY),
            acl(TOPIC, "all", LITERAL, "User:a", ALL, ALLOW),
            acl(TOPIC, "all", LITERAL, "User:*", WRITE, DENY), // a DENY on the wildcard principal
            acl(TOPIC, "p-", PREFIXED, "User:a", ALL, ALLOW),
            acl(TOPIC, "*", LITERAL, "User:a", DELETE, DENY), // wildcard resource DENY
        ];
        let az = |op, n: &str| authorize(&acls, "User:a", "h", op, TOPIC, n, false);
        assert!(az(READ, "t") && az(DESCRIBE, "t"));
        assert!(!az(READ, "d"));
        assert!(az(DESCRIBE, "d")); // ALLOW READ implies DESCRIBE; the DENY READ only denies READ
        assert!(az(DESCRIBE, "x")); // a DENY READ does not deny DESCRIBE
        assert!(!az(READ, "x"));
        assert!(az(READ, "all") && !az(WRITE, "all"));
        assert!(az(WRITE, "p-1") && !az(DELETE, "p-1")); // the wildcard DENY beats the prefix ALL
        assert!(!az(DELETE, "t"));
    }

    /// Each resource type with each binding pattern, and the cluster's one name.
    #[test]
    fn resource_types_and_patterns() {
        for rt in TOPIC..=USER {
            let name = if rt == CLUSTER { CLUSTER_NAME } else { "res-1" };
            let op = supported_operations(rt)[0];
            for (pattern, bound, hit, miss) in
                [(LITERAL, name, name, "res-2"), (PREFIXED, "res-", "res-1", "other"), (LITERAL, "*", name, "")]
            {
                if rt == CLUSTER && pattern == PREFIXED {
                    continue;
                }
                let a = [acl(rt, bound, pattern, "User:a", op, ALLOW)];
                assert!(authorize(&a, "User:a", "h", op, rt, hit, false), "{} {bound}", type_name(rt));
                if !miss.is_empty() {
                    assert!(!authorize(&a, "User:a", "h", op, rt, miss, false), "{} {bound}", type_name(rt));
                }
                // Another type never matches.
                let other = if rt == TOPIC { GROUP } else { TOPIC };
                assert!(!authorize(&a, "User:a", "h", op, other, hit, false));
                // AclApis.handleCreateAcls: `kafka-cluster` is the cluster's only valid name, so no `*`.
                let valid = !(rt == CLUSTER && bound == WILDCARD);
                assert_eq!(validate(&a[0]).is_ok(), valid, "{} {bound}", type_name(rt));
            }
        }
    }

    #[test]
    fn principal_and_host_wildcards() {
        let acls = vec![
            on_host("10.0.0.1", acl(TOPIC, "t", LITERAL, "User:*", READ, ALLOW)),
            on_host("*", acl(TOPIC, "u", LITERAL, "User:a", READ, ALLOW)),
            on_host("10.1.0.0/16", acl(TOPIC, "v", LITERAL, "User:a", READ, ALLOW)),
            on_host("10.1.2.3", acl(TOPIC, "v", LITERAL, "User:a", READ, DENY)),
            on_host("2001:db8::/32", acl(TOPIC, "w", LITERAL, "User:a", READ, ALLOW)),
            on_host("0:0:0:0:0:0:0:1", acl(TOPIC, "x", LITERAL, "User:a", READ, ALLOW)),
            acl(TOPIC, "y", LITERAL, "Group:*", READ, ALLOW), // only User:* is the wildcard
        ];
        let az = |p: &str, host: &str, n: &str| authorize(&acls, p, host, READ, TOPIC, n, false);
        assert!(az("User:anyone", "10.0.0.1", "t"));
        assert!(!az("User:anyone", "10.0.0.2", "t"));
        assert!(az("User:a", "192.168.7.7", "u") && !az("User:b", "192.168.7.7", "u"));
        assert!(az("User:a", "10.1.200.9", "v")); // inside the CIDR
        assert!(!az("User:a", "10.1.2.3", "v")); // DENY on the one host wins
        assert!(!az("User:a", "10.2.0.1", "v"));
        assert!(az("User:a", "::ffff:10.1.0.5", "v")); // IPv4 client on an IPv6 socket
        assert!(az("User:a", "2001:db8:1::5", "w") && !az("User:a", "2001:db9::5", "w"));
        assert!(!az("User:a", "10.1.0.5", "w")); // other family
        assert!(az("User:a", "::1", "x"));
        assert!(!az("User:a", "h", "y") && !az("Group:g", "h", "y"));
    }

    #[test]
    fn cidr_parsing_and_ranges() {
        // CidrUtilsTest: valid and invalid patterns.
        for ok in ["192.168.0.0/24", "10.0.0.0/8", "172.16.0.0/16", "192.168.1.1/32", "0.0.0.0/0"] {
            assert!(parse_cidr(ok).is_some(), "{ok}");
        }
        for ok in ["2001:db8::/32", "2001:db8:abcd::/48", "::1/128", "::/0", "::192.168.1.0/24"] {
            assert!(parse_cidr(ok).is_some(), "{ok}");
        }
        for bad in [
            "192.168.0.0/33",
            "192.168.0.0/-1",
            "192.168.0.256/24",
            "192.168.0.0/abc",
            "192.168.0.0/",
            "2001:db8::/129",
            "::ffff:192.168.1.0/24",
            "example.com/test",
            "1.2.3.4",
        ] {
            assert!(parse_cidr(bad).is_none(), "{bad}");
        }
        let ip = |s: &str| client_ip(s).unwrap();
        assert!(in_cidr(ip("192.168.1.5"), "192.168.1.0/24"));
        assert!(in_cidr(ip("::ffff:192.168.1.5"), "192.168.1.0/24"));
        assert!(!in_cidr(ip("192.168.1.5"), "10.0.0.0/8"));
        assert!(in_cidr(ip("8.8.8.8"), "0.0.0.0/0") && in_cidr(ip("1.2.3.4"), "1.2.3.4/32"));
        assert!(!in_cidr(ip("1.2.3.5"), "1.2.3.4/32"));
        assert!(!in_cidr(ip("192.168.1.5"), "::192.168.1.0/24")); // an IPv4 client, an IPv6 range
        assert!(in_cidr(ip("::1"), "::192.168.1.0/24"));
        assert!(!in_cidr(ip("2001:db8::1"), "::192.168.1.0/24"));
        assert!(in_cidr(ip("2001:db8::1"), "::/0"));
        assert!(!in_cidr(ip("192.168.1.1"), "192.168.1.1")); // not a CIDR
    }

    /// AuthorizerTest.testAuthorizeByResourceType*.
    #[test]
    fn by_resource_type() {
        let h1 = "192.168.1.1";
        let u1 = "User:user1";
        let by = |acls: &[Acl], op, rt| authorize_by_type(acls, u1, h1, op, rt, false);
        // MultipleAddAndRemove / DenyTakesPrecedence.
        let allow_read = on_host(h1, acl(TOPIC, "sb1", LITERAL, u1, READ, ALLOW));
        let deny_read = on_host(h1, acl(TOPIC, "sb1", LITERAL, u1, READ, DENY));
        assert!(!by(&[], READ, TOPIC));
        assert!(by(std::slice::from_ref(&allow_read), READ, TOPIC));
        assert!(!by(&[allow_read.clone(), deny_read], READ, TOPIC));
        // IsolationUnrelatedDenyWontDominateAllow.
        let h2 = "192.168.1.2";
        let acls = [
            on_host(h1, acl(TOPIC, "sb1", LITERAL, u1, READ, DENY)),
            on_host(h1, acl(TOPIC, "sb1", LITERAL, "User:user2", READ, DENY)),
            on_host(h2, acl(TOPIC, "sb1", LITERAL, u1, WRITE, DENY)),
            on_host(h2, acl(TOPIC, "sb1", LITERAL, "User:user2", READ, DENY)),
            on_host(h2, acl(TOPIC, "sb1", LITERAL, u1, READ, ALLOW)),
            on_host(h2, acl(TOPIC, "sb2", LITERAL, u1, READ, DENY)),
            on_host(h2, acl(GROUP, "s", PREFIXED, u1, READ, DENY)),
        ];
        assert!(!by(&acls, READ, TOPIC) && !by(&acls, READ, GROUP) && !by(&acls, READ, CLUSTER));
        assert!(authorize_by_type(&acls, u1, h2, READ, TOPIC, false));
        // PrefixedResourceDenyDominate, step by step.
        let a = |n: &str, perm| on_host(h1, acl(GROUP, n, PREFIXED, u1, READ, perm));
        let mut acls = vec![a("abcde", ALLOW)];
        assert!(by(&acls, READ, GROUP));
        acls.push(a("abcd", DENY));
        assert!(!by(&acls, READ, GROUP));
        acls.push(a("abc", ALLOW));
        assert!(by(&acls, READ, GROUP));
        acls.push(a("a", DENY));
        assert!(!by(&acls, READ, GROUP));
        acls.push(a("ab", ALLOW));
        assert!(!by(&acls, READ, GROUP));
        // WildcardResourceDenyDominate.
        let mut acls = vec![on_host(h1, acl(GROUP, "hello", PREFIXED, u1, WRITE, ALLOW))];
        assert!(by(&acls, WRITE, GROUP));
        acls.push(on_host(h1, acl(GROUP, "*", LITERAL, u1, WRITE, DENY)));
        acls.push(on_host(h1, acl(GROUP, "*", LITERAL, u1, WRITE, ALLOW)));
        acls.push(on_host(h1, acl(GROUP, "aloha", LITERAL, u1, WRITE, ALLOW)));
        assert!(!by(&acls, WRITE, GROUP));
        // WithAllOperationAce / WithAllHostAce / WithAllPrincipalAce.
        assert!(by(&[acl(TOPIC, "t", LITERAL, u1, ALL, ALLOW)], WRITE, TOPIC));
        assert!(by(&[acl(TOPIC, "t", LITERAL, "User:*", WRITE, ALLOW)], WRITE, TOPIC));
        assert!(!by(&[on_host(h2, acl(TOPIC, "t", LITERAL, u1, WRITE, ALLOW))], WRITE, TOPIC));
        assert!(by(&[on_host("192.168.1.0/24", acl(TOPIC, "t", LITERAL, u1, WRITE, ALLOW))], WRITE, TOPIC));
        // No implied operations: READ does not give DESCRIBE here.
        assert!(!by(&[acl(TOPIC, "t", LITERAL, u1, READ, ALLOW)], DESCRIBE, TOPIC));
        // NoAclFoundOverride: the made-up name has no ACL, so allow.everyone.if.no.acl.found applies.
        assert!(authorize_by_type(&[acl(TOPIC, "t", LITERAL, "User:x", READ, ALLOW)], u1, h1, WRITE, TOPIC, true));
    }

    #[test]
    fn filters_match_and_validate() {
        let p = acl(TOPIC, "fo", PREFIXED, "User:a", READ, ALLOW);
        let w = acl(TOPIC, "*", LITERAL, "User:a", READ, ALLOW);
        let l = on_host("10.0.0.0/8", acl(GROUP, "foo", LITERAL, "User:b", WRITE, DENY));
        let f = |rt, name: Option<&str>, pattern| Filter {
            resource_type: rt,
            name: name.map(String::from),
            pattern,
            principal: None,
            host: None,
            operation: ANY,
            permission: ANY,
        };
        // MATCH: everything that affects topic "foo".
        assert!(f(ANY, Some("foo"), MATCH).matches(&p) && f(ANY, Some("foo"), MATCH).matches(&w));
        assert!(!f(ANY, Some("bar"), MATCH).matches(&p));
        assert!(f(ANY, Some("foo"), MATCH).matches(&l) && !f(TOPIC, Some("foo"), MATCH).matches(&l));
        // LITERAL/ANY with a name: exact pattern name only.
        assert!(!f(ANY, Some("foo"), LITERAL).matches(&w) && f(ANY, Some("*"), LITERAL).matches(&w));
        assert!(f(ANY, Some("fo"), ANY).matches(&p) && !f(ANY, Some("foo"), ANY).matches(&p));
        assert!(f(ANY, None, PREFIXED).matches(&p) && !f(ANY, None, PREFIXED).matches(&w));
        // Entry filter: exact principal / host strings, operation, permission.
        let e = |principal: Option<&str>, host: Option<&str>, op, perm| Filter {
            principal: principal.map(String::from),
            host: host.map(String::from),
            operation: op,
            permission: perm,
            ..f(ANY, None, ANY)
        };
        assert!(e(Some("User:b"), Some("10.0.0.0/8"), WRITE, DENY).matches(&l));
        assert!(!e(Some("User:*"), None, ANY, ANY).matches(&l)); // no wildcard expansion in filters
        assert!(!e(None, Some("10.1.1.1"), ANY, ANY).matches(&l));
        assert!(!e(None, None, READ, ANY).matches(&l) && !e(None, None, ANY, ALLOW).matches(&l));
        // UNKNOWN codes.
        assert!(f(ANY, None, ANY).validate().is_ok() && f(USER, None, MATCH).validate().is_ok());
        assert!(f(0, None, ANY).validate().is_err() && f(8, None, ANY).validate().is_err());
        assert!(f(ANY, None, 0).validate().is_err() && f(ANY, None, 5).validate().is_err());
        assert!(e(None, None, 0, ANY).validate().is_err() && e(None, None, 16, ANY).validate().is_err());
        assert!(e(None, None, ANY, 0).validate().is_err() && e(None, None, ANY, 4).validate().is_err());
    }

    #[test]
    fn validation_and_names() {
        let ok = |a: Acl| validate(&a).is_ok();
        assert!(ok(acl(CLUSTER, "kafka-cluster", LITERAL, "User:a", ALTER, ALLOW)));
        assert!(!ok(acl(CLUSTER, "x", LITERAL, "User:a", ALTER, ALLOW)));
        assert!(ok(acl(DELEGATION_TOKEN, "token-1", LITERAL, "User:a", DESCRIBE, ALLOW)));
        assert!(ok(acl(USER, "User:bob", LITERAL, "User:a", CREATE_TOKENS, ALLOW)));
        assert!(ok(acl(TRANSACTIONAL_ID, "tx", PREFIXED, "User:a", TWO_PHASE_COMMIT, DENY)));
        assert!(!ok(acl(ANY, "t", LITERAL, "User:a", READ, ALLOW)));
        assert!(!ok(acl(0, "t", LITERAL, "User:a", READ, ALLOW)));
        assert!(!ok(acl(8, "t", LITERAL, "User:a", READ, ALLOW)));
        assert!(!ok(acl(TOPIC, "t", LITERAL, "alice", READ, ALLOW)));
        assert!(ok(acl(TOPIC, "t", LITERAL, "User:", READ, ALLOW))); // Kafka only needs the colon
        assert!(!ok(acl(TOPIC, "", LITERAL, "User:a", READ, ALLOW)));
        assert!(!ok(acl(TOPIC, "t", MATCH, "User:a", READ, ALLOW)));
        assert!(!ok(acl(TOPIC, "t", ANY, "User:a", READ, ALLOW)));
        assert!(!ok(acl(TOPIC, "t", LITERAL, "User:a", ANY, ALLOW)));
        assert!(!ok(acl(TOPIC, "t", LITERAL, "User:a", 16, ALLOW)));
        assert!(!ok(acl(TOPIC, "t", LITERAL, "User:a", READ, ANY)));
        // Host patterns (AclControlManager.validateHostPattern).
        assert!(ok(on_host("10.0.0.0/8", acl(TOPIC, "t", LITERAL, "User:a", READ, ALLOW))));
        assert!(ok(on_host("2001:db8::/32", acl(TOPIC, "t", LITERAL, "User:a", READ, ALLOW))));
        assert!(ok(on_host("10.0.0.1", acl(TOPIC, "t", LITERAL, "User:a", READ, ALLOW))));
        assert!(!ok(on_host("", acl(TOPIC, "t", LITERAL, "User:a", READ, ALLOW))));
        assert!(!ok(on_host("10.0.0.0/33", acl(TOPIC, "t", LITERAL, "User:a", READ, ALLOW))));
        assert!(!ok(on_host("example.com/test", acl(TOPIC, "t", LITERAL, "User:a", READ, ALLOW))));
        // Names, both spellings.
        assert_eq!(op_from_name("Read"), Some(READ));
        assert_eq!(op_from_name("DescribeConfigs"), Some(DESCRIBE_CONFIGS));
        assert_eq!(op_from_name("idempotent-write"), Some(IDEMPOTENT_WRITE));
        assert_eq!(op_from_name("CreateTokens"), Some(CREATE_TOKENS));
        assert_eq!(op_from_name("DESCRIBE_TOKENS"), Some(DESCRIBE_TOKENS));
        assert_eq!(op_from_name("TwoPhaseCommit"), Some(TWO_PHASE_COMMIT));
        assert_eq!(op_from_name("Any"), None);
        assert_eq!(op_name(ALTER_CONFIGS), "ALTER_CONFIGS");
        assert_eq!(op_name(-1), "UNKNOWN");
        assert_eq!(type_name(USER), "USER");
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
                    || ![WILDCARD, host, "10.0.0.0/30"].contains(&a.host.as_str())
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
                prop::sample::select(vec![TOPIC, GROUP, TRANSACTIONAL_ID, DELEGATION_TOKEN, USER]),
                prop::sample::select(vec!["a", "ab", "abc", "b", "*", ""]),
                prop::sample::select(vec![LITERAL, PREFIXED]),
                prop::sample::select(vec!["User:alice", "User:bob", "User:*"]),
                prop::sample::select(vec!["*", "10.0.0.1", "10.0.0.2", "10.0.0.0/30", "10.0.1.0/30"]),
                ALL..=TWO_PHASE_COMMIT,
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
            /// The client is 10.0.0.1, inside 10.0.0.0/30 and outside 10.0.1.0/30.
            #[test]
            fn authorize_matches_kafka_reference(
                acls in prop::collection::vec(arb_acl(), 0..8),
                name in prop::sample::select(vec!["a", "ab", "abc", "b", "*", "abd"]),
                op in READ..=TWO_PHASE_COMMIT,
                rt in prop::sample::select(vec![TOPIC, GROUP, TRANSACTIONAL_ID, DELEGATION_TOKEN, USER]),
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

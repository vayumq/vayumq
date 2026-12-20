// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! `vayu user` and `vayu acl`: Kafka clients of AlterUserScramCredentials /
//! DescribeUserScramCredentials (what `kafka-configs.sh --entity-type users` uses) and
//! CreateAcls / DescribeAcls / DeleteAcls (what `kafka-acls.sh` uses), so they work against
//! VayuMQ and Apache Kafka alike. `vayu user --data-dir` edits a stopped broker's user store
//! directly, to create the first (super) user.

use std::io::{BufRead, IsTerminal, Write};

use anyhow::{Result, anyhow, bail};
use clap::{Args, Subcommand};
use kafka_protocol::messages::alter_user_scram_credentials_request::{
    ScramCredentialDeletion, ScramCredentialUpsertion,
};
use kafka_protocol::messages::create_acls_request::AclCreation;
use kafka_protocol::messages::delete_acls_request::DeleteAclsFilter;
use kafka_protocol::messages::*;

use super::acl::{self, op_from_name, op_name, type_name};
use super::s;
use super::scram::{self, Mechanism};
use crate::client::Conn;

#[derive(Subcommand)]
pub enum User {
    /// Create a user, or set a new password. Reads the password from VAYU_USER_PASSWORD or stdin
    Add {
        name: String,
        /// SCRAM mechanisms to store a credential for
        #[arg(long, value_delimiter = ',', default_value = "SCRAM-SHA-256,SCRAM-SHA-512")]
        mechanism: Vec<String>,
        /// PBKDF2 iterations (4096..=16384)
        #[arg(long, default_value_t = scram::MIN_ITERATIONS)]
        iterations: u32,
        /// Edit the user store of a stopped broker in this data dir instead of using the Kafka API
        #[arg(long)]
        data_dir: Option<String>,
    },
    /// List users and their SCRAM mechanisms
    List {
        #[arg(long)]
        data_dir: Option<String>,
    },
    /// Delete a user (all its credentials)
    Delete {
        name: String,
        #[arg(long)]
        data_dir: Option<String>,
    },
}

fn mechanisms(names: &[String]) -> Result<Vec<Mechanism>> {
    names
        .iter()
        .map(|n| Mechanism::from_name(&n.to_ascii_uppercase()).ok_or_else(|| anyhow!("unknown SCRAM mechanism {n}")))
        .collect()
}

fn read_password(name: &str) -> Result<String> {
    if let Ok(p) = std::env::var("VAYU_USER_PASSWORD") {
        return Ok(p);
    }
    let tty = std::io::stdin().is_terminal();
    let stty = |arg: &str| {
        let _ = std::process::Command::new("stty").arg(arg).stdin(std::process::Stdio::inherit()).status();
    };
    if tty {
        eprint!("Password for {name}: ");
        let _ = std::io::stderr().flush();
        stty("-echo");
    }
    let mut line = String::new();
    let res = std::io::stdin().lock().read_line(&mut line);
    if tty {
        stty("echo");
        eprintln!();
    }
    res?;
    let p = line.trim_end_matches(['\r', '\n']).to_string();
    if p.is_empty() {
        bail!("empty password");
    }
    Ok(p)
}

fn print_users(users: impl IntoIterator<Item = (String, Vec<(String, i32)>)>) {
    for (u, creds) in users {
        let c: Vec<String> = creds.iter().map(|(m, i)| format!("{m} (iterations {i})")).collect();
        println!("{u}\t{}", c.join(", "));
    }
}

pub async fn user(bootstrap: &str, cmd: User) -> Result<()> {
    match cmd {
        User::Add { name, mechanism, iterations, data_dir } => {
            let ms = mechanisms(&mechanism)?;
            if !(scram::MIN_ITERATIONS..=scram::MAX_ITERATIONS).contains(&iterations) {
                bail!("--iterations must be in {}..={}", scram::MIN_ITERATIONS, scram::MAX_ITERATIONS);
            }
            let pass = read_password(&name)?;
            if let Some(dir) = data_dir {
                let dir = std::path::Path::new(&dir);
                let mut users = super::load_users(dir)?;
                for m in ms {
                    users.entry(name.clone()).or_default().insert(m, scram::new_credential(m, &pass, iterations));
                }
                super::save_users(dir, &users)?;
                eprintln!("user {name} saved in {}; a running broker picks it up on restart", dir.display());
                return Ok(());
            }
            let mut c = Conn::connect(bootstrap).await?;
            // One request per mechanism: Kafka rejects two changes to one user in a request.
            for m in ms {
                let salt = scram::random(32);
                let salted = scram::salted_password(m, pass.as_bytes(), &salt, iterations);
                let req = AlterUserScramCredentialsRequest::default().with_upsertions(vec![
                    ScramCredentialUpsertion::default()
                        .with_name(s(name.clone()))
                        .with_mechanism(m.wire())
                        .with_iterations(iterations as i32)
                        .with_salt(salt.into())
                        .with_salted_password(salted.into()),
                ]);
                for r in c.call(req).await?.results {
                    crate::client::check(
                        r.error_code,
                        &format!(
                            "{} for {name}{}",
                            m.name(),
                            r.error_message.map(|m| format!(" ({m})")).unwrap_or_default()
                        ),
                    )?;
                }
            }
            eprintln!("user {name} saved");
            Ok(())
        }
        User::List { data_dir: Some(dir) } => {
            let users = super::load_users(dir.as_ref())?;
            print_users(
                users.into_iter().map(|(u, c)| {
                    (u, c.into_iter().map(|(m, c)| (m.name().to_string(), c.iterations as i32)).collect())
                }),
            );
            Ok(())
        }
        User::List { data_dir: None } => {
            let mut c = Conn::connect(bootstrap).await?;
            let r = c.call(DescribeUserScramCredentialsRequest::default().with_users(None)).await?;
            crate::client::check(r.error_code, "describe users")?;
            print_users(r.results.into_iter().map(|u| {
                let creds = u
                    .credential_infos
                    .iter()
                    .map(|i| (Mechanism::from_wire(i.mechanism).map_or("?", |m| m.name()).to_string(), i.iterations))
                    .collect();
                (u.user.to_string(), creds)
            }));
            Ok(())
        }
        User::Delete { name, data_dir: Some(dir) } => {
            let dir = std::path::Path::new(&dir);
            let mut users = super::load_users(dir)?;
            if users.remove(&name).is_none() {
                bail!("no user {name}");
            }
            super::save_users(dir, &users)?;
            eprintln!("user {name} deleted; a running broker forgets it on restart");
            Ok(())
        }
        User::Delete { name, data_dir: None } => {
            let mut c = Conn::connect(bootstrap).await?;
            let d = c
                .call(DescribeUserScramCredentialsRequest::default().with_users(Some(vec![
                    describe_user_scram_credentials_request::UserName::default().with_name(s(name.clone())),
                ])))
                .await?;
            crate::client::check(d.error_code, "describe users")?;
            let u = d.results.into_iter().next().ok_or_else(|| anyhow!("empty response"))?;
            crate::client::check(u.error_code, &format!("user {name}"))?;
            for i in u.credential_infos {
                let req = AlterUserScramCredentialsRequest::default().with_deletions(vec![
                    ScramCredentialDeletion::default().with_name(s(name.clone())).with_mechanism(i.mechanism),
                ]);
                for r in c.call(req).await?.results {
                    crate::client::check(r.error_code, &format!("delete {name}"))?;
                }
            }
            eprintln!("user {name} deleted");
            Ok(())
        }
    }
}

#[derive(Subcommand)]
pub enum Acl {
    /// Add ACLs: every principal x operation on the resource
    Add(AclArgs),
    /// List ACLs (all, or those on the given resource / principal)
    List(AclArgs),
    /// Remove the ACLs matching exactly these arguments
    Remove(AclArgs),
}

#[derive(Args)]
pub struct AclArgs {
    /// Principal to allow, e.g. User:alice (repeatable)
    #[arg(long)]
    allow_principal: Vec<String>,
    /// Principal to deny (repeatable); DENY wins over ALLOW
    #[arg(long)]
    deny_principal: Vec<String>,
    /// Operations: Read, Write, Create, Delete, Alter, Describe, ClusterAction,
    /// DescribeConfigs, AlterConfigs, IdempotentWrite, CreateTokens, DescribeTokens,
    /// TwoPhaseCommit, All
    #[arg(long, value_delimiter = ',')]
    operation: Vec<String>,
    #[arg(long)]
    topic: Option<String>,
    #[arg(long)]
    group: Option<String>,
    #[arg(long)]
    transactional_id: Option<String>,
    /// The cluster resource (kafka-cluster)
    #[arg(long)]
    cluster: bool,
    /// A delegation token id
    #[arg(long)]
    delegation_token: Option<String>,
    /// A user, for CreateTokens / DescribeTokens, e.g. User:bob
    #[arg(long)]
    user_principal: Option<String>,
    /// literal or prefixed (list/remove also: any, match)
    #[arg(long)]
    resource_pattern_type: Option<String>,
    /// Host the ACL applies to: an IP address, a CIDR range such as 10.0.0.0/8, or * for any
    #[arg(long, default_value = "*")]
    host: String,
    /// list: only ACLs of this principal
    #[arg(long)]
    principal: Option<String>,
}

impl AclArgs {
    fn resource(&self) -> Result<Option<(i8, String)>> {
        let r: Vec<(i8, String)> = [
            self.topic.clone().map(|t| (acl::TOPIC, t)),
            self.group.clone().map(|g| (acl::GROUP, g)),
            self.transactional_id.clone().map(|t| (acl::TRANSACTIONAL_ID, t)),
            self.cluster.then(|| (acl::CLUSTER, acl::CLUSTER_NAME.to_string())),
            self.delegation_token.clone().map(|t| (acl::DELEGATION_TOKEN, t)),
            self.user_principal.clone().map(|u| (acl::USER, u)),
        ]
        .into_iter()
        .flatten()
        .collect();
        if r.len() > 1 {
            bail!("give one of --topic, --group, --transactional-id, --cluster, --delegation-token, --user-principal");
        }
        Ok(r.into_iter().next())
    }

    fn pattern(&self, default: i8) -> Result<i8> {
        Ok(match self.resource_pattern_type.as_deref().map(str::to_ascii_lowercase).as_deref() {
            None => default,
            Some("literal") => acl::LITERAL,
            Some("prefixed") => acl::PREFIXED,
            Some("any") => acl::ANY,
            Some("match") => acl::MATCH,
            Some(p) => bail!("unknown --resource-pattern-type {p}"),
        })
    }

    fn entries(&self) -> Result<Vec<(String, i8, i8)>> {
        let ops: Vec<i8> = if self.operation.is_empty() {
            vec![acl::ALL]
        } else {
            self.operation
                .iter()
                .map(|o| op_from_name(o).ok_or_else(|| anyhow!("unknown operation {o}")))
                .collect::<Result<_>>()?
        };
        let principals = self
            .allow_principal
            .iter()
            .map(|p| (p, acl::ALLOW))
            .chain(self.deny_principal.iter().map(|p| (p, acl::DENY)));
        let v: Vec<_> = principals.flat_map(|(p, perm)| ops.iter().map(move |o| (p.clone(), *o, perm))).collect();
        if v.is_empty() {
            bail!("give --allow-principal or --deny-principal");
        }
        Ok(v)
    }
}

pub async fn acl(bootstrap: &str, cmd: Acl) -> Result<()> {
    let mut c = Conn::connect(bootstrap).await?;
    match cmd {
        Acl::Add(a) => {
            let (rt, name) =
                a.resource()?.ok_or_else(|| anyhow!("give --topic, --group, --transactional-id or --cluster"))?;
            let pattern = a.pattern(acl::LITERAL)?;
            let creations = a
                .entries()?
                .into_iter()
                .map(|(p, op, perm)| {
                    AclCreation::default()
                        .with_resource_type(rt)
                        .with_resource_name(s(name.clone()))
                        .with_resource_pattern_type(pattern)
                        .with_principal(s(p))
                        .with_host(s(a.host.clone()))
                        .with_operation(op)
                        .with_permission_type(perm)
                })
                .collect();
            for r in c.call(CreateAclsRequest::default().with_creations(creations)).await?.results {
                crate::client::check(
                    r.error_code,
                    &format!("create ACL{}", r.error_message.map(|m| format!(" ({m})")).unwrap_or_default()),
                )?;
            }
            eprintln!("ACLs added");
            Ok(())
        }
        Acl::List(a) => {
            let res = a.resource()?;
            let req = DescribeAclsRequest::default()
                .with_resource_type_filter(res.as_ref().map_or(acl::ANY, |r| r.0))
                .with_resource_name_filter(res.map(|r| s(r.1)))
                .with_pattern_type_filter(a.pattern(acl::ANY)?)
                .with_principal_filter(a.principal.clone().map(s))
                .with_host_filter(None)
                .with_operation(acl::ANY)
                .with_permission_type(acl::ANY);
            let r = c.call(req).await?;
            crate::client::check(
                r.error_code,
                &format!("describe ACLs{}", r.error_message.map(|m| format!(" ({m})")).unwrap_or_default()),
            )?;
            for res in r.resources {
                let pat = if res.pattern_type == acl::PREFIXED { "PREFIXED" } else { "LITERAL" };
                println!("{} {} {pat}", type_name(res.resource_type), res.resource_name);
                for e in res.acls {
                    let perm = if e.permission_type == acl::ALLOW { "ALLOW" } else { "DENY" };
                    println!("  {perm} {} {} from host {}", e.principal, op_name(e.operation), e.host);
                }
            }
            Ok(())
        }
        Acl::Remove(a) => {
            let (rt, name) =
                a.resource()?.ok_or_else(|| anyhow!("give --topic, --group, --transactional-id or --cluster"))?;
            let pattern = a.pattern(acl::LITERAL)?;
            let filters = a
                .entries()?
                .into_iter()
                .map(|(p, op, perm)| {
                    DeleteAclsFilter::default()
                        .with_resource_type_filter(rt)
                        .with_resource_name_filter(Some(s(name.clone())))
                        .with_pattern_type_filter(pattern)
                        .with_principal_filter(Some(s(p)))
                        .with_host_filter(Some(s(a.host.clone())))
                        .with_operation(op)
                        .with_permission_type(perm)
                })
                .collect();
            let mut n = 0;
            for r in c.call(DeleteAclsRequest::default().with_filters(filters)).await?.filter_results {
                crate::client::check(
                    r.error_code,
                    &format!("delete ACL{}", r.error_message.map(|m| format!(" ({m})")).unwrap_or_default()),
                )?;
                n += r.matching_acls.len();
            }
            eprintln!("{n} ACLs removed");
            Ok(())
        }
    }
}

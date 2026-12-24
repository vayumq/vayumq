// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! The console settings file (`~/.config/vayu/console.toml`, or `vayu mcp --config PATH`), read
//! for its data-masking rules, which `vayu mcp` applies to every record it returns.
//!
//! Only the TOML the console writes is read: `[[cluster]]` / `[[mask]]` tables of
//! `key = "string" | 'literal' | true | false | 123` lines and `#` comments.
//! Limit: hand-rolled subset instead of a toml crate; switch if the file grows nested tables.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use kafka_protocol::records::Record;
use regex_automata::meta::Regex;
use serde_json::{Value, json};

#[derive(Clone, Default, PartialEq)]
pub struct ClusterCfg {
    pub id: String,
    pub name: String,
    /// host:port[,host:port...]
    pub bootstrap: String,
    pub tls: bool,
    /// CA certificate (PEM file) that signed the brokers' certificates.
    pub ca: Option<String>,
    pub sasl_mechanism: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    /// Read the password from this environment variable instead of the file.
    pub password_env: Option<String>,
    /// Allow creating/deleting topics, producing, editing configs, resetting offsets, ACLs.
    pub writes: bool,
}

#[derive(Clone, Default, Debug, PartialEq)]
pub struct MaskRule {
    /// Regular expression; every match is replaced.
    pub pattern: String,
    /// JSON field name (any depth) or dot path whose value is replaced.
    pub field: String,
    /// Only topics matching this regular expression (empty = all).
    pub topic: String,
}

#[derive(Clone, Default, Debug, PartialEq)]
pub struct Settings {
    pub clusters: Vec<ClusterCfg>,
    pub masks: Vec<MaskRule>,
}

pub const MASK: &str = "••••";

pub fn default_path() -> PathBuf {
    let base = std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".config")))
        .unwrap_or_else(|| PathBuf::from("."));
    base.join("vayu").join("console.toml")
}

/// Never prints the password (logs, panics, test failures).
impl std::fmt::Debug for ClusterCfg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterCfg")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("bootstrap", &self.bootstrap)
            .field("tls", &self.tls)
            .field("sasl_mechanism", &self.sasl_mechanism)
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "<hidden>"))
            .field("writes", &self.writes)
            .finish()
    }
}

/// A URL-safe id from a name, unique among `taken`.
pub fn slug(name: &str, taken: &[&str]) -> String {
    let base: String = name.to_lowercase().chars().map(|c| if c.is_ascii_alphanumeric() { c } else { '-' }).collect();
    let base = base.trim_matches('-').split('-').filter(|s| !s.is_empty()).collect::<Vec<_>>().join("-");
    let base = if base.is_empty() || base == "local" { "cluster".to_string() } else { base };
    let mut id = base.clone();
    let mut n = 2;
    while taken.contains(&id.as_str()) {
        id = format!("{base}-{n}");
        n += 1;
    }
    id
}

// ---------------------------------------------------------------------------
// File format

pub fn load(path: &Path) -> Result<Settings> {
    match std::fs::read_to_string(path) {
        Ok(s) => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if let Ok(m) = std::fs::metadata(path)
                    && m.permissions().mode() & 0o077 != 0
                {
                    tracing::warn!(
                        "{} is readable by other users; it may hold passwords (chmod 600 it)",
                        path.display()
                    );
                }
            }
            parse(&s).with_context(|| format!("read {}", path.display()))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Settings::default()),
        Err(e) => Err(e).with_context(|| format!("read {}", path.display())),
    }
}

pub fn parse(src: &str) -> Result<Settings> {
    let mut s = Settings::default();
    enum At {
        None,
        Cluster,
        Mask,
    }
    let mut at = At::None;
    for (n, line) in src.lines().enumerate() {
        let n = n + 1;
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        match line {
            "[[cluster]]" => {
                s.clusters.push(ClusterCfg::default());
                at = At::Cluster;
                continue;
            }
            "[[mask]]" => {
                s.masks.push(MaskRule::default());
                at = At::Mask;
                continue;
            }
            l if l.starts_with('[') => bail!("line {n}: unknown table {l} (expected [[cluster]] or [[mask]])"),
            _ => {}
        }
        let (k, v) = line.split_once('=').with_context(|| format!("line {n}: expected key = value"))?;
        let (k, v) = (k.trim(), value(v.trim()).with_context(|| format!("line {n}"))?);
        let str_ = || match &v {
            Val::Str(s) => Ok(s.clone()),
            _ => bail!("line {n}: {k} must be a string"),
        };
        let bool_ = || match &v {
            Val::Bool(b) => Ok(*b),
            _ => bail!("line {n}: {k} must be true or false"),
        };
        match &mut at {
            At::None => bail!("line {n}: {k} outside a [[cluster]] or [[mask]] table"),
            At::Cluster => {
                let c = s.clusters.last_mut().unwrap();
                match k {
                    "id" => c.id = str_()?,
                    "name" => c.name = str_()?,
                    "bootstrap" => c.bootstrap = str_()?,
                    "tls" => c.tls = bool_()?,
                    "writes" => c.writes = bool_()?,
                    "ca" => c.ca = Some(str_()?),
                    "sasl_mechanism" => c.sasl_mechanism = Some(str_()?.to_ascii_uppercase()),
                    "username" => c.username = Some(str_()?),
                    "password" => c.password = Some(str_()?),
                    "password_env" => c.password_env = Some(str_()?),
                    _ => bail!("line {n}: unknown cluster setting {k}"),
                }
            }
            At::Mask => {
                let m = s.masks.last_mut().unwrap();
                match k {
                    "pattern" => m.pattern = str_()?,
                    "field" => m.field = str_()?,
                    "topic" => m.topic = str_()?,
                    _ => bail!("line {n}: unknown mask setting {k}"),
                }
            }
        }
    }
    let mut ids: Vec<String> = vec![];
    for c in &mut s.clusters {
        if c.bootstrap.is_empty() {
            bail!("cluster {:?} has no bootstrap", c.name);
        }
        if c.name.is_empty() {
            c.name = c.bootstrap.clone();
        }
        if c.id.is_empty() || ids.contains(&c.id) || c.id == "local" {
            c.id = slug(&c.name, &ids.iter().map(String::as_str).collect::<Vec<_>>());
        }
        ids.push(c.id.clone());
    }
    Masker::new(&s.masks)?; // bad patterns fail at load, not at first use
    Ok(s)
}

#[derive(Debug, PartialEq)]
enum Val {
    Str(String),
    Bool(bool),
    Int(i64),
}

fn value(v: &str) -> Result<Val> {
    // Strip a trailing comment outside the value.
    let v = v.trim();
    if let Some(rest) = v.strip_prefix('"') {
        let mut out = String::new();
        let mut it = rest.chars();
        while let Some(c) = it.next() {
            match c {
                '"' => {
                    let tail = it.as_str().trim();
                    if !(tail.is_empty() || tail.starts_with('#')) {
                        bail!("unexpected text after the string: {tail}");
                    }
                    return Ok(Val::Str(out));
                }
                '\\' => match it.next() {
                    Some('"') => out.push('"'),
                    Some('\\') => out.push('\\'),
                    Some('n') => out.push('\n'),
                    Some('t') => out.push('\t'),
                    Some('r') => out.push('\r'),
                    Some(u @ ('u' | 'U')) => {
                        let len = if u == 'u' { 4 } else { 8 };
                        let hex: String = it.by_ref().take(len).collect();
                        let c =
                            u32::from_str_radix(&hex, 16).ok().and_then(char::from_u32).context("bad \\u escape")?;
                        out.push(c);
                    }
                    o => bail!("unsupported escape \\{}", o.map(String::from).unwrap_or_default()),
                },
                c => out.push(c),
            }
        }
        bail!("unterminated string");
    }
    if let Some(rest) = v.strip_prefix('\'') {
        let (s, tail) = rest.split_once('\'').context("unterminated string")?;
        if !(tail.trim().is_empty() || tail.trim().starts_with('#')) {
            bail!("unexpected text after the string");
        }
        return Ok(Val::Str(s.to_string()));
    }
    let bare = v.split('#').next().unwrap_or("").trim();
    match bare {
        "true" => Ok(Val::Bool(true)),
        "false" => Ok(Val::Bool(false)),
        b => b
            .replace('_', "")
            .parse()
            .map(Val::Int)
            .map_err(|_| anyhow::anyhow!("can't read value {b} (quote strings)")),
    }
}

// ---------------------------------------------------------------------------
// Data masking: applied before a record leaves `vayu mcp`, so masked text never reaches the agent.
// Same idea as Kafbat kafka-ui's DataMasking (api/.../service/masking/) and AKHQ's regex masking.

struct Rule {
    topic: Option<Regex>,
    pattern: Option<Regex>,
    field: Option<Vec<String>>,
}

#[derive(Default, Clone)]
pub struct Masker {
    rules: std::sync::Arc<Vec<Rule>>,
}

impl Masker {
    pub fn new(rules: &[MaskRule]) -> Result<Masker> {
        let re = |p: &str, what: &str| -> Result<Option<Regex>> {
            if p.is_empty() {
                return Ok(None);
            }
            Regex::builder()
                .configure(Regex::config().nfa_size_limit(Some(1 << 20)))
                .build(p)
                .map(Some)
                .map_err(|e| anyhow::anyhow!("{what} {p:?} is not a valid regular expression: {e}"))
        };
        let mut out = vec![];
        for r in rules {
            if r.pattern.is_empty() && r.field.is_empty() {
                bail!("a masking rule needs a pattern or a field");
            }
            out.push(Rule {
                topic: re(&r.topic, "topic pattern")?,
                pattern: re(&r.pattern, "pattern")?,
                field: (!r.field.is_empty())
                    .then(|| r.field.trim_start_matches("$.").split('.').map(str::to_string).collect()),
            });
        }
        Ok(Masker { rules: std::sync::Arc::new(out) })
    }

    pub fn apply(&self, topic: &str, mut r: Record) -> Record {
        if self.rules.is_empty() {
            return r;
        }
        for rule in self.rules.iter().filter(|x| x.topic.as_ref().is_none_or(|t| t.is_match(topic))) {
            if let Some(path) = &rule.field {
                r.value = r.value.map(|v| mask_field(v, path));
            }
            if let Some(re) = &rule.pattern {
                r.key = r.key.map(|b| mask_re(re, b));
                r.value = r.value.map(|b| mask_re(re, b));
                for v in r.headers.values_mut() {
                    *v = v.take().map(|b| mask_re(re, b));
                }
            }
        }
        r
    }
}

fn mask_re(re: &Regex, b: Bytes) -> Bytes {
    let mut out = Vec::with_capacity(b.len());
    let mut at = 0;
    for m in re.find_iter(&b[..]) {
        if m.is_empty() {
            continue;
        }
        out.extend_from_slice(&b[at..m.start()]);
        out.extend_from_slice(MASK.as_bytes());
        at = m.end();
    }
    if at == 0 {
        return b;
    }
    out.extend_from_slice(&b[at..]);
    Bytes::from(out)
}

/// One name masks that field at any depth; a dot path (a.b.c) masks exactly that field.
fn mask_field(b: Bytes, path: &[String]) -> Bytes {
    let Ok(mut v) = serde_json::from_slice::<Value>(&b) else { return b };
    fn any_depth(v: &mut Value, name: &str) -> bool {
        match v {
            Value::Object(m) => {
                let mut hit = false;
                for (k, x) in m.iter_mut() {
                    if k == name {
                        *x = json!(MASK);
                        hit = true;
                    } else {
                        hit |= any_depth(x, name);
                    }
                }
                hit
            }
            Value::Array(a) => a.iter_mut().fold(false, |h, x| any_depth(x, name) | h),
            _ => false,
        }
    }
    let hit = if path.len() == 1 {
        any_depth(&mut v, &path[0])
    } else {
        let mut cur = Some(&mut v);
        for seg in path {
            cur = cur.and_then(|c| match c {
                Value::Array(a) => seg.parse::<usize>().ok().and_then(|i| a.get_mut(i)),
                o => o.get_mut(seg),
            });
        }
        cur.map(|c| *c = json!(MASK)).is_some()
    };
    if hit { Bytes::from(serde_json::to_vec(&v).unwrap_or_default()) } else { b }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_and_ids() {
        assert_eq!(load(&std::env::temp_dir().join("vayu-no-such-console.toml")).unwrap(), Settings::default());
        let hand = "# mine\n[[cluster]]\nname = 'Local Kafka'  # comment\nbootstrap = \"localhost:9693\"\nwrites = true\n\n[[cluster]]\nname = \"Local Kafka\"\nbootstrap = \"localhost:9694\"\n";
        let p = parse(hand).unwrap();
        assert_eq!((p.clusters[0].id.as_str(), p.clusters[1].id.as_str()), ("local-kafka", "local-kafka-2"));
        assert!(p.clusters[0].writes && !p.clusters[1].writes);
        assert!(parse("[[cluster]]\nbogus = 1\nbootstrap=\"a:1\"").unwrap_err().to_string().contains("line 2"));
        assert!(parse("name = \"x\"").is_err());
        assert!(parse("[[cluster]]\nname = \"x\"").is_err()); // no bootstrap
        assert!(parse("[[mask]]\npattern = \"(\"").is_err());
        assert_eq!(slug("Local", &[]), "cluster");
        assert_eq!(slug("Prod EU / 2", &["prod-eu-2"]), "prod-eu-2-2");
    }

    #[test]
    fn masking() {
        let m = Masker::new(&[
            MaskRule { pattern: r"\b\d{4}[ -]?\d{4}[ -]?\d{4}[ -]?\d{4}\b".into(), ..Default::default() },
            MaskRule { field: "email".into(), ..Default::default() },
            MaskRule { field: "card.cvv".into(), topic: "^payments$".into(), ..Default::default() },
        ])
        .unwrap();
        let r = |v: &str| Record {
            transactional: false,
            control: false,
            delete_horizon: false,
            partition_leader_epoch: -1,
            producer_id: -1,
            producer_epoch: -1,
            timestamp_type: kafka_protocol::records::TimestampType::Creation,
            offset: 0,
            sequence: -1,
            timestamp: 0,
            key: Some(Bytes::from_static(b"4111 1111 1111 1111")),
            value: Some(Bytes::from(v.to_string())),
            headers: Default::default(),
        };
        let out = m.apply(
            "orders",
            r(r#"{"user": {"email": "a@b.in"}, "card": {"cvv": "123", "no": "4111-1111-1111-1111"}}"#),
        );
        let v: Value = serde_json::from_slice(out.value.as_deref().unwrap()).unwrap();
        assert_eq!(v["user"]["email"], MASK);
        assert_eq!(v["card"]["cvv"], "123"); // the cvv rule is for payments only
        assert_eq!(v["card"]["no"], MASK);
        assert_eq!(out.key.as_deref(), Some(MASK.as_bytes()));
        let out = m.apply("payments", r(r#"{"card": {"cvv": "123"}}"#));
        assert!(String::from_utf8_lossy(out.value.as_deref().unwrap()).contains(MASK));
        let plain = m.apply("t", r("no json, nothing to hide"));
        assert_eq!(plain.value.as_deref(), Some(&b"no json, nothing to hide"[..]));
        assert!(Masker::new(&[MaskRule::default()]).is_err());
    }
}
